//! The one rule for which lane pipeline a stage list is: `classify` reads past the
//! leading filters and selects, and the first other stage decides the shape. A
//! join heads an aggregate over joins when an aggregate follows, a sort over joins
//! when an ORDER BY does, else a single map and join; an aggregate, a DISTINCT, an ORDER BY with or without its LIMIT
//! and a window are the breakers of their own shapes; filters, selects and
//! explodes alone are a map. The shapes' rules on what may follow their breaker
//! are here too, so no two classifiers can claim one pipeline differently.

const std = @import("std");
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const op = @import("../../exec/op.zig");
const joinorder = @import("../plan/joinorder.zig");
const lanes = @import("../lanes.zig");

pub const LaneShape = union(enum) {
    sink: SinkShape,
    distinct: DistinctShape,
    top_n: TopNShape,
    map: []const ast.Stage,
    map_join: MapJoinShape,
    sort: SortShape,
    limit: LimitShape,

    /// The joins ahead of its breaker, none for a map.
    pub fn joins(self: LaneShape) []const ast.Stage {
        return switch (self) {
            inline .sink, .top_n, .sort => |x| x.joins,
            .map, .map_join, .distinct, .limit => &.{},
        };
    }

    /// What `EXPLAIN` calls it.
    pub fn name(self: LaneShape) []const u8 {
        const over = self.joins().len > 0;
        return switch (self) {
            .map => "map",
            .map_join => "map+join",
            .distinct => "distinct",
            .limit => "limit",
            .sink => |x| if (x.roll == null) (if (over) "aggregate over joins" else "aggregate") else if (over) "aggregate over joins rolled up" else "aggregate rolled up",
            .top_n => if (over) "top-n over joins" else "top-n",
            .sort => |x| if (x.srt.node == .window) "window" else if (over) "sort over joins" else "sort",
        };
    }
};

/// A pipeline whose breaker is a parallel sink, the aggregate: map stages, then
/// lane-safe keyed joins, the aggregate, and a tail its finalize writes through. Of an
/// aggregate over grouping sets (`ast.Rolls`) `agg` is the one of all its keys, whose
/// groups are rolled up into the sets', and `roll` the stages that spell it out, itself
/// last, whose columns the tail reads.
pub const SinkShape = struct { prefix: []const ast.Stage, joins: []const ast.Stage, agg: ast.Stage, tail: []const ast.Stage, roll: ?[]const ast.Stage = null };

pub const MapJoinShape = struct { prefix: []const ast.Stage, join: ast.Join, join_hints: []const ast.Hint, suffix: []const ast.Stage, stage: ast.Stage };

pub const DistinctShape = struct { prefix: []const ast.Stage, dist: ast.Stage, tail: []const ast.Stage };

pub const TopNShape = struct { prefix: []const ast.Stage, joins: []const ast.Stage = &.{}, srt: ast.Stage, lim: ast.Limit, tail: []const ast.Stage };

pub const SortShape = struct { prefix: []const ast.Stage, joins: []const ast.Stage = &.{}, srt: ast.Stage, tail: []const ast.Stage };

/// Map stages, and a join when there is one, whose rows a LIMIT ends.
pub const LimitShape = struct { prefix: []const ast.Stage, join: ?MapJoinShape = null, lim: ast.Limit };

/// The lane shape of `stages` (a read first, its write last), or null when none
/// fits and the pipeline runs serially.
pub fn classify(stages: []const ast.Stage) ?LaneShape {
    const m = stages[1 .. stages.len - 1];
    var i: usize = 0;
    while (i < m.len and isFilterOrSelect(m[i])) i += 1;
    if (i == m.len) return .{ .map = m };
    const st = m[i];
    return switch (st.node) {
        .explode => if (allMap(m, true)) .{ .map = m } else if (sinkAt(m, i)) |s| .{ .sink = s } else null,
        .join => if (sinkAt(m, i)) |s| .{ .sink = s } else if (sortedJoins(m, i)) |s| s else if (mapJoin(m, i)) |s| .{ .map_join = s } else limited(m, i),
        .limit => limited(m, i),
        .aggregate => if (sinkAt(m, i)) |s| .{ .sink = s } else null,
        .distinct => if (distinctAt(m, i)) |s| .{ .distinct = s } else null,
        .sort => if (topN(m, i)) |s| .{ .top_n = s } else if (sortAt(m, i)) |s| .{ .sort = s } else null,
        .window => if (sortAt(m, i)) |s| .{ .sort = s } else null,
        else => null,
    };
}

fn isFilterOrSelect(st: ast.Stage) bool {
    return analyze.isMap(st.node, false);
}

fn allMap(m: []const ast.Stage, explode: bool) bool {
    for (m) |st| if (!analyze.isMap(st.node, explode)) return false;
    return true;
}

/// `m[0..i]` filters and selects, then lane-safe keyed joins with filters and
/// selects between, the aggregate, and a tail of filters, selects, sorts, limits,
/// distincts, windows, explodes and further aggregates, run serially over the merged
/// groups, as a ROLLUP's sets over its pre-aggregate are (TPC-H q01's reordering
/// projection and HAVING ride the tail; refusing them sent it serial, 379 vs 88 ms).
fn sinkAt(m: []const ast.Stage, i: usize) ?SinkShape {
    const ai = for (m, 0..) |st, k| {
        if (st.node == .aggregate) break k;
    } else return null;
    const roll = rollAt(m, ai);
    const from = if (roll) |r| ai + 1 - r.len else ai;
    const at = @min(i, from);
    for (m[at..from]) |st| switch (st.node) {
        .filter, .select => {},
        .join => |j| if (!lanes.joinKindLaneSafe(j.kind) or j.keyless()) return null,
        else => return null,
    };
    for (m[ai + 1 ..]) |st| switch (st.node) {
        .filter, .select, .aggregate, .sort, .limit, .distinct, .window, .explode => {},
        else => return null,
    };
    var agg = m[ai];
    if (roll != null) agg.node = .{ .aggregate = .{ .aggs = agg.node.aggregate.aggs, .by = agg.node.aggregate.rolls.?.keys } };
    return .{ .prefix = m[0..at], .joins = m[at..from], .agg = agg, .tail = m[ai + 1 ..], .roll = roll };
}

/// The stages of the aggregate at `ai` over grouping sets, itself last, when they stand
/// as the parser laid them: every column and the sets' ids, a row for each id, and the
/// keys as that set has them.
fn rollAt(m: []const ast.Stage, ai: usize) ?[]const ast.Stage {
    const rolls = m[ai].node.aggregate.rolls orelse return null;
    if (ai < 3 or rolls.keys.len == 0) return null;
    if (m[ai - 3].node != .select or m[ai - 2].node != .explode or m[ai - 1].node != .select) return null;
    return m[ai - 3 .. ai + 1];
}

/// Lane-safe keyed joins with filters and selects between, then an ORDER BY, with or
/// without its LIMIT. Not two inner joins in a row, which the serial plan may run in
/// another order (`joinorder.chainEnd`): rows the sort ranks alike would then come in
/// an order that depends on `-j`.
fn sortedJoins(m: []const ast.Stage, i: usize) ?LaneShape {
    const s = for (m[i..], i..) |st, k| switch (st.node) {
        .filter, .select => {},
        .join => |j| {
            if (!lanes.joinKindLaneSafe(j.kind) or j.keyless()) return null;
            if (joinorder.chainEnd(m, k) - k > 1) return null;
        },
        .sort => break k,
        else => return null,
    } else return null;
    if (topN(m, s)) |t| return .{ .top_n = .{ .prefix = m[0..i], .joins = m[i..s], .srt = t.srt, .lim = t.lim, .tail = t.tail } };
    if (sortAt(m, s)) |t| return .{ .sort = .{ .prefix = m[0..i], .joins = m[i..s], .srt = t.srt, .tail = t.tail } };
    return null;
}

/// One keyed join with filters and selects around it, into a write, or a chain of
/// them, none right or full: those mark matches only a single join drains.
fn mapJoin(m: []const ast.Stage, i: usize) ?MapJoinShape {
    var chained = false;
    for (m[i + 1 ..]) |st| {
        if (st.node == .join) {
            const lj = st.node.join;
            if (!lanes.joinKindLaneSafe(lj.kind) or lj.keyless()) return null;
            chained = true;
        } else if (!isFilterOrSelect(st)) return null;
    }
    const j = m[i];
    if (j.node.join.keyless()) return null;
    if (chained and !lanes.joinKindLaneSafe(j.node.join.kind)) return null;
    return .{ .prefix = m[0..i], .join = j.node.join, .join_hints = j.hints, .suffix = m[i + 1 ..], .stage = j };
}

/// A LIMIT at the end of filters and selects, or of a map and its joins. Without a
/// filter or a join the first rows read are the ones, which one lane reads as well.
fn limited(m: []const ast.Stage, i: usize) ?LaneShape {
    const last = m.len - 1;
    if (m[last].node != .limit) return null;
    const lim = m[last].node.limit;
    if (i < last and m[i].node != .join) return null;
    if (i < last) return .{ .limit = .{ .prefix = m[0..i], .join = mapJoin(m[0..last], i) orelse return null, .lim = lim } };
    for (m[0..last]) |st| {
        if (st.node == .filter) return .{ .limit = .{ .prefix = m[0..last], .lim = lim } };
    }
    return null;
}

/// The DISTINCT, then filters, selects, sorts, limits, aggregates and windows.
fn distinctAt(m: []const ast.Stage, i: usize) ?DistinctShape {
    for (m[i + 1 ..]) |st| switch (st.node) {
        .filter, .select, .sort, .limit, .aggregate, .window => {},
        else => return null,
    };
    return .{ .prefix = m[0..i], .dist = m[i], .tail = m[i + 1 ..] };
}

/// An ORDER BY and its LIMIT, which the top-N keeps, then a tail of one chain over
/// those rows, as the projection that drops an ORDER BY column not selected.
fn topN(m: []const ast.Stage, i: usize) ?TopNShape {
    if (i + 2 > m.len or m[i + 1].node != .limit or !op.TopN.fits(m[i + 1].node.limit)) return null;
    if (!isChain(m[i + 2 ..])) return null;
    return .{ .prefix = m[0..i], .srt = m[i], .lim = m[i + 1].node.limit, .tail = m[i + 2 ..] };
}

/// Whether `tail` runs as one chain of row stages over what a breaker leaves.
fn isChain(tail: []const ast.Stage) bool {
    for (tail) |t| switch (t.node) {
        .join, .read, .ref, .write, .union_ => return false,
        else => {},
    };
    return true;
}

/// An ORDER BY not followed by a LIMIT the top-N takes, or a window that keeps
/// every row (no top-k, no filter after it, `WHERE rn <= k` keeping `k` a
/// partition as they stream); anything after it is the tail, which runs over the
/// ordered rows as one chain of row stages, so a join after it (a window CTE a
/// query joins) leaves the pipeline serial.
fn sortAt(m: []const ast.Stage, i: usize) ?SortShape {
    const st = m[i];
    const tail = m[i + 1 ..];
    if (!isChain(tail)) return null;
    switch (st.node) {
        .sort => if (tail.len > 0 and tail[0].node == .limit and op.TopN.fits(tail[0].node.limit)) return null,
        .window => |wd| {
            if (wd.top_k != null) return null;
            for (tail) |t| if (t.node == .filter) return null;
        },
        else => unreachable,
    }
    return .{ .prefix = m[0..i], .srt = st, .tail = tail };
}
