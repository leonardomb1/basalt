//! Row-group pruning: a group's min/max statistics against the query's bounds and
//! against the other side's keys of a join, and a file's min/max for a top-N
//! threshold.

const Error = @import("read.zig").Error;
const Leaf = @import("schema.zig").Leaf;
const plainValue = @import("chunk.zig").plainValue;
const Reader = @import("read.zig").Reader;
const Threshold = @import("../../exec/value.zig").Threshold;
const Value = @import("../../exec/value.zig").Value;
const basaltType = @import("logical.zig").basaltType;
const column = @import("../../exec/column.zig");
const eval = @import("../../exec/eval.zig");
const parquet = @import("footer.zig");
const std = @import("std");
const unsignedBits = @import("logical.zig").unsignedBits;
const types = @import("../../lang/types.zig");
const collectLeaves = @import("schema.zig").collectLeaves;
const fx_logical = @import("testing_util.zig").fx_logical;
const testing = std.testing;

/// What a filter asks of one column: `op` against `value`, or for `in`, to equal one
/// of `values`.
pub const Bound = struct {
    column: []const u8,
    op: Op,
    value: Value = .null,
    values: []const Value = &.{},

    pub const Op = enum { lt, le, gt, ge, eq, in };

    /// Drops from `keep` the rows of `c` the bound cannot hold for: a null, or a value
    /// ordered against it. A dictionary's entries are compared once each.
    pub fn narrow(b: Bound, arena: std.mem.Allocator, c: column.Column, keep: []bool) !void {
        if (c.dict) |d| {
            const may = try arena.alloc(bool, d.values.len);
            for (may, d.values) |*m, v| m.* = b.mayHold(.{ .string = v });
            for (keep, 0..) |*k, r| k.* = k.* and c.validity.get(r) and may[d.codes[r]];
            return;
        }
        for (keep, 0..) |*k, r| k.* = k.* and c.validity.get(r) and b.mayHold(c.getValue(r));
    }

    /// Whether the bound may hold for `v`, not null: true for one it cannot be ordered
    /// against.
    pub fn mayHold(b: Bound, v: Value) bool {
        if (b.op == .in) {
            for (b.values) |x| if ((cmp(v, x) orelse .eq) == .eq) return true;
            return false;
        }
        const o = cmp(v, b.value) orelse return true;
        return switch (b.op) {
            .lt => o == .lt,
            .le => o != .gt,
            .gt => o == .gt,
            .ge => o != .lt,
            .eq => o == .eq,
            .in => unreachable,
        };
    }
};

pub fn groupMayMatch(
    schema: []const parquet.SchemaElement,
    leaves: []const Leaf,
    g: parquet.RowGroup,
    bounds: []const Bound,
) bool {
    for (bounds) |b| {
        const lf = findLeaf(leaves, b.column) orelse continue;
        if (lf.chunk_idx >= g.columns.len) continue;
        const meta = g.columns[lf.chunk_idx].meta orelse continue;
        const elem = schema[lf.schema_idx];

        const lo = bound(elem, meta, .min) orelse continue;
        const hi = bound(elem, meta, .max) orelse continue;

        const excluded = switch (b.op) {
            .lt => (cmp(lo, b.value) orelse .lt) != .lt,
            .le => (cmp(lo, b.value) orelse .eq) == .gt,
            .gt => (cmp(hi, b.value) orelse .gt) != .gt,
            .ge => (cmp(hi, b.value) orelse .eq) == .lt,
            .eq => !mayLieIn(b.value, lo, hi),
            .in => for (b.values) |v| {
                if (mayLieIn(v, lo, hi)) break false;
            } else true,
        };
        if (excluded) return false;
    }
    return true;
}

/// Whether `v` could be a value of a chunk whose statistics are `lo` and `hi`; an
/// unorderable pair could.
fn mayLieIn(v: Value, lo: Value, hi: Value) bool {
    return (cmp(v, lo) orelse .eq) != .lt and (cmp(v, hi) orelse .eq) != .gt;
}

/// One join key's values on the other side of a join: the distinct values when
/// `values` lists them all, else only their `min`..`max`; `none` when that side
/// holds no key at all, so no row here can match.
pub const KeyBound = struct {
    column: []const u8,
    values: []const Value = &.{},
    min: ?Value = null,
    max: ?Value = null,
    none: bool = false,
};

/// Whether a row group could hold a row whose key equals one of the other side's.
/// A group is dropped only when its statistics are present, of the key's own kind,
/// and no key value (or, past the list, no part of the keys' range) falls within
/// its min/max. Text statistics count only where the footer orders the column by
/// its type (`statValue`).
pub fn groupMayHoldKeys(
    schema: []const parquet.SchemaElement,
    leaves: []const Leaf,
    g: parquet.RowGroup,
    keys: []const KeyBound,
) bool {
    for (keys) |k| {
        if (k.none) return false;
        const lf = findLeaf(leaves, k.column) orelse continue;
        if (lf.chunk_idx >= g.columns.len) continue;
        const meta = g.columns[lf.chunk_idx].meta orelse continue;
        const elem = schema[lf.schema_idx];
        const lo = bound(elem, meta, .min) orelse continue;
        const hi = bound(elem, meta, .max) orelse continue;
        if (k.values.len > 0) {
            for (k.values) |v| {
                if (!sameKind(lo, v) or !sameKind(hi, v)) break;
                const a = cmp(v, lo) orelse break;
                const b = cmp(v, hi) orelse break;
                if (a != .lt and b != .gt) break;
            } else return false;
            continue;
        }
        const mn = k.min orelse continue;
        const mx = k.max orelse continue;
        if (!sameKind(lo, mn) or !sameKind(hi, mx)) continue;
        if ((cmp(mx, lo) orelse continue) == .lt) return false;
        if ((cmp(mn, hi) orelse continue) == .gt) return false;
    }
    return true;
}

/// Whether a key value and a bound order alike: both numbers, or both of one
/// kind; a NaN key orders with nothing.
fn sameKind(stat: Value, v: Value) bool {
    if (v == .float and std.math.isNan(v.float)) return false;
    if (isNumV(stat) and isNumV(v)) return true;
    return switch (v) {
        .string, .bytes, .date, .timestamp, .time => std.meta.activeTag(stat) == std.meta.activeTag(v),
        else => false,
    };
}

/// Whether a row group could hold a row entering the current top-N; only a
/// proven strict miss returns false. With nulls first, any null in the group could.
pub fn groupBeatsThreshold(
    schema: []const parquet.SchemaElement,
    leaves: []const Leaf,
    g: parquet.RowGroup,
    t: Threshold,
) bool {
    if (!t.full or t.value == .null) return true;
    const lf = findLeaf(leaves, t.column) orelse return true;
    if (lf.chunk_idx >= g.columns.len) return true;
    const meta = g.columns[lf.chunk_idx].meta orelse return true;
    const elem = schema[lf.schema_idx];
    if (t.nulls_first and elem.repetition != .required and (meta.stats.null_count orelse 1) > 0) return true;

    if (t.desc) {
        const hi = bound(elem, meta, .max) orelse return true;
        return cmp(hi, t.value) == .gt or (t.ties and cmp(hi, t.value) == .eq);
    }
    const lo = bound(elem, meta, .min) orelse return true;
    return cmp(lo, t.value) == .lt or (t.ties and cmp(lo, t.value) == .eq);
}

pub const MinMax = struct { min: Value, max: Value };

/// Folded from row-group statistics; null as soon as one group lacks them or the
/// type cannot be ordered (it once returned row group 0's value instead), and for
/// a float column, whose maximum may hide a NaN (`statBound`).
pub fn fileMinMax(rdr: *const Reader, name: []const u8) ?MinMax {
    return minMaxOf(rdr.md.schema, rdr.leaves, rdr.md.row_groups, name);
}

fn minMaxOf(schema: []const parquet.SchemaElement, leaves: []const Leaf, groups: []const parquet.RowGroup, name: []const u8) ?MinMax {
    if (groups.len == 0) return null;
    const lf = findLeaf(leaves, name) orelse return null;
    const elem = schema[lf.schema_idx];
    var acc: ?MinMax = null;
    for (groups) |g| {
        if (lf.chunk_idx >= g.columns.len) return null;
        const meta = g.columns[lf.chunk_idx].meta orelse return null;
        switch (meta.ty) {
            .byte_array, .fixed_len_byte_array => return null,
            else => {},
        }
        const mn = bound(elem, meta, .min) orelse return null;
        const mx = bound(elem, meta, .max) orelse return null;
        if (mx == .float) return null;
        const here = MinMax{ .min = mn, .max = mx };
        acc = if (acc) |a| mergeMinMax(a, here) orelse return null else here;
    }
    return acc;
}

/// How far column `name`, of whole numbers or dates, reaches over the file, and in one
/// row group on average: as far where its values come in any order, and little where they
/// follow the rows. Null where `fileMinMax` is, or for any other type.
pub fn fileReach(rdr: *const Reader, name: []const u8) ?Reach {
    const all = wholes(fileMinMax(rdr, name) orelse return null) orelse return null;
    var sum: i128 = 0;
    for (0..rdr.md.row_groups.len) |g| {
        const one = wholes(minMaxOf(rdr.md.schema, rdr.leaves, rdr.md.row_groups[g..][0..1], name) orelse return null) orelse return null;
        sum += @as(i128, one[1]) - one[0] + 1;
    }
    return .{ .lo = all[0], .hi = all[1], .group = @intCast(@divFloor(sum, @as(i128, @intCast(rdr.md.row_groups.len)))) };
}

pub const Reach = struct { lo: i64, hi: i64, group: u128 };

/// The values column `name` may hold in row groups `from` to `to`: every one that is not
/// NULL lies in `range`, null where none is, and one may be NULL where `nulls`.
pub const Span = struct { range: ?MinMax, nulls: bool };

/// The `Span` of row groups `from` to `to`, null where one lacks the statistics, or they
/// bound nothing. Text's may be bounds no row holds.
pub fn groupsSpan(rdr: *const Reader, name: []const u8, from: usize, to: usize) ?Span {
    const lf = findLeaf(rdr.leaves, name) orelse return null;
    const elem = rdr.md.schema[lf.schema_idx];
    var out = Span{ .range = null, .nulls = false };
    for (rdr.md.row_groups[from..to]) |g| {
        if (g.num_rows == 0) continue;
        if (lf.chunk_idx >= g.columns.len) return null;
        const meta = g.columns[lf.chunk_idx].meta orelse return null;
        const nulls = if (lf.max_def == 0) 0 else meta.stats.null_count;
        out.nulls = out.nulls or nulls == null or nulls.? > 0;
        if (nulls != null and nulls.? == g.num_rows) continue;
        const here = MinMax{ .min = bound(elem, meta, .min) orelse return null, .max = bound(elem, meta, .max) orelse return null };
        if ((cmp(here.min, here.max) orelse return null) == .gt) return null;
        out.range = if (out.range) |r| mergeMinMax(r, here) orelse return null else here;
    }
    return out;
}

fn wholes(m: MinMax) ?[2]i64 {
    return switch (m.min) {
        .int => |x| .{ x, m.max.int },
        .date => |x| .{ x, m.max.date },
        else => null,
    };
}

/// The MIN and MAX of two sets of statistics taken as one: the lesser MIN and the
/// greater MAX; null when they do not order (`cmp`).
pub fn mergeMinMax(a: MinMax, b: MinMax) ?MinMax {
    return .{
        .min = if ((cmp(b.min, a.min) orelse return null) == .lt) b.min else a.min,
        .max = if ((cmp(b.max, a.max) orelse return null) == .gt) b.max else a.max,
    };
}

/// The rows of column `name` that are not NULL, from the footer: every row when no
/// level of it is optional, else the rows less each row group's `null_count`; null
/// when a row group lacks that statistic or the column is repeated or not found.
pub fn fileNonNulls(rdr: *const Reader, name: []const u8) ?i64 {
    return nonNullsOf(rdr.leaves, rdr.md.row_groups, rdr.md.num_rows, name);
}

fn nonNullsOf(leaves: []const Leaf, groups: []const parquet.RowGroup, rows: i64, name: []const u8) ?i64 {
    const lf = findLeaf(leaves, name) orelse return null;
    if (lf.max_def == 0) return rows;
    var nulls: i64 = 0;
    for (groups) |g| {
        if (lf.chunk_idx >= g.columns.len) return null;
        const meta = g.columns[lf.chunk_idx].meta orelse return null;
        nulls += meta.stats.null_count orelse return null;
    }
    return rows - nulls;
}

pub fn wanted(want: ?[]const []const u8, name: []const u8) bool {
    const names = want orelse return true;
    for (names) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}

/// A repeated leaf never matches: its chunk statistics describe the elements, not
/// a row's value, so a bound on it proves nothing.
fn findLeaf(leaves: []const Leaf, name: []const u8) ?Leaf {
    for (leaves) |lf| {
        if (std.mem.eql(u8, lf.name, name)) return if (lf.isRepeated()) null else lf;
    }
    return null;
}

pub fn leafType(e: parquet.SchemaElement) Error!types.Type {
    return (try basaltType(e)).asNullable();
}

/// A text or binary bound counts only from `min_value`/`max_value` of a column the
/// footer orders by its type (`Statistics.type_order`): those compare as unsigned
/// bytes, as the engine compares text; the deprecated `min`/`max`, which legacy
/// writers ordered as signed bytes, and a file with no column orders bound nothing.
/// A bound may be a truncated prefix or a raised one, still a bound, so text bounds
/// prune but are never a column's exact MIN or MAX (`minMaxOf`). An unsigned bound reads as its unsigned
/// value, a UINT64's as DECIMAL(20,0); one only the deprecated signed-order
/// `min`/`max` gave is unknown. An INT96 bound is unknown:
/// the format leaves its order undefined, and writers that kept one compared the
/// 12 bytes, nanoseconds first, not the instants. A bound of a chunk stored as
/// another physical type than its column's is unknown, and reading it is refused.
fn statValue(elem: parquet.SchemaElement, meta: parquet.ColumnMetaData, raw: ?[]const u8) ?Value {
    const b = raw orelse return null;
    if (meta.ty == .int96 or elem.ty != meta.ty) return null;
    const v = plainValue(elem, meta.ty, b) catch return null;
    if (v == .string or v == .bytes) return if (meta.stats.type_order and !meta.stats.legacy) v else null;
    if (unsignedBits(elem)) |bits| {
        if (meta.stats.legacy) return null;
        if (v == .int) return .{ .int = types.unsignedOf(bits, v.int) };
    }
    return v;
}

pub const Side = enum { min, max };

/// A min or max statistic as a bound under the engine's float order, where NaN
/// sorts above +inf: a NaN statistic bounds nothing (null), and since Parquet
/// leaves NaN out of min and max, a float maximum is no upper bound, so its bound
/// is NaN, the top of the order. Any other statistic is its own bound.
pub fn statBound(v: Value, side: Side) ?Value {
    if (v != .float) return v;
    if (std.math.isNan(v.float)) return null;
    return if (side == .max) .{ .float = std.math.nan(f64) } else v;
}

fn bound(elem: parquet.SchemaElement, meta: parquet.ColumnMetaData, side: Side) ?Value {
    const raw = switch (side) {
        .min => meta.stats.min,
        .max => meta.stats.max,
    };
    return statBound(statValue(elem, meta, raw) orelse return null, side);
}

/// Null means unknown and the caller must keep the group. It once returned `.eq`
/// for unknown pairs, which pruned every group of a DECIMAL or date-vs-string range.
/// `eval.compareValues` first, so pruning agrees with the filter that re-checks
/// rows; past it, the cross-kind pairs a statistic orders against. A text
/// statistic against a date or time is unknown: text bounds are lexicographic, so
/// `2024-01-05 23:00` can be the min of a group that also holds `2024-01-05T09:00`.
pub fn cmp(a: Value, b: Value) ?std.math.Order {
    if ((a == .string or a == .bytes) and b != .string and b != .bytes) return null;
    if (eval.compareValues(a, b)) |o| return o;
    return switch (a) {
        .date => |x| if (b == .int) std.math.order(@as(i64, x), b.int) else null,
        .time, .timestamp => |x| switch (b) {
            .time, .timestamp, .int => |y| std.math.order(x, y),
            else => null,
        },
        .string, .bytes => |x| switch (b) {
            .string, .bytes => |y| std.mem.order(u8, x, y),
            else => null,
        },
        else => null,
    };
}

fn isNumV(v: Value) bool {
    return v == .int or v == .float or v == .decimal;
}

test "mergeMinMax: the lesser MIN and the greater MAX, nothing for an unorderable pair" {
    const m = mergeMinMax(.{ .min = .{ .int = 3 }, .max = .{ .int = 9 } }, .{ .min = .{ .int = -1 }, .max = .{ .int = 4 } }).?;
    try testing.expectEqual(@as(i64, -1), m.min.int);
    try testing.expectEqual(@as(i64, 9), m.max.int);
    const d = mergeMinMax(.{ .min = .{ .date = 10 }, .max = .{ .date = 20 } }, .{ .min = .{ .date = 15 }, .max = .{ .date = 30 } }).?;
    try testing.expectEqual(@as(i32, 10), d.min.date);
    try testing.expectEqual(@as(i32, 30), d.max.date);
    try testing.expect(mergeMinMax(.{ .min = .{ .int = 1 }, .max = .{ .int = 2 } }, .{ .min = .{ .string = "a" }, .max = .{ .string = "b" } }) == null);
}

test "a bound keeps the rows its filter may keep: no null, any value it cannot be ordered against, a dictionary's by its entries" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const kept = struct {
        fn f(arena: std.mem.Allocator, b: Bound, c: column.Column) ![]const u8 {
            const keep = try arena.alloc(bool, c.len);
            @memset(keep, true);
            keep[0] = false;
            try b.narrow(arena, c, keep);
            const out = try arena.alloc(u8, c.len);
            for (out, keep) |*o, k| o.* = if (k) '1' else '.';
            return out;
        }
    }.f;
    const ints = try column.intColumn(a, &.{ 5, 5, null, 4, 6, 7 });
    const nums = [_]struct { Bound.Op, []const u8 }{ .{ .eq, ".1...." }, .{ .lt, "...1.." }, .{ .le, ".1.1.." }, .{ .gt, "....11" }, .{ .ge, ".1..11" } };
    for (nums) |n| try testing.expectEqualStrings(n[1], try kept(a, .{ .column = "x", .op = n[0], .value = .{ .int = 5 } }, ints));
    try testing.expectEqualStrings(".1...1", try kept(a, .{ .column = "x", .op = .in, .values = &.{ .{ .int = 7 }, .{ .decimal = .{ .unscaled = 50, .scale = 1 } } } }, ints));
    try testing.expectEqualStrings(".1.111", try kept(a, .{ .column = "x", .op = .eq, .value = .{ .string = "5" } }, ints));

    var bd = column.Builder.init(a, types.Type.init(.string).asNullable());
    for ([_]?[]const u8{ "b", "b", null, "a", "b", "c" }) |s| try bd.append(if (s) |x| .{ .string = x } else .null);
    const text = try bd.finish();
    var coded = text;
    const codes = [_]u32{ 1, 1, 9, 0, 1, 2 };
    coded.dict = &.{ .values = &.{ "a", "b", "c" }, .codes = &codes };
    coded.codes_only = true;
    for ([_]column.Column{ text, coded }) |c| {
        try testing.expectEqualStrings(".1..1.", try kept(a, .{ .column = "x", .op = .eq, .value = .{ .string = "b" } }, c));
        try testing.expectEqualStrings(".1..11", try kept(a, .{ .column = "x", .op = .gt, .value = .{ .string = "a" } }, c));
        try testing.expectEqualStrings("...1.1", try kept(a, .{ .column = "x", .op = .in, .values = &.{ .{ .string = "a" }, .{ .string = "c" } } }, c));
    }
}

test "cmp: an unorderable pair is unknown, never a fabricated equality" {
    const d: Value = .{ .date = 9131 };
    try std.testing.expectEqual(std.math.Order.lt, cmp(.{ .date = 9130 }, .{ .string = "1995-01-01" }).?);
    try std.testing.expectEqual(std.math.Order.eq, cmp(d, .{ .string = "1995-01-01" }).?);
    try std.testing.expectEqual(std.math.Order.gt, cmp(.{ .date = 9132 }, .{ .string = "1995-01-01" }).?);
    try std.testing.expect(cmp(d, .{ .string = "not-a-date" }) == null);
    try std.testing.expect(cmp(d, .{ .bool = true }) == null);
    try std.testing.expect(cmp(.{ .int = 5 }, .{ .string = "5" }) == null);
    try std.testing.expect(cmp(.{ .string = "a" }, .{ .int = 1 }) == null);
    try std.testing.expect(cmp(.{ .string = "2024-01-05 23:00:00" }, .{ .timestamp = 0 }) == null);
    try std.testing.expect(cmp(.{ .string = "2024-01-05" }, d) == null);
    try std.testing.expectEqual(std.math.Order.lt, cmp(.{ .timestamp = 0 }, .{ .string = "1970-01-02" }).?);
}

test "unsigned statistics compare in unsigned order" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "u", .ty = .int32, .repetition = .optional, .converted_type = 13 },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "u", .max_def = 1, .max_rep = 0 }};
    var lo: [4]u8 = undefined;
    var hi: [4]u8 = undefined;
    std.mem.writeInt(u32, &lo, 5, .little);
    std.mem.writeInt(u32, &hi, 3_000_000_000, .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int32, .stats = .{ .min = &lo, .max = &hi } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 2 };
    const above = [_]Bound{.{ .column = "u", .op = .gt, .value = .{ .int = 2_000_000_000 } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &above));
    chunks[0].meta.?.stats.legacy = true;
    const beyond = [_]Bound{.{ .column = "u", .op = .gt, .value = .{ .int = 4_000_000_000 } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &beyond));
}

test "UINT64 statistics bound as DECIMAL(20,0) past 2^63-1; signed-order legacy ones bound nothing" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "u", .ty = .int64, .repetition = .optional, .converted_type = 14 },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "u", .max_def = 1, .max_rep = 0 }};
    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(u64, &lo, 10_000_000_000_000_000_000, .little);
    std.mem.writeInt(u64, &hi, std.math.maxInt(u64), .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .min = &lo, .max = &hi } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 2 };
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &.{.{ .column = "u", .op = .lt, .value = .{ .int = 0 } }}));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &.{.{ .column = "u", .op = .eq, .value = .{ .int = 7 } }}));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "u", .op = .gt, .value = .{ .int = std.math.maxInt(i64) } }}));
    chunks[0].meta.?.stats.legacy = true;
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "u", .op = .eq, .value = .{ .int = 7 } }}));
}

test "a BYTE_ARRAY statistic is the value's bytes, not a length-prefixed PLAIN value; text bounds never prune" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "d", .ty = .byte_array, .repetition = .optional, .converted_type = 5, .scale = 0, .precision = 20 },
        .{ .name = "s", .ty = .byte_array, .repetition = .optional, .converted_type = 0 },
    };
    const leaves = [_]Leaf{
        .{ .schema_idx = 1, .chunk_idx = 0, .name = "d", .max_def = 1, .max_rep = 0 },
        .{ .schema_idx = 2, .chunk_idx = 1, .name = "s", .max_def = 1, .max_rep = 0 },
    };
    const lo = [_]u8{ 1, 0, 0, 0, 2 };
    const hi = [_]u8{ 1, 0, 0, 0, 5 };
    const t_lo = [_]u8{ 4, 0, 0, 0, 'a', 'b', 'c', 'd' };
    var chunks = [_]parquet.ColumnChunk{
        .{ .meta = .{ .ty = .byte_array, .stats = .{ .min = &lo, .max = &hi } } },
        .{ .meta = .{ .ty = .byte_array, .stats = .{ .min = &t_lo, .max = &t_lo } } },
    };
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 2 };
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "d", .op = .gt, .value = .{ .int = 100 } }}));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &.{.{ .column = "d", .op = .gt, .value = .{ .int = 4_294_967_301 } }}));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "s", .op = .eq, .value = .{ .string = "zz" } }}));
}

test "text bounds prune as unsigned bytes only from min_value/max_value of a column the footer orders by type" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "s", .ty = .byte_array, .repetition = .optional, .converted_type = 0 },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "s", .max_def = 1, .max_rep = 0 }};
    const stat: parquet.Statistics = .{ .min = "apple", .max = "mango", .type_order = true };
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .byte_array, .stats = stat } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 2 };
    const eq = struct {
        fn b(v: []const u8) [1]Bound {
            return .{.{ .column = "s", .op = .eq, .value = .{ .string = v } }};
        }
    }.b;
    try testing.expect(groupMayMatch(&schema, &leaves, g, &eq("banana")));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &eq("mango")));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &eq("zebra")));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &eq("Apple")));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &eq("évora")));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &.{.{ .column = "s", .op = .gt, .value = .{ .string = "mango" } }}));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "s", .op = .ge, .value = .{ .string = "mango" } }}));
    try testing.expect(!groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "s", .values = &.{ .{ .string = "zebra" }, .{ .string = "aardvark" } } }}));
    try testing.expect(groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "s", .values = &.{ .{ .string = "zebra" }, .{ .string = "kiwi" } } }}));
    try testing.expect(!groupBeatsThreshold(&schema, &leaves, g, .{ .column = "s", .desc = true, .full = true, .value = .{ .string = "pear" } }));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "s", .desc = false, .full = true, .value = .{ .string = "pear" } }));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "s", .op = .eq, .value = .{ .date = 0 } }}));

    var unordered = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .byte_array, .stats = .{ .min = "apple", .max = "mango" } } }};
    try testing.expect(groupMayMatch(&schema, &leaves, .{ .columns = &unordered, .num_rows = 2 }, &eq("zebra")));
    var legacy = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .byte_array, .stats = .{ .min = "apple", .max = "mango", .legacy = true, .type_order = true } } }};
    try testing.expect(groupMayMatch(&schema, &leaves, .{ .columns = &legacy, .num_rows = 2 }, &eq("zebra")));
    try testing.expect(minMaxOf(&schema, &leaves, &.{g}, "s") == null);
}

test "a footer's column orders mark the chunks of each column ordered by type" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "t.parquet" });
    const schema = types.Schema{ .fields = &.{
        .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "n", .ty = types.Type.init(.int).asNullable() },
    } };
    var w = try @import("write.zig").Writer.open(a, path, schema, .snappy, .truncate);
    var ss = column.Builder.init(a, schema.fields[0].ty);
    var ns = column.Builder.init(a, schema.fields[1].ty);
    for ([_][]const u8{ "b", "a", "c" }, 0..) |s, i| {
        try ss.append(.{ .string = s });
        try ns.append(.{ .int = @intCast(i) });
    }
    var cols = [_]column.Column{ try ss.finish(), try ns.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 3 });
    try w.close();
    const r = try Reader.open(a, path);
    defer r.close();
    for (r.md.row_groups) |g| for (g.columns) |c| try testing.expect(c.meta.?.stats.type_order);
    const no = [_]Bound{.{ .column = "s", .op = .gt, .value = .{ .string = "c" } }};
    try testing.expect(!groupMayMatch(r.md.schema, r.leaves, r.md.row_groups[0], &no));
}

test "a statistic of a chunk stored as another physical type than its column's never prunes" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "d", .ty = .int32, .repetition = .optional, .converted_type = @import("logical.zig").conv_date },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "d", .max_def = 1, .max_rep = 0 }};
    var far: [8]u8 = undefined;
    std.mem.writeInt(i64, &far, 1 << 40, .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .min = &far, .max = &far } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 2 };
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "d", .op = .lt, .value = .{ .date = 0 } }}));
}

test "INT96 statistics never prune: a byte-order max can sit below the group's latest instant" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "ts", .ty = .int96, .repetition = .optional },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "ts", .max_def = 1, .max_rep = 0 }};
    const day: u32 = 2_460_315;
    var early: [12]u8 = undefined;
    var late: [12]u8 = undefined;
    std.mem.writeInt(u64, early[0..8], 3_600_000_000_000, .little);
    std.mem.writeInt(u32, early[8..12], day, .little);
    std.mem.writeInt(u64, late[0..8], 0, .little);
    std.mem.writeInt(u32, late[8..12], day + 1, .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int96, .stats = .{ .min = &late, .max = &early } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 2 };
    const noon: i64 = @import("encoding.zig").int96ToMicros(day, 12 * 3_600_000_000_000).?;
    const ge = [_]Bound{.{ .column = "ts", .op = .ge, .value = .{ .string = "2024-01-05T12:00:00" } }};
    const ge_noon = [_]Bound{.{ .column = "ts", .op = .ge, .value = .{ .timestamp = noon } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &ge));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &ge_noon));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "ts", .desc = true, .full = true, .value = .{ .timestamp = noon } }));
    try testing.expect(groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "ts", .values = &.{.{ .timestamp = noon + 86_400_000_000 }} }}));
}

test "row groups are skipped only when statistics prove no row can match" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "id", .ty = .int64, .repetition = .optional },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "id", .max_def = 1, .max_rep = 0 }};

    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(i64, &lo, 100, .little);
    std.mem.writeInt(i64, &hi, 200, .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{
        .ty = .int64,
        .stats = .{ .min = &lo, .max = &hi },
    } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 10 };

    const keep = [_]Bound{.{ .column = "id", .op = .lt, .value = .{ .int = 500 } }};
    const drop = [_]Bound{.{ .column = "id", .op = .lt, .value = .{ .int = 50 } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &keep));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &drop));

    const eq_in = [_]Bound{.{ .column = "id", .op = .eq, .value = .{ .int = 150 } }};
    const eq_out = [_]Bound{.{ .column = "id", .op = .eq, .value = .{ .int = 999 } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &eq_in));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &eq_out));

    const in = struct {
        fn f(vals: []const Value) [1]Bound {
            return .{.{ .column = "id", .op = .in, .values = vals }};
        }
    }.f;
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &in(&.{ .{ .int = 5 }, .{ .int = 99 }, .{ .int = 201 } })));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &in(&.{ .{ .int = 5 }, .{ .int = 200 }, .{ .int = 900 } })));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &in(&.{ .{ .int = 5 }, .{ .string = "150" } })));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &in(&.{ .{ .float = 99.5 }, .{ .decimal = .{ .unscaled = 20001, .scale = 2 } } })));

    const gt_keep = [_]Bound{.{ .column = "id", .op = .gt, .value = .{ .int = 150 } }};
    const gt_drop = [_]Bound{.{ .column = "id", .op = .gt, .value = .{ .int = 200 } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &gt_keep));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &gt_drop));

    const dec = struct {
        fn b(op: Bound.Op, unscaled: i128, scale: u8) [1]Bound {
            return .{.{ .column = "id", .op = op, .value = .{ .decimal = .{ .unscaled = unscaled, .scale = scale } } }};
        }
    }.b;
    try testing.expect(groupMayMatch(&schema, &leaves, g, &dec(.gt, 19995, 2)));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &dec(.gt, 2000, 1)));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &dec(.ge, 20001, 2)));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &dec(.lt, 1005, 1)));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &dec(.lt, 1000, 1)));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &dec(.le, -15, 1)));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &dec(.eq, 15000, 2)));

    var bare = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64 } }};
    const g2 = parquet.RowGroup{ .columns = &bare, .num_rows = 10 };
    try testing.expect(groupMayMatch(&schema, &leaves, g2, &drop));
    try testing.expect(groupMayMatch(&schema, &leaves, g2, &in(&.{.{ .int = 5 }})));

    const other = [_]Bound{.{ .column = "nosuch", .op = .lt, .value = .{ .int = 0 } }};
    try testing.expect(groupMayMatch(&schema, &leaves, g, &other));
}

test "join keys skip a row group only when no key value can fall within its min/max" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 2 },
        .{ .name = "id", .ty = .int64, .repetition = .optional },
        .{ .name = "code", .ty = .byte_array, .repetition = .optional, .converted_type = 0 },
    };
    const leaves = [_]Leaf{
        .{ .schema_idx = 1, .chunk_idx = 0, .name = "id", .max_def = 1, .max_rep = 0 },
        .{ .schema_idx = 2, .chunk_idx = 1, .name = "code", .max_def = 1, .max_rep = 0 },
    };
    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(i64, &lo, 100, .little);
    std.mem.writeInt(i64, &hi, 200, .little);
    var chunks = [_]parquet.ColumnChunk{
        .{ .meta = .{ .ty = .int64, .stats = .{ .min = &lo, .max = &hi } } },
        .{ .meta = .{ .ty = .byte_array, .stats = .{ .min = "b", .max = "d" } } },
    };
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 10 };
    const hold = struct {
        fn f(gr: parquet.RowGroup, sch: []const parquet.SchemaElement, lv: []const Leaf, k: KeyBound) bool {
            return groupMayHoldKeys(sch, lv, gr, &.{k});
        }
    }.f;

    try testing.expect(!hold(g, &schema, &leaves, .{ .column = "id", .values = &.{ .{ .int = 5 }, .{ .int = 250 } } }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id", .values = &.{ .{ .int = 5 }, .{ .int = 150 } } }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id", .values = &.{ .{ .int = 5 }, .{ .int = 200 } } }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id", .values = &.{.{ .float = 150.5 }} }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id", .values = &.{ .{ .int = 5 }, .{ .string = "150" } } }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id", .values = &.{.{ .float = std.math.nan(f64) }} }));
    try testing.expect(!hold(g, &schema, &leaves, .{ .column = "id", .min = .{ .int = 300 }, .max = .{ .int = 900 } }));
    try testing.expect(!hold(g, &schema, &leaves, .{ .column = "id", .min = .{ .int = 1 }, .max = .{ .int = 99 } }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id", .min = .{ .int = 1 }, .max = .{ .int = 900 } }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "id" }));
    try testing.expect(!hold(g, &schema, &leaves, .{ .column = "id", .none = true }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "nosuch", .values = &.{.{ .int = 5 }} }));
    try testing.expect(hold(g, &schema, &leaves, .{ .column = "code", .values = &.{.{ .string = "z" }} }));

    var bare = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64 } }};
    const g2 = parquet.RowGroup{ .columns = &bare, .num_rows = 10 };
    try testing.expect(hold(g2, &schema, &leaves, .{ .column = "id", .values = &.{.{ .int = 5 }} }));
}

test "a polars footer carries the LogicalType, and pruning uses converted units" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const md = try parquet.parseFile(a, fx_logical);
    const leaves = try collectLeaves(a, md.schema);
    const ts = md.schema[leaves[1].schema_idx];
    const utc = md.schema[leaves[2].schema_idx];
    try testing.expectEqual(@as(?i32, null), ts.converted_type);
    try testing.expectEqual(parquet.TimeUnit.micros, ts.logical_type.?.timestamp.unit);
    try testing.expect(!ts.logical_type.?.timestamp.adjusted_to_utc);
    try testing.expectEqual(parquet.TimeUnit.nanos, utc.logical_type.?.timestamp.unit);
    try testing.expect(utc.logical_type.?.timestamp.adjusted_to_utc);
    try testing.expectEqual(types.TypeKind.time, (try basaltType(md.schema[leaves[3].schema_idx])).kind);

    try testing.expectEqual(@as(usize, 2), md.row_groups.len);
    const jan1: i64 = 1_767_225_600_000_000;
    const ge_jan1 = [_]Bound{.{ .column = "ts", .op = .ge, .value = .{ .timestamp = jan1 } }};
    try testing.expect(groupMayMatch(md.schema, leaves, md.row_groups[0], &ge_jan1));
    try testing.expect(!groupMayMatch(md.schema, leaves, md.row_groups[1], &ge_jan1));
    const utc_lt = [_]Bound{.{ .column = "ts_utc", .op = .lt, .value = .{ .timestamp = jan1 } }};
    try testing.expect(groupMayMatch(md.schema, leaves, md.row_groups[0], &utc_lt));
    try testing.expect(!groupMayMatch(md.schema, leaves, md.row_groups[1], &utc_lt));
    const utc_gt = [_]Bound{.{ .column = "ts_utc", .op = .gt, .value = .{ .timestamp = jan1 } }};
    try testing.expect(groupMayMatch(md.schema, leaves, md.row_groups[1], &utc_gt));
}

test "top-N threshold skips only groups it can prove cannot contribute" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "v", .ty = .int64, .repetition = .optional },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "v", .max_def = 1, .max_rep = 0 }};
    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(i64, &lo, 100, .little);
    std.mem.writeInt(i64, &hi, 200, .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .min = &lo, .max = &hi } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 10 };

    try testing.expect(!groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = true, .full = true, .value = .{ .int = 500 } }));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = true, .full = true, .value = .{ .int = 150 } }));
    try testing.expect(!groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = true, .full = true, .value = .{ .int = 200 } }));

    try testing.expect(!groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = false, .full = true, .value = .{ .int = 50 } }));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = false, .full = true, .value = .{ .int = 150 } }));

    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = true, .full = false, .value = .{ .int = 500 } }));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "nosuch", .desc = true, .full = true, .value = .{ .int = 500 } }));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = true, .full = true, .value = .null }));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "v", .desc = true, .nulls_first = true, .full = true, .value = .{ .int = 500 } }));
    var nully = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .min = &lo, .max = &hi, .null_count = 2 } } }};
    try testing.expect(groupBeatsThreshold(&schema, &leaves, .{ .columns = &nully, .num_rows = 10 }, .{ .column = "v", .desc = true, .nulls_first = true, .full = true, .value = .{ .int = 500 } }));
    var no_nulls = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .min = &lo, .max = &hi, .null_count = 0 } } }};
    try testing.expect(!groupBeatsThreshold(&schema, &leaves, .{ .columns = &no_nulls, .num_rows = 10 }, .{ .column = "v", .desc = true, .nulls_first = true, .full = true, .value = .{ .int = 500 } }));
    var bare = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64 } }};
    const g2 = parquet.RowGroup{ .columns = &bare, .num_rows = 10 };
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g2, .{ .column = "v", .desc = true, .full = true, .value = .{ .int = 500 } }));
}

test "a nested column is typed by its shape and no bound prunes on it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.parquet", .data = @embedFile("../testdata/lists_v1.parquet") });
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const r = try Reader.open(a, try std.fs.path.join(a, &.{ dir, "l.parquet" }));
    defer r.close();
    try testing.expectEqual(types.TypeKind.array, r.schema.fields[r.schema.indexOf("xs").?].ty.kind);
    const names = [_][]const u8{ "id", "xs", "nest", "ds", "recs", "m" };
    try testing.expectEqual(names.len, r.schema.fields.len);
    for (names, r.schema.fields) |n, f| try testing.expectEqualStrings(n, f.name);
    try testing.expectEqualStrings("list(struct(a int, b string))", try r.schema.fields[4].ty.name(a));
    const rb = [_]Bound{.{ .column = "recs", .op = .eq, .value = .{ .string = "zzz" } }};
    for (r.md.row_groups) |g| try testing.expect(groupMayMatch(r.md.schema, r.leaves, g, &rb));
    const b = [_]Bound{.{ .column = "xs", .op = .gt, .value = .{ .int = 100 } }};
    for (r.md.row_groups) |g| try testing.expect(groupMayMatch(r.md.schema, r.leaves, g, &b));
}

test "a float group's max hides NaN, which sorts above it: >, >=, DESC top-N and the file max keep it" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "x", .ty = .double, .repetition = .optional },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "x", .max_def = 1, .max_rep = 0 }};
    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(u64, &lo, @bitCast(@as(f64, 1)), .little);
    std.mem.writeInt(u64, &hi, @bitCast(@as(f64, 3)), .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .double, .stats = .{ .min = &lo, .max = &hi, .null_count = 0 } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 3 };
    const b = struct {
        fn f(op: Bound.Op, x: f64) [1]Bound {
            return .{.{ .column = "x", .op = op, .value = .{ .float = x } }};
        }
    }.f;

    try testing.expect(groupMayMatch(&schema, &leaves, g, &b(.gt, 5)));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &b(.ge, 5)));
    try testing.expect(groupMayMatch(&schema, &leaves, g, &b(.eq, std.math.nan(f64))));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &b(.lt, 1)));
    try testing.expect(!groupMayMatch(&schema, &leaves, g, &b(.eq, 0.5)));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "x", .desc = true, .full = true, .value = .{ .float = 5 } }));
    try testing.expect(!groupBeatsThreshold(&schema, &leaves, g, .{ .column = "x", .desc = false, .full = true, .value = .{ .float = 1 } }));
    try testing.expect(minMaxOf(&schema, &leaves, &.{g}, "x") == null);

    try testing.expect(!groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "x", .values = &.{.{ .float = 0.5 }} }}));
    try testing.expect(groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "x", .values = &.{.{ .float = 9 }} }}));
    try testing.expect(!groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "x", .min = .{ .float = -5 }, .max = .{ .float = 0 } }}));
    try testing.expect(groupMayHoldKeys(&schema, &leaves, g, &.{.{ .column = "x", .min = .{ .float = 7 }, .max = .{ .float = 9 } }}));
}

test "a NaN statistic bounds nothing" {
    const schema = [_]parquet.SchemaElement{
        .{ .name = "root", .num_children = 1 },
        .{ .name = "x", .ty = .double, .repetition = .optional },
    };
    const leaves = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "x", .max_def = 1, .max_rep = 0 }};
    var nan: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(u64, &nan, @bitCast(std.math.nan(f64)), .little);
    std.mem.writeInt(u64, &hi, @bitCast(@as(f64, 3)), .little);
    var chunks = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .double, .stats = .{ .min = &nan, .max = &hi } } }};
    const g = parquet.RowGroup{ .columns = &chunks, .num_rows = 3 };
    try testing.expect(groupMayMatch(&schema, &leaves, g, &.{.{ .column = "x", .op = .lt, .value = .{ .float = 0 } }}));
    try testing.expect(groupBeatsThreshold(&schema, &leaves, g, .{ .column = "x", .desc = false, .full = true, .value = .{ .float = 0 } }));
}

test "statBound: a NaN is no bound, a float max is NaN, anything else is itself" {
    try testing.expect(statBound(.{ .float = std.math.nan(f64) }, .min) == null);
    try testing.expect(statBound(.{ .float = std.math.nan(f64) }, .max) == null);
    try testing.expectEqual(@as(f64, 2), statBound(.{ .float = 2 }, .min).?.float);
    try testing.expect(std.math.isNan(statBound(.{ .float = 2 }, .max).?.float));
    try testing.expectEqual(@as(i64, 7), statBound(.{ .int = 7 }, .max).?.int);
    try testing.expectEqual(@as(i64, 7), statBound(.{ .timestamp = 7 }, .max).?.timestamp);
}

test "COUNT(col) from the footer: every row of a required column, the rows less each group's null_count, unknown when one group lacks it" {
    const req = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "r", .max_def = 0, .max_rep = 0 }};
    const opt = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "o", .max_def = 1, .max_rep = 0 }};
    const rep = [_]Leaf{.{ .schema_idx = 1, .chunk_idx = 0, .name = "l", .max_def = 1, .max_rep = 1 }};
    var a = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .null_count = 2 } } }};
    var b = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{ .null_count = 5 } } }};
    var c = [_]parquet.ColumnChunk{.{ .meta = .{ .ty = .int64, .stats = .{} } }};
    const ga = parquet.RowGroup{ .columns = &a, .num_rows = 10 };
    const gb = parquet.RowGroup{ .columns = &b, .num_rows = 10 };
    const gc = parquet.RowGroup{ .columns = &c, .num_rows = 10 };
    try testing.expectEqual(@as(?i64, 30), nonNullsOf(&req, &.{ ga, gb, gc }, 30, "r"));
    try testing.expectEqual(@as(?i64, 13), nonNullsOf(&opt, &.{ ga, gb }, 20, "o"));
    try testing.expectEqual(@as(?i64, null), nonNullsOf(&opt, &.{ ga, gc }, 20, "o"));
    try testing.expectEqual(@as(?i64, null), nonNullsOf(&rep, &.{ga}, 10, "l"));
    try testing.expectEqual(@as(?i64, null), nonNullsOf(&opt, &.{ga}, 10, "missing"));
}
