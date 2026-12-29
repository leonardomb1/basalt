//! An aggregate whose groups are the morsels of the pipeline over it, a unit of them at a
//! time: a lane folds a unit, hands its groups to what comes next, and forgets them, so
//! neither the groups nor their merge ever lie in memory all at once, and a top-N, another
//! aggregate, a sort or a write over them runs on the lanes as over any morsels.
//!
//! A unit is a row group of a Parquet file where its footer tells that no two of them share
//! a key (`plan`), as in a table written in the order of one: a group's rows then all lie
//! in one row group, and those of the next one need not be waited for. Two row groups that
//! follow each other may still share the value one ends and the other begins with; the
//! groups of such a value (`Ends`), and those of NULL where several row groups hold one,
//! are kept aside by the unit that has a part of them, put together in the order of the
//! units, and handed on as one unit more, the last. A footer that says what does not hold
//! is found out while its rows are folded (`error.KeysPastStatistics`), and the aggregate
//! then folded as if it had said nothing. Where the groups are written as they come, which
//! none of them can be taken back from, the key's column is read by itself first (`holds`).
//!
//! Rows in memory (`Morsels.mem`), a file's that a session keeps, have no footer: the
//! least and the greatest key of each morsel are found in its column, given up at the
//! first two morsels that overlap (`partedHeld`), which rows in no order do at once.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const LaneJoin = @import("join.zig").LaneJoin;
const LaneMem = @import("../parallel.zig").LaneMem;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const OneBatch = @import("../connect.zig").OneBatch;
const Pipeline = @import("morsels.zig").Pipeline;
const Profile = @import("../../exec/profile.zig").Profile;
const Reader = @import("morsels.zig").Reader;
const RunOptions = @import("../env.zig").RunOptions;
const LaneShape = @import("shape.zig").LaneShape;
const Stats = @import("../env.zig").Stats;
const Value = @import("../../exec/value.zig").Value;
const ast = @import("../../lang/ast.zig");
const chainOver = @import("morsels.zig").chainOver;
const column = @import("../../exec/column.zig");
const drive = @import("morsels.zig").drive;
const driver = @import("../../exec/driver.zig");
const eval = @import("../../exec/eval.zig");
const keyhash = @import("../../exec/keyhash.zig");
const later = @import("later.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const obs = @import("../../exec/obs.zig");
const op = @import("../../exec/op.zig");
const pagecache = @import("../../exec/pagecache.zig");
const pqdecode = @import("../../format/parquet/read.zig");
const profile = @import("../../exec/profile.zig");
const runParallelAgg = @import("agg.zig").runParallelAgg;
const runParallelDistinct = @import("distinct.zig").runParallelDistinct;
const runParallelMap = @import("map.zig").runParallelMap;
const runParallelSort = @import("sort.zig").runParallelSort;
const runParallelTopN = @import("topn.zig").runParallelTopN;
const topn = @import("topn.zig");
const schemaPtr = @import("../env.zig").schemaPtr;
const shape_of = @import("shape.zig").classify;
const types = @import("../../lang/types.zig");

/// The groups of an aggregate as `Morsels` takes them, a unit after another.
pub const Groups = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    /// The aggregate the groups are of, for them to be emitted by.
    agg: op.Aggregate,
    /// The rows a top-N over the groups keeps, when each unit is to emit its own best alone.
    best: ?Best = null,
    count: usize,
    max_lanes: usize,
    label: []const u8,
    unit: []const u8,

    pub const VTable = struct {
        /// Makes the groups of unit `u.i`: `u.set`, and in `u.left` which of them to emit.
        fill: *const fn (ptr: *anyopaque, u: *Unit) anyerror!void,
        /// Unit `u.i` is done with.
        drop: *const fn (ptr: *anyopaque, u: *Unit) void,
    };

    pub fn schema(self: *const Groups) *const types.Schema {
        return self.agg.out_schema;
    }

    /// Unit `i` as a source, which lives in `rd` until it opens the next.
    pub fn open(self: *const Groups, i: usize, rd: *Reader) !driver.Source {
        const l = try Local.of(rd);
        _ = l.work.reset(.retain_capacity);
        _ = l.state.reset(.retain_capacity);
        l.unit = .{ .of = self, .i = i, .rd = rd, .l = l };
        return .{ .ptr = &l.unit, .vtable = &Unit.vtable };
    }
};

/// The best `n` groups by `keys`, columns of the aggregate's output.
pub const Best = struct { keys: []const op.Sort.Key, n: usize };

/// The aggregates written folded a row group at a time, for a test to see that one was.
pub var by_row_group: std.atomic.Value(usize) = .init(0);

/// The groups emitted at once: few enough that their batch stays cached in what it goes
/// through next.
const piece = Batch.max_rows;

/// What a lane folds its units in, one after another.
pub const Local = struct {
    gpa: std.mem.Allocator,
    work: std.heap.ArenaAllocator,
    state: std.heap.ArenaAllocator,
    /// Lent to whoever makes a unit's groups in memory of its own, for that to be used again.
    lend: std.heap.ArenaAllocator,
    unit: Unit = undefined,

    fn of(rd: *Reader) !*Local {
        if (rd.folding) |l| return l;
        const l = try rd.gpa.create(Local);
        l.* = .{ .gpa = rd.gpa, .work = .init(rd.gpa), .state = .init(rd.gpa), .lend = .init(pagecache.process) };
        rd.folding = l;
        return l;
    }

    pub fn destroy(self: *Local) void {
        self.work.deinit();
        self.state.deinit();
        self.lend.deinit();
        self.gpa.destroy(self);
    }
};

/// A unit's groups as a source: made on its first pull, then emitted `piece` at a time.
pub const Unit = struct {
    of: *const Groups,
    i: usize,
    rd: *Reader,
    l: *Local,
    made: bool = false,
    set: op.Aggregate.GroupSet = undefined,
    /// The groups of `set` still to be emitted, by their place in it.
    left: []const u32 = &.{},

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *Unit = @ptrCast(@alignCast(ptr));
        return self.of.agg.out_schema.*;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *Unit = @ptrCast(@alignCast(ptr));
        if (!self.made) {
            self.made = true;
            try self.of.vtable.fill(self.of.ptr, self);
            if (self.of.best) |b| self.left = try topn.bestOf(self.l.state.allocator(), &self.set, b.keys, self.of.agg.by.len, self.left, b.n);
        }
        if (self.left.len == 0) return null;
        const now = self.left[0..@min(piece, self.left.len)];
        self.left = self.left[now.len..];
        var em = self.of.agg;
        em.state = arena;
        return try em.emitSets(arena, &.{self.set}, &.{now});
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *Unit = @ptrCast(@alignCast(ptr));
        self.of.vtable.drop(self.of.ptr, self);
    }

    /// Every group of the set.
    pub fn all(self: *Unit) !void {
        const out = try self.l.state.allocator().alloc(u32, self.set.len);
        for (out, 0..) |*o, g| o.* = @intCast(g);
        self.left = out;
    }
};

/// The values a row group's groups are not whole for, as another row group may hold more of
/// their rows, and the least and greatest its keys may have by its footer.
const Ends = struct {
    lo: ?Value = null,
    hi: ?Value = null,
    nulls: bool = false,
    /// Whether it has a NULL at all, shared or not.
    has_null: bool = false,
    range: ?pqdecode.MinMax = null,

    fn any(self: Ends) bool {
        return self.lo != null or self.hi != null or self.nulls;
    }

    fn holds(self: Ends, v: Value) bool {
        if (v == .null) return self.nulls;
        if (self.lo) |x| if (keyhash.valueEq(v, x)) return true;
        if (self.hi) |x| if (keyhash.valueEq(v, x)) return true;
        return false;
    }

    /// Whether a group of `v` is to be looked at by itself, not passed over with those between.
    fn apart(self: Ends, v: Value) bool {
        return v == .null or self.holds(v);
    }

    /// Whether a key may be `v` by the footer.
    fn allows(self: Ends, v: Value) bool {
        if (v == .null) return self.has_null;
        const r = self.range orelse return false;
        return (pqdecode.orderOf(v, r.min) orelse return false) != .lt and (pqdecode.orderOf(v, r.max) orelse return false) != .gt;
    }

    /// `allows` for every row of `c`, a dictionary's entries standing for its rows.
    fn allowsAll(self: Ends, c: column.Column) bool {
        const none = c.validity.allSet(c.len);
        if (!none and !self.has_null) return false;
        if (c.dict) |d| return self.allowsText([]const []const u8, d.values, d.values.len, null);
        const r = self.range orelse return for (0..c.len) |i| {
            if (c.validity.get(i)) break false;
        } else true;
        switch (c.data) {
            inline .i64, .i32 => |xs| {
                const lo = whole(r.min) orelse return false;
                const hi = whole(r.max) orelse return false;
                var past: u1 = 0;
                for (xs[0..c.len]) |x| past |= @intFromBool(x < lo) | @intFromBool(x > hi);
                if (past == 0 or none) return past == 0;
                return for (xs[0..c.len], 0..) |x, i| {
                    if ((x < lo or x > hi) and c.validity.get(i)) break false;
                } else true;
            },
            .bytes => |t| return self.allowsText(column.Bytes, t, c.len, if (none) null else c.validity),
            else => return for (0..c.len) |i| {
                if (!self.allows(c.getValue(i))) break false;
            } else true,
        }
    }

    fn whole(v: Value) ?i64 {
        return switch (v) {
            .int, .timestamp, .time => |x| x,
            .date => |x| x,
            else => null,
        };
    }

    /// Text is told by its first bytes, compared whole only where these are a bound's own.
    fn allowsText(self: Ends, comptime T: type, texts: T, n: usize, valid: ?column.Bitmap) bool {
        const r = self.range orelse return n == 0;
        if (r.min != .string or r.max != .string) return false;
        const lo = r.min.string;
        const hi = r.max.string;
        const first = head(lo);
        const last = head(hi);
        for (0..n) |i| {
            if (valid) |v| if (!v.get(i)) continue;
            const t = if (T == column.Bytes) texts.at(i) else texts[i];
            const p = head(t);
            if (p > first and p < last) continue;
            if (std.mem.order(u8, t, lo) == .lt or std.mem.order(u8, t, hi) == .gt) return false;
        }
        return true;
    }

    /// The first bytes of `t` as a number that orders as they do, zeros past its end.
    inline fn head(t: []const u8) u64 {
        if (t.len >= 8) return std.mem.readInt(u64, t[0..8], .big);
        var b = [_]u8{0} ** 8;
        @memcpy(b[0..t.len], t);
        return std.mem.readInt(u64, &b, .big);
    }
};

/// A unit's parts of the groups another has more of.
const Late = struct {
    mem: std.heap.ArenaAllocator = .init(pagecache.process),
    merge: ?op.Aggregate.GroupMerge = null,
    done: bool = false,
};

/// An aggregate over a Parquet file whose row groups part its key `lead`.
pub const RowGroups = struct {
    p: Pipeline,
    lead: usize,
    /// The file's column that is the key.
    name: []const u8,
    /// What a group's record holds and its keys are, for the groups that outlive the unit
    /// they come from.
    layout: *const op.Aggregate.Layout,
    kinds: []const types.TypeKind,
    ends: []const Ends,
    late: []Late,
    prof: ?*Profile,
    groups: Groups,
    /// What a unit read again counts its rows on.
    again: obs.RowCounter = .{},
    mtx: std.Thread.Mutex = .{},
    changed: std.Thread.Condition = .{},
    undone: usize,

    const vtable = Groups.VTable{ .fill = fill, .drop = drop };

    pub fn deinit(self: *RowGroups) void {
        for (self.late) |*l| {
            if (l.merge) |*m| m.deinit();
            l.mem.deinit();
        }
    }

    fn fill(ptr: *anyopaque, u: *Unit) anyerror!void {
        const self: *RowGroups = @ptrCast(@alignCast(ptr));
        return if (u.i < self.ends.len) self.fold(u) else self.rest(u);
    }

    fn drop(_: *anyopaque, _: *Unit) void {}

    /// Folds the rows of row group `u.i`, whose groups are whole but for those `Ends` tells,
    /// which are kept for `rest`.
    fn fold(self: *RowGroups, u: *Unit) !void {
        const l = u.l;
        const first = !self.late[u.i].done;
        if (first) if (self.late[u.i].merge) |*m| {
            m.deinit();
            self.late[u.i].merge = null;
        };
        var p = self.p;
        if (!first) p.rows_read = &self.again;
        const wa = l.work.allocator();
        var none = OneBatch{ .b = null, .sch = p.m.schema().* };
        const src = (try p.m.open(u.i, u.rd, wa)) orelse none.source();
        defer src.close();
        var agg = self.groups.agg;
        agg.child = try chainOver(p, src, wa, u.rd);
        agg.state = l.state.allocator();
        agg.gpa = l.gpa;
        const t0 = if (self.prof != null) std.time.Instant.now() catch null else null;
        const got = try agg.drainRuns(self.lead);
        if (self.prof) |pr| {
            if (t0) |s| agg.stats.ns = if (std.time.Instant.now()) |now| now.since(s) else |_| 0;
            agg.stats.rows = got.set.len;
            agg.stats.calls = 1;
            _ = try pr.absorbUnder(.{ .aggregate = &agg });
        }
        u.set = got.set;
        u.left = try self.whole(u, got, first);
        if (first) self.finished(u.i);
    }

    /// The groups of a unit no other has rows of, the others added to what `rest` puts
    /// together where `keep`. In the order of their keys these lie at the ends.
    fn whole(self: *RowGroups, u: *Unit, got: op.Aggregate.RunsFolded, keep: bool) ![]const u32 {
        const ends = self.ends[u.i];
        const n = got.set.len;
        const out = try u.l.state.allocator().alloc(u32, n);
        var from: usize = 0;
        var to: usize = n;
        if (got.in_order) {
            while (from < n and ends.apart(got.set.keyValue(from, self.lead))) from += 1;
            while (to > from and ends.apart(got.set.keyValue(to - 1, self.lead))) to -= 1;
            if (from < to) for ([_]usize{ from, to - 1 }) |g| if (!ends.allows(got.set.keyValue(g, self.lead))) return self.pastFooter();
        } else from = n;
        var w: usize = 0;
        var g: usize = 0;
        while (g < n) : (g += 1) {
            if (g == from) {
                for (out[w..][0 .. to - from], from..) |*o, x| o.* = @intCast(x);
                w += to - from;
                g = to;
                if (g == n) break;
            }
            const v = got.set.keyValue(g, self.lead);
            if (!ends.allows(v)) return self.pastFooter();
            if (!ends.holds(v)) {
                out[w] = @intCast(g);
                w += 1;
            } else if (keep) {
                if (got.in_order) try op.Aggregate.hashRecord(&got.set, g);
                try self.setAside(u.i, &got.set, g);
            }
        }
        return out[0..w];
    }

    /// Whether the key's values lie where the footer says, by a read of its column alone;
    /// false for a file read over the network, which that would ask for twice. Rows in
    /// memory were looked at themselves.
    pub fn holds(self: *const RowGroups, env: *Env, lanes: usize) !bool {
        if (self.p.m.* == .mem) return true;
        var pq = self.p.m.parquet;
        if (pq.max_lanes != std.math.maxInt(usize)) return false;
        const arena = env.arena;
        const want = try arena.dupe([]const u8, &.{self.name});
        const like = try pqdecode.Reader.openAgain(arena, pq.like.?, want);
        defer like.close();
        pq.like = like;
        pq.project = want;
        pq.src_schema = try schemaPtr(arena, like.schema);
        pq.codes_only = &.{};
        pq.tally = null;
        const m = Morsels{ .parquet = pq };
        var unseen = obs.RowCounter{};
        var held = Held{ .ends = self.ends };
        _ = drive(arena, .{ .m = &m, .recs = &.{}, .errctx = null, .rows_read = &unseen, .reads = &.{0}, .texts = &.{} }, .{ .ptr = &held, .vtable = &Held.vtable }, lanes) catch |e| return if (e == error.KeysPastStatistics) false else e;
        return true;
    }

    fn pastFooter(self: *const RowGroups) anyerror {
        var text: [512]u8 = undefined;
        return eval.explain(error.KeysPastStatistics, msgfmt.bufPrint(&text, "`{s}` has values past the least or the greatest its row group's statistics give, so the file's footer is wrong: write the file again, or group by an expression over the column", .{self.name}) catch "the file's statistics are wrong");
    }

    fn setAside(self: *RowGroups, i: usize, set: *const op.Aggregate.GroupSet, g: usize) !void {
        const late = &self.late[i];
        if (late.merge == null) {
            late.merge = try op.Aggregate.GroupMerge.init(late.mem.allocator(), set, self.groups.agg.aggs);
            const m = &late.merge.?;
            m.own = true;
            m.set.key_kinds = self.kinds;
            switch (m.set.store) {
                .single => unreachable,
                inline else => |st| st.payload = self.layout,
            }
        }
        _ = try late.merge.?.add(set, g);
    }

    fn finished(self: *RowGroups, i: usize) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        self.late[i].done = true;
        self.undone -= 1;
        if (self.undone == 0) self.changed.broadcast();
    }

    /// How long a lane that waits for the others' units goes without looking whether one
    /// has failed.
    const look_ns = 2 * std.time.ns_per_ms;

    /// The groups several units have a part of, once every unit is folded, a group's parts
    /// put together in the order of the units.
    fn rest(self: *RowGroups, u: *Unit) !void {
        {
            self.mtx.lock();
            defer self.mtx.unlock();
            while (self.undone > 0) {
                if (u.rd.failed) |f| if (f.load(.seq_cst)) return;
                self.changed.timedWait(&self.mtx, look_ns) catch {};
            }
        }
        const a = u.l.state.allocator();
        var all: ?op.Aggregate.GroupMerge = null;
        for (self.late) |*late| if (late.merge) |*m| {
            if (all == null) {
                all = try op.Aggregate.GroupMerge.init(a, &m.set, self.groups.agg.aggs);
                all.?.own = true;
            }
            try all.?.addSet(&m.set);
        };
        if (all) |*m| {
            u.set = try m.result();
            try u.all();
        }
    }
};

/// Reads a column of row groups for `RowGroups.holds`.
const Held = struct {
    ends: []const Ends,

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *const Held = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        var told: u64 = 0;
        while (try chain.next(mem.batch.allocator())) |b| : (_ = mem.batch.reset(.retain_capacity)) {
            const c = b.columns[0];
            const id = if (c.dict) |d| d.id else 0;
            if (id != 0 and id == told and (self.ends[i].has_null or c.validity.allSet(c.len))) continue;
            if (!self.ends[i].allowsAll(c)) return error.KeysPastStatistics;
            told = id;
        }
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}
    fn finalize(_: *anyopaque) anyerror!void {}
};

/// The part of the memory the groups of one row group may take, whatever the lanes, for the
/// way a sum is added up not to follow their number.
const unit_share = 16;

/// The aggregate `agg` of `p`'s rows by row group, where the footer of the file they come
/// from shows that they part one of its keys, and the groups of a row group take little
/// enough of the memory; null where they do not.
pub fn plan(env: *Env, p: Pipeline, agg: op.Aggregate) !?*RowGroups {
    if (agg.by.len == 0) return null;
    switch (p.m.*) {
        .parquet => |pq| if (pq.like == null or pq.layout != null or pq.root != null or pq.items.len < 2) return null,
        .mem => |h| if (h.count() < 2) return null,
        else => return null,
    }
    for (p.joins) |j| if (j.spill != null or j.shared_matched != null) return null;
    const arena = env.arena;
    var rd = Reader.init(env.gpa);
    defer rd.deinit();
    var none = OneBatch{ .b = null, .sch = p.m.schema().* };
    const chain = try chainOver(p, none.source(), arena, &rd);
    const lead, const name, const ends = for (agg.by, 0..) |ci, k| {
        const name = later.sourceOf(chain, ci) orelse continue;
        const kind = agg.in_schema.fields[ci].ty.kind;
        const ends = switch (p.m.*) {
            .mem => |h| try partedHeld(arena, h, name, kind),
            else => try parted(arena, p.m.parquet.like.?, p.m.parquet, name, kind),
        };
        break .{ k, name, ends orelse continue };
    } else return null;
    var shared = false;
    for (ends) |e| shared = shared or e.any();
    for (agg.aggs) |a| if (a.distinct and shared) return null;
    const layout = try arena.create(op.Aggregate.Layout);
    layout.* = try .init(arena, agg.aggs);
    var most: u64 = 1;
    switch (p.m.*) {
        .mem => |h| for (0..h.count()) |i| {
            var rows: u64 = 0;
            for (h.at(i)) |b| rows += b.len;
            most = @max(most, rows);
        },
        else => for (p.m.parquet.items) |it| {
            var rows: u64 = 0;
            for (p.m.parquet.like.?.md.row_groups[it.rg .. it.rg_end orelse return null]) |g| rows += @intCast(@max(g.num_rows, 0));
            most = @max(most, rows);
        },
    }
    most *|= 48 + 16 * agg.by.len + layout.size;
    if (env.space != null and most > env.op_memory / unit_share) return null;
    const late = try arena.alloc(Late, ends.len);
    for (late) |*l| l.* = .{};
    const kinds = try arena.alloc(types.TypeKind, agg.by.len);
    for (agg.by, kinds) |ci, *k| k.* = agg.in_schema.fields[ci].ty.kind;
    const lanes = if (p.m.* == .parquet) p.m.parquet.max_lanes else std.math.maxInt(usize);
    const out = try arena.create(RowGroups);
    out.* = .{
        .p = p,
        .lead = lead,
        .name = name,
        .layout = layout,
        .kinds = kinds,
        .ends = ends,
        .late = late,
        .prof = env.profile,
        .undone = ends.len,
        .groups = .{
            .ptr = out,
            .vtable = &RowGroups.vtable,
            .agg = agg,
            .count = ends.len + @intFromBool(shared),
            .max_lanes = @min(lanes, if (env.space != null) @max(env.op_memory / most, unit_share) else lanes),
            .label = p.m.label(),
            .unit = "row groups",
        },
    };
    return out;
}

/// What each morsel of `pq` may share with others of column `name`, null unless no two of
/// them do but for one value at an end.
fn parted(arena: std.mem.Allocator, like: *const pqdecode.Reader, pq: @FieldType(Morsels, "parquet"), name: []const u8, kind: types.TypeKind) !?[]const Ends {
    const ends = try arena.alloc(Ends, pq.items.len);
    for (pq.items, ends) |it, *e| {
        const span = pqdecode.groupsSpan(like, name, it.rg, it.rg_end orelse return null) orelse return null;
        e.* = .{ .nulls = span.nulls, .has_null = span.nulls, .range = span.range };
    }
    return if (try tellApart(arena, ends, kind)) ends else null;
}

/// `parted` of the morsels `h`, whose column `name` is looked through for what a footer
/// would say of it.
fn partedHeld(arena: std.mem.Allocator, h: Morsels.Held, name: []const u8, kind: types.TypeKind) !?[]const Ends {
    const ci = h.schema.indexOf(name) orelse return null;
    if (mixed(h.at(0), h.at(1), ci)) return null;
    const ends = try arena.alloc(Ends, h.count());
    var last: ?pqdecode.MinMax = null;
    for (ends, 0..) |*e, i| {
        e.* = .{};
        for (h.at(i)) |b| {
            const c = b.columns[ci];
            const nulls = !c.validity.allSet(c.len);
            e.nulls = e.nulls or nulls;
            const r = rangeOf(c, kind, nulls) orelse if (nulls) continue else return null;
            const was = e.range orelse {
                e.range = r;
                continue;
            };
            e.range = .{
                .min = if ((pqdecode.orderOf(r.min, was.min) orelse return null) == .lt) r.min else was.min,
                .max = if ((pqdecode.orderOf(r.max, was.max) orelse return null) == .gt) r.max else was.max,
            };
        }
        e.has_null = e.nulls;
        const r = e.range orelse continue;
        defer last = r;
        const l = last orelse continue;
        const after = (pqdecode.orderOf(l.max, r.min) orelse return null) != .gt;
        const ahead = (pqdecode.orderOf(r.max, l.min) orelse return null) != .gt;
        if (!after and !ahead) return null;
    }
    return if (try tellApart(arena, ends, kind)) ends else null;
}

/// Whether a few values of column `ci` of two morsels already show that neither's all come
/// before the other's: for rows in no order, it saves looking through any whole morsel.
fn mixed(a: []const Batch, b: []const Batch, ci: usize) bool {
    var less = false;
    var more = false;
    for (0..looks) |i| for (0..looks) |j| {
        const x = lookAt(a, ci, i) orelse continue;
        const y = lookAt(b, ci, j) orelse continue;
        switch (pqdecode.orderOf(x, y) orelse return true) {
            .lt => less = true,
            .gt => more = true,
            .eq => {},
        }
    };
    return less and more;
}

/// The values of a morsel `mixed` looks at.
const looks = 8;

/// The `i`th of `looks` values spread over the first batch of `m`; null for a NULL.
fn lookAt(m: []const Batch, ci: usize, i: usize) ?Value {
    const c = m[0].columns[ci];
    if (c.len == 0) return null;
    const v = c.getValue(i * (c.len - 1) / (looks - 1));
    return if (v == .null) null else v;
}

/// The least and the greatest value of `c`, a column of `kind`; null when every one is
/// NULL, or for a kind no footer is read for (`tells`).
fn rangeOf(c: column.Column, kind: types.TypeKind, nulls: bool) ?pqdecode.MinMax {
    switch (c.data) {
        inline .i64, .i32 => |xs| {
            const T = @TypeOf(xs[0]);
            var lo: T = std.math.maxInt(T);
            var hi: T = std.math.minInt(T);
            var any = false;
            if (nulls) {
                for (xs[0..c.len], 0..) |x, i| if (c.validity.get(i)) {
                    lo = @min(lo, x);
                    hi = @max(hi, x);
                    any = true;
                };
            } else {
                for (xs[0..c.len]) |x| {
                    lo = @min(lo, x);
                    hi = @max(hi, x);
                }
                any = c.len > 0;
            }
            return if (any) .{ .min = asKind(kind, lo) orelse return null, .max = asKind(kind, hi) orelse return null } else null;
        },
        .bytes => |t| {
            if (kind != .string) return null;
            var lo: ?[]const u8 = null;
            var hi: []const u8 = "";
            for (0..c.len) |i| {
                if (nulls and !c.validity.get(i)) continue;
                const x = t.at(i);
                if (lo == null) {
                    lo = x;
                    hi = x;
                } else if (std.mem.order(u8, x, hi) == .gt) {
                    hi = x;
                } else if (std.mem.order(u8, x, lo.?) == .lt) lo = x;
            }
            return .{ .min = .{ .string = lo orelse return null }, .max = .{ .string = hi } };
        },
        else => return null,
    }
}

fn asKind(kind: types.TypeKind, x: i64) ?Value {
    return switch (kind) {
        .int => .{ .int = x },
        .date => .{ .date = @intCast(x) },
        .timestamp => .{ .timestamp = x },
        .time => .{ .time = x },
        else => null,
    };
}

/// Whether no two of `ends` share a value but the one that one ends and the next begins
/// with, which is then marked in both, or NULL, marked where two or more have it.
fn tellApart(arena: std.mem.Allocator, ends: []Ends, kind: types.TypeKind) !bool {
    const order = try arena.alloc(u32, ends.len);
    var n: usize = 0;
    var with_null: usize = 0;
    for (ends, 0..) |*e, i| {
        with_null += @intFromBool(e.nulls);
        const r = e.range orelse continue;
        if (!tells(kind, r.min) or !tells(kind, r.max)) return false;
        order[n] = @intCast(i);
        n += 1;
    }
    if (with_null < 2) for (ends) |*e| {
        e.nulls = false;
    };
    std.sort.pdq(u32, order[0..n], @as([]const Ends, ends), before);
    for (order[0..n -| 1], order[@min(n, 1)..n]) |i, j| switch (pqdecode.orderOf(ends[i].range.?.max, ends[j].range.?.min) orelse return false) {
        .lt => {},
        .eq => {
            ends[i].hi = ends[i].range.?.max;
            ends[j].lo = ends[j].range.?.min;
        },
        .gt => return false,
    };
    return true;
}

fn before(ends: []const Ends, i: u32, j: u32) bool {
    const a = ends[i].range.?;
    const b = ends[j].range.?;
    return switch (pqdecode.orderOf(a.min, b.min) orelse .eq) {
        .lt => true,
        .gt => false,
        .eq => (pqdecode.orderOf(a.max, b.max) orelse .eq) == .lt,
    };
}

/// Whether statistic `v` bounds the keys of a column of `kind` as grouped: an exact kind's,
/// read as that kind.
fn tells(kind: types.TypeKind, v: Value) bool {
    return switch (kind) {
        .int => v == .int,
        .date => v == .date,
        .timestamp => v == .timestamp,
        .time => v == .time,
        .string => v == .string,
        else => false,
    };
}

/// The shape of the pipeline over the groups of `agg`, `tail` and a write, when the lanes
/// run it over any morsels.
pub fn shapeOver(arena: std.mem.Allocator, agg: ast.Stage, tail: []const ast.Stage) !?LaneShape {
    const shape = shape_of(try std.mem.concat(arena, ast.Stage, &.{ &.{agg}, tail, &.{agg} })) orelse return null;
    return switch (shape) {
        .map, .sink, .distinct, .top_n, .sort => shape,
        .map_join, .limit => null,
    };
}

/// Runs `shape` over `g` into `w`; false where it can only run serially, nothing written.
pub fn write(env: *Env, g: *const Groups, agg: ast.Stage, shape: LaneShape, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) anyerror!bool {
    const m = Morsels{ .groups = g };
    return switch (shape) {
        .map => |x| runParallelMap(env, m, agg, x, null, null, w, opts, stats, lanes_used),
        .sink => |x| runParallelAgg(env, &m, null, x, w, opts, stats, lanes_used),
        .distinct => |x| runParallelDistinct(env, &m, x.prefix, x.dist, x.tail, w, opts, stats, lanes_used),
        .top_n => |x| runParallelTopN(env, &m, null, x, w, opts, stats, lanes_used),
        .sort => |x| runParallelSort(env, &m, null, x, w, opts, stats, lanes_used),
        .map_join, .limit => unreachable,
    };
}

test "held morsels part a key as a look at every value says, NULLs, shared ends, either order and text among them" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var rnd = std.Random.DefaultPrng.init(0x9a47);
    const rand = rnd.random();
    var parted_n: usize = 0;
    for (0..400) |round| {
        _ = ar.reset(.retain_capacity);
        const a = ar.allocator();
        const kind = ([_]types.TypeKind{ .int, .date, .timestamp, .string })[round % 4];
        const sch = types.Schema{ .fields = &.{.{ .name = "k", .ty = types.Type.init(kind).asNullable() }} };
        const nulls = rand.uintLessThan(u8, 3);
        const down = rand.boolean();
        const mixing = rand.uintLessThan(u8, 4) == 0;
        var at: i64 = -500;
        const batches = try a.alloc(Batch, 6 + rand.uintLessThan(usize, 6));
        for (batches) |*b| {
            const n = 1 + rand.uintLessThan(usize, 40);
            var bd = column.Builder.init(a, sch.fields[0].ty);
            for (0..n) |_| {
                at += rand.uintLessThan(u8, 3);
                const x = (if (mixing) rand.intRangeAtMost(i64, -500, 500) else at) * @as(i64, if (down) -1 else 1);
                if (nulls > 0 and rand.uintLessThan(u8, if (nulls == 1) 60 else 2) == 0) {
                    try bd.append(.null);
                } else try bd.append(if (kind == .string) .{ .string = try std.fmt.allocPrint(a, "{d:0>5}", .{@as(u64, @intCast(x + 50_000))}) } else asKind(kind, x).?);
            }
            const cols = try a.alloc(column.Column, 1);
            cols[0] = try bd.finish();
            b.* = .{ .schema = &sch, .columns = cols, .len = n };
        }
        const h = try Morsels.Held.cut(a, batches, &sch, 30);
        if (h.count() < 2) continue;

        const Seen = struct { min: ?Value = null, max: ?Value = null, null_: bool = false };
        const seen = try a.alloc(Seen, h.count());
        for (seen, 0..) |*s, i| {
            s.* = .{};
            for (h.at(i)) |b| for (0..b.len) |r| {
                const v = b.columns[0].getValue(r);
                if (v == .null) {
                    s.null_ = true;
                    continue;
                }
                if (s.min == null or pqdecode.orderOf(v, s.min.?).? == .lt) s.min = v;
                if (s.max == null or pqdecode.orderOf(v, s.max.?).? == .gt) s.max = v;
            };
        }
        var apart = true;
        for (seen, 0..) |x, i| for (seen[i + 1 ..]) |y| {
            if (x.min == null or y.min == null) continue;
            if (pqdecode.orderOf(x.max.?, y.min.?).? == .gt and pqdecode.orderOf(y.max.?, x.min.?).? == .gt) apart = false;
        };
        const got = (try partedHeld(a, h, "k", kind)) orelse {
            if (mixing) continue;
            try std.testing.expect(!apart);
            continue;
        };
        parted_n += 1;
        try std.testing.expect(apart);
        for (got, seen, 0..) |e, s, i| {
            try std.testing.expectEqual(s.null_, e.has_null);
            try std.testing.expectEqual(s.min == null, e.range == null);
            if (e.range) |r| {
                try std.testing.expect(keyhash.valueEq(r.min, s.min.?) and keyhash.valueEq(r.max, s.max.?));
            }
            for (seen, 0..) |o, j| if (i != j) {
                if (s.max != null and o.min != null and keyhash.valueEq(s.max.?, o.min.?)) try std.testing.expect(e.holds(s.max.?));
            };
        }
    }
    try std.testing.expect(parted_n > 150);
}
