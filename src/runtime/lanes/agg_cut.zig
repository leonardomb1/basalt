//! A cut of a parallel GROUP BY whose tail keeps a few groups by their count, so the
//! lanes fold only the groups the answer can hold (`lanes/agg.zig` tries it ahead of
//! its own sink and runs that sink when it declines).
//!
//! Under `ORDER BY COUNT(*) DESC … LIMIT k OFFSET o` a first read counts the rows of
//! each of `cell_count` cells the keys' hash picks; a cell's count bounds the count of
//! every group in it. A second read folds only the rows of the cells counting at
//! least the (o+k)-th largest cell count, each morsel on its own, merged in morsel
//! order. The cut is exact once the (o+k)-th largest count among the groups folded
//! passes the count of every cell left out: no group left out reaches the answer or
//! ties with its last group. Short of that it widens once, to every cell counting at
//! least that count, which makes it hold, or declines.
//!
//! The answer is the whole aggregate's. Only aggregates whose result does not follow
//! the order rows add in are taken, and only arguments read as the column they name,
//! so none fails on a row the cut skips; one whose result can fail to finish (an
//! integer `SUM` past its range) only where the whole aggregate, too, finishes no more
//! than each partition's best groups (`topNTail`), not all of them. Groups come in
//! hash-partition order, as the merged partitions emit them; within a partition, which
//! the whole aggregate leaves to the lanes' timing, by first appearance in input
//! order, the same at every `-j`.
//!
//! It declines up front a source not read twice alike (only local files and rows held
//! in memory are), an input too small for a second read to pay
//! (`RunOptions.cut_min_rows`) and fixed-width keys under a filter (`pays`); in the
//! first read, keys near unique: the first morsel's come once each, which stops it,
//! or the cells it would fold hold most rows.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const LaneMem = @import("../parallel.zig").LaneMem;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const RunOptions = @import("../env.zig").RunOptions;
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const Stats = @import("../env.zig").Stats;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const chainAt = @import("../plan.zig").chainAt;
const column = @import("../../exec/column.zig");
const drive = @import("morsels.zig").drive;
const driver = @import("../../exec/driver.zig");
const exact = @import("agg.zig").exact;
const keytable = @import("../../exec/keytable.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const obs = @import("../../exec/obs.zig");
const op = @import("../../exec/op.zig");
const openTailSink = @import("agg.zig").openTailSink;
const pagecache = @import("../../exec/pagecache.zig");
const profile = @import("../../exec/profile.zig");
const sorting = @import("../../base/sorting.zig");
const types = @import("../../lang/types.zig");
const writeTail = @import("agg.zig").writeTail;
const topNTail = @import("topn.zig").topNTail;

const cell_bits = 18;
const cell_count: usize = 1 << cell_bits;

/// The most groups (offset and limit) a cut keeps: past it the cells it folds hold
/// too many rows to leave out.
const keep_max: usize = cell_count >> 8;

/// The cells a cut folds first, as many times the groups it keeps: the cell left out
/// with the most rows then counts less, so the cut holds without a third read more
/// often, for a few more rows folded.
const pick_spread: usize = 4;

/// The first morsel's rows whose keys, all coming once, tell keys near unique.
const probe_rows: usize = 1 << 12;

/// The cut keeps the groups of cells holding at most this share of the rows.
const fold_share: u64 = 4;

/// What the tail keeps: the first `keep` groups by the count at aggregate `count_at`.
pub const TopK = struct { keep: usize, count_at: usize };

/// The top groups `tail` keeps of `plan`'s: projections only passing columns through
/// (an expression over a group the cut never emits could have failed), an ORDER BY
/// whose first key is a `COUNT(*)` descending, and its LIMIT.
pub fn topK(arena: std.mem.Allocator, plan: op.Aggregate, tail: []const analyze.Resolved) !?TopK {
    var at = try arena.alloc(?usize, plan.out_schema.fields.len);
    for (at, 0..) |*x, i| x.* = i;
    var i: usize = 0;
    while (i < tail.len and tail[i].plan == .project) : (i += 1) {
        const cols = tail[i].plan.project;
        const next = try arena.alloc(?usize, cols.len);
        for (cols, next) |c, *x| x.* = switch (c.source) {
            .passthrough => |k| at[k],
            .expr => return null,
        };
        at = next;
    }
    if (i + 2 != tail.len or tail[i].plan != .sort or tail[i + 1].plan != .limit) return null;
    const keys = tail[i].plan.sort;
    if (keys.len == 0 or !keys[0].desc) return null;
    const col = at[keys[0].idx] orelse return null;
    if (col < plan.by.len) return null;
    const a = plan.aggs[col - plan.by.len];
    if (a.func != .count or a.arg != null or a.distinct) return null;
    const lim = tail[i + 1].stage.node.limit;
    if (lim.with_ties or lim.count_expr != null or lim.offset_expr != null) return null;
    const keep = lim.count +| lim.offset;
    if (keep == 0 or keep > keep_max) return null;
    return .{ .keep = @intCast(keep), .count_at = col - plan.by.len };
}

/// Whether `plan`'s groups come out the same however their rows are cut: every
/// aggregate exact (`agg.exact`), no DISTINCT, and each argument a column taken as
/// it stands, so a row the cut leaves unread could not have failed the query.
fn foldsAsWhole(plan: op.Aggregate) bool {
    if (plan.by.len == 0 or !exact(plan.aggs)) return false;
    for (plan.aggs) |a| {
        if (a.distinct) return false;
        const e = a.arg orelse continue;
        if (e.* != .field) return false;
        const ci = plan.in_schema.resolve(e.field.parts) orelse return false;
        if (!op.Aggregate.takesAsIs(a, plan.in_schema.fields[ci].ty.kind)) return false;
    }
    return true;
}

/// Whether a second read can cost less than the aggregate it spares: not when every
/// key is fixed-width and a filter thins the rows first. Such an aggregate folds what
/// the filter leaves for less than the read (the ClickBench `GROUP BY SearchEngineID,
/// ClientIP` under `WHERE SearchPhrase <> ''` folded in a quarter of its run).
fn pays(plan: op.Aggregate, recs: []const analyze.Resolved) bool {
    const filtered = for (recs) |r| {
        if (r.plan == .filter) break true;
    } else false;
    if (!filtered) return true;
    for (plan.by) |ci| switch (plan.in_schema.fields[ci].ty.kind) {
        .string, .bytes => return true,
        else => {},
    };
    return false;
}

/// Whether `m` reads the same rows a second time: a local file's, or rows held.
fn rereads(m: *const Morsels) bool {
    return switch (m.*) {
        .parquet => |p| p.max_lanes == std.math.maxInt(usize),
        .csv, .mem => true,
        .sql, .parts => false,
    };
}

inline fn cellOf(h: u64) usize {
    return @intCast(h >> (64 - cell_bits));
}

/// The cells a cut folds, one bit each, the rows they hold and the largest count of
/// a cell left out.
const Pick = struct {
    bits: []const u64,
    rows: u64,
    left_max: u64,

    fn has(self: Pick, cell: usize) bool {
        return self.bits[cell >> 6] & (@as(u64, 1) << @intCast(cell & 63)) != 0;
    }

    /// The cells counting at least `floor` (at least 1).
    fn atLeast(arena: std.mem.Allocator, counts: []const u64, floor: u64) !Pick {
        const bits = try arena.alloc(u64, cell_count / 64);
        @memset(bits, 0);
        var rows: u64 = 0;
        var left: u64 = 0;
        for (counts, 0..) |c, i| {
            if (c >= @max(floor, 1)) {
                bits[i >> 6] |= @as(u64, 1) << @intCast(i & 63);
                rows += c;
            } else left = @max(left, c);
        }
        return .{ .bits = bits, .rows = rows, .left_max = left };
    }
};

fn orderU64(_: void, a: u64, b: u64) std.math.Order {
    return std.math.order(a, b);
}

/// The `k`-th largest of `xs`, zeros left out; 0 when fewer than `k` are not zero.
fn kthLargest(a: std.mem.Allocator, xs: []const u64, k: usize) !u64 {
    var heap = std.PriorityQueue(u64, void, orderU64).init(a, {});
    defer heap.deinit();
    try heap.ensureTotalCapacity(k);
    for (xs) |x| {
        if (x == 0) continue;
        if (heap.count() < k) {
            try heap.add(x);
        } else if (x > heap.peek().?) {
            _ = heap.remove();
            try heap.add(x);
        }
    }
    return if (heap.count() < k) 0 else heap.peek().?;
}

/// The first read: every worker counts its rows into cells of its own, added up as
/// it finishes. The worker reading the first morsel also counts its first
/// `probe_rows` rows by key, and stops every worker once fewer than `keep` keys came
/// twice there.
const CountSink = struct {
    by: []const usize,
    keep: usize,
    cells: []u64,
    rows: u64 = 0,
    mtx: std.Thread.Mutex = .{},
    /// A worker counted past what its cells hold.
    over: bool = false,
    unique: std.atomic.Value(bool) = .init(false),

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };

    fn parallelSink(self: *CountSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(_: *anyopaque) anyerror!void {}

    fn sink(ptr: *anyopaque, local: *anyopaque, _: usize, chain: op.Op, at: *const usize) anyerror!void {
        const self: *CountSink = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        const gpa = mem.gpa.allocator();
        const mine = try gpa.alloc(u32, cell_count);
        defer gpa.free(mine);
        @memset(mine, 0);
        var hasher = try keytable.ColumnHasher.init(gpa, self.by.len);
        defer hasher.deinit(gpa);
        var probe = Probe{};
        defer probe.seen.deinit(gpa);
        var n: u64 = 0;
        while (!self.unique.load(.monotonic)) {
            defer _ = mem.batch.reset(.retain_capacity);
            const b = (try chain.next(mem.batch.allocator())) orelse break;
            const hs = try mem.batch.allocator().alloc(u64, b.len);
            try hasher.hash(gpa, b.columns, self.by, b.len, hs);
            for (hs) |h| mine[cellOf(h)] += 1;
            n += b.len;
            if (!probe.done) {
                if (at.* == 0) try probe.add(gpa, hs) else probe.done = true;
                if (probe.done and probe.unique(self.keep)) self.unique.store(true, .monotonic);
            }
        }
        if (!probe.done and probe.rows > 0 and probe.unique(self.keep)) self.unique.store(true, .monotonic);
        self.mtx.lock();
        defer self.mtx.unlock();
        if (n > std.math.maxInt(u32)) self.over = true;
        self.rows += n;
        for (self.cells, mine) |*c, x| c.* += x;
    }
};

/// The first morsel's keys, by their hash, counted over its first `probe_rows` rows.
const Probe = struct {
    seen: std.AutoHashMapUnmanaged(u64, u32) = .empty,
    rows: usize = 0,
    done: bool = false,

    fn add(self: *Probe, a: std.mem.Allocator, hs: []const u64) !void {
        for (hs) |h| {
            const g = try self.seen.getOrPut(a, h);
            if (!g.found_existing) g.value_ptr.* = 0;
            g.value_ptr.* += 1;
        }
        self.rows += hs.len;
        if (self.rows >= probe_rows) self.done = true;
    }

    /// Whether at least `keep` keys came and fewer than `keep` came twice.
    fn unique(self: *const Probe, keep: usize) bool {
        if (self.seen.count() < keep) return false;
        var twice: usize = 0;
        var it = self.seen.valueIterator();
        while (it.next()) |v| twice += @intFromBool(v.* >= 2);
        return twice < keep;
    }
};

/// The second read: each morsel's rows of the cells picked, folded by the serial
/// aggregate into groups of its own in first-seen order.
const CandSink = struct {
    plan: op.Aggregate,
    pick: Pick,
    parts: []?*Part,
    gpa: std.mem.Allocator,
    budget: usize,
    held: std.atomic.Value(usize) = .init(0),
    prof: ?*profile.Profile = null,
    /// The profile's aggregate and the chain read below it, grafted once the read is done.
    top: ?profile.Id = null,
    below: ?profile.Id = null,
    mtx: std.Thread.Mutex = .{},

    const Part = struct { state: std.heap.ArenaAllocator, set: ?op.Aggregate.GroupSet = null };

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };

    fn parallelSink(self: *CandSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn deinit(self: *CandSink) void {
        for (self.parts) |pp| if (pp) |pt| {
            pt.state.deinit();
            self.gpa.destroy(pt);
        };
        self.gpa.free(self.parts);
    }

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(_: *anyopaque) anyerror!void {}

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *CandSink = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        const gpa = mem.gpa.allocator();
        const pt = try self.gpa.create(Part);
        pt.* = .{ .state = .init(pagecache.process) };
        self.parts[i] = pt;
        var src = Cands{ .chain = chain, .by = self.plan.by, .pick = self.pick, .schema = self.plan.in_schema.*, .gpa = gpa, .hasher = try keytable.ColumnHasher.init(gpa, self.plan.by.len) };
        defer src.hasher.deinit(gpa);
        var scan = op.Scan{ .src = src.source(), .label = "the rows of the cells picked" };
        var agg = self.plan;
        agg.child = .{ .scan = &scan };
        agg.state = pt.state.allocator();
        agg.gpa = gpa;
        const t0 = if (self.prof != null) std.time.Instant.now() catch null else null;
        pt.set = try agg.drainSet();
        if (self.prof) |p| {
            if (t0) |s| agg.stats.ns = if (std.time.Instant.now()) |now| now.since(s) else |_| 0;
            agg.stats.rows = pt.set.?.len;
            agg.stats.calls = 1;
            const top = try p.absorb(.{ .aggregate = &agg });
            const below = try p.absorbBelow(chain);
            self.mtx.lock();
            defer self.mtx.unlock();
            self.top = top;
            self.below = below;
        }
        if (self.budget > 0) {
            const n = pt.state.queryCapacity();
            if (self.held.fetchAdd(n, .monotonic) + n > self.budget) return error.AggregatePastMemory;
        }
    }
};

/// A morsel's rows whose key falls in a cell picked, each column with its text written
/// out and no dictionary view: the aggregate interning a whole chunk's dictionary for
/// the few rows kept cost more than the rows.
const Cands = struct {
    chain: op.Op,
    by: []const usize,
    pick: Pick,
    schema: types.Schema,
    gpa: std.mem.Allocator,
    hasher: keytable.ColumnHasher,

    fn source(self: *Cands) driver.Source {
        return .{ .ptr = self, .vtable = &vt };
    }

    const vt = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *Cands = @ptrCast(@alignCast(ptr));
        return self.schema;
    }

    fn closeFn(_: *anyopaque) void {}

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *Cands = @ptrCast(@alignCast(ptr));
        while (try self.chain.next(arena)) |b| {
            const hs = try arena.alloc(u64, b.len);
            try self.hasher.hash(self.gpa, b.columns, self.by, b.len, hs);
            const keep = try arena.alloc(bool, b.len);
            var kept: usize = 0;
            for (hs, keep) |h, *k| {
                k.* = self.pick.has(cellOf(h));
                kept += @intFromBool(k.*);
            }
            if (kept == 0) continue;
            const cols = try arena.alloc(column.Column, b.columns.len);
            if (kept == b.len) @memcpy(cols, b.columns) else try column.gatherColumns(arena, b.columns, cols, keep, kept);
            for (cols) |*c| if (c.dict != null) {
                c.* = try column.spell(arena, c.*);
                c.dict = null;
            };
            return .{ .schema = b.schema, .columns = cols, .len = kept };
        }
        return null;
    }
};

/// The groups the parts hold, merged in morsel order, so a group's place is its first
/// appearance in input order.
fn mergeParts(arena: std.mem.Allocator, parts: []const ?*CandSink.Part, aggs: []const op.Aggregate.Agg) !?op.Aggregate.GroupSet {
    var merge: ?op.Aggregate.GroupMerge = null;
    for (parts) |pp| {
        const set = &((pp orelse continue).set orelse continue);
        if (set.len == 0) continue;
        if (merge == null) merge = try op.Aggregate.GroupMerge.init(arena, set, aggs);
        try merge.?.addSet(set);
    }
    return if (merge) |*m| try m.result() else null;
}

fn hashOf(set: *const op.Aggregate.GroupSet, g: usize) u64 {
    return switch (set.store) {
        .fixed => |st| st.hashAt(g),
        .boxed => |st| st.hashAt(g),
        .single => 0,
    };
}

const PartOrder = struct {
    set: *const op.Aggregate.GroupSet,

    fn less(self: PartOrder, a: u32, b: u32) bool {
        return op.Aggregate.partOf(hashOf(self.set, a)) < op.Aggregate.partOf(hashOf(self.set, b));
    }
};

/// The groups of `set` by hash partition, in their order within one.
fn partitionOrder(arena: std.mem.Allocator, set: *const op.Aggregate.GroupSet) ![]u32 {
    const order = try arena.alloc(u32, set.len);
    for (order, 0..) |*o, g| o.* = @intCast(g);
    try sorting.stable(u32, arena, order, PartOrder{ .set = set }, PartOrder.less);
    return order;
}

/// Run the top-k cut of `plan` over `m`, whose rows reach it through `recs`, and write
/// its groups through `tail` into `w`; false when it declines, nothing written.
pub fn run(env: *Env, m: *const Morsels, recs: []const analyze.Resolved, plan: op.Aggregate, tail: []const ast.Stage, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) !bool {
    const arena = env.arena;
    if (!foldsAsWhole(plan) or !rereads(m) or !pays(plan, recs)) return false;
    const after = try chainAt(env, plan.out_schema.*, tail);
    const cut = (try topK(arena, plan, after.recs)) orelse return false;
    if (!op.Aggregate.finishesAlways(plan.aggs) and topNTail(tail) == null) return false;
    var scratch = std.heap.ArenaAllocator.init(env.gpa);
    defer scratch.deinit();
    const bound = (try m.rowsBound(scratch.allocator())) orelse return false;
    if (bound < opts.cut_min_rows) return false;

    const t0 = std.time.Instant.now() catch unreachable;
    var tally = driver.ScanTally{};
    var first = m.*;
    if (first == .parquet) first.parquet.tally = if (env.scan != null) &tally else null;
    var read1 = obs.RowCounter{};
    const cells = try arena.alloc(u64, cell_count);
    @memset(cells, 0);
    var counts = CountSink{ .by = plan.by, .keep = cut.keep, .cells = cells };
    var used = try drive(arena, .{ .m = &first, .recs = recs, .errctx = env.errctx, .rows_read = &read1, .per_lane = true }, counts.parallelSink(), opts.lanes());
    lanes_used.* = @max(lanes_used.*, used);
    const t1 = std.time.Instant.now() catch unreachable;
    if (counts.unique.load(.monotonic)) {
        env.log.log(.debug, "top-{d} cut: the first morsel's keys come once each; the whole aggregate runs", .{cut.keep});
        return false;
    }
    if (counts.over) return false;
    const n = counts.rows;
    const floor = try kthLargest(arena, cells, cut.keep * pick_spread);
    if (floor == 0) return false;
    var pick = try Pick.atLeast(arena, cells, floor);

    var again = m.*;
    if (again == .parquet) again.parquet.tally = null;
    var widened = false;
    var t2 = t1;
    while (true) {
        if (pick.rows * fold_share > n) {
            env.log.log(.debug, "top-{d} cut: the cells it would fold hold {d} of {d} rows; the whole aggregate runs", .{ cut.keep, pick.rows, n });
            return false;
        }
        var read2 = obs.RowCounter{};
        var cs = CandSink{
            .plan = plan,
            .pick = pick,
            .parts = try env.gpa.alloc(?*CandSink.Part, again.count()),
            .gpa = env.gpa,
            .budget = if (env.space != null) env.op_memory else 0,
        };
        @memset(cs.parts, null);
        defer cs.deinit();
        const mark = if (env.profile) |p| p.mark() else 0;
        cs.prof = env.profile;
        used = drive(arena, .{ .m = &again, .recs = recs, .errctx = env.errctx, .rows_read = &read2 }, cs.parallelSink(), opts.lanes()) catch |e| {
            if (e != error.AggregatePastMemory) return e;
            if (env.profile) |p| p.dropSince(mark);
            return false;
        };
        lanes_used.* = @max(lanes_used.*, used);
        const set = (try mergeParts(arena, cs.parts, plan.aggs)) orelse {
            if (env.profile) |p| p.dropSince(mark);
            return false;
        };
        const got = try arena.alloc(u64, set.len);
        for (got, 0..) |*c, g| c.* = @intCast((try set.finish(g, cut.count_at)).int);
        const last = try kthLargest(arena, got, cut.keep);
        t2 = std.time.Instant.now() catch unreachable;
        if (last > pick.left_max or pick.left_max == 0) {
            if (env.profile) |p| if (cs.top) |top| if (cs.below) |below| try p.graftPulled(top, below);
            try write(env, plan, set, after, w, stats);
            _ = env.rows_read.fetchAdd(read1.load(.monotonic), .monotonic);
            if (env.scan) |s| {
                driver.ScanTally.add(&s.row_groups, tally.row_groups.load(.monotonic));
                driver.ScanTally.add(&s.row_groups_skipped, tally.row_groups_skipped.load(.monotonic));
            }
            var picked: usize = 0;
            for (pick.bits) |x| picked += @popCount(x);
            env.log.log(.info, "top-{d} groups by count: {d} rows of {d} key hash cells of {d} folded, {d} groups", .{ cut.keep, pick.rows, picked, cell_count, set.len });
            if (env.profile) |p| {
                p.path = try msgfmt.allocPrint(arena, "{s} parallel aggregate cut to its top {d} by count, {d} of {d} key hash cells folded ({d} of {d} rows), {d} {s}", .{ m.label(), cut.keep, picked, cell_count, pick.rows, n, m.count(), m.unitName() });
                try p.phase("count the rows of each key hash cell", t1.since(t0));
                try p.phase("fold the groups of the cells picked", t2.since(t1));
                try p.phase("write the groups", (std.time.Instant.now() catch t2).since(t2));
            }
            return true;
        }
        if (env.profile) |p| p.dropSince(mark);
        if (widened or last == 0) {
            env.log.log(.debug, "top-{d} cut: its last group counts {d}, a cell left out {d}; the whole aggregate runs", .{ cut.keep, last, pick.left_max });
            return false;
        }
        widened = true;
        pick = try Pick.atLeast(arena, cells, last);
    }
}

/// `set`'s groups by hash partition through the tail into `w`.
fn write(env: *Env, plan: op.Aggregate, set: op.Aggregate.GroupSet, after: analyze.Chain, w: ast.Write, stats: *Stats) !void {
    const arena = env.arena;
    const order = try partitionOrder(arena, &set);
    var em = plan;
    em.state = arena;
    const batch = try em.emitSets(arena, &.{set}, &.{order});
    const snk = try openTailSink(env, w, after.out.*);
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    try writeTail(env, snk, batch, plan.out_schema.*, after.recs, stats, .aggregate);
    try guard.close();
}

test "kthLargest leaves zeros out and answers 0 short of k" {
    const xs = [_]u64{ 0, 5, 3, 0, 9, 3, 1 };
    try std.testing.expectEqual(@as(u64, 9), try kthLargest(std.testing.allocator, &xs, 1));
    try std.testing.expectEqual(@as(u64, 3), try kthLargest(std.testing.allocator, &xs, 3));
    try std.testing.expectEqual(@as(u64, 3), try kthLargest(std.testing.allocator, &xs, 4));
    try std.testing.expectEqual(@as(u64, 1), try kthLargest(std.testing.allocator, &xs, 5));
    try std.testing.expectEqual(@as(u64, 0), try kthLargest(std.testing.allocator, &xs, 6));
}

test "a pick holds the cells counting at least its floor, and the largest left out" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const counts = try a.alloc(u64, cell_count);
    @memset(counts, 0);
    counts[3] = 40;
    counts[64] = 12;
    counts[cell_count - 1] = 7;
    counts[100] = 6;
    const p = try Pick.atLeast(a, counts, 7);
    try std.testing.expect(p.has(3) and p.has(64) and p.has(cell_count - 1));
    try std.testing.expect(!p.has(100) and !p.has(0));
    try std.testing.expectEqual(@as(u64, 59), p.rows);
    try std.testing.expectEqual(@as(u64, 6), p.left_max);
}

test "the probe calls keys near unique only past `keep` keys, fewer than `keep` of them twice" {
    var p = Probe{};
    defer p.seen.deinit(std.testing.allocator);
    try p.add(std.testing.allocator, &.{ 1, 2, 3, 4, 4 });
    try std.testing.expect(!p.unique(6));
    try std.testing.expect(p.unique(2));
    try p.add(std.testing.allocator, &.{ 1, 2 });
    try std.testing.expect(!p.unique(2));
    try std.testing.expect(p.unique(4));
}
