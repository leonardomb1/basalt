//! Top-N lanes, a `ParallelSink` that `morsels.drive` feeds: each worker keeps its
//! best rows, combined into the final N.

const Env = @import("../env.zig").Env;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const drive = @import("morsels.zig").drive;
const PqPart = @import("agg.zig").PqPart;
const RunOptions = @import("../env.zig").RunOptions;
const Stats = @import("../env.zig").Stats;
const Value = @import("../../exec/value.zig").Value;
const LaneMem = @import("../parallel.zig").LaneMem;
const dispatchWorker = @import("../parallel.zig").dispatchWorker;
const WorkQueue = @import("../parallel.zig").WorkQueue;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const chainAt = @import("../plan.zig").chainAt;
const op = @import("../../exec/op.zig");
const OneBatch = @import("../connect.zig").OneBatch;
const openTailSink = @import("agg.zig").openTailSink;
const TopNShape = @import("shape.zig").TopNShape;
const topn_late = @import("topn_late.zig");
const LaneShape = @import("shape.zig").LaneShape;
const feed = @import("join.zig").feed;
const graftBuilds = @import("join.zig").graftBuilds;
const writeTailFrom = @import("agg.zig").writeTailFrom;
const parallel = @import("../parallel.zig");
const resolveAt = @import("../plan.zig").resolveAt;
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const sinkLabel = @import("../connect.zig").sinkLabel;
const std = @import("std");
const pagecache = @import("../../exec/pagecache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");

const TopNTail = struct { keys: []const ast.SortKey, n: usize };

/// A tail of only sorts and limits, so each partition keeps its own best `n` rows. An
/// `OFFSET` disables it: the rows a partition discards could be the ones it lands on.
pub fn topNTail(tail: []const ast.Stage) ?TopNTail {
    var keys: []const ast.SortKey = &.{};
    var n: ?usize = null;
    for (tail) |st| switch (st.node) {
        .sort => |so| keys = so.keys,
        .limit => |l| {
            if (l.offset != 0) return null;
            n = @intCast(l.count);
        },
        else => return null,
    };
    if (keys.len == 0) return null;
    return .{ .keys = keys, .n = n orelse return null };
}

/// The order of a partition's groups by the sort `keys`: a group key, or what an
/// aggregate results in (`results`, by key), a sum out of range ordering as NULL
/// here as it fails the query when emitted. `scratch`, the partition's own, holds
/// what one comparison's results take.
const GroupOrder = struct {
    keys: []const op.Sort.Key,
    results: []const ?op.Aggregate.Layout.Results,
    set: *const op.Aggregate.GroupSet,
    scratch: *std.heap.ArenaAllocator,

    fn init(a: std.mem.Allocator, keys: []const op.Sort.Key, by_len: usize, set: *const op.Aggregate.GroupSet, scratch: *std.heap.ArenaAllocator) !GroupOrder {
        const results = try a.alloc(?op.Aggregate.Layout.Results, keys.len);
        for (keys, results) |k, *r| r.* = if (k.idx < by_len) null else set.layoutOf().results(scratch.allocator(), k.idx - by_len);
        return .{ .keys = keys, .results = results, .set = set, .scratch = scratch };
    }

    inline fn value(self: *const GroupOrder, gi: u32, i: usize) Value {
        const r = if (self.results[i]) |*x| x else return self.set.keyValue(gi, self.keys[i].idx);
        return r.of(self.set.tail(gi)) catch .null;
    }

    fn less(self: *const GroupOrder, a: u32, b: u32) bool {
        if (self.scratch.state.buffer_list.first != null) _ = self.scratch.reset(.retain_capacity);
        for (self.keys, 0..) |k, i| {
            const o = op.keyOrder(self.value(a, i), self.value(b, i), k.desc, k.nulls_first);
            if (o != .eq) return o == .lt;
        }
        return false;
    }
};

pub const PqTopNCtx = struct {
    parts: []PqPart,
    keys: []const op.Sort.Key,
    by_len: usize,
    n: usize,
    queue: WorkQueue,
    sel: [][]const u32,
};

pub const pqTopNWorker = dispatchWorker(PqTopNCtx, pqTopNOne);

fn pqTopNOne(ctx: *PqTopNCtx, p: usize) !void {
    const pp = &ctx.parts[p];
    const m = if (pp.merge) |*x| x else {
        ctx.sel[p] = &.{};
        return;
    };
    const set = try m.result();
    const all = try pp.arena.allocator().alloc(u32, set.len);
    for (all, 0..) |*x, i| x.* = @intCast(i);
    ctx.sel[p] = try bestOf(pp.arena.allocator(), &set, ctx.keys, ctx.by_len, all, ctx.n);
}

/// The best `n` groups of `set` out of `of` by the sort `keys`, best first, in place, or
/// all of them, as they are, when they are no more.
pub fn bestOf(a: std.mem.Allocator, set: *const op.Aggregate.GroupSet, keys: []const op.Sort.Key, by_len: usize, of: []const u32, n: usize) ![]const u32 {
    if (of.len <= n) return of;
    var scratch = std.heap.ArenaAllocator.init(pagecache.process);
    defer scratch.deinit();
    const idx = try a.dupe(u32, of);
    const order = try GroupOrder.init(a, keys, by_len, set, &scratch);
    keepBest(idx, n, &order);
    std.sort.pdq(u32, idx[0..n], &order, GroupOrder.less);
    return idx[0..n];
}

/// Moves the best `n` of `idx` to its front, in no order: a heap of them with the worst
/// on top, which nearly every other group is compared with once and left out by.
fn keepBest(idx: []u32, n: usize, order: *const GroupOrder) void {
    const best = idx[0..n];
    if (n == 0) return;
    var i = n / 2;
    while (i > 0) {
        i -= 1;
        sift(best, i, order);
    }
    for (idx[n..]) |*g| if (order.less(g.*, best[0])) {
        std.mem.swap(u32, g, &best[0]);
        sift(best, 0, order);
    };
}

fn sift(heap: []u32, from: usize, order: *const GroupOrder) void {
    var i = from;
    while (2 * i + 1 < heap.len) {
        var c = 2 * i + 1;
        if (c + 1 < heap.len and order.less(heap[c], heap[c + 1])) c += 1;
        if (!order.less(heap[i], heap[c])) return;
        std.mem.swap(u32, &heap[i], &heap[c]);
        i = c;
    }
}

/// Top-N as a parallel sink: a worker keeps its best rows over every morsel it claims,
/// each row placed by its morsel and position there so ties keep the rows a serial
/// run keeps; finalize combines the workers' rows into the final N.
const TopNSink = struct {
    env: *Env,
    row_schema: *const types.Schema,
    keys: []const op.Sort.Key,
    cap: u64,
    lim: ast.Limit,
    kept: std.array_list.Managed(op.TopN.Kept),
    kept_arena: std.mem.Allocator,
    mtx: std.Thread.Mutex = .{},
    top: ?op.Batch = null,

    fn parallelSink(self: *TopNSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, _: usize, chain: op.Op, at: *const usize) anyerror!void {
        const self: *TopNSink = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        var tn = op.TopN{
            .child = chain,
            .in_schema = self.row_schema,
            .keys = self.keys,
            .count = self.cap,
            .offset = 0,
            .state = mem.batch.allocator(),
            .gpa = mem.gpa.allocator(),
            .item = at,
            .threshold = mem.bound,
        };
        const prof = self.env.profile;
        const t0 = if (prof != null) std.time.Instant.now() catch null else null;
        const kept = try tn.nextKept(mem.batch.allocator());
        if (prof) |p| {
            if (t0) |st| tn.stats.ns = if (std.time.Instant.now()) |now| now.since(st) else |_| 0;
            tn.stats.rows = if (kept) |k| k.rows.len else 0;
            tn.stats.calls = 1;
            _ = try p.absorb(.{ .top_n = &tn });
        }
        const best = kept orelse return;
        self.mtx.lock();
        defer self.mtx.unlock();
        try self.kept.append(.{ .rows = try best.rows.deepCopy(self.kept_arena), .seqs = try self.kept_arena.dupe(u64, best.seqs) });
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(ptr: *anyopaque) anyerror!void {
        const self: *TopNSink = @ptrCast(@alignCast(ptr));
        const env = self.env;
        const t0 = std.time.Instant.now() catch unreachable;
        self.top = try op.TopN.combine(env.gpa, env.arena, self.row_schema, self.keys, self.lim.count, self.lim.offset, self.kept.items);
        if (env.profile) |p| try p.phase("combine the lanes' best rows", (std.time.Instant.now() catch t0).since(t0));
    }

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };
};

fn bound(keys: []const op.Sort.Key) @FieldType(Pipeline, "best") {
    return .{ .key = keys[0].idx, .desc = keys[0].desc, .nulls_first = keys[0].nulls_first, .ties = keys.len > 1 };
}

/// The best rows of `p` by `keys`, a batch of `schema`, `lim` applied; null for none.
fn rank(env: *Env, p: Pipeline, schema: *const types.Schema, keys: []const op.Sort.Key, lim: ast.Limit, kept: std.mem.Allocator, opts: RunOptions, lanes: *usize) !?op.Batch {
    var g = TopNSink{
        .env = env,
        .row_schema = schema,
        .keys = keys,
        .cap = lim.offset + lim.count,
        .lim = lim,
        .kept = .init(env.gpa),
        .kept_arena = kept,
    };
    defer g.kept.deinit();
    lanes.* = try drive(env.arena, p, g.parallelSink(), opts.lanes());
    return g.top;
}

/// The top-N pipeline `shape` over `m_in`, or over the right side of its first join when
/// that turns around (`feed`); false sends it to the serial plan.
pub fn runParallelTopN(env: *Env, m_in: *const Morsels, head: ?ast.Stage, shape: TopNShape, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) anyerror!bool {
    const arena = env.arena;
    const lim = shape.lim;
    const fed = (try feed(env, m_in, head, shape.prefix, shape.joins, try std.mem.concat(arena, ast.Stage, &.{ &.{shape.srt}, shape.tail }), .ties, w, opts)) orelse return false;
    defer if (fed.mapped) |mc| mc.close();
    const m = &fed.m;
    const row_schema = &fed.out_schema;
    const ks = (try resolveAt(env, row_schema.*, shape.srt)).plan.sort;
    const after = try chainAt(env, row_schema.*, shape.tail);

    env.src_name = m.label();
    env.sink_name = sinkLabel(env, w);

    var kept_arena = std.heap.ArenaAllocator.init(pagecache.process);
    defer kept_arena.deinit();
    var top: ?op.Batch = null;
    var lanes: usize = 0;
    var late = if (fed.mapped == null) try topn_late.plan(env, m, shape) else null;
    if (late) |*l| {
        const pre = try chainAt(env, l.m.schema().*, l.stages);
        const keys = (try resolveAt(env, pre.out.*, shape.srt)).plan.sort;
        const p: Pipeline = .{ .m = &l.m, .recs = pre.recs, .errctx = env.errctx, .rows_read = env.rows_read, .per_lane = true, .read_at = fed.read_at, .reads = &.{keys[0].idx}, .best = bound(keys) };
        const won = try rank(env, p, pre.out, keys, lim, kept_arena.allocator(), opts, &lanes);
        top = if (won) |b| try topn_late.finish(env, m, fed.recs, b, opts.lanes()) else null;
        if (won != null and top == null) late = null;
    }
    if (late == null) {
        const p: Pipeline = .{ .m = m, .recs = fed.recs, .joins = fed.joins, .errctx = env.errctx, .rows_read = env.rows_read, .per_lane = true, .read_at = fed.read_at, .reads = &.{ks[0].idx}, .best = bound(ks) };
        top = try rank(env, p, row_schema, ks, lim, kept_arena.allocator(), opts, &lanes);
    }
    lanes_used.* = @max(lanes_used.*, lanes);
    const what = (LaneShape{ .top_n = shape }).name();
    env.log.log(.debug, "parallel {s} {s}: {d} {s} over {d} lanes", .{ m.label(), what, m.count(), m.unitName(), lanes });
    if (env.profile) |pr| {
        try graftBuilds(pr, fed.joins);
        pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel {s}, {d} {s}{s}", .{ m.label(), what, m.count(), m.unitName(), if (late != null) ", then the other columns of the rows kept" else "" });
    }

    const snk = try openTailSink(env, w, after.out.*);
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    if (shape.tail.len > 0) {
        var one = OneBatch{ .b = top, .sch = row_schema.* };
        try writeTailFrom(env, snk, one.source(), after.recs, stats, .top_n);
    } else if (top) |b| {
        try snk.writeBatch(arena, b);
        stats.rows_out += b.len;
    }
    try guard.close();
    return true;
}
