//! ORDER BY and window lanes, a `ParallelSink` that `morsels.drive` feeds: each worker
//! holds the rows of the morsels it claims as an `op.SortPart`, written as sorted
//! runs past its share of `--op-memory`; finalize orders what the workers hold, or
//! merges it with every run, and writes the rows through the tail in a serial run's
//! order. A window sorts by its partition and order keys: the rows held, uncopied,
//! are its input as a serial run's would be, and merged runs it reads a segment of
//! whole partitions at a time (`op.Window.nextSorted`).

const Env = @import("../env.zig").Env;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const drive = @import("morsels.zig").drive;
const OneBatch = @import("../connect.zig").OneBatch;
const RunOptions = @import("../env.zig").RunOptions;
const Stats = @import("../env.zig").Stats;
const LaneMem = @import("../parallel.zig").LaneMem;
const MemSource = @import("../env.zig").MemSource;
const buildOp = @import("../plan.zig").buildOp;
const analyze = @import("../analyze.zig");
const obs = @import("../../exec/obs.zig");
const ast = @import("../../lang/ast.zig");
const chainAt = @import("../plan.zig").chainAt;
const op = @import("../../exec/op.zig");
const openTailSink = @import("agg.zig").openTailSink;
const profile = @import("../../exec/profile.zig");
const resolveAt = @import("../plan.zig").resolveAt;
const withoutUnread = @import("../plan.zig").withoutUnread;
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const sinkLabel = @import("../connect.zig").sinkLabel;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const writeTailOver = @import("agg.zig").writeTailOver;
const runWindowBuckets = @import("window.zig").runWindowBuckets;

const SortShape = @import("shape.zig").SortShape;
const LaneShape = @import("shape.zig").LaneShape;
const feed = @import("join.zig").feed;
const graftBuilds = @import("join.zig").graftBuilds;

/// The sort's Global: the shared sort, and every worker's part, freed once the rows
/// are written. A Local is the worker's part.
const SortSink = struct {
    env: *Env,
    shared: *op.SortShared,
    /// Whether rows that fit are ordered here; a window orders them itself.
    order: bool,
    parts: std.ArrayListUnmanaged(*op.SortPart) = .empty,
    mtx: std.Thread.Mutex = .{},
    /// The kind of the lanes' top operator, which the tail stands above in a profile.
    feeds: profile.Kind = .scan,

    fn parallelSink(self: *SortSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn deinit(self: *SortSink) void {
        for (self.parts.items) |p| p.destroy();
        self.parts.deinit(self.env.gpa);
    }

    fn initLocal(ptr: *anyopaque, _: *LaneMem) anyerror!*anyopaque {
        const self: *SortSink = @ptrCast(@alignCast(ptr));
        self.mtx.lock();
        defer self.mtx.unlock();
        try self.parts.ensureUnusedCapacity(self.env.gpa, 1);
        const p = try op.SortPart.create(self.env.gpa);
        self.parts.appendAssumeCapacity(p);
        return p;
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *SortSink = @ptrCast(@alignCast(ptr));
        const p: *op.SortPart = @ptrCast(@alignCast(local));
        var row: u64 = 0;
        while (try chain.next(p.held.pull())) |b| {
            try p.add(self.shared, b, (@as(u64, i) << 32) | row);
            row += b.len;
        }
        const prof = self.env.profile orelse return;
        _ = try prof.absorbBelow(chain);
        self.mtx.lock();
        defer self.mtx.unlock();
        self.feeds = chain;
    }

    fn combine(_: *anyopaque, local: *anyopaque) anyerror!void {
        const p: *op.SortPart = @ptrCast(@alignCast(local));
        p.held.donePulling();
    }

    fn finalize(ptr: *anyopaque) anyerror!void {
        const self: *SortSink = @ptrCast(@alignCast(ptr));
        const t0 = std.time.Instant.now() catch unreachable;
        try self.shared.finish(self.parts.items, self.order);
        if (self.env.profile) |p| try p.phase("order the lanes' rows", (std.time.Instant.now() catch t0).since(t0));
    }

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };
};

/// The sort or window `shape` over `m_in`, or over the right side of its first join when
/// that turns around (`feed`); false sends it to the serial plan.
pub fn runParallelSort(env: *Env, m_in: *const Morsels, head: ?ast.Stage, shape: SortShape, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) anyerror!bool {
    const arena = env.arena;
    const fed = (try feed(env, m_in, head, shape.prefix, shape.joins, try std.mem.concat(arena, ast.Stage, &.{ &.{shape.srt}, shape.tail }), .ties, w, opts)) orelse return false;
    defer if (fed.mapped) |mc| mc.close();
    const m = &fed.m;
    const row_schema = &fed.out_schema;
    const srt = if (shape.srt.node == .window) (try withoutUnread(arena, shape.srt, row_schema.*)) orelse shape.srt else shape.srt;
    if (srt.node == .window and srt.node.window.funcs.len == 0) return false;

    env.src_name = m.label();
    env.sink_name = sinkLabel(env, w);

    var none = OneBatch{ .b = null, .sch = row_schema.* };
    var scan = op.Scan{ .src = none.source() };
    scan.stats.at = profile.merged_at;
    const built = try buildOp(env, try resolveAt(env, row_schema.*, srt), .{ .scan = &scan });
    var base: op.Sort = switch (built.op) {
        .sort => |so| so.*,
        .window => |wo| .{ .child = .{ .scan = &scan }, .in_schema = row_schema, .keys = try std.mem.concat(arena, op.Sort.Key, &.{ wo.part, wo.ord }), .threads = opts.lanes(), .space = env.space, .gpa = env.gpa },
        else => unreachable,
    };
    const after = try chainAt(env, built.schema, shape.tail);
    var first: ?u64 = null;
    var again = obs.RowCounter{};
    if (built.op == .window and built.op.window.part.len > 0) {
        const read0 = env.rows_read.load(.monotonic);
        const wo = built.op.window;
        const mark: profile.Profile.Mark = if (env.profile) |pr| pr.mark() else .{};
        if (runWindowBuckets(env, m, fed.recs, wo, opts, lanes_used)) |rows_in| {
            var rows = rows_in;
            defer rows.deinit();
            var held = MemSource{ .m = .{ .schema = built.schema, .batches = rows.batches } };
            var rows_scan = op.Scan{ .src = held.source() };
            rows_scan.stats.at = profile.merged_at;
            wo.child = .{ .scan = &rows_scan };
            wo.passthrough = true;
            wo.stats.ns += rows.ns;
            const start: op.Op = .{ .window = wo };
            start.stampNew(profile.keyOf(shape.srt.pos));
            const snk = try openTailSink(env, w, after.out.*);
            var guard = SinkGuard.init(snk);
            defer guard.abort();
            try writeTailOver(env, snk, start, after.recs, stats, rows.feeds);
            try guard.close();
            return true;
        } else |e| {
            if (e != error.WindowPastMemory) return e;
            if (env.profile) |pr| try pr.giveUp(mark, profile.given_up);
            first = env.rows_read.load(.monotonic) - read0;
            env.log.log(.info, "the window's rows are past {d} bytes (--op-memory); it sorts them on lanes, spilling, and computes it on one thread", .{env.op_memory});
        }
    }
    base.spill_at = env.op_memory / @max(m.workers(opts.lanes()), 1);
    const shared = try arena.create(op.SortShared);
    shared.* = try .init(arena, base);
    defer shared.sort.release();
    var g = SortSink{ .env = env, .shared = shared, .order = built.op == .sort };
    defer g.deinit();
    const p: Pipeline = .{ .m = m, .recs = fed.recs, .joins = fed.joins, .errctx = env.errctx, .rows_read = if (first != null) &again else env.rows_read, .read_at = fed.read_at };
    const lanes = try drive(arena, p, g.parallelSink(), opts.lanes());
    if (first) |f| _ = env.rows_read.fetchAdd(again.load(.monotonic) -| f, .monotonic);
    lanes_used.* = @max(lanes_used.*, lanes);
    const what = (LaneShape{ .sort = shape }).name();
    env.log.log(.debug, "parallel {s} {s}: {d} {s} over {d} lanes, {d} runs", .{ m.label(), what, m.count(), m.unitName(), lanes, shared.sort.runs });
    if (env.profile) |pr| {
        try graftBuilds(pr, fed.joins);
        pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel {s}, {d} {s}", .{ m.label(), what, m.count(), m.unitName() });
    }

    var held: MemSource = undefined;
    var held_scan = op.Scan{ .src = undefined };
    held_scan.stats.at = profile.merged_at;
    const start: op.Op = switch (built.op) {
        .sort => .{ .sort = &shared.sort },
        .window => |wo| blk: {
            wo.done = shared.sort.merge != null;
            if (wo.done) {
                wo.src = &shared.sort;
            } else if (shared.sort.held) |h| {
                held = .{ .m = .{ .schema = row_schema.*, .batches = h.chunks.items } };
                held_scan.src = held.source();
                wo.child = .{ .scan = &held_scan };
                wo.adopt_input = true;
                wo.space = null;
            }
            break :blk built.op;
        },
        else => unreachable,
    };
    start.stampNew(profile.keyOf(shape.srt.pos));
    const snk = openTailSink(env, w, after.out.*) catch |e| {
        start.release();
        return e;
    };
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    try writeTailOver(env, snk, start, after.recs, stats, g.feeds);
    try guard.close();
    return true;
}
