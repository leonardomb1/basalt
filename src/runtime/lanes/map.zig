//! Map lanes (filter, project, explode, a join probe): workers claim morsels and map
//! them. Into a shared sink a file's output is written in file order, as a serial
//! run writes it, one unit per morsel; a SQL source's key ranges, or a sink each lane
//! opens for itself, take rows as they come. A right or full join's lanes mark one
//! shared match bitset; its unmatched build rows are written once by the driver after
//! every lane is done, so they come last, as serially.

const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const LaneJoin = @import("join.zig").LaneJoin;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const drive = @import("morsels.zig").drive;
const Reader = @import("morsels.zig").Reader;
const RunOptions = @import("../env.zig").RunOptions;
const SplitCtx = @import("../connect.zig").SplitCtx;
const Stats = @import("../env.zig").Stats;
const LaneMem = @import("../parallel.zig").LaneMem;
const ast = @import("../../lang/ast.zig");
const buildLaneJoinDrain = @import("join.zig").buildLaneJoinDrain;
const analyze = @import("../analyze.zig");
const chainAt = @import("../plan.zig").chainAt;
const buildParallelSink = @import("../connect.zig").buildParallelSink;
const connect_mod = @import("../connect.zig");
const driver = @import("../../exec/driver.zig");
const dupeSchema = @import("../connect.zig").dupeSchema;
const op = @import("../../exec/op.zig");
const openSink = @import("../connect.zig").openSink;
const parallel = @import("../parallel.zig");
const planSplit = @import("../connect.zig").planSplit;
const resolveLaneJoin = @import("join.zig").resolveLaneJoin;
const resolveLaneJoins = @import("join.zig").resolveLaneJoins;
const MapJoinShape = @import("shape.zig").MapJoinShape;
const flipFirstJoin = @import("join.zig").flipFirstJoin;
const graftBuilds = @import("join.zig").graftBuilds;
const narrowHead = @import("join.zig").narrowHead;
const narrowMorsels = @import("join.zig").narrowMorsels;
const keyExprs = @import("../plan.zig").keyExprs;
const keypush = @import("../plan/keypush.zig");
const mem_connector = @import("../connect.zig").mem_connector;
const resolveUpsertKeys = @import("../connect.zig").resolveUpsertKeys;
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const schemaPtr = @import("../env.zig").schemaPtr;
const sinkLabel = @import("../connect.zig").sinkLabel;
const sqlDescForStage = @import("../connect.zig").sqlDescForStage;
const std = @import("std");
const platform = @import("../../base/platform.zig");
const pagecache = @import("../../exec/pagecache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const trace = @import("../../exec/trace.zig");
const types = @import("../../lang/types.zig");

pub const OrderedOut = struct {
    mtx: std.Thread.Mutex = .{},
    cv: std.Thread.Condition = .{},
    next: usize = 0,
    window: usize,
    done: []?*Unit,
    snk: driver.Sink,
    writing: bool = false,
    free: ?*Unit = null,
    /// How many units from `next` on may have begun.
    ahead: usize,
    /// Set by the sink once it wants no more rows: no unit begins or is written then.
    stop: ?*const std.atomic.Value(bool) = null,

    const Part = union(enum) { bytes: []const u8, batch: Batch, encoded: driver.UnitEncoder };
    const Unit = struct { arena: std.heap.ArenaAllocator, parts: std.array_list.Managed(Part), next_free: ?*Unit = null };

    /// `done` is a ring of `window` slots: a unit begins only within `window` of
    /// `next` (`waitTurn`), so the units in flight never share a slot, and the count
    /// of units need not be known, as it is not for a serial source.
    pub fn init(arena: std.mem.Allocator, window: usize, snk: driver.Sink) !OrderedOut {
        const done = try arena.alloc(?*Unit, window);
        @memset(done, null);
        return .{ .window = window, .done = done, .snk = snk, .ahead = window };
    }

    /// For a sink that may want only the first rows, which it tells by `stop`: one unit
    /// begins, and with each one written twice as many may be under way.
    pub fn sparing(self: *OrderedOut, stop: *const std.atomic.Value(bool)) void {
        self.ahead = 1;
        self.stop = stop;
    }

    fn stopped(self: *const OrderedOut) bool {
        return if (self.stop) |s| s.load(.acquire) else false;
    }

    /// Block until unit `i` is within the window, or the run has failed or wants no more.
    pub fn waitTurn(self: *OrderedOut, i: usize, failed: *std.atomic.Value(bool)) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        while (i >= self.next + self.ahead and !failed.load(.seq_cst) and !self.stopped()) self.cv.wait(&self.mtx);
    }

    pub fn wake(self: *OrderedOut) void {
        self.mtx.lock();
        self.cv.broadcast();
        self.mtx.unlock();
    }

    /// Hand over unit `i`. With no lane writing, this one writes every consecutive finished
    /// unit from `next` on, outside `mtx`, so handing over never waits on the sink.
    pub fn deposit(self: *OrderedOut, i: usize, u: *Unit) !void {
        self.mtx.lock();
        self.done[i % self.window] = u;
        if (self.writing) {
            self.mtx.unlock();
            return;
        }
        self.writing = true;
        while (true) {
            const slot = &self.done[self.next % self.window];
            const head = (if (self.stopped()) null else slot.*) orelse break;
            slot.* = null;
            self.next += 1;
            self.cv.broadcast();
            self.mtx.unlock();
            const r = self.writeUnit(head);
            _ = head.arena.reset(.retain_capacity);
            head.parts = std.array_list.Managed(Part).init(head.arena.allocator());
            self.mtx.lock();
            if (self.stop != null) {
                self.ahead = @min(self.window, self.ahead * 2);
                self.cv.broadcast();
            }
            head.next_free = self.free;
            self.free = head;
            r catch |e| {
                self.writing = false;
                self.mtx.unlock();
                return e;
            };
        }
        self.writing = false;
        self.mtx.unlock();
    }

    fn writeUnit(self: *const OrderedOut, u: *Unit) !void {
        for (u.parts.items) |part| {
            if (self.stopped()) return;
            switch (part) {
                .bytes => |b| try self.snk.writeRendered(b),
                .batch => |b| try self.snk.writeBatch(u.arena.allocator(), b),
                .encoded => |e| try e.commit(),
            }
        }
    }

    pub fn takeUnit(self: *OrderedOut) !*Unit {
        self.mtx.lock();
        const reused = self.free;
        if (reused) |u| self.free = u.next_free;
        self.mtx.unlock();
        if (reused) |u| {
            u.next_free = null;
            return u;
        }
        return newUnit();
    }

    fn newUnit() !*Unit {
        const u = try pagecache.process.create(Unit);
        u.* = .{ .arena = std.heap.ArenaAllocator.init(pagecache.process), .parts = undefined };
        u.parts = std.array_list.Managed(Part).init(u.arena.allocator());
        return u;
    }

    pub fn freeUnit(u: *Unit) void {
        u.arena.deinit();
        pagecache.process.destroy(u);
    }

    pub fn freeRest(self: *OrderedOut) void {
        for (self.done) |*d| if (d.*) |u| {
            freeUnit(u);
            d.* = null;
        };
        while (self.free) |u| {
            self.free = u.next_free;
            freeUnit(u);
        }
    }

    /// A unit being filled on a lane: unit-encoded, rendered, or copied batches.
    pub const Fill = struct {
        unit: *Unit,
        enc: ?driver.UnitEncoder,
        rows: u64 = 0,

        pub fn add(f: *Fill, snk: driver.Sink, scratch: std.mem.Allocator, b: Batch) !void {
            if (b.len == 0) return;
            const ua = f.unit.arena.allocator();
            if (f.enc) |e| {
                try e.write(scratch, b);
            } else try f.unit.parts.append(if (snk.canRender())
                .{ .bytes = try snk.renderBatch(ua, b).? }
            else
                .{ .batch = try b.deepCopy(ua) });
            f.rows += b.len;
        }

        pub fn drop(f: Fill) void {
            if (f.enc) |e| e.discard();
            freeUnit(f.unit);
        }
    };

    /// Wait for unit `i`'s turn and take a unit to fill; null once the run has failed or
    /// wants no more rows.
    pub fn begin(self: *OrderedOut, i: usize, failed: *std.atomic.Value(bool)) !?Fill {
        self.waitTurn(i, failed);
        if (failed.load(.seq_cst) or self.stopped()) return null;
        const unit = try self.takeUnit();
        errdefer freeUnit(unit);
        const enc: ?driver.UnitEncoder = if (self.snk.openUnit(unit.arena.allocator())) |r| try r else null;
        return .{ .unit = unit, .enc = enc };
    }

    /// Seal unit `i` and hand it over; from here it is the writer's, even on error.
    pub fn hand(self: *OrderedOut, i: usize, f: Fill) !void {
        if (f.enc) |e| {
            errdefer f.drop();
            try e.seal();
            try f.unit.parts.append(.{ .encoded = e });
        }
        try self.deposit(i, f.unit);
    }

    /// Unit `i` filled on this lane with `chain`'s rows, pulled into `pull`, which is
    /// reset after each batch is added, and handed over in turn: the rows it took, 0
    /// once the run has failed.
    pub fn pour(self: *OrderedOut, i: usize, failed: *std.atomic.Value(bool), chain: op.Op, pull: *std.heap.ArenaAllocator) !u64 {
        var f = (try self.begin(i, failed)) orelse return 0;
        {
            errdefer f.drop();
            while (try chain.next(pull.allocator())) |b| {
                try f.add(self.snk, pull.allocator(), b);
                _ = pull.reset(.retain_capacity);
            }
        }
        try self.hand(i, f);
        return f.rows;
    }
};

/// A sink fed by one serial pipeline: a gzip CSV, stdin, a serial SQL read into a
/// unit-encoding sink (Parquet), or a map on one lane into any. Its batches are copied
/// into a unit until it holds the sink's `unitRows`, and a pool of workers encodes the
/// units on their own threads while the pipeline reads on, `OrderedOut` committing them
/// in order; one writer thread encoding every row group had held a gzipped CSV's load
/// to its pace. A map on one lane (`fills`) writes each batch into the unit's encoder
/// itself, uncopied, and leaves the sealing, but for the unit after one that found a
/// worker with nothing to do (`starved`): the rows are then the slower to come. A sink
/// that encodes no unit takes the unit's batches one by one instead. A unit begins only
/// within the window (`workers + 2`), which bounds the rows held.
pub const UnitPipeline = struct {
    ordered: OrderedOut,
    snk: driver.Sink,
    gpa: std.mem.Allocator,
    unit_rows: usize,
    fills: bool = false,
    waiting: usize = 0,
    starved: bool = true,
    threads: []std.Thread = &.{},
    mtx: std.Thread.Mutex = .{},
    cv: std.Thread.Condition = .{},
    queue: std.ArrayListUnmanaged(Job) = .empty,
    stop: bool = false,
    failed: std.atomic.Value(bool) = .init(false),
    err: ?anyerror = null,
    note: parallel.ThreadNote = .{},
    cur: ?OrderedOut.Fill = null,
    cur_i: usize = 0,
    next_i: usize = 0,

    const Job = struct { i: usize, fill: OrderedOut.Fill };

    /// The rows of a unit for a sink that asks for no number of them.
    const plain_rows = 16 * Batch.max_rows;

    /// The pipeline for `snk` on `workers` encoding threads, ready for `submit`.
    pub fn start(self: *UnitPipeline, arena: std.mem.Allocator, gpa: std.mem.Allocator, snk: driver.Sink, workers: usize) !void {
        self.* = .{ .ordered = try OrderedOut.init(arena, workers + 2, snk), .snk = snk, .gpa = gpa, .unit_rows = if (snk.unitRows() > 0) snk.unitRows() else plain_rows };
        try self.queue.ensureTotalCapacity(arena, workers + 2);
        const threads = try arena.alloc(std.Thread, workers);
        var n: usize = 0;
        errdefer self.joinFirst(threads[0..n]);
        while (n < workers) : (n += 1) threads[n] = try platform.spawn(.{}, workerFn, .{self});
        self.threads = threads;
    }

    /// Copies `b` into the unit being filled, or writes it into its encoder, if it has
    /// one yet, with `scratch`, handing the unit to a worker once it holds `unit_rows`;
    /// waits while the window is full.
    pub fn submit(self: *UnitPipeline, scratch: std.mem.Allocator, b: Batch) !void {
        if (b.len == 0) return;
        if (self.failed.load(.seq_cst)) return self.failure();
        if (self.cur == null) {
            self.ordered.waitTurn(self.next_i, &self.failed);
            if (self.failed.load(.seq_cst)) return self.failure();
            const unit = try self.ordered.takeUnit();
            errdefer OrderedOut.freeUnit(unit);
            const enc = if (self.fills and !self.starved) self.snk.openUnit(unit.arena.allocator()) else null;
            self.cur = .{ .unit = unit, .enc = if (enc) |e| try e else null };
            self.cur_i = self.next_i;
            self.next_i += 1;
        }
        const f = &self.cur.?;
        if (f.enc) |e| try e.write(scratch, b) else try f.unit.parts.append(.{ .batch = try b.deepCopy(f.unit.arena.allocator()) });
        f.rows += b.len;
        if (f.rows >= self.unit_rows) try self.hand();
    }

    fn hand(self: *UnitPipeline) !void {
        const f = self.cur orelse return;
        self.cur = null;
        self.mtx.lock();
        defer self.mtx.unlock();
        self.starved = self.waiting > self.queue.items.len;
        self.queue.appendAssumeCapacity(.{ .i = self.cur_i, .fill = f });
        self.cv.signal();
    }

    /// The last unit handed over, every unit encoded and committed, the workers gone.
    pub fn finish(self: *UnitPipeline) !void {
        if (!self.failed.load(.seq_cst)) try self.hand();
        self.shutdown();
        if (self.err != null) return self.failure();
    }

    /// Stops and joins the workers, whatever is still queued dropped; idempotent.
    pub fn shutdown(self: *UnitPipeline) void {
        if (self.cur) |f| {
            f.drop();
            self.cur = null;
        }
        self.mtx.lock();
        self.stop = true;
        self.cv.broadcast();
        self.mtx.unlock();
        self.joinFirst(self.threads);
        self.threads = &.{};
        for (self.queue.items) |j| j.fill.drop();
        self.queue.clearRetainingCapacity();
        self.ordered.freeRest();
    }

    fn joinFirst(self: *UnitPipeline, threads: []std.Thread) void {
        _ = self;
        for (threads) |t| t.join();
    }

    fn failure(self: *UnitPipeline) anyerror {
        const e = self.err orelse return error.Aborted;
        return self.note.explained(e);
    }

    fn fail(self: *UnitPipeline, e: anyerror) void {
        self.mtx.lock();
        if (self.err == null) {
            self.err = e;
            self.note.capture(e);
        }
        self.mtx.unlock();
        self.failed.store(true, .seq_cst);
        self.ordered.wake();
    }

    fn workerFn(self: *UnitPipeline) void {
        var scratch = std.heap.ArenaAllocator.init(self.gpa);
        defer scratch.deinit();
        while (true) {
            self.mtx.lock();
            self.waiting += 1;
            while (self.queue.items.len == 0 and !self.stop) self.cv.wait(&self.mtx);
            self.waiting -= 1;
            if (self.queue.items.len == 0) {
                self.mtx.unlock();
                return;
            }
            const job = self.queue.orderedRemove(0);
            self.mtx.unlock();
            if (self.failed.load(.seq_cst)) {
                job.fill.drop();
                continue;
            }
            self.encode(job, &scratch) catch |e| self.fail(e);
        }
    }

    /// The unit's copied batches through an encoder of its own, sealed, then handed
    /// to `OrderedOut` in place of the batches, or as they are to a sink without one. The unit is this worker's to drop
    /// until `hand`, which owns it from there, a failed seal or commit included.
    fn encode(self: *UnitPipeline, job: Job, scratch: *std.heap.ArenaAllocator) !void {
        if (job.fill.enc != null) return self.ordered.hand(job.i, job.fill);
        const unit = job.fill.unit;
        const opened = self.snk.openUnit(unit.arena.allocator()) orelse return self.ordered.hand(job.i, job.fill);
        const enc = opened catch |e| {
            OrderedOut.freeUnit(unit);
            return e;
        };
        const f = OrderedOut.Fill{ .unit = unit, .enc = enc };
        {
            errdefer f.drop();
            for (unit.parts.items) |part| {
                try enc.write(scratch.allocator(), part.batch);
                _ = scratch.reset(.retain_capacity);
            }
            unit.parts.clearRetainingCapacity();
        }
        try self.ordered.hand(job.i, f);
    }
};

/// The worker loop of an ordered shape: one `LaneMem` and morsel `Reader` for the
/// lane's whole run, reset between units (per-unit arenas left every unit decoding
/// into cold pages), and a failure wakes the lanes waiting on the window.
pub fn orderedWorker(comptime Ctx: type, comptime unitFn: anytype) fn (*Ctx, usize) void {
    return struct {
        fn go(ctx: *Ctx, _: usize) void {
            var mem: LaneMem = .{};
            mem.init();
            defer mem.deinit();
            var rd = Reader.init(mem.gpa.allocator());
            rd.failed = &ctx.queue.failed;
            defer rd.deinit();
            while (ctx.queue.take()) |i| {
                const span = trace.begin(comptime trace.short(Ctx), i);
                defer span.end();
                unitFn(ctx, i, &mem, &rd) catch |e| {
                    ctx.queue.fail(e);
                    ctx.ordered.?.wake();
                    return;
                };
                _ = mem.work.reset(.retain_capacity);
                _ = mem.batch.reset(.retain_capacity);
            }
        }
    }.go;
}

/// Pour `chain` into the sink: the shared one, or a lane sink numbered `lane_idx`,
/// opened at the first row and closed at the end. A set `failed` stops the pour and
/// aborts that lane sink.
fn pourLane(mode: parallel.SinkMode, mtx: *std.Thread.Mutex, gpa: std.mem.Allocator, lane_idx: usize, chain: op.Op, batch_arena: *std.heap.ArenaAllocator, failed: ?*std.atomic.Value(bool)) !u64 {
    var own = SinkGuard.empty;
    defer own.abort();
    var out: u64 = 0;
    while (try chain.next(batch_arena.allocator())) |b| {
        if (failed) |f| if (f.load(.seq_cst)) return out;
        if (b.len > 0) {
            if (!own.armed()) switch (mode) {
                .shared => {},
                .per_lane => |pl| own.arm(try pl.open(pl.ctx, gpa, lane_idx)),
            };
            try parallel.writeLaneBatch(mode, mtx, own.get(), batch_arena.allocator(), b);
            out += b.len;
        }
        _ = batch_arena.reset(.retain_capacity);
    }
    try own.close();
    return out;
}

/// A map, or a map and one join's probe, as a parallel sink. Into a shared sink a
/// file's morsels go in file order, each formatted (or unit-encoded) on its worker
/// and handed to `OrderedOut`; otherwise each worker pours the morsels it claims as
/// they come, into the shared sink or its own. One lane hands its rows to a writer's
/// thread and reads on (`writer`). A right or full join's unmatched build rows go last,
/// once every worker is done.
const MapSink = struct {
    env: *Env,
    sink_mode: parallel.SinkMode,
    sink_mtx: std.Thread.Mutex = .{},
    rows_out: platform.Atomic(u64) = .init(0),
    failed: std.atomic.Value(bool) = .init(false),
    ordered: ?*OrderedOut = null,
    writer: ?*UnitPipeline = null,
    join: ?LaneJoin = null,
    threads: usize,
    /// The most rows the sink may want of one morsel.
    most: u64 = std.math.maxInt(u64),

    fn parallelSink(self: *MapSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    fn admit(ptr: *anyopaque, i: usize) bool {
        const self: *MapSink = @ptrCast(@alignCast(ptr));
        const o = self.ordered orelse return true;
        o.waitTurn(i, &self.failed);
        return !self.failed.load(.seq_cst) and !o.stopped();
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *MapSink = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        if (self.writer) |w| {
            while (try chain.next(mem.batch.allocator())) |b| {
                try w.submit(mem.batch.allocator(), b);
                _ = self.rows_out.fetchAdd(b.len, .monotonic);
                _ = mem.batch.reset(.retain_capacity);
            }
            if (self.env.profile) |p| _ = try p.absorb(chain);
            return;
        }
        const ord = self.ordered orelse {
            const out = try pourLane(self.sink_mode, &self.sink_mtx, mem.gpa.allocator(), i, chain, &mem.batch, &self.failed);
            _ = self.rows_out.fetchAdd(out, .monotonic);
            if (self.env.profile) |p| _ = try p.absorb(chain);
            return;
        };
        var f = (try ord.begin(i, &self.failed)) orelse return;
        {
            errdefer f.drop();
            while (try chain.next(mem.batch.allocator())) |b| {
                if (self.failed.load(.seq_cst)) return f.drop();
                try f.add(ord.snk, mem.batch.allocator(), b);
                _ = mem.batch.reset(.retain_capacity);
                if (f.rows >= self.most) break;
            }
            if (self.env.profile) |p| _ = try p.absorb(chain);
        }
        _ = self.rows_out.fetchAdd(f.rows, .monotonic);
        try ord.hand(i, f);
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(ptr: *anyopaque) anyerror!void {
        const self: *MapSink = @ptrCast(@alignCast(ptr));
        if (self.writer) |w| try w.finish();
        const lj = self.join orelse return;
        if (self.ordered) |o| if (o.stopped()) return;
        const drained = try writeLaneJoinDrain(self.env, lj, self.sink_mode, &self.sink_mtx, self.threads);
        _ = self.rows_out.fetchAdd(drained, .monotonic);
    }

    fn abort(ptr: *anyopaque) void {
        const self: *MapSink = @ptrCast(@alignCast(ptr));
        self.failed.store(true, .seq_cst);
        if (self.ordered) |o| o.wake();
    }

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .admit = admit, .sink = sink, .combine = combine, .finalize = finalize, .abort = abort };
};

/// The rows of a `LIMIT` out of those written in file order, passed on to `inner`;
/// `stop` is set with the last.
const LimitSink = struct {
    inner: driver.Sink,
    skip: u64,
    left: u64,
    stop: *std.atomic.Value(bool),

    pub fn writeBatch(self: *LimitSink, arena: std.mem.Allocator, b: Batch) !void {
        const from: usize = @intCast(@min(self.skip, b.len));
        const n: usize = @intCast(@min(self.left, b.len - from));
        self.skip -= from;
        self.left -= n;
        if (n > 0) try self.inner.writeBatch(arena, if (n == b.len) b else try op.sliceBatch(arena, b, from, n));
        if (self.left == 0) self.stop.store(true, .release);
    }

    pub fn close(self: *LimitSink) !void {
        return self.inner.close();
    }

    pub fn abort(self: *LimitSink) void {
        self.inner.abort();
    }

    const vtable = driver.sinkVTable(LimitSink);
};

/// A file's map, or map and one join, on lanes, its rows cut to `lim`. The join runs the other way round
/// when `joinorder.choose` holds its left side (`flipFirstJoin`): only where nothing
/// sees the rows' order, so a query's own rows keep their head file's order. Without
/// `m_in` the head is held in memory (`run/output.zig` `flipLaterJoin`) and the join
/// must turn; false when it does not. Under a limit the rows' order says which they
/// are, so no join turns or spills there.
pub fn runParallelMap(env: *Env, m_in: ?Morsels, head: ast.Stage, map_stages: []const ast.Stage, jshape: ?MapJoinShape, lim: ?ast.Limit, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) anyerror!bool {
    if (jshape) |js| if (lim == null) {
        const k = nextJoin(js.suffix);
        const left = try std.mem.concat(env.arena, ast.Stage, &.{ &.{try narrowHead(env, head, try std.mem.concat(env.arena, ast.Stage, &.{ map_stages, &.{js.stage}, js.suffix }))}, map_stages });
        const turn = try flipFirstJoin(env, left, js.stage, js.suffix[0..k], js.suffix, .any, w, opts);
        if (turn == .flip) {
            const f = turn.flip;
            defer if (f.mapped) |mc| mc.close();
            env.log.log(.info, "join with `{s}`: the left side is held in memory and the right side read on the lanes, {s}", .{ js.join.alias, f.note["build: left ".len..] });
            var joins: []const LaneJoin = try env.arena.dupe(LaneJoin, &.{f.lane});
            var out_schema = f.out_schema;
            if (k < js.suffix.len) {
                const chain = (try resolveLaneJoins(env, js.suffix[k..], out_schema, &.{}, null, 0)) orelse return false;
                joins = try std.mem.concat(env.arena, LaneJoin, &.{ joins, chain.joins });
                out_schema = chain.out_schema;
            }
            var turned = f.m;
            try narrowMorsels(env, &turned, f.pre, joins);
            try mapDrive(env, &turned, f.pre, joins, out_schema, null, try resolveUpsertKeys(env, w), opts, stats, lanes_used, f.read_at);
            return true;
        }
    };
    var m = m_in orelse return false;
    const map = try chainAt(env, m.schema().*, map_stages);
    env.src_name = m.label();
    env.sink_name = sinkLabel(env, w);
    var joins: []const LaneJoin = &.{};
    var out_schema = map.out.*;
    if (jshape) |js| {
        if (nextJoin(js.suffix) == js.suffix.len) {
            const lp = (try resolveLaneJoin(env, js.join, js.join_hints, js.suffix, out_schema, if (lim == null) m.count() else 0)) orelse return false;
            joins = try env.arena.dupe(LaneJoin, &.{lp.lane});
            out_schema = lp.out_schema;
        } else {
            const held: ?[]const Batch = if (m == .mem and map.recs.len == 0) m.mem.batches else null;
            const chain = (try resolveLaneJoins(env, try std.mem.concat(env.arena, ast.Stage, &.{ &.{js.stage}, js.suffix }), out_schema, &.{}, held, if (lim == null) m.count() else 0)) orelse return false;
            joins = chain.joins;
            out_schema = chain.out_schema;
        }
        try narrowMorsels(env, &m, map.recs, joins);
    }
    try mapDrive(env, &m, map.recs, joins, out_schema, lim, try resolveUpsertKeys(env, w), opts, stats, lanes_used, 0);
    return true;
}

/// Where the next join of `stages` is, or their length.
fn nextJoin(stages: []const ast.Stage) usize {
    for (stages, 0..) |st, i| if (st.node == .join) return i;
    return stages.len;
}

/// Run `m` through `recs` and `lane_join` into the sink: in file order through
/// `OrderedOut` when it is shared and the morsels are a file's, else as lanes pour.
/// A shared sink that encodes each unit on its lane (Parquet) takes a file cut into
/// ranges of the rows it wants a unit to hold (`perUnit`): a 4 MB CSV range held
/// under the encoder's half row group, so every unit went to the writer's one thread
/// to be encoded, and a range cut by bytes alone held a third of the rows in NDJSON.
/// Rows cut to `lim`, or shown up to a cap (`Env.stop`), are read a morsel at first and
/// more at a time while the sink wants them (`OrderedOut.sparing`). One lane writes all
/// its rows through a `UnitPipeline` of one worker, as the serial path writes on a
/// thread of its own, unless the sink must be written on the lane's (`same_thread`).
fn mapDrive(env: *Env, m_in: *const Morsels, recs: []const analyze.Resolved, joins: []const LaneJoin, out_schema: types.Schema, lim: ?ast.Limit, wr: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize, read_at: u64) !void {
    const arena = env.arena;
    var own_stop = std.atomic.Value(bool).init(lim != null and lim.?.count == 0);
    const stop = env.stop orelse if (lim != null) &own_stop else null;
    var cut_to: LimitSink = undefined;
    const alone = platform.threads and opts.lanes() == 1 and stop == null;
    const sink_mode = if (lim) |l| blk: {
        cut_to = .{ .inner = try openSink(env, wr, out_schema), .skip = l.offset, .left = l.count, .stop = stop.? };
        break :blk parallel.SinkMode{ .shared = .{ .ptr = &cut_to, .vtable = &LimitSink.vtable } };
    } else (if (alone) null else try buildParallelSink(env, wr, out_schema)) orelse
        parallel.SinkMode{ .shared = try openSink(env, wr, out_schema) };
    const unit_rows = if (sink_mode == .shared) sink_mode.shared.unitRows() else 0;
    const cut = if (unit_rows > 0) m_in.perUnit(unit_rows) else m_in.*;
    const m = &cut;
    var guard = parallel.ModeGuard.init(sink_mode);
    defer guard.abort();

    const nthreads = m.workers(opts.lanes());
    var g = MapSink{ .env = env, .sink_mode = sink_mode, .join = if (joins.len == 1) joins[0] else null, .threads = nthreads };
    var ordered: OrderedOut = undefined;
    var writer: UnitPipeline = undefined;
    if (alone and !sink_mode.shared.vtable.same_thread) {
        try writer.start(arena, env.gpa, sink_mode.shared, 1);
        writer.fills = true;
        g.writer = &writer;
    } else if (sink_mode == .shared and m.* != .sql) {
        ordered = try OrderedOut.init(arena, 2 * nthreads, sink_mode.shared);
        if (stop) |s| ordered.sparing(s);
        g.ordered = &ordered;
        if (env.mem_sink) |ms| if (std.mem.eql(u8, wr.connector, mem_connector)) {
            ms.taken = &ordered.next;
            ms.of = m.count();
        };
    }
    defer if (env.mem_sink) |ms| {
        ms.taken = null;
    };
    if (stop != null) if (env.max_rows) |n| {
        g.most = n +| 1;
    };
    if (lim) |l| g.most = @min(g.most, l.offset +| l.count);
    defer if (g.ordered) |o| o.freeRest();
    defer if (g.writer) |w| w.shutdown();

    const pl: Pipeline = .{ .m = m, .recs = recs, .joins = joins, .errctx = env.errctx, .rows_read = env.rows_read, .per_lane = g.ordered == null and g.writer == null, .read_at = read_at, .stop = stop };
    const lanes = try drive(arena, pl, g.parallelSink(), opts.lanes());
    lanes_used.* = @max(lanes_used.*, lanes);
    const how = if (m.* == .sql) "split-parallel" else "parallel";
    const what = if (lim != null) "limit" else if (joins.len > 0) "map+join" else "map";
    env.log.log(.debug, "{s} {s} {s}: {d} {s} over {d} lanes ({s} sink)", .{ m.label(), how, what, m.count(), m.unitName(), lanes, @tagName(sink_mode) });
    if (env.profile) |p| {
        try graftBuilds(p, joins);
        p.path = try msgfmt.allocPrint(arena, "{s} {s} {s}, {d} {s}", .{ m.label(), how, what, m.count(), m.unitName() });
        if (m.* == .sql) try p.sentOnLanes(0, try m.sql.split.sentNote(arena));
    }

    stats.rows_out += if (lim) |l| l.count - cut_to.left else g.rows_out.load(.monotonic);
    try guard.close();
}

/// Once every lane is done, a right/full join's unmatched build rows go through
/// the join's suffix into the sink, after all the lanes' output: the shared sink,
/// or one more lane sink numbered `lane_idx`, opened only if there is a row to write.
/// Its chain folds into the lanes' join and suffix nodes, as more of their work.
fn writeLaneJoinDrain(env: *Env, lj: LaneJoin, sink_mode: parallel.SinkMode, mtx: *std.Thread.Mutex, lane_idx: usize) !u64 {
    var state = std.heap.ArenaAllocator.init(env.gpa);
    defer state.deinit();
    var batch_arena = std.heap.ArenaAllocator.init(env.gpa);
    defer batch_arena.deinit();
    const chain = (try buildLaneJoinDrain(state.allocator(), env.errctx, lj)) orelse return 0;
    const rows = try pourLane(sink_mode, mtx, env.gpa, lane_idx, chain, &batch_arena, null);
    if (env.profile) |p| _ = try p.absorb(chain);
    return rows;
}

/// The probe side's key expressions, traced back through `map_stages`, when the
/// join's build keys may narrow its left side; null otherwise.
fn narrowingKeyExprs(arena: std.mem.Allocator, js: MapJoinShape, lane: LaneJoin, map_stages: []const ast.Stage) !?[]const ?*ast.Expr {
    if (!keypush.leftMayNarrow(js.join) or keypush.disabled(js.join_hints)) return null;
    const stages = try arena.alloc(ast.Stage, map_stages.len + lane.probe_prep.len);
    @memcpy(stages[0..map_stages.len], map_stages);
    for (lane.probe_prep, stages[map_stages.len..]) |r, *st| st.* = r.stage;
    return keyExprs(arena, stages, lane.left_key_names);
}

/// Join kinds whose probe is a pure lookup into a shared read-only index. Matched by tag
/// name, not a switch: the kind set is still growing on another branch.
pub fn joinKindLaneSafe(kind: ast.JoinKind) bool {
    for ([_][]const u8{ "inner", "left", "semi", "anti", "cross" }) |ok| {
        if (std.mem.eql(u8, @tagName(kind), ok)) return true;
    }
    return false;
}

/// The kinds a single map+join may probe on lanes: the lookup-only ones, plus right
/// and full, whose lanes mark one shared match bitset and whose unmatched build rows
/// `writeLaneJoinDrain` writes once, after the lanes.
pub fn mapJoinKindLaneSafe(kind: ast.JoinKind) bool {
    return joinKindLaneSafe(kind) or kind == .right or kind == .full;
}

/// Split-parallel SQL map+join: the read's key ranges as morsels. The serial plan's
/// sources are closed before the shared index opens its own. No projection narrowing
/// under a join (planMap's liveness is map-shaped), so lanes select `*`; join-aware
/// liveness would fix that.
pub fn runParallelSqlMapJoin(env: *Env, stages: []const ast.Stage, shape: MapJoinShape, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize, src_base: usize) anyerror!bool {
    const arena = env.arena;
    if (stages[0].node != .read) return false;
    const desc = (try sqlDescForStage(env, stages[0])) orelse return false;
    if (!mapJoinKindLaneSafe(shape.join.kind)) return false;
    if (w.mode == .upsert and w.mode.upsert.keys.len == 0) return false;
    if (src_base >= env.sources.items.len) return false;

    const src_schema = try schemaPtr(arena, try dupeSchema(arena, env.sources.items[src_base].schema()));
    const pre = try chainAt(env, src_schema.*, shape.prefix);

    const sp = (try planSplit(env, desc, stages[0], opts.lanes(), w)) orelse return false;

    for (env.sources.items[src_base..]) |sc| sc.close();
    env.sources.shrinkRetainingCapacity(src_base);

    const lp = (try resolveLaneJoin(env, shape.join, shape.join_hints, shape.suffix, pre.out.*, 0)) orelse return false;

    var where_extra: ?[]const u8 = null;
    if (try narrowingKeyExprs(arena, shape, lp.lane, shape.prefix)) |exprs| {
        const keys = try op.collectKeys(arena, &.{lp.lane.index.build_batch}, lp.lane.right_keys, op.default_push_cap, true);
        const facts = try keypush.factsFor(env, stages[0].node.read, desc.dialect, src_schema.*, exprs);
        where_extra = try keypush.render(arena, desc.dialect, src_schema.*, facts, exprs, keys);
        if (where_extra) |x| env.log.log(.debug, "key pushdown into {s} splits: WHERE {s}", .{ @tagName(desc.dialect), if (x.len > 400) x[0..400] else x });
    }

    env.sink_name = sinkLabel(env, w);
    const split = try arena.create(SplitCtx);
    split.* = .{ .gpa = env.gpa, .kind = desc.kind, .cfg = desc.cfg, .base_sql = sp.base_sql, .where_extra = where_extra, .report = try connect_mod.readReport(env, @tagName(desc.kind)), .want = src_schema, .reach = sp.reach };
    const m = Morsels{ .sql = .{ .split = split, .predicates = sp.predicates, .schema = src_schema } };
    try mapDrive(env, &m, pre.recs, try env.arena.dupe(LaneJoin, &.{lp.lane}), lp.out_schema, null, w, opts, stats, lanes_used, 0);
    return true;
}

test "join kinds allowed on the parallel probe path" {
    try std.testing.expect(joinKindLaneSafe(.inner));
    try std.testing.expect(joinKindLaneSafe(.left));
    try std.testing.expect(joinKindLaneSafe(.semi));
    try std.testing.expect(joinKindLaneSafe(.anti));
    try std.testing.expect(joinKindLaneSafe(.cross));
    try std.testing.expect(!joinKindLaneSafe(.right));
    try std.testing.expect(!joinKindLaneSafe(.full));
    try std.testing.expect(mapJoinKindLaneSafe(.right));
    try std.testing.expect(mapJoinKindLaneSafe(.full));
    try std.testing.expect(mapJoinKindLaneSafe(.inner));
}

/// A unit-encoding sink whose encoders fail at `fail_at` of write, seal or commit,
/// counting what it committed.
const FailingUnits = struct {
    fail_at: enum { none, write, seal, commit },
    committed: std.atomic.Value(usize) = .init(0),

    const Enc = struct { owner: *FailingUnits, rows: usize = 0 };

    pub const unit_rows: usize = 4;

    fn sink(self: *FailingUnits) driver.Sink {
        return .{ .ptr = self, .vtable = &vt };
    }

    const vt = driver.Sink.VTable{
        .writeBatch = struct {
            fn f(_: *anyopaque, _: std.mem.Allocator, _: Batch) anyerror!void {}
        }.f,
        .close = struct {
            fn f(_: *anyopaque) anyerror!void {}
        }.f,
        .abort = struct {
            fn f(_: *anyopaque) void {}
        }.f,
        .openUnit = struct {
            fn f(p: *anyopaque, a: std.mem.Allocator) anyerror!driver.UnitEncoder {
                const e = try a.create(Enc);
                e.* = .{ .owner = @ptrCast(@alignCast(p)) };
                return .{ .ptr = e, .vtable = &enc_vt };
            }
        }.f,
        .unit_rows = unit_rows,
    };

    const enc_vt = driver.UnitEncoder.VTable{
        .write = struct {
            fn f(p: *anyopaque, _: std.mem.Allocator, b: Batch) anyerror!void {
                const e: *Enc = @ptrCast(@alignCast(p));
                if (e.owner.fail_at == .write) return error.EncodeFailed;
                e.rows += b.len;
            }
        }.f,
        .seal = struct {
            fn f(p: *anyopaque) anyerror!void {
                const e: *Enc = @ptrCast(@alignCast(p));
                if (e.owner.fail_at == .seal) return error.EncodeFailed;
            }
        }.f,
        .commit = struct {
            fn f(p: *anyopaque) anyerror!void {
                const e: *Enc = @ptrCast(@alignCast(p));
                if (e.owner.fail_at == .commit) return error.EncodeFailed;
                _ = e.owner.committed.fetchAdd(e.rows, .monotonic);
            }
        }.f,
        .discard = struct {
            fn f(_: *anyopaque) void {}
        }.f,
    };
};

test "a serial pipeline's units encode on workers, or fill where they are submitted, every row committed, and an encoder failing at write, seal or commit is the run's error, each unit freed once" {
    const tu = @import("../../exec/op/testing_util.zig");
    for ([_]@TypeOf(@as(FailingUnits, undefined).fail_at){ .none, .write, .seal, .commit }) |at| for ([_]bool{ false, true }) |fills| {
        var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var fu = FailingUnits{ .fail_at = at };
        var up: UnitPipeline = undefined;
        try up.start(a, std.testing.allocator, fu.sink(), 3);
        up.fills = fills;
        up.starved = !fills;
        defer up.shutdown();
        const r = blk: {
            for (0..40) |k| {
                const b = try tu.intBatch(a, &tu.int_schema, &.{ @intCast(k), @intCast(k + 1), @intCast(k + 2) });
                up.submit(a, b) catch |e| break :blk e;
            }
            break :blk up.finish();
        };
        if (at == .none) {
            try r;
            try std.testing.expectEqual(@as(usize, 120), fu.committed.load(.monotonic));
        } else try std.testing.expectError(error.EncodeFailed, r);
    };
}

test "a sink that encodes no unit is written its batches in order, on another thread than the one that submits them" {
    const tu = @import("../../exec/op/testing_util.zig");
    const Plain = struct {
        got: std.array_list.Managed(i64),
        by: ?std.Thread.Id = null,

        pub fn writeBatch(self: *@This(), _: std.mem.Allocator, b: Batch) !void {
            self.by = std.Thread.getCurrentId();
            for (0..b.len) |i| try self.got.append(b.columns[0].getValue(i).int);
        }
        pub fn close(_: *@This()) !void {}
        pub fn abort(_: *@This()) void {}
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var plain = Plain{ .got = .init(a) };
    const vt = driver.sinkVTable(Plain);
    var up: UnitPipeline = undefined;
    try up.start(a, std.testing.allocator, .{ .ptr = &plain, .vtable = &vt }, 1);
    up.fills = true;
    defer up.shutdown();
    var pull = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pull.deinit();
    for (0..40) |k| {
        try up.submit(pull.allocator(), try tu.intBatch(pull.allocator(), &tu.int_schema, &.{ @intCast(2 * k), @intCast(2 * k + 1) }));
        _ = pull.reset(.retain_capacity);
    }
    try up.finish();
    try std.testing.expect(plain.by.? != std.Thread.getCurrentId());
    try std.testing.expectEqual(@as(usize, 80), plain.got.items.len);
    for (plain.got.items, 0..) |v, i| try std.testing.expectEqual(@as(i64, @intCast(i)), v);
}
