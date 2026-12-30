//! The aggregate as the first `ParallelSink` (`morsels.zig`): every morsel folds
//! into a partial of its own, the partials merge by hash partition in morsel order,
//! and the groups are written through the tail; a file's morsels and a SQL read's
//! key ranges run the same sink.
//!
//! Each morsel folds from fresh state, so a group's records depend on that morsel's
//! rows alone (a lane's table is bounded and clears when full), and the merge adds a
//! group's records morsel by morsel: float addition is not associative, and since the
//! cut follows the input, not `-j`, a float sum is the same at every `-j` of 2 or
//! more (one lane runs the serial aggregate, whose last bits may differ). A
//! morsel's fold tables go as it is sealed; its stores and DISTINCT pairs stay until
//! each partition takes them, once every earlier morsel's are in. A morsel whose keys
//! hardly repeat keeps its rows instead (`Aggregate.Cold`), which each partition folds
//! in that place, so a float sum then adds up as over the input in order. Where any
//! order does (`exact`), a worker folds all its morsels into one partial, and sets rows
//! aside once its groups hardly repeat. What becomes of these is told from the rows so far
//! (`AggSink.judge`): they are all kept where they fit, smaller than their groups; the
//! workers put what they hold together as it fills the memory where the groups fit
//! (`Meet`); and where neither does, the run gives up at once.
//!
//! The merged groups go to the pipeline over them a partition at a time, each merged as a
//! lane asks for it and forgotten once it is through (`AggSink.Handed`), so rows kept to the
//! end never have all their groups beside them. A file in the order of a key is not folded
//! here at all, but a row group at a time (`grouped.zig`).
//!
//! With a spill directory, partials totalling past `--op-memory` send a grouped aggregate to
//! `agg_spill.zig`, which reads the input again with its rows partitioned to disk by
//! key, and an ungrouped one to the serial plan: that total follows the input too, so
//! neither does the choice.

const Batch = @import("../../exec/batch.zig").Batch;
const column = @import("../../exec/column.zig");
const Env = @import("../env.zig").Env;
const Pipe = @import("../env.zig").Pipe;
const LaneJoin = @import("join.zig").LaneJoin;
const OneBatch = @import("../connect.zig").OneBatch;
const MemSource = @import("../env.zig").MemSource;
const OrderedOut = @import("map.zig").OrderedOut;
const UnitPipeline = @import("map.zig").UnitPipeline;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const Profile = @import("../../exec/profile.zig").Profile;
const PqTopNCtx = @import("topn.zig").PqTopNCtx;
const Reader = @import("morsels.zig").Reader;
const RunOptions = @import("../env.zig").RunOptions;
const LaneShape = @import("shape.zig").LaneShape;
const SinkShape = @import("shape.zig").SinkShape;
const SplitCtx = @import("../connect.zig").SplitCtx;
const Stats = @import("../env.zig").Stats;
const LaneMem = @import("../parallel.zig").LaneMem;
const Morsels = @import("morsels.zig").Morsels;
const WorkQueue = @import("../parallel.zig").WorkQueue;
const orderedWorker = @import("map.zig").orderedWorker;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const buildOp = @import("../plan.zig").buildOp;
const buildTopN = @import("../plan.zig").buildTopN;
const chainAt = @import("../plan.zig").chainAt;
const chainOps = @import("../plan.zig").chainOps;
const connect_mod = @import("../connect.zig");
const dispatchWorker = @import("../parallel.zig").dispatchWorker;
const drive = @import("morsels.zig").drive;
const driver = @import("../../exec/driver.zig");
const dupeSchema = @import("../connect.zig").dupeSchema;
const later = @import("later.zig");
const op = @import("../../exec/op.zig");
const openSink = @import("../connect.zig").openSink;
const parallel = @import("../parallel.zig");
const planSplit = @import("../connect.zig").planSplit;
const pqdecode = @import("../../format/parquet/read.zig");
const pqTopNWorker = @import("topn.zig").pqTopNWorker;
const profile = @import("../../exec/profile.zig");
const pushdown = @import("../pushdown.zig");
const resolveLaneJoins = @import("join.zig").resolveLaneJoins;
const resolveAt = @import("../plan.zig").resolveAt;
const resolveUpsertKeys = @import("../connect.zig").resolveUpsertKeys;
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const schemaPtr = @import("../env.zig").schemaPtr;
const sinkLabel = @import("../connect.zig").sinkLabel;
const std = @import("std");
const platform = @import("../../base/platform.zig");
const pagecache = @import("../../exec/pagecache.zig");
const par = @import("../../exec/par.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const trace = @import("../../exec/trace.zig");
const topNTail = @import("topn.zig").topNTail;
const types = @import("../../lang/types.zig");
const agg_spill = @import("agg_spill.zig");
const rollup = @import("rollup.zig");
const agg_cut = @import("agg_cut.zig");
const grouped = @import("grouped.zig");
const feed = @import("join.zig").feed;
const graftBuilds = @import("join.zig").graftBuilds;
const drainChain = @import("join.zig").drainChain;
const obs = @import("../../exec/obs.zig");

const LaneParts = struct {
    arenas: [pq_parts]std.heap.ArenaAllocator,
    allocs: [pq_parts]std.mem.Allocator,

    pub fn init(self: *LaneParts, child: std.mem.Allocator) void {
        for (&self.arenas, &self.allocs) |*a, *al| {
            a.* = std.heap.ArenaAllocator.init(child);
            al.* = a.allocator();
        }
    }

    fn deinit(self: *LaneParts) void {
        for (&self.arenas) |*a| a.deinit();
    }

    /// Release partition `p` once merged, leaving a fresh empty arena so `deinit` stays
    /// unconditional; the bytes it held.
    fn free(self: *LaneParts, p: usize) usize {
        const n = self.arenas[p].queryCapacity();
        const child = self.arenas[p].child_allocator;
        self.arenas[p].deinit();
        self.arenas[p] = std.heap.ArenaAllocator.init(child);
        return n;
    }

    fn backing(self: *const LaneParts) std.mem.Allocator {
        return self.arenas[0].child_allocator;
    }
};

pub const agg_combine_parallel_min: usize = 1 << 14;

/// One radix partition of the merged groups; `next` is the first morsel not yet
/// merged into it, both under `mtx`.
pub const PqPart = struct {
    arena: std.heap.ArenaAllocator,
    merge: ?op.Aggregate.GroupMerge = null,
    mtx: std.Thread.Mutex = .{},
    next: usize = 0,
};

const pq_parts: usize = op.Aggregate.fold_parts;

/// One morsel's groups: a set per radix partition, each in that partition's arena.
const Partial = struct {
    state: std.heap.ArenaAllocator,
    parts: LaneParts = undefined,
    sets: []op.Aggregate.GroupSet = &.{},
    /// The rows it set aside, for each partition's merge to fold, and the partitions that
    /// have yet to where they do as they come to it (`AggSink.drain`).
    cold: op.Aggregate.Cold,
    cold_for: std.atomic.Value(usize) = .init(pq_parts),

    fn bytes(self: *const Partial) usize {
        var n = self.state.queryCapacity() + self.cold.bytes();
        for (self.parts.arenas) |a| n += a.queryCapacity();
        return n;
    }
};

fn partSets(a: std.mem.Allocator, parts: []PqPart) ![]const op.Aggregate.GroupSet {
    var sets = std.array_list.Managed(op.Aggregate.GroupSet).init(a);
    for (parts) |*pp| {
        if (pp.merge) |*m| try sets.append(try m.result());
    }
    return sets.items;
}

/// The radix partitions, owned by the caller so merged groups outlive the sink write.
/// Free when unused: an arena allocates nothing until used.
fn allocMergeParts(gpa: std.mem.Allocator) ![]PqPart {
    const parts = try gpa.alloc(PqPart, pq_parts + op.Aggregate.Common.most_stripes);
    for (parts) |*pp| pp.* = .{ .arena = std.heap.ArenaAllocator.init(pagecache.process) };
    return parts;
}

fn freeMergeParts(gpa: std.mem.Allocator, parts: []PqPart) void {
    for (parts) |*pp| {
        if (pp.merge) |*m| m.deinit();
        pp.arena.deinit();
    }
    gpa.free(parts);
}

/// The aggregate every lane folds: its input and output schemas, keys and accumulators.
const LaneAgg = struct {
    strs: *op.Aggregate.StrTable,
    in_schema: *const types.Schema,
    out_schema: *const types.Schema,
    by: []const usize,
    aggs: []const op.Aggregate.Agg,
    prof: ?*Profile = null,
    err: ?*op.ErrCtx = null,
    /// The stage it is, as the profile names it: over the groups of another the query has
    /// two of its kind.
    at: u64 = 0,

    fn of(env: *Env, r: analyze.Resolved, strs: *op.Aggregate.StrTable) LaneAgg {
        return .{ .strs = strs, .in_schema = r.in, .out_schema = r.out, .by = r.plan.aggregate.by, .aggs = r.plan.aggregate.aggs, .prof = env.profile, .err = env.errctx, .at = profile.keyOf(r.stage.pos) };
    }

    /// Fold `child` into private group tables, one per hash partition of `parts`.
    fn fold(self: LaneAgg, child: op.Op, state: std.mem.Allocator, gpa: std.mem.Allocator, parts: *LaneParts, past: ?op.Aggregate.Past, seen: ?op.Aggregate.Seen, first: ?*op.Aggregate.First, cold: ?*op.Aggregate.Cold, pour: ?op.Aggregate.Pour, window: usize, common: ?*op.Aggregate.Common) ![]op.Aggregate.GroupSet {
        var agg = op.Aggregate{
            .stats = .{ .at = self.at },
            .strs = self.strs,
            .child = child,
            .in_schema = self.in_schema,
            .by = self.by,
            .aggs = self.aggs,
            .out_schema = self.out_schema,
            .err = self.err,
            .state = state,
            .gpa = gpa,
            .part_state = &parts.allocs,
            .table_gpa = parts.backing(),
            .past = past,
            .seen = seen,
            .first = first,
            .cold = cold,
            .pour = pour,
            .window = window,
            .common = common,
        };
        const t0 = if (self.prof != null) std.time.Instant.now() catch null else null;
        const sets = try agg.drainParts();
        if (self.prof) |p| {
            if (t0) |s| agg.stats.ns = if (std.time.Instant.now()) |now| now.since(s) else |_| 0;
            for (sets) |st| agg.stats.rows += st.len;
            if (cold) |c| agg.stats.rows += c.total();
            agg.stats.calls = 1;
            _ = try p.absorb(.{ .aggregate = &agg });
        }
        return sets;
    }

    /// The serial aggregate of the same keys and accumulators, its input and state left
    /// for the caller to give it.
    fn serial(self: LaneAgg) op.Aggregate {
        return .{
            .stats = .{ .at = self.at },
            .strs = self.strs,
            .child = undefined,
            .in_schema = self.in_schema,
            .by = self.by,
            .aggs = self.aggs,
            .out_schema = self.out_schema,
            .err = self.err,
            .state = undefined,
            .gpa = undefined,
        };
    }

    fn emitter(self: LaneAgg, env: *Env) op.Aggregate {
        return .{
            .child = undefined,
            .in_schema = self.in_schema,
            .by = self.by,
            .aggs = self.aggs,
            .out_schema = self.out_schema,
            .state = env.arena,
            .gpa = env.gpa,
        };
    }
};

/// The sink for `w`, typed `schema`: what a parallel breaker's tail leaves.
pub fn openTailSink(env: *Env, w: ast.Write, schema: types.Schema) !driver.Sink {
    return openSink(env, try resolveUpsertKeys(env, w), schema);
}

/// Whether `tail` only filters and projects, so a breaker's result may go through it
/// a piece at a time on the lanes and be written in order.
pub fn rowwise(tail: []const analyze.Resolved) bool {
    return for (tail) |r| switch (r.plan) {
        .filter, .project => {},
        else => break false,
    } else true;
}

/// How groups of grouping sets are laid out: `ids[i]` is the set group set `i` is of.
const Rolled = struct { roll: rollup.Roll, ids: []const usize };

/// Each group set emitted into a batch of its own, on several threads where the groups
/// are slow to finish, as a few large medians are.
const Finish = struct {
    emitter: op.Aggregate,
    sets: []const op.Aggregate.GroupSet,
    rolled: ?Rolled,
    out: []Out,

    const Out = struct { mem: std.heap.ArenaAllocator = .init(pagecache.process), batch: anyerror!Batch = error.Aborted };

    fn one(self: *const Finish, i: usize) void {
        const o = &self.out[i];
        o.batch = self.emit(o.mem.allocator(), i);
    }

    fn emit(self: *const Finish, a: std.mem.Allocator, i: usize) !Batch {
        var em = self.emitter;
        em.state = a;
        const b = try em.emitSets(a, self.sets[i..][0..1], null);
        return if (self.rolled) |r| r.roll.lay(a, b, r.ids[i]) else b;
    }
};

/// Emit merged groups and write them through `tail`: a partition at a time across lanes
/// when the tail only filters and projects, else as one batch (which had been a third
/// of a high-cardinality GROUP BY at -j 8).
fn writeGroups(
    env: *Env,
    snk: driver.Sink,
    emitter: op.Aggregate,
    sets: []const op.Aggregate.GroupSet,
    sel: ?[]const []const u32,
    rolled: ?Rolled,
    tail: []const analyze.Resolved,
    threads: usize,
    stats: *Stats,
) !void {
    var total: usize = 0;
    for (sets) |st| total += st.len;
    const out_schema = if (rolled) |r| r.roll.out.out else emitter.out_schema;
    if (sel != null or emitter.by.len == 0 or threads < 2 or sets.len < 2 or total < agg_combine_parallel_min or !rowwise(tail)) {
        var em = emitter;
        const slow = sel == null and emitter.by.len > 0 and threads > 1 and sets.len > 1 and op.Aggregate.finishesSlowly(emitter.aggs);
        if (rolled != null or slow) {
            var f = Finish{ .emitter = emitter, .sets = sets, .rolled = rolled, .out = try env.arena.alloc(Finish.Out, sets.len) };
            for (f.out) |*o| o.* = .{};
            defer for (f.out) |*o| o.mem.deinit();
            try par.each(if (slow) threads else 1, sets.len, &f, Finish.one);
            const batches = try env.arena.alloc(Batch, sets.len);
            for (batches, f.out) |*b, *o| b.* = try o.batch;
            var ms = MemSource{ .m = .{ .schema = out_schema.*, .batches = batches } };
            return writeTailFrom(env, snk, ms.source(), tail, stats, .aggregate);
        }
        const batch = try em.emitSets(env.arena, sets, sel);
        return writeTail(env, snk, batch, out_schema.*, tail, stats, .aggregate);
    }

    var ord = try OrderedOut.init(env.arena, 2 * threads, snk);
    defer ord.freeRest();
    var ctx = GroupWriteCtx{
        .emitter = emitter,
        .sets = sets,
        .rolled = rolled,
        .tail = tail,
        .errctx = env.errctx,
        .queue = .{ .nitems = sets.len },
        .ordered = &ord,
        .prof = env.profile,
    };
    _ = try parallel.spawnJoin(env.arena, @min(threads, sets.len), groupWriteWorker, &ctx);
    if (ctx.queue.failure()) |e| return e;
    stats.rows_out += ctx.rows_out.load(.monotonic);
    if (env.profile) |p| if (ctx.top) |top| if (p.rootOf(.aggregate)) |a| try p.graftLeaf(top, a);
}

const GroupWriteCtx = struct {
    emitter: op.Aggregate,
    sets: []const op.Aggregate.GroupSet,
    rolled: ?Rolled,
    tail: []const analyze.Resolved,
    errctx: ?*op.ErrCtx = null,
    queue: WorkQueue,
    ordered: ?*OrderedOut,
    rows_out: platform.Atomic(u64) = .init(0),
    prof: ?*Profile = null,
    top: ?profile.Id = null,
    top_mtx: std.Thread.Mutex = .{},
};

const groupWriteWorker = orderedWorker(GroupWriteCtx, groupWriteUnit);

fn groupWriteUnit(ctx: *GroupWriteCtx, i: usize, mem: *LaneMem, _: *Reader) !void {
    const wa = mem.work.allocator();
    var em = ctx.emitter;
    em.state = wa;
    var b = try em.emitSets(wa, ctx.sets[i..][0..1], null);
    if (ctx.rolled) |r| b = try r.roll.lay(wa, b, r.ids[i]);
    var ob = OneBatch{ .b = b, .sch = b.schema.* };
    var scan = op.Scan{ .src = ob.source() };
    scan.stats.at = profile.merged_at;
    const chain = try chainOps(wa, ctx.errctx, ctx.tail, .{ .scan = &scan });
    _ = ctx.rows_out.fetchAdd(try ctx.ordered.?.pour(i, &ctx.queue.failed, chain, &mem.batch), .monotonic);
    if (ctx.prof) |p| {
        const top = try p.absorb(chain);
        ctx.top_mtx.lock();
        defer ctx.top_mtx.unlock();
        ctx.top = top;
    }
}

/// Write a parallel breaker's merged result through `tail`; under a profile the tail's
/// operators stand above the lanes' `feeds` operators, whose result they read.
pub fn writeTail(env: *Env, snk: driver.Sink, batch: Batch, schema: types.Schema, tail: []const analyze.Resolved, stats: *Stats, feeds: profile.Kind) !void {
    if (tail.len == 0) {
        if (batch.len > 0) {
            try snk.writeBatch(env.arena, batch);
            stats.rows_out += batch.len;
        }
        return;
    }
    var ob = OneBatch{ .b = batch, .sch = schema };
    return writeTailFrom(env, snk, ob.source(), tail, stats, feeds);
}

/// `writeTail` over the batches of `src`.
pub fn writeTailFrom(env: *Env, snk: driver.Sink, src: driver.Source, tail: []const analyze.Resolved, stats: *Stats, feeds: profile.Kind) !void {
    var scan = op.Scan{ .src = src };
    scan.stats.at = profile.merged_at;
    return writeTailOver(env, snk, .{ .scan = &scan }, tail, stats, feeds);
}

/// `writeTail` over the rows `start` hands out, released once written or abandoned;
/// a unit-encoding sink's units are encoded on the lanes (`UnitPipeline`).
pub fn writeTailOver(env: *Env, snk: driver.Sink, start: op.Op, tail: []const analyze.Resolved, stats: *Stats, feeds: profile.Kind) !void {
    var cur = start;
    defer cur.release();
    var i: usize = 0;
    while (i < tail.len) : (i += 1) {
        const r = if (tail[i].plan == .sort and i + 1 < tail.len and tail[i + 1].plan == .limit) blk: {
            i += 1;
            break :blk try buildTopN(env, tail[i - 1], tail[i].stage.node.limit, cur, null);
        } else try buildOp(env, tail[i], cur);
        cur = r.op;
        cur.stampNew(profile.keyOf(tail[if (cur == .top_n) i - 1 else i].stage.pos));
    }
    if (snk.unitRows() > 0 and env.pipe.threads > 1) {
        var pull = std.heap.ArenaAllocator.init(env.gpa);
        defer pull.deinit();
        var up: UnitPipeline = undefined;
        try up.start(env.arena, env.gpa, snk, env.pipe.threads - 1);
        defer up.shutdown();
        while (try cur.next(pull.allocator())) |outb| {
            try up.submit(pull.allocator(), outb);
            stats.rows_out += outb.len;
            _ = pull.reset(.retain_capacity);
        }
        try up.finish();
    } else {
        var ping_pong: [2]std.heap.ArenaAllocator = .{ .init(env.gpa), .init(env.gpa) };
        defer for (&ping_pong) |*a| a.deinit();
        var pw = parallel.PipelinedSink{ .snk = snk, .gpa = env.gpa };
        try pw.start();
        defer pw.shutdown();
        var at: usize = 0;
        while (try cur.next(ping_pong[at].allocator())) |outb| {
            try pw.submit(try outb.ownTypes(ping_pong[at].allocator()));
            stats.rows_out += outb.len;
            at ^= 1;
            _ = ping_pong[at].reset(.retain_capacity);
        }
        try pw.finish();
    }
    if (env.profile) |p| {
        const top = try p.absorb(cur);
        if (p.rootOf(feeds)) |below| try p.graftLeaf(top, below);
    }
}

/// The meetings of every `Meet`, for a test to see that there were some.
pub var met: std.atomic.Value(usize) = .init(0);

/// The lanes of an aggregate that adds up the same in any order, met to put what they hold
/// together, a partition after another as at the end of their input, once it has grown
/// past what they may hold: so only the groups themselves have to fit in memory. A lane
/// comes at its next batch, and one whose input ends is not waited for.
const Meet = struct {
    mtx: std.Thread.Mutex = .{},
    changed: std.Thread.Condition = .{},
    called: std.atomic.Value(bool) = .init(false),
    /// The lanes folding, and those of them here.
    lanes: usize = 0,
    here: std.ArrayListUnmanaged(*Partial) = .empty,
    /// Meetings begun and ended, the partitions of this one taken, and who has left it.
    begun: usize = 0,
    ended: usize = 0,
    next: std.atomic.Value(usize) = .init(0),
    gone: usize = 0,
    /// The bytes the lanes here brought, when this meeting began, and what all took.
    brought: usize = 0,
    since: ?std.time.Instant = null,
    ns: u64 = 0,
    failure: ?anyerror = null,

    fn enter(self: *Meet) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        self.lanes += 1;
    }

    fn leave(self: *Meet) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        self.lanes -= 1;
        self.begin();
    }

    /// Begins once every lane is here.
    fn begin(self: *Meet) void {
        if (self.begun != self.ended or self.here.items.len == 0 or self.here.items.len < self.lanes) return;
        self.begun += 1;
        self.since = std.time.Instant.now() catch null;
        if (@import("builtin").is_test) _ = met.fetchAdd(1, .monotonic);
        self.next.store(0, .monotonic);
        self.changed.broadcast();
    }

    /// `ls`, of `bytes`, merged with what the other lanes bring, on this lane and theirs.
    fn put(self: *Meet, g: *AggSink, ls: *Partial, bytes: usize) !void {
        self.mtx.lock();
        defer self.mtx.unlock();
        while (self.begun != self.ended) self.changed.wait(&self.mtx);
        if (self.failure) |e| return e;
        const round = self.begun;
        try self.here.append(pagecache.process, ls);
        self.brought += bytes;
        self.begin();
        while (self.begun == round) self.changed.wait(&self.mtx);
        self.mtx.unlock();
        const got = self.work(g);
        self.mtx.lock();
        got catch |e| {
            self.failure = e;
        };
        self.gone += 1;
        if (self.gone == self.here.items.len) {
            self.gone = 0;
            _ = g.live.fetchSub(self.brought, .monotonic);
            self.brought = 0;
            if (self.since) |t| self.ns += (std.time.Instant.now() catch t).since(t);
            self.here.clearRetainingCapacity();
            self.called.store(false, .monotonic);
            self.ended += 1;
            self.changed.broadcast();
        } else while (self.ended == round) self.changed.wait(&self.mtx);
        if (self.failure) |e| return e;
    }

    fn work(self: *Meet, g: *AggSink) !void {
        while (par.claim(&self.next, pq_parts, .monotonic)) |p| try g.join(p, self.here.items);
    }

    fn deinit(self: *Meet) void {
        self.here.deinit(pagecache.process);
    }
};

/// The aggregate's Global: a partial per morsel (per worker when `exact`), the
/// merged radix partitions, and what `finalize` writes them through. A Local is the worker's `LaneMem`. Each
/// partition merges the partials in morsel order as they are done, so what is held
/// is the merged groups and the partials that finished ahead of an earlier one.
const AggSink = struct {
    env: *Env,
    la: LaneAgg,
    partials: []?*Partial,
    done: []std.atomic.Value(bool),
    parts: []PqPart,
    tail: []const ast.Stage,
    w: ast.Write,
    threads: usize,
    /// The grouping sets the merged groups are rolled up into, when they are.
    roll: ?rollup.Roll = null,
    /// One partial per worker, merged only once all are in, its tables sized for them.
    whole: bool = false,
    /// Lane joins whose first keeps its unmatched build rows (`drainChain`): those
    /// rows fold into the last partial, once every lane is done, so they come after
    /// every morsel at every `-j`.
    unmatched: []const LaneJoin = &.{},
    stats: *Stats,
    /// Bytes of partials past which the sink gives up; 0 never does.
    budget: usize,
    /// The memory the lanes' rows and groups are to stay in where they may be put together
    /// at any time (`Meet`); 0 for no limit.
    pours: usize,
    meet: Meet = .{},
    /// The keys of the rows set aside, the rows the input holds at most, by which a lane
    /// tells how far it is (`read`, past `read0`; rows held in memory are not counted
    /// there), and what the lanes do for it (`judge`).
    sketch: op.Aggregate.Sketch = .{},
    bound: ?u64 = null,
    read: ?*obs.RowCounter = null,
    read0: u64 = 0,
    judged: std.atomic.Value(usize) = .init(0),
    /// The bytes of a group's record past its key.
    record: usize = 0,
    course: std.atomic.Value(Course) = .init(.unknown),
    /// The shape of the pipeline over the groups, when the lanes run it over them a
    /// partition at a time (`Handed`).
    over: ?LaneShape = null,
    agg_stage: ast.Stage = undefined,
    opts: RunOptions = undefined,
    lanes_used: *usize = undefined,
    /// The morsels, where a window all lanes share may take the groups (`commonOf`), and
    /// the window, looked for once.
    m: ?*const Morsels = null,
    common: ?op.Aggregate.Common = null,
    sought: bool = false,
    seek: std.Thread.Mutex = .{},
    /// Where the groups go in place of the write's own sink (`runSpilledGlobal`).
    to: ?driver.Sink = null,
    /// The first read of a top-k cut this fold carries (`agg_cut.Count`): once it
    /// cuts, the lanes stop folding and only count, and nothing is written here.
    cut: ?*agg_cut.Count = null,
    /// A LIMIT's groups taken from partition 0 alone once it holds them all
    /// (`Aggregate.First`): the other partitions are then left unfinished, not written.
    first: ?*op.Aggregate.First = null,
    held: std.atomic.Value(usize) = .init(0),
    /// What the partials still folding hold, as each last told it (`Probe`).
    live: std.atomic.Value(usize) = .init(0),
    t0: std.time.Instant,

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };

    fn init(env: *Env, la: LaneAgg, slots: usize, tail: []const ast.Stage, w: ast.Write, threads: usize, stats: *Stats) !AggSink {
        const partials = try env.gpa.alloc(?*Partial, slots);
        @memset(partials, null);
        errdefer env.gpa.free(partials);
        const done = try env.gpa.alloc(std.atomic.Value(bool), slots);
        @memset(done, .init(false));
        errdefer env.gpa.free(done);
        return .{
            .env = env,
            .la = la,
            .partials = partials,
            .done = done,
            .parts = try allocMergeParts(env.gpa),
            .tail = tail,
            .w = w,
            .threads = threads,
            .stats = stats,
            .budget = if (env.space != null) env.op_memory else 0,
            .pours = env.op_memory,
            .t0 = std.time.Instant.now() catch unreachable,
        };
    }

    fn deinit(self: *AggSink) void {
        const gpa = self.env.gpa;
        for (self.partials) |pt| if (pt) |ls| {
            for (ls.sets) |*st| st.freeTable();
            ls.parts.deinit();
            ls.cold.deinit();
            ls.state.deinit();
            gpa.destroy(ls);
        };
        gpa.free(self.partials);
        gpa.free(self.done);
        self.meet.deinit();
        if (self.common) |*c| c.deinit();
        freeMergeParts(gpa, self.parts);
    }

    fn parallelSink(self: *AggSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    /// Fold morsel (or worker) `i` into partial `i`, whose fold tables go once it is
    /// sealed, then merge what each partition not busy can take in order.
    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, at: *const usize) anyerror!void {
        const self: *AggSink = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        const gpa = self.env.gpa;
        const ls = try gpa.create(Partial);
        ls.* = .{ .state = .init(gpa), .cold = .init(gpa) };
        ls.parts.init(gpa);
        self.partials[i] = ls;
        var probe = Probe{ .g = self, .ls = ls };
        defer probe.sealed();
        var tap: ?agg_cut.Tap = if (self.cut) |c| try c.tap(mem.gpa.allocator(), at) else null;
        defer if (tap) |*t| t.deinit();
        const past = if (self.budget > 0 or self.cut != null or self.pours > 0) probe.past() else null;
        const loose = self.setsAside();
        const cold = loose or self.takesInOrder();
        ls.cold.at_once = !self.whole;
        if (cold) ls.cold.sketch = &self.sketch;
        if (loose) self.meet.enter();
        defer if (loose) self.meet.leave();
        ls.sets = self.la.fold(chain, ls.state.allocator(), mem.gpa.allocator(), &ls.parts, past, if (tap) |*t| t.seen() else null, self.first, if (cold) &ls.cold else null, if (loose and self.pours > 0) probe.pour() else null, op.Aggregate.Dense.share(self.threads, self.budget), if (loose) try self.commonOf(chain) else null) catch |e| {
            if (e != error.AggregatePastMemory or !(if (self.cut) |c| c.cutting() else false)) return e;
            try tap.?.drain(chain, &mem.batch);
            try tap.?.finish();
            return;
        };
        if (tap) |*t| try t.finish();
        for (ls.sets) |*st| if (st.table) |t| {
            t.deinit();
            st.table = null;
        };
        if (self.cut) |c| if (c.cutting()) return;
        const kept = ls.bytes();
        if (self.held.fetchAdd(kept, .monotonic) + kept > self.budget and self.budget > 0) return error.AggregatePastMemory;
        self.done[i].store(true, .release);
        if (self.whole or (ls.cold.on and (self.course.load(.monotonic) == .keep or self.held.load(.monotonic) < self.pours / 4))) return;
        const n = self.mergedParts();
        for (0..n) |k| {
            const p = (i + k) % n;
            if (!self.parts[p].mtx.tryLock()) continue;
            defer self.parts[p].mtx.unlock();
            try self.drain(p);
        }
    }

    /// A partial in its fold, checked against the budget with what the lanes' sealed
    /// partials hold and what the partials still folding beside it hold (`live`, each
    /// adding its growth): one partial a worker folds the worker's every morsel, so
    /// counting only its own had eight lanes past the budget together, each under it
    /// alone, until they sealed at the end of the input.
    const Probe = struct {
        g: *AggSink,
        ls: *Partial,
        told: usize = 0,

        fn past(self: *Probe) op.Aggregate.Past {
            return .{ .ctx = self, .f = f };
        }

        fn f(ctx: *anyopaque) bool {
            const self: *Probe = @ptrCast(@alignCast(ctx));
            if (self.g.cut) |c| if (c.cutting()) return true;
            if (self.g.budget == 0 and self.g.pours == 0) return false;
            const now = self.ls.bytes();
            const grew = now -| self.told;
            self.told = @max(self.told, now);
            const live = self.g.live.fetchAdd(grew, .monotonic) + grew;
            if (self.g.course.load(.monotonic) != .disk) self.g.tell();
            if (self.g.budget == 0) return false;
            if (self.g.course.load(.monotonic) == .disk) return true;
            if (self.g.held.load(.monotonic) + live <= self.g.budget) return false;
            if (self.g.setsAside() and self.g.leaves() > 0) {
                self.g.meet.called.store(true, .monotonic);
                return false;
            }
            if (self.g.cut) |c| c.pressed();
            return true;
        }

        fn pour(self: *Probe) op.Aggregate.Pour {
            return .{ .ctx = self, .due = due, .f = give };
        }

        /// Whether the lanes are to meet: one asked them to, or together they hold most of
        /// the memory their merged groups leave.
        fn due(ctx: *anyopaque) bool {
            const self: *Probe = @ptrCast(@alignCast(ctx));
            const g = self.g;
            if (g.meet.called.load(.monotonic)) return true;
            const course = g.course.load(.monotonic);
            if (course == .keep) return false;
            const left = g.leaves();
            if (left == 0 or g.live.load(.monotonic) < if (course == .unknown) left else left - left / 4) return false;
            g.meet.called.store(true, .monotonic);
            return true;
        }

        /// What the lane holds put together with what the others do, and its memory freed.
        fn give(ctx: *anyopaque, sets: []const op.Aggregate.GroupSet) anyerror!void {
            const self: *Probe = @ptrCast(@alignCast(ctx));
            const g = self.g;
            self.ls.sets = try self.ls.state.allocator().dupe(op.Aggregate.GroupSet, sets);
            try g.meet.put(g, self.ls, self.told);
            self.ls.sets = &.{};
            for (0..pq_parts) |p| _ = self.ls.parts.free(p);
            self.ls.cold.empty();
            self.told = 0;
        }

        /// The partial sealed: what it told `live` moves to `held`.
        fn sealed(self: *Probe) void {
            _ = self.g.live.fetchSub(self.told, .monotonic);
            self.told = 0;
        }
    };

    fn mergedParts(self: *const AggSink) usize {
        if (self.la.by.len == 0 or self.firstOnly()) return 1;
        return pq_parts + if (self.shared()) |c| c.stripes else 0;
    }

    /// The window the lanes share, once it opened.
    fn shared(self: *const AggSink) ?*const op.Aggregate.Common {
        const c = if (self.common) |*x| x else return null;
        return if (c.open.load(.acquire)) c else null;
    }

    /// The window the lanes share, the input's own statistics telling how far the key
    /// reaches: for one whole-number key read as a file has it, its values in any order, as
    /// a lane puts those together itself that lie side by side. The most memory it may
    /// take is a quarter of the budget.
    fn commonOf(self: *AggSink, chain: op.Op) !?*op.Aggregate.Common {
        self.seek.lock();
        defer self.seek.unlock();
        if (!self.sought) {
            self.sought = true;
            self.common = try self.seekCommon(chain);
            if (self.common) |*c| self.heldGrew(c.bytes());
        }
        return if (self.common) |*c| c else null;
    }

    fn seekCommon(self: *AggSink, chain: op.Op) !?op.Aggregate.Common {
        const Dense = op.Aggregate.Dense;
        const m = self.m orelse return null;
        if (m.* != .parquet or self.la.by.len != 1 or self.partials.len < 2 or self.roll != null) return null;
        const like = m.parquet.like orelse return null;
        const kind = op.Aggregate.keyKindOf(self.la.in_schema.fields[self.la.by[0]].ty.kind) orelse return null;
        const layout = try self.env.arena.create(op.Aggregate.Layout);
        layout.* = try op.Aggregate.Layout.init(self.env.arena, self.la.aggs);
        if (!Dense.serves(&.{kind}, layout)) return null;
        const name = later.sourceOf(chain, self.la.by[0]) orelse return null;
        const reach = pqdecode.fileReach(like, name) orelse return null;
        if (reach.group < (@as(i128, reach.hi) - reach.lo) >> 2) return null;
        const rows = std.math.cast(usize, like.md.num_rows) orelse return null;
        const most = if (self.budget > 0) @min(self.budget / 4, common_most) else common_most;
        return .over(layout, reach.lo, reach.hi, rows, Dense.share(self.threads, self.budget), most);
    }

    const common_most = 512 << 20;

    /// The memory the merged groups leave to the lanes between two of their meetings; 0
    /// where they take most of it, each meeting then going over many groups for few rows,
    /// and the run is given up once the lanes have filled the rest.
    fn leaves(self: *const AggSink) usize {
        const left = self.pours -| self.held.load(.monotonic);
        return if (left < self.pours / 2) 0 else left;
    }

    /// What the lanes do with the rows they set aside, once these tell how many keys the
    /// input has: keep them all until its end, as they fit in memory; put them together
    /// into groups as they fill it (`Meet`), as the groups do; or give up now, as neither.
    const Course = enum(u8) { unknown, keep, meet, disk };

    /// Judges the course again as the sketch comes to tell more of the keys.
    fn tell(self: *AggSink) void {
        const n = self.sketch.marked.load(.acquire);
        if (n < 2 or self.judged.load(.monotonic) >= n or self.judged.swap(n, .monotonic) >= n) return;
        self.course.store(self.judge() orelse return, .monotonic);
    }

    /// The course by what the rows to come will take, set aside as those so far were and
    /// bringing the keys the sketch foresees; null where the input does not tell how many
    /// there are. Keeping them is begun with some memory to spare, and gone on with for as
    /// long as they fit. Where sums follow the order of the rows only what the lanes hold
    /// sends them to disk, never a forecast, which follows the lanes' timing.
    fn judge(self: *const AggSink) ?Course {
        const s = &self.sketch;
        const came = s.came.load(.monotonic);
        const read = if (self.read) |r| r.load(.monotonic) - self.read0 else came;
        const left = (self.bound orelse return null) -| read;
        const come = share(left, came, @max(read, 1));
        const rows: f64 = @floatFromInt(s.rows.load(.monotonic));
        const live: f64 = @floatFromInt(self.live.load(.monotonic) + self.held.load(.monotonic));
        const n = s.kept.load(.monotonic);
        if (n == 0) return null;
        const kept = live + share(s.bytes.load(.monotonic), 1, n) * come;
        const groups = (s.among(rows + come) orelse return null) * self.recordBytes();
        const pours: f64 = @floatFromInt(self.pours);
        const most = if (self.course.load(.monotonic) == .keep) pours else pours * 0.9;
        const forgets = if (self.over) |o| !rereads(o) else false;
        if ((if (forgets) kept else kept + groups) <= most) return .keep;
        return if (groups <= pours / 2 or !self.whole) .meet else .disk;
    }

    /// `of` times `a` over `b`.
    fn share(of: u64, a: u64, b: u64) f64 {
        return @as(f64, @floatFromInt(of)) * @as(f64, @floatFromInt(a)) / @as(f64, @floatFromInt(b));
    }

    /// The bytes a merged group takes, its key's text counted as short.
    fn recordBytes(self: *const AggSink) f64 {
        return @floatFromInt(32 + 16 * self.la.by.len + self.record);
    }

    /// Whether a lane may set rows aside: its one partial's groups are then merged
    /// whole, in any order, with nothing else counted or cut from them.
    fn setsAside(self: *const AggSink) bool {
        if (!self.whole or self.la.by.len == 0 or self.cut != null or self.first != null) return false;
        return for (self.la.aggs) |a| {
            if (a.distinct) break false;
        } else true;
    }

    /// Whether a morsel may set all its rows aside, for each partition's merge to fold them
    /// in the place its groups would have: the same groups then add up the same at any `-j`.
    fn takesInOrder(self: *const AggSink) bool {
        if (self.whole or self.la.by.len == 0 or self.cut != null or self.first != null) return false;
        return for (self.la.aggs) |a| {
            if (a.distinct) break false;
        } else true;
    }

    /// Partition `p`'s rows set aside by every lane, folded into its merged groups.
    fn foldAside(self: *AggSink, p: usize) !void {
        const gpa = self.env.gpa;
        const held = try gpa.alloc(*const op.Aggregate.Cold, self.partials.len);
        defer gpa.free(held);
        var n: usize = 0;
        var like: ?*const op.Aggregate.GroupSet = null;
        for (self.partials) |lp| if (lp) |ls| {
            if (ls.sets.len > p) like = like orelse &ls.sets[p];
            if (ls.cold.count(p) == 0) continue;
            held[n] = &ls.cold;
            n += 1;
        };
        if (n > 0) try self.foldRows(p, held[0..n], like.?);
    }

    /// Partition `p` of what `held` hold, their groups and the rows they set aside, put
    /// together with its merged groups, the run given up where these alone pass the budget.
    fn join(self: *AggSink, p: usize, held: []const *Partial) !void {
        if (self.budget > 0 and self.held.load(.monotonic) > self.budget) return error.AggregatePastMemory;
        const dst = &self.parts[p];
        const grown = dst.arena.queryCapacity();
        defer self.heldGrew(dst.arena.queryCapacity() -| grown);
        const colds = try self.env.gpa.alloc(*const op.Aggregate.Cold, held.len);
        defer self.env.gpa.free(colds);
        var n: usize = 0;
        for (held) |ls| {
            if (ls.sets[p].len > 0) try (try self.mergeOf(p, &ls.sets[p], 0)).addSet(&ls.sets[p]);
            if (ls.cold.count(p) == 0) continue;
            colds[n] = &ls.cold;
            n += 1;
        }
        if (n > 0) try self.foldRows(p, colds[0..n], &held[0].sets[p]);
    }

    /// Partition `p`'s merged groups, its lock held, begun like `set` for `groups` when there
    /// are none.
    fn mergeOf(self: *AggSink, p: usize, like: *const op.Aggregate.GroupSet, groups: usize) !*op.Aggregate.GroupMerge {
        const dst = &self.parts[p];
        if (dst.merge == null) {
            dst.merge = try op.Aggregate.GroupMerge.initFor(dst.arena.allocator(), like, self.la.aggs, .{ .groups = groups });
            dst.merge.?.own = true;
        }
        return &dst.merge.?;
    }

    /// The groups to expect of a partition's `rows` set aside: its part of all the keys, and
    /// some more, as the partitions differ.
    fn foreseen(self: *const AggSink, rows: usize) usize {
        const all = self.sketch.among(@floatFromInt(self.sketch.rows.load(.monotonic))) orelse return 0;
        return @min(rows, @as(usize, @intFromFloat(all * 1.1 / @as(f64, pq_parts))));
    }

    /// The rows of partition `p` in `held` folded into its merged groups, its lock held.
    fn foldRows(self: *AggSink, p: usize, held: []const *const op.Aggregate.Cold, like: *const op.Aggregate.GroupSet) !void {
        var n: usize = 0;
        for (held) |c| n += c.count(p);
        const merge_of = try self.mergeOf(p, like, self.foreseen(n));
        var rows = op.Aggregate.ColdRows{ .schema = self.la.in_schema, .lanes = held, .p = p };
        var scan = op.Scan{ .src = rows.source() };
        var state = std.heap.ArenaAllocator.init(pagecache.process);
        defer state.deinit();
        var agg = self.la.serial();
        agg.child = .{ .scan = &scan };
        agg.state = state.allocator();
        agg.gpa = pagecache.process;
        agg.onto = .{ .part = p, .merge = merge_of };
        _ = try agg.drainSet();
    }

    /// Whether only partition 0 is finished and written (`first`).
    fn firstOnly(self: *const AggSink) bool {
        const f = self.first orelse return false;
        return f.certain.load(.acquire);
    }

    /// Merge into partition `p`, its lock held, the partials from its watermark on
    /// that are done, in morsel order, freeing each one's share as merged unless its
    /// groups' values are used where they are (`Aggregate.sharesWell`). An
    /// ungrouped aggregate merges into partition 0 alone (it has no key to hash, and
    /// the radix merge once dropped every partial, so COUNT(*) returned 0), keeping
    /// its partials, whose DISTINCT pairs its merge reads when it settles.
    fn drain(self: *AggSink, p: usize) !void {
        const dst = &self.parts[p];
        const grown = dst.arena.queryCapacity();
        defer self.heldGrew(dst.arena.queryCapacity() -| grown);
        while (dst.next < self.partials.len and self.done[dst.next].load(.acquire)) : (dst.next += 1) {
            const ls = self.partials[dst.next].?;
            if (ls.cold.on and !self.whole) {
                try self.drainRows(p);
                dst.next -= 1;
                continue;
            }
            if (self.la.by.len == 0) {
                for (ls.sets) |*st| {
                    if (dst.merge == null) {
                        dst.merge = try op.Aggregate.GroupMerge.init(dst.arena.allocator(), st, self.la.aggs);
                        dst.merge.?.threads = self.threads;
                    }
                    try dst.merge.?.addKept(st);
                }
                continue;
            }
            if (ls.sets.len <= p or ls.sets[p].len == 0) continue;
            const st = &ls.sets[p];
            if (dst.merge == null) {
                dst.merge = try op.Aggregate.GroupMerge.initFor(dst.arena.allocator(), st, self.la.aggs, try self.expect(p));
                dst.merge.?.own = true;
            }
            if (st.pairs.len > 0) return self.drainPairs(p);
            const kept = self.shared() == null and op.Aggregate.sharesWell(st, ls.parts.arenas[p].queryCapacity());
            if (self.shared() != null) {
                for (0..st.len) |i| if (!try self.common.?.adopt(dst.arena.allocator(), st.store.fixed.at(i))) {
                    _ = try dst.merge.?.add(st, i);
                };
            } else if (kept) try dst.merge.?.addKept(st) else try dst.merge.?.addSet(st);
            st.freeTable();
            if (!kept) self.heldFreed(ls.parts.free(p));
        }
    }

    /// `drain` for the partials from the watermark on that are done and set all their rows
    /// aside: partition `p`'s folded in one go, and the rows freed with the last partition.
    fn drainRows(self: *AggSink, p: usize) !void {
        const dst = &self.parts[p];
        var colds: std.ArrayListUnmanaged(*const op.Aggregate.Cold) = .empty;
        defer colds.deinit(pagecache.process);
        const like = &self.partials[dst.next].?.sets[p];
        var end = dst.next;
        while (end < self.partials.len and self.done[end].load(.acquire) and self.partials[end].?.cold.on) : (end += 1) {
            const c = &self.partials[end].?.cold;
            if (c.count(p) > 0) try colds.append(pagecache.process, c);
        }
        if (colds.items.len > 0) try self.foldRows(p, colds.items, like);
        for (self.partials[dst.next..end]) |lp| {
            const ls = lp.?;
            if (ls.cold_for.fetchSub(1, .acq_rel) != 1) continue;
            self.heldFreed(ls.cold.bytes());
            ls.cold.empty();
        }
        dst.next = end;
    }

    /// What `held` counts is what the lanes hold: each sealed partial's bytes until
    /// its partitions are merged and freed, and the merged partitions as they grow.
    /// Counting the sealed partials alone, and never the ones merged away, summed
    /// every morsel's groups: a million groups over fifty row groups passed a 2 GiB
    /// budget holding under one, and the aggregate went to disk.
    fn heldGrew(self: *AggSink, n: usize) void {
        if (n > 0) _ = self.held.fetchAdd(n, .monotonic);
    }

    fn heldFreed(self: *AggSink, n: usize) void {
        if (n == 0) return;
        var cur = self.held.load(.monotonic);
        while (self.held.cmpxchgWeak(cur, cur -| n, .monotonic, .monotonic)) |seen| cur = seen;
    }

    /// The rest of `drain` for an aggregate with DISTINCT pairs: every partial done
    /// from the watermark on handed to the merge at once (`GroupMerge.addSets`), then
    /// each one's share of partition `p` freed.
    fn drainPairs(self: *AggSink, p: usize) !void {
        const dst = &self.parts[p];
        var sets: std.ArrayListUnmanaged(*const op.Aggregate.GroupSet) = .empty;
        defer sets.deinit(pagecache.process);
        var end = dst.next;
        while (end < self.partials.len and self.done[end].load(.acquire)) : (end += 1) {
            const ls = self.partials[end].?;
            if (ls.sets.len <= p or ls.sets[p].len == 0) continue;
            try sets.append(pagecache.process, &ls.sets[p]);
        }
        try dst.merge.?.addSets(sets.items);
        for (self.partials[dst.next..end]) |lp| {
            const ls = lp.?;
            if (ls.sets.len <= p or ls.sets[p].len == 0) continue;
            ls.sets[p].freeTable();
            self.heldFreed(ls.parts.free(p));
        }
        dst.next = end;
    }

    /// What partition `p` will be handed by the partials done from its watermark on, and of
    /// the rows they set aside: all of them at finalize, so its merge's indexes are sized
    /// once.
    fn expect(self: *AggSink, p: usize) !op.Aggregate.GroupMerge.Expect {
        var groups: usize = 0;
        var aside: usize = 0;
        var ndistinct: usize = 0;
        var i = self.parts[p].next;
        while (i < self.partials.len and self.done[i].load(.acquire)) : (i += 1) {
            const ls = self.partials[i].?;
            if (ls.sets.len <= p) continue;
            groups += ls.sets[p].len;
            aside += ls.cold.count(p);
            ndistinct = @max(ndistinct, ls.sets[p].pairs.len);
        }
        const pairs = try self.parts[p].arena.allocator().alloc(usize, ndistinct);
        @memset(pairs, 0);
        i = self.parts[p].next;
        while (i < self.partials.len and self.done[i].load(.acquire)) : (i += 1) {
            const ls = self.partials[i].?;
            if (ls.sets.len <= p) continue;
            for (ls.sets[p].pairs, pairs[0..ls.sets[p].pairs.len]) |*pp, *np| np.* += pp.records(p);
        }
        return .{ .groups = groups + self.foreseen(aside), .pairs = pairs, .threads = self.threads };
    }

    /// Partition `p`'s last partials, merged and settled once every morsel is done.
    fn finishPart(self: *AggSink, p: usize) !void {
        const dst = &self.parts[p];
        dst.mtx.lock();
        defer dst.mtx.unlock();
        if (p >= pq_parts) {
            const made = try self.mergeOf(p, &self.partials[0].?.sets[0], 0);
            try self.shared().?.give(p - pq_parts, made.set.store.fixed);
            made.set.len = made.set.store.fixed.len;
            if (self.env.profile) |pr| if (pr.rootAt(.aggregate, self.la.at)) |a| pr.gave(a, made.set.len);
            try made.settle();
            return made.deinit();
        }
        try self.drain(p);
        if (self.la.by.len == 0) return;
        if (self.whole) try self.foldAside(p);
        if (self.roll != null) return;
        if (dst.merge) |*m| {
            try m.settle();
            m.deinit();
        }
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(ptr: *anyopaque) anyerror!void {
        const self: *AggSink = @ptrCast(@alignCast(ptr));
        if (self.cut) |c| if (c.cutting()) return;
        const env = self.env;
        if (self.unmatched.len > 0) {
            var mem: LaneMem = .{};
            mem.init();
            defer mem.deinit();
            const chain = (try drainChain(mem.work.allocator(), env.errctx, self.unmatched)).?;
            const last = self.partials.len - 1;
            try sink(ptr, &mem, last, chain, &last);
        }
        const t_mrg0 = std.time.Instant.now() catch unreachable;
        if (self.over) |over| if (self.shared() == null and !self.firstOnly() and self.pending() >= agg_combine_parallel_min and try self.hand(over)) {
            if (env.profile) |p| {
                try p.phase("fold on the lanes", t_mrg0.since(self.t0) -| self.meet.ns);
                if (self.meet.ended > 0) try p.phase(try msgfmt.allocPrint(env.arena, "merge the groups so far, {d} times, to stay in --op-memory", .{self.meet.ended}), self.meet.ns);
                try p.phase("merge the groups and hand them on, a partition at a time", (std.time.Instant.now() catch unreachable).since(t_mrg0));
            }
            return;
        };
        try self.merge();
        const t_mrg1 = std.time.Instant.now() catch unreachable;
        if (self.roll) |r| return self.writeRolled(r, t_mrg0, t_mrg1);
        const sets = try partSets(env.arena, self.parts[0..self.mergedParts()]);
        var groups: usize = 0;
        for (sets) |st| groups += st.len;
        env.log.log(.debug, "parallel aggregate: fold {d}ms, merge {d}ms, {d} groups in {d} partitions", .{ t_mrg0.since(self.t0) / 1_000_000, t_mrg1.since(t_mrg0) / 1_000_000, groups, sets.len });

        const after = try chainAt(env, self.la.out_schema.*, self.tail);
        const sel = if (try self.topN()) |s| s else try limitSel(env.arena, self.la.aggs, sets, after.recs);
        const snk = if (self.to) |t| t else try openTailSink(env, self.w, after.out.*);
        var guard = SinkGuard.init(snk);
        defer guard.abort();
        const span = trace.begin("aggregate emit and write", 0);
        try writeGroups(env, snk, self.la.emitter(env), sets, sel, null, after.recs, self.threads, self.stats);
        span.end();
        if (env.profile) |p| {
            try p.phase("fold on the lanes", t_mrg0.since(self.t0) -| self.meet.ns);
            if (self.meet.ended > 0) try p.phase(try msgfmt.allocPrint(env.arena, "merge the groups so far, {d} times, to stay in --op-memory", .{self.meet.ended}), self.meet.ns);
            try p.phase("merge the lanes' groups", t_mrg1.since(t_mrg0));
            try p.phase("emit and write the groups", (std.time.Instant.now() catch unreachable).since(t_mrg1));
        }
        try guard.close();
    }

    /// The merged groups rolled up into the grouping sets of `r`, whose groups go
    /// through the tail as those of the aggregate that spells the sets out. Past the
    /// budget with them the run gives up, as it does when its partials pass it.
    fn writeRolled(self: *AggSink, r: rollup.Roll, fold_end: std.time.Instant, merged: std.time.Instant) !void {
        const env = self.env;
        var parts = std.array_list.Managed(*op.Aggregate.GroupMerge).init(env.arena);
        for (self.parts) |*pp| if (pp.merge) |*m| if (m.set.len > 0) try parts.append(m);
        var made = try rollup.make(env.arena, r, parts.items, self.la.aggs, self.threads);
        defer made.deinit();
        if (self.budget > 0 and self.held.load(.monotonic) + made.bytes() > self.budget) return error.AggregatePastMemory;
        const rolled = std.time.Instant.now() catch unreachable;

        const after = try chainAt(env, r.out.out.*, self.tail);
        const snk = if (self.to) |t| t else try openTailSink(env, self.w, after.out.*);
        var guard = SinkGuard.init(snk);
        defer guard.abort();
        const em = self.la.emitter(env);
        if (parts.items.len == 0) {
            const owed: []const Batch = if (try r.totals(env.arena, em)) |b| try env.arena.dupe(Batch, &.{b}) else &.{};
            var ms = MemSource{ .m = .{ .schema = r.out.out.*, .batches = owed } };
            try writeTailFrom(env, snk, ms.source(), after.recs, self.stats, .aggregate);
        } else {
            const sets = try env.arena.alloc(op.Aggregate.GroupSet, made.units.len);
            const ids = try env.arena.alloc(usize, made.units.len);
            for (made.units, sets, ids) |u, *s, *id| {
                s.* = u.groups;
                id.* = u.set;
            }
            try writeGroups(env, snk, em, sets, null, .{ .roll = r, .ids = ids }, after.recs, self.threads, self.stats);
        }
        if (env.profile) |p| {
            try p.phase("fold on the lanes", fold_end.since(self.t0));
            try p.phase("merge the lanes' groups", merged.since(fold_end));
            try p.phase(try msgfmt.allocPrint(env.arena, "roll the groups up into {d} grouping sets", .{r.rolls.sets.len}), rolled.since(merged));
            try p.phase("emit and write the groups", (std.time.Instant.now() catch unreachable).since(rolled));
        }
        try guard.close();
    }

    /// The merged groups handed to the pipeline over them a partition at a time, each
    /// merged as it is asked for; forgotten once it is through, unless it may be asked for
    /// again (`keep`).
    const Handed = struct {
        g: *AggSink,
        keep: bool,
        made: []bool,
        lent: []bool,

        const vtable = grouped.Groups.VTable{ .fill = fill, .drop = drop };

        fn fill(ptr: *anyopaque, u: *grouped.Unit) anyerror!void {
            const self: *Handed = @ptrCast(@alignCast(ptr));
            const pp = &self.g.parts[u.i];
            if (!self.made[u.i]) {
                self.lent[u.i] = !self.keep and pp.merge == null;
                if (self.lent[u.i]) std.mem.swap(std.heap.ArenaAllocator, &pp.arena, &u.l.lend);
                try self.g.finishPart(u.i);
                self.made[u.i] = true;
            }
            const m = if (pp.merge) |*x| x else return;
            u.set = try m.result();
            try u.all();
        }

        fn drop(ptr: *anyopaque, u: *grouped.Unit) void {
            const self: *Handed = @ptrCast(@alignCast(ptr));
            if (self.keep) return;
            const pp = &self.g.parts[u.i];
            if (pp.merge) |*m| m.deinit();
            pp.merge = null;
            _ = pp.arena.reset(if (self.lent[u.i]) .retain_capacity else .free_all);
            if (self.lent[u.i]) std.mem.swap(std.heap.ArenaAllocator, &pp.arena, &u.l.lend);
            self.lent[u.i] = false;
        }
    };

    /// The groups run through the pipeline over them, `over`, a partition at a time; false
    /// where it turns out not to be one for the lanes, no group merged yet.
    fn hand(self: *AggSink, over: LaneShape) !bool {
        const env = self.env;
        const keep = rereads(over);
        if (keep and self.budget > 0 and self.course.load(.monotonic) == .disk) return error.AggregatePastMemory;
        const n = self.mergedParts();
        const flags = try env.arena.alloc(bool, 2 * n);
        @memset(flags, false);
        var h = Handed{ .g = self, .keep = keep, .made = flags[0..n], .lent = flags[n..] };
        const groups = grouped.Groups{ .ptr = &h, .vtable = &Handed.vtable, .agg = self.la.emitter(env), .best = try bestOver(env.arena, self.la, self.tail), .count = n, .max_lanes = std.math.maxInt(usize), .label = self.m.?.label(), .unit = "partitions" };
        const own = if (env.profile) |p| p.takeRoot(.aggregate) else null;
        if (!try grouped.write(env, &groups, self.agg_stage, over, self.w, self.opts, self.stats, self.lanes_used)) {
            if (std.mem.indexOfScalar(bool, h.made, true) != null) return error.AggregatePastMemory;
            if (own) |a| try env.profile.?.giveBack(a);
            return false;
        }
        if (own) |a| try env.profile.?.graftScan(a);
        return true;
    }

    /// Whether the pipeline `over` may come back for groups it has had: one that keeps
    /// more the more it is given may outgrow the memory, and then begins again.
    fn rereads(over: LaneShape) bool {
        return switch (over) {
            .map, .top_n => false,
            .sort => |x| x.srt.node == .window,
            .sink => |x| x.agg.node.aggregate.by.len > 0 or for (x.agg.node.aggregate.aggs) |a| {
                if (a.distinct or a.func == .median or a.func == .percentile_cont or a.func == .percentile_disc or a.func == .mode or a.func == .entropy) break true;
            } else false,
            else => true,
        };
    }

    /// What the workers left unmerged, a partition per task.
    fn merge(self: *AggSink) !void {
        const span = trace.begin("aggregate merge", 0);
        defer span.end();
        const all = self.mergedParts();
        var ctx = FinishCtx{ .g = self, .queue = .{ .nitems = @min(all, pq_parts) } };
        const lanes = if (self.pending() < agg_combine_parallel_min) 1 else @min(self.threads, ctx.queue.nitems);
        _ = try parallel.spawnJoin(self.env.arena, lanes, finishWorker, &ctx);
        if (ctx.queue.failure()) |e| return e;
        if (all <= pq_parts) return;
        var stripes = FinishCtx{ .g = self, .from = pq_parts, .queue = .{ .nitems = all - pq_parts } };
        _ = try parallel.spawnJoin(self.env.arena, @min(self.threads, all - pq_parts), finishWorker, &stripes);
        if (stripes.queue.failure()) |e| return e;
    }

    /// The group records and DISTINCT pairs the partitions have yet to merge: below
    /// `agg_combine_parallel_min` one thread merges them faster than lanes started for it.
    fn pending(self: *AggSink) usize {
        var n: usize = 0;
        for (self.parts[0..pq_parts], 0..) |*pp, p| for (self.partials[pp.next..]) |lp| {
            const ls = lp orelse continue;
            if (ls.sets.len <= p) continue;
            n += ls.sets[p].len + ls.cold.count(p);
            for (ls.sets[p].pairs) |*pairs| n += pairs.work(p);
        };
        return n;
    }

    const FinishCtx = struct { g: *AggSink, from: usize = 0, queue: WorkQueue };

    const finishWorker = dispatchWorker(FinishCtx, finishOne);

    fn finishOne(ctx: *FinishCtx, p: usize) !void {
        return ctx.g.finishPart(ctx.from + p);
    }

    /// Each partition's best groups when the tail is only ORDER BY and LIMIT, so the
    /// emit skips the rest (a full sort of the merged groups was 3x slower than serial).
    fn topN(self: *AggSink) !?[]const []const u32 {
        const arena = self.env.arena;
        const b = (try bestOver(arena, self.la, self.tail)) orelse return null;
        var tctx = PqTopNCtx{
            .parts = self.parts,
            .keys = b.keys,
            .by_len = self.la.by.len,
            .n = b.n,
            .queue = .{ .nitems = self.mergedParts() },
            .sel = try arena.alloc([]const u32, self.mergedParts()),
        };
        _ = try parallel.spawnJoin(arena, @min(self.threads, tctx.queue.nitems), pqTopNWorker, &tctx);
        if (tctx.queue.failure()) |e| return e;
        var kept = std.array_list.Managed([]const u32).init(arena);
        for (self.parts[0..tctx.sel.len], tctx.sel) |*pp, sl| {
            if (pp.merge != null) try kept.append(sl);
        }
        return kept.items;
    }
};

/// The groups of `la` that `tail` keeps, when it is only ORDER BY and LIMIT.
fn bestOver(arena: std.mem.Allocator, la: LaneAgg, tail: []const ast.Stage) !?grouped.Best {
    const tn = topNTail(tail) orelse return null;
    const keys = try arena.alloc(op.Sort.Key, tn.keys.len);
    for (tn.keys, keys) |k, *o| {
        if (k.position != 0) return null;
        o.* = .{ .idx = la.out_schema.resolve(k.field.parts) orelse return null, .desc = k.desc, .nulls_first = k.nulls_first };
    }
    return .{ .keys = keys, .n = tn.n };
}

/// The first groups, in the order they are written, that a tail which only passes
/// columns through and then limits keeps, when every result finishes without fail
/// (`Aggregate.finishesAlways`): the rest are not emitted (a `GROUP BY … LIMIT 10`
/// over two million groups emitted every one of them to keep ten).
fn limitSel(arena: std.mem.Allocator, aggs: []const op.Aggregate.Agg, sets: []const op.Aggregate.GroupSet, tail: []const analyze.Resolved) !?[]const []const u32 {
    var left = limitKeeps(aggs, tail) orelse return null;
    const sel = try arena.alloc([]const u32, sets.len);
    for (sets, sel) |st, *s| {
        const n: usize = @intCast(@min(left, st.len));
        const idx = try arena.alloc(u32, n);
        for (idx, 0..) |*x, g| x.* = @intCast(g);
        s.* = idx;
        left -= n;
    }
    return sel;
}

/// The groups, its count and offset, that a tail which only passes columns through
/// and then limits keeps, when every result of `aggs` finishes without fail.
fn limitKeeps(aggs: []const op.Aggregate.Agg, tail: []const analyze.Resolved) ?u64 {
    if (tail.len == 0 or tail[tail.len - 1].plan != .limit or !op.Aggregate.finishesAlways(aggs)) return null;
    for (tail[0 .. tail.len - 1]) |r| {
        if (r.plan != .project) return null;
        for (r.plan.project) |c| if (c.source != .passthrough) return null;
    }
    const lim = tail[tail.len - 1].stage.node.limit;
    if (lim.with_ties or lim.count_expr != null or lim.offset_expr != null) return null;
    return lim.count +| lim.offset;
}

/// The most groups a LIMIT may keep for the lanes to take them from partition 0
/// alone: a lane's bounded partition table, `drain.lane_table` entries, clears before
/// it holds many more keys at once.
const first_max: u64 = 512;

/// What tells the lanes a LIMIT's groups all lie in partition 0 (`Aggregate.First`),
/// for a grouped aggregate with no DISTINCT under a tail `limitKeeps` takes.
fn firstFor(env: *Env, la: LaneAgg, tail: []const ast.Stage) !?*op.Aggregate.First {
    if (la.by.len == 0) return null;
    for (la.aggs) |a| if (a.distinct) return null;
    const after = try chainAt(env, la.out_schema.*, tail);
    const need = limitKeeps(la.aggs, after.recs) orelse return null;
    if (need == 0 or need > first_max) return null;
    const f = try env.arena.create(op.Aggregate.First);
    f.* = .{ .need = @intCast(need) };
    return f;
}

/// The aggregate pipeline `shape` over `m`: the morsels through its map stages and
/// joins into the aggregate sink. False sends it to the serial plan: a join's build
/// side past its lane threshold, or partials past --op-memory. Without `m_in` the
/// head is held in memory (`run/output.zig`'s `flipLaterJoin`) and the first join
/// must turn around, the lanes reading its right side; false when it does not.
pub fn runParallelAgg(env: *Env, m_in: ?*const Morsels, head: ?ast.Stage, shape: SinkShape, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) anyerror!bool {
    const src_base = env.sources.items.len;
    const fed = (try feed(env, m_in, head, shape.prefix, shape.joins, try std.mem.concat(env.arena, ast.Stage, &.{ &.{shape.agg}, shape.tail }), .any, w, opts)) orelse return false;
    defer if (fed.mapped) |mc| mc.close();
    const m = &fed.m;
    const pre_recs = fed.recs;
    const joins = fed.joins;
    var strs = op.Aggregate.StrTable.init(pagecache.process);
    defer strs.deinit();
    const la = LaneAgg.of(env, try resolveAt(env, fed.out_schema, shape.agg), &strs);
    if (m.* != .sql) env.src_name = m.label();
    env.sink_name = sinkLabel(env, w);

    const roll = if (shape.roll) |laid| try rollup.Roll.of(env, fed.out_schema, laid) else null;
    const fold = Fold{ .m = m, .la = la, .roll = roll, .pre_recs = pre_recs, .joins = joins, .shape = shape, .w = w, .opts = opts, .stats = stats, .lanes_used = lanes_used, .read_at = fed.read_at, .src_base = src_base };
    if (roll == null) switch (try byRowGroup(env, fold)) {
        .written => return true,
        .not => {},
        .after => |first| {
            var again = obs.RowCounter{};
            const got = try foldAll(env, fold.reread(try env.arena.create(Morsels)), null, &again);
            _ = env.rows_read.fetchAdd(again.load(.monotonic) -| first, .monotonic);
            return got == .written;
        },
    };
    const cut = if (joins.len == 0 and roll == null) try agg_cut.prepare(env, m, pre_recs, la.serial(), shape.tail, opts) else null;
    switch (try foldAll(env, fold, cut, env.rows_read)) {
        .written => return true,
        .serial => return false,
        .cut => {},
    }
    if (try agg_cut.finish(env, cut.?, m, pre_recs, la.serial(), shape.tail, w, opts, stats, lanes_used)) return true;
    if (env.profile) |p| if (std.time.Instant.now()) |now| try p.phase("count the rows of each key hash cell, the cut then given up", now.since(cut.?.t0)) else |_| {};
    var unseen = obs.RowCounter{};
    return switch (try foldAll(env, fold.reread(try env.arena.create(Morsels)), null, &unseen)) {
        .written => true,
        .serial => false,
        .cut => unreachable,
    };
}

/// `f` folded a row group at a time, its tail run over each one's groups, where the file
/// is in the order of a key (`grouped.zig`); false for any other, or a tail only one lane
/// can run, nothing written. A footer found not to hold is known before anything is
/// written, `after` saying how many rows were read by that time; where the groups are
/// written as they come it is looked into first.
fn byRowGroup(env: *Env, f: Fold) !union(enum) { written, not, after: u64 } {
    const over = (try grouped.shapeOver(env.arena, f.shape.agg, f.shape.tail)) orelse return .not;
    const p: Pipeline = .{ .m = f.m, .recs = f.pre_recs, .joins = f.joins, .errctx = env.errctx, .rows_read = env.rows_read, .read_at = f.read_at, .reads = try readBy(env.arena, f.la, true), .texts = try readBy(env.arena, f.la, false) };
    const g = (try grouped.plan(env, p, f.la.serial())) orelse return .not;
    defer g.deinit();
    if (over == .map and !try g.holds(env, f.opts.lanes())) return .not;
    g.groups.best = try bestOver(env.arena, f.la, f.shape.tail);
    const read0 = env.rows_read.load(.monotonic);
    const mark: Profile.Mark = if (env.profile) |pr| pr.mark() else .{};
    const written = grouped.write(env, &g.groups, f.shape.agg, over, f.w, f.opts, f.stats, f.lanes_used) catch |e| blk: {
        if (e != error.KeysPastStatistics or over == .map) return e;
        break :blk false;
    };
    if (@import("builtin").is_test and written) _ = grouped.by_row_group.fetchAdd(1, .monotonic);
    if (!written) {
        if (env.profile) |pr| pr.dropSince(mark);
        return .{ .after = env.rows_read.load(.monotonic) - read0 };
    }
    if (env.profile) |pr| {
        try graftBuilds(pr, f.joins);
        if (pr.rootUnder()) |u| try pr.graftScan(u);
        const units = try msgfmt.allocPrint(env.arena, ", {d} {s}", .{ g.groups.count, g.groups.unit });
        const next = pr.path[f.m.label().len .. std.mem.lastIndexOf(u8, pr.path, units) orelse pr.path.len];
        const unit = if (f.m.* == .mem) "part of the rows" else "row group";
        pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel aggregate a {s} at a time, as no two hold the same keys, then{s}, {d} {s}", .{ f.m.label(), unit, next, f.m.count(), f.m.unitName() });
    }
    return .written;
}

/// What `foldAll` folds: the aggregate `la` over `m`'s morsels through `pre_recs` and
/// `joins`, written through `shape`'s tail into `w`.
const Fold = struct {
    m: *const Morsels,
    la: LaneAgg,
    roll: ?rollup.Roll,
    pre_recs: []const analyze.Resolved,
    joins: []const LaneJoin,
    shape: SinkShape,
    w: ast.Write,
    opts: RunOptions,
    stats: *Stats,
    lanes_used: *usize,
    read_at: u64,
    src_base: usize,

    /// As `self`, its input read once more, which its scans' tally then does not count.
    fn reread(self: Fold, m: *Morsels) Fold {
        m.* = self.m.*;
        if (m.* == .parquet) m.parquet.tally = null;
        var f = self;
        f.m = m;
        return f;
    }
};

/// `f` folded on the lanes and written (`written`), or handed to the serial plan
/// (`serial`); with `cut`, left to `agg_cut.finish` once its first read decided to cut
/// (`cut`). The rows read are counted on `rows_read`.
fn foldAll(env: *Env, f: Fold, cut: ?*agg_cut.Count, rows_read: *obs.RowCounter) !enum { written, serial, cut } {
    const la = f.la;
    const m = f.m;
    const lane_local = exact(la.aggs);
    const mm = if (lane_local) m.* else m.coarser();
    const drains = f.joins.len > 0 and f.joins[0].shared_matched != null;
    const slots = if (lane_local) mm.workers(f.opts.lanes()) else mm.count();
    var g = try AggSink.init(env, la, slots + @intFromBool(drains), f.shape.tail, f.w, f.opts.lanes(), f.stats);
    g.whole = lane_local;
    g.m = &mm;
    g.cut = cut;
    g.roll = f.roll;
    if (cut == null and f.roll == null) g.first = try firstFor(env, la, f.shape.tail);
    if (drains) g.unmatched = f.joins;
    g.agg_stage = f.shape.agg;
    g.opts = f.opts;
    g.lanes_used = f.lanes_used;
    if (f.roll == null and la.by.len > 0) g.over = try grouped.shapeOver(env.arena, f.shape.agg, f.shape.tail);
    if (la.by.len > 0) {
        g.bound = mm.rowsTold();
        g.record = (try op.Aggregate.Layout.init(env.arena, la.aggs)).size;
        if (mm != .mem) g.read = rows_read;
        g.read0 = rows_read.load(.monotonic);
    }
    var g_live = true;
    defer if (g_live) g.deinit();
    const p: Pipeline = .{ .m = &mm, .recs = f.pre_recs, .joins = f.joins, .errctx = env.errctx, .rows_read = rows_read, .per_lane = lane_local, .read_at = f.read_at, .reads = try readBy(env.arena, la, true), .texts = try readBy(env.arena, la, false) };
    const read0 = rows_read.load(.monotonic);
    const mark: Profile.Mark = if (env.profile) |pr| pr.mark() else .{};
    const used = drive(env.arena, p, g.parallelSink(), f.opts.lanes()) catch |e| {
        if (e != error.AggregatePastMemory) return e;
        if (env.profile) |pr| try pr.giveUp(mark, profile.given_up);
        if (la.by.len == 0 and f.roll == null) if (try agg_spill.globalSplit(env.arena, la.aggs, la.in_schema)) |gs| {
            g.deinit();
            g_live = false;
            return if (try runSpilledGlobal(env, p, la, gs, f.shape.tail, f.w, f.opts, f.stats, f.lanes_used, rows_read.load(.monotonic) - read0)) .written else .serial;
        };
        if (la.by.len == 0 or f.roll != null) {
            for (env.sources.items[f.src_base..]) |sc| sc.close();
            env.sources.shrinkRetainingCapacity(f.src_base);
            env.log.log(.info, "the aggregate's partials are past {d} bytes (--op-memory); it runs serially, where it can spill to disk", .{env.op_memory});
            return .serial;
        }
        g.deinit();
        g_live = false;
        return if (try runSpilled(env, p, la, f.shape.tail, f.w, f.opts, f.stats, f.lanes_used, rows_read.load(.monotonic) - read0)) .written else .serial;
    };
    f.lanes_used.* = @max(f.lanes_used.*, used);
    if (cut) |c| if (c.cutting()) {
        if (env.profile) |pr| pr.dropSince(mark);
        return .cut;
    };
    if (env.profile) |pr| {
        if (f.roll != null) try pr.redescribe(profile.keyOf(f.shape.agg.pos), .aggregate, try profile.stageText(env.arena, f.shape.agg));
        try graftBuilds(pr, f.joins);
        if (m.* == .sql) {
            pr.path = try msgfmt.allocPrint(env.arena, "{s} split-parallel aggregate, {d} {s}", .{ m.label(), m.count(), m.unitName() });
            try pr.sentOnLanes(p.read_at, try m.sql.split.sentNote(env.arena));
        } else pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel aggregate{s}{s}, {d} {s}", .{ m.label(), if (f.joins.len > 0) " over joins" else "", if (f.roll != null) " rolled up" else if (g.firstOnly()) ", its LIMIT's groups from the first key hash partition" else if (g.shared() != null) ", its groups in one window the lanes share" else "", mm.count(), m.unitName() });
    }
    return .written;
}

/// The columns of its input `la` reads: what its aggregates are over, and with `keys`
/// its keys.
fn readBy(arena: std.mem.Allocator, la: LaneAgg, keys: bool) ![]const usize {
    const unread = try arena.alloc(bool, la.in_schema.fields.len);
    @memset(unread, true);
    if (keys) for (la.by) |i| {
        unread[i] = false;
    };
    for (la.aggs) |a| if (a.arg) |e| try later.unmark(arena, e, la.in_schema.*, unread);
    var out = std.array_list.Managed(usize).init(arena);
    for (unread, 0..) |u, i| if (!u) try out.append(i);
    return out.toOwnedSlice();
}

/// A global aggregate whose DISTINCT values passed --op-memory, read again twice:
/// its other aggregates folded on the lanes as they are in memory, into one row
/// (`AggSink.to`), and its distinct counts with its rows partitioned to disk by their
/// column (`agg_spill.runGlobal`); the two rows' columns put back in the written
/// order and the tail run over them.
fn runSpilledGlobal(env: *Env, p: Pipeline, la: LaneAgg, gs: agg_spill.GlobalSplit, tail: []const ast.Stage, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize, first: u64) !bool {
    env.log.log(.info, "the aggregate's distinct values are past {d} bytes (--op-memory); its rows are partitioned to disk by them and each partition aggregated on its own", .{env.op_memory});
    const arena = env.arena;
    const d = try subAgg(arena, la, gs.distinct);
    var again = obs.RowCounter{};
    var pp = p;
    pp.rows_read = &again;
    pp.reads = null;
    pp.texts = null;
    const template = op.Aggregate{
        .stats = .{ .at = la.at },
        .child = undefined,
        .in_schema = la.in_schema,
        .by = &.{},
        .aggs = d.aggs,
        .out_schema = d.out_schema,
        .err = la.err,
        .state = undefined,
        .gpa = env.gpa,
        .space = env.space,
    };
    var drow: Batch = undefined;
    var used = try agg_spill.runGlobal(env, pp, template, gs.by, try agg_spill.distinctCombine(arena, d.aggs, d.out_schema), opts.lanes(), &drow);

    const counts = if (env.profile) |pr| pr.rootOf(.aggregate) else null;
    var others: ?profile.Id = null;
    var nrow: ?Batch = null;
    if (gs.rest.len > 0) {
        const outer = if (env.profile) |pr| try pr.aside() else 0;
        defer if (env.profile) |pr| {
            pr.scope = outer;
        };
        const n = try subAgg(arena, la, gs.rest);
        var ms = @import("../env.zig").MemSink{ .arena = arena, .batches = std.array_list.Managed(Batch).init(arena), .schema = n.out_schema.* };
        const lane_local = exact(n.aggs);
        var np = p;
        var unseen = obs.RowCounter{};
        np.rows_read = &unseen;
        np.per_lane = lane_local;
        const slots = if (lane_local) np.m.workers(opts.lanes()) else np.m.count();
        var unwritten: Stats = .{};
        var ng = try AggSink.init(env, n, slots, &.{}, w, opts.lanes(), &unwritten);
        defer ng.deinit();
        ng.whole = lane_local;
        ng.budget = 0;
        ng.to = ms.sink();
        used = @max(used, try drive(arena, np, ng.parallelSink(), opts.lanes()));
        if (ms.batches.items.len != 1 or ms.batches.items[0].len != 1) return error.AggregateGaveNoRow;
        nrow = ms.batches.items[0];
        if (env.profile) |pr| {
            try noteReread(env, pr, p);
            others = pr.rootOf(.aggregate);
        }
    }

    const cols = try arena.alloc(column.Column, la.aggs.len);
    for (gs.distinct, 0..) |at, k| cols[at] = drow.columns[k];
    if (nrow) |nr| for (gs.rest, 0..) |at, k| {
        cols[at] = nr.columns[k];
    };
    var one = OneBatch{ .b = .{ .schema = la.out_schema, .columns = cols, .len = 1 }, .sch = la.out_schema.* };
    const after = try chainAt(env, la.out_schema.*, tail);
    const snk = try openTailSink(env, w, after.out.*);
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    try writeTailFrom(env, snk, one.source(), after.recs, stats, .aggregate);
    if (counts) |c| if (others) |o| try env.profile.?.graftBeside(c, o);
    try guard.close();
    _ = p.rows_read.fetchAdd(again.load(.monotonic) -| first, .monotonic);
    lanes_used.* = @max(lanes_used.*, used);
    if (env.profile) |pr| {
        try noteReread(env, pr, p);
        pr.path = try msgfmt.allocPrint(arena, "{s} parallel aggregate partitioned to disk by its distinct values{s}, {d} {s}", .{ p.m.label(), if (gs.rest.len > 0) ", its other aggregates over a read of their own" else "", p.m.count(), p.m.unitName() });
    }
    return true;
}

/// What the lanes of a breaker's second read of `p` hang on: the builds its joins probe,
/// and what a database was sent.
pub fn noteReread(env: *Env, pr: *Profile, p: Pipeline) !void {
    try graftBuilds(pr, p.joins);
    if (p.m.* == .sql) try pr.sentOnLanes(p.read_at, try p.m.sql.split.sentNote(env.arena));
}

/// `la` narrowed to the aggregates at `at`, its output to their columns.
fn subAgg(arena: std.mem.Allocator, la: LaneAgg, at: []const usize) !LaneAgg {
    const aggs = try arena.alloc(op.Aggregate.Agg, at.len);
    const fields = try arena.alloc(types.Schema.Field, at.len);
    for (at, aggs, fields) |i, *a, *f| {
        a.* = la.aggs[i];
        f.* = la.out_schema.fields[i];
    }
    const out = try arena.create(types.Schema);
    out.* = .{ .fields = fields };
    var n = la;
    n.aggs = aggs;
    n.out_schema = out;
    return n;
}

/// A grouped aggregate whose partials passed --op-memory, read again with its rows
/// partitioned to disk by key (`agg_spill.zig`); `first` rows were read before it
/// gave up, so the read count ends at one pass.
fn runSpilled(env: *Env, p: Pipeline, la: LaneAgg, tail: []const ast.Stage, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize, first: u64) !bool {
    env.log.log(.info, "the aggregate's partials are past {d} bytes (--op-memory); its rows are partitioned to disk by key and each partition aggregated on its own", .{env.op_memory});
    var again = obs.RowCounter{};
    var pp = p;
    pp.rows_read = &again;
    pp.reads = null;
    pp.texts = null;
    const template = op.Aggregate{
        .stats = .{ .at = la.at },
        .child = undefined,
        .in_schema = la.in_schema,
        .by = la.by,
        .aggs = la.aggs,
        .out_schema = la.out_schema,
        .err = la.err,
        .state = undefined,
        .gpa = env.gpa,
        .space = env.space,
    };
    const after = try chainAt(env, la.out_schema.*, tail);
    const snk = try openTailSink(env, w, after.out.*);
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    const used = try agg_spill.run(env, pp, template, opts.lanes(), snk, after.recs, stats);
    try guard.close();
    _ = p.rows_read.fetchAdd(again.load(.monotonic) -| first, .monotonic);
    lanes_used.* = @max(lanes_used.*, used);
    if (env.profile) |pr| {
        try noteReread(env, pr, p);
        pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel aggregate partitioned to disk, {d} {s}", .{ p.m.label(), p.m.count(), p.m.unitName() });
    }
    return true;
}

/// Whether every accumulator's result is the same in any order its rows add in,
/// so a worker may fold all its morsels into one partial: no float sum or mean, no
/// variance. Per-morsel partials, merged in morsel order, keep the rest the same at
/// every `-j`, at the cost of a partial per morsel (a spread-key GROUP BY merged six
/// times the records of one partial per lane).
pub fn exact(aggs: []const op.Aggregate.Agg) bool {
    for (aggs) |a| switch (a.func) {
        .count, .count_if, .min, .max, .median, .bool_and, .bool_or, .bit_and, .bit_or, .bit_xor => {},
        .sum, .avg => if ((a.arg_ty orelse return false).kind == .float) return false,
        else => return false,
    };
    return true;
}

/// A SQL read's aggregate over key ranges, one connection per range, each range's
/// query narrowed to the projection and filters `pushdown.planAgg` allows. False
/// falls back; with the serial plan's sources already closed when it gave up late.
pub fn runParallelSqlAgg(env: *Env, pipe: *const Pipe, stages: []const ast.Stage, shape: SinkShape, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize, src_base: usize) anyerror!bool {
    const arena = env.arena;
    const desc = pipe.sql_desc orelse return false;
    if (stages[0].node != .read) return false;
    if (w.mode == .upsert and w.mode.upsert.keys.len == 0) return false;
    if (src_base >= env.sources.items.len) return false;

    const src_schema = try schemaPtr(arena, try dupeSchema(arena, env.sources.items[src_base].schema()));
    const facts = try connect_mod.factsIfWanted(env, stages[0].node.read, desc.dialect, shape.prefix, src_schema.*, true, .superset);
    const pd = try pushdown.planAgg(arena, desc.dialect, src_schema.*, shape.prefix, shape.agg.node.aggregate, facts);
    const eff = if (pd.proj_schema) |ps| try schemaPtr(arena, ps) else src_schema;
    const sp = (try planSplit(env, desc, stages[0], opts.lanes(), w)) orelse return false;

    for (env.sources.items[src_base..]) |sc| sc.close();
    env.sources.shrinkRetainingCapacity(src_base);

    const split = try arena.create(SplitCtx);
    split.* = .{ .gpa = env.gpa, .kind = desc.kind, .cfg = desc.cfg, .base_sql = sp.base_sql, .proj_select = pd.proj_select, .where_extra = pd.where_extra, .report = try connect_mod.readReport(env, @tagName(desc.kind)), .want = eff, .reach = sp.reach };
    env.log.log(.debug, "parallel sql aggregate: {d} key ranges (projection: {d}/{d} cols, filter pushdown: {s})", .{
        sp.predicates.len,
        eff.fields.len,
        src_schema.fields.len,
        if (pd.where_extra != null) "yes" else "no",
    });
    const m = Morsels{ .sql = .{ .split = split, .predicates = sp.predicates, .schema = eff } };
    return runParallelAgg(env, &m, null, shape, w, opts, stats, lanes_used);
}
