//! A grouped parallel aggregate past `--op-memory`, kept parallel by partitioning its
//! rows to disk instead of handing the whole aggregate to one lane. The morsels run
//! through the map stages and joins again, and each lane appends every row to one of
//! `fanout` files of its own, picked by the hash of the row's keys, noting the morsel
//! each batch came from. Every partition is then aggregated on its own by the serial
//! `Aggregate`, its lanes' files read back merged in morsel order, so a group sees its
//! rows in input order, as one lane does: the result is the serial plan's, float sums
//! bit for bit, at every `-j`. A partition's aggregate spills one level deeper when
//! it still outgrows a `fanout`th of `--op-memory`, a share that does not follow `-j`,
//! so neither does where it spills nor the order its groups come out in. Each
//! partition's groups go to a file of their own, and the tail reads them back in
//! partition order. A first join that keeps its unmatched build rows routes them
//! last, as the morsel after every other.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const LaneMem = @import("../parallel.zig").LaneMem;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const Stats = @import("../env.zig").Stats;
const WorkQueue = @import("../parallel.zig").WorkQueue;
const analyze = @import("../analyze.zig");
const column = @import("../../exec/column.zig");
const dispatchWorker = @import("../parallel.zig").dispatchWorker;
const driver = @import("../../exec/driver.zig");
const drive = @import("morsels.zig").drive;
const keyhash = @import("../../exec/keyhash.zig");
const obs = @import("../../exec/obs.zig");
const op = @import("../../exec/op.zig");
const parallel = @import("../parallel.zig");
const spill = @import("../../exec/spill.zig");
const spill_parts = @import("../../exec/op/spill_parts.zig");
const types = @import("../../lang/types.zig");
const writeTailFrom = @import("agg.zig").writeTailFrom;
const rowwise = @import("agg.zig").rowwise;
const OrderedOut = @import("map.zig").OrderedOut;
const orderedWorker = @import("map.zig").orderedWorker;
const Reader = @import("morsels.zig").Reader;
const chainOps = @import("../plan.zig").chainOps;
const platform = @import("../../base/platform.zig");
const profile = @import("../../exec/profile.zig");
const Profile = profile.Profile;
const drainChain = @import("join.zig").drainChain;
const ast = @import("../../lang/ast.zig");

const fanout = spill_parts.fanout;

/// A run of consecutive batches in a lane's partition file from one morsel.
pub const Tag = struct { morsel: u32, batches: u32 };

/// One lane's partition files and, per file, its batches' morsels in order; `arena`
/// holds the files' buffers and paths until the run is done with them.
const Local = struct {
    arena: std.heap.ArenaAllocator,
    writers: [fanout]?spill.Writer = @splat(null),
    tags: [fanout]std.ArrayListUnmanaged(Tag) = @splat(.empty),
    runs: [fanout]?spill.Run = @splat(null),
};

/// The routing pass's Global: every lane's `Local`, and what a row is hashed by.
const RouteSink = struct {
    gpa: std.mem.Allocator,
    space: @import("../../exec/space.zig").Space,
    schema: *const types.Schema,
    by: []const usize,
    locals: std.ArrayListUnmanaged(*Local) = .empty,
    mtx: std.Thread.Mutex = .{},
    prof: ?*Profile = null,
    /// The input's morsels: a unit past them drains a join's unmatched rows.
    units: usize,
    /// What the profile puts under the scan the rows are read back by: the chain that gave
    /// them, and the time they took to reach the files.
    below: ?profile.Id = null,
    ns: platform.Atomic(u64) = .init(0),

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };

    fn parallelSink(self: *RouteSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(ptr: *anyopaque, _: *LaneMem) anyerror!*anyopaque {
        const self: *RouteSink = @ptrCast(@alignCast(ptr));
        const l = try self.gpa.create(Local);
        l.* = .{ .arena = .init(self.gpa) };
        self.mtx.lock();
        defer self.mtx.unlock();
        self.locals.append(self.gpa, l) catch |e| {
            self.gpa.destroy(l);
            return e;
        };
        return l;
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *RouteSink = @ptrCast(@alignCast(ptr));
        const l: *Local = @ptrCast(@alignCast(local));
        var scratch = std.heap.ArenaAllocator.init(self.gpa);
        defer scratch.deinit();
        const t0 = if (self.prof != null) std.time.Instant.now() catch null else null;
        while (try chain.next(scratch.allocator())) |b| {
            try self.route(l, scratch.allocator(), b, @intCast(i));
            _ = scratch.reset(.retain_capacity);
        }
        const p = self.prof orelse return;
        if (t0) |s| if (std.time.Instant.now()) |now| {
            _ = self.ns.fetchAdd(now.since(s), .monotonic);
        } else |_| {};
        if (i >= self.units) return;
        const id = try p.absorbBelow(chain);
        self.mtx.lock();
        defer self.mtx.unlock();
        self.below = id;
    }

    fn route(self: *RouteSink, l: *Local, scratch: std.mem.Allocator, b: Batch, morsel: u32) !void {
        if (b.len == 0) return;
        const dest = try scratch.alloc(u8, b.len);
        for (dest, 0..) |*d, r| d.* = spill_parts.partOf(rowHash(b, self.by, r), 0);
        const mask = try scratch.alloc(bool, b.len);
        for (0..fanout) |p| {
            var n: usize = 0;
            for (dest, mask) |d, *m| {
                m.* = d == p;
                if (m.*) n += 1;
            }
            if (n == 0) continue;
            const cols = try scratch.alloc(column.Column, b.columns.len);
            try column.gatherColumns(scratch, b.columns, cols, mask, n);
            if (l.writers[p] == null) l.writers[p] = try spill.Writer.init(self.space, l.arena.allocator(), self.schema, "group-by-lanes");
            try l.writers[p].?.write(.{ .schema = self.schema, .columns = cols, .len = n });
            const tags = &l.tags[p];
            if (tags.items.len > 0 and tags.items[tags.items.len - 1].morsel == morsel) {
                tags.items[tags.items.len - 1].batches += 1;
            } else try tags.append(self.gpa, .{ .morsel = morsel, .batches = 1 });
        }
    }

    fn combine(ptr: *anyopaque, local: *anyopaque) anyerror!void {
        _ = ptr;
        const l: *Local = @ptrCast(@alignCast(local));
        for (&l.writers, &l.runs) |*w, *r| if (w.*) |*wr| {
            r.* = try wr.finish();
            w.* = null;
        };
    }

    fn finalize(_: *anyopaque) anyerror!void {}

    fn deinit(self: *RouteSink) void {
        for (self.locals.items) |l| {
            for (&l.writers) |*w| if (w.*) |*wr| wr.abort();
            for (&l.runs) |r| if (r) |held| spill.discard(held);
            for (&l.tags) |*t| t.deinit(self.gpa);
            l.arena.deinit();
            self.gpa.destroy(l);
        }
        self.locals.deinit(self.gpa);
    }
};

/// Row `r`'s keys hashed so that keys the aggregate groups together hash alike:
/// a NULL as `hashValue` hashes it, any other cell as `hashCell` does.
pub fn rowHash(b: Batch, by: []const usize, r: usize) u64 {
    var h = std.hash.Wyhash.init(0);
    for (by) |k| {
        const c = &b.columns[k];
        if (c.validity.get(r)) keyhash.hashCell(&h, c, r) else keyhash.hashValue(&h, .null);
    }
    return h.final();
}

/// One partition's files from every lane, read as one source in morsel order: the
/// lane holding the lowest next morsel gives that morsel's batches. Lanes claim
/// morsels in increasing order, so each lane's file already is.
pub const MergeSource = struct {
    schema: *const types.Schema,
    lanes: []Lane,
    closed: bool = false,
    /// Leaves the files for another read, whose owner discards them.
    keep: bool = false,

    pub const Lane = struct {
        run: spill.Run,
        tags: []const Tag,
        reader: ?spill.Reader = null,
        at: usize = 0,
        left: u32 = 0,
    };

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

    pub fn source(self: *MergeSource) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *MergeSource = @ptrCast(@alignCast(ptr));
        return self.schema.*;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *MergeSource = @ptrCast(@alignCast(ptr));
        var pick: ?*Lane = null;
        for (self.lanes) |*ln| {
            if (ln.left == 0 and ln.at >= ln.tags.len) continue;
            if (ln.left > 0) {
                pick = ln;
                break;
            }
            if (pick == null or ln.tags[ln.at].morsel < pick.?.tags[pick.?.at].morsel) pick = ln;
        }
        const ln = pick orelse return null;
        if (ln.left == 0) {
            ln.left = ln.tags[ln.at].batches;
            ln.at += 1;
        }
        if (ln.reader == null) ln.reader = try spill.Reader.open(ln.run);
        const j = (try ln.reader.?.nextJoined(arena, spill.joined_rows, ln.left)) orelse return error.CorruptSpill;
        ln.left -= j.frames;
        return j.batch;
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *MergeSource = @ptrCast(@alignCast(ptr));
        if (self.closed) return;
        self.closed = true;
        for (self.lanes) |*ln| {
            if (ln.reader) |*r| r.close();
            ln.reader = null;
            if (!self.keep) spill.discard(ln.run);
        }
    }
};

/// What each partition runs over its rows: the aggregate, or a DISTINCT keeping each
/// key's first row (`keys` null: every column), which spills one level deeper alike.
pub const PartOp = union(enum) {
    aggregate: op.Aggregate,
    distinct: struct { in_schema: *const types.Schema, keys: ?[]const usize, err: ?*op.ErrCtx },

    fn inSchema(self: PartOp) *const types.Schema {
        return switch (self) {
            .aggregate => |a| a.in_schema,
            .distinct => |d| d.in_schema,
        };
    }

    fn outSchema(self: PartOp) *const types.Schema {
        return switch (self) {
            .aggregate => |a| a.out_schema,
            .distinct => |d| d.in_schema,
        };
    }
};

/// The partition phase: each partition's rows run through `part` into a file.
const PartCtx = struct {
    env: *Env,
    route: *RouteSink,
    part: PartOp,
    spill_at: usize,
    results: []Runs,
    /// The rows a result run holds at most, so a unit-encoding sink's lanes may
    /// encode the runs as units of their own.
    run_rows: usize,
    paths: []std.heap.ArenaAllocator,
    queue: WorkQueue,
    /// A global aggregate's partitions each give their row, even an empty one's.
    global: bool = false,
};

fn aggregatePart(ctx: *PartCtx, p: usize) !void {
    const gpa = ctx.env.gpa;
    var lanes = std.ArrayListUnmanaged(MergeSource.Lane).empty;
    defer lanes.deinit(gpa);
    for (ctx.route.locals.items) |l| if (l.runs[p]) |held| {
        try lanes.append(gpa, .{ .run = held, .tags = l.tags[p].items });
        l.runs[p] = null;
    };
    var ms = MergeSource{ .schema = ctx.route.schema, .lanes = lanes.items };
    defer ms.source().close();
    if (lanes.items.len == 0 and !ctx.global) return;

    var st = std.heap.ArenaAllocator.init(gpa);
    var scan = op.Scan{ .src = ms.source(), .stats = .{ .at = profile.parted_at } };
    const o: op.Op = switch (ctx.part) {
        .aggregate => |plan| blk: {
            const agg = try gpa.create(op.Aggregate);
            agg.* = plan;
            agg.child = .{ .scan = &scan };
            agg.state = st.allocator();
            agg.own_state = &st;
            agg.spill_at = ctx.spill_at;
            agg.spill_depth = 1;
            break :blk .{ .aggregate = agg };
        },
        .distinct => |d| blk: {
            const dist = try gpa.create(op.Distinct);
            dist.* = .{ .child = .{ .scan = &scan }, .in_schema = d.in_schema, .keys = d.keys, .state = st.allocator(), .own_state = &st, .gpa = gpa, .err = d.err, .space = ctx.env.space, .spill_at = ctx.spill_at, .spill_depth = 1 };
            break :blk .{ .distinct = dist };
        },
    };
    defer switch (o) {
        .aggregate => |x| gpa.destroy(x),
        .distinct => |x| gpa.destroy(x),
        else => unreachable,
    };
    defer o.release();

    const pa = ctx.paths[p].allocator();
    var out: ?spill.Writer = null;
    errdefer if (out) |*w| w.abort();
    var rows: usize = 0;
    var work = std.heap.ArenaAllocator.init(gpa);
    defer work.deinit();
    while (try o.next(work.allocator())) |b| {
        if (b.len > 0) {
            if (out == null) out = try spill.Writer.init(ctx.env.space.?, pa, ctx.part.outSchema(), "group-by-groups");
            try out.?.write(b);
            rows += b.len;
            if (rows >= ctx.run_rows) {
                try ctx.results[p].append(pa, try out.?.finish());
                out = null;
                rows = 0;
            }
        }
        _ = work.reset(.retain_capacity);
    }
    if (ctx.env.profile) |pr| _ = try pr.absorb(o);
    if (out) |*w| {
        try ctx.results[p].append(pa, try w.finish());
        out = null;
    } else if (ctx.results[p].items.len == 0 and ctx.global) {
        var empty = try spill.Writer.init(ctx.env.space.?, pa, ctx.part.outSchema(), "group-by-groups");
        try ctx.results[p].append(pa, try empty.finish());
    }
}

/// A partition's result runs, in order.
const Runs = std.ArrayListUnmanaged(spill.Run);

/// The units of the parallel write: result run `i` in partition order through the
/// tail into unit `i`.
const RunWriteCtx = struct {
    runs: []?spill.Run,
    tail: []const analyze.Resolved,
    errctx: ?*op.ErrCtx,
    queue: WorkQueue,
    ordered: ?*OrderedOut,
    rows_out: platform.Atomic(u64) = .init(0),
    prof: ?*Profile,
    top: ?profile.Id = null,
    top_mtx: std.Thread.Mutex = .{},
};

const runWriteWorker = orderedWorker(RunWriteCtx, runWriteUnit);

fn runWriteUnit(ctx: *RunWriteCtx, i: usize, mem: *LaneMem, _: *Reader) !void {
    var rs = spill_parts.RunSource{ .run = ctx.runs[i].? };
    ctx.runs[i] = null;
    defer rs.end();
    var scan = op.Scan{ .src = rs.src() };
    scan.stats.at = profile.merged_at;
    const chain = try chainOps(mem.work.allocator(), ctx.errctx, ctx.tail, .{ .scan = &scan });
    _ = ctx.rows_out.fetchAdd(try ctx.ordered.?.pour(i, &ctx.queue.failed, chain, &mem.batch), .monotonic);
    if (ctx.prof) |p| {
        const top = try p.absorb(chain);
        ctx.top_mtx.lock();
        defer ctx.top_mtx.unlock();
        ctx.top = top;
    }
}

const partWorker = dispatchWorker(PartCtx, aggregatePart);

/// Every partition's groups, in partition order, as one source. A partition's file is
/// dropped a pull after it is found drained, as its last batch, which a pipelined
/// writer may still be writing, stays valid through that one.
const GroupsSource = struct {
    schema: *const types.Schema,
    results: []?spill.Run,
    at: usize = 0,
    cur: ?spill_parts.RunSource = null,
    spent: ?spill_parts.RunSource = null,

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

    fn source(self: *GroupsSource) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *GroupsSource = @ptrCast(@alignCast(ptr));
        return self.schema.*;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *GroupsSource = @ptrCast(@alignCast(ptr));
        if (self.spent) |*s| s.end();
        self.spent = null;
        while (true) {
            if (self.cur) |*c| {
                if (try c.src().next(arena)) |b| return b;
                self.spent = c.*;
                self.cur = null;
            }
            while (self.at < self.results.len and self.results[self.at] == null) self.at += 1;
            if (self.at >= self.results.len) return null;
            self.cur = .{ .run = self.results[self.at].? };
            self.results[self.at] = null;
            self.at += 1;
        }
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *GroupsSource = @ptrCast(@alignCast(ptr));
        if (self.cur) |*c| c.end();
        if (self.spent) |*s| s.end();
        self.cur = null;
        self.spent = null;
        for (self.results) |*r| if (r.*) |held| {
            spill.discard(held);
            r.* = null;
        };
    }
};

/// The grouped aggregate `plan` over `p`, partitioned to disk as the header says, its
/// groups written through `tail` into `snk`. `lanes` bounds both phases' workers.
/// `rows_read` counts the second read of the input, which the caller reconciles.
pub fn run(
    env: *Env,
    p: Pipeline,
    plan: op.Aggregate,
    lanes: usize,
    snk: driver.Sink,
    tail: []const analyze.Resolved,
    stats: *Stats,
) !usize {
    return runBy(env, p, .{ .aggregate = plan }, plan.by, null, lanes, snk, tail, stats);
}

/// A parallel DISTINCT over `p` past `--op-memory`, its rows partitioned to disk by
/// the hash of `by` (its keys, every column for a plain DISTINCT) and each partition
/// deduplicated in morsel order, so a key keeps its first row; the rows are written
/// through `tail` a partition at a time.
pub fn runDistinct(
    env: *Env,
    p: Pipeline,
    in_schema: *const types.Schema,
    keys: ?[]const usize,
    by: []const usize,
    lanes: usize,
    snk: driver.Sink,
    tail: []const analyze.Resolved,
    stats: *Stats,
) !usize {
    return runBy(env, p, .{ .distinct = .{ .in_schema = in_schema, .keys = keys, .err = env.errctx } }, by, null, lanes, snk, tail, stats);
}

/// The distinct counts `plan` (a global aggregate of COUNT DISTINCTs over column `by`
/// of the input) past `--op-memory`, kept parallel the same way: its rows
/// partitioned by that column, so each partition counts values no other holds, and
/// the partitions' counts summed by `combine` into `row`, exact at every `-j`.
pub fn runGlobal(
    env: *Env,
    p: Pipeline,
    plan: op.Aggregate,
    by: usize,
    combine: []const op.Aggregate.Agg,
    lanes: usize,
    row: *Batch,
) !usize {
    return runBy(env, p, .{ .aggregate = plan }, try env.arena.dupe(usize, &.{by}), .{ .combine = combine, .row = row }, lanes, undefined, &.{}, undefined);
}

const Combine = struct { combine: []const op.Aggregate.Agg, row: *Batch };

fn runBy(
    env: *Env,
    p: Pipeline,
    part: PartOp,
    by: []const usize,
    combine: ?Combine,
    lanes: usize,
    snk: driver.Sink,
    tail: []const analyze.Resolved,
    stats: *Stats,
) !usize {
    var rs = RouteSink{ .gpa = env.gpa, .space = env.space.?, .schema = part.inSchema(), .by = by, .prof = env.profile, .units = p.m.count() };
    defer rs.deinit();
    var pp = p;
    pp.per_lane = false;
    const used = try drive(env.arena, pp, rs.parallelSink(), lanes);
    {
        var mem: LaneMem = .{};
        mem.init();
        defer mem.deinit();
        if (try drainChain(mem.work.allocator(), env.errctx, p.joins)) |chain| {
            const local = try RouteSink.initLocal(&rs, &mem);
            const last = p.m.count();
            try RouteSink.sink(&rs, local, last, chain, &last);
            try RouteSink.combine(&rs, local);
        }
    }

    const results = try env.arena.alloc(Runs, fanout);
    @memset(results, .empty);
    const unit_rows = if (combine == null) snk.unitRows() else 0;
    const paths = try env.arena.alloc(std.heap.ArenaAllocator, fanout);
    for (paths) |*a| a.* = .init(env.gpa);
    defer for (paths) |*a| a.deinit();
    const workers = @min(lanes, fanout);
    var ctx = PartCtx{
        .env = env,
        .route = &rs,
        .part = part,
        .spill_at = @max(env.op_memory / fanout, 1),
        .results = results,
        .run_rows = if (unit_rows > 0) unit_rows else std.math.maxInt(usize),
        .paths = paths,
        .queue = .{ .nitems = fanout },
        .global = combine != null,
    };
    defer for (results) |r| for (r.items) |held| spill.discard(held);
    _ = try parallel.spawnJoin(env.arena, workers, partWorker, &ctx);
    if (ctx.queue.failure()) |e| return e;
    const feeds: profile.Kind = if (part == .distinct) .distinct else .aggregate;
    if (env.profile) |pr| if (pr.rootOf(feeds)) |top| {
        pr.charge(top, 0, rs.ns.load(.monotonic));
        if (rs.below) |below| try pr.graftInput(top, 0, below);
    };
    var nruns: usize = 0;
    for (results) |r| nruns += r.items.len;
    const flat = try env.arena.alloc(?spill.Run, nruns);
    var at: usize = 0;
    for (results) |*r| {
        for (r.items) |held| {
            flat[at] = held;
            at += 1;
        }
        r.items.len = 0;
    }
    var groups = GroupsSource{ .schema = part.outSchema(), .results = flat };
    defer groups.source().close();
    if (unit_rows > 0 and workers >= 2 and nruns >= 2 and rowwise(tail)) {
        var ord = try OrderedOut.init(env.arena, 2 * workers, snk);
        defer ord.freeRest();
        var wctx = RunWriteCtx{ .runs = flat, .tail = tail, .errctx = env.errctx, .queue = .{ .nitems = nruns }, .ordered = &ord, .prof = env.profile };
        _ = try parallel.spawnJoin(env.arena, workers, runWriteWorker, &wctx);
        if (wctx.queue.failure()) |e| return e;
        stats.rows_out += wctx.rows_out.load(.monotonic);
        if (env.profile) |pr| if (wctx.top) |top| if (pr.rootOf(feeds)) |below| try pr.graftLeaf(top, below);
        return used;
    }
    const c = combine orelse {
        try writeTailFrom(env, snk, groups.source(), tail, stats, feeds);
        return used;
    };
    const plan = part.aggregate;
    var scan = op.Scan{ .src = groups.source() };
    var st = std.heap.ArenaAllocator.init(env.gpa);
    var comb = op.Aggregate{ .child = .{ .scan = &scan }, .in_schema = plan.out_schema, .by = &.{}, .aggs = c.combine, .out_schema = plan.out_schema, .err = plan.err, .state = st.allocator(), .own_state = &st, .gpa = env.gpa };
    const o: op.Op = .{ .aggregate = &comb };
    defer o.release();
    const b = (try o.next(env.arena)) orelse return error.AggregateGaveNoRow;
    c.row.* = try b.deepCopy(env.arena);
    return used;
}

/// A global aggregate split for `runGlobal`: its DISTINCT aggregates (`distinct`,
/// their places among `aggs`), every one a COUNT over the one column `by` of the
/// input, and the rest (`rest`), which the lanes fold as they do in memory.
pub const GlobalSplit = struct { by: usize, distinct: []const usize, rest: []const usize };

/// `aggs` as `GlobalSplit` takes them; null when one DISTINCT is not a COUNT of a
/// plain column, or two name different columns.
pub fn globalSplit(arena: std.mem.Allocator, aggs: []const op.Aggregate.Agg, in: *const types.Schema) !?GlobalSplit {
    var by: ?usize = null;
    var distinct = std.ArrayListUnmanaged(usize).empty;
    var rest = std.ArrayListUnmanaged(usize).empty;
    for (aggs, 0..) |a, i| {
        if (!a.distinct) {
            try rest.append(arena, i);
            continue;
        }
        if (a.func != .count) return null;
        const e = a.arg orelse return null;
        if (e.* != .field) return null;
        const col = in.resolve(e.field.parts) orelse return null;
        if (by) |b| if (b != col) return null;
        by = col;
        try distinct.append(arena, i);
    }
    return .{ .by = by orelse return null, .distinct = distinct.items, .rest = rest.items };
}

/// The aggregates combining partitions' rows of distinct counts `out` into one: each
/// partition's counts summed, its values being none of another's.
pub fn distinctCombine(arena: std.mem.Allocator, aggs: []const op.Aggregate.Agg, out: *const types.Schema) ![]const op.Aggregate.Agg {
    const combine = try arena.alloc(op.Aggregate.Agg, aggs.len);
    for (aggs, combine, 0..) |a, *c, i| {
        const parts = try arena.alloc([]const u8, 1);
        parts[0] = out.fields[i].name;
        c.* = .{ .func = .sum, .arg = try ast.mk(arena, .{ .field = .{ .parts = parts } }), .ty = a.ty, .arg_ty = out.fields[i].ty };
    }
    return combine;
}
