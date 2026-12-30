//! A lane join whose build side is past `--op-memory`, kept on the lanes by
//! partitioning both sides to disk instead of handing the whole pipeline to the
//! serial plan. The build side is read on the lanes once, its rows routed by the hash
//! of their keys into `fine` partitions, each lane a file per partition noting the
//! morsel every batch came from. `drive` then sends the probe pipeline's morsels
//! through the stages before the join and routes its rows the same way into as many
//! partitions as it has morsels, so a sink sized by the morsels (a partial per
//! morsel) still is; build partition `f` belongs to probe partition `f % parts`.
//! Each partition is then a morsel of the rest of the pipeline: its build rows,
//! fine partition after fine partition, each in morsel order, and its probe rows in
//! morsel order, joined by a hash join of its own that spills further when the
//! partition still outgrows a `fanout`th of `--op-memory`, as `agg_spill.zig`'s
//! partitions do. A partition holds every row of its keys from both sides, so
//! inner, left, semi and anti joins come out whole; right and full joins, NOT IN,
//! keys of two types (whose hashes differ) and a build side read serially keep the
//! serial plan. Rows come out partition by partition, as the serial plan's spilled
//! join gives them, the same at every `-j`.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const LaneJoin = @import("join.zig").LaneJoin;
const LaneMem = @import("../parallel.zig").LaneMem;
const MergeSource = @import("agg_spill.zig").MergeSource;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const Tag = @import("agg_spill.zig").Tag;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const chainOps = @import("../plan.zig").chainOps;
const column = @import("../../exec/column.zig");
const driver = @import("../../exec/driver.zig");
const op = @import("../../exec/op.zig");
const rowHash = @import("agg_spill.zig").rowHash;
const spill = @import("../../exec/spill.zig");
const types = @import("../../lang/types.zig");
const Space = @import("../../exec/space.zig").Space;
const pagecache = @import("../../exec/pagecache.zig");
const platform = @import("../../base/platform.zig");
const profile = @import("../../exec/profile.zig");
const spill_parts = @import("../../exec/op/spill_parts.zig");

/// The build side's partitions, fixed before the probe pipeline's morsel count is
/// known; probe partitions take them `f % parts`.
pub const fine: usize = 64;

/// What a spilled lane join holds between its build pass and its probe pipeline.
pub const SpillJoin = struct {
    gpa: std.mem.Allocator,
    space: Space,
    op_memory: usize,
    errctx: ?*op.ErrCtx,
    build: *Router,
    /// The join as `buildLaneJoinChain` would run it, its index left out.
    lj: LaneJoin,
    closed: bool = false,

    /// The build partitions held until the run's sources close, on success or failure
    /// alike, since a pipeline may run over them twice (an aggregate past memory
    /// reads its input again, `agg_spill.zig`).
    fn closer(self: *SpillJoin) driver.Source {
        return .{ .ptr = self, .vtable = &closer_vtable };
    }

    const closer_vtable = driver.Source.VTable{ .schema = closerSchema, .next = closerNext, .close = closerClose };

    fn closerSchema(ptr: *anyopaque) types.Schema {
        const self: *SpillJoin = @ptrCast(@alignCast(ptr));
        return self.lj.right_schema.*;
    }

    fn closerNext(_: *anyopaque, _: std.mem.Allocator) anyerror!?Batch {
        return null;
    }

    fn closerClose(ptr: *anyopaque) void {
        const self: *SpillJoin = @ptrCast(@alignCast(ptr));
        if (self.closed) return;
        self.closed = true;
        self.build.deinit();
    }
};

/// Whether the lane join `lj` may run partitioned: a kind whose rows a partition
/// gives whole, keys of one type on both sides, so equal keys hash alike.
pub fn eligible(lj: LaneJoin) bool {
    switch (lj.kind) {
        .inner, .left, .semi, .anti => {},
        else => return false,
    }
    if (lj.null_aware or lj.restore != null or lj.shared_matched != null) return false;
    for (lj.left_keys, lj.right_keys) |l, r| {
        const a = lj.left_schema.fields[l].ty;
        const b = lj.right_schema.fields[r].ty;
        if (a.kind != b.kind or a.scale != b.scale) return false;
    }
    return true;
}

/// A lane's files, one per partition, and each file's batches' morsels in order.
const Local = struct {
    arena: std.heap.ArenaAllocator,
    writers: []?spill.Writer,
    tags: []std.ArrayListUnmanaged(Tag),
    runs: []?spill.Run,
};

/// A parallel sink routing every row to one of `parts` files of its lane by the hash
/// of its `by` columns; `prep` runs first (a probe's key computations).
pub const Router = struct {
    gpa: std.mem.Allocator,
    space: Space,
    schema: *const types.Schema,
    by: []const usize,
    parts: usize,
    /// The partitions rows go to, `parts` or fewer (`drive`'s one partition).
    active: usize = 0,
    prep: []const analyze.Resolved = &.{},
    errctx: ?*op.ErrCtx = null,
    /// The profile, the join's stage and which of its inputs this side is: what the
    /// profile puts under the scan its rows are read back by is the chain that gave them
    /// (`below`) and the time they took to reach the files.
    prof: ?*profile.Profile = null,
    at: u64 = 0,
    side: usize = 0,
    below: ?profile.Id = null,
    ns: platform.Atomic(u64) = .init(0),
    locals: std.ArrayListUnmanaged(*Local) = .empty,
    mtx: std.Thread.Mutex = .{},

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };

    fn parallelSink(self: *Router) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(ptr: *anyopaque, _: *LaneMem) anyerror!*anyopaque {
        const self: *Router = @ptrCast(@alignCast(ptr));
        const l = try self.gpa.create(Local);
        l.* = .{ .arena = .init(self.gpa), .writers = &.{}, .tags = &.{}, .runs = &.{} };
        errdefer {
            l.arena.deinit();
            self.gpa.destroy(l);
        }
        const a = l.arena.allocator();
        l.writers = try a.alloc(?spill.Writer, self.parts);
        @memset(l.writers, null);
        l.tags = try a.alloc(std.ArrayListUnmanaged(Tag), self.parts);
        @memset(l.tags, .empty);
        l.runs = try a.alloc(?spill.Run, self.parts);
        @memset(l.runs, null);
        self.mtx.lock();
        defer self.mtx.unlock();
        try self.locals.append(self.gpa, l);
        return l;
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain_in: op.Op, _: *const usize) anyerror!void {
        const self: *Router = @ptrCast(@alignCast(ptr));
        const l: *Local = @ptrCast(@alignCast(local));
        var scratch = std.heap.ArenaAllocator.init(self.gpa);
        defer scratch.deinit();
        var keep = std.heap.ArenaAllocator.init(self.gpa);
        defer keep.deinit();
        const chain = try chainOps(keep.allocator(), self.errctx, self.prep, chain_in);
        const t0 = if (self.prof != null) std.time.Instant.now() catch null else null;
        while (try chain.next(scratch.allocator())) |b| {
            try self.route(l, scratch.allocator(), b, @intCast(i));
            _ = scratch.reset(.retain_capacity);
        }
        const p = self.prof orelse return;
        if (t0) |s| if (std.time.Instant.now()) |now| {
            _ = self.ns.fetchAdd(now.since(s), .monotonic);
        } else |_| {};
        const id = try p.absorbInput(chain, self.at, self.side);
        self.mtx.lock();
        defer self.mtx.unlock();
        self.below = id;
    }

    fn route(self: *Router, l: *Local, scratch: std.mem.Allocator, b: Batch, morsel: u32) !void {
        if (b.len == 0) return;
        const dest = try scratch.alloc(u32, b.len);
        const active = if (self.active > 0) self.active else self.parts;
        for (dest, 0..) |*d, r| d.* = @intCast(rowHash(b, self.by, r) % fine % active);
        const by = try spill_parts.orderBy(scratch, dest, self.parts);
        const cols = try scratch.alloc(column.Column, b.columns.len);
        for (0..self.parts) |p| {
            const idx = by.rowsOf(p);
            if (idx.len == 0) continue;
            for (cols, b.columns) |*out, col| out.* = try column.permute(scratch, col, idx);
            if (l.writers[p] == null) l.writers[p] = try spill.Writer.init(self.space, l.arena.allocator(), self.schema, "join-lanes");
            try l.writers[p].?.write(.{ .schema = self.schema, .columns = cols, .len = idx.len });
            const tags = &l.tags[p];
            if (tags.items.len > 0 and tags.items[tags.items.len - 1].morsel == morsel) {
                tags.items[tags.items.len - 1].batches += 1;
            } else try tags.append(self.gpa, .{ .morsel = morsel, .batches = 1 });
        }
    }

    fn combine(_: *anyopaque, local: *anyopaque) anyerror!void {
        const l: *Local = @ptrCast(@alignCast(local));
        for (l.writers, l.runs) |*w, *r| if (w.*) |*wr| {
            r.* = try wr.finish();
            w.* = null;
        };
    }

    fn finalize(_: *anyopaque) anyerror!void {}

    /// The bytes every lane's files hold.
    fn bytes(self: *const Router) u64 {
        var n: u64 = 0;
        for (self.locals.items) |l| for (l.runs) |r| if (r) |held| {
            n += held.bytes;
        };
        return n;
    }

    /// Partition `p`'s files from every lane; taken, for a caller's source that
    /// discards them, or else left for another read (a pipeline run again).
    fn take(self: *Router, a: std.mem.Allocator, p: usize, taken: bool) ![]MergeSource.Lane {
        var lanes = std.ArrayListUnmanaged(MergeSource.Lane).empty;
        for (self.locals.items) |l| if (l.runs[p]) |held| {
            try lanes.append(a, .{ .run = held, .tags = l.tags[p].items });
            if (taken) l.runs[p] = null;
        };
        return lanes.items;
    }

    pub fn deinit(self: *Router) void {
        for (self.locals.items) |l| {
            for (l.writers) |*w| if (w.*) |*wr| wr.abort();
            for (l.runs) |r| if (r) |held| spill.discard(held);
            for (l.tags) |*t| t.deinit(self.gpa);
            l.arena.deinit();
            self.gpa.destroy(l);
        }
        self.locals.deinit(self.gpa);
    }
};

/// The build side read on the lanes (`m`, through `recs` under the runtime filter
/// `slots`) and routed into `fine` partitions by the build keys; null, its files
/// gone, when they hold too much for `parts` probe partitions (`fits`).
pub fn routeBuild(env: *Env, p: Pipeline, lj: LaneJoin, lanes: usize, parts: usize) !?*SpillJoin {
    const r = try env.arena.create(Router);
    r.* = .{ .gpa = env.gpa, .space = env.space.?, .schema = lj.right_schema, .by = lj.right_keys, .parts = fine, .prof = env.profile, .at = lj.at, .side = 1 };
    errdefer r.deinit();
    var pp = p;
    pp.per_lane = false;
    _ = try @import("morsels.zig").drive(env.arena, pp, r.parallelSink(), lanes);
    const sj = try env.arena.create(SpillJoin);
    sj.* = .{ .gpa = env.gpa, .space = env.space.?, .op_memory = env.op_memory, .errctx = env.errctx, .build = r, .lj = lj };
    try env.sources.append(sj.closer());
    if (!fits(r.bytes(), parts, env.op_memory)) {
        sj.closer().close();
        return null;
    }
    return sj;
}

/// The partitions a spilled join's probe pipeline runs as morsels.
pub const Parts = struct {
    sj: *SpillJoin,
    probe: *Router,
    count: usize,
    /// The partitions holding rows: `count`, or one (`drive`).
    active: usize,
    /// What each partition's join may hold before it spills one level deeper: a
    /// `fanout`th of `--op-memory`, a share that does not follow `-j`, so neither do
    /// where a partition spills nor the order its rows come out in (a spilled join
    /// keeps no order, and a float sum over its rows follows it).
    spill_at: usize,

    /// Partition `i` as a source: its join, over its build and probe rows.
    pub fn open(self: *const Parts, i: usize, scratch: std.mem.Allocator) !?driver.Source {
        const lj = self.sj.lj;
        var build_lanes = std.ArrayListUnmanaged(MergeSource.Lane).empty;
        var f = i;
        while (f < fine and i < self.active) : (f += self.active) try build_lanes.appendSlice(scratch, try self.sj.build.take(scratch, f, false));
        const probe_lanes = try self.probe.take(scratch, i, true);
        const ps = try scratch.create(PartSource);
        ps.* = .{
            .build_src = .{ .schema = lj.right_schema, .lanes = build_lanes.items, .keep = true },
            .probe_src = .{ .schema = lj.left_schema, .lanes = probe_lanes },
            .schema = lj.out_schema,
            .prof = self.probe.prof,
            .state = .init(pagecache.process),
            .build_scan = undefined,
            .probe_scan = undefined,
            .join = undefined,
        };
        ps.build_scan = .{ .src = ps.build_src.source(), .stats = .{ .at = profile.parted_at } };
        ps.probe_scan = .{ .src = ps.probe_src.source(), .stats = .{ .at = profile.parted_at } };
        ps.join = .{
            .probe = .{ .scan = &ps.probe_scan },
            .build = .{ .scan = &ps.build_scan },
            .left_keys = lj.left_keys,
            .right_keys = lj.right_keys,
            .left_schema = lj.left_schema,
            .right_schema = lj.right_schema,
            .out_schema = lj.out_schema,
            .kind = lj.kind,
            .residual = lj.residual,
            .pair_schema = lj.pair_schema,
            .state = ps.state.allocator(),
            .err = self.sj.errctx,
            .space = self.sj.space,
            .spill_at = self.spill_at,
            .name = lj.name,
            .filter_off = true,
            .note = lj.note,
        };
        ps.join.stats.at = lj.at;
        return ps.source();
    }
};

/// A partition's join as a source; closing it folds it into the profile, drops what is
/// left of its files and frees what the join held, as a lane reading every morsel through one chain never
/// resets the arena the partition was opened from.
const PartSource = struct {
    state: std.heap.ArenaAllocator,
    build_src: MergeSource,
    probe_src: MergeSource,
    build_scan: op.Scan,
    probe_scan: op.Scan,
    join: op.Join,
    schema: *const types.Schema,
    prof: ?*profile.Profile,
    done: bool = false,

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

    fn source(self: *PartSource) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *PartSource = @ptrCast(@alignCast(ptr));
        return self.schema.*;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *PartSource = @ptrCast(@alignCast(ptr));
        if (self.done) return null;
        const o: op.Op = .{ .join = &self.join };
        if (try o.next(arena)) |b| return b;
        self.done = true;
        return null;
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *PartSource = @ptrCast(@alignCast(ptr));
        const o: op.Op = .{ .join = &self.join };
        if (self.prof) |p| _ = p.absorb(o) catch {};
        o.release();
        self.probe_src.source().close();
        self.build_src.source().close();
        self.state.deinit();
    }
};

/// What a partition's join holds against the bytes of its build rows on disk.
const index_factor = 3;

/// A partition's share of `--op-memory`.
fn shareOf(op_memory: usize) usize {
    return @max(op_memory / spill_parts.fanout, 1);
}

/// The levels a grace join holding `cap` bytes splits a build side of `bytes`
/// through, `fanout` ways a level, before each piece fits.
fn levels(bytes: u64, cap: u64) u32 {
    var n = bytes;
    var d: u32 = 0;
    while (n > cap) : (d += 1) n /= spill_parts.fanout;
    return d;
}

/// Whether a build side of `bytes` split into `parts` probe partitions (fewer than
/// `fine` taken as they are) gives partitions that spill no deeper under their share
/// than the serial plan's one join does under the whole budget: each level rewrites
/// every row, and deeper than that the lanes lose what they gain. It depends on the
/// data and `--op-memory`, never on `-j`.
pub fn fits(bytes: u64, parts: usize, op_memory: usize) bool {
    const split = @min(parts, fine);
    if (split == 0) return false;
    const held = bytes * index_factor;
    return levels(held / split, shareOf(op_memory)) <= levels(held, op_memory);
}

/// `p`, whose join `k` is spilled: the probe rows routed through the stages and
/// joins before it, then the rest of the pipeline run over its partitions.
pub fn drive(arena: std.mem.Allocator, p: Pipeline, k: usize, snk: ParallelSink, lanes: usize) !usize {
    const sj = p.joins[k].spill.?;
    const lj = sj.lj;
    const count = p.m.count();
    const active = @min(count, fine);
    const pr = try arena.create(Router);
    pr.* = .{ .gpa = sj.gpa, .space = sj.space, .schema = lj.left_schema, .by = lj.left_keys, .parts = count, .active = active, .prep = lj.probe_prep, .errctx = sj.errctx, .prof = sj.build.prof, .at = lj.at };
    defer pr.deinit();
    var pb = p;
    pb.joins = p.joins[0..k];
    pb.per_lane = false;
    pb.reads = null;
    pb.texts = null;
    pb.best = null;
    const used = try @import("morsels.zig").drive(arena, pb, pr.parallelSink(), lanes);

    const parts = try arena.create(Parts);
    parts.* = .{ .sj = sj, .probe = pr, .count = count, .active = active, .spill_at = shareOf(sj.op_memory) };
    const m = try arena.create(Morsels);
    m.* = .{ .parts = .{ .parts = parts, .schema = lj.out_schema } };
    var pc = p;
    pc.m = m;
    pc.recs = lj.suffix;
    pc.joins = p.joins[k + 1 ..];
    pc.slots = &.{};
    pc.read_at = profile.joinedAt(lj.at);
    const ran = try @import("morsels.zig").drive(arena, pc, snk, lanes);
    if (pr.prof) |prof| try noteSides(prof, sj, pr);
    return @max(used, ran);
}

/// The join of `sj` in the profile under the scans the lanes read its rows by, over the
/// chains that wrote its two sides, the build side's written once however often it is read.
fn noteSides(p: *profile.Profile, sj: *SpillJoin, probe: *Router) !void {
    const join = p.rootAt(.join, sj.lj.at) orelse return;
    for ([_]*Router{ probe, sj.build }) |side| {
        p.charge(join, side.side, side.ns.swap(0, .monotonic));
        if (side.below) |below| try p.graftInput(join, side.side, below);
    }
    try p.describe(profile.joinedAt(join.at), .scan, "the join's rows, a partition at a time");
    try p.graftJoined(join);
}

test "fits: partitions spill no deeper than the serial join would, whatever -j" {
    const mb: usize = 1 << 20;
    try std.testing.expect(fits(800 * mb, 50, 256 * mb));
    try std.testing.expect(fits(50 * mb, 13, 16 * mb));
    try std.testing.expect(!fits(12 * mb, 2, 16 * mb));
    try std.testing.expect(fits(2 * mb, 60, 4 * mb));
    try std.testing.expectEqual(fits(800 * mb, 64, 2048 * mb), fits(800 * mb, 5000, 2048 * mb));
    try std.testing.expect(!fits(1, 0, 2048 * mb));
}
