//! The joins a lane probes: each build side indexed once and shared, every lane
//! running its own probe over it.

const Env = @import("../env.zig").Env;
const Profile = @import("../../exec/profile.zig").Profile;
const aErr = @import("../env.zig").aErr;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const chainAt = @import("../plan.zig").chainAt;
const chainOps = @import("../plan.zig").chainOps;
const buildPipeline = @import("../plan.zig").buildPipeline;
const joinMaySpill = @import("../plan.zig").joinMaySpill;
const joinSpillAt = @import("../plan.zig").joinSpillAt;
const stampedBinding = @import("../plan.zig").stampedBinding;
const laneJoinCap = @import("../plan.zig").laneJoinCap;
const op = @import("../../exec/op.zig");
const planErr = @import("../env.zig").planErr;
const prepareJoinSide = @import("../plan.zig").prepareJoinSide;
const rightStagesFor = @import("../plan.zig").rightStagesFor;
const joinBindingStages = @import("../plan.zig").joinBindingStages;
const profile = @import("../../exec/profile.zig");
const schemaPtr = @import("../env.zig").schemaPtr;
const std = @import("std");
const platform = @import("../../base/platform.zig");
const pagecache = @import("../../exec/pagecache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const LaneMem = @import("../parallel.zig").LaneMem;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const drive = @import("morsels.zig").drive;
const parallel = @import("../parallel.zig");
const parquetSplit = @import("sources.zig").parquetSplit;
const csvSplitFile = @import("sources.zig").csvSplitFile;
const passingRows = @import("sources.zig").passingRows;
const csv = @import("../../format/csv.zig");
const pqdecode = @import("../../format/parquet/read.zig");
const estimate = @import("../plan/estimate.zig");
const joinorder = @import("../plan/joinorder.zig");
const keypush = @import("../plan/keypush.zig");
const projectedColumns = @import("../plan.zig").projectedColumns;
const RunOptions = @import("../env.zig").RunOptions;
const runtime_filters = @import("../plan/runtime_filters.zig");
const connect_mod = @import("../connect.zig");
const join_spill = @import("join_spill.zig");

const LaneJoinChain = struct { joins: []const LaneJoin, out_schema: types.Schema };

/// Null when one join's build side sends the pipeline back to the serial plan; the
/// reads of every join are closed too. The joins are planned in order, then indexed
/// last first, so a later join's runtime filter narrows an earlier join's build side
/// as it is read (`plan/runtime_filters.zig`): a stand-in of the lanes' chain, over
/// the real build sides, is wired as the serial plan is, and each stand-in join
/// takes its index once built. A join whose own build side an earlier, smaller one
/// narrows (`narrowLater`) comes after that one.
/// `turned` is the join before the span, turned around, whose index stands. `after` is
/// what follows the span (the aggregate and its tail): each join's build side then reads
/// only the columns it and what follows take.
/// `spill_parts`, when not 0, is the probe's morsel count: a build side past the
/// spill threshold may then be partitioned on the lanes (`join_spill.zig`).
pub fn resolveLaneJoins(env: *Env, join_span: []const ast.Stage, left_schema: types.Schema, after: []const ast.Stage, held: ?[]const Batch, turned: ?LaneJoin, spill_parts: usize) anyerror!?LaneJoinChain {
    const arena = env.arena;
    var plans = std.array_list.Managed(PlannedJoin).init(arena);
    var schema = left_schema;
    const src_base = env.sources.items.len;
    var i: usize = 0;
    while (i < join_span.len) {
        std.debug.assert(join_span[i].node == .join);
        var k = i + 1;
        while (k < join_span.len and join_span[k].node != .join) k += 1;
        const rest = try std.mem.concat(arena, ast.Stage, &.{ join_span[i + 1 ..], after });
        const pj = (try planLaneJoin(env, join_span[i], join_span[i + 1 .. k], schema, rest)) orelse
            return closeFrom(env, src_base);
        try plans.append(pj);
        schema = pj.after.out.*;
        i = k;
    }
    const stand = try standIn(env, plans.items, left_schema, turned);
    if (held) |rows| try heldSlots(env, plans.items, stand, rows, left_schema);
    const lanes = try arena.alloc(LaneJoin, plans.items.len);
    var spilled: usize = 0;
    for (try narrowLater(env, plans.items, stand)) |n| {
        const lp = (try indexLaneJoin(env, &plans.items[n], stand.joins[n].build.?, if (spilled == 0) spill_parts else 0)) orelse return closeFrom(env, src_base);
        if (lp.lane.spill != null) spilled += 1 else stand.joins[n].index = lp.lane.index;
        lanes[n] = lp.lane;
        if (repeats(stand.joins[n].build.?)) lanes[n].filter_off = true;
    }
    return .{ .joins = lanes, .out_schema = schema };
}

fn closeFrom(env: *Env, src_base: usize) ?LaneJoinChain {
    for (env.sources.items[src_base..]) |sc| sc.close();
    env.sources.shrinkRetainingCapacity(src_base);
    return null;
}

/// The lanes' chain as one serial tree over an empty head of `head` and the real
/// build sides (a build side the lanes read in parallel as its chain over an empty
/// read of its split), wired with its runtime filters; its joins, in order, which
/// hold no index yet, the head's read, and the join turned around under them all.
const StandIn = struct { joins: []*op.Join, head: *op.Scan, turned: ?*op.Join };

fn standIn(env: *Env, plans: []const PlannedJoin, head: types.Schema, turned: ?LaneJoin) !StandIn {
    const arena = env.arena;
    const hb = try arena.create(connect_mod.OneBatch);
    hb.* = .{ .b = null, .sch = if (turned) |t| t.left_schema.* else head };
    const hs = try arena.create(op.Scan);
    hs.* = .{ .src = hb.source() };
    var cur: op.Op = .{ .scan = hs };
    var under: ?*op.Join = null;
    if (turned) |t| {
        cur = try buildLaneJoinChain(arena, null, t, cur);
        under = topJoin(cur);
    }
    const joins = try arena.alloc(*op.Join, plans.len);
    for (plans, joins) |*p, *out| {
        const j = try arena.create(op.Join);
        j.* = .{
            .probe = try chainOps(arena, null, p.jr.left.recs, cur),
            .build = p.build,
            .left_keys = p.jr.plan.lks,
            .right_keys = p.jr.plan.rks,
            .left_schema = p.jr.left.out,
            .right_schema = p.jr.right.out,
            .out_schema = p.out,
            .kind = p.j.kind,
            .null_aware = p.j.null_aware,
            .state = arena,
            .name = p.name(),
            .filter_off = runtime_filters.disabled(p.hints),
        };
        cur = try chainOps(arena, null, p.after.recs, .{ .join = j });
        out.* = j;
    }
    try runtime_filters.wire(arena, &cur);
    return .{ .joins = joins, .head = hs, .turned = under };
}

/// The first join at or under `o`.
fn topJoin(o: op.Op) ?*op.Join {
    var cur = o;
    while (true) switch (cur) {
        .filter => |f| cur = f.child,
        .project => |pr| cur = pr.child,
        .join => |j| return j,
        else => return null,
    };
}

/// The order the joins are indexed in, each build side one before it narrows given a
/// filter by that one's index: a join keyed on what an earlier join is keyed on only
/// meets rows whose key that one's build side has, so its own build rows of any other
/// key can match none (TPC-H Q9's partsupp, read for the parts kept). Last first, but
/// for a join of more rows than one that narrows it, which follows that one. Not a
/// join that hands on its unmatched build rows, nor `NOT IN`, whose answer a null key
/// on its build side decides.
fn narrowLater(env: *Env, plans: []const PlannedJoin, stand: StandIn) ![]const usize {
    const arena = env.arena;
    var order = std.array_list.Managed(usize).init(arena);
    var n = plans.len;
    while (n > 0) {
        n -= 1;
        try indexAfter(env, plans, stand, n, &order);
    }
    for (order.items, 0..) |i, k| for (order.items[k + 1 ..]) |l|
        try runtime_filters.dropSlots(arena, &stand.joins[i].build.?, &stand.joins[l].index);
    return order.items;
}

/// Join `n` put in `order` after the smaller ones that narrow it, its filters by them
/// and by the turned join wired.
fn indexAfter(env: *Env, plans: []const PlannedJoin, stand: StandIn, n: usize, order: *std.array_list.Managed(usize)) !void {
    if (std.mem.indexOfScalar(usize, order.items, n) != null) return;
    const later = stand.joins[n];
    const takes = switch (later.kind) {
        .inner, .left, .semi, .anti => !later.null_aware,
        else => false,
    };
    if (takes) {
        if (stand.turned) |t| try narrowBy(env.arena, later, t, "the rows held before it");
        for (stand.joins[0..n], 0..) |earlier, i| {
            if (try sharedKeys(env.arena, later, earlier) == null) continue;
            if (std.mem.indexOfScalar(usize, order.items, i) == null) {
                const few = heldRows(env, plans[i]) orelse continue;
                if (few >= heldRows(env, plans[n]) orelse continue) continue;
                try indexAfter(env, plans, stand, i, order);
            }
            try narrowBy(env.arena, later, earlier, plans[i].name());
        }
    }
    try order.append(n);
}

/// Whether a filter of `narrowLater` dropped most of what `build` read: a filter of its
/// join over the probe rows would then drop, at a cost a row, those the join that
/// narrowed it drops as well.
fn repeats(build: op.Op) bool {
    for (splitSlots(build)) |sl| if (sl.trial) |t| {
        if (t.dropped.load(.monotonic) * 2 > t.checked.load(.monotonic)) return true;
    };
    return false;
}

/// The rows the build side of `p` reads, its filters aside, as far as a file or rows in
/// memory tell; a database is not asked.
fn heldRows(env: *Env, p: PlannedJoin) ?u64 {
    if (p.rstages.len == 0 or (p.rstages[0].node == .read and p.rstages[0].node.read.form != .path)) return null;
    return estimate.ofSide(env, p.rstages).rows;
}

/// `later`'s build side read under a filter by the index of `earlier`, which its probe
/// rows have been through, where they share keys.
fn narrowBy(arena: std.mem.Allocator, later: *op.Join, earlier: *op.Join, label: []const u8) !void {
    const keys = (try sharedKeys(arena, later, earlier)) orelse return;
    const at = (try buildScan(arena, &later.build.?)) orelse return;
    const cols = (try traceTo(arena, later.build.?, keys, .{ .scan = at.scan })) orelse return;
    const trial = try arena.create(op.FilterTrial);
    trial.* = .{};
    try runtime_filters.addIndexSlot(arena, at.rf, &earlier.index, cols, label, trial);
}

/// For each key of `earlier`, the build column `later` equates with it, of its type:
/// with the key itself or with the build column that one matched. Null when `earlier`
/// lets a row through unmatched, or `later` leaves one of its keys free.
fn sharedKeys(arena: std.mem.Allocator, later: *op.Join, earlier: *op.Join) !?[]const usize {
    if (earlier.filter_off or !keypush.dropsLeft(earlier.kind, earlier.null_aware)) return null;
    const nl = earlier.left_schema.fields.len;
    const out = try arena.alloc(usize, earlier.left_keys.len);
    const found = try arena.alloc(bool, out.len);
    @memset(found, false);
    for (later.left_keys, later.right_keys) |lk, rk| {
        const at = (try traceTo(arena, later.probe, &.{lk}, .{ .join = earlier })) orelse continue;
        const build = later.right_schema.fields[rk].ty;
        for (earlier.left_keys, earlier.right_keys, out, found) |a, b, *o, *f| {
            const key = earlier.left_schema.fields[a].ty;
            if ((at[0] != a and at[0] != nl + b) or key.kind != build.kind or key.scale != build.scale) continue;
            o.* = rk;
            f.* = true;
        }
    }
    return if (out.len > 0 and std.mem.allEqual(bool, found, true)) out else null;
}

/// Each semi or anti join (not `NOT IN`, whose answer a null key on its build side
/// decides) keyed on columns of a head held in memory, `rows`, reads its build side
/// under a filter by the keys those rows hold: a build row whose key no held row has
/// can match none, so it is dropped as it is read rather than indexed (TPC-H Q21's
/// EXISTS and NOT EXISTS over every lineitem row, probed by the few orders left).
fn heldSlots(env: *Env, plans: []const PlannedJoin, stand: StandIn, rows: []const Batch, head: types.Schema) !void {
    const arena = env.arena;
    for (plans, stand.joins) |*p, j| {
        if ((p.j.kind != .semi and p.j.kind != .anti) or p.j.null_aware or p.split == null) continue;
        const head_cols = (try traceTo(arena, j.probe, p.jr.plan.lks, .{ .scan = stand.head })) orelse continue;
        const at = (try buildScan(arena, &j.build.?)) orelse continue;
        const scan_cols = (try traceTo(arena, j.build.?, p.jr.plan.rks, .{ .scan = at.scan })) orelse continue;
        const sch = at.scan.src.schema();
        const kinds = try arena.alloc(types.TypeKind, scan_cols.len);
        for (kinds, scan_cols) |*k, c| k.* = sch.fields[c].ty.kind;
        var bytes: usize = 0;
        for (rows) |b| bytes += b.heapBytes();
        const hs = try arena.create(types.Schema);
        hs.* = head;
        const ix = try arena.create(?*op.JoinIndex);
        ix.* = try op.JoinIndex.fromBatchesMeeting(arena, rows, hs, head_cols, .{ .kinds = kinds, .held = true }, bytes, std.math.maxInt(usize), env.pipe.threads);
        try runtime_filters.addIndexSlot(arena, at.rf, ix, scan_cols, "the rows held before it", null);
    }
}

/// Where a trace ends: the columns a read hands up, or those a join does.
const Bottom = union(enum) { scan: *op.Scan, join: *op.Join };

/// `cols` of `top` as columns of `bottom`, followed down through filters, projections
/// that pass them through or name them as a plain field, runtime filters and the probe
/// side of a join they are all left columns of; null where they are computed or reach
/// another read. A field is the column its whole name resolves to there, as the
/// engine reads it: `s.id` is never the left side's `id`, nor `doc.id` a column `id`.
fn traceTo(arena: std.mem.Allocator, top: op.Op, cols_in: []const usize, bottom: Bottom) !?[]usize {
    var path = std.ArrayListUnmanaged(op.Op).empty;
    var cur = top;
    const base = while (true) {
        if (bottom == .join and cur == .join and cur.join == bottom.join) break cur.join.out_schema.*;
        try path.append(arena, cur);
        switch (cur) {
            .filter => |f| cur = f.child,
            .runtime_filter => |rf| cur = rf.child,
            .project => |pr| cur = pr.child,
            .join => |pj| cur = pj.probe,
            .scan => |sc| {
                if (bottom != .scan or sc != bottom.scan) return null;
                break sc.src.schema();
            },
            else => return null,
        }
    };
    const cols = try arena.dupe(usize, cols_in);
    for (path.items, 0..) |o, at| switch (o) {
        .project => |pr| for (cols) |*c| switch (pr.cols[c.*].source) {
            .passthrough => |i| c.* = i,
            .expr => |e| {
                if (e.* != .field) return null;
                c.* = below(path.items[at + 1 ..], base).resolve(e.field.parts) orelse return null;
            },
        },
        .join => |pj| for (cols) |c| if (c >= pj.left_schema.fields.len) return null,
        else => {},
    };
    return cols;
}

/// A Parquet source given the row-group tests of the keys of `joins`, all indexed, on
/// the terms of the serial plan (`keypush.ParquetKeys`): each join that drops the
/// probe rows matching nothing hands over its build side's values of every key that is
/// a column of the read, unchanged by the stages `recs` and the joins before it. A
/// join partitioned to disk holds no rows here, so it gives none.
pub fn narrowMorsels(env: *Env, m: *Morsels, recs: []const analyze.Resolved, joins: []const LaneJoin) !void {
    if (m.* != .parquet) return;
    const arena = env.arena;
    const src = m.schema();
    const none = try arena.create(connect_mod.OneBatch);
    none.* = .{ .b = null, .sch = src.* };
    const head = try arena.create(op.Scan);
    head.* = .{ .src = none.source() };
    var out = std.array_list.Managed(pqdecode.KeyBound).init(arena);
    var below_join = try chainOps(arena, null, recs, .{ .scan = head });
    for (joins) |lj| {
        const probe = try chainOps(arena, null, lj.probe_prep, below_join);
        below_join = try buildLaneJoinChain(arena, null, lj, below_join);
        if (lj.keys_off or lj.spill != null or !keypush.dropsLeft(lj.kind, lj.null_aware)) continue;
        const cols = try arena.alloc(?[]const u8, lj.left_keys.len);
        var any = false;
        for (cols, lj.left_keys) |*c, k| {
            const at = try traceTo(arena, probe, &.{k}, .{ .scan = head });
            c.* = if (at) |x| src.fields[x[0]].name else null;
            any = any or at != null;
        }
        if (!any) continue;
        const keys = try op.collectKeys(arena, &.{lj.index.build_batch}, lj.right_keys, op.default_push_cap, false);
        try out.appendSlice(try keypush.keyBounds(arena, cols, keys));
    }
    m.parquet.keys = out.items;
}

/// The schema `path`'s first operator hands up: a projection's or join's output, or
/// what is below a filter, `base` under them all.
fn below(path: []const op.Op, base: types.Schema) types.Schema {
    for (path) |o| switch (o) {
        .project => |pr| return pr.out_schema.*,
        .join => |pj| return pj.left_schema.*,
        else => {},
    };
    return base;
}

/// The read at the bottom of a build side's stand-in chain and the runtime filter
/// above it, made there when there is none.
fn buildScan(arena: std.mem.Allocator, build: *op.Op) !?struct { scan: *op.Scan, rf: *op.RuntimeFilter } {
    var cur = build;
    while (true) switch (cur.*) {
        .filter => |f| cur = &f.child,
        .project => |pr| cur = &pr.child,
        .runtime_filter => |rf| {
            if (rf.child != .scan) return null;
            return .{ .scan = rf.child.scan, .rf = rf };
        },
        .scan => |s| {
            const rf = try arena.create(op.RuntimeFilter);
            rf.* = .{ .child = cur.*, .back = arena };
            rf.stats.at = s.stats.at;
            cur.* = .{ .runtime_filter = rf };
            return .{ .scan = s, .rf = rf };
        },
        else => return null,
    };
}

/// The runtime filter wired above the read at the bottom of a split build side's
/// stand-in chain, whose slots each lane of the parallel read takes.
fn splitSlots(build: op.Op) []const op.RuntimeFilter.Slot {
    var cur = build;
    while (true) switch (cur) {
        .runtime_filter => |rf| return if (rf.child == .scan) rf.slots.items else &.{},
        .filter => |f| cur = f.child,
        .project => |p| cur = p.child,
        .explode => |e| cur = e.child,
        else => return &.{},
    };
}

pub const LaneJoin = struct {
    index: *op.JoinIndex,
    left_keys: []const usize,
    right_keys: []const usize,
    /// What each lane's probe rows go through before the join (computing keys whose
    /// side the plan placed).
    probe_prep: []const analyze.Resolved = &.{},
    /// The probe side's key columns by name, for tracing them to its read.
    left_key_names: []const ast.QualName = &.{},
    residual: ?*const ast.Expr = null,
    pair_schema: ?*const types.Schema = null,
    left_schema: *const types.Schema,
    right_schema: *const types.Schema,
    out_schema: *const types.Schema,
    kind: ast.JoinKind,
    null_aware: bool,
    suffix: []const analyze.Resolved,
    shared_matched: ?[]platform.Atomic(u64) = null,
    /// The join stage, for the profile; 0 takes the pipeline's one join.
    at: u64 = 0,
    /// The profile's node for the chain that built `index`, which the lanes' joins
    /// show as their build side.
    build_root: ?profile.Id = null,
    /// A flipped join's projection back to the written columns (`flipFirstJoin`),
    /// applied before `suffix`, which is resolved against `restore_schema`.
    restore: ?[]const op.Project.Col = null,
    restore_schema: ?*const types.Schema = null,
    /// As `op.Join`'s: what a runtime filter for it is named by, and whether it may own one.
    name: []const u8 = "",
    filter_off: bool = false,
    /// `WITH (key_pushdown = false)`: its keys narrow no read.
    keys_off: bool = false,
    /// `joinorder.choose`'s note on a flipped join, shown under it as the serial
    /// plan's is.
    note: []const u8 = "",
    /// A build side past `--op-memory`, partitioned to disk: the pipeline runs over
    /// its partitions (`join_spill.zig`) and `index` holds no rows.
    spill: ?*join_spill.SpillJoin = null,
};

const LaneJoinPlan = struct { lane: LaneJoin, out_schema: types.Schema };

/// A lane join planned, its build side not yet read: `build` is the chain the index
/// drains (for a split build side, its stand-in over an empty read of the split).
const PlannedJoin = struct {
    j: ast.Join,
    /// Its stage, as the profile names it.
    at: u64,
    hints: []const ast.Hint,
    rstages: []const ast.Stage,
    split: ?Morsels,
    split_recs: []const analyze.Resolved = &.{},
    build: op.Op,
    jr: analyze.JoinResolved,
    out: *const types.Schema,
    left_kinds: []const types.TypeKind,
    after: analyze.Chain,
    src_base: usize,

    fn name(self: *const PlannedJoin) []const u8 {
        return if (self.j.alias.len > 0) self.j.alias else self.j.binding;
    }
};

/// The build side's Parquet split when it is a local Parquet read followed only by
/// filters and projections, so the lanes read it as they read a probe side; else null
/// and the build side reads serially.
fn buildSplit(env: *Env, rstages: []const ast.Stage) !?Morsels {
    if (env.pipe.threads < 2 or rstages.len == 0 or rstages[0].node != .read or rstages[0].hints.len > 0) return null;
    for (rstages[1..]) |st| if (!analyze.isMap(st.node, false)) return null;
    const w = ast.Write{ .connector = "", .form = null, .target = "", .mode = .append };
    return parquetSplit(env, rstages[0].node.read, rstages[0].hints, rstages[1..], w, .{ .threads = env.pipe.threads });
}

/// One item of a parallel build read: the rows it kept, copied out of the read's
/// per-batch scratch into the item's own arena until the index has copied them.
const BuildPart = struct {
    arena: std.heap.ArenaAllocator,
    batches: std.ArrayListUnmanaged(Batch) = .empty,
};

/// A join's build side as a parallel sink: each morsel's kept rows filed under its
/// index, so the index sees them in file order (the order a serial read gives),
/// against one byte cap over every morsel.
const BuildSink = struct {
    parts: []BuildPart,
    bytes: std.atomic.Value(usize) = .init(0),
    cap: usize,
    prof: ?*Profile = null,
    root: ?profile.Id = null,
    root_mtx: std.Thread.Mutex = .{},

    fn parallelSink(self: *BuildSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initLocal(_: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        return mem;
    }

    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *BuildSink = @ptrCast(@alignCast(ptr));
        const mem: *LaneMem = @ptrCast(@alignCast(local));
        const part = &self.parts[i];
        const a = part.arena.allocator();
        while (true) {
            _ = mem.batch.reset(.retain_capacity);
            const b = (try chain.next(mem.batch.allocator())) orelse break;
            if (b.len == 0) continue;
            const kept = try b.deepCopy(a);
            try part.batches.append(a, kept);
            if (self.bytes.fetchAdd(kept.heapBytes(), .monotonic) + kept.heapBytes() > self.cap) return error.JoinBuildTooLarge;
        }
        if (self.prof) |p| {
            const id = try p.absorb(chain);
            self.root_mtx.lock();
            defer self.root_mtx.unlock();
            self.root = id;
        }
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(_: *anyopaque) anyerror!void {}

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };
};

/// The build side read by the lanes, its items' rows concatenated in file order (the
/// order a serial read gives) and indexed.
/// `seen`, on failure, takes the build side's bytes: all of them when every item was
/// read, else what was read scaled by the items begun.
fn indexInParallel(env: *Env, split: *Morsels, read_at: u64, recs: []const analyze.Resolved, slots: []const op.RuntimeFilter.Slot, right_schema: *const types.Schema, right_keys: []const usize, asks: op.JoinIndex.Asks, cap: usize, root: *?profile.Id, seen: *u64) !*op.JoinIndex {
    const arena = env.arena;
    const nitems = split.count();
    const parts = try arena.alloc(BuildPart, nitems);
    for (parts) |*p| p.* = .{ .arena = .init(env.gpa) };
    defer for (parts) |*p| p.arena.deinit();
    var note = std.array_list.Managed(u8).init(arena);
    for (slots, 0..) |sl, i| {
        try note.appendSlice(if (i > 0) ", " else if (slots.len == 1) "for the join with " else "for the joins with ");
        try note.appendSlice(sl.label);
    }
    var g = BuildSink{ .parts = parts, .cap = cap, .prof = env.profile };
    const pl: Pipeline = .{ .m = split, .recs = recs, .errctx = env.errctx, .rows_read = env.rows_read, .read_at = read_at, .slots = slots, .slots_note = note.items };
    _ = drive(arena, pl, g.parallelSink(), env.pipe.threads) catch |e| {
        var begun: u64 = 0;
        for (parts) |*p| begun += @intFromBool(p.batches.items.len > 0);
        seen.* = g.bytes.load(.monotonic) * nitems / @max(begun, 1);
        return e;
    };
    seen.* = g.bytes.load(.monotonic);
    if (env.profile) |p| if (split.* == .sql) try p.sentOnLanes(read_at, try split.sql.split.sentNote(arena));
    root.* = g.root;
    var chunks = std.array_list.Managed(Batch).init(arena);
    for (parts) |*p| try chunks.appendSlice(p.batches.items);
    return op.JoinIndex.fromBatchesMeeting(arena, chunks.items, right_schema, right_keys, asks, g.bytes.load(.monotonic), cap, env.pipe.threads);
}

/// Hoist the join out of the fan-out: materialize the build side into a shared index
/// (the pulls are scratch) and resolve the suffix once. Returns the lane recipe and the
/// sink's output schema, or null when the build side is past the spill threshold of
/// a join that could spill serially, or when its keys all turned out to be filters
/// (a nested-loop join): its reads are closed and the caller falls back to the
/// serial plan, which reads that side again.
pub fn resolveLaneJoin(env: *Env, join: ast.Stage, suffix: []const ast.Stage, left_schema: types.Schema, spill_parts: usize) anyerror!?LaneJoinPlan {
    var pj = (try planLaneJoin(env, join, suffix, left_schema, suffix)) orelse return null;
    return indexLaneJoin(env, &pj, pj.build, spill_parts);
}

/// The join resolved over its planned build side, nothing read yet; null, its reads
/// closed, for a join whose keys all turned out to be filters. `after`, when known,
/// is every stage after the join: the build side is narrowed to what they take.
fn planLaneJoin(env: *Env, join: ast.Stage, suffix: []const ast.Stage, left_schema: types.Schema, after: ?[]const ast.Stage) anyerror!?PlannedJoin {
    const j = join.node.join;
    const arena = env.arena;
    const src_base = env.sources.items.len;
    const rstages = if (after) |rest| try rightStagesFor(env, j, rest) else blk: {
        const bstages = (try joinBindingStages(env, j)) orelse
            return planErr(env.diag, try msgfmt.allocPrint(arena, "unknown binding `{s}` in join", .{j.binding}));
        break :blk try prepareJoinSide(env, try j.rightStages(arena, bstages));
    };
    const split = try buildSplit(env, rstages);
    const build: struct { op: op.Op = undefined, schema: types.Schema, pre: []const analyze.Resolved = &.{} } = if (split) |sp| blk: {
        const pre = try chainAt(env, sp.schema().*, rstages[1..]);
        break :blk .{ .schema = pre.out.*, .pre = pre.recs };
    } else blk: {
        const pr = try buildPipeline(env, rstages);
        break :blk .{ .op = pr.op, .schema = pr.schema };
    };

    var ad = analyze.Diag{};
    const jr = analyze.resolveJoin(arena, left_schema, build.schema, j, env.params_expr, &ad) catch |e| return aErr(env, &ad, e);
    if (jr.keys.join.keyless()) {
        for (env.sources.items[src_base..]) |sc| sc.close();
        env.sources.shrinkRetainingCapacity(src_base);
        return null;
    }
    const out = try schemaPtr(arena, jr.plan.schema);
    const left_kinds = try arena.alloc(types.TypeKind, jr.plan.lks.len);
    for (left_kinds, jr.plan.lks) |*x, k| x.* = jr.left.out.fields[k].ty.kind;
    var pj = PlannedJoin{
        .j = j,
        .at = profile.keyOf(join.pos),
        .hints = join.hints,
        .rstages = rstages,
        .split = split,
        .build = undefined,
        .jr = jr,
        .out = out,
        .left_kinds = left_kinds,
        .after = try chainAt(env, out.*, suffix),
        .src_base = src_base,
    };
    if (split) |sp| {
        pj.split_recs = try std.mem.concat(arena, analyze.Resolved, &.{ build.pre, jr.right.recs });
        const none = try arena.create(connect_mod.OneBatch);
        none.* = .{ .b = null, .sch = sp.schema().* };
        const scan = try arena.create(op.Scan);
        scan.* = .{ .src = none.source() };
        pj.build = try chainOps(arena, env.errctx, pj.split_recs, .{ .scan = scan });
    } else pj.build = try chainOps(arena, env.errctx, jr.right.recs, build.op);
    return pj;
}

/// The planned join's index, `build` drained (for a split build side, read on the
/// lanes, each under the runtime filter wired into its stand-in), and its lane
/// recipe; null as `resolveLaneJoin` says. The index holds the rows from here on, so
/// what `build` keeps (an aggregate's groups, a sort's spill) is released.
fn indexLaneJoin(env: *Env, pj: *PlannedJoin, build: op.Op, spill_parts: usize) anyerror!?LaneJoinPlan {
    const arena = env.arena;
    defer if (pj.split == null) build.release();
    const j = pj.j;
    const jr = pj.jr;
    const cap = try laneJoinCap(env, j, pj.hints);
    var build_root: ?profile.Id = null;
    var seen: u64 = 0;
    const asks = op.JoinIndex.Asks.of(pj.left_kinds, j.kind, jr.residual != null);
    const mark: Profile.Mark = if (env.profile) |p| p.mark() else .{};
    const read0 = env.rows_read.load(.monotonic);
    const built = if (pj.split) |*sp|
        indexInParallel(env, sp, profile.keyOf(pj.rstages[0].pos), pj.split_recs, splitSlots(build), jr.right.out, jr.plan.rks, asks, cap, &build_root, &seen)
    else
        op.JoinIndex.createMeeting(arena, build, jr.right.out, jr.plan.rks, asks, cap, env.pipe.threads);
    const index = built catch |e| {
        if (e == error.JoinBuildTooLarge and j.null_aware) op.notInTooLarge(env.errctx, cap);
        if (e != error.JoinBuildTooLarge or !joinMaySpill(env, j)) {
            if (e == error.JoinBuildTooLarge) env.errctx.set("{s}", .{op.failLabel(e)});
            return e;
        }
        if (env.profile) |p| try p.giveUp(mark, profile.given_up);
        env.rows_read.uncount(env.rows_read.load(.monotonic) - read0);
        if (spill_parts > 0 and pj.split != null) if (try spillLaneJoin(env, pj, build, spill_parts, seen)) |sp| return sp;
        for (env.sources.items[pj.src_base..]) |sc| sc.close();
        env.sources.shrinkRetainingCapacity(pj.src_base);
        env.log.log(.info, "join build side `{s}` is past {d} bytes; the join runs serially, where it can spill to disk", .{ j.binding, try joinSpillAt(env, pj.hints) });
        return null;
    };
    if (env.profile) |p| if (pj.split == null) {
        build_root = try p.absorb(build);
    };
    const shared_matched: ?[]platform.Atomic(u64) = if (j.kind == .right or j.kind == .full) blk: {
        const words = try arena.alloc(platform.Atomic(u64), (index.rows() + 63) / 64);
        @memset(words, platform.Atomic(u64).init(0));
        break :blk words;
    } else null;

    return .{ .lane = try laneOf(env, pj, index, shared_matched, build_root), .out_schema = pj.after.out.* };
}

/// The lane recipe of planned join `pj` over `index`.
fn laneOf(env: *Env, pj: *const PlannedJoin, index: *op.JoinIndex, shared_matched: ?[]platform.Atomic(u64), build_root: ?profile.Id) !LaneJoin {
    const jr = pj.jr;
    return .{
        .index = index,
        .left_keys = jr.plan.lks,
        .right_keys = jr.plan.rks,
        .probe_prep = jr.left.recs,
        .left_key_names = jr.keys.join.left_keys,
        .residual = if (jr.residual) |r| r.pred else null,
        .pair_schema = if (jr.residual) |r| try schemaPtr(env.arena, r.schema) else null,
        .left_schema = jr.left.out,
        .right_schema = jr.right.out,
        .out_schema = pj.out,
        .kind = pj.j.kind,
        .null_aware = pj.j.null_aware,
        .suffix = pj.after.recs,
        .shared_matched = shared_matched,
        .build_root = build_root,
        .at = pj.at,
        .name = pj.name(),
        .filter_off = runtime_filters.disabled(pj.hints),
        .keys_off = keypush.disabled(pj.hints),
    };
}

/// A join whose build side, read on the lanes, passed the spill threshold, run on
/// the lanes partitioned to disk (`join_spill.zig`) where its kind and keys allow
/// and its partitions, judged by the `seen` bytes of the first read, fit their
/// share; null keeps the serial plan's spilling join.
fn spillLaneJoin(env: *Env, pj: *PlannedJoin, build: op.Op, parts: usize, seen: u64) !?LaneJoinPlan {
    const jr = pj.jr;
    if (!join_spill.fits(seen, parts, env.op_memory)) return null;
    const empty = try op.JoinIndex.fromBatchesMeeting(env.arena, &.{}, jr.right.out, jr.plan.rks, .{ .kinds = pj.left_kinds }, 0, std.math.maxInt(usize), 1);
    var lane = try laneOf(env, pj, empty, null, null);
    if (!join_spill.eligible(lane)) return null;
    lane.filter_off = true;
    const pl: Pipeline = .{ .m = &pj.split.?, .recs = pj.split_recs, .errctx = env.errctx, .rows_read = env.rows_read, .read_at = profile.keyOf(pj.rstages[0].pos), .slots = splitSlots(build) };
    lane.spill = (try join_spill.routeBuild(env, pl, lane, env.pipe.threads, parts)) orelse return null;
    if (env.profile) |p| if (pj.split.? == .sql) try p.sentOnLanes(pl.read_at, try pj.split.?.sql.split.sentNote(env.arena));
    env.log.log(.info, "join build side `{s}` is past {d} bytes; both sides are partitioned to disk by key and the partitions joined on the lanes", .{ pj.j.binding, try joinSpillAt(env, pj.hints) });
    return .{ .lane = lane, .out_schema = pj.after.out.* };
}

pub fn buildLaneJoinChain(ta: std.mem.Allocator, errctx: ?*op.ErrCtx, lj: LaneJoin, probe: op.Op) !op.Op {
    const j = try ta.create(op.Join);
    j.* = .{
        .probe = try chainOps(ta, errctx, lj.probe_prep, probe),
        .build = null,
        .index = lj.index,
        .left_keys = lj.left_keys,
        .right_keys = lj.right_keys,
        .left_schema = lj.left_schema,
        .right_schema = lj.right_schema,
        .out_schema = lj.out_schema,
        .kind = lj.kind,
        .null_aware = lj.null_aware,
        .residual = lj.residual,
        .pair_schema = lj.pair_schema,
        .shared_matched = lj.shared_matched,
        .state = ta,
        .name = lj.name,
        .filter_off = lj.filter_off,
        .note = lj.note,
    };
    j.stats.at = lj.at;
    return chainOps(ta, errctx, lj.suffix, try restored(ta, errctx, lj, .{ .join = j }));
}

/// `o`, a lane join's output, under its `restore` projection when it was flipped.
fn restored(ta: std.mem.Allocator, errctx: ?*op.ErrCtx, lj: LaneJoin, o: op.Op) !op.Op {
    const cols = lj.restore orelse return o;
    const p = try ta.create(op.Project);
    p.* = .{ .child = o, .cols = cols, .out_schema = lj.restore_schema.?, .err = errctx };
    return .{ .project = p };
}

/// A right/full lane join's unmatched build rows, left side null, in build order
/// and through the join's suffix: a join over an empty probe whose match flags are
/// read from `shared_matched`, the one bitset (made by `resolveLaneJoin`) every
/// lane's probe marks. Null for every other kind. Call it once, after every lane
/// has finished probing.
pub fn buildLaneJoinDrain(ta: std.mem.Allocator, errctx: ?*op.ErrCtx, lj: LaneJoin) !?op.Op {
    const words = lj.shared_matched orelse return null;
    const matched = try ta.alloc(bool, lj.index.rows());
    for (matched, 0..) |*m, r| m.* = words[r >> 6].load(.monotonic) & (@as(u64, 1) << @intCast(r & 63)) != 0;
    const none = try ta.create(op.Union);
    none.* = .{ .children = &.{} };
    const j = try ta.create(op.Join);
    j.* = .{
        .probe = .{ .union_ = none },
        .build = null,
        .index = lj.index,
        .left_keys = lj.left_keys,
        .right_keys = lj.right_keys,
        .left_schema = lj.left_schema,
        .right_schema = lj.right_schema,
        .out_schema = lj.out_schema,
        .kind = lj.kind,
        .null_aware = lj.null_aware,
        .residual = lj.residual,
        .pair_schema = lj.pair_schema,
        .matched = matched,
        .probe_done = true,
        .state = ta,
    };
    j.stats.at = lj.at;
    return try chainOps(ta, errctx, lj.suffix, try restored(ta, errctx, lj, .{ .join = j }));
}

/// The unmatched build rows of the first of `joins`, through the joins after it:
/// what a lane chain adds once every lane is done. Null when the first join keeps
/// none (only a right or full one does).
pub fn drainChain(ta: std.mem.Allocator, errctx: ?*op.ErrCtx, joins: []const LaneJoin) !?op.Op {
    if (joins.len == 0) return null;
    var chain = (try buildLaneJoinDrain(ta, errctx, joins[0])) orelse return null;
    for (joins[1..]) |lj| chain = try buildLaneJoinChain(ta, errctx, lj, chain);
    return chain;
}

/// A first lane join run the other way round: its left side, the pipeline's head
/// read and prefix, indexed, and its right side read on the lanes (`m`, then `pre`)
/// as the probe; `out_schema` is after the join's suffix.
pub const Flip = struct {
    m: Morsels,
    mapped: ?*csv.MappedCsv = null,
    pre: []const analyze.Resolved,
    lane: LaneJoin,
    out_schema: types.Schema,
    note: []const u8,
    read_at: u64,
};

/// Shows in `prof` the chains that built the indexes of `joins` as their build sides.
pub fn graftBuilds(prof: *profile.Profile, joins: []const LaneJoin) !void {
    for (joins) |lj| if (lj.build_root) |b| try prof.graftBuild(lj.at, b);
}

/// Which rows a breaker over joins may take in another order: `any`, or `ties` when it
/// ranks them but for those alike, which come in the same order at every `-j`.
pub const Order = enum { any, ties };

/// A first join as the lanes take it: as written, turned around, or left to the serial
/// plan, which alone runs it the way it would have.
pub const Turn = union(enum) { written, serial, flip: Flip };

/// What a pipeline over joins reads and probes ahead of its breaker: the rows of `m`
/// through `recs` and `joins`, `flipped` when the first join turned around and `m` is
/// its right side, read at `read_at`. `mapped` is the caller's to close.
pub const Feed = struct {
    m: Morsels,
    mapped: ?*csv.MappedCsv = null,
    recs: []const analyze.Resolved,
    joins: []const LaneJoin = &.{},
    out_schema: types.Schema,
    flipped: bool = false,
    read_at: u64 = 0,
};

/// The morsels `m_in` through `prefix` and the joins of `span` for the breaker heading
/// `after`; null sends the pipeline to the serial plan, a join's build side being past
/// what a lane may hold. Without `m_in` the head is held in memory
/// (`run/output.zig` `flipLaterJoin`) and the first join must turn around, the lanes
/// reading its right side; null when it does not. Where ties keep their order the first
/// join is turned by the rule the serial plan has, and no build side is spilled.
pub fn feed(env: *Env, m_in: ?*const Morsels, head: ?ast.Stage, prefix: []const ast.Stage, span: []const ast.Stage, after: []const ast.Stage, order: Order, w: ast.Write, opts: RunOptions) anyerror!?Feed {
    const arena = env.arena;
    var flip: ?Flip = null;
    var rest = span;
    if (head) |h| if (span.len > 0) {
        var k: usize = 1;
        while (k < span.len and span[k].node != .join) k += 1;
        const left = try std.mem.concat(arena, ast.Stage, &.{ &.{try narrowHead(env, h, try std.mem.concat(arena, ast.Stage, &.{ prefix, span, after }))}, prefix });
        switch (try flipFirstJoin(env, left, span[0], span[1..k], try std.mem.concat(arena, ast.Stage, &.{ span[1..], after }), order, w, opts)) {
            .written => {},
            .serial => return null,
            .flip => |f| {
                flip = f;
                rest = span[k..];
            },
        }
    };
    var done = false;
    defer if (!done) if (flip) |f| if (f.mapped) |mc| mc.close();
    var out: Feed = if (flip) |f| .{
        .m = f.m,
        .mapped = f.mapped,
        .recs = f.pre,
        .joins = try arena.dupe(LaneJoin, &.{f.lane}),
        .out_schema = f.out_schema,
        .flipped = true,
        .read_at = f.read_at,
    } else blk: {
        const m = m_in orelse return null;
        const pre = try chainAt(env, m.schema().*, prefix);
        break :blk .{ .m = m.*, .recs = pre.recs, .out_schema = pre.out.* };
    };
    if (flip) |f| env.log.log(.info, "join with `{s}`: the left side is held in memory and the right side read on the lanes, {s}", .{ span[0].node.join.alias, f.note["build: left ".len..] });
    if (rest.len > 0) {
        const held: ?[]const Batch = if (flip == null and out.m == .mem and out.recs.len == 0) out.m.mem.batches else null;
        const chain = (try resolveLaneJoins(env, rest, out.out_schema, after, held, if (flip) |f| f.lane else null, if (order == .any) out.m.coarser().count() else 0)) orelse return null;
        out.joins = try std.mem.concat(arena, LaneJoin, &.{ out.joins, chain.joins });
        out.out_schema = chain.out_schema;
    }
    if (out.joins.len > 0) try narrowMorsels(env, &out.m, out.recs, out.joins);
    done = true;
    return out;
}

/// The first join of a lane pipeline flipped when `joinorder.choose` holds its left
/// side (`left`, the head read and the stages before the join) under the lane cap,
/// the right side's pass rate sampled (`Sample`), and its right side is a local
/// Parquet or CSV read followed only by map stages, which the lanes read as they
/// read a head. The join is resolved as written; the flipped one indexes the
/// left rows on the written left keys and probes with the right rows, its kind
/// mirrored, under a projection that gives back the written columns, so the suffix
/// and everything after see the written join. A left join turned right leaves its
/// unmatched left rows in the shared match bitset, for `buildLaneJoinDrain` once
/// every lane is done. A join not turned runs as written, or, where ties keep their
/// `order` and the serial plan turns it, is left to that plan; nothing it opened stays
/// open. `rest` is every stage after the join, so the right side reads only what it
/// takes.
pub fn flipFirstJoin(env: *Env, left: []const ast.Stage, js: ast.Stage, suffix: []const ast.Stage, rest: []const ast.Stage, order: Order, w: ast.Write, opts: RunOptions) anyerror!Turn {
    const arena = env.arena;
    if (!joinorder.flippable(js)) return .written;
    const j = js.node.join;
    if ((try stampedBinding(env, j.binding)) == null) return .written;
    const rstages = try rightStagesFor(env, j, rest);
    const reads = rstages.len > 0 and rstages[0].node == .read and rstages[0].hints.len == 0 and for (rstages[1..]) |st| {
        if (!analyze.isMap(st.node, false)) break false;
    } else true;
    if (!reads and order == .any) return .written;
    const cap = if (order == .any) try laneJoinCap(env, j, js.hints) else try joinSpillAt(env, js.hints);
    var sample = Sample{ .env = env, .rstages = rstages, .w = w, .opts = opts };
    const choice = (try joinorder.choose(env, left, js, rstages, rest, cap, if (order == .any) sample.sampler() else null)) orelse return .written;
    if (!choice.held_left) return .written;
    const not: Turn = if (order == .any) .written else .serial;
    if (!reads or (order == .ties and j.kind != .inner)) return not;

    const src_base = env.sources.items.len;
    var done = false;
    defer if (!done) {
        for (env.sources.items[src_base..]) |sc| sc.close();
        env.sources.shrinkRetainingCapacity(src_base);
    };
    var mapped: ?*csv.MappedCsv = null;
    defer if (!done) if (mapped) |mc| mc.close();
    const rd = rstages[0].node.read;
    const m: Morsels = if (try parquetSplit(env, rd, rstages[0].hints, rstages[1..], w, opts)) |pm| pm else blk: {
        mapped = (try csvSplitFile(env, rd, rstages[0].hints, w)) orelse return not;
        break :blk Morsels.ofCsv(mapped.?, &mapped.?.schema, opts.morsel_bytes);
    };
    if (m.count() < 2) return not;
    const pre = try chainAt(env, m.schema().*, rstages[1..]);

    var split = try buildSplit(env, left);
    const on_lanes = if (split) |sp| try chainAt(env, sp.schema().*, left[1..]) else null;
    const lp = if (on_lanes == null) try buildPipeline(env, left) else null;
    var ad = analyze.Diag{};
    const jr = analyze.resolveJoin(arena, if (on_lanes) |c| c.out.* else lp.?.schema, pre.out.*, j, env.params_expr, &ad) catch |e| return aErr(env, &ad, e);
    if (jr.keys.join.keyless() or jr.residual != null) return not;
    const nl = jr.left.out.fields.len;
    const nr = jr.right.out.fields.len;
    const written = try schemaPtr(arena, jr.plan.schema);
    if (written.fields.len != nl + nr) return not;

    const probe_kinds = try arena.alloc(types.TypeKind, jr.plan.rks.len);
    for (probe_kinds, jr.plan.rks) |*x, k| x.* = jr.right.out.fields[k].ty.kind;
    const asks = op.JoinIndex.Asks{ .kinds = probe_kinds };
    var build_root: ?profile.Id = null;
    const mark: Profile.Mark = if (env.profile) |p| p.mark() else .{};
    const read0 = env.rows_read.load(.monotonic);
    const built = if (split) |*sp| blk: {
        const recs = try std.mem.concat(arena, analyze.Resolved, &.{ on_lanes.?.recs, jr.left.recs });
        var seen: u64 = 0;
        break :blk indexInParallel(env, sp, profile.keyOf(left[0].pos), recs, &.{}, jr.left.out, jr.plan.lks, asks, cap, &build_root, &seen);
    } else blk: {
        const chain = try chainOps(arena, env.errctx, jr.left.recs, lp.?.op);
        defer chain.release();
        const ix = op.JoinIndex.createMeeting(arena, chain, jr.left.out, jr.plan.lks, asks, cap, env.pipe.threads);
        if (env.profile) |p| if (left[0].node == .read) {
            build_root = try p.absorb(chain);
        };
        break :blk ix;
    };
    const index = built catch |e| {
        if (e != error.JoinBuildTooLarge) return e;
        if (env.profile) |p| try p.giveUp(mark, profile.given_up);
        env.rows_read.uncount(env.rows_read.load(.monotonic) - read0);
        return not;
    };

    const fields = try arena.alloc(types.Schema.Field, nr + nl);
    @memcpy(fields[0..nr], jr.right.out.fields);
    @memcpy(fields[nr..], jr.left.out.fields);
    const cols = try arena.alloc(op.Project.Col, nl + nr);
    for (cols, 0..) |*c, i| c.* = .{
        .source = .{ .passthrough = if (i < nl) nr + i else i - nl },
        .ty = written.fields[i].ty,
    };
    const kind = mirror(j.kind);
    const shared_matched: ?[]platform.Atomic(u64) = if (kind == .right or kind == .full) blk: {
        const words = try arena.alloc(platform.Atomic(u64), (index.rows() + 63) / 64);
        @memset(words, platform.Atomic(u64).init(0));
        break :blk words;
    } else null;
    const after = try chainAt(env, written.*, suffix);
    done = true;
    return .{ .flip = .{
        .m = m,
        .mapped = mapped,
        .pre = pre.recs,
        .lane = .{
            .index = index,
            .left_keys = jr.plan.rks,
            .right_keys = jr.plan.lks,
            .probe_prep = jr.right.recs,
            .left_schema = jr.right.out,
            .right_schema = jr.left.out,
            .out_schema = try schemaPtr(arena, .{ .fields = fields }),
            .kind = kind,
            .null_aware = false,
            .suffix = after.recs,
            .shared_matched = shared_matched,
            .restore = cols,
            .restore_schema = written,
            .name = if (j.alias.len > 0) j.alias else j.binding,
            .filter_off = runtime_filters.disabled(js.hints),
            .keys_off = keypush.disabled(js.hints),
            .note = choice.note,
            .at = profile.keyOf(js.pos),
            .build_root = build_root,
        },
        .out_schema = after.out.*,
        .note = choice.note,
        .read_at = profile.keyOf(rstages[0].pos),
    } };
}

/// The head read asked for only the columns `after` (every stage past it) takes,
/// for a first join turned around (`flipFirstJoin`), which reads its left side, the
/// head, into memory: read whole, a wide head was held with every column. The list
/// names the joined sides' columns too, which the Parquet and CSV readers pass over.
pub fn narrowHead(env: *Env, h: ast.Stage, after: []const ast.Stage) !ast.Stage {
    if (h.node != .read or h.node.read.cols.len > 0) return h;
    const cols = (try projectedColumns(env, after)) orelse return h;
    var out = h;
    var rd = h.node.read;
    rd.cols = cols;
    rd.projected = true;
    out.node = .{ .read = rd };
    return out;
}

/// The rows a filtered right side's pass rate is taken over: enough for a ratio of
/// `joinorder.flip_ratio`, too few to cost what a row group's text costs to decode.
const turn_sample: u64 = 1 << 14;

/// `joinorder.choose`'s sample of a right side the lanes can read: its first
/// `turn_sample` rows' pass rate (`passingRows`).
const Sample = struct {
    env: *Env,
    rstages: []const ast.Stage,
    w: ast.Write,
    opts: RunOptions,

    fn sampler(self: *Sample) joinorder.Sampler {
        return .{ .ctx = self, .rows = rows };
    }

    fn rows(ctx: *anyopaque, total: u64) anyerror!u64 {
        const self: *Sample = @ptrCast(@alignCast(ctx));
        return passingRows(self.env, self.rstages, self.w, self.opts, total, turn_sample);
    }
};

fn mirror(kind: ast.JoinKind) ast.JoinKind {
    return switch (kind) {
        .left => .right,
        .right => .left,
        else => kind,
    };
}

const op_testing = @import("../../exec/op/testing_util.zig");

const TestLane = struct {
    lj: LaneJoin,
    probe: []const op.Batch,
    rows: usize = 0,
    err: ?anyerror = null,

    fn run(self: *TestLane) void {
        self.probeAll() catch |e| {
            self.err = e;
        };
    }

    fn probeAll(self: *TestLane) !void {
        var ar = std.heap.ArenaAllocator.init(pagecache.process);
        defer ar.deinit();
        const a = ar.allocator();
        var ts = op_testing.TestSource{ .schema_ = op_testing.join_left_schema, .batches = self.probe };
        var scan = op.Scan{ .src = ts.src() };
        const chain = try buildLaneJoinChain(a, null, self.lj, .{ .scan = &scan });
        while (try chain.next(a)) |b| self.rows += b.len;
    }
};

test "lane joins: right and full lanes mark one shared bitset, and one drain emits each unmatched build row once, in build order" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const rv = try ast.mk(a, .{ .field = .{ .parts = &.{"rv"} } });
    const x = try ast.mk(a, .{ .str_lit = "x" });
    const not_x = try ast.mk(a, .{ .binary = .{ .op = .ne, .l = rv, .r = x } });

    const build = try op_testing.kvBatch(a, &op_testing.join_right_schema, &.{ 1, 1, 2, 4, null }, &.{ "x", "y", "z", "w", "m" });
    const probes = [_][]const op.Batch{
        &.{try op_testing.kvBatch(a, &op_testing.join_left_schema, &.{1}, &.{"a"})},
        &.{try op_testing.kvBatch(a, &op_testing.join_left_schema, &.{ 2, null }, &.{ "b", "n" })},
        &.{try op_testing.kvBatch(a, &op_testing.join_left_schema, &.{ 1, 3 }, &.{ "c", "d" })},
        &.{},
    };

    const Case = struct { kind: ast.JoinKind, residual: ?*const ast.Expr, lane_rows: usize, drained: []const ?[]const u8 };
    const cases = [_]Case{
        .{ .kind = .right, .residual = null, .lane_rows = 5, .drained = &.{ "w", "m" } },
        .{ .kind = .full, .residual = null, .lane_rows = 7, .drained = &.{ "w", "m" } },
        .{ .kind = .right, .residual = not_x, .lane_rows = 3, .drained = &.{ "x", "w", "m" } },
        .{ .kind = .full, .residual = not_x, .lane_rows = 5, .drained = &.{ "x", "w", "m" } },
    };
    for (cases) |case| {
        const index = try op.JoinIndex.fromBatches(a, &.{build}, &op_testing.join_right_schema, &.{0}, 0, std.math.maxInt(usize), 1);
        const words = try a.alloc(platform.Atomic(u64), (index.rows() + 63) / 64);
        @memset(words, platform.Atomic(u64).init(0));
        const lj = LaneJoin{
            .index = index,
            .left_keys = &.{0},
            .right_keys = &.{0},
            .residual = case.residual,
            .pair_schema = if (case.residual != null) &op_testing.join_both_schema else null,
            .left_schema = &op_testing.join_left_schema,
            .right_schema = &op_testing.join_right_schema,
            .out_schema = &op_testing.join_both_schema,
            .kind = case.kind,
            .null_aware = false,
            .suffix = &.{},
            .shared_matched = words,
        };

        var lanes: [probes.len]TestLane = undefined;
        var threads: [probes.len]std.Thread = undefined;
        for (&lanes, &threads, probes) |*l, *t, p| {
            l.* = .{ .lj = lj, .probe = p };
            t.* = try std.Thread.spawn(.{}, TestLane.run, .{l});
        }
        var lane_rows: usize = 0;
        for (&lanes, threads) |*l, t| {
            t.join();
            if (l.err) |e| return e;
            lane_rows += l.rows;
        }
        try std.testing.expectEqual(case.lane_rows, lane_rows);

        const drain = (try buildLaneJoinDrain(a, null, lj)).?;
        const got = try op_testing.JoinRows.collect(a, drain, 3);
        const no_left = try a.alloc(?i64, case.drained.len);
        @memset(no_left, null);
        try got.expect(no_left, case.drained);
    }
}

test "lane joins: only right and full joins get a drain" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const build = try op_testing.kvBatch(a, &op_testing.join_right_schema, &.{1}, &.{"x"});
    const index = try op.JoinIndex.fromBatches(a, &.{build}, &op_testing.join_right_schema, &.{0}, 0, std.math.maxInt(usize), 1);
    const lj = LaneJoin{
        .index = index,
        .left_keys = &.{0},
        .right_keys = &.{0},
        .left_schema = &op_testing.join_left_schema,
        .right_schema = &op_testing.join_right_schema,
        .out_schema = &op_testing.join_both_schema,
        .kind = .left,
        .null_aware = false,
        .suffix = &.{},
    };
    try std.testing.expect((try buildLaneJoinDrain(a, null, lj)) == null);
}
