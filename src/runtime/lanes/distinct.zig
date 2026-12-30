//! DISTINCT lanes, a `ParallelSink` that `morsels.drive` feeds: each morsel keeps the
//! first row per key it saw; as morsels finish, their rows are merged a hash
//! partition at a time into that partition's keys, in file order, so the first row
//! overall wins, and a morsel every partition has merged keeps only its winning rows.
//! What is held is then the keys, the kept rows and the morsels still in flight. The
//! rows are written in file order. Once that passes `--op-memory` the input is read
//! again and partitioned to disk by key (`agg_spill.runDistinct`), each partition
//! deduplicated on its own.

const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const Morsels = @import("morsels.zig").Morsels;
const ParallelSink = @import("morsels.zig").ParallelSink;
const Pipeline = @import("morsels.zig").Pipeline;
const drive = @import("morsels.zig").drive;
const RunOptions = @import("../env.zig").RunOptions;
const Stats = @import("../env.zig").Stats;
const Value = @import("../../exec/value.zig").Value;
const LaneMem = @import("../parallel.zig").LaneMem;
const WorkQueue = @import("../parallel.zig").WorkQueue;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const chainAt = @import("../plan.zig").chainAt;
const column = @import("../../exec/column.zig");
const keyhash = @import("../../exec/keyhash.zig");
const keytable = @import("../../exec/keytable.zig");
const dispatchWorker = @import("../parallel.zig").dispatchWorker;
const resolveAt = @import("../plan.zig").resolveAt;
const op = @import("../../exec/op.zig");
const openTailSink = @import("agg.zig").openTailSink;
const parallel = @import("../parallel.zig");
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const sinkLabel = @import("../connect.zig").sinkLabel;
const std = @import("std");
const pagecache = @import("../../exec/pagecache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");
const writeTail = @import("agg.zig").writeTail;
const noteReread = @import("agg.zig").noteReread;
const rowwise = @import("agg.zig").rowwise;
const agg_spill = @import("agg_spill.zig");
const obs = @import("../../exec/obs.zig");
const OneBatch = @import("../connect.zig").OneBatch;
const OrderedOut = @import("map.zig").OrderedOut;
const Profile = @import("../../exec/profile.zig").Profile;
const Reader = @import("morsels.zig").Reader;
const chainOps = @import("../plan.zig").chainOps;
const driver = @import("../../exec/driver.zig");
const orderedWorker = @import("map.zig").orderedWorker;
const profile = @import("../../exec/profile.zig");
const platform = @import("../../base/platform.zig");

/// The key columns of the DISTINCT and how the merge keys them: fixed-width words
/// when every key has one and none is text, whose ids would be shared by every lane;
/// else each row's keys as bytes (`KeyBytes`) when every kind has a fixed width, else
/// boxed values.
const Keys = struct {
    idx: []const usize,
    kinds: ?[]const keyhash.KeyKind,
    bytes: bool,

    fn of(a: std.mem.Allocator, schema: *const types.Schema, idx: []const usize) !Keys {
        const bytes = keytable.KeyBytes.serves(schema, idx);
        const kinds = try a.alloc(keyhash.KeyKind, idx.len);
        if (idx.len > keyhash.max_fixed_keys) return .{ .idx = idx, .kinds = null, .bytes = bytes };
        for (idx, kinds) |ci, *k| {
            k.* = keyhash.keyKindOf(schema.fields[ci].ty.kind) orelse return .{ .idx = idx, .kinds = null, .bytes = bytes };
            if (k.* == .strk) return .{ .idx = idx, .kinds = null, .bytes = bytes };
        }
        return .{ .idx = idx, .kinds = kinds, .bytes = bytes };
    }
};

/// One batch of an item's first rows, keyed for the merge: each row's hash, its
/// encoded key (fixed-width keys), the rows bucketed by hash partition in input order
/// (`order` from `starts[p]` to `starts[p + 1]`), and which rows the merge keeps.
const Piece = struct {
    batch: Batch,
    enc: ?keytable.Encoded,
    hashes: []u64,
    starts: []u32,
    order: []u32,
    keep: []bool,
};

/// A work item's first rows, which live until the merge has gathered them: its
/// pieces until every partition has merged them, then only the rows they kept
/// (`kept`). `counted` is what it adds to `DistinctSink.held`.
const Item = struct {
    arena: std.heap.ArenaAllocator,
    pieces: std.ArrayListUnmanaged(Piece) = .empty,
    done: std.atomic.Value(bool) = .init(false),
    left: std.atomic.Value(u32) = .init(keytable.parts),
    kept: ?Batch = null,
    counted: usize = 0,
};

/// A hash partition's keys merged so far, and the next item to merge into it: items
/// merge in input order, so a key's row kept is its first across items. The keys
/// are the store's own, so an item's memory goes once it is compacted.
const Part = struct {
    mtx: std.Thread.Mutex = .{},
    next: usize = 0,
    arena: std.heap.ArenaAllocator,
    table: keytable.GroupTable,
    store: union(enum) { fixed: FixedStore, bytes: BytesStore, boxed: BoxedStore },
    counted: usize = 0,

    fn bytes(self: *const Part) usize {
        return self.arena.queryCapacity() + self.table.entries.len * @sizeOf(u32);
    }

    fn deinitPart(self: *Part) void {
        self.table.deinit();
        self.arena.deinit();
    }
};

/// A worker's memory, reset by `drive` before each morsel, and its string ids, so a
/// string costs the shared table's lock once a worker rather than once a morsel.
const Local = struct {
    mem: *LaneMem,
    arena: std.heap.ArenaAllocator,
    cache: keytable.StrCache = .{},
};

/// DISTINCT as a parallel sink: each morsel deduped on its own into its item, so the
/// item index is a file position; finalize keeps each key's first row across items
/// a hash partition at a time, and gathers the kept rows in file order.
const DistinctSink = struct {
    env: *Env,
    row_schema: *const types.Schema,
    local_keys: ?[]const usize,
    keys: Keys,
    strs: *?*keytable.StrTable,
    items: []Item,
    parts: []Part,
    threads: usize,
    /// `--op-memory` when there is a spill directory to go past it into, else 0.
    budget: usize,
    held: platform.Atomic(u64) = .init(0),
    /// Set by `finalize`, whose merges leave the items whole for the write to gather.
    final: bool = false,
    locals: std.ArrayListUnmanaged(*Local) = .empty,
    mtx: std.Thread.Mutex = .{},

    fn parallelSink(self: *DistinctSink) ParallelSink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn initParts(self: *DistinctSink) !void {
        const gpa = self.env.gpa;
        for (self.parts, 0..) |*pt, k| {
            errdefer for (self.parts[0..k]) |*q| q.deinitPart();
            pt.* = .{ .arena = .init(gpa), .table = try keytable.GroupTable.init(gpa, 16), .store = undefined };
            const a = pt.arena.allocator();
            pt.store = if (self.keys.kinds != null)
                .{ .fixed = FixedStore.init(a, self.keys.idx.len, &no_payload) }
            else if (self.keys.bytes)
                .{ .bytes = BytesStore.init(a, &no_payload) }
            else
                .{ .boxed = BoxedStore.init(a, self.keys.idx.len, &no_payload) };
        }
    }

    fn deinit(self: *DistinctSink) void {
        const gpa = self.env.gpa;
        for (self.parts) |*pt| pt.deinitPart();
        for (self.locals.items) |l| {
            l.arena.deinit();
            gpa.destroy(l);
        }
        self.locals.deinit(gpa);
    }

    fn initLocal(ptr: *anyopaque, mem: *LaneMem) anyerror!*anyopaque {
        const self: *DistinctSink = @ptrCast(@alignCast(ptr));
        const gpa = self.env.gpa;
        const l = try gpa.create(Local);
        errdefer gpa.destroy(l);
        l.* = .{ .mem = mem, .arena = .init(gpa) };
        self.mtx.lock();
        defer self.mtx.unlock();
        try self.locals.append(gpa, l);
        return l;
    }

    /// Morsel `i`'s first row per key, each batch of them keyed for the merge.
    fn sink(ptr: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, _: *const usize) anyerror!void {
        const self: *DistinctSink = @ptrCast(@alignCast(ptr));
        const l: *Local = @ptrCast(@alignCast(local));
        const in = keytable.Interner{ .table = self.strs, .cache = &l.cache, .alloc = l.arena.allocator() };
        const item = &self.items[i];
        const ia = item.arena.allocator();
        var d = op.Distinct{ .child = chain, .in_schema = self.row_schema, .keys = self.local_keys, .state = l.mem.work.allocator(), .gpa = l.mem.batch.allocator(), .track_ords = true, .partial = true, .shared_strs = if (self.keys.kinds != null) in else null };
        defer d.release();
        const dop: op.Op = .{ .distinct = &d };

        const enc: ?keytable.Encoder = if (self.keys.kinds) |k| try keytable.Encoder.init(ia, self.keys.idx, k) else null;
        while (try dop.next(ia)) |b| {
            const hashes = try ia.alloc(u64, b.len);
            var e: ?keytable.Encoded = null;
            if (enc) |en| {
                e = try en.encode(ia, b.columns, b.len, in, false);
                for (hashes, 0..) |*h, r| h.* = e.?.hash(r);
            } else keytable.hashColumns(b.columns, self.keys.idx, b.len, hashes);
            const starts = try ia.alloc(u32, keytable.parts + 1);
            @memset(starts, 0);
            for (hashes) |h| starts[keytable.partOf(h) + 1] += 1;
            for (1..starts.len) |p| starts[p] += starts[p - 1];
            const order = try ia.alloc(u32, b.len);
            const fill = try ia.dupe(u32, starts[0..keytable.parts]);
            for (hashes, 0..) |h, r| {
                const p = keytable.partOf(h);
                order[fill[p]] = @intCast(r);
                fill[p] += 1;
            }
            const keep = try ia.alloc(bool, b.len);
            @memset(keep, false);
            try item.pieces.append(ia, .{ .batch = b, .enc = e, .hashes = hashes, .starts = starts, .order = order, .keep = keep });
            if (self.budget > 0 and self.held.load(.monotonic) + item.arena.queryCapacity() > self.budget) return error.DistinctPastMemory;
        }
        if (self.env.profile) |p| _ = try p.absorb(dop);
        item.counted = item.arena.queryCapacity();
        _ = self.held.fetchAdd(item.counted, .monotonic);
        item.done.store(true, .release);
        for (0..self.parts.len) |k| {
            const p = (i + k) % self.parts.len;
            const pt = &self.parts[p];
            if (!pt.mtx.tryLock()) continue;
            defer pt.mtx.unlock();
            try self.advance(pt, p);
        }
        if (self.budget > 0 and self.held.load(.monotonic) > self.budget) return error.DistinctPastMemory;
    }

    /// Merge into partition `p` every finished item from its next on, in input order;
    /// the caller holds its lock.
    fn advance(self: *DistinctSink, pt: *Part, p: usize) !void {
        while (pt.next < self.items.len and self.items[pt.next].done.load(.acquire)) {
            const item = &self.items[pt.next];
            try self.mergeInto(pt, p, item);
            pt.next += 1;
            if (item.left.fetchSub(1, .acq_rel) == 1 and !self.final) try self.compact(item);
        }
        const now = pt.bytes();
        if (now > pt.counted) _ = self.held.fetchAdd(now - pt.counted, .monotonic);
        pt.counted = now;
    }

    /// Item's rows of partition `p` looked up in the partition's keys: a key's first
    /// row is kept and its key copied into the store.
    fn mergeInto(self: *DistinctSink, pt: *Part, p: usize, item: *Item) !void {
        const nk = self.keys.idx.len;
        var scratch = std.heap.ArenaAllocator.init(self.env.gpa);
        defer scratch.deinit();
        const a = scratch.allocator();
        for (item.pieces.items) |pc| {
            const order = pc.order[pc.starts[p]..pc.starts[p + 1]];
            if (order.len == 0) continue;
            switch (pt.store) {
                .fixed => |*st| {
                    const e = pc.enc.?;
                    var v = KeepFirst(FixedStore){ .tb = &pt.table, .st = st, .keep = pc.keep };
                    try keytable.probe(FixedStore, .alias, &keytable.Runs(i64).over(nk, order, pc.hashes, e.keys, e.masks), 0, order.len, &v);
                },
                .bytes => |*st| {
                    const kb = try keytable.KeyBytes.encode(a, pc.batch.columns, self.keys.idx, order, order.len);
                    var v = KeepFirst(BytesStore){ .tb = &pt.table, .st = st, .keep = pc.keep };
                    try keytable.probe(BytesStore, .dupe, &keytable.ByteRows{ .keys = kb, .hashes = pc.hashes, .rows = order }, 0, order.len, &v);
                },
                .boxed => |*st| {
                    const probe = try a.alloc(Value, nk);
                    var v = KeepFirst(BoxedStore){ .tb = &pt.table, .st = st, .keep = pc.keep };
                    const vals = keytable.ValueRows{ .cols = pc.batch.columns, .idx = self.keys.idx, .buf = probe, .hashes = pc.hashes, .rows = order };
                    try keytable.probe(BoxedStore, .dupe, &vals, 0, order.len, &v);
                },
            }
        }
    }

    /// An item every partition has merged reduced to the rows it kept, copied whole
    /// into a fresh arena (a coded column's dictionary included), the old one freed.
    fn compact(self: *DistinctSink, item: *Item) !void {
        var tmp = std.heap.ArenaAllocator.init(self.env.gpa);
        defer tmp.deinit();
        const gathered = try gatherKept(tmp.allocator(), self.row_schema, item[0..1]);
        var fresh = std.heap.ArenaAllocator.init(self.env.gpa);
        errdefer fresh.deinit();
        const kept = try gathered.deepCopy(fresh.allocator());
        item.arena.deinit();
        item.arena = fresh;
        item.pieces = .empty;
        item.kept = kept;
        const now = item.arena.queryCapacity();
        _ = self.held.fetchSub(item.counted, .monotonic);
        _ = self.held.fetchAdd(now, .monotonic);
        item.counted = now;
    }

    fn combine(_: *anyopaque, _: *anyopaque) anyerror!void {}

    fn finalize(ptr: *anyopaque) anyerror!void {
        const self: *DistinctSink = @ptrCast(@alignCast(ptr));
        const t0 = std.time.Instant.now() catch unreachable;
        defer if (self.env.profile) |p| p.phase("merge the lanes' rows", (std.time.Instant.now() catch t0).since(t0)) catch {};
        self.final = true;
        var mctx = MergeCtx{ .sink = self, .queue = .{ .nitems = self.parts.len } };
        _ = try parallel.spawnJoin(self.env.arena, self.threads, mergeWorker, &mctx);
        if (mctx.queue.failure()) |e| return e;
    }

    const vtable = ParallelSink.VTable{ .initLocal = initLocal, .sink = sink, .combine = combine, .finalize = finalize };
};

const MergeCtx = struct {
    sink: *DistinctSink,
    queue: WorkQueue,
};

const mergeWorker = dispatchWorker(MergeCtx, mergeRest);

/// The items partition `p` has not merged yet, once every item is done.
fn mergeRest(ctx: *MergeCtx, p: usize) !void {
    const pt = &ctx.sink.parts[p];
    pt.mtx.lock();
    defer pt.mtx.unlock();
    try ctx.sink.advance(pt, p);
}

const FixedStore = keytable.FixedStore(keytable.NoPayload);
const BytesStore = keytable.BytesStore(keytable.NoPayload);
const BoxedStore = keytable.GroupStore(keytable.NoPayload);

/// `mergeOne`'s side of `keytable.probe`: the first row of each key kept.
fn KeepFirst(comptime Store: type) type {
    return struct {
        tb: *keytable.GroupTable,
        st: *Store,
        keep: []bool,

        pub inline fn hit(c: *@This(), r: usize, _: u64, _: anytype, x: keytable.Hit(Store)) !void {
            if (!x.found) c.keep[r] = true;
        }
    };
}

const no_payload = keytable.NoPayload{};

/// The kept rows of `items`, in input order, as one batch.
fn gatherKept(arena: std.mem.Allocator, row_schema: *const types.Schema, items: []const Item) !Batch {
    var parts_ = std.array_list.Managed(Batch).init(arena);
    var total: usize = 0;
    for (items) |*item| {
        if (item.kept) |k| if (k.len > 0) {
            try parts_.append(k);
            total += k.len;
        };
        for (item.pieces.items) |pc| {
            var kept: usize = 0;
            for (pc.keep) |k| kept += @intFromBool(k);
            if (kept == 0) continue;
            const cols = try arena.alloc(column.Column, pc.batch.columns.len);
            try column.gatherColumns(arena, pc.batch.columns, cols, pc.keep, kept);
            try parts_.append(.{ .schema = row_schema, .columns = cols, .len = kept });
            total += kept;
        }
    }
    if (parts_.items.len == 1) return parts_.items[0];
    const cols = try arena.alloc(column.Column, row_schema.fields.len);
    if (parts_.items.len == 0) {
        for (row_schema.fields, cols) |f, *c| {
            var bd = column.Builder.init(arena, f.ty);
            c.* = try bd.finish();
        }
        return .{ .schema = row_schema, .columns = cols, .len = 0 };
    }
    const per = try arena.alloc(column.Column, parts_.items.len);
    for (cols, 0..) |*c, ci| {
        for (parts_.items, per) |pb, *o| o.* = pb.columns[ci];
        c.* = try column.concat(arena, per, total);
    }
    return .{ .schema = row_schema, .columns = cols, .len = total };
}

pub fn runParallelDistinct(
    env: *Env,
    m: *const Morsels,
    prefix: []const ast.Stage,
    dist: ast.Stage,
    tail: []const ast.Stage,
    w: ast.Write,
    opts: RunOptions,
    stats: *Stats,
    lanes_used: *usize,
) anyerror!bool {
    const arena = env.arena;
    const pre = try chainAt(env, m.schema().*, prefix);
    const row_schema = pre.out;

    const local_keys = (try resolveAt(env, row_schema.*, dist)).plan.distinct;
    var key_idx: []const usize = undefined;
    if (local_keys) |ks| {
        key_idx = ks;
    } else {
        const all = try arena.alloc(usize, row_schema.fields.len);
        for (all, 0..) |*x, j| x.* = j;
        key_idx = all;
    }

    env.src_name = m.label();
    env.sink_name = sinkLabel(env, w);

    const nitems = m.count();
    const items = try arena.alloc(Item, nitems);
    for (items) |*it| it.* = .{ .arena = .init(env.gpa) };
    defer for (items) |*it| it.arena.deinit();
    var strs_table = keytable.StrTable.init(pagecache.process);
    defer strs_table.deinit();
    var strs: ?*keytable.StrTable = &strs_table;
    const parts = try arena.alloc(Part, keytable.parts);
    var g = DistinctSink{
        .env = env,
        .row_schema = row_schema,
        .local_keys = local_keys,
        .keys = try Keys.of(arena, row_schema, key_idx),
        .strs = &strs,
        .items = items,
        .parts = parts,
        .threads = m.workers(opts.lanes()),
        .budget = if (env.space != null) env.op_memory else 0,
    };
    try g.initParts();
    defer g.deinit();
    const p: Pipeline = .{ .m = m, .recs = pre.recs, .errctx = env.errctx, .rows_read = env.rows_read };
    const read0 = env.rows_read.load(.monotonic);
    const mark: Profile.Mark = if (env.profile) |pr| pr.mark() else .{};
    const lanes = drive(arena, p, g.parallelSink(), opts.lanes()) catch |e| {
        if (e != error.DistinctPastMemory) return e;
        if (env.profile) |pr| try pr.giveUp(mark, profile.given_up);
        for (items) |*it| _ = it.arena.reset(.free_all);
        for (parts) |*pt| pt.deinitPart();
        g.parts = &.{};
        return runSpilled(env, p, row_schema, local_keys, key_idx, tail, w, opts, stats, lanes_used, env.rows_read.load(.monotonic) - read0);
    };
    lanes_used.* = @max(lanes_used.*, lanes);
    env.log.log(.debug, "parallel {s} distinct: {d} {s} over {d} lanes", .{ m.label(), nitems, m.unitName(), lanes });
    if (env.profile) |pr| {
        pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel distinct, {d} {s}", .{ m.label(), nitems, m.unitName() });
    }

    const after = try chainAt(env, row_schema.*, tail);
    const snk = try openTailSink(env, w, after.out.*);
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    try writeKept(env, snk, items, row_schema, after.recs, g.threads, stats);
    try guard.close();
    return true;
}

/// The DISTINCT past `--op-memory`: the input read again, its rows partitioned to
/// disk by key and each partition deduplicated on its own (`agg_spill.runDistinct`).
/// `first` is what the given-up read counted, which the second does not add again.
fn runSpilled(env: *Env, p: Pipeline, row_schema: *const types.Schema, keys: ?[]const usize, by: []const usize, tail: []const ast.Stage, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize, first: u64) !bool {
    env.log.log(.info, "the distinct's rows are past {d} bytes (--op-memory); they are partitioned to disk by key and each partition deduplicated on its own", .{env.op_memory});
    var again = obs.RowCounter{};
    var pp = p;
    pp.rows_read = &again;
    const after = try chainAt(env, row_schema.*, tail);
    const snk = try openTailSink(env, w, after.out.*);
    var guard = SinkGuard.init(snk);
    defer guard.abort();
    const used = try agg_spill.runDistinct(env, pp, row_schema, keys, by, opts.lanes(), snk, after.recs, stats);
    try guard.close();
    _ = env.rows_read.fetchAdd(again.load(.monotonic) -| first, .monotonic);
    lanes_used.* = @max(lanes_used.*, used);
    if (env.profile) |pr| {
        try noteReread(env, pr, p);
        pr.path = try msgfmt.allocPrint(env.arena, "{s} parallel distinct partitioned to disk, {d} {s}", .{ p.m.label(), p.m.count(), p.m.unitName() });
    }
    return true;
}

/// Write the kept rows through `tail`: an item a unit across lanes, committed in file
/// order, when the tail only filters and projects, else gathered into one batch.
fn writeKept(env: *Env, snk: driver.Sink, items: []const Item, row_schema: *const types.Schema, tail: []const analyze.Resolved, threads: usize, stats: *Stats) !void {
    if (threads < 2 or items.len < 2 or !rowwise(tail))
        return writeTail(env, snk, try gatherKept(env.arena, row_schema, items), row_schema.*, tail, stats, .distinct);

    var ord = try OrderedOut.init(env.arena, 2 * threads, snk);
    defer ord.freeRest();
    var ctx = KeptWriteCtx{
        .items = items,
        .row_schema = row_schema,
        .tail = tail,
        .errctx = env.errctx,
        .queue = .{ .nitems = items.len },
        .ordered = &ord,
        .prof = env.profile,
    };
    _ = try parallel.spawnJoin(env.arena, @min(threads, items.len), keptWriteWorker, &ctx);
    if (ctx.queue.failure()) |e| return e;
    stats.rows_out += ctx.rows_out.load(.monotonic);
    if (env.profile) |p| if (ctx.top) |top| if (p.rootOf(.distinct)) |d| try p.graftLeaf(top, d);
}

const KeptWriteCtx = struct {
    items: []const Item,
    row_schema: *const types.Schema,
    tail: []const analyze.Resolved,
    errctx: ?*op.ErrCtx,
    queue: WorkQueue,
    ordered: ?*OrderedOut,
    rows_out: platform.Atomic(u64) = .init(0),
    prof: ?*Profile,
    top: ?profile.Id = null,
    top_mtx: std.Thread.Mutex = .{},
};

const keptWriteWorker = orderedWorker(KeptWriteCtx, keptWriteUnit);

fn keptWriteUnit(ctx: *KeptWriteCtx, i: usize, mem: *LaneMem, _: *Reader) !void {
    const wa = mem.work.allocator();
    var ob = OneBatch{ .b = try gatherKept(wa, ctx.row_schema, ctx.items[i..][0..1]), .sch = ctx.row_schema.* };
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
