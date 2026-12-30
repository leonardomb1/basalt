//! A cut of a parallel GROUP BY whose tail keeps a few groups by their count, so the
//! lanes fold only the groups the answer can hold (`lanes/agg.zig`).
//!
//! Under `ORDER BY COUNT(*) DESC … LIMIT k OFFSET o` a first read counts the rows of
//! each of `cell_count` cells the keys' hash picks; a cell's count bounds the count of
//! every group in it. A second read folds only the rows of the cells counting at
//! least the (o+k)-th largest cell count, each morsel on its own, merged in morsel
//! order. The cut is exact once the (o+k)-th largest count among the groups folded
//! passes the count of every cell left out: no group left out reaches the answer or
//! ties with its last group. Short of that it widens once, to every cell counting at
//! least that count, which makes it hold, or the whole aggregate runs after all.
//!
//! The first read is the whole aggregate's own: its lanes fold and count (`Count`,
//! through the fold's `seen`) until the first morsel's first `probe_rows` rows tell
//! whether they hold the cut's shape (`Probe.cuts`), or a lane passes --op-memory
//! first (`Count.pressed`); for a cut the lanes stop folding and only count, their
//! partials dropped, else the fold carries on, its count dropped.
//! A cut decided against costs no read, one decided for a batch's fold a lane.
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
//! It is not tried over a source not read twice alike (only local files and rows held
//! in memory are), an input too small for a second read to pay
//! (`RunOptions.cut_min_rows`), or under a filter that reads more than the keys or
//! whose keys are all fixed-width (`pays`); after the first read it gives up when the
//! cells it would fold are many (`pick_cells_max`) and hold most rows.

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

/// The first morsel's rows the probe samples, cut mid-batch: a batch's whole rows
/// passed it, so keys unique over these read as repeating.
const probe_rows: usize = 1 << 12;

/// Keys keep coming when the sample's second half brings new keys at least a
/// `growth_floor`th as fast as its first; slower, the keys near all came already
/// (uniform keys: some 3000 groups) and the whole aggregate folds them for less than
/// a second read.
const growth_floor: usize = 2;

/// The entries of a key's dictionary up to which rows fold by its codes for less than a
/// second read, however many such dictionaries the source has.
const coded_max: usize = 1 << 13;

/// How often a key must come in the sample to stand out from even keys: of 30,000 even
/// ones fewer than one in it comes this often, and more of them less.
const stands_out: u32 = 4;

/// A pick wider than `pick_cells_max` folds the groups of cells holding at most this
/// share of the rows.
const fold_share: u64 = 4;

/// The cells a pick may take, as many times the groups it keeps, and fold whatever
/// share of the rows they hold: so few cells hold few groups beyond the answer's, and
/// with the count read done, folding them costs less than the whole aggregate read
/// again. A pick wider, by ties at its floor or widened, can hold most groups.
const pick_cells_max: usize = 2 * pick_spread;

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

/// Whether a second read can cost less than the aggregate it spares. Under a filter
/// the second read repeats the filter for every row it drops, while the fold spared
/// covers only the rows it keeps: the cut is tried only when the filter reads nothing
/// but group keys (read for the cells anyway, and tested per dictionary entry) and a
/// key is text, as fixed-width keys fold what a filter leaves for less than a read.
fn pays(arena: std.mem.Allocator, plan: op.Aggregate, recs: []const analyze.Resolved) !bool {
    var filtered = false;
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    for (recs) |r| {
        if (r.plan != .filter) continue;
        filtered = true;
        refs.clearRetainingCapacity();
        try ast.fieldsOf(r.plan.filter, &refs);
        for (refs.items) |q| {
            const fi = r.in.resolve(q.parts) orelse return false;
            if (!isKey(plan, r.in.fields[fi])) return false;
        }
    }
    if (!filtered) return true;
    for (plan.by) |ci| switch (plan.in_schema.fields[ci].ty.kind) {
        .string, .bytes => return true,
        else => {},
    };
    return false;
}

/// Whether `f` reaches `plan` as one of its group keys, by name and relation.
fn isKey(plan: op.Aggregate, f: types.Schema.Field) bool {
    for (plan.by) |ci| {
        const k = plan.in_schema.fields[ci];
        if (std.mem.eql(u8, k.name, f.name) and std.mem.eql(u8, k.rel, f.rel)) return true;
    }
    return false;
}

/// Whether `m` reads the same rows a second time: a local file's, or rows held.
fn rereads(m: *const Morsels) bool {
    return switch (m.*) {
        .parquet => |p| p.max_lanes == std.math.maxInt(usize),
        .csv, .mem => true,
        .sql, .parts, .groups => false,
    };
}

inline fn cellOf(h: u64) usize {
    return @intCast(h >> (64 - cell_bits));
}

/// The cells a cut folds, one bit each, how many, the rows they hold and the largest
/// count of a cell left out.
const Pick = struct {
    bits: []const u64,
    cells: usize,
    rows: u64,
    left_max: u64,

    fn has(self: Pick, cell: usize) bool {
        return self.bits[cell >> 6] & (@as(u64, 1) << @intCast(cell & 63)) != 0;
    }

    /// The cells counting at least `floor` (at least 1).
    fn atLeast(arena: std.mem.Allocator, counts: []const u64, floor: u64) !Pick {
        const bits = try arena.alloc(u64, cell_count / 64);
        @memset(bits, 0);
        var cells: usize = 0;
        var rows: u64 = 0;
        var left: u64 = 0;
        for (counts, 0..) |c, i| {
            if (c >= @max(floor, 1)) {
                bits[i >> 6] |= @as(u64, 1) << @intCast(i & 63);
                cells += 1;
                rows += c;
            } else left = @max(left, c);
        }
        return .{ .bits = bits, .cells = cells, .rows = rows, .left_max = left };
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

/// The first read's count, which the lanes' taps add up, and whether the lanes cut:
/// `undecided` until the first morsel's probe tells, then `cut` (they only count) or
/// `whole` (they fold, and count no more).
pub const Count = struct {
    cut: TopK,
    by: []const usize,
    cells: []u64,
    rows: u64 = 0,
    mtx: std.Thread.Mutex = .{},
    /// A worker counted past what its cells hold.
    over: bool = false,
    mode: std.atomic.Value(Mode) = .init(.undecided),
    t0: std.time.Instant,

    pub const Mode = enum(u8) { undecided, cut, whole };

    /// Whether the lanes stop folding and only count.
    pub fn cutting(self: *const Count) bool {
        return self.mode.load(.acquire) == .cut;
    }

    fn decide(self: *Count, m: Mode) void {
        _ = self.mode.cmpxchgStrong(.undecided, m, .acq_rel, .acquire);
    }

    /// A lane's partials past --op-memory before the probe told: the lanes cut, which
    /// holds only counts, rather than the whole aggregate spilling on a race with the
    /// probe. One the probe decided against still spills.
    pub fn pressed(self: *Count) void {
        self.decide(.cut);
    }

    /// A tap for one worker's rows, `at` the morsel they come from, its memory `gpa`'s.
    pub fn tap(self: *Count, gpa: std.mem.Allocator, at: *const usize) !Tap {
        return .{ .count = self, .gpa = gpa, .at = at, .hasher = try keytable.ColumnHasher.init(gpa, self.by.len) };
    }
};

/// The row hashes a tap keeps before the lanes decide, rather than cells of its own: a
/// lane deciding against the cut never makes its cells.
const pending_max: usize = 1 << 16;

/// One worker's side of a `Count`: its cells, its keys' hasher, and on the worker that
/// reads the first morsel the probe that decides. `finish` adds its cells to the count.
pub const Tap = struct {
    count: *Count,
    gpa: std.mem.Allocator,
    at: *const usize,
    mine: []u32 = &.{},
    pending: std.ArrayListUnmanaged(u64) = .empty,
    hasher: keytable.ColumnHasher,
    probe: Probe = .{},
    n: u64 = 0,
    scratch: std.ArrayListUnmanaged(u64) = .empty,

    pub fn deinit(self: *Tap) void {
        self.gpa.free(self.mine);
        self.pending.deinit(self.gpa);
        self.hasher.deinit(self.gpa);
        self.probe.seen.deinit(self.gpa);
        self.scratch.deinit(self.gpa);
    }

    pub fn seen(self: *Tap) op.Aggregate.Seen {
        return .{ .ctx = self, .f = seenFn };
    }

    fn seenFn(ctx: *anyopaque, b: Batch) anyerror!void {
        const self: *Tap = @ptrCast(@alignCast(ctx));
        return self.add(b);
    }

    fn add(self: *Tap, b: Batch) !void {
        const c = self.count;
        const mode = c.mode.load(.monotonic);
        if (mode == .whole) return;
        try self.scratch.resize(self.gpa, b.len);
        const hs = self.scratch.items;
        try self.hasher.hash(self.gpa, b.columns, c.by, b.len, hs);
        self.n += b.len;
        if (mode == .undecided and self.mine.len == 0 and self.pending.items.len + hs.len <= pending_max) {
            try self.pending.appendSlice(self.gpa, hs);
        } else try self.tally(hs);
        if (self.probe.done) return;
        if (self.at.* != 0) return self.judge();
        if (self.probe.rows == 0) self.probe.coded = for (c.by) |k| {
            const d = b.columns[k].dict orelse break false;
            if (d.values.len > coded_max) break false;
        } else true;
        try self.probe.add(self.gpa, hs);
        if (self.probe.done) self.judge();
    }

    /// `hs` into the worker's cells, made with the hashes kept so far the first time.
    fn tally(self: *Tap, hs: []const u64) !void {
        if (self.mine.len == 0) {
            self.mine = try self.gpa.alloc(u32, cell_count);
            @memset(self.mine, 0);
            for (self.pending.items) |h| self.mine[cellOf(h)] += 1;
            self.pending.clearAndFree(self.gpa);
        }
        for (hs) |h| self.mine[cellOf(h)] += 1;
    }

    /// The probe closed: a worker that read the first morsel's rows decides, any
    /// other only stops looking.
    fn judge(self: *Tap) void {
        self.probe.done = true;
        if (self.probe.rows == 0) return;
        self.count.decide(if (self.probe.cuts(self.count.cut.keep)) .cut else .whole);
    }

    /// The rest of the worker's rows counted, once its fold stopped for the cut.
    pub fn drain(self: *Tap, chain: op.Op, arena: *std.heap.ArenaAllocator) !void {
        while (try chain.next(arena.allocator())) |b| {
            defer _ = arena.reset(.retain_capacity);
            try self.add(b);
        }
    }

    /// The worker's rows all in: a probe still open decides, and unless the lanes fold
    /// the whole aggregate, the worker's cells go to the count.
    pub fn finish(self: *Tap) !void {
        if (!self.probe.done) self.judge();
        const c = self.count;
        if (c.mode.load(.acquire) == .whole) return;
        try self.tally(&.{});
        c.mtx.lock();
        defer c.mtx.unlock();
        if (self.n > std.math.maxInt(u32)) c.over = true;
        c.rows += self.n;
        for (c.cells, self.mine) |*x, y| x.* += y;
    }
};

/// The first morsel's keys, by their hash, counted over its first `probe_rows` rows,
/// how many had come by half of them (`half`), and whether every key was a code of a
/// small dictionary (`coded`).
const Probe = struct {
    seen: std.AutoHashMapUnmanaged(u64, u32) = .empty,
    rows: usize = 0,
    half: usize = 0,
    coded: bool = false,
    done: bool = false,

    fn add(self: *Probe, a: std.mem.Allocator, hs: []const u64) !void {
        for (hs[0..@min(hs.len, probe_rows - self.rows)]) |h| {
            const g = try self.seen.getOrPut(a, h);
            if (!g.found_existing) g.value_ptr.* = 0;
            g.value_ptr.* += 1;
            self.rows += 1;
            if (self.rows == probe_rows / 2) self.half = self.seen.count();
        }
        if (self.rows >= probe_rows) self.done = true;
    }

    /// Whether the keys keep coming past half the sample (`growth_floor`); a sample
    /// short of half, as a filter leaving few rows gives, tells nothing.
    fn growing(self: *const Probe) bool {
        const mid = probe_rows / 2;
        if (self.rows <= mid) return false;
        return (self.seen.count() - self.half) * mid * growth_floor >= self.half * (self.rows - mid);
    }

    /// Whether the keys seen have the shape a cut holds on: as many as the cells it
    /// folds first (`keep * pick_spread`), still coming (`growing`: few groups fold
    /// cheaper than a second read), not all codes of small dictionaries (`coded_max`),
    /// and `keep` of them well past what chance repeats of even keys (`stands_out`), as a cut leaves out
    /// little when no group is much larger than the rest. Short of any, the cut would
    /// give up after its count or not pay.
    fn cuts(self: *const Probe, keep: usize) bool {
        if (self.seen.count() < keep * pick_spread or !self.growing()) return false;
        if (self.coded) return false;
        var often: usize = 0;
        var it = self.seen.valueIterator();
        while (it.next()) |v| often += @intFromBool(v.* >= stands_out);
        return often >= keep;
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

const PartOrder = struct {
    set: *const op.Aggregate.GroupSet,

    fn less(self: PartOrder, a: u32, b: u32) bool {
        return op.Aggregate.partOf(self.set.hashAt(a)) < op.Aggregate.partOf(self.set.hashAt(b));
    }
};

/// The groups of `set` by hash partition, in their order within one.
fn partitionOrder(arena: std.mem.Allocator, set: *const op.Aggregate.GroupSet) ![]u32 {
    const order = try arena.alloc(u32, set.len);
    for (order, 0..) |*o, g| o.* = @intCast(g);
    try sorting.stable(u32, arena, order, PartOrder{ .set = set }, PartOrder.less);
    return order;
}

/// The count a lane aggregate's first read carries when its tail asks for top groups
/// by count and the cut could pay; null when it is not tried.
pub fn prepare(env: *Env, m: *const Morsels, recs: []const analyze.Resolved, plan: op.Aggregate, tail: []const ast.Stage, opts: RunOptions) !?*Count {
    const arena = env.arena;
    if (!foldsAsWhole(plan) or !rereads(m) or !try pays(arena, plan, recs)) return null;
    const after = try chainAt(env, plan.out_schema.*, tail);
    const cut = (try topK(arena, plan, after.recs)) orelse return null;
    if (!op.Aggregate.finishesAlways(plan.aggs) and topNTail(tail) == null) return null;
    var scratch = std.heap.ArenaAllocator.init(env.gpa);
    defer scratch.deinit();
    const bound = (try m.rowsBound(scratch.allocator())) orelse return null;
    if (bound < opts.cut_min_rows) return null;
    const cells = try arena.alloc(u64, cell_count);
    @memset(cells, 0);
    const c = try arena.create(Count);
    c.* = .{ .cut = cut, .by = plan.by, .cells = cells, .t0 = std.time.Instant.now() catch unreachable };
    return c;
}

/// The cut's second read, after a first that `c` counted and decided to cut: fold the
/// groups of the cells picked over `m` (through `recs`), prove them, and write them
/// through `tail` into `w`; false when it gives up, nothing written.
pub fn finish(env: *Env, c: *Count, m: *const Morsels, recs: []const analyze.Resolved, plan: op.Aggregate, tail: []const ast.Stage, w: ast.Write, opts: RunOptions, stats: *Stats, lanes_used: *usize) !bool {
    const arena = env.arena;
    const t1 = std.time.Instant.now() catch unreachable;
    const after = try chainAt(env, plan.out_schema.*, tail);
    const cut = c.cut;
    if (c.over) return false;
    const n = c.rows;
    const floor = try kthLargest(arena, c.cells, cut.keep * pick_spread);
    if (floor == 0) {
        env.log.log(.debug, "top-{d} cut: fewer than {d} key hash cells counted; the whole aggregate runs", .{ cut.keep, cut.keep * pick_spread });
        return false;
    }
    var pick = try Pick.atLeast(arena, c.cells, floor);

    var again = m.*;
    if (again == .parquet) again.parquet.tally = null;
    var widened = false;
    while (true) {
        if (pick.cells > cut.keep * pick_cells_max and pick.rows * fold_share > n) {
            env.log.log(.debug, "top-{d} cut: the {d} cells it would fold hold {d} of {d} rows; the whole aggregate runs", .{ cut.keep, pick.cells, pick.rows, n });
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
        const mark: profile.Profile.Mark = if (env.profile) |p| p.mark() else .{};
        cs.prof = env.profile;
        const used = drive(arena, .{ .m = &again, .recs = recs, .errctx = env.errctx, .rows_read = &read2 }, cs.parallelSink(), opts.lanes()) catch |e| {
            if (e != error.AggregatePastMemory) return e;
            if (env.profile) |p| p.dropSince(mark);
            return false;
        };
        lanes_used.* = @max(lanes_used.*, used);
        const set = (try mergeParts(arena, cs.parts, plan.aggs)) orelse {
            if (env.profile) |p| p.dropSince(mark);
            return false;
        };
        const groups = try emit(arena, plan, set);
        const counts: []const u64 = @ptrCast(groups.columns[plan.by.len + cut.count_at].data.i64[0..groups.len]);
        const last = try kthLargest(arena, counts, cut.keep);
        const t2 = std.time.Instant.now() catch unreachable;
        if (last > pick.left_max or pick.left_max == 0) {
            if (env.profile) |p| if (cs.top) |top| if (cs.below) |below| try p.graftPulled(top, below);
            try write(env, plan, groups, after, w, stats);
            env.log.log(.info, "top-{d} groups by count: {d} rows of {d} key hash cells of {d} folded, {d} groups", .{ cut.keep, pick.rows, pick.cells, cell_count, set.len });
            if (env.profile) |p| {
                p.path = try msgfmt.allocPrint(arena, "{s} parallel aggregate cut to its top {d} by count, {d} of {d} key hash cells folded ({d} of {d} rows), {d} {s}", .{ m.label(), cut.keep, pick.cells, cell_count, pick.rows, n, m.count(), m.unitName() });
                try p.phase("count the rows of each key hash cell", t1.since(c.t0));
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
        pick = try Pick.atLeast(arena, c.cells, last);
    }
}

/// `set`'s groups as rows, by hash partition.
fn emit(arena: std.mem.Allocator, plan: op.Aggregate, set: op.Aggregate.GroupSet) !Batch {
    const order = try partitionOrder(arena, &set);
    var em = plan;
    em.state = arena;
    return em.emitSets(arena, &.{set}, &.{order});
}

/// The groups `batch` holds through the tail into `w`.
fn write(env: *Env, plan: op.Aggregate, batch: Batch, after: analyze.Chain, w: ast.Write, stats: *Stats) !void {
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
    try std.testing.expectEqual(@as(usize, 3), p.cells);
    try std.testing.expectEqual(@as(u64, 59), p.rows);
    try std.testing.expectEqual(@as(u64, 6), p.left_max);
}

/// A probe fed `hs` in batches of 1000 rows, as a lane's batches come.
fn probeOf(a: std.mem.Allocator, hs: []const u64) !Probe {
    var p = Probe{};
    var i: usize = 0;
    while (i < hs.len and !p.done) : (i += 1000) try p.add(a, hs[i..@min(hs.len, i + 1000)]);
    return p;
}

/// Whether a probe fed `hs` calls for a cut keeping `keep` groups.
fn probeCuts(hs: []const u64, keep: usize) !bool {
    var p = try probeOf(std.testing.allocator, hs);
    defer p.seen.deinit(std.testing.allocator);
    return p.cuts(keep);
}

test "the probe calls a cut only on keys enough for the cells it folds first, still coming past half its sample and not near unique, one key on most rows included" {
    const a = std.testing.allocator;
    var hs = std.ArrayListUnmanaged(u64).empty;
    defer hs.deinit(a);
    for (100..110) |h| try hs.appendNTimes(a, h, 50);
    for (10_000..15_000) |k| try hs.append(a, k);
    try std.testing.expect(try probeCuts(hs.items, 10));
    var p = try probeOf(a, hs.items);
    defer p.seen.deinit(a);
    try std.testing.expectEqual(probe_rows, p.rows);
    hs.clearRetainingCapacity();
    for (0..5000) |i| try hs.append(a, i % 1000);
    try std.testing.expect(!try probeCuts(hs.items, 10));
    hs.clearRetainingCapacity();
    for (0..5000) |k| try hs.append(a, k);
    try std.testing.expect(!try probeCuts(hs.items, 10));
    hs.clearRetainingCapacity();
    try hs.appendNTimes(a, 100, 20);
    for (10_000..10_100) |k| try hs.append(a, k);
    try std.testing.expect(!try probeCuts(hs.items, 1));
    hs.clearRetainingCapacity();
    try hs.appendNTimes(a, 100, 3000);
    for (10_000..12_000) |k| try hs.append(a, k);
    try std.testing.expect(try probeCuts(hs.items, 1));
}
