//! The aggregate's input loop: batches folded into the group tables, partitioned
//! into parts for a parallel combine, and the group sets drained in the end.
//!
//! In spilling mode (`spill.zig`) both folds check the budget before each batch;
//! once frozen they look keys up instead of inserting them, fold the rows they
//! find, and send the rest to `Spill.route`, picked by the hash they already have.

const Aggregate = @import("../aggregate.zig").Aggregate;
const Batch = @import("../../batch.zig").Batch;
const Dense = Aggregate.Dense;
const Direct = Aggregate.Direct;
const BytesStore = Aggregate.BytesStore;
const FixedStore = Aggregate.FixedStore;
const GroupSet = Aggregate.GroupSet;
const GroupStore = Aggregate.GroupStore;
const GroupTable = Aggregate.GroupTable;
const KeyKind = Aggregate.KeyKind;
const Layout = Aggregate.Layout;
const Pairs = @import("pairs.zig").Pairs;
const Rows = @import("kernel.zig").Rows;
const inAggregate = @import("accumulate.zig").inAggregate;
const Taken = @import("accumulate.zig").Taken;
const Value = @import("../../value.zig").Value;
const few_groups = Aggregate.few_groups;
const keyKindOf = Aggregate.keyKindOf;
const keyhash = @import("../../keyhash.zig");
const keytable = @import("../../keytable.zig");
const column = @import("../../column.zig");
const Encoder = keytable.Encoder;
const spill_parts = @import("../spill_parts.zig");
const std = @import("std");
const types = @import("../../../lang/types.zig");

pub fn next(self: *Aggregate, arena: std.mem.Allocator) anyerror!?Batch {
    if (self.space != null and self.by.len != 0 and self.part_state == null) return self.spillNext(arena);
    if (self.done) return null;
    self.done = true;
    const set = try self.drainSet();
    if (self.by.len != 0 and set.len == 0) return self.emitTotals(arena);
    return try self.emitSets(arena, &.{set}, try self.capSel(arena, set));
}

/// Fold the whole child into raw per-group accumulators: the parallelizable half of
/// aggregation, merged across workers by `GroupMerge` and finalized by `emitSets`.
pub fn drainSet(self: *Aggregate) anyerror!GroupSet {
    std.debug.assert(self.part_state == null);
    return (try self.drainImpl())[0];
}

/// As `drainSet`, but one set per radix partition in its own `part_state`
/// allocator, so the merge takes partition `p` from each lane and frees it once folded.
pub fn drainParts(self: *Aggregate) anyerror![]GroupSet {
    std.debug.assert(self.part_state.?.len == fold_parts);
    return self.drainImpl();
}

pub const fold_parts = keytable.parts;

pub const partOf = keytable.partOf;

/// One partition's table and the store it indexes. A serial fold shares one store,
/// so groups keep first-seen order; a lane's partitions each own theirs, indexed by
/// a bounded table of `lane_table` entries (`GroupTable.initBounded`), so a lane
/// probes a table that stays cached and the merge combines the records it repeats.
pub fn FoldPart(comptime Store: type) type {
    return struct {
        table: GroupTable,
        store: *Store,
        alloc: std.mem.Allocator,
    };
}

pub const lane_table = 1 << 10;

/// The tables live in a real allocator, not the arena, so a growing table frees
/// what it outgrew.
pub fn foldParts(self: *Aggregate, comptime Store: type, layout: *const Layout) ![]FoldPart(Store) {
    const parts = try self.state.alloc(FoldPart(Store), fold_parts);
    const tg = self.table_gpa orelse self.gpa;
    var made: usize = 0;
    errdefer for (parts[0..made]) |*p| p.table.deinit();
    if (self.part_state) |ps| {
        for (parts, ps, 0..) |*p, a, i| {
            p.* = .{ .table = try GroupTable.initBounded(tg, lane_table, lane_table), .store = try newIn(a, Store.init(a, self.by.len, layout)), .alloc = a };
            p.store.recs.skew = keytable.RecBlocks.skewOf(i);
            made += 1;
        }
    } else if (self.onto) |o| {
        const st = @field(o.merge.set.store, if (Store == FixedStore) "fixed" else "boxed");
        for (parts) |*p| {
            p.* = .{ .table = try GroupTable.init(tg, 16), .store = st, .alloc = o.merge.alloc };
            made += 1;
        }
        std.mem.swap(GroupTable, &parts[o.part].table, &o.merge.table);
    } else {
        const a = self.state;
        const st = try newIn(a, Store.init(a, self.by.len, layout));
        for (parts) |*p| {
            p.* = .{ .table = try GroupTable.init(tg, 16), .store = st, .alloc = a };
            made += 1;
        }
    }
    return parts;
}

pub fn newIn(a: std.mem.Allocator, v: anytype) !*@TypeOf(v) {
    const p = try a.create(@TypeOf(v));
    p.* = v;
    return p;
}

pub fn foldSets(self: *Aggregate, comptime tag: std.meta.Tag(GroupSet.Store), parts: anytype) ![]GroupSet {
    const kinds = try self.keyKinds();
    const own = self.part_state != null;
    const out = try self.state.alloc(GroupSet, if (own) fold_parts else 1);
    for (out, parts[0..out.len], 0..) |*o, *p, pi| o.* = .{
        .store = @unionInit(GroupSet.Store, @tagName(tag), p.store),
        .len = p.store.len,
        .key_kinds = kinds,
        .table = if (own) &p.table else null,
        .strs = self.strs,
        .pairs = if (own) self.pairs else &.{},
        .part = @intCast(pi),
    };
    if (self.onto) |o| {
        std.mem.swap(GroupTable, &parts[o.part].table, &o.merge.table);
        o.merge.set.len = out[0].len;
    }
    if (!own) for (parts) |*p| p.table.deinit();
    if (!own) try applyPairs(self, .{ .groups = &out[0] }, layoutOf(parts));
    return out;
}

fn layoutOf(parts: anytype) *const Layout {
    return parts[0].store.payload;
}

/// One `Pairs` per DISTINCT aggregate, partitioned as the fold's groups are.
pub fn initPairs(self: *Aggregate, grouped: bool) !void {
    var n: usize = 0;
    for (self.aggs) |a| n += @intFromBool(a.distinct);
    if (n == 0) return;
    const pairs = try self.state.alloc(Pairs, n);
    const allocs: []const std.mem.Allocator = self.part_state orelse &.{self.state};
    var i: usize = 0;
    for (self.aggs, 0..) |a, j| {
        if (!a.distinct) continue;
        pairs[i] = try Pairs.init(self.state, j, a.arg_ty, grouped, fold_parts, allocs, self.table_gpa orelse self.gpa, self.part_state != null, 0, Pairs.orderFree(a.func, a.arg_ty));
        i += 1;
    }
    self.pairs = pairs;
}

/// A serial fold's pairs into its states, partition by partition, their indexes
/// then freed; a lane's stay with its sets for the merge.
pub fn applyPairs(self: *Aggregate, into: Pairs.Into, layout: *const Layout) !void {
    for (self.pairs) |*pp| {
        for (0..pp.parts.len) |p| try pp.apply(p, into, layout, self.state, self.strs);
        pp.deinit();
    }
}

pub fn pairsOf(self: *Aggregate, j: usize) *Pairs {
    for (self.pairs) |*pp| if (pp.j == j) return pp;
    unreachable;
}

pub fn keyKinds(self: *Aggregate) ![]types.TypeKind {
    const kinds = try self.state.alloc(types.TypeKind, self.by.len);
    for (self.by, kinds) |ci, *k| k.* = self.in_schema.fields[ci].ty.kind;
    return kinds;
}

/// Each aggregate's argument over a batch whose rows know their group record
/// (`tails`, null for a row sent to a spill file) and partition (`pidx`), folded
/// one aggregate at a time by its kernel, over the rows it reads anything in (`Taken`),
/// straight from the operands where it has `foldExprRows`.
pub fn foldRows(self: *Aggregate, pull: std.mem.Allocator, all: Batch, layout: *const Layout, all_tails: []const ?[*]u8, parts: anytype, all_pidx: []const u8) !void {
    var allocs: [fold_parts]std.mem.Allocator = undefined;
    const per_part = self.part_state != null;
    if (per_part) for (parts, 0..) |*p, i| {
        allocs[i] = p.alloc;
    };
    for (self.aggs, 0..) |given, j| {
        const k = layout.kernels[j];
        const t = (try Taken.of(pull, given, all)) orelse Taken{ .agg = given, .batch = all, .sel = null };
        if (t.batch.len == 0) continue;
        const agg = t.agg;
        const b = t.batch;
        const tails = try t.at(pull, ?[*]u8, all_tails);
        const pidx = if (all_pidx.len == 0) all_pidx else try t.at(pull, u8, all_pidx);
        if (agg.distinct) {
            try self.pairsOf(j).add(pull, try self.argColumn(pull, agg, agg.arg.?, b), b.len, .{ .tails = tails, .pidx = pidx, .layout = layout }, self.interner());
            continue;
        }
        var cx = layout.ctx(j, if (self.onto) |o| o.merge.alloc else self.state);
        cx.scratch = pull;
        const rows = Rows{ .cx = cx, .allocs = if (per_part) &allocs else &.{}, .pidx = pidx };
        if (agg.arg) |e| if (k.foldExprRows) |fx| if (fx(tails, layout.offs[j], e, b, rows) catch |err| return inAggregate(self, err)) continue;
        const col = if (agg.arg) |e| try self.argColumn(pull, agg, e, b) else null;
        try k.foldRows(tails, layout.offs[j], col, rows);
    }
}

/// The fold's side of `keytable.probe`: each row's group record and partition noted,
/// a new group given its ordinal, and once frozen a row of an absent key marked for
/// its spill file.
fn Fold(comptime Store: type) type {
    return struct {
        self: *Aggregate,
        parts: []FoldPart(Store),
        layout: *const Layout,
        tails: []?[*]u8,
        pidx: []u8,
        dest: []u8,
        frozen: bool,
        direct: ?*Direct = null,
        nspill: usize = 0,

        pub inline fn table(c: *@This(), h: u64) *GroupTable {
            return &c.parts[partOf(h)].table;
        }

        pub inline fn store(c: *@This(), h: u64) *Store {
            return c.parts[partOf(h)].store;
        }

        pub inline fn early(c: *@This(), r: usize, key: anytype) keytable.Early {
            if (Store != FixedStore) return .probe;
            if (c.direct) |dr| if (dr.find(key)) |got| {
                c.tails[r] = got.tail;
                c.pidx[r] = got.part;
                return .done;
            };
            return if (c.frozen and c.dest[r] != spill_parts.keep) .miss else .probe;
        }

        pub inline fn hit(c: *@This(), r: usize, h: u64, key: anytype, x: keytable.Hit(Store)) !void {
            const pi: u8 = @intCast(partOf(h));
            if (!x.found) c.layout.setOrd(x.rec.tail, x.slot);
            c.tails[r] = x.rec.tail;
            c.pidx[r] = pi;
            if (Store == FixedStore and !c.frozen) if (c.direct) |dr| dr.note(key, x.rec.tail, pi);
        }

        pub inline fn miss(c: *@This(), r: usize, h: u64) !void {
            c.dest[r] = c.self.destOf(h);
            c.nspill += 1;
        }
    };
}

/// Error-path cleanups, out of line so each exit of the folds below calls them
/// instead of carrying its own copy.
pub noinline fn dropTables(parts: anytype) void {
    for (parts) |*p| p.table.deinit();
}

pub noinline fn dropPairs(pairs: []Pairs) void {
    for (pairs) |*pp| pp.deinit();
}

noinline fn freeArena(a: *std.heap.ArenaAllocator) void {
    a.deinit();
}

/// Whether a lane's fold takes only partition 0's rows (`Aggregate.First`).
fn firstOnly(self: *const Aggregate) bool {
    const f = self.first orelse return false;
    return self.part_state != null and f.certain.load(.monotonic);
}

/// `b`'s rows of partition 0, placed by `Encoder.hashes` before their strings are
/// interned, each column's text written out and its dictionary view dropped: interning
/// a chunk's whole dictionary for a sixty-fourth of its rows was most of the fold.
fn firstRows(pull: std.mem.Allocator, enc: Encoder, b: Batch) !Batch {
    const hs = try pull.alloc(u64, b.len);
    try enc.hashes(pull, b.columns, b.len, hs);
    const keep = try pull.alloc(bool, b.len);
    var kept: usize = 0;
    for (hs, keep) |h, *k| {
        k.* = partOf(h) == 0;
        kept += @intFromBool(k.*);
    }
    const cols = try pull.alloc(column.Column, b.columns.len);
    try column.gatherColumns(pull, b.columns, cols, keep, kept);
    for (cols) |*c| if (c.dict != null) {
        c.* = try column.spell(pull, c.*);
        c.dict = null;
    };
    return .{ .schema = b.schema, .columns = cols, .len = kept };
}

/// A lane's partition-0 table holding `First.need` keys makes partition 0 enough.
fn noteFirst(self: *const Aggregate, parts: anytype) void {
    const f = self.first orelse return;
    if (self.part_state == null or f.certain.load(.monotonic)) return;
    if (parts[0].table.len >= f.need) f.certain.store(true, .monotonic);
}

/// Whether a row of `tails` has no record yet. Few groups are soon all in the direct
/// array, and their rows then need no hash.
fn unplaced(tails: []const ?[*]u8) bool {
    var n: usize = 0;
    for (tails) |t| n += @intFromBool(t == null);
    return n > 0;
}

/// Fold with raw fixed-width keys. Floats group by number, not bits, as everywhere
/// else (-0.0 split from 0.0 before). Below `few_groups` rows go in arrival order;
/// past it a batch is walked a partition at a time so probes share a table. Rows whose
/// key is the row before's take its group unprobed, where many are (`Encoded.repeats`),
/// and so do those of one whole-number key whose values lie close together (`Dense`); a
/// fold that opened such a window sets no rows aside, its groups counted in it.
pub fn drainFixed(self: *Aggregate, kinds: []const KeyKind, counts_only: bool) anyerror![]GroupSet {
    var scratch = std.heap.ArenaAllocator.init(self.gpa);
    defer freeArena(&scratch);
    const pull = scratch.allocator();

    const layout = try newIn(self.state, try Layout.init(self.state, self.aggs));
    if (self.onto) |o| if (std.mem.indexOfScalar(KeyKind, kinds, .strk) != null) {
        const enc = try Encoder.init(self.state, self.by, kinds);
        try o.merge.keysAsBytes();
        const b = try self.pull(pull) orelse return &.{};
        return drainBytes(self, enc, layout, try partsOnto(self, o), &scratch, b, counts_only);
    };
    const parts = try self.foldParts(FixedStore, layout);
    var moved = false;
    errdefer if (!moved) dropTables(parts);
    try initPairs(self, true);
    errdefer if (!moved) dropPairs(self.pairs);
    var direct: ?Direct = if (Direct.serves(kinds) and self.onto == null) try Direct.init(self.gpa, kinds.len) else null;
    defer if (direct) |d| d.deinit(self.gpa);
    var dense: ?Dense = if (self.common == null and self.window > 0 and self.first == null and Dense.serves(kinds, layout)) .init(self.gpa, layout, self.window) else null;
    defer if (dense) |*d| d.deinit();
    const enc = try Encoder.init(self.state, self.by, kinds);
    var text = NewText.init(kinds);
    const aside = if (self.cold) |c| if (self.common != null or (text.on and !c.at_once)) null else c else null;

    var opened = false;
    var folded: usize = 0;
    var left: ?Batch = null;
    while (left orelse try self.pull(pull)) |got| {
        if (left == null) {
            if (self.seen) |sn| try sn.f(sn.ctx, got);
            if (self.past) |p| try p.check();
            if (self.pour) |p| if (p.due(p.ctx)) {
                if (dense) |*d| try d.spread(parts);
                dense = null;
                opened = false;
                if (aside) |c| try c.close(pull, enc);
                try handOver(self, .fixed, parts);
                if (direct) |*d| d.forget();
            };
        }
        if (aside) |c| if (c.at_once and folded == 0 and !c.on and left == null) try c.judge(pull, enc, got);
        if (aside) |c| if (!opened) if (try setAside(c, parts, pull, enc, got)) {
            _ = scratch.reset(.retain_capacity);
            continue;
        };
        const head = if (left == null) text.firstOf(got) else 0;
        const b_in = if (head > 0) try got.slice(pull, 0, head) else if (self.common) |w| blk: {
            if (!try w.ready(got.len)) break :blk got;
            const e = try enc.encode(pull, got.columns, got.len, self.interner(), false);
            break :blk try w.fold(self, pull, e, got, counts_only) orelse {
                _ = scratch.reset(.retain_capacity);
                continue;
            };
        } else got;
        left = if (head > 0) try got.slice(pull, head, got.len - head) else null;
        const frozen = self.overBudget(parts);
        if (frozen) if (dense) |*d| {
            try d.spread(parts);
            dense = null;
        };
        if (!frozen and text.most(self, enc, got)) {
            const held = try partsByBytes(self, parts);
            moved = true;
            if (self.cold) |c| {
                c.seen += folded;
                if (c.sketch) |sk| sk.meets(folded);
            }
            return drainBytes(self, enc, layout, held, &scratch, got, counts_only);
        }
        const first = firstOnly(self);
        const b = if (first) try firstRows(pull, enc, b_in) else b_in;
        const e = try text.encode(self, enc, pull, b, frozen);
        const tails = try pull.alloc(?[*]u8, b.len);
        const pidx = try pull.alloc(u8, b.len);
        const dest: []u8 = if (frozen) try pull.alloc(u8, b.len) else &.{};
        @memset(tails, null);
        @memset(dest, spill_parts.keep);
        for (e.absent, 0..) |x, r| if (x) {
            dest[r] = 0;
        };
        const near = if (dense) |*d| try d.hits(e, tails, pidx) else true;
        if (dense) |d| opened = opened or d.width > 0;
        if (direct) |*d| if (dense == null or dense.?.width == 0) d.hits(e, tails, pidx);
        if (unplaced(tails)) {
            const hashes = try pull.alloc(u64, b.len);
            const again = try e.repeats(pull, b.len);
            if (again.len > 0) {
                for (hashes, tails, again, 0..) |*h, t, a, r| h.* = if (t != null or a) 0 else e.hash(r);
            } else for (hashes, tails, 0..) |*h, t, r| h.* = if (t != null) 0 else e.hash(r);

            var groups: usize = 0;
            if (self.part_state == null) groups = parts[0].store.len else for (parts) |*pp| {
                groups += pp.store.len;
            }
            const live = try pull.alloc(u32, b.len);
            var m: usize = 0;
            for (tails, 0..) |t, r| if (t == null and (again.len == 0 or !again[r]) and (!first or partOf(hashes[r]) == 0)) {
                live[m] = @intCast(r);
                m += 1;
            };
            const by_part = groups >= few_groups and self.onto == null;
            const pof = try pull.alloc(u8, m);
            for (pof, live[0..m]) |*p, r| p.* = if (by_part) @intCast(partOf(hashes[r])) else 0;
            const runs = try keytable.Runs(i64).init(pull, if (by_part) fold_parts else 1, e.nk, pof, live[0..m], hashes, e.keys, e.masks);

            var fold = Fold(FixedStore){ .self = self, .parts = parts, .layout = layout, .tails = tails, .pidx = pidx, .dest = dest, .frozen = frozen, .direct = if (direct) |*d| d else null };
            try keytable.probe(FixedStore, .alias, &runs, 0, m, &fold);
            for (again, 0..) |a, r| if (a) {
                tails[r] = tails[r - 1];
                pidx[r] = pidx[r - 1];
                if (dest.len > 0) dest[r] = dest[r - 1];
            };

            if (fold.nspill > 0) try self.spill.?.route(self, pull, b, dest);
        }
        if (counts_only) countRows(tails[0..b.len], self.aggs.len) else try foldRows(self, pull, b, layout, tails[0..b.len], parts, pidx[0..b.len]);
        folded += b_in.len;
        noteFirst(self, parts);
        if (!near) {
            try dense.?.spread(parts);
            dense = null;
        }
        if (left == null) _ = scratch.reset(.retain_capacity);
    }
    if (dense) |*d| try d.spread(parts);
    if (aside) |c| try c.finish(pull, enc);
    return self.foldSets(.fixed, parts);
}

/// Gives what a lane's fold holds to its `pour`, counted as rows it gave, and starts
/// `parts` again from nothing.
fn handOver(self: *Aggregate, comptime tag: std.meta.Tag(GroupSet.Store), parts: anytype) !void {
    const p = self.pour.?;
    var sets: [fold_parts]GroupSet = undefined;
    const kinds = try self.keyKinds();
    for (&sets, parts, 0..) |*s, *o, pi| s.* = .{
        .store = @unionInit(GroupSet.Store, @tagName(tag), o.store),
        .len = o.store.len,
        .key_kinds = kinds,
        .strs = self.strs,
        .part = @intCast(pi),
    };
    const layout = layoutOf(parts);
    for (&sets) |*s| self.stats.rows += s.len;
    if (self.cold) |c| self.stats.rows += c.total();
    try p.f(p.ctx, &sets);
    for (parts, 0..) |*o, pi| {
        if (o.table.lazy == 0) o.table.clear();
        o.store = try newIn(o.alloc, if (tag == .fixed) FixedStore.init(o.alloc, self.by.len, layout) else BytesStore.init(o.alloc, layout));
        o.store.recs.skew = keytable.RecBlocks.skewOf(pi);
    }
}

/// The text a fold interned lately, and the strings among it met first: past `window`
/// strings most of them new, and new ones for a good share of the rows, the keys go on as
/// bytes (`drainBytes`), and so do those of every fold after it over the same `StrTable`.
/// Interning text that hardly repeats looks each string up once in a table the lanes share,
/// and keeps it there, to save looking it up again. A dictionary's strings are interned
/// once a chunk, however many rows hold them, so they are told from the chunk's rows once
/// all of these are folded.
const NewText = struct {
    on: bool,
    cells: usize = 0,
    fresh: usize = 0,
    rows: usize = 0,
    coded: bool = false,

    /// Fewer in a test, so that a small fold changes over too.
    const window = if (@import("builtin").is_test) 1 << 8 else 1 << 14;
    /// The rows that a new string each time would be a good share of.
    const share = 4;

    fn init(kinds: []const KeyKind) NewText {
        return .{ .on = std.mem.indexOfScalar(KeyKind, kinds, .strk) != null };
    }

    /// The rows of a large batch to look at before the rest of it is folded, none for
    /// a batch taken whole.
    fn firstOf(n: *const NewText, b: Batch) usize {
        return if (n.on and b.len > 2 * window) window else 0;
    }

    /// Encodes `b`'s keys, counting its text.
    fn encode(n: *NewText, self: *Aggregate, enc: Encoder, a: std.mem.Allocator, b: Batch, frozen: bool) !keytable.Encoded {
        if (!n.on) return enc.encode(a, b.columns, b.len, self.interner(), frozen);
        var known: usize = self.str_cache.map.count();
        for (enc.cols, enc.kinds, enc.memo) |ci, k, m| if (k == .strk) {
            if (b.columns[ci].dict) |d| {
                if (d.id == 0) known += d.values.len else if (d.id != m.id) {
                    n.cells += d.values.len;
                    n.coded = true;
                }
            } else n.cells += b.len;
        };
        n.rows += b.len;
        const cells = n.cells;
        const e = try enc.encode(a, b.columns, b.len, self.interner(), frozen);
        n.fresh = if (self.str_cache.off) cells else n.fresh + (self.str_cache.map.count() -| known);
        return e;
    }

    /// Whether the keys go on as bytes from `b` on.
    fn most(n: *NewText, self: *Aggregate, enc: Encoder, b: Batch) bool {
        if (!n.on) return false;
        const strs = self.strs orelse return false;
        if (strs.hardly_repeats.load(.monotonic)) return true;
        if (n.cells < window or (n.coded and !begins(enc, b))) return false;
        const new = n.fresh * 2 > n.cells and n.fresh * share > n.rows;
        n.* = .{ .on = true };
        if (new) strs.hardly_repeats.store(true, .monotonic);
        return new;
    }

    /// Whether `b` comes with a dictionary not met before.
    fn begins(enc: Encoder, b: Batch) bool {
        return for (enc.cols, enc.kinds, enc.memo) |ci, k, m| {
            if (k == .strk) if (b.columns[ci].dict) |d| if (d.id != 0 and d.id != m.id) break true;
        } else false;
    }
};

/// `parts` with their keys as bytes, under the same tables, which are theirs now.
fn partsByBytes(self: *Aggregate, parts: []const FoldPart(FixedStore)) ![]FoldPart(BytesStore) {
    const kinds = try self.keyKinds();
    const out = try self.state.alloc(FoldPart(BytesStore), parts.len);
    var one: ?*BytesStore = null;
    for (out, parts) |*o, p| {
        const st = one orelse try keytable.byBytes(Layout, p.alloc, p.store, kinds, self.strs);
        if (self.part_state == null) one = st;
        o.* = .{ .table = p.table, .store = st, .alloc = p.alloc };
    }
    return out;
}

/// The partitions of a fold into the groups `o` holds by bytes, which has its table.
fn partsOnto(self: *Aggregate, o: @import("cold.zig").Onto) ![]FoldPart(BytesStore) {
    const parts = try self.state.alloc(FoldPart(BytesStore), fold_parts);
    var made: usize = 0;
    errdefer dropTables(parts[0..made]);
    for (parts) |*p| {
        p.* = .{ .table = try GroupTable.init(self.gpa, 16), .store = o.merge.set.store.bytes, .alloc = o.merge.alloc };
        made += 1;
    }
    std.mem.swap(GroupTable, &parts[o.part].table, &o.merge.table);
    return parts;
}

/// Whether the rows of `b` went to `c`, which where it takes all or none was told before.
fn setAside(c: *Aggregate.Cold, parts: anytype, pull: std.mem.Allocator, enc: Encoder, b: Batch) !bool {
    var made: usize = 0;
    if (c.sketch) |s| s.meets(b.len);
    if (c.at_once and !c.on) return false;
    if (!c.on) for (parts) |*p| {
        made += p.store.len;
    };
    if (c.takes(made)) {
        try c.add(pull, enc, b);
        return true;
    }
    c.seen += b.len;
    return false;
}

/// The rest of `drainFixed` from batch `b0` on, the keys kept as bytes (`KeyBytes`)
/// under the hash of their words, so a partition holds the same keys either way.
pub fn drainBytes(self: *Aggregate, enc: Encoder, layout: *const Layout, parts: []FoldPart(BytesStore), scratch: *std.heap.ArenaAllocator, b0: Batch, counts_only: bool) anyerror![]GroupSet {
    errdefer dropTables(parts);
    errdefer dropPairs(self.pairs);
    const pull = scratch.allocator();
    var at: ?Batch = b0;
    while (at) |b| : (at = try nextOf(self, scratch)) {
        if (self.pour) |p| if (p.due(p.ctx)) {
            if (self.cold) |c| try c.close(pull, enc);
            try handOver(self, .bytes, parts);
        };
        if (self.cold) |c| if (try setAside(c, parts, pull, enc, b)) continue;
        const frozen = self.overBudget(parts);
        const first = firstOnly(self);
        const hashes = try pull.alloc(u64, b.len);
        try enc.hashes(pull, b.columns, b.len, hashes);
        const tails = try pull.alloc(?[*]u8, b.len);
        const pidx = try pull.alloc(u8, b.len);
        const dest: []u8 = if (frozen) try pull.alloc(u8, b.len) else &.{};
        @memset(tails, null);
        @memset(dest, spill_parts.keep);

        var ends = [_]u32{0} ** (fold_parts + 1);
        for (hashes) |h| ends[partOf(h) + 1] += 1;
        for (1..ends.len) |p| ends[p] += ends[p - 1];
        const m = if (first) ends[1] else b.len;
        const rows = try pull.alloc(u32, m);
        for (hashes, 0..) |h, r| {
            const p = partOf(h);
            if (first and p != 0) continue;
            rows[ends[p]] = @intCast(r);
            ends[p] += 1;
        }
        const keys = try keytable.KeyBytes.encode(pull, b.columns, self.by, rows, m);

        var fold = Fold(BytesStore){ .self = self, .parts = parts, .layout = layout, .tails = tails, .pidx = pidx, .dest = dest, .frozen = frozen };
        try keytable.probe(BytesStore, .dupe, &keytable.ByteRows{ .keys = keys, .hashes = hashes, .rows = rows }, 0, m, &fold);
        if (fold.nspill > 0) try self.spill.?.route(self, pull, b, dest);
        if (counts_only) countRows(tails, self.aggs.len) else try foldRows(self, pull, b, layout, tails, parts, pidx);
        noteFirst(self, parts);
    }
    if (self.cold) |c| try c.finish(pull, enc);
    return self.foldSets(.bytes, parts);
}

/// The child's next batch, on a `scratch` the last one is done with.
fn nextOf(self: *Aggregate, scratch: *std.heap.ArenaAllocator) !?Batch {
    _ = scratch.reset(.retain_capacity);
    const b = try self.pull(scratch.allocator()) orelse return null;
    if (self.seen) |sn| try sn.f(sn.ctx, b);
    if (self.past) |p| try p.check();
    return b;
}

/// Whether every one of `aggs` counts the rows, and nothing else.
pub fn countsOnly(aggs: []const Aggregate.Agg) bool {
    return for (aggs) |a| {
        if (a.func != .count or a.arg != null or a.distinct) break false;
    } else true;
}

/// A row counted in each of its group's `n` counts, all its accumulators are.
pub fn countRows(tails: []const ?[*]u8, n: usize) void {
    for (tails) |t| {
        const cs: [*]i64 = @ptrCast(@alignCast(t orelse continue));
        for (cs[0..n]) |*c| c.* += 1;
    }
}

/// Fold with boxed keys: each row's keys boxed once, the batch hashed then probed
/// behind a prefetch, each argument evaluated once per batch, rows walked by partition.
pub fn drainImpl(self: *Aggregate) anyerror![]GroupSet {
    var scratch = std.heap.ArenaAllocator.init(self.gpa);
    defer freeArena(&scratch);
    const pull = scratch.allocator();

    if (self.by.len != 0 and self.by.len <= keyhash.max_fixed_keys) fixed: {
        const kinds = try self.state.alloc(KeyKind, self.by.len);
        for (self.by, kinds) |ci, *k| k.* = keyKindOf(self.in_schema.fields[ci].ty.kind) orelse break :fixed;
        return self.drainFixed(kinds, countsOnly(self.aggs));
    }

    if (self.by.len == 0) {
        const layout = try newIn(self.state, try Layout.init(self.state, self.aggs));
        const tail = try self.state.alignedAlloc(u8, .of(Value), @max(layout.size, 1));
        layout.clear(tail.ptr);
        try initPairs(self, false);
        errdefer dropPairs(self.pairs);
        while (try self.pull(pull)) |b| {
            if (self.seen) |sn| try sn.f(sn.ctx, b);
            if (self.past) |p| try p.check();
            if (b.len != 0) try self.foldSingle(pull, b, layout, tail.ptr);
            _ = scratch.reset(.retain_capacity);
        }
        const one = try self.state.alloc(GroupSet, 1);
        one[0] = .{ .store = .{ .single = try newIn(self.state, GroupSet.Single{ .layout = layout, .tail = tail.ptr }) }, .len = 1, .key_kinds = &.{}, .strs = self.strs };
        if (self.part_state == null) try applyPairs(self, .{ .one = tail.ptr }, layout) else one[0].pairs = self.pairs;
        return one;
    }

    const layout = try newIn(self.state, try Layout.init(self.state, self.aggs));
    const parts = try self.foldParts(GroupStore, layout);
    errdefer dropTables(parts);
    try initPairs(self, true);
    errdefer dropPairs(self.pairs);
    while (try self.pull(pull)) |b| {
        if (self.seen) |sn| try sn.f(sn.ctx, b);
        if (self.past) |p| try p.check();
        const frozen = self.overBudget(parts);
        const nk = self.by.len;
        const probes = try pull.alloc(Value, b.len * nk);
        const hashes = try pull.alloc(u64, b.len);
        const dest: []u8 = if (frozen) try pull.alloc(u8, b.len) else &.{};
        @memset(dest, spill_parts.keep);
        keytable.hashBatch(b.columns, self.by, b.len, probes, hashes);

        const tails = try pull.alloc(?[*]u8, b.len);
        const pidx = try pull.alloc(u8, b.len);
        @memset(tails, null);

        const first = firstOnly(self);
        const pof = try pull.alloc(u8, b.len);
        const all = try pull.alloc(u32, b.len);
        var m: usize = 0;
        for (hashes, 0..) |h, i| {
            const p: u8 = @intCast(partOf(h));
            if (first and p != 0) continue;
            pof[m] = p;
            all[m] = @intCast(i);
            m += 1;
        }
        const runs = try keytable.Runs(Value).init(pull, fold_parts, nk, pof[0..m], all[0..m], hashes, probes, &.{});

        var fold = Fold(GroupStore){ .self = self, .parts = parts, .layout = layout, .tails = tails, .pidx = pidx, .dest = dest, .frozen = frozen };
        try keytable.probe(GroupStore, .canon, &runs, 0, m, &fold);
        if (fold.nspill > 0) try self.spill.?.route(self, pull, b, dest);
        try foldRows(self, pull, b, layout, tails, parts, pidx);
        noteFirst(self, parts);
        _ = scratch.reset(.retain_capacity);
    }
    return self.foldSets(.boxed, parts);
}
