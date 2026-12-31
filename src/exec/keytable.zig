//! The key table every hash operator shares: keys encoded column at a time into
//! fixed words under `keyhash`'s rules (`Encoder`, strings through an `Interner`),
//! one hash over them (`fixedHash`), a salted `u32` slot table (`GroupTable`) over
//! records in blocks (`FixedStore` for fixed-width keys, `GroupStore` for boxed
//! ones), each record's tail a payload `P` with a `size` and a `clear`: an
//! aggregate's states, or nothing for a set of keys. A direct table serves small
//! integer keys. `GroupTable.find` probes without inserting, for a table frozen by
//! spilling. `probe` is the one probe-or-insert loop over a batch's keys; an operator
//! supplies only what a row does once its key is found, made or missed.

const Decimal = @import("value.zig").Decimal;
const Value = @import("value.zig").Value;
const decimal = @import("../base/decimal.zig");
const column = @import("column.zig");
const pagecache = @import("pagecache.zig");
const keyhash = @import("keyhash.zig");
const driver = @import("driver.zig");
const textconv = @import("textconv.zig");
const types = @import("../lang/types.zig");
const std = @import("std");
const platform = @import("../base/platform.zig");
const stats = @import("build_options").stats;

pub const prefetch_ahead = 8;

/// What a `-Dstats` build counts, per table and then in all: lookups, slots probed
/// past the first, salt matches on another key, inserts, rehashes and the entries
/// they moved, items laid out in partition runs, and a bounded table's clears and
/// the keys it took as new without probing.
pub const Count = enum { lookups, steps, false_hits, inserts, rehashes, moved, scattered, clears, skipped };

const ncounts = if (stats) @typeInfo(Count).@"enum".fields.len else 0;
const Counters = [ncounts]platform.Atomic(u64);
var totals: Counters = [_]platform.Atomic(u64){.init(0)} ** ncounts;

inline fn tally(counters: *const Counters, comptime c: Count, n: u64) void {
    if (stats) _ = @constCast(&counters[@intFromEnum(c)]).fetchAdd(n, .monotonic);
}

/// The totals of every table freed so far, one line, in a `-Dstats` build.
pub fn report(w: *std.Io.Writer) !void {
    if (!stats) return;
    var v: [ncounts]u64 = undefined;
    for (&v, &totals) |*x, *t| x.* = t.load(.monotonic);
    const lookups: f64 = @floatFromInt(@max(v[@intFromEnum(Count.lookups)], 1));
    try w.print("key tables: {d} lookups, {d:.3} extra slots and {d:.3} false salt hits a lookup, {d} inserts, {d} rehashes moving {d} entries, {d} items laid out in runs, {d} clears, {d} keys taken unprobed\n", .{
        v[@intFromEnum(Count.lookups)],
        @as(f64, @floatFromInt(v[@intFromEnum(Count.steps)])) / lookups,
        @as(f64, @floatFromInt(v[@intFromEnum(Count.false_hits)])) / lookups,
        v[@intFromEnum(Count.inserts)],
        v[@intFromEnum(Count.rehashes)],
        v[@intFromEnum(Count.moved)],
        v[@intFromEnum(Count.scattered)],
        v[@intFromEnum(Count.clears)],
        v[@intFromEnum(Count.skipped)],
    });
}

/// A direct array for up to `max_keys` small-range keys: each key word, less its
/// `base`, takes `bits` bits of the slot (all 14 for one key, 7 each for two), so a
/// row finds its record at `recs[slot]` with no hashing. A key's `base` is its
/// smallest word in the first batch, so a range starting anywhere sits wholly inside;
/// a row past any key's range, or with a NULL key, is probed as before. Two string
/// keys (TPC-H Q1's flags, interned to small ids) skip the hash table this way.
pub const Direct = struct {
    recs: []?[*]u8,
    parts: []u8,
    nk: usize,
    bits: u6,
    base: [max_keys]i64 = undefined,
    primed: bool = false,

    pub const len = 1 << 14;
    pub const max_keys = 4;

    pub fn init(gpa: std.mem.Allocator, nk: usize) !Direct {
        std.debug.assert(nk >= 1 and nk <= max_keys);
        const recs = try gpa.alloc(?[*]u8, len);
        @memset(recs, null);
        return .{ .recs = recs, .parts = try gpa.alloc(u8, len), .nk = nk, .bits = @intCast(14 / nk) };
    }

    pub fn deinit(self: Direct, gpa: std.mem.Allocator) void {
        gpa.free(self.recs);
        gpa.free(self.parts);
    }

    /// Forgets every record, as their memory goes, keeping each key's `base`.
    pub fn forget(self: *Direct) void {
        @memset(self.recs, null);
    }

    /// Whether `keys` (one word a row a key, of kinds this array serves) can use one.
    /// A float's word is its bits, never a small range; a lone BOOLEAN has two groups.
    pub fn serves(kinds: []const keyhash.KeyKind) bool {
        if (kinds.len == 0 or kinds.len > max_keys) return false;
        for (kinds) |k| if (k == .f64k) return false;
        return kinds.len > 1 or kinds[0] != .boolk;
    }

    inline fn slot(self: *const Direct, keys: []const i64, m: u64) ?usize {
        if (m != 0) return null;
        const span: i64 = @as(i64, 1) << self.bits;
        var at: usize = 0;
        for (keys[0..self.nk], self.base[0..self.nk]) |k, b| {
            const off = k -% b;
            if (off < 0 or off >= span) return null;
            at = (at << @intCast(self.bits)) | @as(usize, @intCast(off));
        }
        return at;
    }

    /// Sets each key's `base` from the first batch seen.
    pub fn prime(self: *Direct, e: Encoded) void {
        if (self.primed) return;
        self.primed = true;
        var lo: [max_keys]i64 = @splat(std.math.maxInt(i64));
        const rows = e.keys.len / self.nk;
        for (0..rows) |r| if (e.mask(r) == 0) {
            for (e.keys[r * self.nk ..][0..self.nk], lo[0..self.nk]) |k, *l| l.* = @min(l.*, k);
        };
        for (lo[0..self.nk], self.base[0..self.nk]) |l, *b| b.* = if (l == std.math.maxInt(i64)) 0 else l;
    }

    /// The rows whose key the array does not hold, in order, after one tight pass.
    pub fn misses(self: *Direct, e: Encoded, a: std.mem.Allocator) ![]u32 {
        self.prime(e);
        const rows = e.keys.len / self.nk;
        const out = try a.alloc(u32, rows);
        var n: usize = 0;
        for (0..rows) |r| {
            const held = if (self.slot(e.keys[r * self.nk ..][0..self.nk], e.mask(r))) |i| self.recs[i] != null else false;
            out[n] = @intCast(r);
            n += @intFromBool(!held);
        }
        return out[0..n];
    }

    /// `key`'s record, when the array holds it.
    pub inline fn lookup(self: *const Direct, key: FixedKey) ?[*]u8 {
        return self.recs[self.slot(key.vals, key.mask) orelse return null];
    }

    /// `key`'s record and partition, when the array holds it.
    pub inline fn find(self: *const Direct, key: FixedKey) ?struct { tail: [*]u8, part: u8 } {
        const i = self.slot(key.vals, key.mask) orelse return null;
        return .{ .tail = self.recs[i] orelse return null, .part = self.parts[i] };
    }

    /// The record and partition of each row whose key the array holds.
    pub fn hits(self: *Direct, e: Encoded, tails: []?[*]u8, pidx: []u8) void {
        self.prime(e);
        switch (self.nk) {
            inline 1...max_keys => |nk| self.hitsOf(nk, e, tails, pidx),
            else => unreachable,
        }
    }

    /// `hits` for `nk` keys, over a copy of the array's description: what it writes may
    /// lie anywhere, so read in place that would be read again for every row.
    fn hitsOf(self: *const Direct, comptime nk: usize, e: Encoded, tails: []?[*]u8, pidx: []u8) void {
        var d = self.*;
        d.nk = nk;
        d.bits = 14 / nk;
        for (tails, pidx, 0..) |*t, *pi, r| {
            const i = d.slot(e.keys[r * nk ..][0..nk], e.mask(r)) orelse continue;
            t.* = d.recs[i] orelse continue;
            pi.* = d.parts[i];
        }
    }

    /// Notes `key`'s record, when its key falls in the array's range: none before the first
    /// batch `hits` sees sets each key's `base`, by which it would be found for another key.
    pub fn note(self: *Direct, key: FixedKey, tail: [*]u8, part: u8) void {
        if (!self.primed) return;
        const i = self.slot(key.vals, key.mask) orelse return;
        self.recs[i] = tail;
        self.parts[i] = part;
    }
};

pub const few_groups = 1 << 12;

/// The radix partitions every parallel build and merge splits keys into, by the top
/// bits of the key hash (a table's bucket takes the bottom bits, its salt bits 32-37).
pub const parts = 64;
pub const part_shift = 58;

pub inline fn partOf(h: u64) usize {
    return @intCast(h >> part_shift);
}

/// A batch's items laid out by radix partition, input order within one: partition
/// `p` holds `starts[p]` to `starts[p + 1]`, each item's row, hash, key words and null
/// mask copied there, so a walk over a partition reads all of them in order, not
/// through an index of row numbers. Item `i` is row `rows_in[i]` (row `i`, and no row
/// kept, when `rows_in` is empty), in partition `pof[i]`; the hashes, keys and masks
/// given are by row, `nk` key words a row, and no masks means no NULL. With one
/// partition nothing is copied: the accessors read the given arrays through the rows.
pub fn Runs(comptime K: type) type {
    return struct {
        starts: []const u32,
        rows: []const u32,
        hashes: []const u64,
        keys: []const K,
        masks: []const u64,
        nk: usize,
        laid: bool,

        /// The given arrays read in place, item `d` being row `rows[d]` (row `d` when
        /// `rows` is empty), with no partitions.
        pub fn over(nk: usize, rows: []const u32, hashes: []const u64, keys: []const K, masks: []const u64) @This() {
            return .{ .starts = &.{}, .rows = rows, .hashes = hashes, .keys = keys, .masks = masks, .nk = nk, .laid = false };
        }

        pub fn init(a: std.mem.Allocator, nparts: usize, nk: usize, pof: []const u8, rows_in: []const u32, hashes_in: []const u64, keys_in: []const K, masks_in: []const u64) !@This() {
            const m = pof.len;
            const starts = try a.alloc(u32, nparts + 1);
            if (nparts == 1) {
                starts[0] = 0;
                starts[1] = @intCast(m);
                return .{ .starts = starts, .rows = rows_in, .hashes = hashes_in, .keys = keys_in, .masks = masks_in, .nk = nk, .laid = false };
            }
            const rows = try a.alloc(u32, if (rows_in.len == 0) 0 else m);
            const hashes = try a.alloc(u64, m);
            const keys = try a.alloc(K, m * nk);
            const masks = try a.alloc(u64, if (masks_in.len == 0) 0 else m);
            @memset(starts, 0);
            for (pof) |p| starts[p + 1] += 1;
            for (1..starts.len) |ci| starts[ci] += starts[ci - 1];
            tally(&totals, .scattered, m);
            var at: [parts]u32 = undefined;
            @memcpy(at[0..nparts], starts[0..nparts]);
            for (pof, 0..) |p, i| {
                const d = at[p];
                at[p] += 1;
                const r = if (rows_in.len == 0) i else rows_in[i];
                if (rows.len > 0) rows[d] = @intCast(r);
                hashes[d] = hashes_in[r];
                for (0..nk) |w| keys[d * nk + w] = keys_in[r * nk + w];
                if (masks.len > 0) masks[d] = masks_in[r];
            }
            return .{ .starts = starts, .rows = rows, .hashes = hashes, .keys = keys, .masks = masks, .nk = nk, .laid = true };
        }

        pub inline fn row(self: @This(), d: usize) usize {
            return if (self.rows.len == 0) d else self.rows[d];
        }

        inline fn slot(self: @This(), d: usize) usize {
            return if (self.laid) d else self.row(d);
        }

        pub inline fn hash(self: @This(), d: usize) u64 {
            return self.hashes[self.slot(d)];
        }

        pub inline fn mask(self: @This(), d: usize) u64 {
            return if (self.masks.len == 0) 0 else self.masks[self.slot(d)];
        }

        pub inline fn key(self: @This(), d: usize) []const K {
            return self.keys[self.slot(d) * self.nk ..][0..self.nk];
        }

        pub inline fn probeKey(self: @This(), d: usize) if (K == i64) FixedKey else []const K {
            return if (K == i64) .{ .vals = self.key(d), .mask = self.mask(d) } else self.key(d);
        }
    };
}

/// Boxed keys read from columns `idx` of `cols` a row at a time into `buf`, for keys
/// whose rows a table may alias: item `d` is row `rows[d]`, its hash `hashes` by row.
pub const ValueRows = struct {
    cols: []const column.Column,
    idx: []const usize,
    buf: []Value,
    hashes: []const u64,
    rows: []const u32,

    pub inline fn row(self: ValueRows, d: usize) usize {
        return self.rows[d];
    }

    pub inline fn hash(self: ValueRows, d: usize) u64 {
        return self.hashes[self.rows[d]];
    }

    pub inline fn probeKey(self: ValueRows, d: usize) []const Value {
        const r = self.rows[d];
        for (self.idx, self.buf) |ci, *v| v.* = self.cols[ci].getValue(r);
        return self.buf;
    }
};

/// How a new record keeps a boxed key: the probe's values themselves (`alias`, for
/// rows that outlive the table), copied into the store's allocator (`dupe`), or
/// canonicalized and copied (`canon`). A fixed key's words are always copied.
pub const KeyCopy = enum { alias, dupe, canon };

/// What a probe hook settles for a row before its lookup: look it up (`probe`), take it
/// as handled (`done`), or treat its key as absent (`miss`).
pub const Early = enum { probe, done, miss };

pub fn Hit(comptime Store: type) type {
    return struct { rec: Store.Rec, slot: u32, found: bool };
}

/// The record holding `key` in `store` under `table`, pushed when new with its key
/// kept as `copy` says. A bounded table that skips its lookup pushes a new record.
pub inline fn upsert(table: *GroupTable, store: anytype, h: u64, key: anytype, comptime copy: KeyCopy) !Hit(@TypeOf(store.*)) {
    const f = try table.getOrPut(h, key, store, @intCast(store.len));
    const rec = if (f.found) store.at(f.slot) else try store.pushKey(h, key, copy);
    return .{ .rec = rec, .slot = f.slot, .found = f.found };
}

/// The probe-or-insert loop every hash operator runs: items `lo..hi` of `items` (a
/// `Runs` or `ValueRows`), each looked up in `v.table(h)` over `v.store(h)`, or the
/// one table `v.tb` over `v.st`, with the slot `prefetch_ahead` items on prefetched.
/// `v.early(r, key)`, when declared, settles row `r` first. Each row looked up then
/// has `v.hit(r, h, key, hit)`, its record made by `upsert`. When `v` has a `frozen`
/// field and it is set, nothing is inserted: a key not held, or a row `early` calls
/// absent, has `v.miss(r, h)` instead.
pub fn probe(comptime Store: type, comptime copy: KeyCopy, items: anytype, lo: usize, hi: usize, v: anytype) !void {
    const V = @typeInfo(@TypeOf(v)).pointer.child;
    const can_freeze = @hasField(V, "frozen");
    for (lo..hi) |d| {
        if (d + prefetch_ahead < hi) {
            const ph = items.hash(d + prefetch_ahead);
            tableOf(v, ph).prefetch(ph);
        }
        const r = items.row(d);
        const h = items.hash(d);
        const key = items.probeKey(d);
        if (@hasDecl(V, "early")) switch (v.early(r, key)) {
            .probe => {},
            .done => continue,
            .miss => {
                if (can_freeze) try v.miss(r, h);
                continue;
            },
        };
        const t = tableOf(v, h);
        const st: *Store = if (@hasDecl(V, "store")) v.store(h) else v.st;
        if (can_freeze and v.frozen) {
            if (t.find(h, key, st)) |slot| {
                try v.hit(r, h, key, Hit(Store){ .rec = st.at(slot), .slot = slot, .found = true });
            } else try v.miss(r, h);
            continue;
        }
        try v.hit(r, h, key, try upsert(t, st, h, key, copy));
    }
}

inline fn tableOf(v: anytype, h: u64) *GroupTable {
    return if (@hasDecl(@typeInfo(@TypeOf(v)).pointer.child, "table")) v.table(h) else v.tb;
}

/// The boxed keys of rows `0..n` of `cols` at `idx` into `probes`, `idx.len` a row.
pub fn boxRows(cols: []const column.Column, idx: []const usize, n: usize, probes: []Value) void {
    const nk = idx.len;
    for (0..n) |r| for (idx, probes[r * nk ..][0..nk]) |ci, *v| {
        v.* = cols[ci].getValue(r);
    };
}

/// The boxed keys of rows `0..n` of `cols` at `idx` into `probes`, `idx.len` a row,
/// and each row's `keyhash.MultiKeyCtx` hash into `hashes`.
pub fn hashBatch(cols: []const column.Column, idx: []const usize, n: usize, probes: []Value, hashes: []u64) void {
    const nk = idx.len;
    for (0..n) |r| {
        const key = probes[r * nk ..][0..nk];
        for (idx, key) |ci, *v| v.* = cols[ci].getValue(r);
        hashes[r] = keyhash.MultiKeyCtx.hash(.{}, key);
    }
}

/// Each row's hash of the keys at `idx` of `cols` into `hashes`, a typed loop a column
/// where `hashBatch` boxes a cell at a time. Keys equal under `valueEq` hash alike (an
/// INT as the FLOAT it equals, every float as `canonF64`), but not as `MultiKeyCtx.hash`
/// does, so only a table whose every row is hashed here may use it.
pub fn hashColumns(cols: []const column.Column, idx: []const usize, n: usize, hashes: []u64) void {
    const hs = hashes[0..n];
    @memset(hs, hash_seed);
    for (idx) |ci| mixColumn(hs, cols[ci]);
}

const hash_seed: u64 = 0x9E3779B97F4A7C15;

fn mixColumn(hs: []u64, c: column.Column) void {
    switch (c.data) {
        .i64 => |xs| if (c.ty.kind == .int) mixWords(i64, hs, c, xs, intWord) else mixWords(i64, hs, c, xs, rawWord),
        .f64 => |xs| mixWords(f64, hs, c, xs, floatWord),
        .i32 => |xs| mixWords(i32, hs, c, xs, dateWord),
        .b => |xs| mixWords(bool, hs, c, xs, boolWord),
        .bytes => for (hs, 0..) |*h, r| {
            const s = if (c.validity.get(r)) c.textAt(r) else null;
            h.* = mix(h.*, if (s) |x| textWord(x) else null_word);
        },
        else => for (hs, 0..) |*h, r| {
            var w = std.hash.Wyhash.init(0);
            keyhash.hashValue(&w, c.getValue(r));
            h.* = mix(h.*, w.final());
        },
    }
}

fn textWord(s: []const u8) u64 {
    return std.hash.Wyhash.hash(0, s);
}

/// `hashColumns` for batch after batch, the same hashes: a text column with a
/// dictionary has each entry hashed once and its rows read through their codes, the
/// entries' hashes kept per key column while its dictionary stays the one last seen
/// (by its id; one without an id is hashed a row at a time), as a chunk's batches
/// share theirs.
pub const ColumnHasher = struct {
    memo: []Memo,

    const Memo = struct { id: u64 = 0, hs: []u64 = &.{} };

    pub fn init(a: std.mem.Allocator, nkeys: usize) !ColumnHasher {
        const memo = try a.alloc(Memo, nkeys);
        @memset(memo, .{});
        return .{ .memo = memo };
    }

    pub fn deinit(self: ColumnHasher, a: std.mem.Allocator) void {
        for (self.memo) |m| a.free(m.hs);
        a.free(self.memo);
    }

    pub fn hash(self: ColumnHasher, a: std.mem.Allocator, cols: []const column.Column, idx: []const usize, n: usize, hashes: []u64) !void {
        const hs = hashes[0..n];
        @memset(hs, hash_seed);
        for (idx, self.memo) |ci, *m| {
            const c = cols[ci];
            const d = c.dict orelse {
                mixColumn(hs, c);
                continue;
            };
            if (c.data != .bytes or d.id == 0) {
                mixColumn(hs, c);
                continue;
            }
            if (m.id != d.id) {
                a.free(m.hs);
                m.* = .{};
                const ents = try a.alloc(u64, d.values.len);
                for (ents, d.values) |*e, v| e.* = textWord(v);
                m.* = .{ .id = d.id, .hs = ents };
            }
            if (c.validity.allSet(n)) {
                for (hs, d.codes[0..n]) |*h, k| h.* = mix(h.*, m.hs[k]);
            } else for (hs, d.codes[0..n], 0..) |*h, k, r| {
                h.* = mix(h.*, if (c.validity.get(r)) m.hs[k] else null_word);
            }
        }
    }
};

const null_word: u64 = 0x5851F42D4C957F2D;

inline fn mix(h: u64, w: u64) u64 {
    return keyhash.fmix64(h ^ (w *% 0xC2B2AE3D27D4EB4F));
}

fn mixWords(comptime T: type, hashes: []u64, c: column.Column, xs: []const T, comptime word: fn (T) u64) void {
    const n = hashes.len;
    if (c.validity.allSet(n)) {
        for (hashes, xs[0..n]) |*h, x| h.* = mix(h.*, word(x));
    } else for (hashes, xs[0..n], 0..) |*h, x, r| {
        h.* = mix(h.*, if (c.validity.get(r)) word(x) else null_word);
    }
}

fn intWord(x: i64) u64 {
    return floatWord(@floatFromInt(x));
}

fn floatWord(x: f64) u64 {
    return @bitCast(keyhash.canonF64(x));
}

fn rawWord(x: i64) u64 {
    return @bitCast(x);
}

fn dateWord(x: i32) u64 {
    return @as(u32, @bitCast(x));
}

fn boolWord(x: bool) u64 {
    return @intFromBool(x);
}

/// Each word through murmur3's 64-bit finalizer. Wyhash's streaming form was a fifth
/// of a 100-group GROUP BY.
pub fn fixedHash(vals: []const i64, mask: u64) u64 {
    var h: u64 = 0x9E3779B97F4A7C15 ^ mask;
    for (vals) |v| h = keyhash.fmix64(h ^ (@as(u64, @bitCast(v)) *% 0xC2B2AE3D27D4EB4F));
    return h;
}

/// Records of one size in blocks that never move. `skew` bytes stand unused ahead of
/// the first: where many stores of a few records are written in turn, a partition
/// each, blocks that all began at one offset in their page put the records of
/// different keys a whole number of pages apart, and a core that tells a load from the
/// stores before it by the offset alone made each row wait for the last (`skewOf`).
pub const RecBlocks = struct {
    const first_shift = 4;
    const block_shift = 13;
    const block = 1 << block_shift;
    const small = block_shift - first_shift + 1;

    alloc: std.mem.Allocator,
    rec_size: usize,
    blocks: std.array_list.Managed([]u8),
    skew: usize = 0,

    pub fn init(alloc: std.mem.Allocator, rec_size: usize) RecBlocks {
        return .{ .alloc = alloc, .rec_size = rec_size, .blocks = .init(alloc) };
    }

    /// The bytes after which addresses look alike to a core matching a load to a store.
    const alike = 4096;

    /// The skew of partition `p`'s store: the partitions' lie evenly over `alike`.
    pub fn skewOf(p: usize) usize {
        return p * (alike / parts);
    }

    const Loc = struct { b: usize, off: usize };

    fn locate(i: usize) Loc {
        if (i >= block) return .{ .b = small - 1 + (i >> block_shift), .off = i & (block - 1) };
        if (i < 1 << first_shift) return .{ .b = 0, .off = i };
        const k = std.math.log2_int(usize, i >> first_shift);
        return .{ .b = k + 1, .off = i - (@as(usize, 1) << first_shift << k) };
    }

    fn capOf(b: usize) usize {
        if (b >= small) return block;
        return @as(usize, 1) << @intCast(first_shift + @max(b, 1) - 1);
    }

    pub fn base(self: RecBlocks, i: usize) [*]u8 {
        const l = locate(i);
        return self.blocks.items[l.b].ptr + l.off * self.rec_size;
    }

    fn reserve(self: *RecBlocks, i: usize) !void {
        const l = locate(i);
        if (l.b < self.blocks.items.len) return;
        const skew = if (l.b == 0) self.skew else 0;
        const mem = try self.alloc.alignedAlloc(u8, .of(Value), skew + capOf(l.b) * self.rec_size);
        try self.blocks.append(mem[skew..]);
    }
};

pub fn FixedStore(comptime P: type) type {
    return struct {
        nkeys: usize,
        payload: *const P,
        recs: RecBlocks,
        len: usize = 0,

        pub const Rec = struct { keys: []i64, mask: *u64, tail: [*]u8 };

        pub fn init(alloc: std.mem.Allocator, nkeys: usize, payload: *const P) @This() {
            return .{ .nkeys = nkeys, .payload = payload, .recs = .init(alloc, @sizeOf(u64) + nkeys * @sizeOf(i64) + @sizeOf(u64) + payload.size) };
        }

        pub fn hashAt(self: *const @This(), i: usize) u64 {
            return @as(*const u64, @ptrCast(@alignCast(self.recs.base(i)))).*;
        }

        pub fn setHash(self: *@This(), i: usize, h: u64) void {
            @as(*u64, @ptrCast(@alignCast(self.recs.base(i)))).* = h;
        }

        pub fn at(self: @This(), i: usize) Rec {
            const base = self.recs.base(i) + @sizeOf(u64);
            const ksz = self.nkeys * @sizeOf(i64);
            return .{
                .keys = @alignCast(std.mem.bytesAsSlice(i64, base[0..ksz])),
                .mask = @ptrCast(@alignCast(base + ksz)),
                .tail = base + ksz + @sizeOf(u64),
            };
        }

        /// One address computation for hash, mask and keys; going through `hashAt` and `at`
        /// located the record twice per probe.
        fn eqlAt(self: *const @This(), i: usize, h: u64, key: FixedKey) bool {
            const base = self.recs.base(i);
            const words: [*]const u64 = @ptrCast(@alignCast(base));
            if (words[0] != h) return false;
            const vals: [*]const i64 = @ptrCast(@alignCast(base + @sizeOf(u64)));
            for (key.vals, 0..) |v, j| if (vals[j] != v) return false;
            return words[1 + key.vals.len] == key.mask;
        }

        pub fn push(self: *@This(), h: u64) !Rec {
            const rec = try self.place(h);
            self.payload.clear(rec.tail);
            return rec;
        }

        /// `push`, the payload left for the caller to write.
        pub fn place(self: *@This(), h: u64) !Rec {
            try self.recs.reserve(self.len);
            @as(*u64, @ptrCast(@alignCast(self.recs.base(self.len)))).* = h;
            const rec = self.at(self.len);
            self.len += 1;
            return rec;
        }

        pub fn pushKey(self: *@This(), h: u64, key: FixedKey, comptime _: KeyCopy) !Rec {
            const nr = try self.push(h);
            @memcpy(nr.keys, key.vals);
            nr.mask.* = key.mask;
            return nr;
        }
    };
}

pub const FixedKey = struct { vals: []const i64, mask: u64 };

/// The value a fixed-width key word of a column of `kind` stands for, a string's
/// through the table that interned it.
pub fn wordValue(kind: types.TypeKind, raw: i64, strs: ?*const StrTable) Value {
    return switch (kind) {
        .int => .{ .int = raw },
        .time => .{ .time = raw },
        .timestamp => .{ .timestamp = raw },
        .date => .{ .date = @intCast(raw) },
        .bool => .{ .bool = raw != 0 },
        .float => .{ .float = @bitCast(raw) },
        .string => .{ .string = strs.?.at(@intCast(raw)) },
        else => unreachable,
    };
}

pub const GroupTable = struct {
    const salt_bits = 6;
    const idx_bits = 32 - salt_bits;
    const max_groups = (1 << idx_bits) - 1;

    entries: []u32,
    len: usize = 0,
    mask: u64,
    alloc: std.mem.Allocator,
    counts: Counters = [_]platform.Atomic(u64){.init(0)} ** ncounts,
    bounded: bool = false,
    max: usize = 0,
    from: usize = 0,
    probes: u32 = 0,
    skip: u32 = 0,
    lazy: usize = 0,

    const skip_keys = 1 << 16;
    const thin_pct = 95;

    /// A table of `cap` entries that never grows past `max`, for a lane's partial fold
    /// whose records a merge combines. Full, it judges the keys taken since it last
    /// grew or cleared: below `max` and not thin, it grows, so a key set larger than
    /// `cap` but repeated is still folded in the lane; otherwise it forgets its keys
    /// and starts again, so a key met again becomes a second record. When the keys it
    /// judged were reduced by less than 5% (DuckDB's `MaybeSkipLookups`), the next
    /// `skip_keys` keys are taken as new without probing, then probing resumes and the
    /// cycle is judged again.
    /// Its entries are allocated with its first key: a lane holds a table per
    /// partition, and most stay empty when its rows are few or the keys fall in one.
    pub fn initBounded(alloc: std.mem.Allocator, cap: usize, max: usize) !GroupTable {
        return .{ .entries = &unmade, .mask = 0, .alloc = alloc, .bounded = true, .max = @max(cap, max), .lazy = cap };
    }

    /// The one empty entry a table reads before its first key: every lookup misses,
    /// and `full` holds, so the first insert allocates before writing.
    var unmade = [1]u32{0};

    fn make(self: *GroupTable) !void {
        const e = try self.alloc.alloc(u32, self.lazy);
        @memset(e, 0);
        self.entries = e;
        self.mask = self.lazy - 1;
        self.lazy = 0;
    }

    /// The smallest power of two, at least 256, holding `n` keys under the load limit.
    pub fn capFor(n: usize) usize {
        return capAtLeast(n, 256);
    }

    /// The smallest power of two, at least `floor`, holding `n` keys under the load
    /// limit: a join's index, which never grows, sizes each partition by it.
    pub fn capAtLeast(n: usize, floor: usize) usize {
        var cap = floor;
        while ((n + 1) * 10 >= cap * 7) cap *= growth;
        return cap;
    }

    pub fn init(alloc: std.mem.Allocator, cap_pow2: usize) !GroupTable {
        const e = try alloc.alloc(u32, cap_pow2);
        @memset(e, 0);
        return .{ .entries = e, .mask = cap_pow2 - 1, .alloc = alloc };
    }

    /// Salt comes from bits the bucket index does not use, so the two stay independent.
    fn saltOf(h: u64) u32 {
        return @intCast((h >> 32) & ((1 << salt_bits) - 1));
    }

    fn pack(h: u64, idx: usize) u32 {
        return (saltOf(h) << idx_bits) | @as(u32, @intCast(idx + 1));
    }

    pub fn prefetch(self: *const GroupTable, h: u64) void {
        @prefetch(&self.entries[@intCast(h & self.mask)], .{ .rw = .read, .locality = 3 });
    }

    /// Prefetches the record `h`'s first slot points to, when its salt matches: a
    /// second stage behind `prefetch`, once the slot itself is likely in cache.
    pub fn prefetchRecord(self: *const GroupTable, h: u64, store: anytype) void {
        const e = self.entries[@intCast(h & self.mask)];
        if (e == 0 or (e >> idx_bits) != saltOf(h)) return;
        @prefetch(store.recs.base((e & max_groups) - 1), .{ .rw = .read, .locality = 3 });
    }

    /// Whether one more key would make the table grow.
    pub inline fn full(self: *const GroupTable) bool {
        return (self.len + 1) * 10 >= self.entries.len * 7;
    }

    /// Forget every key, keeping the records and the entries' memory, for a bounded
    /// table whose keys may then be met again as new records.
    pub fn clear(self: *GroupTable) void {
        tally(&self.counts, .clears, 1);
        @memset(self.entries, 0);
        self.len = 0;
        self.from = 0;
        self.probes = 0;
    }

    /// Free the entries. Safe to repeat: a lane's sets and a merge each free theirs
    /// once merged and again at cleanup.
    pub fn deinit(self: *GroupTable) void {
        if (stats and self.entries.len != 0) for (&totals, &self.counts) |*t, *c| {
            _ = t.fetchAdd(c.load(.monotonic), .monotonic);
        };
        if (self.lazy == 0) self.alloc.free(self.entries);
        self.entries = &.{};
        self.lazy = 0;
    }

    /// Rebuild at twice the size from this table's own entries, taking each hash from its
    /// record, the records read a few entries ahead, and free the outgrown entries
    /// (an arena kept every outgrown table). Walking the old entries writes the new
    /// table nearly in order; walking the records wrote it at random and was slower.
    /// A cancelled run stops it, the table left as it was.
    fn grow(self: *GroupTable, store: anytype) !void {
        tally(&self.counts, .rehashes, 1);
        tally(&self.counts, .moved, self.len);
        const cap = self.entries.len * growth;
        const ne = try self.alloc.alloc(u32, cap);
        errdefer self.alloc.free(ne);
        @memset(ne, 0);
        const nmask = cap - 1;
        var sl = driver.slices(0, self.entries.len);
        while (try sl.next()) |s| for (self.entries[s[0]..s[1]], s[0]..) |e, ei| {
            if (ei + prefetch_ahead < self.entries.len) {
                const ahead = self.entries[ei + prefetch_ahead];
                if (ahead != 0) @prefetch(store.recs.base((ahead & max_groups) - 1), .{ .rw = .read, .locality = 3 });
            }
            if (e == 0) continue;
            const h = store.hashAt((e & max_groups) - 1);
            var i: usize = @intCast(h & nmask);
            while (ne[i] != 0) i = (i + 1) & nmask;
            ne[i] = e;
        };
        self.alloc.free(self.entries);
        self.entries = ne;
        self.mask = nmask;
    }

    const growth = 2;

    /// The slot holding `key`, or null; never inserts or grows.
    pub fn find(self: *const GroupTable, h: u64, key: anytype, store: anytype) ?u32 {
        tally(&self.counts, .lookups, 1);
        const want = saltOf(h) << idx_bits;
        var i: usize = @intCast(h & self.mask);
        while (true) : (i = (i + 1) & @as(usize, @intCast(self.mask))) {
            const e = self.entries[i];
            if (e == 0) return null;
            if ((e >> idx_bits) << idx_bits != want) {
                tally(&self.counts, .steps, 1);
                continue;
            }
            const idx = (e & max_groups) - 1;
            if (store.eqlAt(idx, h, key)) return idx;
            tally(&self.counts, .false_hits, 1);
            tally(&self.counts, .steps, 1);
        }
    }

    const Found = struct { slot: u32, found: bool };

    pub inline fn getOrPut(
        self: *GroupTable,
        h: u64,
        key: anytype,
        store: anytype,
        new_slot: u32,
    ) !Found {
        if (new_slot >= max_groups) return error.TooManyGroups;
        if (self.bounded) {
            if (self.skip > 0) {
                self.skip -= 1;
                tally(&self.counts, .skipped, 1);
                return .{ .slot = new_slot, .found = false };
            }
            if (self.full()) {
                if (self.lazy != 0) {
                    try self.make();
                } else {
                    const thin = (self.len - self.from) * 100 >= @as(usize, self.probes) * thin_pct;
                    if (!thin and self.entries.len < self.max) {
                        try self.grow(store);
                        self.from = self.len;
                        self.probes = 0;
                    } else {
                        if (thin) self.skip = skip_keys;
                        self.clear();
                    }
                }
            }
            self.probes += 1;
        } else if (self.full()) try self.grow(store);
        tally(&self.counts, .lookups, 1);
        const want = saltOf(h) << idx_bits;
        var i: usize = @intCast(h & self.mask);
        while (true) : (i = (i + 1) & @as(usize, @intCast(self.mask))) {
            const e = self.entries[i];
            if (e == 0) {
                self.entries[i] = pack(h, new_slot);
                self.len += 1;
                tally(&self.counts, .inserts, 1);
                return .{ .slot = new_slot, .found = false };
            }
            if ((e >> idx_bits) << idx_bits != want) {
                tally(&self.counts, .steps, 1);
                continue;
            }
            const idx = (e & max_groups) - 1;
            if (store.eqlAt(idx, h, key)) return .{ .slot = idx, .found = true };
            tally(&self.counts, .false_hits, 1);
            tally(&self.counts, .steps, 1);
        }
    }
};

pub fn GroupStore(comptime P: type) type {
    return struct {
        nkeys: usize,
        payload: *const P,
        recs: RecBlocks,
        len: usize = 0,

        const Rec = struct { keys: []Value, tail: [*]u8 };

        pub fn init(alloc: std.mem.Allocator, nkeys: usize, payload: *const P) @This() {
            return .{ .nkeys = nkeys, .payload = payload, .recs = .init(alloc, @sizeOf(u64) + nkeys * @sizeOf(Value) + payload.size) };
        }

        pub fn hashAt(self: *const @This(), i: usize) u64 {
            return @as(*const u64, @ptrCast(@alignCast(self.recs.base(i)))).*;
        }

        pub fn at(self: @This(), i: usize) Rec {
            const base = self.recs.base(i) + @sizeOf(u64);
            const ksz = self.nkeys * @sizeOf(Value);
            return .{
                .keys = @alignCast(std.mem.bytesAsSlice(Value, base[0..ksz])),
                .tail = base + ksz,
            };
        }

        fn eqlAt(self: *const @This(), i: usize, h: u64, key: []const Value) bool {
            if (self.hashAt(i) != h) return false;
            return keyhash.MultiKeyCtx.eql(.{}, key, self.at(i).keys);
        }

        pub fn push(self: *@This(), h: u64) !Rec {
            const rec = try self.place(h);
            self.payload.clear(rec.tail);
            return rec;
        }

        /// `push`, the payload left for the caller to write.
        pub fn place(self: *@This(), h: u64) !Rec {
            try self.recs.reserve(self.len);
            @as(*u64, @ptrCast(@alignCast(self.recs.base(self.len)))).* = h;
            const rec = self.at(self.len);
            self.len += 1;
            return rec;
        }

        pub fn pushKey(self: *@This(), h: u64, key: []const Value, comptime copy: KeyCopy) !Rec {
            const nr = try self.push(h);
            switch (copy) {
                .alias => @memcpy(nr.keys, key),
                .dupe => for (nr.keys, key) |*o, v| {
                    o.* = try v.own(self.recs.alloc);
                },
                .canon => for (nr.keys, key) |*o, v| {
                    o.* = try keyhash.canonValue(v).own(self.recs.alloc);
                },
            }
            return nr;
        }
    };
}

/// Each row's keys at `idx` of `cols` as one byte string, so a table compares them
/// with one `mem.eql` and holds them as packed bytes rather than a `Value` a cell:
/// a cell is a NULL tag then its value, fixed-width keys as their words (a float as
/// `canonF64`), text as its length then its bytes. Rows equal under `valueEq`, every
/// key of a fixed-width kind (`keyhash.keyKindOf`), encode alike. Row `d` is row
/// `rows[d]` of the columns, or row `d` when `rows` is empty.
pub const KeyBytes = struct {
    buf: []const u8,
    offs: []const u32,

    pub fn encode(a: std.mem.Allocator, cols: []const column.Column, idx: []const usize, rows: []const u32, n: usize) !KeyBytes {
        const offs = try a.alloc(u32, n + 1);
        var fixed: usize = 0;
        for (idx) |ci| fixed += 1 + widthOf(cols[ci]);
        offs[0] = 0;
        for (0..n) |d| {
            const r = if (rows.len == 0) d else rows[d];
            var len = fixed;
            for (idx) |ci| if (cols[ci].data == .bytes and cols[ci].validity.get(r)) {
                len += cols[ci].textAt(r).len;
            };
            offs[d + 1] = offs[d] + @as(u32, @intCast(len));
        }
        const buf = try a.alloc(u8, offs[n]);
        const cur = try a.dupe(u32, offs[0..n]);
        for (idx) |ci| {
            const c = cols[ci];
            for (cur, 0..) |*o, d| {
                const r = if (rows.len == 0) d else rows[d];
                const out = buf[o.*..];
                if (!c.validity.get(r)) {
                    @memset(out[0 .. 1 + widthOf(c)], 0);
                    o.* += @intCast(1 + widthOf(c));
                    continue;
                }
                out[0] = 1;
                const w: usize = switch (c.data) {
                    .i64 => |xs| put(out[1..], xs[r]),
                    .f64 => |xs| put(out[1..], keyhash.canonF64(xs[r])),
                    .i32 => |xs| put(out[1..], xs[r]),
                    .b => |xs| put(out[1..], @as(u8, @intFromBool(xs[r]))),
                    .bytes => blk: {
                        const t = c.textAt(r);
                        _ = put(out[1..], @as(u32, @intCast(t.len)));
                        @memcpy(out[5..][0..t.len], t);
                        break :blk 4 + t.len;
                    },
                    else => unreachable,
                };
                o.* += @intCast(1 + w);
            }
        }
        return .{ .buf = buf, .offs = offs };
    }

    /// Whether every column at `idx` of a batch of `schema` encodes as bytes.
    pub fn serves(schema: *const types.Schema, idx: []const usize) bool {
        for (idx) |ci| if (keyhash.keyKindOf(schema.fields[ci].ty.kind) == null) return false;
        return true;
    }

    pub inline fn at(self: KeyBytes, d: usize) []const u8 {
        return self.buf[self.offs[d]..self.offs[d + 1]];
    }

    fn widthOf(c: column.Column) usize {
        return widthIn(c.data);
    }

    /// The bytes of a cell past its first, but for a text's own.
    inline fn widthIn(t: column.Tag) usize {
        return switch (t) {
            .i64, .f64 => 8,
            .i32, .bytes => 4,
            .b => 1,
            else => unreachable,
        };
    }

    /// Appends to `out` what `encode` writes for a NULL of a column of `kind`.
    pub fn putNull(out: *std.ArrayListUnmanaged(u8), a: std.mem.Allocator, kind: types.TypeKind) !void {
        try out.appendNTimes(a, 0, 1 + widthIn(column.storageOf(kind)));
    }

    fn put(out: []u8, x: anytype) usize {
        const T = @TypeOf(x);
        @memcpy(out[0..@sizeOf(T)], std.mem.asBytes(&x));
        return @sizeOf(T);
    }

    /// Appends to `out` what `encode` writes for the row whose keys, of columns of
    /// `kinds`, are the words `key`, its strings interned by `strs`, by which other
    /// lanes may be interning theirs.
    pub fn putWords(out: *std.ArrayListUnmanaged(u8), a: std.mem.Allocator, kinds: []const types.TypeKind, key: FixedKey, strs: ?*const StrTable) !void {
        for (kinds, key.vals, 0..) |kind, w, j| {
            const held = key.mask & (@as(u64, 1) << @intCast(j)) == 0;
            const text: []const u8 = if (held and column.storageOf(kind) == .bytes) @constCast(strs.?).atShared(@intCast(w)) else "";
            const width = widthIn(column.storageOf(kind));
            const cell = try out.addManyAsSlice(a, 1 + width + text.len);
            @memset(cell, 0);
            if (!held) continue;
            cell[0] = 1;
            _ = switch (column.storageOf(kind)) {
                .i64, .f64 => put(cell[1..], w),
                .i32 => put(cell[1..], @as(i32, @intCast(w))),
                .b => put(cell[1..], @as(u8, @intFromBool(w != 0))),
                .bytes => put(cell[1..], @as(u32, @intCast(text.len))),
                else => unreachable,
            };
            @memcpy(cell[1 + width ..], text);
        }
    }

    /// The cells of one row's bytes, in key order.
    pub const Cells = struct {
        rest: []const u8,

        pub const Cell = union(enum) { null, word: i64, text: []const u8 };

        /// The next cell, of a column of `kind`: its word, as `Encoder` writes one, or
        /// its text.
        pub inline fn next(self: *Cells, kind: column.Tag) Cell {
            const r = self.rest;
            const width = widthIn(kind);
            if (r[0] == 0) {
                self.rest = r[1 + width ..];
                return .null;
            }
            if (kind == .bytes) {
                const n = std.mem.readInt(u32, r[1..5], .little);
                self.rest = r[5 + n ..];
                return .{ .text = r[5..][0..n] };
            }
            self.rest = r[1 + width ..];
            return .{ .word = switch (kind) {
                .i64, .f64 => std.mem.readInt(i64, r[1..9], .little),
                .i32 => std.mem.readInt(i32, r[1..5], .little),
                else => r[1],
            } };
        }
    };
};

/// `KeyBytes` read for `probe`: item `d` is row `rows[d]` (row `d` when `rows` is
/// empty) of the hashes, and item `d` of `keys`.
pub const ByteRows = struct {
    keys: KeyBytes,
    hashes: []const u64,
    rows: []const u32,

    pub inline fn row(self: ByteRows, d: usize) usize {
        return if (self.rows.len == 0) d else self.rows[d];
    }

    pub inline fn hash(self: ByteRows, d: usize) u64 {
        return self.hashes[self.row(d)];
    }

    pub inline fn probeKey(self: ByteRows, d: usize) []const u8 {
        return self.keys.at(d);
    }
};

/// Records keyed by a `KeyBytes` row: its hash, the key bytes (the probe's own under
/// `alias`, else copied into the store's allocator) and the payload.
pub fn BytesStore(comptime P: type) type {
    return struct {
        payload: *const P,
        recs: RecBlocks,
        len: usize = 0,

        const Rec = struct { key: *[]const u8, tail: [*]u8 };

        pub fn init(alloc: std.mem.Allocator, payload: *const P) @This() {
            return .{ .payload = payload, .recs = .init(alloc, @sizeOf(u64) + @sizeOf([]const u8) + payload.size) };
        }

        pub fn hashAt(self: *const @This(), i: usize) u64 {
            return @as(*const u64, @ptrCast(@alignCast(self.recs.base(i)))).*;
        }

        pub fn setHash(self: *@This(), i: usize, h: u64) void {
            @as(*u64, @ptrCast(@alignCast(self.recs.base(i)))).* = h;
        }

        pub fn at(self: @This(), i: usize) Rec {
            const base = self.recs.base(i) + @sizeOf(u64);
            return .{ .key = @ptrCast(@alignCast(base)), .tail = base + @sizeOf([]const u8) };
        }

        fn eqlAt(self: *const @This(), i: usize, h: u64, key: []const u8) bool {
            if (self.hashAt(i) != h) return false;
            return std.mem.eql(u8, self.at(i).key.*, key);
        }

        pub fn push(self: *@This(), h: u64) !Rec {
            const rec = try self.place(h);
            self.payload.clear(rec.tail);
            return rec;
        }

        /// `push`, the payload left for the caller to write.
        pub fn place(self: *@This(), h: u64) !Rec {
            try self.recs.reserve(self.len);
            @as(*u64, @ptrCast(@alignCast(self.recs.base(self.len)))).* = h;
            const rec = self.at(self.len);
            self.len += 1;
            return rec;
        }

        pub fn pushKey(self: *@This(), h: u64, key: []const u8, comptime copy: KeyCopy) !Rec {
            const nr = try self.push(h);
            nr.key.* = if (copy == .alias) key else try self.recs.alloc.dupe(u8, key);
            return nr;
        }
    };
}

/// The records of `st`, whose keys are of columns of `kinds`, keyed by their bytes in
/// a store of `a`, each in the place it had, so a table over `st` serves the new store.
pub fn byBytes(comptime P: type, a: std.mem.Allocator, st: *const FixedStore(P), kinds: []const types.TypeKind, strs: ?*const StrTable) !*BytesStore(P) {
    const out = try a.create(BytesStore(P));
    out.* = BytesStore(P).init(a, st.payload);
    var key: std.ArrayListUnmanaged(u8) = .empty;
    defer key.deinit(pagecache.process);
    for (0..st.len) |i| {
        const rec = st.at(i);
        key.clearRetainingCapacity();
        try KeyBytes.putWords(&key, pagecache.process, kinds, .{ .vals = rec.keys, .mask = rec.mask.* }, strs);
        const nr = try out.place(st.hashAt(i));
        nr.key.* = try a.dupe(u8, key.items);
        @memcpy(nr.tail[0..st.payload.size], rec.tail[0..st.payload.size]);
    }
    return out;
}

/// The payload of a table that only holds keys.
pub const NoPayload = struct {
    size: usize = 0,

    pub fn clear(_: *const NoPayload, _: [*]u8) void {}
};

pub const StrId = struct { id: u32, h: u64 };

/// The id a string key gets, shared by every lane so equal strings meet; ids follow
/// insertion, so placement hashes the string itself (`StrId.h`) and output order does
/// not follow thread timing. The strings fall into `shard_count` parts by that hash,
/// each under its own lock, the part in the id's low bits: under one lock, lanes
/// meeting many distinct strings (a GROUP BY on customer names) waited on each other.
pub const StrTable = struct {
    parts: [shard_count]Shard,
    /// Set once a fold finds that the text it interns here is mostly new.
    hardly_repeats: std.atomic.Value(bool) = .init(false),

    pub const shard_count = 64;
    const shard_bits = 6;

    const Shard = struct {
        mtx: std.Thread.Mutex = .{},
        arena: std.heap.ArenaAllocator,
        map: std.HashMapUnmanaged(HStr, u32, HStr.Ctx, 80) = .empty,
        strs: std.ArrayListUnmanaged([]const u8) = .empty,
    };

    pub fn init(child: std.mem.Allocator) StrTable {
        var t: StrTable = .{ .parts = undefined };
        for (&t.parts) |*sh| sh.* = .{ .arena = std.heap.ArenaAllocator.init(child) };
        return t;
    }

    pub fn deinit(self: *StrTable) void {
        for (&self.parts) |*sh| sh.arena.deinit();
    }

    /// `s`'s id, hashed `h`, and the table's own copy of it, which outlives the table's
    /// users.
    fn intern(self: *StrTable, s: []const u8, h: u64) !struct { id: u32, own: []const u8 } {
        const part: u32 = @intCast(h & (shard_count - 1));
        const sh = &self.parts[part];
        sh.mtx.lock();
        defer sh.mtx.unlock();
        const a = sh.arena.allocator();
        const gop = try sh.map.getOrPut(a, .{ .s = s, .h = h });
        if (!gop.found_existing) {
            const own = try a.dupe(u8, s);
            gop.key_ptr.* = .{ .s = own, .h = h };
            gop.value_ptr.* = @intCast(sh.strs.items.len);
            try sh.strs.append(a, own);
        }
        return .{ .id = (gop.value_ptr.* << shard_bits) | part, .own = gop.key_ptr.s };
    }

    /// `s`'s id when the table holds it, never interning it.
    fn find(self: *StrTable, s: []const u8, h: u64) ?u32 {
        const part: u32 = @intCast(h & (shard_count - 1));
        const sh = &self.parts[part];
        sh.mtx.lock();
        defer sh.mtx.unlock();
        const v = sh.map.get(.{ .s = s, .h = h }) orelse return null;
        return (v << shard_bits) | part;
    }

    /// The string of `id`, once no lane interns any more.
    pub fn at(self: *const StrTable, id: u32) []const u8 {
        return self.parts[id & (shard_count - 1)].strs.items[id >> shard_bits];
    }

    /// `at` while lanes may still intern: the string stays where it is, but the list it
    /// is found by may be moving.
    pub fn atShared(self: *StrTable, id: u32) []const u8 {
        const sh = &self.parts[id & (shard_count - 1)];
        sh.mtx.lock();
        defer sh.mtx.unlock();
        return sh.strs.items[id >> shard_bits];
    }
};

pub const absent_id = std.math.maxInt(u32);

/// A string beside its hash: what the shared table and a cache key by, so a lookup
/// hashes the string once and neither map hashes its keys again as it grows.
pub const HStr = struct {
    s: []const u8,
    h: u64,

    pub const Ctx = struct {
        pub fn hash(_: Ctx, k: HStr) u64 {
            return k.h;
        }
        pub fn eql(_: Ctx, a: HStr, b: HStr) bool {
            return a.h == b.h and std.mem.eql(u8, a.s, b.s);
        }
    };
};

/// An operator's private cache of interned strings. It pays where strings repeat,
/// a lock saved per row, even while it warms up over a million names; where nearly
/// every string is new it only doubles the work and the memory (fifty million
/// distinct strings: a second map of them all, grown over and over). So, judged a
/// window of `window` lookups at a time, one already past `big` strings that hit
/// under a quarter of its window is dropped and the operator goes to the shared
/// table directly.
pub const StrCache = struct {
    map: std.HashMapUnmanaged(HStr, StrId, HStr.Ctx, 80) = .empty,
    met: u32 = 0,
    hits: u32 = 0,
    off: bool = false,

    pub const window = 1 << 16;
    pub const big = 1 << 22;

    fn judge(self: *StrCache, alloc: std.mem.Allocator) void {
        if (self.met < window) return;
        if (self.map.count() >= big and self.hits < window / 4) {
            self.off = true;
            self.map.deinit(alloc);
            self.map = .empty;
        }
        self.met = 0;
        self.hits = 0;
    }
};

/// One operator's view of the shared `StrTable`: a private cache in front of it, so
/// a string already met costs no lock. `lookup` never interns, for a table frozen
/// by spilling: a string never met is `absent_id`, which no held key can contain.
/// A string key's own hash, the one its id carries (`StrId.h`) and places it by.
pub fn strHash(s: []const u8) u64 {
    return std.hash.Wyhash.hash(0x5bd1e995, s);
}

pub const Interner = struct {
    table: *?*StrTable,
    cache: *StrCache,
    alloc: std.mem.Allocator,

    fn shared(self: Interner) !*StrTable {
        if (self.table.*) |t| return t;
        const t = try self.alloc.create(StrTable);
        t.* = StrTable.init(self.alloc);
        self.table.* = t;
        return t;
    }

    pub fn id(self: Interner, s: []const u8) !StrId {
        const h = strHash(s);
        const c = self.cache;
        if (c.off) return .{ .id = (try (try self.shared()).intern(s, h)).id, .h = h };
        const gop = try c.map.getOrPut(self.alloc, .{ .s = s, .h = h });
        c.met += 1;
        if (gop.found_existing) {
            c.hits += 1;
            const v = gop.value_ptr.*;
            c.judge(self.alloc);
            return v;
        }
        const got = (try self.shared()).intern(s, h) catch |e| {
            c.map.removeByPtr(gop.key_ptr);
            return e;
        };
        gop.key_ptr.* = .{ .s = got.own, .h = h };
        gop.value_ptr.* = .{ .id = got.id, .h = h };
        c.judge(self.alloc);
        return .{ .id = got.id, .h = h };
    }

    /// `s`'s id where it was met, else `absent_id`: from the cache, or from the shared
    /// table once the cache is dropped.
    pub fn lookup(self: Interner, s: []const u8) StrId {
        const h = strHash(s);
        if (self.cache.off) {
            const t = self.table.* orelse return .{ .id = absent_id, .h = h };
            return .{ .id = t.find(s, h) orelse absent_id, .h = h };
        }
        if (self.cache.map.get(.{ .s = s, .h = h })) |e| return e;
        return .{ .id = absent_id, .h = h };
    }
};

/// A batch's keys as `Encoder` writes them: `nk` words a row (`keys`, the column
/// itself for one INT-like key), the words a row hashes by (`hkeys`, a string's hash
/// where `keys` holds its id; `keys` itself when no key is a string), a null mask a
/// row (none when no key is NULL), and `absent` for a row whose string a frozen table
/// cannot hold, or whose key has no word of the kind it meets, on either side.
pub const Encoded = struct {
    nk: usize,
    keys: []i64,
    hkeys: []i64,
    masks: []u64,
    absent: []bool,

    pub inline fn mask(self: Encoded, r: usize) u64 {
        return if (self.masks.len == 0) 0 else self.masks[r];
    }

    pub fn key(self: Encoded, r: usize) FixedKey {
        return .{ .vals = self.keys[r * self.nk ..][0..self.nk], .mask = self.mask(r) };
    }

    pub fn hash(self: Encoded, r: usize) u64 {
        return fixedHash(self.hkeys[r * self.nk ..][0..self.nk], self.mask(r));
    }

    /// For each of `n` rows, whether its key is the one of the row before; empty when
    /// fewer than one in `repeats_worth` of the first `repeats_tried` are, as keys in no
    /// order seldom repeat. An `absent` row repeats none and none repeats it: its string
    /// has no id, only a word that says nothing.
    pub fn repeats(self: Encoded, a: std.mem.Allocator, n: usize) ![]const bool {
        const tried = @min(n, repeats_tried);
        var count: usize = 0;
        for (1..@max(tried, 1)) |r| count += @intFromBool(self.repeated(r));
        if (count * repeats_worth < tried or n == 0) return &.{};
        const out = try a.alloc(bool, n);
        out[0] = false;
        if (self.nk == 1 and self.masks.len == 0 and self.absent.len == 0) {
            for (out[1..], self.keys[1..n], self.keys[0 .. n - 1]) |*o, k, p| o.* = k == p;
        } else for (out[1..], 1..) |*o, r| {
            o.* = self.repeated(r);
        }
        return out;
    }

    inline fn repeated(self: Encoded, r: usize) bool {
        const at = r * self.nk;
        if (self.absent.len > 0 and (self.absent[r] or self.absent[r - 1])) return false;
        return self.mask(r) == self.mask(r - 1) and std.mem.eql(i64, self.keys[at..][0..self.nk], self.keys[at - self.nk ..][0..self.nk]);
    }

    const repeats_tried = 256;
    const repeats_worth = 4;
};

/// Key columns (`cols`, each of `kinds`, from `keyhash.keyKindOf`) encoded a column at
/// a time: ints, dates and booleans as their value, floats by `keyhash.floatWord`,
/// strings by their interned id. A NULL is word 0 with its bit set in the mask. A
/// dictionary column's ids are kept per column while its dictionary stays the same,
/// as batches of one chunk share theirs. A column no type is known of, every value a
/// NULL, is a boolean one by its schema and comes as text.
///
/// With `want` (the column kinds another side's words stand for, as a join's probe
/// has its build's), a column of another kind is read into those words where
/// `keyhash.valueEq` lets its values equal them: an integral FLOAT or DECIMAL as an
/// INT, an INT or DECIMAL as its canonical FLOAT, BYTES as text. A value that cannot
/// equal any key there is `absent`.
pub const Encoder = struct {
    cols: []const usize,
    kinds: []const keyhash.KeyKind,
    has_str: bool,
    memo: []DictMemo,
    want: ?[]const types.TypeKind = null,

    const DictMemo = struct { id: u64 = 0, ents: []StrId = &.{} };

    pub fn init(a: std.mem.Allocator, cols: []const usize, kinds: []const keyhash.KeyKind) !Encoder {
        var has_str = false;
        for (kinds) |k| has_str = has_str or k == .strk;
        const memo = try a.alloc(DictMemo, cols.len);
        @memset(memo, .{});
        return .{ .cols = cols, .kinds = kinds, .has_str = has_str, .memo = memo };
    }

    /// `d`'s values as ids, from the memo while the dictionary is the one last seen (by
    /// its id; one without an id is never remembered). Frozen, nothing is interned and
    /// nothing remembered.
    fn dictIds(self: Encoder, a: std.mem.Allocator, j: usize, d: *const column.Column.Dict, in: Interner, frozen: bool) ![]const StrId {
        const m = &self.memo[j];
        if (!frozen and d.id != 0 and m.id == d.id) return m.ents;
        const ents = try (if (frozen) a else in.alloc).alloc(StrId, d.values.len);
        for (ents, d.values) |*x, v| x.* = if (frozen) in.lookup(v) else try in.id(v);
        if (!frozen and d.id != 0) m.* = .{ .id = d.id, .ents = ents };
        return ents;
    }

    /// Whether column `j` arrives as the kind its words stand for.
    fn native(self: Encoder, j: usize, kind: types.TypeKind) bool {
        const w = self.want orelse return true;
        return kind == w[j] or (w[j] == .string and kind == .bytes);
    }

    pub fn encode(self: Encoder, a: std.mem.Allocator, columns: []const column.Column, n: usize, in: Interner, frozen: bool) !Encoded {
        const nk = self.cols.len;
        var nulls = false;
        for (self.cols) |ci| nulls = nulls or !columns[ci].validity.allSet(n);
        if (nk == 1 and self.kinds[0] == .i64k and !nulls and self.native(0, columns[self.cols[0]].ty.kind)) {
            const raw = @constCast(columns[self.cols[0]].data.i64[0..n]);
            return .{ .nk = 1, .keys = raw, .hkeys = raw, .masks = &.{}, .absent = &.{} };
        }
        const keys = try a.alloc(i64, n * nk);
        var e = Encoded{
            .nk = nk,
            .keys = keys,
            .hkeys = if (self.has_str) try a.alloc(i64, n * nk) else keys,
            .masks = if (nulls) try a.alloc(u64, n) else &.{},
            .absent = if ((frozen and self.has_str) or self.want != null) try a.alloc(bool, n) else &.{},
        };
        @memset(e.masks, 0);
        @memset(e.absent, false);
        for (self.cols, self.kinds, 0..) |ci, kk, j| {
            const col = columns[ci];
            if (!self.native(j, col.ty.kind)) {
                cross(&e, j, kk, col, n);
            } else switch (kk) {
                .i64k => for (0..n) |r| {
                    keys[r * nk + j] = col.data.i64[r];
                },
                .i32k => for (0..n) |r| {
                    keys[r * nk + j] = col.data.i32[r];
                },
                .boolk => for (0..n) |r| {
                    keys[r * nk + j] = if (col.data == .b) @intFromBool(col.data.b[r]) else 0;
                },
                .f64k => for (0..n) |r| {
                    keys[r * nk + j] = keyhash.floatWord(col.data.f64[r]);
                },
                .strk => if (col.dict) |d| {
                    const ents = try self.dictIds(a, j, d, in, frozen);
                    for (0..n) |r| {
                        if (!col.validity.get(r)) continue;
                        self.putStr(&e, r, j, ents[d.codes[r]]);
                    }
                } else for (0..n) |r| {
                    if (!col.validity.get(r)) continue;
                    const s = col.data.bytes.at(r);
                    self.putStr(&e, r, j, if (frozen) in.lookup(s) else try in.id(s));
                },
            }
            if (!col.validity.allSet(n)) for (0..n) |r| {
                if (col.validity.get(r)) continue;
                e.masks[r] |= @as(u64, 1) << @intCast(j);
                keys[r * nk + j] = 0;
                if (self.has_str) e.hkeys[r * nk + j] = 0;
            };
            if (self.has_str and kk != .strk) for (0..n) |r| {
                e.hkeys[r * nk + j] = keys[r * nk + j];
            };
        }
        return e;
    }

    /// Each row's `Encoded.hash` into `out`, interning nothing: a string's word is its
    /// own hash, which its id carries (`strHash`), so a row may be placed by its
    /// partition before its strings are interned. Only keys of their own kinds, as an
    /// aggregate's are (`want` unset).
    pub fn hashes(self: Encoder, a: std.mem.Allocator, columns: []const column.Column, n: usize, out: []u64) !void {
        std.debug.assert(self.want == null);
        const nk = self.cols.len;
        const words = try a.alloc(i64, n * nk);
        const masks = try a.alloc(u64, n);
        @memset(masks, 0);
        for (self.cols, self.kinds, 0..) |ci, kk, j| {
            const col = columns[ci];
            switch (kk) {
                .i64k => for (0..n) |r| {
                    words[r * nk + j] = col.data.i64[r];
                },
                .i32k => for (0..n) |r| {
                    words[r * nk + j] = col.data.i32[r];
                },
                .boolk => for (0..n) |r| {
                    words[r * nk + j] = if (col.data == .b) @intFromBool(col.data.b[r]) else 0;
                },
                .f64k => for (0..n) |r| {
                    words[r * nk + j] = keyhash.floatWord(col.data.f64[r]);
                },
                .strk => for (0..n) |r| {
                    if (!col.validity.get(r)) continue;
                    const v = if (col.dict) |d| d.values[d.codes[r]] else col.data.bytes.at(r);
                    words[r * nk + j] = @bitCast(strHash(v));
                },
            }
            if (!col.validity.allSet(n)) for (0..n) |r| {
                if (col.validity.get(r)) continue;
                masks[r] |= @as(u64, 1) << @intCast(j);
                words[r * nk + j] = 0;
            };
        }
        for (out[0..n], 0..) |*h, r| h.* = fixedHash(words[r * nk ..][0..nk], masks[r]);
    }

    /// Column `j` of another kind than its words: numbers converted where they can be
    /// equal, every other row absent.
    fn cross(e: *Encoded, j: usize, kk: keyhash.KeyKind, col: column.Column, n: usize) void {
        for (0..n) |r| {
            if (!col.validity.get(r)) continue;
            const w: ?i64 = switch (kk) {
                .i64k => switch (col.ty.kind) {
                    .float => decimal.floatToInt(col.data.f64[r], .exact),
                    .decimal => decimal.intOf(column.decimals(col).at(r), .exact),
                    else => null,
                },
                .f64k => switch (col.ty.kind) {
                    .int => keyhash.floatWord(@floatFromInt(col.data.i64[r])),
                    .decimal => keyhash.floatWord(column.decimals(col).at(r).keyF64()),
                    else => null,
                },
                else => null,
            };
            if (w) |x| e.keys[r * e.nk + j] = x else e.absent[r] = true;
        }
    }

    fn putStr(_: Encoder, e: *Encoded, r: usize, j: usize, x: StrId) void {
        e.keys[r * e.nk + j] = x.id;
        e.hkeys[r * e.nk + j] = @bitCast(x.h);
        if (x.id == absent_id and e.absent.len > 0) e.absent[r] = true;
    }
};

test "direct: a record noted before the first batch seen has set the keys' base answers for no key after" {
    const a = std.testing.allocator;
    var d = try Direct.init(a, 1);
    defer d.deinit(a);
    d.base = @splat(0);
    var rec: [8]u8 = undefined;
    d.note(.{ .vals = &.{50}, .mask = 0 }, &rec, 3);
    var tails = [_]?[*]u8{null} ** 2;
    var pidx: [2]u8 = undefined;
    var keys = [_]i64{ 1000, 1050 };
    d.hits(.{ .nk = 1, .keys = &keys, .hkeys = &keys, .masks = &.{}, .absent = &.{} }, &tails, &pidx);
    try std.testing.expectEqual(@as(?[*]u8, null), tails[1]);
    d.note(.{ .vals = &.{1050}, .mask = 0 }, &rec, 3);
    d.hits(.{ .nk = 1, .keys = &keys, .hkeys = &keys, .masks = &.{}, .absent = &.{} }, &tails, &pidx);
    try std.testing.expectEqual(@as(?[*]u8, &rec), tails[1]);
    try std.testing.expect(tails[0] == null and pidx[1] == 3);
}

test "the first records of the partitions' stores lie at offsets of their own in a page, and a store's records stay put as it grows past its first block" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var seen = [_]bool{false} ** parts;
    for (0..parts) |p| {
        var own = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer own.deinit();
        var recs = RecBlocks.init(own.allocator(), 40);
        recs.skew = RecBlocks.skewOf(p);
        try recs.reserve(0);
        const at = @intFromPtr(recs.base(0));
        try std.testing.expect(std.mem.isAligned(at, @alignOf(Value)));
        const k = (at % RecBlocks.alike) / (RecBlocks.alike / parts);
        try std.testing.expect(!seen[k]);
        seen[k] = true;
        for (0..100) |i| {
            try recs.reserve(i);
            @memset(recs.base(i)[0..40], @intCast(i));
        }
        for (0..100) |i| for (recs.base(i)[0..40]) |x| try std.testing.expectEqual(@as(u8, @intCast(i)), x);
        try std.testing.expectEqual(at, @intFromPtr(recs.base(0)));
    }
}

test "a row's keys are the same bytes written from its columns or from its words, hash alike, and read back as its values" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0xb17e5);
    const rnd = prng.random();
    const kinds = [_]types.TypeKind{ .string, .int, .date, .bool, .float, .timestamp };
    const n = 500;
    var cols: [kinds.len]column.Column = undefined;
    var kks: [kinds.len]keyhash.KeyKind = undefined;
    for (kinds, &cols, &kks) |kind, *c, *kk| {
        kk.* = keyhash.keyKindOf(kind).?;
        var b = column.Builder.init(a, types.Type.init(kind).asNullable());
        for (0..n) |_| try b.append(if (rnd.uintLessThan(u8, 5) == 0) .null else switch (kind) {
            .string => blk: {
                const t = try a.alloc(u8, rnd.uintLessThan(usize, 40));
                rnd.bytes(t);
                break :blk .{ .string = t };
            },
            .int => .{ .int = @bitCast(rnd.int(u64)) },
            .timestamp => .{ .timestamp = rnd.intRangeAtMost(i64, -1 << 50, 1 << 50) },
            .date => .{ .date = rnd.intRangeAtMost(i32, -100_000, 100_000) },
            .bool => .{ .bool = rnd.boolean() },
            else => .{ .float = ([_]f64{ 0.0, -0.0, std.math.nan(f64), -1.5, 1e300 })[rnd.uintLessThan(usize, 5)] },
        });
        c.* = try b.finish();
    }
    const idx = [_]usize{ 0, 1, 2, 3, 4, 5 };
    var strs: ?*StrTable = null;
    var cache = StrCache{};
    const enc = try Encoder.init(a, &idx, &kks);
    const e = try enc.encode(a, &cols, n, .{ .table = &strs, .cache = &cache, .alloc = a }, false);
    const hs = try a.alloc(u64, n);
    try enc.hashes(a, &cols, n, hs);
    const want = try KeyBytes.encode(a, &cols, &idx, &.{}, n);
    var got: std.ArrayListUnmanaged(u8) = .empty;
    for (0..n) |r| {
        got.clearRetainingCapacity();
        try KeyBytes.putWords(&got, a, &kinds, e.key(r), strs);
        try std.testing.expectEqualSlices(u8, want.at(r), got.items);
        try std.testing.expectEqual(e.hash(r), hs[r]);
        var cells = KeyBytes.Cells{ .rest = want.at(r) };
        for (kinds, cols, 0..) |kind, c, j| switch (cells.next(column.storageOf(kind))) {
            .null => try std.testing.expect(!c.validity.get(r)),
            .text => |t| try std.testing.expectEqualStrings(c.data.bytes.at(r), t),
            .word => |w| try std.testing.expectEqual(e.key(r).vals[j], w),
        };
        try std.testing.expectEqual(@as(usize, 0), cells.rest.len);
    }
}

test "a bounded table clears when full, then skips probing while its cycles barely reduce" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const payload = NoPayload{};
    const Put = struct {
        fn put(tb: *GroupTable, s: *FixedStore(NoPayload), k: i64) !bool {
            const key = FixedKey{ .vals = &.{k}, .mask = 0 };
            const h = fixedHash(key.vals, 0);
            const f = try tb.getOrPut(h, key, s, @intCast(s.len));
            if (!f.found) {
                const nr = try s.push(h);
                nr.keys[0] = k;
                nr.mask.* = 0;
            }
            return f.found;
        }
    };

    var few = try GroupTable.initBounded(std.testing.allocator, 16, 16);
    defer few.deinit();
    var st_few = FixedStore(NoPayload).init(a, 1, &payload);
    for (0..400) |i| _ = try Put.put(&few, &st_few, @intCast(i % 5));
    try std.testing.expectEqual(@as(usize, 5), st_few.len);
    try std.testing.expectEqual(@as(u32, 0), few.skip);

    var twice = try GroupTable.initBounded(std.testing.allocator, 16, 16);
    defer twice.deinit();
    var st_twice = FixedStore(NoPayload).init(a, 1, &payload);
    for (0..24) |i| _ = try Put.put(&twice, &st_twice, @intCast(i / 2));
    try std.testing.expectEqual(@as(u32, 0), twice.skip);
    try std.testing.expect(!try Put.put(&twice, &st_twice, 0));
    try std.testing.expectEqual(@as(usize, 14), st_twice.len);

    var thin = try GroupTable.initBounded(std.testing.allocator, 16, 16);
    defer thin.deinit();
    var st_thin = FixedStore(NoPayload).init(a, 1, &payload);
    for (0..12) |k| try std.testing.expect(!try Put.put(&thin, &st_thin, @intCast(k)));
    try std.testing.expect(thin.skip > 0);
    try std.testing.expect(!try Put.put(&thin, &st_thin, 11));
    try std.testing.expectEqual(@as(usize, 13), st_thin.len);
    try std.testing.expectEqual(@as(usize, 1), thin.len);
}

test "a bounded table grows toward its max while its keys repeat, then clears" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const payload = NoPayload{};
    const Put = struct {
        fn put(tb: *GroupTable, s: *FixedStore(NoPayload), k: i64) !void {
            const key = FixedKey{ .vals = &.{k}, .mask = 0 };
            const h = fixedHash(key.vals, 0);
            const f = try tb.getOrPut(h, key, s, @intCast(s.len));
            if (!f.found) {
                const nr = try s.push(h);
                nr.keys[0] = k;
                nr.mask.* = 0;
            }
        }
    };

    var roomy = try GroupTable.initBounded(std.testing.allocator, 16, 64);
    defer roomy.deinit();
    var st_roomy = FixedStore(NoPayload).init(a, 1, &payload);
    for (0..80) |i| try Put.put(&roomy, &st_roomy, @intCast(i / 2));
    try std.testing.expectEqual(@as(usize, 64), roomy.entries.len);
    try std.testing.expectEqual(@as(usize, 40), st_roomy.len);
    try std.testing.expectEqual(@as(usize, 40), roomy.len);

    var capped = try GroupTable.initBounded(std.testing.allocator, 16, 32);
    defer capped.deinit();
    var st_capped = FixedStore(NoPayload).init(a, 1, &payload);
    for (0..80) |i| try Put.put(&capped, &st_capped, @intCast(i / 2));
    try std.testing.expectEqual(@as(usize, 32), capped.entries.len);
    try std.testing.expect(st_capped.len > 40);
    try std.testing.expect(capped.len < 40);
    try std.testing.expectEqual(@as(u32, 0), capped.skip);
}

/// A `probe` side for tests: each row's slot, a row of a missing key marked.
fn TestSide(comptime Store: type) type {
    return struct {
        tb: *GroupTable,
        st: *Store,
        slots: []u32,
        frozen: bool = false,
        misses: usize = 0,

        pub fn hit(c: *@This(), r: usize, _: u64, key: anytype, x: Hit(Store)) !void {
            if (Store == FixedStore(NoPayload)) {
                try std.testing.expectEqualSlices(i64, key.vals, x.rec.keys);
                try std.testing.expectEqual(key.mask, x.rec.mask.*);
            } else try std.testing.expect(keyhash.MultiKeyCtx.eql(.{}, key, x.rec.keys));
            c.slots[r] = x.slot;
        }

        pub fn miss(c: *@This(), r: usize, _: u64) !void {
            c.slots[r] = std.math.maxInt(u32);
            c.misses += 1;
        }
    };
}

test "Direct: two and three keys each take their own bits, from their own base; a key past its range, a NULL or a float misses" {
    var recs: [3]u8 = undefined;
    for ([_]usize{ 2, 3 }) |nk| {
        var d = try Direct.init(std.testing.allocator, nk);
        defer d.deinit(std.testing.allocator);
        const span: i64 = @as(i64, 1) << d.bits;
        var keys: [6]i64 = undefined;
        for (0..2) |r| for (0..nk) |j| {
            keys[r * nk + j] = 100 * @as(i64, @intCast(j)) + @as(i64, @intCast(r)) - 5;
        };
        d.prime(.{ .nk = nk, .keys = keys[0 .. 2 * nk], .hkeys = &.{}, .masks = &.{}, .absent = &.{} });
        const a = [_]i64{ -5, 95, 195 };
        const b = [_]i64{ -4, 95, 195 };
        const c = [_]i64{ -5, 96, 195 };
        const far = [_]i64{ -5 + span, 95, 195 };
        const below = [_]i64{ -6, 95, 195 };
        d.note(.{ .vals = a[0..nk], .mask = 0 }, recs[0..].ptr, 1);
        d.note(.{ .vals = b[0..nk], .mask = 0 }, recs[1..].ptr, 2);
        d.note(.{ .vals = c[0..nk], .mask = 0 }, recs[2..].ptr, 3);
        try std.testing.expectEqual(@as(?[*]u8, recs[0..].ptr), d.lookup(.{ .vals = a[0..nk], .mask = 0 }));
        try std.testing.expectEqual(@as(u8, 2), d.find(.{ .vals = b[0..nk], .mask = 0 }).?.part);
        try std.testing.expectEqual(@as(?[*]u8, recs[2..].ptr), d.lookup(.{ .vals = c[0..nk], .mask = 0 }));
        try std.testing.expectEqual(@as(?[*]u8, null), d.lookup(.{ .vals = far[0..nk], .mask = 0 }));
        try std.testing.expectEqual(@as(?[*]u8, null), d.lookup(.{ .vals = below[0..nk], .mask = 0 }));
        try std.testing.expectEqual(@as(?[*]u8, null), d.lookup(.{ .vals = a[0..nk], .mask = 1 }));
    }
    try std.testing.expect(Direct.serves(&.{ .i64k, .i64k }));
    try std.testing.expect(!Direct.serves(&.{ .i64k, .f64k }));
    try std.testing.expect(!Direct.serves(&.{.boolk}));
    try std.testing.expect(Direct.serves(&.{ .boolk, .i32k }));
    try std.testing.expect(!Direct.serves(&.{ .i64k, .i64k, .i64k, .i64k, .i64k }));
}

test "probe: two-column keys with NULLs just past each table bound keep one record a key, frozen tables miss new keys" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const payload = NoPayload{};
    for ([_]usize{ 1 << 10, few_groups, Direct.len }) |bound| {
        const nkeys = bound + 1;
        const n = 2 * nkeys + 7;
        const keys = try a.alloc(i64, 2 * n);
        const masks = try a.alloc(u64, n);
        const hashes = try a.alloc(u64, n);
        for (0..n) |r| {
            const k = (r * 7919) % nkeys;
            keys[2 * r] = @intCast(k / 3);
            keys[2 * r + 1] = if (k % 3 == 0) 0 else @intCast(k % 3);
            masks[r] = if (k % 3 == 0) 2 else 0;
            hashes[r] = fixedHash(keys[2 * r ..][0..2], masks[r]);
        }
        const runs = Runs(i64).over(2, &.{}, hashes, keys, masks);
        var tb = try GroupTable.init(std.testing.allocator, 16);
        defer tb.deinit();
        var st = FixedStore(NoPayload).init(a, 2, &payload);
        var side = TestSide(FixedStore(NoPayload)){ .tb = &tb, .st = &st, .slots = try a.alloc(u32, n) };
        try probe(FixedStore(NoPayload), .alias, &runs, 0, n, &side);
        try std.testing.expectEqual(nkeys, st.len);
        for (0..n - nkeys) |r| try std.testing.expectEqual(side.slots[r], side.slots[r + nkeys]);

        var bounded = try GroupTable.initBounded(std.testing.allocator, 1 << 10, 1 << 10);
        defer bounded.deinit();
        var bst = FixedStore(NoPayload).init(a, 2, &payload);
        var bside = TestSide(FixedStore(NoPayload)){ .tb = &bounded, .st = &bst, .slots = try a.alloc(u32, n) };
        try probe(FixedStore(NoPayload), .alias, &runs, 0, n, &bside);
        try std.testing.expect(bst.len >= nkeys);

        const held = try a.dupe(u32, side.slots);
        for (0..n) |r| if (r % 2 == 0) {
            keys[2 * r] += @intCast(bound);
            hashes[r] = fixedHash(keys[2 * r ..][0..2], masks[r]);
        };
        side.frozen = true;
        try probe(FixedStore(NoPayload), .alias, &runs, 0, n, &side);
        try std.testing.expectEqual(nkeys, st.len);
        try std.testing.expectEqual((n + 1) / 2, side.misses);
        for (0..n) |r| if (r % 2 == 1) try std.testing.expectEqual(held[r], side.slots[r]);
    }
}

test "grow: a cancelled run stops a rehash, the table and its records left whole" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const payload = NoPayload{};
    const n: usize = 200;
    const keys = try a.alloc(i64, n);
    const masks = try a.alloc(u64, n);
    const hashes = try a.alloc(u64, n);
    for (0..n) |r| {
        keys[r] = @intCast(r);
        masks[r] = 0;
        hashes[r] = fixedHash(keys[r..][0..1], 0);
    }
    const runs = Runs(i64).over(1, &.{}, hashes, keys, masks);
    var tb = try GroupTable.init(std.testing.allocator, 16);
    defer tb.deinit();
    var st = FixedStore(NoPayload).init(a, 1, &payload);
    var side = TestSide(FixedStore(NoPayload)){ .tb = &tb, .st = &st, .slots = try a.alloc(u32, n) };
    driver.requestAbort();
    const stopped = probe(FixedStore(NoPayload), .alias, &runs, 0, n, &side);
    driver.resetAbort();
    try std.testing.expectError(error.Aborted, stopped);
    try std.testing.expect(st.len > 0 and st.len < n);
    try probe(FixedStore(NoPayload), .alias, &runs, 0, n, &side);
    try std.testing.expectEqual(n, st.len);
}

test "probe: boxed string keys are copied once a key and found again" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const payload = NoPayload{};
    const n = 3000;
    const vals = try a.alloc(Value, 2 * n);
    const hashes = try a.alloc(u64, n);
    for (0..n) |r| {
        vals[2 * r] = .{ .string = try std.fmt.allocPrint(a, "k{d}", .{r % 1025}) };
        vals[2 * r + 1] = if (r % 1025 % 5 == 0) .null else .{ .float = if (r % 2 == 0) -0.0 else 0.0 };
        hashes[r] = keyhash.MultiKeyCtx.hash(.{}, vals[2 * r ..][0..2]);
    }
    var tb = try GroupTable.init(std.testing.allocator, 16);
    defer tb.deinit();
    var st = GroupStore(NoPayload).init(a, 2, &payload);
    var side = TestSide(GroupStore(NoPayload)){ .tb = &tb, .st = &st, .slots = try a.alloc(u32, n) };
    try probe(GroupStore(NoPayload), .canon, &Runs(Value).over(2, &.{}, hashes, vals, &.{}), 0, n, &side);
    try std.testing.expectEqual(@as(usize, 1025), st.len);
    for (0..st.len) |i| {
        const k = st.at(i).keys;
        try std.testing.expect(k[0].string.ptr != vals[2 * i].string.ptr);
        if (k[1] == .float) try std.testing.expectEqual(@as(u64, 0), @as(u64, @bitCast(k[1].float)));
    }
}

test "cross: a FLOAT read as an INT word is textconv's exact float-to-int, as the old intOf" {
    const Old = struct {
        fn intOf(x: f64) ?i64 {
            if (!(x >= -9223372036854775808.0 and x < 9223372036854775808.0) or @trunc(x) != x) return null;
            return @intFromFloat(x);
        }
    };
    const edge = [_]f64{
        0,                     -0.0,                   1,                       -1,                         0.5,                -0.5,
        1.0000000000000002,    0x1p53,                 0x1p53 + 2,              -0x1p53,                    0x1p62,             0x1p63,
        -0x1p63,               0x1p63 - 1024,          -0x1p63 - 2048,          std.math.inf(f64),          -std.math.inf(f64), std.math.nan(f64),
        -std.math.nan(f64),    std.math.floatMax(f64), -std.math.floatMax(f64), std.math.floatMin(f64),     1e300,              123456789.0,
        9223372036854774784.0, -123456789.25,          -9223372036854775808.0,  std.math.floatTrueMin(f64),
    };
    for (edge) |x| try std.testing.expectEqual(Old.intOf(x), decimal.floatToInt(x, .exact));
    var prng = std.Random.DefaultPrng.init(0x1d0f);
    const rand = prng.random();
    for (0..100_000) |_| {
        const x: f64 = @bitCast(rand.int(u64));
        try std.testing.expectEqual(Old.intOf(x), decimal.floatToInt(x, .exact));
        const y = @trunc(@as(f64, @floatFromInt(rand.int(i64))) / @as(f64, @floatFromInt(@as(u64, 1) << rand.int(u6))));
        try std.testing.expectEqual(Old.intOf(y), decimal.floatToInt(y, .exact));
    }
}

test "hashBatch: each row's boxed keys and their MultiKeyCtx hash" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var ib = column.Builder.init(a, types.Type.init(.int));
    var sb = column.Builder.init(a, types.Type.init(.string));
    for ([_]?i64{ 1, null, 3 }, [_]?[]const u8{ "x", "y", null }) |i, s| {
        try ib.append(if (i) |x| .{ .int = x } else .null);
        try sb.append(if (s) |x| .{ .string = x } else .null);
    }
    const cols = [_]column.Column{ try ib.finish(), try sb.finish() };
    var probes: [6]Value = undefined;
    var hashes: [3]u64 = undefined;
    hashBatch(&cols, &.{ 1, 0 }, 3, &probes, &hashes);
    for (0..3) |r| {
        const want = [_]Value{ cols[1].getValue(r), cols[0].getValue(r) };
        try std.testing.expect(keyhash.MultiKeyCtx.eql(.{}, &want, probes[2 * r ..][0..2]));
        try std.testing.expectEqual(keyhash.MultiKeyCtx.hash(.{}, &want), hashes[r]);
    }
}

test "encode: a key with no word of the kind it meets is absent on a building side too, not written past an empty slice" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var b = try column.Builder.initCapacity(a, types.Type.decimal(10, 1), 2);
    try b.append(.{ .decimal = .{ .unscaled = 30, .scale = 1 } });
    try b.append(.{ .decimal = .{ .unscaled = 35, .scale = 1 } });
    const cols = [_]column.Column{try b.finish()};
    var enc = try Encoder.init(a, &.{0}, &.{.i64k});
    enc.want = &.{.int};
    var table: ?*StrTable = null;
    var cache: StrCache = .{};
    const in = Interner{ .table = &table, .cache = &cache, .alloc = a };
    const e = try enc.encode(a, &cols, 2, in, false);
    try std.testing.expectEqual(@as(i64, 3), e.keys[0]);
    try std.testing.expectEqualSlices(bool, &.{ false, true }, e.absent);
}

test "an interner whose cache is dropped takes ids from the shared table and looks strings up there, never interning on lookup" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var table: ?*StrTable = null;
    defer if (table) |t| t.deinit();
    var cache: StrCache = .{};
    const in = Interner{ .table = &table, .cache = &cache, .alloc = a };
    const before = try in.id("kept");
    cache.off = true;
    cache.map = .empty;
    try std.testing.expectEqual(before.id, (try in.id("kept")).id);
    const after = try in.id("new");
    try std.testing.expect(after.id != before.id);
    try std.testing.expectEqual(before.id, in.lookup("kept").id);
    try std.testing.expectEqual(after.id, in.lookup("new").id);
    try std.testing.expectEqual(absent_id, in.lookup("never").id);
    try std.testing.expectEqual(absent_id, in.lookup("never").id);
}

test "Encoder.hashes gives each row the hash its encoding does, interning nothing" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var ib = column.Builder.init(a, types.Type.init(.int).asNullable());
    var fb = column.Builder.init(a, types.Type.init(.float));
    var bb = column.Builder.init(a, types.Type.init(.bool));
    var db = column.Builder.init(a, types.Type.init(.date).asNullable());
    var sb = column.Builder.init(a, types.Type.init(.string).asNullable());
    const texts = [_]?[]const u8{ "x", null, "y", "x", "" };
    for (texts, 0..) |t, r| {
        try ib.append(if (r == 1) .null else .{ .int = @as(i64, @intCast(r)) * 1_000_003 - 7 });
        try fb.append(.{ .float = if (r == 2) -0.0 else @as(f64, @floatFromInt(r)) / 3 });
        try bb.append(.{ .bool = r % 2 == 0 });
        try db.append(if (r == 3) .null else .{ .date = @intCast(r * 400) });
        try sb.append(if (t) |x| .{ .string = x } else .null);
    }
    const spelled = try sb.finish();
    const dict = try a.create(column.Column.Dict);
    dict.* = .{ .values = &.{ "y", "x", "" }, .codes = &.{ 1, 0, 0, 1, 2 }, .id = 3 };
    var coded = spelled;
    coded.dict = dict;
    coded.codes_only = true;
    const cols = [_]column.Column{ try ib.finish(), try fb.finish(), try bb.finish(), try db.finish(), spelled, coded };
    const kinds = [_]keyhash.KeyKind{ .i64k, .f64k, .boolk, .i32k, .strk, .strk };
    for ([_][]const usize{ &.{0}, &.{ 0, 4 }, &.{ 1, 2, 3, 5 }, &.{ 5, 4, 0, 3 } }) |idx| {
        var k: [4]keyhash.KeyKind = undefined;
        for (idx, k[0..idx.len]) |ci, *x| x.* = kinds[ci];
        const enc = try Encoder.init(a, idx, k[0..idx.len]);
        var strs: ?*StrTable = null;
        var cache: StrCache = .{};
        defer if (strs) |t| t.deinit();
        const e = try enc.encode(a, &cols, texts.len, .{ .table = &strs, .cache = &cache, .alloc = a }, false);
        var got: [texts.len]u64 = undefined;
        try enc.hashes(a, &cols, texts.len, &got);
        for (got, 0..) |h, r| try std.testing.expectEqual(e.hash(r), h);
    }
}

test "hashColumns: equal keys hash alike across INT and FLOAT, coded and spelled text" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var ib = column.Builder.init(a, types.Type.init(.int));
    var fb = column.Builder.init(a, types.Type.init(.float));
    var sb = column.Builder.init(a, types.Type.init(.string));
    for ([_]?i64{ 2, null, 0 }, [_]?f64{ 2, null, -0.0 }, [_]?[]const u8{ "x", null, "y" }) |i, f, s| {
        try ib.append(if (i) |x| .{ .int = x } else .null);
        try fb.append(if (f) |x| .{ .float = x } else .null);
        try sb.append(if (s) |x| .{ .string = x } else .null);
    }
    const spelled = try sb.finish();
    const dict = try a.create(column.Column.Dict);
    dict.* = .{ .values = &.{ "y", "x" }, .codes = &.{ 1, 0, 0 } };
    var coded = spelled;
    coded.dict = dict;
    coded.codes_only = true;
    const ints = [_]column.Column{ try ib.finish(), spelled };
    const floats = [_]column.Column{ try fb.finish(), coded };
    var hi: [3]u64 = undefined;
    var hf: [3]u64 = undefined;
    hashColumns(&ints, &.{ 0, 1 }, 3, &hi);
    hashColumns(&floats, &.{ 0, 1 }, 3, &hf);
    try std.testing.expectEqualSlices(u64, &hi, &hf);
    try std.testing.expect(hi[0] != hi[1] and hi[1] != hi[2] and hi[0] != hi[2]);

    const ids = try a.create(column.Column.Dict);
    ids.* = .{ .values = dict.values, .codes = dict.codes, .id = 7 };
    var held = coded;
    held.dict = ids;
    var told = spelled;
    told.dict = ids;
    const memoed = [_]column.Column{ floats[0], held };
    const viewed = [_]column.Column{ floats[0], told };
    var hasher = try ColumnHasher.init(std.testing.allocator, 2);
    defer hasher.deinit(std.testing.allocator);
    for (0..2) |_| {
        var hm: [3]u64 = undefined;
        try hasher.hash(std.testing.allocator, &memoed, &.{ 0, 1 }, 3, &hm);
        try std.testing.expectEqualSlices(u64, &hi, &hm);
        try hasher.hash(std.testing.allocator, &viewed, &.{ 0, 1 }, 3, &hm);
        try std.testing.expectEqualSlices(u64, &hi, &hm);
    }
}

test "KeyBytes: equal keys encode alike, NULL apart from empty text, text split apart" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var fb = column.Builder.init(a, types.Type.init(.float));
    var sb = column.Builder.init(a, types.Type.init(.string));
    var tb = column.Builder.init(a, types.Type.init(.string));
    for ([_]f64{ 0.0, -0.0, 1, 1, 1 }, [_]?[]const u8{ "x", "x", "", null, "ab" }, [_][]const u8{ "y", "y", "q", "q", "c" }) |f, s, t| {
        try fb.append(.{ .float = f });
        try sb.append(if (s) |x| .{ .string = x } else .null);
        try tb.append(.{ .string = t });
    }
    var cb = column.Builder.init(a, types.Type.init(.string));
    try cb.append(.{ .string = "a" });
    var db = column.Builder.init(a, types.Type.init(.string));
    try db.append(.{ .string = "bc" });
    var one = column.Builder.init(a, types.Type.init(.float));
    try one.append(.{ .float = 1 });
    const cols = [_]column.Column{ try fb.finish(), try sb.finish(), try tb.finish() };
    const kb = try KeyBytes.encode(a, &cols, &.{ 0, 1, 2 }, &.{}, 5);
    try std.testing.expectEqualStrings(kb.at(0), kb.at(1));
    try std.testing.expect(!std.mem.eql(u8, kb.at(2), kb.at(3)));
    const split = [_]column.Column{ try one.finish(), try cb.finish(), try db.finish() };
    const ks = try KeyBytes.encode(a, &split, &.{ 0, 1, 2 }, &.{}, 1);
    try std.testing.expect(!std.mem.eql(u8, kb.at(4), ks.at(0)));

    var spelled = column.Builder.init(a, types.Type.init(.string));
    for ([_][]const u8{ "x", "y" }) |s| try spelled.append(.{ .string = s });
    const words = try spelled.finish();
    var coded = words;
    const dict = try a.create(column.Column.Dict);
    dict.* = .{ .values = &.{ "y", "x" }, .codes = &.{ 1, 0 } };
    coded.dict = dict;
    coded.codes_only = true;
    const plain = [_]column.Column{words};
    const dcol = [_]column.Column{coded};
    const kp = try KeyBytes.encode(a, &plain, &.{0}, &.{ 1, 0 }, 2);
    const kd = try KeyBytes.encode(a, &dcol, &.{0}, &.{ 1, 0 }, 2);
    try std.testing.expectEqualStrings(kp.at(0), kd.at(0));
    try std.testing.expectEqualStrings(kp.at(1), kd.at(1));
}

test "repeats: a row whose key and nulls are the row before's, and nothing where few are" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var one = [_]i64{ 5, 5, 0, 0, 7, 7 };
    var nulls = [_]u64{ 0, 0, 0, 1, 0, 0 };
    var e = Encoded{ .nk = 1, .keys = &one, .hkeys = &one, .masks = &nulls, .absent = &.{} };
    try std.testing.expectEqualSlices(bool, &.{ false, true, false, false, false, true }, try e.repeats(a, 6));
    e.masks = &.{};
    try std.testing.expectEqualSlices(bool, &.{ false, true, false, true, false, true }, try e.repeats(a, 6));
    var gone = [_]bool{ false, false, true, false, false, false };
    e.absent = &gone;
    try std.testing.expectEqualSlices(bool, &.{ false, true, false, false, false, true }, try e.repeats(a, 6));
    var two = [_]i64{ 1, 2, 1, 2, 1, 3, 2, 3 };
    e = .{ .nk = 2, .keys = &two, .hkeys = &two, .masks = &.{}, .absent = &.{} };
    try std.testing.expectEqualSlices(bool, &.{ false, true, false, false }, try e.repeats(a, 4));
    var apart = [_]i64{ 1, 2, 3, 4, 5, 5 };
    e = .{ .nk = 1, .keys = &apart, .hkeys = &apart, .masks = &.{}, .absent = &.{} };
    try std.testing.expectEqual(@as(usize, 0), (try e.repeats(a, 6)).len);
    try std.testing.expectEqual(@as(usize, 0), (try e.repeats(a, 0)).len);
}
