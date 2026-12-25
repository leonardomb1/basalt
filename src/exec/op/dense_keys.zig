//! A join's build keys as a bitmap over the range they span, in the place of a hash
//! table: for fixed-width keys whose words lie close enough together that a bit for each
//! value of the range takes no more memory than hashed slots would (`spread`), as ids
//! and dates mostly do, filtered or not. A key is looked up by where it lies: its bit
//! says whether a build row holds it, and the bits set before it, counted up to its word
//! as the bitmap is made, which key it is in key order. `rows` gives that key's first
//! build row, and is not needed when the build came in key order with no key twice, as a
//! table read by its primary key does. Several keys are laid out as the digits of one
//! number, each over its own span, or only one of them is, the index then comparing the
//! others' places.

const keytable = @import("../keytable.zig");
const par = @import("../par.zig");
const platform = @import("../../base/platform.zig");
const std = @import("std");

/// The range at most, as many times the rows, and the range taken whatever they are.
const spread = 128;
const floor = 1 << 20;

/// The rows a thread takes at a time; a test's are fewer.
const chunk = if (@import("builtin").is_test) 1 << 8 else 1 << 16;

/// Which of the keys encoded: all of them, one, or all but one.
pub const Which = union(enum) { all, only: usize, but: usize };

/// The places of some keys over the range they span: the digits of one number.
pub const Spans = struct {
    of: []const Span,
    /// The place of a key out of the range: past every other.
    none: u32,

    /// The key `at` among those encoded: its least word, how many words from it on it may
    /// take, and what each counts for in the place.
    const Span = struct { at: usize, lo: i64, size: u64, stride: u64 };

    /// Those of `e`'s keys, the rows `dropped` marks left out, or null when their range
    /// is past `most` or no row is left.
    pub fn over(a: std.mem.Allocator, e: keytable.Encoded, which: Which, dropped: []const bool, most: u64) !?Spans {
        const whole = std.mem.indexOfScalar(bool, dropped, true) == null;
        var of = std.array_list.Managed(Span).init(a);
        var range: u64 = 1;
        for (0..e.nk) |j| {
            switch (which) {
                .all => {},
                .only => |k| if (j != k) continue,
                .but => |k| if (j == k) continue,
            }
            var lo: i64 = std.math.maxInt(i64);
            var hi: i64 = std.math.minInt(i64);
            if (e.nk == 1 and whole) {
                for (e.keys[0..dropped.len]) |k| {
                    lo = @min(lo, k);
                    hi = @max(hi, k);
                }
            } else for (dropped, 0..) |d, r| if (!d) {
                lo = @min(lo, e.keys[r * e.nk + j]);
                hi = @max(hi, e.keys[r * e.nk + j]);
            };
            if (hi < lo) return null;
            const size = @as(u64, @bitCast(hi -% lo)) +| 1;
            try of.append(.{ .at = j, .lo = lo, .size = size, .stride = range });
            range *|= size;
        }
        if (range > @min(most, std.math.maxInt(u32) - 64)) return null;
        return .{ .of = try of.toOwnedSlice(), .none = @intCast(std.mem.alignForward(u64, range, 64)) };
    }

    /// Where each of `e`'s `n` rows' key lies: `none` for one out of the range, null, or
    /// with no word there.
    pub fn places(self: Spans, a: std.mem.Allocator, e: keytable.Encoded, n: usize) ![]u32 {
        const out = try a.alloc(u32, n);
        if (e.nk == 1) {
            const lo = self.of[0].lo;
            const none: u64 = self.none;
            for (out, e.keys[0..n]) |*o, k| o.* = @intCast(@min(@as(u64, @bitCast(k -% lo)), none));
        } else {
            @memset(out, 0);
            for (self.of) |s| for (out, 0..) |*o, r| {
                const at = @as(u64, @bitCast(e.keys[r * e.nk + s.at] -% s.lo));
                o.* = if (at < s.size and o.* != self.none) o.* + @as(u32, @intCast(at * s.stride)) else self.none;
            };
        }
        for (e.masks, out[0..e.masks.len]) |m, *o| if (m != 0) {
            o.* = self.none;
        };
        for (e.absent, out[0..e.absent.len]) |x, *o| if (x) {
            o.* = self.none;
        };
        return out;
    }
};

pub const DenseKeys = struct {
    spans: Spans,
    /// The bitmap, and after it one word with no bit set, where `none` lands.
    words: []const Word,
    /// Each distinct key's first build row, in key order; empty when that is its place.
    rows: []const u32 = &.{},
    count: usize,

    const Word = extern struct { bits: u64 = 0, before: u64 = 0 };

    /// The rows of the index being made: each one's place, `none` for a row left out,
    /// how many are not, and whether they came in key order with no key twice.
    pub const Placed = struct { keys: DenseKeys, places: []u32, indexed: usize, in_order: bool };

    /// The set over those of `e`'s keys, the rows `dropped` marks left out, or null when
    /// they lie too far apart. `rows` is still to be filled (`fillRows`) unless they came
    /// in order.
    pub fn init(a: std.mem.Allocator, scratch: std.mem.Allocator, e: keytable.Encoded, which: Which, dropped: []const bool, threads: usize) !?Placed {
        const n = dropped.len;
        const indexed = n - std.mem.count(bool, dropped, &.{true});
        const spans = (try Spans.over(a, e, which, dropped, @max(floor, spread *| n))) orelse return null;
        const words = try a.alloc(Word, spans.none / 64 + 1);
        @memset(words, .{});
        var self = DenseKeys{ .spans = spans, .words = words, .count = 0 };
        const places = try spans.places(scratch, e, n);
        if (indexed < n) for (dropped, places) |d, *p| if (d) {
            p.* = spans.none;
        };
        var f = Fill{ .places = places, .words = words, .nc = par.chunks(n, chunk), .none = spans.none };
        if (threads > 1 and f.nc > 1) try par.each(threads, f.nc, &f, Fill.shared) else for (places) |p| {
            if (p != spans.none) words[p >> 6].bits |= @as(u64, 1) << @intCast(p & 63);
        }
        var set: u64 = 0;
        for (words) |*w| {
            w.before = set;
            set += @popCount(w.bits);
        }
        self.count = @intCast(set);
        const in_order = self.count == n and std.sort.isSorted(u32, places, {}, std.sort.asc(u32));
        return .{ .keys = self, .places = places, .indexed = indexed, .in_order = in_order };
    }

    /// Fills `rows` for the build rows at `places`; `next` then chains the rows of a key
    /// met more than once, in build order, 1 + the row that follows (0 for none), and is
    /// empty when none is. `places` is used up.
    pub fn fillRows(self: *DenseKeys, a: std.mem.Allocator, places: []u32, next: []u32, threads: usize) !void {
        const rows = try a.alloc(u32, self.count);
        self.rows = rows;
        var f = Rows{ .keys = self, .places = places, .rows = rows, .next = next };
        f.nc = if (threads > 1) par.chunks(places.len, chunk) else 1;
        if (next.len == 0) return par.each(threads, f.nc, &f, Rows.unique);
        @memset(rows, 0);
        try par.each(threads, f.nc, &f, Rows.rankAll);
        f.nc = @min(threads, f.nc);
        try par.each(threads, f.nc, &f, Rows.chained);
        for (f.rows) |*r| r.* -= 1;
    }

    const Fill = struct {
        places: []const u32,
        words: []Word,
        nc: usize,
        none: u32,

        /// Chunk `c` of the rows, a bit already set left alone: lanes that all wrote the
        /// words of keys met often would wait on each other.
        fn shared(f: *Fill, c: usize) void {
            const r0, const r1 = par.bounds(f.places.len, f.nc, c);
            for (f.places[r0..r1]) |p| if (p != f.none) {
                const bits: *platform.Atomic(u64) = @ptrCast(&f.words[p >> 6].bits);
                const bit = @as(u64, 1) << @intCast(p & 63);
                if (bits.load(.monotonic) & bit == 0) _ = bits.fetchOr(bit, .monotonic);
            };
        }
    };

    const Rows = struct {
        keys: *const DenseKeys,
        places: []u32,
        rows: []u32,
        next: []u32,
        nc: usize = 1,

        fn unique(f: *Rows, c: usize) void {
            const r0, const r1 = par.bounds(f.places.len, f.nc, c);
            for (f.places[r0..r1], r0..) |p, r| if (f.keys.rank(p)) |k| {
                f.rows[k] = @intCast(r);
            };
        }

        /// Each row's place turned into which key it is, past them all for no key.
        fn rankAll(f: *Rows, c: usize) void {
            const r0, const r1 = par.bounds(f.places.len, f.nc, c);
            for (f.places[r0..r1]) |*p| p.* = @intCast(f.keys.rank(p.*) orelse f.rows.len);
        }

        /// Chunk `c` its own stretch of the keys, over every row in reverse, so
        /// prepending leaves a key's chain in build order; `rows` holds 1 + the row.
        fn chained(f: *Rows, c: usize) void {
            const k0, const k1 = par.bounds(f.rows.len, f.nc, c);
            var r = f.places.len;
            while (r > 0) {
                r -= 1;
                const k = f.places[r];
                if (k < k0 or k >= k1) continue;
                f.next[r] = f.rows[k];
                f.rows[k] = @intCast(r + 1);
            }
        }
    };

    pub inline fn holds(self: *const DenseKeys, place: u32) bool {
        return self.words[place >> 6].bits >> @intCast(place & 63) & 1 != 0;
    }

    /// Which key in key order the one at `place` is; for one not held, some other's.
    pub inline fn before(self: *const DenseKeys, place: u32) usize {
        const w = self.words[place >> 6];
        return @intCast(w.before + @popCount(w.bits & ((@as(u64, 1) << @intCast(place & 63)) - 1)));
    }

    inline fn rank(self: *const DenseKeys, place: u32) ?usize {
        return if (self.holds(place)) self.before(place) else null;
    }

    /// The first build row holding the key at `place`.
    pub inline fn row(self: *const DenseKeys, place: u32) ?usize {
        const k = self.rank(place) orelse return null;
        return if (self.rows.len == 0) k else self.rows[k];
    }

    /// Asks for the word a lookup of `place` reads, when the bitmap is past the caches.
    pub inline fn prefetch(self: *const DenseKeys, place: u32) void {
        @prefetch(&self.words[place >> 6], .{ .rw = .read, .locality = 3 });
    }

    /// Whether lookups in no order would mostly miss the caches.
    pub fn far(self: *const DenseKeys) bool {
        return self.words.len > 1 << 15;
    }
};

test "dense keys: every key found at its row, chains in build order, others not held" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rng = std.Random.DefaultPrng.init(7);
    const r = rng.random();
    for (0..150) |round| {
        const nk = 1 + round % 3;
        const n = r.intRangeAtMost(usize, 1, if (round % 10 == 0) 3000 else 300);
        const threads: usize = if (round % 2 == 0) 1 else 4;
        const span: i64 = if (nk == 1) @intCast(@max(4, n * r.intRangeAtMost(usize, 1, 9))) else 40;
        const lo: i64 = if (round % 5 == 0) std.math.minInt(i64) + 3 else r.intRangeAtMost(i64, -500, 500);
        const keys = try a.alloc(i64, n * nk);
        for (keys, 0..) |*k, i| k.* = lo + if (round % 4 == 3 and nk == 1) @as(i64, @intCast(i * 2)) else r.intRangeLessThan(i64, 0, span);
        const dropped = try a.alloc(bool, n);
        for (dropped) |*d| d.* = round % 3 == 0 and r.uintLessThan(u8, 9) == 0;
        const e = keytable.Encoded{ .nk = nk, .keys = keys, .hkeys = keys, .masks = &.{}, .absent = &.{} };
        var made = (try DenseKeys.init(a, a, e, .all, dropped, threads)) orelse continue;
        const next = try a.alloc(u32, if (made.keys.count < made.indexed) n else 0);
        @memset(next, 0);
        if (!made.in_order) try made.keys.fillRows(a, made.places, next, threads);

        var firsts = std.AutoHashMap([3]i64, usize).init(a);
        var last = std.AutoHashMap([3]i64, usize).init(a);
        for (0..n) |i| {
            if (dropped[i]) continue;
            var k: [3]i64 = @splat(0);
            @memcpy(k[0..nk], keys[i * nk ..][0..nk]);
            if (last.get(k)) |p| try std.testing.expectEqual(i + 1, next[p]) else try firsts.put(k, i);
            try last.put(k, i);
        }
        try std.testing.expectEqual(firsts.count(), made.keys.count);
        const asked = try a.alloc(i64, 500 * nk);
        for (asked) |*k| k.* = if (r.uintLessThan(u8, 20) == 0) r.int(i64) else lo +| r.intRangeAtMost(i64, -9, span + 9);
        const at = try made.keys.spans.places(a, .{ .nk = nk, .keys = asked, .hkeys = asked, .masks = &.{}, .absent = &.{} }, 500);
        for (at, 0..) |p, i| {
            var k: [3]i64 = @splat(0);
            @memcpy(k[0..nk], asked[i * nk ..][0..nk]);
            try std.testing.expectEqual(firsts.get(k), made.keys.row(p));
        }
        _ = ar.reset(.retain_capacity);
    }
}
