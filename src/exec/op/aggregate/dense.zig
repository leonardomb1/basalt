//! A lane's groups by where their key lies. For one whole-number key (an id, a date)
//! whose values lie close together, every value of a window over them has its state at
//! its own place, so a row finds its group by a subtraction, with no key hashed,
//! compared or stored. The window opens once the rows folded are worth its width
//! (`worth`), and grows with the keys while they stay so; a row past it, or with a null
//! key, is folded as before. At the end its groups join the lane's partitions (`spread`):
//! one met before the window reached it is then there twice, as a lane's partition may
//! hold a key, and the merge puts them together.

const Aggregate = @import("../aggregate.zig").Aggregate;
const FixedStore = Aggregate.FixedStore;
const FoldPart = Aggregate.FoldPart;
const Layout = Aggregate.Layout;
const keyhash = @import("../../keyhash.zig");
const keytable = @import("../../keytable.zig");
const std = @import("std");

pub const Dense = struct {
    gpa: std.mem.Allocator,
    layout: *const Layout,
    /// The bytes its states may take.
    most: usize,
    /// Whether a state no row was folded into is all zeros.
    zeros: bool,
    base: i64 = 0,
    /// The window's width, a whole number of `seen`'s words; 0 until it opens.
    width: usize = 0,
    states: []align(16) u8 = &.{},
    seen: []u64 = &.{},
    rows: usize = 0,
    lo: i64 = std.math.maxInt(i64),
    hi: i64 = std.math.minInt(i64),

    /// The values a window may span for each row folded.
    const worth = 4;

    /// The bytes one lane's window may take; and several lanes' together, which are to
    /// stay in the cache they share: past it, rows sorted by partition fold faster.
    const alone_most = 64 << 20;
    const lanes_most = 16 << 20;

    /// Whether a fold by `kinds` into `layout` can have one: a state keeps nothing outside
    /// itself, and no pairs that name its group's number.
    pub fn serves(kinds: []const keyhash.KeyKind, layout: *const Layout) bool {
        if (kinds.len != 1 or (kinds[0] != .i64k and kinds[0] != .i32k) or layout.ord or layout.size == 0) return false;
        for (layout.kernels) |k| if (k.own != null) return false;
        return true;
    }

    /// The bytes a window may take on each of `lanes`, under a run's `budget`, 0 for none.
    pub fn share(lanes: usize, budget: usize) usize {
        const most: usize = if (lanes <= 1) alone_most else lanes_most / lanes;
        return if (budget == 0) most else @min(most, budget / @max(lanes, 1) / 4);
    }

    pub fn init(gpa: std.mem.Allocator, layout: *const Layout, most: usize) Dense {
        return .{ .gpa = gpa, .layout = layout, .most = most, .zeros = std.mem.allEqual(u64, layout.empty, 0) };
    }

    pub fn deinit(self: *Dense) void {
        self.gpa.free(self.states);
        self.gpa.free(self.seen);
        self.states = &.{};
        self.seen = &.{};
        self.width = 0;
    }

    /// The state of each of `e`'s rows whose key the window holds, once it was widened for
    /// them where that is worth it; the others' left as they are. False once the keys
    /// have moved past what it may hold, most of these rows outside it.
    pub fn hits(self: *Dense, e: keytable.Encoded, tails: []?[*]u8, pidx: []u8) !bool {
        const keys = e.keys[0..tails.len];
        var lo: i64 = std.math.maxInt(i64);
        var hi: i64 = std.math.minInt(i64);
        if (e.masks.len == 0) {
            for (keys) |k| {
                lo = @min(lo, k);
                hi = @max(hi, k);
            }
        } else for (keys, e.masks) |k, m| if (m == 0) {
            lo = @min(lo, k);
            hi = @max(hi, k);
        };
        self.rows += keys.len;
        if (lo > hi) return true;
        if (self.width == 0) {
            self.lo = @min(self.lo, lo);
            self.hi = @max(self.hi, hi);
            lo = self.lo;
            hi = self.hi;
        }
        if (!self.holds(lo) or !self.holds(hi)) try self.widen(lo, hi);
        if (self.width == 0) return true;
        const size = self.layout.size;
        const base = self.base;
        const width = self.width;
        const states = self.states.ptr;
        const seen = self.seen.ptr;
        var held: usize = 0;
        for (keys, tails, pidx, 0..) |k, *t, *p, r| {
            const at = @as(u64, @bitCast(k -% base));
            if (at >= width or e.mask(r) != 0) continue;
            held += 1;
            const i: usize = @intCast(at);
            seen[i >> 6] |= @as(u64, 1) << @intCast(i & 63);
            t.* = states + i * size;
            p.* = 0;
        }
        return held * 2 >= keys.len;
    }

    inline fn holds(self: *const Dense, k: i64) bool {
        return @as(u64, @bitCast(k -% self.base)) < self.width;
    }

    /// The window made to hold `lo` to `hi` too, twice as wide at least each time so a
    /// growing key moves it seldom; left as it is when the rows or `most` do not allow it.
    fn widen(self: *Dense, lo_in: i64, hi_in: i64) !void {
        var lo: i128 = lo_in;
        var hi: i128 = hi_in;
        if (self.width > 0) {
            lo = @min(lo, self.base);
            hi = @max(hi, @as(i128, self.base) + self.width - 1);
        }
        lo = @divFloor(lo, 64) * 64;
        const need = hi - lo + 1;
        const room = self.most / self.layout.size / 64 * 64;
        if (need > room or need > self.rows * worth) return;
        const width = @min(room, std.math.ceilPowerOfTwoAssert(usize, @max(64, @as(usize, @intCast(need)))));
        if (self.width > 0 and lo < self.base) lo = @max(lo - @divFloor(width - need, 64) * 64, std.math.minInt(i64));

        const size = self.layout.size;
        const states = try self.gpa.alignedAlloc(u8, .@"16", width * size);
        errdefer self.gpa.free(states);
        const seen = try self.gpa.alloc(u64, width / 64);
        @memset(seen, 0);
        const from: usize = if (self.width > 0) @intCast(self.base - lo) else 0;
        self.clear(states[0 .. from * size]);
        @memcpy(states[from * size ..][0..self.states.len], self.states);
        self.clear(states[from * size + self.states.len ..]);
        @memcpy(seen[from / 64 ..][0..self.seen.len], self.seen);
        self.gpa.free(self.states);
        self.gpa.free(self.seen);
        self.states = states;
        self.seen = seen;
        self.base = @intCast(lo);
        self.width = width;
    }

    fn clear(self: *const Dense, states: []u8) void {
        if (self.zeros) return @memset(states, 0);
        var at: usize = 0;
        while (at < states.len) : (at += self.layout.size) self.layout.clear(states.ptr + at);
    }

    /// Its groups made records of `parts`, and the window closed.
    pub fn spread(self: *Dense, parts: []FoldPart(FixedStore)) !void {
        const words = self.layout.empty.len;
        for (self.seen, 0..) |w, wi| {
            var left = w;
            while (left != 0) : (left &= left - 1) {
                const i = wi * 64 + @ctz(left);
                const key = self.base +% @as(i64, @intCast(i));
                const h = keytable.fixedHash(&.{key}, 0);
                const rec = try parts[keytable.partOf(h)].store.place(h);
                rec.keys[0] = key;
                rec.mask.* = 0;
                const state: [*]const u64 = @ptrCast(@alignCast(self.states.ptr + i * self.layout.size));
                for (@as([*]u64, @ptrCast(@alignCast(rec.tail)))[0..words], state) |*o, x| o.* = x;
            }
        }
        self.deinit();
    }
};

test "dense: a window over keys in any order, growing both ways, holds each key's state, and leaves the rest" {
    const funcs = @import("../../../lang/types.zig");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const aggs = [_]Aggregate.Agg{.{ .func = .count, .arg = null, .ty = funcs.Type.init(.int) }};
    const layout = try Layout.init(a, &aggs);
    var rng = std.Random.DefaultPrng.init(11);
    const r = rng.random();
    for (0..60) |round| {
        var d = Dense.init(std.testing.allocator, &layout, if (round % 7 == 0) 1 << 12 else 1 << 20);
        defer d.deinit();
        var want = std.AutoHashMap(i64, i64).init(a);
        var mid: i64 = switch (round % 4) {
            0 => std.math.minInt(i64) + 40,
            1 => std.math.maxInt(i64) - 40,
            else => r.intRangeAtMost(i64, -1000, 1000),
        };
        for (0..30) |batch| {
            var keys: [97]i64 = undefined;
            var masks: [97]u64 = @splat(0);
            for (&keys, &masks) |*k, *m| {
                k.* = mid +| r.intRangeAtMost(i64, -60, 60);
                if (batch > 9 and r.uintLessThan(u8, 40) == 0) k.* = r.int(i64);
                if (round % 3 == 0 and r.uintLessThan(u8, 9) == 0) {
                    m.* = 1;
                    k.* = 0;
                }
            }
            var tails: [97]?[*]u8 = @splat(null);
            var pidx: [97]u8 = undefined;
            _ = try d.hits(.{ .nk = 1, .keys = &keys, .hkeys = &keys, .masks = if (round % 3 == 0) &masks else &.{}, .absent = &.{} }, &tails, &pidx);
            for (tails, keys, 0..) |t, k, i| if (t) |p| {
                try std.testing.expect(round % 3 != 0 or masks[i] == 0);
                @as(*i64, @ptrCast(@alignCast(p))).* += 1;
                const got = try want.getOrPutValue(k, 0);
                got.value_ptr.* += 1;
            };
            mid +|= r.intRangeAtMost(i64, -50, 50);
        }
        const parts = try a.alloc(FoldPart(FixedStore), keytable.parts);
        for (parts) |*p| {
            const st = try a.create(FixedStore);
            st.* = .init(a, 1, &layout);
            p.* = .{ .table = undefined, .store = st, .alloc = a };
        }
        try d.spread(parts);
        var n: usize = 0;
        for (parts, 0..) |p, pi| for (0..p.store.len) |i| {
            const rec = p.store.at(i);
            try std.testing.expectEqual(want.get(rec.keys[0]).?, @as(*const i64, @ptrCast(@alignCast(rec.tail))).*);
            try std.testing.expectEqual(pi, keytable.partOf(p.store.hashAt(i)));
            n += 1;
        };
        try std.testing.expectEqual(want.count(), n);
        try std.testing.expect(round % 7 == 0 or n > 0);
    }
}
