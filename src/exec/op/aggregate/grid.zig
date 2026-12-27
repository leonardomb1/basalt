//! A grouped DISTINCT aggregate's values as bits (`Pairs.Room`): a row of bits for
//! each group, every row over the same range of values, so a value met is one bit set
//! and two lanes' grids union by OR. It is what `bits.zig` is to a global aggregate,
//! and like it takes only values that are whole numbers, or a text's interned id.
//! Bit `v` stands for value `v` offset by 2^63, so negatives sort first; a row holds
//! whole 64-bit words from `base` on. The grid is laid out again, with room to spare,
//! when a group or a value falls outside it.

const std = @import("std");

const bias: u64 = 1 << 63;

/// The word value `v`'s bit is in, the same for every row.
pub inline fn wordOf(v: i64) u64 {
    return (@as(u64, @bitCast(v)) +% bias) >> 6;
}

/// Words `lo` to `hi`, both in it; empty when `lo` is past `hi`.
pub const Range = struct {
    lo: u64 = std.math.maxInt(u64),
    hi: u64 = 0,

    pub inline fn take(self: *Range, w: u64) void {
        self.lo = @min(self.lo, w);
        self.hi = @max(self.hi, w);
    }

    pub fn with(self: Range, o: Range) Range {
        return .{ .lo = @min(self.lo, o.lo), .hi = @max(self.hi, o.hi) };
    }

    /// The words `groups` rows over it hold, as many as fit a `usize`.
    pub fn words(self: Range, groups: usize) usize {
        if (self.lo > self.hi) return 0;
        const span = std.math.cast(usize, self.hi - self.lo) orelse return std.math.maxInt(usize);
        return (span +| 1) *| groups;
    }
};

pub const Grid = struct {
    base: u64 = 0,
    span: usize = 0,
    rows: usize = 0,
    words: []u64 = &.{},

    /// Lays the grid out for `groups` rows over `r`, keeping what it holds. It grows by
    /// half in a direction it has to, and to twice the rows, so that groups and values
    /// arriving in order do not have it laid out again each time.
    pub fn reach(self: *Grid, a: std.mem.Allocator, r: Range, groups: usize) !void {
        const end = self.base + self.span;
        const fits = self.span > 0 and r.lo >= self.base and r.hi < end;
        if (fits and groups <= self.rows) return;
        const rows = if (groups <= self.rows) self.rows else if (self.rows == 0) groups else @max(groups, self.rows * 2);
        if (self.span == 0 or !fits) {
            const half = self.span / 2;
            const lo = if (self.span == 0) r.lo else if (r.lo < self.base) @min(r.lo, self.base -| half) else self.base;
            const past = if (self.span == 0) r.hi + 1 else if (r.hi >= end) @max(r.hi + 1, end + half) else end;
            const span: usize = @intCast(past - lo);
            const out = try a.alloc(u64, rows * span);
            @memset(out, 0);
            const at: usize = if (self.span == 0) 0 else @intCast(self.base - lo);
            for (0..self.rows) |g| @memcpy(out[g * span + at ..][0..self.span], self.row(g));
            self.* = .{ .base = lo, .span = span, .rows = rows, .words = out };
            return;
        }
        const held = self.words.len;
        self.words = try a.realloc(self.words, rows * self.span);
        @memset(self.words[held..], 0);
        self.rows = rows;
    }

    pub fn row(self: *const Grid, g: usize) []u64 {
        return self.words[g * self.span ..][0..self.span];
    }

    pub inline fn set(self: *const Grid, g: usize, v: i64) void {
        self.words[g * self.span + @as(usize, @intCast(wordOf(v) - self.base))] |= @as(u64, 1) << @truncate(@as(u64, @bitCast(v)));
    }

    /// Row `g` of `src` added to row `to`, which reaches as far as its values do.
    pub fn take(self: *const Grid, to: usize, src: *const Grid, g: usize) void {
        const from = src.row(g);
        const lo = @max(self.base, src.base);
        const past = @min(self.base + self.span, src.base + src.span);
        if (past <= lo) return;
        const n: usize = @intCast(past - lo);
        const d = self.row(to)[@intCast(lo - self.base)..][0..n];
        for (d, from[@intCast(lo - src.base)..][0..n]) |*o, x| o.* |= x;
    }

    /// How many values row `g` holds.
    pub fn count(self: *const Grid, g: usize) usize {
        var n: usize = 0;
        for (self.row(g)) |x| n += @popCount(x);
        return n;
    }

    /// Row `g`'s values, ascending, to `f(ctx, value)`.
    pub fn each(self: *const Grid, g: usize, ctx: anytype, comptime f: anytype) !void {
        for (self.row(g), 0..) |x0, i| {
            var x = x0;
            while (x != 0) : (x &= x - 1) try f(ctx, @as(i64, @bitCast((((self.base + i) << 6) | @ctz(x)) -% bias)));
        }
    }
};

test "grid: groups and values on every side of what it holds, unioned with a grid over another range, counted and read back" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(7);
    const r = rnd.random();
    var grids = [2]Grid{ .{}, .{} };
    var want = std.AutoHashMap([2]i64, void).init(a);
    const ranges = [2][2]i64{ .{ -900, 300 }, .{ 200, 5000 } };
    for (&grids, ranges) |*g, rg| {
        var seen = Range{};
        for (0..4000) |i| {
            const reachd: i64 = @intCast(@min(i, 1000));
            const v = rg[0] + @divTrunc((rg[1] - rg[0]) * reachd, 1000) - r.intRangeAtMost(i64, 0, 40);
            const group = r.uintLessThan(usize, 1 + i / 200);
            seen.take(wordOf(v));
            try g.reach(a, seen, group + 1);
            g.set(group, v);
            try want.put(.{ @intCast(group), v }, {});
        }
    }
    var both = Grid{};
    var all = Range{};
    for (&grids) |*g| all = all.with(.{ .lo = g.base, .hi = g.base + g.span - 1 });
    try both.reach(a, all, 20);
    for (&grids) |*g| for (0..20) |k| both.take(k, g, k);
    var n: usize = 0;
    for (0..20) |k| n += both.count(k);
    try std.testing.expectEqual(want.count(), n);
    const Look = struct {
        want: *std.AutoHashMap([2]i64, void),
        g: usize,
        last: ?i64 = null,
        fn one(l: *@This(), v: i64) !void {
            if (l.last) |x| try std.testing.expect(x < v);
            l.last = v;
            try std.testing.expect(l.want.contains(.{ @intCast(l.g), v }));
        }
    };
    for (0..20) |k| {
        var l = Look{ .want = &want, .g = k };
        try both.each(k, &l, Look.one);
    }
    try std.testing.expectEqual(std.math.maxInt(usize), (Range{ .lo = 0, .hi = std.math.maxInt(u64) >> 6 }).words(1 << 20));
}
