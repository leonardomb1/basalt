//! The values a group keeps whole until it is done, for a median or a percentile, and
//! the choosing of one by its rank without putting them in order or even in one place.
//!
//! A sample of the values gives two between which the wanted rank all but surely lies.
//! One pass then counts the values under and at each of the two, and copies out only
//! those between, a small part, among which the rank is looked for (`About.nth`). Where
//! the sample misled, the caller lays every value out and selects among them all.

const order = @import("funcs.zig").order;
const selectBy = @import("funcs.zig").selectBy;
const std = @import("std");

/// Values in blocks that never move: an arena keeps every buffer a growing list
/// outgrows, so a list in one cost up to four times its values. Blocks start small, for
/// a group of few values, and double up to `max_block`; `gather` lays them out in one
/// slice for the selection.
pub fn Held(comptime T: type) type {
    return struct {
        blocks: std.ArrayListUnmanaged([]T) = .empty,
        /// The values in the last block, every other being full.
        last: usize = 0,
        n: usize = 0,

        const Self = @This();
        pub const max_block = 8192;

        pub fn append(self: *Self, a: std.mem.Allocator, x: T) !void {
            if (self.blocks.items.len == 0 or self.last == self.blocks.items[self.blocks.items.len - 1].len) {
                try self.blocks.append(a, try a.alloc(T, std.math.clamp(self.n, 16, max_block)));
                self.last = 0;
            }
            self.blocks.items[self.blocks.items.len - 1][self.last] = x;
            self.last += 1;
            self.n += 1;
        }

        /// The values of `src` after these, in the blocks `src` has them in, which have to
        /// outlive this list.
        pub fn share(self: *Self, a: std.mem.Allocator, src: *const Self) !void {
            if (src.n == 0) return;
            try self.blocks.ensureUnusedCapacity(a, src.blocks.items.len);
            if (self.n > 0) self.blocks.items[self.blocks.items.len - 1] = self.block(self.blocks.items.len - 1);
            for (0..src.blocks.items.len) |i| self.blocks.appendAssumeCapacity(src.block(i));
            self.last = src.last;
            self.n += src.n;
        }

        fn block(self: *const Self, i: usize) []T {
            const b = self.blocks.items[i];
            return if (i + 1 == self.blocks.items.len) b[0..self.last] else b;
        }

        pub fn gather(self: *const Self, a: std.mem.Allocator) ![]T {
            const out = try a.alloc(T, self.n);
            var at: usize = 0;
            for (0..self.blocks.items.len) |i| {
                const b = self.block(i);
                @memcpy(out[at..][0..b.len], b);
                at += b.len;
            }
            return out;
        }

        pub fn each(self: *const Self, comptime f: anytype, ctx: anytype) !void {
            for (0..self.blocks.items.len) |i| for (self.block(i)) |x| try f(ctx, x);
        }

        /// The values around rank `k` of them all, or null when there are too few to be
        /// worth it or `T` is no number.
        pub fn about(self: *const Self, a: std.mem.Allocator, k: usize) !?About(T) {
            if (comptime !narrows(T)) return null;
            if (self.n < about_min) return null;
            const ends = try self.sample(a, k);
            var w = About(T){ .lo = ends[0], .hi = ends[1] };
            for (0..self.blocks.items.len) |i| try w.count(a, self.block(i));
            return w;
        }

        /// Two values rank `k` lies between unless the sample is far off: one of every
        /// `step`, each from a place of its own among those, so that no order the values
        /// come in misleads it, and the two as far from `k`'s place in the sample as four
        /// times what chance moves that by.
        fn sample(self: *const Self, a: std.mem.Allocator, k: usize) ![2]T {
            const step = @max(self.n / sample_max, sample_step);
            const xs = try a.alloc(T, self.n / step + 1);
            var rnd = std.Random.SplitMix64.init(self.n);
            var m: usize = 0;
            var nan: usize = 0;
            var start: usize = 0;
            var at: usize = @intCast(rnd.next() % step);
            var stratum: usize = 0;
            for (0..self.blocks.items.len) |i| {
                const b = self.block(i);
                while (at < start + b.len) {
                    const x = b[at - start];
                    if (T == f64 and std.math.isNan(x)) nan += 1 else {
                        xs[m] = x;
                        m += 1;
                    }
                    stratum += step;
                    at = stratum + @as(usize, @intCast(rnd.next() % step));
                }
                start += b.len;
            }
            const taken: f64 = @floatFromInt(m + nan);
            const place = @as(f64, @floatFromInt(k)) / @as(f64, @floatFromInt(self.n)) * taken;
            const off = 2 * @sqrt(taken) + 1;
            const lo = place - off;
            const hi = place + off;
            return .{
                if (lo < 0 or lo >= @as(f64, @floatFromInt(m))) least(T) else selectBy(T, xs[0..m], @intFromFloat(lo)),
                if (hi >= @as(f64, @floatFromInt(m))) most(T) else selectBy(T, xs[0..m], @intFromFloat(hi)),
            };
        }
    };
}

/// The fewest values it pays to narrow down.
const about_min = 1 << 15;
/// A sample has at most one value of every `sample_step`, and about `sample_max`.
const sample_step = 32;
const sample_max = 1 << 15;

fn narrows(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .int, .float => true,
        else => false,
    };
}

fn least(comptime T: type) T {
    return if (@typeInfo(T) == .float) -std.math.inf(T) else std.math.minInt(T);
}

fn most(comptime T: type) T {
    return if (@typeInfo(T) == .float) std.math.inf(T) else std.math.maxInt(T);
}

/// Values split by two of them: how many are under `lo`, are `lo` and are `hi`, and
/// those between. A NaN is none of these, as it comes after every number.
pub fn About(comptime T: type) type {
    return struct {
        lo: T,
        hi: T,
        under: usize = 0,
        at_lo: usize = 0,
        at_hi: usize = 0,
        between: std.ArrayListUnmanaged(T) = .empty,

        const Self = @This();
        const lanes = 8;
        const V = @Vector(lanes, T);
        const N = @Vector(lanes, u64);

        fn count(self: *Self, a: std.mem.Allocator, xs: []const T) !void {
            try self.between.ensureUnusedCapacity(a, xs.len);
            const lo: V = @splat(self.lo);
            const hi: V = @splat(self.hi);
            const zero: N = @splat(0);
            const one: N = @splat(1);
            var under = zero;
            var at_lo = zero;
            var at_hi = zero;
            var i: usize = 0;
            while (i + lanes <= xs.len) : (i += lanes) {
                const v: V = xs[i..][0..lanes].*;
                under += @select(u64, v < lo, one, zero);
                at_lo += @select(u64, v == lo, one, zero);
                at_hi += @select(u64, v == hi, one, zero);
                const in = @select(bool, v > lo, v < hi, @as(@Vector(lanes, bool), @splat(false)));
                if (@reduce(.Or, in)) for (xs[i..][0..lanes]) |x| self.keep(x);
            }
            self.under += @intCast(@reduce(.Add, under));
            self.at_lo += @intCast(@reduce(.Add, at_lo));
            self.at_hi += @intCast(@reduce(.Add, at_hi));
            for (xs[i..]) |x| {
                self.under += @intFromBool(x < self.lo);
                self.at_lo += @intFromBool(x == self.lo);
                self.at_hi += @intFromBool(x == self.hi);
                self.keep(x);
            }
        }

        inline fn keep(self: *Self, x: T) void {
            self.between.unusedCapacitySlice()[0] = x;
            self.between.items.len += @intFromBool(x > self.lo and x < self.hi);
        }

        /// The value of rank `k` among all, or null when it is not among these.
        pub fn nth(self: *Self, k: usize) ?T {
            if (comptime !narrows(T)) return null;
            var r = k;
            if (r < self.under) return null;
            r -= self.under;
            if (r < self.at_lo) return self.lo;
            r -= self.at_lo;
            if (r < self.between.items.len) return selectBy(T, self.between.items, r);
            r -= self.between.items.len;
            return if (self.lo != self.hi and r < self.at_hi) self.hi else null;
        }
    };
}

const testing = std.testing;

/// `xs` held by `parts` lists, the first given the others' to share.
fn heldIn(comptime T: type, a: std.mem.Allocator, xs: []const T, parts: usize) !*Held(T) {
    const all = try a.create(Held(T));
    all.* = .{};
    const each = xs.len / parts;
    for (0..parts) |p| {
        var one = Held(T){};
        for (xs[p * each .. if (p + 1 == parts) xs.len else (p + 1) * each]) |x| try one.append(a, x);
        const was = one.n;
        try all.share(a, &one);
        try testing.expectEqual(was, one.n);
    }
    return all;
}

test "held: the value narrowed down to is the one of its rank in order, whatever the values and their order" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    var rnd = std.Random.DefaultPrng.init(0x4e1d);
    const rand = rnd.random();
    const n = about_min + 4321;
    const Shape = enum { random, rising, falling, few, one, saw, ends };
    inline for (.{ f64, i64 }) |T| for (std.enums.values(Shape)) |shape| {
        _ = ar.reset(.retain_capacity);
        const a = ar.allocator();
        const xs = try a.alloc(T, n);
        for (xs, 0..) |*x, i| {
            const v: i64 = switch (shape) {
                .random => rand.intRangeAtMost(i64, -1 << 40, 1 << 40),
                .rising => @intCast(i),
                .falling => -@as(i64, @intCast(i)),
                .few => rand.intRangeAtMost(i64, 0, 3),
                .one => 7,
                .saw => @intCast(i % sample_step),
                .ends => if (rand.boolean()) 0 else 1_000_000,
            };
            x.* = if (T == f64) @floatFromInt(v) else v;
        }
        const h = try heldIn(T, a, xs, 5);
        try testing.expectEqual(n, h.n);
        const sorted = try a.dupe(T, xs);
        std.sort.pdq(T, sorted, {}, std.sort.asc(T));
        var missed: usize = 0;
        for ([_]usize{ 0, 1, n / 100, n / 4, n / 2, n / 2 + 1, n - n / 50, n - 2, n - 1 }) |k| {
            var w = (try h.about(a, k)).?;
            for ([_]usize{ k, k -| 1 }) |r| {
                const got = w.nth(r) orelse {
                    missed += 1;
                    continue;
                };
                try testing.expectEqual(sorted[r], got);
            }
        }
        try testing.expectEqual(0, missed);
        const all = try h.gather(a);
        try testing.expectEqualSlices(T, xs, all);
    };
}

test "held: values between two of a list are copied out, a small part of many" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(3);
    var h = Held(f64){};
    for (0..200_000) |_| try h.append(a, rnd.random().float(f64));
    const w = (try h.about(a, 100_000)).?;
    try testing.expect(w.between.items.len < h.n / 10);
    try testing.expect(w.between.items.len > 0);
}

test "held: a NaN comes after every number, and a rank among NaNs is left to the caller" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const n = 2 * about_min;
    var h = Held(f64){};
    for (0..n) |i| try h.append(a, if (i % 4 == 0) std.math.nan(f64) else @floatFromInt(i));
    var low = (try h.about(a, 10)).?;
    try testing.expectEqual(14, low.nth(10).?);
    var high = (try h.about(a, n - 5)).?;
    try testing.expectEqual(null, high.nth(n - 5));
}

test "held: too few values, or values that are no numbers, are not narrowed down" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var few = Held(f64){};
    for (0..100) |i| try few.append(a, @floatFromInt(i));
    try testing.expectEqual(null, try few.about(a, 50));
    var text = Held([]const u8){};
    for (0..about_min + 1) |_| try text.append(a, "x");
    try testing.expectEqual(null, try text.about(a, 50));
}

test "held: a list goes on in blocks of its own after sharing another's" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var x = Held(i64){};
    var y = Held(i64){};
    for (0..20) |i| try x.append(a, @intCast(i));
    for (20..45) |i| try y.append(a, @intCast(i));
    try x.share(a, &y);
    for (45..100) |i| try x.append(a, @intCast(i));
    const ys = try y.gather(a);
    try testing.expectEqual(25, ys.len);
    for (ys, 20..) |v, i| try testing.expectEqual(@as(i64, @intCast(i)), v);
    const xs = try x.gather(a);
    try testing.expectEqual(100, xs.len);
    for (xs, 0..) |v, i| try testing.expectEqual(@as(i64, @intCast(i)), v);
}
