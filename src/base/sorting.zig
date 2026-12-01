//! A stable sort without `std.sort.block`, whose instantiation is large for each
//! element type and comparator.
const std = @import("std");

/// `items` in `lessThan` order, ties in their input order, as `std.mem.sort`
/// leaves them: insertion-sorted runs merged bottom-up through a buffer, small
/// code for each instance.
pub fn stable(comptime T: type, a: std.mem.Allocator, items: []T, ctx: anytype, comptime lessThan: fn (@TypeOf(ctx), T, T) bool) error{OutOfMemory}!void {
    const run = 16;
    var i: usize = 0;
    while (i < items.len) : (i += run) std.sort.insertion(T, items[i..@min(i + run, items.len)], ctx, lessThan);
    if (items.len <= run) return;
    const buf = try a.alloc(T, items.len);
    defer a.free(buf);
    var src = items;
    var dst = buf;
    var w: usize = run;
    while (w < items.len) : (w *= 2) {
        var lo: usize = 0;
        while (lo < items.len) : (lo += 2 * w) {
            const mid = @min(lo + w, items.len);
            const hi = @min(lo + 2 * w, items.len);
            var l = lo;
            var r = mid;
            for (dst[lo..hi]) |*o| {
                const right = l == mid or (r < hi and lessThan(ctx, src[r], src[l]));
                o.* = if (right) src[r] else src[l];
                if (right) r += 1 else l += 1;
            }
        }
        std.mem.swap([]T, &src, &dst);
    }
    if (src.ptr != items.ptr) @memcpy(items, src);
}

test "stable keeps ties in input order, as std.mem.sort does" {
    const P = struct { k: u8, v: u16 };
    const lt = struct {
        fn f(_: void, x: P, y: P) bool {
            return x.k < y.k;
        }
    }.f;
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    for ([_]usize{ 0, 1, 15, 16, 17, 33, 300, 1000 }) |n| for (0..20) |_| {
        var a: [1000]P = undefined;
        for (a[0..n], 0..) |*p, i| p.* = .{ .k = r.uintLessThan(u8, 9), .v = @intCast(i) };
        var b = a;
        std.mem.sort(P, a[0..n], {}, lt);
        try stable(P, std.testing.allocator, b[0..n], {}, lt);
        try std.testing.expectEqualSlices(P, a[0..n], b[0..n]);
    };
}
