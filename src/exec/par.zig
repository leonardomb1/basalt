//! Work split across up to `threads` threads for the breakers' big in-memory passes
//! (dealing rows to sort ranges, sorting the ranges, gathering sorted columns). Items
//! are handed out one at a time from a shared counter, so a slow core takes fewer of
//! them instead of holding up the rest, as an equal split per thread would on a
//! machine with performance and efficiency cores. Row chunks are cut at multiples of
//! 64, so a validity bitmap's bytes never straddle two chunks. The calling thread is
//! one of the workers, and a worker that cannot be spawned leaves the items to the
//! others. `f` cannot fail: allocate before, report through `ctx` after.
//!
//! The items are where a cancelled run is seen, as morsels are where a morsel-driven
//! engine sees it: no worker takes another item once the run is aborted, and the
//! pass answers `error.Aborted`, its results unfinished. A pass's items are bounded
//! in size (a chunk of rows, a partition, a sort range) so that holds within one item.

const std = @import("std");
const platform = @import("../base/platform.zig");
const trace = @import("trace.zig");
const driver = @import("driver.zig");

pub const max_workers = 64;

/// How many chunks of about `size` rows `n` rows make; one when `n` is small.
pub fn chunks(n: usize, size: usize) usize {
    return @max(1, n / @max(size, 1));
}

/// The rows of chunk `c` of `nc` over `n` rows.
pub fn bounds(n: usize, nc: usize, c: usize) [2]usize {
    const step = std.mem.alignForward(usize, (n + nc - 1) / nc, 64);
    return .{ @min(n, c * step), @min(n, (c + 1) * step) };
}

/// The next of `n` items off the shared counter `next`, or null once all are
/// taken: the one steal every work-sharing loop takes its items by (`Started`,
/// `runtime/parallel.zig`'s `WorkQueue.take`), for a loop that latches its own stop.
pub inline fn claim(next: *std.atomic.Value(usize), n: usize, comptime order: std.builtin.AtomicOrder) ?usize {
    const i = next.fetchAdd(1, order);
    return if (i >= n) null else i;
}

/// Calls `f(ctx, i)` once for every `i` below `count`, on up to `threads` threads,
/// or `error.Aborted` when the run is cancelled before every item is taken.
pub fn each(threads: usize, count: usize, ctx: anytype, comptime f: fn (@TypeOf(ctx), usize) void) error{Aborted}!void {
    const workers = @min(@min(threads, count), max_workers);
    if (workers <= 1) {
        for (0..count) |i| {
            if (driver.aborting()) return error.Aborted;
            f(ctx, i);
        }
        return;
    }
    var s = Started(@TypeOf(ctx), f){ .ctx = ctx, .count = count };
    s.start(threads);
    return s.finish();
}

/// `each` with the caller free in between: `start` spawns all the workers but one,
/// and `finish` makes the caller the last, taking the items left, then waits for the
/// rest, or answers `error.Aborted` as `each` does. The workers share its counter, so
/// it stays in place from `start` to `finish`, and `finish` follows every `start`.
pub fn Started(comptime Ctx: type, comptime f: fn (Ctx, usize) void) type {
    return struct {
        ctx: Ctx,
        count: usize,
        next: std.atomic.Value(usize) = .init(0),
        handles: [max_workers]?std.Thread = @splat(null),
        workers: usize = 0,

        const Self = @This();

        pub fn start(self: *Self, threads: usize) void {
            self.workers = @min(@min(threads, self.count), max_workers);
            if (self.workers < 2) return;
            for (self.handles[1..self.workers]) |*h| h.* = platform.spawn(.{}, work, .{self}) catch null;
        }

        pub fn finish(self: *Self) error{Aborted}!void {
            work(self);
            if (self.workers >= 2) for (self.handles[1..self.workers]) |h| if (h) |t| t.join();
            if (self.next.load(.monotonic) < self.count) return error.Aborted;
        }

        fn work(self: *Self) void {
            while (true) {
                if (driver.aborting()) return;
                const i = claim(&self.next, self.count, .monotonic) orelse return;
                const span = trace.begin(comptime trace.short(Ctx), i);
                defer span.end();
                f(self.ctx, i);
            }
        }
    };
}

test "each hands every item out once; chunks are cut at multiples of 64" {
    var seen = [_]u8{0} ** 1000;
    const Ctx = struct {
        seen: []u8,
        nc: usize,
        fn f(c: *const @This(), i: usize) void {
            const b = bounds(c.seen.len, c.nc, i);
            if (b[0] < b[1]) std.debug.assert(b[0] % 64 == 0);
            for (c.seen[b[0]..b[1]]) |*s| s.* += 1;
        }
    };
    const ctx = Ctx{ .seen = &seen, .nc = chunks(seen.len, 100) };
    try each(7, ctx.nc, &ctx, Ctx.f);
    for (seen) |s| try std.testing.expectEqual(@as(u8, 1), s);
    try std.testing.expectEqual(@as(usize, 1), chunks(100, 1000));
}

test "each takes no item once the run is aborted, and says so" {
    var hits = std.atomic.Value(usize).init(0);
    const Ctx = struct {
        hits: *std.atomic.Value(usize),
        fn f(c: *const @This(), _: usize) void {
            if (c.hits.fetchAdd(1, .monotonic) == 2) driver.requestAbort();
        }
    };
    defer driver.resetAbort();
    for ([_]usize{ 1, 4 }) |threads| {
        hits.store(0, .monotonic);
        driver.resetAbort();
        try std.testing.expectError(error.Aborted, each(threads, 1000, &Ctx{ .hits = &hits }, Ctx.f));
        try std.testing.expect(hits.load(.monotonic) < 1000);
    }
}

test "a started pass runs while its caller is busy, and finish takes the items left and waits for the rest" {
    var seen = [_]u8{0} ** 500;
    const Ctx = struct {
        seen: []u8,
        fn f(c: *const @This(), i: usize) void {
            c.seen[i] += 1;
        }
    };
    const ctx = Ctx{ .seen = &seen };
    for ([_]usize{ 1, 4 }) |threads| {
        @memset(&seen, 0);
        var s = Started(*const Ctx, Ctx.f){ .ctx = &ctx, .count = seen.len };
        s.start(threads);
        var busy: usize = 0;
        for (0..10_000) |i| busy +%= i;
        std.mem.doNotOptimizeAway(busy);
        try s.finish();
        for (seen) |x| try std.testing.expectEqual(@as(u8, 1), x);
    }
}
