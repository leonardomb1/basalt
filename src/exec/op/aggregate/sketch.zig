//! How many keys an input will have, told from the hashes of its first rows. The longest
//! run of leading zeros met in each of many cells of the hashes tells how many different
//! ones there were (HyperLogLog), and how that count grew as the rows doubled tells what is
//! still to come: a count that doubles with them is of keys that do not come again, one
//! that grows less is of keys drawn from so many (`among`). The lanes of a fold share one,
//! each adding the rows it sets aside.

const std = @import("std");

pub const Sketch = struct {
    cells: [count]std.atomic.Value(u8) = @splat(.init(0)),
    rows: std.atomic.Value(usize) = .init(0),
    /// The rows kept so far and the bytes they are in, and all the rows that came, set aside
    /// or not.
    kept: std.atomic.Value(usize) = .init(0),
    bytes: std.atomic.Value(usize) = .init(0),
    came: std.atomic.Value(usize) = .init(0),
    mtx: std.Thread.Mutex = .{},
    /// The keys counted among the rows so far, as these came to twice as many as the last.
    marks: [most_marks]Mark = undefined,
    marked: std.atomic.Value(usize) = .init(0),

    const Mark = struct { rows: f64, keys: f64 };

    const bits = 12;
    const count = 1 << bits;
    const most_marks = 40;
    const first_mark = if (@import("builtin").is_test) 1 << 10 else 1 << 18;

    /// Adds rows of these hashes.
    pub fn add(self: *Sketch, hashes: []const u64) void {
        for (hashes) |h| {
            const cell = &self.cells[@intCast(h >> (64 - bits))];
            const run: u8 = @clz((h << bits) | (1 << (bits - 1))) + 1;
            if (run > cell.load(.monotonic)) _ = cell.fetchMax(run, .monotonic);
        }
        const rows = self.rows.fetchAdd(hashes.len, .monotonic) + hashes.len;
        if (rows < self.due()) return;
        self.mtx.lock();
        defer self.mtx.unlock();
        const n = self.marked.load(.monotonic);
        if (rows < self.due() or n == most_marks) return;
        self.marks[n] = .{ .rows = @floatFromInt(self.rows.load(.monotonic)), .keys = self.keys() };
        self.marked.store(n + 1, .release);
    }

    pub fn took(self: *Sketch, rows: usize, bytes: usize) void {
        _ = self.kept.fetchAdd(rows, .monotonic);
        _ = self.bytes.fetchAdd(bytes, .monotonic);
    }

    pub fn meets(self: *Sketch, rows: usize) void {
        _ = self.came.fetchAdd(rows, .monotonic);
    }

    fn due(self: *const Sketch) usize {
        const n = self.marked.load(.acquire);
        return if (n == 0) first_mark else 2 * @as(usize, @intFromFloat(self.marks[n - 1].rows));
    }

    /// The different hashes among those added.
    fn keys(self: *const Sketch) f64 {
        var sum: f64 = 0;
        var empty: f64 = 0;
        for (&self.cells) |*c| {
            const run = c.load(.monotonic);
            sum += std.math.ldexp(@as(f64, 1), -@as(i32, run));
            empty += @floatFromInt(@intFromBool(run == 0));
        }
        const m: f64 = count;
        const all = 0.7213 / (1.0 + 1.079 / m) * m * m / sum;
        return if (all <= 2.5 * m and empty > 0) m * @log(m / empty) else all;
    }

    /// The keys `total` rows would have between them, going on as the rows so far did; null
    /// before there are enough of these to tell.
    pub fn among(self: *const Sketch, total: f64) ?f64 {
        const n = self.marked.load(.acquire);
        if (n < 2) return null;
        const a = self.marks[n - 2];
        const b = self.marks[n - 1];
        if (total <= b.rows) return b.keys;
        const grew = b.keys / a.keys;
        var lo: f64 = 1;
        var hi: f64 = never * b.rows;
        if (drawn(b.rows, hi) / drawn(a.rows, hi) <= grew) return @min(total, b.keys / b.rows * total);
        for (0..64) |_| {
            const mid = @sqrt(lo * hi);
            if (drawn(b.rows, mid) / drawn(a.rows, mid) < grew) lo = mid else hi = mid;
        }
        return @min(total, b.keys * drawn(total, hi) / drawn(b.rows, hi));
    }

    /// The keys, as many times the rows so far, past which so few of these come again that
    /// their count tells no such number from any greater one.
    const never = 16;

    /// The different ones among `rows` draws of `from` keys, all as likely.
    fn drawn(rows: f64, from: f64) f64 {
        return from * -std.math.expm1(-rows / from);
    }
};

test "a sketch tells how many keys the rest of the rows will bring, from keys drawn at random and from keys that never come again" {
    const mix = @import("../../keyhash.zig").fmix64;
    const total = 1 << 20;
    var rng = std.Random.DefaultPrng.init(7);
    var hashes: [512]u64 = undefined;
    for ([_]usize{ 500, 20_000, 200_000, 4_000_000, 0 }) |from| {
        var s = Sketch{};
        var at: u64 = 0;
        for (0..total / 8 / hashes.len) |_| {
            for (&hashes) |*h| {
                at += 1;
                h.* = mix(if (from == 0) at else rng.random().uintLessThan(u64, from));
            }
            s.add(&hashes);
        }
        const want: f64 = if (from == 0) total else Sketch.drawn(total, @floatFromInt(from));
        const got = s.among(total).?;
        errdefer std.debug.print("{d} keys: {d:.0} foreseen, {d:.0} meant\n", .{ from, got, want });
        try std.testing.expect(got > want * 0.75 and got < want * 1.35);
    }
    var few = Sketch{};
    few.add(&hashes);
    try std.testing.expectEqual(@as(?f64, null), few.among(total));
}
