//! Deterministic mutation testing for the wire decoders.
//!
//! The real coverage-guided fuzzer (`zig build test --fuzz`) crashes in Zig
//! 0.15.2's own build runner (`std/Build/Fuzz.zig` addEntryPoint panics), so
//! until a toolchain carries the fix, this is the working half: a fixed-seed
//! mutator that pounds each decoder with corpus mutations and random buffers
//! on every ordinary `zig build test`. Shallow next to real fuzzing, but the
//! decoders' bugs are shallow too — the first one fell to the empty input.
//!
//! Deterministic on purpose: a failure reproduces by running the same test
//! again, no crash file needed. The default budget, 500 iterations or one second
//! a harness, whichever ends first, keeps all the harnesses together to about a
//! minute of a Debug test run on a slow CI runner, so the suite stays fast enough
//! to keep being run; `FUZZ_ITERS=200000` makes a real hunt, and `FUZZ_SECONDS`
//! sets each harness's time instead (`zig build fuzz`). A run cut by time ran the
//! same first inputs, so a failure still reproduces.

const std = @import("std");

const default_iters = 500;
const default_seconds = 1;

/// Half the runs mutate a corpus entry (truncated, bit-flipped, or stamped with an
/// extreme length field, where bounds bugs live); the other half are random noise.
pub fn pound(
    comptime testOne: fn (ctx: void, input: []const u8) anyerror!void,
    corpus: []const []const u8,
) !void {
    var run = Run.start(default_iters);
    var prng = std.Random.DefaultPrng.init(0xba5a17_f011);
    const r = prng.random();
    var buf: [4096]u8 = undefined;

    while (run.next()) |_| {
        var len: usize = 0;
        if (corpus.len > 0 and r.boolean()) {
            const base = corpus[r.uintLessThan(usize, corpus.len)];
            len = @min(buf.len, base.len);
            @memcpy(buf[0..len], base[0..len]);
            if (r.boolean()) len = r.uintAtMost(usize, len);
            var flips = r.uintAtMost(usize, 8);
            while (flips > 0 and len > 0) : (flips -= 1) {
                buf[r.uintLessThan(usize, len)] ^= @as(u8, 1) << r.int(u3);
            }
            if (len >= 4 and r.boolean()) {
                const at = r.uintLessThan(usize, len - 3);
                std.mem.writeInt(u32, buf[at..][0..4], if (r.boolean()) 0xFFFF_FFFF else 0x7FFF_FFFF, .little);
            }
        } else {
            len = r.uintAtMost(usize, 256);
            r.bytes(buf[0..len]);
        }
        try testOne({}, buf[0..len]);
    }
}

/// The bytes of a hex literal, at comptime, for corpus entries written as tests write them.
pub fn unhex(comptime s: []const u8) *const [s.len / 2]u8 {
    comptime {
        @setEvalBranchQuota(20 * s.len);
        var b: [s.len / 2]u8 = undefined;
        _ = std.fmt.hexToBytes(&b, s) catch unreachable;
        const out = b;
        return &out;
    }
}

/// A DER element of `tag` around `body` (under 256 bytes), at comptime, for corpus entries.
pub fn tlv(comptime tag: u8, comptime body: []const u8) []const u8 {
    comptime {
        const head: []const u8 = if (body.len < 0x80) &.{ tag, @intCast(body.len) } else &.{ tag, 0x81, @intCast(body.len) };
        const out = (head ++ body)[0..].*;
        return &out;
    }
}

/// A harness's budget: `default` runs, or `FUZZ_ITERS`, stopping early once
/// `FUZZ_SECONDS` (`default_seconds` when unset) have passed since `start`.
pub const Run = struct {
    iters: usize,
    deadline: i128,
    done: usize = 0,

    pub fn start(default: usize) Run {
        const iters = if (std.posix.getenv("FUZZ_ITERS")) |s| std.fmt.parseInt(usize, s, 10) catch default else default;
        const secs = if (std.posix.getenv("FUZZ_SECONDS")) |s| std.fmt.parseInt(u32, s, 10) catch default_seconds else default_seconds;
        return .{ .iters = iters, .deadline = std.time.nanoTimestamp() + @as(i128, secs) * std.time.ns_per_s };
    }

    /// The next run's index, or null once the budget is spent.
    pub fn next(self: *Run) ?usize {
        if (self.done >= self.iters) return null;
        if (std.time.nanoTimestamp() >= self.deadline) return null;
        self.done += 1;
        return self.done - 1;
    }
};

/// `pound` for the text formats, where a flipped bit rarely makes a quote or a
/// bracket: each run stacks a few edits on a corpus entry, splicing in a token of
/// `dict` (the format's delimiters, quotes, keywords), deleting, duplicating or
/// cutting a span, or joining one entry's head to another's tail.
pub fn poundText(
    comptime testOne: fn (ctx: void, input: []const u8) anyerror!void,
    corpus: []const []const u8,
    dict: []const []const u8,
) !void {
    var run = Run.start(default_iters);
    var prng = std.Random.DefaultPrng.init(0x7e47_f011);
    const r = prng.random();
    var buf: [8192]u8 = undefined;
    var tmp: [64]u8 = undefined;

    while (run.next()) |_| {
        const base = corpus[r.uintLessThan(usize, corpus.len)];
        var len: usize = @min(buf.len, base.len);
        @memcpy(buf[0..len], base[0..len]);
        var edits = 1 + r.uintLessThan(usize, 4);
        while (edits > 0) : (edits -= 1) {
            const at = r.uintAtMost(usize, len);
            switch (r.uintLessThan(u8, 6)) {
                0, 1 => {
                    const tok = if (dict.len > 0) dict[r.uintLessThan(usize, dict.len)] else "\x00";
                    const n = @min(tok.len, buf.len - len);
                    std.mem.copyBackwards(u8, buf[at + n .. len + n], buf[at..len]);
                    @memcpy(buf[at..][0..n], tok[0..n]);
                    len += n;
                },
                2 => {
                    const n = r.uintAtMost(usize, @min(len - at, 16));
                    std.mem.copyForwards(u8, buf[at .. len - n], buf[at + n .. len]);
                    len -= n;
                },
                3 => {
                    const n = @min(r.uintAtMost(usize, @min(len - at, tmp.len)), buf.len - len);
                    @memcpy(tmp[0..n], buf[at..][0..n]);
                    std.mem.copyBackwards(u8, buf[at + n .. len + n], buf[at..len]);
                    @memcpy(buf[at..][0..n], tmp[0..n]);
                    len += n;
                },
                4 => len = at,
                else => {
                    const other = corpus[r.uintLessThan(usize, corpus.len)];
                    const from = r.uintAtMost(usize, other.len);
                    const n = @min(other.len - from, buf.len - at);
                    @memcpy(buf[at..][0..n], other[from..][0..n]);
                    len = at + n;
                },
            }
        }
        try testOne({}, buf[0..len]);
    }
}
