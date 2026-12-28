//! ZSTD (RFC 8878) frames written in one call, for Parquet pages: the counterpart of
//! `zstd.zig`, at about the size and speed of the reference library's default level.
//!
//! Matches are found in one pass over two hash tables, one of eight bytes and one of
//! five, the longer tried first (`find`), and the last distance is tried before either.
//! A block's literals are then Huffman-coded and its sequences FSE-coded, each with the
//! table that comes to the fewest bits: the last block's, a new one or, for sequences,
//! the format's own. A block that would not shrink is stored.

const std = @import("std");
const pagecache = @import("../../exec/pagecache.zig");
const buildLengths = @import("deflate.zig").buildLengths;
const zstd = @import("zstd.zig");

const block_max = zstd.block_max;
/// Bytes a copy or a flush may write past its end.
const slop = 32;
/// The furthest back a match is: what a reader has to keep of a longer page.
const window_log = 21;
const window = 1 << window_log;
const long_log = 17;
const short_log = 16;
const min_match = 4;
/// The last bytes of a block no match starts in, as finding one reads this far.
const tail = 9;
/// Bytes without a match after which the search takes a longer step, and again.
const stride = 256;

pub fn compress(arena: std.mem.Allocator, src: []const u8) std.mem.Allocator.Error![]u8 {
    const most: usize = @min(src.len, block_max);
    const out = try arena.alloc(u8, 64 + src.len + 4 * (src.len / block_max) + 2 * most);
    const st = try State.init(pagecache.process, src.len);
    defer st.deinit(pagecache.process);
    var at = header(out, src.len);
    var from: usize = 0;
    while (true) {
        const to = @min(src.len, from + block_max);
        at += st.block(src, from, to, to == src.len, out[at..]);
        from = to;
        if (from == src.len) break;
    }
    return if (arena.resize(out, at)) out[0..at] else out[0..at];
}

/// The frame's header, as its length: the size of what it holds, and the window where
/// that is larger.
fn header(out: []u8, n: usize) usize {
    std.mem.writeInt(u32, out[0..4], zstd.magic, .little);
    const single = n <= window;
    const form: u8 = if (n < 256 and single) 0 else if (n < 65536 + 256) 1 else 2;
    out[4] = form << 6 | @as(u8, @intFromBool(single)) << 5;
    var at: usize = 5;
    if (!single) {
        out[at] = (window_log - 10) << 3;
        at += 1;
    }
    switch (form) {
        0 => out[at] = @intCast(n),
        1 => std.mem.writeInt(u16, out[at..][0..2], @intCast(n - 256), .little),
        else => std.mem.writeInt(u32, out[at..][0..4], @intCast(n), .little),
    }
    return at + (@as(usize, 1) << @intCast(form));
}

/// A stream of bits written from its start, which a reader takes from its end.
const Put = struct {
    out: []u8,
    at: usize = 0,
    acc: u64 = 0,
    n: u32 = 0,

    /// Adds the low `k` bits `v` has, there being no more in it; 63 may wait at most.
    inline fn bits(p: *Put, v: u64, k: u32) void {
        p.acc |= v << @truncate(p.n);
        p.n += k;
    }

    inline fn flush(p: *Put) void {
        std.mem.writeInt(u64, p.out[p.at..][0..8], p.acc, .little);
        p.at += p.n >> 3;
        p.acc >>= @truncate(p.n & 56);
        p.n &= 7;
    }

    /// Ends the stream with the bit that marks where it starts for a reader; its length.
    fn close(p: *Put) usize {
        p.bits(1, 1);
        p.flush();
        return p.at + @intFromBool(p.n > 0);
    }
};

/// Literals, then a match of `len` bytes from `off` back: `off` becomes what the format
/// says of it once the block's sequences are coded.
const Seq = struct { lits: u32, len: u32, off: u32 };

/// A Huffman code: each byte's bits and how many, and the bits the longest takes.
const Tree = struct {
    code: [256]u16 = undefined,
    len: [256]u8 = undefined,
    log: u8 = 0,

    /// The code for `freq`, whose last byte seen is `last`.
    fn make(t: *Tree, freq: *[256]u32, last: usize, n: usize) void {
        const fit = std.math.log2_int(usize, n - 1) -| 1;
        const least = std.math.log2_int(usize, @max(last, 1)) + 1;
        buildLengths(freq, &t.len, @intCast(std.math.clamp(fit, least, zstd.huff_log)));
        t.log = std.mem.max(u8, &t.len);
        var next: [zstd.huff_log + 2]u32 = @splat(0);
        for (t.len) |l| next[l] += 1;
        var from: u32 = 0;
        var l: usize = t.log;
        while (l > 0) : (l -= 1) {
            const k = next[l];
            next[l] = from >> @intCast(t.log - l);
            from += k << @intCast(t.log - l);
        }
        for (t.len, &t.code) |len, *c| if (len > 0) {
            c.* = @intCast(next[len]);
            next[len] += 1;
        };
    }

    /// The bytes what `freq` counts takes, or null where a byte of it has no code.
    fn size(t: *const Tree, freq: *const [256]u32) ?usize {
        var sum: usize = 0;
        for (freq, t.len) |f, l| {
            if (f > 0 and l == 0) return null;
            sum += @as(usize, f) * l;
        }
        return sum / 8;
    }

    /// The tree as a block carries it, as its length: a weight a byte value up to the last
    /// but one, FSE-coded where that is shorter than four bits each. Null where neither
    /// can hold it.
    fn write(t: *const Tree, last: usize, out: []u8) ?usize {
        var w: [256]u8 = undefined;
        for (t.len[0..last], w[0..last]) |l, *x| x.* = if (l == 0) 0 else t.log + 1 - l;
        if (packWeights(w[0..last], out[1..])) |n| if (n < 128 and (n < (last + 1) / 2 or last > 128)) {
            out[0] = @intCast(n);
            return 1 + n;
        };
        if (last > 128) return null;
        out[0] = @intCast(127 + last);
        w[last] = 0;
        for (0..(last + 1) / 2) |i| out[1 + i] = w[2 * i] << 4 | w[2 * i + 1];
        return 1 + (last + 1) / 2;
    }

    fn packWeights(w: []const u8, out: []u8) ?usize {
        if (w.len < 2) return null;
        var count: [zstd.huff_log + 2]u32 = @splat(0);
        for (w) |x| count[x] += 1;
        if (std.mem.max(u32, &count) == w.len) return null;
        const last = lastOf(&count);
        var norm: [zstd.huff_log + 2]i16 = undefined;
        const log = tableLog(6, w.len, last);
        normalize(norm[0 .. last + 1], count[0 .. last + 1], w.len, log, false);
        const n = writeNorm(norm[0 .. last + 1], log, out);
        var fse: Fse = undefined;
        fse.make(norm[0 .. last + 1], log);
        var p = Put{ .out = out[n..] };
        var s: [2]u32 = undefined;
        var i = w.len;
        while (i > 0) {
            i -= 1;
            if (i + 2 >= w.len) s[i & 1] = fse.start(w[i]) else fse.put(&p, &s[i & 1], w[i]);
            p.flush();
        }
        fse.end(&p, s[1]);
        fse.end(&p, s[0]);
        return n + p.close();
    }

    /// `src` as one stream, its last byte first, as its length.
    fn stream(t: *const Tree, src: []const u8, out: []u8) usize {
        var p = Put{ .out = out };
        var i = src.len;
        while (i % 5 != 0) {
            i -= 1;
            p.bits(t.code[src[i]], t.len[src[i]]);
        }
        p.flush();
        while (i > 0) : (i -= 5) {
            inline for (1..6) |k| {
                const b = src[i - k];
                p.bits(t.code[b], t.len[b]);
            }
            p.flush();
        }
        return p.close();
    }
};

/// The last of `count` that is not none, 0 where all are.
fn lastOf(count: []const u32) usize {
    var i = count.len - 1;
    while (i > 0 and count[i] == 0) i -= 1;
    return i;
}

/// An FSE table's log for `n` symbols up to `last`: no finer than they can tell apart,
/// and with room for each.
fn tableLog(max: u4, n: usize, last: usize) u4 {
    const fit = std.math.log2_int(usize, @max(n - 1, 1)) -| 2;
    const least = @min(std.math.log2_int(usize, n) + 1, std.math.log2_int(usize, @max(last, 1)) + 2);
    return @intCast(std.math.clamp(@max(@min(max, fit), least), 5, max));
}

/// `count`, of `n` in all, shared out over the `1 << log` states of a table in `norm`.
/// The rarest have one state each, or, with `rare`, the mark for less than one.
fn normalize(norm: []i16, count: []const u32, n: usize, log: u4, rare: bool) void {
    const size = @as(u64, 1) << log;
    var left: i32 = @intCast(size);
    var top: usize = 0;
    for (norm, count, 0..) |*x, c, s| {
        const share: usize = @intCast((@as(u64, c) << (@as(u6, log) + 8)) / n);
        x.* = if (c == 0) 0 else if (c <= n >> log) if (rare) -1 else 1 else blk: {
            const whole = share >> 8;
            break :blk @intCast(@max(1, whole + @intFromBool(whole < round.len and share & 255 > round[whole & 7])));
        };
        left -= @intCast(@abs(x.*));
        if (x.* > norm[top]) top = s;
    }
    if (-left < norm[top] >> 1) {
        norm[top] += @intCast(left);
        return;
    }
    while (left < 0) : (left += 1) {
        const most = std.mem.indexOfMax(i16, norm);
        norm[most] -= 1;
    }
    norm[top] += @intCast(left);
}

/// The part of a state, in 256ths, past which a symbol of so many whole ones gets one
/// more: a rare symbol loses more by a state too few than a frequent one.
const round = [8]u8{ 0, 115, 123, 127, 134, 171, 183, 202 };

/// `norm` as a block carries it, as its length.
fn writeNorm(norm: []const i16, log: u4, out: []u8) usize {
    var p = Put{ .out = out };
    p.bits(log - 5, 4);
    var left: i32 = (@as(i32, 1) << log) + 1;
    var limit: i32 = @as(i32, 1) << log;
    var width: u32 = @as(u32, log) + 1;
    var s: usize = 0;
    while (left > 1) {
        const spare = 2 * limit - 1 - left;
        const x = norm[s];
        s += 1;
        left -= @intCast(@abs(x));
        var c: i32 = @as(i32, x) + 1;
        const short = c < spare;
        if (c >= limit) c += spare;
        p.bits(@intCast(c), width - @intFromBool(short));
        p.flush();
        while (left < limit) {
            width -= 1;
            limit >>= 1;
        }
        if (x == 0) {
            var run: usize = 0;
            while (norm[s + run] == 0) run += 1;
            s += run;
            while (run >= 3) : (run -= 3) {
                p.bits(3, 2);
                p.flush();
            }
            p.bits(run, 2);
            p.flush();
        }
    }
    return p.at + @intFromBool(p.n > 0);
}

const max_log = zstd.max_log;

/// An FSE table to write by: the states, by symbol, and for each symbol the bits a state
/// gives up to it and where its states begin.
const Fse = struct {
    const Step = struct { bits: u32, from: i32 };

    log: u4,
    n: u8,
    next: [1 << max_log]u16,
    step: [53]Step,
    norm: [53]i16,

    fn make(t: *Fse, norm: []const i16, log: u4) void {
        const size = @as(u32, 1) << log;
        t.log = log;
        t.n = @intCast(norm.len);
        @memcpy(t.norm[0..norm.len], norm);
        var sym: [1 << max_log]u8 = undefined;
        zstd.lay(norm, log, &sym);
        var from: [53]u16 = undefined;
        var total: u16 = 0;
        for (norm, t.step[0..norm.len], from[0..norm.len]) |x, *st, *f| {
            f.* = total;
            const k: u16 = @abs(x);
            const most: u32 = if (k < 2) log else log - std.math.log2_int(u32, k - 1);
            st.* = .{ .bits = (most << 16) -% (if (k < 2) size else @as(u32, k) << @intCast(most)), .from = @as(i32, total) - @max(k, 1) };
            total += k;
        }
        for (sym[0..size], 0..) |s, i| {
            t.next[from[s]] = @intCast(size + i);
            from[s] += 1;
        }
    }

    /// A table of `s` alone, which takes no bits.
    fn only(t: *Fse, s: usize) void {
        t.log = 0;
        t.n = @intCast(s + 1);
        @memset(t.norm[0..s], 0);
        t.norm[s] = 1;
        t.next[0] = 0;
        t.step[s] = .{ .bits = 0, .from = 0 };
    }

    /// The state a stream that ends with `s` is read down to.
    inline fn start(t: *const Fse, s: usize) u32 {
        const st = t.step[s];
        const k = (st.bits +% (1 << 15)) >> 16;
        const v = (k << 16) -% st.bits;
        return t.next[@intCast(@as(i32, @intCast(v >> @truncate(k))) + st.from)];
    }

    /// Writes the bits that lead from the state `s` is read in to `state`, and makes that
    /// the state.
    inline fn put(t: *const Fse, p: *Put, state: *u32, s: usize) void {
        const st = t.step[s];
        const k = (state.* +% st.bits) >> 16;
        p.bits(state.* & ((@as(u32, 1) << @truncate(k)) - 1), k);
        state.* = t.next[@intCast(@as(i32, @intCast(state.* >> @truncate(k))) + st.from)];
    }

    /// Writes the state a reader starts from.
    inline fn end(t: *const Fse, p: *Put, state: u32) void {
        p.bits(state & ((@as(u32, 1) << t.log) - 1), t.log);
    }

    /// The bits, in 256ths, what `count` counts takes, null where one of it has no state.
    fn cost(t: *const Fse, count: []const u32) ?u64 {
        if (count.len > t.n) return null;
        return costOf(t.norm[0..t.n], t.log, count);
    }
};

fn costOf(norm: []const i16, log: u4, count: []const u32) ?u64 {
    var sum: u64 = 0;
    for (count, norm[0..count.len]) |c, x| {
        if (c == 0) continue;
        if (x == 0) return null;
        sum += @as(u64, c) * (@as(u32, log) * 256 - log256[@abs(x)]);
    }
    return sum;
}

/// The binary logarithm of a number of states, in 256ths.
const log256: [(1 << max_log) + 1]u16 = blk: {
    @setEvalBranchQuota(20_000);
    var t: [(1 << max_log) + 1]u16 = undefined;
    t[0] = 0;
    for (t[1..], 1..) |*x, i| x.* = @intFromFloat(@log2(@as(f64, i)) * 256);
    break :blk t;
};

/// The code of each number of literals, or of a match's length less three, under these;
/// past them it is one of a power of two.
const lit_codes = codesOf(64, zstd.literal_length.base, 0);
const len_codes = codesOf(128, zstd.match_length.base, 3);

fn codesOf(comptime n: usize, comptime base: []const u32, comptime less: u32) [n]u8 {
    @setEvalBranchQuota(20_000);
    var t: [n]u8 = undefined;
    var c: usize = 0;
    for (&t, 0..) |*x, i| {
        while (c + 1 < base.len and base[c + 1] - less <= i) c += 1;
        x.* = c;
    }
    return t;
}

/// One of a sequence's three numbers over a block: the table last written by, `held` once
/// one was, and the block's codes and how many there are of each.
const Coder = struct {
    now: Fse,
    held: bool,
    codes: [block_max / min_match + 1]u8,
    count: [53]u32,

    /// Settles the block's table, writes what a reader needs of it and says how it is
    /// given: the format's own, a single code, a new table or the last one.
    fn settle(c: *Coder, comptime num: zstd.Number, n: usize, out: []u8, at: *usize) u8 {
        const count = c.count[0 .. lastOf(c.count[0..num.base.len]) + 1];
        const last = count.len - 1;
        const old = if (c.held) c.now.cost(count) else null;
        const own = if (count.len <= num.default.len) costOf(num.default, num.default_log, count) else null;
        if (count[last] == n) {
            if (old == 0) return 3;
            c.held = true;
            if (n <= 2 and own != null) {
                c.now.make(num.default, num.default_log);
                return 0;
            }
            c.now.only(last);
            out[at.*] = @intCast(last);
            at.* += 1;
            return 1;
        }
        var norm: [53]i16 = undefined;
        const log = tableLog(num.log, n, last);
        normalize(norm[0..count.len], count, n, log, n >= 2048);
        const len = writeNorm(norm[0..count.len], log, out[at.*..]);
        const new = costOf(norm[0..count.len], log, count).? + len * 8 * 256;
        const least = @min(new, own orelse new, old orelse new);
        if (old == least) return 3;
        c.held = true;
        if (own == least) {
            c.now.make(num.default, num.default_log);
            return 0;
        }
        c.now.make(norm[0..count.len], log);
        at.* += len;
        return 2;
    }
};

const State = struct {
    long: []u32,
    short: []u32,
    /// The last three distances, as a reader of the blocks so far has them.
    rep: [3]u32,
    tree: Tree,
    spare: Tree,
    ll: Coder,
    of: Coder,
    ml: Coder,
    n: usize,
    lit_n: usize,
    seqs: [block_max / min_match + 1]Seq,
    lits: [block_max + slop]u8,

    /// `n` bytes to compress: a short page gets small tables, as clearing them would
    /// take longer than the page.
    fn init(gpa: std.mem.Allocator, n: usize) !*State {
        const st = try gpa.create(State);
        errdefer gpa.destroy(st);
        const size = std.math.ceilPowerOfTwoAssert(usize, @max(n, 256));
        const long: usize = @min(size, 1 << long_log);
        const short: usize = @min(size, 1 << short_log);
        const tables = try gpa.alloc(u32, long + short);
        @memset(tables, 0);
        st.long = tables[0..long];
        st.short = tables[st.long.len..];
        st.rep = .{ 1, 4, 8 };
        st.tree.log = 0;
        st.ll.held = false;
        st.of.held = false;
        st.ml.held = false;
        return st;
    }

    fn deinit(st: *State, gpa: std.mem.Allocator) void {
        gpa.free(st.long.ptr[0 .. st.long.len + st.short.len]);
        gpa.destroy(st);
    }

    /// Writes `src[from..to]` as a block, as its length.
    fn block(st: *State, src: []const u8, from: usize, to: usize, last: bool, out: []u8) usize {
        const n = to - from;
        const end: u32 = @intFromBool(last);
        if (n > 0 and std.mem.allEqual(u8, src[from + 1 .. to], src[from])) {
            std.mem.writeInt(u24, out[0..3], @intCast(end | 1 << 1 | n << 3), .little);
            out[3] = src[from];
            return 4;
        }
        if (n > 16) {
            st.find(src, from, to);
            const kept = st.rep;
            st.codes();
            const len = st.body(out[3..]);
            if (len + (n >> 6) + 2 < n) {
                std.mem.writeInt(u24, out[0..3], @intCast(end | 2 << 1 | len << 3), .little);
                return 3 + len;
            }
            st.rep = kept;
            st.tree.log = 0;
            st.ll.held = false;
            st.of.held = false;
            st.ml.held = false;
        }
        std.mem.writeInt(u24, out[0..3], @intCast(end | n << 3), .little);
        @memcpy(out[3..][0..n], src[from..to]);
        return 3 + n;
    }

    inline fn load(comptime T: type, p: [*]const u8, at: usize) T {
        return std.mem.readInt(T, p[at..][0..@sizeOf(T)], .little);
    }

    /// How many bytes from `a` equal those from `b`, further on and before `to`.
    inline fn same(p: [*]const u8, a: usize, b: usize, to: usize) usize {
        var n: usize = 0;
        while (b + n + 8 <= to) : (n += 8) {
            const x = load(u64, p, a + n) ^ load(u64, p, b + n);
            if (x != 0) return n + @ctz(x) / 8;
        }
        while (b + n < to and p[a + n] == p[b + n]) n += 1;
        return n;
    }

    /// Adds the literals from `from` to `at` and the match of `len` bytes after them.
    inline fn add(st: *State, src: []const u8, from: usize, at: usize, off: usize, len: usize) void {
        const n = at - from;
        const to = st.lits[st.lit_n..].ptr;
        if (at + 16 <= src.len) {
            to[0..16].* = src[from..][0..16].*;
            if (n > 16) {
                var k: usize = 16;
                while (k < n) : (k += 16) (to + k)[0..16].* = src.ptr[from + k ..][0..16].*;
            }
        } else @memcpy(to[0..n], src[from..at]);
        st.lit_n += n;
        st.seqs[st.n] = .{ .lits = @intCast(n), .len = @intCast(len), .off = @intCast(off) };
        st.n += 1;
    }

    /// The sequences and literals `src[from..to]` is made of, matches being found in all
    /// the window before it. The first of these that holds at a place is taken: the last
    /// distance again one byte on, eight bytes seen before, or five with, at the next
    /// place, eight; and a match is taken back over the bytes before it. The next place is
    /// looked up while this one is compared, as most have no match.
    fn find(st: *State, src: []const u8, from: usize, to: usize) void {
        st.n = 0;
        st.lit_n = 0;
        const p = src.ptr;
        const long = st.long.ptr;
        const short = st.short.ptr;
        const ls: u6 = @intCast(64 - @as(u32, std.math.log2_int(usize, st.long.len)));
        const ss: u6 = @intCast(64 - @as(u32, std.math.log2_int(usize, st.short.len)));
        const H = struct {
            inline fn eight(v: u64, s: u6) usize {
                return @intCast((v *% 0xCF1BBCDCB7A56463) >> s);
            }
            inline fn five(v: u64, s: u6) usize {
                return @intCast(((v << 24) *% 889523592379) >> s);
            }
        };
        const end = to -| tail;
        var anchor = from;
        var at = @max(from, 1);
        var o1: usize = st.rep[0];
        var o2: usize = st.rep[1];
        blocks: while (at < end) {
            var step: usize = 1;
            var grow = at + stride;
            var on = at + 1;
            var v = load(u64, p, at);
            var hl = H.eight(v, ls);
            var far: usize = long[hl];
            var m: usize = undefined;
            var c: usize = undefined;
            const was = while (true) {
                const hs = H.five(v, ss);
                const near: usize = short[hs];
                long[hl] = @intCast(at);
                short[hs] = @intCast(at);
                if (load(u32, p, at + 1 - o1) == @as(u32, @truncate(v >> 8))) {
                    const len = 4 + same(p, at + 5 - o1, at + 5, to);
                    st.add(src, anchor, at + 1, o1, len);
                    anchor = at + 1 + len;
                    break at;
                }
                const w = load(u64, p, on);
                const next = H.eight(w, ls);
                var len: usize = undefined;
                if (load(u64, p, far) == v and at - far <= window) {
                    m = at;
                    c = far;
                    len = 8;
                } else {
                    const beyond: usize = long[next];
                    if (load(u32, p, near) != @as(u32, @truncate(v)) or at - near > window) {
                        if (on >= grow) {
                            step += 1;
                            grow += stride;
                        }
                        at = on;
                        on += step;
                        if (on >= end) break :blocks;
                        v = w;
                        hl = next;
                        far = beyond;
                        continue;
                    }
                    if (load(u64, p, beyond) == w and on - beyond <= window) {
                        m = on;
                        c = beyond;
                        len = 8;
                    } else {
                        m = at;
                        c = near;
                        len = 4;
                    }
                }
                len += same(p, c + len, m + len, to);
                const off = m - c;
                while (m > anchor and c > 0 and p[m - 1] == p[c - 1]) {
                    m -= 1;
                    c -= 1;
                    len += 1;
                }
                if (step < min_match) long[next] = @intCast(on);
                if (off != o1) {
                    o2 = o1;
                    o1 = off;
                }
                st.add(src, anchor, m, off, len);
                anchor = m + len;
                break at;
            };
            at = anchor;
            if (at >= end) break;
            const a = load(u64, p, was + 2);
            const b = load(u64, p, at - 2);
            long[H.eight(a, ls)] = @intCast(was + 2);
            short[H.five(a, ss)] = @intCast(was + 2);
            long[H.eight(b, ls)] = @intCast(at - 2);
            short[H.five(load(u64, p, at - 1), ss)] = @intCast(at - 1);
            while (at < end and load(u32, p, at - o2) == load(u32, p, at)) {
                const k = 4 + same(p, at + 4 - o2, at + 4, to);
                std.mem.swap(usize, &o1, &o2);
                const x = load(u64, p, at);
                long[H.eight(x, ls)] = @intCast(at);
                short[H.five(x, ss)] = @intCast(at);
                st.add(src, at, at, o1, k);
                at += k;
                anchor = at;
            }
        }
        @memcpy(st.lits[st.lit_n..][0 .. to - anchor], src[anchor..to]);
        st.lit_n += to - anchor;
    }

    /// The block's sequences as the format's codes, counted: a distance that is one of the
    /// last three, or just under the last where no literals come between, says which.
    fn codes(st: *State) void {
        @memset(&st.ll.count, 0);
        @memset(&st.of.count, 0);
        @memset(&st.ml.count, 0);
        var r = st.rep;
        for (st.seqs[0..st.n], 0..) |*s, i| {
            const off = s.off;
            const some = @intFromBool(s.lits != 0);
            const k = @ctz(@as(u8, @intFromBool(off == r[0]) & some) | @as(u8, @intFromBool(off == r[1])) << 1 |
                @as(u8, @intFromBool(off == r[2])) << 2 | @as(u8, @intFromBool(off == r[0] - 1) & ~some) << 3 | 1 << 4);
            s.off = if (k == 4) off + 3 else @as(u32, k) + some;
            r[2] = if (k > 1) r[1] else r[2];
            r[1] = if (k > 0) r[0] else r[1];
            r[0] = off;
            s.len -= 3;
            const lc = if (s.lits < lit_codes.len) lit_codes[s.lits] else @as(u8, std.math.log2_int(u32, s.lits)) + 19;
            const mc = if (s.len < len_codes.len) len_codes[s.len] else @as(u8, std.math.log2_int(u32, s.len)) + 36;
            const oc = std.math.log2_int(u32, s.off);
            st.ll.codes[i] = lc;
            st.ml.codes[i] = mc;
            st.of.codes[i] = oc;
            st.ll.count[lc] += 1;
            st.ml.count[mc] += 1;
            st.of.count[oc] += 1;
        }
        st.rep = r;
    }

    /// The block's literals and sequences, as their length.
    fn body(st: *State, out: []u8) usize {
        var at = st.literals(out);
        const n = st.n;
        if (n < 128) {
            out[at] = @intCast(n);
            at += 1;
        } else if (n < 0x7F00) {
            out[at] = @intCast((n >> 8) + 128);
            out[at + 1] = @truncate(n);
            at += 2;
        } else {
            out[at] = 255;
            std.mem.writeInt(u16, out[at + 1 ..][0..2], @intCast(n - 0x7F00), .little);
            at += 3;
        }
        if (n == 0) return at;
        const modes = at;
        at += 1;
        const l = st.ll.settle(zstd.literal_length, n, out, &at);
        const o = st.of.settle(zstd.offset_code, n, out, &at);
        const m = st.ml.settle(zstd.match_length, n, out, &at);
        out[modes] = l << 6 | o << 4 | m << 2;
        return at + st.sequences(out[at..]);
    }

    fn sequences(st: *State, out: []u8) usize {
        const lt = &st.ll.now;
        const ot = &st.of.now;
        const mt = &st.ml.now;
        var p = Put{ .out = out };
        var i = st.n - 1;
        var ls = lt.start(st.ll.codes[i]);
        var os = ot.start(st.of.codes[i]);
        var ms = mt.start(st.ml.codes[i]);
        while (true) {
            const s = st.seqs[i];
            const lb = zstd.ll_bits[st.ll.codes[i]];
            const mb = zstd.ml_bits[st.ml.codes[i]];
            const ob = st.of.codes[i];
            if (@as(u32, lb) + mb + ob > 30) p.flush();
            p.bits(s.lits & ((@as(u32, 1) << @intCast(lb)) - 1), lb);
            p.bits(s.len & ((@as(u32, 1) << @intCast(mb)) - 1), mb);
            p.bits(s.off & ((@as(u32, 1) << @intCast(ob)) - 1), ob);
            p.flush();
            if (i == 0) break;
            i -= 1;
            ot.put(&p, &os, st.of.codes[i]);
            mt.put(&p, &ms, st.ml.codes[i]);
            lt.put(&p, &ls, st.ll.codes[i]);
        }
        p.flush();
        mt.end(&p, ms);
        ot.end(&p, os);
        lt.end(&p, ls);
        p.flush();
        return p.close();
    }

    /// The block's literals, as their length: one byte over and over, Huffman-coded by the
    /// last block's tree or a new one, or as they are.
    fn literals(st: *State, out: []u8) usize {
        const src = st.lits[0..st.lit_n];
        if (src.len >= 64) {
            var freq: [256]u32 = undefined;
            count(src, &freq);
            const most = std.mem.max(u32, &freq);
            if (most == src.len) {
                const n = plain(1, src.len, out);
                out[n] = src[0];
                return n + 1;
            }
            if (most > (src.len >> 7) + 4) if (st.huffman(src, &freq, out)) |n| return n;
        }
        const n = plain(0, src.len, out);
        @memcpy(out[n..][0..src.len], src);
        return n + src.len;
    }

    /// The header of `n` literals stored as they are, or of one byte repeated.
    fn plain(kind: u32, n: usize, out: []u8) usize {
        const w: u32 = @intCast(n);
        if (n < 32) {
            out[0] = @intCast(kind | w << 3);
            return 1;
        }
        if (n < 4096) {
            std.mem.writeInt(u16, out[0..2], @intCast(kind | 1 << 2 | w << 4), .little);
            return 2;
        }
        std.mem.writeInt(u24, out[0..3], @intCast(kind | 3 << 2 | w << 4), .little);
        return 3;
    }

    fn huffman(st: *State, src: []const u8, freq: *[256]u32, out: []u8) ?usize {
        const last = lastOf(freq);
        const old = if (st.tree.log > 0) st.tree.size(freq) else null;
        const head: usize = if (src.len < 1024) 3 else if (src.len < 16384) 4 else 5;
        const four = src.len >= 256;
        st.spare.make(freq, last, src.len);
        var at = head;
        var kind: u64 = 3;
        const tree = st.spare.write(last, out[head..]);
        if (tree) |n| if (old == null or old.? > n + st.spare.size(freq).?) {
            std.mem.swap(Tree, &st.tree, &st.spare);
            kind = 2;
            at += n;
        };
        if (kind == 3 and old == null) return null;
        if (four) {
            const each = (src.len + 3) / 4;
            const sizes = at;
            at += 6;
            for (0..4) |i| {
                const n = st.tree.stream(src[i * each .. @min(src.len, (i + 1) * each)], out[at..]);
                if (i < 3) std.mem.writeInt(u16, out[sizes + 2 * i ..][0..2], @intCast(n), .little);
                at += n;
            }
        } else at += st.tree.stream(src, out[at..]);
        const size = at - head;
        if (size + (src.len >> 6) + 2 >= src.len) {
            if (kind == 2) st.tree.log = 0;
            return null;
        }
        const form: u64 = if (!four) 0 else if (head == 3) 1 else head - 2;
        const width: u6 = if (head == 3) 10 else if (head == 4) 14 else 18;
        const w = kind | form << 2 | @as(u64, src.len) << 4 | @as(u64, size) << (4 + width);
        for (out[0..head], 0..) |*b, i| b.* = @truncate(w >> @intCast(8 * i));
        return at;
    }

    /// How often each byte is in `src`, over four tables as the same byte in a row would
    /// wait for its own count.
    fn count(src: []const u8, freq: *[256]u32) void {
        var t: [4][256]u32 = @splat(@splat(0));
        var i: usize = 0;
        while (i + 8 <= src.len) : (i += 8) {
            const w = std.mem.readInt(u64, src[i..][0..8], .little);
            inline for (0..8) |k| t[k & 3][@as(u8, @truncate(w >> (8 * k)))] += 1;
        }
        for (src[i..]) |b| t[0][b] += 1;
        for (freq, 0..) |*f, b| f.* = t[0][b] + t[1][b] + t[2][b] + t[3][b];
    }
};

const testing = std.testing;

/// `src` compressed, and read back by basalt's decoder and by std's.
fn roundTrip(src: []const u8) !usize {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const z = try compress(a, src);
    const out = try a.alloc(u8, src.len);
    try zstd.decompress(a, z, out);
    try testing.expect(std.mem.eql(u8, src, out));
    var in: std.Io.Reader = .fixed(z);
    var d: std.compress.zstd.Decompress = .init(&in, try a.alloc(u8, window + std.compress.zstd.block_size_max), .{ .window_len = window });
    @memset(out, 0);
    try d.reader.readSliceAll(out);
    try testing.expect(std.mem.eql(u8, src, out));
    try testing.expectError(error.EndOfStream, d.reader.takeByte());
    return z.len;
}

test "zstd: what is written reads back, by std's decoder too, at every size a header or a block changes at" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(3);
    const noise = try a.alloc(u8, 200_000);
    prng.random().bytes(noise);
    for (0..70) |n| _ = try roundTrip(noise[0..n]);
    inline for (.{ .words, .numbers, .runs }) |kind| {
        const s = try zstd.sample(a, kind, 150_000);
        for ([_]usize{ 0, 1, 2, 16, 17, 25, 63, 64, 65, 255, 256, 257, 1023, 1024, 5000, 16383, 16384, 65791, 65792, block_max - 1, block_max, block_max + 1, 150_000 }) |n| _ = try roundTrip(s[0..n]);
    }
    for ([_]usize{ 255, 1024, block_max, 200_000 }) |n| try testing.expect(try roundTrip(noise[0..n]) <= n + 18);
}

test "zstd: repeated text and rising numbers come out about as small as the reference library's" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try testing.expect(try roundTrip(try zstd.sample(a, .words, 40_000)) < @embedFile("../testdata/zstd_words3.zst").len * 103 / 100);
    try testing.expect(try roundTrip(try zstd.sample(a, .numbers, 300_000)) < @embedFile("../testdata/zstd_numbers1.zst").len * 103 / 100);
}

test "zstd: a page longer than the window says so and matches nothing past it" {
    const a = testing.allocator;
    const n = window + 300_000;
    const s = try a.alloc(u8, n);
    defer a.free(s);
    var prng = std.Random.DefaultPrng.init(5);
    prng.random().bytes(s[0..4096]);
    for (s[4096..], 0..) |*b, i| b.* = @truncate(i % 251);
    @memcpy(s[n - 4096 ..], s[0..4096]);
    @memcpy(s[200_000..][0..4096], s[0..4096]);
    try testing.expect(try roundTrip(s) > 2 * 4096);
    var ar = std.heap.ArenaAllocator.init(a);
    defer ar.deinit();
    const z = try compress(ar.allocator(), s);
    try testing.expectEqual(@as(u8, 2 << 6), z[4]);
    try testing.expectEqual(@as(u8, (window_log - 10) << 3), z[5]);
}

/// Compresses what `input` spells out, bytes and earlier ones again, and reads it back.
fn fuzzRoundTrip(_: void, input: []const u8) anyerror!void {
    var mem: [40_000]u8 = undefined;
    var n: usize = 0;
    var i: usize = 0;
    while (i + 3 < input.len) : (i += 4) {
        const len = @as(usize, input[i + 1]) * (1 + input[i] % 4);
        if (n + len > mem.len) break;
        const back = 1 + std.mem.readInt(u16, input[i + 2 ..][0..2], .little) % 5000;
        switch (input[i] >> 6) {
            0 => for (mem[n..][0..len], 0..) |*b, k| {
                b.* = input[(i + k) % input.len] ^ @as(u8, @truncate(k >> 6));
            },
            1 => @memset(mem[n..][0..len], input[i + 2]),
            else => for (n..n + len) |k| {
                mem[k] = if (k >= back) mem[k - back] else input[i + 3];
            },
        }
        n += len;
    }
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const z = try compress(a, mem[0..n]);
    const out = try a.alloc(u8, n);
    try zstd.decompress(a, z, out);
    if (!std.mem.eql(u8, mem[0..n], out)) return error.Differs;
}

test "fuzz: zstd reads back whatever was compressed" {
    const corpus = [_][]const u8{ @embedFile("../testdata/zstd_words3.zst"), @embedFile("../testdata/rows.csv.gz"), "\x00\x10ab\x80\x30\x02\x00\x40\xff\x07\x07\xc0\x90\x20\x01" };
    try testing.fuzz({}, fuzzRoundTrip, .{ .corpus = &corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzRoundTrip, &corpus);
}
