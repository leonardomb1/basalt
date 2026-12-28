//! ZSTD (RFC 8878) decompressed in one call into a buffer of the known size, as a
//! Parquet page or an Arrow buffer states it. Matches are copied from the output
//! itself, so no window is kept, and what a frame decodes to is its place in `out`.
//!
//! A block is its literals, Huffman-coded in one or four streams, and its sequences,
//! three FSE-coded numbers each: literals to copy, then how far back and how long a
//! match. Both are bit streams read from their end, 64 bits at a time (`Bits`). Copies
//! run over their end in 16-byte steps while there is room and are exact near the end of
//! either side. The input is untrusted: every table, length, offset and stream is
//! checked, and a stream read past its start is found by its count of bits.

const std = @import("std");

pub const Error = error{CorruptCompressedData} || std.mem.Allocator.Error;

const bad = error.CorruptCompressedData;
pub const block_max = 128 << 10;
/// Bytes a copy may write past its end.
const slop = 32;

pub const magic = 0xFD2FB528;
const skippable = 0x184D2A50;

pub fn decompress(arena: std.mem.Allocator, src: []const u8, out: []u8) Error!void {
    const st = try arena.create(State);
    defer arena.destroy(st);
    var in = src;
    var at: usize = 0;
    while (in.len > 0) {
        if (in.len < 4) return bad;
        const m = std.mem.readInt(u32, in[0..4], .little);
        if (m & 0xFFFF_FFF0 == skippable) {
            if (in.len < 8) return bad;
            const n: usize = std.mem.readInt(u32, in[4..8], .little);
            if (n > in.len - 8) return bad;
            in = in[8 + n ..];
            continue;
        }
        if (m != magic) return bad;
        try st.frame(&in, out, &at);
    }
    if (at != out.len) return bad;
}

inline fn load64(p: []const u8, at: usize) u64 {
    return std.mem.readInt(u64, p[at..][0..8], .little);
}

inline fn copy16(to: [*]u8, from: [*]const u8) void {
    to[0..16].* = from[0..16].*;
}

/// A bit stream read backwards from the highest set bit of its last byte. `word` is the
/// eight bytes at `at`, of which `used` bits, from the top, are spent.
const Bits = struct {
    src: []const u8,
    at: usize,
    word: u64,
    used: u32,

    fn init(src: []const u8) Error!Bits {
        if (src.len == 0) return bad;
        const end = src[src.len - 1];
        if (end == 0) return bad;
        const mark: u32 = @as(u32, @clz(end)) + 1;
        if (src.len >= 8) return .{ .src = src, .at = src.len - 8, .word = load64(src, src.len - 8), .used = mark };
        var w: u64 = 0;
        for (src, 0..) |b, i| w |= @as(u64, b) << @intCast(8 * i);
        return .{ .src = src, .at = 0, .word = w, .used = mark + @as(u32, @intCast(8 * (8 - src.len))) };
    }

    /// The next `n` bits, at most 56 and more than none, not spent.
    inline fn peek(self: *const Bits, n: u32) u64 {
        return (self.word << @truncate(self.used)) >> @truncate(64 - n);
    }

    /// The next `n` bits, which may be none, spent.
    inline fn take(self: *Bits, n: u32) u64 {
        const v = ((self.word << @truncate(self.used)) >> 1) >> @truncate(63 - n);
        self.used += n;
        return v;
    }

    /// At least 57 bits ready, or all that are left; false once more were spent than
    /// there were.
    inline fn refill(self: *Bits) bool {
        if (self.at >= 8) {
            self.at -= self.used >> 3;
            self.used &= 7;
            self.word = load64(self.src, self.at);
            return true;
        }
        return self.refillLast();
    }

    fn refillLast(self: *Bits) bool {
        if (self.used > 64) return false;
        const n = @min(self.used >> 3, self.at);
        self.at -= n;
        self.used -= @intCast(n * 8);
        if (self.src.len >= 8) self.word = load64(self.src, self.at);
        return true;
    }

    fn spent(self: *const Bits) bool {
        return self.at == 0 and self.used == 64;
    }
};

/// A sequence number's decoding table entry: the value is `base` plus `extra` bits, the
/// next state `next` plus `bits` bits.
const Entry = packed struct(u64) { base: u32, next: u16, extra: u8, bits: u8 };

pub const max_log = 9;

const Table = struct {
    log: u8 = 0,
    e: [1 << max_log]Entry = undefined,
};

const ll_base = [36]u32{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 20, 22, 24, 28, 32, 40, 48, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536 };
pub const ll_bits = [36]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
const ml_base = [53]u32{ 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027, 2051, 4099, 8195, 16387, 32771, 65539 };
pub const ml_bits = [53]u8{ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
/// The largest offset code read: further back than any buffer decoded here reaches.
const of_codes = 32;
const of_base: [of_codes]u32 = blk: {
    var t: [of_codes]u32 = undefined;
    for (&t, 0..) |*x, i| x.* = 1 << i;
    break :blk t;
};
const of_bits: [of_codes]u8 = blk: {
    var t: [of_codes]u8 = undefined;
    for (&t, 0..) |*x, i| x.* = i;
    break :blk t;
};

/// One of a sequence's three numbers: its codes' values, its largest table and the
/// distribution it has when a block gives none.
pub const Number = struct { base: []const u32, extra: []const u8, log: u4, default: []const i16, default_log: u4 };

pub const literal_length = Number{ .base = &ll_base, .extra = &ll_bits, .log = 9, .default_log = 6, .default = &.{ 4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1, -1, -1, -1, -1 } };
pub const offset_code = Number{ .base = &of_base, .extra = &of_bits, .log = 8, .default_log = 5, .default = &.{ 1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1 } };
pub const match_length = Number{ .base = &ml_base, .extra = &ml_bits, .log = 9, .default_log = 6, .default = &.{ 1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1 } };

/// An FSE table's symbols laid out: for each state its symbol, the bits its next state
/// takes and what they are added to.
fn spread(norm: []const i16, log: u4, sym: []u8, bits: []u8, next: []u16) void {
    const size = @as(usize, 1) << log;
    lay(norm, log, sym);
    var seen: [256]u16 = undefined;
    for (norm, seen[0..norm.len]) |n, *x| x.* = @abs(n);
    for (sym[0..size], bits[0..size], next[0..size]) |s, *b, *x| {
        const k = seen[s];
        seen[s] += 1;
        const nb: u4 = log - std.math.log2_int(u16, k);
        b.* = nb;
        x.* = @intCast((@as(usize, k) << nb) - size);
    }
}

/// The symbol of each state of the table `norm` describes.
pub fn lay(norm: []const i16, log: u4, sym: []u8) void {
    const size = @as(usize, 1) << log;
    var high = size;
    for (norm, 0..) |n, s| if (n == -1) {
        high -= 1;
        sym[high] = @intCast(s);
    };
    const step = (size >> 1) + (size >> 3) + 3;
    var at: usize = 0;
    for (norm, 0..) |n, s| {
        var k = n;
        while (k > 0) : (k -= 1) {
            sym[at] = @intCast(s);
            at = (at + step) & (size - 1);
            while (at >= high) at = (at + step) & (size - 1);
        }
    }
}

fn build(t: *Table, num: Number, norm: []const i16, log: u4) void {
    var sym: [1 << max_log]u8 = undefined;
    var bits: [1 << max_log]u8 = undefined;
    var next: [1 << max_log]u16 = undefined;
    spread(norm, log, &sym, &bits, &next);
    t.log = log;
    for (t.e[0 .. @as(usize, 1) << log], 0..) |*e, i| e.* = .{ .base = num.base[sym[i]], .extra = num.extra[sym[i]], .bits = bits[i], .next = next[i] };
}

/// A table's distribution, at most `norm.len` symbols at a log of at most `max`: how many
/// symbols it has, its log, and the bytes it takes.
fn distribution(src: []const u8, norm: []i16, max: u4) Error!struct { n: usize, log: u4, len: usize } {
    var pos: usize = 0;
    const Fwd = struct {
        fn peek(s: []const u8, at: usize) u32 {
            var w: u64 = 0;
            const from = @min(at / 8, s.len);
            for (s[from..@min(from + 5, s.len)], 0..) |b, i| w |= @as(u64, b) << @intCast(8 * i);
            return @truncate(w >> @intCast(at % 8));
        }
    };
    const log = Fwd.peek(src, 0) % 16 + 5;
    if (log > max) return bad;
    pos = 4;
    var left: i32 = (@as(i32, 1) << @intCast(log)) + 1;
    var limit: i32 = @as(i32, 1) << @intCast(log);
    var width: u5 = @intCast(log + 1);
    var n: usize = 0;
    while (left > 1) {
        if (n >= norm.len) return bad;
        const spare = 2 * limit - 1 - left;
        const v: i32 = @intCast(Fwd.peek(src, pos) & @as(u32, @intCast(2 * limit - 1)));
        var c: i32 = v & (limit - 1);
        if (c < spare) {
            pos += width - 1;
        } else {
            c = if (v >= limit) v - spare else v;
            pos += width;
        }
        c -= 1;
        left -= @intCast(@abs(c));
        if (left < 1) return bad;
        norm[n] = @intCast(c);
        n += 1;
        while (left < limit) {
            width -= 1;
            limit >>= 1;
        }
        if (c == 0) while (true) {
            const r = Fwd.peek(src, pos) & 3;
            pos += 2;
            if (r > norm.len - n) return bad;
            @memset(norm[n..][0..r], 0);
            n += r;
            if (r < 3) break;
        };
        if (pos > src.len * 8) return bad;
    }
    if (left != 1) return bad;
    return .{ .n = n, .log = @intCast(log), .len = (pos + 7) / 8 };
}

pub const huff_log = 11;
const Code = packed struct(u16) { bits: u8, sym: u8 };

const State = struct {
    ll: Table,
    of: Table,
    ml: Table,
    huff: [1 << huff_log]Code,
    /// The bits a Huffman code takes at most, 0 before a block has given a tree.
    tree: u8,
    /// Whether the sequence tables may be repeated.
    seqs: bool,
    rep: [3]usize,
    lits: [block_max + slop]u8,

    /// The frame at the start of `in`, passed, decoded into `out` from `at` on.
    fn frame(st: *State, in: *[]const u8, out: []u8, at: *usize) Error!void {
        var src = in.*;
        if (src.len < 6) return bad;
        const d = src[4];
        var pos: usize = 5;
        const single = d & 0x20 != 0;
        if (d & 0x08 != 0) return bad;
        if (!single) pos += 1;
        const id_len: usize = ([4]u8{ 0, 1, 2, 4 })[d & 3];
        const size_len: usize = if (d >> 6 == 0) @intFromBool(single) else @as(usize, 1) << @intCast(d >> 6);
        if (src.len < pos + id_len + size_len) return bad;
        for (src[pos..][0..id_len]) |b| if (b != 0) return bad;
        pos += id_len;
        if (size_len > 0) {
            var n: u64 = 0;
            for (src[pos..][0..size_len], 0..) |b, i| n |= @as(u64, b) << @intCast(8 * i);
            if (size_len == 2) n += 256;
            if (n > out.len - at.*) return bad;
        }
        pos += size_len;
        st.tree = 0;
        st.seqs = false;
        st.rep = .{ 1, 4, 8 };
        const from = at.*;
        while (true) {
            if (src.len - pos < 3) return bad;
            const h = @as(u32, src[pos]) | @as(u32, src[pos + 1]) << 8 | @as(u32, src[pos + 2]) << 16;
            pos += 3;
            const n: usize = h >> 3;
            if (n > block_max) return bad;
            const body = src[pos..];
            switch (h >> 1 & 3) {
                0 => {
                    if (n > body.len or n > out.len - at.*) return bad;
                    @memcpy(out[at.*..][0..n], body[0..n]);
                    at.* += n;
                    pos += n;
                },
                1 => {
                    if (body.len < 1 or n > out.len - at.*) return bad;
                    @memset(out[at.*..][0..n], body[0]);
                    at.* += n;
                    pos += 1;
                },
                2 => {
                    if (n > body.len) return bad;
                    try st.block(body[0..n], out, from, at);
                    pos += n;
                },
                else => return bad,
            }
            if (h & 1 != 0) break;
        }
        if (d & 0x04 != 0) {
            if (src.len - pos < 4) return bad;
            const sum: u32 = @truncate(std.hash.XxHash64.hash(0, out[from..at.*]));
            if (sum != std.mem.readInt(u32, src[pos..][0..4], .little)) return bad;
            pos += 4;
        }
        in.* = src[pos..];
    }

    fn block(st: *State, src: []const u8, out: []u8, from: usize, at: *usize) Error!void {
        var pos: usize = 0;
        const lits = try st.literals(src, &pos);
        if (pos >= src.len) return bad;
        var n: usize = src[pos];
        pos += 1;
        if (n == 0) {
            if (pos != src.len) return bad;
            return finish(lits, out, at);
        }
        if (n >= 128) {
            const more: usize = if (n == 255) 2 else 1;
            if (src.len - pos < more) return bad;
            n = if (n == 255) @as(usize, std.mem.readInt(u16, src[pos..][0..2], .little)) + 0x7F00 else ((n - 128) << 8) + src[pos];
            pos += more;
        }
        if (pos >= src.len) return bad;
        const modes = src[pos];
        pos += 1;
        if (modes & 3 != 0) return bad;
        try st.table(&st.ll, literal_length, modes >> 6, src, &pos);
        try st.table(&st.of, offset_code, modes >> 4 & 3, src, &pos);
        try st.table(&st.ml, match_length, modes >> 2 & 3, src, &pos);
        st.seqs = true;
        return st.sequences(n, src[pos..], lits, out, from, at);
    }

    fn table(st: *const State, t: *Table, comptime num: Number, mode: u8, src: []const u8, pos: *usize) Error!void {
        switch (mode) {
            0 => build(t, num, num.default, num.default_log),
            1 => {
                if (pos.* >= src.len) return bad;
                const s = src[pos.*];
                if (s >= num.base.len) return bad;
                pos.* += 1;
                t.log = 0;
                t.e[0] = .{ .base = num.base[s], .extra = num.extra[s], .bits = 0, .next = 0 };
            },
            2 => {
                var norm: [64]i16 = undefined;
                const d = try distribution(src[pos.*..], norm[0..num.base.len], num.log);
                build(t, num, norm[0..d.n], d.log);
                pos.* += d.len;
                if (pos.* > src.len) return bad;
            },
            else => if (!st.seqs) return bad,
        }
    }

    /// The block's literals, in `lits` or in place, with `slop` bytes readable after them.
    fn literals(st: *State, src: []const u8, pos: *usize) Error![]const u8 {
        if (src.len == 0) return bad;
        const h = src[0];
        const form = h >> 2 & 3;
        if (h & 3 < 2) {
            const len: usize = if (form & 1 == 0) 1 else if (form == 1) 2 else 3;
            if (src.len < len) return bad;
            const n: usize = switch (len) {
                1 => h >> 3,
                2 => std.mem.readInt(u16, src[0..2], .little) >> 4,
                else => std.mem.readInt(u24, src[0..3], .little) >> 4,
            };
            if (n > block_max) return bad;
            if (h & 3 == 1) {
                if (src.len < len + 1) return bad;
                @memset(st.lits[0 .. n + slop], src[len]);
                pos.* = len + 1;
                return st.lits[0..n];
            }
            if (n > src.len - len) return bad;
            pos.* = len + n;
            if (src.len - pos.* >= slop) return src[len..][0..n];
            @memcpy(st.lits[0..n], src[len..][0..n]);
            return st.lits[0..n];
        }
        const len: usize = if (form < 2) 3 else form + 2;
        if (src.len < len) return bad;
        var w: u64 = 0;
        for (src[0..len], 0..) |b, i| w |= @as(u64, b) << @intCast(8 * i);
        const width: u6 = if (form < 2) 10 else if (form == 2) 14 else 18;
        const mask = (@as(u64, 1) << width) - 1;
        const n: usize = @intCast(w >> 4 & mask);
        const size: usize = @intCast(w >> (4 + width) & mask);
        if (n > block_max or size > src.len - len) return bad;
        var body = src[len..][0..size];
        pos.* = len + size;
        if (h & 3 == 2) body = body[try st.readTree(body)..] else if (st.tree == 0) return bad;
        const to = st.lits[0..n];
        if (form == 0) {
            var b = try Bits.init(body);
            try st.stream(&b, to);
            return to;
        }
        if (body.len < 6) return bad;
        const each = (n + 3) / 4;
        if (each * 3 > n) return bad;
        var bs: [4]Bits = undefined;
        var from: usize = 6;
        for (&bs, 0..) |*b, i| {
            const k: usize = if (i < 3) std.mem.readInt(u16, body[i * 2 ..][0..2], .little) else body.len - from;
            if (k > body.len - from) return bad;
            b.* = try .init(body[from..][0..k]);
            from += k;
        }
        const done = st.four(&bs, to, each);
        for (&bs, 0..) |*b, i| try st.stream(b, to[i * each + done .. if (i < 3) (i + 1) * each else n]);
        return to;
    }

    /// All four streams together, five symbols of each a step, as far as every one has
    /// eight whole bytes and `each` symbols ahead of it; the symbols decoded of each. A
    /// stream's word is kept shifted to its next bit, with a mark in its lowest bit that
    /// ends up as far from the bottom as bits were spent.
    fn four(st: *const State, bs: *[4]Bits, to: []u8, each: usize) usize {
        const shift: u6 = @intCast(64 - @as(u32, st.tree));
        const short = to.len - each * 3;
        for (bs) |*b| if (b.at < 8 or !b.refill()) return 0;
        var w: [4]u64 = undefined;
        var at: [4]usize = undefined;
        for (bs, &w, &at) |b, *x, *p| {
            p.* = b.at;
            x.* = (b.word | 1) << @truncate(b.used);
        }
        var i: usize = 0;
        const src = [4][*]const u8{ bs[0].src.ptr, bs[1].src.ptr, bs[2].src.ptr, bs[3].src.ptr };
        while (i + 5 <= short and @min(at[0], at[1], at[2], at[3]) >= 8) : (i += 5) {
            inline for (0..5) |j| inline for (0..4) |k| {
                const c = st.huff[@intCast(w[k] >> shift)];
                (to.ptr + k * each + i + j)[0] = c.sym;
                w[k] <<= @truncate(c.bits);
            };
            inline for (0..4) |k| {
                const used = @ctz(w[k]);
                at[k] -= used >> 3;
                w[k] = (std.mem.readInt(u64, (src[k] + at[k])[0..8], .little) | 1) << @truncate(used & 7);
            }
        }
        for (bs, w, at) |*b, x, p| b.* = .{ .src = b.src, .at = p, .word = load64(b.src, p), .used = @ctz(x) };
        return i;
    }

    fn stream(st: *const State, b: *Bits, to: []u8) Error!void {
        const shift: u6 = @intCast(64 - @as(u32, st.tree));
        var i: usize = 0;
        while (i < to.len) {
            if (!b.refill()) return bad;
            for (0..@min(5, to.len - i)) |_| {
                const c = st.huff[@intCast((b.word << @truncate(b.used)) >> shift)];
                to[i] = c.sym;
                b.used += c.bits;
                i += 1;
                if (b.used > 64) return bad;
            }
        }
        if (!b.refill() or !b.spent()) return bad;
    }

    /// The Huffman tree at the start of `src`, as the bytes it takes: each symbol's
    /// weight, the last one's left out as it makes the sum a power of two.
    fn readTree(st: *State, src: []const u8) Error!usize {
        if (src.len == 0) return bad;
        var w: [256]u8 = undefined;
        var n: usize = 0;
        const h: usize = src[0];
        var len: usize = undefined;
        if (h >= 128) {
            n = h - 127;
            len = 1 + (n + 1) / 2;
            if (src.len < len) return bad;
            for (w[0..n], 0..) |*x, i| x.* = if (i % 2 == 0) src[1 + i / 2] >> 4 else src[1 + i / 2] & 15;
        } else {
            len = 1 + h;
            if (src.len < len) return bad;
            n = try weights(src[1..len], &w);
        }
        var count: [huff_log + 2]u32 = @splat(0);
        var sum: u32 = 0;
        for (w[0..n]) |x| {
            if (x > huff_log) return bad;
            count[x] += 1;
            sum += (@as(u32, 1) << @intCast(x)) >> 1;
        }
        if (sum == 0) return bad;
        const log = std.math.log2_int(u32, sum) + 1;
        if (log > huff_log) return bad;
        const rest = (@as(u32, 1) << log) - sum;
        if (!std.math.isPowerOfTwo(rest)) return bad;
        w[n] = std.math.log2_int(u32, rest) + 1;
        count[w[n]] += 1;
        n += 1;
        if (count[1] < 2 or count[1] % 2 != 0) return bad;
        var start: [huff_log + 2]u32 = undefined;
        var next: u32 = 0;
        for (1..huff_log + 2) |k| {
            start[k] = next;
            next += count[k] << @intCast(k - 1);
        }
        for (w[0..n], 0..) |x, s| if (x > 0) {
            const k = @as(u32, 1) << @intCast(x - 1);
            @memset(st.huff[start[x]..][0..k], .{ .sym = @intCast(s), .bits = @intCast(log + 1 - x) });
            start[x] += k;
        };
        st.tree = log;
        return len;
    }

    /// A tree's weights, FSE-coded by two states taking turns until the stream runs out.
    fn weights(src: []const u8, w: *[256]u8) Error!usize {
        var norm: [huff_log + 2]i16 = undefined;
        const d = try distribution(src, &norm, 6);
        if (d.len > src.len) return bad;
        var sym: [64]u8 = undefined;
        var bits: [64]u8 = undefined;
        var next: [64]u16 = undefined;
        spread(norm[0..d.n], d.log, &sym, &bits, &next);
        var b = try Bits.init(src[d.len..]);
        var s: [2]usize = undefined;
        for (&s) |*x| x.* = @intCast(b.take(d.log));
        if (!b.refill()) return bad;
        var n: usize = 0;
        var k: usize = 0;
        while (true) : (k ^= 1) {
            if (n >= 254) return bad;
            w[n] = sym[s[k]];
            n += 1;
            s[k] = next[s[k]] + @as(usize, @intCast(b.take(bits[s[k]])));
            if (!b.refill()) {
                w[n] = sym[s[k ^ 1]];
                return n + 1;
            }
        }
    }

    /// Where a block's sequences stand: the stream and its three states, the literals
    /// left, and the output's length.
    const Run = struct {
        b: Bits,
        ls: usize,
        os: usize,
        ms: usize,
        rep: [3]usize,
        lits: []const u8,
        to: usize,

        /// How far back a match is, from what its sequence says: a distance plus 3, or
        /// which of the last three to use again, one further along when no literals come
        /// before it.
        inline fn offset(r: *Run, raw: usize, llen: usize) usize {
            if (raw > 3) {
                r.rep[2] = r.rep[1];
                r.rep[1] = r.rep[0];
                r.rep[0] = raw - 3;
                return raw - 3;
            }
            const k = raw - @intFromBool(llen != 0);
            const off = if (k < 3) r.rep[k] else r.rep[0] -% 1;
            if (k > 1) r.rep[2] = r.rep[1];
            if (k > 0) r.rep[1] = r.rep[0];
            r.rep[0] = off;
            return off;
        }
    };

    fn sequences(st: *State, n: usize, src: []const u8, lits: []const u8, out: []u8, from: usize, at: *usize) Error!void {
        var r = Run{ .b = try .init(src), .ls = undefined, .os = undefined, .ms = undefined, .rep = st.rep, .lits = lits, .to = at.* };
        r.ls = @intCast(r.b.take(st.ll.log));
        r.os = @intCast(r.b.take(st.of.log));
        r.ms = @intCast(r.b.take(st.ml.log));
        if (!r.b.refill()) return bad;
        var left = n;
        while (left > 0) {
            left = try st.fast(&r, left, out, from);
            left -= 1;
            try st.one(&r, left > 0, out, from);
        }
        if (!r.b.spent()) return bad;
        st.rep = r.rep;
        at.* = r.to;
        return finish(r.lits, out, at);
    }

    /// The bytes of the stream a sequence's refills may pass, at most.
    const seq_bytes = 24;
    /// Bits a refilled word has at least.
    const ready = 57;

    /// Sequences while there are whole words of their bits ahead and room for their
    /// copies to run over their ends; those of the `n` left to do. Never the last one,
    /// which has no next state. A sequence's bits are read off one word unless its codes
    /// say it takes more than a word is sure to have, which `one` does.
    fn fast(st: *const State, rp: *Run, n: usize, out: []u8, from: usize) Error!usize {
        if (n < 2 or rp.b.at < seq_bytes) return n;
        var r = rp.*;
        const room = out.len -| slop;
        const src = r.b.src.ptr;
        var at = r.b.at;
        var used = r.b.used;
        var left = n;
        while (left > 1 and at >= seq_bytes) : (left -= 1) {
            const l = st.ll.e[r.ls];
            const o = st.of.e[r.os];
            const m = st.ml.e[r.ms];
            const all = (@as(u64, @bitCast(l)) +% @as(u64, @bitCast(o)) +% @as(u64, @bitCast(m))) >> 48;
            const bits: u32 = @intCast((all & 0xff) + (all >> 8));
            if (bits > ready) break;
            var w = std.mem.readInt(u64, (src + at)[0..8], .little) << @truncate(used);
            const raw = @as(usize, o.base) + top(w, o.extra);
            w <<= @truncate(o.extra);
            const mlen = @as(usize, m.base) + top(w, m.extra);
            w <<= @truncate(m.extra);
            const llen = @as(usize, l.base) + top(w, l.extra);
            w <<= @truncate(l.extra);
            const start = r.to + llen;
            const end = start + mlen;
            if (end > room) break;
            const off = r.offset(raw, llen);
            if (llen > r.lits.len or off == 0 or off > start - from) return bad;
            r.ls = l.next + top(w, l.bits);
            w <<= @truncate(l.bits);
            r.ms = m.next + top(w, m.bits);
            w <<= @truncate(m.bits);
            r.os = o.next + top(w, o.bits);
            used += bits;
            at -= used >> 3;
            used &= 7;
            const to = out.ptr + r.to;
            copy16(to, r.lits.ptr);
            if (llen > 16) {
                var k: usize = 16;
                while (k < llen) : (k += 16) copy16(to + k, r.lits.ptr + k);
            }
            match(out.ptr + start, off, mlen);
            r.lits = r.lits[llen..];
            r.to = end;
        }
        r.b = .{ .src = r.b.src, .at = at, .word = load64(r.b.src, at), .used = used };
        rp.* = r;
        return left;
    }

    /// The top `n` bits of `w`, which may be none.
    inline fn top(w: u64, n: u8) usize {
        return @intCast((w >> 1) >> @truncate(63 - n));
    }

    /// One sequence, `more` coming after it, its copies exact.
    fn one(st: *const State, r: *Run, more: bool, out: []u8, from: usize) Error!void {
        const l = st.ll.e[r.ls];
        const o = st.of.e[r.os];
        const m = st.ml.e[r.ms];
        const raw: usize = @as(usize, o.base) + @as(usize, @intCast(r.b.take(o.extra)));
        if (o.extra > 24 and !r.b.refill()) return bad;
        const mlen: usize = @as(usize, m.base) + @as(usize, @intCast(r.b.take(m.extra)));
        const llen: usize = @as(usize, l.base) + @as(usize, @intCast(r.b.take(l.extra)));
        if (!r.b.refill()) return bad;
        const off = r.offset(raw, llen);
        if (llen > r.lits.len or llen > out.len - r.to) return bad;
        const start = r.to + llen;
        if (off == 0 or off > start - from or mlen > out.len - start) return bad;
        if (more) {
            r.ls = l.next + @as(usize, @intCast(r.b.take(l.bits)));
            r.ms = m.next + @as(usize, @intCast(r.b.take(m.bits)));
            r.os = o.next + @as(usize, @intCast(r.b.take(o.bits)));
            if (!r.b.refill()) return bad;
        }
        @memcpy(out[r.to..][0..llen], r.lits[0..llen]);
        for (0..mlen) |k| out[start + k] = out[start + k - off];
        r.lits = r.lits[llen..];
        r.to = start + mlen;
    }

    /// `len` bytes at `p` from `off` back, which may run into what it writes; up to 16
    /// bytes past the end are written too.
    inline fn match(p: [*]u8, off: usize, len: usize) void {
        var k: usize = 0;
        if (off >= 16) {
            while (true) {
                copy16(p + k, p + k - off);
                k += 16;
                if (k >= len) return;
            }
        }
        if (off >= 8) {
            while (true) {
                p[k..][0..8].* = (p + k - off)[0..8].*;
                k += 8;
                if (k >= len) return;
            }
        }
        const far = ([8]u8{ 0, 8, 8, 9, 8, 10, 12, 14 })[off];
        while (k < 8) : (k += 1) p[k] = (p + k - off)[0];
        while (k < len) : (k += 8) p[k..][0..8].* = (p + k - far)[0..8].*;
    }

    fn finish(lits: []const u8, out: []u8, at: *usize) Error!void {
        if (lits.len > out.len - at.*) return bad;
        @memcpy(out[at.*..][0..lits.len], lits);
        at.* += lits.len;
    }
};

/// What the reference library compressed into `testdata/zstd_*.zst`: words, rising
/// numbers or runs of a byte, from one generator.
pub fn sample(a: std.mem.Allocator, kind: enum { words, numbers, runs }, n: usize) ![]u8 {
    const words = [16][]const u8{ "the", "quick", "final", "deposits", "sleep", "carefully", "é", "", "among", "requests", "packages", "of", "furiously", "0123456789", "ironic", "\n" };
    var out = std.array_list.Managed(u8).init(a);
    var x: u64 = 42;
    var i: u64 = 0;
    while (out.items.len < n) : (i += 1) {
        x = x *% 6364136223846793005 +% 1442695040888963407;
        switch (kind) {
            .words => {
                try out.appendSlice(words[@intCast(x >> 60)]);
                try out.append(' ');
            },
            .numbers => try out.appendSlice(std.mem.asBytes(&(i * 7 + (x >> 59)))),
            .runs => try out.appendNTimes(@intCast(x >> 62), @as(usize, @intCast(x >> 40 & 63)) + 1),
        }
    }
    return out.items[0..n];
}

test "frames the reference library wrote decode to what it was given, whole or one after another" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const words = try sample(a, .words, 40_000);
    const numbers = try sample(a, .numbers, 300_000);
    const runs = try sample(a, .runs, 280_000);
    const frames = .{
        .{ words, @embedFile("../testdata/zstd_words3.zst") },
        .{ words, @embedFile("../testdata/zstd_words19.zst") },
        .{ numbers, @embedFile("../testdata/zstd_numbers1.zst") },
        .{ runs, @embedFile("../testdata/zstd_runs9.zst") },
    };
    var all = std.array_list.Managed(u8).init(a);
    var want = std.array_list.Managed(u8).init(a);
    inline for (frames) |f| {
        const out = try a.alloc(u8, f[0].len);
        try decompress(a, f[1], out);
        try std.testing.expect(std.mem.eql(u8, f[0], out));
        try std.testing.expectError(bad, decompress(a, f[1], out[0 .. out.len - 1]));
        try std.testing.expectError(bad, decompress(a, f[1][0 .. f[1].len - 1], out));
        try all.appendSlice(f[1]);
        try all.appendSlice(&.{ 0x53, 0x2A, 0x4D, 0x18, 2, 0, 0, 0, 9, 9 });
        try want.appendSlice(f[0]);
    }
    const out = try a.alloc(u8, want.items.len);
    try decompress(a, all.items, out);
    try std.testing.expect(std.mem.eql(u8, want.items, out));
}

test "a damaged frame is an error or other bytes, never a crash" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(8);
    const r = prng.random();
    const good: []const u8 = @embedFile("../testdata/zstd_words3.zst");
    const out = try a.alloc(u8, 40_000);
    for (0..400) |_| {
        const hurt = try std.testing.allocator.dupe(u8, good[0..if (r.uintLessThan(u8, 5) == 0) r.uintLessThan(usize, good.len) else good.len]);
        defer std.testing.allocator.free(hurt);
        for (0..r.uintLessThan(usize, 4)) |_| if (hurt.len > 0) {
            hurt[r.uintLessThan(usize, @min(hurt.len, if (r.boolean()) 300 else hurt.len))] = r.int(u8);
        };
        decompress(std.testing.allocator, hurt, out) catch {};
    }
}
