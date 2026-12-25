//! Parquet's page value encodings: the RLE/bit-packed hybrid, the three DELTA
//! forms and BYTE_STREAM_SPLIT, decoded; the DELTA forms encoded as the writer
//! chooses them, beside the bit-packing every encoder shares. PLAIN values are
//! read in place by chunk.zig's kernel.

const Error = @import("read.zig").Error;
const std = @import("std");
const civil = @import("../../base/civil.zig");
const testing = std.testing;
const varint = @import("../../base/varint.zig");
const Bounded = @import("../../base/cursor.zig").Reader(.little, Error.CorruptParquetPage);

const List = std.array_list.Managed(u8);

pub const BitReader = struct {
    buf: []const u8,
    bit_pos: usize = 0,

    /// LSB-first, the order Parquet's bit-packing uses, a whole u64 word at a time.
    /// Width is `u7` because INT64 delta miniblocks may use 64; a value spanning two
    /// words is assembled from both (one word once silently zeroed its top bits).
    pub fn read(self: *BitReader, width: u7) Error!u64 {
        if (width == 0) return 0;
        const end = self.bit_pos + width;
        if ((end + 7) >> 3 > self.buf.len) return Error.CorruptParquetPage;

        const byte = self.bit_pos >> 3;
        const shift: u6 = @intCast(self.bit_pos & 7);
        self.bit_pos = end;

        if (@as(usize, shift) + width <= 64) {
            var word: u64 = 0;
            if (byte + 8 <= self.buf.len) {
                word = std.mem.readInt(u64, self.buf[byte..][0..8], .little);
            } else {
                var k: usize = 0;
                while (byte + k < self.buf.len and k < 8) : (k += 1) {
                    word |= @as(u64, self.buf[byte + k]) << @intCast(8 * k);
                }
            }
            const v = word >> shift;
            return if (width == 64) v else v & ((@as(u64, 1) << @intCast(width)) - 1);
        }

        var word: u128 = 0;
        var k: usize = 0;
        while (byte + k < self.buf.len and k < 9) : (k += 1) {
            word |= @as(u128, self.buf[byte + k]) << @intCast(8 * k);
        }
        const v: u64 = @truncate(word >> shift);
        return if (width == 64) v else v & ((@as(u64, 1) << @intCast(width)) - 1);
    }
};

pub fn bitWidth(max: u32) u6 {
    if (max == 0) return 0;
    return @intCast(32 - @clz(max));
}

/// The most values a count read off the file reserves before any are decoded:
/// RLE runs and levels compress so well that no byte count bounds a legitimate
/// count, so past this the output grows only as values actually arrive.
pub const capacity_hint = 1 << 20;

/// The RLE/bit-packed hybrid read a run of values at a time: each run's varint header
/// has its low bit set for `(header >> 1) * 8` bit-packed values, clear for an RLE run
/// of `header >> 1` copies. Run counts are checked before they are multiplied, as they
/// can wrap.
pub const Hybrid = struct {
    r: Bounded,
    width: u6,
    /// Values left of the current run: copies of `v`, or those of `run` from `at` on.
    left: usize = 0,
    run: ?[]const u8 = null,
    at: usize = 0,
    v: u32 = 0,

    pub fn init(src: []const u8, width: u6) Hybrid {
        return .{ .r = .{ .p = src }, .width = width };
    }

    /// The values left of the current run, the next one's when it is spent.
    fn ahead(self: *Hybrid) Error!usize {
        if (self.width == 0) return std.math.maxInt(usize);
        while (self.left == 0) {
            const header = try readVarint(self.r.p, &self.r.i);
            if (header & 1 == 1) {
                const groups = std.math.cast(usize, header >> 1) orelse return Error.CorruptParquetPage;
                self.run = try self.r.bytes(std.math.mul(usize, groups, self.width) catch return Error.CorruptParquetPage);
                self.at = 0;
                self.left = groups * 8;
            } else {
                const run = std.math.cast(usize, header >> 1) orelse return Error.CorruptParquetPage;
                if (run == 0) return Error.CorruptParquetPage;
                self.v = 0;
                for (try self.r.bytes((@as(usize, self.width) + 7) / 8), 0..) |b, k| self.v |= @as(u32, b) << @intCast(8 * k);
                self.run = null;
                self.left = run;
            }
        }
        return self.left;
    }

    pub fn fill(self: *Hybrid, out: []u32) Error!void {
        if (self.width == 0) return @memset(out, 0);
        var i: usize = 0;
        while (i < out.len) {
            const k = @min(try self.ahead(), out.len - i);
            const dst = out[i..][0..k];
            if (self.run) |run| try unpackRun(run, self.width, self.at, dst) else @memset(dst, self.v);
            self.at += k;
            self.left -= k;
            i += k;
        }
    }

    pub fn skip(self: *Hybrid, n: usize) Error!void {
        if (self.width == 0) return;
        var i: usize = 0;
        while (i < n) {
            const k = @min(try self.ahead(), n - i);
            self.at += k;
            self.left -= k;
            i += k;
        }
    }

    /// Whether the next `n` values are RLE runs of `want` alone, which are then passed;
    /// else nothing is.
    pub fn same(self: *Hybrid, n: usize, want: u32) Error!bool {
        if (self.width == 0) return want == 0;
        const was = self.*;
        var i: usize = 0;
        while (i < n) {
            const k = @min(try self.ahead(), n - i);
            if (self.run != null or self.v != want) {
                self.* = was;
                return false;
            }
            self.left -= k;
            i += k;
        }
        return true;
    }
};

/// The values of the bit-packed run `run` from its `at`th on into `dst`: whole groups of
/// eight by a kernel of their width, the rest a word at a time.
fn unpackRun(run: []const u8, width: u6, at: usize, dst: []u32) Error!void {
    var i: usize = 0;
    var head = BitReader{ .buf = run, .bit_pos = at * width };
    while (i < dst.len and (at + i) % 8 != 0) : (i += 1) dst[i] = @truncate(try head.read(width));
    const rest = dst[i..];
    const from = run[(at + i) / 8 * width ..];
    const mask = (@as(u64, 1) << width) - 1;
    var k: usize = switch (width) {
        inline 1...32 => |w| unpackGroups(w, from, rest),
        else => 0,
    };
    while (width <= 32 and k < rest.len) : (k += 1) {
        const bit = k * width;
        const byte = bit >> 3;
        if (byte + 8 > from.len) break;
        rest[k] = @intCast((std.mem.readInt(u64, from[byte..][0..8], .little) >> @intCast(bit & 7)) & mask);
    }
    var br = BitReader{ .buf = from, .bit_pos = k * width };
    while (k < rest.len) : (k += 1) rest[k] = @intCast(try br.read(width));
}

/// `count` values of a hybrid section. `count` only pre-sizes the output up to
/// `capacity_hint`; each run then reserves what it yields, so a short page claiming
/// billions fails cheaply.
pub fn decodeRleHybrid(
    arena: std.mem.Allocator,
    src: []const u8,
    width: u6,
    count: usize,
) Error![]u32 {
    var out: std.ArrayList(u32) = try .initCapacity(arena, @min(count, capacity_hint));
    var h = Hybrid.init(src, width);
    while (out.items.len < count) {
        const k = @min(try h.ahead(), count - out.items.len);
        try h.fill(try out.addManyAsSlice(arena, k));
    }
    return out.toOwnedSlice(arena);
}

/// Whether an RLE/bit-packed hybrid section of `count` levels is RLE runs of `want`
/// alone: a column's every row present, known without decoding a level. A
/// bit-packed run answers false, as does a section short of `count`.
pub fn rleAllEqual(src: []const u8, width: u6, count: usize, want: u32) bool {
    if (width == 0) return want == 0;
    const vb = (@as(usize, width) + 7) / 8;
    var pos: usize = 0;
    var seen: usize = 0;
    while (seen < count) {
        const header = readVarint(src, &pos) catch return false;
        if (header & 1 == 1) return false;
        const run = std.math.cast(usize, header >> 1) orelse return false;
        if (run == 0 or pos + vb > src.len) return false;
        var v: u32 = 0;
        for (0..vb) |k| v |= @as(u32, src[pos + k]) << @intCast(8 * k);
        if (v != want) return false;
        pos += vb;
        seen +|= run;
    }
    return true;
}

/// The widest values `eight` unpacks: each must lie within four bytes of the one its
/// first bit is in.
const eight_max = 25;

/// Eight `w`-bit values packed from the first bit of `p` on, LSB first. `eightReach(w)`
/// bytes of `p` are read.
inline fn eight(comptime w: u6, p: [*]const u8) @Vector(8, u32) {
    const half = @as(usize, w) / 2;
    const place = comptime blk: {
        var at: [32]i32 = undefined;
        var by: [8]u5 = undefined;
        for (0..8) |k| {
            const bit = k * @as(usize, w);
            const byte: i32 = @intCast(bit / 8 - if (k < 4) 0 else half);
            for (0..4) |b| at[k * 4 + b] = if (k < 4) byte + b else ~(byte + @as(i32, b));
            by[k] = bit % 8;
        }
        break :blk .{ .at = at, .by = by };
    };
    const lo: @Vector(16, u8) = p[0..16].*;
    const hi: @Vector(16, u8) = (p + half)[0..16].*;
    const bytes: @Vector(32, u8) = @shuffle(u8, lo, hi, place.at);
    const words: @Vector(8, u32) = @bitCast(bytes);
    return (words >> place.by) & @as(@Vector(8, u32), @splat((1 << w) - 1));
}

fn eightReach(w: usize) usize {
    return w / 2 + 16;
}

/// The whole groups of eight `w`-bit values at the start of a bit-packed run, each
/// group's shifts fixed at compile time; returns how many values it wrote. Stops at
/// the first group whose last word would read past `run`, which the caller finishes.
fn unpackGroups(comptime w: u6, run: []const u8, out: []u32) usize {
    const mask: u64 = (@as(u64, 1) << w) - 1;
    const groups = out.len / 8;
    var g: usize = 0;
    if (w <= eight_max and comptime @import("builtin").cpu.arch.endian() == .little) {
        while (g < groups and g * w + eightReach(w) <= run.len) : (g += 1) out[g * 8 ..][0..8].* = eight(w, run.ptr + g * w);
    }
    while (g < groups) : (g += 1) {
        const base = g * @as(usize, w);
        if (base + w + 8 > run.len) break;
        const p = run[base..];
        inline for (0..8) |k| {
            const bit = k * @as(usize, w);
            out[g * 8 + k] = @intCast((std.mem.readInt(u64, p[bit / 8 ..][0..8], .little) >> @intCast(bit % 8)) & mask);
        }
    }
    return g * 8;
}

fn readVarint(src: []const u8, pos: *usize) Error!u64 {
    return varint.read(src, pos) catch Error.CorruptParquetPage;
}

/// INT96: Julian day (`civil.epoch.julian_unix` is 1970-01-01) plus nanoseconds of
/// day; null past i64 micros, which only a corrupt file's u32 Julian day reaches.
pub fn int96ToMicros(julian_day: u32, nanos_of_day: u64) ?i64 {
    const r = int96Wrapping(julian_day, nanos_of_day);
    return if (r.overflow == 0) r.us else null;
}

/// `int96ToMicros` with no branch: the wrapped micros and whether they wrapped,
/// for a page kernel that checks a whole run before it converts it.
pub fn int96Wrapping(julian_day: u32, nanos_of_day: u64) struct { us: i64, overflow: u1 } {
    const days: i64 = @as(i64, julian_day) - civil.epoch.julian_unix;
    const m = @mulWithOverflow(days, civil.us_per_day);
    const s = @addWithOverflow(m[0], @as(i64, @intCast(nanos_of_day / 1000)));
    return .{ .us = s[0], .overflow = m[1] | s[1] };
}

const DeltaHeader = struct { miniblocks: usize, per_mini: usize, total: usize, first: i64 };

/// A DELTA_BINARY_PACKED header held to the spec: a block a multiple of 128
/// values, each miniblock a multiple of 32, capped, so the sizes computed from
/// them (values times a width of up to 64 bits) cannot overflow.
fn deltaHeader(src: []const u8, pos: *usize) Error!DeltaHeader {
    const block_size = try readVarint(src, pos);
    const miniblocks = try readVarint(src, pos);
    const total = try readVarint(src, pos);
    const first = try readZigZagAt(src, pos);
    if (block_size == 0 or block_size % 128 != 0 or block_size > 1 << 20) return Error.CorruptParquetPage;
    if (miniblocks == 0 or block_size % miniblocks != 0 or (block_size / miniblocks) % 32 != 0) return Error.CorruptParquetPage;
    if (total > std.math.maxInt(usize)) return Error.CorruptParquetPage;
    return .{ .miniblocks = @intCast(miniblocks), .per_mini = @intCast(block_size / miniblocks), .total = @intCast(total), .first = first };
}

/// The output for `count` values of a stream whose header is `h` and whose blocks
/// fill the `rest` bytes after it. A count past the header's total is corrupt, as
/// is one more than the blocks could hold if every miniblock had width zero (each
/// block spends a min-delta byte and a width byte per miniblock); what passes is
/// reserved up to `capacity_hint` and grows per miniblock.
fn deltaOutput(arena: std.mem.Allocator, h: DeltaHeader, rest: usize, count: usize) Error!std.ArrayList(i64) {
    const reach = 1 +| (rest / (1 + h.miniblocks)) *| (h.miniblocks * h.per_mini);
    if (count > h.total or count > reach) return Error.CorruptParquetPage;
    return .initCapacity(arena, @min(count, capacity_hint));
}

/// DELTA_BINARY_PACKED: `<block size> <miniblocks> <count> <first>`, then per block
/// `<min delta> <widths> <miniblocks>`. Running sums desync on any miscount, so
/// every bound is checked; a width byte over 64 is corrupt (it was once a panic).
pub fn decodeDeltaBinaryPacked(
    arena: std.mem.Allocator,
    src: []const u8,
    count: usize,
) Error![]i64 {
    var end: usize = 0;
    return decodeDeltaBinaryPackedTracking(arena, src, count, &end);
}

fn readZigZagAt(src: []const u8, pos: *usize) Error!i64 {
    return varint.unzigzag(try readVarint(src, pos));
}

pub fn decodeDeltaLengthByteArray(
    arena: std.mem.Allocator,
    src: []const u8,
    count: usize,
) Error![][]const u8 {
    var pos: usize = 0;
    const lens = try decodeDeltaBinaryPackedTracking(arena, src, count, &pos);
    const out = try arena.alloc([]const u8, count);
    var off = pos;
    for (out, lens) |*o, l| {
        const n: usize = @intCast(@max(0, l));
        if (off + n > src.len) return Error.CorruptParquetPage;
        o.* = src[off..][0..n];
        off += n;
    }
    return out;
}

/// DELTA_BYTE_ARRAY: prefix lengths shared with the previous value, suffix
/// lengths, then the suffix bytes. A first pass sizes the output so every value
/// lands in one buffer, refused past `deltaBytesCap` of the page's length.
pub fn decodeDeltaByteArray(
    arena: std.mem.Allocator,
    src: []const u8,
    count: usize,
) Error![][]const u8 {
    var pos: usize = 0;
    const prefixes = try decodeDeltaBinaryPackedTracking(arena, src, count, &pos);
    var pos2: usize = 0;
    const suffixes = try decodeDeltaBinaryPackedTracking(arena, src[pos..], count, &pos2);
    const start = pos + pos2;

    const cap = deltaBytesCap(src.len);
    var total: usize = 0;
    var prev: usize = 0;
    var off = start;
    for (prefixes, suffixes) |p, sfx| {
        const plen: usize = @intCast(@max(0, p));
        const slen: usize = @intCast(@max(0, sfx));
        if (plen > prev or slen > src.len - off) return Error.CorruptParquetPage;
        prev = plen + slen;
        if (prev > cap - total) return Error.CorruptParquetPage;
        total += prev;
        off += slen;
    }

    const buf = try arena.alloc(u8, total);
    const out = try arena.alloc([]const u8, count);
    var w: usize = 0;
    var last: usize = 0;
    off = start;
    for (out, prefixes, suffixes) |*o, p, sfx| {
        const plen: usize = @intCast(@max(0, p));
        const slen: usize = @intCast(@max(0, sfx));
        @memcpy(buf[w..][0..plen], buf[last..][0..plen]);
        @memcpy(buf[w + plen ..][0..slen], src[off..][0..slen]);
        off += slen;
        o.* = buf[w..][0 .. plen + slen];
        last = w;
        w += plen + slen;
    }
    return out;
}

/// The most bytes a DELTA_BYTE_ARRAY page of `page_len` bytes may decode to:
/// shared prefixes legitimately repeat bytes, but a few KB claiming gigabytes is
/// a crafted page. Never past i32, the column offsets' range.
fn deltaBytesCap(page_len: usize) usize {
    return @min(std.math.maxInt(i32), @max(64 << 20, page_len *| 256));
}

/// A DELTA_BINARY_PACKED stream read a run of values at a time. It ends with the
/// miniblock that holds the last value: the last block's miniblocks past that one have
/// no bytes, whatever their width bytes say, which the spec lets a writer leave
/// arbitrary (parquet-mr leaves the block before's there).
pub const Delta = struct {
    r: Bounded,
    h: DeltaHeader,
    /// The last value read, the first until any is; the values left.
    value: i64,
    left: usize,
    fresh: bool = true,
    least: i64 = 0,
    /// The block's miniblock widths still to come, and the current miniblock: its width,
    /// where its next value starts, in bits, and how many it has left.
    widths: []const u8 = &.{},
    width: u7 = 0,
    bit: usize = 0,
    mini: usize = 0,

    pub fn init(src: []const u8) Error!Delta {
        var pos: usize = 0;
        const h = try deltaHeader(src, &pos);
        return .{ .r = .{ .p = src, .i = pos }, .h = h, .value = h.first, .left = h.total };
    }

    fn miniblock(self: *Delta) Error!void {
        if (self.widths.len == 0) {
            self.least = try readZigZagAt(self.r.p, &self.r.i);
            self.widths = try self.r.bytes(self.h.miniblocks);
        }
        const w = self.widths[0];
        self.widths = self.widths[1..];
        if (w > 64) return Error.CorruptParquetPage;
        self.width = @intCast(w);
        self.bit = self.r.i * 8;
        self.mini = self.h.per_mini;
        try self.r.skip((self.h.per_mini * @as(usize, w) + 7) / 8);
    }

    pub fn fill(self: *Delta, out: []i64) Error!void {
        if (out.len > self.left) return Error.CorruptParquetPage;
        self.left -= out.len;
        var i: usize = 0;
        if (self.fresh and out.len > 0) {
            out[0] = self.value;
            self.fresh = false;
            i = 1;
        }
        while (i < out.len) {
            if (self.mini == 0) try self.miniblock();
            const k = @min(self.mini, out.len - i);
            try self.sum(out[i..][0..k]);
            self.mini -= k;
            i += k;
        }
    }

    /// The next values of the miniblock, each the one before plus the block's least delta
    /// and its own distance from it.
    fn sum(self: *Delta, out: []i64) Error!void {
        const w: usize = self.width;
        var k: usize = 0;
        if (w == 0) {
            for (out, 1..) |*o, i| o.* = self.value +% self.least *% @as(i64, @intCast(i));
            if (out.len > 0) self.value = out[out.len - 1];
            return;
        }
        if (w <= eight_max and out.len >= 16 and comptime @import("builtin").cpu.arch.endian() == .little) {
            const lead = (8 - (self.h.per_mini - self.mini) % 8) % 8;
            try self.sumEach(out[0..lead]);
            k = lead + switch (self.width) {
                inline 1...eight_max => |cw| self.sumGroups(cw, out[lead..]),
                else => unreachable,
            };
        }
        return self.sumEach(out[k..]);
    }

    /// Whole groups of eight, from a byte's first bit on, while a group's words are all
    /// in the stream; how many values.
    fn sumGroups(self: *Delta, comptime w: u6, out: []i64) usize {
        const V = @Vector(4, i64);
        const least: V = @splat(self.least);
        var last: V = @splat(self.value);
        const from = self.bit / 8;
        var g: usize = 0;
        while (g < out.len / 8 and from + g * w + eightReach(w) <= self.r.p.len) : (g += 1) {
            const raw: [8]u32 = eight(w, self.r.p.ptr + from + g * w);
            inline for (0..2) |half| {
                var d = @as(V, @intCast(@as(@Vector(4, u32), raw[half * 4 ..][0..4].*))) +% least;
                d +%= @shuffle(i64, d, @as(V, @splat(0)), [4]i32{ -1, 0, 1, 2 });
                d +%= @shuffle(i64, d, @as(V, @splat(0)), [4]i32{ -1, -1, 0, 1 });
                d +%= last;
                out[g * 8 + half * 4 ..][0..4].* = d;
                last = @splat(d[3]);
            }
        }
        self.value = last[3];
        self.bit += g * 8 * w;
        return g * 8;
    }

    fn sumEach(self: *Delta, out: []i64) Error!void {
        const w: usize = self.width;
        var v = self.value;
        var k: usize = 0;
        if (w <= 56) {
            const mask = (@as(u64, 1) << @intCast(w)) - 1;
            const past = (self.bit + out.len * w) / 8;
            const n = if (past + 8 <= self.r.p.len) out.len else 0;
            for (out[0..n], 0..) |*o, i| {
                const bit = self.bit + i * w;
                const raw = std.mem.readInt(u64, self.r.p[bit / 8 ..][0..8], .little) >> @intCast(bit % 8) & mask;
                v +%= self.least +% @as(i64, @bitCast(raw));
                o.* = v;
            }
            k = n;
        }
        var br = BitReader{ .buf = self.r.p, .bit_pos = self.bit + k * w };
        for (out[k..]) |*o| {
            v +%= self.least +% @as(i64, @bitCast(try br.read(self.width)));
            o.* = v;
        }
        self.bit += out.len * w;
        self.value = v;
    }

    /// Where the stream ends in its bytes, found by its miniblocks' widths alone.
    pub fn end(self: *const Delta) Error!usize {
        var d = self.*;
        var left = self.left -| @intFromBool(self.fresh) -| self.mini;
        while (left > 0) : (left -|= d.h.per_mini) try d.miniblock();
        return d.r.i;
    }
};

/// `decodeDeltaBinaryPacked` that also reports where the stream ended, so a
/// caller can find the payload that follows it.
fn decodeDeltaBinaryPackedTracking(
    arena: std.mem.Allocator,
    src: []const u8,
    count: usize,
    end: *usize,
) Error![]i64 {
    var d = try Delta.init(src);
    var out = try deltaOutput(arena, d.h, d.r.left(), count);
    while (out.items.len < count)
        try d.fill(try out.addManyAsSlice(arena, @min(d.h.per_mini, count - out.items.len)));
    end.* = d.r.i;
    return out.toOwnedSlice(arena);
}

/// `vals` bit-packed LSB first at `width` bits each, zero-padded to `slots`
/// values: Parquet's bit-packing of levels, dictionary indices and delta
/// miniblocks. Every value fits `width`, which may be 64.
pub fn packLsb(comptime T: type, out: *List, vals: []const T, slots: usize, width: u7) !void {
    if (width == 0 or slots == 0) return;
    const dst = try out.addManyAsSlice((slots * width + 7) / 8);
    var acc: u128 = 0;
    var bits: u8 = 0;
    var at: usize = 0;
    for (0..slots) |k| {
        const v: u64 = if (k < vals.len) vals[k] else 0;
        acc |= @as(u128, v) << @intCast(bits);
        bits += width;
        if (bits >= 64) {
            std.mem.writeInt(u64, dst[at..][0..8], @truncate(acc), .little);
            at += 8;
            acc >>= 64;
            bits -= 64;
        }
    }
    for (dst[at..]) |*b| {
        b.* = @truncate(acc);
        acc >>= 8;
    }
}

/// The block DELTA_BINARY_PACKED is written in: 128 values in four miniblocks of
/// 32, the spec's own example and the layout Arrow and parquet-mr write.
pub const delta_block = 128;
pub const delta_miniblocks = 4;
const delta_per_mini = delta_block / delta_miniblocks;

/// `vals` as DELTA_BINARY_PACKED: the header, then per block of up to 128 deltas
/// their least delta and four miniblocks of each delta's distance above it,
/// bit-packed at the width the miniblock's largest needs. Deltas wrap in `T`, so an
/// INT32 stream never needs more than 32 bits a value, which Arrow's reader holds it
/// to; basalt's reader truncates an INT32 column's sums back to 32 bits. The last
/// block's miniblock that holds its last value is zero-padded to 32 values, and
/// those past it have width 0 and no bytes, as the spec has a writer leave them.
pub fn encodeDeltaBinaryPacked(comptime T: type, out: *List, vals: []align(1) const T) !void {
    const U = std.meta.Int(.unsigned, @bitSizeOf(T));
    try varint.write(out, delta_block);
    try varint.write(out, delta_miniblocks);
    try varint.write(out, vals.len);
    try varint.write(out, varint.zigzag(if (vals.len == 0) 0 else vals[0]));
    var dist: [delta_block]U = undefined;
    var at: usize = 1;
    while (at < vals.len) : (at += delta_block) {
        const n = @min(delta_block, vals.len - at);
        var least: T = std.math.maxInt(T);
        for (vals[at..][0..n], vals[at - 1 ..][0..n]) |v, prev| least = @min(least, v -% prev);
        var tops: [delta_miniblocks]U = @splat(0);
        for (vals[at..][0..n], vals[at - 1 ..][0..n], dist[0..n], 0..) |v, prev, *d, k| {
            d.* = @bitCast((v -% prev) -% least);
            tops[k / delta_per_mini] |= d.*;
        }
        try varint.write(out, varint.zigzag(least));
        var widths: [delta_miniblocks]u8 = undefined;
        for (&widths, tops) |*w, t| w.* = @bitSizeOf(U) - @as(u8, @clz(t));
        try out.appendSlice(&widths);
        var lo: usize = 0;
        for (widths) |w| {
            if (lo >= n) break;
            const hi = @min(n, lo + delta_per_mini);
            try packLsb(U, out, dist[lo..hi], delta_per_mini, @intCast(w));
            lo = hi;
        }
    }
}

/// The bytes `encodeDeltaBinaryPacked` writes for the `n` values `ctx.at(i)` gives,
/// counted without writing them, so a writer sizes the encoding before it chooses it.
pub fn deltaBinaryPackedLen(comptime T: type, n: usize, ctx: anytype) usize {
    const U = std.meta.Int(.unsigned, @bitSizeOf(T));
    const first: T = if (n == 0) 0 else ctx.at(0);
    var size = varint.len(delta_block) + varint.len(delta_miniblocks) + varint.len(n) + varint.len(varint.zigzag(first));
    var dist: [delta_block]T = undefined;
    var prev = first;
    var at: usize = 1;
    while (at < n) : (at += delta_block) {
        const m = @min(delta_block, n - at);
        var least: T = std.math.maxInt(T);
        for (dist[0..m], 0..) |*d, k| {
            const v = ctx.at(at + k);
            d.* = v -% prev;
            prev = v;
            least = @min(least, d.*);
        }
        var tops: [delta_miniblocks]U = @splat(0);
        for (dist[0..m], 0..) |d, k| tops[k / delta_per_mini] |= @bitCast(d -% least);
        size += varint.len(varint.zigzag(least)) + delta_miniblocks;
        var lo: usize = 0;
        for (tops) |t| {
            if (lo >= m) break;
            const w: usize = @bitSizeOf(U) - @as(usize, @clz(t));
            size += (delta_per_mini * w + 7) / 8;
            lo += delta_per_mini;
        }
    }
    return size;
}

/// `vals` as DELTA_LENGTH_BYTE_ARRAY: their lengths DELTA_BINARY_PACKED as INT32,
/// as readers decode them, then their bytes back to back. `a` holds the lengths
/// while they are encoded.
pub fn encodeDeltaLengthByteArray(a: std.mem.Allocator, out: *List, vals: []const []const u8) !void {
    const lens = try a.alloc(i32, vals.len);
    defer a.free(lens);
    var total: usize = 0;
    for (lens, vals) |*l, v| {
        l.* = @intCast(v.len);
        total += v.len;
    }
    try encodeDeltaBinaryPacked(i32, out, lens);
    try out.ensureUnusedCapacity(total);
    for (vals) |v| out.appendSliceAssumeCapacity(v);
}

/// `vals` as DELTA_BYTE_ARRAY: how many leading bytes each shares with the value
/// before it and how many follow, each DELTA_BINARY_PACKED as INT32, then the bytes
/// that follow back to back. `a` holds the lengths while they are encoded.
pub fn encodeDeltaByteArray(a: std.mem.Allocator, out: *List, vals: []const []const u8) !void {
    const lens = try a.alloc(i32, 2 * vals.len);
    defer a.free(lens);
    const shared = lens[0..vals.len];
    const rest = lens[vals.len..];
    var prev: []const u8 = "";
    var total: usize = 0;
    for (vals, shared, rest) |v, *s, *r| {
        const p = std.mem.indexOfDiff(u8, prev, v) orelse v.len;
        s.* = @intCast(p);
        r.* = @intCast(v.len - p);
        total += v.len - p;
        prev = v;
    }
    try encodeDeltaBinaryPacked(i32, out, shared);
    try encodeDeltaBinaryPacked(i32, out, rest);
    try out.ensureUnusedCapacity(total);
    for (vals, shared) |v, s| out.appendSliceAssumeCapacity(v[@intCast(s)..]);
}

/// BYTE_STREAM_SPLIT: every value's first byte, then every second byte, and so
/// on; regrouping restores the little-endian values.
pub fn decodeByteStreamSplit(
    arena: std.mem.Allocator,
    src: []const u8,
    width: usize,
    count: usize,
) Error![]u8 {
    if (count == 0) return &.{};
    if (src.len < width * count) return Error.CorruptParquetPage;
    const out = try arena.alloc(u8, width * count);
    for (0..width) |j| {
        for (0..count) |i| out[i * width + j] = src[j * count + i];
    }
    return out;
}

test "bitWidth covers the level widths Parquet asks for" {
    try testing.expectEqual(@as(u6, 0), bitWidth(0));
    try testing.expectEqual(@as(u6, 1), bitWidth(1));
    try testing.expectEqual(@as(u6, 2), bitWidth(2));
    try testing.expectEqual(@as(u6, 2), bitWidth(3));
    try testing.expectEqual(@as(u6, 3), bitWidth(4));
    try testing.expectEqual(@as(u6, 8), bitWidth(255));
}

test "RLE run repeats one value" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const got = try decodeRleHybrid(ar.allocator(), &[_]u8{ 0x08, 0x01 }, 1, 4);
    try testing.expectEqualSlices(u32, &.{ 1, 1, 1, 1 }, got);
}

test "bit-packed run unpacks LSB-first in groups of eight" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const got = try decodeRleHybrid(ar.allocator(), &[_]u8{ 0x03, 0b10110010 }, 1, 8);
    try testing.expectEqualSlices(u32, &.{ 0, 1, 0, 0, 1, 1, 0, 1 }, got);
}

test "a width of zero yields all zeroes without consuming input" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const got = try decodeRleHybrid(ar.allocator(), &.{}, 0, 3);
    try testing.expectEqualSlices(u32, &.{ 0, 0, 0 }, got);
}

test "a truncated hybrid stream errors rather than reading past the page" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    try testing.expectError(Error.CorruptParquetPage, decodeRleHybrid(ar.allocator(), &[_]u8{0x03}, 1, 8));
    try testing.expectError(Error.CorruptParquetPage, decodeRleHybrid(ar.allocator(), &[_]u8{ 0x00, 0x01 }, 1, 4));
}

test "int96 converts Julian day plus nanoseconds to epoch micros, and refuses a day past i64 micros (D2)" {
    try testing.expectEqual(@as(i64, 2_440_588), civil.epoch.julian_unix);
    try testing.expectEqual(@as(?i64, 0), int96ToMicros(2_440_588, 0));
    try testing.expectEqual(@as(?i64, 1_000_000), int96ToMicros(2_440_588, 1_000_000_000));
    try testing.expectEqual(@as(?i64, 86_400_000_000), int96ToMicros(2_440_589, 0));
    try testing.expectEqual(@as(?i64, -86_400_000_000), int96ToMicros(2_440_587, 0));
    try testing.expectEqual(@as(?i64, -210_866_803_200_000_000), int96ToMicros(0, 0));
    try testing.expectEqual(@as(?i64, null), int96ToMicros(std.math.maxInt(u32), 0));
    const last_day: u32 = @intCast(@divFloor(std.math.maxInt(i64), civil.us_per_day) + civil.epoch.julian_unix);
    try testing.expect(int96ToMicros(last_day, 0) != null);
    try testing.expectEqual(@as(?i64, null), int96ToMicros(last_day + 1, 0));
    try testing.expectEqual(@as(?i64, null), int96ToMicros(last_day, std.math.maxInt(u64)));
}

test "a bit-packed run length from the wire cannot overflow the byte count" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const huge = [_]u8{ 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01 };
    try testing.expectError(Error.CorruptParquetPage, decodeRleHybrid(ar.allocator(), &huge, 32, 8));
}

test "delta binary packed recovers a running sum, including negatives" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const src = [_]u8{ 0x80, 0x01, 0x04, 0x01, 0x0e };
    const got = try decodeDeltaBinaryPacked(a, &src, 1);
    try testing.expectEqualSlices(i64, &.{7}, got);

    const block = [_]u8{ 0x80, 0x01, 0x04, 0x05, 0x05, 0x0f, 0x04, 0x00, 0x00, 0x00, 0x96, 0x0c } ++ [_]u8{0} ** 14;
    try testing.expectEqualSlices(i64, &.{ -3, -5, -4, 0, -8 }, try decodeDeltaBinaryPacked(a, &block, 5));

    try testing.expectError(Error.CorruptParquetPage, decodeDeltaBinaryPacked(a, &[_]u8{ 0x80, 0x01, 0x00, 0x01, 0x00 }, 1));
}

test "byte stream split regroups transposed value bytes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const src = [_]u8{ 0x00, 0x04, 0x01, 0x05, 0x02, 0x06, 0x03, 0x07 };
    const got = try decodeByteStreamSplit(ar.allocator(), &src, 4, 2);
    try testing.expectEqualSlices(u8, &.{ 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07 }, got);
    try testing.expectError(Error.CorruptParquetPage, decodeByteStreamSplit(ar.allocator(), &src, 4, 3));
}

test "BitReader: wide values at non-zero bit offsets keep their top bits" {
    const v61: u64 = 0x1ABC_DEF0_1234_5678 & ((1 << 61) - 1);
    const v64: u64 = 0xFEDC_BA98_7654_3210;
    var all: [16]u8 = undefined;
    std.mem.writeInt(u128, &all, 0b111 | (@as(u128, v61) << 3) | (@as(u128, v64) << 64), .little);
    var br = BitReader{ .buf = &all };
    try std.testing.expectEqual(@as(u64, 0b111), try br.read(3));
    try std.testing.expectEqual(v61, try br.read(61));
    try std.testing.expectEqual(v64, try br.read(64));

    var nine: [9]u8 = undefined;
    std.mem.writeInt(u72, &nine, 0b101 | (@as(u72, v64) << 3), .little);
    var odd = BitReader{ .buf = &nine };
    try std.testing.expectEqual(@as(u64, 0b101), try odd.read(3));
    try std.testing.expectEqual(v64, try odd.read(64));

    var short = BitReader{ .buf = all[0..8] };
    _ = try short.read(3);
    try std.testing.expectError(Error.CorruptParquetPage, short.read(64));
}

test "decodeDeltaBinaryPacked: a 64-bit miniblock delta wraps instead of trapping" {
    var page: [5 + 1 + 1 + 128 * 8]u8 = @splat(0);
    page[0..5].* = .{ 0x80, 0x01, 0x01, 0x02, 0x00 };
    page[6] = 64;
    @memset(page[7..15], 0xFF);
    const got = try decodeDeltaBinaryPacked(std.testing.allocator, &page, 2);
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualSlices(i64, &.{ 0, -1 }, got);
}

test "decodeDeltaBinaryPacked: a miniblock width above 64 is a corrupt page" {
    var mem: [4096]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&mem);
    const page = [_]u8{ 0x80, 0x01, 0x01, 0x02, 0x00, 0x00, 0xFF };
    try std.testing.expectError(
        Error.CorruptParquetPage,
        decodeDeltaBinaryPacked(fba.allocator(), &page, 2),
    );
}

test "decodeDeltaBinaryPacked: a header off the spec, or one whose sizes would overflow, is a corrupt page" {
    var mem: [4096]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&mem);
    const huge = [_]u8{0xFF} ** 9 ++ [_]u8{0x01};
    const pages = [_][]const u8{
        &(huge ++ huge ++ [_]u8{ 0x02, 0x00, 0x00 }),
        &[_]u8{ 0x64, 0x01, 0x02, 0x00 },
        &[_]u8{ 0x80, 0x01, 0x08, 0x02, 0x00 },
        &([_]u8{ 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x10 } ++ [_]u8{ 0x01, 0x02, 0x00 }),
    };
    for (pages) |page| {
        fba.reset();
        try std.testing.expectError(Error.CorruptParquetPage, decodeDeltaBinaryPacked(fba.allocator(), page, 2));
    }
}

test "decodeDeltaByteArray: values share one buffer, and a page claiming far more bytes than it holds is corrupt" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const vals = try decodeDeltaByteArray(a, try repeatedValuePage(a, 100), 100);
    try testing.expectEqual(@as(usize, 100), vals.len);
    for (vals, 0..) |v, i| {
        try testing.expectEqual(@as(usize, 4096), v.len);
        try testing.expectEqual('x', v[4095]);
        try testing.expectEqual(vals[0].ptr + i * 4096, v.ptr);
    }

    try testing.expectError(Error.CorruptParquetPage, decodeDeltaByteArray(a, try repeatedValuePage(a, 20_000), 20_000));
}

test "delta byte arrays end their lengths at the miniblock holding the last one, whatever the unused miniblocks' widths say, as parquet-mr leaves them" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lengths = [_]u8{ 0x80, 0x01, 0x04, 0x03, 0x04, 0x01, 2, 5, 5, 5, 0x0C } ++ [_]u8{0} ** 7;
    const dlba = try decodeDeltaLengthByteArray(a, &(lengths ++ "abcdef".*), 3);
    try testing.expectEqualStrings("ab", dlba[0]);
    try testing.expectEqualStrings("c", dlba[1]);
    try testing.expectEqualStrings("def", dlba[2]);

    const shared = [_]u8{ 0x80, 0x01, 0x04, 0x03, 0x00, 0x03, 3, 7, 7, 7, 0x04 } ++ [_]u8{0} ** 11;
    const rest = [_]u8{ 0x80, 0x01, 0x04, 0x03, 0x06, 0x03, 2, 9, 9, 9, 0x08 } ++ [_]u8{0} ** 7;
    const dba = try decodeDeltaByteArray(a, &(shared ++ rest ++ "abcdx".*), 3);
    try testing.expectEqualStrings("abc", dba[0]);
    try testing.expectEqualStrings("abd", dba[1]);
    try testing.expectEqualStrings("x", dba[2]);
}

/// A DELTA_BYTE_ARRAY page of `n` copies of one 4096-byte value: the first
/// spelled out, every later one its whole prefix shared and no suffix.
fn repeatedValuePage(a: std.mem.Allocator, n: usize) ![]const u8 {
    const prefixes = try a.alloc(i64, n - 1);
    @memset(prefixes, 0);
    prefixes[0] = 4096;
    const suffixes = try a.alloc(i64, n - 1);
    @memset(suffixes, 0);
    suffixes[0] = -4096;
    return std.mem.concat(a, u8, &.{ try deltaStream(a, 0, prefixes), try deltaStream(a, 4096, suffixes), &([_]u8{'x'} ** 4096) });
}

/// A DELTA_BINARY_PACKED stream of `first` then the values `deltas` step to, for
/// tests too long to spell out by hand.
fn deltaStream(a: std.mem.Allocator, first: i64, deltas: []const i64) ![]const u8 {
    const vals = try a.alloc(i64, deltas.len + 1);
    vals[0] = first;
    for (deltas, vals[1..], vals[0..deltas.len]) |d, *v, prev| v.* = prev +% d;
    var out = List.init(a);
    try encodeDeltaBinaryPacked(i64, &out, vals);
    return out.items;
}

test "decodeRleHybrid: a short stream claiming more values than memory holds is corrupt, not an allocation" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try testing.expectError(Error.CorruptParquetPage, decodeRleHybrid(a, &[_]u8{ 0x02, 0x01 }, 1, 1 << 47));
    try testing.expectError(Error.CorruptParquetPage, decodeRleHybrid(a, &[_]u8{0x03}, 1, 1 << 47));
}

test "decodeRleHybrid: runs past the capacity hint still decode whole" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const n = capacity_hint * 2 + 8;
    var src = std.array_list.Managed(u8).init(a);
    try varint.write(&src, (capacity_hint * 2) << 1);
    try src.append(0x01);
    try src.appendSlice(&.{ 0x03, 0b10110010 });
    const got = try decodeRleHybrid(a, src.items, 1, n);
    try testing.expectEqual(n, got.len);
    try testing.expect(std.mem.allEqual(u32, got[0 .. n - 8], 1));
    try testing.expectEqualSlices(u32, &.{ 0, 1, 0, 0, 1, 1, 0, 1 }, got[n - 8 ..]);
}

test "decodeDeltaBinaryPacked: a count past the header's total, or past what the blocks can hold, is corrupt before any allocation" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const one = [_]u8{ 0x80, 0x01, 0x04, 0x01, 0x0e };
    try testing.expectError(Error.CorruptParquetPage, decodeDeltaBinaryPacked(a, &one, 2));
    try testing.expectError(Error.CorruptParquetPage, decodeDeltaBinaryPacked(a, &one, 1 << 47));

    var claims = std.array_list.Managed(u8).init(a);
    try claims.appendSlice(&.{ 0x80, 0x01, 0x04 });
    try varint.write(&claims, 1 << 47);
    try claims.appendSlice(&.{ 0x00, 0x00, 0x00, 0x00, 0x00, 0x00 });
    try testing.expectError(Error.CorruptParquetPage, decodeDeltaBinaryPacked(a, claims.items, 1 << 47));

    const deltas = try a.alloc(i64, capacity_hint * 2);
    for (deltas, 0..) |*d, i| d.* = @intCast(i % 3);
    const long = try decodeDeltaBinaryPacked(a, try deltaStream(a, 5, deltas), deltas.len + 1);
    try testing.expectEqual(deltas.len + 1, long.len);
    var sum: i64 = 5;
    for (deltas, long[1..]) |d, v| {
        sum += d;
        try testing.expectEqual(sum, v);
    }
}

test "rleAllEqual: RLE runs of the wanted level answer true; another value, a bit-packed run or a short section, false" {
    try std.testing.expect(rleAllEqual(&.{ 10, 1 }, 1, 5, 1));
    try std.testing.expect(rleAllEqual(&.{ 6, 1, 4, 1 }, 1, 5, 1));
    try std.testing.expect(!rleAllEqual(&.{ 10, 0 }, 1, 5, 1));
    try std.testing.expect(!rleAllEqual(&.{ 3, 0xff }, 1, 8, 1));
    try std.testing.expect(!rleAllEqual(&.{ 6, 1 }, 1, 5, 1));
    try std.testing.expect(!rleAllEqual(&.{}, 1, 5, 1));
}

/// `vals` DELTA_BINARY_PACKED in `T` and read back by the decoder, an INT32
/// stream's sums truncated to 32 bits as the page reader truncates them.
fn expectDeltaRoundTrip(comptime T: type, a: std.mem.Allocator, vals: []const T) ![]const u8 {
    var out = List.init(a);
    try encodeDeltaBinaryPacked(T, &out, vals);
    const back = try decodeDeltaBinaryPacked(a, out.items, vals.len);
    try testing.expectEqual(vals.len, back.len);
    for (vals, back) |want, got| try testing.expectEqual(want, @as(T, @truncate(got)));
    var end: usize = 0;
    _ = try decodeDeltaBinaryPackedTracking(a, out.items, vals.len, &end);
    try testing.expectEqual(out.items.len, end);
    return out.items;
}

/// The width byte of miniblock `mb` of a DELTA_BINARY_PACKED stream's first block.
fn deltaWidth(stream: []const u8, mb: usize) !u8 {
    var pos: usize = 0;
    _ = try deltaHeader(stream, &pos);
    _ = try readZigZagAt(stream, &pos);
    return stream[pos + mb];
}

test "DELTA_BINARY_PACKED encodes what the decoder reads back: no value, one, a block and a part, runs of one value, and deltas across the whole i64 and i32 ranges" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try testing.expectEqualSlices(u8, &.{ 0x80, 0x01, 0x04, 0x00, 0x00 }, try expectDeltaRoundTrip(i64, a, &.{}));
    try testing.expectEqualSlices(u8, &.{ 0x80, 0x01, 0x04, 0x01, 0x0e }, try expectDeltaRoundTrip(i64, a, &.{7}));
    const spelled = [_]u8{ 0x80, 0x01, 0x04, 0x05, 0x05, 0x0f, 0x04, 0x00, 0x00, 0x00, 0x96, 0x0c } ++ [_]u8{0} ** 14;
    try testing.expectEqualSlices(u8, &spelled, try expectDeltaRoundTrip(i64, a, &.{ -3, -5, -4, 0, -8 }));
    _ = try expectDeltaRoundTrip(i64, a, &.{std.math.minInt(i64)});
    _ = try expectDeltaRoundTrip(i32, a, &.{std.math.maxInt(i32)});

    var seq: [1000]i64 = undefined;
    for (&seq, 0..) |*v, i| v.* = 1_000_000 + @as(i64, @intCast(i));
    const flat = try expectDeltaRoundTrip(i64, a, &seq);
    try testing.expect(flat.len < 100);
    for (0..4) |mb| try testing.expectEqual(@as(u8, 0), try deltaWidth(flat, mb));

    var swing: [300]i64 = undefined;
    swing[0] = 0;
    for (swing[1..], swing[0..299], 1..) |*v, prev, i| v.* = prev +% if (i % 2 == 1) @as(i64, std.math.minInt(i64)) else std.math.maxInt(i64);
    const wide = try expectDeltaRoundTrip(i64, a, &swing);
    try testing.expectEqual(@as(u8, 64), try deltaWidth(wide, 0));

    var swing32: [300]i32 = undefined;
    swing32[0] = 0;
    for (swing32[1..], swing32[0..299], 1..) |*v, prev, i| v.* = prev +% if (i % 2 == 1) @as(i32, std.math.minInt(i32)) else std.math.maxInt(i32);
    const wide32 = try expectDeltaRoundTrip(i32, a, &swing32);
    try testing.expectEqual(@as(u8, 32), try deltaWidth(wide32, 0));

    var x: u64 = 0x9E37_79B9_7F4A_7C15;
    for ([_]usize{ 2, 33, 127, 128, 129, 130, 257, 1000, 4099 }) |n| {
        const r64 = try a.alloc(i64, n);
        const r32 = try a.alloc(i32, n);
        const small = try a.alloc(i64, n);
        for (r64, r32, small) |*v, *w, *s| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            v.* = @bitCast(x);
            w.* = @truncate(v.*);
            s.* = @as(i64, @intCast(x % 1000)) - 500;
        }
        _ = try expectDeltaRoundTrip(i64, a, r64);
        _ = try expectDeltaRoundTrip(i32, a, r32);
        const narrow = try expectDeltaRoundTrip(i64, a, small);
        if (n >= 1000) try testing.expect(narrow.len < n * 2);
    }
}

test "packLsb packs values LSB first across bytes and words at any width up to 64, padding with zeros" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var out = List.init(a);
    try packLsb(u32, &out, &.{ 1, 2, 3 }, 8, 3);
    try testing.expectEqualSlices(u8, &.{ 0b11_010_001, 0, 0 }, out.items);

    out.clearRetainingCapacity();
    const big = [_]u64{ std.math.maxInt(u64), 0x0123_4567_89AB_CDEF, 1 };
    try packLsb(u64, &out, &big, 4, 64);
    try testing.expectEqual(@as(usize, 32), out.items.len);
    for (big, 0..) |v, i| try testing.expectEqual(v, std.mem.readInt(u64, out.items[i * 8 ..][0..8], .little));
    try testing.expect(std.mem.allEqual(u8, out.items[24..], 0));

    out.clearRetainingCapacity();
    try packLsb(u64, &out, &.{ 0x1F_FFFF_FFFF, 0 }, 3, 37);
    var br = BitReader{ .buf = out.items };
    try testing.expectEqual(@as(u64, 0x1F_FFFF_FFFF), try br.read(37));
    try testing.expectEqual(@as(u64, 0), try br.read(37));
    try testing.expectEqual(@as(usize, 14), out.items.len);

    out.clearRetainingCapacity();
    try packLsb(u8, &out, &.{ 0, 0 }, 8, 0);
    try testing.expectEqual(@as(usize, 0), out.items.len);
}

test "DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY encode what the decoders read back: no value, empty and long values, non-ASCII text, values that prefix the next" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const long = try a.alloc(u8, 200_000);
    for (long, 0..) |*c, i| c.* = @intCast(i % 251);
    var keys: [700][]const u8 = undefined;
    for (&keys, 0..) |*k, i| k.* = try std.fmt.allocPrint(a, "https://example.com/catalog/item-{d:0>8}", .{i * 7});
    const cases = [_][]const []const u8{
        &.{},
        &.{""},
        &.{ "", "", "" },
        &.{"a"},
        &.{ "ab", "abc", "ab", "", "abd", "abd" },
        &.{ "ação", "açúcar", "日本語", "日本", "", "naïve café" },
        &.{ long, "x", long[0..1000], long },
        &keys,
    };
    for (cases) |vals| {
        var dlba = List.init(a);
        try encodeDeltaLengthByteArray(a, &dlba, vals);
        var dba = List.init(a);
        try encodeDeltaByteArray(a, &dba, vals);
        for ([_][]const []const u8{ try decodeDeltaLengthByteArray(a, dlba.items, vals.len), try decodeDeltaByteArray(a, dba.items, vals.len) }) |back| {
            try testing.expectEqual(vals.len, back.len);
            for (vals, back) |want, got| try testing.expectEqualSlices(u8, want, got);
        }
    }

    var dlba = List.init(a);
    try encodeDeltaLengthByteArray(a, &dlba, &keys);
    var dba = List.init(a);
    try encodeDeltaByteArray(a, &dba, &keys);
    try testing.expect(dba.items.len * 4 < dlba.items.len);
}

test "deltaBinaryPackedLen counts the bytes encodeDeltaBinaryPacked writes, at every block and miniblock edge" {
    var prng = std.Random.DefaultPrng.init(0xde17a);
    const r = prng.random();
    inline for (.{ i32, i64 }) |T| {
        const Slice = struct {
            vals: []const T,
            pub fn at(self: @This(), i: usize) T {
                return self.vals[i];
            }
        };
        for ([_]usize{ 0, 1, 2, 31, 32, 33, 127, 128, 129, 130, 255, 256, 1000, 4097 }) |n| for (0..8) |round| {
            const vals = try testing.allocator.alloc(T, n);
            defer testing.allocator.free(vals);
            for (vals, 0..) |*v, i| v.* = switch (round) {
                0 => @intCast(i),
                1 => r.int(T),
                2 => if (i % 2 == 0) std.math.minInt(T) else std.math.maxInt(T),
                3 => 7,
                4 => @intCast(i * 1000 + r.uintLessThan(u16, 50)),
                else => r.intRangeAtMost(T, -1000, 1000),
            };
            var out = List.init(testing.allocator);
            defer out.deinit();
            try encodeDeltaBinaryPacked(T, &out, vals);
            try testing.expectEqual(out.items.len, deltaBinaryPackedLen(T, n, Slice{ .vals = vals }));
        };
    }
}

test "every width unpacks and sums the same read whole, in odd pieces, or a value at a time" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(4);
    const r = prng.random();
    for (0..65) |w| {
        const top: u64 = if (w == 0) 0 else @as(u64, std.math.maxInt(u64)) >> @intCast(64 - w);
        var vals: [777]i64 = undefined;
        var v: i64 = r.int(i32);
        for (&vals) |*o| {
            o.* = v;
            v +%= -3 +% @as(i64, @bitCast(r.int(u64) & top));
        }
        var packed_ = List.init(a);
        try encodeDeltaBinaryPacked(i64, &packed_, &vals);
        for ([_]usize{ 777, 1, 7, 33, 256 }) |step| {
            var d = try Delta.init(packed_.items);
            try testing.expectEqual(packed_.items.len, try d.end());
            var got: [777]i64 = undefined;
            var at: usize = 0;
            while (at < got.len) : (at += step) try d.fill(got[at..@min(got.len, at + step)]);
            try testing.expectEqualSlices(i64, &vals, &got);
        }
        if (w == 0 or w > 32) continue;
        var codes: [800]u32 = undefined;
        for (&codes) |*c| c.* = @truncate(r.int(u64) & top);
        var run = List.init(a);
        try varint.write(&run, codes.len / 8 << 1 | 1);
        try packLsb(u32, &run, &codes, codes.len, @intCast(w));
        for ([_]usize{ 800, 1, 9, 64 }) |step| {
            var h = Hybrid.init(run.items, @intCast(w));
            var got: [800]u32 = undefined;
            var at: usize = 0;
            while (at < got.len) : (at += step) try h.fill(got[at..@min(got.len, at + step)]);
            try testing.expectEqualSlices(u32, &codes, &got);
        }
    }
}
