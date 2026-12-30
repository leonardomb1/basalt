//! A DEFLATE decoder (RFC 1951) in a raw, gzip (RFC 1952) or zlib (RFC 1950)
//! container, read as a `std.Io.Reader`, for `.gz` files, gzip Parquet pages and zip
//! members. `std.compress.flate.Decompress` pulls its input a few bits at a time
//! through the input reader and checks the CRC a byte at a time.
//!
//! This decodes as libdeflate does: a 64-bit bit buffer refilled with one unaligned
//! 8-byte load, the bytes it takes past the bits it needs being the input's own
//! next bytes, so a later refill ORs in the same values; a literal/length table of
//! 11 bits and a distance table of 8, a longer code reaching a subtable, an entry's
//! count holding a length's or distance's extra bits too, so one shift takes both; up
//! to three literals to a refill, and the next symbol looked up before a match is
//! copied; a match copied in wide steps that the output's slack covers.
//! The output is the reader's own buffer, its last 32 KiB kept across a rebase as
//! the window a match reaches into, and the checksum runs over each decoded run at
//! once (`base/crc32.zig`).
//!
//! The bits past `bitsleft` are the input's next bytes only while the input advances
//! by refills; a stored block copied straight from the input clears them first.
//!
//! Whatever the bit buffer holds past the stream's end goes back to the input: the
//! input is advanced only past the bytes the bits have consumed, so the bytes of a
//! next gzip member are still there for the next decoder.
//!
//! Malformed input is an error, never a wrong read (std's decoder reads a gzip or
//! zlib trailer without comparing it, so a damaged `.gz` read back wrong bytes): a
//! header or checksum that does
//! not match, an oversubscribed code, an incomplete one (but a single code of one
//! bit, as zlib allows), a length or distance symbol past the table, a distance past
//! the output so far, and an input that ends inside the stream.

const std = @import("std");
const Crc32 = @import("crc32.zig").Crc32;
const Reader = std.Io.Reader;
const Writer = std.Io.Writer;

pub const Container = enum { raw, gzip, zlib };

pub const history_len = 32 << 10;

/// The output buffer a decoder is given: the window plus room to decode ahead, the
/// more of it the fewer rebases.
pub const buffer_len = history_len + (256 << 10);

const max_match = 258;
const out_slack = max_match + 64;

/// The most bytes DEFLATE decodes from one input byte: a 258-byte match in two
/// bits, the bound zlib documents. A size declared past it cannot be decoded.
pub const max_ratio = 1032;

pub const Error = error{
    BadGzipHeader,
    BadZlibHeader,
    WrongChecksum,
    WrongSize,
    InvalidBlockType,
    WrongStoredBlockNlen,
    InvalidCode,
    InvalidMatch,
    BadTree,
    EndOfStream,
    ReadFailed,
};

const litlen_bits = 11;
const dist_bits = 8;
const pre_bits = 7;
const litlen_len = 2342;
const dist_len = 402;

/// A table entry, laid out so the loop shifts by the whole of it and tests one bit: `n`
/// the bits it takes, a length's or distance's extra bits among them (a subtable's entry
/// takes those past the main table's); `code` those of the code alone, for a link the
/// subtable's; `val` the literal, base or subtable offset. `special` marks what is no
/// symbol to decode: the block's end, a link, and neither of the two for an invalid code.
const Entry = packed struct(u32) {
    n: u8 = 0,
    code: u4 = 0,
    _pad: u1 = 0,
    end: bool = false,
    link: bool = false,
    special: bool = false,
    val: u15 = 0,
    literal: bool = false,

    const invalid: Entry = .{ .special = true };

    /// A length or distance, its base and extra bits, `bb` the bits from the code on.
    inline fn value(e: Entry, bb: u64) usize {
        const w: u32 = @bitCast(e);
        return (w >> 16) + @as(usize, @intCast(low(bb, e.n) >> @truncate(w >> 8)));
    }

    /// The entry a link leads to, `bb` the bits past the main table's.
    inline fn sub(e: Entry, table: [*]const Entry, bb: u64) Entry {
        return table[@as(usize, e.val) + @as(usize, @intCast(low(bb, e.code)))];
    }

    /// The `n` low bits of `bb`, fewer than 64.
    inline fn low(bb: u64, n: u8) u64 {
        return bb & ((@as(u64, 1) << @truncate(n)) - 1);
    }
};

const length_base = [29]u15{ 3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258 };
const length_extra = [29]u4{ 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0 };
const dist_base = [30]u15{ 1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577 };
const dist_extra = [30]u4{ 0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13 };
const pre_order = [19]u8{ 16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15 };

/// A symbol's entry, `n` its extra bits alone.
fn litlenEntry(sym: usize) Entry {
    if (sym < 256) return .{ .literal = true, .val = @intCast(sym) };
    if (sym == 256) return .{ .special = true, .end = true };
    if (sym - 257 < length_base.len) return .{ .n = length_extra[sym - 257], .val = length_base[sym - 257] };
    return .invalid;
}

fn distEntry(sym: usize) Entry {
    if (sym < dist_base.len) return .{ .n = dist_extra[sym], .val = dist_base[sym] };
    return .invalid;
}

fn preEntry(sym: usize) Entry {
    return .{ .literal = true, .val = @intCast(sym) };
}

/// The canonical code of `lens` laid into `table` with a main table of `bits`;
/// false when the code is oversubscribed, or incomplete past a single one-bit code.
fn build(table: []Entry, lens: []const u8, bits: u4, comptime entryOf: fn (usize) Entry) bool {
    var count = [_]u16{0} ** 16;
    for (lens) |l| count[l] += 1;
    count[0] = 0;
    var left: i32 = 1;
    var max: u8 = 0;
    for (1..16) |l| {
        left = (left << 1) - count[l];
        if (left < 0) return false;
        if (count[l] != 0) max = @intCast(l);
    }
    const main_len = @as(usize, 1) << bits;
    if (left > 0) @memset(table[0..main_len], .invalid);
    if (max == 0) return true;
    if (left > 0 and max != 1) return false;

    var next = [_]u16{0} ** 16;
    var code: u16 = 0;
    for (1..16) |l| {
        code = (code + count[l - 1]) << 1;
        next[l] = code;
    }
    var codes: [320]u16 = undefined;
    for (lens, 0..) |l, s| if (l != 0) {
        codes[s] = next[l];
        next[l] += 1;
    };

    if (max > bits) {
        var sub_bits = [_]u4{0} ** (1 << litlen_bits);
        for (lens, 0..) |l, s| if (l > bits) {
            const r = reverse(codes[s], l);
            const p = r & (main_len - 1);
            sub_bits[p] = @max(sub_bits[p], @as(u4, @intCast(l - bits)));
        };
        var at = main_len;
        for (0..main_len) |p| if (sub_bits[p] != 0) {
            const size = @as(usize, 1) << sub_bits[p];
            if (at + size > table.len) return false;
            table[p] = .{ .special = true, .link = true, .n = bits, .code = sub_bits[p], .val = @intCast(at) };
            at += size;
        };
    }

    for (lens, 0..) |l, s| if (l != 0) {
        var e = entryOf(s);
        e.code = @intCast(if (l <= bits) l else l - bits);
        e.n += e.code;
        const r = reverse(codes[s], l);
        if (l <= bits) {
            var i: usize = r;
            while (i < main_len) : (i += @as(usize, 1) << @intCast(l)) table[i] = e;
        } else {
            const link = table[r & (main_len - 1)];
            const sb: u5 = link.code;
            const step = @as(usize, 1) << @intCast(l - bits);
            var i: usize = r >> bits;
            while (i < (@as(usize, 1) << sb)) : (i += step) table[link.val + i] = e;
        }
    };
    return true;
}

fn reverse(code: u16, len: u8) usize {
    return @as(usize, @bitReverse(code)) >> @intCast(16 - len);
}

pub const Inflate = struct {
    input: *Reader,
    reader: Reader,
    container: Container,
    state: State = .header,
    bitbuf: u64 = 0,
    bitsleft: u7 = 0,
    ip: usize = 0,
    final: bool = false,
    stored_left: u32 = 0,
    crc: Crc32 = .{},
    adler: std.hash.Adler32 = .{},
    size: u32 = 0,
    err: ?Error = null,
    litlen: [litlen_len]Entry = undefined,
    dist: [dist_len]Entry = undefined,

    const State = enum { header, block, stored, huffman, trailer, end };

    const vtable: Reader.VTable = .{
        .stream = streamFn,
        .rebase = rebaseFn,
        .discard = discardFn,
        .readVec = readVecFn,
    };

    /// `buffer` is the output, at least `history_len` plus 64 KiB; `buffer_len`
    /// rebases less often.
    pub fn init(input: *Reader, container: Container, buffer: []u8) Inflate {
        std.debug.assert(buffer.len >= history_len + (64 << 10));
        return .{
            .input = input,
            .container = container,
            .reader = .{ .vtable = &vtable, .buffer = buffer, .seek = 0, .end = 0 },
        };
    }

    fn streamFn(r: *Reader, w: *Writer, limit: std.Io.Limit) Reader.StreamError!usize {
        _ = w;
        _ = limit;
        try fillFn(r);
        return 0;
    }

    fn readVecFn(r: *Reader, data: [][]u8) Reader.Error!usize {
        _ = data;
        try fillFn(r);
        return 0;
    }

    fn discardFn(r: *Reader, limit: std.Io.Limit) Reader.Error!usize {
        if (r.end == r.seek) try fillFn(r);
        const n = limit.minInt(r.end - r.seek);
        r.seek += n;
        return n;
    }

    fn rebaseFn(r: *Reader, capacity: usize) Reader.RebaseError!void {
        rebase(r, capacity);
    }

    fn rebase(r: *Reader, capacity: usize) void {
        _ = capacity;
        if (r.end <= history_len) return;
        const discard_n = @min(r.seek, r.end - history_len);
        if (discard_n == 0) return;
        const keep = r.buffer[discard_n..r.end];
        @memmove(r.buffer[0..keep.len], keep);
        r.end = keep.len;
        r.seek -= discard_n;
    }

    /// Decodes into the buffer past `end`; EndOfStream once the stream is done. What was
    /// decoded before a failure is handed out first, the failure raised when more is asked
    /// for, so a file cut short gives all it held.
    fn fillFn(r: *Reader) Reader.Error!void {
        const self: *Inflate = @alignCast(@fieldParentPtr("reader", r));
        if (self.err != null) return error.ReadFailed;
        if (self.state == .end) return error.EndOfStream;
        if (r.buffer.len - r.end < out_slack + (16 << 10)) rebase(r, 0);
        const start = r.end;
        self.run() catch |e| {
            self.err = e;
            if (r.end == start) return error.ReadFailed;
        };
        if (r.end == start and self.state == .end) return error.EndOfStream;
    }

    fn run(self: *Inflate) Error!void {
        const r = &self.reader;
        var summed = r.end;
        defer self.sum(r.buffer[summed..r.end]);
        while (true) switch (self.state) {
            .header => {
                try self.header();
                self.state = .block;
            },
            .block => {
                if (self.final) {
                    self.state = .trailer;
                    continue;
                }
                try self.blockHeader();
            },
            .stored => {
                if (self.stored_left == 0) {
                    self.state = .block;
                    continue;
                }
                const room = r.buffer.len - r.end;
                if (room == 0) return;
                try self.storedCopy(room);
            },
            .huffman => {
                if (r.buffer.len - r.end < out_slack) return;
                try self.huffman();
                if (self.state == .huffman) return;
            },
            .trailer => {
                self.sum(r.buffer[summed..r.end]);
                summed = r.end;
                try self.trailer();
                self.state = .end;
                self.sync();
                return;
            },
            .end => return,
        };
    }

    /// The checksum taken over bytes just decoded, once each.
    fn sum(self: *Inflate, bytes: []const u8) void {
        switch (self.container) {
            .gzip => {
                self.crc.update(bytes);
                self.size +%= @truncate(bytes.len);
            },
            .zlib => self.adler.update(bytes),
            .raw => {},
        }
    }

    // Input.

    fn avail(self: *Inflate) []const u8 {
        return self.input.buffered()[self.ip..];
    }

    /// Advances the input past what the bits consumed and reads at least one more
    /// byte (`fillMore` may read none), keeping the bytes the bit buffer holds, so
    /// they can still go back.
    fn more(self: *Inflate) Error!bool {
        self.sync();
        self.input.fill(self.input.bufferedLen() + 1) catch |e| switch (e) {
            error.EndOfStream => return false,
            error.ReadFailed => return error.ReadFailed,
        };
        return true;
    }

    fn sync(self: *Inflate) void {
        const held: usize = self.bitsleft >> 3;
        const k = self.ip - held;
        self.input.toss(k);
        self.ip = held;
    }

    /// At least `want` bits (56 at most) in the buffer, fewer only at the input's end:
    /// an input may give a byte at a time, as an HTTP body in one-byte chunks does.
    fn refill(self: *Inflate, want: u7) Error!void {
        if (self.bitsleft > 56) return;
        var a = self.avail();
        while (a.len < 8) {
            const open = try self.more();
            a = self.avail();
            if (a.len >= 8) break;
            while (self.bitsleft <= 56 and a.len > 0) {
                self.bitbuf |= @as(u64, a[0]) << @intCast(self.bitsleft);
                self.bitsleft += 8;
                self.ip += 1;
                a = a[1..];
            }
            if (!open or self.bitsleft >= want) return;
        }
        const word = std.mem.readInt(u64, a[0..8], .little);
        self.bitbuf |= word << @intCast(self.bitsleft);
        const n: u7 = (63 - self.bitsleft) >> 3;
        self.ip += n;
        self.bitsleft += n * 8;
    }

    fn need(self: *Inflate, n: u7) Error!void {
        if (self.bitsleft < n) try self.refill(n);
        if (self.bitsleft < n) return error.EndOfStream;
    }

    fn bits(self: *Inflate, n: u7) Error!u32 {
        try self.need(n);
        const v: u32 = @truncate(self.bitbuf & ((@as(u64, 1) << @intCast(n)) - 1));
        self.drop(n);
        return v;
    }

    inline fn drop(self: *Inflate, n: u7) void {
        self.bitbuf = if (n == 64) 0 else self.bitbuf >> @intCast(n);
        self.bitsleft -= n;
    }

    /// The next whole byte once the bits are aligned: from the bit buffer first,
    /// then the input.
    fn alignedByte(self: *Inflate) Error!u8 {
        self.drop(self.bitsleft & 7);
        if (self.bitsleft >= 8) {
            const b: u8 = @truncate(self.bitbuf);
            self.drop(8);
            return b;
        }
        self.bitbuf = 0;
        if (self.avail().len == 0 and !try self.more()) return error.EndOfStream;
        const b = self.avail()[0];
        self.ip += 1;
        return b;
    }

    fn header(self: *Inflate) Error!void {
        switch (self.container) {
            .raw => {},
            .zlib => {
                const cmf = try self.alignedByte();
                const flg = try self.alignedByte();
                if (cmf & 0x0f != 8 or cmf >> 4 > 7 or (@as(u16, cmf) * 256 + flg) % 31 != 0 or flg & 0x20 != 0) return error.BadZlibHeader;
            },
            .gzip => {
                if (try self.alignedByte() != 0x1f or try self.alignedByte() != 0x8b or try self.alignedByte() != 8) return error.BadGzipHeader;
                const flg = try self.alignedByte();
                if (flg & 0xe0 != 0) return error.BadGzipHeader;
                for (0..6) |_| _ = try self.alignedByte();
                if (flg & 0x04 != 0) {
                    const xlen = @as(u16, try self.alignedByte()) | @as(u16, try self.alignedByte()) << 8;
                    for (0..xlen) |_| _ = try self.alignedByte();
                }
                if (flg & 0x08 != 0) while (try self.alignedByte() != 0) {};
                if (flg & 0x10 != 0) while (try self.alignedByte() != 0) {};
                if (flg & 0x02 != 0) for (0..2) |_| {
                    _ = try self.alignedByte();
                };
            },
        }
    }

    fn trailer(self: *Inflate) Error!void {
        switch (self.container) {
            .raw => {},
            .zlib => {
                var want: u32 = 0;
                for (0..4) |_| want = want << 8 | try self.alignedByte();
                if (want != self.adler.adler) return error.WrongChecksum;
            },
            .gzip => {
                var crc: u32 = 0;
                var size: u32 = 0;
                for (0..4) |i| crc |= @as(u32, try self.alignedByte()) << @intCast(i * 8);
                for (0..4) |i| size |= @as(u32, try self.alignedByte()) << @intCast(i * 8);
                if (crc != self.crc.final()) return error.WrongChecksum;
                if (size != self.size) return error.WrongSize;
            },
        }
    }

    fn blockHeader(self: *Inflate) Error!void {
        const h = try self.bits(3);
        self.final = h & 1 != 0;
        switch (h >> 1) {
            0 => {
                const lo = try self.alignedByte();
                const hi = try self.alignedByte();
                const nlo = try self.alignedByte();
                const nhi = try self.alignedByte();
                const len = @as(u16, lo) | @as(u16, hi) << 8;
                const nlen = @as(u16, nlo) | @as(u16, nhi) << 8;
                if (len != ~nlen) return error.WrongStoredBlockNlen;
                self.stored_left = len;
                self.state = .stored;
            },
            1 => {
                var lens: [320]u8 = undefined;
                @memset(lens[0..144], 8);
                @memset(lens[144..256], 9);
                @memset(lens[256..280], 7);
                @memset(lens[280..288], 8);
                @memset(lens[288..320], 5);
                _ = build(&self.litlen, lens[0..288], litlen_bits, litlenEntry);
                _ = build(&self.dist, lens[288..320], dist_bits, distEntry);
                self.state = .huffman;
            },
            2 => {
                try self.dynamic();
                self.state = .huffman;
            },
            else => return error.InvalidBlockType,
        }
    }

    fn dynamic(self: *Inflate) Error!void {
        const nlen = try self.bits(5) + 257;
        const ndist = try self.bits(5) + 1;
        const ncode = try self.bits(4) + 4;
        if (nlen > 286 or ndist > 30) return error.BadTree;
        var pre_lens = [_]u8{0} ** 19;
        for (pre_order[0..ncode]) |s| pre_lens[s] = @intCast(try self.bits(3));
        var pre: [1 << pre_bits]Entry = undefined;
        var pre_lens_ok = true;
        {
            var count = [_]u16{0} ** 8;
            for (pre_lens) |l| count[l] += 1;
            var left: i32 = 1;
            for (1..8) |l| {
                left = (left << 1) - count[l];
                if (left < 0) pre_lens_ok = false;
            }
            if (left != 0) pre_lens_ok = false;
        }
        if (!pre_lens_ok or !build(&pre, &pre_lens, pre_bits, preEntry)) return error.BadTree;

        var lens: [320]u8 = undefined;
        const total = nlen + ndist;
        var i: usize = 0;
        while (i < total) {
            try self.need(pre_bits);
            const e = pre[@intCast(self.bitbuf & ((1 << pre_bits) - 1))];
            if (e.special or e.n > self.bitsleft) return error.InvalidCode;
            self.drop(@intCast(e.n));
            const sym = e.val;
            if (sym < 16) {
                lens[i] = @intCast(sym);
                i += 1;
                continue;
            }
            const rep: struct { n: usize, v: u8 } = switch (sym) {
                16 => blk: {
                    if (i == 0) return error.BadTree;
                    break :blk .{ .n = 3 + try self.bits(2), .v = lens[i - 1] };
                },
                17 => .{ .n = 3 + try self.bits(3), .v = 0 },
                else => .{ .n = 11 + try self.bits(7), .v = 0 },
            };
            if (i + rep.n > total) return error.BadTree;
            @memset(lens[i .. i + rep.n], rep.v);
            i += rep.n;
        }
        if (lens[256] == 0) return error.BadTree;
        if (!build(&self.litlen, lens[0..nlen], litlen_bits, litlenEntry)) return error.BadTree;
        if (!build(&self.dist, lens[nlen..total], dist_bits, distEntry)) return error.BadTree;
    }

    fn storedCopy(self: *Inflate, room: usize) Error!void {
        const r = &self.reader;
        var want: usize = @min(room, self.stored_left);
        while (want > 0 and self.bitsleft >= 8) {
            r.buffer[r.end] = try self.alignedByte();
            r.end += 1;
            self.stored_left -= 1;
            want -= 1;
        }
        if (want > 0) self.bitbuf = 0;
        while (want > 0) {
            var a = self.avail();
            if (a.len == 0) {
                if (!try self.more()) return error.EndOfStream;
                a = self.avail();
            }
            const n = @min(a.len, want);
            @memcpy(r.buffer[r.end..][0..n], a[0..n]);
            r.end += n;
            self.ip += n;
            self.stored_left -= @intCast(n);
            want -= n;
        }
    }

    /// Symbols until the block ends or the output nears full: by the fast loop where it
    /// may run, by one checked symbol where the input at hand is short.
    fn huffman(self: *Inflate) Error!void {
        const r = &self.reader;
        const out = r.buffer;
        const op_end = out.len - out_slack;
        while (r.end < op_end) {
            if (try self.fast(out, op_end)) return;
            if (r.end >= op_end) return;
            if (self.bitsleft < 20) try self.refill(20);
            const s = try self.symbol(&self.litlen, litlen_bits);
            if (s.e.literal) {
                out[r.end] = @intCast(s.e.val);
                r.end += 1;
                continue;
            }
            if (s.e.end) {
                self.state = .block;
                return;
            }
            if (self.bitsleft < 28) try self.refill(28);
            const d = (try self.symbol(&self.dist, dist_bits)).v;
            if (d > r.end) return error.InvalidMatch;
            copyMatch(out.ptr + r.end, d, s.v);
            r.end += s.v;
        }
    }

    /// The next symbol of `table` and its value, checked against the bits there are.
    fn symbol(self: *Inflate, table: []const Entry, comptime tb: u4) Error!struct { e: Entry, v: usize } {
        var e = table[@intCast(Entry.low(self.bitbuf, tb))];
        if (e.link) {
            if (self.bitsleft < tb) return error.EndOfStream;
            self.drop(tb);
            e = e.sub(table.ptr, self.bitbuf);
        }
        if (e.special and !e.end) return error.InvalidCode;
        if (e.n > self.bitsleft) return error.EndOfStream;
        defer self.drop(@intCast(e.n));
        return .{ .e = e, .v = e.value(self.bitbuf) };
    }

    /// The loop for where 24 bytes of input and the output's slack are left, enough for
    /// its refills and copies, so no symbol checks for an end: true when the block did.
    /// A refill leaves 56 bits at least, which hold two literals and a length (42) or
    /// three literals (33), with those left the next look into a table needs; a distance
    /// takes 28, and the next symbol is looked up before its match is copied. Only the
    /// low byte of `fl` counts bits: a whole entry is subtracted from it.
    noinline fn fast(self: *Inflate, out: []u8, op_end: usize) Error!bool {
        const in = self.input.buffered();
        if (self.reader.end >= op_end or in.len - self.ip < 24) return false;
        var b: Bits = .{ .buf = self.bitbuf, .left = self.bitsleft, .p = in.ptr + self.ip };
        const in_end = in.ptr + in.len - 24;
        var op = out.ptr + self.reader.end;
        const out_end = out.ptr + op_end;
        defer {
            self.reader.end = op - out.ptr;
            self.bitbuf = b.buf;
            self.bitsleft = @intCast(b.left & 0xff);
            self.ip = b.p - in.ptr;
        }
        const litlen = &self.litlen;
        const dist = &self.dist;
        b.fill();
        var e = b.peek(litlen, litlen_bits);
        while (@intFromPtr(b.p) <= @intFromPtr(in_end) and @intFromPtr(op) < @intFromPtr(out_end)) {
            var saved = b.take(e);
            if (e.literal) {
                op[0] = @truncate(e.val);
                e = b.peek(litlen, litlen_bits);
                saved = b.take(e);
                if (!e.literal) {
                    op += 1;
                } else {
                    op[1] = @truncate(e.val);
                    e = b.peek(litlen, litlen_bits);
                    saved = b.take(e);
                    if (e.literal) {
                        op[2] = @truncate(e.val);
                        op += 3;
                        e = b.peek(litlen, litlen_bits);
                        b.fill();
                        continue;
                    }
                    op += 2;
                }
            }
            if (e.special) {
                @branchHint(.unlikely);
                if (e.link) {
                    e = e.sub(litlen, b.buf);
                    saved = b.take(e);
                    if (e.literal) {
                        op[0] = @truncate(e.val);
                        op += 1;
                        e = b.peek(litlen, litlen_bits);
                        b.fill();
                        continue;
                    }
                }
                if (e.special) {
                    if (!e.end) return error.InvalidCode;
                    self.state = .block;
                    return true;
                }
            }
            const len = e.value(saved);
            e = b.peek(dist, dist_bits);
            if (b.left & 0xff < 28 + litlen_bits) b.fill();
            if (e.special) {
                @branchHint(.unlikely);
                if (!e.link) return error.InvalidCode;
                _ = b.take(e);
                e = e.sub(dist, b.buf);
                if (e.special) return error.InvalidCode;
            }
            const d = e.value(b.take(e));
            if (d > op - out.ptr) return error.InvalidMatch;
            e = b.peek(litlen, litlen_bits);
            b.fill();
            copyMatch(op, d, len);
            op += len;
        }
        return false;
    }

    /// The fast loop's bit buffer. Only the low byte of `left` counts bits: a whole entry
    /// is subtracted from it.
    const Bits = struct {
        buf: u64,
        left: u32,
        p: [*]const u8,

        inline fn fill(b: *Bits) void {
            b.buf |= std.mem.readInt(u64, b.p[0..8], .little) << @truncate(b.left);
            b.p += 7;
            b.p -= (b.left >> 3) & 7;
            b.left |= 56;
        }

        inline fn peek(b: *const Bits, table: [*]const Entry, comptime tb: u4) Entry {
            return table[@intCast(b.buf & ((1 << tb) - 1))];
        }

        /// Takes an entry's bits, returning the buffer as it was, which still holds the
        /// extra ones.
        inline fn take(b: *Bits, e: Entry) u64 {
            const was = b.buf;
            b.buf >>= @truncate(e.n);
            b.left -%= @bitCast(e);
            return was;
        }
    };

    inline fn copyMatch(to: [*]u8, d: usize, len: usize) void {
        var t = to;
        var s = to - d;
        const end = t + len;
        if (d >= 16) {
            while (true) {
                inline for (0..2) |k| t[k * 16 ..][0..16].* = @as(@Vector(16, u8), s[k * 16 ..][0..16].*);
                s += 32;
                t += 32;
                if (@intFromPtr(t) >= @intFromPtr(end)) break;
            }
        } else if (d == 1) {
            @memset(t[0..len], s[0]);
        } else {
            const step = if (d >= 8) 8 else d;
            while (@intFromPtr(t) < @intFromPtr(end)) {
                t[0..8].* = @as([8]u8, s[0..8].*);
                s += step;
                t += step;
            }
        }
    }
};

/// A gzip stream of one or more members read as one, as `gzip -d` reads
/// concatenated members (`pigz`, `bgzip`, appends): a member's end starts the next
/// while input remains.
pub const Gunzip = struct {
    src: *std.Io.Reader,
    dec: Inflate,
    window: []u8,
    interface: std.Io.Reader,
    /// Set once the input has ended after a member: it is not read again, as an
    /// HTTP body's reader must not be once it has ended.
    ended: bool = false,

    pub fn init(self: *Gunzip, src: *std.Io.Reader, window: []u8, buf: []u8) void {
        self.* = .{
            .src = src,
            .dec = .init(src, .gzip, window),
            .window = window,
            .interface = .{ .vtable = &.{ .stream = streamFn }, .buffer = buf, .seek = 0, .end = 0 },
        };
    }

    fn streamFn(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *Gunzip = @alignCast(@fieldParentPtr("interface", r));
        if (self.ended) return error.EndOfStream;
        while (true) {
            return self.dec.reader.stream(w, limit) catch |e| switch (e) {
                error.EndOfStream => {
                    _ = self.src.peekByte() catch |e2| return switch (e2) {
                        error.EndOfStream => blk: {
                            self.ended = true;
                            break :blk error.EndOfStream;
                        },
                        error.ReadFailed => error.ReadFailed,
                    };
                    self.dec = .init(self.src, .gzip, self.window);
                    continue;
                },
                else => |x| return x,
            };
        }
    }
};

/// `comp` decoded whole into `out`, which it must fill exactly.
pub fn decompress(comp: []const u8, out: []u8, container: Container, scratch: []u8) Error!void {
    var in: Reader = .fixed(comp);
    var d = Inflate.init(&in, container, scratch);
    var at: usize = 0;
    while (true) {
        const got = d.reader.readSliceShort(out[at..]) catch return d.err orelse error.ReadFailed;
        at += got;
        if (at == out.len) break;
        if (got == 0) return error.WrongSize;
    }
    var one: [1]u8 = undefined;
    const extra = d.reader.readSliceShort(&one) catch return d.err orelse error.ReadFailed;
    if (extra != 0) return error.WrongSize;
}

test "gunzip does not read its input again once it ended after a member, as an HTTP body must not be" {
    const Once = struct {
        inner: Reader,
        ended: bool = false,
        interface: Reader,

        fn streamFn(r: *Reader, w: *std.Io.Writer, limit: std.Io.Limit) Reader.StreamError!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("interface", r));
            if (self.ended) return error.ReadFailed;
            return self.inner.stream(w, limit) catch |e| {
                if (e == error.EndOfStream) self.ended = true;
                return e;
            };
        }
    };
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var sink: std.Io.Writer.Allocating = .init(a);
    const z = try @import("../format/compress/deflate.zig").Deflate.init(a, &sink.writer, .{ .container = .gzip });
    try z.interface.writeAll("hello, catalog");
    try z.finish();
    const comp = sink.written();
    var once = Once{ .inner = .fixed(comp), .interface = .{ .vtable = &.{ .stream = Once.streamFn }, .buffer = try a.alloc(u8, 64), .seek = 0, .end = 0 } };
    var g: Gunzip = undefined;
    g.init(&once.interface, try a.alloc(u8, buffer_len), try a.alloc(u8, 64 << 10));
    var out: std.Io.Writer.Allocating = .init(a);
    while (true) _ = g.interface.stream(&out.writer, .unlimited) catch |e| {
        try testing.expectEqual(error.EndOfStream, e);
        break;
    };
    try testing.expectEqualStrings("hello, catalog", out.written());
    try testing.expectError(error.EndOfStream, g.interface.stream(&out.writer, .unlimited));
}

test "a stream whose input comes a few bytes at a time decodes as it does whole, every block type, member and container" {
    const Trickle = struct {
        rest: []const u8,
        step: usize,
        interface: Reader,

        fn streamFn(r: *Reader, w: *std.Io.Writer, limit: std.Io.Limit) Reader.StreamError!usize {
            const self: *@This() = @alignCast(@fieldParentPtr("interface", r));
            if (self.rest.len == 0) return error.EndOfStream;
            const n = try w.write(limit.sliceConst(self.rest[0..@min(self.step, self.rest.len)]));
            self.rest = self.rest[n..];
            return n;
        }
    };
    const deflate = @import("../format/compress/deflate.zig");
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var text = std.array_list.Managed(u8).init(a);
    for (0..3000) |i| try text.writer().print("<a href=\"/p/{d}\">{x}</a>\n", .{ i, i *% 2654435761 });
    var noise: [5000]u8 = undefined;
    var rng = std.Random.DefaultPrng.init(7);
    rng.random().bytes(&noise);
    for ([_][]const u8{ "", "a", "hello, catalog", text.items, &noise }) |plain| for ([_]Container{ .gzip, .zlib }) |container| {
        var sink: std.Io.Writer.Allocating = .init(a);
        const members: usize = if (container == .gzip) 2 else 1;
        for (0..members) |_| {
            const z = try deflate.Deflate.init(a, &sink.writer, .{ .container = if (container == .gzip) .gzip else .zlib });
            try z.interface.writeAll(plain);
            try z.finish();
        }
        for ([_]usize{ 1, 2, 3, 5, 9, 100 }) |step| {
            errdefer std.debug.print("{t}, {d} plain bytes, {d} at a time\n", .{ container, plain.len, step });
            var in = Trickle{ .rest = sink.written(), .step = step, .interface = .{ .vtable = &.{ .stream = Trickle.streamFn }, .buffer = try a.alloc(u8, 4096), .seek = 0, .end = 0 } };
            var out: std.Io.Writer.Allocating = .init(a);
            if (container == .gzip) {
                var g: Gunzip = undefined;
                g.init(&in.interface, try a.alloc(u8, buffer_len), try a.alloc(u8, 64 << 10));
                _ = try g.interface.streamRemaining(&out.writer);
            } else {
                var d = Inflate.init(&in.interface, .zlib, try a.alloc(u8, buffer_len));
                _ = try d.reader.streamRemaining(&out.writer);
            }
            try testing.expectEqual(plain.len * members, out.written().len);
            for (0..members) |m| try testing.expectEqualStrings(plain, out.written()[m * plain.len ..][0..plain.len]);
        }
        if (container == .zlib) for (1..@min(sink.written().len, 40)) |cut| {
            var in = Trickle{ .rest = sink.written()[0 .. sink.written().len - cut], .step = 1, .interface = .{ .vtable = &.{ .stream = Trickle.streamFn }, .buffer = try a.alloc(u8, 4096), .seek = 0, .end = 0 } };
            var d = Inflate.init(&in.interface, .zlib, try a.alloc(u8, buffer_len));
            var out: std.Io.Writer.Allocating = .init(a);
            try testing.expectError(error.ReadFailed, d.reader.streamRemaining(&out.writer));
        };
    };
}

/// A raw stream written symbol by symbol from code lengths a test chooses, for the codes
/// zlib hardly ever writes.
const TestStream = struct {
    bytes: std.array_list.Managed(u8),
    acc: u64 = 0,
    n: u6 = 0,
    litlen: [286]u8 = undefined,
    dist: [30]u8 = undefined,

    fn put(self: *TestStream, v: u64, n: usize) !void {
        self.acc |= v << self.n;
        self.n += @intCast(n);
        while (self.n >= 8) : (self.n -= 8) {
            try self.bytes.append(@truncate(self.acc));
            self.acc >>= 8;
        }
    }

    fn block(self: *TestStream, final: bool) !void {
        try self.put(@intFromBool(final), 1);
        try self.put(2, 2);
        try self.put(self.litlen.len - 257, 5);
        try self.put(self.dist.len - 1, 5);
        try self.put(pre_order.len - 4, 4);
        for (pre_order) |s| try self.put(if (s < 16) 4 else 0, 3);
        for (self.litlen ++ self.dist) |l| try self.put(@bitReverse(@as(u4, @intCast(l))), 4);
    }

    /// Symbol `s`, whose canonical code follows those of the shorter ones and of the
    /// symbols before it of its own length.
    fn code(self: *TestStream, lens: []const u8, s: usize) !void {
        var c: usize = 0;
        for (lens, 0..) |l, i| if (l != 0 and (l < lens[s] or (l == lens[s] and i < s))) {
            c += @as(usize, 1) << @intCast(lens[s] - l);
        };
        var i = lens[s];
        while (i > 0) : (i -= 1) try self.put(c >> @intCast(i - 1) & 1, 1);
    }

    fn match(self: *TestStream, len: usize, len_extra: usize, d: usize, d_extra: usize) !void {
        try self.code(&self.litlen, 257 + len);
        try self.put(len_extra, length_extra[len]);
        try self.code(&self.dist, d);
        try self.put(d_extra, dist_extra[d]);
    }
};

test "symbols of the longest codes one after another decode, literals, lengths and distances with every extra bit" {
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for (0..12) |seed| {
        errdefer std.debug.print("seed {d}\n", .{seed});
        var prng = std.Random.DefaultPrng.init(seed);
        const r = prng.random();
        var s = TestStream{ .bytes = .init(a) };
        var want = std.array_list.Managed(u8).init(a);
        for (0..4) |b| {
            var lit = [_]usize{ 'x', 0, 255, 'y', 'z', '0', 256, 257 + 28, 257 + 27, 257 + 26, 257 + 24, 257 + 23, 257 + 16, 257 + 8, 257, 257 + 7 };
            var dist = [_]usize{ 29, 28, 27, 26, 25, 24, 20, 15, 11, 9, 8, 5, 4, 3, 1, 0 };
            r.shuffle(usize, &lit);
            r.shuffle(usize, &dist);
            s.litlen = @splat(0);
            s.dist = @splat(0);
            for (lit, dist, 1..) |l, d, n| {
                s.litlen[l] = @intCast(@min(n, 15));
                s.dist[d] = @intCast(@min(n, 15));
            }
            try s.block(b == 3);
            for (0..1500) |_| {
                const sym = lit[r.uintLessThan(usize, 16)];
                if (sym == 256) continue;
                if (sym > 256) {
                    const l = sym - 257;
                    const d = dist[r.uintLessThan(usize, 16)];
                    const le = r.int(u16) & ((@as(usize, 1) << @intCast(length_extra[l])) - 1);
                    const de = r.int(u16) & ((@as(usize, 1) << @intCast(dist_extra[d])) - 1);
                    if (dist_base[d] + de > want.items.len) continue;
                    try s.match(l, le, d, de);
                    for (0..length_base[l] + le) |_| try want.append(want.items[want.items.len - dist_base[d] - de]);
                } else {
                    try s.code(&s.litlen, sym);
                    try want.append(@intCast(sym));
                }
            }
            try s.code(&s.litlen, 256);
        }
        try s.put(0, 7);
        var in: Reader = .fixed(s.bytes.items);
        var d = Inflate.init(&in, .raw, try a.alloc(u8, buffer_len));
        var out: std.Io.Writer.Allocating = .init(a);
        _ = try d.reader.streamRemaining(&out.writer);
        try testing.expectEqual(want.items.len, out.written().len);
        try testing.expect(std.mem.eql(u8, want.items, out.written()));
    }
}

test "a distance code of a single symbol refuses the bit it leaves out, whatever the block before had there" {
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]usize{ 0, 1 }) |bit| for ([_]usize{ 0, 64 }) |after| {
        var s = TestStream{ .bytes = .init(a), .litlen = @splat(0), .dist = @splat(0) };
        s.litlen['x'] = 1;
        s.litlen[256] = 2;
        s.litlen[257] = 2;
        s.dist[0] = 1;
        s.dist[1] = 1;
        try s.block(false);
        for (0..4) |_| try s.code(&s.litlen, 'x');
        try s.code(&s.litlen, 256);
        s.dist[1] = 0;
        try s.block(true);
        try s.code(&s.litlen, 257);
        try s.put(bit, 1);
        try s.code(&s.litlen, 256);
        try s.put(0, 7);
        try s.bytes.appendNTimes(0, after);
        var in: Reader = .fixed(s.bytes.items);
        var d = Inflate.init(&in, .raw, try a.alloc(u8, buffer_len));
        var out: std.Io.Writer.Allocating = .init(a);
        if (bit == 0) {
            _ = try d.reader.streamRemaining(&out.writer);
            try testing.expectEqualStrings("xxxxxxx", out.written());
        } else {
            try testing.expectError(error.ReadFailed, d.reader.streamRemaining(&out.writer));
            try testing.expectEqual(error.InvalidCode, d.err.?);
        }
    };
}
