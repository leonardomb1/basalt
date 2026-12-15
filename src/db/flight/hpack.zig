//! HPACK (RFC 7541), the header compression of HTTP/2, for a client: the encoder
//! sends every field as a literal never added to a table (no state to keep in step,
//! as the RFC allows), and the decoder reads what a server sends: indexed fields
//! from the static or dynamic table, literals that add to the dynamic table, table
//! size updates, and strings in Huffman code. Header blocks come from the server
//! and are checked as they are read: an index, a length or a Huffman code that does
//! not fit is `CompressionError`, and a list decoding past `max_list` is
//! `HeaderListTooLarge`.

const std = @import("std");
const base = @import("../../base/cursor.zig");
const varint = @import("../../base/varint.zig");

pub const Error = error{ OutOfMemory, CompressionError, HeaderListTooLarge };

/// The most a decoded header list may hold, in `fieldSize`s, as
/// SETTINGS_MAX_HEADER_LIST_SIZE counts it, and the size the client announces: a
/// small block can index one large table entry many times over.
pub const max_list: usize = 256 << 10;

pub const Header = struct { name: []const u8, value: []const u8 };

/// A field's size as the RFC counts it in the dynamic table and in a header list:
/// its name, its value and 32 bytes.
pub fn fieldSize(h: Header) usize {
    return h.name.len + h.value.len + 32;
}

const static_table = [_][2][]const u8{
    .{ ":authority", "" },
    .{ ":method", "GET" },
    .{ ":method", "POST" },
    .{ ":path", "/" },
    .{ ":path", "/index.html" },
    .{ ":scheme", "http" },
    .{ ":scheme", "https" },
    .{ ":status", "200" },
    .{ ":status", "204" },
    .{ ":status", "206" },
    .{ ":status", "304" },
    .{ ":status", "400" },
    .{ ":status", "404" },
    .{ ":status", "500" },
    .{ "accept-charset", "" },
    .{ "accept-encoding", "gzip, deflate" },
    .{ "accept-language", "" },
    .{ "accept-ranges", "" },
    .{ "accept", "" },
    .{ "access-control-allow-origin", "" },
    .{ "age", "" },
    .{ "allow", "" },
    .{ "authorization", "" },
    .{ "cache-control", "" },
    .{ "content-disposition", "" },
    .{ "content-encoding", "" },
    .{ "content-language", "" },
    .{ "content-length", "" },
    .{ "content-location", "" },
    .{ "content-range", "" },
    .{ "content-type", "" },
    .{ "cookie", "" },
    .{ "date", "" },
    .{ "etag", "" },
    .{ "expect", "" },
    .{ "expires", "" },
    .{ "from", "" },
    .{ "host", "" },
    .{ "if-match", "" },
    .{ "if-modified-since", "" },
    .{ "if-none-match", "" },
    .{ "if-range", "" },
    .{ "if-unmodified-since", "" },
    .{ "last-modified", "" },
    .{ "link", "" },
    .{ "location", "" },
    .{ "max-forwards", "" },
    .{ "proxy-authenticate", "" },
    .{ "proxy-authorization", "" },
    .{ "range", "" },
    .{ "referer", "" },
    .{ "refresh", "" },
    .{ "retry-after", "" },
    .{ "server", "" },
    .{ "set-cookie", "" },
    .{ "strict-transport-security", "" },
    .{ "transfer-encoding", "" },
    .{ "user-agent", "" },
    .{ "vary", "" },
    .{ "via", "" },
    .{ "www-authenticate", "" },
};

const Code = struct { code: u32, bits: u6 };

/// RFC 7541 Appendix B: the code of each byte value, and of end-of-string (256).
const huffman = [257]Code{
    .{ .code = 0x1ff8, .bits = 13 },
    .{ .code = 0x7fffd8, .bits = 23 },
    .{ .code = 0xfffffe2, .bits = 28 },
    .{ .code = 0xfffffe3, .bits = 28 },
    .{ .code = 0xfffffe4, .bits = 28 },
    .{ .code = 0xfffffe5, .bits = 28 },
    .{ .code = 0xfffffe6, .bits = 28 },
    .{ .code = 0xfffffe7, .bits = 28 },
    .{ .code = 0xfffffe8, .bits = 28 },
    .{ .code = 0xffffea, .bits = 24 },
    .{ .code = 0x3ffffffc, .bits = 30 },
    .{ .code = 0xfffffe9, .bits = 28 },
    .{ .code = 0xfffffea, .bits = 28 },
    .{ .code = 0x3ffffffd, .bits = 30 },
    .{ .code = 0xfffffeb, .bits = 28 },
    .{ .code = 0xfffffec, .bits = 28 },
    .{ .code = 0xfffffed, .bits = 28 },
    .{ .code = 0xfffffee, .bits = 28 },
    .{ .code = 0xfffffef, .bits = 28 },
    .{ .code = 0xffffff0, .bits = 28 },
    .{ .code = 0xffffff1, .bits = 28 },
    .{ .code = 0xffffff2, .bits = 28 },
    .{ .code = 0x3ffffffe, .bits = 30 },
    .{ .code = 0xffffff3, .bits = 28 },
    .{ .code = 0xffffff4, .bits = 28 },
    .{ .code = 0xffffff5, .bits = 28 },
    .{ .code = 0xffffff6, .bits = 28 },
    .{ .code = 0xffffff7, .bits = 28 },
    .{ .code = 0xffffff8, .bits = 28 },
    .{ .code = 0xffffff9, .bits = 28 },
    .{ .code = 0xffffffa, .bits = 28 },
    .{ .code = 0xffffffb, .bits = 28 },
    .{ .code = 0x14, .bits = 6 },
    .{ .code = 0x3f8, .bits = 10 },
    .{ .code = 0x3f9, .bits = 10 },
    .{ .code = 0xffa, .bits = 12 },
    .{ .code = 0x1ff9, .bits = 13 },
    .{ .code = 0x15, .bits = 6 },
    .{ .code = 0xf8, .bits = 8 },
    .{ .code = 0x7fa, .bits = 11 },
    .{ .code = 0x3fa, .bits = 10 },
    .{ .code = 0x3fb, .bits = 10 },
    .{ .code = 0xf9, .bits = 8 },
    .{ .code = 0x7fb, .bits = 11 },
    .{ .code = 0xfa, .bits = 8 },
    .{ .code = 0x16, .bits = 6 },
    .{ .code = 0x17, .bits = 6 },
    .{ .code = 0x18, .bits = 6 },
    .{ .code = 0x0, .bits = 5 },
    .{ .code = 0x1, .bits = 5 },
    .{ .code = 0x2, .bits = 5 },
    .{ .code = 0x19, .bits = 6 },
    .{ .code = 0x1a, .bits = 6 },
    .{ .code = 0x1b, .bits = 6 },
    .{ .code = 0x1c, .bits = 6 },
    .{ .code = 0x1d, .bits = 6 },
    .{ .code = 0x1e, .bits = 6 },
    .{ .code = 0x1f, .bits = 6 },
    .{ .code = 0x5c, .bits = 7 },
    .{ .code = 0xfb, .bits = 8 },
    .{ .code = 0x7ffc, .bits = 15 },
    .{ .code = 0x20, .bits = 6 },
    .{ .code = 0xffb, .bits = 12 },
    .{ .code = 0x3fc, .bits = 10 },
    .{ .code = 0x1ffa, .bits = 13 },
    .{ .code = 0x21, .bits = 6 },
    .{ .code = 0x5d, .bits = 7 },
    .{ .code = 0x5e, .bits = 7 },
    .{ .code = 0x5f, .bits = 7 },
    .{ .code = 0x60, .bits = 7 },
    .{ .code = 0x61, .bits = 7 },
    .{ .code = 0x62, .bits = 7 },
    .{ .code = 0x63, .bits = 7 },
    .{ .code = 0x64, .bits = 7 },
    .{ .code = 0x65, .bits = 7 },
    .{ .code = 0x66, .bits = 7 },
    .{ .code = 0x67, .bits = 7 },
    .{ .code = 0x68, .bits = 7 },
    .{ .code = 0x69, .bits = 7 },
    .{ .code = 0x6a, .bits = 7 },
    .{ .code = 0x6b, .bits = 7 },
    .{ .code = 0x6c, .bits = 7 },
    .{ .code = 0x6d, .bits = 7 },
    .{ .code = 0x6e, .bits = 7 },
    .{ .code = 0x6f, .bits = 7 },
    .{ .code = 0x70, .bits = 7 },
    .{ .code = 0x71, .bits = 7 },
    .{ .code = 0x72, .bits = 7 },
    .{ .code = 0xfc, .bits = 8 },
    .{ .code = 0x73, .bits = 7 },
    .{ .code = 0xfd, .bits = 8 },
    .{ .code = 0x1ffb, .bits = 13 },
    .{ .code = 0x7fff0, .bits = 19 },
    .{ .code = 0x1ffc, .bits = 13 },
    .{ .code = 0x3ffc, .bits = 14 },
    .{ .code = 0x22, .bits = 6 },
    .{ .code = 0x7ffd, .bits = 15 },
    .{ .code = 0x3, .bits = 5 },
    .{ .code = 0x23, .bits = 6 },
    .{ .code = 0x4, .bits = 5 },
    .{ .code = 0x24, .bits = 6 },
    .{ .code = 0x5, .bits = 5 },
    .{ .code = 0x25, .bits = 6 },
    .{ .code = 0x26, .bits = 6 },
    .{ .code = 0x27, .bits = 6 },
    .{ .code = 0x6, .bits = 5 },
    .{ .code = 0x74, .bits = 7 },
    .{ .code = 0x75, .bits = 7 },
    .{ .code = 0x28, .bits = 6 },
    .{ .code = 0x29, .bits = 6 },
    .{ .code = 0x2a, .bits = 6 },
    .{ .code = 0x7, .bits = 5 },
    .{ .code = 0x2b, .bits = 6 },
    .{ .code = 0x76, .bits = 7 },
    .{ .code = 0x2c, .bits = 6 },
    .{ .code = 0x8, .bits = 5 },
    .{ .code = 0x9, .bits = 5 },
    .{ .code = 0x2d, .bits = 6 },
    .{ .code = 0x77, .bits = 7 },
    .{ .code = 0x78, .bits = 7 },
    .{ .code = 0x79, .bits = 7 },
    .{ .code = 0x7a, .bits = 7 },
    .{ .code = 0x7b, .bits = 7 },
    .{ .code = 0x7ffe, .bits = 15 },
    .{ .code = 0x7fc, .bits = 11 },
    .{ .code = 0x3ffd, .bits = 14 },
    .{ .code = 0x1ffd, .bits = 13 },
    .{ .code = 0xffffffc, .bits = 28 },
    .{ .code = 0xfffe6, .bits = 20 },
    .{ .code = 0x3fffd2, .bits = 22 },
    .{ .code = 0xfffe7, .bits = 20 },
    .{ .code = 0xfffe8, .bits = 20 },
    .{ .code = 0x3fffd3, .bits = 22 },
    .{ .code = 0x3fffd4, .bits = 22 },
    .{ .code = 0x3fffd5, .bits = 22 },
    .{ .code = 0x7fffd9, .bits = 23 },
    .{ .code = 0x3fffd6, .bits = 22 },
    .{ .code = 0x7fffda, .bits = 23 },
    .{ .code = 0x7fffdb, .bits = 23 },
    .{ .code = 0x7fffdc, .bits = 23 },
    .{ .code = 0x7fffdd, .bits = 23 },
    .{ .code = 0x7fffde, .bits = 23 },
    .{ .code = 0xffffeb, .bits = 24 },
    .{ .code = 0x7fffdf, .bits = 23 },
    .{ .code = 0xffffec, .bits = 24 },
    .{ .code = 0xffffed, .bits = 24 },
    .{ .code = 0x3fffd7, .bits = 22 },
    .{ .code = 0x7fffe0, .bits = 23 },
    .{ .code = 0xffffee, .bits = 24 },
    .{ .code = 0x7fffe1, .bits = 23 },
    .{ .code = 0x7fffe2, .bits = 23 },
    .{ .code = 0x7fffe3, .bits = 23 },
    .{ .code = 0x7fffe4, .bits = 23 },
    .{ .code = 0x1fffdc, .bits = 21 },
    .{ .code = 0x3fffd8, .bits = 22 },
    .{ .code = 0x7fffe5, .bits = 23 },
    .{ .code = 0x3fffd9, .bits = 22 },
    .{ .code = 0x7fffe6, .bits = 23 },
    .{ .code = 0x7fffe7, .bits = 23 },
    .{ .code = 0xffffef, .bits = 24 },
    .{ .code = 0x3fffda, .bits = 22 },
    .{ .code = 0x1fffdd, .bits = 21 },
    .{ .code = 0xfffe9, .bits = 20 },
    .{ .code = 0x3fffdb, .bits = 22 },
    .{ .code = 0x3fffdc, .bits = 22 },
    .{ .code = 0x7fffe8, .bits = 23 },
    .{ .code = 0x7fffe9, .bits = 23 },
    .{ .code = 0x1fffde, .bits = 21 },
    .{ .code = 0x7fffea, .bits = 23 },
    .{ .code = 0x3fffdd, .bits = 22 },
    .{ .code = 0x3fffde, .bits = 22 },
    .{ .code = 0xfffff0, .bits = 24 },
    .{ .code = 0x1fffdf, .bits = 21 },
    .{ .code = 0x3fffdf, .bits = 22 },
    .{ .code = 0x7fffeb, .bits = 23 },
    .{ .code = 0x7fffec, .bits = 23 },
    .{ .code = 0x1fffe0, .bits = 21 },
    .{ .code = 0x1fffe1, .bits = 21 },
    .{ .code = 0x3fffe0, .bits = 22 },
    .{ .code = 0x1fffe2, .bits = 21 },
    .{ .code = 0x7fffed, .bits = 23 },
    .{ .code = 0x3fffe1, .bits = 22 },
    .{ .code = 0x7fffee, .bits = 23 },
    .{ .code = 0x7fffef, .bits = 23 },
    .{ .code = 0xfffea, .bits = 20 },
    .{ .code = 0x3fffe2, .bits = 22 },
    .{ .code = 0x3fffe3, .bits = 22 },
    .{ .code = 0x3fffe4, .bits = 22 },
    .{ .code = 0x7ffff0, .bits = 23 },
    .{ .code = 0x3fffe5, .bits = 22 },
    .{ .code = 0x3fffe6, .bits = 22 },
    .{ .code = 0x7ffff1, .bits = 23 },
    .{ .code = 0x3ffffe0, .bits = 26 },
    .{ .code = 0x3ffffe1, .bits = 26 },
    .{ .code = 0xfffeb, .bits = 20 },
    .{ .code = 0x7fff1, .bits = 19 },
    .{ .code = 0x3fffe7, .bits = 22 },
    .{ .code = 0x7ffff2, .bits = 23 },
    .{ .code = 0x3fffe8, .bits = 22 },
    .{ .code = 0x1ffffec, .bits = 25 },
    .{ .code = 0x3ffffe2, .bits = 26 },
    .{ .code = 0x3ffffe3, .bits = 26 },
    .{ .code = 0x3ffffe4, .bits = 26 },
    .{ .code = 0x7ffffde, .bits = 27 },
    .{ .code = 0x7ffffdf, .bits = 27 },
    .{ .code = 0x3ffffe5, .bits = 26 },
    .{ .code = 0xfffff1, .bits = 24 },
    .{ .code = 0x1ffffed, .bits = 25 },
    .{ .code = 0x7fff2, .bits = 19 },
    .{ .code = 0x1fffe3, .bits = 21 },
    .{ .code = 0x3ffffe6, .bits = 26 },
    .{ .code = 0x7ffffe0, .bits = 27 },
    .{ .code = 0x7ffffe1, .bits = 27 },
    .{ .code = 0x3ffffe7, .bits = 26 },
    .{ .code = 0x7ffffe2, .bits = 27 },
    .{ .code = 0xfffff2, .bits = 24 },
    .{ .code = 0x1fffe4, .bits = 21 },
    .{ .code = 0x1fffe5, .bits = 21 },
    .{ .code = 0x3ffffe8, .bits = 26 },
    .{ .code = 0x3ffffe9, .bits = 26 },
    .{ .code = 0xffffffd, .bits = 28 },
    .{ .code = 0x7ffffe3, .bits = 27 },
    .{ .code = 0x7ffffe4, .bits = 27 },
    .{ .code = 0x7ffffe5, .bits = 27 },
    .{ .code = 0xfffec, .bits = 20 },
    .{ .code = 0xfffff3, .bits = 24 },
    .{ .code = 0xfffed, .bits = 20 },
    .{ .code = 0x1fffe6, .bits = 21 },
    .{ .code = 0x3fffe9, .bits = 22 },
    .{ .code = 0x1fffe7, .bits = 21 },
    .{ .code = 0x1fffe8, .bits = 21 },
    .{ .code = 0x7ffff3, .bits = 23 },
    .{ .code = 0x3fffea, .bits = 22 },
    .{ .code = 0x3fffeb, .bits = 22 },
    .{ .code = 0x1ffffee, .bits = 25 },
    .{ .code = 0x1ffffef, .bits = 25 },
    .{ .code = 0xfffff4, .bits = 24 },
    .{ .code = 0xfffff5, .bits = 24 },
    .{ .code = 0x3ffffea, .bits = 26 },
    .{ .code = 0x7ffff4, .bits = 23 },
    .{ .code = 0x3ffffeb, .bits = 26 },
    .{ .code = 0x7ffffe6, .bits = 27 },
    .{ .code = 0x3ffffec, .bits = 26 },
    .{ .code = 0x3ffffed, .bits = 26 },
    .{ .code = 0x7ffffe7, .bits = 27 },
    .{ .code = 0x7ffffe8, .bits = 27 },
    .{ .code = 0x7ffffe9, .bits = 27 },
    .{ .code = 0x7ffffea, .bits = 27 },
    .{ .code = 0x7ffffeb, .bits = 27 },
    .{ .code = 0xffffffe, .bits = 28 },
    .{ .code = 0x7ffffec, .bits = 27 },
    .{ .code = 0x7ffffed, .bits = 27 },
    .{ .code = 0x7ffffee, .bits = 27 },
    .{ .code = 0x7ffffef, .bits = 27 },
    .{ .code = 0x7fffff0, .bits = 27 },
    .{ .code = 0x3ffffee, .bits = 26 },
    .{ .code = 0x3fffffff, .bits = 30 },
};

/// Appends the encoding of `headers` to `out`: each a literal header field
/// without indexing, its name and value as plain (not Huffman) strings.
pub fn encode(out: *std.array_list.Managed(u8), headers: []const Header) !void {
    for (headers) |h| {
        try out.append(0x00);
        try encodeInt(out, 0, 7, h.name.len);
        try out.appendSlice(h.name);
        try encodeInt(out, 0, 7, h.value.len);
        try out.appendSlice(h.value);
    }
}

fn encodeInt(out: *std.array_list.Managed(u8), first: u8, comptime prefix: u4, v: usize) !void {
    const max: usize = (1 << prefix) - 1;
    if (v < max) return out.append(first | @as(u8, @intCast(v)));
    try out.append(first | @as(u8, @intCast(max)));
    try varint.write(out, v - max);
}

/// A connection's decoding state: its dynamic table, newest entry first, sized as
/// the RFC counts (name + value + 32 bytes an entry), within the size the server
/// last set (at most the 4096 this client allows).
pub const Decoder = struct {
    gpa: std.mem.Allocator,
    table: std.array_list.Managed(Header),
    size: usize = 0,
    max: usize = 4096,

    pub fn init(gpa: std.mem.Allocator) Decoder {
        return .{ .gpa = gpa, .table = .init(gpa) };
    }

    pub fn deinit(self: *Decoder) void {
        for (self.table.items) |h| self.free(h);
        self.table.deinit();
    }

    fn free(self: *Decoder, h: Header) void {
        self.gpa.free(h.name);
        self.gpa.free(h.value);
    }

    fn evictTo(self: *Decoder, limit: usize) void {
        while (self.size > limit) {
            const h = self.table.pop().?;
            self.size -= fieldSize(h);
            self.free(h);
        }
    }

    fn add(self: *Decoder, h: Header) !void {
        const n = fieldSize(h);
        if (n > self.max) {
            self.evictTo(0);
            return;
        }
        self.evictTo(self.max - n);
        const owned = Header{ .name = try self.gpa.dupe(u8, h.name), .value = try self.gpa.dupe(u8, h.value) };
        errdefer self.free(owned);
        try self.table.insert(0, owned);
        self.size += n;
    }

    fn at(self: *const Decoder, index: usize) Error!Header {
        if (index == 0) return Error.CompressionError;
        if (index <= static_table.len) return .{ .name = static_table[index - 1][0], .value = static_table[index - 1][1] };
        const d = index - static_table.len - 1;
        if (d >= self.table.items.len) return Error.CompressionError;
        return self.table.items[d];
    }

    /// The fields of header block `block`, their bytes in `arena`; a list past
    /// `max_list` is `HeaderListTooLarge`, refused at the field that crosses it, an
    /// indexed one before it is copied.
    pub fn decode(self: *Decoder, arena: std.mem.Allocator, block: []const u8) Error![]Header {
        var out = std.array_list.Managed(Header).init(arena);
        var c = Cursor{ .r = .{ .p = block } };
        var total: usize = 0;
        while (c.r.left() > 0) {
            const b = block[c.r.i];
            if (b & 0x80 != 0) {
                const h = try self.at(try c.int(7));
                try countField(&total, h);
                try out.append(.{ .name = try arena.dupe(u8, h.name), .value = try arena.dupe(u8, h.value) });
            } else if (b & 0xc0 == 0x40) {
                const h = try self.literal(arena, &c, 6);
                try countField(&total, h);
                try self.add(h);
                try out.append(h);
            } else if (b & 0xe0 == 0x20) {
                const m = try c.int(5);
                if (m > 4096) return Error.CompressionError;
                self.max = m;
                self.evictTo(m);
            } else {
                const h = try self.literal(arena, &c, 4);
                try countField(&total, h);
                try out.append(h);
            }
        }
        return out.items;
    }

    fn countField(total: *usize, h: Header) Error!void {
        total.* += fieldSize(h);
        if (total.* > max_list) return Error.HeaderListTooLarge;
    }

    fn literal(self: *Decoder, arena: std.mem.Allocator, c: *Cursor, comptime prefix: u4) Error!Header {
        const index = try c.int(prefix);
        const name = if (index == 0) try c.string(arena) else try arena.dupe(u8, (try self.at(index)).name);
        return .{ .name = name, .value = try c.string(arena) };
    }
};

const Cursor = struct {
    r: base.Reader(.big, Error.CompressionError),

    fn int(self: *Cursor, comptime prefix: u4) Error!usize {
        const max: usize = (1 << prefix) - 1;
        const v: usize = (try self.r.int(u8)) & max;
        if (v < max) return v;
        const more = varint.read(self.r.p, &self.r.i) catch return Error.CompressionError;
        if (more > 1 << 28) return Error.CompressionError;
        return v + @as(usize, @intCast(more));
    }

    fn string(self: *Cursor, arena: std.mem.Allocator) Error![]const u8 {
        if (self.r.left() == 0) return Error.CompressionError;
        const huff = self.r.p[self.r.i] & 0x80 != 0;
        const raw = try self.r.bytes(try self.int(7));
        return if (huff) huffmanDecode(arena, raw) else arena.dupe(u8, raw);
    }
};

/// The bytes Huffman code `in` stands for. The padding after the last code must be
/// fewer than eight bits, all ones (the start of end-of-string), as the RFC asks.
fn huffmanDecode(arena: std.mem.Allocator, in: []const u8) Error![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    var acc: u32 = 0;
    var len: u6 = 0;
    for (in) |byte| {
        var bit: u4 = 8;
        while (bit > 0) {
            bit -= 1;
            acc = (acc << 1) | ((byte >> @intCast(bit)) & 1);
            len += 1;
            if (len > 30) return Error.CompressionError;
            if (symbolOf(acc, len)) |sym| {
                if (sym == 256) return Error.CompressionError;
                try out.append(@intCast(sym));
                acc = 0;
                len = 0;
            }
        }
    }
    if (len > 7 or acc != (@as(u32, 1) << @as(u5, @intCast(len))) - 1) return Error.CompressionError;
    return out.items;
}

fn symbolOf(code: u32, bits: u6) ?u16 {
    if (bits < 5) return null;
    for (huffman, 0..) |h, i| if (h.bits == bits and h.code == code) return @intCast(i);
    return null;
}

test "hpack: RFC 7541 C.4 requests decode with Huffman strings and the dynamic table" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    var d = Decoder.init(gpa);
    defer d.deinit();
    const r1 = [_]u8{ 0x82, 0x86, 0x84, 0x41, 0x8c, 0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff };
    const h1 = try d.decode(ar.allocator(), &r1);
    try std.testing.expectEqualStrings(":authority", h1[3].name);
    try std.testing.expectEqualStrings("www.example.com", h1[3].value);
    const r2 = [_]u8{ 0x82, 0x86, 0x84, 0xbe, 0x58, 0x86, 0xa8, 0xeb, 0x10, 0x64, 0x9c, 0xbf };
    const h2 = try d.decode(ar.allocator(), &r2);
    try std.testing.expectEqualStrings("www.example.com", h2[3].value);
    try std.testing.expectEqualStrings("cache-control", h2[4].name);
    try std.testing.expectEqualStrings("no-cache", h2[4].value);
    try std.testing.expectEqual(@as(usize, 110), d.size);
}

test "hpack: what the encoder writes the decoder reads; a bad index or padding is refused" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    var out = std.array_list.Managed(u8).init(gpa);
    defer out.deinit();
    const long = "x" ** 300;
    try encode(&out, &.{ .{ .name = ":path", .value = "/arrow.flight.protocol.FlightService/DoGet" }, .{ .name = "authorization", .value = long } });
    var d = Decoder.init(gpa);
    defer d.deinit();
    const hs = try d.decode(ar.allocator(), out.items);
    try std.testing.expectEqualStrings("/arrow.flight.protocol.FlightService/DoGet", hs[0].value);
    try std.testing.expectEqualStrings(long, hs[1].value);
    try std.testing.expectError(Error.CompressionError, d.decode(ar.allocator(), &.{ 0xff, 0x7f }));
    try std.testing.expectError(Error.CompressionError, huffmanDecode(ar.allocator(), &.{ 0xf1, 0x00 }));
}

test "hpack: a block indexing one large table entry over and over stops at max_list, not at what it expands to" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    var block = std.array_list.Managed(u8).init(gpa);
    defer block.deinit();
    const big = "v" ** 4000;
    try block.appendSlice(&.{ 0x40, 0x01, 'k', 0x7f });
    try varint.write(&block, big.len - 0x7f);
    try block.appendSlice(big);
    const head = block.items.len;
    try block.appendNTimes(0xbe, 100);
    var d = Decoder.init(gpa);
    defer d.deinit();
    try std.testing.expectError(Error.HeaderListTooLarge, d.decode(ar.allocator(), block.items));
    const most = max_list / fieldSize(.{ .name = "k", .value = big });
    var e = Decoder.init(gpa);
    defer e.deinit();
    try std.testing.expectEqual(most, (try e.decode(ar.allocator(), block.items[0 .. head + most - 1])).len);
}
