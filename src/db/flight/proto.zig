//! The Protocol Buffers wire format, as much as Arrow Flight's messages use: a
//! message is a run of fields, each a key (`field number << 3 | wire type`) then a
//! varint, a fixed 32- or 64-bit value, or a length-delimited run of bytes (bytes,
//! text, or a nested message). `Writer` appends fields; `Reader` walks a received
//! message's fields in order, skipping those it is not asked for. A received message
//! is untrusted: every length is checked against what is left.

const std = @import("std");
const base = @import("../../base/cursor.zig");
const varint_ = @import("../../base/varint.zig");

pub const Error = error{ OutOfMemory, CorruptMessage };

pub const Wire = enum(u3) { varint = 0, fixed64 = 1, len = 2, fixed32 = 5, _ };

pub const Writer = struct {
    out: *std.array_list.Managed(u8),

    pub fn varint(self: Writer, v: u64) !void {
        try varint_.write(self.out, v);
    }

    fn key(self: Writer, field: u32, w: Wire) !void {
        try self.varint((@as(u64, field) << 3) | @intFromEnum(w));
    }

    /// A varint field: an integer, an enum, or a bool.
    pub fn uint(self: Writer, field: u32, v: u64) !void {
        try self.key(field, .varint);
        try self.varint(v);
    }

    /// A length-delimited field: bytes, text, or an encoded message.
    pub fn bytes(self: Writer, field: u32, b: []const u8) !void {
        try self.key(field, .len);
        try self.varint(b.len);
        try self.out.appendSlice(b);
    }
};

/// The encoding of a message built by `build(Writer)`, owned by `gpa`'s caller.
pub fn encode(gpa: std.mem.Allocator, ctx: anytype, comptime build: fn (@TypeOf(ctx), Writer) anyerror!void) ![]u8 {
    var out = std.array_list.Managed(u8).init(gpa);
    errdefer out.deinit();
    try build(ctx, .{ .out = &out });
    return out.toOwnedSlice();
}

pub const Field = struct {
    number: u32,
    wire: Wire,
    /// The value of a varint or fixed field.
    int: u64 = 0,
    /// The bytes of a length-delimited field.
    bytes: []const u8 = &.{},
};

pub const Reader = struct {
    r: base.Reader(.little, Error.CorruptMessage),

    pub fn init(buf: []const u8) Reader {
        return .{ .r = .{ .p = buf } };
    }

    fn varint(self: *Reader) Error!u64 {
        return varint_.read(self.r.p, &self.r.i) catch Error.CorruptMessage;
    }

    fn take(self: *Reader, n: u64) Error![]const u8 {
        return self.r.bytes(std.math.cast(usize, n) orelse return Error.CorruptMessage);
    }

    /// The next field, or null at the end of the message.
    pub fn next(self: *Reader) Error!?Field {
        if (self.r.left() == 0) return null;
        const k = try self.varint();
        const number = std.math.cast(u32, k >> 3) orelse return Error.CorruptMessage;
        if (number == 0) return Error.CorruptMessage;
        const w: Wire = @enumFromInt(@as(u3, @truncate(k)));
        return switch (w) {
            .varint => .{ .number = number, .wire = w, .int = try self.varint() },
            .fixed64 => .{ .number = number, .wire = w, .int = try self.r.int(u64) },
            .fixed32 => .{ .number = number, .wire = w, .int = try self.r.int(u32) },
            .len => .{ .number = number, .wire = w, .bytes = try self.take(try self.varint()) },
            else => Error.CorruptMessage,
        };
    }
};

test "proto: fields written are read back, varints across byte boundaries" {
    const gpa = std.testing.allocator;
    const Build = struct {
        fn f(_: void, w: Writer) !void {
            try w.uint(1, 150);
            try w.bytes(2, "testing");
            try w.uint(1000, std.math.maxInt(u64));
            try w.bytes(3, "");
        }
    };
    const msg = try encode(gpa, {}, Build.f);
    defer gpa.free(msg);
    try std.testing.expectEqualSlices(u8, &.{ 0x08, 0x96, 0x01 }, msg[0..3]);
    var r = Reader.init(msg);
    const a = (try r.next()).?;
    try std.testing.expectEqual(@as(u64, 150), a.int);
    const b = (try r.next()).?;
    try std.testing.expectEqualStrings("testing", b.bytes);
    const c = (try r.next()).?;
    try std.testing.expectEqual(@as(u32, 1000), c.number);
    try std.testing.expectEqual(@as(u64, std.math.maxInt(u64)), c.int);
    try std.testing.expectEqual(@as(usize, 0), (try r.next()).?.bytes.len);
    try std.testing.expect((try r.next()) == null);
}

test "proto: a length past the end or an endless varint is a corrupt message" {
    var r = Reader.init(&.{ 0x12, 0x05, 'a', 'b' });
    try std.testing.expectError(Error.CorruptMessage, r.next());
    var v = Reader.init(&.{ 0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff });
    try std.testing.expectError(Error.CorruptMessage, v.next());
}
