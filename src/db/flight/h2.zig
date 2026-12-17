//! gRPC over HTTP/2 (RFC 9113), as a client calling one method at a time on a
//! connection: Arrow Flight's `Handshake`, `GetFlightInfo` and `DoGet`. The
//! connection is HTTP/2 begun with prior knowledge: the preface and SETTINGS are
//! sent at once, without an HTTP/1.1 upgrade, over the socket (`h2c`, what a
//! `grpc://` location names) or over TLS (`grpc+tls://`), whose server must choose
//! HTTP/2 by ALPN (RFC 9113 3.2), as gRPC servers and the TLS fronts before them do.
//!
//! A call is one stream: HEADERS with the request headers (`:path` the method,
//! `content-type: application/grpc`, `te: trailers`), then the request message as
//! DATA, gRPC-framed (a flag byte, a big-endian length, the message), ending the
//! stream. The reply is HEADERS, DATA holding framed messages (one may span frames,
//! a frame may hold several), then trailing HEADERS with `grpc-status`; a reply with
//! no messages may carry its status in its only HEADERS. A status other than 0 is
//! the call's error, its `grpc-message` kept as the connection's `last_error`.
//!
//! Flow control: the client offers 16 MiB windows (the connection's raised from
//! the protocol's 64 KiB at once) and hands back what it has read in WINDOW_UPDATE
//! frames each time half a window is consumed, so a long DoGet never stalls. The
//! server's SETTINGS are acknowledged and its largest frame size kept for what the
//! client sends; a PING is answered; GOAWAY or RST_STREAM end the call with an error.
//! Everything received is checked before use: a frame larger than the client allows,
//! a header block HPACK cannot decode, a message length past the end is
//! `FlightProtocol`. A header block past `max_block`, headers past the
//! `hpack.max_list` the client announces (SETTINGS_MAX_HEADER_LIST_SIZE), and a
//! message claiming past `wire.max_message` fail the call before room is made for
//! them.

const std = @import("std");
const wire = @import("../wire.zig");
const sql = @import("../sql.zig");
const netconn = @import("../../net/conn.zig");
const hpack = @import("hpack.zig");
const percent = @import("../../base/percent.zig");

pub const Error = error{FlightProtocol};

const preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// The largest frame this client accepts (SETTINGS_MAX_FRAME_SIZE): large frames
/// keep a bulk DoGet's per-frame cost low.
const max_frame: u32 = 1 << 20;
/// The window offered for a stream and the connection.
const window: u32 = 16 << 20;
/// The most a header block may run to over its HEADERS and CONTINUATION frames.
const max_block: usize = 64 << 10;
/// The most frames a header block may span: 64 KiB is 4 frames of the default
/// 16 KiB, so a server sending empty CONTINUATIONs cannot hold the call forever.
const max_block_frames = 64;

const FrameType = enum(u8) { data = 0, headers = 1, priority = 2, rst_stream = 3, settings = 4, push_promise = 5, ping = 6, goaway = 7, window_update = 8, continuation = 9, _ };

/// A frame's 9-byte header: its payload's length, type, flags and stream.
fn frameHead(t: FrameType, flags: u8, stream: u32, len: usize) [9]u8 {
    var h: [9]u8 = undefined;
    std.mem.writeInt(u24, h[0..3], @intCast(len), .big);
    h[3] = @intFromEnum(t);
    h[4] = flags;
    std.mem.writeInt(u32, h[5..9], stream & 0x7fffffff, .big);
    return h;
}

const flag_end_stream: u8 = 0x1;
const flag_ack: u8 = 0x1;
const flag_end_headers: u8 = 0x4;
const flag_padded: u8 = 0x8;
const flag_priority: u8 = 0x20;

pub const Conn = struct {
    wire: wire.Conn,
    hp: hpack.Decoder = undefined,
    authority: []const u8 = "",
    next_id: u32 = 1,
    peer_frame: u32 = 16384,
    frame: []u8 = &.{},
    /// Bytes read on the connection not yet handed back in a WINDOW_UPDATE.
    unacked: u32 = 0,
    /// A frame read or a request write failed partway, a header block went
    /// undecoded, or the server sent GOAWAY, so the byte stream or the HPACK table no
    /// longer matches the server's (RFC 7540 4.3, 6.8): no further call starts on it.
    spent: bool = false,

    /// An HTTP/2 connection to `host:port`, its preface and settings sent; over TLS
    /// verified as `tls` says unless it is `off`, a handshake past the login
    /// deadline failing as `wire.Conn.loginFailed` names it.
    pub fn open(gpa: std.mem.Allocator, host: []const u8, port: u16, to: netconn.Timeouts, tls: sql.TlsMode) !*Conn {
        const self = try wire.Conn.dial(Conn, gpa, host, port, to);
        errdefer self.wire.close(self);
        if (tls != .off) self.startTls(host, port, tls) catch |e| return self.wire.loginFailed(e, host, port);
        self.hp = hpack.Decoder.init(gpa);
        errdefer self.hp.deinit();
        self.frame = try gpa.alloc(u8, max_frame);
        errdefer gpa.free(self.frame);
        self.authority = try std.fmt.allocPrint(gpa, "{s}:{d}", .{ host, port });
        errdefer gpa.free(self.authority);
        const w = self.wire.wr();
        self.wire.phase = "HTTP/2 preface";
        try w.writeAll(preface);
        var settings: [24]u8 = undefined;
        putSetting(settings[0..6], 0x2, 0);
        putSetting(settings[6..12], 0x4, window);
        putSetting(settings[12..18], 0x5, max_frame);
        putSetting(settings[18..24], 0x6, hpack.max_list);
        try self.writeFrame(.settings, 0, 0, &settings);
        try self.windowUpdate(0, window - 65535);
        try self.wire.flush();
        self.wire.phase = "login";
        return self;
    }

    /// TLS offering only HTTP/2 by ALPN. A server that chooses no protocol, or
    /// refuses the offer with the `no_application_protocol` alert, is refused: gRPC
    /// needs HTTP/2, and a server without ALPN would read the preface as HTTP/1.1.
    fn startTls(self: *Conn, host: []const u8, port: u16, mode: sql.TlsMode) !void {
        self.wire.startTls(host, mode, "\x02h2") catch |e| {
            if (e == error.TlsAlertNoApplicationProtocol) return noHttp2(host, port);
            return e;
        };
        if (!std.mem.eql(u8, self.wire.tls.?.client.alpn, "h2")) return noHttp2(host, port);
    }

    /// `FlightProtocol`, its note naming a TLS server that does not serve HTTP/2.
    fn noHttp2(host: []const u8, port: u16) Error {
        netconn.explainf(Error.FlightProtocol, "{s}:{d} took TLS but did not choose HTTP/2 by ALPN (`h2`), which gRPC over TLS needs: point `arrow_flight_port` at a Flight server, or at a TLS front that serves gRPC over HTTP/2 (nginx: `listen ... ssl` with `http2 on`)", .{ host, port });
        return Error.FlightProtocol;
    }

    pub fn close(self: *Conn) void {
        const gpa = self.wire.gpa;
        self.hp.deinit();
        gpa.free(self.frame);
        gpa.free(self.authority);
        self.wire.close(self);
    }

    fn putSetting(out: *[6]u8, id: u16, v: u32) void {
        std.mem.writeInt(u16, out[0..2], id, .big);
        std.mem.writeInt(u32, out[2..6], v, .big);
    }

    fn writeFrame(self: *Conn, t: FrameType, flags: u8, stream: u32, payload: []const u8) !void {
        const h = frameHead(t, flags, stream, payload.len);
        const w = self.wire.wr();
        try w.writeAll(&h);
        try w.writeAll(payload);
    }

    fn windowUpdate(self: *Conn, stream: u32, n: u32) !void {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, n & 0x7fffffff, .big);
        try self.writeFrame(.window_update, 0, stream, &b);
    }

    const Frame = struct { t: FrameType, flags: u8, stream: u32, payload: []const u8 };

    /// The next frame, its payload in `self.frame` until the next read.
    fn readFrame(self: *Conn) !Frame {
        errdefer self.spent = true;
        const r = self.wire.rd();
        var h: [9]u8 = undefined;
        try r.readSliceAll(&h);
        const len = std.mem.readInt(u24, h[0..3], .big);
        if (len > max_frame) return Error.FlightProtocol;
        const payload = self.frame[0..len];
        try r.readSliceAll(payload);
        return .{ .t = @enumFromInt(h[3]), .flags = h[4], .stream = std.mem.readInt(u32, h[5..9], .big) & 0x7fffffff, .payload = payload };
    }

    /// Deals with a frame addressed to the connection, not a stream: settings are
    /// kept and acknowledged, a ping answered, GOAWAY an error.
    fn control(self: *Conn, f: Frame) !void {
        switch (f.t) {
            .settings => {
                if (f.flags & flag_ack != 0) return;
                if (f.payload.len % 6 != 0) return Error.FlightProtocol;
                var i: usize = 0;
                while (i < f.payload.len) : (i += 6) {
                    const id = std.mem.readInt(u16, f.payload[i..][0..2], .big);
                    const v = std.mem.readInt(u32, f.payload[i + 2 ..][0..4], .big);
                    if (id == 0x5) self.peer_frame = @max(16384, @min(v, max_frame));
                }
                try self.writeFrame(.settings, flag_ack, 0, &.{});
                try self.wire.flush();
            },
            .ping => {
                if (f.flags & flag_ack != 0 or f.payload.len != 8) return;
                var p: [8]u8 = undefined;
                @memcpy(&p, f.payload);
                try self.writeFrame(.ping, flag_ack, 0, &p);
                try self.wire.flush();
            },
            .goaway => {
                self.spent = true;
                const code = if (f.payload.len >= 8) std.mem.readInt(u32, f.payload[4..8], .big) else 0;
                const debug = if (f.payload.len > 8) f.payload[8..] else "";
                try self.wire.printError("{s}: the server ended the HTTP/2 connection (GOAWAY, code {d}){s}{s}", .{ self.authority, code, if (debug.len > 0) ": " else "", debug });
                return error.ServerClosedConnection;
            },
            else => {},
        }
    }

    /// The fields of the header block HEADERS frame `f` opens, with its CONTINUATIONs,
    /// decoded into `arena`. A block on a stream no call reads is decoded too, since
    /// the HPACK table follows every block in order (RFC 7541 2.2); one that cannot be
    /// leaves the connection spent.
    fn headerBlock(self: *Conn, f: Frame, arena: std.mem.Allocator) ![]Header {
        errdefer self.spent = true;
        var block = std.array_list.Managed(u8).init(self.wire.gpa);
        defer block.deinit();
        var part = try Call.unpad(f);
        if (f.flags & flag_priority != 0) {
            if (part.len < 5) return Error.FlightProtocol;
            part = part[5..];
        }
        var end_headers = f.flags & flag_end_headers != 0;
        var frames: usize = 1;
        while (true) : (frames += 1) {
            if (part.len > max_block - block.items.len) return self.fail("the server sent a header block past 64 KiB", .{});
            try block.appendSlice(part);
            if (end_headers) break;
            if (frames == max_block_frames) return self.fail("the server sent a header block in more than {d} frames", .{max_block_frames});
            const k = try self.readFrame();
            if (k.t != .continuation or k.stream != f.stream) return Error.FlightProtocol;
            part = k.payload;
            end_headers = k.flags & flag_end_headers != 0;
        }
        return self.hp.decode(arena, block.items) catch |e| switch (e) {
            error.HeaderListTooLarge => self.fail("the server sent headers past the 256 KiB this client announced", .{}),
            else => Error.FlightProtocol,
        };
    }

    fn fail(self: *Conn, comptime fmt: []const u8, args: anytype) anyerror {
        try self.wire.printError("{s}: " ++ fmt, .{self.authority} ++ args);
        return error.FlightQueryFailed;
    }
};

/// A header the call sends besides the ones every gRPC request carries.
pub const Header = hpack.Header;

/// One gRPC call: a stream on `conn`, its reply read message by message.
pub const Call = struct {
    conn: *Conn,
    id: u32,
    gpa: std.mem.Allocator,
    /// The reply's headers and trailers, in the order received.
    headers: std.array_list.Managed(Header),
    hdr_arena: std.heap.ArenaAllocator,
    /// Received message bytes not yet handed out, from `at`.
    pending: std.array_list.Managed(u8),
    at: usize = 0,
    /// The stream's bytes read and not yet handed back.
    unacked: u32 = 0,
    /// The `hpack.fieldSize`s of every header and trailer received.
    hdr_size: usize = 0,
    ended: bool = false,
    status: ?u32 = null,

    /// Calls `method` (`/package.Service/Method`) with request message `msg`.
    pub fn start(conn: *Conn, method: []const u8, extra: []const Header, msg: []const u8) !*Call {
        if (conn.spent) {
            try conn.wire.printError("{s}: an earlier reply on this HTTP/2 connection failed partway, so it takes no further call", .{conn.authority});
            return error.FlightQueryFailed;
        }
        const gpa = conn.wire.gpa;
        const self = try gpa.create(Call);
        errdefer gpa.destroy(self);
        self.* = .{ .conn = conn, .id = conn.next_id, .gpa = gpa, .headers = .init(gpa), .hdr_arena = .init(gpa), .pending = .init(gpa) };
        errdefer self.free();
        conn.next_id += 2;
        var block = std.array_list.Managed(u8).init(gpa);
        defer block.deinit();
        try hpack.encode(&block, &.{
            .{ .name = ":method", .value = "POST" },
            .{ .name = ":scheme", .value = if (conn.wire.tls != null) "https" else "http" },
            .{ .name = ":path", .value = method },
            .{ .name = ":authority", .value = conn.authority },
            .{ .name = "content-type", .value = "application/grpc" },
            .{ .name = "te", .value = "trailers" },
            .{ .name = "user-agent", .value = "basalt" },
        });
        try hpack.encode(&block, extra);
        errdefer conn.spent = true;
        var rest = block.items;
        var first = true;
        while (true) {
            const n = @min(rest.len, conn.peer_frame);
            const last = n == rest.len;
            try conn.writeFrame(if (first) .headers else .continuation, if (last) flag_end_headers else 0, self.id, rest[0..n]);
            rest = rest[n..];
            first = false;
            if (last) break;
        }
        var framed = try gpa.alloc(u8, 5 + msg.len);
        defer gpa.free(framed);
        framed[0] = 0;
        std.mem.writeInt(u32, framed[1..5], @intCast(msg.len), .big);
        @memcpy(framed[5..], msg);
        var body: []const u8 = framed;
        while (true) {
            const n = @min(body.len, conn.peer_frame);
            const last = n == body.len;
            try conn.writeFrame(.data, if (last) flag_end_stream else 0, self.id, body[0..n]);
            body = body[n..];
            if (last) break;
        }
        try conn.wire.flush();
        return self;
    }

    fn free(self: *Call) void {
        self.headers.deinit();
        self.hdr_arena.deinit();
        self.pending.deinit();
    }

    /// Ends the call; one not read to its end leaves the connection to be closed.
    pub fn finish(self: *Call) void {
        const gpa = self.gpa;
        self.free();
        gpa.destroy(self);
    }

    /// The value of reply header or trailer `name`, the last one received.
    pub fn header(self: *const Call, name: []const u8) ?[]const u8 {
        var i = self.headers.items.len;
        while (i > 0) {
            i -= 1;
            if (std.ascii.eqlIgnoreCase(self.headers.items[i].name, name)) return self.headers.items[i].value;
        }
        return null;
    }

    /// Every value of reply header `name`.
    pub fn headerValues(self: *const Call, arena: std.mem.Allocator, name: []const u8) ![]const []const u8 {
        var out = std.array_list.Managed([]const u8).init(arena);
        for (self.headers.items) |h| if (std.ascii.eqlIgnoreCase(h.name, name)) try out.append(h.value);
        return out.items;
    }

    /// The next reply message, valid until the next call; null when the reply ended,
    /// after its status said it succeeded.
    pub fn next(self: *Call) !?[]const u8 {
        while (true) {
            const have = self.pending.items.len - self.at;
            if (have >= 5) {
                const p = self.pending.items[self.at..];
                if (p[0] != 0) return self.fail("the server sent a compressed gRPC message, which basalt did not ask for", .{});
                const n = std.mem.readInt(u32, p[1..5], .big);
                if (n > wire.max_message) return self.fail("the server sent a gRPC message of {d} bytes, past the 1 GiB one message may hold", .{n});
                if (n <= have - 5) {
                    const msg = p[5..][0..n];
                    self.at += 5 + n;
                    return msg;
                }
            }
            if (self.ended) {
                if (have != 0) return Error.FlightProtocol;
                try self.checkStatus();
                return null;
            }
            if (self.at > 0 and self.at == self.pending.items.len) {
                self.pending.clearRetainingCapacity();
                self.at = 0;
            } else if (self.at > (1 << 20)) {
                const rest = self.pending.items.len - self.at;
                std.mem.copyForwards(u8, self.pending.items[0..rest], self.pending.items[self.at..]);
                self.pending.shrinkRetainingCapacity(rest);
                self.at = 0;
            }
            try self.pump();
        }
    }

    /// Reads one frame and does what it says for this call.
    fn pump(self: *Call) !void {
        const c = self.conn;
        const f = try c.readFrame();
        if (f.stream == 0) return c.control(f);
        if (f.stream != self.id) {
            switch (f.t) {
                .data => try self.credit(@intCast(f.payload.len), false),
                .headers => {
                    var scratch = std.heap.ArenaAllocator.init(self.gpa);
                    defer scratch.deinit();
                    _ = try c.headerBlock(f, scratch.allocator());
                },
                else => {},
            }
            return;
        }
        switch (f.t) {
            .data => {
                const body = try unpad(f);
                try self.pending.appendSlice(body);
                if (f.flags & flag_end_stream != 0) self.ended = true;
                try self.credit(@intCast(f.payload.len), !self.ended);
            },
            .headers => {
                const hs = try c.headerBlock(f, self.hdr_arena.allocator());
                for (hs) |h| self.hdr_size += hpack.fieldSize(h);
                if (self.hdr_size > hpack.max_list) return self.fail("the server sent headers past the 256 KiB this client announced", .{});
                try self.headers.appendSlice(hs);
                if (f.flags & flag_end_stream != 0) self.ended = true;
            },
            .rst_stream => {
                const code = if (f.payload.len >= 4) std.mem.readInt(u32, f.payload[0..4], .big) else 0;
                return self.fail("the server reset the call (RST_STREAM, code {d})", .{code});
            },
            else => {},
        }
    }

    fn unpad(f: Conn.Frame) ![]const u8 {
        if (f.flags & flag_padded == 0) return f.payload;
        if (f.payload.len < 1 or f.payload[0] >= f.payload.len) return Error.FlightProtocol;
        return f.payload[1 .. f.payload.len - f.payload[0]];
    }

    /// Counts `n` bytes read, handing them back to the connection's and (while it
    /// is open) the stream's window once half a window is due.
    fn credit(self: *Call, n: u32, stream_open: bool) !void {
        const c = self.conn;
        c.unacked += n;
        if (stream_open) self.unacked += n;
        var sent = false;
        if (c.unacked >= window / 2) {
            try c.windowUpdate(0, c.unacked);
            c.unacked = 0;
            sent = true;
        }
        if (stream_open and self.unacked >= window / 2) {
            try c.windowUpdate(self.id, self.unacked);
            self.unacked = 0;
            sent = true;
        }
        if (sent) try c.wire.flush();
    }

    fn checkStatus(self: *Call) !void {
        const s = self.header("grpc-status") orelse return self.fail("the reply ended without a gRPC status (HTTP status {s})", .{self.header(":status") orelse "none"});
        const code = std.fmt.parseInt(u32, s, 10) catch return Error.FlightProtocol;
        self.status = code;
        if (code == 0) return;
        const raw = self.header("grpc-message") orelse "";
        const msg = percent.decode(self.hdr_arena.allocator(), raw) catch raw;
        return self.fail("gRPC status {d} ({s}){s}{s}", .{ code, statusName(code), if (msg.len > 0) ": " else "", msg });
    }

    fn fail(self: *Call, comptime fmt: []const u8, args: anytype) anyerror {
        return self.conn.fail(fmt, args);
    }
};

fn statusName(code: u32) []const u8 {
    const names = [_][]const u8{ "OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED", "INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED" };
    return if (code < names.len) names[code] else "unknown";
}

/// A server for one connection: it reads the client's preface and SETTINGS into
/// `seen`, sends `reply` as it is, then reads until the client closes.
const ReplyServer = struct {
    fn serve(srv: *std.net.Server, reply: []const u8, seen: *[preface.len + 9 + 24]u8) void {
        const conn = srv.accept() catch return;
        defer conn.stream.close();
        _ = conn.stream.readAtLeast(seen, seen.len) catch return;
        conn.stream.writeAll(reply) catch return;
        var sink: [4096]u8 = undefined;
        while ((conn.stream.read(&sink) catch 0) > 0) {}
    }
};

test "h2: another stream's header block is decoded too, so a later block naming its table entry reads right; a GOAWAY spends the connection" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    const indexed = [_]u8{ 0x40, 11 } ++ "grpc-status".* ++ [_]u8{ 1, '0' };
    var reply = std.array_list.Managed(u8).init(a);
    try reply.appendSlice(&frameHead(.headers, flag_end_headers, 3, indexed.len));
    try reply.appendSlice(&indexed);
    try reply.appendSlice(&frameHead(.headers, flag_end_headers | flag_end_stream, 1, 1));
    try reply.append(0xBE);
    var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
    defer server.deinit();
    var seen: [preface.len + 9 + 24]u8 = undefined;
    const th = try std.Thread.spawn(.{}, ReplyServer.serve, .{ &server, reply.items, &seen });
    defer th.join();
    const c = try Conn.open(gpa, "127.0.0.1", server.listen_address.getPort(), .{}, .off);
    defer c.close();
    const call = try Call.start(c, "/x.Y/Z", &.{}, "m");
    defer call.finish();
    try std.testing.expect((try call.next()) == null);
    try std.testing.expectEqual(@as(?u32, 0), call.status);
    try std.testing.expect(!c.spent);
    const goaway = [_]u8{ 0, 0, 0, 1, 0, 0, 0, 0 };
    try std.testing.expectError(error.ServerClosedConnection, c.control(.{ .t = .goaway, .flags = 0, .stream = 0, .payload = &goaway }));
    try std.testing.expect(c.spent);
}

test "h2: bytes another stream sends are credited to the connection only, never to the call's own stream" {
    const gpa = std.testing.allocator;
    var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
    defer server.deinit();
    const c = try Conn.open(gpa, "127.0.0.1", server.listen_address.getPort(), .{}, .off);
    defer c.close();
    var call: Call = .{ .conn = c, .id = 1, .gpa = gpa, .headers = .init(gpa), .hdr_arena = .init(gpa), .pending = .init(gpa) };
    defer call.free();
    try call.credit(100, false);
    try std.testing.expectEqual(@as(u32, 100), c.unacked);
    try std.testing.expectEqual(@as(u32, 0), call.unacked);
    try call.credit(50, true);
    try std.testing.expectEqual(@as(u32, 50), call.unacked);
}

test "h2: a header block past 64 KiB and a gRPC message past 1 GiB fail the call before room is made for them; the client announces its header list size" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var block = std.array_list.Managed(u8).init(a);
    const pad = try a.alloc(u8, 80 << 10);
    @memset(pad, 'a');
    try hpack.encode(&block, &.{ .{ .name = "grpc-status", .value = "0" }, .{ .name = "x-pad", .value = pad } });
    var wide = std.array_list.Managed(u8).init(a);
    var rest = block.items;
    var first = true;
    while (rest.len > 0) {
        const n = @min(rest.len, 16 << 10);
        const flags: u8 = (if (first) flag_end_stream else 0) | (if (n == rest.len) flag_end_headers else 0);
        try wide.appendSlice(&frameHead(if (first) .headers else .continuation, flags, 1, n));
        try wide.appendSlice(rest[0..n]);
        rest = rest[n..];
        first = false;
    }
    var huge = std.array_list.Managed(u8).init(a);
    const claim = [_]u8{ 0, 0x40, 0, 0, 1 };
    try huge.appendSlice(&frameHead(.data, flag_end_stream, 1, claim.len));
    try huge.appendSlice(&claim);
    var status = std.array_list.Managed(u8).init(a);
    try hpack.encode(&status, &.{.{ .name = "grpc-status", .value = "0" }});
    var many = std.array_list.Managed(u8).init(a);
    try many.appendSlice(&frameHead(.headers, flag_end_stream, 1, status.items.len));
    try many.appendSlice(status.items);
    for (0..2000) |i| try many.appendSlice(&frameHead(.continuation, if (i == 1999) flag_end_headers else 0, 1, 0));
    const cases = [_]struct { reply: []const u8, says: []const u8, spent: bool }{
        .{ .reply = wide.items, .says = "a header block past 64 KiB", .spent = true },
        .{ .reply = huge.items, .says = "a gRPC message of 1073741825 bytes, past the 1 GiB", .spent = false },
        .{ .reply = many.items, .says = "a header block in more than 64 frames", .spent = true },
    };
    for (cases) |cs| {
        var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
        defer server.deinit();
        var seen: [preface.len + 9 + 24]u8 = undefined;
        const th = try std.Thread.spawn(.{}, ReplyServer.serve, .{ &server, cs.reply, &seen });
        defer th.join();
        const c = try Conn.open(gpa, "127.0.0.1", server.listen_address.getPort(), .{}, .off);
        defer c.close();
        const call = try Call.start(c, "/x.Y/Z", &.{}, "m");
        defer call.finish();
        try std.testing.expectError(error.FlightQueryFailed, call.next());
        try std.testing.expect(std.mem.indexOf(u8, c.wire.last_error, cs.says) != null);
        try std.testing.expectEqual(cs.spent, c.spent);
        if (cs.spent) try std.testing.expectError(error.FlightQueryFailed, Call.start(c, "/x.Y/Z", &.{}, "m"));
        const settings = seen[preface.len + 9 ..];
        try std.testing.expectEqual(@as(u16, 0x6), std.mem.readInt(u16, settings[18..20], .big));
        try std.testing.expectEqual(@as(u32, hpack.max_list), std.mem.readInt(u32, settings[20..24], .big));
    }
}

/// A connection with no socket for the fuzz harness: it reads `input` as all the
/// server sent, and what it writes is dropped.
fn memConn(gpa: std.mem.Allocator, input: []const u8) !*Conn {
    const c = try gpa.create(Conn);
    errdefer gpa.destroy(c);
    c.* = .{ .wire = .{ .gpa = gpa, .stream = .{ .handle = -1 }, .msg = .init(gpa) }, .authority = "fuzz:1" };
    c.wire.sr = .init(c.wire.stream, &c.wire.read_buf);
    c.wire.sr.file_reader.interface = .fixed(input);
    c.wire.sw = .init(c.wire.stream, &c.wire.write_buf);
    c.wire.sw.interface.vtable = &.{ .drain = sinkDrain };
    c.hp = hpack.Decoder.init(gpa);
    c.frame = try gpa.alloc(u8, max_frame);
    return c;
}

fn sinkDrain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
    w.end = 0;
    return std.Io.Writer.countSplat(data, splat);
}

fn freeMemConn(c: *Conn) void {
    const gpa = c.wire.gpa;
    c.hp.deinit();
    gpa.free(c.frame);
    c.wire.msg.deinit();
    if (c.wire.last_error.len > 0) gpa.free(c.wire.last_error);
    gpa.destroy(c);
}

/// Starts a call on a connection that reads `input` as the server's frames and
/// reads its reply to the end: every frame type, padding, priority, CONTINUATION,
/// HPACK, gRPC message framing, flow-control credit and the status trailers.
fn fuzzReply(_: void, input: []const u8) anyerror!void {
    const gpa = std.testing.allocator;
    const c = try memConn(gpa, input);
    defer freeMemConn(c);
    const call = try Call.start(c, "/x.Y/Z", &.{.{ .name = "authorization", .value = "Bearer t" }}, "m");
    defer call.finish();
    while (call.next() catch return) |_| {}
}

fn seedFrame(comptime t: FrameType, comptime flags: u8, comptime stream: u32, comptime payload: []const u8) []const u8 {
    const out = comptime frameHead(t, flags, stream, payload.len) ++ payload[0..payload.len].*;
    return &out;
}

const seed_head = "\x88\x0f\x10\x10application/grpc";
const seed_ok = "\x40\x0bgrpc-status\x010";
const seed_msg = "\x00\x00\x00\x00\x06\x12\x01m\xc2\x3e\x00";

const fuzzReply_corpus = [_][]const u8{
    seedFrame(.settings, 0, 0, "\x00\x05\x00\x00\x40\x00\x00\x04\x00\x01\x00\x00") ++
        seedFrame(.headers, flag_end_headers, 1, seed_head) ++
        seedFrame(.data, 0, 1, seed_msg ++ seed_msg[0..7]) ++
        seedFrame(.data, flag_padded, 1, "\x02" ++ seed_msg[7..] ++ "\x00\x00") ++
        seedFrame(.ping, 0, 0, "12345678") ++
        seedFrame(.headers, flag_end_headers | flag_end_stream, 1, seed_ok),
    seedFrame(.headers, flag_priority | flag_padded, 1, "\x01\x00\x00\x00\x03\x10" ++ seed_head[0..5] ++ "\x00") ++
        seedFrame(.continuation, flag_end_headers, 1, seed_head[5..]) ++
        seedFrame(.headers, flag_end_headers, 3, seed_ok) ++
        seedFrame(.data, flag_end_stream, 3, seed_msg) ++
        seedFrame(.window_update, 0, 0, "\x00\x00\x10\x00") ++
        seedFrame(.data, 0, 1, seed_msg) ++
        seedFrame(.headers, flag_end_headers | flag_end_stream, 1, "\xbe"),
    seedFrame(.headers, flag_end_headers | flag_end_stream, 1, seed_head ++ "\x40\x0bgrpc-status\x0213\x40\x0cgrpc-message\x05a%20b"),
    seedFrame(.headers, flag_end_headers, 1, seed_head) ++ seedFrame(.rst_stream, 0, 1, "\x00\x00\x00\x08"),
    seedFrame(.goaway, 0, 0, "\x00\x00\x00\x01\x00\x00\x00\x02bye"),
};

test "fuzz: h2 gRPC reply survives arbitrary bytes" {
    for (fuzzReply_corpus[0..2], [_]usize{ 2, 1 }) |seed, want| {
        const c = try memConn(std.testing.allocator, seed);
        defer freeMemConn(c);
        const call = try Call.start(c, "/x.Y/Z", &.{}, "m");
        defer call.finish();
        var got: usize = 0;
        while (try call.next()) |msg| : (got += 1) try std.testing.expectEqualStrings(seed_msg[5..], msg);
        try std.testing.expectEqual(want, got);
        try std.testing.expectEqual(@as(?u32, 0), call.status);
    }
    try std.testing.fuzz({}, fuzzReply, .{ .corpus = &fuzzReply_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzReply, &fuzzReply_corpus);
}
