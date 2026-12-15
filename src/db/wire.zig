//! The socket half every SQL driver (postgres, mysql, tds) shares: the stream and
//! its 64 KB buffers, the optional TLS session, the current message body, and the
//! server's last error. A driver embeds one `Conn` as `wire` and keeps only its
//! framing and auth. `Reader` is the bounds-checked cursor their message parsers
//! walk a received body with.
//!
//! The socket buffers matter: unbuffered, every backend message costs two recv
//! syscalls (header and body), about two per row, which caps throughput.
//!
//! TLS rides over a carrier: the raw socket for postgres and mysql, a shim that
//! wraps the handshake in PRELOGIN packets for tds. A flush goes TLS, then the
//! carrier, then the socket, so bytes buffered at any layer leave together.
//!
//! Login runs under the connection's `connect_timeout`: a driver's `connect` passes
//! any failure through `loginFailed`, which names a fired deadline with the host and
//! the phase, then calls `sessionUp` to swap it for the `query_timeout` (none by default).
//! A query or fetch that outlives that deadline leaves `last_error` naming the host
//! (`queryFailed`), which the read and load messages carry.

const std = @import("std");
const sql = @import("sql.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("../net/conn.zig");
const msgfmt = @import("../base/msgfmt.zig");

const SOCK_BUF = 64 * 1024;

/// The most one message a driver buffers whole may claim, 1 GiB: a longer length
/// is taken for a corrupt reply and refused before any room is made for it.
pub const max_message: usize = 1 << 30;

pub const Conn = struct {
    gpa: std.mem.Allocator,
    stream: std.net.Stream,
    read_buf: [SOCK_BUF]u8 = undefined,
    write_buf: [SOCK_BUF]u8 = undefined,
    sr: std.net.Stream.Reader = undefined,
    sw: std.net.Stream.Writer = undefined,
    msg: std.array_list.Managed(u8),
    last_error: []const u8 = "",
    /// Whether the server said of `last_error` that the statement may simply run
    /// again: a deadlock victim, a serialization failure, a lock wait that timed out.
    /// Nothing of the statement stayed, so a caller that sent it alone may resend it.
    last_rerun: bool = false,
    /// Whether the server said with `last_error` that it is ending the connection (an
    /// administrator's kill, a shutdown, an idle timeout): what failed on it is a
    /// network failure, `ServerClosedConnection`, not the statement's.
    last_gone: bool = false,
    tls: ?*sql.TlsState = null,
    carrier: *std.Io.Writer = undefined,
    timeouts: netconn.Timeouts = .{},
    phase: []const u8 = "login",
    peer: netconn.ThreadNote(288) = .{},

    /// A heap `T` whose `wire` is connected to `host:port`, its login deadline set;
    /// every other field of `T` takes its default. Built in place: the readers point
    /// into the buffers.
    pub fn dial(comptime T: type, gpa: std.mem.Allocator, host: []const u8, port: u16, to: netconn.Timeouts) !*T {
        const stream = try netconn.dial(gpa, host, port, to.dialOpts());
        errdefer stream.close();
        const self = try gpa.create(T);
        self.* = .{ .wire = .{ .gpa = gpa, .stream = stream, .msg = .init(gpa), .timeouts = to } };
        self.wire.peer.print("{s}:{d}", .{ host, port });
        self.wire.sr = .init(stream, &self.wire.read_buf);
        self.wire.sw = .init(stream, &self.wire.write_buf);
        return self;
    }

    /// A login failure as the caller sees it: `ConnectionTimedOut`, naming `host:port`
    /// and the phase, when the login deadline fired, else `e`.
    pub fn loginFailed(self: *const Conn, e: anytype, host: []const u8, port: u16) (@TypeOf(e) || error{ConnectionTimedOut}) {
        return netconn.loginFailed(e, netconn.ioTimedOut(&self.sr, &self.sw), host, port, self.phase, self.timeouts.connect_s);
    }

    /// The session is up: the login deadline gives way to the query one.
    pub fn sessionUp(self: *Conn) void {
        self.timeouts.sessionUp(self.stream.handle);
    }

    /// `e` from a query or fetch; when the `query_timeout` deadline fired, `last_error`
    /// says so with the host, e.g. `db:5432: no reply within query_timeout (300 s)`.
    pub fn queryFailed(self: *Conn, e: anyerror) anyerror {
        if (self.timeouts.query_s > 0 and netconn.ioTimedOut(&self.sr, &self.sw))
            self.printError("{s}: no reply within query_timeout ({d} s)", .{ self.peer.get(), self.timeouts.query_s }) catch {};
        if (self.last_gone) return error.ServerClosedConnection;
        return e;
    }

    /// Frees what the wire holds and destroys `owner`, the struct it is embedded in.
    pub fn close(self: *Conn, owner: anytype) void {
        const gpa = self.gpa;
        if (self.last_error.len > 0) gpa.free(self.last_error);
        if (self.tls) |t| t.deinit(gpa);
        self.msg.deinit();
        self.stream.close();
        gpa.destroy(owner);
    }

    /// TLS straight over the socket, offering the `alpn` protocols (`sql.TlsState.start`).
    pub fn startTls(self: *Conn, host: []const u8, mode: sql.TlsMode, alpn: []const u8) !void {
        return self.startTlsOver(host, mode, alpn, self.sr.interface(), &self.sw.interface);
    }

    /// TLS over a carrier that itself writes to the socket.
    pub fn startTlsOver(self: *Conn, host: []const u8, mode: sql.TlsMode, alpn: []const u8, r: *std.Io.Reader, w: *std.Io.Writer) !void {
        const ts = try self.gpa.create(sql.TlsState);
        errdefer self.gpa.destroy(ts);
        self.phase = "TLS handshake";
        try ts.start(self.gpa, r, w, host, mode, alpn);
        self.phase = "login";
        self.carrier = w;
        self.tls = ts;
    }

    pub fn rd(self: *Conn) *std.Io.Reader {
        return if (self.tls) |t| &t.client.reader else self.sr.interface();
    }

    pub fn wr(self: *Conn) *std.Io.Writer {
        return if (self.tls) |t| &t.client.writer else &self.sw.interface;
    }

    pub fn flush(self: *Conn) !void {
        if (self.tls) |t| {
            try t.client.writer.flush();
            try self.carrier.flush();
        }
        try self.sw.interface.flush();
    }

    /// Stores `owned` as `last_error`, freeing the message it replaces.
    pub fn putError(self: *Conn, owned: []const u8) void {
        if (self.last_error.len > 0) self.gpa.free(self.last_error);
        self.last_error = owned;
        self.last_rerun = false;
        self.last_gone = false;
    }

    /// The server's error `msg`, as `rerun`, `gone` say of it.
    pub fn serverError(self: *Conn, msg: []const u8, how: struct { rerun: bool = false, gone: bool = false }) !void {
        try self.setError(msg);
        self.last_rerun = how.rerun;
        self.last_gone = how.gone;
    }

    /// `putError` with a copy of `msg`.
    pub fn setError(self: *Conn, msg: []const u8) !void {
        self.putError(try self.gpa.dupe(u8, msg));
    }

    /// `putError` with a formatted message.
    pub inline fn printError(self: *Conn, comptime fmt: []const u8, args: anytype) !void {
        return self.printErrorArgs(fmt, &msgfmt.list(fmt, &args));
    }

    fn printErrorArgs(self: *Conn, fmt: []const u8, args: msgfmt.Args) !void {
        @branchHint(.cold);
        self.putError(try msgfmt.allocRender(self.gpa, fmt, args));
    }
};

/// The bounds-checked body cursor, `base/cursor.zig`'s.
pub const Reader = @import("../base/cursor.zig").Reader;

test "the last error frees the message it replaces" {
    var c: Conn = .{ .gpa = std.testing.allocator, .stream = undefined, .msg = .init(std.testing.allocator) };
    defer c.msg.deinit();
    try c.setError("first");
    try c.setError("second");
    try c.printError("third {d}", .{3});
    try std.testing.expectEqualStrings("third 3", c.last_error);
    c.putError("");
}
