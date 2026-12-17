//! An Arrow Flight SQL client, for reading StarRocks and Doris: a query's rows come
//! back as Arrow record batches, served by the backends that hold them, rather than
//! as text rows relayed through the frontend over the MySQL protocol.
//!
//! A connection logs in to the frontend's Flight port with its first call, which
//! carries the user and password as HTTP Basic credentials, as the servers'
//! authentication middleware takes them on any call; the bearer token the reply's
//! `authorization` header hands back, and any cookies it sets, go with every later
//! call, to the frontend and to the backends alike; a server that hands back no
//! token leaves the Basic credentials, which go to the frontend alone. A query is
//! `GetFlightInfo` on a `CommandStatementQuery`; the `FlightInfo` lists endpoints,
//! each a ticket and the places that serve it (`grpc://host:port`,
//! `grpc+tls://host:port`, or none: the frontend itself). The rows are read endpoint
//! after endpoint by `DoGet`, each stream's `FlightData` messages
//! (an IPC message header and its body) handed to the Arrow IPC reader as they
//! arrive; a later endpoint's leading schema is stepped past.
//!
//! TLS follows the connection's `tls` as the MySQL path takes it: `require`
//! verifies the server's certificate and name (`sql.TlsState`), `insecure` only
//! encrypts. Under either the frontend is reached over TLS, and an endpoint naming
//! no place, the reused connection or the frontend's own address is read over that
//! connection; a `grpc+tls://` place gets a TLS connection of its own, and a
//! cleartext place elsewhere is refused, naming it, since the token and the rows
//! would cross it unencrypted. Under `off` a `grpc+tls://` place is still reached
//! over TLS, verified as `require` verifies.
//!
//! It is a `sql.Conn` like the MySQL driver's: reads go over Flight; a statement
//! that is no query (`exec`) goes to a MySQL connection to the same server, opened
//! the first time one is needed, as Flight SQL's updates are not what these servers
//! implement for DDL. The session's database is chosen with `USE` over Flight once
//! logged in.

const std = @import("std");
const sql = @import("../sql.zig");
const types = @import("../../lang/types.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const netconn = @import("../../net/conn.zig");
const arrow = @import("../../format/arrow/read.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const h2 = @import("h2.zig");
const proto = @import("proto.zig");
const mysql = @import("../mysql.zig");

const svc = "/arrow.flight.protocol.FlightService/";
const query_type = "type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery";

pub const Options = struct {
    host: []const u8,
    port: u16,
    user: []const u8,
    password: []const u8,
    database: []const u8 = "",
    timeouts: netconn.Timeouts = .{},
    /// The frontend's MySQL port, for the connection `exec` runs on.
    mysql_port: u16 = 0,
    /// TLS for the Flight connections and the MySQL one alike.
    tls: sql.TlsMode = .off,
};

/// `given` with its host, user, password and database copied into one buffer, `text`,
/// which the options then point into.
fn ownedOptions(gpa: std.mem.Allocator, given: Options) !struct { opts: Options, text: []u8 } {
    const text = try std.mem.concat(gpa, u8, &.{ given.host, given.user, given.password, given.database });
    var opts = given;
    var at: usize = 0;
    inline for (.{ "host", "user", "password", "database" }) |f| {
        const n = @field(given, f).len;
        @field(opts, f) = text[at..][0..n];
        at += n;
    }
    return .{ .opts = opts, .text = text };
}

pub const Conn = struct {
    gpa: std.mem.Allocator,
    opts: Options,
    fe: *h2.Conn,
    /// The `authorization` value later calls send, and the cookies, as one
    /// `cookie` header (`a=1; b=2`).
    auth: []const u8 = "",
    cookie: []const u8 = "",
    exec_conn: ?sql.Conn = null,
    last_error: []const u8 = "",
    err_buf: std.array_list.Managed(u8),
    busy: bool = false,
    /// `fe` was left mid-reply by a read that stopped early, or spent by a reply
    /// that failed partway, and could not be replaced (`renewFrontend`): it is only closed.
    broken: bool = false,
    /// The text `opts` points into, copied at connect (`ownedOptions`), as a pooled
    /// connection outlives the configuration that opened it; empty when `opts` is
    /// borrowed.
    opts_text: []u8 = &.{},

    /// Logged in to the frontend's Flight port, the session in `opts.database`; a
    /// failure leaves the server's words as the error's note (`netconn.explain`).
    pub fn connect(gpa: std.mem.Allocator, given: Options) !*Conn {
        netconn.clearNote();
        const own = try ownedOptions(gpa, given);
        const opts = own.opts;
        const fe = h2.Conn.open(gpa, opts.host, opts.port, opts.timeouts, opts.tls) catch |e| {
            gpa.free(own.text);
            return e;
        };
        const self = gpa.create(Conn) catch |e| {
            fe.close();
            gpa.free(own.text);
            return e;
        };
        self.* = .{ .gpa = gpa, .opts = opts, .opts_text = own.text, .fe = fe, .err_buf = .init(gpa) };
        errdefer self.close();
        self.login() catch |e| {
            const said = if (self.last_error.len > 0) self.last_error else self.fe.wire.last_error;
            if (said.len > 0) netconn.explain(e, said);
            return self.fe.wire.loginFailed(e, opts.host, opts.port);
        };
        self.fe.wire.sessionUp();
        return self;
    }

    /// Logs in with the first call: `USE` the database, else a `SELECT 1`.
    fn login(self: *Conn) !void {
        try self.basicAuth();
        self.fe.wire.phase = "Flight login";
        defer self.fe.wire.phase = "login";
        const first = if (self.opts.database.len > 0) try std.fmt.allocPrint(self.gpa, "USE `{s}`", .{self.opts.database}) else try self.gpa.dupe(u8, "SELECT 1");
        defer self.gpa.free(first);
        try self.statement(first);
    }

    /// Keeps the error a call left on `on` as the connection's own, then returns `e`.
    fn keep(self: *Conn, e: anyerror, on: *h2.Conn) anyerror {
        if (on.wire.last_error.len > 0) self.setError(on.wire.last_error);
        return e;
    }

    fn setError(self: *Conn, msg: []const u8) void {
        self.err_buf.clearRetainingCapacity();
        self.err_buf.appendSlice(msg) catch {};
        self.last_error = self.err_buf.items;
    }

    /// Keeps a formatted message as the connection's error, then returns `e`.
    fn refuse(self: *Conn, e: anyerror, comptime fmt: []const u8, args: anytype) anyerror {
        var buf: [1024]u8 = undefined;
        self.setError(msgfmt.clipPrint(&buf, fmt, args));
        return e;
    }

    pub fn close(self: *Conn) void {
        const gpa = self.gpa;
        if (self.exec_conn) |c| c.close();
        self.fe.close();
        if (self.auth.len > 0) gpa.free(self.auth);
        if (self.cookie.len > 0) gpa.free(self.cookie);
        if (self.opts_text.len > 0) gpa.free(self.opts_text);
        self.err_buf.deinit();
        gpa.destroy(self);
    }

    /// Basic credentials as the first call's `authorization`: the server's
    /// authentication middleware checks them on whatever call carries them and
    /// answers with the bearer token later calls send (`adopt`).
    fn basicAuth(self: *Conn) !void {
        const raw = try std.fmt.allocPrint(self.gpa, "{s}:{s}", .{ self.opts.user, self.opts.password });
        defer self.gpa.free(raw);
        const b64 = std.base64.standard.Encoder;
        const basic = try self.gpa.alloc(u8, 6 + b64.calcSize(raw.len));
        @memcpy(basic[0..6], "Basic ");
        _ = b64.encode(basic[6..], raw);
        self.auth = basic;
    }

    /// Takes the token and cookies a reply hands back for later calls.
    fn adopt(self: *Conn, call: *const h2.Call) !void {
        if (call.header("authorization")) |a| if (!std.mem.eql(u8, a, self.auth)) {
            const owned = try self.gpa.dupe(u8, a);
            if (self.auth.len > 0) self.gpa.free(self.auth);
            self.auth = owned;
        };
        try self.takeCookies(call);
    }

    fn takeCookies(self: *Conn, call: *const h2.Call) !void {
        var ar = std.heap.ArenaAllocator.init(self.gpa);
        defer ar.deinit();
        const sets = try call.headerValues(ar.allocator(), "set-cookie");
        if (sets.len == 0) return;
        var out = std.array_list.Managed(u8).init(self.gpa);
        errdefer out.deinit();
        for (sets) |s| {
            const pair = std.mem.trim(u8, s[0 .. std.mem.indexOfScalar(u8, s, ';') orelse s.len], " ");
            if (pair.len == 0) continue;
            if (out.items.len > 0) try out.appendSlice("; ");
            try out.appendSlice(pair);
        }
        if (self.cookie.len > 0) self.gpa.free(self.cookie);
        self.cookie = try out.toOwnedSlice();
    }

    /// The headers a call on `on` sends: the cookies, and the `authorization` on
    /// the frontend's connection. A place the server named gets it only as a bearer
    /// token, never as the Basic credentials, which would hand the password to
    /// whatever host the reply put there.
    fn creds(self: *const Conn, on: *const h2.Conn, buf: *[2]h2.Header) []const h2.Header {
        var n: usize = 0;
        if (self.auth.len > 0 and (on == self.fe or std.ascii.startsWithIgnoreCase(self.auth, "Bearer "))) {
            buf[n] = .{ .name = "authorization", .value = self.auth };
            n += 1;
        }
        if (self.cookie.len > 0) {
            buf[n] = .{ .name = "cookie", .value = self.cookie };
            n += 1;
        }
        return buf[0..n];
    }

    /// A new connection to the frontend in place of `fe`, which a read that stopped
    /// early left mid-reply; the login's token goes with every call, so it needs no
    /// login of its own. When none opens, `fe` stays as it is, `broken`.
    fn renewFrontend(self: *Conn) void {
        const fresh = h2.Conn.open(self.gpa, self.opts.host, self.opts.port, self.opts.timeouts, self.opts.tls) catch {
            self.broken = true;
            return;
        };
        fresh.wire.sessionUp();
        self.fe.close();
        self.fe = fresh;
    }

    /// Replaces `fe` when an earlier reply left it spent (`h2.Conn.spent`).
    fn freshFrontend(self: *Conn) void {
        if (!self.broken and self.fe.spent) self.renewFrontend();
    }

    /// `GetFlightInfo` for query `text`: the `FlightInfo` message, in `arena`.
    fn flightInfo(self: *Conn, arena: std.mem.Allocator, text: []const u8) ![]const u8 {
        self.freshFrontend();
        if (self.broken) {
            self.setError(try msgfmt.allocPrint(arena, "the Flight connection to {s}:{d} was left mid-reply by a read that stopped early or a reply that failed, and could not be reopened; run the query again", .{ self.opts.host, self.opts.port }));
            return error.ServerClosedConnection;
        }
        const desc = try descriptor(arena, text);
        var hb: [2]h2.Header = undefined;
        const call = try h2.Call.start(self.fe, svc ++ "GetFlightInfo", self.creds(self.fe, &hb), desc);
        defer call.finish();
        var info: []const u8 = "";
        while (try call.next()) |m| info = try arena.dupe(u8, m);
        try self.adopt(call);
        return info;
    }

    /// Runs `text` and reads its rows to the end, for a statement such as `USE`.
    fn statement(self: *Conn, text: []const u8) !void {
        var ar = std.heap.ArenaAllocator.init(self.gpa);
        defer ar.deinit();
        const info = try self.flightInfo(ar.allocator(), text);
        const eps = try endpoints(ar.allocator(), info);
        for (eps) |ep| {
            const on = try self.dataConn(ep, null);
            defer if (on != self.fe) on.close();
            var hb: [2]h2.Header = undefined;
            const call = h2.Call.start(on, svc ++ "DoGet", self.creds(on, &hb), ep.ticket) catch |e| return self.keep(e, on);
            defer call.finish();
            while (call.next() catch |e| return self.keep(e, on)) |_| {}
        }
    }

    /// The connection that serves endpoint `ep`: the frontend when it names no place,
    /// asks to reuse this connection, or names the frontend's own address; `reuse`
    /// when that is already open to the place; else a new one, as `Place.mode` says.
    /// A place asking for TLS is never served by a cleartext connection, and one in
    /// cleartext is refused under `tls`, naming it: the token and the rows would
    /// cross it unencrypted.
    fn dataConn(self: *Conn, ep: Endpoint, reuse: ?*h2.Conn) !*h2.Conn {
        const loc = ep.location orelse return self.fe;
        if (std.mem.startsWith(u8, loc, "arrow-flight-reuse-connection:")) return self.fe;
        const p = try Place.parse(loc) orelse return self.refuse(error.FlightQueryFailed, "the server serves rows at `{s}`, which basalt cannot reach: it reads `grpc://`, `grpc+tcp://` and `grpc+tls://` places", .{loc});
        if (reuse) |r| if (std.mem.eql(u8, r.authority, p.authority) and (r.wire.tls != null or !p.tls)) return r;
        if (std.mem.eql(u8, p.host, self.opts.host) and p.port == self.opts.port and (self.opts.tls != .off or !p.tls)) return self.fe;
        const mode = p.mode(self.opts.tls) orelse return self.refuse(error.FlightQueryFailed, "the server serves rows at `{s}`, in cleartext, and `tls = '{s}'` sends the login's token and the rows over TLS only: have the server name a `grpc+tls://` place (StarRocks behind a TLS front: SET GLOBAL arrow_flight_proxy = 'grpcs://<front host>:<port>'), or drop `arrow_flight_port` to read over MySQL under TLS", .{ loc, @tagName(self.opts.tls) });
        const c = h2.Conn.open(self.gpa, p.host, p.port, self.opts.timeouts, mode) catch |e| {
            const why = netconn.noteFor(e);
            return self.refuse(e, "the server serves rows at `{s}`, which could not be reached: {s}", .{ loc, if (why.len > 0) why else @errorName(e) });
        };
        c.wire.sessionUp();
        return c;
    }

    pub fn queryCursor(self: *Conn, text: []const u8) !sql.Cursor {
        const cur = try self.gpa.create(Cursor);
        cur.* = .{ .conn = self, .arena = .init(self.gpa) };
        errdefer {
            cur.arena.deinit();
            self.gpa.destroy(cur);
        }
        const a = cur.arena.allocator();
        const info = self.flightInfo(a, text) catch |e| return self.keep(e, self.fe);
        cur.eps = try endpoints(a, info);
        self.busy = true;
        errdefer cur.drop(true);
        cur.reader = try arrow.Reader.openFeed(a, .{ .ctx = cur, .next = Cursor.feedNext }, null);
        return .{ .ptr = cur, .vtable = &cursor_vtable };
    }

    pub fn exec(self: *Conn, text: []const u8) !void {
        if (self.exec_conn == null) {
            const o = self.opts;
            const m = try mysql.Conn.connect(self.gpa, o.host, o.mysql_port, o.user, o.password, o.database, o.tls, o.timeouts);
            self.exec_conn = m.sqlConn();
        }
        self.exec_conn.?.exec(text) catch |e| {
            self.setError(self.exec_conn.?.lastError());
            return e;
        };
    }

    pub fn lastError(self: *Conn) []const u8 {
        return self.last_error;
    }

    pub fn sqlConn(self: *Conn) sql.Conn {
        return .{ .ptr = self, .vtable = &conn_vtable };
    }
};

const conn_vtable = sql.Conn.VTable{
    .queryCursor = struct {
        fn f(p: *anyopaque, q: []const u8) anyerror!sql.Cursor {
            return @as(*Conn, @ptrCast(@alignCast(p))).queryCursor(q);
        }
    }.f,
    .exec = struct {
        fn f(p: *anyopaque, q: []const u8) anyerror!void {
            return @as(*Conn, @ptrCast(@alignCast(p))).exec(q);
        }
    }.f,
    .close = struct {
        fn f(p: *anyopaque) void {
            @as(*Conn, @ptrCast(@alignCast(p))).close();
        }
    }.f,
    .last_error = struct {
        fn f(p: *anyopaque) []const u8 {
            return @as(*Conn, @ptrCast(@alignCast(p))).lastError();
        }
    }.f,
};

/// A query's rows: its endpoints read in turn, through one Arrow reader.
const Cursor = struct {
    conn: *Conn,
    arena: std.heap.ArenaAllocator,
    eps: []const Endpoint = &.{},
    ep: usize = 0,
    on: ?*h2.Conn = null,
    call: ?*h2.Call = null,
    reader: *arrow.Reader = undefined,
    done: bool = false,

    /// The next IPC message of the rows: the current DoGet's next `FlightData`, or
    /// the first of the next endpoint's after its schema.
    fn feedNext(p: *anyopaque) anyerror!?arrow.Fed {
        const self: *Cursor = @ptrCast(@alignCast(p));
        while (true) {
            if (self.call == null) {
                if (self.ep >= self.eps.len) return null;
                const ep = self.eps[self.ep];
                const on = try self.conn.dataConn(ep, self.on);
                if (self.on) |old| if (old != on and old != self.conn.fe) old.close();
                self.on = on;
                var hb: [2]h2.Header = undefined;
                self.call = h2.Call.start(on, svc ++ "DoGet", self.conn.creds(on, &hb), ep.ticket) catch |e| return self.conn.keep(e, on);
                self.ep += 1;
            }
            const call = self.call.?;
            const m = call.next() catch |e| return self.conn.keep(e, self.on.?);
            const msg = m orelse {
                call.finish();
                self.call = null;
                continue;
            };
            const fd = try flightData(msg);
            if (fd.meta.len == 0) continue;
            if (self.ep > 1 and isSchema(fd.meta)) continue;
            return fd;
        }
    }

    /// Ends the cursor. With `keep`, one that read its rows to the end leaves its
    /// connection to serve another query and says true; any other closes the
    /// connection too, as `sql.Cursor.close` does.
    fn end(self: *Cursor, keep: bool) bool {
        const c = self.conn;
        const whole = keep and self.done and self.call == null;
        const gpa = c.gpa;
        self.reader.close();
        self.drop(whole);
        self.arena.deinit();
        gpa.destroy(self);
        if (!whole) c.close();
        return whole;
    }

    fn detach(p: *anyopaque) bool {
        return @as(*Cursor, @ptrCast(@alignCast(p))).end(true);
    }

    fn isSchema(meta: []const u8) bool {
        const fb = @import("../../format/arrow/flatbuf.zig").Table.root(meta) catch return false;
        return (fb.int(u8, 1, 0) catch 0) == 1;
    }

    /// Ends the cursor: a backend's connection is closed, and an unfinished stream
    /// on the frontend's leaves it mid-reply, so with `renew` (the connection kept
    /// for another query) the frontend's is replaced (`Conn.renewFrontend`).
    fn drop(self: *Cursor, renew: bool) void {
        const c = self.conn;
        const on = self.on;
        const call = self.call;
        self.on = null;
        self.call = null;
        if (call) |k| k.finish();
        if (on) |o| {
            if (o != c.fe) o.close() else if (call != null and renew) c.renewFrontend();
        }
        c.busy = false;
    }
};

const cursor_vtable = sql.Cursor.VTable{
    .schema = struct {
        fn f(p: *anyopaque) types.Schema {
            return @as(*Cursor, @ptrCast(@alignCast(p))).reader.schema;
        }
    }.f,
    .nextBatch = struct {
        fn f(p: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
            const self: *Cursor = @ptrCast(@alignCast(p));
            if (self.done) return null;
            const b = try self.reader.next(arena) orelse {
                self.done = true;
                return null;
            };
            return b;
        }
    }.f,
    .close = struct {
        fn f(p: *anyopaque) void {
            _ = @as(*Cursor, @ptrCast(@alignCast(p))).end(false);
        }
    }.f,
    .last_error = struct {
        fn f(p: *anyopaque) []const u8 {
            return @as(*Cursor, @ptrCast(@alignCast(p))).conn.last_error;
        }
    }.f,
    .detach = Cursor.detach,
    .release = Cursor.detach,
};

/// `FlightDescriptor { type: CMD, cmd: Any(CommandStatementQuery { query }) }`.
fn descriptor(arena: std.mem.Allocator, text: []const u8) ![]const u8 {
    const q = try proto.encode(arena, text, struct {
        fn f(t: []const u8, w: proto.Writer) !void {
            try w.bytes(1, t);
        }
    }.f);
    const any = try proto.encode(arena, q, struct {
        fn f(v: []const u8, w: proto.Writer) !void {
            try w.bytes(1, query_type);
            try w.bytes(2, v);
        }
    }.f);
    return proto.encode(arena, any, struct {
        fn f(cmd: []const u8, w: proto.Writer) !void {
            try w.uint(1, 2);
            try w.bytes(2, cmd);
        }
    }.f);
}

pub const Endpoint = struct {
    /// The `Ticket` message, sent back as it came in `DoGet`.
    ticket: []const u8,
    /// The first place that serves it; null for the frontend itself.
    location: ?[]const u8,
};

/// Where a location serves an endpoint's rows: in cleartext (`grpc://`,
/// `grpc+tcp://`) or over TLS (`grpc+tls://`), at `host:port`.
const Place = struct {
    tls: bool,
    /// `host:port` as the location writes it.
    authority: []const u8,
    host: []const u8,
    port: u16,

    /// Null for a scheme basalt does not read; a location without a port is
    /// `FlightProtocol`.
    fn parse(loc: []const u8) error{FlightProtocol}!?Place {
        const schemes = [_]struct { []const u8, bool }{ .{ "grpc://", false }, .{ "grpc+tcp://", false }, .{ "grpc+tls://", true } };
        const s = for (schemes) |s| {
            if (std.mem.startsWith(u8, loc, s[0])) break s;
        } else return null;
        const hp = loc[s[0].len..];
        const end = std.mem.indexOfScalar(u8, hp, '/') orelse hp.len;
        const colon = std.mem.lastIndexOfScalar(u8, hp[0..end], ':') orelse return error.FlightProtocol;
        const port = std.fmt.parseInt(u16, hp[colon + 1 .. end], 10) catch return error.FlightProtocol;
        return .{ .tls = s[1], .authority = hp[0..end], .host = std.mem.trim(u8, hp[0..colon], "[]"), .port = port };
    }

    /// The TLS mode a connection to this place opens with under the connection's
    /// `tls`: a TLS place is verified as `require` verifies unless `tls` is
    /// `insecure`; a cleartext place is reached only under `off`, else null.
    fn mode(self: Place, tls: sql.TlsMode) ?sql.TlsMode {
        if (self.tls) return if (tls == .insecure) .insecure else .require;
        return if (tls == .off) .off else null;
    }
};

/// A `FlightInfo`'s endpoints (field 3), each its ticket (1) and first location's
/// URI (2 → 1).
fn endpoints(arena: std.mem.Allocator, info: []const u8) ![]const Endpoint {
    var out = std.array_list.Managed(Endpoint).init(arena);
    var r = proto.Reader.init(info);
    while (try r.next()) |f| {
        if (f.number != 3 or f.wire != .len) continue;
        var ep = Endpoint{ .ticket = "", .location = null };
        var er = proto.Reader.init(f.bytes);
        while (try er.next()) |g| {
            if (g.wire != .len) continue;
            if (g.number == 1) ep.ticket = g.bytes;
            if (g.number == 2 and ep.location == null) {
                var lr = proto.Reader.init(g.bytes);
                while (try lr.next()) |l| if (l.number == 1 and l.wire == .len) {
                    if (l.bytes.len > 0) ep.location = l.bytes;
                };
            }
        }
        try out.append(ep);
    }
    return out.items;
}

/// A `FlightData` message's IPC header (field 2) and body (field 1000).
fn flightData(msg: []const u8) !arrow.Fed {
    var out = arrow.Fed{ .meta = "", .body = "" };
    var r = proto.Reader.init(msg);
    while (try r.next()) |f| {
        if (f.wire != .len) continue;
        if (f.number == 2) out.meta = f.bytes;
        if (f.number == 1000) out.body = f.bytes;
    }
    return out;
}

test "flight: a connection's options are its own copy, so freeing the configuration that opened it leaves them whole" {
    const gpa = std.testing.allocator;
    const host = try gpa.dupe(u8, "fe.example");
    const user = try gpa.dupe(u8, "ana");
    const password = try gpa.dupe(u8, "s3cret");
    const database = try gpa.dupe(u8, "sales");
    const own = try ownedOptions(gpa, .{ .host = host, .port = 9408, .user = user, .password = password, .database = database, .tls = .require });
    defer gpa.free(own.text);
    for ([_][]u8{ host, user, password, database }) |s| {
        @memset(s, 'x');
        gpa.free(s);
    }
    try std.testing.expectEqualStrings("fe.example", own.opts.host);
    try std.testing.expectEqualStrings("ana", own.opts.user);
    try std.testing.expectEqualStrings("s3cret", own.opts.password);
    try std.testing.expectEqualStrings("sales", own.opts.database);
    try std.testing.expectEqual(@as(u16, 9408), own.opts.port);
    try std.testing.expectEqual(sql.TlsMode.require, own.opts.tls);
}

test "flight: a cursor stopped mid-reply on the frontend replaces it once, or marks it broken, never closing it twice" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    for ([_]bool{ true, false }) |reachable| {
        var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
        var listening = true;
        defer if (listening) server.deinit();
        const port = server.listen_address.getPort();
        const fe = try h2.Conn.open(gpa, "127.0.0.1", port, .{}, .off);
        const c = try gpa.create(Conn);
        c.* = .{ .gpa = gpa, .opts = .{ .host = "127.0.0.1", .port = port, .user = "", .password = "" }, .fe = fe, .err_buf = .init(gpa) };
        defer c.close();
        const cur = try gpa.create(Cursor);
        defer gpa.destroy(cur);
        cur.* = .{ .conn = c, .arena = .init(gpa), .on = fe, .call = try h2.Call.start(fe, svc ++ "DoGet", &.{}, "t") };
        defer cur.arena.deinit();
        if (!reachable) {
            server.deinit();
            listening = false;
        }
        cur.drop(true);
        try std.testing.expectEqual(reachable, c.fe != fe);
        try std.testing.expectEqual(!reachable, c.broken);
        if (!reachable) {
            var ar = std.heap.ArenaAllocator.init(gpa);
            defer ar.deinit();
            try std.testing.expectError(error.ServerClosedConnection, c.flightInfo(ar.allocator(), "SELECT 1"));
            try std.testing.expect(std.mem.indexOf(u8, c.last_error, "could not be reopened") != null);
        }
    }
}

test "flight: closing a cursor closes its connection, as every driver's does; detaching one read whole keeps it" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
    defer server.deinit();
    const port = server.listen_address.getPort();
    for ([_]bool{ false, true }) |detached| {
        const c = try gpa.create(Conn);
        c.* = .{ .gpa = gpa, .opts = .{ .host = "127.0.0.1", .port = port, .user = "", .password = "" }, .fe = try h2.Conn.open(gpa, "127.0.0.1", port, .{}, .off), .err_buf = .init(gpa) };
        const cur = try gpa.create(Cursor);
        cur.* = .{ .conn = c, .arena = .init(gpa), .done = detached };
        cur.reader = try arrow.Reader.openBytes(cur.arena.allocator(), @embedFile("../../format/testdata/pyarrow_stream.arrows"), null);
        const q: sql.Cursor = .{ .ptr = cur, .vtable = &cursor_vtable };
        if (detached) {
            try std.testing.expect(q.detach());
            c.close();
        } else q.close();
    }
}

test "flight: a frontend connection a failed reply left spent is replaced before the next call, or marks the connection broken" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    for ([_]bool{ true, false }) |reachable| {
        var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
        var listening = true;
        defer if (listening) server.deinit();
        const port = server.listen_address.getPort();
        const fe = try h2.Conn.open(gpa, "127.0.0.1", port, .{}, .off);
        fe.spent = true;
        const c = try gpa.create(Conn);
        c.* = .{ .gpa = gpa, .opts = .{ .host = "127.0.0.1", .port = port, .user = "", .password = "" }, .fe = fe, .err_buf = .init(gpa) };
        defer c.close();
        if (!reachable) {
            server.deinit();
            listening = false;
        }
        c.freshFrontend();
        try std.testing.expectEqual(reachable, c.fe != fe);
        try std.testing.expectEqual(!reachable, c.broken);
        try std.testing.expect(!reachable or !c.fe.spent);
    }
}

test "flight: a place the server names gets a bearer token but never the Basic credentials; the frontend gets either" {
    var fe: h2.Conn = undefined;
    var be: h2.Conn = undefined;
    var c: Conn = .{ .gpa = std.testing.allocator, .opts = .{ .host = "fe", .port = 9408, .user = "u", .password = "p" }, .fe = &fe, .err_buf = undefined, .cookie = "sid=1" };
    var hb: [2]h2.Header = undefined;
    c.auth = "Basic dTpw";
    try std.testing.expectEqual(@as(usize, 2), c.creds(&fe, &hb).len);
    const to_be = c.creds(&be, &hb);
    try std.testing.expectEqual(@as(usize, 1), to_be.len);
    try std.testing.expectEqualStrings("cookie", to_be[0].name);
    c.auth = "Bearer tok";
    try std.testing.expectEqualStrings("Bearer tok", c.creds(&be, &hb)[0].value);
    try std.testing.expectEqualStrings("Bearer tok", c.creds(&fe, &hb)[0].value);
}

test "flight: a place's scheme says whether it is read over TLS, verified unless the connection is insecure, and a cleartext place is read only under tls = 'off'" {
    const cases = [_]struct { loc: []const u8, tls: bool, host: []const u8, port: u16 }{
        .{ .loc = "grpc://be1:9419", .tls = false, .host = "be1", .port = 9419 },
        .{ .loc = "grpc+tcp://[::1]:9419/x", .tls = false, .host = "::1", .port = 9419 },
        .{ .loc = "grpc+tls://fe.example:443", .tls = true, .host = "fe.example", .port = 443 },
    };
    for (cases) |c| {
        const p = (try Place.parse(c.loc)).?;
        try std.testing.expectEqual(c.tls, p.tls);
        try std.testing.expectEqualStrings(c.host, p.host);
        try std.testing.expectEqual(c.port, p.port);
    }
    try std.testing.expect(try Place.parse("grpcs://fe:443") == null);
    try std.testing.expectError(error.FlightProtocol, Place.parse("grpc+tls://fe"));
    const tls_place = (try Place.parse("grpc+tls://be:1")).?;
    const clear_place = (try Place.parse("grpc://be:1")).?;
    try std.testing.expectEqual(@as(?sql.TlsMode, .require), tls_place.mode(.off));
    try std.testing.expectEqual(@as(?sql.TlsMode, .require), tls_place.mode(.require));
    try std.testing.expectEqual(@as(?sql.TlsMode, .insecure), tls_place.mode(.insecure));
    try std.testing.expectEqual(@as(?sql.TlsMode, .off), clear_place.mode(.off));
    try std.testing.expectEqual(@as(?sql.TlsMode, null), clear_place.mode(.require));
    try std.testing.expectEqual(@as(?sql.TlsMode, null), clear_place.mode(.insecure));
}

test "flight: under tls, an endpoint naming no place, the reused connection or the frontend's address reads over the frontend's TLS connection, and a cleartext place elsewhere is refused naming it" {
    const gpa = std.testing.allocator;
    var ts: sql.TlsState = undefined;
    var fe: h2.Conn = undefined;
    fe.authority = "fe:9408";
    fe.wire.tls = &ts;
    var be: h2.Conn = undefined;
    be.authority = "be1:9419";
    be.wire.tls = &ts;
    for ([_]sql.TlsMode{ .require, .insecure }) |mode| {
        var c: Conn = .{ .gpa = gpa, .opts = .{ .host = "fe", .port = 9408, .user = "u", .password = "p", .tls = mode }, .fe = &fe, .err_buf = .init(gpa) };
        defer c.err_buf.deinit();
        for ([_]?[]const u8{ null, "arrow-flight-reuse-connection://?", "grpc://fe:9408", "grpc+tls://fe:9408" }) |loc|
            try std.testing.expectEqual(&fe, try c.dataConn(.{ .ticket = "t", .location = loc }, null));
        try std.testing.expectEqual(&be, try c.dataConn(.{ .ticket = "t", .location = "grpc://be1:9419" }, &be));
        for ([_][]const u8{ "grpc://be1:9419", "grpc+tcp://fe:9419" }) |loc| {
            try std.testing.expectError(error.FlightQueryFailed, c.dataConn(.{ .ticket = "t", .location = loc }, null));
            try std.testing.expect(std.mem.indexOf(u8, c.last_error, loc) != null);
            try std.testing.expect(std.mem.indexOf(u8, c.last_error, "in cleartext") != null);
        }
        try std.testing.expectError(error.FlightQueryFailed, c.dataConn(.{ .ticket = "t", .location = "s3://b/k" }, null));
        try std.testing.expect(std.mem.indexOf(u8, c.last_error, "cannot reach") != null);
    }
}

/// A server for one connection that keeps what the client sends first (a whole
/// TLS record when it begins one), then closes it.
const FirstBytes = struct {
    buf: [8192]u8 = undefined,
    len: usize = 0,

    fn serve(self: *FirstBytes, srv: *std.net.Server) void {
        const conn = srv.accept() catch return;
        defer conn.stream.close();
        while (self.len < self.buf.len) {
            const n = conn.stream.read(self.buf[self.len..]) catch return;
            if (n == 0) return;
            self.len += n;
            if (self.len >= 5 and (self.buf[0] != 0x16 or self.len >= 5 + std.mem.readInt(u16, self.buf[3..5], .big))) return;
        }
    }
};

test "flight: under tls = 'off' a grpc+tls place gets a TLS connection of its own offering HTTP/2 by ALPN, never a cleartext one open to the same address; a grpc place gets h2c" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var fe: h2.Conn = undefined;
    fe.authority = "fe:9408";
    fe.wire.tls = null;
    var c: Conn = .{ .gpa = gpa, .opts = .{ .host = "fe", .port = 9408, .user = "u", .password = "p" }, .fe = &fe, .err_buf = .init(gpa) };
    defer c.err_buf.deinit();
    for ([_]bool{ true, false }) |tls| {
        var server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{});
        defer server.deinit();
        const port = server.listen_address.getPort();
        var seen: FirstBytes = .{};
        const th = try std.Thread.spawn(.{}, FirstBytes.serve, .{ &seen, &server });
        var loc_buf: [64]u8 = undefined;
        const loc = try std.fmt.bufPrint(&loc_buf, "{s}://127.0.0.1:{d}", .{ if (tls) "grpc+tls" else "grpc", port });
        var open: h2.Conn = undefined;
        open.authority = loc[std.mem.indexOf(u8, loc, "//").? + 2 ..];
        open.wire.tls = null;
        if (tls) {
            if (c.dataConn(.{ .ticket = "t", .location = loc }, &open)) |_| return error.TestUnexpectedResult else |e| try std.testing.expect(e != error.FlightQueryFailed);
            th.join();
            try std.testing.expect(seen.len > 5 and seen.buf[0] == 0x16);
            try std.testing.expect(std.mem.indexOf(u8, seen.buf[0..seen.len], "\x00\x10\x00\x05\x00\x03\x02h2") != null);
            try std.testing.expect(std.mem.indexOf(u8, c.last_error, "could not be reached") != null);
        } else {
            const got = try c.dataConn(.{ .ticket = "t", .location = loc }, null);
            th.join();
            got.close();
            try std.testing.expect(std.mem.startsWith(u8, seen.buf[0..seen.len], "PRI * HTTP/2.0"));
        }
    }
}

test "flight: a query's descriptor wraps CommandStatementQuery in an Any" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const d = try descriptor(ar.allocator(), "SELECT 1");
    var r = proto.Reader.init(d);
    try std.testing.expectEqual(@as(u64, 2), (try r.next()).?.int);
    var any = proto.Reader.init((try r.next()).?.bytes);
    try std.testing.expectEqualStrings(query_type, (try any.next()).?.bytes);
    var q = proto.Reader.init((try any.next()).?.bytes);
    try std.testing.expectEqualStrings("SELECT 1", (try q.next()).?.bytes);
}

test "flight: endpoints are read with their tickets and first location" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const loc = try proto.encode(a, {}, struct {
        fn f(_: void, w: proto.Writer) !void {
            try w.bytes(1, "grpc://be1:9419");
        }
    }.f);
    const ep = try proto.encode(a, loc, struct {
        fn f(l: []const u8, w: proto.Writer) !void {
            try w.bytes(1, "\x0a\x03abc");
            try w.bytes(2, l);
        }
    }.f);
    const info = try proto.encode(a, ep, struct {
        fn f(e: []const u8, w: proto.Writer) !void {
            try w.bytes(1, "schema");
            try w.bytes(3, e);
            try w.bytes(3, "\x0a\x03xyz");
            try w.uint(4, 10);
        }
    }.f);
    const eps = try endpoints(a, info);
    try std.testing.expectEqual(@as(usize, 2), eps.len);
    try std.testing.expectEqualStrings("grpc://be1:9419", eps[0].location.?);
    try std.testing.expectEqualStrings("\x0a\x03abc", eps[0].ticket);
    try std.testing.expect(eps[1].location == null);
}

/// Every protobuf field of `msg`, length-delimited ones read again as messages
/// down to `depth` levels, as a server's nesting would be walked.
fn walkProto(msg: []const u8, depth: u8) void {
    var r = proto.Reader.init(msg);
    while (r.next() catch return) |f| {
        if (f.wire == .len and depth > 0) walkProto(f.bytes, depth - 1);
    }
}

/// Reads `input` as each message a Flight server sends this client: a
/// `FlightInfo` with its endpoints and the places they name, and a `FlightData`
/// with its IPC header checked for a schema.
fn fuzzMessage(_: void, input: []const u8) anyerror!void {
    var mem: [256 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&mem);
    var arena = std.heap.ArenaAllocator.init(fba.allocator());
    defer arena.deinit();
    walkProto(input, 4);
    if (endpoints(arena.allocator(), input)) |eps| {
        for (eps) |ep| {
            const loc = ep.location orelse continue;
            const place = (Place.parse(loc) catch continue) orelse continue;
            _ = place.mode(.require);
        }
    } else |_| {}
    const fd = flightData(input) catch return;
    _ = Cursor.isSchema(fd.meta);
}

const fuzzMessage_corpus = [_][]const u8{
    "\x0a\x06schema\x1a\x1c\x0a\x05\x0a\x03abc\x12\x13\x0a\x11grpc://be1:9419/x\x1a\x05\x0a\x03xyz\x20\x0a",
    "\x1a\x22\x0a\x02t1\x12\x1c\x0a\x1agrpc+tls://[::1]:8815/path\x12\x00",
    "\x12\x10\x10\x00\x00\x00\x0c\x00\x0e\x00\x06\x00\x05\x00\x08\x00\x0a\x00\xc2\x3e\x04\x01\x02\x03\x04",
};

test "fuzz: flight message decode survives arbitrary bytes" {
    try std.testing.fuzz({}, fuzzMessage, .{ .corpus = &fuzzMessage_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzMessage, &fuzzMessage_corpus);
}
