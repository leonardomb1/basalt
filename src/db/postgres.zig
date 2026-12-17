//! Minimal PostgreSQL v3 wire-protocol client: startup, auth (trust/cleartext/
//! md5/SCRAM-SHA-256), simple Query, COPY FROM STDIN, and RowDescription/DataRow
//! parsing into a batch. Values arrive in text format, so the shared
//! `cell.pg_wire` does the typing. Exposes the `sql.Conn` interface.
//!
//! Everything read off the wire is bounds-checked before use. Past bugs: a short
//! md5 reply hashed adjacent heap into a digest sent to the server, and a DataRow
//! field count that disagreed with the RowDescription indexed `builders` out of
//! bounds. A second statement's rows are never appended to the first's, since the
//! schema is the first's. NUMERIC precision (up to 1000 in Postgres) is capped at
//! 38, the ceiling of the engine's i128 decimal. Sessions start in `TimeZone=UTC`,
//! the zone basalt's timestamps keep: a `timestamptz` reads, and a pushed timestamp
//! literal compares, the same whatever the server's or database's zone is. No
//! other startup parameter is sent, since a pooler such as PgBouncer refuses one it
//! does not track; a `bytea` therefore reads in either `bytea_output` format.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const types = @import("../lang/types.zig");
const column = @import("../exec/column.zig");
const cell = @import("../exec/cell.zig");
const Batch = @import("../exec/batch.zig").Batch;
const sql = @import("sql.zig");
const wire = @import("wire.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("../net/conn.zig");
const typemap = @import("typemap.zig");

pub const Error = error{ PgProtocol, PgAuthFailed, PgQueryFailed, PgAuthUnsupported, PgTlsRefused } || std.mem.Allocator.Error;

pub const Conn = struct {
    wire: wire.Conn,
    meta_arena: std.heap.ArenaAllocator = undefined,
    cols: []PgCol = &.{},
    cur_schema: *types.Schema = undefined,
    done: bool = false,
    /// The last ReadyForQuery's transaction status: `I` idle, `T` in a transaction,
    /// `E` in a failed one.
    tx_status: u8 = 'I',

    /// The login phase runs from the dial to the first ReadyForQuery. A refused login
    /// (a wrong password or database, an auth method or TLS the server will not do)
    /// leaves the server's words as the thread's note, as `user@host:port: <words>`,
    /// before `close` frees them; never the password.
    pub fn connect(gpa: std.mem.Allocator, host: []const u8, port: u16, user: []const u8, password: []const u8, database: []const u8, tls_mode: sql.TlsMode, to: netconn.Timeouts) !*Conn {
        netconn.clearNote();
        const self = try wire.Conn.dial(Conn, gpa, host, port, to);
        errdefer self.close();
        self.login(host, user, password, database, tls_mode) catch |e| {
            switch (e) {
                error.PgAuthFailed, error.PgAuthUnsupported, error.PgTlsRefused => if (self.wire.last_error.len > 0)
                    netconn.explainf(e, "{s}@{s}:{d}: {s}", .{ user, host, port, self.wire.last_error }),
                else => {},
            }
            return self.wire.loginFailed(e, host, port);
        };
        self.wire.sessionUp();
        return self;
    }

    fn login(self: *Conn, host: []const u8, user: []const u8, password: []const u8, database: []const u8, tls_mode: sql.TlsMode) !void {
        if (tls_mode != .off) try self.startTls(host, tls_mode);
        try self.startup(user, database);
        try self.authenticate(user, password);
    }

    /// SSLRequest (code 80877103): the server answers 'S' to start the TLS handshake
    /// or 'N' when TLS is disabled, which is an error rather than a silent plaintext downgrade.
    fn startTls(self: *Conn, host: []const u8, mode: sql.TlsMode) !void {
        var req: [8]u8 = undefined;
        std.mem.writeInt(u32, req[0..4], 8, .big);
        std.mem.writeInt(u32, req[4..8], 80877103, .big);
        try self.wire.wr().writeAll(&req);
        try self.wire.flush();
        var resp: [1]u8 = undefined;
        try self.wire.rd().readSliceAll(&resp);
        if (resp[0] != 'S') {
            try self.wire.setError("the server does not accept TLS (it declined the SSLRequest); its connections are plain text, which `tls = 'off'` asks for");
            return error.PgTlsRefused;
        }
        try self.wire.startTls(host, mode, "");
    }

    pub fn close(self: *Conn) void {
        self.wire.close(self);
    }

    pub fn sqlConn(self: *Conn) sql.Conn {
        return .{ .ptr = self, .vtable = &sql_vtable };
    }

    fn startup(self: *Conn, user: []const u8, database: []const u8) !void {
        var body = std.array_list.Managed(u8).init(self.wire.gpa);
        defer body.deinit();
        try writeI32(body.writer(), 0x0003_0000);
        try appendCStr(&body, "user");
        try appendCStr(&body, user);
        if (database.len > 0) {
            try appendCStr(&body, "database");
            try appendCStr(&body, database);
        }
        for (session_params) |kv| {
            try appendCStr(&body, kv[0]);
            try appendCStr(&body, kv[1]);
        }
        try body.append(0);

        var hdr: [4]u8 = undefined;
        std.mem.writeInt(u32, &hdr, @intCast(body.items.len + 4), .big);
        const w = self.wire.wr();
        try w.writeAll(&hdr);
        try w.writeAll(body.items);
        try self.wire.flush();
    }

    fn authenticate(self: *Conn, user: []const u8, password: []const u8) !void {
        while (true) {
            const t = try self.readMsg();
            const p = self.wire.msg.items;
            switch (t) {
                'R' => {
                    const code = try authCode(p);
                    switch (code) {
                        0 => {},
                        3 => {
                            if (self.wire.tls == null) return self.clearRefused();
                            try self.sendPassword(password);
                        },
                        5 => {
                            if (p.len < 8) return error.PgProtocol;
                            try self.sendMd5(user, password, p[4..8]);
                        },
                        10 => try self.scram(password),
                        else => {
                            try self.wire.printError("the server asks for authentication method {d} ({s}); basalt speaks trust, password over TLS, md5 and SCRAM-SHA-256", .{ code, authName(code) });
                            return error.PgAuthUnsupported;
                        },
                    }
                },
                'E' => {
                    try self.serverError(p);
                    return error.PgAuthFailed;
                },
                'Z' => return,
                'S', 'K', 'N' => {},
                else => {},
            }
        }
    }

    /// A cleartext password goes only over TLS: a server, or anyone between, asking
    /// for it on a plain connection is refused, as the MySQL driver refuses it.
    fn clearRefused(self: *Conn) error{ PgAuthFailed, OutOfMemory } {
        try self.wire.setError("the server asks for the password in clear text on a connection without TLS; set `tls = 'require'` (or 'insecure' for a self-signed certificate)");
        return error.PgAuthFailed;
    }

    fn sendPassword(self: *Conn, password: []const u8) !void {
        var body = std.array_list.Managed(u8).init(self.wire.gpa);
        defer body.deinit();
        try appendCStr(&body, password);
        try self.writeMsg('p', body.items);
    }

    fn sendMd5(self: *Conn, user: []const u8, password: []const u8, salt: []const u8) !void {
        const Md5 = std.crypto.hash.Md5;
        var inner: [16]u8 = undefined;
        var h = Md5.init(.{});
        h.update(password);
        h.update(user);
        h.final(&inner);
        const inner_hex: [32]u8 = std.fmt.bytesToHex(&inner, .lower);

        var outer: [16]u8 = undefined;
        h = Md5.init(.{});
        h.update(&inner_hex);
        h.update(salt);
        h.final(&outer);

        var body = std.array_list.Managed(u8).init(self.wire.gpa);
        defer body.deinit();
        try body.appendSlice("md5");
        try body.appendSlice(&std.fmt.bytesToHex(&outer, .lower));
        try body.append(0);
        try self.writeMsg('p', body.items);
    }

    /// SASL SCRAM-SHA-256 (RFC 5802, RFC 7677). Reads the server-first and final messages;
    /// the outer auth loop then continues to AuthenticationOk and ReadyForQuery.
    fn scram(self: *Conn, password: []const u8) !void {
        var aa = std.heap.ArenaAllocator.init(self.wire.gpa);
        defer aa.deinit();
        const a = aa.allocator();

        const enc = std.base64.standard.Encoder;
        const dec = std.base64.standard.Decoder;

        var raw_nonce: [18]u8 = undefined;
        std.crypto.random.bytes(&raw_nonce);
        var nb: [40]u8 = undefined;
        const client_nonce = enc.encode(&nb, &raw_nonce);
        const cfb = try msgfmt.allocPrint(a, "n=,r={s}", .{client_nonce});
        const client_first = try msgfmt.allocPrint(a, "n,,{s}", .{cfb});

        var init_msg = std.array_list.Managed(u8).init(a);
        try appendCStr(&init_msg, "SCRAM-SHA-256");
        try writeI32(init_msg.writer(), @intCast(client_first.len));
        try init_msg.appendSlice(client_first);
        try self.writeMsg('p', init_msg.items);

        const first = try self.readMsg();
        if (first == 'E') {
            try self.serverError(self.wire.msg.items);
            return error.PgAuthFailed;
        }
        if (first != 'R' or (try authCode(self.wire.msg.items)) != 11) return error.PgAuthFailed;
        const server_first = try a.dupe(u8, self.wire.msg.items[4..]);
        const sr = scramAttr(server_first, 'r') orelse return error.PgProtocol;
        if (!std.mem.startsWith(u8, sr, client_nonce) or sr.len == client_nonce.len) {
            try self.wire.setError("the server's SCRAM nonce does not extend the one basalt sent (RFC 5802), so the login is not this session's");
            return error.PgAuthFailed;
        }
        const ss = scramAttr(server_first, 's') orelse return error.PgProtocol;
        const si = scramAttr(server_first, 'i') orelse return error.PgProtocol;
        const iters = scramIterations(si) catch |e| {
            if (e == error.PgAuthFailed) try self.wire.printError("the server asks for {s} SCRAM iterations; basalt allows 1 to {d}", .{ si, max_scram_iterations });
            return e;
        };

        const salt = try a.alloc(u8, try dec.calcSizeForSlice(ss));
        try dec.decode(salt, ss);

        const keys = try scramKeys(password, salt, iters);

        const cfwp = try msgfmt.allocPrint(a, "c=biws,r={s}", .{sr});
        const auth_message = try msgfmt.allocPrint(a, "{s},{s},{s}", .{ cfb, server_first, cfwp });

        const proof = scramProof(keys, auth_message);
        var proof_b64: [64]u8 = undefined;
        const proof_enc = enc.encode(&proof_b64, &proof);

        const client_final = try msgfmt.allocPrint(a, "{s},p={s}", .{ cfwp, proof_enc });
        try self.writeMsg('p', client_final);

        const t = try self.readMsg();
        if (t == 'E') {
            try self.serverError(self.wire.msg.items);
            return error.PgAuthFailed;
        }
        if (t != 'R' or (try authCode(self.wire.msg.items)) != 12) return error.PgAuthFailed;

        const sv = scramAttr(self.wire.msg.items[4..], 'v') orelse return error.PgAuthFailed;
        var server_sig: [32]u8 = undefined;
        if ((dec.calcSizeForSlice(sv) catch return error.PgAuthFailed) != 32) return error.PgAuthFailed;
        dec.decode(&server_sig, sv) catch return error.PgAuthFailed;
        if (!std.mem.eql(u8, &server_sig, &scramServerSig(keys, auth_message))) return error.PgAuthFailed;
    }

    pub fn queryCursor(self: *Conn, stmt: []const u8) !sql.Cursor {
        return sql.openTextCursor(self, stmt, &cursor_vtable);
    }

    /// Send the query and read up to RowDescription, leaving the connection just
    /// before the DataRows.
    pub fn openCursor(self: *Conn, stmt: []const u8) !void {
        try self.sendQuery(stmt);
        const ma = self.meta_arena.allocator();
        self.cols = &.{};
        self.done = false;
        const empty = try ma.create(types.Schema);
        empty.* = .{ .fields = &.{} };
        self.cur_schema = empty;
        while (true) {
            const t = try self.readMsg();
            const p = self.wire.msg.items;
            switch (t) {
                'T' => {
                    const rowdesc = try parseRowDescription(ma, p);
                    self.cols = rowdesc.cols;
                    const sch = try ma.create(types.Schema);
                    sch.* = .{ .fields = rowdesc.fields };
                    self.cur_schema = sch;
                    return;
                },
                'C' => {},
                'E' => {
                    try self.serverError(p);
                    return error.PgQueryFailed;
                },
                'Z' => {
                    self.done = true;
                    return;
                },
                else => {},
            }
        }
    }

    /// One backend message, classified for `sql.fetchTextBatch`: a DataRow
    /// (values appended), ReadyForQuery (end), or a server error.
    pub fn nextRow(self: *Conn, _: std.mem.Allocator, builders: []column.Builder) !sql.RowStep {
        while (true) {
            const t = try self.readMsg();
            const p = self.wire.msg.items;
            switch (t) {
                'D' => {
                    try parseDataRow(self, p, builders);
                    return .row;
                },
                'Z' => return .end,
                'E' => {
                    try self.serverError(p);
                    return error.PgQueryFailed;
                },
                'T' => {
                    try self.wire.setError(sql.one_result_set);
                    return error.PgQueryFailed;
                },
                else => {},
            }
        }
    }

    /// Run `stmt` for its effect, its reply read to ReadyForQuery: after an
    /// ErrorResponse the server still sends one, and leaving it unread would have the
    /// next statement take it for its own reply.
    pub fn exec(self: *Conn, stmt: []const u8) !void {
        try self.sendQuery(stmt);
        var failed = false;
        while (true) {
            const t = try self.readMsg();
            switch (t) {
                'E' => if (!failed) {
                    try self.serverError(self.wire.msg.items);
                    failed = true;
                },
                'Z' => break,
                else => {},
            }
        }
        if (failed) return error.PgQueryFailed;
    }

    /// Run `text`, one statement or several, for its effect, as `exec` runs it, and
    /// return the rows its INSERT, UPDATE, DELETE, MERGE and COPY statements changed,
    /// read from their CommandComplete tags; null when none of them ran. Several
    /// statements sent at once run in one implicit transaction, as PostgreSQL runs a
    /// simple query, so a failing one undoes the ones before it.
    pub fn execBatch(self: *Conn, text: []const u8) !?u64 {
        try self.sendQuery(text);
        var failed = false;
        var changed: ?u64 = null;
        while (true) {
            switch (try self.readMsg()) {
                'E' => if (!failed) {
                    try self.serverError(self.wire.msg.items);
                    failed = true;
                },
                'C' => if (changedRows(self.wire.msg.items)) |n| {
                    changed = (changed orelse 0) + n;
                },
                'Z' => break,
                else => {},
            }
        }
        if (failed) return error.PgQueryFailed;
        return changed;
    }

    fn sendQuery(self: *Conn, stmt: []const u8) !void {
        var body = std.array_list.Managed(u8).init(self.wire.gpa);
        defer body.deinit();
        try appendCStr(&body, stmt);
        try self.writeMsg('Q', body.items);
    }

    pub fn copyIn(self: *Conn, cmd: []const u8) !void {
        try self.sendQuery(cmd);
        while (true) {
            switch (try self.readMsg()) {
                'G' => return,
                'E' => {
                    try self.serverError(self.wire.msg.items);
                    return error.PgQueryFailed;
                },
                'Z' => return error.PgProtocol,
                else => {},
            }
        }
    }

    pub fn copyData(self: *Conn, data: []const u8) !void {
        try self.writeMsg('d', data);
    }

    /// Send CopyDone and drain to ReadyForQuery, surfacing any error. Returns the
    /// row count from the "COPY <n>" CommandComplete tag.
    pub fn copyDone(self: *Conn) !u64 {
        try self.writeMsg('c', "");
        var count: ?u64 = null;
        while (true) {
            switch (try self.readMsg()) {
                'C' => count = parseCopyCount(self.wire.msg.items),
                'E' => {
                    try self.serverError(self.wire.msg.items);
                    return error.PgQueryFailed;
                },
                'Z' => return count orelse error.PgProtocol,
                else => {},
            }
        }
    }

    fn writeMsg(self: *Conn, msg_type: u8, body: []const u8) !void {
        var hdr: [5]u8 = undefined;
        hdr[0] = msg_type;
        std.mem.writeInt(u32, hdr[1..5], @intCast(body.len + 4), .big);
        const w = self.wire.wr();
        try w.writeAll(&hdr);
        try w.writeAll(body);
        try self.wire.flush();
    }

    fn readMsg(self: *Conn) !u8 {
        const t = try readMessage(self.wire.rd(), &self.wire.msg);
        if (t == 'Z' and self.wire.msg.items.len > 0) self.tx_status = self.wire.msg.items[0];
        return t;
    }

    /// An ErrorResponse `p` as the last error, rerunnable by its SQLSTATE, the end of
    /// the connection when FATAL or of a class that says so.
    fn serverError(self: *Conn, p: []const u8) !void {
        const code = errField(p, 'C') orelse "";
        const sev = errField(p, 'V') orelse errField(p, 'S') orelse "";
        try self.wire.serverError(errMessage(p), .{ .rerun = rerunState(code), .gone = goneState(sev, code) });
    }

    /// Whether the connection sits idle outside a transaction (its last
    /// ReadyForQuery said `I`), so it holds no lock and may serve another query.
    pub fn idle(self: *const Conn) bool {
        return self.tx_status == 'I';
    }
};

/// A deadlock victim (40P01) or a serialization failure (40001): the server rolled
/// the transaction back and says to run it again.
fn rerunState(code: []const u8) bool {
    return std.mem.eql(u8, code, "40P01") or std.mem.eql(u8, code, "40001");
}

/// A FATAL or PANIC error, or a connection exception (08) or operator intervention
/// (57P01 admin shutdown, 57P02 crash shutdown, 57P03 cannot connect now): the
/// server is closing the connection, as a kill of an idle one sends before it does.
fn goneState(severity: []const u8, code: []const u8) bool {
    if (std.mem.eql(u8, severity, "FATAL") or std.mem.eql(u8, severity, "PANIC")) return true;
    return std.mem.startsWith(u8, code, "08") or std.mem.startsWith(u8, code, "57P0");
}

test "an ErrorResponse is rerunnable by its SQLSTATE: a deadlock victim or a serialization failure, not a key violation" {
    const deadlock = "SERROR\x00C40P01\x00Mdeadlock detected\x00\x00";
    try std.testing.expectEqualStrings("deadlock detected", errMessage(deadlock));
    try std.testing.expect(rerunState(errField(deadlock, 'C').?));
    try std.testing.expect(rerunState(errField("SERROR\x00C40001\x00Mcould not serialize access\x00\x00", 'C').?));
    try std.testing.expect(!rerunState(errField("SERROR\x00C23505\x00Mduplicate key value\x00\x00", 'C').?));
    try std.testing.expect(errField("SERROR\x00Mno code\x00\x00", 'C') == null);
    const killed = "SFATAL\x00VFATAL\x00C57P01\x00Mterminating connection due to administrator command\x00\x00";
    try std.testing.expect(goneState(errField(killed, 'V').?, errField(killed, 'C').?));
    try std.testing.expect(!goneState("ERROR", "40P01"));
}

/// PostgreSQL's own ceiling on a message (MaxAllocSize).
const max_message: usize = (1 << 30) - 1;

/// One message's type, its body left in `payload`. The body grows only as its bytes
/// arrive, so a length a server merely claims reserves nothing up front.
fn readMessage(r: *std.Io.Reader, payload: *std.array_list.Managed(u8)) !u8 {
    var hdr: [5]u8 = undefined;
    try r.readSliceAll(&hdr);
    const len = std.mem.readInt(u32, hdr[1..5], .big);
    if (len < 4 or len - 4 > max_message) return error.PgProtocol;
    payload.clearRetainingCapacity();
    var left: usize = len - 4;
    while (left > 0) {
        const step = @min(left, 1 << 20);
        const start = payload.items.len;
        try payload.resize(start + step);
        try r.readSliceAll(payload.items[start..]);
        left -= step;
    }
    return hdr[0];
}

const sql_vtable = sql.connVTable(Conn);
const cursor_vtable = sql.textCursorVTable(Conn);

/// The run-time parameters every session's StartupMessage sets.
const session_params = [_][2][]const u8{.{ "TimeZone", "UTC" }};

const PgCol = struct { name: []const u8, oid: i32, engine_type: types.Type, conv: cell.Converter };
const RowDesc = struct { cols: []PgCol, fields: []types.Schema.Field };

fn parseRowDescription(arena: std.mem.Allocator, p: []const u8) !RowDesc {
    var r: Body = .{ .p = p };
    const raw_n = try r.int(i16);
    if (raw_n < 0) return error.PgProtocol;
    const n: usize = @intCast(raw_n);
    const cols = try arena.alloc(PgCol, n);
    const fields = try arena.alloc(types.Schema.Field, n);
    for (0..n) |k| {
        const name = try r.cstr();
        try r.skip(6);
        const oid = try r.int(i32);
        try r.skip(2);
        const typmod = try r.int(i32);
        try r.skip(2);
        const ty = pgType(oid, typmod);
        cols[k] = .{ .name = try arena.dupe(u8, name), .oid = oid, .engine_type = ty, .conv = cell.converter(ty.kind, cell.pg_wire) };
        fields[k] = .{ .name = cols[k].name, .ty = ty };
    }
    return .{ .cols = cols, .fields = fields };
}

fn parseDataRow(conn: *Conn, p: []const u8, builders: []column.Builder) !void {
    var r: Body = .{ .p = p };
    const raw = try r.int(i16);
    if (raw < 0 or @as(usize, @intCast(raw)) != builders.len) return error.PgProtocol;
    for (builders, conn.cols) |*b, c| {
        const len = try r.int(i32);
        if (len < 0) {
            try b.appendNull();
            continue;
        }
        const text = try r.bytes(@intCast(len));
        c.conv(b, text) catch |e| {
            if (e == error.UnparseableNumber)
                try conn.wire.printError("column \"{s}\": unparseable {s} value \"{s}\"", .{ c.name, @tagName(c.engine_type.kind), text });
            return e;
        };
    }
}

/// The kind from `typemap`; a numeric's precision and scale from its typmod.
pub fn pgType(oid: i32, typmod: i32) types.Type {
    const kind = typemap.readKind(.postgres, .pg(oid)).?;
    return (if (kind == .decimal) decimalFromTypmod(typmod) else types.Type.init(kind)).asNullable();
}

fn decimalFromTypmod(typmod: i32) types.Type {
    if (typmod < 4) return types.Type.decimal(38, 6);
    const m = typmod - 4;
    const precision: u8 = @intCast(@min((@as(u32, @bitCast(m)) >> 16) & 0xFFFF, 38));
    const scale: u8 = @intCast(@min(@as(u32, @bitCast(m)) & 0xFFFF, 38));
    return types.Type.decimal(precision, scale);
}

fn scramAttr(s: []const u8, key: u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, s, ',');
    while (it.next()) |part| {
        if (part.len >= 2 and part[0] == key and part[1] == '=') return part[2..];
    }
    return null;
}

const HmacSha256 = std.crypto.auth.hmac.sha2.HmacSha256;

const ScramKeys = struct {
    client_key: [32]u8,
    stored_key: [32]u8,
    server_key: [32]u8,
};

/// Far above PostgreSQL's default of 4096, short of a stall a server could demand.
const max_scram_iterations: u32 = 10_000_000;

/// The server's `i=` attribute, refused as an auth failure when out of range.
fn scramIterations(si: []const u8) error{ PgProtocol, PgAuthFailed }!u32 {
    const iters = std.fmt.parseInt(u32, si, 10) catch |e| return if (e == error.Overflow) error.PgAuthFailed else error.PgProtocol;
    if (iters == 0 or iters > max_scram_iterations) return error.PgAuthFailed;
    return iters;
}

test "SCRAM iterations are refused at zero and past the cap" {
    try std.testing.expectEqual(@as(u32, 4096), try scramIterations("4096"));
    try std.testing.expectEqual(max_scram_iterations, try scramIterations("10000000"));
    try std.testing.expectError(error.PgAuthFailed, scramIterations("0"));
    try std.testing.expectError(error.PgAuthFailed, scramIterations("10000001"));
    try std.testing.expectError(error.PgAuthFailed, scramIterations("4294967295"));
    try std.testing.expectError(error.PgAuthFailed, scramIterations("99999999999"));
    try std.testing.expectError(error.PgProtocol, scramIterations("x"));
}

fn scramKeys(password: []const u8, salt: []const u8, iters: u32) !ScramKeys {
    var salted: [32]u8 = undefined;
    try std.crypto.pwhash.pbkdf2(&salted, password, salt, iters, HmacSha256);
    var keys: ScramKeys = undefined;
    HmacSha256.create(&keys.client_key, "Client Key", &salted);
    std.crypto.hash.sha2.Sha256.hash(&keys.client_key, &keys.stored_key, .{});
    HmacSha256.create(&keys.server_key, "Server Key", &salted);
    return keys;
}

/// ClientProof = ClientKey XOR HMAC(StoredKey, AuthMessage).
fn scramProof(keys: ScramKeys, auth_message: []const u8) [32]u8 {
    var client_sig: [32]u8 = undefined;
    HmacSha256.create(&client_sig, auth_message, &keys.stored_key);
    var proof: [32]u8 = undefined;
    for (&proof, 0..) |*b, k| b.* = keys.client_key[k] ^ client_sig[k];
    return proof;
}

/// ServerSignature = HMAC(ServerKey, AuthMessage), which the server's `v=` must equal.
fn scramServerSig(keys: ScramKeys, auth_message: []const u8) [32]u8 {
    var sig: [32]u8 = undefined;
    HmacSha256.create(&sig, auth_message, &keys.server_key);
    return sig;
}

test "SCRAM-SHA-256 proof and server signature match the RFC 7677 vector" {
    const dec = std.base64.standard.Decoder;
    const enc = std.base64.standard.Encoder;

    var salt: [16]u8 = undefined;
    try dec.decode(&salt, "W22ZaJ0SNY7soEsUEjb6gQ==");
    const keys = try scramKeys("pencil", &salt, 4096);

    const auth_message = "n=user,r=rOprNGfwEbeRWgbNEkqO," ++
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096," ++
        "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";

    var b64: [64]u8 = undefined;
    const proof = scramProof(keys, auth_message);
    try std.testing.expectEqualStrings("dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=", enc.encode(&b64, &proof));

    const sig = scramServerSig(keys, auth_message);
    try std.testing.expectEqualStrings("6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=", enc.encode(&b64, &sig));
}

test "pgType maps OIDs; numeric typmod carries precision and scale" {
    try std.testing.expectEqual(types.TypeKind.bool, pgType(16, -1).kind);
    try std.testing.expectEqual(types.TypeKind.int, pgType(20, -1).kind);
    try std.testing.expectEqual(types.TypeKind.int, pgType(23, -1).kind);
    try std.testing.expectEqual(types.TypeKind.float, pgType(701, -1).kind);
    try std.testing.expectEqual(types.TypeKind.date, pgType(1082, -1).kind);
    try std.testing.expectEqual(types.TypeKind.timestamp, pgType(1184, -1).kind);
    try std.testing.expectEqual(types.TypeKind.string, pgType(25, -1).kind);
    try std.testing.expect(pgType(23, -1).nullable);

    const d = pgType(1700, (10 << 16 | 2) + 4);
    try std.testing.expectEqual(types.TypeKind.decimal, d.kind);
    try std.testing.expectEqual(@as(u8, 10), d.precision);
    try std.testing.expectEqual(@as(u8, 2), d.scale);
    const u = pgType(1700, -1);
    try std.testing.expectEqual(@as(u8, 38), u.precision);
    try std.testing.expectEqual(@as(u8, 6), u.scale);

    const wide = pgType(1700, (500 << 16 | 2) + 4);
    try std.testing.expectEqual(@as(u8, 38), wide.precision);
    try std.testing.expectEqual(@as(u8, 2), wide.scale);
    const wide_scale = pgType(1700, (1000 << 16 | 900) + 4);
    try std.testing.expectEqual(@as(u8, 38), wide_scale.precision);
    try std.testing.expectEqual(@as(u8, 38), wide_scale.scale);
}

test "pgType equals its pre-typemap body, bytea as BYTES and time as TIME, for every OID and typmod shape" {
    const Orig = struct {
        /// `pgType` at 10e697a, before the kind came from `typemap`, with D9's `bytea` and `time`.
        fn pinnedPgType(oid: i32, typmod: i32) types.Type {
            return (switch (oid) {
                16 => types.Type.init(.bool),
                17 => types.Type.init(.bytes),
                1083 => types.Type.init(.time),
                20, 21, 23 => types.Type.init(.int),
                700, 701 => types.Type.init(.float),
                1700 => decimalFromTypmod(typmod),
                1082 => types.Type.init(.date),
                1114, 1184 => types.Type.init(.timestamp),
                else => types.Type.init(.string),
            }).asNullable();
        }
    };
    const typmods = [_]i32{ -1, 0, 3, 4, (10 << 16 | 2) + 4, (500 << 16 | 2) + 4, (1000 << 16 | 900) + 4, std.math.maxInt(i32), std.math.minInt(i32) };
    var oid: i32 = -2;
    while (oid < 4000) : (oid += 1) {
        for (typmods) |t| try std.testing.expectEqual(Orig.pinnedPgType(oid, t), pgType(oid, t));
    }
    for ([_]i32{ std.math.minInt(i32), std.math.maxInt(i32), 70_000 }) |o| try std.testing.expectEqual(Orig.pinnedPgType(o, -1), pgType(o, -1));
}

test "ErrorResponse extraction picks the M field" {
    const payload = "SFATAL\x00C28P01\x00Mpassword authentication failed\x00\x00";
    try std.testing.expectEqualStrings("password authentication failed", errMessage(payload));
    try std.testing.expectEqualStrings("postgres error", errMessage("SERROR\x00\x00"));
}

test "scramAttr finds comma-separated attributes exactly" {
    const server_first = "r=abcdef,s=c2FsdA==,i=4096";
    try std.testing.expectEqualStrings("abcdef", scramAttr(server_first, 'r').?);
    try std.testing.expectEqualStrings("c2FsdA==", scramAttr(server_first, 's').?);
    try std.testing.expectEqualStrings("4096", scramAttr(server_first, 'i').?);
    try std.testing.expect(scramAttr(server_first, 'v') == null);
    try std.testing.expect(scramAttr("x=,r=a", 'x').?.len == 0);
}

test "parseRowDescription decodes names, OIDs, and column order" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var p = std.array_list.Managed(u8).init(a);
    try p.appendSlice(&.{ 0, 2 });
    try appendCStr(&p, "id");
    try p.appendSlice(&.{ 0, 0, 0, 0 });
    try p.appendSlice(&.{ 0, 0 });
    try p.appendSlice(&.{ 0, 0, 0, 23 });
    try p.appendSlice(&.{ 0, 4 });
    try p.appendSlice(&.{ 0xFF, 0xFF, 0xFF, 0xFF });
    try p.appendSlice(&.{ 0, 0 });
    try appendCStr(&p, "name");
    try p.appendSlice(&.{ 0, 0, 0, 0, 0, 0 });
    try p.appendSlice(&.{ 0, 0, 0, 25 });
    try p.appendSlice(&.{ 0xFF, 0xFF });
    try p.appendSlice(&.{ 0xFF, 0xFF, 0xFF, 0xFF });
    try p.appendSlice(&.{ 0, 0 });

    const rd = try parseRowDescription(a, p.items);
    try std.testing.expectEqual(@as(usize, 2), rd.cols.len);
    try std.testing.expectEqualStrings("id", rd.cols[0].name);
    try std.testing.expectEqual(types.TypeKind.int, rd.cols[0].engine_type.kind);
    try std.testing.expectEqualStrings("name", rd.fields[1].name);
    try std.testing.expectEqual(types.TypeKind.string, rd.fields[1].ty.kind);

    var short = try a.dupe(u8, p.items[0 .. p.items.len - 2]);
    short[1] = 3;
    try std.testing.expectError(error.PgProtocol, parseRowDescription(a, short));
    const cut = [_]u8{ 0, 1, 'i', 'd' };
    try std.testing.expectError(error.PgProtocol, parseRowDescription(a, &cut));
}

fn appendCStr(list: *std.array_list.Managed(u8), s: []const u8) !void {
    try list.appendSlice(s);
    try list.append(0);
}

fn writeI32(w: anytype, v: u32) !void {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .big);
    try w.writeAll(&b);
}

const Body = wire.Reader(.big, error.PgProtocol);

/// The code an Authentication message leads with.
fn authCode(p: []const u8) !i32 {
    var r: Body = .{ .p = p };
    return r.int(i32);
}

/// The method an AuthenticationRequest code basalt does not speak stands for.
fn authName(code: i32) []const u8 {
    return switch (code) {
        2 => "Kerberos V5",
        6 => "SCM credential",
        7, 8 => "GSSAPI",
        9 => "SSPI",
        else => "unknown",
    };
}

/// The rows a CommandComplete tag says its statement changed: the last number of an
/// INSERT, UPDATE, DELETE, MERGE or COPY tag, null for any other statement.
fn changedRows(p: []const u8) ?u64 {
    const tag = std.mem.sliceTo(p, 0);
    for ([_][]const u8{ "INSERT ", "UPDATE ", "DELETE ", "MERGE ", "COPY " }) |verb| {
        if (!std.mem.startsWith(u8, tag, verb)) continue;
        const sp = std.mem.lastIndexOfScalar(u8, tag, ' ') orelse return null;
        return std.fmt.parseInt(u64, tag[sp + 1 ..], 10) catch null;
    }
    return null;
}

test "changedRows: a DML or COPY tag's count, nothing for other statements" {
    try std.testing.expectEqual(@as(?u64, 5), changedRows("INSERT 0 5\x00"));
    try std.testing.expectEqual(@as(?u64, 3), changedRows("UPDATE 3\x00"));
    try std.testing.expectEqual(@as(?u64, 0), changedRows("DELETE 0\x00"));
    try std.testing.expectEqual(@as(?u64, 7), changedRows("MERGE 7\x00"));
    try std.testing.expectEqual(@as(?u64, null), changedRows("CREATE TABLE\x00"));
    try std.testing.expectEqual(@as(?u64, null), changedRows("SELECT 4\x00"));
}

fn parseCopyCount(p: []const u8) ?u64 {
    const tag = std.mem.sliceTo(p, 0);
    if (!std.mem.startsWith(u8, tag, "COPY ")) return null;
    return std.fmt.parseInt(u64, tag["COPY ".len..], 10) catch null;
}

test "a message is capped at PostgreSQL's limit and grows only as its bytes arrive" {
    var payload = std.array_list.Managed(u8).init(std.testing.allocator);
    defer payload.deinit();
    var huge = std.Io.Reader.fixed("D\x7f\xff\xff\xff");
    try std.testing.expectError(error.PgProtocol, readMessage(&huge, &payload));
    var short = std.Io.Reader.fixed("D\x3f\xff\xff\xffabc");
    try std.testing.expectError(error.EndOfStream, readMessage(&short, &payload));
    try std.testing.expect(payload.capacity <= 2 << 20);
    var ok = std.Io.Reader.fixed("Z\x00\x00\x00\x05I");
    try std.testing.expectEqual(@as(u8, 'Z'), try readMessage(&ok, &payload));
    try std.testing.expectEqualStrings("I", payload.items);
}

test "parseCopyCount: COPY tag, other tags, junk" {
    try std.testing.expectEqual(@as(?u64, 42), parseCopyCount("COPY 42\x00"));
    try std.testing.expectEqual(@as(?u64, 0), parseCopyCount("COPY 0"));
    try std.testing.expectEqual(@as(?u64, null), parseCopyCount("INSERT 0 5\x00"));
    try std.testing.expectEqual(@as(?u64, null), parseCopyCount("COPY x"));
}

const CopyProto = struct {
    pub const Connection = Conn;
    pub const dialect: sql.Dialect = .postgres;
    pub const stmt = "COPY";

    pub fn command(arena: std.mem.Allocator, qtable: []const u8, schema: types.Schema) ![]const u8 {
        return msgfmt.allocPrint(arena, "COPY {s} ({s}) FROM STDIN", .{ qtable, try sql.colList(arena, .postgres, schema) });
    }

    pub fn appendBatch(w: anytype, _: std.mem.Allocator, batch: Batch) !void {
        try sql.appendBulkText(w, batch, .pg);
    }

    pub fn send(conn: *Conn, cmd: []const u8, data: []const u8, rows: u64) !u64 {
        _ = rows;
        try conn.copyIn(cmd);
        try conn.copyData(data);
        return conn.copyDone();
    }
};

pub const CopySink = sql.BulkSink(CopyProto);

test "COPY writes a BYTES cell as bytea hex, its backslash escaped for the text format" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ty = types.Type.init(.bytes).asNullable();
    var b = column.Builder.init(a, ty);
    for ([_][]const u8{ "", "\x01\x02 \\ \t\n\"", "\xc3\xb3" }) |x| try b.append(.{ .bytes = x });
    try b.append(.null);
    const cols = try a.alloc(column.Column, 1);
    cols[0] = try b.finish();
    var schema = types.Schema{ .fields = &.{.{ .name = "b", .ty = ty }} };
    var out = std.array_list.Managed(u8).init(a);
    try CopyProto.appendBatch(out.writer(), a, .{ .schema = &schema, .columns = cols, .len = 4 });
    try std.testing.expectEqualStrings("\\\\x\n\\\\x0102205c20090a22\n\\\\xc3b3\n\\N\n", out.items);
}

fn errMessage(p: []const u8) []const u8 {
    return errField(p, 'M') orelse "postgres error";
}

/// Field `ft` of an ErrorResponse body: `M` its message, `C` its SQLSTATE.
fn errField(p: []const u8, ft: u8) ?[]const u8 {
    var i: usize = 0;
    while (i < p.len and p[i] != 0) {
        const t = p[i];
        i += 1;
        const start = i;
        while (i < p.len and p[i] != 0) : (i += 1) {}
        const val = p[start..i];
        i += 1;
        if (t == ft) return val;
    }
    return null;
}

test "a bytea reads as BYTES in either output format and a time as TIME; timetz stays text, and a time past the day fails naming its column" {
    const FakePg = @import("../testing/postgres_fake.zig").FakePg;
    const Table = @import("../testing/postgres_fake.zig").Table;
    const tables = [_]Table{
        .{
            .name = "t",
            .cols = &.{ .{ .name = "b", .oid = 17 }, .{ .name = "t", .oid = 1083 }, .{ .name = "tz", .oid = 1266 }, .{ .name = "e", .oid = 17 } },
            .rows = &.{
                &.{ "\\x01ff5c", "01:02:03.5", "01:02:03+02", "\\001a\\\\b" },
                &.{ "\\x", "23:59:59.999999", null, "plain" },
                &.{ null, "00:00:00", "00:00:00+00", null },
            },
        },
        .{ .name = "late", .cols = &.{.{ .name = "at", .oid = 1083 }}, .rows = &.{&.{"24:00:00"}} },
        .{ .name = "odd", .cols = &.{.{ .name = "raw", .oid = 17 }}, .rows = &.{&.{"\\x1"}} },
    };
    const srv = try FakePg.start(std.testing.allocator, &tables);
    defer srv.finish();
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    {
        const c = try Conn.connect(std.testing.allocator, "127.0.0.1", srv.port(), "u", "", "d", .off, .{});
        const cur = try c.sqlConn().queryCursor("SELECT * FROM t");
        defer cur.close();
        const b = (try cur.nextBatch(a)).?;
        try std.testing.expectEqual(types.TypeKind.bytes, b.columns[0].ty.kind);
        try std.testing.expectEqual(types.TypeKind.time, b.columns[1].ty.kind);
        try std.testing.expectEqual(types.TypeKind.string, b.columns[2].ty.kind);
        try std.testing.expectEqualStrings("\x01\xff\x5c", b.columns[0].getValue(0).bytes);
        try std.testing.expectEqualStrings("", b.columns[0].getValue(1).bytes);
        try std.testing.expect(b.columns[0].getValue(2).isNull());
        try std.testing.expectEqual(@as(i64, 3_723_500_000), b.columns[1].getValue(0).time);
        try std.testing.expectEqual(@as(i64, 86_399_999_999), b.columns[1].getValue(1).time);
        try std.testing.expectEqual(@as(i64, 0), b.columns[1].getValue(2).time);
        try std.testing.expectEqualStrings("01:02:03+02", b.columns[2].getValue(0).string);
        try std.testing.expectEqualStrings("\x01a\\b", b.columns[3].getValue(0).bytes);
        try std.testing.expectEqualStrings("plain", b.columns[3].getValue(1).bytes);
    }
    const Bad = struct { q: []const u8, msg: []const u8 };
    for ([_]Bad{
        .{ .q = "SELECT * FROM late", .msg = "column \"at\": unparseable time value \"24:00:00\"" },
        .{ .q = "SELECT * FROM odd", .msg = "column \"raw\": unparseable bytes value \"\\x1\"" },
    }) |bad| {
        const c = try Conn.connect(std.testing.allocator, "127.0.0.1", srv.port(), "u", "", "d", .off, .{});
        const cur = try c.sqlConn().queryCursor(bad.q);
        try std.testing.expectError(error.UnparseableNumber, cur.nextBatch(a));
        try std.testing.expectEqualStrings(bad.msg, cur.lastError());
        cur.close();
    }

    const starts = srv.startups.items;
    try std.testing.expectEqual(@as(usize, 3), starts.len);
    for (starts) |s| {
        try std.testing.expect(std.mem.indexOf(u8, s, "TimeZone\x00UTC\x00") != null);
        try std.testing.expect(std.mem.indexOf(u8, s, "bytea_output") == null);
    }
}

test "exec reads a failed statement's reply to its ReadyForQuery, so the next statement's error is its own" {
    const FakePg = @import("../testing/postgres_fake.zig").FakePg;
    const gpa = std.testing.allocator;
    const srv = try FakePg.start(gpa, &.{});
    defer srv.finish();
    srv.fail_on = "BOOM";
    srv.fail_msg = "boom";
    const c = try Conn.connect(gpa, "127.0.0.1", srv.port(), "u", "p", "d", .off, .{ .connect_s = 5 });
    defer c.close();
    try std.testing.expectError(error.PgQueryFailed, c.exec("SELECT * FROM t WHERE BOOM"));
    try std.testing.expectError(error.PgQueryFailed, c.exec("SELECT * FROM nowhere"));
}

test "a cleartext password request on a plain connection, and a SCRAM nonce that is not the client's, are refused before any secret is sent" {
    const FakePg = @import("../testing/postgres_fake.zig").FakePg;
    const gpa = std.testing.allocator;
    for ([_]@import("../testing/postgres_fake.zig").Auth{ .cleartext, .scram_foreign_nonce }) |auth| {
        const srv = try FakePg.start(gpa, &.{});
        defer srv.finish();
        srv.auth = auth;
        try std.testing.expectError(error.PgAuthFailed, Conn.connect(gpa, "127.0.0.1", srv.port(), "u", "p", "d", .off, .{ .connect_s = 5 }));
        try std.testing.expect(!srv.answered.load(.seq_cst));
    }
}

test "a refused login keeps the server's words as the note, as user@host:port: words, and never the password" {
    const fake = @import("../testing/postgres_fake.zig");
    const gpa = std.testing.allocator;
    const cases = [_]struct { auth: fake.Auth, tls: sql.TlsMode = .off, err: anyerror, words: []const u8 }{
        .{ .auth = .md5_refused, .err = error.PgAuthFailed, .words = "password authentication failed for user \"u\"" },
        .{ .auth = .no_database, .err = error.PgAuthFailed, .words = "database \"d\" does not exist" },
        .{ .auth = .gss, .err = error.PgAuthUnsupported, .words = "the server asks for authentication method 7 (GSSAPI)" },
        .{ .auth = .trust, .tls = .require, .err = error.PgTlsRefused, .words = "the server does not accept TLS" },
    };
    for (cases) |c| {
        const srv = try fake.FakePg.start(gpa, &.{});
        defer srv.finish();
        srv.auth = c.auth;
        try std.testing.expectError(c.err, Conn.connect(gpa, "127.0.0.1", srv.port(), "u", "s3cret", "d", c.tls, .{ .connect_s = 5 }));
        var want: [64]u8 = undefined;
        const head = try std.fmt.bufPrint(&want, "u@127.0.0.1:{d}: ", .{srv.port()});
        const note = netconn.noteFor(c.err);
        try std.testing.expect(std.mem.startsWith(u8, note, head));
        try std.testing.expect(std.mem.startsWith(u8, note[head.len..], c.words));
        try std.testing.expect(std.mem.indexOf(u8, note, "s3cret") == null);
    }
}

/// A backend message stream read as the connection reads it, each message given to
/// the parser of its type: a RowDescription types the DataRows after it, cell by cell
/// through the wire converters; ErrorResponse, Authentication (md5 salt, SCRAM
/// attributes), CommandComplete and ReadyForQuery as their readers take them.
fn fuzzBackend(_: void, input: []const u8) anyerror!void {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var conn = Conn{ .wire = .{ .gpa = gpa, .stream = undefined, .msg = .init(gpa) } };
    defer conn.wire.msg.deinit();
    defer if (conn.wire.last_error.len > 0) gpa.free(conn.wire.last_error);
    var builders: []column.Builder = &.{};
    var r = std.Io.Reader.fixed(input);
    while (true) {
        const t = readMessage(&r, &conn.wire.msg) catch break;
        const p = conn.wire.msg.items;
        switch (t) {
            'T' => {
                const rd = parseRowDescription(a, p) catch continue;
                conn.cols = rd.cols;
                builders = try a.alloc(column.Builder, rd.cols.len);
                for (builders, rd.cols) |*b, c| b.* = column.Builder.init(a, c.engine_type);
            },
            'D' => parseDataRow(&conn, p, builders) catch {},
            'E' => try conn.serverError(p),
            'R' => {
                const code = authCode(p) catch continue;
                std.mem.doNotOptimizeAway(authName(code));
                if (code == 11 or code == 12) for ("rsiv") |k| if (scramAttr(p[4..], k)) |v| {
                    if (k == 'i') _ = scramIterations(v) catch {};
                };
            },
            'C' => {
                std.mem.doNotOptimizeAway(changedRows(p));
                std.mem.doNotOptimizeAway(parseCopyCount(p));
            },
            else => {},
        }
    }
    for (builders) |*b| _ = b.finish() catch {};
}

/// `t` with its length, at comptime, as a server frames a backend message.
fn pgMsg(comptime t: u8, comptime body: []const u8) []const u8 {
    comptime {
        const out = ([_]u8{t} ++ std.mem.toBytes(std.mem.nativeToBig(u32, body.len + 4)) ++ body[0..body.len].*);
        return &out;
    }
}

/// One RowDescription field: `name`, type `oid`, `typmod`, text format.
fn pgField(comptime name: []const u8, comptime oid: i32, comptime typmod: i32) []const u8 {
    comptime {
        const out = (name[0..name.len].* ++ [_]u8{0} ++ [_]u8{0} ** 6 ++ std.mem.toBytes(std.mem.nativeToBig(i32, oid)) ++
            [_]u8{ 0xff, 0xff } ++ std.mem.toBytes(std.mem.nativeToBig(i32, typmod)) ++ [_]u8{ 0, 0 });
        return &out;
    }
}

/// One DataRow cell: its length and text, or -1 for NULL.
fn pgCell(comptime text: ?[]const u8) []const u8 {
    comptime {
        const s = text orelse return &[_]u8{ 0xff, 0xff, 0xff, 0xff };
        const out = std.mem.toBytes(std.mem.nativeToBig(u32, s.len)) ++ s[0..s.len].*;
        return &out;
    }
}

const fuzz_pg_rowdesc = pgMsg('T', "\x00\x0b" ++ pgField("i", 23, -1) ++ pgField("t", 25, -1) ++ pgField("n", 1700, (12 << 16 | 3) + 4) ++
    pgField("b", 16, -1) ++ pgField("f", 701, -1) ++ pgField("d", 1082, -1) ++ pgField("ts", 1114, -1) ++
    pgField("tz", 1184, -1) ++ pgField("by", 17, -1) ++ pgField("tm", 1083, -1) ++ pgField("big", 20, -1));

const fuzzBackend_corpus = [_][]const u8{
    fuzz_pg_rowdesc ++
        pgMsg('D', "\x00\x0b" ++ pgCell("42") ++ pgCell("héllo") ++ pgCell("-123456789.125") ++ pgCell("t") ++ pgCell("1.5e300") ++
            pgCell("2024-02-29") ++ pgCell("2024-02-29 23:59:59.999999") ++ pgCell("1999-12-31 23:00:00+05:30") ++
            pgCell("\\x01ff5c") ++ pgCell("12:34:56.5") ++ pgCell("-9223372036854775808")) ++
        pgMsg('D', "\x00\x0b" ++ pgCell(null) ++ pgCell("") ++ pgCell("NaN") ++ pgCell("f") ++ pgCell("-Infinity") ++
            pgCell("infinity") ++ pgCell("0001-01-01 00:00:00 BC") ++ pgCell(null) ++ pgCell("\\001a\\\\b") ++ pgCell("24:00:00") ++ pgCell("0")) ++
        pgMsg('C', "SELECT 2\x00") ++ pgMsg('Z', "I"),
    pgMsg('E', "SERROR\x00VERROR\x00C40P01\x00Mdeadlock detected\x00\x00") ++ pgMsg('Z', "E"),
    pgMsg('R', "\x00\x00\x00\x05\x01\x02\x03\x04") ++ pgMsg('R', "\x00\x00\x00\x0aSCRAM-SHA-256\x00\x00") ++
        pgMsg('R', "\x00\x00\x00\x0br=abcdefXYZ,s=QSXCR+Q6sek8bf92,i=4096") ++
        pgMsg('R', "\x00\x00\x00\x0cv=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=") ++ pgMsg('R', "\x00\x00\x00\x00") ++
        pgMsg('S', "TimeZone\x00UTC\x00") ++ pgMsg('K', "\x00\x00\x00\x01\x00\x00\x00\x02") ++ pgMsg('Z', "I"),
    pgMsg('G', "\x00\x00\x01\x00\x00") ++ pgMsg('C', "COPY 42\x00") ++ pgMsg('C', "INSERT 0 5\x00") ++ pgMsg('Z', "T"),
};

test "fuzz: PostgreSQL backend messages survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzBackend, .{ .corpus = &fuzzBackend_corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzBackend, &fuzzBackend_corpus);
}
