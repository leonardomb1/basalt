//! Minimal MySQL-protocol client: handshake, auth (mysql_native_password,
//! caching_sha2_password, mysql_clear_password), COM_QUERY with OK/ERR and text
//! result sets, and LOAD DATA LOCAL INFILE. Used by the StarRocks sink for DDL and
//! loads, and as a query source. Network-tested only against a live server; the
//! auth token math is unit-tested below.
//!
//! The three-byte length header caps one wire packet at 16 MB - 1; a larger
//! logical packet is a run of full packets ended by a short (possibly empty) one,
//! on both read and write. Sequence numbers come back from `writePacket` rather
//! than being bumped by one, so any oversized payload splits without
//! desynchronising either side.
//!
//! Column definitions keep charset and flags because they are the only signals
//! for unsigned and binary columns: `bigint unsigned` rides as an exact
//! decimal(20, 0) since a u64 does not fit i64, and BLOB/VAR_STRING/STRING under
//! the binary charset (63) are bytes, since annotating them UTF-8 wrote parquet
//! that Arrow and DuckDB reject.
//!
//! mysql_clear_password sends the password in the clear for the server (e.g.
//! LDAP or external auth) to validate, so it is sent only over `tls`.
//!
//! Every session runs in `time_zone = '+00:00'` (`session_time_zone`), so MySQL
//! converts a TIMESTAMP column to and from UTC on both read and write; DATETIME,
//! and StarRocks' and Doris' columns, which no session zone changes, are unaffected.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const sql = @import("sql.zig");
const types = @import("../lang/types.zig");
const column = @import("../exec/column.zig");
const cell = @import("../exec/cell.zig");
const Value = @import("../exec/value.zig").Value;
const Batch = @import("../exec/batch.zig").Batch;
const wire = @import("wire.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("../net/conn.zig");
const typemap = @import("typemap.zig");

/// utf8mb4_general_ci, so the session reads and writes four-byte UTF-8; utf8mb3
/// (33) turned an emoji into '?'.
const CHARSET_UTF8MB4 = 45;

const CLIENT_LONG_PASSWORD = 0x00000001;
const CLIENT_CONNECT_WITH_DB = 0x00000008;
const CLIENT_LOCAL_FILES = 0x00000080;
const CLIENT_PROTOCOL_41 = 0x00000200;
const CLIENT_SSL = 0x00000800;
const CLIENT_SECURE_CONNECTION = 0x00008000;
const CLIENT_PLUGIN_AUTH = 0x00080000;
/// SERVER_MORE_RESULTS_EXISTS: another statement's reply follows this one.
const server_more_results = 0x0008;

pub const Error = error{ MysqlAuthFailed, MysqlQueryFailed, MysqlProtocol } || std.mem.Allocator.Error;

/// Sent once a session is authenticated: a TIMESTAMP column reads, and a loaded or
/// pushed timestamp is stored and compared, in UTC, as basalt's timestamps are and
/// as a PostgreSQL session's (`TimeZone=UTC`) are, whatever the server's zone is.
/// The offset form needs no time-zone tables, where `'UTC'` can be refused.
pub const session_time_zone = "SET time_zone = '+00:00'";

pub const Conn = struct {
    wire: wire.Conn,
    meta_arena: std.heap.ArenaAllocator = undefined,
    cols: []MyCol = &.{},
    cur_schema: *types.Schema = undefined,
    done: bool = false,
    /// The status flags of the last OK or EOF packet, `SERVER_STATUS_IN_TRANS` among them.
    status: u16 = 0,
    ld_seq: u8 = 0,
    no_backslash: bool = false,

    /// The login phase runs from the dial through the session's time zone.
    pub fn connect(gpa: std.mem.Allocator, host: []const u8, port: u16, user: []const u8, password: []const u8, database: []const u8, tls_mode: sql.TlsMode, to: netconn.Timeouts) !*Conn {
        netconn.clearNote();
        const self = try wire.Conn.dial(Conn, gpa, host, port, to);
        errdefer self.close();
        self.login(host, user, password, database, tls_mode) catch |e| {
            if (e == error.MysqlAuthFailed) netconn.explain(e, self.wire.last_error);
            return self.wire.loginFailed(e, host, port);
        };
        self.wire.sessionUp();
        return self;
    }

    fn login(self: *Conn, host: []const u8, user: []const u8, password: []const u8, database: []const u8, tls_mode: sql.TlsMode) !void {
        const seq = try self.readPacket();
        const hs = try parseHandshake(self.wire.msg.items);

        var rseq = seq + 1;
        if (tls_mode != .off) {
            try self.writeSslRequest(rseq, database);
            try self.wire.startTls(host, tls_mode, "");
            rseq += 1;
        }

        if (hs.plugin == .clear and password.len > 0 and self.wire.tls == null) return self.clearRefused();
        try self.writeHandshakeResponse(rseq, user, password, database, hs.salt, hs.plugin);

        while (true) {
            rseq = try self.readPacket();
            const p = self.wire.msg.items;
            if (p.len == 0) return error.MysqlProtocol;
            switch (p[0]) {
                0x00 => {
                    self.no_backslash = noBackslashEscapes(p);
                    break;
                },
                0xff => {
                    try self.serverError(p);
                    return error.MysqlAuthFailed;
                },
                0xfe => {
                    const sw = parseAuthSwitch(p);
                    if (password.len == 0) {
                        _ = try self.writePacket(rseq +% 1, "");
                    } else switch (sw.plugin orelse return error.MysqlAuthFailed) {
                        .native => {
                            const token = mysqlAuthToken(password, &sw.salt);
                            _ = try self.writePacket(rseq +% 1, &token);
                        },
                        .caching_sha2 => {
                            const token = cachingSha2Token(password, &sw.salt);
                            _ = try self.writePacket(rseq +% 1, &token);
                        },
                        .clear => {
                            if (self.wire.tls == null) return self.clearRefused();
                            try self.writeClearPassword(rseq +% 1, password);
                        },
                    }
                },
                0x01 => {
                    if (p.len >= 2 and p[1] == 3) continue;
                    if (p.len >= 2 and p[1] == 4) {
                        if (self.wire.tls == null) {
                            try self.wire.setError("caching_sha2_password full auth needs `tls` (or a warmed server-side cache)");
                            return error.MysqlAuthFailed;
                        }
                        const pw = try self.wire.gpa.alloc(u8, password.len + 1);
                        defer self.wire.gpa.free(pw);
                        @memcpy(pw[0..password.len], password);
                        pw[password.len] = 0;
                        _ = try self.writePacket(rseq +% 1, pw);
                        continue;
                    }
                    return error.MysqlProtocol;
                },
                else => return error.MysqlProtocol,
            }
        }
        try self.exec(session_time_zone);
        if (self.no_backslash) try self.exec("SET SESSION sql_mode = REPLACE(@@SESSION.sql_mode, 'NO_BACKSLASH_ESCAPES', '')");
    }

    /// Run a statement for its effect (DDL, a SET). Errors on an ERR packet; a result
    /// set it returns is read to its end and dropped, so the next statement reads its
    /// own reply rather than this one's rows.
    pub fn exec(self: *Conn, stmt: []const u8) !void {
        _ = try self.query(stmt);
        const p = self.wire.msg.items;
        if (p.len == 0) return error.MysqlProtocol;
        if (p[0] == 0xff) {
            try self.serverError(p);
            return error.MysqlQueryFailed;
        }
        if (p[0] == 0x00 or p[0] == 0xfe) return;
        var head: Pkt = .{ .p = p };
        const ncol = try columnCount(&head);
        for (0..ncol + 1) |_| _ = try self.readPacket();
        while (true) {
            _ = try self.readPacket();
            const r = self.wire.msg.items;
            if (r.len > 0 and r[0] == 0xfe and r.len < 9) return;
            if (r.len > 0 and r[0] == 0xff) {
                try self.serverError(r);
                return error.MysqlQueryFailed;
            }
        }
    }

    /// Run `text`, one statement or several, for its effect, returning the rows the
    /// statements changed. Several need the session's multi-statement option, asked
    /// for with COM_SET_OPTION; a server that refuses it gets the text as one
    /// statement, so several fail with its own message. Each statement's reply is
    /// read, a result set to its end and dropped, while the server says more follow;
    /// an error ends the batch there, as the server stops running it there.
    pub fn execBatch(self: *Conn, text: []const u8) !?u64 {
        try self.multiStatements();
        _ = try self.query(text);
        var changed: u64 = 0;
        while (true) {
            const p = self.wire.msg.items;
            if (p.len == 0 or p[0] == 0xfb) return error.MysqlProtocol;
            if (p[0] == 0xff) {
                try self.serverError(p);
                return error.MysqlQueryFailed;
            }
            if (p[0] == 0x00) {
                changed += parseOkAffected(p) orelse 0;
                self.noteStatus(p);
            } else {
                var head: Pkt = .{ .p = p };
                const ncol = try columnCount(&head);
                for (0..ncol + 1) |_| _ = try self.readPacket();
                while (true) {
                    _ = try self.readPacket();
                    const r = self.wire.msg.items;
                    if (r.len > 0 and r[0] == 0xfe and r.len < 9) {
                        self.noteStatus(r);
                        break;
                    }
                    if (r.len > 0 and r[0] == 0xff) {
                        try self.serverError(r);
                        return error.MysqlQueryFailed;
                    }
                }
            }
            if (self.status & server_more_results == 0) return changed;
            _ = try self.readPacket();
        }
    }

    /// COM_SET_OPTION turning multi-statements on for the session; a refusal leaves
    /// the session as it was.
    fn multiStatements(self: *Conn) !void {
        _ = try self.writePacket(0, &.{ 0x1b, 0x00, 0x00 });
        _ = try self.readPacket();
    }

    /// Send the `LOAD DATA LOCAL INFILE` query and wait for the server's local infile
    /// request (first byte 0xFB); data then streams via `loadDataChunk` and `loadDataEnd`.
    pub fn loadDataStart(self: *Conn, cmd: []const u8) !void {
        const rseq = try self.query(cmd);
        const p = self.wire.msg.items;
        if (p.len > 0 and p[0] == 0xff) {
            try self.serverError(p);
            return error.MysqlQueryFailed;
        }
        if (p.len == 0 or p[0] != 0xfb) return error.MysqlProtocol;
        self.ld_seq = rseq +% 1;
    }

    pub fn loadDataChunk(self: *Conn, data: []const u8) !void {
        if (data.len == 0) return;
        self.ld_seq = try self.writePacket(self.ld_seq, data);
    }

    /// Empty packet ends the data; then reads the server's OK/ERR and returns the OK
    /// packet's affected-rows count.
    pub fn loadDataEnd(self: *Conn) !u64 {
        _ = try self.writePacket(self.ld_seq, "");
        _ = try self.readPacket();
        const p = self.wire.msg.items;
        if (p.len > 0 and p[0] == 0xff) {
            try self.serverError(p);
            return error.MysqlQueryFailed;
        }
        return parseOkAffected(p) orelse error.MysqlProtocol;
    }

    pub fn close(self: *Conn) void {
        self.wire.close(self);
    }

    /// An ERR packet `p` as the last error, rerunnable or ending the connection by its code.
    fn serverError(self: *Conn, p: []const u8) !void {
        try self.wire.serverError(errMessage(p), .{ .rerun = rerunCode(p), .gone = goneCode(p) });
    }

    /// The status flags of an EOF (`fe`) or OK (`00`) packet.
    fn noteStatus(self: *Conn, p: []const u8) void {
        if (p.len == 0) return;
        if (p[0] == 0xfe and p.len >= 5 and p.len < 9) {
            self.status = std.mem.readInt(u16, p[3..5], .little);
            return;
        }
        var r: Pkt = .{ .p = p, .i = 1 };
        _ = lenencInt(&r) catch return;
        _ = lenencInt(&r) catch return;
        self.status = r.int(u16) catch return;
    }

    /// Whether the connection sits outside a transaction, so it holds no lock (an
    /// open one keeps a metadata lock on every table it read) and may serve another query.
    pub fn idle(self: *const Conn) bool {
        return self.status & 0x0001 == 0;
    }

    /// COM_QUERY with `stmt`, returning the sequence number of the server's first reply.
    fn query(self: *Conn, stmt: []const u8) !u8 {
        const payload = try self.wire.gpa.alloc(u8, stmt.len + 1);
        defer self.wire.gpa.free(payload);
        payload[0] = 0x03;
        @memcpy(payload[1..], stmt);
        _ = try self.writePacket(0, payload);
        return self.readPacket();
    }

    pub fn sqlConn(self: *Conn) sql.Conn {
        return .{ .ptr = self, .vtable = &sql_vtable };
    }

    pub fn queryCursor(self: *Conn, stmt: []const u8) !sql.Cursor {
        return sql.openTextCursor(self, stmt, &cursor_vtable);
    }

    pub fn openCursor(self: *Conn, stmt: []const u8) !void {
        const ma = self.meta_arena.allocator();
        _ = try self.query(stmt);
        const first = self.wire.msg.items;
        if (first.len == 0) return error.MysqlProtocol;
        if (first[0] == 0xff) {
            try self.serverError(first);
            return error.MysqlQueryFailed;
        }
        if (first[0] == 0x00 or first[0] == 0xfe) {
            self.noteStatus(first);
            self.cols = &.{};
            const empty = try ma.create(types.Schema);
            empty.* = .{ .fields = &.{} };
            self.cur_schema = empty;
            self.done = true;
            return;
        }

        var head: Pkt = .{ .p = first };
        const ncol = try columnCount(&head);
        self.cols = try ma.alloc(MyCol, ncol);
        for (0..ncol) |k| {
            _ = try self.readPacket();
            self.cols[k] = try parseColDef(ma, self.wire.msg.items);
        }
        _ = try self.readPacket();

        const fields = try ma.alloc(types.Schema.Field, ncol);
        for (self.cols, 0..) |c, k| fields[k] = .{ .name = c.name, .ty = c.engine_type };
        const sch = try ma.create(types.Schema);
        sch.* = .{ .fields = fields };
        self.cur_schema = sch;
        self.done = false;
    }

    /// One result-set packet, classified for `sql.fetchTextBatch`: a row (values
    /// appended), the end of the stream, or a server error.
    pub fn nextRow(self: *Conn, _: std.mem.Allocator, builders: []column.Builder) !sql.RowStep {
        _ = try self.readPacket();
        const p = self.wire.msg.items;
        if (p.len > 0 and p[0] == 0xfe and p.len < 9) {
            self.noteStatus(p);
            return .end;
        }
        if (p.len > 0 and p[0] == 0xff) {
            try self.serverError(p);
            return error.MysqlQueryFailed;
        }
        var r: Pkt = .{ .p = p };
        for (self.cols, builders) |c, *b| {
            const text = try lenencStrOrNull(&r) orelse {
                try b.appendNull();
                continue;
            };
            if (c.mtype == 0x10) {
                try b.appendInt(decodeBits(text));
                continue;
            }
            c.conv(b, text) catch |e| {
                if (e == error.UnparseableNumber)
                    try self.wire.printError("column `{s}`: unparseable {s} value \"{s}\"", .{ c.name, @tagName(c.engine_type.kind), text });
                return e;
            };
        }
        return .row;
    }

    const max_payload: usize = 0xFFFFFF;

    /// One logical packet, reassembled from its wire packets. Reading only the first
    /// once left the continuations queued, so a 20 MB `longtext` broke the query and then
    /// the socket.
    fn readPacket(self: *Conn) !u8 {
        return readLogical(self.wire.rd(), &self.wire.msg, max_logical);
    }

    /// Writes `payload` as a packet run starting at `seq`, returning the next sequence
    /// number. Masking the length into three bytes instead desynchronised the server.
    fn writePacket(self: *Conn, seq: u8, payload: []const u8) !u8 {
        const w = self.wire.wr();
        var off: usize = 0;
        var s = seq;
        while (true) {
            const n = @min(max_payload, payload.len - off);
            const header = [4]u8{
                @intCast(n & 0xff),
                @intCast((n >> 8) & 0xff),
                @intCast((n >> 16) & 0xff),
                s,
            };
            try w.writeAll(&header);
            try w.writeAll(payload[off..][0..n]);
            off += n;
            s +%= 1;
            if (n < max_payload) break;
        }
        try self.wire.flush();
        return s;
    }

    const Handshake = struct { salt: [20]u8, plugin: AuthPlugin };

    /// Version, thread id, salt part 1, filler, capabilities, charset, status,
    /// auth data length, reserved, salt part 2 and its NUL, then the plugin name.
    fn parseHandshake(p: []const u8) !Handshake {
        var r: Pkt = .{ .p = p };
        if (try r.int(u8) != 10) return error.MysqlProtocol;
        _ = try r.cstr();
        try r.skip(4);
        var salt: [20]u8 = undefined;
        @memcpy(salt[0..8], try r.bytes(8));
        try r.skip(19);
        @memcpy(salt[8..20], try r.bytes(12));
        var plugin: AuthPlugin = .native;
        if (r.left() > 1) {
            try r.skip(1);
            plugin = pluginByName(std.mem.sliceTo(r.rest(), 0)) orelse .native;
        }
        return .{ .salt = salt, .plugin = plugin };
    }

    fn capsFor(self: *Conn, database: []const u8) u32 {
        var caps: u32 = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH | CLIENT_LONG_PASSWORD | CLIENT_LOCAL_FILES;
        if (database.len > 0) caps |= CLIENT_CONNECT_WITH_DB;
        if (self.wire.tls != null) caps |= CLIENT_SSL;
        return caps;
    }

    /// The SSLRequest packet: the fixed 32-byte prefix of the handshake response. Its
    /// caps must match the full response sent after the TLS handshake.
    fn writeSslRequest(self: *Conn, seq: u8, database: []const u8) !void {
        var out = std.array_list.Managed(u8).init(self.wire.gpa);
        defer out.deinit();
        const w = out.writer();
        try w.writeInt(u32, self.capsFor(database) | CLIENT_SSL, .little);
        try w.writeInt(u32, 0x01000000, .little);
        try w.writeByte(CHARSET_UTF8MB4);
        try w.writeByteNTimes(0, 23);
        _ = try self.writePacket(seq, out.items);
    }

    fn writeClearPassword(self: *Conn, seq: u8, password: []const u8) !void {
        const pw = try self.wire.gpa.alloc(u8, password.len + 1);
        defer self.wire.gpa.free(pw);
        @memcpy(pw[0..password.len], password);
        pw[password.len] = 0;
        _ = try self.writePacket(seq, pw);
    }

    /// mysql_clear_password puts the password on the wire as is, so it goes only
    /// over TLS: a server, or anyone between, asking for it on a plain connection
    /// is refused, as libmysqlclient refuses it unless told otherwise.
    fn clearRefused(self: *Conn) error{ MysqlAuthFailed, OutOfMemory } {
        try self.wire.setError("the server asks for the password in clear text (mysql_clear_password) on a connection without TLS; set `tls = 'require'` (or 'insecure' for a self-signed certificate)");
        return error.MysqlAuthFailed;
    }

    fn writeHandshakeResponse(self: *Conn, seq: u8, user: []const u8, password: []const u8, database: []const u8, salt: [20]u8, plugin: AuthPlugin) !void {
        const caps = self.capsFor(database);

        var out = std.array_list.Managed(u8).init(self.wire.gpa);
        defer out.deinit();
        const w = out.writer();

        try w.writeInt(u32, caps, .little);
        try w.writeInt(u32, 0x01000000, .little);
        try w.writeByte(CHARSET_UTF8MB4);
        try w.writeByteNTimes(0, 23);
        try w.writeAll(user);
        try w.writeByte(0);

        if (password.len == 0) {
            try w.writeByte(0);
        } else switch (plugin) {
            .native => {
                const token = mysqlAuthToken(password, &salt);
                try w.writeByte(20);
                try w.writeAll(&token);
            },
            .caching_sha2 => {
                const token = cachingSha2Token(password, &salt);
                try w.writeByte(32);
                try w.writeAll(&token);
            },
            .clear => {
                try w.writeByte(@intCast(password.len + 1));
                try w.writeAll(password);
                try w.writeByte(0);
            },
        }

        if (database.len > 0) {
            try w.writeAll(database);
            try w.writeByte(0);
        }
        try w.writeAll(plugin.name());
        try w.writeByte(0);

        _ = try self.writePacket(seq, out.items);
    }
};

pub const AuthPlugin = enum {
    native,
    caching_sha2,
    clear,

    fn name(self: AuthPlugin) []const u8 {
        return switch (self) {
            .native => "mysql_native_password",
            .caching_sha2 => "caching_sha2_password",
            .clear => "mysql_clear_password",
        };
    }
};

fn pluginByName(s: []const u8) ?AuthPlugin {
    if (std.mem.eql(u8, s, "mysql_native_password")) return .native;
    if (std.mem.eql(u8, s, "caching_sha2_password")) return .caching_sha2;
    if (std.mem.eql(u8, s, "mysql_clear_password")) return .clear;
    return null;
}

/// caching_sha2_password: SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) ++ nonce), digest
/// then nonce, the opposite order of mysql_native_password.
pub fn cachingSha2Token(password: []const u8, salt: []const u8) [32]u8 {
    const Sha256 = std.crypto.hash.sha2.Sha256;
    var h1: [32]u8 = undefined;
    Sha256.hash(password, &h1, .{});
    var h2: [32]u8 = undefined;
    Sha256.hash(&h1, &h2, .{});

    var ctx = Sha256.init(.{});
    ctx.update(&h2);
    ctx.update(salt);
    var h3: [32]u8 = undefined;
    ctx.final(&h3);

    var out: [32]u8 = undefined;
    for (&out, 0..) |*b, i| b.* = h1[i] ^ h3[i];
    return out;
}

const AuthSwitch = struct { plugin: ?AuthPlugin, salt: [20]u8 };

/// Total on its own: with no plugin-name byte `p[1..name_end]` would underflow, so
/// it guards that even though today's caller already does.
fn parseAuthSwitch(p: []const u8) AuthSwitch {
    if (p.len < 2) return .{ .plugin = null, .salt = std.mem.zeroes([20]u8) };
    var i: usize = 1;
    const name_end = std.mem.indexOfScalarPos(u8, p, i, 0) orelse p.len;
    const plugin = pluginByName(p[i..name_end]);
    i = name_end + 1;
    var salt: [20]u8 = std.mem.zeroes([20]u8);
    const n = @min(@as(usize, 20), p.len -| i);
    if (n > 0) @memcpy(salt[0..n], p[i .. i + n]);
    return .{ .plugin = plugin, .salt = salt };
}

const LD_FLUSH_BYTES = 1 << 20;

const LoadDataProto = struct {
    pub const Connection = Conn;
    pub const dialect: sql.Dialect = .mysql;
    pub const stmt = "LOAD DATA";

    pub fn command(arena: std.mem.Allocator, qtable: []const u8, schema: types.Schema) ![]const u8 {
        return msgfmt.allocPrint(arena, "LOAD DATA LOCAL INFILE 'pipe' INTO TABLE {s} CHARACTER SET utf8mb4 ({s})", .{ qtable, try sql.colList(arena, .mysql, schema) });
    }

    pub fn appendBatch(w: anytype, _: std.mem.Allocator, batch: Batch) !void {
        try sql.appendBulkText(w, batch, .{ .bool_true = "1", .bool_false = "0" });
    }

    pub fn send(conn: *Conn, cmd: []const u8, data: []const u8, rows: u64) !u64 {
        _ = rows;
        try conn.loadDataStart(cmd);
        var off: usize = 0;
        while (off < data.len) {
            const chunk = @min(data.len - off, LD_FLUSH_BYTES);
            try conn.loadDataChunk(data[off .. off + chunk]);
            off += chunk;
        }
        return conn.loadDataEnd();
    }
};

pub const LoadDataSink = sql.BulkSink(LoadDataProto);

/// Whether an OK packet's status says the session reads `\\` as an ordinary character
/// (`SERVER_STATUS_NO_BACKSLASH_ESCAPES`), which every literal basalt sends escapes.
fn noBackslashEscapes(p: []const u8) bool {
    if (p.len < 2 or p[0] != 0x00) return false;
    var r: Pkt = .{ .p = p, .i = 1 };
    _ = lenencInt(&r) catch return false;
    _ = lenencInt(&r) catch return false;
    const status = r.int(u16) catch return false;
    return status & server_status_no_backslash_escapes != 0;
}

const server_status_no_backslash_escapes = 0x0200;

/// OK packet to affected-rows count (header 0x00, then affected_rows lenenc).
fn parseOkAffected(p: []const u8) ?u64 {
    if (p.len < 2 or p[0] != 0x00) return null;
    var r: Pkt = .{ .p = p, .i = 1 };
    return lenencInt(&r) catch null;
}

test "parseOkAffected: small and lenenc counts, non-OK header" {
    try std.testing.expectEqual(@as(?u64, 3), parseOkAffected(&.{ 0x00, 0x03, 0x00, 0x00 }));
    try std.testing.expectEqual(@as(?u64, 300), parseOkAffected(&.{ 0x00, 0xfc, 0x2c, 0x01 }));
    try std.testing.expectEqual(@as(?u64, null), parseOkAffected(&.{ 0xff, 0x03 }));
    try std.testing.expectEqual(@as(?u64, null), parseOkAffected(&.{0x00}));
}

/// ER_LOCK_DEADLOCK (1213) or ER_LOCK_WAIT_TIMEOUT (1205), both rolling back no more
/// than the statement or its transaction, which may then run again.
fn rerunCode(p: []const u8) bool {
    if (p.len < 3) return false;
    const code = std.mem.readInt(u16, p[1..3], .little);
    return code == 1213 or code == 1205;
}

test "an ERR packet is rerunnable by its code: a deadlock or a lock wait timeout, not a duplicate key" {
    try std.testing.expect(rerunCode("\xff\xbd\x04#40001Deadlock found when trying to get lock"));
    try std.testing.expect(rerunCode("\xff\xb5\x04#HY000Lock wait timeout exceeded"));
    try std.testing.expect(!rerunCode("\xff\x26\x04#23000Duplicate entry"));
    try std.testing.expect(!rerunCode("\xff"));
    try std.testing.expect(goneCode("\xff\xbf\x0f#HY000The client was disconnected by the server because of inactivity"));
    try std.testing.expect(goneCode("\xff\x87\x07#70100Connection was killed"));
    try std.testing.expect(!goneCode("\xff\xbd\x04#40001Deadlock"));
}

/// ER_SERVER_SHUTDOWN (1053), ER_CONNECTION_KILLED (1927) or
/// ER_CLIENT_INTERACTION_TIMEOUT (4031): the server is closing the connection.
fn goneCode(p: []const u8) bool {
    if (p.len < 3) return false;
    const code = std.mem.readInt(u16, p[1..3], .little);
    return code == 1053 or code == 1927 or code == 4031;
}

fn errMessage(p: []const u8) []const u8 {
    if (p.len < 3) return "mysql error";
    var i: usize = 3;
    if (p.len > 3 and p[3] == '#') i = 9;
    if (i > p.len) return "mysql error";
    return p[i..];
}

const sql_vtable = sql.connVTable(Conn);
const cursor_vtable = sql.textCursorVTable(Conn);

/// Fold a BIT column's big-endian bytes into an int (BIT(64) max; longer inputs
/// keep the low 64 bits).
fn decodeBits(raw: []const u8) i64 {
    var v: u64 = 0;
    for (raw[raw.len -| 8..]) |b| v = (v << 8) | b;
    return @bitCast(v);
}

test "pluginByName round-trips the supported auth plugins" {
    inline for (.{ AuthPlugin.native, AuthPlugin.caching_sha2, AuthPlugin.clear }) |pl| {
        try std.testing.expectEqual(pl, pluginByName(pl.name()).?);
    }
    try std.testing.expect(pluginByName("sha256_password") == null);
}

test "decodeBits folds big-endian BIT bytes" {
    try std.testing.expectEqual(@as(i64, 0), decodeBits(""));
    try std.testing.expectEqual(@as(i64, 5), decodeBits("\x05"));
    try std.testing.expectEqual(@as(i64, 1), decodeBits("\x01"));
    try std.testing.expectEqual(@as(i64, 256), decodeBits("\x01\x00"));
    try std.testing.expectEqual(@as(i64, 0xA1B2), decodeBits("\xA1\xB2"));
}

test "caching_sha2_password token matches a known vector" {
    var salt: [20]u8 = undefined;
    for (&salt, 0..) |*b, i| b.* = @intCast(i + 1);
    const tok = cachingSha2Token("foobar", &salt);
    var expect: [32]u8 = undefined;
    _ = try std.fmt.hexToBytes(&expect, "b8d219ce85485ca1b632dba17e782bb0a42698fad919896ff91e86c9896489fd");
    try std.testing.expectEqualSlices(u8, &expect, &tok);
}

test "a logical packet past its limit is refused before room is made for it" {
    var buf = std.array_list.Managed(u8).init(std.testing.allocator);
    defer buf.deinit();
    var one = std.Io.Reader.fixed("\x02\x00\x00\x07hi");
    try std.testing.expectEqual(@as(u8, 7), try readLogical(&one, &buf, max_logical));
    try std.testing.expectEqualStrings("hi", buf.items);
    var claimed = std.Io.Reader.fixed("\xff\xff\xff\x00");
    try std.testing.expectError(error.MysqlProtocol, readLogical(&claimed, &buf, 1 << 20));
    try std.testing.expect(buf.capacity < 1 << 20);
}

test "lenenc integers: inline, 2/3/8-byte forms, truncation errors" {
    var r: Pkt = .{ .p = "\xfa" };
    try std.testing.expectEqual(@as(u64, 0xfa), try lenencInt(&r));
    r = .{ .p = "\xfc\x34\x12" };
    try std.testing.expectEqual(@as(u64, 0x1234), try lenencInt(&r));
    try std.testing.expectEqual(@as(usize, 3), r.i);
    r = .{ .p = "\xfd\x03\x02\x01" };
    try std.testing.expectEqual(@as(u64, 0x010203), try lenencInt(&r));
    r = .{ .p = "\xfe\x01\x02\x03\x04\x05\x06\x07\x08" };
    try std.testing.expectEqual(@as(u64, 0x0807060504030201), try lenencInt(&r));
    r = .{ .p = "" };
    try std.testing.expectError(error.MysqlProtocol, lenencInt(&r));
    r = .{ .p = "\xfc\x34" };
    try std.testing.expectError(error.MysqlProtocol, lenencInt(&r));
}

test "lenenc strings: value, 0xfb NULL marker, truncation" {
    var r: Pkt = .{ .p = "\x03abcrest" };
    try std.testing.expectEqualStrings("abc", (try lenencStrOrNull(&r)).?);
    try std.testing.expectEqual(@as(usize, 4), r.i);
    r = .{ .p = "\xfb" };
    try std.testing.expectEqual(@as(?[]const u8, null), try lenencStrOrNull(&r));
    try std.testing.expectEqual(@as(usize, 1), r.i);
    r = .{ .p = "\x05ab" };
    try std.testing.expectError(error.MysqlProtocol, lenencStr(&r));
}

test "ERR packet message extraction, with and without sql-state" {
    try std.testing.expectEqualStrings("Access denied", errMessage("\xff\x15\x04#28000Access denied"));
    try std.testing.expectEqualStrings("boom", errMessage("\xff\x15\x04boom"));
    try std.testing.expectEqualStrings("mysql error", errMessage("\xff\x15"));
}

test "parseColDef decodes a column definition packet" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const pkt = "\x03def" ++ "\x02db" ++ "\x01t" ++ "\x01t" ++ "\x06amount" ++ "\x06amount" ++
        "\x0c" ++ "\x21\x00" ++ "\x0b\x00\x00\x00" ++ "\xf6" ++ "\x00\x00" ++ "\x02" ++ "\x00\x00";
    const c = try parseColDef(a, pkt);
    try std.testing.expectEqualStrings("amount", c.name);
    try std.testing.expectEqual(@as(u8, 0xf6), c.mtype);
    try std.testing.expectEqual(@as(u8, 2), c.decimals);
    try std.testing.expectEqual(types.TypeKind.decimal, c.engine_type.kind);
    try std.testing.expectEqual(@as(u8, 2), c.engine_type.scale);
}

test "engineTypeFor maps MySQL wire types to engine types" {
    try std.testing.expectEqual(types.TypeKind.int, engineTypeFor(0x03, 0, 0, 33).kind);
    try std.testing.expectEqual(types.TypeKind.int, engineTypeFor(0x08, 0, 0, 33).kind);
    try std.testing.expectEqual(types.TypeKind.float, engineTypeFor(0x05, 0, 0, 33).kind);
    try std.testing.expectEqual(types.TypeKind.date, engineTypeFor(0x0a, 0, 0, 33).kind);
    try std.testing.expectEqual(types.TypeKind.timestamp, engineTypeFor(0x0c, 0, 0, 33).kind);
    try std.testing.expectEqual(types.TypeKind.string, engineTypeFor(0xfd, 0, 0, 33).kind);
    try std.testing.expect(engineTypeFor(0x03, 0, 0, 33).nullable);
    try std.testing.expectEqual(types.TypeKind.decimal, engineTypeFor(0x08, 0, 0x0020, 63).kind);
    try std.testing.expectEqual(types.TypeKind.bytes, engineTypeFor(0xfd, 0, 0, 63).kind);
    try std.testing.expectEqual(types.TypeKind.bytes, engineTypeFor(0xfc, 0, 0, 63).kind);
}

test "engineTypeFor equals its pre-typemap body for every type byte, flag, charset and scale" {
    const Orig = struct {
        /// `engineTypeFor` at 10e697a, before the kind came from `typemap`.
        fn pinnedEngineTypeFor(mtype: u8, decimals: u8, flags: u16, charset: u16) types.Type {
            const unsigned = flags & 0x0020 != 0;
            const binary = charset == 63;
            return (switch (mtype) {
                0x08 => if (unsigned) types.Type.decimal(20, 0) else types.Type.init(.int),
                0x01, 0x02, 0x03, 0x09, 0x0d => types.Type.init(.int),
                0x04, 0x05 => types.Type.init(.float),
                0x00, 0xf6 => types.Type.decimal(38, decimals),
                0x0a => types.Type.init(.date),
                0x07, 0x0c => types.Type.init(.timestamp),
                0x10 => types.Type.init(.int),
                0xfb, 0xfc, 0xfd, 0xfe => if (binary) types.Type.init(.bytes) else types.Type.init(.string),
                else => types.Type.init(.string),
            }).asNullable();
        }
    };
    for (0..256) |m| {
        const mtype: u8 = @intCast(m);
        for ([_]u16{ 0, 0x0020, 0x0021, 0xFFFF, 0xFFDF }) |f| for ([_]u16{ 0, 33, 63, 0xFFFF }) |c| for ([_]u8{ 0, 2, 30, 38, 255 }) |d| {
            try std.testing.expectEqual(Orig.pinnedEngineTypeFor(mtype, d, f, c), engineTypeFor(mtype, d, f, c));
        };
    }
}

test "parseAuthSwitch extracts the plugin and its trailing salt" {
    const payload = "\xfe" ++ "mysql_native_password" ++ "\x00" ++ "ABCDEFGHIJKLMNOPQRST";
    const sw = parseAuthSwitch(payload);
    try std.testing.expectEqual(AuthPlugin.native, sw.plugin.?);
    try std.testing.expectEqualStrings("ABCDEFGHIJKLMNOPQRST", &sw.salt);
    try std.testing.expectEqual(AuthPlugin.clear, parseAuthSwitch("\xfe" ++ "mysql_clear_password" ++ "\x00").plugin.?);
    try std.testing.expect(parseAuthSwitch("\xfe" ++ "sha256_password" ++ "\x00").plugin == null);
}

const MyCol = struct {
    name: []const u8,
    mtype: u8,
    decimals: u8,
    engine_type: types.Type,
    conv: cell.Converter,
};

fn parseColDef(arena: std.mem.Allocator, p: []const u8) !MyCol {
    var r: Pkt = .{ .p = p };
    for (0..4) |_| _ = try lenencStr(&r);
    const name = try lenencStr(&r);
    _ = try lenencStr(&r);
    _ = try lenencInt(&r);
    const charset = try r.int(u16);
    try r.skip(4);
    const mtype = try r.int(u8);
    const flags = try r.int(u16);
    const decimals = try r.int(u8);
    const ty = engineTypeFor(mtype, decimals, flags, charset);
    return .{ .name = try arena.dupe(u8, name), .mtype = mtype, .decimals = decimals, .engine_type = ty, .conv = cell.converter(ty.kind, cell.wire) };
}

/// The kind from `typemap`; a BIGINT UNSIGNED is `unsignedType`'s decimal, a
/// DECIMAL takes the column's `decimals` as its scale.
fn engineTypeFor(mtype: u8, decimals: u8, flags: u16, charset: u16) types.Type {
    const w = typemap.Wire.mysql(mtype, flags, charset);
    const kind = typemap.readKind(.mysql, w).?;
    return (if (kind != .decimal)
        types.Type.init(kind)
    else if (w.unsigned)
        types.unsignedType(64)
    else
        types.Type.decimal(38, decimals)).asNullable();
}

/// Far above MySQL's 4096 columns per table, short of what a lying count could make us allocate.
const max_columns = 1 << 16;

/// A result set's column count, refused past `max_columns` before anything is sized by it.
fn columnCount(r: *Pkt) !usize {
    const n = try lenencInt(r);
    if (n > max_columns) return error.MysqlProtocol;
    return @intCast(n);
}

test "a column count past the cap is refused" {
    var r: Pkt = .{ .p = "\x03" };
    try std.testing.expectEqual(@as(usize, 3), try columnCount(&r));
    r = .{ .p = "\xfd\x00\x00\x01" };
    try std.testing.expectEqual(@as(usize, 1 << 16), try columnCount(&r));
    r = .{ .p = "\xfd\x01\x00\x01" };
    try std.testing.expectError(error.MysqlProtocol, columnCount(&r));
    r = .{ .p = "\xfe\xff\xff\xff\xff\xff\xff\xff\xff" };
    try std.testing.expectError(error.MysqlProtocol, columnCount(&r));
}
/// The largest `max_allowed_packet` MySQL accepts.
const max_logical: usize = 1 << 30;

/// Reassembles one logical packet into `buf` from its 16 MiB wire packets, refusing
/// one longer than `limit` before reserving room for it.
fn readLogical(r: *std.Io.Reader, buf: *std.array_list.Managed(u8), limit: usize) !u8 {
    buf.clearRetainingCapacity();
    while (true) {
        var header: [4]u8 = undefined;
        try r.readSliceAll(&header);
        const len: usize = @as(usize, header[0]) | (@as(usize, header[1]) << 8) | (@as(usize, header[2]) << 16);
        const base = buf.items.len;
        if (len > limit - base) return error.MysqlProtocol;
        try buf.resize(base + len);
        try r.readSliceAll(buf.items[base..][0..len]);
        if (len < Conn.max_payload) return header[3];
    }
}

const Pkt = wire.Reader(.little, error.MysqlProtocol);

fn lenencInt(r: *Pkt) !u64 {
    const b = try r.int(u8);
    if (b < 0xfb) return b;
    const raw = try r.bytes(if (b == 0xfc) 2 else if (b == 0xfd) 3 else 8);
    var v: u64 = 0;
    for (raw, 0..) |x, k| v |= @as(u64, x) << @intCast(k * 8);
    return v;
}

fn lenencStr(r: *Pkt) ![]const u8 {
    return r.bytes(std.math.cast(usize, try lenencInt(r)) orelse return error.MysqlProtocol);
}

/// A lenenc string, or null for the 0xfb NULL marker.
fn lenencStrOrNull(r: *Pkt) !?[]const u8 {
    if (r.left() > 0 and r.p[r.i] == 0xfb) {
        r.i += 1;
        return null;
    }
    return try lenencStr(r);
}

/// Every parser here reads a packet body before authentication has proven anything
/// about the peer; a lenenc walk must never leave the buffer.
fn fuzzPackets(_: void, input: []const u8) anyerror!void {
    _ = parseOkAffected(input);
    _ = errMessage(input);
    _ = parseAuthSwitch(input);
    _ = decodeBits(input);
    var r: Pkt = .{ .p = input };
    while (r.left() > 0) {
        const before = r.i;
        _ = lenencStrOrNull(&r) catch break;
        if (r.i == before) break;
    }
}

const fuzzPackets_corpus = [_][]const u8{
    "\x00\x05\x00\x02\x00",
    "\xff\x28\x04#42000oops",
    "\xfe" ++ "caching_sha2_password" ++ "\x00" ++ "12345678",
    "\x03abc\xfb\x02xy",
    "\xfe\xff\xff\xff\xff\xff\xff\xff\xff",
};

test "fuzz: wire packet parsers survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzPackets, .{ .corpus = &fuzzPackets_corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzPackets, &fuzzPackets_corpus);
}

/// mysql_native_password: SHA1(pw) XOR SHA1(salt ++ SHA1(SHA1(pw))).
pub fn mysqlAuthToken(password: []const u8, salt: []const u8) [20]u8 {
    const Sha1 = std.crypto.hash.Sha1;
    var h1: [20]u8 = undefined;
    Sha1.hash(password, &h1, .{});
    var h2: [20]u8 = undefined;
    Sha1.hash(&h1, &h2, .{});

    var ctx = Sha1.init(.{});
    ctx.update(salt);
    ctx.update(&h2);
    var h3: [20]u8 = undefined;
    ctx.final(&h3);

    var out: [20]u8 = undefined;
    for (&out, 0..) |*b, i| b.* = h1[i] ^ h3[i];
    return out;
}

test "mysql_native_password token matches a known vector" {
    var salt: [20]u8 = undefined;
    for (&salt, 0..) |*b, i| b.* = @intCast(i + 1);
    const tok = mysqlAuthToken("foobar", &salt);
    var expect: [20]u8 = undefined;
    _ = try std.fmt.hexToBytes(&expect, "e419caeec63ade5aeb8e0f8bbb2ac2d86b183350");
    try std.testing.expectEqualSlices(u8, &expect, &tok);
    var salt2 = salt;
    salt2[0] ^= 0xFF;
    try std.testing.expect(!std.mem.eql(u8, &tok, &mysqlAuthToken("foobar", &salt2)));
}

test "a server asking for the password in clear text on a plain connection is refused before it is sent" {
    const http_fake = @import("../testing/http_fake.zig");
    var listener = try http_fake.listen(1);
    defer listener.deinit();
    const Srv = struct {
        fn serve(l: *std.net.Server, got: *[256]u8, n: *usize) void {
            const conn = l.accept() catch return;
            defer conn.stream.close();
            var body: [128]u8 = undefined;
            var w = std.Io.Writer.fixed(&body);
            w.writeAll("\x0a8.0\x00\x01\x00\x00\x00abcdefgh\x00\x00\xff\x21\x00\x00\x08\x80\x15") catch return;
            w.writeAll(&([_]u8{0} ** 10)) catch return;
            w.writeAll("ijklmnopqrst\x00mysql_clear_password\x00") catch return;
            const len = w.buffered().len;
            const hdr = [4]u8{ @intCast(len & 0xff), @intCast(len >> 8), 0, 0 };
            conn.stream.writeAll(&hdr) catch return;
            conn.stream.writeAll(w.buffered()) catch return;
            n.* = conn.stream.read(got) catch 0;
        }
    };
    var got: [256]u8 = undefined;
    var n: usize = 0;
    const t = try std.Thread.spawn(.{}, Srv.serve, .{ &listener, &got, &n });
    const port = listener.listen_address.getPort();
    try std.testing.expectError(error.MysqlAuthFailed, Conn.connect(std.testing.allocator, "127.0.0.1", port, "u", "s3cret", "", .off, .{}));
    t.join();
    try std.testing.expect(std.mem.indexOf(u8, got[0..n], "s3cret") == null);
}

test "a session is set to UTC before connect returns, so a TIMESTAMP reads as PostgreSQL's does" {
    const http_fake = @import("../testing/http_fake.zig");
    var listener = try http_fake.listen(1);
    defer listener.deinit();
    const Srv = struct {
        fn readFull(s: std.net.Stream, out: []u8) !void {
            var got: usize = 0;
            while (got < out.len) {
                const k = try s.read(out[got..]);
                if (k == 0) return error.EndOfStream;
                got += k;
            }
        }
        fn packet(s: std.net.Stream, buf: []u8) ![]u8 {
            var hdr: [4]u8 = undefined;
            try readFull(s, &hdr);
            const len: usize = @as(usize, hdr[0]) | (@as(usize, hdr[1]) << 8) | (@as(usize, hdr[2]) << 16);
            if (len > buf.len) return error.TooLong;
            try readFull(s, buf[0..len]);
            return buf[0..len];
        }
        fn send(s: std.net.Stream, seq: u8, body: []const u8) !void {
            const hdr = [4]u8{ @intCast(body.len & 0xff), @intCast(body.len >> 8), 0, seq };
            try s.writeAll(&hdr);
            try s.writeAll(body);
        }
        fn serve(l: *std.net.Server, first: *[256]u8, n: *usize) void {
            const conn = l.accept() catch return;
            defer conn.stream.close();
            var body: [128]u8 = undefined;
            var w = std.Io.Writer.fixed(&body);
            w.writeAll("\x0a8.0\x00\x01\x00\x00\x00abcdefgh\x00\x00\xff\x21\x00\x00\x08\x80\x15") catch return;
            w.writeAll(&([_]u8{0} ** 10)) catch return;
            w.writeAll("ijklmnopqrst\x00mysql_native_password\x00") catch return;
            send(conn.stream, 0, w.buffered()) catch return;
            var buf: [1024]u8 = undefined;
            _ = packet(conn.stream, &buf) catch return;
            send(conn.stream, 2, "\x00\x00\x00\x02\x00\x00\x00") catch return;
            const q = packet(conn.stream, &buf) catch return;
            n.* = @min(q.len, first.len);
            @memcpy(first[0..n.*], q[0..n.*]);
            send(conn.stream, 1, "\x00\x00\x00\x02\x00\x00\x00") catch return;
        }
    };
    var first: [256]u8 = undefined;
    var n: usize = 0;
    const t = try std.Thread.spawn(.{}, Srv.serve, .{ &listener, &first, &n });
    const port = listener.listen_address.getPort();
    const c = Conn.connect(std.testing.allocator, "127.0.0.1", port, "u", "", "", .off, .{});
    if (c) |x| x.close() else |_| {}
    t.join();
    _ = try c;
    try std.testing.expectEqualStrings("\x03SET time_zone = '+00:00'", first[0..n]);
}

test "exec reads a result set to its end, so the next statement reads its own reply" {
    const http_fake = @import("../testing/http_fake.zig");
    var listener = try http_fake.listen(1);
    defer listener.deinit();
    const Srv = struct {
        fn readFull(s: std.net.Stream, out: []u8) !void {
            var got: usize = 0;
            while (got < out.len) {
                const k = try s.read(out[got..]);
                if (k == 0) return error.EndOfStream;
                got += k;
            }
        }
        fn packet(s: std.net.Stream, buf: []u8) ![]u8 {
            var hdr: [4]u8 = undefined;
            try readFull(s, &hdr);
            const len: usize = @as(usize, hdr[0]) | (@as(usize, hdr[1]) << 8) | (@as(usize, hdr[2]) << 16);
            if (len > buf.len) return error.TooLong;
            try readFull(s, buf[0..len]);
            return buf[0..len];
        }
        fn send(s: std.net.Stream, seq: u8, body: []const u8) !void {
            const hdr = [4]u8{ @intCast(body.len & 0xff), @intCast(body.len >> 8), 0, seq };
            try s.writeAll(&hdr);
            try s.writeAll(body);
        }
        fn serve(l: *std.net.Server) void {
            const conn = l.accept() catch return;
            defer conn.stream.close();
            var body: [128]u8 = undefined;
            var w = std.Io.Writer.fixed(&body);
            w.writeAll("\x0a8.0\x00\x01\x00\x00\x00abcdefgh\x00\x00\xff\x21\x00\x00\x08\x80\x15") catch return;
            w.writeAll(&([_]u8{0} ** 10)) catch return;
            w.writeAll("ijklmnopqrst\x00mysql_native_password\x00") catch return;
            send(conn.stream, 0, w.buffered()) catch return;
            var buf: [1024]u8 = undefined;
            _ = packet(conn.stream, &buf) catch return;
            send(conn.stream, 2, "\x00\x00\x00\x02\x00\x00\x00") catch return;
            _ = packet(conn.stream, &buf) catch return;
            send(conn.stream, 1, "\x00\x00\x00\x02\x00\x00\x00") catch return;
            _ = packet(conn.stream, &buf) catch return;
            send(conn.stream, 1, "\x01") catch return;
            send(conn.stream, 2, "\x03def\x00\x00\x00\x01c\x00\x0c\x21\x00\x01\x00\x00\x00\xfd\x00\x00\x00\x00\x00") catch return;
            send(conn.stream, 3, "\xfe\x00\x00\x02\x00") catch return;
            send(conn.stream, 4, "\x01a") catch return;
            send(conn.stream, 5, "\xfe\x00\x00\x02\x00") catch return;
            _ = packet(conn.stream, &buf) catch return;
            send(conn.stream, 1, "\xff\x28\x04#42000second refused") catch return;
        }
    };
    const t = try std.Thread.spawn(.{}, Srv.serve, .{&listener});
    defer t.join();
    const c = try Conn.connect(std.testing.allocator, "127.0.0.1", listener.listen_address.getPort(), "u", "", "", .off, .{});
    defer c.close();
    try c.exec("SHOW VARIABLES LIKE 'x'");
    try std.testing.expectError(error.MysqlQueryFailed, c.exec("DROP TABLE t"));
}

test "noBackslashEscapes reads the OK packet's status, past its two lenenc counts" {
    try std.testing.expect(noBackslashEscapes(&.{ 0x00, 0x00, 0x00, 0x02, 0x02, 0x00, 0x00 }));
    try std.testing.expect(!noBackslashEscapes(&.{ 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00 }));
    try std.testing.expect(noBackslashEscapes(&.{ 0x00, 0xfc, 0x10, 0x27, 0x05, 0x00, 0x02 }));
    try std.testing.expect(!noBackslashEscapes(&.{ 0xff, 0x00, 0x00, 0x02, 0x02 }));
    try std.testing.expect(!noBackslashEscapes(&.{ 0x00, 0x00 }));
}
