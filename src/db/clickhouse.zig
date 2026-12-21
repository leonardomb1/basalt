//! ClickHouse over its HTTP interface (port 8123, or 8443 under TLS): a query is a
//! POST of its text, its rows read back as an Arrow IPC stream (`default_format =
//! ArrowStream`, so the query text is sent as written) and handed message by message
//! to the Arrow reader; a statement (`exec`) is a POST whose reply body is read and
//! dropped. The user, password and database go in `X-ClickHouse-*` headers, never in
//! the URL. Strings come back as Arrow strings and a `FixedString` as plain bytes
//! (`output_format_arrow_string_as_string`, `…_fixed_string_as_fixed_byte_array`).
//!
//! A failure the server knows of before it answers is an error status, its body the
//! server's message (`Code: 47. DB::Exception: …`), kept as the connection's
//! `last_error`. One met after rows have gone out (a `throwIf`, a memory limit) comes
//! within a `200 OK`: ClickHouse ends the body with a `__exception__` block holding
//! the message, which the stream reader meets where an IPC message should start and
//! reports. A body that ends before the stream's end-of-stream marker is an error too,
//! so a cut connection never reads as a shorter result.

const std = @import("std");
const sql = @import("sql.zig");
const types = @import("../lang/types.zig");
const Batch = @import("../exec/batch.zig").Batch;
const netconn = @import("../net/conn.zig");
const http_client = @import("../net/http_client.zig");
const HttpClient = @import("../net/http_std.zig");
const scheme = @import("../store/scheme.zig");
const arrow = @import("../format/arrow/read.zig");
const flatbuf = @import("../format/arrow/flatbuf.zig");
const wire = @import("wire.zig");
const msgfmt = @import("../base/msgfmt.zig");
const platform = @import("../base/platform.zig");
const trust = @import("../net/trust.zig");
const percent = @import("../base/percent.zig");
const arrow_write = @import("../format/arrow/write.zig");
const driver = @import("../exec/driver.zig");
const op = @import("../exec/op.zig");
const ast = @import("../lang/ast.zig");

pub const default_port: u16 = 8123;

pub const Options = struct {
    host: []const u8,
    port: u16 = default_port,
    user: []const u8 = "default",
    password: []const u8 = "",
    database: []const u8 = "",
    tls: sql.TlsMode = .off,
    timeouts: netconn.Timeouts = .{},
};

/// Every read's settings: rows as an Arrow stream, strings as Arrow strings, and a
/// `LEFT JOIN`'s unmatched side as NULL (`join_use_nulls`), as SQL has it, where
/// ClickHouse fills it with each type's default (0, '') unless told.
const read_settings = "default_format=ArrowStream&output_format_arrow_string_as_string=1&output_format_arrow_fixed_string_as_fixed_byte_array=0&join_use_nulls=1";

pub const Conn = struct {
    gpa: std.mem.Allocator,
    opts: Options,
    client: HttpClient,
    base: []const u8,
    err_buf: std.array_list.Managed(u8),
    last_error: []const u8 = "",
    /// The server's last error where the shared statement paths read it of every
    /// driver (`execute_on`, DML), as the wire drivers keep it.
    wire: struct { last_error: []const u8 = "", last_rerun: bool = false, last_gone: bool = false } = .{},
    /// The login's `SELECT 1` came back: requests are bounded by `query_timeout`
    /// rather than `connect_timeout`.
    logged_in: bool = false,
    /// A failed handshake had the client's CA bundle loaded or grown once already.
    tls_repaired: bool = false,

    /// A connection to `opts.host`, its login checked with `SELECT 1`; a refusal
    /// leaves the server's words as the error's note (`netconn.explain`). The
    /// connection keeps its own copies of the options' text, as a pooled one outlives
    /// the statement whose configuration opened it.
    pub fn connect(gpa: std.mem.Allocator, opts: Options) !*Conn {
        if (comptime !platform.net) return error.NetworkNotBuiltIn;
        netconn.clearNote();
        const self = try gpa.create(Conn);
        var own = opts;
        own.host = "";
        own.user = "";
        own.password = "";
        own.database = "";
        self.* = .{ .gpa = gpa, .opts = own, .client = http_client.initClient(gpa), .base = "", .err_buf = .init(gpa) };
        errdefer self.close();
        self.client.tls_verify = opts.tls != .insecure;
        self.client.io_timeout_s = opts.timeouts.connect_s;
        self.client.connect_timeout_s = null;
        self.base = try std.fmt.allocPrint(gpa, "{s}://{s}:{d}/", .{ if (opts.tls == .off) "http" else "https", opts.host, opts.port });
        self.opts.host = try gpa.dupe(u8, opts.host);
        self.opts.user = try gpa.dupe(u8, opts.user);
        self.opts.password = try gpa.dupe(u8, opts.password);
        self.opts.database = try gpa.dupe(u8, opts.database);
        self.exec("SELECT 1") catch |e| {
            if (self.last_error.len > 0) netconn.explain(e, self.last_error);
            return e;
        };
        self.logged_in = true;
        return self;
    }

    pub fn close(self: *Conn) void {
        const gpa = self.gpa;
        self.client.deinit();
        gpa.free(self.base);
        for ([_][]const u8{ self.opts.host, self.opts.user, self.opts.password, self.opts.database }) |x| gpa.free(x);
        self.err_buf.deinit();
        gpa.destroy(self);
    }

    fn setError(self: *Conn, msg: []const u8) void {
        self.err_buf.clearRetainingCapacity();
        self.err_buf.appendSlice(std.mem.trim(u8, msg, " \r\n")) catch {};
        self.last_error = self.err_buf.items;
        self.wire.last_error = self.last_error;
    }

    /// A POST of `text` to `?params`, its response head received; `error.ClickHouseQueryFailed`
    /// (the server's message kept) when the status is not 200.
    fn post(self: *Conn, x: *Exchange, text: []const u8, params: []const u8) !void {
        if (comptime !platform.net) return error.NetworkNotBuiltIn;
        const url = try std.fmt.allocPrint(x.arena.allocator(), "{s}?{s}", .{ self.base, params });
        const uri = scheme.parseUri(url) catch return error.InvalidUrl;
        var hs: [3]std.http.Header = undefined;
        var n: usize = 0;
        hs[n] = .{ .name = "X-ClickHouse-User", .value = self.opts.user };
        n += 1;
        if (self.opts.password.len > 0) {
            hs[n] = .{ .name = "X-ClickHouse-Key", .value = self.opts.password };
            n += 1;
        }
        if (self.opts.database.len > 0) {
            hs[n] = .{ .name = "X-ClickHouse-Database", .value = self.opts.database };
            n += 1;
        }
        const ro: HttpClient.RequestOptions = .{ .headers = .{ .accept_encoding = .omit, .content_type = .{ .override = "text/plain; charset=utf-8" } }, .privileged_headers = hs[0..n] };
        x.req = self.client.request(.POST, uri, ro) catch |e| blk: {
            if (e != error.TlsInitializationFailed) return e;
            if (!self.tls_repaired and http_client.repairClient(&self.client, uri)) {
                self.tls_repaired = true;
                if (self.client.request(.POST, uri, ro)) |r| break :blk r else |e2| if (e2 != error.TlsInitializationFailed) return e2;
            }
            self.setError(trust.handshakeWhy(x.arena.allocator()));
            netconn.explain(e, self.last_error);
            return e;
        };
        x.open = true;
        if (x.req.connection) |c| netconn.setIoTimeout(c.stream_reader.getStream().handle, if (self.logged_in) self.opts.timeouts.query_s else self.opts.timeouts.connect_s);
        self.exchange(x, text) catch |e| return self.ioFailed(x, e);
        var it = x.res.head.iterateHeaders();
        while (it.next()) |h| if (std.ascii.eqlIgnoreCase(h.name, "X-ClickHouse-Summary")) {
            x.summary = try x.arena.allocator().dupe(u8, h.value);
        };
        x.body = try http_client.decodedBody(x.arena.allocator(), &x.res, &x.transfer_buf);
        const code = @intFromEnum(x.res.head.status);
        if (code == 200) return;
        const all = x.body.allocRemaining(x.arena.allocator(), .limited(64 << 10)) catch "";
        const said = all[0 .. std.mem.indexOf(u8, all, "\n\n") orelse all.len];
        self.setError(if (said.len > 0) said else try std.fmt.allocPrint(x.arena.allocator(), "{s}: HTTP {d}", .{ self.base, code }));
        return if (code == 401 or code == 403 or std.mem.indexOf(u8, said, "AUTHENTICATION_FAILED") != null) error.ClickHouseAuthFailed else error.ClickHouseQueryFailed;
    }

    fn exchange(_: *Conn, x: *Exchange, text: []const u8) !void {
        x.req.transfer_encoding = .{ .content_length = text.len };
        var bw = try x.req.sendBodyUnflushed(&.{});
        try bw.writer.writeAll(text);
        try bw.end();
        try x.req.connection.?.flush();
        x.res = try x.req.receiveHead(&x.redirect_buf);
    }

    /// `e`, or `ConnectionTimedOut` when the socket's deadline fired: `connect_timeout`
    /// during the login, `query_timeout` after, each named with the host.
    fn ioFailed(self: *Conn, x: *Exchange, e: anyerror) anyerror {
        const c = x.req.connection orelse return e;
        if (!netconn.ioTimedOut(&c.stream_reader, &c.stream_writer)) return e;
        if (!self.logged_in) return netconn.loginTimedOut(self.opts.host, self.opts.port, "login", self.opts.timeouts.connect_s);
        self.setError(std.fmt.allocPrint(x.arena.allocator(), "{s}:{d}: no reply within query_timeout ({d} s)", .{ self.opts.host, self.opts.port, self.opts.timeouts.query_s }) catch "no reply within query_timeout");
        return error.ConnectionTimedOut;
    }

    pub fn exec(self: *Conn, text: []const u8) !void {
        var x = Exchange.init(self.gpa);
        defer x.deinit();
        try self.post(&x, text, "");
        _ = try x.body.discardRemaining();
    }

    /// `exec` of one statement, as `execute_on` and DML send them; the rows it
    /// changed are not reported over HTTP, so null.
    pub fn execBatch(self: *Conn, text: []const u8) !?u64 {
        try self.exec(text);
        return null;
    }

    /// `command` (an `INSERT … FORMAT ArrowStream`) sent with `body` as its data; the
    /// rows the server says it wrote (`X-ClickHouse-Summary`'s `written_rows`).
    pub fn insert(self: *Conn, command: []const u8, body: []const u8) !u64 {
        var x = Exchange.init(self.gpa);
        defer x.deinit();
        var params = std.array_list.Managed(u8).init(x.arena.allocator());
        try params.appendSlice("query=");
        try percent.encode(&params, command);
        try self.post(&x, body, params.items);
        _ = try x.body.discardRemaining();
        return writtenRows(x.summary) orelse 0;
    }

    pub fn queryCursor(self: *Conn, text: []const u8) !sql.Cursor {
        const cur = try self.gpa.create(Cursor);
        cur.* = .{ .conn = self, .x = Exchange.init(self.gpa), .buf = .init(self.gpa) };
        errdefer cur.free();
        try self.post(&cur.x, text, read_settings);
        cur.reader = try arrow.Reader.openFeed(cur.x.arena.allocator(), .{ .ctx = cur, .next = Cursor.feedNext }, null);
        return .{ .ptr = cur, .vtable = &cursor_vtable };
    }

    pub fn lastError(self: *Conn) []const u8 {
        return self.last_error;
    }

    pub fn sqlConn(self: *Conn) sql.Conn {
        return .{ .ptr = self, .vtable = &conn_vtable };
    }
};

/// One request and its response, freed together.
const Exchange = struct {
    arena: std.heap.ArenaAllocator,
    req: HttpClient.Request = undefined,
    res: HttpClient.Response = undefined,
    body: *std.Io.Reader = undefined,
    /// The reply's `X-ClickHouse-Summary`, copied before the body is read, as reading
    /// it reuses the buffer the head is in.
    summary: []const u8 = "",
    open: bool = false,
    redirect_buf: [1024]u8 = undefined,
    transfer_buf: [64 << 10]u8 = undefined,

    fn init(gpa: std.mem.Allocator) Exchange {
        return .{ .arena = .init(gpa) };
    }

    /// Ends the request; `whole` false (its body not read to the end) drops the
    /// connection rather than return it to the pool mid-reply.
    fn finish(self: *Exchange, whole: bool) void {
        if (self.open) {
            if (!whole) if (self.req.connection) |c| {
                c.closing = true;
            };
            self.req.deinit();
            self.open = false;
        }
    }

    fn deinit(self: *Exchange) void {
        self.finish(false);
        self.arena.deinit();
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

/// A query's rows: its response body read as an Arrow IPC stream.
const Cursor = struct {
    conn: *Conn,
    x: Exchange,
    /// The current message's header and body, until the next is read.
    buf: std.array_list.Managed(u8),
    reader: *arrow.Reader = undefined,
    /// The stream's end-of-stream marker was read.
    ended: bool = false,

    fn feedNext(p: *anyopaque) anyerror!?arrow.Fed {
        const self: *Cursor = @ptrCast(@alignCast(p));
        if (self.ended) return null;
        const r = self.x.body;
        var head: [4]u8 = undefined;
        r.readSliceAll(&head) catch |e| return self.cut(e);
        if (std.mem.readInt(u32, &head, .little) != 0xFFFFFFFF) return self.notArrow(&head);
        const len = r.takeInt(u32, .little) catch |e| return self.cut(e);
        if (len == 0) {
            self.ended = true;
            _ = r.discardRemaining() catch 0;
            return null;
        }
        if (len > wire.max_message) return self.tooLarge();
        try self.buf.resize(len);
        r.readSliceAll(self.buf.items) catch |e| return self.cut(e);
        const body_len = std.math.cast(usize, try (try flatbuf.Table.root(self.buf.items)).int(i64, 3, 0)) orelse return error.CorruptArrow;
        if (body_len > wire.max_message - len) return self.tooLarge();
        try self.buf.resize(len + body_len);
        r.readSliceAll(self.buf.items[len..]) catch |e| return self.cut(e);
        return .{ .meta = self.buf.items[0..len], .body = self.buf.items[len..] };
    }

    /// The body ended, or failed, inside the stream.
    fn cut(self: *Cursor, e: anyerror) anyerror {
        if (e == error.EndOfStream) {
            self.conn.setError("the ClickHouse reply ended before the end of its Arrow stream: the connection was cut, or the server stopped the query");
            return error.ClickHouseQueryFailed;
        }
        return self.conn.ioFailed(&self.x, e);
    }

    /// A message claiming more than `wire.max_message`, refused before room is made
    /// for it.
    fn tooLarge(self: *Cursor) anyerror {
        self.conn.setError("an Arrow message in the ClickHouse reply claims more than the 1 GiB one message may hold: the reply is corrupt, or its blocks are too wide; read fewer or narrower columns at a time");
        return error.ClickHouseQueryFailed;
    }

    /// What stands where an IPC message should start: the `__exception__` block of a
    /// query that failed mid-stream, whose message becomes the error.
    fn notArrow(self: *Cursor, head: []const u8) anyerror {
        var text = std.array_list.Managed(u8).init(self.conn.gpa);
        defer text.deinit();
        try text.appendSlice(head);
        try readSome(self.x.body, &text, 64 << 10);
        self.conn.setError(exceptionText(text.items) orelse "the ClickHouse reply is not an Arrow stream");
        return error.ClickHouseQueryFailed;
    }

    fn free(self: *Cursor) void {
        const gpa = self.conn.gpa;
        self.x.deinit();
        self.buf.deinit();
        gpa.destroy(self);
    }

    /// Ends the cursor; true when it read the stream to its end, so its connection
    /// serves another query.
    fn detach(p: *anyopaque) bool {
        const self: *Cursor = @ptrCast(@alignCast(p));
        const c = self.conn;
        const whole = self.ended;
        self.reader.close();
        self.x.finish(whole);
        self.free();
        if (!whole) c.close();
        return whole;
    }
};

/// Appends what `r` still holds to `out`, up to `max` bytes, a byte at a time so
/// what came before a failure is kept: after an exception ClickHouse closes the
/// connection without ending the chunked body, and a read asking past the bytes
/// that did arrive fails, dropping them.
fn readSome(r: *std.Io.Reader, out: *std.array_list.Managed(u8), max: usize) !void {
    while (out.items.len < max) {
        const b = r.takeByte() catch return;
        try out.append(b);
    }
}

/// `written_rows` of an `X-ClickHouse-Summary` (`{"read_rows":"3",…,"written_rows":"3",…}`).
fn writtenRows(summary: []const u8) ?u64 {
    const key = "\"written_rows\":\"";
    const at = std.mem.indexOf(u8, summary, key) orelse return null;
    const rest = summary[at + key.len ..];
    const end = std.mem.indexOfScalar(u8, rest, '"') orelse return null;
    return std.fmt.parseInt(u64, rest[0..end], 10) catch null;
}

/// A write's rows into a ClickHouse table, each segment of about `segment_bytes` one
/// `INSERT … FORMAT ArrowStream` of an Arrow stream of its batches, the server's
/// count of rows written checked against the rows sent. A segment is not sent again
/// after a failure: ClickHouse deduplicates a retried insert only in a replicated
/// table, so one whose reply was lost could land twice.
pub const InsertSink = struct {
    gpa: std.mem.Allocator,
    conn: *Conn,
    schema: types.Schema,
    command: []const u8,
    body: std.Io.Writer.Allocating,
    sw: ?arrow_write.StreamWriter = null,
    rows: u64 = 0,
    errctx: ?*op.ErrCtx = null,

    const segment_bytes = 32 << 20;
    const vtable = driver.sinkVTable(InsertSink);

    /// The sink into `table` (made first when absent, as `sql.createTableSql` makes
    /// it); `mode` is an append's by now, a REPLACE or UPSERT staged before it.
    pub fn open(gpa: std.mem.Allocator, conn: *Conn, table: []const u8, schema: types.Schema, mode: ast.WriteMode, redial: ?sql.Redial, lock: bool) !*InsertSink {
        _ = .{ redial, lock };
        var aa = std.heap.ArenaAllocator.init(gpa);
        defer aa.deinit();
        const a = aa.allocator();
        const qt = try sql.quoteIdent(a, .clickhouse, table);
        try conn.exec(try sql.createTableSql(a, .clickhouse, qt, schema, mode));
        const self = try gpa.create(InsertSink);
        errdefer gpa.destroy(self);
        const fields = try gpa.alloc(types.Schema.Field, schema.fields.len);
        var named: usize = 0;
        errdefer {
            for (fields[0..named]) |f| gpa.free(f.name);
            gpa.free(fields);
        }
        for (fields, schema.fields) |*o, f| {
            o.* = .{ .name = try gpa.dupe(u8, f.name), .ty = f.ty };
            named += 1;
        }
        const command = try std.fmt.allocPrint(gpa, "INSERT INTO {s} ({s}) FORMAT ArrowStream", .{ qt, try sql.colList(a, .clickhouse, schema) });
        self.* = .{ .gpa = gpa, .conn = conn, .schema = .{ .fields = fields }, .command = command, .body = .init(gpa) };
        return self;
    }

    pub fn sink(self: *InsertSink) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn writeBatch(self: *InsertSink, arena: std.mem.Allocator, b: Batch) !void {
        if (b.len == 0) return;
        if (self.sw == null) self.sw = try arrow_write.StreamWriter.init(self.gpa, &self.body.writer, self.schema, &.{});
        try self.sw.?.writeBatch(arena, b);
        self.rows += b.len;
        if (self.body.written().len >= segment_bytes) try self.send();
    }

    fn send(self: *InsertSink) !void {
        const w = &(self.sw orelse return);
        try w.finish();
        w.deinit();
        self.sw = null;
        defer {
            self.body.clearRetainingCapacity();
            self.rows = 0;
        }
        const n = self.conn.insert(self.command, self.body.written()) catch |e| {
            if (self.errctx) |ec| if (self.conn.last_error.len > 0) ec.set("{s}", .{self.conn.last_error});
            return e;
        };
        if (n != self.rows) {
            var buf: [128]u8 = undefined;
            self.conn.setError(std.fmt.bufPrint(&buf, "INSERT count mismatch: sent {d} rows, ClickHouse wrote {d}", .{ self.rows, n }) catch "INSERT count mismatch");
            return error.BulkCountMismatch;
        }
    }

    pub fn close(self: *InsertSink) !void {
        defer self.teardown();
        try self.send();
    }

    /// Drops the rows not yet sent; a segment sent is in the table.
    pub fn abort(self: *InsertSink) void {
        self.teardown();
    }

    fn teardown(self: *InsertSink) void {
        if (self.sw) |*w| w.deinit();
        self.body.deinit();
        for (self.schema.fields) |f| self.gpa.free(f.name);
        self.gpa.free(self.schema.fields);
        self.gpa.free(self.command);
        self.conn.close();
        self.gpa.destroy(self);
    }
};

test "clickhouse: written_rows is read from the summary header" {
    try std.testing.expectEqual(@as(?u64, 3), writtenRows("{\"read_rows\":\"3\",\"written_rows\":\"3\",\"written_bytes\":\"1568\"}"));
    try std.testing.expectEqual(@as(?u64, null), writtenRows("{}"));
}

/// The message of an `__exception__` block: its `Code: …` line.
fn exceptionText(text: []const u8) ?[]const u8 {
    if (std.mem.indexOf(u8, text, "__exception__") == null) return null;
    const at = std.mem.indexOf(u8, text, "Code: ") orelse return null;
    const end = std.mem.indexOfAnyPos(u8, text, at, "\r\n") orelse text.len;
    return text[at..end];
}

const cursor_vtable = sql.Cursor.VTable{
    .schema = struct {
        fn f(p: *anyopaque) types.Schema {
            return @as(*Cursor, @ptrCast(@alignCast(p))).reader.schema;
        }
    }.f,
    .nextBatch = struct {
        fn f(p: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
            const self: *Cursor = @ptrCast(@alignCast(p));
            return self.reader.next(arena);
        }
    }.f,
    .close = struct {
        fn f(p: *anyopaque) void {
            const self: *Cursor = @ptrCast(@alignCast(p));
            const c = self.conn;
            self.reader.close();
            self.x.finish(false);
            self.free();
            c.close();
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

test "clickhouse: an Arrow message claiming past 1 GiB is refused before room is made for it" {
    const gpa = std.testing.allocator;
    var fb = try flatbuf.Builder.init(gpa, 64);
    defer fb.deinit();
    try fb.startTable(5);
    try fb.addInt(i64, 3, 1 << 40);
    const meta = try fb.finish(try fb.endTable());
    var wide = std.array_list.Managed(u8).init(gpa);
    defer wide.deinit();
    try wide.appendSlice(&.{ 0xFF, 0xFF, 0xFF, 0xFF });
    var lb: [4]u8 = undefined;
    std.mem.writeInt(u32, &lb, @intCast(meta.len), .little);
    try wide.appendSlice(&lb);
    try wide.appendSlice(meta);
    const long_meta = [_]u8{ 0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x00, 0x00, 0x40 };
    for ([_][]const u8{ wide.items, &long_meta }) |stream| {
        var conn: Conn = .{ .gpa = gpa, .opts = .{ .host = "" }, .client = undefined, .base = "", .err_buf = .init(gpa) };
        defer conn.err_buf.deinit();
        var body = std.Io.Reader.fixed(stream);
        const cur = try gpa.create(Cursor);
        defer gpa.destroy(cur);
        cur.* = .{ .conn = &conn, .x = .init(gpa), .buf = .init(gpa) };
        defer cur.buf.deinit();
        cur.x.body = &body;
        try std.testing.expectError(error.ClickHouseQueryFailed, Cursor.feedNext(cur));
        try std.testing.expectEqualStrings("an Arrow message in the ClickHouse reply claims more than the 1 GiB one message may hold: the reply is corrupt, or its blocks are too wide; read fewer or narrower columns at a time", conn.last_error);
    }
}

test "clickhouse: closing a cursor closes its connection, as every driver's close does" {
    if (comptime !platform.net) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    const fields = [_]types.Schema.Field{.{ .name = "x", .ty = types.Type.init(.int).asNullable() }};
    var out = std.Io.Writer.Allocating.init(a);
    var sw = try arrow_write.StreamWriter.init(a, &out.writer, .{ .fields = &fields }, &.{});
    try sw.finish();
    const stream = try std.fmt.allocPrint(a, "HTTP/1.1 200 OK\r\ncontent-length: {d}\r\nconnection: close\r\n\r\n{s}", .{ out.written().len, out.written() });
    const Fake = @import("../testing/http_fake.zig").FakeServer;
    var srv: Fake = undefined;
    try srv.start(&.{ Fake.reply("200 OK", "", ""), stream });
    defer srv.stop();
    const conn = try Conn.connect(gpa, .{ .host = "127.0.0.1", .port = srv.listener.listen_address.getPort() });
    const cur = try conn.queryCursor("SELECT x");
    cur.close();
}

test "clickhouse: a mid-stream exception block yields its Code line" {
    const body = "\r\n__exception__\r\nahbrjjiagjvueuff\r\nCode: 395. DB::Exception: Value passed to 'throwIf' function is non-zero. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)\r\n294 ahbrjjiagjvueuff\r\n__exception__\r\n";
    try std.testing.expectEqualStrings("Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)", exceptionText(body).?);
    try std.testing.expect(exceptionText("garbage") == null);
}

/// A reply body read as a query's cursor reads it: framed message by message by
/// `feedNext` into the Arrow reader and every batch decoded, an `__exception__` block
/// where a message should start taken for the error; the summary header's parse too.
fn fuzzReply(_: void, input: []const u8) anyerror!void {
    const gpa = std.testing.allocator;
    std.mem.doNotOptimizeAway(exceptionText(input));
    std.mem.doNotOptimizeAway(writtenRows(input));
    var conn: Conn = .{ .gpa = gpa, .opts = .{ .host = "" }, .client = undefined, .base = "", .err_buf = .init(gpa) };
    defer conn.err_buf.deinit();
    var body = std.Io.Reader.fixed(input);
    const cur = try gpa.create(Cursor);
    cur.* = .{ .conn = &conn, .x = .init(gpa), .buf = .init(gpa) };
    defer cur.free();
    cur.x.body = &body;
    cur.reader = arrow.Reader.openFeed(cur.x.arena.allocator(), .{ .ctx = cur, .next = Cursor.feedNext }, null) catch return;
    defer cur.reader.close();
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    while (cur.reader.next(ar.allocator()) catch return) |_| {}
}

test "fuzz: ClickHouse reply bodies survive arbitrary bytes" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    const V = @import("../exec/value.zig").Value;
    const column = @import("../exec/column.zig");
    const fields = [_]types.Schema.Field{
        .{ .name = "i", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "b", .ty = types.Type.init(.bool) },
        .{ .name = "d", .ty = types.Type.decimal(18, 2) },
        .{ .name = "dt", .ty = types.Type.init(.date) },
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
        .{ .name = "f", .ty = types.Type.init(.float) },
        .{ .name = "by", .ty = types.Type.init(.bytes).asNullable() },
    };
    const schema = types.Schema{ .fields = &fields };
    const rows = [_][8]V{
        .{ .{ .int = 1 }, .{ .string = "ana" }, .{ .bool = true }, .{ .decimal = .{ .unscaled = 1050, .scale = 2 } }, .{ .date = 20000 }, .{ .timestamp = 1_700_000_000_000_000 }, .{ .float = 1.5 }, .{ .bytes = "\x00\xff" } },
        .{ .null, .null, .{ .bool = false }, .{ .decimal = .{ .unscaled = -3, .scale = 2 } }, .{ .date = -1 }, .{ .timestamp = 0 }, .{ .float = -2.25 }, .null },
    };
    const cols = try a.alloc(column.Column, fields.len);
    for (cols, 0..) |*c, k| {
        var b = column.Builder.init(a, fields[k].ty);
        for (rows) |r| try b.append(r[k]);
        c.* = try b.finish();
    }
    var out = std.Io.Writer.Allocating.init(a);
    var sw = try arrow_write.StreamWriter.init(a, &out.writer, schema, &.{});
    try sw.writeBatch(a, .{ .schema = &schema, .columns = cols, .len = rows.len });
    const head_len = out.written().len;
    try sw.finish();
    const whole = out.written();
    const corpus = [_][]const u8{
        whole,
        try std.mem.concat(a, u8, &.{ whole[0..head_len], "\r\n__exception__\r\nabc\r\nCode: 395. DB::Exception: boom\r\n3 abc\r\n__exception__\r\n" }),
        "{\"read_rows\":\"3\",\"written_rows\":\"3\",\"written_bytes\":\"1568\"}",
    };
    try std.testing.fuzz({}, fuzzReply, .{ .corpus = &corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzReply, &corpus);
}
