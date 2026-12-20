//! Source and sink resolution: connector-name dispatch, connection config
//! (SQL, AAD, NTLM, StarRocks), split planning, and the parallel sink specs.
//!
//! The `csv` connector covers every file path, so a file's format comes from an
//! explicit `format` hint, else its extension: without that a `.parquet` path was
//! memory-mapped and parsed as CSV text, and a `.parquet` target written as CSV.
//! Summary labels follow the same rule, so telemetry does not report parquet as
//! csv. A file sink truncates unless the write says `APPEND`, which is refused
//! where bytes cannot be added (a parquet footer, a block blob).
//!
//! Parallel writes: a split pipeline's sink runs its DDL (and an overwrite's
//! DELETE or TRUNCATE) once at plan time, then each lane opens its own Stream
//! Load stream (shared run_id, lane-distinct labels) or SQL connection. That is
//! safe because splits are disjoint key ranges, so no two lanes write the same
//! key. Append and overwrite take the dialect's bulk loader (COPY, LOAD DATA,
//! INSERT BULK); upsert takes the generic INSERT sink, the only one that can
//! redial on a transient error, since the bulk loaders are mid-protocol streams.
//! Postgres COPY benchmarks faster serial, so it is not split. Other sinks (CSV)
//! share one sink behind a mutex.
//!
//! A SQL read is narrowed to the columns later stages need when that is provable,
//! and only ever to a superset, so a wrong guess fails at the source rather than
//! quietly. `SELECT * EXCEPT (...)` is resolved with a zero-row probe so unwanted
//! wide columns never leave the server.
//!
//! The parts are in connect/: `source.zig` and `sink.zig` open reads and writes,
//! `sql_read.zig` shapes what a SQL read sends, `dbconfig.zig` connects a database,
//! `facts.zig` asks a catalog, `lane_sink.zig` gives each parallel lane its sink, and
//! `register.zig` registers SFTP and SMB connections.

const std = @import("std");
const platform = @import("../base/platform.zig");
const msgfmt = @import("../base/msgfmt.zig");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const op = @import("../exec/op.zig");
const Batch = @import("../exec/batch.zig").Batch;
const csv = @import("../format/csv.zig");
const pqdecode = @import("../format/parquet/read.zig");
const table_builtins = @import("connect/table_builtins.zig");
const folder = @import("../store/folder.zig");
const lake = @import("../format/lake/table.zig");
const pqwrite = @import("../format/parquet/write.zig");
const arrowread = @import("../format/arrow/read.zig");
const driver = @import("../exec/driver.zig");
const registry = @import("connect/registry.zig");
const tds = @import("../db/sqlserver/tds.zig");
const mysql = @import("../db/mysql.zig");
const flight = @import("../db/flight/client.zig");
const clickhouse = @import("../db/clickhouse.zig");
const postgres = @import("../db/postgres.zig");
const sql = @import("../db/sql.zig");
const http_client = @import("../net/http_client.zig");
const split = @import("connect/split.zig");
const analyze = @import("analyze.zig");

pub const DbAuth = @import("env.zig").DbAuth;
const DbConfig = @import("env.zig").DbConfig;
const Env = @import("env.zig").Env;
pub const SqlKind = @import("env.zig").SqlKind;

pub const DiscardSink = struct {
    fn writeBatch(_: *anyopaque, _: std.mem.Allocator, _: Batch) anyerror!void {}
    fn close(_: *anyopaque) anyerror!void {}
    fn abort(_: *anyopaque) void {}
    const vtable = driver.Sink.VTable{ .writeBatch = writeBatch, .close = close, .abort = abort };
    var unit: u8 = 0;
    pub fn sink() driver.Sink {
        return .{ .ptr = &unit, .vtable = &vtable };
    }

    fn countBatch(ptr: *anyopaque, _: std.mem.Allocator, b: Batch) anyerror!void {
        const bytes: *platform.Atomic(u64) = @ptrCast(@alignCast(ptr));
        _ = bytes.fetchAdd(b.heapBytes(), .monotonic);
    }
    const counting_vtable = driver.Sink.VTable{ .writeBatch = countBatch, .close = close, .abort = abort };

    /// A sink adding what it is handed to `bytes`, the rows' size before any encoding,
    /// for a report of what a run would have written.
    pub fn counting(bytes: *platform.Atomic(u64)) driver.Sink {
        return .{ .ptr = bytes, .vtable = &counting_vtable };
    }
};

pub const SplitCtx = struct {
    gpa: std.mem.Allocator,
    kind: SqlKind,
    cfg: DbConfig,
    base_sql: []const u8,
    proj_select: ?[]const u8 = null,
    where_extra: ?[]const u8 = null,
    report: ?sql.Report = null,
    want: ?*const types.Schema = null,
    prof: ?*@import("../exec/profile.zig").Profile = null,
    pool: ?*@import("connect/pool.zig").Pool = null,
    /// How each range reaches the source, and the snapshot it reads under (`split.Reach`).
    reach: split.Reach = .{},

    /// The query a lane sends for range `pred`.
    pub fn rangeQuery(self: *const SplitCtx, arena: std.mem.Allocator, pred: []const u8) ![]const u8 {
        return split.rangeQuery(arena, self.base_sql, self.reach, self.proj_select, pred, self.where_extra);
    }

    /// What EXPLAIN ANALYZE says the lanes sent, the query once for every range.
    pub fn sentNote(self: *const SplitCtx, arena: std.mem.Allocator) ![]const u8 {
        if (!self.reach.inner) return msgfmt.allocPrint(arena, "once per key range: {s}", .{self.base_sql});
        if (self.reach.own_where.len == 0) return msgfmt.allocPrint(arena, "once per page range: {s}", .{self.base_sql});
        return msgfmt.allocPrint(arena, "once per page range: {s} WHERE {s}", .{ self.base_sql, self.reach.own_where });
    }
};

const ReadReport = struct {
    errctx: *op.ErrCtx,
    connector: []const u8,

    fn f(ctx: *anyopaque, e: anyerror, msg: []const u8) void {
        const self: *ReadReport = @ptrCast(@alignCast(ctx));
        self.errctx.set("{s} read failed ({s}): {s}", .{ self.connector, @errorName(e), msg });
    }
};

pub fn readReport(env: *Env, connector: []const u8) !sql.Report {
    const r = try env.arena.create(ReadReport);
    r.* = .{ .errctx = env.errctx, .connector = connector };
    return .{ .ctx = r, .f = ReadReport.f };
}

/// The concrete driver for one `SqlKind`: `connect` (sqlserver via `tdsConnect`)
/// and its `Bulk` sink. Comptime, so callers reach the concrete conn type with
/// `switch (kind) { inline else => |k| ... }`.
pub fn SqlDriver(comptime kind: SqlKind) type {
    return switch (kind) {
        .postgres => struct {
            pub const Bulk = postgres.CopySink;
            pub fn connect(gpa: std.mem.Allocator, cfg: DbConfig) !*postgres.Conn {
                if (comptime !platform.net) return error.NetworkNotBuiltIn;
                return postgres.Conn.connect(gpa, cfg.host, cfg.port, cfg.user, cfg.password, cfg.database, cfg.tls, cfg.timeouts()) catch |e| return sql.onWire(e);
            }
        },
        .mysql => struct {
            pub const Bulk = mysql.LoadDataSink;
            pub fn connect(gpa: std.mem.Allocator, cfg: DbConfig) !*mysql.Conn {
                if (comptime !platform.net) return error.NetworkNotBuiltIn;
                return mysql.Conn.connect(gpa, cfg.host, cfg.port, cfg.user, cfg.password, cfg.database, cfg.tls, cfg.timeouts()) catch |e| return sql.onWire(e);
            }
        },
        .sqlserver => struct {
            pub const Bulk = tds.BulkSink;
            pub fn connect(gpa: std.mem.Allocator, cfg: DbConfig) !*tds.Conn {
                if (comptime !platform.net) return error.NetworkNotBuiltIn;
                return tdsConnect(gpa, cfg) catch |e| return sql.onWire(e);
            }
        },
        .clickhouse => struct {
            pub const Bulk = clickhouse.InsertSink;
            pub fn connect(gpa: std.mem.Allocator, cfg: DbConfig) !*clickhouse.Conn {
                if (comptime !platform.net) return error.NetworkNotBuiltIn;
                return clickhouse.Conn.connect(gpa, .{
                    .host = cfg.host,
                    .port = cfg.port,
                    .user = if (cfg.user.len > 0) cfg.user else "default",
                    .password = cfg.password,
                    .database = cfg.database,
                    .tls = cfg.tls,
                    .timeouts = cfg.timeouts(),
                }) catch |e| return sql.onWire(e);
            }
        },
    };
}

/// A StarRocks or Doris connection (`arrow_flight_port` set) whose reads go over
/// Arrow Flight SQL to that port, its statements over MySQL to `cfg.port`.
fn connectFlight(gpa: std.mem.Allocator, cfg: DbConfig) !sql.Conn {
    if (comptime !platform.net) return error.NetworkNotBuiltIn;
    const c = flight.Conn.connect(gpa, .{
        .host = cfg.host,
        .port = cfg.arrow_flight_port,
        .user = cfg.user,
        .password = cfg.password,
        .database = cfg.database,
        .timeouts = cfg.timeouts(),
        .mysql_port = cfg.port,
        .tls = cfg.tls,
    }) catch |e| return sql.onWire(e);
    return c.sqlConn();
}

pub fn connectSql(gpa: std.mem.Allocator, kind: SqlKind, cfg: DbConfig) !sql.Conn {
    if (cfg.arrow_flight_port != 0) return connectFlight(gpa, cfg);
    switch (kind) {
        inline else => |k| return (try SqlDriver(k).connect(gpa, cfg)).sqlConn(),
    }
}

/// `conn` in a read-only transaction that sees the database as snapshot `id` does,
/// exported by the transaction a page-range plan holds open.
fn importSnapshot(conn: sql.Conn, id: []const u8) !void {
    var buf: [128]u8 = undefined;
    try conn.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    try conn.exec(std.fmt.bufPrint(&buf, "SET TRANSACTION SNAPSHOT '{s}'", .{id}) catch return error.InvalidSnapshot);
}

/// A connection for a query, from the run's pool of idle ones when it has one.
pub fn pooledSql(gpa: std.mem.Allocator, pool: ?*@import("connect/pool.zig").Pool, kind: SqlKind, cfg: DbConfig) !sql.Conn {
    const p = pool orelse return connectSql(gpa, kind, cfg);
    return p.acquire(kind, cfg);
}

pub fn openSplitSource(ctx_ptr: *anyopaque, gpa: std.mem.Allocator, pred: []const u8) anyerror!driver.Source {
    const ctx: *SplitCtx = @ptrCast(@alignCast(ctx_ptr));
    const q = try ctx.rangeQuery(gpa, pred);
    defer gpa.free(q);
    return openSqlQuery(ctx, gpa, q);
}

/// One range's query, checked against `want`, the columns the lanes were planned
/// on, when set, and read under the plan's snapshot when it has one. A query that
/// fails to open reports the server's words, or a fired `query_timeout` with the
/// host, as a serial read does.
pub fn openSqlQuery(ctx: *const SplitCtx, gpa: std.mem.Allocator, query: []const u8) anyerror!driver.Source {
    const conn = try connectSql(gpa, ctx.kind, ctx.cfg);
    if (ctx.reach.snapshot) |id| importSnapshot(conn, id) catch |e| {
        if (ctx.report) |r| if (conn.lastError().len > 0) r.f(r.ctx, e, conn.lastError());
        conn.close();
        return e;
    };
    const s = sql.Source.open(gpa, conn, query) catch |e| {
        if (ctx.report) |r| if (conn.lastError().len > 0) r.f(r.ctx, e, conn.lastError());
        conn.close();
        return e;
    };
    s.report = ctx.report;
    if (ctx.want) |want| {
        errdefer s.close();
        try sameColumns(ctx.report, want.*, s.schema());
    }
    return s.source();
}

/// A key range whose query came back with fewer columns, or a column of another
/// type, than the probe read is an error: the lanes would read its values as the
/// probed types. Extra trailing columns (a split key taken back) are not read.
fn sameColumns(report: ?sql.Report, want: types.Schema, got: types.Schema) !void {
    var buf: [256]u8 = undefined;
    var names: [64]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&names);
    const msg = if (got.fields.len < want.fields.len)
        msgfmt.clipPrint(&buf, "a key range's query returned {d} columns, the probe {d}", .{ got.fields.len, want.fields.len })
    else for (want.fields, got.fields[0..want.fields.len]) |w, g| {
        if (w.ty.eql(g.ty)) continue;
        break msgfmt.clipPrint(&buf, "a key range's query returned column {s} as {s}, the probe as {s}", .{ g.name, try g.ty.name(fba.allocator()), try w.ty.name(fba.allocator()) });
    } else return;
    if (report) |r| r.f(r.ctx, error.SplitSchemaChanged, msg);
    return error.SplitSchemaChanged;
}

pub const buildParallelSink = @import("connect/lane_sink.zig").buildParallelSink;
pub const opensPerLane = @import("connect/lane_sink.zig").opensPerLane;
pub const ConstSource = @import("connect/source.zig").ConstSource;
pub const openSource = @import("connect/source.zig").openSource;
pub const openSourceProjected = @import("connect/source.zig").openSourceProjected;
pub const resolveFolder = @import("connect/source.zig").resolveFolder;
pub const resolveFolderFmt = @import("connect/source.zig").resolveFolderFmt;
pub const FolderRead = @import("connect/source.zig").FolderRead;
pub const noteParquet = @import("connect/formats_open.zig").noteParquet;
const tdsConnect = @import("connect/dbconfig.zig").tdsConnect;
pub const selectListFor = @import("connect/sql_read.zig").selectListFor;
pub const projectSqlRead = @import("connect/sql_read.zig").projectSqlRead;
pub const exceptColumns = @import("connect/sql_read.zig").exceptColumns;
pub const exceptPastFilters = @import("connect/sql_read.zig").exceptPastFilters;
pub const probedSchema = @import("connect/sql_read.zig").probedSchema;
pub const sqlWithWhere = @import("connect/sql_read.zig").sqlWithWhere;
pub const sqlDescForStage = @import("connect/sql_read.zig").sqlDescForStage;
pub const planSplit = @import("connect/sql_read.zig").planSplit;
pub const columnFacts = @import("connect/facts.zig").columnFacts;
pub const factsIfWanted = @import("connect/facts.zig").factsIfWanted;
pub const resolveUpsertKeys = @import("connect/sink.zig").resolveUpsertKeys;
pub const icebergKeyed = @import("connect/sink.zig").icebergKeyed;
pub const guardFileFormat = @import("connect/sink.zig").guardFileFormat;
pub const openSink = @import("connect/sink.zig").openSink;
pub const registerSftp = @import("connect/register.zig").registerSftp;
pub const registerFtp = @import("connect/register.zig").registerFtp;
pub const registerAzure = @import("connect/register.zig").registerAzure;
pub const registerIceberg = @import("connect/register.zig").registerIceberg;
pub const registerSmb = @import("connect/register.zig").registerSmb;

/// Gates the mmap'd parallel fast paths of a local CSV or NDJSON file; a `.parquet`
/// path shares the `csv` connector and must not be parsed as text.
pub fn isLocalCsvRead(rd: ast.Read) bool {
    if (!std.mem.eql(u8, rd.connector, "csv")) return false;
    return switch (rd.form) {
        .path => |p| !csv.CsvReader.isUrl(p) and !folder.isMany(p) and switch (analyze.readFormat(p, null)) {
            .csv, .json => true,
            else => false,
        },
        else => false,
    };
}

/// A `lines()`, `fixed()`, `split()` or `chunks()` read, which may map for lanes.
pub fn isRecordRead(rd: ast.Read) bool {
    return rd.form == .builtin and table_builtins.of(rd.form.builtin).mode != null;
}

/// A read of a folder, a local pattern's files or an Iceberg metadata file
/// (`lake.isTablePath`), resolved through `resolveFolder`.
pub fn isFolderRead(rd: ast.Read) bool {
    if (!std.mem.eql(u8, rd.connector, "csv")) return false;
    return rd.form == .path and lake.isTablePath(rd.form.path);
}

/// One Parquet file, local or remote; `parquetSplit` decides whether it divides.
pub fn isParquetFileRead(rd: ast.Read) bool {
    if (!std.mem.eql(u8, rd.connector, "csv")) return false;
    return switch (rd.form) {
        .path => |p| pqdecode.Reader.isPath(p) and !folder.isMany(p),
        else => false,
    };
}

pub const mem_connector = "__memory";

pub fn sinkLabel(env: *Env, w: ast.Write) []const u8 {
    if (std.mem.eql(u8, w.connector, mem_connector)) return "memory";
    if (std.mem.eql(u8, w.connector, "csv")) switch (env.write_opts) {
        .delta, .iceberg => return @tagName(env.write_opts),
        else => {},
    };
    if (std.mem.eql(u8, w.connector, "csv") and pqwrite.Writer.isPath(w.target)) return "parquet";
    if (std.mem.eql(u8, w.connector, "csv") and arrowread.isPath(w.target)) return "arrow";
    if (std.mem.eql(u8, w.connector, "csv")) if (analyze.formatOfPath(w.target)) |f| return @tagName(f);
    return connectorType(env, w.connector);
}

pub fn sourceLabel(env: *Env, rd: ast.Read, hints: []const ast.Hint) []const u8 {
    return switch (rd.form) {
        .path => |p| analyze.formatLabel(p, hints),
        else => connectorType(env, rd.connector),
    };
}

/// A read as a report names it: the connector and what it reads.
pub fn readLabel(env: *Env, rd: ast.Read, hints: []const ast.Hint) ![]const u8 {
    var out = std.Io.Writer.Allocating.init(env.arena);
    const w = &out.writer;
    try w.writeAll(sourceLabel(env, rd, hints));
    switch (rd.form) {
        .path => |p| try w.print(" {f}", .{@import("../base/url.zig").fmtShown(p)}),
        .table => |q| {
            try w.writeAll(" table ");
            try @import("../lang/print.zig").name(w, q);
        },
        .query => try w.writeAll(" query"),
        .builtin => |b| try w.print(" {s}()", .{b.name}),
        .unit => {},
        .values => |rows| try w.print(" values ({d} rows)", .{rows.len}),
    }
    return out.written();
}

pub fn connectorType(env: *Env, name: []const u8) []const u8 {
    if (std.mem.eql(u8, name, "csv") or std.mem.eql(u8, name, "http")) return name;
    if (env.connections.get(name)) |c| return c.connector;
    return name;
}

pub const SqlConnInfo = registry.SqlRead;

/// Null for connectors without a SQL wire protocol. A `starrocks` connection
/// qualifies for reads; every write path checks for Stream Load first.
pub fn sqlConnInfo(conn: ast.Connection) ?SqlConnInfo {
    const c = registry.Connector.parse(conn.connector) orelse return null;
    return c.sqlRead();
}

/// Every connection carries `user`/`password`, but http reads them only for
/// basic auth, and for oauth2 without client_id/client_secret.
pub fn httpAttrUsed(conn: ast.Connection, auth: []const u8, key: []const u8) bool {
    const alias: []const u8 = if (std.mem.eql(u8, key, "user"))
        "client_id"
    else if (std.mem.eql(u8, key, "password"))
        "client_secret"
    else
        return true;
    if (std.mem.eql(u8, auth, "basic")) return true;
    if (!std.mem.eql(u8, auth, "oauth2")) return false;
    for (conn.config) |attr| {
        if (std.mem.eql(u8, attr.key, alias)) return false;
    }
    return true;
}

/// A name given twice (the connection's, then the read's own) keeps the later value.
pub fn queryParams(arena: std.mem.Allocator, hints: []const ast.Hint) ![]const http_client.KV {
    var out = std.array_list.Managed(http_client.KV).init(arena);
    for (hints) |h| {
        if (!std.mem.startsWith(u8, h.key, "query:")) continue;
        const key = h.key["query:".len..];
        const val = switch (h.value) {
            .str, .ident => |s| s,
            .int => |i| try msgfmt.allocPrint(arena, "{d}", .{i}),
            .flag, .later, .expr => "",
        };
        for (out.items) |*kv| {
            if (std.mem.eql(u8, kv.key, key)) {
                kv.value = val;
                break;
            }
        } else try out.append(.{ .key = key, .value = val });
    }
    return out.toOwnedSlice();
}

pub fn dupeSchema(arena: std.mem.Allocator, s: types.Schema) !types.Schema {
    const fields = try arena.alloc(types.Schema.Field, s.fields.len);
    for (s.fields, fields) |f, *o| o.* = .{ .name = try arena.dupe(u8, f.name), .ty = f.ty };
    return .{ .fields = fields };
}

pub const OneBatch = struct {
    b: ?Batch,
    sch: types.Schema,
    pub fn source(self: *OneBatch) driver.Source {
        return .{ .ptr = self, .vtable = &ob_vtable };
    }
};

const ob_vtable = driver.Source.VTable{ .schema = obSchema, .next = obNext, .close = obClose };

fn obSchema(ptr: *anyopaque) types.Schema {
    return @as(*OneBatch, @ptrCast(@alignCast(ptr))).sch;
}

fn obNext(ptr: *anyopaque, _: std.mem.Allocator) anyerror!?Batch {
    const self: *OneBatch = @ptrCast(@alignCast(ptr));
    defer self.b = null;
    return self.b;
}

fn obClose(_: *anyopaque) void {}

test "an http connection reads user/password only where its auth uses them" {
    var v = ast.Expr{ .str_lit = "x" };
    const pos = ast.Pos{ .line = 0, .col = 0 };
    const plain = ast.Connection{ .name = "rc", .connector = "http", .pos = pos, .config = &.{
        .{ .key = "base_url", .value = &v, .pos = pos },
        .{ .key = "user", .value = &v, .pos = pos },
        .{ .key = "password", .value = &v, .pos = pos },
    } };
    try std.testing.expect(httpAttrUsed(plain, "", "base_url"));
    for ([_][]const u8{ "", "bearer", "header", "login_json" }) |auth| {
        try std.testing.expect(!httpAttrUsed(plain, auth, "user"));
        try std.testing.expect(!httpAttrUsed(plain, auth, "password"));
    }
    try std.testing.expect(httpAttrUsed(plain, "basic", "user"));
    try std.testing.expect(httpAttrUsed(plain, "basic", "password"));
    try std.testing.expect(httpAttrUsed(plain, "oauth2", "user"));

    const oauth = ast.Connection{ .name = "rc", .connector = "http", .pos = pos, .config = &.{
        .{ .key = "client_id", .value = &v, .pos = pos },
        .{ .key = "user", .value = &v, .pos = pos },
        .{ .key = "password", .value = &v, .pos = pos },
    } };
    try std.testing.expect(!httpAttrUsed(oauth, "oauth2", "user"));
    try std.testing.expect(httpAttrUsed(oauth, "oauth2", "password"));
}

test {
    _ = @import("connect/catalog_cache.zig");
    _ = @import("connect/changes_pg.zig");
    _ = @import("connect/dbconfig.zig");
    _ = @import("connect/facts.zig");
    _ = @import("connect/prefetch.zig");
    _ = @import("connect/lane_sink.zig");
    _ = @import("connect/options_schema.zig");
    _ = @import("connect/register.zig");
    _ = @import("connect/sink.zig");
    _ = @import("connect/source.zig");
    _ = @import("connect/sql_read.zig");
    _ = @import("connect/testing_util.zig");
    _ = @import("connect/values.zig");
}
