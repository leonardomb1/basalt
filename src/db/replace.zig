//! REPLACE into a SQL database without ever emptying the target on a failure. The
//! rows go to a staging table first, from every lane in parallel with their own
//! commits and redials; once all of them are in, one transaction on the target
//! itself clears it and copies the staging rows in, and the staging table is
//! dropped. The target stays the same object, so its grants, views, foreign keys,
//! triggers, indexes and owner stay; readers see the old rows until the commit; a
//! run that fails before the cutover leaves the target as it was and drops the
//! staging table. Each run's staging table has a name of its own, so two REPLACEs
//! into one target at once never load or drop each other's rows: each cutover is
//! one transaction, and the last to commit holds the target. A run killed before
//! it could drop its staging table leaves it behind, named for its target.
//!
//! A target that is not there when the run starts has no grants, views or readers to
//! keep, so on MySQL and PostgreSQL the staging table is made by the target's own
//! DDL and renamed into place once loaded, the rows written once rather than twice;
//! a failed run leaves no table at all. Should the rename fail, a concurrent run
//! having created the target meanwhile or the login lacking the right to rename,
//! the target is created if need be and the rows copied in as into any target.
//!
//! An INSERT stages only the columns it loads and lands in one `INSERT … SELECT`;
//! an UPSERT into SQL Server stages the same way and lands in one `MERGE`.
//!
//! The sequence is written once here; what differs by database is `Intrinsics`, a
//! few statements each dialect supplies. A `TRUNCATE` is the default clear, being
//! transactional and cheap on PostgreSQL and SQL Server; `cutover = 'delete'`
//! serves a target it is refused on (one a foreign key references, or a login with
//! DELETE but not TRUNCATE rights). MySQL's TRUNCATE commits on its own, so MySQL
//! always deletes.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const sql = @import("sql.zig");
const types = @import("../lang/types.zig");
const ast = @import("../lang/ast.zig");

pub const Cutover = enum { truncate, delete };

pub const Intrinsics = struct {
    begin: []const u8,
    commit: []const u8,
    truncate_in_txn: bool,
    createLike: *const fn (std.mem.Allocator, []const u8, []const u8) error{OutOfMemory}![]const u8,
};

pub fn intrinsics(d: sql.Dialect) Intrinsics {
    return switch (d) {
        .postgres => .{ .begin = "BEGIN", .commit = "COMMIT", .truncate_in_txn = true, .createLike = struct {
            fn f(a: std.mem.Allocator, stg: []const u8, target: []const u8) error{OutOfMemory}![]const u8 {
                return msgfmt.allocPrint(a, "CREATE TABLE {s} (LIKE {s})", .{ stg, target });
            }
        }.f },
        .sqlserver => .{ .begin = "BEGIN TRANSACTION", .commit = "COMMIT TRANSACTION", .truncate_in_txn = true, .createLike = struct {
            fn f(a: std.mem.Allocator, stg: []const u8, target: []const u8) error{OutOfMemory}![]const u8 {
                return msgfmt.allocPrint(a, "SELECT * INTO {s} FROM {s} WHERE 1 = 0 UNION ALL SELECT * FROM {s} WHERE 1 = 0", .{ stg, target, target });
            }
        }.f },
        .clickhouse => .{ .begin = "", .commit = "", .truncate_in_txn = false, .createLike = struct {
            fn f(a: std.mem.Allocator, stg: []const u8, target: []const u8) error{OutOfMemory}![]const u8 {
                return msgfmt.allocPrint(a, "CREATE TABLE {s} AS {s}", .{ stg, target });
            }
        }.f },
        .mysql, .starrocks, .doris => .{ .begin = "START TRANSACTION", .commit = "COMMIT", .truncate_in_txn = false, .createLike = struct {
            fn f(a: std.mem.Allocator, stg: []const u8, target: []const u8) error{OutOfMemory}![]const u8 {
                return msgfmt.allocPrint(a, "CREATE TABLE {s} LIKE {s}", .{ stg, target });
            }
        }.f },
    };
}

/// The staging table's raw name: the target's own schema, then `_basalt_stage_`,
/// the table name cut so the whole fits PostgreSQL's 63-byte identifier limit, and
/// this run's `tag` (8 hex digits).
pub fn stagingName(a: std.mem.Allocator, target: []const u8, tag: u32) ![]const u8 {
    const dot = std.mem.lastIndexOfScalar(u8, target, '.');
    const schema = if (dot) |i| target[0 .. i + 1] else "";
    const table = if (dot) |i| target[i + 1 ..] else target;
    const room = 63 - "_basalt_stage_".len - "_00000000".len;
    return msgfmt.allocPrint(a, "{s}_basalt_stage_{s}_{x:0>8}", .{ schema, table[0..@min(table.len, room)], tag });
}

/// The statements that make this run's staging table `staging`, shaped like the
/// target, which must already exist. The name is this run's own, so a table of it
/// left by an earlier try whose reply was lost is dropped first, and the setup may run again.
pub fn setupSql(a: std.mem.Allocator, d: sql.Dialect, target: []const u8, staging: []const u8) ![]const []const u8 {
    const out = try a.alloc([]const u8, 2);
    out[0] = try dropSql(a, d, staging);
    out[1] = try intrinsics(d).createLike(a, try sql.quoteIdent(a, d, staging), try sql.quoteIdent(a, d, target));
    return out;
}

/// The cutover: one transaction that clears the target and copies the staging rows
/// in by column name, so a target with its columns in another order still lines up.
/// On SQL Server a target that fills a loaded column by IDENTITY takes the staged
/// values as given (`sql.identityInsertSql`), as a bulk APPEND keeps them; its staging table
/// (`createLike`'s UNION ALL) has no IDENTITY of its own to renumber them. There the
/// copy after a TRUNCATE takes the table lock the TRUNCATE already holds, so it may
/// be minimally logged; after a DELETE it does not, the lock being refused on a
/// memory-optimized table, the one target a TRUNCATE cannot clear.
pub fn cutoverSql(a: std.mem.Allocator, d: sql.Dialect, target: []const u8, staging: []const u8, schema: types.Schema, how: Cutover) ![]const []const u8 {
    const in = intrinsics(d);
    const qt = try sql.quoteIdent(a, d, target);
    const qs = try sql.quoteIdent(a, d, staging);
    if (d == .clickhouse) return a.dupe([]const u8, &.{try msgfmt.allocPrint(a, "EXCHANGE TABLES {s} AND {s}", .{ qt, qs })});
    const cols = try sql.colList(a, d, schema);
    var out = std.array_list.Managed([]const u8).init(a);
    try out.append(in.begin);
    try out.append(if (how == .truncate and in.truncate_in_txn)
        try msgfmt.allocPrint(a, "TRUNCATE TABLE {s}", .{qt})
    else
        try msgfmt.allocPrint(a, "DELETE FROM {s}", .{qt}));
    const lock = d == .sqlserver and how == .truncate;
    const insert = try msgfmt.allocPrint(a, "INSERT INTO {s}{s} ({s}) SELECT {s} FROM {s}", .{ qt, if (lock) " WITH (TABLOCK)" else "", cols, cols, qs });
    if (d == .sqlserver) {
        try out.append(try sql.identityInsertSql(a, qt, schema, true));
        try out.append(insert);
        try out.append(try sql.identityInsertSql(a, qt, schema, false));
    } else try out.append(insert);
    try out.append(in.commit);
    return out.items;
}

/// The statements that make an INSERT's staging table `staging`: only the columns
/// `schema` names, typed as the target types them, without its constraints,
/// defaults or identity, so the rows load as given and the target applies its own
/// defaults to the columns left out. A column the target lacks fails here, naming it.
/// PostgreSQL's is UNLOGGED: it is thrown away after, so it need not reach the WAL
/// or a replica. MySQL's takes its columns through a UNION with NULLs, which leaves
/// every one nullable: a NOT NULL copied from the target would have `LOAD DATA`
/// turn a NULL into 0 with only a warning, and the target take the 0 as given.
pub fn insertSetupSql(a: std.mem.Allocator, d: sql.Dialect, target: []const u8, staging: []const u8, schema: types.Schema) ![]const []const u8 {
    const qt = try sql.quoteIdent(a, d, target);
    const qs = try sql.quoteIdent(a, d, staging);
    const cols = try sql.colList(a, d, schema);
    const out = try a.alloc([]const u8, 2);
    out[0] = try dropSql(a, d, staging);
    out[1] = switch (d) {
        .postgres => try msgfmt.allocPrint(a, "CREATE UNLOGGED TABLE {s} AS SELECT {s} FROM {s} WITH NO DATA", .{ qs, cols, qt }),
        .sqlserver => try msgfmt.allocPrint(a, "SELECT {s} INTO {s} FROM {s} WHERE 1 = 0 UNION ALL SELECT {s} FROM {s} WHERE 1 = 0", .{ cols, qs, qt, cols, qt }),
        .clickhouse => try msgfmt.allocPrint(a, "CREATE TABLE {s} ENGINE = MergeTree ORDER BY tuple() AS SELECT {s} FROM {s} WHERE 0", .{ qs, cols, qt }),
        .mysql, .starrocks, .doris => blk: {
            var nulls = std.array_list.Managed(u8).init(a);
            for (schema.fields, 0..) |_, i| try nulls.appendSlice(if (i == 0) "NULL" else ", NULL");
            break :blk try msgfmt.allocPrint(a, "CREATE TABLE {s} AS SELECT {s} FROM {s} WHERE 1 = 0 UNION ALL SELECT {s} FROM DUAL WHERE 1 = 0", .{ qs, cols, qt, nulls.items });
        },
    };
    return out;
}

/// An INSERT's one step on the target: the staged rows copied in by column name in
/// a single statement of a transaction, so they land all together or not at all.
/// On SQL Server a loaded IDENTITY column takes the staged values, as a bulk APPEND
/// keeps them. On StarRocks and Doris the statement is its own load transaction.
pub fn insertApplySql(a: std.mem.Allocator, d: sql.Dialect, target: []const u8, staging: []const u8, schema: types.Schema) ![]const []const u8 {
    const in = intrinsics(d);
    const qt = try sql.quoteIdent(a, d, target);
    const qs = try sql.quoteIdent(a, d, staging);
    const cols = try sql.colList(a, d, schema);
    const insert = try msgfmt.allocPrint(a, "INSERT INTO {s} ({s}) SELECT {s} FROM {s}", .{ qt, cols, cols, qs });
    if (d == .starrocks or d == .doris or d == .clickhouse) return a.dupe([]const u8, &.{insert});
    var out = std.array_list.Managed([]const u8).init(a);
    try out.append(in.begin);
    if (d == .sqlserver) {
        try out.append(try sql.identityInsertSql(a, qt, schema, true));
        try out.append(insert);
        try out.append(try sql.identityInsertSql(a, qt, schema, false));
    } else try out.append(insert);
    try out.append(in.commit);
    return out.items;
}

/// A SQL Server UPSERT's one step on the target: the staged rows merged in by the
/// keys in a single `MERGE` of a transaction, a staged row whose keys match a row
/// updating its other columns and any other inserted, so they land all together or
/// not at all; one join of the two tables, not a scan of the target per batch of
/// literal rows. `HOLDLOCK` keeps a concurrent writer from inserting a key between
/// the match and the insert. A loaded IDENTITY column takes the staged values. Run
/// again after a lost connection it ends the same: the rows already merged match
/// and take the values they hold.
pub fn upsertApplySql(a: std.mem.Allocator, target: []const u8, staging: []const u8, schema: types.Schema, keys: []const []const u8) ![]const []const u8 {
    const d: sql.Dialect = .sqlserver;
    const in = intrinsics(d);
    const qt = try sql.quoteIdent(a, d, target);
    const qs = try sql.quoteIdent(a, d, staging);
    const cols = try sql.colList(a, d, schema);
    var m = std.array_list.Managed(u8).init(a);
    const w = m.writer();
    try w.print("MERGE INTO {s} WITH (HOLDLOCK) AS T USING {s} AS S ON ", .{ qt, qs });
    for (keys, 0..) |k, i| {
        const qk = try sql.quoteName(a, d, k);
        try w.print("{s}T.{s} = S.{s}", .{ if (i > 0) " AND " else "", qk, qk });
    }
    var first = true;
    for (schema.fields) |f| {
        if (ast.nameIn(keys, f.name)) continue;
        const qn = try sql.quoteName(a, d, f.name);
        try w.print("{s}T.{s} = S.{s}", .{ if (first) " WHEN MATCHED THEN UPDATE SET " else ", ", qn, qn });
        first = false;
    }
    try w.print(" WHEN NOT MATCHED BY TARGET THEN INSERT ({s}) VALUES (", .{cols});
    for (schema.fields, 0..) |f, i| try w.print("{s}S.{s}", .{ if (i > 0) ", " else "", try sql.quoteName(a, d, f.name) });
    try w.writeAll(");");
    var out = std.array_list.Managed([]const u8).init(a);
    try out.append(in.begin);
    try out.append(try sql.identityInsertSql(a, qt, schema, true));
    try out.append(m.items);
    try out.append(try sql.identityInsertSql(a, qt, schema, false));
    try out.append(in.commit);
    return out.items;
}

/// The first key the staged rows of a SQL Server UPSERT hold more than once, with
/// its count: `MERGE` would update one target row from two of them, or insert both.
/// A row with a NULL key matches no row and is inserted, so it is not counted.
/// A ClickHouse UPSERT: the target's rows of every key staged deleted, then the
/// staged rows inserted. Two statements, as ClickHouse has no transaction or MERGE: a
/// reader between them misses those keys, and a failure between them leaves them
/// deleted (the staging table holds the rows until it is dropped).
pub fn clickhouseUpsertSql(a: std.mem.Allocator, target: []const u8, staging: []const u8, schema: types.Schema, keys: []const []const u8) ![]const []const u8 {
    const d: sql.Dialect = .clickhouse;
    const qt = try sql.quoteIdent(a, d, target);
    const qs = try sql.quoteIdent(a, d, staging);
    const ks = try sql.quoteNames(a, d, keys);
    const cols = try sql.colList(a, d, schema);
    return a.dupe([]const u8, &.{
        try msgfmt.allocPrint(a, "DELETE FROM {s} WHERE ({s}) IN (SELECT {s} FROM {s})", .{ qt, ks, ks, qs }),
        try msgfmt.allocPrint(a, "INSERT INTO {s} ({s}) SELECT {s} FROM {s}", .{ qt, cols, cols, qs }),
    });
}

/// `upsertDupSql` in ClickHouse's words.
pub fn clickhouseDupSql(a: std.mem.Allocator, staging: []const u8, keys: []const []const u8) ![]const u8 {
    const d: sql.Dialect = .clickhouse;
    var nn = std.array_list.Managed(u8).init(a);
    for (keys, 0..) |k, i| try nn.writer().print("{s}{s} IS NOT NULL", .{ if (i > 0) " AND " else "", try sql.quoteName(a, d, k) });
    const ks = try sql.quoteNames(a, d, keys);
    return msgfmt.allocPrint(a, "SELECT {s}, toInt64(count()) AS n FROM {s} WHERE {s} GROUP BY {s} HAVING count() > 1 LIMIT 1", .{ ks, try sql.quoteIdent(a, d, staging), nn.items, ks });
}

pub fn upsertDupSql(a: std.mem.Allocator, staging: []const u8, keys: []const []const u8) ![]const u8 {
    const d: sql.Dialect = .sqlserver;
    var ks = std.array_list.Managed(u8).init(a);
    var nn = std.array_list.Managed(u8).init(a);
    for (keys, 0..) |k, i| {
        const qk = try sql.quoteName(a, d, k);
        if (i > 0) {
            try ks.appendSlice(", ");
            try nn.appendSlice(" AND ");
        }
        try ks.appendSlice(qk);
        try nn.writer().print("{s} IS NOT NULL", .{qk});
    }
    return msgfmt.allocPrint(a, "SELECT TOP 1 {s}, COUNT_BIG(*) AS n FROM {s} WHERE {s} GROUP BY {s} HAVING COUNT_BIG(*) > 1", .{ ks.items, try sql.quoteIdent(a, d, staging), nn.items, ks.items });
}

/// Whether a REPLACE into a table that is not there yet loads a staging table made
/// by the target's own DDL and renames it into place (`freshSetupSql`, `renameSql`),
/// rather than creating the target, staging beside it and copying the rows over.
/// MySQL and PostgreSQL; SQL Server keeps the copy.
pub fn renamesFresh(d: sql.Dialect) bool {
    return d == .mysql or d == .postgres or d == .clickhouse;
}

/// A query that returns a row when `target` exists, as a table or a view, in its
/// schema or the session's.
pub fn existsSql(a: std.mem.Allocator, d: sql.Dialect, target: []const u8) ![]const u8 {
    const parts = try sql.nameParts(a, target);
    var q = std.Io.Writer.Allocating.init(a);
    const w = &q.writer;
    try w.writeAll("SELECT 1 FROM information_schema.tables WHERE table_name = ");
    try d.writeStrLit(w, parts[parts.len - 1], .catalog_name);
    try w.writeAll(" AND table_schema = ");
    if (parts.len > 1)
        try d.writeStrLit(w, parts[parts.len - 2], .catalog_name)
    else
        try w.writeAll(if (d == .postgres) "current_schema()" else "DATABASE()");
    return q.toOwnedSlice();
}

/// The staging table of a REPLACE whose target is not there yet: made by the DDL the
/// load would give the target, as it is renamed into the target's place. On
/// PostgreSQL its primary key is named for this run (`stagingKeyName`), as the name
/// is the schema's to share with every table and index, and given the target's own
/// after the rename (`keyRenameSql`).
pub fn freshSetupSql(a: std.mem.Allocator, d: sql.Dialect, staging: []const u8, schema: types.Schema, opts: sql.TableOpts) ![]const []const u8 {
    var o = opts;
    if (d == .postgres and o.primary_key.len > 0) o.key_name = try stagingKeyName(a, staging);
    const out = try a.alloc([]const u8, 2);
    out[0] = try dropSql(a, d, staging);
    out[1] = try sql.createTableSqlWith(a, d, try sql.quoteIdent(a, d, staging), schema, .append, o);
    return out;
}

/// `_basalt_pk_` and the run's tag, the last 8 hex digits of its staging name.
pub fn stagingKeyName(a: std.mem.Allocator, staging: []const u8) ![]const u8 {
    return msgfmt.allocPrint(a, "_basalt_pk_{s}", .{staging[staging.len -| 8..]});
}

/// A renamed PostgreSQL staging table's primary key given the name PostgreSQL gives
/// a table's own, `<table>_pkey`; best effort, as an index of another table may hold it.
pub fn keyRenameSql(a: std.mem.Allocator, target: []const u8, staging: []const u8) ![]const u8 {
    const d: sql.Dialect = .postgres;
    const parts = try sql.nameParts(a, target);
    const own = try msgfmt.allocPrint(a, "{s}_pkey", .{parts[parts.len - 1]});
    return msgfmt.allocPrint(a, "ALTER TABLE {s} RENAME CONSTRAINT {s} TO {s}", .{ try sql.quoteIdent(a, d, target), try sql.quoteName(a, d, try stagingKeyName(a, staging)), try sql.quoteName(a, d, own) });
}

/// The staging table renamed to the target's name, in the target's schema, where
/// the staging table is too (`stagingName`). It fails, leaving both tables as they
/// were, when the target has appeared since or the login may not rename.
pub fn renameSql(a: std.mem.Allocator, d: sql.Dialect, target: []const u8, staging: []const u8) ![]const u8 {
    const qs = try sql.quoteIdent(a, d, staging);
    if (d == .postgres) {
        const parts = try sql.nameParts(a, target);
        return msgfmt.allocPrint(a, "ALTER TABLE {s} RENAME TO {s}", .{ qs, try sql.quoteName(a, d, parts[parts.len - 1]) });
    }
    return msgfmt.allocPrint(a, "RENAME TABLE {s} TO {s}", .{ qs, try sql.quoteIdent(a, d, target) });
}

pub fn dropSql(a: std.mem.Allocator, d: sql.Dialect, staging: []const u8) ![]const u8 {
    return msgfmt.allocPrint(a, "DROP TABLE IF EXISTS {s}", .{try sql.quoteIdent(a, d, staging)});
}

/// Runs `stmts` in order on `conn`; on a failure a transaction left open by it is
/// rolled back when the caller closes the connection.
pub fn execAll(conn: sql.Conn, stmts: []const []const u8) !void {
    for (stmts) |s| try conn.exec(s);
}

test "staging name keeps the schema, prefixes the table, ends in the run's tag and fits 63 bytes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("public._basalt_stage_orders_00c0ffee", try stagingName(a, "public.orders", 0xc0ffee));
    try std.testing.expectEqualStrings("_basalt_stage_t_00000001", try stagingName(a, "t", 1));
    const long = try stagingName(a, "s." ++ "x" ** 80, 0xffffffff);
    try std.testing.expectEqual(@as(usize, 2 + 63), long.len);
    try std.testing.expect(std.mem.endsWith(u8, long, "x_ffffffff"));
    try std.testing.expect(!std.mem.eql(u8, try stagingName(a, "t", 1), try stagingName(a, "t", 2)));
}

test "the cutover clears and copies in one transaction, per dialect" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{ .{ .name = "id", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.string) } } };
    const pg = try cutoverSql(a, .postgres, "public.t", "public._basalt_stage_t_00000001", schema, .truncate);
    try std.testing.expectEqualStrings("BEGIN", pg[0]);
    try std.testing.expectEqualStrings("TRUNCATE TABLE \"public\".\"t\"", pg[1]);
    try std.testing.expectEqualStrings("INSERT INTO \"public\".\"t\" (\"id\",\"v\") SELECT \"id\",\"v\" FROM \"public\".\"_basalt_stage_t_00000001\"", pg[2]);
    try std.testing.expectEqualStrings("COMMIT", pg[3]);
    const ms = try cutoverSql(a, .sqlserver, "dbo.t", "dbo._basalt_stage_t_00000001", schema, .delete);
    try std.testing.expectEqualStrings("DELETE FROM [dbo].[t]", ms[1]);
    try std.testing.expectEqualStrings("IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(N'[dbo].[t]') AND is_identity = 1 AND name IN (N'id',N'v')) SET IDENTITY_INSERT [dbo].[t] ON", ms[2]);
    try std.testing.expectEqualStrings("INSERT INTO [dbo].[t] ([id],[v]) SELECT [id],[v] FROM [dbo].[_basalt_stage_t_00000001]", ms[3]);
    try std.testing.expectEqualStrings("IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(N'[dbo].[t]') AND is_identity = 1 AND name IN (N'id',N'v')) SET IDENTITY_INSERT [dbo].[t] OFF", ms[4]);
    try std.testing.expectEqualStrings("COMMIT TRANSACTION", ms[5]);
    const mt = try cutoverSql(a, .sqlserver, "dbo.t", "dbo._basalt_stage_t_00000001", schema, .truncate);
    try std.testing.expectEqualStrings("TRUNCATE TABLE [dbo].[t]", mt[1]);
    try std.testing.expectEqualStrings("INSERT INTO [dbo].[t] WITH (TABLOCK) ([id],[v]) SELECT [id],[v] FROM [dbo].[_basalt_stage_t_00000001]", mt[3]);
    const my = try cutoverSql(a, .mysql, "t", "_basalt_stage_t_00000001", schema, .truncate);
    try std.testing.expectEqualStrings("START TRANSACTION", my[0]);
    try std.testing.expectEqualStrings("DELETE FROM `t`", my[1]);
}

test "a new target's staging table takes its DDL and is renamed into place, per dialect" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{ .{ .name = "id", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.string) } } };
    try std.testing.expect(renamesFresh(.mysql) and renamesFresh(.postgres));
    try std.testing.expect(!renamesFresh(.sqlserver) and !renamesFresh(.starrocks) and !renamesFresh(.doris));

    try std.testing.expectEqualStrings("RENAME TABLE `it`.`_basalt_stage_t_00000001` TO `it`.`t`", try renameSql(a, .mysql, "it.t", "it._basalt_stage_t_00000001"));
    try std.testing.expectEqualStrings("RENAME TABLE `_basalt_stage_t_00000001` TO `t`", try renameSql(a, .mysql, "t", "_basalt_stage_t_00000001"));
    try std.testing.expectEqualStrings("ALTER TABLE \"public\".\"_basalt_stage_t_00000001\" RENAME TO \"t\"", try renameSql(a, .postgres, "public.t", "public._basalt_stage_t_00000001"));
    try std.testing.expectEqualStrings("ALTER TABLE \"_basalt_stage_t_00000001\" RENAME TO \"t\"", try renameSql(a, .postgres, "t", "_basalt_stage_t_00000001"));

    try std.testing.expectEqualStrings("SELECT 1 FROM information_schema.tables WHERE table_name = 't' AND table_schema = 'it'", try existsSql(a, .mysql, "it.t"));
    try std.testing.expectEqualStrings("SELECT 1 FROM information_schema.tables WHERE table_name = 't' AND table_schema = DATABASE()", try existsSql(a, .mysql, "t"));
    try std.testing.expectEqualStrings("SELECT 1 FROM information_schema.tables WHERE table_name = 't' AND table_schema = current_schema()", try existsSql(a, .postgres, "t"));

    const my = try freshSetupSql(a, .mysql, "it._basalt_stage_t_00000001", schema, .{});
    try std.testing.expectEqualStrings("DROP TABLE IF EXISTS `it`.`_basalt_stage_t_00000001`", my[0]);
    try std.testing.expectEqualStrings(try sql.createTableSql(a, .mysql, "`it`.`_basalt_stage_t_00000001`", schema, .append), my[1]);
    const pg = try freshSetupSql(a, .postgres, "_basalt_stage_t_00000001", schema, .{});
    try std.testing.expect(std.mem.startsWith(u8, pg[1], "CREATE TABLE IF NOT EXISTS \"_basalt_stage_t_00000001\" ("));
    try std.testing.expect(std.mem.endsWith(u8, pg[1], "\"v\" TEXT)"));
}

test "a new target's primary key: named for the run on PostgreSQL's staging table, then the table's own" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{ .{ .name = "id", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.string) } } };
    const pk = sql.TableOpts{ .primary_key = &.{"id"} };
    const pg = try freshSetupSql(a, .postgres, "public._basalt_stage_t_0badf00d", schema, pk);
    try std.testing.expectEqualStrings("CREATE TABLE IF NOT EXISTS \"public\".\"_basalt_stage_t_0badf00d\" (\"id\" BIGINT NOT NULL,\"v\" TEXT, CONSTRAINT \"_basalt_pk_0badf00d\" PRIMARY KEY (\"id\"))", pg[1]);
    try std.testing.expectEqualStrings("ALTER TABLE \"public\".\"t\" RENAME CONSTRAINT \"_basalt_pk_0badf00d\" TO \"t_pkey\"", try keyRenameSql(a, "public.t", "public._basalt_stage_t_0badf00d"));
    const my = try freshSetupSql(a, .mysql, "_basalt_stage_t_0badf00d", schema, pk);
    try std.testing.expect(std.mem.endsWith(u8, my[1], ", PRIMARY KEY (`id`))"));
}

test "an INSERT stages only its columns, typed by the target, and copies them in by name in one transaction" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{ .{ .name = "id", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.string) } } };
    const pg = try insertSetupSql(a, .postgres, "public.t", "public._basalt_stage_t_00000001", schema);
    try std.testing.expectEqualStrings("DROP TABLE IF EXISTS \"public\".\"_basalt_stage_t_00000001\"", pg[0]);
    try std.testing.expectEqualStrings("CREATE UNLOGGED TABLE \"public\".\"_basalt_stage_t_00000001\" AS SELECT \"id\",\"v\" FROM \"public\".\"t\" WITH NO DATA", pg[1]);
    const ms = try insertSetupSql(a, .sqlserver, "dbo.t", "dbo._basalt_stage_t_00000001", schema);
    try std.testing.expectEqualStrings("SELECT [id],[v] INTO [dbo].[_basalt_stage_t_00000001] FROM [dbo].[t] WHERE 1 = 0 UNION ALL SELECT [id],[v] FROM [dbo].[t] WHERE 1 = 0", ms[1]);
    const my = try insertSetupSql(a, .mysql, "t", "_basalt_stage_t_00000001", schema);
    try std.testing.expectEqualStrings("CREATE TABLE `_basalt_stage_t_00000001` AS SELECT `id`,`v` FROM `t` WHERE 1 = 0 UNION ALL SELECT NULL, NULL FROM DUAL WHERE 1 = 0", my[1]);
    const apply = try insertApplySql(a, .postgres, "public.t", "public._basalt_stage_t_00000001", schema);
    try std.testing.expectEqual(@as(usize, 3), apply.len);
    try std.testing.expectEqualStrings("BEGIN", apply[0]);
    try std.testing.expectEqualStrings("INSERT INTO \"public\".\"t\" (\"id\",\"v\") SELECT \"id\",\"v\" FROM \"public\".\"_basalt_stage_t_00000001\"", apply[1]);
    try std.testing.expectEqualStrings("COMMIT", apply[2]);
    const msa = try insertApplySql(a, .sqlserver, "dbo.t", "dbo._basalt_stage_t_00000001", schema);
    try std.testing.expectEqual(@as(usize, 5), msa.len);
    try std.testing.expectEqualStrings("INSERT INTO [dbo].[t] ([id],[v]) SELECT [id],[v] FROM [dbo].[_basalt_stage_t_00000001]", msa[2]);
}

test "a SQL Server UPSERT merges its staged rows by the keys in one transaction, and looks for a key staged twice" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{ .{ .name = "id", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.string) } } };
    const ms = try upsertApplySql(a, "dbo.t", "dbo._basalt_stage_t_00000001", schema, &.{"id"});
    try std.testing.expectEqualStrings("BEGIN TRANSACTION", ms[0]);
    try std.testing.expectEqualStrings("MERGE INTO [dbo].[t] WITH (HOLDLOCK) AS T USING [dbo].[_basalt_stage_t_00000001] AS S ON T.[id] = S.[id] WHEN MATCHED THEN UPDATE SET T.[v] = S.[v] WHEN NOT MATCHED BY TARGET THEN INSERT ([id],[v]) VALUES (S.[id], S.[v]);", ms[2]);
    try std.testing.expectEqualStrings("COMMIT TRANSACTION", ms[4]);
    const keys_only = try upsertApplySql(a, "t", "s", .{ .fields = schema.fields[0..1] }, &.{"id"});
    try std.testing.expectEqualStrings("MERGE INTO [t] WITH (HOLDLOCK) AS T USING [s] AS S ON T.[id] = S.[id] WHEN NOT MATCHED BY TARGET THEN INSERT ([id]) VALUES (S.[id]);", keys_only[2]);
    try std.testing.expectEqualStrings("SELECT TOP 1 [a], [b], COUNT_BIG(*) AS n FROM [s] WHERE [a] IS NOT NULL AND [b] IS NOT NULL GROUP BY [a], [b] HAVING COUNT_BIG(*) > 1", try upsertDupSql(a, "s", &.{ "a", "b" }));
}
