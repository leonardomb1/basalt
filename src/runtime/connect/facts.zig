//! What a SQL table's catalog says of its columns (types, collation, nullability),
//! asked once and kept (`catalog_cache.zig`), for the pushdown rules.
//!
//! On SQL Server, PostgreSQL and MySQL one catalog query (`batchQuery`) answers both a
//! table's column facts and its row statistic (`plan/estimate.zig`), and answers them
//! for every table a statement reads on one server at once (`prefetch.zig`): each was a
//! round trip of its own. A batch that cannot be asked falls back to the query of each,
//! as before; StarRocks and Doris are asked that way only.

const Env = @import("../env.zig").Env;
const SqlConnInfo = @import("../connect.zig").SqlConnInfo;
const Value = @import("../../exec/value.zig").Value;
const ast = @import("../../lang/ast.zig");
const catalog = @import("catalog_cache.zig");
const catalogQuery = @import("../plan/estimate.zig").catalogQuery;
const pushdown = @import("../pushdown.zig");
const split = @import("split.zig");
const sql = @import("../../db/sql.zig");
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");
const valueRows = @import("../plan/estimate.zig").valueRows;

/// Per-column text and collation facts that decide which text comparisons may
/// descend. A catalog that cannot be asked answers nothing, keeping them in the engine.
pub fn columnFacts(env: *Env, rd: ast.Read) !?*const pushdown.Facts {
    if (rd.shape) |sh| return shapeFacts(env, rd.connector, sh);
    if (rd.form != .table) return null;
    return tableFacts(env, rd.connector, rd.form.table);
}

/// `columnFacts` of table `table` of connection `connector`.
fn tableFacts(env: *Env, connector: []const u8, table: ast.QualName) !?*const pushdown.Facts {
    const cache = env.catalog_cache orelse return null;
    const tk = catalog.tableKey(env, connector, table.parts) orelse return null;
    const Ask = struct { env: *Env, tk: catalog.TableKey, parts: []const []const u8 };
    const got = cache.get(.facts, tk.key, env.catalog_run, Ask{ .env = env, .tk = tk, .parts = table.parts }, struct {
        fn compute(x: Ask, a: std.mem.Allocator, c: catalog.Claim) !catalog.Answer(*const pushdown.Facts) {
            const facts = try a.create(pushdown.Facts);
            facts.* = pushdown.Facts.init(a);
            var rows: ?u64 = null;
            if (try askTable(x.env, x.tk, x.parts, facts, &rows)) {
                x.env.catalog_cache.?.offer(.rows, c, rows, null, true, x.env.catalog_run);
                return .{ .value = facts };
            }
            probeFacts(x.env, a, x.tk.server.conn, x.tk.server.info, x.parts, facts) catch |e| {
                if (e == error.OutOfMemory) return e;
                facts.clearRetainingCapacity();
                x.env.log.log(.debug, "catalog facts for {s}: not available ({s}); text comparisons stay in the engine", .{ x.tk.name, @errorName(e) });
                return .{ .value = facts, .keep = false };
            };
            return .{ .value = facts };
        }
    }.compute) catch |e| switch (e) {
        error.CatalogUnanswered => return null,
        else => return e,
    };
    if (got.age_ms) |age| try catalog.noteCached(env, tk.server.key, tk.name, .facts, age);
    return got.value;
}

/// The facts of a pushed-down read's columns, each its table column's under the name
/// the read hands it on as; a column of no table (an aggregate's) has none.
fn shapeFacts(env: *Env, connector: []const u8, shape: *const ast.ReadShape) !?*const pushdown.Facts {
    if (shape.origins.len == 0) return null;
    const out = try env.arena.create(pushdown.Facts);
    out.* = pushdown.Facts.init(env.arena);
    for (shape.origins) |o| {
        const fs = (try tableFacts(env, connector, o.table)) orelse continue;
        if (fs.get(o.column)) |f| try out.put(o.name, f);
    }
    return out;
}

pub fn factsIfWanted(env: *Env, rd: ast.Read, dialect: sql.Dialect, stages: []const ast.Stage, schema: types.Schema, check_fields: bool, need: pushdown.Need) !?*const pushdown.Facts {
    if (rd.form != .table and rd.shape == null) return null;
    if (!try pushdown.wantsFacts(env.arena, dialect, stages, schema, check_fields, need)) return null;
    return columnFacts(env, rd);
}

/// One table's answers to `batchQuery`: its facts, in the memory `facts` was made in,
/// and its row statistic.
pub const TableAnswer = struct { facts: *pushdown.Facts, rows: ?u64 = null };

/// Table `parts`' facts and row statistic in one round trip (`batchQuery`), into
/// `facts` and `rows`; false, `facts` empty, where the dialect has no such query or
/// asking it failed, for the query of each to be asked instead.
pub fn askTable(env: *Env, tk: catalog.TableKey, parts: []const []const u8, facts: *pushdown.Facts, rows: *?u64) !bool {
    const q = (try batchQuery(env.arena, tk.server.info.dialect, &.{parts})) orelse return false;
    var answers = [_]TableAnswer{.{ .facts = facts }};
    catalogQuery(env, tk.server.conn, tk.server.info, q, @as([]TableAnswer, &answers), takeRows) catch |e| {
        if (e == error.OutOfMemory) return e;
        facts.clearRetainingCapacity();
        env.log.log(.debug, "catalog of {s}: one query for its facts and rows failed ({s}); asking each", .{ tk.name, @errorName(e) });
        return false;
    };
    rows.* = answers[0].rows;
    return true;
}

/// A batch of `batchQuery`'s rows into `answers`, by the table index leading each.
pub fn takeRows(answers: []TableAnswer, b: anytype) !void {
    try hasColumns(b, 2 + fact_cols);
    var r: usize = 0;
    while (r < b.len) : (r += 1) {
        const k = index(b.columns[0].getValue(r)) orelse continue;
        if (k >= answers.len) continue;
        const ans = &answers[k];
        switch (b.columns[1].getValue(r)) {
            .string => |name| try ans.facts.put(try ans.facts.allocator.dupe(u8, name), try colFacts(ans.facts.allocator, b, r, 1)),
            else => ans.rows = valueRows(b.columns[1 + fact_cols].getValue(r)),
        }
    }
}

fn index(v: Value) ?usize {
    return switch (v) {
        .int => |i| std.math.cast(usize, i),
        .string => |s| std.fmt.parseInt(usize, std.mem.trim(u8, s, " "), 10) catch null,
        else => null,
    };
}

/// Row `r`'s facts, `factsQuery`'s columns starting at column `at` of the batch.
fn colFacts(ca: std.mem.Allocator, b: anytype, r: usize, at: usize) !pushdown.ColFacts {
    return .{
        .text = flag(b.columns[at + 1].getValue(r)),
        .byte_order = flag(b.columns[at + 2].getValue(r)),
        .pads = flag(b.columns[at + 3].getValue(r)),
        .wide = flag(b.columns[at + 4].getValue(r)),
        .eq_bytes = flag(b.columns[at + 5].getValue(r)),
        .declared = switch (b.columns[at + 6].getValue(r)) {
            .string => |t| try ca.dupe(u8, t),
            else => "",
        },
        .collation = switch (b.columns[at + 7].getValue(r)) {
            .string => |t| try ca.dupe(u8, t),
            else => "",
        },
        .trims = flag(b.columns[at + 8].getValue(r)),
        .fold = switch (index(b.columns[at + 9].getValue(r)) orelse 0) {
            1 => .ascii,
            2 => .all,
            else => .none,
        },
    };
}

fn probeFacts(env: *Env, ca: std.mem.Allocator, conn: ast.Connection, info: SqlConnInfo, parts: []const []const u8, out: *pushdown.Facts) !void {
    const Ctx = struct { ca: std.mem.Allocator, out: *pushdown.Facts };
    try catalogQuery(env, conn, info, try factsQuery(env.arena, info.dialect, parts), Ctx{ .ca = ca, .out = out }, struct {
        fn rows(cx: Ctx, b: anytype) !void {
            return takeFacts(cx.ca, cx.out, b);
        }
    }.rows);
}

/// A batch of `factsQuery`'s rows into `out`, each column's facts by its name.
fn takeFacts(ca: std.mem.Allocator, out: *pushdown.Facts, b: anytype) !void {
    try hasColumns(b, fact_cols);
    var r: usize = 0;
    while (r < b.len) : (r += 1) {
        const name = switch (b.columns[0].getValue(r)) {
            .null => continue,
            .string => |s| s,
            else => return error.CatalogAnswerShape,
        };
        try out.put(try ca.dupe(u8, name), try colFacts(ca, b, r, 0));
    }
}

/// A catalog answer with fewer than `want` columns is of another shape than its query
/// asked, so it is refused before any column past its end is read; the caller then
/// keeps text comparisons in the engine.
fn hasColumns(b: anytype, want: usize) !void {
    if (b.columns.len < want) return error.CatalogAnswerShape;
}

fn flag(v: Value) bool {
    return switch (v) {
        .int => |i| i != 0,
        .bool => |x| x,
        .string => |s| std.mem.eql(u8, std.mem.trim(u8, s, " "), "1"),
        else => false,
    };
}

const mssql_cols =
    \\c.name,
    \\ CASE WHEN c.collation_name IS NULL THEN 0 ELSE 1 END,
    \\ CASE WHEN c.collation_name LIKE '%[_]BIN2%' THEN 1
    \\      WHEN c.collation_name LIKE '%[_]BIN' AND TYPE_NAME(c.system_type_id) IN ('char', 'varchar', 'text') THEN 1 ELSE 0 END,
    \\ 1,
    \\ CASE WHEN TYPE_NAME(c.system_type_id) IN ('nchar', 'nvarchar', 'ntext') THEN 1 ELSE 0 END,
    \\ 0,
    \\ CONCAT(TYPE_NAME(c.user_type_id), '(', c.max_length, ',', c.precision, ',', c.scale, ')'),
    \\ c.collation_name,
    \\ CASE WHEN CAST(SERVERPROPERTY('ProductMajorVersion') AS int) >= 14 OR CAST(SERVERPROPERTY('EngineEdition') AS int) IN (5, 8) THEN 1 ELSE 0 END,
    \\ CASE WHEN c.collation_name IS NULL OR c.collation_name LIKE 'Turkish%' OR c.collation_name LIKE 'Azeri%' THEN 0 ELSE 1 END
;

const pg_cols =
    \\a.attname,
    \\ CASE WHEN t.typcategory = 'S' THEN 1 ELSE 0 END,
    \\ CASE WHEN t.typcategory <> 'S' OR t.typname = 'citext' THEN 0
    \\      WHEN co.collname IN ('C', 'POSIX', 'ucs_basic') THEN 1
    \\      WHEN prov = 'b' THEN 1
    \\      WHEN prov <> 'c' THEN 0
    \\      WHEN version() LIKE '%-musl%' THEN 1
    \\      WHEN locale IN ('C', 'POSIX', 'C.UTF-8', 'C.utf8') THEN 1
    \\      ELSE 0 END,
    \\ CASE WHEN t.typname = 'bpchar' THEN 1 ELSE 0 END,
    \\ 0,
    \\ CASE WHEN t.typcategory <> 'S' OR t.typname IN ('citext', 'bpchar') THEN 0
    \\      WHEN coalesce((to_jsonb(co) ->> 'collisdeterministic')::boolean, true) THEN 1
    \\      ELSE 0 END,
    \\ format_type(a.atttypid, a.atttypmod),
    \\ CAST(co.collname AS text),
    \\ 1,
    \\ CASE WHEN t.typcategory <> 'S' OR t.typname = 'citext'
    \\        OR NOT coalesce((to_jsonb(co) ->> 'collisdeterministic')::boolean, true)
    \\        OR lower(ctype) LIKE 'tr%' OR lower(ctype) LIKE 'az%' THEN 0
    \\      WHEN prov = 'c' AND ctype NOT IN ('C', 'POSIX') AND ctype NOT LIKE 'C.%'
    \\        AND pg_encoding_to_char(d.encoding) = 'UTF8' THEN 2
    \\      ELSE 1 END
;

const pg_joins =
    \\JOIN pg_type t ON t.oid = a.atttypid
    \\LEFT JOIN pg_collation co ON co.oid = a.attcollation
    \\CROSS JOIN pg_database d
    \\CROSS JOIN LATERAL (SELECT
    \\   CASE WHEN co.collname = 'default' THEN coalesce(to_jsonb(d) ->> 'datlocprovider', 'c')
    \\        ELSE coalesce(to_jsonb(co) ->> 'collprovider', 'c') END AS prov,
    \\   CASE WHEN co.collname = 'default' THEN d.datcollate ELSE to_jsonb(co) ->> 'collcollate' END AS locale,
    \\   CASE WHEN co.collname = 'default' THEN coalesce(to_jsonb(d) ->> 'datlocale', to_jsonb(d) ->> 'daticulocale', d.datctype)
    \\        ELSE coalesce(to_jsonb(co) ->> 'colllocale', to_jsonb(co) ->> 'colliculocale', to_jsonb(co) ->> 'collctype', '') END AS ctype) x
;

const mysql_cols =
    \\c.COLUMN_NAME,
    \\ CASE WHEN c.COLLATION_NAME IS NULL THEN 0 ELSE 1 END,
    \\ CASE WHEN c.COLLATION_NAME = 'binary' OR RIGHT(c.COLLATION_NAME, 4) = '_bin' THEN 1 ELSE 0 END,
    \\ CASE WHEN co.PAD_ATTRIBUTE = 'NO PAD' THEN 0 ELSE 1 END,
    \\ CASE WHEN c.CHARACTER_SET_NAME IN ('ucs2', 'utf16', 'utf16le', 'utf32') THEN 1 ELSE 0 END,
    \\ CASE WHEN (c.COLLATION_NAME = 'binary' OR RIGHT(c.COLLATION_NAME, 4) = '_bin') AND co.PAD_ATTRIBUTE = 'NO PAD' THEN 1 ELSE 0 END,
    \\ c.COLUMN_TYPE,
    \\ c.COLLATION_NAME,
    \\ CASE WHEN VERSION() LIKE '%MariaDB%' THEN 0
    \\      WHEN CAST(SUBSTRING_INDEX(VERSION(), '.', 1) AS UNSIGNED) * 10000
    \\         + CAST(SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 2), '.', -1) AS UNSIGNED) * 100
    \\         + CAST(SUBSTRING_INDEX(SUBSTRING_INDEX(VERSION(), '.', 3), '.', -1) AS UNSIGNED) >= 80017 THEN 1
    \\      ELSE 0 END,
    \\ CASE WHEN VERSION() LIKE '%MariaDB%' OR c.COLLATION_NAME IS NULL OR LOCATE('turkish', c.COLLATION_NAME) > 0
    \\        OR LOCATE('_tr_', c.COLLATION_NAME) > 0 OR LOCATE('_az_', c.COLLATION_NAME) > 0 THEN 0
    \\      WHEN c.CHARACTER_SET_NAME IN ('utf8mb4', 'utf8mb3', 'utf8') THEN 2
    \\      WHEN c.CHARACTER_SET_NAME = 'latin1' THEN 1
    \\      ELSE 0 END
;

const mysql_from = "FROM information_schema.COLUMNS c LEFT JOIN information_schema.COLLATIONS co ON co.COLLATION_NAME = c.COLLATION_NAME";

/// One row per column: name, is text, compares by byte, ignores trailing spaces,
/// multi-byte, equal only by bytes, its declared type as the catalog spells it, its
/// collation's name, whether the server holds the form `trim` descends as (by
/// its version: SQL Server 2017 on or Azure SQL, MySQL 8.0.17 on and no MariaDB;
/// every PostgreSQL, StarRocks and Doris), and how far its case-insensitive match
/// folds what `lower()` folds (`pushdown.Fold`: 0, 1 ASCII, 2 all): on PostgreSQL
/// all under a libc locale other than C or POSIX on a UTF-8 database, which lowers
/// a character at a time, and ASCII under any other deterministic collation (ICU
/// lowers by context, a final `Σ` to `ς`); on MySQL all under a utf8mb4 or utf8mb3
/// collation, ASCII under a latin1 one (whose `_ci` leaves `Œ`, `Š`, `Ž`, `Ÿ`
/// unfolded), none on MariaDB; on SQL Server ASCII, the only text a pattern is
/// sent there as; none under a Turkish or Azeri locale, or on StarRocks and Doris.
/// Byte order is judged from the server's own collation data (C/POSIX,
/// builtin, `_bin`/`_BIN2`), never a locale's name; musl libc locales compare bytes.
fn factsQuery(arena: std.mem.Allocator, dialect: sql.Dialect, parts: []const []const u8) ![]const u8 {
    const table = parts[parts.len - 1];
    switch (dialect) {
        .sqlserver => return msgfmt.allocPrint(arena, "SELECT " ++ mssql_cols ++ "\nFROM sys.columns c WHERE c.object_id = OBJECT_ID({s})", .{try split.catalogObjectLit(arena, dialect, parts)}),
        .postgres => return msgfmt.allocPrint(arena, "SELECT " ++ pg_cols ++ "\nFROM pg_attribute a " ++ pg_joins ++
            "\nWHERE a.attrelid = {s}::regclass AND a.attnum > 0 AND NOT a.attisdropped AND d.datname = current_database()", .{try split.catalogObjectLit(arena, dialect, parts)}),
        .mysql => return msgfmt.allocPrint(arena, "SELECT " ++ mysql_cols ++ "\n" ++ mysql_from ++ "\nWHERE c.TABLE_SCHEMA = {s} AND c.TABLE_NAME = {s}", .{ try sql.schemaLit(arena, dialect, parts), try split.catalogNameLit(arena, dialect, table) }),
        .starrocks, .doris => {
            const schema = try sql.schemaLit(arena, dialect, parts);
            return msgfmt.allocPrint(arena,
                \\SELECT COLUMN_NAME,
                \\ CASE WHEN LOWER(DATA_TYPE) IN ('varchar', 'char', 'string') THEN 1 ELSE 0 END,
                \\ 1,
                \\ CASE WHEN LOWER(DATA_TYPE) = 'char' THEN 1 ELSE 0 END,
                \\ 0,
                \\ CASE WHEN LOWER(DATA_TYPE) IN ('varchar', 'string') THEN 1 ELSE 0 END,
                \\ COLUMN_TYPE,
                \\ '',
                \\ 1,
                \\ 0
                \\FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {s} AND TABLE_NAME = {s}
            , .{ schema, try split.catalogNameLit(arena, dialect, table) });
        },
        .clickhouse => {
            const schema = try sql.schemaLit(arena, dialect, parts);
            return msgfmt.allocPrint(arena, "SELECT " ++ ch_cols ++ "\nFROM information_schema.COLUMNS c WHERE c.TABLE_SCHEMA = {s} AND c.TABLE_NAME = {s}", .{ schema, try split.catalogNameLit(arena, dialect, table) });
        },
    }
}

/// The ClickHouse column types that are text compared byte for byte: `String`, as is
/// or `Nullable`/`LowCardinality`; a `FixedString`, padded with zero bytes, is not.
const ch_text = "('String', 'Nullable(String)', 'LowCardinality(String)', 'LowCardinality(Nullable(String))')";

/// `factsQuery`'s columns for a ClickHouse column `c`: text compared by byte, no
/// padding ignored, its `ILIKE` folding the Latin, Greek and Cyrillic pairs.
const ch_cols = "c.COLUMN_NAME, CASE WHEN c.DATA_TYPE IN " ++ ch_text ++ " THEN 1 ELSE 0 END, 1, 0, 0, CASE WHEN c.DATA_TYPE IN " ++ ch_text ++ " THEN 1 ELSE 0 END, c.DATA_TYPE, '', 1, CASE WHEN c.DATA_TYPE IN " ++ ch_text ++ " THEN 2 ELSE 0 END";

/// The number of `factsQuery`'s columns, a column's name and its facts.
const fact_cols = 10;

/// A batch's statistic row's NULL name and facts, one for each of `factsQuery`'s columns.
const no_facts = "NULL" ++ ", NULL" ** (fact_cols - 1);

/// One query answering `factsQuery` and `estimate.statsQuery` for each of `tables`,
/// in one round trip and one plan: a row per column, its table's index in `tables`
/// then `factsQuery`'s columns and a NULL, and a row per table, its index, a NULL
/// name and facts, and its row statistic last. A table the catalog lacks has no
/// column rows and a NULL statistic. Null for StarRocks and Doris, asked as before.
pub fn batchQuery(arena: std.mem.Allocator, dialect: sql.Dialect, tables: []const []const []const u8) !?[]const u8 {
    if (tables.len == 0) return null;
    var list = std.array_list.Managed(u8).init(arena);
    const w = list.writer();
    switch (dialect) {
        .sqlserver, .postgres => {
            for (tables, 0..) |parts, k| {
                if (k > 0) try w.writeAll(", ");
                const lit = try split.catalogObjectLit(arena, dialect, parts);
                if (dialect == .sqlserver) try w.print("({d}, OBJECT_ID({s}))", .{ k, lit }) else try w.print("({d}, to_regclass({s}))", .{ k, lit });
            }
            const ids = list.items;
            if (dialect == .sqlserver) return try msgfmt.allocPrint(arena, "SELECT o.k, " ++ mssql_cols ++ ", CAST(NULL AS bigint)\nFROM (VALUES {s}) o(k, id) JOIN sys.columns c ON c.object_id = o.id" ++
                "\nUNION ALL\nSELECT o.k, " ++ no_facts ++ ", (SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = o.id AND p.index_id IN (0, 1))\nFROM (VALUES {s}) o(k, id)", .{ ids, ids });
            return try msgfmt.allocPrint(arena, "SELECT o.k, " ++ pg_cols ++ ", CAST(NULL AS bigint)\nFROM (VALUES {s}) o(k, id) JOIN pg_attribute a ON a.attrelid = o.id " ++ pg_joins ++
                "\nWHERE a.attnum > 0 AND NOT a.attisdropped AND d.datname = current_database()" ++
                "\nUNION ALL\nSELECT o.k, " ++ no_facts ++ ", CAST(c.reltuples AS BIGINT)\nFROM (VALUES {s}) o(k, id) JOIN pg_class c ON c.oid = o.id", .{ ids, ids });
        },
        .mysql => {
            const lits = try arena.alloc([2][]const u8, tables.len);
            for (tables, lits) |parts, *l| l.* = .{ try sql.schemaLit(arena, dialect, parts), try split.catalogNameLit(arena, dialect, parts[parts.len - 1]) };
            return try msgfmt.allocPrint(arena, "SELECT {s}, " ++ mysql_cols ++ ", NULL\n" ++ mysql_from ++ "\nWHERE {s}\nUNION ALL\nSELECT {s}, " ++ no_facts ++ ", t.TABLE_ROWS\nFROM information_schema.TABLES t\nWHERE {s}", .{
                try tableIndex(arena, lits, "c"), try anyTable(arena, lits, "c"),
                try tableIndex(arena, lits, "t"), try anyTable(arena, lits, "t"),
            });
        },
        .clickhouse => {
            const lits = try arena.alloc([2][]const u8, tables.len);
            for (tables, lits) |parts, *l| l.* = .{ try sql.schemaLit(arena, dialect, parts), try split.catalogNameLit(arena, dialect, parts[parts.len - 1]) };
            return try msgfmt.allocPrint(arena, "SELECT {s}, " ++ ch_cols ++ ", NULL\nFROM information_schema.COLUMNS c\nWHERE {s}\nUNION ALL\nSELECT {s}, " ++ no_facts ++ ", t.TABLE_ROWS\nFROM information_schema.TABLES t\nWHERE {s}", .{
                try tableIndex(arena, lits, "c"), try anyTable(arena, lits, "c"),
                try tableIndex(arena, lits, "t"), try anyTable(arena, lits, "t"),
            });
        },
        .starrocks, .doris => return null,
    }
}

/// `CASE WHEN <is table 0> THEN 0 ... END` over the catalog view aliased `alias`, each
/// table by its schema and name literals.
fn tableIndex(arena: std.mem.Allocator, lits: []const [2][]const u8, alias: []const u8) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    try out.appendSlice("CASE");
    for (lits, 0..) |l, k| try out.writer().print(" WHEN {s}.TABLE_SCHEMA = {s} AND {s}.TABLE_NAME = {s} THEN {d}", .{ alias, l[0], alias, l[1], k });
    try out.appendSlice(" END");
    return out.items;
}

/// `(<is table 0>) OR (<is table 1>) ...` over the catalog view aliased `alias`.
fn anyTable(arena: std.mem.Allocator, lits: []const [2][]const u8, alias: []const u8) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    for (lits, 0..) |l, k| {
        if (k > 0) try out.appendSlice(" OR ");
        try out.writer().print("({s}.TABLE_SCHEMA = {s} AND {s}.TABLE_NAME = {s})", .{ alias, l[0], alias, l[1] });
    }
    return out.items;
}

pub fn qualStr(arena: std.mem.Allocator, q: ast.QualName) ![]const u8 {
    if (q.parts.len == 1) return q.parts[0];
    return std.mem.join(arena, ".", q.parts);
}

test "facts: the SQL Server catalog query names the table with an N literal, so a non-code-page name resolves" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const q = try factsQuery(a, .sqlserver, &.{ "dbo", "Ação" });
    try std.testing.expect(std.mem.startsWith(u8, q, "SELECT c.name,\n CASE WHEN c.collation_name IS NULL THEN 0 ELSE 1 END,\n"));
    try std.testing.expect(std.mem.endsWith(u8, q, " c.collation_name,\n CASE WHEN CAST(SERVERPROPERTY('ProductMajorVersion') AS int) >= 14 OR CAST(SERVERPROPERTY('EngineEdition') AS int) IN (5, 8) THEN 1 ELSE 0 END,\n" ++
        " CASE WHEN c.collation_name IS NULL OR c.collation_name LIKE 'Turkish%' OR c.collation_name LIKE 'Azeri%' THEN 0 ELSE 1 END\nFROM sys.columns c WHERE c.object_id = OBJECT_ID(N'[dbo].[Ação]')"));
    const pg = try factsQuery(a, .postgres, &.{ "s", "Ação" });
    try std.testing.expect(std.mem.indexOf(u8, pg, "FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid\nLEFT JOIN pg_collation co") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg, "a.attrelid = '\"s\".\"Ação\"'::regclass") != null);
    const my = try factsQuery(a, .mysql, &.{ "db", "Ação" });
    try std.testing.expect(std.mem.endsWith(u8, my, "WHERE c.TABLE_SCHEMA = 'db' AND c.TABLE_NAME = 'Ação'"));
}

test "facts: one catalog query asks the facts and row statistic of several tables, per dialect" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const tables = [_][]const []const u8{ &.{ "dbo", "SRA010" }, &.{ "dbo", "a]b" } };
    const ms = (try batchQuery(a, .sqlserver, &tables)).?;
    try std.testing.expect(std.mem.startsWith(u8, ms, "SELECT o.k, c.name,\n"));
    try std.testing.expect(std.mem.indexOf(u8, ms, " LIKE 'Azeri%' THEN 0 ELSE 1 END, CAST(NULL AS bigint)\nFROM (VALUES (0, OBJECT_ID(N'[dbo].[SRA010]')), (1, OBJECT_ID(N'[dbo].[a]]b]'))) o(k, id) JOIN sys.columns c ON c.object_id = o.id\nUNION ALL\n") != null);
    try std.testing.expect(std.mem.endsWith(u8, ms, "SELECT o.k, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, (SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = o.id AND p.index_id IN (0, 1))\nFROM (VALUES (0, OBJECT_ID(N'[dbo].[SRA010]')), (1, OBJECT_ID(N'[dbo].[a]]b]'))) o(k, id)"));

    const pg = (try batchQuery(a, .postgres, &.{ &.{ "public", "o'k" }, &.{"t"} })).?;
    try std.testing.expect(std.mem.indexOf(u8, pg, "FROM (VALUES (0, to_regclass('\"public\".\"o''k\"')), (1, to_regclass('\"t\"'))) o(k, id) JOIN pg_attribute a ON a.attrelid = o.id JOIN pg_type t") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg, "\nWHERE a.attnum > 0 AND NOT a.attisdropped AND d.datname = current_database()\nUNION ALL\n") != null);
    try std.testing.expect(std.mem.endsWith(u8, pg, "CAST(c.reltuples AS BIGINT)\nFROM (VALUES (0, to_regclass('\"public\".\"o''k\"')), (1, to_regclass('\"t\"'))) o(k, id) JOIN pg_class c ON c.oid = o.id"));

    const my = (try batchQuery(a, .mysql, &.{ &.{ "erp", "t" }, &.{"u"} })).?;
    try std.testing.expect(std.mem.startsWith(u8, my, "SELECT CASE WHEN c.TABLE_SCHEMA = 'erp' AND c.TABLE_NAME = 't' THEN 0 WHEN c.TABLE_SCHEMA = DATABASE() AND c.TABLE_NAME = 'u' THEN 1 END, c.COLUMN_NAME,\n"));
    try std.testing.expect(std.mem.indexOf(u8, my, "\nWHERE (c.TABLE_SCHEMA = 'erp' AND c.TABLE_NAME = 't') OR (c.TABLE_SCHEMA = DATABASE() AND c.TABLE_NAME = 'u')\nUNION ALL\n") != null);
    try std.testing.expect(std.mem.endsWith(u8, my, "SELECT CASE WHEN t.TABLE_SCHEMA = 'erp' AND t.TABLE_NAME = 't' THEN 0 WHEN t.TABLE_SCHEMA = DATABASE() AND t.TABLE_NAME = 'u' THEN 1 END, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, t.TABLE_ROWS\nFROM information_schema.TABLES t\nWHERE (t.TABLE_SCHEMA = 'erp' AND t.TABLE_NAME = 't') OR (t.TABLE_SCHEMA = DATABASE() AND t.TABLE_NAME = 'u')"));

    try std.testing.expect((try batchQuery(a, .starrocks, &tables)) == null);
    try std.testing.expect((try batchQuery(a, .doris, &tables)) == null);
}

test "facts: a catalog answer of fewer columns than asked, or a name that is no text, is refused instead of read past" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const column = @import("../../exec/column.zig");
    const Batch = @import("../../exec/batch.zig").Batch;
    const int = types.Type.init(.int).asNullable();
    var fields: [fact_cols]types.Schema.Field = undefined;
    var cols: [fact_cols]column.Column = undefined;
    for (&fields, &cols) |*f, *c| {
        f.* = .{ .name = "x", .ty = int };
        var b = column.Builder.init(a, int);
        try b.append(.{ .int = 1 });
        c.* = try b.finish();
    }
    const schema = types.Schema{ .fields = &fields };
    var f0 = pushdown.Facts.init(a);
    var answers = [_]TableAnswer{.{ .facts = &f0 }};
    try std.testing.expectError(error.CatalogAnswerShape, takeRows(&answers, Batch{ .schema = &schema, .columns = cols[0..3], .len = 1 }));
    try std.testing.expectError(error.CatalogAnswerShape, takeFacts(a, &f0, Batch{ .schema = &schema, .columns = cols[0..4], .len = 1 }));
    try std.testing.expectError(error.CatalogAnswerShape, takeFacts(a, &f0, Batch{ .schema = &schema, .columns = &cols, .len = 1 }));
}

test "facts: a batch's rows land on their tables, a column's facts by its name and a table's statistic on its own row" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const column = @import("../../exec/column.zig");
    const Batch = @import("../../exec/batch.zig").Batch;
    const int = types.Type.init(.int).asNullable();
    const str = types.Type.init(.string).asNullable();
    const tys = [_]types.Type{ int, str, int, int, int, int, int, str, str, int, int, int };
    const rows = [_][12]Value{
        .{ .{ .int = 1 }, .{ .string = "RJ_DESC" }, .{ .int = 1 }, .{ .int = 0 }, .{ .int = 1 }, .{ .int = 0 }, .{ .int = 0 }, .{ .string = "char(20,0,0)" }, .{ .string = "Latin1_General_CI_AS" }, .{ .int = 1 }, .{ .int = 1 }, .null },
        .{ .{ .int = 0 }, .{ .string = "RA_SALARIO" }, .{ .int = 0 }, .{ .int = 0 }, .{ .int = 1 }, .{ .int = 0 }, .{ .int = 0 }, .{ .string = "float(8,53,0)" }, .null, .{ .int = 0 }, .{ .int = 0 }, .null },
        .{ .{ .int = 0 }, .null, .null, .null, .null, .null, .null, .null, .null, .null, .null, .{ .int = 3000 } },
        .{ .{ .int = 1 }, .null, .null, .null, .null, .null, .null, .null, .null, .null, .null, .null },
        .{ .{ .int = 7 }, .{ .string = "stray" }, .{ .int = 1 }, .{ .int = 0 }, .{ .int = 1 }, .{ .int = 0 }, .{ .int = 0 }, .null, .null, .null, .{ .int = 2 }, .null },
    };
    var fields: [12]types.Schema.Field = undefined;
    var cols: [12]column.Column = undefined;
    for (&fields, &cols, tys, 0..) |*f, *c, ty, i| {
        f.* = .{ .name = "x", .ty = ty };
        var b = column.Builder.init(a, ty);
        for (rows) |row| try b.append(row[i]);
        c.* = try b.finish();
    }
    const schema = types.Schema{ .fields = &fields };
    var f0 = pushdown.Facts.init(a);
    var f1 = pushdown.Facts.init(a);
    var answers = [_]TableAnswer{ .{ .facts = &f0, .rows = 5 }, .{ .facts = &f1, .rows = 5 } };
    try takeRows(&answers, Batch{ .schema = &schema, .columns = &cols, .len = rows.len });
    try std.testing.expectEqual(@as(?u64, 3000), answers[0].rows);
    try std.testing.expectEqual(@as(?u64, null), answers[1].rows);
    try std.testing.expectEqual(@as(usize, 1), f0.count());
    try std.testing.expect(!f0.get("RA_SALARIO").?.text);
    try std.testing.expectEqualStrings("float(8,53,0)", f0.get("RA_SALARIO").?.declared);
    const desc = f1.get("RJ_DESC").?;
    try std.testing.expect(desc.text and !desc.byte_order and desc.pads and desc.trims);
    try std.testing.expect(!f0.get("RA_SALARIO").?.trims);
    try std.testing.expectEqualStrings("Latin1_General_CI_AS", desc.collation);
    try std.testing.expectEqual(pushdown.Fold.ascii, desc.fold);
    try std.testing.expectEqual(pushdown.Fold.none, f0.get("RA_SALARIO").?.fold);
    try std.testing.expect(f1.get("stray") == null);
}
