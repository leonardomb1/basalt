//! What a SQL table's catalog says of its columns (types, collation, nullability),
//! asked once per run and cached, for the pushdown rules.

const Env = @import("../env.zig").Env;
const SqlConnInfo = @import("../connect.zig").SqlConnInfo;
const Value = @import("../../exec/value.zig").Value;
const ast = @import("../../lang/ast.zig");
const catalogQuery = @import("../plan/estimate.zig").catalogQuery;
const pushdown = @import("../pushdown.zig");
const split = @import("split.zig");
const sql = @import("../../db/sql.zig");
const sqlConnInfo = @import("../connect.zig").sqlConnInfo;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");

/// Per-column text and collation facts that decide which text comparisons may
/// descend. A catalog that cannot be asked answers nothing, keeping them in the engine.
pub fn columnFacts(env: *Env, rd: ast.Read) !?*const pushdown.Facts {
    if (rd.shape) |sh| return shapeFacts(env, rd.connector, sh);
    if (rd.form != .table) return null;
    return tableFacts(env, rd.connector, rd.form.table);
}

/// `columnFacts` of table `table` of connection `connector`.
fn tableFacts(env: *Env, connector: []const u8, table: ast.QualName) !?*const pushdown.Facts {
    const conn = env.connections.get(connector) orelse return null;
    const info = sqlConnInfo(conn) orelse return null;
    const cache = env.facts_cache orelse return null;
    const key = try msgfmt.allocPrint(env.arena, "{s}\x00{s}", .{ connector, try qualStr(env.arena, table) });
    const Ask = struct { env: *Env, conn: ast.Connection, info: SqlConnInfo, parts: []const []const u8, name: []const u8 };
    const ask = Ask{ .env = env, .conn = conn, .info = info, .parts = table.parts, .name = key[connector.len + 1 ..] };
    return try cache.facts.get(cache, key, ask, struct {
        fn compute(x: Ask, scratch: std.mem.Allocator) !*const pushdown.Facts {
            const facts = try scratch.create(pushdown.Facts);
            facts.* = pushdown.Facts.init(scratch);
            probeFacts(x.env, scratch, x.conn, x.info, x.parts, facts) catch |e| {
                if (e == error.OutOfMemory) return e;
                facts.clearRetainingCapacity();
                x.env.log.log(.debug, "catalog facts for {s}: not available ({s}); text comparisons stay in the engine", .{ x.name, @errorName(e) });
            };
            return facts;
        }
    }.compute);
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

fn probeFacts(env: *Env, ca: std.mem.Allocator, conn: ast.Connection, info: SqlConnInfo, parts: []const []const u8, out: *pushdown.Facts) !void {
    const Ctx = struct { ca: std.mem.Allocator, out: *pushdown.Facts };
    try catalogQuery(env, conn, info, try factsQuery(env.arena, info.dialect, parts), Ctx{ .ca = ca, .out = out }, struct {
        fn rows(cx: Ctx, b: anytype) !void {
            var r: usize = 0;
            while (r < b.len) : (r += 1) {
                const name = b.columns[0].getValue(r);
                if (name.isNull()) continue;
                try cx.out.put(try cx.ca.dupe(u8, name.string), .{
                    .text = flag(b.columns[1].getValue(r)),
                    .byte_order = flag(b.columns[2].getValue(r)),
                    .pads = flag(b.columns[3].getValue(r)),
                    .wide = flag(b.columns[4].getValue(r)),
                    .eq_bytes = flag(b.columns[5].getValue(r)),
                    .declared = switch (b.columns[6].getValue(r)) {
                        .string => |t| try cx.ca.dupe(u8, t),
                        else => "",
                    },
                    .collation = if (b.columns.len < 8) "" else switch (b.columns[7].getValue(r)) {
                        .string => |t| try cx.ca.dupe(u8, t),
                        else => "",
                    },
                });
            }
        }
    }.rows);
}

fn flag(v: Value) bool {
    return switch (v) {
        .int => |i| i != 0,
        .bool => |x| x,
        .string => |s| std.mem.eql(u8, std.mem.trim(u8, s, " "), "1"),
        else => false,
    };
}

/// One row per column: name, is text, compares by byte, ignores trailing spaces,
/// multi-byte, equal only by bytes, its declared type as the catalog spells it, and
/// its collation's name.
/// Byte order is judged from the server's own collation data (C/POSIX,
/// builtin, `_bin`/`_BIN2`), never a locale's name; musl libc locales compare bytes.
fn factsQuery(arena: std.mem.Allocator, dialect: sql.Dialect, parts: []const []const u8) ![]const u8 {
    const table = parts[parts.len - 1];
    switch (dialect) {
        .sqlserver => {
            return msgfmt.allocPrint(arena,
                \\SELECT c.name,
                \\ CASE WHEN c.collation_name IS NULL THEN 0 ELSE 1 END,
                \\ CASE WHEN c.collation_name LIKE '%[_]BIN2%' THEN 1
                \\      WHEN c.collation_name LIKE '%[_]BIN' AND TYPE_NAME(c.system_type_id) IN ('char', 'varchar', 'text') THEN 1 ELSE 0 END,
                \\ 1,
                \\ CASE WHEN TYPE_NAME(c.system_type_id) IN ('nchar', 'nvarchar', 'ntext') THEN 1 ELSE 0 END,
                \\ 0,
                \\ CONCAT(TYPE_NAME(c.user_type_id), '(', c.max_length, ',', c.precision, ',', c.scale, ')'),
                \\ c.collation_name
                \\FROM sys.columns c WHERE c.object_id = OBJECT_ID({s})
            , .{try split.catalogObjectLit(arena, dialect, parts)});
        },
        .postgres => {
            return msgfmt.allocPrint(arena,
                \\SELECT a.attname,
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
                \\ CAST(co.collname AS text)
                \\FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
                \\LEFT JOIN pg_collation co ON co.oid = a.attcollation
                \\CROSS JOIN pg_database d
                \\CROSS JOIN LATERAL (SELECT
                \\   CASE WHEN co.collname = 'default' THEN coalesce(to_jsonb(d) ->> 'datlocprovider', 'c')
                \\        ELSE coalesce(to_jsonb(co) ->> 'collprovider', 'c') END AS prov,
                \\   CASE WHEN co.collname = 'default' THEN d.datcollate ELSE to_jsonb(co) ->> 'collcollate' END AS locale) x
                \\WHERE a.attrelid = {s}::regclass AND a.attnum > 0 AND NOT a.attisdropped AND d.datname = current_database()
            , .{try split.catalogObjectLit(arena, dialect, parts)});
        },
        .mysql => {
            const schema = try sql.schemaLit(arena, dialect, parts);
            return msgfmt.allocPrint(arena,
                \\SELECT c.COLUMN_NAME,
                \\ CASE WHEN c.COLLATION_NAME IS NULL THEN 0 ELSE 1 END,
                \\ CASE WHEN c.COLLATION_NAME = 'binary' OR RIGHT(c.COLLATION_NAME, 4) = '_bin' THEN 1 ELSE 0 END,
                \\ CASE WHEN co.PAD_ATTRIBUTE = 'NO PAD' THEN 0 ELSE 1 END,
                \\ CASE WHEN c.CHARACTER_SET_NAME IN ('ucs2', 'utf16', 'utf16le', 'utf32') THEN 1 ELSE 0 END,
                \\ CASE WHEN (c.COLLATION_NAME = 'binary' OR RIGHT(c.COLLATION_NAME, 4) = '_bin') AND co.PAD_ATTRIBUTE = 'NO PAD' THEN 1 ELSE 0 END,
                \\ c.COLUMN_TYPE,
                \\ c.COLLATION_NAME
                \\FROM information_schema.COLUMNS c LEFT JOIN information_schema.COLLATIONS co ON co.COLLATION_NAME = c.COLLATION_NAME
                \\WHERE c.TABLE_SCHEMA = {s} AND c.TABLE_NAME = {s}
            , .{ schema, try split.catalogNameLit(arena, dialect, table) });
        },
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
                \\ ''
                \\FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {s} AND TABLE_NAME = {s}
            , .{ schema, try split.catalogNameLit(arena, dialect, table) });
        },
    }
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
    try std.testing.expect(std.mem.endsWith(u8, q, "WHERE c.object_id = OBJECT_ID(N'[dbo].[Ação]')"));
    const pg = try factsQuery(a, .postgres, &.{ "s", "Ação" });
    try std.testing.expect(std.mem.indexOf(u8, pg, "a.attrelid = '\"s\".\"Ação\"'::regclass") != null);
    const my = try factsQuery(a, .mysql, &.{ "db", "Ação" });
    try std.testing.expect(std.mem.endsWith(u8, my, "WHERE c.TABLE_SCHEMA = 'db' AND c.TABLE_NAME = 'Ação'"));
}
