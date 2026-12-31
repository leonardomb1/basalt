//! Key pushdown: a join hands one side's key values to the other side's SQL read,
//! which then asks its database for only the rows that can match.
//!
//! Which side gives: a SQL right side takes the left side's keys (the left is read
//! ahead into memory, up to a cap, and replayed), else a SQL left side takes the
//! right side's keys once it is indexed. Dropping rows of the side that takes is
//! sound only where the join never emits its unmatched rows: the right side for
//! inner, left, semi and anti joins, the left side for inner, right and semi ones.
//! A null-aware anti join (`NOT IN`) is left alone, as a NULL it would filter out
//! changes its answer. `WITH (key_pushdown = false)` on the join turns it off.
//! A SQL read heading a chain also takes each later join's keys (`laterReach`):
//! each join binds its own predicate and they are AND-ed into the one query, which
//! goes out once the innermost join pulls, after every join above it has pushed.
//!
//! The taking side's SQL read is a `LateSql`: its schema comes from a `WHERE 1 = 0`
//! probe while planning, and the real query goes out on its first pull, with the
//! keys AND-ed into its `WHERE`. A join key is traced back through the side's
//! filters and selects to an expression over the read's own columns (`traceKey`);
//! a side with anything else between its read and the join, or a key that is no
//! function of the read's columns, takes nothing. A computed key (`trim(code)`)
//! goes as its expression translated as a value the source computes exactly as the
//! engine (`render`), the catalog asked for the facts that takes (`wantsFacts`),
//! and as nothing where no exact translation exists.
//!
//! The predicate may only ever keep more rows than match, never fewer, so a
//! value the dialect cannot spell drops that key's predicate rather than the
//! value: up to `op.Join.push_cap` distinct values go as `IN (…)`; past it an
//! integer key goes as a few ranges when they cover well under its span
//! (`keyset.ranged`), else a number, decimal, date or timestamp key goes as its
//! min/max range and a text
//! key as nothing, since a collation orders text otherwise than basalt. Text
//! compared under a case- or trailing-space-insensitive collation keeps more rows
//! than match, which the join then discards. A SQL Server date-time or time key goes
//! by its declared type (`msKey`), as a DATETIME2 would drop a `datetime` row the
//! engine matches, and a legacy `text` one as its `VARCHAR(MAX)`, which compares.
//!
//! A Parquet file or folder, local or read by range, takes keys the same way and
//! on the same terms (`ParquetKeys`), but nothing is re-read: its row groups whose
//! min/max statistics hold no key value (or, past the cap, no part of the keys'
//! range) are skipped, and over a network never fetched.
//! Only a key that is one of the file's columns as is counts; a computed one, or a
//! group without statistics of the key's own kind (a text one's count only where
//! the footer orders the column by its type, `groupMayHoldKeys`), keeps every
//! group. A SQL side
//! takes before a Parquet one, so two sides never wait on each other's keys. A large
//! Parquet right side takes them ahead of the join (`run/keyed_side.zig`).

const Env = @import("../env.zig").Env;
const Value = @import("../../exec/value.zig").Value;
const ast = @import("../../lang/ast.zig");
const connect = @import("../connect.zig");
const driver = @import("../../exec/driver.zig");
const eval = @import("../../exec/eval.zig");
const sql_read = @import("../connect/sql_read.zig");
const folder = @import("../../store/folder.zig");
const lake = @import("../../format/lake/table.zig");
const ftp = @import("../../store/ftp.zig");
const op = @import("../../exec/op.zig");
const pqdecode = @import("../../format/parquet/read.zig");
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const projectedFrom = @import("../pushdown/hoist.zig").projectedFrom;
const translate = @import("../pushdown/translate.zig");
const mssql = @import("../pushdown/sqlserver.zig");
const civil = @import("../../base/civil.zig");
const textconv = @import("../../exec/textconv.zig");
const types = @import("../../lang/types.zig");

pub const Dialect = translate.Dialect;

/// Whether a join after the first can narrow the pipeline's head read too: `before`
/// (the pipeline up to it) is the read, filters and selects, the first join, then
/// only joins and filters, so an unqualified left key is still the read's column
/// under its own name. Its keys reach the read only once each join above it has
/// indexed its side, as every join pushes before it pulls.
pub fn laterReach(before: []const ast.Stage) bool {
    if (before.len < 2 or before[0].node != .read) return false;
    var i: usize = 1;
    while (i < before.len and (before[i].node == .filter or before[i].node == .select)) i += 1;
    if (i >= before.len or before[i].node != .join) return false;
    for (before[i + 1 ..]) |st| switch (st.node) {
        .join, .filter => {},
        else => return false,
    };
    return true;
}

/// Whether `WITH (key_pushdown = false)` turned pushdown off for a join.
pub fn disabled(hints: []const ast.Hint) bool {
    for (hints) |h| {
        if (!std.mem.eql(u8, h.key, "key_pushdown")) continue;
        return switch (h.value) {
            .ident, .str => |s| !textconv.boolText(.key_pushdown, s).?,
            .int => |i| i == 0,
            .flag, .later, .expr => false,
        };
    }
    return false;
}

/// The join kinds whose right side may lose rows that match nothing on the left;
/// never a join with no key, which has none to send.
pub fn rightMayNarrow(j: ast.Join) bool {
    if (j.null_aware or j.keyless()) return false;
    return switch (j.kind) {
        .inner, .left, .semi, .anti => true,
        else => false,
    };
}

/// The join kinds whose left side may lose rows that match nothing on the right;
/// never a join with no key.
pub fn leftMayNarrow(j: ast.Join) bool {
    return !j.keyless() and dropsLeft(j.kind, j.null_aware);
}

/// Whether a join of `kind` over equality keys emits nothing for a left row that
/// matches no right one.
pub fn dropsLeft(kind: ast.JoinKind, null_aware: bool) bool {
    if (null_aware) return false;
    return switch (kind) {
        .inner, .right, .semi => true,
        else => false,
    };
}

/// The dialect of a SQL read whose rows may be narrowed: a table or query of a SQL
/// connection, followed by nothing but filters and selects.
pub fn sqlDialect(env: *Env, stages: []const ast.Stage) ?Dialect {
    if (stages.len == 0 or stages[0].node != .read) return null;
    const rd = stages[0].node.read;
    const conn = env.connections.get(rd.connector) orelse return null;
    const info = connect.sqlConnInfo(conn) orelse return null;
    if (!sql_read.pushableRead(info.dialect, rd)) return null;
    for (stages[1..]) |st| switch (st.node) {
        .filter, .select => {},
        else => return null,
    };
    return info.dialect;
}

/// What a read at the head of `stages` takes keys as: its SQL dialect, or a
/// Parquet file or folder, followed by nothing but filters and selects.
pub const Want = union(enum) { sql: Dialect, parquet };

pub fn takerFor(env: *Env, stages: []const ast.Stage) !?Want {
    if (sqlDialect(env, stages)) |d| return .{ .sql = d };
    if (try parquetSide(env, stages)) return .parquet;
    return null;
}

/// A Parquet file, or a folder of them, local or read by range, with nothing but
/// filters and selects after it: skipped row groups are never fetched. FTP reads a
/// file whole, so it gains nothing. A folder that cannot be listed is left to fail
/// on its read.
pub fn parquetSide(env: *Env, stages: []const ast.Stage) !bool {
    if (stages.len == 0 or stages[0].node != .read) return false;
    const rd = stages[0].node.read;
    if (!std.mem.eql(u8, rd.connector, "csv") or rd.form != .path or rd.held != null) return false;
    for (stages[1..]) |st| switch (st.node) {
        .filter, .select => {},
        else => return false,
    };
    const path = rd.form.path;
    if (ftp.isUrl(path)) return false;
    if (!lake.isTablePath(path)) return pqdecode.Reader.isPath(path);
    const fr = (connect.resolveFolder(env, path, stages[0].hints) catch return false) orelse return false;
    return fr.kind == .parquet;
}

/// Column `name` after `stages` (what follows a read: filters and selects) as an
/// expression over the read's own columns, or null when a select drops it or a
/// stage of another kind sits in between.
pub fn traceKey(arena: std.mem.Allocator, stages: []const ast.Stage, name: []const u8) !?*ast.Expr {
    const parts = try arena.alloc([]const u8, 1);
    parts[0] = name;
    var cur = try ast.mk(arena, .{ .field = .{ .parts = parts } });
    var i = stages.len;
    while (i > 0) {
        i -= 1;
        switch (stages[i].node) {
            .filter => {},
            .select => |items| cur = (try backThrough(arena, cur, items)) orelse return null,
            else => return null,
        }
    }
    return cur;
}

const Back = struct { arena: std.mem.Allocator, items: []const ast.SelectItem, ok: *bool };

/// `e` with each column swapped for what the select list made it from.
fn backThrough(arena: std.mem.Allocator, e: *ast.Expr, items: []const ast.SelectItem) !?*ast.Expr {
    var ok = true;
    const out = try backRecur(.{ .arena = arena, .items = items, .ok = &ok }, e);
    return if (ok) out else null;
}

/// A column written with its table keeps that name through a `*`, whatever the star
/// renames, but for one a rename gives a table, and through an item that is it; past a
/// `* REPLACE`, which may be of it under another name, or any other item it is not known.
fn backRecur(cx: Back, e: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
    if (e.* == .field and !e.field.dollar) {
        const q = e.field;
        if (q.parts.len > 1) for (cx.items) |it| switch (it) {
            .star, .star_except => return @constCast(e),
            .star_rename => |rs| {
                for (rs) |r| if (std.mem.eql(u8, r.rel, q.parts[0]) and std.mem.eql(u8, r.to, q.last())) return fieldOf(cx.arena, r.from);
                return @constCast(e);
            },
            else => {},
        };
        if (q.parts.len > 1) {
            for (cx.items) |it| if (it == .field and it.field.eql(q)) return @constCast(e);
            cx.ok.* = false;
            return @constCast(e);
        }
        if (try source(cx.arena, cx.items, e.field.last())) |src| return src;
        cx.ok.* = false;
        return @constCast(e);
    }
    return ast.rebuildExpr(cx.arena, e, cx, backRecur);
}

/// What output column `name` of a select list is made from: a computed item's
/// expression, else the input column `hoist.projectedFrom` traces it to.
fn source(arena: std.mem.Allocator, items: []const ast.SelectItem, name: []const u8) !?*ast.Expr {
    for (items) |it| switch (it) {
        .computed => |c| if (std.mem.eql(u8, c.name, name)) return c.expr,
        else => {},
    };
    const q = (try projectedFrom(arena, items, name)) orelse return null;
    return try ast.mk(arena, .{ .field = q });
}

/// `e` by the names the columns of `schema`, its read's, have there: `b.id` of a join the
/// read itself runs is its `id_r`. Null for a column the read has not.
fn inRead(arena: std.mem.Allocator, schema: types.Schema, e: *const ast.Expr) !?*ast.Expr {
    const Cx = struct {
        arena: std.mem.Allocator,
        schema: types.Schema,
        ok: *bool,

        fn recur(cx: @This(), n: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
            if (n.* != .field or n.field.dollar or n.field.parts.len < 2) return ast.rebuildExpr(cx.arena, n, cx, recur);
            const i = cx.schema.resolve(n.field.parts) orelse {
                cx.ok.* = false;
                return @constCast(n);
            };
            return fieldOf(cx.arena, cx.schema.fields[i].name);
        }
    };
    var ok = true;
    const out = try Cx.recur(.{ .arena = arena, .schema = schema, .ok = &ok }, e);
    return if (ok) out else null;
}

fn fieldOf(arena: std.mem.Allocator, name: []const u8) !*ast.Expr {
    const parts = try arena.alloc([]const u8, 1);
    parts[0] = name;
    const e = try ast.mk(arena, .{ .field = .{ .parts = parts } });
    return e;
}

/// How a key's expression over the read's columns is translated: as a value the
/// source computes exactly as the engine does, the IN list or range then comparing
/// it, as a computed key the source computed otherwise (a `trim` stripping spaces
/// alone) would miss rows the engine matches.
fn keyOpts(schema: types.Schema, facts: ?*const translate.Facts, wants: ?*bool) translate.Opts {
    return .{ .schema = schema, .check_fields = true, .need = .exact, .facts = facts, .wants_facts = wants };
}

/// The `WHERE` that keeps every row of a read whose key `exprs[i]` (null: not
/// traceable) could equal one of `keys[i]`, or null for no narrowing at all; a
/// computed key goes as its translation `IN (…)` where that is exact, else as
/// nothing. `facts` the catalog's facts of the read's columns (`factsFor`).
pub fn render(arena: std.mem.Allocator, dialect: Dialect, schema: types.Schema, facts: ?*const translate.Facts, exprs: []const ?*ast.Expr, keys: []const op.KeyValues) !?[]const u8 {
    var parts = std.array_list.Managed([]const u8).init(arena);
    for (exprs, keys) |maybe, kv| {
        const e = maybe orelse continue;
        if (kv.values.len == 0 and !kv.overflow) return "1 = 0";
        const key_sql = (try translate.translateValue(arena, e, dialect, keyOpts(schema, facts, null))) orelse continue;
        if (dialect == .sqlserver) if (try msKey(arena, schema, facts, e, kv, key_sql)) |k| {
            if (k.len > 0) try parts.append(k);
            continue;
        };
        if (!kv.overflow) {
            var list = std.array_list.Managed(u8).init(arena);
            var ok = true;
            for (kv.values, 0..) |v, i| {
                const lit = (try literal(arena, dialect, v, false)) orelse {
                    ok = false;
                    break;
                };
                if (i > 0) try list.appendSlice(", ");
                try list.appendSlice(lit);
            }
            if (ok) {
                try parts.append(try msgfmt.allocPrint(arena, "{s} IN ({s})", .{ key_sql, list.items }));
                continue;
            }
        }
        if (kv.ranges.len > 0) {
            var list = std.array_list.Managed(u8).init(arena);
            try list.append('(');
            for (kv.ranges, 0..) |rg, i| {
                if (i > 0) try list.appendSlice(" OR ");
                try list.print("{s} >= {d} AND {s} <= {d}", .{ key_sql, rg[0], key_sql, rg[1] });
            }
            try list.append(')');
            try parts.append(list.items);
            continue;
        }
        const lo = (try literal(arena, dialect, kv.min orelse continue, true)) orelse continue;
        const hi = (try literal(arena, dialect, kv.max orelse continue, true)) orelse continue;
        try parts.append(try msgfmt.allocPrint(arena, "{s} >= {s} AND {s} <= {s}", .{ key_sql, lo, key_sql, hi }));
    }
    if (parts.items.len == 0) return null;
    return try std.mem.join(arena, " AND ", parts.items);
}

/// A SQL Server date-time or time key `e` as its catalog declares it, whose values
/// the engine reads to the microsecond (`pushdown/sqlserver.zig`): a `datetime`'s
/// values as the ticks the engine reads as them, a value no tick reads as dropped
/// (no row here can match it); a 7th place's or a type not known's as the range of
/// the values, reaching every row the engine could match. "" for no narrowing, null
/// for a key the plain values spell exactly.
fn msKey(arena: std.mem.Allocator, schema: types.Schema, facts: ?*const translate.Facts, e: *const ast.Expr, kv: op.KeyValues, key_sql: []const u8) !?[]const u8 {
    if (e.* != .field or e.field.parts.len != 1) return null;
    const name = e.field.parts[0];
    const i = schema.indexOf(name) orelse return null;
    const shape: mssql.Shape = switch (schema.fields[i].ty.kind) {
        .timestamp => .timestamp,
        .time => .time,
        else => return null,
    };
    const clock: mssql.Clock = blk: {
        if (facts) |fs| if (fs.get(name)) |f| if (mssql.msType(f.declared)) |t| if (mssql.clockOf(t)) |c| break :blk c[0];
        break :blk .unknown;
    };
    if (clock == .exact) return null;
    if (clock == .ticks and !kv.overflow) {
        var list = std.array_list.Managed(u8).init(arena);
        for (kv.values) |v| {
            const us = microsOf(v) orelse return "";
            const lit = (try mssql.tickOf(arena, us)) orelse continue;
            if (list.items.len > 0) try list.appendSlice(", ");
            try list.appendSlice(lit);
        }
        if (list.items.len == 0) return "1 = 0";
        return try msgfmt.allocPrint(arena, "{s} IN ({s})", .{ key_sql, list.items });
    }
    var lo: i64 = std.math.maxInt(i64);
    var hi: i64 = std.math.minInt(i64);
    const bounds: []const Value = if (kv.overflow) &.{ kv.min orelse return "", kv.max orelse return "" } else kv.values;
    for (bounds) |v| {
        const us = microsOf(v) orelse return "";
        lo = @min(lo, us);
        hi = @max(hi, us);
    }
    const a = (try mssql.stampSql(arena, clock, shape, .ge, key_sql, lo)) orelse return "";
    const b = (try mssql.stampSql(arena, clock, shape, .le, key_sql, hi)) orelse return "";
    return try msgfmt.allocPrint(arena, "{s} AND {s}", .{ a, b });
}

/// A key value as the engine's microseconds: since the epoch for a date-time (a date
/// at its midnight), since midnight for a time.
fn microsOf(v: Value) ?i64 {
    return switch (v) {
        .timestamp, .time => |t| t,
        .date => |d| @as(i64, d) * civil.us_per_day,
        else => null,
    };
}

/// The catalog's facts `render` needs of read `rd` (of `schema`) to take keys
/// `exprs` (`wantsFacts`); null where it needs none.
pub fn factsFor(env: *Env, rd: ast.Read, dialect: Dialect, schema: types.Schema, exprs: []const ?*ast.Expr) !?*const translate.Facts {
    if (!try wantsFacts(env.arena, dialect, schema, exprs)) return null;
    return connect.columnFacts(env, rd);
}

/// Whether `render` needs the catalog's facts of the read's columns for keys
/// `exprs`: on SQL Server for any key reading a text column, which may be a legacy
/// `text` no function or `=` takes, or a date-time or time one, whose type says how
/// its values meet; anywhere for a computed key whose translation asks for them
/// (`trim` on SQL Server and MySQL, where the server's version decides).
pub fn wantsFacts(arena: std.mem.Allocator, dialect: Dialect, schema: types.Schema, exprs: []const ?*ast.Expr) !bool {
    for (exprs) |maybe| {
        const e = maybe orelse continue;
        if (dialect == .sqlserver) {
            var refs = std.array_list.Managed(ast.QualName).init(arena);
            try ast.fieldsOf(e, &refs);
            for (refs.items) |q| {
                const i = schema.indexOf(q.last()) orelse continue;
                switch (schema.fields[i].ty.kind) {
                    .string, .timestamp, .time => return true,
                    else => {},
                }
            }
        }
        if (e.* == .field) continue;
        var wants = false;
        _ = try translate.translateValue(arena, e, dialect, keyOpts(schema, null, &wants));
        if (wants) return true;
    }
    return false;
}

/// Per key, the column of the read it is unchanged, or null for a computed key.
pub fn plainColumns(arena: std.mem.Allocator, exprs: []const ?*ast.Expr) ![]const ?[]const u8 {
    const out = try arena.alloc(?[]const u8, exprs.len);
    for (exprs, out) |maybe, *c| {
        c.* = null;
        const e = maybe orelse continue;
        if (e.* == .field and !e.field.dollar and e.field.parts.len == 1) c.* = e.field.parts[0];
    }
    return out;
}

/// The row-group tests for a Parquet read whose key `cols[i]` (null: computed) must
/// equal one of `keys[i]`: the values while they are all listed, else their range.
/// A key the other side holds no value of rules out every group.
pub fn keyBounds(arena: std.mem.Allocator, cols: []const ?[]const u8, keys: []const op.KeyValues) ![]const pqdecode.KeyBound {
    var out = std.array_list.Managed(pqdecode.KeyBound).init(arena);
    for (cols, keys) |maybe, kv| {
        if (kv.values.len == 0 and !kv.overflow) {
            const none = try arena.alloc(pqdecode.KeyBound, 1);
            none[0] = .{ .column = "", .none = true };
            return none;
        }
        const c = maybe orelse continue;
        try out.append(.{ .column = c, .values = if (kv.overflow) &.{} else kv.values, .min = kv.min, .max = kv.max });
    }
    return out.toOwnedSlice();
}

/// A Parquet read handed a join's keys before its first row group: the reader (or
/// the folder, for every file it opens) then skips the groups `keyBounds` rules out.
pub const ParquetKeys = struct {
    arena: std.mem.Allocator,
    reader: ?*pqdecode.Reader = null,
    folder: ?*pqdecode.Folder = null,
    cols: []const ?[]const u8 = &.{},

    pub fn push(self: *ParquetKeys) op.KeyPush {
        return .{ .ctx = self, .apply = apply };
    }

    fn apply(ctx: *anyopaque, keys: []const op.KeyValues) anyerror!void {
        const self: *ParquetKeys = @ptrCast(@alignCast(ctx));
        if (self.cols.len != keys.len) return;
        const kb = try keyBounds(self.arena, self.cols, keys);
        if (self.reader) |r| r.keys = kb;
        if (self.folder) |f| f.keys = kb;
    }
};

/// The read a join hands its keys to, SQL or Parquet.
pub const Taker = union(enum) {
    sql: *LateSql,
    parquet: *ParquetKeys,

    /// Gives the taker each key's expression over its read's columns, and returns
    /// where the join sends the keys, or null when no key reaches the read.
    pub fn bind(self: Taker, exprs: []const ?*ast.Expr) !?op.KeyPush {
        switch (self) {
            .sql => |l| return try l.push(exprs),
            .parquet => |p| {
                p.cols = try plainColumns(p.arena, exprs);
                for (p.cols) |c| if (c != null) return p.push();
                return null;
            },
        }
    }
};

/// `v` as a SQL literal, or null when it cannot be spelled exactly. Floats only
/// bound a range (`ranged`), as their text may not round-trip to the column's
/// precision; text never bounds one, as a collation may order it otherwise.
fn literal(arena: std.mem.Allocator, dialect: Dialect, v: Value, ranged: bool) !?[]const u8 {
    const opts = translate.Opts{ .need = .superset };
    return switch (v) {
        .int => |i| try msgfmt.allocPrint(arena, "{d}", .{i}),
        .decimal => try eval.valueToString(arena, v),
        .float => |f| if (ranged and std.math.isFinite(f)) try msgfmt.allocPrint(arena, "{e}", .{f}) else null,
        .string => |s| if (ranged) null else blk: {
            const e = try ast.mk(arena, .{ .str_lit = s });
            break :blk try translate.translatePred(arena, e, dialect, opts);
        },
        .date, .timestamp => blk: {
            const text = try ast.mk(arena, .{ .str_lit = try eval.valueToString(arena, v) });
            const e = try ast.mk(arena, .{ .cast = .{ .e = text, .ty = types.Type.init(if (v == .date) .date else .timestamp) } });
            break :blk try translate.translatePred(arena, e, dialect, opts);
        },
        else => null,
    };
}

/// A SQL read opened twice: once with `WHERE 1 = 0` while planning, for its schema,
/// and for real on its first pull, with whatever `push` was handed AND-ed in. The
/// probe's query is not left as the read's description, and a failure of the late
/// open is reported in the read's own words rather than the join's label for it.
pub const LateSql = struct {
    env: *Env,
    rd: ast.Read,
    hints: []const ast.Hint,
    schema_: types.Schema,
    dialect: Dialect,
    /// Each join's keys rendered as a predicate over the read's columns, AND-ed into
    /// its `WHERE` when the query goes out.
    extras: std.ArrayListUnmanaged([]const u8) = .empty,
    inner: ?driver.Source = null,
    slot: ?*op.Request = null,

    /// One join's hold on the read: its keys' expressions over the read's columns.
    const Bound = struct { late: *LateSql, exprs: []const ?*ast.Expr };

    pub fn open(env: *Env, rd: ast.Read, hints: []const ast.Hint, dialect: Dialect) !*LateSql {
        var probe = rd;
        probe.where = "1 = 0";
        const sch = try connect.probedSchema(env, probe, hints);
        env.pipe.sql_desc = try connect.sqlDescForStage(env, .{ .node = .{ .read = rd }, .hints = hints, .pos = .{ .line = 0, .col = 0 } });
        const self = try env.arena.create(LateSql);
        self.* = .{ .env = env, .rd = rd, .hints = hints, .schema_ = sch, .dialect = dialect };
        if (env.profile) |p| self.slot = try p.request(.read, try connect.readLabel(env, rd, hints), "");
        env.last_request = self.slot;
        return self;
    }

    pub fn source(self: *LateSql) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// Where a join sends its keys, `exprs` their expressions over the read's
    /// columns; several joins may each send theirs before the first pull.
    pub fn push(self: *LateSql, exprs: []const ?*ast.Expr) !op.KeyPush {
        const own = try self.env.arena.alloc(?*ast.Expr, exprs.len);
        for (exprs, own) |e, *o| o.* = if (e) |x| try inRead(self.env.arena, self.schema_, x) else null;
        const b = try self.env.arena.create(Bound);
        b.* = .{ .late = self, .exprs = own };
        return .{ .ctx = b, .apply = apply, .ranges = true };
    }

    fn apply(ctx: *anyopaque, keys: []const op.KeyValues) anyerror!void {
        const b: *Bound = @ptrCast(@alignCast(ctx));
        const self = b.late;
        if (b.exprs.len != keys.len) return;
        const facts = try factsFor(self.env, self.rd, self.dialect, self.schema_, b.exprs);
        const x = (try render(self.env.arena, self.dialect, self.schema_, facts, b.exprs, keys)) orelse return;
        try self.extras.append(self.env.arena, x);
        self.env.log.log(.debug, "key pushdown into {s}: WHERE {s}", .{ self.rd.connector, clip(x) });
    }

    fn clip(s: []const u8) []const u8 {
        return if (s.len > 400) s[0..400] else s;
    }

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *LateSql = @ptrCast(@alignCast(ptr));
        return self.schema_;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?@import("../../exec/batch.zig").Batch {
        const self: *LateSql = @ptrCast(@alignCast(ptr));
        if (self.inner == null) {
            var rd = self.rd;
            for (self.extras.items) |x| rd.where = if (rd.where.len > 0)
                try msgfmt.allocPrint(self.env.arena, "({s}) AND ({s})", .{ rd.where, x })
            else
                x;
            self.inner = connect.openSourceProjected(self.env, rd, self.hints, null, &.{}) catch |e| {
                if (self.env.diag.msg.len > 0) self.env.errctx.set("{s}", .{self.env.diag.msg});
                return e;
            };
            if (self.env.profile) |p| if (self.slot) |into| if (self.env.takeRequest()) |sent| p.adoptRequest(sent, into);
        }
        return self.inner.?.next(arena);
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *LateSql = @ptrCast(@alignCast(ptr));
        if (self.inner) |s| s.close();
        self.inner = null;
    }

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };
};

test "traceKey: through filters, selects, renames and computed keys to the read's columns" {
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\WITH b AS (SELECT code AS cc, name FROM 'x.csv' WHERE name <> '')
        \\SELECT * FROM 'y.csv' JOIN b ON trim(b.cc) = y.k;
    , &pd);
    const bst = prog.stmts[1].binding.pipeline.stages[1..];
    const e = (try traceKey(a, bst, "cc")).?;
    try testing.expectEqualStrings("code", e.field.parts[0]);
    try testing.expect((try traceKey(a, bst, "nope")) == null);

    const pos = ast.Pos{ .line = 1, .col = 1 };
    const cc = try ast.mk(a, .{ .field = .{ .parts = &.{"cc"} } });
    const trimmed = try ast.mk(a, .{ .call = .{ .name = "trim", .args = &.{cc} } });
    const with_key = [_]ast.Stage{
        bst[0],                                                                                                      bst[1],
        .{ .node = .{ .select = &.{ .star, .{ .computed = .{ .name = "__jk1", .expr = trimmed } } } }, .pos = pos },
    };
    const k = (try traceKey(a, &with_key, "__jk1")).?;
    try testing.expectEqualStrings("trim", k.call.name);
    try testing.expectEqualStrings("code", k.call.args[0].field.parts[0]);

    const of_b = try ast.mk(a, .{ .field = .{ .parts = &.{ "b", "id" } } });
    const bid: ast.SelectItem = .{ .computed = .{ .name = "bid", .expr = of_b } };
    for ([_]struct { ast.SelectItem, ?[]const []const u8 }{
        .{ .star, &.{ "b", "id" } },
        .{ .{ .star_rename = &.{.{ .from = "id", .to = "y" }} }, &.{ "b", "id" } },
        .{ .{ .star_rename = &.{.{ .from = "id_r", .to = "id", .rel = "b" }} }, &.{"id_r"} },
        .{ .{ .field = .{ .parts = &.{ "b", "id" } } }, &.{ "b", "id" } },
        .{ .{ .field = .{ .parts = &.{ "a", "id" } } }, null },
        .{ .{ .star_replace = &.{.{ .from = "__h", .to = "id_r" }} }, null },
    }) |c| {
        const over = [_]ast.Stage{ .{ .node = .{ .select = &.{c[0]} }, .pos = pos }, .{ .node = .{ .select = &.{bid} }, .pos = pos } };
        const got = try traceKey(a, &over, "bid");
        if (c[1]) |want| try testing.expectEqualDeep(want, got.?.field.parts) else try testing.expect(got == null);
    }

    const limited = [_]ast.Stage{ .{ .node = .{ .limit = .{ .count = 5 } }, .pos = pos }, bst[1] };
    try testing.expect((try traceKey(a, &limited, "code")) == null);
}

test "render: IN lists per dialect, a range past the cap, nothing for what cannot be spelled" {
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sch = types.Schema{ .fields = &.{
        .{ .name = "code", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    const code = try ast.mk(a, .{ .field = .{ .parts = &.{"code"} } });
    const n = try ast.mk(a, .{ .field = .{ .parts = &.{"n"} } });

    const strs = [_]Value{ .{ .string = "A1" }, .{ .string = "it's" } };
    const ints = [_]Value{ .{ .int = 3 }, .{ .int = 9 } };
    const both = try render(a, .postgres, sch, null, &.{ code, n }, &.{ .{ .values = &strs }, .{ .values = &ints } });
    try testing.expectEqualStrings("\"code\" IN ('A1', 'it''s') AND \"n\" IN (3, 9)", both.?);

    const over = try render(a, .mysql, sch, null, &.{ code, n }, &.{
        .{ .values = &strs, .overflow = true, .min = strs[0], .max = strs[1] },
        .{ .values = &ints, .overflow = true, .min = ints[0], .max = ints[1] },
    });
    try testing.expectEqualStrings("`n` >= 3 AND `n` <= 9", over.?);

    try testing.expectEqualStrings("1 = 0", (try render(a, .postgres, sch, null, &.{n}, &.{.{ .values = &.{} }})).?);
    try testing.expect((try render(a, .postgres, sch, null, &.{null}, &.{.{ .values = &ints }})) == null);
    const accented = [_]Value{.{ .string = "ação" }};
    try testing.expect((try render(a, .sqlserver, sch, null, &.{code}, &.{.{ .values = &accented }})) == null);
}

test "render: a computed key goes as its exact translation, a trim on MySQL and SQL Server once the catalog's facts tell the server's form, which it asks for" {
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sch = types.Schema{ .fields = &.{
        .{ .name = "code", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    const code = try ast.mk(a, .{ .field = .{ .parts = &.{"code"} } });
    const n = try ast.mk(a, .{ .field = .{ .parts = &.{"n"} } });
    const trimmed = try ast.mk(a, .{ .call = .{ .name = "trim", .args = &.{code} } });
    const upper = try ast.mk(a, .{ .call = .{ .name = "upper", .args = &.{code} } });
    const wide = try ast.mk(a, .{ .cast = .{ .e = n, .ty = types.Type.init(.int) } });
    const strs = [_]Value{ .{ .string = "A1" }, .{ .string = "C3" } };
    const keys = [_]op.KeyValues{.{ .values = &strs }};

    try testing.expectEqualStrings("BTRIM(\"code\", E' \\t\\r\\n') IN ('A1', 'C3')", (try render(a, .postgres, sch, null, &.{trimmed}, &keys)).?);
    try testing.expect(!try wantsFacts(a, .postgres, sch, &.{trimmed}));
    for ([_]Dialect{ .mysql, .sqlserver }) |d| {
        try testing.expect(try wantsFacts(a, d, sch, &.{trimmed}));
        try testing.expect((try render(a, d, sch, null, &.{trimmed}, &keys)) == null);
    }
    var facts = translate.Facts.init(a);
    try facts.put("code", .{ .text = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .trims = true });
    try testing.expectEqualStrings(
        "REGEXP_REPLACE(`code`, '\\\\A[ \\t\\r\\n]+|(?<![ \\t\\r\\n])[ \\t\\r\\n]++\\\\z', '') IN ('A1', 'C3')",
        (try render(a, .mysql, sch, &facts, &.{trimmed}, &keys)).?,
    );
    try testing.expectEqualStrings(
        "TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM CAST([code] AS NVARCHAR(MAX)) COLLATE Latin1_General_BIN2) IN ('A1', 'C3')",
        (try render(a, .sqlserver, sch, &facts, &.{trimmed}, &keys)).?,
    );

    try testing.expect(!try wantsFacts(a, .mysql, sch, &.{upper}));
    try testing.expectEqualStrings("UPPER(`code`) IN ('A1', 'C3')", (try render(a, .mysql, sch, null, &.{upper}, &keys)).?);
    try testing.expect(try wantsFacts(a, .sqlserver, sch, &.{upper}));
    var legacy = translate.Facts.init(a);
    try legacy.put("code", .{ .text = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .declared = "text(16,0,0)" });
    try testing.expectEqualStrings("UPPER(CAST([code] AS VARCHAR(MAX))) IN ('A1', 'C3')", (try render(a, .sqlserver, sch, &legacy, &.{upper}, &keys)).?);

    const ints = [_]Value{ .{ .int = 3 }, .{ .int = 9 } };
    try testing.expect(!try wantsFacts(a, .sqlserver, sch, &.{wide}));
    try testing.expectEqualStrings("CAST(\"n\" AS BIGINT) >= 3 AND CAST(\"n\" AS BIGINT) <= 9", (try render(a, .postgres, sch, null, &.{wide}, &.{.{ .values = &ints, .overflow = true, .min = ints[0], .max = ints[1] }})).?);
    const as_text = try ast.mk(a, .{ .cast = .{ .e = n, .ty = types.Type.init(.string) } });
    try testing.expect((try render(a, .postgres, sch, null, &.{as_text}, &keys)) == null);
}

test "render on SQL Server: a datetime key as the ticks the engine reads, a 7th place or an unknown type as a range, sent exact where the type holds what the engine reads, a text one as its VARCHAR(MAX)" {
    const testing = std.testing;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const T = types.Type.init(.timestamp);
    const sch = types.Schema{ .fields = &.{
        .{ .name = "dt", .ty = T },
        .{ .name = "d2", .ty = T },
        .{ .name = "sdt", .ty = T },
        .{ .name = "u", .ty = T },
        .{ .name = "txt", .ty = types.Type.init(.string) },
    } };
    var facts = translate.Facts.init(a);
    try facts.put("dt", .{ .text = false, .declared = "datetime(8,23,3)" });
    try facts.put("d2", .{ .text = false, .declared = "datetime2(8,27,7)" });
    try facts.put("sdt", .{ .text = false, .declared = "smalldatetime(4,16,0)" });
    try facts.put("txt", .{ .text = true, .pads = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .declared = "text(16,0,0)" });
    const f = struct {
        fn of(al: std.mem.Allocator, name: []const u8) !*ast.Expr {
            const parts = try al.alloc([]const u8, 1);
            parts[0] = name;
            return ast.mk(al, .{ .field = .{ .parts = parts } });
        }
    }.of;
    const day = civil.daysFromCivil(2024, 1, 1) * civil.us_per_day;
    const stamps = [_]Value{ .{ .timestamp = day + 3333 }, .{ .timestamp = day + 5000 }, .{ .timestamp = day + 6666 } };
    try testing.expectEqualStrings(
        "[dt] IN (CAST(CAST('2024-01-01 00:00:00.003000' AS DATETIME2) AS DATETIME), CAST(CAST('2024-01-01 00:00:00.007000' AS DATETIME2) AS DATETIME))",
        (try render(a, .sqlserver, sch, &facts, &.{try f(a, "dt")}, &.{.{ .values = &stamps }})).?,
    );
    const no_tick = [_]Value{.{ .timestamp = day + 5000 }};
    try testing.expectEqualStrings("1 = 0", (try render(a, .sqlserver, sch, &facts, &.{try f(a, "dt")}, &.{.{ .values = &no_tick }})).?);
    try testing.expectEqualStrings(
        "([d2] >= CAST('2024-01-01 00:00:00.003333' AS DATETIME2)) AND ([d2] < CAST('2024-01-01 00:00:00.006667' AS DATETIME2))",
        (try render(a, .sqlserver, sch, &facts, &.{try f(a, "d2")}, &.{.{ .values = &stamps }})).?,
    );
    try testing.expectEqualStrings(
        "([u] >= CAST('2024-01-01 00:00:00.002333' AS DATETIME2)) AND ([u] < CAST('2024-01-01 00:00:00.007666' AS DATETIME2))",
        (try render(a, .sqlserver, sch, &facts, &.{try f(a, "u")}, &.{.{ .values = &stamps }})).?,
    );
    const minute = [_]Value{.{ .timestamp = day + 60_000_000 }};
    try testing.expectEqualStrings("[sdt] IN (CAST('2024-01-01 00:01:00' AS DATETIME2))", (try render(a, .sqlserver, sch, &facts, &.{try f(a, "sdt")}, &.{.{ .values = &minute }})).?);
    const strs = [_]Value{.{ .string = "a" }};
    try testing.expectEqualStrings("CAST([txt] AS VARCHAR(MAX)) IN ('a')", (try render(a, .sqlserver, sch, &facts, &.{try f(a, "txt")}, &.{.{ .values = &strs }})).?);
}

test "a key selected from the second table of a join its read runs reaches the read by that table's column, through a star too" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int);
    const read = types.Schema{ .fields = &.{ .{ .name = "id", .ty = int }, .{ .name = "id_r", .ty = int, .rel = "b", .base = "id" } } };
    const theirs = ast.Stage{ .node = .{ .select = &.{.{ .field = .{ .parts = &.{ "b", "id" } } }} }, .pos = .{ .line = 0, .col = 0 } };
    const star = ast.Stage{ .node = .{ .select = &.{.star} }, .pos = .{ .line = 0, .col = 0 } };
    for ([_][]const ast.Stage{ &.{theirs}, &.{ star, theirs } }) |stages| {
        const e = (try inRead(a, read, (try traceKey(a, stages, "id")).?)).?;
        try std.testing.expectEqualStrings("id_r", e.field.last());
    }
    const none = ast.Stage{ .node = .{ .select = &.{.{ .field = .{ .parts = &.{ "c", "id" } } }} }, .pos = .{ .line = 0, .col = 0 } };
    try std.testing.expect((try inRead(a, read, (try traceKey(a, &.{none}, "id")).?)) == null);
}
