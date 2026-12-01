//! Predicate, projection, aggregate and top-N pushdown into SQL sources.
//!
//! A split-parallel `read <sqltable> | (filter)* | aggregate … by …` reads one key
//! range per lane (see `runtime/connect/split.zig`). Without pushdown each lane runs
//! `SELECT * FROM (base) WHERE <key range>` and ships every column of every row.
//! `planAgg` and `planMap` narrow each lane's query to the source columns that are
//! actually consumed and translate the leading filters into a WHERE AND-ed onto
//! the key range. `serialWhere` does the same for a serial pipeline (§7 implicit
//! pushdown).
//!
//! Correctness rests on two things: basalt's filter is 3-valued exactly like SQL
//! (only a known-true keeps the row, see `op.applyFilter`), so comparisons and
//! and/or/not/is-null map 1:1; and the engine keeps its filter ops, so an advisory
//! pushed predicate only has to be a superset. `Need` states what a rendering must
//! guarantee: `superset` where the engine re-applies the filter, `exact` where the
//! source's answer is taken as is, `subset` for what sits under a NOT. Anything
//! unprovable is not pushed, which can cost speed but never changes an answer.
//!
//! Text is where dialects diverge. `ColFacts` records what the catalog says of a
//! column: byte-order collation, trailing-space padding (every SQL Server string,
//! PAD SPACE on mysql, `char(n)` on postgres), and wide characters whose byte
//! length is not their character count. Literals must be printable ASCII: a
//! non-ASCII byte sorts above ASCII in every encoding and binary collation, a
//! control character sorts below the pad space, and SQL Server reads a literal
//! without `N` in the column's code page. TRY_CAST never descends (no portable
//! null-on-failure cast), nor does a text-to-number cast of input not provably
//! numeric: sources disagree on `CAST('1000,00' AS DECIMAL)` (NULL on mysql, an
//! error on postgres and here). Builtins in `pushable` must also be engine builtins.
//!
//! `planWholeAggWhy` is the exception to advisory pushdown: the source's GROUP BY
//! result is what the pipeline emits, computed with the source's own semantics.
//! Its WHERE translates exactly (`Need.exact`): a text comparison the column's
//! collation could decide otherwise keeps the aggregate here, as does text MIN/MAX,
//! which the collation orders; a text group key or COUNT DISTINCT over text goes
//! by the column's bytes where its collation folds (`byteKey`); AVG, SUM and
//! numeric MIN/MAX round and fold as the source does; each aggregate is CAST to the engine's planned output type. Null semantics
//! match by construction: NULL keys form one group, COUNT(col)/SUM/AVG/MIN/MAX
//! skip nulls, and an ungrouped aggregate over no rows yields one row. A top-N (`TopN`) is never authoritative: the
//! engine re-sorts and re-limits, so the source need only send a sufficient set,
//! which holds when every earlier filter runs at the source and the keys order
//! alike, nulls placed per key as the engine places them.
//!
//! This file plans what an aggregate or a map pipeline sends to a SQL source and
//! builds the WHERE it sends; `pushdown/translate.zig` renders expressions in each
//! dialect, `pushdown/topn.zig` sends `ORDER BY … LIMIT`, `pushdown/hoist.zig`
//! moves filters through joins and selects toward the sources, and
//! `pushdown/fold.zig` folds what reads no column, as statistics pruning does too.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const sql = @import("../db/sql.zig");
const mssql = @import("pushdown/sqlserver.zig");
pub const Dialect = @import("../db/sql.zig").Dialect;
const base_t = @import("pushdown/testing_util.zig").base_t;
const bin = @import("pushdown/testing_util.zig").bin;
const byList = @import("pushdown/testing_util.zig").byList;
const expectWholeAggRefused = @import("pushdown/testing_util.zig").expectWholeAggRefused;
const fieldItem = @import("pushdown/testing_util.zig").fieldItem;
const fld = @import("pushdown/testing_util.zig").fld;
const geFilter = @import("pushdown/testing_util.zig").geFilter;
const intLit = @import("pushdown/testing_util.zig").intLit;
const planWholeAgg = @import("pushdown/testing_util.zig").planWholeAgg;
const projStage = @import("pushdown/testing_util.zig").projStage;
const schema4 = @import("pushdown/testing_util.zig").schema4;
const selectStage = @import("pushdown/testing_util.zig").selectStage;
const testSchema = @import("pushdown/testing_util.zig").testSchema;
const topNOf = @import("pushdown/testing_util.zig").topNOf;
const wholeSchema = @import("pushdown/testing_util.zig").wholeSchema;

pub const Plan = struct {
    proj_select: ?[]const u8 = null,
    proj_schema: ?types.Schema = null,
    where_extra: ?[]const u8 = null,
};

pub fn inSchema(schema: types.Schema, name: []const u8) bool {
    for (schema.fields) |f| if (std.mem.eql(u8, f.name, name)) return true;
    return false;
}

/// Projection and predicate pushdown for `read … | prefix | aggregate ag`. A
/// `select` in the prefix disables projection (renames blur attribution), as do a
/// PIVOT's keys, every column it does not pivot; filters still go.
pub fn planAgg(arena: std.mem.Allocator, dialect: Dialect, src_schema: types.Schema, prefix: []const ast.Stage, ag: ast.Aggregate, facts: ?*const Facts) !Plan {
    var plan = Plan{};

    const has_select = for (prefix) |st| {
        if (st.node == .select) break true;
    } else false;
    if (!has_select and ag.by_rest == null) {
        var need = std.StringHashMap(void).init(arena);
        defer need.deinit();
        for (prefix) |st| if (st.node == .filter) try collectFields(st.node.filter, &need);
        for (ag.by) |q| try need.put(q.parts[0], {});
        for (ag.aggs) |a| if (a.arg) |arg| try collectFields(arg, &need);
        const p = try buildProjection(arena, dialect, src_schema, &need);
        plan.proj_select = p.sel;
        plan.proj_schema = p.schema;
    }

    plan.where_extra = try leadingWhere(arena, dialect, prefix, .{ .schema = src_schema, .check_fields = true, .facts = facts });
    return plan;
}

/// The filters ahead of any other stage that translate, ANDed. A filter past a `select`
/// may name a column it computed, which the source holds under that name or not at all.
fn leadingWhere(arena: std.mem.Allocator, dialect: Dialect, stages: []const ast.Stage, opts: Opts) !?[]const u8 {
    var parts = std.array_list.Managed([]const u8).init(arena);
    for (stages) |st| {
        if (st.node != .filter) break;
        if (try translatePred(arena, st.node.filter, dialect, opts)) |frag| try parts.append(frag);
    }
    if (parts.items.len == 0) return null;
    return try std.mem.join(arena, " AND ", parts.items);
}

pub const WholeAgg = struct {
    sql: []const u8,
    where_sql: ?[]const u8 = null,
};

/// The aggregate as one grouped source query, or null to keep it engine-side, with
/// `why` naming the gate that refused, in one line for the run log. Pushes
/// COUNT, SUM, AVG, MIN and MAX of bare columns, DISTINCT or not, under a WHERE
/// that translates whole.
pub fn planWholeAggWhy(
    arena: std.mem.Allocator,
    dialect: Dialect,
    base_sql: []const u8,
    src_schema: types.Schema,
    prefix: []const ast.Stage,
    ag: ast.Aggregate,
    plan_schema: types.Schema,
    facts: ?*const Facts,
    why: *[]const u8,
) !?WholeAgg {
    if (ag.by.len == 0 and ag.aggs.len == 0) return refuse(why, "nothing to aggregate");
    if (plan_schema.fields.len != ag.by.len + ag.aggs.len) return refuse(why, "the planned output does not match the aggregate");

    var where = std.array_list.Managed(u8).init(arena);
    for (prefix) |st| {
        if (st.node != .filter) return refuse(why, "a stage other than WHERE sits between the read and the aggregate");
        const frag = (try translatePred(arena, st.node.filter, dialect, .{ .schema = src_schema, .check_fields = true, .facts = facts, .need = .exact })) orelse
            return refuse(why, try msgfmt.allocPrint(arena, "the WHERE predicate does not translate exactly to {s} SQL (a text comparison the column's collation decides differently, or an untranslatable piece)", .{@tagName(dialect)}));
        if (where.items.len > 0) try where.appendSlice(" AND ");
        try where.appendSlice(frag);
    }

    var sel = std.array_list.Managed(u8).init(arena);
    var keys = std.array_list.Managed(u8).init(arena);
    for (ag.by, 0..) |q, i| {
        const idx = keyColumn(src_schema, q.parts) orelse {
            if (q.parts.len != 1) return refuse(why, "a group key is not a bare source column");
            return refuse(why, try msgfmt.allocPrint(arena, "group key `{s}` is not a source column", .{q.parts[0]}));
        };
        const col = src_schema.fields[idx].name;
        const out = plan_schema.fields[i];
        if (!std.mem.eql(u8, out.name, col)) return refuse(why, try msgfmt.allocPrint(arena, "group key `{s}` is renamed by the aggregate", .{col}));
        const kind = src_schema.fields[idx].ty.kind;
        if (out.ty.kind != kind) return refuse(why, try msgfmt.allocPrint(arena, "group key `{s}` changes type through the aggregate", .{col}));
        if (!msGroupsAlike(dialect, src_schema, facts, col)) return refuse(why, try msgfmt.allocPrint(arena, "group key `{s}` is a SQL Server date-time or time whose 7th place, or a type the catalog does not tell, may part values the engine reads as one", .{col}));
        const qc = try sql.quoteName(arena, dialect, col);
        var key = qc;
        var shown = qc;
        if (kind == .string or kind == .bytes) {
            const f = if (facts) |fs| fs.get(col) else null;
            if (f == null or !f.?.eq_bytes) {
                key = (try byteKey(arena, dialect, qc, f, .group)) orelse
                    return refuse(why, try msgfmt.allocPrint(arena, "text group key `{s}` has a collation that may group values the engine keeps apart (case, accents or trailing spaces)", .{col}));
                shown = try msgfmt.allocPrint(arena, "MIN({s})", .{qc});
            }
        }
        if (keys.items.len > 0) try keys.appendSlice(", ");
        try keys.appendSlice(key);
        if (sel.items.len > 0) try sel.appendSlice(", ");
        try sel.appendSlice(try msgfmt.allocPrint(arena, "{s} AS {s}", .{ shown, qc }));
    }

    for (ag.aggs, 0..) |item, i| {
        const out = plan_schema.fields[ag.by.len + i];
        const inner = (try aggExpr(arena, dialect, src_schema, item, out.ty, facts)) orelse
            return refuse(why, try msgfmt.allocPrint(arena, "`{s}` is not pushed down for this argument and result type (see the pushdown rules in docs/language/pushdown.md)", .{out.name}));
        const cast_to = (try dialect.castType(arena, out.ty)) orelse
            return refuse(why, try msgfmt.allocPrint(arena, "{s} has no cast for the result type of `{s}`", .{ @tagName(dialect), out.name }));
        if (sel.items.len > 0) try sel.appendSlice(", ");
        try sel.appendSlice(try msgfmt.allocPrint(arena, "CAST({s} AS {s}) AS {s}", .{
            inner, cast_to, try sql.quoteName(arena, dialect, out.name),
        }));
    }

    var q = std.array_list.Managed(u8).init(arena);
    try q.appendSlice(try msgfmt.allocPrint(arena, "SELECT {s} FROM ({s}) _g", .{ sel.items, base_sql }));
    if (where.items.len > 0) try q.appendSlice(try msgfmt.allocPrint(arena, " WHERE {s}", .{where.items}));
    if (keys.items.len > 0) try q.appendSlice(try msgfmt.allocPrint(arena, " GROUP BY {s}", .{keys.items}));

    const where_sql: ?[]const u8 = if (where.items.len > 0) where.items else null;
    return WholeAgg{ .sql = try q.toOwnedSlice(), .where_sql = where_sql };
}

/// Whether column `col` groups in `dialect` as the engine groups it: on SQL Server a
/// date-time or time column only where its catalog declares a type the engine reads
/// one to one (`pushdown/sqlserver.zig`), not one of 7 places, whose values a
/// microsecond apart are one to the engine; every other column does.
pub fn msGroupsAlike(dialect: Dialect, schema: types.Schema, facts: ?*const Facts, col: []const u8) bool {
    if (dialect != .sqlserver) return true;
    const i = schema.indexOf(col) orelse return true;
    switch (schema.fields[i].ty.kind) {
        .timestamp, .time => {},
        else => return true,
    }
    const f = (facts orelse return false).get(col) orelse return false;
    const t = mssql.msType(f.declared) orelse return false;
    const c = mssql.clockOf(t) orelse return true;
    return c[0] == .exact or c[0] == .ticks;
}

/// The source column a group key or aggregate argument names: a bare name, or one
/// qualified by the join side a pushed-down join's column came from (`c.cidade`).
fn keyColumn(src_schema: types.Schema, parts: []const []const u8) ?usize {
    if (parts.len > 2) return null;
    return src_schema.resolve(parts);
}

/// Whether every key and aggregate of `ag` is one `planWholeAggWhy` renders,
/// asked without a schema: bare keys or keys qualified by a join side, and COUNT,
/// SUM, AVG, MIN or MAX of such a column (COUNT(*) without DISTINCT), or SUM or AVG
/// of arithmetic over them (`numericArith`).
pub fn wholeAggShape(ag: ast.Aggregate) bool {
    if (ag.by_rest != null or (ag.by.len == 0 and ag.aggs.len == 0)) return false;
    for (ag.by) |q| if (q.parts.len > 2 or q.dollar) return false;
    for (ag.aggs) |item| {
        switch (item.func) {
            .count, .sum, .avg, .min, .max => {},
            else => return false,
        }
        const arg = item.arg orelse {
            if (item.func != .count or item.distinct) return false;
            continue;
        };
        if (arg.* != .field and !item.distinct and (item.func == .sum or item.func == .avg) and numericArith(arg)) continue;
        if (arg.* != .field or arg.field.parts.len > 2 or arg.field.dollar) return false;
    }
    return true;
}

/// Whether `e` is arithmetic a source computes as the engine does, row by row: `+`,
/// `-`, `*` and negation over plain columns and integer or decimal literals.
/// Division is left out: an INT divided by an INT truncates here and on PostgreSQL,
/// not on MySQL.
fn numericArith(e: *const ast.Expr) bool {
    return switch (e.*) {
        .field => |q| q.parts.len <= 2 and !q.dollar,
        .int_lit, .dec_lit => true,
        .unary => |u| u.op == .neg and numericArith(u.e),
        .binary => |b| (b.op == .add or b.op == .sub or b.op == .mul) and numericArith(b.l) and numericArith(b.r),
        else => false,
    };
}

/// What a `numericArith` expression computes to: its widest kind (an INT, a DECIMAL
/// of `scale` places, or a FLOAT) and its SQL.
const Arith = struct { kind: types.TypeKind, scale: u16, sql: []const u8 };

/// `e` as SQL for `dialect` over `src_schema`'s numeric columns; null where the
/// source could compute another value. INT columns are cast to the dialect's 64-bit
/// integer first (an `int4 * int4` overflows on PostgreSQL and SQL Server where the
/// engine's INT does not). DECIMAL arithmetic is rendered only for PostgreSQL, whose
/// numeric is exact, and MySQL up to its 30 places; SQL Server cuts a product's
/// scale.
fn arithSql(arena: std.mem.Allocator, dialect: Dialect, src_schema: types.Schema, e: *const ast.Expr) !?Arith {
    const out: Arith = switch (e.*) {
        .field => |q| blk: {
            const idx = keyColumn(src_schema, q.parts) orelse return null;
            const ty = src_schema.fields[idx].ty;
            const col = try sql.quoteName(arena, dialect, src_schema.fields[idx].name);
            break :blk switch (ty.kind) {
                .int => .{ .kind = .int, .scale = 0, .sql = try msgfmt.allocPrint(arena, "CAST({s} AS {s})", .{ col, (try dialect.castType(arena, types.Type.init(.int))) orelse return null }) },
                .float => .{ .kind = .float, .scale = 0, .sql = col },
                .decimal => if (ty.precision == 0) return null else .{ .kind = .decimal, .scale = ty.scale, .sql = col },
                else => return null,
            };
        },
        .int_lit => |v| .{ .kind = .int, .scale = 0, .sql = try msgfmt.allocPrint(arena, "{d}", .{v}) },
        .dec_lit => |d| .{ .kind = .decimal, .scale = d.scale, .sql = try @import("../exec/decimal_ops.zig").formatDecimal(arena, d.unscaled, d.scale) },
        .unary => |u| blk: {
            const x = (try arithSql(arena, dialect, src_schema, u.e)) orelse return null;
            break :blk .{ .kind = x.kind, .scale = x.scale, .sql = try msgfmt.allocPrint(arena, "(-{s})", .{x.sql}) };
        },
        .binary => |b| blk: {
            const l = (try arithSql(arena, dialect, src_schema, b.l)) orelse return null;
            const r = (try arithSql(arena, dialect, src_schema, b.r)) orelse return null;
            const kind: types.TypeKind = if (l.kind == .float or r.kind == .float) .float else if (l.kind == .decimal or r.kind == .decimal) .decimal else .int;
            const scale = if (b.op == .mul) l.scale + r.scale else @max(l.scale, r.scale);
            const op = switch (b.op) {
                .add => "+",
                .sub => "-",
                .mul => "*",
                else => return null,
            };
            break :blk .{ .kind = kind, .scale = scale, .sql = try msgfmt.allocPrint(arena, "({s} {s} {s})", .{ l.sql, op, r.sql }) };
        },
        else => return null,
    };
    if (out.kind == .decimal) switch (dialect) {
        .postgres => {},
        .mysql => if (out.scale > 30) return null,
        else => return null,
    };
    return out;
}

fn refuse(why: *[]const u8, reason: []const u8) ?WholeAgg {
    why.* = reason;
    return null;
}

/// One aggregate's SQL before the outer CAST. SQL Server takes COUNT_BIG and a
/// bigint SUM addend, as its 32-bit COUNT and int SUM raise on overflow; AVG
/// averages a float, as SQL Server's AVG of an int truncates.
fn aggExpr(arena: std.mem.Allocator, dialect: Dialect, src_schema: types.Schema, item: ast.AggItem, out_ty: types.Type, facts: ?*const Facts) !?[]const u8 {
    const count_fn = dialect.countFn();

    if (item.func == .count and item.arg == null) {
        if (item.distinct) return null;
        return try msgfmt.allocPrint(arena, "{s}(*)", .{count_fn});
    }

    const arg = item.arg orelse return null;
    if (arg.* != .field) {
        if (item.distinct or !numericArith(arg)) return null;
        const x = (try arithSql(arena, dialect, src_schema, arg)) orelse return null;
        return switch (item.func) {
            .sum => if (x.kind == .int) try dialect.intSum(arena, x.sql) else try msgfmt.allocPrint(arena, "SUM({s})", .{x.sql}),
            .avg => try msgfmt.allocPrint(arena, "AVG(CAST({s} AS {s}))", .{ x.sql, (try dialect.castType(arena, types.Type.init(.float))) orelse return null }),
            else => null,
        };
    }
    const idx = keyColumn(src_schema, arg.field.parts) orelse return null;
    const name = src_schema.fields[idx].name;
    const src_kind = src_schema.fields[idx].ty.kind;
    const col = try sql.quoteName(arena, dialect, name);

    switch (item.func) {
        .count => {
            if (item.distinct and (src_kind == .string or src_kind == .bytes)) {
                const f = if (facts) |fs| fs.get(name) else null;
                const v = if (f != null and f.?.eq_bytes) col else (try byteKey(arena, dialect, col, f, .one)) orelse return null;
                return try msgfmt.allocPrint(arena, "{s}(DISTINCT {s})", .{ count_fn, v });
            }
            if (item.distinct and !msGroupsAlike(dialect, src_schema, facts, name)) return null;
            if (item.distinct) return try msgfmt.allocPrint(arena, "{s}(DISTINCT {s})", .{ count_fn, col });
            return try msgfmt.allocPrint(arena, "{s}({s})", .{ count_fn, col });
        },
        .sum => {
            const plain = switch (src_kind) {
                .int => try dialect.intSum(arena, col),
                .float, .decimal => try msgfmt.allocPrint(arena, "SUM({s})", .{col}),
                else => return null,
            };
            if (!item.distinct) return plain;
            return try msgfmt.allocPrint(arena, "SUM(DISTINCT {s}", .{plain["SUM(".len..]});
        },
        .avg => {
            switch (src_kind) {
                .int, .float, .decimal => {},
                else => return null,
            }
            const flt = (try dialect.castType(arena, types.Type.init(.float))) orelse return null;
            return try msgfmt.allocPrint(arena, "AVG({s}CAST({s} AS {s}))", .{ if (item.distinct) "DISTINCT " else "", col, flt });
        },
        .min, .max => {
            if (out_ty.kind != src_kind) return null;
            switch (src_kind) {
                .int, .float, .date, .timestamp, .time => {},
                .decimal => if (out_ty.precision == 0 or out_ty.scale > out_ty.precision) return null,
                else => return null,
            }
            return try msgfmt.allocPrint(arena, "{s}({s})", .{ if (item.func == .min) "MIN" else "MAX", col });
        },
        .median, .count_if, .bool_and, .bool_or, .bit_and, .bit_or, .bit_xor, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .any_value, .arg_max, .arg_min, .array_agg, .string_agg, .percentile_cont, .percentile_disc, .skewness, .kurtosis, .product, .mode, .entropy => return null,
    }
}

/// Text or bytes column `qc` as SQL whose equality is byte equality, for a column
/// whose own equality its collation decides (case, accents, trailing spaces): as
/// group keys, or as `one` value for `COUNT(DISTINCT ...)`. SQL Server pads binary
/// values with zeros to compare them, so the length goes with the bytes. Null
/// without the catalog's declared type, or for one whose values the dialect cannot
/// group whole (MySQL TEXT and BLOB compare a prefix, SQL Server's legacy types
/// take no MIN).
fn byteKey(arena: std.mem.Allocator, dialect: Dialect, qc: []const u8, f: ?ColFacts, form: enum { group, one }) !?[]const u8 {
    const fs = f orelse return null;
    const held: []const []const u8 = switch (dialect) {
        .mysql => &.{ "char(", "varchar(", "binary(", "varbinary(", "enum(", "set(" },
        .sqlserver => &.{ "char(", "varchar(", "nchar(", "nvarchar(", "binary(", "varbinary(" },
        else => return null,
    };
    for (held) |p| {
        if (!std.ascii.startsWithIgnoreCase(fs.declared, p)) continue;
        return switch (dialect) {
            .mysql => try msgfmt.allocPrint(arena, "CAST({s} AS BINARY)", .{qc}),
            else => switch (form) {
                .group => try msgfmt.allocPrint(arena, "CONVERT(VARBINARY(MAX), {s}), DATALENGTH({s})", .{ qc, qc }),
                .one => try msgfmt.allocPrint(arena, "CAST(DATALENGTH({s}) AS BINARY(8)) + CONVERT(VARBINARY(MAX), {s})", .{ qc, qc }),
            },
        };
    }
    return null;
}

pub const MapPlan = struct {
    proj_select: ?[]const u8 = null,
    proj_schema: ?types.Schema = null,
    where_extra: ?[]const u8 = null,
    stages: ?[]const ast.Stage = null,
};

/// Pushdown for a map-only split read. Only filters before the first non-filter
/// stage become a WHERE; projection is a backward liveness pass from `out_cols`.
pub fn planMap(arena: std.mem.Allocator, dialect: Dialect, src_schema: types.Schema, middle: []const ast.Stage, out_cols: []const []const u8, facts: ?*const Facts) !MapPlan {
    var plan = MapPlan{};

    plan.where_extra = try leadingWhere(arena, dialect, middle, .{ .schema = src_schema, .check_fields = true, .facts = facts });

    var live = std.StringHashMap(void).init(arena);
    for (out_cols) |c| try live.put(c, {});
    var pruned_rev = std.array_list.Managed(ast.Stage).init(arena);
    var proj_ok = true;
    var i = middle.len;
    while (i > 0 and proj_ok) {
        i -= 1;
        const st = middle[i];
        switch (st.node) {
            .filter => |pred| {
                try collectFields(pred, &live);
                try pruned_rev.append(st);
            },
            .select => |items| {
                var kept = std.array_list.Managed(ast.SelectItem).init(arena);
                var nl = std.StringHashMap(void).init(arena);
                for (items) |item| switch (item) {
                    .field => |q| if (live.contains(q.last())) {
                        try kept.append(item);
                        try nl.put(q.parts[0], {});
                    },
                    .computed => |c| if (live.contains(c.name)) {
                        try kept.append(item);
                        try collectFields(c.expr, &nl);
                    },
                    else => proj_ok = false,
                };
                try pruned_rev.append(.{ .node = .{ .select = try kept.toOwnedSlice() }, .hints = st.hints, .pos = st.pos });
                live = nl;
            },
            else => proj_ok = false,
        }
    }
    if (proj_ok) {
        const p = try buildProjection(arena, dialect, src_schema, &live);
        if (p.schema != null) {
            plan.proj_select = p.sel;
            plan.proj_schema = p.schema;
            const pruned = try arena.alloc(ast.Stage, pruned_rev.items.len);
            for (pruned_rev.items, 0..) |st, k| pruned[pruned_rev.items.len - 1 - k] = st;
            plan.stages = pruned;
        }
    }

    return plan;
}

const Projection = struct { sel: ?[]const u8 = null, schema: ?types.Schema = null };

/// A `SELECT` list and schema for the columns in `need`, in source order; null
/// when it would drop nothing (all or no columns).
fn buildProjection(arena: std.mem.Allocator, dialect: Dialect, src_schema: types.Schema, need: *std.StringHashMap(void)) !Projection {
    var sel = std.array_list.Managed(u8).init(arena);
    var fields = std.array_list.Managed(types.Schema.Field).init(arena);
    for (src_schema.fields) |f| {
        if (!need.contains(f.name)) continue;
        if (sel.items.len > 0) try sel.appendSlice(", ");
        try sel.appendSlice(try sql.quoteName(arena, dialect, f.name));
        try fields.append(f);
    }
    if (fields.items.len > 0 and fields.items.len < src_schema.fields.len)
        return .{ .sel = try sel.toOwnedSlice(), .schema = .{ .fields = try fields.toOwnedSlice() } };
    return .{};
}

pub const Need = @import("pushdown/translate.zig").Need;
pub const ColFacts = @import("pushdown/translate.zig").ColFacts;
pub const Facts = @import("pushdown/translate.zig").Facts;
pub const Fold = @import("pushdown/translate.zig").Fold;
pub const Opts = @import("pushdown/translate.zig").Opts;
pub const translatePred = @import("pushdown/translate.zig").translatePred;
pub const wantsFacts = @import("pushdown/translate.zig").wantsFacts;
pub const translateExpr = @import("pushdown/translate.zig").translateExpr;
pub const TopN = @import("pushdown/topn.zig").TopN;
pub const classifyTopN = @import("pushdown/topn.zig").classifyTopN;
pub const ExplainedTopN = @import("pushdown/topn.zig").ExplainedTopN;
pub const explainTopN = @import("pushdown/topn.zig").explainTopN;
pub const planTopN = @import("pushdown/topn.zig").planTopN;
pub const renderTopN = @import("pushdown/topn.zig").renderTopN;
pub const join = @import("pushdown/join.zig");
pub const hoistThroughJoins = @import("pushdown/hoist.zig").hoistThroughJoins;
pub const hoistFilters = @import("pushdown/hoist.zig").hoistFilters;
pub const pushIntoJoinSides = @import("pushdown/hoist.zig").pushIntoJoinSides;
pub const hoistThroughSelects = @import("pushdown/hoist.zig").hoistThroughSelects;
pub const mayRaise = @import("pushdown/hoist.zig").mayRaise;
pub const sourcesKnown = @import("pushdown/hoist.zig").sourcesKnown;

pub fn serialWhere(arena: std.mem.Allocator, dialect: Dialect, stages: []const ast.Stage) !?[]const u8 {
    return serialWhereWith(arena, dialect, stages, null, null);
}

pub fn serialWhereWith(arena: std.mem.Allocator, dialect: Dialect, stages: []const ast.Stage, facts: ?*const Facts, wants: ?*bool) !?[]const u8 {
    if (stages.len < 2 or stages[0].node != .read) return null;
    return leadingWhere(arena, dialect, stages[1..], .{ .facts = facts, .wants_facts = wants });
}

/// `serialWhereWith` with the read's columns typed by `schema`, which tells a text
/// argument from another where no catalog facts do (a query read).
pub fn serialWhereTyped(arena: std.mem.Allocator, dialect: Dialect, stages: []const ast.Stage, schema: types.Schema) !?[]const u8 {
    if (stages.len < 2 or stages[0].node != .read) return null;
    return leadingWhere(arena, dialect, stages[1..], .{ .schema = schema });
}

/// Every source column an expression references, by `parts[0]`; a lambda's
/// parameter is not one, nor a `$param` or LET (a scalar subquery's included).
pub fn collectFields(e: *const ast.Expr, set: *std.StringHashMap(void)) !void {
    var refs = std.array_list.Managed(ast.QualName).init(set.allocator);
    defer refs.deinit();
    try ast.fieldsOf(e, &refs);
    for (refs.items) |q| if (!q.dollar) try set.put(q.parts[0], {});
}

pub fn qual(arena: std.mem.Allocator, parts: []const []const u8) !ast.QualName {
    const p = try arena.alloc([]const u8, parts.len);
    for (parts, p) |src, *dst| dst.* = src;
    return .{ .parts = p };
}

const testing = std.testing;

test "planAgg: projects only referenced columns and pushes the filter" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const I = types.Type.init(.int);
    const S = types.Type.init(.string);
    const schema = types.Schema{ .fields = &.{
        .{ .name = "a", .ty = I }, .{ .name = "b", .ty = S }, .{ .name = "c", .ty = I }, .{ .name = "d", .ty = I },
    } };
    const lit5 = try ast.mk(a, .{ .int_lit = 5 });
    const filt = ast.Stage{ .node = .{ .filter = try bin(a, .ge, try fld(a, "a"), lit5) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const by = try a.alloc(ast.QualName, 1);
    by[0] = .{ .parts = &.{"b"} };
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "total", .func = .sum, .arg = try fld(a, "c") };
    const ag = ast.Aggregate{ .aggs = aggs, .by = by };

    const plan = try planAgg(a, .sqlserver, schema, &.{filt}, ag, null);
    try testing.expectEqualStrings("[a], [b], [c]", plan.proj_select.?);
    try testing.expectEqual(@as(usize, 3), plan.proj_schema.?.fields.len);
    try testing.expectEqualStrings("([a] >= 5)", plan.where_extra.?);
}

test "planMap: a downstream select narrows a wide reconcile (dead items pruned)" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const recon = try a.alloc(ast.SelectItem, 4);
    recon[0] = try fieldItem(a, "a");
    recon[1] = try fieldItem(a, "b");
    recon[2] = try fieldItem(a, "c");
    recon[3] = try fieldItem(a, "d");
    const down = try a.alloc(ast.SelectItem, 2);
    down[0] = try fieldItem(a, "c");
    down[1] = try fieldItem(a, "a");
    const middle = [_]ast.Stage{ selectStage(a, recon), selectStage(a, down) };
    const out_cols = [_][]const u8{ "c", "a" };

    const plan = try planMap(a, .postgres, schema4(), &middle, &out_cols, null);
    try testing.expectEqualStrings("\"a\", \"c\"", plan.proj_select.?);
    try testing.expectEqual(@as(usize, 2), plan.proj_schema.?.fields.len);
    try testing.expectEqual(@as(usize, 2), plan.stages.?[0].node.select.len);
}

test "planMap: a downstream filter through the reconcile keeps its column live" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const recon = try a.alloc(ast.SelectItem, 4);
    recon[0] = try fieldItem(a, "a");
    recon[1] = try fieldItem(a, "b");
    recon[2] = try fieldItem(a, "c");
    recon[3] = try fieldItem(a, "d");
    const litc = try ast.mk(a, .{ .int_lit = 1 });
    const fc = ast.Stage{ .node = .{ .filter = try bin(a, .gt, try fld(a, "c"), litc) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const down = try a.alloc(ast.SelectItem, 1);
    down[0] = try fieldItem(a, "b");
    const middle = [_]ast.Stage{ selectStage(a, recon), fc, selectStage(a, down) };
    const out_cols = [_][]const u8{"b"};

    const plan = try planMap(a, .mysql, schema4(), &middle, &out_cols, null);
    try testing.expect(plan.where_extra == null);
    try testing.expectEqualStrings("`b`, `c`", plan.proj_select.?);
}

test "planMap: a leading filter is pushed as a predicate" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit0 = try ast.mk(a, .{ .int_lit = 0 });
    const filt = ast.Stage{ .node = .{ .filter = try bin(a, .gt, try fld(a, "a"), lit0) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const down = try a.alloc(ast.SelectItem, 1);
    down[0] = try fieldItem(a, "a");
    const middle = [_]ast.Stage{ filt, selectStage(a, down) };
    const out_cols = [_][]const u8{"a"};

    const plan = try planMap(a, .mysql, schema4(), &middle, &out_cols, null);
    try testing.expectEqualStrings("(`a` > 0)", plan.where_extra.?);
    try testing.expectEqualStrings("`a`", plan.proj_select.?);
}

test "planMap: a star select disables projection" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const items = try a.alloc(ast.SelectItem, 1);
    items[0] = .star;
    const middle = [_]ast.Stage{selectStage(a, items)};
    const out_cols = [_][]const u8{ "a", "b" };
    const plan = try planMap(a, .postgres, testSchema(), &middle, &out_cols, null);
    try testing.expect(plan.proj_select == null);
}

test "planAgg: no projection when the aggregate consumes every source column" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const by = try a.alloc(ast.QualName, 2);
    by[0] = .{ .parts = &.{"a"} };
    by[1] = .{ .parts = &.{"b"} };
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "total", .func = .sum, .arg = try fld(a, "c") };
    const plan = try planAgg(a, .mysql, testSchema(), &.{}, .{ .aggs = aggs, .by = by }, null);
    try testing.expect(plan.proj_select == null);
    try testing.expect(plan.proj_schema == null);
    try testing.expect(plan.where_extra == null);
}

test "planAgg: an untranslatable filter is not pushed but its columns stay projected" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const nowc = try ast.mk(a, .{ .call = .{ .name = "now", .args = &.{} } });
    const filt = ast.Stage{ .node = .{ .filter = try bin(a, .gt, try fld(a, "b"), nowc) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const by = try a.alloc(ast.QualName, 1);
    by[0] = .{ .parts = &.{"a"} };
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "total", .func = .sum, .arg = try fld(a, "c") };
    const plan = try planAgg(a, .mysql, schema4(), &.{filt}, .{ .aggs = aggs, .by = by }, null);
    try testing.expect(plan.where_extra == null);
    try testing.expectEqualStrings("`a`, `b`, `c`", plan.proj_select.?);
}

test "planMap: no projection when every source column reaches the sink" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const items = try a.alloc(ast.SelectItem, 3);
    items[0] = try fieldItem(a, "a");
    items[1] = try fieldItem(a, "b");
    items[2] = try fieldItem(a, "c");
    const middle = [_]ast.Stage{selectStage(a, items)};
    const out_cols = [_][]const u8{ "a", "b", "c" };
    const plan = try planMap(a, .postgres, testSchema(), &middle, &out_cols, null);
    try testing.expect(plan.proj_select == null);
    try testing.expect(plan.stages == null);
    try testing.expect(plan.where_extra == null);
}

test "planAgg: a select in the prefix disables projection (filter still pushed)" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit5 = try ast.mk(a, .{ .int_lit = 5 });
    const filt = ast.Stage{ .node = .{ .filter = try bin(a, .ge, try fld(a, "a"), lit5) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const items = try a.alloc(ast.SelectItem, 1);
    items[0] = .star;
    const sel = ast.Stage{ .node = .{ .select = items }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const by = try a.alloc(ast.QualName, 1);
    by[0] = .{ .parts = &.{"b"} };
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    const ag = ast.Aggregate{ .aggs = aggs, .by = by };

    const plan = try planAgg(a, .postgres, testSchema(), &.{ filt, sel }, ag, null);
    try testing.expect(plan.proj_select == null);
    try testing.expectEqualStrings("(\"a\" >= 5)", plan.where_extra.?);
}

test "planAgg: a filter after a select stays engine-side, as it may name a computed column" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const items = try a.alloc(ast.SelectItem, 1);
    items[0] = .{ .computed = .{ .name = "c", .expr = try bin(a, .add, try fld(a, "a"), try intLit(a, 1)) } };
    const by = try a.alloc(ast.QualName, 1);
    by[0] = .{ .parts = &.{"c"} };
    const ag = ast.Aggregate{ .aggs = &.{}, .by = by };

    const plan = try planAgg(a, .postgres, testSchema(), &.{ projStage(items), try geFilter(a, "c", 5) }, ag, null);
    try testing.expect(plan.where_extra == null);
}

test "serialWhere: contiguous filter prefix, partial translation, stops at non-filter" {
    var arn = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arn.deinit();
    const a = arn.allocator();
    const sqlp = @import("../lang/sql_parser.zig");

    var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const f1 = try sqlp.parseExprStr(a, "v > 0", &diag);
    const f2 = try sqlp.parseExprStr(a, "v + 1 > 2", &diag);
    const f3 = try sqlp.parseExprStr(a, "status = 'ok'", &diag);
    const rd = ast.Stage{ .node = .{ .read = .{ .connector = "erp", .form = .{ .table = .{ .parts = &.{"T"} } } } }, .hints = &.{}, .pos = .{ .line = 1, .col = 1 } };
    const mk = struct {
        fn f(e: *ast.Expr) ast.Stage {
            return .{ .node = .{ .filter = e }, .hints = &.{}, .pos = .{ .line = 1, .col = 1 } };
        }
    }.f;

    const stages = [_]ast.Stage{ rd, mk(f1), mk(f2), mk(f3) };
    const w = (try serialWhere(a, .sqlserver, &stages)).?;
    try std.testing.expectEqualStrings("([v] > 0) AND ([status] = 'ok')", w);

    const sel = ast.Stage{ .node = .{ .select = &.{.star} }, .hints = &.{}, .pos = .{ .line = 1, .col = 1 } };
    const stages2 = [_]ast.Stage{ rd, sel, mk(f1) };
    try std.testing.expect((try serialWhere(a, .sqlserver, &stages2)) == null);
}

test "planWholeAgg: grouped multi-aggregate renders with a CAST per dialect" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const filt = try geFilter(a, "a", 5);
    const aggs = try a.alloc(ast.AggItem, 2);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    aggs[1] = .{ .name = "total", .func = .sum, .arg = try fld(a, "c") };
    const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"b"}) };
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
        .{ .name = "total", .ty = types.Type.init(.int).withNull(true) },
    } };
    var facts = Facts.init(a);
    try facts.put("b", .{ .text = true, .eq_bytes = true });
    var why: []const u8 = "";

    const pg = (try planWholeAggWhy(a, .postgres, base_t, wholeSchema(), &.{filt}, ag, plan_schema, &facts, &why)).?;
    try testing.expectEqualStrings(
        "SELECT \"b\" AS \"b\", CAST(COUNT(*) AS BIGINT) AS \"n\", CAST(SUM(\"c\") AS BIGINT) AS \"total\"" ++
            " FROM (SELECT * FROM t) _g WHERE (\"a\" >= 5) GROUP BY \"b\"",
        pg.sql,
    );
    try testing.expectEqualStrings("(\"a\" >= 5)", pg.where_sql.?);

    const my = (try planWholeAggWhy(a, .mysql, base_t, wholeSchema(), &.{filt}, ag, plan_schema, &facts, &why)).?;
    try testing.expectEqualStrings(
        "SELECT `b` AS `b`, CAST(COUNT(*) AS SIGNED) AS `n`, CAST(SUM(`c`) AS SIGNED) AS `total`" ++
            " FROM (SELECT * FROM t) _g WHERE (`a` >= 5) GROUP BY `b`",
        my.sql,
    );

    const ms = (try planWholeAggWhy(a, .sqlserver, base_t, wholeSchema(), &.{filt}, ag, plan_schema, &facts, &why)).?;
    try testing.expectEqualStrings(
        "SELECT [b] AS [b], CAST(COUNT_BIG(*) AS BIGINT) AS [n], CAST(SUM(CAST([c] AS BIGINT)) AS BIGINT) AS [total]" ++
            " FROM (SELECT * FROM t) _g WHERE ([a] >= 5) GROUP BY [b]",
        ms.sql,
    );
}

test "planWholeAgg: SUM and AVG of +, - and * over numeric columns descend, INT columns cast to 64 bits; DECIMAL arithmetic only where the source computes it exactly, division never" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const aggs = try a.alloc(ast.AggItem, 2);
    aggs[0] = .{ .name = "r", .func = .sum, .arg = try parser.parseExprStr(a, "c * m", &pd) };
    aggs[1] = .{ .name = "x", .func = .avg, .arg = try parser.parseExprStr(a, "-c + 1", &pd) };
    const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"b"}) };
    try testing.expect(wholeAggShape(ag));
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "r", .ty = types.Type.decimal(38, 2).withNull(true) },
        .{ .name = "x", .ty = types.Type.init(.float).withNull(true) },
    } };
    var facts = Facts.init(a);
    try facts.put("b", .{ .text = true, .eq_bytes = true });
    var why: []const u8 = "";
    const pg = (try planWholeAggWhy(a, .postgres, base_t, wholeSchema(), &.{}, ag, plan_schema, &facts, &why)).?;
    try testing.expect(std.mem.indexOf(u8, pg.sql, "SUM((CAST(\"c\" AS BIGINT) * \"m\"))") != null);
    try testing.expect(std.mem.indexOf(u8, pg.sql, "AVG(CAST(((-CAST(\"c\" AS BIGINT)) + 1) AS") != null);
    const my = (try planWholeAggWhy(a, .mysql, base_t, wholeSchema(), &.{}, ag, plan_schema, &facts, &why)).?;
    try testing.expect(std.mem.indexOf(u8, my.sql, "SUM((CAST(`c` AS SIGNED) * `m`))") != null);
    try testing.expect((try planWholeAggWhy(a, .sqlserver, base_t, wholeSchema(), &.{}, ag, plan_schema, &facts, &why)) == null);
    const div = try a.dupe(ast.AggItem, &.{.{ .name = "q", .func = .sum, .arg = try parser.parseExprStr(a, "c / 2", &pd) }});
    try testing.expect(!wholeAggShape(.{ .aggs = div, .by = try byList(a, &.{"b"}) }));
    const dist = try a.dupe(ast.AggItem, &.{.{ .name = "q", .func = .sum, .arg = try parser.parseExprStr(a, "c * 2", &pd), .distinct = true }});
    try testing.expect(!wholeAggShape(.{ .aggs = dist, .by = try byList(a, &.{"b"}) }));
}

test "planWholeAgg: a text group key stays in the engine unless the catalog says its equality is byte equality" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"b"}) };
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    var ci = Facts.init(a);
    try ci.put("b", .{ .text = true, .byte_order = false, .pads = true, .eq_bytes = false });
    for ([_]?*const Facts{ null, &ci }) |f| for ([_]Dialect{ .postgres, .mysql, .sqlserver }) |d| {
        var why: []const u8 = "";
        try testing.expect((try planWholeAggWhy(a, d, base_t, wholeSchema(), &.{}, ag, plan_schema, f, &why)) == null);
        try testing.expect(std.mem.startsWith(u8, why, "text group key `b` has a collation"));
    };
}

test "planWholeAgg: a SQL Server date-time group key or COUNT DISTINCT stays in the engine unless its declared type is read one to one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const T = types.Type.init(.timestamp);
    const I = types.Type.init(.int);
    const src = types.Schema{ .fields = &.{ .{ .name = "ts", .ty = T }, .{ .name = "k", .ty = I } } };
    const keyed = try a.alloc(ast.AggItem, 1);
    keyed[0] = .{ .name = "n", .func = .count, .arg = null };
    const by_ts = ast.Aggregate{ .aggs = keyed, .by = try byList(a, &.{"ts"}) };
    const by_ts_out = types.Schema{ .fields = &.{ .{ .name = "ts", .ty = T }, .{ .name = "n", .ty = I } } };
    const distinct = try a.alloc(ast.AggItem, 1);
    distinct[0] = .{ .name = "n", .func = .count, .arg = try fld(a, "ts"), .distinct = true };
    const by_k = ast.Aggregate{ .aggs = distinct, .by = try byList(a, &.{"k"}) };
    const by_k_out = types.Schema{ .fields = &.{ .{ .name = "k", .ty = I }, .{ .name = "n", .ty = I } } };
    var cut = Facts.init(a);
    try cut.put("ts", .{ .text = false, .declared = "datetime2(8,27,7)" });
    var ticks = Facts.init(a);
    try ticks.put("ts", .{ .text = false, .declared = "datetime(8,23,3)" });
    var why: []const u8 = "";
    try testing.expect((try planWholeAggWhy(a, .sqlserver, base_t, src, &.{}, by_ts, by_ts_out, &cut, &why)) == null);
    try testing.expect(std.mem.indexOf(u8, why, "7th place") != null);
    try testing.expect((try planWholeAggWhy(a, .sqlserver, base_t, src, &.{}, by_ts, by_ts_out, null, &why)) == null);
    try testing.expect((try planWholeAggWhy(a, .sqlserver, base_t, src, &.{}, by_ts, by_ts_out, &ticks, &why)) != null);
    try testing.expect((try planWholeAggWhy(a, .postgres, base_t, src, &.{}, by_ts, by_ts_out, null, &why)) != null);
    try testing.expect((try planWholeAggWhy(a, .sqlserver, base_t, src, &.{}, by_k, by_k_out, &cut, &why)) == null);
    try testing.expect((try planWholeAggWhy(a, .sqlserver, base_t, src, &.{}, by_k, by_k_out, &ticks, &why)) != null);
}

test "planWholeAgg: a text key or COUNT DISTINCT under a folding collation groups by the bytes where the declared type allows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const keyed = try a.alloc(ast.AggItem, 1);
    keyed[0] = .{ .name = "n", .func = .count, .arg = null };
    const by_b = ast.Aggregate{ .aggs = keyed, .by = try byList(a, &.{"b"}) };
    const by_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    const counted = try a.alloc(ast.AggItem, 1);
    counted[0] = .{ .name = "u", .func = .count, .arg = try fld(a, "b"), .distinct = true };
    const distinct_b = ast.Aggregate{ .aggs = counted, .by = &.{} };
    const distinct_schema = types.Schema{ .fields = &.{.{ .name = "u", .ty = types.Type.init(.int) }} };

    const cases = [_]struct { d: Dialect, declared: []const u8, group: ?[]const u8, distinct: ?[]const u8 }{
        .{ .d = .mysql, .declared = "varchar(20)", .group = "SELECT MIN(`b`) AS `b`, CAST(COUNT(*) AS SIGNED) AS `n` FROM (SELECT * FROM t) _g GROUP BY CAST(`b` AS BINARY)", .distinct = "COUNT(DISTINCT CAST(`b` AS BINARY))" },
        .{ .d = .mysql, .declared = "CHAR(3)", .group = "GROUP BY CAST(`b` AS BINARY)", .distinct = "COUNT(DISTINCT CAST(`b` AS BINARY))" },
        .{ .d = .mysql, .declared = "enum('a','b')", .group = "GROUP BY CAST(`b` AS BINARY)", .distinct = "COUNT(DISTINCT CAST(`b` AS BINARY))" },
        .{ .d = .mysql, .declared = "text", .group = null, .distinct = null },
        .{ .d = .mysql, .declared = "", .group = null, .distinct = null },
        .{ .d = .sqlserver, .declared = "varchar(20,0,0)", .group = "SELECT MIN([b]) AS [b], CAST(COUNT_BIG(*) AS BIGINT) AS [n] FROM (SELECT * FROM t) _g GROUP BY CONVERT(VARBINARY(MAX), [b]), DATALENGTH([b])", .distinct = "COUNT_BIG(DISTINCT CAST(DATALENGTH([b]) AS BINARY(8)) + CONVERT(VARBINARY(MAX), [b]))" },
        .{ .d = .sqlserver, .declared = "nvarchar(-1,0,0)", .group = "GROUP BY CONVERT(VARBINARY(MAX), [b]), DATALENGTH([b])", .distinct = "COUNT_BIG(DISTINCT CAST(DATALENGTH([b]) AS BINARY(8))" },
        .{ .d = .sqlserver, .declared = "ntext(16,0,0)", .group = null, .distinct = null },
        .{ .d = .sqlserver, .declared = "text(16,0,0)", .group = null, .distinct = null },
        .{ .d = .sqlserver, .declared = "sysname(256,0,0)", .group = null, .distinct = null },
        .{ .d = .postgres, .declared = "character varying(20)", .group = null, .distinct = null },
    };
    for (cases) |tc| {
        var f = Facts.init(a);
        try f.put("b", .{ .text = true, .byte_order = false, .pads = true, .eq_bytes = false, .declared = tc.declared });
        var why: []const u8 = "";
        const g = try planWholeAggWhy(a, tc.d, base_t, wholeSchema(), &.{}, by_b, by_schema, &f, &why);
        const u = try planWholeAggWhy(a, tc.d, base_t, wholeSchema(), &.{}, distinct_b, distinct_schema, &f, &why);
        for ([_]?WholeAgg{ g, u }, [_]?[]const u8{ tc.group, tc.distinct }) |got, want| {
            const ok = if (want) |w| got != null and std.mem.indexOf(u8, got.?.sql, w) != null else got == null;
            testing.expect(ok) catch |e| {
                std.debug.print("{s} {s}: want {?s}, got {?s}\n", .{ @tagName(tc.d), tc.declared, want, if (got) |x| x.sql else null });
                return e;
            };
        }
    }

    var exact = Facts.init(a);
    try exact.put("b", .{ .text = true, .eq_bytes = true, .declared = "text" });
    var why: []const u8 = "";
    const plain = (try planWholeAggWhy(a, .postgres, base_t, wholeSchema(), &.{}, distinct_b, distinct_schema, &exact, &why)).?;
    try testing.expectEqualStrings("SELECT CAST(COUNT(DISTINCT \"b\") AS BIGINT) AS \"u\" FROM (SELECT * FROM t) _g", plain.sql);
}

test "planWholeAgg: ungrouped COUNT DISTINCT has no GROUP BY and no WHERE" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "u", .func = .count, .arg = try fld(a, "c"), .distinct = true };
    const ag = ast.Aggregate{ .aggs = aggs, .by = &.{} };
    const plan_schema = types.Schema{ .fields = &.{.{ .name = "u", .ty = types.Type.init(.int) }} };

    const pg = (try planWholeAgg(a, .postgres, base_t, wholeSchema(), &.{}, ag, plan_schema)).?;
    try testing.expectEqualStrings(
        "SELECT CAST(COUNT(DISTINCT \"c\") AS BIGINT) AS \"u\" FROM (SELECT * FROM t) _g",
        pg.sql,
    );
    try testing.expect(pg.where_sql == null);

    const ms = (try planWholeAgg(a, .sqlserver, base_t, wholeSchema(), &.{}, ag, plan_schema)).?;
    try testing.expectEqualStrings(
        "SELECT CAST(COUNT_BIG(DISTINCT [c]) AS BIGINT) AS [u] FROM (SELECT * FROM t) _g",
        ms.sql,
    );

    aggs[0].arg = try fld(a, "b");
    const my = (try planWholeAgg(a, .mysql, base_t, wholeSchema(), &.{}, ag, plan_schema)).?;
    try testing.expectEqualStrings("SELECT CAST(COUNT(DISTINCT `b`) AS SIGNED) AS `u` FROM (SELECT * FROM t) _g", my.sql);
    var why: []const u8 = "";
    try testing.expect((try planWholeAggWhy(a, .mysql, base_t, wholeSchema(), &.{}, ag, plan_schema, null, &why)) == null);
    try testing.expect(std.mem.startsWith(u8, why, "`u` is not pushed down"));
}

test "planWholeAgg: a QUERY-form read is wrapped as the subquery, its own WHERE intact" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const aggs = try a.alloc(ast.AggItem, 2);
    aggs[0] = .{ .name = "lo", .func = .min, .arg = try fld(a, "m") };
    aggs[1] = .{ .name = "hi", .func = .max, .arg = try fld(a, "f") };
    const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{ "a", "b" }) };
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "a", .ty = types.Type.init(.int) },
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "lo", .ty = types.Type.decimal(12, 2).withNull(true) },
        .{ .name = "hi", .ty = types.Type.init(.float).withNull(true) },
    } };

    const q = "SELECT * FROM v WHERE D_E_L_E_T_ <> '*'";
    const got = (try planWholeAgg(a, .mysql, q, wholeSchema(), &.{}, ag, plan_schema)).?;
    try testing.expectEqualStrings(
        "SELECT `a` AS `a`, `b` AS `b`, CAST(MIN(`m`) AS DECIMAL(12,2)) AS `lo`, CAST(MAX(`f`) AS DOUBLE) AS `hi`" ++
            " FROM (SELECT * FROM v WHERE D_E_L_E_T_ <> '*') _g GROUP BY `a`, `b`",
        got.sql,
    );
}

test "planWholeAgg: only COUNT, SUM, AVG, MIN and MAX descend — every other aggregate stays engine-side" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "m", .ty = types.Type.init(.float).withNull(true) },
    } };
    inline for (@typeInfo(ast.AggFunc).@"enum".fields) |f| {
        const func: ast.AggFunc = @enumFromInt(f.value);
        switch (func) {
            .count, .sum, .avg, .min, .max => {},
            else => {
                const aggs = try a.alloc(ast.AggItem, 1);
                aggs[0] = .{ .name = "m", .func = func, .arg = try fld(a, "c") };
                const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"b"}) };
                for ([_]Dialect{ .postgres, .mysql, .sqlserver }) |d|
                    try expectWholeAggRefused(a, d, ag, plan_schema, "`m` is not pushed down");
            },
        }
    }

    const cnt = try a.alloc(ast.AggItem, 1);
    cnt[0] = .{ .name = "m", .func = .count, .arg = try fld(a, "c") };
    const cnt_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "m", .ty = types.Type.init(.int) },
    } };
    for ([_]Dialect{ .postgres, .mysql, .sqlserver }) |d|
        try testing.expect((try planWholeAgg(a, d, base_t, wholeSchema(), &.{}, .{ .aggs = cnt, .by = try byList(a, &.{"b"}) }, cnt_schema)) != null);
}

test "planWholeAgg: a qualified group key falls back" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };

    const by = try a.alloc(ast.QualName, 1);
    by[0] = .{ .parts = &.{ "t", "b" } };
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    var why: []const u8 = "";
    try testing.expect((try planWholeAggWhy(a, .postgres, base_t, wholeSchema(), &.{}, .{ .aggs = aggs, .by = by }, plan_schema, null, &why)) == null);
    try testing.expectEqualStrings("a group key is not a bare source column", why);
}

test "planWholeAggWhy: a refusal names the gate that refused" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    var why: []const u8 = "";

    const nowc = try ast.mk(a, .{ .call = .{ .name = "now", .args = &.{} } });
    const bad = ast.Stage{ .node = .{ .filter = try bin(a, .gt, try fld(a, "t"), nowc) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"b"}) };
    try testing.expect((try planWholeAggWhy(a, .mysql, base_t, wholeSchema(), &.{bad}, ag, plan_schema, null, &why)) == null);
    try testing.expectEqualStrings("the WHERE predicate does not translate exactly to mysql SQL (a text comparison the column's collation decides differently, or an untranslatable piece)", why);

    const missing = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"zzz"}) };
    try testing.expect((try planWholeAggWhy(a, .postgres, base_t, wholeSchema(), &.{}, missing, plan_schema, null, &why)) == null);
    try testing.expectEqualStrings("group key `zzz` is not a source column", why);

    const med = try a.alloc(ast.AggItem, 1);
    med[0] = .{ .name = "md", .func = .median, .arg = try fld(a, "a") };
    const med_schema = types.Schema{ .fields = &.{.{ .name = "md", .ty = types.Type.init(.float) }} };
    try testing.expect((try planWholeAggWhy(a, .postgres, base_t, wholeSchema(), &.{}, .{ .aggs = med, .by = &.{} }, med_schema, null, &why)) == null);
    try testing.expect(std.mem.startsWith(u8, why, "`md` is not pushed down"));
}

test "planWholeAgg: an untranslatable filter falls back instead of pushing a superset" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const nowc = try ast.mk(a, .{ .call = .{ .name = "now", .args = &.{} } });
    const bad = ast.Stage{ .node = .{ .filter = try bin(a, .gt, try fld(a, "t"), nowc) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const ok = try geFilter(a, "a", 5);

    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    const ag = ast.Aggregate{ .aggs = aggs, .by = try byList(a, &.{"b"}) };
    const plan_schema = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.string) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };

    try testing.expect((try planWholeAgg(a, .mysql, base_t, wholeSchema(), &.{ok}, ag, plan_schema)) != null);
    try testing.expect((try planWholeAgg(a, .mysql, base_t, wholeSchema(), &.{ ok, bad }, ag, plan_schema)) == null);

    const items = try a.alloc(ast.SelectItem, 1);
    items[0] = .star;
    const sel = ast.Stage{ .node = .{ .select = items }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    try testing.expect((try planWholeAgg(a, .mysql, base_t, wholeSchema(), &.{sel}, ag, plan_schema)) == null);
}

test "planWholeAgg: SUM, AVG, MIN and MAX push down with the source's arithmetic, text MIN/MAX and COUNT DISTINCT not, a collation orders text" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_]struct { func: ast.AggFunc, col: []const u8, distinct: bool = false, ty: types.Type, d: Dialect, want: []const u8 }{
        .{ .func = .sum, .col = "f", .ty = types.Type.init(.float), .d = .postgres, .want = "SUM(\"f\")" },
        .{ .func = .sum, .col = "m", .ty = types.Type.decimal(12, 2), .d = .mysql, .want = "SUM(`m`)" },
        .{ .func = .sum, .col = "c", .distinct = true, .ty = types.Type.init(.int), .d = .sqlserver, .want = "SUM(DISTINCT CAST([c] AS BIGINT))" },
        .{ .func = .avg, .col = "c", .ty = types.Type.init(.float), .d = .sqlserver, .want = "AVG(CAST([c] AS FLOAT))" },
        .{ .func = .avg, .col = "c", .distinct = true, .ty = types.Type.init(.float), .d = .postgres, .want = "AVG(DISTINCT CAST(\"c\" AS DOUBLE PRECISION))" },
        .{ .func = .max, .col = "t", .distinct = true, .ty = types.Type.init(.timestamp), .d = .postgres, .want = "MAX(\"t\")" },
    };
    for (cases) |tc| {
        const aggs = try a.alloc(ast.AggItem, 1);
        aggs[0] = .{ .name = "x", .func = tc.func, .arg = try fld(a, tc.col), .distinct = tc.distinct };
        const ps = types.Schema{ .fields = &.{.{ .name = "x", .ty = tc.ty.withNull(true) }} };
        const w = (try planWholeAgg(a, tc.d, base_t, wholeSchema(), &.{}, .{ .aggs = aggs, .by = &.{} }, ps)) orelse return error.TestUnexpectedResult;
        testing.expect(std.mem.indexOf(u8, w.sql, tc.want) != null) catch |e| {
            std.debug.print("{s}\n", .{w.sql});
            return e;
        };
    }

    const tx = try a.alloc(ast.AggItem, 1);
    tx[0] = .{ .name = "x", .func = .min, .arg = try fld(a, "b") };
    try expectWholeAggRefused(a, .mysql, .{ .aggs = tx, .by = &.{} }, .{ .fields = &.{.{ .name = "x", .ty = types.Type.init(.string).withNull(true) }} }, "`x` is not pushed down");

    const ma = try a.alloc(ast.AggItem, 1);
    ma[0] = .{ .name = "lo", .func = .min, .arg = try fld(a, "m") };
    const bad = types.Schema{ .fields = &.{.{ .name = "lo", .ty = types.Type.decimal(0, 0).withNull(true) }} };
    try expectWholeAggRefused(a, .mysql, .{ .aggs = ma, .by = &.{} }, bad, "`lo` is not pushed down");
}

test "planWholeAgg: a text WHERE the collation may decide otherwise keeps the aggregate in basalt" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sqlp = @import("../lang/sql_parser.zig");
    var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const f = ast.Stage{ .node = .{ .filter = try sqlp.parseExprStr(a, "b >= 'K' AND b LIKE 'K%'", &diag) }, .hints = &.{}, .pos = .{ .line = 0, .col = 0 } };
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    const ps = types.Schema{ .fields = &.{.{ .name = "n", .ty = types.Type.init(.int) }} };
    try testing.expect((try planWholeAgg(a, .sqlserver, base_t, wholeSchema(), &.{f}, .{ .aggs = aggs, .by = &.{} }, ps)) == null);
}

test "planWholeAgg: an aggregate argument other than a column or +, - and * over them falls back" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const two = try ast.mk(a, .{ .int_lit = 2 });
    const aggs = try a.alloc(ast.AggItem, 1);
    aggs[0] = .{ .name = "s", .func = .sum, .arg = try bin(a, .div, try fld(a, "c"), two) };
    const plan_schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = types.Type.init(.int).withNull(true) }} };
    try expectWholeAggRefused(a, .postgres, .{ .aggs = aggs, .by = &.{} }, plan_schema, "`s` is not pushed down");

    const bare = try a.alloc(ast.AggItem, 1);
    bare[0] = .{ .name = "s", .func = .sum, .arg = try fld(a, "c") };
    try testing.expect((try planWholeAgg(a, .postgres, base_t, wholeSchema(), &.{}, .{ .aggs = bare, .by = &.{} }, plan_schema)) != null);
}

test "top-N: which pipelines carry a limit to the source, and with which keys" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var why: []const u8 = "";

    const plain = (try topNOf(a, "SELECT * FROM db.t LIMIT 50 OFFSET 10", &why)).?;
    try std.testing.expectEqual(@as(u64, 60), plain.rows);
    try std.testing.expectEqual(@as(usize, 0), plain.keys.len);

    const t = (try topNOf(a, "SELECT id AS k, name FROM db.t WHERE id > 5 ORDER BY k DESC, ts LIMIT 3", &why)).?;
    try std.testing.expectEqual(@as(u64, 3), t.rows);
    try std.testing.expectEqual(@as(usize, 2), t.keys.len);
    try std.testing.expectEqualStrings("id", t.keys[0].col);
    try std.testing.expect(t.keys[0].desc);
    try std.testing.expectEqualStrings("ts", t.keys[1].col);
    try std.testing.expectEqualStrings("order by id desc, ts limit 3", try t.describe(a));

    why = "";
    try std.testing.expect((try topNOf(a, "SELECT * FROM db.t ORDER BY id", &why)) == null);
    try std.testing.expect((try topNOf(a, "SELECT DISTINCT name FROM db.t LIMIT 3", &why)) == null);
    try std.testing.expect((try topNOf(a, "SELECT name, count(*) AS n FROM db.t GROUP BY name ORDER BY n LIMIT 3", &why)) == null);
    try std.testing.expectEqualStrings("", why);

    try std.testing.expect((try topNOf(a, "SELECT id * 2 AS d FROM db.t ORDER BY d LIMIT 3", &why)) == null);
    try std.testing.expect(std.mem.indexOf(u8, why, "not a plain source column") != null);
}

test {
    _ = @import("pushdown/fold.zig");
    _ = @import("pushdown/hoist.zig");
    _ = @import("pushdown/topn.zig");
    _ = @import("pushdown/translate.zig");
    _ = @import("pushdown/testing_util.zig");
}

test "collectFields names a source's columns only: a $param or LET reference is no column" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const n = try a.create(ast.Expr);
    n.* = .{ .field = .{ .parts = &.{"n"}, .dollar = true } };
    var set = std.StringHashMap(void).init(a);
    try collectFields(try bin(a, .add, try fld(a, "p"), n), &set);
    try testing.expectEqual(@as(u32, 1), set.count());
    try testing.expect(set.contains("p"));
}
