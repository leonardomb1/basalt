//! Expressions into a source's SQL, per dialect: what may be sent and in what form,
//! with the facts (collation, ASCII-only text) a text comparison depends on.

pub const Dialect = @import("../../db/sql.zig").Dialect;
const ast = @import("../../lang/ast.zig");
const inSchema = @import("../pushdown.zig").inSchema;
const quoteName = @import("../../db/sql.zig").quoteName;
const std = @import("std");
const types = @import("../../lang/types.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const bin = @import("testing_util.zig").bin;
const builtins = @import("../../exec/builtins.zig");
const litAs = @import("../../exec/eval.zig").litAs;
const eval = @import("../../exec/eval.zig");
const civil = @import("../../base/civil.zig");
const mssql = @import("sqlserver.zig");
const Value = @import("../../exec/value.zig").Value;
const callExpr = @import("testing_util.zig").callExpr;
const fld = @import("testing_util.zig").fld;
const intLit = @import("testing_util.zig").intLit;
const strLit = @import("testing_util.zig").strLit;
const testSchema = @import("testing_util.zig").testSchema;
const testing = std.testing;

/// The rows a translation keeps: at least the engine's (`superset`), at most them
/// (`subset`), exactly them (`exact`), or what the source's own collation and
/// padding make of the predicate (`source`): every piece sent as written, none
/// dropped, the source deciding text comparisons, for a query whose rows never
/// come back to be filtered again.
pub const Need = enum {
    superset,
    subset,
    exact,
    source,

    fn flip(n: Need) Need {
        return switch (n) {
            .superset => .subset,
            .subset => .superset,
            .exact => .exact,
            .source => .source,
        };
    }
};

/// An equality a folding collation can only widen (`=` under superset) or narrow
/// (`<>` under subset), so it is sent whatever the collation; under `source`
/// every comparison is.
fn foldSafe(op: ast.BinOp, need: Need) bool {
    return need == .source or (op == .eq and need == .superset) or (op == .ne and need == .subset);
}

pub const ColFacts = struct {
    text: bool,
    byte_order: bool = false,
    pads: bool = true,
    wide: bool = false,
    /// Two values are equal only when their bytes are, so a source GROUP BY or
    /// DISTINCT forms the engine's groups.
    eq_bytes: bool = false,
    /// The column's type as the catalog spells it, with its length, precision and
    /// scale; "" when unknown.
    declared: []const u8 = "",
    /// The collation the catalog names for the column; "" when it has none or is unknown.
    collation: []const u8 = "",
    /// The server holds the form `trim` descends as (`Dialect.trimExpr`): SQL Server
    /// 2017 on (and Azure SQL), MySQL 8.0.17 on, whose REGEXP_REPLACE keeps the
    /// subject's character set (never MariaDB).
    trims: bool = false,
    /// Which letters the source's own case-insensitive match (`ilikeExpr`) folds
    /// as the engine's `lower()` does, so `ilike` keeps at least the engine's rows.
    fold: Fold = .none,
};

/// How far a column's case-insensitive match folds what `lower()` folds: `ascii`,
/// A to Z alone (a pattern of ASCII letters), or `all`, each of the Latin, Greek
/// and Cyrillic pairs `lower()` maps, one character to one. A Turkish or Azeri
/// locale, whose `I` lowers to a dotless `ı`, folds `none`.
pub const Fold = enum { none, ascii, all };

pub const Facts = std.StringHashMap(ColFacts);

pub const Opts = struct {
    schema: types.Schema = .{ .fields = &.{} },
    check_fields: bool = false,
    facts: ?*const Facts = null,
    need: Need = .superset,
    wants_facts: ?*bool = null,
    /// The types of a statement's expressions over `schema`, shared by its
    /// translations and `datedArith`; one of the call's own when null.
    typing: ?*Typing = null,
    /// The SQL each column is sent as, by name, for a predicate over several tables'
    /// columns (a pushed-down join's ON, each column its side's); a column it lacks
    /// does not translate. Null sends each column as its quoted name.
    names: ?*const std.StringHashMap([]const u8) = null,
};

/// A predicate as SQL for `dialect` that keeps the rows `opts.need` asks for, or
/// null when no rendering is sure to.
pub fn translatePred(arena: std.mem.Allocator, e: *const ast.Expr, dialect: Dialect, opts: Opts) error{OutOfMemory}!?[]const u8 {
    var own = Typing.init(arena, opts.schema);
    const tx = Tx{ .arena = arena, .dialect = dialect, .o = opts, .typing = opts.typing orelse &own };
    return tx.pred(try folded(arena, e), opts.need);
}

/// `e` with each part that reads no column folded to its value, and AND / OR
/// over a folded TRUE or FALSE reduced, so a predicate over bound `$params`
/// (`$since IS NULL OR at >= date_add('minute', -10, $since)`) descends as the
/// comparison it comes to. A part that does not evaluate, or whose value changes
/// each time (`random()`), is left as it is (`fold`).
fn folded(arena: std.mem.Allocator, e: *const ast.Expr) error{OutOfMemory}!*const ast.Expr {
    if (!fold.readsColumn(e) and !fold.literal(e)) {
        const v = (try fold.value(arena, e)) orelse return e;
        return mkLit(arena, v) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else e;
    }
    switch (e.*) {
        .binary => |b| {
            const l = try folded(arena, b.l);
            const r = try folded(arena, b.r);
            if (b.op == .@"and" or b.op == .@"or") {
                const keep = b.op == .@"and";
                if (l.* == .bool_lit) return if (l.bool_lit == keep) r else l;
                if (r.* == .bool_lit) return if (r.bool_lit == keep) l else r;
            }
            if (l == b.l and r == b.r) return e;
            const n = try ast.mk(arena, .{ .binary = .{ .op = b.op, .l = @constCast(l), .r = @constCast(r) } });
            return n;
        },
        .unary => |u| {
            const x = try folded(arena, u.e);
            if (x == u.e) return e;
            const n = try ast.mk(arena, .{ .unary = .{ .op = u.op, .e = @constCast(x) } });
            return n;
        },
        .call => |c| {
            const args = try arena.alloc(*ast.Expr, c.args.len);
            var same = true;
            for (args, c.args) |*o, x| {
                o.* = @constCast(try folded(arena, x));
                same = same and o.* == x;
            }
            if (same) return e;
            var nc = c;
            nc.args = args;
            const n = try ast.mk(arena, .{ .call = nc });
            return n;
        },
        .cast => |c| {
            const x = try folded(arena, c.e);
            if (x == c.e) return e;
            var nc = c;
            nc.e = @constCast(x);
            const n = try ast.mk(arena, .{ .cast = nc });
            return n;
        },
        else => return e,
    }
}

const fold = @import("fold.zig");

const mkLit = @import("../env.zig").mkLit;

/// Whether knowing the columns' collations could change how any filter in
/// `stages` descends at `need`, asked before paying a catalog round trip.
pub fn wantsFacts(arena: std.mem.Allocator, dialect: Dialect, stages: []const ast.Stage, schema: types.Schema, check_fields: bool, need: Need) !bool {
    var w = false;
    for (stages) |st| {
        if (st.node != .filter) continue;
        _ = try translatePred(arena, st.node.filter, dialect, .{ .schema = schema, .check_fields = check_fields, .need = need, .wants_facts = &w });
        if (w) return true;
    }
    return false;
}

/// `translatePred` at `need = superset` with no catalog facts, as EXPLAIN and the
/// tests use.
/// The SQL of arithmetic operator `op`, sent as written where the database decides
/// (`need = .source`); null for any other operator.
fn arithSymbol(op: ast.BinOp) ?[]const u8 {
    return switch (op) {
        .add => "+",
        .sub => "-",
        .mul => "*",
        .div => "/",
        .mod => "%",
        else => null,
    };
}

/// A date, time or timestamp, whose arithmetic each database reads its own way
/// (MySQL's `-` subtracts them as YYYYMMDD numbers, SQL Server has none for a DATE).
fn dated(k: ?types.TypeKind) bool {
    const kind = k orelse return false;
    return kind == .date or kind == .timestamp or kind == .time;
}

/// Whether `e` does arithmetic, which a statement sent as written carries only once
/// its operands' types are known (`datedArith`).
pub fn sentArith(e: *const ast.Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const ast.Expr) ?bool {
            return switch (n.*) {
                .binary => |b| if (arithSymbol(b.op) != null) true else null,
                .unary => |u| if (u.op == .neg) true else null,
                else => null,
            };
        }
    };
    return ast.anyExpr(e, {}, S.hit);
}

/// Whether `e` does arithmetic on a date, time or timestamp, its operands typed by
/// `typing`, so a statement sent as written that carries it can say why it is refused.
pub fn datedArith(typing: *Typing, e: *const ast.Expr) error{OutOfMemory}!bool {
    const S = struct {
        typing: *Typing,
        oom: bool = false,
        fn hit(s: *@This(), n: *const ast.Expr) ?bool {
            var ops: [2]*const ast.Expr = undefined;
            const len: usize = switch (n.*) {
                .binary => |b| if (arithSymbol(b.op) != null) blk: {
                    ops = .{ b.l, b.r };
                    break :blk 2;
                } else return null,
                .unary => |u| if (u.op == .neg) blk: {
                    ops[0] = u.e;
                    break :blk 1;
                } else return null,
                else => return null,
            };
            for (ops[0..len]) |x| if (dated(s.typing.kindOf(x) catch {
                s.oom = true;
                return true;
            })) return true;
            return null;
        }
    };
    var s = S{ .typing = typing };
    const found = ast.anyExpr(e, &s, S.hit);
    if (s.oom) return error.OutOfMemory;
    return found;
}

/// The engine's types of expressions sent as written over a table's columns
/// (`schema`), which say whether arithmetic is on a date (`dated`): a column the
/// schema lacks is typed as the one it names in another case, else as of no known
/// type. Each node is typed once and kept, an arithmetic one from its operands'
/// types by the engine's own rule, and the schema is copied once, so a statement's
/// `c1 + c2 + ... + c200` over a wide table is typed in one pass.
pub const Typing = struct {
    arena: std.mem.Allocator,
    schema: types.Schema,
    /// `schema`'s columns and each one an expression typed so far named beside them,
    /// filled on the first node typed whole.
    fields: std.ArrayListUnmanaged(types.Schema.Field) = .empty,
    names: std.StringHashMapUnmanaged(void) = .empty,
    filled: bool = false,
    /// Each node's type, null where the engine refuses it.
    seen: std.AutoHashMapUnmanaged(*const ast.Expr, ?types.Type) = .empty,

    pub fn init(arena: std.mem.Allocator, schema: types.Schema) Typing {
        return .{ .arena = arena, .schema = schema };
    }

    /// The kind the engine types `e` as; null when the kind is not known.
    fn kindOf(self: *Typing, e: *const ast.Expr) error{OutOfMemory}!?types.TypeKind {
        const t = (try self.typeOf(e)) orelse return null;
        return if (t.unknown) null else t.kind;
    }

    fn typeOf(self: *Typing, e: *const ast.Expr) error{OutOfMemory}!?types.Type {
        if (self.seen.get(e)) |t| return t;
        const t = try self.typeOfNew(e);
        try self.seen.put(self.arena, e, t);
        return t;
    }

    /// An arithmetic node's type over stand-ins of its operands' types, as the
    /// engine's rule for it reads only those; any other node's over the schema.
    fn typeOfNew(self: *Typing, e: *const ast.Expr) error{OutOfMemory}!?types.Type {
        var l: ast.Expr = .{ .field = .{ .parts = &.{"l"} } };
        var r: ast.Expr = .{ .field = .{ .parts = &.{"r"} } };
        switch (e.*) {
            .binary => |b| if (arithSymbol(b.op) != null) {
                const ops = [_]types.Schema.Field{
                    .{ .name = "l", .ty = (try self.typeOf(b.l)) orelse return null },
                    .{ .name = "r", .ty = (try self.typeOf(b.r)) orelse return null },
                };
                const node: ast.Expr = .{ .binary = .{ .op = b.op, .l = &l, .r = &r } };
                return typed(self.arena, .{ .fields = &ops }, &node);
            },
            .unary => |u| if (u.op == .neg) {
                const ops = [_]types.Schema.Field{.{ .name = "l", .ty = (try self.typeOf(u.e)) orelse return null }};
                const node: ast.Expr = .{ .unary = .{ .op = .neg, .e = &l } };
                return typed(self.arena, .{ .fields = &ops }, &node);
            },
            else => {},
        }
        try self.know(e);
        return typed(self.arena, .{ .fields = self.fields.items }, e);
    }

    /// Each column `e` names that the schema lacks, added beside it.
    fn know(self: *Typing, e: *const ast.Expr) error{OutOfMemory}!void {
        if (!self.filled) {
            try self.fields.appendSlice(self.arena, self.schema.fields);
            for (self.schema.fields) |f| try self.names.put(self.arena, f.name, {});
            self.filled = true;
        }
        var refs = std.array_list.Managed(ast.QualName).init(self.arena);
        try ast.fieldsOf(e, &refs);
        for (refs.items) |q| {
            const name = q.last();
            if (self.names.contains(name)) continue;
            const ty = for (self.schema.fields) |f| {
                if (std.ascii.eqlIgnoreCase(f.name, name)) break f.ty;
            } else types.Type.unknownNull();
            try self.fields.append(self.arena, .{ .name = name, .ty = ty });
            try self.names.put(self.arena, name, {});
        }
    }
};

/// `e`'s type over `schema` as the engine gives it; null when the engine refuses it.
fn typed(arena: std.mem.Allocator, schema: types.Schema, e: *const ast.Expr) error{OutOfMemory}!?types.Type {
    var cx = eval.TypeCtx{ .schema = schema, .arena = arena };
    return cx.typeOf(e) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else null;
}

/// `e` as a value in `dialect`'s SQL, null when some piece does not translate.
pub fn translateValue(arena: std.mem.Allocator, e: *const ast.Expr, dialect: Dialect, opts: Opts) error{OutOfMemory}!?[]const u8 {
    var own = Typing.init(arena, opts.schema);
    const tx = Tx{ .arena = arena, .dialect = dialect, .o = opts, .typing = opts.typing orelse &own };
    return tx.value(try folded(arena, e));
}

pub fn translateExpr(arena: std.mem.Allocator, e: *const ast.Expr, dialect: Dialect, schema: types.Schema, check_fields: bool) error{OutOfMemory}!?[]const u8 {
    return translatePred(arena, e, dialect, .{ .schema = schema, .check_fields = check_fields });
}

fn numericKind(k: types.TypeKind) bool {
    return k == .int or k == .float or k == .decimal;
}

/// Whether the operand is certainly a number already: a literal, or a column the
/// schema at hand says is numeric. A nested numeric cast is checked on its own.
fn provablyNumeric(e: *const ast.Expr, schema: types.Schema) bool {
    return switch (e.*) {
        .int_lit, .float_lit, .dec_lit => true,
        .str_lit => |s| plainNumber(s),
        .field => |q| blk: {
            if (schema.fields.len == 0) break :blk false;
            const idx = schema.indexOf(q.last()) orelse break :blk false;
            break :blk numericKind(schema.fields[idx].ty.kind);
        },
        else => false,
    };
}

/// Whether the operand is certainly text already: a string literal, or a column
/// the schema at hand says is a string. Any other value's text form differs by
/// source (a bit as `1`, seven fractional digits, `1e+20`), so its cast to text
/// stays in the engine.
fn provablyText(e: *const ast.Expr, schema: types.Schema) bool {
    return switch (e.*) {
        .str_lit => true,
        .field => |q| blk: {
            const idx = schema.indexOf(q.last()) orelse break :blk false;
            break :blk schema.fields[idx].ty.kind == .string;
        },
        else => false,
    };
}

/// Date, timestamp or time text the engine reads its own way (`'2024-1-5'`, a `T`,
/// a zone, a fraction past the microsecond) but not plain ISO: against a column of
/// unknown type it stays in the engine, as a source may read it differently, e.g.
/// dropping the zone or rounding the fraction.
fn looseTemporal(s: []const u8) bool {
    if (plainIso(s)) return false;
    if (eval.parseIsoTime(s) != null) return !everySourceText(s);
    return eval.parseIsoDate(s) != null or eval.parseIsoTimestamp(s) != null or
        eval.parseDateText(s) != null or eval.parseTimestampText(s) != null;
}

/// Whether day `d` falls in years 1..9999, which every source spells as basalt
/// does; a signed or longer year stays in the engine, as a source may refuse it or
/// read it as another date.
fn everySourceYear(d: i64) bool {
    return d >= civil.epoch.ce1 and d <= comptime civil.daysFromCivil(9999, 12, 31);
}

/// Whether date, timestamp or time text reads as one value on every source: a day
/// in years 1..9999 and at most six fraction digits, as a source may round a
/// fraction the engine cuts. Text that reads as no date is judged by its fraction.
fn everySourceText(s: []const u8) bool {
    if (eval.parseDateText(s)) |d| if (!everySourceYear(d)) return false;
    const dot = std.mem.indexOfScalar(u8, s, '.') orelse return true;
    var n: usize = 0;
    while (dot + 1 + n < s.len and std.ascii.isDigit(s[dot + 1 + n])) n += 1;
    return n <= 6;
}

/// ISO text every source reads alike: a four-digit year as `everySourceText` allows.
fn plainIso(s: []const u8) bool {
    if (eval.parseIsoDate(s) == null and eval.parseIsoTimestamp(s) == null) return false;
    if (s.len < 5 or s[4] != '-') return false;
    return everySourceText(s);
}

fn plainNumber(s: []const u8) bool {
    var i: usize = 0;
    if (i < s.len and s[i] == '-') i += 1;
    var digits: usize = 0;
    var dot = false;
    while (i < s.len) : (i += 1) switch (s[i]) {
        '0'...'9' => digits += 1,
        '.' => {
            if (dot or digits == 0 or i + 1 >= s.len) return false;
            dot = true;
        },
        else => return false,
    };
    return digits > 0;
}

fn asciiPrintable(s: []const u8) bool {
    for (s) |c| if (c < 0x20 or c > 0x7e) return false;
    return true;
}

const Tx = struct {
    arena: std.mem.Allocator,
    dialect: Dialect,
    o: Opts,
    typing: *Typing,

    const Err = error{OutOfMemory};

    const Kind = union(enum) {
        other,
        unknown,
        text: struct { facts: ?ColFacts, fn_: bool = false },
    };

    fn fmt(self: Tx, comptime f: []const u8, args: anytype) Err![]const u8 {
        return msgfmt.allocPrint(self.arena, f, args);
    }

    fn want(self: Tx) void {
        if (self.o.wants_facts) |w| w.* = true;
    }

    fn factsOf(self: Tx, name: []const u8) ?ColFacts {
        const f = self.o.facts orelse return null;
        if (f.get(name)) |c| return c;
        var it = f.iterator();
        while (it.next()) |kv| if (std.ascii.eqlIgnoreCase(kv.key_ptr.*, name)) return kv.value_ptr.*;
        return null;
    }

    fn kind(self: Tx, e: *const ast.Expr) Kind {
        return switch (e.*) {
            .str_lit => .{ .text = .{ .facts = null } },
            .int_lit, .float_lit, .dec_lit, .bool_lit, .null_lit => .other,
            .field => |q| blk: {
                if (q.parts.len != 1) break :blk .unknown;
                if (self.factsOf(q.parts[0])) |f| break :blk if (f.text) Kind{ .text = .{ .facts = f } } else .other;
                if (self.o.schema.indexOf(q.parts[0])) |i| {
                    const k = self.o.schema.fields[i].ty.kind;
                    break :blk if (k == .string) Kind{ .text = .{ .facts = null } } else .other;
                }
                break :blk .unknown;
            },
            .cast => |c| if (c.ty.kind == .string) Kind{ .text = .{ .facts = null } } else .other,
            .call => |c| blk: {
                const p = lookupPushable(c.name) orelse break :blk .other;
                if (p.text == .none) break :blk .other;
                if (p.text == .args and !self.textArgs(c, p)) break :blk .other;
                break :blk .{ .text = .{ .facts = self.textFnFacts(c), .fn_ = true } };
            },
            else => .unknown,
        };
    }

    /// Whether `e` is text the source holds as the engine does, so a text function
    /// over it converts nothing.
    fn isText(self: Tx, e: *const ast.Expr) bool {
        return switch (e.*) {
            .str_lit => true,
            .field => switch (self.kind(e)) {
                .text => true,
                .unknown => blk: {
                    self.want();
                    break :blk false;
                },
                .other => false,
            },
            .cast => |c| c.ty.kind == .string and provablyText(c.e, self.o.schema),
            .call => |c| if (lookupPushable(c.name)) |p| p.text != .none and self.textArgs(c, p) else false,
            else => false,
        };
    }

    /// The arguments a text function reads as text, the first one or every one as
    /// its `text` says, are all text.
    fn textArgs(self: Tx, c: ast.Expr.Call, p: *const Pushable) bool {
        for (c.args, 0..) |a, i| {
            if (p.text == .first and i > 0) break;
            if (!self.isText(a)) return false;
        }
        return true;
    }

    fn textFnFacts(self: Tx, c: ast.Expr.Call) ?ColFacts {
        for (c.args) |a| if (a.* == .field and a.field.parts.len == 1) return self.factsOf(a.field.parts[0]);
        return null;
    }

    fn pred(self: Tx, e: *const ast.Expr, need: Need) Err!?[]const u8 {
        switch (e.*) {
            .binary => |b| switch (b.op) {
                .@"and", .@"or" => {
                    const l = try self.pred(b.l, need);
                    const r = try self.pred(b.r, need);
                    if (b.op == .@"and" and need == .superset) {
                        if (l == null) return r;
                        if (r == null) return l;
                    }
                    return try self.fmt("({s} {s} {s})", .{ l orelse return null, if (b.op == .@"and") "AND" else "OR", r orelse return null });
                },
                .eq, .ne, .lt, .le, .gt, .ge => return self.compare(b.op, b.l, b.r, need),
                .distinct, .not_distinct => return self.distinctPred(b.op, b.l, b.r, need),
                else => return null,
            },
            .unary => |u| {
                if (u.op != .not) return null;
                const inner = (try self.pred(u.e, need.flip())) orelse return null;
                return try self.fmt("(NOT ({s}))", .{inner});
            },
            .is_null => |n| {
                const v = (try self.value(n.e)) orelse return null;
                if (n.kind == .is_null)
                    return try self.fmt("({s} IS {s}NULL)", .{ v, if (n.negated) "NOT " else "" });
                const blank = (try self.textCompare(.eq, n.e, "", if (n.negated) need.flip() else need)) orelse return null;
                const t = try self.fmt("({s} IS NULL OR {s})", .{ v, blank });
                return if (n.negated) try self.fmt("(NOT {s})", .{t}) else t;
            },
            .call => |c| {
                if (lookupPushable(c.name)) |p| if (p.like != .none) return self.likePred(c, p.like, need);
                return self.condition(e);
            },
            .bool_lit => |b| return try self.arena.dupe(u8, if (b) "(1=1)" else "(1=0)"),
            else => return self.condition(e),
        }
    }

    /// A boolean value (a column, a CAST, a CASE) standing as a condition: as is
    /// where the dialect's booleans are values, compared to 1 where they are not.
    /// Any other value is sent as is, as `translateExpr` renders values this way too.
    fn condition(self: Tx, e: *const ast.Expr) Err!?[]const u8 {
        const v = (try self.value(e)) orelse return null;
        if (self.dialect.hasBoolean() or !self.boolValued(e)) return v;
        return try self.fmt("({s} = 1)", .{v});
    }

    /// Whether `e`, standing as a condition, is a boolean value: a CAST to BOOL, a
    /// CASE whose branches are, or a column, BOOL where its type is known and any
    /// column where it is not, as a filter's bare column checked as BOOL to get here.
    fn boolValued(self: Tx, e: *const ast.Expr) bool {
        return switch (e.*) {
            .bool_lit => true,
            .field => |q| q.parts.len == 1 and if (self.o.schema.indexOf(q.parts[0])) |i| self.o.schema.fields[i].ty.kind == .bool else true,
            .cast => |c| c.ty.kind == .bool,
            .cond => |c| self.boolValued(c.then) and self.boolValued(c.els),
            else => false,
        };
    }

    /// TRY_CAST stays engine-side, and so do the casts whose conversion the engine
    /// and the source could make differently (text to a number, a value to text, a
    /// date from a string) unless the source decides (`.source`). A SQL Server
    /// `text` or `ntext` column goes as its `VARCHAR(MAX)` or `NVARCHAR(MAX)`, the
    /// same text under the same collation, which compares by `=` where it does not.
    fn value(self: Tx, e: *const ast.Expr) Err!?[]const u8 {
        switch (e.*) {
            .bool_lit => |b| return self.dialect.boolLit(b),
            .int_lit => |v| return try self.fmt("{d}", .{v}),
            .float_lit => |v| return try self.fmt("{d}", .{v}),
            .dec_lit => |v| return try self.fmt("{f}", .{v}),
            .null_lit => return try self.arena.dupe(u8, "NULL"),
            .str_lit => |s| {
                if (!self.dialect.textLitOk(s)) return null;
                return try self.dialect.strLit(self.arena, s);
            },
            .field => |q| {
                if (q.parts.len != 1) return null;
                if (self.o.check_fields and !inSchema(self.o.schema, q.parts[0])) return null;
                if (self.o.names) |m| return m.get(q.parts[0]);
                const name = try quoteName(self.arena, self.dialect, q.parts[0]);
                if (self.dialect == .sqlserver) if (self.factsOf(q.parts[0])) |f| if (mssql.msType(f.declared)) |t| if (mssql.legacyText(t))
                    return try self.fmt("CAST({s} AS {s}(MAX))", .{ name, if (f.wide) "NVARCHAR" else "VARCHAR" });
                return name;
            },
            .cast => |c| {
                if (c.safe) return null;
                if (self.o.need != .source) {
                    if (numericKind(c.ty.kind) and !provablyNumeric(c.e, self.o.schema)) return null;
                    if (c.ty.kind == .string and !provablyText(c.e, self.o.schema)) return null;
                    if ((c.ty.kind == .date or c.ty.kind == .timestamp or c.ty.kind == .time) and c.e.* == .str_lit and !everySourceText(c.e.str_lit)) return null;
                }
                const inner = (try self.value(c.e)) orelse return null;
                const ty = (try self.dialect.castType(self.arena, c.ty)) orelse return null;
                return try self.fmt("CAST({s} AS {s})", .{ inner, ty });
            },
            .call => |c| return self.call(c),
            .cond => |c| {
                const cnd = (try self.pred(c.cond, self.nestedNeed())) orelse return null;
                const t = (try self.value(c.then)) orelse return null;
                const f = (try self.value(c.els)) orelse return null;
                return try self.fmt("(CASE WHEN {s} THEN {s} ELSE {s} END)", .{ cnd, t, f });
            },
            .match => |m| return self.match(m),
            .binary => |b| if (self.o.need == .source) if (arithSymbol(b.op)) |sym| {
                const l = (try self.value(b.l)) orelse return null;
                const r = (try self.value(b.r)) orelse return null;
                const lk = try self.typing.kindOf(b.l);
                const rk = try self.typing.kindOf(b.r);
                if (dated(lk) or dated(rk)) return if (b.op == .sub and lk == .date and rk == .date) self.daysBetween(l, r) else null;
                return try self.fmt("({s} {s} {s})", .{ l, sym, r });
            },
            .unary => |u| if (self.o.need == .source and u.op == .neg) {
                const v = (try self.value(u.e)) orelse return null;
                if (dated(try self.typing.kindOf(u.e))) return null;
                return try self.fmt("(-{s})", .{v});
            },
            else => {},
        }
        switch (e.*) {
            .unary, .binary, .is_null => return if (self.dialect.hasBoolean()) self.pred(e, self.nestedNeed()) else null,
            else => return null,
        }
    }

    /// DATE - DATE as the INT number of days between, in the forms checked against
    /// each database: PostgreSQL's own difference of dates, MySQL's `DATEDIFF` and
    /// ClickHouse's `dateDiff('day', …)`. Null for the others (SQL Server has no DATE -
    /// DATE, StarRocks and Doris are not checked here), so the statement carrying it
    /// is refused.
    fn daysBetween(self: Tx, l: []const u8, r: []const u8) Err!?[]const u8 {
        return switch (self.dialect) {
            .postgres => try self.fmt("({s} - {s})", .{ l, r }),
            .mysql => try self.fmt("DATEDIFF({s}, {s})", .{ l, r }),
            .clickhouse => try self.fmt("dateDiff('day', {s}, {s})", .{ r, l }),
            .sqlserver, .starrocks, .doris => null,
        };
    }

    /// What a condition nested in a value needs: as written where the database
    /// decides (`.source`), else exactly.
    fn nestedNeed(self: Tx) Need {
        return if (self.o.need == .source) .source else .exact;
    }

    /// A text function descends over text the source holds as the engine does, a
    /// `from_one` call only from position 1 (a UTF-8 SQL Server varchar counts
    /// bytes), a `byte_order` one only under a byte-order collation (others compare
    /// case-insensitively), a `by_server` one where the facts of the column it reads
    /// are known; where the source decides (`.source`) none of that holds it back,
    /// the function being the source's own.
    fn call(self: Tx, c: ast.Expr.Call) Err!?[]const u8 {
        const p = lookupPushable(c.name) orelse return null;
        if (p.like != .none) return self.likePred(c, p.like, .exact);
        if (!p.descends) return null;
        if (c.args.len < p.min_args or c.args.len > p.max_args) return null;
        if (self.o.need == .source) return self.callAsWritten(c, p);
        if ((p.text == .every or p.text == .first) and !self.textArgs(c, p)) return null;
        if (p.from_one) {
            if (c.args[1].* != .int_lit or c.args[1].int_lit != 1) return null;
        }
        if (p.byte_order or (p.by_server and render.byServer(self.dialect))) {
            const f = self.textFnFacts(c) orelse {
                self.want();
                return null;
            };
            if (p.byte_order and !f.byte_order) return null;
        }
        return self.callAsWritten(c, p);
    }

    /// The call rendered over its arguments' SQL, null when one has none.
    fn callAsWritten(self: Tx, c: ast.Expr.Call, p: *const Pushable) Err!?[]const u8 {
        const args = try self.arena.alloc([]const u8, c.args.len);
        for (c.args, args) |a, *out| out.* = (try self.value(a)) orelse return null;
        return p.render(self.arena, p, c, args, self.dialect, .{ .facts = self.textFnFacts(c), .own = self.o.need == .source });
    }

    /// `CASE x WHEN p …` compares by equality, which is exact only off text; the guard
    /// form's conditions must hold exactly.
    fn match(self: Tx, m: ast.Match) Err!?[]const u8 {
        var out = std.array_list.Managed(u8).init(self.arena);
        const w = out.writer();
        const decides = self.o.need == .source;
        if (m.subject) |subj| {
            const sk = self.kind(subj);
            if (sk == .text and !decides) return null;
            if (sk == .unknown and !decides) for (m.arms) |arm| for (arm.pats) |p| switch (p.*) {
                .int_lit, .float_lit, .dec_lit => {},
                else => return null,
            };
            const s = (try self.value(subj)) orelse return null;
            try w.print("(CASE {s}", .{s});
        } else {
            try w.writeAll("(CASE");
        }
        for (m.arms) |arm| {
            const v = (try self.value(arm.value)) orelse return null;
            if (arm.is_default) {
                try w.print(" ELSE {s}", .{v});
            } else if (m.subject != null) {
                for (arm.pats) |p| {
                    if (self.kind(p) == .text and !decides) return null;
                    const ps = (try self.value(p)) orelse return null;
                    try w.print(" WHEN {s} THEN {s}", .{ ps, v });
                }
            } else {
                const g = (try self.pred(arm.guard orelse return null, self.nestedNeed())) orelse return null;
                try w.print(" WHEN {s} THEN {s}", .{ g, v });
            }
        }
        try w.writeAll(" END)");
        return try out.toOwnedSlice();
    }

    fn mirror(op: ast.BinOp) ast.BinOp {
        return switch (op) {
            .lt => .gt,
            .le => .ge,
            .gt => .lt,
            .ge => .le,
            else => op,
        };
    }

    fn opSql(op: ast.BinOp) []const u8 {
        return switch (op) {
            .eq => "=",
            .ne => "<>",
            .lt => "<",
            .le => "<=",
            .gt => ">",
            .ge => ">=",
            else => unreachable,
        };
    }

    fn isLit(e: *const ast.Expr) bool {
        return switch (e.*) {
            .str_lit, .int_lit, .float_lit, .dec_lit, .bool_lit, .null_lit => true,
            else => false,
        };
    }

    /// A DATE side of a comparison with a TIMESTAMP sent as `CAST(d AS TIMESTAMP)`,
    /// the midnight the engine compares it as, so no source is left to settle the
    /// pair its own way. A side's kind is known from a CAST, a typed literal
    /// folded to one, or a column of the schema at hand; otherwise both stay.
    fn promoteDate(self: Tx, l: **const ast.Expr, r: **const ast.Expr) Err!void {
        const lk = self.temporalKind(l.*) orelse return;
        const rk = self.temporalKind(r.*) orelse return;
        if (lk == rk) return;
        const side = if (lk == .date) l else r;
        side.* = try ast.mk(self.arena, .{ .cast = .{ .e = @constCast(side.*), .ty = types.Type.init(.timestamp) } });
    }

    fn temporalKind(self: Tx, e: *const ast.Expr) ?types.TypeKind {
        const k = switch (e.*) {
            .cast => |c| if (c.safe) return null else c.ty.kind,
            .field => |q| blk: {
                if (q.parts.len != 1) return null;
                const i = self.o.schema.indexOf(q.parts[0]) orelse return null;
                if (self.o.schema.fields[i].ty.unknown) return null;
                break :blk self.o.schema.fields[i].ty.kind;
            },
            else => return null,
        };
        return if (k == .date or k == .timestamp) k else null;
    }

    /// Numbers, dates and times compare alike everywhere. On text, equality only widens
    /// under a folding collation, and order is shared only by byte-ordered unpadded columns.
    fn compare(self: Tx, op_in: ast.BinOp, l_in: *const ast.Expr, r_in: *const ast.Expr, need: Need) Err!?[]const u8 {
        var l = l_in;
        var r = r_in;
        var op = op_in;
        if (isLit(l) and !isLit(r)) {
            l = r_in;
            r = l_in;
            op = mirror(op_in);
        }
        try self.promoteDate(&l, &r);
        if (self.dialect == .sqlserver and need != .source) if (try self.msStamp(op, l, r, need)) |d| return d.sql;
        const lk = self.kind(l);
        const rk = self.kind(r);
        if (r.* == .str_lit and !isLit(l)) return self.textCompare(op, l, r.str_lit, need);
        const texty = lk == .text or rk == .text;
        const unknown = lk == .unknown or rk == .unknown;
        if (!texty and !(unknown and !isLit(r))) {
            const ls = (try self.value(l)) orelse return null;
            const rs = (try self.value(r)) orelse return null;
            return try self.fmt("({s} {s} {s})", .{ ls, opSql(op), rs });
        }
        const lf: ?ColFacts = if (lk == .text) lk.text.facts else null;
        const rf: ?ColFacts = if (rk == .text) rk.text.facts else null;
        const eq_ok = foldSafe(op, need);
        if ((lf == null or rf == null) and (!eq_ok or self.dialect == .sqlserver)) self.want();
        const bytes = if (lf) |a| (if (rf) |b| a.byte_order and b.byte_order and !a.pads and !b.pads and !(lk == .text and lk.text.fn_) and !(rk == .text and rk.text.fn_) else false) else false;
        if (!bytes and !eq_ok) return null;
        const ls = (try self.value(l)) orelse return null;
        const rs = (try self.value(r)) orelse return null;
        return try self.fmt("({s} {s} {s})", .{ ls, opSql(op), rs });
    }

    /// What `msStamp` decided for a comparison: its SQL, or null to keep it in the engine.
    const Decided = struct { sql: ?[]const u8 };

    /// A SQL Server date-time or time column and how it meets the engine's values.
    const MsCol = struct { clock: mssql.Clock, shape: mssql.Shape };

    /// On SQL Server, a comparison with a date-time or time column, whose values the
    /// engine reads to the microsecond (`sqlserver.zig`): against a value, sent as the
    /// column's declared type makes it keep exactly the engine's rows, or a superset
    /// where the catalog does not tell the type; against another column, only where
    /// both hold what the engine reads, or both are `datetime`s. A column of a type
    /// not known, against a date-time value, stays in the engine, and asks for the
    /// catalog. Null where neither side is such a column.
    fn msStamp(self: Tx, op: ast.BinOp, l: *const ast.Expr, r: *const ast.Expr, need: Need) Err!?Decided {
        const lc = self.msColumn(l);
        const rc = self.msColumn(r);
        if (lc != null and rc != null) {
            const alike = lc.?.clock == rc.?.clock and (lc.?.clock == .exact or lc.?.clock == .ticks);
            return if (alike) null else .{ .sql = null };
        }
        const c = lc orelse rc orelse {
            if (self.untypedStamp(l, r) or self.untypedStamp(r, l)) {
                self.want();
                return .{ .sql = null };
            }
            return null;
        };
        const col = if (lc != null) l else r;
        const other = if (lc != null) r else l;
        if (fold.readsColumn(other)) return if (c.clock == .exact) null else .{ .sql = null };
        const v = (try fold.value(self.arena, other)) orelse return .{ .sql = null };
        if (v == .null) return null;
        const us = stampOf(v, c.shape) orelse return .{ .sql = null };
        if (c.clock == .unknown and need != .superset) return .{ .sql = null };
        const cs = (try self.value(col)) orelse return .{ .sql = null };
        return .{ .sql = try mssql.stampSql(self.arena, c.clock, c.shape, if (lc != null) op else mirror(op), cs, us) };
    }

    /// `e` as a SQL Server date-time or time column: its clock from the catalog's
    /// facts, else `unknown` where the schema at hand types it so (asking for the
    /// facts); null for an operand that is no such column.
    fn msColumn(self: Tx, e: *const ast.Expr) ?MsCol {
        if (e.* != .field or e.field.dollar or e.field.parts.len != 1) return null;
        const name = e.field.parts[0];
        if (self.factsOf(name)) |f| if (mssql.msType(f.declared)) |t| {
            const c = mssql.clockOf(t) orelse return null;
            return .{ .clock = c[0], .shape = c[1] };
        };
        const i = self.o.schema.indexOf(name) orelse return null;
        const ty = self.o.schema.fields[i].ty;
        if (ty.unknown) return null;
        const shape: mssql.Shape = switch (ty.kind) {
            .timestamp => .timestamp,
            .time => .time,
            else => return null,
        };
        self.want();
        return .{ .clock = .unknown, .shape = shape };
    }

    /// Whether `col` is a column of a type neither the facts nor the schema tell,
    /// and `other` a date-time value (or text reading as one) it may be compared as.
    fn untypedStamp(self: Tx, col: *const ast.Expr, other: *const ast.Expr) bool {
        if (col.* != .field or col.field.dollar or col.field.parts.len != 1) return false;
        if (self.factsOf(col.field.parts[0]) != null) return false;
        if (self.o.schema.indexOf(col.field.parts[0])) |i| if (!self.o.schema.fields[i].ty.unknown) return false;
        if (fold.readsColumn(other)) return false;
        return switch (other.*) {
            .str_lit => |s| eval.parseTimestampText(std.mem.trim(u8, s, " \t\r\n")) != null or eval.parseIsoTime(std.mem.trim(u8, s, " \t\r\n")) != null,
            .cast => |cst| cst.ty.kind == .timestamp or cst.ty.kind == .date or cst.ty.kind == .time,
            else => false,
        };
    }

    /// Value `v` as the engine's microseconds of a column of `shape`: since the epoch
    /// for a date-time (a date at its midnight), since midnight for a time; text reads
    /// as the engine reads it, in years 1 to 9999 and to the microsecond.
    fn stampOf(v: Value, shape: mssql.Shape) ?i64 {
        switch (shape) {
            .timestamp => {
                const us: i64 = switch (v) {
                    .timestamp => |t| t,
                    .date => |d| @as(i64, d) * civil.us_per_day,
                    .string => |s| blk: {
                        const t = std.mem.trim(u8, s, " \t\r\n");
                        if (!everySourceText(t)) return null;
                        break :blk eval.parseTimestampText(t) orelse return null;
                    },
                    else => return null,
                };
                if (!everySourceYear(@divFloor(us, civil.us_per_day))) return null;
                return us;
            },
            .time => return switch (v) {
                .time => |t| t,
                .string => |s| blk: {
                    const t = std.mem.trim(u8, s, " \t\r\n");
                    if (!everySourceText(t)) return null;
                    break :blk eval.parseIsoTime(t) orelse return null;
                },
                else => null,
            },
        }
    }

    /// A quoted literal against a non-text operand, as sent: the number or bool it
    /// reads as against a number or bool column, as the engine reads it, or null when
    /// it does not read so plainly; quoted against anything else. Against a column of
    /// a type not known, a number stays in the engine on the MySQL family, which
    /// compares a decimal with a string as doubles.
    fn typedLit(self: Tx, col: *const ast.Expr, lit: []const u8) Err!?[]const u8 {
        const t = std.mem.trim(u8, lit, " \t\r\n");
        const ck = blk: {
            if (col.* != .field or col.field.parts.len != 1) break :blk null;
            const i = self.o.schema.indexOf(col.field.parts[0]) orelse break :blk null;
            break :blk self.o.schema.fields[i].ty.kind;
        } orelse {
            if (self.dialect.mysqlWire() and plainNumber(t)) return null;
            if (looseTemporal(t)) return null;
            return self.value(&.{ .str_lit = lit });
        };
        switch (ck) {
            .int, .float, .decimal => {
                if (!plainNumber(t) or (ck == .int and std.mem.indexOfScalar(u8, t, '.') != null)) return null;
                return try self.arena.dupe(u8, t);
            },
            .bool => {
                const b = (try litAs(self.arena, t, types.Type.init(.bool))) orelse return null;
                return self.dialect.boolLit(b.bool_lit);
            },
            .date => {
                const d = eval.parseDateText(t) orelse return null;
                if (!everySourceYear(d)) return null;
                return self.value(&.{ .str_lit = try eval.formatDate(self.arena, d) });
            },
            .timestamp => {
                const us = eval.parseTimestampText(t) orelse return null;
                if (!everySourceYear(civil.dayOf(us))) return null;
                return self.value(&.{ .str_lit = try eval.formatTimestamp(self.arena, us) });
            },
            .time => {
                if (!everySourceText(t)) return null;
                return self.value(&.{ .str_lit = lit });
            },
            else => return self.value(&.{ .str_lit = lit }),
        }
    }

    /// `IS [NOT] DISTINCT FROM` where the source has it (`Dialect.distinctPred`),
    /// else it stays in the engine. Over text, or a type not known and met by no number, only the
    /// side a folding collation errs toward is sent; against NULL it is exact. A SQL
    /// Server date-time or time column (`msStamp`) stays against anything but NULL.
    fn distinctPred(self: Tx, op: ast.BinOp, l_in: *const ast.Expr, r_in: *const ast.Expr, need: Need) Err!?[]const u8 {
        var l = l_in;
        var r = r_in;
        try self.promoteDate(&l, &r);
        if (self.dialect == .sqlserver and need != .source and l.* != .null_lit and r.* != .null_lit) {
            if (self.msColumn(l) != null or self.msColumn(r) != null) return null;
            if (self.untypedStamp(l, r) or self.untypedStamp(r, l)) {
                self.want();
                return null;
            }
        }
        const lk = self.kind(l);
        const rk = self.kind(r);
        const numeric = (isLit(l) or isLit(r)) and lk != .text and rk != .text;
        const exact_kind = (lk == .other and rk == .other) or numeric or l.* == .null_lit or r.* == .null_lit;
        if (!exact_kind and !foldSafe(if (op == .not_distinct) .eq else .ne, need)) return null;
        const ls = (try self.value(l)) orelse return null;
        const rs = (try self.value(r)) orelse return null;
        return self.dialect.distinctPred(self.arena, ls, rs, op != .not_distinct);
    }

    /// `col op 'L'` over text. Under padding the shorter side compares as if
    /// space-filled, so ranges widen to a prefix test.
    fn textCompare(self: Tx, op: ast.BinOp, col: *const ast.Expr, lit: []const u8, need: Need) Err!?[]const u8 {
        const k = self.kind(col);
        if (k == .other) {
            const cs = (try self.value(col)) orelse return null;
            const ls = (try self.typedLit(col, lit)) orelse if (need == .source) (try self.value(&.{ .str_lit = lit })) orelse return null else return null;
            return try self.fmt("({s} {s} {s})", .{ cs, opSql(op), ls });
        }
        if (k == .unknown and need != .source and looseTemporal(std.mem.trim(u8, lit, " \t\r\n"))) return null;
        const known: ?ColFacts = if (k == .text) k.text.facts else null;
        const f = known orelse ColFacts{ .text = true };
        const is_fn = k == .text and k.text.fn_;
        const eq_ok = foldSafe(op, need);
        if (known == null and !is_fn and (!eq_ok or self.dialect == .sqlserver)) self.want();
        const cs = (try self.value(col)) orelse return null;
        const ls = (try self.value(&.{ .str_lit = lit })) orelse return null;
        const plain = try self.fmt("({s} {s} {s})", .{ cs, opSql(op), ls });
        if (need == .source) return plain;
        const ascii = asciiPrintable(lit);

        if (is_fn) {
            if (!ascii) return null;
            return if (eq_ok) plain else null;
        }
        if (f.byte_order and !f.pads and ascii) return plain;
        switch (op) {
            .eq => {
                if (need == .superset) return plain;
                return self.padExact(.eq, cs, ls, lit, f);
            },
            .ne => {
                if (need == .subset) return plain;
                return self.padExact(.ne, cs, ls, lit, f);
            },
            .lt, .le, .gt, .ge => {
                if (!f.byte_order or !ascii) return null;
                if (!f.pads) return plain;
                if (need == .superset) {
                    if (op == .lt or op == .le) return try self.fmt("({s} <= {s})", .{ cs, ls });
                    const pre = (try self.prefixLike(lit)) orelse return null;
                    return try self.fmt("({s} >= {s} OR {s} LIKE {s})", .{ cs, ls, cs, pre });
                }
                return self.padExact(op, cs, ls, lit, f);
            },
            else => return null,
        }
    }

    /// Exact text comparison under a binary, padding collation, via byte length;
    /// printable ASCII literals with no trailing space only, but for SQL Server's
    /// `=` and `<>`, where the byte length tells `' '` from `''` and `'a '` from `'a'`
    /// (Protheus' `D_E_L_E_T_ = ' '`).
    fn padExact(self: Tx, op: ast.BinOp, cs: []const u8, ls: []const u8, lit: []const u8, f: ColFacts) Err!?[]const u8 {
        if (!f.byte_order or f.wide or !asciiPrintable(lit)) return null;
        if (lit.len > 0 and lit[lit.len - 1] == ' ' and !(self.dialect == .sqlserver and (op == .eq or op == .ne))) return null;
        const len_fn = self.dialect.byteLengthFn() orelse return null;
        const n = lit.len;
        const eq = try self.fmt("({s} = {s} AND {s}({s}) = {d})", .{ cs, ls, len_fn, cs, n });
        if (op == .eq) return eq;
        if (op == .ne) return try self.fmt("(NOT {s})", .{eq});
        const pre = (try self.prefixLike(lit)) orelse return null;
        const ge = try self.fmt("({s} >= {s} OR {s} LIKE {s})", .{ cs, ls, cs, pre });
        const gt = try self.fmt("({s} > {s} OR ({s} LIKE {s} AND {s}({s}) > {d}))", .{ cs, ls, cs, pre, len_fn, cs, n });
        return switch (op) {
            .ge => ge,
            .gt => gt,
            .lt => try self.fmt("(NOT {s})", .{ge}),
            .le => try self.fmt("(NOT {s})", .{gt}),
            else => null,
        };
    }

    fn prefixLike(self: Tx, lit: []const u8) Err!?[]const u8 {
        var out = std.array_list.Managed(u8).init(self.arena);
        for (lit) |c| if (!try self.dialect.likeLiteral(&out, c)) return null;
        try out.append('%');
        return try self.dialect.strLit(self.arena, out.items);
    }

    /// `like`/`starts_with`/`ends_with`/`contains` on a literal pattern. The source's `_`
    /// is a character, the engine's a byte; SQL Server reads `[` as a class, mysql `\` as an escape.
    fn likePred(self: Tx, c: ast.Expr.Call, like: Like, need: Need) Err!?[]const u8 {
        if (like == .folded) return self.ilikePred(c, need);
        if (c.args.len != 2 or c.args[1].* != .str_lit) return null;
        const raw = c.args[1].str_lit;
        if (!self.dialect.textLitOk(raw)) return null;
        for (raw) |ch| {
            if (ch == '_' or ch == '\\') return null;
            if (like != .raw and ch == '%') return null;
        }
        var body = std.array_list.Managed(u8).init(self.arena);
        for (raw) |ch| {
            if (ch == '%') try body.append(ch) else if (!try self.dialect.likeLiteral(&body, ch)) return null;
        }
        const pat = switch (like) {
            .prefix => try self.fmt("{s}%", .{body.items}),
            .suffix => try self.fmt("%{s}", .{body.items}),
            .infix => try self.fmt("%{s}%", .{body.items}),
            .raw, .none, .folded => body.items,
        };
        const k = self.kind(c.args[0]);
        if (k != .text and k != .unknown) return null;
        const known: ?ColFacts = if (k == .text) k.text.facts else null;
        if (need != .superset and need != .source) {
            const f = known orelse {
                self.want();
                return null;
            };
            if (!f.byte_order or f.pads or (k == .text and k.text.fn_)) return null;
        }
        const target = (try self.value(c.args[0])) orelse return null;
        return try self.fmt("({s} LIKE {s})", .{ target, try self.dialect.strLit(self.arena, pat) });
    }

    /// `ilike` on a literal pattern of a column, never kept narrower than the engine
    /// keeps it: sent only as a superset, and only where the column's `fold` folds
    /// every letter the pattern holds (`all`, or `ascii` for a pattern of ASCII
    /// alone) in the dialect's case-insensitive match (`ilikeExpr`). Its `NOT`, and a
    /// value that must be exact, stay in the engine: a source folds more than the
    /// engine (PostgreSQL's `İ` to `i`, a MySQL `_ai_ci` collation accents too).
    /// Where the source decides, it is the dialect's own form as written. A `_` or
    /// `\` keeps it in the engine, as for `like`.
    fn ilikePred(self: Tx, c: ast.Expr.Call, need: Need) Err!?[]const u8 {
        if (need == .subset or need == .exact) return null;
        if (c.args.len != 2 or c.args[1].* != .str_lit or c.args[0].* != .field) return null;
        const raw = c.args[1].str_lit;
        if (!self.dialect.textLitOk(raw)) return null;
        var ascii = true;
        var body = std.array_list.Managed(u8).init(self.arena);
        for (raw) |ch| {
            if (ch == '_' or ch == '\\') return null;
            if (ch >= 0x80) ascii = false;
            if (ch == '%') try body.append(ch) else if (!try self.dialect.likeLiteral(&body, ch)) return null;
        }
        const k = self.kind(c.args[0]);
        if (k != .text and k != .unknown) return null;
        const known: ?ColFacts = if (k == .text) k.text.facts else null;
        if (need != .source) {
            const f = known orelse {
                self.want();
                return null;
            };
            switch (f.fold) {
                .none => return null,
                .ascii => if (!ascii) return null,
                .all => {},
            }
        }
        const target = (try self.value(c.args[0])) orelse return null;
        return try self.ilikeExpr(target, try self.dialect.strLit(self.arena, body.items), if (known) |f| f.collation else "");
    }

    /// The dialect's case-insensitive LIKE: PostgreSQL's `ILIKE`, which lowers both
    /// sides by the column's locale, and ClickHouse's, which folds the Latin, Greek and
    /// Cyrillic pairs; `LIKE` under a MySQL `_ci` or SQL Server `_CI`
    /// collation, which folds; elsewhere `LOWER` of both sides, those dialects'
    /// `LOWER` folding by the column's character set.
    fn ilikeExpr(self: Tx, target: []const u8, pat: []const u8, collation: []const u8) Err![]const u8 {
        const folding = switch (self.dialect) {
            .postgres, .clickhouse => return try self.fmt("({s} ILIKE {s})", .{ target, pat }),
            .mysql => std.mem.endsWith(u8, collation, "_ci"),
            .sqlserver => std.mem.indexOf(u8, collation, "_CI") != null,
            .starrocks, .doris => false,
        };
        if (folding) return try self.fmt("({s} LIKE {s})", .{ target, pat });
        return try self.fmt("(LOWER({s}) LIKE LOWER({s}))", .{ target, pat });
    }
};

/// How a function reads text: `every` argument or the `first` only, its result
/// then text; `args`, text only when every argument is, pushed either way.
const Text = enum { none, every, first, args };

/// The pattern a LIKE-family function matches: its literal as written (`raw`), or
/// the literal as a prefix, suffix or infix; `folded`, as written and matched
/// case-insensitively (`ilike`).
const Like = enum { none, raw, prefix, suffix, infix, folded };

/// One function the pushdown knows. `sql` is the portable spelling `render` uses;
/// `descends` false keeps it engine-side; `text` and `like` say how it reads text;
/// `from_one` pushes only a literal start of 1; `byte_order` needs the collation
/// facts to show byte order; `by_server` needs the facts on the dialects whose
/// form they decide (`render.byServer`), asking for them; `total` means it never
/// raises, so it may cross a join.
const Pushable = struct {
    name: []const u8,
    sql: []const u8 = "",
    min_args: usize = 0,
    max_args: usize = 0,
    render: *const fn (std.mem.Allocator, *const Pushable, ast.Expr.Call, []const []const u8, Dialect, Site) error{OutOfMemory}!?[]const u8 = render.none,
    descends: bool = true,
    text: Text = .none,
    like: Like = .none,
    from_one: bool = false,
    byte_order: bool = false,
    by_server: bool = false,
    total: bool = false,
};

/// What `render` knows of a call beyond its arguments: the catalog's facts of the
/// column it reads, where known, and whether the source decides (`Need.source`),
/// which takes the source's own function as written.
const Site = struct { facts: ?ColFacts = null, own: bool = false };

const variadic = std.math.maxInt(usize);

/// The one home of the functions the pushdown translates and the hoist reasons about.
pub const pushable = [_]Pushable{
    .{ .name = "lower", .sql = "LOWER", .min_args = 1, .max_args = 1, .render = render.plain, .text = .every, .total = true },
    .{ .name = "upper", .sql = "UPPER", .min_args = 1, .max_args = 1, .render = render.plain, .text = .every, .total = true },
    .{ .name = "trim", .min_args = 1, .max_args = 1, .render = render.trim, .text = .every, .by_server = true, .total = true },
    .{ .name = "substr", .sql = "SUBSTRING", .min_args = 3, .max_args = 3, .render = render.plain, .text = .first, .from_one = true, .total = true },
    .{ .name = "replace", .sql = "REPLACE", .min_args = 3, .max_args = 3, .render = render.plain, .text = .every, .byte_order = true, .total = true },
    .{ .name = "concat", .sql = "CONCAT", .min_args = 2, .max_args = variadic, .render = render.concat, .text = .every, .total = true },
    .{ .name = "coalesce", .sql = "COALESCE", .min_args = 2, .max_args = variadic, .render = render.plain, .text = .args, .total = true },
    .{ .name = "like", .min_args = 2, .max_args = 2, .like = .raw, .total = true },
    .{ .name = "ilike", .min_args = 2, .max_args = 2, .like = .folded, .total = true },
    .{ .name = "starts_with", .min_args = 2, .max_args = 2, .like = .prefix, .total = true },
    .{ .name = "ends_with", .min_args = 2, .max_args = 2, .like = .suffix, .total = true },
    .{ .name = "contains", .min_args = 2, .max_args = 2, .like = .infix, .total = true },
    .{ .name = "abs", .sql = "ABS", .min_args = 1, .max_args = 1, .render = render.plain },
    .{ .name = "floor", .sql = "FLOOR", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "sqrt", .sql = "SQRT", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "sign", .sql = "SIGN", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "reverse", .sql = "REVERSE", .min_args = 1, .max_args = 1, .render = render.plain, .text = .every, .total = true },
    .{ .name = "power", .sql = "POWER", .min_args = 2, .max_args = 2, .render = render.plain, .total = true },
    .{ .name = "exp", .sql = "EXP", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "sin", .sql = "SIN", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "cos", .sql = "COS", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "tan", .sql = "TAN", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "atan", .sql = "ATAN", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "degrees", .sql = "DEGREES", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "radians", .sql = "RADIANS", .min_args = 1, .max_args = 1, .render = render.plain, .total = true },
    .{ .name = "nullif", .sql = "NULLIF", .min_args = 2, .max_args = 2, .render = render.plain, .text = .args, .total = true },
    .{ .name = "ceil", .min_args = 1, .max_args = 1, .render = render.ceil, .total = true },
    .{ .name = "mod", .min_args = 2, .max_args = 2, .render = render.mod },
    .{ .name = "left", .sql = "LEFT", .min_args = 2, .max_args = 2, .render = render.counted, .text = .first, .total = true },
    .{ .name = "right", .sql = "RIGHT", .min_args = 2, .max_args = 2, .render = render.counted, .text = .first, .total = true },
    .{ .name = "repeat", .min_args = 2, .max_args = 2, .render = render.counted, .text = .first },
    .{ .name = "length", .descends = false, .total = true },
    .{ .name = "strlen", .descends = false, .total = true },
};

pub fn lookupPushable(name: []const u8) ?*const Pushable {
    const map = comptime blk: {
        var kvs: [pushable.len]struct { []const u8, usize } = undefined;
        for (pushable, 0..) |p, i| kvs[i] = .{ p.name, i };
        break :blk std.StaticStringMap(usize).initComptime(kvs);
    };
    const i = map.get(name) orelse return null;
    return &pushable[i];
}

const render = struct {
    fn none(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        _ = .{ arena, p, c, args, dialect, site };
        return null;
    }

    fn plain(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        _ = .{ c, dialect, site };
        const joined = try std.mem.join(arena, ", ", args);
        return try msgfmt.allocPrint(arena, "{s}({s})", .{ p.sql, joined });
    }

    /// NULL when any argument is, as the engine's `concat`: a CASE where the
    /// source's CONCAT skips NULLs.
    fn concat(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        const call = (try plain(arena, p, c, args, dialect, site)).?;
        if (dialect.concatNullable()) return call;
        var nulls = std.array_list.Managed(u8).init(arena);
        for (args, 0..) |a, i| {
            if (i > 0) try nulls.appendSlice(" OR ");
            try nulls.writer().print("{s} IS NULL", .{a});
        }
        return try msgfmt.allocPrint(arena, "CASE WHEN {s} THEN NULL ELSE {s} END", .{ nulls.items, call });
    }

    /// Whether a `by_server` function's form on `dialect` waits for the catalog's
    /// facts of the column it reads: whether the server holds it, and on SQL Server
    /// what the column's collation strips.
    fn byServer(dialect: Dialect) bool {
        return switch (dialect) {
            .sqlserver, .mysql => true,
            .postgres, .starrocks, .doris, .clickhouse => false,
        };
    }

    /// The engine's set stripped exactly (`Dialect.trimExpr`), on SQL Server and MySQL
    /// only where the facts say the server holds the form, and on SQL Server from the
    /// operand its collation strips no more from (`sqlserver.trimOperand`); where the
    /// source decides, its own `TRIM` as written.
    fn trim(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        _ = .{ p, c };
        if (site.own) return try dialect.ownTrimExpr(arena, args[0]);
        if (!byServer(dialect)) return try dialect.trimExpr(arena, args[0]);
        const f = site.facts orelse return null;
        if (!f.trims) return null;
        return switch (dialect) {
            .sqlserver => try dialect.trimExpr(arena, try mssql.trimOperand(arena, args[0], f.byte_order, f.wide)),
            .mysql, .postgres, .starrocks, .doris, .clickhouse => try dialect.trimExpr(arena, args[0]),
        };
    }

    fn ceil(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        _ = .{ p, c, site };
        return try msgfmt.allocPrint(arena, "{s}({s})", .{ dialect.ceilFn(), args[0] });
    }

    /// Takes the dividend's sign everywhere, matching the engine.
    fn mod(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        _ = .{ p, c, site };
        return try dialect.modExpr(arena, args[0], args[1]);
    }

    /// Only a literal count >= 0 is pushed: negative counts diverge across dialects.
    /// No `sql` spelling means the dialect's repeat function.
    fn counted(arena: std.mem.Allocator, p: *const Pushable, c: ast.Expr.Call, args: []const []const u8, dialect: Dialect, site: Site) error{OutOfMemory}!?[]const u8 {
        _ = site;
        if (c.args[1].* != .int_lit or c.args[1].int_lit < 0) return null;
        const f: []const u8 = if (p.sql.len > 0) p.sql else dialect.repeatFn();
        return try msgfmt.allocPrint(arena, "{s}({s}, {s})", .{ f, args[0], args[1] });
    }
};

test "translateExpr: equality with a string literal escapes quotes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit = try ast.mk(a, .{ .str_lit = "O'Brien" });
    const e = try bin(a, .eq, try fld(a, "b"), lit);
    const sql = (try translateExpr(a, e, .mysql, testSchema(), true)).?;
    try testing.expectEqualStrings("(`b` = 'O''Brien')", sql);
}

test "translateExpr: loose date text against a column of unknown type stays in the engine" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "2024-01-05T05:00:00+05:00", "2024-1-5", "2024-01-05 05:00Z", "2024-01-05 05:00:00.1234567" }) |s| {
        const lit = try ast.mk(a, .{ .str_lit = s });
        const e = try bin(a, .eq, try fld(a, "ts"), lit);
        try testing.expect((try translateExpr(a, e, .postgres, .{ .fields = &.{} }, false)) == null);
    }
    const iso = try ast.mk(a, .{ .str_lit = "2024-01-05 05:00:00" });
    const e = try bin(a, .eq, try fld(a, "ts"), iso);
    try testing.expectEqualStrings("(\"ts\" = '2024-01-05 05:00:00')", (try translateExpr(a, e, .postgres, .{ .fields = &.{} }, false)).?);
}

test "translateExpr: a date or timestamp outside years 1..9999 stays in the engine, against a known or unknown column (D3)" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{
        .{ .name = "d", .ty = types.Type.init(.date) },
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
    } };
    for ([_][2][]const u8{
        .{ "d", "-0001-01-01" },           .{ "d", "0000-12-31" },         .{ "d", "10000-01-01" },
        .{ "ts", "-0001-01-01 00:00:00" }, .{ "ts", "12345-01-01 00:00" }, .{ "x", "-0001-01-01" },
        .{ "x", "11000-01-01 00:00:00" },  .{ "x", "0000-12-31" },
    }) |c| {
        const lit = try ast.mk(a, .{ .str_lit = c[1] });
        inline for (.{ .postgres, .mysql }) |dialect| {
            try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, c[0]), lit), dialect, schema, false)) == null);
        }
    }
    for ([_]types.TypeKind{ .date, .timestamp }) |k| {
        const far = try ast.mk(a, .{ .str_lit = "-0001-01-01" });
        const cast = try ast.mk(a, .{ .cast = .{ .e = far, .ty = types.Type.init(k) } });
        try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, "x"), cast), .mysql, schema, false)) == null);
        far.* = .{ .str_lit = "2024-01-01" };
        try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, "x"), cast), .mysql, schema, false)) != null);
    }
    const ok = try ast.mk(a, .{ .str_lit = "0001-01-01" });
    try testing.expectEqualStrings("(\"d\" = '0001-01-01')", (try translateExpr(a, try bin(a, .eq, try fld(a, "d"), ok), .postgres, schema, false)).?);
}

test "translateExpr: a DATE against a TIMESTAMP is sent as the TIMESTAMP of its midnight, the pair the engine compares" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{
        .{ .name = "d", .ty = types.Type.init(.date) },
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
    } };
    const parser = @import("../../lang/sql_parser.zig");
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    for ([_]struct { Dialect, []const u8, []const u8 }{
        .{ .postgres, "ts >= DATE '2025-01-01'", "(\"ts\" >= CAST(CAST('2025-01-01' AS DATE) AS TIMESTAMP))" },
        .{ .postgres, "d = TIMESTAMP '2025-12-17 10:00:00'", "(CAST(\"d\" AS TIMESTAMP) = CAST('2025-12-17 10:00:00' AS TIMESTAMP))" },
        .{ .postgres, "DATE '2025-01-01' < ts", "(CAST(CAST('2025-01-01' AS DATE) AS TIMESTAMP) < \"ts\")" },
        .{ .postgres, "d < ts", "(CAST(\"d\" AS TIMESTAMP) < \"ts\")" },
        .{ .postgres, "ts IS NOT DISTINCT FROM d", "(\"ts\" IS NOT DISTINCT FROM CAST(\"d\" AS TIMESTAMP))" },
        .{ .mysql, "ts >= DATE '2025-01-01'", "(`ts` >= CAST(CAST('2025-01-01' AS DATE) AS DATETIME(6)))" },
        .{ .sqlserver, "ts >= DATE '2025-01-01'", "([ts] >= CAST('2024-12-31 23:59:59.999000' AS DATETIME2))" },
        .{ .postgres, "d >= DATE '2025-01-01'", "(\"d\" >= CAST('2025-01-01' AS DATE))" },
    }) |c| {
        errdefer std.debug.print("{s} on {s}\n", .{ c[1], @tagName(c[0]) });
        const e = try parser.parseExprStr(a, c[1], &diag);
        try testing.expectEqualStrings(c[2], (try translateExpr(a, e, c[0], schema, false)).?);
    }
}

test "translatePred on SQL Server: a date-time or time column meets a value as its declared type keeps the engine's rows, a legacy text column compares as its VARCHAR(MAX)" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const T = types.Type.init(.timestamp);
    const schema = types.Schema{ .fields = &.{
        .{ .name = "dt", .ty = T },
        .{ .name = "sdt", .ty = T },
        .{ .name = "d2", .ty = T },
        .{ .name = "d6", .ty = T },
        .{ .name = "dto", .ty = T },
        .{ .name = "t7", .ty = types.Type.init(.time) },
        .{ .name = "u", .ty = T },
        .{ .name = "txt", .ty = types.Type.init(.string) },
        .{ .name = "ntx", .ty = types.Type.init(.string) },
    } };
    var facts = Facts.init(a);
    try facts.put("dt", .{ .text = false, .declared = "datetime(8,23,3)" });
    try facts.put("sdt", .{ .text = false, .declared = "smalldatetime(4,16,0)" });
    try facts.put("d2", .{ .text = false, .declared = "datetime2(8,27,7)" });
    try facts.put("d6", .{ .text = false, .declared = "datetime2(8,26,6)" });
    try facts.put("dto", .{ .text = false, .declared = "datetimeoffset(10,34,7)" });
    try facts.put("t7", .{ .text = false, .declared = "time(5,16,7)" });
    try facts.put("txt", .{ .text = true, .byte_order = true, .pads = true, .collation = "Latin1_General_BIN", .declared = "text(16,0,0)" });
    try facts.put("ntx", .{ .text = true, .pads = true, .wide = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .declared = "ntext(16,0,0)" });
    const tick1 = "CAST(CAST('2024-01-01 00:00:00.003000' AS DATETIME2) AS DATETIME)";
    const at = "CAST('2024-01-01 00:00:00' AS DATETIME2)";
    const next = "CAST('2024-01-01 00:00:00.000001' AS DATETIME2)";
    const parser = @import("../../lang/sql_parser.zig");
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    for ([_]struct { []const u8, Need, ?[]const u8 }{
        .{ "dt <= TIMESTAMP '2024-01-01 00:00:00.003333'", .exact, "([dt] <= " ++ tick1 ++ ")" },
        .{ "dt <= '2024-01-01 00:00:00.003333'", .exact, "([dt] <= " ++ tick1 ++ ")" },
        .{ "TIMESTAMP '2024-01-01 00:00:00.003333' >= dt", .exact, "([dt] <= " ++ tick1 ++ ")" },
        .{ "dt = '2024-01-01 00:00:00.003333'", .superset, "([dt] = " ++ tick1 ++ ")" },
        .{ "dt >= DATE '2024-01-01'", .exact, "([dt] > CAST(CAST('2023-12-31 23:59:59.997000' AS DATETIME2) AS DATETIME))" },
        .{ "sdt < '2024-01-01 00:00:20'", .exact, "([sdt] < CAST('2024-01-01 00:00:20' AS DATETIME2))" },
        .{ "d2 = TIMESTAMP '2024-01-01 00:00:00'", .exact, "([d2] >= " ++ at ++ " AND [d2] < " ++ next ++ ")" },
        .{ "d2 <= '2024-01-01 00:00:00'", .exact, "([d2] < " ++ next ++ ")" },
        .{ "dto > TIMESTAMP '2024-01-01 00:00:00'", .exact, "([dto] >= " ++ next ++ ")" },
        .{ "d6 = TIMESTAMP '2024-01-01 00:00:00'", .exact, "([d6] = " ++ at ++ ")" },
        .{ "t7 <= TIME '00:00:00'", .exact, "([t7] < CAST('00:00:00.000001' AS TIME))" },
        .{ "u <= TIMESTAMP '2024-01-01 00:00:00'", .exact, null },
        .{ "u <= TIMESTAMP '2024-01-01 00:00:00'", .superset, "([u] < CAST('2024-01-01 00:00:00.001000' AS DATETIME2))" },
        .{ "u <> TIMESTAMP '2024-01-01 00:00:00'", .superset, null },
        .{ "dt < d2", .superset, null },
        .{ "dt < u", .superset, null },
        .{ "sdt < d6", .exact, "([sdt] < [d6])" },
        .{ "dt IS NOT DISTINCT FROM TIMESTAMP '2024-01-01 00:00:00'", .superset, null },
        .{ "dt <= '2024-01-01 00:00:00.003333'", .source, "([dt] <= '2024-01-01 00:00:00.003333')" },
        .{ "txt = 'a'", .superset, "(CAST([txt] AS VARCHAR(MAX)) = 'a')" },
        .{ "ntx <> 'a'", .subset, "(CAST([ntx] AS NVARCHAR(MAX)) <> 'a')" },
    }) |c| {
        errdefer std.debug.print("{s} at {s}\n", .{ c[0], @tagName(c[1]) });
        const e = try parser.parseExprStr(a, c[0], &diag);
        const got = try translatePred(a, e, .sqlserver, .{ .schema = schema, .check_fields = true, .facts = &facts, .need = c[1] });
        if (c[2]) |want| try testing.expectEqualStrings(want, got orelse return error.TestUnexpectedResult) else try testing.expect(got == null);
    }

    var wanted = false;
    const untyped = try parser.parseExprStr(a, "x = '2024-01-01 10:00:00'", &diag);
    try testing.expect((try translatePred(a, untyped, .sqlserver, .{ .need = .superset, .wants_facts = &wanted })) == null);
    try testing.expect(wanted);
    const text = try parser.parseExprStr(a, "x = 'abc'", &diag);
    try testing.expectEqualStrings("([x] = 'abc')", (try translatePred(a, text, .sqlserver, .{ .need = .superset })).?);
    try testing.expectEqualStrings("(`x` = '2024-01-01 10:00:00')", (try translatePred(a, untyped, .mysql, .{ .need = .superset })).?);
}

test "translateExpr: a gap compared with an INTERVAL, as expansion leaves it, descends with its constant bound moved, and stays in the engine over two columns" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
        .{ .name = "prev", .ty = types.Type.init(.timestamp) },
    } };
    const parser = @import("../../lang/sql_parser.zig");
    const expand = @import("../../lang/expand.zig");
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "SELECT ts FROM 'x' WHERE ts - TIMESTAMP '2025-01-01 00:00:00' < INTERVAL '1' DAY AND ts - prev > INTERVAL '30' MINUTE;", &diag);
    var msg: []const u8 = "";
    var at: ?ast.Pos = null;
    const out = try expand.expandProgramAt(a, prog, &.{}, &msg, &at, builtins.isBuiltin);
    var pred: ?*const ast.Expr = null;
    for (out.stmts[1].output.stages) |st| if (st.node == .filter) {
        pred = st.node.filter;
    };
    try testing.expectEqualStrings("(\"ts\" < CAST('2025-01-02 00:00:00' AS TIMESTAMP))", (try translatePred(a, pred.?, .postgres, .{ .schema = schema })).?);
    try testing.expect((try translatePred(a, pred.?, .postgres, .{ .schema = schema, .need = .exact })) == null);
}

test "translate: arithmetic on dates sent as written is DATE - DATE as the dialect's day count or nothing, and never descends as a filter" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{
        .{ .name = "d1", .ty = types.Type.init(.date) },
        .{ .name = "d2", .ty = types.Type.init(.date) },
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
        .{ .name = "t", .ty = types.Type.init(.time) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    const parser = @import("../../lang/sql_parser.zig");
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const src = struct {
        fn f(al: std.mem.Allocator, s: []const u8, dg: *parser.Diagnostic) !*const ast.Expr {
            return parser.parseExprStr(al, s, dg);
        }
    }.f;
    const sent = Opts{ .schema = schema, .need = .source };
    var typing = Typing.init(a, schema);
    const days = [_]struct { Dialect, ?[]const u8, ?[]const u8 }{
        .{ .postgres, "(\"d1\" - \"d2\")", "(((\"D1\" - \"d2\") * 2) > 30)" },
        .{ .mysql, "DATEDIFF(`d1`, `d2`)", "((DATEDIFF(`D1`, `d2`) * 2) > 30)" },
        .{ .sqlserver, null, null },
        .{ .starrocks, null, null },
        .{ .doris, null, null },
    };
    for (days) |c| {
        errdefer std.debug.print("{s}\n", .{@tagName(c[0])});
        const v = try translateValue(a, try src(a, "d1 - d2", &diag), c[0], sent);
        if (c[1]) |want| try testing.expectEqualStrings(want, v.?) else try testing.expect(v == null);
        const p = try translatePred(a, try src(a, "(D1 - d2) * 2 > 30", &diag), c[0], sent);
        if (c[2]) |want| try testing.expectEqualStrings(want, p.?) else try testing.expect(p == null);
        for ([_][]const u8{ "ts - ts", "d1 - 5", "n + d1", "-d1", "t - t", "d1 - ts", "CAST(x AS TIMESTAMP) - d2", "date_add('day', 1, x) - d1" }) |s| {
            errdefer std.debug.print("{s}\n", .{s});
            try testing.expect((try translateValue(a, try src(a, s, &diag), c[0], sent)) == null);
            try testing.expect(try datedArith(&typing, try src(a, s, &diag)));
        }
        try testing.expect((try translateValue(a, try src(a, "n - 1", &diag), c[0], sent)) != null);
        for ([_]Need{ .superset, .subset, .exact }) |need| try testing.expect((try translatePred(a, try src(a, "d1 - d2 > 30", &diag), c[0], .{ .schema = schema, .need = need })) == null);
    }
    try testing.expect(!try datedArith(&typing, try src(a, "n - 1 > 0 AND d1 > d2", &diag)));
    try testing.expect(!sentArith(try src(a, "d1 > d2 AND lower(x) = 'a'", &diag)));
    try testing.expect(sentArith(try src(a, "lower(x) = 'a' OR -n > 0", &diag)));
    try testing.expectEqualStrings("([d1] - [d2])", (try translateValue(a, try src(a, "d1 - d2", &diag), .sqlserver, .{ .need = .source })).?);
}

test "translateValue: a chain of 200 sums over a 500-column table types each node once and copies the columns once, the sum sent as written and a date at its end refused" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const fields = try a.alloc(types.Schema.Field, 500);
    for (fields, 0..) |*f, i| f.* = .{ .name = try std.fmt.allocPrint(a, "c{d}", .{i + 1}), .ty = types.Type.init(if (i == 499) .date else .int) };
    const schema = types.Schema{ .fields = fields };
    var e = try fld(a, "c1");
    var want: []const u8 = "\"c1\"";
    for (2..201) |i| {
        e = try bin(a, .add, e, try fld(a, try std.fmt.allocPrint(a, "c{d}", .{i})));
        want = try std.fmt.allocPrint(a, "({s} + \"c{d}\")", .{ want, i });
    }
    const dated_end = try bin(a, .sub, e, try fld(a, "c500"));
    const before = ar.queryCapacity();
    var typing = Typing.init(a, schema);
    const opts = Opts{ .schema = schema, .need = .source, .typing = &typing };
    try testing.expectEqualStrings(want, (try translateValue(a, e, .postgres, opts)).?);
    try testing.expect(!try datedArith(&typing, e));
    try testing.expect((try translateValue(a, dated_end, .mysql, opts)) == null);
    try testing.expect(try datedArith(&typing, dated_end));
    try testing.expect(ar.queryCapacity() - before < 4 << 20);
}

test "translateExpr: a fraction past the microsecond stays in the engine on every path (D4)" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "t", .ty = types.Type.init(.time) }} };
    for ([_][2][]const u8{ .{ "t", "12:00:00.1234567" }, .{ "x", "12:00:00.1234567" } }) |c| {
        const lit = try ast.mk(a, .{ .str_lit = c[1] });
        inline for (.{ .postgres, .mysql }) |dialect| {
            errdefer std.debug.print("{s} = '{s}'\n", .{ c[0], c[1] });
            try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, c[0]), lit), dialect, schema, false)) == null);
        }
    }
    for ([_]struct { types.TypeKind, []const u8 }{
        .{ .timestamp, "2024-01-05 23:59:59.9999999" },
        .{ .time, "23:59:59.9999999" },
        .{ .date, "2024-01-05 23:59:59.9999999" },
    }) |c| {
        const s = try ast.mk(a, .{ .str_lit = c[1] });
        const cast = try ast.mk(a, .{ .cast = .{ .e = s, .ty = types.Type.init(c[0]) } });
        try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, "x"), cast), .postgres, schema, false)) == null);
        s.* = .{ .str_lit = c[1][0 .. c[1].len - 1] };
        try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, "x"), cast), .postgres, schema, false)) != null);
    }
    const ok = try ast.mk(a, .{ .str_lit = "12:00:00.123456" });
    try testing.expectEqualStrings("(\"t\" = '12:00:00.123456')", (try translateExpr(a, try bin(a, .eq, try fld(a, "t"), ok), .postgres, schema, false)).?);
    try testing.expectEqualStrings("(\"x\" = '12:00:00.123456')", (try translateExpr(a, try bin(a, .eq, try fld(a, "x"), ok), .postgres, schema, false)).?);
}

test "translateExpr: concat stays NULL on a NULL argument in every dialect" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const z = try ast.mk(a, .{ .str_lit = "z" });
    const c = try callExpr(a, "concat", &.{ try fld(a, "b"), z });
    const e = try ast.mk(a, .{ .is_null = .{ .e = c, .negated = false } });
    try testing.expectEqualStrings("(CASE WHEN \"b\" IS NULL OR 'z' IS NULL THEN NULL ELSE CONCAT(\"b\", 'z') END IS NULL)", (try translateExpr(a, e, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("(CONCAT(`b`, 'z') IS NULL)", (try translateExpr(a, e, .mysql, testSchema(), true)).?);
}

test "translateValue: arithmetic, and a CASE's text guard, go as written only where the database decides" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const five = try ast.mk(a, .{ .int_lit = 5 });
    const sum = try ast.mk(a, .{ .binary = .{ .op = .add, .l = try fld(a, "amt"), .r = five } });
    try testing.expectEqualStrings("(\"amt\" + 5)", (try translateValue(a, sum, .postgres, .{ .need = .source })).?);
    try testing.expect((try translateValue(a, sum, .postgres, .{ .need = .exact })) == null);
    const neg = try ast.mk(a, .{ .unary = .{ .op = .neg, .e = sum } });
    try testing.expectEqualStrings("(-(`amt` + 5))", (try translateValue(a, neg, .mysql, .{ .need = .source })).?);
    const guard = try ast.mk(a, .{ .binary = .{ .op = .eq, .l = try fld(a, "region"), .r = try ast.mk(a, .{ .str_lit = "eu" }) } });
    const arms = try a.dupe(ast.MatchArm, &.{
        .{ .pats = &.{}, .guard = guard, .value = five, .is_default = false },
        .{ .pats = &.{}, .guard = null, .value = try ast.mk(a, .{ .int_lit = 0 }), .is_default = true },
    });
    const case = try ast.mk(a, .{ .match = .{ .subject = null, .arms = arms } });
    try testing.expectEqualStrings("(CASE WHEN (\"region\" = 'eu') THEN 5 ELSE 0 END)", (try translateValue(a, case, .postgres, .{ .need = .source })).?);
    try testing.expect((try translateValue(a, case, .postgres, .{ .need = .exact })) == null);
}

test "translateValue: where the database decides, a text function or a cast to text goes over a column of any type, the database converting it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sqlp = @import("../../lang/sql_parser.zig");
    const cases = [_]struct { src: []const u8, want: []const u8 }{
        .{ .src = "upper(note)", .want = "UPPER(\"note\")" },
        .{ .src = "CAST(id AS STRING)", .want = "CAST(\"id\" AS TEXT)" },
        .{ .src = "substr(note, 3, 2)", .want = "SUBSTRING(\"note\", 3, 2)" },
    };
    for (cases) |c| {
        var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sqlp.parseExprStr(a, c.src, &diag);
        try testing.expectEqualStrings(c.want, (try translateValue(a, e, .postgres, .{ .need = .source })).?);
        try testing.expect((try translateValue(a, e, .postgres, .{ .need = .exact })) == null);
    }
}

test "translateExpr: AND of comparisons, per-dialect quoting" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit5 = try ast.mk(a, .{ .int_lit = 5 });
    const lit9 = try ast.mk(a, .{ .int_lit = 9 });
    const e = try bin(a, .@"and", try bin(a, .ge, try fld(a, "a"), lit5), try bin(a, .lt, try fld(a, "c"), lit9));
    try testing.expectEqualStrings("((\"a\" >= 5) AND (\"c\" < 9))", (try translateExpr(a, e, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("(([a] >= 5) AND ([c] < 9))", (try translateExpr(a, e, .sqlserver, testSchema(), true)).?);
}

test "translateExpr: a decimal literal is sent with every digit it was written with, in every dialect" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { lit: ast.Expr.DecLit, want: []const u8 };
    const cases = [_]Case{
        .{ .lit = .{ .unscaled = 1000, .scale = 2 }, .want = "10.00" },
        .{ .lit = .{ .unscaled = 5, .scale = 1 }, .want = "0.5" },
        .{ .lit = .{ .unscaled = 5, .scale = 3 }, .want = "0.005" },
        .{ .lit = .{ .unscaled = 12345678901234567890123456789012345678, .scale = 10 }, .want = "1234567890123456789012345678.9012345678" },
    };
    for (cases) |c| for ([_]Dialect{ .postgres, .mysql, .sqlserver, .starrocks }) |d| {
        const lit = try ast.mk(a, .{ .dec_lit = c.lit });
        const got = (try translateExpr(a, try bin(a, .gt, try fld(a, "a"), lit), d, testSchema(), true)).?;
        try testing.expect(std.mem.endsWith(u8, got, try msgfmt.allocPrint(a, " > {s})", .{c.want})));
    };
}

test "translateExpr: a boolean value standing as a condition is compared to 1 on SQL Server and sent as is elsewhere; a condition used as a value stays in the engine there" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sch = types.Schema{ .fields = &.{
        .{ .name = "b", .ty = types.Type.init(.bool) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    const b = try fld(a, "b");
    const not_b = try ast.mk(a, .{ .unary = .{ .op = .not, .e = b } });
    const b_and = try bin(a, .@"and", b, try bin(a, .gt, try fld(a, "n"), try ast.mk(a, .{ .int_lit = 1 })));
    const b_eq_cond = try bin(a, .eq, b, try bin(a, .gt, try fld(a, "n"), try ast.mk(a, .{ .int_lit = 2 })));
    const Case = struct { e: *ast.Expr, d: Dialect, want: ?[]const u8 };
    const cases = [_]Case{
        .{ .e = b, .d = .sqlserver, .want = "([b] = 1)" },
        .{ .e = try fld(a, "untyped"), .d = .sqlserver, .want = "([untyped] = 1)" },
        .{ .e = not_b, .d = .sqlserver, .want = "(NOT (([b] = 1)))" },
        .{ .e = b_and, .d = .sqlserver, .want = "(([b] = 1) AND ([n] > 1))" },
        .{ .e = b_eq_cond, .d = .sqlserver, .want = null },
        .{ .e = b, .d = .postgres, .want = "\"b\"" },
        .{ .e = not_b, .d = .mysql, .want = "(NOT (`b`))" },
        .{ .e = b_and, .d = .starrocks, .want = "(`b` AND (`n` > 1))" },
        .{ .e = b_eq_cond, .d = .postgres, .want = "(\"b\" = (\"n\" > 2))" },
    };
    for (cases) |c| {
        errdefer std.debug.print("dialect {s}\n", .{@tagName(c.d)});
        const got = try translateExpr(a, c.e, c.d, sch, false);
        if (c.want) |w| try testing.expectEqualStrings(w, got.?) else try testing.expect(got == null);
    }
}

test "translateExpr: a quoted literal against a number or bool column is sent as that type's literal" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sch = types.Schema{ .fields = &.{
        .{ .name = "n", .ty = types.Type.init(.int) },
        .{ .name = "d", .ty = types.Type.decimal(10, 2) },
        .{ .name = "ok", .ty = types.Type.init(.bool) },
    } };
    const Case = struct { col: []const u8, op: ast.BinOp, lit: []const u8, d: Dialect, want: ?[]const u8 };
    const cases = [_]Case{
        .{ .col = "d", .op = .lt, .lit = " 100000.25 ", .d = .postgres, .want = "(\"d\" < 100000.25)" },
        .{ .col = "n", .op = .eq, .lit = "42", .d = .mysql, .want = "(`n` = 42)" },
        .{ .col = "n", .op = .eq, .lit = "1.5", .d = .postgres, .want = null },
        .{ .col = "d", .op = .eq, .lit = "1,5", .d = .postgres, .want = null },
        .{ .col = "ok", .op = .eq, .lit = "yes", .d = .postgres, .want = "(\"ok\" = TRUE)" },
        .{ .col = "ok", .op = .ne, .lit = "f", .d = .sqlserver, .want = "([ok] <> 0)" },
    };
    for (cases) |c| {
        const lit = try ast.mk(a, .{ .str_lit = c.lit });
        const got = try translateExpr(a, try bin(a, c.op, try fld(a, c.col), lit), c.d, sch, true);
        if (c.want) |w| try testing.expectEqualStrings(w, got.?) else try testing.expect(got == null);
    }
    const five = try ast.mk(a, .{ .str_lit = "5" });
    const cast = try ast.mk(a, .{ .cast = .{ .e = try intLit(a, 7), .ty = types.Type.decimal(10, 2) } });
    const untyped = try bin(a, .lt, cast, five);
    try testing.expect((try translateExpr(a, untyped, .mysql, .{ .fields = &.{} }, false)) == null);
    try testing.expect(std.mem.endsWith(u8, (try translateExpr(a, untyped, .postgres, .{ .fields = &.{} }, false)).?, " < '5')"));
}

test "translateExpr: IS [NOT] DISTINCT FROM is native on postgres, `<=>` on the MySQL family, engine-side on sqlserver" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit = try ast.mk(a, .{ .int_lit = 5 });
    const nd = try bin(a, .not_distinct, try fld(a, "a"), lit);
    const d = try bin(a, .distinct, try fld(a, "a"), lit);
    try testing.expectEqualStrings("(\"a\" IS NOT DISTINCT FROM 5)", (try translateExpr(a, nd, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("(\"a\" IS DISTINCT FROM 5)", (try translateExpr(a, d, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("(`a` <=> 5)", (try translateExpr(a, nd, .mysql, testSchema(), true)).?);
    try testing.expectEqualStrings("(NOT (`a` <=> 5))", (try translateExpr(a, d, .starrocks, testSchema(), true)).?);
    try testing.expect((try translateExpr(a, d, .sqlserver, testSchema(), true)) == null);
}

test "translateExpr: is not null" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const e = try ast.mk(a, .{ .is_null = .{ .e = try fld(a, "a"), .negated = true } });
    try testing.expectEqualStrings("(`a` IS NOT NULL)", (try translateExpr(a, e, .mysql, testSchema(), true)).?);
}

test "translateExpr: a field the schema does not have is not pushed" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit = try ast.mk(a, .{ .int_lit = 1 });
    try testing.expect((try translateExpr(a, try bin(a, .eq, try fld(a, "zzz"), lit), .mysql, testSchema(), true)) == null);
}

test "translateExpr: bitwise operators are never pushed down" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const four = try ast.mk(a, .{ .int_lit = 4 });

    const masked = try bin(a, .bit_and, try fld(a, "a"), four);
    const pred = try bin(a, .eq, masked, four);
    for ([_]Dialect{ .mysql, .postgres, .sqlserver }) |d| {
        try testing.expect((try translateExpr(a, pred, d, testSchema(), true)) == null);
        try testing.expect((try translateExpr(a, masked, d, testSchema(), true)) == null);
    }
    for ([_]ast.BinOp{ .bit_or, .bit_xor, .shl, .shr }) |op| {
        try testing.expect((try translateExpr(a, try bin(a, op, try fld(a, "a"), four), .mysql, testSchema(), true)) == null);
    }
    const notx = try ast.mk(a, .{ .unary = .{ .op = .bit_not, .e = try fld(a, "a") } });
    try testing.expect((try translateExpr(a, notx, .mysql, testSchema(), true)) == null);
}

test "translateExpr: NOT over an OR with a bool literal" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lit1 = try ast.mk(a, .{ .int_lit = 1 });
    const f = try ast.mk(a, .{ .bool_lit = false });
    const or_e = try bin(a, .@"or", try bin(a, .gt, try fld(a, "a"), lit1), f);
    const not_e = try ast.mk(a, .{ .unary = .{ .op = .not, .e = or_e } });
    try testing.expectEqualStrings("(NOT ((`a` > 1)))", (try translateExpr(a, not_e, .mysql, testSchema(), true)).?);
}

test "translateExpr: extended constructs (is empty, CASE, CAST, functions)" {
    var arn = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arn.deinit();
    const a = arn.allocator();
    const sqlp = @import("../../lang/sql_parser.zig");

    const cases = [_]struct { src: []const u8, want: ?[]const u8, d: Dialect = .sqlserver }{
        .{ .src = "status IS EMPTY", .want = "([status] IS NULL OR ([status] = ''))" },
        .{ .src = "status IS EMPTY", .want = "(`status` IS NULL OR (`status` = ''))", .d = .mysql },
        .{ .src = "status IS NULL", .want = "(`status` IS NULL)", .d = .mysql },
        .{ .src = "status IS NOT EMPTY", .want = null },
        .{ .src = "IF(v > 1, 'a', 'b')", .want = "(CASE WHEN ([v] > 1) THEN 'a' ELSE 'b' END)" },
        .{ .src = "CASE status WHEN 'x', 'y' THEN 1 ELSE 0 END", .want = null },
        .{ .src = "CASE v WHEN 1 THEN 1 ELSE 0 END > 0", .want = "((CASE [v] WHEN 1 THEN 1 ELSE 0 END) > 0)" },
        .{ .src = "CAST(v AS INT) > 5", .want = null },
        .{ .src = "CAST(v AS INT) > 5", .want = null, .d = .mysql },
        .{ .src = "CAST(5 AS INT) > 1", .want = "(1=1)" },
        .{ .src = "CAST(v AS STRING) = 'x'", .want = null },
        .{ .src = "lower(status) = 'ok'", .want = null },
        .{ .src = "length(status) > 2", .want = null },
        .{ .src = "length(status) > 2", .want = null, .d = .mysql },
        .{ .src = "strpos(status, 'a') = 2", .want = null },
        .{ .src = "trim(status) = 'x'", .want = null },
        .{ .src = "substr(status, 1, 2) = 'AB'", .want = null },
        .{ .src = "coalesce(status, 'n') = 'n'", .want = "(COALESCE([status], 'n') = 'n')" },
        .{ .src = "contains(status, 'ab')", .want = "([status] LIKE '%ab%')" },
        .{ .src = "starts_with(status, 'CT2')", .want = "([status] LIKE 'CT2%')" },
        .{ .src = "status LIKE 'a%'", .want = "([status] LIKE 'a%')" },
        .{ .src = "contains(status, '10%')", .want = null },
        .{ .src = "status LIKE 'a_b'", .want = null },
        .{ .src = "contains(status, '[x]')", .want = "([status] LIKE '%[[]x]%')" },
        .{ .src = "contains(status, '[x]')", .want = "(`status` LIKE '%[x]%')", .d = .mysql },
        .{ .src = "substr(status, 2, 2) = 'AB'", .want = null },
        .{ .src = "status >= 'B'", .want = null },
        .{ .src = "status <> 'x'", .want = null },
        .{ .src = "NOT (status = 'x')", .want = null },
        .{ .src = "status >= 'B' AND v > 1", .want = "([v] > 1)" },
        .{ .src = "status = '\u{e9}'", .want = null },
        .{ .src = "status = 'a\\b'", .want = null, .d = .mysql },
        .{ .src = "now() > v", .want = null },
        .{ .src = "v + 1 > 2", .want = null },
        .{ .src = "ok = TRUE", .want = "([ok] = 1)" },
        .{ .src = "ok = FALSE", .want = "(`ok` = FALSE)", .d = .mysql },
        .{ .src = "v > 1 OR TRUE", .want = "(1=1)" },
    };
    for (cases) |tc| {
        var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sqlp.parseExprStr(a, tc.src, &diag);
        const got = try translateExpr(a, e, tc.d, .{ .fields = &.{} }, false);
        if (tc.want) |w| {
            std.testing.expectEqualStrings(w, got orelse "<null>") catch |err| {
                std.debug.print("case: {s}\n", .{tc.src});
                return err;
            };
        } else if (got) |g| {
            std.debug.print("case {s}: want null, got {s}\n", .{ tc.src, g });
            return error.TestUnexpectedResult;
        }
    }
}

test "translateCall: same-name numeric builtins render identically everywhere" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const abs_e = try callExpr(a, "abs", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("ABS([a])", (try translateExpr(a, abs_e, .sqlserver, testSchema(), true)).?);
    try testing.expectEqualStrings("ABS(\"a\")", (try translateExpr(a, abs_e, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("ABS(`a`)", (try translateExpr(a, abs_e, .mysql, testSchema(), true)).?);

    const floor_e = try callExpr(a, "floor", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("FLOOR([a])", (try translateExpr(a, floor_e, .sqlserver, testSchema(), true)).?);
    const sqrt_e = try callExpr(a, "sqrt", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("SQRT(`a`)", (try translateExpr(a, sqrt_e, .mysql, testSchema(), true)).?);
    const sign_e = try callExpr(a, "sign", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("SIGN(\"a\")", (try translateExpr(a, sign_e, .postgres, testSchema(), true)).?);
    const rev_e = try callExpr(a, "reverse", &[_]*ast.Expr{try fld(a, "b")});
    try testing.expectEqualStrings("REVERSE([b])", (try translateExpr(a, rev_e, .sqlserver, testSchema(), true)).?);
    const pow_e = try callExpr(a, "power", &[_]*ast.Expr{ try fld(a, "a"), try intLit(a, 2) });
    try testing.expectEqualStrings("POWER([a], 2)", (try translateExpr(a, pow_e, .sqlserver, testSchema(), true)).?);
    const exp_e = try callExpr(a, "exp", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("EXP(\"a\")", (try translateExpr(a, exp_e, .postgres, testSchema(), true)).?);
    const rad_e = try callExpr(a, "radians", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("RADIANS(`a`)", (try translateExpr(a, rad_e, .mysql, testSchema(), true)).?);
    const ln_e = try callExpr(a, "ln", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expect((try translateExpr(a, ln_e, .postgres, testSchema(), true)) == null);
    const nif_e = try callExpr(a, "nullif", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "x") });
    try testing.expectEqualStrings("NULLIF(`b`, 'x')", (try translateExpr(a, nif_e, .mysql, testSchema(), true)).?);

    const bad = try callExpr(a, "abs", &[_]*ast.Expr{ try fld(a, "a"), try intLit(a, 1) });
    try testing.expect((try translateExpr(a, bad, .mysql, testSchema(), true)) == null);
}

test "translateCall: trim strips the engine's space, tab, CR and LF on each dialect, where the server and the column's collation let it, else stays" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const e = try bin(a, .eq, try callExpr(a, "trim", &[_]*ast.Expr{try fld(a, "b")}), try strLit(a, "x"));
    const opts = Opts{ .schema = testSchema(), .check_fields = true };
    try testing.expectEqualStrings("(BTRIM(\"b\", E' \\t\\r\\n') = 'x')", (try translatePred(a, e, .postgres, opts)).?);
    for ([_]Dialect{ .starrocks, .doris }) |d| try testing.expectEqualStrings("(REGEXP_REPLACE(`b`, '\\\\A[ \\t\\r\\n]+|[ \\t\\r\\n]+\\\\z', '') = 'x')", (try translatePred(a, e, d, opts)).?);

    for ([_]Dialect{ .mysql, .sqlserver }) |d| {
        var wants = false;
        var asked = opts;
        asked.wants_facts = &wants;
        try testing.expect((try translatePred(a, e, d, asked)) == null);
        try testing.expect(wants);
        var old = Facts.init(a);
        try old.put("b", .{ .text = true, .collation = "SQL_Latin1_General_CP1_CI_AS" });
        var with_old = opts;
        with_old.facts = &old;
        try testing.expect((try translatePred(a, e, d, with_old)) == null);
    }

    const cases = [_]struct { d: Dialect, f: ColFacts, want: []const u8 }{
        .{ .d = .mysql, .f = .{ .text = true, .trims = true }, .want = "(REGEXP_REPLACE(`b`, '\\\\A[ \\t\\r\\n]+|(?<![ \\t\\r\\n])[ \\t\\r\\n]++\\\\z', '') = 'x')" },
        .{ .d = .sqlserver, .f = .{ .text = true, .byte_order = true, .collation = "Latin1_General_BIN", .trims = true }, .want = "(TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM [b]) = 'x')" },
        .{ .d = .sqlserver, .f = .{ .text = true, .wide = true, .collation = "Latin1_General_CI_AS", .trims = true }, .want = "(TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM [b] COLLATE Latin1_General_BIN2) = 'x')" },
        .{ .d = .sqlserver, .f = .{ .text = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .trims = true }, .want = "(TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM CAST([b] AS NVARCHAR(MAX)) COLLATE Latin1_General_BIN2) = 'x')" },
        .{ .d = .sqlserver, .f = .{ .text = true, .collation = "Latin1_General_CI_AS", .declared = "text(16,0,0)", .trims = true }, .want = "(TRIM(CHAR(32) + CHAR(9) + CHAR(13) + CHAR(10) FROM CAST(CAST([b] AS VARCHAR(MAX)) AS NVARCHAR(MAX)) COLLATE Latin1_General_BIN2) = 'x')" },
    };
    for (cases) |c| {
        var facts = Facts.init(a);
        try facts.put("b", c.f);
        var with = opts;
        with.facts = &facts;
        try testing.expectEqualStrings(c.want, (try translatePred(a, e, c.d, with)).?);
    }

    var sent = opts;
    sent.need = .source;
    try testing.expectEqualStrings("(LTRIM(RTRIM([b])) = 'x')", (try translatePred(a, e, .sqlserver, sent)).?);
    try testing.expectEqualStrings("(TRIM(`b`) = 'x')", (try translatePred(a, e, .mysql, sent)).?);
}

test "translatePred: ilike descends as a superset where the column's fold covers the pattern's letters, in each dialect's case-insensitive form, and its NOT stays" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ascii = try callExpr(a, "ilike", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "ab%") });
    const wide = try callExpr(a, "ilike", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "á%") });
    const opts = Opts{ .schema = testSchema(), .check_fields = true };
    for ([_]Dialect{ .postgres, .mysql, .sqlserver, .starrocks, .doris }) |d| {
        var wants = false;
        var asked = opts;
        asked.wants_facts = &wants;
        try testing.expect((try translatePred(a, ascii, d, asked)) == null);
        try testing.expect(wants);
    }
    const Case = struct { d: Dialect, f: ColFacts, e: *ast.Expr, want: ?[]const u8 };
    for ([_]Case{
        .{ .d = .postgres, .f = .{ .text = true, .fold = .all }, .e = wide, .want = "(\"b\" ILIKE 'á%')" },
        .{ .d = .postgres, .f = .{ .text = true, .fold = .ascii }, .e = ascii, .want = "(\"b\" ILIKE 'ab%')" },
        .{ .d = .postgres, .f = .{ .text = true, .fold = .ascii }, .e = wide, .want = null },
        .{ .d = .postgres, .f = .{ .text = true, .fold = .none }, .e = ascii, .want = null },
        .{ .d = .mysql, .f = .{ .text = true, .fold = .all, .collation = "utf8mb4_0900_ai_ci" }, .e = wide, .want = "(`b` LIKE 'á%')" },
        .{ .d = .mysql, .f = .{ .text = true, .fold = .all, .collation = "utf8mb4_bin" }, .e = wide, .want = "(LOWER(`b`) LIKE LOWER('á%'))" },
        .{ .d = .mysql, .f = .{ .text = true, .fold = .ascii, .collation = "latin1_swedish_ci" }, .e = wide, .want = null },
        .{ .d = .sqlserver, .f = .{ .text = true, .fold = .ascii, .collation = "SQL_Latin1_General_CP1_CI_AS" }, .e = ascii, .want = "([b] LIKE 'ab%')" },
        .{ .d = .sqlserver, .f = .{ .text = true, .fold = .ascii, .collation = "Latin1_General_BIN2" }, .e = ascii, .want = "(LOWER([b]) LIKE LOWER('ab%'))" },
        .{ .d = .sqlserver, .f = .{ .text = true, .fold = .ascii, .collation = "Latin1_General_CI_AS" }, .e = wide, .want = null },
        .{ .d = .starrocks, .f = .{ .text = true }, .e = ascii, .want = null },
    }) |c| {
        var facts = Facts.init(a);
        try facts.put("b", c.f);
        var with = opts;
        with.facts = &facts;
        const got = try translatePred(a, c.e, c.d, with);
        if (c.want) |w| try testing.expectEqualStrings(w, got.?) else try testing.expect(got == null);
        try testing.expect((try translatePred(a, try ast.mk(a, .{ .unary = .{ .op = .not, .e = c.e } }), c.d, with)) == null);
    }
    var facts = Facts.init(a);
    try facts.put("b", .{ .text = true, .fold = .all });
    var with = opts;
    with.facts = &facts;
    const under = try callExpr(a, "ilike", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "a_c") });
    try testing.expect((try translatePred(a, under, .postgres, with)) == null);
    var sent = opts;
    sent.need = .source;
    try testing.expectEqualStrings("(\"b\" ILIKE 'á%')", (try translatePred(a, wide, .postgres, sent)).?);
    try testing.expectEqualStrings("(LOWER(`b`) LIKE LOWER('á%'))", (try translatePred(a, wide, .mysql, sent)).?);
}

test "translateCall: ceil is CEILING on sqlserver, CEIL elsewhere" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const e = try callExpr(a, "ceil", &[_]*ast.Expr{try fld(a, "a")});
    try testing.expectEqualStrings("CEILING([a])", (try translateExpr(a, e, .sqlserver, testSchema(), true)).?);
    try testing.expectEqualStrings("CEIL(\"a\")", (try translateExpr(a, e, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("CEIL(`a`)", (try translateExpr(a, e, .mysql, testSchema(), true)).?);
}

test "translateCall: mod is the % operator on sqlserver, MOD elsewhere" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const e = try callExpr(a, "mod", &[_]*ast.Expr{ try fld(a, "a"), try intLit(a, 3) });
    try testing.expectEqualStrings("([a] % 3)", (try translateExpr(a, e, .sqlserver, testSchema(), true)).?);
    try testing.expectEqualStrings("MOD(\"a\", 3)", (try translateExpr(a, e, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("MOD(`a`, 3)", (try translateExpr(a, e, .mysql, testSchema(), true)).?);

    const cmp = try bin(a, .eq, e, try intLit(a, 0));
    try testing.expectEqualStrings("(([a] % 3) = 0)", (try translateExpr(a, cmp, .sqlserver, testSchema(), true)).?);
}

test "translateCall: strpos and length stay in the engine, where the sources disagree on what they count" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]Dialect{ .postgres, .mysql, .sqlserver }) |d| {
        const sp = try callExpr(a, "strpos", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "x") });
        try testing.expect((try translateExpr(a, sp, d, testSchema(), true)) == null);
        const ln = try callExpr(a, "length", &[_]*ast.Expr{try fld(a, "b")});
        try testing.expect((try translateExpr(a, ln, d, testSchema(), true)) == null);
    }
}

test "translateCall: repeat is REPLICATE on sqlserver; left/right are portable" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const rep = try callExpr(a, "repeat", &[_]*ast.Expr{ try fld(a, "b"), try intLit(a, 3) });
    try testing.expectEqualStrings("REPLICATE([b], 3)", (try translateExpr(a, rep, .sqlserver, testSchema(), true)).?);
    try testing.expectEqualStrings("REPEAT(\"b\", 3)", (try translateExpr(a, rep, .postgres, testSchema(), true)).?);
    try testing.expectEqualStrings("REPEAT(`b`, 3)", (try translateExpr(a, rep, .mysql, testSchema(), true)).?);

    const lf = try callExpr(a, "left", &[_]*ast.Expr{ try fld(a, "b"), try intLit(a, 2) });
    try testing.expectEqualStrings("LEFT([b], 2)", (try translateExpr(a, lf, .sqlserver, testSchema(), true)).?);
    const rt = try callExpr(a, "right", &[_]*ast.Expr{ try fld(a, "b"), try intLit(a, 2) });
    try testing.expectEqualStrings("RIGHT(`b`, 2)", (try translateExpr(a, rt, .mysql, testSchema(), true)).?);

    const neg = try callExpr(a, "left", &[_]*ast.Expr{ try fld(a, "b"), try intLit(a, -2) });
    try testing.expect((try translateExpr(a, neg, .postgres, testSchema(), true)) == null);
    const dyn = try callExpr(a, "repeat", &[_]*ast.Expr{ try fld(a, "b"), try fld(a, "a") });
    try testing.expect((try translateExpr(a, dyn, .postgres, testSchema(), true)) == null);
}

test "translateCall: excluded builtins fall back to the engine" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const round_e = try callExpr(a, "round", &[_]*ast.Expr{try fld(a, "a")});
    const greatest_e = try callExpr(a, "greatest", &[_]*ast.Expr{ try fld(a, "a"), try fld(a, "c") });
    const lpad_e = try callExpr(a, "lpad", &[_]*ast.Expr{ try fld(a, "b"), try intLit(a, 4), try strLit(a, "0") });
    const split_e = try callExpr(a, "split_part", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, ","), try intLit(a, 1) });
    const trim_set = try callExpr(a, "trim", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "x") });
    const ltrim_e = try callExpr(a, "ltrim", &[_]*ast.Expr{try fld(a, "b")});
    const rtrim_e = try callExpr(a, "rtrim", &[_]*ast.Expr{ try fld(a, "b"), try strLit(a, "x") });
    const excluded = [_]*ast.Expr{ round_e, greatest_e, lpad_e, split_e, trim_set, ltrim_e, rtrim_e };
    for (excluded) |e| {
        try testing.expect((try translateExpr(a, e, .postgres, testSchema(), true)) == null);
        try testing.expect((try translateExpr(a, e, .mysql, testSchema(), true)) == null);
        try testing.expect((try translateExpr(a, e, .sqlserver, testSchema(), true)) == null);
    }

    const cmp = try bin(a, .gt, round_e, try intLit(a, 1));
    try testing.expect((try translateExpr(a, cmp, .postgres, testSchema(), true)) == null);
}

test "translateCall: every pushable name is an engine builtin" {
    for (pushable) |p| {
        if (builtins.lookup(p.name) == null) {
            std.debug.print("pushdown table names `{s}`, which is not a builtin\n", .{p.name});
            return error.TestUnexpectedResult;
        }
    }
}

test "translateExpr: a safe (TRY_) cast is never pushed" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const from_text = try ast.mk(a, .{ .cast = .{ .e = try fld(a, "b"), .ty = types.Type.init(.int) } });
    try testing.expect((try translateExpr(a, from_text, .mysql, testSchema(), true)) == null);

    const plain = try ast.mk(a, .{ .cast = .{ .e = try fld(a, "a"), .ty = types.Type.init(.int) } });
    try testing.expectEqualStrings("CAST(`a` AS SIGNED)", (try translateExpr(a, plain, .mysql, testSchema(), true)).?);

    const safe = try ast.mk(a, .{ .cast = .{ .e = try fld(a, "a"), .ty = types.Type.init(.int), .safe = true } });
    try testing.expect((try translateExpr(a, safe, .mysql, testSchema(), true)) == null);
    try testing.expect((try translateExpr(a, safe, .postgres, testSchema(), true)) == null);
    try testing.expect((try translateExpr(a, safe, .sqlserver, testSchema(), true)) == null);
}

test "text comparisons against the column's collation: exact where it compares bytes, widened where it pads, refused where it folds" {
    var arn = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arn.deinit();
    const a = arn.allocator();
    const sqlp = @import("../../lang/sql_parser.zig");

    var facts = Facts.init(a);
    try facts.put("d", .{ .text = true, .byte_order = true, .pads = true });
    try facts.put("ci", .{ .text = true, .byte_order = false, .pads = true });
    try facts.put("c", .{ .text = true, .byte_order = true, .pads = false });
    try facts.put("n", .{ .text = false });

    const cases = [_]struct { src: []const u8, need: Need, want: ?[]const u8, d: Dialect = .sqlserver }{
        .{ .src = "d >= '20240105'", .need = .superset, .want = "([d] >= '20240105' OR [d] LIKE '20240105%')" },
        .{ .src = "d > '000123'", .need = .superset, .want = "([d] >= '000123' OR [d] LIKE '000123%')" },
        .{ .src = "d < 'Z'", .need = .superset, .want = "([d] <= 'Z')" },
        .{ .src = "d = '01'", .need = .superset, .want = "([d] = '01')" },
        .{ .src = "d = '01'", .need = .exact, .want = "([d] = '01' AND DATALENGTH([d]) = 2)" },
        .{ .src = "d > '000123'", .need = .exact, .want = "([d] > '000123' OR ([d] LIKE '000123%' AND DATALENGTH([d]) > 6))" },
        .{ .src = "d < '2024'", .need = .exact, .want = "(NOT ([d] >= '2024' OR [d] LIKE '2024%'))" },
        .{ .src = "NOT (d = 'x')", .need = .superset, .want = "(NOT (([d] = 'x' AND DATALENGTH([d]) = 1)))" },
        .{ .src = "d >= 'a b'", .need = .superset, .want = "([d] >= 'a b' OR [d] LIKE 'a b%')" },
        .{ .src = "d >= '10%'", .need = .superset, .want = "([d] >= '10%' OR [d] LIKE '10[%]%')" },
        .{ .src = "d = 'x '", .need = .exact, .want = "([d] = 'x ' AND DATALENGTH([d]) = 2)" },
        .{ .src = "d <> ' '", .need = .exact, .want = "(NOT ([d] = ' ' AND DATALENGTH([d]) = 1))" },
        .{ .src = "d >= 'x '", .need = .exact, .want = null },
        .{ .src = "d = 'x '", .need = .exact, .want = null, .d = .mysql },
        .{ .src = "ci = 'x'", .need = .superset, .want = "([ci] = 'x')" },
        .{ .src = "ci = 'x'", .need = .exact, .want = null },
        .{ .src = "nullif(ci, 'z') = 'x'", .need = .exact, .want = null },
        .{ .src = "coalesce(ci, 'z') = 'x'", .need = .exact, .want = null },
        .{ .src = "nullif(n, 0) = 1", .need = .exact, .want = "(NULLIF([n], 0) = 1)" },
        .{ .src = "ci >= 'B'", .need = .superset, .want = null },
        .{ .src = "ci <> 'x'", .need = .superset, .want = null },
        .{ .src = "ci LIKE 'a%'", .need = .superset, .want = "([ci] LIKE 'a%')" },
        .{ .src = "ci LIKE 'a%'", .need = .exact, .want = null },
        .{ .src = "c >= 'b'", .need = .exact, .want = "(\"c\" >= 'b')", .d = .postgres },
        .{ .src = "c <> 'b'", .need = .exact, .want = "(\"c\" <> 'b')", .d = .postgres },
        .{ .src = "d = 'x'", .need = .exact, .want = null, .d = .postgres },
        .{ .src = "n >= '2024-01-01'", .need = .exact, .want = "([n] >= '2024-01-01')" },
        .{ .src = "d = '01'", .need = .exact, .want = "(`d` = '01' AND LENGTH(`d`) = 2)", .d = .mysql },
    };
    for (cases) |tc| {
        var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sqlp.parseExprStr(a, tc.src, &diag);
        const got = try translatePred(a, e, tc.d, .{ .facts = &facts, .need = tc.need });
        if (tc.want) |w| {
            std.testing.expectEqualStrings(w, got orelse "<null>") catch |err| {
                std.debug.print("case: {s}\n", .{tc.src});
                return err;
            };
        } else if (got) |g| {
            std.debug.print("case {s}: want null, got {s}\n", .{ tc.src, g });
            return error.TestUnexpectedResult;
        }
    }

    var wants = false;
    var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try sqlp.parseExprStr(a, "x >= 'B'", &diag);
    try std.testing.expect((try translatePred(a, e, .sqlserver, .{ .wants_facts = &wants })) == null);
    try std.testing.expect(wants);
}

test "translateExpr: a cast to text is sent only over text, as other values print differently at each source" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sqlp = @import("../../lang/sql_parser.zig");
    const fields = [_]types.Schema.Field{
        .{ .name = "s", .ty = types.Type.init(.string) },
        .{ .name = "b", .ty = types.Type.init(.bool) },
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
        .{ .name = "f", .ty = types.Type.init(.float) },
    };
    const cases = [_]struct { src: []const u8, sent: bool }{
        .{ .src = "CAST(s AS STRING) = 'x'", .sent = true },
        .{ .src = "CAST('a' AS STRING) = 'x'", .sent = true },
        .{ .src = "CAST(b AS STRING) = 'true'", .sent = false },
        .{ .src = "CAST(ts AS STRING) = '2024-01-05 05:00:00'", .sent = false },
        .{ .src = "CAST(f AS STRING) = '100000000000000000000'", .sent = false },
    };
    for (cases) |c| {
        var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sqlp.parseExprStr(a, c.src, &diag);
        const got = try translateExpr(a, e, .sqlserver, .{ .fields = &fields }, false);
        try std.testing.expectEqual(c.sent, got != null);
    }
}

test "a text function descends only over arguments the source holds as text, as it would convert anything else its own way" {
    var arn = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arn.deinit();
    const a = arn.allocator();
    const sqlp = @import("../../lang/sql_parser.zig");
    const schema = types.Schema{ .fields = &.{
        .{ .name = "created_at", .ty = types.Type.init(.timestamp) },
        .{ .name = "flag", .ty = types.Type.init(.bool) },
        .{ .name = "n", .ty = types.Type.init(.int) },
        .{ .name = "b", .ty = types.Type.init(.string) },
    } };
    const refused = [_][]const u8{
        "left(created_at, 4) = '2024'",
        "concat(flag, '') = 'true'",
        "upper(n) = '5'",
        "lower(trim(created_at)) = 'x'",
    };
    for (refused) |src| for ([_]Dialect{ .sqlserver, .postgres, .mysql }) |d| {
        var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sqlp.parseExprStr(a, src, &diag);
        const got = try translatePred(a, e, d, .{ .schema = schema, .check_fields = true, .need = .superset });
        if (got) |g| {
            std.debug.print("case: {s} on {s} gave {s}\n", .{ src, @tagName(d), g });
            return error.TestUnexpectedResult;
        }
    };
    var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const ok = try sqlp.parseExprStr(a, "lower(trim(b)) = 'x'", &diag);
    try testing.expectEqualStrings("(LOWER(BTRIM(\"b\", E' \\t\\r\\n')) = 'x')", (try translatePred(a, ok, .postgres, .{ .schema = schema, .check_fields = true, .need = .superset })).?);

    const untyped = try sqlp.parseExprStr(a, "lower(status) = 'ok'", &diag);
    var wants = false;
    try testing.expect((try translatePred(a, untyped, .sqlserver, .{ .wants_facts = &wants })) == null);
    try testing.expect(wants);
    var facts = Facts.init(a);
    try facts.put("status", .{ .text = true });
    try testing.expectEqualStrings("(LOWER([status]) = 'ok')", (try translatePred(a, untyped, .sqlserver, .{ .facts = &facts })).?);
}
