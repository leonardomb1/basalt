//! A join between tables of one SQL connection, sent to that source as one query
//! (`plan/joinpush.zig` decides where): each side a derived table carrying its own
//! WHERE, joined `INNER` or `LEFT` in the order the engine joins them, and each
//! output column named as the engine join names it (`render`).
//!
//! The answer must be the engine's, and it rests on the keys. The engine matches two
//! keys by value: any two numbers numerically, two texts byte for byte, a null never.
//! A key pair descends only where the source matches those same pairs (`keyPair`):
//! - an integer or decimal with an integer or decimal, which every source compares
//!   numerically too, but on SQL Server a `money` beside an integer wider than it
//!   holds, which the source converts to money and fails on (`numberPair`); a float
//!   with an integer, and a float with a float on PostgreSQL of its declared width,
//!   on SQL Server of any (`floatPair`: the engine reads a PostgreSQL float as the
//!   text the source prints, which a wider type the source compares by does not
//!   hold, where SQL Server sends a float's stored bits and widens a `real` exactly,
//!   as the engine does);
//! - a date with a date, a timestamp with a timestamp (every session runs in UTC, so
//!   a `timestamptz` and a `timestamp`, or a `TIMESTAMP` and a `DATETIME`, meet at the
//!   UTC wall time the engine reads them as), and a time with a time the catalog
//!   declares alike (a `timetz` compares its zone too). On SQL Server a timestamp or
//!   time pair must be of one declared type of at most 6 places (`msTemporal`);
//! - a bool with a bool on PostgreSQL and SQL Server, whose bool and `bit` are one
//!   (MySQL's is a TINYINT);
//! - two PostgreSQL `uuid`s or SQL Server `uniqueidentifier`s, equal exactly where
//!   their text is;
//! - text with text of one character type the catalog names (no MySQL ENUM or SET,
//!   which may compare by member) and one collation, as
//!   two collations either fail to compare or pick one. Where both compare bytes
//!   without padding the source matches the engine's pairs. Under a folding or
//!   padding collation it matches more: an inner join's pairs are checked again byte
//!   for byte by the engine (`recheck`), and a left join stays in the engine, since a
//!   pair matched only by the collation would stand where the engine puts the left
//!   row extended with NULLs. SQL Server ignores trailing spaces under every
//!   collation, binary ones too, so its text keys are checked again or stay, but
//!   under a binary collation (`_BIN2`, or `_BIN` on `char`/`varchar`) with both
//!   keys stored as wide (`nchar`/`nvarchar`) or both not, `=` beside equal byte
//!   lengths is the engine's byte equality (`sized`): the same stored bytes,
//!   trailing spaces included, decode to the same text, and nothing else is equal
//!   so. Such a key descends as is in an inner or left join.
//!
//! Text never meets another type: MySQL takes `'1x' = 1` as true.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const sql = @import("../../db/sql.zig");
const ColFacts = @import("translate.zig").ColFacts;
const mssql = @import("sqlserver.zig");

pub const Dialect = sql.Dialect;

/// How a key pair descends: as is, as is with the byte lengths also equal
/// (`sized`), as is with the engine checking each pair again byte for byte, or not
/// at all, for the reason given.
pub const Verdict = union(enum) { plain, sized, recheck, refuse: []const u8 };

/// One key of a pair: its name for a message, its type as the engine reads it, and
/// what the catalog says of its column.
pub const KeyCol = struct { label: []const u8, ty: types.Type, facts: ?ColFacts = null };

/// Whether the source matches exactly the pairs the engine's join of `kind` matches on
/// keys `l` and `r` (see the file's header).
pub fn keyPair(arena: std.mem.Allocator, dialect: Dialect, kind: ast.JoinKind, l: KeyCol, r: KeyCol) !Verdict {
    const lk = l.ty.kind;
    const rk = r.ty.kind;
    return switch (lk) {
        .int, .decimal => if (rk == .float) floatPair(arena, dialect, r, l) else if (rk.isNumeric()) numberPair(arena, dialect, l, r) else mixed(arena, l, r),
        .float => if (rk.isNumeric()) floatPair(arena, dialect, l, r) else mixed(arena, l, r),
        .string => if (rk == .string) textPair(arena, dialect, kind, l, r) else mixed(arena, l, r),
        .date => if (rk == .date) .plain else mixed(arena, l, r),
        .timestamp => if (rk != .timestamp) mixed(arena, l, r) else if (dialect == .sqlserver) msTemporal(arena, l, r) else .plain,
        .time => if (rk == .time) timePair(arena, dialect, l, r) else mixed(arena, l, r),
        .bool => if (rk != .bool) mixed(arena, l, r) else switch (dialect) {
            .postgres, .sqlserver, .clickhouse => .plain,
            .mysql, .starrocks, .doris => refuse(arena, "bool keys `{s}` and `{s}` are numbers to {s}, which the engine reads as true or false", .{ l.label, r.label, @tagName(dialect) }),
        },
        .bytes, .array, .@"struct", .map => refuse(arena, "a {s} key (`{s}`) stays in the engine", .{ @tagName(lk), l.label }),
    };
}

/// Why output column `name` cannot be named so in `dialect`'s query, or null: a
/// PostgreSQL name keeps 63 bytes, a SQL Server one 128 UTF-16 units.
pub fn nameTooLong(arena: std.mem.Allocator, dialect: Dialect, name: []const u8) !?[]const u8 {
    switch (dialect) {
        .postgres => if (name.len > 63) return try msgfmt.allocPrint(arena, "column `{s}` is longer than the 63 bytes PostgreSQL keeps of a name", .{name}),
        .sqlserver => {
            const units = std.unicode.calcUtf16LeLen(name) catch name.len;
            if (units > 128) return try msgfmt.allocPrint(arena, "column `{s}` is longer than the 128 characters SQL Server takes in a name", .{name});
        },
        .mysql, .starrocks, .doris, .clickhouse => {},
    }
    return null;
}

/// An integer or decimal key beside another, which every source compares by value.
/// SQL Server converts an integer beside a `money` to money first, and fails on one
/// past its range: a `money` meets integers up to `int`, a `smallmoney` up to
/// `smallint`, as the catalog declares them.
fn numberPair(arena: std.mem.Allocator, dialect: Dialect, l: KeyCol, r: KeyCol) !Verdict {
    if (dialect != .sqlserver) return .plain;
    for ([_][2]KeyCol{ .{ l, r }, .{ r, l } }) |p| {
        if (p[1].ty.kind != .int) continue;
        const cap = moneyDigits(p[0]) orelse continue;
        const digits: i32 = if (p[1].facts) |f| if (mssql.msType(f.declared)) |t| t.precision else 99 else 99;
        if (digits > cap) return refuse(arena, "integer key `{s}` meets money key `{s}` converted to money, which SQL Server fails on past money's range", .{ p[1].label, p[0].label });
    }
    return .plain;
}

/// The widest integer (in digits) SQL Server converts to money key `k`'s type, 0
/// where `k` may be money but the catalog does not say; null for no money.
fn moneyDigits(k: KeyCol) ?i32 {
    if (k.ty.kind != .decimal) return null;
    if (k.facts) |f| if (mssql.msType(f.declared)) |t| {
        if (t.len == 8 and t.precision == 19 and t.scale == 4) return 10;
        if (t.len == 4 and t.precision == 10 and t.scale == 4) return 5;
        return null;
    };
    if (k.ty.scale == 4 and (k.ty.precision == 19 or k.ty.precision == 10)) return 0;
    return null;
}

/// Two SQL Server timestamp or time keys, which meet as the engine's only when the
/// catalog declares them of one type of at most 6 places: SQL Server compares a
/// `datetime` beside a `datetime2` at the `datetime`'s 1/300 s, which the engine
/// reads cut to the microsecond, a `datetimeoffset` beside a naive type by its own
/// rule, and a 7th place the engine does not read.
fn msTemporal(arena: std.mem.Allocator, l: KeyCol, r: KeyCol) !Verdict {
    var ts: [2]mssql.MsType = undefined;
    for ([_]KeyCol{ l, r }, &ts) |k, *t| t.* = (if (k.facts) |f| mssql.msType(f.declared) else null) orelse
        return refuse(arena, "the catalog does not declare the type of key `{s}`", .{k.label});
    if (!std.ascii.eqlIgnoreCase(ts[0].name, ts[1].name))
        return refuse(arena, "keys `{s}` ({s}) and `{s}` ({s}) are of two types, which SQL Server converts one to the other to compare", .{ l.label, ts[0].name, r.label, ts[1].name });
    for ([_]KeyCol{ l, r }, ts) |k, t| if (t.scale > 6)
        return refuse(arena, "key `{s}` ({s}({d})) holds a 7th place of a second, which SQL Server compares and the engine reads cut to the microsecond", .{ k.label, t.name, t.scale });
    return .plain;
}

fn mixed(arena: std.mem.Allocator, l: KeyCol, r: KeyCol) !Verdict {
    return refuse(arena, "keys `{s}` ({s}) and `{s}` ({s}) are of two types, which the source compares by its own conversions", .{ l.label, @tagName(l.ty.kind), r.label, @tagName(r.ty.kind) });
}

fn refuse(arena: std.mem.Allocator, comptime fmt: []const u8, args: anytype) !Verdict {
    return .{ .refuse = try msgfmt.allocPrint(arena, fmt, args) };
}

/// A float key `f` beside numeric key `o`. The engine reads a PostgreSQL or MySQL
/// float back as the text the source prints, the shortest that reads back to it as
/// stored: an integer matches alike either way, and two floats of one declared width
/// do, but a `real` beside a `double` or a decimal is widened by the source from its
/// stored bits, which that text does not hold (`0.1` as a `real` is not the `double`
/// 0.1). MySQL may print a FLOAT short of the digits that tell two apart, so its float
/// pairs stay. SQL Server sends a `float` or `real` as its stored bits, a `real`
/// widened to a double here exactly as the source widens it beside a `float`, so
/// any two floats meet alike; a decimal, `money` included, is converted to a float
/// by the source by its own rounding, and stays.
fn floatPair(arena: std.mem.Allocator, dialect: Dialect, f: KeyCol, o: KeyCol) !Verdict {
    switch (o.ty.kind) {
        .int => return .plain,
        .float => {
            switch (dialect) {
                .sqlserver => return .plain,
                .postgres => if (f.facts) |ff| if (o.facts) |of| if (ff.declared.len > 0 and sameFamily(ff.declared, of.declared)) return .plain,
                .mysql, .starrocks, .doris, .clickhouse => {},
            }
            return refuse(arena, "float keys `{s}` and `{s}` meet as the source stores them, which the engine reads back rounded", .{ f.label, o.label });
        },
        .decimal => return refuse(arena, "float key `{s}` beside decimal key `{s}` meets as the source stores it, which the engine reads back rounded", .{ f.label, o.label }),
        .bool, .string, .bytes, .date, .time, .timestamp, .array, .@"struct", .map => return mixed(arena, f, o),
    }
}

/// Two text keys (see the file's header); a SQL Server `text` or `ntext`, which it
/// cannot compare by `=`, stays too.
fn textPair(arena: std.mem.Allocator, dialect: Dialect, kind: ast.JoinKind, l: KeyCol, r: KeyCol) !Verdict {
    const lf = l.facts orelse return refuse(arena, "the catalog does not describe text key `{s}`", .{l.label});
    const rf = r.facts orelse return refuse(arena, "the catalog does not describe text key `{s}`", .{r.label});
    if (isUuid(lf.declared) and isUuid(rf.declared)) return .plain;
    for ([_]struct { KeyCol, ColFacts }{ .{ l, lf }, .{ r, rf } }) |kf| for ([_][]const u8{ "enum(", "set(" }) |p| if (std.ascii.startsWithIgnoreCase(kf[1].declared, p))
        return refuse(arena, "key `{s}` is an {s}, which MySQL may compare by its members' places", .{ kf[0].label, p[0 .. p.len - 1] });
    if (dialect == .sqlserver) for ([_]struct { KeyCol, ColFacts }{ .{ l, lf }, .{ r, rf } }) |kf| if (mssql.msType(kf[1].declared)) |t| if (mssql.legacyText(t))
        return refuse(arena, "key `{s}` is a SQL Server {s}, which it cannot compare by =", .{ kf[0].label, t.name });
    for ([_]struct { KeyCol, ColFacts }{ .{ l, lf }, .{ r, rf } }) |kf| if (!kf[1].text)
        return refuse(arena, "key `{s}` is read as text but is no character type in the source, which compares it its own way", .{kf[0].label});
    if (lf.collation.len == 0 or !std.mem.eql(u8, lf.collation, rf.collation))
        return refuse(arena, "text keys `{s}` ({s}) and `{s}` ({s}) are of two collations", .{ l.label, shown(lf.collation), r.label, shown(rf.collation) });
    if (lf.eq_bytes and !lf.pads and rf.eq_bytes and !rf.pads) return .plain;
    if (dialect == .sqlserver and lf.byte_order and rf.byte_order) {
        if (lf.wide == rf.wide) return .sized;
        if (kind != .inner) return refuse(arena, "text keys `{s}` and `{s}` are one an `nchar`/`nvarchar` and one not, whose byte lengths do not tell their trailing spaces apart, which would match a left row the engine extends with NULLs", .{ l.label, r.label });
    }
    if (kind == .inner) return .recheck;
    return refuse(arena, "text keys `{s}` and `{s}` compare under a collation that folds case, accents or trailing spaces, which would match a left row the engine extends with NULLs", .{ l.label, r.label });
}

fn shown(collation: []const u8) []const u8 {
    return if (collation.len > 0) collation else "unknown collation";
}

/// Whether a declared type is a PostgreSQL `uuid` or a SQL Server `uniqueidentifier`,
/// which the source compares by its 16 bytes and the engine reads as their text.
fn isUuid(declared: []const u8) bool {
    return std.ascii.eqlIgnoreCase(declared, "uuid") or (declared.len > 0 and sameFamily(declared, "uniqueidentifier"));
}

fn timePair(arena: std.mem.Allocator, dialect: Dialect, l: KeyCol, r: KeyCol) !Verdict {
    if (dialect == .sqlserver) return msTemporal(arena, l, r);
    const lf = l.facts orelse return refuse(arena, "the catalog does not declare the type of time key `{s}`", .{l.label});
    const rf = r.facts orelse return refuse(arena, "the catalog does not declare the type of time key `{s}`", .{r.label});
    if (lf.declared.len == 0 or rf.declared.len == 0 or !sameFamily(lf.declared, rf.declared))
        return refuse(arena, "time keys `{s}` ({s}) and `{s}` ({s}) are of two types, which meet by the source's zone rules", .{ l.label, lf.declared, r.label, rf.declared });
    return .plain;
}

/// Whether two declared types are one but for a precision in parentheses:
/// `timestamp(3) without time zone` and `timestamp without time zone`.
pub fn sameFamily(a: []const u8, b: []const u8) bool {
    var ia = Family{ .s = a };
    var ib = Family{ .s = b };
    while (true) {
        const x = ia.next();
        const y = ib.next();
        if (x == null or y == null) return x == null and y == null;
        if (std.ascii.toLower(x.?) != std.ascii.toLower(y.?)) return false;
    }
}

/// The bytes of a declared type with each `(...)` and the spaces before it left out.
const Family = struct {
    s: []const u8,
    i: usize = 0,

    fn next(self: *Family) ?u8 {
        while (self.i < self.s.len) {
            var k = self.i;
            while (k < self.s.len and self.s[k] == ' ') k += 1;
            if (k < self.s.len and self.s[k] == '(') {
                const close = std.mem.indexOfScalarPos(u8, self.s, k, ')') orelse self.s.len - 1;
                self.i = close + 1;
                continue;
            }
            const c = self.s[self.i];
            self.i += 1;
            return c;
        }
        return null;
    }
};

/// A column of a side: the side's place in the join (0 the FROM table) and its name there.
pub const Ref = struct { side: usize, column: []const u8 };

/// An output column: the side column it is, and the name the engine join gives it.
pub const Col = struct { ref: Ref, name: []const u8 };

/// A side joined to the ones before it: how, on which key pairs (left, right), the
/// pairs whose byte lengths must be equal too (`sized`, by place; none when empty),
/// and the rest of its ON as SQL over the sides' columns.
pub const Link = struct { kind: Kind, keys: []const [2]Ref, sized: []const bool = &.{}, on: ?[]const u8 = null };

/// The join kinds that descend.
pub const Kind = enum { inner, left };

/// A side's column as the joined query reads it, through its derived table's alias.
pub fn colSql(arena: std.mem.Allocator, dialect: Dialect, r: Ref) ![]const u8 {
    return msgfmt.allocPrint(arena, "_j{d}.{s}", .{ r.side, try sql.quoteName(arena, dialect, r.column) });
}

/// The joined query: `sides[0]` (each side's own query, its WHERE in it) joined to
/// `sides[i + 1]` as `links[i]` says, selecting `cols` under their output names.
pub fn render(arena: std.mem.Allocator, dialect: Dialect, sides: []const []const u8, links: []const Link, cols: []const Col) ![]const u8 {
    std.debug.assert(sides.len == links.len + 1);
    var out = std.array_list.Managed(u8).init(arena);
    try out.appendSlice("SELECT ");
    for (cols, 0..) |c, i| {
        if (i > 0) try out.appendSlice(", ");
        try out.appendSlice(try colSql(arena, dialect, c.ref));
        try out.appendSlice(" AS ");
        try out.appendSlice(try sql.quoteName(arena, dialect, c.name));
    }
    try out.writer().print(" FROM ({s}) _j0", .{sides[0]});
    for (links, sides[1..], 1..) |l, side, i| {
        const word = switch (l.kind) {
            .inner => "JOIN",
            .left => "LEFT JOIN",
        };
        try out.writer().print(" {s} ({s}) _j{d} ON ", .{ word, side, i });
        for (l.keys, 0..) |k, n| {
            if (n > 0) try out.appendSlice(" AND ");
            const a = try colSql(arena, dialect, k[0]);
            const b = try colSql(arena, dialect, k[1]);
            try out.writer().print("{s} = {s}", .{ a, b });
            if (n < l.sized.len and l.sized[n]) try out.writer().print(" AND {s}({s}) = {s}({s})", .{ dialect.byteLengthFn().?, a, dialect.byteLengthFn().?, b });
        }
        if (l.on) |on| try out.writer().print(" AND ({s})", .{on});
    }
    return out.toOwnedSlice();
}

const testing = std.testing;

test "render: each side a derived table, keys through the sides' aliases, output names quoted per dialect" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sides = [_][]const u8{ "SELECT \"id\", \"cliente_id\" FROM \"erp\".\"pedidos\" WHERE (\"criado_em\" >= '2025-11-01')", "SELECT \"id\", \"pedido_id\" FROM \"erp\".\"pedido_itens\"" };
    const keys = [_][2]Ref{.{ .{ .side = 0, .column = "id" }, .{ .side = 1, .column = "pedido_id" } }};
    const links = [_]Link{.{ .kind = .inner, .keys = &keys }};
    const cols = [_]Col{
        .{ .ref = .{ .side = 0, .column = "id" }, .name = "id" },
        .{ .ref = .{ .side = 0, .column = "cliente_id" }, .name = "cliente_id" },
        .{ .ref = .{ .side = 1, .column = "id" }, .name = "id_r" },
    };
    try testing.expectEqualStrings(
        "SELECT _j0.\"id\" AS \"id\", _j0.\"cliente_id\" AS \"cliente_id\", _j1.\"id\" AS \"id_r\"" ++
            " FROM (SELECT \"id\", \"cliente_id\" FROM \"erp\".\"pedidos\" WHERE (\"criado_em\" >= '2025-11-01')) _j0" ++
            " JOIN (SELECT \"id\", \"pedido_id\" FROM \"erp\".\"pedido_itens\") _j1 ON _j0.\"id\" = _j1.\"pedido_id\"",
        try render(a, .postgres, &sides, &links, &cols),
    );

    const my_sides = [_][]const u8{ "SELECT `id` FROM `crm`.`a`", "SELECT `a_id`, `v` FROM `crm`.`b` WHERE (`v` > 0)" };
    const my_keys = [_][2]Ref{.{ .{ .side = 0, .column = "id" }, .{ .side = 1, .column = "a_id" } }};
    const my_links = [_]Link{.{ .kind = .left, .keys = &my_keys, .on = "_j1.`v` < _j0.`id`" }};
    const my_cols = [_]Col{ .{ .ref = .{ .side = 0, .column = "id" }, .name = "id" }, .{ .ref = .{ .side = 1, .column = "v" }, .name = "v" } };
    try testing.expectEqualStrings(
        "SELECT _j0.`id` AS `id`, _j1.`v` AS `v` FROM (SELECT `id` FROM `crm`.`a`) _j0" ++
            " LEFT JOIN (SELECT `a_id`, `v` FROM `crm`.`b` WHERE (`v` > 0)) _j1 ON _j0.`id` = _j1.`a_id` AND (_j1.`v` < _j0.`id`)",
        try render(a, .mysql, &my_sides, &my_links, &my_cols),
    );
}

test "render: a chain joins each side in order, a later key on any earlier side, composite keys AND-ed" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sides = [_][]const u8{ "SELECT * FROM `i`", "SELECT * FROM `p`", "SELECT * FROM `c`" };
    const k1 = [_][2]Ref{.{ .{ .side = 0, .column = "pedido_id" }, .{ .side = 1, .column = "id" } }};
    const k2 = [_][2]Ref{
        .{ .{ .side = 1, .column = "cliente_id" }, .{ .side = 2, .column = "id" } },
        .{ .{ .side = 0, .column = "loja" }, .{ .side = 2, .column = "loja" } },
    };
    const links = [_]Link{ .{ .kind = .inner, .keys = &k1 }, .{ .kind = .left, .keys = &k2 } };
    const cols = [_]Col{ .{ .ref = .{ .side = 2, .column = "cidade" }, .name = "cidade" }, .{ .ref = .{ .side = 0, .column = "qtd" }, .name = "qtd" } };
    try testing.expectEqualStrings(
        "SELECT _j2.`cidade` AS `cidade`, _j0.`qtd` AS `qtd` FROM (SELECT * FROM `i`) _j0" ++
            " JOIN (SELECT * FROM `p`) _j1 ON _j0.`pedido_id` = _j1.`id`" ++
            " LEFT JOIN (SELECT * FROM `c`) _j2 ON _j1.`cliente_id` = _j2.`id` AND _j0.`loja` = _j2.`loja`",
        try render(a, .mysql, &sides, &links, &cols),
    );
    const odd = [_]Col{.{ .ref = .{ .side = 1, .column = "a\"b" }, .name = "x`y" }};
    const one = [_][]const u8{ "SELECT 1", "SELECT 2" };
    const ok = [_][2]Ref{.{ .{ .side = 0, .column = "k" }, .{ .side = 1, .column = "k" } }};
    const ol = [_]Link{.{ .kind = .inner, .keys = &ok }};
    try testing.expect(std.mem.startsWith(u8, try render(a, .postgres, &one, &ol, &odd), "SELECT _j1.\"a\"\"b\" AS \"x`y\""));
    try testing.expect(std.mem.startsWith(u8, try render(a, .mysql, &one, &ol, &odd), "SELECT _j1.`a\"b` AS `x``y`"));
}

test "keyPair: numbers meet numbers but for rounded floats, temporals their own kind, a time its declared type, never text and a number" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const I = types.Type.init(.int);
    const D = types.Type.decimal(12, 2);
    const F = types.Type.init(.float);
    const S = types.Type.init(.string);
    const T = types.Type.init(.timestamp);
    const k = struct {
        fn of(label: []const u8, ty: types.Type, f: ?ColFacts) KeyCol {
            return .{ .label = label, .ty = ty, .facts = f };
        }
    }.of;
    for ([_]types.Type{ I, D }) |x| for ([_]types.Type{ I, D }) |y|
        try testing.expect(try keyPair(a, .mysql, .left, k("a", x, null), k("b", y, null)) == .plain);
    try testing.expect(try keyPair(a, .mysql, .left, k("a", I, null), k("b", F, null)) == .plain);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", F, null), k("b", I, null)) == .plain);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", F, null), k("b", D, null)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", D, null), k("b", F, null)) == .refuse);
    const f4 = ColFacts{ .text = false, .declared = "real" };
    const f8 = ColFacts{ .text = false, .declared = "double precision" };
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", F, f8), k("b", F, f8)) == .plain);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", F, f4), k("b", F, f8)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", F, null), k("b", F, null)) == .refuse);
    try testing.expect(try keyPair(a, .mysql, .inner, k("a", F, .{ .text = false, .declared = "double" }), k("b", F, .{ .text = false, .declared = "double" })) == .refuse);
    try testing.expect(try keyPair(a, .mysql, .inner, k("a", S, null), k("b", I, null)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", I, null), k("b", S, null)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", types.Type.init(.date), null), k("b", T, null)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", types.Type.init(.date), null), k("b", types.Type.init(.date), null)) == .plain);

    try testing.expect(try keyPair(a, .postgres, .left, k("a", T, null), k("b", T, null)) == .plain);
    try testing.expect(try keyPair(a, .mysql, .left, k("a", T, null), k("b", T, null)) == .plain);
    const Tm = types.Type.init(.time);
    const t0 = ColFacts{ .text = false, .declared = "time(3) without time zone" };
    const t1 = ColFacts{ .text = false, .declared = "time without time zone" };
    const tz = ColFacts{ .text = false, .declared = "time with time zone" };
    try testing.expect(try keyPair(a, .postgres, .left, k("a", Tm, t0), k("b", Tm, t1)) == .plain);
    try testing.expect(try keyPair(a, .postgres, .left, k("a", Tm, t0), k("b", Tm, tz)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .left, k("a", Tm, null), k("b", Tm, t1)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", Tm, t1), k("b", T, null)) == .refuse);

    try testing.expect(try keyPair(a, .postgres, .left, k("a", types.Type.init(.bool), null), k("b", types.Type.init(.bool), null)) == .plain);
    try testing.expect(try keyPair(a, .mysql, .left, k("a", types.Type.init(.bool), null), k("b", types.Type.init(.bool), null)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k("a", types.Type.init(.bytes), null), k("b", types.Type.init(.bytes), null)) == .refuse);
}

test "keyPair: text keys descend as is where both compare bytes unpadded, an inner join's re-checked under folding or padding, a left join's not at all" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const bytes = ColFacts{ .text = true, .byte_order = true, .pads = false, .eq_bytes = true, .collation = "default" };
    const ci = ColFacts{ .text = true, .pads = true, .collation = "utf8mb4_0900_ai_ci" };
    const ci2 = ColFacts{ .text = true, .pads = true, .collation = "utf8mb4_general_ci" };
    const padded = ColFacts{ .text = true, .byte_order = true, .pads = true, .eq_bytes = false, .collation = "default" };
    const uuid = ColFacts{ .text = false, .collation = "" };
    const k = struct {
        fn of(f: ?ColFacts) KeyCol {
            return .{ .label = "k", .ty = types.Type.init(.string), .facts = f };
        }
    }.of;
    try testing.expect(try keyPair(a, .postgres, .left, k(bytes), k(bytes)) == .plain);
    try testing.expect(try keyPair(a, .postgres, .inner, k(bytes), k(padded)) == .recheck);
    try testing.expect(try keyPair(a, .postgres, .left, k(bytes), k(padded)) == .refuse);
    try testing.expect(try keyPair(a, .mysql, .inner, k(ci), k(ci)) == .recheck);
    try testing.expect(try keyPair(a, .mysql, .left, k(ci), k(ci)) == .refuse);
    const mixed_coll = try keyPair(a, .mysql, .inner, k(ci), k(ci2));
    try testing.expect(std.mem.indexOf(u8, mixed_coll.refuse, "two collations") != null);
    try testing.expect(try keyPair(a, .postgres, .inner, k(uuid), k(uuid)) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k(null), k(bytes)) == .refuse);
    const pg_uuid = ColFacts{ .text = false, .declared = "uuid" };
    try testing.expect(try keyPair(a, .postgres, .left, k(pg_uuid), k(pg_uuid)) == .plain);
    const en = ColFacts{ .text = true, .pads = true, .collation = "utf8mb4_0900_ai_ci", .declared = "enum('a','b')" };
    try testing.expect(try keyPair(a, .mysql, .inner, k(en), k(ci)) == .refuse);
}

test "render: SQL Server brackets each name, a `]` doubled, each side a derived table under its alias" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sides = [_][]const u8{
        "SELECT [RA_FILIAL], [RA_MAT], [RA_CODFUNC], [RA_CC] FROM [dbo].[SRA010]",
        "SELECT [RJ_FILIAL], [RJ_FUNCAO], [RJ_DESC] FROM [dbo].[SRJ010] WHERE ((NOT ([D_E_L_E_T_] = '*' AND DATALENGTH([D_E_L_E_T_]) = 1)))",
        "SELECT [CTT_CUSTO], [CTT_DESC01] FROM [dbo].[CTT010]",
    };
    const k1 = [_][2]Ref{
        .{ .{ .side = 0, .column = "RA_FILIAL" }, .{ .side = 1, .column = "RJ_FILIAL" } },
        .{ .{ .side = 0, .column = "RA_CODFUNC" }, .{ .side = 1, .column = "RJ_FUNCAO" } },
    };
    const k2 = [_][2]Ref{.{ .{ .side = 0, .column = "RA_CC" }, .{ .side = 2, .column = "CTT_CUSTO" } }};
    const both_sized = [_]bool{ false, true };
    const one_sized = [_]bool{true};
    const links = [_]Link{ .{ .kind = .inner, .keys = &k1, .sized = &both_sized }, .{ .kind = .left, .keys = &k2, .sized = &one_sized, .on = "_j2.[CTT_DESC01] <> _j1.[RJ_DESC]" } };
    const cols = [_]Col{
        .{ .ref = .{ .side = 0, .column = "RA_MAT" }, .name = "RA_MAT" },
        .{ .ref = .{ .side = 1, .column = "RJ_DESC" }, .name = "RJ_DESC" },
        .{ .ref = .{ .side = 2, .column = "CTT_DESC01" }, .name = "x]y" },
    };
    try testing.expectEqualStrings(
        "SELECT _j0.[RA_MAT] AS [RA_MAT], _j1.[RJ_DESC] AS [RJ_DESC], _j2.[CTT_DESC01] AS [x]]y]" ++
            " FROM (SELECT [RA_FILIAL], [RA_MAT], [RA_CODFUNC], [RA_CC] FROM [dbo].[SRA010]) _j0" ++
            " JOIN (SELECT [RJ_FILIAL], [RJ_FUNCAO], [RJ_DESC] FROM [dbo].[SRJ010] WHERE ((NOT ([D_E_L_E_T_] = '*' AND DATALENGTH([D_E_L_E_T_]) = 1)))) _j1" ++
            " ON _j0.[RA_FILIAL] = _j1.[RJ_FILIAL] AND _j0.[RA_CODFUNC] = _j1.[RJ_FUNCAO] AND DATALENGTH(_j0.[RA_CODFUNC]) = DATALENGTH(_j1.[RJ_FUNCAO])" ++
            " LEFT JOIN (SELECT [CTT_CUSTO], [CTT_DESC01] FROM [dbo].[CTT010]) _j2 ON _j0.[RA_CC] = _j2.[CTT_CUSTO] AND DATALENGTH(_j0.[RA_CC]) = DATALENGTH(_j2.[CTT_CUSTO])" ++
            " AND (_j2.[CTT_DESC01] <> _j1.[RJ_DESC])",
        try render(a, .sqlserver, &sides, &links, &cols),
    );
    try testing.expectEqualStrings("_j3.[a]]b]", try colSql(a, .sqlserver, .{ .side = 3, .column = "a]b" }));
}

test "nameTooLong: 63 bytes on PostgreSQL, 128 UTF-16 units on SQL Server" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const n64 = "x" ** 64;
    const n128 = "x" ** 128;
    try testing.expect(try nameTooLong(a, .postgres, n64) != null);
    try testing.expect(try nameTooLong(a, .postgres, n64[1..]) == null);
    try testing.expect(try nameTooLong(a, .sqlserver, n128) == null);
    try testing.expect(try nameTooLong(a, .sqlserver, n128 ++ "x") != null);
    try testing.expect(try nameTooLong(a, .sqlserver, "ç" ** 128) == null);
    try testing.expect(try nameTooLong(a, .sqlserver, "\u{1F600}" ** 65) != null);
    try testing.expect(try nameTooLong(a, .mysql, n128 ++ n128) == null);
}

test "keyPair on SQL Server: any two floats, money beside an integer it holds, temporals of one declared type to the microsecond, bits, uniqueidentifiers, text always padded" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const k = struct {
        fn of(ty: types.Type, declared: ?[]const u8) KeyCol {
            return .{ .label = "k", .ty = ty, .facts = if (declared) |d| ColFacts{ .text = false, .declared = d } else null };
        }
    }.of;
    const I = types.Type.init(.int);
    const F = types.Type.init(.float);
    const T = types.Type.init(.timestamp);
    const M = types.Type.decimal(19, 4);
    const SM = types.Type.decimal(10, 4);
    const ms = Dialect.sqlserver;

    try testing.expect(try keyPair(a, ms, .inner, k(F, "float(8,53,0)"), k(F, "real(4,24,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .left, k(F, null), k(F, null)) == .plain);
    try testing.expect(try keyPair(a, ms, .left, k(F, "float(8,53,0)"), k(I, "bigint(8,19,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .inner, k(F, "float(8,53,0)"), k(types.Type.decimal(18, 2), "decimal(9,18,2)")) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, k(M, "money(8,19,4)"), k(F, "float(8,53,0)")) == .refuse);

    try testing.expect(try keyPair(a, ms, .inner, k(M, "money(8,19,4)"), k(I, "int(4,10,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .inner, k(I, "bigint(8,19,0)"), k(M, "money(8,19,4)")) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, k(SM, "smallmoney(4,10,4)"), k(I, "smallint(2,5,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .inner, k(SM, "smallmoney(4,10,4)"), k(I, "int(4,10,0)")) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, k(M, "money(8,19,4)"), k(I, null)) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, k(M, "decimal(9,19,4)"), k(I, "bigint(8,19,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .inner, k(M, null), k(I, "int(4,10,0)")) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, k(types.Type.decimal(38, 10), null), k(I, null)) == .plain);
    try testing.expect(try keyPair(a, ms, .inner, k(M, "money(8,19,4)"), k(SM, "smallmoney(4,10,4)")) == .plain);
    try testing.expect(try keyPair(a, .postgres, .inner, k(M, null), k(I, null)) == .plain);

    try testing.expect(try keyPair(a, ms, .left, k(T, "datetime(8,23,3)"), k(T, "datetime(8,23,3)")) == .plain);
    try testing.expect(try keyPair(a, ms, .left, k(T, "smalldatetime(4,16,0)"), k(T, "smalldatetime(4,16,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .left, k(T, "datetime2(8,26,6)"), k(T, "datetime2(7,23,3)")) == .plain);
    try testing.expect(try keyPair(a, ms, .left, k(T, "datetimeoffset(10,33,6)"), k(T, "datetimeoffset(10,33,6)")) == .plain);
    const two = try keyPair(a, ms, .inner, k(T, "datetime(8,23,3)"), k(T, "datetime2(8,27,7)"));
    try testing.expect(std.mem.indexOf(u8, two.refuse, "two types") != null);
    const seventh = try keyPair(a, ms, .inner, k(T, "datetime2(8,27,7)"), k(T, "datetime2(8,27,7)"));
    try testing.expect(std.mem.indexOf(u8, seventh.refuse, "7th place") != null);
    try testing.expect(try keyPair(a, ms, .inner, k(T, "datetimeoffset(10,33,6)"), k(T, "datetime2(8,26,6)")) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, k(T, null), k(T, "datetime(8,23,3)")) == .refuse);
    try testing.expect(try keyPair(a, .postgres, .inner, k(T, null), k(T, null)) == .plain);
    const Tm = types.Type.init(.time);
    try testing.expect(try keyPair(a, ms, .inner, k(Tm, "time(4,12,3)"), k(Tm, "time(5,15,6)")) == .plain);
    try testing.expect(try keyPair(a, ms, .inner, k(Tm, "time(5,16,7)"), k(Tm, "time(5,16,7)")) == .refuse);
    const D = types.Type.init(.date);
    try testing.expect(try keyPair(a, ms, .left, k(D, "date(3,10,0)"), k(D, "date(3,10,0)")) == .plain);
    try testing.expect(try keyPair(a, ms, .left, k(D, null), k(T, "datetime(8,23,3)")) == .refuse);

    const B = types.Type.init(.bool);
    try testing.expect(try keyPair(a, ms, .left, k(B, "bit(1,1,0)"), k(B, "bit(1,1,0)")) == .plain);

    const S = types.Type.init(.string);
    const guid = ColFacts{ .text = false, .declared = "uniqueidentifier(16,0,0)" };
    try testing.expect(try keyPair(a, ms, .left, .{ .label = "g", .ty = S, .facts = guid }, .{ .label = "h", .ty = S, .facts = guid }) == .plain);
    const bin = ColFacts{ .text = true, .byte_order = true, .pads = true, .collation = "Latin1_General_BIN", .declared = "char(9,0,0)" };
    const bin_n = ColFacts{ .text = true, .byte_order = true, .pads = true, .wide = true, .collation = "Latin1_General_BIN", .declared = "nvarchar(18,0,0)" };
    const ci = ColFacts{ .text = true, .pads = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .declared = "varchar(10,0,0)" };
    const t = struct {
        fn of(f: ColFacts) KeyCol {
            return .{ .label = "t", .ty = types.Type.init(.string), .facts = f };
        }
    }.of;
    const bin_v = ColFacts{ .text = true, .byte_order = true, .pads = true, .collation = "Latin1_General_BIN", .declared = "varchar(10,0,0)" };
    const bin2_n = ColFacts{ .text = true, .byte_order = true, .pads = true, .wide = true, .collation = "Latin1_General_BIN2", .declared = "nchar(8,0,0)" };
    try testing.expect(try keyPair(a, ms, .inner, t(bin), t(bin)) == .sized);
    try testing.expect(try keyPair(a, ms, .left, t(bin), t(bin)) == .sized);
    try testing.expect(try keyPair(a, ms, .left, t(bin), t(bin_v)) == .sized);
    try testing.expect(try keyPair(a, ms, .left, t(bin2_n), t(bin2_n)) == .sized);
    try testing.expect(try keyPair(a, ms, .inner, t(bin), t(bin_n)) == .recheck);
    try testing.expect(try keyPair(a, ms, .left, t(bin), t(bin_n)) == .refuse);
    try testing.expect(try keyPair(a, .mysql, .left, t(bin), t(bin)) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, t(ci), t(ci)) == .recheck);
    try testing.expect(try keyPair(a, ms, .left, t(ci), t(ci)) == .refuse);
    try testing.expect(try keyPair(a, ms, .inner, t(ci), t(bin)) == .refuse);
    const legacy = ColFacts{ .text = true, .pads = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .declared = "text(16,0,0)" };
    try testing.expect(std.mem.indexOf(u8, (try keyPair(a, ms, .inner, t(legacy), t(legacy))).refuse, "SQL Server text") != null);
    const vmax = ColFacts{ .text = true, .pads = true, .collation = "SQL_Latin1_General_CP1_CI_AS", .declared = "varchar(-1,0,0)" };
    try testing.expect(try keyPair(a, ms, .inner, t(vmax), t(vmax)) == .recheck);
    try testing.expect(try keyPair(a, .mysql, .inner, t(.{ .text = true, .pads = true, .collation = "c", .declared = "text" }), t(.{ .text = true, .pads = true, .collation = "c", .declared = "text" })) == .recheck);
}

test "sameFamily: a precision in parentheses aside, the declared names must be one" {
    try testing.expect(sameFamily("timestamp(3) without time zone", "timestamp without time zone"));
    try testing.expect(sameFamily("DATETIME(6)", "datetime"));
    try testing.expect(!sameFamily("timestamp", "datetime"));
    try testing.expect(!sameFamily("time with time zone", "time without time zone"));
    try testing.expect(!sameFamily("timestamp", "timestamp with time zone"));
}
