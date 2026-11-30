//! A join between tables of one SQL connection, sent to that source as one query
//! (`plan/joinpush.zig` decides where): each side a derived table carrying its own
//! WHERE, joined `INNER` or `LEFT` in the order the engine joins them, and each
//! output column named as the engine join names it (`render`).
//!
//! The answer must be the engine's, and it rests on the keys. The engine matches two
//! keys by value: any two numbers numerically, two texts byte for byte, a null never.
//! A key pair descends only where the source matches those same pairs (`keyPair`):
//! - an integer or decimal with an integer or decimal, which every source compares
//!   numerically too, and a float with an integer, or on PostgreSQL with a float of
//!   its declared width (`floatPair`: the engine reads a float as the text the
//!   source prints, which a wider type the source compares by does not hold);
//! - a date with a date, a timestamp with a timestamp (every session runs in UTC, so
//!   a `timestamptz` and a `timestamp`, or a `TIMESTAMP` and a `DATETIME`, meet at the
//!   UTC wall time the engine reads them as), and a time with a time the catalog
//!   declares alike (a `timetz` compares its zone too);
//! - a bool with a bool on PostgreSQL, whose bool is one (MySQL's is a TINYINT);
//! - two PostgreSQL `uuid`s, equal exactly where their text is;
//! - text with text of one character type the catalog names (no MySQL ENUM or SET,
//!   which may compare by member) and one collation, as
//!   two collations either fail to compare or pick one. Where both compare bytes
//!   without padding the source matches the engine's pairs. Under a folding or
//!   padding collation it matches more: an inner join's pairs are checked again byte
//!   for byte by the engine (`recheck`), and a left join stays in the engine, since a
//!   pair matched only by the collation would stand where the engine puts the left
//!   row extended with NULLs.
//!
//! Text never meets another type: MySQL takes `'1x' = 1` as true.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const sql = @import("../../db/sql.zig");
const ColFacts = @import("translate.zig").ColFacts;

pub const Dialect = sql.Dialect;

/// How a key pair descends: as is, as is with the engine checking each pair again
/// byte for byte, or not at all, for the reason given.
pub const Verdict = union(enum) { plain, recheck, refuse: []const u8 };

/// One key of a pair: its name for a message, its type as the engine reads it, and
/// what the catalog says of its column.
pub const KeyCol = struct { label: []const u8, ty: types.Type, facts: ?ColFacts = null };

/// Whether the source matches exactly the pairs the engine's join of `kind` matches on
/// keys `l` and `r` (see the file's header).
pub fn keyPair(arena: std.mem.Allocator, dialect: Dialect, kind: ast.JoinKind, l: KeyCol, r: KeyCol) !Verdict {
    const lk = l.ty.kind;
    const rk = r.ty.kind;
    return switch (lk) {
        .int, .decimal => if (rk == .float) floatPair(arena, dialect, r, l) else if (rk.isNumeric()) .plain else mixed(arena, l, r),
        .float => if (rk.isNumeric()) floatPair(arena, dialect, l, r) else mixed(arena, l, r),
        .string => if (rk == .string) textPair(arena, kind, l, r) else mixed(arena, l, r),
        .date => if (rk == .date) .plain else mixed(arena, l, r),
        .timestamp => if (rk == .timestamp) .plain else mixed(arena, l, r),
        .time => if (rk == .time) timePair(arena, l, r) else mixed(arena, l, r),
        .bool => if (rk != .bool)
            mixed(arena, l, r)
        else if (dialect == .postgres)
            .plain
        else
            refuse(arena, "bool keys `{s}` and `{s}` are numbers to {s}, which the engine reads as true or false", .{ l.label, r.label, @tagName(dialect) }),
        .bytes, .array, .@"struct", .map => refuse(arena, "a {s} key (`{s}`) stays in the engine", .{ @tagName(lk), l.label }),
    };
}

fn mixed(arena: std.mem.Allocator, l: KeyCol, r: KeyCol) !Verdict {
    return refuse(arena, "keys `{s}` ({s}) and `{s}` ({s}) are of two types, which the source compares by its own conversions", .{ l.label, @tagName(l.ty.kind), r.label, @tagName(r.ty.kind) });
}

fn refuse(arena: std.mem.Allocator, comptime fmt: []const u8, args: anytype) !Verdict {
    return .{ .refuse = try msgfmt.allocPrint(arena, fmt, args) };
}

/// A float key `f` beside numeric key `o`. The engine reads a float back as the text
/// the source prints, the shortest that reads back to it as stored: an integer matches
/// alike either way, and two floats of one declared width do, but a `real` beside a
/// `double` or a decimal is widened by the source from its stored bits, which that
/// text does not hold (`0.1` as a `real` is not the `double` 0.1). MySQL may print a
/// FLOAT short of the digits that tell two apart, so its float pairs stay.
fn floatPair(arena: std.mem.Allocator, dialect: Dialect, f: KeyCol, o: KeyCol) !Verdict {
    switch (o.ty.kind) {
        .int => return .plain,
        .float => {
            if (dialect == .postgres) if (f.facts) |ff| if (o.facts) |of| if (ff.declared.len > 0 and sameFamily(ff.declared, of.declared)) return .plain;
            return refuse(arena, "float keys `{s}` and `{s}` meet as the source stores them, which the engine reads back rounded", .{ f.label, o.label });
        },
        .decimal => return refuse(arena, "float key `{s}` beside decimal key `{s}` meets as the source stores it, which the engine reads back rounded", .{ f.label, o.label }),
        .bool, .string, .bytes, .date, .time, .timestamp, .array, .@"struct", .map => return mixed(arena, f, o),
    }
}

fn textPair(arena: std.mem.Allocator, kind: ast.JoinKind, l: KeyCol, r: KeyCol) !Verdict {
    const lf = l.facts orelse return refuse(arena, "the catalog does not describe text key `{s}`", .{l.label});
    const rf = r.facts orelse return refuse(arena, "the catalog does not describe text key `{s}`", .{r.label});
    if (std.ascii.eqlIgnoreCase(lf.declared, "uuid") and std.ascii.eqlIgnoreCase(rf.declared, "uuid")) return .plain;
    for ([_]struct { KeyCol, ColFacts }{ .{ l, lf }, .{ r, rf } }) |kf| for ([_][]const u8{ "enum(", "set(" }) |p| if (std.ascii.startsWithIgnoreCase(kf[1].declared, p))
        return refuse(arena, "key `{s}` is an {s}, which MySQL may compare by its members' places", .{ kf[0].label, p[0 .. p.len - 1] });
    for ([_]struct { KeyCol, ColFacts }{ .{ l, lf }, .{ r, rf } }) |kf| if (!kf[1].text)
        return refuse(arena, "key `{s}` is read as text but is no character type in the source, which compares it its own way", .{kf[0].label});
    if (lf.collation.len == 0 or !std.mem.eql(u8, lf.collation, rf.collation))
        return refuse(arena, "text keys `{s}` ({s}) and `{s}` ({s}) are of two collations", .{ l.label, shown(lf.collation), r.label, shown(rf.collation) });
    if (lf.eq_bytes and !lf.pads and rf.eq_bytes and !rf.pads) return .plain;
    if (kind == .inner) return .recheck;
    return refuse(arena, "text keys `{s}` and `{s}` compare under a collation that folds case, accents or trailing spaces, which would match a left row the engine extends with NULLs", .{ l.label, r.label });
}

fn shown(collation: []const u8) []const u8 {
    return if (collation.len > 0) collation else "unknown collation";
}

fn timePair(arena: std.mem.Allocator, l: KeyCol, r: KeyCol) !Verdict {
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

/// A side joined to the ones before it: how, on which key pairs (left, right), and
/// the rest of its ON as SQL over the sides' columns.
pub const Link = struct { kind: Kind, keys: []const [2]Ref, on: ?[]const u8 = null };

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
            try out.writer().print("{s} = {s}", .{ try colSql(arena, dialect, k[0]), try colSql(arena, dialect, k[1]) });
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

test "sameFamily: a precision in parentheses aside, the declared names must be one" {
    try testing.expect(sameFamily("timestamp(3) without time zone", "timestamp without time zone"));
    try testing.expect(sameFamily("DATETIME(6)", "datetime"));
    try testing.expect(!sameFamily("timestamp", "datetime"));
    try testing.expect(!sameFamily("time with time zone", "time without time zone"));
    try testing.expect(!sameFamily("timestamp", "timestamp with time zone"));
}
