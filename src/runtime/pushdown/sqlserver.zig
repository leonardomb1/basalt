//! SQL Server column types as they bear on what a pushdown may send: the type the
//! catalog declares (`MsType`, from the facts' `name(max_length,precision,scale)`),
//! how a date-time or time column meets a value of the engine's (`Clock`), and what
//! `trim` strips exactly from under the column's collation (`trimOperand`).
//!
//! The engine reads every date-time to the microsecond, but SQL Server compares the
//! stored value. A `datetime` holds 1/300 s ticks, which the engine reads cut to the
//! microsecond (tick 1, 3333.33 µs, as 3333 µs), and SQL Server compares one with a
//! `datetime2` at the tick's own value (at compatibility level 130 and above, its
//! rounding to the millisecond below that): `dt <= '…00.003333'` sent as a
//! DATETIME2 dropped that row, and a literal of more than three places sent as text
//! failed to convert. So a `datetime` is compared tick to tick (`ticks`): the
//! literal becomes the DATETIME of the first or last tick the engine reads on its
//! side, which no compatibility level converts. A `datetime2`, `datetimeoffset` or
//! `time` of 7 places keeps a 7th place the engine cuts (`cut`): `=` and `<=` reach
//! the next microsecond. A `smalldatetime`, or one of at most 6 places, holds what
//! the engine reads (`exact`), and a literal sent as a DATETIME2 or TIME compares as
//! the engine does; text would be rounded to the column's type first, a
//! `smalldatetime` to its minute. A type the catalog does not tell (`unknown`) gets
//! a superset a millisecond wider each way, for the engine to filter again.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const civil = @import("../../base/civil.zig");
const eval = @import("../../exec/eval.zig");
const msgfmt = @import("../../base/msgfmt.zig");

/// A SQL Server column's type as its catalog facts spell it:
/// `name(max_length,precision,scale)`.
pub const MsType = struct { name: []const u8, len: i32, precision: i32, scale: i32 };

pub fn msType(declared: []const u8) ?MsType {
    if (declared.len == 0 or declared[declared.len - 1] != ')') return null;
    const open = std.mem.lastIndexOfScalar(u8, declared, '(') orelse return null;
    var it = std.mem.splitScalar(u8, declared[open + 1 .. declared.len - 1], ',');
    var n: [3]i32 = undefined;
    for (&n) |*x| x.* = std.fmt.parseInt(i32, it.next() orelse return null, 10) catch return null;
    if (it.next() != null) return null;
    return .{ .name = declared[0..open], .len = n[0], .precision = n[1], .scale = n[2] };
}

/// Whether `t` is a legacy `text` or `ntext`, which SQL Server compares by no `=`.
pub fn legacyText(t: MsType) bool {
    return std.ascii.eqlIgnoreCase(t.name, "text") or std.ascii.eqlIgnoreCase(t.name, "ntext");
}

/// What SQL Server's `TRIM(set FROM …)` strips exactly the engine's set from, `col`
/// being a text column's SQL: the column as is under a collation that compares
/// code points (`byte_order`), else under `Latin1_General_BIN2`, an `nchar` or
/// `nvarchar` as is and any other as its NVARCHAR(MAX), which no code page loses.
/// A folding collation strips more: under `Latin1_General_CI_AS` an `nvarchar`'s
/// ideographic space, which width-folds to a space, and under a `_100_` one a
/// medium mathematical space too.
pub fn trimOperand(arena: std.mem.Allocator, col: []const u8, byte_order: bool, wide: bool) ![]const u8 {
    if (byte_order) return col;
    if (wide) return msgfmt.allocPrint(arena, "{s} COLLATE Latin1_General_BIN2", .{col});
    return msgfmt.allocPrint(arena, "CAST({s} AS NVARCHAR(MAX)) COLLATE Latin1_General_BIN2", .{col});
}

/// How a date-time or time column's values meet the engine's (see the file's header).
pub const Clock = enum { exact, ticks, cut, unknown };

/// Whether the values are times of day or date-times.
pub const Shape = enum { timestamp, time };

/// The clock and shape of a column of declared type `t`; null for a type that is no
/// date-time or time (a `date` holds what the engine reads, and is compared as is).
pub fn clockOf(t: MsType) ?struct { Clock, Shape } {
    const n = t.name;
    if (std.ascii.eqlIgnoreCase(n, "datetime")) return .{ .ticks, .timestamp };
    if (std.ascii.eqlIgnoreCase(n, "smalldatetime")) return .{ .exact, .timestamp };
    const shape: Shape = if (std.ascii.eqlIgnoreCase(n, "datetime2") or std.ascii.eqlIgnoreCase(n, "datetimeoffset"))
        .timestamp
    else if (std.ascii.eqlIgnoreCase(n, "time"))
        .time
    else
        return null;
    return .{ if (t.scale > 6) .cut else .exact, shape };
}

const ticks_per_day: i64 = 86_400 * 300;
const first_datetime_day: i64 = civil.daysFromCivil(1753, 1, 1);
const last_day: i64 = civil.daysFromCivil(9999, 12, 31);

/// `col op v` keeping exactly the rows the engine keeps of a column of `clock`
/// (a superset where the clock is `unknown`), `v` the engine's microseconds since
/// the epoch (`timestamp`) or since midnight (`time`); null where no literal of
/// the column's range spells it, or for `<>` of an unknown clock.
pub fn stampSql(arena: std.mem.Allocator, clock: Clock, shape: Shape, op: ast.BinOp, col: []const u8, v: i64) !?[]const u8 {
    const A = std.mem.Allocator;
    const S = struct {
        fn cmp(a: A, c: []const u8, o: []const u8, lit: ?[]const u8) !?[]const u8 {
            return try msgfmt.allocPrint(a, "({s} {s} {s})", .{ c, o, lit orelse return null });
        }
        fn both(a: A, c: []const u8, lo: ?[]const u8, hi: ?[]const u8, join: []const u8, o1: []const u8, o2: []const u8) !?[]const u8 {
            return try msgfmt.allocPrint(a, "({s} {s} {s} {s} {s} {s} {s})", .{ c, o1, lo orelse return null, join, c, o2, hi orelse return null });
        }
    };
    switch (clock) {
        .exact => return S.cmp(arena, col, opSql(op), try literal(arena, shape, v)),
        .cut => {
            const lo = try literal(arena, shape, v);
            const hi = try literal(arena, shape, v + 1);
            if (shape == .time and v + 1 == civil.us_per_day) {
                const zero = try literal(arena, shape, 0);
                return switch (op) {
                    .lt, .ge => S.cmp(arena, col, opSql(op), lo),
                    .le => S.cmp(arena, col, ">=", zero),
                    .gt => S.cmp(arena, col, "<", zero),
                    .eq => S.cmp(arena, col, ">=", lo),
                    .ne => S.cmp(arena, col, "<", lo),
                    else => null,
                };
            }
            return switch (op) {
                .lt, .ge => S.cmp(arena, col, opSql(op), lo),
                .le => S.cmp(arena, col, "<", hi),
                .gt => S.cmp(arena, col, ">=", hi),
                .eq => S.both(arena, col, lo, hi, "AND", ">=", "<"),
                .ne => S.both(arena, col, lo, hi, "OR", "<", ">="),
                else => null,
            };
        },
        .ticks => {
            if (shape != .timestamp) return null;
            const before = ticksBefore(v);
            const upto = ticksBefore(v + 1);
            const t0 = try tickLit(arena, before);
            const t1 = try tickLit(arena, upto);
            return switch (op) {
                .lt => S.cmp(arena, col, "<=", t0),
                .le => S.cmp(arena, col, "<=", t1),
                .gt => S.cmp(arena, col, ">", t1),
                .ge => S.cmp(arena, col, ">", t0),
                .eq => if (upto > before) S.cmp(arena, col, "=", t1) else S.both(arena, col, t0, t1, "AND", ">", "<="),
                .ne => if (upto > before) S.cmp(arena, col, "<>", t1) else S.both(arena, col, t0, t1, "OR", "<=", ">"),
                else => null,
            };
        },
        .unknown => {
            const lo = try literal(arena, shape, v - 1000);
            const hi = try literal(arena, shape, v + 1000);
            return switch (op) {
                .lt, .le => S.cmp(arena, col, "<", hi),
                .gt, .ge => S.cmp(arena, col, ">=", lo),
                .eq => S.both(arena, col, lo, hi, "AND", ">=", "<"),
                else => null,
            };
        },
    }
}

/// The DATETIME literal of the tick the engine reads as `v` microseconds since the
/// epoch, or null where no tick reads so (or it falls outside DATETIME's range).
pub fn tickOf(arena: std.mem.Allocator, v: i64) !?[]const u8 {
    const upto = ticksBefore(v + 1);
    if (upto == ticksBefore(v)) return null;
    return tickLit(arena, upto);
}

/// The last tick, counted from the epoch, the engine reads as earlier than `v`:
/// a `datetime`'s tick `k` of its day reads as `k * 10000 / 3` microseconds, cut.
fn ticksBefore(v: i64) i64 {
    const day = @divFloor(v, civil.us_per_day);
    const m = @mod(v, civil.us_per_day);
    return day * ticks_per_day + @divFloor(3 * m + 9999, 10000) - 1;
}

/// Tick `t` (counted from the epoch) as a DATETIME: its millisecond text, which
/// SQL Server rounds back to that tick, read as a DATETIME2 so no DATEFORMAT bears
/// on it; null outside DATETIME's years 1753 to 9999.
fn tickLit(arena: std.mem.Allocator, t: i64) !?[]const u8 {
    const day = @divFloor(t, ticks_per_day);
    const k = @mod(t, ticks_per_day);
    if (day < first_datetime_day or day > last_day) return null;
    const ms = @divTrunc(10 * k + 1, 3);
    const text = try eval.formatTimestamp(arena, day * civil.us_per_day + ms * 1000);
    return try msgfmt.allocPrint(arena, "CAST(CAST('{s}' AS DATETIME2) AS DATETIME)", .{text});
}

/// `v` as a DATETIME2 or TIME literal, exact to the microsecond; null outside years
/// 1 to 9999 or a day.
fn literal(arena: std.mem.Allocator, shape: Shape, v: i64) !?[]const u8 {
    switch (shape) {
        .timestamp => {
            const day = @divFloor(v, civil.us_per_day);
            if (day < civil.epoch.ce1 or day > last_day) return null;
            return try msgfmt.allocPrint(arena, "CAST('{s}' AS DATETIME2)", .{try eval.formatTimestamp(arena, v)});
        },
        .time => {
            if (v < 0 or v >= civil.us_per_day) return null;
            return try msgfmt.allocPrint(arena, "CAST('{s}' AS TIME)", .{try eval.formatTime(arena, v)});
        },
    }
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

const testing = std.testing;

test "msType: a SQL Server type as its catalog facts spell it" {
    const m = msType("datetime2(8,27,7)").?;
    try testing.expectEqualStrings("datetime2", m.name);
    try testing.expectEqual(@as(i32, 8), m.len);
    try testing.expectEqual(@as(i32, 27), m.precision);
    try testing.expectEqual(@as(i32, 7), m.scale);
    try testing.expectEqual(@as(i32, -1), msType("nvarchar(-1,0,0)").?.len);
    try testing.expect(msType("timestamp(3) without time zone") == null);
    try testing.expect(msType("money") == null);
    try testing.expect(msType("") == null);
    try testing.expect(msType("x(1,2)") == null);
    try testing.expect(legacyText(msType("ntext(16,0,0)").?));
    try testing.expect(!legacyText(msType("varchar(-1,0,0)").?));
}

test "clockOf: datetime by ticks, 7 places cut, smalldatetime and 6 places exact, date and others none" {
    const c = struct {
        fn of(d: []const u8) ?Clock {
            return (clockOf(msType(d).?) orelse return null)[0];
        }
    }.of;
    try testing.expectEqual(Clock.ticks, c("datetime(8,23,3)").?);
    try testing.expectEqual(Clock.exact, c("smalldatetime(4,16,0)").?);
    try testing.expectEqual(Clock.exact, c("datetime2(8,26,6)").?);
    try testing.expectEqual(Clock.cut, c("datetime2(8,27,7)").?);
    try testing.expectEqual(Clock.cut, c("datetimeoffset(10,34,7)").?);
    try testing.expectEqual(Clock.exact, c("time(4,12,3)").?);
    try testing.expectEqual(Clock.cut, c("time(5,16,7)").?);
    try testing.expect(c("date(3,10,0)") == null);
    try testing.expect(c("varchar(10,0,0)") == null);
    try testing.expectEqual(Shape.time, clockOf(msType("time(5,16,7)").?).?[1]);
}

test "stampSql: a datetime meets the engine's microsecond at the tick it reads, both ways round" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const day = civil.daysFromCivil(2024, 1, 1) * civil.us_per_day;
    const tick = struct {
        fn lit(comptime ms: []const u8) []const u8 {
            return "CAST(CAST('2024-01-01 00:00:00" ++ (if (ms.len > 0) "." ++ ms ++ "000" else "") ++ "' AS DATETIME2) AS DATETIME)";
        }
    }.lit;
    const s = struct {
        fn of(al: std.mem.Allocator, op: ast.BinOp, v: i64) ![]const u8 {
            return (try stampSql(al, .ticks, .timestamp, op, "[dt]", v)).?;
        }
    }.of;
    try testing.expectEqualStrings("([dt] = " ++ comptime tick("003") ++ ")", try s(a, .eq, day + 3333));
    try testing.expectEqualStrings("([dt] <= " ++ comptime tick("003") ++ ")", try s(a, .le, day + 3333));
    try testing.expectEqualStrings("([dt] <= " ++ comptime tick("") ++ ")", try s(a, .lt, day + 3333));
    try testing.expectEqualStrings("([dt] > " ++ comptime tick("003") ++ ")", try s(a, .gt, day + 3333));
    try testing.expectEqualStrings("([dt] > " ++ comptime tick("") ++ ")", try s(a, .ge, day + 3333));
    try testing.expectEqualStrings("([dt] = " ++ comptime tick("007") ++ ")", try s(a, .eq, day + 6666));
    try testing.expectEqualStrings("([dt] > " ++ comptime tick("003") ++ " AND [dt] <= " ++ tick("003") ++ ")", try s(a, .eq, day + 3334));
    try testing.expectEqualStrings("([dt] <= " ++ comptime tick("") ++ " OR [dt] > " ++ tick("") ++ ")", try s(a, .ne, day + 3000));
    try testing.expectEqualStrings("([dt] <> " ++ comptime tick("007") ++ ")", try s(a, .ne, day + 6666));
    try testing.expectEqualStrings("([dt] <= CAST(CAST('2023-12-31 23:59:59.997000' AS DATETIME2) AS DATETIME))", try s(a, .lt, day));
    try testing.expectEqualStrings("([dt] = " ++ comptime tick("") ++ ")", try s(a, .eq, day));
    try testing.expect((try stampSql(a, .ticks, .timestamp, .lt, "[dt]", civil.daysFromCivil(1753, 1, 1) * civil.us_per_day)) == null);
    try testing.expectEqualStrings(comptime tick("007"), (try tickOf(a, day + 6666)).?);
    try testing.expect((try tickOf(a, day + 6667)) == null);
    try testing.expect((try tickOf(a, civil.daysFromCivil(1700, 1, 1) * civil.us_per_day)) == null);
}

test "stampSql: a 7th place reaches the next microsecond, an exact clock sends the literal, an unknown one a millisecond wider" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const v = civil.daysFromCivil(2024, 1, 1) * civil.us_per_day + 5;
    const lo = "CAST('2024-01-01 00:00:00.000005' AS DATETIME2)";
    const hi = "CAST('2024-01-01 00:00:00.000006' AS DATETIME2)";
    try testing.expectEqualStrings("([d] >= " ++ lo ++ " AND [d] < " ++ hi ++ ")", (try stampSql(a, .cut, .timestamp, .eq, "[d]", v)).?);
    try testing.expectEqualStrings("([d] < " ++ lo ++ " OR [d] >= " ++ hi ++ ")", (try stampSql(a, .cut, .timestamp, .ne, "[d]", v)).?);
    try testing.expectEqualStrings("([d] < " ++ hi ++ ")", (try stampSql(a, .cut, .timestamp, .le, "[d]", v)).?);
    try testing.expectEqualStrings("([d] >= " ++ hi ++ ")", (try stampSql(a, .cut, .timestamp, .gt, "[d]", v)).?);
    try testing.expectEqualStrings("([d] < " ++ lo ++ ")", (try stampSql(a, .cut, .timestamp, .lt, "[d]", v)).?);
    try testing.expectEqualStrings("([d] <= " ++ lo ++ ")", (try stampSql(a, .exact, .timestamp, .le, "[d]", v)).?);
    const end = civil.us_per_day - 1;
    try testing.expectEqualStrings("([t] >= CAST('00:00:00' AS TIME))", (try stampSql(a, .cut, .time, .le, "[t]", end)).?);
    try testing.expectEqualStrings("([t] < CAST('00:00:00' AS TIME))", (try stampSql(a, .cut, .time, .gt, "[t]", end)).?);
    try testing.expectEqualStrings("([t] < CAST('00:00:00.000006' AS TIME))", (try stampSql(a, .cut, .time, .le, "[t]", 5)).?);
    try testing.expectEqualStrings("([d] < CAST('2024-01-01 00:00:00.001005' AS DATETIME2))", (try stampSql(a, .unknown, .timestamp, .le, "[d]", v)).?);
    try testing.expectEqualStrings("([d] >= CAST('2023-12-31 23:59:59.999005' AS DATETIME2))", (try stampSql(a, .unknown, .timestamp, .gt, "[d]", v)).?);
    try testing.expect((try stampSql(a, .unknown, .timestamp, .ne, "[d]", v)) == null);
    try testing.expect((try stampSql(a, .cut, .timestamp, .le, "[d]", civil.daysFromCivil(9999, 12, 31) * civil.us_per_day + civil.us_per_day - 1)) == null);
}
