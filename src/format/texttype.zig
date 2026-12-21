//! How a text source types its cells, CSV and XML alike: a column is sniffed from
//! the sample's cells (`Column`), INT if every value is an integer, FLOAT if a
//! number, DATE if an ISO date, else STRING, and every later cell is read as that
//! type by the same rules (`appendCell`), a cell that no longer reads being an error
//! with its location rather than a NULL or a guess. A `+` or a leading zero marks a
//! code, not a number, as does a whole part of 16 digits or more that a FLOAT would
//! not give back (`cell.floatLoses`), and a quoted cell is text.

const std = @import("std");
const types = @import("../lang/types.zig");
const column = @import("../exec/column.zig");
const cell = @import("../exec/cell.zig");
const Value = @import("../exec/value.zig").Value;

pub const Column = struct {
    seen: bool = false,
    all_int: bool = true,
    all_float: bool = true,
    all_date: bool = true,
    scale: u8 = 0,

    /// Notes one sampled cell; an empty unquoted one is a NULL and says nothing.
    pub fn note(c: *Column, raw: []const u8, quoted: bool) void {
        if (quoted) {
            c.seen = true;
            c.all_int = false;
            c.all_float = false;
            c.all_date = false;
            noteScale(c, raw);
        } else if (raw.len > 0) {
            c.seen = true;
            noteScale(c, raw);
            if (c.all_date and !cell.parses(.date, cell.sniffed, raw)) c.all_date = false;
            if (c.all_int and !cell.parses(.int, cell.sniffed, raw)) c.all_int = false;
            if (c.all_float and !cell.parses(.float, cell.sniffed, raw)) c.all_float = false;
        }
    }

    /// The most decimal places of a plain number in the cell (`1.25`, `"-3.5"`), which
    /// a text column carries in its type's `scale` for `SUM` to type its exact result.
    fn noteScale(c: *Column, text: []const u8) void {
        const t = std.mem.trim(u8, text, " ");
        var i: usize = if (t.len > 0 and (t[0] == '-' or t[0] == '+')) 1 else 0;
        var digits: usize = 0;
        var places: ?usize = null;
        while (i < t.len) : (i += 1) {
            if (t[i] >= '0' and t[i] <= '9') {
                digits += 1;
                if (places) |*p| p.* += 1;
            } else if (t[i] == '.' and places == null) {
                places = 0;
            } else return;
        }
        if (digits == 0 or digits > 38) return;
        c.scale = @max(c.scale, @as(u8, @intCast(places orelse 0)));
    }

    /// The column's type from its sampled cells. One with no value at all in a sample
    /// that read the whole input (`whole`) holds only NULLs, so it is of unknown type,
    /// as SQL types a NULL: it compares and unifies with any type and is text where
    /// shown or written. Past the sample it may hold text, so there it stays a string.
    pub fn resolve(c: Column, whole: bool) types.Type {
        if (!c.seen and whole) return .{ .kind = .string, .nullable = true, .unknown = true };
        const k: types.TypeKind = if (!c.seen) .string else if (c.all_int) .int else if (c.all_float) .float else if (c.all_date) .date else .string;
        var t = types.Type.init(k).asNullable();
        if (k == .string) t.scale = c.scale;
        return t;
    }
};

/// Each field's type: the one its sampled cells give it, or text for them all where
/// the read asked for it (`all_varchar`), keeping the scale `SUM` types its result by.
pub fn settle(fields: []types.Schema.Field, cols: []const Column, whole: bool, all_varchar: bool) void {
    for (fields, cols) |*f, c| {
        f.ty = c.resolve(whole);
        if (all_varchar) {
            f.ty = types.Type.init(.string).asNullable();
            f.ty.scale = c.scale;
        }
    }
}

/// Appends a text cell to `b` as its sniffed type (`cell.sniffed`): an empty cell is
/// NULL, or the empty string when it was quoted into a string column; a cell its
/// numeric or date column cannot read is `error.TextTypeMismatch`, never a guess.
pub fn appendCell(b: *column.Builder, raw: []const u8, quoted: bool) !void {
    if (raw.len == 0) return b.append(if (quoted and b.ty.kind == .string) Value{ .string = raw } else .null);
    return cell.converter(b.ty.kind, cell.sniffed)(b, raw);
}

/// Whether `raw` reads as `kind`, as `appendCell` would read it.
pub fn cellParses(kind: types.TypeKind, raw: []const u8) bool {
    return raw.len == 0 or cell.parses(kind, cell.sniffed, raw);
}

test "a sniffed cell types as it did before the sniffer read it through cell.parses" {
    const oldNote = struct {
        fn f(c: *Column, raw: []const u8) void {
            const eval = @import("../exec/eval.zig");
            c.seen = true;
            if (c.all_date and eval.parseIsoDate(raw) == null) c.all_date = false;
            if (cell.codeLooking(raw)) {
                c.all_int = false;
                c.all_float = false;
            } else {
                if (c.all_int and eval.parseIntStrict(raw) == null) c.all_int = false;
                if (c.all_float and (eval.parseFloatStrict(raw) == null or cell.floatLoses(raw))) c.all_float = false;
            }
        }
    }.f;
    const corpus = [_][]const u8{
        "0",                    "7",                   "-7",                  "-0",                  "007",                  "-01",                 "+1",
        "+",                    "-",                   ".",                   ".5",                  "5.",                   "-.5",                 "-5.",
        "1e5",                  "1E-5",                "1.5e-05",             "1e",                  "1e+",                  "nan",                 "NaN",
        "inf",                  "-inf",                "Infinity",            "+inf",                "1_000",                "0x10",                " 1",
        "1 ",                   " 2024-01-05",         "2024-01-05",          "2024-01-05 ",         "2024-1-5",             "2024-02-30",          "0044-03-15 BC",
        "123456789012345678",   "1234567890123456789", "9223372036854775807", "9223372036854775808", "-9223372036854775808", "-123456789012345678", "1234567890.12345",
        "1234567890123456.5",   "0.1",                 "00.5",                "0.",                  "1.2.3",                "abc",                 "1,5",
        "12345678901234567890", "1e400",               "-1e400",              "1e-400",              "\t3",                  "3\r",                 "2024-01-05T00:00",
    };
    for (corpus) |raw| {
        var old = Column{};
        var new = Column{};
        oldNote(&old, raw);
        new.note(raw, false);
        errdefer std.debug.print("cell `{s}`\n", .{raw});
        try std.testing.expectEqual(old.all_int, new.all_int);
        try std.testing.expectEqual(old.all_float, new.all_float);
        try std.testing.expectEqual(old.all_date, new.all_date);
    }
    var rnd = std.Random.DefaultPrng.init(0x5aff);
    const r = rnd.random();
    const alphabet = "0123456789-+.eE_x n";
    var buf: [24]u8 = undefined;
    for (0..200_000) |_| {
        const n = r.intRangeAtMost(usize, 1, buf.len);
        for (buf[0..n]) |*ch| ch.* = alphabet[if (r.boolean()) r.uintLessThan(usize, 10) else r.uintLessThan(usize, alphabet.len)];
        const raw = buf[0..n];
        var old = Column{};
        var new = Column{};
        oldNote(&old, raw);
        new.note(raw, false);
        errdefer std.debug.print("cell `{s}`\n", .{raw});
        try std.testing.expectEqual(old.all_int, new.all_int);
        try std.testing.expectEqual(old.all_float, new.all_float);
        try std.testing.expectEqual(old.all_date, new.all_date);
    }
}

test "a column of signed or long years sniffs as DATE, one of zero-led codes stays text (D3)" {
    for ([_]struct { []const []const u8, types.TypeKind }{
        .{ &.{ "-0044-03-15", "12345-01-02", "2024-01-05" }, .date },
        .{ &.{ "01234-05-06", "02024-01-05" }, .string },
        .{ &.{ "2024-01-05", "-0000-01-01" }, .string },
    }) |c| {
        var col = Column{};
        for (c[0]) |raw| col.note(raw, false);
        try std.testing.expectEqual(c[1], col.resolve(true).kind);
    }
}

/// The kind one cell reads as, for checking `types.widenSample` against `Column`.
fn textCellKind(raw: []const u8, quoted: bool) ?types.TypeKind {
    const eval = @import("../exec/eval.zig");
    if (quoted) return .string;
    if (raw.len == 0) return null;
    if (eval.parseIsoDate(raw) != null) return .date;
    if (cell.codeLooking(raw)) return .string;
    if (eval.parseIntStrict(raw) != null) return .int;
    if (eval.parseFloatStrict(raw) != null) return .float;
    return .string;
}

test "widenSample over per-cell kinds reproduces texttype's Column.resolve" {
    const Cell = struct { []const u8, bool };
    const columns = [_][]const Cell{
        &.{},
        &.{.{ "", false }},
        &.{ .{ "", false }, .{ "", false } },
        &.{.{ "", true }},
        &.{ .{ "1", false }, .{ "2", false } },
        &.{ .{ "1", false }, .{ "2.5", false } },
        &.{ .{ "1.5", false }, .{ "", false }, .{ "7", false } },
        &.{.{ "1", true }},
        &.{ .{ "1", false }, .{ "1", true } },
        &.{.{ "007", false }},
        &.{ .{ "1", false }, .{ "007", false } },
        &.{.{ "+1", false }},
        &.{.{ "-01", false }},
        &.{.{ "0.5", false }},
        &.{.{ "0", false }},
        &.{.{ "1e400", false }},
        &.{.{ "1e5", false }},
        &.{.{ "nan", false }},
        &.{ .{ "nan", false }, .{ "1", false } },
        &.{.{ "inf", false }},
        &.{.{ "-", false }},
        &.{.{ "2020-01-01", false }},
        &.{ .{ "2020-01-01", false }, .{ "2021-12-31", false } },
        &.{ .{ "2020-01-01", false }, .{ "1", false } },
        &.{ .{ "1", false }, .{ "2020-01-01", false } },
        &.{ .{ "2020-01-01", false }, .{ "1.5", false } },
        &.{.{ "0001-01-01", false }},
        &.{ .{ "0001-01-01", false }, .{ "2020-02-29", false } },
        &.{.{ "2020-02-30", false }},
        &.{ .{ "2020-01-01", true }, .{ "2020-01-02", false } },
        &.{.{ "abc", false }},
        &.{ .{ "abc", false }, .{ "1", false } },
        &.{.{ " 1", false }},
        &.{.{ "1 ", false }},
        &.{.{ "true", false }},
        &.{.{ "12:00:00", false }},
        &.{.{ "2020-01-01 10:00:00", false }},
    };
    for (columns) |cells| for ([_]bool{ true, false }) |whole| {
        var c: Column = .{};
        var s: types.Sample = .none;
        for (cells) |x| {
            c.note(x[0], x[1]);
            if (textCellKind(x[0], x[1])) |k| s = types.widenSample(s, k);
        }
        const today = c.resolve(whole);
        const home = if (s.kind()) |k| types.Type.init(k).asNullable() else types.Type.nullColumn(whole);
        try std.testing.expectEqual(today.kind, home.kind);
        try std.testing.expectEqual(today.nullable, home.nullable);
        try std.testing.expectEqual(today.unknown, home.unknown);
    };
}
