//! What the evaluators share: the per-thread field and regex caches, the failure
//! note a failed cast leaves for its error message, and the order of values.

const EvalError = @import("../eval.zig").EvalError;
const Type = @import("../../lang/types.zig").Type;
const asDecimal = @import("../decimal_ops.zig").asDecimal;
const asDecimalValue = @import("../decimal_ops.zig").asDecimalValue;
const parseIntStrict = @import("cast.zig").parseIntStrict;
const Value = @import("../value.zig").Value;
const ast = @import("../../lang/ast.zig");
const fmt_bound = @import("format.zig").fmt_bound;
const msgfmt = @import("../../base/msgfmt.zig");
const url_text = @import("../../base/url.zig");
const parseDateText = @import("time.zig").parseDateText;
const parseTimestampText = @import("time.zig").parseTimestampText;
const parseIsoTime = @import("time.zig").parseIsoTime;
const regex = @import("../regex.zig");
const std = @import("std");
const types = @import("../../lang/types.zig");
const valueToString = @import("format.zig").valueToString;
const evalLit = @import("testing_util.zig").evalLit;
const formatTimestamp = @import("format.zig").formatTimestamp;
const us_per_day = @import("../../base/civil.zig").us_per_day;

threadlocal var field_memo: [8]usize = @splat(0);

/// Hashes length, first and last byte (names like `col36`..`col39` share the
/// first two) into the memo. A qualified name skips the memo, which is by name alone.
pub fn fieldIndex(schema: types.Schema, q: ast.QualName) ?usize {
    if (q.parts.len > 1) return schema.resolve(q.parts);
    const name = lastPart(q);
    if (name.len == 0) return schema.indexOf(name);
    const slot = (name.len *% 31 +% name[0] *% 7 +% name[name.len - 1]) & (field_memo.len - 1);
    const cached = field_memo[slot];
    if (cached < schema.fields.len and std.mem.eql(u8, schema.fields[cached].name, name)) return cached;
    const idx = schema.indexOf(name) orelse return null;
    field_memo[slot] = idx;
    return idx;
}

/// Where a dotted name no column has reads from: a struct column, by its name or
/// its table's (`s.f`, `t.s.f`), then each further part one field of the struct
/// before it. Struct paths come after columns, so a table's column always wins.
pub const StructPath = struct { col: usize, fields: []const []const u8 };

pub fn structPath(schema: types.Schema, q: ast.QualName) ?StructPath {
    if (q.parts.len < 2) return null;
    var k: usize = @min(q.parts.len - 1, 2);
    while (k >= 1) : (k -= 1) {
        const at = schema.resolve(q.parts[0..k]) orelse continue;
        if (schema.fields[at].ty.kind != .@"struct") continue;
        if (pathType(schema.fields[at].ty, q.parts[k..]) != null) return .{ .col = at, .fields = q.parts[k..] };
    }
    return null;
}

/// The type struct type `t` gives the field path `fields`, null when one is missing.
pub fn pathType(t: Type, fields: []const []const u8) ?Type {
    var cur = t;
    for (fields) |name| {
        if (cur.kind != .@"struct") return null;
        const f = for (cur.fields orelse return null) |x| {
            if (std.mem.eql(u8, x.name, name)) break x;
        } else return null;
        cur = f.ty.withNull(f.ty.nullable or cur.nullable);
    }
    return cur;
}

/// The column `q` reads in `batch`: its own, or a struct path's field column, which
/// is null wherever the struct is (every nested builder keeps a null parent's
/// children null).
pub fn fieldColumn(batch: anytype, q: ast.QualName) ?@import("../column.zig").Column {
    if (fieldIndex(batch.schema.*, q)) |i| return batch.columns[i];
    const p = structPath(batch.schema.*, q) orelse return null;
    var col = batch.columns[p.col];
    for (p.fields) |name| {
        const k = for (col.ty.fields orelse return null, 0..) |f, i| {
            if (std.mem.eql(u8, f.name, name)) break i;
        } else return null;
        col = col.data.nested.body.fields[k];
    }
    return col;
}

pub fn lastPart(q: ast.QualName) []const u8 {
    return q.parts[q.parts.len - 1];
}

pub fn isNum(v: Value) bool {
    return v == .int or v == .float or v == .decimal;
}

pub fn toF64(v: Value) f64 {
    return switch (v) {
        .int => |x| @floatFromInt(x),
        .float => |x| x,
        .decimal => |d| d.toF64(),
        else => 0,
    };
}

/// The f64 a number hashes and meets a float as (`Decimal.keyF64`).
pub fn keyF64(v: Value) f64 {
    return if (v == .decimal) v.decimal.keyF64() else toF64(v);
}

/// The thread's compiled pattern, in `buf` with its text; the pattern's first reuse
/// adds its DFA in what is left of `buf` (`regex.Regex.addDfa`), so a pattern that
/// changes every row never builds one.
const RegexCache = struct {
    buf: [16 * 1024]u8 = undefined,
    fba: std.heap.FixedBufferAllocator = undefined,
    src: []const u8 = undefined,
    re: regex.Regex = undefined,
    icase: bool = false,
    valid: bool = false,
    reused: bool = false,
};

threadlocal var regex_cache: RegexCache = .{};

threadlocal var fail_note: struct { err: ?anyerror = null, buf: [1024]u8 = undefined, len: usize = 0 } = .{};

pub fn explain(e: anyerror, msg: []const u8) anyerror {
    keepNote(e, msg);
    return e;
}

/// Keeps `msg` as the thread's note for `e`, any URL in it without its login or
/// query values.
fn keepNote(e: anyerror, msg: []const u8) void {
    const n = &fail_note;
    n.len = url_text.shownIn(&n.buf, msg).len;
    n.err = e;
}

pub inline fn failWith(e: EvalError, comptime fmt: []const u8, args: anytype) EvalError {
    return failArgs(e, fmt, &msgfmt.list(fmt, &args));
}

fn failArgs(e: EvalError, fmt: []const u8, args: msgfmt.Args) EvalError {
    @branchHint(.cold);
    var text: [4096]u8 = undefined;
    keepNote(e, msgfmt.clipRender(&text, fmt, args));
    return e;
}

/// A CAST failure naming the value and target, with the format a date or time is
/// read in, since that is what a file in another convention trips over.
pub fn castFailure(arena: std.mem.Allocator, v: Value, ty: Type) EvalError {
    const text = clip(valueToString(arena, v) catch "?");
    if (ty.isNested()) {
        var name = std.Io.Writer.Allocating.init(arena);
        ty.writeName(&name.writer, .upper) catch return error.OutOfMemory;
        return failWith(error.CastFailed, "CAST: '{s}' does not fit {s}", .{ text, name.written() });
    }
    const want: []const u8 = switch (ty.kind) {
        .int => "an INT",
        .float => "a FLOAT",
        .bool => "a BOOL",
        .decimal => "a DECIMAL",
        .date => "a DATE (YYYY-MM-DD; strptime reads other formats)",
        .timestamp => "a TIMESTAMP (YYYY-MM-DD HH:MM:SS; strptime reads other formats)",
        .time => "a TIME (HH:MM[:SS])",
        else => @tagName(ty.kind),
    };
    if (ty.kind == .decimal) {
        if (isNum(v) or asDecimalValue(v) != null)
            return failWith(error.CastFailed, "CAST: '{s}' does not fit DECIMAL({d},{d})", .{ text, ty.precision, ty.scale });
        return failWith(error.CastFailed, "CAST: '{s}' is not a DECIMAL({d},{d})", .{ text, ty.precision, ty.scale });
    }
    return failWith(error.CastFailed, "CAST: '{s}' is not {s}", .{ text, want });
}

pub inline fn forgetFailure() void {
    if (fail_note.err != null) fail_note.err = null;
}

pub fn takeFailure(e: anyerror) ?[]const u8 {
    const n = &fail_note;
    if (n.err == null or n.err.? != e) return null;
    n.err = null;
    return n.buf[0..n.len];
}

/// `takeFailure` that leaves the account for the next reader, for a caller that only
/// reports the error on its way out.
pub fn peekFailure(e: anyerror) ?[]const u8 {
    const n = &fail_note;
    if (n.err == null or n.err.? != e) return null;
    return n.buf[0..n.len];
}

/// `s` cut to 80 bytes for an error message, never inside a UTF-8 sequence.
pub fn clip(s: []const u8) []const u8 {
    return @import("../jsontext.zig").clipUtf8(s, 80);
}

/// A regex failure as the evaluator raises it: a bad pattern is a CastFailed.
pub fn regexErr(e: regex.Error) EvalError {
    return switch (e) {
        error.OutOfMemory => error.OutOfMemory,
        error.BadPattern => error.CastFailed,
        error.PatternTooComplex => error.PatternTooComplex,
    };
}

/// The entry is invalidated before compiling, so a failed compile never leaves the
/// old pattern under the new key, and `src` is copied into the entry's own buffer.
/// A refused pattern leaves its account (`regex.explain`) as the note of the
/// CastFailed `regexErr` makes of it.
pub fn cachedRegex(pattern: []const u8) regex.Error!regex.Regex {
    return cachedRegexOpts(pattern, .{});
}

pub fn cachedRegexOpts(pattern: []const u8, opts: regex.Options) regex.Error!regex.Regex {
    const c = &regex_cache;
    if (c.valid and c.icase == opts.icase and std.mem.eql(u8, c.src, pattern)) {
        if (!c.reused) c.re.addDfa(c.fba.allocator());
        c.reused = true;
        return c.re;
    }
    c.fba = std.heap.FixedBufferAllocator.init(&c.buf);
    c.valid = false;
    c.reused = false;
    c.icase = opts.icase;
    c.src = c.fba.allocator().dupe(u8, pattern) catch return error.OutOfMemory;
    var why: regex.Why = .{};
    c.re = regex.Regex.compileWhy(c.fba.allocator(), pattern, .{ .icase = opts.icase, .dfa = false }, &why) catch |e| {
        if (e == error.BadPattern) {
            fail_note.len = regex.explain(&fail_note.buf, pattern, why).len;
            fail_note.err = error.CastFailed;
        }
        return e;
    };
    c.valid = true;
    return c.re;
}

/// The instant `now()` and `today()` read, in microseconds since the epoch: the one
/// its statement stamped on the call (`ast.stampClock`), else the system clock's,
/// for an expression evaluated outside a statement.
pub fn clockOf(c: ast.Expr.Call) i64 {
    return c.now_us orelse std.time.microTimestamp();
}

pub const orderF64 = @import("../floatord.zig").orderF64;

/// Bytes compare by content: a null answer here once made MIN/MAX over a bytes
/// column keep the first value forever. Decimals compare exactly with each other
/// and with ints; through f64 they merged distinct 18-digit values in GROUP BY.
/// A date meets a timestamp as its midnight, wherever that falls.
pub fn compareValues(a: Value, b: Value) ?std.math.Order {
    if (isNum(a) and isNum(b)) {
        if (a == .int and b == .int) return std.math.order(a.int, b.int);
        if (a != .float and b != .float) return asDecimal(a).?.order(asDecimal(b).?);
        return orderF64(keyF64(a), keyF64(b));
    }
    if (a == .string and b == .string) return std.mem.order(u8, a.string, b.string);
    if (a == .bytes and b == .bytes) return std.mem.order(u8, a.bytes, b.bytes);
    if (a == .bool and b == .bool) return std.math.order(@intFromBool(a.bool), @intFromBool(b.bool));
    if (a == .timestamp and b == .timestamp) return std.math.order(a.timestamp, b.timestamp);
    if (a == .date and b == .date) return std.math.order(a.date, b.date);
    if (a == .date and b == .timestamp) return std.math.order(@as(i128, a.date) * us_per_day, b.timestamp);
    if (a == .timestamp and b == .date) return std.math.order(a.timestamp, @as(i128, b.date) * us_per_day);
    if (a == .date and b == .string) return std.math.order(@as(i64, a.date), parseDateText(b.string) orelse return null);
    if (a == .string and b == .date) return std.math.order(parseDateText(a.string) orelse return null, @as(i64, b.date));
    if (a == .timestamp and b == .string) return std.math.order(a.timestamp, parseTimestampText(b.string) orelse return null);
    if (a == .string and b == .timestamp) return std.math.order(parseTimestampText(a.string) orelse return null, b.timestamp);
    if (a == .time and b == .time) return std.math.order(a.time, b.time);
    if (a == .time and b == .string) return std.math.order(a.time, parseIsoTime(b.string) orelse return null);
    if (a == .string and b == .time) return std.math.order(parseIsoTime(a.string) orelse return null, b.time);
    if (a == .nested and b == .nested) return @import("../nested.zig").order(a.nested, b.nested);
    return null;
}

pub fn eq(a: []const u8, b: []const u8) bool {
    return std.mem.eql(u8, a, b);
}

pub fn trim(s: []const u8) []const u8 {
    return std.mem.trim(u8, s, " \t\r\n");
}

/// `from_hex`: optional `0x`, either case, 16 digits of range so `to_hex` of a
/// negative round-trips. Junk or overflow is an error, never a null.
pub fn parseHexI64(s: []const u8) EvalError!i64 {
    var t = trim(s);
    if (t.len >= 2 and t[0] == '0' and (t[1] == 'x' or t[1] == 'X')) t = t[2..];
    const bad = "from_hex: '{s}' is not up to 16 hex digits";
    if (t.len == 0) return failWith(error.CastFailed, bad, .{clip(s)});
    for (t) |ch| if (!std.ascii.isHex(ch)) return failWith(error.CastFailed, bad, .{clip(s)});
    const u = std.fmt.parseUnsigned(u64, t, 16) catch return failWith(error.CastFailed, bad, .{clip(s)});
    return @bitCast(u);
}

pub fn toI64(v: Value) i64 {
    return switch (v) {
        .int => |x| x,
        .float => |x| std.math.lossyCast(i64, x),
        .decimal => |d| blk: {
            var q = d.unscaled;
            var s = d.scale;
            while (s > 0) : (s -= 1) q = @divTrunc(q, 10);
            break :blk std.math.lossyCast(i64, q);
        },
        .string => |s| parseIntStrict(trim(s)) orelse 0,
        else => 0,
    };
}

test "toI64 truncates a decimal as it does a float" {
    try std.testing.expectEqual(@as(i64, 2024), toI64(.{ .decimal = .{ .unscaled = 20249, .scale = 1 } }));
    try std.testing.expectEqual(@as(i64, -86400), toI64(.{ .decimal = .{ .unscaled = -864005, .scale = 1 } }));
    try std.testing.expectEqual(@as(i64, 7), toI64(.{ .decimal = .{ .unscaled = 7, .scale = 0 } }));
}

test "compareValues orders across numeric kinds, a date against a timestamp as its midnight, and rejects mixed kinds" {
    try std.testing.expectEqual(std.math.Order.lt, compareValues(.{ .int = 1 }, .{ .float = 1.5 }).?);
    try std.testing.expectEqual(std.math.Order.eq, compareValues(.{ .float = 2.0 }, .{ .int = 2 }).?);
    try std.testing.expectEqual(std.math.Order.gt, compareValues(.{ .decimal = .{ .unscaled = 250, .scale = 2 } }, .{ .int = 2 }).?);
    try std.testing.expectEqual(std.math.Order.lt, compareValues(.{ .string = "a" }, .{ .string = "b" }).?);
    try std.testing.expectEqual(std.math.Order.lt, compareValues(.{ .bool = false }, .{ .bool = true }).?);
    try std.testing.expect(compareValues(.{ .string = "1" }, .{ .int = 1 }) == null);
    try std.testing.expect(compareValues(.{ .bool = true }, .{ .int = 1 }) == null);
    try std.testing.expectEqual(std.math.Order.gt, compareValues(.{ .date = 1 }, .{ .timestamp = 1 }).?);
    try std.testing.expectEqual(std.math.Order.eq, compareValues(.{ .timestamp = us_per_day }, .{ .date = 1 }).?);
    try std.testing.expectEqual(std.math.Order.gt, compareValues(.{ .date = std.math.maxInt(i32) }, .{ .timestamp = std.math.maxInt(i64) }).?);
    try std.testing.expect(compareValues(.{ .date = 1 }, .{ .time = 1 }) == null);
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expect((try evalLit(ar.allocator(), "DATE '1970-01-02' = TIMESTAMP '1970-01-02 00:00:00'")).bool);
}

test "strptime: widths, %y pivot, impossible days, try_ form" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ts = struct {
        fn f(al: std.mem.Allocator, src: []const u8) ![]const u8 {
            return formatTimestamp(al, (try evalLit(al, src)).timestamp);
        }
    }.f;

    try std.testing.expectEqualStrings("2026-10-03 00:00:00", try ts(a, "strptime('03/10/2026', '%d/%m/%Y')"));
    try std.testing.expectEqualStrings("2026-01-03 00:00:00", try ts(a, "strptime('3/1/2026', '%d/%m/%Y')"));
    try std.testing.expectEqualStrings("2024-02-29 13:05:09", try ts(a, "strptime('2024-02-29 13:05:09', '%Y-%m-%d %H:%M:%S')"));
    try std.testing.expectEqualStrings("1969-10-03 00:00:00", try ts(a, "strptime('03/10/69', '%d/%m/%y')"));
    try std.testing.expectEqualStrings("2068-10-03 00:00:00", try ts(a, "strptime('03/10/68', '%d/%m/%y')"));
    try std.testing.expectEqualStrings("2026-10-03 00:00:00", try ts(a, "strptime('100% 03/10/2026', '100%% %d/%m/%Y')"));

    try std.testing.expectError(error.CastFailed, evalLit(a, "strptime('31/02/2026', '%d/%m/%Y')"));
    try std.testing.expectError(error.CastFailed, evalLit(a, "strptime('03/10/2026 x', '%d/%m/%Y')"));
    try std.testing.expectError(error.CastFailed, evalLit(a, "strptime('2026-10-03', '%d/%m/%Y')"));
    try std.testing.expectError(error.CastFailed, evalLit(a, "strptime('03/10/2026 24:00:00', '%d/%m/%Y %H:%M:%S')"));
    try std.testing.expect((try evalLit(a, "try_strptime('31/02/2026', '%d/%m/%Y')")) == .null);
    _ = evalLit(a, "strptime('31/02/2026', '%d/%m/%Y')") catch {};
    try std.testing.expect(takeFailure(error.DivByZero) == null);
    try std.testing.expectEqualStrings("strptime: '31/02/2026' is not a date in '%d/%m/%Y' (try_strptime gives null)", takeFailure(error.CastFailed).?);
    try std.testing.expect(takeFailure(error.CastFailed) == null);
    try std.testing.expect((try evalLit(a, "try_strptime('', '%d/%m/%Y')")) == .null);
}

test "a failed CAST names its value and type, and TRY_CAST leaves no note" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectError(error.CastFailed, evalLit(a, "CAST('03/10/2026' AS DATE)"));
    try std.testing.expectEqualStrings("CAST: '03/10/2026' is not a DATE (YYYY-MM-DD; strptime reads other formats)", takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "CAST('1,5' AS DECIMAL(10,2))"));
    try std.testing.expectEqualStrings("CAST: '1,5' is not a DECIMAL(10,2)", takeFailure(error.CastFailed).?);
    try std.testing.expect((try evalLit(a, "TRY_CAST('x' AS INT)")) == .null);
    try std.testing.expect(takeFailure(error.CastFailed) == null);
    try std.testing.expectError(error.CastFailed, evalLit(a, "CAST('1234.5' AS DECIMAL(4,1))"));
    try std.testing.expectEqualStrings("CAST: '1234.5' does not fit DECIMAL(4,1)", takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "make_date(2023, 2, 29)"));
    try std.testing.expectEqualStrings("make_date: year 2023, month 2, day 29 is not a date", takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "from_hex('')"));
    try std.testing.expectEqualStrings("from_hex: '' is not up to 16 hex digits", takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "repeat('ab', 1000000)"));
    try std.testing.expectEqualStrings("repeat: the result would be 2000000 bytes, past the 1048576-byte string limit", takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "rpad('ab', 2000000, 'x')"));
    try std.testing.expectEqualStrings("rpad: the result would pass the 1048576-byte string limit", takeFailure(error.CastFailed).?);
}

test "DECIMAL arithmetic past 38 digits is a decimal overflow; a product's scale stops at 38" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const nines = "CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))";
    try std.testing.expectError(error.IntOverflow, evalLit(a, nines ++ " + CAST(1 AS DECIMAL(38,0))"));
    try std.testing.expectEqualStrings("decimal overflow: more than 38 digits", takeFailure(error.IntOverflow).?);
    try std.testing.expectError(error.IntOverflow, evalLit(a, nines ++ " * 10"));
    try std.testing.expectEqualStrings("decimal overflow: more than 38 digits", takeFailure(error.IntOverflow).?);
    const tenth = "CAST('0.1' AS DECIMAL(38,10))";
    const p = try evalLit(a, tenth ++ " * " ++ tenth ++ " * " ++ tenth ++ " * " ++ tenth);
    try std.testing.expectEqual(@as(u8, 38), p.decimal.scale);
    try std.testing.expectEqual(std.math.pow(i128, 10, 34), p.decimal.unscaled);
    const one = "CAST('1' AS DECIMAL(38,10))";
    try std.testing.expectError(error.IntOverflow, evalLit(a, one ++ " * " ++ one ++ " * " ++ one ++ " * " ++ one));
}

test "orderF64: a total order over NaN, so comparisons never hit unreachable" {
    const nan = std.math.nan(f64);
    try std.testing.expectEqual(std.math.Order.eq, orderF64(nan, nan));
    try std.testing.expectEqual(std.math.Order.gt, orderF64(nan, 1.0));
    try std.testing.expectEqual(std.math.Order.lt, orderF64(1.0, nan));
    try std.testing.expectEqual(std.math.Order.gt, orderF64(nan, std.math.inf(f64)));
    try std.testing.expectEqual(std.math.Order.eq, orderF64(0.0, -0.0));
    try std.testing.expectEqual(std.math.Order.lt, orderF64(-1.0, 1.0));

    const v_nan = Value{ .float = nan };
    try std.testing.expectEqual(std.math.Order.eq, compareValues(v_nan, v_nan).?);
    try std.testing.expectEqual(std.math.Order.gt, compareValues(v_nan, .{ .int = 9 }).?);
}

test "regexp_replace: the compiled-pattern cache keys on bytes, not on identity" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expectEqualStrings("X-b-c", (try evalLit(a, "regexp_replace('a-b-c', 'a', 'X')")).string);
    try std.testing.expectEqualStrings("a-b-X", (try evalLit(a, "regexp_replace('a-b-c', 'c', 'X')")).string);
    try std.testing.expectEqualStrings("X-b-c", (try evalLit(a, "regexp_replace('a-b-c', 'a', 'X')")).string);

    try std.testing.expectEqualStrings("Xbc", (try evalLit(a, "regexp_replace('abc', '^a', 'X')")).string);
    try std.testing.expectEqualStrings("abX", (try evalLit(a, "regexp_replace('abc', 'c$', 'X')")).string);

    try std.testing.expectEqualStrings("b-a", (try evalLit(a, "regexp_replace('a-b', '(a)-(b)', '\\2-\\1')")).string);
    try std.testing.expectEqualStrings("b-a", (try evalLit(a, "regexp_replace('a-b', '(a)-(b)', '\\2-\\1')")).string);

    try std.testing.expectError(error.CastFailed, evalLit(a, "regexp_replace('abc', '(', 'X')"));
    try std.testing.expectEqualStrings("regular expression `(`: group `(` at position 1 is not closed", takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "regexp_matches('abc', concat('a(?', '<=b)'))"));
    try std.testing.expectEqualStrings("regular expression `a(?<=b)`: lookbehind `(?<=` at position 2 is not supported", takeFailure(error.CastFailed).?);
    try std.testing.expectEqualStrings("Xbc", (try evalLit(a, "regexp_replace('abc', '^a', 'X')")).string);

    try std.testing.expectEqualStrings("abc", (try evalLit(a, "regexp_replace('abc', 'zzz', 'X')")).string);

    var caps: regex.Captures = undefined;
    var pat = "(a)-(b)".*;
    var re = try cachedRegex(&pat);
    try std.testing.expectEqual(@as(?[2]usize, .{ 0, 3 }), try re.find("a-b", 0, &caps));
    pat[1] = 'b';
    pat[5] = 'a';
    re = try cachedRegex(&pat);
    try std.testing.expectEqual(@as(?[2]usize, null), try re.find("a-b", 0, &caps));
    try std.testing.expectEqual(@as(?[2]usize, .{ 0, 3 }), try re.find("b-a", 0, &caps));

    try std.testing.expectError(error.BadPattern, cachedRegex("("));
    re = try cachedRegex("(a)-(b)");
    try std.testing.expect(re.lazy == null);
    re = try cachedRegex("(a)-(b)");
    try std.testing.expect(re.lazy != null);
    try std.testing.expectEqual(@as(?[2]usize, .{ 0, 3 }), try re.find("a-b", 0, &caps));
    try std.testing.expectEqual(@as(?[2]usize, .{ 2, 3 }), caps[2]);
    try std.testing.expectEqual(@as(?[2]usize, null), try re.find("b-a", 0, &caps));
}

test "field resolution: the memo verifies its entry instead of trusting it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const int = types.Type.init(.int);
    const wide = types.Schema{ .fields = &.{
        .{ .name = "col36", .ty = int },
        .{ .name = "col37", .ty = int },
        .{ .name = "col38", .ty = int },
        .{ .name = "col39", .ty = int },
    } };
    const flipped = types.Schema{ .fields = &.{
        .{ .name = "col39", .ty = int },
        .{ .name = "col38", .ty = int },
        .{ .name = "col37", .ty = int },
        .{ .name = "col36", .ty = int },
    } };

    const q = struct {
        fn of(alloc: std.mem.Allocator, name: []const u8) ast.QualName {
            const parts = alloc.alloc([]const u8, 1) catch unreachable;
            parts[0] = name;
            return .{ .parts = parts };
        }
    };

    for (0..3) |_| {
        for ([_][]const u8{ "col36", "col37", "col38", "col39" }, 0..) |name, i| {
            try std.testing.expectEqual(i, fieldIndex(wide, q.of(a, name)).?);
            try std.testing.expectEqual(3 - i, fieldIndex(flipped, q.of(a, name)).?);
        }
    }

    try std.testing.expect(fieldIndex(wide, q.of(a, "nope")) == null);
    try std.testing.expectEqual(@as(usize, 0), fieldIndex(wide, q.of(a, "col36")).?);
    try std.testing.expect(fieldIndex(wide, q.of(a, "nope")) == null);

    const tiny = types.Schema{ .fields = &.{.{ .name = "z", .ty = int }} };
    try std.testing.expectEqual(@as(usize, 3), fieldIndex(wide, q.of(a, "col39")).?);
    try std.testing.expect(fieldIndex(tiny, q.of(a, "col39")) == null);
    try std.testing.expectEqual(@as(usize, 0), fieldIndex(tiny, q.of(a, "z")).?);
}

test "compareValues: decimals order exactly against decimals and ints, at any scale gap" {
    const d = struct {
        fn v(u: i128, s: u8) Value {
            return .{ .decimal = .{ .unscaled = u, .scale = s } };
        }
    }.v;
    try std.testing.expectEqual(std.math.Order.gt, compareValues(d(10000000000000001, 0), d(10000000000000000, 0)).?);
    try std.testing.expectEqual(std.math.Order.lt, compareValues(d(123456789012345678, 8), d(123456789012345679, 8)).?);
    try std.testing.expectEqual(std.math.Order.eq, compareValues(d(150, 2), d(15, 1)).?);
    try std.testing.expectEqual(std.math.Order.gt, compareValues(d(10000000000000001, 0), .{ .int = 10000000000000000 }).?);
    try std.testing.expectEqual(std.math.Order.lt, compareValues(d(1, 200), d(1, 0)).?);
    try std.testing.expectEqual(std.math.Order.gt, compareValues(d(std.math.maxInt(i128), 0), d(-1, 100)).?);
    try std.testing.expectEqual(std.math.Order.lt, compareValues(d(-std.math.maxInt(i128), 0), d(1, 60)).?);
}

test "toI64 trims text as a CAST to INT does" {
    try std.testing.expectEqual(@as(i64, 7), toI64(.{ .string = "\t7\n" }));
    try std.testing.expectEqual(@as(i64, 7), toI64(.{ .string = " 7 " }));
}

test "a failure note naming a URL with a login keeps it without the user and password" {
    try std.testing.expect(explain(error.FileNotFound, "could not open `ftp://bob:hunter2@files.example.com/a.csv`") == error.FileNotFound);
    try std.testing.expectEqualStrings("could not open `ftp://files.example.com/a.csv`", takeFailure(error.FileNotFound).?);
    try std.testing.expect(failWith(error.CastFailed, "CAST: '{s}' is not an INT", .{"sftp://u:pw@h/x?k=v"}) == error.CastFailed);
    try std.testing.expectEqualStrings("CAST: 'sftp://h/x?k=...' is not an INT", takeFailure(error.CastFailed).?);
}

test "clip never cuts a UTF-8 sequence, so the message stays valid text" {
    const s = "a" ** 79 ++ "\u{e9}tail";
    const c = clip(s);
    try std.testing.expect(std.unicode.utf8ValidateSlice(c));
    try std.testing.expectEqualStrings("a" ** 79, c);
    try std.testing.expectEqualStrings("a" ** 80, clip("a" ** 81));
    try std.testing.expectEqualStrings("short", clip("short"));
    const four = "a" ** 78 ++ "\u{1F600}";
    try std.testing.expectEqualStrings("a" ** 78, clip(four));
}
