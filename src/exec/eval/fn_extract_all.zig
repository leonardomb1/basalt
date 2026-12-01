//! `regexp_extract_all(text, pattern[, group])`: every match of the pattern, left to
//! right and none overlapping, as a LIST(STRING): the whole match, or the text of
//! the numbered group, NULL where that group took no part in the match. A match
//! that takes nothing is kept, and the search goes on one character past it, so
//! `x*` over `abc` gives four empty matches, one before each character and one at
//! the end. No match is an empty list; a NULL text or pattern is NULL. The group
//! is a literal number of a group the pattern holds, as `regexp_extract`'s is; a
//! pattern that is not a literal is compiled for each row from the thread's cache,
//! and a row whose pattern lacks the group fails.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const regex = @import("../regex.zig");
const Type = @import("../../lang/types.zig").Type;
const eval = @import("../eval.zig");
const EvalError = eval.EvalError;
const TypeCtx = eval.TypeCtx;
const TypeError = eval.TypeError;
const charWidth = @import("strings.zig").charWidth;
const support = @import("support.zig");
const fn_split = @import("fn_split.zig");
const TextList = fn_split.TextList;

const match_type = Type.init(.string);
const group_type = Type.init(.string).asNullable();
const matches_type = Type{ .kind = .array, .elem = &match_type, .nullable = true };
const groups_type = Type{ .kind = .array, .elem = &group_type, .nullable = true };

pub fn typing(self: *TypeCtx, c: ast.Expr.Call) TypeError!Type {
    try @import("fn_typing.zig").typing.regexpGroup(self, c);
    const t = try self.argType(c, 0);
    const p = try self.argType(c, 1);
    return listType(c).withNull(t.nullable or p.nullable or t.unknown or p.unknown);
}

/// A group's text may be NULL, the whole match's never.
fn listType(c: ast.Expr.Call) Type {
    return if (groupOf(c) == 0) matches_type else groups_type;
}

fn groupOf(c: ast.Expr.Call) usize {
    return if (c.args.len == 3) @intCast(c.args[2].int_lit) else 0;
}

const Forms = fn_split.TextsOf(extractAll, listType);
pub const rowFn = Forms.rowFn;
pub const vecFn = Forms.vecFn;

/// Every match of `p` in `s`, the group's text of each, appended to `out`.
fn extractAll(out: *TextList, s: []const u8, p: []const u8, c: ast.Expr.Call) EvalError!void {
    const group = groupOf(c);
    const re = support.cachedRegex(p) catch |e| return support.regexErr(e);
    if (group >= re.ngroups) return support.failWith(error.CastFailed, "regexp_extract_all: group {d} is not in the pattern `{s}`", .{ group, support.clip(p) });
    var caps: regex.Captures = undefined;
    var at: usize = 0;
    while (at <= s.len) {
        const span = (re.find(s, at, &caps) catch |e| return support.regexErr(e)) orelse break;
        if (caps[group]) |g| try out.push(s[g[0]..g[1]]) else try out.pushNull();
        at = span[1];
        if (span[0] == span[1]) at += if (at < s.len) charWidth(s, at) else 1;
    }
}

const testing_util = @import("testing_util.zig");

test "regexp_extract_all: every match left to right, a group's text or NULL, empty matches one character apart, an empty list for none" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const nested = @import("../nested.zig");
    for ([_][2][]const u8{
        .{ "regexp_extract_all('0,30 X 2,75M = 3,13M', '\\d+,\\d+')", "[\"0,30\",\"2,75\",\"3,13\"]" },
        .{ "regexp_extract_all('0,30 X 2,75M = 3,13M', '(\\d+),(\\d+)', 2)", "[\"30\",\"75\",\"13\"]" },
        .{ "regexp_extract_all('abc', 'x*')", "[\"\",\"\",\"\",\"\"]" },
        .{ "regexp_extract_all('abc', 'b*')", "[\"\",\"b\",\"\",\"\"]" },
        .{ "regexp_extract_all('aab', 'a*')", "[\"aa\",\"\",\"\"]" },
        .{ "regexp_extract_all('ab', 'x|$')", "[\"\"]" },
        .{ "regexp_extract_all('ação', 'x*')", "[\"\",\"\",\"\",\"\",\"\"]" },
        .{ "regexp_extract_all('ação é', '.')", "[\"a\",\"ç\",\"ã\",\"o\",\" \",\"é\"]" },
        .{ "regexp_extract_all('ab', '(x)?b', 1)", "[null]" },
        .{ "regexp_extract_all('a1b22c333', '([a-z])(\\d+)', 2)", "[\"1\",\"22\",\"333\"]" },
        .{ "regexp_extract_all('abc', 'z')", "[]" },
        .{ "regexp_extract_all('', 'a')", "[]" },
        .{ "regexp_extract_all('', '')", "[\"\"]" },
        .{ "regexp_extract_all('foo bar baz', '\\b\\w')", "[\"f\",\"b\",\"b\"]" },
        .{ "regexp_extract_all('aaa', '^a')", "[\"a\"]" },
    }) |cs| {
        errdefer std.debug.print("{s}\n", .{cs[0]});
        try std.testing.expectEqualStrings(cs[1], try nested.jsonText(a, (try testing_util.evalLit(a, cs[0])).nested));
    }
    try std.testing.expect((try testing_util.evalLit(a, "regexp_extract_all(NULL, 'a')")).isNull());
    try std.testing.expect((try testing_util.evalLit(a, "regexp_extract_all('a', NULL)")).isNull());
    try std.testing.expectEqual(@as(i64, 3), (try testing_util.evalLit(a, "cardinality(regexp_extract_all('a-b-c', '[a-z]'))")).int);
    try std.testing.expectEqual(@as(i64, 0), (try testing_util.evalLit(a, "cardinality(regexp_extract_all('a-b-c', '\\d'))")).int);
    try std.testing.expectEqualStrings("b", (try testing_util.evalLit(a, "regexp_extract_all('a-b-c', '[a-z]')[2]")).string);
    try std.testing.expectError(error.CastFailed, testing_util.evalLit(a, "regexp_extract_all('ab', concat('(a)', 'b'), 2)"));
    try std.testing.expectEqualStrings("regexp_extract_all: group 2 is not in the pattern `(a)b`", support.takeFailure(error.CastFailed).?);
}

test "regexp_extract_all's kernel gives each row the matches its row form does; check refuses a group the pattern lacks" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const types = @import("../../lang/types.zig");
    const column = @import("../column.zig");
    const Batch = @import("../batch.zig").Batch;
    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    for ([_]?[]const u8{ "0,30 X 2,75M = 3,13M", null, "", "x1y22", "ação 12 é3", "no digits" }) |w| try sb.append(if (w) |x| .{ .string = x } else .null);
    var pb = column.Builder.init(a, Type.init(.string).asNullable());
    for ([_]?[]const u8{ "\\d+", "a", null, "[a-z]", "\\w+", "(z)?d" }) |w| try pb.append(if (w) |x| .{ .string = x } else .null);
    var cols = [_]column.Column{ try sb.finish(), try pb.finish() };
    const schema = types.Schema{ .fields = &.{ .{ .name = "s", .ty = cols[0].ty }, .{ .name = "p", .ty = cols[1].ty } } };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 6 };
    try testing_util.expectVecMatchesRows(a, batch, &.{ "regexp_extract_all(s, '\\d+')", "regexp_extract_all(s, '(\\d)(\\d)?', 2)", "cardinality(regexp_extract_all(s, '\\b'))", "regexp_extract_all(lower(s), 'x*')", "regexp_extract_all(s, p)" }, true);
    var diag: @import("../../lang/sql_parser.zig").Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var ctx = TypeCtx{ .schema = schema, .arena = a };
    try std.testing.expectError(error.TypeError, ctx.typeOf(try @import("../../lang/sql_parser.zig").parseExprStr(a, "regexp_extract_all(s, '(a)', 2)", &diag)));
    try std.testing.expectEqualStrings("`regexp_extract_all` group 2 is not in the pattern", ctx.msg);
    const t = try ctx.typeOf(try @import("../../lang/sql_parser.zig").parseExprStr(a, "regexp_extract_all(s, '(a)?b', 1)", &diag));
    try std.testing.expectEqual(types.TypeKind.array, t.kind);
    try std.testing.expect(t.elem.?.nullable);
    try std.testing.expect(!(try ctx.typeOf(try @import("../../lang/sql_parser.zig").parseExprStr(a, "regexp_extract_all(s, 'b')", &diag))).elem.?.nullable);
}
