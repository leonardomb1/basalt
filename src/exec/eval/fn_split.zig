//! `string_split(text, delimiter)`: the text cut at each occurrence of the
//! delimiter, as a LIST(STRING) of the pieces between them, the same pieces
//! `CROSS JOIN UNNEST(SPLIT(col, ','))` gives as rows: `'a,,b'` is `['a', '', 'b']`
//! and `''` is `['']`, one empty piece (PostgreSQL's `string_to_array('', ',')` is
//! an empty array). The delimiter is matched as bytes, whole; an empty one fails,
//! as SPLIT's does. A NULL text or delimiter gives NULL; text of another kind is
//! split as it prints, as the text functions read it. The list's builder
//! (`TextList`) and both forms (`TextsOf`) serve `regexp_extract_all` too.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const column = @import("../column.zig");
const Batch = @import("../batch.zig").Batch;
const Bitmap = column.Bitmap;
const Column = column.Column;
const Type = @import("../../lang/types.zig").Type;
const Value = @import("../value.zig").Value;
const eval = @import("../eval.zig");
const EvalError = eval.EvalError;
const TypeCtx = eval.TypeCtx;
const TypeError = eval.TypeError;
const vec = @import("vec.zig");
const Vec = vec.Vec;
const VecError = vec.VecError;
const evalRow = @import("row.zig").evalRow;
const failWith = @import("support.zig").failWith;
const valueToString = @import("format.zig").valueToString;

const piece_type = Type.init(.string);
const list_type = Type{ .kind = .array, .elem = &piece_type, .nullable = true };

pub fn typing(self: *TypeCtx, c: ast.Expr.Call) TypeError!Type {
    if (c.args.len != 2) return self.err("`string_split` takes (text, delimiter)", .{});
    const t = try self.wantText(c, 0);
    const d = try self.wantText(c, 1);
    if (c.args[1].* == .str_lit and c.args[1].str_lit.len == 0) return self.err("`string_split`: the delimiter cannot be empty", .{});
    return list_type.withNull(t.nullable or d.nullable or t.unknown or d.unknown);
}

/// The texts of every row, built as one LIST(STRING) column, a row's texts pushed
/// before its `endRow`; `regexp_extract_all` builds its matches with it too, a
/// group that took no part a NULL text.
pub const TextList = struct {
    pieces: column.BytesAppender,
    offsets: std.array_list.Managed(i32),
    nulls: std.array_list.Managed(usize),
    n: usize = 0,

    pub fn init(arena: std.mem.Allocator, rows: usize) !TextList {
        var offsets = std.array_list.Managed(i32).init(arena);
        try offsets.ensureTotalCapacity(rows + 1);
        offsets.appendAssumeCapacity(0);
        return .{ .pieces = try column.BytesAppender.init(arena, 0), .offsets = offsets, .nulls = .init(arena) };
    }

    pub fn push(self: *TextList, piece: []const u8) !void {
        try self.pieces.push(piece);
        self.n += 1;
    }

    pub fn pushNull(self: *TextList) !void {
        try self.nulls.append(self.n);
        try self.pieces.pushNull();
        self.n += 1;
    }

    pub fn endRow(self: *TextList) !void {
        try self.offsets.append(@intCast(try column.checkSpan(self.n)));
    }

    /// The column, of type `ty` (a list of `ty.elem`), its rows valid where `bm` says.
    pub fn finish(self: *TextList, arena: std.mem.Allocator, bm: Bitmap, ty: Type) !Column {
        var valid = try Bitmap.initFull(arena, self.n);
        for (self.nulls.items) |i| valid.setValid(i, false);
        const offsets = try self.offsets.toOwnedSlice();
        const list = try arena.create(column.Nested);
        list.* = .{ .ty = ty, .body = .{ .list = .{ .offsets = offsets, .child = Column.derived(ty.elem.?.*, self.n, valid, .{ .bytes = try self.pieces.finish() }) } } };
        return Column.derived(ty, offsets.len - 1, bm, .{ .nested = list });
    }
};

/// `text`'s pieces appended to `out`.
fn split(out: *TextList, text: []const u8, delim: []const u8) EvalError!void {
    if (delim.len == 0) return failWith(error.CastFailed, "string_split: the delimiter cannot be empty", .{});
    var it = std.mem.splitSequence(u8, text, delim);
    while (it.next()) |piece| try out.push(piece);
}

/// An argument as the text a text function reads, null for NULL.
pub fn textOf(arena: std.mem.Allocator, v: Value) EvalError!?[]const u8 {
    return switch (v) {
        .null => null,
        .string, .bytes => |s| s,
        else => try valueToString(arena, v),
    };
}

fn splitInto(out: *TextList, text: []const u8, delim: []const u8, _: ast.Expr.Call) EvalError!void {
    return split(out, text, delim);
}

fn splitType(_: ast.Expr.Call) Type {
    return list_type;
}

const Split = TextsOf(splitInto, splitType);
pub const rowFn = Split.rowFn;
pub const vecFn = Split.vecFn;

/// The row form and the kernel of a function of two texts that gives a LIST(STRING),
/// NULL when either text is: `fill(out, a, b, call)` pushes one row's texts and
/// `typeOf(call)` is the list's type.
pub fn TextsOf(comptime fill: fn (*TextList, []const u8, []const u8, ast.Expr.Call) EvalError!void, comptime typeOf: fn (ast.Expr.Call) Type) type {
    return struct {
        pub fn rowFn(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch, row: usize) EvalError!Value {
            const a = (try textOf(arena, try evalRow(arena, c.args[0], batch, row))) orelse return .null;
            const b = (try textOf(arena, try evalRow(arena, c.args[1], batch, row))) orelse return .null;
            var out = try TextList.init(arena, 1);
            try fill(&out, a, b, c);
            try out.endRow();
            const col = try out.finish(arena, try Bitmap.initFull(arena, 1), typeOf(c));
            return .{ .nested = .{ .node = col.data.nested, .row = 0 } };
        }

        pub fn vecFn(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
            const as = try vec.strArg(arena, c.args[0], batch);
            const bs = try vec.strArg(arena, c.args[1], batch);
            const n = batch.len;
            var out = try TextList.init(arena, n);
            var bm = try Bitmap.initFull(arena, n);
            for (0..n) |row| {
                const a = vec.strAt(as, row);
                const b = vec.strAt(bs, row);
                if (a != null and b != null) {
                    try fill(&out, a.?, b.?, c);
                } else bm.setValid(row, false);
                try out.endRow();
            }
            return .{ .col = try out.finish(arena, bm, typeOf(c)) };
        }
    };
}

test "string_split: the pieces between delimiters, an empty one between two, one empty piece of an empty text, NULL of a NULL" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const evalLit = @import("testing_util.zig").evalLit;
    const nested = @import("../nested.zig");
    for ([_][2][]const u8{
        .{ "string_split('a,,b', ',')", "[\"a\",\"\",\"b\"]" },
        .{ "string_split('', ',')", "[\"\"]" },
        .{ "string_split('a,b,', ',')", "[\"a\",\"b\",\"\"]" },
        .{ "string_split('a--b-c', '--')", "[\"a\",\"b-c\"]" },
        .{ "string_split('ação|é', '|')", "[\"ação\",\"é\"]" },
        .{ "string_split(12345, '3')", "[\"12\",\"45\"]" },
    }) |cs| {
        errdefer std.debug.print("{s}\n", .{cs[0]});
        try std.testing.expectEqualStrings(cs[1], try nested.jsonText(a, (try evalLit(a, cs[0])).nested));
    }
    try std.testing.expect((try evalLit(a, "string_split(NULL, ',')")).isNull());
    try std.testing.expect((try evalLit(a, "string_split('a', NULL)")).isNull());
    try std.testing.expectError(error.CastFailed, evalLit(a, "string_split('a', concat(''))"));
    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "cardinality(string_split('a,,b', ','))")).int);
    try std.testing.expectEqualStrings("b", (try evalLit(a, "string_split('a,b', ',')[2]")).string);
}

test "string_split's kernel gives each row the pieces its row form does, and an empty literal delimiter fails check" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const types = @import("../../lang/types.zig");
    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    for ([_]?[]const u8{ "a,b,c", null, "", ",,", "São Paulo,Rio", "x" }) |w| try sb.append(if (w) |x| .{ .string = x } else .null);
    var db = column.Builder.init(a, Type.init(.string).asNullable());
    for ([_]?[]const u8{ ",", ",", null, ",", "o", "" }) |w| try db.append(if (w) |x| .{ .string = x } else .null);
    var cols = [_]Column{ try sb.finish(), try db.finish() };
    const schema = types.Schema{ .fields = &.{ .{ .name = "s", .ty = cols[0].ty }, .{ .name = "d", .ty = cols[1].ty } } };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 6 };
    try @import("testing_util.zig").expectVecMatchesRows(a, batch, &.{ "string_split(s, ',')", "cardinality(string_split(s, ','))", "string_split(lower(s), ',')[1]", "string_split(s, 'a')" }, true);
    try @import("testing_util.zig").expectVecMatchesRows(a, batch, &.{"string_split(s, d)"}, false);
    var diag: @import("../../lang/sql_parser.zig").Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var ctx = TypeCtx{ .schema = schema, .arena = a };
    try std.testing.expectError(error.TypeError, ctx.typeOf(try @import("../../lang/sql_parser.zig").parseExprStr(a, "string_split(s, '')", &diag)));
    try std.testing.expectEqualStrings("`string_split`: the delimiter cannot be empty", ctx.msg);
    const t = try ctx.typeOf(try @import("../../lang/sql_parser.zig").parseExprStr(a, "string_split(s, ',')", &diag));
    try std.testing.expectEqual(types.TypeKind.array, t.kind);
    try std.testing.expectEqual(types.TypeKind.string, t.elem.?.kind);
}
