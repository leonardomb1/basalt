//! `VALUES (e1, e2), (e3, e4)` read as one source. Its columns are `column1`,
//! `column2`, ..., each typed as a positional UNION types its branches (the rows'
//! value types meet, a NULL meeting any); the rows are evaluated once, after the
//! script's values are bound, each value cast to its column's type, and handed out
//! in batches of `batch_rows`.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const conform = @import("../../lang/conform.zig");
const eval = @import("../../exec/eval.zig");
const cast = @import("../../exec/eval/cast.zig");
const column = @import("../../exec/column.zig");
const driver = @import("../../exec/driver.zig");
const op = @import("../../exec/op.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const planErr = @import("../env.zig").planErr;
const analyze = @import("../analyze.zig");

const batch_rows = 8192;

/// A VALUES table's schema, or why its rows have none: a value whose type is only
/// known at run time (`unknown`), or two rows whose values in one column meet in no
/// type (`problem`).
pub const Typed = union(enum) { schema: types.Schema, unknown, problem: []const u8 };

/// The schema of `rows`, typed as written.
pub fn schemaOf(arena: std.mem.Allocator, rows: []const []const *ast.Expr) std.mem.Allocator.Error!Typed {
    const width = rows[0].len;
    const canon = try arena.alloc(types.Schema.Field, width);
    for (canon, 0..) |*f, i| f.* = .{ .name = try std.fmt.allocPrint(arena, "column{d}", .{i + 1}), .ty = types.Type.unknownNull() };
    const row_fields = try arena.alloc(types.Schema.Field, width);
    for (rows, 1..) |row, n| {
        for (row, row_fields, canon) |e, *f, c| {
            var ctx = eval.TypeCtx{ .schema = .{ .fields = &.{} }, .arena = arena };
            f.* = .{ .name = c.name, .ty = ctx.typeOf(e) catch return .unknown };
        }
        switch (try conform.conform(arena, .{ .fields = canon }, .{ .fields = row_fields }, conform.Policy.union_positional, null)) {
            .cols => |cols| for (canon, cols) |*f, c| {
                f.ty = c.ty;
            },
            .problem => |p| return .{ .problem = switch (p) {
                .type => |t| try std.fmt.allocPrint(arena, "VALUES: column {d} (`{s}`) is {s} in the rows before row {d} and {s} in it, with no common type", .{ indexOf(canon, t.name) + 1, t.name, @tagName(t.want.kind), n, @tagName(t.got.kind) }),
                else => "VALUES rows hold one count of values each",
            } },
        }
    }
    for (canon) |*f| if (f.ty.unknown) {
        f.ty = types.Type.init(.string).asNullable();
    };
    return .{ .schema = .{ .fields = canon } };
}

fn indexOf(fields: []const types.Schema.Field, name: []const u8) usize {
    for (fields, 0..) |f, i| if (std.mem.eql(u8, f.name, name)) return i;
    return 0;
}

/// The rows evaluated over the script's bound values and handed out as a source.
pub fn open(env: *Env, rows: []const []const *ast.Expr) !driver.Source {
    const a = env.arena;
    const bound = try a.alloc([]const *ast.Expr, rows.len);
    for (rows, bound) |row, *out| {
        const r = try a.alloc(*ast.Expr, row.len);
        for (row, r) |e, *dst| dst.* = @constCast(try analyze.substExpr(a, e, env.params_expr));
        out.* = r;
    }
    const schema = switch (try schemaOf(a, bound)) {
        .schema => |s| s,
        .unknown => return planErr(env.diag, "VALUES holds values known before the run: literals, parameters and expressions of them"),
        .problem => |why| return planErr(env.diag, why),
    };
    const cols = try a.alloc(column.Column, schema.fields.len);
    for (schema.fields, cols, 0..) |f, *col, ci| {
        var b = try column.Builder.initCapacity(a, f.ty, bound.len);
        for (bound) |row| {
            const v = eval.constEval(a, row[ci], &.{}, &.{}) catch |e| {
                if (e == error.OutOfMemory) return error.OutOfMemory;
                return planErr(env.diag, if (eval.takeFailure(e)) |why| try a.dupe(u8, why) else op.errLabel(e));
            };
            if (v == .null) {
                try b.appendNull();
                continue;
            }
            const typed = cast.castValueTyped(a, v, f.ty) catch |e| {
                if (e == error.OutOfMemory) return error.OutOfMemory;
                return planErr(env.diag, if (eval.takeFailure(e)) |why| try a.dupe(u8, why) else op.errLabel(e));
            };
            try b.append(typed);
        }
        col.* = try b.finish();
    }
    const self = try a.create(Source);
    const sch = try a.create(types.Schema);
    sch.* = schema;
    self.* = .{ .whole = .{ .schema = sch, .columns = cols, .len = bound.len } };
    return .{ .ptr = self, .vtable = &vtable };
}

const Source = struct {
    whole: Batch,
    at: usize = 0,
};

const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

fn schemaFn(ptr: *anyopaque) types.Schema {
    return @as(*Source, @ptrCast(@alignCast(ptr))).whole.schema.*;
}

fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
    const self: *Source = @ptrCast(@alignCast(ptr));
    if (self.at >= self.whole.len) return null;
    const n = @min(batch_rows, self.whole.len - self.at);
    defer self.at += n;
    if (self.at == 0 and n == self.whole.len) return self.whole;
    return try self.whole.slice(arena, self.at, n);
}

fn closeFn(_: *anyopaque) void {}

test "VALUES rows type as a positional UNION's branches: a NULL meets any type, an INT and a DECIMAL widen, text and a number do not meet" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const one = try parser.parseExprStr(a, "1", &pd);
    const half = try parser.parseExprStr(a, "2.5", &pd);
    const nul = try parser.parseExprStr(a, "NULL", &pd);
    const txt = try parser.parseExprStr(a, "'x'", &pd);
    const ok = try schemaOf(a, &.{ &.{ one, nul }, &.{ half, txt } });
    try std.testing.expectEqual(types.TypeKind.decimal, ok.schema.fields[0].ty.kind);
    try std.testing.expectEqual(types.TypeKind.string, ok.schema.fields[1].ty.kind);
    try std.testing.expectEqualStrings("column2", ok.schema.fields[1].name);
    const bad = try schemaOf(a, &.{ &.{one}, &.{txt} });
    try std.testing.expect(bad == .problem);
}
