//! What part of an expression folds to one value before a run: one that reads no
//! column, calls nothing that gives a new value each time (`random()`), and reads
//! no clock the statement has not stamped. SQL pushdown sends such a part as the
//! literal it folds to, and statistics pruning bounds a column by that value, so
//! both fold alike.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const eval = @import("../../exec/eval.zig");
const Value = @import("../../exec/value.zig").Value;

/// Whether `e` reads a column (or a lambda's parameter, or a whole row, as a
/// `search` does), calls what gives a new value each time, or reads a clock the
/// statement has not stamped (`now()` is folded only at the statement's instant),
/// so it cannot be folded.
pub fn readsColumn(e: *const ast.Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const ast.Expr) ?bool {
            return switch (n.*) {
                .field, .lambda_var => true,
                .call => |c| if (volatile_fns.has(c.name) or (clock_fns.has(c.name) and c.now_us == null) or std.mem.eql(u8, c.name, "search")) true else null,
                else => null,
            };
        }
    };
    return ast.anyExpr(e, {}, S.hit);
}

/// Whether `e` is a literal, bare or under casts.
pub fn literal(e: *const ast.Expr) bool {
    return switch (e.*) {
        .null_lit, .bool_lit, .int_lit, .float_lit, .dec_lit, .str_lit => true,
        .cast => |c| literal(c.e),
        else => false,
    };
}

/// The value `e` folds to; null when it reads a column (`readsColumn`) or does not
/// evaluate, its failure then taken, so none is left for a later reader to report.
pub fn value(arena: std.mem.Allocator, e: *const ast.Expr) error{OutOfMemory}!?Value {
    if (readsColumn(e)) return null;
    return eval.constEval(arena, e, &.{}, &.{}) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        _ = eval.takeFailure(err);
        return null;
    };
}

const clock_fns = std.StaticStringMap(void).initComptime(.{ .{"now"}, .{"today"} });

const volatile_fns = std.StaticStringMap(void).initComptime(.{ .{"random"}, .{"rand"}, .{"uuid"}, .{"gen_random_uuid"} });

test "value: a constant folds, a column, random(), an unstamped clock or a failed cast does not, and leaves no failure" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try std.testing.expectEqual(@as(i64, 3), (try value(a, try parser.parseExprStr(a, "1 + 2", &pd))).?.int);
    try std.testing.expect((try value(a, try parser.parseExprStr(a, "CAST('2025-12-11' AS DATE)", &pd))).? == .date);
    for ([_][]const u8{ "x + 1", "random()", "now()", "uuid()", "search(*, 'a')" }) |src|
        try std.testing.expect((try value(a, try parser.parseExprStr(a, src, &pd))) == null);
    try std.testing.expect((try value(a, try parser.parseExprStr(a, "CAST('bad' AS DATE)", &pd))) == null);
    try std.testing.expect(eval.takeFailure(error.CastFailed) == null);
}
