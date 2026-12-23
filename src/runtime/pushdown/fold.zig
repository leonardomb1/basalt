//! What part of an expression folds to one value before a run: one that reads no
//! column, calls nothing that gives a new value each time (`random()`), and reads
//! no clock the statement has not stamped. SQL pushdown sends such a part as the
//! literal it folds to, and statistics pruning bounds a column by that value, so
//! both fold alike. A condition is also rid of the parts such values settle
//! (`condition`), so `$m = 0 OR id = $m` is pushed and prunes as `id = $m`.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const eval = @import("../../exec/eval.zig");
const mayRaise = @import("hoist.zig").mayRaise;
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

/// Whether `e` calls what gives another value each time it is evaluated.
pub fn isVolatile(e: *const ast.Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const ast.Expr) ?bool {
            return if (n.* == .call and volatile_fns.has(n.call.name)) true else null;
        }
    };
    return ast.anyExpr(e, {}, S.hit);
}

/// Whether `e` calls a function that reads a file (`read_bytes`, `file_size`), which
/// is not folded: `check` reads nothing, and a run reads it once a row asks.
pub fn readsFiles(e: *const ast.Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const ast.Expr) ?bool {
            if (n.* != .call) return null;
            const b = eval.lookupBuiltin(n.call.name) orelse return null;
            return if (b.io) true else null;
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

/// Who reads a condition: a filter, or a CASE's WHEN, which take NULL as FALSE, or
/// an expression that tells the two apart (the operand of a NOT).
pub const Reader = enum { filter, value };

/// The condition `e` without what its constant parts settle, as `by` reads it:
/// `FALSE OR x` is `x`, `FALSE AND x` is FALSE, a CASE whose WHEN is known is the
/// branch it takes, one that is the same constant whatever row it reads is that
/// constant, and one that is TRUE where a test holds and never otherwise is the test.
/// `e` itself when nothing is settled, as for what this returned.
///
/// AND, OR and CASE run left to right and stop once settled, so what would not have
/// run goes with whatever it would have raised; a part that would have run goes only
/// when it cannot fail (`mayRaise`). An AND runs its right side past a NULL and not
/// past a FALSE, so its left is read as a `value` when what is left of the right may
/// fail. A constant that fails to evaluate stays, for the run to report.
pub fn condition(arena: std.mem.Allocator, e: *const ast.Expr, by: Reader) error{OutOfMemory}!*const ast.Expr {
    switch (e.*) {
        .binary => |b| if (joins(b.op)) {
            const r = try condition(arena, b.r, by);
            const l = try condition(arena, b.l, if (b.op == .@"and" and mayRaise(r)) .value else by);
            if (settled(b.op, by, l, r)) |x| return x;
            if (l == b.l and r == b.r) return e;
            return ast.mk(arena, .{ .binary = .{ .op = b.op, .l = @constCast(l), .r = @constCast(r) } });
        },
        .unary => |u| if (u.op == .not) {
            const x = try condition(arena, u.e, .value);
            if (truthOf(x)) |t| return switch (t) {
                .yes => &never,
                .no => &always,
                .unknown => x,
            };
            return if (x == u.e) e else ast.mk(arena, .{ .unary = .{ .op = .not, .e = @constCast(x) } });
        },
        .cond => |c| {
            const when = try condition(arena, c.cond, .filter);
            const then = try condition(arena, c.then, by);
            const els = try condition(arena, c.els, by);
            if (truthOf(when)) |t| return if (t == .yes) then else els;
            if (alike(by, then, els) and !mayRaise(when)) return if (by == .filter and untrue(els)) &never else els;
            if (by == .filter and untrue(els)) if (truthOf(then)) |t| if (t == .yes) return when;
            if (when == c.cond and then == c.then and els == c.els) return e;
            return ast.mk(arena, .{ .cond = .{ .cond = @constCast(when), .then = @constCast(then), .els = @constCast(els) } });
        },
        .match => |m| return caseOf(arena, e, m, by),
        .bool_lit, .null_lit => return e,
        else => {},
    }
    return switch ((try known(arena, e)) orelse return e) {
        .bool => |v| if (v) &always else &never,
        .null => &unknown,
        else => e,
    };
}

/// `value`, but for what reads a file.
fn known(arena: std.mem.Allocator, e: *const ast.Expr) error{OutOfMemory}!?Value {
    return if (readsFiles(e)) null else value(arena, e);
}

/// `condition` of the CASE `m` that `e` is: a WHEN known not to hold is dropped, the
/// first known to hold is what every row left takes, with no arm left it is NULL, and
/// arms all of one constant are that constant.
fn caseOf(arena: std.mem.Allocator, e: *const ast.Expr, m: ast.Match, by: Reader) error{OutOfMemory}!*const ast.Expr {
    const subject = if (m.subject) |s| try known(arena, s) else null;
    var arms = std.array_list.Managed(ast.MatchArm).init(arena);
    var changed = false;
    for (m.arms) |arm| {
        var out = arm;
        if (arm.guard) |g| out.guard = @constCast(try condition(arena, g, .filter));
        const holds: ?Truth = if (arm.is_default) .yes else if (out.guard) |g| truthOf(g) else if (subject) |v| try anyEqual(arena, v, arm.pats) else null;
        if (holds) |t| if (t != .yes) {
            changed = true;
            continue;
        };
        out.value = @constCast(try condition(arena, arm.value, by));
        if (holds != null and arms.items.len == 0) return out.value;
        if (holds != null and !arm.is_default) {
            out = .{ .pats = &.{}, .guard = null, .value = out.value, .is_default = true };
            changed = true;
        }
        changed = changed or out.guard != arm.guard or out.value != arm.value;
        try arms.append(out);
        if (holds != null) break;
    }
    if (arms.items.len == 0) return &unknown;
    const out = if (changed) try ast.mk(arena, .{ .match = .{ .subject = m.subject, .arms = arms.items } }) else e;
    const last = arms.items[arms.items.len - 1];
    const els: *const ast.Expr = if (last.is_default) last.value else &unknown;
    for (arms.items) |arm| {
        if (!alike(by, arm.value, els)) return out;
    }
    if (mayRaise(out)) return out;
    return if (by == .filter and untrue(els)) &never else els;
}

/// Whether `a` and `b` are written as one constant to `by`.
fn alike(by: Reader, a: *const ast.Expr, b: *const ast.Expr) bool {
    const at = truthOf(a) orelse return false;
    const bt = truthOf(b) orelse return false;
    return at == bt or (by == .filter and at != .yes and bt != .yes);
}

/// Whether the CASE value `v` equals one of a WHEN's `pats`, as the run compares
/// them; null when a row must tell.
fn anyEqual(arena: std.mem.Allocator, v: Value, pats: []const *ast.Expr) error{OutOfMemory}!?Truth {
    for (pats) |p| {
        const pv = (try known(arena, p)) orelse return null;
        if (v.isNull() or pv.isNull()) continue;
        if (eval.compareValues(v, pv)) |ord| if (ord == .eq) return .yes;
    }
    return .no;
}

const always: ast.Expr = .{ .bool_lit = true };
const never: ast.Expr = .{ .bool_lit = false };
const unknown: ast.Expr = .null_lit;

const Truth = enum { yes, no, unknown };

/// The truth value `e` is written as, or null when it is no constant.
pub fn truthOf(e: *const ast.Expr) ?Truth {
    return switch (e.*) {
        .bool_lit => |v| if (v) .yes else .no,
        .null_lit => .unknown,
        else => null,
    };
}

/// Whether `e` is written as FALSE or NULL, which no filter keeps a row on.
fn untrue(e: *const ast.Expr) bool {
    return if (truthOf(e)) |t| t != .yes else false;
}

fn joins(op: ast.BinOp) bool {
    return op == .@"and" or op == .@"or";
}

/// The AND or OR `l op r` when one side settles it, else null: the value that
/// decides the operator (TRUE for OR, FALSE for AND) is its result, the other one
/// leaves the other side, and NULL, to a filter, is FALSE.
pub fn settled(op: ast.BinOp, by: Reader, l: *const ast.Expr, r: *const ast.Expr) ?*const ast.Expr {
    if (!joins(op)) return null;
    const decides: Truth = if (op == .@"or") .yes else .no;
    const lt = truthOf(l);
    const rt = truthOf(r);
    if (lt) |t| {
        if (t == decides) return l;
        if (t != .unknown) return r;
        if (rt) |u| return if (u == decides) r else l;
        if (by == .filter and op == .@"or") return r;
    }
    if (rt) |t| {
        if (t == decides) return if (mayRaise(l)) null else r;
        if (t != .unknown) return l;
        if (by == .filter and op == .@"or") return l;
    }
    if (by == .filter and op == .@"and") {
        const other = if (lt != null) r else if (rt != null) l else return null;
        if (!mayRaise(other)) return &never;
    }
    return null;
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

test "condition: what a constant settles goes, NULL kept apart from FALSE under NOT, and what may fail stays where it would have run" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../../lang/sql_parser.zig");
    const print = @import("../../lang/print.zig");
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "'a' = 'b' OR uf = 'SP'", "uf = 'SP'" },
        .{ "uf = 'SP' OR 1 = 2", "uf = 'SP'" },
        .{ "'a' = 'a' OR CAST(t AS INT) > 0", "TRUE" },
        .{ "'a' = 'b' AND CAST(t AS INT) > 0", "FALSE" },
        .{ "uf = 'SP' OR true", "TRUE" },
        .{ "CAST(t AS INT) > 0 OR true", "CAST(t AS INT) > 0 OR TRUE" },
        .{ "NULL OR uf = 'SP'", "uf = 'SP'" },
        .{ "NULL AND uf = 'SP'", "FALSE" },
        .{ "NULL AND CAST(t AS INT) > 0", "NULL AND CAST(t AS INT) > 0" },
        .{ "NOT (NULL AND uf = 'SP')", "NOT (NULL AND uf = 'SP')" },
        .{ "NOT (false OR uf = 'SP')", "NOT (uf = 'SP')" },
        .{ "NOT (true AND 1 = 2)", "TRUE" },
        .{ "1 / 0 = 1 OR uf = 'SP'", "1 / 0 = 1 OR uf = 'SP'" },
        .{ "CASE WHEN 'a' = 'b' THEN true ELSE uf = 'SP' END", "uf = 'SP'" },
        .{ "CASE WHEN uf = 'RJ' THEN true WHEN 1 = 1 THEN id = 3 ELSE CAST(t AS INT) > 0 END", "CASE WHEN uf = 'RJ' THEN TRUE ELSE id = 3 END" },
        .{ "CASE 'x' WHEN 'y' THEN true WHEN 'z', 'x' THEN uf = 'SP' END", "uf = 'SP'" },
        .{ "CASE WHEN 1 = 2 THEN uf = 'SP' END", "NULL" },
        .{ "IF(m IS NOT NULL, true, IF(n = 0, false, NULL))", "m IS NOT NULL" },
        .{ "random() < 2 OR uf = 'SP'", "random() < 2 OR uf = 'SP'" },
        .{ "CAST(t AS INT) > 0 AND CASE WHEN uf = 'SP' THEN false ELSE false END AND (1 = 1 OR CAST(t AS INT) > 0)", "CAST(t AS INT) > 0 AND FALSE" },
        .{ "CAST(t AS INT) > 0 AND CASE WHEN uf = 'SP' THEN 1 = 2 ELSE false END AND CAST(t AS INT) > 0", "CAST(t AS INT) > 0 AND FALSE AND CAST(t AS INT) > 0" },
        .{ "NOT CASE WHEN uf = 'SP' THEN true WHEN 1 = 2 THEN CAST(t AS INT) > 0 ELSE true END", "FALSE" },
        .{ "NOT CASE WHEN uf = 'SP' THEN NULL ELSE false END", "NOT CASE WHEN uf = 'SP' THEN NULL ELSE FALSE END" },
        .{ "CASE WHEN uf = 'SP' THEN NULL WHEN 1 = 2 THEN CAST(t AS INT) > 0 ELSE false END", "FALSE" },
    };
    for (cases) |c| {
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, c[0], &pd);
        var got = std.Io.Writer.Allocating.init(a);
        try print.expr(&got.writer, try condition(a, e, .filter));
        var want = std.Io.Writer.Allocating.init(a);
        try print.expr(&want.writer, try parser.parseExprStr(a, c[1], &pd));
        std.testing.expectEqualStrings(want.written(), got.written()) catch |err| {
            std.debug.print("{s}\n", .{c[0]});
            return err;
        };
    }
}

const random_leaves = condgen.Leaves{
    .known = &.{ "true", "false", "NULL", "1 = 1", "1 = 2", "NULL = 1", "'a' = 'b'", "1 / 0 = 1" },
    .row = &.{ "$p", "$q", "$p IS NULL", "$z = 1", "$q IS NOT NULL" },
    .failing = &.{ "1 / $z = 1", "1 / (1 - $z) = 1" },
    .subjects = &.{ .{ "$z", "0", "1" }, .{ "'x'", "'x'", "'y'" }, .{ "NULL", "1", "NULL" }, .{ "'x'", "'z'", "$s" } },
};

const Batch = @import("../../exec/batch.zig").Batch;
const condgen = @import("../../testing/condgen.zig");
const types = @import("../../lang/types.zig");

const every = types.Schema{ .fields = &.{
    .{ .name = "p", .ty = types.Type.init(.bool).asNullable() },
    .{ .name = "q", .ty = types.Type.init(.bool).asNullable() },
    .{ .name = "z", .ty = types.Type.init(.int) },
    .{ .name = "s", .ty = types.Type.init(.string) },
} };

/// Row `i` of the eighteen that hold every value of `every`'s columns together.
fn everyCell(_: void, _: std.mem.Allocator, i: usize, c: usize) !Value {
    const bools = [_]Value{ .{ .bool = true }, .{ .bool = false }, .null };
    return switch (c) {
        0 => bools[i % 3],
        1 => bools[i / 3 % 3],
        2 => .{ .int = @intCast(i / 9) },
        else => .{ .string = if (i < 9) "x" else "y" },
    };
}

/// `e` on row `i`, null when it fails there.
fn valueAt(a: std.mem.Allocator, e: *const ast.Expr, b: Batch, i: usize) ?Value {
    return eval.evalRow(a, e, b, i) catch |err| {
        _ = eval.takeFailure(err);
        return null;
    };
}

test "fuzz: over every value of its columns a condition folds to one a filter keeps the same rows by, or a NOT reads alike, failing exactly where it did" {
    const parser = @import("../../lang/sql_parser.zig");
    var run = @import("../../testing/fuzzutil.zig").Run.start(20_000);
    var prng = std.Random.DefaultPrng.init(0xc09d_f011);
    var held = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer held.deinit();
    const b = try condgen.table(held.allocator(), &every, 18, {}, everyCell);
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    while (run.next()) |n| {
        _ = ar.reset(.retain_capacity);
        const text = try condgen.condition(a, prng.random(), 1 + n % 5, random_leaves, true);
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, text, &pd);
        for ([_]Reader{ .filter, .value }) |by| {
            const f = try condition(a, e, by);
            if (f == e) continue;
            try std.testing.expect(try condition(a, f, by) == f);
            for (0..b.len) |i| {
                const was = valueAt(a, e, b, i);
                const now = valueAt(a, f, b, i);
                const same = if (was == null or now == null) was == null and now == null else if (by == .filter) (was.? == .bool and was.?.bool) == (now.? == .bool and now.?.bool) else std.meta.eql(was.?, now.?);
                if (!same) {
                    std.debug.print("{s}\nas a {t}, row {d} (p, q, z, s) {any} {any} {any} {any}: {any} became {any}\n", .{ text, by, i, try everyCell({}, a, i, 0), try everyCell({}, a, i, 1), try everyCell({}, a, i, 2), try everyCell({}, a, i, 3), was, now });
                    return error.TestUnexpectedResult;
                }
            }
        }
    }
}
