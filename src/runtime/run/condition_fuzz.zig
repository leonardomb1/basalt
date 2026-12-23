//! Random conditions, ever deeper, in a WHERE and in the filters of a view and a CTE
//! under it, judged by the row evaluator on each condition as written: the engine,
//! which folds what the script's values settle, skips row groups by what is left,
//! tests text by dictionary entry and runs on lanes, keeps the rows of the evaluator
//! and in their order. A row a filter drops meets no filter after it, so a query fails
//! only where the evaluator, taking each row through them in turn, does.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const column = @import("../../exec/column.zig");
const condgen = @import("../../testing/condgen.zig");
const env_mod = @import("../env.zig");
const eval = @import("../../exec/eval.zig");
const parser = @import("../../lang/sql_parser.zig");
const pqwrite = @import("../../format/parquet/write.zig");
const run = @import("../run.zig").run;
const types = @import("../../lang/types.zig");
const Value = @import("../../exec/value.zig").Value;
const ast = @import("../../lang/ast.zig");

const rows = 400;

const schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = types.Type.init(.int) },
    .{ .name = "g", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "uf", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "txt", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "b", .ty = types.Type.init(.bool).asNullable() },
    .{ .name = "x", .ty = types.Type.init(.float).asNullable() },
} };

const leaves = condgen.Leaves{
    .known = &.{ "$r = 'admin'", "$r = 'clerk'", "$m = 0", "$m > 3", "$s = 'U3'", "$r IN ('admin', 'x')", "'a' = 'b'", "1 = 1", "NULL", "true", "false", "upper($r) = 'ADMIN'", "length($s) > 2", "$s LIKE 'U%'", "NULL = $m", "$m BETWEEN 1 AND 9" },
    .row = &.{ "uf = $s", "uf = 'U3'", "uf IN ('U1', $s)", "uf NOT IN ('U1', 'U2')", "uf LIKE 'U1%'", "uf IS NULL", "uf < 'U4'", "uf <> $s", "coalesce(uf, 'zz') = $s", "id < 90", "id = $m", "id >= 350", "id % 3 = 0", "g = $m", "g BETWEEN 2 AND 6", "g IN ($m, 7)", "g IS NULL", "b", "NOT b", "b IS NULL", "x > 0.5", "x IS NULL", "x + 1 > g", "txt = 'bad'", "length(txt) = 3" },
    .failing = &.{ "CAST(txt AS INT) > 50", "CAST(txt AS INT) = $m", "100 / (g - 7) > 2", "1 / $m > 0", "1 / 0 = 1" },
    .subjects = &.{ .{ "$r", "'admin'", "'clerk'" }, .{ "$m", "0", "5" }, .{ "uf", "$s", "'U2'" }, .{ "g", "$m", "3" } },
};

/// The script's LETs as columns ahead of the table's own, for the row evaluator.
const judge_schema = types.Schema{ .fields = [_]types.Schema.Field{
    .{ .name = "r", .ty = types.Type.init(.string) },
    .{ .name = "s", .ty = types.Type.init(.string) },
    .{ .name = "m", .ty = types.Type.init(.int) },
} ++ schema.fields };

fn cell(_: void, a: std.mem.Allocator, i: usize, c: usize) !Value {
    return switch (c) {
        0 => .{ .int = @intCast(i) },
        1 => if (i % 17 == 3) .null else .{ .int = @intCast(i / 40) },
        2 => if (i % 7 == 0) .null else .{ .string = try std.fmt.allocPrint(a, "U{d}", .{i / 50}) },
        3 => if (i % 90 == 89) .{ .string = "bad" } else if (i % 11 == 0) .null else .{ .string = try std.fmt.allocPrint(a, "{d}", .{i % 100}) },
        4 => if (i % 5 == 0) .null else .{ .bool = i % 5 != 1 },
        else => if (i % 13 == 0) .null else .{ .float = @as(f64, @floatFromInt(i % 97)) / 8 },
    };
}

fn letCell(lets: *const [3]Value, _: std.mem.Allocator, _: usize, c: usize) !Value {
    return lets[c];
}

/// What the row evaluator makes of `conds` one after another over `b`: the ids they
/// keep, a line each, and whether one failed on a row it met.
fn judged(a: std.mem.Allocator, conds: []const *const ast.Expr, b: Batch) !struct { ids: []const u8, failed: bool } {
    var ids = std.array_list.Managed(u8).init(a);
    try ids.appendSlice("id\n");
    var failed = false;
    for (0..b.len) |i| {
        const kept = for (conds) |e| {
            const v = eval.evalRow(a, e, b, i) catch |err| {
                _ = eval.takeFailure(err);
                failed = true;
                break false;
            };
            if (v != .bool or !v.bool) break false;
        } else true;
        if (kept) try ids.writer().print("{d}\n", .{i});
    }
    return .{ .ids = ids.items, .failed = failed };
}

/// A new file for a query's rows, in memory where the system has such a folder: a
/// LOAD syncs its file, which on a disk takes far longer than these queries.
fn outFile(a: std.mem.Allocator, base: []const u8) ![]const u8 {
    std.fs.accessAbsolute("/dev/shm", .{ .mode = .read_write }) catch return std.fs.path.join(a, &.{ base, "out.csv" });
    return std.fmt.allocPrint(a, "/dev/shm/basalt-fuzz-{x}.csv", .{std.crypto.random.int(u64)});
}

test "fuzz: conditions ever deeper, in a WHERE, a view and a CTE, keep the rows the row evaluator keeps and fail only where it does" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var keep = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer keep.deinit();
    const base = try tmp.dir.realpathAlloc(keep.allocator(), ".");
    const stored = try condgen.table(keep.allocator(), &schema, rows, {}, cell);
    {
        var w = try pqwrite.Writer.open(keep.allocator(), try std.fs.path.join(keep.allocator(), &.{ base, "t.parquet" }), schema, .snappy, .truncate);
        w.group_rows = 40;
        try w.writeBatch(keep.allocator(), stored);
        try w.close();
    }

    const out = try outFile(keep.allocator(), base);
    defer std.fs.deleteFileAbsolute(out) catch {};

    var budget = @import("../../testing/fuzzutil.zig").Run.start(2000);
    var prng = std.Random.DefaultPrng.init(0xc0de_f011);
    const r = prng.random();
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    while (budget.next()) |n| {
        _ = ar.reset(.retain_capacity);
        const depth = 1 + n % 5;
        const filters = 1 + (n / 5) % 3;
        const role = ([_][]const u8{ "admin", "clerk", "x" })[r.uintLessThan(usize, 3)];
        const state = ([_][]const u8{ "U3", "U6", "zz" })[r.uintLessThan(usize, 3)];
        const m = ([_]i64{ 0, 5, 7 })[r.uintLessThan(usize, 3)];
        var texts: [3][]const u8 = undefined;
        var conds: [3]*const ast.Expr = undefined;
        for (texts[0..filters], conds[0..filters]) |*t, *e| {
            t.* = try condgen.condition(a, r, depth, leaves, r.uintLessThan(u8, 3) == 0);
            var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            e.* = try parser.parseExprStr(a, t.*, &pd);
        }
        const lets = try condgen.table(a, &.{ .fields = judge_schema.fields[0..3] }, rows, &[3]Value{ .{ .string = role }, .{ .string = state }, .{ .int = m } }, letCell);
        const want = try judged(a, conds[0..filters], .{ .schema = &judge_schema, .columns = try std.mem.concat(a, column.Column, &.{ lets.columns, stored.columns }), .len = rows });

        const from = try std.fmt.allocPrint(a, "'{s}/t.parquet'", .{base});
        const query = switch (filters) {
            1 => try std.fmt.allocPrint(a, "LOAD INTO '{s}' AS SELECT id FROM {s} WHERE {s};", .{ out, from, texts[0] }),
            2 => try std.fmt.allocPrint(a, "CREATE VIEW v AS SELECT * FROM {s} WHERE {s};\nLOAD INTO '{s}' AS SELECT id FROM v WHERE {s};", .{ from, texts[0], out, texts[1] }),
            else => try std.fmt.allocPrint(a, "CREATE VIEW v AS SELECT * FROM {s} WHERE {s};\nLOAD INTO '{s}' AS WITH w AS (SELECT * FROM v WHERE {s}) SELECT id FROM w WHERE {s};", .{ from, texts[0], out, texts[1], texts[2] }),
        };
        const script = try std.fmt.allocPrint(a, "LET r = '{s}';\nLET s = '{s}';\nLET m = {d};\n{s}", .{ role, state, m, query });
        for ([_]usize{ 1, 4 }) |threads| {
            var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const prog = try parser.parseSource(a, script, &pd);
            var diag = env_mod.Diag{};
            const ran = if (run(if (n % 16 == 0) std.testing.allocator else std.heap.smp_allocator, prog, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &diag)) |_| true else |_| false;
            const got = if (ran) try std.fs.cwd().readFileAlloc(a, out, 1 << 20) else "";
            if (if (ran) std.mem.eql(u8, got, want.ids) else want.failed) continue;
            std.debug.print("{s}\nat -j {d}: {s}\nwant {s}\ngot {s}\n", .{ script, threads, if (ran) "other rows" else diag.msg, want.ids, got });
            return error.TestUnexpectedResult;
        }
    }
}
