//! End-to-end cuts of a parallel GROUP BY that keeps a few groups: the emit stopping
//! at a LIMIT, checked against the whole emit row for row, with EXPLAIN ANALYZE
//! showing the groups emitted.

const std = @import("std");
const basalt = @import("basalt");
const Diag = basalt.env.Diag;
const exec = @import("harness.zig").exec;
const StderrCapture = @import("harness.zig").StderrCapture;

const T = basalt.types.Type;

/// The rows the cut tests read: `k` an INT key whose first 30 values come 352, 344, …
/// times and the rest one to three times, NULL 300 times; `s` the text of `k`; `g`
/// and `f` small cycles; `v` a number; `i` the row's own number. The rows are
/// shuffled so every key is spread across the row groups.
fn writeSkewed(a: std.mem.Allocator, path: []const u8, rows: usize) !void {
    var keys = std.array_list.Managed(?i64).init(a);
    for (1..31) |k| for (0..360 - 8 * k) |_| try keys.append(@intCast(k));
    for (0..300) |_| try keys.append(null);
    var prng = std.Random.DefaultPrng.init(0xc07);
    const rnd = prng.random();
    var light: i64 = 1000;
    while (keys.items.len < rows) : (light += 1) {
        for (0..rnd.intRangeAtMost(usize, 1, 3)) |_| try keys.append(light);
    }
    rnd.shuffle(?i64, keys.items);
    try writeKeys(a, path, keys.items);
}

/// `keys` as the rows of `writeSkewed`'s schema, 4000 rows a row group.
fn writeKeys(a: std.mem.Allocator, path: []const u8, keys: []const ?i64) !void {
    const schema = basalt.types.Schema{ .fields = &.{
        .{ .name = "k", .ty = T.init(.int).asNullable() },
        .{ .name = "s", .ty = T.init(.string).asNullable() },
        .{ .name = "g", .ty = T.init(.int).asNullable() },
        .{ .name = "f", .ty = T.init(.int).asNullable() },
        .{ .name = "v", .ty = T.init(.int).asNullable() },
        .{ .name = "i", .ty = T.init(.int).asNullable() },
    } };
    var w = try basalt.pqwrite.Writer.open(a, path, schema, .snappy, .truncate);
    w.group_rows = 4000;
    var b: [6]basalt.column.Builder = undefined;
    for (&b, schema.fields) |*x, fd| x.* = basalt.column.Builder.init(a, fd.ty);
    for (keys, 0..) |k, r| {
        try b[0].append(if (k) |x| .{ .int = x } else .null);
        try b[1].append(if (k) |x| .{ .string = try std.fmt.allocPrint(a, "s{d}", .{x}) } else .null);
        try b[2].append(.{ .int = @intCast(r % 5) });
        try b[3].append(.{ .int = @intCast(r % 7) });
        try b[4].append(.{ .int = @intCast((r * 13) % 1000) });
        try b[5].append(.{ .int = @intCast(r) });
    }
    var cols: [6]basalt.column.Column = undefined;
    for (&cols, &b) |*c, *x| c.* = try x.finish();
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = keys.len });
    try w.close();
}

/// What `q` (its input `$B`) writes as CSV, run with `opts`.
fn runQ(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, base: []const u8, q: []const u8, opts: basalt.env.RunOptions) ![]u8 {
    const body = try std.mem.replaceOwned(u8, alloc, q, "$B", base);
    defer alloc.free(body);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, body });
    defer alloc.free(script);
    var o = opts;
    o.log = .{ .quiet = true, .summary = .none };
    var diag: Diag = .{};
    _ = try exec(alloc, script, o, &diag);
    return tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
}

/// What `EXPLAIN ANALYZE` of `q` prints, run with `opts`.
fn profileQ(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, base: []const u8, q: []const u8, opts: basalt.env.RunOptions) ![]u8 {
    const body = try std.mem.replaceOwned(u8, alloc, q, "$B", base);
    defer alloc.free(body);
    const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, body });
    defer alloc.free(script);
    var o = opts;
    o.log = .{ .quiet = true, .summary = .none };
    var diag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, o, &diag);
    const prof = try cap.end(alloc);
    _ = res catch |e| {
        alloc.free(prof);
        return e;
    };
    return prof;
}

test "GROUP BY with a LIMIT and no ORDER BY emits only the groups the limit keeps, the rows the whole emit gives, and still fails a SUM past its range" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(ar.allocator(), ".");
    try writeSkewed(ar.allocator(), try std.fs.path.join(ar.allocator(), &.{ base, "t.parquet" }), 40_000);
    const cases = [_]struct { j: usize, q: []const u8, skip: usize, keep: usize }{
        .{ .j = 1, .q = "SELECT k, s, count(*) AS c FROM '$B/t.parquet' GROUP BY k, s", .skip = 0, .keep = 7 },
        .{ .j = 1, .q = "SELECT k, count(*) AS c FROM '$B/t.parquet' WHERE f <> 2 GROUP BY k", .skip = 3, .keep = 5 },
        .{ .j = 4, .q = "SELECT k, sum(CAST(v AS DOUBLE)) AS sv FROM '$B/t.parquet' GROUP BY k", .skip = 2, .keep = 7 },
        .{ .j = 16, .q = "SELECT g, k, min(v) AS mv, sum(CAST(v AS DOUBLE)) AS sv FROM '$B/t.parquet' GROUP BY g, k", .skip = 0, .keep = 9 },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s} at -j {d}\n", .{ c.q, c.j });
        const all = try runQ(alloc, &tmp, base, c.q, .{ .threads = c.j });
        defer alloc.free(all);
        var lines = std.mem.splitScalar(u8, all, '\n');
        var want = std.array_list.Managed(u8).init(alloc);
        defer want.deinit();
        try want.appendSlice(lines.next().?);
        try want.append('\n');
        for (0..c.skip) |_| _ = lines.next();
        for (0..c.keep) |_| {
            try want.appendSlice(lines.next().?);
            try want.append('\n');
        }
        const q = try std.fmt.allocPrint(alloc, "{s} LIMIT {d} OFFSET {d}", .{ c.q, c.keep, c.skip });
        defer alloc.free(q);
        const got = try runQ(alloc, &tmp, base, q, .{ .threads = c.j });
        defer alloc.free(got);
        try std.testing.expectEqualStrings(want.items, got);
        const prof = try profileQ(alloc, &tmp, base, q, .{ .threads = c.j });
        defer alloc.free(prof);
        errdefer std.debug.print("{s}\n", .{prof});
        const emitted = try std.fmt.allocPrint(alloc, "-> {d}   batches", .{c.skip + c.keep});
        defer alloc.free(emitted);
        try std.testing.expect(std.mem.indexOf(u8, prof, emitted) != null);
    }

    var big = std.array_list.Managed(u8).init(alloc);
    defer big.deinit();
    try big.appendSlice("g,x\n");
    for (0..20_000) |r| try big.writer().print("{d},{d}\n", .{ r % 2, if (r % 2 == 1) @as(i64, std.math.maxInt(i64) / 4) else 1 });
    try tmp.dir.writeFile(.{ .sub_path = "big.csv", .data = big.items });
    for ([_]usize{ 1, 4 }) |j| {
        const res = runQ(alloc, &tmp, base, "SELECT g, sum(x) AS s FROM '$B/big.csv' GROUP BY g LIMIT 1", .{ .threads = j, .morsel_bytes = 16 << 10 });
        if (res) |out| {
            alloc.free(out);
            return error.TestExpectedError;
        } else |_| {}
    }
}
