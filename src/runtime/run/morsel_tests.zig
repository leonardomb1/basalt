//! The aggregate's results across `-j`: the same queries over a CSV, a Parquet
//! file, a Parquet folder and an NDJSON file cut into many small morsels give
//! byte-identical files at -j 4 and 16, float sums included, and exact ones the
//! same at -j 1, whose one lane runs the serial aggregate. Keys run just past the
//! lane table's and the parallel combine's bounds, single and multi-column, so the
//! parallel merge and the partitioned write run on small inputs.

const std = @import("std");
const column = @import("../../exec/column.zig");
const env_mod = @import("../env.zig");
const met = &@import("../lanes/agg.zig").met;
const by_row_group = &@import("../lanes/grouped.zig").by_row_group;
const shared_windows = &@import("../../exec/op/aggregate/common.zig").opened;
const msgfmt = @import("../../base/msgfmt.zig");
const parser = @import("../../lang/sql_parser.zig");
const pqwrite = @import("../../format/parquet/write.zig");
const run = @import("../run.zig").run;
const types = @import("../../lang/types.zig");

const testing = std.testing;

const rows = 40_000;

const schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = types.Type.init(.int) },
    .{ .name = "k", .ty = types.Type.init(.int) },
    .{ .name = "g", .ty = types.Type.init(.string) },
    .{ .name = "f", .ty = types.Type.init(.float) },
} };

fn key(i: usize) i64 {
    return @intCast((i * 7919) % 17_000);
}

fn group(i: usize) []const u8 {
    return "abcdefg"[i % 7 ..][0..1];
}

/// Mixed magnitudes, so a sum's last bits follow the order it adds in.
fn value(i: usize) f64 {
    const x: f64 = @floatFromInt(i);
    return @as(f64, @floatFromInt(i % 13)) * 1.0e9 + x * 0.001 + 1.0 / (x + 3.0);
}

fn writeCsv(dir: std.fs.Dir, name: []const u8, a: std.mem.Allocator) !void {
    var out = std.array_list.Managed(u8).init(a);
    try out.appendSlice("id,k,g,f\n");
    for (0..rows) |i| try out.writer().print("{d},{d},{s},{d}\n", .{ i, key(i), group(i), value(i) });
    try dir.writeFile(.{ .sub_path = name, .data = out.items });
}

fn writeNdjson(dir: std.fs.Dir, name: []const u8, a: std.mem.Allocator) !void {
    var out = std.array_list.Managed(u8).init(a);
    for (0..rows / 4) |i| try out.writer().print("{{\"id\":{d},\"k\":{d},\"g\":\"{s}\",\"f\":{e}}}\n", .{ i, key(i), group(i), value(i) });
    try dir.writeFile(.{ .sub_path = name, .data = out.items });
}

fn writeParquet(a: std.mem.Allocator, path: []const u8, lo: usize, hi: usize) !void {
    var w = try pqwrite.Writer.open(a, path, schema, .snappy, .truncate);
    w.group_rows = 997;
    var cols: [4]column.Builder = undefined;
    for (&cols, schema.fields) |*c, f| c.* = column.Builder.init(a, f.ty);
    for (lo..hi) |i| {
        try cols[0].append(.{ .int = @intCast(i) });
        try cols[1].append(.{ .int = key(i) });
        try cols[2].append(.{ .string = group(i) });
        try cols[3].append(.{ .float = value(i) });
    }
    var done: [4]column.Column = undefined;
    for (&done, &cols) |*d, *c| d.* = try c.finish();
    try w.writeBatch(a, .{ .schema = &schema, .columns = &done, .len = hi - lo });
    try w.close();
}

/// A query, and whether its every column is exact, so one lane's serial aggregate
/// gives it byte for byte too.
const Query = struct { q: []const u8, exact: bool = false };

const queries = [_]Query{
    .{ .q = "SELECT k, g, SUM(f) AS s, AVG(f) AS m, COUNT(*) AS n, MIN(f) AS lo FROM $IN GROUP BY k, g ORDER BY k, g" },
    .{ .q = "SELECT COUNT(*) AS n, SUM(f) AS s, AVG(f) AS m, VARIANCE(f) AS v, STDDEV(f) AS d FROM $IN" },
    .{ .q = "SELECT g, SUM(f) AS s, COUNT(DISTINCT k) AS dk, MEDIAN(f) AS md FROM $IN GROUP BY g HAVING COUNT(*) > 10 ORDER BY g" },
    .{ .q = "SELECT k, SUM(f) AS s FROM $IN GROUP BY k ORDER BY s DESC, k LIMIT 7" },
    .{ .q = "SELECT l.label, SUM(t.f) AS s, COUNT(*) AS n FROM $IN t JOIN '$B/labels.csv' l ON t.g = l.g GROUP BY l.label ORDER BY l.label" },
    .{ .q = "SELECT id % 3 AS r, SUM(f) AS s FROM $IN WHERE k > 100 GROUP BY r ORDER BY r" },
    .{ .q = "SELECT COUNT(*) AS n, SUM(s) AS t FROM (SELECT g, SUM(f) AS s FROM $IN GROUP BY g) d" },
    .{ .q = "SELECT CAST(k AS VARCHAR) AS ks, CAST(f AS DECIMAL(18,3)) AS fd, COUNT(*) AS n FROM $IN GROUP BY ks, fd ORDER BY ks, fd", .exact = true },
    .{ .q = "SELECT SUM(CAST(f AS DECIMAL(18,3))) AS ds, COUNT(DISTINCT g) AS dg FROM $IN", .exact = true },
    .{ .q = "SELECT k, g, COUNT(*) AS n, MIN(f) AS lo, MAX(id) AS hi, COUNT(DISTINCT id % 5) AS d, MEDIAN(f) AS md FROM $IN GROUP BY k, g HAVING COUNT(*) > 1 ORDER BY k, g", .exact = true },
    .{ .q = "SELECT l.label, COUNT(*) AS n, MAX(t.f) AS mx FROM $IN t JOIN '$B/labels.csv' l ON t.g = l.g GROUP BY l.label ORDER BY l.label", .exact = true },
    .{ .q = "SELECT k, MAX(f) AS mx FROM $IN GROUP BY k ORDER BY mx DESC, k LIMIT 7", .exact = true },
    .{ .q = "SELECT COUNT(*) AS n, MAX(c) AS t FROM (SELECT g, COUNT(*) AS c FROM $IN GROUP BY g) d", .exact = true },
    .{ .q = "SELECT DISTINCT k, g FROM $IN", .exact = true },
    .{ .q = "SELECT DISTINCT g, CAST(k AS VARCHAR) AS ks, f FROM $IN WHERE id % 3 > 0", .exact = true },
    .{ .q = "SELECT DISTINCT * FROM $IN", .exact = true },
    .{ .q = "SELECT DISTINCT g FROM $IN WHERE k > 50 ORDER BY g", .exact = true },
    .{ .q = "SELECT DISTINCT k FROM $IN ORDER BY k DESC LIMIT 9", .exact = true },
    .{ .q = "SELECT id, k, f FROM $IN ORDER BY f DESC, k LIMIT 25", .exact = true },
    .{ .q = "SELECT id, g, k FROM $IN WHERE k > 10 ORDER BY g, k LIMIT 40", .exact = true },
    .{ .q = "SELECT id, k * 2 AS k2, g FROM $IN WHERE k % 3 = 1", .exact = true },
    .{ .q = "SELECT id, g, k FROM $IN ORDER BY g", .exact = true },
    .{ .q = "SELECT id, k, g FROM $IN WHERE k > 100 ORDER BY k DESC, g", .exact = true },
    .{ .q = "SELECT g, id + k AS x FROM $IN ORDER BY g DESC, x LIMIT 30000 OFFSET 3", .exact = true },
    .{ .q = "SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY k) AS rn, SUM(k) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM $IN", .exact = true },
    .{ .q = "SELECT id, RANK() OVER (ORDER BY k DESC) AS r, LAG(f) OVER (PARTITION BY k % 10 ORDER BY id) AS lf FROM $IN WHERE k < 5000", .exact = true },
    .{ .q = "SELECT t.id, l.label FROM $IN t JOIN '$B/labels.csv' l ON t.g = l.g", .exact = true },
    .{ .q = "SELECT t.id, l.label FROM $IN t LEFT JOIN '$B/labels.csv' l ON t.g = l.g WHERE t.k < 500", .exact = true },
};

/// The file `q` writes over `input` at `threads`, morsels of `morsel_bytes`.
fn resultOf(a: std.mem.Allocator, dir: std.fs.Dir, base: []const u8, input: []const u8, q: []const u8, threads: usize, opts: env_mod.RunOptions) ![]const u8 {
    const sel = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, q, "$IN", input), "$B", base);
    const out = try msgfmt.allocPrint(a, "out_{d}.csv", .{threads});
    const script = try msgfmt.allocPrint(a, "LOAD INTO '{s}/{s}' AS {s};", .{ base, out, sel });
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, script, &pd);
    var diag = env_mod.Diag{};
    var o = opts;
    o.threads = threads;
    o.log = .{ .quiet = true, .summary = .none };
    _ = run(testing.allocator, prog, o, &diag) catch |e| {
        std.debug.print("{s}\n{s}\n", .{ script, diag.msg });
        return e;
    };
    return dir.readFileAlloc(a, out, 1 << 24);
}

fn sameAtEveryJ(a: std.mem.Allocator, dir: std.fs.Dir, base: []const u8, inputs: []const []const u8, opts: env_mod.RunOptions) !void {
    var held = true;
    for (inputs) |input| for (queries) |c| {
        const four = try resultOf(a, dir, base, input, c.q, 4, opts);
        const sixteen = try resultOf(a, dir, base, input, c.q, 16, opts);
        if (!std.mem.eql(u8, four, sixteen)) {
            held = false;
            std.debug.print("{s} over {s}: -j 16 differs from -j 4\n", .{ c.q, input });
        }
        if (!c.exact) continue;
        if (!std.mem.eql(u8, four, try resultOf(a, dir, base, input, c.q, 1, opts))) {
            held = false;
            std.debug.print("{s} over {s}: -j 1 differs from -j 4\n", .{ c.q, input });
        }
    };
    try testing.expect(held);
}

test "an aggregate over many morsels is byte-identical at -j 4 and 16, and at -j 1 where exact" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");

    try writeCsv(tmp.dir, "in.csv", a);
    try tmp.dir.writeFile(.{ .sub_path = "labels.csv", .data = "g,label\na,A\nb,B\nc,C\nd,D\ne,E\n" });
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), 0, rows);
    try tmp.dir.makeDir("pf");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "pf", "a.parquet" }), 0, rows / 3);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "pf", "b.parquet" }), rows / 3, rows);
    try writeNdjson(tmp.dir, "in.ndjson", a);

    const inputs = [_][]const u8{
        try msgfmt.allocPrint(a, "'{s}/in.csv'", .{base}),
        try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base}),
        try msgfmt.allocPrint(a, "'{s}/pf/'", .{base}),
        try msgfmt.allocPrint(a, "'{s}/in.ndjson'", .{base}),
    };
    try sameAtEveryJ(a, tmp.dir, base, &inputs, .{ .morsel_bytes = 8 << 10 });
}

test "a grouped aggregate past --op-memory partitions its rows to disk and gives -j 1's result, floats and DISTINCT included" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeCsv(tmp.dir, "in.csv", a);
    const opts = env_mod.RunOptions{ .morsel_bytes = 16 << 10, .op_memory = 1 << 20, .spill_dir = base };

    const q = try msgfmt.allocPrint(a, "SELECT k, COUNT(*) AS n, MIN(id) AS lo, SUM(f) AS s, AVG(f) AS m FROM '{s}/in.csv' GROUP BY k ORDER BY k", .{base});
    const one = try resultOf(a, tmp.dir, base, "", q, 1, opts);
    const four = try resultOf(a, tmp.dir, base, "", q, 4, opts);
    try testing.expectEqualStrings(one, four);
    try testing.expect(std.mem.count(u8, one, "\n") == 17_001);

    const dq = try msgfmt.allocPrint(a, "SELECT k, COUNT(DISTINCT g) AS gs FROM '{s}/in.csv' GROUP BY k ORDER BY k", .{base});
    var roomy = opts;
    roomy.op_memory = 4 << 20;
    try testing.expectEqualStrings(try resultOf(a, tmp.dir, base, "", dq, 1, roomy), try resultOf(a, tmp.dir, base, "", dq, 4, roomy));

    const unordered = try msgfmt.allocPrint(a, "SELECT k, SUM(f) AS s FROM '{s}/in.csv' GROUP BY k", .{base});
    const four_u = try resultOf(a, tmp.dir, base, "", unordered, 4, opts);
    const sixteen_u = try resultOf(a, tmp.dir, base, "", unordered, 16, opts);
    try testing.expectEqualStrings(four_u, sixteen_u);

    const whole = try msgfmt.allocPrint(a, "SELECT COUNT(DISTINCT k) AS ks, SUM(f) AS s FROM '{s}/in.csv'", .{base});
    var fits = opts;
    fits.op_memory = 1 << 30;
    const lanes_fit = try resultOf(a, tmp.dir, base, "", whole, 4, fits);
    try testing.expectEqualStrings(lanes_fit, try resultOf(a, tmp.dir, base, "", whole, 4, opts));
    try testing.expectEqualStrings(lanes_fit, try resultOf(a, tmp.dir, base, "", whole, 8, opts));
}

test "groups that hardly repeat among a lane's rows: the lanes put together what they hold as it fills their memory, so only the groups have to fit, and float sums add up alike at every -j and limit" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const n = 160_000;
    const its = types.Schema{ .fields = &.{
        .{ .name = "k", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "t", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "f", .ty = types.Type.init(.float) },
        .{ .name = "u", .ty = types.Type.init(.int) },
    } };
    var bs: [5]column.Builder = undefined;
    for (&bs, its.fields) |*b, f| b.* = column.Builder.init(a, f.ty);
    var rnd = std.Random.DefaultPrng.init(9);
    const r = rnd.random();
    for (0..n) |i| {
        const k = r.intRangeLessThan(i64, 0, 4000);
        try bs[0].append(if (k == 7) .null else .{ .int = k * 1_000_003 });
        try bs[1].append(.{ .string = try msgfmt.allocPrint(a, "key {d}", .{k}) });
        try bs[2].append(if (i % 11 == 0) .null else .{ .string = ([_][]const u8{ "x", "yy", "zzz" })[i % 3] });
        try bs[3].append(.{ .float = r.float(f64) * 1000 });
        try bs[4].append(.{ .int = r.intRangeLessThan(i64, 0, 100_000) * 977 });
    }
    var cols: [5]column.Column = undefined;
    for (&cols, &bs) |*c, *b| c.* = try b.finish();
    var w = try pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), its, .snappy, .truncate);
    w.group_rows = 16_000;
    try w.writeBatch(a, .{ .schema = &its, .columns = &cols, .len = n });
    try w.close();

    const input = try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base});
    const nowhere = env_mod.RunOptions{ .op_memory = 7 << 20, .spill_dir = try std.fs.path.join(a, &.{ base, "in.parquet" }) };
    const counts = "SELECT k, COUNT(*) AS n, MIN(s) AS lo, MAX(t) AS hi FROM $IN GROUP BY k ORDER BY k";
    const want = try resultOf(a, tmp.dir, base, input, counts, 1, .{});
    try testing.expect(std.mem.count(u8, want, "\n") > 3999);
    for ([_]usize{ 2, 4 }) |j| {
        const before = met.load(.monotonic);
        try testing.expectEqualStrings(want, try resultOf(a, tmp.dir, base, input, counts, j, nowhere));
        try testing.expect(met.load(.monotonic) > before);
    }
    const tight = env_mod.RunOptions{ .op_memory = 4 << 20, .spill_dir = base };
    const q = "SELECT s, t, u, SUM(f) AS x, AVG(f) AS y, MIN(s) AS lo FROM $IN WHERE f < 200 GROUP BY s, t, u ORDER BY s, t, u";
    const sums = try resultOf(a, tmp.dir, base, input, q, 1, .{});
    try testing.expectEqualStrings(sums, try resultOf(a, tmp.dir, base, input, q, 2, .{}));
    try testing.expectEqualStrings(sums, try resultOf(a, tmp.dir, base, input, q, 4, tight));
}

test "keys that rise along the file past what a lane's window over them may hold are grouped as on one lane" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const its = types.Schema{ .fields = &.{ .{ .name = "k", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.int) } } };
    var bs = [_]column.Builder{ column.Builder.init(a, its.fields[0].ty), column.Builder.init(a, its.fields[1].ty) };
    const n = 120_000;
    for (0..n) |i| {
        try bs[0].append(.{ .int = @intCast(i / 6) });
        try bs[1].append(.{ .int = @intCast(i * 7919 % 1000) });
    }
    var cols = [_]column.Column{ try bs[0].finish(), try bs[1].finish() };
    var w = try pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), its, .snappy, .truncate);
    w.group_rows = 3000;
    try w.writeBatch(a, .{ .schema = &its, .columns = &cols, .len = n });
    try w.close();
    const input = try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base});
    const q = "SELECT k + 0 AS k, COUNT(*) AS n, SUM(v) AS s, SUM(v * 2) AS t, MAX(v) AS m, AVG(v) AS a, BIT_XOR(v) AS x FROM $IN GROUP BY k + 0 ORDER BY k";
    const want = try resultOf(a, tmp.dir, base, input, q, 1, .{});
    for (0..3) |_| try testing.expectEqualStrings(want, try resultOf(a, tmp.dir, base, input, q, 4, .{ .op_memory = 6 << 20, .spill_dir = base }));
}

test "a file in the order of a key is grouped a row group at a time, keys two of them share put together, whatever its order and whatever breaks it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const int = types.Type.init(.int).asNullable();
    const text = types.Type.init(.string).asNullable();
    const its = types.Schema{ .fields = &.{
        .{ .name = "up", .ty = int },
        .{ .name = "down", .ty = types.Type.init(.date).asNullable() },
        .{ .name = "txt", .ty = text },
        .{ .name = "first", .ty = int },
        .{ .name = "last", .ty = text },
        .{ .name = "lot", .ty = int },
        .{ .name = "mixed", .ty = int },
        .{ .name = "broken", .ty = int },
        .{ .name = "s", .ty = int },
        .{ .name = "f", .ty = types.Type.init(.float).asNullable() },
        .{ .name = "v", .ty = int },
    } };
    const n = 4_000;
    const per = 200;
    var bs: [11]column.Builder = undefined;
    for (&bs, its.fields) |*b, f| b.* = column.Builder.init(a, f.ty);
    var rnd = std.Random.DefaultPrng.init(3);
    const r = rnd.random();
    var k: i64 = -500;
    for (0..n) |i| {
        if (r.uintLessThan(u8, 4) == 0) k += r.intRangeAtMost(i64, 1, 3);
        const rg: i64 = @intCast(i / per);
        try bs[0].append(.{ .int = k });
        try bs[1].append(.{ .date = @intCast(30_000 - k) });
        try bs[2].append(.{ .string = try msgfmt.allocPrint(a, "a key with a long beginning, longer than any bound a footer keeps whole, {d:0>8}", .{@as(u64, @intCast(k + 500))}) });
        try bs[3].append(if (i < 2 * per + 50) .null else .{ .int = k * 3 });
        try bs[4].append(if (i > n - 3 * per - 7) .null else .{ .string = try msgfmt.allocPrint(a, "{d:0>6}", .{@as(u64, @intCast(k + 500))}) });
        try bs[5].append(.{ .int = if (rg < 5) 1 else if (rg < 12) 2 else @divTrunc(k, 20) + 1000 });
        try bs[6].append(.{ .int = rg * 100 + if (rg & 1 == 0) @as(i64, @intCast(i % per / 2)) + @intFromBool(i % per > 197) else if (i % per < 2) 0 else r.intRangeAtMost(i64, 0, 100) });
        try bs[7].append(.{ .int = rg * 1000 + if (i % per < 140) @as(i64, @intCast(i % per)) else r.intRangeLessThan(i64, 0, 200) });
        try bs[8].append(if (i % 13 == 0) .null else .{ .int = @intCast(i % 5) });
        try bs[9].append(if (i % 17 == 0) .null else .{ .float = r.float(f64) * 1e6 });
        try bs[10].append(.{ .int = r.intRangeLessThan(i64, 0, 50) });
    }
    var cols: [11]column.Column = undefined;
    for (&cols, &bs) |*c, *b| c.* = try b.finish();
    for ([_][]const u8{ "in.parquet", "one.parquet" }, [_]usize{ per, n }) |name, each| {
        var w = try pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, name }), its, .snappy, .truncate);
        w.group_rows = each;
        try w.writeBatch(a, .{ .schema = &its, .columns = &cols, .len = n });
        try w.close();
    }
    const input = try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base});
    const one = try msgfmt.allocPrint(a, "'{s}/one.parquet'", .{base});

    const whole = "COUNT(*) AS n, SUM(v) AS sv, MIN(txt) AS lo, MAX(f) AS hi, MEDIAN(v) AS md, ROUND(SUM(f), 1) AS sf";
    for ([_][]const u8{ "up", "down", "txt", "first", "last", "lot", "mixed", "broken", "s, up", "first, last", "mixed, s" }) |by| {
        const asked = [_][]const u8{
            try msgfmt.allocPrint(a, "SELECT {s}, {s} FROM $IN GROUP BY {s} ORDER BY {s}", .{ by, whole, by, by }),
            try msgfmt.allocPrint(a, "SELECT {s}, COUNT(*) AS n, MAX(v) AS m FROM $IN WHERE v <> 3 GROUP BY {s} HAVING COUNT(*) > 2 ORDER BY n DESC, {s} LIMIT 40", .{ by, by, by }),
            try msgfmt.allocPrint(a, "SELECT COUNT(*) AS g, SUM(n) AS t, MIN(d) AS lo, SUM(d) AS sd FROM (SELECT {s}, COUNT(*) AS n, COUNT(DISTINCT v) AS d FROM $IN GROUP BY {s}) q", .{ by, by }),
        };
        for (asked, 0..) |q, i| {
            errdefer std.debug.print("{s}\n", .{q});
            const before = by_row_group.load(.monotonic);
            const want = try resultOf(a, tmp.dir, base, one, q, 1, .{});
            try testing.expectEqual(before, by_row_group.load(.monotonic));
            for ([_]usize{ 1, 4 }) |j| try testing.expectEqualStrings(want, try resultOf(a, tmp.dir, base, input, q, j, .{}));
            if (i < 2) try testing.expectEqual(before + 2, by_row_group.load(.monotonic));
        }
        const q = try msgfmt.allocPrint(a, "SELECT {s}, SUM(f) AS x, STDDEV(f) AS y FROM $IN GROUP BY {s} ORDER BY {s}", .{ by, by, by });
        try testing.expectEqualStrings(try resultOf(a, tmp.dir, base, input, q, 1, .{}), try resultOf(a, tmp.dir, base, input, q, 4, .{}));
    }
}

test "a footer whose statistics do not hold the rows never splits a group, one of NULL among them: the file is grouped as if it had none, wherever the groups go" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const its = types.Schema{ .fields = &.{ .{ .name = "k", .ty = types.Type.init(.int) }, .{ .name = "v", .ty = types.Type.init(.int) } } };
    const first = 0x1122334455667788;
    const n = 4000;
    const per = 400;
    for ([_]bool{ true, false }) |in_order| {
        var bs = [_]column.Builder{ column.Builder.init(a, its.fields[0].ty), column.Builder.init(a, its.fields[1].ty) };
        for (0..n) |i| {
            const at = if (in_order or i % per == 0) i else i / per * per + (i * 7) % per;
            try bs[0].append(.{ .int = first + 2 * @as(i64, @intCast(at / 2)) });
            try bs[1].append(.{ .int = @intCast(i % 10) });
        }
        var cols = [_]column.Column{ try bs[0].finish(), try bs[1].finish() };
        const path = try std.fs.path.join(a, &.{ base, "in.parquet" });
        var w = try pqwrite.Writer.open(a, path, its, .snappy, .truncate);
        w.group_rows = per;
        try w.writeBatch(a, .{ .schema = &its, .columns = &cols, .len = n });
        try w.close();
        const input = try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base});
        const q = "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM $IN GROUP BY k ORDER BY k";
        const want = try resultOf(a, tmp.dir, base, input, q, 4, .{});
        try testing.expectEqual(1 + n / 2, std.mem.count(u8, want, "\n"));

        const bytes = try tmp.dir.readFileAlloc(a, "in.parquet", 1 << 24);
        const footer = bytes[bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little) ..];
        const most: i64 = first + 2 * per - 2;
        const wrong: i64 = most - 6;
        try testing.expect(std.mem.replace(u8, footer, std.mem.asBytes(&most), std.mem.asBytes(&wrong), footer) > 0);
        try tmp.dir.writeFile(.{ .sub_path = "in.parquet", .data = bytes });
        const before = by_row_group.load(.monotonic);
        for ([_]usize{ 1, 4 }) |j| try testing.expectEqualStrings(want, try resultOf(a, tmp.dir, base, input, q, j, .{}));
        try testing.expectEqual(before, by_row_group.load(.monotonic));
        try sameHoweverRead(a, tmp.dir, base, input, want);
    }

    const text = types.Schema{ .fields = &.{ .{ .name = "k", .ty = types.Type.init(.string).asNullable() }, .{ .name = "v", .ty = types.Type.init(.int) } } };
    var bs = [_]column.Builder{ column.Builder.init(a, text.fields[0].ty), column.Builder.init(a, text.fields[1].ty) };
    const nulls = 1234;
    for (0..3 * 2000) |i| {
        try bs[0].append(if (i / 2000 < 2 and i % 2000 < nulls) .null else .{ .string = try msgfmt.allocPrint(a, "key {d:0>6}", .{i / 3}) });
        try bs[1].append(.{ .int = @intCast(i % 10) });
    }
    var cols = [_]column.Column{ try bs[0].finish(), try bs[1].finish() };
    var w = try pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), text, .snappy, .truncate);
    w.group_rows = 2000;
    try w.writeBatch(a, .{ .schema = &text, .columns = &cols, .len = 3 * 2000 });
    try w.close();
    const input = try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base});
    const want = try resultOf(a, tmp.dir, base, input, "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM $IN GROUP BY k ORDER BY k", 4, .{});
    const bytes = try tmp.dir.readFileAlloc(a, "in.parquet", 1 << 24);
    const footer = bytes[bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little) ..];
    try testing.expectEqual(2, std.mem.replace(u8, footer, &.{ 0x80 | (2 * nulls & 0x7f), 2 * nulls >> 7 }, &.{ 0x80, 0 }, footer));
    try tmp.dir.writeFile(.{ .sub_path = "in.parquet", .data = bytes });
    try sameHoweverRead(a, tmp.dir, base, input, want);
}

/// The groups of `input`'s column `k`, ordered, written as they come and read by another
/// query, are those of `want`.
fn sameHoweverRead(a: std.mem.Allocator, dir: std.fs.Dir, base: []const u8, input: []const u8, want: []const u8) !void {
    const groups = "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM $IN GROUP BY k";
    const lines = try sortedLines(a, want);
    for ([_]usize{ 1, 4 }) |j| {
        try testing.expectEqualStrings(want, try resultOf(a, dir, base, input, groups ++ " ORDER BY k", j, .{}));
        const got = try sortedLines(a, try resultOf(a, dir, base, input, groups, j, .{}));
        try testing.expectEqual(lines.len, got.len);
        for (lines, got) |x, y| try testing.expectEqualStrings(x, y);
        const count = try resultOf(a, dir, base, input, "SELECT COUNT(*) AS n FROM (" ++ groups ++ ") q", j, .{});
        try testing.expectEqual(std.mem.count(u8, want, "\n") - 1, try std.fmt.parseInt(usize, std.mem.trim(u8, count["n".len..], "\r\n"), 10));
    }
}

test "keys in any order over a range as wide as their number, null ones among them, share one window between the lanes and group as on one lane" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const its = types.Schema{ .fields = &.{ .{ .name = "k", .ty = types.Type.init(.int).asNullable() }, .{ .name = "d", .ty = types.Type.init(.date) }, .{ .name = "v", .ty = types.Type.init(.int).asNullable() } } };
    var bs: [3]column.Builder = undefined;
    for (&bs, its.fields) |*b, f| b.* = column.Builder.init(a, f.ty);
    const n = 60_000;
    var rnd = std.Random.DefaultPrng.init(4);
    const r = rnd.random();
    for (0..n) |i| {
        const k = r.intRangeLessThan(i64, -2000, 6000);
        try bs[0].append(if (i % 97 == 0) .null else .{ .int = k });
        try bs[1].append(.{ .date = @intCast(k + 9000) });
        try bs[2].append(if (i % 31 == 0) .null else .{ .int = r.intRangeLessThan(i64, -500, 500) });
    }
    var cols: [3]column.Column = undefined;
    for (&cols, &bs) |*c, *b| c.* = try b.finish();
    var w = try pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), its, .snappy, .truncate);
    w.group_rows = 5000;
    try w.writeBatch(a, .{ .schema = &its, .columns = &cols, .len = n });
    try w.close();
    const input = try msgfmt.allocPrint(a, "'{s}/in.parquet'", .{base});
    for ([_]struct { q: []const u8, kb: usize }{
        .{ .q = "SELECT k, COUNT(*) AS n, SUM(v) AS s, MIN(v) AS lo, MAX(v) AS hi, AVG(v) AS a FROM $IN GROUP BY k ORDER BY k", .kb = 4096 },
        .{ .q = "SELECT d AS day, COUNT(*) AS n, COUNT(v) AS m FROM $IN WHERE v > -400 OR v IS NULL GROUP BY d ORDER BY day DESC", .kb = 1536 },
        .{ .q = "SELECT k, SUM(v + 1) AS s FROM $IN GROUP BY k ORDER BY s DESC, k LIMIT 40", .kb = 1536 },
    }) |c| {
        const before = shared_windows.load(.monotonic);
        const want = try resultOf(a, tmp.dir, base, input, c.q, 1, .{});
        try testing.expectEqualStrings(want, try resultOf(a, tmp.dir, base, input, c.q, 4, .{ .op_memory = c.kb << 10, .spill_dir = base }));
        try testing.expect(shared_windows.load(.monotonic) > before);
    }
}

/// `text`'s lines in byte order, so results that differ only in row order compare equal.
fn sortedLines(a: std.mem.Allocator, text: []const u8) ![]const []const u8 {
    var lines = std.array_list.Managed([]const u8).init(a);
    var it = std.mem.splitScalar(u8, text, '\n');
    while (it.next()) |l| try lines.append(l);
    std.sort.pdq([]const u8, lines.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.order(u8, x, y) == .lt;
        }
    }.lt);
    return lines.items;
}

test "a parallel DISTINCT past --op-memory partitions its rows to disk: the rows held in memory, DISTINCT ON's first included, the same at -j 4 and 16" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeCsv(tmp.dir, "in.csv", a);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), 0, rows);
    const tight = env_mod.RunOptions{ .morsel_bytes = 8 << 10, .op_memory = 64 << 10, .spill_dir = base };
    var roomy = tight;
    roomy.op_memory = 1 << 30;
    var nowhere = tight;
    nowhere.spill_dir = try std.fs.path.join(a, &.{ base, "in.csv" });
    for ([_][]const u8{ "in.csv", "in.parquet" }) |file| {
        const input = try msgfmt.allocPrint(a, "'{s}/{s}'", .{ base, file });
        for ([_][]const u8{
            "SELECT DISTINCT k, g FROM $IN",
            "SELECT DISTINCT g, CAST(k AS VARCHAR) AS ks, f FROM $IN WHERE id % 3 > 0",
            "SELECT DISTINCT ON (k) k, id, g FROM $IN",
        }) |q| {
            const held = try resultOf(a, tmp.dir, base, input, q, 4, roomy);
            const four = try resultOf(a, tmp.dir, base, input, q, 4, tight);
            try testing.expectEqualStrings(four, try resultOf(a, tmp.dir, base, input, q, 16, tight));
            const want = try sortedLines(a, held);
            const got = try sortedLines(a, four);
            try testing.expectEqual(want.len, got.len);
            for (want, got) |x, y| try testing.expectEqualStrings(x, y);
            if (resultOf(a, tmp.dir, base, input, q, 4, nowhere)) |_| return error.TestExpectedSpill else |_| {}
        }
    }
}

test "a parallel ORDER BY or window past --op-memory writes runs from every lane, merges more than its fan-in, and gives -j 1's rows, ties in input order" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeCsv(tmp.dir, "in.csv", a);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), 0, rows);
    try tmp.dir.makeDir("spill");
    const opts = env_mod.RunOptions{ .morsel_bytes = 8 << 10, .op_memory = 32 << 10, .spill_dir = try std.fs.path.join(a, &.{ base, "spill" }) };
    for ([_][]const u8{ "in.csv", "in.parquet" }) |file| {
        for ([_][]const u8{
            "SELECT id, g, k FROM '{s}/{s}' ORDER BY g DESC, k % 5",
            "SELECT id, k, ROW_NUMBER() OVER (PARTITION BY k % 300 ORDER BY g) AS rn, MAX(id) OVER (PARTITION BY k % 300) AS mx FROM '{s}/{s}'",
        }) |shape| {
            const q = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, shape, "{s}/{s}", "$B/$F"), "$F", file);
            const one = try resultOf(a, tmp.dir, base, "", q, 1, .{});
            try testing.expectEqualStrings(one, try resultOf(a, tmp.dir, base, "", q, 1, opts));
            try testing.expectEqualStrings(one, try resultOf(a, tmp.dir, base, "", q, 4, opts));
            try testing.expectEqualStrings(one, try resultOf(a, tmp.dir, base, "", q, 16, opts));
            try testing.expect(std.mem.count(u8, one, "\n") == rows + 1);
        }
    }
    var out = std.array_list.Managed(u8).init(a);
    try out.appendSlice("id,x\n");
    for (0..rows) |i| try out.writer().print("{d},{s}\n", .{ i, if (i == rows - 5) "oops" else "12" });
    try tmp.dir.writeFile(.{ .sub_path = "bad.csv", .data = out.items });
    const bad = try msgfmt.allocPrint(a, "SELECT id, CAST(x AS INT) AS y FROM '{s}/bad.csv' WITH (all_varchar = true) ORDER BY y, id", .{base});
    try testing.expectError(error.CastFailed, resultOf(a, tmp.dir, base, "", bad, 4, opts));
    var left = try tmp.dir.openDir("spill", .{ .iterate = true });
    defer left.close();
    var it = left.iterate();
    try testing.expect(try it.next() == null);
}

test "a lane LEFT JOIN whose left side is smaller indexes it, reads the right side on the lanes and keeps every unmatched left row" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeCsv(tmp.dir, "in.csv", a);
    var small = std.array_list.Managed(u8).init(a);
    try small.appendSlice("sk,c\n,none\n");
    for (0..2000) |i| try small.writer().print("{d},c{d}\n", .{ if (i % 10 == 0) 20_000 + i else i * 3, i % 4 });
    try tmp.dir.writeFile(.{ .sub_path = "small.csv", .data = small.items });
    const opts = env_mod.RunOptions{ .morsel_bytes = 16 << 10 };

    const exact = "SELECT s.c, COUNT(*) AS n, COUNT(b.id) AS m, SUM(b.id) AS t, MIN(b.g) AS lo FROM '$B/small.csv' s LEFT JOIN '$B/in.csv' b ON s.sk = b.k {s} GROUP BY s.c ORDER BY s.c";
    const auto = try resultOf(a, tmp.dir, base, "", try msgfmt.allocPrint(a, exact, .{""}), 4, opts);
    const written = try resultOf(a, tmp.dir, base, "", try msgfmt.allocPrint(a, exact, .{"WITH (join_order = 'written')"}), 4, opts);
    try testing.expectEqualStrings(written, auto);
    try testing.expect(std.mem.indexOf(u8, auto, "none,1,0,,") != null);

    const floats = "SELECT s.c, SUM(b.f) AS t, AVG(b.f) AS m FROM '$B/small.csv' s LEFT JOIN '$B/in.csv' b ON s.sk = b.k GROUP BY s.c ORDER BY s.c";
    try testing.expectEqualStrings(try resultOf(a, tmp.dir, base, "", floats, 2, opts), try resultOf(a, tmp.dir, base, "", floats, 4, opts));

    var tight = opts;
    tight.op_memory = 256 << 10;
    tight.spill_dir = base;
    const keyed = "SELECT b.k, s.c, COUNT(*) AS n, SUM(b.id) AS t FROM '$B/small.csv' s LEFT JOIN '$B/in.csv' b ON s.sk = b.k GROUP BY b.k, s.c ORDER BY b.k, s.c";
    try testing.expectEqualStrings(try resultOf(a, tmp.dir, base, "", keyed, 4, opts), try resultOf(a, tmp.dir, base, "", keyed, 4, tight));
}
test "a first lane join whose right side filters to few rows gives the rows it gives as written, turned around or not, at every -j" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeCsv(tmp.dir, "in.csv", a);
    var small = std.array_list.Managed(u8).init(a);
    try small.appendSlice("sk,c\n");
    for (0..2000) |i| try small.writer().print("{d},c{d}\n", .{ i * 3, i % 4 });
    try tmp.dir.writeFile(.{ .sub_path = "small.csv", .data = small.items });
    const opts = env_mod.RunOptions{ .morsel_bytes = 16 << 10 };

    for ([_][]const u8{ "JOIN", "LEFT JOIN" }) |kind| {
        const q = try msgfmt.allocPrint(a, "SELECT s.c, COUNT(*) AS n, COUNT(b.id) AS m, SUM(b.id) AS t FROM '$B/small.csv' s {s} '$B/in.csv' b ON s.sk = b.k AND b.id % 97 = 0 $W GROUP BY s.c ORDER BY s.c", .{kind});
        const plain = try std.mem.replaceOwned(u8, a, q, "$W", "");
        const as_written = try std.mem.replaceOwned(u8, a, q, "$W", "WITH (join_order = 'written')");
        const auto = try resultOf(a, tmp.dir, base, "", plain, 4, opts);
        try testing.expectEqualStrings(try resultOf(a, tmp.dir, base, "", as_written, 4, opts), auto);
        try testing.expectEqualStrings(try resultOf(a, tmp.dir, base, "", plain, 1, opts), auto);
    }
}

test "the joins held before a turned last join choose their own sides, and give the rows they give as written at every -j" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), 0, rows);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "big.parquet" }), 0, 300_000);
    var cust = std.array_list.Managed(u8).init(a);
    try cust.appendSlice("ck,seg,nk\n");
    for (0..5000) |i| try cust.writer().print("{d},{s},{d}\n", .{ i * 3, if (i % 5 == 0) "x" else "y", i % 7 });
    try tmp.dir.writeFile(.{ .sub_path = "cust.csv", .data = cust.items });
    try tmp.dir.writeFile(.{ .sub_path = "nat.csv", .data = "nk,name\n0,n0\n1,n1\n2,n2\n3,n3\n4,n4\n5,n5\n6,n6\n" });
    const opts = env_mod.RunOptions{ .morsel_bytes = 16 << 10 };

    const shapes = [_][]const u8{
        "SELECT o.g, COUNT(*) AS n, SUM(b.k) AS t, SUM(o.id) AS u FROM '$B/cust.csv' c JOIN '$B/in.parquet' o ON o.k = c.ck$W JOIN '$B/big.parquet' b ON b.id = o.id WHERE c.seg = 'x' GROUP BY o.g ORDER BY o.g",
        "SELECT n.name, o.g, COUNT(*) AS n, SUM(b.k) AS t FROM '$B/nat.csv' n JOIN '$B/cust.csv' c ON c.nk = n.nk$W JOIN '$B/in.parquet' o ON o.k = c.ck$W JOIN '$B/big.parquet' b ON b.id = o.id WHERE n.name = 'n1' GROUP BY n.name, o.g ORDER BY n.name, o.g",
        "SELECT c.nk, COUNT(*) AS n, COUNT(o.id) AS m, COUNT(b.id) AS r, SUM(b.k) AS t FROM '$B/cust.csv' c LEFT JOIN '$B/in.parquet' o ON o.k = c.ck$W LEFT JOIN '$B/big.parquet' b ON b.id = o.id WHERE c.seg = 'x' GROUP BY c.nk ORDER BY c.nk",
    };
    for (shapes) |shape| {
        const written = try resultOf(a, tmp.dir, base, "", try std.mem.replaceOwned(u8, a, shape, "$W", " WITH (join_order = 'written')"), 1, opts);
        try testing.expect(std.mem.count(u8, written, "\n") > 2);
        const auto = try std.mem.replaceOwned(u8, a, shape, "$W", "");
        for ([_]usize{ 1, 4, 8 }) |threads| try testing.expectEqualStrings(written, try resultOf(a, tmp.dir, base, "", auto, threads, opts));
    }

    const floats = "SELECT o.g, SUM(b.f) AS t, AVG(o.f) AS m FROM '$B/cust.csv' c JOIN '$B/in.parquet' o ON o.k = c.ck JOIN '$B/big.parquet' b ON b.id = o.id WHERE c.seg = 'x' GROUP BY o.g ORDER BY o.g";
    const one = try resultOf(a, tmp.dir, base, "", floats, 1, opts);
    for ([_]usize{ 4, 8 }) |threads| try testing.expectEqualStrings(one, try resultOf(a, tmp.dir, base, "", floats, threads, opts));

    const own = "SELECT c.ck, o.id FROM '$B/cust.csv' c JOIN '$B/in.parquet' o ON o.k = c.ck$W";
    const as_written = try resultOf(a, tmp.dir, base, "", try std.mem.replaceOwned(u8, a, own, "$W", " WITH (join_order = 'written')"), 1, opts);
    try testing.expectEqualStrings(as_written, try resultOf(a, tmp.dir, base, "", try std.mem.replaceOwned(u8, a, own, "$W", ""), 4, opts));
}

test "a later join's runtime filter narrows a Parquet build side the lanes read, rows the same with it and without, at every -j" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeCsv(tmp.dir, "in.csv", a);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), 0, rows);
    try tmp.dir.writeFile(.{ .sub_path = "one.csv", .data = "g,label\nc,C\n" });

    const shapes = [_][]const u8{
        "SELECT l.label, COUNT(*) AS n, SUM(p.k) AS s FROM '$B/in.csv' t JOIN '$B/in.parquet' p ON p.id = t.id$OFF JOIN '$B/one.csv' l ON l.g = p.g$OFF GROUP BY l.label ORDER BY l.label",
        "SELECT t.id, p.k, l.label FROM '$B/in.csv' t JOIN '$B/in.parquet' p ON p.id = t.id$OFF JOIN '$B/one.csv' l ON l.g = p.g$OFF",
    };
    for (shapes) |shape| {
        var want: ?[]const u8 = null;
        for ([_][]const u8{ "", " WITH (runtime_filter = false)" }) |off| {
            const q = try std.mem.replaceOwned(u8, a, shape, "$OFF", off);
            for ([_]usize{ 1, 4, 16 }) |threads| {
                const got = try resultOf(a, tmp.dir, base, "", q, threads, .{ .morsel_bytes = 16 << 10 });
                if (want) |w| try testing.expectEqualStrings(w, got) else want = got;
            }
        }
        try testing.expect(std.mem.count(u8, want.?, "\n") > 1);
    }
}

test "a parallel map into a file stops on a lane's error, whether its morsel is first or last, and no lane waits forever" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_]usize{ 5, rows - 5 }) |bad| {
        var out = std.array_list.Managed(u8).init(a);
        try out.appendSlice("id,x\n");
        for (0..rows) |i| try out.writer().print("{d},{s}\n", .{ i, if (i == bad) "oops" else "12" });
        try tmp.dir.writeFile(.{ .sub_path = "bad.csv", .data = out.items });
        const q = try msgfmt.allocPrint(a, "SELECT id, CAST(x AS INT) + 1 AS y FROM '{s}/bad.csv' WITH (all_varchar = true)", .{base});
        for ([_]usize{ 1, 4 }) |threads| {
            try testing.expectError(error.CastFailed, resultOf(a, tmp.dir, base, "", q, threads, .{ .morsel_bytes = 4 << 10 }));
        }
    }
}
