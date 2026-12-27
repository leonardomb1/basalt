//! End-to-end parallel lanes: threaded maps, aggregates, joins, DISTINCT and top-N
//! over CSV chunks and parquet row groups, each checked against the serial answer.

const std = @import("std");
const basalt = @import("basalt");
const fixtures = basalt.fixtures;
const Diag = basalt.env.Diag;
const agg_combine_parallel_min = basalt.lanes.agg_combine_parallel_min;
const runToString = @import("harness.zig").runToString;
const exec = @import("harness.zig").exec;
const runCsvThreaded = @import("harness.zig").runCsvThreaded;
const runScriptOpts = @import("harness.zig").runScriptOpts;

test "parallel map keeps file order: a threaded load writes the rows a serial one does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    var want = std.array_list.Managed(u8).init(alloc);
    defer want.deinit();
    try input.appendSlice("id,v\n");
    try want.appendSlice("id\n");
    for (0..4000) |i| {
        try input.writer().print("{d},{d}\n", .{ i, i % 7 });
        if (i % 7 != 3) try want.writer().print("{d}\n", .{i});
    }
    for (0..5) |_| {
        const out = try runCsvThreaded(alloc, &tmp, input.items, "SELECT id FROM '$IN' WHERE v <> 3", 4);
        defer alloc.free(out);
        try std.testing.expectEqualStrings(want.items, out);
    }
}

test "a file read into memory first: an aggregating CTE, a window's or a full sort's input, -j 4 writes what -j 1 does" {
    const alloc = std.testing.allocator;
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,g,v\n");
    for (0..6000) |i| try input.writer().print("{d},{c},{d}\n", .{ i, "abcde"[(i * 7) % 5], @as(i64, @intCast((i * 37) % 201)) - 100 });
    const cases = [_]struct { q: []const u8, head: []const u8 }{
        .{
            .q = "WITH t AS (SELECT g, SUM(v) AS s, COUNT(*) AS n FROM '$IN' GROUP BY g) SELECT g, s, n FROM t ORDER BY g",
            .head = "g,s,n\na,",
        },
        .{
            .q = "WITH r AS (SELECT id, g, v FROM '$IN') SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, id) AS rn FROM r WHERE id % 3 = 0 ORDER BY id",
            .head = "id,rn\n0,",
        },
        .{
            .q = "SELECT id, g, SUM(v) OVER (PARTITION BY g) AS s FROM '$IN'",
            .head = "id,g,s\n0,a,",
        },
        .{
            .q = "SELECT id, SUM(v) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM '$IN'",
            .head = "id,s\n0,-100\n1,-163\n2,-189\n3,-78\n",
        },
        .{
            .q = "SELECT id, v FROM '$IN' WHERE id % 2 = 0 ORDER BY v DESC, id",
            .head = "id,v\n38,100\n",
        },
    };
    for (cases) |c| {
        var t1 = std.testing.tmpDir(.{});
        defer t1.cleanup();
        const serial = try runCsvThreaded(alloc, &t1, input.items, c.q, 1);
        defer alloc.free(serial);
        var t4 = std.testing.tmpDir(.{});
        defer t4.cleanup();
        const lanes = try runCsvThreaded(alloc, &t4, input.items, c.q, 4);
        defer alloc.free(lanes);
        try std.testing.expect(std.mem.startsWith(u8, serial, c.head));
        try std.testing.expectEqualStrings(serial, lanes);
    }
}

test "an input read into memory first is read once, and the run still names the load's own sink" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,g,v\n");
    for (0..6000) |i| try input.writer().print("{d},{c},{d}\n", .{ i, "abcde"[i % 5], i % 10 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{
            .q = "WITH t AS (SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g) SELECT g, s FROM t WHERE s > 0 ORDER BY g",
            .want = "g,s\na,3000\nb,4200\nc,5400\nd,6600\ne,7800\n",
        },
        .{
            .q = "WITH t AS (SELECT * FROM '$B/in.csv') SELECT id, SUM(v) OVER (PARTITION BY g) AS s FROM t ORDER BY id LIMIT 5",
            .want = "id,s\n0,3000\n1,4200\n2,5400\n3,6600\n4,7800\n",
        },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        for ([_]usize{ 1, 4 }) |threads| {
            var diag: Diag = .{};
            var summary: basalt.obs.Summary = .{ .run_id = 0 };
            _ = try exec(alloc, script, .{ .threads = threads, .morsel_bytes = 1 << 10, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
            try std.testing.expectEqual(@as(u64, 6000), summary.rows_read);
            try std.testing.expectEqualStrings("csv", summary.sink);
            const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 16);
            defer alloc.free(out);
            try std.testing.expectEqualStrings(c.want, out);
        }
    }
}

test "WITH (buffer) drains the source before the sink opens, so a load may rewrite its own input" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_]usize{ 1, 4 }) |threads| {
        try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,g,v\n1,a,10\n2,b,20\n3,a,30\n4,b,5\n" });
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/in.csv' AS SELECT id, v * 2 AS v FROM '{0s}/in.csv' WITH (buffer) WHERE v > 5 ORDER BY id DESC;", .{base});
        defer alloc.free(script);
        var diag: Diag = .{};
        const stats = try exec(alloc, script, .{ .threads = threads, .morsel_bytes = 1 << 10, .log = .{ .quiet = true } }, &diag);
        try std.testing.expectEqual(@as(u64, 3), stats.rows_out);
        const out = try tmp.dir.readFileAlloc(alloc, "in.csv", 1 << 16);
        defer alloc.free(out);
        try std.testing.expectEqualStrings("id,v\n3,60\n2,40\n1,20\n", out);
    }
}

test "parallel load into parquet: lanes encode row groups, the file keeps every row in order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,s\n");
    for (0..240_000) |i| try input.writer().print("{d},s{d}\n", .{ i, i % 1000 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{s}/out.parquet' AS SELECT id, s FROM '{s}/in.csv';
        \\LOAD INTO '{s}/back.csv' AS SELECT id, s FROM '{s}/out.parquet';
    , .{ base, base, base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{ .threads = 4 }, &rdiag);
    const got = try tmp.dir.readFileAlloc(alloc, "back.csv", 64 << 20);
    defer alloc.free(got);
    try std.testing.expectEqualStrings(input.items, got);
}

const fx_rg2 = fixtures.rg2_parquet;

fn runParquetThreaded(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, query: []const u8, threads: usize) ![]u8 {
    try tmp.dir.writeFile(.{ .sub_path = "in.parquet", .data = fx_rg2 });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.parquet" });
    defer alloc.free(in_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);
    const q = try std.mem.replaceOwned(u8, alloc, query, "$IN", in_path);
    defer alloc.free(q);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS {s};", .{ out_path, q });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{ .threads = threads, .morsel_bytes = 1 << 10 }, &rdiag);
    return tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
}

test "parallel parquet aggregate: an ungrouped agg (threads>1) matches serial" {
    const alloc = std.testing.allocator;
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, "SELECT COUNT(*) AS n, SUM(id) AS sid, SUM(f) AS sf FROM '$IN'", 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, "SELECT COUNT(*) AS n, SUM(id) AS sid, SUM(f) AS sf FROM '$IN'", 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("n,sid,sf\n5000,12502500,6251250\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: COUNT(DISTINCT) counts a value once across lanes, global and grouped" {
    const alloc = std.testing.allocator;
    const cases = [_][2][]const u8{
        .{ "SELECT COUNT(DISTINCT id % 37) AS a, COUNT(DISTINCT f) AS b, COUNT(DISTINCT CAST(id % 11 AS TEXT)) AS c FROM '$IN'", "a,b,c\n37,5000,11\n" },
        .{ "SELECT id % 5 AS k, COUNT(DISTINCT id % 37) AS a, COUNT(DISTINCT CAST(id % 11 AS TEXT)) AS c FROM '$IN' GROUP BY id % 5 ORDER BY k", "k,a,c\n0,37,11\n1,37,11\n2,37,11\n3,37,11\n4,37,11\n" },
    };
    for (cases) |c| {
        const q = c[0];
        var t1 = std.testing.tmpDir(.{});
        defer t1.cleanup();
        const serial = try runParquetThreaded(alloc, &t1, q, 1);
        defer alloc.free(serial);
        var t4 = std.testing.tmpDir(.{});
        defer t4.cleanup();
        const par = try runParquetThreaded(alloc, &t4, q, 4);
        defer alloc.free(par);
        try std.testing.expectEqualStrings(c[1], serial);
        try std.testing.expectEqualStrings(serial, par);
    }
}

test "parallel parquet aggregate: an ungrouped agg under a filter (threads>1)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const par = try runParquetThreaded(alloc, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS sid FROM '$IN' WHERE id <= 100", 4);
    defer alloc.free(par);
    try std.testing.expectEqualStrings("n,sid\n100,5050\n", par);
}

test "a DATE bound skips row groups however its value is written: a literal, a CAST, a DATE LET, a LET or a scalar query, date_add, the column on the right" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const T = basalt.types.Type;
    const schema = basalt.types.Schema{ .fields = &.{
        .{ .name = "id", .ty = T.init(.int).asNullable() },
        .{ .name = "dia", .ty = T.init(.date).asNullable() },
    } };
    var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "f.parquet" }), schema, .snappy, .truncate);
    w.group_rows = 100;
    var ids = basalt.column.Builder.init(a, schema.fields[0].ty);
    var days = basalt.column.Builder.init(a, schema.fields[1].ty);
    const first: i32 = @intCast(basalt.eval.parseDateText("2025-12-01").?);
    for (0..1000) |i| {
        try ids.append(.{ .int = @intCast(i) });
        try days.append(.{ .date = first + @as(i32, @intCast(i / 100)) });
    }
    var cols = [_]basalt.column.Column{ try ids.finish(), try days.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 1000 });
    try w.close();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "d\n2025-12-09\n" });

    for ([_][]const u8{
        "WHERE dia >= '2025-12-09'",
        "WHERE dia >= CAST('2025-12-09' AS DATE)",
        "WHERE '2025-12-09' <= dia",
        "WHERE CAST('2025-12-09' AS DATE) <= dia AND id >= 0",
        "WHERE dia >= date_add('day', 8, CAST('2025-12-01' AS DATE))",
        "WHERE dia >= $d",
        "WHERE dia >= $q",
        "WHERE dia >= (SELECT CAST(d AS DATE) FROM '$B/d.csv')",
    }) |where| {
        const tmpl = try std.fmt.allocPrint(a,
            \\LET d = CAST('2025-12-09' AS DATE);
            \\LET q = (SELECT CAST(d AS DATE) FROM '$B/d.csv');
            \\LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, MIN(id) AS lo FROM '$B/f.parquet' {s};
        , .{where});
        const script = try std.mem.replaceOwned(u8, a, tmpl, "$B", base);
        for ([_]usize{ 1, 4 }) |threads| {
            var diag: Diag = .{};
            var summary: basalt.obs.Summary = .{ .run_id = 0 };
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
            const out = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
            try std.testing.expectEqualStrings("n,lo\n200,800\n", out);
            std.testing.expectEqual(@as(u64, 8), summary.pushdown.row_groups_skipped) catch |e| {
                std.debug.print("{s} at -j {d}\n", .{ where, threads });
                return e;
            };
        }
    }
}

test "a lane join gives back what the side it held had grouped or sorted, whichever side that is" {
    const alloc = std.testing.allocator;
    const harness = @import("harness.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/f.parquet' AS SELECT range AS id, range % 10 AS k FROM RANGE(600000);", 1, &.{});
    const grouped = "(SELECT k % 7 AS k, count(*) AS c FROM d WHERE k < 20 GROUP BY k % 7)";
    for ([_][2][]const u8{
        .{ "'$B/f.parquet' f JOIN " ++ grouped ++ " g ON f.k = g.k", "n,s\n420000,1200000\n" },
        .{ grouped ++ " g JOIN '$B/f.parquet' f ON f.k = g.k", "n,s\n420000,1200000\n" },
        .{ "'$B/f.parquet' f CROSS JOIN (SELECT count(*) AS c FROM d WHERE k < 5) g", "n,s\n600000,3000000\n" },
        .{ "'$B/f.parquet' f JOIN (SELECT k, k AS c FROM d WHERE k < 9 ORDER BY k DESC LIMIT 3) g ON f.k = g.k", "n,s\n180000,1260000\n" },
    }) |c| for ([_]usize{ 1, 4 }) |threads| {
        const query = try std.fmt.allocPrint(alloc, "LET d = TABLE (SELECT range AS k FROM RANGE(100)); LOAD INTO '$B/out.csv' AS SELECT count(*) AS n, sum(g.c) AS s FROM {s};", .{c[0]});
        defer alloc.free(query);
        try harness.checkAndRun(alloc, &tmp, query, threads, &.{});
        try harness.expectFile(&tmp, "out.csv", c[1]);
    };
}

test "a condition whose known parts settle it skips row groups as what is left of it does, in a WHERE, a view and a function; one never true reads none, one always true answers from the footer" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const T = basalt.types.Type;
    const schema = basalt.types.Schema{ .fields = &.{ .{ .name = "id", .ty = T.init(.int).asNullable() }, .{ .name = "uf", .ty = T.init(.string).asNullable() } } };
    var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "f.parquet" }), schema, .snappy, .truncate);
    w.group_rows = 100;
    var ids = basalt.column.Builder.init(a, schema.fields[0].ty);
    var ufs = basalt.column.Builder.init(a, schema.fields[1].ty);
    for (0..1000) |i| {
        try ids.append(.{ .int = @intCast(i) });
        try ufs.append(.{ .string = try std.fmt.allocPrint(a, "U{d}", .{i / 100}) });
    }
    var cols = [_]basalt.column.Column{ try ids.finish(), try ufs.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 1000 });
    try w.close();

    const Case = struct { where: []const u8, n: usize = 100, read: u64 = 1, projected: ?u64 = null };
    const cases = [_]Case{
        .{ .where = "uf = 'U3'" },
        .{ .where = "'x' = 'admin' OR uf = 'U3'" },
        .{ .where = "$role = 'admin' OR uf = $st" },
        .{ .where = "uf = $st OR $role = 'admin'" },
        .{ .where = "NULL OR uf = $st" },
        .{ .where = "CASE WHEN $role = 'admin' THEN true ELSE uf = $st END" },
        .{ .where = "CASE $role WHEN 'admin' THEN true WHEN 'clerk' THEN uf = $st END" },
        .{ .where = "IF($role = 'admin', true, uf = $st)" },
        .{ .where = "NOT ($role = 'admin') AND uf = $st" },
        .{ .where = "sees(uf)" },
        .{ .where = "sees(uf) AND CAST(id AS STRING) <> ''" },
        .{ .where = "$role = 'admin' OR uf IN (SELECT uf FROM grants)" },
        .{ .where = "$role = 'clerk' AND uf IN (SELECT uf FROM grants)" },
        .{ .where = "$role = 'admin'", .n = 0, .read = 0 },
        .{ .where = "$role = 'admin' AND uf = $st", .n = 0, .read = 0 },
        .{ .where = "CAST(uf AS INT) > 0 AND CASE WHEN uf = 'U1' THEN false ELSE $role = 'admin' END AND ($role = 'clerk' OR CAST(uf AS INT) > 0)", .n = 0, .read = 0 },
        .{ .where = "$role = 'clerk' OR uf = $st", .n = 1000, .read = 0, .projected = 10 },
        .{ .where = "$role = 'admin' OR upper(uf) = $st", .read = 10 },
    };
    for (cases) |c| for ([_][]const u8{
        "SELECT COUNT(*) AS n FROM '$B/f.parquet' WHERE {w}",
        "SELECT COUNT(*) AS n FROM seen",
        "WITH c AS (SELECT id FROM seen) SELECT COUNT(*) AS n FROM c",
    }) |query| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(a,
            \\LET role = 'clerk';
            \\LET st = 'U3';
            \\LET grants = TABLE (SELECT * FROM (VALUES ('U3')) AS g(uf));
            \\CREATE FUNCTION sees(u) AS $role = 'admin' OR u = $st;
            \\CREATE VIEW seen AS SELECT * FROM '$B/f.parquet' WHERE {{w}};
            \\LOAD INTO '$B/out.csv' AS {s};
        , .{query});
        const text = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, script, "{w}", c.where), "$B", base);
        var diag: Diag = .{};
        var summary: basalt.obs.Summary = .{ .run_id = 0 };
        _ = try exec(alloc, text, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
        const out = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
        const p = summary.pushdown;
        const wrong = !std.mem.eql(u8, out, try std.fmt.allocPrint(a, "n\n{d}\n", .{c.n})) or p.row_groups - p.row_groups_skipped != (if (query[0] == 'W') c.projected orelse c.read else c.read);
        if (wrong) {
            std.debug.print("{s}\n{s} at -j {d}: {s}{d} of {d} row groups read\n", .{ c.where, query, threads, out, p.row_groups - p.row_groups_skipped, p.row_groups });
            return error.TestUnexpectedResult;
        }
    };
}

test "a view's filter runs before what its reader asks of the rows: a CAST that fails on a hidden row never meets it, wherever it stands, over Parquet and CSV" {
    const alloc = std.testing.allocator;
    const harness = @import("harness.zig");
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "parquet", "csv" }) |ext| {
        const make = try std.fmt.allocPrint(a,
            \\LOAD INTO '$B/all.{0s}' AS SELECT range AS id, CASE WHEN range % 3 = 0 THEN 'SP' ELSE 'RJ' END AS uf, CASE WHEN range % 3 = 0 THEN CAST(range % 50 AS STRING) ELSE 'hidden' END AS txt FROM RANGE(3000);
            \\LOAD INTO '$B/seen.{0s}' AS SELECT * FROM '$B/all.{0s}' WHERE uf = 'SP';
            \\LOAD INTO '$B/dim.{0s}' AS SELECT range AS k FROM RANGE(10);
        , .{ext});
        try harness.checkAndRun(alloc, &tmp, make, 1, &.{});
        for ([_][]const u8{
            "uf = 'SP'",
            "$role = 'admin' OR uf = $st",
            "CASE WHEN $role = 'admin' THEN true ELSE uf = $st END",
            "uf IN (SELECT uf FROM grants)",
            "$role = 'admin' OR uf IN (SELECT uf FROM grants)",
        }) |policy| for ([_][]const u8{
            "SELECT id FROM {v} WHERE CAST(txt AS INT) > 40 ORDER BY id",
            "SELECT id FROM {v} WHERE CAST(txt AS INT) > 40 AND id < 900 ORDER BY id",
            "SELECT count(*) AS n FROM {v} WHERE $role = 'admin' OR CAST(txt AS INT) > 40",
            "SELECT v.id, d.k FROM {v} v JOIN '$B/dim.{e}' d ON CAST(v.txt AS INT) = d.k ORDER BY v.id",
            "SELECT v.id, d.k FROM '$B/dim.{e}' d JOIN {v} v ON d.k = CAST(v.txt AS INT) ORDER BY v.id",
            "SELECT count(*) AS n FROM '$B/dim.{e}' d JOIN {v} v ON d.k = v.id WHERE CAST(v.txt AS INT) >= 0",
            "SELECT count(*) AS n FROM '$B/dim.{e}' d LEFT JOIN {v} v ON d.k = v.id AND CAST(v.txt AS INT) >= 0",
            "SELECT sum(CAST(txt AS INT)) AS s, max(CAST(txt AS INT)) AS m FROM {v}",
            "SELECT CAST(txt AS INT) AS t, count(*) AS n FROM {v} GROUP BY CAST(txt AS INT) HAVING sum(CAST(txt AS INT)) > 100 ORDER BY t",
            "SELECT id FROM {v} ORDER BY CAST(txt AS INT) DESC, id LIMIT 7",
            "SELECT id, row_number() OVER (ORDER BY CAST(txt AS INT), id) AS r FROM {v} ORDER BY id LIMIT 20",
            "SELECT DISTINCT CAST(txt AS INT) AS t FROM {v} ORDER BY t",
        }) |query| for ([_]usize{ 1, 4 }) |threads| {
            var got: [2][]const u8 = undefined;
            for ([_][]const u8{ "seen_only", try std.fmt.allocPrint(a, "'$B/seen.{s}'", .{ext}) }, &got) |from, *o| {
                const load = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, query, "{v}", from), "{e}", ext);
                const script = try std.fmt.allocPrint(a,
                    \\LET role = 'clerk';
                    \\LET st = 'SP';
                    \\LET grants = TABLE (SELECT * FROM (VALUES ('SP')) AS g(uf));
                    \\CREATE VIEW seen_only AS SELECT * FROM '$B/all.{s}' WHERE {s};
                    \\LOAD INTO '$B/out.csv' AS {s};
                , .{ ext, policy, load });
                harness.checkAndRun(alloc, &tmp, script, threads, &.{}) catch |e| {
                    std.debug.print("{s}: {s} over {s} at -j {d}\n", .{ ext, load, policy, threads });
                    return e;
                };
                o.* = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 20);
            }
            std.testing.expectEqualStrings(got[1], got[0]) catch |e| {
                std.debug.print("{s}: {s} over {s} at -j {d}\n", .{ ext, query, policy, threads });
                return e;
            };
        };
    }
}

test "a top-N hands its running bound only to its own Parquet read, and only through a key that is one of its columns unchanged" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const T = basalt.types.Type;
    {
        const schema = basalt.types.Schema{ .fields = &.{
            .{ .name = "id", .ty = T.init(.int).asNullable() },
            .{ .name = "dia", .ty = T.init(.date).asNullable() },
            .{ .name = "ver", .ty = T.init(.int).asNullable() },
        } };
        var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "f.parquet" }), schema, .snappy, .truncate);
        w.group_rows = 100;
        var ids = basalt.column.Builder.init(a, schema.fields[0].ty);
        var days = basalt.column.Builder.init(a, schema.fields[1].ty);
        var vers = basalt.column.Builder.init(a, schema.fields[2].ty);
        const first: i32 = @intCast(basalt.eval.parseDateText("2025-12-01").?);
        for (0..1000) |i| {
            try ids.append(.{ .int = @intCast(i) });
            try days.append(.{ .date = first + @as(i32, @intCast(i / 100)) });
            try vers.append(.{ .int = 1 });
        }
        var cols = [_]basalt.column.Column{ try ids.finish(), try days.finish(), try vers.finish() };
        try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 1000 });
        try w.close();
    }
    {
        const schema = basalt.types.Schema{ .fields = &.{
            .{ .name = "a", .ty = T.init(.int).asNullable() },
            .{ .name = "i", .ty = T.init(.int).asNullable() },
        } };
        var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "g.parquet" }), schema, .snappy, .truncate);
        w.group_rows = 100;
        var as = basalt.column.Builder.init(a, schema.fields[0].ty);
        var is = basalt.column.Builder.init(a, schema.fields[1].ty);
        for (0..200) |i| {
            const v: i64 = switch (i) {
                0 => 10,
                1, 100 => 9,
                2 => 8,
                else => 0,
            };
            try as.append(.{ .int = v });
            try is.append(.{ .int = @intCast(i) });
        }
        var cols = [_]basalt.column.Column{ try as.finish(), try is.finish() };
        try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 200 });
        try w.close();
    }
    try tmp.dir.writeFile(.{ .sub_path = "one.csv", .data = "tag\nx\n" });
    try tmp.dir.writeFile(.{ .sub_path = "keys.csv", .data = "id\n5\n995\n2000\n" });
    const cases = [_]struct { q: []const u8, want: []const u8, skipped: ?u64 = null }{
        .{
            .q = "WITH s AS (SELECT dia, ver FROM '$B/f.parquet' WHERE id % 100 = 7), latest AS (SELECT dia, max(ver) AS ver FROM s GROUP BY dia), dates AS (SELECT dia, ver FROM latest ORDER BY dia DESC LIMIT 2) SELECT s.dia FROM s JOIN dates d ON d.dia = s.dia AND d.ver = s.ver ORDER BY s.dia DESC",
            .want = "dia\n2025-12-10\n2025-12-09\n",
        },
        .{ .q = "SELECT a + 1 AS a FROM '$B/g.parquet' ORDER BY a DESC LIMIT 3", .want = "a\n11\n10\n10\n" },
        .{ .q = "SELECT -a AS a FROM '$B/g.parquet' ORDER BY a LIMIT 3", .want = "a\n-10\n-9\n-9\n" },
        .{ .q = "SELECT i AS a, a AS b FROM '$B/g.parquet' ORDER BY a DESC LIMIT 1", .want = "a,b\n199,0\n" },
        .{ .q = "SELECT a FROM '$B/g.parquet' ORDER BY a DESC LIMIT 3", .want = "a\n10\n9\n9\n", .skipped = 0 },
        .{ .q = "SELECT i FROM '$B/g.parquet' WHERE a >= 0 ORDER BY i LIMIT 3", .want = "i\n0\n1\n2\n", .skipped = 1 },
        .{ .q = "SELECT i AS n FROM '$B/g.parquet' ORDER BY n LIMIT 3", .want = "n\n0\n1\n2\n", .skipped = 1 },
        .{ .q = "SELECT f.dia, c.tag FROM '$B/f.parquet' f CROSS JOIN '$B/one.csv' c ORDER BY f.dia LIMIT 3", .want = "dia,tag\n2025-12-01,x\n2025-12-01,x\n2025-12-01,x\n", .skipped = 9 },
        .{ .q = "SELECT f.dia, k.id FROM '$B/f.parquet' f RIGHT JOIN '$B/keys.csv' k ON k.id = f.id ORDER BY f.dia LIMIT 2", .want = "dia,id\n2025-12-01,5\n2025-12-10,995\n" },
        .{ .q = "SELECT f.dia, k.id FROM '$B/f.parquet' f RIGHT JOIN '$B/keys.csv' k ON k.id = f.id ORDER BY f.dia DESC LIMIT 2", .want = "dia,id\n,2000\n2025-12-10,995\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, a, c.q, "$B", base);
        const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        for ([_]usize{ 1, 4 }) |threads| {
            var diag: Diag = .{};
            var summary: basalt.obs.Summary = .{ .run_id = 0 };
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
            const out = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
            std.testing.expectEqualStrings(c.want, out) catch |e| {
                std.debug.print("{s} at -j {d}\n", .{ c.q, threads });
                return e;
            };
            if (c.skipped) |n| if (threads == 1) std.testing.expectEqual(n, summary.pushdown.row_groups_skipped) catch |e| {
                std.debug.print("{s}: groups skipped\n", .{c.q});
                return e;
            };
        }
    }
}

test "a text column's min and max skip row groups for a filter and a join key, as an integer's do, and order a top-N byte by byte" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const T = basalt.types.Type;
    const schema = basalt.types.Schema{ .fields = &.{
        .{ .name = "id", .ty = T.init(.int).asNullable() },
        .{ .name = "s", .ty = T.init(.string).asNullable() },
    } };
    var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "f.parquet" }), schema, .snappy, .truncate);
    w.group_rows = 100;
    var ids = basalt.column.Builder.init(a, schema.fields[0].ty);
    var ss = basalt.column.Builder.init(a, schema.fields[1].ty);
    for (0..1000) |i| {
        try ids.append(.{ .int = @intCast(i) });
        try ss.append(.{ .string = try std.fmt.allocPrint(a, "{s}{d:0>7}", .{ if (i >= 900) "é-" else "id-", i }) });
    }
    var cols = [_]basalt.column.Column{ try ids.finish(), try ss.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 1000 });
    try w.close();
    try tmp.dir.writeFile(.{ .sub_path = "keys.csv", .data = "s\nid-0000123\n" });
    const cases = [_]struct { q: []const u8, want: []const u8, skipped: ?u64 = null }{
        .{ .q = "SELECT COUNT(*) AS n, MIN(id) AS lo FROM '$B/f.parquet' WHERE s = 'id-0000123'", .want = "n,lo\n1,123\n", .skipped = 9 },
        .{ .q = "SELECT COUNT(*) AS n FROM '$B/f.parquet' WHERE s >= 'é'", .want = "n\n100\n", .skipped = 9 },
        .{ .q = "SELECT COUNT(*) AS n FROM '$B/f.parquet' WHERE s < 'id-0000100'", .want = "n\n100\n", .skipped = 9 },
        .{ .q = "SELECT f.id FROM '$B/f.parquet' f JOIN '$B/keys.csv' k ON k.s = f.s", .want = "id\n123\n", .skipped = 9 },
        .{ .q = "SELECT s FROM '$B/f.parquet' ORDER BY s LIMIT 2", .want = "s\nid-0000000\nid-0000001\n" },
        .{ .q = "SELECT s FROM '$B/f.parquet' ORDER BY s DESC LIMIT 1", .want = "s\né-0000999\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, a, c.q, "$B", base);
        const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        for ([_]usize{ 1, 4 }) |threads| {
            var diag: Diag = .{};
            var summary: basalt.obs.Summary = .{ .run_id = 0 };
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
            const out = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
            std.testing.expectEqualStrings(c.want, out) catch |e| {
                std.debug.print("{s} at -j {d}\n", .{ c.q, threads });
                return e;
            };
            if (c.skipped) |n| if (threads == 1) std.testing.expectEqual(n, summary.pushdown.row_groups_skipped) catch |e| {
                std.debug.print("{s}: groups skipped\n", .{c.q});
                return e;
            };
        }
    }
}

test "COUNT(col) of a Parquet file is answered from its footer: the rows less the column's NULLs, no row read" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    {
        const make = try std.mem.replaceOwned(u8, a, "LOAD INTO '$B/n.parquet' AS SELECT range AS id, CASE WHEN range % 3 = 0 THEN NULL ELSE range END AS v FROM range(10);", "$B", base);
        var diag: Diag = .{};
        _ = try exec(alloc, make, .{ .log = .{ .quiet = true } }, &diag);
    }
    const script = try std.mem.replaceOwned(u8, a, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, COUNT(id) AS ci, COUNT(v) AS cv, MIN(v) AS lo FROM '$B/n.parquet';", "$B", base);
    for ([_]usize{ 1, 4 }) |threads| {
        var diag: Diag = .{};
        var summary: basalt.obs.Summary = .{ .run_id = 0 };
        _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
        try std.testing.expectEqualStrings("n,ci,cv,lo\n10,10,6,1\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16));
        try std.testing.expectEqual(@as(u64, 0), summary.rows_read);
    }
}

test "a local Parquet folder's or pattern's ungrouped COUNT(*), COUNT(col), MIN and MAX come from its files' footers; a footer without the column's statistics, a lake table or an empty folder read as before" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makeDir("empty");
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{
        "LOAD INTO '$B/d/a.parquet' AS SELECT range AS id, CASE WHEN range % 3 = 0 THEN NULL ELSE range END AS v FROM range(10);",
        "LOAD INTO '$B/d/b.parquet' AS SELECT range + 10 AS id, range + 100 AS v FROM range(5);",
        "LOAD INTO '$B/e/a.parquet' AS SELECT range AS id, CASE WHEN range % 3 = 0 THEN NULL ELSE range END AS v FROM range(10);",
        "LOAD INTO '$B/e/b.parquet' AS SELECT range + 10 AS id, CAST(NULL AS INT) AS v FROM range(5);",
        "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT range AS id FROM range(10);",
        "DELETE FROM '$B/t/' WHERE id < 3;",
    }) |mk| {
        var diag: Diag = .{};
        _ = try exec(alloc, try std.mem.replaceOwned(u8, a, mk, "$B", base), .{ .log = .{ .quiet = true } }, &diag);
    }
    const Case = struct { q: []const u8, want: []const u8, footers: bool };
    const cases = [_]Case{
        .{ .q = "SELECT COUNT(*) AS n FROM '$B/d/'", .want = "n\n15\n", .footers = true },
        .{ .q = "SELECT COUNT(*) AS n, COUNT(v) AS cv, MIN(id) AS lo, MAX(v) AS hi FROM '$B/d/'", .want = "n,cv,lo,hi\n15,11,0,104\n", .footers = true },
        .{ .q = "SELECT COUNT(*) AS n, MAX(id) AS hi FROM '$B/d/*.parquet'", .want = "n,hi\n15,14\n", .footers = true },
        .{ .q = "SELECT COUNT(*) AS n FROM '$B/e/'", .want = "n\n15\n", .footers = true },
        .{ .q = "SELECT COUNT(*) AS n, MIN(v) AS lo FROM '$B/e/'", .want = "n,lo\n15,1\n", .footers = false },
        .{ .q = "SELECT COUNT(*) AS n FROM '$B/t/'", .want = "n\n7\n", .footers = false },
    };
    for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, try std.mem.replaceOwned(u8, a, c.q, "$B", base) });
        var diag: Diag = .{};
        var summary: basalt.obs.Summary = .{ .run_id = 0 };
        _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
        std.testing.expectEqualStrings(c.want, try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16)) catch |e| {
            std.debug.print("{s} at -j {d}\n", .{ c.q, threads });
            return e;
        };
        std.testing.expectEqual(c.footers, summary.rows_read == 0) catch |e| {
            std.debug.print("{s} at -j {d}: {d} rows read\n", .{ c.q, threads, summary.rows_read });
            return e;
        };
    };
    for ([_]usize{ 1, 4 }) |threads|
        try @import("harness.zig").expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/empty/';", threads, "no files in folder");
}

test "parallel parquet aggregate: a join then an ungrouped agg (threads>1)" {
    const alloc = std.testing.allocator;
    const q = "WITH d AS (SELECT id AS did FROM '$IN' WHERE id <= 50) " ++
        "SELECT COUNT(*) AS n, SUM(f) AS sf FROM '$IN' JOIN d ON id = did";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("n,sf\n50,637.5\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: a chain of two joins then an agg (threads>1)" {
    const alloc = std.testing.allocator;
    const q = "WITH d1 AS (SELECT id AS did FROM '$IN' WHERE id <= 100), " ++
        "d2 AS (SELECT id AS eid FROM '$IN' WHERE id <= 50) " ++
        "SELECT COUNT(*) AS n, SUM(f) AS sf FROM '$IN' JOIN d1 ON id = did JOIN d2 ON id = eid";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("n,sf\n50,637.5\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: a right join under an aggregate gives the serial answer at -j4" {
    const alloc = std.testing.allocator;
    const q = "WITH d AS (SELECT (id + 4995) AS did FROM '$IN' WHERE id <= 10) " ++
        "SELECT COUNT(*) AS n, SUM(id) AS sum_left FROM '$IN' RIGHT JOIN d ON id = did";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("n,sum_left\n10,24990\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: a full join under an aggregate gives the serial answer at -j4" {
    const alloc = std.testing.allocator;
    const q = "WITH d AS (SELECT (id + 4995) AS did FROM '$IN' WHERE id <= 10) " ++
        "SELECT COUNT(*) AS n FROM '$IN' FULL JOIN d ON id = did";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("n\n5005\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: the lane-safe join kinds under an aggregate give the serial answer at -j4" {
    const alloc = std.testing.allocator;
    inline for (.{
        .{ "INNER", "n\n5\n" },
        .{ "LEFT", "n\n5000\n" },
        .{ "SEMI", "n\n5\n" },
        .{ "ANTI", "n\n4995\n" },
    }) |c| {
        const q = "WITH d AS (SELECT (id + 4995) AS did FROM '$IN' WHERE id <= 10) " ++
            "SELECT COUNT(*) AS n FROM '$IN' " ++ c[0] ++ " JOIN d ON id = did";
        var t1 = std.testing.tmpDir(.{});
        defer t1.cleanup();
        const serial = try runParquetThreaded(alloc, &t1, q, 1);
        defer alloc.free(serial);
        var t4 = std.testing.tmpDir(.{});
        defer t4.cleanup();
        const par = try runParquetThreaded(alloc, &t4, q, 4);
        defer alloc.free(par);
        try std.testing.expectEqualStrings(c[1], serial);
        try std.testing.expectEqualStrings(serial, par);
    }
}

test "parallel parquet aggregate: an interleaved SELECT list still fans out" {
    const alloc = std.testing.allocator;
    const q = "SELECT g, COUNT(*) AS n, id FROM '$IN' WHERE id <= 4 GROUP BY g, id ORDER BY id";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("g,n,id\n1,1,1\n2,1,2\n3,1,3\n0,1,4\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: a join then a grouped agg (threads>1)" {
    const alloc = std.testing.allocator;
    const q = "WITH d AS (SELECT id AS did FROM '$IN' WHERE id <= 8) " ++
        "SELECT g, COUNT(*) AS n, SUM(f) AS sf FROM '$IN' JOIN d ON id = did GROUP BY g ORDER BY g";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("g,n,sf\n0,2,6\n1,2,3\n2,2,4\n3,2,5\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel parquet aggregate: a join, a grouped agg and a HAVING (threads>1)" {
    const alloc = std.testing.allocator;
    const q = "WITH d AS (SELECT id AS did FROM '$IN' WHERE id <= 8) " ++
        "SELECT g, COUNT(*) AS n, SUM(f) AS sf FROM '$IN' JOIN d ON id = did GROUP BY g HAVING SUM(f) > 3 ORDER BY g";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runParquetThreaded(alloc, &t1, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runParquetThreaded(alloc, &t4, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("g,n,sf\n0,2,6\n2,2,4\n3,2,5\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel CSV aggregate: global agg (threads>1)" {
    const alloc = std.testing.allocator;
    const input = "id,v\n1,10\n2,20\n3,30\n4,40\n5,50\n";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const par = try runCsvThreaded(alloc, &tmp, input, "SELECT COUNT(*) AS n, SUM(CAST(v AS INT)) AS s FROM '$IN'", 4);
    defer alloc.free(par);
    try std.testing.expectEqualStrings("n,s\n5,150\n", par);
}

test "parallel CSV aggregate: a join then an agg (threads>1) matches serial" {
    const alloc = std.testing.allocator;
    const input = "id,v\n1,10\n2,20\n3,30\n4,40\n5,50\n";
    const q = "WITH d AS (SELECT id AS did FROM '$IN' WHERE CAST(id AS INT) <= 3) " ++
        "SELECT COUNT(*) AS n, SUM(CAST(v AS INT)) AS s FROM '$IN' JOIN d ON id = did";
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const serial = try runCsvThreaded(alloc, &t1, input, q, 1);
    defer alloc.free(serial);
    var t4 = std.testing.tmpDir(.{});
    defer t4.cleanup();
    const par = try runCsvThreaded(alloc, &t4, input, q, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("n,s\n3,60\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

test "parallel CSV aggregate: filter/select prefix + sort/limit tail (threads>1)" {
    const alloc = std.testing.allocator;
    const input = "id,g,v\n1,a,10\n2,b,20\n3,a,30\n4,b,5\n5,a,50\n";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runCsvThreaded(alloc, &tmp, input, "SELECT g, SUM(CAST(v AS INT)) AS s FROM '$IN' WHERE CAST(v AS INT) > 6 GROUP BY g ORDER BY s DESC LIMIT 1", 4);
    defer alloc.free(out);
    try std.testing.expectEqualStrings("g,s\na,90\n", out);
}

test "parallel CSV distinct (threads>1): dedups across chunks" {
    const alloc = std.testing.allocator;
    const input = "id,g\n1,a\n2,b\n3,a\n4,c\n5,b\n6,a\n";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runCsvThreaded(alloc, &tmp, input, "SELECT DISTINCT g FROM '$IN' ORDER BY g ASC", 4);
    defer alloc.free(out);
    try std.testing.expectEqualStrings("g\na\nb\nc\n", out);
}

test "parallel CSV distinct: the first row per key by file position, in file order, as one lane gives" {
    const alloc = std.testing.allocator;
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,k,s,f\n");
    for (0..6000) |i| try input.writer().print("{d},{d},k{d},{s}\n", .{ i, (i * 7919) % 613, (i * 31) % 97, if (i % 5 == 0) "-0.0" else if (i % 5 == 1) "0.0" else "1.5" });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "SELECT DISTINCT ON (k) k, id FROM '$IN'",
        "SELECT DISTINCT ON (s, k) s, k, id FROM '$IN'",
        "SELECT DISTINCT s, f FROM '$IN'",
    }) |q| {
        const one = try runCsvThreaded(alloc, &tmp, input.items, q, 1);
        defer alloc.free(one);
        const four = try runCsvThreaded(alloc, &tmp, input.items, q, 4);
        defer alloc.free(four);
        try std.testing.expectEqualStrings(one, four);
    }
    const first = try runCsvThreaded(alloc, &tmp, input.items, "SELECT DISTINCT ON (k) k, id FROM '$IN' WHERE k = 0", 4);
    defer alloc.free(first);
    try std.testing.expectEqualStrings("k,id\n0,0\n", first);
}

test "parallel CSV Top-N: sort | limit (threads>1)" {
    const alloc = std.testing.allocator;
    const input = "id,v\n1,10\n2,40\n3,20\n4,50\n5,30\n";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runCsvThreaded(alloc, &tmp, input, "SELECT id, CAST(v AS INT) AS v FROM '$IN' ORDER BY v DESC, id ASC LIMIT 3", 4);
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,v\n4,50\n2,40\n5,30\n", out);
}

test "parallel CSV aggregate: grouped agg (threads>1) merges partials by key" {
    const alloc = std.testing.allocator;
    const input = "id,g,v\n1,a,10\n2,b,20\n3,a,30\n4,b,40\n5,a,50\n";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const par = try runCsvThreaded(alloc, &tmp, input, "SELECT g, SUM(CAST(v AS INT)) AS s FROM '$IN' GROUP BY g", 4);
    defer alloc.free(par);
    try std.testing.expect(std.mem.startsWith(u8, par, "g,s\n"));
    try std.testing.expect(std.mem.indexOf(u8, par, "a,90\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, par, "b,60\n") != null);
    try std.testing.expectEqual(@as(usize, 3), std.mem.count(u8, par, "\n"));
}

const float_order_csv =
    "g,v\n" ++
    "a,1\n" ++ "a,1\n" ++ "a,1\n" ++ "a,1\n" ++
    "a,1\n" ++ "a,1\n" ++ "a,1\n" ++ "a,1\n" ++
    "a,10000000000000000\n";

test "parallel CSV aggregate: float SUM combines partials in chunk order" {
    const alloc = std.testing.allocator;
    for ([_]usize{ 4, 8, 8, 8, 8 }) |threads| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const out = try runCsvThreaded(alloc, &tmp, float_order_csv, "SELECT g, SUM(CAST(v AS FLOAT)) AS s FROM '$IN' GROUP BY g", threads);
        defer alloc.free(out);
        try std.testing.expectEqualStrings("g,s\na,10000000000000008\n", out);
    }
}

test "parallel CSV aggregate: high-cardinality combine is partitioned and exact" {
    const alloc = std.testing.allocator;
    const ngroups = (agg_combine_parallel_min * 3) / 2;
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("k,v\n");
    for (0..ngroups) |k| {
        try input.writer().print("{d},1\n{d},2\n", .{ k, k });
    }

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runCsvThreaded(alloc, &tmp, input.items, "SELECT k, COUNT(*) AS c, SUM(CAST(v AS INT)) AS s FROM '$IN' GROUP BY k", 4);
    defer alloc.free(out);

    var seen: usize = 0;
    var it = std.mem.tokenizeScalar(u8, out, '\n');
    _ = it.next();
    while (it.next()) |line| {
        var f = std.mem.tokenizeScalar(u8, line, ',');
        const k = f.next().?;
        try std.testing.expectEqualStrings("2", f.next().?);
        try std.testing.expectEqualStrings("3", f.next().?);
        const kv = try std.fmt.parseInt(usize, k, 10);
        try std.testing.expect(kv < ngroups);
        seen += 1;
    }
    try std.testing.expectEqual(ngroups, seen);
}

test "parallel parquet aggregate: what an aggregate works out from a group's values at the end, a percentile, a mode or a list, is the serial run's for many groups, written or ordered by" {
    const alloc = std.testing.allocator;
    const harness = @import("harness.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/in.parquet' AS SELECT range % 20000 AS g, (range * 7919) % 1000003 AS x FROM RANGE(200000);", 1, &.{});
    const aggs = [_][]const u8{
        "median(x)",
        "percentile_cont(0.3) WITHIN GROUP (ORDER BY x)",
        "percentile_disc(0.3) WITHIN GROUP (ORDER BY x)",
        "mode(x)",
        "string_agg(CAST(x AS STRING), '+' ORDER BY x)",
        "entropy(x)",
    };
    for (aggs, 0..) |agg, i| for ([_][]const u8{ "", " ORDER BY m DESC, g LIMIT 100" }) |tail| {
        if (tail.len > 0 and i % 2 == 0) continue;
        var serial: ?[]u8 = null;
        defer if (serial) |f| alloc.free(f);
        for ([_]usize{ 1, 8 }) |threads| {
            const query = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS SELECT g, {s} AS m FROM '$B/in.parquet' GROUP BY g{s};", .{ agg, tail });
            defer alloc.free(query);
            try harness.checkAndRun(alloc, &tmp, query, threads, &.{});
            const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 26);
            defer alloc.free(out);
            const lines = try harness.sortedLines(alloc, out);
            defer alloc.free(lines);
            const text = try std.mem.join(alloc, "\n", lines);
            if (serial) |want| {
                defer alloc.free(text);
                if (!std.mem.eql(u8, want, text)) {
                    std.debug.print("{s}{s}: -j {d} is not the serial answer\n", .{ agg, tail, threads });
                    return error.TestUnexpectedResult;
                }
            } else serial = text;
        }
    };
}

test "parallel CSV aggregate: the partitioned combine is reproducible" {
    const alloc = std.testing.allocator;
    const ngroups = (agg_combine_parallel_min * 3) / 2;
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("k,v\n");
    for (0..ngroups) |k| {
        try input.writer().print("{d},1\n{d},1\n{d},10000000000000000\n", .{ k, k, k });
    }

    var first: ?[]u8 = null;
    defer if (first) |f| alloc.free(f);
    for (0..4) |_| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const out = try runCsvThreaded(alloc, &tmp, input.items, "SELECT k, SUM(CAST(v AS FLOAT)) AS s FROM '$IN' GROUP BY k ORDER BY k", 8);
        if (first) |f| {
            defer alloc.free(out);
            try std.testing.expectEqualStrings(f, out);
        } else {
            first = out;
        }
    }

    var rows: usize = 0;
    var it = std.mem.tokenizeScalar(u8, first.?, '\n');
    try std.testing.expectEqualStrings("k,s", it.next().?);
    while (it.next()) |line| : (rows += 1) {
        var f = std.mem.tokenizeScalar(u8, line, ',');
        try std.testing.expectEqual(rows, try std.fmt.parseInt(usize, f.next().?, 10));
        try std.testing.expect(f.next() != null);
        try std.testing.expect(f.next() == null);
    }
    try std.testing.expectEqual(ngroups, rows);
}

/// Run a join script over `in.csv` (probe) + `lookup.csv` (build) at an explicit
/// thread count. `$IN`/`$LOOKUP` in `body` are replaced with the two paths; the
/// result comes back as written, since lanes keep file order.
fn runJoinThreaded(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, body: []const u8, threads: usize) ![]u8 {
    var lanes: usize = 0;
    return runJoinLanes(alloc, tmp, body, threads, &lanes);
}

/// `runJoinThreaded`, also reporting how many lanes the run used.
fn runJoinLanes(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, body: []const u8, threads: usize, lanes: *usize) ![]u8 {
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_name = try std.fmt.allocPrint(alloc, "out{d}.csv", .{threads});
    defer alloc.free(out_name);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const lookup_path = try std.fs.path.join(alloc, &.{ base, "lookup.csv" });
    defer alloc.free(lookup_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, out_name });
    defer alloc.free(out_path);

    const q1 = try std.mem.replaceOwned(u8, alloc, body, "$IN", in_path);
    defer alloc.free(q1);
    const q2 = try std.mem.replaceOwned(u8, alloc, q1, "$LOOKUP", lookup_path);
    defer alloc.free(q2);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS {s};", .{ out_path, q2 });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    var summary: basalt.obs.Summary = .{ .run_id = 0 };
    _ = try exec(alloc, script, .{ .threads = threads, .morsel_bytes = 1 << 10, .summary_out = &summary }, &rdiag);
    lanes.* = summary.threads;
    return tmp.dir.readFileAlloc(alloc, out_name, 1 << 20);
}

fn writeJoinFixtures(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir) !void {
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,code\n");
    var i: usize = 0;
    while (i < 2000) : (i += 1) try in.writer().print("{d},{c}\n", .{ i, "ABCDE"[i % 5] });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in.items });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "code,label\nA,Apple\nB,Banana\nC,Cherry\n" });
}

test "parallel join: inner join over CSV chunks matches the serial driver" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinFixtures(alloc, &tmp);

    const body =
        "WITH labels AS (SELECT * FROM '$LOOKUP') " ++
        "SELECT t.id, l.label FROM '$IN' t JOIN labels l ON t.code = l.code";

    const serial = try runJoinThreaded(alloc, &tmp, body, 1);
    defer alloc.free(serial);
    const par = try runJoinThreaded(alloc, &tmp, body, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings(serial, par);
    try std.testing.expectEqual(@as(usize, 1201), std.mem.count(u8, par, "\n"));
    try std.testing.expect(std.mem.startsWith(u8, par, "id,label\n0,Apple\n1,Banana\n2,Cherry\n5,Apple\n"));
    try std.testing.expect(std.mem.endsWith(u8, par, "\n1995,Apple\n1996,Banana\n1997,Cherry\n"));
}

test "parallel join: an int key meets a float key near 2^53 as a float on lanes, whichever side is built" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,k\n");
    for (0..2000) |i| {
        if (i % 5 == 0) try in.writer().print("{d},9007199254740992\n", .{i}) else try in.writer().print("{d},{d}\n", .{ i, i });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in.items });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "k\n9007199254740993\n7\n" });

    for ([_][2][]const u8{ .{ "INT", "FLOAT" }, .{ "FLOAT", "INT" } }) |c| {
        const body = try std.fmt.allocPrint(alloc, "WITH l AS (SELECT CAST(k AS {s}) AS lk FROM '$LOOKUP') " ++
            "SELECT t.id FROM '$IN' t JOIN l ON CAST(t.k AS {s}) = l.lk", .{ c[1], c[0] });
        defer alloc.free(body);
        var lanes: usize = 0;
        const par = try runJoinLanes(alloc, &tmp, body, 4, &lanes);
        defer alloc.free(par);
        try std.testing.expect(lanes > 1);
        try std.testing.expectEqual(@as(usize, 402), std.mem.count(u8, par, "\n"));
    }

    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    try tmp.dir.makeDir("lk");
    const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/lk/a.parquet' AS SELECT CAST(k AS INT) AS ik, CAST(k AS FLOAT) AS fk FROM '{s}/lookup.csv' WHERE CAST(k AS INT) <> 7;" ++
        "LOAD INTO '{s}/lk/b.parquet' AS SELECT CAST(k AS INT) AS ik, CAST(k AS FLOAT) AS fk FROM '{s}/lookup.csv' WHERE CAST(k AS INT) = 7;", .{ base, base, base, base });
    defer alloc.free(load);
    var rdiag: Diag = .{};
    _ = try exec(alloc, load, .{ .threads = 1 }, &rdiag);
    for ([_][2][]const u8{ .{ "INT", "fk" }, .{ "FLOAT", "ik" } }) |c| {
        const body = try std.fmt.allocPrint(alloc, "WITH l AS (SELECT * FROM '{s}/lk/') SELECT t.id FROM '$IN' t JOIN l ON CAST(t.k AS {s}) = l.{s}", .{ base, c[0], c[1] });
        defer alloc.free(body);
        var lanes: usize = 0;
        const par = try runJoinLanes(alloc, &tmp, body, 4, &lanes);
        defer alloc.free(par);
        try std.testing.expect(lanes > 1);
        try std.testing.expectEqual(@as(usize, 402), std.mem.count(u8, par, "\n"));
    }
}

test "parallel join: left join keeps unmatched probe rows on every lane" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinFixtures(alloc, &tmp);

    const body =
        "WITH labels AS (SELECT * FROM '$LOOKUP') " ++
        "SELECT t.id, l.label FROM '$IN' t LEFT JOIN labels l ON t.code = l.code";

    const serial = try runJoinThreaded(alloc, &tmp, body, 1);
    defer alloc.free(serial);
    const par = try runJoinThreaded(alloc, &tmp, body, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings(serial, par);
    try std.testing.expectEqual(@as(usize, 2001), std.mem.count(u8, par, "\n"));
    try std.testing.expect(std.mem.startsWith(u8, par, "id,label\n0,Apple\n1,Banana\n2,Cherry\n3,\n4,\n5,Apple\n"));
    try std.testing.expect(std.mem.endsWith(u8, par, "\n1997,Cherry\n1998,\n1999,\n"));
}

test "parallel join: a suffix filter on a right-side column runs after the join" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinFixtures(alloc, &tmp);

    const body =
        "WITH labels AS (SELECT * FROM '$LOOKUP') " ++
        "SELECT t.id, l.label FROM '$IN' t JOIN labels l ON t.code = l.code WHERE l.label = 'Cherry'";

    const serial = try runJoinThreaded(alloc, &tmp, body, 1);
    defer alloc.free(serial);
    const par = try runJoinThreaded(alloc, &tmp, body, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings(serial, par);
    try std.testing.expectEqual(@as(usize, 401), std.mem.count(u8, par, "\n"));
    try std.testing.expect(std.mem.startsWith(u8, par, "id,label\n2,Cherry\n7,Cherry\n12,Cherry\n"));
    try std.testing.expect(std.mem.endsWith(u8, par, "\n1992,Cherry\n1997,Cherry\n"));
    try std.testing.expect(std.mem.indexOf(u8, par, "Apple") == null);
}

test "parallel join then GROUP BY matches serial" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinFixtures(alloc, &tmp);

    const body =
        "WITH labels AS (SELECT * FROM '$LOOKUP') " ++
        "SELECT l.label, COUNT(*) AS n FROM '$IN' t JOIN labels l ON t.code = l.code GROUP BY l.label ORDER BY l.label";

    const serial = try runJoinThreaded(alloc, &tmp, body, 1);
    defer alloc.free(serial);
    const par = try runJoinThreaded(alloc, &tmp, body, 4);
    defer alloc.free(par);

    try std.testing.expectEqualStrings("label,n\nApple,400\nBanana,400\nCherry,400\n", serial);
    try std.testing.expectEqualStrings(serial, par);
}

/// A probe side with null codes and a code nothing on the right has, and a build
/// side with a duplicate key, a null key and keys nothing on the left has.
fn writeOuterJoinFixtures(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir) !void {
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,code\n");
    for (0..3000) |i| {
        if (i % 7 == 0) {
            try in.writer().print("{d},\n", .{i});
        } else try in.writer().print("{d},{c}\n", .{ i, "ABCDE"[i % 5] });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in.items });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "code,label\nA,Apple\nX,Xigua\nB,Banana\n,Nul\nA,Avocado\nZ,Zucchini\nC,Cherry\n" });
}

/// The rows of `body` at -j 1 and at -j 4, which must be identical and the -j 4 run
/// must have used lanes; returns the -j 4 output.
fn outerJoinSerialVsLanes(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, body: []const u8) ![]u8 {
    var serial_lanes: usize = 0;
    const serial = try runJoinLanes(alloc, tmp, body, 1, &serial_lanes);
    defer alloc.free(serial);
    var par_lanes: usize = 0;
    const par = try runJoinLanes(alloc, tmp, body, 4, &par_lanes);
    errdefer alloc.free(par);
    try std.testing.expectEqualStrings(serial, par);
    try std.testing.expect(par_lanes > 1);
    return par;
}

test "parallel join: RIGHT and FULL joins run on lanes and drain the unmatched build rows once, last, in build order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeOuterJoinFixtures(alloc, &tmp);

    const with = "WITH labels AS (SELECT * FROM '$LOOKUP') SELECT t.id, l.code, l.label FROM '$IN' t ";
    const Case = struct { body: []const u8, lines: usize, head: []const u8, tail: []const u8 };
    const cases = [_]Case{
        .{
            .body = with ++ "RIGHT JOIN labels l ON t.code = l.code",
            .lines = 2060,
            .head = "id,code,label\n1,B,Banana\n2,C,Cherry\n5,A,Apple\n5,A,Avocado\n6,B,Banana\n",
            .tail = "\n2995,A,Apple\n2995,A,Avocado\n2997,C,Cherry\n,X,Xigua\n,,Nul\n,Z,Zucchini\n",
        },
        .{
            .body = with ++ "FULL JOIN labels l ON t.code = l.code",
            .lines = 3518,
            .head = "id,code,label\n0,,\n1,B,Banana\n2,C,Cherry\n3,,\n4,,\n5,A,Apple\n5,A,Avocado\n",
            .tail = "\n2997,C,Cherry\n2998,,\n2999,,\n,X,Xigua\n,,Nul\n,Z,Zucchini\n",
        },
        .{
            .body = with ++ "RIGHT JOIN labels l ON t.code = l.code AND t.id < 3",
            .lines = 8,
            .head = "id,code,label\n1,B,Banana\n2,C,Cherry\n",
            .tail = "\n2,C,Cherry\n,A,Apple\n,X,Xigua\n,,Nul\n,A,Avocado\n,Z,Zucchini\n",
        },
        .{
            .body = with ++ "FULL JOIN labels l ON t.code = l.code AND t.id < 3",
            .lines = 3006,
            .head = "id,code,label\n0,,\n1,B,Banana\n2,C,Cherry\n3,,\n",
            .tail = "\n2999,,\n,A,Apple\n,X,Xigua\n,,Nul\n,A,Avocado\n,Z,Zucchini\n",
        },
        .{
            .body = with ++ "FULL JOIN labels l ON t.code = l.code WHERE t.id IS NULL OR t.id < 6",
            .lines = 11,
            .head = "id,code,label\n0,,\n1,B,Banana\n2,C,Cherry\n3,,\n4,,\n5,A,Apple\n5,A,Avocado\n",
            .tail = "\n5,A,Avocado\n,X,Xigua\n,,Nul\n,Z,Zucchini\n",
        },
        .{
            .body = with ++ "RIGHT JOIN labels l ON t.code = l.code WHERE l.label <> 'Banana'",
            .lines = 1546,
            .head = "id,code,label\n2,C,Cherry\n5,A,Apple\n5,A,Avocado\n",
            .tail = "\n2995,A,Avocado\n2997,C,Cherry\n,X,Xigua\n,,Nul\n,Z,Zucchini\n",
        },
        .{
            .body = with ++ "RIGHT JOIN labels l ON t.code = l.code WHERE t.id IS NULL",
            .lines = 4,
            .head = "id,code,label\n,X,Xigua\n",
            .tail = "\n,X,Xigua\n,,Nul\n,Z,Zucchini\n",
        },
    };
    for (cases) |case| {
        const out = try outerJoinSerialVsLanes(alloc, &tmp, case.body);
        defer alloc.free(out);
        try std.testing.expectEqual(case.lines, std.mem.count(u8, out, "\n"));
        try std.testing.expect(std.mem.startsWith(u8, out, case.head));
        try std.testing.expect(std.mem.endsWith(u8, out, case.tail));
    }
}

test "parallel join: a FULL join's drained rows land after the lanes' row groups in a Parquet sink" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeOuterJoinFixtures(alloc, &tmp);
    const body =
        "WITH labels AS (SELECT * FROM '$LOOKUP') " ++
        "SELECT t.id, l.code, l.label FROM '$IN' t FULL JOIN labels l ON t.code = l.code";

    var outs: [2][]u8 = undefined;
    for ([_]usize{ 1, 4 }, &outs) |threads, *out| {
        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
        defer alloc.free(in_path);
        const lookup_path = try std.fs.path.join(alloc, &.{ base, "lookup.csv" });
        defer alloc.free(lookup_path);
        const pq_path = try std.fs.path.join(alloc, &.{ base, "out.parquet" });
        defer alloc.free(pq_path);
        const back_path = try std.fs.path.join(alloc, &.{ base, "back.csv" });
        defer alloc.free(back_path);
        const q1 = try std.mem.replaceOwned(u8, alloc, body, "$IN", in_path);
        defer alloc.free(q1);
        const q2 = try std.mem.replaceOwned(u8, alloc, q1, "$LOOKUP", lookup_path);
        defer alloc.free(q2);
        const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS {s};", .{ pq_path, q2 });
        defer alloc.free(load);
        const back = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS SELECT * FROM '{s}';", .{ back_path, pq_path });
        defer alloc.free(back);

        var rdiag: Diag = .{};
        var summary: basalt.obs.Summary = .{ .run_id = 0 };
        _ = try exec(alloc, load, .{ .threads = threads, .morsel_bytes = 1 << 10, .summary_out = &summary }, &rdiag);
        if (threads > 1) try std.testing.expect(summary.threads > 1);
        _ = try exec(alloc, back, .{ .threads = 1 }, &rdiag);
        out.* = try tmp.dir.readFileAlloc(alloc, "back.csv", 1 << 20);
    }
    defer for (outs) |o| alloc.free(o);
    try std.testing.expectEqualStrings(outs[0], outs[1]);
    try std.testing.expectEqual(@as(usize, 3518), std.mem.count(u8, outs[1], "\n"));
    try std.testing.expect(std.mem.endsWith(u8, outs[1], "\n2999,,\n,X,Xigua\n,,Nul\n,Z,Zucchini\n"));
}

test "a CSV read with a delimiter and an encoding fans out over lanes and reads each chunk in that dialect" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("cidade;valor\n");
    for (0..3000) |i| try input.writer().print("{s};{d}\n", .{ if (i % 3 == 0) "Bel\xe9m" else if (i % 3 == 1) "Goi\xe2nia" else "Macei\xf3", i % 7 });
    const q = "SELECT cidade, COUNT(*) AS n, SUM(valor) AS s FROM '$IN' WITH (delimiter = ';', encoding = 'latin1') GROUP BY cidade ORDER BY cidade";
    const want = "cidade,n,s\nBelém,1000,2999\nGoiânia,1000,2998\nMaceió,1000,2997\n";
    const serial = try runToString(alloc, &tmp, input.items, q);
    defer alloc.free(serial);
    try std.testing.expectEqualStrings(want, serial);
    const lanes = try runCsvThreaded(alloc, &tmp, input.items, q, 4);
    defer alloc.free(lanes);
    try std.testing.expectEqualStrings(want, lanes);
}

test "parallel parquet: an aggregate after DISTINCT and a HAVING both fan out and the sink gets the tail's columns" {
    const alloc = std.testing.allocator;
    var t1 = std.testing.tmpDir(.{});
    defer t1.cleanup();
    const dist = try runParquetThreaded(alloc, &t1, "SELECT COUNT(*) AS n, MIN(g) AS mg FROM (SELECT DISTINCT g FROM '$IN') t", 4);
    defer alloc.free(dist);
    try std.testing.expectEqualStrings("n,mg\n4,0\n", dist);
    var t2 = std.testing.tmpDir(.{});
    defer t2.cleanup();
    const having = try runParquetThreaded(alloc, &t2, "SELECT g, COUNT(*) AS c FROM '$IN' GROUP BY g HAVING SUM(id) > 3125000 ORDER BY g", 4);
    defer alloc.free(having);
    try std.testing.expectEqualStrings("g,c\n0,1250\n3,1250\n", having);
}

/// Four row groups whose strings barely compress: a file several times what its open
/// brings along, so most of its row groups take a request each, the last, a short one,
/// none.
const remote_rows = "SELECT range AS id, range % 7 AS g, 'v' || CAST(range * 2654435761 % 4294967296 AS VARCHAR) AS s FROM RANGE(350000)";

/// The HEADs, ranges and whole bodies `srv` was asked for.
fn expectRequests(srv: *basalt.http_fake.RangeServer, want: [3]usize) !void {
    try std.testing.expectEqual(want, .{ srv.heads.load(.seq_cst), srv.partial.load(.seq_cst), srv.whole.load(.seq_cst) });
}

test "a remote Parquet file splits at row groups over coalesced ranged reads, opened by the first, and is downloaded once when its server ignores ranges" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);

    const queries = [_][]const u8{
        "SELECT g, count(*) AS n, sum(id) AS t, max(s) AS m FROM {s} GROUP BY g ORDER BY g",
        "SELECT id, s FROM {s} WHERE id % 50000 = 7",
    };
    for (queries) |q| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const a = parena.allocator();
        const local = try std.mem.replaceOwned(u8, a, q, "{s}", "'$B/t.parquet'");
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{local}), 1, &.{});
        const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 16);
        for ([_]bool{ false, true }) |ignore| {
            var srv: basalt.http_fake.RangeServer = undefined;
            try srv.start(data, ignore);
            defer srv.stop();
            const remote = try std.mem.replaceOwned(u8, a, q, "{s}", try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")}));
            try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{remote}), 4, &.{});
            try harness.expectFile(&tmp, "got.csv", want);
            try expectRequests(&srv, if (ignore) .{ 1, 0, 2 } else .{ 0, 1 + 3, 0 });
        }
    }
}

test "a remote Parquet file copied into a Parquet file as its chunks stand has its footer read once and its row groups asked for ahead" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/want.parquet' AS SELECT s AS t, id FROM '$B/t.parquet';", 1, &.{});
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);
    const want = try tmp.dir.readFileAlloc(alloc, "want.parquet", 1 << 26);
    defer alloc.free(want);
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]bool{ false, true }) |ignore| {
        var srv: basalt.http_fake.RangeServer = undefined;
        try srv.start(data, ignore);
        defer srv.stop();
        srv.hold_ms = 2000;
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.parquet' AS SELECT s AS t, id FROM '{s}';", .{try srv.url(a, "/t.parquet")}), 1, &.{});
        const got = try tmp.dir.readFileAlloc(a, "got.parquet", 1 << 26);
        try std.testing.expect(std.mem.eql(u8, want, got));
        if (ignore) continue;
        try expectRequests(&srv, .{ 0, 1 + 3, 0 });
        try std.testing.expect(srv.met.load(.seq_cst) > 0);
    }
}

test "a file whose connection is lost part way fails the run, whatever its format, and never answers from the part that came" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    const rows = "SELECT 100000 + range AS iiiid FROM RANGE(200001)";
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "t.csv", "t.csv.gz", "t.ndjson", "t.json", "t.xml", "t.avro", "t.zip :: t.csv" }) |name| {
        const file = name[0 .. std.mem.indexOf(u8, name, " ::") orelse name.len];
        if (std.mem.endsWith(u8, file, ".zip")) {
            var aw = std.Io.Writer.Allocating.init(a);
            const z = try basalt.zipwrite.Writer.init(a, &aw.writer);
            try z.addStored("t.csv", try tmp.dir.readFileAlloc(a, "t.csv", 1 << 26));
            try z.finish();
            try tmp.dir.writeFile(.{ .sub_path = file, .data = aw.written() });
        } else try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}' AS {s};", .{ name, rows }), 1, &.{});
        const data = try tmp.dir.readFileAlloc(a, file, 1 << 26);
        for ([_]usize{ 1, 4 }) |threads| {
            var srv: basalt.http_fake.RangeServer = undefined;
            try srv.start(data, false);
            defer srv.stop();
            const query = try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS SELECT count(*) AS n FROM '{s}{s}';", .{ try srv.url(a, "/"), name });
            try harness.checkAndRun(alloc, &tmp, query, threads, &.{});
            try harness.expectFile(&tmp, "got.csv", "n\n200001\n");
            srv.cut_after.store(if (file.len < name.len) 2 else 0, .seq_cst);
            srv.cut.store(1000, .seq_cst);
            try harness.expectRunRefuses(alloc, &tmp, query, threads, "the connection was lost before the whole");
        }
    }
}

test "COUNT, MIN and MAX of a whole remote Parquet file are answered by its footer, on any number of lanes, a filter or another aggregate reading it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_]struct { []const u8, []const u8, bool }{
        .{ "count(*) AS n FROM {u}", "n\n350000\n", true },
        .{ "count(id) AS n, count(*) AS m FROM {u}", "n,m\n350000,350000\n", true },
        .{ "min(id) AS lo, max(id) AS hi, count(*) AS n FROM {u}", "lo,hi,n\n0,349999,350000\n", true },
        .{ "n + 1 AS n FROM (SELECT count(*) AS n FROM {u}) q", "n\n350001\n", true },
        .{ "sum(id) AS s FROM {u}", "s\n61249825000\n", false },
        .{ "count(*) AS n FROM {u} WHERE id >= 7", "n\n349993\n", false },
    };
    for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        var srv: basalt.http_fake.RangeServer = undefined;
        try srv.start(data, false);
        defer srv.stop();
        const query = try std.mem.replaceOwned(u8, a, c[0], "{u}", try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")}));
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS SELECT {s};", .{query}), threads, &.{});
        try harness.expectFile(&tmp, "got.csv", c[1]);
        errdefer std.debug.print("{s} -j {d}\n", .{ c[0], threads });
        try expectRequests(&srv, if (c[2]) .{ 0, 1, 0 } else .{ 0, 1 + 3, 0 });
    };
}

test "a LIMIT the first row group of a remote Parquet file satisfies asks for no other" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var srv: basalt.http_fake.RangeServer = undefined;
    try srv.start(data, false);
    defer srv.stop();
    const url = try srv.url(ar.allocator(), "/t.parquet");
    try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(ar.allocator(), "LOAD INTO '$B/got.csv' AS SELECT id, s FROM '{s}' LIMIT 2;", .{url}), 1, &.{});
    try harness.expectFile(&tmp, "got.csv", "id,s\n0,v0\n1,v2654435761\n");
    try expectRequests(&srv, .{ 0, 1 + 1, 0 });
}

test "a remote Parquet file's row groups no row of which passes the filters are ruled out by the filters' columns, the others never fetched" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS SELECT range AS id, range % 7 * 2 AS g, CASE WHEN range > 900000 THEN 'last' WHEN range % 3 > 0 THEN 't' || CAST(range % 50 AS VARCHAR) END AS s, 'v' || CAST(range * 2654435761 % 4294967296 AS VARCHAR) AS v FROM RANGE(1000000);", 1, &.{});
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_]struct { []const u8, bool }{
        .{ "SELECT id, v FROM {s} WHERE g = 5 ORDER BY id", true },
        .{ "SELECT count(*) AS n, max(v) AS m FROM {s} WHERE g IN (3, 5) AND s >= 't1'", true },
        .{ "SELECT id, v FROM {s} WHERE g = 4 AND s = 'last' AND id % 9973 = 0 ORDER BY id", false },
        .{ "SELECT count(*) AS n, max(v) AS m FROM {s} WHERE g = 4 AND s < 't2'", false },
        .{ "SELECT id, v FROM (SELECT * FROM {s} ORDER BY id LIMIT 30) t WHERE g = 4", false },
        .{ "SELECT id, v FROM {s} WHERE s = 'last' AND CAST(v AS INT) > 0", false },
    };
    for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        errdefer std.debug.print("{s} -j {d}\n", .{ c[0], threads });
        const local = try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{try std.mem.replaceOwned(u8, a, c[0], "{s}", "'$B/t.parquet'")});
        var srv: basalt.http_fake.RangeServer = undefined;
        try srv.start(data, false);
        defer srv.stop();
        const url = try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")});
        const remote = try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{try std.mem.replaceOwned(u8, a, c[0], "{s}", url)});
        if (std.mem.indexOf(u8, c[0], "CAST(v") != null) {
            try harness.expectRunRefuses(alloc, &tmp, local, threads, "is not an INT");
            try harness.expectRunRefuses(alloc, &tmp, remote, threads, "is not an INT");
            continue;
        }
        try harness.checkAndRun(alloc, &tmp, local, 1, &.{});
        try harness.checkAndRun(alloc, &tmp, remote, threads, &.{});
        try harness.expectFile(&tmp, "got.csv", try tmp.dir.readFileAlloc(a, "want.csv", 1 << 22));
        if (c[1] and threads == 1) try std.testing.expect(srv.sent.load(.seq_cst) < data.len * 3 / 4);
    };
}

test "a join's keys skip a remote Parquet file's row groups, which are then never fetched" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "id,tag\n200007,a\n250001,b\n299999,c\n" });
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);

    const join = "SELECT t.id, t.s, k.tag FROM {s} AS t JOIN '$B/k.csv' AS k ON t.id = k.id ORDER BY t.id";
    const scan = "SELECT count(*) AS n, max(s) AS m FROM {s}";
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    const a = parena.allocator();
    const local = try std.mem.replaceOwned(u8, a, join, "{s}", "'$B/t.parquet'");
    try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{local}), 1, &.{});
    const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 16);
    try std.testing.expectEqualStrings("id,s,tag\n200007,v530824471,a\n250001,v492748097,b\n299999,v2482480175,c\n", want);

    for ([_]usize{ 1, 4 }) |threads| {
        var fetched: [2]usize = undefined;
        for ([_][]const u8{ join, scan }, &fetched) |q, *count| {
            var srv: basalt.http_fake.RangeServer = undefined;
            try srv.start(data, false);
            defer srv.stop();
            const remote = try std.mem.replaceOwned(u8, a, q, "{s}", try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")}));
            try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{remote}), threads, &.{});
            if (q.ptr == join.ptr) try harness.expectFile(&tmp, "got.csv", want);
            count.* = srv.partial.load(.seq_cst);
        }
        try std.testing.expectEqual([2]usize{ 1 + 1, 1 + 3 }, fetched);
    }
}

test "a small file joined to a remote Parquet one is the side held, by the rows its footer counts, and its footer and each kept row group are fetched once" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "id,tag\n200007,a\n250001,b\n299999,c\n" });
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);

    const queries = [_][]const u8{
        "SELECT count(*) AS n, sum(t.id) AS i, max(t.s) AS m FROM '$B/k.csv' AS k JOIN {s} AS t ON t.id = k.id",
        "SELECT count(*) AS n, sum(t.id) AS i, max(t.s) AS m FROM {s} AS t JOIN '$B/k.csv' AS k ON t.id = k.id",
        "SELECT k.tag, t.id, t.s FROM '$B/k.csv' AS k JOIN {s} AS t ON t.id = k.id ORDER BY t.id",
    };
    for (queries) |q| for ([_]usize{ 1, 4 }) |threads| for ([_]bool{ false, true }) |ignore| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const a = parena.allocator();
        const local = try std.mem.replaceOwned(u8, a, q, "{s}", "'$B/t.parquet'");
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{local}), 1, &.{});
        const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 16);
        var srv: basalt.http_fake.RangeServer = undefined;
        try srv.start(data, ignore);
        defer srv.stop();
        const remote = try std.mem.replaceOwned(u8, a, q, "{s}", try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")}));
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{remote}), threads, &.{});
        try harness.expectFile(&tmp, "got.csv", want);
        try expectRequests(&srv, if (ignore) .{ 1, 0, 2 } else .{ 0, 1 + 1, 0 });
    };
}

test "a query that keeps its rows' order reads a remote Parquet right side once, for the left side's keys: its footer and each kept row group" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "id,tag\n299999,c\n200007,a\n250001,b\n" });
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);

    const queries = [_][]const u8{
        "SELECT k.tag, t.id, t.s FROM '$B/k.csv' AS k JOIN {s} AS t ON t.id = k.id",
        "SELECT * FROM '$B/k.csv' AS k LEFT JOIN {s} AS t ON t.id = k.id",
        "SELECT k.tag, t.s, row_number() OVER (ORDER BY t.id) AS n FROM '$B/k.csv' AS k JOIN {s} AS t ON t.id = k.id",
        "SELECT k.tag FROM '$B/k.csv' AS k WHERE k.id IN (SELECT id FROM {s})",
    };
    for (queries) |q| for ([_]usize{ 1, 4 }) |threads| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const a = parena.allocator();
        const local = try std.mem.replaceOwned(u8, a, q, "{s}", "'$B/t.parquet'");
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{local}), 1, &.{});
        const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 16);
        var srv: basalt.http_fake.RangeServer = undefined;
        try srv.start(data, false);
        defer srv.stop();
        const remote = try std.mem.replaceOwned(u8, a, q, "{s}", try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")}));
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{remote}), threads, &.{});
        try harness.expectFile(&tmp, "got.csv", want);
        try expectRequests(&srv, .{ 0, 1 + 1, 0 });
    };
}

test "a remote Parquet file a statement reads twice has its footer read once" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS " ++ remote_rows ++ ";", 1, &.{});
    const data = try tmp.dir.readFileAlloc(alloc, "t.parquet", 1 << 26);
    defer alloc.free(data);
    const q = "SELECT a.g, count(*) AS n, sum(b.id) AS t FROM {s} AS a JOIN {s} AS b ON a.id = b.id WHERE a.id % 1000 = 3 GROUP BY a.g ORDER BY a.g";
    for ([_]usize{ 1, 4 }) |threads| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const a = parena.allocator();
        const local = try std.mem.replaceOwned(u8, a, q, "{s}", "'$B/t.parquet'");
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{local}), 1, &.{});
        const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 16);
        var srv: basalt.http_fake.RangeServer = undefined;
        try srv.start(data, false);
        defer srv.stop();
        const remote = try std.mem.replaceOwned(u8, a, q, "{s}", try std.fmt.allocPrint(a, "'{s}'", .{try srv.url(a, "/t.parquet")}));
        const script = try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{remote});
        try harness.checkAndRun(alloc, &tmp, script, threads, &.{});
        try harness.expectFile(&tmp, "got.csv", want);
        try std.testing.expectEqual(@as(usize, 1), srv.ends.load(.seq_cst));
        try harness.checkAndRun(alloc, &tmp, script, threads, &.{});
        try std.testing.expectEqual(@as(usize, 2), srv.ends.load(.seq_cst));
        try std.testing.expectEqual(@as(usize, 0), srv.heads.load(.seq_cst));
    }
}

test "parallel parquet: row groups handed on in slices give the serial answer, nulls, strings and ties included" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS SELECT range AS id, range % 3 AS g, CASE WHEN range % 9 = 0 THEN NULL ELSE 'v' || CAST(range % 5 AS VARCHAR) END AS s FROM RANGE(350000);", 1, &.{});
    const queries = [_][]const u8{
        "SELECT s, COUNT(*) AS n, COUNT(s) AS c, SUM(id) AS t, MIN(id) AS lo FROM '$B/t.parquet' GROUP BY s ORDER BY s",
        "SELECT id, s FROM '$B/t.parquet' ORDER BY g, s LIMIT 25",
        "SELECT DISTINCT s, g FROM '$B/t.parquet' ORDER BY s, g",
        "SELECT id, s FROM '$B/t.parquet' WHERE id % 40000 = 8191 OR id % 40000 = 8192",
        "WITH b AS (SELECT id AS bid, s AS bs FROM '$B/t.parquet') SELECT bs, COUNT(*) AS n, COUNT(bs) AS c, SUM(id) AS t FROM '$B/t.parquet' JOIN b ON id = bid GROUP BY bs ORDER BY bs",
    };
    for (queries) |q| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const a = parena.allocator();
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/want.csv' AS {s};", .{q}), 1, &.{});
        const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 16);
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{q}), 4, &.{});
        try harness.expectFile(&tmp, "got.csv", want);
    }
}

test "parallel parquet: string columns sliced from row groups past their first rows round-trip through every file writer" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS SELECT range AS id, CASE WHEN range % 7 = 0 THEN NULL ELSE 'v' || CAST(range AS VARCHAR) END AS s FROM RANGE(350000);", 1, &.{});
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/want.csv' AS SELECT id, s FROM '$B/t.parquet' ORDER BY id;", 1, &.{});
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    const a = parena.allocator();
    const want = try tmp.dir.readFileAlloc(a, "want.csv", 1 << 24);
    for ([_][]const u8{ "arrow", "parquet", "jsonl", "xlsx", "csv" }) |ext| {
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.{s}' AS SELECT id, s FROM '$B/t.parquet';", .{ext}), 4, &.{});
        try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS SELECT id, s FROM '$B/out.{s}' ORDER BY id;", .{ext}), 1, &.{});
        try std.testing.expectEqualStrings(want, try tmp.dir.readFileAlloc(a, "got.csv", 1 << 24));
    }
}

test "one lane over Parquet writes, on a thread of its own, the rows four lanes write and in their order, a FULL join's unmatched ones last, into every file writer; a row that fails part way fails the run, its target left as it was" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    const a = parena.allocator();
    try harness.checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/t.parquet' AS SELECT range AS id, CASE WHEN range % 7 = 0 THEN NULL ELSE 'v' || CAST(range % 900 AS VARCHAR) END AS s FROM RANGE(140000);
        \\LOAD INTO '$B/l.csv' AS SELECT range * 3 AS k, 'w' || CAST(range AS VARCHAR) AS w FROM RANGE(50000);
    , 1, &.{});
    const queries = [_][]const u8{
        "SELECT id, s FROM '$B/t.parquet' WHERE id % 5 <> 1",
        "SELECT t.id, t.s, l.w FROM '$B/t.parquet' t FULL JOIN '$B/l.csv' l ON t.id = l.k",
    };
    for (queries, [_][]const []const u8{ &.{ "arrow", "parquet", "jsonl", "csv" }, &.{"parquet"} }) |q, exts| for (exts) |ext| {
        var got: [2][]const u8 = undefined;
        for ([_]usize{ 1, 4 }, &got) |threads, *g| {
            try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.{s}' AS {s};", .{ ext, q }), threads, &.{});
            try harness.checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/back.csv' AS SELECT * FROM '$B/out.{s}';", .{ext}), 1, &.{});
            g.* = try tmp.dir.readFileAlloc(a, "back.csv", 1 << 24);
        }
        try std.testing.expectEqualStrings(got[1], got[0]);
    };
    const base = try tmp.dir.realpathAlloc(a, ".");
    const before = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 24);
    const bad = try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS SELECT CAST(CASE WHEN id = 139000 THEN 'x' ELSE '1' END AS INT) AS n FROM '{s}/t.parquet';", .{ base, base });
    var diag: Diag = .{};
    try std.testing.expect(std.meta.isError(exec(alloc, bad, .{ .threads = 1, .log = .{ .quiet = true } }, &diag)));
    try std.testing.expectEqualStrings(before, try tmp.dir.readFileAlloc(a, "out.csv", 1 << 24));
}

test "past the memory limit, a GROUP BY over text that one file holds as a dictionary and another as plain strings gives the groups it gives in memory" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    const a = parena.allocator();
    try harness.checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/t/a.parquet' AS SELECT range AS id, 'v' || CAST(range % 50 AS VARCHAR) AS s FROM RANGE(4000);
        \\LOAD INTO '$B/t/b.parquet' AS SELECT range AS id, IF(range % 9 = 0, 'v' || CAST(range % 50 AS VARCHAR), 'u' || CAST(range AS VARCHAR)) AS s FROM RANGE(4000);
    , 1, &.{});
    const base = try tmp.dir.realpathAlloc(a, ".");
    try tmp.dir.makeDir("spill");
    const spill = try std.fs.path.join(a, &.{ base, "spill" });
    const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/o.csv' AS SELECT s, COUNT(*) AS n, SUM(id) AS t FROM '{s}/t/*.parquet' GROUP BY s ORDER BY s;", .{ base, base });
    var diag: Diag = .{};
    _ = try exec(alloc, script, .{ .threads = 1 }, &diag);
    const want = try tmp.dir.readFileAlloc(a, "o.csv", 1 << 20);
    _ = try exec(alloc, script, .{ .threads = 4, .op_memory = 1 << 17, .spill_dir = spill }, &diag);
    try std.testing.expectEqualStrings(want, try tmp.dir.readFileAlloc(a, "o.csv", 1 << 20));
}

test "ROLLUP, CUBE and GROUPING SETS of what partials cannot combine are the same rolled up on lanes, with a budget that sends them to the rows laid out per set, and over no rows with and without a total owed" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const harness = @import("harness.zig");
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    const a = parena.allocator();
    try harness.checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/t.csv' AS SELECT IF(range % 11 = 0, NULL, 'g' || CAST(range % 4 AS VARCHAR)) AS g, IF(range % 7 = 0, NULL, range % 3) AS h, range * 37 % 1009 AS v, 'u' || CAST(range % 700 AS VARCHAR) AS u FROM RANGE(9000);
    , 1, &.{});
    const base = try tmp.dir.realpathAlloc(a, ".");
    try tmp.dir.makeDir("spill");
    const spill = try std.fs.path.join(a, &.{ base, "spill" });
    const aggs = "COUNT(DISTINCT v) AS d, COUNT(DISTINCT u) AS du, AVG(v) AS m, MEDIAN(v) AS q, COUNT(*) AS n, MIN(u) AS lo";
    const cases = [_]struct { by: []const u8, where: []const u8 = "", rows: usize }{
        .{ .by = "ROLLUP (g, h)", .rows = 26 },
        .{ .by = "CUBE (g, h)", .rows = 30 },
        .{ .by = "GROUPING SETS ((g), (h), (g))", .rows = 14 },
        .{ .by = "g, ROLLUP (h)", .rows = 25 },
        .{ .by = "ROLLUP (g, h)", .where = "WHERE v < 0", .rows = 1 },
        .{ .by = "g, ROLLUP (h)", .where = "WHERE v < 0", .rows = 0 },
    };
    for (cases) |c| {
        const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/o.csv' AS SELECT g, h, GROUPING(g) AS gg, GROUPING(h) AS gh, {s} FROM '{s}/t.csv' {s} GROUP BY {s} HAVING COUNT(*) >= 0 ORDER BY gg, gh, g NULLS FIRST, h NULLS FIRST;", .{ base, aggs, base, c.where, c.by });
        var want: ?[]const u8 = null;
        for ([_]basalt.env.RunOptions{ .{ .threads = 1 }, .{ .threads = 4, .morsel_bytes = 1 << 12 }, .{ .threads = 4, .morsel_bytes = 1 << 12, .op_memory = 1 << 14, .spill_dir = spill } }) |o| {
            var diag: Diag = .{};
            _ = try exec(alloc, script, o, &diag);
            const got = try tmp.dir.readFileAlloc(a, "o.csv", 1 << 20);
            try std.testing.expectEqual(c.rows, std.mem.count(u8, got, "\n") - 1);
            try std.testing.expectEqualStrings(want orelse got, got);
            want = got;
        }
    }
}

test "parallel join sides: an IN or NOT IN over a grouped subquery, run on lanes into memory first, gives the serial rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var o = std.array_list.Managed(u8).init(alloc);
    defer o.deinit();
    var l = std.array_list.Managed(u8).init(alloc);
    defer l.deinit();
    try o.appendSlice("ok,cust,price\n");
    try l.appendSlice("lk,qty\n");
    for (0..4000) |i| {
        try o.writer().print("{d},{d},{d}\n", .{ i, i % 97, (i * 31) % 1000 });
        for (0..(i % 7) + 1) |n| try l.writer().print("{d},{d}\n", .{ i, (i + n * 13) % 50 });
    }
    try l.appendSlice(",5\n");
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = o.items });
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = l.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const queries = [_][]const u8{
        "SELECT o.cust, count(*) AS n, sum(l.qty) AS q FROM '$B/o.csv' o JOIN '$B/l.csv' l ON l.lk = o.ok WHERE o.ok IN (SELECT lk FROM '$B/l.csv' GROUP BY lk HAVING sum(qty) > 150) GROUP BY o.cust ORDER BY o.cust",
        "SELECT count(*) AS n, sum(o.price) AS p FROM '$B/o.csv' o WHERE o.ok NOT IN (SELECT lk FROM '$B/l.csv' GROUP BY lk HAVING count(*) > 5)",
        "SELECT count(*) AS n FROM '$B/o.csv' o JOIN (SELECT lk, sum(qty) AS s FROM '$B/l.csv' GROUP BY lk) t ON t.lk = o.ok JOIN (SELECT lk, sum(qty) AS s FROM '$B/l.csv' GROUP BY lk) u ON u.lk = o.ok WHERE t.s > 100",
    };
    for (queries) |tmpl| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const serial = try runScriptOpts(alloc, &tmp, script, .{ .threads = 1 });
        defer alloc.free(serial);
        const lanes = try runScriptOpts(alloc, &tmp, script, .{ .threads = 4, .morsel_bytes = 8 << 10 });
        defer alloc.free(lanes);
        try std.testing.expect(std.mem.count(u8, serial, "\n") >= 2);
        try std.testing.expectEqualStrings(serial, lanes);
    }
}

test "a filter under a GROUP BY: dropped rows neither fold, nor group, nor fail an argument they would overflow" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,k,a,v\n");
    var n = [_]i64{0} ** 5;
    var s = [_]i64{0} ** 5;
    for (0..6000) |i| {
        if (i % 10 == 3) {
            try input.writer().print("{d},zz,4000000000,-1\n", .{i});
            continue;
        }
        const g = i % 5;
        const a: i64 = @intCast(i % 97);
        try input.writer().print("{d},{c},{d},1\n", .{ i, "abcde"[g], a });
        n[g] += 1;
        s[g] += a * a + (if (a > 50) @as(i64, 1) else 0);
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    var want = std.array_list.Managed(u8).init(alloc);
    defer want.deinit();
    try want.appendSlice("k,n,s\n");
    for (0..5) |g| try want.writer().print("{c},{d},{d}\n", .{ "abcde"[g], n[g], s[g] });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/out.csv' AS SELECT k, COUNT(*) AS n, SUM(a * a + CASE WHEN a > 50 THEN 1 ELSE 0 END) AS s FROM '{0s}/in.csv' WHERE v > 0 GROUP BY k ORDER BY k;", .{base});
    defer alloc.free(script);
    for ([_]usize{ 1, 4 }) |threads| {
        var diag: Diag = .{};
        _ = try exec(alloc, script, .{ .threads = threads, .morsel_bytes = 4 << 10, .log = .{ .quiet = true } }, &diag);
        const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 16);
        defer alloc.free(out);
        try std.testing.expectEqualStrings(want.items, out);
    }
}
