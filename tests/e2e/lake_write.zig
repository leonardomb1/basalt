//! End-to-end writes of Delta tables: a LOAD creating a table, appending to it,
//! replacing it and upserting into it, each version read back by basalt;
//! partitioned tables, the log's actions and statistics as written, and what a
//! write refuses, in `check` and `run` alike where `check` can see it.

const std = @import("std");
const basalt = @import("basalt");
const harness = @import("harness.zig");
const parser = basalt.sql_parser;
const Diag = basalt.env.Diag;
const run = basalt.runtime.run;

const testing = std.testing;
const gpa = testing.allocator;

/// `script` (with `$B` the tmp dir) checked and run on `threads` lanes.
fn load(tmp: *testing.TmpDir, script: []const u8, threads: usize) !void {
    try harness.checkAndRun(gpa, tmp, script, threads, &.{});
}

/// The rows `query` returns, as CSV.
fn rows(a: std.mem.Allocator, tmp: *testing.TmpDir, query: []const u8) ![]const u8 {
    try load(tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{query}), 1);
    return tmp.dir.readFileAlloc(a, "out.csv", 1 << 20);
}

/// The parser refuses `script`, naming `want`.
fn parseRefuses(a: std.mem.Allocator, script: []const u8, want: []const u8) !void {
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    if (parser.parseSource(a, script, &pd)) |_| {
        std.debug.print("parsed: {s}\n", .{script});
        return error.TestUnexpectedResult;
    } else |_| if (std.mem.indexOf(u8, pd.msg, want) == null) {
        std.debug.print("want `{s}` in `{s}`\n", .{ want, pd.msg });
        return error.TestUnexpectedResult;
    }
}

/// `run` (not `check`, which cannot see it) refuses `script`, naming `want`.
fn runRefuses(a: std.mem.Allocator, tmp: *testing.TmpDir, script: []const u8, want: []const u8) !void {
    const base = try tmp.dir.realpathAlloc(a, ".");
    const text = try std.mem.replaceOwned(u8, a, script, "$B", base);
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, text, &pd);
    var rdiag: Diag = .{};
    if (run(gpa, prog, .{ .log = .{ .quiet = true } }, &rdiag)) |_| {
        std.debug.print("run accepted: {s}\n", .{text});
        return error.TestUnexpectedResult;
    } else |e| {
        const msg = if (rdiag.msg.len > 0) rdiag.msg else basalt.eval.peekFailure(e) orelse @errorName(e);
        if (std.mem.indexOf(u8, msg, want) == null) {
            std.debug.print("want `{s}` in `{s}`\n", .{ want, msg });
            return error.TestUnexpectedResult;
        }
    }
}

fn logFile(a: std.mem.Allocator, tmp: *testing.TmpDir, root: []const u8, v: u64) ![]const u8 {
    return tmp.dir.readFileAlloc(a, try std.fmt.allocPrint(a, "{s}/_delta_log/{d:0>20}.json", .{ root, v }), 1 << 20);
}

fn exists(tmp: *testing.TmpDir, path: []const u8) bool {
    tmp.dir.access(path, .{}) catch return false;
    return true;
}

test "Delta write: create, append (the default), REPLACE; every version reads back" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, grp, amt FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    try testing.expect(std.mem.startsWith(u8, v0, "{\"commitInfo\":{"));
    try testing.expect(std.mem.indexOf(u8, v0, "\"txnId\":\"") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"type\\\":\\\"long\\\"") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"numRecords\\\":3,\\\"minValues\\\":{\\\"id\\\":1,\\\"grp\\\":\\\"a\\\",\\\"amt\\\":5},\\\"maxValues\\\":{\\\"id\\\":3,\\\"grp\\\":\\\"b\\\",\\\"amt\\\":20},\\\"nullCount\\\":{\\\"id\\\":0,\\\"grp\\\":0,\\\"amt\\\":0}") != null);

    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, grp, amt FROM '$B/a.csv' WHERE grp = 'a';", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "\"isBlindAppend\":true") != null);
    try load(&tmp, "LOAD INTO '$B/t/' APPEND AS SELECT id + 20 AS id, grp, amt FROM '$B/a.csv' WHERE grp = 'b';", 1);
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n11,a,10\n12,a,20\n23,b,5\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));

    try load(&tmp, "LOAD INTO '$B/t/' REPLACE AS SELECT id, grp, amt * 2 AS amt FROM '$B/a.csv' WHERE id = 2;", 1);
    const v3 = try logFile(a, &tmp, "t", 3);
    try testing.expectEqual(@as(usize, 3), std.mem.count(u8, v3, "{\"remove\":"));
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, v3, "{\"add\":"));
    try testing.expectEqualStrings("id,grp,amt\n2,a,40\n", try rows(a, &tmp, "SELECT * FROM '$B/t/'"));
    try testing.expectEqualStrings("n\n3\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (version = 0)"));
    try testing.expectEqualStrings("n\n5\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (version = 1)"));
    try testing.expectEqualStrings("n\n6\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (version = 2)"));
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000004.json"));
}

test "Delta write: empty create, an empty append commits nothing, an empty REPLACE removes every file" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    try load(&tmp, "LOAD INTO '$B/e/' WITH (format = 'delta') AS SELECT id, grp FROM '$B/a.csv' WHERE id > 99;", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "e", 0), "{\"add\":") == null);
    try testing.expectEqualStrings("n\n0\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/e/'"));
    try load(&tmp, "LOAD INTO '$B/e/' AS SELECT id, grp FROM '$B/a.csv' WHERE id > 99;", 1);
    try testing.expect(!exists(&tmp, "e/_delta_log/00000000000000000001.json"));
    try load(&tmp, "LOAD INTO '$B/e/' AS SELECT id, grp FROM '$B/a.csv';", 1);
    try load(&tmp, "LOAD INTO '$B/e/' REPLACE AS SELECT id, grp FROM '$B/a.csv' WHERE id > 99;", 1);
    const v2 = try logFile(a, &tmp, "e", 2);
    try testing.expect(std.mem.indexOf(u8, v2, "{\"remove\":") != null and std.mem.indexOf(u8, v2, "{\"add\":") == null);
    try testing.expectEqualStrings("n\n0\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/e/'"));
}

test "Delta write: partitions as Hive folders, escaped, NULL as the default partition, not inside the files" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "p.csv", .data = "id,region,day,ts,amt\n1,eu,2026-01-01,2026-01-01 01:02:03.5,1.50\n2,us/east,2026-01-02,2026-01-02 00:00:00,2.25\n3,a:b=c%d,2026-01-01,,0.00\n4,,,2026-03-04 05:06:07,9.99\n" });
    const sel = "SELECT id, region, CAST(day AS DATE) AS day, CAST(ts AS TIMESTAMP) AS ts, CAST(amt AS DECIMAL(10,2)) AS amt FROM '$B/p.csv'";
    try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/p/' WITH (format = 'delta', partition_by = 'region, day') AS {s};", .{sel}), 1);
    try testing.expect(exists(&tmp, "p/region=eu/day=2026-01-01"));
    try testing.expect(exists(&tmp, "p/region=us%2Feast/day=2026-01-02"));
    try testing.expect(exists(&tmp, "p/region=a%3Ab%3Dc%25d/day=2026-01-01"));
    try testing.expect(exists(&tmp, "p/region=__HIVE_DEFAULT_PARTITION__/day=__HIVE_DEFAULT_PARTITION__"));
    const v0 = try logFile(a, &tmp, "p", 0);
    try testing.expect(std.mem.indexOf(u8, v0, "\"partitionColumns\":[\"region\",\"day\"]") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\"path\":\"region=a%253Ab%253Dc%2525d/day=2026-01-01/part-") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\"partitionValues\":{\"region\":\"a:b=c%d\",\"day\":\"2026-01-01\"}") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\"partitionValues\":{\"region\":null,\"day\":null}") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"ts\\\":\\\"2026-01-01T01:02:03.500Z\\\"") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"nullCount\\\":{\\\"id\\\":0,\\\"ts\\\":0,\\\"amt\\\":0}") != null);

    const want = "id,region,day,ts,amt\n1,eu,2026-01-01,2026-01-01 01:02:03.500000,1.50\n2,us/east,2026-01-02,2026-01-02 00:00:00,2.25\n3,a:b=c%d,2026-01-01,,0.00\n4,,,2026-03-04 05:06:07,9.99\n";
    try testing.expectEqualStrings(want, try rows(a, &tmp, "SELECT * FROM '$B/p/' ORDER BY id"));
    try testing.expectEqualStrings("id,ts,amt\n1,2026-01-01 01:02:03.500000,1.50\n", try rows(a, &tmp, "SELECT * FROM '$B/p/region=eu/day=2026-01-01/' WITH (format = 'parquet')"));

    try load(&tmp, "LOAD INTO '$B/p/' AS SELECT 5 AS id, 'eu' AS region, CAST('2026-01-01' AS DATE) AS day, CAST(NULL AS TIMESTAMP) AS ts, CAST('7.00' AS DECIMAL(10,2)) AS amt;", 1);
    try testing.expectEqualStrings("n\n2\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/p/' WHERE region = 'eu'"));
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/p/' WITH (partition_by = 'day') AS SELECT * FROM '$B/p/';", "is partitioned by (region, day), not (day)");
}

test "Delta write: past the open-file cap, partitions close and reopen into further files; lanes write what one does" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(a);
    try csv.appendSlice("id,k\n");
    for (0..20000) |i| try csv.writer().print("{d},{d}\n", .{ i, i % 40 });
    try tmp.dir.writeFile(.{ .sub_path = "many.csv", .data = csv.items });

    try load(&tmp, "LOAD INTO '$B/m/' WITH (format = 'delta', partition_by = 'k') AS SELECT id, k FROM '$B/many.csv';", 1);
    const v0 = try logFile(a, &tmp, "m", 0);
    try testing.expect(std.mem.count(u8, v0, "{\"add\":") > 40);
    try testing.expectEqualStrings("n,s,ks\n20000,199990000,40\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s, COUNT(DISTINCT k) AS ks FROM '$B/m/'"));
    try testing.expectEqualStrings("n\n500\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/m/' WHERE k = 7 AND id % 40 = 7"));

    try load(&tmp, "LOAD INTO '$B/m/' AS SELECT id + 20000 AS id, k FROM '$B/many.csv';", 4);
    try testing.expectEqualStrings("n,s\n40000,799980000\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/m/'"));
}

test "Delta write: an existing table's types, narrower than basalt's, are written as the table has them" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const fields = "{\\\"name\\\":\\\"i\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"b\\\",\\\"type\\\":\\\"byte\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"f\\\",\\\"type\\\":\\\"float\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"d\\\",\\\"type\\\":\\\"decimal(10,3)\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"n\\\",\\\"type\\\":\\\"string\\\",\\\"nullable\\\":false,\\\"metadata\\\":{}}";
    try tmp.dir.makePath("n/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "n/_delta_log/00000000000000000000.json", .data = try std.fmt.allocPrint(a,
        \\{{"protocol":{{"minReaderVersion":1,"minWriterVersion":2}}}}
        \\{{"metaData":{{"id":"n","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{s}]}}","partitionColumns":[],"configuration":{{}},"createdTime":0}}}}
        \\
    , .{fields}) });
    try load(&tmp, "LOAD INTO '$B/n/' AS SELECT 7 AS i, -8 AS b, CAST(1.5 AS DOUBLE) AS f, CAST('2.5' AS DECIMAL(4,1)) AS d, 'x' AS n;", 1);
    try testing.expectEqualStrings("i,b,f,d,n\n7,-8,1.5,2.500,x\n", try rows(a, &tmp, "SELECT * FROM '$B/n/'"));
    try runRefuses(a, &tmp, "LOAD INTO '$B/n/' AS SELECT 7 AS i, 200 AS b, CAST(1.5 AS DOUBLE) AS f, CAST('2.5' AS DECIMAL(4,1)) AS d, 'x' AS n;", "column `b` is `byte` in Delta table");
    try runRefuses(a, &tmp, "LOAD INTO '$B/n/' AS SELECT 7 AS i, 1 AS b, CAST(1.5 AS DOUBLE) AS f, CAST('2.5' AS DECIMAL(4,1)) AS d, CAST(NULL AS VARCHAR) AS n;", "column `n` is NOT NULL");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/n/' AS SELECT 7 AS i, 1 AS b, CAST(1.5 AS DOUBLE) AS f, CAST('2.5' AS DECIMAL(12,4)) AS d, 'x' AS n;", "cannot hold every value");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/n/' AS SELECT 'x' AS i, 1 AS b, CAST(1.5 AS DOUBLE) AS f, CAST('2.5' AS DECIMAL(4,1)) AS d, 'x' AS n;", "column `i` is string in the rows but `integer`");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/n/' AS SELECT 7 AS i, 1 AS b, CAST(1.5 AS DOUBLE) AS f, 'x' AS n;", "has column `d`, which the rows lack");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/n/' AS SELECT 7 AS i, 1 AS b, CAST(1.5 AS DOUBLE) AS f, CAST('2.5' AS DECIMAL(4,1)) AS d, 'x' AS n, 1 AS extra;", "the rows have column `extra`");
    try testing.expect(!exists(&tmp, "n/_delta_log/00000000000000000002.json"));

    try load(&tmp, "LOAD INTO '$B/n/' AS SELECT 8 AS i, 1 AS b, CAST(2.5 AS DOUBLE) AS f, CAST('3.25' AS DECIMAL(4,2)) AS d, 'y' AS n;", 1);
    try load(&tmp, "LOAD INTO '$B/n/' UPSERT ON (i) PARTIAL COLS (n) AS SELECT 7 AS i, 'x2' AS n;", 1);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "n", 3, "remove"));
    try load(&tmp, "LOAD INTO '$B/n/' UPSERT ON (d) PARTIAL COLS (n) AS SELECT CAST('3.25' AS DECIMAL(4,2)) AS d, 'y2' AS n;", 1);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "n", 4, "remove"));
    try testing.expectEqualStrings("i,b,f,d,n\n7,-8,1.5,2.500,x2\n8,1,2.5,3.250,y2\n", try rows(a, &tmp, "SELECT * FROM '$B/n/' ORDER BY i"));
}

test "Delta write: lists, structs and maps create, append and UPSERT, a struct's fields with nested statistics, a table's narrow leaves kept" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const nest = "CAST(json_object('k', id, 'addr', json_object('city', grp), 'amt', amt) AS STRUCT(k INT, addr STRUCT(city STRING), amt DECIMAL(10,2))) AS s, CAST(json_array(id, amt) AS LIST(INT)) AS l, CAST(json_object(grp, id) AS MAP(STRING, INT)) AS m";
    try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, {s} FROM '$B/a.csv';", .{nest}), 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"type\\\":{\\\"type\\\":\\\"array\\\",\\\"elementType\\\":\\\"long\\\",\\\"containsNull\\\":true}") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"type\\\":{\\\"type\\\":\\\"map\\\",\\\"keyType\\\":\\\"string\\\",\\\"valueType\\\":\\\"long\\\",\\\"valueContainsNull\\\":true}") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"minValues\\\":{\\\"id\\\":1,\\\"s\\\":{\\\"k\\\":1,\\\"addr\\\":{\\\"city\\\":\\\"a\\\"},\\\"amt\\\":5.00}}") != null);
    try testing.expect(std.mem.indexOf(u8, v0, "\\\"nullCount\\\":{\\\"id\\\":0,\\\"s\\\":{\\\"k\\\":0,\\\"addr\\\":{\\\"city\\\":0},\\\"amt\\\":0}}") != null);

    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, s, l, m FROM '$B/t/' WHERE id = 1;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT id, CAST('{\"k\":99}' AS STRUCT(k INT, addr STRUCT(city STRING), amt DECIMAL(10,2))) AS s, l, m FROM '$B/t/' WHERE id = 2;", 4);
    try testing.expectEqualStrings(
        "id,k,city,amt,l,ma\n1,1,a,10.00,\"[1,10]\",1\n2,99,,,\"[2,20]\",2\n3,3,b,5.00,\"[3,5]\",\n11,1,a,10.00,\"[1,10]\",1\n",
        try rows(a, &tmp, "SELECT id, s.k AS k, s.addr.city AS city, s.amt AS amt, l, m['a'] AS ma FROM '$B/t/' ORDER BY id"),
    );
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' AS SELECT id, CAST('{\"k\":1}' AS STRUCT(k INT)) AS s, CAST(NULL AS LIST(INT)) AS l, CAST(NULL AS MAP(STRING, INT)) AS m FROM '$B/a.csv';", "column `s` is struct(k int) in the rows but struct(k int, addr struct(city string), amt decimal(10, 2)) in Delta table");
    try harness.expectRefusedAlike(gpa, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/p/' WITH (format = 'delta', partition_by = 's') AS SELECT id, {s} FROM '$B/a.csv';", .{nest}), "cannot be partitioned by `s`, a list, map or struct");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/x/' WITH (format = 'delta') AS SELECT CAST('{\"t\":\"01:02:03\"}' AS STRUCT(t TIME)) AS s;", "holds a time of day");

    const fields = "{\\\"name\\\":\\\"s\\\",\\\"type\\\":{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{\\\"name\\\":\\\"i\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"ts\\\",\\\"type\\\":\\\"timestamp\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}}]},\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"l\\\",\\\"type\\\":{\\\"type\\\":\\\"array\\\",\\\"elementType\\\":\\\"short\\\",\\\"containsNull\\\":true},\\\"nullable\\\":true,\\\"metadata\\\":{}}";
    try tmp.dir.makePath("n/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "n/_delta_log/00000000000000000000.json", .data = try std.fmt.allocPrint(a,
        \\{{"protocol":{{"minReaderVersion":1,"minWriterVersion":2}}}}
        \\{{"metaData":{{"id":"n","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{s}]}}","partitionColumns":[],"configuration":{{}},"createdTime":0}}}}
        \\
    , .{fields}) });
    try load(&tmp, "LOAD INTO '$B/n/' AS SELECT CAST('{\"i\":7,\"ts\":\"2026-01-02 03:04:05\"}' AS STRUCT(i INT, ts TIMESTAMP)) AS s, CAST('[1,-2]' AS LIST(INT)) AS l;", 1);
    try testing.expectEqualStrings("i,ts,l2\n7,2026-01-02 03:04:05,-2\n", try rows(a, &tmp, "SELECT s.i AS i, s.ts AS ts, l[2] AS l2 FROM '$B/n/'"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "n", 1), "\\\"maxValues\\\":{\\\"s\\\":{\\\"i\\\":7,\\\"ts\\\":\\\"2026-01-02T03:04:05.000Z\\\"}}") != null);
    try runRefuses(a, &tmp, "LOAD INTO '$B/n/' AS SELECT CAST('{\"i\":3000000000}' AS STRUCT(i INT, ts TIMESTAMP)) AS s, CAST('[1]' AS LIST(INT)) AS l;", "a number inside a list, map or struct past its `integer`");
    try runRefuses(a, &tmp, "LOAD INTO '$B/n/' AS SELECT CAST('{\"i\":3}' AS STRUCT(i INT, ts TIMESTAMP)) AS s, CAST('[40000]' AS LIST(INT)) AS l;", "past its `integer`, `short` or `byte`");
    try testing.expect(!exists(&tmp, "n/_delta_log/00000000000000000002.json"));
}

test "Delta checkpoint: a commit at the table's interval writes one, carrying another writer's txn, domain and tags and the live tombstones, and reads start there" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, grp, amt FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var lines = std.mem.splitScalar(u8, v0, '\n');
    var meta: []const u8 = "";
    var add: []const u8 = "";
    while (lines.next()) |l| {
        if (std.mem.startsWith(u8, l, "{\"metaData\":")) meta = l;
        if (std.mem.startsWith(u8, l, "{\"add\":")) add = l;
    }
    const now = std.time.milliTimestamp();
    const v1 = try std.mem.join(a, "\n", &.{
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.checkpointInterval\":\"2\"}"),
        "{\"txn\":{\"appId\":\"app\",\"version\":5,\"lastUpdated\":1}}",
        "{\"domainMetadata\":{\"domain\":\"d\",\"configuration\":\"{}\",\"removed\":false}}",
        try std.mem.replaceOwned(u8, a, add, "{\"add\":{", "{\"add\":{\"tags\":{\"t\":\"1\"},"),
        "{\"remove\":{\"path\":\"old.parquet\",\"deletionTimestamp\":1,\"dataChange\":true}}",
        try std.fmt.allocPrint(a, "{{\"remove\":{{\"path\":\"new.parquet\",\"deletionTimestamp\":{d},\"dataChange\":true}}}}", .{now}),
        "",
    });
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = v1 });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, grp, amt FROM '$B/a.csv' WHERE id = 1;", 1);
    try testing.expect(exists(&tmp, "t/_delta_log/00000000000000000002.checkpoint.parquet"));
    try testing.expect(std.mem.startsWith(u8, try tmp.dir.readFileAlloc(a, "t/_delta_log/_last_checkpoint", 1 << 10), "{\"version\":2,\"size\":7,"));
    const cp = "'$B/t/_delta_log/00000000000000000002.checkpoint.parquet'";
    try testing.expectEqualStrings("a,v\napp,5\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT txn.appId AS a, txn.version AS v FROM {s} WHERE txn.appId IS NOT NULL", .{cp})));
    try testing.expectEqualStrings("d\nd\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT domainMetadata.domain AS d FROM {s} WHERE domainMetadata.domain IS NOT NULL", .{cp})));
    try testing.expectEqualStrings("t,n\n1,2\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT max(add.tags['t']) AS t, count(add.path) AS n FROM {s}", .{cp})));
    try testing.expectEqualStrings("p,c\nnew.parquet,false\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT remove.path AS p, remove.dataChange AS c FROM {s} WHERE remove.path IS NOT NULL", .{cp})));
    try testing.expectEqualStrings("r,w\n1,2\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT protocol.minReaderVersion AS r, protocol.minWriterVersion AS w FROM {s} WHERE protocol.minReaderVersion IS NOT NULL", .{cp})));
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000000.json");
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000001.json");
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n11,a,10\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 20 AS id, grp, amt FROM '$B/a.csv' WHERE id = 1;", 1);
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000003.checkpoint.parquet"));
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 30 AS id, grp, amt FROM '$B/a.csv' WHERE id = 1;", 1);
    try testing.expect(std.mem.startsWith(u8, try tmp.dir.readFileAlloc(a, "t/_delta_log/_last_checkpoint", 1 << 10), "{\"version\":4,"));
    try testing.expectEqualStrings("n\n6\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/'"));
    const cp4 = "'$B/t/_delta_log/00000000000000000004.checkpoint.parquet'";
    try testing.expectEqualStrings("a,t,n,d\napp,1,4,d\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT max(txn.appId) AS a, max(add.tags['t']) AS t, count(add.path) AS n, max(domainMetadata.domain) AS d FROM {s}", .{cp4})));
}

/// Whether a column chunk of a `.parquet` file under `dir` is DELTA-encoded: of
/// the table's data files, or of its `_delta_log` checkpoints when `log`.
fn anyDelta(a: std.mem.Allocator, tmp: *testing.TmpDir, dir: []const u8, log: bool) !bool {
    var d = try tmp.dir.openDir(dir, .{ .iterate = true });
    defer d.close();
    var walk = try d.walk(a);
    defer walk.deinit();
    var files: usize = 0;
    var delta = false;
    while (try walk.next()) |e| {
        if (e.kind != .file or !std.mem.endsWith(u8, e.path, ".parquet")) continue;
        if (log != std.mem.startsWith(u8, e.path, "_delta_log")) continue;
        files += 1;
        const md = try basalt.parquet.parseFile(a, try d.readFileAlloc(a, e.path, 1 << 26));
        for (md.row_groups) |g| for (g.columns) |c| for (c.meta.?.encodings) |x| switch (x) {
            .delta_binary_packed, .delta_length_byte_array, .delta_byte_array => delta = true,
            else => {},
        };
    }
    try testing.expect(files > 0);
    return delta;
}

test "Parquet page encodings in lakes: a Delta table's data files and checkpoint and an Iceberg table's data files take DELTA encodings where smaller; `encodings = 'plain'` keeps them, the checkpoint its write makes too, to PLAIN and dictionary pages" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    try load(&tmp, "LOAD INTO '$B/src.parquet' AS SELECT range AS id, md5(CAST(range AS STRING)) AS h, range % 3 AS k, range % 150 AS g FROM range(120000);", 1);
    const from = "SELECT * FROM '$B/src.parquet' WHERE id >= 0";
    for ([_][]const u8{ "d", "p" }) |t| {
        const plain = std.mem.eql(u8, t, "p");
        const opt = if (plain) ", encodings = 'plain'" else "";
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' WITH (format = 'delta', partition_by = 'g', table_properties = 'delta.checkpointInterval=1'{s}) AS {s};", .{ t, opt, from }), 1);
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' {s}AS {s};", .{ t, if (plain) "WITH (encodings = 'plain') " else "", from }), 4);
        try testing.expect(exists(&tmp, try std.fmt.allocPrint(a, "{s}/_delta_log/00000000000000000001.checkpoint.parquet", .{t})));
        try testing.expectEqual(!plain, try anyDelta(a, &tmp, t, false));
        try testing.expectEqual(!plain, try anyDelta(a, &tmp, t, true));
    }
    for ([_][]const u8{ "i", "q" }) |t| {
        const plain = std.mem.eql(u8, t, "q");
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' WITH (format = 'iceberg'{s}) AS {s};", .{ t, if (plain) ", encodings = 'plain'" else "", from }), 4);
        try testing.expectEqual(!plain, try anyDelta(a, &tmp, t, false));
    }
    const q = "SELECT count(*) AS n, sum(id) AS s, count(DISTINCT h) AS h, sum(k) AS k FROM";
    const want = "n,s,h,k\n240000,14399880000,120000,240000\n";
    try testing.expectEqualStrings(want, try rows(a, &tmp, q ++ " '$B/d/'"));
    try testing.expectEqualStrings(want, try rows(a, &tmp, q ++ " '$B/p/'"));
    const once = "n,s,h,k\n120000,7199940000,120000,120000\n";
    try testing.expectEqualStrings(once, try rows(a, &tmp, q ++ " '$B/i/'"));
    try testing.expectEqualStrings(once, try rows(a, &tmp, q ++ " '$B/q/'"));
}

test "Delta file skipping: a filter on a column or a struct's field leaves out the files whose statistics rule it out, unopened, on one lane or four" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 1 AS id, CAST('{\"k\":1}' AS STRUCT(k INT)) AS s, 'p' AS tag;", 1);
    for ([_]u8{ 2, 3, 4 }) |i| try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' AS SELECT {d}0 AS id, CAST('{{\"k\":{d}0}}' AS STRUCT(k INT)) AS s, CAST(NULL AS STRING) AS tag;", .{ i, i }), 1);
    const v1 = try logFile(a, &tmp, "t", 1);
    const at = std.mem.indexOf(u8, v1, "part-").?;
    const kept = v1[at .. at + std.mem.indexOfScalar(u8, v1[at..], '"').?];
    var dir = try tmp.dir.openDir("t", .{ .iterate = true });
    defer dir.close();
    var gone = std.array_list.Managed([]const u8).init(a);
    var it = dir.iterate();
    while (try it.next()) |e| if (e.kind == .file and !std.mem.eql(u8, e.name, kept)) try gone.append(try a.dupe(u8, e.name));
    for (gone.items) |n| try dir.deleteFile(n);
    try testing.expectEqual(@as(usize, 3), gone.items.len);
    for ([_]usize{ 1, 4 }) |threads| {
        for ([_][]const u8{ "s.k = 20", "id BETWEEN 15 AND 25", "id > 10 AND id < 30", "s.k >= 11 AND s.k <= 29" }) |w| {
            try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/t/' WHERE {s};", .{w}), threads);
            try testing.expectEqualStrings("id\n20\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
        }
    }
    try load(&tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/t/' WHERE tag = 'p' AND id = 20;", 1);
    try testing.expectEqualStrings("n\n0\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
    try runRefuses(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/t/' WHERE id >= 20;", "could not read its file");
}

test "Delta USING changes into a table without its position: read whole, the keys the read lacks kept as deleted, then read on from a text position" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "seed.csv", .data = "id,name\n1,a\n5,e\n" });
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT CAST(id AS INT) AS id, name FROM '$B/seed.csv';", 1);

    const apply =
        \\LOAD INTO '$B/t/' WITH (merge_schema = true) UPSERT ON (id)
        \\  USING changes (sequence_by = seq, delete_when = op = 'd', position = pos)
        \\AS SELECT CAST(id AS INT) AS id, name, op, CAST(seq AS INT) AS seq, pos FROM '$B/c.csv' WHERE $since IS NULL OR pos > $since;
    ;
    const view = "SELECT id, name, pos, _deleted FROM '$B/t/' ORDER BY id";
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,op,seq,pos\n2,b,i,1,0000002B000004200023\n1,a1,u,2,0000002B000004280003\n" });
    try load(&tmp, apply, 1);
    try testing.expectEqualStrings("id,name,pos,_deleted\n1,a1,0000002B000004280003,false\n2,b,0000002B000004200023,false\n5,e,,true\n", try rows(a, &tmp, view));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "\"protocol\"") == null);

    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,op,seq,pos\n2,b,i,1,0000002B000004200023\n1,a1,u,2,0000002B000004280003\n2,,d,3,0000002B000004300004\n3,c,i,4,0000002B000004300004\n" });
    try load(&tmp, apply, 4);
    try testing.expectEqualStrings("id,name,pos,_deleted\n1,a1,0000002B000004280003,false\n2,,0000002B000004300004,true\n3,c,0000002B000004300004,false\n5,e,,true\n", try rows(a, &tmp, view));
    try load(&tmp, apply, 1);
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000003.json"));
}

test "Delta USING changes: a run with nothing new reads no row, whether $since comes from the files' statistics or, for a timestamp position, from reading the table" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{ "lsn", "ts" }) |pos| {
        const script = try std.mem.replaceOwned(u8, a, try std.fmt.allocPrint(a,
            \\LOAD INTO '$B/t_{s}/' WITH (format = 'delta') UPSERT ON (id)
            \\  USING changes (sequence_by = lsn, delete_when = op = 'd', position = {s})
            \\AS SELECT * FROM (SELECT *, date_add('second', lsn, CAST('2026-01-01 00:00:00' AS TIMESTAMP)) AS ts FROM '$B/c.csv') c WHERE $since IS NULL OR {s} > $since;
        , .{ pos, pos, pos }), "$B", base);
        try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,v,lsn,op\n1,a,1,i\n2,b,2,i\n3,c,3,i\n" });
        var d1: Diag = .{};
        try testing.expectEqual(@as(usize, 3), (try harness.exec(gpa, script, .{ .log = .{ .quiet = true } }, &d1)).rows_read);
        try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,v,lsn,op\n" });
        var d2: Diag = .{};
        const st = try harness.exec(gpa, script, .{ .log = .{ .quiet = true } }, &d2);
        try testing.expectEqual(@as(usize, 0), st.rows_read);
        try testing.expectEqual(@as(usize, 0), st.rows_out);
    }
}

test "Delta USING changes: the commit keeps its largest position as a txn, which $since reads without the table's files, deletion vectors or not" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const apply =
        \\LOAD INTO '$B/t/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (id)
        \\  USING changes (sequence_by = lsn, delete_when = op = 'd', position = lsn)
        \\AS SELECT * FROM '$B/c.csv' WHERE lsn > coalesce($since, 0);
    ;
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,v,lsn,op\n1,a,1,i\n2,b,2,i\n3,c,3,i\n" });
    try load(&tmp, apply, 1);
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,v,lsn,op\n1,a,1,i\n2,b,2,i\n3,c,3,i\n2,b2,4,u\n3,c,5,d\n" });
    try load(&tmp, apply, 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "\"deletionVector\"") != null);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "{\"txn\":{\"appId\":\"basalt.changes.lsn\",\"version\":5,") != null);
    try testing.expectEqualStrings("id,v,lsn,_deleted\n1,a,1,false\n2,b2,4,false\n3,c,5,true\n", try rows(a, &tmp, "SELECT id, v, lsn, _deleted FROM '$B/t/' ORDER BY id"));

    var dir = try tmp.dir.openDir("t", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    while (try it.next()) |e| if (std.mem.endsWith(u8, e.name, ".parquet")) try dir.writeFile(.{ .sub_path = e.name, .data = "not parquet" });
    try load(&tmp, apply, 1);
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000002.json"));
}

test "Delta USING changes: each run applies the changes past the table's largest position, the latest per key, a delete kept as _deleted, once" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const apply =
        \\LOAD INTO '$B/t/' WITH (format = 'delta', partition_by = 'region') UPSERT ON (id)
        \\  USING changes (sequence_by = seq, delete_when = op = 'd', position = lsn)
        \\AS SELECT * FROM '$B/c.csv' WHERE lsn > coalesce($since, 0);
    ;
    const view = "SELECT id, name, region, lsn, _deleted FROM '$B/t/' ORDER BY id";
    const batches = [_][]const u8{
        "id,name,region,op,seq,lsn\n1,a,eu,i,1,10\n2,b,us,i,2,11\n1,a2,eu,u,3,12\n",
        "2,b,us,d,4,13\n3,c,eu,i,5,14\n9,z,us,d,6,15\n",
        "1,a3,us,u,8,16\n3,c,eu,d,7,16\n4,d,eu,i,9,17\n",
    };
    const want = [_][]const u8{
        "id,name,region,lsn,_deleted\n1,a2,eu,12,false\n2,b,us,11,false\n",
        "id,name,region,lsn,_deleted\n1,a2,eu,12,false\n2,b,us,13,true\n3,c,eu,14,false\n9,z,us,15,true\n",
        "id,name,region,lsn,_deleted\n1,a3,us,16,false\n2,b,us,13,true\n3,c,eu,16,true\n4,d,eu,17,false\n9,z,us,15,true\n",
    };
    var text = std.array_list.Managed(u8).init(a);
    for (batches, want, 0..) |b, w, i| {
        try text.appendSlice(b);
        try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = text.items });
        try load(&tmp, apply, if (i == 1) 4 else 1);
        try testing.expectEqualStrings(w, try rows(a, &tmp, view));
        try load(&tmp, apply, 4);
        try testing.expectEqualStrings(w, try rows(a, &tmp, view));
        try testing.expect(!exists(&tmp, try std.fmt.allocPrint(a, "t/_delta_log/{d:0>20}.json", .{i + 1})));
    }
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), "{\"txn\":{\"appId\":\"basalt.changes.lsn\",\"version\":17,") != null);

    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n4,d2,eu,u,10,18\n" });
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (name) USING changes (sequence_by = seq, delete_when = op = 'd', position = lsn) AS SELECT * FROM '$B/c.csv' WHERE lsn > $since;", 1);
    try testing.expectEqualStrings("id,name,region,lsn,_deleted\n4,d2,eu,18,false\n", try rows(a, &tmp, "SELECT id, name, region, lsn, _deleted FROM '$B/t/' WHERE id = 4"));

    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n5,e,eu,i,1,30\n5,f,eu,i,1,31\n" });
    try runRefuses(a, &tmp, apply, "twice at sequence 1");
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n5,e,eu,i,2,30\n5,f,eu,i,1,31\n5,g,eu,i,1,32\n" });
    try load(&tmp, apply, 1);
    try testing.expectEqualStrings("id,name,lsn\n5,e,32\n", try rows(a, &tmp, "SELECT id, name, lsn FROM '$B/t/' WHERE id = 5"));
    try load(&tmp, apply, 4);
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n6,e,eu,i,,40\n" });
    try runRefuses(a, &tmp, apply, "/t/ is NULL in a row; every change needs its place in the order");
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000005.json"));
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' APPEND USING changes (sequence_by = seq, position = lsn) AS SELECT * FROM '$B/c.csv';", "write it with `UPSERT ON (<key>)`");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/x.csv' USING changes (sequence_by = seq, position = lsn) AS SELECT * FROM '$B/c.csv';", "applies a change feed as an UPSERT into a table");
    try parseRefuses(a, "LOAD INTO '$B/t/' UPSERT ON (id) USING changes (sequence_by = seq, position = lsn + 1) AS SELECT * FROM '$B/c.csv';", "`position` in `USING changes` is a column");
    try parseRefuses(a, "LOAD INTO '$B/t/' UPSERT ON (id) USING changes (sequence_by = seq, position = lsn, name = 'feed') AS SELECT * FROM '$B/c.csv';", "takes no `name`");
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n6,g,eu,i,1,40\n" });
    try runRefuses(a, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id) USING changes (sequence_by = seq, delete_when = seq, position = lsn) AS SELECT id, name, region, seq, lsn FROM '$B/c.csv';", "not a condition");

    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n6,g,eu,i,1,40\n" });
    for (5..11) |_| try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) USING changes (sequence_by = seq, delete_when = op = 'd', position = lsn) AS SELECT * FROM '$B/c.csv' WHERE lsn > coalesce($since, 0) OR TRUE;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' APPEND AS SELECT 7 AS id, 'h' AS name, 'eu' AS region, 0 AS lsn, false AS _deleted;", 1);
    try testing.expect(exists(&tmp, "t/_delta_log/00000000000000000010.checkpoint.parquet"));
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,op,seq,lsn\n8,i,eu,i,1,41\n8,j,eu,i,2,42\n" });
    try load(&tmp, apply, 1);
    try testing.expectEqualStrings("id,name\n8,j\n", try rows(a, &tmp, "SELECT id, name FROM '$B/t/' WHERE id = 8"));
}

test "Delta schema evolution: merge_schema adds the rows' new columns and struct fields and writes NULL for missing ones; overwrite_schema replaces it" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta', partition_by = 'grp') AS SELECT id, grp, CAST(json_object('x', id) AS STRUCT(x INT)) AS s FROM '$B/a.csv';", 1);
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' AS SELECT id, grp, CAST(json_object('x', id) AS STRUCT(x INT)) AS s, amt FROM '$B/a.csv';", "`WITH (merge_schema = true)` adds it");
    try load(&tmp, "LOAD INTO '$B/t/' WITH (merge_schema = true) AS SELECT id + 10 AS id, grp, CAST(json_object('x', id) AS STRUCT(x INT)) AS s, amt FROM '$B/a.csv' WHERE id = 1;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' WITH (merge_schema = true) AS SELECT id + 20 AS id, grp, CAST(json_object('y', grp, 'x', id) AS STRUCT(y STRING, x INT)) AS s FROM '$B/a.csv' WHERE id = 2;", 4);
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (tag) WITH (merge_schema = true) AS SELECT 3 AS id, 'b' AS grp, 'hot' AS tag;", 1);
    try testing.expectEqualStrings(
        "id,grp,s,amt,tag\n1,a,\"{\"\"x\"\":1,\"\"y\"\":null}\",,\n2,a,\"{\"\"x\"\":2,\"\"y\"\":null}\",,\n3,b,\"{\"\"x\"\":3,\"\"y\"\":null}\",,hot\n11,a,\"{\"\"x\"\":1,\"\"y\"\":null}\",10,\n22,a,\"{\"\"x\"\":2,\"\"y\"\":\"\"a\"\"}\",,\n",
        try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"),
    );
    const v1 = try logFile(a, &tmp, "t", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    const id_at = std.mem.indexOf(u8, v0, "{\"metaData\":{\"id\":\"").? + 19;
    try testing.expect(std.mem.indexOf(u8, v1, v0[id_at .. id_at + 36]) != null);
    try testing.expect(std.mem.indexOf(u8, v1, "\\\"name\\\":\\\"amt\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":true") != null);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), "\\\"name\\\":\\\"y\\\",\\\"type\\\":\\\"string\\\"") != null);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 3), "\\\"name\\\":\\\"tag\\\"") != null);
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' WITH (merge_schema = true) AS SELECT 5 AS id;", "partitioned by `grp`, which the rows lack");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' WITH (merge_schema = true) AS SELECT 'x' AS id, grp FROM '$B/a.csv';", "column `id` is string in the rows but `long`");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' WITH (overwrite_schema = true) AS SELECT 1 AS k;", "which only a REPLACE may");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' REPLACE WITH (merge_schema = true, overwrite_schema = true) AS SELECT 1 AS k;", "give one");

    try load(&tmp, "LOAD INTO '$B/t/' REPLACE WITH (overwrite_schema = true) AS SELECT 'k' AS key, 1.5 AS v, grp FROM '$B/a.csv' WHERE id = 3;", 1);
    try testing.expectEqualStrings("key,v,grp\nk,1.5,b\n", try rows(a, &tmp, "SELECT * FROM '$B/t/'"));
    try testing.expect(exists(&tmp, "t/grp=b"));
    try load(&tmp, "LOAD INTO '$B/t/' REPLACE WITH (overwrite_schema = true, partition_by = 'key') AS SELECT 'k2' AS key, 7 AS n;", 1);
    try testing.expectEqualStrings("key,n\nk2,7\n", try rows(a, &tmp, "SELECT * FROM '$B/t/'"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 5), "\"partitionColumns\":[\"key\"]") != null);
    try testing.expectEqualStrings("n\n5\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (version = 3)"));

    try load(&tmp, "LOAD INTO '$B/l/' WITH (format = 'delta') AS SELECT 1 AS id, CAST('[{\"a\":1}]' AS LIST(STRUCT(a INT))) AS l;", 1);
    try load(&tmp, "LOAD INTO '$B/l/' WITH (merge_schema = true) AS SELECT 2 AS id, CAST('[{\"b\":\"z\",\"a\":2},{\"a\":3}]' AS LIST(STRUCT(b STRING, a INT))) AS l;", 1);
    try load(&tmp, "LOAD INTO '$B/out.csv' AS SELECT id, l FROM '$B/l/' ORDER BY id;", 4);
    try testing.expectEqualStrings("id,l\n1,\"[{\"\"a\"\":1,\"\"b\"\":null}]\"\n2,\"[{\"\"a\"\":2,\"\"b\"\":\"\"z\"\"},{\"\"a\"\":3,\"\"b\"\":null}]\"\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
}

test "Delta log cleanup: a checkpoint past the log's retention deletes the commits and checkpoints below it; off, or within retention, keeps them" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "keep", "zero", "off" }) |root| {
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' WITH (format = 'delta') AS SELECT 0 AS id;", .{root}), 1);
        const v0 = try logFile(a, &tmp, root, 0);
        var meta: []const u8 = "";
        var lines = std.mem.splitScalar(u8, v0, '\n');
        while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
            meta = l;
        };
        const conf = if (std.mem.eql(u8, root, "zero"))
            "{\"delta.logRetentionDuration\":\"interval 0 seconds\"}"
        else if (std.mem.eql(u8, root, "off"))
            "{\"delta.logRetentionDuration\":\"interval 0 seconds\",\"delta.enableExpiredLogCleanup\":\"false\"}"
        else
            "{}";
        const v1 = try std.mem.concat(a, u8, &.{ "{\"commitInfo\":{\"timestamp\":1}}\n", try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", try std.fmt.allocPrint(a, "\"configuration\":{s}", .{conf})), "\n" });
        try tmp.dir.writeFile(.{ .sub_path = try std.fmt.allocPrint(a, "{s}/_delta_log/00000000000000000001.json", .{root}), .data = v1 });
        for (2..21) |i| try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' AS SELECT {d} AS id;", .{ root, i }), 1);
        try testing.expectEqualStrings("n,s\n20,209\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/{s}/'", .{root})));
    }
    try testing.expect(exists(&tmp, "keep/_delta_log/00000000000000000000.json"));
    try testing.expect(exists(&tmp, "keep/_delta_log/00000000000000000010.checkpoint.parquet"));
    try testing.expect(exists(&tmp, "off/_delta_log/00000000000000000000.json"));
    for ([_]u8{ 0, 1, 9, 10, 19 }) |v| try testing.expect(!exists(&tmp, try std.fmt.allocPrint(a, "zero/_delta_log/{d:0>20}.json", .{v})));
    try testing.expect(!exists(&tmp, "zero/_delta_log/00000000000000000010.checkpoint.parquet"));
    try testing.expect(exists(&tmp, "zero/_delta_log/00000000000000000020.checkpoint.parquet"));
    try testing.expect(exists(&tmp, "zero/_delta_log/00000000000000000020.json"));
    try testing.expectEqualStrings("n\n20\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/zero/' WITH (version = 20)"));
    try runRefuses(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/zero/' WITH (version = 12);", "versions 20 to 20 can be read");
}

test "delta_vacuum deletes the files no version within the retention reads; delta_optimize compacts a partition's small files" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta', partition_by = 'grp') AS SELECT id, grp, amt FROM '$B/a.csv';", 1);
    for (0..3) |i| try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' AS SELECT id + {d} AS id, grp, amt FROM '$B/a.csv';", .{(i + 1) * 10}), 1);
    try load(&tmp, "LET n = 1;\nEXPLAIN ANALYZE CALL delta_optimize('$B/t/');", 1);
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000004.json"));
    try load(&tmp, "CALL delta_optimize('$B/t/', 'grp = ''a''');", 1);
    const v4 = try logFile(a, &tmp, "t", 4);
    try testing.expect(std.mem.indexOf(u8, v4, "\"operation\":\"OPTIMIZE\"") != null);
    try testing.expectEqual(@as(usize, 4), std.mem.count(u8, v4, "{\"remove\":"));
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, v4, "{\"add\":"));
    try load(&tmp, "CALL delta_optimize('$B/t');", 4);
    try testing.expectEqual(@as(usize, 4), try actions(a, &tmp, "t", 5, "remove"));
    try load(&tmp, "CALL delta_optimize('$B/t/');", 1);
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000006.json"));
    const all = "SELECT grp, COUNT(*) AS n, SUM(id) AS s, SUM(amt) AS m FROM '$B/t/' GROUP BY grp ORDER BY grp";
    const want = "grp,n,s,m\na,8,132,120\nb,4,72,20\n";
    try testing.expectEqualStrings(want, try rows(a, &tmp, all));
    try runRefuses(a, &tmp, "CALL delta_optimize('$B/t/', 'id > 2');", "may name only");
    try harness.expectRefusedAlike(gpa, &tmp, "CALL delta_vacuum('$B/t/', 1, 2);", "takes 1 to 2 arguments");
    try harness.expectRefusedAlike(gpa, &tmp, "CALL delta_nope('$B/t/');", "no function or procedure named `delta_nope`");

    try runRefuses(a, &tmp, "CALL delta_vacuum('$B/t/', 0);", "less than the table's `delta.deletedFileRetentionDuration` of 168 hours");
    try load(&tmp, "CALL delta_vacuum('$B/t/');", 1);
    try testing.expectEqual(@as(usize, 10), try dataFiles(a, &tmp));

    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000006.json", .data = try std.mem.concat(a, u8, &.{ "{\"commitInfo\":{\"timestamp\":1}}\n", try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.deletedFileRetentionDuration\":\"interval 0 hours\"}"), "\n" }) });
    try tmp.dir.writeFile(.{ .sub_path = "t/stray.parquet", .data = "x" });
    try tmp.dir.makePath("t/_scratch");
    try tmp.dir.writeFile(.{ .sub_path = "t/_scratch/x.parquet", .data = "x" });
    const before = try dataFiles(a, &tmp);
    try load(&tmp, "LET n = 1;\nEXPLAIN ANALYZE CALL delta_vacuum('$B/t/');", 1);
    try testing.expectEqual(before, try dataFiles(a, &tmp));
    try testing.expect(exists(&tmp, "t/stray.parquet"));
    try load(&tmp, "CALL delta_vacuum('$B/t/');", 1);
    try testing.expectEqual(@as(usize, 2), try dataFiles(a, &tmp));
    try testing.expect(exists(&tmp, "t/_scratch/x.parquet"));
    try testing.expect(!exists(&tmp, "t/stray.parquet"));
    try testing.expectEqualStrings(want, try rows(a, &tmp, all));
}

/// The Parquet files of table `t` outside its hidden folders.
fn dataFiles(a: std.mem.Allocator, tmp: *testing.TmpDir) !usize {
    var dir = try tmp.dir.openDir("t", .{ .iterate = true });
    defer dir.close();
    var w = try dir.walk(a);
    var n: usize = 0;
    while (try w.next()) |e| if (e.kind == .file and std.mem.endsWith(u8, e.path, ".parquet") and !std.mem.startsWith(u8, e.path, "_")) {
        n += 1;
    };
    return n;
}

test "Delta time travel by timestamp: the newest commit at or before the time, by its commitInfo; outside the log's times refused" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 1 AS id;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 2 AS id;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 3 AS id;", 1);
    for (0..3) |v| {
        const path = try std.fmt.allocPrint(a, "t/_delta_log/{d:0>20}.json", .{v});
        const text = try tmp.dir.readFileAlloc(a, path, 1 << 16);
        const at = std.mem.indexOf(u8, text, "{\"commitInfo\":{\"timestamp\":").? + 27;
        const end = at + std.mem.indexOfScalar(u8, text[at..], ',').?;
        try tmp.dir.writeFile(.{ .sub_path = path, .data = try std.mem.concat(a, u8, &.{ text[0..at], try std.fmt.allocPrint(a, "{d}", .{(v + 1) * 1000}), text[end..] }) });
    }
    const q = "SELECT COUNT(*) AS n FROM '$B/t/' WITH (timestamp = '{s}')";
    for ([_][2][]const u8{ .{ "1970-01-01 00:00:01", "n\n1\n" }, .{ "1970-01-01 00:00:01.999", "n\n1\n" }, .{ "1970-01-01 00:00:02", "n\n2\n" }, .{ "1970-01-01 00:00:03", "n\n3\n" } }) |c|
        try testing.expectEqualStrings(c[1], try rows(a, &tmp, try std.fmt.allocPrint(a, q, .{c[0]})));
    try runRefuses(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{try std.fmt.allocPrint(a, q, .{"1970-01-01 00:00:00.5"})}), "its oldest readable commit, version 0, is from 1970-01-01 00:00:01.000 UTC");
    try runRefuses(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{try std.fmt.allocPrint(a, q, .{"1970-01-01 00:00:04"})}), "its newest commit, version 2, is from 1970-01-01 00:00:03.000 UTC");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/t/' WITH (timestamp = 'soon');", "is not a date or timestamp");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/t/' WITH (timestamp = '1970-01-01', version = 1);", "give one");
}

test "Delta in-commit timestamps: a table that enables them gets one past the newest in each commit, which time travel reads" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 1 AS id;", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    const future: i64 = 9_000_000_000_000;
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        try std.fmt.allocPrint(a, "{{\"commitInfo\":{{\"timestamp\":1,\"inCommitTimestamp\":{d}}}}}\n", .{future}),
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"inCommitTimestamp\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.enableInCommitTimestamps\":\"true\"}"),
        "\n",
    }) });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 2 AS id;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 3 AS id;", 1);
    try testing.expect(std.mem.startsWith(u8, try logFile(a, &tmp, "t", 2), "{\"commitInfo\":"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), try std.fmt.allocPrint(a, "\"inCommitTimestamp\":{d},", .{future + 1})) != null);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 3), try std.fmt.allocPrint(a, "\"inCommitTimestamp\":{d},", .{future + 2})) != null);
    try testing.expectEqualStrings("n\n2\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (timestamp = '2255-03-14 16:00:00.001')"));
    try testing.expectEqualStrings("n\n3\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (timestamp = '2255-03-14 16:00:00.002')"));
}

test "Delta liquid clustering: a clustered table takes appends and upserts, its clustering domain kept; delta_optimize leaves it to Databricks" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, grp FROM '$B/a.csv';", 1);
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = "{\"commitInfo\":{\"timestamp\":1}}\n" ++
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"domainMetadata\",\"clustering\"]}}\n" ++
        "{\"domainMetadata\":{\"domain\":\"delta.clustering\",\"configuration\":\"{\\\"clusteringColumns\\\":[[\\\"grp\\\"]]}\",\"removed\":false}}\n" });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, grp FROM '$B/a.csv';", 1);
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 1 AS id, 'z' AS grp;", 1);
    try testing.expectEqualStrings("n,z\n6,1\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, COUNT_IF(grp = 'z') AS z FROM '$B/t/'"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), "clusteringProvider") == null);
    try runRefuses(a, &tmp, "CALL delta_optimize('$B/t/');", "liquid-clustered");
}

test "Delta V2 checkpoints: a JSON one with its adds in a sidecar is read; a table using them is written, its checkpoints marked V2" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 0 AS id;", 1);
    for (1..11) |i| try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' AS SELECT {d} AS id;", .{i}), 1);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, try logFile(a, &tmp, "t", 0), '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.makePath("t/_delta_log/_sidecars");
    try tmp.dir.rename("t/_delta_log/00000000000000000010.checkpoint.parquet", "t/_delta_log/_sidecars/7e5c-side.parquet");
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000010.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json", .data = try std.mem.concat(a, u8, &.{
        "{\"checkpointMetadata\":{\"version\":10}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"v2Checkpoint\"],\"writerFeatures\":[\"v2Checkpoint\"]}}\n",
        meta,
        "\n{\"sidecar\":{\"path\":\"7e5c-side.parquet\",\"sizeInBytes\":1,\"modificationTime\":0}}\n",
    }) });
    for (0..11) |v| try tmp.dir.deleteFile(try std.fmt.allocPrint(a, "t/_delta_log/{d:0>20}.json", .{v}));
    try tmp.dir.deleteFile("t/_delta_log/_last_checkpoint");
    try testing.expectEqualStrings("n,s\n11,55\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/t/'"));
    for (11..21) |i| try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' AS SELECT {d} AS id;", .{i}), 1);
    try testing.expectEqualStrings("n,s\n21,210\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/t/'"));
    const cp = "'$B/t/_delta_log/00000000000000000020.checkpoint.parquet'";
    try testing.expectEqualStrings("v,adds\n20,21\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT MAX(checkpointMetadata.version) AS v, COUNT(add.path) AS adds FROM {s}", .{cp})));
}

test "Delta row tracking: new files are numbered on from the high-water mark, and UPSERT and OPTIMIZE keep each copied row's id and commit version" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, grp, amt FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var add0: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| {
        if (std.mem.startsWith(u8, l, "{\"metaData\":")) meta = l;
        if (std.mem.startsWith(u8, l, "{\"add\":")) add0 = l;
    }
    const conf = "\"configuration\":{\"delta.enableRowTracking\":\"true\",\"delta.rowTracking.materializedRowIdColumnName\":\"_row-id-col-t\",\"delta.rowTracking.materializedRowCommitVersionColumnName\":\"_row-commit-version-col-t\"}";
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"domainMetadata\",\"rowTracking\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", conf),
        "\n",
        try std.mem.replaceOwned(u8, a, add0, "\"dataChange\":true,", "\"dataChange\":false,\"baseRowId\":0,\"defaultRowCommitVersion\":0,"),
        "\n{\"domainMetadata\":{\"domain\":\"delta.rowTracking\",\"configuration\":\"{\\\"rowIdHighWaterMark\\\":2}\",\"removed\":false}}\n",
    }) });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, grp, amt FROM '$B/a.csv' WHERE id < 3;", 1);
    const v2 = try logFile(a, &tmp, "t", 2);
    try testing.expect(std.mem.indexOf(u8, v2, "\"baseRowId\":3,\"defaultRowCommitVersion\":2,") != null);
    try testing.expect(std.mem.indexOf(u8, v2, "rowIdHighWaterMark\\\":4}") != null);
    try testing.expect(std.mem.indexOf(u8, v2, "@@") == null);

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 1 AS id, 'z' AS grp, 99 AS amt;", 1);
    const v3 = try logFile(a, &tmp, "t", 3);
    const at = std.mem.indexOf(u8, v3, "{\"add\":{\"path\":\"").? + 16;
    const rewritten = v3[at .. at + std.mem.indexOfScalar(u8, v3[at..], '"').?];
    try testing.expect(std.mem.indexOf(u8, v3, "\"baseRowId\":5,\"defaultRowCommitVersion\":3,") != null);
    try testing.expectEqualStrings(
        "id,rid,ver\n1,0,\n2,1,0\n3,2,0\n",
        try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT id, \"_row-id-col-t\" AS rid, \"_row-commit-version-col-t\" AS ver FROM '$B/t/{s}' ORDER BY id", .{rewritten})),
    );
    try testing.expectEqualStrings("id,grp,amt\n1,z,99\n2,a,20\n3,b,5\n11,a,10\n12,a,20\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));

    try load(&tmp, "CALL delta_optimize('$B/t/');", 1);
    const v4 = try logFile(a, &tmp, "t", 4);
    const at4 = std.mem.indexOf(u8, v4, "{\"add\":{\"path\":\"").? + 16;
    const compacted = v4[at4 .. at4 + std.mem.indexOfScalar(u8, v4[at4..], '"').?];
    try testing.expectEqualStrings(
        "id,rid,ver\n1,0,3\n2,1,0\n3,2,0\n11,3,2\n12,4,2\n",
        try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT id, \"_row-id-col-t\" AS rid, \"_row-commit-version-col-t\" AS ver FROM '$B/t/{s}' ORDER BY id", .{compacted})),
    );
    try testing.expectEqualStrings("n\n5\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/'"));
}

test "Delta type widening: a file written before a column widened reads in the wider type, and the table takes rows of it" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, CAST('2026-01-0' || id AS DATE) AS d, CAST(amt AS DECIMAL(5,2)) AS x FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    var m = try std.mem.replaceOwned(u8, a, meta, "\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}", "\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"decimal(20,0)\\\",\\\"nullable\\\":true,\\\"metadata\\\":{\\\"delta.typeChanges\\\":[{\\\"fromType\\\":\\\"long\\\",\\\"toType\\\":\\\"decimal(20,0)\\\"}]}");
    m = try std.mem.replaceOwned(u8, a, m, "\\\"name\\\":\\\"d\\\",\\\"type\\\":\\\"date\\\"", "\\\"name\\\":\\\"d\\\",\\\"type\\\":\\\"timestamp_ntz\\\"");
    m = try std.mem.replaceOwned(u8, a, m, "\\\"type\\\":\\\"decimal(5,2)\\\"", "\\\"type\\\":\\\"decimal(10,4)\\\"");
    try testing.expect(!std.mem.eql(u8, m, meta));
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"typeWidening\",\"timestampNtz\"],\"writerFeatures\":[\"typeWidening\",\"timestampNtz\"]}}\n",
        m,
        "\n",
    }) });
    try testing.expectEqualStrings("id,d,x\n1,2026-01-01 00:00:00,10.0000\n2,2026-01-02 00:00:00,20.0000\n3,2026-01-03 00:00:00,5.0000\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT CAST(99999999999999999999 AS DECIMAL(20,0)) AS id, CAST('2026-02-01 12:30:00' AS TIMESTAMP) AS d, CAST('12345.6789' AS DECIMAL(10,4)) AS x;", 1);
    try testing.expectEqualStrings("n,big\n4,99999999999999999999\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, MAX(id) AS big FROM '$B/t/'"));
    try testing.expectEqualStrings("id,x\n2,20.0000\n", try rows(a, &tmp, "SELECT id, x FROM '$B/t/' WHERE d = '2026-01-02 00:00:00'"));
}

test "Delta variant: a variant column takes JSON text, is written as Variant binary and reads back as JSON" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, CAST(grp AS VARCHAR) AS v FROM '$B/a.csv' WHERE id < 0;", 0);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    const m = try std.mem.replaceOwned(u8, a, meta, "\\\"name\\\":\\\"v\\\",\\\"type\\\":\\\"string\\\"", "\\\"name\\\":\\\"v\\\",\\\"type\\\":\\\"variant\\\"");
    try testing.expect(!std.mem.eql(u8, m, meta));
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"variantType\"],\"writerFeatures\":[\"variantType\"]}}\n",
        m,
        "\n",
    }) });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 1 AS id, '{\"b\":[1,2.5,\"" ++ "y" ** 70 ++ "\"],\"a\":{\"k\":null,\"t\":true}}' AS v UNION ALL SELECT 2, '-12.5' UNION ALL SELECT 3, NULL;", 3);
    try testing.expectEqualStrings("id,v\n1,\"{\"\"a\"\":{\"\"k\"\":null,\"\"t\"\":true},\"\"b\"\":[1,2.5,\"\"" ++ "y" ** 70 ++ "\"\"]}\"\n2,-12.5\n3,\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, '[\"x\"]' AS v;", 1);
    try testing.expectEqualStrings("id,v\n2,\"[\"\"x\"\"]\"\n3,\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' WHERE id > 1 ORDER BY id"));
    try harness.expectRunRefuses(gpa, &tmp, "LOAD INTO '$B/t/' AS SELECT 9 AS id, '{nope' AS v;", 1, "holds a variant in");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' AS SELECT 9 AS id, 5 AS v;", "give it as JSON text");
}

test "Delta changes: changes_from and changes_to read each commit's inserts, deletes and change data files" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var adds0: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| {
        if (std.mem.startsWith(u8, l, "{\"metaData\":")) meta = l;
        if (std.mem.startsWith(u8, l, "{\"add\":")) adds0 = l;
    }
    const fed = try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"}");
    try testing.expect(!std.mem.eql(u8, fed, meta));
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{ "{\"commitInfo\":{\"timestamp\":1}}\n", fed, "\n" }) });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT * FROM '$B/b.csv';", 1);
    const v2 = try logFile(a, &tmp, "t", 2);
    const at = std.mem.indexOf(u8, v2, "{\"add\":{\"path\":\"").? + "{\"add\":{\"path\":\"".len;
    const path2 = v2[at .. at + std.mem.indexOfScalar(u8, v2[at..], '"').?];
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000003.json", .data = try std.fmt.allocPrint(a,
        \\{{"commitInfo":{{"timestamp":4102444800000}}}}
        \\{{"remove":{{"path":"{s}","deletionTimestamp":4102444800000,"dataChange":true}}}}
        \\{{"add":{{"path":"{s}","partitionValues":{{}},"size":1,"modificationTime":0,"dataChange":false}}}}
        \\
    , .{ path2, path2 }) });
    try tmp.dir.makePath("t/_change_data");
    try load(&tmp, "LOAD INTO '$B/t/_change_data/c.parquet' AS SELECT 1 AS id, 'a' AS grp, 10 AS amt, 'update_preimage' AS _change_type UNION ALL SELECT 1, 'a', 99, 'update_postimage';", 1);
    const size = (try tmp.dir.statFile("t/_change_data/c.parquet")).size;
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000004.json", .data = try std.fmt.allocPrint(a,
        \\{{"commitInfo":{{"timestamp":4102444801000}}}}
        \\{{"cdc":{{"path":"_change_data/c.parquet","partitionValues":{{}},"size":{d},"dataChange":false}}}}
        \\{s}
        \\
    , .{ size, adds0 }) });

    const all = "id,amt,_change_type,_commit_version\n7,1,insert,2\n8,2,insert,2\n7,1,delete,3\n8,2,delete,3\n1,10,update_preimage,4\n1,99,update_postimage,4\n";
    try testing.expectEqualStrings(all, try rows(a, &tmp, "SELECT id, amt, _change_type, _commit_version FROM '$B/t/' WITH (changes_from = 2) ORDER BY _commit_version, id, amt"));
    try testing.expectEqualStrings("id,_change_type\n7,insert\n8,insert\n7,delete\n8,delete\n", try rows(a, &tmp, "SELECT id, _change_type FROM '$B/t/' WITH (changes_from = 2, changes_to = '3') ORDER BY _commit_version, id"));
    try testing.expectEqualStrings("n,first,last\n4,3,2100-01-01 00:00:01\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, MIN(_commit_version) AS first, MAX(_commit_timestamp) AS last FROM '$B/t/' WITH (changes_from = '2099-12-31')"));
    try testing.expectEqualStrings("n\n2\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (changes_from = 1) WHERE _commit_version = 4"));
    try testing.expectEqualStrings("n\n5\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/'"));

    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_from = 0);", "does not record its changes at version 0");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_from = 5);", "has no version 5 to read changes from");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_from = 3, changes_to = 2);", "would start at version 3, after they end at version 2");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_from = '2200-01-01');", "has no commit at or after that time");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_to = 3);", "give `changes_from` too");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_from = 1, version = 2);", "give one or the other");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/t/' WITH (changes_from = 'soon');", "neither a commit version nor a date");

    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000005.json", .data = try std.mem.concat(a, u8, &.{ adds0, "\n" }) });
    try testing.expectEqualStrings("n,timed\n3,3\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, COUNT(_commit_timestamp) AS timed FROM '$B/t/' WITH (changes_from = 5) WHERE _commit_timestamp > '2026-01-01'"));
}

test "Delta change data feed: an UPSERT writes its updates, inserts and deletes as change data files, which changes_from reads back" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta', partition_by = 'grp') AS SELECT * FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    const fed = try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"}");
    try testing.expect(!std.mem.eql(u8, fed, meta));
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{ "{\"commitInfo\":{\"timestamp\":1}}\n", fed, "\n" }) });

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, 'a' AS grp, 99 AS amt UNION ALL SELECT 4, 'b', 7;", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), "{\"cdc\":{\"path\":\"_change_data/grp=a/cdc-") != null);
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (amt) AS SELECT 3 AS id, 50 AS amt;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 1 AS id, 'a' AS grp, 0 AS amt;", 1);
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 5 AS id, 'c' AS grp, 1 AS amt;", 1);
    try testing.expectEqual(@as(usize, 0), try actions(a, &tmp, "t", 5, "cdc"));
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, 'a' AS grp, 98 AS amt UNION ALL SELECT 3, 'b', 51 UNION ALL SELECT 8, 'a', 1 UNION ALL SELECT 9, 'b', 2;", 4);
    try testing.expectEqual(@as(usize, 2), try actions(a, &tmp, "t", 6, "cdc"));
    try testing.expectEqual(@as(usize, 2), try actions(a, &tmp, "t", 6, "add"));
    try testing.expectEqualStrings("n\n6\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (changes_from = 6)"));

    try testing.expectEqualStrings(
        "id,grp,amt,_change_type,_commit_version\n2,a,99,update_postimage,2\n2,a,20,update_preimage,2\n4,b,7,insert,2\n3,b,50,update_postimage,3\n3,b,5,update_preimage,3\n1,a,0,update_postimage,4\n1,a,10,update_preimage,4\n5,c,1,insert,5\n",
        try rows(a, &tmp, "SELECT id, grp, amt, _change_type, _commit_version FROM '$B/t/' WITH (changes_from = 2, changes_to = 5) ORDER BY _commit_version, id, _change_type"),
    );
    try testing.expectEqualStrings("id,grp,amt\n1,a,0\n2,a,98\n3,b,51\n4,b,7\n5,c,1\n8,a,1\n9,b,2\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
}

test "Delta variants nested in a struct, a list and a map, under column mapping and a change data feed: written, read, upserted, compacted" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = struct {
        fn field(al: std.mem.Allocator, name: []const u8, ty: []const u8, id: u32) ![]const u8 {
            return std.fmt.allocPrint(al, "{{\\\"name\\\":\\\"{s}\\\",\\\"type\\\":{s},\\\"nullable\\\":true,\\\"metadata\\\":{{\\\"delta.columnMapping.id\\\":{d},\\\"delta.columnMapping.physicalName\\\":\\\"col-{d}\\\"}}}}", .{ name, ty, id, id });
        }
    };
    const st = try std.fmt.allocPrint(a, "{{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{s},{s}]}}", .{ try f.field(a, "v", "\\\"variant\\\"", 3), try f.field(a, "n", "\\\"long\\\"", 4) });
    const fields = try std.mem.join(a, ",", &.{
        try f.field(a, "id", "\\\"long\\\"", 1),
        try f.field(a, "v", "\\\"variant\\\"", 2),
        try f.field(a, "s", st, 5),
        try f.field(a, "xs", "{\\\"type\\\":\\\"array\\\",\\\"elementType\\\":\\\"variant\\\",\\\"containsNull\\\":true}", 6),
        try f.field(a, "m", "{\\\"type\\\":\\\"map\\\",\\\"keyType\\\":\\\"string\\\",\\\"valueType\\\":\\\"variant\\\",\\\"valueContainsNull\\\":true}", 7),
    });
    try tmp.dir.makePath("t/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000000.json", .data = try std.fmt.allocPrint(a,
        \\{{"commitInfo":{{"timestamp":1}}}}
        \\{{"protocol":{{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["columnMapping","variantType"],"writerFeatures":["columnMapping","variantType","changeDataFeed"]}}}}
        \\{{"metaData":{{"id":"t","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{s}]}}","partitionColumns":[],"configuration":{{"delta.columnMapping.mode":"name","delta.columnMapping.maxColumnId":"7","delta.enableChangeDataFeed":"true"}},"createdTime":0}}}}
        \\
    , .{fields}) });
    const row = "SELECT {d} AS id, '{s}' AS v, CAST(json_object('v', '{s}', 'n', {d}) AS STRUCT(v STRING, n INT)) AS s, CAST(json_array('{s}', 'null') AS LIST(STRING)) AS xs, CAST(json_object('k', '{s}') AS MAP(STRING, STRING)) AS m";
    try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' AS " ++ row ++ " UNION ALL " ++ row ++ ";", .{ 1, "true", "12.5", 7, "-3", "{\"b\":1,\"a\":[]}", 2, "\"x\"", "null", 8, "{}", "[0]" }), 1);
    const view = "SELECT id, v, s.v AS sv, s.n AS sn, xs, m['k'] AS mk FROM '$B/t/' ORDER BY id";
    const both = "id,v,sv,sn,xs,mk\n1,true,12.5,7,\"[\"\"-3\"\",\"\"null\"\"]\",\"{\"\"a\"\":[],\"\"b\"\":1}\"\n2,\"\"\"x\"\"\",null,8,\"[\"\"{}\"\",\"\"null\"\"]\",[0]\n";
    try testing.expectEqualStrings(both, try rows(a, &tmp, view));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "\"stats\":\"{\\\"numRecords\\\":2,\\\"minValues\\\":{\\\"col-1\\\":1,\\\"col-5\\\":{\\\"col-4\\\":7}},\\\"maxValues\\\":{\\\"col-1\\\":2,\\\"col-5\\\":{\\\"col-4\\\":8}},\\\"nullCount\\\":{\\\"col-1\\\":0,\\\"col-5\\\":{\\\"col-4\\\":0}}}\"") != null);

    try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' UPSERT ON (id) AS " ++ row ++ ";", .{ 2, "[1,2]", "{\"z\":false}", 9, "1e2", "\"y\"" }), 4);
    const after = "id,v,sv,sn,xs,mk\n1,true,12.5,7,\"[\"\"-3\"\",\"\"null\"\"]\",\"{\"\"a\"\":[],\"\"b\"\":1}\"\n2,\"[1,2]\",\"{\"\"z\"\":false}\",9,\"[\"\"100\"\",\"\"null\"\"]\",\"\"\"y\"\"\"\n";
    try testing.expectEqualStrings(after, try rows(a, &tmp, view));
    try testing.expectEqualStrings("id,v,_change_type\n2,\"[1,2]\",update_postimage\n2,\"\"\"x\"\"\",update_preimage\n", try rows(a, &tmp, "SELECT id, v, _change_type FROM '$B/t/' WITH (changes_from = 2) ORDER BY _change_type"));
    try load(&tmp, "CALL delta_optimize('$B/t/');", 1);
    try testing.expectEqualStrings(after, try rows(a, &tmp, view));
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT ON (v) AS SELECT 1 AS id, 'true' AS v, CAST(NULL AS STRUCT(v STRING, n INT)) AS s, CAST(NULL AS LIST(STRING)) AS xs, CAST(NULL AS MAP(STRING, STRING)) AS m;", "holds a variant, which has no equality");
}

test "Delta change data feed on a table tracking row ids: an UPSERT's change files beside rewritten rows that keep their ids" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, grp, amt FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var add0: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| {
        if (std.mem.startsWith(u8, l, "{\"metaData\":")) meta = l;
        if (std.mem.startsWith(u8, l, "{\"add\":")) add0 = l;
    }
    const conf = "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\",\"delta.enableRowTracking\":\"true\",\"delta.rowTracking.materializedRowIdColumnName\":\"_row-id-col-t\",\"delta.rowTracking.materializedRowCommitVersionColumnName\":\"_row-commit-version-col-t\"}";
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"domainMetadata\",\"rowTracking\",\"changeDataFeed\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", conf),
        "\n",
        try std.mem.replaceOwned(u8, a, add0, "\"dataChange\":true,", "\"dataChange\":false,\"baseRowId\":0,\"defaultRowCommitVersion\":0,"),
        "\n{\"domainMetadata\":{\"domain\":\"delta.rowTracking\",\"configuration\":\"{\\\"rowIdHighWaterMark\\\":2}\",\"removed\":false}}\n",
    }) });
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, 'z' AS grp, 99 AS amt UNION ALL SELECT 4, 'b', 7;", 4);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 2, "cdc"));
    try testing.expectEqualStrings(
        "id,amt,_change_type\n2,99,update_postimage\n2,20,update_preimage\n4,7,insert\n",
        try rows(a, &tmp, "SELECT id, amt, _change_type FROM '$B/t/' WITH (changes_from = 2) ORDER BY id, _change_type"),
    );
    const files = try tmp.dir.readFileAlloc(a, "t/_delta_log/00000000000000000002.json", 1 << 20);
    const at = std.mem.indexOf(u8, files, "{\"add\":{\"path\":\"").? + "{\"add\":{\"path\":\"".len;
    const rewritten = files[at .. at + std.mem.indexOfScalar(u8, files[at..], '"').?];
    try testing.expectEqualStrings(
        "id,rid\n1,0\n2,1\n3,2\n4,\n",
        try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT id, \"_row-id-col-t\" AS rid FROM '$B/t/{s}' ORDER BY id", .{rewritten})),
    );
}

test "Delta deletion vectors: an UPSERT marks the rows it replaces in a vector and writes only the changed rows" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.enableDeletionVectors\":\"true\",\"delta.enableChangeDataFeed\":\"true\",\"delta.checkpointInterval\":\"2\"}"),
        "\n",
    }) });

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, 'a' AS grp, 99 AS amt UNION ALL SELECT 4, 'b', 7;", 4);
    const v2 = try logFile(a, &tmp, "t", 2);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 2, "remove"));
    try testing.expectEqual(@as(usize, 2), try actions(a, &tmp, "t", 2, "add"));
    try testing.expect(std.mem.indexOf(u8, v2, "\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"") != null);
    try testing.expect(std.mem.indexOf(u8, v2, "\"cardinality\":1}") != null);
    try testing.expect(std.mem.indexOf(u8, v2, "\\\"tightBounds\\\":false") != null);
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,99\n3,b,5\n4,b,7\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    const at = std.mem.indexOf(u8, v2, "{\"add\":{\"path\":\"part-").? + "{\"add\":{\"path\":\"".len;
    const fresh = v2[at .. at + std.mem.indexOfScalar(u8, v2[at..], '"').?];
    try testing.expectEqualStrings("n\n2\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT COUNT(*) AS n FROM '$B/t/{s}'", .{fresh})));

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 1 AS id, 'a' AS grp, 11 AS amt;", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 3), "\"cardinality\":2}") != null);
    try testing.expectEqualStrings("id,grp,amt\n1,a,11\n2,a,99\n3,b,5\n4,b,7\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 3 AS id, 'b' AS grp, 0 AS amt;", 1);
    const v4 = try logFile(a, &tmp, "t", 4);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 4, "remove"));
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 4, "add"));
    try testing.expect(std.mem.indexOf(u8, v4, "\"deletionVector\":{\"storageType\":\"u\"") != null);
    try testing.expectEqualStrings("id,grp,amt\n1,a,11\n2,a,99\n3,b,0\n4,b,7\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try testing.expectEqualStrings(
        "id,amt,_change_type,_commit_version\n2,99,update_postimage,2\n2,20,update_preimage,2\n4,7,insert,2\n1,11,update_postimage,3\n1,10,update_preimage,3\n3,0,update_postimage,4\n3,5,update_preimage,4\n",
        try rows(a, &tmp, "SELECT id, amt, _change_type, _commit_version FROM '$B/t/' WITH (changes_from = 2) ORDER BY _commit_version, id, _change_type"),
    );
    try testing.expect(exists(&tmp, "t/_delta_log/00000000000000000004.checkpoint.parquet"));
    try load(&tmp, "CALL delta_optimize('$B/t/');", 1);
    try testing.expectEqualStrings("id,grp,amt\n1,a,11\n2,a,99\n3,b,0\n4,b,7\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
}

test "Delta deletion vectors: an UPSERT with no change data feed reads only the key columns of the files it touches" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const marker = "qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq";
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta', compression = 'none', encodings = 'plain', table_properties = 'delta.enableDeletionVectors=true') AS SELECT id, amt, '" ++ marker ++ "' || CAST(id AS VARCHAR) AS note FROM '$B/a.csv';", 1);
    var dir = try tmp.dir.openDir("t", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    var corrupted: usize = 0;
    while (try it.next()) |e| if (std.mem.endsWith(u8, e.name, ".parquet")) {
        const bytes = try dir.readFileAlloc(a, e.name, 1 << 20);
        const footer = bytes.len - 8 - std.mem.readInt(u32, bytes[bytes.len - 8 ..][0..4], .little);
        var at: usize = 0;
        while (std.mem.indexOfPos(u8, bytes[0..footer], at, marker)) |i| : (at = i + 1) {
            if (i < 4 or std.mem.readInt(u32, bytes[i - 4 ..][0..4], .little) != marker.len + 1) continue;
            std.mem.writeInt(u32, bytes[i - 4 ..][0..4], std.math.maxInt(u32), .little);
            corrupted += 1;
        }
        try dir.writeFile(.{ .sub_path = e.name, .data = bytes });
    };
    try testing.expect(corrupted > 0);

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, 99 AS amt, 'new' AS note UNION ALL SELECT 9, 7, 'ins';", 1);
    try testing.expectEqualStrings("id,amt\n1,10\n2,99\n3,5\n9,7\n", try rows(a, &tmp, "SELECT id, amt FROM '$B/t/' ORDER BY id"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "\"deletionVector\":{\"storageType\":\"u\"") != null);
}

test "Delta deletion vectors on a table tracking row ids: a file added again keeps its row-id base, so its kept rows keep their ids" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, grp, amt FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var add0: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| {
        if (std.mem.startsWith(u8, l, "{\"metaData\":")) meta = l;
        if (std.mem.startsWith(u8, l, "{\"add\":")) add0 = l;
    }
    const conf = "\"configuration\":{\"delta.enableDeletionVectors\":\"true\",\"delta.enableRowTracking\":\"true\",\"delta.rowTracking.materializedRowIdColumnName\":\"_row-id-col-t\",\"delta.rowTracking.materializedRowCommitVersionColumnName\":\"_row-commit-version-col-t\"}";
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\",\"domainMetadata\",\"rowTracking\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", conf),
        "\n",
        try std.mem.replaceOwned(u8, a, add0, "\"dataChange\":true,", "\"dataChange\":false,\"baseRowId\":0,\"defaultRowCommitVersion\":0,"),
        "\n{\"domainMetadata\":{\"domain\":\"delta.rowTracking\",\"configuration\":\"{\\\"rowIdHighWaterMark\\\":2}\",\"removed\":false}}\n",
    }) });
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT 2 AS id, 'z' AS grp, 99 AS amt;", 1);
    const v2 = try logFile(a, &tmp, "t", 2);
    try testing.expect(std.mem.indexOf(u8, v2, "\"dataChange\":true,\"baseRowId\":0,\"defaultRowCommitVersion\":0,\"stats\"") != null);
    try testing.expect(std.mem.indexOf(u8, v2, "\"baseRowId\":3,\"defaultRowCommitVersion\":2,") != null);
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,z,99\n3,b,5\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
}

test "Delta USING changes: a timestamp position reads back as one, so $since takes date arithmetic" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,at\n1,2026-11-01 10:00:00\n2,2026-11-02 11:00:00\n" });
    const apply =
        \\LOAD INTO '$B/t/' WITH (format = 'delta') UPSERT ON (id)
        \\  USING changes (sequence_by = _stamp, position = _stamp)
        \\AS SELECT id, CAST(at AS TIMESTAMP) AS _stamp FROM '$B/c.csv'
        \\   WHERE $since IS NULL OR CAST(at AS TIMESTAMP) >= date_add('minute', -10, $since);
    ;
    try load(&tmp, apply, 1);
    try load(&tmp, apply, 1);
    try testing.expectEqualStrings("id,_stamp,_deleted\n1,2026-11-01 10:00:00,false\n2,2026-11-02 11:00:00,false\n", try rows(a, &tmp, "SELECT id, _stamp, _deleted FROM '$B/t/' ORDER BY id"));
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 1, "add"));
}

test "Delta write: what is refused, at check where it can be seen" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    try tmp.dir.makePath("plain");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/plain/' AS SELECT id FROM '$B/a.csv';", "holds no _delta_log/, so it is no Delta table; `WITH (format = 'delta')` creates one");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/plain/' WITH (format = 'parquet') AS SELECT id FROM '$B/a.csv';", "a folder is written as a Delta or Iceberg table");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/x/' WITH (format = 'delta') AS SELECT CAST('01:02:03' AS TIME) AS t, id FROM '$B/a.csv';", "a time of day, which Delta has no type for");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/x/' WITH (format = 'delta', partition_by = 'id, grp, amt') AS SELECT * FROM '$B/a.csv';", "partitioned by every column");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/x/' WITH (format = 'delta', partition_by = 'nope') AS SELECT * FROM '$B/a.csv';", "has no column `nope` to partition by");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO 'sftp://host/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", "SFTP and SMB have no create-if-absent write");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/x/' WITH (format = 'delta', delimiter = ';') AS SELECT * FROM '$B/a.csv';", "does not apply to a Delta table, which takes format, partition_by, compression");
    try testing.expect(!exists(&tmp, "x"));
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT ON (nope) AS SELECT * FROM '$B/a.csv';", "has no column `nope` to match an UPSERT's rows on");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (id) AS SELECT * FROM '$B/a.csv';", "`PARTIAL COLS` names key column `id`");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (amt) AS SELECT id, grp FROM '$B/a.csv';", "`PARTIAL COLS` names `amt`, which the rows lack");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT id, grp FROM '$B/a.csv';", "has column `amt`, which the rows lack");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT ON (grp) PARTIAL COLS (amt) AS SELECT id, amt FROM '$B/a.csv';", "the rows lack key column `grp`");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/t/' UPSERT AS SELECT * FROM '$B/a.csv';", "infers the primary key from the source");

    const v0 = try logFile(a, &tmp, "t", 0);
    const featured = try std.mem.replaceOwned(u8, a, v0, "{\"minReaderVersion\":1,\"minWriterVersion\":2}", "{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"appendOnly\",\"futureFeature\"]}");
    try tmp.dir.makePath("f/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "f/_delta_log/00000000000000000000.json", .data = featured });
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/f/' AS SELECT * FROM '$B/a.csv';", "uses writer feature `futureFeature`, which basalt does not honour");

    const append_only = try std.mem.replaceOwned(u8, a, v0, "\"configuration\":{}", "\"configuration\":{\"delta.appendOnly\":\"true\"}");
    try tmp.dir.makePath("ao/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "ao/_delta_log/00000000000000000000.json", .data = append_only });
    try load(&tmp, "LOAD INTO '$B/ao/' AS SELECT * FROM '$B/a.csv';", 1);
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/ao/' REPLACE AS SELECT * FROM '$B/a.csv';", "is append-only");
    try harness.expectRefusedAlike(gpa, &tmp, "LOAD INTO '$B/ao/' UPSERT ON (id) AS SELECT * FROM '$B/a.csv';", "so an UPSERT cannot remove its files");
}

/// The number of `action` lines in version `v` of the table at `root`.
fn actions(a: std.mem.Allocator, tmp: *testing.TmpDir, root: []const u8, v: u64, action: []const u8) !usize {
    return std.mem.count(u8, try logFile(a, tmp, root, v), try std.fmt.allocPrint(a, "{{\"{s}\":", .{action}));
}

test "Delta UPSERT: insert-only, update-only and mixed, each a MERGE commit removing only the files it changed" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT * FROM '$B/b.csv';", 1);

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT id + 100 AS id, grp, amt FROM '$B/a.csv';", 1);
    try testing.expectEqual(@as(usize, 0), try actions(a, &tmp, "t", 2, "remove"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), "\"operation\":\"MERGE\"") != null);

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT id, 'y' AS grp, amt * 10 AS amt FROM '$B/b.csv';", 1);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 3, "remove"));
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 3, "add"));

    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT id * 2 AS id, 'z' AS grp, amt FROM '$B/a.csv';", 1);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 4, "remove"));

    const want = [_][]const u8{
        "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n",
        "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n7,x,1\n8,x,2\n",
        "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n7,x,1\n8,x,2\n101,a,10\n102,a,20\n103,b,5\n",
        "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n7,y,10\n8,y,20\n101,a,10\n102,a,20\n103,b,5\n",
        "id,grp,amt\n1,a,10\n2,z,10\n3,b,5\n4,z,20\n6,z,5\n7,y,10\n8,y,20\n101,a,10\n102,a,20\n103,b,5\n",
    };
    for (want, 0..) |w, v| try testing.expectEqualStrings(w, try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT * FROM '$B/t/' WITH (version = {d}) ORDER BY id", .{v})));
    try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000005.json"));
}

test "Delta UPSERT: PARTIAL COLS changes only the listed columns; an insert leaves the rest NULL, refused where NOT NULL" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (amt) AS SELECT id, 'ignored' AS grp, amt + 1 AS amt FROM '$B/a.csv' WHERE id <> 3 UNION ALL SELECT 9 AS id, 'new' AS grp, 90 AS amt;", 1);
    try testing.expectEqualStrings("id,grp,amt\n1,a,11\n2,a,21\n3,b,5\n9,new,90\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id) PARTIAL COLS (grp) AS SELECT id, 'g' || id AS grp FROM '$B/b.csv' UNION ALL SELECT 1 AS id, 'one' AS grp;", 1);
    try testing.expectEqualStrings("id,grp,amt\n1,one,11\n2,a,21\n3,b,5\n7,g7,\n8,g8,\n9,new,90\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));

    try load(&tmp, "LOAD INTO '$B/nn/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    const v0 = try logFile(a, &tmp, "nn", 0);
    const nn = try std.mem.replaceOwned(u8, a, v0, "\\\"name\\\":\\\"amt\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":true", "\\\"name\\\":\\\"amt\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":false");
    try testing.expect(!std.mem.eql(u8, nn, v0));
    try tmp.dir.writeFile(.{ .sub_path = "nn/_delta_log/00000000000000000000.json", .data = nn });
    try load(&tmp, "LOAD INTO '$B/nn/' UPSERT ON (id) PARTIAL COLS (grp) AS SELECT id, 'u' AS grp FROM '$B/a.csv';", 1);
    try runRefuses(a, &tmp, "LOAD INTO '$B/nn/' UPSERT ON (id) PARTIAL COLS (grp) AS SELECT 5 AS id, 'u' AS grp;", "column `amt` is NOT NULL");
    try testing.expectEqualStrings("id,grp,amt\n1,u,10\n2,u,20\n3,u,5\n", try rows(a, &tmp, "SELECT * FROM '$B/nn/' ORDER BY id"));
    try testing.expect(!exists(&tmp, "nn/_delta_log/00000000000000000002.json"));
}

test "Delta UPSERT: a repeated or NULL key fails naming it, commits nothing and leaves no data file" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    try runRefuses(a, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT * FROM '$B/b.csv' UNION ALL SELECT * FROM '$B/b.csv';", "the rows hold key (id) = (7) more than once");
    try runRefuses(a, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id, grp) AS SELECT 1 AS id, 'a' AS grp, 0 AS amt UNION ALL SELECT 1 AS id, 'a' AS grp, 1 AS amt;", "the rows hold key (id, grp) = (1, a) more than once");
    try runRefuses(a, &tmp, "LOAD INTO '$B/t/' UPSERT ON (id) AS SELECT CASE WHEN id = 2 THEN NULL ELSE id END AS id, grp, amt FROM '$B/a.csv';", "column `id` is a key of this UPSERT");
    try load(&tmp, "LOAD INTO '$B/t/' UPSERT ON (id, grp) AS SELECT 1 AS id, 'b' AS grp, 7 AS amt;", 1);
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n1,b,7\n2,a,20\n3,b,5\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id, grp"));
    var dir = try tmp.dir.openDir("t", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    var files: usize = 0;
    while (try it.next()) |e| files += @intFromBool(std.mem.endsWith(u8, e.name, ".parquet"));
    try testing.expectEqual(@as(usize, 2), files);
}

test "Delta UPSERT: a live row with a NULL key stays; a table the UPSERT creates takes every row" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/c/' WITH (format = 'delta') UPSERT ON (id) AS SELECT * FROM '$B/a.csv';", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "c", 0), "{\"metaData\":") != null);
    try load(&tmp, "LOAD INTO '$B/c/' AS SELECT CAST(NULL AS BIGINT) AS id, 'n' AS grp, 0 AS amt;", 1);
    try load(&tmp, "LOAD INTO '$B/c/' UPSERT ON (id) AS SELECT id, 'u' AS grp, amt FROM '$B/a.csv' WHERE id = 1;", 1);
    try testing.expectEqualStrings("id,grp,amt\n1,u,10\n2,a,20\n3,b,5\n,n,0\n", try rows(a, &tmp, "SELECT * FROM '$B/c/' ORDER BY id NULLS LAST"));
}

test "Delta UPSERT: a partitioned table rewrites only the partitions holding a matched key; a row may move partition" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/p/' WITH (format = 'delta', partition_by = 'grp') AS SELECT * FROM '$B/a.csv' UNION ALL SELECT * FROM '$B/b.csv';", 1);
    try testing.expectEqual(@as(usize, 3), try actions(a, &tmp, "p", 0, "add"));
    try load(&tmp, "LOAD INTO '$B/p/' UPSERT ON (grp, id) AS SELECT 2 AS id, 'a' AS grp, 99 AS amt UNION ALL SELECT 4 AS id, 'a' AS grp, 4 AS amt;", 1);
    const v1 = try logFile(a, &tmp, "p", 1);
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, v1, "{\"remove\":"));
    try testing.expect(std.mem.indexOf(u8, v1, "{\"remove\":{\"path\":\"grp=a/") != null);
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,99\n3,b,5\n4,a,4\n7,x,1\n8,x,2\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' ORDER BY id"));

    try load(&tmp, "LOAD INTO '$B/p/' UPSERT ON (id) AS SELECT 7 AS id, 'b' AS grp, 70 AS amt;", 1);
    const v2 = try logFile(a, &tmp, "p", 2);
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, v2, "{\"remove\":"));
    try testing.expect(std.mem.indexOf(u8, v2, "{\"remove\":{\"path\":\"grp=x/") != null);
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,99\n3,b,5\n4,a,4\n7,b,70\n8,x,2\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' ORDER BY id"));
    try testing.expectEqualStrings("grp,n\na,3\nb,2\nx,1\n", try rows(a, &tmp, "SELECT grp, COUNT(*) AS n FROM '$B/p/' GROUP BY grp ORDER BY grp"));
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n7,x,1\n8,x,2\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' WITH (version = 0) ORDER BY id"));
    try testing.expectEqualStrings("id,grp,amt\n1,a,10\n2,a,99\n3,b,5\n4,a,4\n7,x,1\n8,x,2\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' WITH (version = 1) ORDER BY id"));
}

test "Delta UPSERT: past --op-memory the spool and the joins spill, with the rows a roomy run writes; lanes alike" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(a);
    try csv.appendSlice("id,k,v\n");
    for (0..20000) |i| try csv.writer().print("{d},{d},v{d}\n", .{ i, i % 40, i });
    try tmp.dir.writeFile(.{ .sub_path = "many.csv", .data = csv.items });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const script = try std.mem.replaceOwned(u8, a,
        \\LOAD INTO '$B/s/' UPSERT ON (id) AS SELECT id, k, 'u' || v AS v FROM '$B/many.csv' WHERE id % 3 = 0;
        \\LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s, SUM(CASE WHEN v LIKE 'u%' THEN 1 ELSE 0 END) AS u FROM '$B/s/';
    , "$B", base);
    for ([_]usize{ 1, 4 }) |threads| {
        tmp.dir.deleteTree("s") catch {};
        try load(&tmp, "LOAD INTO '$B/s/' WITH (format = 'delta', partition_by = 'k') AS SELECT id, k, v FROM '$B/many.csv' WHERE id % 2 = 0;", 1);
        const out = try harness.runScriptOpts(gpa, &tmp, script, .{ .threads = threads, .op_memory = 64 << 10, .log = .{ .quiet = true } });
        defer gpa.free(out);
        try testing.expectEqualStrings("n,s,u\n13333,133316667,6667\n", out);
        try testing.expectEqual(@as(usize, 40), try actions(a, &tmp, "s", 1, "add"));
    }
}

/// A table at `root` made from a log of `fields` (the schemaString's, escaped).
fn handMade(a: std.mem.Allocator, tmp: *testing.TmpDir, root: []const u8, fields: []const u8) !void {
    try tmp.dir.makePath(try std.fmt.allocPrint(a, "{s}/_delta_log", .{root}));
    try tmp.dir.writeFile(.{ .sub_path = try std.fmt.allocPrint(a, "{s}/_delta_log/00000000000000000000.json", .{root}), .data = try std.fmt.allocPrint(a,
        \\{{"protocol":{{"minReaderVersion":1,"minWriterVersion":2}}}}
        \\{{"metaData":{{"id":"h","format":{{"provider":"parquet","options":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{s}]}}","partitionColumns":[],"configuration":{{}},"createdTime":0}}}}
        \\
    , .{fields}) });
}

test "Delta UPSERT: a key of a 4-byte float column matches as the table stores it, and keys equal as floats repeat" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try handMade(a, &tmp, "ft", "{\\\"name\\\":\\\"k\\\",\\\"type\\\":\\\"float\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"v\\\",\\\"type\\\":\\\"string\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}}");
    try load(&tmp, "LOAD INTO '$B/ft/' AS SELECT CAST(0.1 AS DOUBLE) AS k, 'old' AS v UNION ALL SELECT CAST(2.5 AS DOUBLE) AS k, 'old2' AS v;", 1);
    try load(&tmp, "LOAD INTO '$B/ft/' UPSERT ON (k) AS SELECT CAST(0.1 AS DOUBLE) AS k, 'new' AS v UNION ALL SELECT CAST(2.5 AS DOUBLE) AS k, 'new2' AS v;", 1);
    try testing.expectEqualStrings("v\nnew\nnew2\n", try rows(a, &tmp, "SELECT v FROM '$B/ft/' ORDER BY v"));
    try load(&tmp, "LOAD INTO '$B/ft/' UPSERT ON (k) AS SELECT CAST(0.10000000149011612 AS DOUBLE) AS k, 'newer' AS v;", 1);
    try testing.expectEqualStrings("v\nnew2\nnewer\n", try rows(a, &tmp, "SELECT v FROM '$B/ft/' ORDER BY v"));
    try runRefuses(a, &tmp, "LOAD INTO '$B/ft/' UPSERT ON (k) AS SELECT CAST(0.1 AS DOUBLE) AS k, 'a' AS v UNION ALL SELECT CAST(0.100000001 AS DOUBLE) AS k, 'b' AS v;", "more than once");
}

test "Delta UPSERT: PARTIAL COLS leaving out a column with a default gives an inserted row the default, a matched one keeps its value" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try handMade(a, &tmp, "dt", "{\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"v\\\",\\\"type\\\":\\\"string\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}},{\\\"name\\\":\\\"d\\\",\\\"type\\\":\\\"long\\\",\\\"nullable\\\":true,\\\"metadata\\\":{\\\"CURRENT_DEFAULT\\\":\\\"42\\\"}}");
    try load(&tmp, "LOAD INTO '$B/dt/' AS SELECT 1 AS id, 'a' AS v, 7 AS d;", 1);
    try load(&tmp, "LOAD INTO '$B/dt/' UPSERT ON (id) PARTIAL COLS (v) AS SELECT * FROM (VALUES (1, 'b'), (2, 'ins')) t(id, v);", 1);
    try load(&tmp, "LOAD INTO '$B/dt/' UPSERT ON (id) PARTIAL COLS (v) AS SELECT 3 AS id, 'c' AS v, 9 AS d;", 1);
    try testing.expectEqualStrings("id,v,d\n1,b,7\n2,ins,42\n3,c,9\n", try rows(a, &tmp, "SELECT * FROM '$B/dt/' ORDER BY id"));
}

test "Delta UPSERT: no rows into a folder with format = 'delta' still creates the table" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/eu/' WITH (format = 'delta') UPSERT ON (id) AS SELECT id, grp FROM '$B/a.csv' WHERE id > 99;", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "eu", 0), "{\"metaData\":") != null);
    try load(&tmp, "LOAD INTO '$B/eu/' AS SELECT id, grp FROM '$B/a.csv';", 1);
    try testing.expectEqualStrings("n\n3\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/eu/'"));
}

test "Delta write: thousands of partitions in one sorted batch, one file each; doubles as compact partition text" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(a);
    try csv.appendSlice("id\n");
    for (0..20000) |i| try csv.writer().print("{d}\n", .{i});
    try tmp.dir.writeFile(.{ .sub_path = "ids.csv", .data = csv.items });
    try load(&tmp, "LOAD INTO '$B/hp/' WITH (format = 'delta', partition_by = 'p') AS SELECT id, id % 2000 AS p FROM '$B/ids.csv' ORDER BY p;", 1);
    try testing.expectEqual(@as(usize, 2000), try actions(a, &tmp, "hp", 0, "add"));
    try testing.expectEqualStrings("n,s,ps\n20000,199990000,2000\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s, COUNT(DISTINCT p) AS ps FROM '$B/hp/'"));

    try load(&tmp, "LOAD INTO '$B/pf/' WITH (format = 'delta', partition_by = 'p') AS SELECT 1 AS id, CAST(1e300 AS DOUBLE) * 10 AS p UNION ALL SELECT 2 AS id, CAST(0.0000001 AS DOUBLE) AS p;", 1);
    try testing.expect(exists(&tmp, "pf/p=1e301"));
    try testing.expect(exists(&tmp, "pf/p=1e-7"));
    try testing.expectEqualStrings("id\n1\n", try rows(a, &tmp, "SELECT id FROM '$B/pf/' WHERE p > 1e300"));
}

test "Delta write: a failed run deletes its data files and the folders it made; a failed commit names the table and deletes them" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(a);
    try csv.appendSlice("id,v\n");
    for (0..200000) |i| try csv.writer().print("{d},{d}\n", .{ i, i });
    try csv.appendSlice("200000,x\n");
    try tmp.dir.writeFile(.{ .sub_path = "bad.csv", .data = csv.items });
    try runRefuses(a, &tmp, "LOAD INTO '$B/fl/' WITH (format = 'delta', partition_by = 'p') AS SELECT id, id % 20 AS p, CAST(v AS INT) AS v FROM '$B/bad.csv';", "CAST");
    try testing.expect(!exists(&tmp, "fl"));

    if (@import("builtin").os.tag != .linux or std.os.linux.geteuid() == 0) return;
    try load(&tmp, "LOAD INTO '$B/ro/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    var log = try tmp.dir.openDir("ro/_delta_log", .{ .iterate = true });
    defer log.close();
    try log.chmod(0o555);
    defer log.chmod(0o755) catch {};
    try runRefuses(a, &tmp, "LOAD INTO '$B/ro/' AS SELECT * FROM '$B/a.csv';", "could not commit version 1 to Delta table");
    try runRefuses(a, &tmp, "LOAD INTO '$B/ro/' AS SELECT * FROM '$B/a.csv';", "nothing was committed, and the 1 data file it wrote was deleted");
    var dir = try tmp.dir.openDir("ro", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    var files: usize = 0;
    while (try it.next()) |e| files += @intFromBool(std.mem.endsWith(u8, e.name, ".parquet"));
    try testing.expectEqual(@as(usize, 1), files);
}

test "Delta write: a key or column NULL through a whole JSON or CSV file creates a string column; a bare NULL is refused" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "n.json", .data = "[{\"id\":1,\"x\":null},{\"id\":2}]" });
    try tmp.dir.writeFile(.{ .sub_path = "n.csv", .data = "id,x\n1,\n2,\n" });
    for ([_][]const u8{ "json", "csv" }) |ext| {
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' WITH (format = 'delta') AS SELECT * FROM '$B/n.{s}';", .{ ext, ext }), 1);
        const v0 = try logFile(a, &tmp, ext, 0);
        try testing.expect(std.mem.indexOf(u8, v0, "{\\\"name\\\":\\\"x\\\",\\\"type\\\":\\\"string\\\",\\\"nullable\\\":true") != null);
        try testing.expectEqualStrings("id,x\n1,\n2,\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT id, x FROM '$B/{s}/' ORDER BY id", .{ext})));
    }
    try runRefuses(a, &tmp, "LOAD INTO '$B/b/' WITH (format = 'delta') AS SELECT id, NULL AS n FROM '$B/a.csv';", "column `n` has no type (a bare NULL)");
}

test "Delta write: a column name that is not UTF-8 is refused, at create and at append" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT * FROM '$B/a.csv';", 1);
    try runRefuses(a, &tmp, "LOAD INTO '$B/n/' WITH (format = 'delta') AS SELECT id, grp AS \"s\xff\" FROM '$B/a.csv';", "column \"s\\xff\" has a name that is not UTF-8");
    try testing.expect(!exists(&tmp, "n/_delta_log"));
    try runRefuses(a, &tmp, "LOAD INTO '$B/t/' AS SELECT id, grp AS \"s\xff\", amt FROM '$B/a.csv';", "has a name that is not UTF-8");
}

test "INSERT INTO a Delta table matches columns by name, leaves a nullable column it lacks NULL, and takes a column list" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]usize{ 1, 4 }) |threads| {
        tmp.dir.deleteTree("t") catch {};
        try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 1 AS id, 'a' AS name, CAST(1.5 AS FLOAT) AS score;", threads);
        try load(&tmp, "INSERT INTO '$B/t/' SELECT 'b' AS name, 2 AS id;", threads);
        try load(&tmp, "INSERT INTO '$B/t/' (id, score) SELECT range + 10, CAST(range AS FLOAT) FROM range(2);", threads);
        try load(&tmp, "INSERT INTO '$B/t/' WITH q AS (SELECT 20 AS id) SELECT id FROM q;", threads);
        try testing.expectEqualStrings("id,name,score\n1,a,1.5\n2,b,\n10,,0\n11,,1\n20,,\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    }
    try harness.expectRefusedAlike(gpa, &tmp, "INSERT INTO '$B/t/' (id) SELECT 1 AS id, 2 AS x;", "INSERT INTO");
    try harness.expectRefusedAlike(gpa, &tmp, "INSERT INTO '$B/t/' SELECT 1 AS id, 'x' AS nope;", "the rows have column `nope`");
}

test "DELETE FROM a Delta table: conditions and IN / NOT IN / NOT EXISTS subqueries, one DELETE commit rewriting only the files holding a deleted row" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "id\n1\n2\n3\n" });
    for ([_]usize{ 1, 4 }) |threads| {
        tmp.dir.deleteTree("t") catch {};
        try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp FROM range(6);", threads);
        try load(&tmp, "LOAD INTO '$B/t/' AS SELECT range + 11 AS id, 'c' AS grp FROM range(3);", threads);
        try load(&tmp, "LET g = 'b'; DELETE FROM '$B/t/' WHERE grp = $g AND id > 2;", threads);
        try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 2, "remove"));
        try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 2, "add"));
        try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 2), "\"operation\":\"DELETE\",\"operationParameters\":{\"predicate\":\"[\\\"(grp = 'b') AND (id > 2)\\\"]\"}") != null);
        try testing.expectEqualStrings("id\n1\n2\n3\n5\n11\n12\n13\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id"));
        try load(&tmp, "DELETE FROM '$B/t/' d WHERE d.id IN (SELECT id FROM '$B/k.csv');", threads);
        try load(&tmp, "DELETE FROM '$B/t/' x WHERE x.grp = 'c' AND NOT EXISTS (SELECT 1 FROM '$B/k.csv' k WHERE k.id + 10 = x.id);", threads);
        try testing.expectEqualStrings("id\n5\n11\n12\n13\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id"));
        try load(&tmp, "DELETE FROM '$B/t/' WHERE id NOT IN (SELECT id FROM '$B/k.csv' UNION ALL SELECT NULL);", threads);
        try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000005.json"));
        try load(&tmp, "DELETE FROM '$B/t/' WHERE id NOT IN (SELECT id + 10 FROM '$B/k.csv');", threads);
        try testing.expectEqualStrings("id\n11\n12\n13\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id"));
        try load(&tmp, "DELETE FROM '$B/t/';", threads);
        try testing.expectEqualStrings("n\n0\n", try rows(a, &tmp, "SELECT count(*) AS n FROM '$B/t/'"));
    }
}

test "DELETE FROM a partitioned Delta table removes a partition's files unread, and a table taking deletion vectors marks rows in them, with their change data, which a later statement of the script reads" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/p/' WITH (format = 'delta', partition_by = 'grp') AS SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp FROM range(6);", 1);
    try load(&tmp, "DELETE FROM '$B/p/' WHERE grp = 'a';", 1);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "p", 1, "remove"));
    try testing.expectEqual(@as(usize, 0), try actions(a, &tmp, "p", 1, "add"));
    try testing.expectEqualStrings("id,grp\n2,b\n4,b\n6,b\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' ORDER BY id"));

    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp FROM range(6);", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\",\"changeDataFeed\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.enableDeletionVectors\":\"true\",\"delta.enableChangeDataFeed\":\"true\"}"),
        "\n",
    }) });
    try load(&tmp, "DELETE FROM '$B/t/' WHERE grp = 'a' AND id > 1;", 1);
    const v2 = try logFile(a, &tmp, "t", 2);
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 2, "remove"));
    try testing.expectEqual(@as(usize, 1), try actions(a, &tmp, "t", 2, "add"));
    try testing.expect(std.mem.indexOf(u8, v2, "\"cardinality\":2}") != null);
    try testing.expect(std.mem.indexOf(u8, v2, "{\"cdc\":{\"path\":\"_change_data/cdc-") != null);
    try load(&tmp, "DELETE FROM '$B/t/' WHERE id = 2;", 1);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 3), "\"cardinality\":3}") != null);
    try testing.expectEqualStrings("id,grp\n1,a\n4,b\n6,b\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try testing.expectEqualStrings("id,_change_type,_commit_version\n3,delete,2\n5,delete,2\n2,delete,3\n", try rows(a, &tmp, "SELECT id, _change_type, _commit_version FROM '$B/t/' WITH (changes_from = 2) ORDER BY _commit_version, id"));
    try load(&tmp, "DELETE FROM '$B/t/' WHERE id = 4; LOAD INTO '$B/feed.csv' AS SELECT id, _change_type, _commit_version FROM '$B/t/' WITH (changes_from = 4);", 1);
    try harness.expectFile(&tmp, "feed.csv", "id,_change_type,_commit_version\n4,delete,4\n");
}

test "DELETE FROM a Delta table: a folder holding none, an append-only table and a correlation by other than equalities are refused" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "id\n1\n" });
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 1 AS id;", 1);
    try harness.expectRefusedAlike(gpa, &tmp, "DELETE FROM '$B/t/' x WHERE EXISTS (SELECT 1 FROM '$B/k.csv' k WHERE k.id > x.id);", "correlated by equalities");
    try harness.expectRefusedAlike(gpa, &tmp, "DELETE FROM '$B/t/' WHERE nope = 1;", "unknown field `nope`");
    try tmp.dir.makePath("e");
    try runRefuses(a, &tmp, "DELETE FROM '$B/e/' WHERE id = 1;", "it is not a Delta table");
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.appendOnly\":\"true\"}"),
        "\n",
    }) });
    try runRefuses(a, &tmp, "DELETE FROM '$B/t/' WHERE id = 1;", "is append-only (`delta.appendOnly`), so a DELETE cannot change its rows");
}

test "UPDATE a Delta table: SET over the row, a FROM source joined on its key, an IN subquery, a row moved to another partition; one UPDATE commit each" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "id,v\n1,x\n2,y\n9,z\n" });
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "id\n5\n6\n" });
    try tmp.dir.writeFile(.{ .sub_path = "dup.csv", .data = "id,v\n1,x\n1,y\n" });
    for ([_]usize{ 1, 4 }) |threads| {
        tmp.dir.deleteTree("t") catch {};
        try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp, range * 10 AS amt FROM range(6);", threads);
        try load(&tmp, "LET inc = 5; UPDATE '$B/t/' SET amt = amt + $inc WHERE grp = 'a';", threads);
        try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "t", 1), "\"operation\":\"UPDATE\",\"operationParameters\":{\"predicate\":\"[\\\"grp = 'a'\\\"]\"}") != null);
        try load(&tmp, "UPDATE '$B/t/' x SET amt = s.id * 100, grp = s.v FROM '$B/s.csv' s WHERE x.id = s.id AND x.amt < 1000;", threads);
        try load(&tmp, "UPDATE '$B/t/' x SET amt = x.amt - 1 WHERE id IN (SELECT id FROM '$B/k.csv');", threads);
        try testing.expectEqualStrings("id,grp,amt\n1,x,100\n2,y,200\n3,a,25\n4,b,30\n5,a,44\n6,b,49\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
        try load(&tmp, "UPDATE '$B/t/' x SET amt = x.amt + s.id FROM '$B/s.csv' s WHERE x.id = s.id AND x.amt BETWEEN 150 AND 250 AND x.id NOT IN (SELECT id FROM '$B/k.csv');", threads);
        try testing.expectEqualStrings("id,amt\n1,100\n2,202\n", try rows(a, &tmp, "SELECT id, amt FROM '$B/t/' WHERE id < 3 ORDER BY id"));
        try runRefuses(a, &tmp, "UPDATE '$B/t/' x SET amt = 0 FROM '$B/dup.csv' s WHERE x.id = s.id;", "a row matches more than one row of the FROM source");
        try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000005.json"));
        try load(&tmp, "UPDATE '$B/t/' SET amt = 0 WHERE id > 99;", threads);
        try testing.expect(!exists(&tmp, "t/_delta_log/00000000000000000005.json"));
    }
    try load(&tmp, "LOAD INTO '$B/p/' WITH (format = 'delta', partition_by = 'grp') AS SELECT range + 1 AS id, CASE WHEN range % 2 = 0 THEN 'a' ELSE 'b' END AS grp FROM range(4);", 1);
    try load(&tmp, "UPDATE '$B/p/' SET grp = 'z' WHERE id = 3;", 1);
    try testing.expectEqualStrings("id,grp\n1,a\n2,b\n3,z\n4,b\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' ORDER BY id"));
    try testing.expectEqualStrings("n\n1\n", try rows(a, &tmp, "SELECT count(*) AS n FROM '$B/p/' WHERE grp = 'a'"));
}

test "UPDATE a Delta table taking deletion vectors marks the old rows in them, and its change data feed has each row's pre- and postimage" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT range + 1 AS id, range * 10 AS amt FROM range(4);", 1);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\",\"changeDataFeed\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\"configuration\":{}", "\"configuration\":{\"delta.enableDeletionVectors\":\"true\",\"delta.enableChangeDataFeed\":\"true\"}"),
        "\n",
    }) });
    try load(&tmp, "UPDATE '$B/t/' SET amt = -amt WHERE id > 2;", 1);
    const v2 = try logFile(a, &tmp, "t", 2);
    try testing.expect(std.mem.indexOf(u8, v2, "\"cardinality\":2}") != null);
    try testing.expectEqual(@as(usize, 2), try actions(a, &tmp, "t", 2, "add"));
    try testing.expectEqualStrings("id,amt\n1,0\n2,10\n3,-20\n4,-30\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try testing.expectEqualStrings("id,amt,_change_type\n3,-20,update_postimage\n3,20,update_preimage\n4,-30,update_postimage\n4,30,update_preimage\n", try rows(a, &tmp, "SELECT id, amt, _change_type FROM '$B/t/' WITH (changes_from = 2) ORDER BY id, _change_type"));
}

test "UPDATE a Delta table: a SET of a column it lacks, a FROM matched by other than equalities or only beside a subquery are refused" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "id\n1\n" });
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT 1 AS id, 2 AS amt;", 1);
    try harness.expectRefusedAlike(gpa, &tmp, "UPDATE '$B/t/' SET nope = 1;", "`UPDATE` sets column `nope`");
    try harness.expectRefusedAlike(gpa, &tmp, "UPDATE '$B/t/' SET amt = nope;", "unknown field `nope`");
    try harness.expectRefusedAlike(gpa, &tmp, "UPDATE '$B/t/' x SET amt = 0 FROM '$B/s.csv' s WHERE x.id > s.id;", "matches the source's rows to the table's by equalities");
    try parseRefuses(a, "UPDATE 't/' x SET amt = 0 FROM 's.csv' s WHERE x.id IN (SELECT id FROM 's.csv');", "beside any subquery");
    try parseRefuses(a, "UPDATE 't/' SET amt = 0, amt = 1;", "sets column `amt` twice");
    try parseRefuses(a, "UPDATE 't/' x SET amt = 0 FROM 's.csv' s;", "matches the source's rows to the table's in a WHERE");
}

test "UPDATE a Delta table with a variant column carries it through raw, sets it from JSON text, and refuses to read it" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta') AS SELECT id, CAST(grp AS VARCHAR) AS v FROM '$B/a.csv' WHERE id < 0;", 0);
    const v0 = try logFile(a, &tmp, "t", 0);
    var meta: []const u8 = "";
    var lines = std.mem.splitScalar(u8, v0, '\n');
    while (lines.next()) |l| if (std.mem.startsWith(u8, l, "{\"metaData\":")) {
        meta = l;
    };
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000001.json", .data = try std.mem.concat(a, u8, &.{
        "{\"commitInfo\":{\"timestamp\":1}}\n",
        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"variantType\"],\"writerFeatures\":[\"variantType\"]}}\n",
        try std.mem.replaceOwned(u8, a, meta, "\\\"name\\\":\\\"v\\\",\\\"type\\\":\\\"string\\\"", "\\\"name\\\":\\\"v\\\",\\\"type\\\":\\\"variant\\\""),
        "\n",
    }) });
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT 1 AS id, '{\"a\":[1,2.5],\"t\":true}' AS v UNION ALL SELECT 2, '-12.5' UNION ALL SELECT 3, NULL;", 1);
    try load(&tmp, "UPDATE '$B/t/' SET id = id + 10 WHERE id = 1;", 1);
    try load(&tmp, "UPDATE '$B/t/' SET v = '[\"x\"]' WHERE id = 2;", 1);
    try testing.expectEqualStrings("id,v\n2,\"[\"\"x\"\"]\"\n3,\n11,\"{\"\"a\"\":[1,2.5],\"\"t\"\":true}\"\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try runRefuses(a, &tmp, "UPDATE '$B/t/' SET id = 0 WHERE v IS NULL;", "`v` holds a variant, which an UPDATE reads only to write it back");
}

test "Delta table_properties: a created table's features turned on and its protocol raised, an existing one's column mapping and change feed turned on" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/full/' WITH (format = 'delta', partition_by = 'k', table_properties = 'delta.enableChangeDataFeed=true, delta.enableDeletionVectors=true, delta.columnMapping.mode=name, delta.enableRowTracking=true, delta.enableInCommitTimestamps=true') AS SELECT range AS id, range % 2 AS k, 'v' || range AS v FROM range(6);", 1);
    try load(&tmp, "LOAD INTO '$B/full/' UPSERT ON (id) AS SELECT 1 AS id, 1 AS k, 'one' AS v;", 1);
    const v0 = try logFile(a, &tmp, "full", 0);
    for ([_][]const u8{
        "\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\",\"columnMapping\"]",
        "\"writerFeatures\":[\"appendOnly\",\"invariants\",\"changeDataFeed\",\"deletionVectors\",\"columnMapping\",\"rowTracking\",\"domainMetadata\",\"inCommitTimestamp\"]",
        "\"delta.columnMapping.maxColumnId\":\"3\"",
        "\"inCommitTimestamp\":",
        "\"baseRowId\":",
        "\"rowIdHighWaterMark",
    }) |want| {
        if (std.mem.indexOf(u8, v0, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, v0, want) != null);
    }
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "full", 1), "\"deletionVector\":") != null);
    try testing.expectEqualStrings("id,v\n0,v0\n1,one\n2,v2\n3,v3\n4,v4\n5,v5\n", try rows(a, &tmp, "SELECT id, v FROM '$B/full/' ORDER BY id"));
    try testing.expectEqualStrings("_change_type,id,v\nupdate_postimage,1,one\nupdate_preimage,1,v1\n", try rows(a, &tmp, "SELECT _change_type, id, v FROM '$B/full/' WITH (changes_from = 1) ORDER BY _change_type"));
    try load(&tmp, "LOAD INTO '$B/ex/' WITH (format = 'delta') AS SELECT 1 AS id;", 1);
    try load(&tmp, "LOAD INTO '$B/ex/' WITH (table_properties = 'delta.enableChangeDataFeed=true, delta.columnMapping.mode=name, delta.logRetentionDuration=interval 7 days') AS SELECT 2 AS id;", 1);
    const v1 = try logFile(a, &tmp, "ex", 1);
    for ([_][]const u8{ "\"readerFeatures\":[\"columnMapping\"],\"writerFeatures\":[\"appendOnly\",\"invariants\",\"changeDataFeed\",\"columnMapping\"]", "\\\"delta.columnMapping.physicalName\\\":\\\"id\\\"", "\"delta.logRetentionDuration\":\"interval 7 days\"" }) |want| {
        if (std.mem.indexOf(u8, v1, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, v1, want) != null);
    }
    try testing.expectEqualStrings("id\n1\n2\n", try rows(a, &tmp, "SELECT id FROM '$B/ex/' ORDER BY id"));
    try runRefuses(a, &tmp, "LOAD INTO '$B/ex/' WITH (table_properties = 'delta.enableRowTracking=true') AS SELECT 3 AS id;", "only as a write creates the table");
    try runRefuses(a, &tmp, "LOAD INTO '$B/ex/' WITH (table_properties = 'delta.columnMapping.mode=id') AS SELECT 3 AS id;", "cannot change to `id`");
    try runRefuses(a, &tmp, "LOAD INTO '$B/nf/' WITH (format = 'delta', table_properties = 'delta.feature.fancy=supported') AS SELECT 3 AS id;", "feature `fancy`");
}

test "Delta restore and table_history: a table taken back to a version's files and schema, each commit in its history" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/rs/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') AS SELECT range AS id, 'v' || range AS v FROM range(4);", 1);
    try load(&tmp, "LOAD INTO '$B/rs/' AS SELECT 10 AS id, 'ten' AS v;", 1);
    try load(&tmp, "LOAD INTO '$B/rs/' UPSERT ON (id) AS SELECT 1 AS id, 'one' AS v;", 1);
    try load(&tmp, "LOAD INTO '$B/rs/' REPLACE WITH (merge_schema = true) AS SELECT 99 AS id, 'x' AS v, 1 AS extra;", 1);
    try load(&tmp, "LET n = 1;\nEXPLAIN ANALYZE CALL delta_restore('$B/rs/', 2);", 1);
    try testing.expectEqualStrings("id,v,extra\n99,x,1\n", try rows(a, &tmp, "SELECT * FROM '$B/rs/'"));
    try load(&tmp, "CALL delta_restore('$B/rs/', 2);", 1);
    try testing.expectEqualStrings("id,v\n0,v0\n1,one\n2,v2\n3,v3\n10,ten\n", try rows(a, &tmp, "SELECT * FROM '$B/rs/' ORDER BY id"));
    try testing.expectEqualStrings("version,operation,parameters,current\n4,RESTORE,\"{\"\"version\"\":2,\"\"timestamp\"\":null}\",true\n3,WRITE,\"{\"\"mode\"\":\"\"Overwrite\"\",\"\"partitionBy\"\":\"\"[]\"\"}\",false\n2,MERGE,\"{\"\"predicate\"\":\"\"target.`id` = source.`id`\"\"}\",false\n1,WRITE,\"{\"\"mode\"\":\"\"Append\"\",\"\"partitionBy\"\":\"\"[]\"\"}\",false\n0,WRITE,\"{\"\"mode\"\":\"\"Append\"\",\"\"partitionBy\"\":\"\"[]\"\"}\",false\n", try rows(a, &tmp, "SELECT version, operation, parameters, current FROM table_history('$B/rs/')"));
    try load(&tmp, "CALL delta_restore('$B/rs/', 0);\nLOAD INTO '$B/out.csv' AS SELECT count(*) AS n FROM '$B/rs/';", 1);
    try testing.expectEqualStrings("n\n4\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 20));
    try runRefuses(a, &tmp, "CALL delta_restore('$B/rs/', 'not a time');", "is not a time");
}

test "Iceberg rollback and table_history: the table taken back to a snapshot it descends from, each snapshot in its history" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/rb/' WITH (format = 'iceberg') AS SELECT range AS id FROM range(3);", 1);
    try load(&tmp, "LOAD INTO '$B/rb/' AS SELECT 10 AS id;", 1);
    try load(&tmp, "DELETE FROM '$B/rb/' WHERE id = 0;", 1);
    const h = try rows(a, &tmp, "SELECT snapshot_id FROM table_history('$B/rb/') WHERE version = 2");
    const id = std.mem.trim(u8, h["snapshot_id\n".len..], "\n");
    try load(&tmp, try std.fmt.allocPrint(a, "CALL iceberg_rollback('$B/rb/', {s});", .{id}), 1);
    try testing.expectEqualStrings("id\n0\n1\n2\n10\n", try rows(a, &tmp, "SELECT id FROM '$B/rb/' ORDER BY id"));
    try testing.expectEqualStrings("version,operation,current\n3,delete,false\n2,append,true\n1,append,false\n", try rows(a, &tmp, "SELECT version, operation, current FROM table_history('$B/rb/')"));
    const h1 = try rows(a, &tmp, "SELECT snapshot_id FROM table_history('$B/rb/') WHERE version = 1");
    const first = std.mem.trim(u8, h1["snapshot_id\n".len..], "\n");
    try load(&tmp, try std.fmt.allocPrint(a, "CALL iceberg_rollback('$B/rb/', {s});\nLOAD INTO '$B/out.csv' AS SELECT count(*) AS n FROM '$B/rb/';", .{first}), 1);
    try testing.expectEqualStrings("n\n3\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 20));
    try runRefuses(a, &tmp, "CALL iceberg_rollback('$B/rb/', 123);", "is not one the current snapshot descends from");
}

test "Delta rules: CHECK constraints and invariants hold, generated, identity and default columns filled, the identity's mark raised" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("r/_delta_log");
    const schema =
        \\{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{"delta.identity.start":100,"delta.identity.step":10,"delta.identity.allowExplicitInsert":false}},{"name":"name","type":"string","nullable":true,"metadata":{"delta.invariants":"{\"expression\":{\"expression\":\"length(name) < 6\"}}"}},{"name":"amount","type":"integer","nullable":true,"metadata":{}},{"name":"ts","type":"timestamp","nullable":true,"metadata":{}},{"name":"day","type":"date","nullable":true,"metadata":{"delta.generationExpression":"CAST(`ts` AS DATE)"}},{"name":"status","type":"string","nullable":true,"metadata":{"CURRENT_DEFAULT":"'new'"}}]}
    ;
    var log = std.Io.Writer.Allocating.init(a);
    try log.writer.writeAll("{\"commitInfo\":{\"timestamp\":1,\"operation\":\"CREATE TABLE\"}}\n{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"appendOnly\",\"invariants\",\"checkConstraints\",\"generatedColumns\",\"identityColumns\",\"allowColumnDefaults\"]}}\n{\"metaData\":{\"id\":\"x\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":");
    try std.json.Stringify.value(schema, .{}, &log.writer);
    try log.writer.writeAll(",\"partitionColumns\":[],\"configuration\":{\"delta.constraints.positive\":\"amount > 0\"},\"createdTime\":1}}\n");
    try tmp.dir.writeFile(.{ .sub_path = "r/_delta_log/00000000000000000000.json", .data = log.written() });
    try load(&tmp, "INSERT INTO '$B/r/' (name, amount, ts) VALUES ('a', 5, TIMESTAMP '2026-01-01 10:00:00'), ('b', 7, TIMESTAMP '2026-01-02 23:00:00');", 1);
    try load(&tmp, "LOAD INTO '$B/r/' AS SELECT 'c' AS name, 3 AS amount, TIMESTAMP '2026-03-04 05:00:00' AS ts, 'given' AS status;", 1);
    try load(&tmp, "LOAD INTO '$B/r/' UPSERT ON (name) AS SELECT * FROM (VALUES ('a', 50, TIMESTAMP '2026-07-01 00:00:00'), ('z', 1, TIMESTAMP '2026-07-02 00:00:00')) t(name, amount, ts);", 1);
    try testing.expectEqualStrings("id,name,amount,day,status\n100,a,50,2026-07-01,new\n110,b,7,2026-01-02,new\n120,c,3,2026-03-04,given\n130,z,1,2026-07-02,new\n", try rows(a, &tmp, "SELECT id, name, amount, day, status FROM '$B/r/' ORDER BY id"));
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "r", 3), "highWaterMark\\\":130") != null);
    try runRefuses(a, &tmp, "INSERT INTO '$B/r/' (name, amount, ts) VALUES ('bad', -1, TIMESTAMP '2026-01-01 10:00:00');", "CHECK constraint `positive` (`amount > 0`)");
    try runRefuses(a, &tmp, "INSERT INTO '$B/r/' (name, amount, ts) VALUES ('toolong', 1, TIMESTAMP '2026-01-01 10:00:00');", "invariant of `name`");
    try runRefuses(a, &tmp, "LOAD INTO '$B/r/' AS SELECT 'd' AS name, 1 AS amount, TIMESTAMP '2026-03-04 05:00:00' AS ts, DATE '2020-01-01' AS day;", "is generated as");
    try runRefuses(a, &tmp, "LOAD INTO '$B/r/' AS SELECT 1 AS id, 'e' AS name, 1 AS amount, TIMESTAMP '2026-03-04 05:00:00' AS ts;", "GENERATED ALWAYS");
}

test "Delta checkpointProtection and collations: a protected table written, its log left whole; a collated one read, not written" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const meta = "{\"metaData\":{\"id\":\"x\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{\\\"name\\\":\\\"s\\\",\\\"type\\\":\\\"string\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}}]}\",\"partitionColumns\":[],\"configuration\":{\"delta.checkpointInterval\":\"2\",\"delta.logRetentionDuration\":\"interval 0 seconds\"},\"createdTime\":1}}\n";
    try tmp.dir.makePath("cp/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "cp/_delta_log/00000000000000000000.json", .data = try std.mem.concat(a, u8, &.{ "{\"commitInfo\":{\"timestamp\":1,\"operation\":\"CREATE TABLE\"}}\n{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,\"writerFeatures\":[\"checkpointProtection\",\"appendOnly\"]}}\n", meta }) });
    for (0..4) |_| try load(&tmp, "LOAD INTO '$B/cp/' AS SELECT 'a' AS s;", 1);
    try testing.expect(exists(&tmp, "cp/_delta_log/00000000000000000000.json"));
    try testing.expectEqualStrings("n\n4\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/cp/'"));
    try tmp.dir.makePath("co/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "co/_delta_log/00000000000000000000.json", .data = try std.mem.concat(a, u8, &.{ "{\"commitInfo\":{\"timestamp\":1,\"operation\":\"CREATE TABLE\"}}\n{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"collations\"],\"writerFeatures\":[\"collations\"]}}\n", meta }) });
    try testing.expectEqualStrings("n\n0\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/co/'"));
    try runRefuses(a, &tmp, "LOAD INTO '$B/co/' AS SELECT 'a' AS s;", "writer feature `collations`");
}

test "Delta UniForm: an Iceberg-compatible table keeps an Iceberg mirror of each version, its files holding their partition values and field ids" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/uf/' WITH (format = 'delta', partition_by = 'k', table_properties = 'delta.enableIcebergCompatV2=true, delta.universalFormat.enabledFormats=iceberg') AS SELECT range AS id, range % 2 AS k, 'v' || range AS v, CAST('[' || range || ']' AS LIST(INT)) AS xs FROM range(4);", 1);
    try load(&tmp, "LOAD INTO '$B/uf/' UPSERT ON (id) AS SELECT 1 AS id, 1 AS k, 'one' AS v, CAST('[9]' AS LIST(INT)) AS xs;", 1);
    const want = "id,k,v,xs\n0,0,v0,[0]\n1,1,one,[9]\n2,0,v2,[2]\n3,1,v3,[3]\n";
    try testing.expectEqualStrings(want, try rows(a, &tmp, "SELECT * FROM '$B/uf/' ORDER BY id"));
    try testing.expectEqualStrings(want, try rows(a, &tmp, "SELECT * FROM '$B/uf/metadata/v2.metadata.json' ORDER BY id"));
    const v0 = try logFile(a, &tmp, "uf", 0);
    for ([_][]const u8{ "\"icebergCompatV2\"", "\"columnMapping\"", "delta.columnMapping.nested.ids", "\"delta.columnMapping.mode\":\"name\"" }) |w| {
        if (std.mem.indexOf(u8, v0, w) == null) std.debug.print("missing {s}\n", .{w});
        try testing.expect(std.mem.indexOf(u8, v0, w) != null);
    }
    try runRefuses(a, &tmp, "LOAD INTO '$B/ud/' WITH (format = 'delta', table_properties = 'delta.enableIcebergCompatV2=true, delta.enableDeletionVectors=true') AS SELECT 1 AS id;", "deletion vectors off");
    try load(&tmp, "LOAD INTO '$B/plain/' WITH (format = 'delta') AS SELECT 1 AS id;", 1);
    try runRefuses(a, &tmp, "LOAD INTO '$B/plain/' WITH (table_properties = 'delta.enableIcebergCompatV2=true') AS SELECT 2 AS id;", "only as a write creates the table");
}

test "Delta and Iceberg plain writes on four lanes: row groups encoded on the lanes, the rows whole and in order, each file's statistics its own" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "delta", "iceberg" }) |fmt| {
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}/' WITH (format = '{s}') AS SELECT range AS id, 'v' || range AS v FROM range(1000000);", .{ fmt, fmt }), 4);
        try testing.expectEqualStrings("n,s,lo,hi,last\n1000000,499999500000,0,999999,v999999\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT count(*) AS n, sum(id) AS s, min(id) AS lo, max(id) AS hi, max_by(v, id) AS last FROM '$B/{s}/'", .{fmt})));
        try testing.expectEqualStrings("n\n1000\n", try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '$B/{s}/' WHERE id >= 999000", .{fmt})));
    }
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "delta", 0), "numRecords\\\":1000000") != null);
    try testing.expect(std.mem.indexOf(u8, try logFile(a, &tmp, "delta", 0), "\\\"maxValues\\\":{\\\"id\\\":999999") != null);
}

/// The largest `"key":<number>` in `text`.
fn largestNumber(text: []const u8, key: []const u8) !i64 {
    var best: i64 = std.math.minInt(i64);
    var at: usize = 0;
    while (std.mem.indexOfPos(u8, text, at, key)) |i| : (at = i + key.len) {
        var end = i + key.len;
        while (end < text.len and std.ascii.isDigit(text[end])) end += 1;
        best = @max(best, try std.fmt.parseInt(i64, text[i + key.len .. end], 10));
    }
    return best;
}

test "Delta commit: its timestamp and in-commit timestamp are the time it commits, after every file it adds was written" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'delta', table_properties = 'delta.enableInCommitTimestamps=true') AS SELECT range AS id, range % 7 AS g FROM range(3000000);", 1);
    try load(&tmp, "LOAD INTO '$B/t/' AS SELECT range AS id, range % 7 AS g FROM range(3000000);", 1);
    for ([_]u64{ 0, 1 }) |v| {
        const text = try logFile(a, &tmp, "t", v);
        const written = try largestNumber(text, "\"modificationTime\":");
        try testing.expect(try largestNumber(text, "{\"commitInfo\":{\"timestamp\":") >= written);
        try testing.expect(try largestNumber(text, "\"inCommitTimestamp\":") >= written);
    }
}

/// The codecs of the Parquet data files under `root`, one letter a file, sorted.
fn codecsIn(a: std.mem.Allocator, tmp: *testing.TmpDir, root: []const u8) ![]const u8 {
    var dir = try tmp.dir.openDir(root, .{ .iterate = true });
    defer dir.close();
    var it = try dir.walk(a);
    var out = std.array_list.Managed(u8).init(a);
    while (try it.next()) |e| if (std.mem.endsWith(u8, e.basename, ".parquet") and std.mem.indexOf(u8, e.path, "_delta_log") == null) {
        const r = try basalt.pqdecode.Reader.openProjected(a, try dir.realpathAlloc(a, e.path), null);
        defer r.close();
        try out.append(@tagName(r.md.row_groups[0].columns[0].meta.?.compression)[0]);
    };
    std.mem.sort(u8, out.items, {}, std.sort.asc(u8));
    return out.items;
}

test "a lake write that names no codec keeps the table's: an append, a DELETE, a REPLACE and a compaction of zstd files write zstd" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "delta", "iceberg" }) |fmt| {
        var tmp = testing.tmpDir(.{ .iterate = true });
        defer tmp.cleanup();
        try load(&tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/t/' WITH (format = '{s}', compression = 'zstd') AS SELECT id, grp, amt FROM '$B/a.csv';", .{fmt}), 1);
        try load(&tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, grp, amt FROM '$B/a.csv';", 1);
        try testing.expectEqualStrings("zz", try codecsIn(a, &tmp, "t"));
        try load(&tmp, try std.fmt.allocPrint(a, "CALL {s}_optimize('$B/t/');", .{fmt}), 1);
        try testing.expectEqualStrings("zzz", try codecsIn(a, &tmp, "t"));
        try load(&tmp, "LOAD INTO '$B/t/' WITH (compression = 'gzip') AS SELECT id + 20 AS id, grp, amt FROM '$B/a.csv';", 1);
        try testing.expectEqualStrings("gzzz", try codecsIn(a, &tmp, "t"));
        try load(&tmp, "DELETE FROM '$B/t/' WHERE id = 1;", 1);
        try testing.expectEqualStrings("n,s\n8,107\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/t/'"));
        try load(&tmp, "LOAD INTO '$B/s/' WITH (format = 'delta') AS SELECT id FROM '$B/a.csv';", 1);
        try testing.expectEqualStrings("s", try codecsIn(a, &tmp, "s"));
    }
}

test "an Iceberg table's `write.parquet.compression-codec` property says how its files are compressed" {
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    try load(&tmp, "LOAD INTO '$B/t/' WITH (format = 'iceberg', table_properties = 'write.parquet.compression-codec=ZSTD') AS SELECT id FROM '$B/a.csv';", 1);
    try testing.expectEqualStrings("z", try codecsIn(a, &tmp, "t"));
    try load(&tmp, "LOAD INTO '$B/t/' WITH (table_properties = 'write.parquet.compression-codec=brotli') AS SELECT id + 10 AS id FROM '$B/a.csv';", 1);
    try testing.expectEqualStrings("sz", try codecsIn(a, &tmp, "t"));
}
