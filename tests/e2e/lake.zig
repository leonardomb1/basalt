//! End-to-end reads of Delta Lake tables: data files written by basalt, a Delta log
//! written as text (a checkpoint as Parquet, flat as basalt writes it or nested as
//! delta-rs does), plus a table delta-rs wrote; each read checked by `check` and
//! `run` alike. An Iceberg folder is refused.

const std = @import("std");
const basalt = @import("basalt");
const analyze = basalt.analyze;
const parser = basalt.sql_parser;
const Diag = basalt.env.Diag;
const run = basalt.runtime.run;

const testing = std.testing;

const Ran = struct {
    err: ?anyerror = null,
    msg: []const u8 = "",
    check_msg: ?[]const u8 = null,
    out: []const u8 = "",
    summary: basalt.obs.Summary = .{ .run_id = 0 },
};

/// `script` (its `$B` the tmp dir) checked, then run on `threads` lanes; `out.csv` read back.
fn runIn(a: std.mem.Allocator, tmp: *std.testing.TmpDir, tmpl: []const u8, threads: usize) !Ran {
    const base = try tmp.dir.realpathAlloc(a, ".");
    const script = try std.mem.replaceOwned(u8, a, tmpl, "$B", base);
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, script, &pd);
    var ran = Ran{};
    var adiag = analyze.Diag{};
    if (analyze.analyze(a, prog, &adiag)) |_| {} else |_| ran.check_msg = try a.dupe(u8, adiag.msg);
    var rdiag: Diag = .{};
    tmp.dir.deleteFile("out.csv") catch {};
    _ = run(testing.allocator, prog, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &ran.summary }, &rdiag) catch |e| {
        ran.err = e;
        ran.msg = try a.dupe(u8, if (rdiag.msg.len > 0) rdiag.msg else basalt.eval.peekFailure(e) orelse @errorName(e));
        return ran;
    };
    ran.out = tmp.dir.readFileAlloc(a, "out.csv", 1 << 20) catch "";
    return ran;
}

/// The rows `query` returns, as CSV, after `check` accepted it.
fn rows(a: std.mem.Allocator, tmp: *std.testing.TmpDir, query: []const u8, threads: usize) ![]const u8 {
    const r = try runIn(a, tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{query}), threads);
    if (r.check_msg) |m| {
        std.debug.print("check refused: {s}\n", .{m});
        return error.TestUnexpectedResult;
    }
    if (r.err) |e| {
        std.debug.print("run failed: {s}\n", .{r.msg});
        return e;
    }
    return r.out;
}

/// Both `check` and `run` refuse `query`, each naming `want`; `run_only` when the
/// refusal needs the data, which `check` reads only for a local table.
fn refused(a: std.mem.Allocator, tmp: *std.testing.TmpDir, query: []const u8, want: []const u8, run_only: bool) !void {
    const r = try runIn(a, tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{query}), 1);
    if (r.err == null) {
        std.debug.print("run accepted: {s}\n", .{query});
        return error.TestUnexpectedResult;
    }
    if (std.mem.indexOf(u8, r.msg, want) == null) {
        std.debug.print("want `{s}` in run's `{s}`\n", .{ want, r.msg });
        return error.TestUnexpectedResult;
    }
    if (run_only) return;
    const m = r.check_msg orelse {
        std.debug.print("check accepted: {s}\n", .{query});
        return error.TestUnexpectedResult;
    };
    if (std.mem.indexOf(u8, m, want) == null) {
        std.debug.print("want `{s}` in check's `{s}`\n", .{ want, m });
        return error.TestUnexpectedResult;
    }
}

fn put(tmp: *std.testing.TmpDir, path: []const u8, data: []const u8) !void {
    if (std.fs.path.dirname(path)) |d| try tmp.dir.makePath(d);
    try tmp.dir.writeFile(.{ .sub_path = path, .data = data });
}

/// A Parquet data file at `path` holding `select` over the CSV `csv`.
fn dataFile(a: std.mem.Allocator, tmp: *std.testing.TmpDir, path: []const u8, csv: []const u8, select: []const u8) !void {
    if (std.fs.path.dirname(path)) |d| try tmp.dir.makePath(d);
    try tmp.dir.writeFile(.{ .sub_path = "src.csv", .data = csv });
    const r = try runIn(a, tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/{s}' AS SELECT {s} FROM '$B/src.csv';", .{ path, select }), 1);
    if (r.err) |e| {
        std.debug.print("writing {s}: {s}\n", .{ path, r.msg });
        return e;
    }
}

fn commit(a: std.mem.Allocator, tmp: *std.testing.TmpDir, root: []const u8, v: u64, lines: []const []const u8) !void {
    const path = try std.fmt.allocPrint(a, "{s}/_delta_log/{d:0>20}.json", .{ root, v });
    try put(tmp, path, try std.mem.join(a, "\n", lines));
}

/// A metaData action over `fields` (schemaString's field list, unescaped) and the
/// partition columns `parts` (a JSON array), with `config` its configuration.
fn meta(a: std.mem.Allocator, fields: []const u8, parts: []const u8, config: []const u8) ![]const u8 {
    const schema = try std.fmt.allocPrint(a, "{{\"type\":\"struct\",\"fields\":[{s}]}}", .{fields});
    const esc = try std.mem.replaceOwned(u8, a, schema, "\"", "\\\"");
    return std.fmt.allocPrint(a, "{{\"metaData\":{{\"id\":\"t\",\"format\":{{\"provider\":\"parquet\",\"options\":{{}}}},\"schemaString\":\"{s}\",\"partitionColumns\":{s},\"configuration\":{s},\"createdTime\":0}}}}", .{ esc, parts, config });
}

fn field(a: std.mem.Allocator, name: []const u8, ty: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"name\":\"{s}\",\"type\":\"{s}\",\"nullable\":true,\"metadata\":{{}}}}", .{ name, ty });
}

fn add(a: std.mem.Allocator, path: []const u8, parts: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"add\":{{\"path\":\"{s}\",\"partitionValues\":{s},\"modificationTime\":0,\"dataChange\":true}}}}", .{ path, parts });
}

fn remove(a: std.mem.Allocator, path: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"remove\":{{\"path\":\"{s}\",\"deletionTimestamp\":0,\"dataChange\":true}}}}", .{path});
}

const protocol1 = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}";
const commit_info = "{\"commitInfo\":{\"operation\":\"WRITE\",\"engineInfo\":\"basalt-test\"}}";

/// A table `t/` of two commits: three files added, then one removed and one added.
fn basicTable(a: std.mem.Allocator, tmp: *std.testing.TmpDir) !void {
    const sel = "CAST(id AS INT) AS id, name";
    try dataFile(a, tmp, "t/a.parquet", "id,name\n1,ann\n2,bob\n", sel);
    try dataFile(a, tmp, "t/b.parquet", "id,name\n3,cy\n4,dee\n", sel);
    try dataFile(a, tmp, "t/c.parquet", "id,name\n5,eve\n", sel);
    const fields = try std.mem.join(a, ",", &.{ try field(a, "id", "long"), try field(a, "name", "string") });
    try commit(a, tmp, "t", 0, &.{ commit_info, protocol1, try meta(a, fields, "[]", "{}"), try add(a, "a.parquet", "{}"), try add(a, "b.parquet", "{}") });
    try commit(a, tmp, "t", 1, &.{ commit_info, try remove(a, "a.parquet"), try add(a, "c.parquet", "{}"), "{\"txn\":{\"appId\":\"x\",\"version\":1}}", "{\"someFutureAction\":{\"k\":1}}" });
}

test "a Delta folder reads its live files: the removed file's rows are gone, format = 'parquet' still reads them all" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);

    try testing.expectEqualStrings("id,name\n3,cy\n4,dee\n5,eve\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id", 1));
    try testing.expectEqualStrings("id,name\n3,cy\n4,dee\n5,eve\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' WITH (format = 'delta') ORDER BY id", 1));
    try testing.expectEqualStrings("n\n5\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (format = 'parquet')", 1));
    try testing.expectEqualStrings("id,name\n1,ann\n2,bob\n3,cy\n4,dee\n", try rows(a, &tmp, "SELECT * FROM '$B/t/' WITH (version = 0) ORDER BY id", 1));
    try testing.expectEqualStrings("n\n3\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/'", 1));
    try testing.expectEqualStrings("name\ndee\n", try rows(a, &tmp, "SELECT name FROM '$B/t/' WHERE id = 4", 1));
}

test "a Delta table's lanes return what one lane does, and lanes run" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);
    for ([_][]const u8{
        "SELECT name, SUM(id) AS s FROM '$B/t/' GROUP BY name ORDER BY name",
        "SELECT id, name FROM '$B/t/' WHERE id > 3",
        "SELECT DISTINCT name FROM '$B/t/' WITH (format = 'delta', version = 1) ORDER BY name",
        "WITH old AS (SELECT * FROM '$B/t/' WITH (version = 0)) SELECT name, COUNT(*) AS c FROM old GROUP BY name ORDER BY name",
        "WITH raw AS (SELECT * FROM '$B/t/' WITH (format = 'parquet')) SELECT name, COUNT(*) AS c FROM raw GROUP BY name ORDER BY name",
    }, [_]usize{ 3, 2, 3, 4, 5 }) |q, n| {
        const one = try rows(a, &tmp, q, 1);
        const r = try runIn(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{q}), 4);
        try testing.expect(r.err == null);
        try testing.expectEqualStrings(one, r.out);
        try testing.expectEqual(n + 1, std.mem.count(u8, one, "\n"));
        try testing.expect(r.summary.threads > 1);
    }
}

test "Delta partitions: constants from the log, NULL partitions, a log value over the file's, added columns null in old files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try dataFile(a, &tmp, "p/day=2026-01-01/n=1/a.parquet", "id,amt\n1,1.50\n2,2.25\n", "CAST(id AS INT) AS id, CAST(amt AS DECIMAL(9,2)) AS amt");
    try dataFile(a, &tmp, "p/day=2026-01-02/n=__HIVE_DEFAULT_PARTITION__/b.parquet", "id,amt,day\n3,3.00,1999-09-09\n", "CAST(id AS INT) AS id, CAST(amt AS DECIMAL(10,2)) AS amt, CAST(day AS DATE) AS day");
    try dataFile(a, &tmp, "p/day=2026-01-03/n=7/c.parquet", "id,amt,extra\n4,4.75,new\n", "CAST(id AS INT) AS id, CAST(amt AS DECIMAL(10,2)) AS amt, extra");
    const f4 = try std.mem.join(a, ",", &.{ try field(a, "id", "long"), try field(a, "amt", "decimal(10,2)"), try field(a, "day", "date"), try field(a, "n", "integer") });
    const f5 = try std.mem.join(a, ",", &.{ f4, try field(a, "extra", "string") });
    try commit(a, &tmp, "p", 0, &.{
        protocol1,
        try meta(a, f4, "[\"day\",\"n\"]", "{}"),
        try add(a, "day=2026-01-01/n=1/a.parquet", "{\"day\":\"2026-01-01\",\"n\":\"1\"}"),
        try add(a, "day=2026-01-02/n=__HIVE_DEFAULT_PARTITION__/b.parquet", "{\"day\":\"2026-01-02\",\"n\":null}"),
    });
    try commit(a, &tmp, "p", 1, &.{
        try meta(a, f5, "[\"day\",\"n\"]", "{\"delta.columnMapping.mode\":\"none\"}"),
        try add(a, "day=2026-01-03/n=7/c.parquet", "{\"day\":\"2026-01-03\",\"n\":\"\"}"),
    });

    try testing.expectEqualStrings(
        \\id,amt,day,n,extra
        \\1,1.50,2026-01-01,1,
        \\2,2.25,2026-01-01,1,
        \\3,3.00,2026-01-02,,
        \\4,4.75,2026-01-03,,new
        \\
    , try rows(a, &tmp, "SELECT * FROM '$B/p/' ORDER BY id", 1));
    try testing.expectEqualStrings("day,c\n2026-01-01,2\n2026-01-02,1\n2026-01-03,1\n", try rows(a, &tmp, "SELECT day, COUNT(*) AS c FROM '$B/p/' GROUP BY day ORDER BY day", 1));
    try testing.expectEqualStrings("n\n4\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/p/'", 1));

    const pruned = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/p/' WHERE n = 1 ORDER BY id;", 1);
    try testing.expect(pruned.err == null);
    try testing.expectEqualStrings("id\n1\n2\n", pruned.out);
    try testing.expectEqual(@as(u64, 1), pruned.summary.pushdown.row_groups);

    try testing.expectEqualStrings("id,amt,day,n\n1,1.50,2026-01-01,1\n2,2.25,2026-01-01,1\n3,3.00,2026-01-02,\n", try rows(a, &tmp, "SELECT * FROM '$B/p/' WITH (version = 0) ORDER BY id", 1));
}

test "a Delta table with every file removed reads no rows, typed by its schema" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);
    try commit(a, &tmp, "t", 2, &.{ try remove(a, "b.parquet"), try remove(a, "c.parquet") });
    try testing.expectEqualStrings("n\n0\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/'", 1));
    try testing.expectEqualStrings("id,name\n", try rows(a, &tmp, "SELECT id, name FROM '$B/t/' WHERE id > 0", 4));
}

/// A checkpoint as Delta writers lay one out: each action a struct column of its
/// fields, maps and lists nested, written by basalt's nested Parquet writer.
fn nestedCheckpoint(a: std.mem.Allocator, tmp: *std.testing.TmpDir, path: []const u8, actions: []const []const u8) !void {
    const head = "{\"add\":null,\"metaData\":null,\"protocol\":null,\"checkpointMetadata\":null}";
    try put(tmp, "cp.ndjson", try std.mem.join(a, "\n", try std.mem.concat(a, []const u8, &.{ &.{head}, actions })));
    const r = try runIn(a, tmp, try std.fmt.allocPrint(a,
        \\LOAD INTO '$B/{s}' AS SELECT CAST(add AS STRUCT(path STRING, partitionValues MAP(STRING, STRING))) AS add,
        \\  CAST(metaData AS STRUCT(schemaString STRING, partitionColumns LIST(STRING))) AS "metaData",
        \\  CAST(protocol AS STRUCT(minReaderVersion INT, readerFeatures LIST(STRING))) AS protocol,
        \\  CAST(checkpointMetadata AS STRUCT(version INT)) AS "checkpointMetadata"
        \\FROM '$B/cp.ndjson' WITH (format = 'ndjson');
    , .{path}), 1);
    if (r.err) |e| {
        std.debug.print("writing {s}: {s}\n", .{ path, r.msg });
        return e;
    }
}

test "Delta checkpoints: single and multi-part, commits after them replayed, an incomplete one passed over" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);
    try dataFile(a, &tmp, "t/d.parquet", "id,name\n6,fay\n", "CAST(id AS INT) AS id, name");
    const fields = try std.mem.join(a, ",", &.{ try field(a, "id", "long"), try field(a, "name", "string") });
    const m = try meta(a, fields, "[]", "{}");
    try nestedCheckpoint(a, &tmp, "t/_delta_log/00000000000000000001.checkpoint.parquet", &.{ protocol1, m, try add(a, "b.parquet", "{}"), try add(a, "c.parquet", "{}") });
    try commit(a, &tmp, "t", 2, &.{try add(a, "d.parquet", "{}")});
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000000.json");
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000001.json");
    try testing.expectEqualStrings("id\n3\n4\n5\n6\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id", 1));
    try testing.expectEqualStrings("id\n3\n4\n5\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' WITH (version = 1) ORDER BY id", 1));
    try refused(a, &tmp, "SELECT id FROM '$B/t/' WITH (version = 0)", "has no version 0 (versions 1 to 2 can be read)", false);

    try nestedCheckpoint(a, &tmp, "t/_delta_log/00000000000000000002.checkpoint.0000000001.0000000002.parquet", &.{ protocol1, m, try add(a, "c.parquet", "{}") });
    try nestedCheckpoint(a, &tmp, "t/_delta_log/00000000000000000002.checkpoint.0000000002.0000000002.parquet", &.{try add(a, "d.parquet", "{}")});
    try commit(a, &tmp, "t", 3, &.{try remove(a, "d.parquet")});
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000002.json");
    try testing.expectEqualStrings("id\n5\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id", 1));
    try testing.expectEqualStrings("id\n5\n6\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' WITH (version = 2) ORDER BY id", 1));

    try tmp.dir.deleteFile("t/_delta_log/00000000000000000002.checkpoint.0000000002.0000000002.parquet");
    try refused(a, &tmp, "SELECT id FROM '$B/t/'", "checkpoint 2 lists 2 parts but only 1 are in _delta_log/", false);
}

test "a checkpoint written by delta-rs: nested add, map partition values, a NULL partition, its tombstone skipped" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const sel = "CAST(id AS INT) AS id, CAST(amt AS DECIMAL(10,2)) AS amt";
    try dataFile(a, &tmp, "r/region=eu/day=2026-01-01/part-00000-fecb9d60-ca52-4091-aa6d-9c8772e5448c-c000.snappy.parquet", "id,amt\n1,1.50\n", sel);
    try dataFile(a, &tmp, "r/region=us/day=2026-01-01/part-00000-3cbbebc7-ecd9-44cb-8dd4-2341016c494b-c000.snappy.parquet", "id,amt\n2,2.00\n", sel);
    try dataFile(a, &tmp, "r/region=__HIVE_DEFAULT_PARTITION__/day=2026-01-02/part-00000-aecb4f61-0c41-48fa-bc08-3f5a595b12f0-c000.snappy.parquet", "id,amt\n3,3.25\n", sel);
    try dataFile(a, &tmp, "r/region=us/day=2026-01-05/new.parquet", "id,amt\n9,9.99\n", sel);
    try put(&tmp, "r/_delta_log/00000000000000000002.checkpoint.parquet", basalt.fixtures.delta_rs_checkpoint_parquet);
    try put(&tmp, "r/_delta_log/_last_checkpoint", "{\"version\":2,\"size\":6}");
    try commit(a, &tmp, "r", 3, &.{try add(a, "region=us/day=2026-01-05/new.parquet", "{\"region\":\"us\",\"day\":\"2026-01-05\"}")});
    try testing.expectEqualStrings(
        \\id,amt,region,day
        \\1,1.50,eu,2026-01-01
        \\3,3.25,,2026-01-02
        \\9,9.99,us,2026-01-05
        \\
    , try rows(a, &tmp, "SELECT * FROM '$B/r/' ORDER BY id", 1));
    try testing.expectEqualStrings("n\n2\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/r/' WITH (version = 2)", 1));
}

test "Delta refusals name the feature, version or file a read cannot honour" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);

    const dv = "{\"add\":{\"path\":\"c.parquet\",\"partitionValues\":{},\"dataChange\":true,\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"ab^-aqEH.-t@S}K{vb[*k^\",\"offset\":4,\"sizeInBytes\":40,\"cardinality\":1}}}";
    const p3 = "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}}";
    try commit(a, &tmp, "t", 2, &.{ p3, try remove(a, "c.parquet"), dv });
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "has file `c.parquet` whose deletion vector file `ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin` could not be opened", true);
    try testing.expectEqualStrings("n\n3\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/' WITH (version = 1)", 1));

    for ([_][2][]const u8{
        .{ "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"catalogManaged\"]}}", "is catalog-managed (reader feature `catalogManaged`)" },
        .{ "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"timestampNtz\",\"futureThing\"]}}", "needs reader feature `futureThing`, which basalt does not know" },
        .{ "{\"protocol\":{\"minReaderVersion\":4,\"minWriterVersion\":7}}", "needs Delta reader version 4; basalt reads reader versions 1 to 3" },
    }) |c| {
        try commit(a, &tmp, "t", 2, &.{c[0]});
        try refused(a, &tmp, "SELECT * FROM '$B/t/'", c[1], false);
    }

    const fields = try std.mem.join(a, ",", &.{ try field(a, "id", "long"), try field(a, "name", "string") });
    try commit(a, &tmp, "t", 2, &.{ "{\"protocol\":{\"minReaderVersion\":2,\"minWriterVersion\":5}}", try meta(a, fields, "[]", "{\"delta.columnMapping.mode\":\"name\"}") });
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "uses column mapping (mode `name`) but its column `id` has no physical name", false);
    try commit(a, &tmp, "t", 2, &.{try meta(a, try std.mem.join(a, ",", &.{ try field(a, "id", "variant"), try field(a, "name", "string") }), "[]", "{}")});
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "has file `b.parquet` whose column `id` is int, not struct(value bytes, metadata bytes) as in the table's schema (a variant as the struct of binary `value` and `metadata`)", true);
    try commit(a, &tmp, "t", 2, &.{try meta(a, try std.mem.join(a, ",", &.{ try field(a, "id", "string"), try field(a, "name", "string") }), "[]", "{}")});
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "has file `b.parquet` whose column `id` is int, not string as in the table's schema", true);
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000002.json");

    try commit(a, &tmp, "t", 3, &.{try remove(a, "b.parquet")});
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "is missing commit 2 from _delta_log/ (commits 0 to 3 are needed to reach version 3)", false);
    try refused(a, &tmp, "SELECT * FROM '$B/t/' WITH (version = 9)", "has no version 9 (versions 0 to 3 can be read)", false);
    try tmp.dir.deleteFile("t/_delta_log/00000000000000000003.json");
    try refused(a, &tmp, "SELECT * FROM '$B/t/' WITH (version = 'latest')", "`version` is a Delta table's commit number", false);

    try dataFile(a, &tmp, "plain/x.parquet", "id\n1\n", "CAST(id AS INT) AS id");
    try refused(a, &tmp, "SELECT * FROM '$B/plain/' WITH (format = 'delta')", "has no _delta_log/: it is not a Delta table", false);
    try refused(a, &tmp, "SELECT * FROM '$B/plain/' WITH (version = 1)", "pin a Delta or Iceberg table; folder", false);
    try refused(a, &tmp, "SELECT * FROM '$B/t' WITH (format = 'delta')", "a Delta table is read from its root folder: end the path with `/`", false);
    try refused(a, &tmp, "SELECT * FROM '$B/t/' WITH (format = 'parquet', version = 1)", "read option `version` does not apply to a Parquet read", false);
    try refused(a, &tmp, "SELECT * FROM 'http://127.0.0.1:1/t/' WITH (format = 'delta')", "a Delta table is found by listing _delta_log/, which a URL cannot do", true);
}

test "EXPLAIN names a Delta scan with its version and file count" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);
    const base = try tmp.dir.realpathAlloc(a, ".");
    const script = try std.fmt.allocPrint(a, "EXPLAIN LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/t/' WITH (version = 0);", .{ base, base });
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, script, &pd);
    var adiag = analyze.Diag{};
    const plan = try analyze.analyze(a, prog, &adiag);
    var aw = std.Io.Writer.Allocating.init(a);
    try analyze.render(plan, &aw.writer);
    const want = try std.fmt.allocPrint(a, "delta {s}/t/ (version 0, 2 files)", .{base});
    if (std.mem.indexOf(u8, aw.written(), want) == null) {
        std.debug.print("want `{s}` in:\n{s}\n", .{ want, aw.written() });
        return error.TestUnexpectedResult;
    }
}

test "a join's keys skip a Delta table's row groups, partition constants pass through the join" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);
    try put(&tmp, "k.csv", "k,q\n5,x\n");
    for ([_]usize{ 1, 4 }) |threads| {
        const r = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT t.name, k.q FROM '$B/t/' t JOIN '$B/k.csv' k ON t.id = k.k;", threads);
        try testing.expect(r.err == null);
        try testing.expectEqualStrings("name,q\neve,x\n", r.out);
        try testing.expectEqual(@as(u64, 1), r.summary.pushdown.row_groups_skipped);
    }
}

test "an IN list or an OR of equalities on one column never opens a Delta file whose statistics or partition hold none of its values" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try dataFile(a, &tmp, "t/a.parquet", "id,name\n1,ann\n2,bob\n", "CAST(id AS INT) AS id, name");
    try dataFile(a, &tmp, "t/b.parquet", "id,name\n5,eve\n", "CAST(id AS INT) AS id, name");
    const fields = try std.mem.join(a, ",", &.{ try field(a, "id", "long"), try field(a, "name", "string"), try field(a, "p", "string") });
    const with = "{{\"add\":{{\"path\":\"{s}\",\"partitionValues\":{{\"p\":\"{s}\"}},\"modificationTime\":0,\"dataChange\":true,\"stats\":\"{{\\\"minValues\\\":{{\\\"id\\\":{d}}},\\\"maxValues\\\":{{\\\"id\\\":{d}}}}}\"}}}}";
    try commit(a, &tmp, "t", 0, &.{
        protocol1,
        try meta(a, fields, "[\"p\"]", "{}"),
        try std.fmt.allocPrint(a, with, .{ "a.parquet", "x", 1, 2 }),
        try add(a, "b.parquet", "{\"p\":\"y\"}"),
        try std.fmt.allocPrint(a, with, .{ "gone.parquet", "z", 100, 200 }),
    });
    for ([_][2][]const u8{
        .{ "id IN (2, 5, 99)", "id\n2\n5\n" },
        .{ "id = 2 OR id = 201 OR id = 5", "id\n2\n5\n" },
        .{ "id IN (1, NULL, 300)", "id\n1\n" },
        .{ "p IN ('x', 'y')", "id\n1\n2\n5\n" },
    }) |c| try testing.expectEqualStrings(c[1], try lanesAgree(a, &tmp, try std.fmt.allocPrint(a, "SELECT id FROM '$B/t/' WHERE {s} ORDER BY id", .{c[0]})));
    for ([_][]const u8{ "id IN (2, 150)", "id NOT IN (1, 2)", "id = 2 OR name = 'eve'", "id IN (2, 5) OR id > 50", "p IN ('x', 'z')" }) |where| for ([_]usize{ 1, 4 }) |threads| {
        const r = try runIn(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/t/' WHERE {s};", .{where}), threads);
        errdefer std.debug.print("{s}\n", .{where});
        try testing.expect(r.err != null);
        try testing.expect(std.mem.indexOf(u8, r.msg, "gone.parquet") != null);
    };
}

test "Delta replay keys a file by its resolved path and deletion vector; a missing file and an empty schema are named" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);
    const base = try tmp.dir.realpathAlloc(a, ".");

    const p3 = "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}}";
    const dv = "{\"add\":{\"path\":\"c.parquet\",\"partitionValues\":{},\"dataChange\":true,\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"ab^-aqEH.-t@S}K{vb[*k^\",\"offset\":4,\"sizeInBytes\":40,\"cardinality\":1}}}";
    try commit(a, &tmp, "t", 2, &.{ p3, dv, try remove(a, "c.parquet") });
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "has file `c.parquet` whose deletion vector file `ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin` could not be opened", true);
    try commit(a, &tmp, "t", 2, &.{ p3, try remove(a, "c.parquet"), dv });
    try refused(a, &tmp, "SELECT * FROM '$B/t/'", "has file `c.parquet` whose deletion vector file `ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin` could not be opened", true);

    try commit(a, &tmp, "t", 2, &.{try remove(a, try std.fmt.allocPrint(a, "file://{s}/t/b.parquet", .{base}))});
    try testing.expectEqualStrings("id\n5\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id", 1));

    try commit(a, &tmp, "t", 3, &.{try add(a, "gone.parquet", "{}")});
    for ([_]usize{ 1, 4 }) |threads| {
        const r = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT id FROM '$B/t/';", threads);
        try testing.expect(r.err != null);
        if (std.mem.indexOf(u8, r.msg, "could not read its file `gone.parquet` (") == null) {
            std.debug.print("threads {d}: {s}\n", .{ threads, r.msg });
            return error.TestUnexpectedResult;
        }
    }

    try commit(a, &tmp, "e", 0, &.{ protocol1, try meta(a, "", "[]", "{}") });
    try refused(a, &tmp, "SELECT * FROM '$B/e/'", "has a schema with no columns", false);
}

test "a lake table's log is read only in the table's own store: a file elsewhere on its disk is read, one on another host refused" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const sel = "CAST(id AS INT) AS id";
    try dataFile(a, &tmp, "t/a.parquet", "id\n1\n", sel);
    try dataFile(a, &tmp, "clone/b.parquet", "id\n2\n", sel);
    const fields = try field(a, "id", "long");
    try commit(a, &tmp, "t", 0, &.{ commit_info, protocol1, try meta(a, fields, "[]", "{}"), try add(a, "a.parquet", "{}"), try add(a, try std.fmt.allocPrint(a, "file://{s}/clone/b.parquet", .{base}), "{}") });
    try testing.expectEqualStrings("id\n1\n2\n", try rows(a, &tmp, "SELECT id FROM '$B/t/' ORDER BY id", 1));
    try commit(a, &tmp, "t", 1, &.{ commit_info, try add(a, "smb://127.0.0.1:1/share/x.parquet", "{}") });
    try refused(a, &tmp, "SELECT id FROM '$B/t/'", "names `smb://127.0.0.1:1/share/x.parquet`, which is outside the table's own store", false);

    for ([_][]const u8{
        "LOAD INTO '$B/ice/' WITH (format = 'iceberg') AS SELECT 1 AS id;",
        "LOAD INTO '$B/ice/' AS SELECT 2 AS id;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id\n1\n2\n", try rows(a, &tmp, "SELECT id FROM '$B/ice/' ORDER BY id", 1));
    const text = try tmp.dir.readFileAlloc(a, "ice/metadata/v2.metadata.json", 1 << 20);
    const key = "\"manifest-list\":\"";
    const at = std.mem.lastIndexOf(u8, text, key).? + key.len;
    const end = std.mem.indexOfScalarPos(u8, text, at, '"').?;
    try put(&tmp, "ice/metadata/v2.metadata.json", try std.mem.concat(a, u8, &.{ text[0..at], "smb://127.0.0.1:1/share/snap.avro", text[end..] }));
    try refused(a, &tmp, "SELECT id FROM '$B/ice/'", "names `smb://127.0.0.1:1/share/snap.avro`, which is outside the table's own store", false);
}

test "a local Delta table of many files splits at files: rows as one lane reads them, column counts kept, a missing file named from its lane" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var lines = std.array_list.Managed([]const u8).init(a);
    try lines.appendSlice(&.{ protocol1, try meta(a, try std.mem.join(a, ",", &.{ try field(a, "id", "long"), try field(a, "name", "string") }), "[]", "{}") });
    for (0..20) |i| {
        const f = try std.fmt.allocPrint(a, "m/f{d:0>2}.parquet", .{i});
        try dataFile(a, &tmp, f, try std.fmt.allocPrint(a, "id,name\n{d},n{d}\n{d},n{d}\n", .{ 2 * i, i % 3, 2 * i + 1, i % 3 }), "CAST(id AS INT) AS id, name");
        try lines.append(try add(a, f["m/".len..], "{}"));
    }
    try commit(a, &tmp, "m", 0, lines.items);
    const q = "SELECT name, COUNT(*) AS c, SUM(id) AS s FROM '$B/m/' GROUP BY name ORDER BY name";
    const one = try rows(a, &tmp, q, 1);
    try testing.expectEqualStrings("name,c,s\nn0,14,259\nn1,14,287\nn2,12,234\n", one);
    const two = try runIn(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{q}), 2);
    try testing.expect(two.err == null);
    try testing.expectEqualStrings(one, two.out);
    try testing.expect(two.summary.threads > 1);
    try testing.expectEqual(@as(u64, 2), two.summary.pushdown.columns_total);

    try commit(a, &tmp, "m", 1, &.{try add(a, "gone.parquet", "{}")});
    const r = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT name, COUNT(*) AS c FROM '$B/m/' GROUP BY name;", 2);
    try testing.expect(r.err != null);
    if (std.mem.indexOf(u8, r.msg, "could not read its file `gone.parquet` (") == null) {
        std.debug.print("lanes: {s}\n", .{r.msg});
        return error.TestUnexpectedResult;
    }
}

test "Iceberg: Spark's tables read as Spark reads them, by field id, past their deletes, on one lane or four" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    try testing.expectEqualStrings("id,name\n1,alpha\n2,beta\n3,\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v1_simple/' ORDER BY id"));
    try testing.expectEqualStrings("id,ts,cat,amount\n2,2026-01-01 11:00:00,b,20.00\n4,2026-01-03 23:59:59,c,0.99\n5,2026-01-02 12:00:00,b,7.00\n6,,,\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v2_parts/' ORDER BY id"));
    try testing.expectEqualStrings("id,v\n1,v1\n3,v3\n4,v4\n6,v6\n7,seven\n8,v8\n9,v9\n10,v10\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v2_posdel/' ORDER BY id"));
    try testing.expectEqualStrings("a,bee,d,c\n1,one,,\n2,two,,\n3000000000,three,3.5,7\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v2_evolve/' ORDER BY a"));
    try testing.expectEqualStrings("id,v\n1,v1\n2,v2\n4,v4\n5,v5\n7,v7\n8,v8\n10,v10\n11,v11\n13,v13\n14,v14\n16,v16\n17,v17\n19,v19\n20,v20\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v3_dv/' ORDER BY id"));
    try testing.expectEqualStrings("n\n14\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v3_dv/'"));
    try testing.expectEqualStrings(
        "id,v\n1,\"{\"\"a\"\":1,\"\"b\"\":[true,null,\"\"x\"\"],\"\"c\"\":{\"\"d\"\":2.5}}\"\n2,\"[1,2,3]\"\n3,\"\"\"text\"\"\"\n4,12345678901234\n5,null\n6,\n",
        try lanesAgree(a, &tmp, "SELECT * FROM '$B/v3_variant/' ORDER BY id"),
    );
    try testing.expectEqualStrings("id,s\n3,banana\n", try lanesAgree(a, &tmp, "SELECT id, s FROM '$B/v2_transforms/' WHERE d >= DATE '2026-02-15'"));
    try testing.expectEqualStrings(
        "id,b,l,f,d,dec,dt,tsz,ntz,s,x,arr,ma\n1,true,9000000000,1.5,2.25,12345678901234567890.123456789,2026-03-01,2026-03-01 12:34:56.789000,2026-03-01 12:34:56.789000,text,1,3,1\n2,,,,,,,,,,,,\n",
        try lanesAgree(a, &tmp, "SELECT id, b, l, f, d, dec, dt, tsz, ntz, s, st.x AS x, cardinality(arr) AS arr, m['a'] AS ma FROM '$B/v2_types/' ORDER BY id"),
    );
}

test "Iceberg: equality deletes drop the rows they match, NULL matching NULL, in their partition or in none, only rows older than they are" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    try testing.expectEqualStrings("id,cat,v\n1,a,x\n2,a,again\n3,b,x\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v2_eqdel/' ORDER BY id, v"));
    try testing.expectEqualStrings("id,cat\n1,b\n2,a\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v2_eqpart/' ORDER BY id, cat"));
    try testing.expectEqualStrings("n\n3\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_eqdel/'"));
}

test "Iceberg: files taken in from plain Parquet read by the table's name mapping, a Hive partition's value from the manifest" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    try testing.expectEqualStrings("id,v,cat\n1,x,a\n2,y,a\n3,z,b\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v2_migrated/' ORDER BY id"));
    try testing.expectEqualStrings("id\n3\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/v2_migrated/' WHERE cat = 'b'"));
}

test "Iceberg: a snapshot read by its id or by the time it was current, with the schema it was written by" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    try testing.expectEqualStrings("n\n4\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_parts/' WITH (snapshot_id = 3774582023518655585)", 1));
    try testing.expectEqualStrings("n\n6\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_parts/' WITH (snapshot_id = 5763264554309729270)", 1));
    try testing.expectEqualStrings("n\n6\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_parts/' WITH (timestamp = '2026-12-10 15:24:38.100')", 1));
    try testing.expectEqualStrings("a,b,c\n1,one,100\n2,two,200\n", try rows(a, &tmp, "SELECT * FROM '$B/v2_evolve/' WITH (snapshot_id = 3730981535440913808) ORDER BY a", 1));
    try testing.expectEqualStrings("n\n4\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_parts/metadata/v2.metadata.json'", 1));
    try testing.expectEqualStrings("id\n2\n4\n5\n6\n", try rows(a, &tmp, "SELECT id FROM '$B/v2_parts/metadata/v4.metadata.json' ORDER BY id", 1));
    try refused(a, &tmp, "SELECT * FROM '$B/v2_parts/' WITH (snapshot_id = 42)", "has no snapshot 42", false);
    try refused(a, &tmp, "SELECT * FROM '$B/v2_parts/' WITH (timestamp = '2020-01-01')", "had no snapshot at that time", false);
    try refused(a, &tmp, "SELECT * FROM '$B/v2_parts/' WITH (version = 1)", "an Iceberg table is pinned by `snapshot_id` or `timestamp`", false);
}

test "Iceberg: a folder of metadata basalt cannot read is refused rather than read plain; format = 'parquet' reads its files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try dataFile(a, &tmp, "ice/data/a.parquet", "id\n1\n2\n", "id");
    try put(&tmp, "ice/metadata/v1.metadata.json", "{\"format-version\": 4}");
    try refused(a, &tmp, "SELECT id FROM '$B/ice/'", "is Iceberg format version 4; basalt reads versions 1 to 3", false);
    try testing.expectEqualStrings("id\n1\n2\n", try rows(a, &tmp, "SELECT id FROM '$B/ice/' WITH (format = 'parquet') ORDER BY id", 1));
}

test "Iceberg: a REST catalog's table, read as `conn.namespace.table`, from the metadata file the catalog names, with its token" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    const base = try tmp.dir.realpathAlloc(a, ".");
    const meta_at = try std.fmt.allocPrint(a, "{s}/v2_posdel/metadata/v4.metadata.json", .{base});
    const meta_json = try tmp.dir.readFileAlloc(a, "v2_posdel/metadata/v4.metadata.json", 1 << 20);
    const load = try std.fmt.allocPrint(a, "{{\"metadata-location\":\"{s}\",\"metadata\":{s}}}", .{ meta_at, meta_json });
    const loaded = try std.fmt.allocPrint(a, "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {d}\r\nconnection: close\r\n\r\n{s}", .{ load.len, load });
    const config = basalt.http_fake.FakeServer.reply("200 OK", "content-type: application/json\r\n", "{\"defaults\":{},\"overrides\":{}}");
    const missing = basalt.http_fake.FakeServer.reply("404 Not Found", "content-type: application/json\r\n", "{\"error\":{\"message\":\"Table does not exist: sales.nope\",\"code\":404}}");
    var srv: basalt.http_fake.FakeServer = undefined;
    try srv.start(&.{ config, loaded, config, missing });
    defer srv.stop();
    const uri = try srv.url(a, "");
    const decl = try std.fmt.allocPrint(a, "CREATE CONNECTION lake TYPE iceberg OPTIONS (uri = '{s}', token = 'tok-1');", .{uri});
    const r = try runIn(a, &tmp, try std.fmt.allocPrint(a, "{s} LOAD INTO '$B/out.csv' AS SELECT * FROM lake.sales.orders ORDER BY id;", .{decl}), 1);
    if (r.err != null) std.debug.print("run failed: {s}\n", .{r.msg});
    try testing.expectEqualStrings("id,v\n1,v1\n3,v3\n4,v4\n6,v6\n7,seven\n8,v8\n9,v9\n10,v10\n", r.out);
    try testing.expect(std.mem.startsWith(u8, srv.line(1), "GET /v1/namespaces/sales/tables/orders "));
    try testing.expect(std.mem.indexOf(u8, srv.headOf(1), "Authorization: Bearer tok-1") != null);
    const gone = try runIn(a, &tmp, try std.fmt.allocPrint(a, "{s} LOAD INTO '$B/out.csv' AS SELECT * FROM lake.sales.nope;", .{decl}), 1);
    try testing.expect(gone.err != null);
    try testing.expect(std.mem.indexOf(u8, gone.msg, "Iceberg catalog `lake` has no table `sales.nope`") != null);
}

test "Iceberg write: a table created, appended to and replaced, each a snapshot read back as written" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,name\n1,one\n2,two\n" });
    var r = try runIn(a, &tmp, "LOAD INTO '$B/t/' WITH (format = 'iceberg') AS SELECT id, name FROM '$B/a.csv';", 1);
    try testing.expect(r.err == null);
    r = try runIn(a, &tmp, "LOAD INTO '$B/t/' AS SELECT id + 10 AS id, upper(name) AS name FROM '$B/a.csv';", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("id,name\n1,one\n2,two\n11,ONE\n12,TWO\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/t/' ORDER BY id"));
    try testing.expectEqualStrings("n\n2\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/metadata/v1.metadata.json'", 1));
    r = try runIn(a, &tmp, "LOAD INTO '$B/t/' REPLACE AS SELECT 99 AS id, 'last' AS name;", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("id,name\n99,last\n", try rows(a, &tmp, "SELECT * FROM '$B/t/'", 1));
    try testing.expectEqualStrings("n\n4\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/t/metadata/v2.metadata.json'", 1));
    const hint = try tmp.dir.readFileAlloc(a, "t/metadata/version-hint.text", 64);
    try testing.expectEqualStrings("3", hint);
}

test "Iceberg write: a table partitioned by its rows, each partition its own folder, read back pruned" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,cat\n1,x\n2,y\n3,x\n4,\n" });
    const r = try runIn(a, &tmp, "LOAD INTO '$B/p/' WITH (format = 'iceberg', partition_by = 'cat') AS SELECT id, cat FROM '$B/a.csv';", 1);
    try testing.expect(r.err == null);
    var dir = try tmp.dir.openDir("p/data", .{ .iterate = true });
    defer dir.close();
    var names = std.array_list.Managed([]const u8).init(a);
    var it = dir.iterate();
    while (try it.next()) |e| try names.append(try a.dupe(u8, e.name));
    std.mem.sort([]const u8, names.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    try testing.expectEqualStrings("cat=null|cat=x|cat=y", try std.mem.join(a, "|", names.items));
    try testing.expectEqualStrings("id\n1\n3\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/p/' WHERE cat = 'x' ORDER BY id"));
    try testing.expectEqualStrings("id\n4\n", try rows(a, &tmp, "SELECT id FROM '$B/p/' WHERE cat IS NULL", 1));
}

test "Iceberg write: appends to Spark's tables, partitioned by its transforms, past its deletes, a v3 one's row ids advanced" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    for ([_][]const u8{
        "LOAD INTO '$B/v2_parts/' AS SELECT 7 AS id, TIMESTAMP '2026-01-05 08:00:00' AS ts, 'z' AS cat, CAST(1.25 AS DECIMAL(10,2)) AS amount;",
        "LOAD INTO '$B/v2_transforms/' AS SELECT 5 AS id, 'avocado' AS s, DATE '2026-03-10' AS d, TIMESTAMP '2026-03-10 07:30:00' AS ts;",
        "LOAD INTO '$B/v3_dv/' AS SELECT 21 AS id, 'v21' AS v;",
        "LOAD INTO '$B/v2_posdel/' AS SELECT 11 AS id, 'v11' AS v;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("write failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,cat\n2,b\n4,c\n5,b\n6,\n7,z\n", try lanesAgree(a, &tmp, "SELECT id, cat FROM '$B/v2_parts/' ORDER BY id"));
    try testing.expectEqualStrings("id\n7\n", try rows(a, &tmp, "SELECT id FROM '$B/v2_parts/' WHERE ts >= TIMESTAMP '2026-01-04 00:00:00'", 1));
    try testing.expectEqualStrings("n\n5\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_transforms/'", 1));
    var dir = try tmp.dir.openDir("v2_transforms/data/id_bucket=3/s_trunc=av", .{});
    dir.close();
    try testing.expectEqualStrings("n\n15\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v3_dv/'", 1));
    try testing.expectEqualStrings("id,v\n10,v10\n11,v11\n", try rows(a, &tmp, "SELECT * FROM '$B/v2_posdel/' WHERE id >= 10 ORDER BY id", 1));
    const v3_meta = try tmp.dir.readFileAlloc(a, "v3_dv/metadata/v4.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, v3_meta, "\"next-row-id\":21") != null);
}

test "Iceberg DELETE, UPDATE and INSERT: merge-on-read, position delete files in v2, a v3 file's deletion vector replaced by one holding its rows too" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    for ([_][]const u8{
        "LOAD INTO '$B/d2/' WITH (format = 'iceberg', partition_by = 'cat') AS SELECT range AS id, CASE WHEN range % 2 = 0 THEN 'even' ELSE 'odd' END AS cat, 'v' || range AS v FROM range(10);",
        "DELETE FROM '$B/d2/' WHERE id IN (2, 5, 7);",
        "UPDATE '$B/d2/' SET v = upper(v) WHERE id >= 8;",
        "DELETE FROM '$B/v3_dv/' WHERE id IN (1, 2, 20);",
        "DELETE FROM '$B/v2_posdel/' WHERE v = 'seven';",
        "INSERT INTO '$B/d2/' SELECT 10 AS id, 'even' AS cat, 'v10' AS v;",
        "INSERT INTO '$B/d2/' (id, cat) VALUES (11, 'odd');",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,cat,v\n0,even,v0\n1,odd,v1\n3,odd,v3\n4,even,v4\n6,even,v6\n8,even,V8\n9,odd,V9\n10,even,v10\n11,odd,\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/d2/' ORDER BY id"));
    try testing.expectEqualStrings("id\n4\n5\n7\n8\n10\n11\n13\n14\n16\n17\n19\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/v3_dv/' ORDER BY id"));
    try testing.expectEqualStrings("n\n7\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/v2_posdel/'", 1));
    const v3_meta = try tmp.dir.readFileAlloc(a, "v3_dv/metadata/v4.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, v3_meta, "\"total-delete-files\":\"1\"") != null);
    try testing.expect(std.mem.indexOf(u8, v3_meta, "\"removed-delete-files\":\"1\"") != null);
}

test "Iceberg UPSERT: merged on read, PARTIAL COLS keeping the other columns, a repeated key refused" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    for ([_][]const u8{
        "LOAD INTO '$B/u2/' WITH (format = 'iceberg', partition_by = 'cat') AS SELECT range AS id, CASE WHEN range % 2 = 0 THEN 'even' ELSE 'odd' END AS cat, 'v' || range AS v FROM range(6);",
        "LOAD INTO '$B/u2/' UPSERT ON (id) AS SELECT * FROM (VALUES (1, 'odd', 'one'), (4, 'even', 'four'), (9, 'odd', 'nine')) t(id, cat, v);",
        "LOAD INTO '$B/u2/' UPSERT ON (id) PARTIAL COLS (v) AS SELECT * FROM (VALUES (2, 'TWO'), (10, 'ten')) t(id, v);",
        "LOAD INTO '$B/v3_dv/' UPSERT ON (id) AS SELECT * FROM (VALUES (4, 'four'), (5, 'five'), (100, 'hundred')) t(id, v);",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,cat,v\n0,even,v0\n1,odd,one\n2,even,TWO\n3,odd,v3\n4,even,four\n5,odd,v5\n9,odd,nine\n10,,ten\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/u2/' ORDER BY id"));
    try testing.expectEqualStrings("id,v\n1,v1\n2,v2\n4,four\n5,five\n7,v7\n8,v8\n10,v10\n11,v11\n13,v13\n14,v14\n16,v16\n17,v17\n19,v19\n20,v20\n100,hundred\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/v3_dv/' ORDER BY id"));
    const dup = try runIn(a, &tmp, "LOAD INTO '$B/u2/' UPSERT ON (id) AS SELECT * FROM (VALUES (3, 'odd', 'a'), (3, 'odd', 'b')) t(id, cat, v);", 1);
    try testing.expect(dup.err != null);
    try testing.expect(std.mem.indexOf(u8, dup.msg, "key (id) = (3) more than once") != null);
    const bare = try runIn(a, &tmp, "LOAD INTO '$B/u2/' UPSERT AS SELECT 1 AS id, 'odd' AS cat, 'x' AS v;", 1);
    try testing.expect(bare.err != null);
    try testing.expect(std.mem.indexOf(u8, bare.msg, "names no identifier fields") != null);
}

test "Iceberg expire snapshots: the old ones gone with the files only they read, the table read as before" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/ex/' WITH (format = 'iceberg') AS SELECT range AS id FROM range(5);",
        "LOAD INTO '$B/ex/' AS SELECT 10 AS id;",
        "DELETE FROM '$B/ex/' WHERE id = 2;",
        "LOAD INTO '$B/ex/' REPLACE AS SELECT range AS id FROM range(3);",
        "LOAD INTO '$B/ex/' AS SELECT 7 AS id;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqual(@as(usize, 21), try filesUnder(a, &tmp, "ex"));
    try testing.expect((try runIn(a, &tmp, "LET n = 1;\nEXPLAIN ANALYZE CALL iceberg_expire_snapshots('$B/ex/', 0, 2);", 1)).err == null);
    try testing.expectEqual(@as(usize, 21), try filesUnder(a, &tmp, "ex"));
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_expire_snapshots('$B/ex/', 0, 2);", 1)).err == null);
    try testing.expectEqual(@as(usize, 21 - 9 + 1), try filesUnder(a, &tmp, "ex"));
    try testing.expectEqualStrings("id\n0\n1\n2\n7\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/ex/' ORDER BY id"));
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_expire_snapshots('$B/ex/');", 1)).err == null);
    try testing.expectEqual(@as(usize, 13), try filesUnder(a, &tmp, "ex"));
    const bad = try runIn(a, &tmp, "CALL iceberg_expire_snapshots('$B/ex/', 0, 0);", 1);
    try testing.expect(bad.err != null);
}

test "Iceberg remove orphan files: files nothing of the table names deleted past their age, hidden ones and the table's own kept" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/o/' WITH (format = 'iceberg', partition_by = 'k') AS SELECT range AS id, range % 2 AS k FROM range(4);",
        "DELETE FROM '$B/o/' WHERE id = 1;",
        "LOAD INTO '$B/o/' AS SELECT 9 AS id, 1 AS k;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    const before = try filesUnder(a, &tmp, "o");
    try tmp.dir.writeFile(.{ .sub_path = "o/data/k=0/stray.parquet", .data = "x" });
    try tmp.dir.writeFile(.{ .sub_path = "o/metadata/left-m0.avro", .data = "x" });
    try tmp.dir.writeFile(.{ .sub_path = "o/metadata/.v1.metadata.json.crc", .data = "x" });
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_remove_orphan_files('$B/o/');", 1)).err == null);
    try testing.expectEqual(before + 3, try filesUnder(a, &tmp, "o"));
    try testing.expect((try runIn(a, &tmp, "LET n = 1;\nEXPLAIN ANALYZE CALL iceberg_remove_orphan_files('$B/o/', 0);", 1)).err == null);
    try testing.expectEqual(before + 3, try filesUnder(a, &tmp, "o"));
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_remove_orphan_files('$B/o/', 0);", 1)).err == null);
    try testing.expectEqual(before + 1, try filesUnder(a, &tmp, "o"));
    try testing.expect(!exists(&tmp, "o/data/k=0/stray.parquet"));
    try testing.expect(exists(&tmp, "o/metadata/.v1.metadata.json.crc"));
    try testing.expectEqualStrings("id\n0\n2\n3\n9\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/o/' ORDER BY id"));
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_expire_snapshots('$B/o/', 0);", 1)).err == null);
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_remove_orphan_files('$B/o/', 0);", 1)).err == null);
    try testing.expectEqualStrings("id\n0\n2\n3\n9\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/o/' ORDER BY id"));
}

test "Iceberg maintenance deletes only the table's own files: a dropped metadata-log entry or an expired snapshot's file outside its folder is left" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{
        "LOAD INTO '$B/m/' WITH (format = 'iceberg', table_properties = 'write.metadata.previous-versions-max=1, write.metadata.delete-after-commit.enabled=true') AS SELECT 1 AS id;",
        "LOAD INTO '$B/m/' AS SELECT 2 AS id;",
        "LOAD INTO '$B/ex/' WITH (format = 'iceberg') AS SELECT 1 AS id;",
        "LOAD INTO '$B/ex/' REPLACE AS SELECT 2 AS id;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try put(&tmp, "victim.json", "keep");
    const log_key = "\"metadata-log\":[";
    const mt = try tmp.dir.readFileAlloc(a, "m/metadata/v2.metadata.json", 1 << 20);
    const li = std.mem.indexOf(u8, mt, log_key).? + log_key.len;
    try put(&tmp, "m/metadata/v2.metadata.json", try std.mem.concat(a, u8, &.{ mt[0..li], "{\"timestamp-ms\":0,\"metadata-file\":\"file:", base, "/victim.json\"},", mt[li..] }));
    const r = try runIn(a, &tmp, "LOAD INTO '$B/m/' AS SELECT 3 AS id;", 1);
    if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
    try testing.expect(r.err == null);
    try testing.expect(!exists(&tmp, "m/metadata/v1.metadata.json"));
    try testing.expect(exists(&tmp, "victim.json"));

    const list_key = "\"manifest-list\":\"";
    const et = try tmp.dir.readFileAlloc(a, "ex/metadata/v2.metadata.json", 1 << 20);
    const at = std.mem.indexOf(u8, et, list_key).? + list_key.len;
    const end = std.mem.indexOfScalarPos(u8, et, at, '"').?;
    const old = et[at..end];
    try testing.expect(std.mem.startsWith(u8, old, "file:"));
    try tmp.dir.makePath("outside");
    try std.fs.cwd().copyFile(old["file:".len..], tmp.dir, "outside/snap.avro", .{});
    try put(&tmp, "ex/metadata/v2.metadata.json", try std.mem.concat(a, u8, &.{ et[0..at], "file:", base, "/outside/snap.avro", et[end..] }));
    const ex = try runIn(a, &tmp, "CALL iceberg_expire_snapshots('$B/ex/', 0, 1);", 1);
    if (ex.err != null) std.debug.print("expire failed: {s}\n", .{ex.msg});
    try testing.expect(ex.err == null);
    try testing.expect(exists(&tmp, "outside/snap.avro"));
    try testing.expectEqualStrings("id\n2\n", try rows(a, &tmp, "SELECT id FROM '$B/ex/'", 1));
}

fn exists(tmp: *std.testing.TmpDir, sub: []const u8) bool {
    tmp.dir.access(sub, .{}) catch return false;
    return true;
}

fn filesUnder(a: std.mem.Allocator, tmp: *std.testing.TmpDir, sub: []const u8) !usize {
    var d = try tmp.dir.openDir(sub, .{ .iterate = true });
    defer d.close();
    var w = try d.walk(a);
    defer w.deinit();
    var n: usize = 0;
    while (try w.next()) |e| n += @intFromBool(e.kind == .file);
    return n;
}

test "Iceberg create partitioned by transforms: day, bucket, truncate and identity, named as Spark names them" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const r = try runIn(a, &tmp, "LOAD INTO '$B/tr/' WITH (format = 'iceberg', partition_by = 'day(ts), bucket(4, id), truncate(2, s), cat') AS SELECT range AS id, TIMESTAMP '2026-01-01 10:00:00' + INTERVAL (range * 7) HOUR AS ts, 'av' || range AS s, CASE WHEN range % 2 = 0 THEN 'e' ELSE 'o' END AS cat FROM range(8);", 1);
    if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
    try testing.expect(r.err == null);
    const spec = try tmp.dir.readFileAlloc(a, "tr/metadata/v1.metadata.json", 1 << 20);
    for ([_][]const u8{ "\"name\":\"ts_day\",\"transform\":\"day\"", "\"name\":\"id_bucket\",\"transform\":\"bucket[4]\"", "\"name\":\"s_trunc\",\"transform\":\"truncate[2]\"", "\"name\":\"cat\",\"transform\":\"identity\"" }) |want| {
        if (std.mem.indexOf(u8, spec, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, spec, want) != null);
    }
    try testing.expect(exists(&tmp, "tr/data/ts_day=2026-01-03"));
    try testing.expectEqualStrings("id\n6\n7\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/tr/' WHERE ts >= TIMESTAMP '2026-01-03 00:00:00' ORDER BY id"));
    for ([_][2][]const u8{
        .{ "LOAD INTO '$B/t2/' WITH (format = 'iceberg', partition_by = 'hour(s)') AS SELECT 'x' AS s;", "`s` is string, which `hour` does not partition" },
        .{ "LOAD INTO '$B/t2/' WITH (format = 'iceberg', partition_by = 'bucket(s)') AS SELECT 'x' AS s;", "is no column or transform of one" },
        .{ "LOAD INTO '$B/t2/' WITH (format = 'iceberg', partition_by = 's, identity(s)') AS SELECT 'x' AS s;", "names partition `s` twice" },
    }) |c| {
        const bad = try runIn(a, &tmp, c[0], 1);
        try testing.expect(bad.err != null);
        if (std.mem.indexOf(u8, bad.msg, c[1]) == null) std.debug.print("got: {s}\n", .{bad.msg});
        try testing.expect(std.mem.indexOf(u8, bad.msg, c[1]) != null);
    }
}

test "Iceberg partition evolution: partition_by on a table adds a spec or makes an earlier one the default again, each file read by its own" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/pe/' WITH (format = 'iceberg') AS SELECT range AS id, TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (range * 20) HOUR AS ts FROM range(4);",
        "LOAD INTO '$B/pe/' WITH (partition_by = 'day(ts)') AS SELECT range + 10 AS id, TIMESTAMP '2026-01-02 00:00:00' + INTERVAL (range * 20) HOUR AS ts FROM range(4);",
        "LOAD INTO '$B/pe/' WITH (partition_by = 'bucket(4, id), day(ts)') AS SELECT range + 20 AS id, TIMESTAMP '2026-01-03 00:00:00' + INTERVAL (range * 20) HOUR AS ts FROM range(4);",
        "LOAD INTO '$B/pe/' WITH (partition_by = 'day(ts)') AS SELECT 30 AS id, TIMESTAMP '2026-01-09 00:00:00' AS ts;",
        "DELETE FROM '$B/pe/' WHERE id IN (1, 11, 21);",
        "LOAD INTO '$B/pe/' UPSERT ON (id) WITH (partition_by = 'ts') AS SELECT 13 AS id, TIMESTAMP '2026-02-01 00:00:00' AS ts;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    const m = try tmp.dir.readFileAlloc(a, "pe/metadata/v6.metadata.json", 1 << 20);
    for ([_][]const u8{ "\"default-spec-id\":3", "\"last-partition-id\":1002", "{\"name\":\"id_bucket\",\"transform\":\"bucket[4]\",\"source-id\":1,\"field-id\":1001},{\"name\":\"ts_day\",\"transform\":\"day\",\"source-id\":2,\"field-id\":1000}" }) |want| {
        if (std.mem.indexOf(u8, m, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, m, want) != null);
    }
    try testing.expect(exists(&tmp, "pe/data/id_bucket=1/ts_day=2026-01-03"));
    try testing.expect(exists(&tmp, "pe/data/ts_day=2026-01-09"));
    try testing.expectEqualStrings("id\n0\n2\n3\n10\n12\n13\n20\n22\n23\n30\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/pe/' ORDER BY id"));
    try testing.expectEqualStrings("id\n13\n22\n23\n30\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/pe/' WHERE ts >= TIMESTAMP '2026-01-04 00:00:00' ORDER BY id"));
}

test "Iceberg schema evolution: merge_schema adds columns and struct fields, overwrite_schema replaces the schema, a column the rows lack refused without them" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/se/' WITH (format = 'iceberg', partition_by = 'k') AS SELECT range AS id, range % 2 AS k, CAST('{\"a\":' || range || '}' AS STRUCT(a INT)) AS st FROM range(3);",
        "LOAD INTO '$B/se/' WITH (merge_schema = true) AS SELECT 10 AS id, 0 AS k, CAST('{\"b\":\"x\",\"a\":10}' AS STRUCT(b STRING, a INT)) AS st, 'new' AS extra;",
        "LOAD INTO '$B/se/' WITH (merge_schema = true) AS SELECT 11 AS id, 1 AS k;",
        "LOAD INTO '$B/se/' UPSERT ON (id) WITH (merge_schema = true) AS SELECT 1 AS id, 1 AS k, 'up' AS extra, DATE '2026-01-01' AS d;",
        "INSERT INTO '$B/se/' (id, k) VALUES (12, 0);",
        "LOAD INTO '$B/ow/' WITH (format = 'iceberg', partition_by = 'k') AS SELECT range AS id, range % 2 AS k, 'v' AS v FROM range(3);",
        "LOAD INTO '$B/ow/' REPLACE WITH (overwrite_schema = true) AS SELECT 'x' || range AS id, range AS n, 'w' AS v FROM range(2);",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,k,st,extra,d\n0,0,\"{\"\"a\"\":0,\"\"b\"\":null}\",,\n1,1,,up,2026-01-01\n2,0,\"{\"\"a\"\":2,\"\"b\"\":null}\",,\n10,0,\"{\"\"a\"\":10,\"\"b\"\":\"\"x\"\"}\",new,\n11,1,,,\n12,0,,,\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/se/' ORDER BY id"));
    const se = try tmp.dir.readFileAlloc(a, "se/metadata/v5.metadata.json", 1 << 20);
    for ([_][]const u8{ "\"current-schema-id\":2", "\"last-column-id\":7", "{\"id\":5,\"name\":\"b\",\"required\":false,\"type\":\"string\"}", "{\"id\":7,\"name\":\"d\",\"required\":false,\"type\":\"date\"}" }) |want| {
        if (std.mem.indexOf(u8, se, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, se, want) != null);
    }
    try testing.expectEqualStrings("id,n,v\nx0,0,w\nx1,1,w\n", try rows(a, &tmp, "SELECT * FROM '$B/ow/' ORDER BY id", 1));
    const ow = try tmp.dir.readFileAlloc(a, "ow/metadata/v2.metadata.json", 1 << 20);
    for ([_][]const u8{ "{\"id\":4,\"name\":\"id\",\"required\":false,\"type\":\"string\"}", "{\"id\":3,\"name\":\"v\",\"required\":false,\"type\":\"string\"}", "\"default-spec-id\":1" }) |want| {
        if (std.mem.indexOf(u8, ow, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, ow, want) != null);
    }
    try refusedWrite(a, &tmp, "LOAD INTO '$B/se/' AS SELECT 13 AS id, 1 AS k;", "has a column `st` the rows lack");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/se/' WITH (overwrite_schema = true) AS SELECT 13 AS id;", "`overwrite_schema` gives");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/se/' WITH (merge_schema = true) AS SELECT 13 AS id, NULL AS untyped;", "gives it no type");
}

test "Iceberg sort order: sort_by sets a table's order, each data file written sorted by it and naming it, an earlier order made the default again" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/so/' WITH (format = 'iceberg', partition_by = 'k', sort_by = 'v DESC NULLS LAST, id') AS SELECT range AS id, range % 3 AS k, CASE WHEN range % 4 = 0 THEN NULL ELSE (range * 7) % 10 END AS v FROM range(30);",
        "LOAD INTO '$B/so/' WITH (sort_by = 'bucket(4, id) DESC') AS SELECT range + 100 AS id, 1 AS k, 5 AS v FROM range(8);",
        "UPDATE '$B/so/' SET v = v + 1 WHERE k = 2;",
        "LOAD INTO '$B/so/' WITH (sort_by = 'v desc nulls last, id asc') AS SELECT 200 AS id, 0 AS k, 1 AS v;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    const m = try tmp.dir.readFileAlloc(a, "so/metadata/v4.metadata.json", 1 << 20);
    for ([_][]const u8{ "\"default-sort-order-id\":1", "{\"transform\":\"identity\",\"source-id\":3,\"direction\":\"desc\",\"null-order\":\"nulls-last\"}", "{\"order-id\":2,\"fields\":[{\"transform\":\"bucket[4]\",\"source-id\":1,\"direction\":\"desc\",\"null-order\":\"nulls-last\"}]}" }) |want| {
        if (std.mem.indexOf(u8, m, want) == null) std.debug.print("missing {s}\n", .{want});
        try testing.expect(std.mem.indexOf(u8, m, want) != null);
    }
    var dir = try tmp.dir.openDir("so/data/k=0", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    var seen: usize = 0;
    while (try it.next()) |e| {
        const in_file = try rows(a, &tmp, try std.fmt.allocPrint(a, "SELECT id, v FROM '$B/so/data/k=0/{s}'", .{e.name}), 1);
        if (std.mem.eql(u8, in_file, "id,v\n200,1\n")) continue;
        try testing.expectEqualStrings("id,v\n27,9\n21,7\n18,6\n15,5\n9,3\n6,2\n3,1\n0,\n12,\n24,\n", in_file);
        seen += 1;
    }
    try testing.expectEqual(@as(usize, 1), seen);
    try testing.expectEqualStrings("n,s\n39,150\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n, SUM(v) AS s FROM '$B/so/'"));
    try refusedWrite(a, &tmp, "LOAD INTO '$B/so/' WITH (sort_by = 'v sideways') AS SELECT 1 AS id, 0 AS k, 1 AS v;", "is no column or transform of one with an optional");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/so/' WITH (sort_by = 'nope') AS SELECT 1 AS id, 0 AS k, 1 AS v;", "`sort_by` names `nope`");
}

test "Iceberg row lineage: an UPDATE's and an UPSERT's rows keep their row ids in a version 3 table, a new row taking the next" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/ln/' WITH (format = 'iceberg', format_version = 3) AS SELECT range AS id, 'v' || range AS v FROM range(4);",
        "UPDATE '$B/ln/' SET v = upper(v) WHERE id = 2;",
        "LOAD INTO '$B/ln/' UPSERT ON (id) AS SELECT * FROM (VALUES (1, 'one'), (7, 'seven')) t(id, v);",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,v\n0,v0\n1,one\n2,V2\n3,v3\n7,seven\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/ln/' ORDER BY id"));
    var dir = try tmp.dir.openDir("ln/data", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    var found = std.array_list.Managed([]const u8).init(a);
    while (try it.next()) |e| {
        const r = try runIn(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS SELECT id, _row_id, _last_updated_sequence_number AS s FROM '$B/ln/data/{s}' ORDER BY id;", .{e.name}), 1);
        if (r.err == null) try found.append(r.out);
    }
    std.mem.sort([]const u8, found.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    try testing.expectEqualStrings("id,_row_id,s\n1,1,\n7,,\n|id,_row_id,s\n2,2,\n", try std.mem.join(a, "|", found.items));
    const m = try tmp.dir.readFileAlloc(a, "ln/metadata/v3.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, m, "\"next-row-id\":7") != null);
}

test "iceberg_optimize: a partition's small files and those with deletes rewritten, the delete files gone, the rows and row ids as they were" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/op/' WITH (format = 'iceberg', partition_by = 'k') AS SELECT range AS id, range % 2 AS k, 'v' || range AS v FROM range(6);",
        "LOAD INTO '$B/op/' AS SELECT range + 10 AS id, range % 2 AS k, 'w' || range AS v FROM range(4);",
        "DELETE FROM '$B/op/' WHERE id IN (2, 11);",
        "LOAD INTO '$B/op/' UPSERT ON (id, k) WITH (equality_deletes = true) AS SELECT * FROM (VALUES (4, 0, 'four'), (13, 1, 'thirteen')) t(id, k, v);",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    const want = try lanesAgree(a, &tmp, "SELECT * FROM '$B/op/' ORDER BY id");
    try testing.expect((try runIn(a, &tmp, "LET n = 1;\nEXPLAIN ANALYZE CALL iceberg_optimize('$B/op/');", 1)).err == null);
    try testing.expect(!exists(&tmp, "op/metadata/v5.metadata.json"));
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_optimize('$B/op/', 'k = 0');", 1)).err == null);
    try testing.expectEqualStrings(want, try lanesAgree(a, &tmp, "SELECT * FROM '$B/op/' ORDER BY id"));
    const m1 = try tmp.dir.readFileAlloc(a, "op/metadata/v5.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, m1, "\"operation\":\"replace\"") != null);
    try testing.expect(std.mem.indexOf(u8, m1, "\"total-data-files\":\"4\"") != null);
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_optimize('$B/op/');", 1)).err == null);
    try testing.expectEqualStrings(want, try lanesAgree(a, &tmp, "SELECT * FROM '$B/op/' ORDER BY id"));
    const m2 = try tmp.dir.readFileAlloc(a, "op/metadata/v6.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, m2, "\"total-data-files\":\"2\"") != null);
    try testing.expect(std.mem.indexOf(u8, m2, "\"total-delete-files\":\"0\"") != null);
    try testing.expect(std.mem.indexOf(u8, m2, "\"total-records\":\"8\"") != null);
    try testing.expect((try runIn(a, &tmp, "CALL iceberg_optimize('$B/op/');", 1)).err == null);
    try testing.expect(!exists(&tmp, "op/metadata/v7.metadata.json"));
    const h = (try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT snapshot_id FROM table_history('$B/op/') WHERE version = 2;", 1)).out;
    const sid = std.mem.trim(u8, h["snapshot_id\n".len..], "\n");
    try testing.expectEqualStrings("n\n10\n", try lanesAgree(a, &tmp, try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '$B/op/' WITH (snapshot_id = {s})", .{sid})));

    for ([_][]const u8{
        "LOAD INTO '$B/l3/' WITH (format = 'iceberg', format_version = 3) AS SELECT range AS id FROM range(4);",
        "LOAD INTO '$B/l3/' AS SELECT range + 4 AS id FROM range(2);",
        "UPDATE '$B/l3/' SET id = id * 10 WHERE id = 2;",
        "DELETE FROM '$B/l3/' WHERE id = 0;",
        "CALL iceberg_optimize('$B/l3/');",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id\n1\n3\n4\n5\n20\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/l3/' ORDER BY id"));
    const m3 = try tmp.dir.readFileAlloc(a, "l3/metadata/v5.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, m3, "\"total-data-files\":\"1\"") != null);
    try testing.expect(std.mem.indexOf(u8, m3, "\"total-delete-files\":\"0\"") != null);
    var dir = try tmp.dir.openDir("l3/data", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    var compacted: []const u8 = "";
    while (try it.next()) |e| {
        const r = try runIn(a, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS SELECT id, _row_id, _last_updated_sequence_number AS s FROM '$B/l3/data/{s}' ORDER BY id;", .{e.name}), 1);
        if (r.err == null and std.mem.count(u8, r.out, "\n") == 6) compacted = r.out;
    }
    try testing.expectEqualStrings("id,_row_id,s\n1,1,1\n3,3,1\n4,4,2\n5,5,2\n20,2,3\n", compacted);

    try refusedWrite(a, &tmp, "CALL iceberg_optimize('$B/op/', 'v = ''x''');", "may name only");
    try refusedWrite(a, &tmp, "CALL iceberg_optimize('$B/op/', 'k = ');", "is not an expression");
    try refusedWrite(a, &tmp, "CALL iceberg_optimize('$B/nothing/');", "holds no Iceberg table");
}

test "Iceberg UPSERT by equality deletes: the table not read, its keys' older rows deleted in their partition, the new rows kept" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/eq/' WITH (format = 'iceberg', partition_by = 'bucket(4, id)') AS SELECT range AS id, 'v' || range AS v FROM range(10);",
        "LOAD INTO '$B/eq/' UPSERT ON (id) WITH (equality_deletes = true) AS SELECT * FROM (VALUES (1, 'one'), (5, 'five'), (42, 'new')) t(id, v);",
        "LOAD INTO '$B/eq/' UPSERT ON (id) WITH (equality_deletes = true) AS SELECT * FROM (VALUES (1, 'ONE')) t(id, v);",
        "LOAD INTO '$B/eq3/' WITH (format = 'iceberg', format_version = 3, equality_deletes = true) UPSERT ON (id) AS SELECT range AS id, 'v' || range AS v FROM range(3);",
        "LOAD INTO '$B/eq3/' UPSERT ON (id) WITH (equality_deletes = true) AS SELECT 2 AS id, 'two' AS v;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,v\n0,v0\n1,ONE\n2,v2\n3,v3\n4,v4\n5,five\n6,v6\n7,v7\n8,v8\n9,v9\n42,new\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/eq/' ORDER BY id"));
    try testing.expectEqualStrings("id,v\n0,v0\n1,v1\n2,two\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/eq3/' ORDER BY id"));
    const m = try tmp.dir.readFileAlloc(a, "eq/metadata/v3.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, m, "\"total-equality-deletes\":\"4\"") != null);
    try testing.expect(std.mem.indexOf(u8, m, "\"total-delete-files\":\"4\"") != null);
    for ([_][]const u8{
        "LOAD INTO '$B/eqe/' WITH (format = 'iceberg', partition_by = 'k') AS SELECT range AS id, range % 2 AS k, 'v' || range AS v FROM range(6);",
        "LOAD INTO '$B/eqe/' WITH (partition_by = 'bucket(2, id)') AS SELECT range + 10 AS id, 0 AS k, 'w' || range AS v FROM range(2);",
        "LOAD INTO '$B/eqe/' UPSERT ON (id, k) WITH (equality_deletes = true) AS SELECT * FROM (VALUES (1, 1, 'one'), (10, 0, 'ten'), (99, 1, 'new')) t(id, k, v);",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expectEqualStrings("id,v\n0,v0\n1,one\n2,v2\n3,v3\n4,v4\n5,v5\n10,ten\n11,w1\n99,new\n", try lanesAgree(a, &tmp, "SELECT id, v FROM '$B/eqe/' ORDER BY id"));
    try refusedWrite(a, &tmp, "LOAD INTO '$B/eqe/' UPSERT ON (id) WITH (equality_deletes = true) AS SELECT 1 AS id, 1 AS k, 'x' AS v;", "has files partitioned by `k`");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/eq/' UPSERT ON (id) PARTIAL COLS (v) WITH (equality_deletes = true) AS SELECT 1 AS id, 'x' AS v;", "leave out `equality_deletes`");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/eq/' UPSERT ON (v) WITH (equality_deletes = true) AS SELECT 1 AS id, 'x' AS v;", "is not in the UPSERT's key");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/eq/' UPSERT ON (id) WITH (equality_deletes = true) AS SELECT * FROM (VALUES (3, 'a'), (3, 'b')) t(id, v);", "has a key more than once");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/eq/' WITH (equality_deletes = true) AS SELECT 3 AS id, 'a' AS v;", "this write is no UPSERT");
}

test "Iceberg write: what is refused, naming why" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try icebergTables(&tmp);
    try refusedWrite(a, &tmp, "LOAD INTO '$B/v3_dv/' AS SELECT 1 AS id, 'x' AS v, 2 AS extra;", "has no column `extra`");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/v1_simple/' AS SELECT 9 AS id, 'x' AS name;", "is Iceberg format version 1; basalt writes versions 2 and 3");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/none/' WITH (format = 'iceberg', partition_by = 'nope') AS SELECT 1 AS id;", "`partition_by` names `nope`");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/v3_dv/' WITH (partition_by = 'hour(v)') AS SELECT 1 AS id, 'x' AS v;", "`v` is string, which `hour` does not partition");
    try tmp.dir.rename("v2_types/metadata/v2.metadata.json", "v2_types/metadata/00002-a1b2.metadata.json");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/v2_types/' AS SELECT 3 AS id;", "write it through that catalog's connection");
}

test "Iceberg format_version: a table created at version 3, a version 2 one upgraded by a write, its older rows given row ids" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/v3/' WITH (format = 'iceberg', format_version = 3) AS SELECT range AS id FROM range(3);",
        "LOAD INTO '$B/up/' WITH (format = 'iceberg') AS SELECT range AS id FROM range(4);",
        "LOAD INTO '$B/up/' WITH (format_version = 3) AS SELECT 10 AS id;",
        "DELETE FROM '$B/up/' WHERE id = 1;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    const v3 = try tmp.dir.readFileAlloc(a, "v3/metadata/v1.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, v3, "\"format-version\":3") != null);
    try testing.expect(std.mem.indexOf(u8, v3, "\"next-row-id\":3") != null);
    const up = try tmp.dir.readFileAlloc(a, "up/metadata/v2.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, up, "\"format-version\":3") != null);
    try testing.expect(std.mem.indexOf(u8, up, "\"next-row-id\":5") != null);
    try testing.expect(std.mem.indexOf(u8, up, "\"added-rows\":5") != null);
    try testing.expect(exists(&tmp, "up/metadata/v3.metadata.json"));
    try testing.expectEqualStrings("id\n0\n2\n3\n10\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/up/' ORDER BY id"));
    try refusedWrite(a, &tmp, "LOAD INTO '$B/v3/' WITH (format_version = 2) AS SELECT 1 AS id;", "cannot take it back to");
    try refusedWrite(a, &tmp, "LOAD INTO '$B/v4/' WITH (format = 'iceberg', format_version = 4) AS SELECT 1 AS id;", "`format_version` is 2 or 3");
}

test "Iceberg table_properties: the metadata log kept to its maximum, the files it drops deleted when the table says so" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "LOAD INTO '$B/m/' WITH (format = 'iceberg', table_properties = 'write.metadata.previous-versions-max=2') AS SELECT 1 AS id;",
        "LOAD INTO '$B/m/' AS SELECT 2 AS id;",
        "LOAD INTO '$B/m/' AS SELECT 3 AS id;",
        "LOAD INTO '$B/m/' WITH (table_properties = 'write.metadata.delete-after-commit.enabled = true, owner=ops') AS SELECT 4 AS id;",
        "LOAD INTO '$B/m/' AS SELECT 5 AS id;",
    }) |q| {
        const r = try runIn(a, &tmp, q, 1);
        if (r.err != null) std.debug.print("statement failed: {s}\n", .{r.msg});
        try testing.expect(r.err == null);
    }
    try testing.expect(!exists(&tmp, "m/metadata/v1.metadata.json"));
    try testing.expect(!exists(&tmp, "m/metadata/v2.metadata.json"));
    for ([_][]const u8{ "m/metadata/v3.metadata.json", "m/metadata/v4.metadata.json", "m/metadata/v5.metadata.json" }) |f| try testing.expect(exists(&tmp, f));
    const last = try tmp.dir.readFileAlloc(a, "m/metadata/v5.metadata.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, last, "\"owner\":\"ops\"") != null);
    try testing.expect(std.mem.indexOf(u8, last, "v2.metadata.json") == null);
    try testing.expectEqualStrings("id\n1\n2\n3\n4\n5\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/m/' ORDER BY id"));
    try refusedWrite(a, &tmp, "LOAD INTO '$B/m/' WITH (table_properties = 'oops') AS SELECT 6 AS id;", "is no `key=value`");
}

/// A write `script` refuses, at check or at run, naming `want`.
fn refusedWrite(a: std.mem.Allocator, tmp: *std.testing.TmpDir, script: []const u8, want: []const u8) !void {
    const r = try runIn(a, tmp, script, 1);
    const msg = r.check_msg orelse (if (r.err != null) r.msg else "");
    if (std.mem.indexOf(u8, msg, want) == null) {
        std.debug.print("want `{s}` in `{s}`\n", .{ want, msg });
        return error.TestUnexpectedResult;
    }
}

/// The Iceberg fixture tables (`src/format/testdata/iceberg/`), each under its name.
fn icebergTables(tmp: *std.testing.TmpDir) !void {
    for (basalt.fixtures.iceberg_tables) |f| try put(tmp, f[0], f[1]);
}

/// The fixture table `name` (`src/format/testdata/delta/`) written under `name/`.
fn golden(tmp: *std.testing.TmpDir, name: []const u8) !void {
    for (basalt.fixtures.delta_tables) |f| {
        if (f[0].len > name.len and std.mem.startsWith(u8, f[0], name) and f[0][name.len] == '/') try put(tmp, f[0], f[1]);
    }
}

/// `query`'s rows on one lane and on four, which must agree.
fn lanesAgree(a: std.mem.Allocator, tmp: *std.testing.TmpDir, query: []const u8) ![]const u8 {
    const one = try rows(a, tmp, query, 1);
    const four = try rows(a, tmp, query, 4);
    try testing.expectEqualStrings(one, four);
    return one;
}

test "Delta deletion vectors: Spark's tables read without their deleted rows, on one lane or four" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "table-with-dv-small", "dat-deletion_vectors", "log-replay-dv-key-cases" }) |t| try golden(&tmp, t);

    try testing.expectEqualStrings("value\n1\n2\n3\n4\n5\n6\n7\n8\n", try lanesAgree(a, &tmp, "SELECT value FROM '$B/table-with-dv-small/' ORDER BY value"));
    try testing.expectEqualStrings("n\n8\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/table-with-dv-small/'"));
    try testing.expectEqualStrings("n\n10\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/table-with-dv-small/' WITH (version = 0)", 1));
    try testing.expectEqualStrings("letter,int,date\nb,228,1978-12-01\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/dat-deletion_vectors/'"));
    try testing.expectEqualStrings("n,s\n47,1204\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/log-replay-dv-key-cases/'"));
    try testing.expectEqualStrings("n,s\n49,1225\n", try rows(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/log-replay-dv-key-cases/' WITH (version = 1)", 1));
    try testing.expectEqualStrings("id\n1\n2\n3\n", try rows(a, &tmp, "SELECT id FROM '$B/log-replay-dv-key-cases/' WHERE id < 4 ORDER BY id", 1));
    try testing.expectEqualStrings("id\n6\n8\n9\n13\n15\n", try rows(a, &tmp, "SELECT id FROM '$B/log-replay-dv-key-cases/' WHERE id >= 6 AND id <= 15 AND (id < 10 OR id > 12) ORDER BY id", 1));
}

test "delta_optimize on Spark's table with a deletion vector rewrites its file without the deleted rows, as an OPTIMIZE that changes no data" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try golden(&tmp, "table-with-dv-small");
    const r = try runIn(a, &tmp, "CALL delta_optimize('$B/table-with-dv-small/');", 1);
    try testing.expect(r.err == null);
    const v2 = try tmp.dir.readFileAlloc(a, "table-with-dv-small/_delta_log/00000000000000000002.json", 1 << 16);
    try testing.expect(std.mem.indexOf(u8, v2, "\"operation\":\"OPTIMIZE\"") != null);
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, v2, "{\"add\":"));
    try testing.expectEqual(@as(usize, 1), std.mem.count(u8, v2, "{\"remove\":"));
    try testing.expect(std.mem.indexOf(u8, v2, "\"dataChange\":true") == null);
    const add_at = std.mem.indexOf(u8, v2, "{\"add\":").?;
    const add_line = v2[add_at .. add_at + std.mem.indexOfScalar(u8, v2[add_at..], '\n').?];
    try testing.expect(std.mem.indexOf(u8, add_line, "deletionVector") == null);
    try testing.expectEqualStrings("value\n1\n2\n3\n4\n5\n6\n7\n8\n", try lanesAgree(a, &tmp, "SELECT value FROM '$B/table-with-dv-small/' ORDER BY value"));
    try testing.expectEqualStrings("n\n10\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/table-with-dv-small/' WITH (version = 0)", 1));
    const again = try runIn(a, &tmp, "CALL delta_optimize('$B/table-with-dv-small/');", 1);
    try testing.expect(again.err == null);
    if (tmp.dir.access("table-with-dv-small/_delta_log/00000000000000000003.json", .{})) |_| return error.TestUnexpectedResult else |_| {}
}

test "Delta column mapping writes: Spark's tables by name and by id take appends, upserts and new columns, written under physical names" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try golden(&tmp, "dat-column_mapping");
    try golden(&tmp, "table-with-columnmapping-mode-id");
    try golden(&tmp, "dv-with-columnmapping");
    const ok = struct {
        fn run(al: std.mem.Allocator, t: *std.testing.TmpDir, script: []const u8) !void {
            const r = try runIn(al, t, script, 1);
            if (r.check_msg) |m| std.debug.print("check: {s}\n", .{m});
            if (r.err) |e| {
                std.debug.print("run: {s}\n", .{r.msg});
                return e;
            }
        }
    };

    try ok.run(a, &tmp, "LOAD INTO '$B/dat-column_mapping/' AS SELECT 'z' AS letter, 999 AS new_int, CAST('2026-01-01' AS DATE) AS date;");
    try ok.run(a, &tmp, "LOAD INTO '$B/dat-column_mapping/' UPSERT ON (new_int) AS SELECT 'y' AS letter, 999 AS new_int, CAST('2026-01-02' AS DATE) AS date;");
    try ok.run(a, &tmp, "LOAD INTO '$B/dat-column_mapping/' WITH (merge_schema = true) AS SELECT 'w' AS letter, 7 AS new_int, CAST('2026-01-03' AS DATE) AS date, 1.5 AS extra;");
    try testing.expectEqualStrings("letter,new_int,date,extra\nw,7,2026-01-03,1.5\ny,999,2026-01-02,\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/dat-column_mapping/' WHERE new_int > 900 OR extra IS NOT NULL ORDER BY letter"));
    try testing.expectEqualStrings("n\n12\n", try rows(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/dat-column_mapping/'", 1));
    const v3 = try tmp.dir.readFileAlloc(a, "dat-column_mapping/_delta_log/00000000000000000006.json", 1 << 16);
    try testing.expect(std.mem.indexOf(u8, v3, "\"delta.columnMapping.maxColumnId\":\"4\"") != null);
    try testing.expect(std.mem.indexOf(u8, v3, "\\\"name\\\":\\\"extra\\\",\\\"type\\\":\\\"decimal(2,1)\\\",\\\"nullable\\\":true,\\\"metadata\\\":{\\\"delta.columnMapping.id\\\":4,\\\"delta.columnMapping.physicalName\\\":\\\"col-") != null);
    try testing.expect(std.mem.indexOf(u8, v3, "\\\"minValues\\\":{\\\"col-4ef4d1f5-5d3c-4aad-b4db-405ac3f186e6\\\":\\\"w\\\"") != null);

    try ok.run(a, &tmp, "LOAD INTO '$B/table-with-columnmapping-mode-id/' AS SELECT * FROM '$B/table-with-columnmapping-mode-id/' WHERE ByteType = 4;");
    try ok.run(a, &tmp, "LOAD INTO '$B/table-with-columnmapping-mode-id/' WITH (merge_schema = true) AS SELECT *, 'new' AS extra FROM '$B/table-with-columnmapping-mode-id/' WHERE ByteType = 1;");
    try testing.expectEqualStrings(
        "ByteType,s,m,extra\n1,\"{\"\"aa\"\":[1,2],\"\"ab\"\":{\"\"[1,2]\"\":{\"\"aca\"\":3}}}\",\"{\"\"2\"\":{\"\"ab\"\":20}}\",\n1,\"{\"\"aa\"\":[1,2],\"\"ab\"\":{\"\"[1,2]\"\":{\"\"aca\"\":3}}}\",\"{\"\"2\"\":{\"\"ab\"\":20}}\",new\n4,\"{\"\"aa\"\":[4,5],\"\"ab\"\":{\"\"[4,5]\"\":{\"\"aca\"\":6}}}\",\"{\"\"5\"\":{\"\"ab\"\":80}}\",\n4,\"{\"\"aa\"\":[4,5],\"\"ab\"\":{\"\"[4,5]\"\":{\"\"aca\"\":6}}}\",\"{\"\"5\"\":{\"\"ab\"\":80}}\",\n",
        try lanesAgree(a, &tmp, "SELECT ByteType, struct_of_arrays_maps_of_structs AS s, map_of_rows AS m, extra FROM '$B/table-with-columnmapping-mode-id/' WHERE ByteType IN (1, 4) ORDER BY ByteType, extra NULLS FIRST"),
    );
    try testing.expect(std.mem.indexOf(u8, try tmp.dir.readFileAlloc(a, "table-with-columnmapping-mode-id/_delta_log/00000000000000000002.json", 1 << 20), "\"delta.columnMapping.maxColumnId\":\"31\"") != null);

    try ok.run(a, &tmp, "LOAD INTO '$B/dv-with-columnmapping/' AS SELECT 9 AS part, 900 AS col1, 'x' AS col2;");
    try ok.run(a, &tmp, "LOAD INTO '$B/dv-with-columnmapping/' UPSERT ON (col1) AS SELECT part, col1, 'up' AS col2 FROM '$B/dv-with-columnmapping/' WHERE col1 = 36;");
    try testing.expectEqualStrings("n,u,p9\n36,1,6\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n, COUNT_IF(col2 = 'up') AS u, COUNT_IF(part = 9) AS p9 FROM '$B/dv-with-columnmapping/'"));
    var dir = try tmp.dir.openDir("dv-with-columnmapping", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    while (try it.next()) |e| if (e.kind == .directory and !std.mem.startsWith(u8, e.name, "_")) try testing.expect(std.mem.startsWith(u8, e.name, "col-"));
}

test "Delta deletion vectors with column mapping, partitions and a Spark checkpoint" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try golden(&tmp, "dv-with-columnmapping");
    try testing.expectEqualStrings(
        \\part,c,lo,hi,s
        \\0,2,30,40,foo0
        \\1,5,1,41,foo1
        \\2,2,32,42,foo2
        \\3,5,3,43,foo3
        \\4,2,34,44,foo4
        \\5,5,5,45,foo0
        \\6,2,36,46,foo1
        \\7,5,7,47,foo2
        \\8,2,38,48,foo3
        \\9,5,9,49,foo4
        \\
    , try lanesAgree(a, &tmp, "SELECT part, COUNT(*) AS c, MIN(col1) AS lo, MAX(col1) AS hi, MIN(col2) AS s FROM '$B/dv-with-columnmapping/' GROUP BY part ORDER BY part"));
    try testing.expectEqualStrings("n,s\n35,1015\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n, SUM(col1) AS s FROM '$B/dv-with-columnmapping/'"));
    try testing.expectEqualStrings("col1,col2\n3,foo3\n13,foo3\n23,foo3\n33,foo3\n43,foo3\n", try rows(a, &tmp, "SELECT col1, col2 FROM '$B/dv-with-columnmapping/' WHERE part = 3 ORDER BY col1", 1));
}

test "Delta column mapping: a renamed column reads under its new name, by physical name and by field id, nested names too" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try golden(&tmp, "dat-column_mapping");
    try golden(&tmp, "table-with-columnmapping-mode-id");
    try testing.expectEqualStrings(
        \\letter,new_int,date
        \\a,25,2017-05-01
        \\a,25,2017-05-01
        \\a,95,1983-04-01
        \\a,95,1983-04-01
        \\a,604,1997-01-01
        \\a,604,1997-01-01
        \\a,692,2017-09-01
        \\a,692,2017-09-01
        \\b,228,1978-12-01
        \\b,228,1978-12-01
        \\
    , try lanesAgree(a, &tmp, "SELECT * FROM '$B/dat-column_mapping/' ORDER BY letter, new_int"));
    try testing.expectEqualStrings("letter,int\nb,228\n", try rows(a, &tmp, "SELECT letter, int FROM '$B/dat-column_mapping/' WITH (version = 1) WHERE letter = 'b'", 1));
    try testing.expectEqualStrings("new_int\n604\n604\n692\n692\n", try rows(a, &tmp, "SELECT new_int FROM '$B/dat-column_mapping/' WHERE new_int > 600 ORDER BY new_int", 1));

    const q = "SELECT ByteType, IntegerType, decimal, StringType, DateType, TimestampType, nested_struct.ac.aca AS \"nested_struct.ac.aca\", array_of_map_of_arrays, array_of_structs, struct_of_arrays_maps_of_structs.ab AS \"struct_of_arrays_maps_of_structs.ab\", map_of_rows, map_of_maps FROM '$B/table-with-columnmapping-mode-id/' ORDER BY IntegerType";
    const by_id = try lanesAgree(a, &tmp, q);
    try testing.expectEqualStrings(
        \\ByteType,IntegerType,decimal,StringType,DateType,TimestampType,nested_struct.ac.aca,array_of_map_of_arrays,array_of_structs,struct_of_arrays_maps_of_structs.ab,map_of_rows,map_of_maps
        \\0,0,0.00,0,2021-11-18,1970-01-01 00:00:00,0,"[{""0"":[2,3],""1"":[4,5]}]","[{""ab"":0},{""ab"":0}]","{""[0,1]"":{""aca"":2}}","{""1"":{""ab"":0}}","{""0"":{""0"":0},""1"":{""2"":0}}"
        \\1,1,1.00,1,2021-11-18,1970-01-01 00:00:00.001000,1,"[{""1"":[2,3],""2"":[4,5]}]","[{""ab"":1},{""ab"":1}]","{""[1,2]"":{""aca"":3}}","{""2"":{""ab"":20}}","{""1"":{""1"":1},""2"":{""3"":1}}"
        \\2,2,2.00,2,2021-11-18,1970-01-01 00:00:00.002000,2,"[{""2"":[2,3],""3"":[4,5]}]","[{""ab"":2},{""ab"":2}]","{""[2,3]"":{""aca"":4}}","{""3"":{""ab"":40}}","{""2"":{""2"":2},""3"":{""4"":2}}"
        \\3,3,3.00,3,2021-11-18,1970-01-01 00:00:00.003000,3,"[{""3"":[2,3],""4"":[4,5]}]","[{""ab"":3},{""ab"":3}]","{""[3,4]"":{""aca"":5}}","{""4"":{""ab"":60}}","{""3"":{""3"":3},""4"":{""5"":3}}"
        \\4,4,4.00,4,2021-11-18,1970-01-01 00:00:00.004000,4,"[{""4"":[2,3],""5"":[4,5]}]","[{""ab"":4},{""ab"":4}]","{""[4,5]"":{""aca"":6}}","{""5"":{""ab"":80}}","{""4"":{""4"":4},""5"":{""6"":4}}"
        \\,,,,,,,,,,,
        \\
    , by_id);
    const log = "table-with-columnmapping-mode-id/_delta_log/00000000000000000000.json";
    const text = try tmp.dir.readFileAlloc(a, log, 1 << 20);
    try put(&tmp, log, try std.mem.replaceOwned(u8, a, text, "\"delta.columnMapping.mode\":\"id\"", "\"delta.columnMapping.mode\":\"name\""));
    try testing.expectEqualStrings(by_id, try rows(a, &tmp, q, 1));
}

/// A deletion vector file deleting the rows of `runs` (first and last row, both
/// below 65536), framed as Spark writes one at offset 1, under `magic` and file
/// format `version`; `size` is set to its bitmap's size, `card` to its rows.
fn dvFile(a: std.mem.Allocator, runs: []const [2]u16, magic: u32, version: u8, size: *usize, card: *usize) ![]const u8 {
    var body = std.array_list.Managed(u8).init(a);
    const w = struct {
        fn int(l: *std.array_list.Managed(u8), comptime T: type, v: T, e: std.builtin.Endian) !void {
            var x: [@sizeOf(T)]u8 = undefined;
            std.mem.writeInt(T, &x, v, e);
            try l.appendSlice(&x);
        }
    }.int;
    var n: usize = 0;
    for (runs) |r| n += r[1] - r[0] + 1;
    try w(&body, u32, magic, .little);
    try w(&body, u64, 1, .little);
    try w(&body, u32, 0, .little);
    try w(&body, u32, 12347, .little);
    try body.append(1);
    try w(&body, u16, 0, .little);
    try w(&body, u16, @intCast(n - 1), .little);
    try w(&body, u16, @intCast(runs.len), .little);
    for (runs) |r| {
        try w(&body, u16, r[0], .little);
        try w(&body, u16, r[1] - r[0], .little);
    }
    var out = std.array_list.Managed(u8).init(a);
    try out.append(version);
    try w(&out, u32, @intCast(body.items.len), .big);
    try out.appendSlice(body.items);
    try w(&out, u32, std.hash.Crc32.hash(body.items), .big);
    size.* = body.items.len;
    card.* = n;
    return out.items;
}

const dv_protocol = "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"deletionVectors\"],\"writerFeatures\":[\"deletionVectors\"]}}";
const dv_uuid = "vBn[lx{q8@P<9BNH/isA";
const dv_name = "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";

fn addDv(a: std.mem.Allocator, path: []const u8, dv: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"add\":{{\"path\":\"{s}\",\"partitionValues\":{{}},\"dataChange\":true,\"deletionVector\":{s}}}}}", .{ path, dv });
}

fn removeDv(a: std.mem.Allocator, path: []const u8, dv: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"remove\":{{\"path\":\"{s}\",\"dataChange\":true,\"deletionVector\":{s}}}}}", .{ path, dv });
}

test "a deletion vector over three row groups: one deleted whole, pruning, LIMIT and lanes keep each row's file-wide position" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try put(&tmp, "d/rg2.parquet", basalt.fixtures.rg2_parquet);
    var size: usize = 0;
    var card: usize = 0;
    try put(&tmp, "d/" ++ dv_name, try dvFile(a, &.{ .{ 0, 2048 }, .{ 2053, 2053 }, .{ 2148, 2148 }, .{ 4500, 4500 }, .{ 4999, 4999 } }, 1681511377, 1, &size, &card));
    const dv = try std.fmt.allocPrint(a, "{{\"storageType\":\"u\",\"pathOrInlineDv\":\"{s}\",\"offset\":1,\"sizeInBytes\":{d},\"cardinality\":{d}}}", .{ dv_uuid, size, card });
    const fields = try std.mem.join(a, ",", &.{ try field(a, "id", "integer"), try field(a, "f", "double"), try field(a, "g", "integer") });
    try commit(a, &tmp, "d", 0, &.{ dv_protocol, try meta(a, fields, "[]", "{}"), try addDv(a, "rg2.parquet", dv) });

    try testing.expectEqualStrings("n,s\n2947,10388571\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/d/'"));
    const four = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT g, COUNT(*) AS n FROM '$B/d/' GROUP BY g ORDER BY g;", 4);
    try testing.expect(four.err == null);
    try testing.expect(four.summary.threads > 1);
    try testing.expectEqualStrings(try rows(a, &tmp, "SELECT g, COUNT(*) AS n FROM '$B/d/' GROUP BY g ORDER BY g", 1), four.out);

    const pruned = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/d/' WHERE id > 4096;", 1);
    try testing.expect(pruned.err == null);
    try testing.expectEqualStrings("n,s\n902,4102343\n", pruned.out);
    try testing.expectEqual(@as(u64, 2), pruned.summary.pushdown.row_groups_skipped);
    for ([_][]const u8{ "id > CAST('4096' AS INT)", "4000 + 96 < id", "id > $lo" }) |where| {
        const folded = try runIn(a, &tmp, try std.fmt.allocPrint(a, "LET lo = CAST('4096' AS DECIMAL(10,0)); LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/d/' WHERE {s};", .{where}), 1);
        try testing.expect(folded.err == null);
        try testing.expectEqualStrings("n,s\n902,4102343\n", folded.out);
        try testing.expectEqual(@as(u64, 2), folded.summary.pushdown.row_groups_skipped);
    }
    try testing.expectEqualStrings("n\n3\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/d/' WHERE id <= 2052"));
    try testing.expectEqualStrings("id\n2050\n2051\n2052\n", try rows(a, &tmp, "SELECT id FROM '$B/d/' LIMIT 3", 1));
    try testing.expectEqualStrings("id\n2050\n2051\n2052\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/d/' ORDER BY id LIMIT 3"));
    try testing.expectEqualStrings("id\n4997\n4998\n4999\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/d/' WHERE id > 4996 ORDER BY id"));

    var lines = std.array_list.Managed([]const u8).init(a);
    try lines.appendSlice(&.{ dv_protocol, try meta(a, fields, "[]", "{}") });
    try put(&tmp, "m/" ++ dv_name, try tmp.dir.readFileAlloc(a, "d/" ++ dv_name, 1 << 20));
    for (0..20) |i| {
        const f = try std.fmt.allocPrint(a, "f{d:0>2}.parquet", .{i});
        try put(&tmp, try std.fmt.allocPrint(a, "m/{s}", .{f}), basalt.fixtures.rg2_parquet);
        try lines.append(try addDv(a, f, dv));
    }
    try commit(a, &tmp, "m", 0, lines.items);
    const by_file = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/m/';", 2);
    try testing.expect(by_file.err == null);
    try testing.expect(by_file.summary.threads > 1);
    try testing.expectEqualStrings("n,s\n58940,207771420\n", by_file.out);

    const inline_dv = "{\"storageType\":\"i\",\"pathOrInlineDv\":\"^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L\",\"sizeInBytes\":44,\"cardinality\":6}";
    try commit(a, &tmp, "d", 1, &.{ try removeDv(a, "rg2.parquet", dv), try addDv(a, "rg2.parquet", inline_dv) });
    try testing.expectEqualStrings("n,s\n4994,12502422\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/d/'"));

    const base = try tmp.dir.realpathAlloc(a, ".");
    try put(&tmp, "dvs/x y.bin", try dvFile(a, &.{.{ 1, 4998 }}, 1681511377, 1, &size, &card));
    const abs = try std.fmt.allocPrint(a, "{{\"storageType\":\"p\",\"pathOrInlineDv\":\"file://{s}/dvs/x%20y.bin\",\"offset\":1,\"sizeInBytes\":{d},\"cardinality\":{d}}}", .{ base, size, card });
    try commit(a, &tmp, "d", 2, &.{ try removeDv(a, "rg2.parquet", inline_dv), try addDv(a, "rg2.parquet", abs) });
    try testing.expectEqualStrings("id\n1\n5000\n", try lanesAgree(a, &tmp, "SELECT id FROM '$B/d/' ORDER BY id"));
}

test "deletion vectors basalt does not read are refused: storage `r`, the native format, another file version" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try put(&tmp, "d/rg2.parquet", basalt.fixtures.rg2_parquet);
    const fields = try std.mem.join(a, ",", &.{ try field(a, "id", "integer"), try field(a, "f", "double"), try field(a, "g", "integer") });
    var size: usize = 0;
    var card: usize = 0;
    for ([_]struct { u32, u8, []const u8 }{
        .{ 1681511376, 1, "is in the native RoaringBitmapArray format, not the portable one the Delta protocol specifies" },
        .{ 1681511377, 2, "is format version 2; basalt reads version 1" },
    }) |c| {
        try put(&tmp, "d/" ++ dv_name, try dvFile(a, &.{.{ 3, 4 }}, c[0], c[1], &size, &card));
        const dv = try std.fmt.allocPrint(a, "{{\"storageType\":\"u\",\"pathOrInlineDv\":\"{s}\",\"offset\":1,\"sizeInBytes\":{d},\"cardinality\":{d}}}", .{ dv_uuid, size, card });
        try commit(a, &tmp, "d", 0, &.{ dv_protocol, try meta(a, fields, "[]", "{}"), try addDv(a, "rg2.parquet", dv) });
        try refused(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/d/'", c[2], true);
    }
    try commit(a, &tmp, "d", 0, &.{ dv_protocol, try meta(a, fields, "[]", "{}"), try addDv(a, "rg2.parquet", "{\"storageType\":\"r\",\"pathOrInlineDv\":\"dv/x.bin\",\"offset\":1,\"sizeInBytes\":36,\"cardinality\":2}") });
    try refused(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/d/'", "has file `rg2.parquet` whose deletion vector is stored as `r`", false);
}

/// A field with column mapping metadata: its physical name and field id.
fn mfield(a: std.mem.Allocator, name: []const u8, ty: []const u8, phys: []const u8, id: u32) ![]const u8 {
    return std.fmt.allocPrint(a, "{{\"name\":\"{s}\",\"type\":\"{s}\",\"nullable\":true,\"metadata\":{{\"delta.columnMapping.id\":{d},\"delta.columnMapping.physicalName\":\"{s}\"}}}}", .{ name, ty, id, phys });
}

test "Delta column mapping by name: a rename keeps its data, a dropped column re-added under its old name stays NULL in old files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try dataFile(a, &tmp, "cm/f0.parquet", "a,b\n1,old\n", "CAST(a AS INT) AS a, b");
    try dataFile(a, &tmp, "cm/f1.parquet", "a,b\n2,new\n", "CAST(a AS INT) AS a, b AS \"col-new\"");
    try commit(a, &tmp, "cm", 0, &.{ protocol1, try meta(a, try std.mem.join(a, ",", &.{ try field(a, "a", "long"), try field(a, "b", "string") }), "[]", "{}"), try add(a, "f0.parquet", "{}") });
    const mapped = try std.mem.join(a, ",", &.{ try mfield(a, "x", "long", "a", 1), try mfield(a, "b", "string", "col-new", 3), try mfield(a, "z", "string", "col-z", 4) });
    try commit(a, &tmp, "cm", 1, &.{ "{\"protocol\":{\"minReaderVersion\":2,\"minWriterVersion\":5}}", try meta(a, mapped, "[]", "{\"delta.columnMapping.mode\":\"name\"}"), try add(a, "f1.parquet", "{}") });

    try testing.expectEqualStrings("x,b,z\n1,,\n2,new,\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/cm/' ORDER BY x"));
    try testing.expectEqualStrings("x\n2\n", try rows(a, &tmp, "SELECT x FROM '$B/cm/' WHERE b = 'new'", 1));
    try testing.expectEqualStrings("a,b\n1,old\n", try rows(a, &tmp, "SELECT * FROM '$B/cm/' WITH (version = 0)", 1));

    try commit(a, &tmp, "cm", 2, &.{try meta(a, mapped, "[]", "{\"delta.columnMapping.mode\":\"id\"}")});
    try refused(a, &tmp, "SELECT * FROM '$B/cm/'", "could not read its file `f0.parquet` (it carries no Parquet field ids", true);
    try commit(a, &tmp, "cm", 2, &.{try meta(a, mapped, "[]", "{\"delta.columnMapping.mode\":\"name\"}")});

    const w = try runIn(a, &tmp, "LOAD INTO '$B/cm/' APPEND AS SELECT 3 AS x, 'w' AS b, 'z' AS z;", 1);
    try testing.expect(w.err == null);
    try testing.expectEqualStrings("x,b,z\n1,,\n2,new,\n3,w,z\n", try lanesAgree(a, &tmp, "SELECT * FROM '$B/cm/' ORDER BY x"));
}

test "an UPSERT into a table with deletion vectors rewrites a file without its deleted rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try golden(&tmp, "table-with-dv-small");
    try put(&tmp, "u.csv", "v\n0\n5\n");
    const r = try runIn(a, &tmp, "LOAD INTO '$B/table-with-dv-small/' UPSERT ON (value) AS SELECT CAST(v AS INT) AS value FROM '$B/u.csv';", 1);
    if (r.err != null) std.debug.print("upsert: {s}\n", .{r.msg});
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("value\n0\n1\n2\n3\n4\n5\n6\n7\n8\n", try rows(a, &tmp, "SELECT value FROM '$B/table-with-dv-small/' ORDER BY value", 1));
    const log = try tmp.dir.readFileAlloc(a, "table-with-dv-small/_delta_log/00000000000000000002.json", 1 << 20);
    try testing.expect(std.mem.indexOf(u8, log, "\"remove\":{\"path\":\"part-00000-fae5310a-a37d-4e51-827b-c3d5516560ca-c000.snappy.parquet\"") != null);
    try testing.expect(std.mem.indexOf(u8, log, "\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"vBn[lx{q8@P<9BNH/isA\"") != null);
}

test "Delta column mapping: files are skipped by statistics keyed by physical name" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try golden(&tmp, "dat-column_mapping");
    try tmp.dir.deleteFile("dat-column_mapping/part-00000-f94de347-a288-43fe-9ea3-257ef31d0382-c000.snappy.parquet");
    try tmp.dir.deleteFile("dat-column_mapping/part-00000-fc640cb1-6ec2-4d05-9f23-0959e2dfd6b3-c000.snappy.parquet");
    try testing.expectEqualStrings("n\n0\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/dat-column_mapping/' WHERE new_int > 692"));
    try testing.expectEqualStrings("n\n0\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/dat-column_mapping/' WHERE letter = 'z' AND date >= '1970-01-01'"));
    try testing.expectEqualStrings("n\n0\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/dat-column_mapping/' WHERE 690 + 2 < new_int"));
    try testing.expectEqualStrings("n\n0\n", try lanesAgree(a, &tmp, "SELECT COUNT(*) AS n FROM '$B/dat-column_mapping/' WHERE date > CAST('2017-09-01' AS DATE)"));
    const r = try runIn(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/dat-column_mapping/' WHERE new_int = 25;", 1);
    try testing.expect(r.err != null and std.mem.indexOf(u8, r.msg, "could not read its file") != null);
}

test "Delta column mapping: a struct field dropped inside a list element or a map value is neither read nor shown" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try put(&tmp, "n/old.parquet", basalt.fixtures.mapped_nested_parquet);
    const y = "{\"name\":\"y\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":ID,\"delta.columnMapping.physicalName\":\"col-y\"}}";
    const l = try std.fmt.allocPrint(a, "{{\"name\":\"l\",\"type\":{{\"type\":\"array\",\"elementType\":{{\"type\":\"struct\",\"fields\":[{s}]}},\"containsNull\":true}},\"nullable\":true,\"metadata\":{{\"delta.columnMapping.id\":2,\"delta.columnMapping.physicalName\":\"col-l\"}}}}", .{try std.mem.replaceOwned(u8, a, y, "ID", "3")});
    const m = try std.fmt.allocPrint(a, "{{\"name\":\"m\",\"type\":{{\"type\":\"map\",\"keyType\":\"integer\",\"valueType\":{{\"type\":\"struct\",\"fields\":[{s}]}},\"valueContainsNull\":true}},\"nullable\":true,\"metadata\":{{\"delta.columnMapping.id\":5,\"delta.columnMapping.physicalName\":\"col-m\"}}}}", .{try std.mem.replaceOwned(u8, a, y, "ID", "6")});
    const fields = try std.mem.join(a, ",", &.{ try mfield(a, "a", "long", "col-a", 1), l, m });
    for ([_][]const u8{ "name", "id" }) |mode| {
        try commit(a, &tmp, "n", 0, &.{ "{\"protocol\":{\"minReaderVersion\":2,\"minWriterVersion\":5}}", try meta(a, fields, "[]", try std.fmt.allocPrint(a, "{{\"delta.columnMapping.mode\":\"{s}\"}}", .{mode})), try add(a, "old.parquet", "{}") });
        try testing.expectEqualStrings("a,l,m\n1,\"[{\"\"y\"\":10},{\"\"y\"\":11}]\",\"{\"\"7\"\":{\"\"y\"\":30}}\"\n", try rows(a, &tmp, "SELECT * FROM '$B/n/'", 1));
    }
}

/// `script` (its `$B` the tmp dir) run on `threads` lanes without a separate
/// `check`, and the Delta logs it replayed, `check`'s included; `out.csv` read back.
fn replayed(a: std.mem.Allocator, tmp: *std.testing.TmpDir, tmpl: []const u8, threads: usize) !struct { n: u64, out: []const u8 } {
    const base = try tmp.dir.realpathAlloc(a, ".");
    const script = try std.mem.replaceOwned(u8, a, tmpl, "$B", base);
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, script, &pd);
    var rdiag: Diag = .{};
    tmp.dir.deleteFile("out.csv") catch {};
    const before = basalt.lake.replays();
    _ = run(testing.allocator, prog, .{ .threads = threads, .log = .{ .quiet = true } }, &rdiag) catch |e| {
        std.debug.print("run failed: {s}\n", .{rdiag.msg});
        return e;
    };
    return .{ .n = basalt.lake.replays() - before, .out = tmp.dir.readFileAlloc(a, "out.csv", 1 << 20) catch "" };
}

test "a statement replays a Delta log once: check's snapshot is the read's, a self-join and lanes share it, a write makes the next read replay" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try basicTable(a, &tmp);

    for ([_]usize{ 1, 4 }) |threads| {
        const r = try replayed(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT * FROM '$B/t/' ORDER BY id;", threads);
        try testing.expectEqual(@as(u64, 1), r.n);
        try testing.expectEqualStrings("id,name\n3,cy\n4,dee\n5,eve\n", r.out);
    }
    try testing.expectEqual(@as(u64, 1), (try replayed(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT name FROM '$B/t/' WHERE id = 4;", 1)).n);
    const join = try replayed(a, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/t/' x JOIN '$B/t/' y ON x.id = y.id;", 1);
    try testing.expectEqual(@as(u64, 1), join.n);
    try testing.expectEqualStrings("n\n3\n", join.out);
    try testing.expectEqual(@as(u64, 2), (try replayed(a, &tmp, "LOAD INTO '$B/out2.csv' AS SELECT * FROM '$B/t/'; LOAD INTO '$B/out.csv' AS SELECT * FROM '$B/t/';", 1)).n);

    try tmp.dir.writeFile(.{ .sub_path = "w.csv", .data = "id,name\n1,ann\n2,bob\n" });
    _ = try replayed(a, &tmp, "LOAD INTO '$B/w/' WITH (format = 'delta') AS SELECT id, name FROM '$B/w.csv';", 1);
    const after = try replayed(a, &tmp, "LOAD INTO '$B/./w/' APPEND AS SELECT id + 10 AS id, name FROM '$B/w.csv'; LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/w/';", 1);
    try testing.expectEqualStrings("n\n4\n", after.out);
}
