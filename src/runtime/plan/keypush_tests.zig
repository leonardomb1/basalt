//! Key pushdown end to end, through `run`: the SQL a join's taking side sends to a
//! PostgreSQL server (the in-process fake of `testing/postgres_fake.zig`, which records
//! every query), and the row groups a Parquet side skips.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const FakePg = @import("../../testing/postgres_fake.zig").FakePg;
const Table = @import("../../testing/postgres_fake.zig").Table;
const column = @import("../../exec/column.zig");
const env_mod = @import("../env.zig");
const obs = @import("../../exec/obs.zig");
const parser = @import("../../lang/sql_parser.zig");
const pqwrite = @import("../../format/parquet/write.zig");
const run = @import("../run.zig").run;
const types = @import("../../lang/types.zig");

const testing = std.testing;

const item_rows = [_][]const ?[]const u8{
    &.{ "1", " A1 ", "alpha", "x" },
    &.{ "2", "B2", "beta", "y" },
    &.{ "3", "C3 ", "gamma", "z" },
};
const tables = [_]Table{.{
    .name = "items",
    .cols = &.{ .{ .name = "id", .oid = 20 }, .{ .name = "code" }, .{ .name = "name" }, .{ .name = "extra" } },
    .rows = &item_rows,
}};

const Ran = struct {
    err: ?anyerror,
    diag: env_mod.Diag,
    out: []const u8,
    summary: obs.Summary,
};

/// Runs `body` (its `$B` the tmp dir) as `LOAD INTO '$B/out.csv' AS <body>`, after
/// a `CREATE CONNECTION pg` to the fake server on `srv_port`.
fn runPg(a: std.mem.Allocator, tmp: *std.testing.TmpDir, srv_port: u16, body: []const u8, threads: usize) !Ran {
    const base = try tmp.dir.realpathAlloc(a, ".");
    const conn = try msgfmt.allocPrint(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');\n", .{srv_port});
    const q = try std.mem.replaceOwned(u8, a, body, "$B", base);
    const script = try msgfmt.allocPrint(a, "{s}LOAD INTO '{s}/out.csv' AS {s};", .{ conn, base, q });
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, script, &pd);
    var ran = Ran{ .err = null, .diag = .{}, .out = "", .summary = .{ .run_id = 0 } };
    _ = run(testing.allocator, prog, .{ .threads = threads, .log = .{ .quiet = true }, .summary_out = &ran.summary }, &ran.diag) catch |e| {
        ran.err = e;
        ran.diag.msg = try a.dupe(u8, ran.diag.msg);
        return ran;
    };
    ran.out = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 20);
    return ran;
}

/// The queries the server got that read `items`, its catalog's about it left out.
fn itemQueries(a: std.mem.Allocator, srv: *FakePg) ![]const []const u8 {
    const all = try srv.received(testing.allocator);
    defer testing.allocator.free(all);
    var out = std.array_list.Managed([]const u8).init(a);
    for (all) |q| if (std.mem.indexOf(u8, q, "\"public\".\"items\"") != null and std.mem.indexOf(u8, q, "pg_attribute") == null) try out.append(try a.dupe(u8, q));
    return out.toOwnedSlice();
}

fn expectLast(qs: []const []const u8, want: []const u8) !void {
    try testing.expect(qs.len >= 2);
    try testing.expectEqualStrings(want, qs[qs.len - 1]);
    try testing.expect(std.mem.endsWith(u8, qs[qs.len - 2], " WHERE 1 = 0"));
}

test "a SQL right side asks for the left side's keys after its WHERE 1 = 0 probe, its columns narrowed" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr,qty\n1,10\n3,30\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const r = try runPg(a, &tmp, srv.port(), "SELECT s.qty, c.name FROM '$B/s.csv' s JOIN pg.public.items c ON c.id = s.cr", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("qty,name\n10,alpha\n30,gamma\n", r.out);
    try expectLast(try itemQueries(a, srv), "SELECT \"id\", \"name\" FROM \"public\".\"items\" WHERE \"id\" IN (1, 3)");
}

test "sql_filtered_reads counts the reads a filter or a join's keys narrowed, never a WHERE 1 = 0 schema probe" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr,qty\n1,10\n3,30\n" });
    try tmp.dir.writeFile(.{ .sub_path = "none.csv", .data = "cr,qty\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const Case = struct { q: []const u8, reads: u64 };
    for ([_]Case{
        .{ .q = "SELECT id, name FROM pg.public.items ORDER BY id", .reads = 0 },
        .{ .q = "SELECT id, name FROM pg.public.items WHERE id > 1 ORDER BY id", .reads = 1 },
        .{ .q = "SELECT s.qty, c.name FROM '$B/s.csv' s JOIN pg.public.items c ON c.id = s.cr", .reads = 1 },
        .{ .q = "SELECT s.qty, c.name FROM '$B/none.csv' s JOIN pg.public.items c ON c.id = CAST(s.cr AS bigint)", .reads = 1 },
    }) |c| {
        const before = (try itemQueries(a, srv)).len;
        const r = try runPg(a, &tmp, srv.port(), c.q, 1);
        try testing.expect(r.err == null);
        const qs = (try itemQueries(a, srv))[before..];
        try testing.expect(std.mem.endsWith(u8, qs[0], " WHERE 1 = 0"));
        testing.expectEqual(c.reads, r.summary.pushdown.sql_filtered_reads) catch |e| {
            std.debug.print("{s}\n", .{c.q});
            for (qs) |q| std.debug.print("  sent: {s}\n", .{q});
            return e;
        };
    }
}

test "a computed key narrows the right side's columns to those the key and the output read" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr\nA1\nC3\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const r = try runPg(a, &tmp, srv.port(), "SELECT s.cr, c.name FROM '$B/s.csv' s JOIN pg.public.items c ON trim(c.code) = CAST(s.cr AS varchar)", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("cr,name\nA1,alpha\nC3,gamma\n", r.out);
    const qs = try itemQueries(a, srv);
    try testing.expect(std.mem.startsWith(u8, qs[qs.len - 1], "SELECT \"code\", \"name\" FROM \"public\".\"items\" WHERE "));
    try testing.expect(std.mem.endsWith(u8, qs[qs.len - 1], " IN ('A1', 'C3')"));
    try testing.expect(std.mem.endsWith(u8, qs[qs.len - 2], " WHERE 1 = 0"));

    const u = try runPg(a, &tmp, srv.port(), "SELECT cr, name FROM '$B/s.csv' JOIN pg.public.items ON trim(code) = CAST(cr AS varchar)", 1);
    try testing.expect(u.err == null);
    try testing.expectEqualStrings("cr,name\nA1,alpha\nC3,gamma\n", u.out);
    const uq = try itemQueries(a, srv);
    try testing.expect(std.mem.startsWith(u8, uq[uq.len - 1], "SELECT \"code\", \"name\" FROM \"public\".\"items\" WHERE "));
}

test "a SQL left side asks for the indexed right side's keys" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr,qty\n2,20\n3,30\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const r = try runPg(a, &tmp, srv.port(), "SELECT b.name, s.qty FROM pg.public.items b JOIN '$B/s.csv' s ON b.id = s.cr", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("name,qty\nbeta,20\ngamma,30\n", r.out);
    try expectLast(try itemQueries(a, srv), "SELECT \"id\", \"name\" FROM \"public\".\"items\" WHERE \"id\" IN (2, 3)");
}

test "key_pushdown = false sends the plain query, and an empty side sends WHERE 1 = 0" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr,qty\n1,10\n3,30\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const off = try runPg(a, &tmp, srv.port(), "SELECT s.qty, c.name FROM '$B/s.csv' s JOIN pg.public.items c ON c.id = s.cr WITH (key_pushdown = false)", 1);
    try testing.expect(off.err == null);
    try testing.expectEqualStrings("qty,name\n10,alpha\n30,gamma\n", off.out);
    const qs = try itemQueries(a, srv);
    try testing.expectEqualStrings("SELECT \"id\", \"name\" FROM \"public\".\"items\"", qs[qs.len - 1]);
    for (qs) |q| try testing.expect(std.mem.indexOf(u8, q, " IN (") == null);

    const empty = try runPg(a, &tmp, srv.port(), "WITH s AS (SELECT * FROM '$B/s.csv' WHERE qty > 100) SELECT s.qty, c.name FROM s JOIN pg.public.items c ON c.id = s.cr", 1);
    try testing.expect(empty.err == null);
    try testing.expectEqualStrings("qty,name\n", empty.out);
    try expectLast(try itemQueries(a, srv), "SELECT \"id\", \"name\" FROM \"public\".\"items\" WHERE 1 = 0");
}

test "a failed late query is the server's words, permanent; a dropped connection is transient" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr,qty\n1,10\n3,30\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();
    srv.fail_on = " IN (";
    srv.fail_msg = "canceling statement due to statement timeout";

    const body = "SELECT s.qty, c.name FROM '$B/s.csv' s JOIN pg.public.items c ON c.id = s.cr";
    const r = try runPg(a, &tmp, srv.port(), body, 1);
    try testing.expect(r.err != null);
    try testing.expect(std.mem.indexOf(u8, r.diag.msg, "canceling statement due to statement timeout") != null);
    try testing.expect(!r.diag.retryable and !env_mod.isTransient(r.err.?));

    srv.fail_on = null;
    srv.drop_on = " IN (";
    const d = try runPg(a, &tmp, srv.port(), body, 1);
    try testing.expect(d.err != null);
    try testing.expect(d.diag.retryable or env_mod.isTransient(d.err.?));
}

const pq_schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "v", .ty = types.Type.init(.string).asNullable() },
} };

/// `body` (its `$B` the folder `base`) run on `threads` lanes: its rows, and the row
/// groups its reads skipped.
fn skipping(a: std.mem.Allocator, tmp: *std.testing.TmpDir, body: []const u8, threads: usize) !Skipped {
    return skippingIn(a, tmp, body, threads, 2 << 30);
}

const Skipped = struct { out: []const u8, skipped: u64, lanes: usize };

/// `skipping` with `op_memory` bytes for what an operator holds.
fn skippingIn(a: std.mem.Allocator, tmp: *std.testing.TmpDir, body: []const u8, threads: usize, op_memory: usize) !Skipped {
    const base = try tmp.dir.realpathAlloc(a, ".");
    const q = try std.mem.replaceOwned(u8, a, body, "$B", base);
    const script = try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = parser.parseSource(a, script, &pd) catch |e| {
        std.debug.print("{s}: {s}\n", .{ q, pd.msg });
        return e;
    };
    var diag = env_mod.Diag{};
    var summary = obs.Summary{ .run_id = 0 };
    _ = run(testing.allocator, prog, .{ .threads = threads, .op_memory = op_memory, .spill_dir = base, .log = .{ .quiet = true }, .summary_out = &summary }, &diag) catch |e| {
        std.debug.print("{s}: {s}\n", .{ q, diag.msg });
        return e;
    };
    return .{ .out = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 20), .skipped = summary.pushdown.row_groups_skipped, .lanes = summary.threads };
}

const Skip = struct { q: []const u8, out: []const u8, skipped: u64 };

/// Each case serial and on lanes: the same rows, in the same order, and exactly the
/// row groups it may skip.
fn expectSkips(a: std.mem.Allocator, tmp: *std.testing.TmpDir, cases: []const Skip) !void {
    for (cases) |c| for ([_]usize{ 1, 8 }) |threads| {
        const r = try skipping(a, tmp, c.q, threads);
        errdefer std.debug.print("-j {d}: {s}\n", .{ threads, c.q });
        try testing.expectEqualStrings(c.out, r.out);
        try testing.expectEqual(c.skipped, r.skipped);
    };
}

/// A Parquet file of ids `first`, `first + 1`, …, one row group each.
fn writeGroups(a: std.mem.Allocator, path: []const u8, first: i64, groups: usize) !void {
    return writeGroupsOf(a, path, first, groups, 1);
}

/// `writeGroups` of `rows` ids a row group.
fn writeGroupsOf(a: std.mem.Allocator, path: []const u8, first: i64, groups: usize, rows: usize) !void {
    var w = try pqwrite.Writer.open(a, path, pq_schema, .snappy, .truncate);
    w.group_rows = rows;
    var ids = column.Builder.init(a, pq_schema.fields[0].ty);
    var vs = column.Builder.init(a, pq_schema.fields[1].ty);
    for (0..groups * rows) |g| {
        const id = first + @as(i64, @intCast(g));
        try ids.append(.{ .int = id });
        try vs.append(.{ .string = try msgfmt.allocPrint(a, "v{d}", .{id}) });
    }
    var cols = [_]column.Column{ try ids.finish(), try vs.finish() };
    try w.writeBatch(a, .{ .schema = &pq_schema, .columns = &cols, .len = groups * rows });
    try w.close();
}

test "a Parquet right side skips the row groups no left key falls in" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "r.parquet" }), 1, 8);
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "k,q\n1,a\n6,b\n" });
    try tmp.dir.writeFile(.{ .sub_path = "none.csv", .data = "k,q\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const r = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("q,v\na,v1\nb,v6\n", r.out);
    try testing.expectEqual(@as(u64, 8), r.summary.pushdown.row_groups);
    try testing.expectEqual(@as(u64, 6), r.summary.pushdown.row_groups_skipped);

    const left = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/s.csv' s LEFT JOIN '$B/r.parquet' r ON r.id = s.k", 1);
    try testing.expectEqualStrings("q,v\na,v1\nb,v6\n", left.out);
    try testing.expectEqual(@as(u64, 6), left.summary.pushdown.row_groups_skipped);

    const off = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k WITH (key_pushdown = false)", 1);
    try testing.expectEqualStrings("q,v\na,v1\nb,v6\n", off.out);
    try testing.expectEqual(@as(u64, 0), off.summary.pushdown.row_groups_skipped);

    const computed = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id + 0 = s.k", 1);
    try testing.expectEqualStrings("q,v\na,v1\nb,v6\n", computed.out);
    try testing.expectEqual(@as(u64, 0), computed.summary.pushdown.row_groups_skipped);

    try writeGroups(a, try std.fs.path.join(a, &.{ base, "big.parquet" }), 1, 200);
    const flipped = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/big.parquet' r ON r.id = s.k ORDER BY s.q", 1);
    try testing.expect(flipped.err == null);
    try testing.expectEqualStrings("q,v\na,v1\nb,v6\n", flipped.out);
    try testing.expectEqual(@as(u64, 198), flipped.summary.pushdown.row_groups_skipped);

    const right = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/s.csv' s RIGHT JOIN '$B/r.parquet' r ON r.id = s.k", 1);
    try testing.expectEqual(@as(u64, 0), right.summary.pushdown.row_groups_skipped);

    const empty = try runPg(a, &tmp, srv.port(), "SELECT s.q, r.v FROM '$B/none.csv' s JOIN '$B/r.parquet' r ON r.id = CAST(s.k AS bigint)", 1);
    try testing.expect(empty.err == null);
    try testing.expectEqual(@as(u64, 8), empty.summary.pushdown.row_groups_skipped);
}

test "on lanes a large Parquet right side is read for the left side's keys: the row groups holding none are skipped, the rows and their order the serial run's" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroupsOf(a, try std.fs.path.join(a, &.{ base, "r.parquet" }), 0, 40, 2048);
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "k,q\n70001,a\n5,b\n,n\n40000,c\n5,d\n900000,e\n40001,f\n" });
    try tmp.dir.writeFile(.{ .sub_path = "none.csv", .data = "k,q\n" });
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = "o,w\n5,five\n40001,far\n" });

    const Case = struct { q: []const u8, skipped: u64 };
    for ([_]Case{
        .{ .q = "SELECT s.q, r.id, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h}", .skipped = 37 },
        .{ .q = "SELECT * FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h}", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s LEFT JOIN '$B/r.parquet' r ON r.id = s.k{h}", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s LEFT JOIN '$B/r.parquet' r ON r.id = s.k AND r.id > s.k - 1{h}", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h} WHERE r.v <> 'v5' AND s.q <> 'a'", .skipped = 38 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h} ORDER BY r.v DESC, s.q", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h} ORDER BY length(s.q)", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v, row_number() OVER (ORDER BY r.id, s.q) AS n FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h}", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h} LIMIT 2", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v, o.w FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id = s.k{h} LEFT JOIN '$B/o.csv' o ON o.o = r.id", .skipped = 37 },
        .{ .q = "SELECT x.q, r.v FROM (SELECT k + 1 AS k1, q FROM '$B/s.csv' WHERE q <> 'a') x JOIN '$B/r.parquet' r ON r.id = x.k1{h}", .skipped = 38 },
        .{ .q = "SELECT s.q, x.w FROM '$B/s.csv' s JOIN (SELECT id AS rid, upper(v) AS w FROM '$B/r.parquet') x ON x.rid = s.k{h}", .skipped = 37 },
        .{ .q = "SELECT s.q, r.v FROM '$B/none.csv' s JOIN '$B/r.parquet' r ON r.id = CAST(s.k AS bigint){h}", .skipped = 40 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON r.id + 1 = s.k{h}", .skipped = 0 },
        .{ .q = "SELECT s.q, r.v FROM '$B/s.csv' s FULL JOIN '$B/r.parquet' r ON r.id = s.k{h} WHERE r.id IS NULL OR r.id < 9", .skipped = 0 },
    }) |c| {
        errdefer std.debug.print("{s}\n", .{c.q});
        const off = try skipping(a, &tmp, try std.mem.replaceOwned(u8, a, c.q, "{h}", " WITH (key_pushdown = false)"), 1);
        try testing.expect(off.out.len > 3);
        const q = try std.mem.replaceOwned(u8, a, c.q, "{h}", "");
        for ([_]usize{ 1, 2, 8 }) |threads| {
            errdefer std.debug.print("-j {d}\n", .{threads});
            const r = try skipping(a, &tmp, q, threads);
            try testing.expectEqualStrings(off.out, r.out);
            if (threads > 1) try testing.expectEqual(c.skipped, r.skipped);
        }
    }
    try expectSkips(a, &tmp, &.{
        .{ .q = "SELECT s.q FROM '$B/s.csv' s WHERE s.k NOT IN (SELECT id FROM '$B/r.parquet')", .out = "q\ne\n", .skipped = 0 },
        .{ .q = "SELECT s.q FROM '$B/s.csv' s WHERE NOT EXISTS (SELECT 1 FROM '$B/r.parquet' r WHERE r.id = s.k)", .out = "q\nn\ne\n", .skipped = 37 },
        .{ .q = "SELECT s.q FROM '$B/s.csv' s WHERE s.k IN (SELECT id FROM '$B/r.parquet')", .out = "q\na\nb\nc\nd\nf\n", .skipped = 37 },
    });
}

test "a left side that groups a file or keeps its distinct rows is sized before its join: the lanes read the large right side, and tied rows come in one order at any -j" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroupsOf(a, try std.fs.path.join(a, &.{ base, "r.parquet" }), 0, 40, 2048);
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "k,q\n70001,a\n5,b\n,n\n40000,c\n5,d\n900000,e\n40001,f\n" });

    const Case = struct { q: []const u8, out: []const u8, skipped: u64 = 37 };
    for ([_]Case{
        .{ .q = "SELECT count(*) AS n, count(DISTINCT r.v) AS d FROM (SELECT DISTINCT k FROM '$B/s.csv') s JOIN '$B/r.parquet' r ON r.id = s.k", .out = "n,d\n4,4\n" },
        .{ .q = "SELECT sum(s.n) AS n, max(r.v) AS v FROM (SELECT k, count(*) AS n FROM '$B/s.csv' GROUP BY k) s JOIN '$B/r.parquet' r ON r.id = s.k", .out = "n,v\n5,v70001\n" },
        .{ .q = "WITH u AS (SELECT k, count(*) AS n FROM '$B/s.csv' GROUP BY k), s AS (SELECT DISTINCT k, n FROM u WHERE n = 1) SELECT count(*) AS n, min(r.v) AS v FROM s JOIN '$B/r.parquet' r ON r.id = s.k", .out = "n,v\n3,v40000\n", .skipped = 38 },
        .{ .q = "SELECT count(*) AS n, count(r.id) AS m FROM (SELECT DISTINCT k FROM '$B/s.csv') s LEFT JOIN '$B/r.parquet' r ON r.id = s.k", .out = "n,m\n6,4\n" },
        .{ .q = "SELECT r.v FROM (SELECT DISTINCT k FROM '$B/s.csv') s JOIN '$B/r.parquet' r ON r.id = s.k", .out = "v\nv70001\nv5\nv40000\nv40001\n" },
        .{ .q = "SELECT r.v FROM (SELECT DISTINCT k FROM '$B/s.csv') s JOIN '$B/r.parquet' r ON r.id = s.k ORDER BY r.id % 1", .out = "v\nv5\nv40000\nv40001\nv70001\n" },
        .{ .q = "SELECT r.v FROM (SELECT k, count(*) AS n FROM '$B/s.csv' GROUP BY k) s JOIN '$B/r.parquet' r ON r.id = s.k ORDER BY r.id % 1 LIMIT 3", .out = "v\nv5\nv40000\nv40001\n" },
    }) |c| for ([_]usize{ 1, 2, 8 }) |threads| {
        errdefer std.debug.print("-j {d}: {s}\n", .{ threads, c.q });
        const r = try skipping(a, &tmp, c.q, threads);
        try testing.expectEqualStrings(c.out, r.out);
        if (threads > 1) try testing.expect(r.lanes > 1);
        if (threads > 1) try testing.expectEqual(c.skipped, r.skipped);
    };
}

test "a right side whose every row group holds a left key is read on the lanes for the keys too, never held whole" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroupsOf(a, try std.fs.path.join(a, &.{ base, "r.parquet" }), 0, 40, 2048);
    var keys = std.Io.Writer.Allocating.init(a);
    var want = std.Io.Writer.Allocating.init(a);
    try keys.writer.writeAll("k\n");
    try want.writer.writeAll("k,v\n");
    for (0..40) |g| {
        const k = (39 - g) * 2048 + 7;
        try keys.writer.print("{d}\n", .{k});
        try want.writer.print("{d},v{d}\n", .{ k, k });
    }
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = keys.written() });
    for ([_][]const u8{ "r.id = s.k", "r.id + 1 = s.k + 1" }) |on| for ([_]usize{ 1, 2, 8 }) |threads| {
        errdefer std.debug.print("-j {d}: {s}\n", .{ threads, on });
        const q = try msgfmt.allocPrint(a, "SELECT s.k, r.v FROM '$B/s.csv' s JOIN '$B/r.parquet' r ON {s}", .{on});
        const r = try skippingIn(a, &tmp, q, threads, 1 << 20);
        try testing.expectEqualStrings(want.written(), r.out);
        try testing.expectEqual(@as(u64, 0), r.skipped);
        if (threads > 1) try testing.expect(r.lanes > 1);
    };
}

test "a Parquet left side, a file or a folder, serial or in lanes, skips the row groups no right key falls in" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "l.parquet" }), 1, 8);
    try tmp.dir.makeDir("d");
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "d", "a.parquet" }), 1, 4);
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "d", "b.parquet" }), 5, 4);
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "k,q\n2,a\n7,b\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    for ([_][]const u8{ "l.parquet", "d/" }) |src| {
        for ([_]usize{ 1, 4 }) |threads| {
            const body = try msgfmt.allocPrint(a, "SELECT l.v, s.q FROM '$B/{s}' l JOIN '$B/s.csv' s ON l.id = s.k", .{src});
            const r = try runPg(a, &tmp, srv.port(), body, threads);
            try testing.expect(r.err == null);
            try testing.expectEqualStrings("v,q\nv2,a\nv7,b\n", r.out);
            try testing.expectEqual(@as(u64, 6), r.summary.pushdown.row_groups_skipped);
            try testing.expectEqual(threads > 1, r.summary.threads > 1);
        }
    }

    const kept = try runPg(a, &tmp, srv.port(), "SELECT l.v FROM '$B/l.parquet' l LEFT JOIN '$B/s.csv' s ON l.id = s.k", 1);
    try testing.expectEqual(@as(u64, 0), kept.summary.pushdown.row_groups_skipped);
}
test "a SQL head read takes every later join's keys too, AND-ed into one query; a left join's keys never narrow it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "cr,qty\n2,20\n3,30\n" });
    try tmp.dir.writeFile(.{ .sub_path = "e.csv", .data = "x,tag\nx,X\nz,Z\n" });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const r = try runPg(a, &tmp, srv.port(), "SELECT b.name, s.qty, e.tag FROM pg.public.items b JOIN '$B/s.csv' s ON b.id = s.cr JOIN '$B/e.csv' e ON b.extra = e.x", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("name,qty,tag\ngamma,30,Z\n", r.out);
    const qs = try itemQueries(a, srv);
    const last = qs[qs.len - 1];
    try testing.expect(std.mem.indexOf(u8, last, "\"id\" IN (2, 3)") != null);
    try testing.expect(std.mem.indexOf(u8, last, "\"extra\" IN ('x', 'z')") != null);

    const l = try runPg(a, &tmp, srv.port(), "SELECT b.name, s.qty, e.tag FROM pg.public.items b JOIN '$B/s.csv' s ON b.id = s.cr LEFT JOIN '$B/e.csv' e ON b.extra = e.x", 1);
    try testing.expect(l.err == null);
    try testing.expectEqualStrings("name,qty,tag\nbeta,20,\ngamma,30,Z\n", l.out);
    const lq = try itemQueries(a, srv);
    try testing.expect(std.mem.indexOf(u8, lq[lq.len - 1], "\"id\" IN (2, 3)") != null);
    try testing.expect(std.mem.indexOf(u8, lq[lq.len - 1], "\"extra\"") == null or std.mem.indexOf(u8, lq[lq.len - 1], "\"extra\" IN") == null);
}
test "past the cap, clustered integer keys go as a few ranges, not one min/max span" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var s = std.array_list.Managed(u8).init(a);
    try s.appendSlice("cr,qty\n");
    for (0..1500) |i| try s.writer().print("{d},{d}\n", .{ if (i % 2 == 0) i else 900_000 + i, i });
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = s.items });
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const r = try runPg(a, &tmp, srv.port(), "SELECT b.name, s.qty FROM pg.public.items b JOIN '$B/s.csv' s ON b.id = s.cr", 1);
    try testing.expect(r.err == null);
    try testing.expectEqualStrings("name,qty\nbeta,2\n", r.out);
    const qs = try itemQueries(a, srv);
    const last = qs[qs.len - 1];
    try testing.expect(std.mem.indexOf(u8, last, " OR \"id\" >= ") != null);
    try testing.expect(std.mem.indexOf(u8, last, " IN (") == null);
}

test "an IN list or an OR of equalities on a Parquet column skips the row groups that hold none of its values, serial or on lanes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "t.parquet" }), 1, 8);

    try expectSkips(a, &tmp, &.{
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE v IN ('v2', 'v7')", .out = "v\nv2\nv7\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' WHERE id IN (2, 7, 99)", .out = "n\n2\n", .skipped = 6 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id = 2 OR id = 7 OR 3 = id", .out = "v\nv2\nv3\nv7\n", .skipped = 5 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id IN (2, NULL, 7)", .out = "v\nv2\nv7\n", .skipped = 6 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id IN (2.0, 7.5)", .out = "v\nv2\n", .skipped = 7 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id IN (1, 2, 3, 7) AND v IN ('v2', 'v5')", .out = "v\nv2\n", .skipped = 7 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id NOT IN (1, 2, 3, 4, 5, 6)", .out = "v\nv7\nv8\n", .skipped = 0 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id = 2 OR v = 'v7'", .out = "v\nv2\nv7\n", .skipped = 0 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id = 2 OR id > 7", .out = "v\nv2\nv8\n", .skipped = 0 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE id = 2 OR v LIKE '%7'", .out = "v\nv2\nv7\n", .skipped = 0 },
        .{ .q = "SELECT v FROM '$B/t.parquet' WHERE CAST(id AS varchar) IN ('2', '7')", .out = "v\nv2\nv7\n", .skipped = 0 },
    });
}

test "a Parquet head under an aggregate over joins skips the row groups no join's keys fall in, serial or on lanes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "t.parquet" }), 1, 8);
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "k,q\n2,a\n7,b\n7,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "none.csv", .data = "k,q\n" });

    try expectSkips(a, &tmp, &.{
        .{ .q = "SELECT count(t.v) AS n FROM '$B/t.parquet' t WHERE t.id IN (SELECT k FROM '$B/s.csv')", .out = "n\n2\n", .skipped = 6 },
        .{ .q = "SELECT count(t.v) AS n FROM '$B/t.parquet' t WHERE t.v IN (SELECT r FROM (VALUES ('v2'), ('v7'), ('zz')) x(r))", .out = "n\n2\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n, count(DISTINCT t.v) AS d FROM '$B/t.parquet' t JOIN '$B/s.csv' s ON s.k = t.id", .out = "n,d\n3,2\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n FROM (SELECT id + 0 AS c, id AS i FROM '$B/t.parquet') t JOIN '$B/s.csv' s ON s.k = t.i", .out = "n\n3\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n FROM (SELECT id + 0 AS id FROM '$B/t.parquet') t JOIN '$B/s.csv' s ON s.k = t.id", .out = "n\n3\n", .skipped = 0 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t JOIN '$B/s.csv' s ON s.k = t.id WITH (key_pushdown = false)", .out = "n\n3\n", .skipped = 0 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t LEFT JOIN '$B/s.csv' s ON s.k = t.id", .out = "n\n9\n", .skipped = 0 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t WHERE t.id NOT IN (SELECT k FROM '$B/s.csv')", .out = "n\n6\n", .skipped = 0 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t WHERE NOT EXISTS (SELECT 1 FROM '$B/s.csv' s WHERE s.k = t.id)", .out = "n\n6\n", .skipped = 0 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t WHERE t.id IN (SELECT CAST(k AS bigint) FROM '$B/none.csv')", .out = "n\n0\n", .skipped = 8 },
    });
}

test "on lanes a Parquet head takes every join's keys, past a join that keeps its rows too, but none that name another side's column" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeGroups(a, try std.fs.path.join(a, &.{ base, "t.parquet" }), 1, 8);
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "id,q\n2,5\n6,1\n7,1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "e.csv", .data = "x\n7\n8\n" });
    try tmp.dir.writeFile(.{ .sub_path = "f.csv", .data = "x\n1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "k,id\n2,7\n3,1\n" });

    for ([_]Skip{
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t JOIN '$B/s.csv' s ON s.id = t.id JOIN '$B/e.csv' e ON e.x = t.id", .out = "n\n1\n", .skipped = 7 },
        .{ .q = "SELECT t.v FROM '$B/t.parquet' t JOIN '$B/s.csv' s ON s.id = t.id JOIN '$B/e.csv' e ON e.x = t.id", .out = "v\nv7\n", .skipped = 7 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t LEFT JOIN '$B/s.csv' s ON s.id = t.id JOIN '$B/e.csv' e ON e.x = t.id", .out = "n\n2\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n FROM '$B/t.parquet' t JOIN '$B/s.csv' s ON s.id = t.id JOIN '$B/f.csv' f ON f.x = s.q", .out = "n\n2\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n FROM (SELECT t.v, s.id AS sid FROM '$B/t.parquet' t JOIN '$B/c.csv' s ON s.k = t.id) j JOIN '$B/e.csv' e ON e.x = j.sid", .out = "n\n1\n", .skipped = 6 },
        .{ .q = "SELECT count(*) AS n FROM (SELECT s.q, t.id AS tid FROM '$B/t.parquet' t JOIN '$B/s.csv' s ON s.id = t.id) j JOIN '$B/e.csv' e ON e.x = j.tid", .out = "n\n1\n", .skipped = 7 },
    }) |c| {
        const r = try skipping(a, &tmp, c.q, 8);
        errdefer std.debug.print("{s}\n", .{c.q});
        try testing.expectEqualStrings(c.out, r.out);
        try testing.expectEqual(c.skipped, r.skipped);
        try testing.expect(r.lanes > 1);
        try testing.expectEqualStrings(c.out, (try skipping(a, &tmp, c.q, 1)).out);
    }
}
