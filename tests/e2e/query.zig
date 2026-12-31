//! End-to-end SQL: set operations, subqueries and derived tables, joins, DISTINCT,
//! sorts and limits, generated sources and table functions.

const std = @import("std");
const basalt = @import("basalt");
const parser = basalt.sql_parser;
const Diag = basalt.env.Diag;
const ParamArg = basalt.env.ParamArg;
const run = basalt.runtime.run;
const runToString = @import("harness.zig").runToString;
const runCsvThreaded = @import("harness.zig").runCsvThreaded;
const exec = @import("harness.zig").exec;
const runScript = @import("harness.zig").runScript;
const sortedLines = @import("harness.zig").sortedLines;
const runScriptOpts = @import("harness.zig").runScriptOpts;
const checkAndRun = @import("harness.zig").checkAndRun;
const expectFile = @import("harness.zig").expectFile;
const expectRefusedAlike = @import("harness.zig").expectRefusedAlike;
const expectRunRefuses = @import("harness.zig").expectRunRefuses;

test "union all by name: a branch may be any query, not just a table" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "k,v\na,1\nb,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "k,v,extra\nc,3,x\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const pa = try std.fs.path.join(alloc, &.{ base, "a.csv" });
    defer alloc.free(pa);
    const pb = try std.fs.path.join(alloc, &.{ base, "b.csv" });
    defer alloc.free(pb);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS SELECT k, v FROM '{s}' WHERE v = 1" ++
            " UNION ALL BY NAME SELECT k, v, extra FROM '{s}';",
        .{ out_path, pa, pb },
    );
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("k,v\na,1\nc,3\n", out);
}

test "derived tables: an alias names its table only inside its own query" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t1.csv", .data = "k\n1\n2\n3\n" });
    try tmp.dir.writeFile(.{ .sub_path = "t2.csv", .data = "k\n2\n3\n4\n5\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{
            .q = "WITH a AS (SELECT k FROM (SELECT k FROM '$B/t1.csv' WHERE k = 1) r)," ++
                " b AS (SELECT k FROM (SELECT k FROM '$B/t2.csv' WHERE k = 5) r)" ++
                " SELECT 'a' AS src, k FROM a UNION ALL BY NAME SELECT 'b' AS src, k FROM b",
            .want = "src,k\na,1\nb,5\n",
        },
        .{
            .q = "SELECT COUNT(*) AS n FROM (SELECT k2 FROM (SELECT k AS k2 FROM '$B/t1.csv') r) r",
            .want = "n\n3\n",
        },
        .{
            .q = "WITH b AS (SELECT k AS k2 FROM '$B/t2.csv')," ++
                " a AS (SELECT k1 FROM (SELECT k AS k1 FROM '$B/t1.csv') b)" ++
                " SELECT COUNT(*) AS n FROM a JOIN b ON a.k1 = b.k2",
            .want = "n\n2\n",
        },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "union: plain UNION [ALL] lines branches up by position" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t1.csv", .data = "k\n1\n2\n3\n" });
    try tmp.dir.writeFile(.{ .sub_path = "t2.csv", .data = "k,v\n2,x\n3,y\n4,z\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT k AS a FROM '$B/t1.csv' UNION ALL SELECT k AS b FROM '$B/t2.csv'", .want = "a\n1\n2\n3\n2\n3\n4\n" },
        .{ .q = "SELECT k FROM '$B/t1.csv' UNION SELECT k FROM '$B/t2.csv' ORDER BY k", .want = "k\n1\n2\n3\n4\n" },
        .{ .q = "SELECT k FROM '$B/t1.csv' WHERE k = 1 UNION ALL SELECT 2.5 AS x FROM '$B/t2.csv' WHERE k = 2", .want = "k\n1.0\n2.5\n" },
        .{
            .q = "SELECT k FROM '$B/t1.csv' UNION SELECT k FROM '$B/t2.csv' UNION ALL SELECT k FROM '$B/t1.csv' WHERE k = 1 ORDER BY k",
            .want = "k\n1\n1\n2\n3\n4\n",
        },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT k FROM '{s}/t1.csv' UNION ALL SELECT k, v FROM '{s}/t2.csv';", .{ base, base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "branch 2 has 2 columns") != null);
}

test "NOT IN (SELECT ...): a NULL in the subquery keeps no row, a NULL probe survives only an empty one; a computed left side keys the same way" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,v\n1,a\n,b\n2,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,v\n2,x\n,y\n3,z\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k NOT IN (SELECT k FROM '$B/r.csv')", .want = "k\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k NOT IN (SELECT k FROM '$B/r.csv' WHERE k IS NOT NULL)", .want = "k\n1\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k NOT IN (SELECT k FROM '$B/r.csv' WHERE k > 100)", .want = "k\n1\n\n2\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k IN (SELECT k FROM '$B/r.csv')", .want = "k\n2\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k IN (SELECT k FROM '$B/r.csv' UNION SELECT 1 AS k)", .want = "k\n1\n2\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k IN (SELECT k FROM '$B/r.csv' UNION ALL SELECT 1 AS k)", .want = "k\n1\n2\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k IN (SELECT k FROM '$B/r.csv' INTERSECT SELECT 2 AS k)", .want = "k\n2\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k IN (SELECT k FROM '$B/r.csv' EXCEPT SELECT 2 AS k)", .want = "k\n" },
        .{ .q = "SELECT k FROM '$B/l.csv' WHERE k NOT IN (SELECT k FROM '$B/r.csv' WHERE k > 2 UNION SELECT 1 AS k UNION ALL SELECT 1 AS k)", .want = "k\n2\n" },
        .{ .q = "SELECT v FROM '$B/l.csv' WHERE k + 1 IN (SELECT k FROM '$B/r.csv') ORDER BY v", .want = "v\na\nc\n" },
        .{ .q = "SELECT v FROM '$B/l.csv' WHERE k + 1 NOT IN (SELECT k FROM '$B/r.csv' WHERE k IS NOT NULL)", .want = "v\n" },
        .{ .q = "SELECT v FROM '$B/l.csv' WHERE upper(v) NOT IN (SELECT upper(v) AS u FROM '$B/r.csv') ORDER BY v", .want = "v\na\nb\nc\n" },
        .{ .q = "SELECT * FROM '$B/l.csv' WHERE k * 1 NOT IN (SELECT k FROM '$B/r.csv')", .want = "k,v\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "correlated subqueries: EXISTS, IN and scalar subqueries over the outer row, as PostgreSQL answers them, at one lane and four" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "id,name,region,tier\n1,alpha,north,1\n2,beta,south,2\n3,gamma,north,\n4,delta,,1\n5,eps,south,3\n,nokey,east,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = "oid,cust,amount,region,day\n10,1,100,north,1\n11,1,50,north,2\n12,2,75,south,3\n13,3,,north,4\n14,3,20,south,5\n15,,40,east,6\n16,9,10,west,7\n17,2,75,south,8\n18,4,5,,9\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT c.id, c.name FROM '$B/c.csv' c WHERE EXISTS (SELECT 1 FROM '$B/o.csv' o WHERE o.cust = c.id) ORDER BY c.id", .want = "id,name\n1,alpha\n2,beta\n3,gamma\n4,delta\n" },
        .{ .q = "SELECT c.id, c.name FROM '$B/c.csv' c WHERE NOT EXISTS (SELECT 1 FROM '$B/o.csv' o WHERE o.cust = c.id) ORDER BY c.id", .want = "id,name\n5,eps\n,nokey\n" },
        .{ .q = "SELECT c.id FROM '$B/c.csv' c WHERE EXISTS (SELECT 1 FROM '$B/o.csv' o WHERE o.cust = c.id AND o.day > c.id * 2) ORDER BY c.id", .want = "id\n2\n4\n" },
        .{ .q = "SELECT c.id FROM '$B/c.csv' c WHERE NOT EXISTS (SELECT 1 FROM '$B/o.csv' o WHERE o.day <= c.tier) ORDER BY c.id", .want = "id\n3\n" },
        .{ .q = "SELECT c.id FROM '$B/c.csv' c WHERE EXISTS (SELECT 1 FROM '$B/o.csv' WHERE amount > 90) AND NOT EXISTS (SELECT 1 FROM '$B/o.csv' WHERE amount > 900) ORDER BY c.id", .want = "id\n1\n2\n3\n4\n5\n\n" },
        .{ .q = "SELECT c.id, c.tier FROM '$B/c.csv' c WHERE c.tier IN (SELECT o.cust FROM '$B/o.csv' o WHERE o.region = c.region) ORDER BY c.id", .want = "id,tier\n1,1\n2,2\n5,3\n" },
        .{ .q = "SELECT c.id, c.tier FROM '$B/c.csv' c WHERE c.tier NOT IN (SELECT o.cust FROM '$B/o.csv' o WHERE o.region = c.region) ORDER BY c.id", .want = "id,tier\n4,1\n" },
        .{ .q = "SELECT c.id, (SELECT count(*) FROM '$B/o.csv' o WHERE o.cust = c.id) AS n, (SELECT sum(o.amount) FROM '$B/o.csv' o WHERE o.cust = c.id) AS s, (SELECT coalesce(max(o.amount), 0) FROM '$B/o.csv' o WHERE o.cust = c.id) AS m FROM '$B/c.csv' c ORDER BY c.id", .want = "id,n,s,m\n1,2,150,100\n2,2,150,75\n3,2,20,20\n4,1,5,5\n5,0,,0\n,0,,0\n" },
        .{ .q = "SELECT * FROM '$B/c.csv' c WHERE (SELECT count(*) FROM '$B/o.csv' o WHERE o.cust = c.id) = 0 ORDER BY id", .want = "id,name,region,tier\n5,eps,south,3\n,nokey,east,2\n" },
        .{ .q = "SELECT c.id, (SELECT count(*) FROM '$B/o.csv' o WHERE o.cust = c.id AND o.region = c.region) AS n FROM '$B/c.csv' c ORDER BY c.id", .want = "id,n\n1,2\n2,2\n3,1\n4,0\n5,0\n,0\n" },
        .{ .q = "SELECT c.id, (SELECT o.oid FROM '$B/o.csv' o WHERE o.cust = c.id AND o.day < 5 AND o.amount > 60) AS one FROM '$B/c.csv' c ORDER BY c.id", .want = "id,one\n1,10\n2,12\n3,\n4,\n5,\n,\n" },
        .{ .q = "WITH big AS (SELECT * FROM '$B/o.csv' WHERE amount >= 20) SELECT c.id, (SELECT count(*) FROM big b WHERE b.cust = c.id) AS n FROM '$B/c.csv' c ORDER BY n DESC, c.id LIMIT 3", .want = "id,n\n1,2\n2,2\n3,1\n" },
        .{ .q = "SELECT c.id, (SELECT count(*) FROM '$B/o.csv' o WHERE o.cust = c.id AND c.tier = 1) AS n FROM '$B/c.csv' c ORDER BY c.id", .want = "id,n\n1,2\n2,0\n3,0\n4,1\n5,0\n,0\n" },
        .{ .q = "SELECT DISTINCT * FROM '$B/c.csv' c WHERE (SELECT coalesce(sum(o.amount), 0) FROM '$B/o.csv' o WHERE o.cust = c.id) < 100 ORDER BY id", .want = "id,name,region,tier\n3,gamma,north,\n4,delta,,1\n5,eps,south,3\n,nokey,east,2\n" },
    };
    for ([_]usize{ 1, 4 }) |threads| for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = threads });
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    };

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT c.id, (SELECT o.oid FROM '{s}/o.csv' o WHERE o.cust = c.id) AS one FROM '{s}/c.csv' c;", .{ base, base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.CastFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "more than one row returned by a subquery used as an expression") != null);
}

test "join filters: a WHERE moves below a join only where the join keeps the rows it tests, at one lane and four" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "id,k,v,s\n1,1,10,a\n2,1,60,b\n3,2,70,a\n4,,80,a\n5,3,,c\n6,9,90,a\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,w,s\n1,5,a\n2,,x\n3,8,\n,7,a\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.k = r.k WHERE l.v > 50 AND (l.s = 'a' OR r.w IS NULL) ORDER BY l.id", .want = "id,w\n3,\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l LEFT JOIN '$B/r.csv' r ON l.k = r.k WHERE r.w IS NULL ORDER BY l.id", .want = "id,w\n3,\n4,\n6,\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l LEFT JOIN '$B/r.csv' r ON l.k = r.k WHERE l.v >= 80 ORDER BY l.id", .want = "id,w\n4,\n6,\n" },
        .{ .q = "SELECT l.id, r.k, r.w FROM '$B/l.csv' l RIGHT JOIN '$B/r.csv' r ON l.k = r.k WHERE r.w > 6 ORDER BY r.k", .want = "id,k,w\n5,3,8\n,,7\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l RIGHT JOIN '$B/r.csv' r ON l.k = r.k WHERE l.v IS NULL ORDER BY r.w", .want = "id,w\n,7\n5,8\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l FULL JOIN '$B/r.csv' r ON l.k = r.k WHERE l.id IS NULL OR r.w > 6 ORDER BY r.w", .want = "id,w\n,7\n5,8\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l FULL JOIN '$B/r.csv' r ON l.k = r.k WHERE l.v > 75 ORDER BY l.id", .want = "id,w\n4,\n6,\n" },
        .{ .q = "SELECT l.id FROM '$B/l.csv' l WHERE l.k IN (SELECT k FROM '$B/r.csv') AND l.v > 50 ORDER BY l.id", .want = "id\n2\n3\n" },
        .{ .q = "SELECT l.id FROM '$B/l.csv' l WHERE l.k NOT IN (SELECT k FROM '$B/r.csv') AND l.v > 50 ORDER BY l.id", .want = "id\n" },
        .{ .q = "SELECT l.id FROM '$B/l.csv' l WHERE NOT EXISTS (SELECT 1 FROM '$B/r.csv' r WHERE r.k = l.k) AND l.v > 50 ORDER BY l.id", .want = "id\n4\n6\n" },
        .{ .q = "SELECT l.id, r.s FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.k = r.k WHERE l.s = 'a' ORDER BY l.id", .want = "id,s\n1,a\n3,x\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.id = r.k WHERE l.k = 2 OR r.k = 9 ORDER BY l.id", .want = "id,w\n3,8\n" },
        .{ .q = "WITH u AS (SELECT k, w FROM '$B/r.csv' UNION ALL SELECT k, w FROM '$B/r.csv' WHERE k < 0) SELECT l.id, u.w FROM '$B/l.csv' l JOIN u ON l.id = u.k WHERE l.k = 2 ORDER BY l.id", .want = "id,w\n3,8\n" },
        .{ .q = "WITH e AS (SELECT l.id, r.w, l.v, ROW_NUMBER() OVER (PARTITION BY r.k ORDER BY l.v DESC) AS rn FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.k = r.k WHERE l.v > 5) SELECT id, rn FROM e WHERE rn = 1 ORDER BY id", .want = "id,rn\n2,1\n3,1\n" },
        .{ .q = "WITH c AS (SELECT l.id, l.v, r.w, l.s FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.k = r.k) SELECT a.id, b.w FROM c a JOIN c b ON a.id = b.id WHERE a.v > 50 ORDER BY a.id", .want = "id,w\n2,5\n3,\n" },
        .{ .q = "WITH c AS (SELECT l.id, r.w, l.s FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.k = r.k) SELECT COUNT(*) AS n FROM c", .want = "n\n4\n" },
        .{ .q = "SELECT l.id, r.w FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.k = r.k WHERE CAST(CASE WHEN l.k IS NULL THEN 'bad' ELSE '1' END AS INT) = 1 AND l.v > 50 ORDER BY l.id", .want = "id,w\n2,5\n3,\n" },
    };
    for ([_]usize{ 1, 4 }) |threads| for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = threads });
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    };
}

test "INTERSECT / EXCEPT: NULLs compare equal, results are deduplicated, INTERSECT binds tighter" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s1.csv", .data = "k,v\n1,a\n,b\n,b\n2,\n2,\n4,d\n" });
    try tmp.dir.writeFile(.{ .sub_path = "s2.csv", .data = "k,v\n,b\n2,\n3,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "s3.csv", .data = "k,v\n4,d\n9,z\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT k, v FROM '$B/s1.csv' INTERSECT SELECT k, v FROM '$B/s2.csv' ORDER BY k", .want = "k,v\n2,\n,b\n" },
        .{ .q = "SELECT k, v FROM '$B/s1.csv' EXCEPT SELECT k, v FROM '$B/s2.csv' ORDER BY k", .want = "k,v\n1,a\n4,d\n" },
        .{
            .q = "SELECT k, v FROM '$B/s2.csv' UNION SELECT k, v FROM '$B/s1.csv' INTERSECT SELECT k, v FROM '$B/s3.csv' ORDER BY k",
            .want = "k,v\n2,\n3,c\n4,d\n,b\n",
        },
        .{
            .q = "SELECT k, v FROM '$B/s1.csv' EXCEPT SELECT k, v FROM '$B/s2.csv' EXCEPT SELECT k, v FROM '$B/s3.csv'",
            .want = "k,v\n1,a\n",
        },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "CASE / COALESCE / greatest mixing int and float are float on every row, not the first row's kind" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "m.csv", .data = "id,k,f\n1,3,3.75\n2,5,1.5\n3,,2.5\n4,7,\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT id, CASE WHEN id < 3 THEN 1 ELSE 2.5 END AS c FROM '$B/m.csv'", .want = "id,c\n1,1\n2,1\n3,2.5\n4,2.5\n" },
        .{ .q = "SELECT id FROM '$B/m.csv' WHERE CASE WHEN id < 3 THEN 1 ELSE 2.5 END > 2.2", .want = "id\n3\n4\n" },
        .{ .q = "SELECT greatest(id, 1.5) AS g FROM '$B/m.csv' WHERE id < 3", .want = "g\n1.5\n2\n" },
        .{ .q = "SELECT SUM(COALESCE(k, f)) AS s FROM '$B/m.csv'", .want = "s\n17.5\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "DISTINCT ON with ORDER BY keeps the first row per key in ORDER BY order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "k,v,t\n1,10,3\n1,20,1\n1,30,2\n2,5,9\n2,6,8\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT DISTINCT ON (k) k, v, t FROM '$B/d.csv' ORDER BY k, t", .want = "k,v,t\n1,20,1\n2,6,8\n" },
        .{ .q = "SELECT DISTINCT ON (k) k, v FROM '$B/d.csv' ORDER BY k, t DESC", .want = "k,v\n1,10\n2,5\n" },
        .{ .q = "SELECT DISTINCT ON (k) k, v, t FROM '$B/d.csv'", .want = "k,v,t\n1,10,3\n2,5,9\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "GROUP BY on any key path and DISTINCT print one key for -0.0 and 0.0" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "z.csv", .data = "f,d\n-0.0,1\n0.0,1\nnan,2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const t = "(SELECT CAST(f AS FLOAT) AS g, CAST(d AS DECIMAL(5,1)) AS x FROM '$B/z.csv') t";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT g, count(*) AS n FROM " ++ t ++ " GROUP BY g ORDER BY g", .want = "g,n\n0,2\nnan,1\n" },
        .{ .q = "SELECT g, x, count(*) AS n FROM " ++ t ++ " GROUP BY g, x ORDER BY g", .want = "g,x,n\n0,1.0,2\nnan,2.0,1\n" },
        .{ .q = "SELECT DISTINCT g FROM " ++ t ++ " ORDER BY g", .want = "g\n0\nnan\n" },
        .{ .q = "SELECT DISTINCT ON (g) g, x FROM " ++ t ++ " ORDER BY g", .want = "g,x\n0,1.0\nnan,2.0\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "several IN (SELECT ...) conditions, each subquery with its own WHERE" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "m.csv", .data = "k,x\n1,a\n2,b\n3,c\n4,d\n" });
    try tmp.dir.writeFile(.{ .sub_path = "pa.csv", .data = "p,q\n1,0\n2,1\n3,1\n9,1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "pb.csv", .data = "p,q\n2,0\n3,0\n4,0\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT k FROM '$B/m.csv' WHERE k IN (SELECT p FROM '$B/pa.csv' WHERE q > 0) AND k IN (SELECT p FROM '$B/pb.csv') ORDER BY k", .want = "k\n2\n3\n" },
        .{ .q = "SELECT k FROM '$B/m.csv' WHERE k IN (SELECT p FROM '$B/pa.csv') AND k IN (SELECT p FROM '$B/pb.csv' WHERE q = 0) ORDER BY k", .want = "k\n2\n3\n" },
        .{ .q = "SELECT k FROM '$B/m.csv' WHERE k IN (SELECT p FROM '$B/pa.csv' WHERE p NOT IN (SELECT p FROM '$B/pb.csv')) AND k IN (SELECT p FROM '$B/pa.csv')", .want = "k\n1\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "derived table: a subquery in FROM is an anonymous CTE" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,status,amount\n1,paid,100\n2,pending,50\n3,paid,200\n",
        "SELECT id, amount FROM (SELECT id, amount FROM '$IN' WHERE status = 'paid') x",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,amount\n1,100\n3,200\n", out);
}

test "derived table: nested, and beside a WITH binding" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,amount\n1,100\n2,50\n",
        "SELECT id FROM (WITH w AS (SELECT id FROM '$IN') SELECT id FROM (SELECT id FROM w) a) b ORDER BY id",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n1\n2\n", out);
}

test "derived table: a join right side may be a subquery" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,status,amount\n1,paid,100\n2,pending,50\n3,paid,200\n",
        "SELECT x.id, x.amount FROM (SELECT id, amount FROM '$IN') x " ++
            "JOIN (SELECT id AS pid FROM '$IN' WHERE status = 'paid') p ON x.id = p.pid ORDER BY x.id",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,amount\n1,100\n3,200\n", out);
}

test "CSV -> filter/select -> CSV round-trips" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,status,amount\n1,paid,100\n2,pending,50\n3,paid,200\n",
        "SELECT id, amount FROM '$IN' WHERE status = 'paid'",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,amount\n1,100\n3,200\n", out);
}

test "now() and today() are one instant for the whole statement, across batches, lanes and the row path" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.Io.Writer.Allocating.init(alloc);
    defer csv.deinit();
    try csv.writer.writeAll("id\n");
    for (0..40_000) |i| try csv.writer.print("{d}\n", .{i});
    const query = "SELECT COUNT(*) AS n FROM (SELECT DISTINCT now() AS t, CASE WHEN id >= 0 THEN json_object('n', now()) END AS j, today() AS d FROM '$IN')";
    for ([_]usize{ 1, 4 }) |threads| {
        const out = try runCsvThreaded(alloc, &tmp, csv.written(), query, threads);
        defer alloc.free(out);
        try std.testing.expectEqualStrings("n\n1\n", out);
        const same = try runCsvThreaded(alloc, &tmp, csv.written(), "SELECT COUNT(*) AS n FROM (SELECT now() AS t FROM '$IN') WHERE t = now()", threads);
        defer alloc.free(same);
        try std.testing.expectEqualStrings("n\n40000\n", same);
    }
}

test "sort: nulls sort as the largest value unless NULLS FIRST or NULLS LAST says" {
    const alloc = std.testing.allocator;
    const cases = [_]struct { order: []const u8, want: []const u8 }{
        .{ .order = "amt DESC", .want = "id,amt\n2,\n3,200\n1,100\n" },
        .{ .order = "amt", .want = "id,amt\n1,100\n3,200\n2,\n" },
        .{ .order = "amt DESC NULLS LAST", .want = "id,amt\n3,200\n1,100\n2,\n" },
        .{ .order = "amt ASC NULLS FIRST", .want = "id,amt\n2,\n1,100\n3,200\n" },
        .{ .order = "amt NULLS FIRST LIMIT 2", .want = "id,amt\n2,\n1,100\n" },
        .{ .order = "amt DESC NULLS LAST LIMIT 1", .want = "id,amt\n3,200\n" },
    };
    for (cases) |c| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const sql = try std.fmt.allocPrint(alloc, "SELECT id, CAST(amount AS INT) AS amt FROM '$IN' ORDER BY {s}", .{c.order});
        defer alloc.free(sql);
        const out = try runToString(alloc, &tmp, "id,amount\n1,100\n2,\n3,200\n", sql);
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "window: NULLS FIRST / LAST inside OVER and in a named window order the rows numbered" {
    const alloc = std.testing.allocator;
    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY a DESC) AS rn FROM '$IN' ORDER BY id", .want = "id,rn\n1,3\n2,1\n3,2\n" },
        .{ .sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY a NULLS FIRST) AS rn FROM '$IN' ORDER BY id", .want = "id,rn\n1,2\n2,1\n3,3\n" },
        .{ .sql = "SELECT id, ROW_NUMBER() OVER w AS rn FROM '$IN' WINDOW w AS (ORDER BY a DESC NULLS LAST) ORDER BY id", .want = "id,rn\n1,2\n2,3\n3,1\n" },
        .{ .sql = "SELECT id, ROW_NUMBER() OVER (ORDER BY a) AS x, ROW_NUMBER() OVER (ORDER BY a NULLS FIRST) AS y FROM '$IN' ORDER BY id", .want = "id,x,y\n1,1,2\n2,3,1\n3,2,3\n" },
    };
    for (cases) |c| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const out = try runToString(alloc, &tmp, "id,a\n1,1\n2,\n3,5\n", c.sql);
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "distinct: multi-column key (value-keyed)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "a,b\nx,1\nx,1\nx,2\ny,1\n",
        "SELECT DISTINCT ON (a, b) * FROM '$IN'",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("a,b\nx,1\nx,2\ny,1\n", out);
}

test "top-N: sort | limit fuses to the K largest, in order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,amount\n1,100\n2,50\n3,200\n4,\n5,150\n",
        "SELECT id, CAST(amount AS INT) AS amt FROM '$IN' ORDER BY amt DESC NULLS LAST LIMIT 2",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,amt\n3,200\n5,150\n", out);
}

test "top-N: offset skips before taking" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,amount\n1,100\n2,50\n3,200\n4,\n5,150\n",
        "SELECT id, CAST(amount AS INT) AS amt FROM '$IN' ORDER BY amt DESC LIMIT 2 OFFSET 1",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,amt\n3,200\n5,150\n", out);
}

test "top-N: nulls sort first under DESC, matching a full sort | limit-all" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,amount\n1,100\n2,50\n3,200\n4,\n5,150\n",
        "SELECT id, CAST(amount AS INT) AS amt FROM '$IN' ORDER BY amt DESC LIMIT 99",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,amt\n4,\n3,200\n5,150\n1,100\n2,50\n", out);
}

test "join: an inner join drops the unmatched probe row" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,code\n1,A\n2,B\n3,Z\n" });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "code,label\nA,Apple\nB,Banana\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const lookup_path = try std.fs.path.join(alloc, &.{ base, "lookup.csv" });
    defer alloc.free(lookup_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS\nWITH labels AS (SELECT * FROM '{s}')\nSELECT t.id, l.label FROM '{s}' t JOIN labels l ON t.code = l.code;",
        .{ out_path, lookup_path, in_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,label\n1,Apple\n2,Banana\n", out);
}

test "distinct dedups across multiple batches" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var in_buf = std.array_list.Managed(u8).init(alloc);
    defer in_buf.deinit();
    try in_buf.appendSlice("code\n");
    var i: usize = 0;
    while (i < 3000) : (i += 1) {
        try in_buf.writer().print("{c}\n", .{"XYZ"[i % 3]});
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in_buf.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}/out.csv' AS SELECT DISTINCT * FROM '{s}/in.csv';",
        .{ base, base },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("code\nX\nY\nZ\n", out);
}

test "join probe side spanning multiple batches" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var in_buf = std.array_list.Managed(u8).init(alloc);
    defer in_buf.deinit();
    try in_buf.appendSlice("id,code\n");
    var i: usize = 0;
    while (i < 2500) : (i += 1) {
        try in_buf.writer().print("{d},{s}\n", .{ i, if (i % 2 == 0) "A" else "B" });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in_buf.items });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "code,label\nA,Apple\nB,Banana\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const lookup_path = try std.fs.path.join(alloc, &.{ base, "lookup.csv" });
    defer alloc.free(lookup_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS\nWITH labels AS (SELECT * FROM '{s}')\nSELECT t.id, l.label FROM '{s}' t JOIN labels l ON t.code = l.code;",
        .{ out_path, lookup_path, in_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqual(@as(usize, 2501), std.mem.count(u8, out, "\n"));
    try std.testing.expect(std.mem.startsWith(u8, out, "id,label\n0,Apple\n1,Banana\n"));
    try std.testing.expect(std.mem.indexOf(u8, out, "\n2499,Banana\n") != null);
}

test "join spill: a build side past --op-memory spills to disk, serially and under -j, and gives every row" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    var orders = std.array_list.Managed(u8).init(alloc);
    defer orders.deinit();
    try orders.appendSlice("id,cust\n");
    var custs = std.array_list.Managed(u8).init(alloc);
    defer custs.deinit();
    try custs.appendSlice("cust,name\n");
    var want = std.array_list.Managed(u8).init(alloc);
    defer want.deinit();
    try want.appendSlice("id,name\n");
    for (0..3000) |i| {
        const c = (i * 7) % 900;
        try orders.writer().print("{d},{d}\n", .{ i, c });
        if (c % 3 == 0) try want.writer().print("{d},\n", .{i}) else try want.writer().print("{d},cust-{d}\n", .{ i, c });
    }
    for (0..1200) |c| if (c % 3 != 0) try custs.writer().print("{d},cust-{d}\n", .{ c, c });
    try tmp.dir.writeFile(.{ .sub_path = "orders.csv", .data = orders.items });
    try tmp.dir.writeFile(.{ .sub_path = "custs.csv", .data = custs.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    for ([_]struct { threads: usize, order: []const u8 }{ .{ .threads = 1, .order = " ORDER BY o.id" }, .{ .threads = 4, .order = "" } }) |case| {
        const script = try std.fmt.allocPrint(
            alloc,
            "LOAD INTO '{s}/out.csv' AS SELECT o.id, c.name FROM '{s}/orders.csv' o LEFT JOIN '{s}/custs.csv' c ON o.cust = c.cust{s};",
            .{ base, base, base, case.order },
        );
        defer alloc.free(script);
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{ .threads = case.threads, .op_memory = 1024, .spill_dir = base, .log = .{ .quiet = true } }, &rdiag);

        const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
        defer alloc.free(out);
        if (case.order.len > 0) {
            try std.testing.expectEqualStrings(want.items, out);
        } else {
            const got_lines = try sortedLines(alloc, out);
            defer alloc.free(got_lines);
            const want_lines = try sortedLines(alloc, want.items);
            defer alloc.free(want_lines);
            try std.testing.expectEqual(want_lines.len, got_lines.len);
            for (want_lines, got_lines) |w, g| try std.testing.expectEqualStrings(w, g);
        }

        var it = tmp.dir.iterate();
        while (try it.next()) |e| try std.testing.expect(!std.mem.startsWith(u8, e.name, "basalt-spill-"));

        var capped: Diag = .{};
        try std.testing.expectError(error.SpillCapExceeded, exec(alloc, script, .{ .threads = case.threads, .op_memory = 1024, .spill_dir = base, .spill_cap = 64, .log = .{ .quiet = true } }, &capped));
    }
}

test "join spill: partitions still past max_build split again, and one key past it fails naming the key" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    var orders = std.array_list.Managed(u8).init(alloc);
    defer orders.deinit();
    try orders.appendSlice("id,cust\n");
    var custs = std.array_list.Managed(u8).init(alloc);
    defer custs.deinit();
    try custs.appendSlice("cust,name\n");
    var want = std.array_list.Managed(u8).init(alloc);
    defer want.deinit();
    try want.appendSlice("id,name\n");
    for (0..60000) |i| {
        const c = (i * 7) % 70000;
        try orders.writer().print("{d},{d}\n", .{ i, c });
        if (c >= 50000 or c % 5 == 0) try want.writer().print("{d},\n", .{i}) else try want.writer().print("{d},n{d}\n", .{ i, c });
    }
    for (0..50000) |c| if (c % 5 != 0) try custs.writer().print("{d},n{d}\n", .{ c, c });
    try tmp.dir.writeFile(.{ .sub_path = "orders.csv", .data = orders.items });
    try tmp.dir.writeFile(.{ .sub_path = "custs.csv", .data = custs.items });
    var skew = std.array_list.Managed(u8).init(alloc);
    defer skew.deinit();
    try skew.appendSlice("cust,name\n");
    for (0..5000) |i| try skew.writer().print("7,s{d}\n", .{i});
    try tmp.dir.writeFile(.{ .sub_path = "skew.csv", .data = skew.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(
            alloc,
            "LOAD INTO '{s}/out.csv' AS SELECT o.id, c.name FROM '{s}/orders.csv' o LEFT JOIN '{s}/custs.csv' c ON o.cust = c.cust WITH (max_build = '4KB') ORDER BY o.id;",
            .{ base, base, base },
        );
        defer alloc.free(script);
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = threads, .spill_dir = base, .log = .{ .quiet = true } });
        defer alloc.free(out);
        try std.testing.expectEqualStrings(want.items, out);
        var it = tmp.dir.iterate();
        while (try it.next()) |e| try std.testing.expect(!std.mem.startsWith(u8, e.name, "basalt-spill-"));
    }

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}/out.csv' AS SELECT o.id, c.name FROM '{s}/orders.csv' o JOIN '{s}/skew.csv' c ON o.cust = c.cust WITH (max_build = '4KB');",
        .{ base, base, base },
    );
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.JoinBuildTooLarge, exec(alloc, script, .{ .spill_dir = base, .log = .{ .quiet = true } }, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "a single join key holds 5000 rows") != null);
    var it = tmp.dir.iterate();
    while (try it.next()) |e| try std.testing.expect(!std.mem.startsWith(u8, e.name, "basalt-spill-"));
}

test "cross join and NOT IN keep their in-memory caps" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var big = std.array_list.Managed(u8).init(alloc);
    defer big.deinit();
    try big.appendSlice("t\n");
    for (0..2000) |i| try big.writer().print("some longer text value {d}\n", .{i});
    try tmp.dir.writeFile(.{ .sub_path = "big.csv", .data = big.items });
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "s\na\nb\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { sql: []const u8, op_memory: ?usize, msg: []const u8 }{
        .{ .sql = "LOAD INTO '{s}/out.csv' AS SELECT count(*) AS n FROM '{s}/l.csv' s CROSS JOIN '{s}/big.csv' p WITH (max_build = '1KB');", .op_memory = null, .msg = "exceeds its cap" },
        .{ .sql = "LOAD INTO '{s}/out.csv' AS SELECT count(*) AS n FROM '{s}/l.csv' WHERE s NOT IN (SELECT t FROM '{s}/big.csv');", .op_memory = 1024, .msg = "NOT IN subquery's rows pass the 1024-byte limit" },
    };
    inline for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(alloc, c.sql, .{ base, base, base });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var opts: basalt.env.RunOptions = .{ .threads = threads, .log = .{ .quiet = true } };
        if (c.op_memory) |m| opts.op_memory = m;
        try std.testing.expectError(error.JoinBuildTooLarge, exec(alloc, script, opts, &rdiag));
        try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, c.msg) != null);
    };

    const ok = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT count(*) AS n FROM '{s}/l.csv' s CROSS JOIN '{s}/big.csv' p;", .{ base, base, base });
    defer alloc.free(ok);
    const out = try runScriptOpts(alloc, &tmp, ok, .{ .log = .{ .quiet = true } });
    defer alloc.free(out);
    try std.testing.expectEqualStrings("n\n4000\n", out);
}

test "union reconciles branches to a canon schema (tag, null-fill, drop-extra)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,v\n1,10\n2,20\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "id,w\n3,99\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}/out.csv' AS\nSELECT '01' AS src, t.* FROM '{s}/a.csv' t\nUNION ALL BY NAME\nSELECT '02' AS src, t.* FROM '{s}/b.csv' t\nWITH (schema_from = 'first');",
        .{ base, base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{}, &rdiag);
    const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
    defer alloc.free(out);
    try std.testing.expectEqualStrings("src,id,v\n01,1,10\n01,2,20\n02,3,\n", out);
}

test "empty source and an all-dropping filter still write just the header" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const empty = try runToString(alloc, &tmp, "id,v\n", "SELECT id FROM '$IN'");
    defer alloc.free(empty);
    try std.testing.expectEqualStrings("id\n", empty);
    const dropped = try runToString(alloc, &tmp, "id,v\n1,10\n2,20\n", "SELECT * FROM '$IN' WHERE v = 999");
    defer alloc.free(dropped);
    try std.testing.expectEqualStrings("id,v\n", dropped);
}

test "limit: LIMIT and OFFSET take PARAMs, LETs, loop variables and constant expressions; FETCH FIRST is LIMIT" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "n.csv", .data = "id\n5\n3\n1\n4\n2\n" });
    try checkAndRun(alloc, &tmp,
        \\PARAM n INT DEFAULT 2;
        \\LET m = $n + 1;
        \\LOAD INTO '$B/param.csv' AS SELECT id FROM '$B/n.csv' ORDER BY id LIMIT $n OFFSET $n - 1;
        \\LOAD INTO '$B/let.csv' AS SELECT id FROM '$B/n.csv' ORDER BY id DESC LIMIT $m;
        \\LOAD INTO '$B/fetch.csv' AS SELECT id FROM '$B/n.csv' ORDER BY id OFFSET 1 ROWS FETCH FIRST 2 * 1 ROWS ONLY;
        \\LOAD INTO '$B/offset.csv' AS SELECT id FROM '$B/n.csv' ORDER BY id OFFSET 3;
        \\LOAD INTO '$B/cte.csv' AS WITH c AS (SELECT id FROM '$B/n.csv' ORDER BY id LIMIT $n + 0) SELECT * FROM c;
        \\FOR EACH ROW OF (SELECT id FROM '$B/n.csv' WHERE id = 3) AS (k)
        \\  LOAD INTO '$B/loop.csv' AS SELECT id FROM '$B/n.csv' ORDER BY id LIMIT $k;
        \\END FOR;
        \\LET top = (SELECT id FROM '$B/n.csv' ORDER BY id DESC LIMIT $n - 1);
        \\LOAD INTO '$B/scalar.csv' AS SELECT $top AS t;
        \\FOR EACH ROW OF (SELECT id FROM '$B/n.csv' ORDER BY id LIMIT $n) AS (k)
        \\  LOAD INTO IDENTIFIER('$B/d_' || $k || '.csv') AS SELECT $k AS k;
        \\END FOR;
    , 1, &.{});
    try expectFile(&tmp, "scalar.csv", "t\n5\n");
    try expectFile(&tmp, "d_1.csv", "k\n1\n");
    try expectFile(&tmp, "d_2.csv", "k\n2\n");
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("d_3.csv", .{}));
    try expectFile(&tmp, "param.csv", "id\n2\n3\n");
    try expectFile(&tmp, "let.csv", "id\n5\n4\n3\n");
    try expectFile(&tmp, "fetch.csv", "id\n2\n3\n");
    try expectFile(&tmp, "offset.csv", "id\n4\n5\n");
    try expectFile(&tmp, "cte.csv", "id\n1\n2\n");
    try expectFile(&tmp, "loop.csv", "id\n1\n2\n3\n");

    try expectRefusedAlike(alloc, &tmp, "SELECT id FROM '$B/n.csv' LIMIT 1 - 2;", "LIMIT must not be negative, got -1");
}

test "limit: plain (unfused) limit takes the first N; offset past the end empties" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const first2 = try runToString(alloc, &tmp, "id\n1\n2\n3\n", "SELECT * FROM '$IN' LIMIT 2");
    defer alloc.free(first2);
    try std.testing.expectEqualStrings("id\n1\n2\n", first2);
    const none = try runToString(alloc, &tmp, "id\n1\n2\n3\n", "SELECT * FROM '$IN' LIMIT 5 OFFSET 100");
    defer alloc.free(none);
    try std.testing.expectEqualStrings("id\n", none);
}

test "a WHERE FALSE or NULL whatever the row reads no row of a CSV, Parquet or JSON file and keeps its columns; a global aggregate still gives its row" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    var input = std.array_list.Managed(u8).init(a);
    try input.appendSlice("id,v\n");
    for (0..3000) |i| try input.writer().print("{d},{d}\n", .{ i, i % 7 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    var diag: Diag = .{};
    _ = try exec(alloc, try std.mem.replaceOwned(u8, a,
        \\LOAD INTO '$B/in.parquet' AS SELECT CAST(id AS INT) AS id, CAST(v AS INT) AS v FROM '$B/in.csv';
        \\LOAD INTO '$B/in.jsonl' AS SELECT CAST(id AS INT) AS id, CAST(v AS INT) AS v FROM '$B/in.csv';
    , "$B", base), .{ .log = .{ .quiet = true } }, &diag);

    for ([_][]const u8{ "in.csv", "in.parquet", "in.jsonl" }) |file| {
        for ([_][]const u8{ "false", "1 = 0", "NULL", "$p", "1 = 0 AND v > 3", "v > 3 AND $p" }) |where| {
            errdefer std.debug.print("{s} WHERE {s}\n", .{ file, where });
            const script = try std.fmt.allocPrint(a,
                \\PARAM p BOOL DEFAULT true;
                \\LOAD INTO '{0s}/out.csv' AS SELECT id, v FROM '{0s}/{1s}' WHERE {2s};
                \\LOAD INTO '{0s}/agg.csv' AS SELECT COUNT(*) AS n, SUM(v) AS s FROM '{0s}/{1s}' WHERE {2s};
            , .{ base, file, where });
            for ([_]usize{ 1, 4 }) |threads| {
                var summary: basalt.obs.Summary = .{ .run_id = 0 };
                _ = try exec(alloc, script, .{ .threads = threads, .params = &.{.{ .key = "p", .val = "false" }}, .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
                try std.testing.expectEqual(@as(u64, 0), summary.rows_read);
                try std.testing.expectEqualStrings("id,v\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16));
                try std.testing.expectEqualStrings("n,s\n0,\n", try tmp.dir.readFileAlloc(a, "agg.csv", 1 << 16));
            }
        }
    }
    var summary: basalt.obs.Summary = .{ .run_id = 0 };
    _ = try exec(alloc, try std.fmt.allocPrint(a, "LOAD INTO '{0s}/agg.csv' AS SELECT v, COUNT(*) AS n FROM '{0s}/in.parquet' GROUP BY v HAVING false;", .{base}), .{ .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
    try std.testing.expectEqualStrings("v,n\n", try tmp.dir.readFileAlloc(a, "agg.csv", 1 << 16));
}

test "limit: a fraction rounds as PostgreSQL casts it; a negative one is refused" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT * FROM '$IN' LIMIT 2.5", .want = "id\n1\n2\n3\n" },
        .{ .q = "SELECT * FROM '$IN' LIMIT 1.4999 OFFSET 1.5", .want = "id\n3\n" },
        .{ .q = "SELECT * FROM '$IN' LIMIT -0.4", .want = "id\n" },
        .{ .q = "SELECT * FROM '$IN' LIMIT CAST(2.5 AS FLOAT)", .want = "id\n1\n2\n" },
        .{ .q = "SELECT * FROM '$IN' LIMIT CAST(1.5 AS DECIMAL(3,1))", .want = "id\n1\n2\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, "id\n1\n2\n3\n4\n", c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
    try expectRefusedAlike(alloc, &tmp, "SELECT 1 AS id LIMIT CAST(-1.5 AS DECIMAL(3,1));", "LIMIT must not be negative, got -2");
}

test "csv: a column with no value in the whole file compares and unifies with any type, as a NULL does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "empty.csv", .data = "k\n" });
    try tmp.dir.writeFile(.{ .sub_path = "nulls.csv", .data = "k,n\n1,\n2,\n" });
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT id FROM '$IN' WHERE id NOT IN (SELECT k FROM '$B/empty.csv')", .want = "id\n1\n2\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE id NOT IN (SELECT n FROM '$B/nulls.csv')", .want = "id\n" },
        .{ .q = "SELECT t.id, n.k FROM '$IN' t LEFT JOIN '$B/nulls.csv' n ON t.id = n.n", .want = "id,k\n1,\n2,\n" },
        .{ .q = "SELECT id FROM '$IN' UNION ALL SELECT n FROM '$B/nulls.csv'", .want = "id\n1\n2\n\n\n" },
        .{ .q = "SELECT k, coalesce(n, 0) + 1 AS c FROM '$B/nulls.csv'", .want = "k,c\n1,1\n2,1\n" },
    };
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const got = try runToString(alloc, &tmp, "id\n1\n2\n", q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "join: an empty build side drops all rows (inner) and null-fills (left)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,code\n1,A\n2,B\n" });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "code,label\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/inner.csv' AS WITH labels AS (SELECT * FROM '{s}/lookup.csv') " ++
        "SELECT t.id, l.label FROM '{s}/in.csv' t JOIN labels l ON t.code = l.code;\n" ++
        "LOAD INTO '{s}/left.csv' AS WITH labels AS (SELECT * FROM '{s}/lookup.csv') " ++
        "SELECT t.id, l.label FROM '{s}/in.csv' t LEFT JOIN labels l ON t.code = l.code;", .{ base, base, base, base, base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{}, &rdiag);
    const inner = try tmp.dir.readFileAlloc(alloc, "inner.csv", 1 << 20);
    defer alloc.free(inner);
    try std.testing.expectEqualStrings("id,label\n", inner);
    const left = try tmp.dir.readFileAlloc(alloc, "left.csv", 1 << 20);
    defer alloc.free(left);
    try std.testing.expectEqualStrings("id,label\n1,\n2,\n", left);
}

test "join: two-key ON matches on both columns" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,day,code\n1,mon,A\n2,tue,A\n3,mon,B\n" });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "day,code,label\nmon,A,first\ntue,A,second\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const lookup_path = try std.fs.path.join(alloc, &.{ base, "lookup.csv" });
    defer alloc.free(lookup_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS\nWITH labels AS (SELECT * FROM '{s}')\n" ++
            "SELECT t.id, l.label FROM '{s}' t JOIN labels l ON t.code = l.code AND l.day = t.day;",
        .{ out_path, lookup_path, in_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,label\n1,first\n2,second\n", out);
}

test "join: computed keys of bare columns take their side from where the columns are, in either order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "sheet.csv", .data = "cr,flag\n1005,yes\n1048,no\n" });
    try tmp.dir.writeFile(.{ .sub_path = "centers.csv", .data = "cc_code,cc_name\n1005  ,North\n1048  ,South\n2000  ,West\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const sheet = try std.fs.path.join(alloc, &.{ base, "sheet.csv" });
    defer alloc.free(sheet);
    const centers = try std.fs.path.join(alloc, &.{ base, "centers.csv" });
    defer alloc.free(centers);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    for ([_][]const u8{ "trim(cc_code) = CAST(cr AS varchar)", "CAST(cr AS varchar) = trim(cc_code)" }) |on| {
        const script = try std.fmt.allocPrint(
            alloc,
            "LOAD INTO '{s}' AS\nWITH base AS (SELECT * FROM '{s}' WHERE trim(cc_code) <> '2000')\n" ++
                "SELECT * FROM '{s}' INNER JOIN base ON {s};",
            .{ out_path, centers, sheet, on },
        );
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings("cr,flag,cc_code,cc_name\n1005,yes,1005  ,North\n1048,no,1048  ,South\n", out);
    }
}

test "join: bare column keys take their side from where the columns are, in either order, under a narrowed read" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,t,v\n1,10,a\n2,20,b\n3,30,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "rk,rt,rv,pad\n1,10,x,p\n3,99,y,p\n" });
    try tmp.dir.writeFile(.{ .sub_path = "g.csv", .data = "gk,gname\nx,ex\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const cases = [_]struct { sql: []const u8, want: []const u8 }{
        .{ .sql = "SELECT k, rv FROM '{s}/l.csv' l LEFT JOIN '{s}/r.csv' r ON rk = k AND rt = t ORDER BY k", .want = "k,rv\n1,x\n2,\n3,\n" },
        .{ .sql = "SELECT k, rv FROM '{s}/l.csv' l LEFT JOIN '{s}/r.csv' r ON k = rk AND rt = t ORDER BY k", .want = "k,rv\n1,x\n2,\n3,\n" },
        .{ .sql = "SELECT k, rv FROM '{s}/l.csv' l LEFT JOIN '{s}/r.csv' r ON rk = k AND rv <> 'x' ORDER BY k", .want = "k,rv\n1,\n2,\n3,y\n" },
        .{ .sql = "SELECT k, rv FROM '{s}/l.csv' l LEFT JOIN '{s}/r.csv' r ON rk = k AND rv <> 'x' AND rt > t ORDER BY k", .want = "k,rv\n1,\n2,\n3,y\n" },
        .{ .sql = "SELECT k, rv FROM '{s}/l.csv' l RIGHT JOIN '{s}/r.csv' r ON rk = k AND rv <> 'x' ORDER BY rv", .want = "k,rv\n,x\n3,y\n" },
        .{ .sql = "SELECT v, rv FROM '{s}/l.csv' l JOIN '{s}/r.csv' r ON rk = k ORDER BY v", .want = "v,rv\na,x\nc,y\n" },
        .{ .sql = "SELECT k, gname FROM '{s}/l.csv' l LEFT JOIN '{s}/r.csv' r ON (rk = k), '{s}/g.csv' g WHERE rv = gk", .want = "k,gname\n1,ex\n" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.sql, "{s}", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS {s};", .{ out_path, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "LIKE over a column: a piece across two rows is no match, NULL stays NULL, anchored, multi-piece, _ and NOT LIKE" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,s\n1,abc\n2,ab\n3,cde\n4,NULL\n5,xbcx\n6,special requests here\n7,requests special\n8,_bc_\n";
    const out = try runToString(alloc, &tmp, input,
        \\SELECT id, t LIKE '%bc%' AS a, t LIKE '%special%requests%' AS b, t NOT LIKE '%bc%' AS c,
        \\       t LIKE 'ab%' AS d, t LIKE '%de' AS e, t LIKE 'abc' AS f, t LIKE '_bc_' AS g
        \\FROM (SELECT id, nullif(s, 'NULL') AS t FROM '$IN') x ORDER BY id
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings(
        \\id,a,b,c,d,e,f,g
        \\1,true,false,false,true,false,true,false
        \\2,false,false,true,true,false,false,false
        \\3,false,false,true,false,true,false,false
        \\4,,,,,,,
        \\5,true,false,false,false,false,false,true
        \\6,false,true,true,false,false,false,false
        \\7,false,false,true,false,false,false,false
        \\8,true,false,false,false,false,false,true
        \\
    , out);
}

test "aggregate: SUM over text is exact, typed by the sampled scale; AVG stays FLOAT" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "g,s,i,u\na,\"1.5\",\"9007199254740993\",1_000\na,\"2.25\",\"1\",2\nb,\"3\",\"2\",3\n";
    const out = try runToString(alloc, &tmp, input, "SELECT g, SUM(s) AS s, SUM(i) AS i, AVG(s) AS a, MAX(u) AS u FROM '$IN' GROUP BY g ORDER BY g");
    defer alloc.free(out);
    try std.testing.expectEqualStrings("g,s,i,a,u\na,3.75,9007199254740994,1.875,2\nb,3.00,2,3,3\n", out);
    const win = try runToString(alloc, &tmp, input, "SELECT g, SUM(s) OVER (PARTITION BY g) AS w, SUM(i) OVER (PARTITION BY g) AS wi FROM '$IN' ORDER BY g, w");
    defer alloc.free(win);
    try std.testing.expectEqualStrings("g,w,wi\na,3.75,9007199254740994\na,3.75,9007199254740994\nb,3.00,2\n", win);
}

test "aggregate: SUM over text refuses what it cannot add exactly, naming the CAST that can" {
    const alloc = std.testing.allocator;
    var late: std.Io.Writer.Allocating = .init(alloc);
    defer late.deinit();
    try late.writer.writeAll("s\n");
    for (0..1100) |_| try late.writer.writeAll("\"1.5\"\n");
    try late.writer.writeAll("\"1.255\"\n");
    const cases = [_]struct { input: []const u8, want: []const u8 }{
        .{ .input = late.written(), .want = "'1.255' has 3 decimal places, more than the 1" },
        .{ .input = "s\n\"1\"\n\"1e3\"\n", .want = "sum CAST(x AS FLOAT)" },
        .{ .input = "s\n\"1\"\n\"nan\"\n", .want = "sum CAST(x AS FLOAT)" },
        .{ .input = "s\n\"1\"\n\"abc\"\n", .want = "'abc' is not a number" },
    };
    for (cases) |c| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = c.input });
        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT SUM(s) AS s FROM '{s}/in.csv';", .{ base, base });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        if (exec(alloc, script, .{ .log = .{ .quiet = true } }, &rdiag)) |_| return error.TestUnexpectedResult else |_| {}
        if (std.mem.indexOf(u8, rdiag.msg, c.want) == null) {
            std.debug.print("want `{s}` in `{s}`\n", .{ c.want, rdiag.msg });
            return error.TestUnexpectedResult;
        }
    }
}

test "join: an outer join's ON beyond its keys picks matching pairs and keeps the rest unmatched" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "sales.csv", .data = "id,product,sold_on\n1,A,2026-01-10\n2,A,2026-02-15\n3,B,2026-03-05\n4,C,2026-01-01\n" });
    try tmp.dir.writeFile(.{ .sub_path = "prices.csv", .data = "product,valid_from,valid_to,price\nA,2026-01-01,2026-01-31,10\nA,2026-02-01,2026-12-31,12\nB,2026-01-01,2026-02-28,7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const sales = try std.fs.path.join(alloc, &.{ base, "sales.csv" });
    defer alloc.free(sales);
    const prices = try std.fs.path.join(alloc, &.{ base, "prices.csv" });
    defer alloc.free(prices);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const cases = .{
        .{
            "SELECT s.id, p.price FROM '{s}' s LEFT JOIN '{s}' p ON p.product = s.product AND CAST(s.sold_on AS DATE) BETWEEN CAST(p.valid_from AS DATE) AND CAST(p.valid_to AS DATE) ORDER BY s.id",
            "id,price\n1,10\n2,12\n3,\n4,\n",
        },
        .{
            "SELECT p.price, s.id FROM '{s}' s RIGHT JOIN '{s}' p ON p.product = s.product AND p.price > 9 ORDER BY p.price, s.id",
            "price,id\n7,\n10,1\n10,2\n12,1\n12,2\n",
        },
    };
    inline for (cases) |c| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS " ++ c[0] ++ ";", .{ out_path, sales, prices });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c[1], out);
    }
}

test "asof join: the salary in effect on the admission date, the balance on a day, each comparison, LEFT, ties, nulls, a date against a timestamp, at one lane and four" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "emp.csv", .data = "emp,name,admitted\n1,Ana,2021-03-15\n2,Bruno,2022-01-01\n3,Carla,2020-06-30\n4,Davi,2023-05-10\n5,Eva,\n,Zed,2022-01-01\n" });
    try tmp.dir.writeFile(.{ .sub_path = "sal.csv", .data = "emp,since,salary\n1,2020-01-01,3000\n1,2021-03-15,3500\n1,2022-01-01,4000\n2,2021-06-01,5000\n2,2022-01-01,5200\n2,2022-01-01,5300\n3,2019-01-01,2000\n3,,9999\n,2020-01-01,1\n4,2023-06-01,7000\n" });
    try tmp.dir.writeFile(.{ .sub_path = "bal.csv", .data = "acct,stamp,balance\nA,2024-01-01 09:00:00,100\nA,2024-01-02 00:00:00,150\nA,2024-01-02 18:30:00,120\nB,2024-01-03 12:00:00,50\n" });
    try tmp.dir.writeFile(.{ .sub_path = "ask.csv", .data = "acct,day\nA,2024-01-01\nA,2024-01-02\nA,2024-01-03\nB,2024-01-03\nB,2024-01-04\nC,2024-01-04\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const with = "WITH e AS (SELECT emp, name, CAST(admitted AS DATE) AS admitted FROM '$B/emp.csv'), s AS (SELECT emp, CAST(since AS DATE) AS since, salary FROM '$B/sal.csv') ";
    const bal = "WITH k AS (SELECT acct, CAST(day AS DATE) AS day FROM '$B/ask.csv'), b AS (SELECT acct, CAST(stamp AS TIMESTAMP) AS stamp, balance FROM '$B/bal.csv') ";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF LEFT JOIN s ON e.emp = s.emp AND e.admitted >= s.since ORDER BY e.name", .want = "name,salary\nAna,3500\nBruno,5300\nCarla,2000\nDavi,\nEva,\nZed,\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF JOIN s ON e.emp = s.emp AND e.admitted >= s.since ORDER BY e.name", .want = "name,salary\nAna,3500\nBruno,5300\nCarla,2000\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF LEFT JOIN s ON e.emp = s.emp AND e.admitted > s.since ORDER BY e.name", .want = "name,salary\nAna,3000\nBruno,5000\nCarla,2000\nDavi,\nEva,\nZed,\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF LEFT JOIN s ON s.emp = e.emp AND s.since >= e.admitted ORDER BY e.name", .want = "name,salary\nAna,3500\nBruno,5200\nCarla,\nDavi,7000\nEva,\nZed,\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF JOIN s ON e.emp = s.emp AND e.admitted < s.since ORDER BY e.name", .want = "name,salary\nAna,4000\nDavi,7000\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF LEFT JOIN s ON e.emp = s.emp AND e.admitted >= s.since AND s.salary < 4000 ORDER BY e.name", .want = "name,salary\nAna,3500\nBruno,\nCarla,2000\nDavi,\nEva,\nZed,\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF LEFT JOIN s ON e.emp = s.emp AND e.admitted >= s.since AND e.name <> 'Ana' ORDER BY e.name", .want = "name,salary\nAna,\nBruno,5300\nCarla,2000\nDavi,\nEva,\nZed,\n" },
        .{ .q = with ++ "SELECT e.name, s.salary FROM e ASOF JOIN s ON e.admitted >= s.since ORDER BY e.name", .want = "name,salary\nAna,3500\nBruno,5300\nCarla,1\nDavi,5300\nZed,5300\n" },
        .{ .q = with ++ "SELECT name, salary FROM e ASOF JOIN (SELECT emp, since AS admitted, salary FROM s) x USING (emp, admitted) ORDER BY name", .want = "name,salary\nAna,3500\nBruno,5300\nCarla,2000\n" },
        .{ .q = with ++ "SELECT count(*) AS n, count(s.salary) AS m, sum(s.salary) AS total FROM e ASOF LEFT JOIN s ON e.emp = s.emp AND e.admitted >= s.since", .want = "n,m,total\n6,3,10800\n" },
        .{ .q = bal ++ "SELECT k.acct, k.day, b.balance FROM k ASOF LEFT JOIN b ON k.acct = b.acct AND k.day >= b.stamp ORDER BY k.acct, k.day", .want = "acct,day,balance\nA,2024-01-01,\nA,2024-01-02,150\nA,2024-01-03,120\nB,2024-01-03,\nB,2024-01-04,50\nC,2024-01-04,\n" },
        .{ .q = bal ++ "SELECT k.acct, k.day, b.balance FROM k ASOF JOIN b ON b.acct = k.acct AND b.stamp > k.day ORDER BY k.acct, k.day", .want = "acct,day,balance\nA,2024-01-01,100\nA,2024-01-02,120\nB,2024-01-03,50\n" },
    };
    for ([_]usize{ 1, 4 }) |threads| for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = threads });
        defer alloc.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("query: {s}\n", .{c.q});
            return e;
        };
    };

    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/out.csv' AS " ++ with ++ "SELECT e.name FROM e ASOF JOIN s ON e.emp = s.emp AND e.admitted >= s.since AND e.emp <> s.salary;", "reads the right side's `salary` beside the left row");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/out.csv' AS " ++ with ++ "SELECT e.name FROM e ASOF JOIN s ON e.emp = s.emp AND e.name >= s.since;", "the ASOF JOIN's inequality compares `name` (string) with `since` (date)");
}

test "GROUP BY two tables' columns of one name keeps them apart wherever the query names them" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "id,s\n1,a\n2,b\n3,b\n4,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "id,s\n1,x\n2,y\n3,y\n4,a\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT r.s, l.s, count(*) AS n $F GROUP BY l.s, r.s ORDER BY l.s", .want = "s,s_r,n\nx,a,1\ny,b,2\na,c,1\n" },
        .{ .q = "SELECT l.s AS a, r.s AS b, count(*) AS n $F GROUP BY l.s, r.s ORDER BY r.s", .want = "a,b,n\nc,a,1\na,x,1\nb,y,2\n" },
        .{ .q = "SELECT r.s, count(*) AS n $F GROUP BY l.s, r.s HAVING l.s < 'c' ORDER BY 1", .want = "s,n\nx,1\ny,2\n" },
        .{ .q = "SELECT l.s || r.s AS u, max(l.s) AS m, count(*) AS n $F GROUP BY 1, l.s, r.s ORDER BY l.s DESC", .want = "u,m,n\nca,c,1\nby,b,2\nax,a,1\n" },
        .{ .q = "SELECT l.s AS a, r.s AS b, rank() OVER (ORDER BY l.s DESC) AS k, count(*) AS n $F GROUP BY l.s, r.s ORDER BY k", .want = "a,b,k,n\nc,a,1,1\nb,y,2,2\na,x,3,1\n" },
        .{ .q = "SELECT r.s, l.s, grouping(r.s) AS g, count(*) AS n $F WHERE l.s < 'c' GROUP BY ROLLUP (l.s, r.s) ORDER BY g, l.s", .want = "s,s_r,g,n\nx,a,0,1\ny,b,0,2\n,a,1,1\n,b,1,2\n,,1,3\n" },
        .{ .q = "SELECT DISTINCT r.s, count(*) AS n $F GROUP BY l.s, r.s ORDER BY r.s", .want = "s,n\na,1\nx,1\ny,2\n" },
    };
    for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        const from = try std.fmt.allocPrint(alloc, "FROM '{0s}/l.csv' l JOIN '{0s}/r.csv' r ON l.id = r.id", .{base});
        defer alloc.free(from);
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$F", from);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = threads });
        defer alloc.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("query: {s}\n", .{c.q});
            return e;
        };
    };
}

test "a column of one table is never read as another's of its name, nor as an alias of its name, by an aggregate, a window or a sort" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "x.csv", .data = "a,b,v\n1,1,1\n2,2,2\n3,3,3\n4,4,4\n" });
    try tmp.dir.writeFile(.{ .sub_path = "y.csv", .data = "a,c,b,v\n10,1,5,10\n20,2,6,20\n30,3,7,30\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT b % 2 AS v, sum(v) AS s FROM '$B/x.csv' GROUP BY 1 ORDER BY 1", .want = "v,s\n0,6\n1,4\n" },
        .{ .q = "SELECT b % 2 AS v, sum(x.v) AS s FROM '$B/x.csv' x GROUP BY 1 ORDER BY 1", .want = "v,s\n0,6\n1,4\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(y.a) AS s1, sum(x.a) AS s0 $F GROUP BY 1 ORDER BY 1", .want = "k,s1,s0\n0,20,2\n1,40,4\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(y.v) AS s1, sum(x.v) AS s0 $F GROUP BY 1 ORDER BY 1", .want = "k,s1,s0\n0,20,2\n1,40,4\n" },
        .{ .q = "SELECT y.a, sum(x.a) AS s, y.b % 2 AS k $F GROUP BY 1, 3 ORDER BY 1", .want = "a,s,k\n10,1,1\n20,2,0\n30,3,1\n" },
        .{ .q = "SELECT y.b % 2 AS a, sum(x.a) AS s $F GROUP BY 1 ORDER BY 1", .want = "a,s\n0,2\n1,4\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(y.a) AS s1 $F GROUP BY 1 HAVING sum(x.a) > 2 ORDER BY 1", .want = "k,s1\n1,40\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(y.a + x.a) AS s $F GROUP BY 1 ORDER BY 1", .want = "k,s\n0,22\n1,44\n" },
        .{ .q = "SELECT y.b % 2 AS k, max(y.a) AS s, count(DISTINCT x.a) AS d, min(x.a) AS m $F GROUP BY ROLLUP(y.b % 2) ORDER BY 1 NULLS LAST", .want = "k,s,d,m\n0,20,1,2\n1,30,2,1\n,30,3,1\n" },
        .{ .q = "SELECT y.b % 2 AS k, arg_max(y.a, x.a) AS s, arg_max(x.a, y.a) AS t $F GROUP BY 1 ORDER BY 1", .want = "k,s,t\n0,20,2\n1,30,3\n" },
        .{ .q = "SELECT y.a, x.a, sum(x.a) OVER (ORDER BY y.a) AS w $F ORDER BY 1", .want = "a,a_r,w\n10,1,1\n20,2,3\n30,3,6\n" },
        .{ .q = "SELECT x.a, y.a, y.a + x.a AS t, row_number() OVER (ORDER BY x.a DESC) AS w $F ORDER BY 1", .want = "a,a_r,t,w\n1,10,11,3\n2,20,22,2\n3,30,33,1\n" },
        .{ .q = "SELECT y.b, row_number() OVER (ORDER BY y.a) AS w $F ORDER BY x.b DESC", .want = "b,w\n7,3\n6,2\n5,1\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(y.b) AS s1, count(*) AS n $F GROUP BY 1, x.b ORDER BY 2", .want = "k,s1,n\n1,5,1\n0,6,1\n1,7,1\n" },
        .{ .q = "SELECT b % 2 AS q, sum(q) AS s FROM '$B/x.csv' GROUP BY 1 ORDER BY 1", .want = "q,s\n0,0\n1,2\n" },
        .{ .q = "SELECT b % 2 AS v, max(v) - min(v) AS r FROM '$B/x.csv' GROUP BY 1 HAVING sum(v) > 4 ORDER BY sum(v) DESC", .want = "v,r\n0,2\n" },
        .{ .q = "SELECT b % 2 AS v, count(*) AS n FROM '$B/x.csv' GROUP BY 1 ORDER BY sum(v) DESC", .want = "v,n\n0,2\n1,2\n" },
        .{ .q = "SELECT b % 2 AS v, sum(v) AS s, sum(sum(v)) OVER () AS t FROM '$B/x.csv' GROUP BY 1 ORDER BY 1", .want = "v,s,t\n0,6,10\n1,4,10\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(y.v) AS s1 $F GROUP BY 1 ORDER BY sum(x.v) DESC", .want = "k,s1\n1,40\n0,20\n" },
        .{ .q = "SELECT y.b % 2 AS k, sum(c) AS s $F GROUP BY 1 ORDER BY 1", .want = "k,s\n0,2\n1,4\n" },
        .{ .q = "SELECT y.a, row_number() OVER (ORDER BY y.c) AS w FROM (SELECT a, 5 - a AS r FROM '$B/x.csv') x JOIN (SELECT 100 - a AS a, c FROM '$B/y.csv') y ON y.c = x.a ORDER BY x.a DESC", .want = "a,w\n70,3\n80,2\n90,1\n" },
        .{ .q = "SELECT x.a, row_number() OVER (ORDER BY y.c) AS w FROM '$B/x.csv' x JOIN (SELECT 100 - a AS a, c FROM '$B/y.csv') y ON y.c = x.a ORDER BY y.a", .want = "a,w\n3,3\n2,2\n1,1\n" },
        .{ .q = "SELECT y.a, row_number() OVER (ORDER BY y.c) AS w FROM '$B/x.csv' x JOIN (SELECT 100 - a AS a, c FROM '$B/y.csv') y ON y.c = x.a ORDER BY x.a * -1", .want = "a,w\n70,3\n80,2\n90,1\n" },
        .{ .q = "SELECT y.a % 20 AS v, y.v AS b, sum(y.v) AS s $F GROUP BY y.a % 20, y.v ORDER BY 2", .want = "v,b,s\n10,10,10\n0,20,20\n10,30,30\n" },
        .{ .q = "SELECT v AS k, a % 3 AS v, sum(v) AS s FROM '$B/x.csv' GROUP BY v, a % 3 ORDER BY 1", .want = "k,v,s\n1,1,1\n2,2,2\n3,0,3\n4,1,4\n" },
        .{ .q = "SELECT v AS k, a % 3 AS v, sum(v) AS s FROM '$B/x.csv' GROUP BY a % 3, v ORDER BY 1", .want = "k,v,s\n1,1,1\n2,2,2\n3,0,3\n4,1,4\n" },
        .{ .q = "SELECT x.b % 2 AS a, x.a AS v, sum(x.a) AS s $F GROUP BY 1, 2 ORDER BY 2", .want = "a,v,s\n1,1,1\n0,2,2\n1,3,3\n" },
        .{ .q = "SELECT y.v AS v, count(*) AS n, sum(x.v) AS s $F GROUP BY 1 ORDER BY 1 DESC", .want = "v,n,s\n30,1,3\n20,1,2\n10,1,1\n" },
    };
    for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        const from = try std.mem.replaceOwned(u8, alloc, c.q, "$F", "FROM '$B/x.csv' x JOIN '$B/y.csv' y ON y.c = x.a");
        defer alloc.free(from);
        const q = try std.mem.replaceOwned(u8, alloc, from, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        errdefer std.debug.print("query: {s}\n", .{c.q});
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = threads });
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    };
    for ([_][2][]const u8{ .{ "sum(v)", "column reference `v` is ambiguous" }, .{ "sum(x.c)", "unknown column `x.c`" } }) |r| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS SELECT y.b % 2 AS k, {s} AS s FROM '$B/x.csv' x JOIN '$B/y.csv' y ON y.c = x.a GROUP BY 1;", .{r[0]});
        defer alloc.free(script);
        try expectRefusedAlike(alloc, &tmp, script, r[1]);
    }
}

test "join: an ON with no `=` key runs as a nested-loop or range join, of any kind" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "sales.csv", .data = "id,sold_on\n1,2026-01-10\n2,2026-02-15\n3,2025-12-31\n4,2026-03-01\n" });
    try tmp.dir.writeFile(.{ .sub_path = "periods.csv", .data = "name,starts,ends\nJan,2026-01-01,2026-01-31\nFeb,2026-02-01,2026-02-28\nMar,2026-03-01,2026-03-31\n" });
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "v\n1\n5\n9\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "w\n3\n7\n" });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "lo,hi\n0,2\n4,6\n20,30\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const cases = .{
        .{
            "SELECT s.id, p.name FROM '{s}/sales.csv' s LEFT JOIN '{s}/periods.csv' p ON CAST(s.sold_on AS DATE) BETWEEN CAST(p.starts AS DATE) AND CAST(p.ends AS DATE) ORDER BY s.id",
            "id,name\n1,Jan\n2,Feb\n3,\n4,Mar\n",
        },
        .{
            "SELECT a.v, b.w FROM '{s}/a.csv' a JOIN '{s}/b.csv' b ON a.v < b.w ORDER BY a.v, b.w",
            "v,w\n1,3\n1,7\n5,7\n",
        },
        .{
            "SELECT a.v, c.lo FROM '{s}/a.csv' a FULL JOIN '{s}/c.csv' c ON a.v BETWEEN c.lo AND c.hi ORDER BY a.v, c.lo",
            "v,lo\n1,0\n5,4\n9,\n,20\n",
        },
        .{
            "SELECT a.v, b.w FROM '{s}/a.csv' a RIGHT JOIN '{s}/b.csv' b ON a.v = b.w OR a.v + 2 = b.w ORDER BY b.w",
            "v,w\n1,3\n5,7\n",
        },
    };
    inline for (cases) |c| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS " ++ c[0] ++ ";", .{ out_path, base, base });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c[1], out);
    }
}

test "join: USING lists each shared column once, first, and a full join takes it from either side" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "v,k\n10,1\n20,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "k,w\n2,x\n3,y\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const a = try std.fs.path.join(alloc, &.{ base, "a.csv" });
    defer alloc.free(a);
    const b = try std.fs.path.join(alloc, &.{ base, "b.csv" });
    defer alloc.free(b);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const cases = .{
        .{ "SELECT * FROM '{s}' a JOIN '{s}' b USING (k)", "k,v,w\n2,20,x\n" },
        .{ "SELECT * FROM '{s}' a FULL JOIN '{s}' b USING (k) ORDER BY k", "k,v,w\n1,10,\n2,20,x\n3,,y\n" },
    };
    inline for (cases) |c| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS " ++ c[0] ++ ";", .{ out_path, a, b });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c[1], out);
    }
}

test "search: words across the chosen columns, after a select and a join, in ON too" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "orders.csv", .data = "id,cust,note\n1,10,urgent north\n2,11,\n3,10,north pallet\n4,12,south\n" });
    try tmp.dir.writeFile(.{ .sub_path = "custs.csv", .data = "cust,name,region\n10,Acme North,north\n11,Beta,south\n12,Gamma North,east\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const orders = try std.fs.path.join(alloc, &.{ base, "orders.csv" });
    defer alloc.free(orders);
    const custs = try std.fs.path.join(alloc, &.{ base, "custs.csv" });
    defer alloc.free(custs);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const cases = .{
        .{ "SELECT id FROM '{s}' o WHERE search(*, 'NORTH -urgent') ORDER BY id", "id\n3\n", false },
        .{ "SELECT id FROM (SELECT id, note AS memo FROM '{s}') WHERE search(*, 'pallet')", "id\n3\n", false },
        .{ "SELECT id, search(* EXCEPT (note), 'north') AS a, search((note), 'north') AS b FROM '{s}' o ORDER BY id", "id,a,b\n1,false,true\n2,false,false\n3,false,true\n4,false,false\n", false },
        .{ "SELECT o.id FROM '{s}' o JOIN '{s}' c ON c.cust = o.cust WHERE search(c.*, 'north') ORDER BY o.id", "id\n1\n3\n4\n", true },
        .{ "SELECT o.id FROM '{s}' o JOIN '{s}' c ON c.cust = o.cust WHERE search(o.*, 'north') ORDER BY o.id", "id\n1\n3\n", true },
        .{ "SELECT o.id, c.name FROM '{s}' o LEFT JOIN '{s}' c ON c.cust = o.cust AND search(c.*, 'north') ORDER BY o.id", "id,name\n1,Acme North\n2,\n3,Acme North\n4,Gamma North\n", true },
    };
    inline for (cases) |c| {
        const script = if (c[2])
            try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS " ++ c[0] ++ ";", .{ out_path, orders, custs })
        else
            try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS " ++ c[0] ++ ";", .{ out_path, orders });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c[1], out);
    }
}

test "join: duplicate build keys fan out (inner); semi/anti reduce to existence" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,code\n1,A\n2,Z\n" });
    try tmp.dir.writeFile(.{ .sub_path = "lookup.csv", .data = "code,label\nA,x1\nA,x2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/inner.csv' AS WITH labels AS (SELECT * FROM '{s}/lookup.csv') " ++
        "SELECT t.id, l.label FROM '{s}/in.csv' t JOIN labels l ON t.code = l.code;\n" ++
        "LOAD INTO '{s}/semi.csv' AS WITH labels AS (SELECT * FROM '{s}/lookup.csv') " ++
        "SELECT * FROM '{s}/in.csv' t SEMI JOIN labels l ON t.code = l.code;\n" ++
        "LOAD INTO '{s}/anti.csv' AS WITH labels AS (SELECT * FROM '{s}/lookup.csv') " ++
        "SELECT * FROM '{s}/in.csv' t ANTI JOIN labels l ON t.code = l.code;", .{ base, base, base, base, base, base, base, base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{}, &rdiag);
    const inner = try tmp.dir.readFileAlloc(alloc, "inner.csv", 1 << 20);
    defer alloc.free(inner);
    try std.testing.expectEqualStrings("id,label\n1,x1\n1,x2\n", inner);
    const semi = try tmp.dir.readFileAlloc(alloc, "semi.csv", 1 << 20);
    defer alloc.free(semi);
    try std.testing.expectEqualStrings("id,code\n1,A\n", semi);
    const anti = try tmp.dir.readFileAlloc(alloc, "anti.csv", 1 << 20);
    defer alloc.free(anti);
    try std.testing.expectEqualStrings("id,code\n2,Z\n", anti);
}

test "generated sources: SELECT with no FROM and RANGE(lo, hi)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/one.csv' AS SELECT 1 AS x, 'a' AS s;\n" ++
        "LOAD INTO '{s}/r.csv' AS SELECT range AS i FROM RANGE(2, 5) WHERE range != 3;\n", .{ base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{}, &rdiag);

    const one = try tmp.dir.readFileAlloc(alloc, "one.csv", 1 << 20);
    defer alloc.free(one);
    try std.testing.expectEqualStrings("x,s\n1,a\n", one);
    const r = try tmp.dir.readFileAlloc(alloc, "r.csv", 1 << 20);
    defer alloc.free(r);
    try std.testing.expectEqualStrings("i\n2\n4\n", r);
}

test "decimal arithmetic is exact: + - * / stay DECIMAL, / at PostgreSQL's numeric scale" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "a,b\n1.1,0.3\n28875360.09,21199414.08\n",
        \\SELECT CAST(a AS DECIMAL(18,2)) + CAST(b AS DECIMAL(18,2)) AS s,
        \\       CAST(a AS DECIMAL(18,2)) - CAST(b AS DECIMAL(18,2)) AS d,
        \\       CAST(a AS DECIMAL(18,2)) * CAST(b AS DECIMAL(18,2)) AS p,
        \\       CAST(a AS DECIMAL(18,2)) * 3 AS p3,
        \\       CAST(a AS DECIMAL(18,2)) / 2 AS q
        \\FROM '$IN'
    );
    defer alloc.free(got);
    try std.testing.expectEqualStrings("s,d,p,p3,q\n1.40,0.80,0.3300,3.30,0.55000000000000000000\n50074774.17,7675946.01,612140715257016.0672,86626080.27,14437680.045000000000\n", got);
}

test "numeric literals and division over columns answer as PostgreSQL does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "i,f,d,n\n7,0.1,1.25,\n-7,2.5,2.50,1.5\n",
        \\SELECT i / 2 AS h, i * 0.5 AS m, CAST(d AS DECIMAL(10,2)) / 3 AS q, f > 0.1 AS g,
        \\       i < 2.5 AS lt, coalesce(n, 0.0) AS c, i / 2e0 AS fl
        \\FROM '$IN'
    );
    defer alloc.free(got);
    try std.testing.expectEqualStrings("h,m,q,g,lt,c,fl\n3,3.5,0.41666666666666666667,false,false,0,3.5\n-3,-3.5,0.83333333333333333333,true,true,1.5,-3.5\n", got);
}

test "table functions: defaults, a join side, two calls with their own CTEs, one calling another" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,g,x,status\n1,a,10,paid\n2,a,20,open\n3,b,30,paid\n4,b,5,paid\n5,c,7,open\n";
    const decls =
        \\CREATE FUNCTION paid(minx INT DEFAULT 0) RETURNS TABLE AS
        \\  SELECT id, g, x FROM '$IN' WHERE status = 'paid' AND x >= $minx;
        \\CREATE FUNCTION byg(k STRING) RETURNS TABLE AS
        \\  WITH s AS (SELECT g, SUM(x) AS t FROM '$IN' GROUP BY g) SELECT t FROM s WHERE g = $k;
        \\CREATE FUNCTION per_g(n INT) RETURNS TABLE AS
        \\  SELECT g, COUNT(*) AS c FROM paid($n) GROUP BY g;
        \\
    ;
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT id, x FROM paid(8) ORDER BY id", .want = "id,x\n1,10\n3,30\n" },
        .{ .q = "SELECT id FROM paid() p WHERE p.g = 'b' ORDER BY id", .want = "id\n3\n4\n" },
        .{ .q = "SELECT a.id, b.id AS bid FROM paid(8) a JOIN paid(25) b ON a.g = b.g", .want = "id,bid\n3,3\n" },
        .{ .q = "SELECT * FROM byg('a') x CROSS JOIN byg('b') y", .want = "t,t_r\n30,35\n" },
        .{ .q = "SELECT * FROM per_g(6) ORDER BY g", .want = "g,c\na,1\nb,1\n" },
    };
    for (cases) |c| {
        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input });
        const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
        defer alloc.free(in_path);
        const d = try std.mem.replaceOwned(u8, alloc, decls, "$IN", in_path);
        defer alloc.free(d);
        const script = try std.fmt.allocPrint(alloc, "{s}LOAD INTO '{s}/out.csv' AS {s};", .{ d, base, c.q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{}, &rdiag);
        const got = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "views: read by name, aliased, joined, called, over another view, and replaced for its query by a CTE of its name" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,g,x,status\n1,a,10,paid\n2,a,20,open\n3,b,30,paid\n4,b,5,paid\n5,c,7,open\n";
    const decls =
        \\CREATE VIEW paid AS SELECT id, g, x FROM '$IN' WHERE status = 'paid';
        \\CREATE VIEW byg AS SELECT g, SUM(x) AS t FROM paid GROUP BY g;
        \\
    ;
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT id FROM paid ORDER BY id", .want = "id\n1\n3\n4\n" },
        .{ .q = "SELECT p.id FROM paid p WHERE p.g = 'b' ORDER BY p.id", .want = "id\n3\n4\n" },
        .{ .q = "SELECT paid.id, b.t FROM paid JOIN byg b ON paid.g = b.g ORDER BY paid.id", .want = "id,t\n1,10\n3,35\n4,35\n" },
        .{ .q = "SELECT count(*) AS n FROM paid()", .want = "n\n3\n" },
        .{ .q = "WITH paid AS (SELECT 9 AS id) SELECT id FROM paid", .want = "id\n9\n" },
        .{ .q = "SELECT a.id, b.id AS bid FROM paid a JOIN paid b ON a.id = b.id + 1 ORDER BY a.id", .want = "id,bid\n4,3\n" },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.q});
        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input });
        const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
        defer alloc.free(in_path);
        const d = try std.mem.replaceOwned(u8, alloc, decls, "$IN", in_path);
        defer alloc.free(d);
        const script = try std.fmt.allocPrint(alloc, "{s}LOAD INTO '{s}/out.csv' AS {s};", .{ d, base, c.q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{}, &rdiag);
        const got = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "a view is refused a column list, a declaration twice without OR REPLACE, and a built-in table source's name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    for ([_]struct { script: []const u8, want: []const u8 }{
        .{ .script = "CREATE VIEW v (a) AS SELECT 1 AS a;\nSELECT * FROM v;", .want = "a view's columns are named in its query" },
        .{ .script = "CREATE VIEW range AS SELECT 1 AS a;\nSELECT * FROM range;", .want = "`range` is a built-in table function and cannot name a view" },
    }) |c| {
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        try std.testing.expectError(error.ParseFailed, parser.parseSource(ar.allocator(), c.script, &pd));
        errdefer std.debug.print("got: {s}\n", .{pd.msg});
        try std.testing.expect(std.mem.indexOf(u8, pd.msg, c.want) != null);
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try expectRefusedAlike(std.testing.allocator, &tmp, "CREATE VIEW v AS SELECT 1 AS a;\nCREATE VIEW v AS SELECT 2 AS a;\nSELECT * FROM v;", "view `v` is already defined — use CREATE OR REPLACE VIEW");
    try expectRefusedAlike(std.testing.allocator, &tmp, "CREATE FUNCTION v() RETURNS TABLE AS SELECT 1 AS a;\nCREATE VIEW v AS SELECT 2 AS a;\nSELECT * FROM v;", "function `v` is already defined — use CREATE OR REPLACE VIEW");
}

test "a view over a Parquet file reads only the columns the query takes, as a plain read does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const write = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/t.parquet' AS SELECT range AS id, range * 2 AS x, 'n' || range AS s FROM range(1000);", .{base});
    defer alloc.free(write);
    var wdiag: Diag = .{};
    _ = try exec(alloc, write, .{}, &wdiag);
    const script = try std.fmt.allocPrint(alloc, "CREATE VIEW t AS SELECT * FROM '{s}/t.parquet';\nLET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS SELECT x FROM t WHERE x > 10;", .{ base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    var cap = try @import("harness.zig").StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const prof = try cap.end(alloc);
    defer alloc.free(prof);
    _ = try res;
    errdefer std.debug.print("{s}\n", .{prof});
    try std.testing.expect(std.mem.indexOf(u8, prof, "Columns read: 1 of 3") != null);
}

test "JSON array lambdas: filter, transform, any, all — elements as themselves, mixed kinds null, nested" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input =
        \\id|tags|items
        \\1|["vip-gold","new","vip-silver"]|[{"sku":"A1","qty":2,"dims":{"w":1}},{"sku":"B2","qty":0}]
        \\2|["new"]|[]
        \\3||[{"sku":"C3","qty":5}]
        \\4|[1,7,12]|[{"sku":"D4","qty":1}]
        \\
    ;
    const got = try runToString(alloc, &tmp, input,
        \\SELECT id,
        \\       json_filter(tags, t -> t LIKE 'vip%') AS vip,
        \\       json_transform(items, i -> json_get(i, 'sku')) AS skus,
        \\       json_transform(items, i -> json_get(i, 'dims')) AS dims,
        \\       json_any(items, i -> CAST(json_get(i, 'qty') AS INT) = 0) AS zero,
        \\       json_all(tags, t -> t = 'new') AS only_new,
        \\       json_filter(tags, t -> t > id + 5) AS big,
        \\       json_transform(items, i -> json_any(tags, t -> t LIKE 'vip%')) AS nested
        \\FROM '$IN' WITH (delimiter = '|') ORDER BY id
    );
    defer alloc.free(got);
    try std.testing.expectEqualStrings(
        \\id,vip,skus,dims,zero,only_new,big,nested
        \\1,"[""vip-gold"",""vip-silver""]","[""A1"",""B2""]","[{""w"":1},null]",true,false,[],"[true,true]"
        \\2,[],[],[],false,true,[],[]
        \\3,,"[""C3""]",[null],false,,,[null]
        \\4,[],"[""D4""]",[null],false,false,[12],[false]
        \\
    , got);
}

test "JOIN LATERAL passes a row's column to a table function as a join on it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "kind,num,prod,qty\no,1,,\no,2,,\no,,,\no,4,,\ni,1,X,5\ni,1,Y,2\ni,2,Z,1\ni,,N,9\n";
    const fns =
        \\CREATE FUNCTION itens(pedido, minq INT DEFAULT 0) RETURNS TABLE AS
        \\  SELECT num AS item_num, prod, qty, $pedido AS eco FROM '$IN' WHERE kind = 'i' AND qty > $minq AND num = $pedido;
        \\CREATE FUNCTION nomes(pedido) RETURNS TABLE AS
        \\  SELECT prod FROM '$IN' WHERE num = $pedido AND kind = 'i';
        \\
    ;
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT o.num, i.prod, i.eco FROM (SELECT num FROM '$IN' WHERE kind = 'o') o CROSS JOIN LATERAL itens(o.num, 1) i ORDER BY o.num, i.prod", .want = "num,prod,eco\n1,X,1\n1,Y,1\n" },
        .{ .q = "SELECT o.num, i.prod FROM (SELECT num FROM '$IN' WHERE kind = 'o') o LEFT JOIN LATERAL itens(o.num) i ON TRUE ORDER BY o.num, i.prod", .want = "num,prod\n1,X\n1,Y\n2,Z\n4,\n,\n" },
        .{ .q = "SELECT o.num, n.prod, n.pedido FROM (SELECT num FROM '$IN' WHERE kind = 'o') o JOIN LATERAL nomes(o.num) n ORDER BY n.prod", .want = "num,prod,pedido\n1,X,1\n1,Y,1\n2,Z,2\n" },
    };
    for (cases) |c| {
        const q = try std.fmt.allocPrint(alloc, "{s}", .{c.q});
        defer alloc.free(q);
        try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input });
        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
        defer alloc.free(in_path);
        const raw = try std.fmt.allocPrint(alloc, "{s}LOAD INTO '{s}/out.csv' AS {s};", .{ fns, base, c.q });
        defer alloc.free(raw);
        const script = try std.mem.replaceOwned(u8, alloc, raw, "$IN", in_path);
        defer alloc.free(script);
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const prog = parser.parseSource(parena.allocator(), script, &pdiag) catch |e| {
            std.debug.print("parse error: {s}\n", .{pdiag.msg});
            return e;
        };
        var rdiag: Diag = .{};
        _ = run(alloc, prog, .{}, &rdiag) catch |e| {
            return e;
        };
        const got = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "sort: the radix fast path keeps input order on ties, honors DESC and multi-key; nulls sort first under DESC" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const desc = try runToString(alloc, &tmp, "i,k\n0,1\n1,0\n2,1\n4,0\n", "SELECT i FROM '$IN' ORDER BY k DESC");
    defer alloc.free(desc);
    try std.testing.expectEqualStrings("i\n0\n2\n1\n4\n", desc);
    const multi = try runToString(alloc, &tmp, "i,k\n0,1\n1,0\n2,1\n4,0\n", "SELECT i FROM '$IN' ORDER BY k, i DESC");
    defer alloc.free(multi);
    try std.testing.expectEqualStrings("i\n4\n1\n2\n0\n", multi);
    const nulls = try runToString(alloc, &tmp, "i,k\n0,1\n1,0\n2,1\n3,\n4,0\n", "SELECT i FROM '$IN' ORDER BY k DESC");
    defer alloc.free(nulls);
    try std.testing.expectEqualStrings("i\n3\n0\n2\n1\n4\n", nulls);
}

test "sort: an ORDER BY past --op-memory spills sorted runs and merges them to the in-memory result" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const Row = struct { id: usize, k: ?u32, s: u32 };
    const n = 5000;
    const rows = try alloc.alloc(Row, n);
    defer alloc.free(rows);
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,k,s\n");
    for (rows, 0..) |*r, i| {
        r.* = .{ .id = i, .k = if (i % 13 == 0) null else @intCast((i * 7919) % 97), .s = @intCast((i * 31) % 50) };
        if (r.k) |k| try in.print("{d},{d},s{d}\n", .{ i, k, r.s }) else try in.print("{d},,s{d}\n", .{ i, r.s });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in.items });
    try tmp.dir.makeDir("spill");

    const Ctx = struct {
        fn less(_: void, a: Row, b: Row) bool {
            if (a.k == null or b.k == null) {
                if (a.k == null and b.k == null) return sLess(a.s, b.s);
                return a.k == null;
            }
            if (a.k.? != b.k.?) return a.k.? > b.k.?;
            return sLess(a.s, b.s);
        }
        fn sLess(x: u32, y: u32) bool {
            var bx: [16]u8 = undefined;
            var by: [16]u8 = undefined;
            const sx = std.fmt.bufPrint(&bx, "s{d}", .{x}) catch unreachable;
            const sy = std.fmt.bufPrint(&by, "s{d}", .{y}) catch unreachable;
            return std.mem.order(u8, sx, sy) == .lt;
        }
    };
    std.mem.sort(Row, rows, {}, Ctx.less);
    var want = std.array_list.Managed(u8).init(alloc);
    defer want.deinit();
    try want.appendSlice("id,k,s\n");
    for (rows) |r| {
        if (r.k) |k| try want.print("{d},{d},s{d}\n", .{ r.id, k, r.s }) else try want.print("{d},,s{d}\n", .{ r.id, r.s });
    }

    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT id, k, s FROM '{s}/in.csv' ORDER BY k DESC, s;", .{ base, base });
    defer alloc.free(script);

    for ([_]usize{ 2 << 30, 1, 20_000 }) |op_memory| {
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{ .op_memory = op_memory, .spill_dir = spill_dir, .log = .{ .quiet = true } }, &rdiag);
        const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
        defer alloc.free(out);
        try std.testing.expectEqualStrings(want.items, out);
        var sd = try tmp.dir.openDir("spill", .{ .iterate = true });
        defer sd.close();
        var it = sd.iterate();
        try std.testing.expect((try it.next()) == null);
    }

    var rdiag: Diag = .{};
    try std.testing.expectError(error.SpillCapExceeded, exec(alloc, script, .{ .op_memory = 1, .spill_dir = spill_dir, .spill_cap = 1024, .log = .{ .quiet = true } }, &rdiag));
}

test "spill: a LIMIT over a spilled sort, join, GROUP BY or DISTINCT gives its disk back before the next statement" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,k,s\n");
    for (0..4000) |i| try in.print("{d},{d},s{d}\n", .{ i, (i * 7919) % 4001, i % 50 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in.items });
    try tmp.dir.makeDir("spill");
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);

    const cases = [_]struct { early: []const u8, full: []const u8 }{
        .{ .early = "SELECT id FROM (SELECT id, k FROM '{0s}/in.csv' ORDER BY k) t WHERE id >= 0 LIMIT 1", .full = "SELECT count(*) AS n FROM (SELECT id FROM '{0s}/in.csv' ORDER BY k)" },
        .{ .early = "SELECT a.id FROM '{0s}/in.csv' a JOIN '{0s}/in.csv' b ON a.k = b.k LIMIT 1", .full = "SELECT count(*) AS n FROM '{0s}/in.csv' a JOIN '{0s}/in.csv' b ON a.k = b.k" },
        .{ .early = "SELECT id FROM (SELECT id, max(k) AS m FROM '{0s}/in.csv' GROUP BY id) t WHERE id >= 0 LIMIT 1", .full = "SELECT count(*) AS n FROM (SELECT id, max(k) AS m FROM '{0s}/in.csv' GROUP BY id)" },
        .{ .early = "SELECT id FROM (SELECT DISTINCT id, k FROM '{0s}/in.csv') t WHERE id >= 0 LIMIT 1", .full = "SELECT count(*) AS n FROM (SELECT DISTINCT id, k FROM '{0s}/in.csv')" },
    };
    inline for (cases) |c| {
        const early = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/early.csv' AS " ++ c.early ++ ";\n", .{base});
        defer alloc.free(early);
        const full = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/out.csv' AS " ++ c.full ++ ";\n", .{base});
        defer alloc.free(full);
        const early_alone = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/out.csv' AS " ++ c.early ++ ";\n", .{base});
        defer alloc.free(early_alone);
        var cap: u64 = 1024;
        for ([_][]const u8{ early_alone, full }) |one| while (true) : (cap *= 2) {
            if (runScriptOpts(alloc, &tmp, one, .{ .threads = 1, .op_memory = 1, .spill_dir = spill_dir, .spill_cap = cap, .log = .{ .quiet = true } })) |out| {
                alloc.free(out);
                break;
            } else |e| try std.testing.expectEqual(error.SpillCapExceeded, e);
        };
        const script = try std.mem.concat(alloc, u8, &.{ early, early, early, full });
        defer alloc.free(script);
        const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = 1, .op_memory = 1, .spill_dir = spill_dir, .spill_cap = cap, .log = .{ .quiet = true } });
        defer alloc.free(out);
        try std.testing.expectEqualStrings("n\n4000\n", out);
    }
}

test "distinct into parquet on one lane: the writer thread and the operator do not share an arena" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,s\n");
    for (0..200_000) |i| try in.print("{d},value_{d}_{d}\n", .{ i, i, (i * 7919) % 100_003 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/d.parquet' AS SELECT DISTINCT s FROM '{0s}/in.csv';\n" ++
        "LOAD INTO '{0s}/out.csv' AS SELECT count(*) AS n FROM '{0s}/d.parquet';", .{base});
    defer alloc.free(script);
    const out = try runScriptOpts(alloc, &tmp, script, .{ .threads = 1, .log = .{ .quiet = true } });
    defer alloc.free(out);
    try std.testing.expectEqualStrings("n\n200000\n", out);
}

test "csv: a quote left open is an error, not every later line read as one field" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try std.testing.expectError(error.PlanFailed, runToString(alloc, &tmp, "id,name\n1,\"open\n2,b\n3,c\n", "SELECT * FROM '$IN'"));
}

test "csv: a leading-zero code past the sample is a mismatch, not a silent int" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var in = std.array_list.Managed(u8).init(alloc);
    defer in.deinit();
    try in.appendSlice("id,code\n");
    for (0..2000) |i| try in.print("{d},{d}\n", .{ i, 1000 + i });
    try in.appendSlice("2000,01310100\n");
    try std.testing.expectError(error.TextTypeMismatch, runToString(alloc, &tmp, in.items, "SELECT * FROM '$IN'"));
}

test "count: a float column past the int range is counted, not converted" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "k,f\n1,1e300\n2,\n3,-1e300\n", "SELECT COUNT(f) AS n, COUNT(*) AS a FROM '$IN'");
    defer alloc.free(got);
    try std.testing.expectEqualStrings("n,a\n2,3\n", got);
}

test "distinct: the single int-key path keeps first occurrences, null included once" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "k,v\n1,2\n2,\n3,1\n4,2\n5,\n6,1\n", "SELECT DISTINCT v FROM '$IN'");
    defer alloc.free(got);
    try std.testing.expectEqualStrings("v\n2\n\n1\n", got);
}

test "join: `b.col` names the right side's column even when the join renamed it `col_r`" {
    const alloc = std.testing.allocator;
    for ([_]usize{ 1, 4 }) |threads| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "id,grp,amt\n1,p,100\n2,q,200\n9,z,900\n" });
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/both.csv' AS
            \\WITH r AS (SELECT id, grp, amt FROM '$B/r.csv')
            \\SELECT a.id, a.amt, b.amt FROM '$B/a.csv' a JOIN r b ON a.id = b.id ORDER BY a.id;
            \\LOAD INTO '$B/filt.csv' AS
            \\WITH r AS (SELECT id, grp, amt FROM '$B/r.csv')
            \\SELECT a.id, b.amt AS bamt, a.amt + b.amt AS tot FROM '$B/a.csv' a LEFT JOIN r b ON a.id = b.id
            \\WHERE b.amt > 150 OR b.amt IS NULL ORDER BY b.amt DESC;
            \\LOAD INTO '$B/agg.csv' AS
            \\WITH r AS (SELECT id, grp, amt FROM '$B/r.csv')
            \\SELECT b.grp, SUM(b.amt) AS sb, SUM(a.amt) AS sa FROM '$B/a.csv' a JOIN r b ON a.id = b.id GROUP BY b.grp ORDER BY b.grp;
            \\LOAD INTO '$B/chain.csv' AS
            \\WITH r AS (SELECT id, amt FROM '$B/r.csv'), s AS (SELECT id, amt FROM '$B/r.csv' WHERE amt >= 200)
            \\SELECT a.id, b.amt, c.amt AS camt FROM '$B/a.csv' a JOIN r b ON a.id = b.id JOIN s c ON b.id = c.id;
            \\LOAD INTO '$B/unaliased.csv' AS
            \\WITH r AS (SELECT id, amt FROM '$B/r.csv')
            \\SELECT a.id, r.amt FROM '$B/a.csv' a JOIN r ON a.id = r.id ORDER BY a.id;
        , threads, &.{});
        try expectFile(&tmp, "both.csv", "id,amt,amt_r\n1,10,100\n2,20,200\n");
        try expectFile(&tmp, "filt.csv", "id,bamt,tot\n3,,\n2,200,220\n");
        try expectFile(&tmp, "agg.csv", "grp,sb,sa\np,100,10\nq,200,20\n");
        try expectFile(&tmp, "chain.csv", "id,amt,camt\n2,200,200\n");
        try expectFile(&tmp, "unaliased.csv", "id,amt\n1,100\n2,200\n");
    }
}

test "join_pushdown: the join's WITH option and the connection's are checked, and a join of files runs as written under either" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "false", "'off'", "true", "'ON'", "0" }) |v| {
        const script = try std.fmt.allocPrint(alloc,
            \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd', join_pushdown = false);
            \\CREATE CONNECTION my TYPE mysql OPTIONS (host = '127.0.0.1', database = 'd', join_pushdown = 'true');
            \\CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = '127.0.0.1', database = 'd', join_pushdown = false);
            \\LOAD INTO '$B/o.csv' AS SELECT a.id, b.amt FROM '$B/a.csv' a JOIN '$B/a.csv' b ON b.id = a.id WITH (join_pushdown = {s}) ORDER BY a.id;
        , .{v});
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, 1, &.{});
        try expectFile(&tmp, "o.csv", "id,amt\n1,10\n2,20\n3,5\n");
    }
}

test "a qualified ORDER BY or DISTINCT ON key sorts by that table's column, not a same-named one before it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,s\n1,b\n2,a\n3,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,s\n1,z\n2,y\n3,x\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/both.csv' AS SELECT b.s, a.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k ORDER BY a.s;
        \\LOAD INTO '$B/right.csv' AS SELECT b.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k ORDER BY a.s DESC;
        \\LOAD INTO '$B/on.csv' AS SELECT DISTINCT ON (a.s) b.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k ORDER BY a.s;
    , 1, &.{});
    try expectFile(&tmp, "both.csv", "s,s_r\ny,a\nz,b\nx,c\n");
    try expectFile(&tmp, "right.csv", "s\nx\nz\ny\n");
    try expectFile(&tmp, "on.csv", "s\ny\nz\nx\n");
}

test "DISTINCT ON keys are input columns: renamed, unprojected, and beside an ORDER BY on another hidden column" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n4,b,50\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/renamed.csv' AS SELECT DISTINCT ON (grp) grp AS k, upper(grp) AS u FROM '$B/d.csv' ORDER BY grp DESC;
        \\LOAD INTO '$B/hidden.csv' AS SELECT DISTINCT ON (grp) id, amt FROM '$B/d.csv';
        \\LOAD INTO '$B/sorted.csv' AS SELECT DISTINCT ON (grp) id FROM '$B/d.csv' ORDER BY amt DESC;
        \\LOAD INTO '$B/output.csv' AS SELECT DISTINCT ON (k) grp AS k, id FROM '$B/d.csv';
        \\LOAD INTO '$B/pair.csv' AS SELECT DISTINCT ON (grp, amt) id FROM '$B/d.csv';
    , 1, &.{});
    try expectFile(&tmp, "renamed.csv", "k,u\nb,B\na,A\n");
    try expectFile(&tmp, "hidden.csv", "id,amt\n1,10\n3,5\n");
    try expectFile(&tmp, "sorted.csv", "id\n4\n2\n");
    try expectFile(&tmp, "output.csv", "k,id\na,1\nb,3\n");
    try expectFile(&tmp, "pair.csv", "id\n1\n2\n3\n4\n");
}

test "union: SELECT * EXCEPT drops a column before the branches are reconciled, so its type never has to agree" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "ua.csv", .data = "id,x\n1,2024-01-01\n" });
    try tmp.dir.writeFile(.{ .sub_path = "ub.csv", .data = "id,x\n2,7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const with_u =
        \\WITH u AS (SELECT id, CAST(x AS DATE) AS x FROM '$B/ua.csv'
        \\           UNION ALL BY NAME SELECT id, CAST(x AS INT) AS x FROM '$B/ub.csv' WITH (schema_from = 'first'))
    ;
    const bad = try std.mem.replaceOwned(u8, alloc, "LOAD INTO '$B/bad.csv' AS " ++ with_u ++ "\nSELECT * FROM u;", "$B", base);
    defer alloc.free(bad);
    var rdiag: Diag = .{};
    try std.testing.expect(std.meta.isError(exec(alloc, bad, .{ .log = .{ .quiet = true } }, &rdiag)));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "no common type") != null);

    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/ok.csv' AS " ++ with_u ++ "\nSELECT * EXCEPT (x) FROM u ORDER BY id;", 1, &.{});
    try expectFile(&tmp, "ok.csv", "id\n1\n2\n");
}

test "week: ISO weeks from Monday, in date_trunc, extract, date_add and date_diff" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/w.csv' AS SELECT
        \\  date_trunc('week', CAST('2026-09-30' AS DATE)) AS wed,
        \\  date_trunc('week', CAST('2026-10-04 23:59:59' AS TIMESTAMP)) AS sun,
        \\  extract('week', CAST('2021-01-01' AS DATE)) AS w53,
        \\  extract('week', CAST('2024-12-30' AS DATE)) AS w1,
        \\  date_diff('week', CAST('2024-01-07' AS DATE), CAST('2024-01-08' AS DATE)) AS crossed,
        \\  date_add('week', 2, CAST('2026-09-30' AS DATE)) AS plus2;
    , 1, &.{});
    try expectFile(&tmp, "w.csv", "wed,sun,w53,w1,crossed,plus2\n2026-09-28 00:00:00,2026-09-28 00:00:00,53,1,1,2026-10-14\n");
}

test "extract's dow, isodow, doy, quarter and isoyear and their spellings, and strftime's names, weekday numbers, day of year, ISO week, padded day and 12-hour clock" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "id,d\n1,2024-12-29\n2,2021-01-03\n3,2024-02-29\n4,\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/f.csv' AS SELECT
        \\  extract(dow FROM DATE '2024-12-29') AS dow, extract(ISODOW FROM DATE '2024-12-29') AS isodow,
        \\  extract(doy FROM TIMESTAMP '2024-12-31 10:00:00') AS doy, extract(quarter FROM DATE '2024-08-01') AS q, extract(isoyear FROM DATE '2021-01-03') AS iy,
        \\  dayofweek(DATE '2024-12-30') AS dw, isodow(DATE '2024-12-30') AS idw, dayofyear(DATE '2024-03-01') AS dy,
        \\  quarter(DATE '2024-12-30') AS qq, isoyear(DATE '2024-12-30') AS iy2, date_part('dow', DATE '2024-12-30') AS dp,
        \\  strftime(TIMESTAMP '2024-12-30 00:05:09', '%a %d %b %Y, %I:%M %p') AS s1, strftime(DATE '2024-03-05', '%A, %e %B (%j) %G-W%V-%u %w') AS s2;
    , 1, &.{});
    try expectFile(&tmp, "f.csv", "dow,isodow,doy,q,iy,dw,idw,dy,qq,iy2,dp,s1,s2\n0,7,366,3,2020,1,1,61,4,2025,1,\"Mon 30 Dec 2024, 12:05 AM\",\"Tuesday,  5 March (065) 2024-W10-2 2\"\n");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/g.csv' AS SELECT id, dayofweek(d) AS dw, isodow(d) AS idw, dayofyear(d) AS dy, quarter(d) AS q, isoyear(d) AS iy, extract(week FROM d) AS w,
        \\  strftime(d, '%a|%B|%e|%j|%G-%V') AS s
        \\FROM (SELECT id, CAST(d AS DATE) AS d FROM '$B/d.csv') ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "g.csv", "id,dw,idw,dy,q,iy,w,s\n1,0,7,364,4,2024,52,Sun|December|29|364|2024-52\n2,0,7,3,1,2020,53,Sun|January| 3|003|2020-53\n3,4,4,60,1,2024,9,Thu|February|29|060|2024-09\n4,,,,,,,\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT extract(quarters FROM CAST(d AS DATE)) AS q FROM '$B/d.csv';", "unknown time unit `quarters`");
    try expectRefusedAlike(alloc, &tmp, "SELECT strptime(d, '%d %b %Y') AS t FROM '$B/d.csv';", "`strptime` does not support `%b`");
    try expectRefusedAlike(alloc, &tmp, "SELECT date_trunc('quarter', CAST(d AS DATE)) AS q FROM '$B/d.csv';", "unknown time unit `quarter`");
}

test "current_date, current_timestamp and current_time are today(), now() and its time of day, one instant a statement; a column so named is read quoted or qualified" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,current_date\n1,2020-01-01\n2,2999-01-01\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/c.csv' AS SELECT id, "current_date" AS col, x.current_date AS qual, current_date = today() AS d,
        \\  current_timestamp = now() AS ts, current_time = CAST(now() AS TIME) AS t, CAST(current_timestamp AS DATE) = CURRENT_DATE AS same_day,
        \\  CAST("current_date" AS DATE) < current_date AS past
        \\FROM '$B/in.csv' x ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "c.csv", "id,col,qual,d,ts,t,same_day,past\n1,2020-01-01,2020-01-01,true,true,true,true,true\n2,2999-01-01,2999-01-01,true,true,true,true,false\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/n.csv' AS SELECT current_date, current_timestamp > TIMESTAMP '2026-01-01 00:00:00' AS later;", 1, &.{});
    const got = try tmp.dir.readFileAlloc(alloc, "n.csv", 1 << 16);
    defer alloc.free(got);
    try std.testing.expect(std.mem.startsWith(u8, got, "current_date,later\n") and std.mem.endsWith(u8, got, ",true\n"));
}

test "ILIKE and NOT ILIKE: LIKE with the text and pattern lowered as lower() lowers them, ASCII, Latin, Greek and Cyrillic, as a filter, a value and a call" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "w.csv", .data = "id,w\n1,ÁRVORE\n2,árvore\n3,Arvore\n4,ΟΔΟΣ\n5,Straße\n6,İstanbul\n7,\n8,ЖУК\n" });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/a.csv' AS SELECT id FROM '$B/w.csv' WHERE w ILIKE 'á%' ORDER BY id;", 4, &.{});
    try expectFile(&tmp, "a.csv", "id\n1\n2\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/n.csv' AS SELECT id FROM '$B/w.csv' WHERE w NOT ILIKE '%R%' ORDER BY id;", 1, &.{});
    try expectFile(&tmp, "n.csv", "id\n4\n6\n8\n");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/v.csv' AS SELECT id, w ILIKE '%οδοσ' AS greek, ilike(w, 'ж%') AS cyr, w ILIKE 'STRASSE' AS ss, w ILIKE 'i%' AS dotted, w ILIKE '_rvore' AS one
        \\FROM '$B/w.csv' ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "v.csv", "id,greek,cyr,ss,dotted,one\n1,false,false,false,false,true\n2,false,false,false,false,true\n3,false,false,false,false,true\n4,true,false,false,false,false\n5,false,false,false,false,false\n6,false,false,false,false,false\n7,,,,,\n8,false,true,false,false,false\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT id FROM '$B/w.csv' WHERE ilike(w);", "`ilike` takes (string, string)");
}

test "random(): a new FLOAT in [0, 1) on every row, in a projection, a filter and an order, never one value for the query" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/r.csv' AS SELECT count(*) AS n, count(DISTINCT r) AS d, min(r) >= 0 AS lo, max(r) < 1 AS hi
        \\FROM (SELECT random() AS r FROM range(20000));
    , 4, &.{});
    try expectFile(&tmp, "r.csv", "n,d,lo,hi\n20000,20000,true,true\n");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/f.csv' AS SELECT count(*) BETWEEN 8000 AND 12000 AS about_half FROM range(20000) WHERE random() < 0.5;
    , 4, &.{});
    try expectFile(&tmp, "f.csv", "about_half\ntrue\n");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/o.csv' AS SELECT count(*) AS n, count(DISTINCT range) AS d FROM (SELECT range FROM range(1000) ORDER BY random() LIMIT 10);
    , 1, &.{});
    try expectFile(&tmp, "o.csv", "n,d\n10,10\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT random(7) AS r FROM range(3);", "`random` takes no arguments");
}

test "width_bucket: PostgreSQL's buckets over INTs, DECIMALs and FLOATs, counted down when low is above high, and its refusals" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "v.csv", .data = "id,x,n\n1,-5,4\n2,0,4\n3,2.5,4\n4,9.99,4\n5,10,4\n6,,4\n7,7.5,\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/b.csv' AS SELECT id, width_bucket(x, 0, 10, n) AS up, width_bucket(x, 10, 0, n) AS down,
        \\  width_bucket(CAST(x AS DOUBLE), 0, 10, n) AS f, width_bucket(CAST(floor(x) AS INT), 0, 10, n) AS i
        \\FROM (SELECT id, CAST(x AS DECIMAL(10, 2)) AS x, CAST(n AS INT) AS n FROM '$B/v.csv') ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "b.csv", "id,up,down,f,i\n1,0,5,0,0\n2,1,5,1,1\n3,2,4,2,1\n4,4,1,4,4\n5,5,1,5,5\n6,,,,\n7,,,,\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/e.csv' AS SELECT width_bucket(1, 0, 49, 49) AS f8, width_bucket(1, 0.0, 49, 49) AS num;", 1, &.{});
    try expectFile(&tmp, "e.csv", "f8,num\n1,2\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT width_bucket(CAST(x AS DOUBLE), 0, 10, 0) AS b FROM '$B/v.csv';", "`width_bucket` count must be greater than zero, got 0");
    try expectRefusedAlike(alloc, &tmp, "SELECT width_bucket(x, 0, 10) AS b FROM '$B/v.csv';", "`width_bucket` takes (x, low, high, count)");
    try expectRunRefuses(alloc, &tmp, "SELECT width_bucket(CAST(x AS DOUBLE), 0, 10, CAST(n AS INT) - 4) AS b FROM '$B/v.csv';", 1, "width_bucket: count must be greater than zero, got 0");
    try expectRunRefuses(alloc, &tmp, "SELECT width_bucket(CAST(x AS DOUBLE), CAST(n AS INT), 4, 2) AS b FROM '$B/v.csv';", 1, "width_bucket: the lower bound cannot equal the upper bound");
}

test "last_day: the last day of a date's or a timestamp's month, as a DATE, leap Februaries included" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "id,ts\n1,2024-02-10 08:00:00\n2,2023-02-28 23:59:59\n3,2026-12-01 00:00:00\n4,\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/l.csv' AS SELECT id, last_day(ts) AS from_ts, last_day(CAST(ts AS DATE)) AS from_d, last_day(ts) = date_add('day', -1, date_add('month', 1, CAST(date_trunc('month', ts) AS DATE))) AS same
        \\FROM (SELECT id, CAST(ts AS TIMESTAMP) AS ts FROM '$B/d.csv') ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "l.csv", "id,from_ts,from_d,same\n1,2024-02-29,2024-02-29,true\n2,2023-02-28,2023-02-28,true\n3,2026-12-31,2026-12-31,true\n4,,,\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT last_day(CAST('10:00' AS TIME)) AS l FROM '$B/d.csv';", "`last_day` needs a date or timestamp");
}

test "other dialects' spellings: year() and the other parts, date_part, substring, datediff, and a date moved by an INTERVAL" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/s.csv' AS SELECT
        \\  year(CAST('2026-01-31' AS DATE)) AS y, month(CAST('2026-01-31' AS DATE)) AS m, day(CAST('2026-01-31' AS DATE)) AS d,
        \\  hour(CAST('2026-01-31 13:45:10' AS TIMESTAMP)) AS h, date_part('minute', CAST('2026-01-31 13:45:10' AS TIMESTAMP)) AS mi,
        \\  substring('basalt', 2, 3) AS s1, substring('basalt' FROM 4) AS s2, SUBSTRING('basalt' FROM 1 FOR 2) AS s3,
        \\  datediff('day', CAST('2026-01-01' AS DATE), CAST('2026-03-01' AS DATE)) AS dd3, datediff(CAST('2026-03-01' AS DATE), CAST('2026-01-01' AS DATE)) AS dd2,
        \\  CAST('2026-01-31' AS DATE) + INTERVAL 1 MONTH AS plus_month, CAST('2026-01-31' AS DATE) - INTERVAL '2 days' AS minus_days,
        \\  INTERVAL '1' YEAR + CAST('2024-02-29' AS DATE) AS leap, CAST('2026-01-31 10:00:00' AS TIMESTAMP) + INTERVAL (1 + 1) HOUR AS plus_hours,
        \\  date_add(CAST('2026-01-31' AS DATE), INTERVAL 1 WEEK) AS duck_add, date_sub(CAST('2026-01-31' AS DATE), INTERVAL 1 WEEK) AS duck_sub;
    , 1, &.{});
    try expectFile(&tmp, "s.csv", "y,m,d,h,mi,s1,s2,s3,dd3,dd2,plus_month,minus_days,leap,plus_hours,duck_add,duck_sub\n2026,1,31,13,45,asa,alt,ba,59,59,2026-02-28,2026-01-29,2025-02-28,2026-01-31 12:00:00,2026-02-07,2026-01-24\n");
    try expectRunRefuses(alloc, &tmp, "SELECT INTERVAL 3 DAY AS x FROM '$B/s.csv';", 1, "an INTERVAL is taken only added to or subtracted from a date or timestamp");
    try expectRunRefuses(alloc, &tmp, "SELECT CAST('2026-01-31' AS DATE) + 30 AS x FROM '$B/s.csv';", 1, "a date moves by an INTERVAL");
    try checkAndRun(alloc, &tmp,
        \\CREATE FUNCTION year(d) AS 42;
        \\LOAD INTO '$B/u.csv' AS SELECT year(CAST('2026-01-31' AS DATE)) AS y;
    , 1, &.{});
    try expectFile(&tmp, "u.csv", "y\n42\n");
}

test "a temporal CAST of a literal that does not read, and a TIME made a TIMESTAMP, fail check as they fail the run" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,tm\n1,10:30:00\n" });
    try expectRefusedAlike(alloc, &tmp, "SELECT id, CAST('2025-13-45' AS DATE) AS d FROM '$B/t.csv';", "`2025-13-45` is not a valid date literal");
    try expectRefusedAlike(alloc, &tmp, "SELECT id FROM '$B/t.csv' WHERE CAST('2025-12-17 25:30' AS TIMESTAMP) < now();", "`2025-12-17 25:30` is not a valid timestamp literal");
    try expectRefusedAlike(alloc, &tmp, "SELECT CAST(CAST(tm AS TIME) AS TIMESTAMP) AS x FROM '$B/t.csv';", "a TIME cannot be CAST to a TIMESTAMP: it has no date");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT TRY_CAST('2025-13-45' AS DATE) AS d, TRY_CAST(CAST(tm AS TIME) AS TIMESTAMP) AS x FROM '$B/t.csv';", 1, &.{});
    try expectFile(&tmp, "out.csv", "d,x\n,\n");
}

test "typed literals: DATE, TIMESTAMP, DATETIME and TIME '…' are casts of their text, and a DATE compares with a TIMESTAMP as its midnight" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "ev.csv", .data = "id,ts,d\n1,2025-01-01 09:00:00,2025-01-01\n2,2025-01-02 00:00:00,2025-01-02\n3,2025-01-02 10:00:00,2025-01-03\n" });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/lit.csv' AS SELECT DATE '2025-12-17' AS d, timestamp '2025-12-17 10:00:00' AS ts, DATETIME '2025-12-17 10:00' AS dt, TIME '10:30:00' AS t;", 1, &.{});
    try expectFile(&tmp, "lit.csv", "d,ts,dt,t\n2025-12-17,2025-12-17 10:00:00,2025-12-17 10:00:00,10:30:00\n");
    const ev = "WITH ev AS (SELECT id, CAST(ts AS TIMESTAMP) AS ts, d FROM '$B/ev.csv') ";
    for ([_][2][]const u8{
        .{ "ts >= DATE '2025-01-02'", "id\n2\n3\n" },
        .{ "DATE '2025-01-02' > ts", "id\n1\n" },
        .{ "d = TIMESTAMP '2025-01-02 00:00:00'", "id\n2\n" },
        .{ "d <> TIMESTAMP '2025-01-02 00:00:00'", "id\n1\n3\n" },
        .{ "ts BETWEEN DATE '2025-01-01' AND DATE '2025-01-02'", "id\n1\n2\n" },
        .{ "d IN (TIMESTAMP '2025-01-03 00:00:00', TIMESTAMP '2025-01-01 10:00:00')", "id\n3\n" },
        .{ "d < ts", "id\n1\n" },
        .{ "ts IS NOT DISTINCT FROM d", "id\n2\n" },
    }) |c| {
        errdefer std.debug.print("WHERE {s}\n", .{c[0]});
        const q = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/cmp.csv' AS {s}SELECT id FROM ev WHERE {s} ORDER BY id;", .{ ev, c[0] });
        defer alloc.free(q);
        try checkAndRun(alloc, &tmp, q, 1, &.{});
        try expectFile(&tmp, "cmp.csv", c[1]);
    }
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/sel.csv' AS " ++ ev ++ "SELECT id, d < ts AS before FROM ev ORDER BY id;", 1, &.{});
    try expectFile(&tmp, "sel.csv", "id,before\n1,true\n2,false\n3,false\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT id, DATE '2025-13-45' AS d FROM '$B/ev.csv';", "`2025-13-45` is not a valid date literal");
}

test "a TIME gives its hour, minute and second, its seconds since midnight, a difference in clock units, and compares with a quoted time" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "shift.csv", .data = "id,tm\n1,08:15:00\n2,10:30:00\n3,11:45:30.25\n4,\n" });
    const s = "WITH s AS (SELECT id, CAST(tm AS TIME) AS tm FROM '$B/shift.csv') ";
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/parts.csv' AS " ++ s ++
        \\SELECT id, hour(tm) AS h, minute(tm) AS mi, second(tm) AS sec, extract(hour FROM tm) AS eh, date_part('minute', tm) AS dp,
        \\  epoch(tm) AS e, epoch_ms(tm) AS ems, epoch_us(tm) AS eus, date_diff('minute', TIME '10:00', tm) AS dd, date_diff('second', tm, TIME '12:00') AS left_s
        \\FROM s ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "parts.csv", "id,h,mi,sec,eh,dp,e,ems,eus,dd,left_s\n1,8,15,0,8,15,29700,29700000,29700000000,-105,13500\n2,10,30,0,10,30,37800,37800000,37800000000,30,5400\n3,11,45,30,11,45,42330,42330250,42330250000,105,869\n4,,,,,,,,,,\n");
    for ([_][2][]const u8{
        .{ "tm < '10:30:00'", "id\n1\n" },
        .{ "'10:30' <= tm", "id\n2\n3\n" },
        .{ "tm BETWEEN '09:00' AND '11:45:30.25'", "id\n2\n3\n" },
        .{ "tm IN ('08:15', '11:45:30')", "id\n1\n" },
        .{ "tm <> TIME '08:15:00'", "id\n2\n3\n" },
    }) |c| {
        errdefer std.debug.print("WHERE {s}\n", .{c[0]});
        const q = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/cmp.csv' AS {s}SELECT id FROM s WHERE {s} ORDER BY id;", .{ s, c[0] });
        defer alloc.free(q);
        try checkAndRun(alloc, &tmp, q, 1, &.{});
        try expectFile(&tmp, "cmp.csv", c[1]);
    }
    try expectRefusedAlike(alloc, &tmp, s ++ "SELECT id FROM s WHERE tm < '25:00';", "`25:00` is not a valid time literal");
    try expectRefusedAlike(alloc, &tmp, s ++ "SELECT extract(day FROM tm) AS d FROM s;", "`extract` of a TIME takes hour, minute or second: a time of day has no day");
    try expectRefusedAlike(alloc, &tmp, s ++ "SELECT date_trunc('hour', tm) AS d FROM s;", "`date_trunc` needs a date or timestamp");
    try expectRefusedAlike(alloc, &tmp, s ++ "SELECT date_diff('hour', tm, now()) AS d FROM s;", "`date_diff` takes two times or two dates or timestamps, not a time and timestamp");
}

test "a gap between timestamps compared with an INTERVAL reads as one moved by it, either way round, so sessions split; DATE - DATE counts days; a month's gap and a bare gap are refused where written" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "ev.csv", .data = "u,ts\na,2025-01-01 09:00:00\na,2025-01-01 09:10:00\na,2025-01-01 10:00:00\na,2025-01-01 10:20:00\nb,2025-01-01 09:00:00\nb,2025-01-01 11:00:00\n" });
    const e = "WITH e AS (SELECT u, CAST(ts AS TIMESTAMP) AS ts FROM '$B/ev.csv') ";
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/sessions.csv' AS " ++ e ++
        \\, f AS (SELECT u, ts, CASE WHEN ts - lag(ts) OVER (PARTITION BY u ORDER BY ts) > INTERVAL '30' MINUTE THEN 1 ELSE 0 END AS brk FROM e)
        \\SELECT u, ts, SUM(brk) OVER (PARTITION BY u ORDER BY ts) AS session FROM f ORDER BY u, ts;
    , 1, &.{});
    try expectFile(&tmp, "sessions.csv", "u,ts,session\na,2025-01-01 09:00:00,0\na,2025-01-01 09:10:00,0\na,2025-01-01 10:00:00,1\na,2025-01-01 10:20:00,1\nb,2025-01-01 09:00:00,0\nb,2025-01-01 11:00:00,1\n");
    const g = e ++ ", g AS (SELECT u, ts, lag(ts) OVER (PARTITION BY u ORDER BY ts) AS prev FROM e) ";
    for ([_][2][]const u8{
        .{ "INTERVAL '30' MINUTE < ts - prev", "u,ts\na,2025-01-01 10:00:00\nb,2025-01-01 11:00:00\n" },
        .{ "ts - prev <= INTERVAL '10' MINUTE", "u,ts\na,2025-01-01 09:10:00\n" },
        .{ "ts - prev >= INTERVAL '1200' SECOND", "u,ts\na,2025-01-01 10:00:00\na,2025-01-01 10:20:00\nb,2025-01-01 11:00:00\n" },
        .{ "ts - prev = INTERVAL '2' HOUR", "u,ts\nb,2025-01-01 11:00:00\n" },
        .{ "INTERVAL '1' DAY > ts - TIMESTAMP '2025-01-01 00:00:00' AND ts - prev <> INTERVAL '1' WEEK", "u,ts\na,2025-01-01 09:10:00\na,2025-01-01 10:00:00\na,2025-01-01 10:20:00\nb,2025-01-01 11:00:00\n" },
    }) |c| {
        errdefer std.debug.print("WHERE {s}\n", .{c[0]});
        const q = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/gap.csv' AS {s}SELECT u, ts FROM g WHERE {s} ORDER BY u, ts;", .{ g, c[0] });
        defer alloc.free(q);
        try checkAndRun(alloc, &tmp, q, 1, &.{});
        try expectFile(&tmp, "gap.csv", c[1]);
    }
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/days.csv' AS SELECT DATE '2025-03-01' - DATE '2025-02-01' AS d, CAST('2024-01-01' AS DATE) - DATE '2024-12-31' AS back;", 1, &.{});
    try expectFile(&tmp, "days.csv", "d,back\n28,-365\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/ddays.csv' AS " ++ e ++ "SELECT u, CAST(ts AS DATE) - DATE '2024-12-25' AS days FROM e WHERE u = 'b';", 1, &.{});
    try expectFile(&tmp, "ddays.csv", "u,days\nb,7\nb,7\n");
    try expectRefusedAlike(alloc, &tmp, g ++ "SELECT u FROM g WHERE ts - prev > INTERVAL '1' MONTH;", "a gap `a - b` compared with an INTERVAL of months is refused, as a month has no one length");
    try expectRefusedAlike(alloc, &tmp, g ++ "SELECT u FROM g WHERE INTERVAL '1' YEAR <= ts - prev;", "INTERVAL of years is refused");
    try expectRefusedAlike(alloc, &tmp, g ++ "SELECT ts - prev AS gap FROM g;", "one timestamp less another is no value here (DATE - DATE alone is, a count of days)");
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_]struct { []const u8, u32 }{ .{ "SELECT u, ts - prev AS gap FROM g;", 11 }, .{ "SELECT u FROM g WHERE ts - prev > INTERVAL '1' MONTH;", 23 } }) |c| {
        const joined = try std.fmt.allocPrint(alloc, "{s}\n{s}", .{ g, c[0] });
        defer alloc.free(joined);
        const script = try std.mem.replaceOwned(u8, alloc, joined, "$B", base);
        defer alloc.free(script);
        var rdiag: Diag = .{};
        if (exec(alloc, script, .{ .log = .{ .quiet = true } }, &rdiag)) |_| return error.TestUnexpectedResult else |_| {}
        try std.testing.expectEqual(@as(u32, 2), rdiag.pos.?.line);
        try std.testing.expectEqual(c[1], rdiag.pos.?.col);
    }
}

test "a CTE over an aggregating CTE, through a window, is run first at any thread count, and the next statement's CTE of the same name is its own" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("id,g,v\n");
    for (0..3000) |i| try csv.writer().print("{d},{c},{d}\n", .{ i, "abcde"[i % 5], i % 97 });
    try tmp.dir.writeFile(.{ .sub_path = "ga.csv", .data = csv.items });
    var outs: [2][]u8 = undefined;
    var n: usize = 0;
    defer for (outs[0..n]) |x| alloc.free(x);
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/first.csv' AS
            \\WITH per AS (SELECT g, id % 3 AS k, sum(v) AS s FROM '$B/ga.csv' GROUP BY g, id % 3),
            \\     ranked AS (SELECT g, k, s, row_number() OVER (PARTITION BY g ORDER BY s DESC, k) AS rn FROM per),
            \\     top AS (SELECT g, k, s FROM ranked WHERE rn = 1)
            \\SELECT g, k, s FROM top ORDER BY g;
            \\LOAD INTO '$B/second.csv' AS
            \\WITH per AS (SELECT g, count(*) AS s FROM '$B/ga.csv' WHERE v > 50 GROUP BY g),
            \\     ranked AS (SELECT g, s, rank() OVER (ORDER BY s DESC, g) AS rn FROM per),
            \\     top AS (SELECT g, s FROM ranked WHERE rn <= 2)
            \\SELECT g, s FROM top ORDER BY g;
        , threads, &.{});
        const first = try tmp.dir.readFileAlloc(alloc, "first.csv", 1 << 16);
        defer alloc.free(first);
        const second = try tmp.dir.readFileAlloc(alloc, "second.csv", 1 << 16);
        defer alloc.free(second);
        outs[n] = try std.mem.concat(alloc, u8, &.{ first, "--\n", second });
        n += 1;
    }
    try std.testing.expectEqualStrings(outs[0], outs[1]);
    try std.testing.expect(std.mem.indexOf(u8, outs[1], "--\ng,s\n") != null);
}

test "a correlated aggregate's side is cut to the keys asked for, by a joined file, the FROM file or an IN beside it, with the same rows at any thread count" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var part = std.array_list.Managed(u8).init(alloc);
    defer part.deinit();
    try part.appendSlice("p_partkey,p_brand,p_size\n");
    for (1..501) |k| try part.writer().print("{d},B{d},{d}\n", .{ k, k % 5, k % 10 });
    try tmp.dir.writeFile(.{ .sub_path = "part.csv", .data = part.items });
    var line = std.array_list.Managed(u8).init(alloc);
    defer line.deinit();
    try line.appendSlice("l_partkey,l_qty,l_price\n");
    for (0..8000) |i| try line.writer().print("{d},{d},{d}\n", .{ (i * 7) % 500 + 1, (i / 7) % 50, i % 1000 });
    try tmp.dir.writeFile(.{ .sub_path = "line.csv", .data = line.items });
    var outs: [2][]u8 = undefined;
    var n: usize = 0;
    defer for (outs[0..n]) |x| alloc.free(x);
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/joined.csv' AS
            \\SELECT sum(l.l_price) AS s, count(*) AS n FROM '$B/line.csv' l JOIN '$B/part.csv' p ON p.p_partkey = l.l_partkey
            \\WHERE p.p_brand = 'B3' AND l.l_qty < (SELECT 0.5 * avg(l2.l_qty) FROM '$B/line.csv' l2 WHERE l2.l_partkey = p.p_partkey);
            \\LOAD INTO '$B/head.csv' AS
            \\SELECT p.p_partkey, l.l_price FROM '$B/part.csv' p JOIN '$B/line.csv' l ON p.p_partkey = l.l_partkey
            \\WHERE p.p_size = 3 AND l.l_qty = (SELECT min(l2.l_qty) FROM '$B/line.csv' l2 WHERE l2.l_partkey = p.p_partkey)
            \\ORDER BY p.p_partkey, l.l_price;
            \\LOAD INTO '$B/nested.csv' AS
            \\SELECT p_partkey FROM '$B/part.csv' WHERE p_size = 1 AND p_partkey IN (
            \\  SELECT l.l_partkey FROM '$B/line.csv' l
            \\  WHERE l.l_partkey IN (SELECT p_partkey FROM '$B/part.csv' WHERE p_brand = 'B1')
            \\    AND l.l_qty > (SELECT 0.9 * max(l3.l_qty) FROM '$B/line.csv' l3 WHERE l3.l_partkey = l.l_partkey))
            \\ORDER BY p_partkey;
        , threads, &.{});
        var all = std.array_list.Managed(u8).init(alloc);
        defer all.deinit();
        for ([_][]const u8{ "joined.csv", "head.csv", "nested.csv" }) |f| {
            const got = try tmp.dir.readFileAlloc(alloc, f, 1 << 20);
            defer alloc.free(got);
            try all.appendSlice(got);
            try all.appendSlice("--\n");
        }
        outs[n] = try all.toOwnedSlice();
        n += 1;
    }
    try std.testing.expectEqualStrings(outs[0], outs[1]);
    try std.testing.expect(std.mem.startsWith(u8, outs[1], "s,n\n220464,454\n--\np_partkey,l_price\n3,286\n3,786\n13,216\n"));
    try std.testing.expect(std.mem.indexOf(u8, outs[1], "--\np_partkey\n1\n11\n21\n") != null);
}

test "a scalar subquery over a CTE the query also joins gives its rows at any thread count, and the next statement's CTE of that name is its own" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var part = std.array_list.Managed(u8).init(alloc);
    defer part.deinit();
    try part.appendSlice("p_partkey\n");
    for (1..501) |k| try part.writer().print("{d}\n", .{k});
    try tmp.dir.writeFile(.{ .sub_path = "part.csv", .data = part.items });
    var line = std.array_list.Managed(u8).init(alloc);
    defer line.deinit();
    try line.appendSlice("l_partkey,l_qty,l_price\n");
    for (0..8000) |i| try line.writer().print("{d},{d},{d}\n", .{ (i * 7) % 500 + 1, (i / 7) % 50, i % 1000 });
    try tmp.dir.writeFile(.{ .sub_path = "line.csv", .data = line.items });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/first.csv' AS
            \\WITH rev AS (SELECT l_partkey AS k, sum(l_price) AS t FROM '$B/line.csv' GROUP BY l_partkey)
            \\SELECT p.p_partkey, r.t FROM '$B/part.csv' p JOIN rev r ON p.p_partkey = r.k
            \\WHERE r.t = (SELECT max(t) FROM rev) ORDER BY p.p_partkey;
            \\LOAD INTO '$B/second.csv' AS
            \\WITH rev AS (SELECT l_partkey AS k, count(*) AS t FROM '$B/line.csv' WHERE l_qty > 40 GROUP BY l_partkey)
            \\SELECT r.k, r.t FROM '$B/part.csv' p JOIN rev r ON p.p_partkey = r.k
            \\WHERE r.t = (SELECT min(t) FROM rev) ORDER BY r.k LIMIT 3;
        , threads, &.{});
        try expectFile(&tmp, "first.csv", "p_partkey,t\n494,11984\n");
        try expectFile(&tmp, "second.csv", "k,t\n1,2\n3,2\n4,2\n");
    }
}

test "an OR over two joined files filters each file by its own branches, a file one branch leaves out not at all" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "xa.csv", .data = "id,x\n1,A\n2,B\n3,C\n" });
    try tmp.dir.writeFile(.{ .sub_path = "xb.csv", .data = "id,y\n1,P\n2,Q\n3,R\n" });
    try tmp.dir.writeFile(.{ .sub_path = "xm.csv", .data = "aid,bid,v\n1,1,11\n1,2,12\n1,3,13\n2,1,21\n2,2,22\n2,3,23\n3,1,31\n3,2,32\n3,3,33\n" });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/both.csv' AS
            \\SELECT m.v FROM '$B/xm.csv' m JOIN '$B/xa.csv' a ON m.aid = a.id JOIN '$B/xb.csv' b ON m.bid = b.id
            \\WHERE (a.x = 'A' AND b.y = 'Q') OR (a.x = 'B' AND b.y = 'P') ORDER BY m.v;
            \\LOAD INTO '$B/one.csv' AS
            \\SELECT m.v FROM '$B/xm.csv' m JOIN '$B/xa.csv' a ON m.aid = a.id JOIN '$B/xb.csv' b ON m.bid = b.id
            \\WHERE (a.x = 'A' AND b.y = 'Q') OR a.x = 'C' ORDER BY m.v;
        , threads, &.{});
        try expectFile(&tmp, "both.csv", "v\n12\n21\n");
        try expectFile(&tmp, "one.csv", "v\n12\n31\n32\n33\n");
    }
}

test "a record builtin over a path pattern reads its files in path order, numbering each, with the file named" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("p/10");
    try tmp.dir.makePath("p/2");
    try tmp.dir.makePath("p/x/inner");
    try tmp.dir.writeFile(.{ .sub_path = "p/10/stat", .data = "ten a\nten b\n" });
    try tmp.dir.writeFile(.{ .sub_path = "p/2/stat", .data = "two\n" });
    try tmp.dir.writeFile(.{ .sub_path = "p/2/other", .data = "nope\n" });
    try tmp.dir.writeFile(.{ .sub_path = "p/.h", .data = "hidden\n" });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/globbed.csv' AS
            \\SELECT replace(file, '$B/', '') AS f, n, offset, CAST(rec AS STRING) AS line FROM lines('$B/p/*/stat') ORDER BY f, n;
            \\LOAD INTO '$B/digits.csv' AS
            \\SELECT count(*) AS c FROM lines('$B/p/[0-9]/stat');
            \\LOAD INTO '$B/single.csv' AS
            \\SELECT * FROM lines('$B/p/2/stat');
        , threads, &.{});
        try expectFile(&tmp, "globbed.csv", "f,n,offset,line\np/10/stat,1,0,ten a\np/10/stat,2,6,ten b\np/2/stat,1,0,two\n");
        try expectFile(&tmp, "digits.csv", "c\n1\n");
        try expectFile(&tmp, "single.csv", "n,offset,rec\n1,0,dHdv\n");
    }
    try expectRunRefuses(alloc, &tmp, "SELECT count(*) AS c FROM lines('$B/p/*/none');", 1, "no file matches");
}

test "a chain of CTEs, each reading the one before, gives the same rows inlined at any thread count" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/filters.csv' AS
            \\WITH x AS (SELECT id, grp, amt FROM '$B/a.csv' WHERE amt > 5),
            \\     y AS (SELECT id, grp FROM x WHERE id < 3)
            \\SELECT id FROM y WHERE grp = 'a' ORDER BY id;
            \\LOAD INTO '$B/computed.csv' AS
            \\WITH x AS (SELECT id, amt * 2 AS dbl FROM '$B/a.csv'),
            \\     y AS (SELECT id, dbl FROM x WHERE dbl > 15)
            \\SELECT id, dbl FROM y ORDER BY id;
            \\LOAD INTO '$B/window.csv' AS
            \\WITH x AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn FROM '$B/a.csv'),
            \\     y AS (SELECT id, grp FROM x WHERE rn = 1)
            \\SELECT id, grp FROM y ORDER BY id;
            \\LOAD INTO '$B/agg.csv' AS
            \\WITH x AS (SELECT grp, SUM(amt) AS total FROM '$B/a.csv' GROUP BY grp),
            \\     y AS (SELECT grp, total FROM x WHERE total > 10)
            \\SELECT grp, total FROM y;
            \\LOAD INTO '$B/joined.csv' AS
            \\WITH x AS (SELECT id, amt FROM '$B/a.csv' WHERE amt > 5),
            \\     y AS (SELECT id FROM x WHERE id > 1)
            \\SELECT l.id, l.grp FROM '$B/a.csv' l JOIN y ON l.id = y.id ORDER BY l.id;
        , threads, &.{});
        try expectFile(&tmp, "filters.csv", "id\n1\n2\n");
        try expectFile(&tmp, "computed.csv", "id,dbl\n1,20\n2,40\n");
        try expectFile(&tmp, "window.csv", "id,grp\n1,a\n3,b\n");
        try expectFile(&tmp, "agg.csv", "grp,total\na,30\n");
        try expectFile(&tmp, "joined.csv", "id,grp\n2,a\n");
    }
}

test "a CTE column no later query reads is dropped without breaking the CTEs that still name it: through a window and a pass-through or a rename into a join, and in a self-join" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/window_pass_join.csv' AS
            \\WITH l AS (SELECT id, grp, amt, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amt DESC) AS rn FROM '$B/a.csv'),
            \\     v AS (SELECT id, grp, amt FROM l WHERE rn = 1),
            \\     j AS (SELECT v.id, v.amt FROM v JOIN '$B/a.csv' c ON v.grp = c.grp)
            \\SELECT i.grp FROM '$B/a.csv' i JOIN j ON i.id = j.id ORDER BY i.grp;
            \\LOAD INTO '$B/qualify_pass_join.csv' AS
            \\WITH q AS (SELECT id, grp FROM '$B/a.csv' QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amt) <= 1),
            \\     p AS (SELECT id, grp FROM q),
            \\     j AS (SELECT x.id, x.grp, y.amt FROM p x JOIN '$B/a.csv' y ON x.id = y.id)
            \\SELECT amt FROM j ORDER BY amt;
            \\LOAD INTO '$B/window_rename_join.csv' AS
            \\WITH w AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn FROM '$B/a.csv'),
            \\     c AS (SELECT id, rn AS r2 FROM w),
            \\     j AS (SELECT x.id, x.r2 FROM c x JOIN '$B/a.csv' y ON x.id = y.id)
            \\SELECT id FROM j ORDER BY id;
            \\LOAD INTO '$B/self_join.csv' AS
            \\WITH t AS (SELECT x.id, x.amt, y.amt AS other FROM '$B/a.csv' x JOIN '$B/a.csv' y ON x.id = y.id)
            \\SELECT id, other FROM t ORDER BY id;
        , threads, &.{});
        try expectFile(&tmp, "window_pass_join.csv", "grp\na\na\nb\n");
        try expectFile(&tmp, "qualify_pass_join.csv", "amt\n5\n10\n");
        try expectFile(&tmp, "window_rename_join.csv", "id\n1\n2\n3\n");
        try expectFile(&tmp, "self_join.csv", "id,other\n1,10\n2,20\n3,5\n");
    }
}

test "a CSV query whose window or ORDER BY CTE is joined runs on any thread count, where the lanes took the join for the window's tail" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/window_join.csv' AS
            \\WITH w AS (SELECT id, ROW_NUMBER() OVER (ORDER BY amt DESC) AS rn FROM '$B/a.csv')
            \\SELECT w.id, w.rn, y.grp FROM w JOIN '$B/a.csv' y ON w.id = y.id ORDER BY w.id;
            \\LOAD INTO '$B/sorted_join.csv' AS
            \\WITH s AS (SELECT id, amt FROM '$B/a.csv' ORDER BY amt)
            \\SELECT s.id, y.grp FROM s JOIN '$B/a.csv' y ON s.id = y.id ORDER BY s.id;
        , threads, &.{});
        try expectFile(&tmp, "window_join.csv", "id,rn,grp\n1,2,a\n2,1,a\n3,3,b\n");
        try expectFile(&tmp, "sorted_join.csv", "id,grp\n1,a\n2,a\n3,b\n");
    }
}

test "a long chain of CTEs, each reading the one before, plans and runs in time linear in its length" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var script = std.array_list.Managed(u8).init(alloc);
    defer script.deinit();
    try script.appendSlice("LOAD INTO '$B/chain.csv' AS\nWITH c0 AS (SELECT id, amt FROM '$B/a.csv')");
    for (1..60) |i| try script.writer().print(",\n     c{d} AS (SELECT id, amt FROM c{d} WHERE amt > 0)", .{ i, i - 1 });
    try script.appendSlice("\nSELECT count(*) AS n, sum(amt) AS s FROM c59;\n");
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script.items, threads, &.{});
        try expectFile(&tmp, "chain.csv", "n,s\n3,35\n");
    }
}

test "a comma join whose WHERE equalities name bare columns joins by hash and answers as its JOIN ... ON form" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = "o_id,o_cust,o_amt\n1,10,5\n2,10,7\n3,20,1\n4,30,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "c_id,c_nation,c_amt\n10,1,0\n20,2,0\n40,1,0\n" });
    try tmp.dir.writeFile(.{ .sub_path = "n.csv", .data = "n_id,n_name\n1,br\n2,pt\n" });
    const script =
        \\LOAD INTO '$B/comma.csv' AS
        \\SELECT n_name, count(*) AS k, sum(o_amt) AS s FROM '$B/o.csv' o, '$B/c.csv' c, '$B/n.csv' n
        \\WHERE o_cust = c_id AND c_nation = n_id AND o_amt > c_amt GROUP BY n_name ORDER BY n_name;
        \\LOAD INTO '$B/joined.csv' AS
        \\SELECT n_name, count(*) AS k, sum(o_amt) AS s FROM '$B/o.csv' o JOIN '$B/c.csv' c ON o_cust = c_id JOIN '$B/n.csv' n ON c_nation = n_id
        \\WHERE o_amt > c_amt GROUP BY n_name ORDER BY n_name;
        \\
    ;
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script, threads, &.{});
        try expectFile(&tmp, "comma.csv", "n_name,k,s\nbr,2,12\npt,1,1\n");
        try expectFile(&tmp, "joined.csv", "n_name,k,s\nbr,2,12\npt,1,1\n");
    }
}

test "EXISTS and IN (SELECT ...) under OR, NOT or CASE answer as DuckDB's mark join does, NULLs included" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t2.csv", .data = "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n,b,7\n4,c,1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "u2.csv", .data = "id,grp\n1,a\n3,a\n,b\n4,c\n" });
    try tmp.dir.writeFile(.{ .sub_path = "u3.csv", .data = "id,grp\n1,a\n3,a\n" });
    const Case = struct { out: []const u8, sql: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .out = "exists_or", .sql = "SELECT id FROM '$B/t2.csv' t WHERE amt > 15 OR EXISTS (SELECT 1 FROM '$B/u2.csv' u WHERE u.grp = t.grp) ORDER BY id", .want = "id\n1\n2\n3\n4\n\n" },
        .{ .out = "not_exists_or", .sql = "SELECT id FROM '$B/t2.csv' t WHERE NOT EXISTS (SELECT 1 FROM '$B/u2.csv' u WHERE u.grp = t.grp) OR amt = 5 ORDER BY id", .want = "id\n3\n" },
        .{ .out = "exists_case", .sql = "SELECT id, amt FROM '$B/t2.csv' t WHERE CASE WHEN EXISTS (SELECT 1 FROM '$B/u2.csv' u WHERE u.id = t.id) THEN amt > 5 ELSE amt < 6 END ORDER BY id", .want = "id,amt\n1,10\n" },
        .{ .out = "in_or", .sql = "SELECT id FROM '$B/t2.csv' WHERE amt > 15 OR id IN (SELECT id FROM '$B/u2.csv') ORDER BY id", .want = "id\n1\n2\n3\n4\n" },
        .{ .out = "not_in_or", .sql = "SELECT id FROM '$B/t2.csv' WHERE amt > 15 OR id NOT IN (SELECT id FROM '$B/u3.csv') ORDER BY id", .want = "id\n2\n4\n" },
        .{ .out = "not_in_null", .sql = "SELECT id FROM '$B/t2.csv' WHERE amt > 15 OR id NOT IN (SELECT id FROM '$B/u2.csv') ORDER BY id", .want = "id\n2\n" },
        .{ .out = "not_in_empty", .sql = "SELECT id FROM '$B/t2.csv' WHERE amt = 1 OR id NOT IN (SELECT id FROM '$B/u3.csv' WHERE id > 100) ORDER BY id", .want = "id\n1\n2\n3\n4\n\n" },
        .{ .out = "corr_in_or", .sql = "SELECT id FROM '$B/t2.csv' t WHERE amt > 15 OR id IN (SELECT id FROM '$B/u2.csv' u WHERE u.grp = t.grp) ORDER BY id", .want = "id\n1\n2\n4\n" },
        .{ .out = "corr_not_in_or", .sql = "SELECT id FROM '$B/t2.csv' t WHERE amt > 15 OR id NOT IN (SELECT id FROM '$B/u2.csv' u WHERE u.grp = t.grp) ORDER BY id", .want = "id\n2\n" },
    };
    var script = std.array_list.Managed(u8).init(alloc);
    defer script.deinit();
    for (cases) |c| try script.writer().print("LOAD INTO '$B/{s}.csv' AS\n{s};\n", .{ c.out, c.sql });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script.items, threads, &.{});
        for (cases) |c| {
            var name: [32]u8 = undefined;
            try expectFile(&tmp, try std.fmt.bufPrint(&name, "{s}.csv", .{c.out}), c.want);
        }
    }
}

test "GROUPING() reads in a window, QUALIFY and ORDER BY as in the SELECT list, and is 0 under a plain GROUP BY, as DuckDB has it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Case = struct { out: []const u8, sql: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .out = "window", .sql = "SELECT grp, sum(amt) AS s, rank() OVER (PARTITION BY grouping(grp) ORDER BY sum(amt) DESC) AS rk FROM '$B/a.csv' GROUP BY ROLLUP (grp) ORDER BY grp NULLS LAST", .want = "grp,s,rk\na,30,1\nb,5,2\n,35,1\n" },
        .{ .out = "order", .sql = "SELECT grp, sum(amt) AS s FROM '$B/a.csv' GROUP BY ROLLUP (grp) ORDER BY grouping(grp) DESC, grp", .want = "grp,s\n,35\na,30\nb,5\n" },
        .{ .out = "qualify", .sql = "SELECT grp, sum(amt) AS s FROM '$B/a.csv' GROUP BY ROLLUP (grp) QUALIFY row_number() OVER (PARTITION BY grouping(grp) ORDER BY sum(amt) DESC) = 1 ORDER BY s", .want = "grp,s\na,30\n,35\n" },
        .{ .out = "plain", .sql = "SELECT grp, sum(amt) AS s, grouping(grp) AS g FROM '$B/a.csv' GROUP BY grp ORDER BY grp", .want = "grp,s,g\na,30,0\nb,5,0\n" },
    };
    var script = std.array_list.Managed(u8).init(alloc);
    defer script.deinit();
    for (cases) |c| try script.writer().print("LOAD INTO '$B/{s}.csv' AS\n{s};\n", .{ c.out, c.sql });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script.items, threads, &.{});
        for (cases) |c| {
            var name: [32]u8 = undefined;
            try expectFile(&tmp, try std.fmt.bufPrint(&name, "{s}.csv", .{c.out}), c.want);
        }
    }
}

test "a query in parentheses stands wherever a SELECT may, as an operand, a derived table, a subquery or a statement, as DuckDB reads it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "id\n1\n3\n" });
    const Case = struct { out: []const u8, sql: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .out = "operands", .sql = "(SELECT id FROM '$B/a.csv' WHERE amt > 5) EXCEPT (SELECT id FROM '$B/a.csv' WHERE amt > 15) ORDER BY id", .want = "id\n1\n" },
        .{ .out = "derived", .sql = "SELECT count(*) AS n FROM ((SELECT id FROM '$B/a.csv') INTERSECT (SELECT id FROM '$B/u.csv')) x", .want = "n\n2\n" },
        .{ .out = "inner_limit", .sql = "((SELECT id FROM '$B/a.csv' ORDER BY id DESC LIMIT 1)) UNION ALL (SELECT id FROM '$B/u.csv' ORDER BY id LIMIT 1) ORDER BY id", .want = "id\n1\n3\n" },
        .{ .out = "cte", .sql = "WITH c AS ((SELECT id FROM '$B/a.csv') EXCEPT (SELECT id FROM '$B/u.csv')) SELECT * FROM c", .want = "id\n2\n" },
        .{ .out = "in_set", .sql = "SELECT id FROM '$B/a.csv' WHERE id IN ((SELECT id FROM '$B/u.csv') UNION (SELECT 2)) ORDER BY id", .want = "id\n1\n2\n3\n" },
        .{ .out = "in_list", .sql = "SELECT id FROM '$B/a.csv' WHERE id IN ((SELECT 1), 2) ORDER BY id", .want = "id\n1\n2\n" },
        .{ .out = "scalar", .sql = "SELECT id, ((SELECT 7) UNION ALL (SELECT 8) ORDER BY 1 LIMIT 1) AS m FROM '$B/a.csv' ORDER BY id", .want = "id,m\n1,7\n2,7\n3,7\n" },
        .{ .out = "exists", .sql = "SELECT id FROM '$B/a.csv' WHERE EXISTS ((SELECT 1 FROM '$B/u.csv') EXCEPT (SELECT 1 FROM '$B/u.csv' WHERE id > 5)) ORDER BY id", .want = "id\n1\n2\n3\n" },
        .{ .out = "chained", .sql = "((SELECT id FROM '$B/a.csv') UNION (SELECT id FROM '$B/u.csv')) EXCEPT (SELECT 1) ORDER BY id", .want = "id\n2\n3\n" },
    };
    var script = std.array_list.Managed(u8).init(alloc);
    defer script.deinit();
    for (cases) |c| try script.writer().print("LOAD INTO '$B/{s}.csv' AS\n{s};\n", .{ c.out, c.sql });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script.items, threads, &.{});
        for (cases) |c| {
            var name: [32]u8 = undefined;
            try expectFile(&tmp, try std.fmt.bufPrint(&name, "{s}.csv", .{c.out}), c.want);
        }
    }
}

test "ORDER BY a position over a SELECT list with a `*` orders by that column of the output, as DuckDB does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Case = struct { out: []const u8, sql: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .out = "first_desc", .sql = "SELECT * FROM '$B/a.csv' ORDER BY 1 DESC", .want = "id,grp,amt\n3,b,5\n2,a,20\n1,a,10\n" },
        .{ .out = "two_keys", .sql = "SELECT * FROM '$B/a.csv' ORDER BY 2, 3 DESC", .want = "id,grp,amt\n2,a,20\n1,a,10\n3,b,5\n" },
        .{ .out = "computed", .sql = "SELECT *, amt * 2 AS d FROM '$B/a.csv' ORDER BY 4 DESC LIMIT 2", .want = "id,grp,amt,d\n2,a,20,40\n1,a,10,20\n" },
        .{ .out = "except", .sql = "SELECT * EXCEPT (id) FROM '$B/a.csv' ORDER BY 2", .want = "grp,amt\nb,5\na,10\na,20\n" },
        .{ .out = "one_name", .sql = "SELECT count(*) AS n FROM (SELECT * FROM '$B/twin.csv' ORDER BY 2 LIMIT 1) t", .want = "n\n1\n" },
    };
    try tmp.dir.writeFile(.{ .sub_path = "twin.csv", .data = "a,a\n1,20\n1,10\n" });
    var script = std.array_list.Managed(u8).init(alloc);
    defer script.deinit();
    for (cases) |c| try script.writer().print("LOAD INTO '$B/{s}.csv' AS\n{s};\n", .{ c.out, c.sql });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script.items, threads, &.{});
        for (cases) |c| {
            var name: [32]u8 = undefined;
            try expectFile(&tmp, try std.fmt.bufPrint(&name, "{s}.csv", .{c.out}), c.want);
        }
    }
    try expectRefusedAlike(alloc, &tmp, "SELECT * FROM '$B/a.csv' ORDER BY 4;", "ORDER BY position 4 is out of range: the query has 3 columns");
}

test "a CTE read again through CTEs that each read the one before twice is refused once past 64 reads, and runs under it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n" });
    for ([_]usize{ 6, 7 }) |levels| {
        var script = std.array_list.Managed(u8).init(alloc);
        defer script.deinit();
        try script.appendSlice("LOAD INTO '$B/twice.csv' AS\nWITH c0 AS (SELECT id, amt FROM '$B/a.csv')");
        for (1..levels + 1) |i| try script.writer().print(",\n     c{d} AS (SELECT id, amt FROM c{d} WHERE amt > 5 UNION ALL SELECT id, amt FROM c{d} WHERE amt <= 5)", .{ i, i - 1, i - 1 });
        try script.writer().print("\nSELECT count(*) AS n FROM c{d};\n", .{levels});
        if (levels == 6) {
            try checkAndRun(alloc, &tmp, script.items, 1, &.{});
            try expectFile(&tmp, "twice.csv", "n\n3\n");
        } else try expectRefusedAlike(alloc, &tmp, script.items, "`c0` would be read 128 times");
    }
}

test "a window function no later query reads is left out, and what is read of the CTE stays right" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Case = struct { out: []const u8, sql: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .out = "unread", .sql = "WITH c AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amt) AS rn FROM '$B/a.csv') SELECT id FROM c ORDER BY id", .want = "id\n1\n2\n3\n" },
        .{ .out = "one_read", .sql = "WITH c AS (SELECT id, ROW_NUMBER() OVER (ORDER BY amt) AS rn, RANK() OVER (ORDER BY grp) AS rk FROM '$B/a.csv') SELECT id, rk FROM c ORDER BY id", .want = "id,rk\n1,1\n2,1\n3,3\n" },
        .{ .out = "filtered", .sql = "WITH c AS (SELECT id, ROW_NUMBER() OVER (ORDER BY amt DESC) AS rn, COUNT(*) OVER (PARTITION BY grp) AS n FROM '$B/a.csv') SELECT id FROM c WHERE rn = 1", .want = "id\n2\n" },
        .{ .out = "joined", .sql = "WITH c AS (SELECT id, MAX(amt) OVER (PARTITION BY grp) AS top FROM '$B/a.csv') SELECT a.grp FROM c JOIN '$B/a.csv' a ON c.id = a.id ORDER BY a.id", .want = "grp\na\na\nb\n" },
        .{ .out = "float_sum", .sql = "WITH d AS (SELECT id, grp, CAST(amt AS DOUBLE) AS f FROM '$B/a.csv'), c AS (SELECT id, SUM(f) OVER (PARTITION BY grp ORDER BY id) AS s, AVG(f) OVER (PARTITION BY grp) AS m FROM d) SELECT id FROM c ORDER BY id", .want = "id\n1\n2\n3\n" },
        .{ .out = "int_sum_kept", .sql = "WITH c AS (SELECT id, SUM(amt) OVER (PARTITION BY grp ORDER BY id) AS s, SUM(CAST(amt AS DOUBLE)) OVER (PARTITION BY grp) AS t FROM '$B/a.csv') SELECT id, s FROM c ORDER BY id", .want = "id,s\n1,10\n2,30\n3,5\n" },
    };
    var script = std.array_list.Managed(u8).init(alloc);
    defer script.deinit();
    for (cases) |c| try script.writer().print("LOAD INTO '$B/{s}.csv' AS\n{s};\n", .{ c.out, c.sql });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, script.items, threads, &.{});
        for (cases) |c| {
            var name: [32]u8 = undefined;
            try expectFile(&tmp, try std.fmt.bufPrint(&name, "{s}.csv", .{c.out}), c.want);
        }
    }
}

test "a chain of CTEs deeper than the thread's stack is refused with a message, not a crash" {
    const Deep = struct {
        fn go(tmp: *std.testing.TmpDir, failed: *?anyerror) void {
            basalt.stack.enter(stack_size);
            refuse(tmp) catch |e| {
                failed.* = e;
            };
        }
        fn refuse(tmp: *std.testing.TmpDir) !void {
            const alloc = std.testing.allocator;
            var script = std.array_list.Managed(u8).init(alloc);
            defer script.deinit();
            try script.appendSlice("WITH c0 AS (SELECT id, amt FROM '$B/a.csv')");
            for (1..4000) |i| try script.writer().print(",\n     c{d} AS (SELECT id, amt FROM c{d} WHERE amt > 0)", .{ i, i - 1 });
            try script.appendSlice("\nSELECT count(*) AS n FROM c3999;\n");
            try expectRefusedAlike(alloc, tmp, script.items, "nests too deep to run");
        }
        const stack_size = 2 << 20;
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,grp,amt\n1,a,10\n2,a,20\n3,b,5\n" });
    var failed: ?anyerror = null;
    const t = try std.Thread.spawn(.{ .stack_size = Deep.stack_size }, Deep.go, .{ &tmp, &failed });
    t.join();
    if (failed) |e| return e;
}

fn readOut(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, name: []const u8) ![]u8 {
    return tmp.dir.readFileAlloc(alloc, name, 1 << 22);
}

fn expectSameFiles(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, a: []const u8, b: []const u8) !void {
    const x = try readOut(alloc, tmp, a);
    defer alloc.free(x);
    const y = try readOut(alloc, tmp, b);
    defer alloc.free(y);
    try std.testing.expectEqualStrings(x, y);
}

fn expectDifferentFiles(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, a: []const u8, b: []const u8) !void {
    const x = try readOut(alloc, tmp, a);
    defer alloc.free(x);
    const y = try readOut(alloc, tmp, b);
    defer alloc.free(y);
    try std.testing.expect(!std.mem.eql(u8, x, y));
}

fn writeJoinOrderInputs(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir) !void {
    try tmp.dir.writeFile(.{ .sub_path = "small.csv", .data = "k,v\n1,a\n1,b\n2,c\n,n\n7,z\n" });
    var big = std.array_list.Managed(u8).init(alloc);
    defer big.deinit();
    try big.appendSlice("k,v,w\n");
    for (0..400) |i| {
        if (i % 50 == 0) try big.writer().print(",x{d},{d}\n", .{ i, i }) else try big.writer().print("{d},x{d},{d}\n", .{ i % 5, i, i });
    }
    try tmp.dir.writeFile(.{ .sub_path = "big.csv", .data = big.items });
}

test "join order: a left side four times smaller is held in memory, with the written columns and rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinOrderInputs(alloc, &tmp);
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/auto.csv' AS
        \\SELECT * FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k ORDER BY s.k, s.v, b.w;
        \\LOAD INTO '$B/written.csv' AS
        \\SELECT * FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written') ORDER BY s.k, s.v, b.w;
        \\LOAD INTO '$B/auto_agg.csv' AS
        \\SELECT s.v, COUNT(*) AS n, SUM(b.w) AS t FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k GROUP BY s.v ORDER BY s.v;
        \\LOAD INTO '$B/written_agg.csv' AS
        \\SELECT s.v, COUNT(*) AS n, SUM(b.w) AS t FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written') GROUP BY s.v ORDER BY s.v;
        \\LOAD INTO '$B/auto_ties.csv' AS
        \\SELECT s.v, b.w FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k ORDER BY s.k;
        \\LOAD INTO '$B/written_ties.csv' AS
        \\SELECT s.v, b.w FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written') ORDER BY s.k;
        \\LOAD INTO '$B/unsorted.csv' AS
        \\SELECT s.v, b.w FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k;
        \\LOAD INTO '$B/unsorted_written.csv' AS
        \\SELECT s.v, b.w FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written');
    , 1, &.{});
    const auto = try readOut(alloc, &tmp, "auto.csv");
    defer alloc.free(auto);
    try std.testing.expect(std.mem.startsWith(u8, auto, "k,v,k_r,v_r,w\n1,a,1,x1,1\n1,a,1,x6,6\n"));
    try std.testing.expectEqual(@as(usize, 1 + 2 * 80 + 80), std.mem.count(u8, auto, "\n"));
    try expectSameFiles(alloc, &tmp, "auto.csv", "written.csv");
    try expectSameFiles(alloc, &tmp, "auto_agg.csv", "written_agg.csv");
    try expectDifferentFiles(alloc, &tmp, "auto_ties.csv", "written_ties.csv");
    try expectSameFiles(alloc, &tmp, "unsorted.csv", "unsorted_written.csv");
}

test "join order: a left join whose left side is four times smaller is held in memory, unmatched left rows kept" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinOrderInputs(alloc, &tmp);
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/auto.csv' AS
        \\SELECT * FROM '$B/small.csv' s LEFT JOIN '$B/big.csv' b ON s.k = b.k ORDER BY s.k, s.v, b.w;
        \\LOAD INTO '$B/written.csv' AS
        \\SELECT * FROM '$B/small.csv' s LEFT JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written') ORDER BY s.k, s.v, b.w;
        \\LOAD INTO '$B/auto_agg.csv' AS
        \\SELECT s.v, COUNT(*) AS n, COUNT(b.w) AS m, SUM(b.w) AS t FROM '$B/small.csv' s LEFT JOIN '$B/big.csv' b ON s.k = b.k GROUP BY s.v ORDER BY s.v;
        \\LOAD INTO '$B/written_agg.csv' AS
        \\SELECT s.v, COUNT(*) AS n, COUNT(b.w) AS m, SUM(b.w) AS t FROM '$B/small.csv' s LEFT JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written') GROUP BY s.v ORDER BY s.v;
    , 1, &.{});
    const agg = try readOut(alloc, &tmp, "auto_agg.csv");
    defer alloc.free(agg);
    try std.testing.expectEqualStrings("v,n,m,t\na,80,80,15880\nb,80,80,15880\nc,80,80,15960\nn,1,0,\nz,1,0,\n", agg);
    try expectSameFiles(alloc, &tmp, "auto.csv", "written.csv");
    try expectSameFiles(alloc, &tmp, "auto_agg.csv", "written_agg.csv");
}

test "join order: a turned-around join that spills gives the written rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinOrderInputs(alloc, &tmp);
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    const script = try std.mem.replaceOwned(u8, alloc,
        \\LOAD INTO '$B/auto.csv' AS
        \\SELECT * FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k ORDER BY s.k, s.v, b.w;
        \\LOAD INTO '$B/written.csv' AS
        \\SELECT * FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'written') ORDER BY s.k, s.v, b.w;
    , "$B", base);
    defer alloc.free(script);

    var want: ?[]u8 = null;
    defer if (want) |w| alloc.free(w);
    for ([_]usize{ 2 << 30, 64 }) |op_memory| {
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{ .op_memory = op_memory, .spill_dir = spill_dir, .log = .{ .quiet = true } }, &rdiag);
        try expectSameFiles(alloc, &tmp, "auto.csv", "written.csv");
        const got = try readOut(alloc, &tmp, "auto.csv");
        if (want) |w| {
            defer alloc.free(got);
            try std.testing.expectEqualStrings(w, got);
        } else want = got;
    }
}

test "join order: a left side larger than the right stays the probe side" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinOrderInputs(alloc, &tmp);
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/auto.csv' AS
        \\SELECT * FROM '$B/big.csv' b JOIN '$B/small.csv' s ON b.k = s.k ORDER BY b.k;
        \\LOAD INTO '$B/written.csv' AS
        \\SELECT * FROM '$B/big.csv' b JOIN '$B/small.csv' s ON b.k = s.k WITH (join_order = 'written') ORDER BY b.k;
    , 1, &.{});
    const auto = try readOut(alloc, &tmp, "auto.csv");
    defer alloc.free(auto);
    try std.testing.expect(std.mem.startsWith(u8, auto, "k,v,w,k_r,v_r\n1,x1,1,1,a\n1,x1,1,1,b\n"));
    try expectSameFiles(alloc, &tmp, "auto.csv", "written.csv");
}

test "join order: a star chain of inner joins runs smallest side first, the written columns kept" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf = std.array_list.Managed(u8).init(alloc);
    defer buf.deinit();
    try buf.appendSlice("id,a,b,c\n");
    for (0..60) |i| {
        if (i % 13 == 0) try buf.writer().print("{d},,{d},{d}\n", .{ i, i % 3, i % 5 }) else try buf.writer().print("{d},{d},{d},{d}\n", .{ i, i % 4, i % 3, i % 5 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "f.csv", .data = buf.items });
    buf.clearRetainingCapacity();
    try buf.appendSlice("a,name\n");
    for (0..40) |i| try buf.writer().print("{d},da{d}\n", .{ i % 4, i });
    try tmp.dir.writeFile(.{ .sub_path = "da.csv", .data = buf.items });
    try tmp.dir.writeFile(.{ .sub_path = "db.csv", .data = "b,name\n0,b0\n1,b1\n1,b1x\n" });
    buf.clearRetainingCapacity();
    try buf.appendSlice("c,name\n");
    for (0..20) |i| try buf.writer().print("{d},dc{d}\n", .{ i % 5, i });
    try tmp.dir.writeFile(.{ .sub_path = "dc.csv", .data = buf.items });

    const q = "SELECT * FROM '$B/f.csv' f JOIN '$B/da.csv' da ON f.a = da.a JOIN '$B/db.csv' db ON f.b = db.b JOIN '$B/dc.csv' dc ON f.c = dc.c";
    const qw = "SELECT * FROM '$B/f.csv' f JOIN '$B/da.csv' da ON f.a = da.a WITH (join_order = 'written') JOIN '$B/db.csv' db ON f.b = db.b WITH (join_order = 'written') JOIN '$B/dc.csv' dc ON f.c = dc.c WITH (join_order = 'written')";
    const sorted = " ORDER BY id, name, name_r, name_r2;\n";
    const ties = " ORDER BY id;\n";
    const script = try std.mem.concat(alloc, u8, &.{
        "LOAD INTO '$B/auto.csv' AS ",                                                                                                                                                                                                                  q,                                                                                                                                                                                                                                                                                                                                         sorted,
        "LOAD INTO '$B/written.csv' AS ",                                                                                                                                                                                                               qw,                                                                                                                                                                                                                                                                                                                                        sorted,
        "LOAD INTO '$B/auto_ties.csv' AS ",                                                                                                                                                                                                             q,                                                                                                                                                                                                                                                                                                                                         ties,
        "LOAD INTO '$B/written_ties.csv' AS ",                                                                                                                                                                                                          qw,                                                                                                                                                                                                                                                                                                                                        ties,
        "LOAD INTO '$B/auto_agg.csv' AS SELECT db.name AS bn, COUNT(*) AS n, SUM(f.id) AS s FROM '$B/f.csv' f JOIN '$B/da.csv' da ON f.a = da.a JOIN '$B/db.csv' db ON f.b = db.b JOIN '$B/dc.csv' dc ON f.c = dc.c GROUP BY db.name ORDER BY bn;\n",   "LOAD INTO '$B/written_agg.csv' AS SELECT db.name AS bn, COUNT(*) AS n, SUM(f.id) AS s FROM '$B/f.csv' f JOIN '$B/da.csv' da ON f.a = da.a WITH (join_order = 'written') JOIN '$B/db.csv' db ON f.b = db.b WITH (join_order = 'written') JOIN '$B/dc.csv' dc ON f.c = dc.c WITH (join_order = 'written') GROUP BY db.name ORDER BY bn;\n", "LOAD INTO '$B/linked.csv' AS SELECT f.id, da.name, db.name AS bn FROM '$B/f.csv' f JOIN '$B/da.csv' da ON f.a = da.a JOIN '$B/db.csv' db ON da.a = db.b ORDER BY f.id;\n",
        "LOAD INTO '$B/linked_written.csv' AS SELECT f.id, da.name, db.name AS bn FROM '$B/f.csv' f JOIN '$B/da.csv' da ON f.a = da.a WITH (join_order = 'written') JOIN '$B/db.csv' db ON da.a = db.b WITH (join_order = 'written') ORDER BY f.id;\n",
    });
    defer alloc.free(script);
    try checkAndRun(alloc, &tmp, script, 1, &.{});

    const auto = try readOut(alloc, &tmp, "auto.csv");
    defer alloc.free(auto);
    try std.testing.expect(std.mem.startsWith(u8, auto, "id,a,b,c,a_r,name,b_r,name_r,c_r,name_r2\n1,1,1,1,1,da1,1,b1,1,dc1\n"));
    try expectSameFiles(alloc, &tmp, "auto.csv", "written.csv");
    try expectSameFiles(alloc, &tmp, "auto_agg.csv", "written_agg.csv");
    try expectDifferentFiles(alloc, &tmp, "auto_ties.csv", "written_ties.csv");
    try expectSameFiles(alloc, &tmp, "linked.csv", "linked_written.csv");
}

test "join order: an unknown join_order is refused" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try writeJoinOrderInputs(alloc, &tmp);
    try @import("harness.zig").expectRefusedAlike(alloc, &tmp,
        \\LOAD INTO '$B/x.csv' AS
        \\SELECT * FROM '$B/small.csv' s JOIN '$B/big.csv' b ON s.k = b.k WITH (join_order = 'best') ORDER BY s.k;
    , "join_order is 'auto' or 'written'");
}

const QualCase = struct { q: []const u8, want: []const u8 };

/// Each query of `cases` over the qualifier fixtures (`$B` the tmp dir), its CSV output
/// against `want`.
fn runQualCases(cases: []const QualCase) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,s,v\n1,a,10.5\n2,b,\n2,b2,3.0\n,n,1.0\n3,c,2.0\n4,e,4.0\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,s\n2,x\n2,y\n3,z\n,nn\n5,w\n1,u\n" });
    try tmp.dir.writeFile(.{ .sub_path = "emp.csv", .data = "id,mgr,name\n1,,boss\n2,1,ann\n3,1,bob\n4,2,cy\n" });
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,name,amt\n1,ana,10.5\n2,bob,20.25\n3,cid,\n" });
    try tmp.dir.writeFile(.{ .sub_path = "items.csv", .data = "name,item,q\nana,x,1\nana,y,2\nbob,z,3\neve,w,4\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("query: {s}\n", .{c.q});
            return e;
        };
    }
}

test "join: qualified keys bind to their side, a self-join too; an unqualified name on both sides is refused" {
    try runQualCases(&.{
        .{ .q = "SELECT e.name, m.name AS mname FROM '$B/emp.csv' e JOIN '$B/emp.csv' m ON e.mgr = m.id ORDER BY e.id", .want = "name,mname\nann,boss\nbob,boss\ncy,ann\n" },
        .{ .q = "SELECT e.name, m.name AS mname FROM '$B/emp.csv' e LEFT JOIN '$B/emp.csv' m ON m.id = e.mgr ORDER BY e.id", .want = "name,mname\nboss,\nann,boss\nbob,boss\ncy,ann\n" },
        .{ .q = "SELECT e.name, m.name AS mname FROM '$B/emp.csv' e JOIN (SELECT * FROM '$B/emp.csv') m ON m.id = e.mgr ORDER BY e.id", .want = "name,mname\nann,boss\nbob,boss\ncy,ann\n" },
        .{ .q = "WITH c AS (SELECT * FROM '$B/emp.csv') SELECT e.name, m.name AS mname FROM '$B/emp.csv' e LEFT JOIN c m ON e.mgr = m.id ORDER BY e.id", .want = "name,mname\nboss,\nann,boss\nbob,boss\ncy,ann\n" },
        .{ .q = "SELECT e.name, g.name AS gname FROM '$B/emp.csv' e JOIN '$B/emp.csv' m ON e.mgr = m.id JOIN '$B/emp.csv' g ON m.mgr = g.id", .want = "name,gname\ncy,boss\n" },
        .{ .q = "SELECT e.name, m.name AS mname FROM '$B/emp.csv' e JOIN '$B/emp.csv' m ON CAST(id AS string) = trim(CAST(e.mgr AS string)) ORDER BY e.id", .want = "name,mname\nann,boss\nbob,boss\ncy,ann\n" },
    });
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "c1.csv", .data = "code,a\nx,1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "c2.csv", .data = "code,b\nx,2\n" });
    try @import("harness.zig").expectRefusedAlike(alloc, &tmp, "SELECT * FROM '$B/c1.csv' a JOIN '$B/c2.csv' b ON code = code;", "join key `code` is ambiguous");
}

test "join: `t.*` is that table's columns alone, by their own names unless taken; `b.x` is only `b`'s" {
    try runQualCases(&.{
        .{ .q = "SELECT i.* FROM '$B/t.csv' t JOIN '$B/items.csv' i ON t.name = i.name ORDER BY i.item", .want = "name,item,q\nana,x,1\nana,y,2\nbob,z,3\n" },
        .{ .q = "SELECT t.* FROM '$B/t.csv' t JOIN '$B/items.csv' i ON t.name = i.name WHERE i.item = 'z'", .want = "id,name,amt\n2,bob,20.25\n" },
        .{ .q = "SELECT t.*, i.* FROM '$B/t.csv' t JOIN '$B/items.csv' i ON t.name = i.name WHERE i.item = 'z'", .want = "id,name,amt,name_r,item,q\n2,bob,20.25,bob,z,3\n" },
        .{ .q = "SELECT i.*, row_number() OVER (ORDER BY t.id, i.item) AS rn FROM '$B/t.csv' t JOIN '$B/items.csv' i ON t.name = i.name", .want = "name,item,q,rn\nana,x,1,1\nana,y,2,2\nbob,z,3,3\n" },
        .{ .q = "SELECT g.* FROM '$B/emp.csv' e JOIN '$B/emp.csv' m ON e.mgr = m.id JOIN '$B/emp.csv' g ON m.mgr = g.id", .want = "id,mgr,name\n1,,boss\n" },
        .{ .q = "SELECT i.name, i.item FROM '$B/t.csv' t JOIN '$B/items.csv' i USING (name) WHERE i.name = 'bob'", .want = "name,item\nbob,z\n" },
        .{ .q = "SELECT l.k FROM '$B/l.csv' WHERE l.k > 3", .want = "k\n4\n" },
        .{ .q = "SELECT r.* FROM '$B/l.csv' JOIN '$B/r.csv' ON l.k = r.k WHERE l.s = 'c'", .want = "k,s\n3,z\n" },
        .{ .q = "WITH c AS (SELECT a.k, b.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k) SELECT c.*, b.* FROM c JOIN '$B/items.csv' b ON c.s = b.item WHERE c.s = 'z'", .want = "k,s,name,item,q\n3,z,bob,z,3\n" },
    });
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,v\n1,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,s\n1,x\n" });
    try @import("harness.zig").expectRefusedAlike(alloc, &tmp, "SELECT b.v FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k;", "unknown column `b.v`");
}

test "join: under USING `t.k` and `t.*` are that side's own, the key in its place; `*` lists the merged key once, first" {
    try runQualCases(&.{
        .{ .q = "SELECT t.* FROM '$B/t.csv' t JOIN '$B/items.csv' i USING (name) WHERE i.item = 'z'", .want = "id,name,amt\n2,bob,20.25\n" },
        .{ .q = "SELECT i.* FROM '$B/t.csv' t RIGHT JOIN '$B/items.csv' i USING (name) WHERE i.item = 'w'", .want = "name,item,q\neve,w,4\n" },
        .{ .q = "SELECT * FROM '$B/t.csv' t FULL JOIN '$B/items.csv' i USING (name) WHERE i.q IS NULL OR i.q > 3", .want = "name,id,amt,item,q\ncid,3,,,\neve,,,w,4\n" },
        .{ .q = "SELECT t.name AS tn, i.name AS iname, name FROM '$B/t.csv' t FULL JOIN '$B/items.csv' i USING (name) WHERE t.name IS NULL OR i.name IS NULL", .want = "tn,iname,name\ncid,,cid\n,eve,eve\n" },
        .{ .q = "SELECT i.name, count(*) AS n FROM '$B/t.csv' t FULL JOIN '$B/items.csv' i USING (name) WHERE i.name IS NULL OR i.name = 'ana' GROUP BY i.name ORDER BY n", .want = "name,n\n,1\nana,2\n" },
        .{ .q = "SELECT * FROM '$B/t.csv' t FULL JOIN '$B/items.csv' i USING (name) ORDER BY i.name DESC, q", .want = "name,id,amt,item,q\ncid,3,,,\neve,,,w,4\nbob,2,20.25,z,3\nana,1,10.5,x,1\nana,1,10.5,y,2\n" },
        .{ .q = "SELECT * RENAME (id AS tid) FROM '$B/t.csv' t JOIN '$B/items.csv' i USING (name) WHERE i.item = 'z'", .want = "name,tid,amt,item,q\nbob,2,20.25,z,3\n" },
        .{ .q = "SELECT name, item FROM '$B/t.csv' t FULL JOIN '$B/items.csv' i USING (name) ORDER BY t.name, item", .want = "name,item\nana,x\nana,y\nbob,z\ncid,\neve,w\n" },
        .{ .q = "SELECT DISTINCT ON (i.name) * FROM '$B/t.csv' t JOIN '$B/items.csv' i USING (name) ORDER BY i.name, q DESC", .want = "name,id,amt,item,q\nana,1,10.5,y,2\nbob,2,20.25,z,3\n" },
        .{ .q = "SELECT DISTINCT i.name FROM '$B/t.csv' t JOIN '$B/items.csv' i USING (name) ORDER BY i.name DESC", .want = "name\nbob\nana\n" },
    });
}

test "SELECT * REPLACE puts each value in its column's place under its name, past EXCEPT, a window, DISTINCT, ORDER BY and an outer WHERE" {
    try runQualCases(&.{
        .{ .q = "SELECT * REPLACE (upper(name) AS name) FROM '$B/t.csv' ORDER BY id", .want = "id,name,amt\n1,ANA,10.5\n2,BOB,20.25\n3,CID,\n" },
        .{ .q = "SELECT id, name FROM (SELECT * REPLACE ('x' AS name) FROM '$B/t.csv') v WHERE id = 2", .want = "id,name\n2,x\n" },
        .{ .q = "SELECT name FROM (SELECT * REPLACE (id AS name) FROM '$B/t.csv') v ORDER BY 1", .want = "name\n1\n2\n3\n" },
        .{ .q = "SELECT count(*) AS n FROM (SELECT * REPLACE ('x' AS name) FROM (SELECT * FROM '$B/t.csv') s) v", .want = "n\n3\n" },
        .{ .q = "WITH v AS (SELECT * REPLACE (upper(name) AS name, 0 AS amt) FROM '$B/t.csv') SELECT amt FROM v WHERE name = 'BOB'", .want = "amt\n0\n" },
        .{ .q = "SELECT * EXCEPT (id) REPLACE (amt * 2 AS amt, name || '!' AS name) FROM '$B/t.csv' ORDER BY amt DESC NULLS LAST", .want = "name,amt\nbob!,40.5\nana!,21\ncid!,\n" },
        .{ .q = "SELECT * REPLACE (row_number() OVER (ORDER BY amt DESC NULLS LAST) AS id) FROM '$B/t.csv' ORDER BY id", .want = "id,name,amt\n1,bob,20.25\n2,ana,10.5\n3,cid,\n" },
        .{ .q = "SELECT DISTINCT * EXCEPT (item, q) REPLACE (upper(name) AS name) FROM '$B/items.csv' ORDER BY name", .want = "name\nANA\nBOB\nEVE\n" },
        .{ .q = "SELECT * REPLACE (q * -1 AS q) FROM '$B/items.csv' ORDER BY q * -1, item", .want = "name,item,q\neve,w,-4\nbob,z,-3\nana,y,-2\nana,x,-1\n" },
        .{ .q = "SELECT * FROM (SELECT * REPLACE (q * 10 AS q) FROM '$B/items.csv') s WHERE q > 20 ORDER BY q", .want = "name,item,q\nbob,z,30\neve,w,40\n" },
        .{ .q = "SELECT * REPLACE (upper(name) AS name), q + 1 AS q1 FROM '$B/items.csv' WHERE item = 'z'", .want = "name,item,q,q1\nBOB,z,3,4\n" },
        .{ .q = "SELECT * REPLACE (row_number() OVER (ORDER BY q DESC) AS q, upper(name) AS name) FROM '$B/items.csv' ORDER BY q", .want = "name,item,q\nEVE,w,1\nBOB,z,2\nANA,y,3\nANA,x,4\n" },
        .{ .q = "WITH c AS (SELECT * EXCEPT (item) REPLACE (q * 10 AS q) FROM '$B/items.csv') SELECT name, sum(q) AS s FROM c WHERE q > 10 GROUP BY name ORDER BY name", .want = "name,s\nana,20\nbob,30\neve,40\n" },
        .{ .q = "WITH c AS (SELECT *, row_number() OVER (PARTITION BY name ORDER BY q DESC) AS rn FROM '$B/items.csv') SELECT name, q FROM c WHERE rn = 1 ORDER BY name", .want = "name,q\nana,2\nbob,3\neve,4\n" },
    });
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,name\n1,ana\n" });
    const refuse = @import("harness.zig").expectRefusedAlike;
    try refuse(alloc, &tmp, "SELECT * REPLACE (1 AS nope) FROM '$B/t.csv';", "`* REPLACE` names `nope`, which is not among the columns of its `*`");
    try refuse(alloc, &tmp, "SELECT * EXCEPT (name) REPLACE ('x' AS name) FROM '$B/t.csv';", "`* REPLACE` names `name`, which is not among the columns of its `*`");
}

/// A query with a star modifier beside the same query with its columns listed, and
/// whether its rows come in order.
const StarPair = struct { star: []const u8, plain: []const u8, ordered: bool = false };

const star_pairs = [_]StarPair{
    .{ .star = "SELECT * EXCEPT (x) FROM {S} WHERE x > 900", .plain = "SELECT id, g, y, z FROM {S} WHERE x > 900" },
    .{ .star = "SELECT * REPLACE (x * 2 AS x) FROM {S} WHERE x > 900", .plain = "SELECT id, g, x * 2 AS x, y, z FROM {S} WHERE x > 900" },
    .{ .star = "SELECT * FROM (SELECT * REPLACE (x * 2 AS x) FROM {S}) s WHERE x > 1900", .plain = "SELECT * FROM (SELECT id, g, x * 2 AS x, y, z FROM {S}) s WHERE x > 1900" },
    .{ .star = "SELECT * FROM (SELECT * REPLACE (x * 2 AS x) FROM {S}) s WHERE g = 3 AND id < 200", .plain = "SELECT * FROM (SELECT id, g, x * 2 AS x, y, z FROM {S}) s WHERE g = 3 AND id < 200" },
    .{ .star = "SELECT * EXCEPT (x) FROM {S} ORDER BY x DESC, id LIMIT 5", .plain = "SELECT id, g, y, z FROM {S} ORDER BY x DESC, id LIMIT 5", .ordered = true },
    .{ .star = "SELECT * EXCEPT (x) REPLACE (upper(y) AS y) FROM {S} ORDER BY x DESC, id LIMIT 5", .plain = "SELECT id, g, upper(y) AS y, z FROM {S} ORDER BY x DESC, id LIMIT 5", .ordered = true },
    .{ .star = "SELECT * EXCEPT (x), x * 10 AS x FROM {S} ORDER BY x, id LIMIT 5", .plain = "SELECT id, g, y, z, x * 10 AS x FROM {S} ORDER BY x, id LIMIT 5", .ordered = true },
    .{ .star = "SELECT * REPLACE (-x AS x) FROM {S} ORDER BY x, id LIMIT 5", .plain = "SELECT id, g, -x AS x, y, z FROM {S} ORDER BY x, id LIMIT 5", .ordered = true },
    .{ .star = "SELECT * EXCEPT (x) FROM {S} ORDER BY x, upper(y), id LIMIT 5", .plain = "SELECT id, g, y, z FROM {S} ORDER BY x, upper(y), id LIMIT 5", .ordered = true },
    .{ .star = "SELECT * EXCEPT (x) REPLACE (upper(y) AS y) FROM {S} ORDER BY x, lower(z) LIMIT 5", .plain = "SELECT id, g, upper(y) AS y, z FROM {S} ORDER BY x, lower(z) LIMIT 5", .ordered = true },
    .{ .star = "SELECT * EXCEPT (x), row_number() OVER (ORDER BY id) AS rn FROM {S} ORDER BY x, id LIMIT 5", .plain = "SELECT id, g, y, z, row_number() OVER (ORDER BY id) AS rn FROM {S} ORDER BY x, id LIMIT 5", .ordered = true },
    .{ .star = "SELECT * EXCEPT (x) REPLACE (row_number() OVER (ORDER BY id DESC) AS id) FROM {S} ORDER BY x, id LIMIT 5", .plain = "SELECT row_number() OVER (ORDER BY id DESC) AS id, g, y, z FROM {S} ORDER BY x, id LIMIT 5", .ordered = true },
    .{ .star = "SELECT DISTINCT ON (g) * EXCEPT (z) FROM {S} ORDER BY g, x DESC, id", .plain = "SELECT DISTINCT ON (g) id, g, x, y FROM {S} ORDER BY g, x DESC, id", .ordered = true },
    .{ .star = "SELECT DISTINCT ON (x) * EXCEPT (x, z) FROM {S} ORDER BY x, id", .plain = "SELECT DISTINCT ON (x) id, g, y FROM {S} ORDER BY x, id", .ordered = true },
    .{ .star = "SELECT DISTINCT * EXCEPT (id, z) REPLACE (x % 3 AS x) FROM {S}", .plain = "SELECT DISTINCT g, x % 3 AS x, y FROM {S}" },
    .{ .star = "SELECT * FROM (SELECT * RENAME (x AS w) FROM {S}) s WHERE w > 990", .plain = "SELECT * FROM (SELECT id, g, x AS w, y, z FROM {S}) s WHERE w > 990" },
    .{ .star = "WITH c AS (SELECT * EXCEPT (z) REPLACE (x + 1 AS x) FROM {S}) SELECT g, sum(x) AS s, count(*) AS n FROM c WHERE y = 'y2' GROUP BY g", .plain = "WITH c AS (SELECT id, g, x + 1 AS x, y FROM {S}) SELECT g, sum(x) AS s, count(*) AS n FROM c WHERE y = 'y2' GROUP BY g" },
    .{ .star = "WITH c AS (SELECT * REPLACE (x + 1000 AS x) FROM {S}) SELECT g, count(*) AS n FROM c WHERE x > 1500 GROUP BY g", .plain = "WITH c AS (SELECT id, g, x + 1000 AS x, y, z FROM {S}) SELECT g, count(*) AS n FROM c WHERE x > 1500 GROUP BY g" },
    .{ .star = "SELECT * EXCEPT (z), row_number() OVER (PARTITION BY g ORDER BY x, id) AS rn FROM {S}", .plain = "SELECT id, g, x, y, row_number() OVER (PARTITION BY g ORDER BY x, id) AS rn FROM {S}" },
    .{ .star = "WITH c AS (SELECT *, row_number() OVER (PARTITION BY g ORDER BY x DESC, id) AS rn FROM {S}) SELECT g, x, id FROM c WHERE rn = 1", .plain = "WITH c AS (SELECT id, g, x, row_number() OVER (PARTITION BY g ORDER BY x DESC, id) AS rn FROM {S}) SELECT g, x, id FROM c WHERE rn = 1" },
    .{ .star = "SELECT * REPLACE (x * 2 AS x) FROM {S} WHERE id < 5 UNION ALL BY NAME SELECT * EXCEPT (z) FROM {S} WHERE id > 1995", .plain = "SELECT id, g, x * 2 AS x, y, z FROM {S} WHERE id < 5 UNION ALL BY NAME SELECT id, g, x, y FROM {S} WHERE id > 1995" },
    .{ .star = "SELECT count(*) AS n FROM (SELECT * REPLACE (x * 2 AS x) FROM {S}) s", .plain = "SELECT count(*) AS n FROM {S}" },
    .{ .star = "SELECT * EXCEPT (z) FROM {S} a JOIN (SELECT g AS gk, count(*) AS c FROM {S} GROUP BY g) b ON a.g = b.gk WHERE a.id < 20", .plain = "SELECT id, g, x, y, gk, c FROM {S} a JOIN (SELECT g AS gk, count(*) AS c FROM {S} GROUP BY g) b ON a.g = b.gk WHERE a.id < 20" },
    .{ .star = "SELECT * EXCEPT (z) FROM {S} WHERE id IN (SELECT x FROM (SELECT * REPLACE (x + 1 AS x) FROM {S}) s WHERE g = 1) AND id < 300", .plain = "SELECT id, g, x, y FROM {S} WHERE id IN (SELECT x + 1 FROM {S} WHERE g = 1) AND id < 300" },
    .{ .star = "SELECT id FROM (SELECT * EXCEPT (x) FROM {S}) s WHERE search((y, z), 'z42')", .plain = "SELECT id FROM {S} WHERE search((y, z), 'z42')" },
};

test "a `* EXCEPT`, `* REPLACE` or `* RENAME` query answers as the same query with its columns listed, over CSV, Parquet and NDJSON, on one lane or several" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const make = try std.fmt.allocPrint(a,
        \\LOAD INTO '{s}/t.csv' AS SELECT range AS id, range % 7 AS g, (range * 37) % 1000 AS x, 'y' || CAST(range % 5 AS VARCHAR) AS y, 'z' || CAST(range AS VARCHAR) AS z FROM RANGE(1, 2001);
        \\LOAD INTO '{s}/t.parquet' AS SELECT * FROM '{s}/t.csv';
        \\LOAD INTO '{s}/t.ndjson' AS SELECT * FROM '{s}/t.csv';
    , .{ base, base, base, base, base });
    var mdiag: Diag = .{};
    _ = try exec(alloc, make, .{ .log = .{ .quiet = true } }, &mdiag);
    for ([_][]const u8{ "t.csv", "t.parquet", "t.ndjson" }) |file| {
        const src = try std.fmt.allocPrint(a, "'{s}/{s}'", .{ base, file });
        for (star_pairs) |p| for ([_]usize{ 1, 4 }) |threads| {
            var got: [2][]const u8 = undefined;
            for ([_][]const u8{ p.star, p.plain }, &got, [_][]const u8{ "s.csv", "p.csv" }) |q, *g, out| {
                const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/{s}' AS {s};", .{ base, out, try std.mem.replaceOwned(u8, a, q, "{S}", src) });
                var rdiag: Diag = .{};
                _ = exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true } }, &rdiag) catch |e| {
                    std.debug.print("{s} on {s}, -j{d}: {s} ({s})\n", .{ q, file, threads, rdiag.msg, @errorName(e) });
                    return e;
                };
                g.* = try tmp.dir.readFileAlloc(a, out, 1 << 20);
            }
            const same = if (p.ordered) std.mem.eql(u8, got[0], got[1]) else try sameRows(a, got[0], got[1]);
            if (!same) {
                std.debug.print("{s} on {s}, -j{d}:\n{s}\nvs\n{s}\n", .{ p.star, file, threads, got[0][0..@min(got[0].len, 300)], got[1][0..@min(got[1].len, 300)] });
                return error.TestUnexpectedResult;
            }
        };
    }
}

/// Whether two CSV texts hold the same header and the same rows in any order.
fn sameRows(a: std.mem.Allocator, x: []const u8, y: []const u8) !bool {
    var lines: [2]std.array_list.Managed([]const u8) = .{ .init(a), .init(a) };
    for ([_][]const u8{ x, y }, &lines) |text, *l| {
        var it = std.mem.splitScalar(u8, text, '\n');
        while (it.next()) |line| if (line.len > 0) try l.append(line);
        if (l.items.len > 1) std.mem.sort([]const u8, l.items[1..], {}, struct {
            fn lt(_: void, p: []const u8, q: []const u8) bool {
                return std.mem.lessThan(u8, p, q);
            }
        }.lt);
    }
    if (lines[0].items.len != lines[1].items.len) return false;
    for (lines[0].items, lines[1].items) |p, q| if (!std.mem.eql(u8, p, q)) return false;
    return true;
}

test "window: `*` beside a computed column and a window function lists the computed column once, in its place" {
    try runQualCases(&.{
        .{ .q = "SELECT *, upper(name) AS un, row_number() OVER (ORDER BY id DESC) AS rn FROM '$B/t.csv' ORDER BY id", .want = "id,name,amt,un,rn\n1,ana,10.5,ANA,3\n2,bob,20.25,BOB,2\n3,cid,,CID,1\n" },
        .{ .q = "SELECT *, row_number() OVER (ORDER BY id DESC) AS rn, upper(name) AS un FROM '$B/t.csv' QUALIFY rn < 3 ORDER BY id", .want = "id,name,amt,rn,un\n2,bob,20.25,2,BOB\n3,cid,,1,CID\n" },
    });
}

test "join: a key or column the parser renamed is named in a message as the query wrote it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,w\n1,x\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,v\n1,10\n" });
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "k,v\na,10\n" });
    const refuse = @import("harness.zig").expectRefusedAlike;
    try refuse(alloc, &tmp, "SELECT * FROM '$B/l.csv' l JOIN '$B/r.csv' r ON upper(l.w) = r.k;", "join keys an ON expression (string) and `k` (int) are not comparable");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/l.csv' l JOIN '$B/s.csv' s USING (k);", "join keys `k` (int) and `k` (string) are not comparable");
    try refuse(alloc, &tmp, "SELECT count(*) FROM '$B/l.csv' GROUP BY upper(w) HAVING upper(w) > 1;", "cannot compare an expression (string) with 1 (int)");
}

test "join: a qualified column is that table's alone, the FROM table's and a later join's too" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,name\n1,ana\n" });
    try tmp.dir.writeFile(.{ .sub_path = "items.csv", .data = "name,item,q\nana,x,1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "emp.csv", .data = "id,mgr\n1,2\n" });
    const refuse = @import("harness.zig").expectRefusedAlike;
    try refuse(alloc, &tmp, "SELECT a.item FROM '$B/t.csv' a JOIN '$B/items.csv' b ON a.name = b.name;", "unknown column `a.item`");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/t.csv' a JOIN '$B/items.csv' b ON a.name = b.name WHERE a.q > 0;", "unknown column `a.q`");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/t.csv' a JOIN '$B/items.csv' b ON a.name = b.name JOIN '$B/emp.csv' c ON c.id = a.q;", "unknown column `a.q`");
    try refuse(alloc, &tmp, "SELECT count(*) FROM '$B/t.csv' a JOIN '$B/items.csv' b ON a.name = b.name GROUP BY a.item;", "unknown column `a.item`");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/t.csv' a JOIN '$B/items.csv' b ON a.name = b.name ORDER BY a.item;", "unknown column `a.item`");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/t.csv' a JOIN '$B/items.csv' b ON c.id = a.id JOIN '$B/emp.csv' c ON c.id = a.id;", "unknown table `c` in `c.id`");
}

test "join: a second column of one name is named apart, hidden sort and DISTINCT ON keys too" {
    try runQualCases(&.{
        .{ .q = "SELECT b.s, a.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k WHERE a.k = 1", .want = "s,s_r\nu,a\n" },
        .{ .q = "SELECT a.s, b.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k WHERE a.k = 1", .want = "s,s_r\na,u\n" },
        .{ .q = "SELECT b.s, a.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k WHERE a.k <> 2 ORDER BY b.k", .want = "s,s_r\nu,a\nz,c\n" },
        .{ .q = "SELECT DISTINCT ON (b.k) b.s, a.s FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k WHERE a.k <> 2 ORDER BY b.k", .want = "s,s_r\nu,a\nz,c\n" },
    });
}

test "where: a quoted literal against a number or bool is read as one, exactly; one that does not read so is refused" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const in = "id,amt,f,ok\n1,99999.50,1.5,true\n2,100000.25,2.5,false\n3,,,\n";
    const Case = struct { q: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .q = "SELECT id FROM '$IN' WHERE CAST(amt AS DECIMAL(10,2)) < '100000'", .want = "id\n1\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE CAST(amt AS DECIMAL(10,2)) <= ' 99999.505 '", .want = "id\n1\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE '2' > id", .want = "id\n1\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE id IN ('1', '3')", .want = "id\n1\n3\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE f >= '2.5'", .want = "id\n2\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE CAST(ok AS BOOL) = 'yes'", .want = "id\n1\n" },
        .{ .q = "SELECT id FROM '$IN' WHERE CAST(ok AS BOOL) = ' T '", .want = "id\n1\n" },
        .{ .q = "SELECT id, CAST(CASE WHEN id = 1 THEN 't' ELSE 'n' END AS BOOL) AS b FROM '$IN' WHERE id < 3", .want = "id,b\n1,true\n2,false\n" },
        .{ .q = "SELECT id, id = '2' AS two FROM '$IN' WHERE id < 3", .want = "id,two\n1,false\n2,true\n" },
    };
    for (cases) |c| {
        const out = try runToString(alloc, &tmp, in, c.q);
        defer alloc.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("query: {s}\n", .{c.q});
            return e;
        };
    }
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = in });
    const refuse = @import("harness.zig").expectRefusedAlike;
    try refuse(alloc, &tmp, "SELECT * FROM '$B/d.csv' WHERE CAST(amt AS DECIMAL(10,2)) = '1,5';", "`1,5` is not a valid decimal literal");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/d.csv' WHERE id = '1.5';", "`1.5` is not a valid int literal");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/d.csv' WHERE CAST(ok AS BOOL) = 'on';", "`on` is not a valid bool literal");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/d.csv' WHERE CAST(id AS STRING) = id;", "cannot compare");
}

test "where: IS [NOT] DISTINCT FROM compares with nulls as values, never null itself; NULL keys never match a join" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,b\n1,p\n3,q\n,r\n" });
    const in = "a,k\nx,1\ny,2\nz,\n";
    const Case = struct { q: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .q = "SELECT a FROM '$IN' WHERE k IS DISTINCT FROM 1", .want = "a\ny\nz\n" },
        .{ .q = "SELECT a FROM '$IN' WHERE k IS NOT DISTINCT FROM NULL", .want = "a\nz\n" },
        .{ .q = "SELECT a, k IS DISTINCT FROM 2 AS d, k = 2 AS e FROM '$IN'", .want = "a,d,e\nx,true,false\ny,false,true\nz,true,\n" },
        .{ .q = "SELECT a FROM '$IN' WHERE NOT (k IS DISTINCT FROM '2')", .want = "a\ny\n" },
        .{ .q = "SELECT l.a, r.b FROM '$IN' l LEFT JOIN '$B/r.csv' r ON l.k IS NOT DISTINCT FROM r.k", .want = "a,b\nx,p\ny,\nz,r\n" },
        .{ .q = "SELECT l.a, r.b FROM '$IN' l LEFT JOIN '$B/r.csv' r ON l.k = r.k", .want = "a,b\nx,p\ny,\nz,\n" },
        .{ .q = "SELECT l.a FROM '$IN' l ANTI JOIN '$B/r.csv' r ON l.k = r.k", .want = "a\ny\nz\n" },
        .{ .q = "SELECT l.a FROM '$IN' l WHERE l.k NOT IN (SELECT k FROM '$B/r.csv')", .want = "a\n" },
        .{ .q = "SELECT l.a FROM '$IN' l WHERE l.k NOT IN (SELECT k FROM '$B/r.csv' WHERE k > 5)", .want = "a\nx\ny\nz\n" },
    };
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const out = try runToString(alloc, &tmp, in, q);
        defer alloc.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("query: {s}\n", .{c.q});
            return e;
        };
    }
}

test "a WHERE's later conjunct never errs on a row an earlier one dropped, whether few or most rows survive" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "x\n0\n1\n2\n4\n5\n", "x\n0\n0\n0\n0\n5\n" }) |data| {
        try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = data });
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT x FROM '$B/d.csv' WHERE x <> 0 AND 10 / x >= 2 AND x > 0;", 1, &.{});
        const want = if (data[2] == '0' and data[4] == '1') "x\n1\n2\n4\n5\n" else "x\n5\n";
        try expectFile(&tmp, "o.csv", want);
    }
}

test "date comparisons: column against column and against a literal on either side, with and without nulls" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "a,b,c\n2024-01-05,2024-01-07,2024-01-05\n2024-02-01,2024-01-31,\n2024-01-31,2024-01-31,2024-01-31\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/o.csv' AS
        \\SELECT CAST(a AS DATE) < CAST(b AS DATE) AS lt, CAST(a AS DATE) >= '2024-01-31' AS ge_lit,
        \\       '2024-01-31' = CAST(b AS DATE) AS lit_eq, CAST(a AS DATE) <> CAST(c AS DATE) AS ne_null
        \\FROM '$B/d.csv';
    , 1, &.{});
    try expectFile(&tmp, "o.csv", "lt,ge_lit,lit_eq,ne_null\ntrue,false,false,false\nfalse,true,true,\nfalse,true,true,false\n");
}

test "a WHERE's NULL conjunct keeps its row in for the ones after it, as AND's short-circuit does, then drops it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "x,y\n1,1\n,0\n2,2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    const a = parena.allocator();
    const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/o.csv' AS SELECT x, y FROM '{s}/t.csv' WHERE CAST(x AS INT) > 0 AND 10 / CAST(y AS INT) > 1;", .{ base, base });
    var rdiag: Diag = .{};
    const msg = if (exec(alloc, script, .{ .log = .{ .quiet = true } }, &rdiag)) |_|
        return error.TestUnexpectedResult
    else |e| if (rdiag.msg.len > 0) rdiag.msg else basalt.runtime.failLabel(e);
    try std.testing.expect(std.mem.indexOf(u8, msg, "division by zero") != null);

    var rows = std.array_list.Managed(u8).init(alloc);
    defer rows.deinit();
    var want = std.array_list.Managed(u8).init(alloc);
    defer want.deinit();
    try rows.appendSlice("a,b,c\n");
    try want.appendSlice("a\n");
    for (0..3000) |i| {
        const av: ?usize = if (i % 7 == 0) null else i % 50;
        const bv: ?usize = if (i % 11 == 0) null else i % 3;
        if (av) |v| try rows.writer().print("{d},", .{v}) else try rows.appendSlice(",");
        if (bv) |v| try rows.writer().print("{d},{d}\n", .{ v, i }) else try rows.writer().print(",{d}\n", .{i});
        if (av != null and bv != null and av.? < 5 and bv.? != 0 and i % 2 == 0) try want.writer().print("{d}\n", .{i});
    }
    try tmp.dir.writeFile(.{ .sub_path = "n.csv", .data = rows.items });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT c AS a FROM '$B/n.csv' WHERE a < 5 AND b <> 0 AND c % 2 = 0;", 1, &.{});
    try expectFile(&tmp, "o.csv", want.items);
}

test "a WHERE narrowed twice keeps every column of the surviving rows, those no later conjunct reads included" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var rows = std.array_list.Managed(u8).init(alloc);
    defer rows.deinit();
    var want2 = std.array_list.Managed(u8).init(alloc);
    defer want2.deinit();
    var want1 = std.array_list.Managed(u8).init(alloc);
    defer want1.deinit();
    try rows.appendSlice("a,b,c,s,n\n");
    try want2.appendSlice("c,s,n,a\n");
    try want1.appendSlice("s,c\n");
    for (0..5000) |i| {
        const a = i % 50;
        const b: ?usize = if (i % 13 == 0) null else i % 3;
        if (b) |v| {
            try rows.writer().print("{d},{d},{d},str{d}x,", .{ a, v, i, i * 7 });
        } else try rows.writer().print("{d},,{d},str{d}x,", .{ a, i, i * 7 });
        if (i % 5 == 0) try rows.appendSlice("\n") else try rows.writer().print("{d}\n", .{i % 9});
        if (a < 10 and b != null and b.? == 1 and i % 4 != 3) {
            try want2.writer().print("{d},str{d}x,", .{ i, i * 7 });
            if (i % 5 == 0) try want2.writer().print(",{d}\n", .{a}) else try want2.writer().print("{d},{d}\n", .{ i % 9, a });
        }
        if (a < 10) try want1.writer().print("str{d}x,{d}\n", .{ i * 7, i });
    }
    try tmp.dir.writeFile(.{ .sub_path = "w.csv", .data = rows.items });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT c, s, n, a FROM '$B/w.csv' WHERE a < 10 AND b = 1 AND c % 4 <> 3;", 1, &.{});
    try expectFile(&tmp, "o.csv", want2.items);
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT s, c FROM '$B/w.csv' WHERE a < 10 AND a < 20;", 1, &.{});
    try expectFile(&tmp, "o.csv", want1.items);
}

test "a LEFT JOIN's ON with thousands of conjuncts stays shallow once split into keys, narrowing and residual" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "jl.csv", .data = "x,y\n1,1\n2,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "jr.csv", .data = "x,z\n1,9999999\n2,5\n" });
    for ([_]bool{ false, true }) |both_sides| {
        var q = std.array_list.Managed(u8).init(alloc);
        defer q.deinit();
        try q.appendSlice("LOAD INTO '$B/o.csv' AS SELECT a.x, b.z FROM '$B/jl.csv' a LEFT JOIN '$B/jr.csv' b ON a.x = b.x");
        for (0..3000) |k| {
            try q.appendSlice(" AND ");
            try q.writer().print("{s}b.z > {d}", .{ if (both_sides) "a.y + " else "", k });
        }
        try q.append(';');
        try checkAndRun(alloc, &tmp, q.items, 1, &.{});
        try expectFile(&tmp, "o.csv", "x,z\n1,9999999\n2,\n");
    }
}

test "text_chunks cuts a text at whitespace past half its size, overlapping into the next word, and UNNEST takes the call; its rule is pinned here, since an embedding is of exactly these pieces" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(alloc, &tmp,
        \\id,body
        \\1,"The quick brown fox jumps over the lazy dog. Pack my box with five dozen liquor jugs."
        \\2,
        \\3,""
        \\4,"supercalifragilisticexpialidocious"
        \\5,"ação é útil na região sul"
        \\
    , "SELECT d.id, c.no, c.start, c.text, substr(d.body, c.start, length(c.text)) = c.text AS ok FROM '$IN' d CROSS JOIN UNNEST(text_chunks(d.body, 20, 5)) AS c ORDER BY d.id, c.no");
    defer alloc.free(out);
    try std.testing.expectEqualStrings(
        "id,no,start,text,ok\n" ++
            "1,1,1,The quick brown fox ,true\n" ++
            "1,2,17,fox jumps over the ,true\n" ++
            "1,3,32,the lazy dog. Pack ,true\n" ++
            "1,4,46,Pack my box with ,true\n" ++
            "1,5,58,with five dozen ,true\n" ++
            "1,6,74,liquor jugs.,true\n" ++
            "4,1,1,supercalifragilistic,true\n" ++
            "4,2,16,isticexpialidocious,true\n" ++
            "5,1,1,ação é útil na ,true\n" ++
            "5,2,13,na região sul,true\n",
        out,
    );
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "body\nsome text\n" });
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT text_chunks(body, 0) AS c FROM '$B/t.csv';", 1, "text_chunks: size must be positive, got 0");
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT text_chunks(body, 10, 10) AS c FROM '$B/t.csv';", 1, "text_chunks: overlap must be from 0 to below size (10), got 10");
}

test "string_split gives the pieces UNNEST(SPLIT(…)) gives, as a list that unnests, counts and indexes; str_split and string_to_array are its other names" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "tags.csv", .data = "id,tags\n1,\"A,b,,C\"\n2,\n3,\"\"\n4,x\n" });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/split.csv' AS SELECT id, t FROM '$B/tags.csv' CROSS JOIN UNNEST(SPLIT(tags, ',')) AS t ORDER BY id;", 1, &.{});
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/list.csv' AS SELECT d.id, t FROM '$B/tags.csv' d CROSS JOIN UNNEST(string_split(d.tags, ',')) AS t ORDER BY d.id;", 1, &.{});
    const want = "id,t\n1,A\n1,b\n1,\"\"\n1,C\n3,\"\"\n4,x\n";
    try expectFile(&tmp, "split.csv", want);
    try expectFile(&tmp, "list.csv", want);
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/lower.csv' AS SELECT d.id, t FROM '$B/tags.csv' d CROSS JOIN UNNEST(str_split(lower(d.tags), ',')) AS t WHERE d.id = 1;", 1, &.{});
    try expectFile(&tmp, "lower.csv", "id,t\n1,a\n1,b\n1,\"\"\n1,c\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/n.csv' AS SELECT id, cardinality(string_split(tags, ',')) AS n, string_to_array(tags, ',')[2] AS second, string_split(tags, ',') AS l FROM '$B/tags.csv' ORDER BY id;", 1, &.{});
    try expectFile(&tmp, "n.csv", "id,n,second,l\n1,4,b,\"[\"\"A\"\",\"\"b\"\",\"\"\"\",\"\"C\"\"]\"\n2,,,\n3,1,,\"[\"\"\"\"]\"\n4,1,,\"[\"\"x\"\"]\"\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT string_split(tags, '') AS l FROM '$B/tags.csv';", "the delimiter cannot be empty");
    try expectRunRefuses(alloc, &tmp, "SELECT string_split(tags, substr(tags, 9)) AS l FROM '$B/tags.csv';", 1, "string_split: the delimiter cannot be empty");
}

test "trim, btrim, ltrim and rtrim take an optional set of characters to strip; with none they strip whitespace as trim always did" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "codes.csv", .data = "id,code\n1,\"  00120 \"\n2,\"--ação--\"\n3,\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/t.csv' AS SELECT id, trim(code) AS t, ltrim(trim(code), '0') AS l, rtrim(code) AS r,
        \\  btrim(code, '-') AS b, trim(code, ' 0') AS s FROM '$B/codes.csv' ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "t.csv", "id,t,l,r,b,s\n1,00120,120,  00120,  00120 ,12\n2,--ação--,--ação--,--ação--,ação,--ação--\n3,,,,,\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT ltrim(code, '0', '1') AS x FROM '$B/codes.csv';", "`ltrim` takes (s[, characters])");
}

test "a catalog's misspelt items pair up by jaro_winkler_similarity over a self cross join, and a prefix-blocked join compares only the pairs that share it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "items.csv", .data = 
        \\code,descr
        \\1,ABRACADEIRA NYLON 3.6X200MM
        \\2, bracadeira nylon 3.6x200mm
        \\3,TRAVESSA METALICA 1.00M
        \\4,TREVESSA METALICA 1.00M
        \\5,ANDAIME SCAFOM-RUX 1.50M
        \\6,ANDAIME SCASFON-RUX 1.50M
        \\7,PARAFUSO SEXTAVADO M8
        \\8,PORCA SEXTAVADA M8
        \\9,TRAVA QUEDAS
        \\10,ARRUELA LISA M8
        \\11,
        \\
    });
    const items = "WITH items AS (SELECT code, upper(trim(descr)) AS d FROM '$B/items.csv') ";
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/pairs.csv' AS " ++ items ++
        \\SELECT a.code, b.code AS other, round(jaro_winkler_similarity(a.d, b.d), 4) AS jw, levenshtein(a.d, b.d) AS lev,
        \\  damerau_levenshtein(a.d, b.d) AS dl, round(trigram_similarity(a.d, b.d), 4) AS trgm, soundex(b.d) AS sx
        \\FROM items a CROSS JOIN items b
        \\WHERE a.code < b.code AND jaro_winkler_similarity(a.d, b.d) > 0.92 ORDER BY a.code;
    , 1, &.{});
    try expectFile(&tmp, "pairs.csv", "code,other,jw,lev,dl,trgm,sx\n1,2,0.9236,1,1,0.8333,B623\n3,4,0.9404,1,1,0.7778,T612\n5,6,0.9322,2,2,0.7,A535\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/blocked.csv' AS " ++ items ++
        \\SELECT a.code, b.code AS other FROM items a JOIN items b ON left(a.d, 2) = left(b.d, 2)
        \\WHERE a.code < b.code AND jaro_winkler_similarity(a.d, b.d) > 0.92 ORDER BY a.code;
    , 1, &.{});
    try expectFile(&tmp, "blocked.csv", "code,other\n3,4\n5,6\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/nulls.csv' AS " ++ items ++
        \\SELECT code, levenshtein(d, 'X') AS lev, jaro_similarity(d, 'X') AS j, soundex(d) AS sx FROM items WHERE code IN (9, 11) ORDER BY code;
    , 1, &.{});
    try expectFile(&tmp, "nulls.csv", "code,lev,j,sx\n9,12,0,T612\n11,,,\n");
}

test "a pattern takes \\b and \\B as word boundaries; one the engine cannot read is refused naming the construct and its position, at check when literal and at run when read from a column" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "id,descr,pat\n1,PARAFUSO M8 X 30,M\\d+\n2,PORCA M8X1,(?<=M)\\d\n3,ARRUELA M10,\\bM\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/b.csv' AS SELECT id, regexp_extract(descr, '\bM\d+\b') AS m, regexp_matches(descr, 'M\d+\B') AS glued,
        \\  regexp_replace(descr, '\b', '|', 'g') AS marks FROM '$B/d.csv' ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "b.csv", "id,m,glued,marks\n1,M8,false,|PARAFUSO| |M8| |X| |30|\n2,,true,|PORCA| |M8X1|\n3,M10,true,|ARRUELA| |M10|\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT regexp_extract(descr, '(?<=M)\\d+') AS n FROM '$B/d.csv';", "regular expression `(?<=M)\\d+`: lookbehind `(?<=` at position 1 is not supported");
    try expectRefusedAlike(alloc, &tmp, "SELECT regexp_matches(descr, '[[:digit:]]') AS n FROM '$B/d.csv';", "regular expression `[[:digit:]]`: POSIX class `[:digit:]` at position 2 is not supported");
    try expectRunRefuses(alloc, &tmp, "SELECT regexp_matches(descr, pat) AS n FROM '$B/d.csv';", 1, "regular expression `(?<=M)\\d`: lookbehind `(?<=` at position 1 is not supported");
}

test "regexp_extract_all pulls every dimension out of a description as a list that unnests, counts and indexes, a group's text of each, an empty list for none" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "dims.csv", .data = "id,descr\n1,\"ANDAIME 0,30 X 2,75M = 3,13M\"\n2,\"TUBO 1,50M\"\n3,PORCA M8\n4,\n" });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/rows.csv' AS SELECT d.id, t.m FROM '$B/dims.csv' d
        \\CROSS JOIN UNNEST(regexp_extract_all(d.descr, '\d+,\d+')) AS t(m) ORDER BY d.id, t.m;
    , 1, &.{});
    try expectFile(&tmp, "rows.csv", "id,m\n1,\"0,30\"\n1,\"2,75\"\n1,\"3,13\"\n2,\"1,50\"\n");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/lists.csv' AS SELECT id, cardinality(regexp_extract_all(descr, '\d+,\d+')) AS n,
        \\  regexp_extract_all(descr, '(\d+),(\d+)', 2)[1] AS cents, regexp_extract_all(descr, '\b[A-Z]+\b') AS words
        \\FROM '$B/dims.csv' ORDER BY id;
    , 1, &.{});
    try expectFile(&tmp, "lists.csv", "id,n,cents,words\n1,3,30,\"[\"\"ANDAIME\"\",\"\"X\"\"]\"\n2,1,50,\"[\"\"TUBO\"\"]\"\n3,0,,\"[\"\"PORCA\"\"]\"\n4,,,\n");
    try expectRefusedAlike(alloc, &tmp, "SELECT regexp_extract_all(descr, '(\\d+)', 2) AS l FROM '$B/dims.csv';", "`regexp_extract_all` group 2 is not in the pattern");
}

test "a supplier spelt eight ways meets its name by trigram_similarity after unaccent, and two other suppliers do not" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "sup.csv", .data = 
        \\name
        \\METALURGICA SAO JOSE LTDA
        \\METALURGICA SÃO JOSÉ LTDA
        \\Metalurgica Sao Jose Ltda.
        \\METALURGICA S. JOSE LTDA
        \\METALÚRGICA SÃO JOSÉ
        \\METAL. SAO JOSE LTDA
        \\METALURGICA SAO JOSE - LTDA
        \\METALURGIA SAO JOSE LTDA
        \\SAO JOSE MATERIAIS LTDA
        \\METALURGICA SANTA RITA LTDA
        \\
    });
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/raw.csv' AS SELECT name, round(trigram_similarity(name, 'METALURGICA SAO JOSE LTDA'), 4) AS s FROM '$B/sup.csv'
        \\WHERE trigram_similarity(name, 'METALURGICA SAO JOSE LTDA') < 0.9 ORDER BY s DESC;
    , 1, &.{});
    try expectFile(&tmp, "raw.csv", "name,s\nMETALURGICA S. JOSE LTDA,0.8519\nMETALURGIA SAO JOSE LTDA,0.8214\nMETAL. SAO JOSE LTDA,0.7037\nMETALURGICA SÃO JOSÉ LTDA,0.6774\nMETALURGICA SANTA RITA LTDA,0.5588\nSAO JOSE MATERIAIS LTDA,0.4286\nMETALÚRGICA SÃO JOSÉ,0.3824\n");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/same.csv' AS SELECT count(*) AS n, min(soundex(unaccent(name))) AS sx FROM '$B/sup.csv'
        \\WHERE trigram_similarity(unaccent(name), 'METALURGICA SAO JOSE LTDA') > 0.6;
    , 1, &.{});
    try expectFile(&tmp, "same.csv", "n,sx\n8,M342\n");
}

test "a filter on a later join's key keeps the earlier join's qualifier when restated for the probe side" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "orders.csv", .data = "id,cust_id,region_id\n1,10,5\n2,11,9\n3,12,9\n" });
    try tmp.dir.writeFile(.{ .sub_path = "customers.csv", .data = "id,region_id\n10,5\n11,5\n12,7\n" });
    try tmp.dir.writeFile(.{ .sub_path = "regions.csv", .data = "id\n5\n7\n9\n" });
    for ([_]usize{ 1, 4 }) |j| {
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT o.id FROM '$B/orders.csv' o JOIN '$B/customers.csv' c ON c.id = o.cust_id JOIN '$B/regions.csv' r ON r.id = c.region_id WHERE r.id = 5 ORDER BY o.id;", j, &.{});
        try expectFile(&tmp, "o.csv", "id\n1\n2\n");
    }
}

test "a CROSS JOIN whose WHERE equates its two sides answers as the JOIN ON it becomes: NULL keys match nothing, other conjuncts still filter" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,g,x\n1,a,10\n2,b,20\n3,,30\n4,a,40\n";
    const d = "WITH d AS (SELECT 'a' AS g, 'Alfa' AS nome UNION ALL SELECT 'b', 'Beta' UNION ALL SELECT CAST(NULL AS STRING), 'Nulo') ";
    const via_on = try runToString(alloc, &tmp, input, d ++ "SELECT t.id, d.nome FROM '$IN' t JOIN d ON d.g = t.g WHERE t.x > 10 ORDER BY t.id");
    defer alloc.free(via_on);
    const via_where = try runToString(alloc, &tmp, input, d ++ "SELECT t.id, d.nome FROM '$IN' t CROSS JOIN d WHERE d.g = t.g AND t.x > 10 ORDER BY t.id");
    defer alloc.free(via_where);
    try std.testing.expectEqualStrings("id,nome\n2,Beta\n4,Alfa\n", via_on);
    try std.testing.expectEqualStrings(via_on, via_where);
}

test "FROM a, b is a CROSS JOIN, its WHERE equality a key; FROM t, UNNEST(...) explodes as CROSS JOIN UNNEST does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,g,tags\n1,a,x;y\n2,b,z\n3,,w\n";
    const d = "WITH d AS (SELECT 'a' AS g, 'Alfa' AS nome UNION ALL SELECT 'b', 'Beta') ";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = d ++ "SELECT t.id, d.nome FROM '$IN' t, d WHERE d.g = t.g ORDER BY t.id", .want = "id,nome\n1,Alfa\n2,Beta\n" },
        .{ .q = d ++ "SELECT count(*) AS n FROM '$IN' t, d", .want = "n\n6\n" },
        .{ .q = "SELECT id, tag FROM '$IN' t, UNNEST(SPLIT(tags, ';')) AS tag ORDER BY id, tag", .want = "id,tag\n1,x\n1,y\n2,z\n3,w\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, input, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "UNNEST(SPLIT(expr, d)) and UNNEST(JSON_EACH(expr)) take any value, keeping the columns it reads; AS t(col) names the column, which t.col reads too" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,tags\n1,{A1;b}\n2,{a2}\n";
    const e = "WITH e AS (SELECT id, tags, CASE WHEN id = 1 THEN json_array('P', 'Q') ELSE json_array() END AS js FROM '$IN') ";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = e ++ "SELECT tag, count(*) AS n FROM e CROSS JOIN UNNEST(SPLIT(lower(regexp_replace(tags, '[{}]', '', 'g')), ';')) AS t(tag) GROUP BY tag ORDER BY tag", .want = "tag,n\na1,1\na2,1\nb,1\n" },
        .{ .q = e ++ "SELECT e.id, t.tag FROM e CROSS JOIN UNNEST(SPLIT(regexp_replace(tags, '[{}]', '', 'g'), ';')) AS t(tag) WHERE t.tag <> 'b' ORDER BY t.tag", .want = "id,tag\n1,A1\n2,a2\n" },
        .{ .q = e ++ "SELECT id, tags, x FROM e CROSS JOIN UNNEST(JSON_EACH(lower(js))) AS x ORDER BY x", .want = "id,tags,x\n1,{A1;b},p\n1,{A1;b},q\n" },
        .{ .q = e ++ "SELECT id, unnest FROM e CROSS JOIN UNNEST(JSON_EACH('[1,2]')) WHERE id = 2 ORDER BY unnest", .want = "id,unnest\n2,1\n2,2\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, input, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "VALUES is a table of written rows, columns column1.. typed as a UNION's: alone, in FROM, in a CTE, after UNION ALL, and under INSERT with a column list" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "VALUES (1, 'a'), (2, 'b')", .want = "column1,column2\n1,a\n2,b\n" },
        .{ .q = "SELECT column2 FROM (VALUES (1, 'a'), (2.5, NULL)) v ORDER BY column1 DESC", .want = "column2\n\na\n" },
        .{ .q = "WITH v AS (VALUES (3, CAST('2025-01-02' AS DATE))) SELECT column1 + 1 AS n FROM v", .want = "n\n4\n" },
        .{ .q = "SELECT 1 AS column1 UNION ALL VALUES (2) ORDER BY 1 DESC", .want = "column1\n2\n1\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, "x\n1\n", c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,name\n1,a\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const ins = try std.fmt.allocPrint(alloc, "INSERT INTO '{s}/t.csv' (id, name) VALUES (2, 'b'), (3, 'c');", .{base});
    defer alloc.free(ins);
    const out = try runScript(alloc, &tmp, ins, &.{});
    defer alloc.free(out);
    try expectFile(&tmp, "t.csv", "id,name\n1,a\n2,b\n3,c\n");
}

test "a derived table's AS v(a, b) and a CTE's v(a, b) rename the query's first columns in order, swaps included; a query under * is refused" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT id, name FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, name) ORDER BY id DESC", .want = "id,name\n2,b\n1,a\n" },
        .{ .q = "WITH v(b, a) AS (SELECT 1 AS a, 2 AS b) SELECT a, b FROM v", .want = "a,b\n2,1\n" },
        .{ .q = "WITH v(id) AS (SELECT 1 AS a, 2 AS b) SELECT * FROM v", .want = "id,b\n1,2\n" },
        .{ .q = "SELECT v.k FROM (SELECT x, count(*) AS c FROM '$IN' GROUP BY x) v(k, n) WHERE v.n = 1 ORDER BY 1", .want = "k\n1\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, "x\n1\n2\n2\n", c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "WHERE equalities of a comma join answer as the ON they become: every one a key, computed ones too, and a DATE against a TIMESTAMP tested per pair" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "id,g,k,d\n1,0,K1,2025-01-02\n2,1,K2,2025-01-03\n3,0,K3,2025-01-04\n";
    const r = "WITH r AS (SELECT 1 AS id, 0 AS g, 'k1' AS k, CAST('2025-01-02 00:00:00' AS TIMESTAMP) AS ts UNION ALL SELECT 2, 1, 'k2', CAST('2025-01-03 10:00:00' AS TIMESTAMP) UNION ALL SELECT 3, 1, 'k3', CAST('2025-01-04 00:00:00' AS TIMESTAMP)) ";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = r ++ "SELECT a.id FROM '$IN' a, r WHERE a.g = r.g AND a.id = r.id ORDER BY a.id", .want = "id\n1\n2\n" },
        .{ .q = r ++ "SELECT a.id FROM '$IN' a, r WHERE lower(a.k) = r.k AND a.id = r.id ORDER BY a.id", .want = "id\n1\n2\n3\n" },
        .{ .q = r ++ "SELECT a.id, r.id AS rid FROM '$IN' a, r WHERE CAST(a.d AS DATE) = r.ts ORDER BY a.id", .want = "id,rid\n1,1\n3,3\n" },
        .{ .q = r ++ "SELECT * FROM '$IN' a, r WHERE a.id = r.id AND a.g = r.g ORDER BY a.id", .want = "id,g,k,d,id_r,g_r,k_r,ts\n1,0,K1,2025-01-02,1,0,k1,2025-01-02 00:00:00\n2,1,K2,2025-01-03,2,1,k2,2025-01-03 10:00:00\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, input, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "VALUES of values known before the run is one read: twenty thousand rows in batches, a NULL kept NULL" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var q = std.array_list.Managed(u8).init(alloc);
    defer q.deinit();
    try q.appendSlice("SELECT count(*) AS n, sum(column1) AS s, count(column2) AS named FROM (VALUES ");
    for (0..20000) |i| {
        if (i > 0) try q.appendSlice(", ");
        try q.writer().print("({d}, {s})", .{ i, if (i % 2 == 0) "'x'" else "NULL" });
    }
    try q.appendSlice(") v");
    const got = try runToString(alloc, &tmp, "x\n1\n", q.items);
    defer alloc.free(got);
    try std.testing.expectEqualStrings("n,s,named\n20000,199990000,10000\n", got);
}

test "GROUP BY ALL over a * groups by its columns wherever the * stands, aggregates reading what EXCEPT left out or REPLACE changed" {
    const alloc = std.testing.allocator;
    const input = "k,g,x\n1,a,10\n1,a,10\n2,b,5\n1,a,7\n2,,5\n";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT *, count(*) AS n FROM '$IN' GROUP BY ALL ORDER BY k, g, x", .want = "k,g,x,n\n1,a,7,1\n1,a,10,2\n2,b,5,1\n2,,5,1\n" },
        .{ .q = "SELECT * EXCEPT (x), sum(x) AS s FROM '$IN' GROUP BY ALL ORDER BY k, g", .want = "k,g,s\n1,a,27\n2,b,5\n2,,5\n" },
        .{ .q = "SELECT count(*) AS n, * FROM '$IN' GROUP BY ALL HAVING count(*) > 1", .want = "n,k,g,x\n2,1,a,10\n" },
        .{ .q = "SELECT * EXCEPT (x), x > 6 AS big, sum(x) + count(*) AS s FROM '$IN' GROUP BY ALL ORDER BY k, g", .want = "k,g,big,s\n1,a,true,30\n2,b,false,6\n2,,false,6\n" },
        .{ .q = "SELECT * REPLACE (k * 2 AS k), max(k) AS m, count(*) AS n FROM '$IN' GROUP BY ALL HAVING k > 2 AND g IS NOT NULL", .want = "k,g,x,m,n\n4,b,5,2,1\n" },
        .{ .q = "SELECT * RENAME (g AS grp) , count(*) AS n FROM '$IN' GROUP BY ALL ORDER BY n DESC, x, grp LIMIT 2", .want = "k,grp,x,n\n1,a,10,2\n2,b,5,1\n" },
        .{ .q = "SELECT a.*, sum(b.x) AS s FROM (SELECT DISTINCT k, g FROM '$IN') a JOIN '$IN' b ON a.k = b.k AND a.g = b.g GROUP BY ALL ORDER BY k", .want = "k,g,s\n1,a,27\n2,b,5\n" },
        .{ .q = "WITH c AS (SELECT * EXCEPT (x), avg(x) AS m, count(DISTINCT x) AS d FROM '$IN' GROUP BY ALL) SELECT m, d FROM c WHERE k = 1", .want = "m,d\n9,2\n" },
    };
    for (cases) |c| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const out = try runToString(alloc, &tmp, input, c.q);
        defer alloc.free(out);
        std.testing.expectEqualStrings(c.want, out) catch |e| {
            std.debug.print("{s}\n", .{c.q});
            return e;
        };
    }
}

test "an item reads the aliases of the items before it, and WHERE any of them, unless what it reads has a column of that name" {
    const alloc = std.testing.allocator;
    const harness = @import("harness.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,x,y,g\n1,10,1,a\n2,20,2,a\n3,30,3,b\n4,,4,b\n" });
    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "id,z\n1,100\n2,200\n3,300\n" });
    try harness.checkAndRun(alloc, &tmp, "LOAD INTO '$B/t.parquet' AS SELECT * FROM '$B/t.csv';", 1, &.{});
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT x * 2 AS calc, calc * 5 AS result FROM $T ORDER BY id", .want = "calc,result\n20,100\n40,200\n60,300\n,\n" },
        .{ .q = "SELECT x * 2 AS a, a + 1 AS b, b * a AS c FROM $T WHERE c > 500 ORDER BY id", .want = "a,b,c\n40,41,1640\n60,61,3660\n" },
        .{ .q = "SELECT x * 2 AS x, x * 5 AS r FROM $T WHERE x > 20", .want = "x,r\n60,150\n" },
        .{ .q = "SELECT CAST(x AS VARCHAR) AS x, x * 2 AS r FROM $T WHERE id = 1", .want = "x,r\n10,20\n" },
        .{ .q = "SELECT * EXCEPT (g), x * y AS p, p + 1 AS q FROM $T WHERE p > 20 ORDER BY id", .want = "id,x,y,p,q\n2,20,2,40,41\n3,30,3,90,91\n" },
        .{ .q = "SELECT x % 20 AS k, count(*) AS n FROM $T WHERE k = 10 GROUP BY k", .want = "k,n\n10,2\n" },
        .{ .q = "SELECT x % 20 AS k, k * 10 AS q, count(*) AS n, sum(k) AS s FROM $T WHERE x > 0 GROUP BY ALL ORDER BY k", .want = "k,q,n,s\n0,0,1,0\n10,100,2,20\n" },
        .{ .q = "SELECT x % 20 AS k, k * 10 AS q, q + 1 AS r, count(*) AS n FROM $T WHERE x > 0 GROUP BY k, 3 ORDER BY k", .want = "k,q,r,n\n0,0,1,1\n10,100,101,2\n" },
        .{ .q = "SELECT x % 20 AS x, x * 10 AS q, count(*) AS n FROM $T WHERE id < 3 GROUP BY ALL ORDER BY q", .want = "x,q,n\n10,100,1\n0,200,1\n" },
        .{ .q = "SELECT a.x * b.z AS m, m + 1 AS n FROM $T a JOIN '$B/u.csv' b ON a.id = b.id WHERE m > 1000 ORDER BY m", .want = "m,n\n4000,4001\n9000,9001\n" },
        .{ .q = "SELECT x * 2 AS z, z + 1 AS n FROM $T a JOIN '$B/u.csv' b ON a.id = b.id WHERE z > 100 ORDER BY a.id", .want = "z,n\n40,201\n60,301\n" },
        .{ .q = "SELECT id, x - y AS d, sum(d) OVER (ORDER BY d DESC) AS s FROM $T WHERE d IS NOT NULL ORDER BY id", .want = "id,d,s\n1,9,54\n2,18,45\n3,27,27\n" },
        .{ .q = "SELECT x AS y, sum(y) OVER () AS s FROM $T WHERE id < 3 ORDER BY id", .want = "y,s\n10,30\n20,30\n" },
        .{ .q = "SELECT x * 2 AS a, a + 1 AS b, sum(b) OVER () AS s FROM $T WHERE id < 3 ORDER BY id", .want = "a,b,s\n20,21,62\n40,41,62\n" },
        .{ .q = "WITH c AS (SELECT x * 2 AS a, a * 2 AS b FROM $T) SELECT b, b + a AS s, s * 2 AS t FROM c WHERE t > 130 ORDER BY b", .want = "b,s,t\n80,120,240\n120,180,360\n" },
        .{ .q = "SELECT id, (SELECT max(z) FROM '$B/u.csv') AS mz, mz - x AS dif FROM $T WHERE dif < 285 ORDER BY id", .want = "id,mz,dif\n2,300,280\n3,300,270\n" },
    };
    for (cases) |c| for ([_][]const u8{ "'$B/t.csv'", "'$B/t.parquet'" }) |file| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.mem.replaceOwned(u8, alloc, c.q, "$T", file);
        defer alloc.free(script);
        const load = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{script});
        defer alloc.free(load);
        errdefer std.debug.print("{s} -j {d}\n", .{ script, threads });
        try harness.checkAndRun(alloc, &tmp, load, threads, &.{});
        try harness.expectFile(&tmp, "out.csv", c.want);
    };
    const refused = [_][2][]const u8{
        .{ "SELECT random() AS r, r * 2 AS t FROM '$B/t.csv'", "`r` gives another value each time it is read" },
        .{ "SELECT calc * 5 AS r, x * 2 AS calc FROM '$B/t.csv'", "unknown field `calc`" },
        .{ "SELECT x AS a, a + a AS b, b + b AS c, c + c AS d, d + d AS e, e + e AS f, f + f AS h, h + h AS i, i + i AS j, j + j AS k, k + k AS l, l + l AS m, m + m AS n, n + n AS o FROM '$B/t.csv'", "is too long an expression" },
    };
    for (refused) |c| {
        const load = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{c[0]});
        defer alloc.free(load);
        if (std.mem.indexOf(u8, c[1], "too long") != null) {
            try std.testing.expectError(error.ParseFailed, harness.checkAndRun(alloc, &tmp, load, 1, &.{}));
        } else try harness.expectRefusedAlike(alloc, &tmp, load, c[1]);
    }
}

test "ORDER BY and DISTINCT ON keys of one name from both sides of a join each sort by their own column, selected, renamed or neither" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const with =
        \\WITH a AS (SELECT * FROM (VALUES (1, 2, 9), (2, 1, 8), (3, 2, 7), (4, 1, 9)) t(id, v, w)),
        \\     b AS (SELECT * FROM (VALUES (1, 5, 1), (2, 5, 2), (3, 6, 1), (4, 6, 2)) t(id, v, w)),
        \\     c AS (SELECT * FROM (VALUES (1, 3, 0), (2, 3, 1), (3, 3, 0), (4, 4, 1)) t(id, v, w))
    ;
    const from = "FROM a JOIN b ON a.id = b.id JOIN c ON c.id = a.id";
    const cases = [_][2][]const u8{
        .{ "SELECT a.id $F ORDER BY b.v, a.v", "id\n2\n1\n4\n3\n" },
        .{ "SELECT a.id $F ORDER BY b.v DESC, a.v", "id\n4\n3\n2\n1\n" },
        .{ "SELECT a.id $F ORDER BY b.v, a.v LIMIT 1", "id\n2\n" },
        .{ "SELECT a.id $F ORDER BY c.v DESC, b.v, a.v", "id\n4\n2\n1\n3\n" },
        .{ "SELECT a.id, a.v $F ORDER BY c.v, b.v, a.v", "id,v\n2,1\n1,2\n3,2\n4,1\n" },
        .{ "SELECT a.id, c.v, b.v $F ORDER BY a.v, b.v DESC", "id,v,v_r\n4,4,6\n2,3,5\n3,3,6\n1,3,5\n" },
        .{ "SELECT a.id, a.w AS v $F ORDER BY b.v, a.v", "id,v\n2,8\n1,9\n4,9\n3,7\n" },
        .{ "SELECT DISTINCT ON (b.v) a.id $F ORDER BY b.v, a.v", "id\n2\n4\n" },
        .{ "SELECT DISTINCT ON (b.v, a.v) c.v, b.v, a.id $F ORDER BY b.v, a.v DESC", "v,v_r,id\n3,5,1\n3,5,2\n3,6,3\n4,6,4\n" },
    };
    for (cases) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        const q = try std.mem.replaceOwned(u8, alloc, c[0], "$F", from);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS {s} {s};", .{ with, q });
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, 1, &.{});
        try expectFile(&tmp, "out.csv", c[1]);
    }
}

test "a LIMIT over a LIMIT, written or left by a condition that is never true, over one lane and four" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "x,d\n1,5\n2,6\n3,7\n" });
    for ([_][2][]const u8{
        .{ "SELECT * FROM (SELECT x FROM '$B/t.csv' LIMIT 2) q LIMIT 1", "x\n1\n" },
        .{ "SELECT * FROM (SELECT * FROM '$B/t.csv' WHERE DATE '2024-01-05' IS NULL) q WHERE 1 = 2", "x,d\n" },
    }) |c| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{c[0]});
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, threads, &.{});
        try expectFile(&tmp, "out.csv", c[1]);
    };
}

test "ORDER BY a position under a `*` counts the columns of the file, however few of them the query around it reads" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,a,b,v\n0,6,1,40\n1,1,2,30\n2,2,3,20\n3,3,4,10\n" });
    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "k,w\n0,5\n2,4\n3,6\n" });
    for ([_][2][]const u8{
        .{ "SELECT v, id FROM (SELECT * FROM '$B/t.csv' ORDER BY 2, 1 LIMIT 2) q", "v,id\n30,1\n20,2\n" },
        .{ "SELECT v FROM (SELECT * FROM '$B/t.csv' ORDER BY 3 DESC LIMIT 1) q", "v\n10\n" },
        .{ "SELECT v FROM (SELECT * FROM '$B/t.csv' JOIN '$B/u.csv' ON k = id ORDER BY 6 LIMIT 1) q", "v\n20\n" },
        .{ "SELECT z FROM (SELECT * FROM (SELECT id, a, v + 1 AS z FROM '$B/t.csv') r ORDER BY 2, 1 LIMIT 1) q", "z\n31\n" },
        .{ "SELECT v FROM (SELECT t.*, w FROM '$B/t.csv' t JOIN '$B/u.csv' ON k = id ORDER BY 5 DESC LIMIT 2) q", "v\n10\n40\n" },
        .{ "SELECT z FROM (SELECT q.a, q.v AS z FROM (SELECT * FROM (VALUES (5, 1)) s(x, y) JOIN '$B/t.csv' t ON t.b > s.y) q JOIN '$B/u.csv' u ON q.id = u.k) w ORDER BY 1", "z\n10\n20\n" },
    }) |c| for ([_]usize{ 1, 4 }) |threads| {
        errdefer std.debug.print("{s} -j {d}\n", .{ c[0], threads });
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{c[0]});
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, threads, &.{});
        try expectFile(&tmp, "out.csv", c[1]);
    };
}

test "an ON equality whose bare column is one side's own is read from that side's file, though nothing else names it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,a,b,v\n0,6,1,40\n1,1,2,30\n2,2,3,20\n3,3,4,10\n" });
    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "k,w\n0,5\n2,4\n3,6\n" });
    for ([_][2][]const u8{
        .{ "SELECT id FROM '$B/t.csv' t JOIN '$B/u.csv' u ON t.id = u.k AND w = u.k + 2", "id\n2\n" },
        .{ "SELECT v FROM '$B/t.csv' t JOIN '$B/u.csv' u ON t.id = u.k AND a = t.id ORDER BY 1", "v\n10\n20\n" },
    }) |c| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{c[0]});
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, 1, &.{});
        try expectFile(&tmp, "out.csv", c[1]);
    }
}

test "a grouped side joined to few rows on a key both tables call the same, named otherwise by the side, answers as it does over many" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "b,c\n1,2\n3,4\n" });
    var big = std.array_list.Managed(u8).init(alloc);
    defer big.deinit();
    try big.appendSlice("b,w\n");
    for (0..400) |i| try big.writer().print("{d},{d}\n", .{ i % 10, i });
    try tmp.dir.writeFile(.{ .sub_path = "h.csv", .data = big.items });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp,
            \\LOAD INTO '$B/out.csv' REPLACE AS
            \\SELECT s.b, q.n FROM '$B/s.csv' s LEFT JOIN (SELECT h.b AS k, count(*) AS n FROM '$B/h.csv' h GROUP BY h.b) q ON q.k = s.b
            \\WHERE s.c > 2;
        , threads, &.{});
        try expectFile(&tmp, "out.csv", "b,n\n3,40\n");
    }
}

test "a function over a column of a file with no rows, whose type nothing tells, gives nulls of its own type to a DISTINCT, a GROUP BY and a sort" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "x\n2\n1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "none.csv", .data = "b,k\n" });
    for ([_][]const u8{
        "SELECT DISTINCT least(n.k * 2, n.k) AS v, t.x FROM '$B/t.csv' t LEFT JOIN '$B/none.csv' n ON n.b = t.x ORDER BY t.x",
        "SELECT greatest(n.k * 2, n.k) AS v, t.x FROM '$B/t.csv' t LEFT JOIN '$B/none.csv' n ON n.b = t.x GROUP BY 1, 2 HAVING count(*) > 0 ORDER BY v, x",
    }) |q| {
        errdefer std.debug.print("{s}\n", .{q});
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS {s};", .{q});
        defer alloc.free(script);
        for ([_]u32{ 1, 4 }) |threads| {
            try checkAndRun(alloc, &tmp, script, threads, &.{});
            try expectFile(&tmp, "out.csv", "v,x\n,1\n,2\n");
        }
    }
}
