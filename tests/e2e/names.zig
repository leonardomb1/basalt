//! Whose column a name is: a grouping key and the aliases of the SELECT list, a sort or
//! `DISTINCT ON` key and the outputs of its name, the tables of an ON and of a comma list.
//! Each answer is PostgreSQL's.

const std = @import("std");
const harness = @import("harness.zig");

const tables =
    \\WITH a AS (SELECT * FROM (VALUES (1, 1, 10), (2, 2, 20)) t(a, k1, v)),
    \\     b AS (SELECT * FROM (VALUES (7, 70, 1), (8, 80, 2)) t(bk, b, v)),
    \\     c AS (SELECT * FROM (VALUES (1, 7, 100), (2, 8, 200)) t(ck, cb, v)),
    \\     g AS (SELECT * FROM (VALUES (1, 5, 1), (2, 5, 2), (2, 6, 3), (3, 6, 4)) t(x, d, v)),
    \\     h AS (SELECT * FROM (VALUES (1, 'p'), (2, 'q'), (5, 'r')) t(b, s))
;

/// Runs each query over `tables`, against the CSV it is to write.
fn expectAnswers(cases: []const [2][]const u8) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for (cases) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS {s} {s};", .{ tables, c[0] });
        defer alloc.free(script);
        try harness.checkAndRun(alloc, &tmp, script, 1, &.{});
        try harness.expectFile(&tmp, "out.csv", c[1]);
    }
}

test "a grouping key an item shows under another name is that column, by position, by its alias or by its own name: in other items, HAVING, GROUPING, windows and ORDER BY" {
    try expectAnswers(&.{
        .{ "SELECT d AS s, abs(d) AS t, count(*) AS n FROM g GROUP BY 1 ORDER BY 1", "s,t,n\n5,5,2\n6,6,2\n" },
        .{ "SELECT d AS s, count(*) + d AS n FROM g GROUP BY s ORDER BY 1", "s,n\n5,7\n6,8\n" },
        .{ "SELECT max(v) AS x, count(*) + x AS n, x AS z FROM g GROUP BY 3 ORDER BY 3", "x,n,z\n1,2,1\n3,4,2\n4,4,3\n" },
        .{ "SELECT d AS s, count(*) AS n FROM g GROUP BY 1 HAVING d > 5", "s,n\n6,2\n" },
        .{ "SELECT d AS s, count(*) AS n, sum(count(*)) OVER (ORDER BY d) AS w FROM g GROUP BY 1 ORDER BY abs(d) DESC", "s,n,w\n6,2,4\n5,2,2\n" },
        .{ "SELECT d AS s, grouping(d) AS k, count(*) AS n FROM g GROUP BY ROLLUP (1) ORDER BY 2, 1", "s,k,n\n5,0,2\n6,0,2\n,1,4\n" },
        .{ "SELECT * FROM (SELECT d AS s, d AS t, count(*) AS n FROM g GROUP BY ROLLUP (1, 2)) q ORDER BY s NULLS FIRST, t NULLS FIRST", "s,t,n\n,,4\n5,,2\n5,5,2\n6,,2\n6,6,2\n" },
        .{ "SELECT r.x, x AS q, count(*) AS n FROM g r GROUP BY r.x, q ORDER BY 1", "x,q,n\n1,1,1\n2,2,2\n3,3,1\n" },
        .{ "SELECT r.x, x AS d, count(*) AS n FROM g r GROUP BY r.x, d ORDER BY 1", "x,d,n\n1,1,1\n2,2,1\n2,2,1\n3,3,1\n" },
        .{ "SELECT d AS s, x AS y, count(*) AS n FROM g r GROUP BY GROUPING SETS ((s, y), (r.d), ()) ORDER BY 1, 2", "s,y,n\n5,1,1\n5,2,1\n5,,2\n6,2,1\n6,3,1\n6,,2\n,,4\n" },
        .{ "SELECT d AS s, r.x AS d, count(*) AS n FROM g r GROUP BY 1, 2 ORDER BY 1, 2", "s,d,n\n5,1,1\n5,2,1\n6,2,1\n6,3,1\n" },
        .{ "SELECT d AS k, count(*) AS d FROM g r GROUP BY r.d ORDER BY 1", "k,d\n5,2\n6,2\n" },
        .{ "SELECT abs(x) AS d, d AS s, count(*) AS n FROM g GROUP BY 2, x ORDER BY 1, 2", "d,s,n\n1,5,1\n2,5,1\n2,6,1\n3,6,1\n" },
        .{ "SELECT h.s AS d, count(*) AS n FROM g LEFT JOIN h ON g.x = h.b GROUP BY 1 ORDER BY h.s NULLS FIRST", "d,n\n,1\np,1\nq,2\n" },
        .{ "SELECT r.x AS b, 9 AS x, count(*) AS n FROM g r GROUP BY r.x ORDER BY 1", "b,x,n\n1,9,1\n2,9,2\n3,9,1\n" },
        .{ "SELECT x AS b, 9 AS x, count(*) AS n, avg(x) AS m FROM g GROUP BY x ORDER BY 1", "b,x,n,m\n1,9,1,1\n2,9,2,2\n3,9,1,3\n" },
        .{ "SELECT x * 2 AS p, count(*) AS x, x * 2 AS q FROM g GROUP BY 3 ORDER BY 1", "p,x,q\n2,1,2\n4,2,4\n6,1,6\n" },
        .{ "SELECT b.v AS v, greatest(a.v, a.v) AS q, a.v AS w, count(*) AS n FROM a JOIN b ON a.k1 = b.v GROUP BY b.v, a.v ORDER BY 1", "v,q,w,n\n1,10,10,1\n2,20,20,1\n" },
    });
}

test "ORDER BY over groups takes any key or aggregate beside a window function or grouping sets, and never an alias for the column written with its table" {
    try expectAnswers(&.{
        .{ "SELECT x, sum(v) AS s, rank() OVER (ORDER BY count(*)) AS k FROM g GROUP BY x ORDER BY min(d) DESC, 1", "x,s,k\n3,4,1\n1,1,1\n2,5,3\n" },
        .{ "SELECT max(v) AS x, rank() OVER (ORDER BY count(*), abs(r.x)) AS k FROM g r GROUP BY abs(r.x) ORDER BY abs(r.x) DESC", "x,k\n4,2\n3,3\n1,1\n" },
        .{ "SELECT max(v) AS x, rank() OVER (ORDER BY count(*), r.x) AS k FROM g r GROUP BY r.x ORDER BY r.x DESC", "x,k\n4,2\n3,3\n1,1\n" },
        .{ "SELECT x, sum(v) AS s FROM g GROUP BY CUBE (x) ORDER BY count(v) DESC, 1", "x,s\n,10\n2,5\n1,1\n3,4\n" },
        .{ "SELECT x, sum(v) AS s FROM g WHERE v > 9 GROUP BY CUBE (x) ORDER BY count(v) + 1", "x,s\n,\n" },
        .{ "SELECT x, min(v) AS d FROM g r GROUP BY GROUPING SETS ((x, v % 2), (x), ()) ORDER BY avg(r.d), 1 NULLS FIRST, 2, count(*)", "x,d\n1,1\n1,1\n2,2\n,1\n2,2\n2,3\n3,4\n3,4\n" },
    });
}

test "ORDER BY a position sorts by that column where another has its name, over a DISTINCT and a UNION too" {
    try expectAnswers(&.{
        .{ "SELECT g.v, a.v AS w, a.v FROM a JOIN g ON a.k1 <> g.x ORDER BY 3 DESC, 1", "v,w,v_r\n1,20,20\n4,20,20\n2,10,10\n3,10,10\n4,10,10\n" },
        .{ "SELECT a.a, count(*) OVER (PARTITION BY a.a) AS n FROM a CROSS JOIN g r WHERE r.x = a.a ORDER BY d DESC, 1", "a,n\n2,2\n1,1\n2,2\n" },
        .{ "SELECT DISTINCT g.v, a.v AS w, a.v FROM a JOIN g ON a.k1 <> g.x ORDER BY 3 DESC, 1", "v,w,v_r\n1,20,20\n4,20,20\n2,10,10\n3,10,10\n4,10,10\n" },
        .{ "SELECT DISTINCT g.v, a.v AS w, a.v FROM a JOIN g ON a.k1 <> g.x ORDER BY a.v DESC, g.v", "v,w,v_r\n1,20,20\n4,20,20\n2,10,10\n3,10,10\n4,10,10\n" },
        .{ "SELECT g.v, a.v AS w, a.v FROM a JOIN g ON a.k1 <> g.x UNION ALL SELECT 9, 5, 5 ORDER BY 3 DESC, 1", "v,w,v_r\n1,20,20\n4,20,20\n2,10,10\n3,10,10\n4,10,10\n9,5,5\n" },
    });
}

test "DISTINCT ON a column written with its table keeps to it beside a window function or an aggregate of its name" {
    try expectAnswers(&.{
        .{ "SELECT DISTINCT ON (r.d) count(*) OVER (PARTITION BY r.d) AS d, x FROM g r ORDER BY r.d, 2, 1", "d,x\n2,1\n2,2\n" },
        .{ "SELECT DISTINCT ON (h.b) h.s, sum(h.b) OVER (ORDER BY h.b) AS v FROM g JOIN h ON g.x = h.b ORDER BY h.b, 1, 2", "s,v\np,1\nq,5\n" },
        .{ "SELECT DISTINCT ON (r.x) max(v) AS x, d, count(*) AS n FROM g r GROUP BY r.x, d ORDER BY r.x, d DESC", "x,d,n\n1,5,1\n3,6,1\n4,6,1\n" },
        .{ "SELECT DISTINCT ON (r.x) x AS y, d, count(*) AS n FROM g r GROUP BY x, d ORDER BY r.x, d DESC", "y,d,n\n1,5,1\n2,6,1\n3,6,1\n" },
        .{ "SELECT DISTINCT ON (a.a, b.v) a.a AS v, a.k1 FROM a JOIN b ON a.k1 = b.v ORDER BY a.a, b.v, 1", "v,k1\n1,1\n2,2\n" },
    });
}

test "an = in ON whose columns are all one table's, one of them written without it, tests that table's rows" {
    try expectAnswers(&.{
        .{ "SELECT a, k1, a.v, bk, b FROM a JOIN b ON a.a = 1 AND bk = b.b / 10 AND a.k1 = b.v", "a,k1,v,bk,b\n1,1,10,7,70\n" },
        .{ "SELECT a, bk, b FROM a LEFT JOIN b ON a.k1 = b.v AND bk = b.b ORDER BY 1", "a,bk,b\n1,,\n2,,\n" },
        .{ "SELECT a, bk, b FROM a LEFT JOIN b ON a.k1 = b.v AND abs(b.b) = bk * 10 ORDER BY 1", "a,bk,b\n1,7,70\n2,8,80\n" },
        .{ "SELECT a, bk, b FROM a LEFT JOIN b ON a.k1 = b.v AND a = a.v ORDER BY 1", "a,bk,b\n1,,\n2,,\n" },
        .{ "SELECT a, bk, b FROM a JOIN b ON a.k1 = b.v AND a = a.v", "a,bk,b\n" },
        .{ "SELECT a, bk, b FROM a RIGHT JOIN b ON a.k1 = b.v AND bk = b.b ORDER BY 2", "a,bk,b\n,7,70\n,8,80\n" },
        .{ "SELECT a, bk, b FROM a RIGHT JOIN b ON a.k1 = b.v AND abs(bk) = b.v + 6 ORDER BY 2", "a,bk,b\n1,7,70\n2,8,80\n" },
        .{ "SELECT a, bk, b FROM a LEFT JOIN b ON a.k1 = b.v AND abs(bk) = b.v + 6 ORDER BY 1", "a,bk,b\n1,7,70\n2,8,80\n" },
        .{ "SELECT a, bk, b FROM a LEFT JOIN b ON a.k1 = b.v AND b.v = bk * a.v - 69 ORDER BY 1", "a,bk,b\n1,7,70\n2,,\n" },
        .{ "SELECT a, bk, b FROM a FULL JOIN b ON a.k1 = b.v AND bk * 10 = b.b AND bk < 8 ORDER BY 1, 2", "a,bk,b\n1,7,70\n2,,\n,8,80\n" },
        .{ "SELECT a, bk, b FROM a JOIN b ON a.k1 = b.v AND b.b = bk * a.v ORDER BY 1", "a,bk,b\n1,7,70\n" },
        .{ "SELECT a, bk FROM a JOIN b ON bk * 10 = b.b ORDER BY 1, 2", "a,bk\n1,7\n1,8\n2,7\n2,8\n" },
        .{ "SELECT a, bk FROM a JOIN b ON a.k1 = b.v AND bk * 10 = b.b WHERE b.b = 70", "a,bk\n1,7\n" },
    });
}

test "a comma list whose equalities tie its tables out of order gives the columns and names of the order written" {
    try expectAnswers(&.{
        .{ "SELECT a, a.v, bk, b.v AS w, ck, c.v AS u FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk ORDER BY 1", "a,v,bk,w,ck,u\n1,10,7,1,1,100\n2,20,8,2,2,200\n" },
        .{ "SELECT a, bk, ck FROM a, b, c WHERE a = ck AND cb = bk ORDER BY 1", "a,bk,ck\n1,7,1\n2,8,2\n" },
        .{ "SELECT sum(a.v) AS s, sum(b.v) AS t, sum(c.v) AS u FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk", "s,t,u\n30,3,300\n" },
        .{ "SELECT * FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk ORDER BY 1", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n1,1,10,7,70,1,1,7,100\n2,2,20,8,80,2,2,8,200\n" },
        .{ "SELECT * FROM a, b, c WHERE a = ck AND cb = bk ORDER BY 1", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n1,1,10,7,70,1,1,7,100\n2,2,20,8,80,2,2,8,200\n" },
        .{ "SELECT c.*, a.* FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk ORDER BY 1", "ck,cb,v,a,k1,v_r\n1,7,100,1,1,10\n2,8,200,2,2,20\n" },
        .{ "SELECT *, rank() OVER (ORDER BY b.v DESC) AS r FROM a, b, c WHERE a = ck AND cb = bk ORDER BY 1", "a,k1,v,bk,b,v_r,ck,cb,v_r2,r\n1,1,10,7,70,1,1,7,100,2\n2,2,20,8,80,2,2,8,200,1\n" },
        .{ "SELECT q.ck, q.b FROM (SELECT * FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk AND a.v < 15) q", "ck,b\n1,70\n" },
        .{ "SELECT min(q.cb) AS m, r.d FROM (SELECT * FROM a CROSS JOIN c) q CROSS JOIN g r WHERE r.x = q.a AND r.x = ck GROUP BY r.d ORDER BY 2", "m,d\n7,5\n8,6\n" },
        .{ "SELECT p.x, q.x AS y FROM g p JOIN g q ON p.v <> q.v WHERE q.d = p.d ORDER BY 1, 2", "x,y\n1,2\n2,1\n2,3\n3,2\n" },
        .{ "SELECT a, ck, bk FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk AND EXISTS (SELECT 1 FROM g WHERE g.x = a.a AND g.v > 1)", "a,ck,bk\n2,2,8\n" },
    });
}

test "an alias of a grouping key's item is the key's name too: HAVING, the items after it, GROUPING, an aggregate's neighbour and ORDER BY" {
    try expectAnswers(&.{
        .{ "SELECT d AS s, count(*) AS n FROM g GROUP BY d HAVING s > 5", "s,n\n6,2\n" },
        .{ "SELECT d AS s, s + 1 AS t, count(*) + s AS n FROM g GROUP BY 1 ORDER BY abs(s)", "s,t,n\n5,6,7\n6,7,8\n" },
        .{ "SELECT d AS s, grouping(s) AS k, count(*) AS n FROM g GROUP BY ROLLUP (d) ORDER BY 2, 1", "s,k,n\n5,0,2\n6,0,2\n,1,4\n" },
        .{ "SELECT d AS s, sum(count(*)) OVER (ORDER BY s) AS w FROM g GROUP BY d ORDER BY 1", "s,w\n5,2\n6,4\n" },
    });
}

test "a column written with its table is never the aggregate of its name" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{
        "SELECT sum(v) AS v, r.v + 1 AS q FROM g r GROUP BY x",
        "SELECT sum(v) AS v, count(*) + r.v AS q FROM g r",
        "SELECT sum(v) AS v, x FROM g r GROUP BY x HAVING r.v > 2",
        "SELECT sum(v) AS v, x FROM g r GROUP BY x ORDER BY r.v",
        "SELECT sum(v) AS v, x, rank() OVER (ORDER BY r.v) AS k FROM g r GROUP BY x",
    }) |q| {
        errdefer std.debug.print("{s}\n", .{q});
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS {s} {s};", .{ tables, q });
        defer alloc.free(script);
        try std.testing.expectError(error.ParseFailed, harness.checkAndRun(alloc, &tmp, script, 1, &.{}));
    }
}

test "a column of another table of a comma list than the one it is written with is refused, in whatever order they join" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const script = tables ++ " SELECT a.cb FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk;";
    try harness.expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/out.csv' AS " ++ script, "unknown column `a.cb`");
}

test "functions the parser rewrites, and a script's own, work in an outer join's ON, a comma list's equality and a window's default; a loop's variable too" {
    try expectAnswers(&.{
        .{ "SELECT a, bk FROM a LEFT JOIN b ON year(DATE '2024-02-01' + INTERVAL (a.k1) MONTH) = 2022 + b.v AND a.k1 = b.v ORDER BY 1", "a,bk\n1,\n2,8\n" },
        .{ "SELECT a, bk FROM a, b WHERE month(DATE '2024-01-01' + INTERVAL (a.k1) MONTH) = b.v + 1 ORDER BY 1", "a,bk\n1,7\n2,8\n" },
        .{ "SELECT a, lag(k1, 1, year(DATE '2024-01-01')) OVER (ORDER BY a) AS p FROM a ORDER BY 1", "a,p\n1,2024\n2,1\n" },
    });
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try harness.checkAndRun(alloc, &tmp,
        \\FOR EACH ROW OF (SELECT * FROM (VALUES (7), (8)) t(k)) AS (k)
        \\  LOAD INTO IDENTIFIER('$B/' || $k || '.csv') AS
        \\  SELECT x, lag(x, 1, $k) OVER (ORDER BY x) AS p FROM (VALUES (1), (2)) t(x), (VALUES (7), (8)) u(y) WHERE y = $k ORDER BY 1;
        \\END FOR;
    , 1, &.{});
    try harness.expectFile(&tmp, "7.csv", "x,p\n1,7\n2,1\n");
    try harness.expectFile(&tmp, "8.csv", "x,p\n1,8\n2,1\n");
}
