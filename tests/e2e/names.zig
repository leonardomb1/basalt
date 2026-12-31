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
        .{ "SELECT d AS s, x AS y, count(*) AS n FROM g r GROUP BY GROUPING SETS ((s, y), (s), ()) ORDER BY 1, 2", "s,y,n\n5,1,1\n5,2,1\n5,,2\n6,2,1\n6,3,1\n6,,2\n,,4\n" },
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

test "a GROUP BY name that is a column and an item's alias is the column beside the item's own key, however often it is written, and in the aggregates and items after the alias too" {
    try expectAnswers(&.{
        .{ "SELECT x AS d, count(*) AS n FROM g GROUP BY GROUPING SETS ((x, d)) ORDER BY 1, 2", "d,n\n1,1\n2,1\n2,1\n3,1\n" },
        .{ "SELECT x AS d, count(*) AS n FROM g GROUP BY ROLLUP (x, d) ORDER BY 1, 2", "d,n\n1,1\n1,1\n2,1\n2,1\n2,2\n3,1\n3,1\n,4\n" },
        .{ "SELECT x AS q, count(*) AS n FROM g GROUP BY x, q, q ORDER BY 1", "q,n\n1,1\n2,2\n3,1\n" },
        .{ "SELECT x AS q, count(*) AS n FROM g GROUP BY q, x, q ORDER BY 1", "q,n\n1,1\n2,2\n3,1\n" },
        .{ "SELECT x AS k, 10 AS x, count(*) AS n FROM g GROUP BY ROLLUP (2, 1) ORDER BY 1, 2", "k,x,n\n1,10,1\n2,10,2\n3,10,1\n,10,4\n,,4\n" },
        .{ "SELECT 99 AS d, sum(d) AS s FROM g GROUP BY d ORDER BY 2", "d,s\n99,10\n99,12\n" },
        .{ "SELECT 99 AS d, d AS k, count(*) AS n FROM g GROUP BY d ORDER BY 2", "d,k,n\n99,5,2\n99,6,2\n" },
        .{ "SELECT nullif(x, 3) AS d, sum(d) AS s FROM g GROUP BY nullif(x, 3), d ORDER BY 2, 1", "d,s\n1,5\n2,5\n2,6\n,6\n" },
        .{ "SELECT x AS d, sum(d) AS s FROM g GROUP BY x, d ORDER BY 1, 2", "d,s\n1,5\n2,5\n2,6\n3,6\n" },
        .{ "SELECT sum(v) AS x, count(*) AS n FROM g GROUP BY x ORDER BY sum(v) * -1", "x,n\n5,2\n4,1\n1,1\n" },
        .{ "SELECT DISTINCT ON (a.v) a.v, b.v AS w, count(*) AS n FROM a JOIN b ON a.k1 = b.v GROUP BY a.v, b.v ORDER BY 1", "v,w,n\n10,1,1\n20,2,1\n" },
        .{ "SELECT x, x AS d, count(*) AS n FROM g GROUP BY GROUPING SETS ((x, d)) ORDER BY 1, 2, 3", "x,d,n\n1,1,1\n2,2,1\n2,2,1\n3,3,1\n" },
        .{ "SELECT x, x AS d, count(*) AS n FROM g GROUP BY ROLLUP (x, d) ORDER BY 1, 2, 3", "x,d,n\n1,1,1\n1,1,1\n2,2,1\n2,2,1\n2,2,2\n3,3,1\n3,3,1\n,,4\n" },
        .{ "SELECT 99 AS d, count(*) AS n FROM g GROUP BY d HAVING sum(d) > 11", "d,n\n99,2\n" },
        .{ "SELECT 99 AS d, count(*) AS n FROM g GROUP BY d HAVING d > 5", "d,n\n99,2\n" },
        .{ "SELECT 99 AS q, count(*) AS n FROM g GROUP BY q", "q,n\n99,4\n" },
        .{ "SELECT 'a' AS q, x, count(*) AS n FROM g GROUP BY ROLLUP (q, x) ORDER BY 1, 2", "q,x,n\na,1,1\na,2,2\na,3,1\na,,4\n,,4\n" },
        .{ "SELECT x AS k, d AS m, 10 AS x, 10 AS d, count(*) AS n FROM g GROUP BY ROLLUP (3, 4, 1, 2) ORDER BY 1, 2, 3, 4", "k,m,x,d,n\n1,5,10,10,1\n1,,10,10,1\n2,5,10,10,1\n2,6,10,10,1\n2,,10,10,2\n3,6,10,10,1\n3,,10,10,1\n,,10,10,4\n,,10,,4\n,,,,4\n" },
        .{ "SELECT x AS k, d AS m, v + 1 AS x, v + 1 AS d, count(*) AS n FROM g GROUP BY ROLLUP (3, 4, 1, 2) ORDER BY 3, 4, 1, 2", "k,m,x,d,n\n1,5,2,2,1\n1,,2,2,1\n,,2,2,1\n,,2,,1\n2,5,3,3,1\n2,,3,3,1\n,,3,3,1\n,,3,,1\n2,6,4,4,1\n2,,4,4,1\n,,4,4,1\n,,4,,1\n3,6,5,5,1\n3,,5,5,1\n,,5,5,1\n,,5,,1\n,,,,4\n" },
        .{ "SELECT 99 AS d, count(*) AS n FROM g GROUP BY 1, d HAVING d = 5", "d,n\n99,2\n" },
        .{ "SELECT random() < 5 AS q, count(*) AS n FROM g GROUP BY q", "q,n\ntrue,4\n" },
        .{ "SELECT DISTINCT ON (b.v) a.v, b.v AS w, count(*) AS n FROM a JOIN b ON a.k1 = b.v GROUP BY a.v, b.v ORDER BY b.v", "v,w,n\n10,1,1\n20,2,1\n" },
    });
}

test "what a derived table keeps to itself stays out of the joins around it: its WHERE, the columns it drops, a table of its own called as one of theirs" {
    try expectAnswers(&.{
        .{ "SELECT q.a, y.d FROM (SELECT * FROM a JOIN g y ON a.a = y.x WHERE y.d = 6) q, g y, c WHERE q.k1 = c.ck AND c.cb - 6 = y.x ORDER BY 1, 2", "a,d\n2,5\n2,6\n" },
        .{ "SELECT q.a, y.d FROM (SELECT * FROM a, g y WHERE a.a = y.x AND y.d = 6) q, g y, c WHERE q.k1 = c.ck AND c.cb - 6 = y.x ORDER BY 1, 2", "a,d\n2,5\n2,6\n" },
        .{ "SELECT q.a, y.d FROM (SELECT * FROM a JOIN g y ON a.a = y.x, h WHERE y.d + h.b = 8) q, g y, c WHERE q.k1 = c.ck AND c.cb - 6 = y.x ORDER BY 1, 2", "a,d\n2,5\n2,6\n" },
        .{ "SELECT o.a, q.d FROM (SELECT a, v AS m FROM a) o JOIN (SELECT x, d, v AS m_r FROM g) q ON o.a = q.x AND m_r = q.x WHERE q.x = 1", "a,d\n1,5\n" },
        .{ "SELECT q.a, g.d FROM (SELECT a, k1 FROM a) q JOIN g ON q.a = g.x AND v = g.x WHERE g.x = 1", "a,d\n1,5\n" },
    });
}

test "a table called by an alias another table has for its name is the one of the alias, in a comma list, an ON and a WHERE" {
    try expectAnswers(&.{
        .{ "SELECT g.b, y.d FROM c, h g, g y WHERE g.b = c.ck AND y.x = g.b AND g.s = 'q' ORDER BY 1, 2", "b,d\n2,5\n2,6\n" },
        .{ "SELECT g.v, y.v AS w FROM c, b g, g y WHERE g.v = c.ck AND y.x = g.v AND g.v = 2 ORDER BY 1, 2", "v,w\n2,2\n2,3\n" },
        .{ "SELECT g.v, y.v AS w FROM c, g y, b g WHERE g.v = c.ck AND y.x = g.v AND g.v = 2 AND y.v > 2", "v,w\n2,3\n" },
        .{ "SELECT c.v, g.v AS w FROM h, g c, c g WHERE g.ck = h.b AND c.x = g.ck AND c.v > 2 AND g.v > 100", "v,w\n3,200\n" },
        .{ "SELECT g.b AS o, c.x AS p, b.b AS q, h.cb AS r FROM b g, g c, h b, c h WHERE g.v = b.b AND b.b = c.v ORDER BY 1, 2, 3, 4", "o,p,q,r\n70,1,1,7\n70,1,1,8\n80,2,2,7\n80,2,2,8\n" },
        .{ "SELECT g.v, y.v AS w FROM c JOIN b g ON g.v = c.ck LEFT JOIN g y ON y.x = g.v AND g.v = 2 ORDER BY 1, 2", "v,w\n1,\n2,2\n2,3\n" },
        .{ "SELECT b.a, g.d FROM b a JOIN a b ON a.v = b.a JOIN g ON g.x = b.k1 WHERE b.v = 20 AND a.b = 80 ORDER BY 1, 2", "a,d\n2,5\n2,6\n" },
    });
}

test "a comma binds looser than a RIGHT or FULL JOIN after it: the tables before it meet every row of that join, unmatched ones too, in the columns' written order" {
    try expectAnswers(&.{
        .{ "SELECT a.a, bk, ck FROM a, b RIGHT JOIN c ON b.bk = c.cb - 1 ORDER BY 3, 1", "a,bk,ck\n1,,1\n2,,1\n1,7,2\n2,7,2\n" },
        .{ "SELECT * FROM a, b RIGHT JOIN c ON b.bk = c.cb - 1 ORDER BY ck, a", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n1,1,10,,,,1,7,100\n2,2,20,,,,1,7,100\n1,1,10,7,70,1,2,8,200\n2,2,20,7,70,1,2,8,200\n" },
        .{ "SELECT * FROM a, b FULL JOIN h ON b.v = h.b WHERE a.a = 2 ORDER BY bk, h.b", "a,k1,v,bk,b,v_r,b_r,s\n2,2,20,7,70,1,1,p\n2,2,20,8,80,2,2,q\n2,2,20,,,,5,r\n" },
        .{ "SELECT a.v, h.s, b.v FROM a, b FULL JOIN h ON b.v + 1 = h.b ORDER BY 1, 2 NULLS FIRST", "v,s,v_r\n10,,2\n10,p,\n10,q,1\n10,r,\n20,,2\n20,p,\n20,q,1\n20,r,\n" },
        .{ "SELECT * FROM a JOIN g ON a.a = g.x, b LEFT JOIN c ON bk = cb FULL JOIN h ON h.b = c.ck + 1, a d WHERE a.k1 = d.a AND a.a = 1 ORDER BY bk, h.b", "a,k1,v,x,d,v_r,bk,b,v_r2,ck,cb,v_r3,b_r,s,a_r,k1_r,v_r4\n1,1,10,1,5,1,7,70,1,1,7,100,2,q,1,1,10\n1,1,10,1,5,1,8,80,2,2,8,200,,,1,1,10\n1,1,10,1,5,1,,,,,,,1,p,1,1,10\n1,1,10,1,5,1,,,,,,,5,r,1,1,10\n" },
        .{ "SELECT * FROM a, b FULL JOIN h USING (b) ORDER BY 1, 4", "a,k1,v,b,bk,v_r,s\n1,1,10,1,,,p\n1,1,10,2,,,q\n1,1,10,5,,,r\n1,1,10,70,7,1,\n1,1,10,80,8,2,\n2,2,20,1,,,p\n2,2,20,2,,,q\n2,2,20,5,,,r\n2,2,20,70,7,1,\n2,2,20,80,8,2,\n" },
        .{ "SELECT h.*, a.a, b.b AS q, b.* FROM a, b FULL JOIN h USING (b) WHERE a.a = 1 ORDER BY 1, q", "b,s,a,q,bk,b_r,v\n1,p,1,,,,\n2,q,1,,,,\n5,r,1,,,,\n,,1,70,7,70,1\n,,1,80,8,80,2\n" },
        .{ "SELECT a.a, count(*) AS n, sum(h.b) AS s FROM a, b RIGHT JOIN h ON b.v = h.b WHERE a.k1 < 3 GROUP BY a.a ORDER BY 1", "a,n,s\n1,3,8\n2,3,8\n" },
        .{ "SELECT a.v, b.v, count(*) AS n FROM a, b FULL JOIN h ON b.v = h.b GROUP BY a.v, b.v ORDER BY 1, 2", "v,v_r,n\n10,1,1\n10,2,1\n10,,1\n20,1,1\n20,2,1\n20,,1\n" },
        .{ "SELECT *, rank() OVER (ORDER BY a.v, h.b, bk) AS r FROM a, b FULL JOIN h ON b.v = h.b ORDER BY r", "a,k1,v,bk,b,v_r,b_r,s,r\n1,1,10,7,70,1,1,p,1\n1,1,10,8,80,2,2,q,2\n1,1,10,,,,5,r,3\n2,2,20,7,70,1,1,p,4\n2,2,20,8,80,2,2,q,5\n2,2,20,,,,5,r,6\n" },
        .{ "SELECT a.a, h.s FROM a, b RIGHT JOIN h ON b.v = h.b WHERE EXISTS (SELECT 1 FROM g WHERE g.x = a.a AND g.v > 1) AND a.a = b.v", "a,s\n2,q\n" },
        .{ "SELECT a.a, (SELECT count(*) FROM b, c RIGHT JOIN h ON c.ck = h.b WHERE b.v = a.a) AS n FROM a ORDER BY 1", "a,n\n1,3\n2,3\n" },
        .{ "SELECT q.b, q.a FROM (SELECT h.b, a.a FROM a, b RIGHT JOIN h ON b.v = h.b) q WHERE q.a = 1 ORDER BY 1", "b,a\n1,1\n2,1\n5,1\n" },
        .{ "SELECT a.*, b.bk FROM a, b FULL JOIN (SELECT v, 'p' AS s FROM b) u USING (v) ORDER BY 1, 4", "a,k1,v,bk\n1,1,10,7\n1,1,10,8\n2,2,20,7\n2,2,20,8\n" },
        .{ "SELECT b.*, (SELECT max(g.v) FROM g WHERE g.x = a.a) AS m FROM a, b RIGHT JOIN c ON b.bk = c.cb - 1 ORDER BY 4, 1 NULLS FIRST", "bk,b,v,m\n,,,1\n7,70,1,1\n,,,3\n7,70,1,3\n" },
        .{ "SELECT b.*, a.a FROM a, b RIGHT JOIN c ON b.bk = c.cb - 1 WHERE a.a = 1 OR EXISTS (SELECT 1 FROM g WHERE g.x = a.a AND g.v > 2) ORDER BY 4, 1 NULLS FIRST", "bk,b,v,a\n,,,1\n7,70,1,1\n,,,2\n7,70,1,2\n" },
        .{ "SELECT * FROM a, (SELECT 1 AS n, 9 AS v) q RIGHT JOIN h ON n = h.b, c WHERE c.ck = a.a ORDER BY a, h.b", "a,k1,v,n,v_r,b,s,ck,cb,v_r2\n1,1,10,1,9,1,p,1,7,100\n1,1,10,,,2,q,1,7,100\n1,1,10,,,5,r,1,7,100\n2,2,20,1,9,1,p,2,8,200\n2,2,20,,,2,q,2,8,200\n2,2,20,,,5,r,2,8,200\n" },
        .{ "SELECT * FROM a, b RIGHT JOIN c ON b.bk = c.cb ORDER BY b.v DESC, c.v, a.v", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n1,1,10,8,80,2,2,8,200\n2,2,20,8,80,2,2,8,200\n1,1,10,7,70,1,1,7,100\n2,2,20,7,70,1,1,7,100\n" },
        .{ "SELECT a.v, h.s FROM a, b RIGHT JOIN h ON b.v = h.b ORDER BY b.v DESC, a.v, h.b", "v,s\n10,r\n20,r\n10,q\n20,q\n10,p\n20,p\n" },
        .{ "SELECT DISTINCT * FROM a, b RIGHT JOIN c ON b.bk = c.cb ORDER BY c.v DESC, a.v", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n1,1,10,8,80,2,2,8,200\n2,2,20,8,80,2,2,8,200\n1,1,10,7,70,1,1,7,100\n2,2,20,7,70,1,1,7,100\n" },
        .{ "SELECT DISTINCT ON (c.v) * FROM a, b RIGHT JOIN c ON b.bk = c.cb ORDER BY c.v DESC, a.v DESC", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n2,2,20,8,80,2,2,8,200\n2,2,20,7,70,1,1,7,100\n" },
    });
}

test "a USING after a comma merges the columns of its own part, whatever table before the comma has one of the name, and a star lists it at the head of that part" {
    try expectAnswers(&.{
        .{ "SELECT a.v, c.v AS cv, q.v AS qv, s FROM a, c JOIN (SELECT 100 AS v, 'm' AS s UNION ALL SELECT 10, 'n') q USING (v) ORDER BY 1", "v,cv,qv,s\n10,100,100,m\n20,100,100,m\n" },
        .{ "SELECT * FROM a, c JOIN (SELECT 100 AS v, 'm' AS s) q USING (v) ORDER BY 1", "a,k1,v,v_r,ck,cb,s\n1,1,10,100,1,7,m\n2,2,20,100,1,7,m\n" },
        .{ "SELECT * FROM a, b LEFT JOIN h USING (b) LEFT JOIN (SELECT 70 AS b, 1 AS u) k USING (b), g WHERE g.x = a.a ORDER BY a, bk, g.v", "a,k1,v,b,bk,v_r,s,u,x,d,v_r2\n1,1,10,70,7,1,,1,1,5,1\n1,1,10,80,8,2,,,1,5,1\n2,2,20,70,7,1,,1,2,5,2\n2,2,20,70,7,1,,1,2,6,3\n2,2,20,80,8,2,,,2,5,2\n2,2,20,80,8,2,,,2,6,3\n" },
        .{ "SELECT c.*, q.*, a.v AS av FROM a, c JOIN (SELECT v, x FROM g UNION SELECT 200, 9) q USING (v) ORDER BY av", "ck,cb,v,v_r,x,av\n2,8,200,200,9,10\n2,8,200,200,9,20\n" },
        .{ "SELECT * FROM a JOIN (SELECT v, 1 AS t FROM a) t USING (v), b JOIN (SELECT v, 2 AS w FROM b) u USING (v) ORDER BY t.v, u.v", "v,a,k1,t,v_r,bk,b,w\n10,1,1,1,1,7,70,2\n10,1,1,1,2,8,80,2\n20,2,2,1,1,7,70,2\n20,2,2,1,2,8,80,2\n" },
        .{ "SELECT * FROM b JOIN (SELECT v, 2 AS w FROM b) u USING (v), a RIGHT JOIN c USING (v) WHERE c.ck = 1 ORDER BY bk", "v,bk,b,w,v_r,a,k1,ck,cb\n1,7,70,2,100,,,1,7\n2,8,80,2,100,,,1,7\n" },
        .{ "SELECT count(*) AS n FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v) WHERE a.k1 = b.v", "n\n2\n" },
        .{ "SELECT * FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v) JOIN (SELECT v, 3 AS y FROM b) k USING (v) ORDER BY 1, 4", "a,k1,v,v_r,bk,b,w,y\n1,1,10,1,7,70,2,3\n1,1,10,2,8,80,2,3\n2,2,20,1,7,70,2,3\n2,2,20,2,8,80,2,3\n" },
        .{ "SELECT b.*, a.v AS av, w FROM a, b FULL JOIN (SELECT v + 1 AS v, 2 AS w FROM b) u USING (v) ORDER BY 4, 1, 5", "bk,b,v,av,w\n7,70,1,10,\n8,80,2,10,2\n,,,10,2\n7,70,1,20,\n8,80,2,20,2\n,,,20,2\n" },
        .{ "SELECT * FROM b JOIN h ON b.v = h.b JOIN (SELECT 'p' AS s, 3 AS t) k USING (s), a RIGHT JOIN c ON a.a = c.ck - 1 ORDER BY ck", "s,bk,b,v,b_r,t,a,k1,v_r,ck,cb,v_r2\np,7,70,1,1,3,,,,1,7,100\np,7,70,1,1,3,1,1,10,2,8,200\n" },
        .{ "SELECT * FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v) ORDER BY b.v DESC, a.v", "a,k1,v,v_r,bk,b,w\n1,1,10,2,8,80,2\n2,2,20,2,8,80,2\n1,1,10,1,7,70,2\n2,2,20,1,7,70,2\n" },
        .{ "SELECT *, b.* FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v) ORDER BY 1, 4", "a,k1,v,v_r,bk,b,w,bk_r,b_r,v_r_r\n1,1,10,1,7,70,2,7,70,1\n1,1,10,2,8,80,2,8,80,2\n2,2,20,1,7,70,2,7,70,1\n2,2,20,2,8,80,2,8,80,2\n" },
        .{ "SELECT a.*, w FROM a JOIN (SELECT v, 1 AS w FROM a) u USING (v), b RIGHT JOIN c ON b.bk = c.cb ORDER BY 1, 4", "a,k1,v,w\n1,1,10,1\n1,1,10,1\n2,2,20,1\n2,2,20,1\n" },
        .{ "SELECT DISTINCT * FROM a, b LEFT JOIN (SELECT 1 AS v, 2 AS w) u USING (v) ORDER BY b.v DESC, a.v", "a,k1,v,v_r,bk,b,w\n1,1,10,2,8,80,\n2,2,20,2,8,80,\n1,1,10,1,7,70,2\n2,2,20,1,7,70,2\n" },
        .{ "SELECT a.a, bk, d FROM b, a JOIN (SELECT x AS a2, d FROM g) q ON a2 = a WHERE bk = 7 ORDER BY 1, 3", "a,bk,d\n1,7,5\n2,7,5\n2,7,6\n" },
        .{ "SELECT count(*) AS n FROM a, b JOIN (SELECT v FROM b) u USING (v), c JOIN (SELECT v FROM c) w USING (v)", "n\n8\n" },
        .{ "SELECT a.a, s, m FROM a, b JOIN h ON b.v = h.b JOIN (SELECT 'p' AS s, 3 AS m) k USING (s) JOIN (SELECT 'p' AS s) l USING (s) ORDER BY 1", "a,s,m\n1,p,3\n2,p,3\n" },
        .{ "SELECT t.* FROM b, (SELECT 1 AS n, 10 AS m, 5 AS t) t JOIN (SELECT 1 AS n, 6 AS o) q USING (n) JOIN (SELECT 1 AS n, 10 AS m) r USING (n, m)", "n,m,t\n1,10,5\n1,10,5\n" },
        .{ "SELECT * FROM b, (SELECT 1 AS n, 10 AS m, 5 AS t) t JOIN (SELECT 1 AS n, 6 AS o) q USING (n) JOIN (SELECT 1 AS n, 10 AS m) r USING (n, m) ORDER BY bk", "bk,b,v,n,m,t,o\n7,70,1,1,10,5,6\n8,80,2,1,10,5,6\n" },
        .{ "SELECT r.*, a.a FROM a, (SELECT DISTINCT h.s FROM g RIGHT JOIN h ON g.x = h.b) r RIGHT JOIN h ON r.s = h.s ORDER BY 1, 2", "s,a\np,1\np,2\nq,1\nq,2\nr,1\nr,2\n" },
    });
}

test "a sort or DISTINCT ON key written with its table past a table's star is that table's column, whatever column the list gives the name" {
    try expectAnswers(&.{
        .{ "SELECT a.* FROM b CROSS JOIN a ORDER BY b.v DESC, a.v", "a,k1,v\n1,1,10\n2,2,20\n1,1,10\n2,2,20\n" },
        .{ "SELECT a.*, b.* FROM b CROSS JOIN a ORDER BY b.v DESC, a.v", "a,k1,v,bk,b,v_r\n1,1,10,8,80,2\n2,2,20,8,80,2\n1,1,10,7,70,1\n2,2,20,7,70,1\n" },
        .{ "SELECT a.*, b.bk FROM b CROSS JOIN a ORDER BY b.v DESC, a.a LIMIT 3", "a,k1,v,bk\n1,1,10,8\n2,2,20,8\n1,1,10,7\n" },
        .{ "SELECT b.* FROM b JOIN c ON b.bk = c.cb ORDER BY c.v DESC", "bk,b,v\n8,80,2\n7,70,1\n" },
        .{ "SELECT b.* FROM b JOIN c ON b.bk = c.cb ORDER BY c.ck DESC, b.v", "bk,b,v\n8,80,2\n7,70,1\n" },
        .{ "SELECT a.v, b.* FROM b CROSS JOIN a ORDER BY b.v DESC, a.v", "v,bk,b,v_r\n10,8,80,2\n20,8,80,2\n10,7,70,1\n20,7,70,1\n" },
        .{ "SELECT q.bk FROM (SELECT a.v, * FROM b CROSS JOIN a ORDER BY b.v DESC, a.a LIMIT 1) q", "bk\n8\n" },
        .{ "SELECT q.a FROM (SELECT 9 - k1 AS v, * FROM a ORDER BY a.v DESC LIMIT 1) q", "a\n2\n" },
        .{ "SELECT a.*, b.bk + 1 AS q FROM b CROSS JOIN a ORDER BY -b.v, a.v", "a,k1,v,q\n1,1,10,9\n2,2,20,9\n1,1,10,8\n2,2,20,8\n" },
        .{ "SELECT a.* FROM b CROSS JOIN a ORDER BY CASE WHEN b.v = 2 THEN 0 ELSE 1 END, a.v DESC", "a,k1,v\n2,2,20\n1,1,10\n2,2,20\n1,1,10\n" },
        .{ "SELECT DISTINCT a.*, b.* FROM b CROSS JOIN a ORDER BY b.v DESC, a.v", "a,k1,v,bk,b,v_r\n1,1,10,8,80,2\n2,2,20,8,80,2\n1,1,10,7,70,1\n2,2,20,7,70,1\n" },
        .{ "SELECT DISTINCT a.*, b.v AS q FROM b CROSS JOIN a ORDER BY b.v DESC, a.v", "a,k1,v,q\n1,1,10,2\n2,2,20,2\n1,1,10,1\n2,2,20,1\n" },
        .{ "SELECT DISTINCT ON (b.v) a.*, b.* FROM b CROSS JOIN a ORDER BY b.v DESC, a.v DESC", "a,k1,v,bk,b,v_r\n2,2,20,8,80,2\n2,2,20,7,70,1\n" },
        .{ "SELECT DISTINCT ON (g.d) a.* FROM g JOIN a ON g.x = a.a ORDER BY g.d DESC, g.v DESC", "a,k1,v\n2,2,20\n2,2,20\n" },
        .{ "SELECT DISTINCT ON (g.d) a.*, g.d AS q FROM g JOIN a ON g.x = a.a ORDER BY q DESC, g.v DESC", "a,k1,v,q\n2,2,20,6\n2,2,20,5\n" },
        .{ "SELECT a.*, b.*, rank() OVER (ORDER BY b.v DESC, a.v) AS r FROM b CROSS JOIN a ORDER BY b.v, a.v", "a,k1,v,bk,b,v_r,r\n1,1,10,7,70,1,3\n2,2,20,7,70,1,4\n1,1,10,8,80,2,1\n2,2,20,8,80,2,2\n" },
        .{ "SELECT a.*, row_number() OVER (ORDER BY b.v DESC, a.v) AS r FROM b CROSS JOIN a ORDER BY b.v + a.v DESC", "a,k1,v,r\n2,2,20,2\n2,2,20,4\n1,1,10,1\n1,1,10,3\n" },
        .{ "SELECT b.*, rank() OVER (ORDER BY c.v) AS r FROM b JOIN c ON b.bk = c.cb ORDER BY c.v DESC", "bk,b,v,r\n8,80,2,2\n7,70,1,1\n" },
        .{ "SELECT u.*, b.* FROM b JOIN (SELECT v, 9 - v AS w FROM b) u USING (v) ORDER BY b.v DESC", "v,w,bk,b,v_r\n2,7,8,80,2\n1,8,7,70,1\n" },
        .{ "SELECT b.* FROM b LEFT JOIN (SELECT 2 AS v, 5 AS w) u USING (v) ORDER BY u.v NULLS FIRST", "bk,b,v\n7,70,1\n8,80,2\n" },
        .{ "SELECT q.v FROM (SELECT a.* FROM b CROSS JOIN a ORDER BY b.v DESC, a.v LIMIT 1) q", "v\n10\n" },
        .{ "SELECT a.*, c.cb FROM a, c WHERE a.k1 = c.ck ORDER BY c.v / 1000, 4 DESC", "a,k1,v,cb\n2,2,20,8\n1,1,10,7\n" },
        .{ "SELECT a.*, a.* FROM a, b WHERE a.k1 = b.v ORDER BY b.bk DESC", "a,k1,v,a_r,k1_r,v_r\n2,2,20,2,2,20\n1,1,10,1,1,10\n" },
        .{ "SELECT *, a.* FROM a, b WHERE a.k1 = b.v ORDER BY b.b + 1 DESC", "a,k1,v,bk,b,v_r,a_r,k1_r,v_r2\n2,2,20,8,80,2,2,2,20\n1,1,10,7,70,1,1,1,10\n" },
        .{ "SELECT b.*, a.*, rank() OVER (ORDER BY a.v) AS r FROM a JOIN b ON a.k1 = b.v ORDER BY a.v DESC", "bk,b,v,a,k1,v_r,r\n8,80,2,2,2,20,2\n7,70,1,1,1,10,1\n" },
        .{ "SELECT a.*, c.cb, rank() OVER (ORDER BY a.a) AS r, sum(c.ck) OVER (ORDER BY c.v DESC) AS s FROM a, c WHERE a.k1 = c.ck ORDER BY c.v / 1000, 4 DESC", "a,k1,v,cb,r,s\n2,2,20,8,2,2\n1,1,10,7,1,3\n" },
        .{ "SELECT a.*, (SELECT max(g.d) FROM g WHERE g.x = a.a) AS m FROM b CROSS JOIN a ORDER BY b.v DESC, a.v", "a,k1,v,m\n1,1,10,5\n2,2,20,6\n1,1,10,5\n2,2,20,6\n" },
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

test "a name that may be either of two columns is refused: in a comma list whose tables join out of order, in an ON, as a grouping key that is no column beside the one it shows, in ORDER BY over a DISTINCT" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][2][]const u8{
        .{ "SELECT a.a, v FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk", "`v` is ambiguous" },
        .{ "SELECT a.a, bk FROM a, b JOIN g ON x = v", "`v` is ambiguous" },
        .{ "SELECT *, v AS q FROM a, b FULL JOIN h ON b.v = h.b", "`v` is ambiguous" },
        .{ "SELECT * FROM a, b FULL JOIN h ON b.v = h.b WHERE b.k1 = 1", "unknown column `b.k1`" },
        .{ "SELECT a.a, bk FROM a CROSS JOIN b JOIN h ON h.b = v", "`v` is ambiguous" },
        .{ "SELECT a.a FROM a, b JOIN h ON b.v = h.b JOIN c USING (v)", "USING (v) is ambiguous" },
        .{ "SELECT a.a FROM a, b JOIN h ON b.v = h.b JOIN (SELECT 1 AS k1) q USING (k1)", "none of them has a column `k1`" },
        .{ "SELECT a.a FROM a, c JOIN h ON c.ck = h.b ASOF JOIN (SELECT 1 AS k1) q USING (k1)", "none of them has a column `k1`" },
        .{ "SELECT *, v AS q FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v)", "`v` is ambiguous" },
        .{ "SELECT *, k1 AS q FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v), a d", "`k1` is ambiguous" },
        .{ "SELECT *, v AS q FROM a, (SELECT 7 AS bk, 1 AS v) RIGHT JOIN h ON bk = h.b", "`v` is ambiguous" },
        .{ "SELECT a.a FROM a, b FULL JOIN h ON b.v = h.b WHERE v_r = 1", "`v_r`" },
        .{ "SELECT a.a FROM a, b FULL JOIN h ON b.v = h.b WHERE v_r IN (SELECT g.v FROM g)", "`v_r`" },
        .{ "SELECT a.a FROM a, b FULL JOIN h ON b.v = h.b WHERE EXISTS (SELECT 1 FROM g WHERE g.v = v_r)", "`v_r`" },
        .{ "SELECT a.a FROM a, b JOIN g ON (v_r = g.v) FULL JOIN h ON b.v = h.b", "`v_r`" },
        .{ "SELECT a, IDENTIFIER('v_r') AS q FROM a, b FULL JOIN h ON b.v = h.b", "`v_r`" },
        .{ "SELECT a, v_r AS q FROM a, b FULL JOIN h ON b.v = h.b", "`v_r`" },
        .{ "SELECT a.a FROM a, b FULL JOIN h ON b.v = h.b ORDER BY v_r", "`v_r`" },
        .{ "SELECT a.a, count(*) AS n FROM a, b FULL JOIN h ON b.v = h.b GROUP BY a.a, v_r", "`v_r`" },
        .{ "SELECT a.a FROM b, a JOIN g ON a.a = g.x AND g.v = v", "`v` is ambiguous" },
        .{ "SELECT a.a FROM b, a JOIN g ON a.a = g.x AND v IS NOT NULL", "`v` is ambiguous" },
        .{ "SELECT a.a FROM a JOIN b ON a.k1 = b.v WHERE v IS NULL", "`v` is ambiguous" },
        .{ "SELECT a.a FROM a JOIN b ON a.k1 = b.v WHERE NOT (a.a = 1 OR w IS NULL)", "unknown field `w`" },
        .{ "SELECT a.b IS NULL AS q FROM a", "`b`" },
        .{ "SELECT * FROM a, b FULL JOIN h ON b.v = h.b ORDER BY v + 0", "`v` is ambiguous" },
        .{ "SELECT DISTINCT ON (a.a) b.* FROM a JOIN b ON a.k1 = b.v ORDER BY a.a, 4", "position 4 is out of range: the query has 3 columns" },
        .{ "SELECT b.* FROM a JOIN b ON a.k1 = b.v ORDER BY a.a + 1, a.v, 4", "position 4 is out of range: the query has 3 columns" },
        .{ "SELECT * FROM a, h RIGHT JOIN c ON h.b = c.ck ORDER BY v + 0", "`v` is ambiguous" },
        .{ "SELECT * FROM a, b JOIN (SELECT v, 2 AS w FROM b) u USING (v) ORDER BY v + 0", "`v` is ambiguous" },
        .{ "SELECT *, v AS q FROM a JOIN b ON a.k1 = b.v, h, (SELECT ck, cb FROM c) c WHERE c.ck = a.a AND h.b = c.ck", "`v` is ambiguous" },
        .{ "SELECT a.a FROM a JOIN g ON a.a = g.x AND k1 = bk, h RIGHT JOIN b ON h.b = b.v", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM b, a JOIN (SELECT x, d AS bk FROM g) q ON a.a = q.x AND q.bk = bk", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM b, a LEFT JOIN (SELECT x, d AS bk FROM g) q ON a.a = q.x AND bk = x", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM b, a JOIN (SELECT x, d AS bk FROM g) q ON a.a = q.x AND x = bk", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM b, a JOIN (SELECT x, d AS bk FROM g) q ON a.a = q.x AND q.bk = bk + 0", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM b, a JOIN (SELECT x, d AS bk FROM g) q ON a.a = q.x AND bk + k1 = 7 + a.k1", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM b, a ASOF JOIN (SELECT x, d AS bk FROM g) q ON a.a = q.x AND bk >= q.bk", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM a JOIN g ON a.a = g.x AND g.d = bk, h RIGHT JOIN b ON h.b = b.v", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM a LEFT JOIN g ON a.a = g.x AND bk > 7, h RIGHT JOIN b ON h.b = b.v", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT a.a FROM a JOIN g ON a.a = g.x AND bk > 7, h RIGHT JOIN b ON h.b = b.v", "`bk` is a column of a table on the other side of a comma" },
        .{ "SELECT *, v AS q FROM a, h, c WHERE c.ck = a.a AND h.b = c.ck", "`v` is ambiguous" },
        .{ "SELECT a.a FROM b JOIN h ON b.v = h.b JOIN a ON h.b = a.k1 AND b.bk = b", "`b` is ambiguous" },
        .{ "SELECT a.a FROM b JOIN h ON b.v = h.b LEFT JOIN a ON h.b = a.k1 AND b = b.bk", "`b` is ambiguous" },
        .{ "SELECT a.a AS v, count(*) AS n FROM a JOIN b ON a.k1 = b.v GROUP BY ROLLUP (a.a, v)", "`v` is ambiguous" },
        .{ "SELECT x AS s, count(*) AS n FROM g r GROUP BY GROUPING SETS ((s, d), (r.x))", "`s`" },
    }) |c| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS {s} {s};", .{ tables, c[0] });
        defer alloc.free(script);
        try harness.expectRefusedAlike(alloc, &tmp, script, c[1]);
    }
    for ([_][]const u8{
        "SELECT x AS d, count(*) AS n FROM g r GROUP BY d, r.d",
        "SELECT x AS d, count(*) AS n FROM g r GROUP BY r.d, d",
        "SELECT DISTINCT r.x, sum(r.v) AS v FROM g r GROUP BY r.x ORDER BY r.v",
        "SELECT DISTINCT r.x, sum(r.v) AS v FROM g r GROUP BY r.x ORDER BY -r.v",
    }) |q| {
        errdefer std.debug.print("{s}\n", .{q});
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' AS {s} {s};", .{ tables, q });
        defer alloc.free(script);
        try std.testing.expectError(error.ParseFailed, harness.checkAndRun(alloc, &tmp, script, 1, &.{}));
    }
}

test "a comma list whose tables join out of order gives a column the name of the order written, to the output, a query over it and an ASOF join" {
    try expectAnswers(&.{
        .{ "SELECT a.v, b.v, c.v FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk ORDER BY 1", "v,v_r,v_r2\n10,1,100\n20,2,200\n" },
        .{ "SELECT v_r2 FROM (SELECT a.v, c.v, b.v FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk) q ORDER BY 1", "v_r2\n100\n200\n" },
        .{ "SELECT a.a, g.d FROM a, b, c ASOF JOIN g ON a.a = g.x AND v_r2 >= g.v WHERE a.a = c.ck AND c.cb = b.bk ORDER BY 1", "a,d\n1,5\n2,6\n" },
    });
}

test "a star over a comma list with a RIGHT or FULL JOIN names its columns as the order written does, for ORDER BY and a query over it" {
    try expectAnswers(&.{
        .{ "SELECT * EXCEPT (k1, b, s) FROM (SELECT * FROM a, b FULL JOIN h ON b.v = h.b WHERE b.v = 1) q ORDER BY a", "a,v,bk,v_r,b_r\n1,10,7,1,1\n2,20,7,1,1\n" },
        .{ "SELECT q.v_r2, a FROM (SELECT * FROM a, b FULL JOIN c ON b.bk = c.cb) q WHERE v_r = 2 ORDER BY 2", "v_r2,a\n200,1\n200,2\n" },
        .{ "SELECT * FROM a, b FULL JOIN h ON b.v = h.b WHERE a = 1 AND bk > 6 ORDER BY v_r DESC", "a,k1,v,bk,b,v_r,b_r,s\n1,1,10,8,80,2,2,q\n1,1,10,7,70,1,1,p\n" },
        .{ "SELECT a.*, b.*, c.* FROM a, b FULL JOIN c ON b.bk = c.cb WHERE a = 1 AND ck = 1", "a,k1,v,bk,b,v_r,ck,cb,v_r2\n1,1,10,7,70,1,1,7,100\n" },
        .{ "SELECT b.v, a.v FROM a, b FULL JOIN h ON b.v = h.b WHERE bk = 8 ORDER BY 2", "v,v_r\n2,10\n2,20\n" },
        .{ "SELECT * FROM c, (SELECT * EXCEPT (v) FROM a JOIN b ON a.k1 = b.v) q RIGHT JOIN h ON q.a = h.b WHERE ck = 1 AND h.b > 1 ORDER BY h.b", "ck,cb,v,a,k1,bk,b,v_r,b_r,s\n1,7,100,2,2,8,80,2,2,q\n1,7,100,,,,,,5,r\n" },
        .{ "SELECT * FROM h, (SELECT * FROM a JOIN b ON a.k1 = b.v) q RIGHT JOIN g ON q.a = g.x WHERE h.b = 1 AND g.d = 5 ORDER BY v_r - 5", "b,s,a,k1,v,bk,b_r,v_r,x,d,v_r2\n1,p,1,1,10,7,70,1,1,5,1\n1,p,2,2,20,8,80,2,2,5,2\n" },
        .{ "SELECT * FROM (SELECT a AS n, k1 AS n FROM a) q, b RIGHT JOIN h ON b.v = h.b WHERE h.b = 1", "n,n_r,bk,b,v,b_r,s\n1,1,7,70,1,1,p\n2,2,7,70,1,1,p\n" },
    });
}

test "a USING after a comma whose left column is an UNNEST's, or whose rows a PIVOT takes" {
    try expectAnswers(&.{
        .{ "SELECT a.a, s, b FROM a, UNNEST(split('p,r', ',')) AS s JOIN h USING (s) ORDER BY 1, 2", "a,s,b\n1,p,1\n1,r,5\n2,p,1\n2,r,5\n" },
        .{ "SELECT k.n, b, s FROM (SELECT 1 AS n, array_agg(b) AS l FROM h) k, UNNEST(k.l) AS b JOIN h USING (b) ORDER BY 2", "n,b,s\n1,1,p\n1,2,q\n1,5,r\n" },
        .{ "SELECT a.a, b, s FROM a, c CROSS JOIN UNNEST(split('1,5', ',')) AS s JOIN (SELECT CAST(b AS string) AS s, b FROM h) k USING (s) WHERE c.ck = 1 ORDER BY 1, 2", "a,b,s\n1,1,1\n1,5,5\n2,1,1\n2,5,5\n" },
        .{ "SELECT * FROM b, c JOIN h ON c.ck = h.b JOIN (SELECT 'p' AS s, 'x' AS w) u USING (s) PIVOT (sum(bk) FOR w IN ('x')) ORDER BY 2", "s,b,v,ck,cb,v_r,b_r,x\np,70,1,1,7,100,1,7\np,80,2,1,7,100,1,8\n" },
    });
}

test "GROUP BY ALL over a star: a column written with its table in another item, HAVING and ORDER BY" {
    try expectAnswers(&.{
        .{ "SELECT * EXCEPT (v), sum(r.v) AS s FROM g r GROUP BY ALL HAVING r.d > 5 ORDER BY r.x", "x,d,s\n2,6,3\n3,6,4\n" },
        .{ "SELECT * EXCEPT (v), sum(r.v) AS s FROM g r GROUP BY ALL ORDER BY -(r.x * 10 + r.d)", "x,d,s\n3,6,4\n2,6,3\n2,5,2\n1,5,1\n" },
        .{ "SELECT r.*, r.x + sum(r.v) AS s FROM g r GROUP BY ALL ORDER BY r.v", "x,d,v,s\n1,5,1,2\n2,5,2,4\n2,6,3,5\n3,6,4,7\n" },
    });
}

test "a table of a derived table's own and one around it of the same alias stay two: in a search over it, and in the columns of an ON" {
    try expectAnswers(&.{
        .{ "SELECT q.a, y.s FROM (SELECT * FROM a JOIN h y ON a.a = y.b, b WHERE search((y.s), 'r')) q, h y, c WHERE q.k1 = c.ck AND c.cb - 2 = y.b", "a,s\n" },
        .{ "SELECT q.a, y.s FROM (SELECT * FROM a JOIN h y ON a.a = y.b, b WHERE search(y.*, 'r')) q, h y, c WHERE q.k1 = c.ck AND c.cb - 2 = y.b", "a,s\n" },
        .{ "SELECT q.a, y.s FROM (SELECT * FROM a, b WHERE search(*, 'r')) q, h y, c WHERE q.k1 = c.ck AND c.cb - 2 = y.b", "a,s\n" },
        .{ "SELECT a.a, q.y FROM a JOIN b ON a.k1 = b.v LEFT JOIN (SELECT * FROM g JOIN (SELECT x AS y, d FROM g) b ON g.x = b.y AND g.d = b.d) q ON a.a = q.x AND d > 5 ORDER BY 1", "a,y\n1,\n2,2\n" },
        .{ "SELECT a.a FROM a JOIN b ON a.k1 = b.v JOIN (SELECT * FROM g JOIN (SELECT x AS y, d FROM g) b ON g.x = b.y AND g.d = b.d) q ON a.a = q.x AND d + 1 = q.d + 1 ORDER BY 1", "a\n1\n2\n2\n" },
    });
}

test "a column of another table of a comma list than the one it is written with is refused, in whatever order they join" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const script = tables ++ " SELECT a.cb FROM a, b, c WHERE a.a = c.ck AND c.cb = b.bk;";
    try harness.expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/out.csv' AS " ++ script, "unknown column `a.cb`");
}

test "a table's star names a column as the table does, though a CTE's column list, a RENAME or an EXCEPT made that name out of a joined table's" {
    try expectAnswers(&.{
        .{ "SELECT w.* FROM (SELECT a.a, b.bk FROM a JOIN b ON a.k1 = b.v) w(c0, c1) JOIN c ON w.c0 = c.ck ORDER BY 1", "c0,c1\n1,7\n2,8\n" },
        .{ "SELECT c.ck, q.* FROM (SELECT * RENAME (bk AS x) FROM a JOIN b ON a.k1 = b.v) q JOIN c ON q.x = c.cb ORDER BY 1", "ck,a,k1,v,x,b,v_r\n1,1,1,10,7,70,1\n2,2,2,20,8,80,2\n" },
        .{ "SELECT q.*, c.v FROM (SELECT * EXCEPT (v) FROM a JOIN b ON a.k1 = b.v) q JOIN c ON q.a = c.ck ORDER BY 1", "a,k1,bk,b,v_r,v\n1,1,7,70,1,100\n2,2,8,80,2,200\n" },
        .{ "SELECT * FROM (SELECT a.a, b.bk, a.v FROM a JOIN b ON a.k1 = b.v) w(c0, c1, v), g, c WHERE w.c0 = c.ck AND c.cb - 6 = g.x AND g.v < 3 ORDER BY 1", "c0,c1,v,x,d,v_r,ck,cb,v_r2\n1,7,10,1,5,1,1,7,100\n2,8,20,2,5,2,2,8,200\n" },
    });
}

test "past a star, a sort key may read a table's column beside an item's alias, and takes the column as the table has it, not what a REPLACE put in" {
    try expectAnswers(&.{
        .{ "SELECT a.*, b.bk + 1 AS q FROM b CROSS JOIN a ORDER BY b.v * 100 - q DESC, a.v", "a,k1,v,q\n1,1,10,9\n2,2,20,9\n1,1,10,8\n2,2,20,8\n" },
        .{ "SELECT * REPLACE (9 - v AS v) FROM b ORDER BY b.v", "bk,b,v\n7,70,8\n8,80,7\n" },
        .{ "SELECT * REPLACE (9 - v AS v) FROM b ORDER BY v", "bk,b,v\n8,80,7\n7,70,8\n" },
        .{ "SELECT * REPLACE (9 - bk AS bk) FROM b ORDER BY b.v DESC", "bk,b,v\n1,80,2\n2,70,1\n" },
        .{ "SELECT * RENAME (v AS w) FROM b ORDER BY b.v DESC", "bk,b,w\n8,80,2\n7,70,1\n" },
        .{ "SELECT * REPLACE (0 AS v_r) FROM a JOIN b ON a.k1 = b.v ORDER BY b.v DESC", "a,k1,v,bk,b,v_r\n2,2,20,8,80,0\n1,1,10,7,70,0\n" },
        .{ "SELECT * EXCEPT (v, k1), b.v FROM a JOIN b ON a.k1 = 3 - b.v ORDER BY a.v", "a,bk,b,v_r,v\n1,8,80,2,2\n2,7,70,1,1\n" },
        .{ "SELECT * EXCEPT (v, k1), b.v, rank() OVER (ORDER BY a.a) AS r FROM a JOIN b ON a.k1 = 3 - b.v ORDER BY a.v DESC", "a,bk,b,v_r,v,r\n2,7,70,1,1,2\n1,8,80,2,2,1\n" },
        .{ "SELECT * EXCEPT (v, k1) REPLACE (0 AS bk), b.v FROM a JOIN b ON a.k1 = 3 - b.v ORDER BY a.v DESC", "a,bk,b,v_r,v\n2,0,70,1,1\n1,0,80,2,2\n" },
        .{ "SELECT * EXCEPT (v, k1) REPLACE (0 AS bk), b.v, rank() OVER (ORDER BY a.a) AS r FROM a JOIN b ON a.k1 = 3 - b.v ORDER BY a.v DESC", "a,bk,b,v_r,v,r\n2,0,70,1,1,2\n1,0,80,2,2,1\n" },
        .{ "SELECT * EXCEPT (v, k1), b.v, sum(b.bk) OVER (ORDER BY a.a) AS r, rank() OVER (ORDER BY b.b DESC) AS q FROM a JOIN b ON a.k1 = 3 - b.v ORDER BY 10 / a.v", "a,bk,b,v_r,v,r,q\n2,7,70,1,1,15,2\n1,8,80,2,2,8,1\n" },
        .{ "SELECT * EXCEPT (v), 0 - a.v AS v, rank() OVER (ORDER BY a.a) AS r FROM a ORDER BY a.v", "a,k1,v,r\n1,1,-10,1\n2,2,-20,2\n" },
        .{ "SELECT * EXCEPT (v), 0 - a.v AS v FROM a ORDER BY v + 1, a.v + 1", "a,k1,v\n2,2,-20\n1,1,-10\n" },
        .{ "SELECT * REPLACE (0 - v AS v) FROM a ORDER BY a.a * 0 + v", "a,k1,v\n2,2,-20\n1,1,-10\n" },
        .{ "SELECT * RENAME (v AS w) FROM a ORDER BY a.a * 0 - w", "a,k1,w\n2,2,20\n1,1,10\n" },
        .{ "SELECT * EXCEPT (v) REPLACE (0 AS k1) FROM a ORDER BY 1 - a.v", "a,k1\n2,0\n1,0\n" },
        .{ "SELECT * EXCEPT (v_r) REPLACE (0 AS a) FROM a JOIN b ON a.k1 = 3 - b.v ORDER BY b.v", "a,k1,v,bk,b\n0,2,20,7,70\n0,1,10,8,80\n" },
        .{ "SELECT DISTINCT ON (g.d) * EXCEPT (d), 0 AS d, rank() OVER (ORDER BY g.v) AS r FROM g ORDER BY g.d DESC, g.v", "x,v,d,r\n2,3,0,3\n1,1,0,1\n" },
        .{ "SELECT DISTINCT ON (b.b) * EXCEPT (b), rank() OVER (ORDER BY a.a) AS r FROM a JOIN b ON a.k1 = b.v ORDER BY b.b DESC", "a,k1,v,bk,v_r,r\n2,2,20,8,2,2\n1,1,10,7,1,1\n" },
        .{ "SELECT DISTINCT ON (g.x) * EXCEPT (v) FROM g ORDER BY g.x, g.v DESC", "x,d\n1,5\n2,6\n3,6\n" },
        .{ "SELECT DISTINCT ON (g.d, x) * EXCEPT (x, v) FROM g ORDER BY g.d DESC, x", "d\n6\n6\n5\n5\n" },
        .{ "SELECT DISTINCT ON (b.v) * REPLACE (0 AS v) FROM b ORDER BY b.v DESC", "bk,b,v\n8,80,0\n7,70,0\n" },
        .{ "SELECT *, row_number() OVER (ORDER BY g.v) AS r FROM g QUALIFY r > 1 ORDER BY 6 / (g.v - 1), g.x", "x,d,v,r\n3,6,4,4\n2,6,3,3\n2,5,2,2\n" },
        .{ "SELECT *, row_number() OVER (ORDER BY g.v DESC) AS r FROM g ORDER BY g.x + r * 10", "x,d,v,r\n3,6,4,1\n2,6,3,2\n2,5,2,3\n1,5,1,4\n" },
        .{ "SELECT 1 AS z, s.* FROM (SELECT a, CAST('{\"x\": ' || (9 - a) || '}' AS STRUCT(x INT)) AS s FROM a) s ORDER BY s.s.x", "z,a,s\n1,2,\"{\"\"x\"\":7}\"\n1,1,\"{\"\"x\"\":8}\"\n" },
    });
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
