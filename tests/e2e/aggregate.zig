//! End-to-end aggregates: grouped and global, across batches, the numeric and
//! statistical functions, and GROUP BY and DISTINCT spilling past a tiny
//! `op_memory` with the same result as in memory.

const std = @import("std");
const basalt = @import("basalt");
const parser = basalt.sql_parser;
const Diag = basalt.env.Diag;
const ParamArg = basalt.env.ParamArg;
const runToString = @import("harness.zig").runToString;
const exec = @import("harness.zig").exec;
const runCsvOpts = @import("harness.zig").runCsvOpts;
const runCsvThreaded = @import("harness.zig").runCsvThreaded;
const runScript = @import("harness.zig").runScript;
const runScriptOpts = @import("harness.zig").runScriptOpts;
const PeakAlloc = @import("harness.zig").PeakAlloc;
const checkAndRun = @import("harness.zig").checkAndRun;
const expectFile = @import("harness.zig").expectFile;

test "SUM/AVG over an outer join's null fill, and integer sums that leave i64" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "k,v\n1,a\n2,b\n3,c\n4,d\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "k,n\n1,100\n2,7\n" });
    try tmp.dir.writeFile(.{ .sub_path = "big.csv", .data = "g,x\n1,9223372036854775807\n1,9223372036854775807\n1,-9223372036854775807\n1,-9223372036854775807\n2,5\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{
            .q = "SELECT SUM(r.n) AS s, AVG(r.n) AS a FROM '$B/l.csv' l LEFT JOIN (SELECT * FROM '$B/r.csv') r ON l.k = r.k",
            .want = "s,a\n107,53.5\n",
        },
        .{ .q = "SELECT SUM(x) AS s FROM '$B/big.csv'", .want = "s\n5\n" },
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

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT g, x, SUM(x) OVER (ORDER BY g, x) AS s FROM '{s}/big.csv';", .{ base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.IntOverflow, exec(alloc, script, .{}, &rdiag));
}

test "aggregate: two aggregates over different expressions stay separate" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "v\n10\n20\n30\n",
        "SELECT SUM(v * 2) + SUM(v + 100) AS chk, MIN(v * 2) + MIN(v + 100) AS m FROM '$IN'",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("chk,m\n480,130\n", out);
}

test "aggregate: HAVING reads an aggregate inside CASE, and a constant CASE sits beside one" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT g, COUNT(*) AS n FROM '$IN' GROUP BY g HAVING CASE SUM(x) WHEN 3 THEN true ELSE false END", .want = "g,n\na,2\n" },
        .{ .q = "SELECT g FROM '$IN' GROUP BY g HAVING CASE WHEN SUM(x) > 4 THEN true ELSE false END", .want = "g\nb\n" },
        .{ .q = "SELECT CASE WHEN 1 = 1 THEN 'k' END AS k, COUNT(*) AS n FROM '$IN'", .want = "k,n\nk,3\n" },
    };
    for (cases) |c| {
        const out = try runToString(alloc, &tmp, "g,x\na,1\na,2\nb,5\n", c.q);
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "aggregate: the same expression twice still shares one accumulator" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "v\n10\n20\n30\n",
        "SELECT SUM(v * 2) + SUM(v * 2) AS d, SUM(v) + COUNT(*) AS c FROM '$IN'",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("d,c\n240,63\n", out);
}

test "aggregate: an aggregate inside an expression before the same aggregate alone" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "a\n1\n\n3\n",
        "SELECT count(*) - count(a) AS missing, count(*) AS total, sum(a) * 10 AS s10, sum(a) AS s FROM '$IN'",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("missing,total,s10,s\n1,3,40,4\n", out);
}

test "aggregate: count and sum by group (nulls skipped)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "status,amount\npaid,100\npending,50\npaid,200\npaid,\n",
        "SELECT status, COUNT(*) AS n, SUM(CAST(amount AS INT)) AS total FROM '$IN' GROUP BY status ORDER BY status ASC",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("status,n,total\npaid,3,300\npending,1,50\n", out);
}

test "aggregate: an interleaved SELECT list keeps its column order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "status,region,amount\npaid,west,100\npaid,west,50\n",
        "SELECT status, COUNT(*) AS n, region FROM '$IN' GROUP BY status, region",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("status,n,region\npaid,2,west\n", out);

    var t2 = std.testing.tmpDir(.{});
    defer t2.cleanup();
    const keys_first = try runToString(
        alloc,
        &t2,
        "status,region,amount\npaid,west,100\npaid,west,50\n",
        "SELECT status, region, COUNT(*) AS n FROM '$IN' GROUP BY status, region",
    );
    defer alloc.free(keys_first);
    try std.testing.expectEqualStrings("status,region,n\npaid,west,2\n", keys_first);
}

test "aggregate: group by a numeric (int) key (value-keyed hashing)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,n\n1,5\n2,5\n3,7\n4,5\n",
        "SELECT CAST(n AS INT) AS g, COUNT(*) AS c FROM '$IN' GROUP BY g ORDER BY g ASC",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("g,c\n5,3\n7,1\n", out);
}

test "aggregate: a literal tag sits beside an aggregate" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,g\n1,a\n2,b\n3,a\n",
        "SELECT 'nightly' AS run, COUNT(*) AS c FROM '$IN'",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("run,c\nnightly,3\n", out);
}

test "aggregate: a PARAM tag sits beside a grouped aggregate, in select order" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,g\n1,a\n2,b\n3,a\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM tag STRING DEFAULT 'x';\nLOAD INTO '{s}' AS " ++
            "SELECT $tag AS run, g, COUNT(*) AS c FROM '{s}' GROUP BY g ORDER BY g;",
        .{ out_path, in_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{.{ .key = "tag", .val = "nightly" }});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("run,g,c\nnightly,a,2\nnightly,b,1\n", out);
}

test "aggregate: a loop variable and a function parameter count as constants" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };

    _ = try parser.parseSource(ar.allocator(), "FOR EACH ROW OF (SELECT 'z' AS x) AS (x)\n" ++
        "  LOAD INTO '/tmp/o.csv' AS SELECT $x AS a, COUNT(*) AS n FROM 'in.csv';\n" ++
        "END FOR;", &pdiag);

    _ = try parser.parseSource(ar.allocator(), "CREATE FUNCTION f(t) AS BEGIN\n" ++
        "  LOAD INTO '/tmp/o.csv' AS SELECT $t AS a, COUNT(*) AS n FROM 'in.csv';\n" ++
        "END;\nCALL f('x');", &pdiag);
}

test "aggregate: a bare column beside an aggregate is still refused" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const r = parser.parseSource(ar.allocator(), "LOAD INTO '/tmp/o.csv' AS SELECT g, COUNT(*) AS c FROM 'in.csv';", &pdiag);
    try std.testing.expectError(error.ParseFailed, r);
    try std.testing.expect(std.mem.indexOf(u8, pdiag.msg, "neither an aggregate nor a grouping key") != null);
}

test "aggregate folds groups across multiple batches" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var in_buf = std.array_list.Managed(u8).init(alloc);
    defer in_buf.deinit();
    try in_buf.appendSlice("code,amount,name\n");
    var i: usize = 0;
    while (i < 3000) : (i += 1) {
        try in_buf.writer().print("{c},{d},n{d:0>4}\n", .{ "XY"[i % 2], i, i });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in_buf.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}/out.csv' AS SELECT code, COUNT(*) AS n, SUM(CAST(amount AS INT)) AS total, MIN(name) AS first_name FROM '{s}/in.csv' GROUP BY code ORDER BY code;",
        .{ base, base },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("code,n,total,first_name\nX,1500,2248500,n0000\nY,1500,2250000,n0001\n", out);
}

test "global aggregate streams vectorized partials across batches" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var in_buf = std.array_list.Managed(u8).init(alloc);
    defer in_buf.deinit();
    try in_buf.appendSlice("amount\n");
    var i: usize = 0;
    while (i < 3000) : (i += 1) {
        try in_buf.writer().print("{d}\n", .{i});
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = in_buf.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}/out.csv' AS SELECT COUNT(*) AS n, SUM(CAST(amount AS INT)) AS total, MIN(CAST(amount AS INT)) AS lo, MAX(CAST(amount AS INT)) AS hi FROM '{s}/in.csv';",
        .{ base, base },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("n,total,lo,hi\n3000,4498500,0,2999\n", out);
}

test "csv aggregate: min/max on inferred numeric columns compare numerically, not lexically" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "id\n9\n10\n2\n", "SELECT MIN(id) AS mn, MAX(id) AS mx, SUM(id) AS s FROM '$IN'");
    defer alloc.free(got);
    try std.testing.expectEqualStrings("mn,mx,s\n2,10,21\n", got);
}

test "DECIMAL MIN/MAX/AVG and INT MIN/MAX: exact order across scales, nulls skipped, grouped or not, on one lane or several" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const in = "g,v,n\na,1.25,4\na,-3.5,-2\na,,\nb,10,7\nb,2.125,9\nc,,\n";
    const d = "CASE WHEN v > 5 THEN CAST(v AS DECIMAL(12,1)) ELSE CAST(v AS DECIMAL(12,3)) END";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{
            .q = "SELECT g, MIN(d) AS mn, MAX(d) AS mx, AVG(d) AS av, MIN(n) AS ni, MAX(n) AS nx FROM (SELECT g, n, " ++ d ++ " AS d FROM '$IN') x GROUP BY g ORDER BY g",
            .want = "g,mn,mx,av,ni,nx\na,-3.500,1.250,-1.125,-2,4\nb,2.125,10.0,6.0625,7,9\nc,,,,,\n",
        },
        .{ .q = "SELECT MIN(d) AS mn, MAX(d) AS mx, AVG(d) AS av FROM (SELECT " ++ d ++ " AS d FROM '$IN') x", .want = "mn,mx,av\n-3.500,10.0,2.46875\n" },
        .{ .q = "SELECT MIN(d) AS mn, AVG(d) AS av FROM (SELECT CAST(v AS DECIMAL(12,3)) AS d FROM '$IN' WHERE v IS NULL) x", .want = "mn,av\n,\n" },
    };
    for (cases) |c| {
        const one = try runToString(alloc, &tmp, in, c.q);
        defer alloc.free(one);
        try std.testing.expectEqualStrings(c.want, one);
        const lanes = try runCsvThreaded(alloc, &tmp, in, c.q, 4);
        defer alloc.free(lanes);
        try std.testing.expectEqualStrings(c.want, lanes);
    }
}

test "global COUNT(DISTINCT) over INT and DATE agrees serial and over many lanes, one lane's values past its bits included" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_]bool{ false, true }) |far| {
        var csv: std.ArrayList(u8) = .empty;
        defer csv.deinit(alloc);
        try csv.appendSlice(alloc, "v,d\n");
        var seen = std.AutoHashMap(i64, void).init(alloc);
        defer seen.deinit();
        var rows: usize = 0;
        var lo: i64 = std.math.maxInt(i64);
        var hi: i64 = std.math.minInt(i64);
        for (0..3000) |i| {
            const day = 1 + i % 28;
            if (i % 50 == 7) {
                try csv.print(alloc, ",2020-02-{d:0>2}\n", .{day});
                continue;
            }
            const v: i64 = if (far and i == 1500) 1_000_000_000_000 else @as(i64, @intCast(i * 7919 % 1500)) - 200;
            try csv.print(alloc, "{d},2020-02-{d:0>2}\n", .{ v, day });
            try seen.put(v, {});
            rows += 1;
            lo = @min(lo, v);
            hi = @max(hi, v);
        }
        try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv.items });
        const want = try std.fmt.allocPrint(alloc, "c,cd,n,mn,mx\n{d},28,{d},{d},{d}\n", .{ seen.count(), rows, lo, hi });
        defer alloc.free(want);
        const script = try std.fmt.allocPrint(alloc,
            \\LOAD INTO '{s}/out.csv' AS SELECT count(DISTINCT v) AS c, count(DISTINCT d) AS cd, count(v) AS n,
            \\  min(v) AS mn, max(v) AS mx FROM '{s}/in.csv';
        , .{ base, base });
        defer alloc.free(script);
        for ([_]basalt.env.RunOptions{ .{ .threads = 1 }, .{ .threads = 4, .morsel_bytes = 256 } }) |o| {
            const got = try runScriptOpts(alloc, &tmp, script, o);
            defer alloc.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }
}

test "MEDIAN: odd count takes the middle, even count the mean of the two, nulls ignored, empty is null" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "k,v\na,3\na,1\na,\na,2\nb,20\nb,10\nc,\n", "SELECT k, MEDIAN(v) AS m FROM '$IN' GROUP BY k ORDER BY k");
    defer alloc.free(got);
    try std.testing.expectEqualStrings("k,m\na,2\nb,15\nc,\n", got);
}

test "a numeric aggregate casts a text argument, grouped or not, and refuses text that is no number" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const grouped = try runToString(alloc, &tmp, "k,v\na,1\na,2\nb,3\n", "SELECT k, SUM(CAST(v AS STRING)) AS s, AVG(CAST(v AS STRING)) AS a, MEDIAN(CAST(v AS STRING)) AS m FROM '$IN' GROUP BY k ORDER BY k");
    defer alloc.free(grouped);
    try std.testing.expectEqualStrings("k,s,a,m\na,3,1.5,1.5\nb,3,3,3\n", grouped);
    const whole = try runToString(alloc, &tmp, "k,v\na,1\na,2\nb,3\n", "SELECT SUM(CAST(v AS STRING)) AS s, MEDIAN(CAST(v AS STRING)) AS m FROM '$IN'");
    defer alloc.free(whole);
    try std.testing.expectEqualStrings("s,m\n6,2\n", whole);
    try std.testing.expectError(error.CastFailed, runToString(alloc, &tmp, "k,v\na,1\nb,x\n", "SELECT k, SUM(v) AS s FROM '$IN' GROUP BY k"));
}

test "count_if, bool_and/or, bit_and/or/xor: grouped and not, nulls skipped, empty groups as the engines answer" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "k,ok,v\na,true,6\na,false,3\na,,\nb,true,5\nc,,\n";
    const grouped = try runToString(alloc, &tmp, input,
        \\SELECT k, count_if(ok) AS ci, count_if(v > 4) AS big, bool_and(ok) AS ba, bool_or(ok) AS bo,
        \\       bit_and(v) AS an, bit_or(v) AS o, bit_xor(v) AS x
        \\FROM '$IN' GROUP BY k ORDER BY k
    );
    defer alloc.free(grouped);
    try std.testing.expectEqualStrings("k,ci,big,ba,bo,an,o,x\na,1,1,false,true,2,7,5\nb,1,1,true,true,5,5,5\nc,0,0,,,,,\n", grouped);
    const whole = try runToString(alloc, &tmp, input, "SELECT count_if(ok) AS ci, bool_and(ok) AS ba, bit_or(v) AS o FROM '$IN'");
    defer alloc.free(whole);
    try std.testing.expectEqualStrings("ci,ba,o\n2,false,7\n", whole);
    const none = try runToString(alloc, &tmp, input, "SELECT count_if(ok) AS ci, bool_or(ok) AS bo, bit_and(v) AS an FROM '$IN' WHERE k = 'zz'");
    defer alloc.free(none);
    try std.testing.expectEqualStrings("ci,bo,an\n0,,\n", none);
    const built = try runToString(alloc, &tmp, input, "SELECT k, count_if(true) AS t, count_if(abs(v) > 4) AS a FROM '$IN' GROUP BY k ORDER BY k");
    defer alloc.free(built);
    try std.testing.expectEqualStrings("k,t,a\na,3,1\nb,1,1\nc,1,0\n", built);
    const lanes = try runCsvThreaded(alloc, &tmp, input,
        \\SELECT k, count_if(ok) AS ci, count_if(v > 4) AS big, bool_and(ok) AS ba, bool_or(ok) AS bo,
        \\       bit_and(v) AS an, bit_or(v) AS o, bit_xor(v) AS x
        \\FROM '$IN' GROUP BY k ORDER BY k
    , 4);
    defer alloc.free(lanes);
    try std.testing.expectEqualStrings(grouped, lanes);
}

test "variance and standard deviation: sample by default, population on request, the same across lanes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "k,v\na,2\na,4\na,4\na,4\na,5\na,5\na,7\na,9\nb,3\nb,\nc,\n";
    const q =
        \\SELECT k, var_pop(v) AS vp, stddev_pop(v) AS sp, round(variance(v), 6) AS vs, round(stddev(v), 6) AS ss,
        \\       round(var_samp(v), 6) AS vs2, round(stddev_samp(v), 6) AS ss2
        \\FROM '$IN' GROUP BY k ORDER BY k
    ;
    const want = "k,vp,sp,vs,ss,vs2,ss2\na,4,2,4.571429,2.13809,4.571429,2.13809\nb,0,0,,,,\nc,,,,,,\n";
    const serial = try runToString(alloc, &tmp, input, q);
    defer alloc.free(serial);
    try std.testing.expectEqualStrings(want, serial);
    const threaded = try runCsvThreaded(alloc, &tmp, input,
        \\SELECT k, round(var_pop(v), 9) AS vp, round(stddev_pop(v), 9) AS sp, round(variance(v), 6) AS vs, round(stddev(v), 6) AS ss,
        \\       round(var_samp(v), 6) AS vs2, round(stddev_samp(v), 6) AS ss2
        \\FROM '$IN' GROUP BY k ORDER BY k
    , 4);
    defer alloc.free(threaded);
    try std.testing.expectEqualStrings(want, threaded);
}

test "a global aggregate whose DISTINCT values pass --op-memory runs on the lanes partitioned by them, as in memory, an empty input counting 0" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("i,s,k,f\n");
    for (0..250_000) |i| {
        if (i % 53 == 7) {
            try csv.writer().print("{d},,{d},{d}.5\n", .{ i, i % 11, i % 9 });
        } else try csv.writer().print("{d},s{d},{d},{d}.5\n", .{ i, (i * 7919) % 150_000, i % 11, i % 9 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv.items });
    try tmp.dir.writeFile(.{ .sub_path = "dim.csv", .data = "k,name\n0,a\n1,b\n2,c\n3,a\n4,d\n5,e\n6,b\n7,f\n8,g\n9,h\n10,a\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/in.parquet' AS SELECT * FROM '{s}/in.csv';", .{ base, base });
    defer alloc.free(load);
    var ldiag: Diag = .{};
    _ = try exec(alloc, load, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &ldiag);

    const queries = [_][]const u8{
        "SELECT count(DISTINCT s) AS d FROM '$B/in.parquet'",
        "SELECT count(*) AS n, count(DISTINCT s) AS d, sum(i) AS si, min(s) AS lo, max(s) AS hi, count_if(k > 5) AS c, bit_xor(i) AS bx FROM '$B/in.parquet'",
        "SELECT count(*) AS n, count(DISTINCT d.name) AS d, sum(t.i) AS si FROM '$B/in.parquet' t JOIN '$B/dim.csv' d ON t.k = d.k",
        "SELECT count(*) AS n, count(DISTINCT s) AS d, sum(i) AS si, min(s) AS lo FROM '$B/in.parquet' WHERE i < 0",
        "SELECT count(DISTINCT s) AS d, avg(i) AS a FROM '$B/in.parquet'",
    };
    for (queries, 0..) |tmpl, qi| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const want = try runScriptOpts(alloc, &tmp, script, .{ .threads = 1 });
        defer alloc.free(want);
        errdefer std.debug.print("query {d}\n", .{qi});
        for ([_]usize{ 2, 4 }) |j| {
            const got = try runScriptOpts(alloc, &tmp, script, .{ .threads = j, .op_memory = 1, .spill_dir = spill_dir });
            defer alloc.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }
    const empty = try std.mem.replaceOwned(u8, alloc, queries[3], "$B", base);
    defer alloc.free(empty);
    const escript = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, empty });
    defer alloc.free(escript);
    const got = try runScriptOpts(alloc, &tmp, escript, .{ .threads = 4, .op_memory = 1, .spill_dir = spill_dir });
    defer alloc.free(got);
    try std.testing.expectEqualStrings("n,d,si,lo\n0,0,,\n", got);

    var dir = try tmp.dir.openDir("spill", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    try std.testing.expect((try it.next()) == null);
}

test "GROUP BY and DISTINCT past --op-memory spill to disk and return what they return in memory" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("g,s,v,f\n");
    for (0..6000) |i| {
        if (i % 41 == 3) {
            try csv.writer().print(",n{d},{d},{d}.25\n", .{ i % 7, i, i % 13 });
        } else try csv.writer().print("{d},n{d},{d},{d}.25\n", .{ (i * 7919) % 2200, i % 7, i, i % 13 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);

    const queries = [_][]const u8{
        "SELECT g, s, COUNT(*) AS c, SUM(v) AS sv, SUM(f) AS sf, AVG(f) AS af, MIN(v) AS mn, MAX(s) AS mx, COUNT(DISTINCT s) AS ds, median(v) AS md, stddev_pop(f) AS sd FROM '$B/in.csv' GROUP BY g, s ORDER BY g, s",
        "SELECT g, COUNT(*) AS c, SUM(v * 2) AS sv, bit_xor(v) AS bx FROM '$B/in.csv' GROUP BY g ORDER BY g",
        "WITH t AS (SELECT g, v, CAST(f AS DECIMAL(10,2)) AS d FROM '$B/in.csv') SELECT g, COUNT(*) AS c, SUM(d * v) AS sd, SUM(d - 1.255) AS se FROM t GROUP BY g ORDER BY g",
        "SELECT DISTINCT g, s FROM '$B/in.csv' ORDER BY g, s",
        "SELECT g, corr(v, f) AS r, regr_slope(f, v) AS m, weighted_avg(f, v) AS wa, skewness(f) AS sk, kurtosis(v) AS ku, product(f / 13) AS p, mode(s) AS mo, entropy(s) AS e FROM '$B/in.csv' GROUP BY g ORDER BY g",
        "WITH d AS (SELECT DISTINCT ON (g) g, v FROM '$B/in.csv') SELECT * FROM d ORDER BY g",
    };
    for (queries) |tmpl| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const want = try runScriptOpts(alloc, &tmp, script, .{});
        defer alloc.free(want);
        const got = try runScriptOpts(alloc, &tmp, script, .{ .op_memory = 1, .spill_dir = spill_dir });
        defer alloc.free(got);
        try std.testing.expect(std.mem.count(u8, want, "\n") > 1000);
        try std.testing.expectEqualStrings(want, got);
        try std.testing.expectError(error.SpillCapExceeded, runScriptOpts(alloc, &tmp, script, .{ .op_memory = 1, .spill_dir = spill_dir, .spill_cap = 64 }));
    }
    for ([_][]const u8{ "SELECT g, COUNT(*) AS c FROM '$B/in.csv' GROUP BY g LIMIT 1500", "SELECT DISTINCT g FROM '$B/in.csv' LIMIT 1500" }) |tmpl| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const got = try runScriptOpts(alloc, &tmp, script, .{ .op_memory = 1, .spill_dir = spill_dir });
        defer alloc.free(got);
        try std.testing.expectEqual(@as(usize, 1501), std.mem.count(u8, got, "\n"));
    }
    var dir = try tmp.dir.openDir("spill", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    try std.testing.expect((try it.next()) == null);
}

test "GROUP BY, HAVING and ORDER BY bind only the same expression; unselected keys stay out; ORDER BY takes expressions and positions" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const q_csv = "\"Valor Total\",cat\n10,x\n20,y\n30,x\n-5,\n";
    const r_csv = "k,s\n2,x\n2,y\n3,z\n,nn\n5,w\n1,u\n";
    const cases = [_]struct { in: []const u8, q: []const u8, want: []const u8 }{
        .{ .in = q_csv, .q = "SELECT upper('cat') AS u, COUNT(*) AS n FROM '$IN' GROUP BY upper(cat) ORDER BY n", .want = "u,n\nCAT,1\nCAT,1\nCAT,2\n" },
        .{ .in = q_csv, .q = "SELECT cat, count_if(cat = 'x') AS a FROM '$IN' GROUP BY cat HAVING count_if(cat = 'X') > 0", .want = "cat,a\n" },
        .{ .in = q_csv, .q = "SELECT replace(cat, 'y', 'A') AS r FROM '$IN' WHERE cat <> '' ORDER BY replace(cat, 'Y', 'A')", .want = "r\nx\nx\nA\n" },
        .{ .in = q_csv, .q = "SELECT cat FROM '$IN' GROUP BY cat HAVING COUNT(*) > 1", .want = "cat\nx\n" },
        .{ .in = q_csv, .q = "SELECT count(*) AS n FROM '$IN' GROUP BY replace(cat, 'x', 'A'), replace(cat, 'x', 'a') ORDER BY n", .want = "n\n1\n1\n2\n" },
        .{ .in = q_csv, .q = "SELECT upper(cat) AS u, count(*) AS n FROM '$IN' GROUP BY upper(cat) HAVING sum(\"Valor Total\") > 15 ORDER BY u", .want = "u,n\nX,2\nY,1\n" },
        .{ .in = q_csv, .q = "SELECT \"Valor Total\" AS v FROM '$IN' ORDER BY \"Valor Total\" - 1", .want = "v\n-5\n10\n20\n30\n" },
        .{ .in = q_csv, .q = "SELECT cat, \"Valor Total\" AS v FROM '$IN' ORDER BY 2 DESC", .want = "cat,v\nx,30\ny,20\nx,10\n,-5\n" },
        .{ .in = q_csv, .q = "SELECT cat FROM '$IN' WHERE cat <> '' ORDER BY cat || 'a' DESC", .want = "cat\ny\nx\nx\n" },
        .{ .in = q_csv, .q = "SELECT DISTINCT cat FROM '$IN' ORDER BY coalesce(cat, 'a')", .want = "cat\n\nx\ny\n" },
        .{ .in = q_csv, .q = "SELECT cat, SUM(\"Valor Total\") / COUNT(*) AS m FROM '$IN' WHERE cat <> '' GROUP BY cat ORDER BY SUM(\"Valor Total\") / COUNT(*) DESC, 1", .want = "cat,m\nx,20\ny,20\n" },
        .{ .in = r_csv, .q = "SELECT count(*) AS c FROM '$IN' GROUP BY k ORDER BY k", .want = "c\n1\n2\n1\n1\n1\n" },
        .{ .in = r_csv, .q = "SELECT k FROM '$IN' WHERE k > (SELECT count(*) FROM '$IN' GROUP BY k HAVING count(*) > 1) ORDER BY k", .want = "k\n3\n5\n" },
        .{ .in = r_csv, .q = "SELECT k FROM '$IN' WHERE k IN (SELECT max(k) FROM '$IN' GROUP BY s) ORDER BY k", .want = "k\n1\n2\n2\n3\n5\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, c.in, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "a GROUP BY key written with its table is the input column, so an item named like it is computed over each group, ROLLUP's subtotals included" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const q_csv = "\"Valor Total\",cat\n10,x\n20,y\n30,x\n-5,\n";
    const d = "WITH d AS (SELECT 'x' AS k, 'Xis' AS nome UNION ALL SELECT 'y', 'Ypsilon') ";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT coalesce(t.cat, 'x') AS cat, sum(t.\"Valor Total\") AS s FROM '$IN' t GROUP BY t.cat ORDER BY s", .want = "cat,s\nx,-5\ny,20\nx,40\n" },
        .{ .q = "SELECT coalesce(t.cat, 'todas') AS cat, sum(t.\"Valor Total\") AS s FROM '$IN' t GROUP BY ROLLUP (t.cat) ORDER BY s", .want = "cat,s\ntodas,-5\ny,20\nx,40\ntodas,55\n" },
        .{ .q = d ++ "SELECT coalesce(d.nome, 'TOTAL') AS nome, sum(t.\"Valor Total\") AS s FROM '$IN' t JOIN d ON d.k = t.cat GROUP BY ROLLUP (d.nome) ORDER BY s", .want = "nome,s\nYpsilon,20\nXis,40\nTOTAL,60\n" },
        .{ .q = d ++ "SELECT upper(t.cat) AS cat, count(*) AS n FROM '$IN' t JOIN d ON d.k = t.cat GROUP BY t.cat ORDER BY n", .want = "cat,n\nY,1\nX,2\n" },
        .{ .q = "SELECT t.cat AS cat, count(*) AS n FROM '$IN' t WHERE t.cat <> '' GROUP BY t.cat ORDER BY n", .want = "cat,n\ny,1\nx,2\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, q_csv, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "a bare GROUP BY name is the input column before a SELECT alias of it; ORDER BY takes the output name" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const t_csv = "g,v\nab,1\nAb,2\ncd,3\n";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT upper(g) AS g, SUM(v) AS s FROM '$IN' GROUP BY g HAVING g <> 'ab' ORDER BY s", .want = "g,s\nAB,2\nCD,3\n" },
        .{ .q = "SELECT g AS h, upper(g) AS g, COUNT(*) AS n FROM '$IN' GROUP BY g ORDER BY 1", .want = "h,g,n\nAb,AB,1\nab,AB,1\ncd,CD,1\n" },
        .{ .q = "SELECT upper(g) AS g, COUNT(*) AS n FROM '$IN' GROUP BY upper(g) ORDER BY g", .want = "g,n\nAB,2\nCD,1\n" },
        .{ .q = "SELECT upper(g) AS u, COUNT(*) AS n FROM '$IN' GROUP BY u ORDER BY u", .want = "u,n\nAB,2\nCD,1\n" },
        .{ .q = "SELECT -v AS v FROM '$IN' ORDER BY v", .want = "v\n-3\n-2\n-1\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, t_csv, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "a grouping expression matches however its columns are written: with the table's alias, quoted or bare" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const t_csv = "g,x\nab,1\nAb,5\ncd,2\ncd,10\n";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT upper(g) AS u, COUNT(*) AS n FROM '$IN' t GROUP BY upper(t.g) ORDER BY upper(t.g)", .want = "u,n\nAB,2\nCD,2\n" },
        .{ .q = "SELECT upper(t.g) AS u, SUM(t.x) AS s FROM '$IN' t GROUP BY upper(\"g\") HAVING SUM(x) > 6 ORDER BY SUM(x)", .want = "u,s\nCD,12\n" },
        .{ .q = "SELECT t.x + 1 AS y FROM '$IN' t GROUP BY x + 1 HAVING COUNT(t.x) > 0 ORDER BY 1", .want = "y\n2\n3\n6\n11\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, t_csv, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "an expression over grouping expressions sits in SELECT, HAVING and ORDER BY; ORDER BY may add aggregates of its own" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const t_csv = "g,x\nab,1\nAb,5\ncd,2\ncd,10\nef,3\n";
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT upper(g), COUNT(*) AS n, lower(upper(g)) || 'x' AS z FROM '$IN' GROUP BY upper(g) ORDER BY 1", .want = "upper(g),n,z\nAB,2,abx\nCD,2,cdx\nEF,1,efx\n" },
        .{ .q = "SELECT COUNT(*) AS n, lower(upper(g)) AS z FROM '$IN' GROUP BY upper(g) HAVING lower(upper(g)) <> 'ef' ORDER BY lower(upper(g)) DESC", .want = "n,z\n2,cd\n2,ab\n" },
        .{ .q = "SELECT g || '!' AS z, upper(g) || COUNT(*) AS w FROM '$IN' GROUP BY g ORDER BY g", .want = "z,w\nAb!,AB1\nab!,AB1\ncd!,CD2\nef!,EF1\n" },
        .{ .q = "SELECT g, SUM(x) AS s FROM '$IN' GROUP BY g ORDER BY SUM(x) / COUNT(*) DESC, MAX(x)", .want = "g,s\ncd,12\nAb,5\nef,3\nab,1\n" },
        .{ .q = "SELECT g FROM '$IN' GROUP BY g HAVING COUNT(*) > 0 ORDER BY MIN(x) DESC LIMIT 2", .want = "g\nAb\nef\n" },
        .{ .q = "SELECT COUNT(*) AS n FROM '$IN' GROUP BY upper(g) ORDER BY MAX(x) + 0", .want = "n\n1\n2\n2\n" },
        .{ .q = "SELECT SUM(x) AS s FROM '$IN' ORDER BY MAX(x)", .want = "s\n21\n" },
    };
    for (cases) |c| {
        const got = try runToString(alloc, &tmp, t_csv, c.q);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const refused = [_][2][]const u8{
        .{ "SELECT upper(g), lower(g) FROM 'in.csv' GROUP BY upper(g);", "`g` is neither an aggregate nor a grouping key — wrap it in an aggregate, or name it in GROUP BY" },
        .{ "SELECT count(*) FROM 'in.csv' GROUP BY upper(g) HAVING g > 'a';", "`g` is neither an aggregate nor a grouping key — wrap it in an aggregate, or name it in GROUP BY" },
        .{ "SELECT g, count(*) FROM 'in.csv' GROUP BY g ORDER BY max(x) + x;", "`x` is neither an aggregate nor a grouping key — wrap it in an aggregate, or name it in GROUP BY" },
        .{ "SELECT DISTINCT g, count(*) FROM 'in.csv' GROUP BY g ORDER BY max(x);", "with SELECT DISTINCT, an aggregate in ORDER BY must be one the SELECT list computes" },
    };
    for (refused) |r| {
        try std.testing.expectError(error.ParseFailed, parser.parseSource(ar.allocator(), r[0], &pdiag));
        try std.testing.expectEqualStrings(r[1], pdiag.msg);
    }
}

test "past 64 key columns a NULL in one key is told apart from a NULL in another: DISTINCT * and GROUP BY, one lane and four" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    var cols = std.array_list.Managed(u8).init(alloc);
    defer cols.deinit();
    for (0..70) |i| {
        if (i > 0) try cols.append(',');
        try cols.writer().print("c{d}", .{i});
    }
    try csv.appendSlice(cols.items);
    try csv.append('\n');
    for ([_]usize{ 0, 64, 0 }) |empty| {
        for (0..70) |i| {
            if (i > 0) try csv.append(',');
            if (i != empty) try csv.append('0');
        }
        try csv.append('\n');
    }
    const distinct = "SELECT COUNT(*) AS n FROM (SELECT DISTINCT * FROM '$IN') d";
    const grouped = try std.fmt.allocPrint(alloc, "SELECT COUNT(*) AS n FROM (SELECT {s}, COUNT(*) AS k FROM '$IN' GROUP BY {s}) g", .{ cols.items, cols.items });
    defer alloc.free(grouped);
    for ([_]usize{ 1, 4 }) |threads| {
        for ([_][]const u8{ distinct, grouped }) |q| {
            const out = try runCsvThreaded(alloc, &tmp, csv.items, q, threads);
            defer alloc.free(out);
            try std.testing.expectEqualStrings("n\n2\n", out);
        }
    }
}

test "a sequential loop's GROUP BY and DISTINCT free their groups each row, so twenty rows peak as one does" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("k,v\n");
    for (0..20000) |i| try csv.writer().print("key_{d},{d}\n", .{ i, i });
    try tmp.dir.writeFile(.{ .sub_path = "data.csv", .data = csv.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    var peaks: [2]usize = undefined;
    for ([_]usize{ 1, 20 }, &peaks) |rows, *peak| {
        var loop = std.array_list.Managed(u8).init(alloc);
        defer loop.deinit();
        try loop.appendSlice("i\n");
        for (0..rows) |i| try loop.writer().print("{d}\n", .{i});
        try tmp.dir.writeFile(.{ .sub_path = "loop.csv", .data = loop.items });
        const script = try std.mem.replaceOwned(u8, alloc,
            \\FOR EACH ROW OF (SELECT i FROM '$B/loop.csv') AS (i)
            \\  LOAD INTO '$B/g.csv' AS SELECT k, COUNT(*) AS n, SUM(v) AS s FROM '$B/data.csv' GROUP BY k;
            \\  LOAD INTO '$B/d.csv' AS SELECT DISTINCT k FROM '$B/data.csv';
            \\END FOR;
        , "$B", base);
        defer alloc.free(script);
        var pa = PeakAlloc{};
        var diag: Diag = .{};
        _ = try exec(pa.allocator(), script, .{ .threads = 1, .log = .{ .quiet = true } }, &diag);
        peak.* = pa.peak.load(.monotonic);
    }
    try std.testing.expect(peaks[1] < peaks[0] * 2);
}

test "a computed GROUP BY key beside aggregates of the FROM table's or a joined side's qualified columns, two sides naming a column alike" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "k,v\n1,10\n2,20\n3,30\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "k,c\n1,5\n2,6\n3,7\n" });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "k,c,d\n1,50,2026-01-04\n2,60,2025-03-01\n3,70,2026-07-09\n" });
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "k,v,g\n1,5,G\n2,6,H\n3,7,G\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT x.v + 1 AS u, sum(y.c) AS s FROM '$B/a.csv' x JOIN '$B/b.csv' y ON y.k = x.k GROUP BY x.v + 1 ORDER BY u", .want = "u,s\n11,5\n21,6\n31,7\n" },
        .{ .q = "SELECT y.c * 2 AS u, count(*) AS n, sum(y.c) AS s FROM '$B/a.csv' x JOIN '$B/b.csv' y ON y.k = x.k GROUP BY y.c * 2 ORDER BY u", .want = "u,n,s\n10,1,5\n12,1,6\n14,1,7\n" },
        .{ .q = "SELECT extract(year FROM z.d) AS yr, sum(y.c) AS s, sum(z.c) AS t FROM '$B/a.csv' x JOIN '$B/b.csv' y ON y.k = x.k JOIN '$B/c.csv' z ON z.k = x.k GROUP BY extract(year FROM z.d) ORDER BY yr", .want = "yr,s,t\n2025,6,60\n2026,12,120\n" },
        .{ .q = "SELECT coalesce(w.g, 'u') AS g2, sum(x.v) AS v FROM '$B/a.csv' x JOIN '$B/d.csv' w ON w.k = x.k GROUP BY coalesce(w.g, 'u') ORDER BY g2", .want = "g2,v\nG,40\nH,20\n" },
        .{ .q = "SELECT coalesce(w.g, 'u') AS g2, sum(x.v) AS s, sum(w.v) AS t FROM '$B/a.csv' x JOIN '$B/d.csv' w ON w.k = x.k GROUP BY coalesce(w.g, 'u') ORDER BY g2", .want = "g2,s,t\nG,40,12\nH,20,6\n" },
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

test "a Parquet string column grouped by and named nowhere else is read as dictionary codes, with the rows a CSV read gives, serial, on lanes and spilled" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,g,s,v\n");
    for (0..20000) |i| {
        if (i % 13 == 0) {
            try input.writer().print("{d},{c},,{d}\n", .{ i, "pqr"[i % 3], i % 11 });
        } else try input.writer().print("{d},{c},name-{d},{d}\n", .{ i, "pqr"[i % 3], i % 1500, i % 11 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    const conv = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/in.parquet' AS SELECT * FROM '{0s}/in.csv';\nLOAD INTO '{0s}/out.csv' AS SELECT 1 AS x;", .{base});
    defer alloc.free(conv);
    alloc.free(try runScriptOpts(alloc, &tmp, conv, .{}));

    const queries = [_][]const u8{
        "SELECT g, s, COUNT(*) AS c, SUM(v) AS sv FROM '$B/in.$F' WHERE v > 3 GROUP BY g, s ORDER BY g, s",
        "SELECT s, COUNT(*) AS c, MAX(id) AS m FROM '$B/in.$F' GROUP BY s ORDER BY s",
        "SELECT s, COUNT(*) AS c FROM '$B/in.$F' WHERE s <> 'name-7' GROUP BY s HAVING COUNT(*) > 1 ORDER BY s",
    };
    for (queries) |tmpl| {
        const q0 = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q0);
        const qc = try std.mem.replaceOwned(u8, alloc, q0, "$F", "csv");
        defer alloc.free(qc);
        const qp = try std.mem.replaceOwned(u8, alloc, q0, "$F", "parquet");
        defer alloc.free(qp);
        const sc = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, qc });
        defer alloc.free(sc);
        const sp = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, qp });
        defer alloc.free(sp);
        const want = try runScriptOpts(alloc, &tmp, sc, .{});
        defer alloc.free(want);
        try std.testing.expect(std.mem.count(u8, want, "\n") > 100);
        for ([_]basalt.env.RunOptions{
            .{ .threads = 1 },
            .{ .threads = 4, .morsel_bytes = 4 << 10 },
            .{ .threads = 1, .op_memory = 1, .spill_dir = spill_dir },
            .{ .threads = 4, .op_memory = 1, .spill_dir = spill_dir },
        }) |o| {
            const got = try runScriptOpts(alloc, &tmp, sp, o);
            defer alloc.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }
}

test "pair statistics: corr, covariance and the regr_* family skip a pair missing a value, give NULL over no spread, group by ROLLUP, and agree across lanes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "g,x,y,w\na,1,2,1\na,2,4.1,2\na,3,5.9,1\na,4,8.2,3\na,,9,1\nb,5,5,1\nb,6,,1\n";
    const q =
        \\SELECT g, round(corr(y, x), 6) AS r, round(covar_pop(y, x), 6) AS cp, round(covar_samp(y, x), 6) AS cs,
        \\       round(regr_slope(y, x), 6) AS m, round(regr_intercept(y, x), 6) AS b, round(regr_r2(y, x), 6) AS r2,
        \\       regr_count(y, x) AS n, round(regr_sxx(y, x), 6) AS sxx, round(regr_syy(y, x), 6) AS syy, round(regr_sxy(y, x), 6) AS sxy,
        \\       round(regr_avgx(y, x), 6) AS ax, round(regr_avgy(y, x), 6) AS ay, round(weighted_avg(x, w), 6) AS wa, round(geomean(x), 6) AS gm
        \\FROM '$IN' GROUP BY ROLLUP (g) ORDER BY g NULLS LAST
    ;
    const want = "g,r,cp,cs,m,b,r2,n,sxx,syy,sxy,ax,ay,wa,gm\n" ++
        "a,0.998992,2.55,3.4,2.04,-0.05,0.997986,4,5,20.85,10.2,2.5,5.05,2.857143,2.213364\n" ++
        "b,,0,,,,,1,0,0,0,5,5,5.5,5.477226\n" ++
        ",0.699435,2.02,2.525,1.01,2.01,0.48921,5,10,20.852,10.1,3,5.04,3.444444,2.993795\n";
    const serial = try runToString(alloc, &tmp, input, q);
    defer alloc.free(serial);
    try std.testing.expectEqualStrings(want, serial);
    const threaded = try runCsvThreaded(alloc, &tmp, input, q, 4);
    defer alloc.free(threaded);
    try std.testing.expectEqualStrings(want, threaded);
}

test "shape and frequency: skewness and kurtosis as sample statistics, product, mode (ties to the least) and entropy, the same across lanes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const input = "g,x,s\na,2,u\na,8,v\na,0,u\na,5,w\na,11,u\na,3,v\nb,4,z\nb,4,z\nc,,\n";
    const q =
        \\SELECT g, round(skewness(x), 6) AS sk, round(kurtosis(x), 6) AS ku, product(x) AS p, mode(s) AS m,
        \\       round(entropy(s), 6) AS e, mode(x) AS mx
        \\FROM '$IN' GROUP BY g ORDER BY g
    ;
    const want = "g,sk,ku,p,m,e,mx\na,0.553661,-0.720095,0,u,1.011404,0\nb,,,16,z,0,4\nc,,,,,,\n";
    const serial = try runToString(alloc, &tmp, input, q);
    defer alloc.free(serial);
    try std.testing.expectEqualStrings(want, serial);
    const threaded = try runCsvThreaded(alloc, &tmp, input, q, 4);
    defer alloc.free(threaded);
    try std.testing.expectEqualStrings(want, threaded);
}

test "the new statistics over many morsels: the same bits at every -j of 2 or more, and the serial plan's to rounding" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("g,s,v,f\n");
    for (0..60000) |i| try csv.writer().print("{d},n{d},{d},{d}.25\n", .{ (i * 7919) % 40, i % 7, i % 1000, i % 13 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const exact = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT g, corr(v, f) AS r, regr_intercept(f, v) AS b, skewness(f) AS sk, kurtosis(v) AS ku, mode(s) AS mo, entropy(s) AS e FROM '{s}/in.csv' GROUP BY g ORDER BY g;", .{ base, base });
    defer alloc.free(exact);
    const two = try runScriptOpts(alloc, &tmp, exact, .{ .threads = 2 });
    defer alloc.free(two);
    const eight = try runScriptOpts(alloc, &tmp, exact, .{ .threads = 8 });
    defer alloc.free(eight);
    try std.testing.expectEqualStrings(two, eight);
    const rounded = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT g, round(corr(v, f), 9) AS r, round(regr_intercept(f, v), 9) AS b, round(skewness(f), 9) AS sk, round(kurtosis(v), 9) AS ku, mode(s) AS mo, round(entropy(s), 9) AS e FROM '{s}/in.csv' GROUP BY g ORDER BY g;", .{ base, base });
    defer alloc.free(rounded);
    const one = try runScriptOpts(alloc, &tmp, rounded, .{ .threads = 1 });
    defer alloc.free(one);
    const many = try runScriptOpts(alloc, &tmp, rounded, .{ .threads = 8 });
    defer alloc.free(many);
    try std.testing.expectEqual(@as(usize, 41), std.mem.count(u8, one, "\n"));
    try std.testing.expectEqualStrings(one, many);
}

test "aggregate: COUNT(DISTINCT) of a constant counts its one value, whole and grouped" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,g\n1,a\n2,b\n3,a\n4,a\n",
        "SELECT g, COUNT(DISTINCT 1) AS one, COUNT(DISTINCT CAST(7 AS INT)) AS seven, COUNT(DISTINCT id % 2) AS par, COUNT(1) AS n FROM '$IN' GROUP BY g ORDER BY g",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("g,one,seven,par,n\na,1,1,2,3\nb,1,1,1,1\n", out);
    const whole = try runToString(alloc, &tmp, "id\n1\n2\n", "SELECT COUNT(DISTINCT 1) AS one, COUNT(DISTINCT 'x') AS x FROM '$IN'");
    defer alloc.free(whole);
    try std.testing.expectEqualStrings("one,x\n1,1\n", whole);
}

test "GROUP BY text and numbers that repeat, hardly do, or begin to only later gives the groups of boxed keys, on one lane or four, in memory or spilled" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const spill_dir = try std.fs.path.join(a, &.{ base, "spill" });
    try tmp.dir.makeDir("spill");
    try tmp.dir.makeDir("p");
    const rows =
        \\SELECT range AS i, 'user-' || CAST(range * 7919 % 1000003 AS VARCHAR) AS u, 'm' || CAST(range % 700 AS VARCHAR) AS m,
        \\  CASE WHEN range % 1000 < 300 THEN 'f' || CAST(range % 5 AS VARCHAR) ELSE 'x' || CAST(range AS VARCHAR) END AS mix,
        \\  CASE WHEN range % 5 > 0 THEN 'n' || CAST(floor(range / 1.5e0) AS INT) END AS n,
        \\  CASE WHEN range % 11 > 0 THEN date_add('day', range % 40, CAST('2025-01-01' AS DATE)) END AS d,
        \\  range % 2 = 0 AS b, (range % 9 - 4) / 4.0e0 AS x, range * 7919 % 3001 AS h, CASE WHEN range % 17 > 0 THEN range % 1999 END AS e
        \\FROM RANGE(4000)
    ;
    for (0..4) |k| {
        const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/p/f{d}.parquet' AS SELECT * FROM ({s}) q WHERE i >= {d} AND i < {d};", .{ base, k, rows, k * 1000, (k + 1) * 1000 });
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{}, &rdiag);
    }
    {
        var rdiag: Diag = .{};
        _ = try exec(alloc, try std.fmt.allocPrint(a, "LOAD INTO '{s}/t.csv' AS {s};", .{ base, rows }), .{}, &rdiag);
    }
    const keys = [_][]const u8{ "u", "m", "mix", "n", "u, d", "mix, b, x", "n, i % 7", "u, n, b", "h", "e", "h, b", "e, d, x" };
    const aggs = [_][]const u8{ "count(*) AS c", "count(*) AS c, sum(i) AS s, min(u) AS lo, max(mix) AS hi, count(DISTINCT i % 5) AS cd, avg(x) AS ax", "count(e) AS c, sum(i) AS s, min(u) AS lo, max(d) AS md, avg(i) AS ai, bool_or(b) AS o" };
    for (keys, 0..) |k, ki| for (aggs, 0..) |g, gi| for ([_][]const u8{ "p/", "t.csv" }, 0..) |file, fi| {
        const spills = (ki + fi) % aggs.len == gi;
        if (fi == 1 and !spills) continue;
        const shape = "LOAD INTO '{s}/out.csv' REPLACE AS SELECT {s}, {s} FROM '{s}/{s}' GROUP BY {s}{s} ORDER BY {s};";
        const cols = if (std.mem.indexOf(u8, k, " % ")) |_| "n, i % 7 AS r" else k;
        const order = if (std.mem.indexOf(u8, k, " % ")) |_| "n, r" else k;
        const want = try runScriptOpts(alloc, &tmp, try std.fmt.allocPrint(a, shape, .{ base, cols, g, base, file, k, ", CAST(1.5 AS DECIMAL(3, 1))", order }), .{});
        defer alloc.free(want);
        for ([_]usize{ 1, 4 }) |threads| for ([_]bool{ false, true }) |spill| {
            if (spill and !spills) continue;
            const script = try std.fmt.allocPrint(a, shape, .{ base, cols, g, base, file, k, "", order });
            errdefer std.debug.print("{s}\n-j {d}, spill {}\n", .{ script, threads, spill });
            const mem = if (spill) std.heap.smp_allocator else alloc;
            const got = try runScriptOpts(mem, &tmp, script, if (spill) .{ .threads = threads, .op_memory = 1 << 18, .spill_dir = spill_dir, .morsel_bytes = 1 << 15 } else .{ .threads = threads, .morsel_bytes = 1 << 15 });
            defer mem.free(got);
            try std.testing.expect(want.len > 100 and std.mem.eql(u8, want, got));
        };
    };
    for ([_][]const u8{ "h", "u", "m" }) |k| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' REPLACE AS SELECT {s}, sum(CAST(CASE WHEN i = 3876 THEN 'none' ELSE m END AS INT)) AS s FROM (SELECT * REPLACE ('1' AS m) FROM '{s}/p/') q GROUP BY {s};", .{ base, k, base, k });
        var rdiag: Diag = .{};
        try std.testing.expectError(error.CastFailed, exec(alloc, script, .{ .threads = threads }, &rdiag));
    };
}

test "AVG of a computed INT or DECIMAL adds it exactly, as it does a column's, grouped or not, on one lane or four" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const from = " FROM (VALUES (1, CAST('100000000000000000.5' AS DECIMAL(20,1)), 9007199254740993), (1, CAST('-100000000000000000.0' AS DECIMAL(20,1)), -9007199254740992)) t(g, d, i)";
    for ([_]usize{ 1, 4 }) |threads| {
        const whole = try runCsvOpts(alloc, &tmp, "g\n1\n", "SELECT AVG(d) AS a, AVG(d + 0) AS b, AVG(i) AS c, AVG(i + 0) AS d" ++ from, .{ .threads = threads });
        defer alloc.free(whole);
        try std.testing.expectEqualStrings("a,b,c,d\n0.25,0.25,0.5,0.5\n", whole);
        const grouped = try runCsvOpts(alloc, &tmp, "g\n1\n", "SELECT g, AVG(d + 0) AS b, AVG(i + 0) AS d" ++ from ++ " GROUP BY g", .{ .threads = threads });
        defer alloc.free(grouped);
        try std.testing.expectEqualStrings("g,b,d\n1,0.25,0.5\n", grouped);
    }
}

test "an aggregate of IF(c, x, NULL), a CASE of one arm or a FILTER is that of x over the rows c holds for, and x is not computed for the others" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var rows = std.array_list.Managed(u8).init(a);
    try rows.appendSlice("g,k,n,d,s\n");
    for (0..4_000) |i| {
        const none = i % 11 == 0;
        try rows.writer().print("{d},{s},{d},", .{ i % 3, if (i % 13 == 0) "" else ([_][]const u8{ "x", "y", "z", "" })[i % 4], i % 5 });
        if (none) try rows.appendSlice(",\n") else try rows.writer().print("{d}.{d:0>2},t{d}\n", .{ i, i % 100, i % 17 });
    }
    const over = [_][]const u8{ "SUM(d)", "COUNT(d)", "COUNT(*)", "AVG(d * 2)", "MIN(s)", "MAX(d)", "MEDIAN(d)", "COUNT(DISTINCT s)", "SUM(100 / n)", "SUM(CAST(n AS INT))" };
    const only = [_][]const u8{ "SUM(@d#)", "COUNT(@d#)", "COUNT(@1#)", "AVG(@d * 2#)", "MIN(@s#)", "MAX(@d#)", "MEDIAN(@d#)", "COUNT(DISTINCT @s#)", "SUM(@100 / n#)", "SUM(@CAST(n AS INT)#)" };
    const conds = [_][]const u8{ "k = 'x' AND n > 0", "k <> 'y' AND n <> 0", "n > 100" };
    for ([_][2][]const u8{ .{ "", "" }, .{ "g, ", " GROUP BY g ORDER BY g" } }) |by| for (conds) |c| {
        var want: ?[]const u8 = null;
        for (0..4) |form| {
            var q = std.array_list.Managed(u8).init(a);
            try q.writer().print("SELECT {s}", .{by[0]});
            for (over, only, 0..) |o, x, i| {
                if (i > 0) try q.appendSlice(", ");
                const head = try std.fmt.allocPrint(a, "{s}", .{if (form == 1) try std.fmt.allocPrint(a, "IF({s}, ", .{c}) else try std.fmt.allocPrint(a, "CASE WHEN {s} THEN ", .{c})});
                switch (form) {
                    0 => try q.appendSlice(o),
                    1, 2 => try q.appendSlice(try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, x, "@", head), "#", if (form == 1) ", NULL)" else " END")),
                    else => try q.writer().print("{s} FILTER (WHERE {s})", .{ o, c }),
                }
                try q.writer().print(" AS c{d}", .{i});
            }
            try q.appendSlice(" FROM '$IN'");
            if (form == 0) try q.writer().print(" WHERE {s}", .{c});
            try q.appendSlice(by[1]);
            errdefer std.debug.print("{s}\n", .{q.items});
            for ([_]usize{ 1, 4 }) |threads| {
                const out = try runCsvOpts(alloc, &tmp, rows.items, q.items, .{ .threads = threads });
                defer alloc.free(out);
                const got = try a.dupe(u8, out);
                if (want == null) want = got;
                if (form == 0 or by[0].len == 0 or std.mem.count(u8, want.?, "\n") == 4) try std.testing.expectEqualStrings(want.?, got);
            }
        }
    };
}

test "a median or percentile of large groups, narrowed down over the lanes' own values, is the one of the values in order" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const n = 150_000;
    var rows = try std.array_list.Managed(u8).initCapacity(a, n * 10);
    try rows.appendSlice("g,v\n");
    var of: [3]std.array_list.Managed(i64) = undefined;
    for (&of) |*l| l.* = .init(a);
    for (0..n) |i| {
        const v: i64 = @as(i64, @intCast(i * 7919 % 100_003)) - 50_000;
        const g: usize = if (i % 5 == 4) 1 else 0;
        try rows.writer().print("{d},{d}\n", .{ g, v });
        for ([_]usize{ g, 2 }) |x| try of[x].append(v);
    }
    var want: [3][]const u8 = undefined;
    for (&of, &want) |*l, *w| {
        std.sort.pdq(i64, l.items, {}, std.sort.asc(i64));
        const m = l.items.len;
        const med = @as(f64, @floatFromInt(l.items[(m - 1) / 2] + l.items[m / 2])) / 2;
        const disc = l.items[@as(usize, @intFromFloat(@ceil(0.9 * @as(f64, @floatFromInt(m))))) - 1];
        w.* = try std.fmt.allocPrint(a, "{d},{d}\n", .{ med, disc });
    }
    const cols = "MEDIAN(v) AS m, PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY v) AS p FROM '$IN'";
    const grouped = try std.fmt.allocPrint(a, "g,m,p\n0,{s}1,{s}", .{ want[0], want[1] });
    const whole = try std.fmt.allocPrint(a, "m,p\n{s}", .{want[2]});
    for ([_]usize{ 1, 4 }) |threads| {
        const got = try runCsvOpts(alloc, &tmp, rows.items, "SELECT g, " ++ cols ++ " GROUP BY g ORDER BY g", .{ .threads = threads });
        defer alloc.free(got);
        try std.testing.expectEqualStrings(grouped, got);
        const all = try runCsvOpts(alloc, &tmp, rows.items, "SELECT " ++ cols, .{ .threads = threads });
        defer alloc.free(all);
        try std.testing.expectEqualStrings(whole, all);
    }
}

test "a column of NULLs that no type is known of is a GROUP BY and a DISTINCT key beside another" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][2][]const u8{
        .{ "SELECT DISTINCT NULL AS n, x FROM (VALUES (1), (2), (2)) t(x) ORDER BY 2", "n,x\n,1\n,2\n" },
        .{ "SELECT (SELECT max(y) FROM (VALUES (1)) u(y) WHERE y > 1) AS n, x, count(*) AS c FROM (VALUES (1), (2), (2)) t(x) GROUP BY 1, 2 ORDER BY 2", "n,x,c\n,1,1\n,2,2\n" },
    }) |c| for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{c[0]});
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, threads, &.{});
        try expectFile(&tmp, "out.csv", c[1]);
    };
}

test "a column of NULLs that no type is known of is a condition that holds for no row, a key beside many others and, spilled, a sort key" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "k,i\n,1\n,2\n" });
    for ([_][2][]const u8{
        .{ "SELECT i FROM '$B/k.csv' WHERE k", "i\n" },
        .{ "SELECT i FROM '$B/k.csv' WHERE coalesce(k, k) OR i = 2", "i\n2\n" },
        .{ "SELECT x FROM (SELECT NULL AS k, x FROM (VALUES (1), (2)) t(x)) q WHERE k", "x\n" },
        .{ "SELECT a.i, b.i AS j FROM '$B/k.csv' a LEFT JOIN '$B/k.csv' b ON a.i < b.i AND b.k ORDER BY 1", "i,j\n1,\n2,\n" },
        .{ "SELECT i, count(*) AS n FROM '$B/k.csv' GROUP BY i HAVING max(k)", "i,n\n" },
        .{ "SELECT i FROM '$B/k.csv' WHERE i = 2 AND k", "i\n" },
        .{ "SELECT i, count(*) AS n FROM '$B/k.csv' GROUP BY i HAVING max(k) AND count(*) > 0", "i,n\n" },
        .{ "SELECT NULL AS k, i FROM (VALUES (1)) t(i) UNION ALL BY NAME SELECT min(NULL) AS k, i FROM (VALUES (2)) t(i) GROUP BY i UNION ALL BY NAME SELECT i FROM (VALUES (3)) t(i) ORDER BY k, i", "k,i\n,1\n,2\n,3\n" },
    }) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '$B/out.csv' REPLACE AS {s};", .{c[0]});
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, 1, &.{});
        try expectFile(&tmp, "out.csv", c[1]);
    }

    var rows = std.array_list.Managed(u8).init(alloc);
    defer rows.deinit();
    try rows.appendSlice("s\n");
    for (0..17_000) |i| try rows.writer().print("k{d}\n", .{i * 7919 % 17_000});
    try rows.appendSlice("k0\n");
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = rows.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const grouped = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' REPLACE AS SELECT count(*) AS n, count(s) AS s, count(k) AS k, max(c) AS c, sum(m) AS m FROM (SELECT k, s, length(s) AS m, count(*) AS c FROM (SELECT NULL AS k, s FROM '{s}/s.csv') q GROUP BY k, s, length(s)) q;", .{ base, base });
    defer alloc.free(grouped);
    const sorted = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' REPLACE AS SELECT NULL AS k, s FROM '{s}/s.csv' ORDER BY k, s;", .{ base, base });
    defer alloc.free(sorted);
    for ([_]usize{ 1, 4 }) |threads| {
        const got = try runScriptOpts(alloc, &tmp, grouped, .{ .threads = threads });
        defer alloc.free(got);
        try std.testing.expectEqualStrings("n,s,k,c,m\n17000,17000,0,2,90890\n", got);
        const spilled = try runScriptOpts(alloc, &tmp, sorted, .{ .threads = threads, .op_memory = 64 << 10, .spill_dir = base });
        defer alloc.free(spilled);
        try std.testing.expect(std.mem.startsWith(u8, spilled, "k,s\n,k0\n,k0\n,k1\n,k10\n,k100\n") and std.mem.endsWith(u8, spilled, ",k9998\n,k9999\n"));
    }
}
