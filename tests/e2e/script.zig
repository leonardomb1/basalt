//! End-to-end scripts: FOR EACH, PARAM and LET, IDENTIFIER, CALL, THROW, PRINT,
//! WITH scoping, EXPLAIN and what `check` accepts against what `run` executes.

const std = @import("std");
const basalt = @import("basalt");
const ast = basalt.ast;
const analyze = basalt.analyze;
const obs = basalt.obs;
const parser = basalt.sql_parser;
const Diag = basalt.env.Diag;
const isTransient = basalt.env.isTransient;
const LogConfig = basalt.env.LogConfig;
const OutcomeSink = basalt.env.OutcomeSink;
const ParamArg = basalt.env.ParamArg;
const run = basalt.runtime.run;
const runScript = @import("harness.zig").runScript;
const exec = @import("harness.zig").exec;
const runScriptOpts = @import("harness.zig").runScriptOpts;
const sortedLines = @import("harness.zig").sortedLines;
const checkAndRun = @import("harness.zig").checkAndRun;
const expectFile = @import("harness.zig").expectFile;
const expectRefusedAlike = @import("harness.zig").expectRefusedAlike;
const expectRunRefuses = @import("harness.zig").expectRunRefuses;
const PeakAlloc = @import("harness.zig").PeakAlloc;
const StderrCapture = @import("harness.zig").StderrCapture;

/// What running `script` with `opts` printed to stdout, captured into `dir`.
fn runToStdout(alloc: std.mem.Allocator, dir: std.fs.Dir, script: []const u8, opts: basalt.env.RunOptions) ![]u8 {
    var rdiag: Diag = .{};
    var out = try StderrCapture.beginFd(dir, std.posix.STDOUT_FILENO, "stdout.txt");
    const res = exec(alloc, script, opts, &rdiag);
    const printed = try out.end(alloc);
    _ = res catch |e| {
        alloc.free(printed);
        return e;
    };
    return printed;
}

test "a shown result, CTE or derived table repeats a name as SQL does; a reference to it is ambiguous; LOAD INTO refuses one, naming it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "g,x\nab,1\nAb,5\ncd,2\ncd,10\nef,3\n" });
    try tmp.dir.writeFile(.{ .sub_path = "dup.csv", .data = "a,a,b\n1,2,3\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\SELECT x AS a, g AS a, x + 1 AS a FROM '{s}/t.csv' ORDER BY x DESC LIMIT 2;
        \\SELECT SUM(x) AS s, MAX(x) AS s, COUNT(*), COUNT(*) FROM '{s}/t.csv' GROUP BY g ORDER BY g;
        \\SELECT g, g FROM '{s}/t.csv' ORDER BY 2 LIMIT 1;
        \\SELECT * FROM '{s}/dup.csv';
        \\WITH c AS (SELECT g, x AS g, x FROM '{s}/t.csv') SELECT * FROM c WHERE x > 4 ORDER BY x;
        \\SELECT b, count(*) AS n FROM (SELECT x AS a, g AS a, 1 AS b FROM '{s}/t.csv') d GROUP BY b;
    , .{ base, base, base, base, base, base });
    defer alloc.free(script);
    const printed = try runToStdout(alloc, tmp.dir, script, .{ .stdout_format = .csv, .log = .{ .quiet = true, .summary = .none } });
    defer alloc.free(printed);
    try std.testing.expectEqualStrings(
        "a,a,a\n10,cd,11\n5,Ab,6\n" ++
            "s,s,count(*),count(*)\n5,5,1,1\n1,1,1,1\n12,10,2,2\n3,3,1,1\n" ++
            "g,g\nAb,Ab\n" ++
            "a,a,b\n1,2,3\n" ++
            "g,g,x\nAb,5,5\ncd,10,10\n" ++
            "b,n\n1,5\n",
        printed,
    );

    const refuse = @import("harness.zig").expectRefusedAlike;
    try refuse(alloc, &tmp, "SELECT g FROM (SELECT g, x AS g FROM '$B/t.csv') d;", "column reference `g` is ambiguous");
    try refuse(alloc, &tmp, "WITH c AS (SELECT g, x AS g, x FROM '$B/t.csv') SELECT * FROM c WHERE g > 1;", "column reference `g` is ambiguous");
    try refuse(alloc, &tmp, "SELECT a FROM '$B/dup.csv';", "column reference `a` is ambiguous");
    try refuse(alloc, &tmp, "SELECT x FROM '$B/t.csv' WHERE x IN (SELECT a FROM (SELECT x AS a, x AS a FROM '$B/t.csv') d);", "column reference `a` is ambiguous");
    try refuse(alloc, &tmp, "SELECT * FROM '$B/t.csv' t JOIN (SELECT g, g FROM '$B/t.csv') d ON t.g = d.g;", "column reference `g` is ambiguous");
    try refuse(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM (SELECT g, g FROM '$B/t.csv') d;", "two columns are named `g`");

    const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/o.csv' AS SELECT * FROM '{s}/dup.csv';", .{ base, base });
    defer alloc.free(load);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, load, .{ .log = .{ .quiet = true } }, &rdiag));
    try std.testing.expectEqualStrings("LOAD INTO writes each column under its own name, and two columns are named `a` — alias one apart in the SELECT list", rdiag.msg);
}

test "a CSV column has one type whatever else the query does with it, a cast of it one answer, and all_varchar reads the file's text" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "h.csv", .data = "id,homes\n1,1.200\n2,520.140\n3,3\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_]struct { with: []const u8, want: []const u8 }{
        .{ .with = "", .want = "c\n1.2\n520.14\n3\n" },
        .{ .with = " WITH (all_varchar = true)", .want = "c\n1.200\n520.140\n3\n" },
    }) |k| for ([_][]const u8{
        "SELECT CAST(homes AS STRING) AS c FROM $T ORDER BY id;",
        "SELECT CAST(homes AS STRING) AS c FROM $T WHERE CAST(homes AS DOUBLE) > 1 AND homes IS NOT NULL ORDER BY id;",
        "SELECT CAST(homes AS STRING) AS c FROM (SELECT * FROM $T) s ORDER BY id;",
        "SELECT CAST(homes AS STRING) AS c FROM (SELECT id, homes FROM $T WHERE CAST(id AS INT) < 9) s ORDER BY id;",
        "WITH s AS (SELECT * FROM $T) SELECT CAST(homes AS STRING) AS c FROM s ORDER BY id;",
        "WITH s AS (SELECT id, homes FROM $T) SELECT CAST(s.homes AS STRING) AS c FROM s JOIN s t ON s.id = t.id ORDER BY s.id;",
        "CREATE VIEW v AS SELECT * FROM $T;\nSELECT CAST(homes AS STRING) AS c FROM v ORDER BY id;",
        "LET t = TABLE (SELECT * FROM $T);\nSELECT CAST(homes AS STRING) AS c FROM t ORDER BY id;",
        "SELECT CAST(homes AS STRING) AS c FROM (SELECT id, homes, count(*) AS n FROM $T GROUP BY id, homes) s ORDER BY id;",
    }) |tmpl| for ([_]usize{ 1, 4 }) |lanes| {
        errdefer std.debug.print("{s}{s}, {d} lanes\n", .{ tmpl, k.with, lanes });
        const table = try std.fmt.allocPrint(alloc, "'{s}/h.csv'{s}", .{ base, k.with });
        defer alloc.free(table);
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$T", table);
        defer alloc.free(q);
        const got = try runToStdout(alloc, tmp.dir, q, .{ .threads = lanes, .stdout_format = .csv, .log = .{ .quiet = true, .summary = .none } });
        defer alloc.free(got);
        try std.testing.expectEqualStrings(k.want, got);
    };
}

test "a CSV code or amount its sniffed type would change fails the read past the sample, naming all_varchar, which keeps it on one lane or many" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf = std.array_list.Managed(u8).init(alloc);
    defer buf.deinit();
    try buf.appendSlice("id,cep,v\n");
    for (1..3000) |i| try buf.writer().print("{d},{d},{d}.5\n", .{ i, 10000000 + i, i });
    try buf.appendSlice("3000,01310100,12345678901234567.12\n");
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = buf.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_]usize{ 1, 4 }) |lanes| {
        const opts = basalt.env.RunOptions{ .threads = lanes, .stdout_format = .csv, .log = .{ .quiet = true, .summary = .none } };
        for ([_][2][]const u8{
            .{ "cep", "'01310100' is not an INT, the type sniffed from the first 1024 rows — read the file WITH (all_varchar = true)" },
            .{ "v", "'12345678901234567.12' is not a number a FLOAT keeps every digit of, the type sniffed" },
        }) |c| {
            const q = try std.fmt.allocPrint(alloc, "SELECT CAST({s} AS STRING) AS c FROM '{s}/c.csv' WHERE id = 3000;", .{ c[0], base });
            defer alloc.free(q);
            var rdiag: Diag = .{};
            try std.testing.expectError(error.TextTypeMismatch, exec(alloc, q, opts, &rdiag));
            errdefer std.debug.print("{s}\n", .{rdiag.msg});
            try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, c[1]) != null);
        }
        const text = try std.fmt.allocPrint(alloc, "SELECT cep, CAST(v AS DECIMAL(20,2)) AS v FROM '{s}/c.csv' WITH (all_varchar = true) WHERE CAST(id AS INT) = 3000;", .{base});
        defer alloc.free(text);
        const got = try runToStdout(alloc, tmp.dir, text, opts);
        defer alloc.free(got);
        try std.testing.expectEqualStrings("cep,v\n01310100,12345678901234567.12\n", got);
    }
}

test "a bare name both sides of a join have is ambiguous in that query, wherever it is read; qualified, merged by USING, or past the query it is not" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = "id,v\n1,a\n2,b\n" });
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = "id,v\n1,x\n3,y\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\SELECT l.v, r.v FROM '{s}/l.csv' l JOIN '{s}/r.csv' r ON l.id = r.id;
        \\SELECT * FROM '{s}/l.csv' l JOIN '{s}/r.csv' r ON l.id = r.id ORDER BY v;
        \\SELECT id, l.v FROM '{s}/l.csv' l JOIN '{s}/r.csv' r USING (id);
        \\WITH j AS (SELECT * FROM '{s}/l.csv' l JOIN '{s}/r.csv' r ON l.id = r.id) SELECT v, v_r FROM j;
    , .{ base, base, base, base, base, base, base, base });
    defer alloc.free(script);
    const printed = try runToStdout(alloc, tmp.dir, script, .{ .stdout_format = .csv, .log = .{ .quiet = true, .summary = .none } });
    defer alloc.free(printed);
    try std.testing.expectEqualStrings("v,v_r\na,x\n" ++ "id,v,id_r,v_r\n1,a,1,x\n" ++ "id,v\n1,a\n" ++ "v,v_r\na,x\n", printed);

    const refuse = @import("harness.zig").expectRefusedAlike;
    const j = "FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.id = r.id";
    const cases = [_][]const u8{
        "SELECT v " ++ j ++ ";",
        "SELECT l.id " ++ j ++ " WHERE v = 'a';",
        "SELECT count(*) AS n " ++ j ++ " GROUP BY v;",
        "SELECT l.id FROM '$B/l.csv' l JOIN '$B/r.csv' r ON l.id = r.id AND v = 'a';",
        "SELECT l.id " ++ j ++ " ORDER BY v;",
        "SELECT l.id, row_number() OVER (ORDER BY v) AS rn " ++ j ++ ";",
        "SELECT v FROM '$B/l.csv' l LEFT JOIN '$B/r.csv' r ON l.id = r.id;",
        "SELECT v FROM '$B/l.csv' l JOIN '$B/r.csv' r USING (id);",
        "WITH c AS (SELECT v " ++ j ++ ") SELECT * FROM c;",
    };
    for (cases) |c| try refuse(alloc, &tmp, c, "column reference `v` is ambiguous");
}

test "EXPLAIN mid-script explains that query without running it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,status\n1,paid\n2,pending\n" });

    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const ran_path = try std.fs.path.join(alloc, &.{ base, "ran.csv" });
    defer alloc.free(ran_path);
    const never_path = try std.fs.path.join(alloc, &.{ base, "never.csv" });
    defer alloc.free(never_path);

    const script = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{s}' AS SELECT id FROM '{s}';
        \\EXPLAIN LOAD INTO '{s}' AS
        \\WITH paid AS (SELECT id FROM '{s}' WHERE status = 'paid')
        \\SELECT id FROM paid;
    , .{ ran_path, in_path, never_path, in_path });
    defer alloc.free(script);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    try std.testing.expectEqual(ast.ExplainMode.none, prog.explain);

    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = run(alloc, prog, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const plan = try cap.end(alloc);
    defer alloc.free(plan);
    _ = try res;
    const write_line = try std.fmt.allocPrint(alloc, "Sink: csv {s}", .{never_path});
    defer alloc.free(write_line);
    const scan_line = try std.fmt.allocPrint(alloc, "scan (#4)  csv {s} (via binding paid)", .{in_path});
    defer alloc.free(scan_line);
    try std.testing.expect(std.mem.startsWith(u8, plan, "Summary\n"));
    try std.testing.expect(std.mem.indexOf(u8, plan, write_line) != null);
    try std.testing.expect(std.mem.indexOf(u8, plan, "filter (#") != null);
    try std.testing.expect(std.mem.indexOf(u8, plan, scan_line) != null);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, plan, "scan (#"));

    const ran = try tmp.dir.readFileAlloc(alloc, "ran.csv", 1 << 20);
    defer alloc.free(ran);
    try std.testing.expectEqualStrings("id\n1\n2\n", ran);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("never.csv", .{}));
}

test "EXPLAIN ANALYZE CALL runs the function's statements moving no data, and the next CALL writes again" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\CREATE FUNCTION copy_to(name) AS BEGIN
        \\  LOAD INTO IDENTIFIER('{s}/' || $name || '.csv') AS SELECT * FROM '{s}/in.csv';
        \\END;
        \\EXPLAIN ANALYZE CALL copy_to('never');
        \\CALL copy_to('kept');
    , .{ base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const prof = try cap.end(alloc);
    defer alloc.free(prof);
    _ = try res;
    errdefer std.debug.print("{s}\n", .{prof});
    try std.testing.expect(std.mem.indexOf(u8, prof, "/never.csv, would write 2 rows, ") != null);
    try std.testing.expect(std.mem.indexOf(u8, prof, " before encoding\n") != null);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("never.csv", .{}));
    try tmp.dir.access("kept.csv", .{});

    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try std.testing.expectError(error.ParseFailed, parser.parseSource(ar.allocator(), "PRINT 1;\nEXPLAIN CALL f();", &pd));
    try std.testing.expect(std.mem.indexOf(u8, pd.msg, "EXPLAIN CALL needs ANALYZE") != null);
}

test "EXPLAIN ANALYZE FOR EACH and EXPLAIN ANALYZE CASE after other statements explain their bodies, moving no data" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\na\nb\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\LET n = 1;
        \\EXPLAIN ANALYZE FOR EACH ROW OF (SELECT name FROM '{s}/names.csv') AS (name)
        \\  LOAD INTO IDENTIFIER('{s}/never_' || $name || '.csv') AS SELECT * FROM '{s}/in.csv';
        \\END FOR;
        \\EXPLAIN ANALYZE CASE WHEN $n = 1 THEN LOAD INTO '{s}/never_case.csv' AS SELECT * FROM '{s}/in.csv'; END CASE;
        \\LOAD INTO '{s}/kept.csv' AS SELECT * FROM '{s}/in.csv';
    , .{ base, base, base, base, base, base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const prof = try cap.end(alloc);
    defer alloc.free(prof);
    _ = try res;
    errdefer std.debug.print("{s}\n", .{prof});
    for ([_][]const u8{ "FOR EACH discovery (actuals)", "FOR EACH 2 rows of 2 share this plan, its figures summed over them: name=a; name=b", "would write 4 rows", "CASE: arm 1 of 1", "would write 2 rows" }) |want|
        try std.testing.expect(std.mem.indexOf(u8, prof, want) != null);
    for ([_][]const u8{ "never_a.csv", "never_b.csv", "never_case.csv" }) |f| try std.testing.expectError(error.FileNotFound, tmp.dir.access(f, .{}));
    try tmp.dir.access("kept.csv", .{});

    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try std.testing.expectError(error.ParseFailed, parser.parseSource(ar.allocator(), "PRINT 1;\nEXPLAIN FOR EACH ROW OF (SELECT 1 AS x) AS (x) PRINT $x; END FOR;", &pd));
    try std.testing.expect(std.mem.indexOf(u8, pd.msg, "EXPLAIN FOR EACH needs ANALYZE") != null);
}

/// `text` with every figure that is a time cut out, so two runs' reports compare.
fn withoutTimes(a: std.mem.Allocator, text: []const u8) ![]const u8 {
    var out = std.array_list.Managed(u8).init(a);
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |ln| {
        if (std.mem.indexOf(u8, ln, "time:") != null or std.mem.indexOf(u8, ln, "Wall time") != null or
            std.mem.indexOf(u8, ln, "us (") != null or std.mem.indexOf(u8, ln, "ms (") != null or
            std.mem.indexOf(u8, ln, "ns (") != null or std.mem.indexOf(u8, ln, "plan and open") != null or
            std.mem.indexOf(u8, ln, "Top operators") != null) continue;
        try out.appendSlice(ln);
        try out.append('\n');
    }
    return out.items;
}

test "an explained loop prints one report per plan, rows grouped in order, the same in a PARALLEL loop at -j 4" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n3\n" });
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\na\nb\nc\nd\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var got: [2][]const u8 = undefined;
    for ([_][]const u8{ "", " PARALLEL" }, [_]usize{ 1, 4 }, &got) |par, threads, *g| {
        const script = try std.fmt.allocPrint(a,
            \\LET n = 1;
            \\EXPLAIN ANALYZE FOR EACH ROW OF (SELECT name FROM '{s}/names.csv') AS (name){s}
            \\  LOAD INTO IDENTIFIER('{s}/never_' || $name || '.csv') AS SELECT * FROM '{s}/in.csv' WHERE CAST(id AS STRING) <> $name;
            \\  CASE WHEN $name = 'c' THEN LOAD INTO '{s}/never_c2.csv' AS SELECT id FROM '{s}/in.csv'; END CASE;
            \\END FOR;
        , .{ base, par, base, base, base, base });
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        g.* = try withoutTimes(a, prof);
    }
    errdefer std.debug.print("{s}\n----\n{s}\n", .{ got[0], got[1] });
    try std.testing.expectEqualStrings(got[0], got[1]);
    const r = got[0];
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, r, "FOR EACH 4 rows of 4 share this plan, its figures summed over them: name=a; name=b; name=c; name=d"));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, r, "FOR EACH row 3 of 4: name=c"));
    try std.testing.expect(std.mem.indexOf(u8, r, "would write 12 rows") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "never_a.csv (the first row's; 3 of 4 write elsewhere), would write 12 rows") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "3 of 4 rows differ here") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "CASE: arm") == null);
    for ([_][]const u8{ "never_a.csv", "never_c.csv", "never_c2.csv" }) |f| try std.testing.expectError(error.FileNotFound, tmp.dir.access(f, .{}));
}

test "a lane join whose build side passes --op-memory is partitioned to disk and joined on the lanes, as in memory, for inner, left, semi and anti joins, under an aggregate or writing its rows, the same at every -j" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var build = std.array_list.Managed(u8).init(alloc);
    defer build.deinit();
    try build.appendSlice("k,v\n");
    for (0..120_000) |j| {
        if (j % 101 == 9) {
            try build.writer().print(",{d}\n", .{j % 1000});
        } else try build.writer().print("{d},{d}\n", .{ j % 60_000, j % 1000 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = build.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    {
        var ar = std.heap.ArenaAllocator.init(alloc);
        defer ar.deinit();
        const a = ar.allocator();
        const T = basalt.types.Type;
        const schema = basalt.types.Schema{ .fields = &.{
            .{ .name = "i", .ty = T.init(.int).asNullable() },
            .{ .name = "k", .ty = T.init(.int).asNullable() },
            .{ .name = "x", .ty = T.init(.int).asNullable() },
            .{ .name = "g", .ty = T.init(.int).asNullable() },
        } };
        var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), schema, .snappy, .truncate);
        w.group_rows = 5000;
        var cols: [4]basalt.column.Builder = undefined;
        for (&cols, schema.fields) |*c, f| c.* = basalt.column.Builder.init(a, f.ty);
        for (0..300_000) |i| {
            try cols[0].append(.{ .int = @intCast(i) });
            try cols[1].append(if (i % 97 == 5) .null else .{ .int = @intCast((i * 7) % 80_000) });
            try cols[2].append(.{ .int = @intCast(i % 100) });
            try cols[3].append(.{ .int = @intCast(i % 7) });
        }
        var done: [4]basalt.column.Column = undefined;
        for (&done, &cols) |*d, *c| d.* = try c.finish();
        try w.writeBatch(a, .{ .schema = &schema, .columns = &done, .len = 300_000 });
        try w.close();
    }
    const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/b.parquet' AS SELECT * FROM '{s}/b.csv';", .{ base, base });
    defer alloc.free(load);
    var ldiag: Diag = .{};
    _ = try exec(alloc, load, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &ldiag);

    const queries = [_][]const u8{
        "SELECT count(*) AS n, sum(b.v) AS sv, sum(p.x) AS sx FROM '$B/p.parquet' p JOIN '$B/b.parquet' b ON p.k = b.k",
        "SELECT count(*) AS n, count(b.v) AS m, sum(b.v) AS sv FROM '$B/p.parquet' p LEFT JOIN '$B/b.parquet' b ON p.k = b.k",
        "SELECT count(*) AS n, sum(p.x) AS sx FROM '$B/p.parquet' p WHERE p.k IN (SELECT k FROM '$B/b.parquet')",
        "SELECT count(*) AS n, sum(p.x) AS sx FROM '$B/p.parquet' p WHERE NOT EXISTS (SELECT 1 FROM '$B/b.parquet' b WHERE b.k = p.k)",
        "SELECT count(*) AS n, sum(b.v) AS sv FROM '$B/p.parquet' p JOIN '$B/b.parquet' b ON p.k = b.k AND b.v > p.x * 5",
        "SELECT p.g, count(*) AS n, sum(b.v) AS sv FROM '$B/p.parquet' p JOIN '$B/b.parquet' b ON p.k = b.k GROUP BY p.g ORDER BY p.g",
    };
    for (queries, 0..) |tmpl, qi| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        const want = try runScriptOpts(alloc, &tmp, script, .{ .threads = 1 });
        defer alloc.free(want);
        errdefer std.debug.print("query {d}\n", .{qi});
        for ([_]usize{ 4 << 20, 1 }) |budget| {
            const got = try runScriptOpts(alloc, &tmp, script, .{ .threads = 4, .op_memory = budget, .spill_dir = spill_dir });
            defer alloc.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    const fq = try std.mem.replaceOwned(u8, alloc, "SELECT p.g, sum(CAST(b.v AS DOUBLE) / 7) AS f, sum(CAST(p.x AS DOUBLE) / 3) AS h FROM '$B/p.parquet' p JOIN '$B/b.parquet' b ON p.k = b.k GROUP BY p.g ORDER BY p.g", "$B", base);
    defer alloc.free(fq);
    const fscript = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, fq });
    defer alloc.free(fscript);
    const two = try runScriptOpts(alloc, &tmp, fscript, .{ .threads = 2, .op_memory = 4 << 20, .spill_dir = spill_dir });
    defer alloc.free(two);
    const three = try runScriptOpts(alloc, &tmp, fscript, .{ .threads = 3, .op_memory = 4 << 20, .spill_dir = spill_dir });
    defer alloc.free(three);
    try std.testing.expectEqualStrings(two, three);

    const row_queries = [_][]const u8{
        "SELECT p.i, b.v FROM '$B/p.parquet' p JOIN '$B/b.parquet' b ON p.k = b.k",
        "SELECT p.i, p.k, b.v FROM '$B/p.parquet' p LEFT JOIN '$B/b.parquet' b ON p.k = b.k",
        "SELECT p.i FROM '$B/p.parquet' p WHERE NOT EXISTS (SELECT 1 FROM '$B/b.parquet' b WHERE b.k = p.k)",
    };
    for (row_queries, 0..) |tmpl, qi| {
        const rq = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(rq);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, rq });
        defer alloc.free(script);
        const want = try runScriptOpts(alloc, &tmp, script, .{ .threads = 1 });
        defer alloc.free(want);
        const want_lines = try sortedLines(alloc, want);
        defer alloc.free(want_lines);
        errdefer std.debug.print("row query {d}\n", .{qi});
        const on_two = try runScriptOpts(alloc, &tmp, script, .{ .threads = 2, .op_memory = 4 << 20, .spill_dir = spill_dir });
        defer alloc.free(on_two);
        const on_three = try runScriptOpts(alloc, &tmp, script, .{ .threads = 3, .op_memory = 4 << 20, .spill_dir = spill_dir });
        defer alloc.free(on_three);
        try std.testing.expectEqualStrings(on_two, on_three);
        const got_lines = try sortedLines(alloc, on_two);
        defer alloc.free(got_lines);
        try std.testing.expectEqual(want_lines.len, got_lines.len);
        for (want_lines, got_lines) |w, g| try std.testing.expectEqualStrings(w, g);
    }
    {
        const rq = try std.mem.replaceOwned(u8, alloc, row_queries[0], "$B", base);
        defer alloc.free(rq);
        const rexplain = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, rq });
        defer alloc.free(rexplain);
        var mdiag: Diag = .{};
        var mcap = try StderrCapture.begin(tmp.dir);
        const mres = exec(alloc, rexplain, .{ .threads = 4, .op_memory = 4 << 20, .spill_dir = spill_dir, .log = .{ .quiet = true, .summary = .none } }, &mdiag);
        const mprof = try mcap.end(alloc);
        defer alloc.free(mprof);
        _ = try mres;
        errdefer std.debug.print("{s}\n", .{mprof});
        try std.testing.expect(std.mem.indexOf(u8, mprof, "parallel map+join") != null);
        try std.testing.expect(std.mem.indexOf(u8, mprof, "Spilled to disk") != null);
    }

    const q = try std.mem.replaceOwned(u8, alloc, queries[0], "$B", base);
    defer alloc.free(q);
    const explain = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
    defer alloc.free(explain);
    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, explain, .{ .threads = 4, .op_memory = 4 << 20, .spill_dir = spill_dir, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const prof = try cap.end(alloc);
    defer alloc.free(prof);
    _ = try res;
    errdefer std.debug.print("{s}\n", .{prof});
    try std.testing.expect(std.mem.indexOf(u8, prof, "parallel aggregate over joins") != null);
    try std.testing.expect(std.mem.indexOf(u8, prof, "Spilled to disk") != null);

    var dir = try tmp.dir.openDir("spill", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    try std.testing.expect((try it.next()) == null);
}

test "EXPLAIN ANALYZE names a global aggregate past --op-memory partitioned by its distinct values, AVG and a float SUM beside them, and DISTINCTs over two columns keep the serial plan" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("i,s\n");
    for (0..250_000) |i| try csv.writer().print("{d},s{d}\n", .{ i, (i * 31) % 200_000 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/in.parquet' AS SELECT * FROM '{s}/in.csv';", .{ base, base });
    defer alloc.free(load);
    var ldiag: Diag = .{};
    _ = try exec(alloc, load, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &ldiag);
    for ([_]struct { aggs: []const u8, path: []const u8 }{
        .{ .aggs = "count(*) AS n, count(DISTINCT s) AS d", .path = "Path: parquet parallel aggregate partitioned to disk by its distinct values" },
        .{ .aggs = "count(DISTINCT s) AS d, avg(i) AS a, sum(CAST(i AS DOUBLE)) AS f", .path = "Path: parquet parallel aggregate partitioned to disk by its distinct values" },
        .{ .aggs = "count(DISTINCT s) AS d, count(DISTINCT i) AS e", .path = "Path: serial" },
    }) |c| {
        const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS SELECT {s} FROM '{s}/in.parquet';", .{ base, c.aggs, base });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = 4, .op_memory = 1, .spill_dir = spill_dir, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, c.path) != null);
    }
}

test "a lane aggregate over many row groups counts only the partials it still holds against --op-memory, and stays in memory" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("i,k,v\n");
    for (0..2_400_000) |i| try input.writer().print("{d},{d},{d}\n", .{ i, i % 50_000, i % 7 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const load = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/in.parquet' AS SELECT * FROM '{s}/in.csv';", .{ base, base });
    defer alloc.free(load);
    var ldiag: Diag = .{};
    _ = try exec(alloc, load, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &ldiag);

    const q = "SELECT k, count(*) AS c, sum(CAST(v AS DOUBLE)) AS s FROM '{s}/in.parquet' GROUP BY k ORDER BY k";
    const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/lanes.csv' AS " ++ q ++ ";", .{ base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{ .threads = 4, .op_memory = 192 << 20, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const prof = try cap.end(alloc);
    defer alloc.free(prof);
    _ = try res;
    errdefer std.debug.print("{s}\n", .{prof});
    try std.testing.expect(std.mem.indexOf(u8, prof, "Path: parquet parallel aggregate, ") != null);
    try std.testing.expect(std.mem.indexOf(u8, prof, "partitioned to disk") == null);

    const serial = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/serial.csv' AS " ++ q ++ ";", .{ base, base });
    defer alloc.free(serial);
    const lanes = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/lanes.csv' AS " ++ q ++ ";", .{ base, base });
    defer alloc.free(lanes);
    var sdiag: Diag = .{};
    _ = try exec(alloc, serial, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &sdiag);
    _ = try exec(alloc, lanes, .{ .threads = 4, .op_memory = 192 << 20, .log = .{ .quiet = true, .summary = .none } }, &sdiag);
    const a = try tmp.dir.readFileAlloc(alloc, "serial.csv", 1 << 24);
    defer alloc.free(a);
    const b = try tmp.dir.readFileAlloc(alloc, "lanes.csv", 1 << 24);
    defer alloc.free(b);
    try std.testing.expectEqualStrings(a, b);
}

test "EXPLAIN ANALYZE on lanes names the path, the in-memory or build-side scan, and the load's sink" {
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

    const cases = [_]struct { q: []const u8, rows: []const u8, path: []const u8, scan: []const u8 }{
        .{
            .q = "WITH t AS (SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g) SELECT g, s FROM t ORDER BY g",
            .rows = "Rows read: 6.0K (6000)   Rows out: 5   Path: t read into memory first (csv parallel aggregate, ",
            .path = "), then serial\n",
            .scan = "  t, in memory\n",
        },
        .{
            .q = "SELECT id, SUM(v) OVER (PARTITION BY g) AS s FROM '$B/in.csv'",
            .rows = "Rows read: 6.0K (6000)   Rows out: 6.0K (6000)   Path: csv parallel window, ",
            .path = " buckets\n",
            .scan = "  the lanes' partial results, merged\n",
        },
        .{
            .q = "SELECT t.id, k.label FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g",
            .rows = "Rows read: 6.0K (6003)   Rows out: 3.6K (3600)   Path: csv parallel map+join, ",
            .path = " chunks\n",
            .scan = "<build> scan (#4)  csv ",
        },
    };
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "g,label\na,A\nb,B\nc,C\n" });
    const sink_line = try std.fmt.allocPrint(alloc, "  Sink: csv {s}/never.csv, would write ", .{base});
    defer alloc.free(sink_line);
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = 4, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.startsWith(u8, prof, "Summary\n"));
        const at = std.mem.indexOf(u8, prof, c.rows) orelse return error.TestUnexpectedResult;
        try std.testing.expect(std.mem.indexOf(u8, prof[at..], c.path) != null);
        try std.testing.expect(std.mem.indexOf(u8, prof, sink_line) != null);
        try std.testing.expect(std.mem.indexOf(u8, prof, c.scan) != null);
        try std.testing.expectError(error.FileNotFound, tmp.dir.access("never.csv", .{}));
    }
}

test "one lane over a Parquet file takes the lanes' path for an aggregate, a map, a join, a sort and a top-N, and the serial one for a window, a DISTINCT and a LIMIT, which only spread or count rows for lanes that are not there" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.parquet", .data = basalt.fixtures.rg2_parquet });
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "did\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const lanes = "Path: parquet parallel";
    const cases = [_]struct { q: []const u8, path: []const u8 }{
        .{ .q = "SELECT id % 2 AS k, COUNT(*) AS n FROM '$B/in.parquet' GROUP BY id % 2", .path = lanes },
        .{ .q = "SELECT id FROM '$B/in.parquet' WHERE id > 1", .path = lanes },
        .{ .q = "SELECT id FROM '$B/in.parquet' JOIN '$B/d.csv' ON id = did", .path = lanes },
        .{ .q = "SELECT id FROM '$B/in.parquet' ORDER BY id DESC", .path = lanes },
        .{ .q = "SELECT id FROM '$B/in.parquet' ORDER BY id DESC LIMIT 2", .path = lanes },
        .{ .q = "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS r FROM '$B/in.parquet'", .path = "Path: serial" },
        .{ .q = "SELECT DISTINCT id FROM '$B/in.parquet'", .path = "Path: serial" },
        .{ .q = "SELECT id FROM '$B/in.parquet' WHERE id > 1 LIMIT 2", .path = "Path: serial" },
    };
    for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n{s}\n", .{ c.q, prof });
        try std.testing.expect(std.mem.indexOf(u8, prof, c.path) != null);
    }
}

test "runtime filters: chains of joins over CSV, star and snowflake, give the same rows, in the same order, with them and without, serial and on lanes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var fact = std.array_list.Managed(u8).init(alloc);
    defer fact.deinit();
    try fact.appendSlice("id,a,b,v\n");
    for (0..20000) |i| try fact.writer().print("{d},{d},{d},{d}\n", .{ i, i % 50, i % 37, i % 10 });
    try tmp.dir.writeFile(.{ .sub_path = "fact.csv", .data = fact.items });
    var dim = std.array_list.Managed(u8).init(alloc);
    defer dim.deinit();
    try dim.appendSlice("a,an,c\n");
    for (0..40) |i| try dim.writer().print("{d},n{d},{d}\n", .{ i, i, i % 7 });
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = dim.items });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "b,bn\n1,one\n5,five\n" });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "c,cn\n2,two\n5,five\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const queries = [_][]const u8{
        "SELECT f.id, x.an, y.bn FROM '$B/fact.csv' f JOIN '$B/a.csv' x ON x.a = f.a$OFF JOIN '$B/b.csv' y ON y.b = f.b$OFF",
        "SELECT y.bn, count(*) AS n, sum(f.v) AS s FROM '$B/fact.csv' f JOIN '$B/a.csv' x ON x.a = f.a$OFF JOIN '$B/b.csv' y ON y.b = f.b$OFF GROUP BY y.bn ORDER BY y.bn",
        "SELECT f.id, x.an, z.cn FROM '$B/fact.csv' f JOIN '$B/a.csv' x ON x.a = f.a$OFF JOIN '$B/c.csv' z ON z.c = x.c$OFF",
        "SELECT z.cn, count(*) AS n, sum(f.v) AS s FROM '$B/fact.csv' f JOIN '$B/a.csv' x ON x.a = f.a$OFF JOIN '$B/c.csv' z ON z.c = x.c$OFF GROUP BY z.cn ORDER BY z.cn",
        "SELECT f.id, y.bn, x.an FROM '$B/fact.csv' f JOIN '$B/b.csv' y ON y.b = f.b$OFF JOIN '$B/a.csv' x ON x.a = f.a$OFF JOIN '$B/a.csv' w ON w.a = f.a % 45$OFF",
        "SELECT x.an, count(*) AS n, sum(f.v) AS s FROM '$B/fact.csv' f JOIN '$B/a.csv' w ON w.a = f.a % 45$OFF JOIN '$B/a.csv' x ON x.a = f.a$OFF JOIN '$B/b.csv' y ON y.b = f.b$OFF GROUP BY x.an ORDER BY x.an",
    };
    for (queries) |tmpl| {
        var outs: [4][]u8 = undefined;
        var n: usize = 0;
        defer for (outs[0..n]) |o| alloc.free(o);
        for ([_]usize{ 1, 4 }) |threads| for ([_][]const u8{ "", " WITH (runtime_filter = false)" }) |off| {
            const q0 = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
            defer alloc.free(q0);
            const q = try std.mem.replaceOwned(u8, alloc, q0, "$OFF", off);
            defer alloc.free(q);
            const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
            defer alloc.free(script);
            var rdiag: Diag = .{};
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
            outs[n] = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
            n += 1;
        };
        try std.testing.expect(std.mem.count(u8, outs[0], "\n") > 1);
        for (outs[1..]) |o| try std.testing.expectEqualStrings(outs[0], o);
    }

    for ([_]struct { q: usize, threads: usize, want: []const u8 }{
        .{ .q = 1, .threads = 1, .want = "<probe> runtime filter (#" },
        .{ .q = 3, .threads = 1, .want = "<build> runtime filter (#" },
        .{ .q = 3, .threads = 4, .want = "<build> runtime filter (#" },
    }) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, queries[c.q], "$B", base);
        defer alloc.free(q);
        const plain = try std.mem.replaceOwned(u8, alloc, q, "$OFF", "");
        defer alloc.free(plain);
        const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, plain });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = c.threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, c.want) != null);
        try std.testing.expect(std.mem.indexOf(u8, prof, "for the join with ") != null);
    }
}

test "a last join turned around on lanes, the joins before it held in memory first, gives the serial rows, and past its cap runs as planned; a middle one turns unless a join after it that drops rows keys on the ones held" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var c = std.array_list.Managed(u8).init(alloc);
    defer c.deinit();
    try c.appendSlice("ck,seg\n");
    for (0..3000) |i| try c.writer().print("{d},{c}\n", .{ i, "ABCDE"[i % 5] });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = c.items });
    var o = std.array_list.Managed(u8).init(alloc);
    defer o.deinit();
    try o.appendSlice("ok,ck,d,pri\n");
    for (0..120000) |i| try o.writer().print("{d},{d},{d},{d}\n", .{ i, (i * 7) % 3000, i % 40, i % 3 });
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = o.items });
    var l = std.array_list.Managed(u8).init(alloc);
    defer l.deinit();
    try l.appendSlice("lk,price,ship\n");
    for (0..400000) |i| try l.writer().print("{d},{d},{d}\n", .{ (i * 13) % 150000, i % 1000, i % 50 });
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = l.items });
    var sh = std.array_list.Managed(u8).init(alloc);
    defer sh.deinit();
    try sh.appendSlice("ship,mode\n");
    for (0..50) |i| try sh.writer().print("{d},{c}\n", .{ i, "XYZ"[i % 3] });
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = sh.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const queries = [_][]const u8{
        "SELECT l.lk, sum(l.price) AS rev, o.d, o.pri FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck JOIN '$B/l.csv' l ON l.lk = o.ok WHERE c.seg = 'B' AND o.d < 20 AND l.ship > 10 GROUP BY l.lk, o.d, o.pri ORDER BY rev DESC, l.lk LIMIT 50",
        "SELECT o.pri, count(*) AS n, count(l.lk) AS m, sum(l.price) AS rev FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck LEFT JOIN '$B/l.csv' l ON l.lk = o.ok WHERE c.seg = 'C' GROUP BY o.pri ORDER BY o.pri",
        "SELECT o.pri, count(*) AS n, sum(l.price) AS rev FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck JOIN '$B/l.csv' l ON l.lk = o.ok GROUP BY o.pri ORDER BY o.pri",
        "SELECT s.mode, count(*) AS n, sum(l.price) AS rev FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck JOIN '$B/l.csv' l ON l.lk = o.ok JOIN '$B/s.csv' s ON s.ship = l.ship WHERE c.seg = 'B' AND o.d < 20 GROUP BY s.mode ORDER BY s.mode",
        "SELECT o.pri, count(*) AS n, sum(l.price) AS rev FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck JOIN '$B/l.csv' l ON l.lk = o.ok JOIN '$B/s.csv' s ON s.ship = o.d WHERE c.seg = 'B' AND o.d < 20 AND s.mode = 'X' GROUP BY o.pri ORDER BY o.pri",
        "SELECT s.mode, count(*) AS n, sum(l.price) AS rev FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck JOIN '$B/l.csv' l ON lk = ok JOIN '$B/s.csv' s ON s.ship = o.d WHERE c.seg = 'B' AND o.d < 20 GROUP BY s.mode ORDER BY s.mode",
    };
    for (queries) |tmpl| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var outs: [2][]u8 = undefined;
        var n: usize = 0;
        defer for (outs[0..n]) |x| alloc.free(x);
        for ([_]usize{ 1, 4 }) |threads| {
            var rdiag: Diag = .{};
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
            outs[n] = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
            n += 1;
        }
        try std.testing.expect(std.mem.count(u8, outs[0], "\n") > 2);
        try std.testing.expectEqualStrings(outs[0], outs[1]);
    }

    for ([_]struct { q: usize, flips: bool }{ .{ .q = 0, .flips = true }, .{ .q = 1, .flips = true }, .{ .q = 2, .flips = false }, .{ .q = 3, .flips = true }, .{ .q = 4, .flips = false }, .{ .q = 5, .flips = true } }) |cs| {
        const q = try std.mem.replaceOwned(u8, alloc, queries[cs.q], "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = 4, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expectEqual(cs.flips, std.mem.indexOf(u8, prof, "the joins before `l`") != null);
    }
}

test "set operations and a large CTE run into memory first, their rows broken on lanes over memory, give the serial rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var o = std.array_list.Managed(u8).init(alloc);
    defer o.deinit();
    try o.appendSlice("ok,ck,pri,st,price\n");
    for (0..150000) |i| try o.writer().print("{d},{d},{c},{c},{d}\n", .{ i, (i * 7) % 20000, "12345"[i % 5], "FOP"[(i / 3) % 3], (i * 37) % 100000 });
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = o.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const Case = struct { q: []const u8, says: []const u8 };
    const cases = [_]Case{
        .{ .q = "SELECT count(*) AS n, sum(ck) AS s FROM (SELECT ck FROM '$B/o.csv' WHERE pri = '1' INTERSECT SELECT ck FROM '$B/o.csv' WHERE st = 'P') t", .says = "the union read into memory first (its branches each on its own path), then memory parallel aggregate" },
        .{ .q = "SELECT count(*) AS n, sum(ck) AS s FROM (SELECT ck, pri FROM '$B/o.csv' WHERE price > 1000 EXCEPT SELECT ck, pri FROM '$B/o.csv' WHERE st = 'F') t", .says = "then memory parallel aggregate" },
        .{ .q = "SELECT count(*) AS n FROM (SELECT ck FROM '$B/o.csv' WHERE pri = '2' UNION SELECT ck FROM '$B/o.csv' WHERE st = 'O') t", .says = "then memory parallel" },
        .{ .q = "SELECT pri, count(*) AS n, sum(price) AS p FROM (SELECT pri, price FROM '$B/o.csv' WHERE price > 50000 UNION ALL SELECT pri, price FROM '$B/o.csv' WHERE st = 'P') t GROUP BY pri ORDER BY pri", .says = "then memory parallel aggregate" },
        .{ .q = "WITH s AS (SELECT ck, pri, sum(price) AS t FROM '$B/o.csv' GROUP BY ck, pri) SELECT pri, ck, rank() OVER (PARTITION BY pri ORDER BY t DESC, ck) AS r FROM s ORDER BY r, pri LIMIT 20", .says = "s read into memory first" },
    };
    for (cases) |cs| {
        const q = try std.mem.replaceOwned(u8, alloc, cs.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var outs: [2][]u8 = undefined;
        var n: usize = 0;
        defer for (outs[0..n]) |x| alloc.free(x);
        for ([_]usize{ 1, 4 }) |threads| {
            var rdiag: Diag = .{};
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
            outs[n] = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
            n += 1;
        }
        try std.testing.expect(std.mem.count(u8, outs[0], "\n") >= 2);
        try std.testing.expectEqualStrings(outs[0], outs[1]);

        const explain = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
        defer alloc.free(explain);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, explain, .{ .threads = 4, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, cs.says) != null);
    }
}

test "EXISTS and NOT EXISTS after joins that leave few rows read their files for the held keys, and a chain of joins into a file runs on lanes, each giving the serial rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var c = std.array_list.Managed(u8).init(alloc);
    defer c.deinit();
    try c.appendSlice("ck,seg\n");
    for (0..3000) |i| try c.writer().print("{d},{c}\n", .{ i, "ABCDE"[i % 5] });
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = c.items });
    var o = std.array_list.Managed(u8).init(alloc);
    defer o.deinit();
    try o.appendSlice("ok,ck,d\n");
    for (0..120000) |i| try o.writer().print("{d},{d},{d}\n", .{ i, (i * 7) % 3000, i % 40 });
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = o.items });
    var l = std.array_list.Managed(u8).init(alloc);
    defer l.deinit();
    try l.appendSlice("lk,price,ship\n");
    for (0..400000) |i| try l.writer().print("{d},{d},{d}\n", .{ (i * 13) % 150000, i % 1000, i % 50 });
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = l.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const Case = struct { q: []const u8, says: []const u8 };
    const cases = [_]Case{
        .{
            .q = "SELECT c.seg, o.d, count(*) AS n FROM '$B/c.csv' c JOIN '$B/o.csv' o ON o.ck = c.ck WHERE c.seg = 'B' AND EXISTS (SELECT 1 FROM '$B/l.csv' l WHERE l.lk = o.ok AND l.ship > 40) AND NOT EXISTS (SELECT 1 FROM '$B/l.csv' l2 WHERE l2.lk = o.ok AND l2.price < 5) GROUP BY c.seg, o.d ORDER BY o.d",
            .says = "their build sides read for the held keys",
        },
        .{
            .q = "SELECT l.lk, l.price, o.d, c.seg FROM '$B/l.csv' l JOIN '$B/o.csv' o ON o.ok = l.lk JOIN '$B/c.csv' c ON c.ck = o.ck WHERE l.ship = 3",
            .says = "csv parallel map+join",
        },
    };
    for (cases) |cs| {
        const q = try std.mem.replaceOwned(u8, alloc, cs.q, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var outs: [2][]u8 = undefined;
        var n: usize = 0;
        defer for (outs[0..n]) |x| alloc.free(x);
        for ([_]usize{ 1, 4 }) |threads| {
            var rdiag: Diag = .{};
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
            outs[n] = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
            n += 1;
        }
        try std.testing.expect(std.mem.count(u8, outs[0], "\n") > 2);
        try std.testing.expectEqualStrings(outs[0], outs[1]);

        const explain = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
        defer alloc.free(explain);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, explain, .{ .threads = 4, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, cs.says) != null);
    }
}

test "a first join whose filtered head leaves few rows indexes those rows on lanes, gives the serial rows, and an unselective filter runs as planned" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var o = std.array_list.Managed(u8).init(alloc);
    defer o.deinit();
    try o.appendSlice("ok,pri,note\n");
    for (0..300000) |i| try o.writer().print("{d},{d},note-{d:0>12}\n", .{ i, i % 7, i });
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = o.items });
    var l = std.array_list.Managed(u8).init(alloc);
    defer l.deinit();
    try l.appendSlice("lk,price,ship\n");
    for (0..600000) |i| try l.writer().print("{d},{d},{d}\n", .{ (i * 13) % 320000, i % 1000, i % 50 });
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = l.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const queries = [_][]const u8{
        "SELECT o.pri, count(*) AS n, sum(l.price) AS rev FROM '$B/l.csv' l JOIN '$B/o.csv' o ON l.lk = o.ok WHERE l.ship = 7 GROUP BY o.pri ORDER BY o.pri",
        "SELECT o.pri, count(*) AS n, count(o.ok) AS m, sum(l.price) AS rev FROM '$B/l.csv' l LEFT JOIN '$B/o.csv' o ON l.lk = o.ok WHERE l.ship < 2 GROUP BY o.pri ORDER BY o.pri",
        "SELECT o.pri, count(*) AS n, sum(l.price) AS rev FROM '$B/l.csv' l JOIN '$B/o.csv' o ON l.lk = o.ok WHERE l.ship > 1 GROUP BY o.pri ORDER BY o.pri",
    };
    for (queries) |tmpl| {
        const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var outs: [2][]u8 = undefined;
        var n: usize = 0;
        defer for (outs[0..n]) |x| alloc.free(x);
        for ([_]usize{ 1, 4 }) |threads| {
            var rdiag: Diag = .{};
            _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
            outs[n] = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
            n += 1;
        }
        try std.testing.expect(std.mem.count(u8, outs[0], "\n") > 2);
        try std.testing.expectEqualStrings(outs[0], outs[1]);
    }

    for ([_]struct { q: usize, flips: bool }{ .{ .q = 0, .flips = true }, .{ .q = 1, .flips = true }, .{ .q = 2, .flips = false } }) |cs| for ([_]usize{ 1, 4 }) |threads| {
        const q = try std.mem.replaceOwned(u8, alloc, queries[cs.q], "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("-j {d}\n{s}\n", .{ threads, prof });
        try std.testing.expectEqual(cs.flips, std.mem.indexOf(u8, prof, "the filtered rows before `o`") != null);
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, prof, "/l.csv"));
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, prof, "/o.csv"));
    };
}

test "for-each over a JSON array param iterates and binds fields by name" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,status\n1,paid\n2,pending\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "id,status\n3,paid\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const body = try std.fmt.allocPrint(
        alloc,
        "{{\"tables\":[{{\"name\":\"{s}/a.csv\",\"emp\":\"01\"}},{{\"name\":\"{s}/b.csv\",\"emp\":\"02\"}}]}}",
        .{ base, base },
    );
    defer alloc.free(body);
    const script = try std.fmt.allocPrint(alloc, "PARAM job JSON;\n" ++
        "FOR EACH ROW OF ($job.tables) AS (name, emp) SEQUENTIAL\n" ++
        "  LOAD INTO '{s}/out_${{emp}}.csv' AS SELECT id, '${{emp}}' AS EMPRESA FROM '${{name}}';\n" ++
        "END FOR;", .{base});
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{ .params = &.{.{ .key = "job", .val = body }} }, &rdiag);
    const first = try tmp.dir.readFileAlloc(alloc, "out_01.csv", 1 << 20);
    defer alloc.free(first);
    try std.testing.expectEqualStrings("id,EMPRESA\n1,01\n2,01\n", first);
    const second = try tmp.dir.readFileAlloc(alloc, "out_02.csv", 1 << 20);
    defer alloc.free(second);
    try std.testing.expectEqualStrings("id,EMPRESA\n3,02\n", second);
}

test "for-each loop var used as an expression value binds per row" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\nalpha\nbeta\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id\n1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "beta.csv", .data = "id\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "FOR EACH ROW OF ('{s}/names.csv') AS (name)\n" ++
        "  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT id, $name AS empresa FROM '{s}/${{name}}.csv';\nEND FOR;", .{ base, base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{}, &rdiag);

    const a = try tmp.dir.readFileAlloc(alloc, "out_alpha.csv", 1 << 20);
    defer alloc.free(a);
    const b = try tmp.dir.readFileAlloc(alloc, "out_beta.csv", 1 << 20);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("id,empresa\n1,alpha\n", a);
    try std.testing.expectEqualStrings("id,empresa\n2,beta\n", b);
}

test "for-each: a typed loop var used as a value binds as its declared type" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "nums.csv", .data = "n\n5\n" });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "FOR EACH ROW OF ('{s}/nums.csv') AS (n INT)\n" ++
        "  LOAD INTO '{s}/out.csv' AS SELECT id, $n * 2 AS twice FROM '{s}/in.csv';\nEND FOR;", .{ base, base, base });
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,twice\n7,10\n", out);

    try tmp.dir.writeFile(.{ .sub_path = "nums.csv", .data = "n\nana\n" });
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{ .log = .{ .quiet = true } }, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "loop variable `n`: `ana` is not int") != null);
}

test "a PARAM or LET read inside an aggregate beside a computed GROUP BY key is a value, not a column" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "v.csv", .data = "id,valor\n1,10\n2,30\n3,40\n" });
    try checkAndRun(alloc, &tmp,
        \\PARAM corte INT DEFAULT 25;
        \\LET peso = 2;
        \\LOAD INTO '$B/o.csv' AS SELECT valor > 25 AS f, sum(CASE WHEN valor > $corte THEN $peso ELSE 0 END) AS n FROM '$B/v.csv' GROUP BY f ORDER BY f;
    , 1, &.{});
    try expectFile(&tmp, "o.csv", "f,n\nfalse,0\ntrue,4\n");
}

test "for-each: a DATE or DECIMAL loop var binds as its type, from text or a typed discovery column, and an untyped one takes any column as text" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\FOR EACH ROW OF (SELECT '2026-01-31' AS d, CAST('2026-02-28' AS DATE) AS e, CAST('12.50' AS DECIMAL(10,2)) AS m) AS (d DATE, e DATE, m DECIMAL(10,2))
        \\  THROW 'old' WHEN $d < CAST('2020-01-01' AS DATE);
        \\  LOAD INTO '$B/o.csv' AS SELECT date_add('day', 1, $d) AS d1, date_add('day', 1, $e) AS e1, $m * 2 AS m2;
        \\END FOR;
        \\FOR EACH ROW OF (SELECT CAST('2026-02-28' AS DATE) AS d, 1.5 AS x, true AS b) AS (d, x, b)
        \\  LOAD INTO '$B/u.csv' AS SELECT $d || ' ' || $x || ' ' || $b AS t;
        \\END FOR;
    , 1, &.{});
    try expectFile(&tmp, "o.csv", "d1,e1,m2\n2026-02-01,2026-03-01,25.00\n");
    try expectFile(&tmp, "u.csv", "t\n2026-02-28 1.5 true\n");
    try expectRunRefuses(alloc, &tmp, "FOR EACH ROW OF (SELECT 'nope' AS d) AS (d DATE)\n  LOAD INTO '$B/n.csv' AS SELECT $d AS d;\nEND FOR;", 1, "loop variable `d`: `nope` is not date");
}

test "param substitution filters by a CLI-bound value" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n2,200\n3,50\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM min INT DEFAULT 0;\nLOAD INTO '{s}' AS SELECT id FROM '{s}' WHERE CAST(amount AS INT) >= $min;",
        .{ out_path, in_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{.{ .key = "min", .val = "100" }});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n1\n2\n", out);
}

test "PARAM: a FLOAT defaulting to 0.5 is a float, a DECIMAL one keeps its scale" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM rate FLOAT DEFAULT 0.5;\nPARAM fee DECIMAL(10,2) DEFAULT 2.5;\nLOAD INTO '{s}/out.csv' AS SELECT id, $rate * amount AS r, $fee AS f FROM '{s}/in.csv';",
        .{ base, base },
    );
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,r,f\n1,50,2.50\n", out);
}

test "a scalar subquery in a query of a FOR EACH body, a statement function or a CASE arm runs where that query does, once per row in a PARALLEL loop" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "n.csv", .data = "id\n1\n2\n3\n4\n5\n6\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.mem.replaceOwned(u8, alloc,
        \\CREATE FUNCTION below(lim INT) AS BEGIN
        \\  LOAD INTO '$B/f.csv' AS SELECT id FROM '$B/n.csv' WHERE id = (SELECT max(id) AS m FROM '$B/n.csv' WHERE id < $lim);
        \\END;
        \\FOR EACH ROW OF (SELECT id AS k FROM '$B/n.csv') AS (k INT) PARALLEL
        \\  LOAD INTO '$B/l${k}.csv' AS SELECT $k AS k, (SELECT count(*) AS n FROM '$B/n.csv' WHERE id <= $k) AS n FROM RANGE(1);
        \\END FOR;
        \\CALL below(3);
        \\CASE WHEN 1 = 1 THEN LOAD INTO '$B/c.csv' AS SELECT id FROM '$B/n.csv' WHERE id = (SELECT min(id) AS m FROM '$B/n.csv'); END CASE;
    , "$B", base);
    defer alloc.free(script);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var adiag = analyze.Diag{};
    _ = analyze.analyze(parena.allocator(), prog, &adiag) catch |e| {
        std.debug.print("check error: {s}\n", .{adiag.msg});
        return e;
    };
    var rdiag: Diag = .{};
    _ = try run(alloc, prog, .{ .threads = 4, .log = .{ .quiet = true } }, &rdiag);
    for (1..7) |k| {
        const name = try std.fmt.allocPrint(alloc, "l{d}.csv", .{k});
        defer alloc.free(name);
        const want = try std.fmt.allocPrint(alloc, "k,n\n{d},{d}\n", .{ k, k });
        defer alloc.free(want);
        try expectFile(&tmp, name, want);
    }
    try expectFile(&tmp, "f.csv", "id\n2\n");
    try expectFile(&tmp, "c.csv", "id\n1\n");
}

test "IDENTIFIER names a join key, bare or after a table's alias, a quoted name's hole is filled there too, and a correlated NOT EXISTS reaches the outer table's computed column" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id,CT2_EMPRESA\n1,01\n2,02\n3,03\n" });
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "id,CT2_EMPRESA\n1,01\n2,02\n3,03\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "CT2_EMPRESA,nome\n01,x\n02,y\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b2.csv", .data = "EMP,nome\n01,x\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.mem.replaceOwned(u8, alloc,
        \\PARAM name STRING DEFAULT 'CT2';
        \\LOAD INTO '$B/j1.csv' AS SELECT a.id, b.nome FROM '$B/a.csv' a LEFT JOIN '$B/b2.csv' b ON b.EMP = IDENTIFIER($name || '_EMPRESA') ORDER BY a.id;
        \\LOAD INTO '$B/j2.csv' AS SELECT a.id, b.nome FROM '$B/a.csv' a LEFT JOIN '$B/b.csv' b ON b.IDENTIFIER($name || '_EMPRESA') = a.IDENTIFIER($name || '_EMPRESA') ORDER BY a.id;
        \\LOAD INTO '$B/j3.csv' AS SELECT a.id, b.nome FROM '$B/a.csv' a JOIN '$B/b2.csv' b ON b.EMP = a."${name}_EMPRESA";
        \\FOR EACH ROW OF (SELECT 'CT2' AS t) AS (t)
        \\  DELETE FROM '$B/d.csv' d WHERE NOT EXISTS (SELECT 1 FROM '$B/b2.csv' b WHERE b.EMP = d.IDENTIFIER($t || '_EMPRESA'));
        \\END FOR;
    , "$B", base);
    defer alloc.free(script);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var adiag = analyze.Diag{};
    _ = analyze.analyze(parena.allocator(), prog, &adiag) catch |e| {
        std.debug.print("check error: {s}\n", .{adiag.msg});
        return e;
    };
    var rdiag: Diag = .{};
    _ = try run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag);
    try expectFile(&tmp, "j1.csv", "id,nome\n1,x\n2,\n3,\n");
    try expectFile(&tmp, "j2.csv", "id,nome\n1,x\n2,y\n3,\n");
    try expectFile(&tmp, "j3.csv", "id,nome\n1,x\n");
    try expectFile(&tmp, "d.csv", "id,CT2_EMPRESA\n1,01\n");
}

test "IDENTIFIER path: a PARAM resolves outside any FOR EACH" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM dir STRING DEFAULT '{s}';\nPARAM name STRING DEFAULT 'in';\n" ++
            "LOAD INTO '{s}' AS SELECT id FROM IDENTIFIER($dir || '/' || $name || '.csv');",
        .{ base, out_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n1\n2\n", out);
}

test "IDENTIFIER path: a PARAM resolves inside a CTE body" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n3\n4\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM dir STRING DEFAULT '{s}';\nPARAM name STRING DEFAULT 'in';\n" ++
            "LOAD INTO '{s}' AS WITH src AS (SELECT id FROM IDENTIFIER($dir || '/' || $name || '.csv'))\n" ++
            "SELECT id FROM src;",
        .{ base, out_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n3\n4\n", out);
}

test "IDENTIFIER path: a LET resolves, and an expression hole sees script scope" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LET dir = '{s}';\nPARAM name STRING DEFAULT 'IN';\n" ++
            "LOAD INTO '{s}' AS SELECT id FROM IDENTIFIER($dir || '/' || lower($name) || '.csv');",
        .{ base, out_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n7\n", out);
}

test "IDENTIFIER path: a loop variable shadows a same-named PARAM" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n5\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM dir STRING DEFAULT '{s}';\nPARAM name STRING DEFAULT 'absent';\n" ++
            "FOR EACH ROW OF (SELECT 'in' AS name) AS (name)\n" ++
            "  LOAD INTO '{s}' AS SELECT id FROM IDENTIFIER($dir || '/' || $name || '.csv');\n" ++
            "END FOR;",
        .{ base, out_path },
    );
    defer alloc.free(script);

    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n5\n", out);
}

test "LOAD INTO IDENTIFIER: one output file per for-each row" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "cat.csv", .data = "r\nnorth\nsouth\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "LET dir = '{s}';\n" ++
            "FOR EACH ROW OF (SELECT r FROM '{s}/cat.csv') AS (r)\n" ++
            "  LOAD INTO IDENTIFIER($dir || '/out_' || $r || '.csv') AS SELECT $r AS region;\n" ++
            "END FOR;",
        .{ base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{}, &rdiag);

    const north = try tmp.dir.readFileAlloc(alloc, "out_north.csv", 1 << 16);
    defer alloc.free(north);
    try std.testing.expectEqualStrings("region\nnorth\n", north);
    const south = try tmp.dir.readFileAlloc(alloc, "out_south.csv", 1 << 16);
    defer alloc.free(south);
    try std.testing.expectEqualStrings("region\nsouth\n", south);
}

test "for-each fans out over a discovered list with interpolation" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\nalpha\nbeta\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id,v\n1,10\n2,20\n" });
    try tmp.dir.writeFile(.{ .sub_path = "beta.csv", .data = "id,v\n3,30\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "FOR EACH ROW OF ('{s}/names.csv') AS (name)\n  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT id, v FROM '{s}/${{name}}.csv';\nEND FOR;",
        .{ base, base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    const stats = exec(alloc, script, .{}, &rdiag) catch |e| {
        return e;
    };
    try std.testing.expectEqual(@as(u64, 3), stats.rows_out);

    const a = try tmp.dir.readFileAlloc(alloc, "out_alpha.csv", 1 << 20);
    defer alloc.free(a);
    const b = try tmp.dir.readFileAlloc(alloc, "out_beta.csv", 1 << 20);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("id,v\n1,10\n2,20\n", a);
    try std.testing.expectEqualStrings("id,v\n3,30\n", b);
}

test "log defaults to warn: a healthy run writes nothing to stderr" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/in.csv';", .{ base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{}, &rdiag);
    const logged = try cap.end(alloc);
    defer alloc.free(logged);
    _ = try res;
    try std.testing.expectEqual(obs.Level.warn, (LogConfig{}).level);
    try std.testing.expectEqualStrings("", logged);
}

test "a lone LOAD logs load_complete under --log-format json at info" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/in.csv';", .{ base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{ .items = true, .log = .{ .format = .json, .level = .info, .summary = .none } }, &rdiag);
    const logged = try cap.end(alloc);
    defer alloc.free(logged);
    _ = try res;
    try std.testing.expect(std.mem.indexOf(u8, logged, "\"event\":\"load_complete\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, logged, "\"rows_written\":2") != null);
}

test "under --log-format json at the default level a failed PARALLEL item is a load_failed event, shown once; -q shows none" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\nalpha\nghost\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id\n7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "FOR EACH ROW OF ('{0s}/names.csv') AS (name) PARALLEL ON ERROR CONTINUE\n" ++
        "  LOAD INTO '{0s}/out_${{name}}.csv' AS SELECT * FROM '{0s}/${{name}}.csv';\nEND FOR;", .{base});
    defer alloc.free(script);

    for ([_]bool{ false, true }) |quiet| {
        var oc_arena = std.heap.ArenaAllocator.init(alloc);
        defer oc_arena.deinit();
        var outcomes = OutcomeSink.init(oc_arena.allocator());
        defer outcomes.deinit();
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = 2, .items = true, .outcomes = &outcomes, .log = .{ .format = .json, .quiet = quiet } }, &rdiag);
        const logged = try cap.end(alloc);
        defer alloc.free(logged);
        _ = try res;
        try std.testing.expectEqual(@as(usize, 1), outcomes.failures());
        if (quiet) {
            try std.testing.expectEqualStrings("", logged);
            continue;
        }
        var failed: usize = 0;
        var lines = std.mem.splitScalar(u8, std.mem.trimRight(u8, logged, "\n"), '\n');
        while (lines.next()) |line| {
            const parsed = try std.json.parseFromSlice(std.json.Value, alloc, line, .{});
            defer parsed.deinit();
            const o = parsed.value.object;
            const ev = o.get("event") orelse continue;
            if (!std.mem.eql(u8, ev.string, "load_failed")) continue;
            failed += 1;
            try std.testing.expect(std.mem.endsWith(u8, o.get("target").?.string, "out_ghost.csv"));
            try std.testing.expect(o.get("reason").?.string.len > 0);
        }
        try std.testing.expectEqual(@as(usize, 1), failed);
        try std.testing.expect(std.mem.indexOf(u8, logged, "\"event\":\"load_complete\"") != null);
        for (outcomes.list.items) |o| {
            if (!o.ok) try std.testing.expect(o.shown);
        }
    }
}

test "max_bytes: a shown result stops at the last row that keeps its bytes within the cap, says it was cut, and counts the rows it kept" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Seen = struct {
        list: [4]basalt.env.ResultDone = undefined,
        n: usize = 0,
        fn f(ctx: *anyopaque, done: basalt.env.ResultDone) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.list[self.n] = done;
            self.n += 1;
        }
    };
    for ([_]basalt.env.StdoutFormat{ .csv, .json }) |format| {
        var want = std.Io.Writer.Allocating.init(alloc);
        defer want.deinit();
        var kept: u64 = 0;
        if (format == .csv) try want.writer.writeAll("range\n");
        while (true) : (kept += 1) {
            var one: [32]u8 = undefined;
            const row = if (format == .csv) try std.fmt.bufPrint(&one, "{d}\n", .{kept}) else try std.fmt.bufPrint(&one, "{{\"range\":{d}}}\n", .{kept});
            if (want.written().len + row.len > 100) break;
            try want.writer.writeAll(row);
        }
        try want.writer.writeAll(if (format == .csv) "r\n0\n1\n2\n" else "{\"r\":0}\n{\"r\":1}\n{\"r\":2}\n");
        var seen = Seen{};
        var summary: obs.Summary = .{ .run_id = 0 };
        const printed = try runToStdout(alloc, tmp.dir, "SELECT range FROM RANGE(100000000000);\nSELECT range AS r FROM RANGE(3);", .{ .max_bytes = 100, .stdout_format = format, .on_result = .{ .ctx = &seen, .f = Seen.f }, .summary_out = &summary, .log = .{ .quiet = true, .summary = .none } });
        defer alloc.free(printed);
        try std.testing.expectEqualStrings(want.written(), printed);
        try std.testing.expectEqual(@as(usize, 2), seen.n);
        try std.testing.expect(seen.list[0].truncated and !seen.list[1].truncated);
        try std.testing.expectEqual(kept, seen.list[0].rows);
        try std.testing.expectEqual(kept + 3, summary.rows_written);
    }
    for ([_]struct { u64, []const u8, bool }{ .{ 12, "range\n0\n1\n2\n", false }, .{ 11, "range\n0\n1\n", true }, .{ 3, "range\n", true } }) |c| {
        var seen = Seen{};
        const got = try runToStdout(alloc, tmp.dir, "SELECT range FROM RANGE(3);", .{ .max_bytes = c[0], .stdout_format = .csv, .on_result = .{ .ctx = &seen, .f = Seen.f }, .log = .{ .quiet = true, .summary = .none } });
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c[1], got);
        try std.testing.expectEqual(c[2], seen.list[0].truncated);
    }
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, "SELECT 1 AS x;", .{ .max_bytes = 100, .stdout_format = .table, .log = .{ .quiet = true, .summary = .none } }, &rdiag));
    try std.testing.expectEqualStrings("`max_bytes` counts a result's bytes as they are written, and a table result is laid out whole when it closes: show it as arrow, csv, tsv or json", rdiag.msg);
}

test "summary: --max-rows counts the printed rows, and a parallel FOR EACH names its source and sink" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n3\n4\n" });
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\na\nb\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\SELECT id FROM '{s}/in.csv';
        \\LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/in.csv';
    , .{ base, base, base });
    defer alloc.free(script);
    const loop = try std.fmt.allocPrint(alloc,
        \\FOR EACH ROW OF (SELECT name FROM '{s}/names.csv') AS (nm) PARALLEL
        \\  LOAD INTO IDENTIFIER('{s}/o_' || $nm || '.parquet') AS SELECT id FROM '{s}/in.csv';
        \\END FOR;
    , .{ base, base, base });
    defer alloc.free(loop);

    var summary: obs.Summary = .{ .run_id = 0 };
    const printed = try runToStdout(alloc, tmp.dir, script, .{ .threads = 2, .max_rows = 2, .stdout_format = .csv, .summary_out = &summary, .log = .{ .quiet = true, .summary = .none } });
    defer alloc.free(printed);
    try std.testing.expectEqualStrings("id\n1\n2\n", printed);
    try std.testing.expectEqual(@as(u64, 2 + 4), summary.rows_written);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var rdiag: Diag = .{};
    var loop_summary: obs.Summary = .{ .run_id = 0 };
    _ = try run(alloc, try parser.parseSource(parena.allocator(), loop, &pdiag), .{ .threads = 2, .summary_out = &loop_summary, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    try std.testing.expectEqual(@as(u64, 8), loop_summary.rows_written);
    try std.testing.expectEqualStrings("csv", loop_summary.source);
    try std.testing.expectEqualStrings("parquet", loop_summary.sink);

    for ([_][]const u8{ "LOAD INTO '{s}/lake/' WITH (format = 'delta') AS SELECT id FROM '{s}/in.csv';", "LOAD INTO '{s}/lake/' UPSERT ON (id) AS SELECT id FROM '{s}/in.csv';" }) |tmpl| {
        var darena = std.heap.ArenaAllocator.init(alloc);
        defer darena.deinit();
        const da = darena.allocator();
        const dscript = try std.mem.replaceOwned(u8, da, try std.mem.replaceOwned(u8, da, tmpl, "{s}/lake", try std.fmt.allocPrint(da, "{s}/lake", .{base})), "{s}/in.csv", try std.fmt.allocPrint(da, "{s}/in.csv", .{base}));
        var ddiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        var drdiag: Diag = .{};
        var dsummary: obs.Summary = .{ .run_id = 0 };
        _ = try run(alloc, try parser.parseSource(da, dscript, &ddiag), .{ .threads = 2, .summary_out = &dsummary, .log = .{ .quiet = true, .summary = .none } }, &drdiag);
        try std.testing.expectEqualStrings("delta", dsummary.sink);
    }
}

test "for-each discovers its rows from an in-engine SELECT" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "catalog.csv", .data = "name,active\nALPHA,1\nBETA,1\nGAMMA,0\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id,v\n1,10\n2,20\n" });
    try tmp.dir.writeFile(.{ .sub_path = "beta.csv", .data = "id,v\n3,30\n" });
    try tmp.dir.writeFile(.{ .sub_path = "gamma.csv", .data = "id,v\n9,90\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "FOR EACH ROW OF (SELECT name, lower(name) AS slug FROM '{s}/catalog.csv' WHERE active = 1) AS (name, slug)\n  LOAD INTO '{s}/out_${{slug}}.csv' AS SELECT id, v FROM '{s}/${{slug}}.csv';\nEND FOR;",
        .{ base, base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    const stats = exec(alloc, script, .{}, &rdiag) catch |e| {
        return e;
    };
    try std.testing.expectEqual(@as(u64, 3), stats.rows_out);

    const a = try tmp.dir.readFileAlloc(alloc, "out_alpha.csv", 1 << 20);
    defer alloc.free(a);
    const b = try tmp.dir.readFileAlloc(alloc, "out_beta.csv", 1 << 20);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("id,v\n1,10\n2,20\n", a);
    try std.testing.expectEqualStrings("id,v\n3,30\n", b);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("out_gamma.csv", .{}));
}

test "for-each SELECT discovery with fewer columns than loop variables fails to plan" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "catalog.csv", .data = "name\nalpha\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "FOR EACH ROW OF (SELECT name FROM '{s}/catalog.csv') AS (name, slug)\n  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT id FROM '{s}/${{name}}.csv';\nEND FOR;",
        .{ base, base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "fewer columns than loop variables") != null);
}

test "for-each parallel + on_error=continue isolates a failing table" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\nalpha\nghost\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id\n7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "FOR EACH ROW OF ('{s}/names.csv') AS (name) PARALLEL ON ERROR CONTINUE\n  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT * FROM '{s}/${{name}}.csv';\nEND FOR;",
        .{ base, base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{ .threads = 2 }, &rdiag));
    const a = try tmp.dir.readFileAlloc(alloc, "out_alpha.csv", 1 << 20);
    defer alloc.free(a);
    try std.testing.expectEqualStrings("id\n7\n", a);
}

test "statement-level CASE dispatches on a resolved param (default arm otherwise)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,v\n1,10\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "PARAM mode STRING DEFAULT 'small';\nCASE $mode\n" ++
        "  WHEN 'big' THEN LOAD INTO '{s}/out.csv' AS SELECT id, v FROM '{s}/in.csv';\n" ++
        "  ELSE LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/in.csv';\nEND CASE;", .{ base, base, base, base });
    defer alloc.free(script);

    const dflt = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(dflt);
    try std.testing.expectEqualStrings("id\n1\n", dflt);
    const big = try runScript(alloc, &tmp, script, &[_]ParamArg{.{ .key = "mode", .val = "big" }});
    defer alloc.free(big);
    try std.testing.expectEqualStrings("id,v\n1,10\n", big);
}

test "a file the script rewrites is read with the columns it writes, not a stale copy's" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,status\n1,paid\n" });
    try tmp.dir.writeFile(.{ .sub_path = "staging.csv", .data = "old\n9\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{0s}/staging.csv' AS SELECT id, status FROM '{0s}/in.csv';\n" ++
        "LOAD INTO '{0s}/out.csv' AS SELECT id, status FROM '{0s}/staging.csv';", .{base});
    defer alloc.free(script);
    const got = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(got);
    try std.testing.expectEqualStrings("id,status\n1,paid\n", got);
}

test "a FOR EACH that only PRINTs is something to run" {
    const alloc = std.testing.allocator;
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), "FOR EACH ROW OF (SELECT 1 AS a) AS (a) PRINT 'x'; END FOR;", &pdiag);
    var rdiag: Diag = .{};
    _ = try run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag);
}

test "statement-level CASE: a NULL subject matches no arm, not WHEN NULL nor WHEN ''" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "PARAM e STRING DEFAULT NULL;\nCASE $e\n" ++
        "  WHEN NULL THEN LOAD INTO '{0s}/out.csv' AS SELECT 'null' AS arm FROM '{0s}/in.csv';\n" ++
        "  WHEN '' THEN LOAD INTO '{0s}/out.csv' AS SELECT 'empty' AS arm FROM '{0s}/in.csv';\n" ++
        "  ELSE LOAD INTO '{0s}/out.csv' AS SELECT 'else' AS arm FROM '{0s}/in.csv';\nEND CASE;", .{base});
    defer alloc.free(script);

    const dflt = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(dflt);
    try std.testing.expectEqualStrings("arm\nelse\n", dflt);
    const empty = try runScript(alloc, &tmp, script, &[_]ParamArg{.{ .key = "e", .val = "" }});
    defer alloc.free(empty);
    try std.testing.expectEqualStrings("arm\nempty\n", empty);
}

test "for-each on_error=continue with an OutcomeSink: run succeeds, failure recorded" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\nalpha\nghost\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id\n7\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "FOR EACH ROW OF ('{s}/names.csv') AS (name) SEQUENTIAL ON ERROR CONTINUE\n" ++
        "  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT * FROM '{s}/${{name}}.csv';\nEND FOR;", .{ base, base, base });
    defer alloc.free(script);

    var oc_arena = std.heap.ArenaAllocator.init(alloc);
    defer oc_arena.deinit();
    var outcomes = OutcomeSink.init(oc_arena.allocator());
    defer outcomes.deinit();

    var rdiag: Diag = .{};
    const stats = try exec(alloc, script, .{ .outcomes = &outcomes }, &rdiag);
    try std.testing.expectEqual(@as(usize, 1), stats.rows_out);
    try std.testing.expectEqual(@as(usize, 2), outcomes.list.items.len);
    try std.testing.expectEqual(@as(usize, 1), outcomes.failures());
    for (outcomes.list.items) |o| {
        if (o.ok) {
            try std.testing.expectEqualStrings("alpha", o.item);
        } else {
            try std.testing.expectEqualStrings("ghost", o.item);
            try std.testing.expect(o.err.len > 0);
            try std.testing.expect(!o.retryable);
        }
    }
}

test "for-each with an empty discovery list is a no-op" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc, "FOR EACH ROW OF ('{s}/names.csv') AS (name)\n" ++
        "  LOAD INTO '{s}/out.csv' AS SELECT * FROM '{s}/${{name}}.csv';\nEND FOR;", .{ base, base, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    const stats = try exec(alloc, script, .{}, &rdiag);
    try std.testing.expectEqual(@as(usize, 0), stats.rows_out);
    try std.testing.expectError(error.FileNotFound, tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20));
}

fn letScript(alloc: std.mem.Allocator, base: []const u8) ![]u8 {
    return std.fmt.allocPrint(alloc,
        \\PARAM days INT DEFAULT 3;
        \\LET span = $days * 10;
        \\LET label = concat('n', $span);
        \\LOAD INTO '{s}/a.csv' AS SELECT id, $span AS s, $label AS l FROM '{s}/in.csv';
        \\LOAD INTO '{s}/b.csv' AS SELECT $label AS l FROM '{s}/in.csv';
    , .{ base, base, base, base });
}

fn runLetScript(alloc: std.mem.Allocator, script: []const u8, cli: []const ParamArg, rdiag: *Diag) !void {
    _ = try exec(alloc, script, .{ .params = cli, .log = .{ .summary = .none, .quiet = true } }, rdiag);
}

test "LET value is shared across statements" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try letScript(alloc, base);
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try runLetScript(alloc, script, &[_]ParamArg{}, &rdiag);

    const a = try tmp.dir.readFileAlloc(alloc, "a.csv", 1 << 20);
    defer alloc.free(a);
    try std.testing.expectEqualStrings("id,s,l\n1,30,n30\n2,30,n30\n", a);
    const b = try tmp.dir.readFileAlloc(alloc, "b.csv", 1 << 20);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("l\nn30\nn30\n", b);
}

test "a LET reads env() once before the run, a later LET and a hole build on it, and check never reads the environment" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const path = try std.process.getEnvVarOwned(alloc, "PATH");
    defer alloc.free(path);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(path, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);

    const script = try std.fmt.allocPrint(alloc,
        \\LET p = env('PATH');
        \\LET h = sha256($p || '');
        \\LOAD INTO '{s}/out.csv' AS SELECT $h AS h, '${{h}}' = $h AS same, length($p) = {d} AS n;
    , .{ base, path.len });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const want = try std.fmt.allocPrint(alloc, "h,same,n\n{s},true,true\n", .{&hex});
    defer alloc.free(want);
    try expectFile(&tmp, "out.csv", want);

    const unset = try std.fmt.allocPrint(alloc, "LET k = env('BASALT_TEST_SURELY_UNSET_9F2C');\nLOAD INTO '{s}/never.csv' AS SELECT $k AS k;", .{base});
    defer alloc.free(unset);
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var adiag = analyze.Diag{};
    _ = try analyze.analyze(parena.allocator(), try parser.parseSource(parena.allocator(), unset, &pdiag), &adiag);
    var udiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, unset, .{ .log = .{ .quiet = true, .summary = .none } }, &udiag));
    try std.testing.expectEqualStrings("LET `k`: environment variable `BASALT_TEST_SURELY_UNSET_9F2C` is not set", udiag.msg);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("never.csv", .{}));
}

test "a REST option filled from a LET, by a `${...}` or an expression, is checked as filled in, before any request" {
    const alloc = std.testing.allocator;
    const cases = [_][2][]const u8{
        .{ "LET n = 0;\nSELECT * FROM HTTP('http://127.0.0.1:1/x') PAGINATE BY page WITH (page_size = '${n}');", "REST option `page_size` must be at least 1 (given 0)" },
        .{ "LET n = 1;\nSELECT * FROM HTTP('http://127.0.0.1:1/x') PAGINATE BY page (size = $n - 1);", "REST option `page_size` must be at least 1 (given 0)" },
        .{ "LET m = 'FETCH';\nSELECT * FROM HTTP('http://127.0.0.1:1/' || lower($m)) WITH (method = lower($m));", "REST option `method` is one of get, post, put, patch or delete (given 'fetch')" },
        .{ "LET m = 'fetch';\nSELECT * FROM HTTP('http://127.0.0.1:1/x') WITH (method = '${m}');", "REST option `method` is one of get, post, put, patch or delete (given 'fetch')" },
    };
    for (cases) |c| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        var adiag = analyze.Diag{};
        _ = try analyze.analyze(parena.allocator(), try parser.parseSource(parena.allocator(), c[0], &pdiag), &adiag);
        var rdiag: Diag = .{};
        try std.testing.expectError(error.PlanFailed, exec(alloc, c[0], .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag));
        try std.testing.expectEqualStrings(c[1], rdiag.msg);
    }
}

test "an option takes a constant expression: a $name, a call, a CASE over a typed LET, checked by check and filled in by the run" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "s.csv", .data = "a;b\n1;2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "LET d = ';';\nLET n = 5;\n" ++
            "LOAD INTO '{s}/o1.csv' AS SELECT a, b FROM '{s}/s.csv' WITH (delimiter = $d);\n" ++
            "LOAD INTO '{s}/o2.csv' AS SELECT a, b FROM '{s}/s.csv' WITH (delimiter = chr(59));\n" ++
            "LOAD INTO '{s}/o3.csv' WITH (delimiter = CASE WHEN $n > 1 THEN '|' ELSE ',' END) AS SELECT a, b FROM '{s}/s.csv' WITH (delimiter = CAST($d AS STRING));\n",
        .{ base, base, base, base, base, base },
    );
    defer alloc.free(script);
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var adiag = analyze.Diag{};
    _ = try analyze.analyze(parena.allocator(), try parser.parseSource(parena.allocator(), script, &pdiag), &adiag);
    var rdiag: Diag = .{};
    _ = try exec(alloc, script, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    for ([_][]const u8{ "o1.csv", "o2.csv" }) |f| {
        const out = try tmp.dir.readFileAlloc(alloc, f, 1 << 20);
        defer alloc.free(out);
        try std.testing.expectEqualStrings("a,b\n1,2\n", out);
    }
    const piped = try tmp.dir.readFileAlloc(alloc, "o3.csv", 1 << 20);
    defer alloc.free(piped);
    try std.testing.expectEqualStrings("a|b\n1|2\n", piped);

    const bad = try std.fmt.allocPrint(alloc, "SELECT * FROM '{s}/s.csv' WITH (delimiter = $nope || '');", .{base});
    defer alloc.free(bad);
    try std.testing.expectError(error.PlanFailed, exec(alloc, bad, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag));
    try std.testing.expectEqualStrings("option `delimiter` names `$nope`, which no PARAM, LET or loop variable declares", rdiag.msg);
}

test "LET reads a param, so `-p` reaches it indirectly" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try letScript(alloc, base);
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try runLetScript(alloc, script, &[_]ParamArg{.{ .key = "days", .val = "7" }}, &rdiag);

    const a = try tmp.dir.readFileAlloc(alloc, "a.csv", 1 << 20);
    defer alloc.free(a);
    try std.testing.expectEqualStrings("id,s,l\n1,70,n70\n", a);
}

test "a LET is sealed: `-p` naming one is a plan error, not a silent override" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try letScript(alloc, base);
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, runLetScript(alloc, script, &[_]ParamArg{.{ .key = "span", .val = "99" }}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "`span` is a LET, not a PARAM") != null);
    try std.testing.expectError(error.FileNotFound, tmp.dir.readFileAlloc(alloc, "a.csv", 1 << 20));

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var adiag = analyze.Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze.analyzeWith(parena.allocator(), prog, &.{.{ .name = "span", .value = "99" }}, &adiag));
    try std.testing.expect(std.mem.indexOf(u8, adiag.msg, "`span` is a LET, not a PARAM") != null);
}

test "a LET and a PARAM may not share a name" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc,
        \\PARAM span INT DEFAULT 1;
        \\LET span = 5;
        \\LOAD INTO '{s}/a.csv' AS SELECT id FROM '{s}/in.csv';
    , .{ base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, runLetScript(alloc, script, &[_]ParamArg{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "declared twice") != null);
}

/// Rows of `id,grp,amt` for the table LET tests: `n` of them, `grp` cycling over
/// `groups` names.
fn tableLetCsv(alloc: std.mem.Allocator, n: usize, groups: usize) ![]u8 {
    var csv = std.array_list.Managed(u8).init(alloc);
    errdefer csv.deinit();
    try csv.appendSlice("id,grp,amt\n");
    for (0..n) |i| try csv.writer().print("{d},g{d},{d}.5\n", .{ i, i % groups, i * 3 });
    return csv.toOwnedSlice();
}

test "LET t = TABLE runs its query once: a LOAD and a SELECT reading it read the source once, serial and on lanes, and check passes it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const csv = try tableLetCsv(alloc, 2000, 7);
    defer alloc.free(csv);
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc,
        \\LET t = TABLE (SELECT id, grp, amt, amt > 3000 AS big FROM '{s}/in.csv' WHERE id % 4 <> 0);
        \\LOAD INTO '{s}/train.parquet' AS SELECT * FROM t;
        \\LOAD INTO '{s}/out.csv' AS SELECT count(*) AS n, count(*) FILTER (WHERE big) AS b, sum(amt) AS s FROM t;
    , .{ base, base, base });
    defer alloc.free(script);
    try checkAndRun(alloc, &tmp, script, 1, &.{});
    for ([_]usize{ 1, 4 }) |threads| {
        var rdiag: Diag = .{};
        const st = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true } }, &rdiag);
        try std.testing.expectEqual(@as(u64, 2000), st.rows_read);
        try expectFile(&tmp, "out.csv", "n,b,s\n1500,750,4500750\n");
        const back = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/back.csv' AS SELECT count(*) AS n, min(id) AS lo, max(id) AS hi, count(*) FILTER (WHERE big) AS b FROM '{s}/train.parquet';", .{ base, base });
        defer alloc.free(back);
        var bdiag: Diag = .{};
        _ = try exec(alloc, back, .{ .log = .{ .quiet = true } }, &bdiag);
        try expectFile(&tmp, "back.csv", "n,lo,hi,b\n1500,1,1999,750\n");
    }
}

test "a table LET joins a file and itself, reads through a subquery, IN, EXISTS and UNION, and a CTE of its name stands in for it through its own statement alone" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const csv = try tableLetCsv(alloc, 300, 3);
    defer alloc.free(csv);
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv });
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "grp,name\ng0,zero\ng1,one\ng2,two\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const cases = [_][2][]const u8{
        .{ "SELECT n.name, t.c FROM '$B/names.csv' n JOIN t ON n.grp = t.grp ORDER BY n.name", "name,c\none,100\ntwo,100\nzero,100\n" },
        .{ "SELECT a.grp, b.c FROM t a JOIN t b ON a.grp = b.grp WHERE a.grp <> 'g1' ORDER BY a.grp", "grp,c\ng0,100\ng2,100\n" },
        .{ "SELECT grp FROM (SELECT grp, c FROM t) d WHERE grp IN (SELECT grp FROM t WHERE c = 100) AND EXISTS (SELECT 1 FROM t x WHERE x.grp = d.grp) ORDER BY grp", "grp\ng0\ng1\ng2\n" },
        .{ "SELECT grp FROM t WHERE grp = 'g0' UNION ALL SELECT name FROM '$B/names.csv' WHERE grp = 'g0' ORDER BY 1", "grp\ng0\nzero\n" },
        .{ "WITH t AS (SELECT 'cte' AS grp, 0 AS c) SELECT * FROM t", "grp,c\ncte,0\n" },
        .{ "WITH t AS (SELECT grp, c * 2 AS c FROM t WHERE grp = 'g2') SELECT * FROM t", "grp,c\ng2,200\n" },
        .{ "SELECT count(*) AS n FROM t", "n\n3\n" },
    };
    for ([_]usize{ 1, 4 }) |threads| for (cases) |c| {
        const q = try std.mem.replaceOwned(u8, alloc, c[0], "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc,
            \\LET t = TABLE (SELECT grp, count(*) AS c FROM '{s}/in.csv' GROUP BY grp);
            \\LOAD INTO '{s}/before.csv' AS WITH t AS (SELECT 1 AS x) SELECT * FROM t;
            \\LOAD INTO '{s}/out.csv' AS {s};
        , .{ base, base, base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        _ = exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true } }, &rdiag) catch |e| {
            std.debug.print("{s}: {s}\n", .{ c[0], rdiag.msg });
            return e;
        };
        try expectFile(&tmp, "out.csv", c[1]);
        try expectFile(&tmp, "before.csv", "x\n1\n");
    };
}

test "a table LET past --op-memory spills its rows to the run's scratch space, gives the rows held in memory give, and its file goes with the run" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const csv = try tableLetCsv(alloc, 20000, 37);
    defer alloc.free(csv);
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);

    const script = try std.fmt.allocPrint(alloc,
        \\LET t = TABLE (SELECT id, grp, amt FROM '{s}/in.csv' WHERE id % 3 <> 1);
        \\LOAD INTO '{s}/rows.csv' AS SELECT * FROM t ORDER BY id DESC;
        \\LOAD INTO '{s}/out.csv' AS SELECT t.grp, count(*) AS n, sum(u.amt) AS s FROM t JOIN t u ON t.id = u.id GROUP BY t.grp ORDER BY t.grp;
    , .{ base, base, base });
    defer alloc.free(script);
    var mdiag: Diag = .{};
    _ = try exec(alloc, script, .{ .threads = 1, .log = .{ .quiet = true } }, &mdiag);
    const want_rows = try tmp.dir.readFileAlloc(alloc, "rows.csv", 1 << 24);
    defer alloc.free(want_rows);
    const want = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
    defer alloc.free(want);
    try std.testing.expectEqual(@as(usize, 13334), std.mem.count(u8, want_rows, "\n"));

    for ([_]usize{ 1, 4 }) |threads| {
        var sdiag: Diag = .{};
        _ = try exec(alloc, script, .{ .threads = threads, .op_memory = 16 << 10, .spill_dir = spill_dir, .log = .{ .quiet = true } }, &sdiag);
        const got_rows = try tmp.dir.readFileAlloc(alloc, "rows.csv", 1 << 24);
        defer alloc.free(got_rows);
        try std.testing.expectEqualStrings(want_rows, got_rows);
        try expectFile(&tmp, "out.csv", want);
        var dir = try tmp.dir.openDir("spill", .{ .iterate = true });
        defer dir.close();
        var it = dir.iterate();
        try std.testing.expect((try it.next()) == null);
    }
    var cdiag: Diag = .{};
    try std.testing.expectError(error.SpillCapExceeded, exec(alloc, script, .{ .threads = 1, .op_memory = 16 << 10, .spill_dir = spill_dir, .spill_cap = 4 << 10, .log = .{ .quiet = true } }, &cdiag));
}

test "a FOR EACH reads a table LET in its discovery and its body, PARALLEL on lanes too, and a CTE of its name in the body stands in for its own statement" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const csv = try tableLetCsv(alloc, 90, 3);
    defer alloc.free(csv);
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    for ([_][]const u8{ "PARALLEL", "" }) |mode| {
        const script = try std.fmt.allocPrint(alloc,
            \\LET t = TABLE (SELECT grp, count(*) AS c, sum(amt) AS s FROM '{s}/in.csv' GROUP BY grp);
            \\FOR EACH ROW OF (SELECT grp FROM t ORDER BY grp) AS (g) {s}
            \\  LOAD INTO '{s}/part_${{g}}.csv' AS WITH t AS (SELECT $g AS grp, 0 AS c) SELECT * FROM t;
            \\  LOAD INTO '{s}/row_${{g}}.csv' AS SELECT grp, c FROM t WHERE grp = $g;
            \\END FOR;
        , .{ base, mode, base, base });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        _ = exec(alloc, script, .{ .threads = 4, .log = .{ .quiet = true } }, &rdiag) catch |e| {
            std.debug.print("{s}\n", .{rdiag.msg});
            return e;
        };
        try expectFile(&tmp, "part_g1.csv", "grp,c\ng1,0\n");
        try expectFile(&tmp, "row_g0.csv", "grp,c\ng0,30\n");
        try expectFile(&tmp, "row_g2.csv", "grp,c\ng2,30\n");
    }
}

test "EXPLAIN shows a read of a table LET as held, with its rows, and EXPLAIN ANALYZE as the scan of the held rows, reading nothing" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const csv = try tableLetCsv(alloc, 40, 4);
    defer alloc.free(csv);
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = csv });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(alloc,
        \\LET t = TABLE (SELECT id, grp FROM '{s}/in.csv' WHERE id < 30);
        \\EXPLAIN SELECT grp, count(*) AS n FROM t GROUP BY grp;
        \\EXPLAIN ANALYZE SELECT t.grp FROM t JOIN '{s}/in.csv' i ON t.id = i.id;
    , .{ base, base });
    defer alloc.free(script);
    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{ .threads = 1, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const plan = try cap.end(alloc);
    defer alloc.free(plan);
    const st = try res;
    try std.testing.expect(std.mem.indexOf(u8, plan, "scan (#2)  memory table LET t (held, 30 rows)\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, plan, "scan (#") != null);
    try std.testing.expect(std.mem.indexOf(u8, plan, "  table LET t (held, 30 rows)\n") != null);
    try std.testing.expectEqual(@as(u64, 80), st.rows_read);
}

test "CALL renders a statement function per call (defaults fill the omitted arg)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id,v\n1,10\n2,20\n" });
    try tmp.dir.writeFile(.{ .sub_path = "beta.csv", .data = "id,v\n3,30\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "CREATE FUNCTION sync(name, tag DEFAULT 'Z') AS BEGIN\n" ++
            "  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT id, v, '${{tag}}' AS tag FROM '{s}/${{name}}.csv';\n" ++
            "END;\n" ++
            "CALL sync('alpha', 'A');\n" ++
            "CALL sync('beta');\n",
        .{ base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    const stats = exec(alloc, script, .{}, &rdiag) catch |e| {
        return e;
    };
    try std.testing.expectEqual(@as(u64, 3), stats.rows_out);

    const a = try tmp.dir.readFileAlloc(alloc, "out_alpha.csv", 1 << 20);
    defer alloc.free(a);
    const b = try tmp.dir.readFileAlloc(alloc, "out_beta.csv", 1 << 20);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("id,v,tag\n1,10,A\n2,20,A\n", a);
    try std.testing.expectEqualStrings("id,v,tag\n3,30,Z\n", b);
}

test "CALL of a statement function without parameters runs its body" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "CREATE FUNCTION refresh() AS BEGIN\n" ++
            "  LOAD INTO '{s}/out.csv' AS SELECT 1 AS id;\n" ++
            "END;\n" ++
            "CALL refresh();\n",
        .{base},
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    const stats = try exec(alloc, script, .{}, &rdiag);
    try std.testing.expectEqual(@as(u64, 1), stats.rows_out);
    const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n1\n", out);
}

test "CALL nesting is depth-guarded (mutual recursion)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "CREATE FUNCTION ping(n) AS BEGIN\n  CALL pong($n);\nEND;\n" ++
            "CREATE FUNCTION pong(n) AS BEGIN\n  LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/in.csv';\n  CALL ping($n);\nEND;\n" ++
            "CALL ping('x');\n",
        .{ base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "too deep") != null);
}

test "THROW: a fired guard is the verbatim, permanent error; a false WHEN is a no-op" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const guarded = try std.fmt.allocPrint(alloc,
        \\PARAM tbl STRING DEFAULT '';
        \\THROW 'tbl is required (e.g. -p tbl=SC5)' WHEN $tbl IS EMPTY;
        \\LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/in.csv';
    , .{ base, base });
    defer alloc.free(guarded);

    var gdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, guarded, .{}, &gdiag));
    try std.testing.expectEqualStrings("tbl is required (e.g. -p tbl=SC5)", gdiag.msg);
    try std.testing.expect(!gdiag.retryable);
    try std.testing.expect(!isTransient(error.PlanFailed));
    try std.testing.expectError(error.FileNotFound, tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20));

    var okdiag: Diag = .{};
    _ = try exec(alloc, guarded, .{ .params = &[_]ParamArg{.{ .key = "tbl", .val = "SC5" }} }, &okdiag);
    const wrote = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
    defer alloc.free(wrote);
    try std.testing.expect(std.mem.indexOf(u8, wrote, "id") != null);

    const bare = try std.fmt.allocPrint(alloc,
        \\LET tag = 'zz';
        \\THROW 'unreachable branch: ' || $tag;
        \\LOAD INTO '{s}/never.csv' AS SELECT id FROM '{s}/in.csv';
    , .{ base, base });
    defer alloc.free(bare);

    var bdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, bare, .{}, &bdiag));
    try std.testing.expectEqualStrings("unreachable branch: zz", bdiag.msg);
    try std.testing.expect(!bdiag.retryable);
    try std.testing.expectError(error.FileNotFound, tmp.dir.readFileAlloc(alloc, "never.csv", 1 << 20));

    const late = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{s}/early.csv' AS SELECT id FROM '{s}/in.csv';
        \\THROW 'late';
    , .{ base, base });
    defer alloc.free(late);
    var ldiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, late, .{}, &ldiag));
    try std.testing.expectEqualStrings("late", ldiag.msg);
    try std.testing.expectEqual(@as(u32, 2), ldiag.pos.?.line);
    try std.testing.expectError(error.FileNotFound, tmp.dir.readFileAlloc(alloc, "early.csv", 1 << 20));

    try expectRefusedAlike(alloc, &tmp, "THROW 'x' WHEN 1;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "THROW condition must be a boolean, got int");
}

test "PRINT runs at the top level and per row inside a FOR EACH body" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "names.csv", .data = "name\nalpha\nbeta\n" });
    try tmp.dir.writeFile(.{ .sub_path = "alpha.csv", .data = "id,v\n1,10\n2,20\n" });
    try tmp.dir.writeFile(.{ .sub_path = "beta.csv", .data = "id,v\n3,30\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "PARAM tag STRING DEFAULT 'nightly';\n" ++
            "PRINT 'run ' || $tag;\n" ++
            "FOR EACH ROW OF ('{s}/names.csv') AS (name)\n" ++
            "  PRINT 'company ' || $name;\n" ++
            "  LOAD INTO '{s}/out_${{name}}.csv' AS SELECT id, v FROM '{s}/${{name}}.csv';\n" ++
            "END FOR;",
        .{ base, base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, .{}, &rdiag);
    const printed = try cap.end(alloc);
    defer alloc.free(printed);
    const stats = try res;
    try std.testing.expectEqual(@as(u64, 3), stats.rows_out);
    try std.testing.expectEqualStrings("run nightly\ncompany alpha\ncompany beta\n", printed);
}

test "PRINT over an unbound name is a plan error, not a silent blank" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);

    const script = try std.fmt.allocPrint(
        alloc,
        "PRINT 'x ' || $nope;\nLOAD INTO '{s}/a.csv' AS SELECT id FROM '{s}/in.csv';",
        .{ base, base },
    );
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "PRINT:") != null);
}

test "a plan failure carries the failing stage's position" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.csv" });
    defer alloc.free(in_path);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS\nSELECT id\nFROM '{s}'\nWHERE nosuch > 1;", .{ base, in_path });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expectEqualStrings("unknown field `nosuch`", rdiag.msg);
    try std.testing.expectEqual(@as(u32, 4), rdiag.pos.?.line);
    try std.testing.expectEqual(@as(u32, 7), rdiag.pos.?.col);
}

test "script-level refusals point at the offending declaration or name, in check and run alike" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "name\nana\nbob\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const Case = struct { src: []const u8, line: u32, col: u32, check: bool = true };
    const cases = [_]Case{
        .{ .src = "LET b = 1 +\n  $a;\nLET a = 2;\nSELECT $b AS v;", .line = 2, .col = 3 },
        .{ .src = "PARAM a INT DEFAULT 2;\nPARAM a INT DEFAULT 3;\nSELECT $a AS v;", .line = 2, .col = 1 },
        .{ .src = "PARAM a INT DEFAULT 2;\n  LET a = 3;\nSELECT $a AS v;", .line = 2, .col = 3 },
        .{ .src = "SELECT 1 AS v;\n  LET bad = 1 / 0;", .line = 2, .col = 3 },
        .{ .src = "FOR EACH ROW OF ('$B/u.csv') AS (nm)\n  THROW 'boom ' || $nm WHEN $nm = 'bob';\nEND FOR;\nSELECT 1 AS v;", .line = 2, .col = 3, .check = false },
    };
    for (cases) |c| {
        const script = try std.mem.replaceOwned(u8, alloc, c.src, "$B", base);
        defer alloc.free(script);
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
        var rdiag: Diag = .{};
        try std.testing.expect(std.meta.isError(run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag)));
        try std.testing.expectEqual(c.line, rdiag.pos.?.line);
        try std.testing.expectEqual(c.col, rdiag.pos.?.col);
        if (!c.check) continue;
        var adiag = analyze.Diag{};
        try std.testing.expectError(error.AnalyzeFailed, analyze.analyze(parena.allocator(), prog, &adiag));
        try std.testing.expectEqual(c.line, adiag.pos.?.line);
        try std.testing.expectEqual(c.col, adiag.pos.?.col);
    }
}

test "a FOR EACH discovery query may read a table function, a derived table or a CTE" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "o.csv", .data = "id,g,x\n1,a,10\n2,a,20\n3,b,30\n4,c,5\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\CREATE FUNCTION groups(minx INT) RETURNS TABLE AS SELECT DISTINCT g FROM '{0s}/o.csv' WHERE x >= $minx;
        \\FOR EACH ROW OF (WITH s AS (SELECT g FROM groups(10)) SELECT g FROM (SELECT g FROM s) d) AS (gg)
        \\  LOAD INTO '{0s}/out_${{gg}}.csv' AS SELECT id FROM '{0s}/o.csv' WHERE g = $gg;
        \\END FOR;
    , .{base});
    defer alloc.free(script);
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var loop: ?ast.ForEach = null;
    for (prog.stmts) |st| if (st == .for_each) {
        loop = st.for_each;
    };
    for (loop.?.body) |st| try std.testing.expect(st != .binding);
    var rdiag: Diag = .{};
    _ = run(alloc, prog, .{}, &rdiag) catch |e| {
        return e;
    };
    const a = try tmp.dir.readFileAlloc(alloc, "out_a.csv", 1 << 16);
    defer alloc.free(a);
    try std.testing.expectEqualStrings("id\n1\n2\n", a);
    const b = try tmp.dir.readFileAlloc(alloc, "out_b.csv", 1 << 16);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("id\n3\n", b);
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("out_c.csv", .{}));
}

const nested_loop_script =
    \\FOR EACH ROW OF ('$B/outer.csv') AS (name) MODE
    \\  FOR EACH ROW OF ('$B/inner.csv') AS (suffix)
    \\    THROW 'never ' || $name WHEN $name = 'zzz';
    \\    CASE $name WHEN 'a' THEN
    \\      LOAD INTO IDENTIFIER('$B/out_' || $name || '_' || $suffix || '.csv') AS
    \\      WITH src AS (SELECT grp, amt FROM IDENTIFIER('$B/' || $name || '.csv'))
    \\      SELECT grp, SUM(amt) AS total, $name AS src_name, $suffix AS sfx FROM src GROUP BY grp ORDER BY grp;
    \\    END CASE;
    \\  END FOR;
    \\END FOR;
;

test "nested for-each: an outer loop variable is a name, a value, a THROW operand and a CASE subject" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "SEQUENTIAL", "PARALLEL" }) |mode| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const script = try std.mem.replaceOwned(u8, alloc, nested_loop_script, "MODE", mode);
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, 4, &.{});
        try expectFile(&tmp, "out_a_one.csv", "grp,total,src_name,sfx\na,30,a,one\nb,5,a,one\n");
        try expectFile(&tmp, "out_a_two.csv", "grp,total,src_name,sfx\na,30,a,two\nb,5,a,two\n");
        try std.testing.expectError(error.FileNotFound, tmp.dir.access("out_b_one.csv", .{}));

        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        const firing = try std.mem.replaceOwned(u8, alloc, script, "'zzz'", "'b'");
        defer alloc.free(firing);
        const fscript = try std.mem.replaceOwned(u8, alloc, firing, "$B", base);
        defer alloc.free(fscript);
        var rdiag: Diag = .{};
        try std.testing.expectError(error.PlanFailed, exec(alloc, fscript, .{ .threads = 4, .log = .{ .quiet = true } }, &rdiag));
        try std.testing.expectEqualStrings("for-each row name=b: for-each row suffix=one: never b", rdiag.msg);
    }
}

test "for-each body WITH: rendered per row, and a same-named top-level WITH is left alone" {
    const alloc = std.testing.allocator;
    for ([_][]const u8{ "SEQUENTIAL", "PARALLEL" }) |mode| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const tmpl =
            \\LOAD INTO '$B/out_first.csv' AS WITH src AS (SELECT id FROM '$B/a.csv') SELECT COUNT(*) AS n FROM src;
            \\FOR EACH ROW OF ('$B/outer.csv') AS (name) MODE
            \\  LOAD INTO IDENTIFIER('$B/out_' || $name || '.csv') AS
            \\  WITH src AS (SELECT id FROM IDENTIFIER('$B/' || $name || '.csv') WHERE id <> 1)
            \\  SELECT COUNT(*) AS n FROM src;
            \\END FOR;
            \\LOAD INTO '$B/out_last.csv' AS SELECT COUNT(*) AS n FROM src;
        ;
        const script = try std.mem.replaceOwned(u8, alloc, tmpl, "MODE", mode);
        defer alloc.free(script);
        try checkAndRun(alloc, &tmp, script, 4, &.{});
        try expectFile(&tmp, "out_first.csv", "n\n3\n");
        try expectFile(&tmp, "out_a.csv", "n\n2\n");
        try expectFile(&tmp, "out_b.csv", "n\n2\n");
        try expectFile(&tmp, "out_last.csv", "n\n3\n");
    }
}

test "top-level WITH: two statements reusing a CTE name each read their own" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/out_1.csv' AS WITH src AS (SELECT id FROM '$B/a.csv') SELECT COUNT(*) AS n FROM src;
        \\LOAD INTO '$B/out_2.csv' AS WITH src AS (SELECT id FROM '$B/b.csv') SELECT COUNT(*) AS n FROM src;
    , 1, &.{});
    try expectFile(&tmp, "out_1.csv", "n\n3\n");
    try expectFile(&tmp, "out_2.csv", "n\n2\n");
}

test "a WITH declared in a for-each body is not visible after it, to check and run alike" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "id\n1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "outer.csv", .data = "name\na\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.mem.replaceOwned(u8, alloc,
        \\FOR EACH ROW OF ('$B/outer.csv') AS (name)
        \\  LOAD INTO '$B/out.csv' AS WITH src AS (SELECT id FROM '$B/a.csv') SELECT id FROM src;
        \\END FOR;
        \\LOAD INTO '$B/out_2.csv' AS SELECT id FROM src;
    , "$B", base);
    defer alloc.free(script);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var adiag = analyze.Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze.analyze(parena.allocator(), prog, &adiag));
    try std.testing.expect(std.mem.indexOf(u8, adiag.msg, "src") != null);
    var rdiag: Diag = .{};
    try std.testing.expect(std.meta.isError(run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag)));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "src") != null);
}

test "CALL: a nested FOR EACH in a statement function sees its argument and the script PARAMs" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\PARAM tag STRING;
        \\CREATE FUNCTION fan(src) AS BEGIN
        \\  FOR EACH ROW OF ('$B/inner.csv') AS (suffix)
        \\    LOAD INTO IDENTIFIER('$B/' || $tag || '_' || $src || '_' || $suffix || '.csv') AS
        \\    SELECT COUNT(*) AS n, $src AS s, $suffix AS sfx FROM IDENTIFIER('$B/' || $src || '.csv');
        \\  END FOR;
        \\END;
        \\FOR EACH ROW OF ('$B/outer.csv') AS (name)
        \\  CALL fan($name);
        \\END FOR;
    , 1, &[_]ParamArg{.{ .key = "tag", .val = "out" }});
    try expectFile(&tmp, "out_a_one.csv", "n,s,sfx\n3,a,one\n");
    try expectFile(&tmp, "out_b_two.csv", "n,s,sfx\n2,b,two\n");
}

test "LET inside a for-each body is refused by check and run with the same message" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "outer.csv", .data = "name\na\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.mem.replaceOwned(u8, alloc,
        \\FOR EACH ROW OF ('$B/outer.csv') AS (name)
        \\  LET x = 1;
        \\  LOAD INTO '$B/out.csv' AS SELECT $name AS n;
        \\END FOR;
    , "$B", base);
    defer alloc.free(script);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    const want = "LET `x` must be declared at the top level of the script";
    var adiag = analyze.Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze.analyze(parena.allocator(), prog, &adiag));
    try std.testing.expectEqualStrings(want, adiag.msg);
    try std.testing.expectEqual(@as(u32, 2), adiag.pos.?.line);
    var rdiag: Diag = .{};
    try std.testing.expect(std.meta.isError(run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag)));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, want) != null);
}

test "IDENTIFIER names a column per row: SELECT list, WHERE, GROUP BY, ORDER BY, DISTINCT ON, an expression" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "cols.csv", .data = "c\ngrp\nid\n" });
    try checkAndRun(alloc, &tmp,
        \\FOR EACH ROW OF ('$B/cols.csv') AS (c)
        \\  LOAD INTO IDENTIFIER('$B/agg_' || $c || '.csv') AS
        \\  SELECT IDENTIFIER($c), COUNT(*) AS n FROM '$B/a.csv'
        \\  WHERE IDENTIFIER($c) IS NOT NULL GROUP BY IDENTIFIER($c) ORDER BY IDENTIFIER($c) DESC;
        \\  LOAD INTO IDENTIFIER('$B/dist_' || $c || '.csv') AS
        \\  SELECT DISTINCT ON (IDENTIFIER($c)) IDENTIFIER($c), upper(CAST(IDENTIFIER($c) AS STRING)) AS u, $c AS col FROM '$B/a.csv';
        \\END FOR;
    , 1, &.{});
    try expectFile(&tmp, "agg_grp.csv", "grp,n\nb,1\na,2\n");
    try expectFile(&tmp, "agg_id.csv", "id,n\n3,1\n2,1\n1,1\n");
    try expectFile(&tmp, "dist_grp.csv", "grp,u,col\na,A,grp\nb,B,grp\n");
}

test "IDENTIFIER names a column from a PARAM outside any loop" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\PARAM col STRING;
        \\LOAD INTO '$B/out.csv' AS
        \\SELECT IDENTIFIER($col) AS k, SUM(amt) AS s FROM '$B/a.csv' GROUP BY IDENTIFIER($col) ORDER BY k;
    , 1, &[_]ParamArg{.{ .key = "col", .val = "grp" }});
    try expectFile(&tmp, "out.csv", "k,s\na,30\nb,5\n");
}

test "EXCEPT (IDENTIFIER($cols)): a comma list excludes each name, an empty one excludes nothing" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\CREATE FUNCTION slim(ex) AS BEGIN
        \\  LOAD INTO IDENTIFIER('$B/out_' || length($ex) || '.csv') AS SELECT * EXCEPT (IDENTIFIER($ex)) FROM '$B/a.csv' WHERE id = 1;
        \\END;
        \\CALL slim('grp, amt');
        \\CALL slim('');
        \\CALL slim('nope');
    , 1, &.{});
    try expectFile(&tmp, "out_8.csv", "id\n1\n");
    try expectFile(&tmp, "out_0.csv", "id,grp,amt\n1,a,10\n");
    try expectFile(&tmp, "out_4.csv", "id,grp,amt\n1,a,10\n");
}

test "a bare name is a column even when a PARAM or loop variable shares it; `$name` is the binding" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try checkAndRun(alloc, &tmp,
        \\PARAM grp STRING DEFAULT 'b';
        \\LOAD INTO '$B/bare.csv' AS SELECT COUNT(*) AS n FROM '$B/a.csv' WHERE grp = 'a';
        \\LOAD INTO '$B/dollar.csv' AS SELECT COUNT(*) AS n FROM '$B/a.csv' WHERE grp = $grp;
        \\LOAD INTO '$B/both.csv' AS SELECT grp, $grp AS p FROM '$B/a.csv' ORDER BY id;
        \\FOR EACH ROW OF ('$B/outer.csv') AS (grp)
        \\  LOAD INTO IDENTIFIER('$B/loop_' || $grp || '.csv') AS SELECT COUNT(*) AS n, $grp AS lv FROM '$B/a.csv' WHERE grp = 'b';
        \\END FOR;
    , 1, &.{});
    try expectFile(&tmp, "bare.csv", "n\n2\n");
    try expectFile(&tmp, "dollar.csv", "n\n1\n");
    try expectFile(&tmp, "both.csv", "grp,p\na,b\na,b\nb,b\n");
    try expectFile(&tmp, "loop_a.csv", "n,lv\n1,a\n");
    try expectFile(&tmp, "loop_b.csv", "n,lv\n1,b\n");
}

test "DATE, TIMESTAMP, TIME and DECIMAL params bind from text as a CAST reads it, and keep their type" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const script =
        \\PARAM d DATE DEFAULT '2026-01-01';
        \\PARAM t TIMESTAMP DEFAULT '2026-01-01 08:00:00';
        \\PARAM tm TIME DEFAULT '08:00';
        \\PARAM m DECIMAL(10,2) DEFAULT 1.5;
        \\LET x = CAST('1.5' AS DECIMAL(10,2));
        \\LOAD INTO '$B/p.csv' AS SELECT $d AS d, date_add('day', 1, $d) AS d1, $t AS t, $tm AS tm, $m AS m, $x + 1 AS x1;
    ;
    try checkAndRun(alloc, &tmp, script, 1, &.{});
    try expectFile(&tmp, "p.csv", "d,d1,t,tm,m,x1\n2026-01-01,2026-01-02,2026-01-01 08:00:00,08:00:00,1.50,2.50\n");
    try checkAndRun(alloc, &tmp, script, 1, &.{
        .{ .key = "d", .val = "2026-02-01" },
        .{ .key = "t", .val = "2026-02-01" },
        .{ .key = "tm", .val = "10:30:15" },
        .{ .key = "m", .val = "12.345" },
    });
    try expectFile(&tmp, "p.csv", "d,d1,t,tm,m,x1\n2026-02-01,2026-02-02,2026-02-01 00:00:00,10:30:15,12.35,2.50\n");

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), "PARAM d DATE DEFAULT 'nope'; SELECT $d AS d;", &pdiag);
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, run(alloc, prog, .{}, &rdiag));
    try std.testing.expectEqualStrings("PARAM `d`: `nope` is not a date (YYYY-MM-DD)", rdiag.msg);
    var adiag = analyze.Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze.analyze(parena.allocator(), prog, &adiag));
    try std.testing.expectEqualStrings("PARAM `d`: `nope` is not a date (YYYY-MM-DD)", adiag.msg);
    var bdiag: Diag = .{};
    const bound = try parser.parseSource(parena.allocator(), "PARAM d DATE DEFAULT '2026-01-01'; SELECT $d AS d;", &pdiag);
    try std.testing.expectError(error.PlanFailed, run(alloc, bound, .{ .params = &.{.{ .key = "d", .val = "01/02/2026" }} }, &bdiag));
    try std.testing.expect(std.mem.indexOf(u8, bdiag.msg, "PARAM `d`: `01/02/2026` is not a date (YYYY-MM-DD)") != null);
}

test "check validates a literal date unit or strftime format where the columns' types are not known" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const cases = [_]struct { sql: []const u8, bad: ?[]const u8 }{
        .{ .sql = "SELECT date_trunc('fortnight', ts) AS w FROM p.dbo.t;", .bad = "unknown time unit `fortnight`" },
        .{ .sql = "SELECT * FROM p.dbo.t WHERE date_diff('quarter', a, b) > 1;", .bad = "unknown time unit `quarter`" },
        .{ .sql = "WITH c AS (SELECT strftime(ts, '%Q') AS s FROM p.dbo.t) SELECT * FROM c;", .bad = "does not support `%Q`" },
        .{ .sql = "SELECT max(date_add('weekss', 1, ts)) AS m FROM p.dbo.t;", .bad = "unknown time unit `weekss`" },
        .{ .sql = "SELECT date_trunc('week', ts) AS w FROM p.dbo.t;", .bad = null },
        .{ .sql = "SELECT max(date_add('weeks', 1, ts)) AS m FROM p.dbo.t;", .bad = null },
        .{ .sql = "SELECT extract(isodow FROM ts) AS w, quarter(ts) AS q FROM p.dbo.t;", .bad = null },
        .{ .sql = "SELECT extract(quarters FROM ts) AS q FROM p.dbo.t;", .bad = "unknown time unit `quarters`" },
        .{ .sql = "SELECT date_trunc('quarter', ts) AS q FROM p.dbo.t;", .bad = "unknown time unit `quarter`" },
        .{ .sql = "SELECT strftime(ts, '%a %e %b %Y %I:%M %p') AS s FROM p.dbo.t;", .bad = null },
    };
    for (cases) |tc| {
        const src = try std.fmt.allocPrint(a, "CREATE CONNECTION p TYPE sqlserver OPTIONS (host = 'h');\n{s}", .{tc.sql});
        const prog = try parser.parseSource(a, src, &pdiag);
        var d = analyze.Diag{};
        if (tc.bad) |want| {
            try std.testing.expectError(error.AnalyzeFailed, analyze.analyze(a, prog, &d));
            try std.testing.expect(std.mem.indexOf(u8, d.msg, want) != null);
        } else _ = try analyze.analyze(a, prog, &d);
    }
}

test "check and run refuse alike: declarations out of place, bad connection options, sink options no sink reads, PARAM text that is not its type, LETs that cannot fold" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "x\n1\n" });
    const cases = [_][2][]const u8{
        .{ "FOR EACH ROW OF ('$B/a.csv') AS (x)\n  CREATE FUNCTION f(v) AS v;\n  LOAD INTO '$B/o.csv' AS SELECT 1 AS a;\nEND FOR;", "may contain only" },
        .{ "CASE WHEN 1 = 1 THEN PARAM z INT; END CASE;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "PARAM `z` must be declared at the top level" },
        .{ "CASE WHEN 1 = 1 THEN CREATE FUNCTION f(v) AS v; END CASE;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "function `f` must be declared at the top level" },
        .{ "CREATE CONNECTION x TYPE foo OPTIONS (host = 'h');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "unknown connection type `foo`" },
        .{ "LOAD INTO '$B/o.csv' USING stream_load AS SELECT 1 AS a;", "unknown load path `USING stream_load`" },
        .{ "LOAD INTO '$B/o.parquet' WITH (encoding = 'latin1') AS SELECT * FROM '$B/a.csv';", "this sink always writes UTF-8" },
        .{ "LOAD INTO 'smb://fs/share/o.csv' APPEND AS SELECT 1 AS a;", "renamed over the target" },
        .{ "LOAD INTO '$B/o.zip' AS SELECT 1 AS a;", "does not write them" },
        .{ "LOAD INTO '$B/o.zip :: a.csv' AS SELECT 1 AS a;", "does not write them" },
        .{ "LOAD INTO '$B/o.dat' WITH (format = 'parquet') APPEND AS SELECT 1 AS a;", "a parquet file's footer" },
        .{ "LOAD INTO '$B/o.csv' UPSERT ON (a) AS SELECT 1 AS a;", "`UPSERT` needs a table to merge into" },
        .{ "LOAD INTO '$B/o.csv' WITH (bogus = 1) AS SELECT 1 AS a;", "unknown `LOAD INTO` option `bogus`" },
        .{ "LOAD INTO '$B/o.csv.gz' WITH (compression = 'gzip') AS SELECT 1 AS a;", "`compression` is an option of a Parquet file" },
        .{ "LOAD INTO '$B/o.parquet' WITH (compression = 'brotli') AS SELECT 1 AS a;", "unknown Parquet compression `brotli` (snappy, gzip, zstd, none)" },
        .{ "LOAD INTO '$B/o.csv' WITH (encodings = 'plain') AS SELECT 1 AS a;", "`encodings` is an option of a Parquet file" },
        .{ "LOAD INTO '$B/o.avro' WITH (encodings = 'plain') AS SELECT 1 AS a;", "option `encodings` does not apply to an Avro file" },
        .{ "LOAD INTO '$B/o.parquet' WITH (encodings = 'delta') AS SELECT 1 AS a;", "unknown Parquet `encodings = 'delta'` ('auto', the default," },
        .{ "LOAD INTO '$B/o.parquet' WITH (encodings = 1) AS SELECT 1 AS a;", "`encodings` is a quoted name: 'auto'" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO pg.t WITH (encodings = 'plain') AS SELECT * FROM '$B/a.csv';", "option `encodings` does not apply to a postgres target" },
        .{ "PARAM n INT DEFAULT 'abc';\nLOAD INTO '$B/o.csv' AS SELECT $n AS a;", "PARAM `n`: `abc` is not an integer" },
        .{ "LET q = (SELECT COUNT(*) AS c FROM '$B/a.csv');\nLET m = $q + 1;\nLOAD INTO '$B/o.csv' AS SELECT $m AS a;", "LET `m` reads `$q`, a query LET" },
        .{ "LET m = $zz + 1;\nLOAD INTO '$B/o.csv' AS SELECT $m AS a;", "unknown `$zz`" },
        .{ "FOR EACH ROW OF (SELECT x FROM '$B/a.csv' WHERE 1 = 0) AS (x)\n  LET y = 1;\n  LOAD INTO '$B/o.csv' AS SELECT 1 AS a;\nEND FOR;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "LET `y` must be declared at the top level" },
        .{ "CREATE FUNCTION p(v) AS BEGIN\n  LOAD INTO '$B/o.csv' AS SELECT 1 AS a;\n  LET y = 1;\nEND;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "LET `y` must be declared at the top level" },
        .{ "PARAM a INT DEFAULT 2;\nPARAM a INT DEFAULT 3;\nLOAD INTO '$B/o.csv' AS SELECT $a AS a;", "duplicate PARAM `a`" },
        .{ "LET a = 1;\nLET a = 2;\nLOAD INTO '$B/o.csv' AS SELECT $a AS a;", "duplicate LET `a`" },
        .{ "PARAM n INT DEFAULT 5;\nCASE $n WHEN 5 THEN LOAD INTO '$B/o.csv' AS SELECT 1 AS a; WHEN 'x' THEN LOAD INTO '$B/o.csv' AS SELECT 2 AS a; END CASE;", "CASE pattern 'x' is not int" },
        .{ "CREATE CONNECTION db TYPE sqlserver OPTIONS (host = 'h', auth = 'ntlm', tls = 'off');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "requires an encrypted channel" },
        .{ "CREATE CONNECTION sr TYPE starrocks OPTIONS (host = '127.0.0.1', user = 'u', password = 'p', database = 'd', load_size = 'abc');\nLOAD INTO sr.t AS SELECT 1 AS a;", "`load_size` must be a positive size like '128MB', not 'abc'" },
        .{ "CREATE CONNECTION sr TYPE starrocks OPTIONS (host = '127.0.0.1', user = 'u', password = 'p', database = 'd', compression = 'lz4');\nLOAD INTO sr.t AS SELECT 1 AS a;", "`compression` must be 'none' or 'gzip', not 'lz4'" },
        .{ "CREATE CONNECTION sr TYPE doris OPTIONS (host = '127.0.0.1', user = 'u', password = 'p');\nLOAD INTO sr.t AS SELECT 1 AS a;", "doris connection needs a `database`" },
        .{ "CREATE CONNECTION sr TYPE starrocks OPTIONS (host = '127.0.0.1', user = 'u', password = 'p', database = 'd', buckets = 'x');\nLOAD INTO sr.t AS SELECT 1 AS a;", "invalid integer config value" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1');\nLOAD INTO h.t AS SELECT 1 AS a;", "unsupported sink connector `http`" },
        .{ "CREATE CONNECTION f TYPE ftp OPTIONS (host = 'h', bogus = 1);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "ftp connection `f`: unknown option `bogus`" },
        .{ "CREATE CONNECTION f TYPE sftp OPTIONS (port = 22);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "sftp connection `f` needs a `host`" },
        .{ "CREATE CONNECTION f TYPE sftp OPTIONS (host = 'h', port = 99999);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "sftp connection `port` is out of range" },
        .{ "CREATE CONNECTION f TYPE smb OPTIONS (host = 'h', auth = 'basic');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "`auth` is kerberos or ntlm, not `basic`" },
        .{ "CREATE CONNECTION f TYPE smb OPTIONS (host = 'h', auth = 'kerberos', user = 'me');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "Kerberos needs the `realm`" },
        .{ "SELECT * FROM nope.t;", "unknown connection `nope` in read" },
        .{ "CREATE CONNECTION sr TYPE starrocks OPTIONS (host = '127.0.0.1', user = 'u', password = 'p', database = 'd', port = 99999);\nLOAD INTO sr.t AS SELECT 1 AS a;", "starrocks connection `port` is out of range" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', user = 'u', password = 'p', database = 'd');\nLOAD INTO pg.t UPSERT AS SELECT * FROM '$B/a.csv';", "a bare `UPSERT` infers the primary key from the source" },
        .{ "PARAM n INT DEFAULT 1;\nTHROW 'boom' WHEN $n > 'x';\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "THROW condition: `x` is not a valid int literal" },
        .{ "THROW 1 / 0 WHEN true;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "THROW message: division by zero" },
        .{ "PARAM n INT DEFAULT 1;\nCASE WHEN $n = 'x' THEN LOAD INTO '$B/o.csv' AS SELECT 1 AS a; END CASE;", "CASE guard: `x` is not a valid int literal" },
        .{ "PARAM n INT DEFAULT 1;\nCASE $n WHEN 1 / 0 THEN LOAD INTO '$B/o.csv' AS SELECT 1 AS a; END CASE;", "CASE pattern: division by zero" },
        .{ "PRINT 1 + 'a';\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "PRINT: arithmetic needs numeric operands, got 1 (int) and 'a' (string)" },
        .{ "FOR EACH ROW OF (SELECT x FROM '$B/a.csv') AS (x)\n  THROW 'e' WHEN $x = 0;\n  LOAD INTO '$B/o.csv' AS SELECT 1 AS a;\nEND FOR;", "THROW condition: cannot compare `$x` (string) with 0 (int) — CAST one side to the other's type (`$x` is a loop variable, a STRING unless the loop declares its type, as `AS (x INT)`)" },
        .{ "FOR EACH ROW OF (SELECT x FROM '$B/a.csv') AS (x)\n  CASE WHEN $x > 0 THEN LOAD INTO '$B/o.csv' AS SELECT 1 AS a; END CASE;\nEND FOR;", "CASE guard: cannot compare `$x` (string) with 0 (int)" },
        .{ "CREATE FUNCTION p(v) AS BEGIN\n  PRINT $v + 1;\n  LOAD INTO '$B/o.csv' AS SELECT 1 AS a;\nEND;\nCALL p(1);", "PRINT: arithmetic needs numeric operands, got `$v` (string) and 1 (int); `||` joins text (`$v` is a parameter of the function, a STRING unless it declares its type, as `v INT`)" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT x FROM '$B/a.csv' a WHERE NOT EXISTS (SELECT 1 FROM '$B/a.csv' b WHERE b.x = y);", "unknown field `y` in a subquery: a name written without a table there is the subquery's own; if `y` is the outer query's, write it with that table's alias (`t.y`)" },
        .{ "PRINT 1 / 0;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "PRINT: division by zero" },
        .{ "CREATE FUNCTION f(a) AS BEGIN\n  LOAD INTO '$B/o.csv' AS SELECT $a AS a;\nEND;\nCALL f(1 / 0);", "CALL f: argument `a`: division by zero" },
        .{ "PARAM n STRING DEFAULT upper('x');\nLOAD INTO '$B/o.csv' AS SELECT $n AS a;", "param default must be a literal" },
        .{ "LET q = (SELECT x, x AS y FROM '$B/a.csv');\nLOAD INTO '$B/o.csv' AS SELECT $q AS a;", "LET `q`: must produce exactly one column, got 2" },
        .{ "FOR EACH ROW OF (SELECT x FROM '$B/a.csv' WHERE 1 = 0) AS (x)\n  LOAD INTO '$B/o.csv' WITH (bogus = 1) AS SELECT 1 AS a;\nEND FOR;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "unknown `LOAD INTO` option `bogus`" },
        .{ "CASE WHEN 1 = 0 THEN LOAD INTO '$B/o.xlsx' WITH (sheet = 'a/b') AS SELECT 1 AS a; END CASE;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "cannot hold any of" },
        .{ "CREATE FUNCTION p(v) AS BEGIN\n  LOAD INTO '$B/o.csv' USING stream_load AS SELECT 1 AS a;\nEND;\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "unknown load path `USING stream_load`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' a JOIN '$B/a.csv' b ON a.x = b.x WITH (join_order = 'bad');", "join_order is 'auto' or 'written'" },
        .{ "LOAD INTO '$B/o.csv' WITH (jobs = 2) AS SELECT * FROM '$B/a.csv';", "unknown `LOAD INTO` option `jobs`" },
        .{ "LOAD INTO '$B/o.csv' WITH (split = 'x') AS SELECT * FROM '$B/a.csv';", "unknown `LOAD INTO` option `split`" },
        .{ "LOAD INTO '$B/o.csv' WITH (label_prefix = 'x') AS SELECT * FROM '$B/a.csv';", "option `label_prefix` does not apply to a CSV file" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO pg.t WITH (delimiter = ';') AS SELECT * FROM '$B/a.csv';", "option `delimiter` does not apply to a postgres target" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO pg.t WITH (table_lock = false) AS SELECT * FROM '$B/a.csv';", "`table_lock` applies to a sqlserver table" },
        .{ "CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO ms.t WITH (table_lock = false) REPLACE AS SELECT * FROM '$B/a.csv';", "`table_lock` applies to an APPEND" },
        .{ "CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO ms.t WITH (table_lock = 'maybe') AS SELECT * FROM '$B/a.csv';", "`table_lock` is true or false, not `maybe`" },
        .{ "LOAD INTO '$B/o.csv' WITH (primary_key = 'x') AS SELECT * FROM '$B/a.csv';", "option `primary_key` does not apply to a CSV file" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO pg.t UPSERT ON (x) WITH (primary_key = 'x') AS SELECT * FROM '$B/a.csv';", "`primary_key` applies to a REPLACE or APPEND: an UPSERT's table takes its keys from `ON (...)`" },
        .{ "CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO ms.t REPLACE WITH (primary_key = 'x') AS SELECT * FROM '$B/a.csv';", "`primary_key` applies to a postgres or mysql table" },
        .{ "CREATE CONNECTION my TYPE mysql OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO my.t WITH (primary_key = 'x, x') AS SELECT * FROM '$B/a.csv';", "`primary_key = 'x, x'` names `x` twice" },
        .{ "CREATE CONNECTION my TYPE mysql OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO my.t WITH (primary_key = 'x,') AS SELECT * FROM '$B/a.csv';", "names an empty column" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' WITH (delimeter = ';');", "unknown read option `delimeter`: a CSV read takes" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' WITH (sheet = 'a');", "read option `sheet` does not apply to a CSV read" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' UNION ALL SELECT * FROM '$B/a.csv' WITH (nope = 1);", "unknown read option `nope`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' WITH (max_build = '1GB');", "`max_build` is an option of a JOIN clause" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nLOAD INTO '$B/o.csv' AS SELECT * FROM pg.t WITH (fetch_size = 10);", "unknown read option `fetch_size`: a SQL table read takes split, splits, split_kind" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1');\nLOAD INTO '$B/o.csv' AS SELECT * FROM h.GET('/x', a = 1) WITH (itmes = 'data');", "unknown read option `itmes`: a REST read" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (method = 'fetch');", "REST option `method` is one of get, post, put, patch or delete (given 'fetch')" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT env('PATH') AS p;", "`env()` reads the environment only in a LET or a connection option" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1', auth = 'header', header_name = 'X-K', header_value = $nope);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "connection `h`: `header_value = $nope` names no PARAM or LET" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', database = 'd', password = '${1 +}');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "connection `pg`: `password`:" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (paginate = 'pages');", "REST option `paginate` is one of none, page, offset or cursor (given 'pages')" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (method = 'post', body = 'a=1', body_type = 'jsn');", "REST option `body_type` is `form` or `json` (given 'jsn')" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (stop_short = 'yes');", "REST option `stop_short` is a flag: write it bare, or `= true` / `= false`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (page_size = 0);", "REST option `page_size` must be at least 1 (given 0)" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (max_pages = 'ten');", "REST option `max_pages` takes a whole number (given 'ten')" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (body = 'a=1');", "a REST read with a `body` sends it with `method = 'post'`, `'put'` or `'patch'`, not the default GET" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (method = 'DELETE', body = 'a=1');", "a REST read with a `body` sends it with `method = 'post'`, `'put'` or `'patch'`, not delete" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (header = 'X-Key abc');", "REST option `header` takes one header, as 'Name: value'" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (header = 'X-H0: v', header = 'X-H1: v', header = 'X-H2: v', header = 'X-H3: v', header = 'X-H4: v', header = 'X-H5: v', header = 'X-H6: v', header = 'X-H7: v', header = 'X-H8: v', header = 'X-H9: v', header = 'X-H10: v', header = 'X-H11: v', header = 'X-H12: v', header = 'X-H13: v', header = 'X-H14: v', header = 'X-H15: v', header = 'X-H16: v');", "a REST read sends at most 16 `header` options" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (retry_statuses = '404,99');", "REST option `retry_statuses` takes status codes from 100 to 599" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (items = 3);", "REST option `items` takes a quoted string (given 3)" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') WITH (paging_in = 'sideways');", "REST option `paging_in` is `query` or `body` (given 'sideways')" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') PAGINATE BY page (total = 'n', total_rows = 'm');", "takes one of `total_field` (a count of pages) and `total_rows_field` (a count of rows), not both" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') PAGINATE BY page WITH (paging_in = 'body');", "`paging_in = 'body'` needs a method that sends a body" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM HTTP('http://127.0.0.1/x') PAGINATE BY page WITH (method = 'post', body_type = 'json', body = '[1]');", "a JSON `body` that pages takes its page values as keys, so it must be one JSON object" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1') WITH (pgsize = 2);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "connection `h`: unknown REST option `pgsize`" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1') WITH (method = 'fetch');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "connection `h`: REST option `method` is one of get, post, put, patch or delete" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1') WITH (method = 'get');\nLOAD INTO '$B/o.csv' AS SELECT * FROM h.GET('/x') WITH (body = 'a=1');", "a REST read with a `body` sends it with `method = 'post'`" },
        .{ "LOAD INTO '$B/o.csv' SPLIT BY (x) AS SELECT * FROM '$B/a.csv';", "`SPLIT BY` cuts a SQL table read into key ranges" },
        .{ "LOAD INTO '$B/o.csv' SPLIT BY (nope) JOBS 2 AS WITH b AS (SELECT * FROM '$B/a.csv') SELECT * FROM b;", "`SPLIT BY` cuts a SQL table read into key ranges" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', bogus = 'x');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "postgres connection `pg`: unknown option `bogus`" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (database = 'd');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "postgres connection `pg` needs a `host`" },
        .{ "CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = 'h', auth = 'kerberos', user = 'me', tls = 'require');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "`auth = 'kerberos'` needs the `realm`" },
        .{ "PRINT 1;\nFOR EACH ROW OF (SELECT 1 AS a) AS (a, b)\n  PRINT $a;\nEND FOR;", "returns fewer columns than loop variables (1 for 2)" },
        .{ "PRINT 1;\nFOR EACH ROW OF ($j) AS (x)\n  PRINT $x;\nEND FOR;", "for-each: `j` is not a JSON param" },
        .{ "FOR EACH ROW OF (SELECT x FROM '$B/a.csv') AS (x)\n  LOAD INTO '$B/o_${x:lower}.csv' AS SELECT 1 AS a;\nEND FOR;", "`${x:lower}`: unexpected trailing input" },
        .{ "PRINT 1;\nSELECT t.nope FROM '$B/a.csv' t;", "unknown field `nope`" },
        .{ "PRINT 1;\nSELECT IDENTIFIER('nope') FROM '$B/a.csv';", "unknown field `nope`" },
        .{ "PRINT 1;\nSELECT * FROM '$B/a.csv' p JOIN '$B/a.csv' q ON p.nope = q.x;", "unknown column `p.nope`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' p JOIN '$B/a.csv' q ON p.x = q.x WITH (max_build = 'lots');", "bad max_build `lots`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' p JOIN '$B/a.csv' q ON p.x = q.x WITH (max_build = 0);", "max_build must be positive" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' p JOIN '$B/a.csv' q ON p.x = q.x WITH (join_pushdown = 'maybe');", "`join_pushdown` is true or false" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' p JOIN '$B/a.csv' q ON p.x = q.x WITH (join_pushdown = 2);", "`join_pushdown` is true or false" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' WITH (join_pushdown = false);", "`join_pushdown` is an option of a JOIN clause" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', join_pushdown = 'maybe');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "postgres connection `pg`: `join_pushdown` is true or false" },
        .{ "CREATE CONNECTION my TYPE mysql OPTIONS (host = '127.0.0.1', join_pushdown = 3);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "mysql connection `my`: `join_pushdown` is true or false" },
        .{ "CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = '127.0.0.1', join_pushdown = 'sometimes');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "sqlserver connection `ms`: `join_pushdown` is true or false" },
        .{ "CREATE CONNECTION sr TYPE starrocks OPTIONS (host = '127.0.0.1', join_pushdown = false);\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "starrocks connection `sr`: unknown option `join_pushdown`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM range('a', 3);", "RANGE bounds must be integer literals" },
        .{ "CREATE CONNECTION f TYPE sftp OPTIONS (host = 'h');\nLOAD INTO '$B/o.csv' AS SELECT * FROM f.t;", "unsupported source connector `sftp`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/a.csv' UNION ALL BY NAME SELECT * FROM '$B/a.csv' WITH (schema_from = 'nope');", "`schema_from = 'nope'` names none of the union's source tables" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (url = 'http://127.0.0.1');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "http connection `h`: unknown attribute `url`" },
        .{ "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1', auth = 'bearer');\nLOAD INTO '$B/o.csv' AS SELECT 1 AS a;", "http connection `h`: auth 'bearer' needs a `token`" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT x, LAG(x, 1, 'no') OVER (ORDER BY x) AS l FROM '$B/a.csv';", "LAG/LEAD default does not fit `x`" },
        .{ "PRINT 1;\nCALL nope(1);", "CALL: no function named `nope`" },
        .{ "CREATE FUNCTION f(a) AS a + 1;\nCALL f(1);", "`f` is a scalar function" },
        .{ "CREATE FUNCTION f(a) RETURNS TABLE AS SELECT $a AS x;\nCALL f(1);", "`f` is a table function" },
        .{ "CREATE FUNCTION f(a) AS BEGIN\n  PRINT $a;\nEND;\nCALL f(1, 2);", "`f` expects 1 argument(s), got 2" },
        .{ "FOR EACH ROW OF (SELECT x FROM '$B/a.csv' WHERE 1 = 0) AS (x)\n  CALL nope($x);\nEND FOR;", "CALL: no function named `nope`" },
        .{ "LET x = 1;\nPARAM x INT DEFAULT 2;\nLOAD INTO '$B/o.csv' AS SELECT $x AS a;", "`x` is declared twice: LET and PARAM share one name space" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT p.x FROM '$B/a.csv' p WHERE EXISTS (SELECT 1 FROM '$B/a.csv' q WHERE CAST(q.x AS string) = p.x);", "a correlated subquery compares `x` (int) with a column of its own (string)" },
        .{ "LOAD INTO '$B/o.csv' AS SELECT p.x, (SELECT count(*) FROM '$B/a.csv' q WHERE CAST(q.x AS string) = p.x) AS n FROM '$B/a.csv' p;", "a correlated subquery compares `x` (int) with a column of its own (string)" },
        .{ "DELETE FROM '$B/a.zip :: a.csv' WHERE x = 1;", "`DELETE FROM` writes the file again, and a file inside an archive is only read" },
        .{ "DELETE FROM 'ftp://127.0.0.1/a.csv' WHERE x = 1;", "`DELETE FROM` writes the file again, and basalt does not write to ftp" },
        .{ "CREATE CONNECTION f TYPE sftp OPTIONS (host = 'h');\nDELETE FROM f.t WHERE x = 1;", "unsupported source connector `sftp`" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nDELETE FROM pg.t WHERE sha256(region) = 'x';", "DELETE FROM t: `sha256(region) = 'x'` cannot be sent to postgres as written" },
        .{ "UPDATE '$B/a.csv.zst' SET x = 1;", "`UPDATE` writes the file again, and basalt writes no zstd" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nUPDATE pg.t SET region = sha256(region);", "UPDATE t: `sha256(region)` cannot be sent to postgres as written" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nUPDATE pg.t d SET x = 1 FROM '$B/a.csv' k WHERE k.x > d.x;", "`UPDATE ... FROM` matches the source's rows to the table's by equalities" },
        .{ "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', database = 'd');\nDELETE FROM pg.t d WHERE EXISTS (SELECT 1 FROM '$B/a.csv' k WHERE k.x > d.x);", "`DELETE FROM` takes IN / EXISTS subqueries correlated by equalities between their columns and the table's" },
    };
    for (cases) |c| try expectRefusedAlike(alloc, &tmp, c[0], c[1]);
}

/// A TLS server that ends every handshake with the `no_application_protocol`
/// alert, as one serving no HTTP/2 answers a client offering only `h2`, keeping
/// the first thing a client sent it (a whole TLS record when it begins one).
const NoH2Server = struct {
    server: std.net.Server,
    done: std.atomic.Value(bool) = .init(false),
    first: [8192]u8 = undefined,
    len: usize = 0,

    fn loop(self: *NoH2Server) void {
        while (true) {
            const c = self.server.accept() catch return;
            defer c.stream.close();
            if (self.done.load(.acquire)) return;
            var buf: [8192]u8 = undefined;
            var n: usize = 0;
            while (n < buf.len) {
                const k = c.stream.read(buf[n..]) catch break;
                if (k == 0) break;
                n += k;
                if (n >= 5 and (buf[0] != 0x16 or n >= 5 + std.mem.readInt(u16, buf[3..5], .big))) break;
            }
            if (self.len == 0) {
                @memcpy(self.first[0..n], buf[0..n]);
                self.len = n;
            }
            c.stream.writeAll(&.{ 0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 120 }) catch {};
        }
    }
};

test "a StarRocks or Doris connection with arrow_flight_port under tls passes check, and its run opens TLS offering HTTP/2 by ALPN, never its login in cleartext, naming a server that serves no HTTP/2" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_][2][]const u8{ .{ "starrocks", "require" }, .{ "doris", "insecure" } }) |kind| {
        var srv = NoH2Server{ .server = try (try std.net.Address.parseIp("127.0.0.1", 0)).listen(.{ .reuse_address = true }) };
        defer srv.server.deinit();
        const th = try std.Thread.spawn(.{}, NoH2Server.loop, .{&srv});
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const script = try std.fmt.allocPrint(parena.allocator(),
            \\CREATE CONNECTION sr TYPE {s} OPTIONS (host = '127.0.0.1', user = 'u', password = 'pw-not-on-the-wire', database = 'd', arrow_flight_port = {d}, tls = '{s}');
            \\LOAD INTO '{s}/o.csv' AS SELECT * FROM sr.t;
        , .{ kind[0], srv.server.listen_address.getPort(), kind[1], base });
        var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
        var adiag = analyze.Diag{};
        _ = try analyze.analyze(parena.allocator(), prog, &adiag);
        var rdiag: Diag = .{};
        const failed = if (run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag)) |_| false else |_| true;
        srv.done.store(true, .release);
        if (std.net.tcpConnectToAddress(srv.server.listen_address)) |s| s.close() else |_| {}
        th.join();
        try std.testing.expect(failed);
        const sent = srv.first[0..srv.len];
        try std.testing.expect(sent.len > 5 and sent[0] == 0x16);
        try std.testing.expect(std.mem.indexOf(u8, sent, "\x00\x10\x00\x05\x00\x03\x02h2") != null);
        try std.testing.expect(std.mem.indexOf(u8, sent, "pw-not-on-the-wire") == null);
        try std.testing.expect(std.mem.indexOf(u8, sent, "PRI * HTTP/2.0") == null);
        if (std.mem.indexOf(u8, rdiag.msg, "did not choose HTTP/2 by ALPN") == null) {
            std.debug.print("got: {s}\n", .{rdiag.msg});
            return error.TestUnexpectedResult;
        }
    }
}

test "check and run refuse alike a LET bound on the command line" {
    const alloc = std.testing.allocator;
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), "LET x = 1;\nSELECT $x AS a;", &pdiag);
    var adiag = analyze.Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze.analyzeWith(parena.allocator(), prog, &.{.{ .name = "x", .value = "2" }}, &adiag));
    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, run(alloc, prog, .{ .params = &.{.{ .key = "x", .val = "2" }}, .log = .{ .quiet = true } }, &rdiag));
    try std.testing.expectEqualStrings(adiag.msg, rdiag.msg);
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "is a LET, not a PARAM") != null);
}

test "a PARAM DEFAULT may be a negative number" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\PARAM n INT DEFAULT -5;
        \\PARAM f FLOAT DEFAULT -2.5;
        \\LOAD INTO '{s}/out.csv' AS SELECT $n AS n, $f AS f;
    , .{base});
    defer alloc.free(script);
    const got = try runScript(alloc, &tmp, script, &.{});
    defer alloc.free(got);
    try std.testing.expectEqualStrings("n,f\n-5,-2.5\n", got);
}

test "a Parquet sink's `compression` picks gzip, zstd or no codec, and the file reads back whole" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_][]const u8{ "'gzip'", "none", "'snappy'", "'zstd'" }) |c| {
        const script = try std.fmt.allocPrint(alloc,
            \\LOAD INTO '{s}/p.parquet' WITH (compression = {s}) AS SELECT range AS id, 'n' || CAST(range % 7 AS VARCHAR) AS s FROM RANGE(5000);
            \\LOAD INTO '{s}/out.csv' AS SELECT COUNT(*) AS n, SUM(id) AS t, COUNT(DISTINCT s) AS d FROM '{s}/p.parquet';
        , .{ base, c, base, base });
        defer alloc.free(script);
        const got = try runScript(alloc, &tmp, script, &.{});
        defer alloc.free(got);
        try std.testing.expectEqualStrings("n,t,d\n5000,12497500,7\n", got);
    }
}

test "a JSON PARAM's paths bind from -p in a batch run, a missing key is an error, a string DEFAULT is the fallback" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\PARAM job JSON;
        \\PARAM cfg JSON DEFAULT '{{"n":9}}';
        \\LOAD INTO '{s}/out.csv' AS SELECT $job.a.b AS b, $job.n + $cfg.n AS n;
    , .{base});
    defer alloc.free(script);
    const got = try runScript(alloc, &tmp, script, &.{.{ .key = "job", .val = "{\"a\":{\"b\":\"x\"},\"n\":5}" }});
    defer alloc.free(got);
    try std.testing.expectEqualStrings("b,n\nx,14\n", got);

    try std.testing.expectError(error.PlanFailed, runScript(alloc, &tmp, script, &.{.{ .key = "job", .val = "{\"n\":5}" }}));
}

test "a FOR EACH over a JSON PARAM iterates its string DEFAULT; one given nothing is missing unless read with ?." {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\PARAM rows JSON DEFAULT '[{{"x":"a"}},{{"x":"b"}}]';
        \\FOR EACH ROW OF ($rows) AS (x)
        \\  LOAD INTO '{s}/out_${{x}}.csv' AS SELECT '${{x}}' AS v;
        \\END FOR;
    , .{base});
    defer alloc.free(script);
    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var rdiag: Diag = .{};
    _ = try run(alloc, prog, .{ .log = .{ .quiet = true } }, &rdiag);
    try expectFile(&tmp, "out_b.csv", "v\nb\n");

    const bare = try parser.parseSource(parena.allocator(), "PARAM rows JSON;\nFOR EACH ROW OF ($rows) AS (x)\n  PRINT $x;\nEND FOR;", &pdiag);
    try std.testing.expectError(error.PlanFailed, run(alloc, bare, .{ .log = .{ .quiet = true } }, &rdiag));
    try std.testing.expectEqualStrings("missing required param `rows`", rdiag.msg);
    try std.testing.expectEqual(@as(u32, 2), rdiag.pos.?.line);

    const optional = try parser.parseSource(parena.allocator(), "PARAM rows JSON;\nFOR EACH ROW OF ($rows?.items) AS (x)\n  PRINT $x;\nEND FOR;\nPRINT 'done';", &pdiag);
    _ = try run(alloc, optional, .{ .log = .{ .quiet = true } }, &rdiag);
}

test "an EXPLAIN statement's analyze error keeps check's position" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id\n1\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "PRINT 'x';\nEXPLAIN SELECT id FROM '{s}/in.csv'\nWHERE nope > 1;", .{base});
    defer alloc.free(script);

    var parena = std.heap.ArenaAllocator.init(alloc);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(parena.allocator(), script, &pdiag);
    var adiag = analyze.Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze.analyze(parena.allocator(), prog, &adiag));
    var rdiag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = run(alloc, prog, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag);
    const out = try cap.end(alloc);
    defer alloc.free(out);
    try std.testing.expectError(error.PlanFailed, res);
    try std.testing.expectEqualStrings(adiag.msg, rdiag.msg);
    try std.testing.expectEqual(adiag.pos.?, rdiag.pos.?);
}

test "functions inlined into each other past 1000 levels are refused by check and run, never a stack overflow" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const body = "+1" ** 900;
    const script = "CREATE FUNCTION f0(x) AS x" ++ body ++ ";\n" ++
        "CREATE FUNCTION f1(x) AS f0(x)" ++ body ++ ";\n" ++
        "CREATE FUNCTION f2(x) AS f1(x)" ++ body ++ ";\n" ++
        "SELECT f2(1) AS v;";
    try expectRefusedAlike(alloc, &tmp, script, "with its functions inlined, the expression nests more than 1000 levels deep");
}

test "a buffered read frees what it drained once written, so a loop's twenty rows peak as one does" {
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
            \\  LOAD INTO '$B/out.csv' AS SELECT k, v FROM '$B/data.csv' WITH (buffer);
            \\END FOR;
        , "$B", base);
        defer alloc.free(script);
        var pa = PeakAlloc{};
        var diag: Diag = .{};
        _ = try exec(pa.allocator(), script, .{ .threads = 1, .log = .{ .quiet = true } }, &diag);
        peak.* = pa.peak.load(.monotonic);
    }
    const out = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
    defer alloc.free(out);
    try std.testing.expectEqualStrings(csv.items, out);
    try std.testing.expect(peaks[1] < peaks[0] * 2);
}

test "a one-key join indexed in slots gives the rows, in the order, a two-key join's table gives, serial and on lanes, past the parallel build" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var l = std.array_list.Managed(u8).init(alloc);
    defer l.deinit();
    try l.appendSlice("id,k,d,z\n");
    for (0..30000) |i| {
        if (i % 97 == 0) {
            try l.writer().print("{d},,,1\n", .{i});
        } else try l.writer().print("{d},{d},{d}.0,1\n", .{ i, (i * 7919) % 90000, (i * 31) % 500 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "l.csv", .data = l.items });
    var r = std.array_list.Managed(u8).init(alloc);
    defer r.deinit();
    try r.appendSlice("k,tag,d,z\n");
    for (0..100000) |i| {
        if (i % 1000 == 1) {
            try r.writer().print(",null{d},,1\n", .{i});
        } else try r.writer().print("{d},t{d},{d},1\n", .{ i % 70000, i, i % 500 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "r.csv", .data = r.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const pairs = [_][2][]const u8{
        .{ "SELECT a.id, b.tag FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k", "SELECT a.id, b.tag FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.k = b.k AND a.z = b.z" },
        .{ "SELECT a.id, b.tag FROM '$B/l.csv' a LEFT JOIN '$B/r.csv' b ON a.k = b.k", "SELECT a.id, b.tag FROM '$B/l.csv' a LEFT JOIN '$B/r.csv' b ON a.k = b.k AND a.z = b.z" },
        .{ "SELECT count(*) AS n, sum(b.k) AS s, min(b.tag) AS t FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.d = b.d", "SELECT count(*) AS n, sum(b.k) AS s, min(b.tag) AS t FROM '$B/l.csv' a JOIN '$B/r.csv' b ON a.d = b.d AND a.z = b.z" },
        .{ "SELECT a.id FROM '$B/l.csv' a WHERE EXISTS (SELECT 1 FROM '$B/r.csv' b WHERE b.k = a.k)", "SELECT a.id FROM '$B/l.csv' a WHERE EXISTS (SELECT 1 FROM '$B/r.csv' b WHERE b.k = a.k AND b.z = a.z)" },
    };
    for (pairs) |pr| for ([_]usize{ 1, 4 }) |threads| {
        var outs: [2][]u8 = undefined;
        var n: usize = 0;
        defer for (outs[0..n]) |o| alloc.free(o);
        for (pr) |tmpl| {
            const q = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
            defer alloc.free(q);
            const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
            defer alloc.free(script);
            var rdiag: Diag = .{};
            _ = exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag) catch |e| {
                std.debug.print("{s}\n{s}\n", .{ q, rdiag.msg });
                return e;
            };
            outs[n] = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 26);
            n += 1;
        }
        try std.testing.expect(std.mem.count(u8, outs[0], "\n") > 1);
        try std.testing.expectEqualStrings(outs[1], outs[0]);
    };
}

test "a '${param}' path names its file in a LET query, a scalar subquery and a FOR EACH discovery, as in a FROM" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makeDir("d");
    try tmp.dir.writeFile(.{ .sub_path = "d/t.csv", .data = "x\n1\n2\n3\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\PARAM dir STRING DEFAULT '{s}/d';
        \\LET n = (SELECT count(*) AS n FROM '${{dir}}/t.csv');
        \\SELECT $n AS let_n, (SELECT max(x) FROM '${{dir}}/t.csv') AS sub_max;
        \\FOR EACH ROW OF (SELECT sum(x) AS s FROM '${{dir}}/t.csv') AS (s)
        \\  SELECT $s AS loop_s;
        \\END FOR;
    , .{base});
    defer alloc.free(script);
    const printed = try runToStdout(alloc, tmp.dir, script, .{ .stdout_format = .csv, .log = .{ .quiet = true, .summary = .none } });
    defer alloc.free(printed);
    try std.testing.expectEqualStrings("let_n,sub_max\n3,3\nloop_s\n6\n", printed);
}

test "execute_on is refused before it runs for a connection the script does not declare, one that is no database, or the wrong arguments" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try expectRefusedAlike(alloc, &tmp, "CALL execute_on('nope', $$SELECT 1$$);", "unknown connection `nope` in execute_on");
    try expectRefusedAlike(alloc, &tmp, "CREATE CONNECTION h TYPE http OPTIONS (base_url = 'http://127.0.0.1:1');\nCALL execute_on('h', $$SELECT 1$$);", "`h` is a http connection");
    try expectRefusedAlike(alloc, &tmp, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = 1, user = 'u', password = 'p', database = 'd');\nCALL execute_on('pg');", "`execute_on` takes 2 arguments, not 1");
    try expectRunRefuses(alloc, &tmp, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = 1, user = 'u', password = 'p', database = 'd');\nCALL execute_on('pg', 42);", 1, "takes the SQL to run as text");
}

test "a WHERE over Parquet string columns read as dictionary codes keeps the rows an NDJSON copy keeps, dictionary and PLAIN chunks alike, serial and on lanes, and EXPLAIN ANALYZE counts the rows answered per entry" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const spill_dir = try std.fs.path.join(a, &.{ base, "spill" });
    const T = basalt.types.Type;
    const st = T.init(.string).asNullable();
    const schema = basalt.types.Schema{ .fields = &.{
        .{ .name = "id", .ty = T.init(.int).asNullable() },
        .{ .name = "s", .ty = st },
        .{ .name = "u", .ty = st },
        .{ .name = "g", .ty = st },
        .{ .name = "v", .ty = T.init(.int).asNullable() },
    } };
    const pool = [_]?[]const u8{ null, "", "a", "ab", "abc", "b", "%", "_", "a%c", "a_c", "\\", "a\\b", "é", "ÉA", "日本", "google.com", "x.google.y", "zz", "a ", " a" };
    {
        var w = try basalt.pqwrite.Writer.open(a, try std.fs.path.join(a, &.{ base, "in.parquet" }), schema, .snappy, .truncate);
        w.group_rows = 3000;
        var cols: [5]basalt.column.Builder = undefined;
        for (&cols, schema.fields) |*c, f| c.* = basalt.column.Builder.init(a, f.ty);
        var prng = std.Random.DefaultPrng.init(0x5eed);
        const r = prng.random();
        const n = 24_000;
        for (0..n) |i| {
            try cols[0].append(.{ .int = @intCast(i) });
            try cols[1].append(if (pool[r.uintLessThan(usize, pool.len)]) |x| .{ .string = x } else .null);
            const u: basalt.op.Value = if (i % 41 == 0) .null else if (i < n / 2) .{ .string = try std.fmt.allocPrint(a, "u{d}", .{r.uintLessThan(usize, 50)}) } else .{ .string = try std.fmt.allocPrint(a, "w-{d}", .{i}) };
            try cols[2].append(u);
            try cols[3].append(.{ .string = ([_][]const u8{ "p", "q", "r", "é" })[i % 4] });
            try cols[4].append(.{ .int = @intCast(i % 7) });
        }
        var done: [5]basalt.column.Column = undefined;
        for (&done, &cols) |*d, *c| d.* = try c.finish();
        try w.writeBatch(a, .{ .schema = &schema, .columns = &done, .len = n });
        try w.close();
    }
    try tmp.dir.writeFile(.{ .sub_path = "dim.csv", .data = "s,n\na,1\nab,2\nabc,3\na%c,4\nb,5\n" });
    try tmp.dir.writeFile(.{ .sub_path = "dim2.csv", .data = "g,m\np,10\né,20\n" });
    var ldiag: Diag = .{};
    _ = try exec(alloc, try std.fmt.allocPrint(a, "LOAD INTO '{0s}/in.jsonl' AS SELECT * FROM '{0s}/in.parquet';", .{base}), .{ .log = .{ .quiet = true, .summary = .none } }, &ldiag);

    const queries = [_][]const u8{
        "SELECT id, s FROM '$F' WHERE s = 'a' ORDER BY id",
        "SELECT id FROM '$F' WHERE s <> '' ORDER BY id",
        "SELECT id, s FROM '$F' WHERE s IN ('a', 'é', '', 'zz') ORDER BY id",
        "SELECT id, s, v FROM '$F' WHERE s NOT IN ('a', 'b', '%') ORDER BY id",
        "SELECT id, s FROM '$F' WHERE s LIKE '%a%' ORDER BY id",
        "SELECT id, s FROM '$F' WHERE s LIKE 'a_c' OR s LIKE '%\\%' OR s LIKE '\\%' ORDER BY id",
        "SELECT id, s FROM '$F' WHERE s LIKE '_' OR s LIKE '__' ORDER BY id",
        "SELECT id FROM '$F' WHERE s NOT LIKE '%google%' ORDER BY id",
        "SELECT id, s FROM '$F' WHERE s IS NULL OR s ILIKE 'é%' ORDER BY id",
        "SELECT id FROM '$F' WHERE s IS NOT NULL AND s < 'b' ORDER BY id",
        "SELECT count(*) AS n FROM '$F' WHERE u LIKE '%7%'",
        "SELECT count(*) AS n, min(id) AS lo FROM '$F' WHERE u IS NULL OR u >= 'w-2'",
        "SELECT g, count(*) AS c, min(u) AS lo, max(s) AS hi FROM '$F' WHERE u LIKE 'u1%' AND s IS NOT NULL GROUP BY g ORDER BY g",
        "SELECT s, count(*) AS c FROM '$F' WHERE s <> '' AND NOT (s = 'zz' OR s IS NULL) GROUP BY s ORDER BY s",
        "SELECT g, s, count(*) AS c FROM '$F' WHERE g <> 'q' GROUP BY g, s ORDER BY g, s",
        "SELECT id FROM '$F' WHERE s BETWEEN 'a' AND 'b' AND v > 3 ORDER BY id",
        "SELECT id FROM '$F' WHERE s LIKE 'a%' OR u = 'u3' ORDER BY id",
        "SELECT id, u FROM '$F' WHERE u IN ('u1', 'u2', 'w-12000', 'w-23999', 'none') ORDER BY id",
        "SELECT id FROM '$F' WHERE length(s) = 1 AND s LIKE '_' ORDER BY id",
        "SELECT f.id, d.n FROM '$F' f JOIN '$B/dim.csv' d ON f.s = d.s WHERE f.s LIKE 'a%' ORDER BY f.id",
        "SELECT f.id, d.n, e.m FROM '$F' f JOIN '$B/dim.csv' d ON f.s = d.s JOIN '$B/dim2.csv' e ON f.g = e.g WHERE f.s LIKE 'a%' AND f.g <> 'q' ORDER BY f.id",
        "SELECT id, s FROM '$F' WHERE s = NULL OR s = 'x.google.y' ORDER BY id",
    };
    for (queries) |tmpl| {
        const t = try std.mem.replaceOwned(u8, a, tmpl, "$B", base);
        const qj = try std.mem.replaceOwned(u8, a, t, "$F", try std.fmt.allocPrint(a, "{s}/in.jsonl", .{base}));
        const qp = try std.mem.replaceOwned(u8, a, t, "$F", try std.fmt.allocPrint(a, "{s}/in.parquet", .{base}));
        errdefer std.debug.print("{s}\n", .{tmpl});
        const want = try runScriptOpts(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, qj }), .{ .threads = 1 });
        defer alloc.free(want);
        try std.testing.expect(std.mem.count(u8, want, "\n") > 1);
        for ([_]basalt.env.RunOptions{
            .{ .threads = 1 },
            .{ .threads = 4 },
            .{ .threads = 4, .op_memory = 1, .spill_dir = spill_dir },
        }) |o| {
            errdefer std.debug.print("at -j {any}, op_memory {d}\n", .{ o.threads, o.op_memory });
            const got = try runScriptOpts(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, qp }), o);
            defer alloc.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
    }

    for ([_]usize{ 1, 4 }) |threads| {
        const script = try std.fmt.allocPrint(a, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{0s}/never.csv' AS SELECT count(*) AS n FROM '{0s}/in.parquet' WHERE s LIKE '%a%';", .{base});
        var rdiag: Diag = .{};
        var cap = try StderrCapture.begin(tmp.dir);
        const res = exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &rdiag);
        const prof = try cap.end(alloc);
        defer alloc.free(prof);
        _ = try res;
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, "row tests answered by dictionary entry") != null);
        try std.testing.expect(std.mem.indexOf(u8, prof, "24,000") != null or std.mem.indexOf(u8, prof, "24000") != null);
    }
}

test "DESCRIBE of a view or a table function shows the columns DESCRIBE of a query over it shows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "a,b\n1,x\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const decl = try std.fmt.allocPrint(alloc, "CREATE VIEW v AS SELECT * FROM '{s}/t.csv';\nCREATE FUNCTION f(n INT) RETURNS TABLE AS SELECT a + $n AS a, b FROM v;\n", .{base});
    defer alloc.free(decl);
    for ([_][2][]const u8{ .{ "DESCRIBE v;", "DESCRIBE SELECT * FROM v;" }, .{ "DESCRIBE f(1);", "DESCRIBE SELECT * FROM f(1);" } }) |pair| {
        errdefer std.debug.print("case: {s}\n", .{pair[0]});
        const direct = try std.mem.concat(alloc, u8, &.{ decl, pair[0] });
        defer alloc.free(direct);
        const over = try std.mem.concat(alloc, u8, &.{ decl, pair[1] });
        defer alloc.free(over);
        const got = try runToStdout(alloc, tmp.dir, direct, .{});
        defer alloc.free(got);
        const want = try runToStdout(alloc, tmp.dir, over, .{});
        defer alloc.free(want);
        try std.testing.expectEqualStrings(want, got);
        try std.testing.expect(std.mem.indexOf(u8, got, "string") != null);
    }
}
