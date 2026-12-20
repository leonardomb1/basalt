//! End-to-end reads of each format: CSV dialects, zip members, Excel (and writing
//! it), parquet logical and nested types, and the explode functions.

const std = @import("std");
const basalt = @import("basalt");
const fixtures = basalt.fixtures;
const Diag = basalt.env.Diag;
const ParamArg = basalt.env.ParamArg;
const runToString = @import("harness.zig").runToString;
const exec = @import("harness.zig").exec;
const runScript = @import("harness.zig").runScript;
const expectRefusedAlike = @import("harness.zig").expectRefusedAlike;
const expectRunRefuses = @import("harness.zig").expectRunRefuses;
const checkAndRun = @import("harness.zig").checkAndRun;
const expectFile = @import("harness.zig").expectFile;

test "read a semicolon latin-1 file end to end" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "SIT;N\r\nLIQUIDA\xC7\xC3O;2\r\nCANCELADA;1\r\n",
        "SELECT SIT, N FROM '$IN' WITH (delimiter = ';', encoding = 'latin1') ORDER BY N DESC",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("SIT,N\nLIQUIDAÇÃO,2\nCANCELADA,1\n", out);
}

test "a CSV cell that is not UTF-8 fails the run naming file, line and column, serial and in lanes; latin-1 reads it, and a CSV file is written in latin-1 or cp1252" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var input = std.array_list.Managed(u8).init(alloc);
    defer input.deinit();
    try input.appendSlice("id,cidade\n");
    for (0..5000) |i| try input.writer().print("{d},S\u{e3}o Paulo \u{20ac}\n", .{i});
    try tmp.dir.writeFile(.{ .sub_path = "ok.csv", .data = input.items });
    try input.appendSlice("5000,Bel\xe9m\n");
    try tmp.dir.writeFile(.{ .sub_path = "bad.csv", .data = input.items });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, MAX(cidade) AS c FROM '$B/ok.csv';", 4, &.{});
    try @import("harness.zig").expectFile(&tmp, "out.csv", "n,c\n5000,S\u{e3}o Paulo \u{20ac}\n");
    const want = "bad.csv` line 5002, column `cidade`: not valid UTF-8 (byte 0xe9 at offset 3); read it WITH (encoding = 'latin1') or 'cp1252' if it is not UTF-8";
    for ([_]usize{ 1, 4 }) |threads|
        try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n, MAX(cidade) AS c FROM '$B/bad.csv';", threads, want);
    try tmp.dir.writeFile(.{ .sub_path = "l1.csv", .data = "id,cidade\n1,Bel\xe9m\n" });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT cidade FROM '$B/l1.csv' WITH (encoding = 'latin1');", 1, &.{});
    try @import("harness.zig").expectFile(&tmp, "out.csv", "cidade\nBel\u{e9}m\n");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/out.csv' WITH (delimiter = ';', encoding = 'cp1252') AS SELECT cidade, '\u{20ac}' AS moeda FROM '$B/l1.csv' WITH (encoding = 'latin1');", 1, &.{});
    try @import("harness.zig").expectFile(&tmp, "out.csv", "cidade;moeda\nBel\xe9m;\x80\n");
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' WITH (encoding = 'latin1') AS SELECT '\u{20ac}' AS moeda;", 1, "a row holds a character latin1 cannot hold");
}

test "an unreadable extension is refused by run, not just check" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.yaml", .data = "<a>1</a>\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.yaml" });
    defer alloc.free(in_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS SELECT COUNT(*) AS c FROM '{s}';", .{ out_path, in_path });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "cannot read") != null);
}

test "a `#` or `?` in a file's or folder's name is part of the name, not a URL's fragment or query" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makeDir("Nº #1");
    try tmp.dir.writeFile(.{ .sub_path = "Nº #1/a#b.csv", .data = "a\n1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "q?b.csv", .data = "a\n2\n" });
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/w#1.parquet' AS SELECT * FROM '$B/Nº #1/a#b.csv' UNION ALL SELECT * FROM '$B/q?b.csv';", 1, &.{});
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT a FROM '$B/w#1.parquet' ORDER BY a;", 1, &.{});
    try @import("harness.zig").expectFile(&tmp, "out.csv", "a\n1\n2\n");
}

test "WITH (format = 'csv') reads a file whose extension says nothing" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.dat", .data = "id\n1\n2\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const in_path = try std.fs.path.join(alloc, &.{ base, "in.dat" });
    defer alloc.free(in_path);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS SELECT id FROM '{s}' WITH (format = 'csv');", .{ out_path, in_path });
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id\n1\n2\n", out);
}

const fx_zip = fixtures.two_members_zip;

test "read a zip member end to end with the :: reference" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.zip", .data = fx_zip });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS SELECT id, v FROM '{s}/t.zip :: a.csv' ORDER BY id;",
        .{ out_path, base },
    );
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,v\n1,x\n2,y\n", out);
}

test "a zip holding several files refuses to guess which one" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.zip", .data = fx_zip });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS SELECT * FROM '{s}/t.zip';", .{ out_path, base });
    defer alloc.free(script);

    var rdiag: Diag = .{};
    try std.testing.expectError(error.PlanFailed, exec(alloc, script, .{}, &rdiag));
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "a.csv") != null);
    try std.testing.expect(std.mem.indexOf(u8, rdiag.msg, "b.csv") != null);
}

test "explode splits a delimited column into rows" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out = try runToString(
        alloc,
        &tmp,
        "id,tags\n1,\"a,b,c\"\n2,x\n3,\n",
        "SELECT * FROM '$IN' CROSS JOIN UNNEST(tags) AS tag",
    );
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,tag\n1,a\n1,b\n1,c\n2,x\n", out);
}

test "JSON_EACH explodes a JSON array; json_get walks keys and indexes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const in =
        \\id,doc
        \\1,"{""name"":{""common"":""Brazil""},""capital"":[""Brasília""],""tags"":[""a"",1,null,{""k"":true}]}"
        \\2,"{""name"":{},""tags"":[]}"
        \\3,"{""tags"":null}"
        \\
    ;
    const got = try runToString(alloc, &tmp, in,
        \\SELECT id, json_get(doc, 'name.common') AS name, json_get(doc, 'capital[0]') AS cap, json_get(doc, '$.capital.0') AS cap2
        \\FROM '$IN'
    );
    defer alloc.free(got);
    try std.testing.expectEqualStrings("id,name,cap,cap2\n1,Brazil,Brasília,Brasília\n2,,,\n3,,,\n", got);

    var tmp2 = std.testing.tmpDir(.{});
    defer tmp2.cleanup();
    const tags = try runToString(alloc, &tmp2, in,
        \\SELECT id, tag FROM (SELECT id, json_get(doc, 'tags') AS tags FROM '$IN')
        \\CROSS JOIN UNNEST(JSON_EACH(tags)) AS tag
    );
    defer alloc.free(tags);
    try std.testing.expectEqualStrings("id,tag\n1,a\n1,1\n1,\n1,\"{\"\"k\"\":true}\"\n", tags);
}

test "an Excel workbook reads as a table: typed columns, a named sheet and range, and no writing one" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "f.xlsx", .data = fixtures.openpyxl_xlsx });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT id, nome, dia FROM '$X' WHERE dia >= '2024-01-01' AND valor > 0 ORDER BY id", .want = "id,nome,dia\n1,São Paulo,2026-10-03\n" },
        .{ .q = "SELECT codigo, qtd * 2 AS q2 FROM '$X' WITH (sheet = 'Notas', range = 'A3:B5')", .want = "codigo,q2\nx1,10\nx2,14\n" },
    };
    for (cases) |c| {
        const xp = try std.fs.path.join(alloc, &.{ base, "f.xlsx" });
        defer alloc.free(xp);
        const q = try std.mem.replaceOwned(u8, alloc, c.q, "$X", xp);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{}, &rdiag);
        const got = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 20);
        defer alloc.free(got);
        try std.testing.expectEqualStrings(c.want, got);
    }
}

test "an Excel workbook is written and reads back typed, a named sheet, Excel's limits refused" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,s,d,ts,t,big,dec\n" ++
        "1,\"a,b \"\"q\"\"\",2024-02-29,2024-02-29 23:59:59.5,08:15:00,9007199254740993,12.5\n" ++
        "2,,1899-12-31,1970-01-01 00:00:00,23:59:59.999,-3,\n" ++
        "3,\"line\nbreak _x0041_\",9999-12-31,2026-10-16 12:00:00,00:00:00,4,0.01\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.mem.replaceOwned(u8, alloc,
        \\LOAD INTO '$B/out.xlsx' WITH (sheet = 'Vendas') AS
        \\SELECT id, s, CAST(d AS DATE) AS d, CAST(ts AS TIMESTAMP) AS ts, CAST(t AS TIME) AS t, big, CAST(dec AS DECIMAL(10,2)) AS dec, id % 2 = 0 AS even FROM '$B/in.csv';
        \\LOAD INTO '$B/out.csv' AS SELECT * FROM '$B/out.xlsx' WITH (sheet = 'Vendas');
    , "$B", base);
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &.{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings(
        "id,s,d,ts,t,big,dec,even\n" ++
            "1,\"a,b \"\"q\"\"\",2024-02-29,2024-02-29 23:59:59.500000,08:15:00,9007199254740993,12.5,false\n" ++
            "2,,1899-12-31,1970-01-01 00:00:00,23:59:59.999000,-3,,true\n" ++
            "3,\"line\nbreak _x0041_\",9999-12-31,2026-10-16 12:00:00,00:00:00,4,0.01,false\n",
        out,
    );

    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.xlsx' WITH (sheet = 'a/b') AS SELECT 1 AS a;", "cannot hold any of");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.xlsx' WITH (sheet = 3) AS SELECT 1 AS a;", "quoted worksheet name");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.xlsx' WITH (delimiter = ';') AS SELECT 1 AS a;", "does not apply to an Excel file");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.csv' WITH (sheet = 'x') AS SELECT 1 AS a;", "`sheet` is an option of an Excel file");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.xlsx' APPEND AS SELECT 1 AS a;", "an Excel workbook is a zip archive");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.xlsx.gz' AS SELECT 1 AS a;", "written without a `.gz`");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.xlsm' AS SELECT 1 AS a;", "macro-enabled `.xlsm`");

    const named = try std.mem.replaceOwned(u8, alloc,
        \\LOAD INTO '$B/o.dat' WITH (format = 'xlsx', sheet = 'Dados') AS SELECT id, s FROM '$B/in.csv' WHERE id = 1;
        \\LOAD INTO '$B/out.csv' AS SELECT * FROM '$B/o.dat' WITH (format = 'xlsx', sheet = 'Dados');
    , "$B", base);
    defer alloc.free(named);
    const back = try runScript(alloc, &tmp, named, &.{});
    defer alloc.free(back);
    try std.testing.expectEqualStrings("id,s\n1,\"a,b \"\"q\"\"\"\n", back);
}

test "an Excel sheet takes 1,048,575 data rows under its header and refuses the next" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const cases = [_]struct { n: []const u8, ok: bool }{ .{ .n = "1048575", .ok = true }, .{ .n = "1048576", .ok = false } };
    for (cases) |c| {
        var parena = std.heap.ArenaAllocator.init(alloc);
        defer parena.deinit();
        const script = try std.fmt.allocPrint(parena.allocator(), "LOAD INTO '{s}/big.xlsx' AS SELECT range AS x FROM range(0, {s});", .{ base, c.n });
        var rdiag: Diag = .{};
        const got = exec(alloc, script, .{ .log = .{ .quiet = true } }, &rdiag);
        if (c.ok) {
            _ = try got;
            const check = try std.fmt.allocPrint(parena.allocator(), "LOAD INTO '{s}/n.csv' AS SELECT COUNT(*) AS n, MAX(x) AS hi FROM '{s}/big.xlsx';", .{ base, base });
            var rd2: Diag = .{};
            _ = try exec(alloc, check, .{ .log = .{ .quiet = true } }, &rd2);
            const n = try tmp.dir.readFileAlloc(alloc, "n.csv", 1 << 10);
            defer alloc.free(n);
            try std.testing.expectEqualStrings("n,hi\n1048575,1048574\n", n);
        } else {
            try std.testing.expectError(error.XlsxTooManyRows, got);
            try std.testing.expect(std.mem.indexOf(u8, basalt.runtime.failLabel(error.XlsxTooManyRows), "1048575 data rows") != null);
        }
    }
}

test "csv: a column of ISO dates is inferred as DATE (empty cells are null)" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const got = try runToString(alloc, &tmp, "d\n2026-01-31\n\n2026-02-01\n", "SELECT date_add('day', 1, d) AS n FROM '$IN' WHERE d >= '2026-01-01'");
    defer alloc.free(got);
    try std.testing.expectEqualStrings("n\n2026-02-01\n2026-02-02\n", got);
}

test "csv: a one-column file keeps its NULL rows through a write and a read, mapped, streamed and CRLF alike" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "crlf.csv", .data = "v\r\n1\r\n\r\n3\r\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{0s}/one.csv' AS SELECT CASE WHEN range % 2 = 0 THEN NULL ELSE range END AS v FROM RANGE(4);
        \\LOAD INTO '{0s}/one.csv.gz' AS SELECT * FROM '{0s}/one.csv';
        \\LOAD INTO '{0s}/out.csv' AS
        \\SELECT (SELECT count(*) FROM '{0s}/one.csv') AS mapped, (SELECT count(*) FROM '{0s}/one.csv.gz') AS streamed,
        \\  (SELECT count(*) FROM '{0s}/one.csv' WHERE v IS NULL) AS nulls, (SELECT count(*) FROM '{0s}/crlf.csv') AS crlf;
    , .{base});
    defer alloc.free(script);
    const got = try runScript(alloc, &tmp, script, &.{});
    defer alloc.free(got);
    try std.testing.expectEqualStrings("mapped,streamed,nulls,crlf\n4,4,2,3\n", got);
}

test "json: NaN and the infinities are written as the strings other readers take, and read back as floats" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.json", .data = "{\"t\":\"NaN\"}\n{\"t\":\"none\"}\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{0s}/f.json' AS SELECT * FROM (SELECT CAST(range AS DOUBLE) AS x FROM RANGE(2) UNION ALL SELECT CAST('NaN' AS DOUBLE) UNION ALL SELECT CAST('inf' AS DOUBLE) UNION ALL SELECT CAST('-inf' AS DOUBLE));
        \\LOAD INTO '{0s}/out.csv' AS
        \\SELECT x, x + 1 AS y, (SELECT max(t) FROM '{0s}/t.json') AS t FROM '{0s}/f.json';
    , .{base});
    defer alloc.free(script);
    const got = try runScript(alloc, &tmp, script, &.{});
    defer alloc.free(got);
    try std.testing.expectEqualStrings("x,y,t\n0,1,none\n1,2,none\nnan,nan,none\ninf,inf,none\n-inf,-inf,none\n", got);
    const written = try tmp.dir.readFileAlloc(alloc, "f.json", 1 << 16);
    defer alloc.free(written);
    try std.testing.expectEqualStrings("{\"x\":0}\n{\"x\":1}\n{\"x\":\"NaN\"}\n{\"x\":\"Infinity\"}\n{\"x\":\"-Infinity\"}\n", written);
}

const fx_logical = fixtures.logical_types_parquet;

test "a parquet UINT64 is DECIMAL(20,0): it joins and compares against an INT, and keeps a value past 2^63-1" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "u.parquet", .data = fixtures.unsigned_parquet });
    try tmp.dir.writeFile(.{ .sub_path = "b.parquet", .data = fixtures.unsigned_big_parquet });
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "k,tag\n4,four\n9223372036854775807,max\n5,five\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);
    const Case = struct { q: []const u8, want: []const u8 };
    const cases = comptime [_]Case{
        .{
            .q = "SELECT tag, COUNT(*) AS n FROM '{0s}/u.parquet' JOIN '{0s}/k.csv' ON u64 = k GROUP BY tag ORDER BY tag",
            .want = "tag,n\nfour,2\nmax,1\n",
        },
        .{
            .q = "SELECT u64 FROM '{0s}/u.parquet' WHERE u64 = 4 AND u64 < 9223372036854775807 ORDER BY u32",
            .want = "u64\n4\n4\n",
        },
        .{
            .q = "SELECT big, big > 9223372036854775807 AS past, big + 0 AS same FROM '{0s}/b.parquet' WHERE big > 9223372036854775807",
            .want = "big,past,same\n18446744073709551615,true,18446744073709551615\n",
        },
    };
    inline for (cases) |c| {
        const q = try std.fmt.allocPrint(alloc, c.q, .{base});
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}' AS {s};", .{ out_path, q });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(c.want, out);
    }
}

test "a parquet folder mixing a UINT64 and an INT64 file is refused naming the retyped column, in either order" {
    const alloc = std.testing.allocator;
    const Order = struct { uint: []const u8, int: []const u8, why: []const u8 };
    const orders = [_]Order{
        .{ .uint = "a.parquet", .int = "b.parquet", .why = "column `big` is int there, not decimal(20,0)" },
        .{ .uint = "b.parquet", .int = "a.parquet", .why = "column `big` is decimal(20,0) there, not int" },
    };
    for (orders) |o| for ([_][]const u8{ "SELECT big FROM '$B/d/'", "SELECT SUM(big) AS s FROM '$B/d/'" }) |sel| for ([_]usize{ 1, 4 }) |threads| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try tmp.dir.makeDir("d");
        const upath = try std.fmt.allocPrint(alloc, "d/{s}", .{o.uint});
        defer alloc.free(upath);
        try tmp.dir.writeFile(.{ .sub_path = upath, .data = fixtures.unsigned_big_parquet });
        const base = try tmp.dir.realpathAlloc(alloc, ".");
        defer alloc.free(base);
        const mk = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/d/{s}' AS SELECT CAST(7 AS INT) AS big;", .{ base, o.int });
        defer alloc.free(mk);
        var mdiag: Diag = .{};
        _ = try exec(alloc, mk, .{ .log = .{ .quiet = true } }, &mdiag);
        const q = try std.mem.replaceOwned(u8, alloc, sel, "$B", base);
        defer alloc.free(q);
        const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
        defer alloc.free(script);
        var rdiag: Diag = .{};
        const msg = if (exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true } }, &rdiag)) |_|
            return error.TestExpectedError
        else |e| if (rdiag.msg.len > 0) rdiag.msg else basalt.eval.takeFailure(e) orelse "";
        const want = try std.fmt.allocPrint(alloc, "`b.parquet` in folder `{s}/d/` does not match `a.parquet`, its first file: {s}", .{ base, o.why });
        defer alloc.free(want);
        if (std.mem.indexOf(u8, msg, want) == null) {
            std.debug.print("want `{s}` in `{s}`\n", .{ want, msg });
            return error.TestUnexpectedResult;
        }
    };
}

test "a local path with `*`, `?` or `[...]` reads the files it matches as one table, sorted by path, as a folder read does: row groups skipped by a WHERE, a join's side, none matching refused naming the pattern" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{
        "LOAD INTO '$B/p/hits_0.parquet' AS SELECT range AS id, 0 AS v FROM range(10);",
        "LOAD INTO '$B/p/hits_1.parquet' AS SELECT range + 10 AS id, 1 AS v FROM range(10);",
        "LOAD INTO '$B/p/hits_2.parquet' AS SELECT range + 20 AS id, 2 AS v FROM range(10);",
        "LOAD INTO '$B/p/.hits_9.parquet' AS SELECT 99 AS id, 9 AS v;",
        "LOAD INTO '$B/p/notes.csv' AS SELECT 1 AS id;",
        "LOAD INTO '$B/c/x1.csv' AS SELECT 1 AS id UNION ALL SELECT 2;",
        "LOAD INTO '$B/c/x2.csv' AS SELECT 3 AS id;",
        "LOAD INTO '$B/k.csv' AS SELECT 0 AS v, 'zero' AS name UNION ALL SELECT 2, 'two';",
    }) |mk| {
        var diag: Diag = .{};
        _ = try exec(alloc, try std.mem.replaceOwned(u8, a, mk, "$B", base), .{ .log = .{ .quiet = true } }, &diag);
    }
    const Case = struct { q: []const u8, want: []const u8, skipped: ?u64 = null };
    const cases = [_]Case{
        .{ .q = "SELECT COUNT(*) AS n, SUM(id) AS s FROM '$B/p/hits_1*.parquet'", .want = "n,s\n10,145\n" },
        .{ .q = "SELECT COUNT(*) AS n, SUM(id) AS s, MIN(v) AS lo, MAX(v) AS hi FROM '$B/p/*.parquet'", .want = "n,s,lo,hi\n30,435,0,2\n" },
        .{ .q = "SELECT v, COUNT(*) AS n FROM '$B/p/hits_[!1].parquet' GROUP BY v ORDER BY v", .want = "v,n\n0,10\n2,10\n" },
        .{ .q = "SELECT string_agg(CAST(id AS VARCHAR), '-') AS ids FROM '$B/p/hits_?.parquet' WHERE id % 5 = 0", .want = "ids\n0-5-10-15-20-25\n" },
        .{ .q = "SELECT COUNT(*) AS n FROM '$B/p/hits_*.parquet' WHERE id >= 25", .want = "n\n5\n", .skipped = 2 },
        .{ .q = "SELECT k.name, COUNT(*) AS n FROM '$B/p/hits_*.parquet' h JOIN '$B/k.csv' k ON h.v = k.v GROUP BY k.name ORDER BY k.name", .want = "name,n\ntwo,10\nzero,10\n" },
        .{ .q = "SELECT k.name, SUM(h.id) AS s FROM '$B/k.csv' k JOIN '$B/p/hits_*.parquet' h ON h.v = k.v GROUP BY k.name ORDER BY k.name", .want = "name,s\ntwo,245\nzero,45\n" },
        .{ .q = "SELECT string_agg(CAST(id AS VARCHAR), '-') AS ids FROM '$B/c/x*.csv'", .want = "ids\n1-2-3\n" },
    };
    for (cases) |c| for ([_]usize{ 1, 4 }) |threads| {
        const q = try std.mem.replaceOwned(u8, a, c.q, "$B", base);
        try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{q}), threads, &.{});
        std.testing.expectEqualStrings(c.want, try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16)) catch |e| {
            std.debug.print("{s} at -j {d}\n", .{ c.q, threads });
            return e;
        };
        if (c.skipped) |n| if (threads == 1) {
            var diag: Diag = .{};
            var summary: basalt.obs.Summary = .{ .run_id = 0 };
            _ = try exec(alloc, try std.fmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q }), .{ .log = .{ .quiet = true }, .summary_out = &summary }, &diag);
            try std.testing.expectEqual(n, summary.pushdown.row_groups_skipped);
        };
    };
    for ([_]usize{ 1, 4 }) |threads| {
        try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/p/none_*.parquet';", threads, try std.fmt.allocPrint(a, "no file matches `{s}/p/none_*.parquet`", .{base}));
        try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT COUNT(*) AS n FROM '$B/p/*';", threads, try std.fmt.allocPrint(a, "pattern `{s}/p/*` holds both", .{base}));
    }
    try expectRefusedAlike(alloc, &tmp, "DELETE FROM '$B/p/hits_*.parquet' WHERE id = 1;", "`DELETE FROM` writes one file again, and `");
    try expectRefusedAlike(alloc, &tmp, "UPDATE '$B/p/hits_?.parquet' SET v = 7 WHERE id = 1;", "is a pattern, read as the files it matches; name the file");
    try std.testing.expectError(error.FileNotFound, tmp.dir.access("p/hits_*.parquet", .{}));
}

test "LogicalType-only parquet timestamps and times read back as wall-clock values" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "lt.parquet", .data = fx_logical });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS SELECT id, ts, ts_utc, t, date_trunc('hour', ts) AS h FROM '{s}/lt.parquet' ORDER BY id;",
        .{ out_path, base },
    );
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings(
        "id,ts,ts_utc,t,h\n" ++
            "1,2025-12-31 23:59:59.999999,2025-06-01 08:30:00,01:02:00,2025-12-31 23:00:00\n" ++
            "2,2026-01-01 12:00:00,2026-01-01 12:00:00.123456,23:59:59.999999,2026-01-01 12:00:00\n" ++
            "3,,2026-03-01 00:00:00,00:00:00,\n" ++
            "4,1969-12-31 23:59:59.500000,,,1969-12-31 23:00:00\n",
        out,
    );
}

test "a parquet LIST column unnests, one row per element, its nulls kept" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.parquet", .data = fixtures.lists_v2_parquet });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);

    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}' AS SELECT id, x FROM '{s}/l.parquet' CROSS JOIN UNNEST(xs) AS x ORDER BY id;",
        .{ out_path, base },
    );
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,x\n1,1\n1,2\n4,\n4,5\n", out);
}

test "copying a parquet with nested columns keeps every one of them" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "src.parquet", .data = fixtures.lists_v1_parquet });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);
    const script = try std.fmt.allocPrint(
        alloc,
        "LOAD INTO '{s}/copy.parquet' AS SELECT * FROM '{s}/src.parquet';\nLOAD INTO '{s}' AS SELECT id, recs, m FROM '{s}/copy.parquet' ORDER BY id;",
        .{ base, base, out_path, base },
    );
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings(
        "id,recs,m\n" ++
            "1,\"[{\"\"a\"\":1,\"\"b\"\":\"\"x\"\"}]\",\"{\"\"k\"\":1}\"\n" ++
            "2,,\n" ++
            "3,[],{}\n" ++
            "4,\"[{\"\"a\"\":2,\"\"b\"\":\"\"y\"\"}]\",\"{\"\"z\"\":2}\"\n",
        out,
    );
}

test "a set operation writes a NULL from any branch into parquet, the column nullable when one branch's is" {
    const alloc = std.testing.allocator;
    const script =
        \\LOAD INTO '$B/last.parquet' AS SELECT 1 AS k, unhex('') AS b UNION ALL SELECT 2, CAST(NULL AS BYTES);
        \\LOAD INTO '$B/first.parquet' AS SELECT 1 AS k, CAST(NULL AS BYTES) AS b UNION ALL SELECT 2, unhex('ff');
        \\LOAD INTO '$B/mid.parquet' AS SELECT 1 AS k, unhex('01') AS b UNION ALL SELECT 2, CAST(NULL AS BYTES) UNION ALL SELECT 3, unhex('02');
        \\LOAD INTO '$B/except.parquet' AS SELECT 1 AS k, CAST(NULL AS INT) AS v EXCEPT SELECT 2, 7;
        \\LOAD INTO '$B/out.csv' AS
        \\  SELECT * FROM (SELECT 'last' AS f, k, hex(b) AS h, b IS NULL AS n FROM '$B/last.parquet'
        \\  UNION ALL SELECT 'first', k, hex(b), b IS NULL FROM '$B/first.parquet'
        \\  UNION ALL SELECT 'mid', k, hex(b), b IS NULL FROM '$B/mid.parquet'
        \\  UNION ALL SELECT 'except', k, CAST(v AS STRING), v IS NULL FROM '$B/except.parquet') t ORDER BY f, k;
    ;
    for ([_]usize{ 1, 4 }) |threads| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try checkAndRun(alloc, &tmp, script, threads, &.{});
        try @import("harness.zig").expectFile(&tmp, "out.csv", "f,k,h,n\n" ++
            "except,1,,true\n" ++
            "first,1,,true\n" ++
            "first,2,FF,false\n" ++
            "last,1,\"\",false\n" ++
            "last,2,,true\n" ++
            "mid,1,01,false\n" ++
            "mid,2,,true\n" ++
            "mid,3,02,false\n");
    }
}

/// The encodings `name`'s footer gives column `col` across its row groups, each once.
fn parquetEncodings(a: std.mem.Allocator, tmp: *std.testing.TmpDir, name: []const u8, col: usize) ![]const basalt.parquet.Encoding {
    const md = try basalt.parquet.parseFile(a, try tmp.dir.readFileAlloc(a, name, 1 << 26));
    var out = std.array_list.Managed(basalt.parquet.Encoding).init(a);
    for (md.row_groups) |g| for (g.columns[col].meta.?.encodings) |e| {
        if (std.mem.indexOfScalar(basalt.parquet.Encoding, out.items, e) == null) try out.append(e);
    };
    return out.items;
}

test "a parquet write takes a DELTA encoding where a column chunk is smaller with it, on lanes or not, and `encodings = 'plain'` keeps PLAIN and dictionary pages; both read back as the same rows" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    const script =
        \\LOAD INTO '$B/src.parquet' AS SELECT range AS id, range % 5 AS k,
        \\  'https://example.com/item-' || lpad(CAST(range AS STRING), 8, '0') AS url, md5(CAST(range AS STRING)) AS hex,
        \\  CASE WHEN range % 3 = 0 THEN NULL ELSE date_add('day', CAST(range / 100 AS INT), DATE '2000-01-01') END AS day,
        \\  CAST(range % 1000 AS DOUBLE) / 8 AS f
        \\  FROM range(250000);
        \\LOAD INTO '$B/auto.parquet' AS SELECT * FROM '$B/src.parquet' WHERE id >= 0;
        \\LOAD INTO '$B/plain.parquet' WITH (encodings = 'plain') AS SELECT * FROM '$B/src.parquet' WHERE id >= 0;
        \\LOAD INTO '$B/auto.csv' AS SELECT * FROM '$B/auto.parquet' ORDER BY id;
        \\LOAD INTO '$B/plain.csv' AS SELECT * FROM '$B/plain.parquet' ORDER BY id;
    ;
    const D = basalt.parquet.Encoding;
    for ([_]usize{ 1, 4 }) |threads| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        try checkAndRun(alloc, &tmp, script, threads, &.{});
        const want = [_][]const D{ &.{.delta_binary_packed}, &.{.rle_dictionary}, &.{.delta_byte_array}, &.{.delta_length_byte_array}, &.{.delta_binary_packed}, &.{.rle_dictionary} };
        for (want, 0..) |w, col| {
            try std.testing.expectEqualSlices(D, w, try parquetEncodings(a, &tmp, "auto.parquet", col));
            for (try parquetEncodings(a, &tmp, "plain.parquet", col)) |e| try std.testing.expect(e == .plain or e == .rle_dictionary);
        }
        const auto = try tmp.dir.readFileAlloc(a, "auto.csv", 1 << 26);
        try std.testing.expect(std.mem.count(u8, auto, "\n") == 250_001);
        try std.testing.expectEqualStrings(try tmp.dir.readFileAlloc(a, "plain.csv", 1 << 26), auto);
    }
}

/// A stored zip whose one member, `p.parquet`, holds `x`: the refusal comes from the
/// member's name, before anything reads it.
const parquet_member_zip = "\x50\x4b\x03\x04\x14\x00\x00\x00\x00\x00\x00\x00\x21\x5c\x83\x16\xdc\x8c\x01\x00\x00\x00\x01\x00\x00\x00\x09\x00\x00\x00\x70\x2e\x70\x61\x72\x71\x75\x65\x74\x78\x50\x4b\x01\x02\x14\x03\x14\x00\x00\x00\x00\x00\x00\x00\x21\x5c\x83\x16\xdc\x8c\x01\x00\x00\x00\x01\x00\x00\x00\x09\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x80\x01\x00\x00\x00\x00\x70\x2e\x70\x61\x72\x71\x75\x65\x74\x50\x4b\x05\x06\x00\x00\x00\x00\x01\x00\x01\x00\x37\x00\x00\x00\x28\x00\x00\x00\x00\x00";

test "a parquet inside a zip is refused by run as by check" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "pz.zip", .data = parquet_member_zip });
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/pz.zip :: p.parquet';", "parquet needs random access");
}

test "a CSV header's quoted names lose their quotes, a delimiter inside one included, serial or in lanes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "q.csv", .data = "\"Valor Total\",\"a,b\",c\n1,2,3\n4,5,6\n" });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS SELECT \"Valor Total\" AS v, \"a,b\" AS ab FROM '{s}/q.csv' ORDER BY v;", .{ base, base });
    defer alloc.free(script);
    for ([_]usize{ 1, 4 }) |threads| {
        var rdiag: Diag = .{};
        _ = try exec(alloc, script, .{ .threads = threads, .log = .{ .quiet = true } }, &rdiag);
        const got = try tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 16);
        defer alloc.free(got);
        try std.testing.expectEqualStrings("v,ab\n1,2\n4,5\n", got);
    }
}

test "nested columns are taken apart in place: list index, struct field, map lookup, cardinality, s.* and UNNEST, and keyed on a struct's field" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.parquet", .data = fixtures.lists_v1_parquet });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);
    const script = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{s}/nest.parquet' AS SELECT id, CAST(json_object('k', id % 2, 'v', CAST(recs AS STRING)) AS STRUCT(k INT, v LIST(STRUCT(a INT, b STRING)))) AS s FROM '{s}/l.parquet';
        \\LOAD INTO '{s}/a.csv' AS SELECT id, recs[1].b AS b1, recs[1]['a'] AS a1, m['k'] AS mk, cardinality(recs) AS n, s.k, s.v[1].a AS va FROM '{s}/nest.parquet' t JOIN '{s}/l.parquet' USING (id) ORDER BY id;
        \\LOAD INTO '{s}/b.csv' AS SELECT s.k, COUNT(*) AS n FROM '{s}/nest.parquet' GROUP BY s.k ORDER BY s.k;
        \\LOAD INTO '{s}' AS SELECT id, r.a, r.b FROM '{s}/l.parquet' CROSS JOIN UNNEST(recs) AS r ORDER BY id;
        \\LOAD INTO '{s}/c.csv' AS SELECT id, s.* FROM '{s}/nest.parquet' WHERE s.k = 0 ORDER BY id;
    , .{ base, base, base, base, base, base, base, out_path, base, base, base });
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings("id,a,b\n1,1,x\n4,2,y\n", out);
    const a = try tmp.dir.readFileAlloc(alloc, "a.csv", 1 << 16);
    defer alloc.free(a);
    try std.testing.expectEqualStrings("id,b1,a1,mk,n,k,va\n1,x,1,1,1,1,1\n2,,,,,0,\n3,,,,0,1,\n4,y,2,,1,0,2\n", a);
    const b = try tmp.dir.readFileAlloc(alloc, "b.csv", 1 << 16);
    defer alloc.free(b);
    try std.testing.expectEqualStrings("k,n\n0,2\n1,2\n", b);
    const c = try tmp.dir.readFileAlloc(alloc, "c.csv", 1 << 16);
    defer alloc.free(c);
    try std.testing.expectEqualStrings("id,k,v\n2,0,\n4,0,\"[{\"\"a\"\":2,\"\"b\"\":\"\"y\"\"}]\"\n", c);
}

test "a struct or list is a GROUP BY, DISTINCT, ORDER BY, join and PARTITION BY key and a MIN or MAX, alike on 1 and 4 lanes and spilled" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,k,f,g\n1,1,-0.0,a\n2,1,0.0,a\n3,2,1.5,b\n4,,1.5,b\n5,1,0.0,c\n" });
    try tmp.dir.makePath("spill");
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    const tmpl =
        \\LOAD INTO '$B/n.parquet' AS SELECT id, g, CAST(json_object('k', k, 'f', CAST(f AS FLOAT)) AS STRUCT(k INT, f FLOAT)) AS s, CAST(json_array(id % 2, k) AS LIST(INT)) AS l FROM '$B/t.csv';
        \\LOAD INTO '$B/a.csv' AS SELECT s, COUNT(*) AS n, COUNT(DISTINCT l) AS dl FROM '$B/n.parquet' GROUP BY s ORDER BY s;
        \\LOAD INTO '$B/b.csv' AS SELECT DISTINCT l FROM '$B/n.parquet' ORDER BY l DESC NULLS FIRST;
        \\LOAD INTO '$B/c.csv' AS SELECT g, MIN(s) AS lo, MAX(s) AS hi, MAX(l) AS ml, COUNT(DISTINCT s) AS ds FROM '$B/n.parquet' GROUP BY g ORDER BY g;
        \\LOAD INTO '$B/d.csv' AS SELECT a.id, COUNT(*) AS n FROM '$B/n.parquet' a JOIN '$B/n.parquet' b ON a.s = b.s GROUP BY a.id ORDER BY a.id;
        \\LOAD INTO '$B/e.csv' AS SELECT id, COUNT(*) OVER (PARTITION BY l) AS pl, ROW_NUMBER() OVER (ORDER BY s DESC, id) AS rn FROM '$B/n.parquet' WHERE l = CAST('[1,1]' AS LIST(INT)) OR s > CAST('{"k":1}' AS STRUCT(k INT, f FLOAT)) ORDER BY id;
        \\LOAD INTO '$B/f.csv' AS SELECT DISTINCT s FROM '$B/n.parquet' WHERE g = 'a';
    ;
    const script = try std.mem.replaceOwned(u8, alloc, tmpl, "$B", base);
    defer alloc.free(script);
    const want = [_][2][]const u8{
        .{ "a.csv", "s,n,dl\n\"{\"\"k\"\":1,\"\"f\"\":0}\",3,2\n\"{\"\"k\"\":2,\"\"f\"\":1.5}\",1,1\n\"{\"\"k\"\":null,\"\"f\"\":1.5}\",1,1\n" },
        .{ "b.csv", "l\n\"[1,2]\"\n\"[1,1]\"\n\"[0,null]\"\n\"[0,1]\"\n" },
        .{ "c.csv", "g,lo,hi,ml,ds\na,\"{\"\"k\"\":1,\"\"f\"\":0}\",\"{\"\"k\"\":1,\"\"f\"\":0}\",\"[1,1]\",1\nb,\"{\"\"k\"\":2,\"\"f\"\":1.5}\",\"{\"\"k\"\":null,\"\"f\"\":1.5}\",\"[1,2]\",2\nc,\"{\"\"k\"\":1,\"\"f\"\":0}\",\"{\"\"k\"\":1,\"\"f\"\":0}\",\"[1,1]\",1\n" },
        .{ "d.csv", "id,n\n1,3\n2,3\n3,1\n4,1\n5,3\n" },
        .{ "e.csv", "id,pl,rn\n1,2,3\n3,1,2\n4,1,1\n5,2,4\n" },
        .{ "f.csv", "s\n\"{\"\"k\"\":1,\"\"f\"\":0}\"\n" },
    };
    for ([_]basalt.env.RunOptions{ .{ .threads = 1 }, .{ .threads = 4 }, .{ .threads = 4, .op_memory = 1, .spill_dir = spill_dir } }) |opts| {
        var rdiag: Diag = .{};
        var o = opts;
        o.log = .{ .quiet = true };
        _ = try exec(alloc, script, o, &rdiag);
        for (want) |w| {
            const got = try tmp.dir.readFileAlloc(alloc, w[0], 1 << 16);
            defer alloc.free(got);
            std.testing.expectEqualStrings(w[1], got) catch |e| {
                std.debug.print("{s} at {?d} lanes\n", .{ w[0], opts.threads });
                return e;
            };
        }
    }
}

test "the list lambdas filter, transform, test and fold a LIST in place, its elements' fields and the row's columns in reach" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "l.parquet", .data = fixtures.lists_v1_parquet });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const out_path = try std.fs.path.join(alloc, &.{ base, "out.csv" });
    defer alloc.free(out_path);
    const script = try std.fmt.allocPrint(alloc,
        \\LOAD INTO '{s}/n.csv' AS SELECT id, recs[1].b AS b, xs[id] AS x FROM '{s}/l.parquet' ORDER BY id;
        \\LOAD INTO '{s}/q.csv' AS SELECT id FROM '{s}/l.parquet' WHERE EXISTS (SELECT 1 FROM '{s}/l.parquet' t WHERE t.recs[1].a = 2) ORDER BY id;
        \\LOAD INTO '{s}' AS SELECT id, list_filter(xs, x -> x > 1) AS f, list_transform(xs, (x, i) -> x * 10 + i) AS t,
        \\  list_any(xs, x -> x = 2) AS an, list_all(xs, x -> x > 0) AS al, list_reduce(xs, 0, (a, x) -> a + x) AS s,
        \\  list_transform(recs, r -> concat(r.b, id)) AS rb
        \\FROM '{s}/l.parquet' ORDER BY id;
    , .{ base, base, base, base, base, out_path, base });
    defer alloc.free(script);
    const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
    defer alloc.free(out);
    try std.testing.expectEqualStrings(
        "id,f,t,an,al,s,rb\n" ++
            "1,[2],\"[11,22]\",true,true,3,\"[\"\"x1\"\"]\"\n" ++
            "2,[],[],false,true,0,\n" ++
            "3,,,,,,[]\n" ++
            "4,[5],\"[null,52]\",false,false,,\"[\"\"y4\"\"]\"\n",
        out,
    );
    const n = try tmp.dir.readFileAlloc(alloc, "n.csv", 1 << 16);
    defer alloc.free(n);
    try std.testing.expectEqualStrings("id,b,x\n1,x,1\n2,,\n3,,\n4,y,\n", n);
    const q = try tmp.dir.readFileAlloc(alloc, "q.csv", 1 << 16);
    defer alloc.free(q);
    try std.testing.expectEqualStrings("id\n1\n2\n3\n4\n", q);
}

test "vector functions read embeddings pyarrow wrote, a list and a fixed-size list of floats, against a constant and a column; a NULL element or unequal lengths fail unless a CASE keeps them out" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "e.parquet", .data = fixtures.embeddings_pyarrow_parquet });
    try tmp.dir.writeFile(.{ .sub_path = "e.arrow", .data = fixtures.embeddings_fixed_pyarrow_arrow });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    const want =
        "id,cs,l2,sq,g\n" ++
        "1,0.3333333333333333,2.8284271247461903,9,\n" ++
        "2,0.2182178902359924,2.29128784747792,5.25,\n" ++
        "3,,1,0,\n" ++
        "4,,,,\n" ++
        "5,0.6,4.47213595499958,25,\n";
    for ([_][]const u8{ "e.parquet", "e.arrow" }) |file| {
        const script = try std.fmt.allocPrint(alloc,
            \\LOAD INTO '{s}/out.csv' AS SELECT id,
            \\  list_cosine_similarity(embedding, CAST('[1,0,0,0]' AS LIST(DOUBLE))) AS cs,
            \\  list_distance(embedding, CAST('[1,0,0,0]' AS LIST(DOUBLE))) AS l2,
            \\  list_inner_product(embedding, embedding) AS sq,
            \\  CASE WHEN cardinality(embedding) = 2 THEN list_distance(embedding, CAST('[1,0]' AS LIST(DOUBLE))) END AS g
            \\FROM '{s}/{s}' ORDER BY id;
        , .{ base, base, file });
        defer alloc.free(script);
        const out = try runScript(alloc, &tmp, script, &[_]ParamArg{});
        defer alloc.free(out);
        try std.testing.expectEqualStrings(want, out);
    }
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT list_distance(embedding, CAST('[1,0]' AS LIST(DOUBLE))) AS d FROM '$B/e.parquet';", 1, "list_distance: the lists' lengths differ, 4 and 2");
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/out.csv' AS SELECT list_inner_product(embedding, CAST('[1,null,0,0]' AS LIST(DOUBLE))) AS d FROM '$B/e.parquet';", 1, "list_inner_product: a list holds a NULL element");
}

fn lateKeyItems(a: std.mem.Allocator, _: []const u8, _: []const u8) anyerror![]const u8 {
    return a.dupe(u8, "[{\"id\":1,\"sku\":\"a\"},{\"id\":2,\"sku\":\"b\"},{\"id\":3,\"sku\":\"a\",\"promo\":\"x\"}]");
}

test "a CSV read WITH (header = false, comment = '#') numbers its columns and passes over comment lines, on one lane or several, in a folder too" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var feed = std.array_list.Managed(u8).init(a);
    try feed.appendSlice("##,,,,\n# Feed (c)\n# Format: https://tools.ietf.org/html/draft-google-self-published-geofeeds-02,,,,\n##,,,,\n");
    for (0..3000) |i| {
        try feed.writer().print("10.{d}.{d}.0/24,BR,SP-{d},City{d},\n", .{ i / 256, i % 256, i % 3, i % 5 });
        if (i % 500 == 499) try feed.writer().print("# a note, \"with a quote\n", .{});
    }
    try tmp.dir.writeFile(.{ .sub_path = "feed.csv", .data = feed.items });
    try tmp.dir.writeFile(.{ .sub_path = "named.csv", .data = "# exported 2026-11-25\nid,v\n1,a\n# skipped\n2,b\n" });
    try tmp.dir.makeDir("fold");
    try tmp.dir.writeFile(.{ .sub_path = "fold/a.csv", .data = "# first\n1,x\n2,y\n" });
    try tmp.dir.writeFile(.{ .sub_path = "fold/b.csv", .data = "3,z\n# last\n" });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT count(*) AS n, count(DISTINCT column3) AS regions, count(column5) AS postal FROM '$B/feed.csv' WITH (header = false, comment = '#');", threads, &.{});
        try expectFile(&tmp, "o.csv", "n,regions,postal\n3000,3,0\n");
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/named.csv' WITH (comment = '#') ORDER BY id;", threads, &.{});
        try expectFile(&tmp, "o.csv", "id,v\n1,a\n2,b\n");
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/fold/' WITH (header = false, comment = '#') ORDER BY column1;", threads, &.{});
        try expectFile(&tmp, "o.csv", "column1,column2\n1,x\n2,y\n3,z\n");
    }
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/feed.csv' WITH (comment = '//');", "`comment` is the one character that starts a line to pass over");
    try expectRefusedAlike(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/feed.csv' WITH (header = 'sometimes');", "`header` is true or false, not `sometimes`");
}

test "a key or name past the sample is passed over when the query names its columns, JSON, XML and REST alike, and fails a read of every column" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "p.ndjson", .data = "{\"id\":1,\"sku\":\"a\"}\n{\"id\":2,\"sku\":\"b\"}\n{\"id\":3,\"sku\":\"a\",\"promo\":\"x\"}\n" });
    try tmp.dir.writeFile(.{ .sub_path = "p.json", .data = "[{\"id\":1,\"sku\":\"a\"},{\"id\":2,\"sku\":\"b\"},{\"id\":3,\"sku\":\"a\",\"promo\":\"x\"}]" });
    try tmp.dir.writeFile(.{ .sub_path = "p.xml", .data = "<r><x><id>1</id><sku>a</sku></x><x><id>2</id><sku>b</sku></x><x promo=\"y\"><id>3</id><sku>a</sku><promo>x</promo></x></r>" });
    var srv: basalt.http_fake.EchoServer = undefined;
    try srv.start(lateKeyItems, 0);
    defer srv.stop();
    const rest = try std.fmt.allocPrint(a, "HTTP('{s}/items')", .{try srv.url(a)});
    for ([_][]const u8{ "'$B/p.ndjson'", "'$B/p.json'", "'$B/p.xml'", rest }) |src| {
        for ([_]usize{ 1, 4 }) |threads| {
            try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT count(*) AS n, count(DISTINCT sku) AS skus FROM {s} WITH (sample = 2);", .{src}), threads, &.{});
            try expectFile(&tmp, "o.csv", "n,skus\n3,2\n");
            try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT count(*) AS n FROM {s} WITH (sample = 2);", .{src}), threads, &.{});
            try expectFile(&tmp, "o.csv", "n\n3\n");
        }
        try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT id FROM {s} WITH (sample = 2) WHERE sku = 'a' ORDER BY id;", .{src}), 1, &.{});
        try expectFile(&tmp, "o.csv", "id\n1\n3\n");
        try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT id FROM {s} WITH (sample = 2) WHERE search((sku), 'a') ORDER BY id;", .{src}), 1, &.{});
        try expectFile(&tmp, "o.csv", "id\n1\n3\n");
        for ([_][]const u8{ "SELECT *", "SELECT * EXCEPT (id)" }) |sel|
            try expectRunRefuses(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS {s} FROM {s} WITH (sample = 2);", .{ sel, src }), 1, "not among the");
        try expectRunRefuses(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT id FROM {s} WITH (sample = 2) WHERE search(*, 'a');", .{src}), 1, "not among the");
    }
}

fn wrongTypeItems(a: std.mem.Allocator, _: []const u8, _: []const u8) anyerror![]const u8 {
    return a.dupe(u8, "[{\"id\":1,\"sku\":\"a\",\"preco\":1.5},{\"id\":2,\"sku\":\"b\",\"preco\":2.5},{\"id\":3,\"sku\":\"a\",\"preco\":\"abc\"}]");
}

test "a value past the sample that its column cannot read fails only a read that takes the column, CSV, JSON, XML and REST alike" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "w.ndjson", .data = "{\"id\":1,\"sku\":\"a\",\"preco\":1.5}\n{\"id\":2,\"sku\":\"b\",\"preco\":2.5}\n{\"id\":3,\"sku\":\"a\",\"preco\":\"abc\"}\n" });
    try tmp.dir.writeFile(.{ .sub_path = "w.json", .data = "[{\"preco\":1.5,\"id\":1,\"sku\":\"a\"},{\"preco\":2.5,\"id\":2,\"sku\":\"b\"},{\"preco\":\"abc\",\"id\":3,\"sku\":\"a\"}]" });
    try tmp.dir.writeFile(.{ .sub_path = "w.xml", .data = "<r><x><preco>1.5</preco><id>1</id><sku>a</sku></x><x><preco>2.5</preco><id>2</id><sku>b</sku></x><x><preco>abc</preco><id>3</id><sku>a</sku></x></r>" });
    var srv: basalt.http_fake.EchoServer = undefined;
    try srv.start(wrongTypeItems, 0);
    defer srv.stop();
    const rest = try std.fmt.allocPrint(a, "HTTP('{s}/items')", .{try srv.url(a)});
    for ([_][]const u8{ "'$B/w.ndjson'", "'$B/w.json'", "'$B/w.xml'", rest }) |src| {
        for ([_]usize{ 1, 4 }) |threads| {
            try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT count(*) AS n FROM {s} WITH (sample = 2);", .{src}), threads, &.{});
            try expectFile(&tmp, "o.csv", "n\n3\n");
            try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT count(sku) AS n, max(id) AS m FROM {s} WITH (sample = 2);", .{src}), threads, &.{});
            try expectFile(&tmp, "o.csv", "n,m\n3,3\n");
        }
        for ([_][]const u8{ "SELECT *", "SELECT sum(preco) AS s" }) |sel|
            try expectRunRefuses(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS {s} FROM {s} WITH (sample = 2);", .{ sel, src }), 1, "abc");
    }
    for ([_][]const u8{ "'$B/w.ndjson'", "'$B/w.json'", "'$B/w.xml'" }) |src| for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT * EXCEPT (preco) FROM {s} WITH (sample = 2) ORDER BY id;", .{src}), threads, &.{});
        try expectFile(&tmp, "o.csv", "id,sku\n1,a\n2,b\n3,a\n");
    };
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/w.ndjson' WITH (sample = 2);", 1, "w.ndjson: JSON row 3: the value \"abc\" in `preco`");
    try expectRunRefuses(alloc, &tmp, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT * FROM {s} WITH (sample = 2);", .{rest}), 1, "API item 3: the value \"abc\" in `preco`");
    const base = try tmp.dir.realpathAlloc(a, ".");
    var diag: Diag = .{};
    const script = try std.fmt.allocPrint(a, "PARAM p INT DEFAULT 1;\nLOAD INTO '{s}/o.csv' AS\n  SELECT * FROM '{s}/w.ndjson' WITH (sample = 2);", .{ base, base });
    if (exec(alloc, script, .{ .threads = 1, .log = .{ .quiet = true } }, &diag)) |_| return error.TestUnexpectedResult else |_| {}
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "JSON row 3") != null);
    try std.testing.expectEqual(@as(u32, 2), diag.pos.?.line);
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/w.ndjson/o.csv' AS SELECT 1 AS a;", 1, "NotDir");

    var text = std.array_list.Managed(u8).init(a);
    try text.appendSlice("id,sku\n");
    for (0..1500) |i| try text.print("{d},a\n", .{i});
    try text.appendSlice("abc,b\n\n");
    try tmp.dir.writeFile(.{ .sub_path = "w.csv", .data = text.items });
    for ([_]usize{ 1, 4 }) |threads| {
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT count(*) AS n FROM '$B/w.csv';", threads, &.{});
        try expectFile(&tmp, "o.csv", "n\n1501\n");
        try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT count(DISTINCT sku) AS n FROM '$B/w.csv';", threads, &.{});
        try expectFile(&tmp, "o.csv", "n\n2\n");
        try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT max(id) AS m FROM '$B/w.csv';", threads, "'abc' is not an INT");
    }
}

test "a JSON key or value past the sample fails the read, a larger WITH (sample = N) reads it, and a sample that is no count is refused" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "late.ndjson", .data = "{\"id\":1}\n{\"id\":2}\n{\"id\":3,\"note\":\"x\"}\n" });
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/late.ndjson' WITH (sample = 2);", 1, "the key `note` is not among the keys of the rows sampled");
    try checkAndRun(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/late.ndjson' WITH (sample = 3);", 1, &.{});
    try expectFile(&tmp, "o.csv", "id,note\n1,\n2,\n3,x\n");
    try expectRunRefuses(alloc, &tmp, "LOAD INTO '$B/o.csv' AS SELECT * FROM '$B/late.ndjson' WITH (sample = 0);", 1, "`sample` takes a whole number of rows, 1 or more");
}
