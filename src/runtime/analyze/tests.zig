//! Analysis tests over whole programs: a script parsed and analyzed offline, each
//! checking the plan, the schemas it resolves, or the error a construct gives.

const analyze = @import("../analyze.zig").analyze;
const analyze_mod = @import("../analyze.zig");
const analyzeWith = @import("../analyze.zig").analyzeWith;
const ParamOverride = @import("../analyze.zig").ParamOverride;
const analyzeCsv = @import("testing_util.zig").analyzeCsv;
const ast = @import("../../lang/ast.zig");
const Diag = @import("../analyze.zig").Diag;
const expectAnalyzeErr = @import("testing_util.zig").expectAnalyzeErr;
const ParamMap = std.StringHashMap(*const ast.Expr);
const parse = @import("../analyze.zig").parse;
const parser = @import("../../lang/sql_parser.zig");
const pushdown = @import("../pushdown.zig");
const Stage = @import("../analyze.zig").Stage;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const substFilterParams = @import("../analyze.zig").substFilterParams;
const types = @import("../../lang/types.zig");

test "analyze a CSV map pipeline: structure, offline schema, physical" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const src = try msgfmt.allocPrint(
        a,
        "LOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}' WHERE CAST(amount AS INT) >= 50;",
        .{in},
    );
    const prog = try parse(a, src);
    var diag = Diag{};
    const plan = try analyze(a, prog, &diag);

    try std.testing.expectEqual(@as(usize, 1), plan.outputs.len);
    const o = plan.outputs[0];
    try std.testing.expectEqualStrings("csv", o.source.connector);
    try std.testing.expect(o.source.schema != null);
    try std.testing.expectEqual(@as(usize, 2), o.source.schema.?.fields.len);
    try std.testing.expectEqual(@as(usize, 2), o.stages.len);
    try std.testing.expectEqualStrings("filter", o.stages[0].kind);
    try std.testing.expectEqualStrings("select", o.stages[1].kind);
    try std.testing.expect(!o.physical.has_breaker);
    try std.testing.expect(o.physical.path == .lanes);
}

test "physical plan: a SQL source's descents and key-range split, as the run tries them" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const conn = "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', database = 'd');\n";
    const Split = std.meta.Tag(@import("../path.zig").Split);

    const cases = [_]struct { q: []const u8, split: Split, whole: bool = false, top_n: bool = false, breaker: ?bool = null }{
        .{ .q = "SELECT a FROM pg.t WHERE b > 0", .split = .map, .breaker = false },
        .{ .q = "SELECT g, COUNT(*) AS n FROM pg.t GROUP BY g", .split = .agg, .whole = true },
        .{ .q = "SELECT g, COUNT(*) AS n FROM pg.t GROUP BY g ORDER BY n DESC LIMIT 5", .split = .agg, .whole = true },
        .{ .q = "SELECT DISTINCT COUNT(*) AS n FROM pg.t GROUP BY g", .split = .agg, .whole = true },
        .{ .q = "SELECT a FROM pg.t ORDER BY a DESC LIMIT 10", .split = .none, .top_n = true },
        .{ .q = "SELECT * FROM pg.orders ORDER BY id", .split = .none, .breaker = true },
        .{ .q = "SELECT DISTINCT a FROM pg.t", .split = .none },
        .{ .q = "WITH k AS (SELECT * FROM 'k.csv') SELECT t.a, k.b FROM pg.t t JOIN k ON t.a = k.a", .split = .map_join },
        .{ .q = "WITH k AS (SELECT * FROM 'k.csv') SELECT k.b, COUNT(*) AS n FROM pg.t t JOIN k ON t.a = k.a GROUP BY k.b", .split = .none },
        .{ .q = "SELECT g, COUNT(*) AS n FROM pg.QUERY($$SELECT * FROM t$$) GROUP BY g", .split = .none, .whole = true },
        .{ .q = "SELECT * FROM pg.QUERY($$SELECT 1 AS x$$)", .split = .none, .breaker = false },
    };

    for (cases) |c| {
        const src = try msgfmt.allocPrint(a, "{s}LOAD INTO '/tmp/o.csv' AS {s};", .{ conn, c.q });
        const prog = try parse(a, src);
        var diag = Diag{};
        const plan = try analyze(a, prog, &diag);
        const s = plan.outputs[0].physical.path.sql;
        try std.testing.expectEqual(c.split, std.meta.activeTag(s.split));
        try std.testing.expectEqual(c.whole, s.whole_agg != null);
        try std.testing.expectEqual(c.top_n, s.top_n);
        if (c.breaker) |b| try std.testing.expectEqual(b, plan.outputs[0].physical.has_breaker);
    }
}

test "physical plan: which file reads divide into morsels" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const cases = [_]struct { from: []const u8, morsel: bool }{
        .{ .from = "'/data/x.parquet'", .morsel = true },
        .{ .from = "'https://h/x.parquet'", .morsel = true },
        .{ .from = "'s3://bkt/x.parquet'", .morsel = true },
        .{ .from = "'/data/x.csv'", .morsel = true },
        .{ .from = "'https://h/x.csv'", .morsel = false },
        .{ .from = "'az://acct/c/x.csv'", .morsel = false },
        .{ .from = "RANGE(10)", .morsel = false },
        .{ .from = "fixed('/data/x.ret', 240, TRUE)", .morsel = true },
        .{ .from = "lines('/data/x.log.gz')", .morsel = false },
        .{ .from = "lines('sftp://h/x.log')", .morsel = false },
        .{ .from = "split('/data/x.edi', '~')", .morsel = true },
        .{ .from = "split('/data/x.edi', '<>')", .morsel = false },
        .{ .from = "'ftp://h/x.csv'", .morsel = true },
        .{ .from = "'/data/x.csv.gz'", .morsel = false },
    };

    for (cases) |c| {
        const src = try msgfmt.allocPrint(a, "LOAD INTO '/tmp/o.csv' AS SELECT * FROM {s};", .{c.from});
        const prog = try parse(a, src);
        var diag = Diag{};
        const plan = try analyze(a, prog, &diag);
        try std.testing.expectEqual(c.morsel, plan.outputs[0].physical.path == .lanes);
    }
}

test "analyze a SQL table pipeline: the schema stays unresolved offline" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parse(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (
        \\  host = 'h', user = 'u', password = 'p', database = 'd'
        \\);
        \\LOAD INTO '/tmp/x.csv' AS SELECT * FROM pg.orders WHERE amount > 0;
    );
    var diag = Diag{};
    const plan = try analyze(a, prog, &diag);
    try std.testing.expect(plan.outputs[0].source.schema == null);
}

test "analyze pushdown preview: a CTE, derived table or table function at the head sends its WHERE to the source" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const conn = "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');\n";
    const queries = [_][]const u8{
        "LOAD INTO '/tmp/x.csv' AS WITH o AS (SELECT id, amount FROM pg.orders WHERE amount > 0) SELECT id FROM o;",
        "LOAD INTO '/tmp/x.csv' AS SELECT id FROM (SELECT id, amount FROM pg.orders WHERE amount > 0) d;",
        "CREATE FUNCTION pos(lo INT) RETURNS TABLE AS SELECT id, amount FROM pg.orders WHERE amount > $lo;\nLOAD INTO '/tmp/x.csv' AS SELECT id FROM pos(0);",
        "LOAD INTO '/tmp/x.csv' AS SELECT id FROM (SELECT id, amount AS amt FROM pg.orders) d WHERE amt > 0;",
    };
    for (queries) |q| {
        var diag = Diag{};
        const plan = try analyze(a, try parse(a, try std.mem.concat(a, u8, &.{ conn, q })), &diag);
        const src = plan.outputs[0].source;
        try std.testing.expectEqualStrings("postgres", src.connector);
        try std.testing.expectEqualStrings("(\"amount\" > 0)", src.pushdown);
        try std.testing.expect(std.mem.indexOf(u8, src.detail, "(via binding ") != null);
    }
    var diag = Diag{};
    const w = try analyze(a, try parse(a, conn ++
        "LOAD INTO '/tmp/x.csv' AS WITH r AS (SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM pg.orders WHERE amount > 0) SELECT id FROM r WHERE rn = 1;"), &diag);
    try std.testing.expectEqualStrings("", w.outputs[0].source.pushdown);
}

test "analyze pushdown preview: a chain of CTEs over one read sends every WHERE it can, and lists its stages" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const conn = "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');\n";

    var diag = Diag{};
    const plain = try analyze(a, try parse(a, conn ++
        "LOAD INTO '/tmp/x.csv' AS WITH a AS (SELECT id, amt, k FROM pg.t WHERE amt > 1), b AS (SELECT id, k FROM a WHERE id < 100) SELECT id FROM b WHERE k = 'x';"), &diag);
    const src = plain.outputs[0].source;
    try std.testing.expectEqualStrings("(\"amt\" > 1) AND (\"id\" < 100) AND (\"k\" = 'x')", src.pushdown);
    try std.testing.expect(std.mem.indexOf(u8, src.detail, "(via binding b, a)") != null);
    var filters: usize = 0;
    for (plain.outputs[0].stages) |st| {
        if (std.mem.eql(u8, st.kind, "filter")) filters += 1;
    }
    try std.testing.expectEqual(@as(usize, 3), filters);

    const computed = try analyze(a, try parse(a, conn ++
        "LOAD INTO '/tmp/x.csv' AS WITH a AS (SELECT id, amt * 2 AS dbl FROM pg.t), b AS (SELECT id FROM a WHERE dbl > 5 AND id < 100) SELECT id FROM b;"), &diag);
    try std.testing.expectEqualStrings("(\"id\" < 100)", computed.outputs[0].source.pushdown);
}

test "check folds an expression LET over known values as the run does, and leaves one over an unbound PARAM" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_]struct { src: []const u8, cli: []const ParamOverride = &.{}, err: ?[]const u8 }{
        .{ .src = "LET m = 1 / 0;\nSELECT $m AS x;", .err = "LET `m`: division by zero" },
        .{ .src = "LET m = CAST('abc' AS INT);\nSELECT $m AS x;", .err = "LET `m`: CAST: 'abc' is not an INT" },
        .{ .src = "PARAM n INT DEFAULT 4;\nLET r = 100 / $n;\nLET s = $r + 1;\nSELECT $s AS x;", .err = null },
        .{ .src = "PARAM n INT DEFAULT 4;\nLET r = 100 / $n;\nSELECT $r AS x;", .cli = &.{.{ .name = "n", .value = "0" }}, .err = "LET `r`: division by zero" },
        .{ .src = "PARAM n INT;\nLET r = 100 / $n;\nSELECT $r AS x;", .err = null },
    };
    for (cases) |c| {
        var diag = Diag{};
        const got = analyzeWith(a, try parse(a, c.src), c.cli, &diag);
        if (c.err) |want| {
            try std.testing.expectError(error.AnalyzeFailed, got);
            try std.testing.expectEqualStrings(want, diag.msg);
        } else _ = try got;
    }
}

test "analyze: a condition in ON on a connection's table on the right is the WHERE that side sends" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = Diag{};
    const plan = try analyze(a, try parse(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');
        \\LOAD INTO '/tmp/x.csv' AS SELECT o.id, c.name FROM pg.orders AS o INNER JOIN pg.customers AS c ON 1 = 1 AND c.active = 1 AND c.deleted <> '*' AND c.cid = o.cid;
    ), &diag);
    var join: ?Stage = null;
    for (plan.outputs[0].stages) |st| {
        if (std.mem.eql(u8, st.kind, "join")) join = st;
    }
    try std.testing.expect(std.mem.indexOf(u8, join.?.right_pushdown, "(\"active\" = 1)") != null);
    try std.testing.expect(std.mem.indexOf(u8, join.?.right_pushdown, "text comparisons decided by the collation at run time") != null);
}

test "analyze: EXPLAIN tells which side's SQL read takes the other side's join keys" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { join: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .join = "FROM 'sheet.csv' s JOIN pg.centers AS c ON c.code = s.cr", .want = "the right read takes the left side's keys" },
        .{ .join = "FROM pg.orders AS o JOIN 'sheet.csv' s ON s.cr = o.code", .want = "the left read takes the right side's keys" },
        .{ .join = "FROM pg.orders AS o LEFT JOIN 'sheet.csv' s ON s.cr = o.code", .want = "" },
        .{ .join = "FROM 'sheet.csv' s JOIN pg.centers AS c ON c.code = s.cr WITH (key_pushdown = false)", .want = "" },
        .{ .join = "FROM pg.orders AS o JOIN 'sheet.csv' s ON s.cr = o.code JOIN 'tags.csv' t ON t.k = o.kind", .want = "the head read takes the right side's keys too" },
        .{ .join = "FROM pg.orders AS o JOIN 'sheet.csv' s ON s.cr = o.code LEFT JOIN 'tags.csv' t ON t.k = o.kind", .want = "" },
        .{ .join = "FROM pg.orders AS o LEFT JOIN 'sheet.csv' s ON s.cr = o.code JOIN 'tags.csv' t ON t.k = o.kind", .want = "" },
    };
    for (cases) |c| {
        var diag = Diag{};
        const src = try msgfmt.allocPrint(a,
            \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');
            \\LOAD INTO '/tmp/x.csv' AS SELECT * {s};
        , .{c.join});
        const plan = try analyze(a, try parse(a, src), &diag);
        var join: ?Stage = null;
        for (plan.outputs[0].stages) |st| {
            if (std.mem.eql(u8, st.kind, "join")) join = st;
        }
        if (c.want.len == 0) {
            try std.testing.expectEqualStrings("", join.?.key_pushdown);
        } else try std.testing.expect(std.mem.startsWith(u8, join.?.key_pushdown, c.want));
    }
}

test "analyze pushdown preview: an untranslatable filter is not pushed (stays engine-side)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parse(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', database = 'd');
        \\LOAD INTO '/tmp/x.csv' AS SELECT * FROM pg.t WHERE amount + 1 > 5;
    );
    var diag = Diag{};
    const plan = try analyze(a, prog, &diag);
    try std.testing.expectEqualStrings("", plan.outputs[0].source.pushdown);
}

test "type flow fills out_schema for resolved sources" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });
    const src = try msgfmt.allocPrint(a, "LOAD INTO '/tmp/x.csv' AS SELECT id, CAST(amount AS INT) * 2 AS d FROM '{s}';", .{in});
    var diag = Diag{};
    const plan = try analyze(a, try parse(a, src), &diag);
    const sel = plan.outputs[0].stages[0];
    try std.testing.expect(sel.out_schema != null);
    try std.testing.expectEqual(@as(usize, 2), sel.out_schema.?.fields.len);
    try std.testing.expectEqual(types.TypeKind.int, sel.out_schema.?.fields[1].ty.kind);
}

test "type flow catches a type error in an expression" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,name\n1,x\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });
    const src = try msgfmt.allocPrint(a, "LOAD INTO '/tmp/x.csv' AS SELECT * FROM '{s}' WHERE NOT name;", .{in});
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, src), &diag));
    try std.testing.expectEqualStrings("`not` needs a bool operand", diag.msg);
}

test "a CASE WHEN over a non-condition, and a CASE value against a WHEN of another type, name the CASE and both types" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,name\n1,x\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });
    const Case = struct { sel: []const u8, msg: []const u8 };
    for ([_]Case{
        .{ .sel = "CASE WHEN name THEN 1 ELSE 0 END", .msg = "CASE WHEN takes a condition, and this one is STRING: compare it (`x = 'S'`) or CAST it to BOOL" },
        .{ .sel = "CASE name WHEN 1 THEN 'one' END", .msg = "CASE compares its value, STRING, with each WHEN, and this one is INT: CAST one to the other's type" },
    }) |c| {
        const src = try msgfmt.allocPrint(a, "LOAD INTO '/tmp/x.csv' AS SELECT {s} AS v FROM '{s}';", .{ c.sel, in });
        var diag = Diag{};
        try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, src), &diag));
        try std.testing.expectEqualStrings(c.msg, diag.msg);
    }
}

test "an S3 target whose bucket a loop variable names is judged once rendered, not as its template" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parse(a, "FOR EACH ROW OF ('/tmp/b.csv') AS (b) LOAD INTO IDENTIFIER('s3://' || $b || '/o.csv') AS SELECT 1 AS a; END FOR;");
    var diag = Diag{};
    _ = try analyze(a, prog, &diag);
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, "LOAD INTO 's3://Bad_Bucket/o.csv' AS SELECT 1 AS a;"), &diag));
}

test "analyze rejects unknown connection" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parse(a, "LOAD INTO '/tmp/x.csv' AS SELECT * FROM nope.t;");
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, prog, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "unknown connection") != null);
}

test "analyze checks the stages after a join against the joined schema" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const csv_data = "id,name,amount\n1,x,10\n";

    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, csv_data, "WITH r AS (SELECT id AS rid, name AS rname FROM '$IN') SELECT SUM(CAST(nope AS INT)) AS x FROM '$IN' JOIN r ON id = rid", &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "nope") != null);

    diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, csv_data, "WITH r AS (SELECT id AS rid, name AS rname FROM '$IN') SELECT id FROM '$IN' JOIN r ON id = rid WHERE missing = 'x'", &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "missing") != null);

    diag = Diag{};
    const plan = try analyzeCsv(a, csv_data, "WITH r AS (SELECT id AS rid, name AS rname FROM '$IN') SELECT rname, SUM(CAST(amount AS INT)) AS total FROM '$IN' JOIN r ON id = rid WHERE rname <> '' GROUP BY rname", &diag);
    const stages = plan.outputs[0].stages;
    var join_schema: ?types.Schema = null;
    for (stages) |st| {
        if (std.mem.eql(u8, st.kind, "join")) join_schema = st.out_schema;
    }
    const js = join_schema orelse return error.TestUnexpectedResult;
    try std.testing.expect(js.indexOf("rname") != null);
    try std.testing.expect(js.indexOf("amount") != null);
    try std.testing.expect(stages[stages.len - 1].out_schema != null);
}

test "analyze: a join with no `=` key is a range or nested-loop join, its ON checked over both sides, and says so unresolved" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const csv_data = "id,name,amount\n1,x,10\n";
    const r = "WITH r AS (SELECT id AS rid, name AS rname FROM '$IN') ";
    const Case = struct { q: []const u8, want: []const u8 };
    const cases = [_]Case{
        .{ .q = "SELECT * FROM '$IN' JOIN r ON id < rid", .want = "inner r (range)" },
        .{ .q = "SELECT * FROM '$IN' LEFT JOIN r ON name BETWEEN rname AND rname", .want = "left r (range)" },
        .{ .q = "SELECT * FROM '$IN' FULL JOIN r ON id = rid OR name = rname", .want = "full r (nested-loop)" },
        .{ .q = "SELECT * FROM '$IN' JOIN r ON id = rid", .want = "inner r" },
    };
    for (cases) |c| {
        var diag = Diag{};
        const plan = try analyzeCsv(a, csv_data, try std.mem.concat(a, u8, &.{ r, c.q }), &diag);
        var join: ?Stage = null;
        for (plan.outputs[0].stages) |st| {
            if (std.mem.eql(u8, st.kind, "join")) join = st;
        }
        try std.testing.expectEqualStrings(c.want, join.?.detail);
        try std.testing.expectEqualStrings("", join.?.key_pushdown);
    }

    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, csv_data, r ++ "SELECT * FROM '$IN' LEFT JOIN r ON id < nope", &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "nope") != null);
    diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, csv_data, r ++ "SELECT * FROM '$IN' JOIN r ON name BETWEEN rname AND rid", &diag));
    try std.testing.expectEqualStrings("cannot compare `name` (string) with `rid` (int) — CAST one side to the other's type", diag.msg);

    diag = Diag{};
    const remote = try analyzeCsv(a, csv_data, "WITH r AS (SELECT * FROM 'http://127.0.0.1:9/r.csv') SELECT * FROM '$IN' JOIN r ON id < r.rid", &diag);
    var rj: ?Stage = null;
    for (remote.outputs[0].stages) |st| {
        if (std.mem.eql(u8, st.kind, "join")) rj = st;
    }
    try std.testing.expectEqualStrings("inner r (no key: range or nested-loop, decided at run time)", rj.?.detail);
}

test "analyze rejects a program with nothing to run" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parse(a, "PARAM x INT DEFAULT 1;");
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, prog, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "nothing to run") != null);
}

test "analyze rejects `* rename` onto a duplicate column name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try expectAnalyzeErr(ar.allocator(), "id,name\n1,x\n", "SELECT * RENAME (id AS name) FROM '$IN'", "`* rename` produces duplicate column `name`");
}

test "analyze rejects `is empty` on a non-string operand" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try expectAnalyzeErr(ar.allocator(), "id,amount\n1,100\n", "SELECT * FROM '$IN' WHERE CAST(amount AS INT) IS EMPTY", "`is empty` needs a string operand (got int)");
}

test "analyze: an undeclared `$name` is refused by name, never read as the column it spells" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, "id,tag\n1,x\n", "SELECT $tag AS t FROM '$IN'", &diag));
    try std.testing.expectEqualStrings("unknown `$tag`: no PARAM, LET or loop variable of that name", diag.msg);
    var grouped = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, "id,g\n1,x\n", "SELECT $tag AS t, g, COUNT(*) AS n FROM '$IN' GROUP BY g", &grouped));
    try std.testing.expectEqualStrings("unknown `$tag`: no PARAM, LET or loop variable of that name", grouped.msg);
    const conn = "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');\n";
    var sql_diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, conn ++ "LOAD INTO '/tmp/x.csv' AS SELECT id FROM pg.orders WHERE day >= $since;"), &sql_diag));
    try std.testing.expectEqualStrings("unknown `$since`: no PARAM, LET or loop variable of that name", sql_diag.msg);
    var ok = Diag{};
    _ = try analyze(a, try parse(a, conn ++
        \\PARAM since DATE DEFAULT '2026-01-01';
        \\LET hi = (SELECT max(id) AS m FROM pg.orders);
        \\LOAD INTO '/tmp/x.csv' AS SELECT id, $since AS s FROM pg.orders WHERE day >= $since AND id <= $hi;
        \\FOR EACH ROW OF (SELECT 'a' AS r) AS (r)
        \\  LOAD INTO '/tmp/y.csv' AS SELECT id FROM pg.orders WHERE region = $r;
        \\END FOR;
    ), &ok);
    var body = Diag{};
    _ = try analyze(a, try parse(a, conn ++
        \\FOR EACH ROW OF (SELECT 'a' AS r) AS (r)
        \\  SELECT $r AS r, (SELECT count(*) FROM pg.orders) AS n;
        \\END FOR;
        \\CREATE FUNCTION f(r) AS BEGIN
        \\  SELECT id FROM pg.orders WHERE id = (SELECT max(id) FROM pg.orders);
        \\END;
    ), &body);
}

test "analyze: a numeric aggregate refuses a non-numeric argument at plan time" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, "id,d\n1,2024-01-01\n", "SELECT SUM(d) AS s FROM '$IN'", &diag));
    try std.testing.expectEqualStrings("`sum` needs a numeric argument, got date", diag.msg);
    diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, "id,d\n1,2.5\n", "SELECT bit_and(d) AS s FROM '$IN'", &diag));
    try std.testing.expectEqualStrings("`bit_and` needs an INT argument, got float", diag.msg);
    diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, "id,s\n1,x\n", "SELECT id FROM '$IN' WHERE s > 5", &diag));
    try std.testing.expectEqualStrings("cannot compare `s` (string) with 5 (int) — CAST one side to the other's type", diag.msg);
    diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyzeCsv(a, "id,s\n1,x\n", "SELECT id FROM '$IN' WHERE CAST(s AS INT) * 2 < upper(s)", &diag));
    try std.testing.expect(std.mem.startsWith(u8, diag.msg, "cannot compare an expression (int) with `upper(…)` (string)"));
    try std.testing.expectEqual(@as(u32, "s AS INT) * 2 < upper".len), diag.end.?.col - diag.pos.?.col);
    var ok = Diag{};
    _ = try analyzeCsv(a, "id,s\n1,x\n", "SELECT SUM(s) AS n, MIN(s) AS lo FROM '$IN'", &ok);
}

test "analyze rejects `?.` safe navigation on a plain column reference" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try expectAnalyzeErr(ar.allocator(), "id,name\n1,x\n", "SELECT name?.foo AS v FROM '$IN'", "`?.` (safe navigation) only applies to JSON-param paths");
}

test "check accepts a filter over a statement-level LET (and rejects a LET/PARAM clash)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const src = try msgfmt.allocPrint(a,
        \\PARAM floor INT DEFAULT 10;
        \\LET cutoff = $floor * 5;
        \\LOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}' WHERE CAST(amount AS INT) >= $cutoff;
    , .{in});
    const prog = try parse(a, src);
    var diag = Diag{};
    const plan = try analyze(a, prog, &diag);
    try std.testing.expectEqual(@as(usize, 1), plan.outputs.len);
    try std.testing.expectEqualStrings("filter", plan.outputs[0].stages[0].kind);
    const clash = try msgfmt.allocPrint(a,
        \\PARAM cutoff INT DEFAULT 10;
        \\LET cutoff = 5;
        \\LOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}';
    , .{in});
    const cprog = try parse(a, clash);
    var cdiag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, cprog, &cdiag));
    try std.testing.expect(std.mem.indexOf(u8, cdiag.msg, "declared twice") != null);
}

test "check rejects a script whose THROW guard fires, and passes one whose WHEN is false" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const fires = try msgfmt.allocPrint(a,
        \\PARAM tbl STRING DEFAULT '';
        \\THROW 'tbl is required (e.g. -p tbl=SC5)' WHEN $tbl IS EMPTY;
        \\LOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}';
    , .{in});
    var fdiag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, fires), &fdiag));
    try std.testing.expectEqualStrings("tbl is required (e.g. -p tbl=SC5)", fdiag.msg);
    try std.testing.expect(fdiag.thrown);

    const holds = try msgfmt.allocPrint(a,
        \\PARAM tbl STRING DEFAULT 'SC5';
        \\THROW 'tbl is required (e.g. -p tbl=SC5)' WHEN $tbl IS EMPTY;
        \\LOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}';
    , .{in});
    var hdiag = Diag{};
    const plan = try analyze(a, try parse(a, holds), &hdiag);
    try std.testing.expectEqual(@as(usize, 1), plan.outputs.len);

    const bare = try msgfmt.allocPrint(a,
        \\LET tag = 'zz';
        \\THROW 'unreachable branch: ' || $tag;
        \\LOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}';
    , .{in});
    var bdiag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, bare), &bdiag));
    try std.testing.expectEqualStrings("unreachable branch: zz", bdiag.msg);
    try std.testing.expect(bdiag.thrown);

    var udiag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, "LOAD INTO '/tmp/x.csv' AS SELECT nope FROM RANGE(1);"), &udiag));
    try std.testing.expect(!udiag.thrown);
}

test "analyze: an unknown name is underlined where it is written, not at its statement" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const Case = struct { src: []const u8, line: u32, col: u32, end_col: u32, msg: []const u8 = "" };
    const cases = [_]Case{
        .{ .src = "LOAD INTO '/tmp/x.csv' AS\nSELECT range\nFROM RANGE(3)\nWHERE nosuch > 1;", .line = 4, .col = 7, .end_col = 13, .msg = "unknown field `nosuch`" },
        .{ .src = "SELECT nope FROM RANGE(3);", .line = 1, .col = 8, .end_col = 12 },
        .{ .src = "SELECT range,\n       upper(nope) AS u\nFROM RANGE(3);", .line = 2, .col = 14, .end_col = 18 },
        .{ .src = "SELECT frobnicate(range) AS f FROM RANGE(3);", .line = 1, .col = 8, .end_col = 18 },
        .{ .src = "SELECT substr(range) AS s FROM RANGE(3);", .line = 1, .col = 8, .end_col = 14 },
        .{ .src = "SELECT range FROM RANGE(3) ORDER BY zz;", .line = 1, .col = 37, .end_col = 39 },
        .{ .src = "SELECT \"no such\" FROM RANGE(3);", .line = 1, .col = 8, .end_col = 17 },
    };
    for (cases) |c| {
        var diag = Diag{};
        try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, c.src), &diag));
        errdefer std.debug.print("case: {s} -> {s} at {?}..{?}\n", .{ c.src, diag.msg, diag.pos, diag.end });
        try std.testing.expectEqual(c.line, diag.pos.?.line);
        try std.testing.expectEqual(c.col, diag.pos.?.col);
        try std.testing.expectEqual(c.line, diag.end.?.line);
        try std.testing.expectEqual(c.end_col, diag.end.?.col);
        if (c.msg.len > 0) try std.testing.expectEqualStrings(c.msg, diag.msg);
    }
}

test "analyze: string builtins refuse a non-INT position but coerce scalars to text" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,name\n1,ann\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const bad = try msgfmt.allocPrint(a, "LOAD INTO '/tmp/x.csv' AS SELECT substr(id, 'a', 'b') AS s FROM '{s}';", .{in});
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, bad), &diag));
    try std.testing.expectEqualStrings("`substr` start must be an INT, got string", diag.msg);

    const ok = try msgfmt.allocPrint(a, "LOAD INTO '/tmp/x.csv' AS SELECT concat(id, '-', name) AS c, lpad(id, 5, '0') AS p, length(id) AS n FROM '{s}';", .{in});
    var diag2 = Diag{};
    _ = try analyze(a, try parse(a, ok), &diag2);
}

test "analyze: CREATE FUNCTION cannot shadow a builtin or an aggregate" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    inline for (.{ "upper", "sum" }) |name| {
        const src = try msgfmt.allocPrint(a, "CREATE FUNCTION {s}(x) AS 999; SELECT 1 AS a;", .{name});
        var diag = Diag{};
        try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, src), &diag));
        try std.testing.expectEqualStrings("`" ++ name ++ "` is a built-in function and cannot be redefined", diag.msg);
    }
}

test "analyze: a window stage resolves its schema — the input plus one typed column per function" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parse(a,
        \\LOAD INTO '/tmp/x.csv' AS
        \\SELECT y, LAG(rev) OVER (ORDER BY y) AS prev, SUM(rev) OVER (ORDER BY y) AS run
        \\FROM (SELECT 'a' AS y, CAST(1 AS DECIMAL(10,2)) AS rev) m;
    );
    var diag = Diag{};
    const plan = try analyze(a, prog, &diag);
    var found = false;
    for (plan.outputs[0].stages) |st| {
        if (!std.mem.eql(u8, st.kind, "window")) continue;
        found = true;
        const s = st.out_schema orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(usize, 4), s.fields.len);
        try std.testing.expect(std.mem.startsWith(u8, s.fields[2].name, "__w"));
        try std.testing.expect(s.fields[2].ty.kind == .decimal and s.fields[2].ty.nullable);
        try std.testing.expect(std.mem.startsWith(u8, s.fields[3].name, "__w"));
        try std.testing.expect(s.fields[3].ty.kind == .decimal and s.fields[3].ty.scale == 2 and s.fields[3].ty.nullable);
    }
    try std.testing.expect(found);
}

test "a $param or LET in a filter reaches the pushdown as its value, never as a column" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\CREATE CONNECTION db TYPE sqlserver OPTIONS (host = 'h');
        \\LET c = 1;
        \\PARAM n INT DEFAULT 5;
        \\EXPLAIN SELECT * FROM db.dbo.t WHERE b >= $c AND k < $n;
    , &pdiag);
    var diag = Diag{};
    const plan = try analyze(a, prog, &diag);
    try std.testing.expectEqualStrings("(([b] >= 1) AND ([k] < 5))", plan.outputs[0].source.pushdown);

    var params = ParamMap.init(a);
    const five = try ast.mk(a, .{ .int_lit = 5 });
    try params.put("n", five);
    const stages = prog.stmts[prog.stmts.len - 1].explain.pipeline.stages;
    const bound = try substFilterParams(a, stages, &params);
    try std.testing.expect(bound.ptr != stages.ptr);
    const sql = (try pushdown.serialWhere(a, .postgres, bound)).?;
    try std.testing.expect(std.mem.indexOf(u8, sql, "\"k\" < 5") != null);
    var none = ParamMap.init(a);
    try std.testing.expect((try substFilterParams(a, stages, &none)).ptr == stages.ptr);
}

test "limitFalseFilters: a filter FALSE or NULL whatever the row is followed by LIMIT 0, once; one reading a column, random() or a file is not" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const limitFalseFilters = @import("../analyze.zig").limitFalseFilters;
    var params = ParamMap.init(a);
    try params.put("p", try ast.mk(a, .{ .bool_lit = false }));
    try params.put("q", try ast.mk(a, .{ .bool_lit = true }));
    const S = struct {
        fn stagesOf(al: std.mem.Allocator, where: []const u8) ![]const ast.Stage {
            var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const src = try msgfmt.allocPrint(al, "SELECT id, COUNT(*) AS n FROM 't.csv' WHERE {s} GROUP BY id;", .{where});
            const prog = try parser.parseSource(al, src, &pdiag);
            return prog.stmts[prog.stmts.len - 1].output.stages;
        }
    };
    for ([_][]const u8{ "false", "1 = 0", "NULL", "1 = 0 AND id > 3", "id > 3 AND $p", "$q AND NOT $q" }) |where| {
        errdefer std.debug.print("folds: {s}\n", .{where});
        const stages = try S.stagesOf(a, where);
        const out = try limitFalseFilters(a, stages, &params);
        try std.testing.expectEqual(stages.len + 1, out.len);
        const at = for (out, 0..) |st, i| {
            if (st.node == .filter) break i;
        } else return error.TestUnexpectedResult;
        try std.testing.expect(out[at + 1].node == .limit and out[at + 1].node.limit.count == 0);
        try std.testing.expect(out[at + 2].node == .aggregate);
        try std.testing.expectEqual(out.len, (try limitFalseFilters(a, out, &params)).len);
    }
    for ([_][]const u8{ "true", "id > 3", "$q", "random() < 0", "now() < CAST('2000-01-01' AS TIMESTAMP)", "file_size('/nonexistent') > 0", "CAST('x' AS INT) = 1", "$r" }) |where| {
        errdefer std.debug.print("stays: {s}\n", .{where});
        const stages = try S.stagesOf(a, where);
        try std.testing.expect((try limitFalseFilters(a, stages, &params)).ptr == stages.ptr);
    }
}

test "limitFalseFilters: a DELETE or UPDATE whose WHERE folds to FALSE or NULL is left as written and checks, on a database or a file" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const limitFalseFilters = @import("../analyze.zig").limitFalseFilters;
    var params = ParamMap.init(a);
    try params.put("go", try ast.mk(a, .{ .bool_lit = false }));
    for ([_][]const u8{
        "DELETE FROM db.public.t WHERE id = 3 AND $go",
        "UPDATE db.public.t SET v = 'z' WHERE id = 3 AND $go",
        "DELETE FROM db.public.t WHERE NULL",
        "DELETE FROM 'x.csv' WHERE 1 = 0",
        "UPDATE 'x.csv' SET v = 'z' WHERE false",
    }) |stmt| {
        errdefer std.debug.print("{s}\n", .{stmt});
        const prog = try parse(a, try std.fmt.allocPrint(a, "CREATE CONNECTION db TYPE postgres OPTIONS (host = 'h', database = 'd');\nPARAM go BOOL DEFAULT false;\n{s};", .{stmt}));
        const stages = prog.stmts[prog.stmts.len - 1].output.stages;
        try std.testing.expect((try limitFalseFilters(a, stages, &params)).ptr == stages.ptr);
        if (std.mem.indexOf(u8, stmt, "db.") != null) {
            var diag = Diag{};
            _ = analyze(a, prog, &diag) catch |e| {
                std.debug.print("{s}\n", .{diag.msg});
                return e;
            };
        }
    }
}

test "patternTypeProblem: a CASE pattern is read as its subject's own type, a decimal's scale included" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const patternTypeProblem = @import("../analyze.zig").patternTypeProblem;
    const Value = @import("../../exec/value.zig").Value;
    var lit: ast.Expr = .{ .str_lit = "1.50" };
    const dec: Value = .{ .decimal = .{ .unscaled = 150, .scale = 2 } };
    try std.testing.expect(try patternTypeProblem(a, dec, &lit) == null);
    lit = .{ .str_lit = "abc" };
    try std.testing.expect(try patternTypeProblem(a, dec, &lit) != null);
    try std.testing.expect(try patternTypeProblem(a, .{ .int = 5 }, &lit) != null);
    lit = .{ .str_lit = "5" };
    try std.testing.expect(try patternTypeProblem(a, .{ .int = 5 }, &lit) == null);
}

test "analyze: a table function's body is checked where it is declared, called or not" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const bad = try msgfmt.allocPrint(a, "CREATE FUNCTION w(m, d DATE) RETURNS TABLE AS SELECT nope FROM '{s}' WHERE id = $m;\nLOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}';", .{ in, in });
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, bad), &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "unknown field `nope`") != null);
    try std.testing.expectEqual(@as(u32, 1), diag.pos.?.line);

    const ok = try msgfmt.allocPrint(a, "CREATE FUNCTION w(m, d DATE) RETURNS TABLE AS SELECT id, upper($m) AS u, (SELECT max(id) FROM '{s}') AS mx FROM '{s}' WHERE id = $m AND $d IS NOT NULL;\nLOAD INTO '/tmp/x.csv' AS SELECT id FROM '{s}';", .{ in, in, in });
    var okdiag = Diag{};
    _ = try analyze(a, try parse(a, ok), &okdiag);
}

test "analyze: a query LET is checked where it stands and `$name` takes its column's type" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const ok = try msgfmt.allocPrint(a, "LET q = (SELECT count(*) AS c FROM '{s}');\nLOAD INTO '/tmp/x.csv' AS SELECT $q AS v FROM '{s}';", .{ in, in });
    var diag = Diag{};
    const plan = try analyze(a, try parse(a, ok), &diag);
    const out = plan.outputs[0].stages[plan.outputs[0].stages.len - 1].out_schema.?;
    try std.testing.expectEqual(types.TypeKind.int, out.fields[0].ty.kind);

    const bad = try msgfmt.allocPrint(a, "LET q = (SELECT nope FROM '{s}');\nLOAD INTO '/tmp/x.csv' AS SELECT $q AS v FROM '{s}';", .{ in, in });
    var bdiag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, bad), &bdiag));
    try std.testing.expect(std.mem.indexOf(u8, bdiag.msg, "unknown field `nope`") != null);
}

test "analyze: a table LET is checked where it stands, a table of its query's columns after it, which a CTE of its name stands in for through its own statement" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,amount\n1,100\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const in = try std.fs.path.join(a, &.{ base, "in.csv" });

    const ok = try msgfmt.allocPrint(a,
        \\LET t = TABLE (SELECT id, CAST(amount AS INT) AS amt FROM '{s}');
        \\LOAD INTO '/tmp/x.csv' AS WITH t AS (SELECT 'x' AS s) SELECT s FROM t;
        \\LOAD INTO '/tmp/y.csv' AS SELECT t.amt + 1 AS a FROM '{s}' i JOIN t ON i.id = t.id;
    , .{ in, in });
    var diag = Diag{};
    const plan = try analyze(a, try parse(a, ok), &diag);
    try std.testing.expectEqual(@as(usize, 2), plan.outputs.len);
    const out = plan.outputs[1].stages[plan.outputs[1].stages.len - 1].out_schema.?;
    try std.testing.expectEqual(types.TypeKind.int, out.fields[0].ty.kind);
    try std.testing.expect(std.mem.indexOf(u8, plan.outputs[1].stages[0].right_scan.?, "memory table LET t") != null);

    const cases = [_][2][]const u8{
        .{ "LET t = TABLE (SELECT id FROM '$IN');\nLOAD INTO '/tmp/x.csv' AS SELECT amount FROM t;", "unknown field `amount`" },
        .{ "LET t = TABLE (SELECT id FROM '$IN');\nLOAD INTO '/tmp/x.csv' AS WITH t AS (SELECT 'x' AS s) SELECT s FROM t;\nLOAD INTO '/tmp/y.csv' AS SELECT s FROM t;", "unknown field `s`" },
        .{ "LET t = 1;\nLET t = TABLE (SELECT id FROM '$IN');\nLOAD INTO '/tmp/x.csv' AS SELECT * FROM t;", "duplicate LET `t`" },
        .{ "PARAM t INT DEFAULT 1;\nLET t = TABLE (SELECT id FROM '$IN');\nLOAD INTO '/tmp/x.csv' AS SELECT * FROM t;", "`t` is declared twice: LET and PARAM share one name space" },
        .{ "FOR EACH ROW OF (SELECT id FROM '$IN') AS (i)\n  LET t = TABLE (SELECT id FROM '$IN');\n  LOAD INTO '/tmp/x.csv' AS SELECT * FROM t;\nEND FOR;", "LET `t` must be declared at the top level of the script" },
    };
    for (cases) |c| {
        const src = try std.mem.replaceOwned(u8, a, c[0], "$IN", in);
        var d = Diag{};
        try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, src), &d));
        if (std.mem.indexOf(u8, d.msg, c[1]) == null) {
            std.debug.print("expected `{s}`, got `{s}`\n", .{ c[1], d.msg });
            return error.TestUnexpectedResult;
        }
    }
}

test "analyze: a table LET over a database is a table of unknown columns offline, and one a session holds keeps its columns and rows" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const src =
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', database = 'd');
        \\LET t = TABLE (SELECT * FROM pg.orders);
        \\LOAD INTO '/tmp/x.csv' AS SELECT k, v FROM t;
    ;
    var diag = Diag{};
    const plan = try analyze(a, try parse(a, src), &diag);
    try std.testing.expectEqualStrings("table LET t", plan.outputs[0].source.detail);
    try std.testing.expect(plan.outputs[0].source.schema == null);

    const fields = [_]types.Schema.Field{.{ .name = "k", .ty = types.Type.init(.int).asNullable() }};
    const held = [_]analyze_mod.KnownTable{.{ .name = "t", .schema = .{ .fields = &fields }, .rows = 5, .table_let = true }};
    var hdiag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze_mod.analyzeOpts(a, try parse(a, src), .{ .held_tables = &held }, &hdiag));
    try std.testing.expect(std.mem.indexOf(u8, hdiag.msg, "unknown field `v`") != null);
    const k_only = try std.mem.replaceOwned(u8, a, src, "k, v", "k");
    var gdiag = Diag{};
    const good = try analyze_mod.analyzeOpts(a, try parse(a, k_only), .{ .held_tables = &held }, &gdiag);
    try std.testing.expectEqualStrings("table LET t (held, 5 rows)", good.outputs[0].source.detail);
    try std.testing.expectEqualStrings("k", good.outputs[0].source.schema.?.fields[0].name);
}

test "a FLOAT PARAM takes what parseFloat took, less `_` and hex; an INT one is strict" {
    const paramFromText = @import("../analyze.zig").paramFromText;
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const float = types.Type.init(.float);
    const int = types.Type.init(.int);
    try std.testing.expect(std.math.isPositiveInf(paramFromText(a, float, "inf").?.float));
    try std.testing.expect(std.math.isNegativeInf(paramFromText(a, float, "-Infinity").?.float));
    try std.testing.expect(std.math.isNan(paramFromText(a, float, "nan").?.float));
    try std.testing.expect(std.math.isPositiveInf(paramFromText(a, float, "1e400").?.float));
    try std.testing.expect(std.math.isNegativeInf(paramFromText(a, float, "-1e400").?.float));
    try std.testing.expectEqual(@as(f64, 0), paramFromText(a, float, "1e-400").?.float);
    try std.testing.expectEqual(@as(f64, 2.5), paramFromText(a, float, " 2.5").?.float);
    for ([_][]const u8{ "0x1p3", "-0X10", "1_000", "1_0.5", "", "x" }) |s| try std.testing.expect(paramFromText(a, float, s) == null);
    for ([_][]const u8{ "1_000", "0x10", "0x1p3", "1e3", "" }) |s| try std.testing.expect(paramFromText(a, int, s) == null);
    try std.testing.expectEqual(@as(i64, 5), paramFromText(a, int, " 5").?.int);
}

test "analyze: a json_reduce's accumulator type is settled at plan time, but not one inside a lambda" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const in = types.Schema{ .fields = &.{.{ .name = "n", .ty = types.Type.init(.int) }} };
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try parser.parseExprStr(a, "json_any('[[1]]', y -> json_reduce(y, 0, (s, x) -> s + x) > 0) OR json_reduce('[1.5]', CAST(0 AS DECIMAL(10,2)), (s, x) -> s + CAST(x AS DECIMAL(10,2))) > n", &pd);
    const out = try @import("../analyze.zig").coerceLits(a, in, e);
    const outer = out.binary.r.binary.l.call;
    try std.testing.expectEqual(types.TypeKind.decimal, outer.acc.?.kind);
    try std.testing.expectEqual(@as(u8, 38), outer.acc.?.precision);
    try std.testing.expect(out.binary.l.call.args[1].lambda.body.binary.l.call.acc == null);
}

test "analyze: a DATE compared with a TIMESTAMP is cast to the TIMESTAMP of its midnight, either side, and nothing else is" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const in = types.Schema{ .fields = &.{
        .{ .name = "d", .ty = types.Type.init(.date) },
        .{ .name = "ts", .ty = types.Type.init(.timestamp) },
    } };
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const coerceLits = @import("../analyze.zig").coerceLits;
    const l = try coerceLits(a, in, try parser.parseExprStr(a, "d < ts", &pd));
    try std.testing.expectEqual(types.TypeKind.timestamp, l.binary.l.cast.ty.kind);
    try std.testing.expectEqualStrings("d", l.binary.l.cast.e.field.parts[0]);
    try std.testing.expect(l.binary.r.* == .field);
    const r = try coerceLits(a, in, try parser.parseExprStr(a, "ts = DATE '2025-01-01'", &pd));
    try std.testing.expectEqual(types.TypeKind.timestamp, r.binary.r.cast.ty.kind);
    try std.testing.expectEqual(types.TypeKind.date, r.binary.r.cast.e.cast.ty.kind);
    const same = try coerceLits(a, in, try parser.parseExprStr(a, "d = DATE '2025-01-01'", &pd));
    try std.testing.expect(same.binary.l.* == .field);
    try std.testing.expectEqual(types.TypeKind.date, same.binary.r.cast.ty.kind);
}

test "analyze: a quoted literal compared with a TIME is that TIME's CAST, and one that does not read as a time fails check" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const in = types.Schema{ .fields = &.{.{ .name = "tm", .ty = types.Type.init(.time) }} };
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const out = try @import("../analyze.zig").coerceLits(a, in, try parser.parseExprStr(a, "'10:30' > tm", &pd));
    try std.testing.expectEqual(types.TypeKind.time, out.binary.l.cast.ty.kind);
    try std.testing.expectEqualStrings("10:30", out.binary.l.cast.e.str_lit);
    var ctx = @import("../../exec/eval.zig").TypeCtx{ .schema = in, .arena = a };
    try std.testing.expectError(error.TypeError, ctx.typeOf(try parser.parseExprStr(a, "tm < '25:00'", &pd)));
    try std.testing.expectEqualStrings("`25:00` is not a valid time literal", ctx.msg);
    _ = try ctx.typeOf(try parser.parseExprStr(a, "tm BETWEEN '08:00' AND '18:00:00.5'", &pd));
}

test "analyze: DML arithmetic on the table's dates, typed by its columns, goes as each dialect's day count or is refused saying why" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const an = @import("../analyze.zig");
    const Dialect = @import("../../db/sql.zig").Dialect;
    const schema = types.Schema{ .fields = &.{
        .{ .name = "d1", .ty = types.Type.init(.date) },
        .{ .name = "d2", .ty = types.Type.init(.date) },
        .{ .name = "n", .ty = types.Type.init(.int) },
    } };
    const params = ParamMap.init(a);
    const dated = "arithmetic on a date, time or timestamp means something else in each database (MySQL's `-` subtracts them as YYYYMMDD numbers), so only DATE - DATE is sent, as the days between, and only to postgres and mysql";
    for ([_]struct { Dialect, []const u8, ?[]const u8 }{
        .{ .postgres, "DELETE FROM db.t x WHERE x.d1 - x.d2 > 30", "((\"d1\" - \"d2\") > 30)" },
        .{ .mysql, "DELETE FROM db.t x WHERE x.d1 - x.d2 > 30", "(DATEDIFF(`d1`, `d2`) > 30)" },
        .{ .sqlserver, "DELETE FROM db.t x WHERE x.d1 - x.d2 > 30", null },
        .{ .mysql, "DELETE FROM db.t WHERE d1 - n > d2", null },
        .{ .mysql, "UPDATE db.t SET n = d1 - d2 WHERE n - 1 > 0", "`n` = DATEDIFF(`d1`, `d2`)" },
        .{ .doris, "UPDATE db.t SET n = d1 - d2", null },
    }) |c| {
        errdefer std.debug.print("{s} {s}\n", .{ @tagName(c[0]), c[1] });
        const prog = try parse(a, try std.fmt.allocPrint(a, "CREATE CONNECTION db TYPE {s} OPTIONS (host = 'h', database = 'd');\n{s};", .{ @tagName(c[0]), c[1] }));
        var conns = std.StringHashMap(ast.Connection).init(a);
        var out: ?ast.Pipeline = null;
        for (prog.stmts) |s| switch (s) {
            .connection => |k| try conns.put(k.name, k),
            .output => |p| out = p,
            else => {},
        };
        const stages = out.?.stages[1 .. out.?.stages.len - 1];
        const w = out.?.stages[out.?.stages.len - 1].node.write;
        const why = if (w.delete != null) try an.deleteProblem(a, w, stages, &conns, &params, schema, false) else try an.updateProblem(a, w, stages, &conns, &params, schema, false);
        const want = c[2] orelse {
            try std.testing.expect(std.mem.indexOf(u8, why.?, dated) != null);
            continue;
        };
        try std.testing.expect(why == null);
        if (w.delete != null) {
            try std.testing.expectEqualStrings(want, (try an.deleteConds(a, w, stages, c[0], schema, &params, false)).sql[0]);
        } else {
            var shape_why: []const u8 = "";
            const sh = (try @import("update.zig").shapeOf(a, w.update.?, stages, &shape_why)).?;
            try std.testing.expectEqualStrings(want, (try @import("update.zig").build(a, w.update.?, "t", sh, c[0], schema, &params, false)).sql.sets[0]);
        }
    }
}

test "analyze: a dotted name into a text column, as an API's JSON object often arrives, shows the json_get that reads the rest of the path" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const csv = "id,cliente\n1,\"{\"\"id\"\": 7}\"\n";
    try expectAnalyzeErr(a, csv, "SELECT cliente.id AS x FROM '$IN'", "`cliente` is string, not a struct, so it has no field `id`; if it holds JSON, `json_get(cliente, 'id')` reads it, or CAST it to a STRUCT");
    try expectAnalyzeErr(a, csv, "SELECT cliente.endereco.cidade AS x FROM '$IN'", "`json_get(cliente, 'endereco.cidade')` reads it");
    try expectAnalyzeErr(a, csv, "SELECT s.payload.id AS x FROM (SELECT CAST('{\"payload\": \"{}\"}' AS STRUCT(payload STRING)) AS s FROM '$IN') t", "`s.payload` is string, not a struct, so it has no field `id`; if it holds JSON, `json_get(s.payload, 'id')` reads it");
    try expectAnalyzeErr(a, csv, "SELECT id.x AS x FROM '$IN'", "`id` is int, not a struct, so it has no field `x`");

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "api.ndjson", .data = "{\"id\": 1, \"cliente\": \"{\\\"id\\\": 7}\"}\n" });
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "api.ndjson" });
    var diag = Diag{};
    try std.testing.expectError(error.AnalyzeFailed, analyze(a, try parse(a, try std.fmt.allocPrint(a, "SELECT cliente.id FROM '{s}';", .{path})), &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "`json_get(cliente, 'id')` reads it") != null);
}

test "analyze: a file read through a binding names its format, not the connector it runs on" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const render = @import("render.zig");
    var diag = Diag{};
    const plan = try analyze(a, try parse(a, "SELECT count(*) FROM (SELECT id FROM '/tmp/basalt-none/x.parquet') d;"), &diag);
    const src = plan.outputs[0].source;
    try std.testing.expect(std.mem.indexOf(u8, src.detail, "(via binding ") != null);
    try std.testing.expectEqualStrings("parquet", render.sinkKind(src));
}
