//! Parser tests for scripts: statements, EXPLAIN and DESCRIBE, FOR EACH discovery,
//! functions, THROW and PRINT, IDENTIFIER lowering, connections and
//! error recovery.

const ast = @import("../../ast.zig");
const Diagnostic = @import("../../sql_parser.zig").Diagnostic;
const hintStr = @import("../testing_util.zig").hintStr;
const parseSource = @import("../../sql_parser.zig").parseSource;
const parseSourceOpts = @import("../../sql_parser.zig").parseSourceOpts;
const parseTest = @import("../testing_util.zig").parseTest;
const std = @import("std");
const testing = std.testing;
const types = @import("../../types.zig");

test "sql: EXPLAIN is a statement anywhere in a script, not only the first" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\CREATE CONNECTION erp TYPE postgres OPTIONS (host = 'h', database = 'erp');
        \\EXPLAIN WITH paid AS (SELECT id, amount FROM 'in.csv' WHERE status = 'paid')
        \\SELECT id FROM paid;
    );
    try testing.expectEqual(ast.ExplainMode.none, prog.explain);
    try testing.expectEqual(@as(usize, 4), prog.stmts.len);
    try testing.expect(prog.stmts[1] == .connection);
    try testing.expect(prog.stmts[2] == .binding);
    try testing.expectEqualStrings("paid", prog.stmts[2].binding.name);
    try testing.expect(prog.stmts[3] == .explain);
    const ex = prog.stmts[3].explain;
    try testing.expectEqual(ast.ExplainMode.plan, ex.mode);
    const last = ex.pipeline.stages[ex.pipeline.stages.len - 1];
    try testing.expect(last.node == .write);
    try testing.expectEqualStrings("stdout", last.node.write.connector);
}

test "sql: EXPLAIN ANALYZE and EXPLAIN LOAD INTO as later statements" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\SELECT id FROM 'in.csv';
        \\EXPLAIN ANALYZE SELECT id FROM 'in.csv';
        \\EXPLAIN LOAD INTO 'out.csv' AS SELECT id FROM 'in.csv';
    );
    try testing.expectEqual(ast.ExplainMode.none, prog.explain);
    try testing.expectEqual(@as(usize, 4), prog.stmts.len);
    try testing.expect(prog.stmts[1] == .output);
    try testing.expect(prog.stmts[2] == .explain);
    try testing.expectEqual(ast.ExplainMode.analyze, prog.stmts[2].explain.mode);
    try testing.expect(prog.stmts[3] == .explain);
    try testing.expectEqual(ast.ExplainMode.plan, prog.stmts[3].explain.mode);
    const w = prog.stmts[3].explain.pipeline.stages[prog.stmts[3].explain.pipeline.stages.len - 1];
    try testing.expectEqualStrings("csv", w.node.write.connector);
    try testing.expectEqualStrings("out.csv", w.node.write.target);
}

test "sql: EXPLAIN COSTS is rejected in either position" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "EXPLAIN COSTS SELECT id FROM 'in.csv';", &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "no cost model") != null);

    try testing.expectError(error.ParseFailed, parseSource(a,
        \\SELECT id FROM 'in.csv';
        \\EXPLAIN COSTS SELECT id FROM 'in.csv';
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "no cost model") != null);

    try testing.expectError(error.ParseFailed, parseSource(a,
        \\SELECT id FROM 'in.csv';
        \\EXPLAIN CREATE CONNECTION erp TYPE postgres OPTIONS (host = 'h', database = 'erp');
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "after EXPLAIN") != null);
}

test "sql: FOR EACH ROW OF json path with CASE dispatch" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\PARAM job JSON;
        \\CREATE CONNECTION crm TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = 'h', database = 'b');
        \\FOR EACH ROW OF ($job.tables) AS (name, pk)
        \\  PARALLEL ON ERROR CONTINUE
        \\  CASE
        \\    WHEN pk IS EMPTY THEN
        \\      LOAD INTO sr.'crm_${lower(name)}' AS
        \\      SELECT * FROM crm.QUERY($$SELECT * FROM ${name}$$);
        \\    ELSE
        \\      LOAD INTO sr.'crm_${lower(name)}'
        \\        UPSERT ON ('${pk}') AS
        \\      SELECT *, now() AS extraction_timestamp
        \\      FROM crm.QUERY($$SELECT * FROM ${name}$$);
        \\  END CASE
        \\END FOR;
    );
    try testing.expect(prog.stmts[1] == .param);
    try testing.expect(prog.stmts[1].param.is_json);
    const fe = prog.stmts[4].for_each;
    try testing.expectEqual(@as(usize, 2), fe.var_names.len);
    try testing.expect(fe.source == .json_path);
    try testing.expectEqualStrings("job", fe.source.json_path.parts[0]);
    try testing.expectEqual(@as(usize, 1), fe.body.len);
    const m = fe.body[0].match;
    try testing.expect(m.subject == null);
    try testing.expectEqual(@as(usize, 2), m.arms.len);
    try testing.expect(m.arms[0].guard != null);
    try testing.expect(m.arms[1].is_default);
    const arm1 = m.arms[0].body[0].output;
    try testing.expectEqual(@as(usize, 2), arm1.stages.len);
    const arm2 = m.arms[1].body[0].output;
    try testing.expectEqual(@as(usize, 3), arm2.stages.len);
    try testing.expectEqualStrings("crm_${lower(name)}", arm2.stages[2].node.write.target);
}

test "sql: EACH TABLE OF (SELECT ...) parses an in-engine discovery pipeline" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\CREATE CONNECTION cat TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\LOAD INTO 'out.csv' AS
        \\SELECT * FROM EACH TABLE OF (
        \\  SELECT name, substr(name, 4, 2) AS emp FROM cat.tables WHERE name LIKE 'CT2%'
        \\) AS (table_name, emp);
    );
    const pl = prog.stmts[2].output;
    const u = pl.stages[0].node.union_;
    try testing.expectEqual(@as(usize, 0), u.discover_query.len);
    try testing.expectEqual(@as(usize, 0), u.discover_json.len);
    try testing.expectEqualStrings("cat", u.discover_conn);
    const disc = u.discover_pipeline orelse return error.TestExpectedPipeline;
    try testing.expect(disc.stages[0].node == .read);
    try testing.expectEqualStrings("cat", disc.stages[0].node.read.connector);
    try testing.expect(disc.stages[1].node == .filter);
    try testing.expect(disc.stages[2].node == .select);
    try testing.expectEqual(@as(usize, 2), disc.stages[2].node.select.len);
    try testing.expectEqualStrings("emp", pl.stages[0].hints[0].value.ident);
}

test "sql: EACH TABLE OF (SELECT ...) over a non-connection source needs IN <conn>" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a,
        \\CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\LOAD INTO 'out.csv' AS
        \\SELECT * FROM EACH TABLE OF (SELECT name, emp FROM 'cat.csv') AS (table_name, emp);
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "add `IN <conn>`") != null);

    const prog = try parseTest(a,
        \\CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\LOAD INTO 'out.csv' AS
        \\SELECT * FROM EACH TABLE OF (SELECT name, emp FROM 'cat.csv') IN erp AS (table_name, emp);
    );
    const u = prog.stmts[2].output.stages[0].node.union_;
    try testing.expectEqualStrings("erp", u.discover_conn);
    try testing.expect(u.discover_pipeline != null);
}

test "sql: FOR EACH ROW OF (SELECT ...) parses an in-engine discovery pipeline" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\FOR EACH ROW OF (SELECT name, lower(name) AS slug FROM 'catalog.csv' WHERE active = '1') AS (name, slug)
        \\  LOAD INTO 'out_${slug}.csv' AS SELECT * FROM '${slug}.csv';
        \\END FOR;
    );
    const fe = prog.stmts[1].for_each;
    try testing.expectEqual(@as(usize, 2), fe.var_names.len);
    try testing.expect(fe.source == .pipeline);
    const disc = fe.source.pipeline;
    try testing.expectEqual(@as(usize, 3), disc.stages.len);
    try testing.expect(disc.stages[0].node == .read);
    try testing.expectEqualStrings("csv", disc.stages[0].node.read.connector);
    try testing.expect(disc.stages[1].node == .filter);
    try testing.expectEqualStrings("slug", disc.stages[2].node.select[1].computed.name);
    try testing.expectEqual(@as(usize, 1), fe.body.len);
}

test "sql: connection credential convention injects env calls" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\SELECT 1 AS one FROM 'in.csv';
    );
    const conn = prog.stmts[1].connection;
    var saw_user = false;
    var saw_pass = false;
    for (conn.config) |attr| {
        if (std.mem.eql(u8, attr.key, "user")) {
            saw_user = true;
            try testing.expectEqualStrings("env", attr.value.call.name);
            try testing.expectEqualStrings("ERP_USER", attr.value.call.args[0].str_lit);
        }
        if (std.mem.eql(u8, attr.key, "password")) {
            saw_pass = true;
            try testing.expectEqualStrings("ERP_PASS", attr.value.call.args[0].str_lit);
        }
    }
    try testing.expect(saw_user and saw_pass);
}

test "sql: reflection lowering — IDENTIFIER / || -> ${...} templates" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\PARAM tables JSON;
        \\CREATE CONNECTION fluig TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = 'h', database = 'b');
        \\FOR EACH ROW OF ($tables) AS (name, where)
        \\  PARALLEL ON ERROR CONTINUE
        \\  LOAD INTO sr.IDENTIFIER('fluig_' || lower($name))
        \\    UPSERT AS
        \\  SELECT *, now() AS extraction_timestamp
        \\  FROM fluig.dbo.IDENTIFIER($name);
        \\END FOR;
    );
    const fe = prog.stmts[4].for_each;
    const body = fe.body[0].output;
    const rd = body.stages[0].node.read;
    try testing.expectEqualStrings("dbo", rd.form.table.parts[0]);
    try testing.expectEqualStrings("${name}", rd.form.table.parts[1]);
    const w = body.stages[body.stages.len - 1].node.write;
    try testing.expectEqualStrings("fluig_${lower(name)}", w.target);
    try testing.expect(w.mode == .upsert);
    try testing.expectEqual(@as(usize, 0), w.mode.upsert.keys.len);
}

test "sql: IDENTIFIER(expr) in a column position -> a field named by a template" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\LOAD INTO '/tmp/o.csv' AS
        \\SELECT IDENTIFIER($c), COUNT(*) AS n FROM 'in.csv'
        \\GROUP BY IDENTIFIER($c) ORDER BY IDENTIFIER('k_' || $c) DESC;
    , &diag);
    const stages = prog.stmts[prog.stmts.len - 1].output.stages;
    var saw_agg = false;
    var saw_sort = false;
    for (stages) |st| try testing.expect(st.node != .select);
    for (stages) |st| switch (st.node) {
        .aggregate => |ag| {
            saw_agg = true;
            try testing.expectEqual(@as(usize, 1), ag.by.len);
            try testing.expectEqual(@as(usize, 1), ag.by[0].parts.len);
            try testing.expectEqualStrings("${c}", ag.by[0].parts[0]);
            try testing.expectEqual(@as(usize, 1), ag.aggs.len);
            try testing.expectEqualStrings("n", ag.aggs[0].name);
        },
        .sort => |so| {
            saw_sort = true;
            try testing.expectEqualStrings("k_${c}", so.keys[0].field.parts[0]);
            try testing.expect(so.keys[0].desc);
        },
        else => {},
    };
    try testing.expect(saw_agg and saw_sort);
}

test "sql: DESCRIBE lowers to a describe-mode EXPLAIN that asks a table for no rows; SHOW TABLES to a catalog query" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE CONNECTION erp TYPE postgres OPTIONS (host = 'h', database = 'd');
        \\DESCRIBE erp.public.orders;
        \\DESCRIBE 'x.csv' WITH (delimiter = ';');
        \\DESC SELECT 1 AS x;
        \\SHOW TABLES FROM erp.public LIKE 'ord%';
    , &diag);
    const t = prog.stmts[2].explain;
    try testing.expectEqual(ast.ExplainMode.describe, t.mode);
    try testing.expectEqualStrings("1 = 0", t.pipeline.stages[0].node.read.where);
    try testing.expect(t.pipeline.stages[t.pipeline.stages.len - 1].node == .write);
    try testing.expectEqualStrings("delimiter", prog.stmts[3].explain.pipeline.stages[0].hints[0].key);
    try testing.expectEqual(ast.ExplainMode.describe, prog.stmts[4].explain.mode);
    const show = prog.stmts[5].output.stages[0].node.read;
    try testing.expectEqualStrings("erp", show.connector);
    try testing.expect(std.mem.indexOf(u8, show.form.query, "INFORMATION_SCHEMA.TABLES") != null);
    try testing.expect(std.mem.indexOf(u8, show.form.query, "TABLE_SCHEMA = 'public'") != null);
    try testing.expect(std.mem.indexOf(u8, show.form.query, "LIKE 'ord%'") != null);

    try testing.expectError(error.ParseFailed, parseSource(a, "SHOW TABLES FROM nope;", &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "not a connection") != null);
}

test "sql: an http function called per row from a derived table is a lookup, the derived table its input" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'https://x/v1');
        \\CREATE FUNCTION chat(f) RETURNS TABLE AS SELECT CAST(id AS INT) AS id FROM rc.GET('/${f}');
        \\SELECT t.f, x.id FROM (SELECT 'a' AS f) t CROSS JOIN LATERAL chat(t.f) x;
    , &diag);
    var derived = false;
    var lookup = false;
    for (prog.stmts) |st| switch (st) {
        .binding => |b| derived = derived or std.mem.startsWith(u8, b.name, "__derived"),
        .output => |o| for (o.stages) |sg| {
            lookup = lookup or sg.node == .lookup;
        },
        else => {},
    };
    try testing.expect(derived and lookup);
}

test "sql: a path into an http item's nested object reads it with json_get, up to the first SELECT" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'https://x/v1');
        \\SELECT CAST(r.message.content AS STRING) AS c, CAST(id AS INT) AS id FROM rc.GET('/chat') r
        \\  WHERE CAST(message.meta.n AS INT) > 1;
    , &diag);
    const stages = prog.stmts[2].output.stages;
    const where = stages[1].node.filter.binary.l.cast.e.call;
    try testing.expectEqualStrings("json_get", where.name);
    try testing.expectEqualStrings("message", where.args[0].field.parts[0]);
    try testing.expectEqualStrings("meta.n", where.args[1].str_lit);
    const items = stages[2].node.select;
    const c = items[0].computed.expr.cast.e.call;
    try testing.expectEqualStrings("json_get", c.name);
    try testing.expectEqualStrings("message", c.args[0].field.last());
    try testing.expectEqualStrings("content", c.args[1].str_lit);
    try testing.expect(items[1].computed.expr.cast.e.* == .field);
}

test "sql: http reads — GET/POST calls, connection clauses, an endpoint as a table function" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'https://x/v1')
        \\  RETRY 3 ON (429) WITH (items = 'data');
        \\PARAM code STRING DEFAULT 'br';
        \\CREATE FUNCTION countries(region) RETURNS TABLE AS
        \\  SELECT * FROM rc.GET('/countries', region = $region) PAGINATE BY page (param = 'p') WITH (items = 'rows');
        \\SELECT * FROM rc.GET('/alpha/' || $code, fields = 'name', since = NULL);
        \\SELECT * FROM rc.POST('/search', body = $$ {"q": 1} $$);
        \\SELECT * FROM countries('europe');
    , &diag);
    const conn = prog.stmts[1].connection;
    try testing.expectEqual(@as(i64, 3), conn.hints[0].value.int);
    try testing.expectEqualStrings("data", hintStr(conn.hints, "items").?);

    const get = prog.stmts[4].output.stages[0];
    try testing.expectEqualStrings("rc", get.node.read.connector);
    try testing.expectEqualStrings("/alpha/${code}", get.node.read.form.path);
    try testing.expectEqualStrings("name", hintStr(get.hints, "query:fields").?);
    try testing.expect(hintStr(get.hints, "query:since") == null);

    const post = prog.stmts[5].output.stages[0];
    try testing.expectEqualStrings("/search", post.node.read.form.path);
    try testing.expectEqualStrings("post", hintStr(post.hints, "method").?);
    try testing.expectEqualStrings(" {\"q\": 1} ", hintStr(post.hints, "body").?);

    const call = for (prog.stmts) |st| {
        if (st == .binding and std.mem.startsWith(u8, st.binding.name, "__tvf")) break st.binding.pipeline.stages[0];
    } else return error.TestUnexpectedResult;
    try testing.expectEqualStrings("/countries", call.node.read.form.path);
    try testing.expectEqualStrings("europe", hintStr(call.hints, "query:region").?);
    try testing.expectEqualStrings("page", hintStr(call.hints, "paginate").?);
    try testing.expectEqualStrings("rows", hintStr(call.hints, "items").?);

    const bad = [_]struct { src: []const u8, msg: []const u8 }{
        .{ .src = "CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'u'); SELECT * FROM rc.nope;", .msg = "an http connection has no tables" },
        .{ .src = "CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'u'); SHOW TABLES FROM rc;", .msg = "an http connection, which has no tables" },
        .{ .src = "CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'u'); CREATE RESOURCE rc.t AS GET('/t');", .msg = "CREATE RESOURCE is gone" },
        .{ .src = "CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'u'); SELECT * FROM rc.GET('/x', body = 'b');", .msg = "GET takes no body" },
        .{ .src = "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h') RETRY 2;", .msg = "http` connections only" },
    };
    for (bad) |b| {
        try testing.expectError(error.ParseFailed, parseSource(a, b.src, &diag));
        try testing.expect(std.mem.indexOf(u8, diag.msg, b.msg) != null);
    }
}

test "sql: a statement body opens with BEGIN, so it may start with any statement; without BEGIN it is refused naming it, and LET ... IN stays scalar" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE FUNCTION p() AS BEGIN
        \\  PRINT 'start';
        \\  SELECT 1 AS x;
        \\END;
        \\CREATE FUNCTION twice(v) AS LET d = $v * 2 IN d + 0;
        \\CALL p();
    , &diag);
    try testing.expect(prog.stmts[1].func.body == .stmts);
    try testing.expectEqual(@as(usize, 2), prog.stmts[1].func.body.stmts.len);
    try testing.expect(prog.stmts[2].func.body == .expr);
    for ([_][]const u8{ "CREATE FUNCTION p() AS\n  SELECT 1 AS x;\nEND;", "CREATE FUNCTION p() AS LOAD INTO 'o.csv' AS SELECT 1 AS x;\nEND;" }) |src| {
        try testing.expectError(error.ParseFailed, parseSource(a, src, &diag));
        try testing.expectEqualStrings("`p`: a body of statements is written `AS BEGIN ... END;`", diag.msg);
    }
}

test "sql: a statement function's BEGIN body may open with the statement CASE; the scalar CASE stays an expression" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE FUNCTION pick(x) AS CASE $x WHEN 'a' THEN 1 ELSE CASE WHEN $x = 'b' THEN 2 ELSE 0 END END;
        \\CREATE FUNCTION branch(x) AS BEGIN
        \\  CASE $x
        \\    WHEN 'a' THEN PRINT 'a'; FOR EACH ROW OF (SELECT 1 AS n) AS (n) PRINT $n; END FOR;
        \\    ELSE PRINT CASE WHEN $x = '' THEN 'blank' ELSE $x END;
        \\  END CASE;
        \\END;
        \\SELECT pick('b') AS p;
    , &diag);
    try testing.expect(prog.stmts[1].func.body == .expr);
    try testing.expect(prog.stmts[1].func.body.expr.* == .match);
    try testing.expect(prog.stmts[2].func.body == .stmts);
    try testing.expect(prog.stmts[2].func.body.stmts[0] == .match);
}

test "sql: EXCEPT accepts IDENTIFIER(expr), lowered to a template name" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a, "LOAD INTO '/tmp/o.csv' AS SELECT * EXCEPT (id, IDENTIFIER($ex)) FROM 'in.csv';", &diag);
    const items = prog.stmts[1].output.stages[1].node.select;
    try testing.expectEqualStrings("id", items[0].star_except[0]);
    try testing.expectEqualStrings("${ex}", items[0].star_except[1]);
}

test "sql: FROM IDENTIFIER(expr) -> a computed path read" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parseTest(a,
        \\LOAD INTO '/tmp/o.csv' AS
        \\SELECT * FROM IDENTIFIER('dir/' || name || '.csv');
    );
    const rd = prog.stmts[1].output.stages[0].node.read;
    try testing.expectEqualStrings("csv", rd.connector);
    try testing.expectEqualStrings("dir/${name}.csv", rd.form.path);
}

test "sql: FROM IDENTIFIER without a literal extension is a parse error" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const r = parseSource(a, "LOAD INTO '/tmp/o.csv' AS SELECT * FROM IDENTIFIER('dir/' || name);", &diag);
    try testing.expectError(error.ParseFailed, r);
    try testing.expect(std.mem.indexOf(u8, diag.msg, "literal extension") != null);
    try testing.expect(std.mem.indexOf(u8, diag.msg, "WITH (format = 'csv')") != null);
}

test "sql: FROM IDENTIFIER with a format hint needs no extension, at FROM, JOIN and DESCRIBE" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parseTest(a,
        \\PARAM body STRING;
        \\LOAD INTO '/tmp/o.csv' AS SELECT * FROM IDENTIFIER($body) WITH (format = 'ndjson');
        \\LOAD INTO '/tmp/p.csv' AS SELECT * FROM 'a.csv' x JOIN IDENTIFIER($body) WITH (format = 'csv') y ON x.id = y.id;
        \\DESCRIBE IDENTIFIER($body) WITH (format = 'parquet');
    );
    const rd = prog.stmts[2].output.stages[0];
    try testing.expectEqualStrings("${body}", rd.node.read.form.path);
    try testing.expectEqualStrings("format", rd.hints[0].key);
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "PARAM body STRING;\nLOAD INTO '/tmp/o.csv' AS SELECT * FROM 'a.csv' x JOIN IDENTIFIER($body) y ON x.id = y.id;", &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "literal extension") != null);
}

test "sql: LOAD INTO IDENTIFIER(expr) -> a computed path write" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parseTest(a,
        \\LOAD INTO IDENTIFIER('dir/' || name || '.csv') AS
        \\SELECT * FROM 'in.csv';
    );
    const stages = prog.stmts[1].output.stages;
    const w = stages[stages.len - 1].node.write;
    try testing.expectEqualStrings("csv", w.connector);
    try testing.expectEqualStrings("dir/${name}.csv", w.target);
}

test "sql: LOAD INTO IDENTIFIER without a literal extension is a parse error" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const r = parseSource(a, "LOAD INTO IDENTIFIER('dir/' || name) AS SELECT * FROM 'in.csv';", &diag);
    try testing.expectError(error.ParseFailed, r);
    try testing.expect(std.mem.indexOf(u8, diag.msg, "literal extension") != null);
}

test "sql: IDENTIFIER in an UPSERT key -> per-row computed key column" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parseTest(a,
        \\PARAM tables JSON;
        \\CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = 'h', database = 'b');
        \\FOR EACH ROW OF ($tables) AS (name, pk)
        \\  LOAD INTO sr.T
        \\    UPSERT ON (IDENTIFIER(if($pk = '', $name || 'id', $pk))) AS
        \\  SELECT * FROM 'x.csv';
        \\END FOR;
    );
    const w = prog.stmts[3].for_each.body[0].output.stages[1].node.write;
    try testing.expectEqual(@as(usize, 1), w.mode.upsert.keys.len);
    try testing.expectEqualStrings("${if((pk == ''), concat(name, 'id'), pk)}", w.mode.upsert.keys[0]);
}

test "sql: CREATE FUNCTION — expression, typed/DEFAULT params, statement body, CALL" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\CREATE FUNCTION margin(rev FLOAT, cost FLOAT) AS (rev - cost) / rev;
        \\CREATE OR REPLACE FUNCTION round_to(x, n INT DEFAULT 2) AS round(x, n);
        \\CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = 'h', database = 'b');
        \\CREATE FUNCTION sync_table(name, filter) AS BEGIN
        \\  LOAD INTO sr.IDENTIFIER('bronze_' || lower($name)) UPSERT AS
        \\  SELECT * FROM erp.dbo.IDENTIFIER($name) WHERE D_E_L_E_T_ <> $filter;
        \\END;
        \\CALL sync_table('SC5010', $$D_E_L_E_T_ <> '*'$$);
    );

    const margin = prog.stmts[1].func;
    try testing.expect(margin.body == .expr);
    try testing.expect(!margin.replace);
    try testing.expectEqual(@as(usize, 2), margin.params.len);
    try testing.expectEqualStrings("rev", margin.params[0].name);
    try testing.expectEqual(types.TypeKind.float, margin.params[0].ty.?.kind);
    try testing.expect(margin.params[0].default == null);

    const round_to = prog.stmts[2].func;
    try testing.expect(round_to.replace);
    try testing.expect(round_to.params[0].ty == null);
    try testing.expectEqual(types.TypeKind.int, round_to.params[1].ty.?.kind);
    try testing.expectEqual(@as(i64, 2), round_to.params[1].default.?.int_lit);

    const sync = prog.stmts[5].func;
    try testing.expect(sync.body == .stmts);
    try testing.expectEqual(@as(usize, 1), sync.body.stmts.len);
    const pipe = sync.body.stmts[0].output;
    try testing.expectEqualStrings("${name}", pipe.stages[0].node.read.form.table.parts[1]);
    try testing.expect(pipe.stages[1].node == .filter);
    try testing.expectEqualStrings("bronze_${lower(name)}", pipe.stages[pipe.stages.len - 1].node.write.target);

    const call = prog.stmts[6].call;
    try testing.expectEqualStrings("sync_table", call.name);
    try testing.expectEqual(@as(usize, 2), call.args.len);
    try testing.expectEqualStrings("SC5010", call.args[0].str_lit);
    try testing.expectEqualStrings("D_E_L_E_T_ <> '*'", call.args[1].str_lit);
}

test "sql: THROW — bare, WHEN-guarded, and inside a CASE arm" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\PARAM tbl STRING DEFAULT '';
        \\THROW 'tbl is required (e.g. -p tbl=SC5)' WHEN $tbl IS EMPTY;
        \\THROW 'unreachable branch';
        \\CASE WHEN $tbl = 'zz' THEN THROW 'no zz allowed'; END CASE;
        \\SELECT 1 AS n FROM 'x.csv';
    );

    const guarded = prog.stmts[2].throw;
    try testing.expectEqualStrings("tbl is required (e.g. -p tbl=SC5)", guarded.message.str_lit);
    try testing.expect(guarded.when.?.* == .is_null);
    try testing.expectEqual(ast.Expr.NullTest.is_empty, guarded.when.?.is_null.kind);
    try testing.expect(!guarded.when.?.is_null.negated);

    const bare = prog.stmts[3].throw;
    try testing.expectEqualStrings("unreachable branch", bare.message.str_lit);
    try testing.expect(bare.when == null);

    const armed = prog.stmts[4].match.arms[0].body[0].throw;
    try testing.expectEqualStrings("no zz allowed", armed.message.str_lit);
    try testing.expect(armed.when == null);
}

test "sql: a non-DEFAULT parameter may not follow a defaulted one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a,
        \\CREATE FUNCTION f(a INT DEFAULT 1, b INT) AS a + b;
        \\SELECT f(1) AS v FROM 'x.csv';
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "without DEFAULT") != null);
}

test "sql: a function may not name a parameter twice, nor a required one after a DEFAULT, each refused at the parameter" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a,
        \\CREATE FUNCTION f(a, a) AS a;
        \\SELECT f(1, 2) AS v FROM 'x.csv';
    , &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "parameter `a` is declared twice") != null);
    try testing.expectEqual(@as(usize, 22), diag.col);
    try testing.expectError(error.ParseFailed, parseSource(a, "CREATE FUNCTION f(a DEFAULT 1, b) AS a;\nSELECT 1 AS v;", &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "without DEFAULT follows one with DEFAULT") != null);
    try testing.expectEqual(@as(usize, 32), diag.col);
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT a, b, COUNT(*) AS c FROM 'x.csv' GROUP BY a;", &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "`b` is neither an aggregate nor a grouping key") != null);
    try testing.expectEqual(@as(usize, 11), diag.col);
}

test "sql: PRINT takes a literal or a `||` chain over params" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\PARAM tbl STRING DEFAULT 'sc5';
        \\PRINT 'starting';
        \\PRINT 'loading ' || $tbl;
        \\SELECT id FROM 'x.csv';
    );
    try testing.expectEqualStrings("starting", prog.stmts[2].print.expr.str_lit);

    const cat = prog.stmts[3].print.expr;
    try testing.expect(cat.* == .call);
    try testing.expectEqualStrings("concat", cat.call.name);
    try testing.expectEqualStrings("loading ", cat.call.args[0].str_lit);
    try testing.expectEqualStrings("tbl", cat.call.args[1].field.last());
}

test "sql: PRINT is a statement inside a FOR EACH body and a statement function" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\CREATE FUNCTION note(msg) AS BEGIN
        \\  PRINT 'note: ' || $msg;
        \\END;
        \\FOR EACH ROW OF (SELECT name FROM 'catalog.csv') AS (name)
        \\  PRINT 'company ' || $name;
        \\  LOAD INTO 'out.csv' AS SELECT id FROM 'x.csv';
        \\END FOR;
    );
    const note = prog.stmts[1].func;
    try testing.expect(note.body == .stmts);
    try testing.expect(note.body.stmts[0] == .print);

    const fe = prog.stmts[2].for_each;
    try testing.expectEqual(@as(usize, 2), fe.body.len);
    try testing.expect(fe.body[0] == .print);
    try testing.expectEqualStrings("name", fe.body[0].print.expr.call.args[1].field.last());
    try testing.expect(fe.body[1] == .output);
}

test "sql: PRINT without an expression is a parse error" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "PRINT;\nSELECT id FROM 'x.csv';", &diag));
    try testing.expectEqualStrings("expected an expression, found ';'", diag.msg);
}

test "parse with recovery: every statement that fails is recorded, the rest still parse; a broken block ends it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var errs = std.array_list.Managed(Diagnostic).init(a);

    const prog = try parseSourceOpts(a,
        \\SELECT 1 AS x;
        \\SELECT 1 +;
        \\SELECT 2 AS y;
        \\SELECT (1 AS w;
        \\SELECT 3 AS z;
    , &diag, .{ .errors = &errs });
    try testing.expectEqual(@as(usize, 2), errs.items.len);
    try testing.expectEqual(@as(u32, 2), errs.items[0].line);
    try testing.expectEqual(@as(u32, 4), errs.items[1].line);
    var outputs: usize = 0;
    for (prog.stmts) |s| if (s == .output) {
        outputs += 1;
    };
    try testing.expectEqual(@as(usize, 3), outputs);

    errs.clearRetainingCapacity();
    _ = try parseSourceOpts(a,
        \\SELECT 1 AS x;
        \\FOR EACH ROW OF (SELECT 1 AS n) AS (n)
        \\  SELECT 1 +;
        \\  SELECT 2 AS y;
        \\END FOR;
        \\SELECT 3 +;
    , &diag, .{ .errors = &errs });
    try testing.expectEqual(@as(usize, 1), errs.items.len);

    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 1 +; SELECT 2 AS y;", &diag));
}

test "known tables: a name the session holds reads as a binding reference, FROM and JOIN" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT * FROM enrich;", &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "unknown source `enrich`") != null);

    const prog = try parseSourceOpts(a,
        \\WITH r AS (SELECT range AS id FROM RANGE(3))
        \\SELECT * FROM enrich JOIN r ON enrich.id = r.id;
        \\SELECT * FROM r JOIN enrich ON r.id = enrich.id;
    , &diag, .{ .known_tables = &.{"enrich"} });
    var refs: usize = 0;
    for (prog.stmts) |s| if (s == .output) {
        if (s.output.stages[0].node == .ref and std.mem.eql(u8, s.output.stages[0].node.ref, "enrich")) refs += 1;
        for (s.output.stages) |st| if (st.node == .join and std.mem.eql(u8, st.node.join.binding, "enrich")) {
            refs += 1;
        };
    };
    try testing.expectEqual(@as(usize, 2), refs);
}

test "sql: LET t = TABLE (<query>) follows its query's bindings and makes `t` a table later statements read, FROM and JOIN, never `$t`" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const prog = try parseTest(a,
        \\LET t = TABLE (WITH w AS (SELECT id FROM 'in.csv') SELECT id FROM w WHERE id IN (SELECT id FROM 'k.csv'));
        \\SELECT a.id FROM 'in.csv' a JOIN t ON a.id = t.id;
        \\SELECT * FROM t;
    );
    var at: usize = 0;
    for (prog.stmts, 0..) |s, i| if (s == .let_table) {
        at = i;
    };
    try testing.expect(at >= 3);
    const lt = prog.stmts[at].let_table;
    try testing.expectEqualStrings("t", lt.name);
    try testing.expectEqualStrings("w", lt.pipeline.stages[0].node.ref);
    for (prog.stmts[1..at]) |s| try testing.expect(s == .binding);
    const joined = prog.stmts[at + 1].output.stages;
    const j = for (joined) |st| {
        if (st.node == .join) break st.node.join;
    } else return error.TestUnexpectedResult;
    try testing.expectEqualStrings("t", j.binding);
    try testing.expectEqualStrings("t", prog.stmts[at + 2].output.stages[0].node.ref);

    const looped = try parseTest(a,
        \\LET t = TABLE (SELECT 1 AS a);
        \\FOR EACH ROW OF (SELECT a FROM t) AS (t)
        \\  LOAD INTO 'x${t}.csv' AS SELECT $t AS v;
        \\END FOR;
    );
    try testing.expect(looped.stmts[2] == .for_each);

    const shadowed = try parseTest(a,
        \\LET t = TABLE (SELECT 1 AS a);
        \\WITH t AS (SELECT a * 10 AS a FROM t) SELECT * FROM t;
    );
    try testing.expectEqualStrings("t", shadowed.stmts[2].binding.name);
    try testing.expectEqualStrings("__held_t", shadowed.stmts[2].binding.pipeline.stages[0].node.ref);
    try testing.expectEqualStrings("t", shadowed.stmts[3].output.stages[0].node.ref);

    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const refused = [_][2][]const u8{
        .{ "LET t = TABLE (SELECT 1 AS a);\nSELECT $t AS x;", "`$t` names table LET `t`, which holds rows, not a value: read it as a table, `FROM t`" },
        .{ "SELECT * FROM t;\nLET t = TABLE (SELECT 1 AS a);", "unknown source `t`: table LET `t` is declared later, at line 2, column 1, and only the statements after it read it" },
        .{ "EXPORT LET t = TABLE (SELECT 1 AS a);\nSELECT 1 AS x;", "a table LET is not exported: its rows are held for the script that declares it; share the query instead, as `EXPORT FUNCTION t() RETURNS TABLE AS SELECT ...`, and read it `FROM t()`" },
        .{ "LET t = TABLE (SELECT 1 AS a, 2 AS a);", "a table LET holds each column under its own name, and two SELECT items are named `a` — give one a different alias" },
        .{ "LET t = TABLE ('in.csv');", "`LET t = TABLE (...)` holds a query's rows: expected SELECT, WITH or VALUES, found string" },
    };
    for (refused) |c| {
        try testing.expectError(error.ParseFailed, parseSource(a, c[0], &diag));
        try testing.expectEqualStrings(c[1], diag.msg);
    }
}

test "sql: a refused correlated subquery fails its statement alone; the statements around it still decorrelate" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var errs = std.array_list.Managed(Diagnostic).init(a);
    const prog = try parseSourceOpts(a,
        \\SELECT a.k, (SELECT max(b.v) FROM 'r.csv' b WHERE b.d <= a.d) AS m FROM 'l.csv' a;
        \\SELECT a.k FROM 'l.csv' a WHERE EXISTS (SELECT 1 FROM 'r.csv' b WHERE b.k = a.k);
        \\SELECT a.k FROM 'l.csv' a WHERE a.k = 1 OR EXISTS (SELECT 1 FROM 'r.csv' b WHERE b.k = a.k AND b.d < a.d);
        \\SELECT a.k, (SELECT count(*) FROM 'r.csv' b WHERE b.k = a.k) AS n FROM 'l.csv' a;
    , &diag, .{ .errors = &errs });
    try testing.expectEqual(@as(usize, 2), errs.items.len);
    try testing.expectEqual(@as(u32, 1), errs.items[0].line);
    try testing.expectEqual(@as(u32, 3), errs.items[1].line);
    var semi = false;
    var left = false;
    for (prog.stmts) |st| if (st == .output) for (st.output.stages) |sg| if (sg.node == .join) {
        semi = semi or sg.node.join.kind == .semi;
        left = left or sg.node.join.kind == .left;
    };
    try testing.expect(semi and left);
}

test "sql: the script's last statement and a function's END may leave out their `;`, a statement in between may not" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const last = try parseSource(a, "SELECT 1 AS x", &diag);
    try testing.expectEqual(@as(usize, 2), last.stmts.len);
    const fns = try parseSource(a, "CREATE FUNCTION p() AS BEGIN PRINT 'a'; END\nCREATE FUNCTION t() RETURNS TABLE AS SELECT 1 AS x\n", &diag);
    try testing.expect(fns.stmts[1].func.body == .stmts);
    _ = try parseSource(a, "CREATE FUNCTION t() RETURNS TABLE AS SELECT 1 AS x;\nSELECT * FROM t()", &diag);
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 1 AS x\nSELECT 2 AS y;", &diag));
    try testing.expectEqualStrings("expected ';', found identifier", diag.msg);
}

test "sql: PARTIAL COLUMNS spells PARTIAL COLS" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    for ([_][]const u8{ "COLS", "COLUMNS" }) |kw| {
        const src = try std.fmt.allocPrint(a, "LOAD INTO 'o/' UPSERT ON (id) PARTIAL {s} (amt, qty) AS SELECT 1 AS id, 2 AS amt, 3 AS qty;", .{kw});
        const prog = try parseSource(a, src, &diag);
        const st = prog.stmts[1].output.stages;
        const partial = st[st.len - 1].node.write.mode.upsert.partial.?;
        try testing.expectEqual(@as(usize, 2), partial.len);
        try testing.expectEqualStrings("qty", partial[1]);
    }
}

test "sql: an http connection's PUT, PATCH and DELETE set their method, PUT and PATCH take a body and DELETE none" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a,
        \\CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'u');
        \\SELECT * FROM rc.PUT('/x', body = '{}');
        \\SELECT * FROM rc.patch('/x', body = '{}', id = 7);
        \\SELECT * FROM rc.DELETE('/x', id = 7);
    , &diag);
    for ([_][]const u8{ "put", "patch", "delete" }, prog.stmts[2..5]) |m, st| {
        const read = st.output.stages[0];
        try testing.expectEqualStrings(m, hintStr(read.hints, "method").?);
        try testing.expectEqual(!std.mem.eql(u8, m, "delete"), hintStr(read.hints, "body") != null);
    }
    try testing.expectError(error.ParseFailed, parseSource(a, "CREATE CONNECTION rc TYPE http OPTIONS (base_url = 'u'); SELECT * FROM rc.DELETE('/x', body = 'b');", &diag));
    try testing.expectEqualStrings("DELETE takes no body — use rc.POST, PUT or PATCH(path, body = ...)", diag.msg);
}

test "sql: a loop variable is typed after its name, as a PARAM is, and a string source is a file in EACH TABLE OF as in FOR EACH" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parseSource(a, "FOR EACH ROW OF ('n.csv') AS (name, port INT, ok) PRINT $name; END FOR;", &diag);
    const fe = prog.stmts[1].for_each;
    try testing.expect(fe.var_types[0] == null and fe.var_types[2] == null);
    try testing.expectEqual(types.TypeKind.int, fe.var_types[1].?.kind);
    try testing.expectError(error.ParseFailed, parseSource(a, "FOR EACH ROW OF ('n.csv') AS (port:INT) PRINT $port; END FOR;", &diag));
    try testing.expectEqualStrings("a loop variable's type follows its name as a PARAM's does: `port INT`, not `port:INT`", diag.msg);

    const u = try parseSource(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h'); SELECT * FROM EACH TABLE OF ('tables.csv') IN pg AS (name, tag);", &diag);
    const un = u.stmts[2].output.stages[0].node.union_;
    try testing.expectEqualStrings("pg", un.discover_conn);
    try testing.expectEqualStrings("tables.csv", un.discover_pipeline.?.stages[0].node.read.form.path);
    try testing.expectEqualStrings("", un.discover_json);
}

test "sql: a grouped query calling a function nothing defines names the function, not the column it reads" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Builtins = struct {
        fn is(name: []const u8) bool {
            return std.mem.eql(u8, name, "upper");
        }
    };
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const grouped = "SELECT g, {s}(v) AS x FROM 'in.csv' GROUP BY g;";
    try testing.expectError(error.ParseFailed, parseSourceOpts(a, try std.fmt.allocPrint(a, grouped, .{"nosuchagg"}), &diag, .{ .is_builtin = Builtins.is }));
    try testing.expectEqualStrings("unknown function `nosuchagg`: no builtin, aggregate or function of this script has that name", diag.msg);
    try testing.expectEqual(@as(u32, 11), diag.col);
    const plain = "`v` is neither an aggregate nor a grouping key — wrap it in an aggregate, or name it in GROUP BY";
    for ([_][]const u8{
        try std.fmt.allocPrint(a, grouped, .{"upper"}),
        try std.fmt.allocPrint(a, "{s}\nCREATE FUNCTION later(x) AS x + 1;", .{try std.fmt.allocPrint(a, grouped, .{"later"})}),
    }) |src| {
        try testing.expectError(error.ParseFailed, parseSourceOpts(a, src, &diag, .{ .is_builtin = Builtins.is }));
        try testing.expectEqualStrings(plain, diag.msg);
    }
    try testing.expectError(error.ParseFailed, parseSourceOpts(a, try std.fmt.allocPrint(a, grouped, .{"shared"}), &diag, .{ .is_builtin = Builtins.is, .known_names = &.{"shared"} }));
    try testing.expectEqualStrings(plain, diag.msg);
    try testing.expectError(error.ParseFailed, parseSourceOpts(a, try std.fmt.allocPrint(a, grouped, .{"nosuchagg"}), &diag, .{}));
    try testing.expectEqualStrings(plain, diag.msg);
}

test "sql: an error names `||` as written, not a lone bar" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 'a' AS x || 'b';", &diag));
    try testing.expectEqualStrings("expected ';', found '||'", diag.msg);
}

test "sql: a `0x` number is refused naming the bytes literal and the function it may have meant, and a 0 before an alias still reads" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 1;\nSELECT 0x41ff AS b;", &diag));
    try testing.expectEqualStrings("`0x41ff` is not a literal: write the bytes as x'41ff', or the integer as from_hex('41ff')", diag.msg);
    try testing.expectEqual(@as(u32, 2), diag.line);
    try testing.expectEqual(@as(u32, 8), diag.col);
    _ = try parseSource(a, "SELECT 0 x, 0x, 10 xs;", &diag);
}

test "sql: an unclosed `/*` or dollar quote refuses the script at its opener, never drops the statements after it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 1;\n/* note;\nSELECT 3;", &diag));
    try testing.expectEqualStrings("a `/*` comment here is never closed by `*/`", diag.msg);
    try testing.expectEqual(@as(u32, 2), diag.line);
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 1;\nSELECT $$abc;", &diag));
    try testing.expectEqualStrings("a `$`-quoted string here is never closed", diag.msg);
    try testing.expectError(error.ParseFailed, parseSource(a, "SELECT 1 /*", &diag));
    const commented = try parseSource(a, "SELECT 1; /* a */ /**/ SELECT 2;", &diag);
    const bare = try parseSource(a, "SELECT 1; SELECT 2;", &diag);
    try testing.expectEqual(bare.stmts.len, commented.stmts.len);
}

test "sql: the nesting limits hold inside CASE, LET, lambdas, subqueries and statement blocks" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const chain = "1" ++ "+1" ** 1500;
    const deep = [_][]const u8{
        "SELECT CASE WHEN 1 = 1 THEN " ++ chain ++ " END AS v;",
        "SELECT (let y = 1 in y+" ++ chain ++ ") AS v;",
        "SELECT JSON_TRANSFORM('[1]', x -> x+" ++ chain ++ ") AS v;",
        "SELECT (SELECT " ++ chain ++ " AS v) AS w FROM 'x.csv';",
        "SELECT a FROM 'x.csv' WHERE a IN (SELECT b FROM 'y.csv' WHERE b = " ++ chain ++ ");",
    };
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    for (deep) |src| {
        try testing.expectError(error.ParseFailed, parseSource(a, src, &diag));
        try testing.expect(std.mem.indexOf(u8, diag.msg, "nests more than 1000") != null);
    }
    var nested = std.array_list.Managed(u8).init(a);
    for (0..100) |_| try nested.appendSlice("CASE WHEN true THEN ");
    try nested.appendSlice("PRINT 'x';");
    for (0..100) |_| try nested.appendSlice(" END CASE;");
    try testing.expectError(error.ParseFailed, parseSource(a, nested.items, &diag));
    try testing.expect(std.mem.indexOf(u8, diag.msg, "statements nest more than 64") != null);
}

test "an azure connection, which has no login, is given no NAME_USER / NAME_PASS" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parseTest(a,
        \\CREATE CONNECTION acme TYPE azure OPTIONS (sas_token = secret('ACME_SAS'));
        \\SELECT 1 AS one FROM 'in.csv';
    );
    const conn = for (prog.stmts) |st| {
        if (st == .connection) break st.connection;
    } else return error.NoConnection;
    try testing.expectEqualStrings("azure", conn.connector);
    try testing.expectEqual(@as(usize, 1), conn.config.len);
    try testing.expectEqualStrings("sas_token", conn.config[0].key);
}

test "sql: a MATERIALIZED VIEW is a view of one stored file or folder with an interval, and REFRESH names those declared" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const prog = try parseTest(a,
        \\CREATE MATERIALIZED VIEW x REFRESH EVERY 90 SECONDS AS SELECT * FROM 's3://b/x.csv' WITH (delimiter = ';');
        \\create or replace materialized view y refresh every 1 day as select * from 'az://a/c/y/';
        \\CREATE VIEW z AS SELECT id FROM x WHERE id > 1;
        \\CREATE OR REPLACE MATERIALIZED VIEW x REFRESH EVERY 2 HOURS AS SELECT * FROM 's3://b/x2.csv';
        \\REFRESH MATERIALIZED VIEW y, x;
        \\SELECT * FROM y;
    );
    const x = prog.stmts[1].func;
    try testing.expect(x.view and x.copied.?.every_ms == 90_000);
    try testing.expectEqualStrings("s3://b/x.csv", x.copied.?.path);
    try testing.expect(prog.stmts[2].func.copied.?.every_ms == std.time.ms_per_day and prog.stmts[3].func.copied == null);
    const r = prog.stmts[5].refresh;
    try testing.expectEqual(@as(usize, 2), r.views.len);
    try testing.expectEqualStrings("az://a/c/y/", r.views[0].copied.path);
    try testing.expectEqualStrings("s3://b/x2.csv", r.views[1].copied.path);
    try testing.expect(r.views[1].copied.every_ms == 2 * std.time.ms_per_hour);
    for (r.declared) |d| try testing.expect(!std.mem.eql(u8, d, "s3://b/x.csv"));

    const head = "CREATE MATERIALIZED VIEW v REFRESH EVERY 1 MINUTE AS ";
    const bad = [_][2][]const u8{
        .{ "CREATE MATERIALIZED VIEW v AS SELECT * FROM 's3://b/x';", "says how often its copy is refreshed" },
        .{ "CREATE MATERIALIZED VIEW v REFRESH EVERY 0 MINUTES AS SELECT * FROM 's3://b/x';", "says how often its copy is refreshed" },
        .{ "CREATE MATERIALIZED VIEW v REFRESH EVERY 1 WEEK AS SELECT * FROM 's3://b/x';", "says how often its copy is refreshed" },
        .{ "CREATE MATERIALIZED VIEW v REFRESH EVERY 1.5 HOURS AS SELECT * FROM 's3://b/x';", "says how often its copy is refreshed" },
        .{ head ++ "SELECT id FROM 's3://b/x';", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 's3://b/x' WHERE id > 1;", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 's3://b/x' LIMIT 1;", "copies one file or folder" },
        .{ head ++ "SELECT * EXCEPT (id) FROM 's3://b/x';", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 's3://b/x' a JOIN 's3://b/y' b ON a.id = b.id;", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 's3://b/x' UNION ALL SELECT * FROM 's3://b/y';", "copies one file or folder" },
        .{ head ++ "SELECT * FROM '/data/x.parquet';", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 'https://h/x.parquet';", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 's3://b/x*.parquet';", "copies one file or folder" },
        .{ head ++ "SELECT * FROM 's3://b/${y}.parquet';", "copies one file or folder" },
        .{ "REFRESH MATERIALIZED VIEW nope;", "unknown view `nope`" },
        .{ "CREATE VIEW v AS SELECT 1 AS x; REFRESH MATERIALIZED VIEW v;", "is a plain view" },
        .{ "CREATE MATERIALIZED TABLE v AS SELECT 1 AS x;", "MATERIALIZED VIEW after CREATE" },
    };
    for (bad) |b| {
        var d: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        errdefer std.debug.print("{s}\n  -> {s}\n", .{ b[0], d.msg });
        try testing.expect(std.meta.isError(parseSource(a, b[0], &d)));
        try testing.expect(std.mem.indexOf(u8, d.msg, b[1]) != null);
    }
}
