//! What a request may do in `basalt kernel --sandbox`: read the tables the kernel
//! serves and nothing else. A trusted prelude declares those tables (views, table
//! functions, table LETs) and the connections behind them; every request is then
//! checked here before it runs or touches the session.
//!
//! The prelude's declarations are replayed ahead of each request, and a view's body
//! is parsed again where it is read, keeping the positions of its tokens; so a
//! statement or stage whose position lies in the request's lines is the request's
//! own, and one before them is the prelude's, read with its rights. A request may
//! hold queries that print, plain EXPLAIN and DESCRIBE, and the bindings and scalar
//! LETs the parser makes of its CTEs and subqueries. It may read VALUES, `range()`,
//! UNNEST, its own CTEs and the served tables; no path or URL, connection table,
//! file-reading table built-in, HTTP call or discovery query. Functions that reach
//! outside the query (`env`, `secret`, `read_bytes`, `file_size`, `IDENTIFIER`) are
//! refused by name in the request's tokens, so no position the parser gives an
//! expression, nor one passed into a prelude function, hides them. A refusal names
//! the rule and what to do instead, and the request's line and column.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const lexer = @import("../../lang/sql_lexer.zig");
const include = @import("../../lang/include.zig");
const signature = @import("../../lang/table_builtins.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const platform = @import("../../base/platform.zig");
const scheme = @import("../../store/scheme.zig");
const glob = @import("../../store/glob.zig");
const stream = @import("../../format/stream.zig");
const options = @import("../connect/options_schema.zig");

/// Why a request is refused, and where in the program it stands.
pub const Refusal = struct { msg: []const u8, pos: ?ast.Pos = null };

/// A request as the program holds it: its own text, the line of the program its text
/// starts at (what comes before is the prelude's), and the tables it may read, which
/// a refusal offers.
pub const Request = struct {
    text: []const u8,
    first_line: u32,
    tables: []const []const u8,
};

/// Functions a request may not call: they read the kernel's environment, its files,
/// or a name built at run time.
const outside = [_][]const u8{ "env", "secret", "read_bytes", "file_size", "identifier" };

/// The refusal of what the request's text holds before it is parsed: an `@include`,
/// which would read a file and splice its statements ahead of the prelude, and the
/// calls in `outside`.
pub fn checkText(arena: std.mem.Allocator, req: Request) !?Refusal {
    if (include.includes(req.text))
        return .{ .msg = "sandbox: a request includes no file; `@include` is refused" };
    const toks = lexer.tokenize(arena, req.text) catch return null;
    for (toks, 0..) |t, i| {
        if ((t.tag != .ident and t.tag != .qident) or i + 1 >= toks.len or toks[i + 1].tag != .lparen) continue;
        for (outside) |name| if (std.ascii.eqlIgnoreCase(t.text, name)) {
            return .{ .msg = try outsideMsg(arena, name), .pos = .{ .line = t.line + req.first_line - 1, .col = t.col } };
        };
    }
    return null;
}

fn outsideMsg(arena: std.mem.Allocator, name: []const u8) ![]const u8 {
    if (std.mem.eql(u8, name, "identifier"))
        return "sandbox: `IDENTIFIER(...)` builds a name at run time, which a request may not; name the table or column as written";
    return msgfmt.allocPrint(arena, "sandbox: `{s}()` reaches outside the query, which a request may not", .{name});
}

/// The first rule `prog`'s request breaks, or null when it only reads what the kernel
/// serves.
pub fn check(arena: std.mem.Allocator, prog: ast.Program, req: Request) !?Refusal {
    for (prog.stmts) |s| {
        const pos = ast.stmtPos(s) orelse continue;
        if (!own(req, pos)) continue;
        if (try stmtRefusal(arena, s, req)) |r| return .{ .msg = r, .pos = pos };
        const pipe: ?ast.Pipeline = switch (s) {
            .binding => |b| b.pipeline,
            .output => |p| p,
            .explain => |e| e.pipeline,
            .let_const => |l| l.query,
            else => null,
        };
        const p = pipe orelse continue;
        for (p.stages) |st| {
            if (!own(req, st.pos)) continue;
            if (try stageRefusal(arena, st, req)) |r| return .{ .msg = r, .pos = st.pos };
        }
    }
    return null;
}

/// Whether `pos` lies in the request's own lines.
fn own(req: Request, pos: ast.Pos) bool {
    return pos.file == 0 and pos.line >= req.first_line;
}

fn stmtRefusal(arena: std.mem.Allocator, s: ast.Stmt, req: Request) !?[]const u8 {
    return switch (s) {
        .kind, .binding => null,
        .output => |p| try writeRefusal(arena, p, req),
        .explain => |e| switch (e.mode) {
            .analyze => "sandbox: EXPLAIN ANALYZE is refused; EXPLAIN shows the plan without running it",
            else => try writeRefusal(arena, e.pipeline, req),
        },
        .let_const => |l| if (std.mem.startsWith(u8, l.name, "__scalar")) null else try declares(arena, req),
        .param, .connection, .func, .let_table => try declares(arena, req),
        .call => "sandbox: CALL is refused: a request only reads",
        .refresh => "sandbox: REFRESH MATERIALIZED VIEW is refused: a request only reads",
        .for_each, .match, .print, .throw => "sandbox: a request is one or more queries; FOR EACH, a CASE statement, PRINT and THROW are refused",
    };
}

fn declares(arena: std.mem.Allocator, req: Request) ![]const u8 {
    return msgfmt.allocPrint(arena, "sandbox: a request declares nothing: CREATE, PARAM, LET and EXPORT are refused; pass values as request params and read them as `$name`{s}", .{try offer(arena, req, "; the tables are ")});
}

fn writeRefusal(arena: std.mem.Allocator, p: ast.Pipeline, req: Request) !?[]const u8 {
    if (p.stages.len == 0) return null;
    const last = p.stages[p.stages.len - 1].node;
    if (last != .write) return null;
    const w = last.write;
    if (std.mem.eql(u8, w.connector, "stdout") and w.target.len == 0 and w.insert == null and w.delete == null and w.changes == null) return null;
    return try msgfmt.allocPrint(arena, "sandbox: a request only reads: LOAD INTO, INSERT, UPDATE and DELETE are refused{s}", .{try offer(arena, req, "; query ")});
}

fn stageRefusal(arena: std.mem.Allocator, st: ast.Stage, req: Request) !?[]const u8 {
    switch (st.node) {
        .read => |r| {
            switch (r.form) {
                .unit, .values => if (std.mem.eql(u8, r.connector, "unit")) return null else return try msgfmt.allocPrint(arena, "sandbox: a request reads no `{s}`{s}", .{ r.connector, try offer(arena, req, "; query one of the tables this kernel serves: ") }),
                .builtin => |b| if (std.ascii.eqlIgnoreCase(b.name, "range")) return null else return try msgfmt.allocPrint(arena, "sandbox: `{s}()` reads what the kernel does not serve, which a request may not{s}", .{ b.name, try offer(arena, req, "; query ") }),
                .path => return try msgfmt.allocPrint(arena, "sandbox: a request reads no file or URL{s}", .{try offer(arena, req, "; query one of the tables this kernel serves: ")}),
                .table, .query => return try msgfmt.allocPrint(arena, "sandbox: a request reads no connection's table{s}", .{try offer(arena, req, "; query one of the tables this kernel serves: ")}),
            }
        },
        .lookup => return "sandbox: a request makes no HTTP call; a per-row lookup is refused",
        .union_ => |u| if (u.discover_conn.len > 0 or u.discover_query.len > 0 or u.discover_json.len > 0 or u.discover_pipeline != null)
            return "sandbox: a request discovers no tables; EACH TABLE OF is refused",
        else => {},
    }
    return null;
}

/// The tables a request may read, after `lead`, as a refusal offers them: none when
/// the kernel serves none, the first few when it serves many.
fn offer(arena: std.mem.Allocator, req: Request, lead: []const u8) ![]const u8 {
    if (req.tables.len == 0) return "";
    var out = std.array_list.Managed(u8).init(arena);
    try out.appendSlice(lead);
    const shown = @min(req.tables.len, 8);
    for (req.tables[0..shown], 0..) |t, i| {
        if (i > 0) try out.appendSlice(", ");
        try out.appendSlice(t);
    }
    if (req.tables.len > shown) try out.writer().print(" and {d} more", .{req.tables.len - shown});
    return out.items;
}

/// A local file or folder a sandbox prelude reads, as the kernel confines its files
/// to it, and where the prelude names it. `optional` is one a connection falls back
/// on (SFTP's `~/.ssh/known_hosts`), which may not exist.
pub const PreludeFile = struct { path: []const u8, pos: ast.Pos, optional: bool = false };

pub const PreludeFiles = union(enum) { files: []const PreludeFile, refused: Refusal };

/// The local files and folders `prog`, the sandbox prelude `text` parsed, reads:
/// its views', table functions' and table LETs' paths and the file arguments of the
/// table built-ins, `read_bytes()` and `file_size()`, an archive's file for a member,
/// a pattern's folder up to its first wildcard; and an SFTP connection's `key_file`
/// and `known_hosts`. A file that only an argument, a `$param` or an expression names
/// is refused: its tables would read what a request chose.
pub fn preludeFiles(arena: std.mem.Allocator, prog: ast.Program, text: []const u8) !PreludeFiles {
    var w = FileWalk{ .out = std.array_list.Managed(PreludeFile).init(arena) };
    for (prog.stmts) |s| if (try w.stmt(s)) |r| return .{ .refused = r };
    const toks = lexer.tokenize(arena, text) catch return .{ .files = w.out.items };
    for (toks, 0..) |t, i| {
        if (t.tag != .ident or i + 1 >= toks.len or toks[i + 1].tag != .lparen) continue;
        if (!std.ascii.eqlIgnoreCase(t.text, "read_bytes") and !std.ascii.eqlIgnoreCase(t.text, "file_size")) continue;
        const pos = ast.Pos{ .line = t.line, .col = t.col };
        const lit = i + 3 < toks.len and toks[i + 2].tag == .string and (toks[i + 3].tag == .rparen or toks[i + 3].tag == .comma);
        if (!lit) return .{ .refused = .{ .msg = try notWritten(arena, t.text), .pos = pos } };
        try w.add(toks[i + 2].text, pos, false);
    }
    return .{ .files = w.out.items };
}

fn notWritten(arena: std.mem.Allocator, call: []const u8) ![]const u8 {
    return msgfmt.allocPrint(arena, "sandbox: `{s}()` in a prelude reads a file written in the call, as text; a file an argument, a `$param` or an expression names would be one a request chose, which the kernel cannot confine its files to", .{call});
}

const FileWalk = struct {
    out: std.array_list.Managed(PreludeFile),

    fn stmt(w: *FileWalk, s: ast.Stmt) !?Refusal {
        const pipe: ?ast.Pipeline = switch (s) {
            .binding => |b| b.pipeline,
            .let_table => |l| l.pipeline,
            .let_const => |l| l.query,
            .func => |f| {
                const tc = f.table_check orelse return null;
                for (tc.bindings) |b| if (try w.stmt(b)) |r| return r;
                return w.pipeline(tc.pipeline);
            },
            .connection => |c| return w.connection(c),
            else => null,
        };
        return if (pipe) |p| w.pipeline(p) else null;
    }

    fn pipeline(w: *FileWalk, p: ast.Pipeline) !?Refusal {
        for (p.stages) |st| switch (st.node) {
            .read => |rd| if (try w.read(rd, st.pos)) |r| return r,
            .union_ => |u| for (u.branches) |b| {
                const r = if (b.pipeline) |bp| try w.pipeline(bp) else try w.read(b.read, u.pos);
                if (r) |refused| return refused;
            },
            else => {},
        };
        return null;
    }

    fn read(w: *FileWalk, rd: ast.Read, pos: ast.Pos) !?Refusal {
        switch (rd.form) {
            .path => |p| try w.add(p, pos, false),
            .builtin => |b| {
                const sig = signature.lookup(b.name) orelse return null;
                const history = std.ascii.eqlIgnoreCase(b.name, "table_history");
                for (b.args, 0..) |arg, i| {
                    const named = i < sig.args.len and (sig.args[i] == .path or (history and i == 0));
                    if (!named) continue;
                    if (arg.* != .str_lit) return .{ .msg = try notWritten(w.out.allocator, b.name), .pos = pos };
                    if (history and std.mem.indexOfScalar(u8, arg.str_lit, '/') == null) continue;
                    try w.add(arg.str_lit, pos, false);
                }
            },
            else => {},
        }
        return null;
    }

    fn connection(w: *FileWalk, c: ast.Connection) !?Refusal {
        if (!std.ascii.eqlIgnoreCase(c.connector, "sftp")) return null;
        var known = false;
        for (c.config) |at| {
            const is_key = std.ascii.eqlIgnoreCase(at.key, "key_file");
            const is_known = std.ascii.eqlIgnoreCase(at.key, "known_hosts");
            if (!is_key and !is_known) continue;
            known = known or is_known;
            switch (try options.cfgText(w.out.allocator, at.value)) {
                .ok => |p| try w.add(p, at.pos, false),
                .unset => {},
                .problem => return .{ .msg = try msgfmt.allocPrint(w.out.allocator, "sandbox: a prelude connection's `{s}` is text or env('NAME'), so the kernel knows the file before it confines its files", .{at.key}), .pos = at.pos },
            }
        }
        if (!known) if (platform.getenv("HOME")) |home|
            try w.add(try std.fs.path.join(w.out.allocator, &.{ home, ".ssh", "known_hosts" }), c.pos, true);
        return null;
    }

    fn add(w: *FileWalk, path: []const u8, pos: ast.Pos, optional: bool) !void {
        if (scheme.Scheme.of(path).has(.remote)) return;
        const root = localRoot(path);
        for (w.out.items) |f| if (std.mem.eql(u8, f.path, root)) return;
        try w.out.append(.{ .path = root, .pos = pos, .optional = optional });
    }
};

/// What a read of local `path` opens, as a confinement names it: an archive's file
/// for one of its members, a pattern's folder up to its first wildcard, else `path`.
fn localRoot(path: []const u8) []const u8 {
    if (stream.splitArchive(path)) |a| return a.archive;
    return if (glob.hasGlob(path)) glob.folderOf(path) else path;
}

const testing = std.testing;
const parser = @import("../../lang/sql_parser.zig");

/// A prelude as a sandboxed kernel replays it: a connection, views over a file, a
/// table function and a table LET.
const prelude =
    \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', password = env('PGPASS'));
    \\CREATE VIEW v AS SELECT * FROM 's3://bucket/v.parquet';
    \\CREATE VIEW w AS SELECT id, name FROM pg.public.users;
    \\CREATE FUNCTION f(n INT) RETURNS TABLE AS SELECT * FROM 's3://bucket/v.parquet' WHERE x > $n;
    \\LET t = TABLE (SELECT * FROM 'local.csv');
    \\
;

/// What the sandbox says of `request` behind the prelude: null when it may run.
fn verdict(a: std.mem.Allocator, request: []const u8) !?[]const u8 {
    const text = try std.mem.concat(a, u8, &.{ prelude, request });
    const req = Request{ .text = request, .first_line = @intCast(std.mem.count(u8, prelude, "\n") + 1), .tables = &.{ "v", "w", "f", "t" } };
    if (try checkText(a, req)) |r| return r.msg;
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = parser.parseSource(a, text, &pd) catch return pd.msg;
    return if (try check(a, prog, req)) |r| r.msg else null;
}

/// Requests the sandbox lets run.
const allowed = [_][]const u8{
    "SELECT * FROM v WHERE x > 1;",
    "SELECT v.x, w.name FROM v JOIN w ON v.x = w.id;",
    "WITH a AS (SELECT * FROM v) SELECT count(*) AS n FROM a JOIN v ON a.x = v.x;",
    "SELECT * FROM f(3) WHERE x < 10;",
    "SELECT * FROM t;",
    "SELECT * FROM range(10) r;",
    "VALUES (1, 'a'), (2, 'b');",
    "SELECT 1 AS one, '/etc/passwd' AS just_text;",
    "SELECT x FROM v WHERE x IN (SELECT x FROM w);",
    "SELECT (SELECT count(*) FROM v) AS n;",
    "EXPLAIN SELECT * FROM v;",
    "DESCRIBE v;",
    "DESCRIBE f(1);",
    "SELECT * FROM v; -- FROM '/etc/passwd'",
    "SELECT * FROM v /* env('HOME') */ LIMIT 1;",
    "SELECT envelope, secretive FROM v;",
    "SELECT x FROM v; SELECT count(*) AS n FROM w;",
};

test "sandbox: a request reads the views, table functions and table LETs the prelude serves, its CTEs, VALUES and range" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    for (allowed) |q| {
        const got = try verdict(ar.allocator(), q);
        if (got) |m| std.debug.print("refused `{s}`: {s}\n", .{ q, m });
        try testing.expect(got == null);
    }
}

/// Escapes the sandbox refuses, with what its refusal says.
const escapes = [_]struct { q: []const u8, want: []const u8 }{
    .{ .q = "SELECT * FROM '/etc/passwd';", .want = "reads no file or URL" },
    .{ .q = "SELECT * FROM 'http://127.0.0.1:8000/admin.csv';", .want = "reads no file or URL" },
    .{ .q = "SELECT * FROM 's3://bucket/other.parquet';", .want = "reads no file or URL" },
    .{ .q = "WITH a AS (SELECT * FROM '/etc/passwd') SELECT * FROM a;", .want = "reads no file or URL" },
    .{ .q = "SELECT * FROM v WHERE x IN (SELECT x FROM 'x.csv');", .want = "reads no file or URL" },
    .{ .q = "SELECT (SELECT count(*) FROM 'x.csv') AS n;", .want = "reads no file or URL" },
    .{ .q = "SELECT * FROM v JOIN 'x.csv' b ON v.x = b.x;", .want = "reads no file or URL" },
    .{ .q = "SELECT * FROM (SELECT * FROM 'x.csv') d;", .want = "reads no file or URL" },
    .{ .q = "SELECT * FROM lines('/etc/passwd');", .want = "`lines()` reads what the kernel does not serve" },
    .{ .q = "SELECT * FROM table_history('/data/t/');", .want = "`table_history()` reads" },
    .{ .q = "SELECT * FROM IDENTIFIER('x' || '.csv');", .want = "`IDENTIFIER(...)` builds a name" },
    .{ .q = "SELECT * FROM pg.public.users;", .want = "reads no connection's table" },
    .{ .q = "SELECT * FROM pg.QUERY('select 1');", .want = "reads no connection's table" },
    .{ .q = "SELECT * FROM stdin;", .want = "a request reads no `stdin`" },
    .{ .q = "SELECT * FROM HTTP('http://127.0.0.1:3000/');", .want = "reads no file or URL" },
    .{ .q = "SELECT env('HOME') AS h;", .want = "`env()` reaches outside the query" },
    .{ .q = "SELECT ENV ('HOME') AS h;", .want = "`env()` reaches outside" },
    .{ .q = "SELECT \"env\"('HOME') AS h;", .want = "`env()` reaches outside" },
    .{ .q = "SELECT env/* x */('HOME') AS h;", .want = "`env()` reaches outside" },
    .{ .q = "SELECT * FROM f(length(secret('K')));", .want = "`secret()` reaches outside" },
    .{ .q = "SELECT read_bytes('/etc/passwd', 0, 10) AS b;", .want = "`read_bytes()` reaches outside" },
    .{ .q = "SELECT file_size('/etc/passwd') AS n;", .want = "`file_size()` reaches outside" },
    .{ .q = "LOAD INTO '/tmp/out.csv' AS SELECT * FROM v;", .want = "a request only reads" },
    .{ .q = "INSERT INTO 'out.csv' SELECT * FROM v;", .want = "a request only reads" },
    .{ .q = "DELETE FROM 'out.parquet' WHERE x = 1;", .want = "sandbox:" },
    .{ .q = "CREATE VIEW mine AS SELECT * FROM v;", .want = "a request declares nothing" },
    .{ .q = "PARAM p INT DEFAULT 1;\nSELECT $p AS p;", .want = "a request declares nothing" },
    .{ .q = "LET x = 1;\nSELECT $x AS x;", .want = "a request declares nothing" },
    .{ .q = "LET u = TABLE (SELECT * FROM v);\nSELECT * FROM u;", .want = "a request declares nothing" },
    .{ .q = "CREATE CONNECTION mine TYPE postgres OPTIONS (host = '127.0.0.1');", .want = "a request declares nothing" },
    .{ .q = "CALL iceberg_optimize('/data/t/');", .want = "CALL is refused" },
    .{ .q = "FOR EACH ROW OF (SELECT 1 AS a) AS (a)\n  PRINT $a;\nEND FOR;", .want = "FOR EACH" },
    .{ .q = "PRINT 1;", .want = "PRINT" },
    .{ .q = "EXPLAIN ANALYZE SELECT * FROM v;", .want = "EXPLAIN ANALYZE is refused" },
    .{ .q = "@include 'lib.sql';\nSELECT * FROM v;", .want = "`@include` is refused" },
};

test "sandbox: escapes are refused, a source hidden in a CTE, a subquery or a join, a function by any spelling" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    for (escapes) |c| {
        const got = try verdict(ar.allocator(), c.q);
        errdefer std.debug.print("`{s}`: {?s}\n", .{ c.q, got });
        try testing.expect(got != null and std.mem.indexOf(u8, got.?, c.want) != null);
    }
}

test "sandbox: a refusal offers the tables the kernel serves, and stands where the request wrote it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const request = "SELECT 1 AS a;\nSELECT * FROM '/etc/passwd';";
    const text = try std.mem.concat(a, u8, &.{ prelude, request });
    const first: u32 = @intCast(std.mem.count(u8, prelude, "\n") + 1);
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, text, &pd);
    const r = (try check(a, prog, .{ .text = request, .first_line = first, .tables = &.{ "fund_quotes", "funds" } })).?;
    try testing.expect(std.mem.endsWith(u8, r.msg, "query one of the tables this kernel serves: fund_quotes, funds"));
    try testing.expectEqual(first + 1, r.pos.?.line);
}

/// What `preludeFiles` says of `text`: the files, or the refusal and its line.
fn filesOf(a: std.mem.Allocator, text: []const u8) !PreludeFiles {
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, text, &pd);
    return preludeFiles(a, prog, text);
}

test "sandbox: the files a prelude reads, local only, an archive's, a pattern's folder, an SFTP key" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const text =
        \\CREATE CONNECTION s TYPE sftp OPTIONS (host = 'h', key_file = '/k/id', known_hosts = '/k/hosts');
        \\CREATE VIEW a AS SELECT * FROM 'data/a.csv';
        \\CREATE VIEW b AS SELECT * FROM 'logs/2026-*/x.json';
        \\CREATE VIEW c AS SELECT * FROM 's3://bucket/c.parquet';
        \\CREATE VIEW d AS SELECT * FROM 'arch.zip::m.csv';
        \\CREATE VIEW e AS SELECT line FROM lines('notes.txt');
        \\CREATE FUNCTION g(n INT) RETURNS TABLE AS SELECT * FROM 'lake/t/' WHERE x > $n;
        \\LET t = TABLE (SELECT * FROM 'data/a.csv' UNION ALL SELECT * FROM 'more.csv');
        \\CREATE VIEW h AS SELECT read_bytes('blob.bin', 0, 4) AS b;
        \\CREATE VIEW k AS SELECT * FROM '*.tsv';
        \\CREATE VIEW m AS SELECT * FROM table_history('/lake/u');
        \\
    ;
    const got = (try filesOf(a, text)).files;
    const want = [_][]const u8{ "/k/id", "/k/hosts", "data/a.csv", "logs", "arch.zip", "notes.txt", "lake/t/", "more.csv", ".", "/lake/u", "blob.bin" };
    errdefer for (got) |f| std.debug.print("[{s}] {d}\n", .{ f.path, f.pos.line });
    try testing.expectEqual(want.len, got.len);
    for (want, got) |w, f| try testing.expectEqualStrings(w, f.path);
    try testing.expectEqual(@as(u32, 2), got[2].pos.line);
}

test "sandbox: a prelude read whose file an argument, a param or an expression names is refused where it stands" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_]struct { text: []const u8, want: []const u8, line: u32 }{
        .{ .text = "CREATE VIEW v AS SELECT 1 AS x;\nCREATE FUNCTION h(p STRING) RETURNS TABLE AS SELECT * FROM lines($p);\n", .want = "`lines()` in a prelude reads a file written in the call", .line = 2 },
        .{ .text = "CREATE FUNCTION h(p STRING) RETURNS TABLE AS SELECT * FROM chunks('a' || $p, 16);\n", .want = "`chunks()`", .line = 1 },
        .{ .text = "CREATE VIEW r AS SELECT read_bytes(name, 0, 4) AS b FROM 'data/a.csv';\n", .want = "`read_bytes()`", .line = 1 },
        .{ .text = "CREATE VIEW r AS\n  SELECT file_size('x' || name) AS n FROM 'data/a.csv';\n", .want = "`file_size()`", .line = 2 },
        .{ .text = "CREATE CONNECTION s TYPE sftp OPTIONS (host = 'h', key_file = '/k/' || 'id');\n", .want = "`key_file` is text or env('NAME')", .line = 1 },
    };
    for (cases) |c| {
        const got = try filesOf(a, c.text);
        errdefer std.debug.print("`{s}`: {any}\n", .{ c.text, got });
        try testing.expect(got == .refused and std.mem.indexOf(u8, got.refused.msg, c.want) != null);
        try testing.expectEqual(c.line, got.refused.pos.?.line);
    }
}

/// The corpus the fuzz harness mutates: every request above, allowed or refused.
const corpus = blk: {
    var out: [allowed.len + escapes.len][]const u8 = undefined;
    for (allowed, 0..) |q, i| out[i] = q;
    for (escapes, 0..) |e, i| out[allowed.len + i] = e.q;
    break :blk out;
};

/// Tokens the mutator splices in: sources, quotes, comments and the calls that reach
/// outside, so mutations land on the rules.
const dict = [_][]const u8{
    "'/etc/passwd'", "'s3://bucket/v.parquet'", "'http://127.0.0.1:9/'", " FROM ",           " JOIN ",     "WITH a AS (",    "(SELECT * FROM ", ")",               "(",         "'",     "\"",    "--",        "/*",         "*/",           ";",                 "\n",
    "env(",          "secret(",                 "read_bytes(",           "IDENTIFIER(",      "lines(",     "table_history(", "range(",          "pg.public.users", "pg.QUERY(", "stdin", "HTTP(", "@include ", "LOAD INTO ", "INSERT INTO ", "CREATE VIEW x AS ", "LET z = ",
    "PARAM q INT;",  "CALL ",                   "EXPLAIN ",              "EXPLAIN ANALYZE ", "UNION ALL ", "v",              "w",               "t",               "f(1)",      "$x",
};

/// An accepted request reads what the prelude reads and nothing else, by value: a
/// path or a connection's table only the prelude names, no built-in source but
/// `range`, no write but its output, no declaration beyond the prelude's.
fn fuzzOne(_: void, input: []const u8) anyerror!void {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const req = Request{ .text = input, .first_line = @intCast(std.mem.count(u8, prelude, "\n") + 1), .tables = &.{} };
    if (try checkText(a, req)) |_| return;
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = parser.parseSource(a, try std.mem.concat(a, u8, &.{ prelude, input }), &pd) catch return;
    if (try check(a, prog, req)) |_| return;
    var declared: usize = 0;
    for (prog.stmts) |st| {
        switch (st) {
            .connection, .func, .let_table, .param => declared += 1,
            .call, .for_each, .match, .print, .throw, .refresh => return error.SandboxEscaped,
            else => {},
        }
        const pipe: ?ast.Pipeline = switch (st) {
            .binding => |b| b.pipeline,
            .output => |o| o,
            .explain => |e| if (e.mode == .analyze) return error.SandboxEscaped else e.pipeline,
            .let_const => |l| l.query,
            .let_table => |l| l.pipeline,
            else => null,
        };
        for ((pipe orelse continue).stages) |stage| switch (stage.node) {
            .read => |r| switch (r.form) {
                .path => |path| if (!std.mem.eql(u8, path, "s3://bucket/v.parquet") and !std.mem.eql(u8, path, "local.csv")) return error.SandboxEscaped,
                .table => |q| if (!std.mem.eql(u8, r.connector, "pg") or !std.mem.eql(u8, q.last(), "users")) return error.SandboxEscaped,
                .query => return error.SandboxEscaped,
                .builtin => |bi| if (!std.ascii.eqlIgnoreCase(bi.name, "range")) return error.SandboxEscaped,
                .unit, .values => if (!std.mem.eql(u8, r.connector, "unit")) return error.SandboxEscaped,
            },
            .lookup => return error.SandboxEscaped,
            .write => |w| if (!std.mem.eql(u8, w.connector, "stdout") or w.target.len > 0) return error.SandboxEscaped,
            else => {},
        };
    }
    if (declared != 5) return error.SandboxEscaped;
}

test "fuzz: an accepted sandboxed request reads only what the prelude reads" {
    try @import("../../testing/fuzzutil.zig").poundText(fuzzOne, &corpus, &dict);
}
