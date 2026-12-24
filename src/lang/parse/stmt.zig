//! The parser's statements: the program, DESCRIBE and SHOW, EXPLAIN, LET, PRINT,
//! CREATE and ACCEPT, and the `${...}` templates statements carry.

const Parser = @import("../sql_parser.zig").Parser;
const AliasSet = @import("../sql_parser.zig").AliasSet;
const Error = @import("../sql_parser.zig").Error;
const PendingSemiJoin = Parser.PendingSemiJoin;
const Pos = @import("../sql_parser.zig").Pos;
const ast = @import("../ast.zig");
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const print = @import("../print.zig");
const std = @import("std");

/// A script that opens with EXPLAIN explains the whole script offline, without
/// binding params; EXPLAIN anywhere else is `parseExplainStmt`.
pub fn parseProgram(self: *Parser) Error!ast.Program {
    self.conn_names = std.array_list.Managed([]const u8).init(self.arena);
    self.conn_types = std.array_list.Managed([]const u8).init(self.arena);
    for (self.known_conns) |c| {
        try self.conn_names.append(c.name);
        try self.conn_types.append(c.connector);
    }
    self.table_fns = std.array_list.Managed(ast.FnDecl).init(self.arena);
    try self.table_fns.appendSlice(self.known_fns);
    self.let_names = std.array_list.Managed([]const u8).init(self.arena);
    self.table_lets = .empty;
    self.pending_bindings = std.array_list.Managed(ast.Stmt).init(self.arena);
    self.pending_semijoins = std.array_list.Managed(PendingSemiJoin).init(self.arena);

    var explain: ast.ExplainMode = .none;
    if (self.eatKw("explain")) explain = try explainMode(self);

    var stmts = std.array_list.Managed(ast.Stmt).init(self.arena);
    while (!self.at(.eof)) {
        const start = self.i;
        const n0 = stmts.items.len;
        self.parseStatement(&stmts) catch |e| {
            const errs = self.errors orelse return e;
            if (e == error.OutOfMemory) return e;
            try errs.append(self.diag.*);
            stmts.shrinkRetainingCapacity(n0);
            self.pending_bindings.clearRetainingCapacity();
            if (self.opensBlock(start)) break;
            while (!self.at(.eof) and !self.at(.semi)) _ = self.advance();
            _ = self.eat(.semi);
            continue;
        };
    }
    if (stmts.items.len == 0) {
        const recovered = if (self.errors) |errs| errs.items.len > 0 else false;
        if (!recovered) return self.fail(self.curPos(), "empty program: expected at least one statement", .{});
    }

    try stmts.insert(0, .{ .kind = .{ .pos = .{ .line = 1, .col = 1 } } });
    return .{ .stmts = try stmts.toOwnedSlice(), .explain = explain, .notes = self.notes.items };
}

/// Whether the statement at token `i` has a body with `;`s of its own (a
/// connection is one statement).
pub fn opensBlock(self: *Parser, i: usize) bool {
    if (i >= self.toks.len) return false;
    const t = self.toks[i];
    if (t.tag != .ident) return false;
    if (eqlNoCase(t.text, "for") or eqlNoCase(t.text, "case")) return true;
    if (!eqlNoCase(t.text, "create") and !eqlNoCase(t.text, "export")) return false;
    for (self.toks[i + 1 .. @min(self.toks.len, i + 4)]) |n| {
        if (n.tag == .ident and eqlNoCase(n.text, "function")) return true;
    }
    return false;
}

/// One top-level or arm-body statement, appended to `out` after any bindings a
/// query LET's own subqueries create. Blocks (CASE, FOR EACH, a function body)
/// nesting past `max_stmt_depth` are refused, so a crafted script fails, not the stack.
pub fn parseStatement(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    if (self.stmt_depth >= Parser.max_stmt_depth)
        return self.fail(self.curPos(), "statements nest more than {d} levels deep", .{Parser.max_stmt_depth});
    self.stmt_depth += 1;
    defer self.stmt_depth -= 1;
    if (self.isKw("create") or self.isKw("export")) return self.parseCreate(out);
    if (self.isKw("param")) return out.append(.{ .param = try self.parseParam() });
    if (self.letTableAt(self.i)) return self.parseLetTable(out);
    if (self.isKw("let")) {
        const l = try self.parseLetStmt();
        if (self.pending_bindings.items.len > 0) {
            try out.appendSlice(self.pending_bindings.items);
            self.pending_bindings.clearRetainingCapacity();
        }
        return out.append(.{ .let_const = l });
    }
    if (self.isKw("print")) return out.append(.{ .print = try self.parsePrintStmt() });
    if (self.isKw("load")) return self.parseLoadInto(out);
    if (self.isKw("insert")) return self.parseInsertInto(out);
    if (self.isKw("delete") and self.peekKw("from")) return self.parseDeleteFrom(out);
    if (self.isKw("update") and self.peekTag() != .assign) return self.parseUpdate(out);
    if (self.isKw("for")) {
        var pre = std.array_list.Managed(ast.Stmt).init(self.arena);
        const fe = try self.parseForEach(&pre);
        try out.appendSlice(pre.items);
        return out.append(.{ .for_each = fe });
    }
    if (self.isKw("case")) return out.append(.{ .match = try self.parseCaseStmt() });
    if (self.isKw("throw")) return out.append(.{ .throw = try self.parseThrowStmt() });
    if (self.isKw("call")) return out.append(.{ .call = try self.parseCallStmt() });
    if (self.isKw("refresh") and self.peekKw("materialized")) return out.append(.{ .refresh = try self.parseRefresh() });
    if (self.isKw("explain")) return self.parseExplainStmt(out);
    if (self.isKw("describe") or self.isKw("desc")) return self.parseDescribe(out);
    if (self.isKw("show")) return self.parseShow(out);
    if (self.atQuery()) return self.parseTerminalQuery(out);
    return self.fail(self.curPos(), "expected a statement (CREATE / PARAM / LET / PRINT / THROW / EXPLAIN / DESCRIBE / SHOW / LOAD INTO / SELECT / FOR / CASE / CALL / REFRESH), found {s}", .{self.curTag().describe()});
}

/// `DESCRIBE <source|query>;`, lowered to a describe-mode EXPLAIN over `read | write
/// stdout`, so everything that walks an EXPLAIN carries it, after the bindings its
/// source made (a view's or table function's body). A table read asks for no rows.
pub fn parseDescribe(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    _ = self.advance();
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    if (self.atQuery()) {
        self.top_names = .show;
        try self.parseQuery(out, &stages);
    } else {
        var aliases = AliasSet{};
        var hints = std.array_list.Managed(ast.Hint).init(self.arena);
        var node = try self.parseFromSource(&aliases, &hints);
        if (self.isKw("with") and self.peekTag() == .lparen) {
            _ = self.advance();
            try self.parseWithHints(&hints);
        }
        try self.settleExt(hints.items);
        if (self.pending_bindings.items.len > 0) {
            try out.appendSlice(self.pending_bindings.items);
            self.pending_bindings.clearRetainingCapacity();
        }
        if (node == .read and (node.read.form == .table or node.read.form == .query)) node.read.where = "1 = 0";
        try stages.append(.{ .node = node, .hints = try hints.toOwnedSlice(), .pos = pos });
    }
    try stages.append(.{ .node = .{ .write = .{ .connector = "stdout", .form = null, .target = "", .mode = .default } }, .pos = pos });
    try self.endStmt();
    try out.append(.{ .explain = .{ .mode = .describe, .pipeline = .{ .stages = try stages.toOwnedSlice(), .pos = pos }, .pos = pos } });
}

/// `SHOW TABLES FROM conn[.schema] [LIKE p]` as a `conn.QUERY(...)` on information_schema,
/// spelled in upper case: a binary-collation SQL Server database resolves only
/// `INFORMATION_SCHEMA.TABLES` and `TABLE_NAME`, and postgres and mysql accept it.
pub fn parseShow(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    try self.expectKw("show");
    try self.expectKw("tables");
    try self.expectKw("from");
    const written = try self.expectIdent();
    const conn = (try self.connRef(written)) orelse written;
    const kind = self.connType(conn) orelse
        return self.fail(pos, "SHOW TABLES FROM: `{s}` is not a connection", .{conn});
    var schema: ?[]const u8 = null;
    if (self.eat(.dot)) schema = try self.expectIdent();
    var like: ?[]const u8 = null;
    if (self.eatKw("like")) like = (try self.expect(.string)).text;
    try self.endStmt();
    if (std.mem.eql(u8, kind, "http")) {
        if (schema != null) return self.fail(pos, "SHOW TABLES FROM: `{s}` is an http connection, which has no schemas", .{conn});
        return self.fail(pos, "SHOW TABLES FROM: `{s}` is an http connection, which has no tables; an endpoint is a function, CREATE FUNCTION f() RETURNS TABLE AS SELECT * FROM {s}.GET('/...'), read FROM f()", .{ conn, conn });
    }

    var q = std.array_list.Managed(u8).init(self.arena);
    try q.appendSlice("SELECT TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name, TABLE_TYPE AS table_type FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE IN ('BASE TABLE', 'VIEW')");
    if (schema) |sc| {
        try q.writer().print(" AND TABLE_SCHEMA = '{s}'", .{sc});
    } else {
        try q.appendSlice(" AND TABLE_SCHEMA NOT IN ('information_schema', 'pg_catalog', 'mysql', 'performance_schema', 'sys', '_statistics_')");
    }
    if (like) |pat| try q.writer().print(" AND TABLE_NAME LIKE '{s}'", .{pat});
    try q.appendSlice(" ORDER BY 1, 2");

    const stages = try self.arena.alloc(ast.Stage, 2);
    stages[0] = .{ .node = .{ .read = .{ .connector = conn, .form = .{ .query = try q.toOwnedSlice() } } }, .pos = pos };
    stages[1] = .{ .node = .{ .write = .{ .connector = "stdout", .form = null, .target = "", .mode = .default } }, .pos = pos };
    try out.append(.{ .output = .{ .stages = stages, .pos = pos, .show = true } });
}

pub fn connType(self: *Parser, name: []const u8) ?[]const u8 {
    for (self.conn_names.items, self.conn_types.items) |n, t| {
        if (std.ascii.eqlIgnoreCase(n, name)) return t;
    }
    return null;
}

/// What follows `EXPLAIN`: `ANALYZE`, or the plan alone.
fn explainMode(self: *Parser) Error!ast.ExplainMode {
    if (self.isKw("costs"))
        return self.fail(self.curPos(), "EXPLAIN COSTS is not supported: basalt has no cost model", .{});
    return if (self.eatKw("analyze")) .analyze else .plan;
}

/// `EXPLAIN [ANALYZE] <query>;` in statement position, explained against the
/// declarations above it. A `WITH`'s CTEs stay ordinary bindings.
pub fn parseExplainStmt(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    try self.expectKw("explain");
    const mode = try explainMode(self);

    const base = out.items.len;
    if (self.isKw("call") or self.isKw("for") or self.isKw("case")) {
        const what = if (self.isKw("call")) "CALL" else if (self.isKw("for")) "FOR EACH" else "CASE";
        if (mode != .analyze)
            return self.fail(self.curPos(), "EXPLAIN {s} needs ANALYZE: its statements are rendered as it runs, so `EXPLAIN ANALYZE {s} ...` runs each one, moving no data, and shows its plan with actuals", .{ what, what });
        if (self.isKw("call")) {
            var c = try self.parseCallStmt();
            c.explain = true;
            return out.append(.{ .call = c });
        }
        if (self.isKw("case")) {
            var m = try self.parseCaseStmt();
            m.explain = true;
            return out.append(.{ .match = m });
        }
        var pre = std.array_list.Managed(ast.Stmt).init(self.arena);
        var fe = try self.parseForEach(&pre);
        fe.explain = true;
        try out.appendSlice(pre.items);
        return out.append(.{ .for_each = fe });
    }
    if (self.isKw("load")) {
        try self.parseLoadInto(out);
    } else if (self.isKw("insert")) {
        try self.parseInsertInto(out);
    } else if (self.isKw("delete") and self.peekKw("from")) {
        try self.parseDeleteFrom(out);
    } else if (self.isKw("update")) {
        try self.parseUpdate(out);
    } else if (self.atQuery()) {
        try self.parseTerminalQuery(out);
    } else {
        return self.fail(self.curPos(), "expected SELECT, WITH, LOAD INTO, INSERT INTO, DELETE FROM, UPDATE, CALL, FOR EACH or CASE after EXPLAIN, found {s}", .{self.curTag().describe()});
    }

    var i = out.items.len;
    while (i > base) {
        i -= 1;
        if (out.items[i] != .output) continue;
        const pipe = out.items[i].output;
        out.items[i] = .{ .explain = .{ .mode = mode, .pipeline = pipe, .pos = pos } };
        return;
    }
    return self.fail(pos, "EXPLAIN needs a query to explain", .{});
}

/// `LET name = <expr>;`, or `LET x = (SELECT ...);` whose single cell is evaluated at
/// run time in statement order (see `runScalarLet`).
pub fn parseLetStmt(self: *Parser) Error!ast.LetConst {
    const pos = self.curPos();
    try self.expectKw("let");
    const name = try self.ownName(.variable, try self.expectIdent());
    _ = try self.expect(.assign);
    if (self.at(.lparen) and (self.peekKw("select") or self.peekKw("with") or self.setOperandAt(self.i + 1))) {
        _ = self.advance();
        const pipe = try self.parseSubqueryPipeline();
        try self.endStmt();
        return .{ .name = name, .expr = null, .query = pipe, .pos = pos };
    }
    const expr = try self.parseExpr();
    try self.endStmt();
    return .{ .name = name, .expr = expr, .pos = pos };
}

/// `LET t = TABLE (<query>);`: the query's bindings, then the table LET, whose name
/// later statements read as a table (`FROM t`, `JOIN t`) and never as `$t`.
pub fn parseLetTable(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    try self.expectKw("let");
    const name = try self.expectIdent();
    _ = try self.expect(.assign);
    try self.expectKw("table");
    _ = try self.expect(.lparen);
    const qpos = self.curPos();
    if (!self.atQuery())
        return self.fail(qpos, "`LET {s} = TABLE (...)` holds a query's rows: expected SELECT, WITH or VALUES, found {s}", .{ name, self.curTag().describe() });
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    self.top_names = .table;
    try self.parseQuery(out, &stages);
    _ = try self.expect(.rparen);
    try self.endStmt();
    try self.let_names.append(name);
    try self.table_lets.append(self.arena, name);
    try out.append(.{ .let_table = .{ .name = name, .pipeline = .{ .stages = try stages.toOwnedSlice(), .pos = qpos }, .pos = pos } });
}

pub fn parsePrintStmt(self: *Parser) Error!ast.Print {
    const pos = self.curPos();
    try self.expectKw("print");
    const expr = try self.parseExpr();
    try self.endStmt();
    return .{ .expr = expr, .pos = pos };
}

/// `CREATE [OR REPLACE] CONNECTION | FUNCTION | VIEW ...`, or `EXPORT` before a
/// function, a view, a connection, a PARAM or a LET, which a file that includes this
/// one may then use (`lang/scope.zig`): every other name a file declares is its own.
pub fn parseCreate(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    const exported = self.eatKw("export");
    if (!exported) try self.expectKw("create");
    if (exported and self.isKw("param")) {
        var p = try self.parseParam();
        p.exported = true;
        return out.append(.{ .param = p });
    }
    if (exported and self.letTableAt(self.i)) {
        const name = self.peekTok().text;
        return self.fail(pos, "a table LET is not exported: its rows are held for the script that declares it; share the query instead, as `EXPORT FUNCTION {s}() RETURNS TABLE AS SELECT ...`, and read it `FROM {s}()`", .{ name, name });
    }
    if (exported and self.isKw("let")) {
        var l = try self.parseLetStmt();
        l.exported = true;
        if (self.pending_bindings.items.len > 0) {
            try out.appendSlice(self.pending_bindings.items);
            self.pending_bindings.clearRetainingCapacity();
        }
        return out.append(.{ .let_const = l });
    }
    const replace = if (self.eatKw("or")) blk: {
        try self.expectKw("replace");
        break :blk true;
    } else false;
    if (self.eatKw("connection")) {
        var conn = try self.parseConnection(pos);
        conn.exported = exported;
        try self.conn_names.append(conn.name);
        try self.conn_types.append(conn.connector);
        return out.append(.{ .connection = conn });
    }
    const materialized = self.isKw("materialized") and self.peekKw("view") and self.eatKw("materialized");
    if (self.eatKw("view")) {
        var fd = try self.parseView(pos, replace, materialized);
        fd.exported = exported;
        return out.append(.{ .func = fd });
    }
    if (exported) {
        if (!self.eatKw("function")) return self.fail(self.curPos(), "EXPORT shares a declaration with the files that include this one: `EXPORT FUNCTION`, `EXPORT VIEW`, `EXPORT CONNECTION`, `EXPORT PARAM` or `EXPORT LET`", .{});
        var fd = try self.parseFunction(pos, replace);
        fd.exported = true;
        return out.append(.{ .func = fd });
    }
    if (self.eatKw("function")) {
        return out.append(.{ .func = try self.parseFunction(pos, replace) });
    }
    if (self.isKw("resource"))
        return self.fail(pos, "CREATE RESOURCE is gone: an endpoint is a table function, CREATE FUNCTION name(param, ...) RETURNS TABLE AS SELECT * FROM conn.GET('/path') WITH (...); read FROM name(...), or per row JOIN LATERAL name(t.col)", .{});
    return self.fail(self.curPos(), "expected CONNECTION, FUNCTION, VIEW or MATERIALIZED VIEW after CREATE", .{});
}

/// One dotted name atom: an identifier, or `IDENTIFIER(<expr>)` lowered to a `${...}`
/// template computed per row.
pub fn parseNameSegment(self: *Parser) Error![]const u8 {
    if (self.isKw("identifier") and self.peekTag() == .lparen) {
        _ = self.advance();
        _ = try self.expect(.lparen);
        const e = try self.parseExpr();
        _ = try self.expect(.rparen);
        return self.exprToTemplate(e);
    }
    return self.expectIdent();
}

pub fn parseColRef(self: *Parser) Error!ast.QualName {
    if (self.isKw("identifier") and self.peekTag() == .lparen) {
        const start = self.curPos();
        var q = try self.singleName(try self.parseNameSegment());
        q.span = self.spanFrom(start);
        return q;
    }
    return self.parseQualNameTok();
}

/// A write-target atom: a name, a quoted string interpolated as-is, or `IDENTIFIER(<expr>)`.
pub fn parseTargetSegment(self: *Parser) Error![]const u8 {
    if (self.isKw("identifier") and self.peekTag() == .lparen) {
        _ = self.advance();
        _ = try self.expect(.lparen);
        const e = try self.parseExpr();
        _ = try self.expect(.rparen);
        return self.exprToTemplate(e);
    }
    return self.expectColName();
}

/// Lower a reflection expression to a `${...}` template: a `concat`/`||` chain splices
/// literal text with holes, a string literal stays literal, anything else is one hole.
pub fn exprToTemplate(self: *Parser, e: *const ast.Expr) Error![]const u8 {
    var buf = std.array_list.Managed(u8).init(self.arena);
    try self.templatePart(&buf, e);
    return buf.toOwnedSlice();
}

pub fn templatePart(self: *Parser, buf: *std.array_list.Managed(u8), e0: *const ast.Expr) Error!void {
    const e = print.typedText(e0);
    switch (e.*) {
        .str_lit => |s| return buf.appendSlice(s),
        .int_lit => |v| return buf.writer().print("{d}", .{v}),
        .bool_lit => |b| return buf.appendSlice(if (b) "true" else "false"),
        .call => |c| if (std.mem.eql(u8, c.name, "concat")) {
            for (c.args) |arg| try self.templatePart(buf, arg);
            return;
        },
        else => {},
    }
    try buf.appendSlice("${");
    try self.unparse(buf, e);
    try buf.append('}');
}

/// `${ }` hole text: script keywords and operators, every binary and every unary's
/// operand parenthesised, a typed string literal as its text, and no kind a hole
/// cannot hold.
const hole: print.Mode(void) = .{
    .field = print.plainField,
    .float = .scientific,
    .dialect = .script,
    .grouping = .script,
    .refuses = &.{ .lambda_var, .match, .index, .cast, .is_null, .let_in, .lambda },
    .typed_text = true,
};

/// Print an expression back as `${ }` hole text; `$name` already parsed to a bare
/// field, so it prints as `name`.
pub fn unparse(self: *Parser, buf: *std.array_list.Managed(u8), e: *const ast.Expr) Error!void {
    var w = buf.writer().adaptToNewApi(&.{});
    print.Printer(void, hole).walk(.{ .ctx = {}, .w = &w.new_interface }, e) catch |err| switch (err) {
        error.WriteFailed => return error.OutOfMemory,
        error.Refused => return self.fail(self.curPos(), "this expression cannot be filled in when the statement runs (no CAST, CASE, IS NULL, index, LET ... IN or lambda): compute it in a LET and use its `$name`", .{}),
    };
}

test "unparse and print give text that parses back to the same expression: a negated negation, a quoted name, NOT over a sign" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sql = @import("../sql_parser.zig");
    for ([_][]const u8{ "-(-x)", "\"my col\" + 1", "NOT (-x > 1)", "~(~t.\"a b\")", "- -1", "count(distinct x)", "-(a + b)" }) |src| {
        var diag: sql.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sql.parseExprStr(a, src, &diag);
        var p = Parser{ .arena = a, .toks = &.{}, .diag = &diag };
        var buf = std.array_list.Managed(u8).init(a);
        try p.unparse(&buf, e);
        errdefer std.debug.print("{s} -> {s}\n", .{ src, buf.items });
        const back = try sql.parseExprStr(a, buf.items, &diag);
        var want = std.Io.Writer.Allocating.init(a);
        try print.expr(&want.writer, e);
        var got = std.Io.Writer.Allocating.init(a);
        try print.expr(&got.writer, back);
        try std.testing.expectEqualStrings(want.written(), got.written());
        const printed = try sql.parseExprStr(a, want.written(), &diag);
        var again = std.Io.Writer.Allocating.init(a);
        try print.expr(&again.writer, printed);
        try std.testing.expectEqualStrings(want.written(), again.written());
    }
    var diag: sql.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var p = Parser{ .arena = a, .toks = &.{}, .diag = &diag };
    var buf = std.array_list.Managed(u8).init(a);
    try p.unparse(&buf, try sql.parseExprStr(a, "-(a + b)", &diag));
    try std.testing.expectEqualStrings("-(a + b)", buf.items);
}
