//! Declarations: connections and their HTTP clauses, functions (scalar,
//! table and statement), CALL, THROW, parameters and type names.

const Parser = @import("../sql_parser.zig").Parser;
const Error = @import("../sql_parser.zig").Error;
const Pos = @import("../sql_parser.zig").Pos;
const ast = @import("../ast.zig");
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const table_builtins = @import("../table_builtins.zig");
const types = @import("../types.zig");

/// A connection that logs in and names no `user` or `password` reads them from
/// `NAME_USER` / `NAME_PASS`; an azure or iceberg one, which has no login, does not.
pub fn parseConnection(self: *Parser, pos: Pos) Error!ast.Connection {
    const written = try self.expectIdent();
    const name = try self.ownName(.conn, written);
    try self.expectKw("type");
    const connector_raw = try self.expectIdent();
    const connector = try std.ascii.allocLowerString(self.arena, connector_raw);
    var attrs = std.array_list.Managed(ast.Attr).init(self.arena);
    var has_user = false;
    var has_pass = false;
    if (self.eatKw("options")) {
        _ = try self.expect(.lparen);
        while (!self.at(.rparen)) {
            const apos = self.curPos();
            const key = try self.expectIdent();
            _ = try self.expect(.assign);
            const value = try self.parseExpr();
            if (eqlNoCase(key, "user")) has_user = true;
            if (eqlNoCase(key, "password")) has_pass = true;
            try attrs.append(.{ .key = key, .value = value, .pos = apos });
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
    }
    var hints = std.array_list.Managed(ast.Hint).init(self.arena);
    try self.parseHttpClauses(&hints);
    if (hints.items.len > 0 and !std.mem.eql(u8, connector, "http"))
        return self.fail(hints.items[0].pos, "PAGINATE / RETRY / WITH on a connection are for `http` connections only", .{});
    try self.endStmt();
    const logs_in = !eqlNoCase(connector, "azure") and !eqlNoCase(connector, "iceberg") and !eqlNoCase(connector, "unity");
    if (!has_user and logs_in) try attrs.append(.{ .key = "user", .value = try self.envCall(written, "_USER"), .pos = pos });
    if (!has_pass and logs_in) try attrs.append(.{ .key = "password", .value = try self.envCall(written, "_PASS"), .pos = pos });
    return .{ .name = name, .connector = connector, .config = try attrs.toOwnedSlice(), .pos = pos, .hints = try hints.toOwnedSlice() };
}

/// `[PAGINATE ...] [RETRY ...] [WITH (...)]` in any order, for every read of a
/// connection.
pub fn parseHttpClauses(self: *Parser, hints: *std.array_list.Managed(ast.Hint)) Error!void {
    while (true) {
        if (self.isKw("paginate")) {
            try self.parsePaginate(hints);
        } else if (self.isKw("retry")) {
            try self.parseRetry(hints);
        } else if (self.isKw("with") and self.peekTag() == .lparen) {
            _ = self.advance();
            try self.parseWithHints(hints);
        } else break;
    }
}

/// `GET(path, name = value ...)`, `POST`, `PUT`, `PATCH` (each may send `body = value`)
/// and `DELETE` after `conn.`: every `name = value` but `body` is a query parameter,
/// URL-encoded when the request is built.
pub fn parseHttpCall(self: *Parser, conn: []const u8, hints: *std.array_list.Managed(ast.Hint)) Error!ast.Read {
    const pos = self.curPos();
    const verb = try std.ascii.allocLowerString(self.arena, self.advance().text);
    const sends_body = for (http_body_verbs) |v| {
        if (std.mem.eql(u8, verb, v)) break true;
    } else false;
    _ = try self.expect(.lparen);
    const path = try self.exprToTemplate(try self.parseExpr());
    if (!std.mem.eql(u8, verb, "get")) try hints.append(.{ .key = "method", .value = .{ .ident = verb }, .pos = pos });
    while (self.eat(.comma)) {
        const apos = self.curPos();
        const key = try self.expectIdent();
        _ = try self.expect(.assign);
        const expr = try self.parseExpr();
        const val = try self.exprToTemplate(expr);
        if (eqlNoCase(key, "body")) {
            if (!sends_body) return self.fail(apos, "{s} takes no body — use {s}.POST, PUT or PATCH(path, body = ...)", .{ try std.ascii.allocUpperString(self.arena, verb), conn });
            try hints.append(.{ .key = "body", .value = .{ .str = val }, .pos = apos });
        } else if (expr.* != .null_lit) {
            try hints.append(.{ .key = try msgfmt.allocPrint(self.arena, "query:{s}", .{key}), .value = .{ .str = val }, .pos = apos });
        }
    }
    _ = try self.expect(.rparen);
    return .{ .connector = conn, .form = .{ .path = path } };
}

const http_body_verbs = [_][]const u8{ "post", "put", "patch" };

pub fn isHttpVerb(self: *Parser) bool {
    if (self.peekTag() != .lparen) return false;
    for ([_][]const u8{ "get", "post", "put", "patch", "delete" }) |v| if (self.isKw(v)) return true;
    return false;
}

pub fn envCall(self: *Parser, conn_name: []const u8, suffix: []const u8) Error!*ast.Expr {
    const upper = try std.ascii.allocUpperString(self.arena, conn_name);
    const var_name = try msgfmt.allocPrint(self.arena, "{s}{s}", .{ upper, suffix });
    const arg = try self.mk(.{ .str_lit = var_name });
    const args = try self.arena.alloc(*ast.Expr, 1);
    args[0] = arg;
    return self.mk(.{ .call = .{ .name = "env", .args = args } });
}

/// `CREATE [OR REPLACE] FUNCTION name(params) AS <expr>;` or `AS BEGIN <stmts> END;`.
/// A statement function's parameters are script constants inside it, like loop
/// variables. A body of statements without `BEGIN` is refused naming it.
pub fn parseFunction(self: *Parser, pos: Pos, replace: bool) Error!ast.FnDecl {
    const name = try self.ownName(.func, try self.expectIdent());
    _ = try self.expect(.lparen);
    var params = std.array_list.Managed(ast.FnParam).init(self.arena);
    if (!self.at(.rparen)) {
        try params.append(try self.parseFnParam());
        while (self.eat(.comma)) try params.append(try self.parseFnParam());
    }
    _ = try self.expect(.rparen);
    var seen_default = false;
    for (params.items, 0..) |p, i| {
        for (params.items[0..i]) |q| if (std.mem.eql(u8, q.name, p.name))
            return self.fail(p.pos orelse pos, "`{s}`: parameter `{s}` is declared twice", .{ name, p.name });
        if (p.default != null) {
            seen_default = true;
        } else if (seen_default) {
            return self.fail(p.pos orelse pos, "`{s}`: parameter `{s}` without DEFAULT follows one with DEFAULT", .{ name, p.name });
        }
    }
    if (self.eatKw("returns")) {
        try self.expectKw("table");
        if (table_builtins.lookup(name) != null)
            return self.fail(pos, "`{s}` is a built-in table function and cannot be redefined", .{name});
        try self.expectKw("as");
        if (!self.isKw("select") and !self.isKw("with"))
            return self.fail(self.curPos(), "`{s}`: a table function's body is a query — SELECT ... or WITH ...", .{name});
        const body = try self.checkTableBody();
        const fd = ast.FnDecl{ .name = name, .params = try params.toOwnedSlice(), .body = .{ .table = body.toks }, .replace = replace, .pos = pos, .table_check = body.check };
        try self.table_fns.append(fd);
        return fd;
    }
    try self.expectKw("as");

    if (self.eatKw("begin")) {
        var body = std.array_list.Managed(ast.Stmt).init(self.arena);
        while (!self.at(.eof) and !self.isKw("end")) {
            try self.parseStatement(&body);
        }
        try self.expectKw("end");
        _ = self.eat(.semi);
        if (body.items.len == 0)
            return self.fail(pos, "`{s}`: statement function body is empty", .{name});
        return .{ .name = name, .params = try params.toOwnedSlice(), .body = .{ .stmts = try body.toOwnedSlice() }, .replace = replace, .pos = pos };
    }

    if (atStmtStart(self))
        return self.fail(self.curPos(), "`{s}`: a body of statements is written `AS BEGIN ... END;`", .{name});
    const body = try self.parseExpr();
    try self.endStmt();
    return .{ .name = name, .params = try params.toOwnedSlice(), .body = .{ .expr = body }, .replace = replace, .pos = pos };
}

/// `CREATE [OR REPLACE] VIEW name AS <query>;`: a table function of no parameters,
/// read `FROM name` as well as `FROM name()`, its query inlined where it is read, as a
/// CTE's is, so a filter or the columns a read takes still reach the source. A
/// `materialized` one, `CREATE MATERIALIZED VIEW name REFRESH EVERY 1 MINUTE AS SELECT *
/// FROM '<path>';`, is read the same way, its source from the store's copy where there is
/// one (`store/copies.zig`).
pub fn parseView(self: *Parser, pos: Pos, replace: bool, materialized: bool) Error!ast.FnDecl {
    const name = try self.ownName(.func, try self.expectIdent());
    if (table_builtins.lookup(name) != null)
        return self.fail(pos, "`{s}` is a built-in table function and cannot name a view", .{name});
    if (self.at(.lparen))
        return self.fail(self.curPos(), "a view's columns are named in its query: `CREATE VIEW {s} AS SELECT x AS a, ...`; one with parameters is a table function, `CREATE FUNCTION {s}(...) RETURNS TABLE AS SELECT ...`", .{ name, name });
    const every: ?u64 = if (materialized) try parseEvery(self, name) else null;
    try self.expectKw("as");
    if (!self.atQuery())
        return self.fail(self.curPos(), "`{s}`: a view's body is a query — SELECT ..., WITH ... or VALUES ...", .{name});
    const at = self.curPos();
    const body = try self.checkTableBody();
    const fd = ast.FnDecl{
        .name = name,
        .params = &.{},
        .body = .{ .table = body.toks },
        .replace = replace,
        .pos = pos,
        .table_check = body.check,
        .view = true,
        .copied = if (every) |ms| .{ .path = copiedPath(body.check) orelse return self.fail(at, "`{s}`: a materialized view copies one file or folder of an object store as it is, `AS SELECT * FROM 's3://bucket/folder/'`; put columns, filters and joins in a view that reads it", .{name}), .every_ms = ms } else null,
    };
    try self.table_fns.append(fd);
    return fd;
}

/// `REFRESH EVERY <n> SECOND|MINUTE|HOUR|DAY[S]`, in milliseconds.
fn parseEvery(self: *Parser, name: []const u8) Error!u64 {
    const units = [_]struct { []const u8, u64 }{ .{ "second", std.time.ms_per_s }, .{ "minute", std.time.ms_per_min }, .{ "hour", std.time.ms_per_hour }, .{ "day", std.time.ms_per_day } };
    const pos = self.curPos();
    if (self.eatKw("refresh") and self.eatKw("every") and self.at(.int)) {
        const n = std.fmt.parseInt(u32, self.advance().text, 10) catch 0;
        for (units) |u| if (self.eatKw(u[0]) or self.eatKw(try std.mem.concat(self.arena, u8, &.{ u[0], "s" })))
            if (n > 0) return n * u[1];
    }
    return self.fail(pos, "`{s}`: a materialized view says how often its copy is refreshed, a whole number of seconds, minutes, hours or days: `CREATE MATERIALIZED VIEW {s} REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://bucket/folder/'`", .{ name, name });
}

/// The object store path a view's body reads whole, every column under its own name;
/// null for any other query.
fn copiedPath(check: ast.TableCheck) ?[]const u8 {
    if (check.bindings.len > 0) return null;
    for (check.pipeline.stages, 0..) |st, i| switch (st.node) {
        .read => |r| if (i > 0 or r.where.len > 0 or r.form != .path) return null,
        .select => |items| if (i != 1 or items.len != 1 or items[0] != .star) return null,
        else => return null,
    };
    const stages = check.pipeline.stages;
    if (stages.len == 0 or stages[0].node != .read) return null;
    const path = stages[0].node.read.form.path;
    const known = std.ascii.startsWithIgnoreCase(path, "s3://") or std.ascii.startsWithIgnoreCase(path, "az://");
    return if (known and std.mem.indexOfAny(u8, path, "*?[$") == null and std.mem.indexOf(u8, path, "::") == null) path else null;
}

/// `REFRESH MATERIALIZED VIEW a[, b ...];`: the views as they are declared here.
pub fn parseRefresh(self: *Parser) Error!ast.Refresh {
    const pos = self.curPos();
    try self.expectKw("refresh");
    try self.expectKw("materialized");
    try self.expectKw("view");
    var views = std.array_list.Managed(@typeInfo(@FieldType(ast.Refresh, "views")).pointer.child).init(self.arena);
    while (true) {
        const at = self.curPos();
        const written = try self.expectIdent();
        const npos = self.prevPos();
        const name = if (self.scopes.len == 0) written else if (self.libOf(written, npos.file)) |lib| blk: {
            _ = try self.expect(.dot);
            break :blk try self.libName(lib, .func, try self.expectIdent(), npos);
        } else try self.scopedFn(written, npos);
        const fd = self.findView(name) orelse return self.fail(at, "unknown view `{s}` — declare it with CREATE MATERIALIZED VIEW {s} REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://bucket/folder/'", .{ written, written });
        const copied = fd.copied orelse return self.fail(at, "`{s}` is a plain view, which holds nothing to refresh; declare it CREATE MATERIALIZED VIEW to keep a copy of its source", .{written});
        try views.append(.{ .name = written, .copied = copied });
        if (!self.eat(.comma)) break;
    }
    try self.endStmt();
    var declared = std.array_list.Managed([]const u8).init(self.arena);
    for (self.table_fns.items) |fd| {
        const now = self.findView(fd.name) orelse continue;
        if (now.copied) |c| try declared.append(c.path);
    }
    return .{ .views = views.items, .declared = declared.items, .pos = pos };
}

/// Whether the body after `AS` starts as only a statement does, so a body missing
/// its `BEGIN` is named for it rather than read as an expression.
fn atStmtStart(self: *Parser) bool {
    for ([_][]const u8{ "load", "for", "call", "print", "throw", "select", "with", "explain" }) |kw|
        if (self.isKw(kw)) return true;
    if (self.isKw("insert") and self.peekKw("into")) return true;
    if (self.isKw("delete") and self.peekKw("from")) return true;
    return self.isKw("update") and (self.peekTag() == .string or self.peekTag() == .ident);
}

pub fn parseFnParam(self: *Parser) Error!ast.FnParam {
    const pos = self.curPos();
    const name = try self.expectIdent();
    var ty: ?types.Type = null;
    if (!self.at(.comma) and !self.at(.rparen) and !self.isKw("default"))
        ty = try self.parseTypeName();
    var default: ?*ast.Expr = null;
    if (self.eatKw("default")) default = try self.parseExpr();
    return .{ .name = name, .ty = ty, .default = default, .pos = pos };
}

pub fn parseCallStmt(self: *Parser) Error!ast.CallStmt {
    const pos = self.curPos();
    try self.expectKw("call");
    const written = try self.expectIdent();
    const npos = self.prevPos();
    const name = if (self.scopes.len == 0) written else if (self.libOf(written, npos.file)) |lib| blk: {
        _ = try self.expect(.dot);
        break :blk try self.libName(lib, .func, try self.expectIdent(), npos);
    } else try self.scopedFn(written, npos);
    _ = try self.expect(.lparen);
    var args = std.array_list.Managed(*ast.Expr).init(self.arena);
    if (!self.at(.rparen)) {
        try args.append(try self.parseExpr());
        while (self.eat(.comma)) try args.append(try self.parseExpr());
    }
    _ = try self.expect(.rparen);
    try self.endStmt();
    if (self.scopes.len > 0 and std.ascii.eqlIgnoreCase(name, "execute_on") and args.items.len > 0 and args.items[0].* == .str_lit) {
        const conn = args.items[0].str_lit;
        const internal = if (std.mem.indexOfScalar(u8, conn, '.')) |dot| (if (self.libOf(conn[0..dot], npos.file)) |lib| try self.libName(lib, .conn, conn[dot + 1 ..], npos) else null) else self.resolveName(.conn, conn, npos.file);
        if (internal) |n| args.items[0] = try self.mk(.{ .str_lit = n }) else try self.refuseHidden(.conn, conn, npos.file, npos);
    }
    return .{ .name = name, .args = try args.toOwnedSlice(), .pos = pos };
}

/// `THROW <message> [WHEN <condition>];`, `WHEN` read greedily to end the message.
pub fn parseThrowStmt(self: *Parser) Error!ast.Throw {
    const pos = self.curPos();
    try self.expectKw("throw");
    const message = try self.parseExpr();
    const when: ?*ast.Expr = if (self.eatKw("when")) try self.parseExpr() else null;
    try self.endStmt();
    return .{ .message = message, .when = when, .pos = pos };
}

pub fn parseParam(self: *Parser) Error!ast.Param {
    const pos = self.curPos();
    try self.expectKw("param");
    const name = try self.ownName(.variable, try self.expectIdent());
    var is_json = false;
    var ty = types.Type.init(.string);
    if (self.isKw("json")) {
        _ = self.advance();
        is_json = true;
    } else {
        ty = try self.parseTypeName();
    }
    var default: ?*ast.Expr = null;
    if (self.eatKw("default")) default = try self.parseExpr();
    try self.endStmt();
    return .{ .name = name, .ty = ty, .default = default, .pos = pos, .is_json = is_json };
}

pub const TypeName = struct { n: []const u8, k: types.TypeKind };

/// The type names that take no arguments, each with the kind it names.
pub const simple_types = [_]TypeName{
    .{ .n = "bool", .k = .bool },          .{ .n = "boolean", .k = .bool },
    .{ .n = "int", .k = .int },            .{ .n = "integer", .k = .int },
    .{ .n = "bigint", .k = .int },         .{ .n = "smallint", .k = .int },
    .{ .n = "tinyint", .k = .int },        .{ .n = "float", .k = .float },
    .{ .n = "real", .k = .float },         .{ .n = "double", .k = .float },
    .{ .n = "string", .k = .string },      .{ .n = "text", .k = .string },
    .{ .n = "bytes", .k = .bytes },        .{ .n = "binary", .k = .bytes },
    .{ .n = "varbinary", .k = .bytes },    .{ .n = "date", .k = .date },
    .{ .n = "time", .k = .time },          .{ .n = "timestamp", .k = .timestamp },
    .{ .n = "datetime", .k = .timestamp },
};

/// Text types that may carry a length, which is read and dropped: `varchar(20)`.
pub const sized_text_types = [_][]const u8{ "varchar", "char", "nvarchar" };

/// `decimal` and its alias, with an optional `(precision[, scale])`.
pub const decimal_types = [_][]const u8{ "decimal", "numeric" };

fn inNoCase(names: []const []const u8, n: []const u8) bool {
    for (names) |x| if (eqlNoCase(x, n)) return true;
    return false;
}

pub fn parseTypeName(self: *Parser) Error!types.Type {
    const pos = self.curPos();
    const name = try self.expectIdent();
    for (simple_types) |m| {
        if (eqlNoCase(name, m.n)) {
            if (eqlNoCase(name, "double")) _ = self.eatKw("precision");
            return types.Type.init(m.k);
        }
    }
    if (inNoCase(&sized_text_types, name)) {
        if (self.eat(.lparen)) {
            _ = try self.expect(.int);
            _ = try self.expect(.rparen);
        }
        return types.Type.init(.string);
    }
    if (inNoCase(&decimal_types, name)) {
        var p: u8 = 38;
        var s: u8 = 0;
        if (self.eat(.lparen)) {
            p = try self.expectU8();
            if (self.eat(.comma)) s = try self.expectU8();
            _ = try self.expect(.rparen);
            if (p < 1 or p > 38) return self.fail(pos, "DECIMAL precision must be 1 to 38, got {d}", .{p});
            if (s > p) return self.fail(pos, "DECIMAL scale {d} is larger than its precision {d}", .{ s, p });
        }
        return types.Type.decimal(p, s);
    }
    if (eqlNoCase(name, "list")) {
        _ = try self.expect(.lparen);
        const elem = try self.arena.create(types.Type);
        elem.* = try parseInnerType(self);
        _ = try self.expect(.rparen);
        return .{ .kind = .array, .elem = elem };
    }
    if (eqlNoCase(name, "map")) {
        _ = try self.expect(.lparen);
        const kpos = self.curPos();
        const k = try self.parseTypeName();
        if (k.isNested()) return self.fail(kpos, "a MAP key must be a scalar type, got {s}", .{try k.name(self.arena)});
        _ = try self.expect(.comma);
        const v = try parseInnerType(self);
        _ = try self.expect(.rparen);
        const kv = try self.arena.dupe(types.Type.Field, &.{ .{ .name = "key", .ty = k }, .{ .name = "value", .ty = v } });
        return .{ .kind = .map, .fields = kv };
    }
    if (eqlNoCase(name, "struct")) {
        _ = try self.expect(.lparen);
        var fields = std.array_list.Managed(types.Type.Field).init(self.arena);
        while (true) {
            const fpos = self.curPos();
            const fname = try self.expectIdent();
            for (fields.items) |f| if (std.mem.eql(u8, f.name, fname)) return self.fail(fpos, "STRUCT field `{s}` is named twice", .{fname});
            try fields.append(.{ .name = fname, .ty = try parseInnerType(self) });
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
        return .{ .kind = .@"struct", .fields = fields.items };
    }
    return self.fail(pos, "unknown type `{s}`", .{name});
}

/// A nested type's element, value or field type: nullable unless `NOT NULL`
/// follows it, as SQL columns are.
fn parseInnerType(self: *Parser) Error!types.Type {
    const t = try self.parseTypeName();
    if (self.isKw("not") and self.peekKw("null")) {
        _ = self.advance();
        _ = self.advance();
        return t;
    }
    return t.asNullable();
}

pub fn expectU8(self: *Parser) Error!u8 {
    const t = try self.expect(.int);
    return std.fmt.parseInt(u8, t.text, 10) catch
        self.fail(.{ .line = t.line, .col = t.col }, "number out of range: {s}", .{t.text});
}
