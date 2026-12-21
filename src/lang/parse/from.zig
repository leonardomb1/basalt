//! FROM sources: paths, connections' tables and queries, HTTP calls,
//! buffers, `EACH TABLE OF`, table builtins (RANGE, LINES, FIXED, SPLIT, CHUNKS),
//! and the read clauses (PAGINATE, RETRY, BODY).

const Parser = @import("../sql_parser.zig").Parser;
const AliasSet = @import("../sql_parser.zig").AliasSet;
const Error = @import("../sql_parser.zig").Error;
const Pos = @import("../sql_parser.zig").Pos;
const ast = @import("../ast.zig");
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const hasLiteralExt = @import("../sql_parser.zig").hasLiteralExt;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const table_builtins = @import("../table_builtins.zig");
const scope = @import("../scope.zig");

/// A FROM source: a path, `IDENTIFIER(<expr>)`, HTTP('url'), a CTE, or a
/// connection's table or QUERY. Registers the alias.
pub fn parseFromSource(self: *Parser, aliases: *AliasSet, read_hints: *std.array_list.Managed(ast.Hint)) Error!ast.Stage.Node {
    var node: ast.Stage.Node = undefined;
    var own: []const u8 = "";
    if (self.at(.lparen)) {
        const d = try self.parseDerivedTable();
        if (d.alias) |a| try self.claimAlias(aliases, a, d.alias_pos, .left);
        return .{ .ref = d.binding };
    } else if (self.at(.string)) {
        node = .{ .read = .{ .connector = "csv", .form = .{ .path = self.advance().text } } };
        own = pathStem(node.read.form.path);
    } else if (self.isKw("identifier") and self.peekTag() == .lparen) {
        const pos = self.curPos();
        _ = self.advance();
        _ = try self.expect(.lparen);
        const e = try self.parseExpr();
        _ = try self.expect(.rparen);
        const tmpl = try self.exprToTemplate(e);
        if (!hasLiteralExt(tmpl)) self.ext_pending = pos;
        node = .{ .read = .{ .connector = "csv", .form = .{ .path = tmpl } } };
    } else if (self.isKw("http") and self.peekTag() == .lparen) {
        _ = self.advance();
        _ = try self.expect(.lparen);
        const url = try self.exprToTemplate(try self.parseExpr());
        _ = try self.expect(.rparen);
        node = .{ .read = .{ .connector = "http", .form = .{ .path = url } } };
    } else if (self.isKw("stdin") and self.peekTag() != .dot) {
        _ = self.advance();
        node = .{ .read = .{ .connector = "stdin", .form = .unit } };
        own = "stdin";
    } else if (self.isKw("each")) {
        return self.parseEachTableOf(read_hints);
    } else if (self.at(.ident) and self.peekTag() == .lparen and table_builtins.lookup(self.cur().text) != null) {
        node = .{ .read = try parseTableBuiltin(self) };
    } else {
        const pos = self.curPos();
        var head = try self.expectIdent();
        var shown = head;
        if (self.scopes.len > 0) {
            if (self.at(.lparen)) {
                head = try self.scopedFn(head, pos);
            } else if (self.at(.dot)) {
                if (self.libOf(head, pos.file)) |lib| {
                    if (self.peekTag() == .ident or self.peekTag() == .qident) {
                        const calls = self.i + 2 < self.toks.len and self.toks[self.i + 2].tag == .lparen;
                        _ = self.advance();
                        const second = self.advance();
                        head = try self.libName(lib, if (calls or libView(lib, second.text)) .func else .conn, second.text, pos);
                        shown = second.text;
                    }
                } else if (self.resolveName(.conn, head, pos.file)) |n| {
                    head = n;
                } else try self.refuseHidden(.conn, head, pos.file, pos);
            } else if (!self.isLet(head)) {
                if (self.resolveName(.func, head, pos.file)) |n| {
                    if (self.findView(n) != null) head = n;
                } else try self.refuseHidden(.func, head, pos.file, pos);
            }
        }
        if (self.at(.lparen)) {
            const bname = (try self.callTableFn(head, pos, .from)).binding;
            if (!try claimFromAlias(self, aliases)) try self.claimAlias(aliases, head, pos, .left);
            return .{ .ref = bname };
        }
        if (self.tvf) |f| if (f.cte(head)) |bname| {
            if (!try claimFromAlias(self, aliases)) aliases.implicit = head;
            return .{ .ref = bname };
        };
        const http = if (self.connType(head)) |k| std.mem.eql(u8, k, "http") else false;
        if (self.at(.dot) and http) {
            _ = self.advance();
            if (self.isHttpVerb()) {
                node = .{ .read = try self.parseHttpCall(head, read_hints) };
            } else if (self.at(.string)) {
                node = .{ .read = .{ .connector = head, .form = .{ .path = self.advance().text } } };
            } else {
                const npos = self.curPos();
                const name = try self.expectIdent();
                return self.fail(npos, "`{s}.{s}`: an http connection has no tables — read {s}.GET('/...'), or name the endpoint as a function: CREATE FUNCTION {s}() RETURNS TABLE AS SELECT * FROM {s}.GET('/...'), read FROM {s}()", .{ head, name, head, name, head, name });
            }
        } else if (self.at(.dot)) {
            _ = self.advance();
            if (self.isKw("query") and self.peekTag() == .lparen) {
                _ = self.advance();
                _ = try self.expect(.lparen);
                const q = try self.expect(.string);
                _ = try self.expect(.rparen);
                node = .{ .read = .{ .connector = head, .form = .{ .query = q.text } } };
            } else if (self.at(.string)) {
                node = .{ .read = .{ .connector = head, .form = .{ .path = self.advance().text } } };
            } else {
                var parts = std.array_list.Managed([]const u8).init(self.arena);
                try parts.append(try self.parseNameSegment());
                while (self.at(.dot) and (self.peekTag() == .ident or self.peekTag() == .qident)) {
                    _ = self.advance();
                    try parts.append(try self.parseNameSegment());
                }
                const kind = self.connType(head);
                const iceberg = if (kind) |k| std.ascii.eqlIgnoreCase(k, "iceberg") else false;
                const unity = if (kind) |k| std.ascii.eqlIgnoreCase(k, "unity") else false;
                if (iceberg) {
                    if (parts.items.len < 2) return self.fail(pos, "`{s}.{s}`: an Iceberg catalog's table is read as `{s}.namespace.table`", .{ head, parts.items[0], head });
                    node = .{ .read = .{ .connector = "csv", .form = .{ .path = try icebergPath(self, head, parts.items, pos) } } };
                    own = parts.items[parts.items.len - 1];
                } else if (unity) {
                    if (parts.items.len < 2 or parts.items.len > 3) return self.fail(pos, "`{s}`: a Unity Catalog table is read as `{s}.catalog.schema.table`", .{ head, head });
                    node = .{ .read = .{ .connector = "csv", .form = .{ .path = try catalogPath(self, "unity://", head, parts.items, pos) } } };
                    own = parts.items[parts.items.len - 1];
                } else {
                    node = .{ .read = .{ .connector = head, .form = .{ .table = .{ .parts = try parts.toOwnedSlice() } } } };
                    own = node.read.form.table.last();
                }
            }
        } else if (self.isLet(head)) {
            node = .{ .ref = head };
            own = head;
        } else if (self.findView(head)) |fd| {
            const bname = (try self.readView(fd, pos)).binding;
            if (!try claimFromAlias(self, aliases)) try self.claimAlias(aliases, shown, pos, .left);
            return .{ .ref = bname };
        } else if (self.laterTableLet(head, self.i)) |at| {
            return self.fail(pos, "unknown source `{s}`: table LET `{s}` is declared later, at line {d}, column {d}, and only the statements after it read it", .{ head, head, at.line, at.col });
        } else {
            return self.fail(pos, "unknown source `{s}`: not a CTE, view, connection, or path", .{head});
        }
    }
    if (!try claimFromAlias(self, aliases)) aliases.implicit = own;
    return node;
}

/// Whether library `lib` declares a view `name`, which `alias.name` then reads, as it
/// would a connection's table were `name` a connection.
fn libView(lib: *const scope.Lib, name: []const u8) bool {
    for (lib.names) |n| if (n.kind == .func and n.view and eqlNoCase(n.name, name)) return true;
    return false;
}

/// `name(args)` for a table builtin: its arguments, as many as the entry takes.
fn parseTableBuiltin(self: *Parser) Error!ast.Read {
    const b = table_builtins.lookup(self.advance().text).?;
    _ = try self.expect(.lparen);
    var args = std.array_list.Managed(*ast.Expr).init(self.arena);
    if (b.min_args > 0 or !self.at(.rparen)) {
        try args.append(try self.parseExpr());
        while (args.items.len < b.args.len and (args.items.len < b.min_args or self.at(.comma))) {
            _ = try self.expect(.comma);
            try args.append(try self.parseExpr());
        }
    }
    _ = try self.expect(.rparen);
    return .{ .connector = b.name, .form = .{ .builtin = .{ .name = b.name, .args = try args.toOwnedSlice() } } };
}

/// `[AS] alias` after a FROM source, claimed for the FROM table; false when none follows.
fn claimFromAlias(self: *Parser, aliases: *AliasSet) Error!bool {
    self.eatAliasAs();
    if (!self.atAlias()) return false;
    try self.claimAlias(aliases, self.advance().text, self.prevPos(), .left);
    return true;
}

/// A path's file name up to its first dot (`l` of `'dir/l.csv'`), the name SQL lets
/// an unaliased file go by; none for a templated one.
fn pathStem(path: []const u8) []const u8 {
    if (std.mem.indexOf(u8, path, "${") != null) return "";
    const base = path[if (std.mem.lastIndexOfAny(u8, path, "/\\")) |i| i + 1 else 0..];
    return base[0 .. std.mem.indexOfScalar(u8, base, '.') orelse base.len];
}

/// A discovery sub-query: a full SELECT pipeline with no write, run in-engine. Its CTEs
/// and derived tables become bindings ahead of the statement that discovers through it.
pub fn parseSubQuery(self: *Parser, pos: Pos) Error!ast.Pipeline {
    var hoisted = std.array_list.Managed(ast.Stmt).init(self.arena);
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    try self.parseQuery(&hoisted, &stages);
    try self.pending_bindings.appendSlice(hoisted.items);
    return .{ .stages = try stages.toOwnedSlice(), .pos = pos };
}

/// `EACH TABLE OF (SELECT ... | conn.QUERY(...) | $param.path IN conn | 'file' IN conn)
/// [AS (name, tag)]`: one branch per row, on the discovery query's connection
/// unless `IN conn` says otherwise. A string is a file whose rows name the tables,
/// as it is in `FOR EACH ROW OF ('file')` and `FROM 'file'`.
pub fn parseEachTableOf(self: *Parser, hints: *std.array_list.Managed(ast.Hint)) Error!ast.Stage.Node {
    const pos = self.curPos();
    try self.expectKw("each");
    try self.expectKw("table");
    try self.expectKw("of");
    _ = try self.expect(.lparen);

    var u = ast.Union{ .pos = pos };
    if (self.at(.dollar_ident)) {
        const q = try self.parseDollarPath();
        const joined = try std.mem.join(self.arena, ".", q.parts);
        u.discover_json = try msgfmt.allocPrint(self.arena, "${{{s}}}", .{joined});
    } else if (self.at(.string)) {
        const spos = self.curPos();
        const stages = try self.arena.alloc(ast.Stage, 1);
        stages[0] = .{ .node = .{ .read = .{ .connector = "csv", .form = .{ .path = self.advance().text } } }, .pos = spos };
        u.discover_pipeline = .{ .stages = stages, .pos = spos };
    } else if (self.isKw("select")) {
        const pipe = try self.parseSubQuery(pos);
        u.discover_pipeline = pipe;
        if (pipe.stages.len > 0 and pipe.stages[0].node == .read) {
            const c = pipe.stages[0].node.read.connector;
            if (self.isConn(c)) u.discover_conn = c;
        }
    } else {
        const written = try self.expectIdent();
        const conn = (try self.connRef(written)) orelse
            return self.fail(pos, "unknown connection `{s}` in EACH TABLE OF", .{written});
        _ = try self.expect(.dot);
        try self.expectKw("query");
        _ = try self.expect(.lparen);
        const q = try self.expect(.string);
        _ = try self.expect(.rparen);
        u.discover_conn = conn;
        u.discover_query = q.text;
    }
    _ = try self.expect(.rparen);

    if (u.discover_json.len > 0 or (u.discover_pipeline != null and self.isKw("in"))) {
        try self.expectKw("in");
        const written = try self.expectIdent();
        const conn = (try self.connRef(written)) orelse
            return self.fail(pos, "unknown connection `{s}` in EACH TABLE OF ... IN", .{written});
        u.discover_conn = conn;
    }
    if (u.discover_pipeline != null and u.discover_conn.len == 0)
        return self.fail(pos, "EACH TABLE OF (SELECT ...) or ('file'): add `IN <conn>` to say where the discovered tables live", .{});

    if (self.eatKw("as")) {
        _ = try self.expect(.lparen);
        _ = try self.expectIdent();
        if (self.eat(.comma)) {
            const tag_col = try self.expectIdent();
            try hints.append(.{ .key = "tag", .value = .{ .ident = tag_col }, .pos = pos });
        }
        _ = try self.expect(.rparen);
    }
    return .{ .union_ = u };
}

/// `PAGINATE BY page|offset|cursor (...)` -> HTTP hints. The mode goes in a `paginate`
/// hint: a bare flag once left pagination off and fetched one page.
pub fn parsePaginate(self: *Parser, hints: *std.array_list.Managed(ast.Hint)) Error!void {
    const pos = self.curPos();
    try self.expectKw("paginate");
    try self.expectKw("by");
    const mode = try self.expectIdent();
    const is_cursor = eqlNoCase(mode, "cursor");
    if (eqlNoCase(mode, "page") or eqlNoCase(mode, "offset") or is_cursor) {
        try hints.append(.{ .key = "paginate", .value = .{ .ident = mode }, .pos = pos });
    } else {
        return self.fail(pos, "PAGINATE BY expects page, offset, or cursor (got `{s}`)", .{mode});
    }
    if (self.eat(.lparen)) {
        while (!self.at(.rparen)) {
            const kpos = self.curPos();
            const key = try self.expectIdent();
            _ = try self.expect(.assign);
            const hint_key = if (eqlNoCase(key, "param"))
                (if (is_cursor) "cursor_param" else "page_param")
            else if (eqlNoCase(key, "size"))
                "page_size"
            else if (eqlNoCase(key, "total"))
                "total_field"
            else if (eqlNoCase(key, "total_rows"))
                "total_rows_field"
            else if (eqlNoCase(key, "field"))
                "cursor_field"
            else if (eqlNoCase(key, "start"))
                "start_page"
            else if (eqlNoCase(key, "max"))
                "max_pages"
            else
                key;
            try hints.append(.{ .key = hint_key, .value = try self.parseOptionValue(), .pos = kpos });
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
    }
}

pub fn parseRetry(self: *Parser, hints: *std.array_list.Managed(ast.Hint)) Error!void {
    const pos = self.curPos();
    try self.expectKw("retry");
    const n = try self.expect(.int);
    const v = std.fmt.parseInt(i64, n.text, 10) catch
        return self.fail(pos, "bad RETRY count `{s}`", .{n.text});
    try hints.append(.{ .key = "retries", .value = .{ .int = v }, .pos = pos });
    if (self.eatKw("on")) {
        _ = try self.expect(.lparen);
        var codes = std.array_list.Managed(u8).init(self.arena);
        while (true) {
            const t = try self.expect(.int);
            if (codes.items.len > 0) try codes.append(',');
            try codes.appendSlice(t.text);
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
        try hints.append(.{ .key = "retry_statuses", .value = .{ .str = try codes.toOwnedSlice() }, .pos = pos });
    }
}

/// A read of Iceberg catalog `conn`'s table `parts` (its namespace's levels, then
/// its name) as the path a lake table read resolves through the catalog:
/// `iceberg://conn/ns/…/table/`, the connection by the name the program knows it as.
pub fn icebergPath(self: *Parser, conn: []const u8, parts: []const []const u8, pos: ast.Pos) Error![]const u8 {
    return catalogPath(self, "iceberg://", conn, parts, pos);
}

/// A catalog table's path: `scheme` (`iceberg://`, `unity://`), the connection, then
/// the name's parts, each a segment.
pub fn catalogPath(self: *Parser, scheme: []const u8, conn: []const u8, parts: []const []const u8, pos: ast.Pos) Error![]const u8 {
    const name = self.resolveName(.conn, conn, pos.file) orelse conn;
    var out = std.array_list.Managed(u8).init(self.arena);
    try out.appendSlice(scheme);
    try out.appendSlice(name);
    for (parts) |p| {
        if (std.mem.indexOfScalar(u8, p, '/') != null) return self.fail(pos, "catalog table name `{s}` holds a `/`, which basalt does not read", .{p});
        try out.append('/');
        try out.appendSlice(p);
    }
    try out.append('/');
    return out.items;
}
