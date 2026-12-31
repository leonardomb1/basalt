//! A query: LOAD INTO's target and mode, WITH, the select core, and the unions and
//! set operations that combine cores.

const Parser = @import("../sql_parser.zig").Parser;
const AliasSet = @import("../sql_parser.zig").AliasSet;
const BranchInfo = Parser.BranchInfo;
const Core = Parser.Core;
const Error = @import("../sql_parser.zig").Error;
const ExprAlias = Parser.ExprAlias;
const LateralKey = Parser.LateralKey;
const perRowHint = @import("tablefn.zig").perRowHint;
const Pos = @import("../sql_parser.zig").Pos;
const Token = @import("../sql_parser.zig").Token;
const SetOpTok = Parser.SetOpTok;
const Reuse = @import("reuse.zig").Reuse;
const Window = @import("window.zig");
const Correlate = @import("correlate.zig");
const StarKey = @import("starkey.zig");
const Comma = @import("comma.zig");
const join_words = Comma.join_words;
const aggregates = @import("../aggregates.zig");
const aggOrderDiffers = @import("../sql_parser.zig").aggOrderDiffers;
const ast = @import("../ast.zig");
const containsAgg = Parser.containsAgg;
const hasFieldOf = @import("rewrite.zig").hasFieldOf;
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const hasLiteralExt = @import("../sql_parser.zig").hasLiteralExt;
const isGroupKey = @import("../sql_parser.zig").isGroupKey;
const itemLabel = @import("../sql_parser.zig").itemLabel;
const outName = @import("../sql_parser.zig").outName;
const itemPos = @import("../sql_parser.zig").itemPos;
const keepOutputs = @import("../sql_parser.zig").keepOutputs;
const nameApart = @import("../sql_parser.zig").nameApart;
const ownsStrippedKey = @import("../sql_parser.zig").ownsStrippedKey;
const keyHome = @import("../sql_parser.zig").keyHome;
const max_query_depth = Parser.max_query_depth;
const qualHasPrefix = @import("../sql_parser.zig").qualHasPrefix;
const sidesOf = @import("rewrite.zig").sidesOf;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const decimal = @import("../../base/decimal.zig");
const stripPrefix = @import("../sql_parser.zig").stripPrefix;
const stripQual = @import("../sql_parser.zig").stripQual;

/// A computed file target (`IDENTIFIER(...)`) must spell its extension literally: it
/// picks the writer and the legal dispositions at plan time, before any row is read.
pub fn parseLoadInto(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    try self.expectKw("load");
    try self.expectKw("into");

    var write = try self.parseWriteTarget(pos, "LOAD INTO");
    var change_items: ?[]const ast.SelectItem = null;
    if (self.eatKw("using")) try self.parseLoadUsing(&write, &change_items);

    var whints = std.array_list.Managed(ast.Hint).init(self.arena);
    while (true) {
        if (write.form == null and self.eatKw("using")) {
            try self.parseLoadUsing(&write, &change_items);
        } else if (self.eatKw("append")) {
            write.mode = .append;
        } else if (self.eatKw("replace")) {
            write.mode = .overwrite;
        } else if (self.eatKw("upsert")) {
            var keys = std.array_list.Managed([]const u8).init(self.arena);
            if (self.eatKw("on")) {
                _ = try self.expect(.lparen);
                try keys.append(try self.parseTargetSegment());
                while (self.eat(.comma)) try keys.append(try self.parseTargetSegment());
                _ = try self.expect(.rparen);
            }
            var partial: ?[]const []const u8 = null;
            if (self.eatKw("partial")) {
                if (!self.eatKw("columns")) try self.expectKw("cols");
                _ = try self.expect(.lparen);
                var cols = std.array_list.Managed([]const u8).init(self.arena);
                try cols.append(try self.expectColName());
                while (self.eat(.comma)) try cols.append(try self.expectColName());
                _ = try self.expect(.rparen);
                partial = try cols.toOwnedSlice();
            }
            write.mode = .{ .upsert = .{ .keys = try keys.toOwnedSlice(), .partial = partial } };
        } else if (self.eatKw("split")) {
            try self.expectKw("by");
            _ = try self.expect(.lparen);
            const cpos = self.curPos();
            var sp = ast.SplitBy{ .col = try self.expectColName(), .pos = cpos };
            _ = try self.expect(.rparen);
            if (self.eatKw("jobs")) {
                const jpos = self.curPos();
                const n = try self.expect(.int);
                const v = std.fmt.parseInt(usize, n.text, 10) catch 0;
                if (v == 0) return self.fail(jpos, "`JOBS` takes a positive lane count, not `{s}`", .{n.text});
                sp.jobs = v;
            }
            write.split = sp;
        } else if (self.isKw("with") and self.peekTag() == .lparen) {
            _ = self.advance();
            try self.parseWithHints(&whints);
        } else break;
    }

    try self.expectKw("as");
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    self.top_names = .load;
    const feed_was = self.change_feed;
    self.change_feed = write.changes != null;
    defer self.change_feed = feed_was;
    try self.parseQuery(out, &stages);
    if (change_items) |items| try self.changeStages(&stages, &write, items, pos);
    try stages.append(.{ .node = .{ .write = write }, .hints = try whints.toOwnedSlice(), .pos = pos });
    try self.endStmt();
    try out.append(.{ .output = .{ .stages = try stages.toOwnedSlice(), .pos = pos } });
}

/// `INSERT INTO target [(c1, c2, ...)] [WITH (options)] <query>`: the query's rows
/// added to a table that exists, whole or not at all, its columns matched by name; a
/// column list gives the query's columns those names, in order.
pub fn parseInsertInto(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    try self.expectKw("insert");
    try self.expectKw("into");
    var write = try self.parseWriteTarget(pos, "INSERT INTO");
    write.mode = .append;
    var cols = std.array_list.Managed([]const u8).init(self.arena);
    if (self.at(.lparen) and !self.peekKw("select") and !self.peekKw("with")) {
        _ = self.advance();
        try cols.append(try self.expectColName());
        while (self.eat(.comma)) try cols.append(try self.expectColName());
        _ = try self.expect(.rparen);
    }
    write.insert = .{ .columns = try cols.toOwnedSlice() };
    var whints = std.array_list.Managed(ast.Hint).init(self.arena);
    if (self.isKw("with") and self.peekTag() == .lparen) {
        _ = self.advance();
        try self.parseWithHints(&whints);
    }
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    self.top_names = .load;
    if (write.insert.?.columns.len == 0 and self.isKw("values"))
        return self.fail(self.curPos(), "INSERT ... VALUES names the columns it fills, `INSERT INTO {s} (a, b) VALUES (...)`: an INSERT matches the rows' columns to the table's by name", .{write.target});
    try self.parseQuery(out, &stages);
    try stages.append(.{ .node = .{ .write = write }, .hints = try whints.toOwnedSlice(), .pos = pos });
    try self.endStmt();
    try out.append(.{ .output = .{ .stages = try stages.toOwnedSlice(), .pos = pos } });
}

/// `DELETE FROM table [[AS] alias] [WHERE <condition>]`: read as the query `SELECT *
/// FROM table [alias] WHERE <condition>`, the rows it deletes, so its IN, EXISTS and
/// correlated subqueries lower as a SELECT's do; the write ending the pipeline names
/// the table, whose rows are then deleted rather than read.
pub fn parseDeleteFrom(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    const del = self.cur();
    const toks = try self.arena.alloc(@TypeOf(del), self.toks.len + 1);
    @memcpy(toks[0..self.i], self.toks[0..self.i]);
    toks[self.i] = del;
    toks[self.i].text = "select";
    toks[self.i + 1] = del;
    toks[self.i + 1].tag = .star;
    toks[self.i + 1].text = "*";
    @memcpy(toks[self.i + 2 ..], self.toks[self.i + 1 ..]);
    self.toks = toks;
    _ = self.advance();
    if (!self.peekKw("from")) return self.fail(pos, "`DELETE` is followed by `FROM table`", .{});
    self.i -= 1;
    if (self.query_depth >= max_query_depth)
        return self.fail(pos, "queries nest more than {d} levels deep", .{max_query_depth});
    self.query_depth += 1;
    defer self.query_depth -= 1;
    self.top_names = .load;
    const core = try self.parseSelectCore();
    if (self.pending_bindings.items.len > 0) {
        try out.appendSlice(self.pending_bindings.items);
        self.pending_bindings.clearRetainingCapacity();
    }
    if (core.group != null)
        return self.fail(pos, "`DELETE FROM` takes a table and a WHERE, not GROUP BY or HAVING", .{});
    const stages = core.stages;
    if (stages.len == 0 or stages[0].node != .read)
        return self.fail(pos, "`DELETE FROM` takes a table: `conn.schema.table` or a Delta or Iceberg table's folder", .{});
    const rd = stages[0].node.read;
    const target: []const u8 = switch (rd.form) {
        .table => |q| try std.mem.join(self.arena, ".", q.parts),
        .path => |p| p,
        else => return self.fail(pos, "`DELETE FROM` takes a table: `conn.schema.table` or a Delta or Iceberg table's folder", .{}),
    };
    const alias: []const u8 = if (core.aliases.n > 0) core.aliases.names[0] else "";
    const write = ast.Write{ .connector = rd.connector, .form = null, .target = target, .mode = .default, .delete = .{ .alias = alias } };
    var all = std.array_list.Managed(ast.Stage).init(self.arena);
    try all.appendSlice(stages);
    try all.append(.{ .node = .{ .write = write }, .pos = pos });
    try self.endStmt();
    try out.append(.{ .output = .{ .stages = try all.toOwnedSlice(), .pos = pos } });
}

/// `UPDATE <table> [alias] SET col = expr, ... [FROM <source> [alias]] [WHERE ...]`,
/// read as `SELECT * FROM <table> [alias] [JOIN <source> [alias] ON ...] [WHERE ...]`:
/// the rows to change, a write setting the columns. Under FROM the WHERE's
/// conjuncts join the source to the table, all but those holding a subquery, which
/// stay its WHERE; for an inner join the two say the same.
pub fn parseUpdate(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    const start = self.i;
    const upd = self.cur();
    var j = start + 1;
    var depth: usize = 0;
    const set_at = while (j < self.toks.len) : (j += 1) {
        const t = self.toks[j];
        switch (t.tag) {
            .lparen => depth += 1,
            .rparen => depth -|= 1,
            .semi, .eof => return self.fail(pos, "`UPDATE` takes `table SET column = value, ...`", .{}),
            .ident => if (depth == 0 and std.ascii.eqlIgnoreCase(t.text, "set")) break j,
            else => {},
        }
    } else return self.fail(pos, "`UPDATE` takes `table SET column = value, ...`", .{});
    if (set_at == start + 1) return self.fail(pos, "`UPDATE` takes `table SET column = value, ...`", .{});

    self.i = set_at + 1;
    var sets = std.array_list.Managed(ast.Update.Set).init(self.arena);
    while (true) {
        const cpos = self.curPos();
        var col = try self.expectIdent();
        if (self.eat(.dot)) col = try self.expectIdent();
        for (sets.items) |x| if (std.ascii.eqlIgnoreCase(x.column, col))
            return self.fail(cpos, "`UPDATE` sets column `{s}` twice", .{col});
        _ = try self.expect(.assign);
        try sets.append(.{ .column = col, .expr = try self.parseExpr(), .pos = cpos });
        if (!self.eat(.comma)) break;
    }

    var from_at: ?usize = null;
    var where_at: ?usize = null;
    var end = self.i;
    depth = 0;
    while (end < self.toks.len) : (end += 1) {
        const t = self.toks[end];
        switch (t.tag) {
            .lparen => depth += 1,
            .rparen => depth -|= 1,
            .semi, .eof => if (depth == 0) break,
            .ident => if (depth == 0) {
                if (from_at == null and where_at == null and end == self.i and std.ascii.eqlIgnoreCase(t.text, "from")) from_at = end;
                if (where_at == null and std.ascii.eqlIgnoreCase(t.text, "where")) where_at = end;
            },
            else => {},
        }
    }
    if (from_at == null and where_at == null and end != self.i)
        return self.fail(self.curPos(), "`UPDATE ... SET` is followed by `FROM`, `WHERE` or the statement's end, found {s}", .{self.curTag().describe()});
    if (from_at) |f| {
        const fp = ast.Pos{ .line = self.toks[f].line, .col = self.toks[f].col, .file = self.toks[f].file };
        if (where_at == null) return self.fail(fp, "`UPDATE ... FROM` matches the source's rows to the table's in a WHERE, `WHERE t.id = s.id`", .{});
        if (where_at.? == f + 1) return self.fail(fp, "`UPDATE ... FROM` names its source before the WHERE", .{});
    }

    var toks = std.array_list.Managed(@TypeOf(upd)).init(self.arena);
    try toks.appendSlice(self.toks[0..start]);
    try toks.append(tokenAs(upd, .ident, "select"));
    try toks.append(tokenAs(upd, .star, "*"));
    try toks.append(tokenAs(upd, .ident, "from"));
    try toks.appendSlice(self.toks[start + 1 .. set_at]);
    if (from_at) |f| {
        const wh = where_at.?;
        try toks.append(tokenAs(self.toks[f], .ident, "join"));
        try toks.appendSlice(self.toks[f + 1 .. wh]);
        var on = std.array_list.Managed(@TypeOf(upd)).init(self.arena);
        var rest = std.array_list.Managed(@TypeOf(upd)).init(self.arena);
        for (try conjuncts(self.arena, self.toks, wh + 1, end)) |c| {
            const part = self.toks[c[0]..c[1]];
            const sub = for (part) |t| {
                if (t.tag == .ident and std.ascii.eqlIgnoreCase(t.text, "select")) break true;
            } else false;
            const into = if (sub) &rest else &on;
            if (into.items.len > 0) try into.append(tokenAs(self.toks[wh], .ident, "and"));
            try into.append(tokenAs(self.toks[wh], .lparen, "("));
            try into.appendSlice(part);
            try into.append(tokenAs(self.toks[wh], .rparen, ")"));
        }
        if (on.items.len == 0)
            return self.fail(.{ .line = self.toks[wh].line, .col = self.toks[wh].col, .file = self.toks[wh].file }, "`UPDATE ... FROM` matches the source's rows to the table's in its WHERE, `WHERE t.id = s.id`, beside any subquery", .{});
        try toks.append(tokenAs(self.toks[wh], .ident, "on"));
        try toks.appendSlice(on.items);
        if (rest.items.len > 0) {
            try toks.append(tokenAs(self.toks[wh], .ident, "where"));
            try toks.appendSlice(rest.items);
        }
        try toks.appendSlice(self.toks[end..]);
    } else try toks.appendSlice(self.toks[self.i..]);
    self.toks = try toks.toOwnedSlice();
    self.i = start;

    if (self.query_depth >= max_query_depth)
        return self.fail(pos, "queries nest more than {d} levels deep", .{max_query_depth});
    self.query_depth += 1;
    defer self.query_depth -= 1;
    self.top_names = .load;
    const core = try self.parseSelectCore();
    if (self.pending_bindings.items.len > 0) {
        try out.appendSlice(self.pending_bindings.items);
        self.pending_bindings.clearRetainingCapacity();
    }
    if (core.group != null)
        return self.fail(pos, "`UPDATE` takes a table, SET, FROM and WHERE, not GROUP BY or HAVING", .{});
    const stages = core.stages;
    if (stages.len == 0 or stages[0].node != .read)
        return self.fail(pos, "`UPDATE` takes a table: `conn.schema.table` or a Delta or Iceberg table's folder", .{});
    const rd = stages[0].node.read;
    const target: []const u8 = switch (rd.form) {
        .table => |q| try std.mem.join(self.arena, ".", q.parts),
        .path => |p| p,
        else => return self.fail(pos, "`UPDATE` takes a table: `conn.schema.table` or a Delta or Iceberg table's folder", .{}),
    };
    const alias: []const u8 = if (core.aliases.n > 0) core.aliases.names[0] else "";
    const from: ?[]const u8 = if (from_at == null) null else if (core.aliases.n > 1) core.aliases.names[1] else "";
    const write = ast.Write{ .connector = rd.connector, .form = null, .target = target, .mode = .default, .update = .{ .alias = alias, .from = from, .sets = try sets.toOwnedSlice() } };
    var all = std.array_list.Managed(ast.Stage).init(self.arena);
    try all.appendSlice(stages);
    try all.append(.{ .node = .{ .write = write }, .pos = pos });
    try self.endStmt();
    try out.append(.{ .output = .{ .stages = try all.toOwnedSlice(), .pos = pos } });
}

/// The top-level conjuncts of `toks[from..to]` (a WHERE), as token ranges: split at
/// each `AND` outside parentheses, a CASE and a BETWEEN's own.
fn conjuncts(arena: std.mem.Allocator, toks: anytype, from: usize, to: usize) ![]const [2]usize {
    var out = std.array_list.Managed([2]usize).init(arena);
    var depth: usize = 0;
    var cases: usize = 0;
    var between = false;
    var start = from;
    var k = from;
    while (k < to) : (k += 1) {
        const t = toks[k];
        switch (t.tag) {
            .lparen => depth += 1,
            .rparen => depth -|= 1,
            .ident => if (depth == 0) {
                if (std.ascii.eqlIgnoreCase(t.text, "case")) cases += 1;
                if (std.ascii.eqlIgnoreCase(t.text, "end")) cases -|= 1;
                if (cases == 0 and std.ascii.eqlIgnoreCase(t.text, "between")) between = true;
                if (cases == 0 and std.ascii.eqlIgnoreCase(t.text, "and")) {
                    if (between) {
                        between = false;
                    } else {
                        try out.append(.{ start, k });
                        start = k + 1;
                    }
                }
            },
            else => {},
        }
    }
    try out.append(.{ start, to });
    return out.items;
}

/// A token made in place of `at`, at its position, for a statement read as another.
fn tokenAs(at: anytype, tag: @TypeOf(at.tag), text: []const u8) @TypeOf(at) {
    var t = at;
    t.tag = tag;
    t.text = text;
    return t;
}

/// A write's target, after `LOAD INTO` or `INSERT INTO` (`what`, for messages): a
/// quoted path, `IDENTIFIER(<expr>)` ending in a literal extension, or
/// `conn.[schema.]table`.
pub fn parseWriteTarget(self: *Parser, pos: ast.Pos, what: []const u8) Error!ast.Write {
    var write: ast.Write = undefined;
    if (self.at(.string)) {
        write = .{ .connector = "csv", .form = null, .target = self.advance().text, .mode = .default };
    } else if (self.isKw("identifier") and self.peekTag() == .lparen) {
        const ipos = self.curPos();
        _ = self.advance();
        _ = try self.expect(.lparen);
        const e = try self.parseExpr();
        _ = try self.expect(.rparen);
        const tmpl = try self.exprToTemplate(e);
        if (!hasLiteralExt(tmpl))
            return self.fail(ipos, "dynamic target needs a literal extension (end it with `|| '.csv'`, `|| '.parquet'`, …)", .{});
        write = .{ .connector = "csv", .form = null, .target = tmpl, .mode = .default };
    } else {
        const written = try self.expectIdent();
        const conn = (try self.connRef(written)) orelse
            return self.fail(pos, "unknown connection `{s}` in {s} (declare it with CREATE CONNECTION first)", .{ written, what });
        _ = try self.expect(.dot);
        var parts = std.array_list.Managed([]const u8).init(self.arena);
        try parts.append(try self.parseTargetSegment());
        while (self.eat(.dot)) try parts.append(try self.parseTargetSegment());
        const kind = self.connType(written);
        const iceberg = if (kind) |k| std.ascii.eqlIgnoreCase(k, "iceberg") else false;
        if (iceberg) {
            if (parts.items.len < 2) return self.fail(pos, "`{s}.{s}`: an Iceberg catalog's table is written as `{s}.namespace.table`", .{ written, parts.items[0], written });
            return .{ .connector = "csv", .form = null, .target = try @import("from.zig").icebergPath(self, written, parts.items, pos), .mode = .default };
        }
        if (kind) |k| if (std.ascii.eqlIgnoreCase(k, "unity")) {
            if (parts.items.len < 2 or parts.items.len > 3) return self.fail(pos, "`{s}`: a Unity Catalog table is written as `{s}.catalog.schema.table`", .{ written, written });
            return .{ .connector = "csv", .form = null, .target = try @import("from.zig").catalogPath(self, "unity://", written, parts.items, pos), .mode = .default };
        };
        const target = try std.mem.join(self.arena, ".", parts.items);
        write = .{ .connector = conn, .form = null, .target = target, .mode = .default };
    }
    return write;
}

/// `USING <name> [ ( key = expr, ... ) ]`, after `USING`. A load path takes no
/// arguments; `changes` takes `sequence_by`, `position` (both required),
/// `delete_when` and `name` (a string), which become the select stage `items`
/// that computes the hidden change columns ahead of the write.
pub fn parseLoadUsing(self: *Parser, write: *ast.Write, items: *?[]const ast.SelectItem) Error!void {
    const pos = self.curPos();
    const name = try self.expectIdent();
    write.form = name;
    if (!self.at(.lparen)) {
        if (std.mem.eql(u8, name, "changes")) return self.fail(pos, "`USING changes` takes its arguments: `USING changes (sequence_by = <col>, position = <col>[, delete_when = <condition>])`", .{});
        return;
    }
    if (!std.mem.eql(u8, name, "changes")) return self.fail(pos, "`USING {s}` takes no arguments; only `USING changes (...)` does", .{name});
    _ = self.advance();
    var seq: ?*ast.Expr = null;
    var del: ?*ast.Expr = null;
    var at: ?*ast.Expr = null;
    var reads = std.array_list.Managed(ast.QualName).init(self.arena);
    while (!self.at(.rparen)) {
        const kpos = self.curPos();
        const key = try self.expectIdent();
        _ = try self.expect(.assign);
        if (std.mem.eql(u8, key, "name"))
            return self.fail(kpos, "`USING changes` takes no `name`: the table keeps no position of its own, `$since` is the largest `position` among its rows", .{});
        const slot: *?*ast.Expr = if (std.mem.eql(u8, key, "sequence_by")) &seq else if (std.mem.eql(u8, key, "delete_when")) &del else if (std.mem.eql(u8, key, "position")) &at else return self.fail(kpos, "unknown `USING changes` argument `{s}` (it takes sequence_by, position and delete_when)", .{key});
        if (slot.* != null) return self.fail(kpos, "`USING changes` names `{s}` twice", .{key});
        slot.* = try self.parseExpr();
        try ast.fieldsOf(slot.*.?, &reads);
        if (!self.eat(.comma)) break;
    }
    _ = try self.expect(.rparen);
    const s = seq orelse return self.fail(pos, "`USING changes` needs `sequence_by`, which orders a key's changes", .{});
    const p = at orelse return self.fail(pos, "`USING changes` needs `position`, the column whose largest value in the table is where the next run reads from", .{});
    if (p.* != .field or p.field.parts.len != 1 or p.field.dollar)
        return self.fail(pos, "`position` in `USING changes` is a column, kept in the table so the next run reads past its largest value; name the expression in the SELECT (`..., <expr> AS lsn`) and give `position = lsn`", .{});
    const kept = p.field.parts[0];
    var drop = std.array_list.Managed([]const u8).init(self.arena);
    for (reads.items) |q| if (!q.dollar and q.parts.len == 1) if (!ast.nameIn(drop.items, q.parts[0]) and !std.mem.eql(u8, q.parts[0], kept)) try drop.append(q.parts[0]);
    write.changes = .{ .position = kept, .drop = try drop.toOwnedSlice(), .pos = pos };
    const false_lit = try self.mk(.{ .bool_lit = false });
    items.* = try self.arena.dupe(ast.SelectItem, &.{
        .star,
        .{ .computed = .{ .name = ast.Changes.seq_col, .expr = try self.changeNeed(s, "sequence_by", write.target) } },
        .{ .computed = .{ .name = ast.Changes.del_col, .expr = try self.changeNeed(del orelse false_lit, "delete_when", write.target) } },
        .{ .computed = .{ .name = ast.Changes.pos_col, .expr = try self.changeNeed(p, "position", write.target) } },
    });
}

/// The column `UNNEST` takes: `col`, or `t.col` qualified by its table's name or alias.
/// Whether an UNNEST's argument is a column it explodes in place (`tags`, `t.tags`),
/// as against a value computed into a hidden column first.
fn unnestsColumn(e: *const ast.Expr) bool {
    return e.* == .field and !e.field.dollar and e.field.parts.len <= 2;
}

/// An UNNEST's `AS name`, or SQL's `AS t(name)`, a table alias with its one column:
/// the name the exploded column takes.
fn unnestAlias(self: *Parser, aliases: *AliasSet) Error!?[]const u8 {
    if (!self.eatKw("as")) return null;
    const first = try self.expectIdent();
    if (!self.at(.lparen)) return first;
    const tpos = self.prevPos();
    _ = self.advance();
    const col = try self.expectIdent();
    if (self.at(.comma)) return self.fail(self.curPos(), "UNNEST yields one column: name it alone, `AS {s}({s})`", .{ first, col });
    _ = try self.expect(.rparen);
    try self.claimAlias(aliases, first, tpos, .reserved);
    aliases.setColumn(first, col);
    return col;
}

pub fn unnestCol(self: *Parser) Error!ast.QualName {
    const first = try self.expectIdent();
    if (!self.eat(.dot)) return ast.QualName.one(self.arena, first);
    return .{ .parts = try self.arena.dupe([]const u8, &.{ first, try self.expectIdent() }) };
}

/// `JOIN LATERAL f(args) x` of a function `callTableFn` calls per row: a lookup
/// whose items land in a hidden list, exploded into `x` (a struct, `x.embedding`).
/// Under LEFT, `ON TRUE` follows (it may under any) and a row whose reply holds no
/// item stays, `x` NULL.
fn lookupJoin(self: *Parser, stages: *std.array_list.Managed(ast.Stage), aliases: *AliasSet, found: ast.Lookup, alias: []const u8, outer: bool, pos: Pos) Error!void {
    if (outer or self.isKw("on")) {
        try self.expectKw("on");
        try self.expectKw("true");
    }
    var lk = found;
    const args = try self.arena.alloc(*ast.Expr, lk.args.len);
    for (lk.args, args) |a, *o| o.* = try self.stripExpr(a, aliases);
    lk.args = args;
    lk.outer = outer;
    lk.hidden = try std.fmt.allocPrint(self.arena, "\x00lookup{d}", .{stages.items.len});
    try stages.append(.{ .node = .{ .lookup = lk }, .pos = pos });
    try stages.append(.{ .node = .{ .explode = .{ .field = lk.hidden, .as_name = alias } }, .pos = pos });
}

/// The WHERE filters and the semi and anti joins it became from `from` on, each
/// conjunct moved down the UNNESTs and lookups in front of it to just above the last
/// one making a name it reads, which gives the same rows: there a computed list
/// (`UNNEST(text_chunks(body, ...))`) is built, and an API called, only for the rows
/// the condition keeps, not for every row and then mostly dropped.
fn sinkPastUnnests(self: *Parser, stages: *std.array_list.Managed(ast.Stage), from: usize) Error!void {
    var i = from;
    while (i < stages.items.len) : (i += 1) {
        const node = stages.items[i].node;
        const sifted = node == .join and (node.join.kind == .semi or node.join.kind == .anti);
        if (node != .filter and !sifted) continue;
        var lo = i;
        var makers = false;
        while (lo > 0) {
            const prev = stages.items[lo - 1].node;
            if (!crossable(prev)) break;
            if (prev == .explode or prev == .lookup) makers = true;
            lo -= 1;
        }
        if (!makers) continue;
        const pos = stages.items[i].pos;
        const run = try self.arena.dupe(ast.Stage, stages.items[lo..i]);
        var conds = std.array_list.Managed(ast.Stage).init(self.arena);
        var ats = std.array_list.Managed(usize).init(self.arena);
        if (sifted) {
            try conds.append(stages.items[i]);
            try ats.append(try lowest(self, run, .{ .join = node.join }));
        } else {
            var conj = std.array_list.Managed(*ast.Expr).init(self.arena);
            try ast.splitAnd(*ast.Expr, node.filter, &conj);
            const at_of = try self.arena.alloc(usize, conj.items.len);
            for (conj.items, 0..) |c, k| at_of[k] = try lowest(self, run, .{ .expr = c });
            for (0..run.len + 1) |k| {
                var here = std.array_list.Managed(*ast.Expr).init(self.arena);
                for (conj.items, at_of) |c, at| if (at == k) try here.append(c);
                if (try self.andAll(here.items)) |e| {
                    try conds.append(.{ .node = .{ .filter = e }, .pos = pos });
                    try ats.append(k);
                }
            }
        }
        var out = std.array_list.Managed(ast.Stage).init(self.arena);
        for (0..run.len + 1) |k| {
            for (conds.items, ats.items) |c, at| if (at == k) try out.append(c);
            if (k < run.len) try out.append(run[k]);
        }
        try stages.replaceRange(lo, i + 1 - lo, out.items);
        i = lo + out.items.len - 1;
    }
}

/// Whether a condition may move below `n`: an explode, a lookup, the select that
/// computes an UNNEST's list, a filter, or a semi or anti join, which all keep or
/// copy rows without reading what a condition after them reads.
fn crossable(n: ast.Stage.Node) bool {
    return switch (n) {
        .explode, .lookup, .filter => true,
        .join => |j| j.kind == .semi or j.kind == .anti,
        .select => |items| items.len == 2 and items[0] == .star and items[1] == .computed and std.mem.startsWith(u8, items[1].computed.name, "\x00unnest"),
        else => false,
    };
}

const Cond = union(enum) { expr: *const ast.Expr, join: ast.Join };

/// The lowest place in `run` a condition can go, as an index into it: just above
/// the last stage that makes a name it reads.
fn lowest(self: *Parser, run: []const ast.Stage, c: Cond) Error!usize {
    var k = run.len;
    while (k > 0) : (k -= 1) {
        var made = std.array_list.Managed([]const u8).init(self.arena);
        switch (run[k - 1].node) {
            .explode => |ex| {
                try made.append(ex.field);
                if (ex.as_name) |n| try made.append(n);
            },
            .lookup => |lk| try made.append(lk.hidden),
            .select => |items| try made.append(items[1].computed.name),
            else => {},
        }
        const reads = switch (c) {
            .expr => |e| namesAny(e, made.items),
            .join => |j| joinNamesAny(j, made.items),
        };
        if (reads) break;
    }
    return k;
}

/// Whether semi or anti join `j` reads a column of `names` on its left side.
fn joinNamesAny(j: ast.Join, names: []const []const u8) bool {
    for (j.left_keys) |k| for (names) |n| if (std.ascii.eqlIgnoreCase(k.parts[0], n)) return true;
    for (j.deferred) |d| if (namesAny(d.a, names) or namesAny(d.b, names)) return true;
    if (j.residual) |r| if (namesAny(r, names)) return true;
    return false;
}

/// Whether `e` reads a column of `names`, bare or as a struct's head (`c.text`).
fn namesAny(e: *const ast.Expr, names: []const []const u8) bool {
    const S = struct {
        fn hit(ns: []const []const u8, n: *const ast.Expr) ?bool {
            if (n.* != .field) return null;
            for (ns) |name| if (std.ascii.eqlIgnoreCase(n.field.parts[0], name)) return true;
            return false;
        }
    };
    return ast.anyExpr(e, names, S.hit);
}

/// `e` as `__change_need(e, what, target)`: a NULL `sequence_by` or `position`
/// fails the run, a NULL `delete_when` is false.
pub fn changeNeed(self: *Parser, e: *ast.Expr, what: []const u8, target: []const u8) Error!*ast.Expr {
    const args = try self.arena.dupe(*ast.Expr, &.{ e, try self.mk(.{ .str_lit = what }), try self.mk(.{ .str_lit = target }) });
    return self.mk(.{ .call = .{ .name = ast.Changes.need_fn, .args = args } });
}

/// The stages that resolve a change feed ahead of its write, whatever the target:
/// `items` computes the hidden change columns; a window ranks each key's changes by
/// `sequence_by`, latest first; a filter keeps the latest, failing on two at one
/// sequence; and a select drops the rank, the sequence and the columns only the
/// `USING changes` arguments read, leaving the target an ordinary UPSERT of the
/// latest change per key, its delete as `_deleted`. Its `position` column is the
/// largest of all the key's changes, not the latest's alone, so the largest in the
/// table is the largest the query read, and the next run reads past every change
/// this one did. Without
/// `UPSERT ON (...)` keys there is nothing to rank by, so only `items`, for
/// analysis to refuse the write with the reason. Under `PARTIAL COLS` a matched
/// row takes the position and `_deleted` too, or the table would not move on.
pub fn changeStages(self: *Parser, stages: *std.array_list.Managed(ast.Stage), write: *ast.Write, items: []const ast.SelectItem, pos: ast.Pos) Error!void {
    if (write.mode != .upsert or write.mode.upsert.keys.len == 0)
        return stages.append(.{ .node = .{ .select = items }, .pos = pos });
    const keys = write.mode.upsert.keys;
    if (write.mode.upsert.partial) |cols| {
        var with = std.array_list.Managed([]const u8).init(self.arena);
        try with.appendSlice(cols);
        for ([_][]const u8{ write.changes.?.position, ast.Changes.deleted_col }) |c| if (!ast.nameIn(with.items, c)) try with.append(c);
        write.mode.upsert.partial = try with.toOwnedSlice();
    }
    const field = struct {
        fn of(p: *Parser, n: []const u8) Error!*ast.Expr {
            return p.mk(.{ .field = .{ .parts = try p.arena.dupe([]const u8, &.{n}) } });
        }
    }.of;
    const seq = ast.QualName{ .parts = try self.arena.dupe([]const u8, &.{ast.Changes.seq_col}) };
    const part = try self.arena.alloc(ast.QualName, keys.len);
    for (part, keys) |*q, k| q.* = .{ .parts = try self.arena.dupe([]const u8, &.{k}) };
    const whole = ast.WinFrame{ .unit = .rows, .start = .unbounded_preceding, .end = .unbounded_following };
    const funcs = try self.arena.dupe(ast.WindowFunc, &.{
        .{ .func = .{ .win = .row_number }, .out = ast.Changes.rank_col },
        .{ .func = .{ .win = .lead }, .out = ast.Changes.next_col, .arg = seq },
        .{ .func = .{ .agg = .max }, .out = ast.Changes.top_col, .arg = .{ .parts = try self.arena.dupe([]const u8, &.{ast.Changes.pos_col}) }, .frame = whole },
    });
    const order = try self.arena.dupe(ast.SortKey, &.{.{ .field = seq, .desc = true, .nulls_first = false }});
    const args = try self.arena.alloc(*ast.Expr, 4 + keys.len);
    args[0] = try field(self, ast.Changes.rank_col);
    args[1] = try field(self, ast.Changes.seq_col);
    args[2] = try field(self, ast.Changes.next_col);
    args[3] = try self.mk(.{ .str_lit = try std.mem.join(self.arena, ", ", keys) });
    for (args[4..], keys) |*a, k| a.* = try field(self, k);
    var drop = std.array_list.Managed([]const u8).init(self.arena);
    const ch = write.changes.?;
    try drop.appendSlice(&.{ ast.Changes.seq_col, ast.Changes.del_col, ast.Changes.rank_col, ast.Changes.next_col, ast.Changes.pos_col, ast.Changes.top_col, ch.position, ast.Changes.deleted_col });
    for (ch.drop) |d| if (!ast.nameIn(keys, d)) try drop.append(d);
    try stages.appendSlice(&.{
        .{ .node = .{ .select = items }, .pos = pos },
        .{ .node = .{ .window = .{ .funcs = funcs, .partition_by = part, .order_by = order } }, .pos = pos },
        .{ .node = .{ .filter = try self.mk(.{ .call = .{ .name = ast.Changes.last_fn, .args = args } }) }, .pos = pos },
        .{ .node = .{ .select = try self.arena.dupe(ast.SelectItem, &.{
            .{ .star_except = try drop.toOwnedSlice() },
            .{ .computed = .{ .name = ch.position, .expr = try field(self, ast.Changes.top_col) } },
            .{ .computed = .{ .name = ast.Changes.deleted_col, .expr = try field(self, ast.Changes.del_col) } },
        }) }, .pos = pos },
    });
}

pub fn parseTerminalQuery(self: *Parser, out: *std.array_list.Managed(ast.Stmt)) Error!void {
    const pos = self.curPos();
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    self.top_names = .show;
    try self.parseQuery(out, &stages);
    try stages.append(.{
        .node = .{ .write = .{ .connector = "stdout", .form = null, .target = "", .mode = .default } },
        .hints = &.{},
        .pos = pos,
    });
    try self.endStmt();
    try out.append(.{ .output = .{ .stages = try stages.toOwnedSlice(), .pos = pos } });
}

pub fn parseWithHints(self: *Parser, hints: *std.array_list.Managed(ast.Hint)) Error!void {
    _ = try self.expect(.lparen);
    while (!self.at(.rparen)) {
        const pos = self.curPos();
        const key = try self.expectIdent();
        const val: ast.HintVal = if (self.eat(.assign)) try self.parseOptionValue() else .flag;
        try hints.append(.{ .key = key, .value = val, .pos = pos });
        if (!self.eat(.comma)) break;
    }
    _ = try self.expect(.rparen);
}

/// An option's value after its `=`, a constant expression: a string, a whole number,
/// a bare word (`tab`, `zstd`) or a `$name` standing alone is kept as written; any
/// other expression is kept to be evaluated when the statement runs, so
/// `page_size = 10 * $n` needs no `'${...}'`.
pub fn parseOptionValue(self: *Parser) Error!ast.HintVal {
    const pos = self.curPos();
    const alone = switch (self.peekTag()) {
        .comma, .rparen => true,
        else => false,
    };
    if (alone) switch (self.curTag()) {
        .string => return .{ .str = self.advance().text },
        .int => {
            const t = self.advance();
            return .{ .int = std.fmt.parseInt(i64, t.text, 10) catch return self.fail(pos, "bad number `{s}`", .{t.text}) };
        },
        .ident => return .{ .ident = self.advance().text },
        .dollar_ident => {
            const vpos = self.curPos();
            const parts = try self.scopedVar(&.{self.advance().text}, vpos);
            return .{ .ident = try std.mem.concat(self.arena, u8, &.{ "$", parts[0] }) };
        },
        else => {},
    };
    if (self.at(.rparen) or self.at(.comma)) return self.fail(pos, "expected an option value, found {s}", .{self.curTag().describe()});
    return .{ .expr = try self.parseExpr() };
}

/// `[WITH ctes] core [set ops] [ORDER BY ...] [LIMIT n [OFFSET m]]`. Hidden sort keys are
/// dropped after LIMIT so sort+limit stay adjacent for top-N; `DISTINCT ON ... ORDER BY`
/// sorts first, so the row kept per key is the first in ORDER BY order.
pub fn parseQuery(self: *Parser, out: *std.array_list.Managed(ast.Stmt), stages: *std.array_list.Managed(ast.Stage)) Error!void {
    if (self.query_depth >= max_query_depth)
        return self.fail(self.curPos(), "queries nest more than {d} levels deep", .{max_query_depth});
    self.query_depth += 1;
    defer self.query_depth -= 1;
    const out_names = self.top_names;
    self.top_names = .nested;
    const outer_in_where = self.in_where;
    self.in_where = false;
    defer self.in_where = outer_in_where;
    const outer_corr = self.corr;
    self.corr = null;
    defer self.corr = outer_corr;
    if (self.isKw("with") and !(self.peekTag() == .lparen)) {
        _ = self.advance();
        while (true) {
            const lpos = self.curPos();
            const name = try self.cteName(try self.expectIdent());
            const cols = if (self.at(.lparen)) try columnList(self) else null;
            try self.expectKw("as");
            _ = try self.expect(.lparen);
            var cte_stages = std.array_list.Managed(ast.Stage).init(self.arena);
            const made = out.items.len;
            try self.parseQuery(out, &cte_stages);
            _ = try self.expect(.rparen);
            if (self.isTableLet(name)) try readHeld(self, name, out.items[made..], cte_stages.items);
            if (cols) |cl| try renameColumns(self, &cte_stages, name, cl, lpos);
            try self.let_names.append(name);
            try out.append(.{ .binding = .{
                .name = name,
                .pipeline = .{ .stages = try cte_stages.toOwnedSlice(), .pos = lpos },
                .pos = lpos,
            } });
            if (!self.eat(.comma)) break;
        }
    }
    defer if (self.pending_bindings.items.len > 0) {
        out.appendSlice(self.pending_bindings.items) catch {};
        self.pending_bindings.clearRetainingCapacity();
    };

    self.top_names = out_names;
    const first = try self.parseSelectCore();

    var grouped: ?[]const ast.QualName = null;
    const set_op = self.isKw("union") or self.isKw("intersect") or self.isKw("except");
    if (set_op) {
        try self.parseUnionTail(first, stages);
    } else {
        try stages.appendSlice(first.stages);
        if (stages.items[stages.items.len - 1].node != .distinct) grouped = first.group;
    }

    var hidden_drop: ?[]const ast.SelectItem = null;
    if (self.eatKw("order")) {
        try self.expectKw("by");
        var order_quals = std.array_list.Managed(Parser.QualRef).init(self.arena);
        const outer_quals = self.qual_sink;
        self.qual_sink = &order_quals;
        defer self.qual_sink = outer_quals;
        const outer_keys = self.key_aliases;
        self.key_aliases = &first.aliases;
        defer self.key_aliases = outer_keys;
        var keys = std.array_list.Managed(ast.SortKey).init(self.arena);
        var stripped = std.array_list.Managed(bool).init(self.arena);
        var computed = std.array_list.Managed(ast.SelectItem).init(self.arena);
        var sort_aggs = std.array_list.Managed([]const u8).init(self.arena);
        const ended = stages.items[stages.items.len - 1].node;
        const past_list = set_op or (ended == .distinct and ended.distinct.on == null);
        const starred = if (set_op or first.group != null) null else StarKey.listAt(stages.items);
        var star_hidden = std.array_list.Managed([]const u8).init(self.arena);
        while (true) {
            var q: ast.QualName = undefined;
            var was_qual = false;
            var position: u32 = 0;
            if (self.isKw("identifier") and self.peekTag() == .lparen) {
                q = try self.parseColRef();
            } else {
                const start = self.i;
                const kpos = self.curPos();
                var scratch = std.array_list.Managed(Parser.WinCall).init(self.arena);
                const e = blk: {
                    const outer_sink = self.win_sink;
                    self.win_sink = &scratch;
                    defer self.win_sink = outer_sink;
                    break :blk try self.parseExpr();
                };
                if (scratch.items.len > 0) {
                    const synth = try self.synthName(start);
                    q = try self.singleName(resolveExprAlias(first.expr_aliases, synth));
                    if (q.parts[0].ptr == synth.ptr)
                        return self.fail(kpos, "a window function in ORDER BY must repeat one the SELECT list computes — or give that one an alias and order by it", .{});
                } else if (e.* == .field and (try apartKey(self, first.grouping, e.field)) != null) {
                    q = (try apartKey(self, first.grouping, e.field)).?;
                    if (shownAs(stages.items, q)) |name| {
                        q = try self.singleName(name);
                    } else if (grouped == null)
                        return self.fail(kpos, "for SELECT DISTINCT, ORDER BY `{s}` must appear in the select list", .{try std.mem.join(self.arena, ".", e.field.parts)});
                } else if (starred != null and !containsAgg(e) and StarKey.tabled(e, &first.aliases)) {
                    const at = StarKey.At{ .p = self, .stages = stages.items, .from = first.where_end, .list = starred.?, .aliases = &first.aliases, .hidden = &star_hidden };
                    if (past_list and !try at.listed(e))
                        return self.fail(kpos, "for SELECT DISTINCT, ORDER BY `{s}` must appear in the select list", .{if (e.* == .field) try std.mem.join(self.arena, ".", e.field.parts) else try self.synthName(start)});
                    q = try at.place(e);
                } else if (e.* == .field and !structish(e.field, &first.aliases)) {
                    const f = e.field;
                    if (f.parts.len == 1) try unambiguous(self, first.dups, f.parts[0], "ORDER BY", kpos);
                    if (!set_op and f.parts.len == 2) if (first.group) |g| {
                        _ = try overKeys(self, e, first.star_groups, g, first.expr_aliases, &first.aliases, kpos);
                    };
                    if (past_list and f.parts.len > 1) if (first.out_keys) |outs| for (outs, 0..) |o, i| if (qualEql(o, f)) {
                        position = sharedPlace(outs, i);
                        break;
                    };
                    q = try distinctSortKey(self, stages.items, f, stripQual(f, &first.aliases), kpos);
                    was_qual = q.parts.len < f.parts.len;
                    if (f.parts.len == 1 and namesOutput(first.out_keys, f.parts[0])) q.sides = &.{};
                } else switch (e.*) {
                    .int_lit => |n| {
                        if (first.out_keys) |outs| {
                            if (n < 1 or n > outs.len)
                                return self.fail(kpos, "ORDER BY position {d} is out of range", .{n});
                            const item = outs[@intCast(n - 1)];
                            q = stripQual(item, &first.aliases);
                            was_qual = q.parts.len < item.parts.len;
                            if (past_list) position = sharedPlace(outs, @intCast(n - 1));
                        } else {
                            if (n < 1 or n > std.math.maxInt(u32))
                                return self.fail(kpos, "ORDER BY position {d} is out of range", .{n});
                            position = @intCast(n);
                            q = try self.singleName(try std.fmt.allocPrint(self.arena, "{d}", .{n}));
                        }
                    },
                    .str_lit => |s| {
                        try unambiguous(self, first.dups, s, "ORDER BY", kpos);
                        q = try self.singleName(s);
                    },
                    else => {
                        const b = try self.bindName(e, first.expr_aliases);
                        q = try self.singleName(b.name);
                        if (!set_op and !b.item and grouped == null and !containsAgg(e)) if (first.group) |g| {
                            _ = try overKeys(self, e, first.star_groups, g, first.expr_aliases, &first.aliases, kpos);
                        };
                        if (!b.item) {
                            if (grouped) |g| {
                                const r = try groupedSortKey(self, try groupingOrder(self, e, first.grouping, first.expr_aliases, kpos), g, first, stages.items, &sort_aggs, kpos);
                                if (r.* == .field and r.field.parts.len == 1) {
                                    q = r.field;
                                } else if (!providesName(computed.items, b.name)) {
                                    try computed.append(.{ .computed = .{ .name = b.name, .expr = r } });
                                }
                            } else {
                                if (containsAgg(e) and first.group != null and !set_op)
                                    return self.fail(kpos, "with SELECT DISTINCT, an aggregate in ORDER BY must be one the SELECT list computes", .{});
                                if (containsAgg(e))
                                    return self.fail(kpos, "an aggregate in ORDER BY must repeat one the SELECT list computes — or give that one an alias and order by it", .{});
                                if (!providesName(computed.items, b.name))
                                    try computed.append(.{ .computed = .{ .name = b.name, .expr = try self.stripExpr(try groupingOrder(self, e, first.grouping, first.expr_aliases, kpos), &first.aliases) } });
                            }
                        }
                    },
                }
            }
            var desc = false;
            if (self.eatKw("desc")) {
                desc = true;
            } else _ = self.eatKw("asc");
            try keys.append(.{ .field = q, .desc = desc, .nulls_first = try self.parseNullsFirst(desc), .position = position });
            try stripped.append(was_qual);
            if (!self.eat(.comma)) break;
        }
        try self.settleQuals(order_quals.items, &first.aliases, outer_quals);
        try self.noteOwnCols(stages.items, order_quals.items, &first.aliases);
        const sort_keys = try keys.toOwnedSlice();

        var visible: ?[]const ast.SelectItem = null;
        if (distinctDropTail(stages.items)) visible = stages.pop().?.node.select;
        var extend_proj = false;
        if (lastSelectIdx(stages.items)) |si| {
            const proj = stages.items[si].node.select;
            var wildcard = false;
            var have_names = std.array_list.Managed([]const u8).init(self.arena);
            for (proj) |it| switch (it) {
                .field => |f| try have_names.append(f.last()),
                .computed => |c| try have_names.append(c.name),
                else => wildcard = true,
            };
            extend_proj = !wildcard;
            if (!wildcard) {
                var extended = std.array_list.Managed(ast.SelectItem).init(self.arena);
                try extended.appendSlice(proj);
                for (sort_keys, stripped.items) |*k, sq| {
                    if (sq or k.field.parts.len != 1) {
                        const through = try carryColumn(self, stages.items[0..si], k.field);
                        if (!qualEql(through, k.field)) {
                            if (!providesName(extended.items, through.last())) try extended.append(.{ .field = through });
                            k.field = through;
                            continue;
                        }
                    }
                    if (sq and try placeStrippedKey(self, &extended, proj.len, &k.field)) continue;
                    if (k.field.parts.len != 1) {
                        try placeKey(self, &extended, proj.len, &k.field);
                        continue;
                    }
                    if (ast.nameIn(have_names.items, k.field.last())) continue;
                    if (try placeStrippedKey(self, &extended, proj.len, &k.field)) continue;
                    try have_names.append(k.field.last());
                    const hidden = for (computed.items) |c| {
                        if (std.mem.eql(u8, c.computed.name, k.field.last())) break c;
                    } else ast.SelectItem{ .field = k.field };
                    try extended.append(try carryBack(self, stages.items[0..si], hidden));
                }
                if (extended.items.len != proj.len) {
                    nameApart(self.arena, extended.items[0..proj.len]) catch return error.OutOfMemory;
                    for (sort_keys) |*k| try followRename(self, extended.items[0..proj.len], &k.field);
                    hidden_drop = keepOutputs(self.arena, visible orelse extended.items[0..proj.len]) catch return error.OutOfMemory;
                    stages.items[si].node.select = try extended.toOwnedSlice();
                }
            }
        }
        const kept: []const []const u8 = if (!extend_proj and visible == null) try self.keepSortedCopies(stages.items, sort_keys) else &.{};
        if (kept.len > 0) hidden_drop = try self.arena.dupe(ast.SelectItem, &.{.{ .star_except = kept }});
        if (!extend_proj and (computed.items.len > 0 or sort_aggs.items.len > 0 or star_hidden.items.len > 0)) {
            var names = std.array_list.Managed([]const u8).init(self.arena);
            try names.appendSlice(kept);
            try names.appendSlice(star_hidden.items);
            if (visible) |v| if (v.len == 1 and v[0] == .star_except) try names.appendSlice(v[0].star_except);
            try names.appendSlice(sort_aggs.items);
            if (computed.items.len > 0) {
                const tail = stages.items[stages.items.len - 1].node;
                if (visible != null or (tail == .distinct and tail.distinct.on != null))
                    return self.fail(self.curPos(), "ORDER BY with DISTINCT ON sorts by columns or SELECT items, not by a new expression — add it to the SELECT list", .{});
                var ext = std.array_list.Managed(ast.SelectItem).init(self.arena);
                try ext.append(.star);
                for (computed.items) |c| {
                    try ext.append(c);
                    try names.append(c.computed.name);
                }
                try stages.append(.{ .node = .{ .select = try ext.toOwnedSlice() }, .pos = self.curPos() });
            }
            hidden_drop = try self.arena.dupe(ast.SelectItem, &.{.{ .star_except = try names.toOwnedSlice() }});
        }
        if (hidden_drop == null) hidden_drop = visible;
        if (starred != null and visible != null) for (visible.?[0].star_except) |n| {
            if (!ast.nameIn(star_hidden.items, n)) try star_hidden.append(n);
        };
        const sort_stage: ast.Stage = .{ .node = .{ .sort = .{ .keys = sort_keys, .hidden = star_hidden.items.len } }, .pos = self.curPos() };
        const last = stages.items.len - 1;
        if (stages.items[last].node == .distinct and stages.items[last].node.distinct.on != null)
            try stages.insert(last, sort_stage)
        else
            try stages.append(sort_stage);
    }

    const lpos = self.curPos();
    if (try parseLimit(self)) |lim| {
        if (lim.with_ties) try withTies(self, stages, lim, lpos) else try stages.append(.{ .node = .{ .limit = lim }, .pos = lpos });
    }

    if (hidden_drop) |keep|
        try stages.append(.{ .node = .{ .select = keep }, .pos = self.curPos() });
    if (first.final_names) |fin|
        try stages.append(.{ .node = .{ .select = fin }, .pos = self.curPos() });
    self.query_where_end = if (set_op) null else first.where_end;
    self.query_out_names = if (first.final_names != null) null else first.out_keys;
}

/// A `(a, b)` column list after a CTE's name or a derived table's alias.
pub fn columnList(self: *Parser) Error![]const []const u8 {
    _ = try self.expect(.lparen);
    var cols = std.array_list.Managed([]const u8).init(self.arena);
    try cols.append(try self.expectColName());
    while (self.eat(.comma)) try cols.append(try self.expectColName());
    _ = try self.expect(.rparen);
    return cols.toOwnedSlice();
}

/// `name(a, b)` over a query: its first columns renamed in order, as SQL's column
/// list does, through a `* RENAME` after it. The query's columns must be known as
/// it is parsed (no `*`), and the list no longer than they are.
pub fn renameColumns(self: *Parser, stages: *std.array_list.Managed(ast.Stage), name: []const u8, cols: []const []const u8, pos: Pos) Error!void {
    const outs = self.query_out_names orelse
        return self.fail(pos, "`{s}({s}, ...)` renames its query's columns in order, and they are only known once it runs (its SELECT list has a `*` or a name twice) — alias them in the SELECT list instead", .{ name, cols[0] });
    if (cols.len > outs.len)
        return self.fail(pos, "`{s}` lists {d} columns, and its query gives {d}", .{ name, cols.len, outs.len });
    var renames = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    for (cols, outs[0..cols.len]) |to, from| {
        if (!std.mem.eql(u8, from.last(), to)) try renames.append(.{ .from = from.last(), .to = to });
    }
    if (renames.items.len == 0) return;
    const items = try self.arena.dupe(ast.SelectItem, &.{.{ .star_rename = try renames.toOwnedSlice() }});
    try stages.append(.{ .node = .{ .select = items }, .pos = pos });
}

/// A CTE named as table LET `name` is: inside its own body `name` is still the table
/// LET, as SQL scoping has it, so the body's reads of it (its stages, and the bindings
/// and scalar subqueries it made, `made`) read the held rows by their own name
/// (`ast.heldName`), which the CTE's binding does not replace.
fn readHeld(self: *Parser, name: []const u8, made: []ast.Stmt, stages: []ast.Stage) Error!void {
    const held = try ast.heldName(self.arena, name);
    for (made) |*s| switch (s.*) {
        .binding => |*b| b.pipeline.stages = try heldReads(self, b.pipeline.stages, name, held),
        .let_const => |*l| if (l.query) |*q| {
            q.stages = try heldReads(self, q.stages, name, held);
        },
        else => {},
    };
    const own = try heldReads(self, stages, name, held);
    @memcpy(stages, own);
}

fn heldReads(self: *Parser, stages: []const ast.Stage, name: []const u8, held: []const u8) Error![]const ast.Stage {
    const out = try self.arena.dupe(ast.Stage, stages);
    for (out) |*st| switch (st.node) {
        .ref => |r| if (std.mem.eql(u8, r, name)) {
            st.node = .{ .ref = held };
        },
        .join => |*j| if (std.mem.eql(u8, j.binding, name)) {
            j.binding = held;
        },
        .union_ => |*u| {
            const branches = try self.arena.dupe(ast.UnionBranch, u.branches);
            for (branches) |*br| if (br.pipeline) |*p| {
                p.stages = try heldReads(self, p.stages, name, held);
            };
            u.branches = branches;
        },
        else => {},
    };
    return out;
}

/// Whether a bare ORDER BY `name` is an output column, which SQL reads first: every
/// one under `*` (`out_keys` null), whose clashing names the join already set
/// apart, else one the SELECT list names; only an input column past those can be
/// ambiguous.
fn namesOutput(out_keys: ?[]const ast.QualName, name: []const u8) bool {
    const keys = out_keys orelse return true;
    for (keys) |k| if (std.mem.eql(u8, k.last(), name)) return true;
    return false;
}

/// Under a plain DISTINCT a sort key must be a column the SELECT list outputs, as SQL
/// requires: a key spelled as an item's column takes that item's name, and one a list
/// without `*` lacks, one a `* EXCEPT` leaves out, or a USING side's copy, which no
/// `*` keeps, is refused under the name the query wrote.
fn distinctSortKey(self: *Parser, stages: []const ast.Stage, written: ast.QualName, q: ast.QualName, at: Pos) Error!ast.QualName {
    const n = stages.len;
    if (n < 2 or stages[n - 1].node != .distinct or stages[n - 1].node.distinct.on != null or stages[n - 2].node != .select) return q;
    const items = stages[n - 2].node.select;
    switch (keyHome(items, q)) {
        .as_is => return q,
        .renamed => |nm| return self.singleName(nm),
        .missing => {},
    }
    const listed = for (items) |it| {
        if (it != .field and it != .computed) break false;
    } else true;
    var way: [Parser.max_way]usize = undefined;
    const excepted = q.parts.len == 1 and (try Parser.excludedOnWay(self.arena, stages[0 .. n - 1], q.last(), &way)).len > 0;
    if (!listed and !excepted and !std.mem.startsWith(u8, q.last(), "__")) return q;
    return self.fail(at, "for SELECT DISTINCT, ORDER BY `{s}` must appear in the select list", .{try std.mem.join(self.arena, ".", written.parts)});
}

/// The position of the output `outs[at]` for a sort past the SELECT list (over a DISTINCT
/// or a set operation), where another output has its name and that would find the first of
/// them (`SELECT DISTINCT b.v, a.v ... ORDER BY 2`); 0 where the name is its own.
fn sharedPlace(outs: []const ast.QualName, at: usize) u32 {
    for (outs, 0..) |o, i| if (i != at and std.mem.eql(u8, o.last(), outs[at].last())) return @intCast(at + 1);
    return 0;
}

/// What a bare GROUP BY name groups by. SQL reads it as an input column first and as
/// a SELECT item's alias only when no input column has the name: one the list reads
/// (`SELECT g`, `upper(g) AS g`, or `g AS k` before the alias) surely exists, so the
/// input wins; otherwise the alias is taken, as the parser cannot see the input's
/// columns, but for one of a constant (`Keys.consts`).
fn groupNameHome(self: *Parser, raw: anytype, n: []const u8, aliases: *const AliasSet) Error!enum { input, input_under_alias, alias } {
    for (raw) |ri| if (ri == .item and ri.item == .field) {
        const f = stripQual(ri.item.field, aliases);
        if (f.parts.len == 1 and std.mem.eql(u8, f.last(), n)) return .input;
    };
    var read = false;
    for (raw) |ri| if (ri == .item and ri.item == .computed) {
        const e = try self.stripExpr(ri.item.computed.expr, aliases);
        const reads = Window.refsName(e, n);
        if (!std.mem.eql(u8, ri.item.computed.name, n)) {
            read = read or reads;
            continue;
        }
        if (e.* == .field and !e.field.dollar and e.field.parts.len == 1 and std.mem.eql(u8, e.field.parts[0], n)) return .input;
        return if (read or reads) .input_under_alias else .alias;
    };
    return .input;
}

/// Whether a GROUP BY key written with its table (`d.g`) shares its name with a SELECT
/// item that computes something else (`coalesce(d.g, 'x') AS g`). Such a key is the
/// input column, never the alias, so the item is computed over each group, as one
/// over a bare key the alias shadows is.
fn qualKeyShadowed(self: *Parser, raw: anytype, key: ast.QualName, aliases: *const AliasSet) Error!bool {
    for (raw) |ri| if (ri == .item and ri.item == .computed and std.mem.eql(u8, ri.item.computed.name, key.last())) {
        const e = try self.stripExpr(ri.item.computed.expr, aliases);
        return !(e.* == .field and !e.field.dollar and qualEql(stripQual(e.field, aliases), stripQual(key, aliases)));
    };
    return false;
}

/// `DISTINCT ON` keys are written against the input, as in Postgres: a key the list
/// renamed is repointed at its output, one it does not project rides as a hidden
/// column. Returns the projection that drops those again, or null.
fn distinctOnOutputs(self: *Parser, items: *std.array_list.Managed(ast.SelectItem), on: []ast.QualName, stripped: []const bool) Error!?[]const ast.SelectItem {
    for (items.items) |it| switch (it) {
        .field, .computed => {},
        else => return null,
    };
    const visible = items.items.len;
    for (on, stripped) |*k, sq| {
        if (!(sq and try placeStrippedKey(self, items, visible, k))) try placeKey(self, items, visible, k);
    }
    if (items.items.len == visible) return null;
    nameApart(self.arena, items.items[0..visible]) catch return error.OutOfMemory;
    for (on) |*k| try followRename(self, items.items[0..visible], k);
    return keepOutputs(self.arena, items.items[0..visible]) catch return error.OutOfMemory;
}

/// `distinctOnOutputs` past a list with a `*`: a key written with its table goes by
/// `StarKey.At.place`, a bare one a `* EXCEPT` leaves out is kept through the DISTINCT. `on` as
/// the DISTINCT reads them, `written` as the query has them.
fn distinctOnStar(self: *Parser, stages: []ast.Stage, from: usize, aliases: *const AliasSet, on: []ast.QualName, written: []const ast.QualName) Error!?[]const ast.SelectItem {
    const list = StarKey.listAt(stages) orelse return null;
    var hidden = std.array_list.Managed([]const u8).init(self.arena);
    const at = StarKey.At{ .p = self, .stages = stages, .from = from, .list = list, .aliases = aliases, .hidden = &hidden };
    for (on, written) |*k, w| {
        const e = try self.mk(.{ .field = w });
        if (StarKey.tabled(e, aliases)) k.* = try at.place(e);
    }
    const keys = try self.arena.alloc(ast.SortKey, on.len);
    for (on, keys) |k, *sk| sk.* = .{ .field = k, .desc = false, .nulls_first = false };
    try hidden.appendSlice(try self.keepSortedCopies(stages, keys));
    if (hidden.items.len == 0) return null;
    return try self.arena.dupe(ast.SelectItem, &.{.{ .star_except = try hidden.toOwnedSlice() }});
}

/// A sort or `DISTINCT ON` key written with the FROM table (`a.s`, stripped to `s`)
/// where `items`, the outputs up to `visible` and the keys carried beside them, have a
/// column of its name: that column when it is an output and the key's own, else a hidden
/// copy of the key, as the name alone would find the first of them (`ORDER BY b.s, a.s`).
/// False when none has the name.
fn placeStrippedKey(self: *Parser, items: *std.array_list.Managed(ast.SelectItem), visible: usize, k: *ast.QualName) Error!bool {
    if (ownsStrippedKey(items.items[0..visible], k.*)) return true;
    if (!providesName(items.items, k.last())) return false;
    const b = try self.bindName(try self.mk(.{ .field = k.* }), &.{});
    if (!providesName(items.items, b.name)) try items.append(.{ .computed = .{ .name = b.name, .expr = try self.mk(.{ .field = k.* }) } });
    k.* = try self.singleName(b.name);
    return true;
}

/// `hidden`, a sort key's item the last select lists past its outputs, as it reads what
/// the window and filter stages before that select hand on, its columns carried back
/// through them (`carryColumn`).
fn carryBack(self: *Parser, stages: []ast.Stage, hidden: ast.SelectItem) Error!ast.SelectItem {
    const Cx = struct {
        p: *Parser,
        stages: []ast.Stage,

        fn recur(cx: @This(), n: *const ast.Expr) Error!*ast.Expr {
            if (n.* == .field) return cx.p.mk(.{ .field = try carryColumn(cx.p, cx.stages, n.field) });
            return ast.rebuildExpr(cx.p.arena, n, cx, recur);
        }
    };
    return switch (hidden) {
        .field => |q| .{ .field = try carryColumn(self, stages, q) },
        .computed => |c| .{ .computed = .{ .name = c.name, .expr = try Cx.recur(.{ .p = self, .stages = stages }, c.expr) } },
        else => hidden,
    };
}

/// The name under which column `q` comes through the selects, window and filter stages
/// that end `stages`, added to each select there that does not pass it on, so a window's
/// selects keep a column only the ORDER BY reads (`SELECT a, rank() OVER (...) AS r ...
/// ORDER BY b`): its own, or a hidden one where the first of those selects calls another
/// column so (`SELECT b.x, rank() OVER (...) AS r ... ORDER BY a.x`). A select with a `*`
/// that has the column hands it on already.
fn carryColumn(self: *Parser, stages: []ast.Stage, q: ast.QualName) Error!ast.QualName {
    if (q.dollar) return q;
    var selects = std.array_list.Managed(usize).init(self.arena);
    var at = stages.len;
    while (at > 0) {
        at -= 1;
        switch (stages[at].node) {
            .filter, .limit, .window => {},
            .select => |items| for (items) |it| {
                if (isStar(it) and providesName(items, q.last())) break;
            } else try selects.append(at),
            else => break,
        }
    }
    if (selects.items.len == 0) return q;
    const first = stages[selects.items[selects.items.len - 1]].node.select;
    for (first) |it| if (it != .star_except and isStar(it)) return q;
    const holder = for (first) |it| {
        if (std.ascii.eqlIgnoreCase(itemLabel(it), q.last())) break it;
    } else null;
    const own = if (q.parts.len > 1) for (first) |it| {
        if (it == .field and qualEql(it.field, q)) break true;
    } else false else holder == null or (holder.? == .field and qualEql(holder.?.field, q));
    const name = if (own) q else try self.singleName((try self.bindName(try self.mk(.{ .field = q }), &.{})).name);
    for (selects.items, 1..) |i, n| {
        const items = stages[i].node.select;
        if (providesName(items, name.last())) continue;
        const item: ast.SelectItem = if (own or n < selects.items.len) .{ .field = name } else .{ .computed = .{ .name = name.last(), .expr = try self.mk(.{ .field = q }) } };
        stages[i].node.select = try std.mem.concat(self.arena, ast.SelectItem, &.{ items, &.{item} });
    }
    return name;
}

/// A key read from the output that carries it, as itself or renamed, else carried
/// beside the outputs `items[0..visible]`, under a hidden name where one of them has its
/// own.
fn placeKey(self: *Parser, items: *std.array_list.Managed(ast.SelectItem), visible: usize, k: *ast.QualName) Error!void {
    switch (keyHome(items.items[0..visible], k.*)) {
        .as_is => {},
        .renamed => |nm| k.* = try self.singleName(nm),
        .missing => if (k.parts.len > 1 and providesName(items.items, k.last())) {
            const b = try self.bindName(try self.mk(.{ .field = k.* }), &.{});
            if (!providesName(items.items, b.name)) try items.append(.{ .computed = .{ .name = b.name, .expr = try self.mk(.{ .field = k.* }) } });
            k.* = try self.singleName(b.name);
        } else try items.append(.{ .field = k.* }),
    }
}

/// Repoints a key written with its table at the name `nameApart` gave its output.
fn followRename(self: *Parser, outputs: []const ast.SelectItem, k: *ast.QualName) Error!void {
    if (k.parts.len == 1) return;
    switch (keyHome(outputs, k.*)) {
        .renamed => |nm| k.* = try self.singleName(nm),
        .as_is, .missing => {},
    }
}

/// Refuses an ORDER BY or GROUP BY on a name two SELECT items share, unless they are
/// the same expression, as SQL does.
fn unambiguous(self: *Parser, dups: []const Parser.DupName, name: []const u8, clause: []const u8, at: Pos) Error!void {
    for (dups) |d| if (std.mem.eql(u8, d.name, name) and !d.same)
        return self.fail(at, "{s} `{s}` is ambiguous: two SELECT items are named so — alias one apart", .{ clause, name });
}

/// Two SELECT items named alike. A shown result keeps both names, as SQL does: the
/// later item runs under a hidden name (`renamed` holds it beside the shown one) and
/// a projection at the very end restores it, so nothing that reads columns by name
/// in between mixes them up. A LOAD target or an enclosing query needs the names
/// apart, so there it is refused. Two plain columns of which one is written with a
/// joined table (`b.s`, `a.s`) are not a repeat: the later is named `s_r`, as a
/// join's colliding columns are.
fn nameRepeats(
    self: *Parser,
    mode: Parser.OutNames,
    raw: anytype,
    exprs: []Parser.ExprAlias,
    wins: []Parser.WinCall,
    aliases: *const AliasSet,
    dups: *std.array_list.Managed(Parser.DupName),
    renamed: *std.array_list.Managed([2][]const u8),
    pos: Pos,
) Error!void {
    const Seen = struct { name: []const u8, key: []const u8, field: bool, qualified: bool };
    var seen = std.array_list.Managed(Seen).init(self.arena);
    var star = false;
    var ea: usize = 0;
    for (raw) |*ri| {
        var key = std.array_list.Managed(u8).init(self.arena);
        var field = false;
        var qualified = false;
        var alias_at: ?usize = null;
        const name: []const u8 = switch (ri.*) {
            .win => |wi| blk: {
                alias_at = ea;
                ea += 1;
                try key.appendSlice(exprs[alias_at.?].synth);
                break :blk wins[wi].out.?;
            },
            .qstar => {
                star = true;
                continue;
            },
            .item => |it| switch (it) {
                .field => |f| blk: {
                    const s = stripQual(f, aliases);
                    const fe: ast.Expr = .{ .field = s };
                    try self.exprKey(&fe, &key);
                    field = true;
                    qualified = s.parts.len > 1;
                    break :blk s.last();
                },
                .computed => |c| blk: {
                    if (c.expr.* != .field or c.expr.field.dollar) {
                        alias_at = ea;
                        ea += 1;
                    }
                    try self.exprKey(try self.stripExpr(c.expr, aliases), &key);
                    break :blk c.name;
                },
                .star, .star_except, .star_rename, .star_replace, .star_of => {
                    star = true;
                    continue;
                },
            },
        };
        const prev = for (seen.items) |s| {
            if (std.mem.eql(u8, s.name, name)) break s;
        } else null;
        const p = prev orelse {
            try seen.append(.{ .name = name, .key = key.items, .field = field, .qualified = qualified });
            continue;
        };
        if (field and p.field and (qualified or p.qualified)) continue;
        if (mode == .load) return self.fail(pos, "LOAD INTO writes each column under its own name, and two SELECT items are named `{s}` — give one a different alias", .{name});
        if (mode == .table) return self.fail(pos, "a table LET holds each column under its own name, and two SELECT items are named `{s}` — give one a different alias", .{name});
        const same = std.mem.eql(u8, p.key, key.items);
        for (dups.items) |*d| {
            if (std.mem.eql(u8, d.name, name)) {
                d.same = d.same and same;
                break;
            }
        } else try dups.append(.{ .name = name, .same = same });
        const hidden = try self.freshName("__d{d}");
        switch (ri.*) {
            .win => |wi| wins[wi].out = hidden,
            .item => |it| switch (it) {
                .field => |f| {
                    const e = try self.mk(.{ .field = f });
                    ri.* = .{ .item = .{ .computed = .{ .name = hidden, .expr = e } } };
                },
                .computed => |c| {
                    const e = c.expr;
                    ri.* = .{ .item = .{ .computed = .{ .name = hidden, .expr = e } } };
                },
                else => unreachable,
            },
            .qstar => unreachable,
        }
        if (alias_at) |i| exprs[i].out = hidden;
        try renamed.append(.{ hidden, name });
    }
    if (star and renamed.items.len > 0)
        return self.fail(pos, "two SELECT items are named `{s}` — give one a different alias", .{renamed.items[0][1]});
}

/// An ORDER BY expression of a grouped query, read past the aggregate: a grouping
/// expression it spells is that key's column, an aggregate the SELECT list leaves out
/// is computed beside the others and named in `added` (dropped after the LIMIT, as
/// HAVING's are), and any other column is refused, as in the SELECT list.
/// Whether a dotted name can only be a struct column's field: its first part names
/// no table of the FROM, or it has more parts than a table's column takes. Such a
/// key is computed, as an expression key is, since no column has its name.
fn structish(q: ast.QualName, aliases: *const AliasSet) bool {
    if (q.dollar) return false;
    return q.parts.len > 2 or (q.parts.len == 2 and !aliases.knows(q.parts[0]));
}

fn groupedSortKey(self: *Parser, e: *ast.Expr, group: []const ast.QualName, first: Core, stages: []ast.Stage, added: *std.array_list.Managed([]const u8), pos: Pos) Error!*ast.Expr {
    const keyed = try overKeys(self, e, first.star_groups, group, first.expr_aliases, &first.aliases, pos);
    var ai = stages.len;
    while (ai > 0 and stages[ai - 1].node != .aggregate) ai -= 1;
    if (ai == 0) return keyed;
    const ag = &stages[ai - 1].node.aggregate;
    var aggs = std.array_list.Managed(ast.AggItem).init(self.arena);
    try aggs.appendSlice(ag.aggs);
    const r = try self.liftAggs(keyed, &aggs, first.agg_aliases, pos);
    if (!first.star_groups) try self.groupedOnly(r, group, aggs.items, &.{}, pos);
    if (aggs.items.len == ag.aggs.len) return r;
    for (aggs.items[ag.aggs.len..]) |*a| {
        if (a.distinct and a.func != .count)
            return self.fail(pos, "DISTINCT is only supported inside COUNT", .{});
        try added.append(a.name);
        if (a.arg) |arg| a.arg = try carryAggInput(self, stages, ai - 1, arg);
    }
    ag.aggs = try aggs.toOwnedSlice();
    return r;
}

/// `arg` as the aggregate at `ai` reads it, its columns added to the projection the
/// aggregate reads through when that names its columns one by one (`carryInput`), the
/// rows of a grouping set's stages between the two passing every column on.
fn carryAggInput(self: *Parser, stages: []ast.Stage, ai: usize, arg: *ast.Expr) Error!*ast.Expr {
    var at = ai;
    const pre = while (at > 0) {
        at -= 1;
        switch (stages[at].node) {
            .select => |items| for (items) |it| {
                if (isStar(it)) break;
            } else break items,
            .explode => {},
            else => return arg,
        }
    } else return arg;
    var ext = std.array_list.Managed(ast.SelectItem).init(self.arena);
    try ext.appendSlice(pre);
    const read = try carryInput(self, &ext, arg);
    if (ext.items.len > pre.len) stages[at].node.select = try ext.toOwnedSlice();
    return read;
}

/// `arg`, an aggregate's argument, as it reads the projection `kept` made before the
/// aggregate, the columns `kept` lacks added to it. A column whose name another item of
/// `kept` goes by is carried under a hidden name, as its own would find that item
/// (`SELECT b.x % 2 AS k, SUM(b.y), SUM(a.y)`). Where that item is computed under an
/// alias (`SELECT y % 2 AS y, SUM(y)`), the name is the column of the rows read when
/// they have one, else the item (`ast.reused_call`).
fn carryInput(self: *Parser, kept: *std.array_list.Managed(ast.SelectItem), arg: *const ast.Expr) Error!*ast.Expr {
    const Cx = struct {
        p: *Parser,
        kept: *std.array_list.Managed(ast.SelectItem),

        fn recur(cx: @This(), n: *const ast.Expr) Error!*ast.Expr {
            if (ast.isReused(n)) return cx.hidden(n.call.args[0], @constCast(n));
            if (n.* != .field or n.field.dollar) return ast.rebuildExpr(cx.p.arena, n, cx, recur);
            const own = @constCast(n);
            const q = n.field;
            const holder = for (cx.kept.items) |it| {
                if (std.mem.eql(u8, itemLabel(it), q.last())) break it;
            } else null;
            const mine = for (cx.kept.items) |it| {
                if (it == .field and qualEql(it.field, q)) break true;
            } else false;
            if (holder == null or (q.parts.len > 1 and !mine)) try cx.kept.append(.{ .field = q });
            if (holder == null or q.parts.len > 1 or (holder.? == .field and qualEql(holder.?.field, q))) return own;
            return cx.hidden(own, if (holder.? == .computed) try cx.p.mk(.{ .call = .{ .name = ast.reused_call, .args = try cx.p.arena.dupe(*ast.Expr, &.{ own, holder.?.computed.expr }) } }) else own);
        }

        /// The column `own`, carried as `e` under the hidden name `own` goes by.
        fn hidden(cx: @This(), own: *const ast.Expr, e: *ast.Expr) Error!*ast.Expr {
            const b = try cx.p.bindName(own, &.{});
            if (!providesName(cx.kept.items, b.name)) try cx.kept.append(.{ .computed = .{ .name = b.name, .expr = e } });
            return cx.p.mk(.{ .field = try cx.p.singleName(b.name) });
        }
    };
    return Cx.recur(.{ .p = self, .kept = kept }, arg);
}

/// `LIMIT n|ALL`, `OFFSET m [ROWS]` and `FETCH FIRST|NEXT [n] ROWS ONLY`, OFFSET before
/// or after the other, as SQL allows; FETCH is the standard's spelling of LIMIT.
fn parseLimit(self: *Parser) Error!?ast.Limit {
    var lim: ast.Limit = .{ .count = std.math.maxInt(u64) };
    var counted = false;
    var offset = false;
    while (true) {
        const kpos = self.curPos();
        if (self.isKw("limit") or self.isKw("fetch")) {
            if (counted) return self.fail(kpos, "a query takes one LIMIT or FETCH FIRST", .{});
            counted = true;
            if (self.eatKw("limit")) {
                if (!self.eatKw("all")) try limitCount(self, "LIMIT", &lim.count, &lim.count_expr);
                if (self.isKw("with") and self.i + 1 < self.toks.len and eqlNoCase(self.toks[self.i + 1].text, "ties")) {
                    _ = self.advance();
                    _ = self.advance();
                    lim.with_ties = true;
                }
                continue;
            }
            _ = self.advance();
            if (!self.eatKw("first") and !self.eatKw("next"))
                return self.fail(self.curPos(), "expected `FIRST` or `NEXT` after FETCH", .{});
            if (self.isKw("row") or self.isKw("rows")) lim.count = 1 else try limitCount(self, "FETCH FIRST", &lim.count, &lim.count_expr);
            if (!self.eatKw("row") and !self.eatKw("rows"))
                return self.fail(self.curPos(), "expected `ROWS ONLY` after FETCH FIRST n", .{});
            if (self.eatKw("with")) {
                try self.expectKw("ties");
                lim.with_ties = true;
            } else try self.expectKw("only");
        } else if (self.eatKw("offset")) {
            if (offset) return self.fail(kpos, "a query takes one OFFSET", .{});
            offset = true;
            try limitCount(self, "OFFSET", &lim.offset, &lim.offset_expr);
            _ = self.eatKw("row") or self.eatKw("rows");
        } else break;
    }
    return if (counted or offset) lim else null;
}

/// A LIMIT or OFFSET value: an integer literal is read here, and a literal with a
/// fraction is rounded half away from zero, as SQL rounds the exact number it spells
/// (`LIMIT 2.5` is 3); any other constant, an expression of `$name`s and literals, is
/// kept to evaluate once those have values. A column has no single value to take, so
/// it is refused.
fn limitCount(self: *Parser, what: []const u8, n: *u64, expr: *?*ast.Expr) Error!void {
    const vpos = self.curPos();
    const e = try self.parseExpr();
    const neg = e.* == .unary and e.unary.op == .neg;
    const base = if (neg) e.unary.e else e;
    if (base.* == .float_lit) {
        const f = if (neg) -base.float_lit else base.float_lit;
        const r = decimal.floatToInt(f, .half_even);
        if (if (r) |x| x < 0 else f < 0) return self.fail(vpos, "{s} must not be negative, got {d}", .{ what, f });
        n.* = @intCast(r orelse return self.fail(vpos, "{s} {d} is out of range", .{ what, f }));
        return;
    }
    if (base.* == .dec_lit) {
        const d = base.dec_lit;
        const q = decimal.roundedWhole(.{ .unscaled = d.unscaled, .scale = d.scale }, .half_away) orelse return self.fail(vpos, "{s} is out of range", .{what});
        var r: f64 = @floatFromInt(q);
        var shown = @as(f64, @floatFromInt(d.unscaled)) / @as(f64, @floatFromInt(decimal.pow10_i128[d.scale]));
        if (neg) {
            r = -r;
            shown = -shown;
        }
        if (r < 0) return self.fail(vpos, "{s} must not be negative, got {d}", .{ what, shown });
        n.* = @intCast(decimal.floatToInt(@abs(r), .exact) orelse return self.fail(vpos, "{s} {d} is out of range", .{ what, shown }));
        return;
    }
    if (e.* == .int_lit) {
        if (e.int_lit < 0) return self.fail(vpos, "{s} must not be negative, got {d}", .{ what, e.int_lit });
        n.* = @intCast(e.int_lit);
        return;
    }
    if (!self.constItemExpr(e))
        return self.fail(vpos, "{s} takes a constant: an integer, a `$param` or LET, or an expression of them, not a column", .{what});
    expr.* = e;
}

/// Index of the projection a sort reads through. A `DISTINCT ON` is looked through
/// (it keeps whole rows); a plain `DISTINCT` is not, as an extra column changes duplicates.
pub fn lastSelectIdx(stages: []const ast.Stage) ?usize {
    if (stages.len == 0) return null;
    const n = stages.len;
    if (stages[n - 1].node == .select) return n - 1;
    if (n >= 2 and stages[n - 1].node == .distinct and stages[n - 1].node.distinct.on != null and stages[n - 2].node == .select) return n - 2;
    return null;
}

/// Whether the pipeline ends `select, DISTINCT ON, select`, as `distinctOnOutputs`
/// leaves it when carrying a hidden key.
pub fn distinctDropTail(stages: []const ast.Stage) bool {
    const n = stages.len;
    return n >= 3 and stages[n - 1].node == .select and stages[n - 2].node == .distinct and
        stages[n - 2].node.distinct.on != null and stages[n - 3].node == .select;
}

pub fn resolveExprAlias(map: []const ExprAlias, synth: []const u8) []const u8 {
    for (map) |m| {
        if (std.mem.eql(u8, m.synth, synth)) return m.out;
    }
    return synth;
}

/// `VALUES (e1, e2), (e3, e4)`: a table written row by row, its columns `column1`,
/// `column2`, ... as PostgreSQL names them (`AS v(a, b)` renames them), their values'
/// types meeting as a UNION's do; every row holds as many values. Rows of values
/// known before the run are one read (`ReadForm.values`); a row holding a subquery
/// makes each row a SELECT with no FROM and the rows a UNION ALL by position.
/// `( query )` where a SELECT may stand, as an operand of a set operation or a whole
/// query, read as `SELECT * FROM ( query )`: the derived table SQL means by it, so its
/// own ORDER BY and LIMIT apply inside.
fn parseParenCore(self: *Parser) Error!Core {
    const at = self.toks[self.i];
    const lead = [_]Token{
        .{ .tag = .ident, .text = "SELECT", .line = at.line, .col = at.col, .file = at.file },
        .{ .tag = .star, .text = "*", .line = at.line, .col = at.col, .file = at.file },
        .{ .tag = .ident, .text = "FROM", .line = at.line, .col = at.col, .file = at.file },
    };
    self.toks = try std.mem.concat(self.arena, Token, &.{ self.toks[0..self.i], &lead, self.toks[self.i..] });
    return parseSelectCore(self);
}

fn parseValuesCore(self: *Parser) Error!Core {
    const pos = self.curPos();
    try self.expectKw("values");
    self.top_names = .nested;
    var rows = std.array_list.Managed(Core).init(self.arena);
    var exprs = std.array_list.Managed([]const *ast.Expr).init(self.arena);
    var names = std.array_list.Managed(ast.QualName).init(self.arena);
    const bindings_before = self.pending_bindings.items.len;
    while (true) {
        const rpos = self.curPos();
        _ = try self.expect(.lparen);
        var items = std.array_list.Managed(ast.SelectItem).init(self.arena);
        while (true) {
            const epos = self.curPos();
            const e = try self.parseExpr();
            if (containsAgg(e)) return self.fail(epos, "VALUES holds values, not aggregates", .{});
            const name = try std.fmt.allocPrint(self.arena, "column{d}", .{items.items.len + 1});
            try items.append(.{ .computed = .{ .name = name, .expr = e } });
            if (rows.items.len == 0) try names.append(try self.singleName(name));
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
        if (items.items.len != names.items.len)
            return self.fail(rpos, "each VALUES row holds {d} values, and this one holds {d}", .{ names.items.len, items.items.len });
        const row = try self.arena.alloc(*ast.Expr, items.items.len);
        for (items.items, row) |it, *e| e.* = it.computed.expr;
        try exprs.append(row);
        const st = try self.arena.dupe(ast.Stage, &.{
            .{ .node = .{ .read = .{ .connector = "unit", .form = .unit } }, .pos = rpos },
            .{ .node = .{ .select = try items.toOwnedSlice() }, .pos = rpos },
        });
        try rows.append(.{ .stages = st, .aliases = .{}, .union_branch = null, .out_keys = names.items });
        if (!self.eat(.comma)) break;
    }
    if (self.pending_bindings.items.len == bindings_before) {
        const st = try self.arena.dupe(ast.Stage, &.{.{ .node = .{ .read = .{ .connector = "unit", .form = .{ .values = try exprs.toOwnedSlice() } } }, .pos = pos }});
        return .{ .stages = st, .aliases = .{}, .union_branch = null, .out_keys = names.items };
    }
    if (rows.items.len == 1) return rows.items[0];
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    try self.appendUnion(rows.items, false, true, &stages, pos);
    return .{ .stages = try stages.toOwnedSlice(), .aliases = .{}, .union_branch = null, .out_keys = names.items };
}

/// `SELECT [DISTINCT [ON (cols)]] items FROM source [joins] [WHERE] [GROUP BY] [HAVING]`.
/// An ON splits at its ANDs: cross-side equalities are keys, right-only conditions narrow
/// the right side first, anything else filters the joined rows (inner joins only).
/// Without a key it all stays the join's condition, run as a nested-loop join.
/// `* [EXCEPT (..)] REPLACE (e AS c)` computes each `e` as a hidden column of the
/// select, which a `star_replace` select right after it, ahead of a DISTINCT, puts
/// in `c`'s place.
const comma_outer = "a {s} JOIN after a comma joins only the tables since the comma, which this list has no order for — put them in a subquery with the columns the query reads: `FROM a, (SELECT ... FROM b {s} JOIN c ON ...) q`";

pub fn parseSelectCore(self: *Parser) Error!Core {
    if (self.isKw("values") and self.peekTag() == .lparen) return parseValuesCore(self);
    if (self.parenQueryAhead()) return parseParenCore(self);
    const pos = self.curPos();
    const select_at = self.i;
    try self.expectKw("select");
    const out_names = self.top_names;
    self.top_names = .nested;
    var quals = std.array_list.Managed(Parser.QualRef).init(self.arena);
    const outer_quals = self.qual_sink;
    self.qual_sink = &quals;
    defer self.qual_sink = outer_quals;
    const outer_keys = self.key_aliases;
    self.key_aliases = null;
    defer self.key_aliases = outer_keys;
    var scope = Parser.CorrScope{ .scalars = .init(self.arena) };
    const outer_corr = self.corr;
    defer self.corr = outer_corr;

    var distinct = false;
    var distinct_on: ?[]ast.QualName = null;
    var distinct_drop: ?[]const ast.SelectItem = null;
    if (self.eatKw("distinct")) {
        distinct = true;
        if (self.eatKw("on")) {
            _ = try self.expect(.lparen);
            var cols = std.array_list.Managed(ast.QualName).init(self.arena);
            while (true) {
                const cpos = self.curPos();
                const q = try self.parseColRef();
                try self.noteQual(q, cpos);
                try cols.append(q);
                if (!self.eat(.comma)) break;
            }
            _ = try self.expect(.rparen);
            distinct_on = try cols.toOwnedSlice();
        }
    }

    const RawItem = union(enum) {
        item: ast.SelectItem,
        qstar: []const u8,
        win: usize,
    };
    var raw_items = std.array_list.Managed(RawItem).init(self.arena);
    var replaces = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    var expr_aliases = std.array_list.Managed(ExprAlias).init(self.arena);
    var win_calls = std.array_list.Managed(Parser.WinCall).init(self.arena);
    const outer_sink = self.win_sink;
    self.win_sink = &win_calls;
    defer self.win_sink = outer_sink;
    self.corr = &scope;
    while (true) {
        if (self.eat(.star)) {
            if (self.eatKw("except") or self.eatKw("exclude")) {
                _ = try self.expect(.lparen);
                var names = std.array_list.Managed([]const u8).init(self.arena);
                try names.append(try self.parseNameSegment());
                while (self.eat(.comma)) try names.append(try self.parseNameSegment());
                _ = try self.expect(.rparen);
                try raw_items.append(.{ .item = .{ .star_except = try names.toOwnedSlice() } });
            } else if (self.eatKw("rename")) {
                _ = try self.expect(.lparen);
                var rens = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
                while (true) {
                    const from = try self.expectIdent();
                    try self.expectKw("as");
                    const to = try self.expectIdent();
                    try rens.append(.{ .from = from, .to = to });
                    if (!self.eat(.comma)) break;
                }
                _ = try self.expect(.rparen);
                try raw_items.append(.{ .item = .{ .star_rename = try rens.toOwnedSlice() } });
            } else {
                try raw_items.append(.{ .item = .star });
            }
            const star_item = raw_items.items[raw_items.items.len - 1].item;
            if (star_item == .star_rename and self.isKw("replace") and self.peekTag() == .lparen)
                return self.fail(self.curPos(), "`* RENAME` and `* REPLACE` do not combine — rename in an outer SELECT", .{});
            if (self.isKw("replace") and self.peekTag() == .lparen) {
                _ = self.advance();
                _ = try self.expect(.lparen);
                while (true) {
                    const start = self.i;
                    const before = win_calls.items.len;
                    const e = try self.parseExpr();
                    const sy = try self.synthRange(start, self.i);
                    try self.expectKw("as");
                    const to = try self.expectIdent();
                    for (replaces.items) |r| if (std.mem.eql(u8, r.to, to))
                        return self.fail(self.curPos(), "`* REPLACE` replaces `{s}` twice", .{to});
                    const hidden = try std.fmt.allocPrint(self.arena, "\x00replace:{s}", .{to});
                    try replaces.append(.{ .from = hidden, .to = to });
                    if (e.* == .field and e.field.parts.len == 1 and win_calls.items.len == before + 1 and
                        std.mem.eql(u8, e.field.parts[0], win_calls.items[before].hidden))
                    {
                        win_calls.items[before].out = hidden;
                        try expr_aliases.append(.{ .synth = sy, .out = to });
                        try raw_items.append(.{ .win = before });
                    } else {
                        if (e.* != .field or e.field.dollar) {
                            var key = std.array_list.Managed(u8).init(self.arena);
                            const keyed = win_calls.items.len == before;
                            if (keyed) try self.exprKey(e, &key) else try key.appendSlice(sy);
                            try expr_aliases.append(.{ .synth = try key.toOwnedSlice(), .out = to, .expr = if (keyed) e else null });
                        }
                        try raw_items.append(.{ .item = .{ .computed = .{ .name = hidden, .expr = e } } });
                    }
                    if (!self.eat(.comma)) break;
                }
                _ = try self.expect(.rparen);
            }
        } else if (self.at(.ident) and self.peekTag() == .dot and
            self.i + 2 < self.toks.len and self.toks[self.i + 2].tag == .star)
        {
            const alias = self.advance().text;
            _ = self.advance();
            _ = self.advance();
            try raw_items.append(.{ .qstar = alias });
        } else {
            const start = self.i;
            const before = win_calls.items.len;
            const e = try self.parseExpr();
            if (e.* == .field and e.field.parts.len == 1 and win_calls.items.len == before + 1 and
                std.mem.eql(u8, e.field.parts[0], win_calls.items[before].hidden))
            {
                const sy = try self.synthRange(start, self.i);
                const out = (try self.itemAlias()) orelse win_calls.items[before].name;
                win_calls.items[before].out = out;
                try expr_aliases.append(.{ .synth = sy, .out = out });
                try raw_items.append(.{ .win = before });
                if (!self.eat(.comma)) break;
                continue;
            }
            const synth: ?[]const u8 = if (e.* == .field and !e.field.dollar) null else try self.synthRange(start, self.i);
            const name = try self.itemAlias();
            if (synth) |sy| {
                var key = std.array_list.Managed(u8).init(self.arena);
                const keyed = win_calls.items.len == before;
                if (keyed) try self.exprKey(e, &key) else try key.appendSlice(sy);
                try expr_aliases.append(.{ .synth = try key.toOwnedSlice(), .out = name orelse sy, .expr = if (keyed) e else null });
            }
            if (name) |n| {
                try raw_items.append(.{ .item = .{ .computed = .{ .name = n, .expr = e } } });
            } else if (e.* == .field and !e.field.dollar) {
                try raw_items.append(.{ .item = .{ .field = e.field } });
            } else {
                try raw_items.append(.{ .item = .{ .computed = .{ .name = synth.?, .expr = e } } });
            }
        }
        if (!self.eat(.comma)) break;
    }

    self.win_sink = null;
    self.corr = null;

    for (replaces.items) |r| for (raw_items.items) |ri| {
        const name = switch (ri) {
            .win => |wi| win_calls.items[wi].out orelse continue,
            .item => |it| if (it == .computed) it.computed.name else continue,
            .qstar => continue,
        };
        if (std.mem.eql(u8, name, r.to)) return self.fail(pos, "`* REPLACE` gives `{s}` a value, and another SELECT item is named `{s}` too — give that one a different alias", .{ name, name });
    };

    var aliases = AliasSet{};
    var read_hints = std.array_list.Managed(ast.Hint).init(self.arena);
    const sourced = self.eatKw("from");
    const from_pos = self.curPos();
    var turn = if (sourced) Comma.turn(self, quals.items.len) else null;
    const src: ast.Stage.Node = if (sourced)
        try self.parseFromSource(&aliases, &read_hints)
    else
        .{ .read = .{ .connector = "unit", .form = .unit } };

    while (true) {
        if (self.isKw("paginate")) {
            try self.parsePaginate(&read_hints);
        } else if (self.isKw("retry")) {
            try self.parseRetry(&read_hints);
        } else if (self.isKw("with") and self.peekTag() == .lparen) {
            _ = self.advance();
            try self.parseWithHints(&read_hints);
        } else break;
    }
    try self.settleExt(read_hints.items);

    if (self.tvf == null) if (perRowHint(read_hints.items)) |h| return self.perRowOnly(h);
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    try stages.append(.{ .node = src, .hints = try read_hints.toOwnedSlice(), .pos = pos });
    var key_cols = std.array_list.Managed([]const u8).init(self.arena);

    var listed = false;
    var part_at: usize = 0;
    var part_stages: usize = 0;
    var merged = std.array_list.Managed(Comma.Merged).init(self.arena);
    while (true) {
        const turned = if (turn) |*t| t.step(self, stages.items.len, quals.items.len, &aliases) else false;
        const comma = turned or self.at(.comma);
        listed = listed or comma;
        if (comma) {
            part_at = aliases.n;
            part_stages = stages.items.len;
        }
        const jk: ?ast.JoinKind = if (comma) .cross else if (self.cur().tag == .ident) join_words.get(self.cur().text) else null;
        if (!comma and self.isKw("natural"))
            return self.fail(self.curPos(), "NATURAL JOIN is not supported — name the shared columns: `JOIN t USING (a, b)`", .{});
        var kind = jk orelse break;
        if (listed and (kind == .right or kind == .full))
            return self.fail(self.curPos(), comma_outer, .{ if (kind == .right) "RIGHT" else "FULL", if (kind == .right) "RIGHT" else "FULL" });
        if (comma) {
            if (!turned) _ = self.advance();
        } else if (kind == .asof) {
            _ = self.advance();
            if (self.isKw("right") or self.isKw("full"))
                return self.fail(self.curPos(), "ASOF {s} JOIN is not supported — an ASOF join keeps its left rows: ASOF JOIN, or ASOF LEFT JOIN to keep those without a match", .{self.cur().text});
            if (self.eatKw("left")) {
                kind = .asof_left;
                _ = self.eatKw("outer");
            } else _ = self.eatKw("inner");
            try self.expectKw("join");
        } else {
            if (!self.isKw("join")) _ = self.advance();
            _ = self.eatKw("outer");
            try self.expectKw("join");
        }
        const jpos = self.curPos();
        const lateral = self.eatKw("lateral");
        if (lateral and (kind != .cross and kind != .inner and kind != .left))
            return self.fail(jpos, "LATERAL joins are CROSS, INNER or LEFT", .{});
        if (lateral and !(self.at(.ident) and self.peekTag() == .lparen))
            return self.fail(self.curPos(), "JOIN LATERAL takes a table function call — `JOIN LATERAL f(o.col) x`", .{});
        var lateral_keys: []const LateralKey = &.{};
        if (kind == .cross and self.isKw("unnest")) {
            _ = self.advance();
            _ = try self.expect(.lparen);
            var col: ast.QualName = undefined;
            var arg: ?*ast.Expr = null;
            var delim: ?[]const u8 = null;
            var json = false;
            if (self.isKw("json_each") and self.peekTag() == .lparen) {
                _ = self.advance();
                _ = try self.expect(.lparen);
                arg = try self.parseExpr();
                _ = try self.expect(.rparen);
                json = true;
            } else if (self.isKw("split") and self.peekTag() == .lparen) {
                _ = self.advance();
                _ = try self.expect(.lparen);
                arg = try self.parseExpr();
                _ = try self.expect(.comma);
                const dpos = self.curPos();
                const dt = try self.expect(.string);
                if (dt.text.len == 0) return self.fail(dpos, "SPLIT needs a non-empty delimiter", .{});
                delim = dt.text;
                _ = try self.expect(.rparen);
            } else if (self.at(.ident) and self.peekTag() == .lparen) {
                arg = try self.parseExpr();
            } else {
                col = try self.unnestCol();
            }
            if (arg) |e| if (!unnestsColumn(e)) {
                const hidden = try std.fmt.allocPrint(self.arena, "\x00unnest{d}", .{stages.items.len});
                const items = try self.arena.dupe(ast.SelectItem, &.{ .star, .{ .computed = .{ .name = hidden, .expr = try self.stripExpr(e, &aliases) } } });
                try stages.append(.{ .node = .{ .select = items }, .pos = jpos });
                _ = try self.expect(.rparen);
                const as_name = try unnestAlias(self, &aliases) orelse "unnest";
                try stages.append(.{ .node = .{ .explode = .{ .field = hidden, .as_name = as_name, .delim = delim, .json = json } }, .pos = jpos });
                continue;
            } else {
                col = e.field;
            };
            col = stripQual(col, &aliases);
            _ = try self.expect(.rparen);
            const as_name = try unnestAlias(self, &aliases);
            try stages.append(.{
                .node = .{ .explode = .{ .field = col.parts[col.parts.len - 1], .rel = if (col.parts.len > 1) col.parts[col.parts.len - 2] else "", .as_name = as_name, .delim = delim, .json = json } },
                .hints = &.{},
                .pos = jpos,
            });
            continue;
        }
        var jalias: ?[]const u8 = null;
        var read_join_hints: []const ast.Hint = &.{};
        var binding: []const u8 = undefined;
        var bpos: Pos = undefined;
        var own: []const u8 = "";
        const reads = self.at(.string) or
            (self.isKw("identifier") and self.peekTag() == .lparen) or
            (self.at(.ident) and self.peekTag() == .dot and !self.isLet(self.cur().text));
        if (self.at(.lparen) or reads) {
            const d = if (reads) try self.parseJoinRead() else try self.parseDerivedTable();
            binding = d.binding;
            jalias = d.alias;
            bpos = d.alias_pos;
            read_join_hints = d.join_hints;
            own = d.own;
        } else {
            binding = try self.expectIdent();
            bpos = self.prevPos();
            const written = binding;
            self.eatAliasAs();
            const has_alias = self.at(.lparen) or self.atAlias();
            if (self.at(.lparen)) {
                binding = try self.scopedFn(binding, bpos);
                const call = try self.callTableFn(binding, bpos, if (lateral) .lateral else .join);
                if (call.lookup != null and (kind == .asof or kind == .asof_left))
                    return self.fail(bpos, "an ASOF JOIN's right side is a table, a CTE or a subquery, not the lookup `{s}(...)`", .{written});
                if (call.lookup) |lk| {
                    self.eatAliasAs();
                    try lookupJoin(self, &stages, &aliases, lk, if (self.atAlias()) self.advance().text else written, kind == .left, jpos);
                    continue;
                }
                binding = call.binding;
                lateral_keys = call.keys;
                if (!self.atAlias()) jalias = written;
            } else if (if (self.tvf) |f| f.cte(binding) else null) |bname| {
                binding = bname;
                if (!has_alias) jalias = written;
            } else if (!self.isLet(binding)) {
                const named = if (self.scopes.len > 0) (self.resolveName(.func, binding, bpos.file) orelse binding) else binding;
                const fd = self.findView(named) orelse return self.fail(jpos, "JOIN right side `{s}` must be a WITH-defined CTE or a view", .{binding});
                binding = (try self.readView(fd, bpos)).binding;
                if (!has_alias) jalias = written;
            }
        }
        if (jalias) |ja| {
            try self.claimAlias(&aliases, ja, bpos, .right);
        } else if (self.atAlias()) {
            jalias = self.advance().text;
            try self.claimAlias(&aliases, jalias.?, self.prevPos(), .right);
        } else if (own.len > 0 and !aliases.knows(own)) {
            jalias = own;
            try self.claimAlias(&aliases, own, bpos, .right);
        } else try self.claimAlias(&aliases, binding, bpos, .reserved);
        var left_keys = std.array_list.Managed(ast.QualName).init(self.arena);
        var right_keys = std.array_list.Managed(ast.QualName).init(self.arena);
        var pins = std.array_list.Managed(ast.KeyPin).init(self.arena);
        var post_filters = std.array_list.Managed(*ast.Expr).init(self.arena);
        var left_computed = std.array_list.Managed(ast.SelectItem).init(self.arena);
        var right_computed = std.array_list.Managed(ast.SelectItem).init(self.arena);
        var deferred = std.array_list.Managed(ast.DeferredKey).init(self.arena);
        var residual = std.array_list.Managed(*ast.Expr).init(self.arena);
        var using_sel: ?[]const ast.SelectItem = null;
        const part: ?Comma.Part = if (listed and kind != .cross) .{ .aliases = &aliases, .merged = &merged, .at = part_at, .stages = stages.items[part_stages..] } else null;
        const early = if (turn) |t| t.at == .before else false;
        const is_asof = kind == .asof or kind == .asof_left;
        var asof: ?ast.Asof = null;
        for (lateral_keys) |lk| {
            try left_keys.append(stripQual(lk.left, &aliases));
            try right_keys.append(try self.singleName(lk.right));
            try pins.append(.{ .left = true, .right = true });
        }
        if (lateral and lateral_keys.len > 0 and kind == .cross) kind = .inner;
        if (lateral and self.isKw("on") and self.peekTag() == .ident and eqlNoCase(self.peekTok().text, "true")) {
            _ = self.advance();
            _ = self.advance();
        } else if (lateral and lateral_keys.len > 0 and !self.isKw("on")) {} else if (kind == .cross) {
            if (self.isKw("on") or self.isKw("using"))
                return self.fail(self.curPos(), "CROSS JOIN takes no ON or USING clause — it pairs every row with every row", .{});
        } else if (self.eatKw("using")) {
            const u = try self.parseUsing(kind, binding, jpos, part, &left_keys, &right_keys);
            using_sel = u.select;
            if (jalias == null) jalias = binding;
            aliases.setUsing(jalias.?, u.keys);
            binding = u.binding;
            if (is_asof) asof = .{ .op = .ge, .left = left_keys.pop().?, .right = right_keys.pop().? };
        } else {
            if (!self.isKw("on"))
                return self.fail(self.curPos(), "expected `ON <column> = <column>` or `USING (<column>, ...)` after JOIN {s}", .{binding});
            const opos = self.advance();
            const rname = jalias orelse binding;
            const on = try self.parseExpr();
            var conj = std.array_list.Managed(*ast.Expr).init(self.arena);
            try ast.splitAnd(*ast.Expr, on, &conj);
            var narrow_l = std.array_list.Managed(*ast.Expr).init(self.arena);
            for (conj.items) |c| {
                if (ast.hasSearch(c)) {
                    if (turn != null) return self.fail(from_pos, Comma.no_order, .{ "`search`", "RIGHT or FULL JOIN" });
                    if (kind == .inner) {
                        try post_filters.append(c);
                    } else {
                        const e = try self.stripExpr(c, &aliases);
                        try residual.append(e);
                    }
                    continue;
                }
                if (is_asof and try asofIneq(self, c, rname, &aliases, &asof, &left_computed, &right_computed, &key_cols, .{ .line = opos.line, .col = opos.col, .file = opos.file })) continue;
                if (c.* == .binary and c.binary.op == .eq and c.binary.l.* == .field and c.binary.r.* == .field and
                    !c.binary.l.field.dollar and !c.binary.r.field.dollar and
                    !structish(c.binary.l.field, &aliases) and !structish(c.binary.r.field, &aliases))
                {
                    const a = c.binary.l.field;
                    const b = c.binary.r.field;
                    const sa = keySide(a, rname);
                    const sb = keySide(b, rname);
                    if (sa != sb or sa == .loose) {
                        const flip = sa == .right or sb == .left;
                        const l = if (flip) b else a;
                        const r = if (flip) a else b;
                        try left_keys.append(stripQual(l, &aliases));
                        try right_keys.append(if (r.parts.len < 2) stripQual(r, &aliases) else stripPrefix(r, rname));
                        try pins.append(.{ .left = keySide(l, rname) == .left, .right = keySide(r, rname) == .right });
                        continue;
                    }
                }
                if (c.* == .binary and c.binary.op == .eq) {
                    const sl = sidesOf(c.binary.l, rname);
                    const sr = sidesOf(c.binary.r, rname);
                    const l_left = sl.other and !sl.right;
                    const r_left = sr.other and !sr.right;
                    const l_right = sl.right and !sl.other;
                    const r_right = sr.right and !sr.other;
                    if ((l_left and r_right) or (l_right and r_left)) {
                        const le = if (l_left) c.binary.l else c.binary.r;
                        const re = if (l_left) c.binary.r else c.binary.l;
                        if (!(le.* == .field and !structish(le.field, &aliases)) and hasFieldOf(le, false)) {
                            const ln = try self.freshName("__jk{d}");
                            const rn = try self.freshName("__jk{d}");
                            try deferred.append(.{
                                .a = try self.stripExpr(le, &aliases),
                                .b = try self.stripRightExpr(re, rname),
                                .left_name = ln,
                                .right_name = rn,
                                .pos = .{ .line = opos.line, .col = opos.col, .file = opos.file },
                                .a_left = hasFieldOf(le, true),
                                .b_right = true,
                            });
                            try key_cols.append(ln);
                            try key_cols.append(rn);
                            continue;
                        }
                        try pins.append(.{ .left = le.* != .field or le.field.parts.len > 1, .right = true });
                        if (le.* == .field and !structish(le.field, &aliases)) {
                            try left_keys.append(stripQual(le.field, &aliases));
                        } else {
                            const k = try self.freshName("__jk{d}");
                            try left_computed.append(.{ .computed = .{ .name = k, .expr = try self.stripExpr(le, &aliases) } });
                            try key_cols.append(k);
                            try left_keys.append(try self.singleName(k));
                        }
                        if (re.* == .field and !structish(re.field, &aliases)) {
                            try right_keys.append(stripPrefix(re.field, rname));
                        } else {
                            const k = try self.freshName("__jk{d}");
                            try right_computed.append(.{ .computed = .{ .name = k, .expr = try self.stripRightExpr(re, rname) } });
                            try key_cols.append(k);
                            try right_keys.append(try self.singleName(k));
                        }
                        continue;
                    }
                    if (!sl.right and !sr.right and sl.other and sr.other and
                        (hasFieldOf(c.binary.l, false) or hasFieldOf(c.binary.r, false)))
                    {
                        const ln = try self.freshName("__jk{d}");
                        const rn = try self.freshName("__jk{d}");
                        try deferred.append(.{
                            .a = try self.stripExpr(c.binary.l, &aliases),
                            .b = try self.stripExpr(c.binary.r, &aliases),
                            .left_name = ln,
                            .right_name = rn,
                            .pos = .{ .line = opos.line, .col = opos.col, .file = opos.file },
                            .a_left = hasFieldOf(c.binary.l, true),
                            .b_left = hasFieldOf(c.binary.r, true),
                        });
                        try key_cols.append(ln);
                        try key_cols.append(rn);
                        continue;
                    }
                }
                const right_only = !sidesOf(c, rname).other;
                if (right_only and (kind == .inner or kind == .left or is_asof)) {
                    const e = try self.stripRightExpr(c, rname);
                    try narrow_l.append(e);
                } else if ((kind == .inner and !early) or (kind == .asof and !sidesOf(c, rname).right and !hasFieldOf(c, false))) {
                    try post_filters.append(c);
                } else {
                    const e = try self.stripExpr(c, &aliases);
                    try residual.append(e);
                }
            }
            if (is_asof and asof == null)
                return self.fail(.{ .line = opos.line, .col = opos.col, .file = opos.file }, "ASOF JOIN needs one inequality between a left and a right value in its ON, the right one written with its table: `ON a.k = {s}.k AND a.t >= {s}.t`", .{ rname, rname });
            if (!is_asof and left_keys.items.len == 0 and deferred.items.len == 0) {
                for (post_filters.items) |c| {
                    const e = try self.stripExpr(c, &aliases);
                    try residual.append(e);
                }
                post_filters.clearRetainingCapacity();
            }
            const narrow = try self.andAll(narrow_l.items);
            if (narrow != null or right_computed.items.len > 0) {
                const name = try self.freshName("__derived{d}_on");
                var st = std.array_list.Managed(ast.Stage).init(self.arena);
                try st.append(.{ .node = .{ .ref = binding }, .pos = jpos });
                if (narrow) |n| try st.append(.{ .node = .{ .filter = n }, .pos = jpos });
                if (right_computed.items.len > 0) {
                    try right_computed.insert(0, .star);
                    try st.append(.{ .node = .{ .select = try right_computed.toOwnedSlice() }, .pos = jpos });
                }
                try self.bindHidden(name, try st.toOwnedSlice(), jpos);
                if (jalias == null) jalias = binding;
                binding = name;
            }
            if (left_computed.items.len > 0) {
                try left_computed.insert(0, .star);
                try stages.append(.{ .node = .{ .select = try left_computed.toOwnedSlice() }, .pos = jpos });
            }
        }
        var jhints = std.array_list.Managed(ast.Hint).init(self.arena);
        try jhints.appendSlice(read_join_hints);
        if (self.isKw("with") and self.peekTag() == .lparen) {
            _ = self.advance();
            try self.parseWithHints(&jhints);
        }
        try stages.append(.{
            .node = .{ .join = .{
                .kind = kind,
                .binding = binding,
                .alias = jalias orelse binding,
                .left_keys = try left_keys.toOwnedSlice(),
                .right_keys = try right_keys.toOwnedSlice(),
                .pins = try pins.toOwnedSlice(),
                .deferred = try deferred.toOwnedSlice(),
                .residual = try self.andAll(residual.items),
                .asof = asof,
                .turned = turn != null,
                .near = if (part) |p| try p.near(self) else &.{},
            } },
            .hints = try jhints.toOwnedSlice(),
            .pos = jpos,
        });
        for (post_filters.items) |c| {
            const e = try self.stripExpr(c, &aliases);
            try stages.append(.{ .node = .{ .filter = e }, .pos = jpos });
        }
        post_filters.clearRetainingCapacity();
        if (using_sel) |items| try stages.append(.{ .node = .{ .select = items }, .pos = jpos });
    }

    const pivots = self.isKw("pivot") or self.isKw("unpivot");
    while (self.isKw("pivot") or self.isKw("unpivot")) {
        if (self.isKw("pivot")) try parsePivot(self, &stages, &aliases) else try parseUnpivot(self, &stages, &aliases);
    }

    const from_end = stages.items.len;
    const turned_list = if (turn) |t| t.at == .after else false;
    if (turned_list) {
        const t = turn.?;
        if (t.stranger(quals.items, &aliases)) |r|
            return self.fail(r.pos, "`{s}.{s}` is of a table on the other side of a comma, which a JOIN's ON does not see — test it in the WHERE", .{ r.q.parts[0], r.q.last() });
        const form: ?[]const u8 = for (raw_items.items) |ri| {
            if (ri == .item) switch (ri.item) {
                .star_except => break "`* EXCEPT`",
                .star_rename => break "`* RENAME`",
                else => {},
            };
        } else if (replaces.items.len > 0)
            "`* REPLACE`"
        else if (Comma.searches(self.toks, select_at, t.list) or Comma.searches(self.toks, self.i, self.toks.len))
            "`search`"
        else
            null;
        if (form) |f| return self.fail(from_pos, Comma.no_order, .{ f, "RIGHT or FULL JOIN" });
        aliases.sides = try std.mem.concat(self.arena, []const u8, &.{ try aliases.rights(self.arena), &.{aliases.head()} });
    }

    var corr_hidden = std.array_list.Managed([]const u8).init(self.arena);
    {
        var fpos = pos;
        var remaining: ?*ast.Expr = null;
        const sj_base = self.pending_semijoins.items.len;
        if (self.eatKw("where")) {
            fpos = self.curPos();
            self.in_where = true;
            self.corr = &scope;
            const written = try self.parseExpr();
            self.in_where = false;
            self.corr = null;
            var reuse = Reuse{ .p = self };
            for (raw_items.items) |ri| if (ri == .item and ri.item == .computed) {
                const c = ri.item.computed;
                if (containsAgg(c.expr) or Window.refsWindow(c.expr, win_calls.items) or readsScalar(c.expr, scope.scalars.items)) continue;
                try reuse.note(c.name, try reuse.in(c.expr));
            };
            const raw = try reuse.in(written);
            remaining = if (self.pending_semijoins.items.len > sj_base)
                try self.liftSemiJoins(raw, fpos)
            else
                raw;
        }
        const where_at = stages.items.len;
        try Correlate.lowerWhere(self, &stages, &aliases, remaining, fpos, sj_base, scope.scalars.items, &corr_hidden, &key_cols);
        try sinkPastUnnests(self, &stages, where_at);
    }
    const where_end = stages.items.len + @intFromBool(key_cols.items.len > 0);
    if (key_cols.items.len > 0) {
        const drop = try self.arena.dupe(ast.SelectItem, &.{.{ .star_except = try key_cols.toOwnedSlice() }});
        try stages.append(.{ .node = .{ .select = drop }, .pos = pos });
    }

    self.key_aliases = &aliases;
    for (expr_aliases.items) |*m| if (m.expr) |e| {
        var key = std.array_list.Managed(u8).init(self.arena);
        try self.exprKey(e, &key);
        m.synth = try key.toOwnedSlice();
    };

    var dups = std.array_list.Managed(Parser.DupName).init(self.arena);
    var renamed = std.array_list.Managed([2][]const u8).init(self.arena);
    try nameRepeats(self, out_names, raw_items.items, expr_aliases.items, win_calls.items, &aliases, &dups, &renamed, pos);

    var out_keys: ?[]const ast.QualName = null;
    var final_names: ?[]const ast.SelectItem = null;
    {
        var keys = std.array_list.Managed(ast.QualName).init(self.arena);
        var shown = std.array_list.Managed(ast.SelectItem).init(self.arena);
        var all = true;
        for (raw_items.items) |ri| {
            const k: ast.QualName = switch (ri) {
                .win => |wi| try self.singleName(win_calls.items[wi].out.?),
                .qstar => {
                    all = false;
                    continue;
                },
                .item => |it| switch (it) {
                    .field => |f| f,
                    .computed => |c| try self.singleName(c.name),
                    .star, .star_except, .star_rename, .star_replace, .star_of => {
                        all = false;
                        continue;
                    },
                },
            };
            try keys.append(k);
            try shown.append(if (ri == .item and ri.item == .field)
                .{ .field = stripQual(k, &aliases) }
            else
                .{ .computed = .{ .name = k.parts[0], .expr = try self.mk(.null_lit) } });
        }
        if (all) out_keys = try keys.toOwnedSlice();
        if (all and renamed.items.len > 0) {
            nameApart(self.arena, shown.items) catch return error.OutOfMemory;
            const fin = keepOutputs(self.arena, shown.items) catch return error.OutOfMemory;
            const restored = try self.arena.dupe(ast.SelectItem, fin);
            for (restored) |*it| for (renamed.items) |r| {
                if (it.* == .field and it.field.parts.len == 1 and std.mem.eql(u8, it.field.parts[0], r[0])) {
                    const e = try self.mk(.{ .field = it.field });
                    it.* = .{ .computed = .{ .name = r[1], .expr = e } };
                }
            };
            final_names = restored;
        }
    }

    var group: []const ast.QualName = &.{};
    var group_hidden = std.array_list.Managed(ast.SelectItem).init(self.arena);
    var input_named = std.array_list.Managed([]const u8).init(self.arena);
    var made_keys = std.array_list.Managed([]const u8).init(self.arena);
    var own_keys = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    var grouping_sets: ?KeySets = null;
    var star_groups = false;
    const group_pos = self.curPos();
    if (self.eatKw("group")) {
        try self.expectKw("by");
        var keys = std.array_list.Managed(ast.QualName).init(self.arena);
        const Shown = struct { at: usize, item: usize };
        const Const = struct { name: []const u8, expr: *ast.Expr };
        const Keys = struct {
            p: *Parser,
            raw: @TypeOf(&raw_items),
            aliases: *AliasSet,
            dups: []const Parser.DupName,
            hidden: *std.array_list.Managed(ast.SelectItem),
            input_named: *std.array_list.Managed([]const u8),
            expr_aliases: @TypeOf(&expr_aliases),
            keys: *std.array_list.Managed(ast.QualName),
            /// Each key as written, when that was a column with its table.
            written: *std.array_list.Managed(?ast.QualName),
            /// What each key computes, when it goes by the alias of the SELECT item that does.
            made: *std.array_list.Managed(?*ast.Expr),
            /// Keys written as a bare name an item has for its alias, which may be a column's.
            loose: *std.array_list.Managed([]const u8),
            /// Those whose item is a constant (`fixedValue`), which the plan can tell from a column of the
            /// name: the item shows the constant whichever of the two the groups are by, but
            /// where a grouping set may leave the key out.
            consts: *std.array_list.Managed(Const),
            /// Those of them whose item only shows a column.
            shown: *std.array_list.Managed(Shown),
            /// The SELECT item each key that is a column stands for, the first that shows it
            /// where the column is written out; null where none does.
            from: *std.array_list.Managed(?usize),

            /// One key expression, its place in `keys`; a key named twice keeps one.
            pub fn parse(k: @This()) Error!usize {
                const self_ = k.p;
                const gpos = self_.curPos();
                const ge = try self_.parseExpr();
                if (ge.* == .int_lit) return k.position(ge.int_lit, gpos);
                var q: ast.QualName = undefined;
                if (ge.* == .field and !structish(ge.field, k.aliases)) {
                    if (ge.field.parts.len == 1) {
                        const n = ge.field.parts[0];
                        switch (try groupNameHome(self_, k.raw.items, n, k.aliases)) {
                            .input => {},
                            .input_under_alias => try k.input_named.append(n),
                            .alias => {
                                try unambiguous(self_, k.dups, n, "GROUP BY", gpos);
                                for (k.raw.items, 0..) |ri, i| if (ri == .item and ri.item == .computed and std.mem.eql(u8, ri.item.computed.name, n)) {
                                    if (shownColumn(ri.item.computed.expr, k.aliases) != null) return k.placeShown(stripQual(ge.field, k.aliases), i);
                                    if (fixedValue(ri.item.computed.expr)) try k.consts.append(.{ .name = n, .expr = ri.item.computed.expr });
                                };
                                try k.loose.append(n);
                                return k.placeColumn(ge.field);
                            },
                        }
                    } else if (try qualKeyShadowed(self_, k.raw.items, ge.field, k.aliases)) {
                        try k.input_named.append(ge.field.last());
                    }
                    for (k.raw.items, 0..) |ri, i| if (k.columnOf(ri)) |f| {
                        if (qualEql(stripQual(f, k.aliases), stripQual(ge.field, k.aliases))) return k.placeItem(i, ge.field);
                    };
                    return k.placeColumn(ge.field);
                } else {
                    if (containsAgg(ge)) return self_.fail(gpos, "GROUP BY cannot group on an aggregate", .{});
                    const b = try self_.bindName(ge, k.expr_aliases.items);
                    if (!b.item and !providesName(k.hidden.items, b.name)) try k.hidden.append(.{ .computed = .{ .name = b.name, .expr = try self_.stripExpr(ge, k.aliases) } });
                    q = try self_.singleName(b.name);
                    if (b.item) return k.placeMade(q, ge);
                }
                return k.place(q);
            }

            /// The SELECT item at position `n` (from 1) as a key, its place in `keys`.
            pub fn position(k: @This(), n: i64, gpos: ast.Pos) Error!usize {
                const self_ = k.p;
                if (n < 1 or n > @as(i64, @intCast(k.raw.items.len)))
                    return self_.fail(gpos, "GROUP BY position {d} is out of range", .{n});
                const ri = k.raw.items[@intCast(n - 1)];
                if (ri == .win) return self_.fail(gpos, "GROUP BY position {d} is a window function — group on it in an outer query", .{n});
                if (ri != .item) return self_.fail(gpos, "GROUP BY position {d} refers to `*`", .{n});
                if (k.columnOf(ri)) |f| return k.placeItem(@intCast(n - 1), f);
                switch (ri.item) {
                    .computed => |c| {
                        if (containsAgg(c.expr))
                            return self_.fail(gpos, "GROUP BY position {d} names the aggregate `{s}` — a position may only name a grouping key", .{ n, c.name });
                        return k.placeMade(try self_.singleName(c.name), c.expr);
                    },
                    else => return self_.fail(gpos, "GROUP BY position {d} refers to `*`", .{n}),
                }
            }

            /// The column a SELECT item shows and nothing more.
            fn columnOf(k: @This(), ri: RawItem) ?ast.QualName {
                return if (ri != .item) null else switch (ri.item) {
                    .field => |f| f,
                    .computed => |c| shownColumn(c.expr, k.aliases),
                    else => null,
                };
            }

            /// The key of SELECT item `n`, which shows the column `f`: that column, unless
            /// it is another item's key already. Each of the two is then a key of its own,
            /// as a grouping set may hold one without the other (`SELECT d AS s, d AS t ...
            /// GROUP BY ROLLUP (1, 2)`), and one goes by its item's alias.
            fn placeItem(k: @This(), n: usize, f: ast.QualName) Error!usize {
                const at = k.columnAt(f) orelse {
                    const new = try k.placeColumn(f);
                    k.from.items[new] = n;
                    return new;
                };
                const other = k.from.items[at] orelse n;
                if (other == n) return at;
                const it = k.raw.items[n].item;
                if (it == .computed) return k.placeMade(try k.p.singleName(it.computed.name), it.computed.expr);
                const o = k.raw.items[other].item;
                if (o != .computed) return at;
                k.keys.items[at] = try k.p.singleName(o.computed.name);
                k.made.items[at] = o.computed.expr;
                k.written.items[at] = null;
                k.from.items[at] = null;
                return k.placeItem(n, f);
            }

            /// The key a SELECT item called `q` computes as `e`, never a column of that name.
            fn placeMade(k: @This(), q: ast.QualName, e: *ast.Expr) Error!usize {
                for (k.keys.items, k.made.items, 0..) |have, m, i| if (m != null and qualEql(have, q)) return i;
                try k.keys.append(q);
                try k.written.append(null);
                try k.made.append(e);
                try k.from.append(null);
                return k.keys.items.len - 1;
            }

            /// The key written as `q`, the alias of item `item`, which shows a column under
            /// it: a key of its own beside the item that shows a column `q`.
            fn placeShown(k: @This(), q: ast.QualName, item: usize) Error!usize {
                for (k.shown.items) |sh| if (sh.item == item) return sh.at;
                const at = for (k.keys.items, k.made.items, k.from.items, 0..) |have, m, f, i| {
                    if (m == null and (f == null or k.written.items[i] != null) and qualEql(have, q)) break i;
                } else try k.add(q);
                try k.shown.append(.{ .at = at, .item = item });
                return at;
            }

            /// The key that is the column `f`, `f` as written, which SELECT item `n` shows
            /// when one does. A bare name an item has for its alias is not one yet, but for
            /// `f` written with its table.
            fn columnAt(k: @This(), f: ast.QualName) ?usize {
                const q = stripQual(f, k.aliases);
                for (k.keys.items, k.made.items, 0..) |have, m, i| if (m == null and qualEql(have, q)) {
                    const named = f.parts.len < 2 and for (k.shown.items) |sh| {
                        if (sh.at == i) break k.written.items[i] == null;
                    } else false;
                    if (!named) return i;
                };
                return null;
            }

            fn add(k: @This(), q: ast.QualName) Error!usize {
                try k.keys.append(q);
                try k.written.append(null);
                try k.made.append(null);
                try k.from.append(null);
                return k.keys.items.len - 1;
            }

            fn place(k: @This(), q: ast.QualName) Error!usize {
                return k.columnAt(q) orelse k.add(q);
            }

            fn placeColumn(k: @This(), f: ast.QualName) Error!usize {
                const at = k.columnAt(f) orelse try k.add(stripQual(f, k.aliases));
                if (f.parts.len > 1) k.written.items[at] = f;
                return at;
            }
        };
        var written = std.array_list.Managed(?ast.QualName).init(self.arena);
        var made = std.array_list.Managed(?*ast.Expr).init(self.arena);
        var loose = std.array_list.Managed([]const u8).init(self.arena);
        var shown = std.array_list.Managed(Shown).init(self.arena);
        var from = std.array_list.Managed(?usize).init(self.arena);
        var consts = std.array_list.Managed(Const).init(self.arena);
        const key_parser = Keys{ .written = &written, .made = &made, .loose = &loose, .consts = &consts, .shown = &shown, .from = &from, .p = self, .raw = &raw_items, .aliases = &aliases, .dups = dups.items, .hidden = &group_hidden, .input_named = &input_named, .expr_aliases = &expr_aliases, .keys = &keys };
        var plain = std.array_list.Managed(usize).init(self.arena);
        var factors = std.array_list.Managed(KeySets).init(self.arena);
        if (self.eatKw("all")) {
            for (raw_items.items, 1..) |ri, n| {
                if (ri == .qstar or (ri == .item and isStar(ri.item))) star_groups = true;
                if (ri != .item) continue;
                switch (ri.item) {
                    .field => {},
                    .computed => |c| if (containsAgg(c.expr) or self.constItemExpr(c.expr)) continue,
                    else => continue,
                }
                const at = try key_parser.position(@intCast(n), group_pos);
                if (std.mem.indexOfScalar(usize, plain.items, at) == null) try plain.append(at);
            }
        } else while (true) {
            if (atGroupingStart(self)) {
                try factors.append(try parseGroupingElement(self, key_parser));
            } else {
                const at = try key_parser.parse();
                if (std.mem.indexOfScalar(usize, plain.items, at) == null) try plain.append(at);
            }
            if (!self.eat(.comma)) break;
        }
        var either = std.array_list.Managed(ExprAlias).init(self.arena);
        var own_named = std.array_list.Managed([]const u8).init(self.arena);
        for (shown.items, 1..) |sh, n| {
            const name = keys.items[sh.at].last();
            const item = raw_items.items[sh.item].item.computed.expr;
            const col = stripQual(item.field, &aliases);
            const known = for (written.items) |w| {
                if (w) |q| if (std.mem.eql(u8, q.last(), name)) break true;
            } else false;
            if (known) {
                try input_named.append(name);
                continue;
            }
            const twice = for (keys.items, made.items, 0..) |k, m, i| {
                const open = for (shown.items[n..]) |later| {
                    if (later.at == i) break true;
                } else i == sh.at;
                if (!open and m == null and qualEql(k, col)) break i;
            } else null;
            if (twice != null and factors.items.len > 0) {
                try input_named.append(name);
                continue;
            }
            if (twice == null) {
                keys.items[sh.at] = col;
                written.items[sh.at] = if (item.field.parts.len > 1) item.field else null;
                from.items[sh.at] = sh.item;
                continue;
            }
            keys.items[sh.at] = try looseKey(self, raw_items.items, keys.items[sh.at], item, &group_hidden, &aliases);
            try either.append(.{ .synth = name, .out = name, .key = keys.items[sh.at] });
        }
        for (keys.items, made.items) |*k, m| if (m == null and k.parts.len == 1) {
            const item = for (keys.items, made.items) |o, e| {
                if (e != null and std.mem.eql(u8, o.last(), k.last())) break e.?;
            } else for (consts.items) |c| {
                if (factors.items.len == 0 and std.mem.eql(u8, c.name, k.last())) break c.expr;
            } else continue;
            if (!ast.nameIn(loose.items, k.last())) {
                try input_named.append(k.last());
                continue;
            }
            const name = k.last();
            k.* = try looseKey(self, raw_items.items, k.*, item, &group_hidden, &aliases);
            try either.append(.{ .synth = name, .out = name, .key = k.* });
            try own_named.append(name);
        };
        for (keys.items, made.items) |k, m| if (m == null and !ast.nameIn(loose.items, k.last()) and !ast.nameIn(input_named.items, k.last())) {
            for (raw_items.items) |ri| if (ri == .item and ri.item == .computed and std.mem.eql(u8, ri.item.computed.name, k.last())) {
                const col = shownColumn(ri.item.computed.expr, &aliases);
                if (col == null or !std.mem.eql(u8, col.?.last(), k.last())) try input_named.append(k.last());
                break;
            };
        };
        for (keys.items, made.items) |*k, m| if (m) |e| if (ast.nameIn(input_named.items, k.last()) or ast.nameIn(own_named.items, k.last())) {
            var hidden = (try self.bindName(e, &.{})).name;
            if (isGroupKey(keys.items, try self.singleName(hidden))) hidden = try self.freshName("__a{d}");
            try own_keys.append(.{ .from = k.last(), .to = hidden });
            if (!providesName(group_hidden.items, hidden)) try group_hidden.append(.{ .computed = .{ .name = hidden, .expr = try self.stripExpr(e, &aliases) } });
            k.* = try self.singleName(hidden);
        };
        if (factors.items.len > 0) grouping_sets = try crossSets(self, plain.items, factors.items, group_pos);
        for (keys.items, made.items) |k, m| if (m != null) try made_keys.append(k.last());
        try keysApart(self, keys.items, written.items, &group_hidden, &aliases);
        group = try keys.toOwnedSlice();
        if (input_named.items.len > 0) {
            var kept_aliases = std.array_list.Managed(ExprAlias).init(self.arena);
            for (expr_aliases.items) |m| if (!ast.nameIn(input_named.items, m.out)) try kept_aliases.append(m);
            expr_aliases = kept_aliases;
        }
        try expr_aliases.appendSlice(either.items);
        for (raw_items.items) |ri| if (ri == .item and ri.item == .computed) {
            const f = shownColumn(ri.item.computed.expr, &aliases) orelse continue;
            const key = (try apartKey(self, group, f)) orelse stripQual(f, &aliases);
            if (!isGroupKey(group, key)) continue;
            const name = ri.item.computed.name;
            try expr_aliases.append(.{ .synth = name, .out = name, .key = key });
        };
        var before = Reuse{ .p = self };
        for (raw_items.items) |*ri| if (ri.* == .item and ri.item == .computed) {
            const c = &ri.item.computed;
            if (containsAgg(c.expr) or Window.refsWindow(c.expr, win_calls.items)) continue;
            const own = try before.in(c.expr);
            if (isGroupKey(group, try self.singleName(c.name)) and !ast.nameIn(input_named.items, c.name)) c.expr = own;
            try before.note(c.name, own);
        };
        for (raw_items.items, 0..) |*ri, at| if (ri.* == .item and ri.item == .field) {
            const f = ri.item.field;
            if ((try apartKey(self, group, f)) == null) continue;
            const name = try nameBeside(self, raw_items.items, win_calls.items, at, f.last());
            ri.* = .{ .item = .{ .computed = .{ .name = name, .expr = try self.mk(.{ .field = f }) } } };
            if (out_keys) |outs| {
                const own = try self.arena.dupe(ast.QualName, outs);
                own[at] = try self.singleName(name);
                out_keys = own;
            }
            if (final_names) |fin| {
                const own = try self.arena.dupe(ast.SelectItem, fin);
                own[at] = .{ .field = try self.singleName(name) };
                final_names = own;
            }
        };
    }

    var having: ?*ast.Expr = null;
    if (self.eatKw("having")) having = try self.parseExpr();

    const real_keys = group;
    const grouping_used = try self.arena.alloc(bool, group.len);
    @memset(grouping_used, false);
    if (grouping_sets != null) {
        for (raw_items.items) |*ri| if (ri.* == .item and ri.item == .computed) {
            ri.item.computed.expr = try groupingCalls(self, ri.item.computed.expr, group, expr_aliases.items, grouping_used, group_pos);
        };
        if (having) |h| having = try groupingCalls(self, h, group, expr_aliases.items, grouping_used, group_pos);
        if (groupingAhead(self)) @memset(grouping_used, true);
    } else if (group.len > 0) {
        for (raw_items.items) |*ri| if (ri.* == .item and ri.item == .computed) {
            ri.item.computed.expr = try groupingZero(self, ri.item.computed.expr, group, expr_aliases.items, group_pos);
        };
        if (having) |h| having = try groupingZero(self, h, group, expr_aliases.items, group_pos);
    }

    var qualify: ?*ast.Expr = null;
    const qualify_pos = self.curPos();
    self.win_sink = &win_calls;
    if (self.eatKw("qualify")) qualify = try self.parseExpr();
    self.win_sink = null;

    var named = std.array_list.Managed(Parser.NamedWindow).init(self.arena);
    if (self.eatKw("window")) try self.parseWindowClause(&named);
    self.win_sink = &win_calls;
    if (qualify == null and self.eatKw("qualify")) qualify = try self.parseExpr();
    self.win_sink = null;
    const outer_end = self.core_end;
    self.core_end = self.i;
    defer self.core_end = outer_end;
    var reuse = Reuse{ .p = self };
    const aggregated = group.len > 0 or star_groups or having != null or for (raw_items.items) |ri| {
        if (ri == .item and ri.item == .computed and containsAgg(ri.item.computed.expr)) break true;
    } else false;
    if (!aggregated) for (raw_items.items) |*ri| if (ri.* == .item and ri.item == .computed) {
        const c = &ri.item.computed;
        c.expr = try reuse.in(c.expr);
        if (!Window.refsWindow(c.expr, win_calls.items)) try reuse.note(c.name, c.expr);
    };
    const specs = try self.arena.alloc(Window.Spec, win_calls.items.len);
    var win_own = std.array_list.Managed([]const u8).init(self.arena);
    for (win_calls.items, specs) |*c, *sp| {
        var r = try self.resolveSpec(c.spec, named.items, 0);
        try self.checkCall(c.*, r);
        if (reuse.items.items.len > 0) {
            if (c.arg) |a| c.arg = try reuse.inWindow(a);
            const by = try self.arena.dupe(*ast.Expr, r.partition);
            for (by) |*e| e.* = try reuse.inWindow(e.*);
            const along = try self.arena.dupe(Window.OrderExpr, r.order);
            for (along) |*k| k.e = try reuse.inWindow(k.e);
            r.partition = by;
            r.order = along;
        }
        if (c.arg) |a| try ownReads(self, a, &aliases, &win_own);
        for (r.partition) |e| try ownReads(self, e, &aliases, &win_own);
        for (r.order) |k| try ownReads(self, k.e, &aliases, &win_own);
        if (c.arg) |a| c.arg = try overGroups(self, try groupingIn(self, a, grouping_sets != null, group, expr_aliases.items, grouping_used, group_pos), aggregated and !star_groups, group, expr_aliases.items, &aliases, pos);
        const part = try self.arena.alloc(*ast.Expr, r.partition.len);
        for (r.partition, part) |e, *o| o.* = try overGroups(self, try groupingIn(self, e, grouping_sets != null, group, expr_aliases.items, grouping_used, group_pos), aggregated and !star_groups, group, expr_aliases.items, &aliases, pos);
        const ord = try self.arena.alloc(Window.OrderExpr, r.order.len);
        for (r.order, ord) |k, *o| o.* = .{ .e = try overGroups(self, try groupingIn(self, k.e, grouping_sets != null, group, expr_aliases.items, grouping_used, group_pos), aggregated and !star_groups, group, expr_aliases.items, &aliases, pos), .desc = k.desc, .nulls_first = k.nulls_first };
        sp.* = .{ .partition = part, .order = ord, .frame = r.frame, .pos = r.pos };
    }
    if (qualify) |q| qualify = try groupingIn(self, q, grouping_sets != null, group, expr_aliases.items, grouping_used, group_pos);
    if (grouping_sets != null) {
        var all = std.array_list.Managed(ast.QualName).init(self.arena);
        try all.appendSlice(group);
        for (group, grouping_used) |k, used| if (used) try all.append(try self.singleName(try groupingName(self, k)));
        group = try all.toOwnedSlice();
    }

    var lifted = false;
    const out_aliases = expr_aliases;
    const apart = if (star_groups) &.{} else try aggsApart(self, raw_items.items, group);
    if (apart.len > 0) {
        expr_aliases = std.array_list.Managed(ExprAlias).init(self.arena);
        for (out_aliases.items) |m| try expr_aliases.append(.{ .synth = m.synth, .out = nameApartFrom(apart, m.out), .key = m.key });
        lifted = true;
    }

    var items = std.array_list.Managed(ast.SelectItem).init(self.arena);
    var aggs = std.array_list.Managed(ast.AggItem).init(self.arena);
    var union_tag: ?[]const u8 = null;
    var union_tag_col: ?[]const u8 = null;
    var star_count: usize = 0;
    var post = std.array_list.Managed(ast.SelectItem).init(self.arena);
    var on_stripped: []bool = &.{};
    const on_written = try self.arena.dupe(ast.QualName, distinct_on orelse &.{});
    if (distinct_on) |on| {
        on_stripped = try self.arena.alloc(bool, on.len);
        for (on, on_stripped) |*k, *st| {
            if (try apartKey(self, group, k.*)) |key| {
                k.* = key;
                st.* = false;
                continue;
            }
            const sq = stripQual(k.*, &aliases);
            st.* = sq.parts.len < k.parts.len;
            k.* = sq;
        }
    }
    var win_post = std.array_list.Managed(usize).init(self.arena);
    var using_drop = std.array_list.Managed([]const u8).init(self.arena);
    var using_copies = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    var using_hidden = std.array_list.Managed([]const u8).init(self.arena);
    try aliases.usingCols(&using_drop, &using_copies, &using_hidden);
    try using_hidden.appendSlice(corr_hidden.items);
    const copy_names = using_hidden.items;
    for (raw_items.items) |*ri| if (ri.* == .item and ri.item == .field) {
        const q = ri.item.field;
        if (!q.dollar and q.parts.len == 2 and aliases.usingCopy(q.parts[0], q.parts[1]) != null)
            ri.* = .{ .item = .{ .computed = .{ .name = q.last(), .expr = try self.mk(.{ .field = q }) } } };
        if (structish(q, &aliases) and !std.mem.eql(u8, q.last(), "*"))
            ri.* = .{ .item = .{ .computed = .{ .name = q.last(), .expr = try self.mk(.{ .field = q }) } } };
    };
    for (raw_items.items) |ri| {
        switch (ri) {
            .win => |wi| try post.append(.{ .computed = .{ .name = win_calls.items[wi].out.?, .expr = try self.mk(.{ .field = try self.singleName(win_calls.items[wi].hidden) }) } }),
            .qstar => |alias| {
                if (!aliases.knows(alias)) {
                    const parts = try self.arena.dupe([]const u8, &.{ alias, "*" });
                    if (win_calls.items.len == 0) try items.append(.{ .field = .{ .parts = parts } }) else try starOnce(&items);
                    try post.append(.{ .field = .{ .parts = parts } });
                    continue;
                }
                const rights = try aliases.rights(self.arena);
                if (rights.len == 0) {
                    try items.append(.star);
                    try post.append(.star);
                    star_count += 1;
                } else {
                    const so: ast.SelectItem = .{ .star_of = .{ .rel = if (aliases.strips(alias)) "" else alias, .rights = rights, .drop = using_drop.items, .copies = using_copies.items } };
                    if (win_calls.items.len == 0) try items.append(so) else try starOnce(&items);
                    try post.append(so);
                }
            },
            .item => |it| switch (it) {
                .star => if (if (turned_list or (merged.items.len > 0 and !pivots))
                    try Comma.star(self, if (turned_list) turn else null, merged.items, stages.items[0..from_end], &aliases, copy_names)
                else
                    null) |own|
                {
                    if (win_calls.items.len == 0) try items.appendSlice(own) else try starOnce(&items);
                    try post.appendSlice(own);
                } else if (turned_list) {
                    return self.fail(from_pos, "an UNNEST or a lookup in a comma list with a RIGHT or FULL JOIN leaves no order for the columns of `*` — name the columns the query reads", .{});
                } else {
                    const all: ast.SelectItem = if (copy_names.len > 0) .{ .star_except = copy_names } else .star;
                    try items.append(all);
                    try post.append(all);
                    star_count += 1;
                },
                .star_except => |ex| {
                    const all: ast.SelectItem = .{ .star_except = try std.mem.concat(self.arena, []const u8, &.{ ex, copy_names }) };
                    try items.append(all);
                    try post.append(all);
                },
                .star_rename, .star_replace, .star_of => {
                    if (it == .star_rename and copy_names.len > 0) {
                        const drop = try self.arena.dupe(ast.SelectItem, &.{.{ .star_except = copy_names }});
                        try stages.append(.{ .node = .{ .select = drop }, .pos = pos });
                    }
                    try items.append(it);
                    try post.append(it);
                },
                .field => |q| {
                    const stripped_q = stripQual(q, &aliases);
                    try items.append(.{ .field = stripped_q });
                    if (win_calls.items.len > 0 and group.len == 0) try nameApart(self.arena, items.items);
                    try post.append(.{ .field = try self.singleName(itemLabel(items.items[items.items.len - 1])) });
                },
                .computed => |c| {
                    if (c.expr.* == .field) if (try apartKey(self, group, c.expr.field)) |k| {
                        try post.append(.{ .computed = .{ .name = c.name, .expr = try self.mk(.{ .field = k }) } });
                        lifted = true;
                        continue;
                    };
                    const stripped = try self.stripExpr(c.expr, &aliases);
                    if (Window.refsWindow(stripped, win_calls.items)) {
                        try ownReads(self, c.expr, &aliases, &win_own);
                        try win_post.append(post.items.len);
                        try post.append(.{ .computed = .{ .name = c.name, .expr = stripped } });
                        continue;
                    }
                    if (stripped.* == .call) {
                        if (aggregates.lookup(stripped.call.name)) |f| {
                            const out = nameApartFrom(apart, c.name);
                            const lifted_already = for (aggs.items) |have| {
                                if (std.mem.eql(u8, have.name, out) and have.func == f and have.distinct == stripped.call.distinct) break true;
                            } else false;
                            if (!lifted_already)
                                try aggs.append(.{ .name = out, .func = f, .arg = aggregates.itemArg(f, stripped.call.distinct, stripped.call.args), .distinct = stripped.call.distinct });
                            const at = try self.singleName(out);
                            try post.append(if (out.ptr == c.name.ptr) .{ .field = at } else .{ .computed = .{ .name = c.name, .expr = try self.mk(.{ .field = at }) } });
                            continue;
                        }
                    }
                    if (containsAgg(stripped)) {
                        const keyed = try overKeys(self, c.expr, star_groups, group, expr_aliases.items, &aliases, pos);
                        const outer = try self.liftAggs(keyed, &aggs, expr_aliases.items, pos);
                        if (!star_groups) try self.groupedOnly(outer, group, aggs.items, &.{}, pos);
                        try post.append(.{ .computed = .{ .name = c.name, .expr = outer } });
                        lifted = true;
                        continue;
                    }
                    if (stripped.* == .field and !ast.nameIn(made_keys.items, c.name) and isGroupKey(group, stripped.field) and !aliasTakes(raw_items.items, input_named.items, stripped.field, &aliases)) {
                        try post.append(.{ .computed = .{ .name = c.name, .expr = stripped } });
                        lifted = true;
                        continue;
                    }
                    if (for (own_keys.items) |k| {
                        if (std.mem.eql(u8, k.from, c.name)) break k.to;
                    } else null) |own| {
                        try post.append(.{ .computed = .{ .name = c.name, .expr = try self.mk(.{ .field = try self.singleName(own) }) } });
                        lifted = true;
                        continue;
                    }
                    if (ast.nameIn(input_named.items, c.name) and self.constItemExpr(stripped)) {
                        try post.append(.{ .computed = .{ .name = c.name, .expr = stripped } });
                        lifted = true;
                        continue;
                    }
                    if (group.len > 0 and (!isGroupKey(group, try self.singleName(c.name)) or ast.nameIn(input_named.items, c.name)) and !self.constItemExpr(stripped)) {
                        const keyed = try self.groupedRefs(c.expr, group, expr_aliases.items, &aliases, pos);
                        try self.groupedOnly(keyed, group, aggs.items, &.{}, pos);
                        try post.append(.{ .computed = .{ .name = c.name, .expr = keyed } });
                        lifted = true;
                        continue;
                    }
                    if (stripped.* == .str_lit and union_tag == null) {
                        union_tag = stripped.str_lit;
                        union_tag_col = c.name;
                    }
                    try items.append(.{ .computed = .{ .name = c.name, .expr = stripped } });
                    try post.append(.{ .field = try self.singleName(c.name) });
                },
            },
        }
    }

    if (qualify) |q| {
        const named_out = try qualifyNames(self, q, win_calls.items, post.items);
        try ownReads(self, named_out, &aliases, &win_own);
        qualify = try overGroups(self, named_out, aggregated and !star_groups, group, expr_aliases.items, &aliases, pos);
        if (!Window.refsWindow(qualify.?, win_calls.items))
            return self.fail(qualify_pos, "QUALIFY filters on a window function's result, and this one names none — use WHERE or HAVING", .{});
    }
    for (aggs.items) |a| if (a.arg) |arg| if (Window.refsWindow(arg, win_calls.items))
        return self.fail(pos, "an aggregate cannot take a window function's result — compute the window in a derived table or CTE first", .{});
    if (star_groups and turned_list) return self.fail(from_pos, Comma.no_order, .{ "`GROUP BY ALL` over `*`", "RIGHT or FULL JOIN" });
    if (star_groups and win_calls.items.len > 0)
        return self.fail(group_pos, "GROUP BY ALL over `*` takes no window function beside it — compute the window over a derived table of the groups", .{});
    var agg_mode = aggs.items.len > 0 or group.len > 0 or star_groups;
    if (!agg_mode) {
        for (win_post.items) |at| {
            if (containsAgg(post.items[at].computed.expr)) agg_mode = true;
        }
        if (qualify) |q| if (containsAgg(q)) {
            agg_mode = true;
        };
        for (win_calls.items, specs) |c, sp| {
            if (c.arg) |a| if (containsAgg(a)) {
                agg_mode = true;
            };
            for (sp.partition) |e| if (containsAgg(e)) {
                agg_mode = true;
            };
            for (sp.order) |k| if (containsAgg(k.e)) {
                agg_mode = true;
            };
        }
    }
    if (agg_mode and win_calls.items.len > 0) {
        const L = struct {
            fn lift(p: *Parser, e: *ast.Expr, a: *std.array_list.Managed(ast.AggItem), m: []const ExprAlias, at: Pos) Error!*ast.Expr {
                return if (containsAgg(e)) p.liftAggs(e, a, m, at) else e;
            }
        };
        const ea = expr_aliases.items;
        for (win_post.items) |at| {
            const it = &post.items[at].computed;
            it.expr = try L.lift(self, try self.groupKeyRefs(it.expr, group, ea), &aggs, ea, pos);
            lifted = true;
        }
        if (qualify) |q| {
            qualify = try L.lift(self, try self.groupKeyRefs(q, group, ea), &aggs, ea, pos);
            lifted = true;
        }
        for (win_calls.items, specs) |*c, *sp| {
            if (c.arg) |a| c.arg = try L.lift(self, try self.groupKeyRefs(a, group, ea), &aggs, ea, pos);
            const part = try self.arena.dupe(*ast.Expr, sp.partition);
            for (part) |*e| e.* = try L.lift(self, try self.groupKeyRefs(e.*, group, ea), &aggs, ea, pos);
            const ord = try self.arena.dupe(Window.OrderExpr, sp.order);
            for (ord) |*k| k.e = try L.lift(self, try self.groupKeyRefs(k.e, group, ea), &aggs, ea, pos);
            sp.partition = part;
            sp.order = ord;
        }
        for (aggs.items) |a| if (a.arg) |arg| if (Window.refsWindow(arg, win_calls.items))
            return self.fail(pos, "an aggregate cannot take a window function's result — compute the window in a derived table or CTE first", .{});
        for (win_post.items) |at| try self.groupedOnly(post.items[at].computed.expr, group, aggs.items, win_calls.items, pos);
        if (qualify) |q| try self.groupedOnly(q, group, aggs.items, win_calls.items, pos);
        for (win_calls.items, specs) |c, sp| {
            if (c.arg) |a| try self.groupedOnly(a, group, aggs.items, win_calls.items, pos);
            for (sp.partition) |e| try self.groupedOnly(e, group, aggs.items, win_calls.items, pos);
            for (sp.order) |k| try self.groupedOnly(k.e, group, aggs.items, win_calls.items, pos);
        }
    }

    var having_filter: ?*ast.Expr = null;
    if (agg_mode) planned: {
        if (having) |h| {
            const before = aggs.items.len;
            having_filter = try self.liftAggs(try overKeys(self, h, star_groups, group, expr_aliases.items, &aliases, pos), &aggs, expr_aliases.items, pos);
            if (aggs.items.len > before) lifted = true;
        }
        if (aggs.items.len == 0 and win_calls.items.len == 0)
            return self.fail(pos, "GROUP BY without aggregate functions in SELECT or HAVING{s}", .{if (star_groups) " — SELECT DISTINCT * gives each different row once" else ""});
        for (aggs.items) |a| {
            if (a.distinct and a.func != .count and a.func != .array_agg and a.func != .string_agg)
                return self.fail(pos, "DISTINCT is only supported inside COUNT, ARRAY_AGG and STRING_AGG", .{});
        }
        if (star_groups) {
            try starGroups(self, &stages, .{ .items = items.items, .aggs = aggs.items, .replaces = replaces.items, .having = having_filter, .post = post.items, .lifted = lifted, .pos = pos });
            break :planned;
        }

        try items.appendSlice(group_hidden.items);
        var needs_pre = false;
        for (group) |k| {
            for (items.items) |it| {
                if (it == .computed and k.parts.len == 1 and std.mem.eql(u8, it.computed.name, k.parts[0]))
                    needs_pre = true;
            }
        }
        var kept = std.array_list.Managed(ast.SelectItem).init(self.arena);
        for (items.items) |it| {
            switch (it) {
                .star, .star_except, .star_rename, .star_replace, .star_of => if (needs_pre)
                    return self.fail(pos, "`*` cannot be combined with a computed GROUP BY key", .{}),
                .computed => |c| {
                    if (isGroupKey(group, try self.singleName(c.name))) {
                        try kept.append(it);
                        continue;
                    }
                    if (self.constItemExpr(c.expr)) {
                        try self.repointPostItem(&post, c.name, c.expr);
                        lifted = true;
                        continue;
                    }
                },
                .field => |f| if (isGroupKey(group, f)) {
                    try kept.append(it);
                    continue;
                },
            }
            return self.fail(itemPos(it) orelse pos, "`{s}` is neither an aggregate nor a grouping key — wrap it in an aggregate, or name it in GROUP BY", .{itemLabel(it)});
        }
        if (needs_pre) {
            for (real_keys) |q| {
                const have = for (kept.items) |it| {
                    if (it == .field and qualEql(it.field, q)) break true;
                    if (q.parts.len == 1 and std.mem.eql(u8, itemLabel(it), q.last())) break true;
                } else false;
                if (!have) try kept.append(.{ .field = q });
            }
            for (aggs.items) |*a| if (a.arg) |arg| {
                a.arg = try carryInput(self, &kept, arg);
            };
            try stages.append(.{ .node = .{ .select = try kept.toOwnedSlice() }, .pos = pos });
        }
        var aggs_out: []const ast.AggItem = try aggs.toOwnedSlice();
        var agg_by = group;
        var key_names: []const ast.SelectItem.Rename = &.{};
        var on_empty: []const []const u8 = &.{};
        var zero_counts: []const []const u8 = &.{};
        var rolls: ?*const ast.Rolls = null;
        if (grouping_sets) |sets| {
            const pre_agg = if (sortsByAggregate(self)) null else try preAggregate(self, &stages, real_keys, aggs_out, pos);
            if (pre_agg) |pre| {
                aggs_out = pre.aggs;
                zero_counts = pre.counts;
            } else {
                const r = try self.arena.create(ast.Rolls);
                r.* = .{ .keys = real_keys, .sets = sets, .bits = grouping_used };
                rolls = r;
            }
            const expanded = try expandGroupingSets(self, &stages, real_keys, sets, grouping_used, pos);
            agg_by = expanded.by;
            key_names = expanded.names;
            on_empty = expanded.on_empty;
            lifted = true;
        }
        try stages.append(.{
            .node = .{ .aggregate = .{ .aggs = aggs_out, .by = agg_by, .on_empty = on_empty, .rolls = rolls } },
            .hints = &.{},
            .pos = pos,
        });
        if (grouping_sets != null) {
            const back = try self.arena.alloc(ast.SelectItem, 1);
            back[0] = .{ .star_rename = key_names };
            try stages.append(.{ .node = .{ .select = back }, .pos = pos });
            if (zero_counts.len > 0) try stages.append(.{ .node = .{ .select = try zeroedCounts(self, zero_counts) }, .pos = pos });
        }
        if (having_filter) |hf| {
            try self.groupedOnly(hf, group, aggs_out, &.{}, pos);
            try stages.append(.{ .node = .{ .filter = hf }, .pos = pos });
        }
        if (!lifted and aggOrderDiffers(post.items, group, aggs_out)) lifted = true;
        if (lifted and win_calls.items.len == 0) {
            for (post.items) |it| {
                if (it == .star or it == .star_except or it == .star_rename)
                    return self.fail(pos, "`*` cannot be combined with an aggregate inside an expression", .{});
            }
            if (distinct_on) |on| distinct_drop = try distinctOnOutputs(self, &post, on, on_stripped);
            try stages.append(.{ .node = .{ .select = try post.toOwnedSlice() }, .pos = pos });
        }
    } else if (win_calls.items.len == 0) {
        const lone_star = items.items.len == 1 and items.items[0] == .star;
        if (!lone_star) {
            if (distinct_on) |on| distinct_drop = try distinctOnOutputs(self, &items, on, on_stripped);
            try stages.append(.{ .node = .{ .select = try items.toOwnedSlice() }, .pos = pos });
        }
    }
    const put_back: ?ast.Stage = if (replaces.items.len > 0)
        .{ .node = .{ .select = try self.arena.dupe(ast.SelectItem, &.{.{ .star_replace = replaces.items }}) }, .pos = pos }
    else
        null;
    if (put_back) |st| if (!agg_mode and win_calls.items.len == 0) try stages.append(st);

    if (distinct and win_calls.items.len == 0) {
        if (distinct_on) |on| if (!agg_mode and distinct_drop == null) {
            distinct_drop = try distinctOnStar(self, stages.items, where_end, &aliases, on, on_written);
        };
        try stages.append(.{ .node = .{ .distinct = .{ .on = distinct_on } }, .pos = pos });
        if (distinct_drop) |outs| try stages.append(.{ .node = .{ .select = outs }, .pos = pos });
    }

    if (win_calls.items.len > 0) {
        var low = Window.Lower.init(self, win_calls.items);
        if (!agg_mode) {
            low.items = items.items;
            low.own = win_own.items;
        }
        if (!agg_mode) for (win_post.items) |at| {
            const it = &post.items[at].computed;
            it.expr = try low.carryExpr(it.expr);
        };
        if (!agg_mode) if (qualify) |q| {
            qualify = try low.carryExpr(q);
        };
        const wstages = try low.stages(specs, pos);
        var drop = std.array_list.Managed([]const u8).init(self.arena);
        if (agg_mode) {
            if (low.pre.items.len > 0) {
                try low.pre.insert(0, .star);
                try stages.append(.{ .node = .{ .select = try low.pre.toOwnedSlice() }, .pos = pos });
            }
        } else {
            for (items.items) |it| if (it == .computed) try drop.append(it.computed.name);
            for (low.carries.items) |q| {
                if (!providesName(items.items, q.parts[0])) try items.append(.{ .field = q });
            }
            try items.appendSlice(low.pre.items);
            if (items.items.len > 0) {
                try stages.append(.{ .node = .{ .select = try items.toOwnedSlice() }, .pos = pos });
            }
        }
        try stages.appendSlice(wstages);
        if (qualify) |q| try stages.append(.{ .node = .{ .filter = q }, .pos = pos });
        try drop.appendSlice(low.hidden.items);
        for (win_calls.items) |c| if (c.out) |o| try drop.append(o);
        var out_items = std.array_list.Managed(ast.SelectItem).init(self.arena);
        for (post.items) |it| try out_items.append(switch (it) {
            .star => .{ .star_except = drop.items },
            .star_of => |so| blk: {
                var out = so;
                out.drop = try std.mem.concat(self.arena, []const u8, &.{ so.drop, drop.items });
                break :blk .{ .star_of = out };
            },
            .star_except => |ex| .{ .star_except = try std.mem.concat(self.arena, []const u8, &.{ ex, drop.items }) },
            else => it,
        });
        if (distinct_on) |on| {
            const star = for (out_items.items) |it| {
                if (isStar(it)) break true;
            } else false;
            if (!star) for (on, on_stripped) |*k, *sq| {
                if (!sq.* and k.parts.len == 1 and providesName(out_items.items, k.last())) continue;
                const through = try carryColumn(self, stages.items, k.*);
                if (!qualEql(through, k.*)) sq.* = false;
                k.* = through;
            };
            distinct_drop = try distinctOnOutputs(self, &out_items, on, on_stripped);
        }
        try stages.append(.{ .node = .{ .select = try out_items.toOwnedSlice() }, .pos = pos });
        if (put_back) |st| if (!agg_mode) try stages.append(st);
        if (distinct_on) |on| if (!agg_mode and distinct_drop == null) {
            distinct_drop = try distinctOnStar(self, stages.items, where_end, &aliases, on, on_written);
        };
        if (distinct) try stages.append(.{ .node = .{ .distinct = .{ .on = distinct_on } }, .pos = pos });
        if (distinct_drop) |outs| try stages.append(.{ .node = .{ .select = outs }, .pos = pos });
    }

    var union_branch: ?BranchInfo = null;
    const s = stages.items;
    if (s.len <= 2 and s[0].node == .read) {
        const shape_ok = s.len == 1 or
            (s[1].node == .select and star_count == 1 and s[1].node.select.len <= 2);
        if (shape_ok) {
            union_branch = .{ .read = s[0].node.read, .tag = union_tag, .tag_col = union_tag_col };
            if (s.len == 2 and union_tag == null and s[1].node.select.len == 2)
                union_branch = null;
        }
    }

    try self.settleQuals(quals.items, &aliases, outer_quals);
    try self.noteOwnCols(stages.items, quals.items, &aliases);
    try @import("tablefn.zig").httpPaths(self, stages.items, &aliases);
    return .{
        .stages = try stages.toOwnedSlice(),
        .aliases = aliases,
        .union_branch = union_branch,
        .expr_aliases = out_aliases.items,
        .agg_aliases = expr_aliases.items,
        .star_groups = star_groups,
        .out_keys = out_keys,
        .group = if (agg_mode) group else null,
        .grouping = if (agg_mode) group else &.{},
        .dups = try dups.toOwnedSlice(),
        .final_names = final_names,
        .where_end = where_end,
    };
}

/// The aggregates of a SELECT list called as a grouping key is (`SELECT g AS k, COUNT(*)
/// AS g ... GROUP BY g`), each with the hidden name it has until the list gives it its
/// own: between the two, the name is the key's.
fn aggsApart(self: *Parser, raw: anytype, group: []const ast.QualName) Error![]const [2][]const u8 {
    var out = std.array_list.Managed([2][]const u8).init(self.arena);
    for (raw) |ri| if (ri == .item and ri.item == .computed) {
        const c = ri.item.computed;
        if (c.expr.* != .call or aggregates.lookup(c.expr.call.name) == null or !isGroupKey(group, try self.singleName(c.name))) continue;
        for (out.items) |have| {
            if (std.mem.eql(u8, have[0], c.name)) break;
        } else try out.append(.{ c.name, try self.freshName("__ag{d}") });
    };
    return out.toOwnedSlice();
}

fn nameApartFrom(apart: []const [2][]const u8, name: []const u8) []const u8 {
    for (apart) |a| if (std.mem.eql(u8, a[0], name)) return a[1];
    return name;
}

/// Whether `e` reads the value of a correlated subquery among `scalars`, which a join
/// placed after WHERE brings.
fn readsScalar(e: *const ast.Expr, scalars: []const Parser.CorrScalar) bool {
    const S = struct {
        fn hit(all: []const Parser.CorrScalar, n: *const ast.Expr) ?bool {
            if (n.* != .field) return null;
            for (all) |s| if (ast.nameIn(s.hidden, n.field.last())) return true;
            return null;
        }
    };
    return ast.anyExpr(e, scalars, S.hit);
}

fn isStar(it: ast.SelectItem) bool {
    return switch (it) {
        .star, .star_except, .star_rename, .star_replace, .star_of => true,
        .field, .computed => false,
    };
}

/// A SELECT list whose `*` is a grouping key: `items` its columns, `aggs` its
/// aggregates, `post` the list as written.
const StarGroups = struct {
    items: []const ast.SelectItem,
    aggs: []const ast.AggItem,
    replaces: []const ast.SelectItem.Rename,
    having: ?*ast.Expr,
    post: []const ast.SelectItem,
    lifted: bool,
    pos: Pos,
};

/// The stages of `GROUP BY ALL` over a `*`, whose columns only the plan knows: the
/// list's columns, `*` among them, then grouped on every one of them (`by_rest`),
/// HAVING, and the list put in its order. What the aggregates read goes with them in
/// columns of its own, which are no keys, as `* EXCEPT (x)` drops the `x` that
/// `SUM(x)` beside it reads, and `* REPLACE` changes it.
fn starGroups(self: *Parser, stages: *std.array_list.Managed(ast.Stage), g: StarGroups) Error!void {
    const Read = struct { q: ast.QualName, name: []const u8 };
    var reads = std.array_list.Managed(Read).init(self.arena);
    const bare = g.items.len == 1 and g.items[0] == .star and g.replaces.len == 0;
    const aggs = try self.arena.dupe(ast.AggItem, g.aggs);
    if (!bare) {
        var fields = std.array_list.Managed(ast.QualName).init(self.arena);
        for (aggs) |a| if (a.arg) |arg| try ast.fieldsOf(arg, &fields);
        for (fields.items) |q| {
            const known = q.dollar or for (reads.items) |r| {
                if (qualEql(r.q, q)) break true;
            } else false;
            if (!known) try reads.append(.{ .q = q, .name = try std.fmt.allocPrint(self.arena, "__ga{d}", .{reads.items.len}) });
        }
        var pre = std.array_list.Managed(ast.SelectItem).init(self.arena);
        try pre.appendSlice(g.items);
        for (reads.items) |r| try pre.append(.{ .computed = .{ .name = r.name, .expr = try self.mk(.{ .field = r.q }) } });
        try stages.append(.{ .node = .{ .select = try pre.toOwnedSlice() }, .pos = g.pos });
        if (g.replaces.len > 0)
            try stages.append(.{ .node = .{ .select = try self.arena.dupe(ast.SelectItem, &.{.{ .star_replace = g.replaces }}) }, .pos = g.pos });
        const Swap = struct {
            p: *Parser,
            reads: []const Read,

            fn recur(cx: @This(), e: *const ast.Expr) Error!*ast.Expr {
                if (e.* == .field and !e.field.dollar) for (cx.reads) |r| {
                    if (qualEql(r.q, e.field)) return cx.p.mk(.{ .field = try cx.p.singleName(r.name) });
                };
                return ast.rebuildExpr(cx.p.arena, e, cx, recur);
            }
        };
        for (aggs) |*a| if (a.arg) |arg| {
            a.arg = try Swap.recur(.{ .p = self, .reads = reads.items }, arg);
        };
    }
    const hidden = try self.arena.alloc([]const u8, reads.items.len);
    for (hidden, reads.items) |*h, r| h.* = r.name;
    try stages.append(.{ .node = .{ .aggregate = .{ .aggs = aggs, .by = &.{}, .by_rest = hidden } }, .pos = g.pos });
    if (g.having) |h| try stages.append(.{ .node = .{ .filter = h }, .pos = g.pos });

    var in_order = !g.lifted;
    var nagg: usize = 0;
    for (g.post) |it| {
        const is_agg = it == .field and for (aggs) |a| {
            if (std.mem.eql(u8, a.name, it.field.last())) break true;
        } else false;
        if (is_agg) {
            in_order = in_order and nagg < aggs.len and std.mem.eql(u8, aggs[nagg].name, it.field.last());
            nagg += 1;
        } else in_order = in_order and nagg == 0;
    }
    if (in_order and nagg == aggs.len) return;
    var others = std.array_list.Managed([]const u8).init(self.arena);
    for (g.items) |it| if (!isStar(it)) try others.append(itemLabel(it));
    for (aggs) |a| try others.append(a.name);
    var out = std.array_list.Managed(ast.SelectItem).init(self.arena);
    var starred = false;
    for (g.post, 0..) |it, i| {
        if (!isStar(it)) {
            try out.append(it);
        } else if (!starred) {
            try out.append(.{ .star_except = others.items });
            starred = true;
        } else if (!isStar(g.post[i - 1]))
            return self.fail(g.pos, "GROUP BY ALL takes the `*`s of a list side by side — name the columns of one of them", .{});
    }
    try stages.append(.{ .node = .{ .select = try out.toOwnedSlice() }, .pos = g.pos });
}

/// `ORDER BY k LIMIT n WITH TIES`: the rows ranked by the sort's keys and those of
/// rank `n` or better kept, then sorted, so a row tied with the last stays.
fn withTies(self: *Parser, stages: *std.array_list.Managed(ast.Stage), lim: ast.Limit, pos: Pos) Error!void {
    const last = stages.items.len - 1;
    if (stages.items.len == 0 or stages.items[last].node != .sort)
        return self.fail(pos, "WITH TIES needs an ORDER BY to say what ties", .{});
    if (lim.offset != 0 or lim.offset_expr != null) return self.fail(pos, "WITH TIES takes no OFFSET", .{});
    const rank_col = "__rk";
    const funcs = try self.arena.alloc(ast.WindowFunc, 1);
    funcs[0] = .{ .func = .{ .win = .rank }, .out = rank_col };
    const sort = stages.items[last];
    const bound = lim.count_expr orelse try self.mk(.{ .int_lit = std.math.cast(i64, lim.count) orelse std.math.maxInt(i64) });
    const keep = try self.mk(.{ .binary = .{ .op = .le, .l = try self.mk(.{ .field = try self.singleName(rank_col) }), .r = bound } });
    stages.items[last] = .{ .node = .{ .window = .{ .funcs = funcs, .order_by = sort.node.sort.keys } }, .pos = pos };
    try stages.append(.{ .node = .{ .filter = keep }, .pos = pos });
    try stages.append(sort);
    const drop = try self.arena.alloc([]const u8, 1);
    drop[0] = rank_col;
    const rest = try self.arena.alloc(ast.SelectItem, 1);
    rest[0] = .{ .star_except = drop };
    try stages.append(.{ .node = .{ .select = rest }, .pos = pos });
}

/// A PIVOT value's column name: what it is written as, or its AS.
fn pivotValueName(self: *Parser, v: *const ast.Expr, pos: Pos) Error![]const u8 {
    return switch (v.*) {
        .str_lit => |s| s,
        .int_lit => |n| std.fmt.allocPrint(self.arena, "{d}", .{n}),
        else => self.fail(pos, "name this PIVOT value with AS", .{}),
    };
}

/// `AS name` after a PIVOT or UNPIVOT: the bare `name.` its output answers to.
fn pivotAlias(self: *Parser, aliases: *AliasSet) Error!void {
    if (!self.eatKw("as")) return;
    const pos = self.curPos();
    const name = try self.expectIdent();
    aliases.put(name, .left) catch return self.fail(pos, "the name `{s}` is already taken in this FROM", .{name});
}

/// `PIVOT (agg(x) [AS a], ... FOR col IN (value [AS name], ...)) [AS p]`: one aggregate
/// per value, over the rows holding it, grouped on every other input column.
fn parsePivot(self: *Parser, stages: *std.array_list.Managed(ast.Stage), aliases: *AliasSet) Error!void {
    const pos = self.curPos();
    try self.expectKw("pivot");
    _ = try self.expect(.lparen);
    const Asked = struct { call: ast.Expr.Call, alias: ?[]const u8 };
    var asked = std.array_list.Managed(Asked).init(self.arena);
    while (true) {
        const apos = self.curPos();
        const e = try self.stripExpr(try self.parseExpr(), aliases);
        if (e.* != .call or aggregates.lookup(e.call.name) == null) return self.fail(apos, "PIVOT takes aggregates before its FOR", .{});
        try asked.append(.{ .call = e.call, .alias = if (self.eatKw("as")) try self.expectIdent() else null });
        if (!self.eat(.comma)) break;
    }
    try self.expectKw("for");
    const col = stripQual(try self.parseColRef(), aliases);
    try self.expectKw("in");
    _ = try self.expect(.lparen);
    var items = std.array_list.Managed(ast.AggItem).init(self.arena);
    while (true) {
        const vpos = self.curPos();
        const v = try self.parseExpr();
        const value_name = if (self.eatKw("as")) try self.expectIdent() else try pivotValueName(self, v, vpos);
        const cond = try self.mk(.{ .binary = .{ .op = .eq, .l = try self.mk(.{ .field = col }), .r = v } });
        for (asked.items) |a| {
            const f = try self.applyFilter(a.call.name, @constCast(a.call.args), cond, vpos);
            const name = if (a.alias) |al|
                try std.fmt.allocPrint(self.arena, "{s}_{s}", .{ value_name, al })
            else if (asked.items.len > 1)
                try std.fmt.allocPrint(self.arena, "{s}_{s}", .{ value_name, a.call.name })
            else
                value_name;
            const func = aggregates.lookup(f.name).?;
            try items.append(.{ .name = name, .func = func, .arg = aggregates.itemArg(func, a.call.distinct, f.args), .distinct = a.call.distinct });
        }
        if (!self.eat(.comma)) break;
    }
    _ = try self.expect(.rparen);
    _ = try self.expect(.rparen);
    var fields = std.array_list.Managed(ast.QualName).init(self.arena);
    for (asked.items) |a| for (a.call.args) |arg| try ast.fieldsOf(arg, &fields);
    var rest = std.array_list.Managed([]const u8).init(self.arena);
    try rest.append(col.last());
    for (fields.items) |q| if (!q.dollar and !ast.nameIn(rest.items, q.last())) try rest.append(q.last());
    try stages.append(.{ .node = .{ .aggregate = .{ .aggs = try items.toOwnedSlice(), .by = &.{}, .by_rest = try rest.toOwnedSlice() } }, .pos = pos });
    try pivotAlias(self, aliases);
}

/// `UNPIVOT [INCLUDE NULLS | EXCLUDE NULLS] (value FOR name IN (col [AS 'label'], ...))
/// [AS u]`: each input row made one row per column listed, NULLs left out unless asked
/// for, the other columns kept.
fn parseUnpivot(self: *Parser, stages: *std.array_list.Managed(ast.Stage), aliases: *AliasSet) Error!void {
    const pos = self.curPos();
    try self.expectKw("unpivot");
    var keep_nulls = false;
    if (self.eatKw("include")) {
        try self.expectKw("nulls");
        keep_nulls = true;
    } else if (self.eatKw("exclude")) try self.expectKw("nulls");
    _ = try self.expect(.lparen);
    const value = try self.expectIdent();
    try self.expectKw("for");
    const label = try self.expectIdent();
    try self.expectKw("in");
    _ = try self.expect(.lparen);
    const Col = struct { q: ast.QualName, label: []const u8 };
    var cols = std.array_list.Managed(Col).init(self.arena);
    while (true) {
        const q = stripQual(try self.parseColRef(), aliases);
        var name = q.last();
        if (self.eatKw("as")) name = (try self.expect(.string)).text;
        try cols.append(.{ .q = q, .label = name });
        if (!self.eat(.comma)) break;
    }
    _ = try self.expect(.rparen);
    _ = try self.expect(.rparen);

    const hidden = "__up";
    var ids = std.array_list.Managed(u8).init(self.arena);
    for (cols.items, 0..) |_, i| {
        if (i > 0) try ids.append(',');
        try ids.writer().print("{d}", .{i});
    }
    const with_id = try self.arena.alloc(ast.SelectItem, 2);
    with_id[0] = .star;
    with_id[1] = .{ .computed = .{ .name = hidden, .expr = try self.mk(.{ .str_lit = ids.items }) } };
    try stages.append(.{ .node = .{ .select = with_id }, .pos = pos });
    try stages.append(.{ .node = .{ .explode = .{ .field = hidden, .as_name = null, .delim = "," } }, .pos = pos });

    var label_e = try self.mk(.null_lit);
    var value_e = try self.mk(.null_lit);
    var i = cols.items.len;
    while (i > 0) {
        i -= 1;
        const id = try std.fmt.allocPrint(self.arena, "{d}", .{i});
        const at = try self.mk(.{ .binary = .{ .op = .eq, .l = try self.mk(.{ .field = try self.singleName(hidden) }), .r = try self.mk(.{ .str_lit = id }) } });
        label_e = try self.mk(.{ .cond = .{ .cond = at, .then = try self.mk(.{ .str_lit = cols.items[i].label }), .els = label_e } });
        value_e = try self.mk(.{ .cond = .{ .cond = at, .then = try self.mk(.{ .field = cols.items[i].q }), .els = value_e } });
    }
    var dropped = std.array_list.Managed([]const u8).init(self.arena);
    try dropped.append(hidden);
    for (cols.items) |c| try dropped.append(c.q.last());
    const out = try self.arena.alloc(ast.SelectItem, 3);
    out[0] = .{ .star_except = try dropped.toOwnedSlice() };
    out[1] = .{ .computed = .{ .name = label, .expr = label_e } };
    out[2] = .{ .computed = .{ .name = value, .expr = value_e } };
    try stages.append(.{ .node = .{ .select = out }, .pos = pos });
    if (!keep_nulls) {
        const present = try self.mk(.{ .is_null = .{ .e = try self.mk(.{ .field = try self.singleName(value) }), .negated = true } });
        try stages.append(.{ .node = .{ .filter = present }, .pos = pos });
    }
    try pivotAlias(self, aliases);
}

/// Grouping sets as lists of places in the GROUP BY's keys.
const KeySets = []const []const usize;

const set_col = "__gs";
const max_grouping_sets = 4096;

/// Whether the parser stands at `ROLLUP (`, `CUBE (` or `GROUPING SETS (`.
fn atGroupingStart(self: *Parser) bool {
    if ((self.isKw("rollup") or self.isKw("cube")) and self.peekTag() == .lparen) return true;
    return self.isKw("grouping") and self.i + 1 < self.toks.len and eqlNoCase(self.toks[self.i + 1].text, "sets");
}

/// The sets one `ROLLUP (...)`, `CUBE (...)` or `GROUPING SETS (...)` stands for.
pub fn parseGroupingElement(self: *Parser, keys: anytype) Error!KeySets {
    const pos = self.curPos();
    var out = std.array_list.Managed([]const usize).init(self.arena);
    if (self.eatKw("grouping")) {
        try self.expectKw("sets");
        _ = try self.expect(.lparen);
        while (true) {
            if (atGroupingStart(self)) {
                try out.appendSlice(try parseGroupingElement(self, keys));
            } else try out.append(try parseKeyGroup(self, keys));
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
        return out.toOwnedSlice();
    }
    const cube = self.isKw("cube");
    _ = self.advance();
    _ = try self.expect(.lparen);
    var items = std.array_list.Managed([]const usize).init(self.arena);
    while (true) {
        try items.append(try parseKeyGroup(self, keys));
        if (!self.eat(.comma)) break;
    }
    _ = try self.expect(.rparen);
    if (!cube) {
        var n = items.items.len + 1;
        while (n > 0) {
            n -= 1;
            try out.append(try unionOf(self, items.items[0..n]));
        }
        return out.toOwnedSlice();
    }
    if (items.items.len > 12) return self.fail(pos, "CUBE of {d} items makes too many grouping sets — name them in GROUPING SETS", .{items.items.len});
    var mask: usize = (@as(usize, 1) << @intCast(items.items.len));
    while (mask > 0) {
        mask -= 1;
        var some = std.array_list.Managed([]const usize).init(self.arena);
        for (items.items, 0..) |it, i| if (mask & (@as(usize, 1) << @intCast(items.items.len - 1 - i)) != 0) try some.append(it);
        try out.append(try unionOf(self, some.items));
    }
    return out.toOwnedSlice();
}

/// `()`, `(a, b)` or a lone `a`; `(a + 1) * 2` is one key that opens with a parenthesis.
fn parseKeyGroup(self: *Parser, keys: anytype) Error![]const usize {
    var out = std.array_list.Managed(usize).init(self.arena);
    if (self.at(.lparen) and tupleAhead(self)) {
        _ = self.advance();
        if (self.eat(.rparen)) return out.toOwnedSlice();
        while (true) {
            try out.append(try keys.parse());
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
        return out.toOwnedSlice();
    }
    try out.append(try keys.parse());
    return out.toOwnedSlice();
}

/// Whether the parenthesis here closes right before a `,` or a `)`.
fn tupleAhead(self: *Parser) bool {
    var depth: usize = 0;
    var i = self.i;
    while (i < self.toks.len) : (i += 1) {
        switch (self.toks[i].tag) {
            .lparen => depth += 1,
            .rparen => {
                depth -= 1;
                if (depth == 0) {
                    if (i + 1 >= self.toks.len) return false;
                    const t = self.toks[i + 1].tag;
                    return t == .comma or t == .rparen;
                }
            },
            else => {},
        }
    }
    return false;
}

fn unionOf(self: *Parser, lists: []const []const usize) Error![]const usize {
    var out = std.array_list.Managed(usize).init(self.arena);
    for (lists) |l| for (l) |k| if (std.mem.indexOfScalar(usize, out.items, k) == null) try out.append(k);
    return out.toOwnedSlice();
}

/// Every combination of one set from each of `factors`, the plain keys in all of them.
fn crossSets(self: *Parser, plain: []const usize, factors: []const KeySets, pos: Pos) Error!KeySets {
    var acc = std.array_list.Managed([]const usize).init(self.arena);
    try acc.append(plain);
    for (factors) |f| {
        var next = std.array_list.Managed([]const usize).init(self.arena);
        for (acc.items) |have| for (f) |set| {
            try next.append(try unionOf(self, &.{ have, set }));
            if (next.items.len > max_grouping_sets) return self.fail(pos, "this GROUP BY makes more than {d} grouping sets", .{max_grouping_sets});
        };
        acc = next;
    }
    return acc.toOwnedSlice();
}

fn groupingName(self: *Parser, k: ast.QualName) Error![]const u8 {
    return std.fmt.allocPrint(self.arena, "__gb_{s}", .{k.last()});
}

fn groupedKeyName(self: *Parser, k: ast.QualName) Error![]const u8 {
    return std.fmt.allocPrint(self.arena, "__gk_{s}", .{k.last()});
}

/// An ORDER BY key's `GROUPING(...)` calls over the grouping sets' hidden columns,
/// which `groupingAhead` had the GROUP BY keep for every key; 0 under a plain GROUP
/// BY, `e` as it stands with none.
fn groupingOrder(self: *Parser, e: *ast.Expr, group: []const ast.QualName, map: []const ExprAlias, pos: Pos) Error!*ast.Expr {
    var keys = std.array_list.Managed(ast.QualName).init(self.arena);
    var sets = false;
    for (group) |k| {
        if (std.mem.startsWith(u8, k.last(), "__gb_")) sets = true else try keys.append(k);
    }
    if (!sets) return if (keys.items.len > 0) groupingZero(self, e, keys.items, map, pos) else e;
    const used = try self.arena.alloc(bool, keys.items.len);
    return groupingCalls(self, e, keys.items, map, used, pos);
}

/// `groupingCalls` over grouping sets, `groupingZero` under a plain GROUP BY, `e` as
/// it stands without either.
fn groupingIn(self: *Parser, e: *ast.Expr, sets: bool, keys: []const ast.QualName, map: []const ExprAlias, used: []bool, pos: Pos) Error!*ast.Expr {
    if (!sets) return if (keys.len > 0) groupingZero(self, e, keys, map, pos) else e;
    return groupingCalls(self, e, keys, map, used, pos);
}

/// Whether a `GROUPING(` call follows in what is left of this query (its QUALIFY,
/// WINDOW and ORDER BY, read after its grouping sets are laid out), up to the
/// parenthesis that closes the query or the statement's end.
fn groupingAhead(self: *Parser) bool {
    var depth: usize = 0;
    var j = self.i;
    while (j + 1 < self.toks.len) : (j += 1) switch (self.toks[j].tag) {
        .lparen => depth += 1,
        .rparen => {
            if (depth == 0) return false;
            depth -= 1;
        },
        .semi, .eof => return false,
        .ident => if (eqlNoCase(self.toks[j].text, "grouping") and self.toks[j + 1].tag == .lparen) return true,
        else => {},
    };
    return false;
}

/// Whether the ORDER BY that follows this query calls an aggregate: one the SELECT list
/// leaves out joins the others over the rows themselves, which grouping sets fed groups
/// of the finest keys (`preAggregate`) no longer read.
fn sortsByAggregate(self: *Parser) bool {
    if (!self.isKw("order")) return false;
    var depth: usize = 0;
    var j = self.i;
    while (j + 1 < self.toks.len) : (j += 1) switch (self.toks[j].tag) {
        .lparen => depth += 1,
        .rparen => {
            if (depth == 0) return false;
            depth -= 1;
        },
        .semi, .eof => return false,
        .ident => if (self.toks[j + 1].tag == .lparen and aggregates.lookup(self.toks[j].text) != null) return true,
        else => {},
    };
    return false;
}

/// `e` with each `GROUPING(a, b)` turned into its hidden columns, a bit each, the last
/// key the lowest, and `used` marking those keys.
fn groupingCalls(self: *Parser, e: *ast.Expr, keys: []const ast.QualName, map: []const ExprAlias, used: []bool, pos: Pos) Error!*ast.Expr {
    return groupingRewrite(self, e, keys, map, used, pos, false);
}

/// `groupingCalls` with every call 0, as each key is in every group of a GROUP BY
/// without grouping sets.
fn groupingZero(self: *Parser, e: *ast.Expr, keys: []const ast.QualName, map: []const ExprAlias, pos: Pos) Error!*ast.Expr {
    const used = try self.arena.alloc(bool, keys.len);
    return groupingRewrite(self, e, keys, map, used, pos, true);
}

fn groupingRewrite(self: *Parser, e: *ast.Expr, keys: []const ast.QualName, map: []const ExprAlias, used: []bool, pos: Pos, zero: bool) Error!*ast.Expr {
    const Cx = struct {
        p: *Parser,
        keys: []const ast.QualName,
        map: []const ExprAlias,
        used: []bool,
        pos: Pos,
        zero: bool,
        fn recur(cx: @This(), n: *const ast.Expr) Error!*ast.Expr {
            if (n.* != .call or !std.mem.eql(u8, n.call.name, "grouping")) return ast.rebuildExpr(cx.p.arena, n, cx, recur);
            if (n.call.args.len == 0) return cx.p.fail(cx.pos, "GROUPING takes the grouping keys it reports on", .{});
            var acc: ?*ast.Expr = null;
            for (n.call.args) |a| {
                if (a.* != .field) return cx.p.fail(cx.pos, "GROUPING takes grouping keys by name", .{});
                const name = if (try apartKey(cx.p, cx.keys, a.field)) |k| k.last() else if (keyShownAs(cx.map, cx.keys, a.field)) |k| k.last() else a.field.last();
                const at = for (cx.keys, 0..) |k, i| {
                    if (std.mem.eql(u8, k.last(), name)) break i;
                } else return cx.p.fail(cx.pos, "GROUPING names `{s}`, which is not a grouping key", .{a.field.last()});
                cx.used[at] = true;
                if (cx.zero) continue;
                const bit = try cx.p.mk(.{ .field = try cx.p.singleName(try groupingName(cx.p, cx.keys[at])) });
                acc = if (acc) |have| blk: {
                    const two = try cx.p.mk(.{ .int_lit = 2 });
                    const doubled = try cx.p.mk(.{ .binary = .{ .op = .mul, .l = have, .r = two } });
                    break :blk try cx.p.mk(.{ .binary = .{ .op = .add, .l = doubled, .r = bit } });
                } else bit;
            }
            return acc orelse cx.p.mk(.{ .int_lit = 0 });
        }
    };
    return Cx.recur(.{ .p = self, .keys = keys, .map = map, .used = used, .pos = pos, .zero = zero }, e);
}

const PreAggregated = struct { aggs: []const ast.AggItem, counts: []const []const u8 };

/// When every aggregate of a GROUP BY over grouping sets combines from partials
/// (COUNT and SUM without DISTINCT, MIN, MAX), the rows are first aggregated by all
/// the keys, one partial `__pa<i>` each, and the grouping sets expand over those few
/// groups rather than over every row: the returned aggregates combine the partials
/// (a COUNT as the SUM of its counts, named in `counts`, which `zeroedCounts` makes 0
/// over no rows, where a SUM of nothing is NULL). Null when one does not combine,
/// and every row is expanded as before.
fn preAggregate(self: *Parser, stages: *std.array_list.Managed(ast.Stage), keys: []const ast.QualName, aggs: []const ast.AggItem, pos: Pos) Error!?PreAggregated {
    for (aggs) |a| switch (a.func) {
        .count, .sum => if (a.distinct) return null,
        .min, .max => {},
        else => return null,
    };
    const partial = try self.arena.alloc(ast.AggItem, aggs.len);
    const outer = try self.arena.alloc(ast.AggItem, aggs.len);
    var counts = std.array_list.Managed([]const u8).init(self.arena);
    for (aggs, partial, outer, 0..) |a, *p, *o, i| {
        const name = try std.fmt.allocPrint(self.arena, "__pa{d}", .{i});
        p.* = .{ .name = name, .func = a.func, .arg = a.arg };
        const combine: ast.AggFunc = switch (a.func) {
            .count, .sum => .sum,
            else => a.func,
        };
        o.* = .{ .name = a.name, .func = combine, .arg = try self.mk(.{ .field = try self.singleName(name) }) };
        if (a.func == .count) try counts.append(a.name);
    }
    try stages.append(.{ .node = .{ .aggregate = .{ .aggs = partial, .by = keys } }, .pos = pos });
    return .{ .aggs = outer, .counts = try counts.toOwnedSlice() };
}

/// Every column, each COUNT in `counts` 0 where a set over no rows left it NULL.
fn zeroedCounts(self: *Parser, counts: []const []const u8) Error![]const ast.SelectItem {
    const items = try self.arena.alloc(ast.SelectItem, counts.len + 1);
    items[0] = .{ .star_except = counts };
    for (counts, items[1..]) |c, *it| {
        const args = try self.arena.alloc(*ast.Expr, 2);
        args[0] = try self.mk(.{ .field = try self.singleName(c) });
        args[1] = try self.mk(.{ .int_lit = 0 });
        it.* = .{ .computed = .{ .name = c, .expr = try self.mk(.{ .call = .{ .name = "coalesce", .args = args } }) } };
    }
    return items;
}

const ExpandedSets = struct { by: []const ast.QualName, names: []const ast.SelectItem.Rename, on_empty: []const []const u8 };

/// Grouping keys that share a column name (`GROUP BY l.s, r.s`) made hidden columns
/// before the aggregate, one each, as an expression key is: past it a column goes by its
/// name alone, and nothing that names one of them could tell which it is. `written` are
/// the keys that were columns with their table; what reads one finds its hidden column by
/// that (`apartKey`).
fn keysApart(self: *Parser, keys: []ast.QualName, written: []const ?ast.QualName, hidden: *std.array_list.Managed(ast.SelectItem), aliases: *const AliasSet) Error!void {
    const were = try self.arena.dupe(ast.QualName, keys);
    for (were, written, keys, 0..) |k, w, *out, i| {
        const f = w orelse continue;
        const shared = for (were, 0..) |other, j| {
            if (i != j and std.mem.eql(u8, other.last(), k.last())) break true;
        } else false;
        if (!shared) continue;
        const b = try self.bindName(try self.mk(.{ .field = f }), &.{});
        try hidden.append(.{ .computed = .{ .name = b.name, .expr = try self.mk(.{ .field = stripQual(f, aliases) }) } });
        out.* = try self.singleName(b.name);
    }
}

/// Whether an item's expression is of literals and `$name`s alone, no call, which might
/// give another value each time.
fn fixedValue(e: *const ast.Expr) bool {
    const S = struct {
        fn varies(_: void, n: *const ast.Expr) ?bool {
            return switch (n.*) {
                .field => |q| !q.dollar,
                .call => true,
                else => null,
            };
        }
    };
    return !ast.anyExpr(e, {}, S.varies);
}

/// The key `q`, a bare name beside a key that is the expression `e` of the SELECT item of
/// that alias (`SELECT nullif(x, 2) AS d ... GROUP BY nullif(x, 2), d`): the rows' column
/// `d` when they have one, else that item, which the plan settles (`ast.reused_call`), as
/// it does the bare name in the items after the alias. The key goes by a hidden name.
fn looseKey(self: *Parser, raw: anytype, q: ast.QualName, e: *ast.Expr, hidden: *std.array_list.Managed(ast.SelectItem), aliases: *const AliasSet) Error!ast.QualName {
    const own = try self.mk(.{ .field = q });
    const b = try self.bindName(own, &.{});
    const either = try self.mk(.{ .call = .{ .name = ast.reused_call, .args = try self.arena.dupe(*ast.Expr, &.{ own, try self.stripExpr(e, aliases) }) } });
    if (!providesName(hidden.items, b.name)) try hidden.append(.{ .computed = .{ .name = b.name, .expr = either } });
    const Cx = struct {
        p: *Parser,
        q: ast.QualName,
        either: *ast.Expr,

        fn recur(cx: @This(), n: *const ast.Expr) Error!*ast.Expr {
            if (n.* == .field and !n.field.dollar and qualEql(n.field, cx.q)) return cx.either;
            return ast.rebuildExpr(cx.p.arena, n, cx, recur);
        }
    };
    var past = false;
    for (raw) |*ri| if (ri.* == .item and ri.item == .computed) {
        const c = &ri.item.computed;
        if (past) c.expr = try Cx.recur(.{ .p = self, .q = q, .either = either }, c.expr);
        past = past or std.mem.eql(u8, c.name, q.last());
    };
    return self.singleName(b.name);
}

/// Whether the grouping key called as the column `q` is another item of the SELECT list
/// under that alias (`SELECT b % 3 AS id, id AS v ... GROUP BY 1, 2`), not the column.
fn aliasTakes(raw: anytype, input_named: []const []const u8, q: ast.QualName, aliases: *const AliasSet) bool {
    if (ast.nameIn(input_named, q.last())) return false;
    for (raw) |ri| if (ri == .item and ri.item == .computed and std.mem.eql(u8, ri.item.computed.name, q.last())) {
        return shownColumn(ri.item.computed.expr, aliases) == null;
    };
    return false;
}

/// The column an item's expression is and nothing more (`t.v` in `SELECT t.v AS w`).
fn shownColumn(e: *const ast.Expr, aliases: *const AliasSet) ?ast.QualName {
    return if (e.* == .field and !e.field.dollar and !structish(e.field, aliases)) e.field else null;
}

/// The key of `group` that a SELECT item shows under the bare name `q`, where no key has
/// that name itself (`Parser.ExprAlias.key`).
pub fn keyShownAs(map: []const ExprAlias, group: []const ast.QualName, q: ast.QualName) ?ast.QualName {
    if (q.parts.len != 1 or q.dollar) return null;
    for (group) |k| if (std.mem.eql(u8, k.last(), q.parts[0])) return null;
    for (map) |m| if (m.key) |k| if (std.mem.eql(u8, m.synth, q.parts[0])) return k;
    return null;
}

/// The hidden column in `group` that a column written `q` groups by (`keysApart`); null
/// for one that keeps its name, or written without its table.
fn apartKey(self: *Parser, group: []const ast.QualName, q: ast.QualName) Error!?ast.QualName {
    if (group.len < 2 or q.dollar or q.parts.len < 2) return null;
    var key = std.array_list.Managed(u8).init(self.arena);
    try self.exprKey(&.{ .field = q }, &key);
    for (self.hidden_keys.items) |hk| if (std.mem.eql(u8, hk[0], key.items)) for (group) |k| {
        if (k.parts.len == 1 and std.mem.eql(u8, k.parts[0], hk[1])) return k;
    };
    return null;
}

/// What a window or a QUALIFY reads: over groups as `groupedRefs` has it, else the rows'
/// own columns without the FROM table's alias.
fn overGroups(self: *Parser, e: *ast.Expr, groups: bool, group: []const ast.QualName, map: []const ExprAlias, aliases: *const AliasSet, pos: Pos) Error!*ast.Expr {
    return if (groups) self.groupedRefs(e, group, map, aliases, pos) else self.stripExpr(if (group.len == 0) e else try self.groupKeyRefs(e, group, map), aliases);
}

/// `e` over the groups (`groupedRefs`), whose keys, those of a `GROUP BY ALL` over a `*`
/// (`open`), may be known only to the plan, which then judges its columns.
fn overKeys(self: *Parser, e: *ast.Expr, open: bool, group: []const ast.QualName, map: []const ExprAlias, aliases: *const AliasSet, pos: Pos) Error!*ast.Expr {
    return if (open) self.stripExpr(e, aliases) else self.groupedRefs(e, group, map, aliases, pos);
}

/// What the last select of `stages` calls the column `key`, when it shows it.
fn shownAs(stages: []const ast.Stage, key: ast.QualName) ?[]const u8 {
    var at = stages.len;
    while (at > 0 and stages[at - 1].node != .select) at -= 1;
    if (at == 0) return null;
    for (stages[at - 1].node.select) |it| if (it == .computed and it.computed.expr.* == .field and qualEql(it.computed.expr.field, key)) return it.computed.name;
    return null;
}

/// The name of the plain column at `at` of a SELECT list, `base` or, after another item
/// of that name, `base_r`, as a join's colliding columns and `nameApart`'s are.
fn nameBeside(self: *Parser, raw: anytype, wins: []const Parser.WinCall, at: usize, base: []const u8) Error![]const u8 {
    const taken = struct {
        fn in(items: @TypeOf(raw), ws: []const Parser.WinCall, name: []const u8) bool {
            for (items) |ri| switch (ri) {
                .item => |it| if (outName(it)) |n| if (std.mem.eql(u8, n, name)) return true,
                .win => |wi| if (ws[wi].out) |n| if (std.mem.eql(u8, n, name)) return true,
                .qstar => {},
            };
            return false;
        }
    }.in;
    if (!taken(raw[0..at], wins, base)) return base;
    var name = try std.fmt.allocPrint(self.arena, "{s}_r", .{base});
    var n: usize = 2;
    while (taken(raw, wins, name)) : (n += 1) name = try std.fmt.allocPrint(self.arena, "{s}_r{d}", .{ base, n });
    return name;
}

/// Each input row made one row per grouping set, a hidden key saying which, and each
/// GROUP BY key a hidden copy that is NULL in the sets without it. The aggregate groups
/// on those, so a key still reads as itself inside `SUM(a)`, and a NULL a key's own
/// data holds stays apart from the NULL of a set without it. A set of no keys answers
/// even over no rows, as a plain aggregate does (`on_empty`, those sets' ids).
fn expandGroupingSets(self: *Parser, stages: *std.array_list.Managed(ast.Stage), keys: []const ast.QualName, sets: KeySets, used: []const bool, pos: Pos) Error!ExpandedSets {
    var ids = std.array_list.Managed(u8).init(self.arena);
    for (sets, 0..) |_, i| {
        if (i > 0) try ids.append(',');
        try ids.writer().print("{d}", .{i});
    }
    const with_id = try self.arena.alloc(ast.SelectItem, 2);
    with_id[0] = .star;
    with_id[1] = .{ .computed = .{ .name = set_col, .expr = try self.mk(.{ .str_lit = ids.items }) } };
    try stages.append(.{ .node = .{ .select = with_id }, .pos = pos });
    try stages.append(.{ .node = .{ .explode = .{ .field = set_col, .as_name = null, .delim = "," } }, .pos = pos });

    var items = std.array_list.Managed(ast.SelectItem).init(self.arena);
    try items.append(.star);
    var by = std.array_list.Managed(ast.QualName).init(self.arena);
    var names = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    for (keys, used, 0..) |k, is_used, at| {
        var without: ?*ast.Expr = null;
        for (sets, 0..) |set, i| {
            if (std.mem.indexOfScalar(usize, set, at) != null) continue;
            const id = try std.fmt.allocPrint(self.arena, "{d}", .{i});
            const col = try self.mk(.{ .field = try self.singleName(set_col) });
            const eq = try self.mk(.{ .binary = .{ .op = .eq, .l = col, .r = try self.mk(.{ .str_lit = id }) } });
            without = if (without) |w| try self.mk(.{ .binary = .{ .op = .@"or", .l = w, .r = eq } }) else eq;
        }
        const name = try groupedKeyName(self, k);
        const own = try self.mk(.{ .field = k });
        const cond = without orelse try self.mk(.{ .bool_lit = false });
        const copy = try self.mk(.{ .cond = .{ .cond = cond, .then = try self.mk(.null_lit), .els = own } });
        try items.append(.{ .computed = .{ .name = name, .expr = copy } });
        try by.append(try self.singleName(name));
        try names.append(.{ .from = name, .to = k.last(), .rel = if (k.parts.len == 2) k.parts[0] else "" });
        if (is_used) {
            const bit_name = try groupingName(self, k);
            const bit = try self.mk(.{ .cond = .{ .cond = cond, .then = try self.mk(.{ .int_lit = 1 }), .els = try self.mk(.{ .int_lit = 0 }) } });
            try items.append(.{ .computed = .{ .name = bit_name, .expr = bit } });
            try by.append(try self.singleName(bit_name));
        }
    }
    try by.append(try self.singleName(set_col));
    try stages.append(.{ .node = .{ .select = try items.toOwnedSlice() }, .pos = pos });
    var totals = std.array_list.Managed([]const u8).init(self.arena);
    for (sets, 0..) |set, i| if (set.len == 0) try totals.append(try std.fmt.allocPrint(self.arena, "{d}", .{i}));
    return .{ .by = try by.toOwnedSlice(), .names = try names.toOwnedSlice(), .on_empty = try totals.toOwnedSlice() };
}

/// Adds to `out` the columns `e` names with the FROM table (`t.x`), which `stripQual`
/// leaves as bare as an alias.
fn ownReads(self: *Parser, e: *const ast.Expr, aliases: *const AliasSet, out: *std.array_list.Managed([]const u8)) Error!void {
    var qs = std.array_list.Managed(ast.QualName).init(self.arena);
    try ast.fieldsOf(e, &qs);
    for (qs.items) |q| if (!q.dollar and q.parts.len == 2 and stripQual(q, aliases).parts.len == 1) try out.append(q.parts[1]);
}

/// QUALIFY's `e` with each bare name of a window function's output, or of a SELECT
/// item computed over one, replaced by what it stands for, as the filter runs before
/// the SELECT list is made.
fn qualifyNames(self: *Parser, e: *ast.Expr, calls: []const Parser.WinCall, post: []const ast.SelectItem) Error!*ast.Expr {
    const Cx = struct {
        p: *Parser,
        calls: []const Parser.WinCall,
        post: []const ast.SelectItem,
        fn recur(cx: @This(), n: *const ast.Expr) Error!*ast.Expr {
            if (n.* == .field and n.field.parts.len == 1 and !n.field.dollar) {
                const name = n.field.parts[0];
                for (cx.calls) |c| if (c.out) |o| if (std.mem.eql(u8, o, name))
                    return cx.p.mk(.{ .field = try cx.p.singleName(c.hidden) });
                for (cx.post) |it| if (it == .computed and std.mem.eql(u8, it.computed.name, name) and Window.refsWindow(it.computed.expr, cx.calls))
                    return it.computed.expr;
            }
            return ast.rebuildExpr(cx.p.arena, n, cx, recur);
        }
    };
    return Cx.recur(.{ .p = self, .calls = calls, .post = post }, e);
}

/// Whether two column names are the same name, part by part.
fn qualEql(a: ast.QualName, b: ast.QualName) bool {
    if (a.parts.len != b.parts.len) return false;
    for (a.parts, b.parts) |x, y| if (!std.mem.eql(u8, x, y)) return false;
    return true;
}

const KeySide = enum { left, right, loose };

/// Whether conjunct `c` of an ASOF join's ON is its inequality, a left value against
/// one of the right side's written with its table (`e.t >= s.t`, either way round),
/// and if so sets `asof` to it, the left value first: a value that is no plain
/// column is computed under a hidden name by its side, as a computed `=` key is. A
/// second inequality fails.
fn asofIneq(
    self: *Parser,
    c: *ast.Expr,
    rname: []const u8,
    aliases: *const AliasSet,
    asof: *?ast.Asof,
    left_computed: *std.array_list.Managed(ast.SelectItem),
    right_computed: *std.array_list.Managed(ast.SelectItem),
    key_cols: *std.array_list.Managed([]const u8),
    pos: Pos,
) Error!bool {
    if (c.* != .binary) return false;
    const op: ast.Asof.Op = switch (c.binary.op) {
        .ge => .ge,
        .gt => .gt,
        .le => .le,
        .lt => .lt,
        else => return false,
    };
    const sl = sidesOf(c.binary.l, rname);
    const sr = sidesOf(c.binary.r, rname);
    const flip = sl.right and !sl.other and sr.other and !sr.right;
    if (!flip and !(sl.other and !sl.right and sr.right and !sr.other)) return false;
    if (asof.* != null)
        return self.fail(pos, "an ASOF JOIN takes one inequality between its sides, and this ON has two — keep the one that picks the row and filter by the other after the join (WHERE)", .{});
    const le = if (flip) c.binary.r else c.binary.l;
    const re = if (flip) c.binary.l else c.binary.r;
    const lq = if (le.* == .field and !le.field.dollar and !structish(le.field, aliases)) stripQual(le.field, aliases) else blk: {
        const k = try self.freshName("__jk{d}");
        try left_computed.append(.{ .computed = .{ .name = k, .expr = try self.stripExpr(le, aliases) } });
        try key_cols.append(k);
        break :blk try self.singleName(k);
    };
    const rq = if (re.* == .field and !re.field.dollar and !structish(re.field, aliases)) stripPrefix(re.field, rname) else blk: {
        const k = try self.freshName("__jk{d}");
        try right_computed.append(.{ .computed = .{ .name = k, .expr = try self.stripRightExpr(re, rname) } });
        try key_cols.append(k);
        break :blk try self.singleName(k);
    };
    const written: ast.Asof.Op = if (!flip) op else switch (op) {
        .ge => .le,
        .gt => .lt,
        .le => .ge,
        .lt => .gt,
    };
    asof.* = .{ .op = written, .left = lq, .right = rq };
    return true;
}

/// The side an ON key column names by its qualifier: the joined table's (`rname.x`),
/// any other table's, or none written.
fn keySide(q: ast.QualName, rname: []const u8) KeySide {
    if (q.parts.len == 1) return .loose;
    return if (qualHasPrefix(q, rname)) .right else .left;
}

/// A `*` in the select ahead of a window's stages, for the list's table stars after them:
/// one passes every column, and two would pass each twice.
fn starOnce(items: *std.array_list.Managed(ast.SelectItem)) !void {
    for (items.items) |it| if (it == .star) return;
    try items.append(.star);
}

/// Whether a projection already yields a column called `name`, so a window's
/// reference to it need not be carried.
pub fn providesName(items: []const ast.SelectItem, name: []const u8) bool {
    for (items) |it| switch (it) {
        .star, .star_of => return true,
        .star_except => |ex| {
            for (ex) |x| {
                if (std.ascii.eqlIgnoreCase(x, name)) break;
            } else return true;
        },
        .star_rename, .star_replace => |rs| {
            for (rs) |r| {
                if (std.ascii.eqlIgnoreCase(r.from, name)) break;
            } else return true;
        },
        .field => |q| if (std.ascii.eqlIgnoreCase(q.last(), name)) return true,
        .computed => |c| if (std.ascii.eqlIgnoreCase(c.name, name)) return true,
    };
    return false;
}

/// A union arm that is not a bare source, lowered to a binding and read back: the
/// union aligns arms by their schemas.
pub fn unionBranchFromStages(self: *Parser, branch_stages: []const ast.Stage) Error!ast.UnionBranch {
    const name = try self.freshName("__union{d}");
    try self.bindHidden(name, branch_stages, self.curPos());
    const ref = try self.arena.alloc(ast.Stage, 1);
    ref[0] = .{ .node = .{ .ref = name }, .pos = self.curPos() };
    return .{
        .read = .{ .connector = "csv", .form = .{ .path = "" } },
        .tag = null,
        .pipeline = .{ .stages = ref, .pos = self.curPos() },
    };
}

/// Collapse `core (UNION [ALL|DISTINCT] [BY NAME] core)...` into one
/// union_ stage. A chain is all positional or all by name; a `UNION` without ALL
/// deduplicates everything to its left.
pub fn parseUnionTail(self: *Parser, first: Core, stages: *std.array_list.Managed(ast.Stage)) Error!void {
    const pos = self.curPos();
    var cores = std.array_list.Managed(Core).init(self.arena);
    try cores.append(first);
    var ops = std.array_list.Managed(SetOpTok).init(self.arena);

    while (true) {
        const kind: SetOpTok.Kind = if (self.isKw("union")) .union_ else if (self.isKw("intersect")) .intersect else if (self.isKw("except")) .except else break;
        const opos = self.curPos();
        _ = self.advance();
        const all = self.eatKw("all");
        if (!all) _ = self.eatKw("distinct");
        var named = false;
        if (self.eatKw("by")) {
            try self.expectKw("name");
            named = true;
        }
        try ops.append(.{ .kind = kind, .all = all, .named = named, .pos = opos });
        try cores.append(try self.parseSelectCore());
    }

    for (ops.items) |o| if (o.kind != .union_) return self.parseSetOps(cores.items, ops.items, stages, pos);

    const by_name = ops.items[0].named;
    if (by_name and first.dups.len > 0)
        return self.fail(pos, "UNION BY NAME lines columns up by name, and two SELECT items are named `{s}` — give one a different alias", .{first.dups[0].name});
    var last_distinct: usize = 0;
    for (ops.items, 1..) |o, i| {
        if (o.named != by_name)
            return self.fail(o.pos, "a chain of UNIONs lines its branches up one way: all `BY NAME` or all by position", .{});
        if (!o.all) last_distinct = i;
    }

    const cs = cores.items;
    if (!by_name) {
        if (last_distinct == 0) return self.appendUnion(cs, false, true, stages, pos);
        if (last_distinct == cs.len - 1) return self.appendUnion(cs, true, true, stages, pos);
        var prefix = std.array_list.Managed(ast.Stage).init(self.arena);
        try self.appendUnion(cs[0 .. last_distinct + 1], true, true, &prefix, pos);
        var branches = std.array_list.Managed(ast.UnionBranch).init(self.arena);
        try branches.append(try self.unionBranchFromStages(try prefix.toOwnedSlice()));
        for (cs[last_distinct + 1 ..]) |c| try branches.append(try self.unionBranchFromStages(c.stages));
        try stages.append(.{
            .node = .{ .union_ = .{ .branches = try branches.toOwnedSlice(), .positional = true, .pos = pos } },
            .hints = &.{},
            .pos = pos,
        });
        return;
    }
    if (last_distinct != 0 and last_distinct != cs.len - 1)
        return self.fail(pos, "`UNION BY NAME` followed by `UNION ALL BY NAME` is not supported; deduplicate the first part in a CTE", .{});
    return self.appendUnion(cs, last_distinct != 0, false, stages, pos);
}

/// A chain holding INTERSECT or EXCEPT, by position. INTERSECT binds tighter, the
/// rest apply left to right; each step is a two-branch union_ the next reads.
pub fn parseSetOps(self: *Parser, cores: []const Core, ops: []const SetOpTok, stages: *std.array_list.Managed(ast.Stage), pos: Pos) Error!void {
    for (ops) |o| {
        if (o.named)
            return self.fail(o.pos, "`BY NAME` applies to a chain of UNIONs only; INTERSECT and EXCEPT line columns up by position", .{});
    }

    var terms = std.array_list.Managed([]const ast.Stage).init(self.arena);
    var joins = std.array_list.Managed(SetOpTok).init(self.arena);
    try terms.append(cores[0].stages);
    for (ops, cores[1..]) |o, c| {
        if (o.kind == .intersect) {
            const last = &terms.items[terms.items.len - 1];
            last.* = try self.setOpStages(last.*, c.stages, .intersect, false, o.all, pos);
        } else {
            try joins.append(o);
            try terms.append(c.stages);
        }
    }
    var acc = terms.items[0];
    for (joins.items, terms.items[1..]) |o, t| {
        acc = if (o.kind == .except)
            try self.setOpStages(acc, t, .except, false, o.all, pos)
        else
            try self.setOpStages(acc, t, .union_all, !o.all, false, pos);
    }
    try stages.appendSlice(acc);
}

/// `left <op> right` as a positional union_, plus a DISTINCT for a plain UNION.
pub fn setOpStages(self: *Parser, left: []const ast.Stage, right: []const ast.Stage, set: ast.SetOp, distinct: bool, all: bool, pos: Pos) Error![]const ast.Stage {
    const branches = try self.arena.alloc(ast.UnionBranch, 2);
    branches[0] = try self.unionBranchFromStages(left);
    branches[1] = try self.unionBranchFromStages(right);
    var out = std.array_list.Managed(ast.Stage).init(self.arena);
    try out.append(.{ .node = .{ .union_ = .{ .branches = branches, .positional = true, .set = set, .set_all = all, .pos = pos } }, .pos = pos });
    if (distinct) try out.append(.{ .node = .{ .distinct = .{ .on = null } }, .pos = pos });
    return out.toOwnedSlice();
}

pub fn appendUnion(self: *Parser, cores_in: []const Core, distinct: bool, positional: bool, stages: *std.array_list.Managed(ast.Stage), pos: Pos) Error!void {
    var schema_from: ?ast.Hint = null;
    const cores = if (positional) cores_in else try liftSchemaFrom(self, cores_in, &schema_from);
    var branches = std.array_list.Managed(ast.UnionBranch).init(self.arena);
    var tag_col: ?[]const u8 = null;
    for (cores) |core| {
        const b = if (positional) null else core.union_branch;
        if (b) |fb| {
            if (fb.tag_col) |tc| {
                if (tag_col == null) tag_col = tc;
                if (!std.mem.eql(u8, tag_col.?, tc))
                    return self.fail(self.curPos(), "all UNION branches must use the same tag column name (`{s}` vs `{s}`)", .{ tag_col.?, tc });
            }
            try branches.append(.{ .read = fb.read, .tag = fb.tag });
        } else {
            try branches.append(try self.unionBranchFromStages(core.stages));
        }
    }

    var hints = std.array_list.Managed(ast.Hint).init(self.arena);
    if (tag_col) |tc|
        try hints.append(.{ .key = "tag", .value = .{ .ident = tc }, .pos = pos });
    if (schema_from) |h| try hints.append(h);

    try stages.append(.{
        .node = .{ .union_ = .{ .branches = try branches.toOwnedSlice(), .positional = positional, .pos = pos } },
        .hints = try hints.toOwnedSlice(),
        .pos = pos,
    });
    if (distinct) try stages.append(.{ .node = .{ .distinct = .{ .on = null } }, .pos = pos });
}

/// `cores` with a `WITH (schema_from = ...)` written after the last branch taken
/// off that branch's read into `out`: it names the union's schema, which no
/// single read has.
fn liftSchemaFrom(self: *Parser, cores: []const Core, out: *?ast.Hint) Error![]const Core {
    if (cores.len == 0) return cores;
    const last = cores[cores.len - 1];
    if (last.stages.len == 0) return cores;
    const hs = last.stages[0].hints;
    const at = for (hs, 0..) |h, i| {
        if (std.mem.eql(u8, h.key, "schema_from")) break i;
    } else return cores;
    out.* = hs[at];
    const kept = try self.arena.alloc(ast.Hint, hs.len - 1);
    @memcpy(kept[0..at], hs[0..at]);
    @memcpy(kept[at..], hs[at + 1 ..]);
    const st = try self.arena.dupe(ast.Stage, last.stages);
    st[0].hints = kept;
    const cs = try self.arena.dupe(Core, cores);
    cs[cs.len - 1].stages = st;
    return cs;
}

/// `USING (a, b)`: the right side's columns of those names are renamed apart, the
/// join keys on them, and a select after the join lists each name once, first,
/// as SQL does — the left value, or under a right or full join the first non-null
/// of the two. Each side's own copy stays, the left one renamed apart too, for
/// `t.k` and `t.*` to name.
///
/// In a part of a comma list past the first (`part`) a table before the comma may have the
/// name as well. Where one table of the part is known to have it (`Comma.Part.owner`), that
/// table's column is the left value and is left as it stands, written with its table and
/// put first only for a `*` (`Comma.asWritten`); else the join refuses a name that a table
/// before the comma has.
pub fn parseUsing(
    self: *Parser,
    kind: ast.JoinKind,
    binding: []const u8,
    jpos: Pos,
    part: ?Comma.Part,
    left_keys: *std.array_list.Managed(ast.QualName),
    right_keys: *std.array_list.Managed(ast.QualName),
) Error!struct { binding: []const u8, select: ?[]const ast.SelectItem, keys: []const AliasSet.UsingKey } {
    _ = try self.expect(.lparen);
    var names = std.array_list.Managed([]const u8).init(self.arena);
    while (true) {
        try names.append(try self.expectIdent());
        if (!self.eat(.comma)) break;
    }
    _ = try self.expect(.rparen);
    var renames = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    var left_renames = std.array_list.Managed(ast.SelectItem.Rename).init(self.arena);
    var items = std.array_list.Managed(ast.SelectItem).init(self.arena);
    var keys = std.array_list.Managed(AliasSet.UsingKey).init(self.arena);
    const owners = try self.arena.alloc([]const u8, names.items.len);
    for (names.items, owners) |k, *owner| {
        owner.* = if (part) |p| p.owner(k) else "";
        const own = owner.len > 0;
        const rk = try self.freshName("__uk{d}");
        const lk = try msgfmt.allocPrint(self.arena, "__ul{d}", .{self.derived_n});
        try renames.append(.{ .from = k, .to = rk });
        var lq = try self.singleName(k);
        if (own) {
            lq.parts = try self.arena.dupe([]const u8, &.{ owner.*, k });
        } else if (part) |p| lq.sides = try p.sides(self, k);
        try left_keys.append(lq);
        try right_keys.append(try self.singleName(rk));
        try keys.append(.{ .key = k, .left = (try self.singleName(lk)).parts, .right = (try self.singleName(rk)).parts, .later = part != null, .own = own });
        if (own) continue;
        try left_renames.append(.{ .from = k, .to = lk });
        const left = try self.mk(.{ .field = try self.singleName(k) });
        const value = if (kind == .right or kind == .full) blk: {
            const args = try self.arena.alloc(*ast.Expr, 2);
            args[0] = left;
            args[1] = try self.mk(.{ .field = try self.singleName(rk) });
            break :blk try self.mk(.{ .call = .{ .name = "coalesce", .args = args } });
        } else left;
        try items.append(.{ .computed = .{ .name = k, .expr = value } });
    }
    if (part) |p| try p.merge(names.items, owners);
    const apart = items.items.len > 0;
    try items.append(.{ .star_rename = try left_renames.toOwnedSlice() });

    const name = try self.freshName("__derived{d}_using");
    const st = try self.arena.alloc(ast.Stage, 2);
    st[0] = .{ .node = .{ .ref = binding }, .pos = jpos };
    st[1] = .{ .node = .{ .select = try self.arena.dupe(ast.SelectItem, &.{.{ .star_rename = try renames.toOwnedSlice() }}) }, .pos = jpos };
    try self.bindHidden(name, st, jpos);
    return .{ .binding = name, .select = if (apart) try items.toOwnedSlice() else null, .keys = try keys.toOwnedSlice() };
}
