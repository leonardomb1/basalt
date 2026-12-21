//! Table functions and subqueries: a call inlined as a binding, a correlated call
//! decorrelated into a join, derived tables, and `IN (SELECT ...)` lifted into a semi
//! join.

const Parser = @import("../sql_parser.zig").Parser;
const AliasSet = @import("../sql_parser.zig").AliasSet;
const Correlated = Parser.Correlated;
const Derived = Parser.Derived;
const Error = @import("../sql_parser.zig").Error;
const LateralKey = Parser.LateralKey;
const Pos = @import("../sql_parser.zig").Pos;
const TableCall = Parser.TableCall;
const TableFrame = @import("../sql_parser.zig").TableFrame;
const Token = @import("../sql_parser.zig").Token;
const ast = @import("../ast.zig");
const query = @import("query.zig");
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const expand = @import("../expand.zig");
const max_tvf_depth = @import("../sql_parser.zig").max_tvf_depth;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const table_builtins = @import("../table_builtins.zig");

fn findTableFn(self: *Parser, name: []const u8) ?ast.FnDecl {
    var i = self.table_fns.items.len;
    while (i > 0) {
        i -= 1;
        if (eqlNoCase(self.table_fns.items[i].name, name)) return self.table_fns.items[i];
    }
    return null;
}

/// Where a table function is called: FROM, a JOIN's right side, or `JOIN LATERAL`.
pub const Place = enum { from, join, lateral };

/// The view `name` declares, the latest of that name, if it is one.
pub fn findView(self: *Parser, name: []const u8) ?ast.FnDecl {
    const fd = findTableFn(self, name) orelse return null;
    return if (fd.view) fd else null;
}

/// A view read by its bare name in FROM or JOIN: its query inlined as a call with no
/// arguments.
pub fn readView(self: *Parser, fd: ast.FnDecl, pos: Pos) Error!TableCall {
    return expandCall(self, fd, &.{}, pos, .from);
}

/// A `WITH` name as bound: itself, or inside a table function's body a name unique
/// to this call.
pub fn cteName(self: *Parser, name: []const u8) Error![]const u8 {
    const f = self.tvf orelse return name;
    const bname = try msgfmt.allocPrint(self.arena, "__tvf{d}_{s}", .{ f.id, name });
    try f.ctes.append(.{ name, bname });
    return bname;
}

/// Parse a table function's body once at its declaration, where mistakes are reported,
/// binding nothing; returns its tokens for every call to re-parse, and the parse.
pub fn checkTableBody(self: *Parser) Error!struct { toks: []const Token, check: ast.TableCheck } {
    const start = self.i;
    const let_base = self.let_names.items.len;
    defer self.let_names.shrinkRetainingCapacity(let_base);
    var frame = TableFrame{ .names = &.{}, .args = &.{}, .ctes = .init(self.arena), .id = 0 };
    const outer = self.tvf;
    self.tvf = &frame;
    defer self.tvf = outer;
    var discard = std.array_list.Managed(ast.Stmt).init(self.arena);
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    try self.parseQuery(&discard, &stages);
    try self.endStmt();
    const body = self.toks[start..self.i];
    const toks = try self.arena.alloc(Token, body.len + 1);
    @memcpy(toks[0..body.len], body);
    const last = body[body.len - 1];
    toks[body.len] = .{ .tag = .eof, .text = "", .line = last.line, .col = last.col, .file = last.file };
    const pos: Pos = .{ .line = body[0].line, .col = body[0].col, .file = body[0].file };
    return .{ .toks = toks, .check = .{ .bindings = try discard.toOwnedSlice(), .pipeline = .{ .stages = try stages.toOwnedSlice(), .pos = pos } } };
}

/// `f(args)` in FROM or JOIN: bind the arguments, re-parse the body, and lower it to a
/// binding like a derived table, so a filter on the call still reaches the source.
/// The bindings the query around the call has made so far (a derived table before
/// it) are set aside while the body parses, so only the body's own count as its.
pub fn callTableFn(self: *Parser, name: []const u8, pos: Pos, place: Place) Error!TableCall {
    const fd = findTableFn(self, name) orelse {
        if (table_builtins.lookup(name) != null)
            return self.fail(pos, "`{s}(...)` is a built-in table source, read in FROM; to join it, name it in a CTE first: WITH t AS (SELECT * FROM {s}(...))", .{ name, name });
        return self.fail(pos, "unknown table function `{s}` — declare it with CREATE FUNCTION {s}(...) RETURNS TABLE AS SELECT ...", .{ name, name });
    };
    _ = try self.expect(.lparen);
    var args = std.array_list.Managed(*ast.Expr).init(self.arena);
    if (!self.at(.rparen)) {
        try args.append(try self.parseExpr());
        while (self.eat(.comma)) try args.append(try self.parseExpr());
    }
    _ = try self.expect(.rparen);
    return expandCall(self, fd, args.items, pos, place);
}

/// Table function `fd` called with `given` at `pos`: the defaults bound for what is
/// not given, the body re-parsed and lowered to a binding.
fn expandCall(self: *Parser, fd: ast.FnDecl, given: []const *ast.Expr, pos: Pos, place: Place) Error!TableCall {
    const lateral = place == .lateral;
    var args = std.array_list.Managed(*ast.Expr).init(self.arena);
    try args.appendSlice(given);
    const n = args.items.len;
    if (try expand.arityError(self.arena, fd, n)) |m| return self.fail(pos, "{s}", .{m});
    for (fd.params[n..]) |p| try args.append(p.default.?);
    const names = try self.arena.alloc([]const u8, fd.params.len);
    var correlated = std.array_list.Managed(Correlated).init(self.arena);
    for (fd.params, args.items, names, 1..) |p, *a, *nm, i| {
        nm.* = p.name;
        if (!self.constItemExpr(a.*)) {
            const column = a.*.* == .field and !a.*.field.dollar;
            if (lateral) {
                const marker = try self.mk(.{ .field = .{ .parts = try self.arena.dupe([]const u8, &.{ "\x00lateral", p.name }) } });
                try correlated.append(.{ .param = p.name, .arg = a.*, .marker = marker });
                a.* = marker;
                continue;
            }
            if (column and place == .join)
                return self.fail(pos, "`{s}`: argument {d} (`{s}`) names a column — pass a row's value with `JOIN LATERAL {s}(...)`", .{ fd.name, i, p.name, fd.name });
            return self.fail(pos, "`{s}`: argument {d} (`{s}`) must be a constant — a literal, a `$param`, or an expression over them", .{ fd.name, i, p.name });
        }
        if (try expand.bindArg(self.arena, fd, i - 1, a)) |m| return self.fail(pos, "{s}", .{m});
    }
    if (self.tvf_depth >= max_tvf_depth)
        return self.fail(pos, "table function `{s}` nests more than {d} calls deep — does it reach itself?", .{ fd.name, max_tvf_depth });

    self.derived_n += 1;
    var frame = TableFrame{ .names = names, .args = args.items, .ctes = .init(self.arena), .id = self.derived_n };
    const saved_toks = self.toks;
    const saved_i = self.i;
    const outer = self.tvf;
    self.toks = fd.body.table;
    self.i = 0;
    self.tvf = &frame;
    self.tvf_depth += 1;
    defer {
        self.toks = saved_toks;
        self.i = saved_i;
        self.tvf = outer;
        self.tvf_depth -= 1;
    }
    var inner = std.array_list.Managed(ast.Stmt).init(self.arena);
    var stages = std.array_list.Managed(ast.Stage).init(self.arena);
    const around = try self.arena.dupe(ast.Stmt, self.pending_bindings.items);
    self.pending_bindings.clearRetainingCapacity();
    self.parseQuery(&inner, &stages) catch |e| return self.inTableFn(e, fd.name, pos);
    self.endStmt() catch |e| return self.inTableFn(e, fd.name, pos);
    try self.pending_bindings.insertSlice(0, around);
    if (try httpCall(self, fd, pos, stages.items, inner.items, args.items, correlated.items)) |lk| {
        if (lateral) return .{ .lookup = lk };
        return .{ .binding = try oneRowCall(self, fd.name, pos, lk) };
    }
    for (stages.items) |st| if (perRowHint(st.hints)) |h| return self.perRowOnly(h);
    const keys = if (correlated.items.len == 0) &.{} else try self.decorrelate(fd.name, pos, &stages, inner.items, correlated.items);

    const bname = try msgfmt.allocPrint(self.arena, "__tvf{d}_{s}", .{ frame.id, fd.name });
    try self.let_names.append(bname);
    try self.pending_bindings.appendSlice(inner.items);
    try self.pending_bindings.append(.{ .binding = .{
        .name = bname,
        .pipeline = .{ .stages = try stages.toOwnedSlice(), .pos = pos },
        .pos = pos,
    } });
    return .{ .binding = bname, .keys = keys };
}

/// Turn each `x = $param` of a `JOIN LATERAL` body into an output column the join
/// matches: one read and a hash join, not a query per row. Refused when the body has a
/// LIMIT, DISTINCT, GROUP BY or window, or uses `$param` any other way.
pub fn decorrelate(self: *Parser, name: []const u8, pos: Pos, stages: *std.array_list.Managed(ast.Stage), inner: []const ast.Stmt, cor: []const Correlated) Error![]const LateralKey {
    const p0 = cor[0].param;
    for (cor) |c| if (c.arg.* != .field or c.arg.field.dollar)
        return self.fail(pos, "`{s}`: `${s}` gets a row's value matched in the body's WHERE, so pass a column, not an expression", .{ name, c.param });
    for (stages.items) |st| switch (st.node) {
        .read, .ref, .join, .filter, .select => {},
        else => return self.fail(pos, "`{s}`: a row's column passed as `${s}` needs a body that is a plain SELECT ... FROM ... WHERE — this one has {s}, which the join could not apply per row", .{ name, p0, stageWord(st.node) }),
    };
    for (inner) |stmt| {
        if (stmt != .binding) continue;
        for (stmt.binding.pipeline.stages) |st| {
            if (stageMentions(st, cor)) |pn|
                return self.fail(pos, "`{s}`: `${s}` reaches a WITH or a table function inside the body — with a row's column, it may only appear as `column = ${s}` in the body's WHERE", .{ name, pn, pn });
        }
    }

    var eqs = std.array_list.Managed(struct { cor: usize, col: ast.QualName }).init(self.arena);
    var k: usize = 0;
    while (k < stages.items.len) {
        const st = &stages.items[k];
        if (st.node != .filter) {
            k += 1;
            continue;
        }
        var parts = std.array_list.Managed(*ast.Expr).init(self.arena);
        try ast.splitAnd(*ast.Expr, st.node.filter, &parts);
        var keep = std.array_list.Managed(*ast.Expr).init(self.arena);
        for (parts.items) |cj| {
            if (eqOfMarker(cj, cor)) |m| {
                try eqs.append(.{ .cor = m.cor, .col = m.col });
                continue;
            }
            for (cor) |c| if (containsExpr(cj, c.marker))
                return self.fail(pos, "`{s}`: with a row's column, `${s}` may only appear as `column = ${s}` in the body's WHERE", .{ name, c.param, c.param });
            try keep.append(cj);
        }
        if (keep.items.len == 0) {
            _ = stages.orderedRemove(k);
            continue;
        }
        st.node = .{ .filter = (try self.andAll(keep.items)).? };
        k += 1;
    }
    for (cor, 0..) |c, ci| {
        for (eqs.items) |q| {
            if (q.cor == ci) break;
        } else return self.fail(pos, "`{s}`: `${s}` gets a row's column, but the body never says `column = ${s}` in its WHERE — that is what the join matches on", .{ name, c.param, c.param });
    }

    var sel_at: ?usize = null;
    for (stages.items, 0..) |st, i| if (st.node == .select) {
        sel_at = i;
    };
    var items = std.array_list.Managed(ast.SelectItem).init(self.arena);
    if (sel_at) |si| try items.appendSlice(stages.items[si].node.select) else try items.append(.star);
    for (items.items) |*it| {
        if (it.* != .computed) continue;
        for (cor, 0..) |c, ci| {
            if (it.computed.expr == c.marker) {
                const q = for (eqs.items) |e| {
                    if (e.cor == ci) break e.col;
                } else unreachable;
                it.computed.expr = try self.mk(.{ .field = q });
            } else if (containsExpr(it.computed.expr, c.marker))
                return self.fail(pos, "`{s}`: with a row's column, `${s}` may only be a SELECT item on its own (it is then the column it equals)", .{ name, c.param });
        }
    }
    const keys = try self.arena.alloc(LateralKey, eqs.items.len);
    for (eqs.items, keys) |q, *key| {
        const out = outputNameOf(items.items, q.col) orelse blk: {
            const pn = cor[q.cor].param;
            for (items.items) |it| {
                const taken = switch (it) {
                    .field => |f| std.mem.eql(u8, f.last(), pn),
                    .computed => |cc| std.mem.eql(u8, cc.name, pn),
                    else => false,
                };
                if (taken) return self.fail(pos, "`{s}`: the body's output already has a column `{s}`; select `{s}` so the join can match on it", .{ name, pn, q.col.last() });
            }
            try items.append(.{ .computed = .{ .name = pn, .expr = try self.mk(.{ .field = q.col }) } });
            break :blk pn;
        };
        key.* = .{ .left = cor[q.cor].arg.field, .right = out };
    }
    const sel = ast.Stage{ .node = .{ .select = try items.toOwnedSlice() }, .pos = pos };
    if (sel_at) |si| stages.items[si] = sel else try stages.append(sel);
    return keys;
}

/// A function parameter's hole in a request, renamed so a script's `PARAM` or loop
/// variable of the same name, rendered into the request before it is sent, cannot
/// take it.
pub const arg_hole = "__arg_";

/// The lookup calling `fd` per row, when its body is one http read (`SELECT ... FROM
/// conn.GET(...)`) and the call passes a row's value or the request holds a `${p}`
/// hole; null for any other body, which lowers as a derived table. A row's value
/// written `$p` in the path is that hole too.
fn httpCall(self: *Parser, fd: ast.FnDecl, pos: Pos, stages: []const ast.Stage, inner: []const ast.Stmt, args: []const *ast.Expr, cor: []const Correlated) Error!?ast.Lookup {
    if (stages.len == 0 or stages[0].node != .read) return null;
    const rd = stages[0].node.read;
    const kind = self.connType(rd.connector) orelse return null;
    if (!std.mem.eql(u8, kind, "http") or rd.form != .path) return null;
    const names = try self.arena.alloc([]const u8, fd.params.len);
    for (fd.params, names) |p, *n| n.* = try msgfmt.allocPrint(self.arena, arg_hole ++ "{s}", .{p.name});
    const path = try ownHoles(self, rd.form.path, fd, cor);
    const hints = try self.arena.dupe(ast.Hint, stages[0].hints);
    var holes = expand.paramHole(path, names) != null;
    for (hints) |*h| switch (h.value) {
        .str => |t| {
            h.value = .{ .str = try ownHoles(self, t, fd, cor) };
            holes = holes or expand.paramHole(h.value.str, names) != null;
        },
        else => {},
    };
    if (cor.len == 0 and !holes) return null;
    if (inner.len > 0 or stages.len != 2 or stages[1].node != .select)
        return self.fail(pos, "`{s}`: a function called per row is one request and its typed columns — SELECT CAST(<field> AS <type>) AS name, ... FROM {s}.GET(...) or .POST(...)", .{ fd.name, rd.connector });
    const items = stages[1].node.select;
    for (items) |it| if (it != .computed or it.computed.expr.* != .cast)
        return self.fail(pos, "`{s}`: a function called per row types each column, so planning calls nothing — CAST(<field> AS <type>) AS name", .{fd.name});
    if (perRowHint(hints)) |b| if (std.mem.eql(u8, b.key, "batch")) {
        const outside = expand.paramHole(path, names) orelse for (hints) |h| {
            if (std.mem.eql(u8, h.key, "body") or h.value != .str) continue;
            if (expand.paramHole(h.value.str, names)) |p| break p;
        } else null;
        if (outside) |p| return self.fail(b.pos, "`{s}`: `${{{s}}}` outside the body cannot carry a batch of rows; with `batch`, a parameter goes in the JSON body", .{ fd.name, p[arg_hole.len..] });
    };
    const call_args = try self.arena.dupe(*ast.Expr, args);
    for (cor) |c| for (fd.params, call_args) |p, *a| {
        if (std.mem.eql(u8, p.name, c.param)) a.* = c.arg;
    };
    return .{ .conn = rd.connector, .name = fd.name, .path = path, .hints = hints, .params = names, .args = call_args, .items = items, .hidden = "" };
}

/// A reply's item holds its nested objects as JSON text, so in the stages that read
/// an http connection's items, up to its first SELECT, a path into one (`message.content`,
/// `r.message.meta.n`) is `json_get(message, 'content')`: one value out of it, as
/// text, which a CAST types.
pub fn httpPaths(self: *Parser, stages: []ast.Stage, aliases: *const AliasSet) Error!void {
    if (stages.len < 2 or stages[0].node != .read) return;
    const rd = stages[0].node.read;
    const kind = self.connType(rd.connector) orelse return;
    if (!std.mem.eql(u8, kind, "http") or rd.form != .path) return;
    const Ctx = struct {
        p: *Parser,
        aliases: *const AliasSet,
        fn recur(c: @This(), e: *const ast.Expr) Error!*ast.Expr {
            if (e.* != .field) return ast.rebuildExpr(c.p.arena, e, c, recur);
            const q = e.field;
            const k: usize = if (c.aliases.knows(q.parts[0])) 1 else 0;
            if (q.dollar or q.parts.len < k + 2) return @constCast(e);
            var base = q;
            base.parts = q.parts[0 .. k + 1];
            const args = try c.p.arena.alloc(*ast.Expr, 2);
            args[0] = try c.p.mk(.{ .field = base });
            args[1] = try c.p.mk(.{ .str_lit = try std.mem.join(c.p.arena, ".", q.parts[k + 1 ..]) });
            return c.p.mk(.{ .call = .{ .name = "json_get", .args = args } });
        }
    };
    const c = Ctx{ .p = self, .aliases = aliases };
    for (stages[1..]) |*st| switch (st.node) {
        .filter => |f| st.node = .{ .filter = try c.recur(f) },
        .aggregate => |ag| {
            const aggs = try self.arena.dupe(ast.AggItem, ag.aggs);
            for (aggs) |*a| if (a.arg) |e| {
                a.arg = try c.recur(e);
            };
            st.node.aggregate.aggs = aggs;
        },
        .select => |items| {
            const out = try self.arena.dupe(ast.SelectItem, items);
            for (out) |*it| if (it.* == .computed) {
                it.computed.expr = try c.recur(it.computed.expr);
            };
            st.node = .{ .select = out };
            return;
        },
        else => {},
    };
}

/// The first `batch` or `concurrency` of `hints`, options of a function called per
/// row, or null.
pub fn perRowHint(hints: []const ast.Hint) ?ast.Hint {
    for (hints) |h| if (std.mem.eql(u8, h.key, "batch") or std.mem.eql(u8, h.key, "concurrency")) return h;
    return null;
}

/// `text` with each hole of a parameter of `fd`, `${p}` or a row's value written
/// `$p` (`${\x00lateral.p}`), as its reserved `${__arg_p}`.
fn ownHoles(self: *Parser, text: []const u8, fd: ast.FnDecl, cor: []const Correlated) Error![]const u8 {
    var out = text;
    for (cor) |c| {
        const marked = try msgfmt.allocPrint(self.arena, "${{\x00lateral.{s}}}", .{c.param});
        out = try std.mem.replaceOwned(u8, self.arena, out, marked, try msgfmt.allocPrint(self.arena, "${{{s}}}", .{c.param}));
    }
    for (fd.params) |p| {
        const plain = try msgfmt.allocPrint(self.arena, "${{{s}}}", .{p.name});
        out = try std.mem.replaceOwned(u8, self.arena, out, plain, try msgfmt.allocPrint(self.arena, "${{" ++ arg_hole ++ "{s}}}", .{p.name}));
    }
    return out;
}

/// A call whose arguments are all constants, of a function `httpCall` lowers: the
/// lookup over a single row, its items the binding's rows.
fn oneRowCall(self: *Parser, name: []const u8, pos: Pos, found: ast.Lookup) Error![]const u8 {
    self.derived_n += 1;
    var lk = found;
    lk.hidden = "\x00lookup";
    const row = "\x00call";
    const one = try self.arena.dupe(*ast.Expr, &.{try self.mk(.{ .int_lit = 1 })});
    const out = try self.arena.alloc(ast.SelectItem, lk.items.len);
    for (lk.items, out) |it, *o| o.* = .{ .computed = .{ .name = it.computed.name, .expr = try self.mk(.{ .field = .{ .parts = try self.arena.dupe([]const u8, &.{ row, it.computed.name }) } }) } };
    const stages = try self.arena.dupe(ast.Stage, &.{
        .{ .node = .{ .read = .{ .connector = "range", .form = .{ .builtin = .{ .name = "range", .args = one } } } }, .pos = pos },
        .{ .node = .{ .lookup = lk }, .pos = pos },
        .{ .node = .{ .explode = .{ .field = lk.hidden, .as_name = row } }, .pos = pos },
        .{ .node = .{ .select = out }, .pos = pos },
    });
    const bname = try msgfmt.allocPrint(self.arena, "__tvf{d}_{s}", .{ self.derived_n, name });
    try self.let_names.append(bname);
    try self.pending_bindings.append(.{ .binding = .{ .name = bname, .pipeline = .{ .stages = stages, .pos = pos }, .pos = pos } });
    return bname;
}

/// The error for `h`, a per-row option on a read that sends one request.
pub fn perRowOnly(self: *Parser, h: ast.Hint) Error {
    return self.fail(h.pos, "`{s}` is for a function called per row (JOIN LATERAL f(t.col), or a `${{param}}` in its request); this read sends one request", .{h.key});
}

/// Name the call that reached an error inside a table function's body, once, at
/// the call the script wrote.
pub fn inTableFn(self: *Parser, e: Error, name: []const u8, pos: Pos) Error {
    if (e == error.ParseFailed and self.tvf_depth == 1)
        self.diag.msg = msgfmt.allocPrint(self.arena, "in `{s}` called at {d}:{d}: {s}", .{ name, pos.line, pos.col, self.diag.msg }) catch self.diag.msg;
    return e;
}

/// `( <query> ) [AS] alias` in FROM or JOIN, lowered to a binding. Inner bindings
/// gather in a local list: sharing `parseQuery`'s own drain list once lost them.
pub fn parseDerivedTable(self: *Parser) Error!Derived {
    const dpos = self.curPos();
    _ = try self.expect(.lparen);
    var sub_stages = std.array_list.Managed(ast.Stage).init(self.arena);
    var inner_bindings = std.array_list.Managed(ast.Stmt).init(self.arena);
    try self.parseQuery(&inner_bindings, &sub_stages);
    _ = try self.expect(.rparen);

    _ = self.eatKw("as");
    var alias: ?[]const u8 = null;
    var alias_pos = dpos;
    if (self.atAlias()) {
        alias = self.advance().text;
        alias_pos = self.prevPos();
        if (self.at(.lparen)) try query.renameColumns(self, &sub_stages, alias.?, try query.columnList(self), alias_pos);
    }
    const name = try derivedName(self, alias);
    try self.pending_bindings.appendSlice(inner_bindings.items);
    try self.bindHidden(name, try sub_stages.toOwnedSlice(), dpos);
    return .{ .binding = name, .alias = alias, .alias_pos = alias_pos };
}

fn derivedName(self: *Parser, alias: ?[]const u8) Error![]const u8 {
    self.derived_n += 1;
    const al = alias orelse return msgfmt.allocPrint(self.arena, "__derived{d}", .{self.derived_n});
    return msgfmt.allocPrint(self.arena, "__derived{d}_{s}", .{ self.derived_n, al });
}

const join_hint_keys = [_][]const u8{ "max_build", "join_order", "key_pushdown", "join_pushdown", "runtime_filter" };

/// A join's reading right side (path, `IDENTIFIER`, table or query), lowered as
/// `(SELECT * FROM it) alias` would be, with its read hints; the join's own
/// options in that `WITH (...)` (`join_hint_keys`) go to the join instead.
pub fn parseJoinRead(self: *Parser) Error!Derived {
    const rpos = self.curPos();
    var scratch = AliasSet{};
    var hints = std.array_list.Managed(ast.Hint).init(self.arena);
    const node = try self.parseFromSource(&scratch, &hints);
    var join_hints = std.array_list.Managed(ast.Hint).init(self.arena);
    if (self.isKw("with") and self.peekTag() == .lparen) {
        _ = self.advance();
        var written = std.array_list.Managed(ast.Hint).init(self.arena);
        try self.parseWithHints(&written);
        for (written.items) |h| {
            const to_join = for (join_hint_keys) |k| {
                if (std.ascii.eqlIgnoreCase(h.key, k)) break true;
            } else false;
            try (if (to_join) &join_hints else &hints).append(h);
        }
    }
    try self.settleExt(hints.items);
    const alias: ?[]const u8 = if (scratch.n > 0) scratch.names[0] else null;
    const name = try derivedName(self, alias);
    const stages = try self.arena.alloc(ast.Stage, 1);
    stages[0] = .{ .node = node, .hints = try hints.toOwnedSlice(), .pos = rpos };
    try self.bindHidden(name, stages, rpos);
    return .{ .binding = name, .alias = alias, .alias_pos = rpos, .join_hints = try join_hints.toOwnedSlice(), .own = scratch.implicit };
}

/// A parenthesized query in expression or LET position, `(` consumed, its bindings
/// routed to `pending_bindings`.
pub fn parseSubqueryPipeline(self: *Parser) Error!ast.Pipeline {
    const qpos = self.curPos();
    var sub_stages = std.array_list.Managed(ast.Stage).init(self.arena);
    var inner_bindings = std.array_list.Managed(ast.Stmt).init(self.arena);
    try self.parseQuery(&inner_bindings, &sub_stages);
    _ = try self.expect(.rparen);
    try self.pending_bindings.appendSlice(inner_bindings.items);
    return .{ .stages = try sub_stages.toOwnedSlice(), .pos = qpos };
}

/// Output name of a pipeline's single column, or null, walked back from the last
/// stage as the plan will resolve it. A positional set operation is named by its
/// first branch, a binding still pending, and so is a `SELECT *` over one.
pub fn firstOutName(self: *const Parser, stages: []const ast.Stage) ?[]const u8 {
    var i = stages.len;
    while (i > 0) {
        i -= 1;
        switch (stages[i].node) {
            .select => |items| {
                if (items.len != 1) return null;
                return switch (items[0]) {
                    .field => |f| f.last(),
                    .computed => |c| c.name,
                    .star => continue,
                    else => null,
                };
            },
            .ref => |name| return pendingOutName(self, name),
            .aggregate => |ag| {
                if (ag.by.len + ag.aggs.len != 1) return null;
                if (ag.aggs.len == 1) return ag.aggs[0].name;
                return ag.by[0].last();
            },
            .union_ => |u| {
                if (!u.positional or u.branches.len == 0) return null;
                const bp = u.branches[0].pipeline orelse return null;
                if (bp.stages.len != 1 or bp.stages[0].node != .ref) return null;
                return pendingOutName(self, bp.stages[0].node.ref);
            },
            .filter, .sort, .limit, .distinct => {},
            else => return null,
        }
    }
    return null;
}

/// `firstOutName` of the binding `name` the query being parsed has made, as a derived
/// table or a set operation's operand; null for any other.
fn pendingOutName(self: *const Parser, name: []const u8) ?[]const u8 {
    for (self.pending_bindings.items) |st| {
        if (st == .binding and std.mem.eql(u8, st.binding.name, name))
            return self.firstOutName(st.binding.pipeline.stages);
    }
    return null;
}

pub fn stageWord(n: ast.Stage.Node) []const u8 {
    return switch (n) {
        .aggregate => "a GROUP BY or an aggregate",
        .distinct => "DISTINCT",
        .limit => "a LIMIT",
        .sort => "an ORDER BY",
        .window => "a window function",
        .union_ => "a UNION, INTERSECT or EXCEPT",
        .explode => "an UNNEST",
        else => @tagName(n),
    };
}

/// The parameter a stage passes a `JOIN LATERAL` marker to, if any.
pub fn stageMentions(st: ast.Stage, cor: []const Correlated) ?[]const u8 {
    for (cor) |c| {
        const hit = switch (st.node) {
            .filter => |e| containsExpr(e, c.marker),
            .select => |items| for (items) |it| {
                if (it == .computed and containsExpr(it.computed.expr, c.marker)) break true;
            } else false,
            else => false,
        };
        if (hit) return c.param;
    }
    return null;
}

/// `col = $p` or `$p = col` for a `JOIN LATERAL` marker: which one, and `col`.
pub fn eqOfMarker(e: *const ast.Expr, cor: []const Correlated) ?struct { cor: usize, col: ast.QualName } {
    if (e.* != .binary or e.binary.op != .eq) return null;
    const b = e.binary;
    for (cor, 0..) |c, i| {
        const other = if (b.l == c.marker) b.r else if (b.r == c.marker) b.l else continue;
        if (other.* != .field or other.field.dollar) return null;
        return .{ .cor = i, .col = other.field };
    }
    return null;
}

/// The name `col` leaves the SELECT list under, as itself, renamed or in a `*`; null
/// otherwise. A computed item that only shares the name is not it.
pub fn outputNameOf(items: []const ast.SelectItem, col: ast.QualName) ?[]const u8 {
    const nm = col.last();
    for (items) |it| switch (it) {
        .field => |f| if (std.mem.eql(u8, f.last(), nm)) return nm,
        .computed => |cc| if (cc.expr.* == .field and std.mem.eql(u8, cc.expr.field.last(), nm)) return cc.name,
        .star, .star_of => return nm,
        .star_except => |ex| {
            for (ex) |x| {
                if (std.mem.eql(u8, x, nm)) break;
            } else return nm;
        },
        .star_rename => |rn| {
            for (rn) |r| {
                if (std.mem.eql(u8, r.from, nm)) return r.to;
            }
            return nm;
        },
        .star_replace => |rs| {
            for (rs) |r| {
                if (std.mem.eql(u8, r.from, nm) or std.mem.eql(u8, r.to, nm)) break;
            } else return nm;
        },
    };
    return null;
}

/// Whether `e` contains `needle` by pointer, to reject an `IN (SELECT ...)` sentinel
/// off the AND spine.
pub fn containsExpr(e: *const ast.Expr, needle: *const ast.Expr) bool {
    const S = struct {
        fn hit(n: *const ast.Expr, at: *const ast.Expr) ?bool {
            return if (at == n) true else null;
        }
    };
    return ast.anyExpr(e, needle, S.hit);
}

pub fn isSentinel(self: *Parser, e: *const ast.Expr) bool {
    for (self.pending_semijoins.items) |sj| {
        if (sj.sentinel == e) return true;
    }
    return false;
}

/// Remove the semi-join sentinels from a WHERE's top-level AND spine, returning what
/// remains (null if nothing). A sentinel under OR, NOT or CASE stays where it is,
/// marked for a mark join the predicate reads (`Correlate.markJoins`).
pub fn liftSemiJoins(self: *Parser, e: *ast.Expr, pos: Pos) Error!?*ast.Expr {
    if (self.isSentinel(e)) return null;
    if (e.* == .binary and e.binary.op == .@"and") {
        const l = try self.liftSemiJoins(e.binary.l, pos);
        const r = try self.liftSemiJoins(e.binary.r, pos);
        if (l == null) return r;
        if (r == null) return l;
        e.binary.l = l.?;
        e.binary.r = r.?;
        return e;
    }
    for (self.pending_semijoins.items) |*sj| {
        if (containsExpr(e, sj.sentinel)) sj.mark = true;
    }
    return e;
}
