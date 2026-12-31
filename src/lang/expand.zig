//! Plan-time expansion of user-defined scalar functions (`fn name(a,b) = expr`).
//!
//! `expandProgram` collects the `fn` declarations, then rewrites every expression
//! in the program so each call to a user fn is replaced by the fn's body with the
//! call's arguments substituted for the parameters (a hygienic inline expansion).
//! Expression-form declarations are dropped from the returned program, so the
//! type-checker, evaluator and planner never see them; table functions were
//! already expanded by the parser. Statement-form declarations survive, their
//! bodies expanded, as the macro table `CALL` renders at run time. Only top-level
//! declarations are collected. Recursion and arity mismatches are reported as
//! `ExpandFailed` with a message.
//!
//! The same pass replaces `$p.a.b` refs to `json` params with literals of the
//! resolved scalar, parsing the param's JSON once: a `-p` value, else a string
//! DEFAULT (a bare `p.a` is a column of a table aliased `p`).
//! Offline, with none of them, such refs become `null`.
//!
//! Depth alone does not bound the work: `f(x) = g(x) + g(x)` doubles per level, so
//! a 64-deep chain is 2^64 nodes, hence the `max_nodes` cap on the total.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const civil = @import("../base/civil.zig");
const test_host = @import("../testing/expand_host.zig");
const aggregates = @import("aggregates.zig");
const stats = @import("parse/stats.zig");
const parser = @import("sql_parser.zig");
const deeperThan = @import("parse/expr.zig").deeperThan;
const ast = @import("ast.zig");
const types = @import("types.zig");

pub const Error = error{ OutOfMemory, ExpandFailed };

const max_depth = 64;

const max_nodes = 250_000;

const Ctx = struct {
    arena: std.mem.Allocator,
    fns: *const std.StringHashMap(ast.FnDecl),
    json: *const std.StringHashMap(?std.json.Value),
    msg: *[]const u8,
    at: *?ast.Pos,
    pinned: bool = false,
    budget: usize = max_nodes,
    level: usize = 0,

    /// The innermost failing call names the place, as the error unwinds through its callers.
    fn pin(self: *Ctx, span: ?ast.Span) void {
        if (self.pinned) return;
        const sp = span orelse return;
        self.at.* = sp.start;
        self.pinned = true;
    }
};

const Subst = std.StringHashMap(*ast.Expr);

/// A JSON PARAM's value given as text, by `-p name=...` or a kernel's `params`.
pub const JsonArg = struct { name: []const u8, text: []const u8 };

/// Whether `name` is a scalar builtin, which a `CREATE FUNCTION` may not shadow; the
/// engine's registry lives above this layer, so the caller hands it in.
pub const IsBuiltin = *const fn (name: []const u8) bool;

fn expandProgram(arena: std.mem.Allocator, program: ast.Program, msg: *[]const u8) Error!ast.Program {
    return expandProgramWith(arena, program, &.{}, msg);
}

/// A JSON PARAM binds from its `args` text first, then a string DEFAULT; with
/// neither (offline `check`) its paths read as null.
fn expandProgramWith(arena: std.mem.Allocator, program: ast.Program, args: []const JsonArg, msg: *[]const u8) Error!ast.Program {
    var at: ?ast.Pos = null;
    return expandProgramAt(arena, program, args, msg, &at, test_host.isBuiltin);
}

/// `expandProgramWith`, with `at` set on failure to where the problem is: the failing
/// call, else the statement or declaration holding it.
pub fn expandProgramAt(arena: std.mem.Allocator, program: ast.Program, args: []const JsonArg, msg: *[]const u8, at: *?ast.Pos, is_builtin: IsBuiltin) Error!ast.Program {
    var fns = try collectFns(arena, program, msg, at, is_builtin);

    at.* = null;
    var json = std.StringHashMap(?std.json.Value).init(arena);
    var has_json = false;
    for (program.stmts) |s| if (s == .param and s.param.is_json) {
        has_json = true;
    };
    if (has_json) {
        for (program.stmts) |s| if (s == .param and s.param.is_json) {
            at.* = s.param.pos;
            var val: ?std.json.Value = null;
            if (s.param.default) |d| if (d.* == .str_lit) {
                val = parseJsonArg(arena, s.param.name, d.str_lit, msg) catch |e| return e;
            };
            for (args) |arg| if (std.mem.eql(u8, arg.name, s.param.name)) {
                val = parseJsonArg(arena, s.param.name, arg.text, msg) catch |e| return e;
            };
            try json.put(s.param.name, val);
        };
    }

    at.* = null;
    var cx = Ctx{ .arena = arena, .fns = &fns, .json = &json, .msg = msg, .at = at };
    var out = std.array_list.Managed(ast.Stmt).init(arena);
    for (program.stmts) |s| {
        if (s == .func and s.func.body != .stmts) continue;
        at.* = ast.stmtPos(s);
        try out.append(try expandStmt(&cx, s));
    }
    return .{ .stmts = try out.toOwnedSlice() };
}

/// The program's `CREATE FUNCTION`s by name, a redefinition of a builtin, or of a
/// name without `OR REPLACE`, refused.
fn collectFns(arena: std.mem.Allocator, program: ast.Program, msg: *[]const u8, at: *?ast.Pos, is_builtin: IsBuiltin) Error!std.StringHashMap(ast.FnDecl) {
    var fns = std.StringHashMap(ast.FnDecl).init(arena);
    for (program.stmts) |s| if (s == .func) {
        at.* = s.func.pos;
        if (is_builtin(s.func.name) or aggregates.lookup(s.func.name) != null or stats.isStat(s.func.name)) {
            msg.* = msgfmt.allocPrint(arena, "`{s}` is a built-in function and cannot be redefined", .{s.func.name}) catch "CREATE FUNCTION shadows a builtin";
            return error.ExpandFailed;
        }
        if (!s.func.replace) if (fns.get(s.func.name)) |before| {
            const what = if (before.view) "view" else "function";
            const how = if (s.func.view) "VIEW" else "FUNCTION";
            msg.* = msgfmt.allocPrint(arena, "{s} `{s}` is already defined — use CREATE OR REPLACE {s}", .{ what, s.func.name, how }) catch "duplicate CREATE FUNCTION";
            return error.ExpandFailed;
        };
        try fns.put(s.func.name, s.func);
    };
    return fns;
}

/// A table function's body as declared, with the scalar functions it calls inlined,
/// so `check` types it as each call, expanded, will be.
pub fn expandTableCheck(arena: std.mem.Allocator, program: ast.Program, tc: ast.TableCheck, msg: *[]const u8, at: *?ast.Pos, is_builtin: IsBuiltin) Error!ast.TableCheck {
    var fns = try collectFns(arena, program, msg, at, is_builtin);
    var json = std.StringHashMap(?std.json.Value).init(arena);
    at.* = null;
    var cx = Ctx{ .arena = arena, .fns = &fns, .json = &json, .msg = msg, .at = at };
    return .{ .bindings = try expandBlock(&cx, tc.bindings), .pipeline = try expandPipeline(&cx, tc.pipeline) };
}

fn expandStmt(cx: *Ctx, s: ast.Stmt) Error!ast.Stmt {
    return switch (s) {
        .kind => s,
        .param => |p| .{ .param = .{ .name = p.name, .ty = p.ty, .default = if (p.default) |d| try expandExpr(cx, d, null, 0) else null, .pos = p.pos, .is_json = p.is_json } },
        .connection => |c| blk: {
            var out = c;
            out.config = try expandAttrs(cx, c.config);
            break :blk .{ .connection = out };
        },
        .binding => |b| .{ .binding = .{ .name = b.name, .pipeline = try expandPipeline(cx, b.pipeline), .pos = b.pos } },
        .output => |p| .{ .output = try expandPipeline(cx, p) },
        .explain => |e| .{ .explain = .{ .mode = e.mode, .pipeline = try expandPipeline(cx, e.pipeline), .pos = e.pos } },
        .for_each => |fe| blk: {
            var body = std.array_list.Managed(ast.Stmt).init(cx.arena);
            for (fe.body) |st| {
                try body.append(try expandStmt(cx, st));
            }
            const source: ast.ForSource = switch (fe.source) {
                .pipeline => |p| .{ .pipeline = try expandPipeline(cx, p) },
                else => fe.source,
            };
            break :blk .{ .for_each = .{ .var_names = fe.var_names, .var_types = fe.var_types, .source = source, .hints = fe.hints, .body = try body.toOwnedSlice(), .pos = fe.pos, .explain = fe.explain } };
        },
        .match => |m| .{ .match = try expandStmtMatch(cx, m) },
        .let_const => |l| .{ .let_const = .{
            .name = l.name,
            .expr = if (l.expr) |e| try expandExpr(cx, e, null, 0) else null,
            .query = if (l.query) |q| try expandPipeline(cx, q) else null,
            .pos = l.pos,
        } },
        .let_table => |l| .{ .let_table = .{ .name = l.name, .pipeline = try expandPipeline(cx, l.pipeline), .pos = l.pos } },
        .print => |p| .{ .print = .{ .expr = try expandExpr(cx, p.expr, null, 0), .pos = p.pos } },
        .call => |c| try expandCallStmt(cx, c),
        .refresh => s,
        .throw => |t| .{ .throw = .{
            .message = try expandExpr(cx, t.message, null, 0),
            .when = if (t.when) |w| try expandExpr(cx, w, null, 0) else null,
            .pos = t.pos,
        } },
        .func => |fd| if (fd.body != .stmts) s else .{ .func = .{
            .name = fd.name,
            .params = fd.params,
            .body = .{ .stmts = try expandBlock(cx, fd.body.stmts) },
            .replace = fd.replace,
            .pos = fd.pos,
        } },
    };
}

fn expandBlock(cx: *Ctx, stmts: []const ast.Stmt) Error![]const ast.Stmt {
    var out = std.array_list.Managed(ast.Stmt).init(cx.arena);
    for (stmts) |st| {
        if (st == .func) continue;
        try out.append(try expandStmt(cx, st));
    }
    return try out.toOwnedSlice();
}

/// Resolve `CALL f(args)` to a statement-form declaration with defaults filled.
/// The arguments stay expressions; `run.zig` const-evaluates them at the call site.
fn expandCallStmt(cx: *Ctx, c: ast.CallStmt) Error!ast.Stmt {
    const fd = cx.fns.get(c.name) orelse {
        if (std.mem.startsWith(u8, c.name, "delta_") or std.mem.startsWith(u8, c.name, "iceberg_") or std.mem.eql(u8, c.name, "execute_on")) {
            const args = try cx.arena.alloc(*ast.Expr, c.args.len);
            for (c.args, 0..) |a, i| args[i] = try expandExpr(cx, a, null, 0);
            return .{ .call = .{ .name = c.name, .args = args, .pos = c.pos, .explain = c.explain } };
        }
        cx.msg.* = msgfmt.allocPrint(cx.arena, "CALL: no function named `{s}`", .{c.name}) catch "CALL: unknown function";
        return error.ExpandFailed;
    };
    switch (fd.body) {
        .stmts => {},
        .expr => {
            cx.msg.* = msgfmt.allocPrint(cx.arena, "`{s}` is a scalar function — use it in an expression, not CALL", .{c.name}) catch "CALL of a scalar function";
            return error.ExpandFailed;
        },
        .table => {
            cx.msg.* = msgfmt.allocPrint(cx.arena, "`{s}` is a table function — read it with FROM {s}(...), not CALL", .{ c.name, c.name }) catch "CALL of a table function";
            return error.ExpandFailed;
        },
    }
    const args = try cx.arena.alloc(*ast.Expr, c.args.len);
    for (c.args, 0..) |a, i| args[i] = try expandExpr(cx, a, null, 0);
    const full = try checkArgTypes(cx, fd, try fillDefaults(cx, fd, args));
    return .{ .call = .{ .name = c.name, .args = full, .pos = c.pos, .explain = c.explain } };
}

fn expandAttrs(cx: *Ctx, attrs: []const ast.Attr) Error![]const ast.Attr {
    const out = try cx.arena.alloc(ast.Attr, attrs.len);
    for (attrs, 0..) |a, i| out[i] = .{ .key = a.key, .value = try expandExpr(cx, a.value, null, 0), .pos = a.pos };
    return out;
}

fn expandPipeline(cx: *Ctx, p: ast.Pipeline) Error!ast.Pipeline {
    const stages = try cx.arena.alloc(ast.Stage, p.stages.len);
    for (p.stages, 0..) |st, i| stages[i] = .{ .node = try expandNode(cx, st.node), .hints = st.hints, .pos = st.pos };
    return .{ .stages = stages, .pos = p.pos, .show = p.show };
}

fn expandNode(cx: *Ctx, n: ast.Stage.Node) Error!ast.Stage.Node {
    return switch (n) {
        .filter => |e| .{ .filter = try expandExpr(cx, e, null, 0) },
        .select => |items| .{ .select = try expandSelect(cx, items) },
        .aggregate => |ag| blk: {
            const aggs = try cx.arena.alloc(ast.AggItem, ag.aggs.len);
            for (ag.aggs, 0..) |a, i| aggs[i] = .{ .name = a.name, .func = a.func, .arg = if (a.arg) |e| try expandExpr(cx, e, null, 0) else null, .distinct = a.distinct };
            break :blk .{ .aggregate = .{ .aggs = aggs, .by = ag.by, .by_rest = ag.by_rest, .on_empty = ag.on_empty, .rolls = ag.rolls } };
        },
        .join => |j| blk: {
            var jj = j;
            if (j.right_filter) |e| jj.right_filter = try expandExpr(cx, e, null, 0);
            if (j.residual) |e| jj.residual = try expandExpr(cx, e, null, 0);
            const keys = try cx.arena.dupe(ast.DeferredKey, j.deferred);
            for (keys) |*k| {
                k.a = try expandExpr(cx, k.a, null, 0);
                k.b = try expandExpr(cx, k.b, null, 0);
                if (k.where) |w| k.where = try expandExpr(cx, w, null, 0);
            }
            jj.deferred = keys;
            break :blk .{ .join = jj };
        },
        .window => |w| blk: {
            var ww = w;
            const funcs = try cx.arena.dupe(ast.WindowFunc, w.funcs);
            for (funcs) |*f| {
                if (f.default) |e| f.default = try expandExpr(cx, e, null, 0);
                if (f.offset_expr) |e| f.offset_expr = try expandExpr(cx, e, null, 0);
            }
            ww.funcs = funcs;
            break :blk .{ .window = ww };
        },
        .lookup => |lk| blk: {
            var ll = lk;
            const args = try cx.arena.alloc(*ast.Expr, lk.args.len);
            for (lk.args, args) |a, *o| o.* = try expandExpr(cx, a, null, 0);
            ll.args = args;
            break :blk .{ .lookup = ll };
        },
        .union_ => |u| blk: {
            var uu = u;
            if (try renderDiscoverJson(cx, u.discover_json)) |rendered| uu.discover_json = rendered;
            if (u.discover_pipeline) |p| uu.discover_pipeline = try expandPipeline(cx, p);
            break :blk .{ .union_ = uu };
        },
        else => n,
    };
}

/// If `s` is exactly `${<json-param>.<path>}`, the addressed JSON subtree as text;
/// null for any other shape. An unbound param renders `[]` (zero branches).
fn renderDiscoverJson(cx: *Ctx, s: []const u8) Error!?[]const u8 {
    if (s.len < 4 or !std.mem.startsWith(u8, s, "${") or s[s.len - 1] != '}') return null;
    const body = s[2 .. s.len - 1];
    var it = std.mem.splitScalar(u8, body, '.');
    const head = it.next().?;
    const doc = cx.json.get(head) orelse return null;
    var cur = doc orelse return "[]";
    while (it.next()) |key| {
        if (key.len == 0) return null;
        switch (cur) {
            .object => |o| cur = o.get(key) orelse {
                cx.msg.* = msgfmt.allocPrint(cx.arena, "union json: key `{s}` not found in `{s}`", .{ key, s }) catch "union json: key not found";
                return error.ExpandFailed;
            },
            else => {
                cx.msg.* = msgfmt.allocPrint(cx.arena, "union json: `{s}` is not an object in `{s}`", .{ key, s }) catch "union json: not an object";
                return error.ExpandFailed;
            },
        }
    }
    return std.json.Stringify.valueAlloc(cx.arena, cur, .{}) catch return error.OutOfMemory;
}

fn expandSelect(cx: *Ctx, items: []const ast.SelectItem) Error![]const ast.SelectItem {
    const out = try cx.arena.alloc(ast.SelectItem, items.len);
    for (items, 0..) |it, i| out[i] = switch (it) {
        .computed => |c| .{ .computed = .{ .name = c.name, .expr = try expandExpr(cx, c.expr, null, 0) } },
        else => it,
    };
    return out;
}

fn expandStmtMatch(cx: *Ctx, m: ast.StmtMatch) Error!ast.StmtMatch {
    const subject = if (m.subject) |s| try expandExpr(cx, s, null, 0) else null;
    const arms = try cx.arena.alloc(ast.StmtArm, m.arms.len);
    for (m.arms, 0..) |arm, i| {
        const pats = try cx.arena.alloc(*ast.Expr, arm.pats.len);
        for (arm.pats, 0..) |p, j| pats[j] = try expandExpr(cx, p, null, 0);
        const guard = if (arm.guard) |g| try expandExpr(cx, g, null, 0) else null;
        var body = std.array_list.Managed(ast.Stmt).init(cx.arena);
        for (arm.body) |st| {
            try body.append(try expandStmt(cx, st));
        }
        arms[i] = .{ .pats = pats, .guard = guard, .body = try body.toOwnedSlice(), .is_default = arm.is_default };
    }
    return .{ .subject = subject, .arms = arms, .pos = m.pos, .explain = m.explain };
}

fn parseJsonArg(arena: std.mem.Allocator, name: []const u8, text: []const u8, msg: *[]const u8) Error!std.json.Value {
    return std.json.parseFromSliceLeaky(std.json.Value, arena, text, .{}) catch {
        msg.* = msgfmt.allocPrint(arena, "param `{s}`: value is not valid JSON", .{name}) catch "param value is not valid JSON";
        return error.ExpandFailed;
    };
}

fn mk(cx: *Ctx, e: ast.Expr) Error!*ast.Expr {
    return ast.mk(cx.arena, e);
}

fn mkNull(cx: *Ctx) Error!*ast.Expr {
    return mk(cx, .null_lit);
}

/// A literal of the leaf scalar at `path`. An unbound binding (offline `check`)
/// yields `null`; a missing key or non-scalar leaf at run time is an error. A `?.`
/// makes both keys beside it optional: `filtro?.uf` is null when `filtro` is missing.
fn jsonPathLit(cx: *Ctx, maybe_val: ?std.json.Value, path: []const []const u8, safe: []const bool) Error!*ast.Expr {
    var cur = maybe_val orelse return mkNull(cx);
    for (path, 0..) |key, i| {
        const seg_safe = (i < safe.len and safe[i]) or (i + 1 < safe.len and safe[i + 1]);
        switch (cur) {
            .object => |o| cur = o.get(key) orelse {
                if (seg_safe) return mkNull(cx);
                cx.msg.* = msgfmt.allocPrint(cx.arena, "json path: key `{s}` not found", .{key}) catch "json path: key not found";
                return error.ExpandFailed;
            },
            else => {
                if (seg_safe) return mkNull(cx);
                cx.msg.* = msgfmt.allocPrint(cx.arena, "json path: `{s}` is not an object", .{key}) catch "json path: not an object";
                return error.ExpandFailed;
            },
        }
    }
    return jsonScalarLit(cx, cur);
}

fn jsonScalarLit(cx: *Ctx, v: std.json.Value) Error!*ast.Expr {
    return switch (v) {
        .null => mkNull(cx),
        .bool => |b| mk(cx, .{ .bool_lit = b }),
        .integer => |i| mk(cx, .{ .int_lit = i }),
        .float => |f| mk(cx, .{ .float_lit = f }),
        .number_string, .string => |s| mk(cx, .{ .str_lit = s }),
        .array, .object => {
            cx.msg.* = "json path resolves to an array/object where a scalar is expected";
            return error.ExpandFailed;
        },
    };
}

const ExpandCtx = struct { cx: *Ctx, subst: ?*Subst, depth: usize };

fn expandRecur(ctx: ExpandCtx, e: *const ast.Expr) Error!*ast.Expr {
    return expandExpr(ctx.cx, e, ctx.subst, ctx.depth);
}

/// `e` with its function calls inlined. Inlining splices bodies into each other, so
/// the result can nest deeper than any one body the parser checked: a recursion
/// level per output level is bounded as it runs, and the finished tree is checked
/// whole, since an argument spliced in adds depth without a level.
fn expandExpr(cx: *Ctx, e: *const ast.Expr, subst: ?*Subst, depth: usize) Error!*ast.Expr {
    cx.level += 1;
    defer cx.level -= 1;
    if (cx.level > parser.Parser.max_expr_depth) return tooDeep(cx);
    const out = try expandExprNode(cx, e, subst, depth);
    if (cx.level == 1 and deeperThan(out, parser.Parser.max_expr_depth)) return tooDeep(cx);
    return out;
}

fn tooDeep(cx: *Ctx) Error {
    cx.msg.* = std.fmt.comptimePrint("with its functions inlined, the expression nests more than {d} levels deep; build the value in steps", .{parser.Parser.max_expr_depth});
    return error.ExpandFailed;
}

fn expandExprNode(cx: *Ctx, e: *const ast.Expr, subst: ?*Subst, depth: usize) Error!*ast.Expr {
    if (depth > max_depth) {
        cx.msg.* = "function expansion too deep (a recursive function?)";
        return error.ExpandFailed;
    }
    if (cx.budget == 0) {
        cx.msg.* = "function expansion produced too many nodes (a function that calls another twice per level?)";
        return error.ExpandFailed;
    }
    cx.budget -= 1;
    switch (e.*) {
        .field => |q| {
            if (subst) |s| if (q.single()) |nm| if (s.get(nm)) |arg| return arg;
            if (q.dollar and q.parts.len >= 1) if (cx.json.get(q.parts[0])) |maybe_val|
                return jsonPathLit(cx, maybe_val, q.parts[1..], q.safe);
            return mk(cx, e.*);
        },
        .call => |c| return expandCall(cx, c, subst, depth),
        .binary => |b| switch (b.op) {
            .add, .sub => return expandShift(cx, b, subst, depth),
            .eq, .ne, .lt, .le, .gt, .ge => return expandGap(cx, b, subst, depth),
            else => {},
        },
        .let_in => |l| return expandLetIn(cx, l, subst, depth),
        else => {},
    }
    return ast.rebuildExpr(cx.arena, e, ExpandCtx{ .cx = cx, .subst = subst, .depth = depth }, expandRecur);
}

/// Inline `let name = value in body` by substitution. The scope map is extended in
/// place and restored after, so chained lets avoid an O(n²) copy of the map.
fn expandLetIn(cx: *Ctx, l: ast.Expr.LetIn, subst: ?*Subst, depth: usize) Error!*ast.Expr {
    const val = try expandExpr(cx, l.value, subst, depth);
    if (subst) |s| {
        const prior = try s.fetchPut(l.name, val);
        const body = try expandExpr(cx, l.body, s, depth);
        if (prior) |kv| s.putAssumeCapacity(l.name, kv.value) else _ = s.remove(l.name);
        return body;
    }
    var inner = Subst.init(cx.arena);
    try inner.put(l.name, val);
    return expandExpr(cx, l.body, &inner, depth);
}

fn expandCall(cx: *Ctx, c: ast.Expr.Call, subst: ?*Subst, depth: usize) Error!*ast.Expr {
    errdefer cx.pin(c.span);
    const args = try cx.arena.alloc(*ast.Expr, c.args.len);
    for (c.args, 0..) |a, i| args[i] = try expandExpr(cx, a, subst, depth);

    if (cx.fns.get(c.name)) |fd| {
        switch (fd.body) {
            .expr => {},
            .stmts => {
                cx.msg.* = msgfmt.allocPrint(cx.arena, "`{s}` is a statement function — invoke it with CALL", .{c.name}) catch "statement fn used as an expression";
                return error.ExpandFailed;
            },
            .table => {
                cx.msg.* = msgfmt.allocPrint(cx.arena, "`{s}` is a table function — read it with FROM {s}(...), not in an expression", .{ c.name, c.name }) catch "table fn used as an expression";
                return error.ExpandFailed;
            },
        }
        const full = try checkArgTypes(cx, fd, try fillDefaults(cx, fd, args));
        var inner = Subst.init(cx.arena);
        for (fd.params, full) |p, av| try inner.put(p.name, av);
        return expandExpr(cx, fd.body.expr, &inner, depth + 1);
    }
    if (!c.distinct) if (try sugar(cx, c, args)) |e| return e;
    return mk(cx, .{ .call = .{ .name = c.name, .args = args, .distinct = c.distinct, .span = c.span } });
}

/// `year(d)` and its kin, each read as `extract` of its unit; `dayofweek` is
/// `dow`, from Sunday as 0, as DuckDB has it (MySQL's counts from 1).
const date_parts = [_][2][]const u8{
    .{ "year", "year" },       .{ "month", "month" },   .{ "week", "week" },     .{ "day", "day" },
    .{ "dayofmonth", "day" },  .{ "hour", "hour" },     .{ "minute", "minute" }, .{ "second", "second" },
    .{ "dayofweek", "dow" },   .{ "isodow", "isodow" }, .{ "dayofyear", "doy" }, .{ "quarter", "quarter" },
    .{ "isoyear", "isoyear" },
};

/// Other names of a builtin, read as it whatever the arguments.
const renamed = [_][2][]const u8{ .{ "str_split", "string_split" }, .{ "string_to_array", "string_split" }, .{ "btrim", "trim" } };

/// SQL's clock keywords the parser reads, written without parentheses, and the
/// builtin each is: stamped with the statement's instant as that builtin is.
pub const clock_words = [_][2][]const u8{ .{ "current_date", "today" }, .{ "current_timestamp", "now" } };

/// Every spelling `sugar` and the parser's clock keywords read, with the builtin it
/// becomes: the aliases a catalog lists for that builtin.
pub const spellings = blk: {
    var out: []const [2][]const u8 = &.{};
    for (date_parts) |p| out = out ++ [_][2][]const u8{.{ p[0], "extract" }};
    break :blk out ++ renamed ++ clock_words ++ [_][2][]const u8{ .{ "date_part", "extract" }, .{ "substring", "substr" }, .{ "datediff", "date_diff" }, .{ "date_sub", "date_add" } };
};

/// Other dialects' spellings of builtins, written as the builtin, unless the script
/// defines a function of that name: `year(d)` and the other parts as `extract`,
/// `date_part` as `extract`, `substring` as `substr`, `datediff` as `date_diff`
/// (MySQL's two arguments counting the days from the second to the first), and
/// DuckDB's `date_add` / `date_sub` of an INTERVAL as `date_add(unit, n, d)`;
/// `str_split` and `string_to_array` as `string_split`, and `btrim` as `trim`.
fn sugar(cx: *Ctx, c: ast.Expr.Call, args: []const *ast.Expr) Error!?*ast.Expr {
    for (date_parts) |p| if (args.len == 1 and std.mem.eql(u8, c.name, p[0])) {
        return try call(cx, c, "extract", &.{ try mk(cx, .{ .str_lit = p[1] }), args[0] });
    };
    for (renamed) |p| if (std.mem.eql(u8, c.name, p[0])) return try call(cx, c, p[1], args);
    if (std.mem.eql(u8, c.name, "date_part") and args.len == 2) return try call(cx, c, "extract", args);
    if (std.mem.eql(u8, c.name, "substring") and (args.len == 2 or args.len == 3)) return try call(cx, c, "substr", args);
    if (std.mem.eql(u8, c.name, "datediff")) {
        if (args.len == 3) return try call(cx, c, "date_diff", args);
        if (args.len == 2) return try call(cx, c, "date_diff", &.{ try mk(cx, .{ .str_lit = "day" }), args[1], args[0] });
    }
    if ((std.mem.eql(u8, c.name, "date_add") or std.mem.eql(u8, c.name, "date_sub")) and args.len == 2) {
        if (intervalOf(args[1])) |iv| return try shifted(cx, iv, args[0], std.mem.eql(u8, c.name, "date_sub"));
    }
    return null;
}

fn call(cx: *Ctx, c: ast.Expr.Call, name: []const u8, args: []const *ast.Expr) Error!*ast.Expr {
    return mk(cx, .{ .call = .{ .name = name, .args = try cx.arena.dupe(*ast.Expr, args), .span = c.span } });
}

const Interval = struct { n: *ast.Expr, unit: *ast.Expr };

/// The parser's `__interval(n, unit)` for an `INTERVAL` literal.
fn intervalOf(e: *const ast.Expr) ?Interval {
    if (e.* != .call or !std.mem.eql(u8, e.call.name, "__interval") or e.call.args.len != 2) return null;
    return .{ .n = e.call.args[0], .unit = e.call.args[1] };
}

/// `x` moved by the interval, back when `back`.
fn shifted(cx: *Ctx, iv: Interval, x: *ast.Expr, back: bool) Error!*ast.Expr {
    const n = if (back) try mk(cx, .{ .unary = .{ .op = .neg, .e = iv.n } }) else iv.n;
    const args = try cx.arena.alloc(*ast.Expr, 3);
    args[0] = iv.unit;
    args[1] = n;
    args[2] = x;
    return mk(cx, .{ .call = .{ .name = "date_add", .args = args } });
}

/// A sum or difference, a date or timestamp plus or minus an INTERVAL as `date_add`.
fn expandShift(cx: *Ctx, b: ast.Expr.Binary, subst: ?*Subst, depth: usize) Error!*ast.Expr {
    const l = try expandExpr(cx, b.l, subst, depth);
    const r = try expandExpr(cx, b.r, subst, depth);
    if (intervalOf(r)) |iv| return shifted(cx, iv, l, b.op == .sub);
    if (b.op == .add) if (intervalOf(l)) |iv| return shifted(cx, iv, r, false);
    return mk(cx, .{ .binary = .{ .op = b.op, .l = l, .r = r } });
}

/// A gap between two dates or timestamps compared with an INTERVAL, `a - b >
/// INTERVAL '30' MINUTE` or the INTERVAL first, as the comparison of `a` with `b`
/// moved by the INTERVAL, `a > b + INTERVAL '30' MINUTE`, so the gap needs no type of
/// its own; the same rows, as a week and every shorter unit has one length. A month
/// or a year has none, so such a gap is refused rather than given a length.
fn expandGap(cx: *Ctx, b: ast.Expr.Binary, subst: ?*Subst, depth: usize) Error!*ast.Expr {
    const l = try expandExpr(cx, b.l, subst, depth);
    const r = try expandExpr(cx, b.r, subst, depth);
    if (gapOf(l)) |g| if (intervalOf(r)) |iv| {
        return mk(cx, .{ .binary = .{ .op = b.op, .l = g.l, .r = try gapShift(cx, g, iv) } });
    };
    if (intervalOf(l)) |iv| if (gapOf(r)) |g| {
        return mk(cx, .{ .binary = .{ .op = b.op, .l = try gapShift(cx, g, iv), .r = g.l } });
    };
    return mk(cx, .{ .binary = .{ .op = b.op, .l = l, .r = r } });
}

const Gap = struct { l: *ast.Expr, r: *ast.Expr };

/// `a - b`, a subtraction with no INTERVAL in it (`expandShift` made one with an
/// INTERVAL a `date_add`).
fn gapOf(e: *const ast.Expr) ?Gap {
    if (e.* != .binary or e.binary.op != .sub) return null;
    return .{ .l = e.binary.l, .r = e.binary.r };
}

/// The gap's subtrahend moved by the interval, or the refusal of a month or a year.
fn gapShift(cx: *Ctx, g: Gap, iv: Interval) Error!*ast.Expr {
    const unit = if (iv.unit.* == .str_lit) iv.unit.str_lit else "";
    if (std.mem.eql(u8, unit, "month") or std.mem.eql(u8, unit, "year")) {
        cx.pin(spanOf(g.l) orelse spanOf(g.r));
        cx.msg.* = msgfmt.allocPrint(cx.arena, "a gap `a - b` compared with an INTERVAL of {s}s is refused, as a {s} has no one length: move one side instead, `a > b + INTERVAL '1' {s}`, or count the {s}s with date_diff('{s}', b, a)", .{ unit, unit, unit, unit, unit }) catch "a gap compared with an INTERVAL of months or years is refused";
        return error.ExpandFailed;
    }
    return shifted(cx, iv, g.r, false);
}

/// Where `e` was written, as its first column or call tells.
fn spanOf(e: *const ast.Expr) ?ast.Span {
    return switch (e.*) {
        .field => |q| q.span,
        .call => |c| c.span,
        .cast => |c| spanOf(c.e),
        .unary => |u| spanOf(u.e),
        .binary => |x| spanOf(x.l) orelse spanOf(x.r),
        else => null,
    };
}

/// Pad a short argument list from trailing `DEFAULT`s, expanded scope-free: a
/// default may mention only literals and expression-form functions.
fn fillDefaults(cx: *Ctx, fd: ast.FnDecl, args: []const *ast.Expr) Error![]const *ast.Expr {
    if (try arityError(cx.arena, fd, args.len)) |m| {
        cx.msg.* = m;
        return error.ExpandFailed;
    }
    if (args.len == fd.params.len) return args;
    const full = try cx.arena.alloc(*ast.Expr, fd.params.len);
    @memcpy(full[0..args.len], args);
    for (fd.params[args.len..], args.len..) |p, i| full[i] = try expandExpr(cx, p.default.?, null, 0);
    return full;
}

/// Why `fd` cannot take `n` arguments, or null. Defaults are trailing, so any count
/// from the required ones up to all of them is fine.
pub fn arityError(arena: std.mem.Allocator, fd: ast.FnDecl, n: usize) error{OutOfMemory}!?[]const u8 {
    var required: usize = 0;
    for (fd.params) |p| {
        if (p.default == null) required += 1;
    }
    if (n >= required and n <= fd.params.len) return null;
    if (required == fd.params.len)
        return try msgfmt.allocPrint(arena, "`{s}` expects {d} argument(s), got {d}", .{ fd.name, fd.params.len, n });
    return try msgfmt.allocPrint(arena, "`{s}` expects {d} to {d} argument(s), got {d}", .{ fd.name, required, fd.params.len, n });
}

fn checkArgTypes(cx: *Ctx, fd: ast.FnDecl, args: []const *ast.Expr) Error![]const *ast.Expr {
    const out = try cx.arena.dupe(*ast.Expr, args);
    for (out, 0..) |*a, i| if (try bindArg(cx.arena, fd, i, a)) |m| {
        cx.msg.* = m;
        return error.ExpandFailed;
    };
    return out;
}

/// Checks argument `i` of a call to `fd`, returning why it does not fit, or null.
/// Only a literal is decidable before the type-checker; anything else passes. Ints
/// widen to float/decimal; strings coerce to temporals and bytes, a temporal one read
/// as a CAST reads it and passed on as that CAST.
pub fn bindArg(arena: std.mem.Allocator, fd: ast.FnDecl, i: usize, a: **ast.Expr) error{OutOfMemory}!?[]const u8 {
    const p = fd.params[i];
    const ty = p.ty orelse return null;
    const want = ty.kind;
    const got = literalKind(a.*) orelse return null;
    if (!acceptsLiteral(want, got))
        return try msgfmt.allocPrint(arena, "`{s}`: argument {d} (`{s}`) expects {s}, got {s}", .{ fd.name, i + 1, p.name, typeWord(want), typeWord(got) });
    if (!isTemporalText(ty, a.*)) return null;
    if (!temporalTextOk(ty, a.*.str_lit))
        return try msgfmt.allocPrint(arena, "`{s}`: argument {d} (`{s}`) expects {s}, got `{s}`", .{ fd.name, i + 1, p.name, typeWord(want), a.*.str_lit });
    const cast = try ast.mk(arena, .{ .cast = .{ .e = a.*, .ty = ty } });
    a.* = cast;
    return null;
}

/// A string literal passed for a DATE, TIME or TIMESTAMP parameter.
pub fn isTemporalText(ty: types.Type, e: *const ast.Expr) bool {
    return e.* == .str_lit and (ty.kind == .date or ty.kind == .time or ty.kind == .timestamp);
}

/// Whether `text` reads as `ty` the way CAST reads it: a date or timestamp as
/// PostgreSQL text, a time as ISO.
pub fn temporalTextOk(ty: types.Type, text: []const u8) bool {
    return switch (ty.kind) {
        .date => civil.Text(.pg_text).date(text) != null,
        .timestamp => civil.Text(.pg_text).timestamp(text) != null,
        .time => civil.Text(.iso).time(text) != null,
        else => true,
    };
}

/// The type of a literal argument, else null; a `null` literal reports null too,
/// being assignable to every type.
pub fn literalKind(e: *const ast.Expr) ?types.TypeKind {
    return switch (e.*) {
        .bool_lit => types.TypeKind.bool,
        .int_lit => types.TypeKind.int,
        .float_lit => types.TypeKind.float,
        .dec_lit => types.TypeKind.decimal,
        .str_lit => types.TypeKind.string,
        else => null,
    };
}

pub fn acceptsLiteral(want: types.TypeKind, got: types.TypeKind) bool {
    if (want == got) return true;
    return switch (want) {
        .float, .decimal => got.isNumeric(),
        .date, .time, .timestamp, .bytes => got == .string,
        else => false,
    };
}

pub fn typeWord(k: types.TypeKind) []const u8 {
    return switch (k) {
        .bool => "BOOL",
        .int => "INT",
        .float => "FLOAT",
        .decimal => "DECIMAL",
        .string => "STRING",
        .bytes => "BYTES",
        .date => "DATE",
        .time => "TIME",
        .timestamp => "TIMESTAMP",
        .array => "ARRAY",
        .@"struct" => "STRUCT",
        .map => "MAP",
    };
}

test "expansion preserves is_empty kind and match structure (via rebuildExpr)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "SELECT CASE status WHEN 'a', 'b' THEN 'y' ELSE 'z' END AS g FROM 'x' WHERE status IS EMPTY;", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    const stages = out.stmts[1].output.stages;
    const f = stages[1].node.filter;
    try std.testing.expect(f.* == .is_null);
    try std.testing.expectEqual(ast.Expr.NullTest.is_empty, f.is_null.kind);
    const m = stages[2].node.select[0].computed.expr.match;
    try std.testing.expectEqual(@as(usize, 2), m.arms.len);
    try std.testing.expectEqual(@as(usize, 2), m.arms[0].pats.len);
}

test "expandProgram inlines a user fn and drops its declaration" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION empresa(t) AS substr(t, 4, 2);\n" ++
        "SELECT empresa(id) AS e FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    try std.testing.expectEqual(@as(usize, 2), out.stmts.len);
    try std.testing.expect(out.stmts[1] == .output);
    const sel = out.stmts[1].output.stages[1].node.select;
    const e = sel[0].computed.expr;
    try std.testing.expect(e.* == .call);
    try std.testing.expectEqualStrings("substr", e.call.name);
    try std.testing.expectEqual(@as(usize, 3), e.call.args.len);
    try std.testing.expect(e.call.args[0].* == .field);
    try std.testing.expectEqual(@as(usize, 1), e.call.args[0].field.parts.len);
    try std.testing.expectEqualStrings("id", e.call.args[0].field.parts[0]);
}

test "expandProgram reads a gap compared with an INTERVAL as one side moved by it, and refuses a month's gap" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "SELECT a - b > INTERVAL '30' MINUTE AS x, INTERVAL (2) HOUR <= a - b AS y, a - b AS z FROM 'x';", &diag);
    var msg: []const u8 = "";
    const sel = (try expandProgram(a, prog, &msg)).stmts[1].output.stages[1].node.select;
    const x = sel[0].computed.expr.binary;
    try std.testing.expectEqual(ast.BinOp.gt, x.op);
    try std.testing.expectEqualStrings("a", x.l.field.parts[0]);
    try std.testing.expectEqualStrings("date_add", x.r.call.name);
    try std.testing.expectEqualStrings("minute", x.r.call.args[0].str_lit);
    try std.testing.expectEqual(@as(i64, 30), x.r.call.args[1].int_lit);
    try std.testing.expectEqualStrings("b", x.r.call.args[2].field.parts[0]);
    const y = sel[1].computed.expr.binary;
    try std.testing.expectEqual(ast.BinOp.le, y.op);
    try std.testing.expectEqualStrings("date_add", y.l.call.name);
    try std.testing.expectEqualStrings("b", y.l.call.args[2].field.parts[0]);
    try std.testing.expectEqualStrings("a", y.r.field.parts[0]);
    try std.testing.expectEqual(ast.BinOp.sub, sel[2].computed.expr.binary.op);

    const month = try parser.parseSource(a, "SELECT u FROM 'x'\nWHERE now() - b > INTERVAL '1' MONTH;", &diag);
    var at: ?ast.Pos = null;
    try std.testing.expectError(error.ExpandFailed, expandProgramAt(a, month, &.{}, &msg, &at, test_host.isBuiltin));
    try std.testing.expect(std.mem.startsWith(u8, msg, "a gap `a - b` compared with an INTERVAL of months is refused"));
    try std.testing.expectEqual(@as(u32, 2), at.?.line);
    try std.testing.expectEqual(@as(u32, 7), at.?.col);
}

test "expandProgram rejects recursion and arity mismatch" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var d1 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p1 = try parser.parseSource(a, "CREATE FUNCTION loopy(x) AS loopy(x);\nSELECT loopy(id) AS y FROM 'x';", &d1);
    var m1: []const u8 = "";
    try std.testing.expectError(error.ExpandFailed, expandProgram(a, p1, &m1));
    try std.testing.expect(std.mem.indexOf(u8, m1, "too deep") != null);

    var d2 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p2 = try parser.parseSource(a, "CREATE FUNCTION one(b) AS b;\nSELECT one(id, status) AS y FROM 'x';", &d2);
    var m2: []const u8 = "";
    try std.testing.expectError(error.ExpandFailed, expandProgram(a, p2, &m2));
    try std.testing.expect(std.mem.indexOf(u8, m2, "expects 1 argument(s), got 2") != null);

    var at: ?ast.Pos = null;
    try std.testing.expectError(error.ExpandFailed, expandProgramAt(a, p2, &.{}, &m2, &at, test_host.isBuiltin));
    try std.testing.expectEqual(@as(u32, 2), at.?.line);
    try std.testing.expectEqual(@as(u32, 8), at.?.col);
    try std.testing.expectError(error.ExpandFailed, expandProgramAt(a, p1, &.{}, &m1, &at, test_host.isBuiltin));
    try std.testing.expectEqual(@as(u32, 1), at.?.line);
}

test "expandProgram bounds total nodes, not just nesting depth" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var src = std.array_list.Managed(u8).init(a);
    try src.appendSlice("CREATE FUNCTION f0(x) AS x + 1;\n");
    for (1..31) |i| try src.writer().print("CREATE FUNCTION f{d}(x) AS f{d}(x) + f{d}(x);\n", .{ i, i - 1, i - 1 });
    try src.appendSlice("SELECT f30(id) AS y FROM 'x';");

    const msg = try expandErr(a, src.items);
    try std.testing.expect(std.mem.indexOf(u8, msg, "too many nodes") != null);
}

fn expandErr(a: std.mem.Allocator, src: []const u8) ![]const u8 {
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = parser.parseSource(a, src, &diag) catch |e| {
        std.debug.print("parse error {d}:{d}: {s}\n", .{ diag.line, diag.col, diag.msg });
        return e;
    };
    var msg: []const u8 = "";
    try std.testing.expectError(error.ExpandFailed, expandProgram(a, prog, &msg));
    return msg;
}

test "expandProgram: DEFAULT parameters fill missing trailing arguments" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION round_to(x, n INT DEFAULT 2) AS round(x, n);\n" ++
        "SELECT round_to(v) AS r, round_to(v, 4) AS r4 FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    const sel = outputSelect(out);
    try std.testing.expectEqualStrings("round", sel[0].computed.expr.call.name);
    try std.testing.expectEqual(@as(i64, 2), sel[0].computed.expr.call.args[1].int_lit);
    try std.testing.expectEqual(@as(i64, 4), sel[1].computed.expr.call.args[1].int_lit);
}

test "expandProgram: a declared parameter type rejects a wrong-kind literal" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const m = try expandErr(a, "CREATE FUNCTION margin(rev FLOAT, cost FLOAT) AS (rev - cost) / rev;\n" ++
        "SELECT margin('x', 1) AS m FROM 'd';");
    try std.testing.expectEqualStrings("`margin`: argument 1 (`rev`) expects FLOAT, got STRING", m);

    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION margin(rev FLOAT, cost FLOAT) AS rev - cost;\n" ++
        "SELECT margin(7, amount) AS m FROM 'd';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    try std.testing.expect(outputSelect(out)[0].computed.expr.* == .binary);

    const m2 = try expandErr(a, "CREATE FUNCTION f(a DATE) AS a;\nSELECT f('2026-13-01') AS x FROM 'd';");
    try std.testing.expectEqualStrings("`f`: argument 1 (`a`) expects DATE, got `2026-13-01`", m2);
    const p2 = try parser.parseSource(a, "CREATE FUNCTION f(a DATE) AS a;\nSELECT f('2026-01-31') AS x FROM 'd';", &diag);
    const o2 = try expandProgram(a, p2, &msg);
    const cast = outputSelect(o2)[0].computed.expr.cast;
    try std.testing.expectEqual(types.TypeKind.date, cast.ty.kind);
    try std.testing.expectEqualStrings("2026-01-31", cast.e.str_lit);
}

test "expandProgram: a table function is read with FROM, not called as a scalar or with CALL" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const decl = "CREATE FUNCTION paid() RETURNS TABLE AS SELECT id FROM 'o.csv';\n";
    const m1 = try expandErr(a, decl ++ "SELECT paid() AS z FROM 'o.csv';");
    try std.testing.expectEqualStrings("`paid` is a table function — read it with FROM paid(...), not in an expression", m1);
    const m2 = try expandErr(a, decl ++ "CALL paid();\nSELECT 1 AS a;");
    try std.testing.expectEqualStrings("`paid` is a table function — read it with FROM paid(...), not CALL", m2);
    var msg: []const u8 = "";
    var d: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try expandProgram(a, try parser.parseSource(a, decl ++ "SELECT * FROM paid();", &d), &msg);
    for (prog.stmts) |st| try std.testing.expect(st != .func);
}

test "expandProgram: duplicate CREATE FUNCTION needs OR REPLACE" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const m = try expandErr(a, "CREATE FUNCTION f(x) AS x + 1;\nCREATE FUNCTION f(x) AS x + 2;\n" ++
        "SELECT f(id) AS v FROM 'd';");
    try std.testing.expect(std.mem.indexOf(u8, m, "already defined") != null);

    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION f(x) AS x + 1;\nCREATE OR REPLACE FUNCTION f(x) AS x + 2;\n" ++
        "SELECT f(id) AS v FROM 'd';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    try std.testing.expectEqual(@as(i64, 2), outputSelect(out)[0].computed.expr.binary.r.int_lit);
}

test "expandProgram: statement functions survive, and the two forms don't cross over" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION inc(x) AS x + 1;\n" ++
        "CREATE FUNCTION sync(name) AS BEGIN\n  LOAD INTO 'out_${name}.csv' AS SELECT inc(id) AS id FROM 'in.csv';\nEND;\n" ++
        "CALL sync('a');", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);

    var fns: usize = 0;
    var calls: usize = 0;
    for (out.stmts) |s| switch (s) {
        .func => |fd| {
            fns += 1;
            try std.testing.expect(fd.body == .stmts);
            const e = fd.body.stmts[0].output.stages[1].node.select[0].computed.expr;
            try std.testing.expect(e.* == .binary);
        },
        .call => |c| {
            calls += 1;
            try std.testing.expectEqualStrings("sync", c.name);
            try std.testing.expectEqualStrings("a", c.args[0].str_lit);
        },
        else => {},
    };
    try std.testing.expectEqual(@as(usize, 1), fns);
    try std.testing.expectEqual(@as(usize, 1), calls);

    const m1 = try expandErr(a, "CREATE FUNCTION inc(x) AS x + 1;\nCALL inc(1);\nSELECT id FROM 'd';");
    try std.testing.expect(std.mem.indexOf(u8, m1, "scalar function") != null);

    const m2 = try expandErr(a, "CREATE FUNCTION sync(n) AS BEGIN\n  LOAD INTO 'o.csv' AS SELECT * FROM 'i.csv';\nEND;\n" ++
        "SELECT sync(id) AS v FROM 'd';");
    try std.testing.expect(std.mem.indexOf(u8, m2, "statement function") != null);

    const m3 = try expandErr(a, "CREATE FUNCTION sync(n, m) AS BEGIN\n  LOAD INTO 'o.csv' AS SELECT * FROM 'i.csv';\nEND;\n" ++
        "CALL sync('x');");
    try std.testing.expectEqualStrings("`sync` expects 2 argument(s), got 1", m3);
}

test "expandProgram inlines `let … in` away, a let binding used twice" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "SELECT LET d = id + 1 IN d * d AS v FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    const e = outputSelect(out)[0].computed.expr;
    try std.testing.expect(e.* == .binary);
    try std.testing.expectEqual(ast.BinOp.mul, e.binary.op);
    try std.testing.expect(e.binary.l.* == .binary);
    try std.testing.expectEqual(ast.BinOp.add, e.binary.l.binary.op);
    try std.testing.expect(e.binary.r.* == .binary);
    try std.testing.expectEqual(ast.BinOp.add, e.binary.r.binary.op);
    try std.testing.expectEqualStrings("id", e.binary.r.binary.l.field.parts[0]);
    try std.testing.expectEqual(@as(i64, 1), e.binary.r.binary.r.int_lit);
}

fn outputSelect(prog: ast.Program) []const ast.SelectItem {
    for (prog.stmts) |s| if (s == .output) return s.output.stages[1].node.select;
    return &.{};
}

test "expandProgram substitutes JSON-param path access from a -p value" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.source.host AS h, $job.n AS n FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgramWith(a, prog, &.{.{ .name = "job", .text = "{\"source\":{\"host\":\"203.0.113.9\"},\"n\":7}" }}, &msg);
    const sel = outputSelect(out);
    try std.testing.expect(sel[0].computed.expr.* == .str_lit);
    try std.testing.expectEqualStrings("203.0.113.9", sel[0].computed.expr.str_lit);
    try std.testing.expect(sel[1].computed.expr.* == .int_lit);
    try std.testing.expectEqual(@as(i64, 7), sel[1].computed.expr.int_lit);
}

test "a JSON param binds from a -p value, and from a string DEFAULT" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "PARAM job JSON;\nPARAM cfg JSON DEFAULT '{\"n\":9}';\n" ++
        "SELECT $job.a.b AS b, $cfg.n AS n FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgramWith(a, prog, &.{.{ .name = "job", .text = "{\"a\":{\"b\":\"cli\"}}" }}, &msg);
    const sel = outputSelect(out);
    try std.testing.expectEqualStrings("cli", sel[0].computed.expr.str_lit);
    try std.testing.expectEqual(@as(i64, 9), sel[1].computed.expr.int_lit);

    try std.testing.expectError(error.ExpandFailed, expandProgramWith(a, prog, &.{.{ .name = "job", .text = "{bad" }}, &msg));
    try std.testing.expect(std.mem.indexOf(u8, msg, "not valid JSON") != null);
}

test "?. safe navigation: a missing intermediate resolves to null instead of erroring" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var d1 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p1 = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job?.source.host AS h FROM 'x';", &d1);
    var m1: []const u8 = "";
    const o1 = try expandProgramWith(a, p1, &.{.{ .name = "job", .text = "{\"other\":1}" }}, &m1);
    try std.testing.expect(outputSelect(o1)[0].computed.expr.* == .null_lit);

    var d2 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p2 = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.source?.host AS h FROM 'x';", &d2);
    var m2: []const u8 = "";
    const o2 = try expandProgramWith(a, p2, &.{.{ .name = "job", .text = "{\"source\":{\"x\":1}}" }}, &m2);
    try std.testing.expect(outputSelect(o2)[0].computed.expr.* == .null_lit);

    var d4 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p4 = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.filtro?.uf AS h FROM 'x';", &d4);
    var m4: []const u8 = "";
    const o4 = try expandProgramWith(a, p4, &.{.{ .name = "job", .text = "{\"a\":1}" }}, &m4);
    try std.testing.expect(outputSelect(o4)[0].computed.expr.* == .null_lit);

    var d3 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p3 = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.source.host AS h FROM 'x';", &d3);
    var m3: []const u8 = "";
    try std.testing.expectError(error.ExpandFailed, expandProgramWith(a, p3, &.{.{ .name = "job", .text = "{\"other\":1}" }}, &m3));
    try std.testing.expect(std.mem.indexOf(u8, m3, "key `source` not found") != null);
}

test "?. over a scalar intermediate resolves to null" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.n?.x AS h FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgramWith(a, prog, &.{.{ .name = "job", .text = "{\"n\":7}" }}, &msg);
    try std.testing.expect(outputSelect(out)[0].computed.expr.* == .null_lit);
}

test "json param errors: non-scalar leaf and invalid JSON" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var d1 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p1 = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.source AS s FROM 'x';", &d1);
    var m1: []const u8 = "";
    try std.testing.expectError(error.ExpandFailed, expandProgramWith(a, p1, &.{.{ .name = "job", .text = "{\"source\":{\"h\":1}}" }}, &m1));
    try std.testing.expect(std.mem.indexOf(u8, m1, "scalar") != null);

    var d2 = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const p2 = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.n AS n FROM 'x';", &d2);
    var m2: []const u8 = "";
    try std.testing.expectError(error.ExpandFailed, expandProgramWith(a, p2, &.{.{ .name = "job", .text = "not json{" }}, &m2));
    try std.testing.expect(std.mem.indexOf(u8, m2, "not valid JSON") != null);
}

test "nested user fns inline through each other" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION inc(x) AS x + 1;\nCREATE FUNCTION twice(y) AS inc(y) * 2;\n" ++
        "SELECT twice(id) AS v FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    const e = outputSelect(out)[0].computed.expr;
    try std.testing.expect(e.* == .binary);
    try std.testing.expectEqual(ast.BinOp.mul, e.binary.op);
    try std.testing.expect(e.binary.l.* == .binary);
    try std.testing.expectEqual(ast.BinOp.add, e.binary.l.binary.op);
    try std.testing.expect(e.binary.l.binary.l.* == .field);
    try std.testing.expectEqualStrings("id", e.binary.l.binary.l.field.last());
    try std.testing.expect(e.binary.r.* == .int_lit);
    try std.testing.expectEqual(@as(i64, 2), e.binary.r.int_lit);
}

test "a `let` shadowing a fn param is restored after the let body" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION f(x) AS (LET x = 1 IN x) + x;\n" ++
        "SELECT f(id) AS v FROM 'd';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    const e = outputSelect(out)[0].computed.expr;
    try std.testing.expect(e.* == .binary);
    try std.testing.expectEqual(ast.BinOp.add, e.binary.op);
    try std.testing.expect(e.binary.l.* == .int_lit);
    try std.testing.expectEqual(@as(i64, 1), e.binary.l.int_lit);
    try std.testing.expect(e.binary.r.* == .field);
    try std.testing.expectEqualStrings("id", e.binary.r.field.last());
}

test "expandProgram leaves JSON paths null when unbound (offline check)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "PARAM job JSON;\n" ++
        "SELECT $job.source.host AS h FROM 'x';", &diag);
    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    try std.testing.expect(outputSelect(out)[0].computed.expr.* == .null_lit);
}

test "statement-level LET parses to a let_const stmt and its expression expands" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, "CREATE FUNCTION dbl(x) AS x * 2;\n" ++
        "LET n = dbl(21);\nSELECT id FROM 'x' WHERE id < $n;", &diag);

    try std.testing.expect(prog.stmts[2] == .let_const);
    try std.testing.expectEqualStrings("n", prog.stmts[2].let_const.name);
    try std.testing.expect(prog.stmts[2].let_const.expr.?.* == .call);
    try std.testing.expectEqualStrings("dbl", prog.stmts[2].let_const.expr.?.call.name);

    var msg: []const u8 = "";
    const out = try expandProgram(a, prog, &msg);
    try std.testing.expect(out.stmts[1] == .let_const);
    const e = out.stmts[1].let_const.expr.?;
    try std.testing.expect(e.* == .binary);
    try std.testing.expectEqual(ast.BinOp.mul, e.binary.op);
    try std.testing.expectEqual(@as(i64, 21), e.binary.l.int_lit);
}

test "json-form union: $param.path renders the branch array into discover_json" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = parser.Diagnostic{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\PARAM job JSON;
        \\CREATE CONNECTION erp TYPE sqlserver OPTIONS (host = 'h', database = 'd');
        \\CREATE CONNECTION sr TYPE starrocks OPTIONS (fe_host = 'h', database = 'b');
        \\LOAD INTO sr.UNIFIED AS
        \\SELECT * FROM EACH TABLE OF ($job.tables) IN erp AS (table_name, emp);
    , &diag);

    var msg: []const u8 = "";
    const out = try expandProgramWith(a, prog, &.{.{ .name = "job", .text = 
        \\{"tables":[{"table":"CT2010","tag":"01"},{"table":"CT2020","tag":"02"}]}
    }}, &msg);
    var found = false;
    for (out.stmts) |s| {
        if (s != .output) continue;
        const u = s.output.stages[0].node.union_;
        try std.testing.expectEqualStrings("erp", u.discover_conn);
        try std.testing.expectEqualStrings(
            \\[{"table":"CT2010","tag":"01"},{"table":"CT2020","tag":"02"}]
        , u.discover_json);
        found = true;
    }
    try std.testing.expect(found);

    var msg2: []const u8 = "";
    const off = try expandProgram(a, prog, &msg2);
    for (off.stmts) |s| {
        if (s != .output) continue;
        try std.testing.expectEqualStrings("[]", s.output.stages[0].node.union_.discover_json);
    }
}

/// The parameter of `params` whose `${p}` hole `text` holds first, if any.
pub fn paramHole(text: []const u8, params: []const []const u8) ?[]const u8 {
    var i: usize = 0;
    while (std.mem.indexOfPos(u8, text, i, "${")) |at| {
        const end = std.mem.indexOfScalarPos(u8, text, at + 2, '}') orelse return null;
        for (params) |p| if (std.mem.eql(u8, p, text[at + 2 .. end])) return p;
        i = end + 1;
    }
    return null;
}
