//! Subqueries in expression position that reference the query around them,
//! decorrelated while parsing into ordinary joins and aggregates, plus `EXISTS`.
//!
//! A subquery's qualified columns that its own FROM does not know are handed out
//! to the query around it (`QualRef`); in the SELECT list or WHERE of a select core
//! (`Parser.corr` set) `captureSubquery` takes them back, and they are its
//! correlation. Each must sit in a conjunct of the subquery's WHERE (or of an inner
//! JOIN's ON, the same thing), never in its SELECT list, HAVING, ORDER BY, a
//! derived table or a set operation. A conjunct `inner = outer` is a join key, read
//! on the right from a hidden column `__sq<n>_k<i>`; any other is a residual
//! condition over both rows, its inner columns hidden as `__sq<n>_c<i>`. The outer
//! columns are checked and stripped only once the outer FROM is known
//! (`lowerWhere`), since the SELECT list is parsed before it.
//!
//!   EXISTS / NOT EXISTS   semi / anti join on the keys, residual as the join's;
//!                         a NULL key matches nothing. Uncorrelated: a query LET.
//!   x IN (SELECT y ...)   semi join on (keys, x) = (keys, y).
//!   x NOT IN (...)        anti join on the keys with residual `x = y OR x IS NULL
//!                         OR y IS NULL`: SQL's three-valued NOT IN per outer row.
//!   (SELECT agg ...)      LEFT JOIN to the aggregate grouped by the keys; a row
//!                         that matches nothing takes the subquery's value over no
//!                         rows (COUNT 0, `coalesce(sum(v), 0)` 0), not NULL.
//!   (SELECT v ...)        LEFT JOIN to `count(*)`, `min(v)` grouped by the keys;
//!                         `__one_row` fails the run when a row gets more than one.
//!
//! A scalar subquery correlates by equalities only, and LIMIT, windows, GROUP BY
//! and set operations inside a correlated subquery are refused: each would apply
//! per outer row, which one join cannot.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const ast = @import("../ast.zig");
const sp = @import("../sql_parser.zig");
const Parser = sp.Parser;
const AliasSet = sp.AliasSet;
const Error = sp.Error;
const Pos = sp.Pos;
const QualRef = Parser.QualRef;
const Corr = Parser.Corr;
const stripQual = sp.stripQual;
const stageWord = @import("tablefn.zig").stageWord;

pub const Captured = struct { pipe: ast.Pipeline, where_end: ?usize, refs: []const QualRef };

/// A subquery in expression position, `(` consumed. Where correlation is allowed,
/// the columns it handed out to the query around it are taken back as its `refs`.
pub fn captureSubquery(self: *Parser) Error!Captured {
    const sink = self.qual_sink;
    const base = if (sink) |s| s.items.len else 0;
    const pipe = try self.parseSubqueryPipeline();
    const we = self.query_where_end;
    var refs: []const QualRef = &.{};
    if (self.corr != null) if (sink) |s| if (s.items.len > base) {
        refs = try self.arena.dupe(QualRef, s.items[base..]);
        s.shrinkRetainingCapacity(base);
    };
    for (refs) |r| if (r.depth > 1)
        return self.fail(r.pos, "`{s}.{s}` reaches the query around this subquery from a derived table, CTE or subquery nested inside it — a correlated subquery may reference only the query directly around it, from its own WHERE", .{ r.q.parts[0], r.q.last() });
    return .{ .pipe = pipe, .where_end = we, .refs = refs };
}

/// Refuses a correlated column whose table the outer query, now parsed, lacks. A
/// subquery's own struct column's field is written with its table (`b.s.city`):
/// a bare `s.city` there is taken for a column of the query around it, which is
/// decided before either query's columns are known.
pub fn checkCorrRefs(self: *Parser, refs: []const QualRef, aliases: *const AliasSet) Error!void {
    for (refs) |r| {
        const t = r.q.parts[0];
        if (!aliases.knows(t))
            return self.fail(r.pos, "unknown table `{s}` in `{s}.{s}` — neither this subquery's FROM nor that of the query directly around it names or aliases `{s}` (a subquery may reference only the query directly around it; a struct column's field takes its own table there: `<table>.{s}.{s}`)", .{ t, t, r.q.last(), t, t, r.q.last() });
    }
}

const Outer = struct {
    names: []const []const u8,

    fn isQ(self: Outer, q: ast.QualName) bool {
        if (q.dollar or q.parts.len < 2) return false;
        for (self.names) |n| if (std.mem.eql(u8, n, q.parts[0])) return true;
        return false;
    }

    fn first(self: Outer, e: *const ast.Expr) ?ast.QualName {
        const Ctx = struct { o: Outer, out: *?ast.QualName };
        const S = struct {
            fn hit(cx: Ctx, n: *const ast.Expr) ?bool {
                if (n.* != .field) return null;
                if (!cx.o.isQ(n.field)) return false;
                cx.out.* = n.field;
                return true;
            }
        };
        var out: ?ast.QualName = null;
        _ = ast.anyExpr(e, Ctx{ .o = self, .out = &out }, S.hit);
        return out;
    }

    fn inStage(self: Outer, st: ast.Stage) ?ast.QualName {
        switch (st.node) {
            .filter => |e| return self.first(e),
            .select => |items| for (items) |it| switch (it) {
                .field => |f| if (self.isQ(f)) return f,
                .computed => |c| if (self.first(c.expr)) |q| return q,
                else => {},
            },
            .aggregate => |ag| {
                for (ag.aggs) |a| if (a.arg) |x| if (self.first(x)) |q| return q;
                for (ag.by) |q| if (self.isQ(q)) return q;
            },
            .join => |j| {
                for (j.left_keys) |q| if (self.isQ(q)) return q;
                for (j.right_keys) |q| if (self.isQ(q)) return q;
                if (j.asof) |a| {
                    if (self.isQ(a.left)) return a.left;
                    if (self.isQ(a.right)) return a.right;
                }
                if (j.residual) |r| if (self.first(r)) |q| return q;
                for (j.deferred) |d| {
                    if (self.first(d.a)) |q| return q;
                    if (self.first(d.b)) |q| return q;
                }
            },
            .sort => |s| for (s.keys) |k| if (self.isQ(k.field)) return k.field,
            .distinct => |d| if (d.on) |on| for (on) |q| if (self.isQ(q)) return q,
            else => {},
        }
        return null;
    }
};

fn placeWord(n: ast.Stage.Node, after_agg: bool) []const u8 {
    return switch (n) {
        .select => "its SELECT list",
        .filter => if (after_agg) "its HAVING" else "its WHERE",
        .aggregate => "an aggregate of its SELECT list",
        .join => "a JOIN ... ON or IN (SELECT ...) of its own",
        .sort => "its ORDER BY",
        .distinct => "its DISTINCT ON",
        else => stageWord(n),
    };
}

/// A correlated subquery being decorrelated: its stages, editable, the end of its
/// FROM ... WHERE part, and the hidden-name number it takes.
const Work = struct {
    stages: std.array_list.Managed(ast.Stage),
    where_end: usize,
    outer: Outer,
    id: usize,
    refs: []const QualRef,
    pos: Pos,

    outer_keys: std.array_list.Managed(ast.QualName),
    right_keys: std.array_list.Managed(ast.QualName),
    proj: std.array_list.Managed(ast.SelectItem),
    residual: ?*ast.Expr = null,
    outer_only: ?*ast.Expr = null,

    fn name(self: *Work, p: *Parser, comptime suffix: []const u8, i: usize) Error![]const u8 {
        return msgfmt.allocPrint(p.arena, "__sq{d}_" ++ suffix ++ "{d}", .{ self.id, i });
    }

    fn hidden(self: *const Work, p: *Parser) Error![]const []const u8 {
        var out = std.array_list.Managed([]const u8).init(p.arena);
        for (self.proj.items) |it| try out.append(it.computed.name);
        return out.toOwnedSlice();
    }
};

/// Checks where the correlation sits and pulls it out of the subquery's WHERE:
/// keys into `outer_keys`/`right_keys` with their inner side projected, the rest
/// into `residual` when `residual_ok`, else refused naming the condition; one of
/// the outer row alone goes to `outer_only` there.
fn prepare(self: *Parser, cap: Captured, what: []const u8, residual_ok: bool) Error!Work {
    const pos = cap.pipe.pos;
    const we = cap.where_end orelse
        return self.fail(cap.refs[0].pos, "{s}: a correlated subquery cannot be a UNION, INTERSECT or EXCEPT — correlate each branch's query, or join", .{what});
    var names = std.array_list.Managed([]const u8).init(self.arena);
    for (cap.refs) |r| {
        for (names.items) |n| {
            if (std.mem.eql(u8, n, r.q.parts[0])) break;
        } else try names.append(r.q.parts[0]);
    }
    const outer = Outer{ .names = names.items };
    for (cap.refs) |r| {
        const found = for (cap.pipe.stages) |st| {
            if (outer.inStage(st) != null) break true;
        } else false;
        if (!found)
            return self.fail(r.pos, "`{s}.{s}` reaches the query around this subquery from a derived table, CTE or subquery nested inside it — a correlated subquery may reference only the query directly around it, from its own WHERE", .{ r.q.parts[0], r.q.last() });
    }
    self.derived_n += 1;
    var w = Work{
        .stages = .init(self.arena),
        .where_end = we,
        .outer = outer,
        .id = self.derived_n,
        .refs = cap.refs,
        .pos = pos,
        .outer_keys = .init(self.arena),
        .right_keys = .init(self.arena),
        .proj = .init(self.arena),
    };
    try w.stages.appendSlice(cap.pipe.stages);

    var after_agg = false;
    for (w.stages.items, 0..) |st, i| {
        if (st.node == .aggregate) after_agg = true;
        const q = outer.inStage(st) orelse continue;
        if (i < we and st.node == .filter) continue;
        return self.fail(refPos(cap.refs, q), "{s}: `{s}.{s}` correlates the subquery in {s} — only conditions in a correlated subquery's WHERE may reference the query around it", .{ what, q.parts[0], q.last(), placeWord(st.node, after_agg) });
    }

    var cc_n: usize = 0;
    var outer_only = std.array_list.Managed(*ast.Expr).init(self.arena);
    var residual = std.array_list.Managed(*ast.Expr).init(self.arena);
    var i: usize = 0;
    while (i < w.where_end) {
        const st = &w.stages.items[i];
        if (st.node != .filter or outer.first(st.node.filter) == null) {
            i += 1;
            continue;
        }
        var conj = std.array_list.Managed(*ast.Expr).init(self.arena);
        try ast.splitAnd(*ast.Expr, st.node.filter, &conj);
        var keep = std.array_list.Managed(*ast.Expr).init(self.arena);
        for (conj.items) |c| {
            if (outer.first(c) == null) {
                try keep.append(c);
                continue;
            }
            if (eqKey(outer, c)) |k| {
                const kn = try w.name(self, "k", w.right_keys.items.len);
                try w.outer_keys.append(k.outer);
                try w.right_keys.append(try self.singleName(kn));
                try w.proj.append(.{ .computed = .{ .name = kn, .expr = k.inner } });
                continue;
            }
            if (!residual_ok and !hasInner(outer, c)) {
                try outer_only.append(c);
                continue;
            }
            if (!residual_ok) {
                var buf = std.array_list.Managed(u8).init(self.arena);
                try self.unparse(&buf, c);
                const shown = try std.mem.replaceOwned(u8, self.arena, buf.items, " == ", " = ");
                return self.fail(refPos(cap.refs, outer.first(c).?), "{s}: the correlated condition `{s}` is not an equality between a column of the subquery and one of the query around it — a scalar subquery correlates by `inner = outer` only; for a range or an inequality, join the two queries and aggregate with GROUP BY", .{ what, shown });
            }
            try residual.append(try hideInner(self, &w, c, &cc_n));
        }
        if (keep.items.len == 0) {
            _ = w.stages.orderedRemove(i);
            w.where_end -= 1;
            continue;
        }
        st.node = .{ .filter = (try self.andAll(keep.items)).? };
        i += 1;
    }
    w.outer_only = try self.andAll(outer_only.items);
    w.residual = try self.andAll(residual.items);
    return w;
}

fn refPos(refs: []const QualRef, q: ast.QualName) Pos {
    if (q.span) |s| return s.start;
    for (refs) |r| if (ast.QualName.eql(r.q, q)) return r.pos;
    return refs[0].pos;
}

/// `inner = outer` either way round: the outer side a column of the query around,
/// the inner one an expression of the subquery's own columns only.
fn eqKey(outer: Outer, c: *ast.Expr) ?struct { outer: ast.QualName, inner: *ast.Expr } {
    if (c.* != .binary or c.binary.op != .eq) return null;
    const sides = [_][2]*ast.Expr{ .{ c.binary.l, c.binary.r }, .{ c.binary.r, c.binary.l } };
    for (sides) |s| {
        if (s[0].* != .field or !outer.isQ(s[0].field)) continue;
        if (outer.first(s[1]) != null or !innerField(s[1])) continue;
        return .{ .outer = s[0].field, .inner = s[1] };
    }
    return null;
}

/// Whether `c` reads a column of the subquery, not only the outer row's.
fn hasInner(outer: Outer, c: *const ast.Expr) bool {
    const S = struct {
        fn hit(o: Outer, n: *const ast.Expr) ?bool {
            return if (n.* == .field) !n.field.dollar and !o.isQ(n.field) else null;
        }
    };
    return ast.anyExpr(c, outer, S.hit);
}

fn innerField(e: *const ast.Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const ast.Expr) ?bool {
            return if (n.* == .field) !n.field.dollar else null;
        }
    };
    return ast.anyExpr(e, {}, S.hit);
}

/// `c` with each column of the subquery read from a hidden column of the right
/// side, which the projection adds; the outer columns are left as written.
fn hideInner(self: *Parser, w: *Work, c: *ast.Expr, n: *usize) Error!*ast.Expr {
    const Ctx = struct { p: *Parser, w: *Work, n: *usize };
    const S = struct {
        fn recur(cx: Ctx, node: *const ast.Expr) Error!*ast.Expr {
            if (node.* == .field and !node.field.dollar and !cx.w.outer.isQ(node.field)) {
                const nm = try cx.w.name(cx.p, "c", cx.n.*);
                cx.n.* += 1;
                try cx.w.proj.append(.{ .computed = .{ .name = nm, .expr = @constCast(node) } });
                return cx.p.mk(.{ .field = try cx.p.singleName(nm) });
            }
            return ast.rebuildExpr(cx.p.arena, node, cx, recur);
        }
    };
    return S.recur(.{ .p = self, .w = w, .n = n }, c);
}

/// Whether a projection's items pass the column `n` on.
fn carries(items: []const ast.SelectItem, n: []const u8) bool {
    for (items) |it| switch (it) {
        .star, .star_rename => return true,
        .star_replace => |rs| {
            for (rs) |r| {
                if (std.mem.eql(u8, r.from, n)) break;
            } else return true;
        },
        .star_of => |so| if (so.rel.len == 0) return true,
        .star_except => |ex| {
            for (ex) |x| {
                if (std.mem.eql(u8, x, n)) break;
            } else return true;
        },
        .field => |f| if (std.mem.eql(u8, f.last(), n)) return true,
        .computed => |c| if (std.mem.eql(u8, c.name, n)) return true,
    };
    return false;
}

/// Adds the projection after the WHERE (`*` and the hidden columns) and has each
/// select that was at `where_end..to` carry those columns on.
fn carryHidden(self: *Parser, w: *Work, to: usize) Error!void {
    const items = try self.arena.alloc(ast.SelectItem, w.proj.items.len + 1);
    items[0] = .star;
    @memcpy(items[1..], w.proj.items);
    try w.stages.insert(w.where_end, .{ .node = .{ .select = items }, .pos = w.pos });
    const names = try w.hidden(self);
    for (w.stages.items[w.where_end + 1 .. to + 1]) |*st| if (st.node == .select) {
        var ext = std.array_list.Managed(ast.SelectItem).init(self.arena);
        try ext.appendSlice(st.node.select);
        for (names) |n| if (!carries(ext.items, n)) try ext.append(.{ .field = try self.singleName(n) });
        st.node = .{ .select = try ext.toOwnedSlice() };
    };
}

fn fieldExpr(self: *Parser, n: []const u8) Error!*ast.Expr {
    return self.mk(.{ .field = try self.singleName(n) });
}

fn plainLimit(l: ast.Limit) bool {
    return l.count >= 1 and l.offset == 0 and l.count_expr == null and l.offset_expr == null;
}

fn corrOf(w: *Work) Error!Corr {
    return .{
        .outer_keys = try w.outer_keys.toOwnedSlice(),
        .right_keys = try w.right_keys.toOwnedSlice(),
        .residual = w.residual,
        .refs = w.refs,
    };
}

fn sentinelFor(self: *Parser, w: *Work, lhs: ?*ast.Expr, negated: bool, what: []const u8, pos: Pos) Error!*ast.Expr {
    const bname = try msgfmt.allocPrint(self.arena, "__sq{d}", .{w.id});
    try self.bindHidden(bname, try w.stages.toOwnedSlice(), pos);
    const sentinel = try self.mk(.{ .bool_lit = true });
    try self.pending_semijoins.append(.{
        .sentinel = sentinel,
        .lhs = lhs,
        .binding = bname,
        .negated = negated,
        .pos = pos,
        .what = what,
        .corr = try corrOf(w),
    });
    return sentinel;
}

/// `[NOT] EXISTS (subquery)`, `EXISTS` consumed. Uncorrelated it is a query LET
/// (does the subquery return a row); correlated, a semi or anti join held in the
/// WHERE by a sentinel.
pub fn existsSubquery(self: *Parser, negated: bool, pos: Pos) Error!*ast.Expr {
    const what = if (negated) "NOT EXISTS" else "EXISTS";
    if (self.query_depth == 0)
        return self.fail(pos, "EXISTS (SELECT ...) is only supported inside a query — bind it first with `LET x = (SELECT count(*) > 0 FROM ...);`", .{});
    _ = try self.expect(.lparen);
    if (!self.atQuery())
        return self.fail(self.curPos(), "EXISTS takes a subquery: `EXISTS (SELECT ...)`", .{});
    const cap = try self.captureSubquery();
    if (cap.refs.len == 0) {
        const n = try self.freshName("__exn{d}");
        const stages = try self.arena.alloc(ast.Stage, cap.pipe.stages.len + 3);
        @memcpy(stages[0..cap.pipe.stages.len], cap.pipe.stages);
        const k = cap.pipe.stages.len;
        const aggs = try self.arena.dupe(ast.AggItem, &.{.{ .name = n, .func = .count, .arg = null }});
        const zero = try self.mk(.{ .int_lit = 0 });
        const test_ = try self.mk(.{ .binary = .{ .op = .gt, .l = try fieldExpr(self, n), .r = zero } });
        stages[k] = .{ .node = .{ .limit = .{ .count = 1 } }, .pos = pos };
        stages[k + 1] = .{ .node = .{ .aggregate = .{ .aggs = aggs, .by = &.{} } }, .pos = pos };
        stages[k + 2] = .{ .node = .{ .select = try self.arena.dupe(ast.SelectItem, &.{.{ .computed = .{ .name = "exists", .expr = test_ } }}) }, .pos = pos };
        const name = try self.freshName("__scalar{d}");
        try self.pending_bindings.append(.{ .let_const = .{ .name = name, .expr = null, .query = .{ .stages = stages, .pos = cap.pipe.pos }, .pos = pos } });
        var q = try self.singleName(name);
        q.dollar = true;
        const e = try self.mk(.{ .field = q });
        return if (negated) self.mk(.{ .unary = .{ .op = .not, .e = e } }) else e;
    }
    if (!self.in_where)
        return self.fail(pos, "a correlated {s} is only supported as a top-level AND condition of WHERE", .{what});
    var w = try prepare(self, cap, what, true);
    for (w.stages.items[w.where_end..]) |st| switch (st.node) {
        .select, .distinct, .sort => {},
        .limit => |l| if (!plainLimit(l))
            return self.fail(pos, "a correlated {s} with LIMIT 0 or an OFFSET is not supported — the limit would apply per row of the query around it", .{what}),
        .aggregate => return self.fail(pos, "a correlated {s} over an aggregate or GROUP BY is not supported — test the rows themselves (an ungrouped aggregate always returns a row), or join and group", .{what}),
        else => return self.fail(pos, "a correlated {s} with {s} is not supported — it would apply per row of the query around it", .{ what, stageWord(st.node) }),
    };
    w.stages.shrinkRetainingCapacity(w.where_end);
    if (w.proj.items.len == 0) try w.proj.append(.{ .computed = .{ .name = try w.name(self, "x", 0), .expr = try self.mk(.{ .bool_lit = true }) } });
    try w.stages.append(.{ .node = .{ .select = try self.arena.dupe(ast.SelectItem, w.proj.items) }, .pos = w.pos });
    return sentinelFor(self, &w, null, negated, what, pos);
}

/// `x [NOT] IN (SELECT y ...)` whose subquery is correlated: a semi join on the
/// keys and `x = y`, or an anti join on the keys whose residual keeps NOT IN's
/// three-valued answer for each outer row.
pub fn correlatedIn(self: *Parser, lhs: *ast.Expr, cap: Captured, negated: bool, pos: Pos) Error!*ast.Expr {
    const what = if (negated) "NOT IN (SELECT ...)" else "IN (SELECT ...)";
    const col = self.firstOutName(cap.pipe.stages) orelse
        return self.fail(pos, "the subquery of IN must produce exactly one named column", .{});
    var w = try prepare(self, cap, what, true);
    for (w.stages.items[w.where_end..]) |st| switch (st.node) {
        .select, .sort => {},
        .distinct => |d| if (d.on != null) return self.fail(pos, "a correlated {s} with DISTINCT ON is not supported", .{what}),
        .aggregate => return self.fail(pos, "a correlated {s} over an aggregate is not supported — compare with a scalar subquery instead: `x = (SELECT max(...) FROM ... WHERE ...)`", .{what}),
        .limit => return self.fail(pos, "a correlated {s} with LIMIT or OFFSET is not supported — the limit would apply per row of the query around it", .{what}),
        else => return self.fail(pos, "a correlated {s} with {s} is not supported — it would apply per row of the query around it", .{ what, stageWord(st.node) }),
    };
    try carryHidden(self, &w, w.stages.items.len);
    const vn = try w.name(self, "v", 0);
    var fin = std.array_list.Managed(ast.SelectItem).init(self.arena);
    try fin.append(.{ .computed = .{ .name = vn, .expr = try fieldExpr(self, col) } });
    for (try w.hidden(self)) |n| try fin.append(.{ .field = try self.singleName(n) });
    try w.stages.append(.{ .node = .{ .select = try fin.toOwnedSlice() }, .pos = w.pos });
    const v = try fieldExpr(self, vn);
    const before: Corr = .{
        .outer_keys = try self.arena.dupe(ast.QualName, w.outer_keys.items),
        .right_keys = try self.arena.dupe(ast.QualName, w.right_keys.items),
        .residual = w.residual,
        .refs = w.refs,
    };
    if (!negated) {
        try w.outer_keys.append(lhs.field);
        try w.right_keys.append(try self.singleName(vn));
    } else {
        const eq = try self.mk(.{ .binary = .{ .op = .eq, .l = lhs, .r = v } });
        const ln = try self.mk(.{ .is_null = .{ .e = lhs, .negated = false } });
        const rn = try self.mk(.{ .is_null = .{ .e = v, .negated = false } });
        const any = try self.mk(.{ .binary = .{ .op = .@"or", .l = try self.mk(.{ .binary = .{ .op = .@"or", .l = eq, .r = ln } }), .r = rn } });
        w.residual = if (w.residual) |r| try self.mk(.{ .binary = .{ .op = .@"and", .l = r, .r = any } }) else any;
    }
    const sentinel = try sentinelFor(self, &w, lhs, negated, what, pos);
    const sj = &self.pending_semijoins.items[self.pending_semijoins.items.len - 1];
    sj.in_corr = before;
    sj.right_col = vn;
    return sentinel;
}

/// A correlated scalar subquery: a LEFT JOIN registered with the select core and
/// the expression that reads its value. With an aggregate the subquery groups by
/// the keys and an unmatched row takes its value over no rows; without one, it
/// counts the rows per key and more than one fails the run.
pub fn correlatedScalar(self: *Parser, cap: Captured, pos: Pos) Error!*ast.Expr {
    const what = "scalar subquery";
    var w = try prepare(self, cap, what, false);
    if (w.right_keys.items.len == 0)
        return self.fail(pos, "a correlated scalar subquery needs an equality `inner_column = outer_column` in its WHERE — a condition on the outer row alone does not say which rows of the subquery belong to it", .{});
    const st = w.stages.items;
    var ai: ?usize = null;
    for (st[w.where_end..], w.where_end..) |s, i| if (s.node == .aggregate) {
        ai = i;
        break;
    };
    const vn = try w.name(self, "v", 0);
    var hidden = std.array_list.Managed([]const u8).init(self.arena);
    for (w.right_keys.items) |k| try hidden.append(k.last());
    try hidden.append(vn);
    var value: *ast.Expr = undefined;
    var empty_out: *ast.Expr = try self.mk(.null_lit);
    if (ai) |a| {
        const ag = st[a].node.aggregate;
        if (ag.by.len > 0)
            return self.fail(pos, "a correlated scalar subquery with GROUP BY is not supported — it may return several rows per row of the query around it; aggregate without GROUP BY", .{});
        var having: ?*ast.Expr = null;
        var post: ?*ast.Expr = null;
        var j = a + 1;
        if (j < st.len and st[j].node == .filter) {
            having = st[j].node.filter;
            j += 1;
        }
        if (j < st.len and st[j].node == .select) {
            const items = st[j].node.select;
            if (items.len != 1) return self.fail(pos, "a scalar subquery must produce exactly one column", .{});
            post = switch (items[0]) {
                .computed => |c| c.expr,
                .field => |f| try self.mk(.{ .field = f }),
                else => return self.fail(pos, "a scalar subquery must produce exactly one column", .{}),
            };
            j += 1;
        }
        for (st[j..]) |s| switch (s.node) {
            .sort, .distinct => {},
            .limit => |l| if (!plainLimit(l)) return self.fail(pos, "a correlated scalar subquery with LIMIT 0 or an OFFSET is not supported", .{}),
            else => return self.fail(pos, "a correlated scalar subquery with {s} after its aggregate is not supported", .{stageWord(s.node)}),
        };
        for (st[w.where_end..a]) |s| if (s.node != .select)
            return self.fail(pos, "a correlated scalar subquery with {s} is not supported", .{stageWord(s.node)});
        const v = post orelse blk: {
            if (ag.aggs.len != 1) return self.fail(pos, "a scalar subquery must produce exactly one column", .{});
            break :blk try fieldExpr(self, ag.aggs[0].name);
        };
        try carryHidden(self, &w, a);
        const a2 = a + 1;
        var agg = ag;
        agg.by = try self.arena.dupe(ast.QualName, w.right_keys.items);
        w.stages.items[a2].node = .{ .aggregate = agg };
        w.stages.shrinkRetainingCapacity(a2 + 1);
        const nul = try self.mk(.null_lit);
        const out = if (having) |h| try self.mk(.{ .cond = .{ .cond = h, .then = v, .els = nul } }) else v;
        var fin = std.array_list.Managed(ast.SelectItem).init(self.arena);
        for (w.right_keys.items) |k| try fin.append(.{ .field = k });
        try fin.append(.{ .computed = .{ .name = vn, .expr = out } });
        try w.stages.append(.{ .node = .{ .select = try fin.toOwnedSlice() }, .pos = w.pos });

        const empty = try emptyValue(self, v, ag.aggs);
        empty_out = if (having) |h| try self.mk(.{ .cond = .{ .cond = try emptyValue(self, h, ag.aggs), .then = empty, .els = nul } }) else empty;
        value = try fieldExpr(self, vn);
        if (empty_out.* != .null_lit) {
            const unmatched = try self.mk(.{ .is_null = .{ .e = try fieldExpr(self, w.right_keys.items[0].last()), .negated = false } });
            value = try self.mk(.{ .cond = .{ .cond = unmatched, .then = empty_out, .els = value } });
        }
    } else {
        const col = self.firstOutName(cap.pipe.stages) orelse
            return self.fail(pos, "a scalar subquery must produce exactly one named column", .{});
        for (st[w.where_end..]) |s| switch (s.node) {
            .select, .sort => {},
            .distinct => |d| if (d.on != null) return self.fail(pos, "a correlated scalar subquery with DISTINCT ON is not supported", .{}),
            .limit => return self.fail(pos, "a correlated scalar subquery with LIMIT or OFFSET is not supported — the limit would apply per row of the query around it; pick the row with an aggregate (`max`, `min`) instead", .{}),
            else => return self.fail(pos, "a correlated scalar subquery with {s} is not supported", .{stageWord(s.node)}),
        };
        try carryHidden(self, &w, w.stages.items.len);
        const nn = try w.name(self, "n", 0);
        try hidden.append(nn);
        const aggs = try self.arena.dupe(ast.AggItem, &.{
            .{ .name = nn, .func = .count, .arg = null },
            .{ .name = vn, .func = .min, .arg = try fieldExpr(self, col) },
        });
        try w.stages.append(.{ .node = .{ .aggregate = .{ .aggs = aggs, .by = try self.arena.dupe(ast.QualName, w.right_keys.items) } }, .pos = w.pos });
        const args = try self.arena.dupe(*ast.Expr, &.{ try fieldExpr(self, nn), try fieldExpr(self, vn) });
        value = try self.mk(.{ .call = .{ .name = "__one_row", .args = args } });
    }
    if (w.outer_only) |p| value = try self.mk(.{ .cond = .{ .cond = p, .then = value, .els = empty_out } });
    const bname = try msgfmt.allocPrint(self.arena, "__sq{d}", .{w.id});
    try self.bindHidden(bname, try w.stages.toOwnedSlice(), pos);
    try self.corr.?.scalars.append(.{
        .binding = bname,
        .corr = try corrOf(&w),
        .hidden = try hidden.toOwnedSlice(),
        .in_where = self.in_where,
        .pos = pos,
    });
    return value;
}

/// The value an aggregate expression takes over no rows: COUNT and COUNT_IF 0,
/// every other aggregate NULL.
fn emptyValue(self: *Parser, e: *ast.Expr, aggs: []const ast.AggItem) Error!*ast.Expr {
    const Ctx = struct { p: *Parser, aggs: []const ast.AggItem };
    const S = struct {
        fn recur(cx: Ctx, node: *const ast.Expr) Error!*ast.Expr {
            if (node.* == .field and !node.field.dollar and node.field.parts.len == 1) {
                for (cx.aggs) |a| if (std.mem.eql(u8, a.name, node.field.parts[0])) {
                    return cx.p.mk(if (a.func == .count or a.func == .count_if) .{ .int_lit = 0 } else .null_lit);
                };
            }
            return ast.rebuildExpr(cx.p.arena, node, cx, recur);
        }
    };
    return S.recur(.{ .p = self, .aggs = aggs }, e);
}

/// The stages a WHERE and the core's correlated subqueries lower to, once the
/// outer FROM is known: the conditions that read no correlated value, the LEFT
/// JOINs of the scalar subqueries, the conditions that read one, then the semi and
/// anti joins of IN and EXISTS. `hidden` gets the joined columns no `*` may show.
/// The WHERE left once each equality between a CROSS JOIN's right side and the
/// relations before it, every column written with its table (`WHERE a.k = b.k`,
/// `lower(a.k) = lower(b.k)`), has become one of that join's keys, as an ON makes
/// them: the pairs are matched by hash instead of every pair being tested. SQL reads
/// an inner join's ON and the WHERE alike. Each becomes a deferred key the plan
/// places once both sides' types are known (`orientKeys`), so two values the hash
/// cannot compare, a DATE and a TIMESTAMP, stay a condition over each pair. A RIGHT or
/// FULL join after it, or a stage other than a join, filter, projection or UNNEST,
/// keeps the equality in the WHERE, where it holds over rows those may add.
fn whereJoinKeys(self: *Parser, stages: []ast.Stage, aliases: *const AliasSet, where: ?*ast.Expr, pos: Pos, key_cols: *std.array_list.Managed([]const u8)) Error!?*ast.Expr {
    const w = where orelse return null;
    var conj = std.array_list.Managed(*ast.Expr).init(self.arena);
    try ast.splitAnd(*ast.Expr, w, &conj);
    var kept = std.array_list.Managed(*ast.Expr).init(self.arena);
    for (conj.items) |c| {
        if (!try keyIntoCross(self, stages, aliases, c, pos, key_cols)) try kept.append(c);
    }
    if (kept.items.len == conj.items.len) return w;
    return self.andAll(kept.items);
}

/// Whether `c`, an equality whose one value reads a join's right side alone and the
/// other the relations before it alone, became a key of that join: a CROSS JOIN, or
/// one an earlier equality of this WHERE already keyed.
fn keyIntoCross(self: *Parser, stages: []ast.Stage, aliases: *const AliasSet, c: *ast.Expr, pos: Pos, key_cols: *std.array_list.Managed([]const u8)) Error!bool {
    if (c.* != .binary or c.binary.op != .eq or ast.hasSearch(c)) return false;
    const rl = try relationsOf(self.arena, stages, aliases, c.binary.l) orelse return false;
    const rr = try relationsOf(self.arena, stages, aliases, c.binary.r) orelse return false;
    const l_right = rl.lo == rl.hi and rl.hi > rr.hi;
    const r_right = rr.lo == rr.hi and rr.hi > rl.hi;
    if (!l_right and !r_right) return false;
    const at = if (r_right) rr.hi else rl.hi;
    const j = &stages[at].node.join;
    const ours = j.kind == .inner and j.left_keys.len == 0 and j.deferred.len > 0 and for (j.deferred) |d| {
        if (d.where == null) break false;
    } else true;
    if (!(j.kind == .cross and j.left_keys.len == 0 and j.deferred.len == 0) and !ours) return false;
    for (stages[at + 1 ..]) |s| switch (s.node) {
        .join => |later| if (later.kind == .right or later.kind == .full) return false,
        .filter, .select, .explode => {},
        else => return false,
    };
    const right = if (r_right) c.binary.r else c.binary.l;
    const left = if (r_right) c.binary.l else c.binary.r;
    const ln = try self.freshName("__jk{d}");
    const rn = try self.freshName("__jk{d}");
    try key_cols.append(ln);
    try key_cols.append(rn);
    const key: ast.DeferredKey = .{
        .a = try self.stripExpr(left, aliases),
        .b = try self.stripRightExpr(right, j.alias),
        .left_name = ln,
        .right_name = rn,
        .pos = .{ .line = pos.line, .col = pos.col, .file = pos.file },
        .a_left = true,
        .where = try self.stripExpr(c, aliases),
    };
    j.kind = .inner;
    j.deferred = try std.mem.concat(self.arena, ast.DeferredKey, &.{ j.deferred, &.{key} });
    return true;
}

/// The stages that bring in the relations `e` reads, lowest and highest, when every
/// column of it is written with a relation of this FROM; null for a bare name, an
/// UNNEST's, a struct's field, or a value that reads no column.
fn relationsOf(arena: std.mem.Allocator, stages: []const ast.Stage, aliases: *const AliasSet, e: *const ast.Expr) Error!?struct { lo: usize, hi: usize } {
    var quals = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &quals);
    var lo: usize = std.math.maxInt(usize);
    var hi: usize = 0;
    var any = false;
    for (quals.items) |q| {
        if (q.dollar) continue;
        if (q.parts.len != 2) return null;
        const at = relationAt(stages, aliases, q.parts[0]) orelse return null;
        lo = @min(lo, at);
        hi = @max(hi, at);
        any = true;
    }
    return if (any) .{ .lo = lo, .hi = hi } else null;
}

/// The stage that brings relation `name` in: its join's index, 0 for the FROM table,
/// null for any other name (an UNNEST's, a column's).
fn relationAt(stages: []const ast.Stage, aliases: *const AliasSet, name: []const u8) ?usize {
    var i = stages.len;
    while (i > 1) {
        i -= 1;
        if (stages[i].node == .join and std.mem.eql(u8, stages[i].node.join.alias, name)) return i;
    }
    return if (aliases.strips(name)) 0 else null;
}

pub fn lowerWhere(
    self: *Parser,
    stages: *std.array_list.Managed(ast.Stage),
    aliases: *AliasSet,
    remaining: ?*ast.Expr,
    fpos: Pos,
    sj_base: usize,
    scalars: []const Parser.CorrScalar,
    hidden: *std.array_list.Managed([]const u8),
    key_cols: *std.array_list.Managed([]const u8),
) Error!void {
    for (scalars) |s| try checkCorrRefs(self, s.corr.refs, aliases);
    for (self.pending_semijoins.items[sj_base..]) |sj| if (sj.corr) |c| try checkCorrRefs(self, c.refs, aliases);

    var marks = std.array_list.Managed(ast.Stage).init(self.arena);
    var mark_names = std.array_list.Managed([]const u8).init(self.arena);
    for (self.pending_semijoins.items[sj_base..]) |*sj| if (sj.mark) try markJoins(self, sj, aliases, &marks, &mark_names);

    var pre: ?*ast.Expr = remaining;
    var post: ?*ast.Expr = null;
    var where_names = std.array_list.Managed([]const u8).init(self.arena);
    for (scalars) |s| if (s.in_where) try where_names.appendSlice(s.hidden);
    try where_names.appendSlice(mark_names.items);
    if (remaining != null and where_names.items.len > 0) {
        var conj = std.array_list.Managed(*ast.Expr).init(self.arena);
        try ast.splitAnd(*ast.Expr, remaining.?, &conj);
        var before = std.array_list.Managed(*ast.Expr).init(self.arena);
        var after = std.array_list.Managed(*ast.Expr).init(self.arena);
        for (conj.items) |c| {
            const reads = for (where_names.items) |n| {
                if (@import("window.zig").refsName(c, n)) break true;
            } else false;
            try (if (reads) &after else &before).append(c);
        }
        pre = try self.andAll(before.items);
        post = try self.andAll(after.items);
    }
    pre = try whereJoinKeys(self, stages.items, aliases, pre, fpos, key_cols);
    if (pre) |e| try stages.append(.{ .node = .{ .filter = try self.stripExpr(e, aliases) }, .pos = fpos });
    for (scalars) |s| {
        try self.claimAlias(aliases, s.binding, s.pos, .reserved);
        try hidden.appendSlice(s.hidden);
        try stages.append(.{ .node = .{ .join = try corrJoin(self, .left, s.binding, s.corr, aliases) }, .pos = s.pos });
    }
    try stages.appendSlice(marks.items);
    try hidden.appendSlice(mark_names.items);
    if (post) |e| try stages.append(.{ .node = .{ .filter = try self.stripExpr(e, aliases) }, .pos = fpos });
    for (self.pending_semijoins.items[sj_base..]) |sj| {
        if (sj.mark) continue;
        const kind: ast.JoinKind = if (sj.negated) .anti else .semi;
        const j: ast.Join = if (sj.corr) |c| try corrJoin(self, kind, sj.binding, c, aliases) else if (isColumn(sj.lhs.?, aliases)) .{
            .kind = kind,
            .binding = sj.binding,
            .left_keys = try self.arena.dupe(ast.QualName, &.{stripQual(sj.lhs.?.field, aliases)}),
            .right_keys = try self.arena.dupe(ast.QualName, &.{try self.singleName(sj.right_col)}),
            .pins = &.{.{ .left = true, .right = true }},
            .null_aware = sj.negated,
        } else try computedIn(self, kind, sj, aliases, hidden);
        try stages.append(.{ .node = .{ .join = j }, .pos = sj.pos });
    }
    self.pending_semijoins.shrinkRetainingCapacity(sj_base);
}

/// An EXISTS or IN under OR, NOT or CASE as DuckDB's mark join has it: LEFT JOINs
/// to the subquery grouped by its keys, and the sentinel rewritten to the answer
/// they give each outer row. EXISTS is whether a group matched. IN keeps SQL's
/// three values: true on a match, false over no rows, else null when the left side
/// is null or the subquery holds a null, else false. The joined columns are added
/// to `names`, which no `*` shows.
fn markJoins(self: *Parser, sj: *Parser.PendingSemiJoin, aliases: *AliasSet, out: *std.array_list.Managed(ast.Stage), names: *std.array_list.Managed([]const u8)) Error!void {
    const corr: ?Corr = if (sj.lhs != null) (sj.in_corr orelse sj.corr) else sj.corr;
    if (corr) |c| if (c.residual != null)
        return self.fail(sj.pos, "{s} under OR, NOT or CASE correlates by equalities `inner = outer` alone", .{sj.what});
    const keys: []const ast.QualName = if (corr) |c| c.right_keys else &.{};
    const ref = ast.Stage{ .node = .{ .ref = sj.binding }, .pos = sj.pos };
    for (keys) |k| try names.append(k.last());
    const matched_n = try self.freshName("__mk{d}");
    try names.append(matched_n);
    const count = ast.AggItem{ .name = matched_n, .func = .count, .arg = null };
    if (sj.lhs == null) {
        const c = corr orelse return self.fail(sj.pos, "{s} under OR, NOT or CASE needs a correlated subquery", .{sj.what});
        const st = try self.arena.dupe(ast.Stage, &.{ ref, .{ .node = .{ .aggregate = .{ .aggs = try self.arena.dupe(ast.AggItem, &.{count}), .by = keys } }, .pos = sj.pos } });
        try out.append(.{ .node = .{ .join = try corrJoin(self, .left, try markBinding(self, aliases, st, sj.pos), c, aliases) }, .pos = sj.pos });
        sj.sentinel.* = .{ .is_null = .{ .e = try fieldExpr(self, matched_n), .negated = !sj.negated } };
        return;
    }
    const lhs = sj.lhs.?;
    if (!isColumn(lhs, aliases))
        return self.fail(sj.pos, "{s} under OR, NOT or CASE takes a plain column on its left", .{sj.what});
    const value_n = try self.freshName("__mkv{d}");
    try names.append(value_n);
    var proj = std.array_list.Managed(ast.SelectItem).init(self.arena);
    for (keys) |k| try proj.append(.{ .field = k });
    try proj.append(.{ .computed = .{ .name = value_n, .expr = try fieldExpr(self, sj.right_col) } });
    const set = try self.arena.dupe(ast.SelectItem, proj.items);
    const present = try self.mk(.{ .is_null = .{ .e = try fieldExpr(self, value_n), .negated = true } });
    const by = try std.mem.concat(self.arena, ast.QualName, &.{ keys, &.{try self.singleName(value_n)} });
    const st1 = try self.arena.dupe(ast.Stage, &.{
        ref,
        .{ .node = .{ .select = set }, .pos = sj.pos },
        .{ .node = .{ .filter = present }, .pos = sj.pos },
        .{ .node = .{ .aggregate = .{ .aggs = try self.arena.dupe(ast.AggItem, &.{count}), .by = by } }, .pos = sj.pos },
    });
    var j1: ast.Join = if (corr) |c| try corrJoin(self, .left, try markBinding(self, aliases, st1, sj.pos), c, aliases) else .{
        .kind = .left,
        .binding = try markBinding(self, aliases, st1, sj.pos),
        .left_keys = &.{},
        .right_keys = &.{},
    };
    j1.alias = j1.binding;
    j1.left_keys = try std.mem.concat(self.arena, ast.QualName, &.{ j1.left_keys, &.{stripQual(lhs.field, aliases)} });
    j1.right_keys = try std.mem.concat(self.arena, ast.QualName, &.{ j1.right_keys, &.{try self.singleName(value_n)} });
    const pins = try self.arena.alloc(ast.KeyPin, j1.left_keys.len);
    @memset(pins, .{ .left = true, .right = true });
    j1.pins = pins;
    try out.append(.{ .node = .{ .join = j1 }, .pos = sj.pos });

    const rows_n = try self.freshName("__mkn{d}");
    const vals_n = try self.freshName("__mkc{d}");
    try names.append(rows_n);
    try names.append(vals_n);
    var proj2 = std.array_list.Managed(ast.SelectItem).init(self.arena);
    var keys2 = std.array_list.Managed(ast.QualName).init(self.arena);
    for (keys) |k| {
        const kn = try self.freshName("__mkk{d}");
        try names.append(kn);
        try proj2.append(.{ .computed = .{ .name = kn, .expr = try self.mk(.{ .field = k }) } });
        try keys2.append(try self.singleName(kn));
    }
    try proj2.append(.{ .computed = .{ .name = value_n, .expr = try fieldExpr(self, sj.right_col) } });
    const st2 = try self.arena.dupe(ast.Stage, &.{
        ref,
        .{ .node = .{ .select = try proj2.toOwnedSlice() }, .pos = sj.pos },
        .{ .node = .{ .aggregate = .{ .aggs = try self.arena.dupe(ast.AggItem, &.{
            .{ .name = rows_n, .func = .count, .arg = null },
            .{ .name = vals_n, .func = .count, .arg = try fieldExpr(self, value_n) },
        }), .by = try keys2.toOwnedSlice() } }, .pos = sj.pos },
    });
    const b2 = try markBinding(self, aliases, st2, sj.pos);
    const j2: ast.Join = if (corr) |c| blk: {
        var c2 = c;
        var rk = std.array_list.Managed(ast.QualName).init(self.arena);
        for (st2[2].node.aggregate.by) |k| try rk.append(k);
        c2.right_keys = try rk.toOwnedSlice();
        break :blk try corrJoin(self, .left, b2, c2, aliases);
    } else .{ .kind = .cross, .binding = b2, .alias = b2, .left_keys = &.{}, .right_keys = &.{} };
    try out.append(.{ .node = .{ .join = j2 }, .pos = sj.pos });

    const t = try self.mk(.{ .bool_lit = true });
    const f = try self.mk(.{ .bool_lit = false });
    const nul = try self.mk(.null_lit);
    const zero = try self.mk(.{ .int_lit = 0 });
    const rows = try self.mk(.{ .call = .{ .name = "coalesce", .args = try self.arena.dupe(*ast.Expr, &.{ try fieldExpr(self, rows_n), zero }) } });
    const empty = try self.mk(.{ .binary = .{ .op = .eq, .l = rows, .r = zero } });
    const left_null = try self.mk(.{ .is_null = .{ .e = lhs, .negated = false } });
    const holds_null = try self.mk(.{ .binary = .{ .op = .gt, .l = try fieldExpr(self, rows_n), .r = try fieldExpr(self, vals_n) } });
    const unknown = try self.mk(.{ .binary = .{ .op = .@"or", .l = left_null, .r = holds_null } });
    const hit = try self.mk(.{ .is_null = .{ .e = try fieldExpr(self, matched_n), .negated = true } });
    const ans = try self.mk(.{ .cond = .{ .cond = hit, .then = t, .els = try self.mk(.{ .cond = .{ .cond = empty, .then = f, .els = try self.mk(.{ .cond = .{ .cond = unknown, .then = nul, .els = f } }) } }) } });
    sj.sentinel.* = if (sj.negated) .{ .unary = .{ .op = .not, .e = ans } } else ans.*;
}

/// A hidden binding for one of `markJoins`' sides, claimed as an alias of the FROM.
fn markBinding(self: *Parser, aliases: *AliasSet, stages: []const ast.Stage, pos: Pos) Error![]const u8 {
    const name = try self.freshName("__mkb{d}");
    try self.bindHidden(name, stages, pos);
    try self.claimAlias(aliases, name, pos, .reserved);
    return name;
}

/// Whether the left side of `x IN (SELECT ...)` is a column of a table of this
/// FROM, which keys the join as is; anything else (`sha256(t)`, an UNNEST's
/// `c.text`) is a computed key.
fn isColumn(e: *const ast.Expr, aliases: *const AliasSet) bool {
    if (e.* != .field) return false;
    const q = e.field;
    return q.dollar or q.parts.len == 1 or aliases.knows(q.parts[0]);
}

/// `expr [NOT] IN (SELECT col ...)` as a semi or anti join keyed on `expr`, computed
/// over the left rows into a hidden column the output drops.
fn computedIn(self: *Parser, kind: ast.JoinKind, sj: Parser.PendingSemiJoin, aliases: *AliasSet, hidden: *std.array_list.Managed([]const u8)) Error!ast.Join {
    const ln = try self.freshName("__jk{d}");
    const rn = try self.freshName("__jk{d}");
    try hidden.append(ln);
    const right = try self.mk(.{ .field = try self.singleName(sj.right_col) });
    return .{
        .kind = kind,
        .binding = sj.binding,
        .left_keys = &.{},
        .right_keys = &.{},
        .null_aware = sj.negated,
        .deferred = try self.arena.dupe(ast.DeferredKey, &.{.{
            .a = try self.stripExpr(sj.lhs.?, aliases),
            .b = right,
            .left_name = ln,
            .right_name = rn,
            .pos = sj.pos,
            .a_left = true,
        }}),
    };
}

fn corrJoin(self: *Parser, kind: ast.JoinKind, binding: []const u8, c: Corr, aliases: *const AliasSet) Error!ast.Join {
    const lk = try self.arena.alloc(ast.QualName, c.outer_keys.len);
    for (c.outer_keys, lk) |q, *o| o.* = stripQual(q, aliases);
    const pins = try self.arena.alloc(ast.KeyPin, lk.len);
    @memset(pins, .{ .left = true, .right = true });
    return .{
        .kind = kind,
        .binding = binding,
        .alias = binding,
        .left_keys = lk,
        .right_keys = c.right_keys,
        .pins = pins,
        .residual = if (c.residual) |r| try self.stripExpr(r, aliases) else null,
    };
}
