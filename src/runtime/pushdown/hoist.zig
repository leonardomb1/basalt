//! Filters moved toward the sources: below a join to the side whose columns they
//! name (with a twin on the other side's key), and below a renaming select.
//!
//! A WHERE splits at its ANDs and each conjunct moves on its own. One naming only
//! the left input goes below an inner, cross, LEFT, semi or anti join, never below
//! a RIGHT or FULL one, which null-extends the left. One naming only a joined
//! side's alias, or bare names only that side has where every other input's names
//! are known, goes into that side under an inner, cross or RIGHT join, never a
//! LEFT or FULL one, which null-extends it; on the way it may pass any join but a
//! RIGHT or FULL one. A bare name counts as the left's only when the right side's
//! names are known (its select list, or a local file's header or footer) and lack
//! it, or when it was written with the FROM table's alias and that table has it or
//! its names are not known offline (a database table); the right side's names are
//! looked up only for a bare name.
//! No expression is volatile and subqueries are joins by now, so a conjunct of
//! the left's columns gives each row the same answer above the join as below it.

const ast = @import("../../lang/ast.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const print = @import("../../lang/print.zig");
const qual = @import("../pushdown.zig").qual;
const lookupPushable = @import("translate.zig").lookupPushable;
const std = @import("std");
pub const Dialect = @import("../pushdown.zig").Dialect;
const bin = @import("testing_util.zig").bin;
const dimBindings = @import("testing_util.zig").dimBindings;
const eqFilter = @import("testing_util.zig").eqFilter;
const filterStage = @import("testing_util.zig").filterStage;
const fld = @import("testing_util.zig").fld;
const intLit = @import("testing_util.zig").intLit;
const joinStage = @import("testing_util.zig").joinStage;
const offlineSchema = @import("../analyze/targets.zig").offlineSchema;
const Tables = @import("../../format/lake/table.zig").Memo;
const projStage = @import("testing_util.zig").projStage;
const qfld = @import("testing_util.zig").qfld;
const readStage = @import("testing_util.zig").readStage;
const serialWhere = @import("../pushdown.zig").serialWhere;
const writeStage = @import("testing_util.zig").writeStage;

fn hoistableKind(k: ast.JoinKind) bool {
    return switch (k) {
        .inner, .cross, .left, .semi, .anti, .asof, .asof_left => true,
        .right, .full => false,
    };
}

/// The names of binding `name`'s columns, null when only running it would tell.
pub fn bindingNames(
    arena: std.mem.Allocator,
    bindings: *const std.StringHashMap(ast.Pipeline),
    name: []const u8,
    tables: ?*Tables,
) !?[]const []const u8 {
    const pipe = bindings.get(name) orelse return null;
    var out = std.array_list.Managed([]const u8).init(arena);
    if (!try stageNames(bindings, pipe.stages, &out, 0, tables)) return null;
    for (out.items) |n| if (std.mem.indexOf(u8, n, "${") != null) return null;
    return try out.toOwnedSlice();
}

/// Every name the output of `stages` has, appended to `out`; false when unknowable.
/// A local file read is asked for its header or footer, a positional set operation
/// its first branch.
fn stageNames(
    bindings: *const std.StringHashMap(ast.Pipeline),
    stages: []const ast.Stage,
    out: *std.array_list.Managed([]const u8),
    depth: usize,
    tables: ?*Tables,
) !bool {
    if (depth > 16) return false;
    var i = stages.len;
    while (i > 0) {
        i -= 1;
        switch (stages[i].node) {
            .filter, .limit, .sort, .distinct => {},
            .select => |items| {
                var input = std.array_list.Managed([]const u8).init(out.allocator);
                for (items) |it| switch (it) {
                    .star, .star_except, .star_rename, .star_replace => {
                        if (input.items.len == 0 and !try stageNames(bindings, stages[0..i], &input, depth + 1, tables)) return false;
                        break;
                    },
                    .star_of => return false,
                    else => {},
                };
                for (items) |it| switch (it) {
                    .field => |q| try out.append(q.last()),
                    .computed => |c| try out.append(c.name),
                    .star => try out.appendSlice(input.items),
                    .star_except => |names| for (input.items) |n| {
                        for (names) |x| {
                            if (std.mem.eql(u8, x, n)) break;
                        } else try out.append(n);
                    },
                    .star_rename => |rs| for (input.items) |n| {
                        var to = n;
                        for (rs) |r| if (std.mem.eql(u8, r.from, n)) {
                            to = r.to;
                        };
                        try out.append(to);
                    },
                    .star_replace => |rs| for (input.items) |n| {
                        for (rs) |r| {
                            if (std.mem.eql(u8, r.from, n)) break;
                        } else try out.append(n);
                    },
                    .star_of => unreachable,
                };
                return true;
            },
            .window => |wd| for (wd.funcs) |f| try out.append(f.out),
            .aggregate => |ag| {
                if (ag.by_rest != null) return false;
                for (ag.by) |q| try out.append(q.last());
                for (ag.aggs) |a| try out.append(a.name);
                return true;
            },
            .read => |rd| {
                if (rd.names) |ns| {
                    try out.appendSlice(ns);
                    return true;
                }
                const sch = offlineSchema(out.allocator, rd, stages[i].hints, tables) orelse return false;
                for (sch.fields) |f| try out.append(f.name);
                return true;
            },
            .ref => |r| {
                const pipe = bindings.get(r) orelse return false;
                return stageNames(bindings, pipe.stages, out, depth + 1, tables);
            },
            .union_ => |u| {
                if (!u.positional or u.branches.len == 0) return false;
                const first = u.branches[0].pipeline orelse return false;
                return stageNames(bindings, first.stages, out, depth + 1, tables);
            },
            else => return false,
        }
    }
    return false;
}

/// Whether every source `stages` reads has columns known offline: a local file whose
/// header or footer says them, through refs and each joined side. A select over a
/// source only its database can name (or a union) keeps every item, so a column the
/// database lacks still fails the read rather than vanishing with a pruned item.
pub fn sourcesKnown(arena: std.mem.Allocator, bindings: *const std.StringHashMap(ast.Pipeline), stages: []const ast.Stage, tables: ?*Tables) bool {
    return sourcesKnownAt(arena, bindings, stages, 0, tables);
}

fn sourcesKnownAt(arena: std.mem.Allocator, bindings: *const std.StringHashMap(ast.Pipeline), stages: []const ast.Stage, depth: usize, tables: ?*Tables) bool {
    if (depth > 16 or stages.len == 0) return false;
    switch (stages[0].node) {
        .read => |rd| if (rd.names == null and offlineSchema(arena, rd, stages[0].hints, tables) == null) return false,
        .ref => |r| {
            const pipe = bindings.get(r) orelse return false;
            if (!sourcesKnownAt(arena, bindings, pipe.stages, depth + 1, tables)) return false;
        },
        else => return false,
    }
    for (stages[1..]) |st| if (st.node == .join) {
        const pipe = bindings.get(st.node.join.binding) orelse return false;
        if (!sourcesKnownAt(arena, bindings, pipe.stages, depth + 1, tables)) return false;
    };
    return true;
}

fn isRightName(name: []const u8, right: []const []const u8) bool {
    for (right) |r| {
        if (std.mem.eql(u8, name, r)) return true;
        if (!std.mem.startsWith(u8, name, r)) continue;
        const tail = name[r.len..];
        if (std.mem.eql(u8, tail, "_r")) return true;
        if (tail.len > 2 and std.mem.startsWith(u8, tail, "_r")) {
            var all_digits = true;
            for (tail[2..]) |c| if (!std.ascii.isDigit(c)) {
                all_digits = false;
            };
            if (all_digits) return true;
        }
    }
    return false;
}

/// Whether evaluating `e` on some row could fail: a CAST of a column, arithmetic
/// (overflow, division by zero), or a call not known to be total. Such a conjunct
/// never crosses a join, where it would meet rows the join drops.
pub fn mayRaise(e: *const ast.Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const ast.Expr) ?bool {
            return switch (n.*) {
                .cast => |c| if (!c.safe and ast.anyExpr(c.e, {}, field)) true else null,
                .unary => |u| if (u.op == .neg) true else null,
                .binary => |b| switch (b.op) {
                    .eq, .ne, .lt, .le, .gt, .ge, .@"and", .@"or", .distinct, .not_distinct => null,
                    else => true,
                },
                .call => |c| if (lookupPushable(c.name)) |p| (if (p.total) null else true) else true,
                .lambda => true,
                else => null,
            };
        }
        fn field(_: void, n: *const ast.Expr) ?bool {
            return if (n.* == .field) true else null;
        }
    };
    return ast.anyExpr(e, {}, S.hit);
}

/// `known` is false when the FROM table's names are not known offline (a database
/// table): `has` then holds none of them.
const Own = struct { written: []const []const u8 = &.{}, has: []const []const u8 = &.{}, known: bool = true };

/// The columns written with the FROM table's alias (`f.x`, stripped to `x`), when only
/// that table's joins and filters come before, and those of them the table, `stages[0]`,
/// is known to have.
fn fromTableCols(
    arena: std.mem.Allocator,
    bindings: *const std.StringHashMap(ast.Pipeline),
    stages: []const ast.Stage,
    tables: ?*Tables,
) !Own {
    var own = std.array_list.Managed([]const u8).init(arena);
    for (stages[1..]) |st| switch (st.node) {
        .join => |jj| for (jj.own_cols) |q| try own.append(q.last()),
        .filter => {},
        .select => |items| if (!addsHidden(items)) return .{},
        else => return .{},
    };
    if (own.items.len == 0) return .{};
    var head = std.array_list.Managed([]const u8).init(arena);
    if (!try stageNames(bindings, stages[0..1], &head, 0, tables)) return .{ .written = own.items, .known = false };
    var has = std.array_list.Managed([]const u8).init(arena);
    for (own.items) |n| for (head.items) |h| {
        if (std.mem.eql(u8, n, h)) {
            try has.append(n);
            break;
        }
    };
    return .{ .written = own.items, .has = has.items };
}

/// Whether a projection passes every column on and only adds hidden ones (`*, trim(k)
/// AS __jk2`, the column a join's computed key is read from), so the FROM table's own
/// columns still reach the join under their names.
fn addsHidden(items: []const ast.SelectItem) bool {
    if (items.len == 0 or items[0] != .star) return false;
    for (items[1..]) |it| {
        if (it != .computed or !std.mem.startsWith(u8, it.computed.name, "__")) return false;
    }
    return true;
}

/// A join's right side's names, looked up the first time a conjunct needs them:
/// none for a semi or anti join, whose right side passes no column on; null when
/// they are not known offline (a database table).
const RightNames = struct {
    arena: std.mem.Allocator,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
    j: ast.Join,
    asked: bool = false,
    names: ?[]const []const u8 = null,

    fn get(self: *RightNames) !?[]const []const u8 {
        if (self.j.kind == .semi or self.j.kind == .anti) return &.{};
        if (!self.asked) {
            self.asked = true;
            self.names = try bindingNames(self.arena, self.bindings, self.j.binding, self.tables);
        }
        return self.names;
    }
};

/// Whether `e` names only the join's left input: a name qualified by another table, a
/// name the right side lacks, or one written with the FROM table's alias (a right
/// column of its name was renamed apart), which the table has or, its names unknown
/// offline, must have, as the join refuses it otherwise. One the table is known to
/// lack stays, for the join to name it as written; a bare name stays when the right
/// side's names are unknown.
fn refsOnlyProbe(
    arena: std.mem.Allocator,
    e: *const ast.Expr,
    right: *RightNames,
    own: Own,
    j: ast.Join,
) !bool {
    var list = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &list);
    names: for (list.items) |q| {
        if (q.dollar) continue;
        if (q.parts.len > 1) {
            for (q.parts[0 .. q.parts.len - 1]) |rel| {
                if (std.mem.eql(u8, rel, sideName(j))) return false;
            }
            continue;
        }
        if (q.sides.len == 0 and ast.nameIn(own.written, q.last())) {
            if (!own.known or ast.nameIn(own.has, q.last())) continue :names;
            return false;
        }
        const names = (try right.get()) orelse return false;
        if (isRightName(q.last(), names)) return false;
    }
    return true;
}

/// Right-side key names to the left keys as written, qualifier and all: a left key
/// from an earlier join (`c.region_id`) is not the scan's column of its last name.
const KeySwap = struct {
    arena: std.mem.Allocator,
    map: *const std.StringHashMap(ast.QualName),
};

fn swapKeysRecur(cx: KeySwap, e: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
    if (e.* == .field) {
        if (cx.map.get(e.field.last())) |left|
            return mkExpr(cx.arena, .{ .field = .{ .parts = try cx.arena.dupe([]const u8, left.parts) } });
        return @constCast(e);
    }
    return ast.rebuildExpr(cx.arena, e, cx, swapKeysRecur);
}

pub const mkExpr = ast.mk;

/// A filter over the right side's join keys alone, restated over the left keys so
/// it runs before an inner join: only references written with the right side's
/// name (`c.id`) qualify, since a bare or other-qualified name may be a left
/// column that shares a key's name. A left key written without its table, which the
/// right side (`right`) has or may have, is one only where the stages `before` the join
/// prove it theirs: a column of the right side alone keys nothing.
fn deriveProbePredicate(
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    e: *const ast.Expr,
    right: *RightNames,
    before: []const ast.Stage,
) !?*ast.Expr {
    const j = right.j;
    if (j.kind != .inner) return null;
    if (j.left_keys.len == 0 or j.left_keys.len != j.right_keys.len) return null;

    var map = std.StringHashMap(ast.QualName).init(gpa);
    defer map.deinit();
    var sure = std.StringHashMap(bool).init(gpa);
    defer sure.deinit();
    for (j.right_keys, j.left_keys, 0..) |r, l, i| {
        try map.put(r.last(), l);
        try sure.put(r.last(), j.pin(i).left);
    }

    const side = if (j.alias.len > 0) j.alias else j.binding;
    var list = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &list);
    if (list.items.len == 0) return null;
    for (list.items) |q| {
        if (q.parts.len != 2 or !std.mem.eql(u8, q.parts[0], side)) return null;
        const l = map.get(q.last()) orelse return null;
        if (l.parts.len > 1 or sure.get(q.last()).? or std.mem.eql(u8, l.last(), q.last())) continue;
        if (try right.get()) |names| if (!ast.nameIn(names, l.last())) continue;
        if (try ownerOf(arena, l, before, right.bindings, right.tables) == null or !try provides(arena, l.last(), before, right.bindings, right.tables)) return null;
    }
    return try swapKeysRecur(.{ .arena = arena, .map = &map }, e);
}

pub fn hoistThroughJoins(
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?[]const ast.Stage {
    if (stages.len < 3) return null;
    var list = std.array_list.Managed(ast.Stage).init(arena);
    try list.appendSlice(stages);
    var changed = false;

    var rounds: usize = 0;
    while (rounds < list.items.len) : (rounds += 1) {
        var moved_this_round = false;
        var i: usize = 1;
        while (i < list.items.len) : (i += 1) {
            if (list.items[i].node != .filter) continue;
            if (list.items[i - 1].node != .join) continue;
            const j = list.items[i - 1].node.join;
            if (!hoistableKind(j.kind)) continue;
            var right = RightNames{ .arena = arena, .bindings = bindings, .tables = tables, .j = j };
            const own = try fromTableCols(arena, bindings, list.items[0..i], tables);
            const f = list.items[i];
            var parts = std.array_list.Managed(*ast.Expr).init(arena);
            try ast.splitAnd(*ast.Expr, f.node.filter, &parts);
            var below: ?*ast.Expr = null;
            var above: ?*ast.Expr = null;
            for (parts.items) |c| {
                if (!ast.hasSearch(c) and !mayRaise(c) and try refsOnlyProbe(arena, c, &right, own, j)) {
                    below = try andWith(arena, below, c);
                } else above = try andWith(arena, above, c);
            }
            const moved = below orelse continue;
            const join = list.items[i - 1];
            list.items[i - 1] = .{ .node = .{ .filter = moved }, .hints = f.hints, .pos = f.pos };
            list.items[i] = join;
            if (above) |rest| try list.insert(i + 1, .{ .node = .{ .filter = rest }, .hints = f.hints, .pos = f.pos });
            moved_this_round = true;
            changed = true;
        }
        if (!moved_this_round) break;
    }

    var k: usize = 0;
    while (k + 1 < list.items.len) : (k += 1) {
        if (list.items[k].node != .join) continue;
        const j = list.items[k].node.join;
        var m = k + 1;
        var inserted: usize = 0;
        while (m < list.items.len and list.items[m].node == .filter) : (m += 1) {
            if (ast.hasSearch(list.items[m].node.filter) or mayRaise(list.items[m].node.filter)) continue;
            var right = RightNames{ .arena = arena, .bindings = bindings, .tables = tables, .j = j };
            const derived = (try deriveProbePredicate(arena, gpa, list.items[m].node.filter, &right, list.items[0..k])) orelse continue;
            try list.insert(k, .{ .node = .{ .filter = derived }, .pos = list.items[m].pos });
            inserted += 1;
            m += 1;
            changed = true;
        }
        k += inserted;
    }

    if (!changed) return null;
    return try list.toOwnedSlice();
}

pub fn hoistFilters(
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?[]const ast.Stage {
    var cur = stages;
    var changed = false;
    if (try hoistThroughSelects(arena, cur)) |s| {
        cur = s;
        changed = true;
    }
    if (try hoistThroughJoins(arena, gpa, cur, bindings, tables)) |s| {
        cur = s;
        changed = true;
        if (try hoistThroughSelects(arena, cur)) |t| cur = t;
    }
    if (try keyCrossJoins(arena, cur, bindings, tables)) |s| {
        cur = s;
        changed = true;
        if (try hoistThroughJoins(arena, gpa, cur, bindings, tables)) |t| cur = t;
    }
    if (try pushIntoJoinSides(arena, cur, bindings, tables)) |s| {
        cur = s;
        changed = true;
    }
    return if (changed) cur else null;
}

/// Each LEFT JOIN that marks the rows an EXISTS or an IN holds for (`markJoins`),
/// made an inner one where a filter after it keeps the marked rows alone, as when the
/// OR the subquery stood under folds away: the join then takes and gives keys as the
/// semi join the subquery would have been by itself. The mark's side holds each key
/// once, so no row is repeated, and what stands between the two is a join that keeps
/// its left rows or a filter that cannot fail on the rows no longer met.
pub fn matchedMarks(arena: std.mem.Allocator, stages: []const ast.Stage, bindings: *const std.StringHashMap(ast.Pipeline)) ![]const ast.Stage {
    var out: ?[]ast.Stage = null;
    for (stages, 0..) |st, i| {
        if (st.node != .filter) continue;
        var terms = std.array_list.Managed(*const ast.Expr).init(arena);
        try ast.splitAnd(*const ast.Expr, st.node.filter, &terms);
        for (terms.items) |t| {
            if (t.* != .is_null or !t.is_null.negated or t.is_null.e.* != .field) continue;
            const mark = t.is_null.e.field.last();
            if (!std.mem.startsWith(u8, mark, "__mk")) continue;
            const at = (try markedBy(arena, stages[0..i], mark, bindings)) orelse continue;
            const o = out orelse try arena.dupe(ast.Stage, stages);
            o[at].node.join.kind = .inner;
            out = o;
        }
    }
    return out orelse stages;
}

/// The LEFT JOIN of `before` whose right side has the column `mark`.
fn markedBy(arena: std.mem.Allocator, before: []const ast.Stage, mark: []const u8, bindings: *const std.StringHashMap(ast.Pipeline)) !?usize {
    var k = before.len;
    while (k > 0) {
        k -= 1;
        switch (before[k].node) {
            .filter => |f| if (mayRaise(f)) return null,
            .join => |j| {
                if (j.kind == .left) if (try bindingNames(arena, bindings, j.binding, null)) |names| if (ast.nameIn(names, mark)) return k;
                switch (j.kind) {
                    .inner, .left, .cross, .semi, .anti => {},
                    else => return null,
                }
            },
            else => return null,
        }
    }
    return null;
}

/// Each WHERE equality of two bare columns, `a_k = b_k` over `FROM a, b`, made a key
/// of the CROSS JOIN that brings the later of their two relations in, as the parser
/// makes one of an equality written with tables (`whereJoinKeys`): which relation
/// owns a bare name is known only from the relations' names, here. Each column must
/// be one relation's alone, the one of them a join's right side and the other the
/// input ahead of it or an earlier join's; the equality stays the condition its
/// pairs are tested by when the hash cannot compare the two (`orientKeys`).
pub fn keyCrossJoins(
    arena: std.mem.Allocator,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?[]const ast.Stage {
    var list = std.array_list.Managed(ast.Stage).init(arena);
    try list.appendSlice(stages);
    var changed = false;
    var i: usize = 1;
    while (i <= list.items.len) : (i += 1) {
        const ends = endsCommas(list.items, i);
        if (!filterAt(list.items, i) and !ends) continue;
        if (if (ends) try orderCommaJoins(arena, &list, i, bindings, tables) else null) |moved_to| {
            i = moved_to;
            changed = true;
        }
        if (!filterAt(list.items, i)) continue;
        var parts = std.array_list.Managed(*ast.Expr).init(arena);
        try ast.splitAnd(*ast.Expr, list.items[i].node.filter, &parts);
        var stay: ?*ast.Expr = null;
        var keyed = false;
        for (parts.items) |whole| {
            var terms = std.array_list.Managed(*ast.Expr).init(arena);
            try factorOr(arena, whole, &terms);
            var keys = std.array_list.Managed(?Keyed).init(arena);
            var any = false;
            for (terms.items) |c| {
                const k = try keyedAt(arena, c, list.items[0..i], bindings, tables);
                any = any or k != null;
                try keys.append(k);
            }
            if (!any) {
                stay = try andWith(arena, stay, whole);
                continue;
            }
            for (terms.items, keys.items) |c, found| {
                const k = found orelse {
                    stay = try andWith(arena, stay, c);
                    continue;
                };
                var j = list.items[k.at].node.join;
                const key: ast.DeferredKey = .{ .a = k.left, .b = k.right, .left_name = "", .right_name = "", .pos = list.items[i].pos, .a_left = true, .b_right = true, .where = c };
                j.kind = .inner;
                j.deferred = try std.mem.concat(arena, ast.DeferredKey, &.{ j.deferred, &.{key} });
                list.items[k.at].node = .{ .join = j };
                keyed = true;
            }
        }
        if (!keyed) continue;
        changed = true;
        if (stay) |rest| {
            list.items[i].node = .{ .filter = rest };
        } else {
            _ = list.orderedRemove(i);
            i -= 1;
        }
    }
    if (!changed) return null;
    return try list.toOwnedSlice();
}

fn filterAt(stages: []const ast.Stage, i: usize) bool {
    return i < stages.len and stages[i].node == .filter;
}

/// Whether a comma FROM's joins, filters among them, end before `i`, or before the last
/// of the filters after them when that is what stands there.
fn endsCommas(stages: []const ast.Stage, i: usize) bool {
    var k = i;
    while (k > 0 and stages[k - 1].node == .filter) k -= 1;
    if (k == 0 or stages[k - 1].node != .join or !commaJoin(stages[k - 1].node.join)) return false;
    const next = if (filterAt(stages, i)) i + 1 else i;
    if (next == stages.len) return true;
    return switch (stages[next].node) {
        .filter => false,
        .join => |j| !commaJoin(j),
        else => true,
    };
}

/// The joins of a comma FROM ahead of `at`, the WHERE after them or, when every one of
/// its conditions became a key, whatever follows, put in an order where each relation,
/// as far as one can, meets one before it by an equality of that WHERE: the next is the
/// first, as written, an equality ties to those already placed, else the next as
/// written. A relation no equality ties to what precedes it would otherwise make a cross
/// product (`FROM f, d2, c WHERE f.k = c.k AND c.d = d2.d`). Only plain comma joins are
/// moved, cross or keyed by this WHERE alone, whose keys go with the later of their
/// relations; the filters between them go back to the WHERE, for `keyCrossJoins` to key
/// in the new order and `hoistThroughJoins` to move down again. What reads the FROM's
/// columns by their place or by the name a clash gave them gets them as written
/// (`Moved.asWritten`). The conditions ahead of the first comma join are of what stands
/// there, a CTE's own WHERE say, and stay; so does the whole where a later relation takes
/// the name of one a condition or key already read, as a CTE's body may have used it, or
/// follows a `search` of whole rows, which it would add its columns to.
/// Where the WHERE then stands, or would, when it moved any.
fn orderCommaJoins(
    arena: std.mem.Allocator,
    list: *std.array_list.Managed(ast.Stage),
    at: usize,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?usize {
    var b = at;
    while (b > 0) : (b -= 1) switch (list.items[b - 1].node) {
        .filter => {},
        .join => |j| if (!commaJoin(j)) break,
        else => break,
    };
    if (b == 0) return null;
    while (b < at and list.items[b].node == .filter) b += 1;
    const here = filterAt(list.items, at);
    var region = std.array_list.Managed(ast.Stage).init(arena);
    var where: ?*ast.Expr = null;
    var read = std.array_list.Managed(ast.QualName).init(arena);
    var rows = false;
    for (list.items[b..at]) |st| switch (st.node) {
        .join => |j| {
            if (rows) return null;
            for (read.items) |q| if (q.parts.len > 1 and std.mem.eql(u8, q.parts[0], sideName(j))) return null;
            for (region.items) |was| if (std.mem.eql(u8, sideName(was.node.join), sideName(j))) return null;
            for (j.deferred) |d| try namesIn(arena, d.where.?, &read);
            try region.append(st);
        },
        .filter => |f| {
            try namesIn(arena, f, &read);
            rows = rows or ast.searchesRows(f);
            where = try andWith(arena, where, f);
        },
        else => unreachable,
    };
    if (here) where = try andWith(arena, where, list.items[at].node.filter);
    const n = region.items.len;
    if (n < 2 or n > 60) return null;
    var flat = std.array_list.Managed(ast.Stage).init(arena);
    try flat.appendSlice(list.items[0..b]);
    try flat.appendSlice(region.items);
    const mv = Moved{ .arena = arena, .flat = flat.items, .b = b, .region = region.items, .bindings = bindings, .tables = tables };

    var ties = std.array_list.Managed(Moved.Tie).init(arena);
    if (where) |w| {
        var conj = std.array_list.Managed(*ast.Expr).init(arena);
        try ast.splitAnd(*ast.Expr, w, &conj);
        var eqs = std.array_list.Managed(*ast.Expr).init(arena);
        for (conj.items) |c| try factorOr(arena, c, &eqs);
        for (eqs.items) |c| if (try mv.tie(c)) |t| try ties.append(t);
    }
    var keys = std.array_list.Managed(Moved.Key).init(arena);
    for (region.items) |st| for (st.node.join.deferred) |d| {
        const t = (try mv.tie(d.where.?)) orelse return null;
        try ties.append(t);
        try keys.append(.{ .key = d, .tie = t });
    };

    const order = try arena.alloc(usize, n);
    var placed: u64 = 1;
    var moved = false;
    for (order, 0..) |*o, pos| {
        const r = Moved.next(ties.items, placed, n) orelse for (1..n + 1) |x| {
            if (placed & Moved.bit(x) == 0) break x;
        } else unreachable;
        placed |= Moved.bit(r);
        o.* = r;
        if (r != pos + 1) moved = true;
    }
    if (!moved) return null;

    const restored = switch (try mv.reads(where, list.items[at + @intFromBool(here) ..])) {
        .names => &.{},
        .unknown => return null,
        .places => (try mv.asWritten(order)) orelse return null,
    };
    var out = std.array_list.Managed(ast.Stage).init(arena);
    try out.appendSlice(list.items[0..b]);
    placed = 1;
    const own = (try mv.ownOfHead()) orelse return null;
    const taken = try arena.alloc(bool, keys.items.len);
    @memset(taken, false);
    for (order, 0..) |r, pos| {
        var st = region.items[r - 1];
        var j = st.node.join;
        var on = std.array_list.Managed(ast.DeferredKey).init(arena);
        for (keys.items, taken) |k, *t| {
            const l = (if (t.*) null else k.tie.keys(r, placed)) orelse continue;
            t.* = true;
            var key = k.key;
            key.a = if (l) k.tie.l else k.tie.r;
            key.b = try unqualify(arena, if (l) k.tie.r else k.tie.l, if (j.alias.len > 0) j.alias else j.binding);
            key.a_left = true;
            key.b_left = false;
            key.b_right = true;
            try on.append(key);
        }
        j.deferred = on.items;
        j.kind = if (on.items.len > 0) .inner else .cross;
        j.own_cols = if (pos == 0) own else &.{};
        st.node = .{ .join = j };
        try out.append(st);
        placed |= Moved.bit(r);
    }
    for (keys.items, taken) |k, t| if (!t) {
        where = try andWith(arena, where, k.key.where.?);
    };
    const new_at = out.items.len;
    if (where) |w| {
        var wst = if (here) list.items[at] else region.items[n - 1];
        wst.node = .{ .filter = w };
        try out.append(wst);
    }
    for (restored) |items| {
        var st = region.items[n - 1];
        st.node = .{ .select = items };
        try out.append(st);
    }
    try out.appendSlice(list.items[at + @intFromBool(here) ..]);
    list.clearRetainingCapacity();
    try list.appendSlice(out.items);
    return new_at;
}

/// A comma FROM whose relations change places: relation 0 is `flat[0..b]`, all that is
/// ahead of them, relation `r` the join `region[r - 1]`.
const Moved = struct {
    arena: std.mem.Allocator,
    flat: []const ast.Stage,
    b: usize,
    region: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,

    /// An equality of the WHERE and the relations either side reads.
    const Tie = struct {
        l: *ast.Expr,
        r: *ast.Expr,
        lm: u64,
        rm: u64,

        /// Whether it keys relation `x` against those of `placed`: true with its left
        /// value theirs, false with its right one, null when it does not.
        fn keys(t: Tie, x: usize, placed: u64) ?bool {
            if (t.rm == bit(x) and t.lm & ~placed == 0) return true;
            if (t.lm == bit(x) and t.rm & ~placed == 0) return false;
            return null;
        }
    };

    const Key = struct { key: ast.DeferredKey, tie: Tie };

    /// The first relation, as written, that one of `ties` keys against those `placed`.
    fn next(ties: []const Tie, placed: u64, n: usize) ?usize {
        for (1..n + 1) |x| if (placed & bit(x) == 0) for (ties) |t| if (t.keys(x, placed) != null) return x;
        return null;
    }

    fn bit(r: usize) u64 {
        return @as(u64, 1) << @intCast(r);
    }

    fn tie(self: Moved, c: *ast.Expr) !?Tie {
        if (c.* != .binary or c.binary.op != .eq) return null;
        const lm = (try self.relations(c.binary.l)) orelse return null;
        const rm = (try self.relations(c.binary.r)) orelse return null;
        if (lm == 0 or rm == 0 or lm & rm != 0) return null;
        return .{ .l = c.binary.l, .r = c.binary.r, .lm = lm, .rm = rm };
    }

    /// The relations whose columns `e` reads; null when one's cannot be told.
    fn relations(self: Moved, e: *const ast.Expr) !?u64 {
        var refs = std.array_list.Managed(ast.QualName).init(self.arena);
        try ast.fieldsOf(e, &refs);
        var m: u64 = 0;
        for (refs.items) |q| {
            if (q.dollar) continue;
            if (q.parts.len > 2) return null;
            const o = (try ownerOf(self.arena, q, self.flat, self.bindings, self.tables)) orelse return null;
            m |= bit(if (o <= self.b) 0 else o - self.b);
        }
        return m;
    }

    /// How the WHERE and the stages `after` it, as far as the first that lists its
    /// columns, read the FROM's: by names one relation each has, by their places (a
    /// `*` that a write or a sort takes) or a name a clash made, which a list that gives
    /// two columns one name (`SELECT a.v, b.v`) hands on, or in a way that cannot be told.
    fn reads(self: Moved, where: ?*ast.Expr, after: []const ast.Stage) !enum { names, places, unknown } {
        var joined = std.array_list.Managed([]const u8).init(self.arena);
        if (where) |w| if (!try self.named(w, &.{})) return .unknown;
        for (after) |st| switch (st.node) {
            .filter => |f| if (!try self.named(f, joined.items)) return .places,
            .join => |j| {
                if (j.deferred.len > 0) return .places;
                for (j.left_keys) |q| if (!try self.namedBy(q, joined.items)) return .places;
                if (j.kind != .semi and j.kind != .anti)
                    try joined.appendSlice((try bindingNames(self.arena, self.bindings, j.binding, self.tables)) orelse return .places);
                if (j.residual) |e| if (!try self.named(e, joined.items)) return .places;
                if (j.asof) |a| if (!try self.namedBy(a.left, joined.items)) return .places;
            },
            .select => |items| {
                var all = false;
                var given = std.array_list.Managed([]const u8).init(self.arena);
                for (items) |it| switch (it) {
                    .field => |q| {
                        if (ast.nameIn(given.items, q.last()) or !try self.namedBy(q, joined.items)) return .places;
                        try given.append(q.last());
                    },
                    .computed => |c| {
                        if (!try self.named(c.expr, joined.items)) return .places;
                        try joined.append(c.name);
                        try given.append(c.name);
                    },
                    .star => all = true,
                    .star_except => |names| {
                        for (names) |n| if (!try self.namedBy(try ast.QualName.one(self.arena, n), joined.items)) return .places;
                        all = true;
                    },
                    else => return .places,
                };
                if (!all) return .names;
            },
            .explode => |x| {
                if (x.rel.len == 0 and !try self.namedBy(try ast.QualName.one(self.arena, x.field), joined.items)) return .places;
                try joined.append(x.as_name orelse x.field);
            },
            .window => |wd| {
                for (wd.partition_by) |q| if (!try self.namedBy(q, joined.items)) return .places;
                for (wd.order_by) |k| if (!try self.namedBy(k.field, joined.items)) return .places;
                for (wd.funcs) |f| {
                    if (f.arg) |q| if (!try self.namedBy(q, joined.items)) return .places;
                    if (f.default) |e| if (!try self.named(e, joined.items)) return .places;
                    try joined.append(f.out);
                }
            },
            .aggregate => |ag| {
                if (ag.by_rest != null) return .places;
                for (ag.by) |q| if (!try self.namedBy(q, joined.items)) return .places;
                for (ag.aggs) |a| if (a.arg) |e| if (!try self.named(e, joined.items)) return .places;
                return .names;
            },
            else => return .places,
        };
        return .places;
    }

    fn named(self: Moved, e: *const ast.Expr, joined: []const []const u8) !bool {
        var refs = std.array_list.Managed(ast.QualName).init(self.arena);
        try ast.fieldsOf(e, &refs);
        try ast.searchFields(self.arena, e, &refs);
        for (refs.items) |q| if (!try self.namedBy(q, joined)) return false;
        return true;
    }

    /// Whether `q` names the same column however the relations stand: one written with
    /// its table, one a single relation has, one of `joined`, the columns of joins after
    /// them, or one the parser made (`__...`).
    fn namedBy(self: Moved, q: ast.QualName, joined: []const []const u8) !bool {
        if (q.dollar or q.parts.len > 1 or std.mem.startsWith(u8, q.last(), "__")) return true;
        if (try ownerOf(self.arena, q, self.flat, self.bindings, self.tables) != null) return true;
        var head = std.array_list.Managed([]const u8).init(self.arena);
        _ = (try self.headNames(&head)) orelse return false;
        if (ast.nameIn(head.items, q.last())) return true;
        if (!ast.nameIn(joined, q.last())) return false;
        for (self.region) |st| {
            const names = (try bindingNames(self.arena, self.bindings, st.node.join.binding, self.tables)) orelse return false;
            if (ast.nameIn(names, q.last())) return false;
        }
        return true;
    }

    /// The columns the joins check their left input for (`Join.own_cols`) that relation 0
    /// has, for the first join to check in any order; null when one is in no relation
    /// ahead of the join that asks, which the join has to refuse as it stands.
    fn ownOfHead(self: Moved) !?[]const ast.QualName {
        var out = std.array_list.Managed(ast.QualName).init(self.arena);
        var ahead = std.array_list.Managed([]const u8).init(self.arena);
        _ = (try self.headNames(&ahead)) orelse return null;
        const head = ahead.items.len;
        for (self.region) |st| {
            const j = st.node.join;
            for (j.own_cols) |q| {
                if (!ast.nameIn(ahead.items, q.last())) return null;
                if (ast.nameIn(ahead.items[0..head], q.last())) try out.append(q);
            }
            try ahead.appendSlice((try bindingNames(self.arena, self.bindings, j.binding, self.tables)) orelse return null);
        }
        return try out.toOwnedSlice();
    }

    /// The names of relation 0's columns, those of the joins ahead of the comma's among
    /// them, and whether one of these is not its table's, for a clash; null when they are
    /// not known.
    fn headNames(self: Moved, out: *std.array_list.Managed([]const u8)) !?bool {
        var k = self.b;
        while (k > 0 and (self.flat[k - 1].node == .filter or self.flat[k - 1].node == .join)) k -= 1;
        if (!try stageNames(self.bindings, self.flat[0..k], out, 0, self.tables)) return null;
        var clash = false;
        for (self.flat[k..self.b]) |st| if (st.node == .join) {
            const j = st.node.join;
            if (j.kind == .semi or j.kind == .anti) continue;
            clash = try addJoined(self.arena, out, (try bindingNames(self.arena, self.bindings, j.binding, self.tables)) orelse return null) or clash;
        };
        return clash;
    }

    /// `names`, a join's right side's, added to `out` as the join calls them
    /// (`analyze/schema.zig` `joinPlan`): one taken already with `_r`, `_r2`, ... after it.
    /// Whether one was.
    fn addJoined(arena: std.mem.Allocator, out: *std.array_list.Managed([]const u8), names: []const []const u8) !bool {
        var clash = false;
        for (names) |name| {
            var nm = name;
            var n: usize = 0;
            while (ast.nameIn(out.items, nm)) : (n += 1) {
                nm = if (n == 0) try msgfmt.allocPrint(arena, "{s}_r", .{name}) else try msgfmt.allocPrint(arena, "{s}_r{d}", .{ name, n + 1 });
            }
            clash = clash or n > 0;
            try out.append(nm);
        }
        return clash;
    }

    /// The select that gives the columns their places and names of the FROM as written
    /// once its relations stand in `order`; null when a relation's columns are not known.
    /// By name where no two relations share one, so what reads none of them reads none
    /// of the files' either; else a relation's together (`t.*`).
    fn asWritten(self: Moved, order: []const usize) !?[]const []const ast.SelectItem {
        const a = self.arena;
        const n = self.region.len;
        const cols = try a.alloc([]const []const u8, n + 1);
        var head = std.array_list.Managed([]const u8).init(a);
        var clash = (try self.headNames(&head)) orelse return null;
        cols[0] = head.items;
        for (self.region, cols[1..]) |st, *c| c.* = (try bindingNames(a, self.bindings, st.node.join.binding, self.tables)) orelse return null;
        const at = try a.alloc(usize, n + 1);
        const was = try a.alloc(usize, n + 1);
        var now = std.array_list.Managed([]const u8).init(a);
        var written = std.array_list.Managed([]const u8).init(a);
        try now.appendSlice(cols[0]);
        try written.appendSlice(cols[0]);
        for (order) |r| {
            at[r] = now.items.len;
            clash = try addJoined(a, &now, cols[r]) or clash;
        }
        for (1..n + 1) |r| {
            was[r] = written.items.len;
            _ = try addJoined(a, &written, cols[r]);
        }
        var items = std.array_list.Managed(ast.SelectItem).init(a);
        const rights = try a.alloc([]const u8, n);
        for (self.region, rights) |st, *r| r.* = sideName(st.node.join);
        if (clash) {
            try items.append(.{ .star_of = .{ .rights = rights, .marks = true } });
            for (1..n + 1, rights) |r, rel| {
                var renames = std.array_list.Managed(ast.SelectItem.Rename).init(a);
                for (now.items[at[r]..][0..cols[r].len], written.items[was[r]..][0..cols[r].len]) |x, w| {
                    if (!std.mem.eql(u8, x, w)) try renames.append(.{ .from = x, .to = w });
                }
                try items.append(.{ .star_of = .{ .rel = rel, .rights = rights, .copies = renames.items, .marks = true } });
            }
        } else {
            for (cols[0]) |c| try items.append(.{ .field = try ast.QualName.one(a, c) });
            for (cols[1..], rights) |cs, rel| for (cs) |c| {
                try items.append(.{ .field = .{ .parts = try a.dupe([]const u8, &.{ rel, c }) } });
            };
        }
        const out = try a.alloc([]const ast.SelectItem, 1);
        out[0] = items.items;
        return out;
    }
};

/// What a join's right side is called by where its columns are read: its alias alone when
/// it has one, as the name it hides may be another table's alias.
fn sideName(j: ast.Join) []const u8 {
    return if (j.alias.len > 0) j.alias else j.binding;
}

/// A join a comma FROM made: a CROSS JOIN, or one whose keys only its WHERE gave.
fn commaJoin(j: ast.Join) bool {
    if (j.left_keys.len > 0 or j.residual != null or j.asof != null or j.null_aware) return false;
    if (j.kind == .cross) return j.deferred.len == 0;
    if (j.kind != .inner or j.deferred.len == 0) return false;
    for (j.deferred) |d| if (d.where == null) return false;
    return true;
}

/// `c`'s conjuncts, an OR's terms every branch shares taken out ahead of what is
/// left of it: `(a = b AND x) OR (a = b AND y)` is `a = b AND (x OR y)`, in SQL's
/// three values too, and an OR one of whose branches is only shared terms is gone.
fn factorOr(arena: std.mem.Allocator, c: *ast.Expr, out: *std.array_list.Managed(*ast.Expr)) !void {
    if (c.* != .binary or c.binary.op != .@"or") return out.append(c);
    var branches = std.array_list.Managed(*ast.Expr).init(arena);
    try splitOr(c, &branches);
    var first = std.array_list.Managed(*ast.Expr).init(arena);
    try ast.splitAnd(*ast.Expr, branches.items[0], &first);
    var common = std.array_list.Managed(*ast.Expr).init(arena);
    for (first.items) |t| {
        for (branches.items[1..]) |br| {
            if (!try holdsConjunct(arena, br, t)) break;
        } else try common.append(t);
    }
    if (common.items.len == 0) return out.append(c);
    var rest: ?*ast.Expr = null;
    for (branches.items) |br| {
        var terms = std.array_list.Managed(*ast.Expr).init(arena);
        try ast.splitAnd(*ast.Expr, br, &terms);
        var keep: ?*ast.Expr = null;
        for (terms.items) |t| {
            const shared = for (common.items) |x| {
                if (try holdsConjunct(arena, x, t)) break true;
            } else false;
            if (!shared) keep = try andWith(arena, keep, t);
        }
        const k = keep orelse {
            rest = null;
            break;
        };
        rest = if (rest) |r| try mkExpr(arena, .{ .binary = .{ .op = .@"or", .l = r, .r = k } }) else k;
    }
    try out.appendSlice(common.items);
    if (rest) |r| try out.append(r);
}

/// A WHERE equality as one join's key: the join, its value of the left side as written
/// and of the right side, its own alias taken off.
const Keyed = struct { at: usize, left: *ast.Expr, right: *ast.Expr };

/// The join `c`, an `=` of two columns each bare or written with a relation's name,
/// keys: the later of the two relations owning them, when that is a CROSS JOIN or an
/// inner one with no key but those a WHERE gave it (its ON then a condition beside
/// the key, as SQL reads an inner join's ON and the WHERE alike), among the joins
/// and filters ending `stages`.
fn keyedAt(
    arena: std.mem.Allocator,
    c: *ast.Expr,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?Keyed {
    if (c.* != .binary or c.binary.op != .eq) return null;
    const l = columnRef(c.binary.l) orelse return null;
    const r = columnRef(c.binary.r) orelse return null;
    if (l.parts.len == 1 and r.parts.len == 1) {} else if (l.parts.len == 2 and r.parts.len == 2) return null;
    const lo = (try ownerOf(arena, l, stages, bindings, tables)) orelse return null;
    const ro = (try ownerOf(arena, r, stages, bindings, tables)) orelse return null;
    if (lo == ro) return null;
    const at = @max(lo, ro) - 1;
    const j = stages[at].node.join;
    if (j.kind != .cross and j.kind != .inner or j.left_keys.len > 0 or j.asof != null or j.null_aware) return null;
    for (j.deferred) |d| if (d.where == null) return null;
    for (stages[at + 1 ..]) |st| switch (st.node) {
        .join => |later| if (later.kind == .right or later.kind == .full) return null,
        .filter => {},
        else => return null,
    };
    const r_right = ro > lo;
    const right_e = if (r_right) c.binary.r else c.binary.l;
    const right_q = if (r_right) r else l;
    return .{
        .at = at,
        .left = if (r_right) c.binary.l else c.binary.r,
        .right = if (right_q.parts.len == 2) try unqualify(arena, right_e, right_q.parts[0]) else right_e,
    };
}

fn columnRef(e: *const ast.Expr) ?ast.QualName {
    if (e.* != .field or e.field.dollar or e.field.parts.len == 0 or e.field.parts.len > 2) return null;
    return e.field;
}

/// Whether one of the relations ending `stages` has a column called `name` itself, not
/// one a join would rename so.
fn provides(arena: std.mem.Allocator, name: []const u8, stages: []const ast.Stage, bindings: *const std.StringHashMap(ast.Pipeline), tables: ?*Tables) !bool {
    var b = stages.len;
    while (b > 0 and (stages[b - 1].node == .filter or stages[b - 1].node == .join)) b -= 1;
    var names = std.array_list.Managed([]const u8).init(arena);
    if (try stageNames(bindings, stages[0..b], &names, 0, tables) and ast.nameIn(names.items, name)) return true;
    for (stages[b..]) |st| if (st.node == .join and st.node.join.kind != .semi and st.node.join.kind != .anti) {
        if (ast.nameIn((try bindingNames(arena, bindings, st.node.join.binding, tables)) orelse continue, name)) return true;
    };
    return false;
}

/// The columns `e` names, those of its `search` calls' lists among them, and as `t.*` a
/// table one of them searches whole.
fn namesIn(arena: std.mem.Allocator, e: *const ast.Expr, out: *std.array_list.Managed(ast.QualName)) !void {
    try ast.fieldsOf(e, out);
    try ast.searchFields(arena, e, out);
    try ast.searchTables(arena, e, out);
}

/// Which of the relations ending `stages` alone has the column `q`: 0 for the input
/// ahead of the trailing joins and filters, `k + 1` for the join at `k`; null when a
/// relation's names are not known, or none or several have it. A column written
/// with a join's alias is that join's, the last so called (an inlined query may have had
/// one of the name for itself); with any other name, or written with the FROM
/// table's (`Join.own_cols`, the name taken off), the input's if it has it.
fn ownerOf(
    arena: std.mem.Allocator,
    q: ast.QualName,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?usize {
    var b = stages.len;
    while (b > 0 and (stages[b - 1].node == .filter or stages[b - 1].node == .join)) b -= 1;
    if (b == 0) return null;
    var head = std.array_list.Managed([]const u8).init(arena);
    if (!try stageNames(bindings, stages[0..b], &head, 0, tables)) return null;
    const name = q.last();
    const one = [_][]const u8{name};
    if (q.parts.len == 2) {
        var k = stages.len;
        while (k > b) {
            k -= 1;
            if (stages[k].node != .join) continue;
            const j = stages[k].node.join;
            if (!std.mem.eql(u8, sideName(j), q.parts[0])) continue;
            if (j.kind != .cross and j.kind != .inner) return null;
            const side = (try bindingNames(arena, bindings, j.binding, tables)) orelse return null;
            return if (ast.nameIn(side, name)) k + 1 else null;
        }
        return if (ast.nameIn(head.items, name)) 0 else null;
    }
    if (q.sides.len == 0 and ast.nameIn(head.items, name)) for (stages[b..]) |st| if (st.node == .join) {
        for (st.node.join.own_cols) |o| if (std.mem.eql(u8, o.last(), name)) return 0;
    };
    var owner: ?usize = if (anyRightName(&one, head.items)) 0 else null;
    for (stages[b..], b..) |st, k| {
        if (st.node != .join) continue;
        const jk = st.node.join.kind;
        if (jk == .semi or jk == .anti) continue;
        const side = (try bindingNames(arena, bindings, st.node.join.binding, tables)) orelse {
            return null;
        };
        if (!anyRightName(&one, side)) continue;
        if (owner != null or jk != .cross and jk != .inner) return null;
        owner = k + 1;
    }
    return owner;
}

pub fn pushIntoJoinSides(
    arena: std.mem.Allocator,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?[]const ast.Stage {
    var list = std.array_list.Managed(ast.Stage).init(arena);
    try list.appendSlice(stages);
    var changed = false;
    var i: usize = 1;
    while (i < list.items.len) {
        if (list.items[i].node != .filter) {
            i += 1;
            continue;
        }
        var parts = std.array_list.Managed(*ast.Expr).init(arena);
        try ast.splitAnd(*ast.Expr, list.items[i].node.filter, &parts);
        var stay: ?*ast.Expr = null;
        var moved = false;
        for (parts.items) |c| {
            const found = if (ast.hasSearch(c) or mayRaise(c)) null else try sideFor(arena, c, list.items[0..i], bindings, tables);
            const side = found orelse {
                stay = try andWith(arena, stay, c);
                if (!ast.hasSearch(c) and !mayRaise(c) and try impliedBySides(arena, c, list.items, i, bindings, tables)) changed = true;
                continue;
            };
            var j = list.items[side.at].node.join;
            const own = if (side.alias) |a| try unqualify(arena, c, a) else c;
            j.right_filter = try andWith(arena, j.right_filter, own);
            list.items[side.at].node = .{ .join = j };
            moved = true;
        }
        if (!moved) {
            i += 1;
            continue;
        }
        changed = true;
        if (stay) |rest| {
            list.items[i].node = .{ .filter = rest };
            i += 1;
        } else _ = list.orderedRemove(i);
    }
    if (!changed) return null;
    return try list.toOwnedSlice();
}

/// For an OR whose every branch holds conditions on one joined side alone (TPC-H
/// Q7's `(n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR (n1.n_name = 'GERMANY'
/// AND n2.n_name = 'FRANCE')`), each such side's branches ORed together, a condition
/// the OR implies, added to that join's right filter (`n1`: FRANCE or GERMANY), the
/// OR itself kept where it is. False when no side got one it lacked.
fn impliedBySides(
    arena: std.mem.Allocator,
    c: *ast.Expr,
    list: []ast.Stage,
    at: usize,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !bool {
    if (c.* != .binary or c.binary.op != .@"or") return false;
    var branches = std.array_list.Managed(*ast.Expr).init(arena);
    try splitOr(c, &branches);
    if (branches.items.len > 16) return false;
    var per = std.AutoArrayHashMap(usize, std.array_list.Managed(?*ast.Expr)).init(arena);
    for (branches.items, 0..) |br, bi| {
        var conj = std.array_list.Managed(*ast.Expr).init(arena);
        try ast.splitAnd(*ast.Expr, br, &conj);
        for (conj.items) |x| {
            const side = (try sideFor(arena, x, list[0..at], bindings, tables)) orelse continue;
            const own = if (side.alias) |a| try unqualify(arena, x, a) else x;
            const g = try per.getOrPut(side.at);
            if (!g.found_existing) {
                g.value_ptr.* = std.array_list.Managed(?*ast.Expr).init(arena);
                try g.value_ptr.appendNTimes(null, branches.items.len);
            }
            g.value_ptr.items[bi] = try andWith(arena, g.value_ptr.items[bi], own);
        }
    }
    var added = false;
    var it = per.iterator();
    next: while (it.next()) |kv| {
        var any: ?*ast.Expr = null;
        for (kv.value_ptr.items) |b| {
            const x = b orelse continue :next;
            any = if (any) |l| try mkExpr(arena, .{ .binary = .{ .op = .@"or", .l = l, .r = x } }) else x;
        }
        const implied = any orelse continue;
        var j = list[kv.key_ptr.*].node.join;
        if (j.right_filter) |rf| if (try holdsConjunct(arena, rf, implied)) continue;
        j.right_filter = try andWith(arena, j.right_filter, implied);
        list[kv.key_ptr.*].node = .{ .join = j };
        added = true;
    }
    return added;
}

fn splitOr(e: *ast.Expr, out: *std.array_list.Managed(*ast.Expr)) !void {
    if (e.* == .binary and e.binary.op == .@"or") {
        try splitOr(e.binary.l, out);
        return splitOr(e.binary.r, out);
    }
    try out.append(e);
}

/// Whether `of` has a conjunct written as `e` is.
fn holdsConjunct(arena: std.mem.Allocator, of: *ast.Expr, e: *ast.Expr) !bool {
    const want = try exprText(arena, e);
    var conj = std.array_list.Managed(*ast.Expr).init(arena);
    try ast.splitAnd(*ast.Expr, of, &conj);
    for (conj.items) |x| if (std.mem.eql(u8, try exprText(arena, x), want)) return true;
    return false;
}

fn exprText(arena: std.mem.Allocator, e: *const ast.Expr) ![]const u8 {
    var aw = std.Io.Writer.Allocating.init(arena);
    print.expr(&aw.writer, e) catch return error.OutOfMemory;
    return aw.written();
}

const Side = struct { at: usize, alias: ?[]const u8 };

/// The join among the last of `stages`, past filters and joins that let a filter
/// through, whose right side conjunct `c` names alone: by that side's alias, or by
/// bare names only that side has (`bareOwner`). Null when that join null-extends it.
fn sideFor(
    arena: std.mem.Allocator,
    c: *const ast.Expr,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?Side {
    const alias = try rightAliasOf(arena, c);
    const owner = if (alias == null) try bareOwner(arena, c, stages, bindings, tables) else null;
    if (alias == null and owner == null) return null;
    var k = stages.len;
    while (k > 0) {
        k -= 1;
        switch (stages[k].node) {
            .filter => {},
            .join => |j| {
                const hit = if (alias) |a| std.mem.eql(u8, sideName(j), a) else k == owner.?;
                if (hit) {
                    if (j.kind != .inner and j.kind != .cross and j.kind != .right) return null;
                    return .{ .at = k, .alias = alias };
                }
                if (!hoistableKind(j.kind)) return null;
            },
            else => return null,
        }
    }
    return null;
}

/// The join, among the joins and filters that end `stages`, whose right side alone
/// has every name `c` names, all of them bare: the input ahead of those joins and
/// every other side they join have known names, and none of them has one of these
/// (or one a join renames it apart to, `_r`), so each can only be that side's.
fn bareOwner(
    arena: std.mem.Allocator,
    c: *const ast.Expr,
    stages: []const ast.Stage,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
) !?usize {
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(c, &refs);
    var names = std.array_list.Managed([]const u8).init(arena);
    for (refs.items) |q| {
        if (q.dollar) continue;
        if (q.parts.len != 1) return null;
        try names.append(q.parts[0]);
    }
    if (names.items.len == 0) return null;
    var b = stages.len;
    while (b > 0 and (stages[b - 1].node == .filter or stages[b - 1].node == .join)) b -= 1;
    if (b == 0) return null;
    var owner: ?usize = null;
    for (stages[b..], b..) |st, k| {
        if (st.node != .join or st.node.join.kind == .semi or st.node.join.kind == .anti) continue;
        const side = (try bindingNames(arena, bindings, st.node.join.binding, tables)) orelse return null;
        for (names.items) |n| {
            if (!ast.nameIn(side, n)) break;
        } else {
            if (owner != null) return null;
            owner = k;
            continue;
        }
        if (anyRightName(names.items, side)) return null;
    }
    const at = owner orelse return null;
    var head = std.array_list.Managed([]const u8).init(arena);
    if (!try stageNames(bindings, stages[0..b], &head, 0, tables)) return null;
    return if (anyRightName(names.items, head.items)) null else at;
}

fn anyRightName(names: []const []const u8, of: []const []const u8) bool {
    for (names) |n| if (isRightName(n, of)) return true;
    return false;
}

fn rightAliasOf(arena: std.mem.Allocator, e: *const ast.Expr) !?[]const u8 {
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &refs);
    var alias: ?[]const u8 = null;
    for (refs.items) |q| {
        if (q.dollar) continue;
        if (q.parts.len != 2) return null;
        if (alias) |a| {
            if (!std.mem.eql(u8, a, q.parts[0])) return null;
        } else alias = q.parts[0];
    }
    return alias;
}

const Unqualify = struct { arena: std.mem.Allocator, alias: []const u8 };

fn unqualifyRecur(cx: Unqualify, e: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
    if (e.* == .field) {
        const q = e.field;
        if (!q.dollar and q.parts.len == 2 and std.mem.eql(u8, q.parts[0], cx.alias))
            return mkExpr(cx.arena, .{ .field = try qual(cx.arena, q.parts[1..]) });
        return @constCast(e);
    }
    return ast.rebuildExpr(cx.arena, e, cx, unqualifyRecur);
}

fn unqualify(arena: std.mem.Allocator, e: *ast.Expr, alias: []const u8) !*ast.Expr {
    return unqualifyRecur(.{ .arena = arena, .alias = alias }, e);
}

pub fn hoistThroughSelects(arena: std.mem.Allocator, stages: []const ast.Stage) !?[]const ast.Stage {
    if (stages.len < 3) return null;
    var list = std.array_list.Managed(ast.Stage).init(arena);
    try list.appendSlice(stages);
    var changed = false;
    var rounds: usize = 0;
    while (rounds < list.items.len) : (rounds += 1) {
        var moved_this_round = false;
        var i: usize = 1;
        while (i < list.items.len) : (i += 1) {
            if (list.items[i].node != .filter or list.items[i - 1].node != .select) continue;
            const f = list.items[i];
            const items = list.items[i - 1].node.select;
            var parts = std.array_list.Managed(*ast.Expr).init(arena);
            try ast.splitAnd(*ast.Expr, f.node.filter, &parts);
            var below: ?*ast.Expr = null;
            var above: ?*ast.Expr = null;
            for (parts.items) |c| {
                if (ast.hasSearch(c)) {
                    above = try andWith(arena, above, c);
                } else if (try filterBelowSelect(arena, c, items)) |m| {
                    below = try andWith(arena, below, m);
                } else above = try andWith(arena, above, c);
            }
            const moved = below orelse continue;
            const sel = list.items[i - 1];
            list.items[i - 1] = .{ .node = .{ .filter = moved }, .hints = f.hints, .pos = f.pos };
            list.items[i] = sel;
            if (above) |rest| try list.insert(i + 1, .{ .node = .{ .filter = rest }, .hints = f.hints, .pos = f.pos });
            moved_this_round = true;
            changed = true;
        }
        if (!moved_this_round) break;
    }
    if (!changed) return null;
    return try list.toOwnedSlice();
}

fn andWith(arena: std.mem.Allocator, acc: ?*ast.Expr, e: *ast.Expr) !*ast.Expr {
    const l = acc orelse return e;
    return mkExpr(arena, .{ .binary = .{ .op = .@"and", .l = l, .r = e } });
}

/// `ast.projectedFrom`, the one trace of a name through a SELECT that pushdown keeps.
pub const projectedFrom = ast.projectedFrom;

const ColSwap = struct {
    arena: std.mem.Allocator,
    map: *const std.StringHashMap(ast.QualName),
};

fn swapColsRecur(cx: ColSwap, e: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
    if (e.* == .field) {
        if (!e.field.dollar and e.field.parts.len == 1)
            if (cx.map.get(e.field.parts[0])) |src| return mkExpr(cx.arena, .{ .field = src });
        return @constCast(e);
    }
    return ast.rebuildExpr(cx.arena, e, cx, swapColsRecur);
}

fn filterBelowSelect(arena: std.mem.Allocator, pred: *const ast.Expr, items: []const ast.SelectItem) !?*ast.Expr {
    for (items) |it| switch (it) {
        .field => |q| if (std.mem.indexOf(u8, q.last(), "${") != null) return null,
        .computed => |c| if (std.mem.indexOf(u8, c.name, "${") != null) return null,
        .star_except => |names| for (names) |n| {
            if (std.mem.indexOf(u8, n, "${") != null) return null;
        },
        else => {},
    };
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(pred, &refs);
    var map = std.StringHashMap(ast.QualName).init(arena);
    for (refs.items) |q| {
        if (q.dollar) continue;
        if (q.parts.len != 1 or std.mem.indexOf(u8, q.parts[0], "${") != null) return null;
        const src = (try projectedFrom(arena, items, q.parts[0])) orelse return null;
        try map.put(q.parts[0], src);
    }
    return try swapColsRecur(.{ .arena = arena, .map = &map }, pred);
}

test "hoist: a filter on a renamed column moves below the projection, in the source's names" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const items = [_]ast.SelectItem{
        .{ .computed = .{ .name = "num", .expr = try fld(a, "C5_NUM") } },
        .{ .computed = .{ .name = "dbl", .expr = try bin(a, .mul, try fld(a, "C5_VALOR"), try intLit(a, 2)) } },
    };
    const pred = try bin(a, .@"and", try bin(a, .gt, try fld(a, "dbl"), try intLit(a, 10)), try bin(a, .gt, try fld(a, "num"), try intLit(a, 5)));
    const stages = [_]ast.Stage{ readStage(), projStage(&items), filterStage(pred), writeStage() };

    const out = (try hoistThroughSelects(a, &stages)).?;
    try std.testing.expectEqual(@as(usize, 5), out.len);
    try std.testing.expect(out[1].node == .filter and out[2].node == .select and out[3].node == .filter);
    const where = (try serialWhere(a, .postgres, out[0 .. out.len - 1])).?;
    try std.testing.expectEqualStrings("(\"C5_NUM\" > 5)", where);
    try std.testing.expectEqualStrings("dbl", out[3].node.filter.binary.l.field.parts[0]);
}

test "hoist: a projection keeps a filter it computes, or names per row, and a qualifier it passes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const computed = [_]ast.SelectItem{.{ .computed = .{ .name = "y", .expr = try bin(a, .add, try fld(a, "x"), try intLit(a, 1)) } }};
    const s1 = [_]ast.Stage{ readStage(), projStage(&computed), filterStage(try bin(a, .eq, try fld(a, "y"), try intLit(a, 1))), writeStage() };
    try std.testing.expect((try hoistThroughSelects(a, &s1)) == null);
    const s2 = [_]ast.Stage{ readStage(), projStage(&computed), filterStage(try bin(a, .@"or", try bin(a, .eq, try fld(a, "y"), try intLit(a, 1)), try bin(a, .eq, try fld(a, "x"), try intLit(a, 2)))), writeStage() };
    try std.testing.expect((try hoistThroughSelects(a, &s2)) == null);
    const dynamic = [_]ast.SelectItem{.{ .field = try qual(a, &.{"${col}"}) }};
    const s3 = [_]ast.Stage{ readStage(), projStage(&dynamic), filterStage(try bin(a, .eq, try fld(a, "k"), try intLit(a, 1))), writeStage() };
    try std.testing.expect((try hoistThroughSelects(a, &s3)) == null);
    const qualified = [_]ast.SelectItem{.{ .computed = .{ .name = "bx", .expr = try mkExpr(a, .{ .field = try qual(a, &.{ "b", "x" }) }) } }};
    const s4 = [_]ast.Stage{ readStage(), projStage(&qualified), filterStage(try bin(a, .eq, try fld(a, "bx"), try intLit(a, 1))), writeStage() };
    const out = (try hoistThroughSelects(a, &s4)).?;
    try std.testing.expectEqual(@as(usize, 2), out[1].node.filter.binary.l.field.parts.len);
    const star = [_]ast.SelectItem{ .star, .{ .computed = .{ .name = "y", .expr = try bin(a, .add, try fld(a, "x"), try intLit(a, 1)) } } };
    const s5 = [_]ast.Stage{ readStage(), projStage(&star), filterStage(try bin(a, .eq, try fld(a, "k"), try intLit(a, 1))), writeStage() };
    try std.testing.expect((try hoistThroughSelects(a, &s5)).?[1].node == .filter);
}

test "push: a filter on an inner join's right side by its alias becomes the join's, in the right side's names" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const no_binds = std.StringHashMap(ast.Pipeline).init(a);
    const stages = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .@"and", try bin(a, .gt, try qfld(a, &.{ "r", "v" }), try intLit(a, 0)), try bin(a, .gt, try fld(a, "x"), try intLit(a, 1)))), writeStage() };
    const out = (try pushIntoJoinSides(a, &stages, &no_binds, null)).?;
    const rf = out[1].node.join.right_filter.?;
    try std.testing.expectEqual(@as(usize, 1), rf.binary.l.field.parts.len);
    try std.testing.expectEqualStrings("v", rf.binary.l.field.parts[0]);
    try std.testing.expectEqualStrings("x", out[2].node.filter.binary.l.field.parts[0]);
    const whole = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .gt, try qfld(a, &.{ "r", "v" }), try intLit(a, 0))), writeStage() };
    try std.testing.expectEqual(@as(usize, 3), (try pushIntoJoinSides(a, &whole, &no_binds, null)).?.len);
    const two = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), try joinStage(a, .inner, "s", "k", "sk"), filterStage(try bin(a, .gt, try qfld(a, &.{ "r", "v" }), try intLit(a, 0))), writeStage() };
    const o2 = (try pushIntoJoinSides(a, &two, &no_binds, null)).?;
    try std.testing.expect(o2[1].node.join.right_filter != null and o2[2].node.join.right_filter == null);
}

test "push: a filter stays after a LEFT or FULL join, across sides, on a bare name, or past a RIGHT join" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const no_binds = std.StringHashMap(ast.Pipeline).init(a);
    const rv = try bin(a, .gt, try qfld(a, &.{ "r", "v" }), try intLit(a, 0));
    for ([_]ast.JoinKind{ .left, .full }) |kind| {
        const st = [_]ast.Stage{ readStage(), try joinStage(a, kind, "r", "k", "rk"), filterStage(rv), writeStage() };
        try std.testing.expect((try pushIntoJoinSides(a, &st, &no_binds, null)) == null);
    }
    const across = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .@"or", rv, try bin(a, .eq, try fld(a, "x"), try intLit(a, 1)))), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &across, &no_binds, null)) == null);
    const bare = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .gt, try fld(a, "v"), try intLit(a, 0))), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &bare, &no_binds, null)) == null);
    for ([_]ast.JoinKind{ .right, .full }) |kind| {
        const past = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), try joinStage(a, kind, "s", "k", "sk"), filterStage(rv), writeStage() };
        try std.testing.expect((try pushIntoJoinSides(a, &past, &no_binds, null)) == null);
    }
}

test "push: a filter on a RIGHT join's preserved side goes into it, and past a LEFT, semi or anti join" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const no_binds = std.StringHashMap(ast.Pipeline).init(a);
    const rv = try bin(a, .gt, try qfld(a, &.{ "r", "v" }), try intLit(a, 0));
    const right = [_]ast.Stage{ readStage(), try joinStage(a, .right, "r", "k", "rk"), filterStage(rv), writeStage() };
    const o1 = (try pushIntoJoinSides(a, &right, &no_binds, null)).?;
    try std.testing.expectEqual(@as(usize, 3), o1.len);
    try std.testing.expectEqualStrings("v", o1[1].node.join.right_filter.?.binary.l.field.parts[0]);
    for ([_]ast.JoinKind{ .left, .semi, .anti }) |kind| {
        const past = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), try joinStage(a, kind, "s", "k", "sk"), filterStage(rv), writeStage() };
        const o2 = (try pushIntoJoinSides(a, &past, &no_binds, null)).?;
        try std.testing.expect(o2[1].node.join.right_filter != null and o2[2].node.join.right_filter == null);
    }
}

test "push: a filter of bare names goes into the one joined side that has them, every other input known to lack them" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();
    const fact = try a.alloc(ast.Stage, 2);
    fact[0] = readStage();
    fact[1] = projStage(&.{ .{ .field = try qual(a, &.{"k"}) }, .{ .field = try qual(a, &.{"v"}) } });
    try binds.put("f", .{ .stages = fact, .pos = .{ .line = 0, .col = 0 } });
    const both = try a.alloc(ast.Stage, 2);
    both[0] = readStage();
    both[1] = projStage(&.{ .{ .field = try qual(a, &.{"sk"}) }, .{ .field = try qual(a, &.{"name"}) } });
    try binds.put("s", .{ .stages = both, .pos = .{ .line = 0, .col = 0 } });
    const head: ast.Stage = .{ .node = .{ .ref = "f" }, .pos = .{ .line = 0, .col = 0 } };
    const name = try bin(a, .eq, try fld(a, "name"), try intLit(a, 1));

    const st = [_]ast.Stage{ head, try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .@"and", name, try bin(a, .gt, try fld(a, "v"), try intLit(a, 0)))), writeStage() };
    const out = (try pushIntoJoinSides(a, &st, &binds, null)).?;
    try std.testing.expectEqual(name, out[1].node.join.right_filter.?);
    try std.testing.expectEqualStrings("v", out[2].node.filter.binary.l.field.parts[0]);

    const across = [_]ast.Stage{ head, try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .@"or", name, try bin(a, .gt, try fld(a, "v"), try intLit(a, 0)))), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &across, &binds, null)) == null);
    const two = [_]ast.Stage{ head, try joinStage(a, .inner, "r", "k", "rk"), try joinStage(a, .inner, "s", "k", "sk"), filterStage(name), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &two, &binds, null)) == null);
    const renamed = [_]ast.Stage{ head, try joinStage(a, .inner, "s", "k", "sk"), try joinStage(a, .inner, "r", "k", "rk"), filterStage(try bin(a, .eq, try fld(a, "name_r"), try intLit(a, 1))), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &renamed, &binds, null)) == null);
    const unknown = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(name), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &unknown, &binds, null)) == null);
    for ([_]ast.JoinKind{ .left, .full }) |kind| {
        const outer = [_]ast.Stage{ head, try joinStage(a, kind, "r", "k", "rk"), filterStage(name), writeStage() };
        try std.testing.expect((try pushIntoJoinSides(a, &outer, &binds, null)) == null);
    }
    const semi = [_]ast.Stage{ head, try joinStage(a, .inner, "r", "k", "rk"), try joinStage(a, .semi, "s", "k", "sk"), filterStage(name), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &semi, &binds, null)).?[1].node.join.right_filter != null);
}

test "hoist: a WHERE splits at its ANDs; the left's conjuncts go below the join, the rest stay" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();
    const left = try bin(a, .gt, try fld(a, "v"), try intLit(a, 1));
    const right = try bin(a, .eq, try fld(a, "name"), try intLit(a, 2));
    const across = try bin(a, .@"or", try bin(a, .gt, try fld(a, "w"), try intLit(a, 3)), try bin(a, .eq, try fld(a, "rk"), try intLit(a, 4)));
    const pred = try bin(a, .@"and", try bin(a, .@"and", left, right), across);
    const stages = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(pred), writeStage() };
    const out = (try hoistThroughJoins(a, a, &stages, &binds, null)).?;
    try std.testing.expectEqual(@as(usize, 5), out.len);
    try std.testing.expect(out[1].node == .filter and out[2].node == .join and out[3].node == .filter);
    try std.testing.expectEqual(left, out[1].node.filter);
    try std.testing.expectEqual(right, out[3].node.filter.binary.l);
    try std.testing.expectEqual(across, out[3].node.filter.binary.r);
}

test "hoist: a conjunct that may fail on a row stays above the join, beside one that moves" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();
    const plain = try bin(a, .gt, try fld(a, "v"), try intLit(a, 1));
    const cast = try bin(a, .gt, try mkExpr(a, .{ .cast = .{ .e = try fld(a, "t"), .ty = .{ .kind = .int } } }), try intLit(a, 1));
    const div = try bin(a, .gt, try bin(a, .div, try intLit(a, 10), try fld(a, "v")), try intLit(a, 1));
    const pred = try bin(a, .@"and", try bin(a, .@"and", plain, cast), div);
    const stages = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(pred), writeStage() };
    const out = (try hoistThroughJoins(a, a, &stages, &binds, null)).?;
    try std.testing.expectEqual(plain, out[1].node.filter);
    try std.testing.expectEqual(cast, out[3].node.filter.binary.l);
    try std.testing.expectEqual(div, out[3].node.filter.binary.r);

    const rcast = try bin(a, .gt, try mkExpr(a, .{ .cast = .{ .e = try qfld(a, &.{ "r", "t" }), .ty = .{ .kind = .int } } }), try intLit(a, 1));
    const right = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), filterStage(rcast), writeStage() };
    try std.testing.expect((try pushIntoJoinSides(a, &right, &binds, null)) == null);
    const lit = try bin(a, .gt, try fld(a, "d"), try mkExpr(a, .{ .cast = .{ .e = try mkExpr(a, .{ .str_lit = "2024-01-01" }), .ty = .{ .kind = .date } } }));
    try std.testing.expect(!mayRaise(lit));
}

test "hoist: a call crosses a join only when no value makes it fail" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sqlp = @import("../../lang/sql_parser.zig");
    var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    for ([_][]const u8{ "substr(s, 2, 3) = 'x'", "concat(s, 'a') = 'x'", "left(s, 2) = 'x'", "floor(f) > 1", "sqrt(f) > 1", "power(f, 2) > 1", "nullif(s, 'x') = 'y'" }) |src| {
        errdefer std.debug.print("total: {s}\n", .{src});
        try std.testing.expect(!mayRaise(try sqlp.parseExprStr(a, src, &diag)));
    }
    for ([_][]const u8{ "abs(n) > 1", "mod(n, m) = 0", "repeat(s, n) = 'x'", "s / n > 1" }) |src| {
        errdefer std.debug.print("may raise: {s}\n", .{src});
        try std.testing.expect(mayRaise(try sqlp.parseExprStr(a, src, &diag)));
    }
}

test "hoist: a filter after a semi or anti join moves below it, whatever the right side's names" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    for ([_]ast.JoinKind{ .semi, .anti }) |kind| {
        const stages = [_]ast.Stage{ readStage(), try joinStage(a, kind, "unknown", "k", "rk"), try eqFilter(a, &.{"rk"}, 1), writeStage() };
        const out = (try hoistThroughJoins(a, a, &stages, &binds, null)).?;
        try std.testing.expect(out[1].node == .filter and out[2].node == .join);
    }
    const inner = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "unknown", "k", "rk"), try eqFilter(a, &.{"v"}, 1), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &inner, &binds, null)) == null);
}

test "hoist: a name written with the FROM table's alias goes below though the right side has it, or the table's names are unknown offline; a bare one stays" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "fact.csv", .data = "k,name\n1,x\n" });
    const fact: ast.Stage = .{ .node = .{ .read = .{ .connector = "csv", .form = .{ .path = try tmp.dir.realpathAlloc(a, "fact.csv") } } }, .pos = .{ .line = 0, .col = 0 } };
    var j = try joinStage(a, .inner, "r", "k", "rk");
    j.node.join.own_cols = &.{ try qual(a, &.{"name"}), try qual(a, &.{"zz"}) };
    const own = [_]ast.Stage{ fact, j, try eqFilter(a, &.{"name"}, 1), writeStage() };
    const out = (try hoistThroughJoins(a, a, &own, &binds, null)).?;
    try std.testing.expect(out[1].node == .filter and out[2].node == .join);

    const lacking = [_]ast.Stage{ fact, j, try eqFilter(a, &.{"zz"}, 1), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &lacking, &binds, null)) == null);
    const unknown = [_]ast.Stage{ readStage(), j, try eqFilter(a, &.{"name"}, 1), writeStage() };
    const below = (try hoistThroughJoins(a, a, &unknown, &binds, null)).?;
    try std.testing.expect(below[1].node == .filter and below[2].node == .join);

    var bare_q = try qual(a, &.{"name"});
    bare_q.sides = &.{"r"};
    const bare_e = try mkExpr(a, .{ .field = bare_q });
    const bare = [_]ast.Stage{ fact, j, filterStage(try bin(a, .eq, bare_e, try intLit(a, 1))), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &bare, &binds, null)) == null);
}

test "hoist: with neither side's names known offline, a conjunct of names written with the FROM table's alias goes below the join, one with a bare name stays" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    const rs = try a.alloc(ast.Stage, 1);
    rs[0] = readStage();
    try binds.put("i", .{ .stages = rs, .pos = .{ .line = 0, .col = 0 } });
    var j = try joinStage(a, .inner, "i", "id", "pedido_id");
    j.node.join.alias = "i";
    j.node.join.own_cols = &.{try qual(a, &.{ "p", "criado_em" })};
    var bare_q = try qual(a, &.{"qtd"});
    bare_q.sides = &.{"i"};
    const own_c = try bin(a, .ge, try qfld(a, &.{"criado_em"}), try intLit(a, 5));
    const bare_c = try bin(a, .gt, try mkExpr(a, .{ .field = bare_q }), try intLit(a, 1));
    const stages = [_]ast.Stage{ readStage(), j, filterStage(try bin(a, .@"and", own_c, bare_c)), writeStage() };
    const out = (try hoistThroughJoins(a, a, &stages, &binds, null)).?;
    try std.testing.expectEqual(@as(usize, 5), out.len);
    try std.testing.expect(out[1].node == .filter and out[1].node.filter == own_c);
    try std.testing.expect(out[2].node == .join);
    try std.testing.expect(out[3].node == .filter and out[3].node.filter == bare_c);

    const right = [_]ast.Stage{ readStage(), j, filterStage(try bin(a, .gt, try qfld(a, &.{ "i", "qtd" }), try intLit(a, 1))), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &right, &binds, null)) == null);
}

test "hoist: a projection that only adds a computed join key's hidden column is passed, so a filter written with the FROM table's alias still goes below the join and then below that projection" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    const rs = try a.alloc(ast.Stage, 1);
    rs[0] = readStage();
    try binds.put("pr", .{ .stages = rs, .pos = .{ .line = 0, .col = 0 } });
    var j = try joinStage(a, .inner, "pr", "__jk2", "__jk3");
    j.node.join.alias = "pr";
    j.node.join.own_cols = &.{try qual(a, &.{ "i", "pedido_id" })};
    const key = try a.dupe(ast.SelectItem, &.{ .star, .{ .computed = .{ .name = "__jk2", .expr = try qfld(a, &.{"produto_id"}) } } });
    const own_c = try bin(a, .lt, try qfld(a, &.{"pedido_id"}), try intLit(a, 1000));
    const stages = [_]ast.Stage{ readStage(), .{ .node = .{ .select = key }, .pos = .{ .line = 0, .col = 0 } }, j, filterStage(own_c), writeStage() };
    const out = (try hoistFilters(a, a, &stages, &binds, null)).?;
    try std.testing.expect(out[1].node == .filter);
    try std.testing.expect(out[2].node == .select);
    try std.testing.expect(out[3].node == .join);

    const named = try a.dupe(ast.SelectItem, &.{ .star, .{ .computed = .{ .name = "pedido_id", .expr = try qfld(a, &.{"produto_id"}) } } });
    const shadowing = [_]ast.Stage{ readStage(), .{ .node = .{ .select = named }, .pos = .{ .line = 0, .col = 0 } }, j, filterStage(own_c), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &shadowing, &binds, null)) == null);
}

test "hoist: a right side read from a local file is asked its names" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "dim.csv", .data = "rk,name\n1,x\n" });
    const path = try tmp.dir.realpathAlloc(a, "dim.csv");
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    const rs = try a.alloc(ast.Stage, 1);
    rs[0] = .{ .node = .{ .read = .{ .connector = "csv", .form = .{ .path = path } } }, .pos = .{ .line = 0, .col = 0 } };
    try binds.put("r", .{ .stages = rs, .pos = .{ .line = 0, .col = 0 } });

    const left = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), try eqFilter(a, &.{"v"}, 1), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &left, &binds, null)).?[1].node == .filter);
    const right = [_]ast.Stage{ readStage(), try joinStage(a, .inner, "r", "k", "rk"), try eqFilter(a, &.{"name"}, 1), writeStage() };
    try std.testing.expect((try hoistThroughJoins(a, a, &right, &binds, null)) == null);
}

test "hoist: a probe-only filter moves below an inner join" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();

    const stages = try a.alloc(ast.Stage, 4);
    stages[0] = readStage();
    stages[1] = try joinStage(a, .inner, "r", "k", "rk");
    stages[2] = try eqFilter(a, &.{"v"}, 1);
    stages[3] = writeStage();

    const out = (try hoistThroughJoins(a, a, stages, &binds, null)).?;
    try std.testing.expectEqual(@as(usize, 4), out.len);
    try std.testing.expect(out[1].node == .filter);
    try std.testing.expect(out[2].node == .join);

    const d: Dialect = .postgres;
    const where = (try serialWhere(a, d, out[0 .. out.len - 1])).?;
    try std.testing.expectEqualStrings("(\"v\" = 1)", where);
}

test "hoist: a filter naming a right-side column stays put" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();

    for ([_][]const []const u8{
        &.{"name"},
        &.{ "r", "name" },
        &.{"name_r"},
    }) |parts| {
        const stages = try a.alloc(ast.Stage, 4);
        stages[0] = readStage();
        stages[1] = try joinStage(a, .inner, "r", "k", "rk");
        stages[2] = try eqFilter(a, parts, 1);
        stages[3] = writeStage();
        try std.testing.expect((try hoistThroughJoins(a, a, stages, &binds, null)) == null);
    }
}

test "hoist: refused for the join kinds that null-extend the probe side" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();

    for ([_]ast.JoinKind{ .right, .full }) |kind| {
        const stages = try a.alloc(ast.Stage, 4);
        stages[0] = readStage();
        stages[1] = try joinStage(a, kind, "r", "k", "rk");
        stages[2] = try eqFilter(a, &.{"v"}, 1);
        stages[3] = writeStage();
        try std.testing.expect((try hoistThroughJoins(a, a, stages, &binds, null)) == null);
    }
    for ([_]ast.JoinKind{ .inner, .left, .semi, .anti, .cross }) |kind| {
        const stages = try a.alloc(ast.Stage, 4);
        stages[0] = readStage();
        stages[1] = try joinStage(a, kind, "r", "k", "rk");
        stages[2] = try eqFilter(a, &.{"v"}, 1);
        stages[3] = writeStage();
        try std.testing.expect((try hoistThroughJoins(a, a, stages, &binds, null)) != null);
    }
}

test "hoist: a binding with an open name set is left alone" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    const items = try a.alloc(ast.SelectItem, 1);
    items[0] = .star;
    const bs = try a.alloc(ast.Stage, 2);
    bs[0] = readStage();
    bs[1] = .{ .node = .{ .select = items }, .pos = .{ .line = 0, .col = 0 } };
    try binds.put("r", .{ .stages = bs, .pos = .{ .line = 0, .col = 0 } });

    const stages = try a.alloc(ast.Stage, 4);
    stages[0] = readStage();
    stages[1] = try joinStage(a, .inner, "r", "k", "rk");
    stages[2] = try eqFilter(a, &.{"v"}, 1);
    stages[3] = writeStage();
    try std.testing.expect((try hoistThroughJoins(a, a, stages, &binds, null)) == null);
}

test "derive: a predicate on the join key gains a probe-side twin" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();

    const stages = try a.alloc(ast.Stage, 4);
    stages[0] = readStage();
    stages[1] = try joinStage(a, .inner, "r", "k", "rk");
    stages[2] = try eqFilter(a, &.{ "r", "rk" }, 7);
    stages[3] = writeStage();

    const out = (try hoistThroughJoins(a, a, stages, &binds, null)).?;
    try std.testing.expectEqual(@as(usize, 5), out.len);
    try std.testing.expect(out[1].node == .filter);
    try std.testing.expect(out[2].node == .join);
    try std.testing.expect(out[3].node == .filter);

    const where = (try serialWhere(a, .postgres, out[0..2])).?;
    try std.testing.expectEqualStrings("(\"k\" = 7)", where);
}

test "derive: only for an inner join, and only when every ref is a right-side key written with its name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var binds = try dimBindings(a);
    defer binds.deinit();

    for ([_]ast.JoinKind{ .left, .anti, .semi, .right, .full, .cross }) |kind| {
        const stages = try a.alloc(ast.Stage, 4);
        stages[0] = readStage();
        stages[1] = try joinStage(a, kind, "r", "k", "rk");
        stages[2] = try eqFilter(a, &.{ "r", "rk" }, 7);
        stages[3] = writeStage();
        try std.testing.expect((try hoistThroughJoins(a, a, stages, &binds, null)) == null);
    }

    const stages = try a.alloc(ast.Stage, 4);
    stages[0] = readStage();
    stages[1] = try joinStage(a, .inner, "r", "k", "rk");
    stages[2] = try eqFilter(a, &.{ "r", "name" }, 7);
    stages[3] = writeStage();
    try std.testing.expect((try hoistThroughJoins(a, a, stages, &binds, null)) == null);

    var right = RightNames{ .arena = a, .bindings = &binds, .tables = null, .j = (try joinStage(a, .inner, "r", "k", "rk")).node.join };
    try std.testing.expect((try deriveProbePredicate(a, a, (try eqFilter(a, &.{ "r", "rk" }, 7)).node.filter, &right, stages[0..1])) != null);
    for ([_][]const []const u8{ &.{ "l", "rk" }, &.{"rk"} }) |ref| {
        try std.testing.expect((try deriveProbePredicate(a, a, (try eqFilter(a, ref, 7)).node.filter, &right, stages[0..1])) == null);
    }
}

test "keyCrossJoins: an equality of bare columns over FROM a, b, c keys the CROSS JOIN of the later relation, and a name two relations have stays in the WHERE" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const tu = @import("testing_util.zig");
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    for ([_][]const u8{ "c", "n" }, [_][2][]const u8{ .{ "c_k", "c_n" }, .{ "n_k", "o_v" } }) |name, cols| {
        const st = try a.alloc(ast.Stage, 2);
        st[0] = readStage();
        st[1] = tu.selectStage(a, try a.dupe(ast.SelectItem, &.{ try tu.fieldItem(a, cols[0]), try tu.fieldItem(a, cols[1]) }));
        try binds.put(name, .{ .stages = st, .pos = .{ .line = 0, .col = 0 } });
    }
    var jc = try joinStage(a, .cross, "c", "", "");
    jc.node.join.left_keys = &.{};
    jc.node.join.right_keys = &.{};
    var jn = try joinStage(a, .cross, "n", "", "");
    jn.node.join.left_keys = &.{};
    jn.node.join.right_keys = &.{};
    const oc = try bin(a, .eq, try fld(a, "o_k"), try fld(a, "c_k"));
    const cn = try bin(a, .eq, try fld(a, "n_k"), try fld(a, "c_n"));
    const twice = try bin(a, .eq, try fld(a, "o_v"), try fld(a, "c_k"));
    const where = try bin(a, .@"and", try bin(a, .@"and", oc, cn), twice);
    const head = try a.dupe(ast.SelectItem, &.{ try tu.fieldItem(a, "o_k"), try tu.fieldItem(a, "o_v") });
    const stages = [_]ast.Stage{ readStage(), tu.selectStage(a, head), jc, jn, filterStage(where), writeStage() };
    const out = (try keyCrossJoins(a, &stages, &binds, null)).?;
    try std.testing.expectEqual(ast.JoinKind.inner, out[2].node.join.kind);
    try std.testing.expectEqual(@as(usize, 1), out[2].node.join.deferred.len);
    try std.testing.expect(out[2].node.join.deferred[0].where == oc);
    try std.testing.expectEqual(ast.JoinKind.inner, out[3].node.join.kind);
    try std.testing.expect(out[3].node.join.deferred[0].where == cn);
    try std.testing.expect(out[4].node == .filter and out[4].node.filter == twice);
}

test "keyCrossJoins: an equality every branch of an OR shares, or one side written with the joined table's alias, keys the join too" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const tu = @import("testing_util.zig");
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    const st = try a.alloc(ast.Stage, 2);
    st[0] = readStage();
    st[1] = tu.selectStage(a, try a.dupe(ast.SelectItem, &.{ try tu.fieldItem(a, "c_k"), try tu.fieldItem(a, "c_n") }));
    try binds.put("c", .{ .stages = st, .pos = .{ .line = 0, .col = 0 } });
    var jc = try joinStage(a, .cross, "c", "", "");
    jc.node.join.left_keys = &.{};
    jc.node.join.right_keys = &.{};
    jc.node.join.alias = "c1";
    const head = try a.dupe(ast.SelectItem, &.{ try tu.fieldItem(a, "o_k"), try tu.fieldItem(a, "o_v") });

    const eq = try bin(a, .eq, try fld(a, "o_k"), try fld(a, "c_k"));
    const x = try bin(a, .gt, try fld(a, "o_v"), try intLit(a, 1));
    const y = try bin(a, .lt, try fld(a, "c_n"), try intLit(a, 9));
    const either = try bin(a, .@"or", try bin(a, .@"and", eq, x), try bin(a, .@"and", eq, y));
    const shared = [_]ast.Stage{ readStage(), tu.selectStage(a, head), jc, filterStage(either), writeStage() };
    const out = (try keyCrossJoins(a, &shared, &binds, null)).?;
    try std.testing.expectEqual(@as(usize, 1), out[2].node.join.deferred.len);
    try std.testing.expect(out[3].node == .filter and out[3].node.filter.binary.op == .@"or");

    const mixed = try bin(a, .eq, try fld(a, "o_k"), try qfld(a, &.{ "c1", "c_k" }));
    const qualified = [_]ast.Stage{ readStage(), tu.selectStage(a, head), jc, filterStage(mixed), writeStage() };
    const out2 = (try keyCrossJoins(a, &qualified, &binds, null)).?;
    const d = out2[2].node.join.deferred[0];
    try std.testing.expect(d.b.* == .field and d.b.field.parts.len == 1);
    try std.testing.expect(out2[3].node != .filter);
}

test "keyCrossJoins: a comma join no equality ties to the relations before it moves after the one that ties it, so neither is a cross product" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const tu = @import("testing_util.zig");
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    defer binds.deinit();
    for ([_][]const u8{ "d2", "c" }, [_][2][]const u8{ .{ "d_k", "d_n" }, .{ "c_k", "c_d" } }) |name, cols| {
        const st = try a.alloc(ast.Stage, 2);
        st[0] = readStage();
        st[1] = tu.selectStage(a, try a.dupe(ast.SelectItem, &.{ try tu.fieldItem(a, cols[0]), try tu.fieldItem(a, cols[1]) }));
        try binds.put(name, .{ .stages = st, .pos = .{ .line = 0, .col = 0 } });
    }
    var jd = try joinStage(a, .cross, "d2", "", "");
    jd.node.join.left_keys = &.{};
    jd.node.join.right_keys = &.{};
    var jc = try joinStage(a, .cross, "c", "", "");
    jc.node.join.left_keys = &.{};
    jc.node.join.right_keys = &.{};
    const fc = try bin(a, .eq, try fld(a, "f_c"), try fld(a, "c_k"));
    const cd = try bin(a, .eq, try fld(a, "c_d"), try fld(a, "d_k"));
    const head = try a.dupe(ast.SelectItem, &.{ try tu.fieldItem(a, "f_c"), try tu.fieldItem(a, "f_v") });
    const stages = [_]ast.Stage{ readStage(), tu.selectStage(a, head), jd, jc, filterStage(try bin(a, .@"and", fc, cd)), writeStage() };
    const out = (try keyCrossJoins(a, &stages, &binds, null)).?;
    try std.testing.expectEqualStrings("c", out[2].node.join.binding);
    try std.testing.expectEqualStrings("d2", out[3].node.join.binding);
    try std.testing.expect(out[2].node.join.deferred.len == 1 and out[2].node.join.deferred[0].where == fc);
    try std.testing.expect(out[3].node.join.deferred.len == 1 and out[3].node.join.deferred[0].where == cd);
    try std.testing.expect(out[4].node != .filter);
}

/// The last pipeline of `src`, its filters hoisted, over bindings of its CTEs.
fn hoistedOf(a: std.mem.Allocator, src: []const u8) ![]const ast.Stage {
    const parser = @import("../../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, src, &pd);
    var binds = std.StringHashMap(ast.Pipeline).init(a);
    for (prog.stmts) |st| switch (st) {
        .binding => |b| try binds.put(b.name, b.pipeline),
        .output => |p| return (try hoistFilters(a, a, p.stages, &binds, null)) orelse p.stages,
        else => {},
    };
    unreachable;
}

const shared_ids =
    \\WITH o AS (SELECT id, n FROM 'none.csv'), d AS (SELECT id, k FROM 'none.csv'),
    \\     c AS (SELECT id, o_id, d_id, m FROM 'none.csv')
;

test "a comma list is ordered by its equalities where several tables have a column of the FROM table's key's name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const out = try hoistedOf(a, shared_ids ++ " SELECT count(*) AS n FROM o, d, c WHERE c.o_id = o.id AND c.d_id = d.id;");
    var sides = std.array_list.Managed([]const u8).init(a);
    for (out) |st| if (st.node == .join) {
        try std.testing.expect(st.node.join.kind != .cross);
        try sides.append(st.node.join.alias);
    };
    try std.testing.expectEqualStrings("c", sides.items[0]);
    try std.testing.expectEqualStrings("d", sides.items[1]);
}

test "derive: a left key written without its table that only the joined side has takes no filter to the left" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "n = c.id", "m = c.id" }, [_]usize{ 1, 0 }) |on, want| {
        const q = try std.mem.concat(a, u8, &.{ shared_ids, " SELECT count(*) AS q FROM o JOIN c ON o.id = c.o_id AND ", on, " WHERE c.id = 5;" });
        var ahead: usize = 0;
        for (try hoistedOf(a, q)) |st| {
            if (st.node == .join) break;
            if (st.node == .filter) ahead += 1;
        }
        try std.testing.expectEqual(want, ahead);
    }
}
