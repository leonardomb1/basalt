//! An ORDER BY or `DISTINCT ON` key written with its table (`ORDER BY o.id`) past a SELECT
//! list with a `*`. Such a key is a column of the FROM, whatever the list calls its own:
//! `SELECT c.* FROM o JOIN c ON ... ORDER BY o.id` sorts by `o`'s `id`, though the rows it
//! gives have `c`'s. Where each select from the FROM to the list surely hands the column on
//! under its own name (`At.lost`), the sort reads that; else the key is computed in the list
//! itself, last of it, under a hidden name that a select after the sort drops. A column it
//! needs that a select on the way may lose, or call as it calls another, comes through under
//! a hidden name as well (`At.carried`), last too, so no other column changes its place and
//! none is computed on ahead of a QUALIFY. A list that names its columns has its own way
//! (`placeKey` in `query.zig`), as the parser knows each.

const std = @import("std");
const Parser = @import("../sql_parser.zig").Parser;
const AliasSet = @import("../sql_parser.zig").AliasSet;
const Error = @import("../sql_parser.zig").Error;
const outName = @import("../sql_parser.zig").outName;
const stripQual = @import("../sql_parser.zig").stripQual;
const ast = @import("../ast.zig");
const Query = @import("query.zig");

/// The SELECT list that ends `stages`, a DISTINCT and the select dropping its hidden keys
/// after it or not, when it has a star; null for one without.
pub fn listAt(stages: []const ast.Stage) ?usize {
    var n = stages.len;
    if (Query.distinctDropTail(stages)) n -= 1;
    if (n > 0 and stages[n - 1].node == .distinct) n -= 1;
    if (n == 0 or stages[n - 1].node != .select) return null;
    return for (stages[n - 1].node.select) |it| {
        if (outName(it) == null) break n - 1;
    } else null;
}

/// Whether `e` reads a column written with a table of `aliases`.
pub fn tabled(e: *const ast.Expr, aliases: *const AliasSet) bool {
    const S = struct {
        fn hit(a: *const AliasSet, n: *const ast.Expr) ?bool {
            return if (n.* == .field) ofTable(n.field, a) else null;
        }
    };
    return ast.anyExpr(e, aliases, S.hit);
}

fn ofTable(q: ast.QualName, aliases: *const AliasSet) bool {
    return !q.dollar and q.parts.len > 1 and aliases.knows(q.parts[0]);
}

/// Where a list stands: `list` in `stages`, its FROM and WHERE ending at `from`, and the
/// tables of that FROM. `hidden` gets the columns the list ends with for its keys.
pub const At = struct {
    p: *Parser,
    stages: []ast.Stage,
    from: usize,
    list: usize,
    aliases: *const AliasSet,
    hidden: *std.array_list.Managed([]const u8),

    /// What the sort reads for `e`, a key as written.
    pub fn place(self: At, e: *const ast.Expr) Error!ast.QualName {
        if (e.* == .field and e.field.parts.len <= 2) {
            const q = stripQual(e.field, self.aliases);
            if (self.lost(q, self.list + 1) == null) return q;
        }
        const key = try self.overInput(e);
        const name = try self.nameOf(key);
        try self.addLast(self.list, .{ .computed = .{ .name = name, .expr = key } });
        try self.note(name);
        return self.p.singleName(name);
    }

    /// Whether the list has every column `e`, as written, reads, so that two rows alike in it
    /// are alike in `e` too and a DISTINCT may sort by it.
    pub fn listed(self: At, e: *const ast.Expr) Error!bool {
        var refs = std.array_list.Managed(ast.QualName).init(self.p.arena);
        try ast.fieldsOf(e, &refs);
        for (refs.items) |r| {
            if (r.dollar) continue;
            if (!ofTable(r, self.aliases)) return false;
            const q = self.column(r);
            for (self.stages[self.from .. self.list + 1], self.from..) |st, k| {
                if (st.node != .select or starGives(st.node.select, q)) continue;
                if (self.lost(q, k) != null or !itemGives(st.node.select, q)) return false;
            }
        }
        return true;
    }

    /// The column of the FROM that `r`, a name written with its table, reads or takes a part
    /// of, as the FROM's rows call it.
    fn column(self: At, r: ast.QualName) ast.QualName {
        return stripQual(.{ .parts = r.parts[0..2], .span = r.span }, self.aliases);
    }

    /// The first select past the FROM, of those before `end`, that does not surely hand
    /// column `q` on under its own name; null when all do.
    fn lost(self: At, q: ast.QualName, end: usize) ?usize {
        return for (self.stages[self.from..end], self.from..) |st, i| {
            if (st.node == .select and !sure(st.node.select, q)) break i;
        } else null;
    }

    /// `e`, as written, over what the list reads: a column of the FROM as `carried` has it,
    /// and a bare name of a computed item, or one a RENAME or REPLACE gives, as what that is.
    fn overInput(self: At, e: *const ast.Expr) Error!*ast.Expr {
        if (e.* != .field or e.field.dollar) return ast.rebuildExpr(self.p.arena, e, self, overInput);
        const q = e.field;
        if (ofTable(q, self.aliases)) {
            const own = try self.carried(self.column(q));
            const parts = try std.mem.concat(self.p.arena, []const u8, &.{ own.parts, q.parts[2..] });
            return self.p.mk(.{ .field = .{ .parts = parts, .safe = if (q.safe.len > 0) q.safe[q.safe.len - parts.len ..] else &.{}, .span = q.span } });
        }
        if (q.parts.len == 1) for (self.stages[self.list].node.select) |it| switch (it) {
            .computed => |c| if (std.mem.eql(u8, c.name, q.parts[0])) return c.expr,
            .star_rename, .star_replace => |rs| for (rs) |r| {
                if (std.mem.eql(u8, r.to, q.parts[0])) return self.p.mk(.{ .field = try self.p.singleName(r.from) });
            },
            else => {},
        };
        return self.p.mk(.{ .field = stripQual(q, self.aliases) });
    }

    /// Column `q` as the list reads it: under its own name, or under a hidden one that the
    /// first select that may lose it ends with and the ones after it hand on.
    fn carried(self: At, q: ast.QualName) Error!ast.QualName {
        const st = self.lost(q, self.list) orelse return q;
        const col = try self.p.mk(.{ .field = q });
        const name = try self.nameOf(col);
        const own = try self.p.singleName(name);
        if (gives(self.stages[st].node.select, name)) return own;
        try self.addLast(st, .{ .computed = .{ .name = name, .expr = col } });
        for (self.stages[st + 1 .. self.list + 1], st + 1..) |*s, i| {
            if (s.node != .select) continue;
            const items = try self.p.arena.dupe(ast.SelectItem, s.node.select);
            var stays = false;
            for (items) |*it| switch (it.*) {
                .star => it.* = .{ .star_except = try self.p.arena.dupe([]const u8, &.{name}) },
                .star_except => |names| it.* = .{ .star_except = try std.mem.concat(self.p.arena, []const u8, &.{ names, &.{name} }) },
                .star_of => |*so| so.drop = try std.mem.concat(self.p.arena, []const u8, &.{ so.drop, &.{name} }),
                .star_replace => stays = true,
                .star_rename => return self.p.fail(if (q.span) |sp| sp.start else s.pos, "ORDER BY or DISTINCT ON a column `* RENAME` has no name for — rename in an outer SELECT", .{}),
                .field, .computed => {},
            };
            s.node = .{ .select = items };
            if (i < self.list and !stays) try self.addLast(i, .{ .field = own });
            if (i == self.list and stays) try self.note(name);
        }
        return own;
    }

    /// The hidden name of `e`, a value over the FROM's rows: one name for one value, and none
    /// an expression over the output has (`bindName`).
    fn nameOf(self: At, e: *ast.Expr) Error![]const u8 {
        const args = try self.p.arena.dupe(*ast.Expr, &.{e});
        return (try self.p.bindName(try self.p.mk(.{ .call = .{ .name = "\x00from", .args = args } }), &.{})).name;
    }

    fn addLast(self: At, i: usize, item: ast.SelectItem) Error!void {
        const items = self.stages[i].node.select;
        if (gives(items, outName(item).?)) return;
        self.stages[i].node = .{ .select = try std.mem.concat(self.p.arena, ast.SelectItem, &.{ items, &.{item} }) };
    }

    fn note(self: At, name: []const u8) Error!void {
        if (!ast.nameIn(self.hidden.items, name)) try self.hidden.append(name);
    }
};

/// Whether `items` hand column `q` of the FROM on where its own name finds it: a column of
/// the FROM table by name alone, so no item that may give another column the name stands
/// before it, and one of a join side by its table.
fn sure(items: []const ast.SelectItem, q: ast.QualName) bool {
    const name = q.last();
    const head = q.parts.len == 1;
    if (head) for (items) |it| if (it == .computed and std.mem.eql(u8, it.computed.name, name)) return false;
    for (items) |it| switch (it) {
        .star => return true,
        .star_except => |names| if (!leavesOut(names, name, head)) return true,
        .star_rename => return !head,
        .star_replace => |rs| return !replaced(rs, name),
        .star_of => |so| if (std.mem.eql(u8, so.rel, if (head) "" else q.parts[0])) {
            return !std.mem.startsWith(u8, name, "__") and !ast.nameIn(so.drop, name);
        } else if (head) return false,
        .field, .computed => {
            if (it == .field and it.field.eql(q)) return true;
            if (head and gives(&.{it}, name)) return false;
        },
    };
    return false;
}

/// Whether a star of `items` lists column `q` of the FROM, under whatever name.
fn starGives(items: []const ast.SelectItem, q: ast.QualName) bool {
    const head = q.parts.len == 1;
    for (items) |it| switch (it) {
        .star, .star_rename => return true,
        .star_replace => |rs| if (!replaced(rs, q.last())) return true,
        .star_except => |names| if (!leavesOut(names, q.last(), head)) return true,
        .star_of => |so| if (std.mem.eql(u8, so.rel, if (head) "" else q.parts[0]) and !ast.nameIn(so.drop, q.last())) return true,
        .field, .computed => {},
    };
    return false;
}

/// Whether an item of `items` is column `q`, under whatever name.
fn itemGives(items: []const ast.SelectItem, q: ast.QualName) bool {
    for (items) |it| {
        const f = switch (it) {
            .field => |f| f,
            .computed => |c| if (c.expr.* == .field) c.expr.field else continue,
            else => continue,
        };
        if (f.eql(q)) return true;
    }
    return false;
}

/// Whether the names of a `* EXCEPT` may hold the column a table calls `name`: the FROM
/// table's (`head`) under that name, a join side's under it or, for a clash, `name_r`.
fn leavesOut(names: []const []const u8, name: []const u8, head: bool) bool {
    for (names) |n| {
        if (std.mem.eql(u8, n, name)) return true;
        if (!head) if (ast.clashBase(n)) |b| if (std.mem.eql(u8, b, name)) return true;
    }
    return false;
}

/// Whether a `* REPLACE` may put another value in the column a table calls `name`.
fn replaced(rs: []const ast.SelectItem.Rename, name: []const u8) bool {
    for (rs) |r| if (leavesOut(&.{r.to}, name, false)) return true;
    return false;
}

/// Whether one of `items` is called `name`.
fn gives(items: []const ast.SelectItem, name: []const u8) bool {
    for (items) |it| if (outName(it)) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}
