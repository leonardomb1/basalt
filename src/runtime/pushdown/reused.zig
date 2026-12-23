//! A SELECT item's alias read by another item or by WHERE (`ast.reused_call`): the
//! column of that name where what they read has one, else the item's own expression.
//! Settled here before anything is planned by it, wherever the columns are known
//! without reading a row, so that filters are pushed and columns left unread as if the
//! query had been written out. One not settled reads whole rows for all the plan knows
//! and is settled by `analyze.resolve`, over the schema its stage gets; so is one whose
//! expression gives another value each time (`random()`), which is refused there.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const isVolatile = @import("fold.zig").isVolatile;
const offlineSchema = @import("../analyze/targets.zig").offlineSchema;
const Tables = @import("../../format/lake/table.zig").Memo;

/// What a read's columns are asked of when no file on this machine says them.
pub const Source = struct {
    ctx: *anyopaque,
    f: *const fn (*anyopaque, ast.Read, []const ast.Hint) ?types.Schema,
};

const Look = struct {
    arena: std.mem.Allocator,
    bindings: *const std.StringHashMap(ast.Pipeline),
    tables: ?*Tables,
    source: ?Source,

    /// Whether the output of `stages` has a column `name`; null when unknowable.
    fn has(self: *const Look, stages: []const ast.Stage, name: []const u8, depth: usize) ?bool {
        if (depth > 16) return null;
        var i = stages.len;
        while (i > 0) {
            i -= 1;
            const st = stages[i];
            switch (st.node) {
                .filter, .limit, .sort, .distinct => {},
                .select => |items| {
                    for (items) |it| switch (it) {
                        .field => |q| if (std.mem.eql(u8, q.last(), name)) return true,
                        .computed => |c| if (std.mem.eql(u8, c.name, name)) return true,
                        .star_of => return null,
                        .star, .star_except, .star_rename, .star_replace => {},
                    };
                    const from = (ast.projectedFrom(self.arena, items, name) catch return null) orelse return false;
                    return self.has(stages[0..i], from.last(), depth + 1);
                },
                .window => |wd| for (wd.funcs) |f| {
                    if (std.mem.eql(u8, f.out, name)) return true;
                },
                .aggregate => |ag| {
                    for (ag.aggs) |a| if (std.mem.eql(u8, a.name, name)) return true;
                    if (ag.by_rest != null) return null;
                    return for (ag.by) |q| {
                        if (std.mem.eql(u8, q.last(), name)) break true;
                    } else false;
                },
                .explode => |x| {
                    if (std.mem.eql(u8, x.as_name orelse x.field, name)) return true;
                    if (std.mem.eql(u8, x.field, name)) return null;
                },
                .join => |j| {
                    if (j.kind == .semi or j.kind == .anti) continue;
                    const right = self.bindings.get(j.binding) orelse return null;
                    const r = self.has(right.stages, name, depth + 1) orelse return null;
                    if (r) return true;
                    if (std.mem.lastIndexOf(u8, name, "_r") != null) return null;
                },
                .read => |rd| {
                    const sch = offlineSchema(self.arena, rd, st.hints, self.tables) orelse blk: {
                        const s = self.source orelse return null;
                        break :blk s.f(s.ctx, rd, st.hints) orelse return null;
                    };
                    return sch.indexOf(name) != null;
                },
                .ref => |r| return self.has((self.bindings.get(r) orelse return null).stages, name, depth + 1),
                .union_ => |u| {
                    if (!u.positional or u.branches.len == 0) return null;
                    return self.has((u.branches[0].pipeline orelse return null).stages, name, depth + 1);
                },
                else => return null,
            }
        }
        return null;
    }
};

/// `stages` with each alias they reuse settled that can be; `stages` itself when none is.
pub fn settle(arena: std.mem.Allocator, stages: []const ast.Stage, bindings: *const std.StringHashMap(ast.Pipeline), tables: ?*Tables, source: ?Source) error{OutOfMemory}![]const ast.Stage {
    var out: ?[]ast.Stage = null;
    const Here = struct {
        look: Look,
        before: []const ast.Stage,

        fn column(ctx: *anyopaque, q: ast.QualName, e: *const ast.Expr) ?bool {
            const self: *const @This() = @ptrCast(@alignCast(ctx));
            const own = self.look.has(self.before, q.last(), 0) orelse return null;
            return if (!own and isVolatile(e)) null else own;
        }
    };
    for (stages, 0..) |st, i| {
        if (!ast.reusesAlias(st)) continue;
        var here = Here{ .look = .{ .arena = arena, .bindings = bindings, .tables = tables, .source = source }, .before = stages[0..i] };
        const o = out orelse try arena.dupe(ast.Stage, stages);
        o[i] = try ast.settleReused(arena, st, .{ .ctx = &here, .f = Here.column });
        out = o;
    }
    return out orelse stages;
}

test "settle: an alias another item reads is the input's column of that name through every stage that keeps it, else its expression, and waits where only a run knows" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../../lang/sql_parser.zig");
    const print = @import("../../lang/print.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "x,y\n1,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "id,z\n1,2\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const cases = [_]struct { from: []const u8, want: ?[]const u8 }{
        .{ .from = "'$B/t.csv'", .want = "(id + 1) * 2" },
        .{ .from = "'$B/u.csv'", .want = "z * 2" },
        .{ .from = "(SELECT * FROM '$B/u.csv' WHERE id > 0 ORDER BY id LIMIT 3) q", .want = "z * 2" },
        .{ .from = "(SELECT * EXCEPT (z) FROM '$B/u.csv') q", .want = "(id + 1) * 2" },
        .{ .from = "(SELECT * RENAME (z AS w) FROM '$B/u.csv') q", .want = "(id + 1) * 2" },
        .{ .from = "(SELECT * RENAME (id AS z, z AS w) FROM '$B/u.csv') q", .want = "z * 2" },
        .{ .from = "(SELECT id, count(*) AS z FROM '$B/u.csv' GROUP BY id) q", .want = "z * 2" },
        .{ .from = "'$B/t.csv' t JOIN '$B/u.csv' u ON t.x = u.id", .want = "z * 2" },
        .{ .from = "'$B/t.csv' t JOIN (SELECT id FROM '$B/u.csv') u ON t.x = u.id", .want = "(id + 1) * 2" },
        .{ .from = "'$B/t.csv' t WHERE x IN (SELECT id FROM '$B/u.csv')", .want = "(id + 1) * 2" },
        .{ .from = "'https://example.invalid/t.parquet'", .want = null },
    };
    for (cases) |c| {
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const q = try std.mem.replaceOwned(u8, a, try std.fmt.allocPrint(a, "LOAD INTO '$B/o.csv' AS SELECT id + 1 AS z, z * 2 AS w FROM {s};", .{c.from}), "$B", base);
        const prog = try parser.parseSource(a, q, &pd);
        var bindings = std.StringHashMap(ast.Pipeline).init(a);
        var stages: []const ast.Stage = &.{};
        for (prog.stmts) |s| switch (s) {
            .binding => |b| try bindings.put(b.name, b.pipeline),
            .output => |p| stages = p.stages,
            else => {},
        };
        const got = try settle(a, stages, &bindings, null, null);
        const item = found: {
            for (got) |st| if (st.node == .select) for (st.node.select) |it| {
                if (it == .computed and std.mem.eql(u8, it.computed.name, "w")) break :found it.computed.expr;
            };
            return error.TestUnexpectedResult;
        };
        errdefer std.debug.print("{s}\n", .{c.from});
        if (c.want) |want| {
            var text = std.Io.Writer.Allocating.init(a);
            try print.expr(&text.writer, item);
            try std.testing.expectEqualStrings(want, text.written());
        } else try std.testing.expect(ast.searchesRows(item));
    }
}
