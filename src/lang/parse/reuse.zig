//! Aliases of a SELECT list read where they are not output columns yet: by the items
//! after them (`x * 2 AS calc, calc * 5 AS result`) and by WHERE. Each such name
//! becomes the call `ast.reused_call`, which the plan settles: the column of that name
//! when the rows read have one, else the item's own expression in its place.

const std = @import("std");
const ast = @import("../ast.zig");
const Parser = @import("../sql_parser.zig").Parser;
const Error = @import("../sql_parser.zig").Error;

pub const Reuse = struct {
    p: *Parser,
    items: std.ArrayListUnmanaged(Item) = .empty,

    const Item = struct { name: []const u8, expr: *ast.Expr, size: usize, read: bool = false };

    /// The nodes past which an expression made of others is refused: items that each
    /// read the one before twice double at every step.
    const max_size = 1 << 14;

    /// Lets what is read next use `expr` by the name `name`.
    pub fn note(self: *Reuse, name: []const u8, expr: *ast.Expr) Error!void {
        const n = sizeOf(expr);
        if (n > max_size)
            return self.p.fail(self.p.curPos(), "`{s}` is too long an expression once the aliases it reads are written out — compute some of them in a derived table or CTE", .{name});
        try self.items.append(self.p.arena, .{ .name = name, .expr = expr, .size = n });
    }

    /// `e` with every bare name an item noted last has read as that item may be.
    pub fn in(self: *Reuse, e: *ast.Expr) Error!*ast.Expr {
        return self.of(e, .any);
    }

    /// `in` for what a window reads, only of the names some item read before it: a window
    /// takes any other name of an item for that item, whatever columns there are, and a
    /// name an item reads for a column.
    pub fn inWindow(self: *Reuse, e: *ast.Expr) Error!*ast.Expr {
        return self.of(e, .read);
    }

    fn of(self: *Reuse, e: *ast.Expr, comptime which: enum { any, read }) Error!*ast.Expr {
        if (self.items.items.len == 0) return e;
        const S = struct {
            fn recur(cx: *Reuse, node: *const ast.Expr) Error!*ast.Expr {
                if (node.* == .field and !node.field.dollar and node.field.parts.len == 1) {
                    var i = cx.items.items.len;
                    while (i > 0) {
                        i -= 1;
                        const it = &cx.items.items[i];
                        if (!std.mem.eql(u8, it.name, node.field.parts[0])) continue;
                        if (which == .read and !it.read) break;
                        it.read = true;
                        const args = try cx.p.arena.dupe(*ast.Expr, &.{ @constCast(node), it.expr });
                        return cx.p.mk(.{ .call = .{ .name = ast.reused_call, .args = args } });
                    }
                    return @constCast(node);
                }
                return ast.rebuildExpr(cx.p.arena, node, cx, recur);
            }
        };
        return S.recur(self, e);
    }

    fn sizeOf(e: *const ast.Expr) usize {
        const S = struct {
            fn count(n: *usize, _: *const ast.Expr) ?bool {
                n.* += 1;
                return if (n.* > max_size) true else null;
            }
        };
        var n: usize = 0;
        _ = ast.anyExpr(e, &n, S.count);
        return n;
    }
};
