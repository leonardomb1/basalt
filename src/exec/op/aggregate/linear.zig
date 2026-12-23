//! `SUM` over an ungrouped batch of an INT column added to, taken from or multiplied by
//! constants (`SUM(x + 1)`, `SUM(3 - 2 * x)`), folded from the column's own sum, which
//! every such aggregate of the batch shares, where each built its argument's column.
//! `a * x + b` summed over n rows is `a * SUM(x) + b * n`, but `x + b` past 64 bits is an
//! error the query owes: every step of the argument rises or falls with x, so when none
//! passes 64 bits at the batch's least and greatest x, none does between, and a batch
//! where one does is folded as any other argument is, failing where it always did.

const std = @import("std");
const Batch = @import("../../batch.zig").Batch;
const SumInt = @import("funcs.zig").SumInt;
const ast = @import("../../../lang/ast.zig");
const column = @import("../../column.zig");

/// The columns of one batch summed so far.
pub const Sums = struct {
    cols: [max]Col = undefined,
    n: usize = 0,

    const max = 8;

    const Col = struct { ci: usize, rows: i64 = 0, sum: i128 = 0, lo: i64 = std.math.maxInt(i64), hi: i64 = std.math.minInt(i64) };

    /// Folds `e` over `b` into `s`; false when `e` is no such argument, a step of it may
    /// pass 64 bits, or no row holds its column (a constant step then still may), with `s`
    /// as it was.
    pub fn fold(self: *Sums, s: *SumInt.State, e: *const ast.Expr, b: Batch) bool {
        if (e.* == .field) return false;
        const f = formOf(e, b) orelse return false;
        const c = self.of(f.ci orelse return false, b) orelse return false;
        if (c.rows == 0) return false;
        if (valueAt(e, c.lo) == null or valueAt(e, c.hi) == null) return false;
        const ax = std.math.mul(i128, f.a, c.sum) catch return false;
        const bn = std.math.mul(i128, f.b, c.rows) catch return false;
        const add = std.math.add(i128, ax, bn) catch return false;
        s.s = std.math.add(i128, s.s, add) catch return false;
        s.n += c.rows;
        return true;
    }

    fn of(self: *Sums, ci: usize, b: Batch) ?*const Col {
        for (self.cols[0..self.n]) |*c| if (c.ci == ci) return c;
        if (self.n == max) return null;
        const out = &self.cols[self.n];
        self.n += 1;
        out.* = .{ .ci = ci };
        const col = b.columns[ci];
        const xs = col.data.i64[0..b.len];
        if (col.validity.allSet(b.len)) {
            var s = SumInt.State{};
            SumInt.addAll(&s, xs, undefined) catch unreachable;
            out.rows = s.n;
            out.sum = s.s;
            for (xs) |x| {
                out.lo = @min(out.lo, x);
                out.hi = @max(out.hi, x);
            }
        } else for (xs, 0..) |x, r| if (col.validity.get(r)) {
            out.rows += 1;
            out.sum += x;
            out.lo = @min(out.lo, x);
            out.hi = @max(out.hi, x);
        };
        return out;
    }
};

/// `a * x + b` over the column `ci`, null for a constant.
const Form = struct { ci: ?usize, a: i128, b: i128 };

fn formOf(e: *const ast.Expr, b: Batch) ?Form {
    switch (e.*) {
        .int_lit => |v| return .{ .ci = null, .a = 0, .b = v },
        .field => |f| {
            const ci = b.schema.resolve(f.parts) orelse return null;
            if (b.columns[ci].ty.kind != .int) return null;
            return .{ .ci = ci, .a = 1, .b = 0 };
        },
        .unary => |u| {
            if (u.op != .neg) return null;
            const x = formOf(u.e, b) orelse return null;
            return .{ .ci = x.ci, .a = -x.a, .b = -x.b };
        },
        .binary => |n| {
            const l = formOf(n.l, b) orelse return null;
            const r = formOf(n.r, b) orelse return null;
            if (l.ci != null and r.ci != null and l.ci.? != r.ci.?) return null;
            const ci = l.ci orelse r.ci;
            switch (n.op) {
                .add, .sub => {
                    const f = if (n.op == .add) &addExact else &subExact;
                    return .{ .ci = ci, .a = f(l.a, r.a) orelse return null, .b = f(l.b, r.b) orelse return null };
                },
                .mul => {
                    if (l.ci != null and r.ci != null) return null;
                    const k = if (l.ci == null) l.b else r.b;
                    const x = if (l.ci == null) r else l;
                    return .{ .ci = ci, .a = std.math.mul(i128, x.a, k) catch return null, .b = std.math.mul(i128, x.b, k) catch return null };
                },
                else => return null,
            }
        },
        else => return null,
    }
}

fn addExact(x: i128, y: i128) ?i128 {
    return std.math.add(i128, x, y) catch null;
}

fn subExact(x: i128, y: i128) ?i128 {
    return std.math.sub(i128, x, y) catch null;
}

/// What `e`, a `Form`, is where its column is `x`, null when a step of it passes 64 bits.
fn valueAt(e: *const ast.Expr, x: i64) ?i64 {
    return switch (e.*) {
        .int_lit => |v| v,
        .field => x,
        .unary => |u| std.math.negate(valueAt(u.e, x) orelse return null) catch null,
        .binary => |n| blk: {
            const l = valueAt(n.l, x) orelse return null;
            const r = valueAt(n.r, x) orelse return null;
            break :blk switch (n.op) {
                .add => std.math.add(i64, l, r) catch null,
                .sub => std.math.sub(i64, l, r) catch null,
                .mul => std.math.mul(i64, l, r) catch null,
                else => unreachable,
            };
        },
        else => unreachable,
    };
}

test "fuzz: SUM of a column under constant arithmetic folded from its own sum is the sum of its rows, and is left to them wherever one may pass 64 bits" {
    const eval = @import("../../eval.zig");
    const parser = @import("../../../lang/sql_parser.zig");
    const types = @import("../../../lang/types.zig");
    var run = @import("../../../testing/fuzzutil.zig").Run.start(4000);
    var prng = std.Random.DefaultPrng.init(0x11_4ea2);
    const rnd = prng.random();
    const schema = types.Schema{ .fields = &.{ .{ .name = "x", .ty = types.Type.init(.int).asNullable() }, .{ .name = "y", .ty = types.Type.init(.int).asNullable() } } };
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Text = struct {
        fn of(al: std.mem.Allocator, r: std.Random, depth: usize) error{OutOfMemory}![]const u8 {
            if (depth == 0 or r.uintLessThan(u8, 4) == 0) return switch (r.uintLessThan(u8, 8)) {
                0 => "y",
                1, 2, 3 => std.fmt.allocPrint(al, "{d}", .{r.uintLessThan(u32, 9)}),
                4 => "9223372036854775800",
                else => "x",
            };
            if (r.uintLessThan(u8, 6) == 0) return std.fmt.allocPrint(al, "(-{s})", .{try of(al, r, depth - 1)});
            return std.fmt.allocPrint(al, "({s} {s} {s})", .{ try of(al, r, depth - 1), ([_][]const u8{ "+", "-", "*" })[r.uintLessThan(usize, 3)], try of(al, r, depth - 1) });
        }
    };
    var folded: usize = 0;
    while (run.next()) |round| {
        _ = ar.reset(.retain_capacity);
        const big = rnd.uintLessThan(u8, 4) == 0;
        const n = rnd.uintLessThan(usize, 40);
        var cols: [2]column.Column = undefined;
        for (&cols, schema.fields) |*c, f| {
            var bd = column.Builder.init(a, f.ty);
            for (0..n) |_| try bd.append(if (round % 3 == 0 and rnd.boolean()) .null else .{ .int = if (big) rnd.int(i64) else rnd.intRangeAtMost(i64, -1000, 1000) });
            c.* = try bd.finish();
        }
        const b = Batch{ .schema = &schema, .columns = &cols, .len = n };
        var sums = Sums{};
        for (0..3) |_| {
            const text = try Text.of(a, rnd, 3);
            var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const e = try parser.parseExprStr(a, text, &pd);
            var s = SumInt.State{ .n = 5, .s = 11 };
            if (!sums.fold(&s, e, b)) {
                try std.testing.expect(s.n == 5 and s.s == 11);
                continue;
            }
            folded += 1;
            var want = SumInt.State{ .n = 5, .s = 11 };
            for (0..n) |r| {
                const v = try eval.evalRow(a, e, b, r);
                if (!v.isNull()) try SumInt.add(&want, v.int, undefined);
            }
            errdefer std.debug.print("{s}\n", .{text});
            try std.testing.expectEqual(want, s);
        }
    }
    try std.testing.expect(folded > 100);
}
