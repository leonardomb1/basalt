//! Random SQL conditions for tests, nested as deep as asked: ANDs and ORs of two to
//! four, NOT, CASE by condition and by value with and without an ELSE, IF, IS [NOT]
//! NULL and coalesce, over the leaves a test gives.

const std = @import("std");
const column = @import("../exec/column.zig");
const Batch = @import("../exec/batch.zig").Batch;
const types = @import("../lang/types.zig");
const Value = @import("../exec/value.zig").Value;

/// The table `cell(row, column)` fills, for the row evaluator to judge conditions on.
pub fn table(a: std.mem.Allocator, schema: *const types.Schema, rows: usize, cx: anytype, comptime cell: fn (@TypeOf(cx), std.mem.Allocator, usize, usize) anyerror!Value) !Batch {
    const cols = try a.alloc(column.Column, schema.fields.len);
    for (cols, schema.fields, 0..) |*d, f, c| {
        var b = column.Builder.init(a, f.ty);
        for (0..rows) |i| try b.append(try cell(cx, a, i, c));
        d.* = try b.finish();
    }
    return .{ .schema = schema, .columns = cols, .len = rows };
}

/// What a condition is made of: parts whose value is known before a row is read,
/// parts a row settles, parts that fail on some row, and the values a CASE compares,
/// each with two it is compared to.
pub const Leaves = struct {
    known: []const []const u8,
    row: []const []const u8,
    failing: []const []const u8,
    subjects: []const [3][]const u8,
};

/// A condition over `of`, at most `depth` operators deep; `may_fail` lets its leaves
/// be ones that fail.
pub fn condition(a: std.mem.Allocator, r: std.Random, depth: usize, of: Leaves, may_fail: bool) error{OutOfMemory}![]const u8 {
    if (depth == 0 or r.uintLessThan(u8, 8) == 0) {
        const k = r.uintLessThan(u8, 20);
        const from = if (k < 9) of.known else if (k < 11 and may_fail) of.failing else of.row;
        return from[r.uintLessThan(usize, from.len)];
    }
    var sub: [7][]const u8 = undefined;
    for (&sub) |*s| s.* = try condition(a, r, depth - 1 - @intFromBool(depth > 1 and r.uintLessThan(u8, 3) == 0), of, may_fail);
    const n = 2 + r.uintLessThan(usize, 3);
    switch (r.uintLessThan(u8, 16)) {
        0...3 => return std.fmt.allocPrint(a, "({s})", .{try std.mem.join(a, " OR ", sub[0..n])}),
        4...7 => return std.fmt.allocPrint(a, "({s})", .{try std.mem.join(a, " AND ", sub[0..n])}),
        8, 9 => return std.fmt.allocPrint(a, "NOT ({s})", .{sub[0]}),
        10, 11 => {
            var out = std.array_list.Managed(u8).init(a);
            try out.appendSlice("CASE");
            for (0..n - 1) |i| try out.writer().print(" WHEN {s} THEN {s}", .{ sub[2 * i], sub[2 * i + 1] });
            if (r.boolean()) try out.writer().print(" ELSE {s}", .{sub[6]});
            try out.appendSlice(" END");
            return out.items;
        },
        12 => {
            const s = of.subjects[r.uintLessThan(usize, of.subjects.len)];
            const els = if (r.boolean()) try std.fmt.allocPrint(a, " ELSE {s}", .{sub[2]}) else "";
            return std.fmt.allocPrint(a, "CASE {s} WHEN {s} THEN {s} WHEN {s} THEN {s}{s} END", .{ s[0], s[1], sub[0], s[2], sub[1], els });
        },
        13 => return std.fmt.allocPrint(a, "IF({s}, {s}, {s})", .{ sub[0], sub[1], sub[2] }),
        14 => return std.fmt.allocPrint(a, "(({s}) IS {s}NULL)", .{ sub[0], if (r.boolean()) "NOT " else "" }),
        else => return std.fmt.allocPrint(a, "coalesce({s}, {s})", .{ sub[0], sub[1] }),
    }
}
