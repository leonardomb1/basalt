//! Which of a scan's columns a lane may leave undecoded (`Column.Later`): those the
//! operator that takes the scan's batches only picks rows from. That is a filter, for a
//! column its predicate does not name, and a sink that says which columns it reads
//! itself (`Pipeline.reads`, a top-N's sort keys), over the scan or over a projection
//! that passes the column through. A column a runtime filter hashes is read there. It is
//! worked out from the operators a lane built, so no plan has to agree with it.

const std = @import("std");
const op = @import("../../exec/op.zig");
const types = @import("../../lang/types.zig");
const exprNames = @import("../plan.zig").exprNames;

const Names = std.StringHashMap(void);

/// For each column of the scan under `root`, whether it may be left; empty when none may.
pub fn columns(arena: std.mem.Allocator, root: op.Op, reads: ?[]const usize) ![]const bool {
    var filters = std.array_list.Managed(*const op.RuntimeFilter).init(arena);
    var above: ?op.Op = null;
    var top = true;
    var cur = root;
    const scan = while (true) switch (cur) {
        .scan => |s| break s,
        .runtime_filter => |rf| {
            try filters.append(rf);
            cur = rf.child;
        },
        inline .filter, .project => |o| {
            top = above == null and filters.items.len == 0;
            filters.clearRetainingCapacity();
            above = cur;
            cur = o.child;
        },
        inline .join, .nl_join, .asof_join => |j| {
            filters.clearRetainingCapacity();
            top = false;
            above = cur;
            cur = j.probe;
        },
        else => return &.{},
    };
    const schema = scan.as orelse return &.{};
    const out = try arena.alloc(bool, schema.fields.len);
    var names = Names.init(arena);
    const picked = try arena.alloc(bool, schema.fields.len);
    @memset(picked, false);
    if (above) |a| switch (a) {
        .filter => |f| if (!try exprNames(arena, f.pred, &names)) return &.{},
        .project => |p| {
            const keys = reads orelse return &.{};
            if (!top) return &.{};
            for (p.cols, 0..) |c, i| switch (c.source) {
                .expr => |e| if (!try exprNames(arena, e, &names)) return &.{},
                .passthrough => |at| if (std.mem.indexOfScalar(usize, keys, i) != null) {
                    picked[at] = true;
                },
            };
        },
        else => return &.{},
    } else for (reads orelse return &.{}) |k| {
        picked[k] = true;
    }
    for (filters.items) |rf| for (rf.slots.items) |s| for (s.cols) |k| {
        picked[k] = true;
    };
    for (out, picked, schema.fields, 0..) |*o, p, f, i| o.* = !p and !names.contains(f.name) and schema.indexOf(f.name) == i;
    return out;
}
