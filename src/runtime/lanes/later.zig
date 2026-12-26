//! Which columns a lane's operators may hand on undecoded (`Column.Later`): those the
//! operator above reads no value of. Each operator that picks rows (a filter, a runtime
//! filter, a hash join over an index made before the lanes) is told which of the columns
//! it hands on may stay so (`leave`), and the scan which of its own; whoever reads a
//! column gets it decoded by the one below. So a column is decoded, and its rows
//! gathered, only once what is below the first that reads it has dropped the rows it
//! will, and never when nothing does, as a join's keys above the join.
//!
//! In the same way, which text columns may go up as dictionary codes alone
//! (`Column.codes_only`): those that every operator above, and the sink, only match or
//! group by, a dictionary's entries serving them for its rows' text.
//!
//! Both are worked out from the operators a lane built, so no plan has to agree with it.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const op = @import("../../exec/op.zig");
const types = @import("../../lang/types.zig");

/// For each column of a scan, whether it may be left undecoded, and whether its text may
/// come as codes; both empty for none.
pub const Scan = struct { leave: []const bool = &.{}, codes: []const bool = &.{} };

/// Tells every operator from `root` down to the scan what it may hand on so, and gives
/// that for the scan. `reads` are the columns of `root`'s the sink reads itself, when it
/// takes the others by picking rows of them or not at all, and `texts` those of them
/// whose text it takes, not only groups by, all when null.
pub fn plan(arena: std.mem.Allocator, root: op.Op, reads: ?[]const usize, texts: ?[]const usize) !Scan {
    const width = (schemaOf(root) orelse return .{}).fields.len;
    var leave = try arena.alloc(bool, width);
    var codes = try arena.alloc(bool, width);
    @memset(leave, reads != null);
    @memset(codes, texts != null);
    if (reads) |rs| for (rs) |i| {
        leave[i] = false;
    };
    if (texts) |ts| for (ts) |i| {
        codes[i] = false;
    };
    var cur = root;
    while (true) switch (cur) {
        .scan => |s| {
            const schema = s.as.?;
            for (leave, schema.fields, 0..) |*l, f, i| l.* = l.* and schema.indexOf(f.name) == i;
            return .{ .leave = leave, .codes = codes };
        },
        .runtime_filter => |rf| {
            rf.leave = leave;
            leave = (try below(arena, rf.child)) orelse return .{};
            for (rf.slots.items) |s| for (s.cols) |i| {
                leave[i] = false;
            };
            cur = rf.child;
        },
        .filter => |f| {
            f.leave = leave;
            leave = (try below(arena, f.child)) orelse return .{};
            try unmark(arena, f.pred, schemaOf(f.child).?.*, leave);
            for (codes, leave) |*c, unread| c.* = c.* and unread;
            cur = f.child;
        },
        .project => |p| {
            const under = (try below(arena, p.child)) orelse return .{};
            const coded = (try below(arena, p.child)).?;
            for (p.cols, leave, codes) |c, l, k| switch (c.source) {
                .passthrough => |i| {
                    under[i] = under[i] and l;
                    coded[i] = coded[i] and k;
                },
                .expr => |e| {
                    try unmark(arena, e, schemaOf(p.child).?.*, under);
                    try unmark(arena, e, schemaOf(p.child).?.*, coded);
                },
            };
            leave = under;
            codes = coded;
            cur = p.child;
        },
        .join => |j| {
            if (j.index == null) return .{};
            const all = j.residual != null or j.kind == .cross;
            if (all) @memset(codes, false);
            j.leave = leave;
            j.codes = codes;
            leave = (try below(arena, j.probe)) orelse return .{};
            codes = codes[0..leave.len];
            if (all) @memset(leave, false);
            for (j.left_keys) |i| leave[i] = false;
            cur = j.probe;
        },
        else => return .{},
    };
}

/// A mark for each column `o` hands on, all set; null when its columns are not known.
fn below(arena: std.mem.Allocator, o: op.Op) !?[]bool {
    const out = try arena.alloc(bool, (schemaOf(o) orelse return null).fields.len);
    @memset(out, true);
    return out;
}

/// Clears in `marks`, one for each column of `schema`, those `e` may read: every one when
/// it reads columns it does not name, or names one that is not found. A reference is the
/// column it resolves to, or a struct one's field, and any whose name is a part of it.
pub fn unmark(arena: std.mem.Allocator, e: *const ast.Expr, schema: types.Schema, marks: []bool) !void {
    if (ast.searchesRows(e)) return @memset(marks, false);
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &refs);
    try ast.searchFields(arena, e, &refs);
    for (refs.items) |q| {
        if (q.dollar) continue;
        var found = false;
        for (1..q.parts.len + 1) |k| if (schema.resolve(q.parts[0..k])) |i| {
            marks[i] = false;
            found = true;
        };
        for (q.parts) |part| for (schema.fields, marks) |f, *m| if (std.mem.eql(u8, f.name, part)) {
            m.* = false;
            found = true;
        };
        if (!found) return @memset(marks, false);
    }
}

fn schemaOf(o: op.Op) ?*const types.Schema {
    var cur = o;
    while (true) switch (cur) {
        .scan => |s| return s.as,
        .runtime_filter => |rf| cur = rf.child,
        .filter => |f| cur = f.child,
        .project => |p| return p.out_schema,
        inline .join, .nl_join, .asof_join => |j| return j.out_schema,
        else => return null,
    };
}

/// The scan's column that column `at` of what `root` yields is, unchanged or renamed,
/// over filters, projections and joins whose rows are each made from one of its rows;
/// null for any other.
pub fn sourceOf(root: op.Op, at_in: usize) ?[]const u8 {
    var at = at_in;
    var cur = root;
    while (true) switch (cur) {
        .scan => |s| return (s.as orelse return null).fields[at].name,
        .filter => |f| cur = f.child,
        .project => |p| {
            cur = p.child;
            at = switch (p.cols[at].source) {
                .passthrough => |i| i,
                .expr => |e| return renamed(cur, e),
            };
        },
        .runtime_filter => |rf| cur = rf.child,
        inline .join, .nl_join => |j| {
            switch (j.kind) {
                .inner, .left, .semi, .anti, .cross => {},
                else => return null,
            }
            if (at >= j.left_schema.fields.len) return null;
            cur = j.probe;
        },
        else => return null,
    };
}

/// The scan's column `e` names, when it is one column by its bare name.
fn renamed(under: op.Op, e: *const ast.Expr) ?[]const u8 {
    if (e.* != .field or e.field.dollar or e.field.parts.len != 1) return null;
    var cur = under;
    while (cur == .filter) cur = cur.filter.child;
    if (cur != .scan) return null;
    const s = cur.scan.as orelse return null;
    return if (s.indexOf(e.field.last())) |i| s.fields[i].name else null;
}
