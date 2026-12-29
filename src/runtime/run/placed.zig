//! Joins whose keys and conditions name columns without their table (`FROM a, b WHERE k
//! = x`, `a LEFT JOIN b ON k = x AND y > 3`), settled before a path is chosen. The parser
//! cannot tell whose column a bare name is, so it leaves such a key for the plan to place
//! (`ast.DeferredKey`), and such a condition beside the pair it might need both sides of
//! (`Join.residual`). But which side of a join is held, whether a later one turns around
//! and what a grouped side is cut to are all decided by the keys, ahead of the plan: a
//! join that seemed to have none ran as written, however large its right side.
//!
//! Where every side up to a join is a file its columns are known, and the join is settled
//! here as the plan would settle it (`analyze.resolveJoin`): a key of a column of each side
//! becomes a plain key, a left join's condition on the right side alone a filter of that
//! side. A key to be computed, or one the plan would refuse, stays as it was, for the plan
//! to do or to say so.

const std = @import("std");
const Env = @import("../env.zig").Env;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const columnsOf = @import("output.zig").columnsOf;
const rightStagesFor = @import("../plan.zig").rightStagesFor;
const types = @import("../../lang/types.zig");

/// `stages` with the joins that can be settled so, or as they are when none is.
pub fn settle(env: *Env, stages: []const ast.Stage) ![]const ast.Stage {
    const last = lastOpen(stages) orelse return stages;
    const head = stages[0];
    var left = switch (head.node) {
        .read => |rd| fileColumns(env, rd, head.hints) orelse return stages,
        .ref => |name| (env.materialized.get(name) orelse return stages).schema,
        else => return stages,
    };
    var out: ?[]ast.Stage = null;
    for (stages[1 .. last + 1], 1..) |st, i| {
        var diag = analyze.Diag{};
        switch (st.node) {
            .filter => {},
            .select => left = (analyze.resolveChain(env.arena, left, &.{st}, env.params_expr, &diag) catch break).out.*,
            .join => |j| {
                const right = (try sideColumns(env, j)) orelse break;
                const r = analyze.resolveJoin(env.arena, left, right, j, env.params_expr, &diag) catch break;
                left = r.plan.schema;
                if (!open(j)) continue;
                const placed = (try plain(env.arena, j, r.keys)) orelse continue;
                if (out == null) out = try env.arena.dupe(ast.Stage, stages);
                out.?[i].node.join = placed;
            },
            else => break,
        }
    }
    return out orelse stages;
}

/// Whether a key or a condition of `j` waits for its columns to be known.
fn open(j: ast.Join) bool {
    return j.asof == null and !j.null_aware and (j.deferred.len > 0 or (j.residual != null and j.kind == .left));
}

fn lastOpen(stages: []const ast.Stage) ?usize {
    var i = stages.len;
    while (i > 1) {
        i -= 1;
        if (stages[i].node == .join and open(stages[i].node.join)) return i;
    }
    return null;
}

/// `j` as `keys` settles it, when that leaves nothing for a side to compute: only keys, and
/// filters of the right side.
fn plain(arena: std.mem.Allocator, j: ast.Join, keys: analyze.KeyPrep) !?ast.Join {
    if (keys.left.len > 0) return null;
    var out = keys.join;
    out.right_filter = j.right_filter;
    for (keys.right) |st| {
        if (st.node != .filter) return null;
        out.right_filter = if (out.right_filter) |f| try ast.mk(arena, .{ .binary = .{ .op = .@"and", .l = f, .r = @constCast(st.node.filter) } }) else @constCast(st.node.filter);
    }
    return out;
}

fn fileColumns(env: *Env, rd: ast.Read, hints: []const ast.Hint) ?types.Schema {
    if (rd.form != .path or !std.mem.eql(u8, rd.connector, "csv")) return null;
    return columnsOf(env, rd, hints);
}

/// The columns of `j`'s right side, when it is held in memory or a file read through map
/// stages alone; null for any other.
fn sideColumns(env: *Env, j: ast.Join) !?types.Schema {
    if (env.materialized.get(j.binding)) |m| return m.schema;
    const rst = try rightStagesFor(env, j, null);
    if (rst.len == 0 or rst[0].node != .read) return null;
    for (rst[1..]) |x| if (!analyze.isMap(x.node, false)) return null;
    const sch = fileColumns(env, rst[0].node.read, rst[0].hints) orelse return null;
    var diag = analyze.Diag{};
    return (analyze.resolveChain(env.arena, sch, rst[1..], env.params_expr, &diag) catch return null).out.*;
}
