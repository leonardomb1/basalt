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
//!
//! A comma join has no key but in the WHERE after it, which a filter hoisted to where its
//! columns are becomes (`pushdown/hoist.zig`). Where a side's columns cannot be told
//! offline, a file's over a network or a database table's, `tell` asks for them first:
//! left to the plan, the join paired every row with every row for the filter to drop.

const std = @import("std");
const connect = @import("../connect.zig");
const changes = @import("../connect/changes.zig");
const dupeSchema = connect.dupeSchema;
const folder = @import("../../store/folder.zig");
const ftp = @import("../../store/ftp.zig");
const offlineSchema = @import("../analyze/targets.zig").offlineSchema;
const pqheld = @import("../connect/pqheld.zig");
const pushdown = @import("../pushdown.zig");
const pqread = @import("../../format/parquet/read.zig");
const sql_read = @import("../connect/sql_read.zig");
const Env = @import("../env.zig").Env;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const columnsOf = @import("output.zig").columnsOf;
const rightStagesFor = @import("../plan.zig").rightStagesFor;
const types = @import("../../lang/types.zig");

/// `stages`, and in place the bindings they read, their old pipelines in `swapped`, with
/// the columns of each source that a comma join's WHERE waits for and that could not be
/// told offline (`ast.Read.names`). A source that cannot be asked is left as it is, for
/// its read to say why. In a session that keeps what it reads this comes after the scan
/// cache has said which reads it holds, as those are not to be asked.
pub fn tell(env: *Env, stages: []const ast.Stage, swapped: anytype) anyerror![]const ast.Stage {
    return tellAt(env, stages, swapped, false, 0);
}

/// A binding as it was before a run changed it.
pub const Swap = struct { name: []const u8, was: ast.Pipeline };

/// Puts the bindings of `swapped` back, the last changed first.
pub fn restore(env: *Env, swapped: []const Swap) void {
    var k = swapped.len;
    while (k > 0) {
        k -= 1;
        if (env.bindings.getPtr(swapped[k].name)) |b| b.* = swapped[k].was;
    }
}

/// What a query run by `buildPipeline` alone needs around it, outside the path a
/// statement's output takes: the files its footers are read from, and the bindings told
/// their columns. `close` it after the pipeline.
pub const Alone = struct {
    env: *Env,
    outer: @FieldType(Env, "pipe"),
    files: pqheld.Files = .{},
    swapped: std.array_list.Managed(Swap),

    pub fn init(env: *Env) Alone {
        return .{ .env = env, .outer = env.pipe, .swapped = .init(env.arena) };
    }

    /// `stages_in` with its conditions where they hold, a comma join's keys among them.
    pub fn hoisted(self: *Alone, stages_in: []const ast.Stage) ![]const ast.Stage {
        const env = self.env;
        if (env.pipe.pq_files == null) env.pipe.pq_files = &self.files;
        const stages = try tell(env, stages_in, &self.swapped);
        return (try pushdown.hoistFilters(env.arena, env.gpa, stages, env.bindings, env.tables)) orelse stages;
    }

    pub fn close(self: *Alone) void {
        restore(self.env, self.swapped.items);
        self.env.pipe = self.outer;
        self.files.close();
    }
};

fn tellAt(env: *Env, stages: []const ast.Stage, swapped: anytype, wanted: bool, depth: usize) anyerror![]const ast.Stage {
    if (stages.len == 0 or depth > 16) return stages;
    const here = commas(stages);
    var out = stages;
    switch (stages[0].node) {
        .read => |rd| if (wanted or here) if (try namesOf(env, rd, stages[0].hints)) |ns| {
            const copy = try env.arena.dupe(ast.Stage, stages);
            copy[0].node.read.names = ns;
            out = copy;
        },
        .ref => |name| try tellBinding(env, name, swapped, wanted or here, depth),
        .union_ => |u| for (u.branches, 0..) |b, i| {
            const pipe = b.pipeline orelse continue;
            const now = try tellAt(env, pipe.stages, swapped, false, depth + 1);
            if (now.ptr == pipe.stages.ptr) continue;
            if (out.ptr == stages.ptr) {
                const copy = try env.arena.dupe(ast.Stage, stages);
                copy[0].node.union_.branches = try env.arena.dupe(@TypeOf(u.branches[0]), u.branches);
                out = copy;
            }
            @constCast(out[0].node.union_.branches)[i].pipeline.?.stages = now;
        },
        else => {},
    }
    for (stages[1..]) |st| if (st.node == .join) try tellBinding(env, st.node.join.binding, swapped, here, depth);
    return out;
}

fn tellBinding(env: *Env, name: []const u8, swapped: anytype, wanted: bool, depth: usize) anyerror!void {
    if (env.materialized.contains(name)) return;
    const was = (env.bindings.getPtr(name) orelse return).*;
    const now = try tellAt(env, was.stages, swapped, wanted, depth + 1);
    if (now.ptr == was.stages.ptr) return;
    try swapped.append(.{ .name = name, .was = was });
    env.bindings.getPtr(name).?.stages = now;
}

/// Whether a comma or CROSS join is followed by a filter that names a column bare.
fn commas(stages: []const ast.Stage) bool {
    var crossed = false;
    for (stages) |st| switch (st.node) {
        .join => |j| crossed = crossed or j.kind == .cross,
        .filter => |e| if (crossed and ast.anyExpr(e, {}, bare)) return true,
        .select => {},
        else => if (crossed) return false,
    };
    return false;
}

fn bare(_: void, e: *const ast.Expr) ?bool {
    return if (e.* == .field and e.field.parts.len == 1) true else null;
}

/// The names of the columns of `rd`, asked of its source; null when they are known already
/// or the source is not one that is read for them.
fn namesOf(env: *Env, rd: ast.Read, hints: []const ast.Hint) !?[]const []const u8 {
    if (rd.names != null or rd.held != null or changes.asked(hints)) return null;
    if (offlineSchema(env.arena, rd, hints, env.tables) != null) return null;
    const saved = env.diag.*;
    const sch = (askSchema(env, rd, hints) catch |e| {
        if (e == error.OutOfMemory) return e;
        env.diag.* = saved;
        return null;
    }) orelse return null;
    const out = try env.arena.alloc([]const u8, sch.fields.len);
    for (out, sch.fields) |*o, f| o.* = try env.arena.dupe(u8, f.name);
    return out;
}

/// A database table's columns by the zero-row probe its plan sends anyway, a Parquet
/// file's by the footer its read goes on from, a lake table's by its log, any other file's
/// by opening it.
fn askSchema(env: *Env, rd: ast.Read, hints: []const ast.Hint) !?types.Schema {
    if (env.connections.get(rd.connector)) |conn| {
        if (rd.form != .table or connect.sqlConnInfo(conn) == null) return null;
        var probe = rd;
        probe.where = "1 = 0";
        probe.cols = &.{};
        return try sql_read.probedSchema(env, probe, hints);
    }
    if (rd.form != .path or !std.mem.eql(u8, rd.connector, "csv") or ftp.isUrl(rd.form.path)) return null;
    const path = rd.form.path;
    if (try connect.resolveFolder(env, path, hints)) |f| {
        if (f.table) |t| return t.layout.schema;
        if (f.kind == .parquet and f.files.len > 0) return pqheld.schema(env, f.files[0]);
    } else if (pqread.Reader.isPath(path)) return pqheld.schema(env, path);
    const src = try connect.openSource(env, rd, hints);
    defer src.close();
    return try dupeSchema(env.arena, src.schema());
}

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
    if (j.asof != null or j.null_aware) return false;
    if (j.deferred.len > 0 or (j.residual != null and j.kind == .left)) return true;
    return for (0..j.left_keys.len) |i| {
        if (j.pin(i).left != j.pin(i).right) break true;
    } else false;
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
