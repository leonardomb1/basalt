//! A lane aggregate over grouping sets (`ast.Rolls`): the lanes fold the groups of all
//! the keys, and each set's groups are those merged (`op/aggregate/roll.zig`), on
//! several threads. The set of all the keys, when there is one, is the merged groups
//! as they stand. Each set's groups then go out as the rows the stages that spell the
//! sets out would have led to: the keys, NULL where the set leaves them out, their
//! GROUPING() columns, and the set's id.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = @import("../env.zig").Env;
const WorkQueue = @import("../parallel.zig").WorkQueue;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const chainAt = @import("../plan.zig").chainAt;
const column = @import("../../exec/column.zig");
const dispatchWorker = @import("../parallel.zig").dispatchWorker;
const op = @import("../../exec/op.zig");
const pagecache = @import("../../exec/pagecache.zig");
const parallel = @import("../parallel.zig");
const types = @import("../../lang/types.zig");

const GroupMerge = op.Aggregate.GroupMerge;
const GroupSet = op.Aggregate.GroupSet;

/// The groups past which a set is made in shares, a thread each.
const share_min: usize = 1 << 15;

pub const Roll = struct {
    rolls: *const ast.Rolls,
    /// The aggregate the stages end in: its columns, and the sets owed over no rows.
    out: analyze.Resolved,

    /// `laid`, the stages that spell the sets out over `in`, their aggregate last.
    pub fn of(env: *Env, in: types.Schema, laid: []const ast.Stage) !Roll {
        const recs = (try chainAt(env, in, laid)).recs;
        return .{ .rolls = laid[laid.len - 1].node.aggregate.rolls.?, .out = recs[recs.len - 1] };
    }

    fn keeps(self: Roll, a: std.mem.Allocator, set: usize) ![]bool {
        const out = try a.alloc(bool, self.rolls.keys.len);
        @memset(out, false);
        for (self.rolls.sets[set]) |k| out[k] = true;
        return out;
    }

    /// The rows owed over no rows at all, or null.
    pub fn totals(self: Roll, arena: std.mem.Allocator, emitter: op.Aggregate) !?Batch {
        var em = emitter;
        em.by = self.out.plan.aggregate.by;
        em.out_schema = self.out.out;
        em.on_empty = self.out.stage.node.aggregate.on_empty;
        return em.emitTotals(arena);
    }

    /// `b`, groups of set `set` as the aggregate of all the keys gives them, in the
    /// columns `out` has.
    pub fn lay(self: Roll, a: std.mem.Allocator, b: Batch, set: usize) !Batch {
        const fields = self.out.out.fields;
        const cols = try a.alloc(column.Column, fields.len);
        const kept = try self.keeps(a, set);
        var at: usize = 0;
        for (self.rolls.bits, kept, b.columns[0..kept.len]) |bit, keep, c| {
            cols[at] = c;
            at += 1;
            if (!bit) continue;
            cols[at] = try same(a, .{ .int = @intFromBool(!keep) }, fields[at].ty, b.len);
            at += 1;
        }
        cols[at] = try same(a, .{ .string = try std.fmt.allocPrint(a, "{d}", .{set}) }, fields[at].ty, b.len);
        @memcpy(cols[at + 1 ..], b.columns[kept.len..]);
        for (cols, fields) |*c, f| c.ty = f.ty;
        return .{ .schema = self.out.out, .columns = cols, .len = b.len };
    }

    fn same(a: std.mem.Allocator, v: op.Value, ty: types.Type, n: usize) !column.Column {
        var bd = try column.Builder.initCapacity(a, ty, n);
        for (0..n) |_| try bd.append(v);
        return bd.finish();
    }
};

/// Some groups of a set, to be written.
pub const Unit = struct { groups: GroupSet, set: usize };

/// The sets' groups made of the merged partitions, and what holds them.
pub const Made = struct {
    units: []const Unit,
    tasks: []Task,

    pub fn deinit(self: *Made) void {
        for (self.tasks) |*t| t.mem.deinit();
    }

    pub fn bytes(self: *const Made) usize {
        var n: usize = 0;
        for (self.tasks) |*t| n += t.mem.queryCapacity();
        return n;
    }
};

/// One share of one set, or, with no share to make, a partition of the set of all the
/// keys to settle.
const Task = struct {
    set: usize,
    keeps: []const bool = &.{},
    share: usize = 0,
    of: usize = 1,
    mem: std.heap.ArenaAllocator = .init(pagecache.process),
    merge: ?GroupMerge = null,
};

const Ctx = struct {
    parts: []const *GroupMerge,
    aggs: []const op.Aggregate.Agg,
    tasks: []Task,
    queue: WorkQueue,
};

/// Every set of `r` out of `parts`, the lanes' merged partitions with their DISTINCT
/// values still apart. The partitions are read by every set's task at once, and only
/// then settled, as a result may put its group's values in another order.
pub fn make(arena: std.mem.Allocator, r: Roll, parts: []const *GroupMerge, aggs: []const op.Aggregate.Agg, threads: usize) !Made {
    var groups: usize = 0;
    for (parts) |p| groups += p.set.len;
    var whole: ?usize = null;
    var tasks = std.array_list.Managed(Task).init(arena);
    for (r.rolls.sets, 0..) |set, i| {
        const keep = try r.keeps(arena, i);
        if (whole == null and std.mem.indexOfScalar(bool, keep, false) == null) {
            whole = i;
            continue;
        }
        const of = if (set.len == 0 or groups < share_min) 1 else @min(threads, 16);
        for (0..of) |k| try tasks.append(.{ .set = i, .keeps = keep, .share = k, .of = of });
    }
    var out = Made{ .units = &.{}, .tasks = tasks.items };
    errdefer out.deinit();
    var ctx = Ctx{ .parts = parts, .aggs = aggs, .tasks = out.tasks, .queue = .{ .nitems = out.tasks.len } };
    _ = try parallel.spawnJoin(arena, @min(threads, @max(out.tasks.len, 1)), dispatchWorker(Ctx, roll), &ctx);
    if (ctx.queue.failure()) |e| return e;

    var units = std.array_list.Managed(Unit).init(arena);
    if (whole) |i| {
        var sctx = Ctx{ .parts = parts, .aggs = aggs, .tasks = &.{}, .queue = .{ .nitems = parts.len } };
        _ = try parallel.spawnJoin(arena, @min(threads, @max(parts.len, 1)), dispatchWorker(Ctx, settle), &sctx);
        if (sctx.queue.failure()) |e| return e;
        for (parts) |p| try units.append(.{ .groups = try p.result(), .set = i });
    }
    for (out.tasks) |*t| if (t.merge) |*m| try units.append(.{ .groups = try m.result(), .set = t.set });
    out.units = units.items;
    return out;
}

fn roll(ctx: *Ctx, i: usize) !void {
    const t = &ctx.tasks[i];
    for (ctx.parts) |p| {
        if (t.merge == null) {
            var like = p.set;
            like.pairs = p.pairs;
            t.merge = try GroupMerge.init(t.mem.allocator(), &like, ctx.aggs);
            t.merge.?.own = true;
        }
        try op.Aggregate.roll.into(&t.merge.?, p, .{ .keeps = t.keeps, .share = t.share, .of = t.of });
    }
    if (t.merge) |*m| {
        try m.settle();
        m.deinit();
    }
}

fn settle(ctx: *Ctx, i: usize) !void {
    try ctx.parts[i].settle();
}
