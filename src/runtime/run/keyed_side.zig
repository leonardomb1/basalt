//! A join's Parquet right side read for the left side's keys before the join runs. As
//! written the join holds such a side whole but the row groups no left key falls in,
//! and past `--op-memory` it spills it; the lanes, which know no left key yet as they
//! index it, then read it again on one thread, as they do when a sort or a window after
//! the join keeps the pipeline serial (`path.choose`).
//!
//! The left side is read into memory first, once, while it stays as small as a serial
//! join's read-ahead (`op.default_prefetch_rows`), as its size tells or, under a filter,
//! the share of its first rows that pass; and under a filter up to `max_left_rows` where
//! the join does not turn around (`plan/joinorder.zig`), which reads the right side once
//! and holds none of it. Of a chain of joins each is taken in turn, what the joins before
//! it leave being the next one's left side. The right side is then run as a semi
//! join on its keys, on the lanes when there are any, skipping the row groups that hold
//! none of them (`lanes/join.zig` `narrowMorsels`), and only the rows some left row
//! matches are held. The join then runs as written over the two sides in memory. One
//! rule at every `-j`: where `-j 1` spilled what `-j 8` did not, their rows came in two
//! orders.
//!
//! The rows the join emits, and their order, are the written join's: a right row no
//! left row matches is never emitted by the kinds taken here (`keypush.rightMayNarrow`),
//! both sides keep their file's order and count for the rows they were estimated at
//! (`Materialized.stands_for`), so the join order chosen is the one a serial run
//! chooses, and `NOT IN`, which a null on its right side
//! decides, is left alone, as is a join under `WITH (key_pushdown = false)`. A lane
//! aggregate over the join is left alone too: it holds the left side and streams the
//! right one already (`lanes/join.zig` `flipFirstJoin`).

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Env = env_mod.Env;
const RunOptions = env_mod.RunOptions;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const column = @import("../../exec/column.zig");
const env_mod = @import("../env.zig");
const estimate = @import("../plan/estimate.zig");
const joinorder = @import("../plan/joinorder.zig");
const keypush = @import("../plan/keypush.zig");
const changes = @import("../connect/changes.zig");
const classifyLaneShape = @import("../lanes/shape.zig").classify;
const narrowHead = @import("../lanes/join.zig").narrowHead;
const parquetSplit = @import("../lanes/sources.zig").parquetSplit;
const passingRows = @import("../lanes/sources.zig").passingRows;
const msgfmt = @import("../../base/msgfmt.zig");
const op = @import("../../exec/op.zig");
const output = @import("output.zig");
const plan = @import("../plan.zig");
const profileKey = @import("../../exec/profile.zig").keyOf;
const types = @import("../../lang/types.zig");

/// The right side's rows from which reading it for the keys first is worth a run of
/// its own.
const min_rows: u64 = 1 << 16;

/// The right side's rows from which holding them all costs more than sampling the left
/// side's filter, holding what passes and reading the right side for its keys.
const costly_rows: u64 = if (@import("builtin").is_test) 1 << 17 else 1 << 22;

/// The most rows of a filtered left side held for its keys, where the join would hold the
/// right side whole otherwise.
const max_left_rows: u64 = 8 << 20;

/// The pipeline over the two sides held in memory, which `drop` lets go of once it ran.
pub const Keyed = struct {
    stages: []const ast.Stage,
    rows: *std.heap.ArenaAllocator,
    names: [3][]const u8,

    pub fn drop(self: *const Keyed, env: *Env) void {
        forget(env, &self.names);
        self.rows.deinit();
    }
};

fn forget(env: *Env, names: []const []const u8) void {
    for (names) |n| {
        _ = env.materialized.remove(n);
        _ = env.bindings.remove(n);
    }
}

/// `stages` (filters already at the reads they narrow, the write last) with their first
/// join's sides held in memory, the right one cut to the left one's keys; null when the
/// pipeline is to run as it stands. A left side past its limits, or right rows past the
/// join's memory, are dropped and leave it as it stands too.
pub fn apply(env: *Env, opts: RunOptions, stages: []const ast.Stage, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!?Keyed {
    if (env.out_order_free) return null;
    switch (stages[0].node) {
        .read => |rd| if (rd.form != .path or changes.asked(stages[0].hints)) return null,
        .ref => |name| if (!env.materialized.contains(name)) return null,
        else => return null,
    }
    if (classifyLaneShape(stages)) |s| if (s == .sink) return null;
    const ji = (try joinToKey(env, stages)) orelse return null;
    const st = stages[ji];
    const j = st.node.join;
    const right = try plan.rightStagesFor(env, j, stages[ji + 1 .. stages.len - 1]);
    const right_est = estimate.ofSide(env, right);
    const right_rows = right_est.rows orelse return null;
    const left_est = estimate.ofSide(env, stages[0..ji]);
    const small = @min(op.default_prefetch_rows, right_rows / joinorder.flip_ratio);
    const large = @min(max_left_rows, right_rows / joinorder.flip_ratio);
    const turns = joinorder.flippable(st) and joinorder.orderFreeIn(env, stages[ji + 1 ..]) and joinorder.decide(left_est, right_est, try plan.joinSpillAt(env, st.hints)) != null;
    const cap = if (left_est.rows) |n| blk: {
        if (n <= small) break :blk small;
        if (right_rows < costly_rows) return null;
        const passing = (try passingLeft(env, opts, stages[0..ji], n)) orelse return null;
        if (passing > small and (turns or passing > large)) return null;
        break :blk if (passing > small) large else small;
    } else if (stages[0].node == .ref) large else return null;

    const rows = try env.arena.create(std.heap.ArenaAllocator);
    rows.* = .init(env.gpa);
    var held = Keyed{ .stages = &.{}, .rows = rows, .names = undefined };
    for (&held.names, [_][]const u8{ "left", "keys", "right" }) |*n, what|
        n.* = try msgfmt.allocPrint(env.arena, "__keyed_{s}_{x}", .{ what, @intFromPtr(stages.ptr) });
    var done = false;
    defer if (!done) held.drop(env);
    const cache = env.scan_cache;
    env.scan_cache = null;
    defer env.scan_cache = cache;

    const left = try env.arena.dupe(ast.Stage, stages[0..ji]);
    if (left[0].hints.len == 0) left[0] = try narrowHead(env, left[0], stages[1 .. stages.len - 1]);
    const lm = (try hold(env, opts, left, held.names[0], left_est, .{ .rows = cap, .bytes = @max(op.default_prefetch_bytes, env.op_memory / 8) }, rows, lanes_used, batch_arena)) orelse return null;
    const semi = (try semiOnKeys(env, opts, st, lm, right, held.names[1], stages[0].pos)) orelse return null;
    const cut = try std.mem.concat(env.arena, ast.Stage, &.{ right, &.{.{ .node = .{ .join = semi }, .pos = st.pos }} });
    const side = if (j.alias.len > 0) j.alias else j.binding;
    if (env.profile) |p| {
        const scope = output.enterScope(env, held.names[2]);
        defer output.leaveScope(env, scope);
        try p.describe(profileKey(stages[0].pos), .scan, "the left side's keys, in memory");
    }
    if (try hold(env, opts, cut, held.names[2], right_est, .{ .bytes = try plan.joinSpillAt(env, st.hints) }, rows, lanes_used, batch_arena) == null) {
        env.log.log(.debug, "the rows of `{s}` that match the left side are past the join's memory; it runs as written", .{side});
        return null;
    }
    try output.notePrelude(env, try msgfmt.allocPrint(env.arena, "the rows of `{s}` with the left side's keys", .{side}), right[0].pos);
    if (env.profile) |p| try p.describe(profileKey(stages[0].pos), .scan, "the left side, in memory");

    const out = try env.arena.dupe(ast.Stage, stages[ji - 1 ..]);
    out[0] = .{ .node = .{ .ref = held.names[0] }, .pos = stages[0].pos };
    out[1].node.join.binding = held.names[2];
    out[1].node.join.alias = side;
    out[1].node.join.right_filter = null;
    held.stages = out;
    done = true;
    return held;
}

/// Whether the right side `right` of the join `st` is one this reads for the left
/// side's keys, once the left side is known to be small: a large Parquet file or table
/// under a join that takes keys.
pub fn reads(env: *Env, st: ast.Stage, right: []const ast.Stage) !bool {
    if (keypush.disabled(st.hints) or !keypush.rightMayNarrow(st.node.join)) return false;
    if (!try keypush.parquetSide(env, right) or right[0].hints.len > 0) return false;
    return (estimate.ofSide(env, right).rows orelse 0) >= min_rows;
}

/// The join of `stages` whose right side is to be read for the keys before it: the first,
/// or, over a head in memory, one after joins with sides in memory too, as those this
/// read already are. So each large file of a chain is read for the few rows the joins
/// before it leave.
fn joinToKey(env: *Env, stages: []const ast.Stage) !?usize {
    const held = stages[0].node == .ref;
    for (stages[1 .. stages.len - 1], 1..) |st, i| {
        if (st.node != .join) {
            if (!analyze.isMap(st.node, false)) return null;
            continue;
        }
        const right = try plan.rightStagesFor(env, st.node.join, stages[i + 1 .. stages.len - 1]);
        if (try reads(env, st, right)) return i;
        if (!held or right.len == 0 or right[0].node != .ref or !env.materialized.contains(right[0].node.ref)) return null;
    }
    return null;
}

/// The rows that the filters of the left side `left`, a read of `rows`, are likely to
/// leave, going by the first it reads; null for one that filters none.
fn passingLeft(env: *Env, opts: RunOptions, left: []const ast.Stage, rows: u64) !?u64 {
    if (left[0].node != .read) return null;
    for (left[1..]) |st| {
        if (st.node == .filter) break;
    } else return null;
    const w = ast.Write{ .connector = "", .form = null, .target = "", .mode = .append };
    return try passingRows(env, left, w, opts, rows, op.default_prefetch_rows);
}

/// Where the first join of `stages` is, past filters and selects alone.
pub fn firstJoin(stages: []const ast.Stage) ?usize {
    for (stages, 0..) |st, i| {
        if (st.node == .join) return i;
        if (!analyze.isMap(st.node, false)) return null;
    }
    return null;
}

const Limits = struct { rows: ?u64 = null, bytes: u64 };

/// `stages`, estimated at `est`, run into memory in `arena` and bound to `name`; null
/// past `lim`.
fn hold(env: *Env, opts: RunOptions, stages: []const ast.Stage, name: []const u8, est: estimate.Estimate, lim: Limits, arena: *std.heap.ArenaAllocator, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) !?env_mod.Materialized {
    const a = arena.allocator();
    var ms = env_mod.MemSink{ .arena = a, .batches = std.array_list.Managed(Batch).init(a), .cap_rows = lim.rows, .cap_bytes = lim.bytes, .keep_rels = true };
    output.runInto(env, opts, stages, name, lanes_used, batch_arena, &ms) catch |e| {
        if (e != error.PastMemCap) return e;
        return null;
    };
    const m = env_mod.Materialized{ .schema = ms.schema, .batches = ms.batches.items, .stands_for = est };
    try bind(env, name, m, stages[0].pos);
    return m;
}

fn bind(env: *Env, name: []const u8, m: env_mod.Materialized, pos: ast.Pos) !void {
    const one = try env.arena.dupe(ast.Stage, &.{.{ .node = .{ .ref = name }, .pos = pos }});
    try env.bindings.put(name, .{ .stages = one, .pos = pos });
    try env.materialized.put(env.arena, name, m);
}

/// The semi join that keeps, of the right side `right` of the join `st`, the rows
/// whose key one of the left rows `left` holds, the keys bound to `name` at `pos`;
/// null when no key is a column of the right side, and for a join that does not
/// resolve, which its plan then says. A pair whose right key the join computes is left
/// out: fewer pairs only keep more rows.
fn semiOnKeys(env: *Env, opts: RunOptions, st: ast.Stage, left: env_mod.Materialized, right: []const ast.Stage, name: []const u8, pos: ast.Pos) !?ast.Join {
    const arena = env.arena;
    const j = st.node.join;
    const w = ast.Write{ .connector = "", .form = null, .target = "", .mode = .append };
    const scan = env.scan;
    env.scan = null;
    defer env.scan = scan;
    const m = (try parquetSplit(env, right[0].node.read, right[0].hints, right[1..], w, opts)) orelse return null;
    const right_schema = (try plan.chainAt(env, m.schema().*, right[1..])).out.*;
    var ad = analyze.Diag{};
    const jr = analyze.resolveJoin(arena, left.schema, right_schema, j, env.params_expr, &ad) catch |e|
        return if (e == error.OutOfMemory) e else null;

    var lks = std.array_list.Managed(usize).init(arena);
    var lnames = std.array_list.Managed(ast.QualName).init(arena);
    var rnames = std.array_list.Managed(ast.QualName).init(arena);
    var fields = std.array_list.Managed(types.Schema.Field).init(arena);
    for (jr.plan.lks, jr.plan.rks) |lk, rk| {
        if (rk >= right_schema.fields.len) continue;
        const rname = right_schema.fields[rk].name;
        const kname = try msgfmt.allocPrint(arena, "k{d}", .{lks.items.len});
        try lks.append(lk);
        try lnames.append(.{ .parts = try arena.dupe([]const u8, &.{rname}) });
        try rnames.append(.{ .parts = try arena.dupe([]const u8, &.{kname}) });
        try fields.append(.{ .name = kname, .ty = jr.left.out.fields[lk].ty });
    }
    if (lks.items.len == 0) return null;

    const schema = try arena.create(types.Schema);
    schema.* = .{ .fields = fields.items };
    var src = env_mod.MemSource{ .m = left };
    var head = op.Scan{ .src = src.source() };
    const chain = try plan.chainOps(arena, env.errctx, jr.left.recs, .{ .scan = &head });
    var batches = std.array_list.Managed(Batch).init(arena);
    while (try chain.next(arena)) |b| {
        const ks = try arena.alloc(column.Column, lks.items.len);
        for (ks, lks.items) |*c, lk| c.* = b.columns[lk];
        try batches.append(.{ .schema = schema, .columns = ks, .len = b.len });
    }
    try bind(env, name, .{ .schema = schema.*, .batches = batches.items }, pos);

    const pins = try arena.alloc(ast.KeyPin, lks.items.len);
    @memset(pins, .{ .left = true, .right = true });
    return .{ .kind = .semi, .binding = name, .alias = name, .left_keys = lnames.items, .right_keys = rnames.items, .pins = pins };
}
