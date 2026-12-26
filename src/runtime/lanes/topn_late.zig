//! A top-N over one Parquet file in two passes: the first ranks its rows by the sort
//! keys, reading only the columns those and the filters use and each row's position in
//! the file; the second reads every column at the positions of the rows that won
//! (`format/parquet/rows.zig`) and runs the stages before the sort over them. A row group
//! of a wide table is then decoded for the rows it gives the answer, not for every row
//! that led for a while.
//!
//! The stages before the sort run again, so none may hold a volatile function. They are
//! filters and at most one select, last, of named columns and expressions.

const std = @import("std");
const Env = @import("../env.zig").Env;
const MemSource = @import("../env.zig").MemSource;
const Morsels = @import("morsels.zig").Morsels;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const chainAt = @import("../plan.zig").chainAt;
const chainOps = @import("../plan.zig").chainOps;
const exprNames = @import("../plan.zig").exprNames;
const isVolatile = @import("../pushdown/fold.zig").isVolatile;
const op = @import("../../exec/op.zig");
const pqdecode = @import("../../format/parquet/read.zig");
const schemaPtr = @import("../env.zig").schemaPtr;
const types = @import("../../lang/types.zig");
const TopNShape = @import("shape.zig").TopNShape;

/// The most rows kept that are read again by position: past them a second pass visits
/// most row groups anyway.
const max_rows = 1024;

/// The first pass: its morsels, its stages and the schema they end in, whose last column
/// is the position.
pub const Pass = struct { m: Morsels, stages: []const ast.Stage };

/// The bytes a second pass is to spare of a file read over the network, whose requests
/// for the rows that won wait on the first pass and are answered no sooner for being
/// small: about what comes in while they are.
const remote_spares = 16 << 20;

/// Whether ranking the rows by `ranked` bytes of a file's columns pays for going back to
/// it for the others, `whole` bytes with them.
fn worth(ranked: u64, whole: u64, remote: bool) bool {
    return ranked *| 2 <= whole and (!remote or whole - ranked >= remote_spares);
}

test "worth: a second pass spares half the bytes, and over the network enough of them to pay for the wait" {
    const mb = 1 << 20;
    try std.testing.expect(worth(1 * mb, 3 * mb, false));
    try std.testing.expect(!worth(2 * mb, 3 * mb, false));
    try std.testing.expect(!worth(1 * mb, 3 * mb, true));
    try std.testing.expect(worth(10 * mb, 40 * mb, true));
    try std.testing.expect(!worth(30 * mb, 50 * mb, true));
}

/// The first pass for `shape` over `m`, null when it is not for this query or does not pay
/// (`worth`).
pub fn plan(env: *Env, m: *const Morsels, shape: TopNShape) !?Pass {
    if (m.* != .parquet or shape.joins.len > 0 or shape.lim.count +| shape.lim.offset > max_rows) return null;
    const pq = m.parquet;
    const like = pq.like orelse return null;
    if (pq.layout != null or pq.root != null or like.positions or like.fit != null or pq.keys.len > 0) return null;
    const arena = env.arena;
    var names = std.StringHashMap(void).init(arena);
    var stages = std.array_list.Managed(ast.Stage).init(arena);
    const pos_field = ast.SelectItem{ .field = .{ .parts = try arena.dupe([]const u8, &.{pqdecode.Reader.pos_name}) } };
    var selected = false;
    for (shape.prefix, 0..) |st, i| switch (st.node) {
        .filter => |e| {
            if (isVolatile(e) or !try exprNames(arena, e, &names)) return null;
            try stages.append(st);
        },
        .select => |items| {
            if (i + 1 != shape.prefix.len) return null;
            selected = true;
            var kept = std.array_list.Managed(ast.SelectItem).init(arena);
            for (items) |it| {
                const name = switch (it) {
                    .field => |q| q.last(),
                    .computed => |c| blk: {
                        if (isVolatile(c.expr)) return null;
                        break :blk c.name;
                    },
                    else => return null,
                };
                if (!isKey(shape.srt, name)) continue;
                switch (it) {
                    .field => |q| for (q.parts) |p| try names.put(p, {}),
                    .computed => |c| if (!try exprNames(arena, c.expr, &names)) return null,
                    else => unreachable,
                }
                try kept.append(it);
            }
            try kept.append(pos_field);
            var out = st;
            out.node = .{ .select = kept.items };
            try stages.append(out);
        },
        else => return null,
    };
    if (!selected) for (shape.srt.node.sort.keys) |k| for (k.field.parts) |p| try names.put(p, {});

    var want = std.array_list.Managed([]const u8).init(arena);
    for (like.schema.fields) |f| if (names.contains(f.name)) try want.append(f.name);
    if (want.items.len == 0) return null;
    const first = try pqdecode.Reader.openAgain(arena, like, want.items);
    var ranked: u64 = 0;
    var whole: u64 = 0;
    for (0..like.md.row_groups.len) |gi| {
        ranked +|= first.groupBytes(gi, first.leaves);
        whole +|= like.groupBytes(gi, like.leaves);
    }
    if (!worth(ranked, whole, like.src.coalesces())) {
        first.close();
        return null;
    }
    _ = try first.wantPositions();
    var p = pq;
    p.project = want.items;
    p.src_schema = try schemaPtr(arena, first.schema);
    p.codes_only = &.{};
    p.like = first;
    return .{ .m = .{ .parquet = p }, .stages = stages.items };
}

fn isKey(srt: ast.Stage, name: []const u8) bool {
    for (srt.node.sort.keys) |k| if (std.mem.eql(u8, k.field.last(), name)) return true;
    return false;
}

/// The second pass: `won`, the first's rows in rank order, read whole and through the
/// `prefix` stages, `like` reading the columns they start from. Null when the stages do
/// not answer a row for each, for the caller to run in one pass.
pub fn finish(env: *Env, m: *const Morsels, prefix: []const analyze.Resolved, won: Batch, threads: usize) !?Batch {
    const arena = env.arena;
    const pos = won.column(pqdecode.Reader.pos_name) orelse return null;
    var b = try pqdecode.readRows(arena, m.parquet.like.?, pos.data.i64[0..won.len], threads);
    b.schema = m.schema();
    if (prefix.len == 0) return b;
    var src = MemSource{ .m = .{ .schema = m.schema().*, .batches = &.{b} } };
    var scan = op.Scan{ .src = src.source() };
    const chain = try chainOps(arena, env.errctx, prefix, .{ .scan = &scan });
    const out = try chain.next(arena) orelse return null;
    return if (out.len == won.len) out else null;
}
