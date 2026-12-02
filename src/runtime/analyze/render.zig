//! `EXPLAIN`'s text: the plan tree, each stage's schema, what a source is sent, and
//! the physical shape a pipeline runs in.

const Plan = @import("../analyze.zig").Plan;
const azure = @import("../../store/azure.zig");
const s3 = @import("../../store/s3.zig");
const sftp = @import("../../store/sftp.zig");
const smb = @import("../../store/smb.zig");
const std = @import("std");
const platform = @import("../../base/platform.zig");
const scope = @import("../../lang/scope.zig");
const types = @import("../../lang/types.zig");
const targets = @import("targets.zig");
const mem_lane_rows = @import("../path.zig").mem_lane_rows;
const formats = @import("../../format/formats.zig");
const FileFormat = @import("targets.zig").FileFormat;
const Diag = @import("../analyze.zig").Diag;
const Stage = @import("../analyze.zig").Stage;
const Output = @import("../analyze.zig").Output;
const Source = @import("../analyze.zig").Source;
const Physical = @import("../analyze.zig").Physical;
const op = @import("../../exec/op.zig");
const analyze = @import("../analyze.zig").analyze;
const parse = @import("../analyze.zig").parse;

/// The plan as `EXPLAIN ANALYZE` lays it out, without the figures: a summary naming
/// the sink and the path, then the operators as a tree, root first and source
/// deepest, numbered in the order they print, each with its SQL and the schema it
/// yields. The path is the one the run takes (`path.choose`); what only the source
/// or the file can settle prints as the condition that would keep it serial.
pub fn render(plan: Plan, w: anytype) !void {
    var aw = std.Io.Writer.Allocating.init(platform.pages);
    defer aw.deinit();
    try renderRaw(plan, &aw.writer);
    try writeShown(w, aw.written());
}

/// `text` without the NUL that starts a hidden column's name (`Changes.seq_col`
/// and the like), which a terminal shows as nothing or garbage, and with each
/// included file's names as the file wrote them (`lang/scope.zig`).
pub fn writeShown(w: anytype, text: []const u8) !void {
    var start: usize = 0;
    var i: usize = 0;
    while (i < text.len) {
        const skip: ?usize = if (text[i] == 0) 1 else scope.prefixAt(text, i);
        if (skip) |n| {
            try w.writeAll(text[start..i]);
            i += n;
            start = i;
            continue;
        }
        i += 1;
    }
    try w.writeAll(text[start..]);
}

fn renderRaw(plan: Plan, w: *std.Io.Writer) !void {
    for (plan.outputs) |o| {
        try w.writeAll("Summary\n  Sink: ");
        try w.writeAll(sinkKind(o.sink));
        if (o.sink.target.len > 0) try w.print(" {s}", .{o.sink.target});
        try w.print(" ({s})\n  Path: ", .{o.sink.mode});
        try physical(w, o.physical);
        try w.writeAll("\nplan\n");
        var num: usize = 0;
        try stageNode(w, o, o.stages.len, .input, "", true, &num);
    }
}

const Role = enum { input, probe, build };

/// The stage at `i` (counting from 1; 0 is the source) and everything under it.
fn stageNode(w: anytype, o: Output, i: usize, role: Role, prefix: []const u8, last: bool, num: *usize) !void {
    if (i == 0) return sourceNode(w, o.source, role, prefix, last, num);
    const st = o.stages[i - 1];
    const name = if (std.mem.eql(u8, st.kind, "select")) "project" else if (st.asof) "asof join" else if (st.how.len > 0) "nested-loop join" else st.kind;
    try header(w, prefix, last, role, name, st.sql, num);

    var kid_buf: [512]u8 = undefined;
    const kid_prefix = childPrefix(&kid_buf, prefix, last);
    var line_buf: [520]u8 = undefined;
    const line = std.fmt.bufPrint(&line_buf, "{s}│  ", .{kid_prefix}) catch kid_prefix;
    if (st.how.len > 0) try w.print("{s}strategy: {s}\n", .{ line, st.how });
    if (st.asof) try w.print("{s}strategy: the right side's rows by key, each key's sorted by the inequality; a binary search per left row\n", .{line});
    if (st.key_pushdown.len > 0) try w.print("{s}key pushdown: {s}\n", .{ line, st.key_pushdown });
    if (st.join_order.len > 0) try w.print("{s}join order: {s}\n", .{ line, st.join_order });
    try printSchema(w, line, st.out_schema);

    const join = std.mem.eql(u8, st.kind, "join");
    try stageNode(w, o, i - 1, if (join) .probe else .input, kid_prefix, st.right_scan == null, num);
    if (st.right_scan) |rs| {
        try header(w, kid_prefix, true, .build, "scan", rs, num);
        if (st.right_pushdown.len > 0) try w.print("{s}      pushdown: {s}\n", .{ kid_prefix, st.right_pushdown });
    }
}

fn sourceNode(w: anytype, src: Source, role: Role, prefix: []const u8, last: bool, num: *usize) !void {
    var text_buf: [1024]u8 = undefined;
    const text = std.fmt.bufPrint(&text_buf, "{s} {s}", .{ sinkKind(src), src.detail }) catch src.detail;
    try header(w, prefix, last, role, "scan", text, num);
    var kid_buf: [512]u8 = undefined;
    const kid_prefix = childPrefix(&kid_buf, prefix, last);
    if (src.pushdown.len > 0) try w.print("{s}   pushdown: {s}\n", .{ kid_prefix, src.pushdown });
    if (src.schema == null) try w.print("{s}   schema: unresolved\n", .{kid_prefix});
    var line_buf: [520]u8 = undefined;
    try printSchema(w, std.fmt.bufPrint(&line_buf, "{s}   ", .{kid_prefix}) catch kid_prefix, src.schema);
}

fn header(w: anytype, prefix: []const u8, last: bool, role: Role, name: []const u8, text: []const u8, num: *usize) !void {
    num.* += 1;
    try w.print("{s}{s}", .{ prefix, if (last) "└─ " else "├─ " });
    switch (role) {
        .input => {},
        .probe => try w.writeAll("<probe> "),
        .build => try w.writeAll("<build> "),
    }
    try w.print("{s} (#{d})", .{ name, num.* });
    if (text.len > 0) try w.print("  {s}", .{text});
    try w.writeAll("\n");
}

fn childPrefix(buf: []u8, prefix: []const u8, last: bool) []const u8 {
    return std.fmt.bufPrint(buf, "{s}{s}", .{ prefix, if (last) "   " else "│  " }) catch prefix;
}

/// The path in the words `EXPLAIN ANALYZE` names the one it took, each parallel one
/// with what the run may still find that keeps it serial, and a SQL source's chain in
/// the order the run tries it.
fn physical(w: anytype, ph: Physical) !void {
    if (ph.chunk_copy) {
        try w.writeAll("parquet chunk copy, unless a kept column is nested or of a type basalt writes otherwise; else ");
        var rest = ph;
        rest.chunk_copy = false;
        return physical(w, rest);
    }
    if (ph.text.len > 0) return w.writeAll(ph.text);
    if (ph.join_push) {
        try w.writeAll("serial; the join runs in the source, unless a key's type or collation keeps it in the engine (decided at run time); else ");
        var rest = ph;
        rest.join_push = false;
        return physical(w, rest);
    }
    if (ph.prelude) |p| {
        try w.print("{s} read into memory first (", .{p.what});
        try physical(w, p.inner.*);
        try w.writeAll("), then serial");
        if (p.mem.len > 0) try w.print(", or memory parallel {s} from {d} rows", .{ p.mem, mem_lane_rows });
        return;
    }
    switch (ph.path) {
        .serial => try serial(w, ph),
        .union_split => try w.writeAll("union split-parallel, each branch split on its own"),
        .lanes => |l| {
            try w.print("{s} parallel {s}, unless {s}", .{ @tagName(l.source), switch (l.shape) {
                .map => "map",
                .map_join => "map+join",
                .sink => |x| if (x.joins.len > 0) "aggregate over joins" else "aggregate",
                .top_n => "top-n",
                .distinct => "distinct",
                .sort => |x| if (x.srt.node == .window) "window" else "sort",
            }, if (ph.veto.len > 0) ph.veto else "the file cannot be mapped" });
            if (l.shape == .map_join or (l.shape == .sink and l.shape.sink.joins.len > 0)) try w.writeAll(" and its first join does not turn around to hold it");
            if (ph.keys_serial) try w.print(" or the file is under {d} MB, so the join's SQL side takes its keys", .{op.default_prefetch_bytes >> 20});
            if (l.shape == .map_join or (l.shape == .sink and l.shape.sink.joins.len > 0)) try w.writeAll(" or the join's build side is past --op-memory");
            if (l.shape == .sink) try w.writeAll(" or its partials pass --op-memory");
        },
        .sql => |s| {
            if (s.whole_agg != null) {
                try w.print("serial; the aggregate runs in the source, unless part of the WHERE has no {s} SQL; else ", .{ph.sql_kind});
            } else if (s.top_n) if (ph.top_n) |t| {
                try w.print("serial; ORDER BY ... LIMIT runs in the source ({s} at most {d} rows)", .{ if (t.sorted) "sorts" else "reads", t.rows });
                if (t.sorted) try w.print(", unless a sort key is text, which {s} orders by collation", .{ph.sql_kind});
                try w.writeAll("; else ");
            };
            const what = switch (s.split) {
                .none => return serial(w, ph),
                .map => "",
                .agg => " aggregate",
                .map_join => " map+join",
            };
            try w.print("{s} split-parallel{s}{s}, unless ", .{ ph.sql_kind, what, if (ph.sink_parallel) " with a per-lane sink" else "" });
            try w.writeAll(if (ph.split_forced)
                "the key holds fewer than two values"
            else if (std.mem.eql(u8, ph.sql_kind, "postgres"))
                "the table is under 200K rows (before PostgreSQL 14: has no integer, date or uuid key or is under 2M rows)"
            else
                "the table has no integer, date or uuid key or under 2M rows");
            if (s.split == .map_join) try w.writeAll(" or the join's build side is past --op-memory");
        },
    }
}

fn serial(w: anytype, ph: Physical) !void {
    try w.writeAll("serial");
    if (ph.has_breaker) try w.writeAll(" (has breaker, materializes)");
    if (ph.one_lane_turn) try w.writeAll(", unless the filter on its head leaves few rows: then they are read into memory first and its first join turned around");
}

/// Why `APPEND` cannot be honoured for a file target, or null: a parquet footer is
/// written last, a block blob is committed whole, and a server file is renamed into
/// place. Shared with the runtime planner.
pub fn appendUnsupported(target: []const u8, explicit: ?FileFormat) ?[]const u8 {
    if (azure.isUrl(target) or s3.isUrl(target)) return "an object-store blob is replaced on write, never extended";
    if (sftp.isUrl(target) or smb.isUrl(target)) return "a file on a server is written to `name.part` and renamed over the target once complete, never extended";
    return formats.of(explicit orelse targets.formatOfPath(target) orelse .csv).write.append_refused;
}

/// Every file sink runs on the `csv` connector, so the format is named from the target.
pub fn sinkKind(node: anytype) []const u8 {
    const path = if (@hasField(@TypeOf(node), "target")) node.target else node.detail;
    if (@hasField(@TypeOf(node), "format")) if (node.format) |f| return f;
    if (std.mem.eql(u8, node.connector, "csv")) if (targets.formatOfPath(path)) |f| return @tagName(f);
    return node.connector;
}

/// The columns a node yields, on one line under it.
fn printSchema(w: anytype, line: []const u8, schema: ?types.Schema) !void {
    const sch = schema orelse return;
    try w.print("{s}schema: ", .{line});
    for (sch.fields, 0..) |f, i| {
        if (i > 0) try w.writeAll("  ");
        try w.print("{s}:{s}{s}", .{ f.name, @tagName(f.ty.kind), if (f.ty.nullable) "?" else "" });
    }
    try w.writeAll("\n");
}

test "analyze: EXPLAIN shows the WHERE a join's right side sends, under the join" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = Diag{};
    const plan = try analyze(a, try parse(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');
        \\CREATE FUNCTION active(flag INT) RETURNS TABLE AS SELECT cid, name AS nm FROM pg.customers WHERE active = $flag;
        \\LOAD INTO '/tmp/x.csv' AS SELECT o.id, c.nm FROM pg.orders o JOIN active(1) c ON o.cid = c.cid;
    ), &diag);
    var join: ?Stage = null;
    for (plan.outputs[0].stages) |st| {
        if (std.mem.eql(u8, st.kind, "join")) join = st;
    }
    try std.testing.expectEqualStrings("(\"active\" = 1)", join.?.right_pushdown);
    var out = std.Io.Writer.Allocating.init(a);
    try render(plan, &out.writer);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "<build> scan (#") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "postgres table customers (via binding __tvf") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "pushdown: (\"active\" = 1)") != null);
}

test "analyze: EXPLAIN names an ASOF join with its keys and its inequality, the left value first" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag = Diag{};
    const plan = try analyze(a, try parse(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', user = 'u', password = 'p', database = 'd');
        \\LOAD INTO '/tmp/x.csv' AS WITH s AS (SELECT emp, since, salary FROM pg.salaries)
        \\SELECT e.emp, s.salary FROM pg.employees e ASOF LEFT JOIN s ON e.emp = s.emp AND s.since <= e.admitted;
    ), &diag);
    var out = std.Io.Writer.Allocating.init(a);
    try render(plan, &out.writer);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "asof join (#2)  left on emp = emp and admitted >= since") != null);
    try std.testing.expect(std.mem.indexOf(u8, out.written(), "strategy: the right side's rows by key") != null);
}
