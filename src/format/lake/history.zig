//! A lake table's history, read as `FROM table_history('folder/')`, as Spark's
//! `DESCRIBE HISTORY` and Iceberg's `history` and `snapshots` tables give it: one row
//! per version, the newest first. A Delta table's are the commits its log still
//! holds (a commit the log cleanup removed is gone, as it is for Spark), each from
//! its `commitInfo`: its in-commit timestamp, or else the commit's own; its
//! operation, parameters and engine. An Iceberg table's are the snapshots its
//! metadata keeps, each with its parent and its summary. `current` marks the
//! version a read of the table takes.

const std = @import("std");
const sorting = @import("../../base/sorting.zig");
const types = @import("../../lang/types.zig");
const column = @import("../../exec/column.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Value = @import("../../exec/value.zig").Value;
const driver = @import("../../exec/driver.zig");
const folder = @import("../../store/folder.zig");
const delta = @import("delta.zig");
const catalog = @import("iceberg_catalog.zig");
const iw = @import("iceberg_write.zig");
const itypes = @import("iceberg_types.zig");
const table = @import("table.zig");

const refuse = table.refuse;

const int_ty = types.Type.init(.int).asNullable();
const str_ty = types.Type.init(.string).asNullable();

pub const fields = [_]types.Schema.Field{
    .{ .name = "version", .ty = int_ty },
    .{ .name = "snapshot_id", .ty = int_ty },
    .{ .name = "parent_id", .ty = int_ty },
    .{ .name = "timestamp", .ty = types.Type.init(.timestamp).asNullable() },
    .{ .name = "operation", .ty = str_ty },
    .{ .name = "parameters", .ty = str_ty },
    .{ .name = "engine", .ty = str_ty },
    .{ .name = "current", .ty = types.Type.init(.bool).asNullable() },
};

const Row = struct {
    version: ?i64,
    snapshot: ?i64 = null,
    parent: ?i64 = null,
    ms: ?i64,
    operation: ?[]const u8,
    parameters: ?[]const u8,
    engine: ?[]const u8,
    current: bool,
};

/// The table `target` names: a folder, or `conn.ns.table` of an Iceberg catalog
/// connection.
pub fn open(arena: std.mem.Allocator, gpa: std.mem.Allocator, target_in: []const u8) !driver.Source {
    const target = try catalogUrl(arena, target_in);
    const found = (try table.detect(arena, target)) orelse return refuse("`{s}` holds no Delta or Iceberg table, whose history `table_history` reads", .{target_in});
    const rows = switch (found.kind) {
        .delta => try deltaRows(arena, target),
        .iceberg => try icebergRows(arena, target),
    };
    try sorting.stable(Row, arena, rows, {}, struct {
        fn lt(_: void, x: Row, y: Row) bool {
            return (x.ms orelse 0) > (y.ms orelse 0) or ((x.ms orelse 0) == (y.ms orelse 0) and (x.version orelse 0) > (y.version orelse 0));
        }
    }.lt);
    const s = try gpa.create(Source);
    s.* = .{ .gpa = gpa, .batch = try batchOf(arena, rows) };
    return s.source();
}

/// `conn.ns.table` of a declared Iceberg or Unity Catalog connection as the path a
/// read of it takes; any other target as it is.
fn catalogUrl(arena: std.mem.Allocator, t: []const u8) ![]const u8 {
    if (std.mem.indexOfScalar(u8, t, '/') != null) return t;
    const dot = std.mem.indexOfScalar(u8, t, '.') orelse return t;
    const unity = @import("unity_catalog.zig");
    const scheme = if (catalog.known(t[0..dot])) catalog.scheme else if (unity.known(t[0..dot])) unity.scheme else return t;
    const rest = try arena.dupe(u8, t[dot + 1 ..]);
    std.mem.replaceScalar(u8, rest, '.', '/');
    return std.mem.concat(arena, u8, &.{ scheme, t[0..dot], "/", rest, "/" });
}

fn deltaRows(arena: std.mem.Allocator, target: []const u8) ![]Row {
    const unity = @import("unity_catalog.zig");
    const root_in = if (unity.isUrl(target)) try unity.rootOf(arena, target) else target;
    const root = if (std.mem.endsWith(u8, root_in, "/")) root_in else try std.mem.concat(arena, u8, &.{ root_in, "/" });
    const log = try std.mem.concat(arena, u8, &.{ root, delta.log_dir });
    var versions = std.array_list.Managed(u64).init(arena);
    for (try folder.listRaw(arena, log)) |u| switch (delta.parseName(folder.below(u, log))) {
        .commit => |v| try versions.append(v),
        else => {},
    };
    var newest: u64 = 0;
    for (versions.items) |v| newest = @max(newest, v);
    const out = try arena.alloc(Row, versions.items.len);
    for (versions.items, out) |v, *r| {
        r.* = .{ .version = @intCast(v), .ms = null, .operation = null, .parameters = null, .engine = null, .current = v == newest };
        const body = try table.readWhole(arena, try std.fmt.allocPrint(arena, "{s}{d:0>20}.json", .{ log, v }));
        var lines = std.mem.tokenizeScalar(u8, body, '\n');
        while (lines.next()) |line| {
            const val = std.json.parseFromSliceLeaky(std.json.Value, arena, line, .{}) catch continue;
            if (val != .object) continue;
            const ci = val.object.get("commitInfo") orelse continue;
            if (ci != .object) continue;
            const o = ci.object;
            r.ms = itypes.int64(o.get("inCommitTimestamp")) orelse itypes.int64(o.get("timestamp"));
            r.operation = itypes.str(o.get("operation"));
            r.engine = itypes.str(o.get("engineInfo"));
            if (o.get("operationParameters")) |p| r.parameters = try std.json.Stringify.valueAlloc(arena, p, .{});
            break;
        }
    }
    return out;
}

fn icebergRows(arena: std.mem.Allocator, target: []const u8) ![]Row {
    const p = try iw.plan(arena, target, .append, .{}, .{ .fields = &.{} });
    const meta = p.meta orelse return &.{};
    const cur = itypes.int64(meta.get("current-snapshot-id"));
    const list = meta.get("snapshots") orelse return &.{};
    if (list != .array) return &.{};
    var out = std.array_list.Managed(Row).init(arena);
    for (list.array.items) |s| {
        if (s != .object) continue;
        const o = s.object;
        const id = itypes.int64(o.get("snapshot-id"));
        var op: ?[]const u8 = null;
        var engine: ?[]const u8 = null;
        var params: ?[]const u8 = null;
        if (o.get("summary")) |sum| if (sum == .object) {
            op = itypes.str(sum.object.get("operation"));
            engine = itypes.str(sum.object.get("engine-name"));
            var rest = try sum.object.clone();
            _ = rest.orderedRemove("operation");
            params = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = rest }, .{});
        };
        try out.append(.{
            .version = itypes.int64(o.get("sequence-number")),
            .snapshot = id,
            .parent = itypes.int64(o.get("parent-snapshot-id")),
            .ms = itypes.int64(o.get("timestamp-ms")),
            .operation = op,
            .parameters = params,
            .engine = engine,
            .current = id != null and cur != null and id.? == cur.?,
        });
    }
    return out.items;
}

fn batchOf(arena: std.mem.Allocator, rows: []const Row) !Batch {
    const schema = try arena.create(types.Schema);
    schema.* = .{ .fields = &fields };
    var bds: [fields.len]column.Builder = undefined;
    for (&bds, fields) |*b, f| b.* = try column.Builder.initCapacity(arena, f.ty, rows.len);
    for (rows) |r| {
        try bds[0].append(opt(r.version));
        try bds[1].append(opt(r.snapshot));
        try bds[2].append(opt(r.parent));
        try bds[3].append(if (r.ms) |ms| .{ .timestamp = ms * 1000 } else .null);
        try bds[4].append(text(r.operation));
        try bds[5].append(text(r.parameters));
        try bds[6].append(text(r.engine));
        try bds[7].append(.{ .bool = r.current });
    }
    const cols = try arena.alloc(column.Column, fields.len);
    for (cols, &bds) |*c, *b| c.* = try b.finish();
    return .{ .schema = schema, .columns = cols, .len = rows.len };
}

fn opt(v: ?i64) Value {
    return if (v) |x| .{ .int = x } else .null;
}

fn text(v: ?[]const u8) Value {
    return if (v) |x| .{ .string = x } else .null;
}

const Source = struct {
    gpa: std.mem.Allocator,
    batch: Batch,
    done: bool = false,

    pub fn source(self: *Source) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn schema(self: *Source) types.Schema {
        return self.batch.schema.*;
    }

    pub fn next(self: *Source, arena: std.mem.Allocator) anyerror!?Batch {
        _ = arena;
        if (self.done or self.batch.len == 0) return null;
        self.done = true;
        return self.batch;
    }

    pub fn close(self: *Source) void {
        self.gpa.destroy(self);
    }

    const vtable = driver.sourceVTable(Source);
};
