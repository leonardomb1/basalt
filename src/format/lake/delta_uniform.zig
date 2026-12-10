//! A Delta table's Iceberg mirror (UniForm, `delta.universalFormat.enabledFormats`
//! naming `iceberg`): after each commit basalt makes, the version it made is
//! written as an Iceberg snapshot in the table's `metadata/`, as Delta's own UniForm
//! conversion writes it, so an Iceberg reader sees the table too. The Iceberg schema
//! is the Delta one with the column mapping's ids as field ids (the files carry
//! them), a list's element and a map's key and value numbered by
//! `delta.columnMapping.nested.ids`; the spec is identity on the Delta partition
//! columns; each live file is a data file, its record count, NULL counts and bounds
//! taken from its Delta statistics. Every snapshot lists the version's files
//! afresh. The conversion is an optimisation the Delta commit does not wait on: one
//! that fails leaves the mirror where it was, and the caller warns.

const std = @import("std");
const Value = @import("../../exec/value.zig").Value;
const msgfmt = @import("../../base/msgfmt.zig");
const delta = @import("delta.zig");
const iw = @import("iceberg_write.zig");
const table = @import("table.zig");

const refuse = table.refuse;

/// Whether `config`'s `delta.universalFormat.enabledFormats` names `iceberg`.
pub fn wanted(formats: ?[]const u8) bool {
    const t = formats orelse return false;
    var it = std.mem.tokenizeAny(u8, t, ", ");
    while (it.next()) |f| if (std.ascii.eqlIgnoreCase(f, "iceberg")) return true;
    return false;
}

/// Writes version `version` of `root`'s Delta table as its Iceberg mirror's
/// current snapshot.
pub fn convert(arena: std.mem.Allocator, root_in: []const u8, version: u64) !void {
    const root = if (std.mem.endsWith(u8, root_in, "/")) root_in else try std.mem.concat(arena, u8, &.{ root_in, "/" });
    const st = try delta.snapshot(arena, root, .{ .version = version }, null);
    if (st.mappingMode() == null) return refuse("{s} keeps an Iceberg mirror, which needs column mapping (`name` or `id`) for its field ids", .{st.name});
    const tree = try std.json.parseFromSliceLeaky(std.json.Value, arena, st.schema_string orelse return refuse("{s} has no schema", .{st.name}), .{});
    var fields = std.json.Array.init(arena);
    var phys_ids: std.StringHashMapUnmanaged(i64) = .empty;
    for (tree.object.get("fields").?.array.items) |f| {
        try fields.append(try field(arena, st.name, f, null));
        const md = f.object.get("metadata").?.object;
        const pn = itext(md.get("delta.columnMapping.physicalName")) orelse f.object.get("name").?.string;
        try phys_ids.put(arena, pn, int(md.get("delta.columnMapping.id")).?);
    }
    var schema = std.json.ObjectMap.init(arena);
    try schema.put("type", .{ .string = "struct" });
    try schema.put("fields", .{ .array = fields });
    const location = std.mem.trimRight(u8, try table.absoluteRoot(arena, root), "/");
    const record = if (std.mem.indexOf(u8, location, "://") != null) location else try std.mem.concat(arena, u8, &.{ "file:", location });
    const files = try arena.alloc(iw.MirrorFile, st.files.count());
    for (files, st.files.values()) |*mf, add| {
        const decoded = try table.percentDecode(arena, add.raw);
        const path = if (std.mem.indexOf(u8, decoded, "://") != null or (decoded.len > 0 and decoded[0] == '/')) decoded else try std.mem.concat(arena, u8, &.{ record, "/", decoded });
        const stats = if (add.stats) |s| std.json.parseFromSliceLeaky(std.json.Value, arena, s, .{}) catch null else null;
        const rows = if (stats) |s| (if (s == .object) int(s.object.get("numRecords")) else null) else null;
        const part = try arena.alloc(Value, st.part_cols.len);
        for (part, st.part_cols) |*v, pc| v.* = try partValue(arena, st, tree, add, pc);
        mf.* = .{
            .path = path,
            .size = add.size orelse 0,
            .rows = rows orelse return refuse("{s}'s file `{s}` has no `numRecords` statistic, which its Iceberg mirror needs", .{ st.name, add.raw }),
            .part = part,
            .nulls = try nullCounts(arena, stats, &phys_ids),
            .lower = try statBounds(arena, stats, "minValues", &phys_ids),
            .upper = try statBounds(arena, stats, "maxValues", &phys_ids),
        };
    }
    _ = try iw.mirror(arena, root, .{ .object = schema }, st.part_cols, files);
}

fn itext(v: ?std.json.Value) ?[]const u8 {
    const x = v orelse return null;
    return if (x == .string) x.string else null;
}

fn int(v: ?std.json.Value) ?i64 {
    const x = v orelse return null;
    return switch (x) {
        .integer => |i| i,
        .string => |s| std.fmt.parseInt(i64, s, 10) catch null,
        else => null,
    };
}

/// A Delta schema field as an Iceberg one: its column mapping id, its logical name,
/// `required` for a non-nullable one, its type converted; `nested_in` the
/// `delta.columnMapping.nested.ids` of its nearest ancestor holding them.
fn field(arena: std.mem.Allocator, name: []const u8, f: std.json.Value, nested_in: ?std.json.ObjectMap) anyerror!std.json.Value {
    const md = (f.object.get("metadata") orelse std.json.Value{ .object = std.json.ObjectMap.init(arena) }).object;
    const id = int(md.get("delta.columnMapping.id")) orelse return refuse("{s}'s field `{s}` has no column mapping id", .{ name, f.object.get("name").?.string });
    const phys = itext(md.get("delta.columnMapping.physicalName")) orelse f.object.get("name").?.string;
    const nested = if (md.get("delta.columnMapping.nested.ids")) |n| (if (n == .object) n.object else nested_in) else nested_in;
    var o = std.json.ObjectMap.init(arena);
    try o.put("id", .{ .integer = id });
    try o.put("name", f.object.get("name").?);
    try o.put("required", .{ .bool = !(if (f.object.get("nullable")) |n| n == .bool and n.bool else true) });
    try o.put("type", try typeOf(arena, name, f.object.get("type").?, phys, nested));
    return .{ .object = o };
}

fn typeOf(arena: std.mem.Allocator, name: []const u8, t: std.json.Value, key: []const u8, nested: ?std.json.ObjectMap) anyerror!std.json.Value {
    if (t == .string) return .{ .string = try primitive(arena, name, t.string) };
    const kind = itext(t.object.get("type")) orelse return refuse("{s} has a type its Iceberg mirror cannot hold", .{name});
    var o = std.json.ObjectMap.init(arena);
    if (std.mem.eql(u8, kind, "struct")) {
        var fs = std.json.Array.init(arena);
        for (t.object.get("fields").?.array.items) |f| try fs.append(try field(arena, name, f, nested));
        try o.put("type", .{ .string = "struct" });
        try o.put("fields", .{ .array = fs });
        return .{ .object = o };
    }
    if (std.mem.eql(u8, kind, "array")) {
        const k = try std.mem.concat(arena, u8, &.{ key, ".element" });
        try o.put("type", .{ .string = "list" });
        try o.put("element-id", .{ .integer = try nestedId(name, nested, k) });
        try o.put("element", try typeOf(arena, name, t.object.get("elementType").?, k, nested));
        try o.put("element-required", .{ .bool = !(if (t.object.get("containsNull")) |n| n == .bool and n.bool else true) });
        return .{ .object = o };
    }
    if (std.mem.eql(u8, kind, "map")) {
        const kk = try std.mem.concat(arena, u8, &.{ key, ".key" });
        const vk = try std.mem.concat(arena, u8, &.{ key, ".value" });
        try o.put("type", .{ .string = "map" });
        try o.put("key-id", .{ .integer = try nestedId(name, nested, kk) });
        try o.put("key", try typeOf(arena, name, t.object.get("keyType").?, kk, nested));
        try o.put("value-id", .{ .integer = try nestedId(name, nested, vk) });
        try o.put("value", try typeOf(arena, name, t.object.get("valueType").?, vk, nested));
        try o.put("value-required", .{ .bool = !(if (t.object.get("valueContainsNull")) |n| n == .bool and n.bool else true) });
        return .{ .object = o };
    }
    return refuse("{s} has a `{s}` column, which its Iceberg mirror cannot hold", .{ name, kind });
}

fn nestedId(name: []const u8, nested: ?std.json.ObjectMap, key: []const u8) !i64 {
    const m = nested orelse return refuse("{s} has a list or map with no `delta.columnMapping.nested.ids`, which its Iceberg mirror numbers its elements by", .{name});
    return int(m.get(key)) orelse refuse("{s} has no nested id `{s}` for its Iceberg mirror", .{ name, key });
}

/// A Delta primitive's Iceberg name.
fn primitive(arena: std.mem.Allocator, name: []const u8, t: []const u8) ![]const u8 {
    const Case = struct { []const u8, []const u8 };
    for ([_]Case{
        .{ "long", "long" },       .{ "integer", "int" },   .{ "short", "int" },             .{ "byte", "int" },
        .{ "float", "float" },     .{ "double", "double" }, .{ "string", "string" },         .{ "binary", "binary" },
        .{ "boolean", "boolean" }, .{ "date", "date" },     .{ "timestamp", "timestamptz" }, .{ "timestamp_ntz", "timestamp" },
    }) |c| if (std.mem.eql(u8, t, c[0])) return c[1];
    if (std.mem.startsWith(u8, t, "decimal(")) {
        const inner = t["decimal(".len .. t.len - 1];
        const comma = std.mem.indexOfScalar(u8, inner, ',') orelse return refuse("{s} has a malformed `{s}`", .{ name, t });
        return msgfmt.allocPrint(arena, "decimal({s}, {s})", .{ std.mem.trim(u8, inner[0..comma], " "), std.mem.trim(u8, inner[comma + 1 ..], " ") });
    }
    return refuse("{s} has a `{s}` column, which its Iceberg mirror cannot hold", .{ name, t });
}

/// File `add`'s value of partition column `col` (a field of schema `tree`), typed
/// as the column is; its key in the log is its physical name.
fn partValue(arena: std.mem.Allocator, st: *const delta.State, tree: std.json.Value, add: delta.Add, col: []const u8) !Value {
    const parts = add.parts orelse return .null;
    if (parts != .object) return .null;
    const f = for (tree.object.get("fields").?.array.items) |x| {
        if (std.mem.eql(u8, x.object.get("name").?.string, col)) break x;
    } else return .null;
    const md = f.object.get("metadata");
    const key = (if (md) |m| (if (m == .object) itext(m.object.get("delta.columnMapping.physicalName")) else null) else null) orelse col;
    const raw = parts.object.get(key) orelse parts.object.get(col) orelse return .null;
    const text = itext(raw) orelse return .null;
    const ty = try delta.tableType(arena, st.name, col, f.object.get("type").?);
    return @import("../../exec/eval/cast.zig").castValueTyped(arena, .{ .string = text }, ty) catch .null;
}

fn nullCounts(arena: std.mem.Allocator, stats: ?std.json.Value, ids: *const std.StringHashMapUnmanaged(i64)) ![]const iw.Pair {
    const s = stats orelse return &.{};
    const nc = (if (s == .object) s.object.get("nullCount") else null) orelse return &.{};
    if (nc != .object) return &.{};
    var out = std.array_list.Managed(iw.Pair).init(arena);
    var it = nc.object.iterator();
    while (it.next()) |kv| if (ids.get(kv.key_ptr.*)) |id| if (int(kv.value_ptr.*)) |n| try out.append(.{ .id = @intCast(id), .n = n });
    return out.items;
}

fn statBounds(arena: std.mem.Allocator, stats: ?std.json.Value, key: []const u8, ids: *const std.StringHashMapUnmanaged(i64)) ![]const iw.MirrorBound {
    const s = stats orelse return &.{};
    const m = (if (s == .object) s.object.get(key) else null) orelse return &.{};
    if (m != .object) return &.{};
    var out = std.array_list.Managed(iw.MirrorBound).init(arena);
    var it = m.object.iterator();
    while (it.next()) |kv| {
        const id = ids.get(kv.key_ptr.*) orelse continue;
        const v: Value = switch (kv.value_ptr.*) {
            .integer => |i| .{ .int = i },
            .float => |f| .{ .float = f },
            .string => |t| .{ .string = t },
            .number_string => |t| .{ .string = t },
            .bool => |b| .{ .bool = b },
            else => continue,
        };
        try out.append(.{ .id = @intCast(id), .value = v });
    }
    return out.items;
}

test "delta_uniform: enabledFormats names iceberg among others" {
    try std.testing.expect(wanted("iceberg"));
    try std.testing.expect(wanted("hudi, ICEBERG"));
    try std.testing.expect(!wanted("hudi"));
    try std.testing.expect(!wanted(null));
}
