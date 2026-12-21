//! Iceberg's types and a manifest's column bounds, held once for the reader:
//!   - `typeOf`, a schema's type (a primitive's name, or a struct, list or map
//!     object) as basalt's, every field nullable as the table's files may hold
//!     NULLs anywhere a schema evolved;
//!   - `nodes`, the same schema as the field ids its Parquet files are read by
//!     (`fit.Mapping` by id), a list's element and a map's key and value included;
//!   - `bound`, a `lower_bounds` / `upper_bounds` entry (Iceberg's single-value
//!     binary serialization) as a value of its column's basalt type, null for a
//!     type whose bounds basalt does not prune by.
//! A UUID and a fixed-length binary are basalt's BYTES, as the Parquet reader reads
//! them; every timestamp is microseconds, a nanosecond one floored (a minimum) or
//! raised (a maximum) to the microsecond so it still bounds the column.

const std = @import("std");
const utf8 = @import("../../base/utf8.zig");
const types = @import("../../lang/types.zig");
const Value = @import("../../exec/value.zig").Value;
const decimal = @import("../../base/decimal.zig");
const dtypes = @import("delta_types.zig");
const fit = @import("../parquet/fit.zig");
const table = @import("table.zig");
const testing = std.testing;

const refuse = table.refuse;

/// A primitive's name as basalt's type, null for one basalt does not read.
pub fn primitive(t: []const u8) ?types.Type {
    const T = types.Type;
    const Case = struct { []const u8, types.TypeKind };
    const cases = [_]Case{
        .{ "boolean", .bool },           .{ "int", .int },                  .{ "long", .int },
        .{ "float", .float },            .{ "double", .float },             .{ "date", .date },
        .{ "time", .time },              .{ "timestamp", .timestamp },      .{ "timestamptz", .timestamp },
        .{ "timestamp_ns", .timestamp }, .{ "timestamptz_ns", .timestamp }, .{ "string", .string },
        .{ "uuid", .bytes },             .{ "binary", .bytes },
    };
    for (cases) |c| if (std.mem.eql(u8, t, c[0])) return T.init(c[1]);
    if (std.mem.startsWith(u8, t, "fixed[") and std.mem.endsWith(u8, t, "]")) {
        _ = std.fmt.parseInt(u32, t["fixed[".len .. t.len - 1], 10) catch return null;
        return T.init(.bytes);
    }
    if (std.mem.eql(u8, t, "unknown")) return T.nullColumn(false);
    if (std.mem.eql(u8, t, "decimal")) return null;
    return dtypes.decimalType(t);
}

/// Schema type `t` (of the column `col` names, in table `name`) as basalt's.
pub fn typeOf(arena: std.mem.Allocator, name: []const u8, col: []const u8, t: std.json.Value, depth: usize) anyerror!types.Type {
    if (depth >= types.max_nesting) return refuse("{s} has a schema nested deeper than {d} levels", .{ name, types.max_nesting });
    switch (t) {
        .string => |s| {
            if (std.mem.eql(u8, s, "variant")) return types.Type.init(.string);
            return primitive(s) orelse
                refuse("{s} has a column `{s}` of type `{s}`, which basalt does not read", .{ name, col, s });
        },
        .object => |o| {
            const kind = str(o.get("type")) orelse "";
            if (std.mem.eql(u8, kind, "struct")) return .{ .kind = .@"struct", .fields = try fields(arena, name, col, t, depth) };
            if (std.mem.eql(u8, kind, "list")) {
                const e = try arena.create(types.Type);
                e.* = (try typeOf(arena, name, col, o.get("element") orelse .null, depth + 1)).asNullable();
                return .{ .kind = .array, .elem = e };
            }
            if (std.mem.eql(u8, kind, "map")) {
                const k = try typeOf(arena, name, col, o.get("key") orelse .null, depth + 1);
                const v = (try typeOf(arena, name, col, o.get("value") orelse .null, depth + 1)).asNullable();
                return .{ .kind = .map, .fields = try arena.dupe(types.Type.Field, &.{ .{ .name = "key", .ty = k }, .{ .name = "value", .ty = v } }) };
            }
            return refuse("{s} has a column `{s}` of type `{s}`, which basalt does not read", .{ name, col, kind });
        },
        else => return refuse("{s} has a column `{s}` with no type", .{ name, col }),
    }
}

/// A struct type's fields as basalt's, each nullable; `col` names the struct.
pub fn fields(arena: std.mem.Allocator, name: []const u8, col: []const u8, t: std.json.Value, depth: usize) anyerror![]const types.Type.Field {
    const list = structFields(t) orelse return refuse("{s} has a schema struct with no fields", .{name});
    const out = try arena.alloc(types.Type.Field, list.len);
    for (list, out) |f, *o| {
        const fname = str(objGet(f, "name")) orelse return refuse("{s} has a schema field with no name", .{name});
        const full = if (col.len == 0) fname else try std.mem.concat(arena, u8, &.{ col, ".", fname });
        o.* = .{ .name = fname, .ty = (try typeOf(arena, name, full, objGet(f, "type") orelse .null, depth + 1)).asNullable() };
    }
    return out;
}

/// The field ids of struct type `t`'s fields, and below them, as the Parquet files
/// carry them: what a `fit.Mapping` by id finds each column by.
pub fn nodes(arena: std.mem.Allocator, name: []const u8, t: std.json.Value, depth: usize) anyerror![]const fit.Mapping.Node {
    const list = structFields(t) orelse return refuse("{s} has a schema struct with no fields", .{name});
    const out = try arena.alloc(fit.Mapping.Node, list.len);
    for (list, out) |f, *o| {
        const fname = str(objGet(f, "name")) orelse return refuse("{s} has a schema field with no name", .{name});
        const id = int32(objGet(f, "id")) orelse return refuse("{s} has a column `{s}` with no field id", .{ name, fname });
        o.* = try node(arena, name, fname, id, objGet(f, "type") orelse .null, depth + 1);
        o.name = fname;
    }
    return out;
}

fn node(arena: std.mem.Allocator, name: []const u8, fname: []const u8, id: i32, t: std.json.Value, depth: usize) anyerror!fit.Mapping.Node {
    if (depth >= types.max_nesting) return refuse("{s} has a schema nested deeper than {d} levels", .{ name, types.max_nesting });
    var n = fit.Mapping.Node{ .physical = fname, .id = id };
    if (t != .object) return n;
    const o = t.object;
    const kind = str(o.get("type")) orelse "";
    if (std.mem.eql(u8, kind, "struct")) {
        n.kind = .@"struct";
        n.children = try nodes(arena, name, t, depth);
    } else if (std.mem.eql(u8, kind, "list")) {
        const eid = int32(o.get("element-id")) orelse return refuse("{s} has a list `{s}` with no element id", .{ name, fname });
        n.kind = .list;
        n.children = try arena.dupe(fit.Mapping.Node, &.{try node(arena, name, fname, eid, o.get("element") orelse .null, depth + 1)});
    } else if (std.mem.eql(u8, kind, "map")) {
        const kid = int32(o.get("key-id")) orelse return refuse("{s} has a map `{s}` with no key id", .{ name, fname });
        const vid = int32(o.get("value-id")) orelse return refuse("{s} has a map `{s}` with no value id", .{ name, fname });
        n.kind = .map;
        n.children = try arena.dupe(fit.Mapping.Node, &.{
            try node(arena, name, fname, kid, o.get("key") orelse .null, depth + 1),
            try node(arena, name, fname, vid, o.get("value") orelse .null, depth + 1),
        });
    }
    return n;
}

/// Type `t` in the shape Delta writes types in (`fields` of `name` and `type`, an
/// array's `elementType`, a map's `keyType` and `valueType`, a primitive's name),
/// which `variant_col` finds a table's variants by: a variant is read as JSON text
/// wherever it sits, shredded or not, as a Delta table's is.
pub fn variantShape(arena: std.mem.Allocator, t: std.json.Value) !std.json.Value {
    if (t != .object) return t;
    const o = t.object;
    const kind = str(o.get("type")) orelse "";
    var out = std.json.ObjectMap.init(arena);
    if (std.mem.eql(u8, kind, "struct")) {
        try out.put("type", .{ .string = "struct" });
        var fs = std.json.Array.init(arena);
        for (structFields(t) orelse &.{}) |f| {
            var fo = std.json.ObjectMap.init(arena);
            try fo.put("name", objGet(f, "name") orelse .null);
            try fo.put("type", try variantShape(arena, objGet(f, "type") orelse .null));
            try fs.append(.{ .object = fo });
        }
        try out.put("fields", .{ .array = fs });
    } else if (std.mem.eql(u8, kind, "list")) {
        try out.put("type", .{ .string = "array" });
        try out.put("elementType", try variantShape(arena, o.get("element") orelse .null));
    } else if (std.mem.eql(u8, kind, "map")) {
        try out.put("type", .{ .string = "map" });
        try out.put("keyType", try variantShape(arena, o.get("key") orelse .null));
        try out.put("valueType", try variantShape(arena, o.get("value") orelse .null));
    } else return t;
    return .{ .object = out };
}

/// Struct type `t`'s fields as a file without field ids names them, by a table's
/// name mapping (`schema.name-mapping.default`: entries of a `field-id`, the
/// `names` a file may give it and, below a struct, list or map, its `fields`):
/// a node per name, so any of them finds the column.
pub fn nameNodes(arena: std.mem.Allocator, name: []const u8, t: std.json.Value, entries: []const std.json.Value, depth: usize) anyerror![]const fit.Mapping.Node {
    var out = std.array_list.Managed(fit.Mapping.Node).init(arena);
    for (structFields(t) orelse return &.{}) |f| {
        const fname = str(objGet(f, "name")) orelse continue;
        const id = int32(objGet(f, "id")) orelse continue;
        const e = entryFor(entries, id) orelse continue;
        const names = objGet(e, "names") orelse continue;
        if (names != .array) continue;
        const shaped = try nameNode(arena, name, objGet(f, "type") orelse .null, e, depth + 1);
        for (names.array.items) |alias| if (alias == .string) {
            var n = shaped;
            n.name = fname;
            n.physical = alias.string;
            try out.append(n);
        };
    }
    return out.items;
}

fn nameNode(arena: std.mem.Allocator, name: []const u8, t: std.json.Value, e: ?std.json.Value, depth: usize) anyerror!fit.Mapping.Node {
    if (depth >= types.max_nesting) return refuse("{s} has a schema nested deeper than {d} levels", .{ name, types.max_nesting });
    var n = fit.Mapping.Node{};
    if (t != .object) return n;
    const o = t.object;
    const kind = str(o.get("type")) orelse "";
    const kids: []const std.json.Value = blk: {
        const fs = if (e) |x| objGet(x, "fields") else null;
        break :blk if (fs != null and fs.? == .array) fs.?.array.items else &.{};
    };
    if (std.mem.eql(u8, kind, "struct")) {
        n.kind = .@"struct";
        n.children = try nameNodes(arena, name, t, kids, depth);
    } else if (std.mem.eql(u8, kind, "list")) {
        n.kind = .list;
        const eid = int32(o.get("element-id")) orelse 0;
        n.children = try arena.dupe(fit.Mapping.Node, &.{try nameNode(arena, name, o.get("element") orelse .null, entryFor(kids, eid), depth + 1)});
    } else if (std.mem.eql(u8, kind, "map")) {
        n.kind = .map;
        const kid = int32(o.get("key-id")) orelse 0;
        const vid = int32(o.get("value-id")) orelse 0;
        n.children = try arena.dupe(fit.Mapping.Node, &.{
            try nameNode(arena, name, o.get("key") orelse .null, entryFor(kids, kid), depth + 1),
            try nameNode(arena, name, o.get("value") orelse .null, entryFor(kids, vid), depth + 1),
        });
    }
    return n;
}

fn entryFor(entries: []const std.json.Value, id: i32) ?std.json.Value {
    for (entries) |e| if (int32(objGet(e, "field-id")) == id) return e;
    return null;
}

/// A leaf column the manifests bound: its names from the top through structs, the
/// Iceberg primitive it is, and its basalt type.
pub const Leaf = struct { path: []const []const u8, prim: []const u8, ty: types.Type };

/// Every primitive column reachable through structs alone (not inside a list or a
/// map, whose bounds no basalt bound names), by field id.
pub fn leaves(arena: std.mem.Allocator, t: std.json.Value, prefix: []const []const u8, out: *std.AutoHashMapUnmanaged(i32, Leaf)) !void {
    for (structFields(t) orelse return) |f| {
        const fname = str(objGet(f, "name")) orelse continue;
        const id = int32(objGet(f, "id")) orelse continue;
        const ft = objGet(f, "type") orelse continue;
        const path = try arena.alloc([]const u8, prefix.len + 1);
        @memcpy(path[0..prefix.len], prefix);
        path[prefix.len] = fname;
        switch (ft) {
            .string => |s| if (primitive(s)) |ty| try out.put(arena, id, .{ .path = path, .prim = s, .ty = ty }),
            .object => |o| if (std.mem.eql(u8, str(o.get("type")) orelse "", "struct")) try leaves(arena, ft, path, out),
            else => {},
        }
    }
}

pub const Which = enum { lower, upper };

/// Bound `b` of a column of Iceberg primitive `prim` as a value of `ty`; null when
/// basalt does not prune by that type's bounds or the bytes are not one.
pub fn bound(prim: []const u8, ty: types.Type, b: []const u8, which: Which) ?Value {
    const eq = std.mem.eql;
    switch (ty.kind) {
        .bool => return if (b.len == 1) .{ .bool = b[0] != 0 } else null,
        .int => return switch (b.len) {
            4 => .{ .int = std.mem.readInt(i32, b[0..4], .little) },
            8 => .{ .int = std.mem.readInt(i64, b[0..8], .little) },
            else => null,
        },
        .float => {
            const f: f64 = switch (b.len) {
                4 => @floatCast(@as(f32, @bitCast(std.mem.readInt(u32, b[0..4], .little)))),
                8 => @bitCast(std.mem.readInt(u64, b[0..8], .little)),
                else => return null,
            };
            return if (std.math.isNan(f)) null else .{ .float = f };
        },
        .date => return if (b.len == 4) .{ .date = std.mem.readInt(i32, b[0..4], .little) } else null,
        .timestamp => {
            if (b.len != 8) return null;
            const raw = std.mem.readInt(i64, b[0..8], .little);
            if (!std.mem.endsWith(u8, prim, "_ns")) return .{ .timestamp = raw };
            return .{ .timestamp = if (which == .lower) @divFloor(raw, 1000) else -@divFloor(-raw, 1000) };
        },
        .decimal => {
            if (eq(u8, prim, "decimal")) return null;
            const u = decimal.bigEndianDecimal(b) orelse return null;
            return .{ .decimal = .{ .unscaled = u, .scale = ty.scale } };
        },
        .string => return if (utf8.valid(b)) .{ .string = b } else null,
        else => return null,
    }
}

fn structFields(t: std.json.Value) ?[]const std.json.Value {
    if (t != .object) return null;
    const f = t.object.get("fields") orelse return null;
    return if (f == .array) f.array.items else null;
}

fn objGet(v: std.json.Value, key: []const u8) ?std.json.Value {
    return if (v == .object) v.object.get(key) else null;
}

pub fn str(v: ?std.json.Value) ?[]const u8 {
    const x = v orelse return null;
    return if (x == .string) x.string else null;
}

pub fn int64(v: ?std.json.Value) ?i64 {
    const x = v orelse return null;
    return switch (x) {
        .integer => |i| i,
        .number_string => |s| std.fmt.parseInt(i64, s, 10) catch null,
        else => null,
    };
}

fn int32(v: ?std.json.Value) ?i32 {
    return std.math.cast(i32, int64(v) orelse return null);
}

test "iceberg_types: every primitive name, and the ones basalt refuses" {
    const K = types.TypeKind;
    const Case = struct { []const u8, K };
    for ([_]Case{
        .{ "boolean", .bool },          .{ "int", .int },                .{ "long", .int },               .{ "float", .float },
        .{ "double", .float },          .{ "date", .date },              .{ "time", .time },              .{ "timestamp", .timestamp },
        .{ "timestamptz", .timestamp }, .{ "timestamp_ns", .timestamp }, .{ "string", .string },          .{ "uuid", .bytes },
        .{ "binary", .bytes },          .{ "fixed[16]", .bytes },        .{ "decimal(10, 2)", .decimal },
    }) |c| try testing.expectEqual(c[1], primitive(c[0]).?.kind);
    try testing.expectEqual(@as(u8, 2), primitive("decimal(10, 2)").?.scale);
    for ([_][]const u8{ "decimal", "fixed[x]", "geometry", "short", "variant" }) |t| try testing.expect(primitive(t) == null);
}

test "iceberg_types: bounds of each type, a nanosecond timestamp rounded outward, a NaN dropped" {
    const T = types.Type;
    try testing.expectEqual(@as(i64, -2), bound("int", T.init(.int), &.{ 0xfe, 0xff, 0xff, 0xff }, .lower).?.int);
    try testing.expectEqual(@as(i64, 3000000000), bound("long", T.init(.int), &std.mem.toBytes(@as(i64, 3000000000)), .lower).?.int);
    try testing.expectEqual(@as(f64, 1.5), bound("float", T.init(.float), &std.mem.toBytes(@as(f32, 1.5)), .lower).?.float);
    try testing.expect(bound("double", T.init(.float), &std.mem.toBytes(std.math.nan(f64)), .upper) == null);
    try testing.expectEqual(@as(i64, 1), bound("timestamp_ns", T.init(.timestamp), &std.mem.toBytes(@as(i64, 1500)), .lower).?.timestamp);
    try testing.expectEqual(@as(i64, 2), bound("timestamp_ns", T.init(.timestamp), &std.mem.toBytes(@as(i64, 1500)), .upper).?.timestamp);
    try testing.expectEqual(@as(i128, -1050), bound("decimal(10, 2)", T.decimal(10, 2), &.{ 0xfb, 0xe6 }, .lower).?.decimal.unscaled);
    try testing.expectEqualStrings("ab", bound("string", T.init(.string), "ab", .lower).?.string);
    try testing.expect(bound("uuid", T.init(.bytes), &[_]u8{0} ** 16, .lower) == null);
}
