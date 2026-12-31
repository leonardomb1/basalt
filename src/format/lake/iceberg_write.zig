//! Writing an Iceberg table (format versions 2 and 3): `LOAD INTO` a table's folder,
//! or a catalog's `conn.namespace.table`, appends rows to it or REPLACEs them, and
//! creates the table when it has none (`format = 'iceberg'`, `partition_by`).
//!
//! The rows go to Parquet data files under `data/`, routed to their partition by
//! the table's default spec (identity, year, month, day, hour, bucket[N],
//! truncate[W], void), each file's columns carrying the table's field ids and its
//! row count, NULL counts and bounds kept for its manifest entry. Closing writes one
//! manifest of the new files, a manifest list of it and (appending) the snapshot's
//! other manifests, and the new snapshot in a new metadata file; then commits it:
//! - by its folder, as `metadata/vN.metadata.json` made only if absent (a local
//!   hard link, an object store's conditional PUT), `version-hint.text` after;
//! - through a catalog, as a commit asserting the branch still points where it did.
//! A commit that loses to another writer's is made again over the new state, as an
//! append still applies there; a REPLACE is made again too, as it keeps nothing.
//! A version 3 table's new rows take row ids from its `next-row-id`.
//!
//! A table whose metadata a catalog writes (`NNNNN-<uuid>.metadata.json`) is
//! written through that catalog only: a commit by folder would not be seen by it.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const urls = @import("../../base/url.zig");
const percent = @import("../../base/percent.zig");
const civil = @import("../../base/civil.zig");
const decimal = @import("../../base/decimal.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Value = @import("../../exec/value.zig").Value;
const column = @import("../../exec/column.zig");
const driver = @import("../../exec/driver.zig");
const eval = @import("../../exec/eval.zig");
const types = @import("../../lang/types.zig");
const codecs = @import("../compress/codecs.zig");
const pqwrite = @import("../parquet/write.zig");
const Output = @import("../output.zig").Output;
const op = @import("../../exec/op.zig");
const spill = @import("../../exec/spill.zig");
const Space = @import("../../exec/space.zig").Space;
const copies = @import("../../store/copies.zig");
const objstore = @import("../../store/objstore.zig");
const avro = @import("../avro/read.zig");
const delta = @import("delta.zig");
const dlog = @import("delta_log.zig");
const fit = @import("../parquet/fit.zig");
const iceberg = @import("iceberg.zig");
const iavro = @import("iceberg_avro.zig");
const catalog = @import("iceberg_catalog.zig");
const itypes = @import("iceberg_types.zig");
const table = @import("table.zig");
const testing = std.testing;

const refuse = table.refuse;
const str = itypes.str;
const int64 = itypes.int64;
const Enc = iavro.Enc;

pub const Mode = enum { append, replace };

/// How a write treats its table: `create` lets it make one (`format = 'iceberg'`),
/// of `format_version` (2 by default; 3 upgrades an existing version 2 table),
/// partitioned by `partition_by` and sorted by `sort_by` (an existing table's spec
/// or order changed to them), `evolve` letting the rows change its schema. Without a
/// `codec` its files take the one its properties name.
pub const Options = struct {
    create: bool = false,
    partition_by: ?[]const []const u8 = null,
    sort_by: ?[]const []const u8 = null,
    codec: ?codecs.Codec = null,
    encodings: pqwrite.Encodings = .auto,
    evolve: Evolve = .keep,
    format_version: ?i64 = null,
    /// Table properties the write sets, `key=value` each.
    properties: ?[]const []const u8 = null,
    /// An UPSERT deletes the rows its keys replace by equality, reading nothing.
    equality: bool = false,
};

pub const Evolve = @import("delta_write.zig").Evolve;

/// What a write changes of its table's metadata beside adding its snapshot: a
/// schema, a partition spec or a sort order it adds and makes current, an upgrade
/// to format version 3; and what the table held when planned, which a commit made
/// again over another writer's requires unchanged.
pub const Evolution = struct {
    schema: ?std.json.Value = null,
    last_column_id: i64 = 0,
    spec: ?std.json.Value = null,
    /// The spec made the default: the one `spec` adds, or an earlier one again.
    set_spec: ?i64 = null,
    last_partition_id: i64 = 0,
    order: ?std.json.Value = null,
    /// The sort order made the default: the one `order` adds, or an earlier one.
    set_order: ?i64 = null,
    upgrade: bool = false,
    properties: []const Property = &.{},
    /// The id of the schema `schema` adds.
    schema_id: i64 = 0,
    base_schema: i64 = 0,
    base_spec: i64 = 0,
    base_order: i64 = 0,

    /// Whether the write changes the table's shape, which another writer's commit
    /// may have changed too; properties are set over whatever it left.
    pub fn any(self: Evolution) bool {
        return self.schema != null or self.set_spec != null or self.set_order != null or self.upgrade;
    }
};

pub const Property = struct { key: []const u8, value: []const u8 };

/// `table_properties` entries as properties: `key=value`, the key trimmed.
fn propertiesOf(arena: std.mem.Allocator, entries: []const []const u8) ![]const Property {
    const out = try arena.alloc(Property, entries.len);
    for (entries, out) |e, *o| {
        const eq = std.mem.indexOfScalar(u8, e, '=') orelse return refuse("`table_properties` entry `{s}` is no `key=value`", .{e});
        const key = std.mem.trim(u8, e[0..eq], " \t");
        if (key.len == 0) return refuse("`table_properties` entry `{s}` has no key", .{e});
        o.* = .{ .key = key, .value = std.mem.trim(u8, e[eq + 1 ..], " \t") };
    }
    return out;
}

/// The codec a table's Parquet data files are to have, by its name in the format.
const codec_property = "write.parquet.compression-codec";

/// The codec the properties a write sets name, or else the table's, `meta` its metadata;
/// Snappy where they name none, or one basalt does not write.
fn codecOf(set: []const Property, meta: ?std.json.ObjectMap) codecs.Codec {
    const said = for (set) |p| {
        if (std.mem.eql(u8, p.key, codec_property)) break p.value;
    } else property(meta orelse return .snappy, codec_property) orelse return .snappy;
    for ([_]codecs.Codec{ .zstd, .gzip, .uncompressed }) |c| if (std.ascii.eqlIgnoreCase(said, @tagName(c))) return c;
    return .snappy;
}

/// The table property `key` of metadata `m`, as text.
pub fn property(m: std.json.ObjectMap, key: []const u8) ?[]const u8 {
    const props = m.get("properties") orelse return null;
    if (props != .object) return null;
    return str(props.object.get(key));
}

/// The field ids of a version 3 data file's row lineage columns, `_row_id` and
/// `_last_updated_sequence_number`, as the spec reserves them.
const row_id_field: i32 = 2147483540;
const row_seq_field: i32 = 2147483539;

/// A data file rolls over to a new one past this many bytes.
pub const roll_bytes: u64 = 128 << 20;
/// At most this many data files are open at once, the least recently written
/// closed to make room.
const max_open = 16;

/// One of the table's top-level columns, and the input column that fills it.
pub const Col = struct {
    name: []const u8,
    id: i32,
    /// Its schema type, as the table's metadata has it.
    json: std.json.Value,
    ty: types.Type,
    required: bool,
    /// The input column it takes its values from; null for one the rows lack.
    src: ?usize,
    phys: pqwrite.Physical,
};

pub const Transform = union(enum) {
    identity,
    year,
    month,
    day,
    hour,
    bucket: u32,
    truncate: u32,
    void,

    pub fn parse(t: []const u8) ?Transform {
        const Simple = enum { identity, year, month, day, hour, void };
        if (std.meta.stringToEnum(Simple, t)) |x| return switch (x) {
            inline else => |tag| @field(Transform, @tagName(tag)),
        };
        for ([_][]const u8{ "bucket[", "truncate[" }) |pre| if (std.mem.startsWith(u8, t, pre) and std.mem.endsWith(u8, t, "]")) {
            const n = std.fmt.parseInt(u32, t[pre.len .. t.len - 1], 10) catch return null;
            if (n == 0) return null;
            return if (pre[0] == 'b') .{ .bucket = n } else .{ .truncate = n };
        };
        return null;
    }
};

/// A field of a sort order: the column it transforms, and its direction.
pub const SortField = struct {
    col: usize,
    transform: Transform,
    desc: bool,
    nulls_first: bool,
};

/// The fields of sort order `id` of an existing table; null when basalt cannot
/// sort by it (a field over a column not at the top level, or a transform it does
/// not apply), whose rows are written unsorted, as their files then say.
fn orderOf(arena: std.mem.Allocator, m: std.json.ObjectMap, id: i64, cols: []const Col) !?[]const SortField {
    if (id == 0) return null;
    const list = m.get("sort-orders") orelse return null;
    if (list != .array) return null;
    for (list.array.items) |so| {
        if (so != .object or int64(so.object.get("order-id")) != id) continue;
        const fs = so.object.get("fields") orelse return null;
        if (fs != .array or fs.array.items.len == 0) return null;
        const out = try arena.alloc(SortField, fs.array.items.len);
        for (fs.array.items, out) |f, *o| {
            if (f != .object) return null;
            const tr = Transform.parse(str(f.object.get("transform")) orelse "") orelse return null;
            const src = int64(f.object.get("source-id")) orelse return null;
            const col = for (cols, 0..) |c, k| {
                if (c.id == src) break k;
            } else return null;
            if (cols[col].ty.isNested()) return null;
            const desc = std.mem.eql(u8, str(f.object.get("direction")) orelse "asc", "desc");
            const nulls_first = std.mem.eql(u8, str(f.object.get("null-order")) orelse "nulls-first", "nulls-first");
            o.* = .{ .col = col, .transform = tr, .desc = desc, .nulls_first = nulls_first };
        }
        return out;
    }
    return null;
}

/// A sort order from `sort_by`'s entries: a column or a transform of one (as
/// `partition_by` takes them), then `ASC` or `DESC` and `NULLS FIRST` or `NULLS
/// LAST`, nulls first ascending and last descending by default, as Iceberg has it.
fn newOrder(arena: std.mem.Allocator, name: []const u8, by: []const []const u8, cols: []const Col) ![]SortField {
    const out = try arena.alloc(SortField, by.len);
    for (by, out) |b, *o| {
        const bad = "`sort_by` entry `{s}` is no column or transform of one with an optional `ASC` or `DESC` and `NULLS FIRST` or `NULLS LAST`";
        const head_end = if (std.mem.indexOfScalar(u8, b, '(') != null) (std.mem.lastIndexOfScalar(u8, b, ')') orelse return refuse(bad, .{b})) + 1 else std.mem.indexOfAny(u8, b, " \t") orelse b.len;
        const e = partEntry(std.mem.trim(u8, b[0..head_end], " \t")) orelse return refuse(bad, .{b});
        var words: [3][]const u8 = undefined;
        var n: usize = 0;
        var it = std.mem.tokenizeAny(u8, b[head_end..], " \t");
        while (it.next()) |w| : (n += 1) {
            if (n == words.len) return refuse(bad, .{b});
            words[n] = w;
        }
        var desc = false;
        var at: usize = 0;
        if (at < n and (std.ascii.eqlIgnoreCase(words[at], "asc") or std.ascii.eqlIgnoreCase(words[at], "desc"))) {
            desc = std.ascii.eqlIgnoreCase(words[at], "desc");
            at += 1;
        }
        var nulls_first = !desc;
        if (at < n) {
            if (at + 2 != n or !std.ascii.eqlIgnoreCase(words[at], "nulls")) return refuse(bad, .{b});
            if (std.ascii.eqlIgnoreCase(words[at + 1], "first")) nulls_first = true else if (std.ascii.eqlIgnoreCase(words[at + 1], "last")) nulls_first = false else return refuse(bad, .{b});
        }
        const col = for (cols, 0..) |c, k| {
            if (std.ascii.eqlIgnoreCase(c.name, e.col)) break k;
        } else return refuse("`sort_by` names `{s}`, which is no column of {s}", .{ e.col, name });
        const c = cols[col];
        if (c.ty.isNested()) return refuse("`sort_by` names `{s}`, a nested column, which cannot order {s}", .{ e.col, name });
        const prim = if (c.json == .string) c.json.string else "";
        if (!applies(e.transform, prim) or e.transform == .void) return refuse("`sort_by` entry `{s}`: `{s}` is {s}, which `{s}` does not order", .{ b, c.name, prim, try transformName(arena, e.transform) });
        o.* = .{ .col = col, .transform = e.transform, .desc = desc, .nulls_first = nulls_first };
    }
    return out;
}

fn orderValue(arena: std.mem.Allocator, fields: []const SortField, cols: []const Col, id: i64) !std.json.Value {
    var fs = std.json.Array.init(arena);
    for (fields) |f| {
        var o = std.json.ObjectMap.init(arena);
        try o.put("transform", .{ .string = try transformName(arena, f.transform) });
        try o.put("source-id", .{ .integer = cols[f.col].id });
        try o.put("direction", .{ .string = if (f.desc) "desc" else "asc" });
        try o.put("null-order", .{ .string = if (f.nulls_first) "nulls-first" else "nulls-last" });
        try fs.append(.{ .object = o });
    }
    var o = std.json.ObjectMap.init(arena);
    try o.put("order-id", .{ .integer = id });
    try o.put("fields", .{ .array = fs });
    return .{ .object = o };
}

const NewOrder = struct { id: i64, fields: []const SortField };

/// The sort order `by` gives an existing table, when it is not its default one:
/// an earlier order of the same fields made the default again, or a new one added.
fn evolveOrder(arena: std.mem.Allocator, name: []const u8, m: std.json.ObjectMap, by: []const []const u8, cols: []const Col, ev: *Evolution) !?NewOrder {
    const want = try newOrder(arena, name, by, cols);
    const want_json = try orderValue(arena, want, cols, 0);
    var max_id: i64 = 0;
    if (m.get("sort-orders")) |list| if (list == .array) for (list.array.items) |so| {
        if (so != .object) continue;
        const id = int64(so.object.get("order-id")) orelse continue;
        max_id = @max(max_id, id);
        if (id == 0) continue;
        if (!jsonEql(so.object.get("fields") orelse .null, want_json.object.get("fields").?)) continue;
        if (id == ev.base_order) return null;
        ev.set_order = id;
        return .{ .id = id, .fields = want };
    };
    ev.order = try orderValue(arena, want, cols, max_id + 1);
    ev.set_order = max_id + 1;
    return .{ .id = max_id + 1, .fields = want };
}

/// A partition field of the table's default spec: the column it transforms.
pub const PartField = struct {
    name: []const u8,
    field_id: i32,
    /// Its source column's place in `Plan.cols`.
    col: usize,
    transform: Transform,
};

pub const Plan = struct {
    /// How messages name the table: "Iceberg table `s3://b/t/`".
    name: []const u8,
    /// The target as written: a folder, or a catalog's `iceberg://` path.
    target: []const u8,
    /// The table's location as its metadata records it, no trailing `/`; where the
    /// write puts its files, as basalt writes paths (ending in `/`) and as the
    /// metadata records them (no trailing `/`): the location, or by folder the
    /// folder written, which a table copied or moved elsewhere is not at.
    location: []const u8,
    files_root: []const u8,
    record_root: []const u8,
    /// The table's metadata, null when the write creates it.
    meta: ?std.json.ObjectMap,
    /// The version of its folder's newest metadata file (`vN`); 0 when created.
    meta_version: u64,
    /// The catalog's metadata file the write starts from, recorded in the new one's
    /// log; empty by folder.
    meta_location: []const u8 = "",
    /// Whether planning created the table in its catalog: a write that fails
    /// before its first commit drops it again (`dropCreated`).
    created: bool = false,
    format_version: i64,
    schema_json: std.json.Value,
    schema_id: i64,
    spec_id: i64,
    cols: []const Col,
    parts: []const PartField,
    mode: Mode,
    codec: codecs.Codec,
    encodings: pqwrite.Encodings = .auto,
    by_catalog: bool,
    evolution: Evolution = .{},
    /// The sort order the write's data files are sorted by, as `sort-order-id`.
    order_id: i64 = 0,
    order: []const SortField = &.{},
    /// In a version 3 table, the input column holding each row's earlier row id
    /// (null for a new row), which an UPDATE's or UPSERT's rows keep: written as
    /// the files' `_row_id`, their `_last_updated_sequence_number` left to inherit
    /// the commit's.
    row_id_src: ?usize = null,
    /// With `row_id_src`, the input column holding each row's last updated sequence
    /// number, which a compaction's rows keep (null: inherit the commit's).
    row_seq_src: ?usize = null,

    pub fn label(self: *const Plan, arena: std.mem.Allocator) ![]const u8 {
        return msgfmt.allocPrint(arena, "{s} ({s})", .{ self.name, if (self.meta == null) "created" else @tagName(self.mode) });
    }
};

/// Why a write to `root` cannot be made where it is, null when it can: a table's
/// metadata is made only if absent, which an object store, Azure or a local folder
/// does and SFTP, SMB, FTP and HTTP do not.
pub fn storeProblem(root: []const u8) ?[]const u8 {
    if (catalog.isUrl(root)) return null;
    return @import("delta_write.zig").storeProblem(root);
}

/// The write of rows of `schema_in` to `target` (a folder ending `/`, or an
/// `iceberg://` catalog path): to its table, which `o.create` (`format = 'iceberg'`)
/// lets it make, as `o` says.
pub fn plan(arena: std.mem.Allocator, target: []const u8, mode: Mode, o: Options, schema_in: types.Schema) !*Plan {
    const name = try msgfmt.allocPrint(arena, "Iceberg table `{s}`", .{try catalog.shown(arena, target)});
    if (storeProblem(target)) |why| return refuse("{s} cannot be written: {s}", .{ name, why });
    if (o.format_version) |v| if (v < 2 or v > 3) return refuse("`format_version = {d}`: basalt writes Iceberg tables of format versions 2 and 3", .{v});
    const create = o.create;
    const partition_by = o.partition_by;
    const props = try propertiesOf(arena, o.properties orelse &.{});
    var meta: ?std.json.ObjectMap = null;
    var meta_version: u64 = 0;
    var meta_location: []const u8 = "";
    var location: []const u8 = "";
    var files_root: []const u8 = "";
    const by_catalog = catalog.isUrl(target);
    var made_now = false;
    if (by_catalog) {
        const s = try catalog.Session.open(arena, target);
        if (try s.loadTable()) |l| {
            meta = l.metadata;
            meta_location = l.metadata_location;
        } else if (create) {
            const made = try s.createTable(try createBody(arena, s.ref.name, schema_in, partition_by, o.sort_by, o.format_version orelse 2, if (o.codec) |c| try std.mem.concat(arena, Property, &.{ &.{.{ .key = codec_property, .value = @tagName(c) }}, props }) else props));
            meta = made.metadata;
            meta_location = made.metadata_location;
            made_now = true;
        } else return refuse("Iceberg catalog `{s}` has no table `{s}`", .{ s.ref.conn, s.shown });
    } else if (try latest(arena, target, name)) |m| {
        meta = m.meta;
        meta_version = m.version;
    }
    const p = try arena.create(Plan);
    if (meta) |m| {
        const fv = int64(m.get("format-version")) orelse 1;
        if (fv < 2 or fv > 3) return refuse("{s} is Iceberg format version {d}; basalt writes versions 2 and 3", .{ name, fv });
        var ev = Evolution{
            .base_schema = int64(m.get("current-schema-id")) orelse 0,
            .base_spec = int64(m.get("default-spec-id")) orelse 0,
            .base_order = int64(m.get("default-sort-order-id")) orelse 0,
            .properties = if (made_now) &.{} else props,
        };
        if (o.format_version) |v| {
            if (v < fv) return refuse("{s} is Iceberg format version {d}, which `format_version = {d}` cannot take it back to", .{ name, fv, v });
            ev.upgrade = v > fv;
        }
        const loc = str(m.get("location")) orelse return refuse("{s} has metadata with no location", .{name});
        location = std.mem.trimRight(u8, loc, "/");
        files_root = if (by_catalog) try dirOf(arena, try table.mapPath(arena, target, location)) else try dirOf(arena, target);
        _ = try copies.passOver(files_root);
        var sid = int64(m.get("current-schema-id")) orelse 0;
        var schema_json = try schemaOf(m, sid, name);
        const own = if (schema_in.fields.len > 0) schema_in else try tableSchema(arena, name, schema_json);
        switch (o.evolve) {
            .merge => if (try mergedSchema(arena, name, m, schema_json, own, &ev)) |ns| {
                schema_json = ns;
                sid = ev.schema_id;
            },
            .overwrite => {
                if (mode != .replace) return refuse("`overwrite_schema` gives {s} the rows' schema on a REPLACE; an APPEND keeps its schema, and `merge_schema` adds to it", .{name});
                if (try replacedSchema(arena, name, m, schema_json, own, &ev)) |ns| {
                    schema_json = ns;
                    sid = ev.schema_id;
                }
            },
            .keep, .fill => {},
        }
        const cols = try existingCols(arena, name, schema_json, own, o.evolve);
        var spec_id = int64(m.get("default-spec-id")) orelse 0;
        const keeps_spec = ev.schema == null or try specSources(m, spec_id, cols);
        var parts = if (keeps_spec) try specOf(arena, name, m, spec_id, cols) else &.{};
        const none: []const []const u8 = &.{};
        const by: ?[]const []const u8 = partition_by orelse if (keeps_spec) null else none;
        if (by) |b| if (!made_now) if (try evolveSpec(arena, name, m, b, cols, &ev)) |ns| {
            spec_id = ns.id;
            parts = ns.parts;
        };
        var order_id = ev.base_order;
        var order = try orderOf(arena, m, order_id, cols);
        if (o.sort_by) |sb| if (!made_now) if (try evolveOrder(arena, name, m, sb, cols, &ev)) |no| {
            order_id = no.id;
            order = no.fields;
        };
        p.* = .{
            .name = name,
            .target = target,
            .location = location,
            .files_root = files_root,
            .record_root = if (by_catalog) location else try recordRoot(arena, target),
            .meta = m,
            .meta_version = meta_version,
            .meta_location = meta_location,
            .format_version = if (ev.upgrade) 3 else fv,
            .evolution = ev,
            .schema_json = schema_json,
            .schema_id = sid,
            .spec_id = spec_id,
            .cols = cols,
            .parts = parts,
            .mode = mode,
            .codec = o.codec orelse codecOf(props, m),
            .encodings = o.encodings,
            .by_catalog = by_catalog,
            .created = made_now,
            .order_id = if (order != null) order_id else 0,
            .order = order orelse &.{},
        };
        return p;
    }
    if (!create) return refuse("{s} holds no Iceberg table; `WITH (format = 'iceberg')` creates one", .{name});
    const abs = try table.absoluteRoot(arena, target);
    location = std.mem.trimRight(u8, if (std.mem.indexOf(u8, abs, "://") != null) abs else try std.mem.concat(arena, u8, &.{ "file:", abs }), "/");
    files_root = try dirOf(arena, try table.mapPath(arena, target, location));
    var next_id: i32 = 0;
    const schema_json = try newSchema(arena, schema_in, &next_id);
    const cols = try existingCols(arena, name, schema_json, schema_in, .keep);
    const parts = try newSpec(arena, name, partition_by orelse &.{}, cols);
    const order = try newOrder(arena, name, o.sort_by orelse &.{}, cols);
    p.* = .{
        .name = name,
        .target = target,
        .location = location,
        .files_root = files_root,
        .record_root = location,
        .meta = null,
        .meta_version = 0,
        .format_version = o.format_version orelse 2,
        .evolution = .{ .properties = props },
        .order_id = if (order.len > 0) 1 else 0,
        .order = order,
        .schema_json = schema_json,
        .schema_id = 0,
        .spec_id = 0,
        .cols = cols,
        .parts = parts,
        .mode = mode,
        .codec = o.codec orelse codecOf(props, null),
        .encodings = o.encodings,
        .by_catalog = false,
    };
    return p;
}

/// A catalog's CreateTableRequest for a table of the rows' columns, every one
/// optional, partitioned by identity on `partition_by`'s.
fn createBody(arena: std.mem.Allocator, name: []const u8, schema_in: types.Schema, partition_by: ?[]const []const u8, sort_by: ?[]const []const u8, format_version: i64, props: []const Property) ![]const u8 {
    var next_id: i32 = 0;
    const schema_json = try newSchema(arena, schema_in, &next_id);
    const shown = try msgfmt.allocPrint(arena, "Iceberg table `{s}`", .{name});
    const cols = try existingCols(arena, shown, schema_json, schema_in, .keep);
    const parts = try newSpec(arena, shown, partition_by orelse &.{}, cols);
    var fs = std.json.Array.init(arena);
    for (parts) |pf| {
        var o = std.json.ObjectMap.init(arena);
        try o.put("name", .{ .string = pf.name });
        try o.put("transform", .{ .string = try transformName(arena, pf.transform) });
        try o.put("source-id", .{ .integer = cols[pf.col].id });
        try o.put("field-id", .{ .integer = pf.field_id });
        try fs.append(.{ .object = o });
    }
    var spec = std.json.ObjectMap.init(arena);
    try spec.put("spec-id", .{ .integer = 0 });
    try spec.put("fields", .{ .array = fs });
    var aw = std.Io.Writer.Allocating.init(arena);
    try aw.writer.writeAll("{\"name\":");
    try std.json.Stringify.value(name, .{}, &aw.writer);
    try aw.writer.writeAll(",\"schema\":");
    try std.json.Stringify.value(schema_json, .{}, &aw.writer);
    try aw.writer.writeAll(",\"partition-spec\":");
    try std.json.Stringify.value(std.json.Value{ .object = spec }, .{}, &aw.writer);
    const order = try newOrder(arena, shown, sort_by orelse &.{}, cols);
    if (order.len > 0) {
        try aw.writer.writeAll(",\"write-order\":");
        try std.json.Stringify.value(try orderValue(arena, order, cols, 1), .{}, &aw.writer);
    }
    try aw.writer.print(",\"stage-create\":false,\"properties\":{{\"format-version\":\"{d}\"", .{format_version});
    for (props) |pr| {
        try aw.writer.writeByte(',');
        try std.json.Stringify.value(pr.key, .{}, &aw.writer);
        try aw.writer.writeByte(':');
        try std.json.Stringify.value(pr.value, .{}, &aw.writer);
    }
    try aw.writer.writeAll("}}");
    return aw.written();
}

/// Folder `target` as a table's metadata records a path below it: absolute, a
/// local one as a `file:` URI, no trailing `/`.
fn recordRoot(arena: std.mem.Allocator, target: []const u8) ![]const u8 {
    const abs = try table.absoluteRoot(arena, target);
    const uri = if (std.mem.indexOf(u8, abs, "://") != null) abs else try std.mem.concat(arena, u8, &.{ "file:", abs });
    return std.mem.trimRight(u8, uri, "/");
}

/// The table's own columns as rows of them are typed: what a DELETE or an UPDATE
/// plans its write with.
fn tableSchema(arena: std.mem.Allocator, name: []const u8, schema_json: std.json.Value) !types.Schema {
    const tf = try itypes.fields(arena, name, "", schema_json, 0);
    const out = try arena.alloc(types.Schema.Field, tf.len);
    for (out, tf) |*o, f| o.* = .{ .name = f.name, .ty = f.ty };
    return .{ .fields = out };
}

fn dirOf(arena: std.mem.Allocator, path: []const u8) ![]const u8 {
    return if (std.mem.endsWith(u8, path, "/")) path else std.mem.concat(arena, u8, &.{ path, "/" });
}

pub const Latest = struct { meta: std.json.ObjectMap, version: u64 };

/// The newest metadata of the table in folder `root`, null for a folder with none;
/// a table a catalog writes (its files named `NNNNN-<uuid>.metadata.json`) is refused.
pub fn latest(arena: std.mem.Allocator, root: []const u8, name: []const u8) !?Latest {
    const dir = try std.mem.concat(arena, u8, &.{ root, iceberg.metadata_dir });
    const names = listNames(arena, dir) catch |e| return if (table.absent(e)) null else e;
    var best: ?[]const u8 = null;
    var best_n: u64 = 0;
    for (names) |p| {
        const base = baseName(p);
        const n = iceberg.metadataNumber(base) orelse continue;
        if (base[0] != 'v') return refuse("{s} has its metadata written by a catalog (`{s}`); write it through that catalog's connection, as a commit by folder would not reach the catalog", .{ name, base });
        if (best == null or n > best_n) {
            best = base;
            best_n = n;
        }
    }
    const b = best orelse return null;
    if (std.mem.endsWith(u8, b, ".gz")) return refuse("{s} has gzipped metadata (`{s}`), which basalt does not write", .{ name, b });
    const text = try table.readWhole(arena, try std.mem.concat(arena, u8, &.{ dir, b }));
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, text, .{}) catch
        return refuse("{s} has metadata file `{s}` that is not JSON", .{ name, b });
    if (v != .object) return refuse("{s} has metadata file `{s}` that is not a JSON object", .{ name, b });
    return .{ .meta = v.object, .version = best_n };
}

fn listNames(arena: std.mem.Allocator, dir: []const u8) ![]const []const u8 {
    if (std.mem.indexOf(u8, dir, "://") != null) return @import("../../store/folder.zig").listRaw(arena, dir);
    var d = try std.fs.cwd().openDir(dir, .{ .iterate = true });
    defer d.close();
    var out = std.array_list.Managed([]const u8).init(arena);
    var it = d.iterate();
    while (try it.next()) |e| if (e.kind == .file) try out.append(try arena.dupe(u8, e.name));
    return out.items;
}

fn baseName(p: []const u8) []const u8 {
    return if (std.mem.lastIndexOfScalar(u8, p, '/')) |i| p[i + 1 ..] else p;
}

fn schemaOf(m: std.json.ObjectMap, id: i64, name: []const u8) !std.json.Value {
    if (m.get("schemas")) |list| if (list == .array) for (list.array.items) |s| {
        if (s == .object and int64(s.object.get("schema-id")) == id) return s;
    };
    return m.get("schema") orelse refuse("{s} has no schema of the id it names as current", .{name});
}

/// The table's columns, each filled from the input column of its name (case
/// aside); an input column the table lacks, one of a type the table's column
/// cannot hold, and a required column the input lacks are refused, and an
/// optional one too unless `evolve` lets the rows leave it out (written NULL).
fn existingCols(arena: std.mem.Allocator, name: []const u8, schema_json: std.json.Value, in: types.Schema, evolve: Evolve) ![]const Col {
    const fs = (if (schema_json == .object) schema_json.object.get("fields") else null) orelse return refuse("{s} has a schema with no fields", .{name});
    if (fs != .array) return refuse("{s} has a schema with no fields", .{name});
    const out = try arena.alloc(Col, fs.array.items.len);
    const used = try arena.alloc(bool, in.fields.len);
    @memset(used, false);
    for (fs.array.items, out) |f, *c| {
        if (f != .object) return refuse("{s} has a schema field that is not an object", .{name});
        const fname = str(f.object.get("name")) orelse return refuse("{s} has a schema field with no name", .{name});
        const id = std.math.cast(i32, int64(f.object.get("id")) orelse -1) orelse -1;
        if (id < 0) return refuse("{s} has a column `{s}` with no field id", .{ name, fname });
        const jt = f.object.get("type") orelse .null;
        const ty = (try itypes.typeOf(arena, name, fname, jt, 0)).asNullable();
        const required = (f.object.get("required") orelse std.json.Value{ .bool = false }) == .bool and f.object.get("required").?.bool;
        var src: ?usize = null;
        for (in.fields, 0..) |inf, k| if (!used[k] and std.ascii.eqlIgnoreCase(inf.name, fname)) {
            src = k;
            used[k] = true;
            break;
        };
        if (src) |k| if (!fits(in.fields[k].ty, ty, evolve != .keep))
            return refuse("column `{s}` is {s} in {s}, which the rows' {s} does not fit", .{ fname, try ty.name(arena), name, try in.fields[k].ty.name(arena) });
        if (src == null and required) return refuse("column `{s}` is required in {s}, but the rows have no `{s}`", .{ fname, name, fname });
        if (src == null and evolve == .keep) return refuse("{s} has a column `{s}` the rows lack; name the columns an INSERT gives, or let the write leave it NULL with `WITH (merge_schema = true)`", .{ name, fname });
        c.* = .{ .name = fname, .id = id, .json = jt, .ty = ty, .required = required, .src = src, .phys = try physOf(arena, jt) };
    }
    for (in.fields, used) |f, u| if (!u) return refuse("{s} has no column `{s}`; `WITH (merge_schema = true)` adds it", .{ name, f.name });
    return out;
}

/// Whether a scalar of type `in` is cast to `want` as it is written: an integer or a
/// decimal to a float, an integer to a decimal, a decimal to one of a larger scale.
fn converts(in: types.Type, want: types.Type) bool {
    return switch (want.kind) {
        .float => in.kind == .int or in.kind == .decimal,
        .decimal => in.kind == .int or (in.kind == .decimal and in.scale < want.scale),
        else => false,
    };
}

/// Column `col` cast to `want`, which it `converts` to; a value that does not fit
/// (a decimal's digits past its precision) fails naming the column.
fn castColumn(arena: std.mem.Allocator, col: column.Column, want: types.Type, name: []const u8, table_name: []const u8) !column.Column {
    var bd = try column.Builder.initCapacity(arena, want, col.len);
    for (0..col.len) |r| {
        const v = col.getValue(r);
        const w = if (v == .null) Value.null else @import("../../exec/eval/cast.zig").castValueTyped(arena, v, want) catch
            return refuse("column `{s}` of {s} cannot hold a row's value as {s}", .{ name, table_name, try want.name(arena) });
        try bd.append(w);
    }
    return bd.finish();
}

/// Whether rows of type `in` fill a table column of type `want`: the same kind, a
/// decimal of the column's scale (its precision checked per value), a scalar it
/// `converts` to, a struct's, list's or map's parts alike, and an untyped NULL
/// anywhere. `loose` takes a struct's fields by name, in any order, some left out.
fn fits(in: types.Type, want: types.Type, loose: bool) bool {
    if (in.unknown) return true;
    if (converts(in, want)) return true;
    if (in.kind != want.kind) return false;
    return switch (want.kind) {
        .decimal => in.scale == want.scale,
        .array => fits(column.childType(in), column.childType(want), loose),
        .map => blk: {
            const wf = want.fields orelse break :blk true;
            const inf = in.fields orelse break :blk false;
            if (wf.len != inf.len) break :blk false;
            for (wf, inf) |w, i| if (!fits(i.ty, w.ty, loose)) break :blk false;
            break :blk true;
        },
        .@"struct" => blk: {
            const wf = want.fields orelse break :blk true;
            const inf = in.fields orelse break :blk false;
            if (!loose) {
                if (wf.len != inf.len) break :blk false;
                for (wf, inf) |w, i| if (!std.mem.eql(u8, w.name, i.name) or !fits(i.ty, w.ty, false)) break :blk false;
                break :blk true;
            }
            for (inf) |i| {
                const w = for (wf) |w| {
                    if (std.mem.eql(u8, w.name, i.name)) break w;
                } else break :blk false;
                if (!fits(i.ty, w.ty, true)) break :blk false;
            }
            break :blk true;
        },
        else => true,
    };
}

/// The table's schema with the columns and struct fields the rows have and it
/// lacks added (optional, at the end, ids past `last-column-id`), as a new schema
/// the write makes current (`ev`); null when the rows add nothing.
fn mergedSchema(arena: std.mem.Allocator, name: []const u8, m: std.json.ObjectMap, schema_json: std.json.Value, in: types.Schema, ev: *Evolution) !?std.json.Value {
    var next: i32 = std.math.cast(i32, int64(m.get("last-column-id")) orelse 0) orelse return refuse("{s} has a `last-column-id` past an int", .{name});
    const old = (if (schema_json == .object) schema_json.object.get("fields") else null) orelse return null;
    if (old != .array) return null;
    var fields = std.json.Array.init(arena);
    try fields.appendSlice(old.array.items);
    var changed = false;
    for (in.fields) |f| {
        const at = for (fields.items, 0..) |x, i| {
            if (x == .object) if (str(x.object.get("name"))) |n| if (std.ascii.eqlIgnoreCase(n, f.name)) break i;
        } else null;
        if (at) |i| {
            if (try mergedType(arena, f.name, fields.items[i].object.get("type") orelse .null, f.ty, &next, 0)) |t| {
                var o = try fields.items[i].object.clone();
                try o.put("type", t);
                fields.items[i] = .{ .object = o };
                changed = true;
            }
        } else {
            if (f.ty.unknown) return refuse("{s} has no column `{s}`, and the rows' NULL gives it no type to add it by; CAST it", .{ name, f.name });
            try fields.append(try newField(arena, f.name, f.ty, &next, 0));
            changed = true;
        }
    }
    if (!changed) return null;
    return try nextSchema(arena, m, schema_json, fields, next, ev);
}

/// Iceberg type `t` with the struct fields type `in` has and it lacks added, at any
/// depth (a list's element, a map's value); null when `in` adds none.
fn mergedType(arena: std.mem.Allocator, name: []const u8, t: std.json.Value, in: types.Type, next: *i32, depth: usize) anyerror!?std.json.Value {
    if (t != .object or in.unknown) return null;
    if (depth >= types.max_nesting) return null;
    const o = t.object;
    const kind = str(o.get("type")) orelse return null;
    var out = try o.clone();
    if (std.mem.eql(u8, kind, "struct") and in.kind == .@"struct") {
        const old = o.get("fields") orelse return null;
        if (old != .array) return null;
        var fields = std.json.Array.init(arena);
        try fields.appendSlice(old.array.items);
        var changed = false;
        for (in.fields orelse &.{}) |f| {
            const at = for (fields.items, 0..) |x, i| {
                if (x == .object) if (str(x.object.get("name"))) |n| if (std.mem.eql(u8, n, f.name)) break i;
            } else null;
            if (at) |i| {
                if (try mergedType(arena, name, fields.items[i].object.get("type") orelse .null, f.ty, next, depth + 1)) |nt| {
                    var fo = try fields.items[i].object.clone();
                    try fo.put("type", nt);
                    fields.items[i] = .{ .object = fo };
                    changed = true;
                }
            } else {
                try fields.append(try newField(arena, f.name, f.ty, next, depth + 1));
                changed = true;
            }
        }
        if (!changed) return null;
        try out.put("fields", .{ .array = fields });
        return .{ .object = out };
    }
    if (std.mem.eql(u8, kind, "list") and in.kind == .array) {
        const e = try mergedType(arena, name, o.get("element") orelse .null, column.childType(in), next, depth + 1) orelse return null;
        try out.put("element", e);
        return .{ .object = out };
    }
    if (std.mem.eql(u8, kind, "map") and in.kind == .map) {
        const kv = in.fields orelse return null;
        if (kv.len != 2) return null;
        const v = try mergedType(arena, name, o.get("value") orelse .null, kv[1].ty, next, depth + 1) orelse return null;
        try out.put("value", v);
        return .{ .object = out };
    }
    return null;
}

/// The rows' schema as the table's new one, for a REPLACE under `overwrite_schema`:
/// a top-level column of the table's name and type keeps its field id, as Iceberg
/// keeps it on a replace, any other column numbered past `last-column-id`; null
/// when it is the table's schema as it stands.
fn replacedSchema(arena: std.mem.Allocator, name: []const u8, m: std.json.ObjectMap, schema_json: std.json.Value, in: types.Schema, ev: *Evolution) !?std.json.Value {
    var next: i32 = std.math.cast(i32, int64(m.get("last-column-id")) orelse 0) orelse return refuse("{s} has a `last-column-id` past an int", .{name});
    const old: []const std.json.Value = if (schema_json == .object) (if (schema_json.object.get("fields")) |x| (if (x == .array) x.array.items else &.{}) else &.{}) else &.{};
    var fields = std.json.Array.init(arena);
    var same = old.len == in.fields.len;
    for (in.fields, 0..) |f, k| {
        var scratch: i32 = 0;
        const fresh = try newField(arena, f.name, f.ty, &scratch, 0);
        const want_type = fresh.object.get("type").?;
        const kept = for (old) |x| {
            if (x != .object) continue;
            const n = str(x.object.get("name")) orelse continue;
            if (!std.ascii.eqlIgnoreCase(n, f.name)) continue;
            if (!jsonEql(x.object.get("type") orelse .null, want_type)) break null;
            break x;
        } else null;
        if (kept) |x| {
            try fields.append(x);
            if (k >= old.len or !jsonEql(old[k], x)) same = false;
        } else {
            try fields.append(try newField(arena, f.name, f.ty, &next, 0));
            same = false;
        }
    }
    if (same) return null;
    return try nextSchema(arena, m, schema_json, fields, next, ev);
}

/// A schema of `fields` added to the table's (`ev`) with the next schema id, its
/// identifier fields kept where they still name a column.
fn nextSchema(arena: std.mem.Allocator, m: std.json.ObjectMap, schema_json: std.json.Value, fields: std.json.Array, last: i32, ev: *Evolution) !std.json.Value {
    var max_id: i64 = 0;
    if (m.get("schemas")) |list| if (list == .array) for (list.array.items) |s| {
        if (s == .object) max_id = @max(max_id, int64(s.object.get("schema-id")) orelse 0);
    };
    var o = std.json.ObjectMap.init(arena);
    try o.put("type", .{ .string = "struct" });
    try o.put("schema-id", .{ .integer = max_id + 1 });
    if (schema_json == .object) if (schema_json.object.get("identifier-field-ids")) |ids| if (ids == .array) {
        var kept = std.json.Array.init(arena);
        for (ids.array.items) |id| for (fields.items) |f| {
            if (f == .object and int64(f.object.get("id")) == int64(id)) try kept.append(id);
        };
        if (kept.items.len > 0) try o.put("identifier-field-ids", .{ .array = kept });
    };
    try o.put("fields", .{ .array = fields });
    ev.schema = .{ .object = o };
    ev.schema_id = max_id + 1;
    ev.last_column_id = @max(last, int64(m.get("last-column-id")) orelse 0);
    return ev.schema.?;
}

fn jsonEql(a: std.json.Value, b: std.json.Value) bool {
    var ab: [4096]u8 = undefined;
    var bb: [4096]u8 = undefined;
    var aw = std.Io.Writer.fixed(&ab);
    var bw = std.Io.Writer.fixed(&bb);
    std.json.Stringify.value(a, .{}, &aw) catch return false;
    std.json.Stringify.value(b, .{}, &bw) catch return false;
    return std.mem.eql(u8, aw.buffered(), bw.buffered());
}

/// Whether every source column of spec `id` is among `cols`.
fn specSources(m: std.json.ObjectMap, id: i64, cols: []const Col) !bool {
    const list = m.get("partition-specs") orelse return true;
    if (list != .array) return true;
    for (list.array.items) |sp| {
        if (sp != .object or int64(sp.object.get("spec-id")) != id) continue;
        const fs = sp.object.get("fields") orelse return true;
        if (fs != .array) return true;
        for (fs.array.items) |f| {
            const src = int64(if (f == .object) f.object.get("source-id") else null) orelse return false;
            for (cols) |c| {
                if (c.id == src) break;
            } else return false;
        }
    }
    return true;
}

/// The Parquet layout of a column of Iceberg type `t`: `int` as INT32, `float` as
/// FLOAT, `timestamptz` adjusted to UTC; a nested type's leaves in its shape's order.
fn physOf(arena: std.mem.Allocator, t: std.json.Value) !pqwrite.Physical {
    switch (t) {
        .string => |s| {
            if (std.mem.eql(u8, s, "int")) return .{ .int_bits = 32 };
            if (std.mem.eql(u8, s, "float")) return .{ .float32 = true };
            if (std.mem.eql(u8, s, "timestamptz") or std.mem.eql(u8, s, "timestamptz_ns")) return .{ .utc = true };
            return .{};
        },
        .object => |o| {
            var leaves = std.array_list.Managed(pqwrite.Physical).init(arena);
            try leavesOf(arena, t, &leaves);
            _ = o;
            return .{ .leaves = leaves.items };
        },
        else => return .{},
    }
}

fn leavesOf(arena: std.mem.Allocator, t: std.json.Value, out: *std.array_list.Managed(pqwrite.Physical)) anyerror!void {
    if (t != .object) return out.append(try physOf(arena, t));
    const o = t.object;
    const kind = str(o.get("type")) orelse "";
    if (std.mem.eql(u8, kind, "struct")) {
        const fs = o.get("fields") orelse return;
        if (fs != .array) return;
        for (fs.array.items) |f| if (f == .object) try leavesOf(arena, f.object.get("type") orelse .null, out);
    } else if (std.mem.eql(u8, kind, "list")) {
        try leavesOf(arena, o.get("element") orelse .null, out);
    } else if (std.mem.eql(u8, kind, "map")) {
        try leavesOf(arena, o.get("key") orelse .null, out);
        try leavesOf(arena, o.get("value") orelse .null, out);
    }
}

/// A new table's schema from the rows' types, every field optional, ids from 1.
fn newSchema(arena: std.mem.Allocator, in: types.Schema, next: *i32) !std.json.Value {
    var fs = std.json.Array.init(arena);
    for (in.fields) |f| try fs.append(try newField(arena, f.name, f.ty, next, 0));
    var o = std.json.ObjectMap.init(arena);
    try o.put("type", .{ .string = "struct" });
    try o.put("schema-id", .{ .integer = 0 });
    try o.put("fields", .{ .array = fs });
    return .{ .object = o };
}

fn newField(arena: std.mem.Allocator, name: []const u8, t: types.Type, next: *i32, depth: usize) anyerror!std.json.Value {
    next.* += 1;
    var o = std.json.ObjectMap.init(arena);
    try o.put("id", .{ .integer = next.* });
    try o.put("name", .{ .string = name });
    try o.put("required", .{ .bool = false });
    try o.put("type", try newType(arena, name, t, next, depth));
    return .{ .object = o };
}

fn newType(arena: std.mem.Allocator, name: []const u8, t: types.Type, next: *i32, depth: usize) anyerror!std.json.Value {
    if (depth >= types.max_nesting) return refuse("column `{s}` nests deeper than {d} levels", .{ name, types.max_nesting });
    if (t.unknown) return .{ .string = "string" };
    switch (t.kind) {
        .bool => return .{ .string = "boolean" },
        .int => return .{ .string = "long" },
        .float => return .{ .string = "double" },
        .decimal => return .{ .string = try dtypes_decimal(arena, t) },
        .string => return .{ .string = "string" },
        .bytes => return .{ .string = "binary" },
        .date => return .{ .string = "date" },
        .time => return .{ .string = "time" },
        .timestamp => return .{ .string = "timestamptz" },
        .@"struct" => {
            var fs = std.json.Array.init(arena);
            for (t.fields orelse &.{}) |f| try fs.append(try newField(arena, f.name, f.ty, next, depth + 1));
            var o = std.json.ObjectMap.init(arena);
            try o.put("type", .{ .string = "struct" });
            try o.put("fields", .{ .array = fs });
            return .{ .object = o };
        },
        .array => {
            next.* += 1;
            const eid = next.*;
            var o = std.json.ObjectMap.init(arena);
            try o.put("type", .{ .string = "list" });
            try o.put("element-id", .{ .integer = eid });
            try o.put("element", try newType(arena, name, column.childType(t), next, depth + 1));
            try o.put("element-required", .{ .bool = false });
            return .{ .object = o };
        },
        .map => {
            const kv = t.fields orelse &.{};
            if (kv.len != 2) return refuse("column `{s}` is a map without a key and a value", .{name});
            next.* += 1;
            const kid = next.*;
            next.* += 1;
            const vid = next.*;
            var o = std.json.ObjectMap.init(arena);
            try o.put("type", .{ .string = "map" });
            try o.put("key-id", .{ .integer = kid });
            try o.put("key", try newType(arena, name, kv[0].ty, next, depth + 1));
            try o.put("value-id", .{ .integer = vid });
            try o.put("value", try newType(arena, name, kv[1].ty, next, depth + 1));
            try o.put("value-required", .{ .bool = false });
            return .{ .object = o };
        },
    }
}

/// A decimal's Iceberg type name, at the precision a new Delta table gives it.
fn dtypes_decimal(arena: std.mem.Allocator, t: types.Type) ![]const u8 {
    const d = @import("delta_types.zig").createdDecimal(t) orelse return refuse("a decimal whose scale {d} exceeds its precision cannot be an Iceberg column", .{t.scale});
    return msgfmt.allocPrint(arena, "decimal({d}, {d})", .{ d.precision, d.scale });
}

/// The default spec of an existing table, each field's source a top-level column.
pub fn specOf(arena: std.mem.Allocator, name: []const u8, m: std.json.ObjectMap, id: i64, cols: []const Col) ![]const PartField {
    const list = m.get("partition-specs") orelse return &.{};
    if (list != .array) return &.{};
    const spec = for (list.array.items) |sp| {
        if (sp == .object and int64(sp.object.get("spec-id")) == id) break sp.object;
    } else return refuse("{s} has no partition spec {d}, which it names as its default", .{ name, id });
    const fs = spec.get("fields") orelse return &.{};
    if (fs != .array) return &.{};
    const out = try arena.alloc(PartField, fs.array.items.len);
    for (fs.array.items, out) |f, *o| {
        if (f != .object) return refuse("{s} has a partition field that is not an object", .{name});
        const pname = str(f.object.get("name")) orelse return refuse("{s} has a partition field with no name", .{name});
        const tname = str(f.object.get("transform")) orelse "";
        const tr = Transform.parse(tname) orelse return refuse("{s} is partitioned by `{s}`, a transform basalt does not write", .{ name, tname });
        const src = int64(f.object.get("source-id")) orelse return refuse("{s} has a partition field `{s}` with no source column", .{ name, pname });
        const col = for (cols, 0..) |c, k| {
            if (c.id == src) break k;
        } else return refuse("{s} is partitioned by `{s}` over a column that is not at its top level, which basalt does not write", .{ name, pname });
        o.* = .{ .name = pname, .field_id = std.math.cast(i32, int64(f.object.get("field-id")) orelse 1000) orelse 1000, .col = col, .transform = tr };
    }
    return out;
}

/// A new table's spec from `by`'s entries, field ids from 1000: a column, by
/// identity, or a transform of one as Spark writes it (`year(c)`, `month(c)`,
/// `day(c)`, `hour(c)`, `bucket(N, c)`, `truncate(N, c)`, `void(c)`), named as
/// Spark names it (`c_day`, `c_bucket`, `c_trunc`).
fn newSpec(arena: std.mem.Allocator, name: []const u8, by: []const []const u8, cols: []const Col) ![]PartField {
    const out = try arena.alloc(PartField, by.len);
    for (by, out, 0..) |b, *o, i| {
        const e = partEntry(b) orelse return refuse("`partition_by` entry `{s}` is no column or transform of one: write `c`, `year(c)`, `month(c)`, `day(c)`, `hour(c)`, `bucket(N, c)` or `truncate(N, c)`", .{b});
        const col = for (cols, 0..) |c, k| {
            if (std.ascii.eqlIgnoreCase(c.name, e.col)) break k;
        } else return refuse("`partition_by` names `{s}`, which is no column of the rows written to {s}", .{ e.col, name });
        const c = cols[col];
        if (c.ty.isNested()) return refuse("`partition_by` names `{s}`, a nested column, which cannot partition {s}", .{ e.col, name });
        const prim = if (c.json == .string) c.json.string else "";
        if (!applies(e.transform, prim)) return refuse("`partition_by` entry `{s}`: `{s}` is {s}, which `{s}` does not partition", .{ b, c.name, prim, try transformName(arena, e.transform) });
        const suffix: []const u8 = switch (e.transform) {
            .identity => "",
            .bucket => "_bucket",
            .truncate => "_trunc",
            .void => "_null",
            inline else => |_, tag| "_" ++ @tagName(tag),
        };
        o.* = .{ .name = try std.mem.concat(arena, u8, &.{ c.name, suffix }), .field_id = @intCast(1000 + i), .col = col, .transform = e.transform };
        for (out[0..i]) |x| if (std.mem.eql(u8, x.name, o.name)) return refuse("`partition_by` names partition `{s}` twice", .{o.name});
    }
    return out;
}

const PartEntry = struct { col: []const u8, transform: Transform };

fn partEntry(b: []const u8) ?PartEntry {
    const open = std.mem.indexOfScalar(u8, b, '(') orelse return .{ .col = b, .transform = .identity };
    if (b[b.len - 1] != ')') return null;
    const f = std.mem.trim(u8, b[0..open], " \t");
    var args: [3][]const u8 = undefined;
    var n: usize = 0;
    var it = std.mem.splitScalar(u8, b[open + 1 .. b.len - 1], ',');
    while (it.next()) |x| : (n += 1) {
        if (n == args.len) return null;
        args[n] = std.mem.trim(u8, x, " \t");
        if (args[n].len == 0) return null;
    }
    const Simple = enum { identity, year, years, month, months, day, days, date, hour, hours, date_hour, void };
    if (std.meta.stringToEnum(Simple, f)) |s| {
        if (n != 1) return null;
        const t: Transform = switch (s) {
            .identity => .identity,
            .year, .years => .year,
            .month, .months => .month,
            .day, .days, .date => .day,
            .hour, .hours, .date_hour => .hour,
            .void => .void,
        };
        return .{ .col = args[0], .transform = t };
    }
    const bucket = std.mem.eql(u8, f, "bucket");
    if (!bucket and !std.mem.eql(u8, f, "truncate")) return null;
    if (n != 2) return null;
    const first = std.fmt.parseInt(u32, args[0], 10) catch null;
    const w = first orelse (std.fmt.parseInt(u32, args[1], 10) catch return null);
    if (w == 0) return null;
    const col = if (first != null) args[1] else args[0];
    return .{ .col = col, .transform = if (bucket) .{ .bucket = w } else .{ .truncate = w } };
}

test "a partition_by entry is a column or a transform of one, its width on either side" {
    const day = partEntry("day(ts)").?;
    try std.testing.expectEqualStrings("ts", day.col);
    try std.testing.expect(day.transform == .day);
    try std.testing.expect(partEntry("days(ts)").?.transform == .day);
    try std.testing.expectEqual(@as(u32, 16), partEntry("bucket(16, id)").?.transform.bucket);
    try std.testing.expectEqual(@as(u32, 4), partEntry("truncate(s, 4)").?.transform.truncate);
    try std.testing.expectEqualStrings("s", partEntry("truncate(s, 4)").?.col);
    try std.testing.expect(partEntry("region").?.transform == .identity);
    for ([_][]const u8{ "bucket(id)", "bucket(0, id)", "nope(ts)", "day(ts", "day()", "day(a, b)" }) |bad| try std.testing.expect(partEntry(bad) == null);
    try std.testing.expect(applies(.day, "timestamptz"));
    try std.testing.expect(applies(.{ .truncate = 4 }, "decimal(10,2)"));
    try std.testing.expect(!applies(.hour, "date"));
    try std.testing.expect(!applies(.{ .truncate = 4 }, "double"));
}

/// Whether transform `t` partitions a column of Iceberg primitive type `prim`, as
/// the spec's table of transforms has it.
fn applies(t: Transform, prim: []const u8) bool {
    const is = struct {
        fn any(p: []const u8, names: []const []const u8) bool {
            for (names) |x| if (std.mem.eql(u8, p, x)) return true;
            return false;
        }
    }.any;
    const ts = [_][]const u8{ "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns" };
    const dec = std.mem.startsWith(u8, prim, "decimal");
    return switch (t) {
        .identity, .void => true,
        .year, .month, .day => is(prim, &ts) or std.mem.eql(u8, prim, "date"),
        .hour => is(prim, &ts),
        .bucket => dec or std.mem.startsWith(u8, prim, "fixed") or is(prim, &(ts ++ [_][]const u8{ "int", "long", "date", "time", "string", "uuid", "binary" })),
        .truncate => dec or is(prim, &.{ "int", "long", "string", "binary" }),
    };
}

fn specJson(arena: std.mem.Allocator, p: *const Plan, id: i64) !std.json.Value {
    return specValue(arena, p.parts, p.cols, id);
}

fn specValue(arena: std.mem.Allocator, parts: []const PartField, cols: []const Col, id: i64) !std.json.Value {
    var fs = std.json.Array.init(arena);
    for (parts) |pf| {
        var o = std.json.ObjectMap.init(arena);
        try o.put("name", .{ .string = pf.name });
        try o.put("transform", .{ .string = try transformName(arena, pf.transform) });
        try o.put("source-id", .{ .integer = cols[pf.col].id });
        try o.put("field-id", .{ .integer = pf.field_id });
        try fs.append(.{ .object = o });
    }
    var o = std.json.ObjectMap.init(arena);
    try o.put("spec-id", .{ .integer = id });
    try o.put("fields", .{ .array = fs });
    return .{ .object = o };
}

const NewSpec = struct { id: i64, parts: []const PartField };

/// The spec `by` partitions an existing table by, when it is not its default
/// spec: one of its earlier specs of the same fields made the default again, or a
/// new one added (`ev`), a field an earlier spec had keeping its field id, a new
/// one numbered past `last-partition-id`, as Iceberg evolves a spec.
fn evolveSpec(arena: std.mem.Allocator, name: []const u8, m: std.json.ObjectMap, by: []const []const u8, cols: []const Col, ev: *Evolution) !?NewSpec {
    const want = try newSpec(arena, name, by, cols);
    const specs: []const std.json.Value = if (m.get("partition-specs")) |x| (if (x == .array) x.array.items else &.{}) else &.{};
    var max_id: i64 = -1;
    for (specs) |sp| {
        if (sp != .object) continue;
        const id = int64(sp.object.get("spec-id")) orelse continue;
        max_id = @max(max_id, id);
        if (!try sameSpec(arena, sp.object, want, cols)) continue;
        if (id == ev.base_spec) return null;
        ev.set_spec = id;
        ev.last_partition_id = int64(m.get("last-partition-id")) orelse 999;
        return .{ .id = id, .parts = try specOf(arena, name, m, id, cols) };
    }
    var last = int64(m.get("last-partition-id")) orelse 999;
    for (want) |*pf| pf.field_id = reused: {
        for (specs) |sp| if (sp == .object) if (sp.object.get("fields")) |fs| if (fs == .array) for (fs.array.items) |f| {
            if (f != .object) continue;
            if (int64(f.object.get("source-id")) != cols[pf.col].id) continue;
            const t = str(f.object.get("transform")) orelse continue;
            if (!std.mem.eql(u8, t, try transformName(arena, pf.transform))) continue;
            break :reused std.math.cast(i32, int64(f.object.get("field-id")) orelse continue) orelse continue;
        };
        last += 1;
        break :reused std.math.cast(i32, last) orelse return refuse("{s} has run out of partition field ids", .{name});
    };
    ev.spec = try specValue(arena, want, cols, max_id + 1);
    ev.set_spec = max_id + 1;
    ev.last_partition_id = last;
    return .{ .id = max_id + 1, .parts = want };
}

/// Whether spec `sp` partitions by `want`'s fields: the same source columns by
/// the same transforms, in order.
fn sameSpec(arena: std.mem.Allocator, sp: std.json.ObjectMap, want: []const PartField, cols: []const Col) !bool {
    const fs = sp.get("fields") orelse return want.len == 0;
    if (fs != .array or fs.array.items.len != want.len) return false;
    for (fs.array.items, want) |f, w| {
        if (f != .object) return false;
        if (int64(f.object.get("source-id")) != cols[w.col].id) return false;
        const t = str(f.object.get("transform")) orelse return false;
        if (!std.mem.eql(u8, t, try transformName(arena, w.transform))) return false;
    }
    return true;
}

fn transformName(arena: std.mem.Allocator, t: Transform) ![]const u8 {
    return switch (t) {
        .bucket => |n| msgfmt.allocPrint(arena, "bucket[{d}]", .{n}),
        .truncate => |n| msgfmt.allocPrint(arena, "truncate[{d}]", .{n}),
        else => @tagName(t),
    };
}

/// Partition value of `v` (a value of column type `ty`) under transform `t`: NULL
/// stays NULL, a temporal value counts whole years, months, days or hours from
/// 1970, `bucket[N]` hashes the value's bytes (Murmur3, as the spec gives them),
/// `truncate[W]` floors a number to a multiple of W or cuts text to W characters.
pub fn transformed(t: Transform, ty: types.Type, v: Value) !Value {
    if (v == .null) return .null;
    switch (t) {
        .identity => return v,
        .void => return .null,
        .year, .month, .day, .hour => {
            const us: i64 = switch (v) {
                .date => |d| @as(i64, d) * civil.us_per_day,
                .timestamp => |x| x,
                else => return error.IcebergTransformType,
            };
            const days = civil.dayOf(us);
            return switch (t) {
                .day => .{ .date = std.math.cast(i32, days) orelse return error.IcebergTransformType },
                .hour => .{ .int = @divFloor(us, 3600 * civil.us_per_sec) },
                else => blk: {
                    const d = civil.civilFromDays(days);
                    const years = d.y - 1970;
                    break :blk .{ .int = if (t == .year) years else years * 12 + @as(i64, d.m) - 1 };
                },
            };
        },
        .bucket => |n| {
            var buf: [16]u8 = undefined;
            const bytes: []const u8 = switch (v) {
                .int => |x| blk: {
                    std.mem.writeInt(i64, buf[0..8], x, .little);
                    break :blk buf[0..8];
                },
                .date => |x| blk: {
                    std.mem.writeInt(i64, buf[0..8], x, .little);
                    break :blk buf[0..8];
                },
                .time, .timestamp => |x| blk: {
                    std.mem.writeInt(i64, buf[0..8], x, .little);
                    break :blk buf[0..8];
                },
                .string, .bytes => |s| s,
                .decimal => |d| blk: {
                    const m = decimal.minimalBigEndian(d.unscaled);
                    const len = m.bytes.len - m.start;
                    @memcpy(buf[0..len], m.bytes[m.start..]);
                    break :blk buf[0..len];
                },
                else => return error.IcebergTransformType,
            };
            const h: u32 = murmur3(bytes);
            return .{ .int = @mod(@as(i64, h & 0x7fffffff), @as(i64, n)) };
        },
        .truncate => |w| switch (v) {
            .int => |x| return .{ .int = x - @mod(x, @as(i64, w)) },
            .decimal => |d| {
                var out = d;
                const u = d.unscaled;
                out.unscaled = u - @mod(u, @as(i128, w));
                return .{ .decimal = out };
            },
            .string => |s| {
                var n: usize = 0;
                var chars: u32 = 0;
                while (n < s.len and chars < w) : (chars += 1) n += std.unicode.utf8ByteSequenceLength(s[n]) catch 1;
                return .{ .string = s[0..@min(n, s.len)] };
            },
            .bytes => |s| return .{ .bytes = s[0..@min(s.len, w)] },
            else => {
                _ = ty;
                return error.IcebergTransformType;
            },
        },
    }
}

/// Murmur3's x86 32-bit hash with seed 0, as Iceberg's bucket transform takes it
/// (std's `Murmur3_32` gives other values for the same bytes).
fn murmur3(data: []const u8) u32 {
    const c1: u32 = 0xcc9e2d51;
    const c2: u32 = 0x1b873593;
    var h: u32 = 0;
    const blocks = data.len / 4;
    for (0..blocks) |i| {
        var k = std.mem.readInt(u32, data[i * 4 ..][0..4], .little);
        k *%= c1;
        k = std.math.rotl(u32, k, 15);
        k *%= c2;
        h ^= k;
        h = std.math.rotl(u32, h, 13);
        h = h *% 5 +% 0xe6546b64;
    }
    const tail = data[blocks * 4 ..];
    var k: u32 = 0;
    if (tail.len >= 3) k ^= @as(u32, tail[2]) << 16;
    if (tail.len >= 2) k ^= @as(u32, tail[1]) << 8;
    if (tail.len >= 1) {
        k ^= tail[0];
        k *%= c1;
        k = std.math.rotl(u32, k, 15);
        k *%= c2;
        h ^= k;
    }
    h ^= @truncate(data.len);
    h ^= h >> 16;
    h *%= 0x85ebca6b;
    h ^= h >> 13;
    h *%= 0xc2b2ae35;
    h ^= h >> 16;
    return h;
}

/// The basalt type a partition field's values are.
fn resultType(pf: PartField, cols: []const Col) types.Type {
    return switch (pf.transform) {
        .identity, .truncate => cols[pf.col].ty,
        .day => types.Type.init(.date),
        .void => cols[pf.col].ty,
        else => types.Type.init(.int),
    };
}

/// A partition field as the manifest's `partition` record holds it, Avro field JSON.
fn partitionAvro(arena: std.mem.Allocator, pf: PartField, cols: []const Col) ![]const u8 {
    const src = cols[pf.col];
    const prim = if (src.json == .string) src.json.string else "";
    const t: []const u8 = switch (pf.transform) {
        .year, .month, .hour, .bucket => "\"int\"",
        .day => "{\"type\":\"int\",\"logicalType\":\"date\"}",
        .identity, .truncate, .void => try avroPrim(arena, prim),
    };
    var aw = std.Io.Writer.Allocating.init(arena);
    try aw.writer.writeAll("{\"name\":");
    try std.json.Stringify.value(pf.name, .{}, &aw.writer);
    try aw.writer.print(",\"type\":[\"null\",{s}],\"default\":null,\"field-id\":{d}}}", .{ t, pf.field_id });
    return aw.written();
}

fn avroPrim(arena: std.mem.Allocator, prim: []const u8) ![]const u8 {
    const Case = struct { []const u8, []const u8 };
    for ([_]Case{
        .{ "boolean", "\"boolean\"" },                                                                        .{ "int", "\"int\"" },                                                                                 .{ "long", "\"long\"" },
        .{ "float", "\"float\"" },                                                                            .{ "double", "\"double\"" },                                                                           .{ "string", "\"string\"" },
        .{ "binary", "\"bytes\"" },                                                                           .{ "date", "{\"type\":\"int\",\"logicalType\":\"date\"}" },                                            .{ "time", "{\"type\":\"long\",\"logicalType\":\"time-micros\"}" },
        .{ "timestamp", "{\"type\":\"long\",\"logicalType\":\"timestamp-micros\",\"adjust-to-utc\":false}" }, .{ "timestamptz", "{\"type\":\"long\",\"logicalType\":\"timestamp-micros\",\"adjust-to-utc\":true}" },
    }) |c| if (std.mem.eql(u8, prim, c[0])) return c[1];
    if (itypes.primitive(prim)) |t| if (t.kind == .decimal)
        return msgfmt.allocPrint(arena, "{{\"type\":\"bytes\",\"logicalType\":\"decimal\",\"precision\":{d},\"scale\":{d}}}", .{ t.precision, t.scale });
    return refuse("a partition over a `{s}` column, which basalt does not write", .{prim});
}

/// A partition value in Avro, after its union branch.
fn encodePart(e: Enc, v: Value) !void {
    switch (v) {
        .null => return e.none(),
        else => try e.some(),
    }
    switch (v) {
        .bool => |b| try e.boolean(b),
        .int, .time, .timestamp => |x| try e.long(x),
        .date => |d| try e.long(d),
        .float => |f| try e.out.appendSlice(&std.mem.toBytes(f)),
        .string, .bytes => |s| try e.bytes(s),
        .decimal => |d| {
            const m = decimal.minimalBigEndian(d.unscaled);
            try e.bytes(m.bytes[m.start..]);
        },
        else => return error.IcebergTransformType,
    }
}

/// A partition value as a folder name's text.
/// A partition value as a folder name shows it, as Iceberg's `toHumanString` does:
/// a year as `1992`, a month `1992-03`, a day `1992-03-04`, an hour `1992-03-04-10`,
/// any other value as its text; percent-encoded.
fn partText(arena: std.mem.Allocator, t: Transform, v: Value) ![]const u8 {
    var buf = std.array_list.Managed(u8).init(arena);
    const raw: []const u8 = switch (v) {
        .null => "null",
        .bool => |b| if (b) "true" else "false",
        .int => |x| switch (t) {
            .year => try msgfmt.allocPrint(arena, "{d:0>4}", .{@as(u64, @intCast(@max(0, 1970 + x)))}),
            .month => try msgfmt.allocPrint(arena, "{d:0>4}-{d:0>2}", .{ @as(u64, @intCast(@max(0, 1970 + @divFloor(x, 12)))), @as(u64, @intCast(@mod(x, 12) + 1)) }),
            .hour => blk: {
                const c = civil.civilFromDays(@divFloor(x, 24));
                break :blk try msgfmt.allocPrint(arena, "{d:0>4}-{d:0>2}-{d:0>2}-{d:0>2}", .{ @as(u64, @intCast(@max(0, c.y))), c.m, c.d, @as(u64, @intCast(@mod(x, 24))) });
            },
            else => try msgfmt.allocPrint(arena, "{d}", .{x}),
        },
        .date => |d| blk: {
            const c = civil.civilFromDays(d);
            break :blk try msgfmt.allocPrint(arena, "{d:0>4}-{d:0>2}-{d:0>2}", .{ @as(u64, @intCast(@max(0, c.y))), c.m, c.d });
        },
        .string => |s| s,
        else => try @import("../../exec/eval/format.zig").valueToString(arena, v),
    };
    try percent.encode(&buf, raw);
    return buf.items;
}

test "a partition folder names its value as Iceberg's human string does" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("1992", try partText(a, .year, .{ .int = 22 }));
    try std.testing.expectEqualStrings("1969-12", try partText(a, .month, .{ .int = -1 }));
    try std.testing.expectEqualStrings("2026-01-01-10", try partText(a, .hour, .{ .int = 490906 }));
    try std.testing.expectEqualStrings("3", try partText(a, .{ .bucket = 4 }, .{ .int = 3 }));
}

/// A finished data file, as its manifest entry records it.
const Written = struct {
    /// Its path as the metadata records it.
    path: []const u8,
    size: u64,
    rows: i64,
    part: []const Value,
    nulls: []const Pair,
    values: []const Pair,
    lower: []const Bound,
    upper: []const Bound,
};

pub const Pair = struct { id: i32, n: i64 };
pub const Bound = struct { id: i32, bytes: []const u8 };

const Open = struct {
    mem: *std.heap.ArenaAllocator,
    writer: *pqwrite.Writer,
    /// As the metadata records it, and as basalt writes it.
    path: []const u8,
    full: []const u8,
    part: []const Value,
    used: u64,
};

pub const Sink = struct {
    gpa: std.mem.Allocator,
    plan_arena: std.mem.Allocator,
    mem: std.heap.ArenaAllocator,
    plan: *const Plan,
    file_schema: types.Schema,
    phys: []const pqwrite.Physical,
    ids: []const ?i32,
    files: std.StringArrayHashMapUnmanaged(*Open) = .empty,
    done: std.ArrayListUnmanaged(Written) = .empty,
    begun: std.ArrayListUnmanaged([]const u8) = .empty,
    tick: u64 = 0,
    closed: bool = false,
    /// The snapshot the commit made.
    committed: ?i64 = null,
    /// The rows held to be written sorted by the table's sort order; null when it
    /// has none, or when they passed the memory a run with no spill space may hold.
    sorter: ?*Sorter = null,
    /// Whether every data file is sorted by the table's sort order.
    sorted: bool = false,
    /// The writer a plain write's units are opened from (`Unit`), each encoded on
    /// the lane that read its rows and placed in the open file as it commits; null
    /// where the rows are partitioned, sorted or carry their row lineage.
    model: ?*pqwrite.Writer = null,

    pub fn open(gpa: std.mem.Allocator, plan_arena: std.mem.Allocator, p: *const Plan) !*Sink {
        return openSorting(gpa, plan_arena, p, .{});
    }

    /// A sink whose rows are sorted with `so`'s spill space and memory.
    pub fn openSorting(gpa: std.mem.Allocator, plan_arena: std.mem.Allocator, p: *const Plan, so: SortOpts) !*Sink {
        const self = try plan_arena.create(Sink);
        self.* = .{ .gpa = gpa, .plan_arena = plan_arena, .mem = std.heap.ArenaAllocator.init(gpa), .plan = p, .file_schema = undefined, .phys = &.{}, .ids = &.{} };
        errdefer self.mem.deinit();
        const a = self.mem.allocator();
        const lineage: usize = if (p.row_id_src != null) 2 else 0;
        const fields = try a.alloc(types.Schema.Field, p.cols.len + lineage);
        const phys = try a.alloc(pqwrite.Physical, p.cols.len + lineage);
        var ids = std.array_list.Managed(?i32).init(a);
        for (p.cols, fields[0..p.cols.len], phys[0..p.cols.len]) |c, *f, *ph| {
            f.* = .{ .name = c.name, .ty = c.ty };
            ph.* = c.phys;
            try elementIds(&ids, c.id, c.json);
        }
        if (lineage > 0) {
            const int_ty = types.Type.init(.int).asNullable();
            fields[p.cols.len] = .{ .name = "_row_id", .ty = int_ty };
            fields[p.cols.len + 1] = .{ .name = "_last_updated_sequence_number", .ty = int_ty };
            phys[p.cols.len] = .{};
            phys[p.cols.len + 1] = .{};
            try ids.appendSlice(&.{ row_id_field, row_seq_field });
        }
        self.file_schema = .{ .fields = fields };
        self.phys = phys;
        self.ids = ids.items;
        if (p.order.len > 0) {
            self.sorter = try Sorter.init(gpa, p, &self.file_schema, so);
            self.sorted = true;
        }
        if (p.parts.len == 0 and self.sorter == null and p.row_id_src == null) {
            const m = try pqwrite.Writer.openModel(a, self.file_schema, p.codec, self.phys);
            m.encodings = p.encodings;
            self.model = m;
        }
        return self;
    }

    pub fn sink(self: *Sink) driver.Sink {
        return .{ .ptr = self, .vtable = if (self.model != null) &unit_vtable else &vtable };
    }

    const vtable = driver.sinkVTable(Sink);
    const unit_vtable = blk: {
        var v = driver.sinkVTable(Sink);
        v.openUnit = Unit.open;
        v.unit_rows = pqwrite.Writer.unit_rows;
        break :blk v;
    };

    /// A unit of a plain write's rows: checked, shaped to the table's columns and
    /// encoded on the lane that read them; placed in the open data file, which
    /// rolls past `roll_bytes`, when the unit commits in order.
    const Unit = struct {
        sink: *Sink,
        inner: driver.UnitEncoder,

        fn open(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!driver.UnitEncoder {
            const s: *Sink = @ptrCast(@alignCast(ptr));
            const u = try arena.create(Unit);
            u.* = .{ .sink = s, .inner = try s.model.?.openUnit(arena) };
            return .{ .ptr = u, .vtable = &unit_enc };
        }

        fn write(ptr: *anyopaque, arena: std.mem.Allocator, b: Batch) anyerror!void {
            const u: *Unit = @ptrCast(@alignCast(ptr));
            if (b.len == 0) return;
            try u.sink.check(b);
            try u.inner.write(arena, try u.sink.shape(arena, b));
        }

        fn seal(ptr: *anyopaque) anyerror!void {
            const u: *Unit = @ptrCast(@alignCast(ptr));
            return u.inner.seal();
        }

        fn place(ptr: *anyopaque) anyerror!void {
            const u: *Unit = @ptrCast(@alignCast(ptr));
            const s = u.sink;
            const o = try s.fileFor("", &.{});
            o.writer.takeUnit(u.inner) catch |e| return s.explainWrite(e);
            s.tick += 1;
            o.used = s.tick;
            if (o.writer.offset >= roll_bytes) try s.finishFile("");
        }

        fn drop(ptr: *anyopaque) void {
            const u: *Unit = @ptrCast(@alignCast(ptr));
            u.inner.discard();
        }

        const unit_enc = driver.UnitEncoder.VTable{ .write = write, .seal = seal, .commit = place, .discard = drop };
    };

    pub fn writeBatch(self: *Sink, arena: std.mem.Allocator, b: Batch) !void {
        if (b.len == 0) return;
        try self.check(b);
        const tb = try self.shape(arena, b);
        if (self.sorter) |s| {
            if (try s.take(arena, tb)) return;
            try self.unsorted(arena);
        }
        return self.writeShaped(arena, tb);
    }

    /// Incoming rows `b` as the table's columns, in its order: each column taken
    /// as the table holds it, one the rows lack NULL.
    fn shape(self: *Sink, arena: std.mem.Allocator, b: Batch) !Batch {
        const p = self.plan;
        const cols = try arena.alloc(column.Column, self.file_schema.fields.len);
        const join = @import("../../exec/op/join.zig");
        for (p.cols, cols[0..p.cols.len]) |c, *out| {
            const k = c.src orelse {
                out.* = try join.nullColumn(arena, c.ty, b.len);
                continue;
            };
            out.* = try asTable(arena, p, c, b.columns[k]);
        }
        if (p.row_id_src) |k| {
            const int_ty = types.Type.init(.int).asNullable();
            cols[p.cols.len] = b.columns[k];
            cols[p.cols.len].ty = int_ty;
            cols[p.cols.len + 1] = if (p.row_seq_src) |q| b.columns[q] else try join.nullColumn(arena, int_ty, b.len);
            cols[p.cols.len + 1].ty = int_ty;
        }
        return .{ .schema = &self.file_schema, .columns = cols, .len = b.len };
    }

    /// Gives up sorting, for rows past the memory a run with no spill space may
    /// hold: the rows held so far are written as they came, and the rest after them.
    fn unsorted(self: *Sink, arena: std.mem.Allocator) !void {
        const s = self.sorter orelse return;
        self.sorter = null;
        self.sorted = false;
        defer s.deinit();
        for (s.held.items) |hb| try self.writeShaped(arena, .{ .schema = &self.file_schema, .columns = hb.columns[0..self.file_schema.fields.len], .len = hb.len });
    }

    /// Writes the held rows sorted, then lets go of them.
    fn drainSorted(self: *Sink) !void {
        const s = self.sorter orelse return;
        self.sorter = null;
        defer s.deinit();
        var bm = std.heap.ArenaAllocator.init(self.gpa);
        defer bm.deinit();
        const n = self.file_schema.fields.len;
        try s.sortInto(struct {
            sink: *Sink,
            n: usize,
            fn put(ctx: @This(), a: std.mem.Allocator, b: Batch) !void {
                try ctx.sink.writeShaped(a, .{ .schema = &ctx.sink.file_schema, .columns = b.columns[0..ctx.n], .len = b.len });
            }
        }{ .sink = self, .n = n }, &bm);
    }

    /// Writes rows `b`, the table's columns, to the data files of their partitions.
    fn writeShaped(self: *Sink, arena: std.mem.Allocator, b: Batch) !void {
        const p = self.plan;
        if (p.parts.len == 0) return self.writeRows(arena, b, null, &.{});
        var groups: std.StringArrayHashMapUnmanaged(struct { rows: std.ArrayListUnmanaged(usize), part: []const Value }) = .empty;
        var key = std.array_list.Managed(u8).init(arena);
        const vals = try arena.alloc(Value, p.parts.len);
        for (0..b.len) |r| {
            key.clearRetainingCapacity();
            for (p.parts, vals) |pf, *v| {
                const c = p.cols[pf.col];
                const raw: Value = b.columns[pf.col].getValue(r);
                v.* = transformed(pf.transform, c.ty, raw) catch return refuse("column `{s}` of {s} cannot be partitioned by `{s}` ({s})", .{ c.name, p.name, try transformName(arena, pf.transform), try c.ty.name(arena) });
                try iceberg.valueKey(&key, v.*);
            }
            const gop = try groups.getOrPut(arena, key.items);
            if (!gop.found_existing) {
                gop.key_ptr.* = try arena.dupe(u8, key.items);
                const own = try arena.alloc(Value, vals.len);
                for (own, vals) |*o, v| o.* = try v.own(arena);
                gop.value_ptr.* = .{ .rows = .empty, .part = own };
            }
            try gop.value_ptr.rows.append(arena, r);
        }
        for (groups.keys(), groups.values()) |k, g| try self.writeRowsKeyed(arena, b, g.rows.items, g.part, k);
    }

    /// Refuses a NULL in a required column, and an integer outside an `int` column's range.
    fn check(self: *Sink, b: Batch) !void {
        for (self.plan.cols) |c| {
            const k = c.src orelse continue;
            const col = b.columns[k];
            const narrow = c.phys.int_bits < 64 and col.data == .i64;
            if (!c.required and !narrow) continue;
            for (0..b.len) |r| {
                if (!col.validity.get(r)) {
                    if (c.required) return refuse("column `{s}` is required in {s}, but a row holds NULL in it", .{ c.name, self.plan.name });
                    continue;
                }
                if (!narrow) continue;
                const x = col.data.i64[r];
                if (x < std.math.minInt(i32) or x > std.math.maxInt(i32))
                    return refuse("column `{s}` is `int` in {s}, which cannot hold {d}", .{ c.name, self.plan.name, x });
            }
        }
    }

    fn writeRows(self: *Sink, arena: std.mem.Allocator, b: Batch, rows: ?[]const usize, part: []const Value) !void {
        return self.writeRowsKeyed(arena, b, rows, part, "");
    }

    fn writeRowsKeyed(self: *Sink, arena: std.mem.Allocator, b: Batch, rows: ?[]const usize, part: []const Value, key: []const u8) !void {
        const n = if (rows) |x| x.len else b.len;
        const cols = try arena.alloc(column.Column, self.file_schema.fields.len);
        for (cols, b.columns[0..cols.len]) |*out, src| out.* = if (rows) |x| try column.permute(arena, src, x) else src;
        const o = try self.fileFor(key, part);
        o.writer.writeBatch(arena, .{ .schema = &self.file_schema, .columns = cols, .len = n }) catch |e| return self.explainWrite(e);
        self.tick += 1;
        o.used = self.tick;
        if (o.writer.offset >= roll_bytes) try self.finishFile(key);
    }

    fn explainWrite(self: *Sink, e: anyerror) anyerror {
        if (e == error.OutOfMemory) return e;
        const why = eval.peekFailure(e) orelse @errorName(e);
        return refuse("writing a data file of {s} failed ({s})", .{ self.plan.name, why });
    }

    fn fileFor(self: *Sink, key: []const u8, part: []const Value) !*Open {
        if (self.files.get(key)) |o| return o;
        if (self.files.count() >= max_open) {
            var oldest: usize = 0;
            for (self.files.values(), 0..) |o, i| if (o.used < self.files.values()[oldest].used) {
                oldest = i;
            };
            try self.finishFile(self.files.keys()[oldest]);
        }
        const mem = try self.gpa.create(std.heap.ArenaAllocator);
        mem.* = std.heap.ArenaAllocator.init(self.gpa);
        errdefer {
            mem.deinit();
            self.gpa.destroy(mem);
        }
        const a = mem.allocator();
        var rel = std.array_list.Managed(u8).init(a);
        try rel.appendSlice("data/");
        for (self.plan.parts, part) |pf, v| {
            try percent.encode(&rel, pf.name);
            try rel.append('=');
            try rel.appendSlice(try partText(a, pf.transform, v));
            try rel.append('/');
        }
        try rel.appendSlice(&dlog.uuid());
        try rel.appendSlice(".parquet");
        const full = try std.mem.concat(a, u8, &.{ self.plan.files_root, rel.items });
        const recorded = try std.mem.concat(a, u8, &.{ self.plan.record_root, "/", rel.items });
        if (!objstore.isUrl(full)) if (std.fs.path.dirname(full)) |d| try std.fs.cwd().makePath(d);
        const writer = try pqwrite.Writer.openPhysical(a, full, self.file_schema, self.plan.codec, .truncate, self.phys);
        writer.element_ids = self.ids;
        writer.encodings = self.plan.encodings;
        try self.begun.append(self.mem.allocator(), try self.mem.allocator().dupe(u8, full));
        const kept = try a.alloc(Value, part.len);
        for (kept, part) |*k, v| k.* = try v.own(a);
        const o = try a.create(Open);
        o.* = .{ .mem = mem, .writer = writer, .path = recorded, .full = full, .part = kept, .used = self.tick };
        try self.files.put(self.mem.allocator(), try self.mem.allocator().dupe(u8, key), o);
        return o;
    }

    /// Closes a data file, syncs a local one, and keeps its manifest entry.
    fn finishFile(self: *Sink, key: []const u8) !void {
        const o = self.files.get(key).?;
        _ = self.files.orderedRemove(key);
        defer {
            o.mem.deinit();
            self.gpa.destroy(o.mem);
        }
        const a = self.mem.allocator();
        const sum = o.writer.closeSummary(o.mem.allocator()) catch |e| {
            o.writer.abort();
            return self.explainWrite(e);
        };
        if (!objstore.isUrl(o.full)) {
            const f = try std.fs.cwd().openFile(o.full, .{});
            defer f.close();
            try platform.syncFile(f);
        }
        var nulls = std.array_list.Managed(Pair).init(a);
        var values = std.array_list.Managed(Pair).init(a);
        var lower = std.array_list.Managed(Bound).init(a);
        var upper = std.array_list.Managed(Bound).init(a);
        for (self.plan.cols, sum.columns[0..self.plan.cols.len]) |c, cs| {
            if (c.json != .string) continue;
            try nulls.append(.{ .id = c.id, .n = cs.nulls });
            try values.append(.{ .id = c.id, .n = sum.rows });
            if (!cs.bounded) continue;
            if (cs.min) |v| if (try boundBytes(a, c.json.string, v, .lower)) |bb| try lower.append(.{ .id = c.id, .bytes = bb });
            if (cs.max) |v| if (try boundBytes(a, c.json.string, v, .upper)) |bb| try upper.append(.{ .id = c.id, .bytes = bb });
        }
        const part = try a.alloc(Value, o.part.len);
        for (part, o.part) |*x, v| x.* = try v.own(a);
        try self.done.append(a, .{
            .path = try a.dupe(u8, o.path),
            .size = sum.bytes,
            .rows = sum.rows,
            .part = part,
            .nulls = nulls.items,
            .values = values.items,
            .lower = lower.items,
            .upper = upper.items,
        });
    }

    pub fn close(self: *Sink) !void {
        if (self.closed) return;
        defer self.destroy();
        errdefer self.discard();
        try self.drainSorted();
        while (self.files.count() > 0) try self.finishFile(self.files.keys()[0]);
        const a = self.mem.allocator();
        const made = try a.alloc(Entry, self.done.items.len);
        for (made, self.done.items) |*e, w| e.* = entryOf(self.plan, w, self.sorted);
        self.committed = commit(a, self.plan, .{
            .operation = if (self.plan.mode == .append) "append" else "overwrite",
            .data = made,
            .keep = self.plan.mode == .append,
        }) catch |e| {
            if (e == dlog.Error.DeltaCommitUnsynced) self.begun.clearRetainingCapacity();
            return e;
        };
    }

    /// Its data files closed and their entries kept, for a commit made with others
    /// (an UPDATE's); the sink is done after.
    pub fn entries(self: *Sink) ![]const Entry {
        try self.drainSorted();
        while (self.files.count() > 0) try self.finishFile(self.files.keys()[0]);
        const out = try self.plan_arena.alloc(Entry, self.done.items.len);
        for (out, self.done.items) |*e, w| {
            e.* = entryOf(self.plan, w, self.sorted);
            e.path = try self.plan_arena.dupe(u8, w.path);
            e.part = try ownValues(self.plan_arena, w.part);
            e.nulls = try self.plan_arena.dupe(Pair, w.nulls);
            e.values = try self.plan_arena.dupe(Pair, w.values);
            e.lower = try ownBounds(self.plan_arena, w.lower);
            e.upper = try ownBounds(self.plan_arena, w.upper);
        }
        self.destroy();
        return out;
    }

    pub fn abort(self: *Sink) void {
        if (self.closed) return;
        if (self.sorter) |s| s.deinit();
        self.sorter = null;
        for (self.files.values()) |o| {
            o.writer.abort();
            o.mem.deinit();
            self.gpa.destroy(o.mem);
        }
        self.files.clearRetainingCapacity();
        self.discard();
        self.destroy();
    }

    /// Removes the local data files a failed write made; remote ones stay, orphaned
    /// (no metadata names them), as a failed Delta write's do.
    fn discard(self: *Sink) void {
        for (self.begun.items) |f| if (!objstore.isUrl(f)) std.fs.cwd().deleteFile(f) catch {};
        if (self.committed == null) dropCreated(self.mem.allocator(), self.plan);
    }

    fn destroy(self: *Sink) void {
        if (self.model) |m| m.abort();
        self.model = null;
        self.closed = true;
        self.mem.deinit();
    }
};

/// The spill space, memory and threads a sink sorts its rows with.
pub const SortOpts = struct {
    space: ?Space = null,
    op_memory: usize = 2 << 30,
    threads: usize = 1,
};

/// The rows of a write held to be sorted by the table's sort order before they are
/// written: each batch of the table's columns, then its sort keys (the partition
/// values first, so each partition's rows are together, then the order's fields'
/// values), spooled to the run's spill space, or held in memory when it has none
/// up to `op_memory`. Sorted at the end by the external sort, which spills too.
const Sorter = struct {
    gpa: std.mem.Allocator,
    mem: std.heap.ArenaAllocator,
    plan: *const Plan,
    schema: types.Schema,
    keys: []const op.Sort.Key,
    so: SortOpts,
    held: std.ArrayListUnmanaged(Batch) = .empty,
    held_bytes: usize = 0,
    writer: ?spill.Writer = null,
    run: ?spill.Run = null,

    fn init(gpa: std.mem.Allocator, p: *const Plan, table_schema: *const types.Schema, so: SortOpts) !*Sorter {
        const self = try gpa.create(Sorter);
        self.* = .{ .gpa = gpa, .mem = std.heap.ArenaAllocator.init(gpa), .plan = p, .schema = undefined, .keys = &.{}, .so = so };
        const a = self.mem.allocator();
        const n = table_schema.fields.len;
        const fields = try a.alloc(types.Schema.Field, n + p.parts.len + p.order.len);
        @memcpy(fields[0..n], table_schema.fields);
        const keys = try a.alloc(op.Sort.Key, p.parts.len + p.order.len);
        for (p.parts, 0..) |pf, i| {
            fields[n + i] = .{ .name = try msgfmt.allocPrint(a, "\x00part{d}", .{i}), .ty = resultType(pf, p.cols).asNullable() };
            keys[i] = .{ .idx = n + i, .desc = false, .nulls_first = true };
        }
        for (p.order, 0..) |sf, i| {
            const at = n + p.parts.len + i;
            fields[at] = .{ .name = try msgfmt.allocPrint(a, "\x00sort{d}", .{i}), .ty = resultType(.{ .name = "", .field_id = 0, .col = sf.col, .transform = sf.transform }, p.cols).asNullable() };
            keys[p.parts.len + i] = .{ .idx = at, .desc = sf.desc, .nulls_first = sf.nulls_first };
        }
        self.schema = .{ .fields = fields };
        self.keys = keys;
        return self;
    }

    fn deinit(self: *Sorter) void {
        if (self.writer) |*w| w.abort();
        if (self.run) |r| spill.discard(r);
        self.mem.deinit();
        self.gpa.destroy(self);
    }

    /// Holds rows `b` (the table's columns) with their keys; false when they pass
    /// the memory it may hold with no spill space, and nothing more is held.
    fn take(self: *Sorter, arena: std.mem.Allocator, b: Batch) !bool {
        const p = self.plan;
        const n = b.columns.len;
        const cols = try arena.alloc(column.Column, self.schema.fields.len);
        @memcpy(cols[0..n], b.columns);
        for (p.parts, 0..) |pf, i| cols[n + i] = try keyColumn(arena, p, pf.col, pf.transform, self.schema.fields[n + i].ty, b);
        for (p.order, 0..) |sf, i| {
            const at = n + p.parts.len + i;
            cols[at] = try keyColumn(arena, p, sf.col, sf.transform, self.schema.fields[at].ty, b);
        }
        const kb = Batch{ .schema = &self.schema, .columns = cols, .len = b.len };
        const a = self.mem.allocator();
        if (self.so.space) |sp| {
            if (self.writer == null) self.writer = try spill.Writer.init(sp, a, &self.schema, "iceberg-sort");
            try self.writer.?.write(kb);
            return true;
        }
        self.held_bytes += kb.heapBytes();
        if (self.held_bytes > self.so.op_memory) return false;
        try self.held.append(a, try kb.deepCopy(a));
        return true;
    }

    /// Hands the held rows, sorted, to `out.put` a batch at a time.
    fn sortInto(self: *Sorter, out: anytype, bm: *std.heap.ArenaAllocator) !void {
        if (self.writer) |*w| {
            self.run = try w.finish();
            self.writer = null;
        }
        const a = self.mem.allocator();
        const replay = try a.create(Replay);
        replay.* = .{ .s = self, .schema = self.schema };
        if (self.run) |r| replay.reader = try spill.Reader.open(r);
        defer replay.close();
        const scan = try a.create(op.Scan);
        scan.* = .{ .src = replay.source() };
        const sort = try a.create(op.Sort);
        sort.* = .{ .child = .{ .scan = scan }, .in_schema = &self.schema, .keys = self.keys, .threads = self.so.threads, .space = self.so.space, .spill_at = self.so.op_memory, .gpa = self.gpa };
        defer sort.release();
        const top = op.Op{ .sort = sort };
        while (try top.next(bm.allocator())) |b| {
            try out.put(bm.allocator(), b);
            _ = bm.reset(.retain_capacity);
        }
    }

    const Replay = struct {
        s: *Sorter,
        schema: types.Schema,
        reader: ?spill.Reader = null,
        i: usize = 0,

        pub fn next(self: *Replay, arena: std.mem.Allocator) !?Batch {
            if (self.reader) |*r| return r.next(arena);
            if (self.i >= self.s.held.items.len) return null;
            self.i += 1;
            return self.s.held.items[self.i - 1];
        }

        pub fn close(self: *Replay) void {
            if (self.reader) |*r| r.close();
            self.reader = null;
        }

        fn source(self: *Replay) driver.Source {
            return .{ .ptr = self, .vtable = &vtable };
        }

        const vtable = driver.sourceVTable(Replay);
    };
};

/// Column `col` of rows `b` under transform `t`, as a sort key of type `ty`.
fn keyColumn(arena: std.mem.Allocator, p: *const Plan, col: usize, t: Transform, ty: types.Type, b: Batch) !column.Column {
    const src = b.columns[col];
    if (t == .identity) return src;
    const c = p.cols[col];
    var bd = try column.Builder.initCapacity(arena, ty, b.len);
    for (0..b.len) |r| try bd.append(transformed(t, c.ty, src.getValue(r)) catch return refuse("column `{s}` of {s} cannot be ordered by `{s}` ({s})", .{ c.name, p.name, try transformName(arena, t), try c.ty.name(arena) }));
    return bd.finish();
}

/// Drops the table `p` created in its catalog, for a write that failed before its
/// first commit, so running it again plans it afresh (a `partition_by` with it).
/// Best effort: a table left behind is empty, and the failure stays the write's.
pub fn dropCreated(arena: std.mem.Allocator, p: *const Plan) void {
    if (!p.created) return;
    const s = catalog.Session.open(arena, p.target) catch return;
    s.dropTable() catch {};
}

/// Incoming column `src` as table column `c` holds its values.
pub fn asTable(arena: std.mem.Allocator, p: *const Plan, c: Col, src_in: column.Column) !column.Column {
    var src = src_in;
    if (!c.ty.isNested() and converts(src.ty, c.ty)) src = try castColumn(arena, src, c.ty, c.name, p.name);
    if (c.ty.isNested() and !src.ty.eql(c.ty)) src = try fit.reshape(arena, src, c.ty);
    src.ty = c.ty;
    return src;
}

fn ownValues(arena: std.mem.Allocator, vs: []const Value) ![]const Value {
    const out = try arena.alloc(Value, vs.len);
    for (out, vs) |*o, v| o.* = try v.own(arena);
    return out;
}

fn ownBounds(arena: std.mem.Allocator, bs: []const Bound) ![]const Bound {
    const out = try arena.alloc(Bound, bs.len);
    for (out, bs) |*o, b| o.* = .{ .id = b.id, .bytes = try arena.dupe(u8, b.bytes) };
    return out;
}

/// The field ids of column `id` of type `t` in the order its Parquet schema lists
/// its elements: itself, then a struct's fields, a list's `list` group (no id) and
/// element, a map's `key_value` group (no id), key and value.
fn elementIds(out: *std.array_list.Managed(?i32), id: ?i32, t: std.json.Value) !void {
    try out.append(id);
    if (t != .object) return;
    const o = t.object;
    const kind = str(o.get("type")) orelse "";
    if (std.mem.eql(u8, kind, "struct")) {
        const fs = o.get("fields") orelse return;
        if (fs != .array) return;
        for (fs.array.items) |f| if (f == .object)
            try elementIds(out, std.math.cast(i32, int64(f.object.get("id")) orelse -1), f.object.get("type") orelse .null);
    } else if (std.mem.eql(u8, kind, "list")) {
        try out.append(null);
        try elementIds(out, std.math.cast(i32, int64(o.get("element-id")) orelse -1), o.get("element") orelse .null);
    } else if (std.mem.eql(u8, kind, "map")) {
        try out.append(null);
        try elementIds(out, std.math.cast(i32, int64(o.get("key-id")) orelse -1), o.get("key") orelse .null);
        try elementIds(out, std.math.cast(i32, int64(o.get("value-id")) orelse -1), o.get("value") orelse .null);
    }
}

/// A file's bound of a column of Iceberg primitive `prim`, in the spec's
/// single-value binary form; null for a type basalt keeps none for. A string past
/// 16 characters keeps a cut minimum and no maximum, so each still bounds it.
fn boundBytes(arena: std.mem.Allocator, prim: []const u8, v: Value, which: itypes.Which) !?[]const u8 {
    const eq = std.mem.eql;
    switch (v) {
        .bool => |b| return try arena.dupe(u8, &.{@intFromBool(b)}),
        .int => |x| {
            if (eq(u8, prim, "int")) return try arena.dupe(u8, &std.mem.toBytes(std.mem.nativeToLittle(i32, std.math.cast(i32, x) orelse return null)));
            return try arena.dupe(u8, &std.mem.toBytes(std.mem.nativeToLittle(i64, x)));
        },
        .float => |f| {
            if (std.math.isNan(f)) return null;
            if (eq(u8, prim, "float")) return try arena.dupe(u8, &std.mem.toBytes(std.mem.nativeToLittle(u32, @bitCast(@as(f32, @floatCast(f))))));
            return try arena.dupe(u8, &std.mem.toBytes(std.mem.nativeToLittle(u64, @bitCast(f))));
        },
        .date => |d| return try arena.dupe(u8, &std.mem.toBytes(std.mem.nativeToLittle(i32, d))),
        .time, .timestamp => |x| {
            const raw = if (std.mem.endsWith(u8, prim, "_ns")) x *| 1000 else x;
            return try arena.dupe(u8, &std.mem.toBytes(std.mem.nativeToLittle(i64, raw)));
        },
        .decimal => |d| {
            const m = decimal.minimalBigEndian(d.unscaled);
            return try arena.dupe(u8, m.bytes[m.start..]);
        },
        .string => |s| {
            var n: usize = 0;
            var chars: usize = 0;
            while (n < s.len and chars < 16) : (chars += 1) n += std.unicode.utf8ByteSequenceLength(s[n]) catch 1;
            if (n < s.len and which == .upper) return null;
            return try arena.dupe(u8, s[0..@min(n, s.len)]);
        },
        else => return null,
    }
}

/// A manifest entry a commit adds: a data file, a position delete file, or a
/// deletion vector (a Puffin blob naming the data file it deletes rows of).
pub const Entry = struct {
    content: i64 = 0,
    path: []const u8,
    format: []const u8 = "PARQUET",
    spec: i64,
    part: []const Value,
    rows: i64,
    size: u64,
    nulls: []const Pair = &.{},
    values: []const Pair = &.{},
    lower: []const Bound = &.{},
    upper: []const Bound = &.{},
    referenced: ?[]const u8 = null,
    offset: ?i64 = null,
    length: ?i64 = null,
    /// The sort order its rows are sorted by.
    sort_order: ?i64 = null,
    /// An equality delete file's columns, by field id.
    equality_ids: []const i32 = &.{},
};

/// An entry a commit marks deleted in the manifest listing it: a deletion vector
/// replaced by one holding its rows and more.
pub const Dropped = struct { manifest: []const u8, path: []const u8, offset: ?i64 };

/// A data file a commit's deletes were found in: still live, and deleted by the
/// same vector, for the commit to be made again over another writer's.
pub const Touched = struct { recorded: []const u8, dv: ?Dropped };

/// What a commit changes: the entries it adds, those it drops, and whether the
/// table's other files stay (an append, a DELETE, an UPDATE) or go (a REPLACE).
pub const Change = struct {
    operation: []const u8,
    data: []const Entry = &.{},
    deletes: []const Entry = &.{},
    dropped: []const Dropped = &.{},
    touched: []const Touched = &.{},
    /// The live data files the change was planned over, when another writer's
    /// added rows may change what it does (an UPSERT's keys may match them).
    seen: ?[]const []const u8 = null,
    deleted_rows: i64 = 0,
    /// The rows of the equality delete files it adds.
    equality_rows: i64 = 0,
    keep: bool = true,
    /// What of `dropped` are data files (a compaction's), and their rows and bytes;
    /// the rest are delete files, of `removed_deletes` deleted rows and
    /// `removed_delete_size` bytes.
    removed_data: usize = 0,
    removed_records: i64 = 0,
    removed_size: i64 = 0,
    removed_positions: i64 = 0,
    removed_equalities: i64 = 0,
    removed_delete_size: i64 = 0,
    /// Every delete file that deleted rows of a `touched` file when planned (by
    /// path and offset): made again over another writer's, the change fails when
    /// another now does too.
    deletes_seen: ?[]const Dropped = null,
};

fn entryOf(p: *const Plan, w: Written, sorted: bool) Entry {
    return .{ .path = w.path, .spec = p.spec_id, .part = w.part, .rows = w.rows, .size = w.size, .nulls = w.nulls, .values = w.values, .lower = w.lower, .upper = w.upper, .sort_order = if (sorted) p.order_id else null };
}

/// Writes the manifests, the manifest list and the metadata of the snapshot
/// `change` makes and commits it, again over the newest state as long as another
/// writer wins and the change still applies there; the snapshot's id.
pub fn commit(arena: std.mem.Allocator, p: *const Plan, change: Change) !i64 {
    const snapshot_id: i64 = @intCast(std.crypto.random.int(u63));
    const v3 = p.format_version == 3;
    var news = std.array_list.Managed(NewManifest).init(arena);
    if (change.data.len > 0) try news.append(try writeManifest(arena, p, change.data, snapshot_id, v3, 0, p.spec_id, p.parts));
    var specs = std.AutoArrayHashMapUnmanaged(i64, void).empty;
    for (change.deletes) |d| try specs.put(arena, d.spec, {});
    for (specs.keys()) |sid| {
        var group = std.array_list.Managed(Entry).init(arena);
        for (change.deletes) |d| if (d.spec == sid) try group.append(d);
        const parts = if (sid == p.spec_id) p.parts else try specOf(arena, p.name, p.meta.?, sid, p.cols);
        try news.append(try writeManifest(arena, p, group.items, snapshot_id, v3, 1, sid, parts));
    }
    var added_rows: i64 = 0;
    var added_size: i64 = 0;
    for (change.data) |f| {
        added_rows += f.rows;
        added_size += @intCast(f.size);
    }
    var base = p.meta;
    var base_version = p.meta_version;
    var base_location = p.meta_location;
    var attempt: usize = 0;
    while (attempt < dlog.max_attempts) : (attempt += 1) {
        const st = State.of(base);
        const seq = st.last_seq + 1;
        const first_row_id = st.next_row_id;
        const location = if (base) |b| std.mem.trimRight(u8, str(b.get("location")) orelse p.location, "/") else p.location;
        const files_root = if (p.files_root.len > 0) p.files_root else try dirOf(arena, try table.mapPath(arena, p.target, location));
        const record_root = if (p.record_root.len > 0) p.record_root else location;
        if (attempt > 0 and (change.touched.len > 0 or change.seen != null)) try stillApplies(arena, p, base.?, files_root, change);
        if (attempt > 0) try sameShape(p, base.?);
        var carried: []const Carried = &.{};
        if (change.keep) if (st.current) |cur| {
            const all = try carriedManifests(arena, p, base.?, cur);
            if (attempt > 0) for (change.dropped) |d| {
                for (all) |c| {
                    if (std.mem.eql(u8, c.path, d.manifest)) break;
                } else return refuse("{s}: another writer rewrote the manifests listing files basalt changed while it changed them; run the statement again", .{p.name});
            };
            const out = try arena.alloc(Carried, all.len);
            for (all, out) |c, *o| o.* = if (dropsIn(change.dropped, c.path))
                try rewriteManifest(arena, p, base.?, c, change.dropped, snapshot_id, seq, files_root, record_root)
            else
                c;
            carried = out;
        };
        const list_rel = try msgfmt.allocPrint(arena, "metadata/snap-{d}-{d}-{s}.avro", .{ snapshot_id, attempt + 1, &dlog.uuid() });
        const list = try manifestList(arena, p, carried, news.items, snapshot_id, seq, first_row_id, v3);
        try writeWhole(arena, try std.mem.concat(arena, u8, &.{ files_root, list_rel }), list.bytes);
        const list_path = try std.mem.concat(arena, u8, &.{ record_root, "/", list_rel });
        const snap = try snapshotJson(arena, p, st, change, snapshot_id, seq, list_path, added_rows, added_size, first_row_id, list.row_ids);
        if (p.by_catalog) {
            const s = try catalog.Session.open(arena, p.target);
            const body = try commitBody(arena, p, st, snap, snapshot_id, base);
            if (try s.commit(body)) |_| return snapshot_id;
            const again = (try s.loadTable()) orelse return refuse("{s} was dropped from its catalog while basalt wrote it", .{p.name});
            base = again.metadata;
            base_location = again.metadata_location;
            continue;
        }
        const next_version = base_version + 1;
        const nm = try metadataJson(arena, p, base, snap, snapshot_id, seq, list.row_ids, base_version, base_location);
        const meta_path = try msgfmt.allocPrint(arena, "{s}metadata/v{d}.metadata.json", .{ files_root, next_version });
        if (try dlog.createIfAbsent(arena, meta_path, nm.bytes)) {
            writeWhole(arena, try std.mem.concat(arena, u8, &.{ files_root, "metadata/version-hint.text" }), try msgfmt.allocPrint(arena, "{d}", .{next_version})) catch {};
            deleteOldMetadata(arena, p, nm.meta, nm.dropped);
            return snapshot_id;
        }
        const again = (try latest(arena, p.target, p.name)) orelse return refuse("{s} lost its metadata while basalt wrote it", .{p.name});
        base = again.meta;
        base_version = again.version;
        base_location = "";
    }
    return refuse("{s}: another writer committed first {d} times in a row; the write was not committed", .{ p.name, dlog.max_attempts });
}

/// Refuses a commit made again over another writer's that changed what this
/// write changes too: the table's schema, spec, sort order or format version.
fn sameShape(p: *const Plan, meta: std.json.ObjectMap) !void {
    const ev = p.evolution;
    if (!ev.any()) return;
    const now = [_]?i64{ int64(meta.get("current-schema-id")), int64(meta.get("default-spec-id")), int64(meta.get("default-sort-order-id")), int64(meta.get("format-version")) };
    const was = [_]i64{ ev.base_schema, ev.base_spec, ev.base_order, if (ev.upgrade) 2 else p.format_version };
    for (now, was) |n, w| if ((n orelse 0) != w)
        return refuse("{s}: another writer changed the table's schema, partitioning, sort order or format version while basalt wrote it; run the statement again", .{p.name});
}

/// Applies the plan's `Evolution` to metadata `m`: its new schema, spec and sort
/// order added and made current, the format version raised.
fn applyEvolution(arena: std.mem.Allocator, p: *const Plan, m: *std.json.ObjectMap) !void {
    const ev = p.evolution;
    if (ev.upgrade) {
        try m.put("format-version", .{ .integer = 3 });
        if (m.get("next-row-id") == null) try m.put("next-row-id", .{ .integer = 0 });
    }
    if (ev.schema) |s| {
        try appendTo(arena, m, "schemas", s);
        try m.put("current-schema-id", .{ .integer = p.schema_id });
        try m.put("last-column-id", .{ .integer = ev.last_column_id });
    }
    if (ev.spec) |s| try appendTo(arena, m, "partition-specs", s);
    if (ev.set_spec) |id| {
        try m.put("default-spec-id", .{ .integer = id });
        try m.put("last-partition-id", .{ .integer = ev.last_partition_id });
    }
    if (ev.order) |s| try appendTo(arena, m, "sort-orders", s);
    if (ev.set_order) |id| try m.put("default-sort-order-id", .{ .integer = id });
    try setProperties(arena, m, ev.properties);
}

fn setProperties(arena: std.mem.Allocator, m: *std.json.ObjectMap, props: []const Property) !void {
    if (props.len == 0) return;
    var out = if (m.get("properties")) |x| (if (x == .object) try x.object.clone() else std.json.ObjectMap.init(arena)) else std.json.ObjectMap.init(arena);
    for (props) |pr| try out.put(pr.key, .{ .string = pr.value });
    try m.put("properties", .{ .object = out });
}

/// The catalog's updates that make the plan's `Evolution`, each followed by a
/// comma, and the requirements that the table is still what the write planned over.
fn evolutionUpdates(p: *const Plan, w: *std.Io.Writer) !void {
    const ev = p.evolution;
    if (ev.upgrade) try w.writeAll("{\"action\":\"upgrade-format-version\",\"format-version\":3},");
    if (ev.properties.len > 0) {
        try w.writeAll("{\"action\":\"set-properties\",\"updates\":{");
        for (ev.properties, 0..) |pr, i| {
            if (i > 0) try w.writeByte(',');
            try std.json.Stringify.value(pr.key, .{}, w);
            try w.writeByte(':');
            try std.json.Stringify.value(pr.value, .{}, w);
        }
        try w.writeAll("}},");
    }
    if (ev.schema) |s| {
        try w.writeAll("{\"action\":\"add-schema\",\"schema\":");
        try std.json.Stringify.value(s, .{}, w);
        try w.print(",\"last-column-id\":{d}}},{{\"action\":\"set-current-schema\",\"schema-id\":-1}},", .{ev.last_column_id});
    }
    if (ev.spec) |s| {
        try w.writeAll("{\"action\":\"add-spec\",\"spec\":");
        try std.json.Stringify.value(s, .{}, w);
        try w.writeAll("},{\"action\":\"set-default-spec\",\"spec-id\":-1},");
    } else if (ev.set_spec) |id| try w.print("{{\"action\":\"set-default-spec\",\"spec-id\":{d}}},", .{id});
    if (ev.order) |s| {
        try w.writeAll("{\"action\":\"add-sort-order\",\"sort-order\":");
        try std.json.Stringify.value(s, .{}, w);
        try w.writeAll("},{\"action\":\"set-default-sort-order\",\"sort-order-id\":-1},");
    } else if (ev.set_order) |id| try w.print("{{\"action\":\"set-default-sort-order\",\"sort-order-id\":{d}}},", .{id});
}

fn evolutionRequirements(p: *const Plan, w: *std.Io.Writer) !void {
    const ev = p.evolution;
    if (ev.schema != null) try w.print("{{\"type\":\"assert-current-schema-id\",\"current-schema-id\":{d}}},", .{ev.base_schema});
    if (ev.set_spec != null) try w.print("{{\"type\":\"assert-default-spec-id\",\"default-spec-id\":{d}}},", .{ev.base_spec});
    if (ev.set_order != null) try w.print("{{\"type\":\"assert-default-sort-order-id\",\"default-sort-order-id\":{d}}},", .{ev.base_order});
}

fn dropsIn(dropped: []const Dropped, manifest: []const u8) bool {
    for (dropped) |d| if (std.mem.eql(u8, d.manifest, manifest)) return true;
    return false;
}

/// Refuses a commit another writer's commit has made stale: a data file its
/// deletes delete rows of is gone, or its rows are now deleted by another vector;
/// or, for a change that names the files it saw, a data file was added.
fn stillApplies(arena: std.mem.Allocator, p: *const Plan, meta: std.json.ObjectMap, root: []const u8, change: Change) !void {
    const live = (try iceberg.openLive(arena, p.name, root, meta)).live;
    if (change.seen) |seen| for (live) |l| {
        for (seen) |x| {
            if (std.mem.eql(u8, x, l.data.recorded)) break;
        } else return refuse("{s}: another writer added rows while basalt upserted into it, which its keys may match; run the statement again", .{p.name});
    };
    for (change.touched) |t| {
        const l = for (live) |x| {
            if (std.mem.eql(u8, x.data.recorded, t.recorded)) break x;
        } else return refuse("{s}: another writer removed data file `{s}` while basalt changed its rows; run the statement again", .{ p.name, baseName(t.recorded) });
        const same = if (t.dv) |d| (l.dv != null and std.mem.eql(u8, l.dv.?.recorded, d.path) and l.dv.?.offset == d.offset) else l.dv == null;
        if (!same) return refuse("{s}: another writer deleted rows of data file `{s}` while basalt changed them; run the statement again", .{ p.name, baseName(t.recorded) });
        if (change.deletes_seen) |seen| for (l.deletes) |x| {
            for (seen) |k| {
                if (std.mem.eql(u8, k.path, x.recorded) and k.offset == x.offset) break;
            } else return refuse("{s}: another writer deleted rows of data file `{s}` while basalt changed them; run the statement again", .{ p.name, baseName(t.recorded) });
        };
    }
}

pub const writeFile = writeWhole;

fn writeWhole(arena: std.mem.Allocator, path: []const u8, bytes: []const u8) !void {
    if (!objstore.isUrl(path)) if (std.fs.path.dirname(path)) |d| try std.fs.cwd().makePath(d);
    const o = try Output.open(arena, path, "application/octet-stream", .truncate);
    o.writer().writeAll(bytes) catch |e| {
        o.abort();
        return e;
    };
    try o.finish();
}

/// What a commit reads of the metadata it is made over.
const State = struct {
    last_seq: i64 = 0,
    next_row_id: i64 = 0,
    current: ?std.json.ObjectMap = null,

    fn of(meta: ?std.json.ObjectMap) State {
        const m = meta orelse return .{};
        var st = State{ .last_seq = int64(m.get("last-sequence-number")) orelse 0, .next_row_id = int64(m.get("next-row-id")) orelse 0 };
        var cur = int64(m.get("current-snapshot-id"));
        if (cur == null or cur.? == -1) {
            if (m.get("refs")) |refs| if (refs == .object) if (refs.object.get("main")) |main| if (main == .object) {
                cur = int64(main.object.get("snapshot-id"));
            };
        }
        if (cur) |id| if (m.get("snapshots")) |list| if (list == .array) for (list.array.items) |s| {
            if (s == .object and int64(s.object.get("snapshot-id")) == id) st.current = s.object;
        };
        return st;
    }
};

const NewManifest = struct { path: []const u8, size: i64, files: usize, rows: i64, content: i64, spec: i64 };

/// The partition spec `id`'s fields as a manifest's header names them.
fn specText(arena: std.mem.Allocator, p: *const Plan, id: i64) ![]const u8 {
    var aw = std.Io.Writer.Allocating.init(arena);
    if (id == p.spec_id or p.meta == null) {
        try std.json.Stringify.value((try specJson(arena, p, id)).object.get("fields").?, .{}, &aw.writer);
        return aw.written();
    }
    if (p.meta.?.get("partition-specs")) |list| if (list == .array) for (list.array.items) |sp| {
        if (sp == .object and int64(sp.object.get("spec-id")) == id) {
            try std.json.Stringify.value(sp.object.get("fields") orelse std.json.Value{ .array = std.json.Array.init(arena) }, .{}, &aw.writer);
            return aw.written();
        }
    };
    return "[]";
}

/// One manifest of `entries` (all of content `content` and spec `spec`), each
/// ADDED with its sequence number inherited from the snapshot.
fn writeManifest(arena: std.mem.Allocator, p: *const Plan, entries: []const Entry, snapshot_id: i64, v3: bool, content: i64, spec: i64, parts: []const PartField) !NewManifest {
    const part_fields = try arena.alloc([]const u8, parts.len);
    for (parts, part_fields) |pf, *f| f.* = try partitionAvro(arena, pf, p.cols);
    const schema = try iavro.manifestSchema(arena, part_fields, v3);
    var body = std.array_list.Managed(u8).init(arena);
    const e = Enc{ .out = &body };
    var rows: i64 = 0;
    for (entries) |f| {
        rows += f.rows;
        try e.long(1);
        try e.some();
        try e.long(snapshot_id);
        try e.none();
        try e.none();
        try e.long(f.content);
        try e.bytes(f.path);
        try e.bytes(f.format);
        for (0..parts.len) |i| try encodePart(e, if (i < f.part.len) f.part[i] else .null);
        try e.long(f.rows);
        try e.long(@intCast(f.size));
        try e.none();
        try counts(e, f.values);
        try counts(e, f.nulls);
        try e.none();
        try bounds(e, f.lower);
        try bounds(e, f.upper);
        try e.none();
        try e.none();
        if (f.equality_ids.len > 0) {
            try e.some();
            try e.block(f.equality_ids.len);
            for (f.equality_ids) |id| try e.long(id);
            try e.end();
        } else try e.none();
        try optLong(e, f.sort_order);
        if (v3) {
            try e.none();
            try optString(e, f.referenced);
            try optLong(e, f.offset);
            try optLong(e, f.length);
        }
    }
    var schema_text = std.Io.Writer.Allocating.init(arena);
    try std.json.Stringify.value(p.schema_json, .{}, &schema_text.writer);
    const bytes = try iavro.container(arena, schema, &.{
        .{ "schema", schema_text.written() },
        .{ "schema-id", try msgfmt.allocPrint(arena, "{d}", .{p.schema_id}) },
        .{ "partition-spec", try specText(arena, p, spec) },
        .{ "partition-spec-id", try msgfmt.allocPrint(arena, "{d}", .{spec}) },
        .{ "format-version", try msgfmt.allocPrint(arena, "{d}", .{p.format_version}) },
        .{ "content", if (content == 0) "data" else "deletes" },
    }, entries.len, body.items);
    const rel = try msgfmt.allocPrint(arena, "metadata/{s}-m{d}.avro", .{ &dlog.uuid(), content });
    const root = if (p.files_root.len > 0) p.files_root else return refuse("{s} has no location to write its manifest under", .{p.name});
    try writeWhole(arena, try std.mem.concat(arena, u8, &.{ root, rel }), bytes);
    return .{ .path = try std.mem.concat(arena, u8, &.{ p.record_root, "/", rel }), .size = @intCast(bytes.len), .files = entries.len, .rows = rows, .content = content, .spec = spec };
}

fn optString(e: Enc, v: ?[]const u8) !void {
    if (v) |x| {
        try e.some();
        try e.bytes(x);
    } else try e.none();
}

fn optLong(e: Enc, v: ?i64) !void {
    if (v) |x| {
        try e.some();
        try e.long(x);
    } else try e.none();
}

fn counts(e: Enc, ps: []const Pair) !void {
    if (ps.len == 0) return e.none();
    try e.some();
    try e.block(ps.len);
    for (ps) |x| {
        try e.long(x.id);
        try e.long(x.n);
    }
    try e.end();
}

fn bounds(e: Enc, bs: []const Bound) !void {
    if (bs.len == 0) return e.none();
    try e.some();
    try e.block(bs.len);
    for (bs) |x| {
        try e.long(x.id);
        try e.bytes(x.bytes);
    }
    try e.end();
}

/// A manifest of the snapshot a commit is made over, carried into the new list.
const Carried = struct {
    path: []const u8,
    length: i64,
    spec: i64,
    content: i64,
    seq: i64,
    min_seq: i64,
    added_id: i64,
    counts: [6]i64,
    partitions: ?[]const Summary,
    first_row_id: ?i64,
};

const Summary = struct { contains_null: bool, contains_nan: ?bool, lower: ?[]const u8, upper: ?[]const u8 };

/// A path the metadata names, as basalt reads it: below the folder written when
/// it is below the table's recorded location.
fn localPath(arena: std.mem.Allocator, p: *const Plan, meta: std.json.ObjectMap, recorded: []const u8) ![]const u8 {
    const loc = std.mem.trimRight(u8, str(meta.get("location")) orelse p.location, "/");
    const root = if (p.files_root.len > 0) p.files_root else try dirOf(arena, try table.mapPath(arena, p.target, loc));
    return table.readPath(arena, root, try dirOf(arena, try table.mapPath(arena, p.target, loc)), recorded);
}

fn carriedManifests(arena: std.mem.Allocator, p: *const Plan, meta: std.json.ObjectMap, cur: std.json.ObjectMap) ![]const Carried {
    const ml = str(cur.get("manifest-list")) orelse return refuse("{s}'s current snapshot has no manifest list; basalt writes tables of format 2 and 3", .{p.name});
    const bytes = try table.readWhole(arena, try localPath(arena, p, meta, ml));
    var in = std.Io.Reader.fixed(bytes);
    const r = try avro.Reader.open(arena, platform.gpa, &in, .{});
    defer r.close();
    var out = std.array_list.Managed(Carried).init(arena);
    const cell = delta.cell;
    const at = delta.columnAt;
    while (try r.next(arena)) |b| {
        const c_path = at(b, "manifest_path");
        const c_parts = at(b, "partitions");
        const names = [_][]const u8{ "added_files_count", "existing_files_count", "deleted_files_count", "added_rows_count", "existing_rows_count", "deleted_rows_count" };
        for (0..b.len) |i| {
            var cs: [6]i64 = undefined;
            for (names, &cs) |n, *x| x.* = intOf(cell(at(b, n), i), 0);
            const fr = cell(at(b, "first_row_id"), i);
            const mp = cell(c_path, i);
            if (mp != .string) return refuse("{s} has manifest list `{s}` whose entries are not the spec's: one has no manifest_path text, so basalt cannot carry its manifest into the commit", .{ p.name, baseName(ml) });
            try out.append(.{
                .path = try arena.dupe(u8, mp.string),
                .length = intOf(cell(at(b, "manifest_length"), i), 0),
                .spec = intOf(cell(at(b, "partition_spec_id"), i), 0),
                .content = intOf(cell(at(b, "content"), i), 0),
                .seq = intOf(cell(at(b, "sequence_number"), i), 0),
                .min_seq = intOf(cell(at(b, "min_sequence_number"), i), 0),
                .added_id = intOf(cell(at(b, "added_snapshot_id"), i), 0),
                .counts = cs,
                .partitions = try summaries(arena, c_parts, i),
                .first_row_id = if (fr == .int) fr.int else null,
            });
        }
    }
    return out.items;
}

/// Manifest `c` written again with each entry `dropped` names marked DELETED by
/// this snapshot and the rest EXISTING, their sequence numbers made explicit
/// (an inherited one would read as the new manifest's) and their files' records
/// copied byte for byte; entries the manifest already marked deleted are left out.
/// A data file's inherited first row id is made explicit too, as a dropped entry
/// before it would otherwise shift it.
fn rewriteManifest(arena: std.mem.Allocator, p: *const Plan, meta: std.json.ObjectMap, c: Carried, dropped: []const Dropped, snapshot_id: i64, seq: i64, files_root: []const u8, record_root: []const u8) !Carried {
    _ = seq;
    const bytes = try table.readWhole(arena, try localPath(arena, p, meta, c.path));
    var in = std.Io.Reader.fixed(bytes);
    const r = try avro.Reader.open(arena, platform.gpa, &in, .{});
    defer r.close();
    const root = r.root;
    if (!entryShaped(root)) return refuse("{s} has manifest `{s}` whose entries are not the spec's", .{ p.name, baseName(c.path) });
    const df = root.fields[4].node;
    var body = std.array_list.Managed(u8).init(arena);
    const e = Enc{ .out = &body };
    var n: usize = 0;
    var existing: i64 = 0;
    var deleted: i64 = 0;
    var existing_rows: i64 = 0;
    var deleted_rows: i64 = 0;
    var min_seq: i64 = std.math.maxInt(i64);
    var next_row: ?i64 = if (c.content == 0) c.first_row_id else null;
    while (try r.nextRawBlock()) |blk| {
        var cur = Cursor{ .buf = blk.bytes };
        var k: u64 = 0;
        while (k < blk.count) : (k += 1) {
            const status = try cur.long();
            const sid = try optional(&cur);
            const dseq = try optional(&cur);
            const fseq = try optional(&cur);
            const start = cur.pos;
            var sub = Cursor{ .buf = blk.bytes, .pos = start };
            var path: []const u8 = "";
            var offset: ?i64 = null;
            var rows: i64 = 0;
            var first: ?[2]usize = null;
            var own_first: ?i64 = null;
            for (df.fields) |f| {
                if (std.mem.eql(u8, f.name, "first_row_id") and f.node.kind == .@"union") {
                    const at = sub.pos;
                    own_first = try optional(&sub);
                    first = .{ at, sub.pos };
                } else if (std.mem.eql(u8, f.name, "file_path")) {
                    path = try sub.bytes();
                } else if (std.mem.eql(u8, f.name, "record_count")) {
                    rows = try sub.long();
                } else if (std.mem.eql(u8, f.name, "content_offset") and f.node.kind == .@"union") {
                    offset = try optional(&sub);
                } else try sub.skip(f.node, 0);
            }
            cur.pos = sub.pos;
            if (status == 2) continue;
            const data_seq = dseq orelse c.seq;
            const file_seq = fseq orelse c.seq;
            const drop = for (dropped) |d| {
                if (std.mem.eql(u8, d.manifest, c.path) and std.mem.eql(u8, d.path, path) and d.offset == offset) break true;
            } else false;
            try e.long(if (drop) 2 else 0);
            try e.some();
            try e.long(if (drop) snapshot_id else sid orelse c.added_id);
            try e.some();
            try e.long(data_seq);
            try e.some();
            try e.long(file_seq);
            if (first != null and next_row != null) {
                const id = own_first orelse next_row.?;
                if (own_first == null) next_row.? += @max(0, rows);
                try body.appendSlice(blk.bytes[start..first.?[0]]);
                try e.some();
                try e.long(id);
                try body.appendSlice(blk.bytes[first.?[1]..cur.pos]);
            } else try body.appendSlice(blk.bytes[start..cur.pos]);
            n += 1;
            if (drop) {
                deleted += 1;
                deleted_rows += rows;
            } else {
                existing += 1;
                existing_rows += rows;
                min_seq = @min(min_seq, data_seq);
            }
        }
    }
    var schema_text = std.Io.Writer.Allocating.init(arena);
    try std.json.Stringify.value(p.schema_json, .{}, &schema_text.writer);
    const out = try iavro.container(arena, r.header.schema_text, &.{
        .{ "schema", schema_text.written() },
        .{ "schema-id", try msgfmt.allocPrint(arena, "{d}", .{p.schema_id}) },
        .{ "partition-spec", try specText(arena, p, c.spec) },
        .{ "partition-spec-id", try msgfmt.allocPrint(arena, "{d}", .{c.spec}) },
        .{ "format-version", try msgfmt.allocPrint(arena, "{d}", .{p.format_version}) },
        .{ "content", if (c.content == 0) "data" else "deletes" },
    }, n, body.items);
    const rel = try msgfmt.allocPrint(arena, "metadata/{s}-m{d}.avro", .{ &dlog.uuid(), c.content });
    try writeWhole(arena, try std.mem.concat(arena, u8, &.{ files_root, rel }), out);
    return .{
        .path = try std.mem.concat(arena, u8, &.{ record_root, "/", rel }),
        .length = @intCast(out.len),
        .spec = c.spec,
        .content = c.content,
        .seq = c.seq,
        .min_seq = if (existing > 0) min_seq else c.seq,
        .added_id = snapshot_id,
        .counts = .{ 0, existing, deleted, 0, existing_rows, deleted_rows },
        .partitions = c.partitions,
        .first_row_id = c.first_row_id,
    };
}

const Cursor = @import("../avro/decode.zig").Cursor;

/// Whether manifest entry schema `root` is the spec's as `rewriteManifest` decodes
/// it: a status, three optional numbers, then the data file's record.
fn entryShaped(root: *const avro.Node) bool {
    if (root.kind != .record or root.fields.len < 5) return false;
    if (root.fields[0].node.kind != .int and root.fields[0].node.kind != .long) return false;
    for (root.fields[1..4]) |f| if (f.node.kind != .@"union") return false;
    return root.fields[4].node.kind == .record;
}

/// A `["null", long]` union's value.
fn optional(c: *Cursor) !?i64 {
    const branch = try c.long();
    return if (branch == 0) null else try c.long();
}

fn intOf(v: Value, default: i64) i64 {
    return if (v == .int) v.int else default;
}

/// A manifest list's `partitions` at row `i`, null when absent or declared as
/// another type than the spec's list of field summaries.
fn summaries(arena: std.mem.Allocator, col: ?column.Column, i: usize) !?[]const Summary {
    const l = iceberg.listAt(col, i) orelse return null;
    const kids = iceberg.structFields(l.child) orelse return null;
    if (kids.len < 4) return null;
    const lo: usize = @intCast(l.offsets[i]);
    const hi: usize = @intCast(l.offsets[i + 1]);
    const out = try arena.alloc(Summary, hi - lo);
    for (lo..hi, out) |j, *s| {
        const nan = kids[1].getValue(j);
        const lb = kids[2].getValue(j);
        const ub = kids[3].getValue(j);
        s.* = .{
            .contains_null = kids[0].getValue(j) == .bool and kids[0].getValue(j).bool,
            .contains_nan = if (nan == .bool) nan.bool else null,
            .lower = if (lb == .bytes) try arena.dupe(u8, lb.bytes) else null,
            .upper = if (ub == .bytes) try arena.dupe(u8, ub.bytes) else null,
        };
    }
    return out;
}

/// A manifest list, and how many row ids its data manifests take from the table's
/// `next-row-id`: a version 3 table's new rows, and the rows of manifests written
/// before the table was upgraded to version 3, which have no `first_row_id` yet.
const List = struct { bytes: []const u8, row_ids: i64 };

fn manifestList(arena: std.mem.Allocator, p: *const Plan, carried: []const Carried, news: []const NewManifest, snapshot_id: i64, seq: i64, first_row_id: i64, v3: bool) !List {
    var body = std.array_list.Managed(u8).init(arena);
    const e = Enc{ .out = &body };
    var n: usize = 0;
    var next = first_row_id;
    for (news) |x| if (x.content == 0) {
        next += x.rows;
    };
    for (news) |x| {
        n += 1;
        try e.bytes(x.path);
        try e.long(x.size);
        try e.long(x.spec);
        try e.long(x.content);
        try e.long(seq);
        try e.long(seq);
        try e.long(snapshot_id);
        try e.long(@intCast(x.files));
        try e.long(0);
        try e.long(0);
        try e.long(x.rows);
        try e.long(0);
        try e.long(0);
        try e.none();
        try e.none();
        if (v3) try optLong(e, if (x.content == 0) first_row_id else null);
    }
    for (carried) |c| {
        n += 1;
        try e.bytes(c.path);
        try e.long(c.length);
        try e.long(c.spec);
        try e.long(c.content);
        try e.long(c.seq);
        try e.long(c.min_seq);
        try e.long(c.added_id);
        for (c.counts) |x| try e.long(x);
        if (c.partitions) |ps| {
            try e.some();
            try e.block(ps.len);
            for (ps) |s| {
                try e.boolean(s.contains_null);
                if (s.contains_nan) |x| {
                    try e.some();
                    try e.boolean(x);
                } else try e.none();
                try optString(e, s.lower);
                try optString(e, s.upper);
            }
            try e.end();
        } else try e.none();
        try e.none();
        if (v3) {
            var first = c.first_row_id;
            if (first == null and c.content == 0) {
                first = next;
                next += c.counts[3] + c.counts[4];
            }
            try optLong(e, first);
        }
    }
    return .{ .bytes = try iavro.container(arena, iavro.manifestListSchema(v3), &.{
        .{ "snapshot-id", try msgfmt.allocPrint(arena, "{d}", .{snapshot_id}) },
        .{ "sequence-number", try msgfmt.allocPrint(arena, "{d}", .{seq}) },
        .{ "format-version", try msgfmt.allocPrint(arena, "{d}", .{p.format_version}) },
    }, n, body.items), .row_ids = if (v3) next - first_row_id else 0 };
}

/// The new snapshot: its summary's totals carried from the current snapshot's,
/// or counted afresh when the change keeps none of the table's files.
fn snapshotJson(arena: std.mem.Allocator, p: *const Plan, st: State, change: Change, id: i64, seq: i64, list_path: []const u8, rows: i64, size: i64, first_row_id: i64, row_ids: i64) !std.json.Value {
    var o = std.json.ObjectMap.init(arena);
    try o.put("sequence-number", .{ .integer = seq });
    try o.put("snapshot-id", .{ .integer = id });
    if (st.current) |cur| if (int64(cur.get("snapshot-id"))) |pid| try o.put("parent-snapshot-id", .{ .integer = pid });
    try o.put("timestamp-ms", .{ .integer = std.time.milliTimestamp() });
    var prev = [_]i64{ 0, 0, 0, 0, 0, 0 };
    if (change.keep) if (st.current) |cur| if (cur.get("summary")) |s| if (s == .object) {
        for ([_][]const u8{ "total-records", "total-data-files", "total-files-size", "total-delete-files", "total-position-deletes", "total-equality-deletes" }, &prev) |k, *x| {
            x.* = if (str(s.object.get(k))) |t| std.fmt.parseInt(i64, t, 10) catch 0 else 0;
        }
    };
    var del_size: i64 = 0;
    for (change.deletes) |d| del_size += @intCast(d.size);
    var sum = std.json.ObjectMap.init(arena);
    const n_data: i64 = @intCast(change.data.len);
    const n_del: i64 = @intCast(change.deletes.len);
    const n_gone: i64 = @intCast(change.removed_data);
    const n_drop: i64 = @as(i64, @intCast(change.dropped.len)) - n_gone;
    try sum.put("operation", .{ .string = change.operation });
    if (n_gone > 0) for ([_]struct { []const u8, i64 }{
        .{ "deleted-data-files", n_gone },                                           .{ "deleted-records", change.removed_records },
        .{ "removed-files-size", change.removed_size + change.removed_delete_size }, .{ "removed-position-deletes", change.removed_positions },
        .{ "removed-equality-deletes", change.removed_equalities },
    }) |kv| try sum.put(kv[0], .{ .string = try msgfmt.allocPrint(arena, "{d}", .{kv[1]}) });
    for ([_]struct { []const u8, i64 }{
        .{ "added-data-files", n_data },                                                           .{ "added-records", rows },
        .{ "added-files-size", size + del_size },                                                  .{ "added-delete-files", n_del },
        .{ "added-position-deletes", change.deleted_rows },                                        .{ "removed-delete-files", n_drop },
        .{ "added-equality-deletes", change.equality_rows },                                       .{ "total-records", prev[0] + rows - change.removed_records },
        .{ "total-data-files", prev[1] + n_data - n_gone },                                        .{ "total-files-size", prev[2] + size + del_size - change.removed_size - change.removed_delete_size },
        .{ "total-delete-files", prev[3] + n_del - n_drop },                                       .{ "total-position-deletes", prev[4] + change.deleted_rows - change.removed_positions },
        .{ "total-equality-deletes", prev[5] + change.equality_rows - change.removed_equalities },
    }) |kv| try sum.put(kv[0], .{ .string = try msgfmt.allocPrint(arena, "{d}", .{kv[1]}) });
    try sum.put("engine-name", .{ .string = "basalt" });
    try o.put("summary", .{ .object = sum });
    try o.put("manifest-list", .{ .string = list_path });
    try o.put("schema-id", .{ .integer = p.schema_id });
    if (p.format_version == 3) {
        try o.put("first-row-id", .{ .integer = first_row_id });
        try o.put("added-rows", .{ .integer = row_ids });
    }
    return .{ .object = o };
}

/// The table's next metadata file: `base` (or a new table's) with the snapshot
/// added and current, its sequence number and row ids advanced, and the file it
/// replaces logged.
const NewMeta = struct { bytes: []const u8, meta: std.json.ObjectMap, dropped: []const []const u8 };

fn metadataJson(arena: std.mem.Allocator, p: *const Plan, base: ?std.json.ObjectMap, snap: std.json.Value, id: i64, seq: i64, row_ids: i64, base_version: u64, base_location: []const u8) !NewMeta {
    const now = std.time.milliTimestamp();
    var m = if (base) |b| try b.clone() else try newMetadata(arena, p, now);
    if (base != null) try applyEvolution(arena, p, &m);
    try m.put("last-sequence-number", .{ .integer = seq });
    try m.put("last-updated-ms", .{ .integer = now });
    try m.put("current-snapshot-id", .{ .integer = id });
    if (p.format_version == 3) try m.put("next-row-id", .{ .integer = (int64(m.get("next-row-id")) orelse 0) + row_ids });
    try appendTo(arena, &m, "snapshots", snap);
    var log = std.json.ObjectMap.init(arena);
    try log.put("timestamp-ms", .{ .integer = now });
    try log.put("snapshot-id", .{ .integer = id });
    try appendTo(arena, &m, "snapshot-log", .{ .object = log });
    var main = std.json.ObjectMap.init(arena);
    try main.put("snapshot-id", .{ .integer = id });
    try main.put("type", .{ .string = "branch" });
    var refs = if (m.get("refs")) |r| (if (r == .object) try r.object.clone() else std.json.ObjectMap.init(arena)) else std.json.ObjectMap.init(arena);
    try refs.put("main", .{ .object = main });
    try m.put("refs", .{ .object = refs });
    const dropped = if (base) |b| try logPrevious(arena, p, &m, b, base_version, base_location, now) else &.{};
    return .{ .bytes = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = m }, .{}), .meta = m, .dropped = dropped };
}

/// Records metadata `base` (version `base_version`, at `base_location` when a
/// catalog named it) in the `metadata-log` of the metadata `m` that follows it,
/// which keeps the newest `write.metadata.previous-versions-max` (100); the files
/// of the entries it drops, as recorded.
pub fn logPrevious(arena: std.mem.Allocator, p: *const Plan, m: *std.json.ObjectMap, base: std.json.ObjectMap, base_version: u64, base_location: []const u8, now: i64) ![]const []const u8 {
    var entry = std.json.ObjectMap.init(arena);
    const prev = if (base_location.len > 0) base_location else try msgfmt.allocPrint(arena, "{s}/metadata/v{d}.metadata.json", .{ p.location, base_version });
    try entry.put("metadata-file", .{ .string = prev });
    try entry.put("timestamp-ms", .{ .integer = int64(base.get("last-updated-ms")) orelse now });
    try appendTo(arena, m, "metadata-log", .{ .object = entry });
    const max_text = property(m.*, "write.metadata.previous-versions-max") orelse "100";
    const max = @max(1, std.fmt.parseInt(usize, max_text, 10) catch 100);
    const log = m.get("metadata-log").?.array;
    if (log.items.len <= max) return &.{};
    const cut = log.items.len - max;
    var dropped = std.array_list.Managed([]const u8).init(arena);
    for (log.items[0..cut]) |x| if (x == .object) if (str(x.object.get("metadata-file"))) |f| try dropped.append(f);
    var kept = std.json.Array.init(arena);
    try kept.appendSlice(log.items[cut..]);
    try m.put("metadata-log", .{ .array = kept });
    return dropped.items;
}

/// Deletes the metadata files `dropped` (from the log of `meta`, just committed by
/// folder) when the table's `write.metadata.delete-after-commit.enabled` is true.
/// Best effort: the commit is made, and a file left behind is an orphan. One not
/// in the table's folder is left, and said so.
pub fn deleteOldMetadata(arena: std.mem.Allocator, p: *const Plan, meta: std.json.ObjectMap, dropped: []const []const u8) void {
    if (dropped.len == 0 or p.by_catalog) return;
    const on = property(meta, "write.metadata.delete-after-commit.enabled") orelse return;
    if (!(@import("../../exec/textconv.zig").boolText(.delta_property, on) orelse false)) return;
    var client: ?@import("../../net/http_std.zig") = null;
    defer if (client) |*c| c.deinit();
    for (dropped) |f| {
        const path = localPath(arena, p, meta, f) catch |e| blk: {
            if (e == table.Error.LakeTableRefused) _ = eval.takeFailure(e);
            break :blk null;
        };
        const gone = if (path) |at| removeFile(arena, p.files_root, at, &client) catch true else false;
        if (!gone) @import("../../exec/obs.zig").logOr(null, .warn, "{s}: left metadata file `{f}`, which its metadata-log dropped, as it is not in the table's folder `{f}`; a commit deletes only the table's own files", .{ p.name, urls.fmtShown(f), urls.fmtShown(p.files_root) });
    }
}

/// Deletes file `path`, local or in an object store, when it is in the table
/// folder `root` (`table.within`); one already gone is no error. False, deleting
/// nothing, for a path outside the folder.
pub fn removeFile(arena: std.mem.Allocator, root: []const u8, path: []const u8, client: *?@import("../../net/http_std.zig")) !bool {
    if (!table.within(root, path)) return false;
    if (objstore.isUrl(path)) {
        if (client.* == null) client.* = @import("../../net/http_client.zig").initClient(arena);
        try (try objstore.parse(arena, path)).delete(arena, &client.*.?);
        return true;
    }
    std.fs.cwd().deleteFile(path) catch |e| if (e != error.FileNotFound) return e;
    return true;
}

fn appendTo(arena: std.mem.Allocator, m: *std.json.ObjectMap, key: []const u8, v: std.json.Value) !void {
    var list = std.json.Array.init(arena);
    if (m.get(key)) |old| if (old == .array) try list.appendSlice(old.array.items);
    try list.append(v);
    try m.put(key, .{ .array = list });
}

fn newMetadata(arena: std.mem.Allocator, p: *const Plan, now: i64) !std.json.ObjectMap {
    var m = std.json.ObjectMap.init(arena);
    var last_id: i64 = 0;
    var ids = std.array_list.Managed(?i32).init(arena);
    for (p.cols) |c| try elementIds(&ids, c.id, c.json);
    for (ids.items) |x| if (x) |v| {
        last_id = @max(last_id, v);
    };
    try m.put("format-version", .{ .integer = p.format_version });
    try m.put("table-uuid", .{ .string = try arena.dupe(u8, &dlog.uuid()) });
    try m.put("location", .{ .string = p.location });
    try m.put("last-sequence-number", .{ .integer = 0 });
    try m.put("last-updated-ms", .{ .integer = now });
    try m.put("last-column-id", .{ .integer = last_id });
    try m.put("current-schema-id", .{ .integer = 0 });
    var schemas = std.json.Array.init(arena);
    try schemas.append(p.schema_json);
    try m.put("schemas", .{ .array = schemas });
    try m.put("default-spec-id", .{ .integer = 0 });
    var specs = std.json.Array.init(arena);
    try specs.append(try specJson(arena, p, 0));
    try m.put("partition-specs", .{ .array = specs });
    try m.put("last-partition-id", .{ .integer = 999 + @as(i64, @intCast(p.parts.len)) });
    try m.put("default-sort-order-id", .{ .integer = p.order_id });
    var orders = std.json.Array.init(arena);
    try orders.append(try orderValue(arena, &.{}, p.cols, 0));
    if (p.order_id != 0) try orders.append(try orderValue(arena, p.order, p.cols, p.order_id));
    try m.put("sort-orders", .{ .array = orders });
    var props = std.json.ObjectMap.init(arena);
    try props.put(codec_property, .{ .string = @tagName(p.codec) });
    try m.put("properties", .{ .object = props });
    try setProperties(arena, &m, p.evolution.properties);
    try m.put("snapshots", .{ .array = std.json.Array.init(arena) });
    try m.put("snapshot-log", .{ .array = std.json.Array.init(arena) });
    try m.put("metadata-log", .{ .array = std.json.Array.init(arena) });
    return m;
}

/// A catalog commit: the snapshot added and made the branch's head, on the
/// condition that the branch still points where it did (nowhere, for a table with
/// no snapshot yet) and the table is the one read.
fn commitBody(arena: std.mem.Allocator, p: *const Plan, st: State, snap: std.json.Value, id: i64, base: ?std.json.ObjectMap) ![]const u8 {
    var aw = std.Io.Writer.Allocating.init(arena);
    const w = &aw.writer;
    try w.writeAll("{\"requirements\":[");
    try evolutionRequirements(p, w);
    if (base) |b| if (str(b.get("table-uuid"))) |u| {
        try w.writeAll("{\"type\":\"assert-table-uuid\",\"uuid\":");
        try std.json.Stringify.value(u, .{}, w);
        try w.writeAll("},");
    };
    try w.writeAll("{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\",\"snapshot-id\":");
    if (st.current) |cur| try w.print("{d}", .{int64(cur.get("snapshot-id")) orelse 0}) else try w.writeAll("null");
    try w.writeAll("}],\"updates\":[");
    try evolutionUpdates(p, w);
    try w.writeAll("{\"action\":\"add-snapshot\",\"snapshot\":");
    try std.json.Stringify.value(snap, .{}, w);
    try w.print("}},{{\"action\":\"set-snapshot-ref\",\"ref-name\":\"main\",\"type\":\"branch\",\"snapshot-id\":{d}}}]}}", .{id});
    return aw.written();
}

test "iceberg_write: transforms as the spec's own examples give them" {
    const T = types.Type;
    try testing.expectEqual(@mod(@as(i64, 2017239379 & 0x7fffffff), 16), (try transformed(.{ .bucket = 16 }, T.init(.int), .{ .int = 34 })).int);
    try testing.expectEqual(@as(u32, 2017239379), murmur3(&std.mem.toBytes(std.mem.nativeToLittle(i64, 34))));
    try testing.expectEqual(@as(u32, 1210000089), murmur3("iceberg"));
    try testing.expectEqual(@as(i64, 1210000089), (try transformed(.{ .bucket = 2147483647 }, T.init(.string), .{ .string = "iceberg" })).int);
    try testing.expectEqual(@as(i64, 10), (try transformed(.{ .truncate = 10 }, T.init(.int), .{ .int = 15 })).int);
    try testing.expectEqual(@as(i64, -10), (try transformed(.{ .truncate = 10 }, T.init(.int), .{ .int = -1 })).int);
    try testing.expectEqualStrings("ice", (try transformed(.{ .truncate = 3 }, T.init(.string), .{ .string = "iceberg" })).string);
    const d = civil.daysFromCivil(2026, 2, 28);
    try testing.expectEqual(@as(i64, 56), (try transformed(.year, T.init(.date), .{ .date = @intCast(d) })).int);
    try testing.expectEqual(@as(i64, 56 * 12 + 1), (try transformed(.month, T.init(.date), .{ .date = @intCast(d) })).int);
    try testing.expectEqual(@as(i32, @intCast(d)), (try transformed(.day, T.init(.timestamp), .{ .timestamp = d * civil.us_per_day + 5 })).date);
    try testing.expectEqual(@as(i64, -1), (try transformed(.hour, T.init(.timestamp), .{ .timestamp = -1 })).int);
    try testing.expect((try transformed(.year, T.init(.date), .null)) == .null);
}

test "iceberg_write: a column's field ids in its Parquet schema's element order" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const t = try std.json.parseFromSliceLeaky(std.json.Value, a,
        \\{"type":"struct","fields":[{"id":2,"name":"x","type":"int"},{"id":3,"name":"l","type":{"type":"list","element-id":4,"element":"string"}},
        \\{"id":5,"name":"m","type":{"type":"map","key-id":6,"key":"string","value-id":7,"value":"long"}}]}
    , .{});
    var out = std.array_list.Managed(?i32).init(a);
    try elementIds(&out, 1, t);
    const want = [_]?i32{ 1, 2, 3, null, 4, 5, null, 6, 7 };
    try testing.expectEqualSlices(?i32, &want, out.items);
}

test "iceberg_write: a manifest list or manifest declaring its fields as another type is refused, or its partitions read as absent, never as the wrong storage" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const util = @import("../avro/testing_util.zig");
    const Avro = struct {
        fn batch(arena: std.mem.Allocator, schema: []const u8, body: []const u8) !Batch {
            var in = std.Io.Reader.fixed(try util.file(arena, schema, .null, &.{.{ .count = 1, .bytes = body }}));
            const r = try avro.Reader.open(arena, platform.gpa, &in, .{});
            defer r.close();
            return (try r.next(arena)).?;
        }
    };
    const parts = "{\"type\":\"record\",\"name\":\"manifest_file\",\"fields\":[{\"name\":\"partitions\",\"type\":";
    try testing.expect(try summaries(a, delta.columnAt(try Avro.batch(a, parts ++ "\"long\"}]}", "\x0a"), "partitions"), 0) == null);
    try testing.expect(try summaries(a, delta.columnAt(try Avro.batch(a, parts ++ "{\"type\":\"array\",\"items\":\"long\"}}]}", "\x02\x0a\x00"), "partitions"), 0) == null);
    const summary = "{\"type\":\"array\",\"items\":{\"type\":\"record\",\"name\":\"r508\",\"fields\":[{\"name\":\"contains_null\",\"type\":\"boolean\"},{\"name\":\"contains_nan\",\"type\":[\"null\",\"boolean\"]},{\"name\":\"lower_bound\",\"type\":[\"null\",\"bytes\"]},{\"name\":\"upper_bound\",\"type\":[\"null\",\"bytes\"]}]}}";
    const got = (try summaries(a, delta.columnAt(try Avro.batch(a, parts ++ summary ++ "}]}", "\x02\x01\x00\x02\x02a\x02\x02z\x00"), "partitions"), 0)).?;
    try testing.expectEqual(1, got.len);
    try testing.expect(got[0].contains_null and got[0].contains_nan == null);
    try testing.expectEqualStrings("a", got[0].lower.?);
    try testing.expectEqualStrings("z", got[0].upper.?);

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const root = try std.mem.concat(a, u8, &.{ dir, "/" });
    var p: Plan = undefined;
    p.name = "Iceberg table `t`";
    p.target = root;
    p.location = dir;
    p.files_root = root;
    p.record_root = dir;
    p.meta = null;
    p.schema_json = .{ .object = std.json.ObjectMap.init(a) };
    p.schema_id = 0;
    p.spec_id = 0;
    p.format_version = 2;
    p.parts = &.{};
    p.cols = &.{};
    const meta = std.json.ObjectMap.init(a);
    try tmp.dir.writeFile(.{ .sub_path = "list.avro", .data = try util.file(a, "{\"type\":\"record\",\"name\":\"manifest_file\",\"fields\":[{\"name\":\"manifest_path\",\"type\":\"long\"}]}", .null, &.{.{ .count = 1, .bytes = "\x0a" }}) });
    var cur = std.json.ObjectMap.init(a);
    try cur.put("manifest-list", .{ .string = try std.mem.concat(a, u8, &.{ root, "list.avro" }) });
    try testing.expectError(table.Error.LakeTableRefused, carriedManifests(a, &p, meta, cur));
    try testing.expect(std.mem.indexOf(u8, eval.takeFailure(table.Error.LakeTableRefused).?, "has manifest list `list.avro` whose entries are not the spec's") != null);

    const entry = "{\"type\":\"record\",\"name\":\"manifest_entry\",\"fields\":[{\"name\":\"status\",\"type\":\"int\"},{\"name\":\"snapshot_id\",\"type\":";
    const seqs = "},{\"name\":\"sequence_number\",\"type\":[\"null\",\"long\"]},{\"name\":\"file_sequence_number\",\"type\":[\"null\",\"long\"]},{\"name\":\"data_file\",\"type\":";
    for ([_][]const u8{
        entry ++ "[\"null\",\"long\"]" ++ seqs ++ "\"long\"}]}",
        entry ++ "\"long\"" ++ seqs ++ "{\"type\":\"record\",\"name\":\"r2\",\"fields\":[{\"name\":\"file_path\",\"type\":\"string\"}]}}]}",
    }) |schema| {
        try tmp.dir.writeFile(.{ .sub_path = "m.avro", .data = try util.file(a, schema, .null, &.{.{ .count = 1, .bytes = "\x02\x02\x0a\x02\x02\x02\x02\x0a" }}) });
        const c = Carried{ .path = try std.mem.concat(a, u8, &.{ root, "m.avro" }), .length = 0, .spec = 0, .content = 0, .seq = 1, .min_seq = 1, .added_id = 5, .counts = .{ 0, 0, 0, 0, 0, 0 }, .partitions = null, .first_row_id = null };
        try testing.expectError(table.Error.LakeTableRefused, rewriteManifest(a, &p, meta, c, &.{}, 9, 2, root, dir));
        try testing.expect(std.mem.indexOf(u8, eval.takeFailure(table.Error.LakeTableRefused).?, "has manifest `m.avro` whose entries are not the spec's") != null);
    }
}

/// A data file of a table another format keeps, as its Iceberg mirror lists it:
/// its path as recorded, its partition values in the mirror's partition columns'
/// order, and its top-level columns' NULL counts and bounds by field id.
pub const MirrorFile = struct {
    path: []const u8,
    size: u64,
    rows: i64,
    part: []const Value,
    nulls: []const Pair = &.{},
    lower: []const MirrorBound = &.{},
    upper: []const MirrorBound = &.{},
};

pub const MirrorBound = struct { id: i32, value: Value };

/// Writes the Iceberg metadata of a table another format keeps in folder `root` (a
/// Delta table's UniForm mirror): one snapshot whose data files are `files`, under
/// schema `schema_json` (a struct whose field ids are the other format's)
/// partitioned by identity on `part_cols`. The table is created when the folder has
/// no Iceberg metadata, and its schema and spec evolved where the other format's
/// changed. Every file is listed afresh, so the snapshot replaces the one before;
/// `summary` goes into it beside the counts.
pub fn mirror(arena: std.mem.Allocator, root: []const u8, schema_in: std.json.Value, part_cols: []const []const u8, files: []const MirrorFile) !i64 {
    const name = try msgfmt.allocPrint(arena, "Iceberg mirror of `{s}`", .{root});
    const found = try latest(arena, root, name);
    const location = try recordRoot(arena, root);
    var schema_json = schema_in;
    const p = try arena.create(Plan);
    if (found) |l| {
        const m = l.meta;
        var ev = Evolution{
            .base_schema = int64(m.get("current-schema-id")) orelse 0,
            .base_spec = int64(m.get("default-spec-id")) orelse 0,
            .base_order = int64(m.get("default-sort-order-id")) orelse 0,
        };
        var sid = ev.base_schema;
        const cur = try schemaOf(m, sid, name);
        const cur_fields = if (cur == .object) cur.object.get("fields") orelse .null else .null;
        if (!try jsonSame(arena, cur_fields, schema_in.object.get("fields") orelse .null)) {
            var max_id: i64 = 0;
            if (m.get("schemas")) |list| if (list == .array) for (list.array.items) |s| {
                if (s == .object) max_id = @max(max_id, int64(s.object.get("schema-id")) orelse 0);
            };
            var o = try schema_in.object.clone();
            try o.put("schema-id", .{ .integer = max_id + 1 });
            schema_json = .{ .object = o };
            sid = max_id + 1;
            ev.schema = schema_json;
            ev.schema_id = sid;
            ev.last_column_id = @max(maxId(schema_json), int64(m.get("last-column-id")) orelse 0);
        } else schema_json = cur;
        const cols = try existingCols(arena, name, schema_json, try tableSchema(arena, name, schema_json), .keep);
        var spec_id = ev.base_spec;
        var parts = try specOf(arena, name, m, spec_id, cols);
        if (try evolveSpec(arena, name, m, part_cols, cols, &ev)) |ns| {
            spec_id = ns.id;
            parts = ns.parts;
        }
        p.* = .{ .name = name, .target = root, .location = location, .files_root = try dirOf(arena, root), .record_root = location, .meta = m, .meta_version = l.version, .format_version = int64(m.get("format-version")) orelse 2, .evolution = ev, .schema_json = schema_json, .schema_id = sid, .spec_id = spec_id, .cols = cols, .parts = parts, .mode = .replace, .codec = .snappy, .by_catalog = false };
    } else {
        var o = try schema_in.object.clone();
        try o.put("schema-id", .{ .integer = 0 });
        schema_json = .{ .object = o };
        const cols = try existingCols(arena, name, schema_json, try tableSchema(arena, name, schema_json), .keep);
        p.* = .{ .name = name, .target = root, .location = location, .files_root = try dirOf(arena, root), .record_root = location, .meta = null, .meta_version = 0, .format_version = 2, .schema_json = schema_json, .schema_id = 0, .spec_id = 0, .cols = cols, .parts = try newSpec(arena, name, part_cols, cols), .mode = .replace, .codec = .snappy, .by_catalog = false };
    }
    const entries = try arena.alloc(Entry, files.len);
    for (entries, files) |*e, f| {
        const part = try arena.alloc(Value, p.parts.len);
        for (part, p.parts) |*v, pf| {
            const at = for (part_cols, 0..) |pc, i| {
                if (std.mem.eql(u8, pc, p.cols[pf.col].name)) break i;
            } else null;
            v.* = if (at) |i| (if (i < f.part.len) f.part[i] else .null) else .null;
        }
        e.* = .{ .path = f.path, .spec = p.spec_id, .part = part, .rows = f.rows, .size = f.size, .nulls = f.nulls, .lower = try mirrorBounds(arena, p, f.lower, .lower), .upper = try mirrorBounds(arena, p, f.upper, .upper) };
    }
    return commit(arena, p, .{ .operation = "overwrite", .data = entries, .keep = false });
}

fn mirrorBounds(arena: std.mem.Allocator, p: *const Plan, bs: []const MirrorBound, which: itypes.Which) ![]const Bound {
    var out = std.array_list.Managed(Bound).init(arena);
    for (bs) |b| {
        const c = for (p.cols) |c| {
            if (c.id == b.id) break c;
        } else continue;
        if (c.json != .string) continue;
        const v = if (b.value == .null) continue else castMirror(arena, b.value, c.ty) orelse continue;
        if (try boundBytes(arena, c.json.string, v, which)) |bytes| try out.append(.{ .id = b.id, .bytes = bytes });
    }
    return out.items;
}

fn castMirror(arena: std.mem.Allocator, v: Value, ty: types.Type) ?Value {
    return @import("../../exec/eval/cast.zig").castValueTyped(arena, v, ty) catch null;
}

/// The highest field id in a schema's JSON, nested ones too.
fn maxId(v: std.json.Value) i64 {
    var m: i64 = 0;
    switch (v) {
        .object => |o| {
            var it = o.iterator();
            while (it.next()) |kv| {
                const k = kv.key_ptr.*;
                if (std.mem.eql(u8, k, "id") or std.mem.eql(u8, k, "element-id") or std.mem.eql(u8, k, "key-id") or std.mem.eql(u8, k, "value-id")) {
                    if (kv.value_ptr.* == .integer) m = @max(m, kv.value_ptr.integer);
                } else m = @max(m, maxId(kv.value_ptr.*));
            }
        },
        .array => |a| for (a.items) |x| {
            m = @max(m, maxId(x));
        },
        else => {},
    }
    return m;
}

/// Whether two JSON values are the same, compared as their text.
fn jsonSame(arena: std.mem.Allocator, a: std.json.Value, b: std.json.Value) !bool {
    return std.mem.eql(u8, try std.json.Stringify.valueAlloc(arena, a, .{}), try std.json.Stringify.valueAlloc(arena, b, .{}));
}
