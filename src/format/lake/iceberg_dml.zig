//! DELETE and UPDATE of an Iceberg table, merge-on-read, each in one commit. The
//! rows they change are found by the caller over `Target.layout`, as a Delta
//! table's are: the live data files the conditions' bounds may hold rows in, each
//! row carrying its file and its position in it. Then the rows found are deleted
//! where the table's format version says: in a v2 table by position delete files
//! (Parquet of each data file's path and a row's position, one file per partition
//! the rows are in, sorted by path and position as the spec asks), in a v3 table by
//! deletion vectors (one per data file, in a Puffin file), a data file's vector
//! holding its earlier vector's rows too and replacing it. An UPDATE writes its rows'
//! new values as new data files (`iceberg_write.Sink`) in the same commit.
//!
//! The commit is made again over another writer's when that one left every data
//! file it found rows in as it was; otherwise it fails as a conflict.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Value = @import("../../exec/value.zig").Value;
const column = @import("../../exec/column.zig");
const types = @import("../../lang/types.zig");
const Bound = @import("../parquet/stats.zig").Bound;
const fit = @import("../parquet/fit.zig");
const pqwrite = @import("../parquet/write.zig");
const roaring = @import("roaring.zig");
const dlog = @import("delta_log.zig");
const ddml = @import("delta_dml.zig");
const iceberg = @import("iceberg.zig");
const iw = @import("iceberg_write.zig");
const table = @import("table.zig");
const ddm = @import("delta_merge.zig");
const dw = @import("delta_write.zig");
const itypes = @import("iceberg_types.zig");
const driver = @import("../../exec/driver.zig");

const refuse = table.refuse;

pub const tag_name = ddml.tag_name;
pub const pos_name = ddml.pos_name;

/// The field ids a position delete file's columns carry.
const pos_path_id: i32 = 2147483546;
const pos_pos_id: i32 = 2147483545;
/// The field id a deletion vector's blob names: the row position.
const dv_field_id: i32 = 2147483645;

pub const Target = struct {
    plan: *const iw.Plan,
    opened: iceberg.Opened,
    /// The live data files the conditions may hold rows in, as places in `opened`.
    match: []const usize,
    /// Those files read with the table's columns (`width`), then each row's file
    /// (its place in `match`) and position in it, `tag` and `pos`.
    layout: *const fit.Layout,
    bounds: []const Bound,
    width: usize,
    tag: usize,
    pos: usize,
    /// The table's own columns, the first of `width`; past them, in a version 3
    /// table, each row's row id and last updated sequence number.
    cols: usize,
};

/// The names a version 3 table's files give a row's id and the sequence number
/// it was last updated at, when they hold them rather than inherit them.
pub const row_id_column = "_row_id";
pub const row_seq_column = "_last_updated_sequence_number";

/// Layout `l` with two hidden fields after its own, each row's row id and last
/// updated sequence number, as a version 3 table's row lineage defines them (the
/// file's column, else its first row id plus the row's position, and its sequence
/// number), for a write that copies rows to keep their ids.
pub fn withLineage(arena: std.mem.Allocator, l: fit.Layout) !fit.Layout {
    var out = l;
    const n = l.schema.fields.len;
    const fields = try arena.alloc(types.Schema.Field, n + 2);
    @memcpy(fields[0..n], l.schema.fields);
    const int_ty = types.Type.init(.int).asNullable();
    fields[n] = .{ .name = @import("delta.zig").row_id_name, .ty = int_ty };
    fields[n + 1] = .{ .name = @import("delta.zig").row_version_name, .ty = int_ty };
    out.schema = .{ .fields = fields };
    out.rows = .{ .id = n, .version = n + 1, .mat_id = row_id_column, .mat_version = row_seq_column };
    return out;
}

/// Whether `target` names an Iceberg table a DELETE or an UPDATE changes: a
/// catalog's, or a folder holding one.
pub fn isTarget(arena: std.mem.Allocator, target: []const u8) bool {
    if (@import("iceberg_catalog.zig").isUrl(target)) return true;
    const found = table.detect(arena, target) catch return false;
    return if (found) |f| f.kind == .iceberg else false;
}

/// `target`'s table at its current snapshot, its files the bounds may hold rows in.
pub fn open(arena: std.mem.Allocator, target: []const u8, bounds: []const Bound) !Target {
    return open_(arena, target, bounds);
}

fn open_(arena: std.mem.Allocator, target: []const u8, bounds: []const Bound) !Target {
    const p = try iw.plan(arena, target, .append, .{}, .{ .fields = &.{} });
    const meta = p.meta orelse return refuse("{s} holds no Iceberg table", .{p.name});
    const opened = try iceberg.openLive(arena, p.name, p.files_root, meta);
    var match = std.array_list.Managed(usize).init(arena);
    var files = std.array_list.Managed(fit.Layout.File).init(arena);
    for (opened.layout.files, 0..) |f, i| {
        if (opened.layout.pruned(i, bounds)) continue;
        try match.append(i);
        try files.append(f);
    }
    const lineage = p.format_version == 3;
    const base = if (lineage) try withLineage(arena, opened.layout.*) else opened.layout.*;
    const lay = try ddml.tagLayout(arena, base, files.items);
    const nc = opened.layout.schema.fields.len;
    const nf = base.schema.fields.len;
    return .{ .plan = p, .opened = opened, .match = match.items, .layout = lay, .bounds = bounds, .width = nf, .tag = nf, .pos = nf + 1, .cols = nc };
}

pub const Done = struct { rows: u64, files: usize };

/// How many rows `hits` marks.
pub fn rowsOf(hits: []const std.DynamicBitSetUnmanaged) u64 {
    var n: u64 = 0;
    for (hits) |h| n += h.count();
    return n;
}

/// Deletes the rows `hits` marks (by position, a bitset per file of `t.match`).
pub fn delete(arena: std.mem.Allocator, t: *const Target, hits: []const std.DynamicBitSetUnmanaged) !Done {
    const d = try deletes(arena, t, hits);
    if (d.rows == 0) return .{ .rows = 0, .files = 0 };
    _ = try iw.commit(arena, t.plan, .{ .operation = "delete", .deletes = d.entries, .dropped = d.dropped, .touched = d.touched, .deleted_rows = @intCast(d.rows) });
    return .{ .rows = d.rows, .files = d.entries.len };
}

const Deletes = struct { entries: []const iw.Entry, dropped: []const iw.Dropped, touched: []const iw.Touched, rows: u64 };

/// The delete files of the rows `hits` marks, written: position delete files of a
/// v2 table, deletion vectors of a v3 one.
fn deletes(arena: std.mem.Allocator, t: *const Target, hits: []const std.DynamicBitSetUnmanaged) !Deletes {
    var touched = std.array_list.Managed(iw.Touched).init(arena);
    var rows: u64 = 0;
    for (t.match, hits) |i, h| {
        if (h.count() == 0) continue;
        rows += h.count();
        const l = t.opened.live[i];
        try touched.append(.{ .recorded = l.data.recorded, .dv = if (l.dv) |dv| .{ .manifest = dv.manifest, .path = dv.recorded, .offset = dv.offset } else null });
    }
    if (rows == 0) return .{ .entries = &.{}, .dropped = &.{}, .touched = &.{}, .rows = 0 };
    if (t.plan.format_version == 3) return vectors(arena, t, hits, touched.items, rows);
    return positions(arena, t, hits, touched.items, rows);
}

/// A data file's partition values in the order of its spec's fields.
fn partOf(arena: std.mem.Allocator, t: *const Target, d: *const iceberg.DataFile) ![]const Value {
    const meta = t.plan.meta.?;
    const list = meta.get("partition-specs") orelse return &.{};
    if (list != .array) return &.{};
    for (list.array.items) |sp| {
        if (sp != .object or iceberg_int(sp.object.get("spec-id")) != d.spec) continue;
        const fs = sp.object.get("fields") orelse return &.{};
        if (fs != .array) return &.{};
        const out = try arena.alloc(Value, fs.array.items.len);
        for (fs.array.items, out) |f, *o| {
            const name = if (f == .object) (if (f.object.get("name")) |n| (if (n == .string) n.string else "") else "") else "";
            o.* = for (d.part_vals) |pv| {
                if (std.mem.eql(u8, pv.name, name)) break pv.value;
            } else .null;
        }
        return out;
    }
    return &.{};
}

fn iceberg_int(v: ?std.json.Value) ?i64 {
    return @import("iceberg_types.zig").int64(v);
}

/// One position delete file per partition the rows are in, its rows sorted by
/// data file path, then position.
fn positions(arena: std.mem.Allocator, t: *const Target, hits: []const std.DynamicBitSetUnmanaged, touched: []const iw.Touched, rows: u64) !Deletes {
    const Group = struct { spec: i64, part: []const Value, rows: std.ArrayListUnmanaged(struct { path: []const u8, pos: u64 }) };
    var groups: std.StringArrayHashMapUnmanaged(Group) = .empty;
    for (t.match, hits) |i, h| {
        if (h.count() == 0) continue;
        const d = t.opened.live[i].data;
        const key = try std.fmt.allocPrint(arena, "{d}\x00{s}", .{ d.spec, d.part });
        const gop = try groups.getOrPut(arena, key);
        if (!gop.found_existing) gop.value_ptr.* = .{ .spec = d.spec, .part = try partOf(arena, t, d), .rows = .empty };
        var it = h.iterator(.{});
        while (it.next()) |pos| try gop.value_ptr.rows.append(arena, .{ .path = d.recorded, .pos = pos });
    }
    const schema = types.Schema{ .fields = try arena.dupe(types.Schema.Field, &.{
        .{ .name = "file_path", .ty = types.Type.init(.string) },
        .{ .name = "pos", .ty = types.Type.init(.int) },
    }) };
    var entries = std.array_list.Managed(iw.Entry).init(arena);
    for (groups.values()) |*g| {
        const items = g.rows.items;
        std.mem.sortUnstable(@TypeOf(items[0]), items, {}, struct {
            fn lt(_: void, x: @TypeOf(items[0]), y: @TypeOf(items[0])) bool {
                return switch (std.mem.order(u8, x.path, y.path)) {
                    .lt => true,
                    .gt => false,
                    .eq => x.pos < y.pos,
                };
            }
        }.lt);
        var paths = try column.Builder.initCapacity(arena, schema.fields[0].ty, items.len);
        var poss = try column.Builder.initCapacity(arena, schema.fields[1].ty, items.len);
        for (items) |x| {
            try paths.append(.{ .string = x.path });
            try poss.append(.{ .int = @intCast(x.pos) });
        }
        const cols = try arena.dupe(column.Column, &.{ try paths.finish(), try poss.finish() });
        const rel = try msgfmt.allocPrint(arena, "data/{s}-deletes.parquet", .{&dlog.uuid()});
        const full = try std.mem.concat(arena, u8, &.{ t.plan.files_root, rel });
        if (!@import("../../store/objstore.zig").isUrl(full)) if (std.fs.path.dirname(full)) |dir| try std.fs.cwd().makePath(dir);
        const w = try pqwrite.Writer.openPhysical(arena, full, schema, t.plan.codec, .truncate, &.{ .{}, .{} });
        w.element_ids = &.{ pos_path_id, pos_pos_id };
        w.encodings = t.plan.encodings;
        w.writeBatch(arena, .{ .schema = &schema, .columns = cols, .len = items.len }) catch |e| {
            w.abort();
            return e;
        };
        const sum = try w.closeSummary(arena);
        try entries.append(.{
            .content = 1,
            .path = try std.mem.concat(arena, u8, &.{ t.plan.record_root, "/", rel }),
            .spec = g.spec,
            .part = g.part,
            .rows = sum.rows,
            .size = sum.bytes,
            .nulls = try arena.dupe(iw.Pair, &.{ .{ .id = pos_path_id, .n = 0 }, .{ .id = pos_pos_id, .n = 0 } }),
            .values = try arena.dupe(iw.Pair, &.{ .{ .id = pos_path_id, .n = sum.rows }, .{ .id = pos_pos_id, .n = sum.rows } }),
            .lower = try arena.dupe(iw.Bound, &.{.{ .id = pos_path_id, .bytes = items[0].path }}),
            .upper = try arena.dupe(iw.Bound, &.{.{ .id = pos_path_id, .bytes = items[items.len - 1].path }}),
        });
    }
    return .{ .entries = entries.items, .dropped = &.{}, .touched = touched, .rows = rows };
}

/// One deletion vector per data file the rows are in, all in one Puffin file;
/// a file's earlier vector's rows are in its new one, and the earlier one dropped.
fn vectors(arena: std.mem.Allocator, t: *const Target, hits: []const std.DynamicBitSetUnmanaged, touched: []const iw.Touched, rows: u64) !Deletes {
    var file = std.array_list.Managed(u8).init(arena);
    try file.appendSlice("PFA1");
    var footer = std.Io.Writer.Allocating.init(arena);
    const fw = &footer.writer;
    try fw.writeAll("{\"blobs\":[");
    var entries = std.array_list.Managed(iw.Entry).init(arena);
    var dropped = std.array_list.Managed(iw.Dropped).init(arena);
    const rel = try msgfmt.allocPrint(arena, "data/{s}-deletes.puffin", .{&dlog.uuid()});
    const recorded = try std.mem.concat(arena, u8, &.{ t.plan.record_root, "/", rel });
    var n: usize = 0;
    for (t.match, hits) |i, h| {
        if (h.count() == 0) continue;
        const l = t.opened.live[i];
        var set = std.AutoArrayHashMapUnmanaged(u64, void).empty;
        var it = h.iterator(.{});
        while (it.next()) |pos| try set.put(arena, pos, {});
        if (l.dv) |dv| {
            const old = try iceberg.readVector(arena, t.plan.name, l.data.recorded, dv);
            for (try roaring.rowsIn(arena, old)) |r| try set.put(arena, r, {});
            try dropped.append(.{ .manifest = dv.manifest, .path = dv.recorded, .offset = dv.offset });
        }
        const xs = try arena.dupe(u64, set.keys());
        std.mem.sortUnstable(u64, xs, {}, std.sort.asc(u64));
        const bitmap = try roaring.serialize(arena, xs);
        const offset = file.items.len;
        var blob = std.array_list.Managed(u8).init(arena);
        try blob.appendSlice(&std.mem.toBytes(std.mem.nativeToBig(u32, @intCast(4 + bitmap.len))));
        const body_start = blob.items.len;
        try blob.appendSlice(&std.mem.toBytes(std.mem.nativeToLittle(u32, @import("delta_dv.zig").portable_magic)));
        try blob.appendSlice(bitmap);
        const crc = std.hash.Crc32.hash(blob.items[body_start..]);
        try blob.appendSlice(&std.mem.toBytes(std.mem.nativeToBig(u32, crc)));
        try file.appendSlice(blob.items);
        if (n > 0) try fw.writeByte(',');
        try fw.print("{{\"type\":\"deletion-vector-v1\",\"fields\":[{d}],\"snapshot-id\":-1,\"sequence-number\":-1,\"offset\":{d},\"length\":{d},\"properties\":{{\"referenced-data-file\":", .{ dv_field_id, offset, blob.items.len });
        try std.json.Stringify.value(l.data.recorded, .{}, fw);
        try fw.print(",\"cardinality\":\"{d}\"}}}}", .{xs.len});
        try entries.append(.{
            .content = 1,
            .path = recorded,
            .format = "PUFFIN",
            .spec = l.data.spec,
            .part = try partOf(arena, t, l.data),
            .rows = @intCast(xs.len),
            .size = 0,
            .referenced = l.data.recorded,
            .offset = @intCast(offset),
            .length = @intCast(blob.items.len),
        });
        n += 1;
    }
    try fw.writeAll("],\"properties\":{\"created-by\":\"basalt\"}}");
    const payload = footer.written();
    try file.appendSlice("PFA1");
    try file.appendSlice(payload);
    try file.appendSlice(&std.mem.toBytes(std.mem.nativeToLittle(i32, @intCast(payload.len))));
    try file.appendSlice(&.{ 0, 0, 0, 0 });
    try file.appendSlice("PFA1");
    for (entries.items) |*e| e.size = file.items.len;
    try iw.writeFile(arena, try std.mem.concat(arena, u8, &.{ t.plan.files_root, rel }), file.items);
    return .{ .entries = entries.items, .dropped = dropped.items, .touched = touched, .rows = rows };
}

/// An UPDATE's new rows, written as they are found: each batch the table's
/// columns, then the row's file and position, which are left out.
pub const Writer = struct {
    t: *const Target,
    sink: *iw.Sink,
    schema: types.Schema,

    pub fn begin(gpa: std.mem.Allocator, arena: std.mem.Allocator, t: *const Target) !*Writer {
        const fields = t.layout.schema.fields[0..t.width];
        const p = try iw.plan(arena, t.plan.target, .append, .{ .codec = t.plan.codec, .encodings = t.plan.encodings }, .{ .fields = fields[0..t.cols] });
        if (t.width > t.cols) p.row_id_src = t.cols;
        const self = try arena.create(Writer);
        self.* = .{ .t = t, .sink = try iw.Sink.open(gpa, arena, p), .schema = .{ .fields = fields } };
        return self;
    }

    pub fn put(self: *Writer, arena: std.mem.Allocator, b: Batch) !void {
        try self.sink.writeBatch(arena, .{ .schema = &self.schema, .columns = b.columns[0..self.t.width], .len = b.len });
    }

    /// The new rows' files and the old rows' deletes, committed as one snapshot.
    pub fn finish(self: *Writer, arena: std.mem.Allocator, hits: []const std.DynamicBitSetUnmanaged) !Done {
        const data = try self.sink.entries();
        const d = try deletes(arena, self.t, hits);
        if (d.rows == 0) return .{ .rows = 0, .files = 0 };
        _ = try iw.commit(arena, self.t.plan, .{ .operation = "overwrite", .data = data, .deletes = d.entries, .dropped = d.dropped, .touched = d.touched, .deleted_rows = @intCast(d.rows) });
        return .{ .rows = d.rows, .files = data.len + d.entries.len };
    }

    pub fn abort(self: *Writer) void {
        self.sink.abort();
    }
};

/// An UPSERT into an Iceberg table, merged on read by the Delta merge over the
/// table's live files (`delta_merge.Merge.initLake`): the incoming rows spooled,
/// matched by key against the files their keys' bounds may hold, the merged and
/// inserted rows written as new data files and the matched rows deleted, in one
/// commit. A bare UPSERT keys on the table's identifier fields.
pub const Upsert = struct {
    /// The table as it stands; null for one this UPSERT creates, which has no
    /// rows to match.
    t: ?Target,
    plan: *const iw.Plan,
    merge: *ddm.Merge,
    out: *iw.Sink,

    pub fn open(gpa: std.mem.Allocator, arena: std.mem.Allocator, target: []const u8, schema: types.Schema, keys_in: []const []const u8, partial: ?[]const []const u8, wo: iw.Options, opts: ddm.Opts) !*Upsert {
        var po = wo;
        if (partial != null and po.evolve == .keep) po.evolve = .fill;
        const p = try iw.plan(arena, target, .append, po, schema);
        var t: ?Target = if (p.meta != null) try open_(arena, target, &.{}) else null;
        const keys = if (keys_in.len > 0) keys_in else try identifiers(arena, p);
        const cols = try arena.alloc(dw.Col, p.cols.len);
        for (cols, p.cols) |*o, c| o.* = .{ .name = c.name, .delta_type = try c.ty.name(arena), .ty = c.ty, .phys = c.phys, .src = c.src orelse dw.absent };
        const mp = try arena.create(dw.Plan);
        mp.* = .{ .name = p.name, .root = p.files_root, .mode = .{ .upsert = .{ .keys = keys, .partial = partial } }, .codec = wo.codec, .encodings = wo.encodings, .snap = null, .cols = cols, .parts = &.{}, .data = &.{}, .schema_string = "", .in_fields = schema.fields };
        if (t != null and p.format_version == 3) mp.row = .{ .hwm = 0, .mat_id = row_id_column, .mat_version = row_seq_column, .keep = true };
        try dw.upsertCols(mp, arena);
        const none = try arena.create(fit.Layout);
        none.* = .{ .name = p.name, .root = p.files_root, .schema = .{ .fields = &.{} }, .files = &.{} };
        const out_plan = if (t != null) try outPlan(arena, p) else p;
        if (t) |*x| x.plan = out_plan;
        const self = try arena.create(Upsert);
        self.* = .{ .t = t, .plan = p, .merge = try ddm.Merge.initLake(gpa, mp, if (t) |x| x.opened.layout else none, opts), .out = undefined };
        errdefer self.merge.deinit();
        self.out = try iw.Sink.openSorting(gpa, arena, out_plan, .{ .space = opts.space, .op_memory = opts.op_memory, .threads = opts.threads });
        return self;
    }

    /// The table's identifier fields, what a bare UPSERT matches rows on.
    pub fn identifiers(arena: std.mem.Allocator, p: *const iw.Plan) ![]const []const u8 {
        const ids = if (p.schema_json == .object) p.schema_json.object.get("identifier-field-ids") else null;
        const list = if (ids) |x| (if (x == .array) x.array.items else &.{}) else &.{};
        if (list.len == 0) return refuse("`UPSERT` into Iceberg table {s} has no key, and the table names no identifier fields; name it with `UPSERT ON (col)`", .{p.name});
        const out = try arena.alloc([]const u8, list.len);
        for (list, out) |x, *o| {
            const id = itypes.int64(x) orelse return refuse("{s} names an identifier field that is not a field id", .{p.name});
            o.* = for (p.cols) |c| {
                if (c.id == id) break c.name;
            } else return refuse("{s} names identifier field {d}, which is not one of its top-level columns; name the UPSERT's key with `UPSERT ON (col)`", .{ p.name, id });
        }
        return out;
    }

    pub fn sink(self: *Upsert) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.sinkVTable(Upsert);

    pub fn writeBatch(self: *Upsert, arena: std.mem.Allocator, b: Batch) !void {
        if (b.len == 0) return;
        const cols = try arena.dupe(column.Column, b.columns);
        for (self.plan.cols) |c| if (c.src) |k| {
            cols[k] = try iw.asTable(arena, self.plan, c, b.columns[k]);
        };
        try self.merge.take(.{ .schema = b.schema, .columns = cols, .len = b.len });
    }

    pub fn close(self: *Upsert) !void {
        defer self.merge.deinit();
        const a = self.merge.mem.allocator();
        errdefer iw.dropCreated(a, self.plan);
        errdefer self.out.abort();
        if (self.merge.rows == 0) return self.out.abort();
        const done = try self.merge.finishLake(.{ .ctx = self.out, .route = route });
        const data = try self.out.entries();
        const t = &(self.t orelse {
            _ = try iw.commit(a, self.plan, .{ .operation = "append", .data = data });
            return;
        });
        const hits = try a.alloc(std.DynamicBitSetUnmanaged, done.touched.len);
        for (hits, done.hits) |*h, xs| {
            var n: usize = 0;
            for (xs) |x| n = @max(n, @as(usize, @intCast(x)) + 1);
            h.* = try std.DynamicBitSetUnmanaged.initEmpty(a, n);
            for (xs) |x| h.set(@intCast(x));
        }
        var at = t.*;
        at.match = done.touched;
        const d = try deletes(a, &at, hits);
        const seen = try a.alloc([]const u8, t.opened.live.len);
        for (seen, t.opened.live) |*s, l| s.* = l.data.recorded;
        _ = try iw.commit(a, self.out.plan, .{ .operation = "overwrite", .data = data, .deletes = d.entries, .dropped = d.dropped, .touched = d.touched, .seen = seen, .deleted_rows = @intCast(d.rows) });
    }

    fn route(ctx: *anyopaque, a: std.mem.Allocator, b: Batch) anyerror!void {
        const s: *iw.Sink = @ptrCast(@alignCast(ctx));
        return s.writeBatch(a, b);
    }

    pub fn abort(self: *Upsert) void {
        self.out.abort();
        iw.dropCreated(self.merge.mem.allocator(), self.plan);
        self.merge.deinit();
    }
};

/// An UPSERT that deletes by equality, as Flink's upsert writes do: the table is not
/// read. The incoming rows are written as new data files, and their keys as
/// equality delete files (one per partition, the key columns' field ids as their
/// `equality_ids`) in the same commit, which delete every older row of an equal key
/// in that partition; the new rows, of the commit's own sequence number, stay. As a
/// delete applies to the files of its own spec, the keys go to a delete file in
/// each spec the table's live files are in, every such spec's columns in the key so
/// an older row of it is in the partition it names; one in an unpartitioned spec,
/// which applies to every file, when the table has one. A NULL key and a key two
/// incoming rows share are refused.
pub const EqUpsert = struct {
    plan: *const iw.Plan,
    out: *iw.Sink,
    keys: []const usize,
    specs: []const Spec,
    mem: std.heap.ArenaAllocator,
    seen: std.StringHashMapUnmanaged(void) = .empty,
    groups: std.StringArrayHashMapUnmanaged(Group) = .empty,
    rows: u64 = 0,

    const Group = struct { spec: i64, part: []const Value, keys: std.ArrayListUnmanaged([]const Value) = .empty };
    const Spec = struct { id: i64, parts: []const iw.PartField };

    /// The specs the keys' delete files go to: each spec of the table's live data
    /// files and its default one, or one unpartitioned spec among them alone.
    fn specsOf(arena: std.mem.Allocator, p: *const iw.Plan, keys: []const usize) ![]const Spec {
        const meta = p.meta orelse return &.{};
        var ids = std.AutoArrayHashMapUnmanaged(i64, void).empty;
        try ids.put(arena, p.spec_id, {});
        for ((try iceberg.openLive(arena, p.name, p.files_root, meta)).live) |l| try ids.put(arena, l.data.spec, {});
        var out = std.array_list.Managed(Spec).init(arena);
        for (ids.keys()) |id| {
            const parts = if (id == p.spec_id) p.parts else try iw.specOf(arena, p.name, meta, id, p.cols);
            if (parts.len == 0) return arena.dupe(Spec, &.{.{ .id = id, .parts = &.{} }});
            try out.append(.{ .id = id, .parts = parts });
        }
        for (out.items) |sp| for (sp.parts) |pf| if (std.mem.indexOfScalar(usize, keys, pf.col) == null)
            return refuse("{s} has files partitioned by `{s}`, whose column `{s}` is not in the UPSERT's key: an equality delete deletes rows in its own partition, so a key's older row elsewhere would stay; key on it too, or leave out `equality_deletes`", .{ p.name, pf.name, p.cols[pf.col].name });
        return out.items;
    }

    pub fn open(gpa: std.mem.Allocator, arena: std.mem.Allocator, target: []const u8, schema: types.Schema, keys_in: []const []const u8, partial: ?[]const []const u8, wo: iw.Options, so: iw.SortOpts) !*EqUpsert {
        const p = try iw.plan(arena, target, .append, wo, schema);
        if (partial != null) return refuse("`UPSERT ... PARTIAL COLS` into {s} keeps a matched row's other columns, which an UPSERT by equality deletes does not read; leave out `equality_deletes`", .{p.name});
        const names = if (keys_in.len > 0) keys_in else try Upsert.identifiers(arena, p);
        const keys = try arena.alloc(usize, names.len);
        for (names, keys) |n, *k| {
            k.* = for (p.cols, 0..) |c, i| {
                if (std.ascii.eqlIgnoreCase(c.name, n)) break i;
            } else return refuse("`UPSERT ON ({s})`: {s} has no column `{s}`", .{ n, p.name, n });
            const c = p.cols[k.*];
            if (c.src == null) return refuse("`UPSERT ON ({s})`: the rows have no `{s}`", .{ n, n });
            if (c.ty.isNested()) return refuse("`UPSERT ON ({s})`: `{s}` is nested, which an equality delete cannot match on", .{ n, n });
        }
        const specs = try specsOf(arena, p, keys);
        const self = try arena.create(EqUpsert);
        self.* = .{ .plan = p, .out = try iw.Sink.openSorting(gpa, arena, p, so), .keys = keys, .specs = specs, .mem = std.heap.ArenaAllocator.init(gpa) };
        return self;
    }

    pub fn sink(self: *EqUpsert) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.sinkVTable(EqUpsert);

    pub fn writeBatch(self: *EqUpsert, arena: std.mem.Allocator, b: Batch) !void {
        if (b.len == 0) return;
        const p = self.plan;
        const a = self.mem.allocator();
        var buf = std.array_list.Managed(u8).init(arena);
        const vals = try arena.alloc(Value, self.keys.len);
        const key_cols = try arena.alloc(column.Column, self.keys.len);
        for (self.keys, key_cols) |k, *kc| kc.* = try iw.asTable(arena, p, p.cols[k], b.columns[p.cols[k].src.?]);
        for (0..b.len) |r| {
            buf.clearRetainingCapacity();
            for (self.keys, vals, key_cols) |k, *v, kc| {
                const c = p.cols[k];
                v.* = kc.getValue(r);
                if (v.* == .null) return refuse("column `{s}` is a key of this UPSERT into {s}, but a row holds NULL in it; a key matches rows only when it has a value", .{ c.name, p.name });
                try iceberg.valueKey(&buf, v.*);
            }
            const gop = try self.seen.getOrPut(a, buf.items);
            if (gop.found_existing) return refuse("this UPSERT into {s} has a key more than once among its rows; each key is upserted once", .{p.name});
            gop.key_ptr.* = try a.dupe(u8, buf.items);
            const row = try a.alloc(Value, vals.len);
            for (row, vals) |*o, v| o.* = try v.own(a);
            for (self.specs) |sp| {
                buf.clearRetainingCapacity();
                try buf.appendSlice(&std.mem.toBytes(sp.id));
                const part = try arena.alloc(Value, sp.parts.len);
                for (sp.parts, part) |pf, *v| {
                    const at = std.mem.indexOfScalar(usize, self.keys, pf.col).?;
                    v.* = try iw.transformed(pf.transform, p.cols[pf.col].ty, vals[at]);
                    try iceberg.valueKey(&buf, v.*);
                }
                const g = try self.groups.getOrPut(a, buf.items);
                if (!g.found_existing) {
                    g.key_ptr.* = try a.dupe(u8, buf.items);
                    const own = try a.alloc(Value, part.len);
                    for (own, part) |*o, v| o.* = try v.own(a);
                    g.value_ptr.* = .{ .spec = sp.id, .part = own };
                }
                try g.value_ptr.keys.append(a, row);
            }
        }
        self.rows += b.len;
        try self.out.writeBatch(arena, b);
    }

    pub fn close(self: *EqUpsert) !void {
        defer self.mem.deinit();
        const a = self.mem.allocator();
        errdefer self.out.abort();
        errdefer iw.dropCreated(a, self.plan);
        if (self.rows == 0) return self.out.abort();
        const data = try self.out.entries();
        if (self.plan.meta == null) {
            _ = try iw.commit(a, self.plan, .{ .operation = "append", .data = data });
            return;
        }
        var dels = std.array_list.Managed(iw.Entry).init(a);
        for (self.groups.values()) |g| try dels.append(try self.deleteFile(a, g));
        var eq_rows: i64 = 0;
        for (dels.items) |d| eq_rows += d.rows;
        _ = try iw.commit(a, self.plan, .{ .operation = "overwrite", .data = data, .deletes = dels.items, .equality_rows = eq_rows });
    }

    /// One equality delete file of group `g`'s keys: the key columns as the table
    /// types them, with their field ids.
    fn deleteFile(self: *EqUpsert, a: std.mem.Allocator, g: Group) !iw.Entry {
        const p = self.plan;
        const fields = try a.alloc(types.Schema.Field, self.keys.len);
        const phys = try a.alloc(pqwrite.Physical, self.keys.len);
        const ids = try a.alloc(?i32, self.keys.len);
        const eq = try a.alloc(i32, self.keys.len);
        const cols = try a.alloc(column.Column, self.keys.len);
        for (self.keys, fields, phys, ids, eq, cols, 0..) |k, *f, *ph, *id, *e, *col, j| {
            const c = p.cols[k];
            f.* = .{ .name = c.name, .ty = c.ty };
            ph.* = c.phys;
            id.* = c.id;
            e.* = c.id;
            var bd = try column.Builder.initCapacity(a, c.ty, g.keys.items.len);
            for (g.keys.items) |row| try bd.append(row[j]);
            col.* = try bd.finish();
        }
        const schema = types.Schema{ .fields = fields };
        const rel = try msgfmt.allocPrint(a, "data/{s}-eq-deletes.parquet", .{&dlog.uuid()});
        const full = try std.mem.concat(a, u8, &.{ p.files_root, rel });
        if (!@import("../../store/objstore.zig").isUrl(full)) if (std.fs.path.dirname(full)) |dir| try std.fs.cwd().makePath(dir);
        const w = try pqwrite.Writer.openPhysical(a, full, schema, p.codec, .truncate, phys);
        w.element_ids = ids;
        w.encodings = p.encodings;
        w.writeBatch(a, .{ .schema = &schema, .columns = cols, .len = g.keys.items.len }) catch |e| {
            w.abort();
            return e;
        };
        const sum = try w.closeSummary(a);
        const values = try a.alloc(iw.Pair, self.keys.len);
        const nulls = try a.alloc(iw.Pair, self.keys.len);
        for (values, nulls, eq) |*v, *n, id| {
            v.* = .{ .id = id, .n = sum.rows };
            n.* = .{ .id = id, .n = 0 };
        }
        return .{ .content = 2, .path = try std.mem.concat(a, u8, &.{ p.record_root, "/", rel }), .spec = g.spec, .part = g.part, .rows = sum.rows, .size = sum.bytes, .values = values, .nulls = nulls, .equality_ids = eq };
    }

    pub fn abort(self: *EqUpsert) void {
        self.out.abort();
        iw.dropCreated(self.mem.allocator(), self.plan);
        self.mem.deinit();
    }
};

/// The plan an UPSERT's merged rows are written and committed by: `p`'s, each
/// column taken from its own place, as the merge gives the table's columns in order.
fn outPlan(arena: std.mem.Allocator, p: *const iw.Plan) !*iw.Plan {
    const q = try arena.create(iw.Plan);
    q.* = p.*;
    const cols = try arena.alloc(iw.Col, p.cols.len);
    for (cols, p.cols, 0..) |*o, c, i| {
        o.* = c;
        o.src = i;
    }
    q.cols = cols;
    if (p.format_version == 3) q.row_id_src = p.cols.len;
    return q;
}

fn testIds(a: std.mem.Allocator, schema: *const types.Schema, ids: []const i64) !Batch {
    var bd = try column.Builder.initCapacity(a, schema.fields[0].ty, ids.len);
    for (ids) |x| try bd.append(.{ .int = x });
    return .{ .schema = schema, .columns = try a.dupe(column.Column, &.{try bd.finish()}), .len = ids.len };
}

fn testWrite(a: std.mem.Allocator, root: []const u8, mode: iw.Mode, create: bool, ids: []const i64) !*iw.Sink {
    const schema = try a.create(types.Schema);
    schema.* = .{ .fields = try a.dupe(types.Schema.Field, &.{.{ .name = "id", .ty = types.Type.init(.int).asNullable() }}) };
    const s = try iw.Sink.open(std.testing.allocator, a, try iw.plan(a, root, mode, .{ .create = create }, schema.*));
    try s.writeBatch(a, try testIds(a, schema, ids));
    return s;
}

test "iceberg_dml: an append another writer beat is committed again on top of its snapshot" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.mem.concat(a, u8, &.{ try tmp.dir.realpathAlloc(a, "."), "/t/" });
    try (try testWrite(a, root, .append, true, &.{ 1, 2, 3 })).close();
    const late = try testWrite(a, root, .append, false, &.{10});
    try (try testWrite(a, root, .append, false, &.{20})).close();
    try late.close();
    const latest = (try iw.latest(a, root, "t")).?;
    try std.testing.expectEqual(@as(u64, 3), latest.version);
    const live = (try iceberg.openLive(a, "t", root, latest.meta)).live;
    try std.testing.expectEqual(@as(usize, 3), live.len);
}

test "iceberg_dml: a DELETE whose file another writer removed fails as a conflict, deleting nothing" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.mem.concat(a, u8, &.{ try tmp.dir.realpathAlloc(a, "."), "/t/" });
    try (try testWrite(a, root, .append, true, &.{ 1, 2, 3 })).close();
    const t = try open(a, root, &.{});
    const hits = try a.alloc(std.DynamicBitSetUnmanaged, t.match.len);
    for (hits) |*h| h.* = try std.DynamicBitSetUnmanaged.initEmpty(a, 3);
    hits[0].set(1);
    try (try testWrite(a, root, .replace, false, &.{7})).close();
    try std.testing.expectError(table.Error.LakeTableRefused, delete(a, &t, hits));
    const latest = (try iw.latest(a, root, "t")).?;
    try std.testing.expectEqual(@as(u64, 2), latest.version);
}
