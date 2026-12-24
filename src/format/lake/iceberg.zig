//! An Apache Iceberg table read as a source (format versions 1 to 3). A table's
//! state is its newest metadata file (`metadata/vN.metadata.json`, or the
//! `NNNNN-<uuid>.metadata.json` a catalog writes, the newest by number, or the one
//! `version-hint.text` names); a snapshot of it lists its manifests (a manifest
//! list, Avro), and each manifest its data and delete files with their sequence
//! numbers and column statistics (Avro). Resolving one gives the live data files as
//! a Parquet `Layout`: columns found in the files by field id, so a renamed, dropped
//! or re-added column reads as the table has it; each file skipped by its bounds as
//! a Delta file is by its statistics; and its deleted rows dropped as it is read.
//!
//! A row is deleted by a deletion vector (v3: a Puffin blob of the same framing as
//! Delta's) or a position delete file (v2: Parquet rows of a data file's path and a
//! row's position) no older than its data file, or by an equality delete file
//! (Parquet rows of some columns' values; a row holding the same values, NULL equal
//! to NULL, is deleted) newer than it and in its partition, or in none.
//!
//! Paths in an Iceberg table's metadata are absolute. A table read from elsewhere
//! than the place it was written (copied, downloaded, or mounted under another
//! path) finds its files under the folder read: every path below the location the
//! metadata records is taken below the folder instead.
//!
//! A table is also read through a REST catalog (`iceberg_catalog.zig`), which names
//! its current metadata file instead of the newest one in its folder.
//!
//! A table is pinned with `snapshot_id = N` or `timestamp = '…'` (the snapshot that
//! was current then, from the table's snapshot log), and read with that snapshot's
//! schema.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const inflate = @import("../../base/inflate.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Bytes = @import("../bytes.zig").Bytes;
const Value = @import("../../exec/value.zig").Value;
const avro = @import("../avro/read.zig");
const column = @import("../../exec/column.zig");
const delta = @import("delta.zig");
const dtypes = @import("delta_types.zig");
const fit = @import("../parquet/fit.zig");
const copies = @import("../../store/copies.zig");
const folder = @import("../../store/folder.zig");
const itypes = @import("iceberg_types.zig");
const catalog = @import("iceberg_catalog.zig");
const vcol = @import("variant_col.zig");
const cast = @import("../../exec/eval/cast.zig");
const jsontext = @import("../../exec/jsontext.zig");
const pqread = @import("../parquet/read.zig");
const roaring = @import("roaring.zig");
const table = @import("table.zig");
const types = @import("../../lang/types.zig");
const testing = std.testing;

const refuse = table.refuse;
const Layout = fit.Layout;
const columnAt = delta.columnAt;
const cell = delta.cell;
const str = itypes.str;
const int64 = itypes.int64;

/// How many table metadata files this process has resolved.
pub var replays = platform.Atomic(u64).init(0);

pub const metadata_dir = "metadata/";

/// The reserved field ids of a position delete file's columns.
const pos_path_id: i32 = 2147483546;

/// `root`'s table (a folder path ending in `/`) at `at`; `listed` is `metadata/`'s
/// listing when detection took one.
pub fn resolve(arena: std.mem.Allocator, root: []const u8, at: table.At, listed: ?[]const []const u8) !*const table.Resolved {
    _ = replays.fetchAdd(1, .monotonic);
    const name = try msgfmt.allocPrint(arena, "Iceberg table `{s}`", .{root});
    if (at.changes != null) return refuse("{s}: `changes_from` reads a Delta table's change data feed; an Iceberg table has none basalt reads", .{name});
    if (at.version != null) return refuse("{s}: `version` pins a Delta table; an Iceberg table is pinned by `snapshot_id` or `timestamp`", .{name});
    var files_root = root;
    const meta = if (catalog.isUrl(root)) blk: {
        const loaded = try catalog.load(arena, root);
        files_root = try catalogRoot(arena, root, name, loaded);
        _ = try copies.passOver(files_root);
        break :blk loaded.metadata;
    } else if (isMetadataPath(root)) blk: {
        files_root = root[0 .. root.len - baseName(root).len - metadata_dir.len];
        break :blk try parseMetadata(arena, root, name);
    } else try parseMetadata(arena, try latestMetadata(arena, root, listed, name), name);
    const t = try Table.init(arena, files_root, name, meta);
    const snap = try t.snapshotAt(at);
    const schema_json = try t.schemaFor(if (at.pinned()) snap else null);
    const layout = (try t.layoutOf(schema_json, snap)).layout;
    const r = try arena.create(table.Resolved);
    const label = if (snap) |s| try msgfmt.allocPrint(arena, "snapshot {d}, {d} file{s}", .{ int64(s.get("snapshot-id")) orelse 0, layout.files.len, if (layout.files.len == 1) "" else "s" }) else "no snapshot, 0 files";
    r.* = .{ .kind = .iceberg, .root = root, .label = label, .layout = layout };
    return r;
}

/// Where a catalog table's files are read below: the location its metadata records,
/// or, when the metadata file the catalog names is not under it (the table was
/// copied or moved, then registered), the folder holding that file's `metadata/`.
fn catalogRoot(arena: std.mem.Allocator, url: []const u8, name: []const u8, loaded: catalog.Loaded) ![]const u8 {
    const loc = str(loaded.metadata.get("location")) orelse return refuse("{s} has metadata with no location", .{name});
    const mapped = try table.mapPath(arena, url, loc);
    const at = if (std.mem.endsWith(u8, mapped, "/")) mapped else try std.mem.concat(arena, u8, &.{ mapped, "/" });
    if (loaded.metadata_location.len == 0) return at;
    const file = try table.mapPath(arena, url, loaded.metadata_location);
    if (std.mem.startsWith(u8, file, at)) return at;
    const dir = file[0 .. std.mem.lastIndexOfScalar(u8, file, '/') orelse return at];
    if (!std.mem.endsWith(u8, dir, "/metadata")) return at;
    return file[0 .. dir.len - "metadata".len];
}

/// The newest metadata file under `root`: the one `version-hint.text` names when
/// it names one present, else the highest numbered.
fn latestMetadata(arena: std.mem.Allocator, root: []const u8, listed: ?[]const []const u8, name: []const u8) ![]const u8 {
    const dir = try std.mem.concat(arena, u8, &.{ root, metadata_dir });
    const names = listed orelse try listNames(arena, dir);
    var best: ?[]const u8 = null;
    var best_n: u64 = 0;
    var hint = false;
    for (names) |p| {
        const base = baseName(p);
        if (std.mem.eql(u8, base, "version-hint.text")) hint = true;
        const n = metadataNumber(base) orelse continue;
        if (best == null or n > best_n) {
            best = base;
            best_n = n;
        }
    }
    if (hint) hinted: {
        const text = table.readWhole(arena, try std.mem.concat(arena, u8, &.{ dir, "version-hint.text" })) catch break :hinted;
        const t = std.mem.trim(u8, text, " \t\r\n");
        const want = if (std.fmt.parseInt(u64, t, 10)) |n| try msgfmt.allocPrint(arena, "v{d}.metadata.json", .{n}) else |_| t;
        for (names) |p| {
            const base = baseName(p);
            if (std.mem.eql(u8, base, want) or (std.mem.startsWith(u8, base, want) and std.mem.eql(u8, base[want.len..], ".gz")))
                return std.mem.concat(arena, u8, &.{ dir, base });
        }
    }
    const b = best orelse return refuse("{s} has no metadata file (metadata/*.metadata.json)", .{name});
    return std.mem.concat(arena, u8, &.{ dir, b });
}

fn listNames(arena: std.mem.Allocator, dir: []const u8) ![]const []const u8 {
    if (std.mem.indexOf(u8, dir, "://") != null) return folder.listRaw(arena, dir);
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

/// Whether `path` names a metadata file in a table's `metadata/` folder, which a
/// read takes as the table at that version.
pub fn isMetadataPath(path: []const u8) bool {
    const base = baseName(path);
    if (metadataNumber(base) == null) return false;
    const dir = path[0 .. path.len - base.len];
    return std.mem.endsWith(u8, dir, "/" ++ metadata_dir) and dir.len > metadata_dir.len + 1;
}

/// The version a metadata file's name gives, `vN.metadata.json` or
/// `NNNNN-<uuid>.metadata.json` (either gzipped), null for any other name.
pub fn metadataNumber(base: []const u8) ?u64 {
    const stem = if (std.mem.endsWith(u8, base, ".metadata.json"))
        base[0 .. base.len - ".metadata.json".len]
    else if (std.mem.endsWith(u8, base, ".metadata.json.gz"))
        base[0 .. base.len - ".metadata.json.gz".len]
    else if (std.mem.endsWith(u8, base, ".gz.metadata.json"))
        base[0 .. base.len - ".gz.metadata.json".len]
    else
        return null;
    if (stem.len > 1 and stem[0] == 'v') return std.fmt.parseInt(u64, stem[1..], 10) catch null;
    const dash = std.mem.indexOfScalar(u8, stem, '-') orelse return null;
    return std.fmt.parseInt(u64, stem[0..dash], 10) catch null;
}

fn parseMetadata(arena: std.mem.Allocator, path: []const u8, name: []const u8) !std.json.ObjectMap {
    var text = try table.readWhole(arena, path);
    if (text.len >= 18 and text[0] == 0x1f and text[1] == 0x8b) text = gunzip(arena, text) catch |e| {
        if (e == error.OutOfMemory) return e;
        return refuse("{s} has metadata file `{s}` that is no gzip basalt reads ({s})", .{ name, baseName(path), @errorName(e) });
    };
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, text, .{}) catch
        return refuse("{s} has metadata file `{s}` that is not JSON", .{ name, baseName(path) });
    if (v != .object) return refuse("{s} has metadata file `{s}` that is not a JSON object", .{ name, baseName(path) });
    return v.object;
}

/// A gzip member whole, sized by its trailer, which is held to what DEFLATE can
/// expand the member to before the output is allocated.
fn gunzip(arena: std.mem.Allocator, comp: []const u8) ![]const u8 {
    const n = std.mem.readInt(u32, comp[comp.len - 4 ..][0..4], .little);
    if (n > comp.len *| inflate.max_ratio) return error.WrongSize;
    const out = try arena.alloc(u8, n);
    const scratch = try arena.alloc(u8, inflate.buffer_len);
    try inflate.decompress(comp, out, .gzip, scratch);
    return out;
}

/// A table's metadata, and where its files are found.
const Table = struct {
    arena: std.mem.Allocator,
    root: []const u8,
    name: []const u8,
    meta: std.json.ObjectMap,
    version: i64,
    /// The location the metadata records, as basalt reads paths and ending in `/`:
    /// a path below it is read below `root` instead.
    location: []const u8,

    fn init(arena: std.mem.Allocator, root: []const u8, name: []const u8, meta: std.json.ObjectMap) !Table {
        const version = int64(meta.get("format-version")) orelse 1;
        if (version < 1 or version > 3) return refuse("{s} is Iceberg format version {d}; basalt reads versions 1 to 3", .{ name, version });
        var loc: []const u8 = "";
        if (str(meta.get("location"))) |l| {
            const mapped = try table.mapPath(arena, root, l);
            loc = if (std.mem.endsWith(u8, mapped, "/")) mapped else try std.mem.concat(arena, u8, &.{ mapped, "/" });
        }
        return .{ .arena = arena, .root = root, .name = name, .meta = meta, .version = version, .location = loc };
    }

    /// A path the metadata names as basalt reads it, below `root`.
    fn path(self: *const Table, p: []const u8) ![]const u8 {
        return table.readPath(self.arena, self.root, self.location, p);
    }

    fn snapshots(self: *const Table) []const std.json.Value {
        const v = self.meta.get("snapshots") orelse return &.{};
        return if (v == .array) v.array.items else &.{};
    }

    fn snapshotById(self: *const Table, id: i64) ?std.json.ObjectMap {
        for (self.snapshots()) |s| if (s == .object and int64(s.object.get("snapshot-id")) == id) return s.object;
        return null;
    }

    /// The snapshot a read of `at` sees: the current one, the one `snapshot_id`
    /// names, or the one current at `timestamp`; null for a table with none.
    fn snapshotAt(self: *const Table, at: table.At) !?std.json.ObjectMap {
        if (at.snapshot_id) |id| return self.snapshotById(id) orelse
            return refuse("{s} has no snapshot {d}", .{ self.name, id });
        if (at.timestamp_us) |us| {
            const ms = @divFloor(us, 1000);
            var id: ?i64 = null;
            if (self.meta.get("snapshot-log")) |log| if (log == .array) for (log.array.items) |e| {
                if (e != .object) continue;
                const t = int64(e.object.get("timestamp-ms")) orelse continue;
                if (t <= ms) id = int64(e.object.get("snapshot-id"));
            };
            if (id == null) {
                var best: i64 = std.math.minInt(i64);
                for (self.snapshots()) |s| {
                    if (s != .object) continue;
                    const t = int64(s.object.get("timestamp-ms")) orelse continue;
                    if (t <= ms and t >= best) {
                        best = t;
                        id = int64(s.object.get("snapshot-id"));
                    }
                }
            }
            const found = id orelse return refuse("{s} had no snapshot at that time", .{self.name});
            return self.snapshotById(found) orelse return refuse("{s} has no snapshot {d}, which its snapshot log names", .{ self.name, found });
        }
        var cur = int64(self.meta.get("current-snapshot-id"));
        if (cur == null or cur.? == -1) cur = mainRef(self.meta);
        const id = cur orelse return null;
        if (id == -1) return null;
        return self.snapshotById(id) orelse return refuse("{s} has no snapshot {d}, which it names as current", .{ self.name, id });
    }

    /// The schema a snapshot was written with (`snap`, a pinned read), or the
    /// table's current schema.
    fn schemaFor(self: *const Table, snap: ?std.json.ObjectMap) !std.json.Value {
        const want = (if (snap) |s| int64(s.get("schema-id")) else null) orelse int64(self.meta.get("current-schema-id"));
        if (self.meta.get("schemas")) |list| if (list == .array) for (list.array.items) |s| {
            if (s != .object) continue;
            if (want == null or int64(s.object.get("schema-id")) == want) return s;
        };
        return self.meta.get("schema") orelse return refuse("{s} has no schema{s}", .{ self.name, if (want != null) " of the id it names" else "" });
    }

    fn layoutOf(self: *const Table, schema_json: std.json.Value, snap: ?std.json.ObjectMap) !Opened {
        const a = self.arena;
        const tfields = try itypes.fields(a, self.name, "", schema_json, 0);
        const fields = try a.alloc(types.Schema.Field, tfields.len);
        for (fields, tfields) |*f, t| f.* = .{ .name = t.name, .ty = t.ty };
        const mapping = try a.create(fit.Mapping);
        mapping.* = try fit.Mapping.init(a, .id, try itypes.nodes(a, self.name, schema_json, 0));
        if (try self.nameMapping(schema_json)) |m| mapping.fallback = m;
        var leaves: std.AutoHashMapUnmanaged(i32, itypes.Leaf) = .empty;
        try itypes.leaves(a, schema_json, &.{}, &leaves);
        const Both = struct { file: Layout.File, live: Live };
        var both = std.array_list.Managed(Both).init(a);
        var part_fields: []const usize = &.{};
        if (snap) |s| {
            const store = try fit.DeleteStore.create(a);
            const found = try self.scan(s);
            const idents = try self.identities(schema_json, fields, found.data);
            part_fields = idents.fields;
            for (found.data, 0..) |*d, k| try both.append(.{
                .file = .{
                    .path = d.path,
                    .size = d.size,
                    .parts = idents.parts[k],
                    .stats = try statsJson(a, &leaves, d),
                    .deletes = if (try self.deletesFor(d, found.deletes, mapping, &leaves)) |x| try store.share(a, x) else null,
                    .row_base = d.first_row_id,
                    .row_version = d.seq,
                },
                .live = .{ .data = d, .dv = vectorOf(d, found.deletes), .deletes = try self.appliedTo(d, found.deletes) },
            });
        }
        std.mem.sortUnstable(Both, both.items, {}, struct {
            fn lt(_: void, x: Both, y: Both) bool {
                return std.mem.lessThan(u8, x.file.path, y.file.path);
            }
        }.lt);
        const files = try a.alloc(Layout.File, both.items.len);
        const live = try a.alloc(Live, both.items.len);
        for (both.items, files, live) |pr, *f, *l| {
            f.* = pr.file;
            l.* = pr.live;
        }
        const out = try a.create(Layout);
        out.* = .{ .name = self.name, .root = self.root, .schema = .{ .fields = fields }, .part_fields = part_fields, .files = files, .mapping = mapping, .variant_types = try variantTypes(a, schema_json) };
        return .{ .layout = out, .live = live };
    }

    /// The top-level columns every live file's partition holds by identity, and each
    /// file's values of them: what a read takes from the manifests, as a file
    /// written elsewhere (a Hive folder taken in by `add_files`) may not hold them.
    /// A column some file's spec does not partition by is left to the files.
    fn identities(self: *const Table, schema_json: std.json.Value, fields: []const types.Schema.Field, data: []const DataFile) !struct { fields: []const usize, parts: []const []const Value } {
        const a = self.arena;
        const parts = try a.alloc([]const Value, data.len);
        @memset(parts, &.{});
        if (data.len == 0) return .{ .fields = &.{}, .parts = parts };
        const top = (if (schema_json == .object) schema_json.object.get("fields") else null) orelse return .{ .fields = &.{}, .parts = parts };
        if (top != .array) return .{ .fields = &.{}, .parts = parts };
        var chosen = std.array_list.Managed(usize).init(a);
        var names = std.array_list.Managed([]const []const u8).init(a);
        for (top.array.items, 0..) |f, fi| {
            if (fi >= fields.len or fields[fi].ty.isNested()) continue;
            const id = int64((if (f == .object) f.object.get("id") else null)) orelse continue;
            const per = try a.alloc([]const u8, data.len);
            const all = for (data, per) |d, *n| {
                n.* = self.identityName(d.spec, id) orelse break false;
            } else true;
            if (!all) continue;
            try chosen.append(fi);
            try names.append(per);
        }
        for (data, parts, 0..) |d, *p, k| {
            const vals = try a.alloc(Value, chosen.items.len);
            for (chosen.items, names.items, vals) |fi, per, *v| {
                const raw = for (d.part_vals) |pv| {
                    if (std.mem.eql(u8, pv.name, per[k])) break pv.value;
                } else Value.null;
                v.* = if (raw == .null) .null else cast.castValueTyped(a, raw, fields[fi].ty) catch return refuse("{s} has data file `{s}` whose partition value of `{s}` is not of its type", .{ self.name, baseName(d.recorded), fields[fi].name });
            }
            p.* = vals;
        }
        return .{ .fields = chosen.items, .parts = parts };
    }

    /// The name of spec `spec`'s identity partition field over column `id`, if any.
    fn identityName(self: *const Table, spec: i64, id: i64) ?[]const u8 {
        const list = self.meta.get("partition-specs") orelse return null;
        if (list != .array) return null;
        for (list.array.items) |sp| {
            if (sp != .object or int64(sp.object.get("spec-id")) != spec) continue;
            const fs = sp.object.get("fields") orelse return null;
            if (fs != .array) return null;
            for (fs.array.items) |pf| {
                if (pf != .object) continue;
                if (int64(pf.object.get("source-id")) != id) continue;
                if (!std.mem.eql(u8, str(pf.object.get("transform")) orelse "", "identity")) continue;
                return str(pf.object.get("name"));
            }
            return null;
        }
        return null;
    }

    /// How the table reads a file without field ids, when it has a name mapping
    /// (`schema.name-mapping.default`, as a migration or `add_files` gives one).
    fn nameMapping(self: *const Table, schema_json: std.json.Value) !?*const fit.Mapping {
        const props = self.meta.get("properties") orelse return null;
        if (props != .object) return null;
        const text = str(props.object.get("schema.name-mapping.default")) orelse return null;
        const v = std.json.parseFromSliceLeaky(std.json.Value, self.arena, text, .{}) catch
            return refuse("{s} has a name mapping (`schema.name-mapping.default`) that is not JSON", .{self.name});
        if (v != .array) return refuse("{s} has a name mapping (`schema.name-mapping.default`) that is not a list", .{self.name});
        const m = try self.arena.create(fit.Mapping);
        m.* = try fit.Mapping.init(self.arena, .name, try itypes.nameNodes(self.arena, self.name, schema_json, v.array.items, 0));
        return m;
    }

    /// A snapshot's live files: every entry of its manifests not deleted.
    fn scan(self: *const Table, snap: std.json.ObjectMap) !Scan {
        var out = Scan{ .data = &.{}, .deletes = &.{} };
        var data = std.array_list.Managed(DataFile).init(self.arena);
        var dels = std.array_list.Managed(DeleteFile).init(self.arena);
        if (str(snap.get("manifest-list"))) |ml| {
            const bytes = try self.readFile(ml, "manifest list");
            var mem = std.heap.ArenaAllocator.init(platform.gpa);
            defer mem.deinit();
            const batches = try readAvro(mem.allocator(), bytes, self.name, ml);
            for (batches) |b| {
                const c_path = columnAt(b, "manifest_path");
                const c_content = columnAt(b, "content");
                const c_seq = columnAt(b, "sequence_number");
                const c_spec = columnAt(b, "partition_spec_id");
                const c_first = columnAt(b, "first_row_id");
                for (0..b.len) |i| {
                    const p = cell(c_path, i);
                    if (p != .string) return refuse("{s} has manifest list `{s}` with a manifest of no path", .{ self.name, baseName(ml) });
                    const m = Manifest{
                        .path = try self.arena.dupe(u8, p.string),
                        .content = intOr(cell(c_content, i), 0),
                        .seq = intOr(cell(c_seq, i), 0),
                        .spec = intOr(cell(c_spec, i), 0),
                        .first_row_id = if (cell(c_first, i) == .int) cell(c_first, i).int else null,
                    };
                    try self.readManifest(m, &data, &dels);
                }
            }
        } else if (snap.get("manifests")) |list| {
            if (list == .array) for (list.array.items) |p| if (p == .string)
                try self.readManifest(.{ .path = p.string }, &data, &dels);
        } else return refuse("{s} has a snapshot with neither a manifest list nor manifests", .{self.name});
        out.data = data.items;
        out.deletes = dels.items;
        return out;
    }

    fn readManifest(self: *const Table, m: Manifest, data: *std.array_list.Managed(DataFile), dels: *std.array_list.Managed(DeleteFile)) !void {
        const a = self.arena;
        const bytes = try self.readFile(m.path, "manifest");
        var mem = std.heap.ArenaAllocator.init(platform.gpa);
        defer mem.deinit();
        const batches = try readAvro(mem.allocator(), bytes, self.name, m.path);
        var next_row = m.first_row_id;
        for (batches) |b| {
            const c_status = columnAt(b, "status");
            const c_seq = columnAt(b, "sequence_number");
            const c_content = columnAt(b, "data_file.content");
            const c_path = columnAt(b, "data_file.file_path");
            const c_format = columnAt(b, "data_file.file_format");
            const c_count = columnAt(b, "data_file.record_count");
            const c_size = columnAt(b, "data_file.file_size_in_bytes");
            const c_nulls = columnAt(b, "data_file.null_value_counts");
            const c_lower = columnAt(b, "data_file.lower_bounds");
            const c_upper = columnAt(b, "data_file.upper_bounds");
            const c_ref = columnAt(b, "data_file.referenced_data_file");
            const c_off = columnAt(b, "data_file.content_offset");
            const c_len = columnAt(b, "data_file.content_size_in_bytes");
            const c_part = columnAt(b, "data_file.partition");
            const c_eq = columnAt(b, "data_file.equality_ids");
            const c_first = columnAt(b, "data_file.first_row_id");
            for (0..b.len) |i| {
                const status = intOr(cell(c_status, i), 1);
                if (status == 2) continue;
                const p = cell(c_path, i);
                if (p != .string) return refuse("{s} has manifest `{s}` with a file of no path", .{ self.name, baseName(m.path) });
                const seq = switch (cell(c_seq, i)) {
                    .int => |x| x,
                    else => if (status == 1) m.seq else 0,
                };
                const fmt = cell(c_format, i);
                const format = if (fmt == .string) fmt.string else "PARQUET";
                const content = intOr(cell(c_content, i), m.content);
                const recorded = try a.dupe(u8, p.string);
                if (content == 0) {
                    if (!std.ascii.eqlIgnoreCase(format, "PARQUET"))
                        return refuse("{s} has data file `{s}` in {s}; basalt reads Iceberg data files in Parquet", .{ self.name, baseName(recorded), format });
                    const count = intOr(cell(c_count, i), -1);
                    const own_first: ?i64 = if (cell(c_first, i) == .int) cell(c_first, i).int else null;
                    const first = own_first orelse next_row;
                    if (own_first == null) if (next_row) |*n| {
                        n.* += @max(0, count);
                    };
                    try data.append(.{
                        .manifest = m.path,
                        .recorded = recorded,
                        .path = try self.path(recorded),
                        .size = if (cell(c_size, i) == .int) @intCast(@max(0, cell(c_size, i).int)) else null,
                        .rows = intOr(cell(c_count, i), -1),
                        .seq = seq,
                        .spec = m.spec,
                        .part = try partKey(a, c_part, i),
                        .part_vals = try partValues(a, c_part, i),
                        .nulls = try pairs(a, c_nulls, i),
                        .lower = try pairs(a, c_lower, i),
                        .upper = try pairs(a, c_upper, i),
                        .first_row_id = first,
                    });
                    continue;
                }
                if (content != 1 and content != 2)
                    return refuse("{s} has manifest `{s}` with a file of content {d}, which the Iceberg spec does not define", .{ self.name, baseName(m.path), content });
                const kind: DeleteFile.Kind = if (content == 2) .equality else if (std.ascii.eqlIgnoreCase(format, "PUFFIN")) .vector else .position;
                if (kind != .vector and !std.ascii.eqlIgnoreCase(format, "PARQUET"))
                    return refuse("{s} has delete file `{s}` in {s}; basalt reads Iceberg delete files in Parquet or Puffin", .{ self.name, baseName(recorded), format });
                const r = cell(c_ref, i);
                try dels.append(.{
                    .manifest = m.path,
                    .recorded = recorded,
                    .path = try self.path(recorded),
                    .kind = kind,
                    .seq = seq,
                    .spec = m.spec,
                    .part = try partKey(a, c_part, i),
                    .eq_ids = try ints(a, c_eq, i),
                    .referenced = if (r == .string) try a.dupe(u8, r.string) else null,
                    .offset = if (cell(c_off, i) == .int) cell(c_off, i).int else null,
                    .length = if (cell(c_len, i) == .int) cell(c_len, i).int else null,
                    .rows = intOr(cell(c_count, i), -1),
                    .size = if (cell(c_size, i) == .int) @intCast(@max(0, cell(c_size, i).int)) else null,
                    .lower_path = pathBound(try pairs(a, c_lower, i)),
                    .upper_path = pathBound(try pairs(a, c_upper, i)),
                });
            }
        }
    }

    fn readFile(self: *const Table, recorded: []const u8, what: []const u8) ![]const u8 {
        const p = try self.path(recorded);
        return table.readWhole(self.arena, p) catch |e| {
            if (e == error.OutOfMemory) return e;
            return refuse("{s} could not read its {s} `{s}` ({s})", .{ self.name, what, baseName(p), @errorName(e) });
        };
    }

    /// The deletes a data file's rows take: the deletion vectors and position
    /// delete files that name it and are no older than it, and the equality delete
    /// files newer than it in its partition or in none.
    fn deletesFor(self: *const Table, d: *const DataFile, all: []const DeleteFile, mapping: *const fit.Mapping, leaves: *const std.AutoHashMapUnmanaged(i32, itypes.Leaf)) !?fit.Deletes {
        var mine = std.array_list.Managed(Applied).init(self.arena);
        for (all) |*x| {
            if (!self.applies(x, d)) continue;
            if (x.kind != .equality) {
                try mine.append(.{ .file = x });
                continue;
            }
            const names = try self.arena.alloc([]const u8, x.eq_ids.len);
            for (x.eq_ids, names) |id, *n| {
                const leaf = leaves.get(id) orelse return refuse("{s} has equality delete file `{s}` on field id {d}, which is no column of the table's schema", .{ self.name, baseName(x.path), id });
                if (leaf.path.len != 1) return refuse("{s} has equality delete file `{s}` on a struct's field, which basalt does not apply yet; read without it the table would return rows it deleted", .{ self.name, baseName(x.path) });
                n.* = leaf.path[0];
            }
            if (names.len == 0) return refuse("{s} has equality delete file `{s}` that names no columns", .{ self.name, baseName(x.path) });
            try mine.append(.{ .file = x, .names = names });
        }
        if (mine.items.len == 0) return null;
        const ctx = try self.arena.create(FileDeletes);
        ctx.* = .{ .name = self.name, .file = d.recorded, .path = d.path, .size = d.size, .mapping = mapping, .from = mine.items, .records = d.rows };
        return .{ .ctx = ctx, .load = FileDeletes.load };
    }

    /// Whether delete file `x` may delete rows of data file `d`: a deletion vector or
    /// position delete file naming it (or whose path bounds hold it) no older than
    /// it, an equality delete file newer than it in its partition or in none.
    fn applies(self: *const Table, x: *const DeleteFile, d: *const DataFile) bool {
        switch (x.kind) {
            .equality => {
                if (x.seq <= d.seq) return false;
                return self.unpartitioned(x.spec) or (x.spec == d.spec and std.mem.eql(u8, x.part, d.part));
            },
            .vector, .position => {
                if (x.seq < d.seq) return false;
                if (x.referenced) |r| return std.mem.eql(u8, r, d.recorded);
                if (x.kind == .vector) return false;
                if (x.lower_path) |lo| if (std.mem.order(u8, d.recorded, lo) == .lt) return false;
                if (x.upper_path) |hi| if (std.mem.order(u8, d.recorded, hi) == .gt) return false;
                return true;
            },
        }
    }

    /// The delete files among `all` that may delete rows of data file `d`.
    fn appliedTo(self: *const Table, d: *const DataFile, all: []const DeleteFile) ![]const *const DeleteFile {
        var out = std.array_list.Managed(*const DeleteFile).init(self.arena);
        for (all) |*x| if (self.applies(x, d)) try out.append(x);
        return out.items;
    }

    /// Whether partition spec `id` partitions nothing, so a delete file written
    /// under it applies to the whole table.
    fn unpartitioned(self: *const Table, id: i64) bool {
        if (self.meta.get("partition-specs")) |list| if (list == .array) for (list.array.items) |spec| {
            if (spec != .object or int64(spec.object.get("spec-id")) != id) continue;
            const f = spec.object.get("fields") orelse return true;
            return f != .array or f.array.items.len == 0;
        };
        if (id != 0) return false;
        const old = self.meta.get("partition-spec") orelse return true;
        return old != .array or old.array.items.len == 0;
    }
};

/// Each top-level column's type in Delta's shape where it holds a variant, null
/// where not; empty when no column does (`Layout.variant_types`).
fn variantTypes(arena: std.mem.Allocator, schema_json: std.json.Value) ![]const ?std.json.Value {
    const fs = (if (schema_json == .object) schema_json.object.get("fields") else null) orelse return &.{};
    if (fs != .array) return &.{};
    const out = try arena.alloc(?std.json.Value, fs.array.items.len);
    var any = false;
    for (fs.array.items, out) |f, *o| {
        const t = if (f == .object) f.object.get("type") orelse .null else .null;
        const shape = try itypes.variantShape(arena, t);
        o.* = if (vcol.holds(shape)) shape else null;
        any = any or o.* != null;
    }
    return if (any) out else &.{};
}

/// A table's live data files as a write changes them, beside its `Layout` (the
/// files in the same order): each data file's manifest entry, and the deletion
/// vector that now deletes rows of it, if one does.
pub const Opened = struct { layout: *const Layout, live: []const Live };

/// `deletes` holds every delete file that may delete rows of the data file.
pub const Live = struct { data: *const DataFile, dv: ?*const DeleteFile, deletes: []const *const DeleteFile = &.{} };

/// Table `meta` (named `name`, its files below `root`) at its current snapshot,
/// read with its current schema, as a DELETE or an UPDATE reads it.
/// Puts in `into` every file snapshot `snap` of the table (metadata `meta`, read
/// below `root`) reads, as the metadata records it: its manifest list, every
/// manifest the list names, and the data and delete files live in them.
pub fn reachable(arena: std.mem.Allocator, name: []const u8, root: []const u8, meta: std.json.ObjectMap, snap: std.json.ObjectMap, into: *std.StringHashMapUnmanaged(void)) !void {
    const t = try Table.init(arena, root, name, meta);
    if (str(snap.get("manifest-list"))) |ml| {
        try into.put(arena, ml, {});
        var mem = std.heap.ArenaAllocator.init(platform.gpa);
        defer mem.deinit();
        for (try readAvro(mem.allocator(), try t.readFile(ml, "manifest list"), name, ml)) |b| {
            const c = columnAt(b, "manifest_path");
            for (0..b.len) |i| if (cell(c, i) == .string) try into.put(arena, try arena.dupe(u8, cell(c, i).string), {});
        }
    } else if (snap.get("manifests")) |list| if (list == .array) for (list.array.items) |p| if (p == .string) try into.put(arena, p.string, {});
    const sc = try t.scan(snap);
    for (sc.data) |d| try into.put(arena, d.recorded, {});
    for (sc.deletes) |d| try into.put(arena, d.recorded, {});
}

/// A path the table's metadata records, as basalt reads it below `root`.
pub fn localPath(arena: std.mem.Allocator, name: []const u8, root: []const u8, meta: std.json.ObjectMap, recorded: []const u8) ![]const u8 {
    const t = try Table.init(arena, root, name, meta);
    return t.path(recorded);
}

pub fn openLive(arena: std.mem.Allocator, name: []const u8, root: []const u8, meta: std.json.ObjectMap) !Opened {
    const t = try Table.init(arena, root, name, meta);
    const snap = try t.snapshotAt(.{});
    return t.layoutOf(try t.schemaFor(null), snap);
}

/// The deletion vector among `all` that deletes rows of data file `d`.
fn vectorOf(d: *const DataFile, all: []const DeleteFile) ?*const DeleteFile {
    for (all) |*x| if (x.kind == .vector and x.seq >= d.seq) if (x.referenced) |r| if (std.mem.eql(u8, r, d.recorded)) return x;
    return null;
}

pub const Manifest = struct { path: []const u8, content: i64 = 0, seq: i64 = 0, spec: i64 = 0, first_row_id: ?i64 = null };

const Scan = struct { data: []DataFile, deletes: []const DeleteFile };

const Pair = struct { id: i32, value: Value };

pub const DataFile = struct {
    /// The manifest listing it, as the snapshot's manifest list names it.
    manifest: []const u8,
    /// The path as the metadata records it, which a delete file names it by.
    recorded: []const u8,
    path: []const u8,
    size: ?u64,
    rows: i64,
    seq: i64,
    spec: i64,
    /// Its partition's values, as `partKey` lays them out, and by field name.
    part: []const u8,
    part_vals: []const PartValue,
    nulls: []const Pair,
    lower: []const Pair,
    upper: []const Pair,
    /// A version 3 table's row id of its first row: its own, or inherited from its
    /// manifest's, each file without one taking the ids after the one before it.
    first_row_id: ?i64 = null,
};

pub const DeleteFile = struct {
    /// The manifest listing it, as the snapshot's manifest list names it.
    manifest: []const u8,
    /// The path as the metadata records it, and as basalt reads it.
    recorded: []const u8,
    path: []const u8,
    kind: Kind,
    seq: i64,
    spec: i64,
    part: []const u8,
    eq_ids: []const i32,
    referenced: ?[]const u8,
    offset: ?i64,
    length: ?i64,
    rows: i64,
    size: ?u64 = null,
    lower_path: ?[]const u8,
    upper_path: ?[]const u8,

    pub const Kind = enum { position, vector, equality };
};

/// A delete file as one data file takes it: an equality delete with the table's
/// names of the columns it compares.
const Applied = struct { file: *const DeleteFile, names: []const []const u8 = &.{} };

/// A position delete file's bound on the data file paths it names, when it has one.
fn pathBound(ps: []const Pair) ?[]const u8 {
    for (ps) |p| if (p.id == pos_path_id and p.value == .bytes) return p.value.bytes;
    return null;
}

/// Deletion vector `x` of data file `file` (of table `name`), its framing checked.
pub fn readVector(arena: std.mem.Allocator, name: []const u8, file: []const u8, x: *const DeleteFile) !roaring.Bitmap {
    const fd = FileDeletes{ .name = name, .file = file, .path = "", .size = null, .mapping = undefined, .from = &.{} };
    const off = std.math.cast(u64, x.offset orelse return fd.bad("names no offset of its deletion vector", .{})) orelse return fd.bad("names a negative deletion vector offset", .{});
    const len = std.math.cast(usize, x.length orelse return fd.bad("names no length of its deletion vector", .{})) orelse return fd.bad("names a negative deletion vector length", .{});
    if (len < 12) return fd.bad("names a deletion vector of {d} bytes", .{len});
    const src = try Bytes.openEnd(arena, x.path, null);
    defer src.close();
    if (off + len > src.size()) return fd.bad("names a deletion vector past the end of `{s}`", .{baseName(x.path)});
    const blob = try src.range(arena, off, len);
    const size = std.mem.readInt(u32, blob[0..4], .big);
    if (size + 8 != len) return fd.bad("has a deletion vector whose length field says {d} bytes in a blob of {d}", .{ size, len });
    const data = blob[4..][0..size];
    if (std.mem.readInt(u32, data[0..4], .little) != @import("delta_dv.zig").portable_magic) return fd.bad("has a deletion vector without the portable roaring magic", .{});
    if (std.hash.Crc32.hash(data) != std.mem.readInt(u32, blob[4 + size ..][0..4], .big)) return fd.bad("has a deletion vector that fails its CRC-32 check: it is corrupt", .{});
    return roaring.parse(arena, data[4..]) catch |e| return if (e == error.OutOfMemory) e else fd.bad("has a malformed deletion vector", .{});
}

/// The deletes of one data file, applied as its first row group is read.
const FileDeletes = struct {
    name: []const u8,
    /// The data file as the metadata records it, and as basalt reads it.
    file: []const u8,
    path: []const u8,
    size: ?u64,
    mapping: *const fit.Mapping,
    from: []const Applied,
    /// The rows its manifest records, -1 when it records none.
    records: i64 = -1,

    /// The rows the deletes remove, held as the roaring containers of those rows:
    /// memory follows what the delete files delete, never `rows`, the footer's count,
    /// which no column has proven yet and which only bounds the rows they may name.
    /// A count past what the manifest records is refused first.
    fn load(ctx: *const anyopaque, arena: std.mem.Allocator, rows: u64) anyerror!roaring.Bitmap {
        const self: *const FileDeletes = @ptrCast(@alignCast(ctx));
        if (self.records >= 0 and rows > @as(u64, @intCast(self.records)))
            return refuse("{s} has data file `{s}` whose footer counts {d} rows where its manifest records {d}; basalt does not read the file, as its deletes are placed by row and the footer is corrupt", .{ self.name, baseName(self.file), rows, self.records });
        var out = roaring.Bitmap{};
        var named = std.ArrayList(u64).empty;
        for (self.from) |x| switch (x.file.kind) {
            .vector => out = try roaring.combine(arena, out, try self.vector(arena, x.file, rows), .either),
            .position => try self.positions(arena, x.file, rows, &named),
            .equality => try self.equal(arena, x, rows, &named),
        };
        if (named.items.len == 0) return out;
        return roaring.combine(arena, out, try roaring.ofPositions(arena, named.items), .either);
    }

    /// An equality delete file: every row of the data file, of its first `rows`,
    /// whose values in the file's columns are one of its rows, NULL matching NULL,
    /// added to `named`.
    fn equal(self: *const FileDeletes, arena: std.mem.Allocator, x: Applied, rows: u64, named: *std.ArrayList(u64)) !void {
        var keys = std.StringHashMapUnmanaged(void).empty;
        var buf = std.array_list.Managed(u8).init(arena);
        {
            const r = fit.openMapped(arena, x.file.path, null, self.mapping, x.names) catch |e| {
                if (e == error.OutOfMemory) return e;
                return self.bad("could not read equality delete file `{s}` ({s})", .{ baseName(x.file.path), @errorName(e) });
            };
            defer r.close();
            const at = try indexes(arena, r.schema, x.names);
            while (try r.next(arena)) |b| for (0..b.len) |i| {
                buf.clearRetainingCapacity();
                try rowKey(&buf, b, at, i);
                try keys.put(arena, try arena.dupe(u8, buf.items), {});
            };
        }
        if (keys.count() == 0) return;
        const r = fit.openMapped(arena, self.path, self.size, self.mapping, x.names) catch |e| {
            if (e == error.OutOfMemory) return e;
            return self.bad("could not read the file's own columns to apply equality delete file `{s}` ({s})", .{ baseName(x.file.path), @errorName(e) });
        };
        defer r.close();
        const at = try indexes(arena, r.schema, x.names);
        var row: u64 = 0;
        while (try r.next(arena)) |b| for (0..b.len) |i| {
            defer row += 1;
            buf.clearRetainingCapacity();
            try rowKey(&buf, b, at, i);
            if (row < rows and keys.contains(buf.items)) try named.append(arena, row);
        };
    }

    /// A deletion vector of a file of `rows` rows, refused when it deletes past them.
    fn vector(self: *const FileDeletes, arena: std.mem.Allocator, x: *const DeleteFile, rows: u64) !roaring.Bitmap {
        const bm = try readVector(arena, self.name, self.file, x);
        if (bm.end > rows) return self.bad("has a deletion vector deleting row {d} of a file of {d} rows", .{ bm.end - 1, rows });
        return bm;
    }

    /// A position delete file's rows naming this data file, added to `named`; one
    /// past the file's `rows` is refused.
    fn positions(self: *const FileDeletes, arena: std.mem.Allocator, x: *const DeleteFile, rows: u64, named: *std.ArrayList(u64)) !void {
        const r = pqread.Reader.openProjected(arena, x.path, &.{ "file_path", "pos" }) catch |e| {
            if (e == error.OutOfMemory) return e;
            return self.bad("could not read position delete file `{s}` ({s})", .{ baseName(x.path), @errorName(e) });
        };
        defer r.close();
        const kp = r.schema.indexOf("file_path") orelse return self.bad("has position delete file `{s}` with no `file_path` column", .{baseName(x.path)});
        const kq = r.schema.indexOf("pos") orelse return self.bad("has position delete file `{s}` with no `pos` column", .{baseName(x.path)});
        while (try r.next(arena)) |b| {
            for (0..b.len) |i| {
                const p = b.columns[kp].getValue(i);
                if (p != .string or !std.mem.eql(u8, p.string, self.file)) continue;
                const q = b.columns[kq].getValue(i);
                if (q != .int) continue;
                if (q.int < 0 or q.int >= rows) return self.bad("has position delete file `{s}` deleting row {d} of a file of {d} rows", .{ baseName(x.path), q.int, rows });
                try named.append(arena, @intCast(q.int));
            }
        }
    }

    fn bad(self: *const FileDeletes, comptime what: []const u8, args: anytype) anyerror {
        return refuse("{s} has data file `{s}` whose delete file " ++ what ++ "; basalt does not read the file, as reading it without its deletes would return deleted rows", .{ self.name, baseName(self.file) } ++ args);
    }
};

fn intOr(v: Value, default: i64) i64 {
    return if (v == .int) v.int else default;
}

/// A manifest's list column `col` at row `i`: null when the column is absent, NULL
/// there, or declared as another type, whose storage is no list.
pub fn listAt(col: ?column.Column, i: usize) ?column.Nested.List {
    const c = col orelse return null;
    if (c.ty.kind != .array or c.getValue(i) == .null) return null;
    return switch (c.data.nested.body) {
        .list => |x| x,
        else => null,
    };
}

/// A manifest's struct column `c`'s fields, null when it is declared as another
/// type, whose storage holds none.
pub fn structFields(c: column.Column) ?[]const column.Column {
    if (c.ty.kind != .@"struct") return null;
    return switch (c.data.nested.body) {
        .fields => |fs| fs,
        else => null,
    };
}

/// A manifest's `map<int, T>` (written as a list of key/value records) at row `i`.
/// The spec's stats maps are optional, so one the manifest declares as another
/// type reads as absent: no pruning, never a wrong row.
fn pairs(arena: std.mem.Allocator, col: ?column.Column, i: usize) ![]const Pair {
    const l = listAt(col, i) orelse return &.{};
    const kf = structFields(l.child) orelse return &.{};
    if (kf.len < 2) return &.{};
    const lo: usize = @intCast(l.offsets[i]);
    const hi: usize = @intCast(l.offsets[i + 1]);
    const out = try arena.alloc(Pair, hi - lo);
    var n: usize = 0;
    for (lo..hi) |j| {
        const k = kf[0].getValue(j);
        if (k != .int) continue;
        out[n] = .{ .id = std.math.cast(i32, k.int) orelse continue, .value = try kf[1].getValue(j).own(arena) };
        n += 1;
    }
    return out[0..n];
}

/// Where each of `names` is in a reader's schema, null for a column the file lacks
/// (added to the table after it was written), whose values are all NULL.
fn indexes(arena: std.mem.Allocator, schema: types.Schema, names: []const []const u8) ![]const ?usize {
    const out = try arena.alloc(?usize, names.len);
    for (names, out) |n, *o| o.* = schema.indexOf(n);
    return out;
}

/// Row `i`'s values in the columns `at` gives, as bytes two rows share exactly
/// when their values are equal: a tag per value, then its bytes.
fn rowKey(buf: *std.array_list.Managed(u8), b: Batch, at: []const ?usize, i: usize) !void {
    for (at) |k| try valueKey(buf, if (k) |x| b.columns[x].getValue(i) else .null);
}

pub fn valueKey(buf: *std.array_list.Managed(u8), v: Value) !void {
    try buf.append(@intFromEnum(v));
    switch (v) {
        .null => {},
        .bool => |x| try buf.append(@intFromBool(x)),
        .int => |x| try buf.appendSlice(&std.mem.toBytes(x)),
        .float => |x| try buf.appendSlice(&std.mem.toBytes(if (x == 0) @as(f64, 0) else x)),
        .decimal => |d| {
            try buf.appendSlice(&std.mem.toBytes(d.unscaled));
            try buf.append(d.scale);
        },
        .string, .bytes => |s| {
            try buf.appendSlice(&std.mem.toBytes(@as(u64, s.len)));
            try buf.appendSlice(s);
        },
        .date => |x| try buf.appendSlice(&std.mem.toBytes(x)),
        .time, .timestamp => |x| try buf.appendSlice(&std.mem.toBytes(x)),
        .nested => return error.UnsupportedEqualityDelete,
    }
}

/// A manifest entry's partition (a struct of the spec's fields) at row `i`, laid
/// out as `valueKey` does, so two entries of a spec in one partition match.
fn partKey(arena: std.mem.Allocator, col: ?column.Column, i: usize) ![]const u8 {
    const c = col orelse return "";
    if (c.getValue(i) == .null) return "";
    const kids = structFields(c) orelse return "";
    var buf = std.array_list.Managed(u8).init(arena);
    for (kids) |f| try valueKey(&buf, try f.getValue(i).own(arena));
    return buf.items;
}

pub const PartValue = struct { name: []const u8, value: Value };

/// A manifest entry's partition values at row `i`, by partition field name.
fn partValues(arena: std.mem.Allocator, col: ?column.Column, i: usize) ![]const PartValue {
    const c = col orelse return &.{};
    if (c.getValue(i) == .null) return &.{};
    const kids = structFields(c) orelse return &.{};
    const names = c.ty.fields orelse return &.{};
    const out = try arena.alloc(PartValue, names.len);
    for (names, kids, out) |n, k, *o| o.* = .{ .name = try arena.dupe(u8, n.name), .value = try k.getValue(i).own(arena) };
    return out;
}

/// A manifest's `list<int>` at row `i`, empty when the manifest declares another
/// type: an equality delete file then names no columns, which `deletesFor` refuses.
fn ints(arena: std.mem.Allocator, col: ?column.Column, i: usize) ![]const i32 {
    const l = listAt(col, i) orelse return &.{};
    const lo: usize = @intCast(l.offsets[i]);
    const hi: usize = @intCast(l.offsets[i + 1]);
    const out = try arena.alloc(i32, hi - lo);
    var n: usize = 0;
    for (lo..hi) |j| {
        const v = l.child.getValue(j);
        if (v != .int) continue;
        out[n] = std.math.cast(i32, v.int) orelse continue;
        n += 1;
    }
    return out[0..n];
}

fn readAvro(arena: std.mem.Allocator, bytes: []const u8, name: []const u8, path: []const u8) ![]const Batch {
    var in = std.Io.Reader.fixed(bytes);
    const r = avro.Reader.open(arena, platform.gpa, &in, .{}) catch |e| {
        if (e == error.OutOfMemory) return e;
        const why = @import("../../exec/eval.zig").peekFailure(e) orelse @errorName(e);
        return refuse("{s} has file `{s}` that is no Avro file basalt reads ({s})", .{ name, baseName(path), why });
    };
    defer r.close();
    var out = std.array_list.Managed(Batch).init(arena);
    while (try r.next(arena)) |b| try out.append(b);
    return out.items;
}

/// A data file's column statistics as a Delta `add.stats` text, which a table
/// read prunes files by (`Layout.pruned`): its row count, each column's NULL
/// count, minimum and maximum, a struct's fields nested by name.
fn statsJson(arena: std.mem.Allocator, leaves: *const std.AutoHashMapUnmanaged(i32, itypes.Leaf), d: *const DataFile) !?[]const u8 {
    if (d.rows < 0) return null;
    var mins = Tree{};
    var maxs = Tree{};
    var nulls = Tree{};
    for (d.lower) |p| if (leaves.get(p.id)) |leaf| if (p.value == .bytes) if (itypes.bound(leaf.prim, leaf.ty, p.value.bytes, .lower)) |v|
        if (try dtypes.statText(arena, .{}, v, .min)) |t| try mins.put(arena, leaf.path, t);
    for (d.upper) |p| if (leaves.get(p.id)) |leaf| if (p.value == .bytes) if (itypes.bound(leaf.prim, leaf.ty, p.value.bytes, .upper)) |v|
        if (try dtypes.statText(arena, .{}, v, .max)) |t| try maxs.put(arena, leaf.path, t);
    for (d.nulls) |p| if (leaves.get(p.id)) |leaf| if (p.value == .int)
        try nulls.put(arena, leaf.path, try msgfmt.allocPrint(arena, "{d}", .{p.value.int}));
    var aw = std.Io.Writer.Allocating.init(arena);
    const w = &aw.writer;
    try w.print("{{\"numRecords\":{d},\"minValues\":", .{d.rows});
    try mins.write(w);
    try w.writeAll(",\"maxValues\":");
    try maxs.write(w);
    try w.writeAll(",\"nullCount\":");
    try nulls.write(w);
    try w.writeByte('}');
    return aw.written();
}

/// Statistics nested by column name, a struct's fields under it.
const Tree = struct {
    kids: std.StringArrayHashMapUnmanaged(*Tree) = .empty,
    text: ?[]const u8 = null,

    fn put(self: *Tree, arena: std.mem.Allocator, path: []const []const u8, text: []const u8) !void {
        var t = self;
        for (path) |p| {
            const got = try t.kids.getOrPut(arena, p);
            if (!got.found_existing) {
                got.value_ptr.* = try arena.create(Tree);
                got.value_ptr.*.* = .{};
            }
            t = got.value_ptr.*;
        }
        t.text = text;
    }

    fn write(self: *const Tree, w: *std.Io.Writer) !void {
        try w.writeByte('{');
        for (self.kids.keys(), self.kids.values(), 0..) |k, v, i| {
            if (i > 0) try w.writeByte(',');
            try jsontext.string(w, k);
            try w.writeByte(':');
            if (v.text) |t| try w.writeAll(t) else try v.write(w);
        }
        try w.writeByte('}');
    }
};

fn mainRef(meta: std.json.ObjectMap) ?i64 {
    const refs = meta.get("refs") orelse return null;
    if (refs != .object) return null;
    const main = refs.object.get("main") orelse return null;
    return if (main == .object) int64(main.object.get("snapshot-id")) else null;
}

test "iceberg: metadata file names give their version, others none" {
    try testing.expectEqual(@as(?u64, 12), metadataNumber("v12.metadata.json"));
    try testing.expectEqual(@as(?u64, 3), metadataNumber("00003-5c0e2f1a-3b4e-4d6f-9a1b-2c3d4e5f6a7b.metadata.json"));
    try testing.expectEqual(@as(?u64, 4), metadataNumber("v4.metadata.json.gz"));
    try testing.expectEqual(@as(?u64, 5), metadataNumber("00005-x.gz.metadata.json"));
    try testing.expect(metadataNumber("version-hint.text") == null);
    try testing.expect(metadataNumber("snap-1-1-x.avro") == null);
    try testing.expect(metadataNumber("vx.metadata.json") == null);
    try testing.expect(isMetadataPath("s3://b/t/metadata/00003-x.metadata.json"));
    try testing.expect(isMetadataPath("t/metadata/v2.metadata.json"));
    try testing.expect(!isMetadataPath("metadata/v2.metadata.json"));
    try testing.expect(!isMetadataPath("t/v2.metadata.json"));
    try testing.expect(!isMetadataPath("t/metadata/orders.json"));
}

test "iceberg: a data file's deletes are never sized by a footer counting more rows than its manifest records" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const fd = FileDeletes{ .name = "t", .file = "f.parquet", .path = "", .size = null, .mapping = undefined, .from = &.{}, .records = 60 };
    try testing.expectEqual(0, (try FileDeletes.load(&fd, ar.allocator(), 60)).cardinality);
    try testing.expectError(error.LakeTableRefused, FileDeletes.load(&fd, ar.allocator(), 1 << 47));
    try testing.expectEqualStrings("t has data file `f.parquet` whose footer counts 140737488355328 rows where its manifest records 60; basalt does not read the file, as its deletes are placed by row and the footer is corrupt", @import("../../exec/eval.zig").takeFailure(error.LakeTableRefused).?);
}

test "iceberg: a data file's deletes take memory by the rows they delete, not by a footer's count no column has proven" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const Puffin = struct {
        fn blob(arena: std.mem.Allocator, rows: []const u64) ![]const u8 {
            var b = std.array_list.Managed(u8).init(arena);
            const bitmap = try roaring.serialize(arena, rows);
            try b.appendSlice(&std.mem.toBytes(std.mem.nativeToBig(u32, @intCast(4 + bitmap.len))));
            try b.appendSlice(&std.mem.toBytes(std.mem.nativeToLittle(u32, @import("delta_dv.zig").portable_magic)));
            try b.appendSlice(bitmap);
            try b.appendSlice(&std.mem.toBytes(std.mem.nativeToBig(u32, std.hash.Crc32.hash(b.items[4..]))));
            return b.items;
        }
    };
    const one = try Puffin.blob(a, &.{ 1, 5, 70_000 });
    const two = try Puffin.blob(a, &.{ 5, 9 });
    try tmp.dir.writeFile(.{ .sub_path = "d.puffin", .data = try std.mem.concat(a, u8, &.{ one, two }) });
    const path = try std.fs.path.join(a, &.{ dir, "d.puffin" });
    const dv = DeleteFile{ .manifest = "", .recorded = path, .path = path, .kind = .vector, .seq = 1, .spec = 0, .part = "", .eq_ids = &.{}, .referenced = null, .offset = 0, .length = @intCast(one.len), .rows = 3, .lower_path = null, .upper_path = null };
    var dv2 = dv;
    dv2.offset = @intCast(one.len);
    dv2.length = @intCast(two.len);
    const lone = FileDeletes{ .name = "t", .file = "f.parquet", .path = "", .size = null, .mapping = undefined, .from = &.{.{ .file = &dv }} };
    try testing.expectEqualSlices(u64, &.{ 1, 5, 70_000 }, try roaring.rowsIn(a, try FileDeletes.load(&lone, a, 1 << 46)));
    const pair = FileDeletes{ .name = "t", .file = "f.parquet", .path = "", .size = null, .mapping = undefined, .from = &.{ .{ .file = &dv }, .{ .file = &dv2 } } };
    try testing.expectEqualSlices(u64, &.{ 1, 5, 9, 70_000 }, try roaring.rowsIn(a, try FileDeletes.load(&pair, a, 1 << 46)));
    try testing.expectError(error.LakeTableRefused, FileDeletes.load(&pair, a, 70_000));
    try testing.expect(std.mem.indexOf(u8, @import("../../exec/eval.zig").takeFailure(error.LakeTableRefused).?, "deleting row 70000 of a file of 70000 rows") != null);
}

test "iceberg: a gzipped metadata file whose size trailer claims more than DEFLATE expands to is refused by name before it is allocated" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const gz = try ar.allocator().dupe(u8, try @import("../compress/codecs.zig").compress(ar.allocator(), .gzip, "{}"));
    std.mem.writeInt(u32, gz[gz.len - 4 ..][0..4], std.math.maxInt(u32), .little);
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "v1.metadata.json.gz", .data = gz });
    const path = try tmp.dir.realpathAlloc(ar.allocator(), "v1.metadata.json.gz");
    const mem = try testing.allocator.alloc(u8, 1 << 20);
    defer testing.allocator.free(mem);
    var fba = std.heap.FixedBufferAllocator.init(mem);
    try testing.expectError(error.LakeTableRefused, parseMetadata(fba.allocator(), path, "t"));
    try testing.expectEqualStrings("t has metadata file `v1.metadata.json.gz` that is no gzip basalt reads (WrongSize)", @import("../../exec/eval.zig").takeFailure(error.LakeTableRefused).?);
}

test "iceberg: a manifest declaring its stats or equality ids as another type reads them as absent, never as the wrong storage" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema =
        \\{"type":"record","name":"manifest_entry","fields":[{"name":"data_file","type":{"type":"record","name":"r2","fields":[
        \\{"name":"null_value_counts","type":"long"},
        \\{"name":"lower_bounds","type":{"type":"array","items":"long"}},
        \\{"name":"upper_bounds","type":{"type":"array","items":{"type":"record","name":"k_v","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}},
        \\{"name":"equality_ids","type":"long"}]}}]}
    ;
    const bytes = try @import("../avro/testing_util.zig").file(a, schema, .null, &.{.{ .count = 1, .bytes = "\x02\x02\x0a\x00\x02\x0e\x02z\x00\x06" }});
    const b = (try readAvro(a, bytes, "t", "m.avro"))[0];
    try testing.expectEqual(0, (try pairs(a, columnAt(b, "data_file.null_value_counts"), 0)).len);
    try testing.expectEqual(0, (try pairs(a, columnAt(b, "data_file.lower_bounds"), 0)).len);
    try testing.expectEqual(0, (try ints(a, columnAt(b, "data_file.equality_ids"), 0)).len);
    const up = try pairs(a, columnAt(b, "data_file.upper_bounds"), 0);
    try testing.expectEqual(1, up.len);
    try testing.expectEqual(7, up[0].id);
    try testing.expectEqualStrings("z", up[0].value.bytes);
}

const fuzz_fixtures = @import("../testdata/fixtures.zig").iceberg_tables;

/// The fixture tables a fuzz input is laid into: a v2 table with position deletes
/// and a v3 table with a deletion vector, each with its snapshots' ids.
const fuzz_tables = [_]struct { prefix: []const u8, snapshots: []const i64 }{
    .{ .prefix = "v2_posdel/", .snapshots = &.{ 1642643872149713990, 2212176763691051630, 6761234035006542298 } },
    .{ .prefix = "v3_dv/", .snapshots = &.{ 5200954244620393536, 7298978199811784599 } },
};

/// Fixture table `t` written to `dir` with the file at `swap` (a path below the
/// table) replaced by `bytes`; the metadata path to read it by.
fn fuzzTable(a: std.mem.Allocator, dir: std.fs.Dir, t: usize, swap: []const u8, bytes: []const u8) ![]const u8 {
    const prefix = fuzz_tables[t].prefix;
    try dir.makePath("metadata");
    try dir.makePath("data");
    for (fuzz_fixtures) |f| if (std.mem.startsWith(u8, f[0], prefix)) {
        const rel = f[0][prefix.len..];
        if (std.mem.eql(u8, rel, swap)) continue;
        if (std.mem.endsWith(u8, rel, ".metadata.json") and std.mem.startsWith(u8, swap, "metadata/v")) continue;
        try dir.writeFile(.{ .sub_path = rel, .data = f[1] });
    };
    try dir.writeFile(.{ .sub_path = swap, .data = bytes });
    const real = try dir.realpathAlloc(a, ".");
    return std.mem.concat(a, u8, &.{ real, "/", if (std.mem.startsWith(u8, swap, "metadata/v")) swap else latestOf(t) });
}

fn latestOf(t: usize) []const u8 {
    return if (t == 0) "metadata/v4.metadata.json" else "metadata/v3.metadata.json";
}

/// The table at `path` resolved as a read meets it, as `mode` picks: current, at its
/// first or last snapshot by id, or by a time.
fn fuzzResolve(a: std.mem.Allocator, t: usize, path: []const u8, mode: u8) void {
    const snaps = fuzz_tables[t].snapshots;
    const at: table.At = switch (mode & 3) {
        0 => .{},
        1 => .{ .snapshot_id = snaps[0] },
        2 => .{ .snapshot_id = snaps[snaps.len - 1] },
        else => .{ .timestamp_us = 1_796_916_276_934_000 },
    };
    _ = resolve(a, path, at, null) catch {};
}

/// Arbitrary text as a table's newest metadata file, the table's manifests beside it.
fn fuzzIcebergMetadata(_: void, input: []const u8) anyerror!void {
    const t: usize = if (input.len > 0) input[0] & 1 else 0;
    const body = if (input.len > 0) input[1..] else input;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    fuzzResolve(a, t, try fuzzTable(a, tmp.dir, t, "metadata/v9.metadata.json", body), if (input.len > 0) input[0] >> 1 else 0);
}

const fuzzIcebergMetadata_corpus = blk: {
    @setEvalBranchQuota(100_000);
    var out: []const []const u8 = &.{};
    for (fuzz_fixtures) |f| for (fuzz_tables, 0..) |tb, i| {
        if (std.mem.startsWith(u8, f[0], tb.prefix) and std.mem.endsWith(u8, f[0], ".metadata.json"))
            out = out ++ &[_][]const u8{&[_]u8{i} ++ f[1]};
    };
    break :blk out[0..].*;
};

const fuzzIceberg_dict = [_][]const u8{ "{", "}", "[", "]", "\"", ":", ",", "null", "-1", "0", "2147483647", "9223372036854775807", "\"snapshot-id\"", "\"current-snapshot-id\"", "\"schema-id\"", "\"current-schema-id\"", "\"fields\"", "\"type\"", "\"struct\"", "\"list\"", "\"map\"", "\"element\"", "\"decimal(9,2)\"", "\"fixed[4]\"", "\"timestamp_ns\"", "\"variant\"", "\"id\"", "\"location\"", "\"manifest-list\"", "\"partition-specs\"", "\"transform\"", "\"bucket[16]\"", "\"truncate[3]\"", "\"day\"", "\"snapshot-log\"", "\"timestamp-ms\"", "\"format-version\"", "3", "file:/", "/", ".." };

test "fuzz: iceberg metadata survives arbitrary text" {
    try std.testing.fuzz({}, fuzzIcebergMetadata, .{ .corpus = &fuzzIcebergMetadata_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzIcebergMetadata, &fuzzIcebergMetadata_corpus);
    try @import("../../testing/fuzzutil.zig").poundText(fuzzIcebergMetadata, &fuzzIcebergMetadata_corpus, &fuzzIceberg_dict);
}

/// One Avro file of a fixture table: its path below the table, its schema, and its
/// records' bytes as one block of `count`, inflated from the file's blocks.
const FuzzAvro = struct { table: usize, rel: []const u8, schema: []const u8 };

var fuzz_avros: []const FuzzAvro = &.{};

fn fuzzLong(in: *std.Io.Reader) !i64 {
    const varint = @import("../../base/varint.zig");
    return varint.unzigzag((try varint.take(in)) orelse return error.EndOfStream);
}

/// The fixture tables' manifest lists and manifests, each split into its schema and
/// a seed input: its index, its record count and its records inflated.
fn fuzzAvroSeeds(a: std.mem.Allocator, seeds: *std.array_list.Managed([]const u8)) ![]const FuzzAvro {
    var out = std.array_list.Managed(FuzzAvro).init(a);
    for (fuzz_fixtures) |f| for (fuzz_tables, 0..) |tb, ti| {
        if (!std.mem.startsWith(u8, f[0], tb.prefix) or !std.mem.endsWith(u8, f[0], ".avro")) continue;
        var in = std.Io.Reader.fixed(f[1]);
        const head = try avro.readHeader(a, &in);
        var records = std.array_list.Managed(u8).init(a);
        var count: usize = 0;
        while (in.seek < f[1].len) {
            count += @intCast(try fuzzLong(&in));
            const block = try in.take(@intCast(try fuzzLong(&in)));
            var raw = std.Io.Reader.fixed(block);
            var inf = inflate.Inflate.init(&raw, .raw, try a.alloc(u8, inflate.buffer_len));
            try records.appendSlice(try inf.reader.allocRemaining(a, .unlimited));
            _ = try in.take(16);
        }
        try seeds.append(try std.mem.concat(a, u8, &.{ &.{ @intCast(out.items.len), @intCast(count) }, records.items }));
        try out.append(.{ .table = ti, .rel = f[0][tb.prefix.len..], .schema = head.schema_text });
    };
    return out.items;
}

/// Arbitrary records as one manifest list or manifest of a table, under that file's
/// own schema: the input's first byte picks the file, its second the record count.
fn fuzzIcebergManifest(_: void, input: []const u8) anyerror!void {
    if (input.len < 2 or fuzz_avros.len == 0) return;
    const f = fuzz_avros[(input[0] & 31) % fuzz_avros.len];
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const bytes = try @import("../avro/testing_util.zig").file(a, f.schema, .null, &.{.{ .count = input[1], .bytes = input[2..] }});
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    fuzzResolve(a, f.table, try fuzzTable(a, tmp.dir, f.table, f.rel, bytes), input[0] >> 5);
}

test "fuzz: iceberg manifest lists and manifests survive arbitrary records" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    var seeds = std.array_list.Managed([]const u8).init(ar.allocator());
    fuzz_avros = try fuzzAvroSeeds(ar.allocator(), &seeds);
    defer fuzz_avros = &.{};
    try std.testing.fuzz({}, fuzzIcebergManifest, .{ .corpus = seeds.items });
    try @import("../../testing/fuzzutil.zig").pound(fuzzIcebergManifest, seeds.items);
}
