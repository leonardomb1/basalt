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
//! Delta's, `delete_vector`) or a position delete file (v2: Parquet rows of a data
//! file's path and a row's position) that is no older than the data file. Equality
//! delete files are refused, naming the table, until basalt applies them.
//!
//! Paths in an Iceberg table's metadata are absolute. A table read from elsewhere
//! than the place it was written (copied, downloaded, or mounted under another
//! path) finds its files under the folder read: every path below the location the
//! metadata records is taken below the folder instead.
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
const folder = @import("../../store/folder.zig");
const itypes = @import("iceberg_types.zig");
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
    const meta_path = try latestMetadata(arena, root, listed, name);
    const meta = try parseMetadata(arena, meta_path, name);
    const t = try Table.init(arena, root, name, meta);
    const snap = try t.snapshotAt(at);
    const schema_json = try t.schemaFor(if (at.pinned()) snap else null);
    const layout = try t.layoutOf(schema_json, snap);
    const r = try arena.create(table.Resolved);
    const label = if (snap) |s| try msgfmt.allocPrint(arena, "snapshot {d}, {d} file{s}", .{ int64(s.get("snapshot-id")) orelse 0, layout.files.len, if (layout.files.len == 1) "" else "s" }) else "no snapshot, 0 files";
    r.* = .{ .kind = .iceberg, .root = root, .label = label, .layout = layout };
    return r;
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
    if (text.len >= 18 and text[0] == 0x1f and text[1] == 0x8b) text = try gunzip(arena, text);
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, text, .{}) catch
        return refuse("{s} has metadata file `{s}` that is not JSON", .{ name, baseName(path) });
    if (v != .object) return refuse("{s} has metadata file `{s}` that is not a JSON object", .{ name, baseName(path) });
    return v.object;
}

fn gunzip(arena: std.mem.Allocator, comp: []const u8) ![]const u8 {
    const n = std.mem.readInt(u32, comp[comp.len - 4 ..][0..4], .little);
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
        const m = try table.mapPath(self.arena, self.root, p);
        if (self.location.len > 0 and std.mem.startsWith(u8, m, self.location))
            return std.mem.concat(self.arena, u8, &.{ self.root, m[self.location.len..] });
        return m;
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

    fn layoutOf(self: *const Table, schema_json: std.json.Value, snap: ?std.json.ObjectMap) !*const Layout {
        const a = self.arena;
        const tfields = try itypes.fields(a, self.name, "", schema_json, 0);
        const fields = try a.alloc(types.Schema.Field, tfields.len);
        for (fields, tfields) |*f, t| f.* = .{ .name = t.name, .ty = t.ty };
        const mapping = try a.create(fit.Mapping);
        mapping.* = try fit.Mapping.init(a, .id, try itypes.nodes(a, self.name, schema_json, 0));
        var leaves: std.AutoHashMapUnmanaged(i32, itypes.Leaf) = .empty;
        try itypes.leaves(a, schema_json, &.{}, &leaves);
        var files = std.array_list.Managed(Layout.File).init(a);
        if (snap) |s| {
            const live = try self.scan(s);
            for (live.data) |*d| try files.append(.{
                .path = d.path,
                .size = d.size,
                .stats = try statsJson(a, &leaves, d),
                .deletes = try self.deletesFor(d, live.deletes),
            });
        }
        std.mem.sortUnstable(Layout.File, files.items, {}, struct {
            fn lt(_: void, x: Layout.File, y: Layout.File) bool {
                return std.mem.lessThan(u8, x.path, y.path);
            }
        }.lt);
        const out = try a.create(Layout);
        out.* = .{ .name = self.name, .root = self.root, .schema = .{ .fields = fields }, .files = files.items, .mapping = mapping };
        return out;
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
                for (0..b.len) |i| {
                    const p = cell(c_path, i);
                    if (p != .string) return refuse("{s} has manifest list `{s}` with a manifest of no path", .{ self.name, baseName(ml) });
                    const m = Manifest{
                        .path = try self.arena.dupe(u8, p.string),
                        .content = intOr(cell(c_content, i), 0),
                        .seq = intOr(cell(c_seq, i), 0),
                        .spec = intOr(cell(c_spec, i), 0),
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
                    try data.append(.{
                        .recorded = recorded,
                        .path = try self.path(recorded),
                        .size = if (cell(c_size, i) == .int) @intCast(@max(0, cell(c_size, i).int)) else null,
                        .rows = intOr(cell(c_count, i), -1),
                        .seq = seq,
                        .nulls = try pairs(a, c_nulls, i),
                        .lower = try pairs(a, c_lower, i),
                        .upper = try pairs(a, c_upper, i),
                    });
                    continue;
                }
                if (content == 2)
                    return refuse("{s} has equality delete file `{s}`, which basalt does not apply yet; read without it the table would return rows it deleted", .{ self.name, baseName(recorded) });
                const r = cell(c_ref, i);
                try dels.append(.{
                    .path = try self.path(recorded),
                    .puffin = std.ascii.eqlIgnoreCase(format, "PUFFIN"),
                    .seq = seq,
                    .referenced = if (r == .string) try a.dupe(u8, r.string) else null,
                    .offset = if (cell(c_off, i) == .int) cell(c_off, i).int else null,
                    .length = if (cell(c_len, i) == .int) cell(c_len, i).int else null,
                    .rows = intOr(cell(c_count, i), -1),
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
    /// delete files that name it and are no older than it.
    fn deletesFor(self: *const Table, d: *const DataFile, all: []const DeleteFile) !?fit.Deletes {
        var mine = std.array_list.Managed(*const DeleteFile).init(self.arena);
        for (all) |*x| {
            if (x.seq < d.seq) continue;
            if (x.referenced) |r| {
                if (!std.mem.eql(u8, r, d.recorded)) continue;
            } else {
                if (x.puffin) continue;
                if (x.lower_path) |lo| if (std.mem.order(u8, d.recorded, lo) == .lt) continue;
                if (x.upper_path) |hi| if (std.mem.order(u8, d.recorded, hi) == .gt) continue;
            }
            try mine.append(x);
        }
        if (mine.items.len == 0) return null;
        const ctx = try self.arena.create(FileDeletes);
        ctx.* = .{ .name = self.name, .file = d.recorded, .from = mine.items };
        return .{ .ctx = ctx, .load = FileDeletes.load };
    }
};

const Manifest = struct { path: []const u8, content: i64 = 0, seq: i64 = 0, spec: i64 = 0 };

const Scan = struct { data: []DataFile, deletes: []const DeleteFile };

const Pair = struct { id: i32, value: Value };

const DataFile = struct {
    /// The path as the metadata records it, which a delete file names it by.
    recorded: []const u8,
    path: []const u8,
    size: ?u64,
    rows: i64,
    seq: i64,
    nulls: []const Pair,
    lower: []const Pair,
    upper: []const Pair,
};

const DeleteFile = struct {
    path: []const u8,
    puffin: bool,
    seq: i64,
    referenced: ?[]const u8,
    offset: ?i64,
    length: ?i64,
    rows: i64,
    lower_path: ?[]const u8,
    upper_path: ?[]const u8,
};

/// A position delete file's bound on the data file paths it names, when it has one.
fn pathBound(ps: []const Pair) ?[]const u8 {
    for (ps) |p| if (p.id == pos_path_id and p.value == .bytes) return p.value.bytes;
    return null;
}

/// The deletes of one data file, applied as its first row group is read.
const FileDeletes = struct {
    name: []const u8,
    file: []const u8,
    from: []const *const DeleteFile,

    fn load(ctx: *const anyopaque, arena: std.mem.Allocator, rows: u64) anyerror!roaring.Bitmap {
        const self: *const FileDeletes = @ptrCast(@alignCast(ctx));
        const n = std.math.cast(usize, rows) orelse return error.OutOfMemory;
        const gone = try arena.alloc(bool, n);
        @memset(gone, false);
        for (self.from) |x| {
            if (x.puffin) try self.vector(arena, x, gone) else try self.positions(arena, x, gone);
        }
        return roaring.ofRows(arena, gone);
    }

    /// A deletion vector: a Puffin blob framed as Delta's (a big-endian length,
    /// the portable roaring magic and bitmap, a big-endian CRC-32 of both).
    fn vector(self: *const FileDeletes, arena: std.mem.Allocator, x: *const DeleteFile, gone: []bool) !void {
        const off = std.math.cast(u64, x.offset orelse return self.bad("names no offset of its deletion vector", .{})) orelse return self.bad("names a negative deletion vector offset", .{});
        const len = std.math.cast(usize, x.length orelse return self.bad("names no length of its deletion vector", .{})) orelse return self.bad("names a negative deletion vector length", .{});
        if (len < 12) return self.bad("names a deletion vector of {d} bytes", .{len});
        const src = try Bytes.open(arena, x.path);
        defer src.close();
        if (off + len > src.size()) return self.bad("names a deletion vector past the end of `{s}`", .{baseName(x.path)});
        const blob = try src.range(arena, off, len);
        const size = std.mem.readInt(u32, blob[0..4], .big);
        if (size + 8 != len) return self.bad("has a deletion vector whose length field says {d} bytes in a blob of {d}", .{ size, len });
        const data = blob[4..][0..size];
        if (std.mem.readInt(u32, data[0..4], .little) != @import("delta_dv.zig").portable_magic) return self.bad("has a deletion vector without the portable roaring magic", .{});
        if (std.hash.Crc32.hash(data) != std.mem.readInt(u32, blob[4 + size ..][0..4], .big)) return self.bad("has a deletion vector that fails its CRC-32 check: it is corrupt", .{});
        const bm = roaring.parse(arena, data[4..]) catch |e| return if (e == error.OutOfMemory) e else self.bad("has a malformed deletion vector", .{});
        if (bm.end > gone.len) return self.bad("has a deletion vector deleting row {d} of a file of {d} rows", .{ bm.end - 1, gone.len });
        for (try roaring.rowsIn(arena, bm)) |r| gone[@intCast(r)] = true;
    }

    /// A position delete file's rows naming this data file.
    fn positions(self: *const FileDeletes, arena: std.mem.Allocator, x: *const DeleteFile, gone: []bool) !void {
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
                if (q.int < 0 or q.int >= gone.len) return self.bad("has position delete file `{s}` deleting row {d} of a file of {d} rows", .{ baseName(x.path), q.int, gone.len });
                gone[@intCast(q.int)] = true;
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

/// A manifest's `map<int, T>` (written as a list of key/value records) at row `i`.
fn pairs(arena: std.mem.Allocator, col: ?column.Column, i: usize) ![]const Pair {
    const c = col orelse return &.{};
    if (c.getValue(i) == .null) return &.{};
    const nd = c.data.nested;
    const l = switch (nd.body) {
        .list => |x| x,
        else => return &.{},
    };
    const kv = l.child;
    const kf = switch (kv.data.nested.body) {
        .fields => |fs| fs,
        else => return &.{},
    };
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
}
