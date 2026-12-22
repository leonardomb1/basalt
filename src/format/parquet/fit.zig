//! A table whose own schema governs its Parquet files, as a Delta table's does: the
//! files are the table's live ones, each read by column name and fitted to the
//! table. A column a file lacks reads as null (a column added since it was written),
//! a partition column is the file's constant from the table's log and wins over any
//! copy in the file, and a column whose kind differs from the table's is refused
//! naming the file. A decimal differing in precision alone is relabelled.
//! A pushed bound skips a whole file without opening it when the file's partition
//! constant fails it, or when the file's statistics from the table's log (`stats`,
//! Delta's `add.stats`) prove no row passes it: the column (or a struct's field)
//! all NULL there, or its minimum or maximum past the bound's value.
//!
//! A table may name its files' columns otherwise than itself (`Mapping`, Delta's
//! column mapping): by a physical name or a Parquet field id. A file's footer is
//! then renamed to the table's names before anything reads it, so projection,
//! nested names and row-group statistics all see the table's; a column the table
//! does not map (dropped, or an old column whose name a new one took) is renamed
//! to a name no column has, so it is never read. A file may also have rows the
//! table deletes (`Deletes`), which its reader skips.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Bound = @import("stats.zig").Bound;
const Bytes = @import("../bytes.zig").Bytes;
const Reader = @import("read.zig").Reader;
const SchemaElement = @import("footer.zig").SchemaElement;
const Value = @import("../../exec/value.zig").Value;
const cmp = @import("stats.zig").cmp;
const column = @import("../../exec/column.zig");
const eval = @import("../../exec/eval.zig");
const cast = @import("../../exec/eval/cast.zig");
const parseFooterOf = @import("folder.zig").parseFooterOf;
const roaring = @import("../lake/roaring.zig");
const dtypes = @import("../lake/delta_types.zig");
const vcol = @import("../lake/variant_col.zig");
const types = @import("../../lang/types.zig");
const testing = std.testing;

pub const Error = error{ LakeFileMismatch, LakeEmptySchema };

pub const change_type_name = "_change_type";

pub const Layout = struct {
    /// How messages name the table: "Delta table `s3://b/t/`".
    name: []const u8,
    root: []const u8,
    schema: types.Schema,
    /// The schema indices of the partition columns, each file's `parts` aligned to it.
    part_fields: []const usize = &.{},
    files: []const File,
    mapping: ?*const Mapping = null,
    rows: ?Rows = null,
    variant_types: []const ?std.json.Value = &.{},
    raw_variants: bool = false,
    change_type: ?usize = null,
    pos_field: ?usize = null,

    pub const Rows = struct { id: usize, version: usize, mat_id: []const u8, mat_version: []const u8 };

    pub const File = struct {
        path: []const u8,
        size: ?u64 = null,
        parts: []const Value = &.{},
        deletes: ?Deletes = null,
        stats: ?[]const u8 = null,
        row_base: ?i64 = null,
        row_version: ?i64 = null,
        change_type: ?[]const u8 = null,
    };

    pub fn paths(self: *const Layout, arena: std.mem.Allocator) ![]const []const u8 {
        const out = try arena.alloc([]const u8, self.files.len);
        for (out, self.files) |*o, f| o.* = f.path;
        return out;
    }

    fn partOf(self: *const Layout, field: usize) ?usize {
        return std.mem.indexOfScalar(usize, self.part_fields, field);
    }

    /// The table's columns a read keeps, in table order. A projection naming none
    /// (COUNT(*)) keeps one so batches carry a row count: a partition column when
    /// there is one, as it costs no read.
    pub fn view(self: *const Layout, arena: std.mem.Allocator, want: ?[]const []const u8) !*const View {
        var idx = std.array_list.Managed(usize).init(arena);
        for (self.schema.fields, 0..) |f, i| {
            const keep = if (want) |w| @import("../../exec/driver.zig").wantsColumn(w, f.name) else true;
            if (keep) try idx.append(i);
        }
        if (idx.items.len == 0) {
            if (self.schema.fields.len == 0) return Error.LakeEmptySchema;
            try idx.append(if (self.part_fields.len > 0) self.part_fields[0] else 0);
        }
        const fields = try arena.alloc(types.Schema.Field, idx.items.len);
        for (fields, idx.items) |*f, i| f.* = self.schema.fields[i];
        const v = try arena.create(View);
        v.* = .{ .schema = .{ .fields = fields }, .fields = idx.items, .want = want };
        return v;
    }

    /// Whether a file's partition constants or its statistics rule out every row a
    /// bound keeps; a null constant fails every comparison.
    pub fn pruned(self: *const Layout, i: usize, bounds: []const Bound) bool {
        const file = self.files[i];
        var mem = std.heap.ArenaAllocator.init(platform.gpa);
        defer mem.deinit();
        var stats: ?std.json.ObjectMap = null;
        for (bounds) |b| {
            const part = if (self.schema.indexOf(b.column)) |fi| self.partOf(fi) else null;
            const p = part orelse {
                const text = file.stats orelse continue;
                if (stats == null) stats = dtypes.parseStats(mem.allocator(), text) orelse return false;
                const at = (self.statPath(mem.allocator(), b.column) catch null) orelse continue;
                if (dtypes.excludes(mem.allocator(), stats.?, at.keys, at.ty, b) catch false) return true;
                continue;
            };
            if (p >= file.parts.len) continue;
            const c = file.parts[p];
            if (c == .null) return true;
            if (b.op == .in) {
                for (b.values) |v| {
                    if ((cmp(c, v) orelse .eq) == .eq) break;
                } else return true;
                continue;
            }
            const o = cmp(c, b.value) orelse continue;
            const keeps = switch (b.op) {
                .lt => o == .lt,
                .le => o != .gt,
                .gt => o == .gt,
                .ge => o != .lt,
                .eq => o == .eq,
                .in => unreachable,
            };
            if (!keeps) return true;
        }
        return false;
    }

    /// Which hidden row-tracking output schema field `fi` is, if either.
    fn rowField(self: *const Layout, fi: usize) ?enum { id, version } {
        const rf = self.rows orelse return null;
        if (fi == rf.id) return .id;
        if (fi == rf.version) return .version;
        return null;
    }

    /// A column the table's schema does not name (a materialized row-tracking
    /// column) as the reader names it: under column mapping, renamed out of reach
    /// of the table's names (`Mapping.rename`).
    fn fileColumn(self: *const Layout, arena: std.mem.Allocator, name: []const u8) ![]const u8 {
        if (self.mapping == null) return name;
        return std.mem.concat(arena, u8, &.{ "\x00", name });
    }

    /// Column `name` (a top-level column, or a struct's field as `s.city`) as a
    /// file's statistics key it, by physical names under column mapping, with its
    /// type; null for a list, map or struct, or a path through a list or map.
    fn statPath(self: *const Layout, arena: std.mem.Allocator, name: []const u8) !?struct { keys: []const []const u8, ty: types.Type } {
        var parts = std.array_list.Managed([]const u8).init(arena);
        if (self.schema.indexOf(name) != null) try parts.append(name) else {
            var it = std.mem.splitScalar(u8, name, '.');
            while (it.next()) |x| try parts.append(x);
        }
        const top = self.schema.indexOf(parts.items[0]) orelse return null;
        var ty = self.schema.fields[top].ty;
        for (parts.items[1..]) |x| {
            if (ty.kind != .@"struct") return null;
            ty = for (ty.fields orelse return null) |f| {
                if (std.mem.eql(u8, f.name, x)) break f.ty;
            } else return null;
        }
        if (ty.isNested()) return null;
        const m = self.mapping orelse return .{ .keys = parts.items, .ty = ty };
        const keys = try arena.alloc([]const u8, parts.items.len);
        var nodes = m.fields;
        for (parts.items, keys) |x, *k| {
            const n = for (nodes) |*n| {
                if (n.name != null and std.mem.eql(u8, n.name.?, x)) break n;
            } else return null;
            if (n.physical.len == 0) return null;
            k.* = n.physical;
            nodes = n.children;
        }
        return .{ .keys = keys, .ty = ty };
    }

    /// File `i` opened for `v`, its batches fitted to it; null when `bounds` prune it.
    pub fn open(self: *const Layout, arena: std.mem.Allocator, v: *const View, i: usize, bounds: []const Bound) !?*Reader {
        if (self.pruned(i, bounds)) return null;
        const file = self.files[i];
        var names = std.array_list.Managed([]const u8).init(arena);
        var wants_rows = false;
        for (v.fields) |fi| if (self.partOf(fi) == null) {
            if (self.change_type == fi) {
                if (file.change_type == null) try names.append(try self.fileColumn(arena, change_type_name));
                continue;
            }
            if (self.pos_field == fi) continue;
            if (self.rowField(fi) != null) {
                wants_rows = true;
                continue;
            }
            const name = self.schema.fields[fi].name;
            const w = v.want orelse {
                try names.append(name);
                continue;
            };
            var whole = true;
            for (w) |n| {
                if (std.mem.eql(u8, n, name)) break;
                if (std.mem.startsWith(u8, n, name) and n.len > name.len and n[name.len] == '.') {
                    try names.append(n);
                    whole = false;
                }
            } else if (!whole) continue;
            try names.append(name);
        };
        if (wants_rows) {
            const rf = self.rows.?;
            for ([_][]const u8{ rf.mat_id, rf.mat_version }) |m| if (m.len > 0) try names.append(try self.fileColumn(arena, m));
        }
        var tree: ?*const vcol.SNode = null;
        const r = self.openFile(arena, file, names.items, &tree) catch |e| {
            if (e == error.OutOfMemory) return e;
            const why = eval.peekFailure(e) orelse @errorName(e);
            return eval.explain(e, msgfmt.allocPrint(arena, "{s} could not read its file `{s}` ({s})", .{ self.name, below(file.path, self.root), why }) catch self.name);
        };
        errdefer r.close();
        r.deletes = file.deletes;
        const outs = try arena.alloc(Fit.Out, v.fields.len);
        for (outs, v.fields) |*o, fi| {
            const want = self.schema.fields[fi];
            if (self.rowField(fi)) |which| {
                const rf = self.rows.?;
                const mat_name = if (which == .id) rf.mat_id else rf.mat_version;
                const m = if (mat_name.len > 0) r.schema.indexOf(try self.fileColumn(arena, mat_name)) else null;
                o.* = if (which == .id) .{ .row_id = .{ .mat = m, .pos = try r.wantPositions(), .base = file.row_base } } else .{ .row_version = .{ .mat = m, .default = file.row_version } };
                continue;
            }
            if (self.partOf(fi)) |p| {
                o.* = .{ .value = if (p < file.parts.len) file.parts[p] else .null };
                continue;
            }
            if (self.pos_field == fi) {
                o.* = .{ .position = try r.wantPositions() };
                continue;
            }
            if (self.change_type == fi) {
                if (file.change_type) |t| {
                    o.* = .{ .value = .{ .string = t } };
                    continue;
                }
                const k = r.schema.indexOf(try self.fileColumn(arena, change_type_name)) orelse
                    return eval.explain(Error.LakeFileMismatch, msgfmt.allocPrint(arena, "{s} has change data file `{s}` with no `_change_type` column", .{ self.name, below(file.path, self.root) }) catch self.name);
                if (r.schema.fields[k].ty.kind != .string)
                    return eval.explain(Error.LakeFileMismatch, msgfmt.allocPrint(arena, "{s} has change data file `{s}` whose `_change_type` is not a string", .{ self.name, below(file.path, self.root) }) catch self.name);
                o.* = .{ .column = k };
                continue;
            }
            const k = r.schema.indexOf(want.name) orelse {
                o.* = .{ .value = .null };
                continue;
            };
            const got = r.schema.fields[k].ty;
            if (if (fi < self.variant_types.len) self.variant_types[fi] else null) |j| {
                const raw_want = if (self.raw_variants) want.ty else try vcol.rawType(arena, want.ty, j);
                if (!fitsType(got, raw_want)) return eval.explain(Error.LakeFileMismatch, msgfmt.allocPrint(arena, "{s} has file `{s}` whose column `{s}` is {s}, not {s} as in the table's schema (a variant as the struct of binary `value` and `metadata`)", .{
                    self.name, below(file.path, self.root), want.name, try got.name(arena), try raw_want.name(arena),
                }) catch self.name);
                o.* = .{ .variant = .{ .k = k, .jt = j, .node = if (tree) |t| t.child(want.name) else null, .mode = if (self.raw_variants) .raw else .text } };
                continue;
            }
            if (!fitsType(got, want.ty)) return eval.explain(Error.LakeFileMismatch, msgfmt.allocPrint(arena, "{s} has file `{s}` whose column `{s}` is {s}, not {s} as in the table's schema", .{
                self.name, below(file.path, self.root), want.name, try got.name(arena), try want.ty.name(arena),
            }) catch self.name);
            o.* = .{ .column = k };
        }
        const f = try arena.create(Fit);
        f.* = .{ .schema = &v.schema, .outs = outs };
        r.fit = f;
        return r;
    }

    /// The file's reader of `names`; where the table has variants, also the file's
    /// schema as it was (`tree`), the shredded nanosecond timestamps below them
    /// read as their raw int64 so a copy keeps every digit.
    fn openFile(self: *const Layout, arena: std.mem.Allocator, file: File, names: []const []const u8, tree: *?*const vcol.SNode) !*Reader {
        if (self.mapping == null and self.variant_types.len == 0) return Reader.openAs(arena, file.path, .sized(file.size), names);
        const src = try Bytes.openEnd(arena, file.path, .sized(file.size));
        errdefer src.close();
        var footer_start: u64 = 0;
        var md = try parseFooterOf(arena, src, file.path, &footer_start);
        if (self.mapping) |m| md.schema = try m.rename(arena, md.schema);
        if (self.variant_types.len > 0) {
            const t = try arena.create(vcol.SNode);
            t.* = vcol.schemaTree(arena, md.schema) catch |e| return if (e == error.OutOfMemory) e else error.UnsupportedParquetSchema;
            tree.* = t;
            const tops = try arena.alloc(bool, self.schema.fields.len);
            for (tops, self.schema.fields, 0..) |*x, f, i| x.* = i < self.variant_types.len and self.variant_types[i] != null and f.name.len > 0;
            md.schema = try vcol.rawNanos(arena, md.schema, self.schema.fields, tops);
        }
        return Reader.openParsed(arena, src, md, footer_start, file.path, names);
    }
};

/// File `path` read through `mapping`, its footer renamed to the table's names,
/// projected to `names`: what reads a data or delete file's own columns aside
/// from the table's scan.
pub fn openMapped(arena: std.mem.Allocator, path: []const u8, size: ?u64, mapping: *const Mapping, names: []const []const u8) !*Reader {
    const src = try Bytes.openEnd(arena, path, .sized(size));
    errdefer src.close();
    var footer_start: u64 = 0;
    var md = try parseFooterOf(arena, src, path, &footer_start);
    md.schema = try mapping.rename(arena, md.schema);
    return Reader.openParsed(arena, src, md, footer_start, path, names);
}

/// The rows a table deletes from one of its files, loaded when the file's first
/// row group is read: `load` is given the file's row count as its footer states
/// it, before any column proves it, so it sizes nothing by that count unchecked,
/// and refuses a deletion past it.
pub const Deletes = struct {
    ctx: *const anyopaque,
    load: *const fn (ctx: *const anyopaque, arena: std.mem.Allocator, rows: u64) anyerror!roaring.Bitmap,
    /// Whether `load` gives the only rows read rather than the rows deleted: a change
    /// feed reads of a file whose deletion vector changed only the rows it changed,
    /// so what it loads follows those rows, not the file's.
    only: bool = false,
    /// Where every reader of the file finds them once one has loaded them.
    shared: ?*Shared = null,

    /// The rows, loaded in `arena` or, when shared, by the file's first reader.
    pub fn rows(self: Deletes, arena: std.mem.Allocator, total: u64) !roaring.Bitmap {
        const s = self.shared orelse return self.load(self.ctx, arena, total);
        s.mutex.lock();
        defer s.mutex.unlock();
        if (s.rows) |b| return b;
        const b = try self.load(self.ctx, arena, total);
        s.rows = try copyBitmap(s.store.safe.allocator(), b);
        return s.rows.?;
    }
};

/// A file's deletes as its readers share them: a table's files are read on lanes,
/// a reader for each of a file's row groups, and a position delete file named by
/// many data files is read once for each, not once for each row group too.
pub const Shared = struct {
    store: *DeleteStore,
    mutex: std.Thread.Mutex = .{},
    rows: ?roaring.Bitmap = null,
};

/// A table's loaded deletes, kept in its arena behind a lock, as lanes add to it.
pub const DeleteStore = struct {
    safe: std.heap.ThreadSafeAllocator,

    pub fn create(arena: std.mem.Allocator) !*DeleteStore {
        const s = try arena.create(DeleteStore);
        s.* = .{ .safe = .{ .child_allocator = arena } };
        return s;
    }

    /// `d` with a place of its own in the store; made while the table resolves.
    pub fn share(self: *DeleteStore, arena: std.mem.Allocator, d: Deletes) !Deletes {
        const s = try arena.create(Shared);
        s.* = .{ .store = self };
        var out = d;
        out.shared = s;
        return out;
    }
};

fn copyBitmap(a: std.mem.Allocator, b: roaring.Bitmap) !roaring.Bitmap {
    const cs = try a.alloc(roaring.Container, b.containers.len);
    for (cs, b.containers) |*c, x| {
        c.* = x;
        c.data = try a.dupe(u8, x.data);
    }
    var out = b;
    out.containers = cs;
    return out;
}

/// How a table's columns are found in its files: each by a physical name or a
/// field id, a struct's fields likewise, and a list's element or a map's key and
/// value by position, as Parquet nests them.
pub const Mapping = struct {
    by: By,
    fields: []const Node,
    /// By id, how a file that carries no field ids is read instead (an Iceberg
    /// table's name mapping, for files it took in from elsewhere); null refuses it.
    fallback: ?*const Mapping = null,
    /// Each struct field by its parent node (0 for the table) and its physical
    /// name or id, built once by `init` and only read after, so lanes share it.
    index: std.HashMapUnmanaged(Key, *const Node, KeyContext, std.hash_map.default_max_load_percentage) = .empty,

    pub const By = enum { name, id };

    const Key = struct { parent: usize, name: []const u8 = "", id: i32 = 0 };

    const KeyContext = struct {
        pub fn hash(_: KeyContext, k: Key) u64 {
            var h = std.hash.Wyhash.init(k.parent);
            h.update(k.name);
            h.update(std.mem.asBytes(&k.id));
            return h.final();
        }
        pub fn eql(_: KeyContext, a: Key, b: Key) bool {
            return a.parent == b.parent and a.id == b.id and std.mem.eql(u8, a.name, b.name);
        }
    };

    pub fn init(arena: std.mem.Allocator, by: By, fields: []const Node) !Mapping {
        var m = Mapping{ .by = by, .fields = fields };
        try m.add(arena, 0, fields);
        return m;
    }

    fn add(self: *Mapping, arena: std.mem.Allocator, parent: usize, nodes: []const Node) !void {
        for (nodes) |*n| {
            if (n.name != null) {
                const k: ?Key = switch (self.by) {
                    .name => .{ .parent = parent, .name = n.physical },
                    .id => if (n.id) |id| .{ .parent = parent, .id = id } else null,
                };
                if (k) |key| try self.index.put(arena, key, n);
            }
            try self.add(arena, @intFromPtr(n), n.children);
        }
    }

    fn find(self: *const Mapping, parent: usize, e: SchemaElement) ?*const Node {
        const k: Key = switch (self.by) {
            .name => .{ .parent = parent, .name = e.name },
            .id => .{ .parent = parent, .id = e.field_id orelse return null },
        };
        return self.index.get(k);
    }

    pub const Node = struct {
        /// The table's name; null for a list's element or a map's key or value,
        /// which keep the file's.
        name: ?[]const u8 = null,
        physical: []const u8 = "",
        id: ?i32 = null,
        kind: Kind = .leaf,
        /// A struct's fields, a list's element, or a map's key and value.
        children: []const Node = &.{},

        pub const Kind = enum { leaf, @"struct", list, map };
    };

    /// `schema` with every column renamed to the table's name for it, or to one
    /// no column has when the table does not map it. A file mapped by field id
    /// that carries none is refused rather than read as all NULLs.
    pub fn rename(self: *const Mapping, arena: std.mem.Allocator, schema: []const SchemaElement) ![]SchemaElement {
        if (schema.len == 0) return error.UnsupportedParquetSchema;
        if (self.by == .id and !hasFieldIds(schema)) {
            if (self.fallback) |f| return f.rename(arena, schema);
            return eval.explain(Error.LakeFileMismatch, "it carries no Parquet field ids, by which the table (column mapping mode `id`) finds its columns, so basalt does not read it as all NULLs");
        }
        const out = try arena.dupe(SchemaElement, schema);
        var w = Renamer{ .arena = arena, .src = schema, .out = out, .m = self };
        try w.children(@intCast(@max(0, schema[0].num_children)), 0, 0);
        return out;
    }
};

fn hasFieldIds(schema: []const SchemaElement) bool {
    for (schema[1..]) |e| if (e.field_id != null) return true;
    return false;
}

/// Walks a file's schema depth-first beside a table's `Mapping`, writing each
/// element's new name into `out`.
const Renamer = struct {
    arena: std.mem.Allocator,
    src: []const SchemaElement,
    out: []SchemaElement,
    m: *const Mapping,
    pos: usize = 1,

    fn next(self: *Renamer, depth: usize) !SchemaElement {
        if (self.pos >= self.src.len or depth > 64) return error.UnsupportedParquetSchema;
        defer self.pos += 1;
        return self.src[self.pos];
    }

    fn children(self: *Renamer, count: usize, parent: usize, depth: usize) anyerror!void {
        for (0..count) |_| {
            const at = self.pos;
            const e = try self.next(depth);
            const node = self.m.find(parent, e);
            self.out[at].name = if (node) |n| n.name orelse e.name else try std.mem.concat(self.arena, u8, &.{ "\x00", e.name });
            try self.below(e, node, depth);
        }
    }

    fn below(self: *Renamer, e: SchemaElement, node: ?*const Mapping.Node, depth: usize) anyerror!void {
        const kids: usize = @intCast(@max(0, e.num_children));
        const n = node orelse return self.skip(kids, depth);
        switch (n.kind) {
            .leaf => return self.skip(kids, depth),
            .@"struct" => return self.children(kids, @intFromPtr(n), depth + 1),
            .list => {
                if (kids != 1 or n.children.len != 1 or self.pos >= self.src.len) return self.skip(kids, depth);
                const rep = self.src[self.pos];
                const wrapper = rep.num_children == 1 and !std.mem.eql(u8, rep.name, "array") and !std.mem.endsWith(u8, rep.name, "_tuple");
                if (wrapper) _ = try self.next(depth + 1);
                try self.inner(&n.children[0], depth + 2);
            },
            .map => {
                if (kids != 1 or n.children.len != 2 or self.pos >= self.src.len or self.src[self.pos].num_children != 2) return self.skip(kids, depth);
                _ = try self.next(depth + 1);
                try self.inner(&n.children[0], depth + 2);
                try self.inner(&n.children[1], depth + 2);
            },
        }
    }

    fn inner(self: *Renamer, node: *const Mapping.Node, depth: usize) anyerror!void {
        try self.below(try self.next(depth), node, depth);
    }

    fn skip(self: *Renamer, count: usize, depth: usize) anyerror!void {
        for (0..count) |_| {
            const e = try self.next(depth + 1);
            try self.skip(@intCast(@max(0, e.num_children)), depth + 1);
        }
    }
};

/// Whether a file's column of type `got` reads as the table's `want`: the same kind,
/// a decimal at the same scale (its precision is relabelled), and a struct's
/// fields fitting by name where both have them, a list's or a map's parts alike.
/// A struct field only one side has is no mismatch: a table adds and drops them.
fn fitsType(got: types.Type, want: types.Type) bool {
    if (widens(got, want)) return true;
    if (got.kind != want.kind) return false;
    return switch (want.kind) {
        .decimal => got.scale == want.scale,
        .array => fitsType(column.childType(got), column.childType(want)),
        .map, .@"struct" => for (want.fields orelse &.{}) |wf| {
            const gf = fieldNamed(got, wf.name) orelse continue;
            if (!fitsType(gf.ty, wf.ty)) break false;
        } else true,
        else => true,
    };
}

/// Whether a file's `got` is a narrower type the table has widened to `want`, as
/// Delta's type widening allows: an integer to a decimal or a double, a decimal to
/// a larger scale, a date to a timestamp (integers and floats of every width are
/// basalt's one INT and FLOAT already).
fn widens(got: types.Type, want: types.Type) bool {
    return switch (got.kind) {
        .int => want.kind == .decimal or want.kind == .float,
        .decimal => want.kind == .decimal and want.scale > got.scale,
        .date => want.kind == .timestamp,
        else => false,
    };
}

/// Column `col` of a type that `widens` to `want`, its values cast to it.
fn widened(arena: std.mem.Allocator, col: column.Column, want: types.Type) error{OutOfMemory}!column.Column {
    var bd = try column.Builder.initCapacity(arena, want, col.len);
    for (0..col.len) |r| {
        const v = col.getValue(r);
        const w = if (v == .null) Value.null else cast.castValueTyped(arena, v, want) catch Value.null;
        bd.append(w) catch return error.OutOfMemory;
    }
    return bd.finish();
}

fn fieldNamed(t: types.Type, name: []const u8) ?types.Type.Field {
    for (t.fields orelse &.{}) |f| if (std.mem.eql(u8, f.name, name)) return f;
    return null;
}

/// A file's nested column in the table's type `want` (`fitsType` holds): a struct's
/// fields taken by name, one the file lacks an all-null column of its type, one the
/// table lacks left out; a list's or a map's child reshaped alike.
pub fn reshape(arena: std.mem.Allocator, col: column.Column, want: types.Type) error{OutOfMemory}!column.Column {
    if (!want.isNested()) {
        if (widens(col.ty, want)) return widened(arena, col, want);
        var out = col;
        out.ty = want;
        return out;
    }
    if (col.ty.eql(want)) {
        var out = col;
        out.ty = want;
        return out;
    }
    const nd = col.data.nested;
    const node = try arena.create(column.Nested);
    node.* = .{ .ty = want, .body = switch (nd.body) {
        .list => |l| .{ .list = .{ .offsets = l.offsets, .child = try reshape(arena, l.child, column.childType(want)) } },
        .fields => |fs| blk: {
            const wf = want.fields orelse &.{};
            const kids = try arena.alloc(column.Column, wf.len);
            for (wf, kids) |f, *k| {
                const at = for (col.ty.fields orelse &.{}, 0..) |gf, i| {
                    if (std.mem.eql(u8, gf.name, f.name)) break i;
                } else null;
                k.* = if (at) |i| try reshape(arena, fs[i], f.ty) else try nulls(arena, f.ty, col.len);
            }
            break :blk .{ .fields = kids };
        },
    } };
    var out = col;
    out.ty = want;
    out.data = .{ .nested = node };
    return out;
}

fn nulls(arena: std.mem.Allocator, ty: types.Type, n: usize) error{OutOfMemory}!column.Column {
    var b = column.Builder.init(arena, ty.asNullable());
    for (0..n) |_| try b.appendNull();
    var c = try b.finish();
    c.ty = ty;
    return c;
}

fn below(path: []const u8, root: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, path, root)) path[root.len..] else path;
}

/// The columns one read of a table keeps, as indices into its schema.
pub const View = struct {
    schema: types.Schema,
    fields: []const usize,
    want: ?[]const []const u8 = null,
};

/// One file's batches as the table's: each output a column of the file's batch or
/// a constant repeated down the batch.
pub const Fit = struct {
    schema: *const types.Schema,
    outs: []const Out,

    pub const Out = union(enum) {
        column: usize,
        value: Value,
        row_id: struct { mat: ?usize, pos: usize, base: ?i64 },
        row_version: struct { mat: ?usize, default: ?i64 },
        variant: struct { k: usize, jt: std.json.Value, node: ?*const vcol.SNode, mode: vcol.Mode },
        position: usize,
    };

    pub fn apply(self: *const Fit, arena: std.mem.Allocator, b: Batch) !Batch {
        const cols = try arena.alloc(column.Column, self.outs.len);
        for (cols, self.outs, self.schema.fields) |*c, o, f| switch (o) {
            .column => |k| {
                c.* = if (f.ty.isNested() or widens(b.columns[k].ty, f.ty)) try reshape(arena, b.columns[k], f.ty) else b.columns[k];
                c.ty = f.ty;
            },
            .variant => |x| c.* = vcol.convert(arena, b.columns[x.k], f.ty, x.jt, x.node, x.mode) catch |e| return if (e == error.OutOfMemory) e else eval.explain(e, msgfmt.allocPrint(arena, "its column `{s}` holds a variant that is not valid Variant binary, or a shredded one the Parquet shredding spec does not allow", .{f.name}) catch "a variant is malformed"),
            .position => |k| {
                c.* = b.columns[k];
                c.ty = f.ty;
            },
            .value => |val| {
                var bd = try column.Builder.initCapacity(arena, f.ty, b.len);
                try bd.appendRepeated(val, b.len);
                c.* = try bd.finish();
            },
            .row_id => |x| {
                var bd = try column.Builder.initCapacity(arena, f.ty, b.len);
                const mat = if (x.mat) |k| b.columns[k] else null;
                for (0..b.len) |r| {
                    if (mat) |m| if (m.validity.get(r)) {
                        try bd.append(m.getValue(r));
                        continue;
                    };
                    try bd.append(if (x.base) |base| .{ .int = base + b.columns[x.pos].data.i64[r] } else .null);
                }
                c.* = try bd.finish();
            },
            .row_version => |x| {
                var bd = try column.Builder.initCapacity(arena, f.ty, b.len);
                const mat = if (x.mat) |k| b.columns[k] else null;
                for (0..b.len) |r| {
                    if (mat) |m| if (m.validity.get(r)) {
                        try bd.append(m.getValue(r));
                        continue;
                    };
                    try bd.append(if (x.default) |d| .{ .int = d } else .null);
                }
                c.* = try bd.finish();
            },
        };
        return .{ .schema = self.schema, .columns = cols, .len = b.len };
    }
};

test "a view keeps table order, and a projection naming no column keeps a partition one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lay = Layout{
        .name = "t",
        .root = "/t/",
        .schema = .{ .fields = &.{
            .{ .name = "id", .ty = types.Type.init(.int).asNullable() },
            .{ .name = "day", .ty = types.Type.init(.date).asNullable() },
            .{ .name = "amt", .ty = types.Type.decimal(10, 2).asNullable() },
        } },
        .part_fields = &.{1},
        .files = &.{
            .{ .path = "/t/a.parquet", .parts = &.{.{ .date = 10 }} },
            .{ .path = "/t/b.parquet", .parts = &.{.null} },
        },
    };
    const v = try lay.view(a, &.{ "amt", "id", "nosuch" });
    try testing.expectEqual(@as(usize, 2), v.fields.len);
    try testing.expectEqualStrings("id", v.schema.fields[0].name);
    try testing.expectEqualStrings("amt", v.schema.fields[1].name);
    const none = try lay.view(a, &.{});
    try testing.expectEqualStrings("day", none.schema.fields[0].name);

    const eq = [_]Bound{.{ .column = "day", .op = .eq, .value = .{ .date = 10 } }};
    try testing.expect(!lay.pruned(0, &eq));
    try testing.expect(lay.pruned(1, &eq));
    const in = [_]Bound{.{ .column = "day", .op = .in, .values = &.{ .{ .date = 9 }, .{ .date = 10 } } }};
    try testing.expect(!lay.pruned(0, &in));
    try testing.expect(lay.pruned(1, &in));
    const gt = [_]Bound{.{ .column = "day", .op = .gt, .value = .{ .date = 10 } }};
    try testing.expect(lay.pruned(0, &gt));
    const other = [_]Bound{.{ .column = "id", .op = .gt, .value = .{ .int = 100 } }};
    try testing.expect(!lay.pruned(0, &other));
}

test "a fit repeats constants and relabels a file column with the table's type" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const file_schema = types.Schema{ .fields = &.{.{ .name = "amt", .ty = types.Type.decimal(9, 2) }} };
    var bd = column.Builder.init(a, types.Type.decimal(9, 2));
    try bd.append(.{ .decimal = .{ .unscaled = 150, .scale = 2 } });
    try bd.append(.null);
    var cols = [_]column.Column{try bd.finish()};
    const table = types.Schema{ .fields = &.{
        .{ .name = "amt", .ty = types.Type.decimal(10, 2).asNullable() },
        .{ .name = "region", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "gone", .ty = types.Type.init(.int).asNullable() },
    } };
    const f = Fit{ .schema = &table, .outs = &.{ .{ .column = 0 }, .{ .value = .{ .string = "eu" } }, .{ .value = .null } } };
    const out = try f.apply(a, .{ .schema = &file_schema, .columns = &cols, .len = 2 });
    try testing.expectEqual(@as(usize, 3), out.columns.len);
    try testing.expectEqual(@as(u8, 10), out.columns[0].ty.precision);
    try testing.expectEqual(@as(i128, 150), out.columns[0].getValue(0).decimal.unscaled);
    try testing.expectEqualStrings("eu", out.columns[1].getValue(1).string);
    try testing.expect(out.columns[2].getValue(0) == .null);
}

test "a mapping renames a file's columns to the table's, nested ones too, and hides what it does not map" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = [_]SchemaElement{
        .{ .name = "schema", .num_children = 5 },
        .{ .name = "c1", .ty = .int64, .repetition = .optional, .field_id = 1 },
        .{ .name = "c2", .repetition = .optional, .num_children = 1, .field_id = 2 },
        .{ .name = "c3", .ty = .int32, .repetition = .optional, .field_id = 3 },
        .{ .name = "c4", .repetition = .optional, .num_children = 1, .converted_type = 3, .field_id = 4 },
        .{ .name = "list", .repetition = .repeated, .num_children = 1 },
        .{ .name = "element", .repetition = .optional, .num_children = 1 },
        .{ .name = "c5", .ty = .int32, .repetition = .optional, .field_id = 5 },
        .{ .name = "c6", .repetition = .optional, .num_children = 1, .converted_type = 1, .field_id = 6 },
        .{ .name = "key_value", .repetition = .repeated, .num_children = 2 },
        .{ .name = "key", .ty = .int32, .repetition = .required },
        .{ .name = "value", .repetition = .optional, .num_children = 1 },
        .{ .name = "c7", .ty = .int32, .repetition = .optional, .field_id = 7 },
        .{ .name = "old", .ty = .int32, .repetition = .optional, .field_id = 9 },
    };
    const leaf = Mapping.Node{};
    const fields = [_]Mapping.Node{
        .{ .name = "a", .physical = "c1", .id = 1 },
        .{ .name = "s", .physical = "c2", .id = 2, .kind = .@"struct", .children = &.{.{ .name = "x", .physical = "c3", .id = 3 }} },
        .{ .name = "l", .physical = "c4", .id = 4, .kind = .list, .children = &.{.{ .kind = .@"struct", .children = &.{.{ .name = "y", .physical = "c5", .id = 5 }} }} },
        .{ .name = "m", .physical = "c6", .id = 6, .kind = .map, .children = &.{ leaf, .{ .kind = .@"struct", .children = &.{.{ .name = "z", .physical = "c7", .id = 7 }} } } },
        .{ .name = "old", .physical = "c8", .id = 8 },
    };
    const want = [_][]const u8{ "schema", "a", "s", "x", "l", "list", "element", "y", "m", "key_value", "key", "value", "z", "\x00old" };
    for ([_]Mapping.By{ .name, .id }) |by| {
        const m = try Mapping.init(a, by, &fields);
        const got = try m.rename(a, &schema);
        for (want, got) |w, g| try testing.expectEqualStrings(w, g.name);
        try testing.expectEqualStrings("c1", schema[1].name);
    }

    var bare = schema;
    for (&bare) |*e| e.field_id = null;
    const by_id = try Mapping.init(a, .id, &fields);
    try testing.expectError(Error.LakeFileMismatch, by_id.rename(a, &bare));
    try testing.expect(std.mem.indexOf(u8, eval.takeFailure(Error.LakeFileMismatch).?, "carries no Parquet field ids") != null);
    const deep = try Mapping.init(a, .name, &fields);
    try testing.expectError(error.UnsupportedParquetSchema, deep.rename(a, bare[0..6]));
}

test "a file's struct fits the table's: a field the file lacks reads NULL, one the table dropped is left out, inside lists too" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int).asNullable();
    const str = types.Type.init(.string).asNullable();
    const old = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "a", .ty = int }, .{ .name = "gone", .ty = str } } };
    const now = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "a", .ty = int }, .{ .name = "b", .ty = str } } };
    const old_l = types.Type{ .kind = .array, .nullable = true, .elem = &old };
    const now_l = types.Type{ .kind = .array, .nullable = true, .elem = &now };
    try testing.expect(fitsType(old_l, now_l));
    try testing.expect(!fitsType(old_l, types.Type{ .kind = .array, .elem = &int }));

    var b = column.Builder.init(a, old_l);
    try b.append(.{ .string = "[{\"a\":1,\"gone\":\"x\"},null]" });
    try b.append(.null);
    const got = try reshape(a, try b.finish(), now_l);
    try testing.expect(got.ty.eql(now_l));
    try testing.expectEqualStrings("[{\"a\":1,\"b\":null},null]", try @import("../../exec/nested.zig").jsonText(a, got.getValue(0).nested));
    try testing.expect(got.getValue(1) == .null);
}

test "a shared file's deletes are loaded once for all its readers, each given the same rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Count = struct {
        var loads: usize = 0;
        fn load(_: *const anyopaque, arena: std.mem.Allocator, rows: u64) anyerror!roaring.Bitmap {
            loads += 1;
            const gone = try arena.alloc(bool, @intCast(rows));
            @memset(gone, false);
            gone[3] = true;
            return roaring.ofRows(arena, gone);
        }
    };
    Count.loads = 0;
    const store = try DeleteStore.create(a);
    const d = try store.share(a, .{ .ctx = undefined, .load = Count.load });
    for (0..3) |_| {
        var scratch = std.heap.ArenaAllocator.init(testing.allocator);
        defer scratch.deinit();
        const b = try d.rows(scratch.allocator(), 10);
        try testing.expectEqual(@as(usize, 1), b.count(0, 10));
        try testing.expectEqual(@as(usize, 1), b.count(3, 1));
    }
    try testing.expectEqual(@as(usize, 1), Count.loads);
}
