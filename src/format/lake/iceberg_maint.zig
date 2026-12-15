//! Maintenance of an Iceberg table: expiring its old snapshots, as Iceberg's own
//! `expire_snapshots` does. A snapshot is kept when it is the current one, a ref
//! (branch or tag) names it, it is one of the newest `min-snapshots-to-keep` of the
//! main branch's history, or it is younger than `max-snapshot-age-ms`; the table's
//! `history.expire.*` properties give both, a call's arguments override them. The
//! rest are removed from the metadata in one commit (through the table's catalog
//! when it has one), and then the files only they reached are deleted: manifest
//! lists, manifests, and data and delete files no kept snapshot reads. A file is
//! deleted only after the commit, so a reader of the new metadata never misses one.
//!
//! And removing its orphan files, as Iceberg's `remove_orphan_files` does: a file
//! under the table's folder that no snapshot reads (manifest lists, manifests, data
//! and delete files), that is no metadata file of the table's log nor its current
//! one, `version-hint.text` or a statistics file, and that is older than the call's
//! age (three days by default, so a writer's files not yet committed are left), is
//! deleted. Names starting `_` or `.` are left, as Iceberg leaves them. When a file
//! the current snapshot reads is not found under the folder, the metadata names its
//! files some other way than the listing does, and nothing is deleted.

const std = @import("std");
const HttpClient = @import("../../net/http_std.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const dlog = @import("delta_log.zig");
const iceberg = @import("iceberg.zig");
const catalog = @import("iceberg_catalog.zig");
const iw = @import("iceberg_write.zig");
const itypes = @import("iceberg_types.zig");
const table = @import("table.zig");
const dml = @import("iceberg_dml.zig");
const fit = @import("../parquet/fit.zig");
const Folder = @import("../parquet/folder.zig").Folder;
const ast = @import("../../lang/ast.zig");
const sql_parser = @import("../../lang/sql_parser.zig");
const vec = @import("../../exec/eval/vec.zig");
const pagecache = @import("../../exec/pagecache.zig");
const Value = @import("../../exec/value.zig").Value;

const refuse = table.refuse;
const int64 = itypes.int64;
const str = itypes.str;

/// Iceberg's defaults for `history.expire.max-snapshot-age-ms` (5 days) and
/// `history.expire.min-snapshots-to-keep`.
const default_age_ms: i64 = 5 * 24 * 3_600_000;
const default_keep: i64 = 1;

/// What an expiry removed: `files` the files deleted, `left` the ones only the
/// expired snapshots read that are not in the table's folder `root`, not deleted.
pub const Expired = struct { snapshots: usize, files: usize, left: []const []const u8 = &.{}, root: []const u8 = "" };

/// Expires the snapshots of table `target` older than `older_than_ms` (else the
/// table's age), keeping at least `retain_last` of the main branch's newest (else
/// the table's count); under `dry` only counts what it would remove.
pub fn expireSnapshots(arena: std.mem.Allocator, target: []const u8, older_than_ms: ?i64, retain_last: ?i64, now_ms: i64, dry: bool) !Expired {
    var attempt: usize = 0;
    while (attempt < dlog.max_attempts) : (attempt += 1) {
        const p = try iw.plan(arena, target, .append, .{}, .{ .fields = &.{} });
        const meta = p.meta orelse return refuse("{s} holds no Iceberg table", .{p.name});
        const keep = try kept(arena, meta, now_ms - (older_than_ms orelse property(meta, "history.expire.max-snapshot-age-ms") orelse default_age_ms), retain_last orelse property(meta, "history.expire.min-snapshots-to-keep") orelse default_keep);
        var gone = std.array_list.Managed(i64).init(arena);
        var live: std.StringHashMapUnmanaged(void) = .empty;
        var dead: std.StringHashMapUnmanaged(void) = .empty;
        for (snapshots(meta)) |s| {
            if (s != .object) continue;
            const id = int64(s.object.get("snapshot-id")) orelse continue;
            if (keep.contains(id)) {
                try iceberg.reachable(arena, p.name, p.files_root, meta, s.object, &live);
            } else {
                try gone.append(id);
                try iceberg.reachable(arena, p.name, p.files_root, meta, s.object, &dead);
            }
        }
        if (gone.items.len == 0) return .{ .snapshots = 0, .files = 0 };
        var files = std.array_list.Managed([]const u8).init(arena);
        var left = std.array_list.Managed([]const u8).init(arena);
        var it = dead.keyIterator();
        while (it.next()) |k| if (!live.contains(k.*)) {
            const local = try iceberg.localPath(arena, p.name, p.files_root, meta, k.*);
            try (if (table.within(p.files_root, local)) &files else &left).append(local);
        };
        const out = Expired{ .snapshots = gone.items.len, .files = files.items.len, .left = left.items, .root = p.files_root };
        if (dry) return out;
        if (!try commit(arena, p, meta, gone.items, keep, now_ms)) continue;
        var client: ?HttpClient = null;
        defer if (client) |*c| c.deinit();
        for (files.items) |f| _ = try iw.removeFile(arena, p.files_root, f, &client);
        return out;
    }
    return refuse("{s}: another writer committed first {d} times in a row; no snapshot was expired", .{ target, dlog.max_attempts });
}

/// Iceberg's default age a file must pass to be removed as an orphan: 3 days.
const default_orphan_age_ms: i64 = 3 * 24 * 3_600_000;

pub const Orphans = struct { files: usize, kept: usize };

/// Deletes the orphan files of table `target` written more than `older_than_ms`
/// ago (else three days); under `dry` only counts them.
pub fn removeOrphans(arena: std.mem.Allocator, target: []const u8, older_than_ms: ?i64, now_ms: i64, dry: bool) !Orphans {
    const p = try iw.plan(arena, target, .append, .{}, .{ .fields = &.{} });
    const meta = p.meta orelse return refuse("{s} holds no Iceberg table", .{p.name});
    const root = p.files_root;
    var named: std.StringHashMapUnmanaged(void) = .empty;
    for (snapshots(meta)) |s| if (s == .object) try iceberg.reachable(arena, p.name, root, meta, s.object, &named);
    if (meta.get("metadata-log")) |log| if (log == .array) for (log.array.items) |e| {
        if (e == .object) if (str(e.object.get("metadata-file"))) |f| try named.put(arena, f, {});
    };
    for ([_][]const u8{ "statistics", "partition-statistics" }) |k| if (meta.get(k)) |list| if (list == .array) for (list.array.items) |e| {
        if (e == .object) if (str(e.object.get("statistics-path"))) |f| try named.put(arena, f, {});
    };
    if (p.meta_location.len > 0) try named.put(arena, p.meta_location, {});
    var needed: std.StringHashMapUnmanaged(void) = .empty;
    var it = named.keyIterator();
    while (it.next()) |k| {
        const local = try iceberg.localPath(arena, p.name, root, meta, k.*);
        if (std.mem.startsWith(u8, local, root)) try needed.put(arena, local[root.len..], {});
    }
    if (!p.by_catalog) {
        try needed.put(arena, try msgfmt.allocPrint(arena, "metadata/v{d}.metadata.json", .{p.meta_version}), {});
        try needed.put(arena, "metadata/version-hint.text", {});
    }
    const folder = @import("../../store/folder.zig");
    const listed = try folder.listRaw(arena, root);
    var present: std.StringHashMapUnmanaged(void) = .empty;
    for (listed) |u| try present.put(arena, folder.below(u, root), {});
    for ((try iceberg.openLive(arena, p.name, root, meta)).live) |l| {
        const local = try iceberg.localPath(arena, p.name, root, meta, l.data.recorded);
        if (!std.mem.startsWith(u8, local, root) or !present.contains(local[root.len..]))
            return refuse("{s} reads data file `{s}`, which is not under `{s}` as listed; no orphan file was deleted, as the table's files cannot be told from the listing", .{ p.name, l.data.recorded, root });
    }
    const cutoff = now_ms -| (older_than_ms orelse default_orphan_age_ms);
    var client: ?HttpClient = null;
    defer if (client) |*c| c.deinit();
    var out = Orphans{ .files = 0, .kept = 0 };
    for (listed) |u| {
        const rel = folder.below(u, root);
        if (hidden(rel) or needed.contains(rel) or !table.within(root, u)) {
            out.kept += 1;
            continue;
        }
        const made = (try table.modifiedMs(arena, u, &client)) orelse continue;
        if (made > cutoff) {
            out.kept += 1;
            continue;
        }
        if (!dry) _ = try iw.removeFile(arena, root, u, &client);
        out.files += 1;
    }
    return out;
}

/// Whether a path below the table's folder has a part starting `_` or `.`.
fn hidden(rel: []const u8) bool {
    var it = std.mem.tokenizeScalar(u8, rel, '/');
    while (it.next()) |part| if (part[0] == '_' or part[0] == '.') return true;
    return false;
}

fn snapshots(meta: std.json.ObjectMap) []const std.json.Value {
    const v = meta.get("snapshots") orelse return &.{};
    return if (v == .array) v.array.items else &.{};
}

fn property(meta: std.json.ObjectMap, key: []const u8) ?i64 {
    const t = iw.property(meta, key) orelse return null;
    return std.fmt.parseInt(i64, t, 10) catch null;
}

/// The snapshots expiring keeps: the current one, every ref's, the main branch's
/// newest `count` ancestors, and those made at or after `cutoff_ms`.
fn kept(arena: std.mem.Allocator, meta: std.json.ObjectMap, cutoff_ms: i64, count: i64) !std.AutoHashMapUnmanaged(i64, void) {
    var keep: std.AutoHashMapUnmanaged(i64, void) = .empty;
    var parents: std.AutoHashMapUnmanaged(i64, ?i64) = .empty;
    for (snapshots(meta)) |s| {
        if (s != .object) continue;
        const id = int64(s.object.get("snapshot-id")) orelse continue;
        try parents.put(arena, id, int64(s.object.get("parent-snapshot-id")));
        if ((int64(s.object.get("timestamp-ms")) orelse 0) >= cutoff_ms) try keep.put(arena, id, {});
    }
    var head = int64(meta.get("current-snapshot-id"));
    if (head) |h| if (h == -1) {
        head = null;
    };
    if (meta.get("refs")) |refs| if (refs == .object) {
        var it = refs.object.iterator();
        while (it.next()) |e| if (e.value_ptr.* == .object) if (int64(e.value_ptr.object.get("snapshot-id"))) |id| {
            try keep.put(arena, id, {});
            if (std.mem.eql(u8, e.key_ptr.*, "main")) head = id;
        };
    };
    var at = head;
    var n: i64 = 0;
    while (at) |id| : (n += 1) {
        if (n >= count) break;
        try keep.put(arena, id, {});
        at = (parents.get(id) orelse break) orelse break;
    }
    return keep;
}

/// Commits metadata without the snapshots `gone`; false when another writer
/// committed first, for the caller to start over from the newest metadata.
fn commit(arena: std.mem.Allocator, p: *const iw.Plan, meta: std.json.ObjectMap, gone: []const i64, keep: std.AutoHashMapUnmanaged(i64, void), now_ms: i64) !bool {
    if (p.by_catalog) {
        var aw = std.Io.Writer.Allocating.init(arena);
        const w = &aw.writer;
        try w.writeAll("{\"requirements\":[{\"type\":\"assert-table-uuid\",\"uuid\":");
        try std.json.Stringify.value(str(meta.get("table-uuid")) orelse "", .{}, w);
        try w.writeAll("}],\"updates\":[{\"action\":\"remove-snapshots\",\"snapshot-ids\":[");
        for (gone, 0..) |id, i| try w.print("{s}{d}", .{ if (i > 0) "," else "", id });
        try w.writeAll("]}]}");
        const s = try catalog.Session.open(arena, p.target);
        return (try s.commit(aw.written())) != null;
    }
    var m = try meta.clone();
    try m.put("snapshots", .{ .array = try keptOnly(arena, meta.get("snapshots"), "snapshot-id", keep) });
    try m.put("snapshot-log", .{ .array = try keptOnly(arena, meta.get("snapshot-log"), "snapshot-id", keep) });
    for ([_][]const u8{ "statistics", "partition-statistics" }) |k| if (m.get(k) != null) try m.put(k, .{ .array = try keptOnly(arena, meta.get(k), "snapshot-id", keep) });
    try m.put("last-updated-ms", .{ .integer = now_ms });
    const dropped = try iw.logPrevious(arena, p, &m, meta, p.meta_version, p.meta_location, now_ms);
    const next = p.meta_version + 1;
    const bytes = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = m }, .{});
    const at = try msgfmt.allocPrint(arena, "{s}metadata/v{d}.metadata.json", .{ p.files_root, next });
    if (!try dlog.createIfAbsent(arena, at, bytes)) return false;
    iw.writeFile(arena, try std.mem.concat(arena, u8, &.{ p.files_root, "metadata/version-hint.text" }), try msgfmt.allocPrint(arena, "{d}", .{next})) catch {};
    iw.deleteOldMetadata(arena, p, m, dropped);
    return true;
}

/// The items of list `v` whose `key` is a kept snapshot's id.
fn keptOnly(arena: std.mem.Allocator, v: ?std.json.Value, key: []const u8, keep: std.AutoHashMapUnmanaged(i64, void)) !std.json.Array {
    var out = std.json.Array.init(arena);
    const list = v orelse return out;
    if (list != .array) return out;
    for (list.array.items) |x| {
        if (x != .object) continue;
        if (keep.contains(int64(x.object.get(key)) orelse continue)) try out.append(x);
    }
    return out;
}

test "iceberg_maint: kept holds the refs', the main branch's newest and the young snapshots" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const text =
        \\{"current-snapshot-id":4,"refs":{"main":{"snapshot-id":4,"type":"branch"},"old":{"snapshot-id":1,"type":"tag"}},
        \\"snapshots":[{"snapshot-id":1,"timestamp-ms":100},{"snapshot-id":2,"parent-snapshot-id":1,"timestamp-ms":200},
        \\{"snapshot-id":3,"parent-snapshot-id":2,"timestamp-ms":300},{"snapshot-id":4,"parent-snapshot-id":3,"timestamp-ms":400},
        \\{"snapshot-id":5,"timestamp-ms":1000}]}
    ;
    const meta = (try std.json.parseFromSliceLeaky(std.json.Value, a, text, .{})).object;
    const k = try kept(a, meta, 900, 2);
    for ([_]i64{ 1, 3, 4, 5 }) |id| try std.testing.expect(k.contains(id));
    try std.testing.expect(!k.contains(2));
}

pub const Optimized = struct { removed: usize, added: usize, deletes: usize, partitions: usize };

/// Compacts table `target` (a folder or a catalog's table), as Delta's OPTIMIZE
/// does: of the live data files a `where` predicate on the partition fields keeps
/// (every file when null), a partition's files under the writer's roll, when it
/// holds two or more, and every file some delete file deletes rows of, are read
/// with their deletes applied and written again, as few as the roll allows, by the
/// table's current spec and sort order; a version 3 table's rows keep their row ids
/// and last updated sequence numbers. One `replace` snapshot removes the files read
/// and every delete file that deleted rows of only them, and adds the new files;
/// no row changes. Made again over another writer's, it fails only when that one
/// removed a file it read or deleted more of its rows, so appends go on beside it.
/// The replaced files stay for older snapshots until `expire_snapshots`. `dry`
/// picks the files and writes and commits nothing.
pub fn optimize(gpa: std.mem.Allocator, arena: std.mem.Allocator, target: []const u8, where: ?[]const u8, dry: bool) !Optimized {
    const p0 = try iw.plan(arena, target, .append, .{}, .{ .fields = &.{} });
    const meta = p0.meta orelse return refuse("{s} holds no Iceberg table", .{p0.name});
    const opened = try iceberg.openLive(arena, p0.name, p0.files_root, meta);
    const live = opened.live;
    if (live.len == 0) return .{ .removed = 0, .added = 0, .deletes = 0, .partitions = 0 };
    const pred: ?*ast.Expr = if (where) |t| blk: {
        var d: sql_parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        break :blk sql_parser.parseExprStr(arena, t, &d) catch
            return refuse("`iceberg_optimize`'s predicate `{s}` is not an expression: {s}", .{ t, d.msg });
    } else null;

    var groups = std.StringArrayHashMapUnmanaged(std.ArrayListUnmanaged(usize)).empty;
    for (live, 0..) |l, i| {
        if (pred) |e| {
            const pv = l.data.part_vals;
            const names = try arena.alloc([]const u8, pv.len);
            const values = try arena.alloc(Value, pv.len);
            for (pv, names, values) |x, *n, *v| {
                n.* = x.name;
                v.* = x.value;
            }
            const v = vec.constEval(arena, e, names, values) catch
                return refuse("`iceberg_optimize`'s predicate `{s}` may name only {s}'s partition fields ({s}), an identity field by its column's name", .{ where.?, p0.name, if (names.len == 0) "its files have none" else try std.mem.join(arena, ", ", names) });
            if (!(v == .bool and v.bool)) continue;
        }
        if ((l.data.size orelse 0) >= iw.roll_bytes and l.deletes.len == 0) continue;
        const key = try msgfmt.allocPrint(arena, "{d}:{s}", .{ l.data.spec, l.data.part });
        const g = try groups.getOrPut(arena, key);
        if (!g.found_existing) g.value_ptr.* = .empty;
        try g.value_ptr.append(arena, i);
    }
    const picked = try arena.alloc(bool, live.len);
    @memset(picked, false);
    var parts: usize = 0;
    var n_picked: usize = 0;
    for (groups.values()) |g| {
        if (g.items.len < 2 and live[g.items[0]].deletes.len == 0) continue;
        parts += 1;
        for (g.items) |i| picked[i] = true;
        n_picked += g.items.len;
    }
    if (n_picked == 0) return .{ .removed = 0, .added = 0, .deletes = 0, .partitions = 0 };

    var only: std.AutoArrayHashMapUnmanaged(*const iceberg.DeleteFile, bool) = .empty;
    for (live, picked) |l, k| for (l.deletes) |x| {
        const g = try only.getOrPut(arena, x);
        if (!g.found_existing) g.value_ptr.* = true;
        if (!k) g.value_ptr.* = false;
    };
    var n_deletes: usize = 0;
    for (only.values()) |v| n_deletes += @intFromBool(v);
    if (dry) return .{ .removed = n_picked, .added = 0, .deletes = n_deletes, .partitions = parts };

    var files = std.array_list.Managed(fit.Layout.File).init(arena);
    var dropped = std.array_list.Managed(iw.Dropped).init(arena);
    var touched = std.array_list.Managed(iw.Touched).init(arena);
    var seen = std.array_list.Managed(iw.Dropped).init(arena);
    var change: iw.Change = .{ .operation = "replace" };
    for (live, picked, opened.layout.files) |l, k, f| {
        if (!k) continue;
        try files.append(f);
        try dropped.append(.{ .manifest = l.data.manifest, .path = l.data.recorded, .offset = null });
        try touched.append(.{ .recorded = l.data.recorded, .dv = if (l.dv) |x| .{ .manifest = x.manifest, .path = x.recorded, .offset = x.offset } else null });
        for (l.deletes) |x| try seen.append(.{ .manifest = x.manifest, .path = x.recorded, .offset = x.offset });
        change.removed_records += @max(0, l.data.rows);
        change.removed_size += @intCast(l.data.size orelse 0);
    }
    change.removed_data = dropped.items.len;
    for (only.keys(), only.values()) |x, gone| {
        if (!gone) continue;
        try dropped.append(.{ .manifest = x.manifest, .path = x.recorded, .offset = x.offset });
        if (x.kind == .equality) change.removed_equalities += @max(0, x.rows) else change.removed_positions += @max(0, x.rows);
        if (x.kind != .vector) change.removed_delete_size += @intCast(x.size orelse 0);
    }

    const v3 = p0.format_version == 3;
    var lay = opened.layout.*;
    lay.files = files.items;
    const cols = lay.schema.fields.len;
    if (v3) lay = try dml.withLineage(arena, lay);
    const p = try iw.plan(arena, target, .append, .{ .codec = p0.codec }, .{ .fields = lay.schema.fields[0..cols] });
    if (v3) {
        p.row_id_src = cols;
        p.row_seq_src = cols + 1;
    }
    const lay_ptr = try arena.create(fit.Layout);
    lay_ptr.* = lay;
    const sink = try iw.Sink.open(gpa, arena, p);
    const data = blk: {
        errdefer sink.abort();
        const src = try Folder.openLayout(arena, lay_ptr, null);
        const s = src.source();
        defer s.close();
        var batch_mem = std.heap.ArenaAllocator.init(pagecache.process);
        defer batch_mem.deinit();
        while (try s.next(batch_mem.allocator())) |b| {
            try sink.writeBatch(batch_mem.allocator(), b);
            _ = batch_mem.reset(.retain_capacity);
        }
        break :blk try sink.entries();
    };
    change.data = data;
    change.dropped = dropped.items;
    change.touched = touched.items;
    change.deletes_seen = seen.items;
    _ = try iw.commit(arena, p, change);
    return .{ .removed = n_picked, .added = data.len, .deletes = n_deletes, .partitions = parts };
}

pub const RolledBack = struct { from: i64, to: i64 };

/// Rolls table `target` back to an earlier snapshot, as Iceberg's
/// `rollback_to_snapshot` and `rollback_to_timestamp` do: `snapshot_id`, or the
/// newest snapshot made at or before `before_us`, either one the current snapshot
/// descends from, made current and the main branch's head in one commit (through
/// the table's catalog when it has one); no file is written or deleted. `dry` names
/// the snapshot only.
pub fn rollback(arena: std.mem.Allocator, target: []const u8, snapshot_id: ?i64, before_us: ?i64, now_ms: i64, dry: bool) !RolledBack {
    var attempt: usize = 0;
    while (attempt < dlog.max_attempts) : (attempt += 1) {
        const p = try iw.plan(arena, target, .append, .{}, .{ .fields = &.{} });
        const meta = p.meta orelse return refuse("{s} holds no Iceberg table", .{p.name});
        const cur = int64(meta.get("current-snapshot-id")) orelse return refuse("{s} has no snapshot to roll back from", .{p.name});
        var parents: std.AutoHashMapUnmanaged(i64, ?i64) = .empty;
        var times: std.AutoHashMapUnmanaged(i64, i64) = .empty;
        for (snapshots(meta)) |s| {
            if (s != .object) continue;
            const id = int64(s.object.get("snapshot-id")) orelse continue;
            try parents.put(arena, id, int64(s.object.get("parent-snapshot-id")));
            try times.put(arena, id, int64(s.object.get("timestamp-ms")) orelse 0);
        }
        var to: ?i64 = null;
        var at: ?i64 = cur;
        while (at) |id| {
            if (snapshot_id) |want| {
                if (id == want) {
                    to = id;
                    break;
                }
            } else if (before_us) |t| if ((times.get(id) orelse 0) * 1000 <= t) {
                to = id;
                break;
            };
            at = (parents.get(id) orelse break) orelse break;
        }
        const target_id = to orelse return if (snapshot_id) |id|
            refuse("{s} cannot roll back to snapshot {d}: it is not one the current snapshot descends from", .{ p.name, id })
        else
            refuse("{s} has no snapshot the current one descends from made at or before that time", .{p.name});
        if (dry or target_id == cur) return .{ .from = cur, .to = target_id };
        if (try setCurrent(arena, p, meta, cur, target_id, now_ms)) return .{ .from = cur, .to = target_id };
    }
    return refuse("{s}: another writer committed first {d} times in a row; it was not rolled back", .{ target, dlog.max_attempts });
}

/// Commits snapshot `to` as the current one and the main branch's head, on the
/// condition the branch still points at `from`; false when another writer won.
fn setCurrent(arena: std.mem.Allocator, p: *const iw.Plan, meta: std.json.ObjectMap, from: i64, to: i64, now_ms: i64) !bool {
    if (p.by_catalog) {
        var aw = std.Io.Writer.Allocating.init(arena);
        try aw.writer.print("{{\"requirements\":[{{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\",\"snapshot-id\":{d}}}],\"updates\":[{{\"action\":\"set-snapshot-ref\",\"ref-name\":\"main\",\"type\":\"branch\",\"snapshot-id\":{d}}}]}}", .{ from, to });
        const s = try catalog.Session.open(arena, p.target);
        return (try s.commit(aw.written())) != null;
    }
    var m = try meta.clone();
    try m.put("current-snapshot-id", .{ .integer = to });
    try m.put("last-updated-ms", .{ .integer = now_ms });
    var refs = if (m.get("refs")) |r| (if (r == .object) try r.object.clone() else std.json.ObjectMap.init(arena)) else std.json.ObjectMap.init(arena);
    var main = std.json.ObjectMap.init(arena);
    try main.put("snapshot-id", .{ .integer = to });
    try main.put("type", .{ .string = "branch" });
    try refs.put("main", .{ .object = main });
    try m.put("refs", .{ .object = refs });
    var log = std.json.Array.init(arena);
    if (m.get("snapshot-log")) |l| if (l == .array) try log.appendSlice(l.array.items);
    var entry = std.json.ObjectMap.init(arena);
    try entry.put("timestamp-ms", .{ .integer = now_ms });
    try entry.put("snapshot-id", .{ .integer = to });
    try log.append(.{ .object = entry });
    try m.put("snapshot-log", .{ .array = log });
    const dropped = try iw.logPrevious(arena, p, &m, meta, p.meta_version, p.meta_location, now_ms);
    const next = p.meta_version + 1;
    const bytes = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = m }, .{});
    const at = try msgfmt.allocPrint(arena, "{s}metadata/v{d}.metadata.json", .{ p.files_root, next });
    if (!try dlog.createIfAbsent(arena, at, bytes)) return false;
    iw.writeFile(arena, try std.mem.concat(arena, u8, &.{ p.files_root, "metadata/version-hint.text" }), try msgfmt.allocPrint(arena, "{d}", .{next})) catch {};
    iw.deleteOldMetadata(arena, p, m, dropped);
    return true;
}
