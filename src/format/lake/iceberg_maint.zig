//! Maintenance of an Iceberg table: expiring its old snapshots, as Iceberg's own
//! `expire_snapshots` does. A snapshot is kept when it is the current one, a ref
//! (branch or tag) names it, it is one of the newest `min-snapshots-to-keep` of the
//! main branch's history, or it is younger than `max-snapshot-age-ms`; the table's
//! `history.expire.*` properties give both, a call's arguments override them. The
//! rest are removed from the metadata in one commit (through the table's catalog
//! when it has one), and then the files only they reached are deleted: manifest
//! lists, manifests, and data and delete files no kept snapshot reads. A file is
//! deleted only after the commit, so a reader of the new metadata never misses one.

const std = @import("std");
const HttpClient = @import("../../net/http_std.zig");
const http_client = @import("../../net/http_client.zig");
const objstore = @import("../../store/objstore.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const dlog = @import("delta_log.zig");
const iceberg = @import("iceberg.zig");
const catalog = @import("iceberg_catalog.zig");
const iw = @import("iceberg_write.zig");
const itypes = @import("iceberg_types.zig");
const table = @import("table.zig");

const refuse = table.refuse;
const int64 = itypes.int64;
const str = itypes.str;

/// Iceberg's defaults for `history.expire.max-snapshot-age-ms` (5 days) and
/// `history.expire.min-snapshots-to-keep`.
const default_age_ms: i64 = 5 * 24 * 3_600_000;
const default_keep: i64 = 1;

pub const Expired = struct { snapshots: usize, files: usize };

/// Expires the snapshots of table `target` older than `older_than_ms` (else the
/// table's age), keeping at least `retain_last` of the main branch's newest (else
/// the table's count); under `dry` only counts what it would remove.
pub fn expireSnapshots(arena: std.mem.Allocator, target: []const u8, older_than_ms: ?i64, retain_last: ?i64, now_ms: i64, dry: bool) !Expired {
    var attempt: usize = 0;
    while (attempt < dlog.max_attempts) : (attempt += 1) {
        const p = try iw.plan(arena, target, .append, false, null, .snappy, .{ .fields = &.{} });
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
        var it = dead.keyIterator();
        while (it.next()) |k| if (!live.contains(k.*)) try files.append(k.*);
        if (dry) return .{ .snapshots = gone.items.len, .files = files.items.len };
        if (!try commit(arena, p, meta, gone.items, keep, now_ms)) continue;
        var client: ?HttpClient = null;
        defer if (client) |*c| c.deinit();
        for (files.items) |f| try remove(arena, try iceberg.localPath(arena, p.name, p.files_root, meta, f), &client);
        return .{ .snapshots = gone.items.len, .files = files.items.len };
    }
    return refuse("{s}: another writer committed first {d} times in a row; no snapshot was expired", .{ target, dlog.max_attempts });
}

fn snapshots(meta: std.json.ObjectMap) []const std.json.Value {
    const v = meta.get("snapshots") orelse return &.{};
    return if (v == .array) v.array.items else &.{};
}

fn property(meta: std.json.ObjectMap, key: []const u8) ?i64 {
    const props = meta.get("properties") orelse return null;
    if (props != .object) return null;
    const t = str(props.object.get(key)) orelse return null;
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
    try iw.logPrevious(arena, p, &m, meta, p.meta_version, p.meta_location, now_ms);
    const next = p.meta_version + 1;
    const bytes = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = m }, .{});
    const at = try msgfmt.allocPrint(arena, "{s}metadata/v{d}.metadata.json", .{ p.files_root, next });
    if (!try dlog.createIfAbsent(arena, at, bytes)) return false;
    iw.writeFile(arena, try std.mem.concat(arena, u8, &.{ p.files_root, "metadata/version-hint.text" }), try msgfmt.allocPrint(arena, "{d}", .{next})) catch {};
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

fn remove(arena: std.mem.Allocator, path: []const u8, client: *?HttpClient) !void {
    if (objstore.isUrl(path)) {
        if (client.* == null) client.* = http_client.initClient(arena);
        return (try objstore.parse(arena, path)).delete(arena, &client.*.?);
    }
    std.fs.cwd().deleteFile(path) catch |e| if (e != error.FileNotFound) return e;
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
