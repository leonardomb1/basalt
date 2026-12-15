//! Delta table maintenance, run by `CALL`: `vacuum` deletes the files no version
//! within the retention still needs, `optimize` compacts small data files.
//!
//! VACUUM keeps every file the table's newest version reads (its live data files
//! and their deletion vectors) and every file a `remove` still within the
//! retention names, as a reader of an older version may still open it; of the
//! rest, a file older than the retention is deleted. The retention is the
//! table's `delta.deletedFileRetentionDuration` (a week when unset), or a longer
//! one the call asks for; a shorter one is refused, as Spark refuses it, since a
//! concurrent writer's files not yet committed are as new as the retention lets
//! them be. A file's age is its modification time, a local file's from the file
//! system and an object's from its `Last-Modified`. The log (`_delta_log/`) and
//! every path a part of which starts with `_` or `.` are never touched, but for
//! the change data files under `_change_data/`, which no version reads and which
//! age out with the retention as data files do; nor is a file the store lists
//! outside the table's folder (`table.within`). Nothing
//! is committed: VACUUM changes no version, only which old ones stay readable.
//!
//! OPTIMIZE compacts a partition's small files (under the writer's 128 MiB roll)
//! into as few as the roll allows: of the live files a `where` predicate on the
//! partition columns keeps (all when none), a partition holding two or more small
//! files, or one file with a deletion vector, has those rewritten, their deleted
//! rows dropped. The commit removes the files read and adds the new ones, every
//! action with `dataChange` false, as the table's rows are unchanged; it fails as
//! a conflict only when a concurrent writer removed a file it read, so appends
//! carry on beside it.

const std = @import("std");
const HttpClient = @import("../../net/http_std.zig");
const delta = @import("delta.zig");
const ckpt = @import("delta_checkpoint.zig");
const dvs = @import("delta_dv.zig");
const write = @import("delta_write.zig");
const table = @import("table.zig");
const folder = @import("../../store/folder.zig");
const objstore = @import("../../store/objstore.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const merge = @import("delta_merge.zig");
const Folder = @import("../parquet/folder.zig").Folder;
const Guard = @import("../../exec/guard.zig").Guard;
const ast = @import("../../lang/ast.zig");
const sql_parser = @import("../../lang/sql_parser.zig");
const vec = @import("../../exec/eval/vec.zig");
const fmtnum = @import("../../exec/eval/format.zig");
const pagecache = @import("../../exec/pagecache.zig");
const testing = std.testing;

const refuse = table.refuse;

pub const Vacuumed = struct { deleted: usize, kept: usize };

/// VACUUM of `root`'s table: the retention `retain_ms` (null: the table's), the
/// clock `now_ms`. `dry` counts what it would delete and deletes nothing.
pub fn vacuum(arena: std.mem.Allocator, root: []const u8, retain_ms: ?i64, now_ms: i64, dry: bool) !Vacuumed {
    if (write.storeProblem(root)) |why| return refuse("cannot vacuum Delta table `{s}`: {s}", .{ root, why });
    const st = try delta.snapshotWholeAt(arena, root, .{});
    try st.checkProtocol();
    const fields = try write.tableFields(arena, st.name, st.schema_string orelse return refuse("{s} has no metaData action in its log", .{st.name}));
    try write.writable(st, fields, .append);
    const table_ms = ckpt.retentionMs(st.property("delta.deletedFileRetentionDuration"));
    const keep_ms = retain_ms orelse table_ms;
    if (keep_ms < table_ms)
        return refuse("VACUUM of {s} keeps files for {d} hours, less than the table's `delta.deletedFileRetentionDuration` of {d} hours; a writer's files not yet committed may be that new, so set the property lower to vacuum closer", .{ st.name, @divTrunc(keep_ms, 3_600_000), @divTrunc(table_ms, 3_600_000) });

    var needed = std.StringHashMapUnmanaged(void).empty;
    const whole = st.whole.?;
    for (whole.adds.values()) |a| try need(arena, &needed, st, root, a);
    const cutoff = now_ms -| keep_ms;
    for (whole.removes.values()) |r| {
        const at = if (r.object.get("deletionTimestamp")) |t| (if (t == .integer) t.integer else 0) else 0;
        if (at > cutoff) try need(arena, &needed, st, root, r);
    }

    const listed = try folder.listRaw(arena, root);
    var client: ?HttpClient = null;
    defer if (client) |*c| c.deinit();
    var out = Vacuumed{ .deleted = 0, .kept = 0 };
    for (listed) |u| {
        const rel = folder.below(u, root);
        if (hidden(rel) or !table.within(root, u)) continue;
        if (needed.contains(rel)) {
            out.kept += 1;
            continue;
        }
        const made = (try table.modifiedMs(arena, u, &client)) orelse continue;
        if (made > cutoff) continue;
        if (dry) {
            out.deleted += 1;
            continue;
        }
        if (objstore.isUrl(u)) try (try objstore.parse(arena, u)).delete(arena, &client.?) else std.fs.cwd().deleteFile(u) catch |e| if (e != error.FileNotFound) return e;
        out.deleted += 1;
    }
    return out;
}

pub const Optimized = struct { removed: usize, added: usize, partitions: usize };

/// OPTIMIZE of `root`'s table, its files kept by `where` (SQL over the partition
/// columns; null: every file), written through a sink on `gpa` taking `opts`. `dry`
/// picks the files and rewrites and commits nothing, so `added` stays 0.
pub fn optimize(gpa: std.mem.Allocator, arena: std.mem.Allocator, root: []const u8, where: ?[]const u8, opts: merge.Opts, dry: bool) !Optimized {
    if (write.storeProblem(root)) |why| return refuse("cannot optimize Delta table `{s}`: {s}", .{ root, why });
    const st = try delta.snapshot(arena, root, .{}, null);
    try st.checkProtocol();
    const fields = try write.tableFields(arena, st.name, st.schema_string orelse return refuse("{s} has no metaData action in its log", .{st.name}));
    try write.writable(st, fields, .append);
    for (st.writer_features) |f| if (std.mem.eql(u8, f, "clustering"))
        return refuse("{s} is liquid-clustered (writer feature `clustering`); its OPTIMIZE clusters as it compacts, which basalt does not, and compacting its clustered files into unclustered ones would undo that, so run OPTIMIZE there", .{st.name});
    const all = st.files.values();
    if (all.len == 0) return .{ .removed = 0, .added = 0, .partitions = 0 };
    const fl = try delta.layoutOf(arena, st, root, all);
    const pred: ?*ast.Expr = if (where) |t| blk: {
        var d: sql_parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        break :blk sql_parser.parseExprStr(arena, t, &d) catch
            return refuse("`delta_optimize`'s predicate `{s}` is not an expression: {s}", .{ t, d.msg });
    } else null;
    const names = st.part_cols;
    var groups = std.StringArrayHashMapUnmanaged(std.ArrayListUnmanaged(usize)).empty;
    for (fl.files, all, 0..) |f, a, i| {
        if (pred) |e| {
            const v = vec.constEval(arena, e, names, f.parts) catch
                return refuse("`delta_optimize`'s predicate `{s}` may name only {s}'s partition columns ({s})", .{ where.?, st.name, if (names.len == 0) "it has none" else try std.mem.join(arena, ", ", names) });
            if (!(v == .bool and v.bool)) continue;
        }
        const small = (a.size orelse 0) < write.roll_bytes or a.dv != null;
        if (!small) continue;
        var key = std.array_list.Managed(u8).init(arena);
        for (f.parts) |pv| {
            try key.appendSlice(try fmtnum.valueToString(arena, pv));
            try key.append(0);
        }
        const g = try groups.getOrPut(arena, key.items);
        if (!g.found_existing) g.value_ptr.* = .empty;
        try g.value_ptr.append(arena, i);
    }
    var picks = std.array_list.Managed(delta.Add).init(arena);
    var parts: usize = 0;
    for (groups.values()) |g| {
        const one_dv = g.items.len == 1 and all[g.items[0]].dv != null;
        if (g.items.len < 2 and !one_dv) continue;
        parts += 1;
        for (g.items) |i| try picks.append(all[i]);
    }
    if (picks.items.len == 0) return .{ .removed = 0, .added = 0, .partitions = 0 };
    if (dry) return .{ .removed = picks.items.len, .added = 0, .partitions = parts };

    const keeps_rows = keepsRows(st);
    const read_lay = blk: {
        const l = try delta.rawVariants(arena, (try delta.layoutOf(arena, st, root, picks.items)).layout);
        break :blk if (keeps_rows) try delta.withRows(arena, st, l) else l;
    };
    const plan_schema = if (keeps_rows) (try delta.withRows(arena, st, fl.layout)).schema else fl.layout.schema;
    const p = try write.plan(arena, root, .append, false, null, .snappy, plan_schema);
    p.optimize = true;
    const sink = try write.Sink.open(gpa, arena, p, opts);
    var g = Guard(*write.Sink).init(sink);
    defer g.abort();
    const lay_ptr = try arena.create(@TypeOf(read_lay));
    lay_ptr.* = read_lay;
    const src = try Folder.openLayout(arena, lay_ptr, null);
    var batch_mem = std.heap.ArenaAllocator.init(pagecache.process);
    defer batch_mem.deinit();
    const s = src.source();
    defer s.close();
    while (try s.next(batch_mem.allocator())) |b| {
        try sink.writeBatch(batch_mem.allocator(), b);
        _ = batch_mem.reset(.retain_capacity);
    }
    sink.compacting = picks.items;
    try g.close();
    return .{ .removed = picks.items.len, .added = sink.n_added, .partitions = parts };
}

/// Whether `st`'s table keeps its rows' ids through a rewrite: writer feature
/// `rowTracking` with `delta.enableRowTracking`.
pub fn keepsRows(st: *const delta.State) bool {
    const on = for (st.writer_features) |f| {
        if (std.mem.eql(u8, f, "rowTracking")) break true;
    } else false;
    if (!on) return false;
    const t = st.property("delta.enableRowTracking") orelse return false;
    return std.ascii.eqlIgnoreCase(std.mem.trim(u8, t, " "), "true");
}

/// Puts the files action `a` (an `add` or `remove`) names in `set`, as paths
/// below `root`: its data file and its deletion vector's file.
fn need(arena: std.mem.Allocator, set: *std.StringHashMapUnmanaged(void), st: *const delta.State, root: []const u8, a: std.json.Value) !void {
    if (a != .object) return;
    const p = a.object.get("path") orelse return;
    if (p != .string) return;
    const decoded = try table.percentDecode(arena, p.string);
    try set.put(arena, try below(arena, root, decoded), {});
    const dv = a.object.get("deletionVector") orelse return;
    if (dv != .object) return;
    const d = dvs.descriptor(st.name, decoded, dv) catch return;
    if (d.storage == 'i') return;
    try set.put(arena, try below(arena, root, try dvs.location(arena, root, d)), {});
}

/// A path the log names as a path below `root`: as written when relative, with
/// the root cut off when absolute.
fn below(arena: std.mem.Allocator, root: []const u8, path: []const u8) ![]const u8 {
    const full = table.mapPath(arena, root, path) catch return path;
    return folder.below(full, root);
}

/// Whether a path below the root is one VACUUM never deletes: in the log, or with
/// any part starting `_` or `.`.
fn hidden(rel: []const u8) bool {
    const r = if (std.mem.startsWith(u8, rel, "_change_data/")) rel["_change_data/".len..] else rel;
    var it = std.mem.splitAny(u8, r, "/\\");
    while (it.next()) |part| if (part.len > 0 and (part[0] == '_' or part[0] == '.')) return true;
    return false;
}

test "VACUUM never touches the log or a hidden path" {
    try testing.expect(hidden("_delta_log/00000000000000000000.json"));
    try testing.expect(hidden("x=1/.part.crc"));
    try testing.expect(!hidden("_change_data/c.parquet"));
    try testing.expect(!hidden("_change_data/x=1/cdc-0.parquet"));
    try testing.expect(hidden("_change_data/.c.parquet.crc"));
    try testing.expect(!hidden("x=1/part-0.parquet"));
    try testing.expect(!hidden("deletion_vector_1.bin"));
}

test "VACUUM deletes only files below the table's folder, whatever its store lists" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Fake = @import("../../testing/http_fake.zig").FakeServer;
    const reply = Fake.reply;
    const blobs = "<EnumerationResults><Blobs><Blob><Name>t/_delta_log/00000000000000000000.json</Name></Blob>";
    const commit =
        \\{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
        \\{"metaData":{"id":"v","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":0}}
        \\{"add":{"path":"live.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true}}
        \\
    ;
    var srv: Fake = undefined;
    try srv.start(&.{
        reply("200 OK", "", blobs ++ "</Blobs><NextMarker/></EnumerationResults>"),
        reply("200 OK", "", commit),
        reply("200 OK", "", commit),
        reply("200 OK", "", blobs ++ "<Blob><Name>t/live.parquet</Name></Blob><Blob><Name>other/victim.parquet</Name></Blob></Blobs><NextMarker/></EnumerationResults>"),
        reply("200 OK", "last-modified: Mon, 01 Jan 2024 00:00:00 GMT\r\n", ""),
        reply("202 Accepted", "", ""),
    });
    defer srv.stop();
    try @import("../../store/azure.zig").register("vacuum_listing", .{ .account = "devstoreaccount1", .endpoint = try srv.url(a, ""), .sas_token = "sv=x&sig=y" });
    const v = try vacuum(a, "az://vacuum_listing/ctr/t/", null, std.time.milliTimestamp(), false);
    try testing.expectEqual(@as(usize, 0), v.deleted);
    try testing.expectEqual(@as(usize, 1), v.kept);
    try testing.expectEqual(@as(usize, 4), srv.requests());
}

pub const Restored = struct { from: u64, to: u64, removed: usize, added: usize };

/// RESTORE of `root`'s table to the version `at` names, as Delta's `RESTORE TABLE`
/// does: one commit removing the live files that version did not read and adding
/// back the ones it read that are gone, each as that version had it (its deletion
/// vector, statistics and row ids), and its schema, partitioning and properties
/// when they differ; the protocol stays as it is. A file a VACUUM deleted fails it,
/// naming the file; a concurrent commit makes it a conflict. `dry` counts.
pub fn restore(arena: std.mem.Allocator, root: []const u8, at: table.At, now_ms: i64, dry: bool) !Restored {
    if (write.storeProblem(root)) |why| return refuse("cannot restore Delta table `{s}`: {s}", .{ root, why });
    const now = try delta.snapshot(arena, root, .{}, null);
    try now.checkProtocol();
    const fields = try write.tableFields(arena, now.name, now.schema_string orelse return refuse("{s} has no metaData action in its log", .{now.name}));
    try write.writable(now, fields, .replace);
    const then = try delta.snapshot(arena, root, at, null);
    if (then.version == now.version) return .{ .from = now.version, .to = then.version, .removed = 0, .added = 0 };
    var was: std.StringHashMapUnmanaged(void) = .empty;
    var is: std.StringHashMapUnmanaged(void) = .empty;
    for (then.files.values()) |f| try was.put(arena, try fileId(arena, f), {});
    for (now.files.values()) |f| try is.put(arena, try fileId(arena, f), {});
    var removes = std.array_list.Managed(delta.Add).init(arena);
    var adds = std.array_list.Managed(delta.Add).init(arena);
    for (now.files.values()) |f| if (!was.contains(try fileId(arena, f))) try removes.append(f);
    for (then.files.values()) |f| if (!is.contains(try fileId(arena, f))) try adds.append(f);
    var client: ?HttpClient = null;
    defer if (client) |*c| c.deinit();
    for (adds.items) |f| if ((try table.modifiedMs(arena, try table.readPath(arena, now.key_root, "", try table.percentDecode(arena, f.raw)), &client)) == null)
        return refuse("{s} cannot be restored to version {d}: its file `{s}` is gone (a VACUUM deleted it)", .{ now.name, then.version, f.raw });
    const out = Restored{ .from = now.version, .to = then.version, .removed = removes.items.len, .added = adds.items.len };
    if (dry) return out;
    const dlog = @import("delta_log.zig");
    const jsontext = @import("../../exec/jsontext.zig");
    var aw = std.Io.Writer.Allocating.init(arena);
    const w = &aw.writer;
    const txn = dlog.uuid();
    try w.print("{{\"commitInfo\":{{\"timestamp\":{d},\"operation\":\"RESTORE\",\"operationParameters\":{{\"version\":{d},\"timestamp\":null}}", .{ now_ms, then.version });
    var ict: ?i64 = null;
    if (now.property("delta.enableInCommitTimestamps")) |on| if (@import("../../exec/textconv.zig").boolText(.delta_property, on) orelse false) {
        ict = @max(now_ms, (now.last_ict orelse 0) + 1);
        try w.print(",\"inCommitTimestamp\":{d}", .{ict.?});
    };
    try w.print(",\"isBlindAppend\":false,\"engineInfo\":\"basalt/{s}\",\"txnId\":\"{s}\"}}}}\n", .{ @import("build_options").version, &txn });
    if (then.meta_raw) |m| if (!std.mem.eql(u8, then.schema_string orelse "", now.schema_string orelse "") or !sameJson(then.meta_raw, now.meta_raw)) {
        try w.writeAll("{\"metaData\":");
        try std.json.Stringify.value(m, .{}, w);
        try w.writeAll("}\n");
    };
    for (removes.items) |f| {
        try w.writeAll("{\"remove\":{\"path\":");
        try jsontext.string(w, f.raw);
        try w.print(",\"deletionTimestamp\":{d},\"dataChange\":true,\"extendedFileMetadata\":true,\"partitionValues\":", .{now_ms});
        if (f.parts) |pv| try std.json.Stringify.value(pv, .{}, w) else try w.writeAll("{}");
        if (f.size) |s| try w.print(",\"size\":{d}", .{s});
        if (f.dv) |dv| {
            try w.writeAll(",\"deletionVector\":");
            try std.json.Stringify.value(dv, .{}, w);
        }
        try w.writeAll("}}\n");
    }
    for (adds.items) |f| {
        try w.writeAll("{\"add\":{\"path\":");
        try jsontext.string(w, f.raw);
        try w.writeAll(",\"partitionValues\":");
        if (f.parts) |pv| try std.json.Stringify.value(pv, .{}, w) else try w.writeAll("{}");
        if (f.size) |s| try w.print(",\"size\":{d}", .{s});
        try w.print(",\"modificationTime\":{d},\"dataChange\":true", .{now_ms});
        if (f.stats) |s| {
            try w.writeAll(",\"stats\":");
            try jsontext.string(w, s);
        }
        if (f.dv) |dv| {
            try w.writeAll(",\"deletionVector\":");
            try std.json.Stringify.value(dv, .{}, w);
        }
        if (f.base_row_id) |b| try w.print(",\"baseRowId\":{d}", .{b});
        if (f.row_version) |v| try w.print(",\"defaultRowCommitVersion\":{d}", .{v});
        try w.writeAll("}}\n");
    }
    const read_set = try arena.alloc([]const u8, now.files.count());
    for (read_set, now.files.values()) |*r, f| r.* = f.raw;
    var ts = dlog.TableStore{ .root = root };
    const version = try dlog.commit(arena, ts.store(), now.name, .{
        .kind = .replace,
        .read_version = now.version,
        .txn_id = &txn,
        .body = aw.written(),
        .added = &.{},
        .read_set = read_set,
        .key_root = now.key_root,
        .ict = ict,
    });
    if (@import("delta_uniform.zig").wanted(now.property("delta.universalFormat.enabledFormats")))
        @import("delta_uniform.zig").convert(arena, root, version) catch {};
    return out;
}

/// A live file as a version reads it: its path and its deletion vector.
fn fileId(arena: std.mem.Allocator, f: delta.Add) ![]const u8 {
    const dv = if (f.dv) |d| try std.json.Stringify.valueAlloc(arena, d, .{}) else "";
    return std.mem.concat(arena, u8, &.{ f.raw, "\x00", dv });
}

fn sameJson(a: ?std.json.Value, b: ?std.json.Value) bool {
    var ab: [1 << 16]u8 = undefined;
    var bb: [1 << 16]u8 = undefined;
    var aw = std.Io.Writer.fixed(&ab);
    var bw = std.Io.Writer.fixed(&bb);
    std.json.Stringify.value(a orelse std.json.Value.null, .{}, &aw) catch return false;
    std.json.Stringify.value(b orelse std.json.Value.null, .{}, &bw) catch return false;
    return std.mem.eql(u8, aw.buffered(), bw.buffered());
}
