//! A Unity Catalog, a `CREATE CONNECTION name TYPE unity`: what a read or write of
//! `name.catalog.schema.table` asks it, through its Delta API
//! (`…/api/2.1/unity-catalog/delta/v1/…`). The parser turns such a name into the
//! path `unity://name/catalog/schema/table/` (`name.schema.table` taking the
//! connection's `catalog`), and planning turns that path into the table's storage
//! location, where it is read and written as any Delta table's folder, with the
//! storage's own credentials (`AWS_*`, an `az://` connection), not ones the catalog
//! may vend.
//!
//! A table the catalog manages (`catalogManaged`, a MANAGED table) is the catalog's
//! to commit: its ratified commits the catalog has not yet published are read from
//! `_delta_log/_staged_commits/`, as the catalog names them, and a commit is written
//! there and then added through the catalog (`add-commit`), its schema, properties,
//! partitioning and protocol with it when it changes them, before it is published
//! as `_delta_log/<v>.json` and the catalog told so. A write to a table the catalog
//! does not have creates a MANAGED one: a staging table gives its location, its first
//! version is written there with the protocol and properties the catalog asks of a
//! managed table, and the table is then registered.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const percent = @import("../../base/percent.zig");
const platform = @import("../../base/platform.zig");
const http_client = @import("../../net/http_client.zig");
const remotefs = @import("../../store/remotefs.zig");
const objstore = @import("../../store/objstore.zig");
const dlog = @import("delta_log.zig");
const table = @import("table.zig");

const refuse = table.refuse;

pub const scheme = "unity://";

pub const Conn = struct {
    uri: []const u8,
    token: ?[]const u8 = null,
    catalog: ?[]const u8 = null,
};

const Names = remotefs.Registry(Conn, false);
pub const register = Names.put;

/// Whether `name` is a declared Unity Catalog connection.
pub fn known(name: []const u8) bool {
    return Names.get(name) != null;
}

pub fn isUrl(path: []const u8) bool {
    return std.ascii.startsWithIgnoreCase(path, scheme);
}

/// How a script names catalog table `url`: `conn.catalog.schema.table`.
pub fn shown(arena: std.mem.Allocator, url: []const u8) ![]const u8 {
    if (!isUrl(url)) return url;
    const out = try arena.dupe(u8, std.mem.trimRight(u8, url[scheme.len..], "/"));
    std.mem.replaceScalar(u8, out, '/', '.');
    return out;
}

pub const Ref = struct { conn: []const u8, catalog: []const u8, schema: []const u8, name: []const u8 };

/// `unity://conn/catalog/schema/table/` (or `…/schema/table/` with the connection's
/// catalog) split into its parts.
pub fn parseUrl(arena: std.mem.Allocator, url: []const u8) !Ref {
    var parts = std.array_list.Managed([]const u8).init(arena);
    var it = std.mem.tokenizeScalar(u8, url[scheme.len..], '/');
    while (it.next()) |p| try parts.append(p);
    const p = parts.items;
    if (p.len == 4) return .{ .conn = p[0], .catalog = p[1], .schema = p[2], .name = p[3] };
    if (p.len == 3) {
        const c = Names.get(p[0]) orelse return unknown(p[0]);
        const cat = c.catalog orelse return refuse("`{s}.{s}.{s}` names no catalog: write `{s}.catalog.schema.table`, or give connection `{s}` a `catalog`", .{ p[0], p[1], p[2], p[0], p[0] });
        return .{ .conn = p[0], .catalog = cat, .schema = p[1], .name = p[2] };
    }
    return refuse("`{s}` names no Unity Catalog table: write `conn.catalog.schema.table`", .{try shown(arena, url)});
}

fn unknown(conn: []const u8) anyerror {
    return refuse("`{s}` is no Unity Catalog connection: declare it with CREATE CONNECTION {s} TYPE unity OPTIONS (uri = '…')", .{ conn, conn });
}

/// A table as the catalog has it.
pub const Table = struct {
    uuid: []const u8,
    /// Its storage location as the catalog gives it, and as basalt reads it (ending `/`).
    uri: []const u8,
    root: []const u8,
    managed: bool,
    latest: ?u64,
    commits: []const Commit,
    maintenance: []const []const u8,
};

pub const Commit = struct { version: u64, file_name: []const u8 };

/// The catalog-managed tables planning met, by root, so a read of the root takes
/// their ratified commits and a commit goes through their catalog.
var managed_mutex: std.Thread.Mutex = .{};
var managed: std.StringHashMapUnmanaged(Managed) = .empty;

pub const Managed = struct { url: []const u8, uuid: []const u8, uri: []const u8 };

/// The catalog-managed table at `root`, if planning located one there.
pub fn managedAt(root: []const u8) ?Managed {
    managed_mutex.lock();
    defer managed_mutex.unlock();
    return managed.get(root);
}

fn remember(root: []const u8, m: Managed) !void {
    managed_mutex.lock();
    defer managed_mutex.unlock();
    if (managed.contains(root)) return;
    const a = platform.gpa;
    try managed.put(a, try a.dupe(u8, root), .{ .url = try a.dupe(u8, m.url), .uuid = try a.dupe(u8, m.uuid), .uri = try a.dupe(u8, m.uri) });
}

/// A table `url` names, as it is read: its root, remembered when the catalog
/// manages it. Null when the catalog has no such table.
pub fn locate(arena: std.mem.Allocator, url: []const u8) !?Table {
    const s = try Session.open(arena, url);
    const t = (try s.loadTable()) orelse return null;
    if (t.managed) try remember(t.root, .{ .url = url, .uuid = t.uuid, .uri = t.uri });
    return t;
}

/// `url`'s table's root, refusing a table the catalog lacks.
pub fn rootOf(arena: std.mem.Allocator, url: []const u8) ![]const u8 {
    const t = (try locate(arena, url)) orelse {
        const r = try parseUrl(arena, url);
        return refuse("Unity Catalog `{s}` has no table `{s}.{s}.{s}`", .{ r.conn, r.catalog, r.schema, r.name });
    };
    return t.root;
}

/// A catalog reached for one table: its Delta API's base URL and the header that
/// authenticates every call.
pub const Session = struct {
    arena: std.mem.Allocator,
    ref: Ref,
    headers: []const std.http.Header,
    tables_url: []const u8,
    table_url: []const u8,
    staging_url: []const u8,

    pub fn open(arena: std.mem.Allocator, url: []const u8) !Session {
        const ref = try parseUrl(arena, url);
        const conn = Names.get(ref.conn) orelse return unknown(ref.conn);
        var headers = std.array_list.Managed(std.http.Header).init(arena);
        if (conn.token) |t| try headers.append(.{ .name = "Authorization", .value = try std.mem.concat(arena, u8, &.{ "Bearer ", t }) });
        var base = std.array_list.Managed(u8).init(arena);
        try base.appendSlice(std.mem.trimRight(u8, conn.uri, "/"));
        try base.appendSlice("/api/2.1/unity-catalog/delta/v1/catalogs/");
        try percent.encode(&base, ref.catalog);
        try base.appendSlice("/schemas/");
        try percent.encode(&base, ref.schema);
        const schema_url = try arena.dupe(u8, base.items);
        try base.appendSlice("/tables/");
        try percent.encode(&base, ref.name);
        return .{
            .arena = arena,
            .ref = ref,
            .headers = headers.items,
            .tables_url = try std.mem.concat(arena, u8, &.{ schema_url, "/tables" }),
            .table_url = base.items,
            .staging_url = try std.mem.concat(arena, u8, &.{ schema_url, "/staging-tables" }),
        };
    }

    pub fn shownName(self: *const Session) ![]const u8 {
        return msgfmt.allocPrint(self.arena, "{s}.{s}.{s}", .{ self.ref.catalog, self.ref.schema, self.ref.name });
    }

    /// The table, null when the catalog has none of that name.
    pub fn loadTable(self: *const Session) !?Table {
        const reply = try send(self.arena, self.ref.conn, .{ .url = self.table_url, .headers = self.headers });
        if (reply.code == 404) return null;
        if (reply.code != 200) return status(self.ref.conn, "loading the table", reply);
        const v = try self.json(reply.body, "loading");
        const md = v.object.get("metadata") orelse return refuse("Unity Catalog `{s}` answered loading `{s}` without its metadata", .{ self.ref.conn, try self.shownName() });
        const loc = text(md.object.get("location")) orelse return refuse("Unity Catalog `{s}` gives table `{s}` no location", .{ self.ref.conn, try self.shownName() });
        var commits = std.array_list.Managed(Commit).init(self.arena);
        if (v.object.get("commits")) |cs| if (cs == .array) for (cs.array.items) |c| {
            if (c != .object) continue;
            const ver = try self.version(int(c.object.get("version")) orelse continue);
            try commits.append(.{ .version = ver, .file_name = try self.stagedName(ver, text(c.object.get("file-name")) orelse continue) });
        };
        var ops = std.array_list.Managed([]const u8).init(self.arena);
        if (v.object.get("allowed-maintenance-operations")) |xs| if (xs == .array) for (xs.array.items) |x| if (text(x)) |t| try ops.append(t);
        const root = try self.rootFor(loc);
        const latest = int(v.object.get("latest-table-version"));
        return .{
            .uuid = text(md.object.get("table-uuid")) orelse "",
            .uri = loc,
            .root = root,
            .managed = std.ascii.eqlIgnoreCase(text(md.object.get("table-type")) orelse "", "MANAGED"),
            .latest = if (latest) |l| try self.version(l) else null,
            .commits = commits.items,
            .maintenance = ops.items,
        };
    }

    /// A staging table for a new managed table: its id, location and the protocol
    /// and properties the catalog asks of it.
    pub fn stage(self: *const Session) !std.json.ObjectMap {
        var aw = std.Io.Writer.Allocating.init(self.arena);
        try aw.writer.writeAll("{\"name\":");
        try std.json.Stringify.value(self.ref.name, .{}, &aw.writer);
        try aw.writer.writeByte('}');
        const reply = try self.post(self.staging_url, aw.written());
        if (reply.code != 200) return status(self.ref.conn, "creating a staging table", reply);
        return (try self.json(reply.body, "staging")).object;
    }

    /// Registers a table whose first version is written (a CreateTableRequest).
    pub fn createTable(self: *const Session, body: []const u8) !void {
        const reply = try self.post(self.tables_url, body);
        if (reply.code != 200) return status(self.ref.conn, "creating the table", reply);
    }

    /// Updates the table (an UpdateTableRequest): true when it took, false when
    /// another writer's commit came first (409).
    pub fn update(self: *const Session, body: []const u8) !bool {
        const reply = try self.post(self.table_url, body);
        if (reply.code == 409) return false;
        if (reply.code != 200) return status(self.ref.conn, "the commit", reply);
        return true;
    }

    fn post(self: *const Session, url: []const u8, body: []const u8) !http_client.Reply {
        return send(self.arena, self.ref.conn, .{ .url = url, .method = .post, .content_type = "application/json", .body = body, .headers = self.headers });
    }

    fn json(self: *const Session, body: []const u8, comptime what: []const u8) !std.json.Value {
        const v = std.json.parseFromSliceLeaky(std.json.Value, self.arena, body, .{}) catch
            return refuse("Unity Catalog `{s}` answered " ++ what ++ " `{s}` with no JSON", .{ self.ref.conn, try self.shownName() });
        if (v != .object) return refuse("Unity Catalog `{s}` answered " ++ what ++ " `{s}` with no JSON object", .{ self.ref.conn, try self.shownName() });
        return v;
    }

    /// A table version the catalog gives, refused when negative.
    fn version(self: *const Session, v: i64) !u64 {
        return std.math.cast(u64, v) orelse refuse("Unity Catalog `{s}` gives table `{s}` version {d}, which is negative; a Delta table's versions count up from 0", .{ self.ref.conn, try self.shownName(), v });
    }

    /// The staged file of ratified commit `v` the catalog names, refused unless it
    /// is the Delta protocol's `<v as 20 digits>.<uuid>.json`, so it is a file of
    /// `_delta_log/_staged_commits/` and of that commit.
    fn stagedName(self: *const Session, v: u64, name: []const u8) ![]const u8 {
        const digits = 20;
        const uuid_text = 36;
        const shaped = name.len == digits + 1 + uuid_text + ".json".len and name[digits] == '.' and
            std.mem.endsWith(u8, name, ".json") and @import("../uuid.zig").isText(name[digits + 1 ..][0..uuid_text]) and
            for (name[0..digits]) |c| {
                if (!std.ascii.isDigit(c)) break false;
            } else true;
        const n: ?u64 = if (shaped) std.fmt.parseInt(u64, name[0..digits], 10) catch null else null;
        if (n != null and n.? == v) return name;
        return refuse("Unity Catalog `{s}` gives table `{s}`'s commit {d} the file-name `{s}`, which is not `<version>.<uuid>.json` ({d:0>20}.<uuid>.json), the staged commit file the Delta protocol names; basalt reads a ratified commit only from such a file in _delta_log/_staged_commits/", .{ self.ref.conn, try self.shownName(), v, name, v });
    }

    /// A storage location the catalog gives the table, as basalt reads and writes
    /// it (ending in `/`): refused when relative, and when local (`file:` or a bare
    /// path) unless the catalog is reached on a loopback host, as a dev server's
    /// local tables are, since another machine's catalog would otherwise have this
    /// machine's disk read and written.
    pub fn rootFor(self: *const Session, loc: []const u8) ![]const u8 {
        const p = try table.mapPath(self.arena, "", loc);
        if (std.mem.indexOf(u8, p, "://") == null) {
            if (!std.fs.path.isAbsolute(p))
                return refuse("Unity Catalog `{s}` gives table `{s}` the location `{s}`, which is relative; a table's storage location is absolute (s3://…, abfss://…, az://…, file:///…)", .{ self.ref.conn, try self.shownName(), loc });
            const uri = (Names.get(self.ref.conn) orelse return unknown(self.ref.conn)).uri;
            if (!onLoopback(uri))
                return refuse("Unity Catalog `{s}` gives table `{s}` the local location `{s}`, but the catalog at `{s}` is not on a loopback host (localhost, 127.0.0.1, ::1): basalt takes a local location only from a catalog on this machine, as a dev server's, so another machine's catalog cannot have this one's disk read and written; give the table a location in object storage", .{ self.ref.conn, try self.shownName(), loc, uri });
        }
        return if (std.mem.endsWith(u8, p, "/")) p else std.mem.concat(self.arena, u8, &.{ p, "/" });
    }
};

/// Whether catalog `uri` is reached on this machine: its host is `localhost`, an
/// address in 127.0.0.0/8, or `::1`.
fn onLoopback(uri: []const u8) bool {
    const u = std.Uri.parse(uri) catch return false;
    const host = switch (u.host orelse return false) {
        .raw, .percent_encoded => |h| h,
    };
    if (std.ascii.eqlIgnoreCase(host, "localhost") or std.mem.eql(u8, host, "[::1]") or std.mem.eql(u8, host, "::1")) return true;
    var parts = std.mem.splitScalar(u8, host, '.');
    if (!std.mem.eql(u8, parts.first(), "127")) return false;
    var n: usize = 1;
    while (parts.next()) |part| : (n += 1) {
        for (part) |c| if (!std.ascii.isDigit(c)) return false;
        _ = std.fmt.parseInt(u8, part, 10) catch return false;
    }
    return n == 4;
}

fn text(v: ?std.json.Value) ?[]const u8 {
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

fn send(arena: std.mem.Allocator, name: []const u8, req: http_client.Request) !http_client.Reply {
    const reply = http_client.request(platform.gpa, req, .{}) catch |e| {
        if (e == error.OutOfMemory) return e;
        return refuse("Unity Catalog `{s}` could not be reached at `{s}` ({s})", .{ name, req.url, @errorName(e) });
    };
    defer platform.gpa.free(reply.body);
    return .{ .code = reply.code, .body = try arena.dupe(u8, reply.body) };
}

fn status(name: []const u8, what: []const u8, reply: http_client.Reply) anyerror {
    var mem = std.heap.ArenaAllocator.init(platform.gpa);
    defer mem.deinit();
    const said: []const u8 = blk: {
        const v = std.json.parseFromSliceLeaky(std.json.Value, mem.allocator(), reply.body, .{}) catch break :blk reply.body[0..@min(reply.body.len, 300)];
        const err = if (v == .object) v.object.get("error") else null;
        const m = if (err != null and err.? == .object) err.?.object.get("message") else null;
        break :blk if (m != null and m.? == .string) m.?.string else reply.body[0..@min(reply.body.len, 300)];
    };
    return refuse("Unity Catalog `{s}` refused {s} (HTTP {d}): {s}", .{ name, what, reply.code, said });
}

/// The commits a read of the managed table at `root` takes from its catalog: each
/// ratified, unpublished commit's staged file by version, and the newest version
/// the catalog has ratified, past which a published file is not the table's.
pub const Ratified = struct { files: []const struct { version: u64, path: []const u8 }, latest: ?u64 };

pub fn ratified(arena: std.mem.Allocator, root: []const u8) !?Ratified {
    const m = managedAt(root) orelse return null;
    const s = try Session.open(arena, m.url);
    const t = (try s.loadTable()) orelse return refuse("Unity Catalog `{s}` no longer has table `{s}`", .{ s.ref.conn, try s.shownName() });
    const files = try arena.alloc(@typeInfo(@FieldType(Ratified, "files")).pointer.child, t.commits.len);
    for (files, t.commits) |*f, c| f.* = .{ .version = c.version, .path = try std.mem.concat(arena, u8, &.{ root, "_delta_log/_staged_commits/", c.file_name }) };
    return .{ .files = files, .latest = t.latest };
}

/// How a commit to a catalog-managed table is made: staged in
/// `_delta_log/_staged_commits/`, added through the catalog, then published.
pub const Store = struct {
    root: []const u8,
    url: []const u8,
    uuid: []const u8,
    uri: []const u8,

    pub fn store(self: *Store) dlog.Store {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = dlog.Store.VTable{ .read = vtRead, .create = vtCreate };

    fn vtRead(p: *anyopaque, arena: std.mem.Allocator, version: u64) anyerror!?[]const u8 {
        const self: *Store = @ptrCast(@alignCast(p));
        if (try ratified(arena, self.root)) |r| for (r.files) |f| {
            if (f.version == version) return table.readWhole(arena, f.path) catch |e| if (table.absent(e)) null else e;
        };
        const at = try msgfmt.allocPrint(arena, "{s}_delta_log/{d:0>20}.json", .{ self.root, version });
        return table.readWhole(arena, at) catch |e| if (table.absent(e)) null else e;
    }

    fn vtCreate(p: *anyopaque, arena: std.mem.Allocator, version: u64, bytes: []const u8) anyerror!bool {
        const self: *Store = @ptrCast(@alignCast(p));
        const name = try msgfmt.allocPrint(arena, "{d:0>20}.{s}.json", .{ version, &dlog.uuid() });
        const staged = try std.mem.concat(arena, u8, &.{ self.root, "_delta_log/_staged_commits/", name });
        try writeWhole(arena, staged, bytes);
        const s = try Session.open(arena, self.url);
        var aw = std.Io.Writer.Allocating.init(arena);
        const w = &aw.writer;
        try w.writeAll("{\"requirements\":[{\"type\":\"assert-table-uuid\",\"uuid\":");
        try std.json.Stringify.value(self.uuid, .{}, w);
        try w.writeAll("}],\"updates\":[");
        try metadataUpdates(arena, bytes, w);
        try w.print("{{\"action\":\"add-commit\",\"commit\":{{\"version\":{d},\"timestamp\":{d},\"file-name\":", .{ version, ictOf(arena, bytes) orelse std.time.milliTimestamp() });
        try std.json.Stringify.value(name, .{}, w);
        try w.print(",\"file-size\":{d},\"file-modification-timestamp\":{d}}}}}]}}", .{ bytes.len, std.time.milliTimestamp() });
        if (!try s.update(aw.written())) return false;
        publish(arena, self, &s, version, bytes);
        return true;
    }
};

/// Copies ratified commit `version`, and every earlier one not yet published, to
/// `_delta_log/<v>.json` in order, and tells the catalog; best effort, as a reader
/// takes the staged files until they are published.
fn publish(arena: std.mem.Allocator, st: *Store, s: *const Session, version: u64, bytes: []const u8) void {
    if (ratified(arena, st.root) catch null) |r| {
        const files = arena.dupe(@TypeOf(r.files[0]), r.files) catch return;
        std.mem.sort(@TypeOf(files[0]), files, {}, struct {
            fn lt(_: void, a: @TypeOf(files[0]), b: @TypeOf(files[0])) bool {
                return a.version < b.version;
            }
        }.lt);
        for (files) |f| {
            if (f.version >= version) break;
            const body = table.readWhole(arena, f.path) catch return;
            const to = msgfmt.allocPrint(arena, "{s}_delta_log/{d:0>20}.json", .{ st.root, f.version }) catch return;
            _ = dlog.createIfAbsent(arena, to, body) catch return;
        }
    }
    const at = msgfmt.allocPrint(arena, "{s}_delta_log/{d:0>20}.json", .{ st.root, version }) catch return;
    _ = dlog.createIfAbsent(arena, at, bytes) catch return;
    var aw = std.Io.Writer.Allocating.init(arena);
    aw.writer.writeAll("{\"requirements\":[{\"type\":\"assert-table-uuid\",\"uuid\":") catch return;
    std.json.Stringify.value(st.uuid, .{}, &aw.writer) catch return;
    aw.writer.print("}}],\"updates\":[{{\"action\":\"set-latest-backfilled-version\",\"latest-published-version\":{d}}}]}}", .{version}) catch return;
    _ = s.update(aw.written()) catch {};
}

/// The catalog updates a commit's `metaData` and `protocol` actions make, each
/// followed by a comma: its columns, partitioning and properties (the keys the
/// catalog derives itself left out), and its protocol.
fn metadataUpdates(arena: std.mem.Allocator, bytes: []const u8, w: *std.Io.Writer) !void {
    var lines = std.mem.tokenizeScalar(u8, bytes, '\n');
    while (lines.next()) |line| {
        const v = std.json.parseFromSliceLeaky(std.json.Value, arena, line, .{}) catch continue;
        if (v != .object) continue;
        if (v.object.get("metaData")) |md| if (md == .object) {
            if (text(md.object.get("schemaString"))) |ss| {
                try w.writeAll("{\"action\":\"set-columns\",\"columns\":");
                try w.writeAll(ss);
                try w.writeAll("},");
            }
            if (md.object.get("partitionColumns")) |pc| {
                try w.writeAll("{\"action\":\"set-partition-columns\",\"partition-columns\":");
                try std.json.Stringify.value(pc, .{}, w);
                try w.writeAll("},");
            }
            if (md.object.get("configuration")) |c| if (c == .object) {
                var props = std.json.ObjectMap.init(arena);
                var it = c.object.iterator();
                while (it.next()) |kv| if (!derived(kv.key_ptr.*)) try props.put(kv.key_ptr.*, kv.value_ptr.*);
                if (props.count() > 0) {
                    try w.writeAll("{\"action\":\"set-properties\",\"updates\":");
                    try std.json.Stringify.value(std.json.Value{ .object = props }, .{}, w);
                    try w.writeAll("},");
                }
            };
        };
        if (v.object.get("protocol")) |pr| if (pr == .object) {
            try w.writeAll("{\"action\":\"set-protocol\",\"protocol\":");
            try protocolJson(pr.object, w);
            try w.writeAll("},");
        };
    }
}

/// A key the catalog derives from the protocol and its own bookkeeping, which a
/// client does not set.
fn derived(key: []const u8) bool {
    if (std.mem.startsWith(u8, key, "delta.feature.")) return true;
    for ([_][]const u8{ "delta.minReaderVersion", "delta.minWriterVersion", "delta.clusteringColumns", "delta.rowTracking.rowIdHighWaterMark", "delta.lastUpdateVersion", "delta.lastCommitTimestamp", "io.unitycatalog.tableId" }) |k| if (std.mem.eql(u8, key, k)) return true;
    return false;
}

pub fn protocolJson(pr: std.json.ObjectMap, w: *std.Io.Writer) !void {
    try w.print("{{\"min-reader-version\":{d},\"min-writer-version\":{d}", .{ int(pr.get("minReaderVersion")) orelse 1, int(pr.get("minWriterVersion")) orelse 2 });
    if (pr.get("readerFeatures")) |f| {
        try w.writeAll(",\"reader-features\":");
        try std.json.Stringify.value(f, .{}, w);
    }
    if (pr.get("writerFeatures")) |f| {
        try w.writeAll(",\"writer-features\":");
        try std.json.Stringify.value(f, .{}, w);
    }
    try w.writeByte('}');
}

/// The in-commit timestamp a commit's `commitInfo` carries.
fn ictOf(arena: std.mem.Allocator, bytes: []const u8) ?i64 {
    const first = bytes[0 .. std.mem.indexOfScalar(u8, bytes, '\n') orelse bytes.len];
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, first, .{}) catch return null;
    if (v != .object) return null;
    const ci = v.object.get("commitInfo") orelse return null;
    if (ci != .object) return null;
    return int(ci.object.get("inCommitTimestamp")) orelse int(ci.object.get("timestamp"));
}

fn writeWhole(arena: std.mem.Allocator, path: []const u8, bytes: []const u8) !void {
    if (!objstore.isUrl(path)) if (std.fs.path.dirname(path)) |d| try std.fs.cwd().makePath(d);
    const o = try @import("../output.zig").Output.open(arena, path, "application/json", .truncate);
    o.writer().writeAll(bytes) catch |e| {
        o.abort();
        return e;
    };
    try o.finish();
}

/// A fake catalog `conn` on loopback answers one load of `conn.main.s.t` with
/// `body`, which must fail naming `want`.
fn loadRefused(a: std.mem.Allocator, conn: []const u8, comptime body: []const u8, want: []const u8) !void {
    const Fake = @import("../../testing/http_fake.zig").FakeServer;
    var srv: Fake = undefined;
    try srv.start(&.{Fake.reply("200 OK", "content-type: application/json\r\n", body)});
    defer srv.stop();
    try register(conn, .{ .uri = try srv.url(a, "") });
    try std.testing.expectError(table.Error.LakeTableRefused, locate(a, try msgfmt.allocPrint(a, "unity://{s}/main/s/t/", .{conn})));
    try refusedFor(want);
}

fn refusedFor(want: []const u8) !void {
    const why = @import("../../exec/eval.zig").takeFailure(table.Error.LakeTableRefused).?;
    if (std.mem.indexOf(u8, why, want) != null) return;
    std.debug.print("want `{s}` in `{s}`\n", .{ want, why });
    return error.TestUnexpectedResult;
}

test "unity_catalog: a table's location is its root only when absolute, a local one only from a catalog on a loopback host" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try loadRefused(a, "uc_relative", "{\"metadata\":{\"location\":\"tables/t\"}}", "`tables/t`, which is relative");
    try register("uc_far", .{ .uri = "https://uc.example.com:8443" });
    const far = try Session.open(a, "unity://uc_far/main/s/t/");
    for ([_][]const u8{ "file:///data/t", "file:/data/t", "/data/t" }) |loc| {
        try std.testing.expectError(table.Error.LakeTableRefused, far.rootFor(loc));
        try refusedFor("not on a loopback host");
    }
    try std.testing.expectEqualStrings("s3://b/t/", try far.rootFor("s3://b/t"));
    try std.testing.expectEqualStrings("az://acct/ctr/t/", try far.rootFor("abfss://ctr@acct.dfs.core.windows.net/t/"));
    for ([_][]const u8{ "http://127.0.0.1:8080", "http://localhost:8080", "HTTP://LocalHost", "http://[::1]:8080", "http://127.1.2.3/uc" }, 0..) |uri, i| {
        const conn = try msgfmt.allocPrint(a, "uc_near_{d}", .{i});
        try register(conn, .{ .uri = uri });
        const near = try Session.open(a, try msgfmt.allocPrint(a, "unity://{s}/main/s/t/", .{conn}));
        try std.testing.expectEqualStrings("/data/t/", try near.rootFor("file:///data/t"));
    }
    for ([_][]const u8{ "http://127.evil.example", "http://localhost.evil.example", "http://10.0.0.1:8080", "http://127.0.0.1.nip.io" }, 0..) |uri, i| {
        const conn = try msgfmt.allocPrint(a, "uc_away_{d}", .{i});
        try register(conn, .{ .uri = uri });
        const away = try Session.open(a, try msgfmt.allocPrint(a, "unity://{s}/main/s/t/", .{conn}));
        try std.testing.expectError(table.Error.LakeTableRefused, away.rootFor("file:///data/t"));
        try refusedFor("not on a loopback host");
    }
}

test "unity_catalog: a loaded table's commit is refused for a file-name not `<version>.<uuid>.json`, and a version for being negative" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const at = "{\"metadata\":{\"location\":\"file:///tmp/basalt-uc-t\"},";
    const name = "00000000000000000001.63e70f6f-5d43-4b2c-9c4e-2f1a7b8c9d0e.json";
    try loadRefused(a, "uc_commit_0", at ++ "\"commits\":[{\"version\":1,\"file-name\":\"../../../../home/u/x.json\"}]}", "`../../../../home/u/x.json`, which is not `<version>.<uuid>.json`");
    try loadRefused(a, "uc_commit_1", at ++ "\"commits\":[{\"version\":1,\"file-name\":\"" ++ name ++ "/../x.json\"}]}", "which is not `<version>.<uuid>.json`");
    try loadRefused(a, "uc_commit_2", at ++ "\"commits\":[{\"version\":1,\"file-name\":\"00000000000000000001.63e70f6f-5d43-4b2c-9c4e-2f1a7b8c9d0e\\\\x.json\"}]}", "which is not `<version>.<uuid>.json`");
    try loadRefused(a, "uc_commit_3", at ++ "\"commits\":[{\"version\":2,\"file-name\":\"" ++ name ++ "\"}]}", "which is not `<version>.<uuid>.json`");
    try loadRefused(a, "uc_commit_4", at ++ "\"commits\":[{\"version\":1,\"file-name\":\"0000000000000000_001.63e70f6f-5d43-4b2c-9c4e-2f1a7b8c9d0e.json\"}]}", "which is not `<version>.<uuid>.json`");
    try loadRefused(a, "uc_commit_5", at ++ "\"commits\":[{\"version\":-1,\"file-name\":\"" ++ name ++ "\"}]}", "version -1, which is negative");
    try loadRefused(a, "uc_commit_6", at ++ "\"latest-table-version\":-1}", "version -1, which is negative");
    const Fake = @import("../../testing/http_fake.zig").FakeServer;
    var srv: Fake = undefined;
    try srv.start(&.{Fake.reply("200 OK", "content-type: application/json\r\n", at ++ "\"commits\":[{\"version\":1,\"file-name\":\"" ++ name ++ "\"}],\"latest-table-version\":1}")});
    defer srv.stop();
    try register("uc_commit_ok", .{ .uri = try srv.url(a, "") });
    const t = (try locate(a, "unity://uc_commit_ok/main/s/t/")).?;
    try std.testing.expectEqualStrings("/tmp/basalt-uc-t/", t.root);
    try std.testing.expectEqual(@as(?u64, 1), t.latest);
    try std.testing.expectEqual(@as(u64, 1), t.commits[0].version);
    try std.testing.expectEqualStrings(name, t.commits[0].file_name);
}

test "unity_catalog: a catalog table's path splits into its connection, catalog, schema and name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const r = try parseUrl(a, "unity://uc/main/sales/orders/");
    try std.testing.expectEqualStrings("main", r.catalog);
    try std.testing.expectEqualStrings("orders", r.name);
    try std.testing.expectEqualStrings("uc.main.sales.orders", try shown(a, "unity://uc/main/sales/orders/"));
    try std.testing.expect(!derived("delta.enableChangeDataFeed"));
    try std.testing.expect(derived("delta.feature.catalogManaged"));
}
