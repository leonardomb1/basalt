//! An Iceberg REST catalog, a `CREATE CONNECTION name TYPE iceberg`: what a read of
//! `name.namespace.table` asks the catalog for its table. The parser turns such a
//! read into the path `iceberg://name/namespace/table/` (a namespace of several
//! levels as several segments), and resolving it asks the catalog to load the table:
//! its current metadata file, which the read takes as the table's state, and that
//! metadata's location, below which its files are read as any Iceberg table's.
//!
//! The catalog is reached at `uri` (`…/v1/config`, then the prefix that answer names,
//! then `…/namespaces/{ns}/tables/{t}`), with a bearer `token`, or one fetched with
//! `client_id` and `client_secret` (OAuth 2 client credentials, at `oauth_uri` or
//! the catalog's own `v1/oauth/tokens`, for `scope`, `catalog` by default). The
//! table's files are read with the store's own credentials (`AWS_*`, an `az://`
//! connection), not the ones a catalog may vend.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const percent = @import("../../base/percent.zig");
const platform = @import("../../base/platform.zig");
const http_client = @import("../../net/http_client.zig");
const remotefs = @import("../../store/remotefs.zig");
const stores = @import("../../store/scheme.zig");
const table = @import("table.zig");
const testing = std.testing;

const refuse = table.refuse;

pub const scheme = "iceberg://";

pub const Conn = struct {
    uri: []const u8,
    warehouse: ?[]const u8 = null,
    token: ?[]const u8 = null,
    client_id: ?[]const u8 = null,
    client_secret: ?[]const u8 = null,
    oauth_uri: ?[]const u8 = null,
    scope: ?[]const u8 = null,
};

const Names = remotefs.Registry(Conn, false);
pub const register = Names.put;

/// Whether `name` is a declared Iceberg catalog connection.
pub fn known(name: []const u8) bool {
    return Names.get(name) != null;
}

pub fn isUrl(path: []const u8) bool {
    return std.ascii.startsWithIgnoreCase(path, scheme);
}

/// How a script names catalog table `url`: `conn.ns.table`; any other target as it is.
pub fn shown(arena: std.mem.Allocator, url: []const u8) ![]const u8 {
    if (!isUrl(url)) return url;
    const rest = std.mem.trimRight(u8, url[scheme.len..], "/");
    const out = try arena.dupe(u8, rest);
    std.mem.replaceScalar(u8, out, '/', '.');
    return out;
}

test "a catalog table is shown as the script names it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectEqualStrings("lake.sales.eu.orders", try shown(ar.allocator(), "iceberg://lake/sales/eu/orders/"));
    try std.testing.expectEqualStrings("s3://b/t/", try shown(ar.allocator(), "s3://b/t/"));
}

/// A catalog table a read names: its connection, its namespace's levels and its name.
pub const Ref = struct { conn: []const u8, namespace: []const []const u8, name: []const u8 };

/// `iceberg://conn/ns/…/table/` split into its parts; null when it names no table.
pub fn parseUrl(arena: std.mem.Allocator, url: []const u8) !?Ref {
    if (!isUrl(url)) return null;
    var parts = std.array_list.Managed([]const u8).init(arena);
    var it = std.mem.tokenizeScalar(u8, url[scheme.len..], '/');
    while (it.next()) |p| try parts.append(p);
    if (parts.items.len < 3) return null;
    return .{ .conn = parts.items[0], .namespace = parts.items[1 .. parts.items.len - 1], .name = parts.items[parts.items.len - 1] };
}

/// What loading a table answers: its current metadata file and that file's content.
pub const Loaded = struct { metadata_location: []const u8, metadata: std.json.ObjectMap };

/// The table `url` names, loaded from its catalog.
pub fn load(arena: std.mem.Allocator, url: []const u8) !Loaded {
    const s = try Session.open(arena, url);
    return (try s.loadTable()) orelse refuse("Iceberg catalog `{s}` has no table `{s}`", .{ s.ref.conn, s.shown });
}

/// A catalog reached for one table: its base URL, the prefix its configuration
/// names, and the header that authenticates every call.
pub const Session = struct {
    arena: std.mem.Allocator,
    ref: Ref,
    /// `namespace.table`, as messages name it.
    shown: []const u8,
    headers: []const std.http.Header,
    /// The table's URL (`…/v1/{prefix}/namespaces/{ns}/tables/{t}`) and its
    /// namespace's (`…/namespaces/{ns}/tables`, where one is created).
    table_url: []const u8,
    tables_url: []const u8,

    pub fn open(arena: std.mem.Allocator, url: []const u8) !Session {
        const ref = (try parseUrl(arena, url)) orelse return refuse("`{s}` names no catalog table: an Iceberg catalog's table is `conn.namespace.table`", .{url});
        const conn = Names.get(ref.conn) orelse return refuse("`{s}` is no Iceberg catalog connection: declare it with CREATE CONNECTION {s} TYPE iceberg OPTIONS (uri = '…')", .{ ref.conn, ref.conn });
        var headers = std.array_list.Managed(std.http.Header).init(arena);
        if (try bearer(arena, ref.conn, conn)) |b| try headers.append(.{ .name = "Authorization", .value = b });
        const base = std.mem.trimRight(u8, conn.uri, "/");
        var prefix: []const u8 = "";
        {
            var cfg_url = try std.mem.concat(arena, u8, &.{ base, "/v1/config" });
            if (conn.warehouse) |w| cfg_url = try std.mem.concat(arena, u8, &.{ cfg_url, "?warehouse=", try percent.encodeAlloc(arena, w, "") });
            const reply = try get(arena, ref.conn, cfg_url, headers.items);
            if (reply.code != 200) return status(ref.conn, "its configuration", reply);
            const v = std.json.parseFromSliceLeaky(std.json.Value, arena, reply.body, .{}) catch
                return refuse("Iceberg catalog `{s}` answered its configuration with no JSON", .{ref.conn});
            if (v == .object) for ([_][]const u8{ "overrides", "defaults" }) |k| {
                const m = v.object.get(k) orelse continue;
                if (m != .object) continue;
                if (m.object.get("prefix")) |p| if (p == .string and prefix.len == 0) {
                    prefix = p.string;
                };
            };
        }
        var path = std.array_list.Managed(u8).init(arena);
        try path.appendSlice(base);
        try path.appendSlice("/v1/");
        if (prefix.len > 0) {
            try percent.encode(&path, prefix);
            try path.append('/');
        }
        try path.appendSlice("namespaces/");
        for (ref.namespace, 0..) |level, i| {
            if (i > 0) try path.appendSlice("%1F");
            try percent.encode(&path, level);
        }
        try path.appendSlice("/tables");
        const tables_url = try arena.dupe(u8, path.items);
        try path.append('/');
        try percent.encode(&path, ref.name);
        return .{
            .arena = arena,
            .ref = ref,
            .shown = try std.mem.concat(arena, u8, &.{ try std.mem.join(arena, ".", ref.namespace), ".", ref.name }),
            .headers = headers.items,
            .table_url = path.items,
            .tables_url = tables_url,
        };
    }

    /// The table, null when the catalog has none of that name.
    pub fn loadTable(self: *const Session) !?Loaded {
        const reply = try get(self.arena, self.ref.conn, self.table_url, self.headers);
        if (reply.code == 404) return null;
        if (reply.code != 200) return status(self.ref.conn, "table loading", reply);
        return try self.loaded(reply.body, "loading");
    }

    /// Creates the table from `body` (a CreateTableRequest's JSON), answering it
    /// as loaded.
    pub fn createTable(self: *const Session, body: []const u8) !Loaded {
        const reply = try self.post(self.tables_url, body);
        if (reply.code != 200) return status(self.ref.conn, "creating the table", reply);
        return try self.loaded(reply.body, "creating");
    }

    /// Commits `body` (a CommitTableRequest's JSON) to the table: the new metadata,
    /// or null when a requirement failed (409: another writer committed first).
    pub fn commit(self: *const Session, body: []const u8) !?Loaded {
        const reply = try self.post(self.table_url, body);
        if (reply.code == 409) return null;
        if (reply.code != 200) return status(self.ref.conn, "the commit", reply);
        return try self.loaded(reply.body, "committing to");
    }

    /// Drops the table from the catalog (its files stay, as `purgeRequested` is not
    /// asked for).
    pub fn dropTable(self: *const Session) !void {
        const reply = try send(self.arena, self.ref.conn, .{ .url = self.table_url, .method = .delete, .headers = self.headers });
        if (reply.code != 204 and reply.code != 200 and reply.code != 404) return status(self.ref.conn, "dropping the table", reply);
    }

    fn post(self: *const Session, url: []const u8, body: []const u8) !http_client.Reply {
        return send(self.arena, self.ref.conn, .{ .url = url, .method = .post, .content_type = "application/json", .body = body, .headers = self.headers });
    }

    fn loaded(self: *const Session, body: []const u8, comptime what: []const u8) !Loaded {
        const v = std.json.parseFromSliceLeaky(std.json.Value, self.arena, body, .{}) catch
            return refuse("Iceberg catalog `{s}` answered " ++ what ++ " `{s}` with no JSON", .{ self.ref.conn, self.shown });
        if (v != .object) return refuse("Iceberg catalog `{s}` answered " ++ what ++ " `{s}` with no JSON object", .{ self.ref.conn, self.shown });
        const loc = v.object.get("metadata-location");
        const meta = v.object.get("metadata");
        if (meta == null or meta.? != .object) return refuse("Iceberg catalog `{s}` answered " ++ what ++ " `{s}` without its metadata", .{ self.ref.conn, self.shown });
        const out: Loaded = .{ .metadata_location = if (loc != null and loc.? == .string) loc.?.string else "", .metadata = meta.?.object };
        const root = out.metadata.get("location");
        for ([_][]const u8{ out.metadata_location, if (root != null and root.? == .string) root.?.string else "" }) |at| try self.notLocal(at);
        return out;
    }

    /// Refuses a local `location` (`file:` or a bare path) from a catalog not on a
    /// loopback host, as Unity Catalog's are refused.
    fn notLocal(self: *const Session, location: []const u8) !void {
        if (location.len == 0) return;
        if (stores.of(try table.mapPath(self.arena, "", location)) != .local) return;
        const uri = (Names.get(self.ref.conn) orelse return).uri;
        if (table.onLoopback(uri)) return;
        return refuse("Iceberg catalog `{s}` gives table `{s}` the local location `{s}`, but the catalog at `{s}` is not on a loopback host (localhost, 127.0.0.1, ::1): basalt takes a local location only from a catalog on this machine, so another machine's catalog cannot have this one's disk read and written; give the table a location in object storage", .{ self.ref.conn, self.shown, location, uri });
    }
};

/// The bearer header value `conn` authenticates with: its token, or one fetched with
/// its client credentials; null for a catalog that wants none.
fn bearer(arena: std.mem.Allocator, name: []const u8, conn: Conn) !?[]const u8 {
    if (conn.token) |t| return try std.mem.concat(arena, u8, &.{ "Bearer ", t });
    const id = conn.client_id orelse return null;
    const secret = conn.client_secret orelse return refuse("Iceberg catalog `{s}` has a `client_id` but no `client_secret`", .{name});
    const url = conn.oauth_uri orelse try std.mem.concat(arena, u8, &.{ std.mem.trimRight(u8, conn.uri, "/"), "/v1/oauth/tokens" });
    var body = std.array_list.Managed(u8).init(arena);
    try body.appendSlice("grant_type=client_credentials");
    try http_client.appendForm(&body, "client_id", id);
    try http_client.appendForm(&body, "client_secret", secret);
    try http_client.appendForm(&body, "scope", conn.scope orelse "catalog");
    const reply = try send(arena, name, .{ .url = url, .method = .post, .content_type = "application/x-www-form-urlencoded", .body = body.items });
    if (reply.code != 200) return status(name, "a token", reply);
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, reply.body, .{}) catch
        return refuse("Iceberg catalog `{s}` answered a token request with no JSON", .{name});
    const tok = if (v == .object) v.object.get("access_token") else null;
    if (tok == null or tok.? != .string) return refuse("Iceberg catalog `{s}` answered a token request with no `access_token`", .{name});
    return try std.mem.concat(arena, u8, &.{ "Bearer ", tok.?.string });
}

fn get(arena: std.mem.Allocator, name: []const u8, url: []const u8, headers: []const std.http.Header) !http_client.Reply {
    return send(arena, name, .{ .url = url, .headers = headers });
}

/// One request to the catalog, its body copied into `arena`: the request runs on a
/// worker of its own, which allocates from the process allocator.
fn send(arena: std.mem.Allocator, name: []const u8, req: http_client.Request) !http_client.Reply {
    const reply = http_client.request(platform.gpa, req, .{}) catch |e| {
        if (e == error.OutOfMemory) return e;
        return refuse("Iceberg catalog `{s}` could not be reached at `{s}` ({s})", .{ name, req.url, @errorName(e) });
    };
    defer platform.gpa.free(reply.body);
    return .{ .code = reply.code, .body = try arena.dupe(u8, reply.body) };
}

/// A catalog's refusal, with what it said: the REST error's message when it gives one.
fn status(name: []const u8, what: []const u8, reply: http_client.Reply) anyerror {
    var mem = std.heap.ArenaAllocator.init(platform.gpa);
    defer mem.deinit();
    const said: []const u8 = blk: {
        const v = std.json.parseFromSliceLeaky(std.json.Value, mem.allocator(), reply.body, .{}) catch break :blk reply.body[0..@min(reply.body.len, 300)];
        const err = if (v == .object) v.object.get("error") else null;
        const m = if (err != null and err.? == .object) err.?.object.get("message") else null;
        break :blk if (m != null and m.? == .string) m.?.string else reply.body[0..@min(reply.body.len, 300)];
    };
    return refuse("Iceberg catalog `{s}` refused {s} (HTTP {d}): {s}", .{ name, what, reply.code, said });
}

test "iceberg_catalog: a catalog table's path splits into its connection, namespace levels and name" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const r = (try parseUrl(a, "iceberg://lake/sales/eu/orders/")).?;
    try testing.expectEqualStrings("lake", r.conn);
    try testing.expectEqual(@as(usize, 2), r.namespace.len);
    try testing.expectEqualStrings("eu", r.namespace[1]);
    try testing.expectEqualStrings("orders", r.name);
    try testing.expect((try parseUrl(a, "iceberg://lake/orders/")) == null);
    try testing.expect((try parseUrl(a, "s3://lake/sales/orders/")) == null);
}

test "iceberg_catalog: a local metadata file or table location is taken only from a catalog on a loopback host" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Test = struct {
        fn session(arena: std.mem.Allocator, conn: []const u8) Session {
            return .{ .arena = arena, .ref = .{ .conn = conn, .namespace = &.{"ns"}, .name = "t" }, .shown = "ns.t", .headers = &.{}, .table_url = "", .tables_url = "" };
        }
    };
    try register("ice_far", .{ .uri = "https://catalog.example.com:8181" });
    try register("ice_near", .{ .uri = "http://127.0.0.1:8181" });
    const far = Test.session(a, "ice_far");
    const near = Test.session(a, "ice_near");
    const local_meta = "{\"metadata-location\":\"file:///data/t/metadata/v1.metadata.json\",\"metadata\":{\"location\":\"s3://b/t\"}}";
    const local_root = "{\"metadata-location\":\"s3://b/t/metadata/v1.metadata.json\",\"metadata\":{\"location\":\"/data/t\"}}";
    for ([_][]const u8{ local_meta, local_root }) |body| {
        try testing.expectError(table.Error.LakeTableRefused, far.loaded(body, "loading"));
        const why = @import("../../exec/eval.zig").takeFailure(table.Error.LakeTableRefused).?;
        try testing.expect(std.mem.indexOf(u8, why, "not on a loopback host") != null);
        _ = try near.loaded(body, "loading");
    }
    _ = try far.loaded("{\"metadata-location\":\"s3://b/t/metadata/v1.metadata.json\",\"metadata\":{\"location\":\"s3://b/t\"}}", "loading");
    for ([_][]const u8{
        "{\"metadata-location\":\"file:///data/t://x/metadata/v1.metadata.json\",\"metadata\":{\"location\":\"s3://b/t\"}}",
        "{\"metadata-location\":\"s3://b/t/metadata/v1.metadata.json\",\"metadata\":{\"location\":\"file:///data/t://x\"}}",
    }) |body| {
        try testing.expectError(table.Error.LakeTableRefused, far.loaded(body, "loading"));
        const why = @import("../../exec/eval.zig").takeFailure(table.Error.LakeTableRefused).?;
        try testing.expect(std.mem.indexOf(u8, why, "a file: URI names a local file by its absolute path") != null);
    }
}
