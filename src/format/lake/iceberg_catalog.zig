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

pub fn isUrl(path: []const u8) bool {
    return std.ascii.startsWithIgnoreCase(path, scheme);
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
    const ref = (try parseUrl(arena, url)) orelse return refuse("`{s}` names no catalog table: an Iceberg catalog's table is read as `conn.namespace.table`", .{url});
    const conn = Names.get(ref.conn) orelse return refuse("`{s}` is no Iceberg catalog connection: declare it with CREATE CONNECTION {s} TYPE iceberg OPTIONS (uri = '…')", .{ ref.conn, ref.conn });
    const shown = try std.mem.join(arena, ".", ref.namespace);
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
    try path.appendSlice("/tables/");
    try percent.encode(&path, ref.name);
    const reply = try get(arena, ref.conn, path.items, headers.items);
    if (reply.code == 404) return refuse("Iceberg catalog `{s}` has no table `{s}.{s}`", .{ ref.conn, shown, ref.name });
    if (reply.code != 200) return status(ref.conn, "table loading", reply);
    const v = std.json.parseFromSliceLeaky(std.json.Value, arena, reply.body, .{}) catch
        return refuse("Iceberg catalog `{s}` answered loading `{s}.{s}` with no JSON", .{ ref.conn, shown, ref.name });
    if (v != .object) return refuse("Iceberg catalog `{s}` answered loading `{s}.{s}` with no JSON object", .{ ref.conn, shown, ref.name });
    const loc = v.object.get("metadata-location");
    const meta = v.object.get("metadata");
    if (meta == null or meta.? != .object) return refuse("Iceberg catalog `{s}` loaded `{s}.{s}` without its metadata", .{ ref.conn, shown, ref.name });
    return .{ .metadata_location = if (loc != null and loc.? == .string) loc.?.string else "", .metadata = meta.?.object };
}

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
