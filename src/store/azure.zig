//! Azure Blob Storage over the Blob REST API, authenticated with Shared Key or a
//! SAS token.
//!
//! ADLS Gen2 data is reachable through this endpoint: Gen2 is layered on Blob
//! storage, and the DFS endpoint only adds hierarchical-namespace operations
//! (atomic rename, POSIX ACLs) a file pipeline never issues. Azurite implements
//! Blob only, so going through Blob makes the local integration suite possible
//! while staying valid against a real Gen2 account.
//!
//! URLs are `az://<account>/<container>/<path>`; a trailing slash addresses every
//! blob under a prefix. The endpoint defaults to
//! `https://<account>.blob.core.windows.net`; AZURE_BLOB_ENDPOINT points at Azurite,
//! which is path-style (`<endpoint>/<account>/<container>/<path>`). The key comes
//! from AZURE_STORAGE_KEY, or, without one, a SAS token from
//! AZURE_STORAGE_SAS_TOKEN. `CREATE CONNECTION name TYPE azure` registers a name
//! `az://name/…` resolves to instead, with its own account, endpoint and key or
//! SAS token, so each tenant's paths carry its own credential; such a connection
//! never falls back to the process-wide ones. `api_version` only needs to be
//! recent enough for the operations used; Shared Key signing is stable across
//! versions.
//!
//! A SAS token is the signed query Azure issued (`sv=…&sig=…`), appended to every
//! request URL, with no Authorization header; the URL that carries it is kept to
//! the requests, never shown, as the token is the secret.
//!
//! Shared Key signs the verb, the `x-ms-*` headers (sorted), the Range and the
//! canonical resource, so none of them can be changed after signing. StringToSign
//! is the verb, then Content-Encoding, Content-Language, Content-Length (empty, not
//! "0", when zero), Content-MD5, Content-Type, Date (empty: x-ms-date is used),
//! If-Modified-Since, If-Match, If-None-Match, If-Unmodified-Since and Range, one
//! per line. Any mistake there is an opaque 403.
//!
//! Writes stream as a block blob: written bytes gather into one `block_size` buffer
//! (`objstore.Upload`), each full one is staged with Put Block, and `finish`
//! commits the ordered list with Put Block List. Memory stays at one block plus
//! the block ids, as each request's own allocations are freed before the next
//! (8 MiB blocks under Azure's 50,000-block limit cap an object at ~390 GiB).
//! Uncommitted blocks are invisible and Azure garbage-collects them, so `abort`
//! only frees the writer's client.
//! Staging runs under `std.Io.Writer`, whose only error is `WriteFailed`, so the
//! writer keeps the typed error (`last_status`) and Azure's message for the sink
//! to re-raise.
//!
//! `AzureEmptyPrefix` is kept distinct from an empty object because its usual
//! cause is a mistyped prefix in an otherwise full container.
//!
//! Everything not specific to Shared Key (error bodies, retry policy, the listing
//! loop, the consumer-facing interface) lives in `objstore.zig`.

const std = @import("std");
const HttpClient = @import("../net/http_std.zig");
const msgfmt = @import("../base/msgfmt.zig");
const objstore = @import("objstore.zig");
const percent = @import("../base/percent.zig");
const scheme = @import("scheme.zig");
const http_fake = @import("../testing/http_fake.zig");
const civil = @import("../base/civil.zig");
const xml = @import("../format/xml/token.zig");
const remotefs = @import("remotefs.zig");

pub const api_version = "2021-08-06";

pub const env_key = "AZURE_STORAGE_KEY";
pub const env_sas = "AZURE_STORAGE_SAS_TOKEN";
pub const env_endpoint = "AZURE_BLOB_ENDPOINT";

/// How a request is let in: a Shared Key signs it, a SAS token rides in its query.
/// `none` fails as the first request is made.
pub const Cred = union(enum) { none, key: []const u8, sas: []const u8 };

/// A `CREATE CONNECTION … TYPE azure`: the storage account `az://name/…` reaches
/// (the name when unset), an emulator `endpoint`, and its `key` or `sas_token`.
pub const Conn = struct {
    account: ?[]const u8 = null,
    endpoint: ?[]const u8 = null,
    key: ?[]const u8 = null,
    sas_token: ?[]const u8 = null,
};

const Names = remotefs.Registry(Conn, false);

/// Make `az://name/…` reach the account `c` describes.
pub const register = Names.put;

const Target = struct { account: []const u8, endpoint: ?[]const u8, cred: Cred };

/// What `az://name/…` reaches: a registered connection's account, endpoint and
/// credential, else account `name` with the process-wide endpoint and key, or SAS
/// token without a key.
fn resolve(arena: std.mem.Allocator, name: []const u8) Target {
    const endpoint = endpointFromEnv(arena);
    if (Names.get(name)) |c| {
        const cred: Cred = if (c.sas_token) |t| .{ .sas = sasQuery(t) } else if (c.key) |k| .{ .key = k } else .none;
        return .{ .account = c.account orelse name, .endpoint = c.endpoint orelse endpoint, .cred = cred };
    }
    const cred: Cred = if (envText(arena, env_key)) |k| .{ .key = k } else if (envText(arena, env_sas)) |t| .{ .sas = sasQuery(t) } else .none;
    return .{ .account = name, .endpoint = endpoint, .cred = cred };
}

fn envText(arena: std.mem.Allocator, name: []const u8) ?[]const u8 {
    const v = std.process.getEnvVarOwned(arena, name) catch return null;
    return if (v.len == 0) null else v;
}

/// A SAS token as a query to append: spaces and a leading `?` dropped, as the
/// portal shows it with one.
pub fn sasQuery(token: []const u8) []const u8 {
    return std.mem.trimLeft(u8, std.mem.trim(u8, token, " \t\r\n"), "?");
}

/// `url` as a request carrying `cred` sends it: with the SAS token appended.
fn authed(arena: std.mem.Allocator, url: []const u8, cred: Cred) ![]const u8 {
    return switch (cred) {
        .sas => |t| msgfmt.allocPrint(arena, "{s}{s}{s}", .{ url, if (std.mem.indexOfScalar(u8, url, '?') == null) "?" else "&", t }),
        else => url,
    };
}

pub const Error = error{
    AzureBadUrl,
    AzureMissingKey,
    AzureBadKey,
    AzureRequestFailed,
    AzureContainerMissing,
    AzureBlobNotFound,
    AzureAuthFailed,
    AzureThrottled,
    AzureEmptyPrefix,
};

pub const Blob = struct {
    account: []const u8,
    container: []const u8,
    /// The blob's path as its URL carries it, percent-encoded, as Shared Key signs it.
    path: []const u8,
    url: []const u8,
    canonical_resource: []const u8,
    cred: Cred = .none,
};

pub fn isUrl(s: []const u8) bool {
    return scheme.of(s) == .az;
}

/// Splits `az://account/container/path...`; the container is the first segment.
/// A non-null `endpoint` selects a path-style emulator, which changes the signed
/// resource, not just the URL (see `canonicalResource`).
pub fn parseUrl(arena: std.mem.Allocator, url: []const u8, endpoint: ?[]const u8) !Blob {
    const p = try parsePrefix(url);
    if (p.prefix.len == 0) return Error.AzureBadUrl;
    return blobAt(arena, p.account, p.container, p.prefix, endpoint);
}

fn blobAt(arena: std.mem.Allocator, account: []const u8, container: []const u8, path: []const u8, endpoint: ?[]const u8) !Blob {
    const base = try containerBase(arena, account, container, endpoint);
    const enc = try percent.encodeAlloc(arena, path, "/");
    const url_path = try msgfmt.allocPrint(arena, "{s}/{s}", .{ base.path, enc });
    return .{
        .account = account,
        .container = container,
        .path = enc,
        .url = try msgfmt.allocPrint(arena, "{s}/{s}", .{ base.url, enc }),
        .canonical_resource = try canonicalResource(arena, account, url_path),
    };
}

/// The container's URL and URL path: `/<container>` against the real service,
/// `/<account>/<container>` against a path-style `endpoint`.
fn containerBase(arena: std.mem.Allocator, account: []const u8, container: []const u8, endpoint: ?[]const u8) !struct { url: []const u8, path: []const u8 } {
    const path = if (endpoint == null)
        try msgfmt.allocPrint(arena, "/{s}", .{container})
    else
        try msgfmt.allocPrint(arena, "/{s}/{s}", .{ account, container });
    const url = if (endpoint) |ep|
        try msgfmt.allocPrint(arena, "{s}{s}", .{ std.mem.trimRight(u8, ep, "/"), path })
    else
        try msgfmt.allocPrint(arena, "https://{s}.blob.core.windows.net{s}", .{ account, path });
    return .{ .url = url, .path = path };
}

/// `/<account>` followed by the request URL's path. Against a path-style emulator
/// that path already begins with the account, so it legitimately appears twice
/// (`/devstoreaccount1/devstoreaccount1/lake/f.csv`); signing it once is a bare 403.
pub fn canonicalResource(arena: std.mem.Allocator, account: []const u8, url_path: []const u8) ![]const u8 {
    return msgfmt.allocPrint(arena, "/{s}{s}", .{ account, url_path });
}

pub fn endpointFromEnv(arena: std.mem.Allocator) ?[]const u8 {
    return std.process.getEnvVarOwned(arena, env_endpoint) catch null;
}

/// `Sun, 06 Nov 1994 08:49:37 GMT`, the only date format Shared Key accepts.
pub fn rfc1123(arena: std.mem.Allocator, epoch_secs: i64) ![]const u8 {
    var aw: std.Io.Writer.Allocating = .init(arena);
    civil.writeRfc1123(&aw.writer, epoch_secs) catch return error.OutOfMemory;
    return aw.written();
}

pub const MsHeader = struct { name: []const u8, value: []const u8 };

pub const SignParams = struct {
    method: []const u8,
    canonical_resource: []const u8,
    ms_headers: []const MsHeader = &.{},
    content_length: usize = 0,
    content_type: []const u8 = "",
    range: []const u8 = "",
    if_match: []const u8 = "",
    if_none_match: []const u8 = "",
    query: []const []const u8 = &.{},
};

/// Builds the `Authorization: SharedKey ...` value. The StringToSign layout is
/// written out one line per field on purpose (see the module header).
pub fn authHeader(arena: std.mem.Allocator, account: []const u8, key_b64: []const u8, p: SignParams) ![]const u8 {
    var sts = std.array_list.Managed(u8).init(arena);
    const w = sts.writer();

    try w.print("{s}\n", .{p.method});
    try w.writeAll("\n");
    try w.writeAll("\n");
    if (p.content_length > 0) try w.print("{d}", .{p.content_length});
    try w.writeAll("\n");
    try w.writeAll("\n");
    try w.print("{s}\n", .{p.content_type});
    try w.writeAll("\n");
    try w.writeAll("\n");
    try w.print("{s}\n", .{p.if_match});
    try w.print("{s}\n", .{p.if_none_match});
    try w.writeAll("\n");
    try w.print("{s}\n", .{p.range});

    const sorted = try arena.dupe(MsHeader, p.ms_headers);
    std.sort.insertion(MsHeader, sorted, {}, struct {
        fn lt(_: void, a: MsHeader, b: MsHeader) bool {
            return std.mem.lessThan(u8, a.name, b.name);
        }
    }.lt);
    for (sorted) |h| try w.print("{s}:{s}\n", .{ h.name, h.value });

    try w.writeAll(p.canonical_resource);
    for (p.query) |q| try w.print("\n{s}", .{q});

    const dec = std.base64.standard.Decoder;
    const key_len = dec.calcSizeForSlice(key_b64) catch return Error.AzureBadKey;
    const key = try arena.alloc(u8, key_len);
    dec.decode(key, key_b64) catch return Error.AzureBadKey;

    const H = std.crypto.auth.hmac.sha2.HmacSha256;
    var mac: [H.mac_length]u8 = undefined;
    H.create(&mac, sts.items, key);

    const enc = std.base64.standard.Encoder;
    const sig = try arena.alloc(u8, enc.calcSize(mac.len));
    _ = enc.encode(sig, &mac);
    return msgfmt.allocPrint(arena, "SharedKey {s}:{s}", .{ account, sig });
}

/// Signed headers for any verb; `range` is `bytes=a-b` or empty for the whole object.
pub fn requestHeaders(
    arena: std.mem.Allocator,
    b: Blob,
    method: []const u8,
    range: []const u8,
) ![]const std.http.Header {
    return signedHeaders(arena, b.account, b.cred, .{
        .method = method,
        .canonical_resource = b.canonical_resource,
        .range = range,
    });
}

/// Signs `p` with the date and version added to its `x-ms-*` headers, and returns
/// every header to send; a SAS token's request sends no Authorization, its URL
/// carrying the token.
fn signedHeaders(arena: std.mem.Allocator, account: []const u8, cred: Cred, p: SignParams) ![]const std.http.Header {
    const date = try rfc1123(arena, std.time.timestamp());
    var ms = std.array_list.Managed(MsHeader).init(arena);
    try ms.appendSlice(p.ms_headers);
    try ms.append(.{ .name = "x-ms-date", .value = date });
    try ms.append(.{ .name = "x-ms-version", .value = api_version });
    var signed = p;
    signed.ms_headers = ms.items;
    const auth: ?[]const u8 = switch (cred) {
        .none => return Error.AzureMissingKey,
        .key => |key| try authHeader(arena, account, key, signed),
        .sas => null,
    };

    var out = std.array_list.Managed(std.http.Header).init(arena);
    try out.append(.{ .name = "x-ms-date", .value = date });
    try out.append(.{ .name = "x-ms-version", .value = api_version });
    for (p.ms_headers) |h| try out.append(.{ .name = h.name, .value = h.value });
    if (auth) |v| try out.append(.{ .name = "Authorization", .value = v });
    if (p.range.len > 0) try out.append(.{ .name = "Range", .value = p.range });
    if (p.if_match.len > 0) try out.append(.{ .name = "If-Match", .value = p.if_match });
    if (p.if_none_match.len > 0) try out.append(.{ .name = "If-None-Match", .value = p.if_none_match });
    return out.toOwnedSlice();
}

/// Maps a status plus Azure's error code onto a distinct Zig error. Every status
/// the retry loop replays (`objstore.retriable`) is `AzureThrottled`, so a run that
/// exhausts its retries on one exits as transient.
pub fn statusToError(code: u16, body: []const u8) Error {
    if (objstore.parseError(body)) |e| {
        if (std.mem.eql(u8, e.code, "AuthenticationFailed")) return Error.AzureAuthFailed;
        if (std.mem.eql(u8, e.code, "ContainerNotFound")) return Error.AzureContainerMissing;
        if (std.mem.eql(u8, e.code, "BlobNotFound")) return Error.AzureBlobNotFound;
        if (std.mem.eql(u8, e.code, "AuthorizationFailure")) return Error.AzureAuthFailed;
    }
    if (objstore.retriable(code)) return Error.AzureThrottled;
    return switch (code) {
        401, 403 => Error.AzureAuthFailed,
        404 => Error.AzureContainerMissing,
        else => Error.AzureRequestFailed,
    };
}

pub const block_size = 8 * 1024 * 1024;

/// Azure's half of an `objstore.Upload`: Put Block and Put Block List, plus the
/// container creation on a first ContainerNotFound. It has no single PUT, so an
/// object of any size, an empty one included, is committed as a block list, and
/// no discard, as Azure garbage-collects uncommitted blocks.
pub const BlockBlobWriter = struct {
    up: objstore.Upload,
    blob: Blob,
    cred: Cred,
    content_type: []const u8,
    rand: std.Random.DefaultPrng,
    sleep: objstore.Sleep = std.Thread.sleep,
    nonce: u32 = 0,

    const parts = objstore.Upload.partsOf(BlockBlobWriter);

    pub fn init(
        arena: std.mem.Allocator,
        client: ?*HttpClient,
        blob: Blob,
        content_type: []const u8,
    ) !*BlockBlobWriter {
        if (blob.cred == .none) return Error.AzureMissingKey;
        const self = try arena.create(BlockBlobWriter);
        self.* = .{
            .up = try objstore.Upload.init(arena, client, block_size, parts),
            .blob = blob,
            .cred = blob.cred,
            .content_type = content_type,
            .rand = objstore.jitterPrng(),
            .nonce = std.crypto.random.int(u32),
        };
        return self;
    }

    /// Block IDs must all be the same length and base64-encoded; the commit list
    /// defines order, so a counter is enough, after what tells this upload's from
    /// another's of the same blob, which shares the blocks not committed yet.
    fn blockId(self: *BlockBlobWriter, n: usize) ![]const u8 {
        var raw: [16]u8 = undefined;
        _ = try std.fmt.bufPrint(&raw, "{x:0>8}{d:0>8}", .{ self.nonce, n });
        const enc = std.base64.standard.Encoder;
        const out = try self.up.arena.alloc(u8, enc.calcSize(raw.len));
        _ = enc.encode(out, &raw);
        return out;
    }

    /// Put Block. A missing container is created once and the block retried, so a
    /// fresh destination needs no setup step. Query params sign sorted: blockid, comp.
    pub fn putPart(self: *BlockBlobWriter, bytes: []const u8) ![]const u8 {
        const id = try self.blockId(self.up.ids.items.len);
        const a = self.up.fresh();
        const id_enc = try percent.encodeAlloc(a, id, "");
        const url = try authed(a, try msgfmt.allocPrint(a, "{s}?comp=block&blockid={s}", .{ self.blob.url, id_enc }), self.cred);

        const sign = Sign{
            .content_length = bytes.len,
            .query = &.{
                try msgfmt.allocPrint(a, "blockid:{s}", .{id}),
                "comp:block",
            },
        };
        try self.sendCreating(url, sign, bytes);
        return id;
    }

    /// `send`, creating a missing container once and sending again, so a fresh
    /// destination needs no setup step.
    fn sendCreating(self: *BlockBlobWriter, url: []const u8, sign: Sign, body: []const u8) !void {
        self.send(url, sign, body) catch |e| switch (e) {
            Error.AzureContainerMissing => {
                try self.createContainer();
                try self.send(url, sign, body);
            },
            else => return e,
        };
    }

    /// Put Block List over the blocks put, in order. A replay after a lost answer
    /// is harmless: `Latest` resolves an id against the committed list once the
    /// uncommitted one is gone, so the same list commits again. Under `If-Match` it finds
    /// the blob changed by its predecessor, and counts as done when this upload's blocks
    /// are the ones committed.
    pub fn commit(self: *BlockBlobWriter) !void {
        const a = self.up.fresh();
        var body = std.array_list.Managed(u8).init(a);
        try body.appendSlice("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
        for (self.up.ids.items) |id| {
            try body.appendSlice("<Latest>");
            try body.appendSlice(id);
            try body.appendSlice("</Latest>");
        }
        try body.appendSlice("</BlockList>");

        const url = try authed(a, try msgfmt.allocPrint(a, "{s}?comp=blocklist", .{self.blob.url}), self.cred);
        const sign = Sign{
            .ms_headers = &.{.{ .name = "x-ms-blob-content-type", .value = self.content_type }},
            .content_length = body.items.len,
            .query = &.{"comp:blocklist"},
            .if_match = self.up.if_match,
        };
        try self.sendCreating(url, sign, body.items);
    }

    /// Put Blob of `bytes` with `If-None-Match: *`: true when it made the blob,
    /// false when one was there (409 BlobAlreadyExists, or 412). A missing
    /// container is created once and the put retried.
    pub fn putIfAbsent(self: *BlockBlobWriter, bytes: []const u8) !bool {
        var created = false;
        const Ctx = struct { w: *BlockBlobWriter, bytes: []const u8, created: *bool, made_container: bool = false };
        var ctx = Ctx{ .w = self, .bytes = bytes, .created = &created };
        _ = self.up.fresh();
        try objstore.retry(self.policy(), &ctx, struct {
            fn attempt(c: *Ctx) !objstore.Verdict {
                const w = c.w;
                const hdrs = try signedHeaders(w.up.alloc(), w.blob.account, w.cred, .{
                    .method = "PUT",
                    .canonical_resource = w.blob.canonical_resource,
                    .ms_headers = &.{.{ .name = "x-ms-blob-type", .value = "BlockBlob" }},
                    .content_length = c.bytes.len,
                    .content_type = w.content_type,
                    .if_none_match = "*",
                });
                const url = try authed(w.up.alloc(), w.blob.url, w.cred);
                const r = try objstore.exchange(w.up.alloc(), w.up.client, .{ .method = .PUT, .url = url, .headers = hdrs, .payload = c.bytes, .content_type = w.content_type });
                switch (r.code) {
                    200, 201 => c.created.* = true,
                    409, 412 => c.created.* = false,
                    else => {
                        if (!c.made_container and statusToError(r.code, r.body) == Error.AzureContainerMissing) {
                            c.made_container = true;
                            try w.createContainer();
                            return .again;
                        }
                        return w.failed(r);
                    },
                }
                w.up.last_status = null;
                return .done;
            }
        }.attempt);
        return created;
    }

    const Sign = struct { ms_headers: []const MsHeader = &.{}, content_length: usize, query: []const []const u8, if_match: []const u8 = "" };
    const Send = struct { w: *BlockBlobWriter, url: []const u8, sign: Sign, body: []const u8, replay: bool = false };

    /// Whether the blob's committed blocks are the ones put, in order; for a blob of none,
    /// whether it is empty.
    fn landed(self: *BlockBlobWriter) !objstore.Whose {
        const a = self.up.alloc();
        const put = self.up.ids.items;
        const empty = put.len == 0;
        const hdrs = try signedHeaders(a, self.blob.account, self.cred, .{
            .method = if (empty) "HEAD" else "GET",
            .canonical_resource = self.blob.canonical_resource,
            .query = if (empty) &.{} else &.{ "blocklisttype:committed", "comp:blocklist" },
        });
        const url = try authed(a, if (empty) self.blob.url else try msgfmt.allocPrint(a, "{s}?comp=blocklist&blocklisttype=committed", .{self.blob.url}), self.cred);
        const r = try objstore.exchange(a, self.up.client, .{ .method = if (empty) .HEAD else .GET, .url = url, .headers = hdrs });
        if (r.code != 200) return objstore.unanswered(r.code);
        if (empty) return if (r.content_length == 0) .mine else .other;
        const have = try xml.elementTexts(a, r.body, "Name");
        if (have.len != put.len) return .other;
        for (have, put) |h, p| if (!std.mem.eql(u8, h, p)) return .other;
        return .mine;
    }

    /// PUT with retry, signed afresh per attempt. `last_status` is cleared on success,
    /// since `putPart` retries a missing container and that first attempt's stale
    /// error must not be re-raised.
    fn send(self: *BlockBlobWriter, url: []const u8, sign: Sign, body: []const u8) !void {
        var ctx = Send{ .w = self, .url = url, .sign = sign, .body = body };
        try objstore.retry(self.policy(), &ctx, struct {
            fn attempt(c: *Send) !objstore.Verdict {
                const w = c.w;
                const replay = c.replay;
                c.replay = true;
                const hdrs = try signedHeaders(w.up.alloc(), w.blob.account, w.cred, .{
                    .method = "PUT",
                    .canonical_resource = w.blob.canonical_resource,
                    .ms_headers = c.sign.ms_headers,
                    .content_length = c.sign.content_length,
                    .query = c.sign.query,
                    .if_match = c.sign.if_match,
                });
                const r = try objstore.exchange(w.up.alloc(), w.up.client, .{ .method = .PUT, .url = c.url, .headers = hdrs, .payload = c.body });
                if (r.code == 201 or r.code == 200) {
                    w.up.last_status = null;
                    return .done;
                }
                const refused = r.code == 412 and c.sign.if_match.len > 0;
                if (refused and replay) if (try objstore.found(&w.up, try w.landed(), Error.AzureThrottled)) |v| return v;
                if (refused) return objstore.changed();
                return w.failed(r);
            }
        }.attempt);
    }

    /// Create the container; 409 (already exists) counts as success.
    fn createContainer(self: *BlockBlobWriter) !void {
        const base = self.blob.url[0 .. self.blob.url.len - self.blob.path.len - 1];
        const url = try authed(self.up.alloc(), try msgfmt.allocPrint(self.up.alloc(), "{s}?restype=container", .{base}), self.cred);
        const canon = self.blob.canonical_resource[0 .. self.blob.canonical_resource.len - self.blob.path.len - 1];

        const hdrs = try signedHeaders(self.up.alloc(), self.blob.account, self.cred, .{
            .method = "PUT",
            .canonical_resource = canon,
            .query = &.{"restype:container"},
        });

        const r = try objstore.exchange(self.up.alloc(), self.up.client, .{ .method = .PUT, .url = url, .headers = hdrs, .payload = "" });
        if (r.code != 201 and r.code != 409) return self.fail(r.code, r.body);
    }

    fn policy(self: *BlockBlobWriter) objstore.Policy {
        return .{ .rand = self.rand.random(), .sleep = self.sleep };
    }

    fn fail(self: *BlockBlobWriter, code: u16, body: []const u8) Error {
        return self.up.fail(Error, statusToError(code, body), code, body);
    }

    fn failed(self: *BlockBlobWriter, r: objstore.Response) objstore.Verdict {
        return r.failed(self.fail(r.code, r.body));
    }
};

test "block ids are the same width at every block number" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var client: HttpClient = undefined;
    const blob = try parseUrl(a, "az://acct/c/f.csv", null);
    var w = BlockBlobWriter{
        .up = .{ .arena = a, .vtable = BlockBlobWriter.parts, .client = &client },
        .blob = blob,
        .cred = .none,
        .content_type = "text/csv",
        .rand = std.Random.DefaultPrng.init(0),
    };
    const b0 = try w.blockId(0);
    try std.testing.expectEqual(b0.len, (try w.blockId(9)).len);
    try std.testing.expectEqual(b0.len, (try w.blockId(10)).len);
    try std.testing.expectEqual(b0.len, (try w.blockId(49_999)).len);
}

var test_slept_ms: u64 = 0;

fn testSleep(ns: u64) void {
    test_slept_ms += ns / std.time.ns_per_ms;
}

test "Put Block is re-put after a reset and waits out Retry-After; Put Block List is replayed after a 500" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        null,
        reply("503 Server Busy", "Retry-After: 2\r\n", "<Error><Code>ServerBusy</Code></Error>"),
        reply("201 Created", "", ""),
        reply("500 Internal Server Error", "", ""),
        reply("201 Created", "", ""),
    });
    defer srv.stop();
    var w = BlockBlobWriter{
        .up = .{ .arena = a, .vtable = BlockBlobWriter.parts, .client = &client },
        .blob = try parseUrl(a, "az://devstoreaccount1/c/f.csv", try srv.url(a, "")),
        .cred = .{ .key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==" },
        .content_type = "text/csv",
        .rand = std.Random.DefaultPrng.init(0),
        .sleep = testSleep,
    };
    test_slept_ms = 0;
    try w.up.ship("hello");
    try std.testing.expectEqual(@as(usize, 1), w.up.ids.items.len);
    try std.testing.expect(test_slept_ms >= 2000);
    try std.testing.expectEqualStrings(srv.line(0), srv.line(2));
    try w.up.finish();
    try std.testing.expectEqual(@as(usize, 5), srv.requests());
    try std.testing.expect(std.mem.indexOf(u8, srv.line(4), "comp=blocklist") != null);
    try std.testing.expectEqualStrings(srv.line(3), srv.line(4));
}

fn testStagingWriter(a: std.mem.Allocator, client: *HttpClient, srv: *http_fake.FakeServer, buf: []u8, block: []u8) !BlockBlobWriter {
    var w = BlockBlobWriter{
        .up = .{ .arena = a, .vtable = BlockBlobWriter.parts, .client = client, .part = block },
        .blob = try parseUrl(a, "az://devstoreaccount1/c/f.csv", try srv.url(a, "")),
        .cred = .{ .key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==" },
        .content_type = "text/csv",
        .rand = std.Random.DefaultPrng.init(0),
        .sleep = testSleep,
    };
    w.up.interface.buffer = buf;
    return w;
}

test "writes gather into whole blocks however they are chunked" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&([_]?[]const u8{reply("201 Created", "", "")} ** 5));
    defer srv.stop();
    var buf: [8]u8 = undefined;
    var block: [16]u8 = undefined;
    var w = try testStagingWriter(a, &client, &srv, &buf, &block);
    for (0..7) |_| try w.up.interface.writeAll("abcdefg");
    try w.up.interface.writeAll("h");
    try w.up.finish();
    try std.testing.expectEqual(@as(usize, 4), w.up.ids.items.len);
    try std.testing.expectEqual(@as(usize, 5), srv.requests());
    try std.testing.expect(std.mem.indexOf(u8, srv.line(4), "comp=blocklist") != null);
}

test "a long upload's memory does not grow with each block's request" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&([_]?[]const u8{reply("201 Created", "", "")} ** 40));
    defer srv.stop();
    var buf: [8]u8 = undefined;
    var block: [16]u8 = undefined;
    var w = try testStagingWriter(a, &client, &srv, &buf, &block);
    defer w.up.abort();
    try w.up.ids.ensureTotalCapacity(a, 64);
    for (0..8) |_| try w.up.interface.writeAll("0123456789abcdef");
    const early = ar.queryCapacity();
    for (0..32) |_| try w.up.interface.writeAll("0123456789abcdef");
    try std.testing.expectEqual(@as(usize, 40), w.up.ids.items.len);
    try std.testing.expect(ar.queryCapacity() - early <= 32 * 64);
}

test "putIfAbsent: 201 creates, 409 and 412 find one there, a missing container is made once" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        reply("201 Created", "", ""),
        reply("409 Conflict", "", "<Error><Code>BlobAlreadyExists</Code></Error>"),
        reply("412 Precondition Failed", "", "<Error><Code>ConditionNotMet</Code></Error>"),
        reply("404 Not Found", "", "<Error><Code>ContainerNotFound</Code></Error>"),
        reply("201 Created", "", ""),
        reply("201 Created", "", ""),
    });
    defer srv.stop();
    var w = BlockBlobWriter{
        .up = .{ .arena = a, .vtable = BlockBlobWriter.parts, .client = &client },
        .blob = try parseUrl(a, "az://devstoreaccount1/c/_delta_log/0.json", try srv.url(a, "")),
        .cred = .{ .key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==" },
        .content_type = "application/json",
        .rand = std.Random.DefaultPrng.init(0),
        .sleep = testSleep,
    };
    try std.testing.expect(try w.putIfAbsent("{}"));
    try std.testing.expect(!try w.putIfAbsent("{}"));
    try std.testing.expect(!try w.putIfAbsent("{}"));
    try std.testing.expect(try w.putIfAbsent("{}"));
    try std.testing.expectEqual(@as(usize, 6), srv.requests());
    try std.testing.expect(std.mem.indexOf(u8, srv.line(4), "restype=container") != null);
}

test "a block list under If-Match whose answer was lost is done when its own blocks are the ones committed, or it has none and the blob is empty" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    const changed = reply("412 Precondition Failed", "", "<Error><Code>ConditionNotMet</Code></Error>");
    for ([_]struct { blocks: usize, mine: bool }{ .{ .blocks = 1, .mine = true }, .{ .blocks = 1, .mine = false }, .{ .blocks = 0, .mine = true }, .{ .blocks = 0, .mine = false } }) |c| {
        var w = BlockBlobWriter{
            .up = .{ .arena = a, .vtable = BlockBlobWriter.parts, .client = &client, .if_match = "\"old\"" },
            .blob = undefined,
            .cred = .{ .key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==" },
            .content_type = "text/csv",
            .rand = std.Random.DefaultPrng.init(0),
            .sleep = testSleep,
            .nonce = 7,
        };
        if (c.blocks > 0) try w.up.ids.append(a, try w.blockId(0));
        const list = try msgfmt.allocPrint(a, "<BlockList><CommittedBlocks><Block><Name>{s}</Name><Size>1</Size></Block></CommittedBlocks></BlockList>", .{try w.blockId(if (c.mine) 0 else 1)});
        const body = if (c.blocks > 0) list else "";
        var srv: http_fake.FakeServer = undefined;
        try srv.start(&.{ reply("503 Server Busy", "", ""), changed, try msgfmt.allocPrint(a, "HTTP/1.1 200 OK\r\ncontent-length: {d}\r\nconnection: close\r\n\r\n{s}", .{ if (c.blocks == 0 and !c.mine) 9 else body.len, body }) });
        defer srv.stop();
        w.blob = try parseUrl(a, "az://devstoreaccount1/c/f.csv", try srv.url(a, ""));
        if (c.mine) try w.commit() else try std.testing.expectError(error.ObjectChanged, w.commit());
        _ = @import("../exec/eval.zig").takeFailure(error.ObjectChanged);
        try std.testing.expectEqual(@as(usize, 3), srv.requests());
        try std.testing.expect(std.mem.startsWith(u8, srv.line(2), if (c.blocks > 0) "GET " else "HEAD "));
    }
}

test "If-None-Match is signed in its own line of the string to sign" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
    const p = SignParams{ .method = "PUT", .canonical_resource = "/acct/c/f" };
    var q = p;
    q.if_none_match = "*";
    try std.testing.expect(!std.mem.eql(u8, try authHeader(a, "acct", key, p), try authHeader(a, "acct", key, q)));
}

test "query values escape the base64 characters that are not URL-safe" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("%2B", try percent.encodeAlloc(a, "+", ""));
    try std.testing.expectEqualStrings("a%2Fb%3D%3D", try percent.encodeAlloc(a, "a/b==", ""));
    try std.testing.expectEqualStrings("YmxrMDA", try percent.encodeAlloc(a, "YmxrMDA", ""));
}

test "parseUrl: host-style URL and signature for the real service" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const b = try parseUrl(a, "az://acct/cont/dir/sub/file.csv", null);
    try std.testing.expectEqualStrings("acct", b.account);
    try std.testing.expectEqualStrings("cont", b.container);
    try std.testing.expectEqualStrings("dir/sub/file.csv", b.path);
    try std.testing.expectEqualStrings("https://acct.blob.core.windows.net/cont/dir/sub/file.csv", b.url);
    try std.testing.expectEqualStrings("/acct/cont/dir/sub/file.csv", b.canonical_resource);

    const odd = try parseUrl(a, "az://acct/cont/ts=2026-01-01 00%3A00%3A00/a+b.parquet", null);
    try std.testing.expectEqualStrings("https://acct.blob.core.windows.net/cont/ts%3D2026-01-01%2000%253A00%253A00/a%2Bb.parquet", odd.url);
    try std.testing.expectEqualStrings("/acct/cont/ts%3D2026-01-01%2000%253A00%253A00/a%2Bb.parquet", odd.canonical_resource);
    try std.testing.expectError(Error.AzureBadUrl, parseUrl(a, "az://acct/cont", null));
    try std.testing.expectError(Error.AzureBadUrl, parseUrl(a, "https://x/y/z", null));
    try std.testing.expect(!isUrl("s3://b/k"));
}

test "parseUrl: path-style emulator repeats the account in the signed resource" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const b = try parseUrl(a, "az://devstoreaccount1/lake/in.csv", "http://127.0.0.1:31000");
    try std.testing.expectEqualStrings("http://127.0.0.1:31000/devstoreaccount1/lake/in.csv", b.url);
    try std.testing.expectEqualStrings("/devstoreaccount1/devstoreaccount1/lake/in.csv", b.canonical_resource);

    const c = try parseUrl(a, "az://devstoreaccount1/lake/in.csv", "http://127.0.0.1:31000/");
    try std.testing.expectEqualStrings(b.url, c.url);
}

test "rfc1123 matches the reference date from the Azure signing docs" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("Sun, 06 Nov 1994 08:49:37 GMT", try rfc1123(a, 784111777));
    try std.testing.expectEqualStrings("Thu, 01 Jan 1970 00:00:00 GMT", try rfc1123(a, 0));
}

test "authHeader: signatures match the SharedKey layout, header order does not matter, and Content-Length 0 signs as empty" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
    const date = "Sun, 06 Nov 1994 08:49:37 GMT";
    const res = "/devstoreaccount1/c/f.csv";

    const h1 = try authHeader(a, "devstoreaccount1", key, .{
        .method = "GET",
        .canonical_resource = res,
        .ms_headers = &.{
            .{ .name = "x-ms-version", .value = api_version },
            .{ .name = "x-ms-date", .value = date },
        },
    });
    const h2 = try authHeader(a, "devstoreaccount1", key, .{
        .method = "GET",
        .canonical_resource = res,
        .ms_headers = &.{
            .{ .name = "x-ms-date", .value = date },
            .{ .name = "x-ms-version", .value = api_version },
        },
    });
    try std.testing.expectEqualStrings("SharedKey devstoreaccount1:obRwfj83MnpKQKlq0x0hh52lTflQP09ZDntY2eAI7Hk=", h1);
    try std.testing.expectEqualStrings(h1, h2);

    const headers = &[_]MsHeader{
        .{ .name = "x-ms-date", .value = date },
        .{ .name = "x-ms-version", .value = api_version },
    };
    const omitted = try authHeader(a, "devstoreaccount1", key, .{ .method = "PUT", .canonical_resource = res, .ms_headers = headers, .content_type = "text/csv" });
    const zero = try authHeader(a, "devstoreaccount1", key, .{ .method = "PUT", .canonical_resource = res, .ms_headers = headers, .content_type = "text/csv", .content_length = 0 });
    const five = try authHeader(a, "devstoreaccount1", key, .{ .method = "PUT", .canonical_resource = res, .ms_headers = headers, .content_type = "text/csv", .content_length = 5 });
    try std.testing.expectEqualStrings("SharedKey devstoreaccount1:A3dhQWBT20oStAXoOomI0lCAMLRuq2OUX2fi9Zq0c78=", zero);
    try std.testing.expectEqualStrings(omitted, zero);
    try std.testing.expectEqualStrings("SharedKey devstoreaccount1:leEHE8BYEl9Yzf92qjOQxX5MlJKmy64LZXWbOKAA8AA=", five);
}

test "authHeader rejects a malformed key rather than signing with garbage" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectError(Error.AzureBadKey, authHeader(ar.allocator(), "acct", "not!base64!", .{
        .method = "GET",
        .canonical_resource = "/acct/c/f",
        .ms_headers = &.{},
    }));
}

const ListPage = struct {
    arena: std.mem.Allocator,
    client: *HttpClient,
    account: []const u8,
    prefix: []const u8,
    base: []const u8,
    canon: []const u8,
    cred: Cred,
    sleep: objstore.Sleep = std.Thread.sleep,

    fn page(c: ListPage, marker: []const u8) ![]const u8 {
        const plain = if (marker.len == 0)
            try msgfmt.allocPrint(c.arena, "{s}?restype=container&comp=list&prefix={s}", .{ c.base, try percent.encodeAlloc(c.arena, c.prefix, "") })
        else
            try msgfmt.allocPrint(c.arena, "{s}?restype=container&comp=list&prefix={s}&marker={s}", .{ c.base, try percent.encodeAlloc(c.arena, c.prefix, ""), try percent.encodeAlloc(c.arena, marker, "") });
        const url = try authed(c.arena, plain, c.cred);

        var q = std.array_list.Managed([]const u8).init(c.arena);
        try q.append("comp:list");
        if (marker.len > 0) try q.append(try msgfmt.allocPrint(c.arena, "marker:{s}", .{marker}));
        try q.append(try msgfmt.allocPrint(c.arena, "prefix:{s}", .{c.prefix}));
        try q.append("restype:container");

        var body: []const u8 = "";
        var prng = objstore.jitterPrng();
        const Ctx = struct { c: ListPage, q: []const []const u8, url: []const u8, out: *[]const u8 };
        try objstore.retry(.{ .rand = prng.random(), .sleep = c.sleep, .max_attempts = c.client.read_tries }, Ctx{ .c = c, .q = q.items, .url = url, .out = &body }, struct {
            fn attempt(x: Ctx) !objstore.Verdict {
                const hdrs = try signedHeaders(x.c.arena, x.c.account, x.c.cred, .{
                    .method = "GET",
                    .canonical_resource = x.c.canon,
                    .query = x.q,
                });
                const r = try objstore.exchange(x.c.arena, x.c.client, .{ .method = .GET, .url = x.url, .headers = hdrs });
                if (r.code != 200) return r.failed(statusToError(r.code, r.body));
                x.out.* = r.body;
                return .done;
            }
        }.attempt);
        return body;
    }
};

/// Lists blob names under `prefix`, container-relative, following continuation
/// markers, in Azure's lexicographic order. A flat listing returns only blobs.
pub fn listPrefix(
    arena: std.mem.Allocator,
    client: *HttpClient,
    account: []const u8,
    container: []const u8,
    prefix: []const u8,
    endpoint: ?[]const u8,
    cred: Cred,
) ![]objstore.Listed {
    const base = try containerBase(arena, account, container, endpoint);
    const ctx = ListPage{
        .arena = arena,
        .client = client,
        .account = account,
        .prefix = prefix,
        .base = base.url,
        .canon = try canonicalResource(arena, account, base.path),
        .cred = cred,
    };
    return objstore.listPages(arena, list_spec, ctx, ListPage.page);
}

pub const list_spec = objstore.ListSpec{ .item_tag = "Name", .next_tag = "NextMarker", .etag_tag = "Etag", .size_tag = "Content-Length" };

test "statusToError distinguishes causes instead of one catch-all" {
    try std.testing.expectEqual(Error.AzureAuthFailed, statusToError(403, "<Error><Code>AuthorizationFailure</Code></Error>"));
    try std.testing.expectEqual(Error.AzureContainerMissing, statusToError(404, "<Error><Code>ContainerNotFound</Code></Error>"));
    try std.testing.expectEqual(Error.AzureBlobNotFound, statusToError(404, "<Error><Code>BlobNotFound</Code></Error>"));
    try std.testing.expectEqual(Error.AzureThrottled, statusToError(503, ""));
    try std.testing.expectEqual(Error.AzureRequestFailed, statusToError(418, ""));
    try std.testing.expectEqual(Error.AzureAuthFailed, statusToError(400, "<Error><Code>AuthenticationFailed</Code></Error>"));
    try std.testing.expectEqual(Error.AzureBlobNotFound, statusToError(400, "<Error><Code>BlobNotFound</Code></Error>"));
    try std.testing.expectEqual(Error.AzureContainerMissing, statusToError(403, "<Error><Code>ContainerNotFound</Code></Error>"));
    try std.testing.expectEqual(Error.AzureRequestFailed, statusToError(400, "<Error><Code>InvalidHeaderValue</Code></Error>"));
}

/// Splits a prefix URL for listing. Unlike `parseUrl`, the prefix may be empty.
pub fn parsePrefix(url: []const u8) !struct { account: []const u8, container: []const u8, prefix: []const u8 } {
    if (!isUrl(url)) return Error.AzureBadUrl;
    const rest = scheme.Scheme.rest(url);
    const a_end = std.mem.indexOfScalar(u8, rest, '/') orelse return Error.AzureBadUrl;
    const account = rest[0..a_end];
    const after = rest[a_end + 1 ..];
    const c_end = std.mem.indexOfScalar(u8, after, '/') orelse return Error.AzureBadUrl;
    const container = after[0..c_end];
    if (account.len == 0 or container.len == 0) return Error.AzureBadUrl;
    return .{ .account = account, .container = container, .prefix = after[c_end + 1 ..] };
}

test "prefix URLs may have an empty prefix" {
    const p = try parsePrefix("az://acct/cont/year=2026/");
    try std.testing.expectEqualStrings("acct", p.account);
    try std.testing.expectEqualStrings("cont", p.container);
    try std.testing.expectEqualStrings("year=2026/", p.prefix);

    const bare = try parsePrefix("az://acct/cont/");
    try std.testing.expectEqualStrings("", bare.prefix);
}

pub const provider = objstore.Provider{
    .scheme = .az,
    .empty_prefix = Error.AzureEmptyPrefix,
    .missing = Error.AzureBlobNotFound,
    .suffix_ranges = false,
    .vtable = &.{
        .parse = vtParse,
        .list_prefix = vtListPrefix,
        .request_headers = vtRequestHeaders,
        .status_to_error = vtStatusToError,
        .open_writer = vtOpenWriter,
        .put_if_absent = vtPutIfAbsent,
    },
};

/// The object `url` names, its account and credential resolved from the URL's
/// first part; the request URL carries a SAS token, the `az://` one never does.
fn vtParse(arena: std.mem.Allocator, url: []const u8) anyerror!objstore.Object {
    const p = try parsePrefix(url);
    if (p.prefix.len == 0) return Error.AzureBadUrl;
    const t = resolve(arena, p.account);
    const b = try arena.create(Blob);
    b.* = try blobAt(arena, t.account, p.container, p.prefix, t.endpoint);
    b.cred = t.cred;
    return .{ .provider = &provider, .url = try authed(arena, b.url, b.cred), .ptr = b };
}

fn vtListPrefix(arena: std.mem.Allocator, client: *HttpClient, url: []const u8) anyerror![]objstore.Listed {
    const p = try parsePrefix(url);
    const t = resolve(arena, p.account);
    const got = try listPrefix(arena, client, t.account, p.container, p.prefix, t.endpoint, t.cred);
    for (got) |*o| o.name = try msgfmt.allocPrint(arena, "az://{s}/{s}/{s}", .{ p.account, p.container, o.name });
    return got;
}

fn vtRequestHeaders(ptr: *const anyopaque, arena: std.mem.Allocator, method: []const u8, range: []const u8) anyerror![]const std.http.Header {
    return requestHeaders(arena, objstore.cast(Blob, ptr).*, method, range);
}

fn vtStatusToError(code: u16, body: []const u8) anyerror {
    return statusToError(code, body);
}

fn vtOpenWriter(ptr: *const anyopaque, arena: std.mem.Allocator, client: ?*HttpClient, content_type: []const u8) anyerror!objstore.Writer {
    const w = try BlockBlobWriter.init(arena, client, objstore.cast(Blob, ptr).*, content_type);
    return objstore.writer(&w.up);
}

fn vtPutIfAbsent(ptr: *const anyopaque, arena: std.mem.Allocator, client: *HttpClient, bytes: []const u8, content_type: []const u8, why: *[]const u8) anyerror!bool {
    var w = BlockBlobWriter{
        .up = .{ .arena = arena, .vtable = BlockBlobWriter.parts, .client = client },
        .blob = objstore.cast(Blob, ptr).*,
        .cred = objstore.cast(Blob, ptr).cred,
        .content_type = content_type,
        .rand = objstore.jitterPrng(),
    };
    defer w.up.release();
    return w.putIfAbsent(bytes) catch |e| {
        why.* = arena.dupe(u8, w.up.last_error) catch "";
        return e;
    };
}

test "every retried status is AzureThrottled, which a run exits on as transient; 501, 505 and 511 are RequestFailed" {
    const env = @import("../runtime/env.zig");
    for ([_]u16{ 408, 429, 500, 502, 503, 504, 507, 509, 599 }) |c| {
        try std.testing.expectEqual(Error.AzureThrottled, statusToError(c, ""));
        try std.testing.expectEqual(Error.AzureThrottled, statusToError(c, "<Error><Code>InternalError</Code></Error>"));
        try std.testing.expect(env.isTransient(statusToError(c, "")));
    }
    for ([_]u16{ 400, 405, 409, 412, 418, 501, 505, 511, 600 }) |c| {
        try std.testing.expectEqual(Error.AzureRequestFailed, statusToError(c, ""));
        try std.testing.expect(!env.isTransient(statusToError(c, "")));
    }
    try std.testing.expectEqual(Error.AzureAuthFailed, statusToError(503, "<Error><Code>AuthenticationFailed</Code></Error>"));
    for (0..1000) |c| {
        const code: u16 = @intCast(c);
        try std.testing.expectEqual(objstore.retriable(code), statusToError(code, "") == Error.AzureThrottled);
    }
}

test "rfc1123 on civil writes exactly what the hand-rolled one did, years 0000 to 99999" {
    const Old = struct {
        fn rfc(arena: std.mem.Allocator, epoch_secs: i64) ![]const u8 {
            const days = @divFloor(epoch_secs, 86400);
            const secs_of_day = @as(u32, @intCast(epoch_secs - days * 86400));
            const c = civil.civilFromDays(days);
            const dow: usize = @intCast(@mod(days + 4, 7));
            const day_names = [_][]const u8{ "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat" };
            const mon_names = [_][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };
            return msgfmt.allocPrint(arena, "{s}, {d:0>2} {s} {d:0>4} {d:0>2}:{d:0>2}:{d:0>2} GMT", .{
                day_names[dow],          c.d,                mon_names[c.m - 1],
                @as(u32, @intCast(c.y)), secs_of_day / 3600, (secs_of_day % 3600) / 60,
                secs_of_day % 60,
            });
        }
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lo: i64 = civil.daysFromCivil(0, 1, 1) * 86400;
    const hi: i64 = civil.daysFromCivil(100000, 1, 1) * 86400 - 1;
    var prng = std.Random.DefaultPrng.init(11);
    const r = prng.random();
    const edges = [_]i64{ lo, -1, 0, 1, 86399, 784111777, 951782400, 253402300799, 253402300800, hi };
    for (0..100_000 + edges.len) |i| {
        const t = if (i < edges.len) edges[i] else r.intRangeAtMost(i64, lo, hi);
        _ = ar.reset(.retain_capacity);
        try std.testing.expectEqualStrings(try Old.rfc(a, t), try rfc1123(a, t));
    }
}

test "a connection's SAS token rides in every request's query, with no Authorization, and its name stays the URL's account part" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        reply("201 Created", "", ""),
        reply("201 Created", "", ""),
        reply("200 OK", "", "<EnumerationResults><Blobs><Blob><Name>dir/f.csv</Name></Blob></Blobs><NextMarker/></EnumerationResults>"),
    });
    defer srv.stop();
    const sas = "sv=2024-11-04&sp=rwl&sig=AbC%2Bd%3D";
    try register("tenant_sas_unit", .{ .account = "devstoreaccount1", .endpoint = try srv.url(a, ""), .sas_token = "?" ++ sas });

    const obj = try vtParse(a, "az://tenant_sas_unit/c/dir/f.csv");
    try std.testing.expect(std.mem.endsWith(u8, obj.url, "/devstoreaccount1/c/dir/f.csv?" ++ sas));
    const hdrs = try obj.getHeaders(a);
    for (hdrs) |h| try std.testing.expect(!std.ascii.eqlIgnoreCase(h.name, "Authorization"));

    var w = try BlockBlobWriter.init(a, &client, objstore.cast(Blob, obj.ptr).*, "text/csv");
    try w.up.ship("hello");
    try w.up.finish();
    try std.testing.expect(std.mem.indexOf(u8, srv.line(0), "?comp=block&blockid=") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.line(0), "&" ++ sas ++ " ") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.line(1), "?comp=blocklist&" ++ sas ++ " ") != null);
    try std.testing.expect(std.ascii.indexOfIgnoreCase(srv.headOf(0), "authorization:") == null);

    const urls = try vtListPrefix(a, &client, "az://tenant_sas_unit/c/dir/");
    try std.testing.expectEqual(@as(usize, 1), urls.len);
    try std.testing.expectEqualStrings("az://tenant_sas_unit/c/dir/f.csv", urls[0].name);
    try std.testing.expect(std.mem.indexOf(u8, srv.line(2), "comp=list&prefix=dir%2F&" ++ sas ++ " ") != null);
}

test "a connection's key signs as Shared Key for its own account; a name with no credential fails as it asks" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try register("tenant_key_unit", .{ .account = "realacct", .key = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==" });
    const obj = try vtParse(a, "az://tenant_key_unit/c/f.csv");
    try std.testing.expectEqualStrings("https://realacct.blob.core.windows.net/c/f.csv", obj.url);
    var signed = false;
    for (try obj.getHeaders(a)) |h| {
        if (std.mem.eql(u8, h.name, "Authorization")) signed = std.mem.startsWith(u8, h.value, "SharedKey realacct:");
    }
    try std.testing.expect(signed);

    if (std.posix.getenv(env_key) != null or std.posix.getenv(env_sas) != null) return;
    const bare = try vtParse(a, "az://nocredacct/c/f.csv");
    try std.testing.expectError(Error.AzureMissingKey, bare.getHeaders(a));
    try std.testing.expectError(Error.AzureMissingKey, BlockBlobWriter.init(a, null, objstore.cast(Blob, bare.ptr).*, "text/csv"));
}

test "a SAS token loses its spaces and leading `?`, and is appended after a URL's own query" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("sv=1&sig=x", sasQuery("  ?sv=1&sig=x\n"));
    try std.testing.expectEqualStrings("https://h/c/f?sv=1&sig=x", try authed(a, "https://h/c/f", .{ .sas = "sv=1&sig=x" }));
    try std.testing.expectEqualStrings("https://h/c?restype=container&sv=1&sig=x", try authed(a, "https://h/c?restype=container", .{ .sas = "sv=1&sig=x" }));
    try std.testing.expectEqualStrings("https://h/c/f", try authed(a, "https://h/c/f", .{ .key = "k" }));
}
