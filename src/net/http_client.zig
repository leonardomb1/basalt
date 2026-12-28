//! The REST/JSON source. GETs a URL and yields one batch per page of JSON
//! objects. Auth and pagination ride on the read's hints — its `PAGINATE`,
//! `RETRY` and `WITH (...)` clauses — whose keys mirror the `Options` field names
//! (a key no REST read takes is refused at plan time):
//!
//!   SELECT * FROM HTTP('https://api.x/items')
//!     PAGINATE BY cursor (field = 'next')
//!     WITH (bearer_env = 'API_TOKEN', items = 'data');
//!
//! Pagination modes:
//!   (none)             one GET, one batch.
//!   paginate = page    `?<page_param>=N` (N starts at `start_page`), optionally
//!                      `&<size_param>=<page_size>`; stops on an empty page, or
//!                      after exactly `total_field` pages (or `total_rows_field`
//!                      rows over the first page's) for APIs that never return an
//!                      empty one.
//!   paginate = offset  like `page`, but the param advances by `page_size` from
//!                      `start_offset` (OData `$skip`/`$top` style).
//!   paginate = cursor  reads `<cursor_field>` (dotted path) from each response;
//!                      a value starting with http(s):// is the next URL, anything
//!                      else is sent URL-encoded as `?<cursor_param>=<value>`; stops when the
//!                      field is missing/null/empty or the page is empty.
//! `max_pages` caps every mode so a misbehaving API can't loop forever. On a
//! method that sends a body (POST, PUT, PATCH) the page, size and cursor values go
//! into it, unless `paging_in = 'query'` keeps them in the URL: a JSON body has each
//! set as its key (`bodyWith`, a dotted key nested, a string kept a string), a form
//! has `&k=v` appended, URL-encoded. Every option's value is checked before the first request
//! (`optionProblem`): a method, mode or body type none of its names is refused, not
//! read as the default.
//! `stop_short` ends on a page shorter than page_size; it is opt-in because a
//! server that caps page size below the requested one makes the short page lie.
//! An empty body or bare JSON `null` is an empty page.
//!
//! Auth: `bearer_env`/`auth_env`/`user_env`+`pass_env` name environment variables
//! (keeps tokens out of script text); `bearer` prepends "Bearer ", `auth`/`auth_env`
//! send the Authorization value verbatim (session-token APIs). `bearer`/`auth`
//! take literals (useful with for-loop `${var}` interpolation), and
//! `header = "Name: value"` adds an extra raw header, repeated for more, a later one
//! replacing an earlier of its name; a User-Agent or Accept given that way replaces
//! the client's (`basalt/<version>`, `application/json`) instead of being sent
//! twice, which some WAFs reject.
//!
//! Connection-level form: `CREATE CONNECTION itsm TYPE http OPTIONS (base_url =
//! ...)` and `FROM itsm.GET('/path', k = v)`. The path resolves against the
//! connection's `base_url` (spaces auto-encoded, so OData filters read naturally)
//! and auth lives on the connection; unknown connection keys are an error
//! too:
//!   auth = 'bearer'      token = env('TOK')                  -> Bearer <token>
//!   auth = 'basic'       user = ..., password = ...          -> Basic <b64>
//!   auth = 'header'      header_name/header_value            -> any API-key header
//!   auth = 'login_json'  login_url + body_* attrs            -> POST a JSON object
//!                        built from every `body_<field>` attr; the response token
//!                        (`token_path`, default the whole response string) is sent
//!                        as `token_header` (default Authorization) with
//!                        `token_prefix` (default none).
//!   auth = 'oauth2'      login_url (`token_url` also accepted) + client_id/
//!                        client_secret [+ scope] -> client-credentials form POST;
//!                        token_path defaults to access_token, prefix to "Bearer ".
//! Session kinds (login_json, oauth2) re-login and retry the page once on a 401,
//! so server-side session expiry mid-pull heals itself. A 401 goes to re-login
//! before `retry_statuses` is consulted. A login request runs like a page, under
//! its deadline and retries.
//!
//! Resilience: transient failures (`netconn.transientStatus`: 408, 429 and every 5xx
//! but 501, 505 and 511; connection resets) retry in place
//! `retries` times through `objstore.retry`, backing off from `retry_base_ms` with
//! jitter, stretched to a `Retry-After` of up to a minute, so one blip deep in a long
//! backfill does not restart the run. `retry_statuses` ("404,501") marks extra
//! codes transient for APIs that misreport an outage; if they outlive the budget
//! the run exits 75 so the control plane re-runs it. A socket failure that
//! survives the budget surfaces as HttpTransportFailed, never as a std.Io
//! WriteFailed/ReadFailed, which must not count as transient globally (a CSV
//! sink's disk-full is WriteFailed too). `progress_ms` emits a heartbeat.
//!
//! Deadlines and prefetch: `timeout_ms` bounds every page fetch and login, its
//! retries included, sequential, prefetched or replayed after a re-login, by running
//! it on a detached worker in a `Slot`; a black-holed
//! request surfaces as ConnectionTimedOut. The worker cannot be interrupted, so it
//! is abandoned (bounded and counted) and frees itself if the server ever
//! answers. That is why a slot reads only its own arena snapshot and the
//! gpa-allocated client (never the run arena or the HttpSource), and a state CAS
//! decides whether consumer or worker frees it. `prefetch` (page/offset modes)
//! keeps N such slots in flight, which helps slow APIs that compute pages in
//! parallel and hurts servers that serialise requests per session.
//!
//! TLS: std's verifier walks the server's chain strictly in presentation order,
//! so `repairBundle` re-anchors a misordered chain; BASALT_CA_BUNDLE or SSL_CERT_FILE
//! (a PEM file) is the manual override for chains it cannot fix, such as a missing
//! intermediate. Responses decompress straight into the caller's allocating
//! writer (`decompress_direct`): through std's fixed window buffer the flate
//! decoder could emit up to 258 bytes past the limit and abort the process.
//!
//! Pages are read as rows by `format/json/read.zig`, as a JSON file is: the schema from
//! the first page's rows, later pages coerced to it, missing keys null and new keys
//! dropped. Each page is fetched whole into the per-batch arena, so memory stays
//! flat across pages.

const std = @import("std");
const platform = @import("../base/platform.zig");
const HttpClient = @import("http_std.zig");
const msgfmt = @import("../base/msgfmt.zig");
const objstore = @import("../store/objstore.zig");
const types = @import("../lang/types.zig");
const ast = @import("../lang/ast.zig");
const Batch = @import("../exec/batch.zig").Batch;
const driver = @import("../exec/driver.zig");
const netconn = @import("conn.zig");
const fjson = @import("../format/json/read.zig");
const jt = @import("../exec/json.zig");
const textconv = @import("../exec/textconv.zig");
const eval = @import("../exec/eval.zig");
const ChainCapture = @import("tls_client.zig").ChainCapture;
const trust = @import("trust.zig");
const init = @import("tls_client.zig").init;
const obs = @import("../exec/obs.zig");
const trace = @import("../base/iotrace.zig");
const percent = @import("../base/percent.zig");
const url_text = @import("../base/url.zig");
const scheme = @import("../store/scheme.zig");
const inflate = @import("../base/inflate.zig");
const http_fake = @import("../testing/http_fake.zig");

/// The most one response body may decode to, a page or a login reply.
const max_page_bytes = 256 << 20;

/// The longest a server's `Retry-After` stretches one wait between attempts.
const max_retry_after_ms = 60_000;

/// Adds to `bundle` each CA certificate the server presents that chains to one
/// already there (`trust.grow`); true if the bundle grew.
pub fn repairBundle(gpa: std.mem.Allocator, bundle: *std.crypto.Certificate.Bundle, host: []const u8, port: u16) bool {
    if (comptime !platform.net) return false;
    var cap = ChainCapture{};
    harvestChain(gpa, host, port, &cap) catch return false;
    var ders: [cap.bufs.len][]const u8 = undefined;
    for (0..cap.count) |i| ders[i] = cap.bufs[i][0..cap.lens[i]];
    return trust.grow(gpa, bundle, ders[0..cap.count], std.time.timestamp());
}

/// After a failed TLS handshake, the client's CA bundle grown from the chain `uri`'s
/// host presents (see `repairBundle`); true when a replay may now succeed.
pub fn repairClient(client: *HttpClient, uri: std.Uri) bool {
    const h = uriHost(uri) orelse return false;
    client.loadRoots() catch return false;
    return repairBundle(client.allocator, &client.ca_bundle, h, uri.port orelse 443);
}

/// `repairClient` for `url`, at most once per `done` flag, which it sets.
pub fn repairOnce(client: *HttpClient, done: *bool, url: []const u8) bool {
    if (done.*) return false;
    done.* = true;
    const uri = std.Uri.parse(url) catch return false;
    return repairClient(client, uri);
}

/// Captures the chain a server presents over an unverified handshake. SNI and the
/// hostname are still sent and checked; only the CA path is not verified.
fn harvestChain(gpa: std.mem.Allocator, host: []const u8, port: u16, cap: *ChainCapture) !void {
    const stream = try netconn.dial(gpa, host, port, .{ .tune = false });
    defer stream.close();
    var in_buf: [std.crypto.tls.max_ciphertext_record_len]u8 = undefined;
    var out_buf: [std.crypto.tls.max_ciphertext_record_len]u8 = undefined;
    var sr = stream.reader(&in_buf);
    var sw = stream.writer(&out_buf);
    var wbuf: [std.crypto.tls.max_ciphertext_record_len]u8 = undefined;
    var rbuf: [std.crypto.tls.max_ciphertext_record_len * 2]u8 = undefined;
    _ = try init(sr.interface(), &sw.interface, .{
        .host = .{ .explicit = host },
        .ca = .no_verification,
        .chain = cap,
        .write_buffer = &wbuf,
        .read_buffer = &rbuf,
    });
}

pub fn uriHost(uri: std.Uri) ?[]const u8 {
    const c = uri.host orelse return null;
    return switch (c) {
        .raw => |s| s,
        .percent_encoded => |s| s,
    };
}

pub const AuthKind = enum { none, bearer, basic, header, login_json, oauth2 };

pub const KV = struct { key: []const u8, value: []const u8 };

pub const ConnConfig = struct {
    base_url: []const u8 = "",
    auth: AuthKind = .none,
    token: []const u8 = "",
    user: []const u8 = "",
    password: []const u8 = "",
    header_name: []const u8 = "",
    header_value: []const u8 = "",
    login_url: []const u8 = "",
    scope: []const u8 = "",
    body: []const KV = &.{},
    token_path: []const u8 = "",
    token_header: []const u8 = "Authorization",
    token_prefix: ?[]const u8 = null,
};

/// Builds a ConnConfig from resolved connection attrs. `body_<field>` attrs pass
/// into the login JSON object; an unknown key is an error that `errmsg` names.
pub fn connFromKvs(arena: std.mem.Allocator, kvs: []const KV, errmsg: *[]const u8) !ConnConfig {
    var cc = ConnConfig{};
    var body = std.array_list.Managed(KV).init(arena);
    for (kvs) |kv| {
        if (std.mem.startsWith(u8, kv.key, "body_")) {
            try body.append(.{ .key = kv.key["body_".len..], .value = kv.value });
        } else if (std.mem.eql(u8, kv.key, "base_url")) {
            cc.base_url = kv.value;
        } else if (std.mem.eql(u8, kv.key, "auth")) {
            cc.auth = std.meta.stringToEnum(AuthKind, kv.value) orelse {
                errmsg.* = try msgfmt.allocPrint(arena, "unknown auth kind `{s}`", .{kv.value});
                return error.BadHttpConn;
            };
        } else if (std.mem.eql(u8, kv.key, "token")) {
            cc.token = kv.value;
        } else if (std.mem.eql(u8, kv.key, "user") or std.mem.eql(u8, kv.key, "client_id")) {
            cc.user = kv.value;
        } else if (std.mem.eql(u8, kv.key, "password") or std.mem.eql(u8, kv.key, "client_secret")) {
            cc.password = kv.value;
        } else if (std.mem.eql(u8, kv.key, "header_name")) {
            cc.header_name = kv.value;
        } else if (std.mem.eql(u8, kv.key, "header_value")) {
            cc.header_value = kv.value;
        } else if (std.mem.eql(u8, kv.key, "login_url") or std.mem.eql(u8, kv.key, "login_path") or std.mem.eql(u8, kv.key, "token_url")) {
            cc.login_url = kv.value;
        } else if (std.mem.eql(u8, kv.key, "scope")) {
            cc.scope = kv.value;
        } else if (std.mem.eql(u8, kv.key, "token_path")) {
            cc.token_path = kv.value;
        } else if (std.mem.eql(u8, kv.key, "token_header")) {
            cc.token_header = kv.value;
        } else if (std.mem.eql(u8, kv.key, "token_prefix")) {
            cc.token_prefix = kv.value;
        } else {
            errmsg.* = try msgfmt.allocPrint(arena, "unknown attribute `{s}`", .{kv.key});
            return error.BadHttpConn;
        }
    }
    cc.body = try body.toOwnedSlice();
    if (cc.base_url.len == 0) {
        errmsg.* = "missing `base_url`";
        return error.BadHttpConn;
    }
    if (cc.auth == .bearer and cc.token.len == 0) {
        errmsg.* = "auth 'bearer' needs a `token`";
        return error.BadHttpConn;
    }
    return cc;
}

pub const AuthState = struct {
    arena: std.mem.Allocator,
    cc: ConnConfig,
    header: ?std.http.Header = null,
    logger: ?*obs.Logger = null,

    /// The header every request carries, logging in through `src` the first time a
    /// session kind needs a token.
    pub fn ensure(self: *AuthState, src: *HttpSource) !?std.http.Header {
        if (self.header) |h| return h;
        switch (self.cc.auth) {
            .none => return null,
            .bearer => self.header = .{
                .name = "Authorization",
                .value = try msgfmt.allocPrint(self.arena, "Bearer {s}", .{self.cc.token}),
            },
            .basic => {
                const raw = try msgfmt.allocPrint(self.arena, "{s}:{s}", .{ self.cc.user, self.cc.password });
                const enc = std.base64.standard.Encoder;
                const b64 = try self.arena.alloc(u8, enc.calcSize(raw.len));
                _ = enc.encode(b64, raw);
                self.header = .{ .name = "Authorization", .value = try msgfmt.allocPrint(self.arena, "Basic {s}", .{b64}) };
            },
            .header => self.header = .{ .name = self.cc.header_name, .value = self.cc.header_value },
            .login_json, .oauth2 => try src.login(self),
        }
        return self.header;
    }

    const LoginReq = struct { url: []const u8, payload: []const u8, content_type: []const u8 };

    fn loginRequest(self: *AuthState) !LoginReq {
        const arena = self.arena;
        const is_oauth = self.cc.auth == .oauth2;
        var content_type: []const u8 = undefined;
        var payload: []const u8 = undefined;
        if (is_oauth) {
            content_type = "application/x-www-form-urlencoded";
            var buf = std.array_list.Managed(u8).init(arena);
            try buf.appendSlice("grant_type=client_credentials");
            try appendForm(&buf, "client_id", self.cc.user);
            try appendForm(&buf, "client_secret", self.cc.password);
            if (self.cc.scope.len > 0) try appendForm(&buf, "scope", self.cc.scope);
            payload = try buf.toOwnedSlice();
        } else {
            content_type = "application/json";
            var map = std.json.ObjectMap.init(arena);
            for (self.cc.body) |kv| try map.put(kv.key, .{ .string = kv.value });
            payload = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = map }, .{});
        }
        return .{ .url = self.cc.login_url, .payload = payload, .content_type = content_type };
    }

    /// Takes the token out of the login response, copying all it keeps into the arena.
    fn acceptLogin(self: *AuthState, code: u16, res_body: []const u8) !void {
        const arena = self.arena;
        const is_oauth = self.cc.auth == .oauth2;
        if (code != 200) {
            const b = res_body;
            var ub: [512]u8 = undefined;
            obs.logOr(self.logger, .err, "login http {d} from {s}: {f}", .{ code, redactUrl(&ub, self.cc.login_url), std.zig.fmtString(b[0..@min(b.len, 300)]) });
            return statusError(code);
        }
        const body = std.mem.trim(u8, res_body, " \t\r\n");
        if (body.len == 0) return error.LoginTokenMissing;
        try jt.validate(arena, body);
        const path = if (self.cc.token_path.len > 0)
            self.cc.token_path
        else if (is_oauth) "access_token" else ".";
        const raw = if (std.mem.eql(u8, path, ".")) body else ((try fjson.field(arena, body, path)) orelse return error.LoginTokenMissing);
        if (raw[0] != '"') return error.LoginTokenMissing;
        const tok = try jt.decodeString(arena, raw[1 .. raw.len - 1]);
        if (!lineSafe(tok)) return eval.explain(error.BadHeaderValue, "the login response's token holds a line break or NUL, which would inject into every request's headers");
        const prefix = self.cc.token_prefix orelse (if (is_oauth) "Bearer " else "");
        self.header = .{
            .name = self.cc.token_header,
            .value = try msgfmt.allocPrint(arena, "{s}{s}", .{ prefix, tok }),
        };
    }
};

/// `url` as logs and messages show it: without a `user:pass@` and with each query
/// value replaced by `...`, as either may hold a credential.
pub const redactUrl = url_text.shown;

/// Whether a server-sent value can go into a header or request line as is: a CR,
/// LF or NUL in it would end the line and start one the server chose.
fn lineSafe(s: []const u8) bool {
    return std.mem.indexOfAny(u8, s, "\r\n\x00") == null;
}

pub fn appendForm(buf: *std.array_list.Managed(u8), key: []const u8, val: []const u8) !void {
    try buf.append('&');
    try buf.appendSlice(key);
    try buf.append('=');
    try formEncode(buf, val);
}

pub const formEncode = percent.encode;

pub fn joinUrl(arena: std.mem.Allocator, base: []const u8, path: []const u8) ![]const u8 {
    if (path.len == 0) return base;
    if (scheme.of(path).has(.http)) return path;
    const b = std.mem.trimRight(u8, base, "/");
    const sep: []const u8 = if (path.len > 0 and path[0] == '/') "" else "/";
    return msgfmt.allocPrint(arena, "{s}{s}{s}", .{ b, sep, path });
}

/// `path` with each param appended as `key=value`, both percent-encoded, after a
/// `?` or, when the path already carries a query string, an `&`.
pub fn withQuery(arena: std.mem.Allocator, path: []const u8, params: []const KV) ![]const u8 {
    if (params.len == 0) return path;
    var buf = std.array_list.Managed(u8).init(arena);
    try buf.appendSlice(path);
    var sep: u8 = if (std.mem.indexOfScalar(u8, path, '?') != null) '&' else '?';
    for (params) |p| {
        try buf.append(sep);
        try formEncode(&buf, p.key);
        try buf.append('=');
        try formEncode(&buf, p.value);
        sep = '&';
    }
    return buf.toOwnedSlice();
}

/// Encodes the one character that breaks URI parsing but appears constantly in
/// hand-written OData filters: the space. Everything else is the author's job.
pub fn encodeSpaces(arena: std.mem.Allocator, url: []const u8) ![]const u8 {
    const n = std.mem.count(u8, url, " ");
    if (n == 0) return url;
    const out = try arena.alloc(u8, url.len + n * 2);
    var j: usize = 0;
    for (url) |c| {
        if (c == ' ') {
            @memcpy(out[j..][0..3], "%20");
            j += 3;
        } else {
            out[j] = c;
            j += 1;
        }
    }
    return out;
}

pub const decompress_direct: []u8 = &.{};

/// Ends a read of `path` whose transfer failed with `e` part way (`Response.bodyErr`)
/// as `HttpBodyTruncated`, a transient failure, saying so.
pub fn brokeOff(path: []const u8, e: anyerror) error{HttpBodyTruncated} {
    var url_buf: [512]u8 = undefined;
    var buf: [1024]u8 = undefined;
    return @errorCast(eval.explain(error.HttpBodyTruncated, msgfmt.clipPrint(&buf, "`{s}`: the connection was lost before the whole file arrived ({s}); run it again", .{ redactUrl(&url_buf, path), @errorName(e) })));
}

/// A response's body with its `Content-Encoding` undone by basalt's own decoders:
/// gzip (concatenated members read as one), deflate (a zlib stream, as RFC 9110 has
/// it) and zstd, each decoder and its window in `arena`. The body is read by its
/// framing whatever the method (`framedReader`). A `ReadFailed` the transfer
/// did not raise (`bodyErr` null) is the decoder's: the body is not what its
/// encoding says.
pub fn decodedBody(arena: std.mem.Allocator, resp: *HttpClient.Response, transfer_buf: []u8) !*std.Io.Reader {
    const ce = resp.head.content_encoding;
    if (ce == .compress) return error.UnsupportedCompressionMethod;
    const framed = resp.framedReader(transfer_buf);
    const raw = if (ce == .identity) framed else blk: {
        const end = try arena.create(BodyEnd);
        end.* = .{ .raw = framed, .http = &resp.request.reader, .interface = .{ .vtable = &.{ .stream = BodyEnd.streamFn }, .buffer = try arena.alloc(u8, 4096), .seek = 0, .end = 0 } };
        break :blk &end.interface;
    };
    switch (ce) {
        .identity, .compress => return raw,
        .gzip => {
            const g = try arena.create(inflate.Gunzip);
            g.init(raw, try arena.alloc(u8, inflate.buffer_len), try arena.alloc(u8, 64 << 10));
            return &g.interface;
        },
        .deflate => {
            const d = try arena.create(inflate.Inflate);
            d.* = .init(raw, .zlib, try arena.alloc(u8, inflate.buffer_len));
            return &d.reader;
        },
        .zstd => {
            const z = try arena.create(std.compress.zstd.Decompress);
            z.* = .init(raw, try arena.alloc(u8, std.compress.zstd.default_window_len + std.compress.zstd.block_size_max), .{});
            return &z.reader;
        },
    }
}

/// A response body as a decoder reads it: at its end once the response has ended
/// (std's body reader is not to be read again then, and a gzip decoder looks for
/// another member past the first one's end).
const BodyEnd = struct {
    raw: *std.Io.Reader,
    http: *const std.http.Reader,
    interface: std.Io.Reader,

    fn streamFn(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *BodyEnd = @alignCast(@fieldParentPtr("interface", r));
        if (self.raw.buffered().len == 0 and (self.http.state == .ready or self.http.state == .closing)) return error.EndOfStream;
        return self.raw.stream(w, limit);
    }
};

pub fn initClient(gpa: std.mem.Allocator) HttpClient {
    var client = HttpClient{ .allocator = gpa };
    useProxies(&client);
    const env = trust.envBundle(gpa) orelse return client;
    defer gpa.free(env.path);
    trust.roots(gpa, &client.ca_bundle, env.path) catch return client;
    client.next_https_rescan_certs = false;
    return client;
}

/// The client every ranged read of the process goes through, whatever its thread, so a
/// file opened after another at the same host takes over its connection. It is never
/// closed, and its CA bundle must not be repaired, as others may be reading it: a read
/// that needs that takes a client of its own. All it asks for are bytes a server has at
/// hand, so one silent for `silent_s` is taken for lost and asked again.
pub fn shared() *HttpClient {
    shared_once.call();
    return &shared_client;
}

/// `shared` for a caller with something to fall back on, which gives a server that is
/// silent or out of reach up sooner (`hurry`).
pub fn brief() *HttpClient {
    brief_once.call();
    return &brief_client;
}

/// Has `client` ask a server twice at most, some seconds each: one lost connection is
/// made up for, and no caller waits long for a server that is down.
pub fn hurry(client: *HttpClient) void {
    client.io_timeout_s = brief_s;
    client.connect_timeout_s = brief_s;
    client.read_tries = 2;
}

const brief_s = if (@import("builtin").is_test) 1 else 5;

var shared_client: HttpClient = undefined;
var shared_once = std.once(initShared);
var brief_client: HttpClient = undefined;
var brief_once = std.once(initBrief);

fn initBrief() void {
    brief_client = initClient(platform.gpa);
    hurry(&brief_client);
}

fn initShared() void {
    shared_client = initClient(platform.gpa);
    shared_client.io_timeout_s = silent_s;
    shared_client.connection_pool.free_size = kept_connections;
}

/// The connections kept open between requests: at least as many as a read-ahead has
/// under way (`format/parquet/ahead.zig`), as one more is closed when its request ends
/// and made again for the next.
const kept_connections = 128;

/// How long a ranged read, a listing or a HEAD waits for a server's next byte.
pub const silent_s = 30;

/// A client of the caller's own for `url`, whose TLS handshake failed on `shared`, with
/// the CA bundle that one lacks (`repairClient`); null when there is no more to trust.
pub fn repaired(gpa: std.mem.Allocator, url: []const u8) ?HttpClient {
    const uri = std.Uri.parse(url) catch return null;
    var client = initClient(gpa);
    if (repairClient(&client, uri)) return client;
    client.deinit();
    return null;
}

/// The environment's proxies, read once: `HTTPS_PROXY` (else `ALL_PROXY`) for HTTPS,
/// `HTTP_PROXY` (else `ALL_PROXY`) for HTTP, each also in lower case, and the hosts
/// `NO_PROXY` reaches directly. Kept for the process, as every client points at them.
const Proxies = struct {
    http: ?*HttpClient.Proxy = null,
    https: ?*HttpClient.Proxy = null,
    no: []const []const u8 = &.{},
};

var proxies: Proxies = .{};
var proxies_once = std.once(loadProxies);

fn loadProxies() void {
    var mem = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    const a = mem.allocator();
    var probe = HttpClient{ .allocator = a };
    probe.initDefaultProxies(a) catch return;
    proxies.http = probe.http_proxy;
    proxies.https = probe.https_proxy;
    for ([_][]const u8{ "no_proxy", "NO_PROXY" }) |name| {
        const text = std.process.getEnvVarOwned(a, name) catch continue;
        var list = std.array_list.Managed([]const u8).init(a);
        var it = std.mem.tokenizeScalar(u8, text, ',');
        while (it.next()) |e| list.append(e) catch return;
        proxies.no = list.items;
        break;
    }
}

/// Points `client` at the environment's proxies.
pub fn useProxies(client: *HttpClient) void {
    proxies_once.call();
    client.http_proxy = proxies.http;
    client.https_proxy = proxies.https;
    client.no_proxy = proxies.no;
}

pub const Mode = enum { none, page, offset, cursor };

/// The deadline and retries one request runs under, a page's from its read's
/// `timeout_ms`, `retries` and `retry_base_ms`; a SQL Server AAD token call takes
/// the defaults.
pub const Deadline = struct {
    timeout_ms: i64 = netconn.request_timeout_ms,
    retries: i64 = 2,
    retry_base_ms: i64 = 500,
};

/// One request a slot's worker sends.
pub const Request = struct {
    url: []const u8,
    body: ?[]const u8 = null,
    method: Method = .get,
    content_type: ?[]const u8 = null,
    /// Sent as given, an `Authorization` among them; at most `max_headers`.
    headers: []const std.http.Header = &.{},
};

/// A REST read's method, written in any case. Only post, put and patch send a body.
pub const Method = enum {
    get,
    post,
    put,
    patch,
    delete,

    pub fn hasBody(m: Method) bool {
        return m == .post or m == .put or m == .patch;
    }

    fn wire(m: Method) std.http.Method {
        return switch (m) {
            .get => .GET,
            .post => .POST,
            .put => .PUT,
            .patch => .PATCH,
            .delete => .DELETE,
        };
    }
};

pub const BodyType = enum { form, json };

/// Where page numbers, offsets and cursors go: the URL's query string, or the body.
pub const PagingIn = enum { query, body };

pub const Reply = struct { code: u16, body: []u8 };

/// A request outside any read, such as an identity provider's realm or token call,
/// sent exactly as a page is: on a slot's worker under `dl`'s deadline and
/// `netconn.transientStatus` retries, so a black-holed endpoint is ConnectionTimedOut.
/// The slot owns its client, so an abandoned worker frees both; the body is `gpa`'s.
pub fn request(gpa: std.mem.Allocator, req: Request, dl: Deadline) !Reply {
    if (driver.aborting()) return error.Aborted;
    const client = try gpa.create(HttpClient);
    client.* = initClient(gpa);
    const slot = HttpSource.makeSlot(gpa, client, req, dl, user_agent, 0) catch |e| {
        client.deinit();
        gpa.destroy(client);
        return e;
    };
    slot.owns_client = true;
    HttpSource.startSlot(slot) catch |e| {
        HttpSource.freeSlot(slot);
        return e;
    };
    var red_buf: [512]u8 = undefined;
    HttpSource.waitSlot(slot, deadlineAfter(dl.timeout_ms)) catch |e| {
        obs.logOr(null, .warn, "request abandoned ({s}): {s}", .{ @errorName(e), redactUrl(&red_buf, req.url) });
        return e;
    };
    defer HttpSource.freeSlot(slot);
    if (slot.err) |e| return mapTransport(e);
    return .{ .code = slot.code, .body = try gpa.dupe(u8, slot.body) };
}

fn deadlineAfter(timeout_ms: i64) i64 {
    return if (timeout_ms > 0) std.time.milliTimestamp() +| timeout_ms else std.math.maxInt(i64);
}

pub const Options = struct {
    bearer: ?[]const u8 = null,
    bearer_env: ?[]const u8 = null,
    auth: ?[]const u8 = null,
    auth_env: ?[]const u8 = null,
    user_env: ?[]const u8 = null,
    pass_env: ?[]const u8 = null,
    /// Extra headers, each `Name: value`, a later one replacing an earlier of its name.
    headers: []const []const u8 = &.{},
    items: ?[]const u8 = null,
    method: Method = .get,
    body: ?[]const u8 = null,
    body_type: BodyType = .form,
    /// Null: in the body when the method sends one, else in the query string.
    paging_in: ?PagingIn = null,
    paginate: Mode = .none,
    page_count: ?*u64 = null,
    page_param: []const u8 = "page",
    start_page: i64 = 1,
    start_offset: i64 = 0,
    size_param: ?[]const u8 = null,
    page_size: i64 = 100,
    cursor_param: []const u8 = "cursor",
    cursor_field: []const u8 = "next",
    max_pages: i64 = 10_000,
    /// The items the columns are typed from, read across as many pages as it takes.
    sample: usize = (fjson.Options{}).sample,
    /// The columns the query takes, when it names them: each item decodes only those,
    /// and a key past the sample is passed over rather than failing the read
    /// (`fjson.Options.project`).
    project: ?[]const []const u8 = null,
    prefetch: i64 = 1,
    retries: i64 = (Deadline{}).retries,
    retry_base_ms: i64 = (Deadline{}).retry_base_ms,
    timeout_ms: i64 = (Deadline{}).timeout_ms,
    progress_ms: i64 = 30_000,
    retry_statuses: ?[]const u8 = null,
    logger: ?*obs.Logger = null,
    total_field: ?[]const u8 = null,
    /// A total of rows, not pages: the pages are it over the first page's rows.
    total_rows_field: ?[]const u8 = null,
    stop_short: bool = false,
};

/// The read's options from its hints, later hints winning; values `optionProblem`
/// refuses are never seen here, so an unreadable one keeps its default. Every
/// `header` counts, a later one replacing an earlier of the same name.
pub fn optsFromHints(arena: std.mem.Allocator, hints: []const ast.Hint) !Options {
    var o = Options{};
    var headers = std.array_list.Managed([]const u8).init(arena);
    for (hints) |h| {
        const sv: ?[]const u8 = switch (h.value) {
            .str => |s| s,
            .ident => |s| s,
            else => null,
        };
        const iv = intOf(h.value);
        if (std.mem.eql(u8, h.key, "bearer")) {
            o.bearer = sv;
        } else if (std.mem.eql(u8, h.key, "bearer_env")) {
            o.bearer_env = sv;
        } else if (std.mem.eql(u8, h.key, "auth")) {
            o.auth = sv;
        } else if (std.mem.eql(u8, h.key, "auth_env")) {
            o.auth_env = sv;
        } else if (std.mem.eql(u8, h.key, "user_env")) {
            o.user_env = sv;
        } else if (std.mem.eql(u8, h.key, "pass_env")) {
            o.pass_env = sv;
        } else if (std.mem.eql(u8, h.key, "header")) {
            if (sv) |v| {
                for (headers.items, 0..) |old, i| if (std.ascii.eqlIgnoreCase(headerName(old), headerName(v))) {
                    _ = headers.orderedRemove(i);
                    break;
                };
                try headers.append(v);
            }
        } else if (std.mem.eql(u8, h.key, "items")) {
            o.items = sv;
        } else if (std.mem.eql(u8, h.key, "method")) {
            if (sv) |v| if (enumNoCase(Method, v)) |m| {
                o.method = m;
            };
        } else if (std.mem.eql(u8, h.key, "body")) {
            o.body = sv;
        } else if (std.mem.eql(u8, h.key, "body_type")) {
            if (sv) |v| if (enumNoCase(BodyType, v)) |t| {
                o.body_type = t;
            };
        } else if (std.mem.eql(u8, h.key, "paginate")) {
            if (sv) |v| if (enumNoCase(Mode, v)) |m| {
                o.paginate = m;
            };
        } else if (std.mem.eql(u8, h.key, "paging_in")) {
            if (sv) |v| if (enumNoCase(PagingIn, v)) |w| {
                o.paging_in = w;
            };
        } else if (std.mem.eql(u8, h.key, "page_param")) {
            if (sv) |v| o.page_param = v;
        } else if (std.mem.eql(u8, h.key, "start_page")) {
            if (iv) |n| o.start_page = n;
        } else if (std.mem.eql(u8, h.key, "start_offset")) {
            if (iv) |n| o.start_offset = n;
        } else if (std.mem.eql(u8, h.key, "size_param")) {
            o.size_param = sv;
        } else if (std.mem.eql(u8, h.key, "page_size")) {
            if (iv) |n| o.page_size = n;
        } else if (std.mem.eql(u8, h.key, "cursor_param")) {
            if (sv) |v| o.cursor_param = v;
        } else if (std.mem.eql(u8, h.key, "cursor_field")) {
            if (sv) |v| o.cursor_field = v;
        } else if (std.mem.eql(u8, h.key, "max_pages")) {
            if (iv) |n| o.max_pages = n;
        } else if (std.mem.eql(u8, h.key, "prefetch")) {
            if (iv) |n| o.prefetch = n;
        } else if (std.mem.eql(u8, h.key, "sample")) {
            if (iv) |n| if (n >= 1) {
                o.sample = @intCast(n);
            };
        } else if (std.mem.eql(u8, h.key, "stop_short")) {
            if (flagOf(h.value)) |b| o.stop_short = b;
        } else if (std.mem.eql(u8, h.key, "total_field")) {
            o.total_field = sv;
        } else if (std.mem.eql(u8, h.key, "total_rows_field")) {
            o.total_rows_field = sv;
        } else if (std.mem.eql(u8, h.key, "retries")) {
            if (iv) |n| o.retries = n;
        } else if (std.mem.eql(u8, h.key, "retry_base_ms")) {
            if (iv) |n| o.retry_base_ms = n;
        } else if (std.mem.eql(u8, h.key, "retry_statuses")) {
            o.retry_statuses = sv;
        } else if (std.mem.eql(u8, h.key, "progress_ms")) {
            if (iv) |n| o.progress_ms = n;
        } else if (std.mem.eql(u8, h.key, "timeout_ms")) {
            if (iv) |n| o.timeout_ms = n;
        }
    }
    o.headers = try headers.toOwnedSlice();
    return o;
}

/// A header's name, the text before its colon, trimmed.
fn headerName(h: []const u8) []const u8 {
    const colon = std.mem.indexOfScalar(u8, h, ':') orelse return h;
    return std.mem.trim(u8, h[0..colon], " ");
}

fn headerValue(h: []const u8) []const u8 {
    const colon = std.mem.indexOfScalar(u8, h, ':') orelse return "";
    return std.mem.trim(u8, h[colon + 1 ..], " ");
}

/// The most `header` options a read sends, past its auth and `Accept`.
pub const max_headers = 16;

/// `v` as one of `E`'s names, whatever its case.
fn enumNoCase(comptime E: type, v: []const u8) ?E {
    var buf: [16]u8 = undefined;
    if (v.len > buf.len) return null;
    return std.meta.stringToEnum(E, std.ascii.lowerString(&buf, v));
}

/// A number written bare or quoted, as a loop's `'${n}'` renders.
pub fn intOf(v: ast.HintVal) ?i64 {
    return switch (v) {
        .int => |n| n,
        .str => |s| std.fmt.parseInt(i64, std.mem.trim(u8, s, " "), 10) catch null,
        else => null,
    };
}

/// A flag written bare, or as `= true` / `= false`, quoted or not.
fn flagOf(v: ast.HintVal) ?bool {
    return switch (v) {
        .flag => true,
        .str, .ident => |s| textconv.boolText(.hint, s),
        else => null,
    };
}

/// What a REST option's value must be; `int` holds the least number it takes.
const Takes = union(enum) { text, header, statuses, flag, int: i64, method, body_type, paginate, paging_in };

fn takesOf(key: []const u8) ?Takes {
    const T = struct { []const u8, Takes };
    const table = [_]T{
        .{ "items", .text },               .{ "body", .text },                  .{ "bearer", .text },
        .{ "bearer_env", .text },          .{ "auth", .text },                  .{ "auth_env", .text },
        .{ "user_env", .text },            .{ "pass_env", .text },              .{ "page_param", .text },
        .{ "size_param", .text },          .{ "cursor_param", .text },          .{ "cursor_field", .text },
        .{ "total_field", .text },         .{ "header", .header },              .{ "retry_statuses", .statuses },
        .{ "stop_short", .flag },          .{ "method", .method },              .{ "body_type", .body_type },
        .{ "paginate", .paginate },        .{ "start_page", .{ .int = 0 } },    .{ "start_offset", .{ .int = 0 } },
        .{ "page_size", .{ .int = 1 } },   .{ "max_pages", .{ .int = 1 } },     .{ "prefetch", .{ .int = 1 } },
        .{ "retries", .{ .int = 0 } },     .{ "retry_base_ms", .{ .int = 0 } }, .{ "timeout_ms", .{ .int = 1 } },
        .{ "progress_ms", .{ .int = 0 } }, .{ "paging_in", .paging_in },        .{ "total_rows_field", .text },
        .{ "sample", .{ .int = 1 } },
    };
    for (table) |t| if (std.mem.eql(u8, t[0], key)) return t[1];
    return null;
}

pub const OptionProblem = struct { msg: []const u8, pos: ast.Pos };

/// The first REST option in `hints` whose value the read could not use as written,
/// so a typo fails before any request rather than falling back to a default: a
/// method, body type or paging mode none of its names, a number where text goes or
/// text where a number does, a flag that is neither true nor false, a header with
/// no `Name:`, and, when `hints` are a whole read's (`whole`), a body on a method
/// that sends none. They are in the order the read applies them, a connection's
/// before its read's. A value known only when it runs (`.later`), and with `holes`
/// one still holding a loop's `${...}`, is left alone, for the run to check once
/// filled in.
pub fn optionProblem(arena: std.mem.Allocator, hints: []const ast.Hint, holes: bool, whole: bool) error{OutOfMemory}!?OptionProblem {
    var method: Method = .get;
    var method_at: ?ast.Pos = null;
    var body_at: ?ast.Pos = null;
    var body: ?[]const u8 = null;
    var body_type: BodyType = .form;
    var paginate: Mode = .none;
    var paging_in: ?PagingIn = null;
    var paging_at: ?ast.Pos = null;
    var total_at: ?ast.Pos = null;
    var total_rows_at: ?ast.Pos = null;
    var headers: usize = 0;
    for (hints) |h| {
        const takes = takesOf(h.key) orelse continue;
        const text: ?[]const u8 = switch (h.value) {
            .str, .ident => |v| v,
            else => null,
        };
        if (h.value == .later or (holes and text != null and std.mem.indexOf(u8, text.?, "${") != null)) {
            if (std.mem.eql(u8, h.key, "body")) {
                body_at = h.pos;
                body = null;
            }
            continue;
        }
        const why: ?[]const u8 = switch (takes) {
            .text => if (text == null) "takes a quoted string" else null,
            .header => if (text) |t| headerWhy(t) else "takes one header, as 'Name: value'",
            .statuses => if (text) |t| statusesWhy(t) else "takes quoted status codes, as '404,501'",
            .flag => if (flagOf(h.value) == null) "is a flag: write it bare, or `= true` / `= false`" else null,
            .int => |least| if (intOf(h.value)) |n| (if (n < least) (if (least == 0) "cannot be negative" else "must be at least 1") else null) else "takes a whole number",
            .method => if (text) |t| (if (enumNoCase(Method, t)) |m| blk: {
                method = m;
                method_at = h.pos;
                break :blk null;
            } else "is one of get, post, put, patch or delete") else "is one of get, post, put, patch or delete",
            .paginate => if (text != null and enumNoCase(Mode, text.?) != null) blk: {
                paginate = enumNoCase(Mode, text.?).?;
                break :blk null;
            } else "is one of none, page, offset or cursor",
            .paging_in => if (text != null and enumNoCase(PagingIn, text.?) != null) blk: {
                paging_in = enumNoCase(PagingIn, text.?).?;
                paging_at = h.pos;
                break :blk null;
            } else "is `query` or `body`",
            .body_type => if (text != null and enumNoCase(BodyType, text.?) != null) blk: {
                body_type = enumNoCase(BodyType, text.?).?;
                break :blk null;
            } else "is `form` or `json`",
        };
        if (why) |w| return .{ .pos = h.pos, .msg = try msgfmt.allocPrint(arena, "REST option `{s}` {s}{s}", .{ h.key, w, try givenText(arena, h.value) }) };
        if (std.mem.eql(u8, h.key, "body")) {
            body_at = h.pos;
            body = text;
        }
        if (std.mem.eql(u8, h.key, "header")) {
            headers += 1;
            if (headers > max_headers) return .{ .pos = h.pos, .msg = try msgfmt.allocPrint(arena, "a REST read sends at most {d} `header` options", .{max_headers}) };
        }
        if (std.mem.eql(u8, h.key, "total_field")) total_at = h.pos;
        if (std.mem.eql(u8, h.key, "total_rows_field")) total_rows_at = h.pos;
    }
    if (whole) if (total_at) |a| if (total_rows_at) |b| return .{
        .pos = if (a.line > b.line or (a.line == b.line and a.col > b.col)) a else b,
        .msg = "a REST read takes one of `total_field` (a count of pages) and `total_rows_field` (a count of rows), not both",
    };
    if (whole) if (body_at) |at| if (!method.hasBody()) return .{
        .pos = method_at orelse at,
        .msg = try msgfmt.allocPrint(arena, "a REST read with a `body` sends it with `method = 'post'`, `'put'` or `'patch'`, not {s}", .{if (method_at == null) "the default GET" else @tagName(method)}),
    };
    if (whole) if (paging_in) |w| if (w == .body and !method.hasBody()) return .{
        .pos = paging_at.?,
        .msg = try msgfmt.allocPrint(arena, "`paging_in = 'body'` needs a method that sends a body, `post`, `put` or `patch`, not {s}", .{if (method_at == null) "the default GET" else @tagName(method)}),
    };
    const in_body = if (paging_in) |w| w == .body else method.hasBody();
    if (whole and paginate != .none and in_body and body_type == .json) if (body) |b| {
        const t = std.mem.trim(u8, b, " \t\r\n");
        const object = t.len > 0 and t[0] == '{' and valid: {
            jt.validate(arena, t) catch |e| switch (e) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidJson => break :valid false,
            };
            break :valid true;
        };
        if (!object) return .{ .pos = body_at.?, .msg = "a JSON `body` that pages takes its page values as keys, so it must be one JSON object, as '{\"query\": \"x\"}'" };
    };
    return null;
}

fn givenText(arena: std.mem.Allocator, v: ast.HintVal) ![]const u8 {
    return switch (v) {
        .flag => " (given bare)",
        .int => |n| msgfmt.allocPrint(arena, " (given {d})", .{n}),
        .str => |s| msgfmt.allocPrint(arena, " (given '{s}')", .{if (s.len > 60) s[0..60] else s}),
        .ident => |s| msgfmt.allocPrint(arena, " (given `{s}`)", .{s}),
        .later, .expr => " (given a value known when it runs)",
    };
}

fn headerWhy(h: []const u8) ?[]const u8 {
    const colon = std.mem.indexOfScalar(u8, h, ':') orelse return "takes one header, as 'Name: value'";
    const name = std.mem.trim(u8, h[0..colon], " ");
    if (name.len == 0) return "takes one header, as 'Name: value'";
    for (name) |c| if (c <= ' ' or c >= 0x7f) return "has a header name with a space or control character";
    if (!lineSafe(h)) return "holds a line break or NUL, which would inject into the request";
    return null;
}

fn statusesWhy(list: []const u8) ?[]const u8 {
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |part| {
        const n = std.fmt.parseInt(u16, std.mem.trim(u8, part, " "), 10) catch return "takes status codes separated by commas, as '404,501'";
        if (n < 100 or n > 599) return "takes status codes from 100 to 599";
    }
    return null;
}

pub const HttpSource = struct {
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    client: *HttpClient,
    zombies: usize = 0,
    base_url: []const u8,
    opts: Options,
    headers: []const std.http.Header,
    schema: *types.Schema,
    take: fjson.Take = .all,
    first: ?Batch,
    page_no: i64,
    next_url: ?[]const u8 = null,
    /// A cursor that is no URL, sent in the body (`pagingInBody`) on the next page.
    cursor_tok: ?[]const u8 = null,
    pages_fetched: i64 = 0,
    done: bool = false,
    repaired: bool = false,
    auth: ?*AuthState = null,
    slots: std.array_list.Managed(*Slot) = undefined,
    pages_issued: i64 = 0,
    issue_done: bool = false,
    auth_gen: u32 = 0,
    total_pages: ?i64 = null,
    logger: ?*obs.Logger = null,
    rows_done: u64 = 0,
    pages_done: i64 = 0,
    last_progress_ms: i64 = 0,

    const SlotState = enum(u32) { running, done, abandoned };

    const Slot = struct {
        /// A futex word: the worker wakes its waiter as it sets `done`.
        state: std.atomic.Value(u32) = std.atomic.Value(u32).init(@intFromEnum(SlotState.running)),
        gpa: std.mem.Allocator,
        snap: std.heap.ArenaAllocator,
        client: *HttpClient,
        method: Method,
        content_type: ?[]const u8,
        user_agent: []const u8,
        url: []const u8,
        req_body: ?[]const u8 = null,
        hdrs: [max_headers + 4]std.http.Header = undefined,
        nh: usize = 0,
        gen: u32,
        retries: i64,
        retry_base_ms: i64,
        retry_statuses: ?[]const u8 = null,
        code: u16 = 0,
        body: []const u8 = &.{},
        err: ?anyerror = null,
        owns_client: bool = false,
        /// Where the worker logs its retries; `let_go`, set under `log_mu` before a
        /// waiter abandons the slot, stops it, as the run that owns the logger may end.
        logger: ?*obs.Logger = null,
        log_mu: std.Thread.Mutex = .{},
        let_go: bool = false,
    };

    fn freeSlot(slot: *Slot) void {
        const gpa = slot.gpa;
        if (slot.owns_client) {
            slot.client.deinit();
            gpa.destroy(slot.client);
        }
        slot.snap.deinit();
        gpa.destroy(slot);
    }

    /// A slot for `req` with everything it reads copied into its own arena, not yet
    /// started.
    fn makeSlot(gpa: std.mem.Allocator, client: *HttpClient, req: Request, dl: Deadline, ua: []const u8, gen: u32) !*Slot {
        const slot = try gpa.create(Slot);
        slot.* = .{
            .gpa = gpa,
            .snap = std.heap.ArenaAllocator.init(gpa),
            .client = client,
            .method = req.method,
            .content_type = null,
            .user_agent = undefined,
            .url = undefined,
            .gen = gen,
            .retries = dl.retries,
            .retry_base_ms = dl.retry_base_ms,
        };
        errdefer freeSlot(slot);
        const sa = slot.snap.allocator();
        slot.user_agent = try sa.dupe(u8, ua);
        slot.url = try sa.dupe(u8, req.url);
        if (req.body) |b| slot.req_body = try sa.dupe(u8, b);
        if (req.content_type) |ct| slot.content_type = try sa.dupe(u8, ct);
        if (req.headers.len > max_headers) return error.TooManyHeaders;
        for (req.headers) |h| {
            slot.hdrs[slot.nh] = .{ .name = try sa.dupe(u8, h.name), .value = try sa.dupe(u8, h.value) };
            slot.nh += 1;
        }
        return slot;
    }

    fn startSlot(slot: *Slot) !void {
        var th = try platform.spawn(.{}, workerMain, .{slot});
        th.detach();
    }

    pub fn open(arena: std.mem.Allocator, gpa: std.mem.Allocator, url: []const u8, opts: Options) !*HttpSource {
        return openConn(arena, gpa, .{ .base_url = url }, "", opts);
    }

    pub fn openConn(arena: std.mem.Allocator, gpa: std.mem.Allocator, cc: ConnConfig, path: []const u8, opts: Options) !*HttpSource {
        if (std.mem.indexOfAny(u8, path, "\r\n") != null) return error.UrlContainsLineBreak;
        const url = try encodeSpaces(arena, try joinUrl(arena, cc.base_url, path));
        const headers = try buildHeaders(arena, opts);
        const self = try arena.create(HttpSource);
        const client = try gpa.create(HttpClient);
        client.* = initClient(gpa);
        self.* = .{
            .arena = arena,
            .gpa = gpa,
            .client = client,
            .base_url = url,
            .auth = null,
            .opts = opts,
            .headers = headers,
            .schema = undefined,
            .first = null,
            .page_no = if (opts.paginate == .offset) opts.start_offset else opts.start_page,
        };
        self.logger = opts.logger;
        self.slots = std.array_list.Managed(*Slot).init(gpa);
        errdefer self.close();
        if (cc.auth != .none) {
            var rcc = cc;
            rcc.login_url = try joinUrl(arena, cc.base_url, cc.login_url);
            const a = try arena.create(AuthState);
            a.* = .{ .arena = arena, .cc = rcc, .logger = opts.logger };
            self.auth = a;
        }

        const first_req = try self.pageReq(arena);
        const page = try self.fetchParsed(arena, first_req);
        self.noteProgress(page.items.len);
        if (opts.total_field orelse opts.total_rows_field) |tf| {
            if (try fjson.field(arena, page.root, tf)) |tv| {
                const n = try totalOf(arena, tf, tv);
                self.total_pages = if (opts.total_field != null) n else pagesOf(n, page.items.len);
            }
        }
        self.advance(arena, page.root, page.items.len) catch |e| return e;
        var items = std.array_list.Managed([]const u8).init(arena);
        try items.appendSlice(page.items);
        while (items.items.len < opts.sample and !self.done) {
            const more = try self.fetchParsed(arena, try self.pageReq(arena));
            try self.advance(arena, more.root, more.items.len);
            if (more.items.len == 0) break;
            self.noteProgress(more.items.len);
            try items.appendSlice(more.items);
        }
        const schema = try arena.create(types.Schema);
        const p = try fjson.projected(arena, try fjson.schemaOf(arena, items.items, opts.sample), opts.project);
        schema.* = p.schema;
        self.schema = schema;
        self.take = p.take;
        self.first = try fjson.batchOf(arena, self.schema, items.items, self.take, 0);
        return self;
    }

    /// A total the first page states: a whole number, written bare or quoted, as
    /// some APIs send `"totalCount": "12"`. Anything else fails the read, since a
    /// count misread would stop it early or let it run to `max_pages`.
    fn totalOf(arena: std.mem.Allocator, name: []const u8, raw: []const u8) !i64 {
        const text = if (raw[0] == '"') std.mem.trim(u8, try jt.decodeString(arena, raw[1 .. raw.len - 1]), " ") else raw;
        const n: ?i64 = switch (jt.number(text)) {
            .int => |i| i,
            .float => |f| if (f == @trunc(f) and @abs(f) < 1e15) @intFromFloat(f) else null,
            .text => null,
        };
        if (n) |v| if (v >= 0) return v;
        return eval.explain(error.HttpTotalNotCount, try msgfmt.allocPrint(arena, "the response's `{s}` is `{s}`, not a whole number of pages or rows", .{ name, if (raw.len > 40) raw[0..40] else raw }));
    }

    /// The pages `rows` fill at the first page's `per` rows each: what the server
    /// sends, which a cap below the requested `page_size` makes fewer than asked.
    fn pagesOf(rows: i64, per: usize) i64 {
        if (per == 0) return 0;
        const p: i64 = @intCast(per);
        return @divFloor(rows + p - 1, p);
    }

    fn noteProgress(self: *HttpSource, n_rows: usize) void {
        self.pages_done += 1;
        self.rows_done += n_rows;
        if (self.opts.progress_ms <= 0) return;
        const now = std.time.milliTimestamp();
        if (self.last_progress_ms == 0) {
            self.last_progress_ms = now;
            return;
        }
        if (now - self.last_progress_ms < self.opts.progress_ms) return;
        self.last_progress_ms = now;
        if (self.total_pages) |t| {
            obs.logOr(self.logger, .info, "http: pages {d}/{d}, rows {d}", .{ self.pages_done, t, self.rows_done });
        } else {
            obs.logOr(self.logger, .info, "http: pages {d}, rows {d}", .{ self.pages_done, self.rows_done });
        }
    }

    const Page = struct { root: []const u8, items: []const []const u8 };

    fn fetchParsed(self: *HttpSource, arena: std.mem.Allocator, req: PageReq) !Page {
        const body = try self.fetchPage(arena, req);
        const trimmed = std.mem.trim(u8, body, " \t\r\n");
        if (trimmed.len == 0 or std.mem.eql(u8, trimmed, "null")) return .{ .root = "null", .items = &.{} };
        try jt.validate(arena, trimmed);
        return .{ .root = trimmed, .items = try itemsOf(arena, trimmed, self.opts.items) };
    }

    fn advance(self: *HttpSource, arena: std.mem.Allocator, root: []const u8, n_items: usize) !void {
        self.pages_fetched += 1;
        switch (self.opts.paginate) {
            .none => self.done = true,
            .page => {
                self.page_no += 1;
                if (self.pageEnds(n_items)) self.done = true;
            },
            .offset => {
                self.page_no += self.opts.page_size;
                if (self.pageEnds(n_items)) self.done = true;
            },
            .cursor => {
                self.next_url = null;
                self.cursor_tok = null;
                if (n_items == 0 or self.pages_fetched >= self.opts.max_pages) {
                    self.done = true;
                    return;
                }
                const cur = (if (std.mem.eql(u8, root, "null")) null else try fjson.field(arena, root, self.opts.cursor_field)) orelse {
                    self.done = true;
                    return;
                };
                if (cur[0] != '"') {
                    self.done = true;
                    return;
                }
                const tok = try jt.decodeString(arena, cur[1 .. cur.len - 1]);
                if (tok.len == 0) {
                    self.done = true;
                    return;
                }
                if (scheme.of(tok).has(.http)) {
                    if (!lineSafe(tok)) return eval.explain(error.BadHeaderValue, "the response's next-page URL holds a line break or NUL, which would inject into the request");
                    if (!objstore.sameOrigin(self.base_url, tok)) return eval.explain(error.HttpCrossOriginPage, "the response's next-page URL is on another host or scheme than the first page's, and this read's headers and login go only to its own");
                    self.next_url = try self.arena.dupe(u8, tok);
                } else if (self.pagingInBody()) {
                    self.cursor_tok = try self.arena.dupe(u8, tok);
                } else {
                    self.next_url = try withParam(self.arena, self.base_url, self.opts.cursor_param, tok);
                }
            },
        }
    }

    fn pageEnds(self: *HttpSource, n_items: usize) bool {
        if (n_items == 0 or self.pages_fetched >= self.opts.max_pages) return true;
        if (self.total_pages) |t| {
            if (self.pages_fetched >= t) return true;
        }
        return self.opts.stop_short and n_items < self.opts.page_size;
    }

    const PageReq = struct { url: []const u8, body: ?[]const u8 };

    fn pageReq(self: *HttpSource, arena: std.mem.Allocator) !PageReq {
        if (self.opts.page_count) |n| n.* += 1;
        switch (self.opts.paginate) {
            .none => return .{ .url = self.base_url, .body = self.opts.body },
            .page, .offset => {
                var buf: [32]u8 = undefined;
                const n = try std.fmt.bufPrint(&buf, "{d}", .{self.page_no});
                if (self.pagingInBody()) {
                    var body = try bodyWith(arena, self.opts, self.opts.body, self.opts.page_param, .{ .int = self.page_no });
                    if (self.opts.size_param) |sp| body = try bodyWith(arena, self.opts, body, sp, .{ .int = self.opts.page_size });
                    return .{ .url = self.base_url, .body = body };
                }
                var url = try withParam(arena, self.base_url, self.opts.page_param, n);
                if (self.opts.size_param) |sp| {
                    const sz = try std.fmt.bufPrint(&buf, "{d}", .{self.opts.page_size});
                    url = try withParam(arena, url, sp, sz);
                }
                return .{ .url = url, .body = self.opts.body };
            },
            .cursor => {
                const tok = self.cursor_tok orelse return .{ .url = self.next_url orelse self.base_url, .body = self.opts.body };
                return .{ .url = self.base_url, .body = try bodyWith(arena, self.opts, self.opts.body, self.opts.cursor_param, .{ .text = tok }) };
            },
        }
    }

    /// Whether page numbers, offsets and cursors go in the body: as `paging_in` says,
    /// else whenever the method sends one.
    fn pagingInBody(self: *const HttpSource) bool {
        return if (self.opts.paging_in) |w| w == .body else self.opts.method.hasBody();
    }

    fn contentType(self: *HttpSource, body: ?[]const u8) ?[]const u8 {
        if (body == null) return null;
        return if (self.opts.body_type == .json) "application/json" else "application/x-www-form-urlencoded";
    }

    fn fetchPage(self: *HttpSource, arena: std.mem.Allocator, req: PageReq) ![]const u8 {
        if (driver.aborting()) return error.Aborted;
        return self.settle(arena, try self.spawnFetch(req), false);
    }

    /// The one fetch path, sequential or prefetched: a slot's body once its worker has
    /// run the retries under the page deadline. A 401 re-logs in and a TLS failure
    /// repairs the CA bundle, each once, and is replayed as a fresh slot under its own
    /// deadline and retries; 401 goes to re-login before `retry_statuses` applies.
    fn settle(self: *HttpSource, arena: std.mem.Allocator, slot: *Slot, replay: bool) ![]const u8 {
        var red_buf: [512]u8 = undefined;
        const shown = redactUrl(&red_buf, slot.url);
        self.awaitSlot(slot) catch |e| {
            obs.logOr(self.logger, .warn, "page fetch abandoned ({s}): {s}", .{ @errorName(e), shown });
            return e;
        };
        defer freeSlot(slot);
        if (slot.err) |e| {
            if (e == error.TlsInitializationFailed and !replay and self.alone() and self.tryRepair(slot.url)) return self.replayOf(arena, slot);
            obs.logOr(self.logger, .err, "page fetch failed ({s}): {s}", .{ @errorName(e), shown });
            return mapTransport(e);
        }
        if (slot.code == 401 and !replay) {
            const a = self.auth orelse return self.listedFallback(401, self.raiseStatus(401, slot.url, slot.body));
            if (slot.gen >= self.auth_gen) {
                if (!try self.relogin(a)) return self.listedFallback(401, self.raiseStatus(401, slot.url, slot.body));
                self.auth_gen += 1;
            }
            return self.replayOf(arena, slot);
        }
        if (slot.code == 204) return "";
        if (slot.code != 200) return self.raiseStatus(slot.code, slot.url, slot.body);
        return arena.dupe(u8, slot.body);
    }

    /// No other worker can be using the client, so its CA bundle may grow.
    fn alone(self: *HttpSource) bool {
        return self.slots.items.len == 0 and self.zombies == 0;
    }

    fn replayOf(self: *HttpSource, arena: std.mem.Allocator, slot: *Slot) ![]const u8 {
        return self.settle(arena, try self.spawnFetch(.{ .url = slot.url, .body = slot.req_body }), true);
    }

    fn tryRepair(self: *HttpSource, url: []const u8) bool {
        return repairOnce(self.client, &self.repaired, url);
    }

    fn prefetchOn(self: *HttpSource) bool {
        return self.opts.prefetch > 1 and
            (self.opts.paginate == .page or self.opts.paginate == .offset);
    }

    fn issueSlot(self: *HttpSource) !void {
        if (self.total_pages) |t| {
            if (1 + self.pages_issued >= t) {
                self.issue_done = true;
                return;
            }
        }
        if (self.pages_issued + 1 >= self.opts.max_pages) self.issue_done = true;
        try self.slots.ensureUnusedCapacity(1);
        const slot = try self.spawnSlot();
        self.slots.appendAssumeCapacity(slot);
        switch (self.opts.paginate) {
            .page => self.page_no += 1,
            .offset => self.page_no += self.opts.page_size,
            else => unreachable,
        }
        self.pages_issued += 1;
    }

    /// Page strings are built in a scratch arena and duped into the slot's own;
    /// building them in the run arena would grow it by ~2x URL bytes per page.
    fn spawnSlot(self: *HttpSource) !*Slot {
        var scratch = std.heap.ArenaAllocator.init(self.gpa);
        defer scratch.deinit();
        const req = try self.pageReq(scratch.allocator());
        return self.spawnFetch(req);
    }

    /// A login request, run like a page: on a slot's worker under the page deadline
    /// and the same retries, so a black-holed token endpoint is ConnectionTimedOut.
    fn login(self: *HttpSource, a: *AuthState) anyerror!void {
        const req = try a.loginRequest();
        const span = trace.begin(.login, req.url);
        defer span.finish();
        const slot = try self.spawnSlotFor(.{ .url = req.url, .body = req.payload }, .post, req.content_type, false);
        var red_buf: [512]u8 = undefined;
        self.awaitSlot(slot) catch |e| {
            obs.logOr(self.logger, .warn, "login abandoned ({s}): {s}", .{ @errorName(e), redactUrl(&red_buf, req.url) });
            return e;
        };
        defer freeSlot(slot);
        if (slot.err) |e| {
            obs.logOr(self.logger, .err, "login failed ({s}): {s}", .{ @errorName(e), redactUrl(&red_buf, req.url) });
            return mapTransport(e);
        }
        return a.acceptLogin(slot.code, slot.body);
    }

    /// Logs in again after a 401: false when the auth kind has no session or the
    /// login is refused, while a login that timed out or was aborted fails the read.
    fn relogin(self: *HttpSource, a: *AuthState) !bool {
        switch (a.cc.auth) {
            .login_json, .oauth2 => {},
            else => return false,
        }
        a.header = null;
        self.login(a) catch |e| switch (e) {
            error.ConnectionTimedOut, error.Aborted => return e,
            else => return false,
        };
        return true;
    }

    fn spawnFetch(self: *HttpSource, req: PageReq) !*Slot {
        return self.spawnSlotFor(req, self.opts.method, self.contentType(req.body), true);
    }

    /// A page carries the source's headers and auth; a login carries neither.
    fn spawnSlotFor(self: *HttpSource, req: PageReq, method: Method, content_type: ?[]const u8, page: bool) !*Slot {
        const dl: Deadline = .{ .timeout_ms = self.opts.timeout_ms, .retries = self.opts.retries, .retry_base_ms = self.opts.retry_base_ms };
        const slot = try makeSlot(self.gpa, self.client, .{ .url = req.url, .body = req.body, .method = method, .content_type = content_type }, dl, userAgentOf(self.opts), self.auth_gen);
        errdefer freeSlot(slot);
        slot.logger = self.logger;
        if (page) try self.snapshotInto(slot);
        try startSlot(slot);
        return slot;
    }

    fn snapshotInto(self: *HttpSource, slot: *Slot) !void {
        const sa = slot.snap.allocator();
        if (self.opts.retry_statuses) |rs| slot.retry_statuses = try sa.dupe(u8, rs);
        for (self.headers) |h| {
            slot.hdrs[slot.nh] = .{ .name = try sa.dupe(u8, h.name), .value = try sa.dupe(u8, h.value) };
            slot.nh += 1;
        }
        if (self.auth) |a| {
            if (try a.ensure(self)) |h| {
                slot.hdrs[slot.nh] = .{ .name = try sa.dupe(u8, h.name), .value = try sa.dupe(u8, h.value) };
                slot.nh += 1;
            }
        }
    }

    /// One request of a slot. A `netconn.transientStatus` code or a listed status other
    /// than 401 is worth another attempt; every status is kept for the consumer, a
    /// transport error is not. An abandoned slot stops retrying, as nobody waits for it.
    fn attempt(slot: *Slot) !objstore.Verdict {
        if (slot.state.load(.acquire) == @intFromEnum(SlotState.abandoned)) return error.Aborted;
        slot.code = 0;
        const res = try objstore.exchange(slot.snap.allocator(), slot.client, .{
            .method = slot.method.wire(),
            .url = slot.url,
            .headers = slot.hdrs[0..slot.nh],
            .payload = slot.req_body,
            .content_type = slot.content_type,
            .user_agent = slot.user_agent,
            .max_body = max_page_bytes,
        });
        slot.code = res.code;
        slot.body = res.body;
        const again = objstore.retriable(res.code) or (res.code != 401 and statusListed(slot.retry_statuses, res.code));
        if (!again) return .done;
        const after: ?u64 = if (res.retry_after_ms) |ms| @min(ms, max_retry_after_ms) else null;
        return .{ .failed = .{ .code = res.code, .err = error.HttpServerBusy, .retry_after_ms = after, .retriable = true } };
    }

    /// Logs a retry the slot is about to make, `http 503 from https://discord.com:
    /// retry 1/3 in 612 ms`, naming the URL's scheme, host and port alone, as a run
    /// that then succeeds shows the line and a path, query or fragment can hold a
    /// token: a request's first at warn, later ones at info. Nothing once the
    /// waiter has let the slot go, nor for a request outside a read, which has no
    /// run's logger and so no level.
    fn noteRetry(ctx: *anyopaque, r: objstore.Retrying) void {
        const slot: *Slot = @ptrCast(@alignCast(ctx));
        slot.log_mu.lock();
        defer slot.log_mu.unlock();
        if (slot.let_go) return;
        const lg = slot.logger orelse return;
        var ub: [512]u8 = undefined;
        const shown = url_text.origin(&ub, slot.url);
        const level: obs.Level = if (r.attempt == 1) .warn else .info;
        const of = r.max_attempts -| 1;
        if (r.code != 0)
            lg.log(level, "http {d} from {s}: retry {d}/{d} in {d} ms", .{ r.code, shown, r.attempt, of, r.wait_ms })
        else
            lg.log(level, "http {s} from {s}: retry {d}/{d} in {d} ms", .{ @errorName(r.err), shown, r.attempt, of, r.wait_ms });
    }

    fn letGo(slot: *Slot) void {
        slot.log_mu.lock();
        defer slot.log_mu.unlock();
        slot.let_go = true;
    }

    /// The retries `retries` and `retry_base_ms` ask for, unbounded in total sleep: the
    /// page deadline bounds them.
    fn workerMain(slot: *Slot) void {
        var prng = objstore.jitterPrng();
        objstore.retry(.{
            .rand = prng.random(),
            .max_attempts = @intCast(@max(slot.retries, 0) + 1),
            .base_ms = @intCast(@max(slot.retry_base_ms, 1)),
            .max_shift = 6,
            .budget_ms = std.math.maxInt(u64),
            .on_retry = .{ .ctx = slot, .f = noteRetry },
        }, slot, attempt) catch |e| {
            if (slot.code == 0) slot.err = e;
        };
        if (slot.state.cmpxchgStrong(
            @intFromEnum(SlotState.running),
            @intFromEnum(SlotState.done),
            .acq_rel,
            .acquire,
        ) != null) {
            freeSlot(slot);
            return;
        }
        // The waiter may already have seen `done` and freed the slot; a futex wake
        // takes only the address, and the std tolerates one gone stale (EFAULT).
        std.Thread.Futex.wake(&slot.state, 1);
    }

    /// Waits under the page deadline, woken as the reply lands and at least every 25 ms
    /// so Ctrl+C interrupts. On timeout or abort the slot is abandoned to its worker and
    /// counted as a zombie.
    fn awaitSlot(self: *HttpSource, slot: *Slot) !void {
        return self.awaitSlotUntil(slot, deadlineAfter(self.opts.timeout_ms));
    }

    fn awaitSlotUntil(self: *HttpSource, slot: *Slot, deadline: i64) !void {
        waitSlot(slot, deadline) catch |e| {
            self.zombies += 1;
            return e;
        };
    }

    /// Waits until `deadline`, woken by the worker as it finishes, and at least every
    /// 25 ms to see Ctrl+C. On timeout or abort the slot is abandoned to its worker,
    /// which frees it and logs nothing more.
    fn waitSlot(slot: *Slot, deadline: i64) !void {
        while (true) {
            if (slot.state.load(.acquire) == @intFromEnum(SlotState.done)) return;
            const now = std.time.milliTimestamp();
            if (driver.aborting() or now >= deadline) {
                letGo(slot);
                if (slot.state.cmpxchgStrong(
                    @intFromEnum(SlotState.running),
                    @intFromEnum(SlotState.abandoned),
                    .acq_rel,
                    .acquire,
                ) == null) {
                    return if (driver.aborting()) error.Aborted else error.ConnectionTimedOut;
                }
                return;
            }
            const nap_ms: u64 = @intCast(@min(deadline - now, 25));
            std.Thread.Futex.timedWait(&slot.state, @intFromEnum(SlotState.running), nap_ms * std.time.ns_per_ms) catch {};
        }
    }

    /// Discards in-flight slots no longer wanted after one short shared grace window,
    /// rather than waiting a full page deadline per slot.
    fn drainSlots(self: *HttpSource) void {
        const grace_ms: i64 = if (self.opts.timeout_ms > 0) @min(self.opts.timeout_ms, 5_000) else 5_000;
        const deadline = std.time.milliTimestamp() +| grace_ms;
        for (self.slots.items) |slot| {
            if (self.awaitSlotUntil(slot, deadline)) |_| freeSlot(slot) else |_| {}
        }
        self.slots.clearRetainingCapacity();
    }

    fn finishEmpty(self: *HttpSource) ?Batch {
        self.issue_done = true;
        self.drainSlots();
        self.done = true;
        return null;
    }

    fn nextPrefetched(self: *HttpSource, arena: std.mem.Allocator) !?Batch {
        if (self.done) return null;
        if (driver.aborting()) {
            self.drainSlots();
            return error.Aborted;
        }
        while (!self.issue_done and self.slots.items.len < @as(usize, @intCast(self.opts.prefetch)))
            try self.issueSlot();
        if (self.slots.items.len == 0) {
            self.done = true;
            return null;
        }
        return self.consumeBody(arena, try self.settle(arena, self.slots.orderedRemove(0), false));
    }

    fn consumeBody(self: *HttpSource, arena: std.mem.Allocator, body: []const u8) !?Batch {
        const trimmed = std.mem.trim(u8, body, " \t\r\n");
        if (trimmed.len == 0 or std.mem.eql(u8, trimmed, "null")) return self.finishEmpty();
        try jt.validate(arena, trimmed);
        const items = try itemsOf(arena, trimmed, self.opts.items);
        if (items.len == 0) return self.finishEmpty();
        self.noteProgress(items.len);
        const batch = try fjson.batchOf(arena, self.schema, items, self.take, self.rows_done - items.len);
        if (self.opts.stop_short and items.len < self.opts.page_size) {
            self.issue_done = true;
            self.drainSlots();
            self.done = true;
        }
        return batch;
    }

    fn raiseStatus(self: *HttpSource, code: u16, url: []const u8, body: []const u8) anyerror {
        var ub: [512]u8 = undefined;
        const shown = redactUrl(&ub, url);
        obs.logOr(self.logger, .warn, "http {d} from {s}: {f}", .{ code, shown, std.zig.fmtString(body[0..@min(body.len, 300)]) });
        const e = if (code == 401)
            error.HttpUnauthorized
        else if (statusListed(self.opts.retry_statuses, code))
            error.HttpServerBusy
        else
            statusError(code);
        var buf: [400]u8 = undefined;
        return eval.explain(e, std.fmt.bufPrint(&buf, "http {d} from {s}", .{ code, shown }) catch shown);
    }

    fn listedFallback(self: *HttpSource, code: u16, e: anyerror) anyerror {
        return if (statusListed(self.opts.retry_statuses, code)) error.HttpServerBusy else e;
    }

    pub fn next(self: *HttpSource, arena: std.mem.Allocator) !?Batch {
        if (self.first) |b| {
            self.first = null;
            return b;
        }
        if (self.prefetchOn()) return self.nextPrefetched(arena);
        if (self.done) return null;
        const req = try self.pageReq(arena);
        const page = try self.fetchParsed(arena, req);
        try self.advance(arena, page.root, page.items.len);
        if (page.items.len == 0) return null;
        self.noteProgress(page.items.len);
        return try fjson.batchOf(arena, self.schema, page.items, self.take, self.rows_done - page.items.len);
    }

    /// Frees the client unless a request was abandoned to its worker, which may still
    /// use it. Requests abandoned to an abort are the run's `aborted`, not a warning;
    /// those that timed out are one.
    pub fn close(self: *HttpSource) void {
        self.drainSlots();
        self.slots.deinit();
        if (self.zombies == 0) {
            self.client.deinit();
            self.gpa.destroy(self.client);
        } else if (!driver.aborting()) {
            obs.logOr(self.logger, .warn, "http: {d} timed-out request(s) abandoned; client leaked intentionally", .{self.zombies});
        }
    }

    pub fn source(self: *HttpSource) driver.Source {
        return .{ .ptr = self, .vtable = &source_vtable };
    }
};

pub const user_agent = "basalt/" ++ @import("build_options").version;

pub fn userAgentOf(opts: Options) []const u8 {
    for (opts.headers) |h| if (std.ascii.eqlIgnoreCase(headerName(h), "user-agent")) return headerValue(h);
    return user_agent;
}

fn buildHeaders(arena: std.mem.Allocator, opts: Options) ![]const std.http.Header {
    var hdrs = std.array_list.Managed(std.http.Header).init(arena);
    if (opts.bearer orelse try envOpt(arena, opts.bearer_env)) |tok| {
        try hdrs.append(.{ .name = "Authorization", .value = try msgfmt.allocPrint(arena, "Bearer {s}", .{tok}) });
    } else if (opts.auth orelse try envOpt(arena, opts.auth_env)) |val| {
        try hdrs.append(.{ .name = "Authorization", .value = try arena.dupe(u8, val) });
    } else if (opts.user_env != null and opts.pass_env != null) {
        const user = (try envOpt(arena, opts.user_env)) orelse return error.MissingAuthEnv;
        const pass = (try envOpt(arena, opts.pass_env)) orelse return error.MissingAuthEnv;
        const raw = try msgfmt.allocPrint(arena, "{s}:{s}", .{ user, pass });
        const enc = std.base64.standard.Encoder;
        const b64 = try arena.alloc(u8, enc.calcSize(raw.len));
        _ = enc.encode(b64, raw);
        try hdrs.append(.{ .name = "Authorization", .value = try msgfmt.allocPrint(arena, "Basic {s}", .{b64}) });
    }
    var accept = false;
    for (opts.headers) |h| {
        if (std.mem.indexOfScalar(u8, h, ':') == null) return error.BadHeaderHint;
        const name = headerName(h);
        if (std.ascii.eqlIgnoreCase(name, "user-agent")) continue;
        if (std.ascii.eqlIgnoreCase(name, "accept")) accept = true;
        try hdrs.append(.{ .name = name, .value = headerValue(h) });
    }
    if (!accept) try hdrs.append(.{ .name = "Accept", .value = "application/json" });
    return hdrs.toOwnedSlice();
}

fn envOpt(arena: std.mem.Allocator, name_opt: ?[]const u8) !?[]const u8 {
    const name = name_opt orelse return null;
    return std.process.getEnvVarOwned(arena, name) catch return error.MissingAuthEnv;
}

/// A validated page's rows: the array (or one object) at `items_path`, or the page
/// itself, each a row's text.
fn itemsOf(arena: std.mem.Allocator, doc: []const u8, items_path: ?[]const u8) ![]const []const u8 {
    if (items_path) |p| {
        const v = (try fjson.field(arena, doc, p)) orelse return error.ItemsFieldMissing;
        return (try fjson.rowsOf(arena, v, null)) orelse error.ItemsFieldNotArray;
    }
    return (try fjson.rowsOf(arena, doc, null)) orelse error.ExpectedJsonArrayOrObject;
}

/// `base`, a form body, with `key=val` appended, `val` percent-encoded as a query
/// string's: a cursor token may hold `&`, `+` or spaces.
fn appendParam(arena: std.mem.Allocator, base: []const u8, key: []const u8, val: []const u8) ![]const u8 {
    var buf = std.array_list.Managed(u8).init(arena);
    try buf.appendSlice(base);
    if (base.len > 0) try buf.append('&');
    try buf.appendSlice(key);
    try buf.append('=');
    try formEncode(&buf, val);
    return buf.toOwnedSlice();
}

/// `base` (none, or the read's `body`) with `key` set to `v` as its `body_type` says:
/// a JSON object's member, nested along a dotted key and keeping the kind of one
/// already there (`jt.setPath`), or a form's `&key=value`.
fn bodyWith(arena: std.mem.Allocator, opts: Options, base: ?[]const u8, key: []const u8, v: jt.SetValue) ![]const u8 {
    switch (opts.body_type) {
        .json => return (try jt.setPath(arena, base orelse "{}", key, v)) orelse
            eval.explain(error.JsonBodyNotObject, "a JSON `body` that pages takes its page values as keys, so it must be one JSON object, and each dotted step of the key an object in it"),
        .form => {
            var buf: [32]u8 = undefined;
            const text = switch (v) {
                .int => |n| try std.fmt.bufPrint(&buf, "{d}", .{n}),
                .text => |t| t,
            };
            return appendParam(arena, base orelse "", key, text);
        },
    }
}

/// `base` with `key=val` appended, `val` percent-encoded: a cursor token may hold
/// `&`, `+` or spaces.
fn withParam(arena: std.mem.Allocator, base: []const u8, key: []const u8, val: []const u8) ![]const u8 {
    var buf = std.array_list.Managed(u8).init(arena);
    try buf.appendSlice(base);
    try buf.append(if (std.mem.indexOfScalar(u8, base, '?') != null) '&' else '?');
    try buf.appendSlice(key);
    try buf.append('=');
    try formEncode(&buf, val);
    return buf.toOwnedSlice();
}

/// Maps a non-200 status to a named error, distinct per fix: a `netconn.transientStatus`
/// code is worth a control-plane retry (exit 75), 401 is an expired token, 400 a
/// rejected request.
pub fn statusError(code: u16) anyerror {
    if (objstore.retriable(code)) return error.HttpServerBusy;
    return switch (code) {
        400 => error.HttpBadRequest,
        401 => error.HttpUnauthorized,
        403 => error.HttpForbidden,
        404 => error.HttpNotFound,
        else => error.HttpRequestFailed,
    };
}

fn statusListed(list_opt: ?[]const u8, code: u16) bool {
    const list = list_opt orelse return false;
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |part| {
        const t = std.mem.trim(u8, part, " ");
        const n = std.fmt.parseInt(u16, t, 10) catch continue;
        if (n == code) return true;
    }
    return false;
}

fn mapTransport(e: anyerror) anyerror {
    return if (objstore.transient(e)) error.HttpTransportFailed else e;
}

const source_vtable = driver.Source.VTable{ .schema = srcSchema, .next = srcNext, .close = srcClose };
fn srcSchema(ptr: *anyopaque) types.Schema {
    const self: *HttpSource = @ptrCast(@alignCast(ptr));
    return self.schema.*;
}
fn srcNext(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
    const self: *HttpSource = @ptrCast(@alignCast(ptr));
    return self.next(arena);
}
fn srcClose(ptr: *anyopaque) void {
    const self: *HttpSource = @ptrCast(@alignCast(ptr));
    self.close();
}

test "optsFromHints maps hint keys" {
    const hints = [_]ast.Hint{
        .{ .key = "bearer", .value = .{ .str = "tok" }, .pos = .{ .line = 1, .col = 1 } },
        .{ .key = "items", .value = .{ .str = "data" }, .pos = .{ .line = 1, .col = 1 } },
        .{ .key = "paginate", .value = .{ .ident = "cursor" }, .pos = .{ .line = 1, .col = 1 } },
        .{ .key = "cursor_field", .value = .{ .str = "meta.next" }, .pos = .{ .line = 1, .col = 1 } },
        .{ .key = "max_pages", .value = .{ .int = 5 }, .pos = .{ .line = 1, .col = 1 } },
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const o = try optsFromHints(ar.allocator(), &hints);
    try std.testing.expectEqualStrings("tok", o.bearer.?);
    try std.testing.expectEqualStrings("data", o.items.?);
    try std.testing.expectEqual(Mode.cursor, o.paginate);
    try std.testing.expectEqualStrings("meta.next", o.cursor_field);
    try std.testing.expectEqual(@as(i64, 5), o.max_pages);
}

test "optsFromHints reads a method, paging mode and body type in any case, a flag as true or false, and a quoted number" {
    const at: ast.Pos = .{ .line = 1, .col = 1 };
    const hints = [_]ast.Hint{
        .{ .key = "method", .value = .{ .str = "PUT" }, .pos = at },
        .{ .key = "paginate", .value = .{ .ident = "Page" }, .pos = at },
        .{ .key = "body_type", .value = .{ .str = "JSON" }, .pos = at },
        .{ .key = "stop_short", .value = .flag, .pos = at },
        .{ .key = "stop_short", .value = .{ .ident = "false" }, .pos = at },
        .{ .key = "page_size", .value = .{ .str = "50" }, .pos = at },
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const o = try optsFromHints(ar.allocator(), &hints);
    try std.testing.expectEqual(Method.put, o.method);
    try std.testing.expectEqual(Mode.page, o.paginate);
    try std.testing.expectEqual(BodyType.json, o.body_type);
    try std.testing.expect(!o.stop_short);
    try std.testing.expectEqual(@as(i64, 50), o.page_size);
}

test "optionProblem: values a read can use pass, a loop's holes wait for the run, and a body needs a method that sends one" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const at: ast.Pos = .{ .line = 2, .col = 3 };
    const H = ast.Hint;
    const fine = [_]H{
        .{ .key = "method", .value = .{ .str = "Patch" }, .pos = at },
        .{ .key = "body", .value = .{ .str = "{}" }, .pos = at },
        .{ .key = "body_type", .value = .{ .ident = "json" }, .pos = at },
        .{ .key = "paginate", .value = .{ .ident = "OFFSET" }, .pos = at },
        .{ .key = "stop_short", .value = .{ .str = "true" }, .pos = at },
        .{ .key = "page_size", .value = .{ .str = "${n}" }, .pos = at },
        .{ .key = "header", .value = .{ .str = "X-Api-Key: ${k}" }, .pos = at },
        .{ .key = "retry_statuses", .value = .{ .str = "404, 501" }, .pos = at },
        .{ .key = "start_page", .value = .{ .int = 0 }, .pos = at },
        .{ .key = "query:limit", .value = .{ .str = "x" }, .pos = at },
    };
    try std.testing.expect((try optionProblem(a, &fine, true, true)) == null);
    const unfilled = (try optionProblem(a, &fine, false, true)).?;
    try std.testing.expect(std.mem.indexOf(u8, unfilled.msg, "`page_size` takes a whole number") != null);

    const conn_then_read = [_]H{
        .{ .key = "method", .value = .{ .ident = "post" }, .pos = at },
        .{ .key = "body", .value = .{ .str = "a=1" }, .pos = .{ .line = 5, .col = 1 } },
    };
    try std.testing.expect((try optionProblem(a, &conn_then_read, false, true)) == null);
    const body_alone = [_]H{.{ .key = "body", .value = .{ .str = "a=${x}" }, .pos = at }};
    try std.testing.expect((try optionProblem(a, &body_alone, true, false)) == null);
    const got = (try optionProblem(a, &body_alone, true, true)).?;
    try std.testing.expect(std.mem.indexOf(u8, got.msg, "not the default GET") != null);
    try std.testing.expectEqual(at, got.pos);

    const later_wins = [_]H{
        .{ .key = "method", .value = .{ .ident = "post" }, .pos = at },
        .{ .key = "body", .value = .{ .str = "a=1" }, .pos = at },
        .{ .key = "method", .value = .{ .ident = "get" }, .pos = .{ .line = 9, .col = 9 } },
    };
    const late = (try optionProblem(a, &later_wins, false, true)).?;
    try std.testing.expectEqual(@as(u32, 9), late.pos.line);
}

const TestServer = struct {
    listener: std.net.Server,
    responses: []const []const u8,
    statuses: ?[]const []const u8 = null,
    route_div: ?i64 = null,
    expected: ?usize = null,
    captured: [8][2048]u8 = undefined,
    captured_len: [8]usize = .{0} ** 8,
    requests: std.atomic.Value(usize) = .init(0),
    stop: std.atomic.Value(bool) = .init(false),

    fn start(responses: []const []const u8) !*TestServer {
        const self = try std.testing.allocator.create(TestServer);
        self.* = .{ .listener = try http_fake.listen(128), .responses = responses };
        return self;
    }
    fn port(self: *TestServer) u16 {
        return self.listener.listen_address.getPort();
    }
    fn run(self: *TestServer) void {
        self.serve() catch {};
    }
    /// Stops the server thread even when the client made fewer requests than it
    /// expected, so a regression fails the test instead of hanging it in `accept`.
    fn finish(self: *TestServer, th: std.Thread) void {
        self.stop.store(true, .seq_cst);
        http_fake.wake(&self.listener);
        th.join();
    }
    fn serve(self: *TestServer) !void {
        const total = self.expected orelse self.responses.len;
        var i: usize = 0;
        while (i < total) : (i += 1) {
            const conn = try self.listener.accept();
            defer conn.stream.close();
            if (self.stop.load(.seq_cst)) return;
            var req_buf: [2048]u8 = undefined;
            const req_len = try readRequest(conn.stream, &req_buf);
            _ = self.requests.fetchAdd(1, .seq_cst);
            if (i < self.captured.len) {
                @memcpy(self.captured[i][0..req_len], req_buf[0..req_len]);
                self.captured_len[i] = req_len;
            }
            var body: []const u8 = undefined;
            var status: []const u8 = "200 OK";
            if (self.route_div) |div| {
                var skip: i64 = 0;
                if (std.mem.indexOf(u8, req_buf[0..req_len], "$skip=")) |at| {
                    var j = at + "$skip=".len;
                    while (j < req_len and req_buf[j] >= '0' and req_buf[j] <= '9') : (j += 1)
                        skip = skip * 10 + (req_buf[j] - '0');
                }
                const idx: usize = @intCast(@divTrunc(skip, div));
                body = if (idx < self.responses.len) self.responses[idx] else "[]";
            } else {
                body = self.responses[i];
                if (self.statuses) |st| status = st[i];
            }
            var wb: [256]u8 = undefined;
            const head = try std.fmt.bufPrint(&wb, "HTTP/1.1 {s}\r\ncontent-type: application/json\r\ncontent-length: {d}\r\nconnection: close\r\n\r\n", .{ status, body.len });
            try conn.stream.writeAll(head);
            try conn.stream.writeAll(body);
        }
    }
    fn deinit(self: *TestServer) void {
        self.listener.deinit();
        std.testing.allocator.destroy(self);
    }
};

/// One whole request: the headers, then as many body bytes as `Content-Length` says,
/// however the client's writes were split.
fn readRequest(stream: std.net.Stream, buf: []u8) !usize {
    var n: usize = 0;
    while (n < buf.len) {
        const got = try stream.read(buf[n..]);
        if (got == 0) break;
        n += got;
        const end = std.mem.indexOf(u8, buf[0..n], "\r\n\r\n") orelse continue;
        if (n >= end + 4 + http_fake.contentLength(buf[0..end])) break;
    }
    return n;
}

fn drain(src: *HttpSource, arena: std.mem.Allocator) !usize {
    var total: usize = 0;
    while (try src.next(arena)) |b| total += b.len;
    return total;
}

test "http source: bare array, single fetch, bearer header sent" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\[{"id":1,"name":"alice"},{"id":2,"name":"bob"}]
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .bearer = "sek" });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), s.schema.fields.len);
    try std.testing.expectEqual(types.TypeKind.int, s.schema.fields[0].ty.kind);
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[0][0..srv.captured_len[0]], "Authorization: Bearer sek") != null);
}

test "http source: page pagination stops on empty page" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"data":[{"id":1},{"id":2}]}
        ,
        \\{"data":[{"id":3}]}
        ,
        \\{"data":[]}
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .items = "data", .paginate = .page });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[0][0..srv.captured_len[0]], "GET /items?page=1") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[1][0..srv.captured_len[1]], "GET /items?page=2") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[2][0..srv.captured_len[2]], "GET /items?page=3") != null);
}

test "http source: offset pagination advances $skip by page_size, raw auth sent" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"value":[{"RecId":"a"},{"RecId":"b"}]}
        ,
        \\{"value":[{"RecId":"c"}]}
        ,
        \\{"value":[]}
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/api/odata/businessobject/incidents", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .auth = "session-tok-xyz",
        .items = "value",
        .paginate = .offset,
        .page_param = "$skip",
        .size_param = "$top",
        .page_size = 2,
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[0][0..srv.captured_len[0]], "$skip=0") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[0][0..srv.captured_len[0]], "$top=2") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[1][0..srv.captured_len[1]], "$skip=2") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[2][0..srv.captured_len[2]], "$skip=4") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[0][0..srv.captured_len[0]], "Authorization: session-tok-xyz") != null);
}

test "http source: 204 past the end of the dataset ends the stream cleanly" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"value":[{"RecId":"a"},{"RecId":"b"}]}
        ,
        "",
    });
    srv.statuses = &.{ "200 OK", "204 No Content" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .items = "value",
        .paginate = .offset,
        .page_param = "$skip",
        .size_param = "$top",
        .page_size = 100,
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));
}

test "connFromKvs maps attrs, collects body_*, rejects unknown keys" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var errmsg: []const u8 = "";

    const cc = try connFromKvs(a, &.{
        .{ .key = "base_url", .value = "https://x" },
        .{ .key = "auth", .value = "login_json" },
        .{ .key = "login_path", .value = "/login" },
        .{ .key = "body_tenant", .value = "t" },
        .{ .key = "body_username", .value = "u" },
    }, &errmsg);
    try std.testing.expectEqual(AuthKind.login_json, cc.auth);
    try std.testing.expectEqualStrings("/login", cc.login_url);
    try std.testing.expectEqual(@as(usize, 2), cc.body.len);
    try std.testing.expectEqualStrings("tenant", cc.body[0].key);

    try std.testing.expectError(error.BadHttpConn, connFromKvs(a, &.{
        .{ .key = "base_url", .value = "https://x" },
        .{ .key = "baseurl_typo", .value = "y" },
    }, &errmsg));
    try std.testing.expect(std.mem.indexOf(u8, errmsg, "baseurl_typo") != null);
}

test "http connection: login_json posts body, token rides later requests" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        "\"tok-abc\"",
        \\[{"id":1},{"id":2}]
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const base = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}", .{srv.port()});
    const s = try HttpSource.openConn(a, std.testing.allocator, .{
        .base_url = base,
        .auth = .login_json,
        .login_url = "/api/login",
        .body = &.{ .{ .key = "tenant", .value = "t1" }, .{ .key = "username", .value = "u1" } },
    }, "/items", .{});
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));

    const login_req = srv.captured[0][0..srv.captured_len[0]];
    try std.testing.expect(std.mem.indexOf(u8, login_req, "POST /api/login") != null);
    try std.testing.expect(std.mem.indexOf(u8, login_req, "\"tenant\":\"t1\"") != null);
    const data_req = srv.captured[1][0..srv.captured_len[1]];
    try std.testing.expect(std.mem.indexOf(u8, data_req, "GET /items") != null);
    try std.testing.expect(std.mem.indexOf(u8, data_req, "Authorization: tok-abc") != null);
}

test "http connection: 401 mid-run triggers re-login and the page retries" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        "\"tok-A\"",
        "expired",
        "\"tok-B\"",
        \\[{"id":7}]
    });
    srv.statuses = &.{ "200 OK", "401 Unauthorized", "200 OK", "200 OK" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const base = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}", .{srv.port()});
    const s = try HttpSource.openConn(a, std.testing.allocator, .{
        .base_url = base,
        .auth = .login_json,
        .login_url = "/login",
    }, "/items", .{});
    defer s.close();
    try std.testing.expectEqual(@as(usize, 1), try drain(s, a));
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[3][0..srv.captured_len[3]], "Authorization: tok-B") != null);
}

test "http connection: oauth2 client credentials form post -> Bearer" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"access_token":"xyz","expires_in":3600}
        ,
        \\[{"id":1}]
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const base = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}", .{srv.port()});
    const s = try HttpSource.openConn(a, std.testing.allocator, .{
        .base_url = base,
        .auth = .oauth2,
        .login_url = "/oauth/token",
        .user = "cid",
        .password = "sec ret",
    }, "/items", .{});
    defer s.close();
    try std.testing.expectEqual(@as(usize, 1), try drain(s, a));

    const tok_req = srv.captured[0][0..srv.captured_len[0]];
    try std.testing.expect(std.mem.indexOf(u8, tok_req, "grant_type=client_credentials") != null);
    try std.testing.expect(std.mem.indexOf(u8, tok_req, "client_id=cid") != null);
    try std.testing.expect(std.mem.indexOf(u8, tok_req, "client_secret=sec%20ret") != null);
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[1][0..srv.captured_len[1]], "Authorization: Bearer xyz") != null);
}

test "http source: prefetch fetches the pages ahead and stops on empty" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\[{"id":1},{"id":2}]
        ,
        \\[{"id":3}]
        ,
        "[]",
    });
    srv.route_div = 2;
    srv.expected = 5;
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    var joined = false;
    defer if (!joined) srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .paginate = .offset,
        .page_param = "$skip",
        .size_param = "$top",
        .page_size = 2,
        .prefetch = 3,
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
    srv.finish(th);
    joined = true;
    var seen2 = false;
    var seen4 = false;
    for (0..srv.captured.len) |i| {
        const req = srv.captured[i][0..srv.captured_len[i]];
        if (std.mem.indexOf(u8, req, "$skip=2&") != null) seen2 = true;
        if (std.mem.indexOf(u8, req, "$skip=4&") != null) seen4 = true;
    }
    try std.testing.expect(seen2 and seen4);
}

test "http source: stop_short ends after a short page (no trailing empty fetch)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\[{"id":1},{"id":2}]
        ,
        \\[{"id":3}]
        ,
        "[]",
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .paginate = .offset,
        .page_param = "$skip",
        .size_param = "$top",
        .page_size = 2,
        .stop_short = true,
        .timeout_ms = 2000,
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
    try std.testing.expectEqual(@as(usize, 2), srv.requests.load(.seq_cst));
}

test "abort flag stops pagination between page requests" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\[{"id":1}]
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .paginate = .page, .sample = 1 });
    defer s.close();
    _ = (try s.next(a)).?;

    driver.requestAbort();
    defer driver.resetAbort();
    try std.testing.expectError(error.Aborted, s.next(a));
}

test "http source: POST form body carries pagination, content-type set" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"totalCount":2,"itens":[{"id":1}]}
        ,
        \\{"totalCount":2,"itens":[{"id":2}]}
        ,
        \\{"totalCount":2,"itens":[]}
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .method = .post,
        .body = "user=u&token=t&pag=ponto&cmd=get",
        .items = "itens",
        .paginate = .page,
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));

    const r1 = srv.captured[0][0..srv.captured_len[0]];
    try std.testing.expect(std.mem.indexOf(u8, r1, "POST /rest") != null);
    try std.testing.expect(std.mem.indexOf(u8, r1, "content-type: application/x-www-form-urlencoded") != null);
    try std.testing.expect(std.mem.indexOf(u8, r1, "user=u&token=t&pag=ponto&cmd=get&page=1") != null);
    const r2 = srv.captured[1][0..srv.captured_len[1]];
    try std.testing.expect(std.mem.indexOf(u8, r2, "&page=2") != null);
    try std.testing.expect(std.mem.indexOf(u8, r1, "/rest?") == null);
}

test "http source: a PUT, PATCH or DELETE goes out under its own method, a body only on the first two" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]Method{ .put, .patch, .delete }) |m| {
        const srv = try TestServer.start(&.{
            "[{\"id\":1}]",
        });
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
        const s = try HttpSource.open(a, std.testing.allocator, url, .{
            .method = m,
            .body = if (m.hasBody()) "a=1" else null,
        });
        defer s.close();
        try std.testing.expectEqual(@as(usize, 1), try drain(s, a));
        const r = srv.captured[0][0..srv.captured_len[0]];
        const line = try msgfmt.allocPrint(a, "{s} /rest", .{@tagName(m.wire())});
        try std.testing.expect(std.mem.startsWith(u8, r, line));
        try std.testing.expectEqual(m.hasBody(), std.mem.indexOf(u8, r, "a=1") != null);
    }
}

/// The text of request `i` the server captured, from its request line on.
fn capturedReq(srv: *TestServer, i: usize) []const u8 {
    return srv.captured[i][0..srv.captured_len[i]];
}

test "http source: a JSON body pages by its own keys, a string page staying a string and a dotted one nested" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { body: ?[]const u8, page_param: []const u8, size_param: ?[]const u8, first: []const u8, second: []const u8 };
    const cases = [_]Case{
        .{ .body = "{\"q\":\"x\",\"page\":\"1\"}", .page_param = "page", .size_param = null, .first = "{\"q\":\"x\",\"page\":\"1\"}", .second = "{\"q\":\"x\",\"page\":\"2\"}" },
        .{ .body = null, .page_param = "paging.page", .size_param = "paging.size", .first = "{\"paging\":{\"page\":1,\"size\":2}}", .second = "{\"paging\":{\"page\":2,\"size\":2}}" },
    };
    for (cases) |c| {
        const srv = try TestServer.start(&.{ "[{\"id\":1},{\"id\":2}]", "[{\"id\":3}]", "[]" });
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/search", .{srv.port()});
        const s = try HttpSource.open(a, std.testing.allocator, url, .{
            .method = .post,
            .body = c.body,
            .body_type = .json,
            .paginate = .page,
            .page_param = c.page_param,
            .size_param = c.size_param,
            .page_size = 2,
            .prefetch = 1,
        });
        defer s.close();
        try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
        const r1 = capturedReq(srv, 0);
        try std.testing.expect(std.mem.indexOf(u8, r1, "content-type: application/json") != null);
        try std.testing.expect(std.mem.endsWith(u8, r1, c.first));
        try std.testing.expect(std.mem.endsWith(u8, capturedReq(srv, 1), c.second));
        try std.testing.expect(std.mem.indexOf(u8, r1, "/search?") == null);
    }
}

test "http source: on a POST a cursor goes in the body, URL-encoded in a form, and `paging_in = query` keeps pages in the URL" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    {
        const srv = try TestServer.start(&.{ "{\"next\":\"a b&c\",\"rows\":[{\"id\":1}]}", "{\"next\":\"\",\"rows\":[{\"id\":2}]}" });
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
        const s = try HttpSource.open(a, std.testing.allocator, url, .{ .method = .post, .body = "cmd=get", .items = "rows", .paginate = .cursor });
        defer s.close();
        try std.testing.expectEqual(@as(usize, 2), try drain(s, a));
        try std.testing.expect(std.mem.endsWith(u8, capturedReq(srv, 0), "\r\n\r\ncmd=get"));
        const r2 = capturedReq(srv, 1);
        try std.testing.expect(std.mem.startsWith(u8, r2, "POST /rest HTTP"));
        try std.testing.expect(std.mem.endsWith(u8, r2, "cmd=get&cursor=a%20b%26c"));
    }
    {
        const srv = try TestServer.start(&.{ "[{\"id\":1}]", "[]" });
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
        const s = try HttpSource.open(a, std.testing.allocator, url, .{ .method = .post, .body = "{\"q\":1}", .body_type = .json, .paginate = .page, .paging_in = .query, .prefetch = 1 });
        defer s.close();
        try std.testing.expectEqual(@as(usize, 1), try drain(s, a));
        const r1 = capturedReq(srv, 0);
        try std.testing.expect(std.mem.startsWith(u8, r1, "POST /rest?page=1 HTTP"));
        try std.testing.expect(std.mem.endsWith(u8, r1, "{\"q\":1}"));
    }
}

test "http source: total_field bounds the page count exactly" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"totalCount":2,"itens":[{"id":1},{"id":2}]}
        ,
        \\{"totalCount":2,"itens":[{"id":3}]}
        ,
        \\{"totalCount":2,"itens":[]}
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .method = .post,
        .body = "cmd=get",
        .items = "itens",
        .paginate = .page,
        .total_field = "totalCount",
        .timeout_ms = 2000,
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
    try std.testing.expectEqual(@as(usize, 2), srv.requests.load(.seq_cst));
}

test "http source: a total of pages or of rows, bare or quoted, ends the read on its last page; a total that is no count fails it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { pages: []const []const u8, rows_total: bool, rows: usize, requests: usize };
    const cases = [_]Case{
        .{ .pages = &.{ "{\"n\":\"2\",\"r\":[{\"id\":1}]}", "{\"n\":\"2\",\"r\":[{\"id\":2}]}", "{\"n\":\"2\",\"r\":[{\"id\":9}]}" }, .rows_total = false, .rows = 2, .requests = 2 },
        .{ .pages = &.{ "{\"n\":5,\"r\":[{\"id\":1},{\"id\":2}]}", "{\"n\":5,\"r\":[{\"id\":3},{\"id\":4}]}", "{\"n\":5,\"r\":[{\"id\":5}]}", "{\"n\":5,\"r\":[{\"id\":9}]}" }, .rows_total = true, .rows = 5, .requests = 3 },
        .{ .pages = &.{ "{\"n\":\" 4 \",\"r\":[{\"id\":1},{\"id\":2}]}", "{\"n\":4,\"r\":[{\"id\":3},{\"id\":4}]}", "{\"n\":4,\"r\":[{\"id\":9}]}" }, .rows_total = true, .rows = 4, .requests = 2 },
    };
    for (cases) |c| {
        const srv = try TestServer.start(c.pages);
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
        const s = try HttpSource.open(a, std.testing.allocator, url, .{
            .items = "r",
            .paginate = .page,
            .page_size = 100,
            .total_field = if (c.rows_total) null else "n",
            .total_rows_field = if (c.rows_total) "n" else null,
            .timeout_ms = 2000,
        });
        defer s.close();
        try std.testing.expectEqual(c.rows, try drain(s, a));
        try std.testing.expectEqual(c.requests, srv.requests.load(.seq_cst));
    }
    {
        const srv = try TestServer.start(&.{"{\"n\":\"many\",\"r\":[{\"id\":1}]}"});
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
        try std.testing.expectError(error.HttpTotalNotCount, HttpSource.open(a, std.testing.allocator, url, .{ .items = "r", .paginate = .page, .total_field = "n" }));
    }
}

test "http source: every `header` is sent, a later one replacing an earlier of its name, a given Accept or User-Agent replacing basalt's" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const at: ast.Pos = .{ .line = 1, .col = 1 };
    const hints = [_]ast.Hint{
        .{ .key = "header", .value = .{ .str = "X-One: 1" }, .pos = at },
        .{ .key = "header", .value = .{ .str = "X-Two: 2" }, .pos = at },
        .{ .key = "header", .value = .{ .str = "x-one: 3" }, .pos = at },
        .{ .key = "header", .value = .{ .str = "Accept: application/vnd.api+json" }, .pos = at },
        .{ .key = "header", .value = .{ .str = "User-Agent: probe/1" }, .pos = at },
    };
    const srv = try TestServer.start(&.{"[{\"id\":1}]"});
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);
    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, try optsFromHints(a, &hints));
    defer s.close();
    try std.testing.expectEqual(@as(usize, 1), try drain(s, a));
    const r = capturedReq(srv, 0);
    try std.testing.expect(std.mem.indexOf(u8, r, "x-one: 3\r\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "X-One: 1") == null);
    try std.testing.expect(std.mem.indexOf(u8, r, "X-Two: 2\r\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "Accept: application/vnd.api+json\r\n") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "application/json") == null);
    try std.testing.expect(std.ascii.indexOfIgnoreCase(r, "user-agent: probe/1") != null);
    try std.testing.expect(std.mem.indexOf(u8, r, "basalt/") == null);
}

test "http source: transient 503 retries in place and succeeds" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        "overloaded",
        "overloaded",
        \\[{"id":1},{"id":2}]
    });
    srv.statuses = &.{ "503 Service Unavailable", "503 Service Unavailable", "200 OK" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const lf = try tmp.dir.createFile("log", .{ .read = true });
    defer lf.close();
    var lg = obs.Logger{ .file = lf, .json = false, .min = .info, .run_id = 1 };

    const url = try msgfmt.allocPrint(a, "http://user:secret@127.0.0.1:{d}/api/webhooks/wh1d/hookT0ken?token=abc#access_token=fragT0ken", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .retries = 2, .retry_base_ms = 10, .logger = &lg });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));

    try lf.seekTo(0);
    var lb: [1024]u8 = undefined;
    const logged = lb[0..try lf.readAll(&lb)];
    for ([_][]const u8{ "user", "secret", "/api", "webhooks", "wh1d", "hookT0ken", "token", "abc", "#", "access_token", "fragT0ken" }) |leak|
        try std.testing.expect(std.mem.indexOf(u8, logged, leak) == null);
    var lines = std.mem.splitScalar(u8, logged, '\n');
    for ([_]struct { level: []const u8, n: usize, lo: u64 }{ .{ .level = "warn", .n = 1, .lo = 10 }, .{ .level = "info", .n = 2, .lo = 20 } }) |w| {
        const line = lines.next().?;
        const want = try msgfmt.allocPrint(a, "{s}: http 503 from http://127.0.0.1:{d}: retry {d}/2 in ", .{ w.level, srv.port(), w.n });
        try std.testing.expect(std.mem.startsWith(u8, line, want));
        try std.testing.expect(std.mem.endsWith(u8, line, " ms"));
        const ms = try std.fmt.parseInt(u64, line[want.len .. line.len - 3], 10);
        try std.testing.expect(ms >= w.lo and ms <= w.lo + w.lo / 2);
    }
}

test "retry_statuses treats a lying 404 as transient and retries through it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        "{\"success\":false,\"error_html\":\"Erro ao conectar no banco de dados.\"}",
        \\[{"id":1}]
    });
    srv.statuses = &.{ "404 Not Found", "200 OK" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/rest", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{
        .retries = 2,
        .retry_base_ms = 10,
        .retry_statuses = "404",
    });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 1), try drain(s, a));
}

test "statusListed parses comma lists with spaces" {
    try std.testing.expect(statusListed("404,408, 410", 404));
    try std.testing.expect(statusListed("404,408, 410", 408));
    try std.testing.expect(statusListed("404,408, 410", 410));
    try std.testing.expect(!statusListed("404,408, 410", 500));
    try std.testing.expect(!statusListed(null, 404));
    try std.testing.expect(!statusListed("garbage,abc", 404));
}

test "a black-holed page request times out instead of hanging the run" {
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var listener = try http_fake.listen(128);
    defer listener.deinit();
    http_fake.hang_released.store(false, .seq_cst);
    const one_page = [_][]const u8{http_fake.FakeServer.reply("200 OK", "", "[{\"id\":1}]")};
    const th = try std.Thread.spawn(.{}, http_fake.serveThenHang, .{ &listener, @as([]const []const u8, &one_page) });
    defer th.join();
    defer http_fake.hang_released.store(true, .seq_cst);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{listener.listen_address.getPort()});
    const s = try HttpSource.open(a, std.heap.page_allocator, url, .{
        .paginate = .page,
        .prefetch = 2,
        .retries = 0,
        .timeout_ms = 400,
        .sample = 1,
    });
    defer s.close();
    _ = (try s.next(a)).?;
    const started = std.time.milliTimestamp();
    try std.testing.expectError(error.ConnectionTimedOut, s.next(a));
    const waited = std.time.milliTimestamp() - started;
    try std.testing.expect(waited >= 350 and waited < 5_000);
}

test "a page replayed after a re-login times out like any page" {
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var listener = try http_fake.listen(128);
    defer listener.deinit();
    http_fake.hang_released.store(false, .seq_cst);
    const replies = [_][]const u8{
        "HTTP/1.1 200 OK\r\ncontent-length: 7\r\nconnection: close\r\n\r\n\"tok-A\"",
        "HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        "HTTP/1.1 200 OK\r\ncontent-length: 7\r\nconnection: close\r\n\r\n\"tok-B\"",
    };
    const th = try std.Thread.spawn(.{}, http_fake.serveThenHang, .{ &listener, @as([]const []const u8, &replies) });
    defer th.join();
    defer http_fake.hang_released.store(true, .seq_cst);

    const base = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}", .{listener.listen_address.getPort()});
    const started = std.time.milliTimestamp();
    try std.testing.expectError(error.ConnectionTimedOut, HttpSource.openConn(a, std.heap.page_allocator, .{
        .base_url = base,
        .auth = .login_json,
        .login_url = "/login",
    }, "/items", .{ .retries = 0, .timeout_ms = 400 }));
    try std.testing.expect(std.time.milliTimestamp() - started < 5_000);
}

test "a black-holed login, first or after a 401, times out instead of hanging the read" {
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const login_ok = "HTTP/1.1 200 OK\r\ncontent-length: 7\r\nconnection: close\r\n\r\n\"tok-A\"";
    const expired = "HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    const cases = [_][]const []const u8{ &.{}, &.{ login_ok, expired } };
    for (cases) |replies| {
        var listener = try http_fake.listen(128);
        defer listener.deinit();
        http_fake.hang_released.store(false, .seq_cst);
        const th = try std.Thread.spawn(.{}, http_fake.serveThenHang, .{ &listener, replies });
        defer th.join();
        defer http_fake.hang_released.store(true, .seq_cst);

        const base = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}", .{listener.listen_address.getPort()});
        const started = std.time.milliTimestamp();
        try std.testing.expectError(error.ConnectionTimedOut, HttpSource.openConn(a, std.heap.page_allocator, .{
            .base_url = base,
            .auth = .login_json,
            .login_url = "/login",
        }, "/items", .{ .retries = 0, .timeout_ms = 400 }));
        const waited = std.time.milliTimestamp() - started;
        try std.testing.expect(waited >= 350 and waited < 5_000);
    }
}

test "joinUrl and encodeSpaces" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("https://x/api/v1", try joinUrl(a, "https://x/", "/api/v1"));
    try std.testing.expectEqualStrings("https://x/api", try joinUrl(a, "https://x", "api"));
    try std.testing.expectEqualStrings("https://y/z", try joinUrl(a, "https://x", "https://y/z"));
    try std.testing.expectEqualStrings(
        "https://x/o?$filter=a%20eq%20'b'",
        try encodeSpaces(a, "https://x/o?$filter=a eq 'b'"),
    );
}

test "withQuery encodes keys and values and picks the separator" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("/c", try withQuery(a, "/c", &.{}));
    try std.testing.expectEqualStrings(
        "/c?region=S%C3%A3o%20Paulo&fields=name%2Ccca2",
        try withQuery(a, "/c", &.{ .{ .key = "region", .value = "São Paulo" }, .{ .key = "fields", .value = "name,cca2" } }),
    );
    try std.testing.expectEqualStrings("/c?a=1&q=x%26y", try withQuery(a, "/c?a=1", &.{.{ .key = "q", .value = "x&y" }}));
}

test "http source: cursor pagination follows token then stops" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"next":"t1","data":[{"id":1}]}
        ,
        \\{"next":null,"data":[{"id":2}]}
    });
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .items = "data", .paginate = .cursor });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[1][0..srv.captured_len[1]], "GET /items?cursor=t1") != null);
}

test "http source: a cursor token is URL-encoded; a later page's failure names its status and URL" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        \\{"next":"c 2&x+y","data":[{"id":1}]}
        ,
        \\{"err":"bad"}
    });
    srv.statuses = &.{ "200 OK", "400 Bad Request" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .items = "data", .paginate = .cursor, .sample = 1 });
    defer s.close();
    try std.testing.expectError(error.HttpBadRequest, drain(s, a));
    try std.testing.expect(std.mem.indexOf(u8, srv.captured[1][0..srv.captured_len[1]], "GET /items?cursor=c%202%26x%2By ") != null);
    const why = eval.takeFailure(error.HttpBadRequest).?;
    try std.testing.expect(std.mem.startsWith(u8, why, "http 400 from http://127.0.0.1:"));
    try std.testing.expect(std.mem.endsWith(u8, why, "/items?cursor=..."));
}

test "connFromKvs: bearer auth without a token is an error" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var msg: []const u8 = "";
    try std.testing.expectError(error.BadHttpConn, connFromKvs(ar.allocator(), &.{
        .{ .key = "base_url", .value = "http://x" },
        .{ .key = "auth", .value = "bearer" },
    }, &msg));
    try std.testing.expect(std.mem.indexOf(u8, msg, "token") != null);
}

test "http source: a 404 on open is HttpNotFound" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{http_fake.FakeServer.reply("404 Not Found", "", "")});
    defer srv.stop();
    try std.testing.expectError(error.HttpNotFound, HttpSource.open(a, std.testing.allocator, try srv.url(a, "/x"), .{}));
}

test "statusError names each status family distinctly" {
    try std.testing.expectEqual(error.HttpBadRequest, statusError(400));
    try std.testing.expectEqual(error.HttpUnauthorized, statusError(401));
    try std.testing.expectEqual(error.HttpForbidden, statusError(403));
    try std.testing.expectEqual(error.HttpNotFound, statusError(404));
    try std.testing.expectEqual(error.HttpRequestFailed, statusError(418));
    try std.testing.expectEqual(error.HttpServerBusy, statusError(429));
    try std.testing.expectEqual(error.HttpServerBusy, statusError(500));
    try std.testing.expectEqual(error.HttpServerBusy, statusError(503));
}

test "a page field walks dotted paths; null and missing are both absent" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const root =
        \\{"meta":{"next":"tok","total":3,"gone":null},"data":[1]}
    ;
    try std.testing.expectEqualStrings("\"tok\"", (try fjson.field(a, root, "meta.next")).?);
    try std.testing.expectEqualStrings("3", (try fjson.field(a, root, "meta.total")).?);
    try std.testing.expect((try fjson.field(a, root, "meta.missing")) == null);
    try std.testing.expect((try fjson.field(a, root, "meta.gone")) == null);
    try std.testing.expect((try fjson.field(a, root, "data.next")) == null);
}

test "itemsOf: bare array, dotted path, and named errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expectEqual(@as(usize, 2), (try itemsOf(a, "[{\"id\":1},{\"id\":2}]", null)).len);
    const wrapped =
        \\{"result":{"rows":[{"id":1}]}}
    ;
    try std.testing.expectEqual(@as(usize, 1), (try itemsOf(a, wrapped, "result.rows")).len);
    try std.testing.expectError(error.ItemsFieldMissing, itemsOf(a, wrapped, "result.nope"));
    try std.testing.expectEqual(@as(usize, 1), (try itemsOf(a, wrapped, "result")).len);
    try std.testing.expectError(error.ItemsFieldNotArray, itemsOf(a, "{\"n\":5}", "n"));
    try std.testing.expectEqual(@as(usize, 1), (try itemsOf(a, "{\"id\":9}", null)).len);
    try std.testing.expectError(error.ExpectedJsonArrayOrObject, itemsOf(a, "5", null));
}

test "withParam and appendParam pick the right separator" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("http://x/i?page=2", try withParam(a, "http://x/i", "page", "2"));
    try std.testing.expectEqualStrings("http://x/i?a=1&page=2", try withParam(a, "http://x/i?a=1", "page", "2"));
    try std.testing.expectEqualStrings("page=1", try appendParam(a, "", "page", "1"));
    try std.testing.expectEqualStrings("cmd=get&page=1", try appendParam(a, "cmd=get", "page", "1"));
}

test "a server-sent token or next URL that would break a header line is refused" {
    try std.testing.expect(lineSafe("Bearer abc.def"));
    for ([_][]const u8{ "abc\r\nX-Evil: 1", "abc\nX: 1", "abc\rx", "a\x00b" }) |v| try std.testing.expect(!lineSafe(v));
}

test "a URL in a log or message keeps no login and no query values" {
    var buf: [256]u8 = undefined;
    try std.testing.expectEqualStrings("https://api.example.com/v1/x?api_key=...&page=...", redactUrl(&buf, "https://user:secret@api.example.com/v1/x?api_key=abc&page=2"));
    try std.testing.expectEqualStrings("http://h/p", redactUrl(&buf, "http://h/p"));
    try std.testing.expectEqualStrings("http://h/p?flag", redactUrl(&buf, "http://h/p?flag"));
}

test "repairOnce tries once per flag, and a URL with no host repairs nothing" {
    var client = HttpClient{ .allocator = std.testing.allocator, .next_https_rescan_certs = false };
    defer client.deinit();
    var done = false;
    try std.testing.expect(!repairOnce(&client, &done, "not a url"));
    try std.testing.expect(done);
    try std.testing.expect(!repairOnce(&client, &done, "https://127.0.0.1:1/x"));
    var fresh = false;
    try std.testing.expect(!repairOnce(&client, &fresh, "file:///x"));
    try std.testing.expect(fresh);
    try std.testing.expectEqual(@as(usize, 0), client.ca_bundle.bytes.items.len);
}

test "an http request redirected to https loads the system's CA roots before it connects" {
    var srv: http_fake.FakeServer = undefined;
    const reply = http_fake.FakeServer.reply;
    try srv.start(&.{reply("302 Found", "location: https://127.0.0.1:1/x\r\n", "")});
    defer srv.stop();
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    var req = try client.request(.GET, try std.Uri.parse(try srv.url(ar.allocator(), "/x")), .{});
    defer req.deinit();
    try req.sendBodiless();
    try std.testing.expect(client.next_https_rescan_certs);
    var buf: [256]u8 = undefined;
    try std.testing.expectError(error.ConnectionRefused, req.receiveHead(&buf));
    try std.testing.expect(!client.next_https_rescan_certs);
}

test "HTTP() names 408 busy like the object stores do, and 501, 505, 511 and 6xx a plain failure" {
    for (0..1000) |c| {
        const code: u16 = @intCast(c);
        try std.testing.expectEqual(objstore.retriable(code), statusError(code) == error.HttpServerBusy);
    }
    for ([_]u16{ 408, 429, 507, 509, 599 }) |c| try std.testing.expectEqual(error.HttpServerBusy, statusError(c));
    for ([_]u16{ 501, 505, 511, 600, 999 }) |c| try std.testing.expectEqual(error.HttpRequestFailed, statusError(c));
}

test "http source: a 408 is retried in place like a 503" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        "",
        \\[{"id":1},{"id":2}]
    });
    srv.statuses = &.{ "408 Request Timeout", "200 OK" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const s = try HttpSource.open(a, std.testing.allocator, url, .{ .retries = 2, .retry_base_ms = 10 });
    defer s.close();
    try std.testing.expectEqual(@as(usize, 2), try drain(s, a));
    try std.testing.expectEqual(@as(usize, 2), srv.requests.load(.seq_cst));
}

test "http source: a 501 fails at once, not retried, and not as transient" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const srv = try TestServer.start(&.{
        "",
        \\[{"id":1}]
    });
    srv.statuses = &.{ "501 Not Implemented", "200 OK" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);

    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    const got = HttpSource.open(a, std.testing.allocator, url, .{ .retries = 2, .retry_base_ms = 10 });
    if (got) |s| s.close() else |_| {}
    try std.testing.expectError(error.HttpRequestFailed, got);
    try std.testing.expectEqual(@as(usize, 1), srv.requests.load(.seq_cst));
}

test "http source: columns are typed from items across pages, so a key a later page brings is read; past the sample it fails" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const pages = [_][]const u8{
        \\{"data":[{"id":1},{"id":2}]}
        ,
        \\{"data":[{"id":3,"note":"x"}]}
        ,
        \\{"data":[]}
    };
    for ([_]struct { sample: usize, ok: bool }{ .{ .sample = 3, .ok = true }, .{ .sample = 2, .ok = false } }) |c| {
        const srv = try TestServer.start(&pages);
        defer srv.deinit();
        const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
        defer srv.finish(th);
        const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
        const s = try HttpSource.open(a, std.testing.allocator, url, .{ .items = "data", .paginate = .page, .prefetch = 0, .sample = c.sample });
        defer s.close();
        if (c.ok) {
            try std.testing.expectEqualStrings("note", s.schema.fields[1].name);
            try std.testing.expectEqual(@as(usize, 3), try drain(s, a));
        } else {
            try std.testing.expectError(error.JsonPastSample, drain(s, a));
        }
    }
}

test "http source: a page that fails while the sample is read fails the open and frees what it made" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const srv = try TestServer.start(&.{
        \\{"data":[{"id":1}]}
        ,
        \\{"err":"bad"}
    });
    srv.statuses = &.{ "200 OK", "400 Bad Request" };
    defer srv.deinit();
    const th = try std.Thread.spawn(.{}, TestServer.run, .{srv});
    defer srv.finish(th);
    const url = try msgfmt.allocPrint(a, "http://127.0.0.1:{d}/items", .{srv.port()});
    try std.testing.expectError(error.HttpBadRequest, HttpSource.open(a, std.testing.allocator, url, .{ .items = "data", .paginate = .page, .retries = 0 }));
}

test "a one-off request's gzipped body, by length or a byte a chunk, is read to its end and not past it, as std's body reader must not be" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var sink: std.Io.Writer.Allocating = .init(a);
    const z = try @import("../format/compress/deflate.zig").Deflate.init(a, &sink.writer, .{ .container = .gzip });
    var text = std.array_list.Managed(u8).init(a);
    try text.appendSlice("{\"snapshots\":[");
    for (0..4000) |i| try text.writer().print("{s}{{\"snapshot-id\":{d},\"seq\":{d}}}", .{ if (i > 0) "," else "", i * 7919, i });
    try text.appendSlice("]}");
    try z.interface.writeAll(text.items);
    try z.finish();
    const gz = sink.written();
    const sized = try std.fmt.allocPrint(a, "HTTP/1.1 200 OK\r\ncontent-encoding: gzip\r\ncontent-length: {d}\r\n\r\n{s}", .{ gz.len, gz });
    var crumbs = std.array_list.Managed(u8).init(a);
    try crumbs.appendSlice("HTTP/1.1 200 OK\r\ncontent-encoding: gzip\r\ntransfer-encoding: chunked\r\n\r\n");
    for (gz) |b| try crumbs.appendSlice(&.{ '1', '\r', '\n', b, '\r', '\n' });
    try crumbs.appendSlice("0\r\n\r\n");
    for ([_][]const u8{ sized, crumbs.items }) |reply| {
        var srv: http_fake.FakeServer = undefined;
        try srv.start(&.{reply});
        defer srv.stop();
        const res = try request(std.testing.allocator, .{ .url = try srv.url(a, "/v1/t") }, .{ .retries = 0 });
        defer std.testing.allocator.free(res.body);
        try std.testing.expectEqual(@as(u16, 200), res.code);
        try std.testing.expectEqualStrings(text.items, res.body);
    }
}
