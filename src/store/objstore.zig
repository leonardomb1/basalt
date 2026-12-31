//! The object-store layer under `azure.zig` and `s3.zig`: everything the two
//! providers share, and the interface consumers (csv, pqdecode, pqwrite) use so
//! they never branch on the URL scheme themselves.
//!
//! Shared pieces: the XML tag scraping both REST APIs need, the error-body parser
//! (`<Code>`/`<Message>`, shown as `Code: Message (HTTP nnn)` instead of a bare
//! status), the retry policy (re-exported from net/retry.zig), the streaming
//! `Upload` (part buffering, the part list, single PUT or commit, abort) behind
//! which a provider supplies only its requests, and the paginated listing loop. Signing stays per provider: Shared Key
//! and SigV4 have nothing in common past "put a header on the request", and query
//! parameter names and encoding stay with each provider's page function because
//! they are signed and the services canonicalise a query string differently.
//!
//! Retry: a transport failure or a `netconn.transientStatus` code (408, 429 and every
//! 5xx but 501, 505 and 511), at most five attempts
//! and about 30 s of sleep, exponential backoff with jitter so parallel lanes
//! throttled at the same instant do not retry in lockstep, stretched to any
//! `Retry-After` the service sent. Any other 4xx fails at once, and so does a run
//! that is aborting. Requests that go through it are safe to replay: GET, HEAD and
//! listings read, Put Block and UploadPart are keyed by block id / part number,
//! Put Block List is a full replace. Replaying CreateMultipartUpload after a lost
//! answer starts a second upload and orphans the first, which, like any dropped
//! writer's, is invisible and costs only storage. S3's CompleteMultipartUpload is
//! not idempotent: a replay
//! after a lost response may meet NoSuchUpload, which s3.zig resolves by checking
//! the object it should have made. A `Verdict.again` (the attempt fixed the cause
//! itself, e.g. created the missing container) spends an attempt but no backoff.
//! `exchange` is the one request path, because `std.http.Client.fetch` does not
//! surface the response headers (ETag, Retry-After) the retry and S3 need.
//!
//! The interface is a vtable rather than a comptime generic because the provider
//! is chosen at run time from a URL string: a reader over `az://…` and one over
//! `s3://…` are the same code path holding a different `Object`. A provider is
//! one `Provider` const naming its scheme and five functions; adding one means
//! writing that const and appending it to `providers`. An object `Writer` left
//! without `finish` publishes nothing, since staged blocks and uncompleted uploads
//! are invisible to readers; its `abort` frees its client and request memory, an
//! S3 one also discards its multipart upload, and an SFTP one removes its visible
//! `.part` file. A read of a prefix
//! that lists nothing raises the provider's `empty_prefix` error, as it is almost
//! always a typo.

const std = @import("std");
const platform = @import("../base/platform.zig");
const HttpClient = @import("../net/http_std.zig");
const msgfmt = @import("../base/msgfmt.zig");
const azure = @import("azure.zig");
const copies = @import("copies.zig");
const xml = @import("../format/xml/token.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("../net/conn.zig");
const retry_mod = @import("../net/retry.zig");
const scheme = @import("scheme.zig");
const http_client = @import("../net/http_client.zig");
const FakeServer = @import("../testing/http_fake.zig").FakeServer;
const http_fake = @import("../testing/http_fake.zig");
const s3 = @import("s3.zig");
const sftp = @import("sftp.zig");
const smb = @import("smb.zig");

/// An error reply's code and the first line of its message, as written: a code is
/// compared, and `describe` decodes the message for display.
pub fn parseError(body: []const u8) ?struct { code: []const u8, message: []const u8 } {
    const code = xml.firstRawText(body, "Code") orelse return null;
    const msg = xml.firstRawText(body, "Message") orelse "";
    return .{ .code = code, .message = std.mem.sliceTo(msg, '\n') };
}

pub fn describe(arena: std.mem.Allocator, code: u16, body: []const u8) ![]const u8 {
    if (parseError(body)) |e| {
        var msg = std.array_list.Managed(u8).init(arena);
        xml.decodeInto(&msg, e.message, false) catch try msg.appendSlice(e.message);
        return msgfmt.allocPrint(arena, "{s}: {s} (HTTP {d})", .{ e.code, msg.items, code });
    }
    return msgfmt.allocPrint(arena, "HTTP {d}", .{code});
}

pub const retriable = retry_mod.retriable;
pub const transient = retry_mod.transient;
pub const max_attempts = retry_mod.max_attempts;
pub const budget_ms = retry_mod.budget_ms;
pub const retryAfterMs = retry_mod.retryAfterMs;
pub const jitterPrng = retry_mod.jitterPrng;
pub const Verdict = retry_mod.Verdict;
pub const Sleep = retry_mod.Sleep;
pub const Policy = retry_mod.Policy;
pub const Retrying = retry_mod.Retrying;
pub const retry = retry_mod.retry;

pub const Response = struct {
    code: u16,
    body: []const u8,
    etag: []const u8 = "",
    retry_after_ms: ?u64 = null,
    content_length: ?u64 = null,
    modified_ms: ?i64 = null,
    range: ?ContentRange = null,

    /// `head`'s status and the headers kept of it, copied into `arena`: reading the
    /// body invalidates the head's strings.
    pub fn ofHead(arena: std.mem.Allocator, head: *const HttpClient.Response.Head) !Response {
        var out = Response{ .code = @intFromEnum(head.status), .body = "", .content_length = head.content_length };
        var it = head.iterateHeaders();
        while (it.next()) |h| {
            if (std.ascii.eqlIgnoreCase(h.name, "etag")) out.etag = try arena.dupe(u8, h.value);
            if (std.ascii.eqlIgnoreCase(h.name, "retry-after")) out.retry_after_ms = retryAfterMs(h.value);
            if (std.ascii.eqlIgnoreCase(h.name, "last-modified")) out.modified_ms = httpDateMs(h.value);
            if (std.ascii.eqlIgnoreCase(h.name, "content-range")) out.range = ContentRange.parse(h.value);
        }
        return out;
    }

    pub fn failed(self: Response, err: anyerror) Verdict {
        return .{ .failed = .{ .code = self.code, .err = err, .retry_after_ms = self.retry_after_ms } };
    }
};

/// A 206's `Content-Range` (`bytes 0-9/100`): the first and last byte sent and the
/// whole object's length, null where the server gives `*` for it.
pub const ContentRange = struct {
    from: u64,
    to: u64,
    total: ?u64,

    fn parse(value: []const u8) ?ContentRange {
        const v = std.mem.trim(u8, value, " \t");
        if (!std.ascii.startsWithIgnoreCase(v, "bytes ")) return null;
        const dash = std.mem.indexOfScalar(u8, v, '-') orelse return null;
        const slash = std.mem.indexOfScalarPos(u8, v, dash, '/') orelse return null;
        return .{
            .from = std.fmt.parseInt(u64, std.mem.trimLeft(u8, v[6..dash], " "), 10) catch return null,
            .to = std.fmt.parseInt(u64, v[dash + 1 .. slash], 10) catch return null,
            .total = std.fmt.parseInt(u64, v[slash + 1 ..], 10) catch null,
        };
    }
};

/// An HTTP date (`Wed, 21 Oct 2015 07:28:00 GMT`, the form stores send) as
/// milliseconds since the epoch; null for any other text.
pub fn httpDateMs(text: []const u8) ?i64 {
    var it = std.mem.tokenizeAny(u8, text, " ,:");
    _ = it.next() orelse return null;
    const day = std.fmt.parseInt(u32, it.next() orelse return null, 10) catch return null;
    const mon_name = it.next() orelse return null;
    const months = [_][]const u8{ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };
    const mon = for (months, 1..) |m, i| {
        if (std.ascii.eqlIgnoreCase(m, mon_name)) break @as(u32, @intCast(i));
    } else return null;
    const year = std.fmt.parseInt(i64, it.next() orelse return null, 10) catch return null;
    var hms: [3]i64 = undefined;
    for (&hms) |*x| x.* = std.fmt.parseInt(i64, it.next() orelse return null, 10) catch return null;
    if (day < 1 or day > 31 or hms[0] > 23 or hms[1] > 59 or hms[2] > 60) return null;
    const days = @import("../base/civil.zig").daysFromCivil(year, mon, day);
    return ((days * 24 + hms[0]) * 60 + hms[1]) * 60_000 + hms[2] * 1000;
}

pub const Call = struct {
    method: std.http.Method,
    url: []const u8,
    headers: []const std.http.Header = &.{},
    payload: ?[]const u8 = null,
    content_type: ?[]const u8 = null,
    identity: bool = false,
    user_agent: ?[]const u8 = null,
    max_body: ?usize = null,
};

/// One request, its body read whole into `arena` and decoded per its
/// Content-Encoding; `identity` asks for none, as a byte range of a compressed body
/// cannot be decoded. A body that decodes past `max_body` bytes is
/// `HttpBodyTooLarge`, so a compressed bomb stops at the cap. A bodiless request follows up to three redirects, here rather
/// than in std, which keeps `extra_headers` on a redirect to another host: a hop to
/// another scheme, host or port drops `headers`, so a token or key never leaves its
/// origin. Header values are copied out before the body is read, which invalidates
/// the head's strings. A request that fails before its response head arrives would
/// leave its connection pooled (std keeps a `.ready` one), so the replay would write
/// into the dead socket; a failure always drops it.
pub fn exchange(arena: std.mem.Allocator, client: *HttpClient, call: Call) !Response {
    if (comptime !platform.net) return error.NetworkNotBuiltIn;
    var hop = call;
    var hops: u8 = 0;
    while (true) {
        var location: ?[]const u8 = null;
        const out = try exchangeOnce(arena, client, hop, &location);
        const loc = location orelse return out;
        if (hop.payload != null or hops == 3) return out;
        hops += 1;
        const next = try resolveLocation(arena, hop.url, loc);
        if (!sameOrigin(hop.url, next)) hop.headers = &.{};
        hop.url = next;
    }
}

fn isRedirect(code: u16) bool {
    return switch (code) {
        301, 302, 303, 307, 308 => true,
        else => false,
    };
}

/// `url`'s `scheme://host[:port]`, the part a redirect must keep for headers to follow.
fn origin(url: []const u8) []const u8 {
    const at = std.mem.indexOf(u8, url, "://") orelse return url;
    const rest = url[at + 3 ..];
    const end = std.mem.indexOfAny(u8, rest, "/?#") orelse rest.len;
    return url[0 .. at + 3 + end];
}

/// Whether two absolute URLs share scheme, host and port.
pub fn sameOrigin(a: []const u8, b: []const u8) bool {
    return std.ascii.eqlIgnoreCase(origin(a), origin(b));
}

/// A `Location` against the URL that sent it: absolute, scheme-relative, rooted or
/// relative to the sender's folder.
fn resolveLocation(arena: std.mem.Allocator, base: []const u8, loc: []const u8) ![]const u8 {
    if (std.mem.indexOf(u8, loc, "://") != null) return loc;
    const o = origin(base);
    if (std.mem.startsWith(u8, loc, "//")) return std.mem.concat(arena, u8, &.{ o[0 .. std.mem.indexOf(u8, o, "://").? + 1], loc });
    if (std.mem.startsWith(u8, loc, "/")) return std.mem.concat(arena, u8, &.{ o, loc });
    const path_end = std.mem.indexOfAny(u8, base[o.len..], "?#") orelse base.len - o.len;
    const path = base[o.len..][0..path_end];
    const dir = path[0..(std.mem.lastIndexOfScalar(u8, path, '/') orelse 0)];
    return std.mem.concat(arena, u8, &.{ o, dir, "/", loc });
}

fn exchangeOnce(arena: std.mem.Allocator, client: *HttpClient, call: Call, location: *?[]const u8) !Response {
    const uri = try scheme.parseUri(call.url);
    var req = try client.request(call.method, uri, .{
        .redirect_behavior = .unhandled,
        .extra_headers = call.headers,
        .headers = .{
            .user_agent = if (call.user_agent) |ua| .{ .override = ua } else .default,
            .content_type = if (call.content_type) |ct| .{ .override = ct } else .default,
            .accept_encoding = if (call.identity) .{ .override = "identity" } else .default,
        },
    });
    defer req.deinit();
    return answerOf(arena, &req, call, location) catch |e| {
        if (req.connection) |c| c.closing = true;
        return req.failure(e);
    };
}

fn answerOf(arena: std.mem.Allocator, req: *HttpClient.Request, call: Call, location: *?[]const u8) !Response {
    if (call.payload) |p| {
        req.transfer_encoding = .{ .content_length = p.len };
        var body = try req.sendBodyUnflushed(&.{});
        try body.writer.writeAll(p);
        try body.end();
        try req.connection.?.flush();
    } else {
        try req.sendBodiless();
    }

    var resp = try req.receiveHead(&.{});
    var out = try Response.ofHead(arena, &resp.head);
    if (isRedirect(out.code)) if (resp.head.location) |l| {
        location.* = try arena.dupe(u8, l);
    };
    if (location.* != null) {
        if (req.connection) |c| c.closing = true;
        return out;
    }
    if (call.method == .HEAD) return out;
    var aw = std.Io.Writer.Allocating.init(arena);
    var transfer_buf: [64]u8 = undefined;
    const reader = try http_client.decodedBody(arena, &resp, &transfer_buf);
    var left: usize = call.max_body orelse std.math.maxInt(usize);
    while (true) {
        const n = reader.stream(&aw.writer, .limited(left +| 1)) catch |e| switch (e) {
            error.EndOfStream => break,
            error.ReadFailed => return resp.bodyErr() orelse error.CorruptCompressedBody,
            error.WriteFailed => return error.OutOfMemory,
        };
        if (n > left) return error.HttpBodyTooLarge;
        left -= n;
    }
    out.body = aw.writer.buffered();
    return out;
}

/// A streaming object upload, the one write path of every provider: written bytes
/// gather into one part-sized buffer, each full one is put as a part (S3 UploadPart,
/// Azure Put Block) and its id kept, and `finish` commits the ordered ids (Complete
/// Multipart Upload, Put Block List). An object that never filled a part is one
/// single PUT when the provider has one; a provider without commits the parts it
/// has, none for an empty object. `start` runs before the first part, and a
/// started upload that fails in `finish` or is aborted is `discard`ed, best effort,
/// its own failure dropped so `last_status` and `last_error` keep the cause.
///
/// The open-time arena keeps only what lasts the whole upload (part ids); the HTTP
/// client is owned when the upload made it; the request arena is emptied before
/// each request, so memory stays flat however large the object grows.
/// `std.Io.Writer` only knows `WriteFailed`, so a provider records the typed error
/// and the store's message here for `Writer.specific` to put back.
pub const Upload = struct {
    interface: std.Io.Writer = .{ .vtable = &io_vtable, .buffer = &.{} },
    arena: std.mem.Allocator,
    vtable: *const VTable,
    client: *HttpClient,
    owns_client: bool = false,
    req: std.heap.ArenaAllocator = .init(platform.pages),
    part: []u8 = &.{},
    part_len: usize = 0,
    ids: std.ArrayListUnmanaged([]const u8) = .empty,
    total: u64 = 0,
    started: bool = false,
    last_error: []const u8 = "",
    last_status: ?anyerror = null,
    err_buf: [256]u8 = undefined,
    released: bool = false,
    /// The ETag the object must still have for the upload to land, or empty.
    if_match: []const u8 = "",

    const io_vtable = std.Io.Writer.VTable{ .drain = drain(Upload) };

    /// What differs per provider. `put_part` puts part `ids.items.len` (0-based) and
    /// returns its id, held in the open-time arena.
    pub const VTable = struct {
        start: ?*const fn (*Upload) anyerror!void = null,
        put_part: *const fn (*Upload, []const u8) anyerror![]const u8,
        commit: *const fn (*Upload) anyerror!void,
        discard: ?*const fn (*Upload) anyerror!void = null,
        single_put: ?*const fn (*Upload, []const u8) anyerror!void = null,
    };

    /// The vtable over `T`'s methods, `T` holding this upload as its field `up`:
    /// `putPart` and `commit` always, `start`, `discard` and `singlePut` when declared.
    pub fn partsOf(comptime T: type) *const VTable {
        const A = struct {
            fn of(up: *Upload) *T {
                return @fieldParentPtr("up", up);
            }
            fn start(up: *Upload) anyerror!void {
                return of(up).start();
            }
            fn putPart(up: *Upload, bytes: []const u8) anyerror![]const u8 {
                return of(up).putPart(bytes);
            }
            fn commit(up: *Upload) anyerror!void {
                return of(up).commit();
            }
            fn discard(up: *Upload) anyerror!void {
                return of(up).discard();
            }
            fn singlePut(up: *Upload, bytes: []const u8) anyerror!void {
                return of(up).singlePut(bytes);
            }
            const vt = VTable{
                .start = if (@hasDecl(T, "start")) start else null,
                .put_part = putPart,
                .commit = commit,
                .discard = if (@hasDecl(T, "discard")) discard else null,
                .single_put = if (@hasDecl(T, "singlePut")) singlePut else null,
            };
        };
        return &A.vt;
    }

    /// `part_size` parts over `client`, or over a client of its own when null, freed
    /// by `release`.
    pub fn init(arena: std.mem.Allocator, client: ?*HttpClient, part_size: usize, vtable: *const VTable) !Upload {
        var up = Upload{ .arena = arena, .vtable = vtable, .client = undefined };
        up.interface.buffer = try arena.alloc(u8, 64 * 1024);
        up.part = try arena.alloc(u8, part_size);
        if (client) |c| {
            up.client = c;
            return up;
        }
        const c = try arena.create(HttpClient);
        c.* = http_client.initClient(platform.gpa);
        up.client = c;
        up.owns_client = true;
        return up;
    }

    /// A failure of its own reaches the caller as `last_status`, one the store never
    /// answered too, for which no message of an earlier answer stands.
    pub fn put(self: *Upload, bytes: []const u8) std.Io.Writer.Error!usize {
        self.stage(bytes) catch |e| {
            if (self.last_status == null or self.last_status.? != e) self.last_error = "";
            self.last_status = e;
            return error.WriteFailed;
        };
        return bytes.len;
    }

    /// Copies `bytes` in, shipping each full part, so every part but the last is
    /// exactly the buffer's size however the writer machinery chunks.
    fn stage(self: *Upload, bytes: []const u8) !void {
        var rest = bytes;
        while (rest.len > 0) {
            const n = @min(self.part.len - self.part_len, rest.len);
            @memcpy(self.part[self.part_len..][0..n], rest[0..n]);
            self.part_len += n;
            rest = rest[n..];
            if (self.part_len == self.part.len) {
                try self.ship(self.part);
                self.part_len = 0;
            }
        }
    }

    /// Puts `bytes` as the next part, starting the upload first if it is not.
    pub fn ship(self: *Upload, bytes: []const u8) !void {
        if (!self.started) {
            if (self.vtable.start) |f| try f(self);
            self.started = true;
        }
        const id = try self.vtable.put_part(self, bytes);
        self.last_status = null;
        self.last_error = "";
        try self.ids.append(self.arena, id);
        self.total += bytes.len;
    }

    /// Publishes the object: the single PUT when no part was put and the provider
    /// has one, else the last part and the commit. Until this returns the object
    /// does not exist.
    pub fn finish(self: *Upload) !void {
        defer self.release();
        errdefer self.discardStarted();
        try self.interface.flush();
        if (!self.started) if (self.vtable.single_put) |f| return f(self, self.pending());
        if (self.part_len > 0) {
            try self.ship(self.pending());
            self.part_len = 0;
        }
        try self.vtable.commit(self);
    }

    /// Discards a started upload, then frees the client and request memory.
    pub fn abort(self: *Upload) void {
        self.discardStarted();
        self.release();
    }

    /// Best effort and before `release`: the discard's failure is dropped without
    /// touching `last_error` or `last_status`, which hold the cause of the abort.
    fn discardStarted(self: *Upload) void {
        if (!self.started or self.released) return;
        const f = self.vtable.discard orelse return;
        f(self) catch {};
    }

    /// The part gathered so far.
    pub fn pending(self: *Upload) []const u8 {
        return self.part[0..self.part_len];
    }

    /// The request arena, emptied of the last request's allocations.
    pub fn fresh(self: *Upload) std.mem.Allocator {
        _ = self.req.reset(.{ .retain_with_limit = 64 * 1024 });
        return self.req.allocator();
    }

    /// The request arena as it stands, for the steps of the request in flight.
    pub fn alloc(self: *Upload) std.mem.Allocator {
        return self.req.allocator();
    }

    /// `describe`'s text, kept in the writer so it outlives the request.
    pub fn keepError(self: *Upload, code: u16, body: []const u8) []const u8 {
        const msg = describe(self.req.allocator(), code, body) catch return "";
        const n = @min(msg.len, self.err_buf.len);
        @memcpy(self.err_buf[0..n], msg[0..n]);
        return self.err_buf[0..n];
    }

    /// Records `err` as the upload's failure, with the store's message for `code`
    /// and `body`, and returns it.
    pub fn fail(self: *Upload, comptime E: type, err: E, code: u16, body: []const u8) E {
        self.last_error = self.keepError(code, body);
        self.last_status = err;
        return err;
    }

    /// Once only: `abort` may follow a `finish` that failed.
    pub fn release(self: *Upload) void {
        if (self.released) return;
        self.released = true;
        self.req.deinit();
        if (self.owns_client) self.client.deinit();
    }
};

pub fn drain(comptime T: type) *const fn (*std.Io.Writer, []const []const u8, usize) std.Io.Writer.Error!usize {
    return struct {
        fn f(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *T = @alignCast(@fieldParentPtr("interface", w));
            var total: usize = 0;
            total += try self.put(w.buffered());
            for (data[0 .. data.len - 1]) |d| total += try self.put(d);
            const last = data[data.len - 1];
            for (0..splat) |_| total += try self.put(last);
            return w.consume(total);
        }
    }.f;
}

/// A front-to-back reader over `[start, end)` of a remote `File`, fetched a whole
/// `chunk_size` at a time and handed out in the sizes asked. `File` supplies `open`,
/// `size`, `close` and `readChunk(off, buf)`, which marks the file unhealthy as its
/// protocol needs.
pub fn ChunkStream(comptime File: type, comptime chunk_size: usize) type {
    return struct {
        const Self = @This();

        file: *File,
        at: u64 = 0,
        end: u64,
        owns_file: bool,
        chunk: []u8,
        pos: usize = 0,
        len: usize = 0,
        interface: std.Io.Reader,

        pub fn open(arena: std.mem.Allocator, url: []const u8) !*Self {
            const f = try File.open(arena, url);
            errdefer f.close();
            return make(arena, f, 0, f.size, true);
        }

        /// `len` bytes of an open file from `off`: a zip member inside a remote archive.
        pub fn window(arena: std.mem.Allocator, f: *File, off: u64, len: u64) !*Self {
            return make(arena, f, off, off + len, false);
        }

        fn make(arena: std.mem.Allocator, f: *File, start: u64, end: u64, owns: bool) !*Self {
            const self = try arena.create(Self);
            self.* = .{
                .file = f,
                .at = start,
                .end = end,
                .owns_file = owns,
                .chunk = try arena.alloc(u8, chunk_size),
                .interface = .{
                    .buffer = try arena.alloc(u8, 64 * 1024),
                    .vtable = &.{ .stream = streamFn },
                    .seek = 0,
                    .end = 0,
                },
            };
            return self;
        }

        pub fn close(self: *Self) void {
            if (self.owns_file) self.file.close();
        }

        fn streamFn(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
            const self: *Self = @fieldParentPtr("interface", r);
            if (self.pos == self.len) {
                if (self.at >= self.end) return error.EndOfStream;
                const want: usize = @intCast(@min(@as(u64, self.chunk.len), self.end - self.at));
                const n = self.file.readChunk(self.at, self.chunk[0..want]) catch return error.ReadFailed;
                if (n == 0) return error.EndOfStream;
                self.at += n;
                self.pos = 0;
                self.len = n;
            }
            const n = limit.minInt(self.len - self.pos);
            w.writeAll(self.chunk[self.pos..][0..n]) catch return error.WriteFailed;
            self.pos += n;
            return n;
        }
    };
}

pub const ListSpec = struct {
    item_tag: []const u8,
    next_tag: []const u8,
    etag_tag: []const u8,
    size_tag: []const u8,
};

/// An object as a listing gives it: `name` is its key as the provider lists it, then
/// its URL as `listObjects` answers. `etag` is quoted as a GET's header is, whichever
/// way the listing wrote it; it and `size` are null where the listing does not say.
pub const Listed = struct { name: []const u8, etag: ?[]const u8 = null, size: ?u64 = null };

/// Collects every item across a paginated listing. `pageFn(ctx, marker)` issues
/// one request (`marker` empty for the first page) and returns the XML body or the provider's error.
pub fn listPages(arena: std.mem.Allocator, spec: ListSpec, ctx: anytype, comptime pageFn: anytype) ![]Listed {
    var out = std.array_list.Managed(Listed).init(arena);
    var marker: []const u8 = "";
    while (true) {
        const body: []const u8 = try pageFn(ctx, marker);
        const names = try xml.elementTexts(arena, body, spec.item_tag);
        const etags = try xml.elementTexts(arena, body, spec.etag_tag);
        const sizes = try xml.elementTexts(arena, body, spec.size_tag);
        for (names, 0..) |n, i| try out.append(.{
            .name = n,
            .etag = if (etags.len == names.len and etags[i].len > 0) try quotedTag(arena, etags[i]) else null,
            .size = if (sizes.len == names.len) std.fmt.parseInt(u64, sizes[i], 10) catch null else null,
        });
        const next = try xml.elementTexts(arena, body, spec.next_tag);
        if (next.len == 0 or next[0].len == 0) break;
        marker = next[0];
    }
    return out.toOwnedSlice();
}

fn quotedTag(arena: std.mem.Allocator, tag: []const u8) ![]const u8 {
    if (std.mem.endsWith(u8, tag, "\"")) return bareTag(tag);
    return std.mem.concat(arena, u8, &.{ "\"", tag, "\"" });
}

pub const Provider = struct {
    scheme: scheme.Scheme,
    empty_prefix: anyerror,
    /// What a GET of an object that is not there fails with.
    missing: anyerror,
    /// Whether the store reads `Range: bytes=-n` as an object's last `n` bytes.
    suffix_ranges: bool = true,
    vtable: *const VTable,

    pub const VTable = struct {
        parse: *const fn (arena: std.mem.Allocator, url: []const u8) anyerror!Object,
        list_prefix: *const fn (arena: std.mem.Allocator, client: *HttpClient, url: []const u8) anyerror![]Listed,
        request_headers: *const fn (ptr: *const anyopaque, arena: std.mem.Allocator, method: []const u8, range: []const u8) anyerror![]const std.http.Header,
        status_to_error: *const fn (code: u16, body: []const u8) anyerror,
        open_writer: *const fn (ptr: *const anyopaque, arena: std.mem.Allocator, client: ?*HttpClient, content_type: []const u8) anyerror!Writer,
        put_if_absent: *const fn (ptr: *const anyopaque, arena: std.mem.Allocator, client: *HttpClient, bytes: []const u8, content_type: []const u8, why: *[]const u8) anyerror!bool,
    };
};

pub const Object = struct {
    provider: *const Provider,
    url: []const u8,
    ptr: *const anyopaque,
    /// The object as the script names it, told to `copies.passOver` by all that write it.
    path: []const u8 = "",

    pub fn requestHeaders(self: Object, arena: std.mem.Allocator, method: []const u8, range: []const u8) ![]const std.http.Header {
        return self.provider.vtable.request_headers(self.ptr, arena, method, range);
    }

    pub fn getHeaders(self: Object, arena: std.mem.Allocator) ![]const std.http.Header {
        return self.requestHeaders(arena, "GET", "");
    }

    pub fn statusToError(self: Object, code: u16, body: []const u8) anyerror {
        return self.provider.vtable.status_to_error(code, body);
    }

    /// A null `client` has the writer make its own, freed on `finish` or `abort`.
    pub fn openWriter(self: Object, arena: std.mem.Allocator, client: ?*HttpClient, content_type: []const u8) !Writer {
        _ = try copies.passOver(self.path);
        return self.provider.vtable.open_writer(self.ptr, arena, client, content_type);
    }

    /// When the object was last written, by a HEAD's `Last-Modified`; null when the
    /// store does not say.
    pub fn modifiedMs(self: Object, arena: std.mem.Allocator, client: *HttpClient) !?i64 {
        const hdrs = try self.requestHeaders(arena, "HEAD", "");
        const r = try exchange(arena, client, .{ .method = .HEAD, .url = self.url, .headers = hdrs });
        if (r.code != 200) return self.statusToError(r.code, r.body);
        return r.modified_ms;
    }

    /// The object's ETag by a HEAD, null when the store gives none.
    pub fn etag(self: Object, arena: std.mem.Allocator, client: *HttpClient) !?[]const u8 {
        const hdrs = try self.requestHeaders(arena, "HEAD", "");
        const r = try exchange(arena, client, .{ .method = .HEAD, .url = self.url, .headers = hdrs });
        if (r.code != 200) return self.statusToError(r.code, r.body);
        return if (r.etag.len > 0) try arena.dupe(u8, r.etag) else null;
    }

    /// Deletes the object, one signed DELETE; one already gone is no error, as a
    /// cleanup that failed halfway is simply run again.
    pub fn delete(self: Object, arena: std.mem.Allocator, client: *HttpClient) !void {
        _ = try copies.passOver(self.path);
        const hdrs = try self.requestHeaders(arena, "DELETE", "");
        const r = try exchange(arena, client, .{ .method = .DELETE, .url = self.url, .headers = hdrs });
        switch (r.code) {
            200, 202, 204, 404 => return,
            else => return self.statusToError(r.code, r.body),
        }
    }

    /// Writes `bytes` as the object only if none is there, in one request: true
    /// when it made it, false when one existed. `why` gets the store's message on
    /// failure.
    pub fn putIfAbsent(self: Object, arena: std.mem.Allocator, client: *HttpClient, bytes: []const u8, content_type: []const u8, why: *[]const u8) !bool {
        _ = try copies.passOver(self.path);
        return self.provider.vtable.put_if_absent(self.ptr, arena, client, bytes, content_type, why);
    }
};

pub const Writer = struct {
    io: *std.Io.Writer,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        finish: *const fn (*anyopaque) anyerror!void,
        last_status: *const fn (*anyopaque) ?anyerror,
        last_error: *const fn (*anyopaque) []const u8,
        abort: ?*const fn (*anyopaque) void = null,
        if_match: ?*const fn (*anyopaque, []const u8) void = null,
    };

    /// Makes the upload land only over the object whose ETag is `etag`, as read: a
    /// store that finds another there refuses it (`ObjectChanged`). False for a
    /// writer that cannot ask (SFTP, SMB).
    pub fn ifMatch(self: Writer, etag: []const u8) bool {
        const f = self.vtable.if_match orelse return false;
        f(self.ptr, etag);
        return true;
    }

    pub fn finish(self: Writer) !void {
        return self.vtable.finish(self.ptr);
    }

    pub fn abort(self: Writer) void {
        if (self.vtable.abort) |f| f(self.ptr);
    }

    /// Recovers the error the upload actually hit. `std.Io.Writer` only knows
    /// `WriteFailed`, so the status recorded at the failure is put back here.
    pub fn specific(self: Writer, e: anyerror) anyerror {
        if (e != error.WriteFailed) return e;
        return self.vtable.last_status(self.ptr) orelse e;
    }

    pub fn lastError(self: Writer) []const u8 {
        return self.vtable.last_error(self.ptr);
    }
};

/// Whether `path` is written whole on another host: SFTP, SMB or an object store,
/// none of which can be appended to.
pub fn isRemote(path: []const u8) bool {
    return scheme.of(path).has(.replaced_on_write);
}

/// The writer for a remote `path` (see `isRemote`), or null for a local one.
pub fn openRemote(arena: std.mem.Allocator, path: []const u8, content_type: []const u8) !?Writer {
    if (sftp.isUrl(path)) return writer(try sftp.Upload.open(arena, path));
    if (smb.isUrl(path)) return writer(try smb.Upload.open(arena, path));
    if (!isUrl(path)) return null;
    return try (try parse(arena, path)).openWriter(arena, null, content_type);
}

pub fn writer(w: anytype) Writer {
    const T = @TypeOf(w.*);
    const Adapter = struct {
        fn finish(p: *anyopaque) anyerror!void {
            const self: *T = @ptrCast(@alignCast(p));
            return self.finish();
        }
        fn lastStatus(p: *anyopaque) ?anyerror {
            const self: *T = @ptrCast(@alignCast(p));
            return self.last_status;
        }
        fn lastError(p: *anyopaque) []const u8 {
            const self: *T = @ptrCast(@alignCast(p));
            return self.last_error;
        }
        fn abort(p: *anyopaque) void {
            const self: *T = @ptrCast(@alignCast(p));
            self.abort();
        }
        fn ifMatch(p: *anyopaque, etag: []const u8) void {
            const self: *T = @ptrCast(@alignCast(p));
            if (T == Upload) self.if_match = etag else self.up.if_match = etag;
        }
        const guarded = T == Upload or (@hasField(T, "up") and @FieldType(T, "up") == Upload);
        const vt = Writer.VTable{ .finish = finish, .last_status = lastStatus, .last_error = lastError, .abort = if (@hasDecl(T, "abort")) abort else null, .if_match = if (guarded) ifMatch else null };
    };
    return .{ .io = &w.interface, .ptr = w, .vtable = &Adapter.vt };
}

/// An ETag as versions are compared by it: a weak one as its strong form, as a store
/// may answer a HEAD with one and a GET with the other.
pub fn bareTag(etag: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, etag, "W/")) etag[2..] else etag;
}

/// The ETag of the object at `url` as this run reads it: its local copy's, else the
/// store's, by a HEAD on the shared client; null for a path that is no object or a store
/// that gives none.
pub fn etagOf(arena: std.mem.Allocator, url: []const u8) !?[]const u8 {
    if (!isUrl(url)) return null;
    switch (copies.find(arena, url)) {
        .copy => |c| return c.etag,
        .missing, .source => {},
    }
    const obj = try parse(arena, url);
    return obj.etag(arena, if (copies.spare(url)) http_client.brief() else http_client.shared()) catch |e| {
        if (copies.fallback(url, e)) switch (copies.find(arena, url)) {
            .copy => |c| return c.etag,
            .missing, .source => {},
        };
        return e;
    };
}

/// The error an upload made under `If-Match` meets when the store holds another
/// version of the object than the one read.
pub fn changed() anyerror {
    return @import("../exec/eval/support.zig").explain(error.ObjectChanged, "the object changed since it was read, so the rewrite is not put in its place; run it again");
}

/// Whose write a replay under `If-Match` finds in the object's place, its predecessor's
/// answer lost: `busy` when the store did not say this time, `unsure` when it cannot.
pub const Whose = enum { mine, other, busy, unsure };

/// The verdict of a replay that found `whose` write there, `busy` the store's error for a
/// request to make again; null for another's.
pub fn found(up: *Upload, whose: Whose, busy: anyerror) !?Verdict {
    switch (whose) {
        .mine => {
            up.last_status = null;
            return .done;
        },
        .busy => return .{ .failed = .{ .code = 503, .err = busy } },
        .unsure => return @import("../exec/eval/support.zig").explain(error.ObjectChanged, "the object changed since it was read, and as the store's answer to this write was lost it is not known whether the write is what changed it; look at the object before running it again"),
        .other => return null,
    }
}

/// What a request about the object in question that got `code`, not its answer, tells.
pub fn unanswered(code: u16) Whose {
    return if (retriable(code)) .busy else if (code == 404) .other else .unsure;
}

pub fn cast(comptime T: type, ptr: *const anyopaque) *const T {
    return @ptrCast(@alignCast(ptr));
}

pub const providers = [_]*const Provider{ &azure.provider, &s3.provider };

pub fn find(url: []const u8) ?*const Provider {
    const s = scheme.of(url);
    for (providers) |p| if (p.scheme == s) return p;
    return null;
}

pub fn isUrl(url: []const u8) bool {
    return find(url) != null;
}

/// The error a read of the object at `url` ends in when the store has none there.
pub fn missing(url: []const u8) anyerror {
    const p = find(url) orelse return Error.NotObjectUrl;
    return p.missing;
}

pub const Error = error{NotObjectUrl};

pub fn parse(arena: std.mem.Allocator, url: []const u8) !Object {
    const p = find(url) orelse return Error.NotObjectUrl;
    var o = try p.vtable.parse(arena, url);
    o.path = url;
    return o;
}

/// The URLs of the objects under `url`, those of a local copy where one serves it.
pub fn listPrefix(arena: std.mem.Allocator, client: *HttpClient, url: []const u8) ![]const []const u8 {
    if (try copies.listed(arena, url)) |urls| return urls;
    const got = listObjects(arena, if (copies.spare(url)) http_client.brief() else client, url) catch |e| {
        if (copies.fallback(url, e)) if (try copies.listed(arena, url)) |urls| return urls;
        return e;
    };
    const urls = try arena.alloc([]const u8, got.len);
    for (got, urls) |o, *u| u.* = o.name;
    return urls;
}

/// The objects under `url` as the store lists them now, each by its URL.
pub fn listObjects(arena: std.mem.Allocator, client: *HttpClient, url: []const u8) ![]const Listed {
    const p = find(url) orelse return Error.NotObjectUrl;
    const got = try p.vtable.list_prefix(arena, client, url);
    if (got.len == 0) return p.empty_prefix;
    return got;
}

test "parseError pulls the code and first message line out of a fault body" {
    const body =
        \\<?xml version="1.0" encoding="UTF-8"?>
        \\<Error>
        \\  <Code>AuthorizationFailure</Code>
        \\  <Message>Server failed to authenticate the request.
        \\RequestId:abc
        \\Time:2026-07-25T17:09:10.903Z</Message>
        \\</Error>
    ;
    const e = parseError(body).?;
    try std.testing.expectEqualStrings("AuthorizationFailure", e.code);
    try std.testing.expectEqualStrings("Server failed to authenticate the request.", e.message);
    try std.testing.expect(parseError("not xml") == null);
}

test "describe renders the code and message a user needs" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings(
        "NoSuchKey: The specified key does not exist. (HTTP 404)",
        try describe(a, 404, "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>"),
    );
    try std.testing.expectEqualStrings("HTTP 500", try describe(a, 500, ""));
}

test "a listing page gives every item, entities decoded, and nothing else" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const names = try xml.elementTexts(a, "<Blobs><Blob><Name>p/a.csv</Name></Blob><Blob><Name>p/b.csv</Name></Blob></Blobs><NextMarker/>", "Name");
    try std.testing.expectEqual(@as(usize, 2), names.len);
    try std.testing.expectEqualStrings("p/a.csv", names[0]);
    try std.testing.expectEqualStrings("p/b.csv", names[1]);

    const keys = try xml.elementTexts(a,
        \\<ListBucketResult><Name>lake</Name><Prefix>p/</Prefix><KeyCount>2</KeyCount>
        \\<Contents><Key>p/a.csv</Key><Size>10</Size></Contents>
        \\<Contents><Key>p/b.csv</Key><Size>20</Size></Contents>
        \\</ListBucketResult>
    , "Key");
    try std.testing.expectEqual(@as(usize, 2), keys.len);
    try std.testing.expectEqualStrings("p/b.csv", keys[1]);

    try std.testing.expectEqual(@as(usize, 1), (try xml.elementTexts(a, "<Key>a</Key><Key>b", "Key")).len);
    try std.testing.expectEqual(@as(usize, 0), (try xml.elementTexts(a, "", "Key")).len);
    const amp = try xml.elementTexts(a, "<ListBucketResult><Contents><Key>p/a&amp;b &lt;1&gt;.csv</Key></Contents><Contents><Key><![CDATA[p/c&d.csv]]></Key></Contents></ListBucketResult>", "Key");
    try std.testing.expectEqualStrings("p/a&b <1>.csv", amp[0]);
    try std.testing.expectEqualStrings("p/c&d.csv", amp[1]);
}

test "the re-exported retry classifies, backs off and loops exactly as objstore's own did" {
    const Orig = struct {
        /// objstore's own retry loop before it moved to net/retry.zig, kept as the
        /// oracle the re-exported one must match call for call and sleep for sleep.
        const Oracle = struct {
            fn retriableOld(code: u16) bool {
                return switch (code) {
                    408, 429, 500, 502, 503, 504 => true,
                    else => false,
                };
            }

            fn transientOld(e: anyerror) bool {
                return netconn.transientNet(e) or e == error.HttpConnectionClosing;
            }

            fn retryAfterOld(value: []const u8) ?u64 {
                const secs = std.fmt.parseInt(u64, std.mem.trim(u8, value, " \t"), 10) catch return null;
                return std.math.mul(u64, secs, std.time.ms_per_s) catch 30_000;
            }

            fn backoffOld(rand: std.Random, attempt: usize) u64 {
                const base = @as(u64, 500) *| (@as(u64, 1) << @intCast(@min(attempt, 4)));
                return base +| rand.uintLessThan(u64, base / 2 + 1);
            }

            fn pauseOld(sleep: Sleep, ms: u64) bool {
                var left = ms;
                while (left > 0) {
                    const step: u64 = @min(left, 100);
                    sleep(step * std.time.ns_per_ms);
                    left -= step;
                    if (driver.aborting()) return false;
                }
                return true;
            }

            fn retryOld(rand: std.Random, sleep: Sleep, ctx: anytype, comptime attemptFn: anytype) anyerror!void {
                var slept: u64 = 0;
                var attempt: usize = 0;
                while (true) : (attempt += 1) {
                    var wait = backoffOld(rand, attempt);
                    const err = if (attemptFn(ctx)) |v| switch (v) {
                        .done => return,
                        .again => continue,
                        .failed => |f| blk: {
                            if (!(f.retriable orelse retriableOld(f.code))) return f.err;
                            wait = @max(wait, f.retry_after_ms orelse 0);
                            break :blk f.err;
                        },
                    } else |e| blk: {
                        if (!transientOld(e)) return e;
                        break :blk e;
                    };
                    if (attempt + 1 >= 5 or slept >= 30_000 or driver.aborting()) return err;
                    wait = @min(wait, 30_000 - slept);
                    if (!pauseOld(sleep, wait)) return err;
                    slept += wait;
                }
            }

            const Script = struct {
                codes: []const u16,
                calls: usize = 0,
                retry_after_ms: ?u64 = null,
                override: ?bool = null,

                var slept_ms: u64 = 0;
                var naps: usize = 0;
                var abort_at: usize = std.math.maxInt(usize);

                fn attempt(self: *Script) !Verdict {
                    const code = self.codes[@min(self.calls, self.codes.len - 1)];
                    self.calls += 1;
                    return switch (code) {
                        0 => .again,
                        1 => error.ConnectionResetByPeer,
                        2 => error.OutOfMemory,
                        3 => error.HttpConnectionClosing,
                        200 => .done,
                        else => .{ .failed = .{ .code = code, .err = error.Scripted, .retry_after_ms = self.retry_after_ms, .retriable = self.override } },
                    };
                }

                fn nap(ns: u64) void {
                    slept_ms += ns / std.time.ns_per_ms;
                    naps += 1;
                    if (naps >= abort_at) driver.requestAbort();
                }

                fn reset(abort_at_nap: usize) void {
                    slept_ms = 0;
                    naps = 0;
                    abort_at = abort_at_nap;
                    driver.resetAbort();
                }
            };
        };
    };
    defer driver.resetAbort();
    for ([_]u16{ 0, 1, 2, 3, 200, 403, 408, 429, 500, 501, 502, 503, 504 }) |c| try std.testing.expectEqual(Orig.Oracle.retriableOld(c), retriable(c));
    const errs = [_]anyerror{
        error.ConnectionRefused,      error.ConnectionResetByPeer, error.EndOfStream,  error.HttpConnectionClosing,
        error.ServerClosedConnection, error.OutOfMemory,           error.S3AuthFailed, error.S3Throttled,
        error.UnknownHostName,        error.TlsFailure,            error.Aborted,      error.ReadFailed,
    };
    for (errs) |e| try std.testing.expectEqual(Orig.Oracle.transientOld(e), transient(e));
    const afters = [_][]const u8{ "7", " 0 ", "\t120", "x", "", "-1", "1.5", "18446744073709551615", "99999999999999999999", "Wed, 21 Oct 2015 07:28:00 GMT" };
    for (afters) |v| try std.testing.expectEqual(Orig.Oracle.retryAfterOld(v), retryAfterMs(v));
    for (0..64) |seed| for (0..12) |attempt| {
        var a = std.Random.DefaultPrng.init(seed);
        var b = std.Random.DefaultPrng.init(seed);
        try std.testing.expectEqual(Orig.Oracle.backoffOld(a.random(), attempt), (Policy{ .rand = b.random() }).backoffMs(attempt));
    };

    const scripts = [_][]const u16{
        &.{200},                &.{503},                             &.{ 500, 429, 1, 502, 504, 200 },
        &.{ 1, 408, 3, 200 },   &.{ 403, 200 },                      &.{ 2, 200 },
        &.{ 0, 200 },           &.{ 0, 0, 503, 200 },                &.{ 501, 200 },
        &.{ 3, 3, 3, 3, 3, 3 }, &.{ 0, 0, 0, 0, 0, 0, 0, 503, 200 },
    };
    const aborts = [_]usize{ std.math.maxInt(usize), 1, 3 };
    for (aborts) |abort_at| for ([_]?bool{ null, true, false }) |override| for ([_]?u64{ null, 0, 900, 3_600_000 }) |after| for (scripts) |codes| for (0..3) |seed| {
        var pa = std.Random.DefaultPrng.init(seed);
        Orig.Oracle.Script.reset(abort_at);
        var mine = Orig.Oracle.Script{ .codes = codes, .retry_after_ms = after, .override = override };
        const r1 = retry(.{ .rand = pa.random(), .sleep = Orig.Oracle.Script.nap }, &mine, Orig.Oracle.Script.attempt);
        const slept1 = Orig.Oracle.Script.slept_ms;
        const naps1 = Orig.Oracle.Script.naps;

        var pb = std.Random.DefaultPrng.init(seed);
        Orig.Oracle.Script.reset(abort_at);
        var theirs = Orig.Oracle.Script{ .codes = codes, .retry_after_ms = after, .override = override };
        const r2 = Orig.Oracle.retryOld(pb.random(), Orig.Oracle.Script.nap, &theirs, Orig.Oracle.Script.attempt);

        try std.testing.expectEqual(theirs.calls, mine.calls);
        try std.testing.expectEqual(Orig.Oracle.Script.slept_ms, slept1);
        try std.testing.expectEqual(Orig.Oracle.Script.naps, naps1);
        if (r2) |_| try r1 else |e| try std.testing.expectError(e, r1);
    };
}

test "exchange surfaces ETag, Retry-After and the body, and a reset is a transient failure" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var srv: FakeServer = undefined;
    try srv.start(&.{
        null,
        FakeServer.reply("503 Slow Down", "Retry-After: 3\r\n", ""),
        FakeServer.reply("200 OK", "ETag: \"abc\"\r\n", "hello"),
    });
    defer srv.stop();
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    const url = try srv.url(a, "/k");

    if (exchange(a, &client, .{ .method = .GET, .url = url })) |_| {
        return error.TestExpectedError;
    } else |e| try std.testing.expect(transient(e));
    const busy = try exchange(a, &client, .{ .method = .GET, .url = url });
    try std.testing.expectEqual(@as(u16, 503), busy.code);
    try std.testing.expectEqual(@as(?u64, 3000), busy.retry_after_ms);
    const ok = try exchange(a, &client, .{ .method = .PUT, .url = url, .payload = "body!" });
    try std.testing.expectEqual(@as(u16, 200), ok.code);
    try std.testing.expectEqualStrings("\"abc\"", ok.etag);
    try std.testing.expectEqualStrings("hello", ok.body);
    try std.testing.expectEqualStrings("PUT /k HTTP/1.1", srv.line(2));
}

test "listPages follows the continuation marker and stops on the page without one" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const Pages = struct {
        markers: std.array_list.Managed([]const u8),
        fn page(self: *@This(), marker: []const u8) ![]const u8 {
            try self.markers.append(marker);
            if (marker.len == 0)
                return "<Blobs><Blob><Name>p/a.csv</Name></Blob><Blob><Name>p/b.csv</Name></Blob></Blobs><NextMarker>2!abc</NextMarker>";
            if (std.mem.eql(u8, marker, "2!abc"))
                return "<Blobs><Blob><Name>p/c.csv</Name></Blob></Blobs><NextMarker />";
            return error.UnexpectedMarker;
        }
    };
    var pages = Pages{ .markers = std.array_list.Managed([]const u8).init(a) };
    const names = try listPages(a, azure.list_spec, &pages, Pages.page);
    try std.testing.expectEqual(@as(usize, 3), names.len);
    try std.testing.expectEqualStrings("p/a.csv", names[0].name);
    try std.testing.expectEqualStrings("p/c.csv", names[2].name);
    try std.testing.expectEqual(@as(usize, 2), pages.markers.items.len);
    try std.testing.expectEqualStrings("", pages.markers.items[0]);
    try std.testing.expectEqualStrings("2!abc", pages.markers.items[1]);

    var bad = Pages{ .markers = std.array_list.Managed([]const u8).init(a) };
    const Broken = struct {
        fn page(_: *Pages, _: []const u8) ![]const u8 {
            return error.S3AuthFailed;
        }
    };
    try std.testing.expectError(error.S3AuthFailed, listPages(a, s3.list_spec, &bad, Broken.page));
}

test "find dispatches on the scheme alone" {
    try std.testing.expect(find("az://a/c/f.csv") == &azure.provider);
    try std.testing.expect(find("s3://b/k.csv") == &s3.provider);
    try std.testing.expect(find("https://x/y.csv") == null);
    try std.testing.expect(find("/tmp/f.csv") == null);
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectError(Error.NotObjectUrl, parse(ar.allocator(), "/tmp/f.csv"));
}

test "a redirect resolves against its sender, and headers follow only within one origin" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("https://h.io/x/b?q=1", try resolveLocation(a, "https://h.io/x/a?z=2", "b?q=1"));
    try std.testing.expectEqualStrings("https://h.io/b", try resolveLocation(a, "https://h.io/x/a", "/b"));
    try std.testing.expectEqualStrings("https://cdn.io/b", try resolveLocation(a, "https://h.io/x/a", "//cdn.io/b"));
    try std.testing.expectEqualStrings("http://e.io/", try resolveLocation(a, "https://h.io/x/a", "http://e.io/"));
    try std.testing.expect(sameOrigin("https://H.io/a", "https://h.io/b?c"));
    try std.testing.expect(!sameOrigin("https://h.io/a", "http://h.io/a"));
    try std.testing.expect(!sameOrigin("https://h.io/a", "https://h.io:8443/a"));
    try std.testing.expect(!sameOrigin("https://h.io/a", "https://evil.io/a"));
}

test "a redirect to another host drops the request's headers; one within the origin keeps them" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var other: FakeServer = undefined;
    try other.start(&.{FakeServer.reply("200 OK", "", "far")});
    defer other.stop();
    const away = try msgfmt.allocPrint(a, "HTTP/1.1 302 Found\r\nlocation: {s}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", .{try other.url(a, "/x")});
    var home: FakeServer = undefined;
    try home.start(&.{ FakeServer.reply("302 Found", "location: /next\r\n", ""), FakeServer.reply("200 OK", "", "near"), away });
    defer home.stop();
    var client = http_client.initClient(std.testing.allocator);
    defer client.deinit();
    const auth = [_]std.http.Header{.{ .name = "Authorization", .value = "Bearer s3cret" }};
    const near = try exchange(a, &client, .{ .method = .GET, .url = try home.url(a, "/a"), .headers = &auth });
    try std.testing.expectEqualStrings("near", near.body);
    try std.testing.expect(std.mem.indexOf(u8, home.headOf(1), "s3cret") != null);
    const far = try exchange(a, &client, .{ .method = .GET, .url = try home.url(a, "/b"), .headers = &auth });
    try std.testing.expectEqualStrings("far", far.body);
    try std.testing.expect(std.mem.indexOf(u8, other.headOf(0), "s3cret") == null);
}

test "exchange stops a body at max_body" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var srv: FakeServer = undefined;
    try srv.start(&.{
        FakeServer.reply("200 OK", "", "x" ** 100),
        FakeServer.reply("200 OK", "", "x" ** 100),
    });
    defer srv.stop();
    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    const url = try srv.url(a, "/k");

    try std.testing.expectError(error.HttpBodyTooLarge, exchange(a, &client, .{ .method = .GET, .url = url, .max_body = 99 }));
    const ok = try exchange(a, &client, .{ .method = .GET, .url = url, .max_body = 100 });
    try std.testing.expectEqual(@as(usize, 100), ok.body.len);
}

test "an HTTP date reads as milliseconds since the epoch; anything else as null" {
    try std.testing.expectEqual(@as(?i64, 1445412480000), httpDateMs("Wed, 21 Oct 2015 07:28:00 GMT"));
    try std.testing.expectEqual(@as(?i64, 0), httpDateMs("Thu, 01 Jan 1970 00:00:00 GMT"));
    try std.testing.expect(httpDateMs("yesterday") == null);
    try std.testing.expect(httpDateMs("Wed, 21 Foo 2015 07:28:00 GMT") == null);
}

test "a 204 with no length, its connection kept open, is answered at once: it has no body to wait for" {
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var listener = try http_fake.listen(16);
    defer listener.deinit();
    http_fake.hang_released.store(false, .seq_cst);
    const th = try std.Thread.spawn(.{}, http_fake.answerThenHold, .{ &listener, @as([]const u8, "HTTP/1.1 204 No Content\r\nServer: x\r\n\r\n") });
    defer th.join();
    defer http_fake.hang_released.store(true, .seq_cst);

    var client = HttpClient{ .allocator = std.heap.page_allocator, .io_timeout_s = 4 };
    defer client.deinit();
    var location: ?[]const u8 = null;
    const url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}/bucket/key", .{listener.listen_address.getPort()});
    const started = std.time.milliTimestamp();
    const r = try exchangeOnce(a, &client, .{ .method = .DELETE, .url = url }, &location);
    try std.testing.expectEqual(@as(u16, 204), r.code);
    try std.testing.expect(std.time.milliTimestamp() - started < 2_000);
}

test "a request whose connection is lost says how, in a name the retries and the run both take for passing" {
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cut = "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\nhalf of it";
    const Lost = enum { closed, reset, silent, silent_body };
    for ([_]struct { Lost, anyerror }{
        .{ .closed, error.ServerClosedConnection },
        .{ .reset, error.ConnectionResetByPeer },
        .{ .silent, error.ConnectionTimedOut },
        .{ .silent_body, error.ConnectionTimedOut },
    }) |c| {
        var client = HttpClient{ .allocator = std.heap.page_allocator, .io_timeout_s = 1 };
        defer client.deinit();
        var location: ?[]const u8 = null;
        const got = if (c[0] == .reset) blk: {
            var srv: http_fake.FakeServer = undefined;
            try srv.start(&.{null});
            defer srv.stop();
            break :blk exchangeOnce(a, &client, .{ .method = .GET, .url = try srv.url(a, "/k") }, &location);
        } else blk: {
            var listener = try http_fake.listen(16);
            defer listener.deinit();
            http_fake.hang_released.store(c[0] == .closed, .seq_cst);
            const th = if (c[0] == .silent_body)
                try std.Thread.spawn(.{}, http_fake.answerThenHold, .{ &listener, @as([]const u8, cut) })
            else
                try std.Thread.spawn(.{}, http_fake.serveThenHang, .{ &listener, @as([]const []const u8, &.{}) });
            defer th.join();
            defer http_fake.hang_released.store(true, .seq_cst);
            break :blk exchangeOnce(a, &client, .{ .method = .GET, .url = try http_fake.urlOf(a, &listener, "/k") }, &location);
        };
        errdefer std.debug.print("{t}\n", .{c[0]});
        try std.testing.expectError(c[1], got);
        try std.testing.expect(transient(c[1]) and netconn.transientRun(c[1]));
    }
}

test "a store that accepts a request and never answers fails it after the client's io timeout instead of hanging" {
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var listener = try http_fake.listen(16);
    defer listener.deinit();
    http_fake.hang_released.store(false, .seq_cst);
    const th = try std.Thread.spawn(.{}, http_fake.serveThenHang, .{ &listener, @as([]const []const u8, &.{}) });
    defer th.join();
    defer http_fake.hang_released.store(true, .seq_cst);

    var client = HttpClient{ .allocator = std.heap.page_allocator, .io_timeout_s = 1 };
    defer client.deinit();
    var location: ?[]const u8 = null;
    const url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}/bucket/key", .{listener.listen_address.getPort()});
    const started = std.time.milliTimestamp();
    try std.testing.expect(std.meta.isError(exchangeOnce(a, &client, .{ .method = .GET, .url = url }, &location)));
    try std.testing.expect(std.time.milliTimestamp() - started < 5_000);
}
