//! A file's bytes read by range, wherever it is: in memory, a local file, or ranged
//! reads over HTTP, an object store, SFTP or SMB. A range past the end is
//! `error.ByteRangeOutOfFile`. Parquet reads its footer and column chunks this way,
//! and `read_bytes` any range a query names.

const http_client = @import("../net/http_client.zig");
const objstore = @import("../store/objstore.zig");
const copies = @import("../store/copies.zig");
const scheme = @import("../store/scheme.zig");
const http_fake = @import("../testing/http_fake.zig");
const sftp = @import("../store/sftp.zig");
const smb = @import("../store/smb.zig");
const std = @import("std");
const platform = @import("../base/platform.zig");
const driver = @import("../exec/driver.zig");
const explain = @import("../exec/eval/support.zig").explain;
const HttpClient = @import("../net/http_std.zig");
const msgfmt = @import("../base/msgfmt.zig");
const testing = std.testing;

/// Whether `path` is read over HTTP: a URL or an object-store path.
pub fn isRemote(path: []const u8) bool {
    return scheme.of(path).has(.http_ranged);
}

/// Whether `Bytes.open` reads `path`, a file or a folder's files, by ranged requests
/// over a network: not one that this run reads from its local copy (`store/copies.zig`).
pub fn overNetwork(path: []const u8) bool {
    return (sftp.isUrl(path) or smb.isUrl(path) or isRemote(path)) and !copies.serves(path);
}

/// Whether `len` bytes at `off` lie within `total`, without the sum that a huge
/// offset from a file's own header would wrap.
pub fn fits(off: u64, len: u64, total: u64) bool {
    return off <= total and len <= total - off;
}

/// `Bytes.open` as the ranged-file opener `exec/driver.zig` reads `read_bytes` and
/// `file_size` through, which the run installs.
pub fn openRanged(arena: std.mem.Allocator, path: []const u8) anyerror!driver.RangedFile {
    const b = try arena.create(Bytes);
    b.* = try Bytes.open(arena, path);
    return .{ .ptr = b, .vtable = &ranged_vtable };
}

const ranged_vtable = driver.RangedFile.VTable{ .size = rangedSize, .range = rangedRange, .close = rangedClose };

fn rangedSize(p: *anyopaque) u64 {
    const b: *Bytes = @ptrCast(@alignCast(p));
    return b.size();
}

fn rangedRange(p: *anyopaque, arena: std.mem.Allocator, off: u64, len: usize) anyerror![]const u8 {
    const b: *Bytes = @ptrCast(@alignCast(p));
    return b.range(arena, off, len);
}

fn rangedClose(p: *anyopaque) void {
    const b: *Bytes = @ptrCast(@alignCast(p));
    b.close();
}

/// The version of a file an open found: its ETag over HTTP, elsewhere when it was
/// last written, and a local file's inode. An open `as` a version refuses any other
/// (`error.FileChanged`), and every ranged answer is held to the first one's, as a
/// file replaced halfway through would else give rows of both. What is null is not
/// compared: a length out of a table's log says nothing of the version.
pub const Version = struct {
    size: u64,
    etag: ?[]const u8 = null,
    written: ?i128 = null,
    inode: std.fs.File.INode = 0,

    pub fn sized(n: ?u64) ?Version {
        return .{ .size = n orelse return null };
    }

    pub fn dupe(self: Version, arena: std.mem.Allocator) !Version {
        var out = self;
        if (self.etag) |t| out.etag = try arena.dupe(u8, t);
        return out;
    }

    fn refuse(self: Version, now: Version, path: []const u8) !void {
        const was = self.written orelse return;
        const is = now.written orelse return;
        if (was != is or self.inode != now.inode or self.size != now.size) return changed(path);
    }
};

fn changed(path: []const u8) anyerror {
    var buf: [1024]u8 = undefined;
    return explain(error.FileChanged, msgfmt.clipPrint(&buf, "`{s}` was replaced while it was read, so its rows would be of two versions; run it again", .{path}));
}

pub const Bytes = union(enum) {
    memory: []const u8,
    file: struct { f: std.fs.File, version: Version },
    remote: platform.Net(*Remote),
    sftp: platform.Net(*sftp.File),
    smb: platform.Net(*smb.File),

    pub fn open(arena: std.mem.Allocator, path: []const u8) !Bytes {
        return openAs(arena, path, null);
    }

    /// `open` of a file an earlier open found to be `was`, and refused as another
    /// (`Version`); an HTTP file is then not asked for its size again.
    pub fn openAs(arena: std.mem.Allocator, path: []const u8, was: ?Version) !Bytes {
        if (try openCopy(arena, path, was)) |b| return b;
        if (sftp.isUrl(path) or smb.isUrl(path) or isRemote(path)) {
            if (comptime !platform.net) return error.NetworkNotBuiltIn;
            if (!sftp.isUrl(path) and !smb.isUrl(path)) return .{ .remote = Remote.openAs(arena, path, was) catch |e| return orCopy(arena, path, was, e) };
            const b: Bytes = if (sftp.isUrl(path)) .{ .sftp = try sftp.File.open(arena, path) } else .{ .smb = try smb.File.open(arena, path) };
            errdefer b.close();
            if (was) |w| try w.refuse(b.version(), path);
            return b;
        }
        const f = try std.fs.cwd().openFile(path, .{});
        errdefer f.close();
        const st = try f.stat();
        const now = Version{ .size = st.size, .written = st.mtime, .inode = st.inode };
        if (was) |w| try w.refuse(now, path);
        return .{ .file = .{ .f = f, .version = now } };
    }

    /// `openAs` for a reader that starts at the file's end (`Remote.openEnd`).
    pub fn openEnd(arena: std.mem.Allocator, path: []const u8, was: ?Version) !Bytes {
        if (comptime !platform.net) return openAs(arena, path, was);
        if (!isRemote(path)) return openAs(arena, path, was);
        if (try openCopy(arena, path, was)) |b| return b;
        return .{ .remote = Remote.openEnd(arena, path, was) catch |e| return orCopy(arena, path, was, e) };
    }

    /// The object at `path` from its local copy, where the run reads it there
    /// (`store/copies.zig`); null where it reads the source, as when the copy's file is
    /// gone. An object a copied folder lacks is missing, as its store would say.
    fn openCopy(arena: std.mem.Allocator, path: []const u8, was: ?Version) !?Bytes {
        const c = switch (copies.find(arena, path)) {
            .source => return null,
            .missing => return objstore.missing(path),
            .copy => |x| x,
        };
        const f = std.fs.cwd().openFile(c.local, .{}) catch return null;
        errdefer f.close();
        const st = try f.stat();
        if (st.size != c.size) {
            f.close();
            return null;
        }
        const now = Version{ .size = st.size, .etag = objstore.bareTag(c.etag), .written = st.mtime, .inode = st.inode };
        if (was) |w| try w.refuse(now, path);
        return .{ .file = .{ .f = f, .version = now } };
    }

    /// The last copy of `path`, however old, once its source failed with `e` as one that
    /// cannot be reached does; else `e`.
    fn orCopy(arena: std.mem.Allocator, path: []const u8, was: ?Version, e: anyerror) !Bytes {
        if (copies.fallback(path, e)) if (try openCopy(arena, path, was)) |b| return b;
        return e;
    }

    /// Another reader of the same version of the file, for any thread, with its own
    /// `close`: over the bytes in memory, a remote file's rest over requests of its
    /// own. Null when it needs a source of its own (`openAs`).
    pub fn share(self: Bytes, arena: std.mem.Allocator) !?Bytes {
        return switch (self) {
            .memory => self,
            .remote => |r| .{ .remote = try r.share(arena) orelse return null },
            else => null,
        };
    }

    /// All of the file at `path`, over HTTP in one request.
    pub fn readAll(arena: std.mem.Allocator, path: []const u8) ![]const u8 {
        if (comptime platform.net) if (isRemote(path) and !copies.serves(path)) return Remote.readAll(arena, path) catch |e| {
            const b = try orCopy(arena, path, null, e);
            defer b.close();
            return b.range(arena, 0, std.math.cast(usize, b.size()) orelse return error.FileTooBig);
        };
        const b = try open(arena, path);
        defer b.close();
        return b.range(arena, 0, std.math.cast(usize, b.size()) orelse return error.FileTooBig);
    }

    /// What the file is so far known to be, for a later `openAs`.
    pub fn version(self: Bytes) Version {
        return switch (self) {
            .memory => |m| .{ .size = m.len },
            .file => |x| x.version,
            .remote => |r| .{ .size = r.total, .etag = r.etag },
            .sftp => |f| .{ .size = f.size, .written = f.written },
            .smb => |f| .{ .size = f.size, .written = f.written },
        };
    }

    /// Whether each read is a request over a network, so a reader should ask for
    /// few large ranges rather than many small ones.
    pub fn coalesces(self: Bytes) bool {
        return switch (self) {
            .memory, .file => false,
            .remote => |r| !r.whole,
            .sftp, .smb => true,
        };
    }

    /// Whether every byte has come over the network already: a small file's with its
    /// end, any file's from a server that answers a range with all of it.
    pub fn arrived(self: Bytes) bool {
        return switch (self) {
            .remote => |r| r.whole,
            else => false,
        };
    }

    /// The bytes of it kept in memory for its readers.
    pub fn held(self: Bytes) u64 {
        return if (self == .remote) self.remote.here.len else 0;
    }

    pub fn size(self: Bytes) u64 {
        return self.version().size;
    }

    /// Owned by `arena` for file and remote sources, borrowed for memory; read-only.
    pub fn range(self: Bytes, arena: std.mem.Allocator, off: u64, len: usize) ![]const u8 {
        switch (self) {
            .memory => |m| {
                if (!fits(off, len, m.len)) return error.ByteRangeOutOfFile;
                return m[@intCast(off)..][0..len];
            },
            .file => |x| {
                if (!fits(off, len, x.version.size)) return error.ByteRangeOutOfFile;
                const buf = try arena.alloc(u8, len);
                const n = try x.f.preadAll(buf, off);
                if (n != len) return error.ByteRangeOutOfFile;
                return buf;
            },
            .remote => |r| {
                if (!fits(off, len, r.total)) return error.ByteRangeOutOfFile;
                return r.read(arena, off, len);
            },
            .sftp => |f| {
                if (!fits(off, len, f.size)) return error.ByteRangeOutOfFile;
                return f.read(arena, off, len) catch |e| switch (e) {
                    error.EndOfStream => error.ByteRangeOutOfFile,
                    else => e,
                };
            },
            .smb => |f| {
                if (!fits(off, len, f.size)) return error.ByteRangeOutOfFile;
                return f.read(arena, off, len) catch |e| switch (e) {
                    error.EndOfStream => error.ByteRangeOutOfFile,
                    else => e,
                };
            },
        }
    }

    pub fn close(self: Bytes) void {
        switch (self) {
            .memory => {},
            .file => |x| x.f.close(),
            .remote => |r| r.close(),
            .sftp => |f| f.close(),
            .smb => |f| f.close(),
        }
    }
};

/// How much of its end an open asks for when that is what is read first: a Parquet
/// footer or an archive's directory nearly always, and a small file whole.
pub const end_len = 512 << 10;

pub const Remote = struct {
    arena: std.mem.Allocator,
    client: *HttpClient,
    url: []const u8,
    /// The path as the script names it.
    path: []const u8 = "",
    object: ?objstore.Object = null,
    total: u64,
    /// The ETag every answer must carry, once one has.
    etag: ?[]const u8 = null,
    /// The bytes already here, those from `here_from` on: the file's end, or all of
    /// it once `whole`. They live in `mem`, or in that of the reader `from`, the first
    /// of those that share them, which stays open for the others.
    here: []const u8 = "",
    here_from: u64 = 0,
    whole: bool = false,
    mem: std.heap.ArenaAllocator = .init(platform.gpa),
    from: ?*Remote = null,
    readers: std.atomic.Value(u32) = .init(1),
    /// The client in place of the shared one after a failed TLS handshake.
    own: ?*HttpClient = null,
    sleep: objstore.Sleep = std.Thread.sleep,

    /// Sizes the object by HEAD; without a length it fetches the whole object once.
    pub fn open(arena: std.mem.Allocator, path: []const u8) !*Remote {
        return openAs(arena, path, null);
    }

    /// `open` of the version `was`, taking its size rather than asking for it.
    pub fn openAs(arena: std.mem.Allocator, path: []const u8, was: ?Version) !*Remote {
        const self = try init(arena, path, was);
        errdefer self.close();
        if (was == null) try self.measure(arena);
        self.settle();
        return self;
    }

    /// `openAs` with the file's last `end_len` bytes, in one request where its length
    /// can come with them: a range counted from the end, which a few servers do not
    /// read so and are then asked for the length first.
    pub fn openEnd(arena: std.mem.Allocator, path: []const u8, was: ?Version) !*Remote {
        const self = try init(arena, path, was);
        errdefer self.close();
        defer self.settle();
        if (was == null) {
            if ((if (self.object) |o| o.provider.suffix_ranges else true) and try self.fetchSuffix()) return self;
            try self.measure(arena);
        }
        const n: usize = @intCast(@min(self.total, end_len));
        if (self.whole or n == 0) return self;
        const end = try self.read(self.mem.allocator(), self.total - n, n);
        if (!self.whole) self.keep(end, self.total - n);
        return self;
    }

    fn init(arena: std.mem.Allocator, path: []const u8, was: ?Version) !*Remote {
        const self = try arena.create(Remote);
        self.* = .{ .arena = arena, .client = undefined, .url = path, .path = path, .total = 0 };
        if (was) |w| {
            self.total = w.size;
            self.etag = w.etag;
        }
        if (objstore.isUrl(path)) {
            const o = try objstore.parse(arena, path);
            self.object = o;
            self.url = o.url;
        }
        self.client = if (was == null and copies.spare(path)) http_client.brief() else http_client.shared();
        return self;
    }

    /// Has a reader now open wait for its bytes as long as any does: a copy cannot take
    /// over from it any more.
    fn settle(self: *Remote) void {
        if (self.own == null) self.client = http_client.shared();
    }

    pub fn close(self: *Remote) void {
        if (self.readers.fetchSub(1, .acq_rel) != 1) return;
        if (self.own) |c| c.deinit();
        self.mem.deinit();
        if (self.from) |r| r.close();
    }

    /// Another reader of the same version, over the bytes that came with the first and
    /// its client, whether or not this one is closed; null once all are.
    fn share(self: *Remote, arena: std.mem.Allocator) !?*Remote {
        const r = self.from orelse self;
        var k = r.readers.load(.acquire);
        while (k != 0) k = r.readers.cmpxchgWeak(k, k + 1, .acq_rel, .acquire) orelse break else return null;
        errdefer r.close();
        const n = try arena.create(Remote);
        n.* = .{
            .arena = arena,
            .client = r.client,
            .url = r.url,
            .path = r.path,
            .object = r.object,
            .total = r.total,
            .etag = r.etag,
            .here = r.here,
            .here_from = r.here_from,
            .whole = r.whole,
            .from = r,
        };
        return n;
    }

    fn keep(self: *Remote, bytes: []const u8, from: u64) void {
        self.here = bytes;
        self.here_from = from;
        self.whole = from == 0;
    }

    pub fn readAll(arena: std.mem.Allocator, path: []const u8) ![]const u8 {
        const self = try init(arena, path, null);
        defer self.close();
        return self.fetchWhole(arena);
    }

    fn fetchWhole(self: *Remote, arena: std.mem.Allocator) ![]const u8 {
        const res = try self.send(arena, .GET, "", null);
        if (res.code != 200) return self.statusError(res.code, res.body);
        try self.sameVersion(res);
        return res.body;
    }

    fn measure(self: *Remote, arena: std.mem.Allocator) !void {
        if (self.contentLength(arena)) |n| {
            self.total = n;
        } else |e| {
            if (objstore.transient(e)) return e;
            const body = try self.fetchWhole(self.mem.allocator());
            self.keep(body, 0);
            self.total = body.len;
        }
    }

    /// Asks for the end and learns the length with it; false when the server answers
    /// with anything else, its body then not read past `end_len`.
    fn fetchSuffix(self: *Remote) !bool {
        const range = std.fmt.comptimePrint("bytes=-{d}", .{end_len});
        const res = self.send(self.mem.allocator(), .GET, range, end_len) catch |e| return if (e == error.HttpBodyTooLarge) false else e;
        switch (res.code) {
            200 => {
                self.total = res.body.len;
                self.keep(res.body, 0);
            },
            206 => {
                const r = res.range orelse return false;
                const n = r.total orelse return false;
                if (r.to +| 1 != n or r.from +| res.body.len != n) return false;
                self.total = n;
                self.keep(res.body, r.from);
            },
            401, 403, 404 => return self.statusError(res.code, res.body),
            else => return false,
        }
        try self.sameVersion(res);
        return true;
    }

    /// `len` bytes from `off` when they are here already, borrowed until `close`. All
    /// of a `whole` file is, and nothing past its real length, which may disagree with
    /// a HEAD's.
    pub fn held(self: *const Remote, off: u64, len: usize) !?[]const u8 {
        if (off < self.here_from or !fits(off - self.here_from, len, self.here.len))
            return if (self.whole) error.ByteRangeOutOfFile else null;
        return self.here[@intCast(off - self.here_from)..][0..len];
    }

    pub fn read(self: *Remote, arena: std.mem.Allocator, off: u64, len: usize) ![]const u8 {
        if (len == 0) return "";
        if (try self.held(off, len)) |b| return arena.dupe(u8, b);

        const hdr = try msgfmt.allocPrint(arena, "bytes={d}-{d}", .{ off, off + len - 1 });
        const res = try self.send(arena, .GET, hdr, null);
        switch (res.code) {
            206 => {
                try self.sameVersion(res);
                if (res.body.len != len) return error.ByteRangeOutOfFile;
                return res.body;
            },
            200 => {
                try self.sameVersion(res);
                const own = self.mem.allocator();
                self.keep(if (arena.ptr == own.ptr) res.body else try own.dupe(u8, res.body), 0);
                return self.read(arena, off, len);
            },
            else => return self.statusError(res.code, res.body),
        }
    }

    /// Holds an answer to the version the ones before it were of: by the file's length
    /// where a 206 gives it, and by its ETag, weak or strong. The first to carry an
    /// ETag names the version.
    pub fn sameVersion(self: *Remote, res: objstore.Response) !void {
        if (res.range) |r| if (r.total) |n| if (n != self.total) return changed(self.path);
        if (res.etag.len == 0) return;
        const tag = objstore.bareTag(res.etag);
        const was = self.etag orelse {
            self.etag = try self.arena.dupe(u8, tag);
            return;
        };
        if (!std.mem.eql(u8, was, tag)) return changed(self.path);
    }

    /// A failed TLS handshake is retried once on a client of the reader's own, its CA
    /// bundle repaired.
    fn send(
        self: *Remote,
        arena: std.mem.Allocator,
        method: std.http.Method,
        range_hdr: []const u8,
        max_body: ?usize,
    ) !objstore.Response {
        return self.retrying(arena, method, range_hdr, max_body) catch |e| switch (e) {
            error.TlsInitializationFailed => {
                if (self.own != null) return e;
                const c = try self.arena.create(HttpClient);
                c.* = http_client.repaired(platform.gpa, self.url) orelse return e;
                self.own = c;
                self.client = c;
                return self.retrying(arena, method, range_hdr, max_body);
            },
            else => e,
        };
    }

    /// Replays a transport failure or transient status under the object-store retry
    /// policy, signing each attempt afresh; any other status is the caller's to read.
    /// Each attempt has its own buffer, so a failed one's partial body is never
    /// prepended to the next.
    fn retrying(
        self: *Remote,
        arena: std.mem.Allocator,
        method: std.http.Method,
        range_hdr: []const u8,
        max_body: ?usize,
    ) !objstore.Response {
        var out: objstore.Response = undefined;
        var prng = objstore.jitterPrng();
        const Ctx = struct { r: *Remote, arena: std.mem.Allocator, method: std.http.Method, range_hdr: []const u8, max_body: ?usize, out: *objstore.Response };
        objstore.retry(.{ .rand = prng.random(), .sleep = self.sleep, .max_attempts = self.client.read_tries }, Ctx{
            .r = self,
            .arena = arena,
            .method = method,
            .range_hdr = range_hdr,
            .max_body = max_body,
            .out = &out,
        }, struct {
            fn attempt(c: Ctx) !objstore.Verdict {
                const extra = try c.r.headers(c.arena, c.method, c.range_hdr);
                const resp = try objstore.exchange(c.arena, c.r.client, .{ .method = c.method, .url = c.r.url, .headers = extra, .identity = true, .max_body = c.max_body });
                c.out.* = resp;
                if (objstore.retriable(resp.code)) return resp.failed(c.r.statusError(resp.code, resp.body));
                return .done;
            }
        }.attempt) catch |e| return if (e == error.HttpBodyTruncated) http_client.brokeOff(self.path, e) else e;
        return out;
    }

    pub fn headers(
        self: *Remote,
        arena: std.mem.Allocator,
        method: std.http.Method,
        range_hdr: []const u8,
    ) ![]const std.http.Header {
        if (self.object) |o| {
            const verb = if (method == .HEAD) "HEAD" else "GET";
            return o.requestHeaders(arena, verb, range_hdr);
        }
        if (range_hdr.len == 0) return &.{};
        return arena.dupe(std.http.Header, &.{.{ .name = "Range", .value = range_hdr }});
    }

    fn contentLength(self: *Remote, arena: std.mem.Allocator) !u64 {
        const r = try self.send(arena, .HEAD, "", null);
        if (r.code != 200) return error.HeadUnsupported;
        const n = r.content_length orelse return error.HeadUnsupported;
        try self.sameVersion(r);
        return n;
    }

    pub fn statusError(self: *Remote, code: u16, body: []const u8) anyerror {
        if (self.object) |o| return o.statusToError(code, body);
        return http_client.statusError(code);
    }
};

test "remote paths are recognised, local ones left alone" {
    try testing.expect(isRemote("https://host/a.parquet"));
    try testing.expect(isRemote("http://host/a.parquet"));
    try testing.expect(isRemote("az://acct/ctr/a.parquet"));
    try testing.expect(!isRemote("/data/a.parquet"));
    try testing.expect(!isRemote("a.parquet"));
}

test "an HTTP:// URL in capitals is fetched, not opened as a local file" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var srv: http_fake.RangeServer = undefined;
    try srv.start("0123456789", false);
    defer srv.stop();
    const lower = try srv.url(a, "/x.parquet");
    const url = try std.mem.concat(a, u8, &.{ "HTTP", lower["http".len..] });
    try testing.expect(isRemote(url));
    const r = try Remote.open(a, url);
    try testing.expectEqual(@as(u64, 10), r.total);
    try testing.expectEqualStrings("3456", try r.read(a, 3, 4));
}

test "a remote file replaced between two reads is refused by its ETag, or by its size where the server gives none" {
    for ([_]bool{ true, false }) |tagged| {
        var ar = std.heap.ArenaAllocator.init(testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var srv: http_fake.RangeServer = undefined;
        try srv.start("0123456789", false);
        defer srv.stop();
        srv.tagged = tagged;
        srv.later = if (tagged) "abcdefghij" else "abcdefghijk";
        srv.swap_at = 2;
        const b = try Bytes.open(a, try srv.url(a, "/x.parquet"));
        defer b.close();
        try testing.expectEqualStrings("3456", try b.range(a, 3, 4));
        try testing.expectError(error.FileChanged, b.range(a, 3, 4));
    }
}

test "a file opened at its end costs one request: the end, the length and the version" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const data = try a.alloc(u8, end_len + 1000);
    for (data, 0..) |*x, i| x.* = @truncate(i *% 31 >> 3);
    var srv: http_fake.RangeServer = undefined;
    try srv.start(data, false);
    defer srv.stop();
    srv.tagged = true;
    const url = try srv.url(a, "/x.parquet");
    const b = try Bytes.openEnd(a, url, null);
    defer b.close();
    try testing.expectEqual(@as(u64, data.len), b.size());
    try testing.expect(b.version().etag != null and !b.arrived());
    try testing.expectEqualSlices(u8, data[1000..], try b.range(a, 1000, end_len));
    try testing.expectEqual(@as(usize, 1), srv.requests());
    try testing.expectEqualSlices(u8, data[990..1010], try b.range(a, 990, 20));
    try testing.expectEqual(@as(usize, 2), srv.requests());

    const known = try Bytes.openEnd(a, url, b.version());
    defer known.close();
    try testing.expectEqualSlices(u8, data[1000..], try known.range(a, 1000, end_len));
    try testing.expectEqual(@as(usize, 3), srv.requests());
    try testing.expectEqual(@as(usize, 0), srv.heads.load(.seq_cst));
}

test "files opened at one host take over each other's connection, and one the server closed is not sent a request" {
    const http_std = @import("../net/http_std.zig");
    for ([_]struct { per: usize, conns: usize }{ .{ .per = 8, .conns = 1 }, .{ .per = 2, .conns = 3 } }) |c| {
        var ar = std.heap.ArenaAllocator.init(testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var srv: http_fake.KeepServer = undefined;
        try srv.start(c.per);
        defer srv.stop();
        for (0..5) |i| {
            const b = try Bytes.openEnd(a, try srv.url(a, try std.fmt.allocPrint(a, "/{d}", .{i})), null);
            defer b.close();
            try testing.expectEqualStrings("x", try b.range(a, 0, 1));
            if (srv.count.load(.seq_cst) % c.per == 0) std.Thread.sleep(20 * std.time.ns_per_ms);
        }
        try testing.expectEqual(c.conns, srv.conns.load(.seq_cst));
        try testing.expectEqual(@as(usize, 5), srv.count.load(.seq_cst));
    }

    var srv: http_fake.KeepServer = undefined;
    try srv.start(8);
    defer srv.stop();
    var client = http_client.initClient(testing.allocator);
    defer client.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const url = try srv.url(a, "/x");
    _ = try objstore.exchange(a, &client, .{ .method = .GET, .url = url });
    const kept: *http_std.Connection = @alignCast(@fieldParentPtr("pool_node", client.connection_pool.free.first.?));
    try testing.expect(kept.usable(std.time.milliTimestamp()));
    try testing.expect(!kept.usable(std.time.milliTimestamp() + 61_000));

    var once: http_fake.KeepServer = undefined;
    try once.start(1);
    defer once.stop();
    for (0..3) |_| {
        _ = try objstore.exchange(a, &client, .{ .method = .GET, .url = try once.url(a, "/x") });
        std.Thread.sleep(20 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(usize, 3), once.conns.load(.seq_cst));

    var deaf: http_fake.KeepServer = undefined;
    try deaf.start(1);
    defer deaf.stop();
    deaf.deaf = true;
    for (0..3) |_| {
        const res = try objstore.exchange(a, &client, .{ .method = .GET, .url = try deaf.url(a, "/x") });
        try testing.expectEqualStrings("x", res.body);
    }
    try testing.expectEqual(@as(usize, 3), deaf.conns.load(.seq_cst));
}

test "a ranged answer cut short is asked for again, and one that never comes whole fails naming the file" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var data: [end_len + 5000]u8 = undefined;
    for (&data, 0..) |*b, i| b.* = @truncate(i *% 31);
    var srv: http_fake.RangeServer = undefined;
    try srv.start(&data, false);
    defer srv.stop();
    const url = try srv.url(a, "/x.parquet");
    const r = try Remote.init(a, url, null);
    defer r.close();
    r.sleep = noSleep;
    srv.cut.store(2, .seq_cst);
    try testing.expect(try r.fetchSuffix());
    try testing.expectEqual(@as(u64, data.len), r.total);
    try testing.expectEqual(@as(usize, 3), srv.requests());
    srv.cut.store(1, .seq_cst);
    try testing.expectEqualSlices(u8, data[7..4007], try r.read(a, 7, 4000));
    srv.cut.store(100, .seq_cst);
    try testing.expectError(error.HttpBodyTruncated, r.read(a, 7, 4000));
    const why = @import("../exec/eval.zig").takeFailure(error.HttpBodyTruncated).?;
    try testing.expect(std.mem.indexOf(u8, why, "/x.parquet`: the connection was lost before the whole file arrived") != null);
}

test "a small file comes whole with its end, for every reader that shares it; one server reads no suffix, another no range at all" {
    const small = "0123456789";
    const large = "0123456789" ** (end_len / 8);
    for ([_]struct { data: []const u8, ignore_range: bool, ignore_suffix: bool, opened: usize, whole: bool }{
        .{ .data = small, .ignore_range = false, .ignore_suffix = false, .opened = 1, .whole = true },
        .{ .data = small, .ignore_range = false, .ignore_suffix = true, .opened = 1, .whole = true },
        .{ .data = small, .ignore_range = true, .ignore_suffix = true, .opened = 1, .whole = true },
        .{ .data = large, .ignore_range = false, .ignore_suffix = true, .opened = 3, .whole = false },
        .{ .data = large, .ignore_range = true, .ignore_suffix = true, .opened = 3, .whole = true },
        .{ .data = "", .ignore_range = false, .ignore_suffix = false, .opened = 1, .whole = true },
    }) |c| {
        var ar = std.heap.ArenaAllocator.init(testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var srv: http_fake.RangeServer = undefined;
        try srv.start(c.data, c.ignore_range);
        defer srv.stop();
        srv.ignore_suffix = c.ignore_suffix;
        const b = try Bytes.openEnd(a, try srv.url(a, "/x"), null);
        try testing.expectEqual(c.opened, srv.requests());
        try testing.expectEqual(@as(u64, c.data.len), b.size());
        try testing.expectEqual(c.whole, b.arrived());
        const r = (try b.share(a)).?;
        b.close();
        try testing.expectEqual(c.whole, r.arrived());
        const end = @min(c.data.len, end_len);
        try testing.expectEqualStrings(c.data[c.data.len - end ..], try r.range(a, c.data.len - end, end));
        try testing.expectError(error.ByteRangeOutOfFile, r.range(a, 1, c.data.len));
        const last = (try r.share(a)).?;
        r.close();
        const again = (try r.share(a)).?;
        last.close();
        again.close();
        try testing.expect(try r.share(a) == null);
        try testing.expectEqual(c.opened, srv.requests());
    }
}

test "a file opened again as the version read before is refused once another is there" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var srv: http_fake.RangeServer = undefined;
    try srv.start("0123456789", false);
    defer srv.stop();
    srv.tagged = true;
    srv.later = "abcdefghij";
    srv.swap_at = 2;
    const url = try srv.url(a, "/x.parquet");
    const one = try Bytes.open(a, url);
    defer one.close();
    const two = try Bytes.openAs(a, url, one.version());
    defer two.close();
    try testing.expectEqualStrings("0", try two.range(a, 0, 1));
    const three = try Bytes.openAs(a, url, one.version());
    defer three.close();
    try testing.expectError(error.FileChanged, three.range(a, 0, 1));
    const sized = try Bytes.openAs(a, url, .sized(7));
    defer sized.close();
    try testing.expectError(error.FileChanged, sized.range(a, 0, 1));

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "x", .data = "0123456789" });
    const path = try tmp.dir.realpathAlloc(a, "x");
    const was = try Bytes.open(a, path);
    defer was.close();
    (try Bytes.openAs(a, path, was.version())).close();
    try tmp.dir.writeFile(.{ .sub_path = "y", .data = "abcdefghij" });
    try tmp.dir.rename("y", "x");
    try testing.expectError(error.FileChanged, Bytes.openAs(a, path, was.version()));
    (try Bytes.openAs(a, path, .{ .size = 3 })).close();
}

test "a Bytes range refuses to read past the end" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const src = Bytes{ .memory = "0123456789" };
    try testing.expectEqualStrings("234", try src.range(ar.allocator(), 2, 3));
    try testing.expectError(error.ByteRangeOutOfFile, src.range(ar.allocator(), 8, 5));
    try testing.expectEqual(@as(u64, 10), src.size());
}

test "a remote whole-body read refuses to slice past the body it was given" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var client = http_client.initClient(a);
    defer client.deinit();
    var r = Remote{
        .arena = a,
        .client = &client,
        .url = "http://example/x.parquet",
        .total = 100000,
        .here = "0123456789",
        .whole = true,
    };
    try testing.expectEqualStrings("234", try r.read(a, 2, 3));
    try testing.expectError(error.ByteRangeOutOfFile, r.read(a, 99992, 8));
    try testing.expectError(error.ByteRangeOutOfFile, r.read(a, 8, 5));
}

fn noSleep(_: u64) void {}

test "a ranged read replays a 503, a reset and a 504 before the 206" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        reply("503 Service Unavailable", "", ""),
        null,
        reply("504 Gateway Timeout", "", ""),
        reply("206 Partial Content", "content-range: bytes 2-5/100\r\n", "2345"),
        reply("404 Not Found", "", ""),
    });
    defer srv.stop();
    var client = HttpClient{ .allocator = testing.allocator };
    defer client.deinit();
    var r = Remote{ .arena = a, .client = &client, .url = try srv.url(a, "/x.parquet"), .total = 100, .sleep = noSleep };
    try testing.expectEqualStrings("2345", try r.read(a, 2, 4));
    try testing.expectEqual(@as(usize, 4), srv.requests());
    try testing.expectError(error.HttpNotFound, r.read(a, 2, 4));
    try testing.expectEqual(@as(usize, 5), srv.requests());
}

test "a ranged read replays a 408 and a 507, fails a 501 at once, and a 408 that outlasts the retries is busy" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        reply("408 Request Timeout", "", ""),
        reply("507 Insufficient Storage", "", ""),
        reply("206 Partial Content", "content-range: bytes 2-5/100\r\n", "2345"),
        reply("501 Not Implemented", "", ""),
        reply("408 Request Timeout", "", ""),
        reply("408 Request Timeout", "", ""),
        reply("408 Request Timeout", "", ""),
        reply("408 Request Timeout", "", ""),
        reply("408 Request Timeout", "", ""),
    });
    defer srv.stop();
    var client = HttpClient{ .allocator = testing.allocator };
    defer client.deinit();
    var r = Remote{ .arena = a, .client = &client, .url = try srv.url(a, "/x.parquet"), .total = 100, .sleep = noSleep };
    try testing.expectEqualStrings("2345", try r.read(a, 2, 4));
    try testing.expectEqual(@as(usize, 3), srv.requests());
    try testing.expectError(error.HttpRequestFailed, r.read(a, 2, 4));
    try testing.expectEqual(@as(usize, 4), srv.requests());
    try testing.expectError(error.HttpServerBusy, r.read(a, 2, 4));
    try testing.expectEqual(@as(usize, 9), srv.requests());
}

test "a range whose offset plus length would wrap is out of the file, never a slice past it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const max = std.math.maxInt(u64);
    try std.testing.expect(fits(2, 3, 5));
    try std.testing.expect(!fits(2, 4, 5));
    try std.testing.expect(!fits(max, 2, 5));
    try std.testing.expect(!fits(4, max, 5));
    const b = Bytes{ .memory = "hello" };
    try std.testing.expectError(error.ByteRangeOutOfFile, b.range(ar.allocator(), max - 1, 4));
    try std.testing.expectEqualStrings("llo", try b.range(ar.allocator(), 2, 3));
}
