//! A file's bytes read by range, wherever it is: in memory, a local file, or ranged
//! reads over HTTP, an object store, SFTP or SMB. A range past the end is
//! `error.ByteRangeOutOfFile`. Parquet reads its footer and column chunks this way,
//! and `read_bytes` any range a query names.

const http_client = @import("../net/http_client.zig");
const objstore = @import("../store/objstore.zig");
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

/// Whether `Bytes.open` reads `path` by ranged requests over a network.
pub fn overNetwork(path: []const u8) bool {
    return sftp.isUrl(path) or smb.isUrl(path) or isRemote(path);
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
        if (overNetwork(path)) {
            if (comptime !platform.net) return error.NetworkNotBuiltIn;
            if (!sftp.isUrl(path) and !smb.isUrl(path)) return .{ .remote = try Remote.openAs(arena, path, was) };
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
            .remote, .sftp, .smb => true,
        };
    }

    /// Whether ranges are read as ranges: false once a server answered a range
    /// request with the whole file, which a second reader would download again.
    pub fn rangesHonoured(self: Bytes) bool {
        return switch (self) {
            .remote => |r| r.whole == null,
            else => true,
        };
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
            .remote => |r| r.client.deinit(),
            .sftp => |f| f.close(),
            .smb => |f| f.close(),
        }
    }
};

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
    whole: ?[]const u8 = null,
    repaired: bool = false,
    sleep: objstore.Sleep = std.Thread.sleep,

    /// Sizes the object by HEAD; without a length it fetches the whole object once.
    pub fn open(arena: std.mem.Allocator, path: []const u8) !*Remote {
        return openAs(arena, path, null);
    }

    /// `open` of the version `was`, taking its size rather than asking for it.
    pub fn openAs(arena: std.mem.Allocator, path: []const u8, was: ?Version) !*Remote {
        const client = try arena.create(HttpClient);
        client.* = http_client.initClient(arena);
        const self = try arena.create(Remote);
        self.* = .{ .arena = arena, .client = client, .url = path, .path = path, .total = 0 };
        if (objstore.isUrl(path)) {
            const o = try objstore.parse(arena, path);
            self.object = o;
            self.url = o.url;
        }

        if (was) |w| {
            self.total = w.size;
            self.etag = w.etag;
            return self;
        }
        if (self.contentLength(arena)) |n| {
            self.total = n;
        } else |e| {
            if (objstore.transient(e)) return e;
            const body = try self.fetchWhole(arena);
            self.whole = body;
            self.total = body.len;
        }
        return self;
    }

    /// Slices `whole` once a 200 supplied it, never past its real length, which may
    /// disagree with HEAD's.
    pub fn read(self: *Remote, arena: std.mem.Allocator, off: u64, len: usize) ![]const u8 {
        if (len == 0) return "";
        if (self.whole) |w| {
            if (!fits(off, len, w.len)) return error.ByteRangeOutOfFile;
            return w[@intCast(off)..][0..len];
        }

        const hdr = try msgfmt.allocPrint(arena, "bytes={d}-{d}", .{ off, off + len - 1 });
        const res = try self.send(arena, .GET, hdr);
        switch (res.code) {
            206 => {
                try self.sameVersion(res);
                if (res.body.len != len) return error.ByteRangeOutOfFile;
                return res.body;
            },
            200 => {
                try self.sameVersion(res);
                const kept = try self.arena.dupe(u8, res.body);
                self.whole = kept;
                if (!fits(off, len, kept.len)) return error.ByteRangeOutOfFile;
                return kept[@intCast(off)..][0..len];
            },
            else => return self.statusError(res.code, res.body),
        }
    }

    /// Holds an answer to the version the ones before it were of: by its ETag, weak
    /// or strong, else by the file's length where a 206 gives it. The first to carry
    /// an ETag names the version.
    pub fn sameVersion(self: *Remote, res: objstore.Response) !void {
        if (res.etag.len == 0) {
            if (res.total) |n| if (n != self.total) return changed(self.path);
            return;
        }
        const tag = if (std.mem.startsWith(u8, res.etag, "W/")) res.etag[2..] else res.etag;
        const was = self.etag orelse {
            self.etag = try self.arena.dupe(u8, tag);
            return;
        };
        if (!std.mem.eql(u8, was, tag)) return changed(self.path);
    }

    fn fetchWhole(self: *Remote, arena: std.mem.Allocator) ![]const u8 {
        const res = try self.send(arena, .GET, "");
        if (res.code != 200) return self.statusError(res.code, res.body);
        try self.sameVersion(res);
        return res.body;
    }

    /// A failed TLS handshake is retried once after repairing the CA bundle.
    fn send(
        self: *Remote,
        arena: std.mem.Allocator,
        method: std.http.Method,
        range_hdr: []const u8,
    ) !objstore.Response {
        return self.retrying(arena, method, range_hdr) catch |e| switch (e) {
            error.TlsInitializationFailed => {
                if (!http_client.repairOnce(self.client, &self.repaired, self.url)) return e;
                return self.retrying(arena, method, range_hdr);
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
    ) !objstore.Response {
        var out: objstore.Response = undefined;
        var prng = objstore.jitterPrng();
        const Ctx = struct { r: *Remote, arena: std.mem.Allocator, method: std.http.Method, range_hdr: []const u8, out: *objstore.Response };
        try objstore.retry(.{ .rand = prng.random(), .sleep = self.sleep }, Ctx{
            .r = self,
            .arena = arena,
            .method = method,
            .range_hdr = range_hdr,
            .out = &out,
        }, struct {
            fn attempt(c: Ctx) !objstore.Verdict {
                const extra = try c.r.headers(c.arena, c.method, c.range_hdr);
                const resp = try objstore.exchange(c.arena, c.r.client, .{ .method = c.method, .url = c.r.url, .headers = extra, .identity = true });
                c.out.* = resp;
                if (objstore.retriable(resp.code)) return resp.failed(c.r.statusError(resp.code, resp.body));
                return .done;
            }
        }.attempt);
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
        const r = try self.send(arena, .HEAD, "");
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
        .whole = "0123456789",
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
