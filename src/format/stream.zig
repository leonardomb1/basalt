//! Opens any path a reader takes as one stream of decoded bytes: a local file, an
//! `http(s)://` URL, an object (`s3://`, `az://`, signed and retried through
//! `objstore.retry`), `sftp://`, `smb://`, a zip member (`data.zip :: member.csv`,
//! or a bare `.zip` of one member) or the process's stdin. A format reader parses
//! `Stream.reader` and never learns where its bytes came from.
//!
//! Compression is chosen by suffix (`.gz`, `.gzip`, `.zst`, `.zstd`) of the name,
//! a zip member's own name rather than the archive's, and decoded through
//! `std.http.Decompress`, the same path HTTP `Content-Encoding` uses. No `.xz`:
//! std's decoder still has the old reader shape and the files are rare.
//! Concatenated gzip members (`pigz`, `bgzip`, appends) read as one stream, where
//! std stops after the first. `reopen` moves to the next file of a folder in the
//! same buffers, so a folder of any length reads in constant memory.

const std = @import("std");
const platform = @import("../base/platform.zig");
const HttpClient = @import("../net/http_std.zig");
const eval = @import("../exec/eval.zig");
const http_client = @import("../net/http_client.zig");
const netconn = @import("../net/conn.zig");
const msgfmt = @import("../base/msgfmt.zig");
const objstore = @import("../store/objstore.zig");
const copies = @import("../store/copies.zig");
const scheme = @import("../store/scheme.zig");
const sftp = @import("../store/sftp.zig");
const smb = @import("../store/smb.zig");
const zipsrc = @import("compress/zip.zig");
const inflate = @import("../base/inflate.zig");
const ReadAhead = @import("readahead.zig").ReadAhead;

pub const LINE_BUF = 64 * 1024;

pub const Codec = enum { none, gzip, zstd };

/// `path` without an HTTP URL's query and fragment, which name no part of the file.
/// Any other path (local, SMB, SFTP, an object's key) may hold `?` and `#` in a name:
/// a Windows folder named `Nº #1` is one.
fn withoutQuery(path: []const u8) []const u8 {
    if (!scheme.of(path).has(.http)) return path;
    return path[0 .. std.mem.indexOfAny(u8, path, "?#") orelse path.len];
}

pub fn splitCodec(path: []const u8) struct { codec: Codec, rest: []const u8 } {
    const bare = withoutQuery(path);
    if (std.ascii.endsWithIgnoreCase(bare, ".gz")) return .{ .codec = .gzip, .rest = bare[0 .. bare.len - 3] };
    if (std.ascii.endsWithIgnoreCase(bare, ".gzip")) return .{ .codec = .gzip, .rest = bare[0 .. bare.len - 5] };
    if (std.ascii.endsWithIgnoreCase(bare, ".zst")) return .{ .codec = .zstd, .rest = bare[0 .. bare.len - 4] };
    if (std.ascii.endsWithIgnoreCase(bare, ".zstd")) return .{ .codec = .zstd, .rest = bare[0 .. bare.len - 5] };
    return .{ .codec = .none, .rest = bare };
}

pub const ArchiveRef = struct { archive: []const u8, member: ?[]const u8 };

pub fn splitArchive(path: []const u8) ?ArchiveRef {
    const at = std.mem.indexOf(u8, path, "::") orelse {
        if (isArchive(path)) return .{ .archive = path, .member = null };
        return null;
    };
    const archive = std.mem.trim(u8, path[0..at], " \t");
    const member = std.mem.trim(u8, path[at + 2 ..], " \t");
    if (archive.len == 0) return null;
    return .{ .archive = archive, .member = if (member.len == 0) null else member };
}

pub fn isArchive(path: []const u8) bool {
    const bare = withoutQuery(path);
    return std.ascii.endsWithIgnoreCase(bare, ".zip");
}

pub fn dataName(path: []const u8) []const u8 {
    const inner = if (splitArchive(path)) |a| (a.member orelse a.archive) else path;
    return splitCodec(inner).rest;
}

/// Whether `path` is fetched over HTTP: an `http(s)://` URL or an object-store one.
pub fn isUrl(path: []const u8) bool {
    return scheme.of(path).has(.streamed);
}

/// Not `ContentEncoding.minBufferCapacity()`, which gives zstd only its window:
/// `zstd.Decompress` needs the window plus `block_size_max`, or fails the stream
/// with `OutputBufferUndersize`, as a real 2.6 MB `.csv.zst` did.
pub fn codecBuffer(codec: Codec) usize {
    return switch (codec) {
        .none => 0,
        .gzip => inflate.buffer_len,
        .zstd => std.compress.zstd.default_window_len + std.compress.zstd.block_size_max,
    };
}

pub const Stream = struct {
    reader: *std.Io.Reader,
    name: []const u8,
    codec: Codec = .none,
    arena: std.mem.Allocator,
    backend: Backend,
    read_buf: [LINE_BUF]u8 = undefined,
    zstd_state: std.compress.zstd.Decompress = undefined,
    gunzip: inflate.Gunzip = undefined,
    codec_bufs: ?CodecBufs = null,
    /// A local file's decoding run a thread ahead of its parser (`readahead.zig`).
    ahead: ?*ReadAhead = null,

    const CodecBufs = struct { window: []u8, buf: []u8 };

    const Backend = union(enum) {
        file: FileBackend,
        borrowed: FileBackend,
        http: platform.Net(*HttpFetch),
        member: *zipsrc.Member,
        sftp: platform.Net(*sftp.Stream),
        smb: platform.Net(*smb.Stream),
    };
    const FileBackend = struct {
        file: std.fs.File,
        fr: std.fs.File.Reader,
    };
    const HttpFetch = struct {
        client: HttpClient,
        req: HttpClient.Request,
        response: HttpClient.Response,
        redirect_buf: [8 * 1024]u8 = undefined,
        transfer_buf: [LINE_BUF]u8 = undefined,
    };

    pub fn open(arena: std.mem.Allocator, path: []const u8) !*Stream {
        const self = try arena.create(Stream);
        self.* = .{ .arena = arena, .reader = undefined, .name = path, .backend = undefined };
        try self.attach(path);
        try self.decode();
        return self;
    }

    /// The process's stdin, read as it arrives and left open on `close`.
    pub fn openStdin(arena: std.mem.Allocator) !*Stream {
        return openBorrowed(arena, std.fs.File.stdin(), "stdin");
    }

    fn openBorrowed(arena: std.mem.Allocator, file: std.fs.File, name: []const u8) !*Stream {
        const self = try arena.create(Stream);
        self.* = .{ .arena = arena, .reader = undefined, .name = name, .backend = .{ .borrowed = .{ .file = file, .fr = undefined } } };
        self.backend.borrowed.fr = file.readerStreaming(&self.read_buf);
        self.reader = &self.backend.borrowed.fr.interface;
        return self;
    }

    /// Closes the current file and opens `path` in its place, in the same buffers.
    /// The current one stays open until `path` has opened, so `close` after a failure
    /// still closes exactly one.
    pub fn reopen(self: *Stream, path: []const u8) !void {
        self.stopAhead();
        const old = self.backend;
        try self.attach(path);
        closeBackend(old);
        try self.decode();
    }

    pub fn close(self: *Stream) void {
        self.stopAhead();
        closeBackend(self.backend);
    }

    /// What ends a read that failed with `e`: `e`, unless the connection the bytes came
    /// over broke off, which a decoder or parser then met as a corrupt or short file.
    pub fn failure(self: *const Stream, e: anyerror) anyerror {
        if (comptime !platform.net) return e;
        const why = switch (self.backend) {
            .http => |hf| hf.response.bodyErr(),
            .member => |m| m.broke(),
            else => null,
        } orelse return e;
        return http_client.brokeOff(self.name, why);
    }

    fn stopAhead(self: *Stream) void {
        if (self.ahead) |a| a.stop();
    }

    fn closeBackend(backend: Backend) void {
        switch (backend) {
            .file => |f| f.file.close(),
            .borrowed => {},
            .http => |hf| {
                hf.req.deinit();
                hf.client.deinit();
            },
            .member => |m| m.close(),
            .sftp => |st| st.close(),
            .smb => |st| st.close(),
        }
    }

    fn attachRemote(self: *Stream, path: []const u8) !void {
        if (sftp.isUrl(path)) {
            const st = try sftp.Stream.open(self.arena, path);
            self.backend = .{ .sftp = st };
            self.reader = &st.interface;
            self.name = path;
        } else if (smb.isUrl(path)) {
            const st = try smb.Stream.open(self.arena, path);
            self.backend = .{ .smb = st };
            self.reader = &st.interface;
            self.name = path;
        } else if (isUrl(path)) {
            if (try self.attachCopy(path)) return;
            const hf = self.openHttp(path) catch |e| {
                if (copies.fallback(path, e)) if (try self.attachCopy(path)) return;
                return e;
            };
            self.backend = .{ .http = hf };
            self.name = path;
        }
    }

    /// Reads the object at `path` from its local copy where the run does
    /// (`store/copies.zig`), named as its source is; false where it reads the source.
    fn attachCopy(self: *Stream, path: []const u8) !bool {
        const local = switch (copies.find(self.arena, path)) {
            .source => return false,
            .missing => return objstore.missing(path),
            .copy => |c| c.local,
        };
        self.attachFile(std.fs.cwd().openFile(local, .{}) catch return false, path);
        return true;
    }

    fn attachFile(self: *Stream, file: std.fs.File, name: []const u8) void {
        self.backend = .{ .file = .{ .file = file, .fr = undefined } };
        self.backend.file.fr = file.reader(&self.read_buf);
        self.reader = &self.backend.file.fr.interface;
        self.name = name;
    }

    fn attach(self: *Stream, path: []const u8) !void {
        if (splitArchive(path)) |ar| {
            const m = try zipsrc.openMember(self.arena, ar.archive, ar.member);
            self.backend = .{ .member = m };
            self.reader = m.reader;
            self.name = m.name;
        } else if (sftp.isUrl(path) or smb.isUrl(path) or isUrl(path)) {
            if (comptime !platform.net) return error.NetworkNotBuiltIn;
            try self.attachRemote(path);
        } else {
            const file = try std.fs.cwd().openFile(path, .{});
            if ((try file.stat()).kind == .directory) {
                file.close();
                return explainf(error.IsDir, "`{s}` is a folder; end it with `/` to read the files in it", .{path});
            }
            self.attachFile(file, path);
        }
    }

    /// Whether it reads a regular file on this machine, which never keeps a reader waiting.
    pub fn isLocalFile(self: *const Stream) bool {
        if (self.backend != .file) return false;
        return (self.backend.file.file.stat() catch return false).kind == .file;
    }

    fn decode(self: *Stream) !void {
        self.codec = splitCodec(self.name).codec;
        switch (self.codec) {
            .none => {},
            .gzip => {
                const b = self.codec_bufs orelse blk: {
                    const nb = CodecBufs{ .window = try self.arena.alloc(u8, codecBuffer(.gzip)), .buf = try self.arena.alloc(u8, LINE_BUF) };
                    self.codec_bufs = nb;
                    break :blk nb;
                };
                self.gunzip.init(self.reader, b.window, b.buf);
                self.reader = &self.gunzip.interface;
            },
            .zstd => {
                const cbuf = try self.arena.alloc(u8, codecBuffer(.zstd));
                self.zstd_state = .init(self.reader, cbuf, .{});
                self.reader = &self.zstd_state.reader;
            },
        }
        if (platform.threads and self.codec != .none and self.backend == .file) {
            if (self.ahead) |a| {
                try a.restart(self.reader);
            } else {
                const a = try self.arena.create(ReadAhead);
                try a.start(self.arena, self.reader);
                self.ahead = a;
            }
            self.reader = &self.ahead.?.reader;
        }
    }

    /// GETs `url`, signed when it names an object store, and reads its body decoded
    /// per its Content-Encoding. A failed TLS handshake is retried once after
    /// repairing the CA bundle for that host.
    fn openHttp(self: *Stream, url: []const u8) !*HttpFetch {
        const arena = self.arena;
        const hf = try arena.create(HttpFetch);
        hf.* = .{ .client = http_client.initClient(arena), .req = undefined, .response = undefined };
        errdefer hf.client.deinit();
        var req_url = url;
        var extra: []const std.http.Header = &.{};
        if (objstore.isUrl(url)) {
            const obj = try objstore.parse(arena, url);
            req_url = obj.url;
            extra = try obj.getHeaders(arena);
        }
        if (objstore.isUrl(url)) {
            if (copies.spare(url)) http_client.hurry(&hf.client) else hf.client.io_timeout_s = http_client.silent_s;
        }
        const uri = scheme.parseUri(req_url) catch return error.InvalidUrl;
        var prng = objstore.jitterPrng();
        var opening: HttpOpen = .{ .arena = arena, .hf = hf, .uri = uri, .extra = extra };
        try objstore.retry(.{ .rand = prng.random(), .max_attempts = hf.client.read_tries }, &opening, HttpOpen.attempt);
        errdefer hf.req.deinit();
        if (objstore.isUrl(url)) if (hf.req.connection) |c| netconn.setIoTimeout(c.stream_reader.getStream().handle, @divTrunc(netconn.request_timeout_ms, 1000));
        self.reader = try http_client.decodedBody(arena, &hf.response, &hf.transfer_buf);
        return hf;
    }

    const HttpOpen = struct {
        arena: std.mem.Allocator,
        hf: *HttpFetch,
        uri: std.Uri,
        extra: []const std.http.Header,

        /// One try at a GET's response head, retried by `objstore.retry` until a 200
        /// arrives; a failed try drops its connection, so the next one dials afresh.
        fn attempt(self: *HttpOpen) !objstore.Verdict {
            const hf = self.hf;
            startHttp(hf, self.uri, self.extra) catch |e| switch (e) {
                error.TlsInitializationFailed => {
                    if (!http_client.repairClient(&hf.client, self.uri)) return e;
                    try startHttp(hf, self.uri, self.extra);
                },
                else => return e,
            };
            const code = @intFromEnum(hf.response.head.status);
            if (code == 200) return .done;
            if (hf.req.connection) |c| c.closing = true;
            hf.req.deinit();
            return .{ .failed = .{ .code = code, .err = http_client.statusError(code) } };
        }
    };

    fn startHttp(hf: *HttpFetch, uri: std.Uri, extra: []const std.http.Header) !void {
        hf.req = try hf.client.request(.GET, uri, .{ .privileged_headers = extra });
        errdefer {
            if (hf.req.connection) |c| c.closing = true;
            hf.req.deinit();
        }
        hf.req.sendBodiless() catch |e| return hf.req.failure(e);
        hf.response = hf.req.receiveHead(&hf.redirect_buf) catch |e| return hf.req.failure(e);
    }
};

/// `eval.explain` with a formatted message, cut to fit with `...`, for a reader
/// failing mid-stream.
pub inline fn explainf(e: anyerror, comptime fmt: []const u8, args: anytype) anyerror {
    return explainArgs(e, fmt, &msgfmt.list(fmt, &args));
}

fn explainArgs(e: anyerror, fmt: []const u8, args: msgfmt.Args) anyerror {
    @branchHint(.cold);
    var buf: [1024]u8 = undefined;
    return eval.explain(e, msgfmt.clipRender(&buf, fmt, args));
}

test "a query or fragment is cut from an HTTP URL alone; elsewhere `#` and `?` are part of a name" {
    try std.testing.expectEqualStrings("https://h/a.csv", dataName("https://h/a.csv?sig=1#f"));
    try std.testing.expectEqualStrings("smb://fs/TI/Nº #1/arq #2.csv", dataName("smb://fs/TI/Nº #1/arq #2.csv"));
    try std.testing.expectEqualStrings("/d#x/q?b.csv", dataName("/d#x/q?b.csv"));
    try std.testing.expectEqual(Codec.gzip, splitCodec("s3://b/k#1.csv.gz").codec);
    try std.testing.expect(isArchive("/x/pacote #3.zip"));
}

test "splitCodec / splitArchive / dataName walk the container chain" {
    try std.testing.expectEqual(Codec.gzip, splitCodec("a/orders.csv.gz").codec);
    try std.testing.expectEqualStrings("a/orders.csv", splitCodec("a/orders.csv.gz").rest);
    try std.testing.expectEqual(Codec.zstd, splitCodec("x.csv.ZST").codec);
    try std.testing.expectEqual(Codec.none, splitCodec("x.csv").codec);
    try std.testing.expectEqual(Codec.gzip, splitCodec("https://h/x.csv.gz?sig=1").codec);

    try std.testing.expect(splitArchive("plain.csv") == null);
    const one = splitArchive("inf.zip").?;
    try std.testing.expectEqualStrings("inf.zip", one.archive);
    try std.testing.expect(one.member == null);
    const two = splitArchive("d/inf.zip :: inner/data.csv").?;
    try std.testing.expectEqualStrings("d/inf.zip", two.archive);
    try std.testing.expectEqualStrings("inner/data.csv", two.member.?);
    try std.testing.expectEqualStrings("a.csv", splitArchive("i.zip::a.csv").?.member.?);

    try std.testing.expectEqualStrings("inner/data.csv", dataName("d/inf.zip :: inner/data.csv"));
    try std.testing.expectEqualStrings("rows.csv", dataName("rows.csv.gz"));
    try std.testing.expectEqualStrings("m.csv", dataName("a.zip :: m.csv.gz"));
    try std.testing.expect(splitArchive("s3://bucket/key.csv") == null);
}

test "Stream.open reads a plain file as is and a .gz file decoded, and reopen moves between them" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "rows.csv", .data = "id,name\n1,alpha\n2,beta\n3,gamma\n" });
    try tmp.dir.writeFile(.{ .sub_path = "rows.csv.gz", .data = @embedFile("testdata/rows.csv.gz") });
    const plain = try tmp.dir.realpathAlloc(a, "rows.csv");
    const gz = try tmp.dir.realpathAlloc(a, "rows.csv.gz");

    const s = try Stream.open(a, plain);
    defer s.close();
    try std.testing.expectEqual(Codec.none, s.codec);
    try std.testing.expectEqualStrings(plain, s.name);
    const raw = try s.reader.allocRemaining(a, .unlimited);
    try std.testing.expectEqualStrings("id,name\n1,alpha\n2,beta\n3,gamma\n", raw);

    try s.reopen(gz);
    try std.testing.expectEqual(Codec.gzip, s.codec);
    const unzipped = try s.reader.allocRemaining(a, .unlimited);
    try std.testing.expect(std.mem.indexOf(u8, unzipped, "gamma") != null);

    const g = try Stream.open(a, gz);
    defer g.close();
    try std.testing.expectEqualStrings(unzipped, try g.reader.allocRemaining(a, .unlimited));
}

test "Stream.open keeps the error of a missing file" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectError(error.FileNotFound, Stream.open(ar.allocator(), "/nonexistent/basalt/none.csv"));
}

test "openStdin reads a borrowed fd and leaves it open on close" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    _ = &Stream.openStdin;
    const fds = try std.posix.pipe();
    const rd: std.fs.File = .{ .handle = fds[0] };
    defer rd.close();
    {
        const wr: std.fs.File = .{ .handle = fds[1] };
        defer wr.close();
        try wr.writeAll("a,b\n1,2\n");
    }
    const s = try Stream.openBorrowed(a, rd, "stdin");
    try std.testing.expectEqualStrings("a,b\n1,2\n", try s.reader.allocRemaining(a, .unlimited));
    s.close();
    var one: [1]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 0), try rd.read(&one));
}
