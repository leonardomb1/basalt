//! One member of a zip archive, as a byte stream.
//!
//! The member is inflated on demand and never materialized. That is the point:
//! comparable implementations hold it in memory (duckdb-zipfs reads the selected
//! file "entirely into memory", Polars decompresses a gzip up front), which puts a
//! ceiling at RAM, and the public registry archives this exists for run to several
//! GB a month.
//!
//! A remote archive is read the same way, by range: a HEAD for the size, one GET
//! for the tail holding the central directory, one for the member's local header,
//! then a single ranged GET streamed through inflate. Other members are never
//! transferred. The data begins after the local header, whose name and extra
//! lengths may differ from the central directory's copy, so it is read too. The
//! read is bounded by the member's compressed size, since a stored member has no
//! terminator and would run on into the next member.
//!
//! Only stored and deflated members are read; the other legal methods (bzip2, lzma,
//! ppmd, xz) are essentially unseen. An archive with several members and no member
//! named is refused rather than reading the first, as pandas does. A `Member` lives
//! in the caller's arena and must never move: its reader interfaces point at each
//! other.

const std = @import("std");
const HttpClient = @import("../../net/http_std.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const eval = @import("../../exec/eval.zig");
const zip = std.zip;
const platform = @import("../../base/platform.zig");
const pqdecode = @import("../parquet/read.zig");
const sftp = @import("../../store/sftp.zig");
const smb = @import("../../store/smb.zig");
const scheme = @import("../../store/scheme.zig");
const objstore = @import("../../store/objstore.zig");
const fits = @import("../bytes.zig").fits;
const inflate = @import("../../base/inflate.zig");
const Crc32 = @import("../../base/crc32.zig").Crc32;

pub const Error = error{
    ZipMemberNotFound,
    ZipMemberAmbiguous,
    ZipMemberCompression,
    ZipNoEndRecord,
    ZipMultiDiskUnsupported,
    ZipBadCentralDirectory,
    ZipBadFileOffset,
};

pub const Member = struct {
    name: []const u8,
    reader: *std.Io.Reader,
    src: pqdecode.Bytes,
    body: union(enum) {
        file: std.fs.File.Reader,
        fixed: std.Io.Reader,
        http: struct {
            req: HttpClient.Request,
            response: HttpClient.Response,
            redirect_buf: [8 * 1024]u8,
        },
        sftp,
        smb,
    },
    limited: std.Io.Reader.Limited,
    inflate: inflate.Inflate,
    checked: Checked,

    pub fn close(self: *Member) void {
        switch (self.body) {
            .http => |*h| h.req.deinit(),
            .file, .fixed, .sftp, .smb => {},
        }
        self.src.close();
    }

    /// How the transfer of its bytes failed, or null when it did not.
    pub fn broke(self: *const Member) ?anyerror {
        if (comptime !platform.net) return null;
        return if (self.body == .http) self.body.http.response.bodyErr() else null;
    }
};

const Entry = struct {
    name: []const u8,
    method: zip.CompressionMethod,
    compressed_size: u64,
    uncompressed_size: u64,
    crc32: u32,
    local_offset: u64,
};

fn isMax(v: anytype) bool {
    return v == std.math.maxInt(@TypeOf(v));
}

/// Every data member in central-directory order; directory entries are dropped.
/// Zip64 widens only the fields that overflowed, in a fixed order.
fn directory(arena: std.mem.Allocator, src: pqdecode.Bytes) ![]const Entry {
    const eocd_len = @sizeOf(zip.EndRecord);
    const total = src.size();
    if (total < eocd_len) return Error.ZipNoEndRecord;
    const tail_len: usize = @intCast(@min(total, eocd_len + std.math.maxInt(u16)));
    const tail_off = total - tail_len;
    const tail = try src.range(arena, tail_off, tail_len);

    const pos = blk: {
        var i = tail.len - eocd_len;
        while (true) : (i -= 1) {
            if (std.mem.eql(u8, tail[i..][0..4], &zip.end_record_sig) and
                i + eocd_len + std.mem.readInt(u16, tail[i + 20 ..][0..2], .little) == tail.len)
                break :blk i;
            if (i == 0) return Error.ZipNoEndRecord;
        }
    };
    var er = std.Io.Reader.fixed(tail[pos..]);
    const end = try er.takeStruct(zip.EndRecord, .little);
    if (end.disk_number != 0 or end.central_directory_disk_number != 0) return Error.ZipMultiDiskUnsupported;

    var count: u64 = end.record_count_total;
    var cd_size: u64 = end.central_directory_size;
    var cd_off: u64 = end.central_directory_offset;
    if (end.need_zip64()) {
        const loc_len = @sizeOf(zip.EndLocator64);
        if (pos < loc_len) return Error.ZipBadCentralDirectory;
        var lr = std.Io.Reader.fixed(tail[pos - loc_len .. pos]);
        const loc = try lr.takeStruct(zip.EndLocator64, .little);
        if (!std.mem.eql(u8, &loc.signature, &zip.end_locator64_sig)) return Error.ZipBadCentralDirectory;
        if (loc.total_disk_count != 1) return Error.ZipMultiDiskUnsupported;
        if (!fits(loc.record_file_offset, @sizeOf(zip.EndRecord64), total)) return Error.ZipBadCentralDirectory;
        var rr = std.Io.Reader.fixed(try src.range(arena, loc.record_file_offset, @sizeOf(zip.EndRecord64)));
        const end64 = try rr.takeStruct(zip.EndRecord64, .little);
        if (!std.mem.eql(u8, &end64.signature, &zip.end_record64_sig)) return Error.ZipBadCentralDirectory;
        count = end64.record_count_total;
        cd_size = end64.central_directory_size;
        cd_off = end64.central_directory_offset;
    }
    if (!fits(cd_off, cd_size, total)) return Error.ZipBadCentralDirectory;

    const cd = if (cd_off >= tail_off)
        tail[@intCast(cd_off - tail_off)..][0..@intCast(cd_size)]
    else
        try src.range(arena, cd_off, @intCast(cd_size));

    var r = std.Io.Reader.fixed(cd);
    var out = std.array_list.Managed(Entry).init(arena);
    var i: u64 = 0;
    while (i < count) : (i += 1) {
        const h = r.takeStruct(zip.CentralDirectoryFileHeader, .little) catch return Error.ZipBadCentralDirectory;
        if (!std.mem.eql(u8, &h.signature, &zip.central_file_header_sig)) return Error.ZipBadCentralDirectory;
        const name = r.take(h.filename_len) catch return Error.ZipBadCentralDirectory;
        const extra = r.take(h.extra_len) catch return Error.ZipBadCentralDirectory;
        r.discardAll(h.comment_len) catch return Error.ZipBadCentralDirectory;

        var e = Entry{
            .name = name,
            .method = h.compression_method,
            .compressed_size = h.compressed_size,
            .uncompressed_size = h.uncompressed_size,
            .crc32 = h.crc32,
            .local_offset = h.local_file_header_offset,
        };
        if (isMax(h.uncompressed_size) or isMax(h.compressed_size) or isMax(h.local_file_header_offset)) {
            var xr = std.Io.Reader.fixed(extra);
            while (xr.takeInt(u16, .little)) |id| {
                const len = xr.takeInt(u16, .little) catch return Error.ZipBadCentralDirectory;
                const body = xr.take(len) catch return Error.ZipBadCentralDirectory;
                if (id != @intFromEnum(zip.ExtraHeader.zip64_info)) continue;
                var zr = std.Io.Reader.fixed(body);
                if (isMax(h.uncompressed_size)) e.uncompressed_size = zr.takeInt(u64, .little) catch return Error.ZipBadCentralDirectory;
                if (isMax(h.compressed_size)) e.compressed_size = zr.takeInt(u64, .little) catch return Error.ZipBadCentralDirectory;
                if (isMax(h.local_file_header_offset)) e.local_offset = zr.takeInt(u64, .little) catch return Error.ZipBadCentralDirectory;
                break;
            } else |_| {}
        }
        if (name.len > 0 and name[name.len - 1] == '/') continue;
        try out.append(e);
    }
    return out.toOwnedSlice();
}

pub fn names(arena: std.mem.Allocator, path: []const u8) ![]const []const u8 {
    const src = try pqdecode.Bytes.openEnd(arena, path, null);
    defer src.close();
    const entries = try directory(arena, src);
    const out = try arena.alloc([]const u8, entries.len);
    for (entries, out) |e, *n| n.* = e.name;
    return out;
}

/// Open `want` inside `path`, or the archive's only member when `want` is null.
pub fn openMember(arena: std.mem.Allocator, path: []const u8, want: ?[]const u8) !*Member {
    var one = Archive{ .arena = arena, .path = path };
    defer one.close();
    return one.member(arena, want);
}

/// An archive read member by member: its directory is read once, by the first, and
/// a later member out of another version of the file is refused (`bytes.Version`),
/// as a workbook's parts are of no use mixed. What comes with the directory of one over
/// HTTP, all of a small one, is kept for the other members. `arena` outlives every member.
pub const Archive = struct {
    arena: std.mem.Allocator,
    path: []const u8,
    here: ?pqdecode.Bytes = null,
    seen: ?struct { version: pqdecode.Version, entries: []const Entry } = null,

    /// Opens `want`, or the only member when it is null, on `arena`.
    pub fn member(self: *Archive, arena: std.mem.Allocator, want: ?[]const u8) !*Member {
        const src = if (self.here) |b| (try b.share(arena)).? else if (self.seen) |s| try pqdecode.Bytes.openAs(arena, self.path, s.version) else try pqdecode.Bytes.openEnd(self.arena, self.path, null);
        errdefer src.close();
        if (self.seen == null) {
            const entries = try directory(self.arena, src);
            self.seen = .{ .version = try src.version().dupe(self.arena), .entries = entries };
            self.here = try src.share(self.arena);
        }
        return memberOf(arena, src, self.seen.?.entries, want);
    }

    pub fn close(self: *Archive) void {
        if (self.here) |b| b.close();
        self.here = null;
    }
};

/// `want` among `entries` of the archive `src`, which the member closes with itself.
fn memberOf(arena: std.mem.Allocator, src: pqdecode.Bytes, entries: []const Entry, want: ?[]const u8) !*Member {
    const m = try arena.create(Member);
    m.src = src;
    const e = if (want) |w| blk: {
        for (entries) |e| if (std.mem.eql(u8, e.name, w)) break :blk e;
        return Error.ZipMemberNotFound;
    } else switch (entries.len) {
        0 => return Error.ZipMemberNotFound,
        1 => entries[0],
        else => return Error.ZipMemberAmbiguous,
    };
    switch (e.method) {
        .store, .deflate => {},
        else => return Error.ZipMemberCompression,
    }

    const lh_len = @sizeOf(zip.LocalFileHeader);
    if (!fits(e.local_offset, lh_len, m.src.size())) return Error.ZipBadFileOffset;
    var hr = std.Io.Reader.fixed(try m.src.range(arena, e.local_offset, lh_len));
    const lh = try hr.takeStruct(zip.LocalFileHeader, .little);
    if (!std.mem.eql(u8, &lh.signature, &zip.local_file_header_sig)) return Error.ZipBadFileOffset;
    const data_off = e.local_offset + lh_len + lh.filename_len + lh.extra_len;
    if (!fits(data_off, e.compressed_size, m.src.size())) return Error.ZipBadFileOffset;

    const inner: *std.Io.Reader = switch (m.src) {
        .memory => unreachable,
        .file => |x| blk: {
            m.body = .{ .file = x.f.reader(try arena.alloc(u8, 64 * 1024)) };
            try m.body.file.seekTo(data_off);
            break :blk &m.body.file.interface;
        },
        .remote => |rm| blk: {
            const here = if (e.compressed_size == 0) "" else if (std.math.cast(usize, e.compressed_size)) |n| rm.held(data_off, n) catch return Error.ZipBadFileOffset else null;
            if (here) |w| {
                m.body = .{ .fixed = .fixed(w) };
                break :blk &m.body.fixed;
            }
            break :blk try streamRange(arena, m, rm, data_off, e.compressed_size);
        },
        .sftp => |f| blk: {
            m.body = .sftp;
            break :blk &(try sftp.Stream.window(arena, f, data_off, e.compressed_size)).interface;
        },
        .smb => |f| blk: {
            m.body = .smb;
            break :blk &(try smb.Stream.window(arena, f, data_off, e.compressed_size)).interface;
        },
    };

    const lim_buf = try arena.alloc(u8, 64 * 1024);
    m.limited = std.Io.Reader.Limited.init(inner, .limited64(e.compressed_size), lim_buf);

    m.name = e.name;
    switch (e.method) {
        .store => m.reader = &m.limited.interface,
        .deflate => {
            const window = try arena.alloc(u8, inflate.buffer_len);
            m.inflate = inflate.Inflate.init(&m.limited.interface, .raw, window);
            m.reader = &m.inflate.reader;
        },
        else => unreachable,
    }
    m.checked = .{ .in = m.reader, .want_crc = e.crc32, .want_len = e.uncompressed_size, .name = e.name, .reader = .{
        .vtable = &.{ .stream = Checked.stream },
        .buffer = try arena.alloc(u8, 64 * 1024),
        .seek = 0,
        .end = 0,
    } };
    m.reader = &m.checked.reader;
    return m;
}

/// A member's bytes as read, held at their end to the CRC-32 and size its central
/// directory entry records: a stored member has no other check, and a corrupt one
/// would read as wrong bytes.
const Checked = struct {
    in: *std.Io.Reader,
    crc: Crc32 = .{},
    n: u64 = 0,
    want_crc: u32,
    want_len: u64,
    name: []const u8,
    reader: std.Io.Reader,

    fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self: *Checked = @alignCast(@fieldParentPtr("reader", r));
        const data = limit.slice(try w.writableSliceGreedy(1));
        var vec: [1][]u8 = .{data};
        const k = self.in.readVec(&vec) catch |e| switch (e) {
            error.EndOfStream => {
                if (self.n == self.want_len and self.crc.final() == self.want_crc) return error.EndOfStream;
                var buf: [320]u8 = undefined;
                const msg = msgfmt.clipPrint(&buf, "zip member `{s}` does not match its CRC-32 and size: the archive is corrupt", .{self.name});
                return @errorCast(eval.explain(error.ReadFailed, msg));
            },
            else => |x| {
                const m: *const Member = @alignCast(@fieldParentPtr("checked", self));
                if (m.broke()) |why| {
                    var buf: [320]u8 = undefined;
                    const msg = msgfmt.clipPrint(&buf, "zip member `{s}`: the connection was lost before the whole of it arrived ({s}); run it again", .{ self.name, @errorName(why) });
                    return @errorCast(eval.explain(error.ReadFailed, msg));
                }
                return x;
            },
        };
        self.crc.update(data[0..k]);
        self.n += k;
        w.advance(k);
        return k;
    }
};

/// One identity-encoded GET for the member's compressed extent, streamed, so a
/// multi-gigabyte member costs a window of memory. A 200 (Range ignored) is skipped to `off`.
/// The store's headers are privileged, so a redirect to another origin drops its
/// credentials, and the Range with them, as `objstore.exchange` does.
fn streamRange(arena: std.mem.Allocator, m: *Member, rm: *pqdecode.Remote, off: u64, len: u64) !*std.Io.Reader {
    const range = try msgfmt.allocPrint(arena, "bytes={d}-{d}", .{ off, off + len - 1 });
    m.body = .{ .http = .{ .req = undefined, .response = undefined, .redirect_buf = undefined } };
    var prng = objstore.jitterPrng();
    var opening: RangeOpen = .{ .arena = arena, .h = &m.body.http, .rm = rm, .range = range };
    try objstore.retry(.{ .rand = prng.random(), .sleep = rm.sleep }, &opening, RangeOpen.attempt);
    errdefer drop(&m.body.http.req);
    const rdr = m.body.http.response.reader(try arena.alloc(u8, 64 * 1024));
    if (opening.whole) try rdr.discardAll64(off);
    return rdr;
}

/// One try at the answer's head, signed afresh and held to the archive's version. A
/// failed one drops its connection, the body it leaves unread with it.
const RangeOpen = struct {
    arena: std.mem.Allocator,
    h: *@FieldType(@FieldType(Member, "body"), "http"),
    rm: *pqdecode.Remote,
    range: []const u8,
    whole: bool = false,

    fn attempt(self: *RangeOpen) !objstore.Verdict {
        const h = self.h;
        const uri = scheme.parseUri(self.rm.url) catch return error.InvalidUrl;
        const extra = try self.rm.headers(self.arena, .GET, self.range);
        h.req = try self.rm.client.request(.GET, uri, .{ .privileged_headers = extra, .headers = .{ .accept_encoding = .omit } });
        errdefer drop(&h.req);
        h.req.sendBodiless() catch |e| return h.req.failure(e);
        h.response = h.req.receiveHead(&h.redirect_buf) catch |e| return h.req.failure(e);
        const head = try objstore.Response.ofHead(self.arena, &h.response.head);
        switch (head.code) {
            200, 206 => try self.rm.sameVersion(head),
            else => |code| {
                drop(&h.req);
                return head.failed(self.rm.statusError(code, ""));
            },
        }
        self.whole = head.code == 200;
        return .done;
    }
};

fn drop(req: *HttpClient.Request) void {
    if (req.connection) |c| c.closing = true;
    req.deinit();
}

const fx_two = @embedFile("../testdata/two_members.zip");
const fx_one = @embedFile("../testdata/one_member.zip");

fn writeFixture(a: std.mem.Allocator, tmp: *std.testing.TmpDir, name: []const u8, bytes: []const u8) ![]const u8 {
    try tmp.dir.writeFile(.{ .sub_path = name, .data = bytes });
    return tmp.dir.realpathAlloc(a, name);
}

test "openMember: a stored member streams and stops at its own end" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const m = try openMember(a, try writeFixture(a, &tmp, "t.zip", fx_two), "a.csv");
    defer m.close();
    const got = try m.reader.allocRemaining(a, .limited(1 << 20));
    try std.testing.expectEqualStrings("id,v\n1,x\n2,y\n", got);
}

test "openMember: a stored member whose bytes do not match its CRC-32 is refused at its end, not read wrong" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const bad = try a.dupe(u8, fx_two);
    const at = std.mem.indexOf(u8, bad, "1,x\n2,y").?;
    bad[at] = '9';
    const m = try openMember(a, try writeFixture(a, &tmp, "bad.zip", bad), "a.csv");
    defer m.close();
    try std.testing.expectError(error.ReadFailed, m.reader.allocRemaining(a, .limited(1 << 20)));
    try std.testing.expect(std.mem.indexOf(u8, @import("../../exec/eval.zig").takeFailure(error.ReadFailed).?, "a.csv") != null);
}

test "openMember: a deflated member inflates" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const m = try openMember(a, try writeFixture(a, &tmp, "t.zip", fx_two), "b.csv");
    defer m.close();
    const got = try m.reader.allocRemaining(a, .limited(1 << 20));
    try std.testing.expect(std.mem.startsWith(u8, got, "id,v\n0,row0\n"));
    try std.testing.expect(std.mem.endsWith(u8, got, "499,row499\n"));
    try std.testing.expectEqual(@as(usize, 501), std.mem.count(u8, got, "\n"));
}

test "openMember: one member needs no name, several refuse to guess" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const one = try writeFixture(a, &tmp, "one.zip", fx_one);
    const solo = try openMember(a, one, null);
    defer solo.close();
    try std.testing.expectEqualStrings("only.csv", solo.name);
    try std.testing.expectEqualStrings("id,v\n7,solo\n", try solo.reader.allocRemaining(a, .limited(1 << 20)));

    const two = try writeFixture(a, &tmp, "two.zip", fx_two);
    try std.testing.expectError(Error.ZipMemberAmbiguous, openMember(a, two, null));
    try std.testing.expectError(Error.ZipMemberNotFound, openMember(a, two, "nope.csv"));

    const ns = try names(a, two);
    try std.testing.expectEqual(@as(usize, 2), ns.len);
    try std.testing.expectEqualStrings("a.csv", ns[0]);
    try std.testing.expectEqualStrings("b.csv", ns[1]);
}

test "openMember: an HTTP:// archive in capitals streams its member by range" {
    const http_fake = @import("../../testing/http_fake.zig");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var srv: http_fake.RangeServer = undefined;
    try srv.start(fx_two, false);
    defer srv.stop();
    const lower = try srv.url(a, "/t.zip");
    const url = try std.mem.concat(a, u8, &.{ "HTTP", lower["http".len..] });

    const m = try openMember(a, url, "a.csv");
    defer m.close();
    try std.testing.expectEqualStrings("id,v\n1,x\n2,y\n", try m.reader.allocRemaining(a, .limited(1 << 20)));
}

test "openMember: an archive replaced after its directory was read is refused, not read at the old one's offsets" {
    const http_fake = @import("../../testing/http_fake.zig");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var srv: http_fake.RangeServer = undefined;
    try srv.start(fx_two, false);
    defer srv.stop();
    srv.tagged = true;
    const other = try a.dupe(u8, fx_two);
    const at = std.mem.indexOf(u8, other, "1,x").?;
    other[at + 2] = 'z';
    srv.later = other;
    srv.swap_at = 1;
    var book = Archive{ .arena = a, .path = try srv.url(a, "/t.zip") };
    defer book.close();
    (try book.member(a, "a.csv")).close();
    book.close();
    try std.testing.expectError(error.FileChanged, book.member(a, "a.csv"));
}

/// An object store whose every request carries a credential, so a test can see
/// which hosts it reaches; only the calls a ranged read makes are implemented.
const signed_store = struct {
    const provider: objstore.Provider = .{ .scheme = .s3, .empty_prefix = error.Unsupported, .missing = error.Unsupported, .vtable = &.{
        .parse = parse,
        .list_prefix = listPrefix,
        .request_headers = requestHeaders,
        .status_to_error = statusToError,
        .open_writer = openWriter,
        .put_if_absent = putIfAbsent,
    } };

    fn requestHeaders(_: *const anyopaque, arena: std.mem.Allocator, _: []const u8, range: []const u8) anyerror![]const std.http.Header {
        return arena.dupe(std.http.Header, &.{ .{ .name = "Authorization", .value = "secret" }, .{ .name = "Range", .value = range } });
    }

    fn statusToError(_: u16, _: []const u8) anyerror {
        return error.Unsupported;
    }

    fn parse(_: std.mem.Allocator, _: []const u8) anyerror!objstore.Object {
        return error.Unsupported;
    }

    fn listPrefix(_: std.mem.Allocator, _: *HttpClient, _: []const u8) anyerror![]objstore.Listed {
        return error.Unsupported;
    }

    fn openWriter(_: *const anyopaque, _: std.mem.Allocator, _: ?*HttpClient, _: []const u8) anyerror!objstore.Writer {
        return error.Unsupported;
    }

    fn putIfAbsent(_: *const anyopaque, _: std.mem.Allocator, _: *HttpClient, _: []const u8, _: []const u8, _: *[]const u8) anyerror!bool {
        return error.Unsupported;
    }
};

test "streamRange: a member's ranged GET keeps its store's credentials off a redirect to another host" {
    const http_fake = @import("../../testing/http_fake.zig");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var target: http_fake.FakeServer = undefined;
    try target.start(&.{http_fake.FakeServer.reply("200 OK", "", "abcdef")});
    defer target.stop();
    const moved = try msgfmt.allocPrint(a, "HTTP/1.1 307 Temporary Redirect\r\nlocation: {s}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", .{try target.url(a, "/b.zip")});
    var origin: http_fake.FakeServer = undefined;
    try origin.start(&.{moved});
    defer origin.stop();

    var client = HttpClient{ .allocator = std.testing.allocator };
    defer client.deinit();
    const url = try origin.url(a, "/a.zip");
    var rm: pqdecode.Remote = .{ .arena = a, .client = &client, .url = url, .total = 6, .object = .{ .provider = &signed_store.provider, .url = url, .ptr = &signed_store.provider } };
    const m = try a.create(Member);
    const r = try streamRange(a, m, &rm, 2, 3);
    defer m.body.http.req.deinit();
    try std.testing.expectEqualStrings("cde", try r.take(3));
    try std.testing.expect(std.mem.indexOf(u8, origin.headOf(0), "secret") != null);
    try std.testing.expect(std.mem.indexOf(u8, target.headOf(0), "secret") == null);
}

/// An archive of arbitrary bytes on disk: its directory listed, then the lone
/// member and each named one opened and read to its end, inflate and CRC check
/// included.
fn fuzzZip(_: void, input: []const u8) anyerror!void {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try writeFixture(a, &tmp, "f.zip", input);
    const all = names(a, path) catch return;
    fuzzMember(a, path, null);
    for (all[0..@min(all.len, 3)]) |n| fuzzMember(a, path, n);
}

fn fuzzMember(a: std.mem.Allocator, path: []const u8, want: ?[]const u8) void {
    const m = openMember(a, path, want) catch return;
    defer m.close();
    _ = m.reader.discardRemaining() catch {};
}

const fuzzZip_corpus = [_][]const u8{ fx_one, fx_two, @embedFile("../testdata/gz_member.zip") };

test "fuzz: zip directory and members survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzZip, .{ .corpus = &fuzzZip_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzZip, &fuzzZip_corpus);
}
