//! A lake table read as a source: a folder that holds a table format's log rather
//! than loose files. Read as a plain Parquet folder it returns rows the log has
//! removed, so a folder read probes for the log first (`detect`) and, finding one,
//! resolves it once (`resolve`) into the table's live files and its schema as a
//! Parquet `Layout`. Everything a Parquet folder does then applies: lanes,
//! projection, row-group statistics and ranged reads.
//!
//! Each format reads its own log (`delta.zig`, `iceberg.zig`); what a table read
//! needs beside it is here: how a path in a log maps to one basalt reads, how a
//! partition value's text becomes a typed value, and reading a log file whole
//! wherever it lives.

const std = @import("std");
const HttpClient = @import("../../net/http_std.zig");
const Bytes = @import("../bytes.zig").Bytes;
const Layout = @import("../parquet/fit.zig").Layout;
const Value = @import("../../exec/value.zig").Value;
const azure = @import("../../store/azure.zig");
const cast = @import("../../exec/eval/cast.zig");
const delta = @import("delta.zig");
const iceberg = @import("iceberg.zig");
const eval = @import("../../exec/eval.zig");
const folder = @import("../../store/folder.zig");
const formats = @import("../formats.zig");
const s3 = @import("../../store/s3.zig");
const scheme = @import("../../store/scheme.zig");
const stream = @import("../stream.zig");
const trace = @import("../../base/iotrace.zig");
const types = @import("../../lang/types.zig");
const objstore = @import("../../store/objstore.zig");
const remotefs = @import("../../store/remotefs.zig");
const http_client = @import("../../net/http_client.zig");
const testing = std.testing;

pub const Kind = enum {
    delta,
    iceberg,

    pub fn label(self: Kind) []const u8 {
        return switch (self) {
            .delta => "Delta",
            .iceberg => "Iceberg",
        };
    }

    /// The kind a `format` names, null for none or one that is no table format.
    pub fn of(f: ?formats.FileFormat) ?Kind {
        return std.meta.stringToEnum(Kind, @tagName(f orelse return null));
    }
};

pub const pin_keys = [_][]const u8{ "version", "snapshot_id", "timestamp", "changes_from", "changes_to" };

pub const At = struct {
    version: ?u64 = null,
    snapshot_id: ?i64 = null,
    timestamp_us: ?i64 = null,
    changes: ?Changes = null,

    pub const Point = union(enum) { version: u64, us: i64 };
    pub const Changes = struct { from: Point, to: ?Point = null };

    pub fn eql(a: At, b: At) bool {
        return a.version == b.version and a.snapshot_id == b.snapshot_id and a.timestamp_us == b.timestamp_us and std.meta.eql(a.changes, b.changes);
    }

    pub fn pinned(self: At) bool {
        return self.version != null or self.snapshot_id != null or self.timestamp_us != null or self.changes != null;
    }
};

pub const Resolved = struct {
    kind: Kind,
    root: []const u8,
    /// What EXPLAIN and `check` add after the root: "version 7, 12 files".
    label: []const u8,
    layout: *const Layout,
};

pub const Error = error{LakeTableRefused};

/// A table found in a folder; `listed` is its log's listing when finding it took
/// one, which resolving it then reads rather than listing again.
pub const Found = struct { kind: Kind, listed: ?[]const []const u8 = null };

/// The table format `root` (a folder path) holds, or null for a plain folder. A
/// listing that fails for any reason but the log's absence fails the read: reading
/// the folder plain instead would return the removed files' rows. Remotely a plain
/// folder costs a listing of each absent prefix, one request apiece. A folder
/// holding both a Delta log and Iceberg metadata (Delta UniForm) is read as Delta.
/// A local pattern holds no table.
pub fn detect(arena: std.mem.Allocator, root: []const u8) !?Found {
    if (folder.isPattern(root)) return null;
    if (@import("iceberg_catalog.zig").isUrl(root) or iceberg.isMetadataPath(root)) return .{ .kind = .iceberg };
    if (@import("unity_catalog.zig").isUrl(root)) return .{ .kind = .delta };
    if (try holdsDelta(arena, root)) |listed| return .{ .kind = .delta, .listed = listed.items };
    if (try holdsIceberg(arena, root)) |listed| return .{ .kind = .iceberg, .listed = listed.items };
    return null;
}

/// Whether `root` holds an Iceberg table's metadata files: remotely, the listing.
fn holdsIceberg(arena: std.mem.Allocator, root: []const u8) !?Listed {
    if (isHttp(root)) return null;
    const meta = try std.mem.concat(arena, u8, &.{ root, iceberg.metadata_dir });
    if (std.mem.indexOf(u8, root, "://") != null) {
        const got = folder.listRaw(arena, meta) catch |e| return if (absent(e)) null else e;
        for (got) |p| if (iceberg.metadataNumber(baseOf(p)) != null) return .{ .items = got };
        return null;
    }
    var dir = std.fs.cwd().openDir(meta, .{ .iterate = true }) catch |e| return if (absent(e)) null else e;
    defer dir.close();
    var it = dir.iterate();
    while (try it.next()) |e| if (iceberg.metadataNumber(e.name) != null) return .{};
    return null;
}

fn baseOf(p: []const u8) []const u8 {
    return if (std.mem.lastIndexOfScalar(u8, p, '/')) |i| p[i + 1 ..] else p;
}

/// When file `url` was last modified, in milliseconds since the epoch: a local
/// file's from the file system, an object's from its `Last-Modified` (`client`
/// made on first use); null when it is gone or the store gives no time.
pub fn modifiedMs(arena: std.mem.Allocator, url: []const u8, client: *?HttpClient) !?i64 {
    const span = trace.begin(.stat, url);
    defer span.finish();
    if (objstore.isUrl(url)) {
        if (client.* == null) client.* = http_client.initClient(arena);
        return (try objstore.parse(arena, url)).modifiedMs(arena, &client.*.?);
    }
    const s = std.fs.cwd().statFile(url) catch |e| return if (e == error.FileNotFound) null else e;
    return @as(i64, @intCast(@divTrunc(s.mtime, std.time.ns_per_ms)));
}

/// A listing, or none when a local folder was only opened.
pub const Listed = struct { items: ?[]const []const u8 = null };

fn holdsDelta(arena: std.mem.Allocator, root: []const u8) !?Listed {
    if (isHttp(root)) return null;
    const log = try std.mem.concat(arena, u8, &.{ root, delta.log_dir });
    if (std.mem.indexOf(u8, root, "://") != null) {
        const got = folder.listRaw(arena, log) catch |e| return if (absent(e)) null else e;
        return if (got.len > 0) .{ .items = got } else null;
    }
    var dir = std.fs.cwd().openDir(log, .{}) catch |e| return if (absent(e)) null else e;
    dir.close();
    return .{};
}

/// `root` as an absolute path when it is a relative local one, so paths a log
/// gives relative and absolute compare alike.
pub fn absoluteRoot(arena: std.mem.Allocator, root: []const u8) ![]const u8 {
    if (std.mem.indexOf(u8, root, "://") != null or std.fs.path.isAbsolute(root)) return root;
    const cwd = try std.process.getCwdAlloc(arena);
    return std.mem.concat(arena, u8, &.{ try std.fs.path.resolve(arena, &.{ cwd, root }), "/" });
}

/// Whether a listing or a read failed because nothing is there.
pub fn absent(e: anyerror) bool {
    return e == error.FileNotFound or e == error.NotDir or e == s3.Error.S3EmptyPrefix or
        e == azure.Error.AzureEmptyPrefix or e == error.SftpNoSuchFile or e == error.SmbNoSuchFile or
        e == error.HttpNotFound or e == s3.Error.S3KeyNotFound or e == azure.Error.AzureBlobNotFound;
}

/// Whether a read of `path` goes through `detect`: a folder, which may be a lake
/// table, a local pattern's files (`folder.isPattern`), which never are, or an
/// Iceberg table's metadata file (`…/metadata/*.metadata.json`), which pins the
/// table to that version.
pub fn isTablePath(path: []const u8) bool {
    return folder.isMany(path) or iceberg.isMetadataPath(path);
}

/// `root` read as a `kind` table; `listed` what `detect` listed, if it did.
pub fn resolve(arena: std.mem.Allocator, root: []const u8, kind: Kind, at: At, listed: ?[]const []const u8) !*const Resolved {
    return switch (kind) {
        .delta => delta.resolve(arena, root, at, listed),
        .iceberg => iceberg.resolve(arena, root, at, listed),
    };
}

/// How many table logs this process has replayed.
pub fn replays() u64 {
    return delta.replays.load(.monotonic) + iceberg.replays.load(.monotonic);
}

/// The tables one run resolved, so a statement replays each table's log once:
/// `check` resolves a script's local tables before the run starts, and planning a
/// statement resolves its tables again for pushdown, the source and its lanes. The
/// statement that first uses an entry `check` resolved reads that same snapshot,
/// its schema and its files alike. A used entry is retired as its statement ends,
/// so the next statement replays the log anew, and is kept until the run ends with
/// what that statement opened over it. A write retires every entry, and one no
/// statement used is freed then: it may hold the files the write replaced. Each
/// entry has its own arena. A sequential loop row has a memo of its own, freed
/// with the row; not thread-safe, so a PARALLEL loop's rows resolve alone.
pub const Memo = struct {
    gpa: std.mem.Allocator,
    entries: std.ArrayListUnmanaged(Entry) = .empty,
    /// Set as the run starts, after `check`: an entry found or resolved from then
    /// on is the running statement's.
    running: bool = false,

    const State = enum { unused, used, retired };

    const Entry = struct {
        root: []const u8,
        kind: Kind,
        at: At,
        table: *const Resolved,
        arena: *std.heap.ArenaAllocator,
        state: State,
        ns: u64 = 0,
    };

    pub fn init(gpa: std.mem.Allocator) Memo {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Memo) void {
        for (self.entries.items) |e| self.free(e.arena);
        self.entries.deinit(self.gpa);
    }

    /// The live entry for `root` at `at`, of `kind` or, without one, of any kind.
    pub fn find(self: *Memo, root: []const u8, kind: ?Kind, at: At) ?*const Resolved {
        for (self.entries.items) |*e| {
            if (e.state == .retired or !e.at.eql(at) or !std.mem.eql(u8, e.root, root)) continue;
            if (kind) |k| if (e.kind != k) continue;
            if (self.running) {
                if (e.state == .unused) trace.record(.replay, e.root, e.ns, e.table.layout.files.len);
                e.state = .used;
            }
            return e.table;
        }
        return null;
    }

    /// `root` read as a `kind` table at `at`, its log replayed only when no live
    /// entry holds it.
    pub fn resolve(self: *Memo, root: []const u8, kind: Kind, at: At, listed: ?[]const []const u8) !*const Resolved {
        if (self.find(root, kind, at)) |t| return t;
        try self.entries.ensureUnusedCapacity(self.gpa, 1);
        const ar = try self.gpa.create(std.heap.ArenaAllocator);
        ar.* = .init(self.gpa);
        errdefer self.free(ar);
        const a = ar.allocator();
        const own = try a.dupe(u8, root);
        const t0 = std.time.Instant.now() catch null;
        const t = switch (kind) {
            .delta => try delta.resolve(a, own, at, listed),
            .iceberg => try iceberg.resolve(a, own, at, listed),
        };
        const ns = if (t0) |s| (std.time.Instant.now() catch s).since(s) else 0;
        self.entries.appendAssumeCapacity(.{ .root = own, .kind = kind, .at = at, .table = t, .arena = ar, .state = if (self.running) .used else .unused, .ns = ns });
        return t;
    }

    /// A statement ended: the entries it used are retired, and after a write every
    /// entry is, one no statement used freed.
    pub fn endStatement(self: *Memo, wrote: bool) void {
        var i: usize = 0;
        while (i < self.entries.items.len) {
            const e = &self.entries.items[i];
            if (e.state == .used or (wrote and e.state == .unused)) {
                if (e.state == .unused) {
                    self.free(e.arena);
                    _ = self.entries.swapRemove(i);
                    continue;
                }
                e.state = .retired;
            }
            i += 1;
        }
    }

    fn free(self: *Memo, ar: *std.heap.ArenaAllocator) void {
        ar.deinit();
        self.gpa.destroy(ar);
    }
};

pub fn isHttp(path: []const u8) bool {
    return scheme.ofCased(path).has(.http);
}

/// A refusal carrying its account, which the read reports as is.
pub inline fn refuse(comptime fmt: []const u8, args: anytype) anyerror {
    return stream.explainf(Error.LakeTableRefused, fmt, args);
}

/// A whole file of a table's log, wherever it lives.
pub fn readWhole(arena: std.mem.Allocator, path: []const u8) ![]const u8 {
    const span = trace.begin(.log_read, path);
    defer span.finish();
    const src = try Bytes.open(arena, path);
    defer src.close();
    const n = std.math.cast(usize, src.size()) orelse return error.FileTooBig;
    if (n == 0) return "";
    return src.range(arena, 0, n);
}

/// `%XX` escapes decoded, as a log's URI paths need; a malformed escape is kept.
pub const percentDecode = @import("../../base/percent.zig").decode;

/// A path a log names as one basalt reads: relative ones under `root`, `file:` URIs
/// as local paths, Hadoop's `s3a://` and `s3n://` as `s3://`, and an ADLS
/// `abfs[s]://container@account.dfs.core.windows.net/p` as `az://account/container/p`.
/// A `file:` URI whose path is not absolute, or would read as a URL (holds `://`),
/// is refused, so what it maps to is always a local path.
pub fn mapPath(arena: std.mem.Allocator, root: []const u8, p: []const u8) ![]const u8 {
    if (std.mem.startsWith(u8, p, "file:")) {
        var rest = p["file:".len..];
        if (std.mem.startsWith(u8, rest, "//")) {
            rest = rest[2..];
            const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return badScheme(p);
            const host = rest[0..slash];
            if (host.len > 0 and !std.mem.eql(u8, host, "localhost")) return badScheme(p);
            rest = rest[slash..];
        }
        if (!std.mem.startsWith(u8, rest, "/") or scheme.of(rest) != .local)
            return refuse("path `{s}` is a file: URI whose path is not absolute or holds `://`; a file: URI names a local file by its absolute path (file:///data/t/a.parquet), and a URL is named as itself (s3://b/t/a.parquet)", .{p});
        return rest;
    }
    for ([_][]const u8{ "s3a://", "s3n://" }) |pre| if (std.mem.startsWith(u8, p, pre))
        return std.mem.concat(arena, u8, &.{ "s3://", p[pre.len..] });
    for ([_][]const u8{ "abfss://", "abfs://" }) |pre| if (std.mem.startsWith(u8, p, pre)) {
        const rest = p[pre.len..];
        const at = std.mem.indexOfScalar(u8, rest, '@') orelse return badScheme(p);
        if (std.mem.indexOfAny(u8, rest[0..at], "/\\") != null) return badScheme(p);
        const slash = std.mem.indexOfScalarPos(u8, rest, at, '/') orelse rest.len;
        const host = rest[at + 1 .. slash];
        const dot = std.mem.indexOfScalar(u8, host, '.') orelse return badScheme(p);
        return std.mem.concat(arena, u8, &.{ "az://", host[0..dot], "/", rest[0..at], rest[slash..] });
    };
    for ([_][]const u8{ "s3://", "az://", "sftp://", "smb://", "http://", "https://" }) |pre|
        if (std.mem.startsWith(u8, p, pre)) return p;
    if (std.mem.indexOf(u8, p, "://") != null) return badScheme(p);
    if (std.mem.startsWith(u8, p, "/")) return p;
    return std.mem.concat(arena, u8, &.{ root, p });
}

/// Where basalt reads a path the log or catalog of the table at `root` names:
/// `mapPath`'s path, taken below `root` when it is below `home` (the location the
/// table's metadata records, mapped and ending in `/`; "" for none), and refused
/// when it is outside the table's own store (`sameStore`), so a log cannot point a
/// read at another bucket or host, or at the local disk. A path with a `..` part
/// is refused too: no table format names one, and a path-style S3 or Azure
/// endpoint that resolves it would read past the table's bucket or container.
pub fn readPath(arena: std.mem.Allocator, root: []const u8, home: []const u8, p: []const u8) ![]const u8 {
    const m = try mapPath(arena, root, p);
    const at = if (home.len > 0 and std.mem.startsWith(u8, m, home)) try std.mem.concat(arena, u8, &.{ root, m[home.len..] }) else m;
    if (climbs(p) or climbs(at))
        return refuse("table `{s}` names `{s}`, a path with a `..` part: a Delta or Iceberg table names its files by paths that never climb, and a store that resolves `..` would read past the table's bucket or container; name the file by its own path", .{ root, p });
    if (sameStore(root, at)) return at;
    return refuse("table `{s}` names `{s}`, which is outside the table's own store: a lake table's data, manifest, metadata and deletion vector files are read only from the store its root is in (the same s3 bucket, azure account and container, sftp, ftp or http host, smb host and share, or the local disk for a local table); copy the file into that store", .{ root, p });
}

/// Whether `path` is in the store `root` is in: the same scheme and, remotely, the
/// same s3 bucket, azure account and container, smb host and share, or sftp, ftp
/// or http(s) host and port, whatever user either URL carries; any local path for
/// a local root.
fn sameStore(root: []const u8, path: []const u8) bool {
    const s = scheme.of(root);
    if (scheme.of(path) != s) return false;
    const parts: usize = switch (s) {
        .local => return true,
        .other => return false,
        .s3, .sftp, .ftp, .http, .https => 1,
        .az, .smb => 2,
    };
    var a = std.mem.splitScalar(u8, scheme.Scheme.rest(root), '/');
    var b = std.mem.splitScalar(u8, scheme.Scheme.rest(path), '/');
    const named = s == .s3 or s == .az;
    for (0..parts) |i| {
        const x = a.next() orelse return false;
        const y = b.next() orelse return false;
        if (i == 0 and !named) {
            const p = endpoint(s, root) orelse return false;
            const q = endpoint(s, path) orelse return false;
            if (!std.ascii.eqlIgnoreCase(p.host, q.host) or p.port != q.port) return false;
        } else if (!(if (named) std.mem.eql(u8, x, y) else std.ascii.eqlIgnoreCase(x, y))) return false;
    }
    return true;
}

/// The host and port a request for `url` (of scheme `s`) reaches, read by the
/// parser that request is: std.Uri for http(s), whose authority ends at the first
/// `/`, `?` or `#`, and `remotefs.authority` before the first `/` for sftp, ftp
/// and smb. Null when that parser takes no host from it.
fn endpoint(s: scheme.Scheme, url: []const u8) ?remotefs.Authority {
    if (s.has(.http)) {
        const u = scheme.parseUri(url) catch return null;
        return .{ .host = switch (u.host orelse return null) {
            .raw, .percent_encoded => |h| h,
        }, .port = u.port };
    }
    const rest = scheme.Scheme.rest(url);
    return remotefs.authority(rest[0 .. std.mem.indexOfScalar(u8, rest, '/') orelse rest.len]);
}

/// Whether `path` is below the table folder `root` (ending in `/`) with no `..`
/// part to climb out of it: the only files a table's maintenance or commit may
/// delete, whatever its metadata names.
pub fn within(root: []const u8, path: []const u8) bool {
    if (!std.mem.endsWith(u8, root, "/") or !std.mem.startsWith(u8, path, root)) return false;
    return !climbs(path[root.len..]);
}

/// Whether `path` has a `..` part, its parts split at `/` or `\`.
fn climbs(path: []const u8) bool {
    var it = std.mem.splitAny(u8, path, "/\\");
    while (it.next()) |part| if (std.mem.eql(u8, part, "..")) return true;
    return false;
}

/// Whether catalog `uri` is reached on this machine: its host is `localhost`, an
/// address in 127.0.0.0/8, or `::1`. Only such a catalog may give a table a local
/// location, so another machine's catalog cannot have this one's disk read and written.
pub fn onLoopback(uri: []const u8) bool {
    const host = (endpoint(.http, uri) orelse return false).host;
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

/// A pin on a folder that is no table: refused, as reading it plain would ignore
/// the version asked for.
pub fn notPinnable(root: []const u8) anyerror {
    return refuse("`version`, `snapshot_id` and `timestamp` pin a Delta or Iceberg table; folder `{s}` holds neither a _delta_log/ nor Iceberg metadata/", .{root});
}

fn badScheme(p: []const u8) anyerror {
    return refuse("path `{s}` has a scheme basalt does not read (file, s3, s3a, az, abfss, http, sftp, smb)", .{p});
}

/// A partition value's text as a value of its column's type: null, or empty for
/// any type, is NULL; dates, timestamps (with a space or ISO `T`, and an optional
/// `Z`), numbers and booleans as text; binary as its characters' codes. Null when
/// the text is not of that type.
pub fn partitionValue(arena: std.mem.Allocator, text: ?[]const u8, ty: types.Type) !?Value {
    const t = text orelse return .null;
    if (t.len == 0) return .null;
    switch (ty.kind) {
        .string => return .{ .string = t },
        .bytes => {
            var out = std.array_list.Managed(u8).init(arena);
            var it = (std.unicode.Utf8View.init(t) catch return .{ .bytes = t }).iterator();
            while (it.nextCodepoint()) |c| {
                if (c > 0xFF) return .{ .bytes = t };
                try out.append(@intCast(c));
            }
            return .{ .bytes = out.items };
        },
        else => return cast.castValueTyped(arena, .{ .string = t }, ty) catch null,
    }
}

test "mapPath: relative, file:, s3a and abfss paths, and a scheme basalt does not read" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try testing.expectEqualStrings("/t/x=1/a.parquet", try mapPath(a, "/t/", "x=1/a.parquet"));
    try testing.expectEqualStrings("/data/t/a.parquet", try mapPath(a, "/t/", "file:///data/t/a.parquet"));
    try testing.expectEqualStrings("/data/t/a.parquet", try mapPath(a, "/t/", "file:/data/t/a.parquet"));
    try testing.expectEqualStrings("s3://b/t/a.parquet", try mapPath(a, "/t/", "s3a://b/t/a.parquet"));
    try testing.expectEqualStrings("az://acct/ctr/t/a.parquet", try mapPath(a, "/t/", "abfss://ctr@acct.dfs.core.windows.net/t/a.parquet"));
    try testing.expectError(Error.LakeTableRefused, mapPath(a, "/t/", "hdfs://nn/t/a.parquet"));
    try testing.expect(std.mem.indexOf(u8, eval.takeFailure(Error.LakeTableRefused).?, "`hdfs://nn/t/a.parquet`") != null);
    for ([_][]const u8{ "file:///tmp/x://y/a.parquet", "file:http://evil.com/x", "file:s3://b/t/a.parquet", "file:t/a.parquet", "file://localhost/a://b/c" }) |p| {
        try testing.expectError(Error.LakeTableRefused, mapPath(a, "/t/", p));
        try testing.expect(std.mem.indexOf(u8, eval.takeFailure(Error.LakeTableRefused).?, "a file: URI names a local file by its absolute path") != null);
    }
    try testing.expectEqualStrings("ts=2026-01-01 00:00:00/a b.parquet", try percentDecode(a, "ts=2026-01-01%2000%3A00%3A00/a%20b.parquet"));
    try testing.expectEqualStrings("100%", try percentDecode(a, "100%"));
    try testing.expectEqualStrings("%zz", try percentDecode(a, "%zz"));
}

test "readPath: a path a log names is read only in the table's own store, anywhere in it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try testing.expectEqualStrings("s3://b/t/x=1/a.parquet", try readPath(a, "s3://b/t/", "", "x=1/a.parquet"));
    try testing.expectEqualStrings("s3://b/other/a.parquet", try readPath(a, "s3://b/t/", "", "s3a://b/other/a.parquet"));
    try testing.expectEqualStrings("/data/clone/a.parquet", try readPath(a, "t/", "", "file:///data/clone/a.parquet"));
    try testing.expectEqualStrings("/copy/t/data/a.parquet", try readPath(a, "/copy/t/", "s3://prod/t/", "s3://prod/t/data/a.parquet"));
    try testing.expectEqualStrings("az://acct/ctr/o/a.parquet", try readPath(a, "az://acct/ctr/t/", "", "abfss://ctr@acct.dfs.core.windows.net/o/a.parquet"));
    try testing.expectEqualStrings("sftp://h:2222/x/a.parquet", try readPath(a, "sftp://u@H:2222/t/", "", "sftp://h:2222/x/a.parquet"));
    try testing.expectEqualStrings("smb://H/Share/x/a.parquet", try readPath(a, "smb://d;u@h/share/t/", "", "smb://H/Share/x/a.parquet"));
    try testing.expectEqualStrings("https://u@Good.com/o/a.parquet?v=1", try readPath(a, "https://good.com/t/", "", "https://u@Good.com/o/a.parquet?v=1"));
    const refused = [_][2][]const u8{
        .{ "s3://b/t/", "file:///home/u/x.parquet" },
        .{ "s3://b/t/", "/home/u/x.parquet" },
        .{ "s3://b/t/", "s3://other/t/a.parquet" },
        .{ "s3://b/t/", "az://b/t/a.parquet" },
        .{ "az://acct/ctr/t/", "az://acct/other/t/a.parquet" },
        .{ "az://acct/ctr/t/", "abfss://ctr@evil.dfs.core.windows.net/t/a.parquet" },
        .{ "sftp://h/t/", "sftp://h:2222/t/a.parquet" },
        .{ "sftp://h/t/", "sftp://u@evil/t/a.parquet" },
        .{ "smb://h/share/t/", "smb://h/other/t/a.parquet" },
        .{ "smb://h/share/t/", "smb://evil/share/t/a.parquet" },
        .{ "https://h/t/", "http://h/t/a.parquet" },
        .{ "https://good.com/t/", "https://evil.com?@good.com/x" },
        .{ "https://good.com/t/", "https://evil.com#@good.com/x" },
        .{ "https://good.com/t/", "https://good.com:8443/t/a.parquet" },
        .{ "/t/", "smb://127.0.0.1/share/a.parquet" },
        .{ "t/", "s3://b/t/a.parquet" },
        .{ "/copy/t/", "s3://prod/elsewhere/a.parquet" },
    };
    for (refused) |c| {
        try testing.expectError(Error.LakeTableRefused, readPath(a, c[0], if (std.mem.startsWith(u8, c[0], "/copy")) "s3://prod/t/" else "", c[1]));
        const why = eval.takeFailure(Error.LakeTableRefused).?;
        try testing.expect(std.mem.indexOf(u8, why, "outside the table's own store") != null);
        var shown_buf: [256]u8 = undefined;
        try testing.expect(std.mem.indexOf(u8, why, @import("../../base/url.zig").shownIn(&shown_buf, c[1])) != null);
    }
    const climbing = [_][2][]const u8{
        .{ "az://acct/ctr/t/", "../../other/a.parquet" },
        .{ "s3://b/t/", "s3://b/t/../../other/a.parquet" },
        .{ "s3://b/t/", "x=1/..\\..\\a.parquet" },
        .{ "/t/", "file:///t/../etc/passwd" },
        .{ "https://h/t/", "https://h/t/data/../../x/a.parquet" },
    };
    for (climbing) |c| {
        try testing.expectError(Error.LakeTableRefused, readPath(a, c[0], "", c[1]));
        try testing.expect(std.mem.indexOf(u8, eval.takeFailure(Error.LakeTableRefused).?, "a path with a `..` part") != null);
    }
    for ([_][]const u8{ "abfss://ctr/..@acct.dfs.core.windows.net/other/a.parquet", "abfs://ctr\\..@acct.dfs.core.windows.net/other/a.parquet" }) |p| {
        try testing.expectError(Error.LakeTableRefused, readPath(a, "az://acct/ctr/t/", "", p));
        _ = eval.takeFailure(Error.LakeTableRefused);
    }
    try testing.expectEqualStrings("s3://b/t/a..b/c...parquet", try readPath(a, "s3://b/t/", "", "a..b/c...parquet"));
}

test "within: a table deletes only paths below its folder, none climbing out by `..`" {
    try testing.expect(within("/t/", "/t/metadata/v1.metadata.json"));
    try testing.expect(within("s3://b/t/", "s3://b/t/data/x=1/a.parquet"));
    try testing.expect(within("t/", "t/data/a..b.parquet"));
    try testing.expect(!within("/t/", "/tx/a.parquet"));
    try testing.expect(!within("/t", "/t/a.parquet"));
    try testing.expect(!within("/t/", "/t/../etc/passwd"));
    try testing.expect(!within("/t/", "/t/data/..\\..\\x"));
    try testing.expect(!within("s3://b/t/", "s3://b/other/a.parquet"));
    try testing.expect(!within("s3://b/t/", "/home/u/victim.json"));
}

test "partitionValue: every type, empty and null text as NULL, both timestamp forms" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const T = types.Type;
    try testing.expect((try partitionValue(a, null, T.init(.int))).? == .null);
    try testing.expect((try partitionValue(a, "", T.init(.string))).? == .null);
    try testing.expectEqual(@as(i64, -7), (try partitionValue(a, "-7", T.init(.int))).?.int);
    try testing.expectEqual(@as(f64, 1.5), (try partitionValue(a, "1.5", T.init(.float))).?.float);
    try testing.expectEqual(true, (try partitionValue(a, "true", T.init(.bool))).?.bool);
    try testing.expectEqual(@as(i32, 20454), (try partitionValue(a, "2026-01-01", T.init(.date))).?.date);
    const us: i64 = 20454 * 86_400_000_000 + 3_600_000_000 + 500_000;
    try testing.expectEqual(us, (try partitionValue(a, "2026-01-01 01:00:00.5", T.init(.timestamp))).?.timestamp);
    try testing.expectEqual(us, (try partitionValue(a, "2026-01-01T01:00:00.500000Z", T.init(.timestamp))).?.timestamp);
    try testing.expectEqual(@as(i128, 1050), (try partitionValue(a, "10.5", T.decimal(10, 2))).?.decimal.unscaled);
    try testing.expectEqualStrings("\x01\x02", (try partitionValue(a, "\u{1}\u{2}", T.init(.bytes))).?.bytes);
    try testing.expectEqualStrings("eu", (try partitionValue(a, "eu", T.init(.string))).?.string);
    try testing.expect(try partitionValue(a, "x", T.init(.int)) == null);
}

test {
    _ = @import("delta.zig");
    _ = @import("delta_maint.zig");
    _ = @import("variant.zig");
    _ = @import("delta_changes.zig");
    _ = @import("delta_checkpoint.zig");
    _ = @import("delta_dv.zig");
    _ = @import("delta_log.zig");
    _ = @import("delta_merge.zig");
    _ = @import("delta_dml.zig");
    _ = @import("delta_types.zig");
    _ = @import("delta_write.zig");
    _ = @import("iceberg.zig");
    _ = @import("iceberg_catalog.zig");
    _ = @import("iceberg_avro.zig");
    _ = @import("iceberg_write.zig");
    _ = @import("iceberg_dml.zig");
    _ = @import("iceberg_maint.zig");
    _ = @import("history.zig");
    _ = @import("delta_uniform.zig");
    _ = @import("unity_catalog.zig");
    _ = @import("iceberg_types.zig");
    _ = @import("roaring.zig");
}
