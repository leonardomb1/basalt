//! A folder read: a path ending in `/` — local, `sftp://`, `smb://`, `s3://` or `az://` —
//! is every file under it, subfolders included, as one table. Names starting
//! with `_` or `.` are skipped at any depth: `_SUCCESS`, `_temporary/`, `.crc`
//! are what Spark and Hadoop leave beside the data. The listing is sorted by
//! path, so the first file (whose schema the rest must match) and the order
//! rows arrive in do not depend on how a server lists. With no `format`, a
//! folder must hold one kind of file (`formats.zig` says which a folder reads); two kinds are
//! refused, as one table cannot be read from both, and `Verdict.mixed` names one
//! file of each. A local pattern (`isPattern`) is read the same way, its files
//! the ones `glob.zig` matches, in the same order.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const formats = @import("../format/formats.zig");
const glob = @import("glob.zig");
const http_client = @import("../net/http_client.zig");
const objstore = @import("objstore.zig");
const sftp = @import("sftp.zig");
const smb = @import("smb.zig");
const splitArchive = @import("../format/stream.zig").splitArchive;
const trace = @import("../base/iotrace.zig");

pub fn isFolder(path: []const u8) bool {
    return path.len > 0 and path[path.len - 1] == '/';
}

/// Whether a read of `path` is of the local files a pattern matches (`glob.zig`):
/// not a URL, and not an archive or one of its members, which name one file.
pub fn isPattern(path: []const u8) bool {
    return glob.hasGlob(path) and splitArchive(path) == null;
}

/// Whether a read of `path` is of many files as one table: a folder or a pattern.
pub fn isMany(path: []const u8) bool {
    return isFolder(path) or isPattern(path);
}

/// What a message calls `path`, read as many files.
pub fn noun(path: []const u8) []const u8 {
    return if (isPattern(path)) "pattern" else "folder";
}

pub fn list(arena: std.mem.Allocator, path: []const u8) ![]const []const u8 {
    if (isPattern(path)) {
        var span = trace.begin(.list, path);
        defer span.finish();
        const got = try glob.expand(arena, path);
        span.items = got.len;
        return got;
    }
    var out = std.array_list.Managed([]const u8).init(arena);
    for (try listRaw(arena, path)) |f| if (!hidden(below(f, path))) try out.append(f);
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, a: []const u8, b: []const u8) bool {
            return std.mem.lessThan(u8, a, b);
        }
    }.lt);
    return out.items;
}

/// Every file under `path`, hidden ones included, in the order the listing gave:
/// what a table's log (`_delta_log/`) is read from. An SFTP or SMB listing still
/// leaves out subfolders starting `_` or `.`.
pub fn listRaw(arena: std.mem.Allocator, path: []const u8) ![]const []const u8 {
    var span = trace.begin(.list, path);
    defer span.finish();
    span.items = 0;
    var out = std.array_list.Managed([]const u8).init(arena);
    if (sftp.isUrl(path) or smb.isUrl(path)) {
        const names = if (sftp.isUrl(path)) try sftp.listPrefix(arena, path) else try smb.listPrefix(arena, path);
        for (names) |n| try out.append(try std.mem.concat(arena, u8, &.{ path, n }));
    } else if (objstore.isUrl(path)) {
        var client = http_client.initClient(arena);
        defer client.deinit();
        try out.appendSlice(try objstore.listPrefix(arena, &client, path));
    } else {
        var dir = try std.fs.cwd().openDir(path, .{ .iterate = true });
        defer dir.close();
        var w = try dir.walk(arena);
        defer w.deinit();
        while (try w.next()) |en| {
            if (en.kind != .file) continue;
            try out.append(try msgfmt.allocPrint(arena, "{s}{s}", .{ path, en.path }));
        }
    }
    span.items = out.items.len;
    return out.items;
}

pub fn below(url: []const u8, folder: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, url, folder)) url[folder.len..] else url;
}

fn hidden(rel: []const u8) bool {
    var it = std.mem.tokenizeAny(u8, rel, "/\\");
    while (it.next()) |part| if (part[0] == '_' or part[0] == '.') return true;
    return false;
}

pub const Kind = formats.FileFormat;

fn isKind(name: []const u8, kind: Kind) bool {
    return formats.inFolder(formats.of(kind), name);
}

pub const Named = struct { kind: Kind, file: []const u8 };

pub const Verdict = union(enum) {
    kind: Kind,
    empty,
    neither,
    mixed: struct { a: Named, b: Named },
};

pub fn kindOf(files: []const []const u8) Verdict {
    var first: [std.meta.fields(Kind).len]?[]const u8 = @splat(null);
    for (files) |f| inline for (std.meta.fields(Kind), 0..) |k, i| {
        if (first[i] == null and isKind(f, @enumFromInt(k.value))) first[i] = f;
    };
    var found: ?Named = null;
    for (first, 0..) |f, i| {
        const name = f orelse continue;
        const here = Named{ .kind = @enumFromInt(i), .file = name };
        if (found) |a| return .{ .mixed = .{ .a = a, .b = here } };
        found = here;
    }
    if (found) |a| return .{ .kind = a.kind };
    return if (files.len == 0) .empty else .neither;
}

pub fn only(arena: std.mem.Allocator, files: []const []const u8, kind: Kind) ![]const []const u8 {
    var out = std.array_list.Managed([]const u8).init(arena);
    for (files) |f| {
        if (isKind(f, kind)) try out.append(f);
    }
    return out.items;
}

pub fn label(kind: Kind) []const u8 {
    return formats.of(kind).label;
}

test "folder: hidden parts, kinds, a local walk sorted" {
    try std.testing.expect(hidden("_SUCCESS"));
    try std.testing.expect(hidden("year=2026/_temporary/x.parquet"));
    try std.testing.expect(hidden("part-0.parquet/.crc"));
    try std.testing.expect(!hidden("year=2026/month=10/part-0.parquet"));

    const pq = [_][]const u8{ "d/a.parquet", "d/notes.pdf" };
    try std.testing.expectEqual(Kind.parquet, kindOf(&pq).kind);
    const mixed = [_][]const u8{ "d/a.parquet", "d/b.CSV" };
    try std.testing.expectEqualStrings("d/b.CSV", kindOf(&mixed).mixed.a.file);
    const js = [_][]const u8{ "d/a.ndjson.gz", "d/b.jsonl" };
    try std.testing.expectEqual(Kind.json, kindOf(&js).kind);
    const pics = [_][]const u8{"d/x.png"};
    try std.testing.expect(kindOf(&pics) == .neither);
    try std.testing.expect(kindOf(&.{}) == .empty);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("year=2026/month=10");
    try tmp.dir.makePath("_temporary");
    for ([_][]const u8{ "year=2026/month=10/b.parquet", "year=2026/a.parquet", "_temporary/x.parquet", "_SUCCESS" }) |f|
        try tmp.dir.writeFile(.{ .sub_path = f, .data = "" });
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const root = try tmp.dir.realpathAlloc(ar.allocator(), ".");
    const base = try msgfmt.allocPrint(ar.allocator(), "{s}/", .{root});
    const got = try list(ar.allocator(), base);
    try std.testing.expectEqual(@as(usize, 2), got.len);
    try std.testing.expect(std.mem.endsWith(u8, got[0], "year=2026/a.parquet"));
    try std.testing.expect(std.mem.endsWith(u8, got[1], "year=2026/month=10/b.parquet"));
}

test "folder: a local pattern reads as many files, listed by what it matches, sorted; a URL or an archive is one" {
    try std.testing.expect(isPattern("/d/hits_*.parquet") and isMany("/d/hits_*.parquet"));
    try std.testing.expect(isMany("/d/") and !isPattern("/d/"));
    try std.testing.expect(!isMany("/d/hits_1.parquet"));
    try std.testing.expect(!isPattern("s3://b/hits_*.parquet"));
    try std.testing.expect(!isPattern("/d/a.zip :: x*.csv") and !isPattern("/d/*.zip"));
    try std.testing.expectEqualStrings("pattern", noun("/d/[ab].parquet"));
    try std.testing.expectEqualStrings("folder", noun("/d/"));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    for ([_][]const u8{ "h_2.parquet", "h_10.parquet", "h_1.parquet", ".h_3.parquet", "x.parquet" }) |f|
        try tmp.dir.writeFile(.{ .sub_path = f, .data = "" });
    try tmp.dir.makePath("h_dir.parquet");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const root = try tmp.dir.realpathAlloc(ar.allocator(), ".");
    const got = try list(ar.allocator(), try msgfmt.allocPrint(ar.allocator(), "{s}/h_*.parquet", .{root}));
    try std.testing.expectEqual(@as(usize, 3), got.len);
    for (got, [_][]const u8{ "/h_1.parquet", "/h_10.parquet", "/h_2.parquet" }) |g, want| try std.testing.expect(std.mem.endsWith(u8, g, want));
    try std.testing.expectEqual(@as(usize, 0), (try list(ar.allocator(), try msgfmt.allocPrint(ar.allocator(), "{s}/none_*", .{root}))).len);
}
