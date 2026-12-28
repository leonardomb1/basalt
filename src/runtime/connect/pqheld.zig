//! The Parquet files a statement reads over a network, each sized and its footer
//! read once however many times it is opened: the estimates that choose a join's
//! held side count its rows, the lanes decide how to split it, and the read goes on
//! over the same footer. What came over HTTP with it, all of a small file or of any
//! from a server that ignores ranges, is kept for every reader and lane, never asked
//! for again; over SFTP and SMB the next reader takes the open file.
//!
//! The files live in the outermost pipeline's `Files` (`Env.Pipe.pq_files`), which
//! the pipelines run into memory within it share, and are closed as it ends: a later
//! statement may find the file rewritten.

const std = @import("std");
const Bytes = pqdecode.Bytes;
const Env = @import("../env.zig").Env;
const bytes = @import("../../format/bytes.zig");
const parseFooterOf = @import("../../format/parquet/folder.zig").parseFooterOf;
const pqdecode = @import("../../format/parquet/read.zig");
const types = @import("../../lang/types.zig");

/// One file's footer and version. `src` is what it was read over: readers share it,
/// or the first takes it.
const Footer = struct {
    md: @FieldType(pqdecode.Reader, "md"),
    start: u64,
    version: bytes.Version,
    src: ?Bytes,
};

/// `footer` null for a file that could not be opened, which its read opens again
/// to say why.
const File = struct { path: []const u8, footer: ?Footer };

pub const Files = struct {
    list: std.ArrayListUnmanaged(*File) = .empty,
    aheads: std.ArrayListUnmanaged(*pqdecode.Ahead) = .empty,

    pub fn close(self: *Files) void {
        for (self.aheads.items) |a| a.close();
        self.aheads.clearRetainingCapacity();
        for (self.list.items) |f| if (f.footer) |*ft| {
            if (ft.src) |s| s.close();
            ft.src = null;
        };
    }

    fn find(self: *const Files, path: []const u8) ?*File {
        for (self.list.items) |f| if (std.mem.eql(u8, f.path, path)) return f;
        return null;
    }

    /// Opens `path` and reads its footer, remembering a failure too.
    fn add(self: *Files, arena: std.mem.Allocator, path: []const u8) !*File {
        const f = try arena.create(File);
        f.* = .{ .path = path, .footer = null };
        try self.list.append(arena, f);
        const src = try Bytes.openEnd(arena, path, null);
        errdefer src.close();
        var start: u64 = 0;
        const md = try parseFooterOf(arena, src, path, &start);
        f.footer = .{ .md = md, .start = start, .version = src.version(), .src = src };
        return f;
    }
};

fn filesFor(env: *Env, path: []const u8) ?*Files {
    if (!pqdecode.Reader.isPath(path) or !bytes.overNetwork(path)) return null;
    return env.pipe.pq_files;
}

pub const Counts = struct { rows: ?u64, bytes: u64 };

/// The rows and bytes of the Parquet file `path` names over a network, null when it
/// is no such file or could not be read.
pub fn counts(env: *Env, path: []const u8) ?Counts {
    const files = filesFor(env, path) orelse return null;
    const f = files.find(path) orelse files.add(env.arena, path) catch return null;
    const ft = f.footer orelse return null;
    return .{ .rows = std.math.cast(u64, ft.md.num_rows), .bytes = ft.version.size };
}

/// The ETag of the Parquet file `path` as its open found it, which every read of it in
/// the statement is held to; null when it is no such file, or came with none, or is
/// not open yet and `reads` does not say that the statement will read it.
pub fn etag(env: *Env, path: []const u8, reads: bool) ?[]const u8 {
    const files = filesFor(env, path) orelse return null;
    const f = files.find(path) orelse if (reads) files.add(env.arena, path) catch return null else return null;
    return if (f.footer) |ft| ft.version.etag else null;
}

/// Whether the whole of `path` is kept here for its readers to share.
pub fn arrived(env: *Env, path: []const u8) bool {
    const files = filesFor(env, path) orelse return false;
    const f = files.find(path) orelse return false;
    return if (f.footer) |ft| if (ft.src) |s| s.arrived() else false else false;
}

/// Whether `path` already failed to open in this statement.
pub fn failed(env: *Env, path: []const u8) bool {
    const files = filesFor(env, path) orelse return false;
    const f = files.find(path) orelse return false;
    return f.footer == null;
}

/// A reader of the Parquet file `path`, over the footer and what an earlier open of
/// it left.
pub fn open(env: *Env, path: []const u8, project: ?[]const []const u8) !*pqdecode.Reader {
    const files = filesFor(env, path) orelse return pqdecode.Reader.openProjected(env.arena, path, project);
    const f = files.find(path) orelse try files.add(env.arena, path);
    if (f.footer) |*ft| {
        const src = if (ft.src) |s| try s.share(env.arena) orelse blk: {
            ft.src = null;
            break :blk s;
        } else try Bytes.openAs(env.arena, path, ft.version);
        errdefer src.close();
        const r = try pqdecode.Reader.openParsed(env.arena, src, ft.md, ft.start, path, project);
        if (src == .remote and !src.arrived() and ft.md.row_groups.len > 2) {
            try files.aheads.ensureUnusedCapacity(env.arena, 1);
            r.ahead = try env.arena.create(pqdecode.Ahead);
            r.ahead.?.* = .{};
            files.aheads.appendAssumeCapacity(r.ahead.?);
        }
        return r;
    }
    return pqdecode.Reader.openProjected(env.arena, path, project);
}

/// Has `a` closed with the files of the statement; false where it keeps none.
pub fn keepAhead(env: *Env, a: *pqdecode.Ahead) !bool {
    const files = env.pipe.pq_files orelse return false;
    try files.aheads.append(env.arena, a);
    return true;
}

/// The columns of the Parquet file `path` names over a network, by the footer its read
/// goes on from; null when it is no such file or could not be read.
pub fn schema(env: *Env, path: []const u8) ?types.Schema {
    if (filesFor(env, path) == null) return null;
    const r = open(env, path, null) catch return null;
    defer if (!giveBack(env, r)) r.close();
    return r.schema;
}

/// Hands back the open file of a reader that only looked at it, for the next one to
/// read on; false when nothing keeps it, and it is the caller's to close.
pub fn giveBack(env: *Env, r: *const pqdecode.Reader) bool {
    const files = filesFor(env, r.path) orelse return false;
    const f = files.find(r.path) orelse return false;
    if (f.footer) |*ft| if (ft.src == null) {
        ft.src = r.src;
        return true;
    };
    return false;
}
