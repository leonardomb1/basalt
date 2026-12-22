//! The Parquet files a statement reads over a network, each sized and its footer
//! read once however many times it is opened: the estimates that choose a join's
//! held side count its rows, the lanes decide how to split it, and the read goes on
//! over the same connection and footer. A server that ignores ranges sent the whole
//! file with the footer, so those bytes are kept for the read, never asked for again.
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

/// One file's footer and version. `src` is the connection it was read over until a
/// reader takes it.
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

    pub fn close(self: *Files) void {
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
        const src = try Bytes.open(arena, path);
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

/// Whether `path` already failed to open in this statement.
pub fn failed(env: *Env, path: []const u8) bool {
    const files = filesFor(env, path) orelse return false;
    const f = files.find(path) orelse return false;
    return f.footer == null;
}

/// A reader of the Parquet file `path`, over the footer and, for the first reader,
/// the connection an earlier open of it left.
pub fn open(env: *Env, path: []const u8, project: ?[]const []const u8) !*pqdecode.Reader {
    const files = filesFor(env, path) orelse return pqdecode.Reader.openProjected(env.arena, path, project);
    const f = files.find(path) orelse try files.add(env.arena, path);
    if (f.footer) |*ft| {
        const src = ft.src orelse try Bytes.openAs(env.arena, path, ft.version);
        ft.src = null;
        errdefer src.close();
        return pqdecode.Reader.openParsed(env.arena, src, ft.md, ft.start, path, project);
    }
    return pqdecode.Reader.openProjected(env.arena, path, project);
}

/// Hands back the connection of a reader opened only to look at the file, for the
/// next one to read on; false when nothing keeps it, and it is the caller's to close.
pub fn giveBack(env: *Env, r: *const pqdecode.Reader) bool {
    const files = filesFor(env, r.path) orelse return false;
    const f = files.find(r.path) orelse return false;
    if (f.footer) |*ft| if (ft.src == null) {
        ft.src = r.src;
        return true;
    };
    return false;
}
