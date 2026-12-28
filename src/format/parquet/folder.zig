//! A folder of Parquet files read as one table, every file checked against the first
//! one's columns; or a table's files (`fit.zig`), each fitted to the table's schema.

const Batch = @import("../../exec/batch.zig").Batch;
const Bound = @import("stats.zig").Bound;
const KeyBound = @import("stats.zig").KeyBound;
const Ahead = @import("ahead.zig").Ahead;
const Bytes = @import("../bytes.zig").Bytes;
const copies = @import("../../store/copies.zig");
const isRemote = @import("../bytes.zig").isRemote;
const trace = @import("../../base/iotrace.zig");
const Error = @import("read.zig").Error;
const Layout = @import("fit.zig").Layout;
const View = @import("fit.zig").View;
const Reader = @import("read.zig").Reader;
const Codes = @import("read.zig").Codes;
const Threshold = @import("../../exec/value.zig").Threshold;
const driver = @import("../../exec/driver.zig");
const eval = @import("../../exec/eval.zig");
const mismatchMessage = @import("read.zig").mismatchMessage;
const parquet = @import("footer.zig");
const footmemo = @import("footmemo.zig");
const schemaMismatch = @import("read.zig").schemaMismatch;
const std = @import("std");
const types = @import("../../lang/types.zig");
const testing = std.testing;

pub const Folder = struct {
    arena: std.mem.Allocator,
    root: []const u8,
    files: []const []const u8,
    project: ?[]const []const u8,
    schema: types.Schema,
    bounds: []const Bound = &.{},
    keys: []const KeyBound = &.{},
    threshold: ?*const Threshold = null,
    tally: ?*driver.ScanTally = null,
    /// What each file's reader hands on as dictionary codes only (`Reader.codes_only`).
    codes_only: []const Codes = &.{},
    cur: ?*Reader = null,
    i: usize = 0,
    layout: ?*const Layout = null,
    view: ?*const View = null,
    noted: bool = false,
    /// Opens and reads the files of a folder over HTTP ahead of this one, from the first
    /// opened by `next` on.
    ahead: Ahead = .{},
    led: bool = false,

    pub fn open(arena: std.mem.Allocator, root: []const u8, files: []const []const u8, project: ?[]const []const u8) !*Folder {
        if (files.len == 0) return error.EmptyFolder;
        const first = try Reader.openProjected(arena, files[0], project);
        const fields = try arena.alloc(types.Schema.Field, first.schema.fields.len);
        for (fields, first.schema.fields) |*f, src| f.* = .{ .name = src.name, .ty = src.ty.asNullable() };
        const self = try arena.create(Folder);
        self.* = .{ .arena = arena, .root = root, .files = files, .project = project, .schema = .{ .fields = fields }, .cur = first, .i = 1 };
        return self;
    }

    /// A table's files, read lazily so a bound set after opening can skip a file
    /// unopened; a table of no files reads as no rows.
    pub fn openLayout(arena: std.mem.Allocator, layout: *const Layout, project: ?[]const []const u8) !*Folder {
        const v = try layout.view(arena, project);
        const self = try arena.create(Folder);
        self.* = .{ .arena = arena, .root = layout.root, .files = try layout.paths(arena), .project = project, .schema = v.schema, .layout = layout, .view = v };
        return self;
    }

    pub fn firstReader(self: *const Folder) ?*Reader {
        return if (self.i == 1) self.cur else null;
    }

    pub fn next(self: *Folder, arena: std.mem.Allocator) !?Batch {
        while (true) {
            if (self.cur) |r| {
                r.bounds = self.bounds;
                r.keys = self.keys;
                r.threshold = self.threshold;
                r.tally = self.tally;
                r.codes_only = self.codes_only;
                if (try r.next(arena)) |b| {
                    var out = b;
                    out.schema = &self.schema;
                    return out;
                }
                r.close();
                self.cur = null;
            }
            if (self.i >= self.files.len) return null;
            const path = self.files[self.i];
            self.i += 1;
            if (self.layout != null) {
                self.cur = try self.openNext(self.i - 1) orelse continue;
                if (!self.noted) if (self.tally) |t| {
                    self.noted = true;
                    driver.ScanTally.add(&t.columns_read, self.cur.?.leaves.len);
                    driver.ScanTally.add(&t.columns_total, self.cur.?.md.leafCount());
                };
                continue;
            }
            const r = (try self.openNext(self.i - 1)).?;
            if (self.mismatch(r.schema)) |why| {
                r.close();
                return eval.explain(error.ParquetFolderMismatch, mismatchMessage(self.arena, self.root, path, self.files[0], why));
            }
            self.cur = r;
        }
    }

    fn openNext(self: *Folder, i: usize) !?*Reader {
        if (!self.led) {
            self.led = true;
            if (self.files.len - i > 1 and isRemote(self.files[i]) and !copies.serves(self.files[i]))
                try self.ahead.ofFiles(self.files.len, i, .{ .ctx = self, .open = openAt });
        }
        return if (self.ahead.files.len > 0) self.ahead.reader(i, self.arena) else openAt(self, self.arena, i);
    }

    fn openAt(ctx: *const anyopaque, arena: std.mem.Allocator, i: usize) anyerror!?*Reader {
        const self: *const Folder = @ptrCast(@alignCast(ctx));
        const r = if (self.layout) |lay| try lay.open(arena, self.view.?, i, self.bounds) orelse return null else try Reader.openProjected(arena, self.files[i], self.project);
        r.bounds = self.bounds;
        r.keys = self.keys;
        return r;
    }

    fn mismatch(self: *Folder, got: types.Schema) ?[]const u8 {
        return schemaMismatch(self.arena, self.schema, got, self.project);
    }

    pub fn close(self: *Folder) void {
        if (self.cur) |r| r.close();
        self.cur = null;
        if (self.ahead.files.len > 0) self.ahead.close();
    }

    pub fn source(self: *Folder) driver.Source {
        return .{ .ptr = self, .vtable = &folder_vtable };
    }

    const folder_vtable = driver.sourceVTable(Folder);
};

/// Ends at the next chunk's start, or the footer. `total_compressed_size` is not
/// used: writers disagree on whether it counts headers, which truncated chunks.
pub fn chunkEnd(boundaries: []const u64, start: u64) u64 {
    for (boundaries) |b| {
        if (b > start) return b;
    }
    return start;
}

pub fn chunkBoundaries(arena: std.mem.Allocator, md: parquet.FileMetaData, footer_start: u64) ![]u64 {
    var out = std.array_list.Managed(u64).init(arena);
    for (md.row_groups) |g| {
        for (g.columns) |c| {
            const m = c.meta orelse continue;
            try out.append(std.math.cast(u64, m.startOffset()) orelse return Error.CorruptParquetPage);
        }
    }
    try out.append(footer_start);
    const sl = try out.toOwnedSlice();
    std.sort.pdq(u64, sl, {}, comptime std.sort.asc(u64));
    return sl;
}

/// Over a network the file's last `tail_guess` bytes are read in one request, which
/// usually holds the trailer and the whole footer: one round trip, not three. The
/// trailing magic is checked either way; the leading one only where it is cheap.
pub fn parseFooterOf(arena: std.mem.Allocator, src: Bytes, path: []const u8, footer_start: *u64) !parquet.FileMetaData {
    const t0 = std.time.Instant.now() catch null;
    const md = try readFooter(arena, src, footer_start);
    trace.record(.footer, path, if (t0) |s| (std.time.Instant.now() catch s).since(s) else 0, 1);
    return md;
}

fn readFooter(arena: std.mem.Allocator, src: Bytes, footer_start: *u64) !parquet.FileMetaData {
    const total = src.size();
    if (total < parquet.trailer_len + parquet.magic.len) return parquet.Error.NotParquet;
    if (src.coalesces()) {
        const take: usize = @intCast(@min(total, tail_guess));
        const from = total - take;
        const tail = try src.range(arena, from, take);
        if (take == total and !std.mem.eql(u8, tail[0..parquet.magic.len], parquet.magic)) return parquet.Error.NotParquet;
        const r = try parquet.footerRange(total, tail);
        footer_start.* = r.offset;
        const footer = if (r.offset >= from) tail[@intCast(r.offset - from)..][0..r.len] else try src.range(arena, r.offset, r.len);
        return footmemo.parse(arena, footer);
    }
    const head = try src.range(arena, 0, parquet.magic.len);
    if (!std.mem.eql(u8, head, parquet.magic)) return parquet.Error.NotParquet;

    const trailer = try src.range(arena, total - parquet.trailer_len, parquet.trailer_len);
    const r = try parquet.footerRange(total, trailer);
    footer_start.* = r.offset;
    const footer = try src.range(arena, r.offset, r.len);
    return footmemo.parse(arena, footer);
}

const tail_guess: u64 = 64 << 10;

test "chunk extents come from the next chunk, never from total_compressed_size" {
    const b = [_]u64{ 4, 100, 250, 900 };
    try testing.expectEqual(@as(u64, 100), chunkEnd(&b, 4));
    try testing.expectEqual(@as(u64, 250), chunkEnd(&b, 100));
    try testing.expectEqual(@as(u64, 900), chunkEnd(&b, 250));
    try testing.expectEqual(@as(u64, 900), chunkEnd(&b, 900));
}
