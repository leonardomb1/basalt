//! Spill files: batches a blocking operator (join, sort, aggregate) cannot keep in
//! memory, dumped raw to its run's scratch `Space` and read back as zero-copy views
//! into a memory mapping. A file is only read by the process that wrote it, so the
//! buffers are native-endian and nothing is versioned.
//!
//! Layout, every piece starting on a 16-byte boundary (enough for `Decimal`):
//!
//!   magic       "BSPILL\x00\x01", padded to 16 bytes
//!   per batch   header: rows u64, column count u64, then per column the `Data`
//!               tag u64 and the byte length of its values buffer u64 (a narrow
//!               decimal's scale instead, 0 for any other); then per column its validity bits (`(rows + 7) / 8`
//!               bytes), its data buffer (`rows` elements, or `rows + 1` offsets
//!               for bytes rebased to 0) and, for bytes, the values buffer
//!
//! The schema is not stored: the reader takes it from the `Run` and each column's
//! `ty` from its field. A column's `dict` is an index over bytes already present,
//! so it is dropped. Every batch is charged to the space at its exact size on disk
//! before any of it is written, and the magic is charged when the file is made,
//! so a run's charges add up to its file size. The mapping is read-only: columns
//! read back must not be written in place.

const std = @import("std");
const platform = @import("../base/platform.zig");
const filemap = @import("../base/filemap.zig");
const types = @import("../lang/types.zig");
const value = @import("value.zig");
const column = @import("column.zig");
const celltext = @import("celltext.zig");
const civil = @import("../base/civil.zig");
const space_mod = @import("space.zig");

const Space = space_mod.Space;
const Batch = @import("batch.zig").Batch;
const Cursor = @import("../base/cursor.zig").Reader(@import("builtin").cpu.arch.endian(), error.CorruptSpill);
const release = @import("../base/filemap.zig").dropPages;
const Column = column.Column;
const Bitmap = column.Bitmap;
const Tag = column.Tag;

const ALIGN = 16;
const MAGIC = "BSPILL\x00\x01";
const BUF_SIZE = 64 * 1024;

comptime {
    std.debug.assert(ALIGN >= @alignOf(value.Decimal));
}

fn pad(n: u64) u64 {
    return std.mem.alignForward(u64, n, ALIGN);
}

fn elemSize(tag: Tag) u64 {
    return switch (tag) {
        .bytes, .nested => @sizeOf(i32),
        inline else => |t| @sizeOf(column.Elem(t)),
    };
}

fn dataLen(tag: Tag, rows: u64) u64 {
    return elemSize(tag) * (if (tag == .bytes or tag == .nested) rows + 1 else rows);
}

fn headerLen(ncols: usize) u64 {
    return 16 + 16 * @as(u64, ncols);
}

/// The byte span of a bytes column's first `rows` rows, which need not start at 0.
fn bytesSpan(b: column.Bytes, rows: usize) struct { lo: usize, hi: usize } {
    if (b.offsets.len == 0) return .{ .lo = 0, .hi = 0 };
    return .{ .lo = @intCast(b.offsets[0]), .hi = @intCast(b.offsets[rows]) };
}

pub const Run = struct { path: []const u8, schema: *const types.Schema, rows: u64, bytes: u64, space: ?Space = null };

/// Deletes a finished run's file and gives its bytes back to the space it was
/// charged to.
pub fn discard(run: Run) void {
    std.fs.cwd().deleteFile(run.path) catch {};
    if (run.space) |s| s.release(run.bytes);
}

pub const Writer = struct {
    rows: u64 = 0,
    bytes: u64 = 0,
    space: Space,
    schema: *const types.Schema,
    file: std.fs.File,
    path: []const u8,
    fw: std.fs.File.Writer,
    state: enum { open, finished, aborted } = .open,

    /// Creates a new file in `space` (named after `tag`) for batches of `schema`.
    pub fn init(space: Space, arena: std.mem.Allocator, schema: *const types.Schema, tag: []const u8) !Writer {
        const buf = try arena.alloc(u8, BUF_SIZE);
        const f = try space.create(arena, tag);
        var self = Writer{
            .space = space,
            .schema = schema,
            .file = f.file,
            .path = f.path,
            .fw = f.file.writer(buf),
        };
        errdefer self.abort();
        try space.charge(ALIGN);
        self.bytes = ALIGN;
        try self.put(MAGIC);
        try self.zeros(ALIGN - MAGIC.len);
        return self;
    }

    fn put(self: *Writer, data: []const u8) !void {
        self.fw.interface.writeAll(data) catch return self.fw.err orelse error.WriteFailed;
    }

    fn zeros(self: *Writer, n: u64) !void {
        self.fw.interface.splatByteAll(0, @intCast(n)) catch return self.fw.err orelse error.WriteFailed;
    }

    fn putU64(self: *Writer, x: u64) !void {
        try self.put(std.mem.asBytes(&x));
    }

    fn putPadded(self: *Writer, data: []const u8) !void {
        try self.put(data);
        try self.zeros(pad(data.len) - data.len);
    }

    fn valuesLen(c: Column, rows: usize) u64 {
        if (c.data == .nested) return bodyLen(c.data.nested, rows);
        if (c.data != .bytes) return 0;
        if (c.codes_only) {
            var n: u64 = 0;
            for (c.dict.?.codes[0..rows], 0..) |k, r| if (c.validity.get(r)) {
                n += c.dict.?.values[k].len;
            };
            return n;
        }
        const s = bytesSpan(c.data.bytes, rows);
        return s.hi - s.lo;
    }

    fn batchLen(b: Batch) u64 {
        var n = headerLen(b.columns.len);
        for (b.columns) |c| {
            n += pad((b.len + 7) / 8) + if (c.data == .nested) valuesLen(c, b.len) else pad(dataLen(c.data, b.len)) + pad(valuesLen(c, b.len));
        }
        return n;
    }

    /// The bytes nested storage `nd`'s first `rows` rows take: each child column as
    /// `putChild` writes it, a list's offsets before its child.
    fn bodyLen(nd: *const column.Nested, rows: usize) u64 {
        return switch (nd.body) {
            .fields => |fs| blk: {
                var n: u64 = 0;
                for (fs) |f| n += childLen(f, rows);
                break :blk n;
            },
            .list => |l| pad((rows + 1) * @sizeOf(i32)) + childLen(l.child, @intCast(l.offsets[rows] - l.offsets[0])),
        };
    }

    fn childLen(c: Column, rows: usize) u64 {
        return 16 + pad((rows + 7) / 8) + switch (c.data) {
            .nested => |nd| bodyLen(nd, rows),
            else => pad(dataLen(c.data, rows)) + pad(valuesLen(c, rows)),
        };
    }

    /// Appends one batch (any length, 0 allowed), charging its bytes to the space first.
    pub fn write(self: *Writer, b_in: Batch) !void {
        std.debug.assert(self.state == .open);
        if (b_in.columns.len != self.schema.fields.len) return error.SpillSchemaMismatch;
        var tmp = std.heap.ArenaAllocator.init(platform.gpa);
        defer tmp.deinit();
        const b = try compacted(tmp.allocator(), b_in);
        const total = batchLen(b);
        try self.space.charge(total);
        errdefer self.space.release(total);
        const rows = b.len;
        try self.putU64(rows);
        try self.putU64(b.columns.len);
        for (b.columns) |c| {
            try self.putU64(@intFromEnum(@as(Tag, c.data)));
            try self.putU64(if (c.data == .d64) c.data.d64.scale else valuesLen(c, rows));
        }
        for (b.columns) |c| {
            try self.putPadded(c.validity.bits[0 .. (rows + 7) / 8]);
            switch (c.data) {
                .bytes => |by| if (c.codes_only) try self.putCodes(c, rows) else try self.putBytes(by, rows),
                .nested => try self.putNested(c, rows),
                inline else => |_, t| try self.putPadded(std.mem.sliceAsBytes(column.fixedOf(t, c.data)[0..rows])),
            }
        }
        self.rows += rows;
        self.bytes += total;
    }

    /// A codes-only column written as `putBytes` writes its strings: the offsets, then
    /// each valid row's dictionary value.
    fn putCodes(self: *Writer, c: Column, rows: usize) !void {
        const d = c.dict.?;
        var w: i32 = 0;
        try self.put(std.mem.asBytes(&w));
        for (d.codes[0..rows], 0..) |k, r| {
            if (c.validity.get(r)) w += @intCast(d.values[k].len);
            try self.put(std.mem.asBytes(&w));
        }
        const n = (rows + 1) * @sizeOf(i32);
        try self.zeros(pad(n) - n);
        var total: u64 = 0;
        for (d.codes[0..rows], 0..) |k, r| if (c.validity.get(r)) {
            try self.put(d.values[k]);
            total += d.values[k].len;
        };
        try self.zeros(pad(total) - total);
    }

    /// `b` with each nested column copied compact (`column.copy`): every list's
    /// offsets from 0 and its child cut to the rows they span, so the children are
    /// written from their first row.
    fn compacted(arena: std.mem.Allocator, b: Batch) !Batch {
        for (b.columns) |c| if (c.data == .nested) break else return b;
        const cols = try arena.alloc(Column, b.columns.len);
        for (cols, b.columns) |*o, c| o.* = if (c.data == .nested) try column.copy(arena, c) else c;
        return .{ .schema = b.schema, .columns = cols, .len = b.len };
    }

    /// A compact nested column's children, each as `putChild` writes one: the list's
    /// offsets then its child, or the struct's fields in order.
    fn putNested(self: *Writer, c: Column, rows: usize) anyerror!void {
        switch (c.data.nested.body) {
            .fields => |fs| for (fs) |f| try self.putChild(f, rows),
            .list => |l| {
                try self.putPadded(std.mem.sliceAsBytes(l.offsets[0 .. rows + 1]));
                try self.putChild(l.child, @intCast(l.offsets[rows]));
            },
        }
    }

    /// A child column as a batch's column is written, its storage and the word a
    /// batch's header holds for it ahead of it, as the child is not in the header.
    fn putChild(self: *Writer, c: Column, rows: usize) anyerror!void {
        try self.putU64(@intFromEnum(@as(Tag, c.data)));
        try self.putU64(if (c.data == .d64) c.data.d64.scale else valuesLen(c, rows));
        try self.putPadded(c.validity.bits[0 .. (rows + 7) / 8]);
        switch (c.data) {
            .bytes => |by| if (c.codes_only) try self.putCodes(c, rows) else try self.putBytes(by, rows),
            .nested => try self.putNested(c, rows),
            inline else => |_, t| try self.putPadded(std.mem.sliceAsBytes(column.fixedOf(t, c.data)[0..rows])),
        }
    }

    fn putBytes(self: *Writer, by: column.Bytes, rows: usize) !void {
        const s = bytesSpan(by, rows);
        if (by.offsets.len == 0) {
            const zero: i32 = 0;
            try self.putPadded(std.mem.asBytes(&zero));
        } else if (s.lo == 0) {
            try self.putPadded(std.mem.sliceAsBytes(by.offsets[0 .. rows + 1]));
        } else {
            for (by.offsets[0 .. rows + 1]) |o| {
                const r: i32 = o - @as(i32, @intCast(s.lo));
                try self.put(std.mem.asBytes(&r));
            }
            const n = (rows + 1) * @sizeOf(i32);
            try self.zeros(pad(n) - n);
        }
        try self.putPadded(by.values[s.lo..s.hi]);
    }

    /// Flushes and closes the file; the Run describes it for reading back.
    pub fn finish(self: *Writer) !Run {
        std.debug.assert(self.state == .open);
        self.fw.interface.flush() catch return self.fw.err orelse error.WriteFailed;
        self.file.close();
        self.state = .finished;
        return .{ .path = self.path, .schema = self.schema, .rows = self.rows, .bytes = self.bytes, .space = self.space };
    }

    /// Closes and deletes the file without producing a Run (error paths). A no-op
    /// once `finish` has handed the file over or the writer was already aborted.
    pub fn abort(self: *Writer) void {
        if (self.state != .open) return;
        self.file.close();
        std.fs.cwd().deleteFile(self.path) catch {};
        self.space.release(self.bytes);
        self.state = .aborted;
    }
};

/// What `Reader.nextJoined` hands out: a batch and how many of the file's it holds.
pub const Joined = struct { batch: Batch, frames: u32 };

/// The rows a read-back batch is joined up to (`Reader.nextJoined`).
pub const joined_rows = 4096;

/// A reader whose `next` joins small batches up to `joined_rows`, for a caller that
/// pulls batches by `next` and never counts them.
pub const Joining = struct {
    r: *Reader,

    pub fn next(self: Joining, arena: std.mem.Allocator) !?Batch {
        const j = (try self.r.nextJoined(arena, joined_rows, std.math.maxInt(u32))) orelse return null;
        return j.batch;
    }
};

pub const Reader = struct {
    map: filemap.Map,
    schema: *const types.Schema,
    c: Cursor,
    /// Where the pages already handed back end: a run read once is not held resident
    /// whole, which a merge of runs as large as its input was.
    released: usize = 0,
    /// Where the batch last handed out starts.
    last: usize = 0,
    /// A nested column's children are mapped as its own columns are, but its tree's
    /// nodes are allocated: each batch's into an arena of its own (`live`), handed
    /// back to `spare` by `releaseRead` for every batch but the last, which is when a
    /// caller is done with the earlier ones.
    live: std.ArrayListUnmanaged(*std.heap.ArenaAllocator) = .empty,
    spare: std.ArrayListUnmanaged(*std.heap.ArenaAllocator) = .empty,

    /// Small, as a merge reads up to its fan-in of runs at once, each holding what it
    /// has read since its last release.
    const release_every = 256 << 10;

    /// Memory-maps the run's file.
    pub fn open(run: Run) !Reader {
        const file = try std.fs.cwd().openFile(run.path, .{});
        defer file.close();
        const map = try filemap.whole(file);
        errdefer filemap.release(map);
        if (map.len != run.bytes or map.len < ALIGN) return error.CorruptSpill;
        if (!std.mem.eql(u8, map[0..MAGIC.len], MAGIC)) return error.CorruptSpill;
        return .{ .map = map, .schema = run.schema, .c = .{ .p = map, .i = ALIGN } };
    }

    fn take(self: *Reader, n: u64) ![]u8 {
        const s = try self.c.bytes(@intCast(pad(n)));
        return @constCast(s[0..@intCast(n)]);
    }

    fn takeU64(self: *Reader) !u64 {
        return self.c.int(u64);
    }

    fn takeSlice(self: *Reader, comptime T: type, count: u64) ![]T {
        const raw = try self.take(count * @sizeOf(T));
        const ptr: [*]T = @ptrCast(@alignCast(raw.ptr));
        return ptr[0..@intCast(count)];
    }

    /// Drops from the process the pages of the batches before the last handed out,
    /// for a caller done reading them; read again, they fault back in from the file.
    pub fn releaseRead(self: *Reader) void {
        if (self.live.items.len > 1) {
            const keep = self.live.items[self.live.items.len - 1];
            for (self.live.items[0 .. self.live.items.len - 1]) |a| {
                _ = a.reset(.retain_capacity);
                self.spare.append(platform.gpa, a) catch freeArena(a);
            }
            self.live.items[0] = keep;
            self.live.items.len = 1;
        }
        if (self.last - self.released < release_every) return;
        release(self.map[self.released..self.last]);
        self.released = self.last;
    }

    /// The batches in the order written. Columns point into the mapping and stay
    /// valid until `close`; `arena` holds only the small per-batch structs.
    pub fn next(self: *Reader, arena: std.mem.Allocator) !?Batch {
        self.last = self.c.i;
        if (self.c.left() == 0) return null;
        const rows = try self.takeU64();
        const ncols = try self.takeU64();
        const fields = self.schema.fields;
        if (ncols != fields.len) return error.CorruptSpill;
        const tags = try arena.alloc(Tag, fields.len);
        const vlens = try arena.alloc(u64, fields.len);
        for (tags, vlens) |*t, *v| {
            t.* = std.meta.intToEnum(Tag, try self.takeU64()) catch return error.CorruptSpill;
            v.* = try self.takeU64();
        }
        const cols = try arena.alloc(Column, fields.len);
        const nest_arena = if (std.mem.indexOfScalar(Tag, tags, .nested) != null) try self.nestArena() else arena;
        for (cols, fields, tags, vlens) |*c, f, t, vlen| {
            const bits = try self.take((rows + 7) / 8);
            const Op = struct {
                r: *Reader,
                rows: u64,
                vlen: u64,
                arena: std.mem.Allocator,
                ty: types.Type,
                pub fn fixed(o: @This(), comptime tag: Tag) ![]column.Elem(tag) {
                    return o.r.takeSlice(column.Elem(tag), o.rows);
                }
                pub fn bytes(o: @This()) !column.Bytes {
                    const offsets = try o.r.takeSlice(i32, o.rows + 1);
                    return .{ .offsets = offsets, .values = try o.r.take(o.vlen) };
                }
                pub fn nested(o: @This()) !*const column.Nested {
                    return o.r.readBody(o.arena, o.ty, o.rows);
                }
            };
            const shape: column.Shape = .{ .tag = t, .scale = if (t == .d64) std.math.cast(u8, vlen) orelse return error.CorruptSpill else 0 };
            const data = try column.mapTag(shape, Op{ .r = self, .rows = rows, .vlen = vlen, .arena = nest_arena, .ty = f.ty });
            c.* = .{
                .ty = f.ty,
                .len = @intCast(rows),
                .validity = .{ .bits = bits, .len = @intCast(rows) },
                .data = data,
            };
        }
        return .{ .schema = self.schema, .columns = cols, .len = @intCast(rows) };
    }

    /// The rows of the batch `next` would hand out, null at the end, nothing read.
    fn peekRows(self: *const Reader) ?u64 {
        if (self.c.left() < @sizeOf(u64)) return null;
        return std.mem.bytesToValue(u64, self.map[self.c.i..][0..@sizeOf(u64)]);
    }

    /// The next batches in order, at most `max_frames` of them, laid end to end in
    /// `arena` while they hold fewer than `min_rows` rows and the next is small too,
    /// and how many were taken. A batch that stands alone is handed out as `next`
    /// hands it, a view of the mapping. Hash partitioning writes a batch's rows as
    /// many small ones, which everything reading them back pays for per batch.
    pub fn nextJoined(self: *Reader, arena: std.mem.Allocator, min_rows: usize, max_frames: u32) !?Joined {
        const first = (try self.next(arena)) orelse return null;
        var total: usize = first.len;
        var frames: u32 = 1;
        if (total >= min_rows or frames >= max_frames) return .{ .batch = first, .frames = 1 };
        var parts = std.ArrayListUnmanaged(Batch).empty;
        try parts.append(arena, first);
        while (total < min_rows and frames < max_frames) {
            const n = self.peekRows() orelse break;
            if (n >= min_rows) break;
            const b = (try self.next(arena)) orelse break;
            try parts.append(arena, b);
            total += b.len;
            frames += 1;
        }
        if (parts.items.len == 1) return .{ .batch = first, .frames = 1 };
        const cols = try arena.alloc(Column, first.columns.len);
        const chunks = try arena.alloc(Column, parts.items.len);
        for (cols, 0..) |*c, k| {
            for (chunks, parts.items) |*ch, b| ch.* = b.columns[k];
            c.* = try column.concat(arena, chunks, total);
        }
        return .{ .batch = .{ .schema = self.schema, .columns = cols, .len = total }, .frames = frames };
    }

    /// Nested storage of type `ty` for `rows` rows, its children mapped in place as a
    /// batch's columns are; only the tree's own nodes are allocated.
    fn readBody(self: *Reader, arena: std.mem.Allocator, ty: types.Type, rows: u64) anyerror!*const column.Nested {
        const node = try arena.create(column.Nested);
        node.* = .{ .ty = ty, .body = switch (ty.kind) {
            .@"struct" => blk: {
                const fs = ty.fields orelse &.{};
                const kids = try arena.alloc(Column, fs.len);
                for (fs, kids) |f, *k| k.* = try self.readChild(arena, f.ty, rows);
                break :blk .{ .fields = kids };
            },
            else => blk: {
                const offsets = try self.takeSlice(i32, rows + 1);
                if (offsets[0] != 0 or offsets[@intCast(rows)] < 0) return error.CorruptSpill;
                break :blk .{ .list = .{ .offsets = offsets, .child = try self.readChild(arena, column.childType(ty), @intCast(offsets[@intCast(rows)])) } };
            },
        } };
        return node;
    }

    fn readChild(self: *Reader, arena: std.mem.Allocator, ty: types.Type, rows: u64) anyerror!Column {
        const t = std.meta.intToEnum(Tag, try self.takeU64()) catch return error.CorruptSpill;
        const aux = try self.takeU64();
        const bits = try self.take((rows + 7) / 8);
        const shape: column.Shape = .{ .tag = t, .scale = if (t == .d64) std.math.cast(u8, aux) orelse return error.CorruptSpill else 0 };
        const Op = struct {
            r: *Reader,
            rows: u64,
            aux: u64,
            arena: std.mem.Allocator,
            ty: types.Type,
            pub fn fixed(o: @This(), comptime tag: Tag) ![]column.Elem(tag) {
                return o.r.takeSlice(column.Elem(tag), o.rows);
            }
            pub fn bytes(o: @This()) !column.Bytes {
                const offsets = try o.r.takeSlice(i32, o.rows + 1);
                return .{ .offsets = offsets, .values = try o.r.take(o.aux) };
            }
            pub fn nested(o: @This()) anyerror!*const column.Nested {
                return o.r.readBody(o.arena, o.ty, o.rows);
            }
        };
        const data = try column.mapTag(shape, Op{ .r = self, .rows = rows, .aux = aux, .arena = arena, .ty = ty });
        return .{ .ty = ty, .len = @intCast(rows), .validity = .{ .bits = bits, .len = @intCast(rows) }, .data = data };
    }

    fn nestArena(self: *Reader) !std.mem.Allocator {
        const a = self.spare.pop() orelse blk: {
            const x = try platform.gpa.create(std.heap.ArenaAllocator);
            x.* = .init(platform.gpa);
            break :blk x;
        };
        self.live.append(platform.gpa, a) catch |e| {
            freeArena(a);
            return e;
        };
        return a.allocator();
    }

    fn freeArena(a: *std.heap.ArenaAllocator) void {
        a.deinit();
        platform.gpa.destroy(a);
    }

    pub fn close(self: *Reader) void {
        for (self.live.items) |a| freeArena(a);
        for (self.spare.items) |a| freeArena(a);
        self.live.deinit(platform.gpa);
        self.spare.deinit(platform.gpa);
        self.live = .empty;
        self.spare = .empty;
        filemap.release(self.map);
        self.map = self.map[0..0];
        self.c = .{ .p = self.map };
    }
};

const testing = std.testing;

pub const TestDir = struct {
    tmp: testing.TmpDir,
    path: []const u8,
    ds: space_mod.DirSpace,

    pub fn init(cap: u64) !*TestDir {
        const self = try testing.allocator.create(TestDir);
        errdefer testing.allocator.destroy(self);
        self.tmp = testing.tmpDir(.{ .iterate = true });
        errdefer self.tmp.cleanup();
        self.path = try self.tmp.dir.realpathAlloc(testing.allocator, ".");
        self.ds = .{ .dir = self.path, .cap = cap };
        return self;
    }

    pub fn deinit(self: *TestDir) void {
        testing.allocator.free(self.path);
        self.tmp.cleanup();
        testing.allocator.destroy(self);
    }

    pub fn count(self: *TestDir) !usize {
        var it = self.tmp.dir.iterate();
        var n: usize = 0;
        while (try it.next()) |_| n += 1;
        return n;
    }
};

fn buildColumn(a: std.mem.Allocator, ty: types.Type, vals: []const value.Value) !Column {
    var b = column.Builder.init(a, ty);
    for (vals) |v| try b.append(v);
    return b.finish();
}

fn expectSameBatch(want: Batch, got: Batch) !void {
    try testing.expectEqual(want.len, got.len);
    try testing.expectEqual(want.columns.len, got.columns.len);
    for (want.columns, got.columns, want.schema.fields) |w, g, f| {
        try testing.expect(g.ty.eql(f.ty));
        try testing.expectEqual(want.len, g.validity.len);
        try testing.expectEqual((want.len + 7) / 8, g.validity.bits.len);
        try testing.expect(g.dict == null);
        for (0..want.len) |i| try testing.expectEqualDeep(w.getValue(i), g.getValue(i));
    }
}

const all_schema = types.Schema{ .fields = &.{
    .{ .name = "b", .ty = types.Type.init(.bool).asNullable() },
    .{ .name = "i", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "f", .ty = types.Type.init(.float).asNullable() },
    .{ .name = "d", .ty = types.Type.decimal(38, 4).asNullable() },
    .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "y", .ty = types.Type.init(.bytes).asNullable() },
    .{ .name = "dt", .ty = types.Type.init(.date).asNullable() },
    .{ .name = "t", .ty = types.Type.init(.time).asNullable() },
    .{ .name = "ts", .ty = types.Type.init(.timestamp).asNullable() },
    .{ .name = "n", .ty = types.Type.init(.int).asNullable() },
} };

/// A batch of every column kind, `rows` long, with nulls where `(i + seed) % 3 == 0`
/// and an all-null last column; decimals vary in scale and pass beyond i64.
fn allKindsBatch(a: std.mem.Allocator, rows: usize, seed: usize) !Batch {
    const fields = all_schema.fields;
    var builders: [fields.len]column.Builder = undefined;
    for (&builders, fields) |*b, f| b.* = column.Builder.init(a, f.ty);
    const scales = [_]u8{ 0, 2, 4, 9, 18 };
    for (0..rows) |r| {
        const k = r + seed;
        const ki: i64 = @intCast(k);
        const nul = k % 3 == 0;
        const big: i128 = @as(i128, std.math.maxInt(i64)) * 1000 + @as(i128, ki);
        const unscaled: i128 = if (k % 2 == 0) -big else ki * 7 - 50;
        const str = try std.fmt.allocPrint(a, "row-{d}", .{k});
        const raw = try a.dupe(u8, &.{ 0, @truncate(k), 0xFF });
        const row = [fields.len]value.Value{
            if (nul) .null else .{ .bool = k % 2 == 1 },
            if (nul) .null else .{ .int = ki * -1_000_003 },
            if (nul) .null else .{ .float = @as(f64, @floatFromInt(ki)) / 3.0 },
            if (nul) .null else .{ .decimal = .{ .unscaled = unscaled, .scale = scales[k % scales.len] } },
            if (nul) .null else .{ .string = if (k % 4 == 1) "" else str },
            if (nul) .null else .{ .bytes = if (k % 5 == 2) "" else raw },
            if (nul) .null else .{ .date = @as(i32, @intCast(k)) - 20000 },
            if (nul) .null else .{ .time = ki * 1_000_000 },
            if (nul) .null else .{ .timestamp = ki * civil.us_per_day - 5 },
            .null,
        };
        for (&builders, row) |*b, v| try b.append(v);
    }
    const cols = try a.alloc(Column, fields.len);
    for (cols, &builders) |*c, *b| c.* = try b.finish();
    return .{ .schema = &all_schema, .columns = cols, .len = rows };
}

test "spill round-trips every column kind across batches of different lengths" {
    var td = try TestDir.init(std.math.maxInt(u64));
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lens = [_]usize{ 0, 1, 7, 8, 9, 13, 0, 64, 100 };
    var batches: [lens.len]Batch = undefined;
    for (&batches, lens, 0..) |*b, n, i| b.* = try allKindsBatch(a, n, i * 5);

    var w = try Writer.init(td.ds.space(), a, &all_schema, "all");
    errdefer w.abort();
    for (batches) |b| try w.write(b);
    try testing.expectEqual(@as(u64, 202), w.rows);
    const run = try w.finish();
    try testing.expectEqual(@as(u64, 202), run.rows);
    try testing.expectEqual(run.bytes, td.ds.used.load(.monotonic));
    try testing.expectEqual(run.bytes, (try std.fs.cwd().statFile(run.path)).size);

    var r = try Reader.open(run);
    defer r.close();
    var i: usize = 0;
    while (try r.next(a)) |got| : (i += 1) {
        try testing.expect(got.schema == &all_schema);
        try expectSameBatch(batches[i], got);
    }
    try testing.expectEqual(lens.len, i);
    try testing.expect((try r.next(a)) == null);
}

test "spill drops a dictionary and keeps a string column sliced off a larger buffer" {
    var td = try TestDir.init(1 << 20);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const schema = types.Schema{ .fields = &.{
        .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "t", .ty = types.Type.init(.string) },
    } };
    const entries = [_][]const u8{ "red", "", "blue" };
    const codes = [_]u32{ 2, 0, 1, 2, 2, 0, 1, 0, 2, 1 };
    var db = column.Builder.init(a, schema.fields[0].ty);
    for (codes) |c| try db.appendStr(entries[c]);
    try db.noteDict(0, &entries, &codes, null, 0);
    const dcol = try db.finish();
    try testing.expect(dcol.dict != null);

    const whole = try buildColumn(a, schema.fields[1].ty, &.{
        .{ .string = "skip" },  .{ .string = "me" }, .{ .string = "alpha" }, .{ .string = "" },
        .{ .string = "gamma" }, .{ .string = "d" },  .{ .string = "e" },     .{ .string = "ff" },
        .{ .string = "g" },     .{ .string = "h" },  .{ .string = "i" },     .{ .string = "j" },
    });
    var sliced = whole;
    sliced.len = codes.len;
    sliced.data.bytes.offsets = whole.data.bytes.offsets[2..];
    sliced.validity = try Bitmap.initFull(a, codes.len);

    var cols = [_]Column{ dcol, sliced };
    const b = Batch{ .schema = &schema, .columns = &cols, .len = codes.len };

    var w = try Writer.init(td.ds.space(), a, &schema, "dict");
    errdefer w.abort();
    try w.write(b);
    const run = try w.finish();

    var r = try Reader.open(run);
    defer r.close();
    const got = (try r.next(a)).?;
    try expectSameBatch(b, got);
    try testing.expectEqual(@as(i32, 0), got.columns[1].data.bytes.offsets[0]);
    try testing.expectEqualStrings("alpha", got.columns[1].data.bytes.at(0));
    try testing.expect((try r.next(a)) == null);
}

test "spill writes a codes-only column's strings, read back as an ordinary column" {
    var td = try TestDir.init(1 << 20);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = types.Type.init(.string).asNullable() }} };
    const entries = [_][]const u8{ "red", "", "blue" };
    const codes = [_]u32{ 2, 0, 1, 2, 0, 1 };
    var db = column.Builder.init(a, schema.fields[0].ty);
    db.codes_only = true;
    try db.appendDictBytes("redblue", &.{ 0, 3, 3, 7 }, &codes, &.{ 1, 1, 1, 0, 1, 1, 1 }, 1);
    try db.noteDict(1, &entries, &codes, &.{ 1, 1, 1, 0, 1, 1, 1 }, 1);
    const col = try db.finish();
    try testing.expect(col.codes_only);
    var cols = [_]Column{col};
    const b = Batch{ .schema = &schema, .columns = &cols, .len = col.len };
    var w = try Writer.init(td.ds.space(), a, &schema, "codes");
    errdefer w.abort();
    try w.write(b);
    const run = try w.finish();
    var r = try Reader.open(run);
    defer r.close();
    const got = (try r.next(a)).?;
    try expectSameBatch(b, got);
    try testing.expect(!got.columns[0].codes_only);
    try testing.expectEqualStrings("blue", got.columns[0].data.bytes.at(0));
}

test "spill of no batches reads back empty" {
    var td = try TestDir.init(1 << 20);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var w = try Writer.init(td.ds.space(), a, &all_schema, "empty");
    const run = try w.finish();
    try testing.expectEqual(@as(u64, 0), run.rows);
    var r = try Reader.open(run);
    defer r.close();
    try testing.expect((try r.next(a)) == null);
}

test "spill write past the cap fails with SpillCapExceeded" {
    var td = try TestDir.init(256);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var w = try Writer.init(td.ds.space(), a, &all_schema, "cap");
    defer w.abort();
    const b = try allKindsBatch(a, 50, 0);
    try testing.expectError(error.SpillCapExceeded, w.write(b));
}

test "spill abort closes and deletes the file" {
    var td = try TestDir.init(1 << 20);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var w = try Writer.init(td.ds.space(), a, &all_schema, "gone");
    try w.write(try allKindsBatch(a, 10, 1));
    try testing.expectEqual(@as(usize, 1), try td.count());
    w.abort();
    try testing.expectEqual(@as(usize, 0), try td.count());
    try testing.expectError(error.FileNotFound, std.fs.cwd().access(w.path, .{}));
    w.abort();
}

test "spill write that fails on disk gives its charge back once aborted" {
    var td = try TestDir.init(1 << 30);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ReadOnly = struct {
        fn create(ctx: *anyopaque, arena: std.mem.Allocator, tag: []const u8) anyerror!Space.File {
            const ds: *space_mod.DirSpace = @ptrCast(@alignCast(ctx));
            const f = try ds.space().create(arena, tag);
            f.file.close();
            return .{ .file = try std.fs.cwd().openFile(f.path, .{}), .path = f.path };
        }
    };
    var s = td.ds.space();
    s.createFn = ReadOnly.create;
    var w = try Writer.init(s, a, &all_schema, "ro");
    const b = try allKindsBatch(a, 4000, 0);
    try testing.expect(Writer.batchLen(b) > BUF_SIZE);
    try testing.expect(std.meta.isError(w.write(b)));
    w.abort();
    try testing.expectEqual(@as(u64, 0), td.ds.used.load(.monotonic));
    try testing.expectEqual(@as(usize, 0), try td.count());
}

test "spill reader rejects a file without the magic" {
    var td = try TestDir.init(1 << 20);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const f = try td.ds.space().create(a, "bad");
    try f.file.writeAll("not a spill file");
    f.file.close();
    try testing.expectError(error.CorruptSpill, Reader.open(.{ .path = f.path, .schema = &all_schema, .rows = 0, .bytes = 16 }));
}

test "spill writes a nested column's children as columns and maps them back, across batches the reader releases" {
    var td = try TestDir.init(1 << 20);
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int).asNullable();
    const str = types.Type.init(.string).asNullable();
    const ty = types.Type{ .kind = .array, .nullable = true, .elem = &int };
    const tags = types.Type{ .kind = .array, .nullable = true, .elem = &str };
    const rec = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "amt", .ty = types.Type.decimal(10, 2).asNullable() }, .{ .name = "tags", .ty = tags } } };
    const schema = types.Schema{ .fields = &.{ .{ .name = "l", .ty = ty }, .{ .name = "r", .ty = rec } } };
    var w = try Writer.init(td.ds.space(), a, &schema, "nested");
    errdefer w.abort();
    const texts = [_]?[]const u8{ "[1,2]", null, "[]", "[null,3]" };
    const recs = [_]?[]const u8{ "{\"amt\":1.25,\"tags\":[\"a\",null]}", "{\"amt\":null,\"tags\":[]}", null, "{\"amt\":-3.50,\"tags\":null}" };
    for (0..3) |k| {
        var b = column.Builder.init(a, ty);
        var rb = column.Builder.init(a, rec);
        for (texts, recs) |t, x| {
            try b.append(if (t) |v| .{ .string = v } else .null);
            try rb.append(if (x) |v| .{ .string = v } else .null);
        }
        var cols = [_]Column{ try b.finish(), try rb.finish() };
        if (k == 1) cols[0] = try column.slice(a, try column.concat(a, &.{ cols[0], cols[0] }, 8), 0, 4);
        try w.write(.{ .schema = &schema, .columns = &cols, .len = texts.len });
    }
    const run = try w.finish();
    var r = try Reader.open(run);
    defer r.close();
    var n: usize = 0;
    while (try r.next(a)) |got| : (n += 1) {
        try testing.expectEqual(Tag.nested, @as(Tag, got.columns[0].data));
        for (texts, recs, 0..) |t, x, row| {
            const v = got.columns[0].getValue(row);
            if (t) |y| try testing.expectEqualStrings(y, celltext.nestedText(&got.columns[0], row)) else try testing.expect(v == .null);
            const rv = got.columns[1].getValue(row);
            if (x) |y| try testing.expectEqualStrings(y, celltext.nestedText(&got.columns[1], row)) else try testing.expect(rv == .null);
        }
        r.releaseRead();
    }
    try testing.expectEqual(@as(usize, 3), n);
}

test "spill reader joins small batches up to a row count and a batch limit, in order, a large batch standing alone" {
    var td = try TestDir.init(std.math.maxInt(u64));
    defer td.deinit();
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lens = [_]usize{ 3, 0, 5, 2, 40, 4, 4, 1 };
    var batches: [lens.len]Batch = undefined;
    var seed: usize = 0;
    for (&batches, lens) |*b, n| {
        b.* = try allKindsBatch(a, n, seed);
        seed += n;
    }
    var w = try Writer.init(td.ds.space(), a, &all_schema, "joined");
    errdefer w.abort();
    for (batches) |b| try w.write(b);
    const run = try w.finish();
    defer discard(run);

    var r = try Reader.open(run);
    defer r.close();
    const want = [_]struct { rows: usize, frames: u32 }{ .{ .rows = 10, .frames = 4 }, .{ .rows = 40, .frames = 1 }, .{ .rows = 8, .frames = 2 }, .{ .rows = 1, .frames = 1 } };
    const limits = [_]u32{ 10, 10, 2, 10 };
    seed = 0;
    for (want, limits) |wnt, lim| {
        const j = (try r.nextJoined(a, 12, lim)).?;
        try testing.expectEqual(wnt.rows, j.batch.len);
        try testing.expectEqual(wnt.frames, j.frames);
        try expectSameBatch(try allKindsBatch(a, wnt.rows, seed), j.batch);
        seed += wnt.rows;
    }
    try testing.expect((try r.nextJoined(a, 12, 10)) == null);
}
