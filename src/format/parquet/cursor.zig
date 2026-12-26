//! A row group read a batch of rows at a time. A `Cursor` stands in one column's chunk:
//! it holds the chunk's bytes as stored, its dictionary and one decompressed page, and
//! decodes the next rows of it; a `Stream` moves every column's cursor through a row
//! group together. So a lane holds a page of each column, not a row group of it, and
//! what it decodes is still in the cache when the operators above read it. Lanes that
//! each decoded a whole row group moved every value to memory and back.
//!
//! An encoding whose values are found by position or by running state is read in place
//! (PLAIN, dictionary indices, DELTA_BINARY_PACKED and the lengths of
//! DELTA_LENGTH_BYTE_ARRAY); any other page is decoded whole and handed on in slices.
//! Values go through `chunk.zig`'s kernel either way. A page of numbers stored as the
//! column stores them is not copied: the column is a view on the page, valid, as every
//! batch is, until the next one is asked for.

const std = @import("std");
const parquet = @import("footer.zig");
const chunk = @import("chunk.zig");
const encoding = @import("encoding.zig");
const codecs = @import("../compress/codecs.zig");
const column = @import("../../exec/column.zig");
const picker = @import("../../exec/picker.zig");
const types = @import("../../lang/types.zig");
const pagecache = @import("../../exec/pagecache.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Reader = @import("read.zig").Reader;
const Error = @import("read.zig").Error;

const Arena = std.heap.ArenaAllocator;

pub const Cursor = struct {
    /// The chunk's bytes and dictionary, then the page: each kept until the next one.
    chunk: Arena,
    page: Arena,
    bytes: []const u8 = &.{},
    offset: usize = 0,
    meta: parquet.ColumnMetaData = undefined,
    elem: parquet.SchemaElement = undefined,
    cast: chunk.Cast = undefined,
    max_def: u32 = 0,
    codes_only: bool = false,
    /// The chunk's dictionary, decoded when a row first needs it, and where its page is.
    dict: ?chunk.Dict = null,
    dict_at: ?usize = null,
    /// Rows left in the chunk, and of them in the page.
    rows: usize = 0,
    left: usize = 0,
    /// While rows are being passed, how many.
    passing: usize = 0,
    /// The page's definition levels, null when every row is present.
    levels: ?encoding.Hybrid = null,
    vals: Vals = .{ .plain = &.{} },

    /// A page's values from the next one on.
    const Vals = union(enum) {
        plain: []const u8,
        dict: encoding.Hybrid,
        delta: encoding.Delta,
        delta_length: struct { lens: encoding.Delta, body: []const u8 },
        whole: struct { col: column.Column, at: usize },
    };

    fn init(back: std.mem.Allocator) Cursor {
        return .{ .chunk = .init(back), .page = .init(back) };
    }

    fn deinit(self: *Cursor) void {
        self.chunk.deinit();
        self.page.deinit();
    }

    /// Lets go of the last chunk; its bytes and dictionary may then be read into `chunk`.
    fn clear(self: *Cursor) std.mem.Allocator {
        _ = self.chunk.reset(.retain_capacity);
        self.dict = null;
        self.dict_at = null;
        self.rows = 0;
        self.left = 0;
        return self.chunk.allocator();
    }

    /// Stands at the first of `rows` rows of the chunk `c`.
    fn open(self: *Cursor, c: Reader.Chunk, elem: parquet.SchemaElement, max_def: u32, rows: usize, codes_only: bool) !void {
        if (elem.ty != c.meta.ty) return chunk.physicalMismatch(elem, c.meta.ty);
        self.cast = try chunk.castOf(elem);
        self.cast.ty = self.cast.ty.asNullable();
        self.bytes = c.bytes;
        self.meta = c.meta;
        self.elem = elem;
        self.max_def = max_def;
        self.codes_only = codes_only and (self.cast.ty.kind == .string or self.cast.ty.kind == .bytes);
        const at = std.math.cast(u64, c.meta.startOffset()) orelse return Error.CorruptParquetPage;
        if (at < c.start) return Error.CorruptParquetPage;
        self.offset = std.math.cast(usize, at - c.start) orelse return Error.CorruptParquetPage;
        self.rows = rows;
        self.left = 0;
    }

    /// The next `n` rows, at most those left in the chunk, as a column in `arena` or on
    /// the page. Rows of a page left behind for the next one are copied off it first.
    fn read(self: *Cursor, arena: std.mem.Allocator, n: usize) !column.Column {
        if (n > self.rows) return Error.CorruptParquetPage;
        if (self.left == 0) try self.turn();
        const first = try self.present(arena, @min(n, self.left));
        if (n <= self.left and first.defs == null) if (try self.view(arena, n)) |c| {
            self.took(n);
            return c;
        };
        var parts = std.array_list.Managed(column.Column).init(arena);
        var b = try self.builder(arena, n);
        var got: usize = 0;
        var at = first;
        while (true) {
            const k = @min(n - got, self.left);
            if (self.vals == .whole) {
                if (b.rows > 0) try parts.append(try b.finish());
                b = try self.builder(arena, n - got);
                const w = &self.vals.whole;
                const part = try column.slice(arena, w.col, w.at, k);
                try parts.append(if (got + k < n) try column.copy(arena, part) else part);
                w.at += k;
            } else try self.decode(arena, &b, at);
            self.took(k);
            got += k;
            if (got == n) break;
            try self.turn();
            at = try self.present(arena, @min(n - got, self.left));
        }
        if (b.rows > 0 or parts.items.len == 0) try parts.append(try b.finish());
        const out = if (parts.items.len == 1) parts.items[0] else try column.concat(arena, parts.items, n);
        if (self.vals != .whole or parts.items.len > 1) chunk.readUnsigned(self.elem, out);
        return out;
    }

    fn builder(self: *const Cursor, arena: std.mem.Allocator, n: usize) !column.Builder {
        var b = try column.Builder.initCapacity(arena, self.cast.ty, n);
        b.codes_only = self.codes_only;
        return b;
    }

    fn took(self: *Cursor, n: usize) void {
        self.left -= n;
        self.rows -= n;
    }

    /// Of the next `n` rows of the page, those with a value: their levels when some have
    /// none, and how many.
    const Present = struct { defs: ?[]const u32, n: usize };

    fn present(self: *Cursor, arena: std.mem.Allocator, n: usize) !Present {
        if (self.vals == .whole) return .{ .defs = null, .n = n };
        const lv = if (self.levels) |*l| l else return .{ .defs = null, .n = n };
        if (try lv.same(n, self.max_def)) return .{ .defs = null, .n = n };
        const defs = try arena.alloc(u32, n);
        try lv.fill(defs);
        var k: usize = 0;
        for (defs) |d| k += @intFromBool(d == self.max_def);
        return .{ .defs = if (k == n) null else defs, .n = k };
    }

    /// The next `n` rows, all present, as a view on the page: numbers the page holds as
    /// the column's store does, whole and aligned. Null for any others.
    fn view(self: *Cursor, arena: std.mem.Allocator, n: usize) !?column.Column {
        if (comptime @import("builtin").cpu.arch.endian() != .little) return null;
        const body = switch (self.vals) {
            .plain => |b| b,
            .whole => |*w| {
                const c = try column.slice(arena, w.col, w.at, n);
                w.at += n;
                return c;
            },
            else => return null,
        };
        const ty = self.cast.ty;
        const kept = switch (self.meta.ty) {
            .double => ty.kind == .float,
            .int64 => !self.cast.unsigned and switch (ty.kind) {
                .int => true,
                .timestamp, .time => self.cast.tick == .us,
                .decimal => ty.precision >= 1,
                else => false,
            },
            .int32 => ty.kind == .date,
            else => false,
        };
        if (!kept) return null;
        const width: usize = if (self.meta.ty == .int32) 4 else 8;
        if (n > body.len / width) return Error.CorruptParquetPage;
        if (!std.mem.isAligned(@intFromPtr(body.ptr), width)) return null;
        const raw = @constCast(body[0 .. n * width]);
        self.vals = .{ .plain = body[n * width ..] };
        const data: column.Column.Data = switch (column.storageOf(ty.kind)) {
            .i32 => .{ .i32 = @alignCast(std.mem.bytesAsSlice(i32, raw)) },
            .f64 => .{ .f64 = @alignCast(std.mem.bytesAsSlice(f64, raw)) },
            .i64 => .{ .i64 = @alignCast(std.mem.bytesAsSlice(i64, raw)) },
            .dec => column.dataLike(.d64, .{ .tag = .d64, .scale = ty.scale }, @alignCast(std.mem.bytesAsSlice(column.Dec64, raw))),
            else => unreachable,
        };
        return .{ .ty = ty, .len = n, .validity = try column.Bitmap.initFull(arena, n), .data = data };
    }

    /// The next rows of the page, `at` saying which are present, onto `b`.
    fn decode(self: *Cursor, arena: std.mem.Allocator, b: *column.Builder, at: Present) !void {
        const rows = chunk.Rows{ .arena = arena, .b = b, .defs = at.defs, .max_def = self.max_def };
        const n = at.n;
        if (self.vals != .dict) try b.spellSoFar();
        switch (self.vals) {
            .plain => |*body| {
                const len = self.elem.type_length orelse 0;
                if (self.meta.ty == .byte_array) {
                    if (n > body.len / 4) return Error.CorruptParquetPage;
                    const vals = try chunk.plainByteArrays(arena, body.*, n);
                    try chunk.pushBytes(rows, self.cast, vals);
                    if (n > 0) body.* = body.*[@intFromPtr(vals[n - 1].ptr) + vals[n - 1].len - @intFromPtr(body.ptr) ..];
                    return;
                }
                try chunk.pushPlain(arena, rows, self.cast, self.meta.ty, len, body.*, n);
                body.* = body.*[n * plainWidth(self.meta.ty, len) ..];
            },
            .dict => |*h| {
                const d = try self.dictionary() orelse return Error.CorruptParquetPage;
                const idx = try arena.alloc(u32, n);
                try h.fill(idx);
                if (d.col.data == .bytes and !(b.codes_only and b.takesCodes(d.id))) _ = try d.flatFor(self.chunk.allocator());
                try chunk.pushDict(rows, self.cast, d, idx);
            },
            .delta => |*d| {
                const vals = try arena.alloc(i64, n);
                try d.fill(vals);
                if (self.meta.ty == .int32) for (vals) |*v| {
                    v.* = @as(i32, @truncate(v.*));
                };
                try chunk.pushInts(rows, self.cast, chunk.Items(i64){ .items = vals }, n);
            },
            .delta_length => |*x| {
                const lens = try arena.alloc(i64, n);
                try x.lens.fill(lens);
                const vals = try arena.alloc([]const u8, n);
                var off: usize = 0;
                for (vals, lens) |*o, l| {
                    const len: usize = @intCast(@max(0, l));
                    if (len > x.body.len - off) return Error.CorruptParquetPage;
                    o.* = x.body[off..][0..len];
                    off += len;
                }
                x.body = x.body[off..];
                try chunk.pushBytes(rows, self.cast, vals);
            },
            .whole => unreachable,
        }
    }

    fn dictionary(self: *Cursor) !?*chunk.Dict {
        if (self.dict == null) {
            const a = self.chunk.allocator();
            const pg = try chunk.readPageOf(a, self.bytes, self.dict_at orelse return null, self.meta, self.elem);
            self.dict = try chunk.readDict(a, pg, self.meta, self.elem, self.cast);
        }
        return &self.dict.?;
    }

    fn plainWidth(ty: parquet.PhysicalType, type_length: i32) usize {
        return switch (ty) {
            .int32, .float => 4,
            .int64, .double => 8,
            .int96 => 12,
            .fixed_len_byte_array => @intCast(@max(0, type_length)),
            else => 0,
        };
    }

    /// Passes the next `n` rows. A page all of whose rows are passed is never opened.
    fn skip(self: *Cursor, n_in: usize) !void {
        var n = n_in;
        if (n > self.rows) return Error.CorruptParquetPage;
        var buf: [1024]i64 = undefined;
        while (n > 0) {
            if (self.left == 0) {
                self.passing = n;
                defer self.passing = 0;
                n -= try self.turnPast();
                if (n == 0) break;
            }
            const k = @min(n, self.left, buf.len);
            var fba = std.heap.FixedBufferAllocator.init(std.mem.sliceAsBytes(&buf));
            const at = try self.present(fba.allocator(), k);
            switch (self.vals) {
                .plain => |*body| if (self.meta.ty == .byte_array) {
                    for (0..at.n) |_| {
                        if (body.len < 4) return Error.CorruptParquetPage;
                        const len: usize = std.mem.readInt(u32, body.*[0..4], .little);
                        if (len > body.len - 4) return Error.CorruptParquetPage;
                        body.* = body.*[4 + len ..];
                    }
                } else {
                    const size = at.n * plainWidth(self.meta.ty, self.elem.type_length orelse 0);
                    if (size > body.len) return Error.CorruptParquetPage;
                    body.* = body.*[size..];
                },
                .dict => |*h| try h.skip(at.n),
                .delta => |*d| try d.fill(buf[0..at.n]),
                .delta_length => |*x| {
                    try x.lens.fill(buf[0..at.n]);
                    var off: usize = 0;
                    for (buf[0..at.n]) |l| off +|= @intCast(@max(0, l));
                    if (off > x.body.len) return Error.CorruptParquetPage;
                    x.body = x.body[off..];
                },
                .whole => |*w| w.at += k,
            }
            self.took(k);
            n -= k;
        }
    }

    /// Opens the next data page with rows in it.
    fn turn(self: *Cursor) !void {
        _ = try self.turnPast();
    }

    /// `turn`, past the pages that hold no more rows than are being passed; the rows of
    /// those.
    fn turnPast(self: *Cursor) !usize {
        var past: usize = 0;
        while (true) {
            if (past == self.passing and past > 0) return past;
            if (self.offset >= self.bytes.len) return Error.CorruptParquetPage;
            const at = self.offset;
            const pg = try parquet.pageAt(self.bytes, at);
            self.offset = pg.next;
            switch (pg.header.ty) {
                .dictionary_page => {
                    self.dict = null;
                    self.dict_at = at;
                },
                .data_page, .data_page_v2 => {
                    const n = std.math.cast(usize, pg.header.num_values) orelse return Error.CorruptParquetPage;
                    if (n > self.rows) return Error.CorruptParquetPage;
                    if (n == 0) continue;
                    if (n <= self.passing - past) {
                        self.rows -= n;
                        past += n;
                        continue;
                    }
                    _ = self.page.reset(.retain_capacity);
                    if (!try self.openPage(pg, n)) try self.openWhole(at, n);
                    self.left = n;
                    return past;
                },
                .index_page => {},
                else => return Error.CorruptParquetPage,
            }
        }
    }

    /// The page `pg` of `n` entries, to be read in place; false for one that cannot be.
    fn openPage(self: *Cursor, pg: parquet.Framed, n: usize) !bool {
        const h = pg.header;
        switch (h.encoding) {
            .plain => if (self.meta.ty == .boolean) return false,
            .plain_dictionary, .rle_dictionary, .delta_binary_packed, .delta_length_byte_array => {},
            else => return false,
        }
        const a = self.page.allocator();
        const ulen: usize = @intCast(h.uncompressed_page_size);
        const width = encoding.bitWidth(self.max_def);
        self.levels = null;
        var body: []const u8 = undefined;
        if (h.ty == .data_page_v2) {
            const lvl = h.rep_levels_len + h.def_levels_len;
            if (lvl > pg.body.len or lvl > ulen) return Error.CorruptParquetPage;
            body = try self.inflate(a, if (h.is_compressed) self.meta.compression else .uncompressed, pg.body[lvl..], ulen - lvl, 0);
            if (self.max_def > 0 and h.def_levels_len > 0) self.levels = .init(pg.body[h.rep_levels_len..lvl], width);
        } else {
            var lead: usize = 0;
            if (self.max_def > 0 and self.meta.compression == .snappy) if (codecs.snappyHead(pg.body)) |head| if (head.len >= 4) {
                lead = (8 - (4 + @as(usize, std.mem.readInt(u32, head[0..4], .little))) % 8) % 8;
            };
            body = try self.inflate(a, self.meta.compression, pg.body, ulen, lead);
            if (self.max_def > 0) {
                if (body.len < 4) return Error.CorruptParquetPage;
                const len: usize = std.mem.readInt(u32, body[0..4], .little);
                if (len > body.len - 4) return Error.CorruptParquetPage;
                self.levels = .init(body[4..][0..len], width);
                body = body[4 + len ..];
            }
        }
        if (self.levels) |*l| if (encoding.rleAllEqual(l.r.p, width, n, self.max_def)) {
            self.levels = null;
        };
        self.vals = switch (h.encoding) {
            .plain => .{ .plain = body },
            .delta_binary_packed => .{ .delta = try .init(body) },
            .delta_length_byte_array => blk: {
                const lens = try encoding.Delta.init(body);
                break :blk .{ .delta_length = .{ .lens = lens, .body = body[try lens.end()..] } };
            },
            else => blk: {
                if (body.len < 1 or body[0] > 32) return Error.CorruptParquetPage;
                break :blk .{ .dict = .init(body[1..], @intCast(body[0])) };
            },
        };
        return true;
    }

    /// `src` decompressed `lead` bytes past a multiple of 8, or itself when it is not
    /// compressed.
    fn inflate(self: *const Cursor, a: std.mem.Allocator, codec: codecs.Codec, src: []const u8, len: usize, lead: usize) ![]const u8 {
        if (codec == .uncompressed) {
            if (src.len != len) return codecs.Error.CorruptCompressedData;
            return src;
        }
        if (!codecs.supported(codec)) return chunk.unreadCodec(self.elem, codec);
        try codecs.plausible(codec, src, len);
        const buf = try a.alignedAlloc(u8, .@"8", lead + len);
        try codecs.decompressInto(a, codec, src, buf[lead..]);
        return buf[lead..];
    }

    /// The page at `at` decoded whole.
    fn openWhole(self: *Cursor, at: usize, n: usize) !void {
        const a = self.page.allocator();
        self.levels = null;
        const pg = try chunk.readPageOf(a, self.bytes, at, self.meta, self.elem);
        var b = try column.Builder.initCapacity(a, self.cast.ty, n);
        _ = try chunk.appendDataPage(a, &b, pg, self.meta, self.elem, self.cast, self.max_def, try self.dictionary(), 0, null, n);
        const col = try b.finish();
        chunk.readUnsigned(self.elem, col);
        self.vals = .{ .whole = .{ .col = col, .at = 0 } };
    }
};

/// A column of the batch last handed on that was not decoded (`Column.Later`). Its cursor
/// stands at the batch's first row until the column is asked for, or passed.
const Pending = struct {
    cursor: *Cursor,
    /// The batch's own memory, which lasts as long as the batch.
    arena: std.mem.Allocator,
    n: usize,
    keep_codes: bool,
    reader: *Reader,
    got: ?column.Column = null,
    owed: bool = true,

    fn read(self: *Pending, arena: std.mem.Allocator) !column.Column {
        self.owed = false;
        var c = self.cursor.read(arena, self.n) catch |e| return self.reader.named(e);
        c.keep_codes = self.keep_codes and c.codes_only;
        return c;
    }

    fn all(p: *anyopaque) anyerror!column.Column {
        const self: *Pending = @ptrCast(@alignCast(p));
        if (self.got == null) self.got = try self.read(self.arena);
        return self.got.?;
    }

    fn take(p: *anyopaque, arena: std.mem.Allocator, rows: ?[]const usize) anyerror!column.Column {
        const self: *Pending = @ptrCast(@alignCast(p));
        const idx = rows orelse return if (self.got) |c| column.copy(arena, c) else self.read(arena);
        return column.pick(arena, try all(p), idx);
    }

    const vtable = column.Column.Later.VTable{ .take = take, .all = all };
};

/// The row groups of a reader, or of one after another, a batch at a time. Its buffers
/// are kept from one row group to the next, so a lane faults their pages in once.
pub const Stream = struct {
    back: std.mem.Allocator = pagecache.process,
    /// What a row group's columns share: ranges fetched for several of them, its nested
    /// columns, which are decoded whole.
    group: ?Arena = null,
    cursors: std.ArrayListUnmanaged(Cursor) = .empty,
    nested: []?column.Column = &.{},
    turn: Reader.Turn = undefined,
    /// For each column, whether the operator above takes it undecoded; those of the last
    /// batch that were.
    later: []const bool = &.{},
    /// For each column, whether its text may be handed on as codes, besides those the
    /// reader was told of (`Reader.codes_only`).
    coded: []const bool = &.{},
    pending: std.ArrayListUnmanaged(Pending) = .empty,
    at: usize = 0,
    rows: usize = 0,

    /// The next batch of `r`, null once its row groups are read. `r` may differ from the
    /// last call's only after a null or `drop`.
    pub fn next(self: *Stream, r: *Reader, arena: std.mem.Allocator) !?Batch {
        while (true) {
            if (self.at == self.rows) {
                if (!try self.open(r)) return null;
            } else for (self.pending.items) |*p| if (p.owed) p.cursor.skip(p.n) catch |e| return r.named(e);
            self.pending.clearRetainingCapacity();
            try self.pending.ensureTotalCapacity(self.back, r.outputs.len);
            const leave = r.fit == null and self.turn.gone == null and self.later.len == r.outputs.len;
            const n = @min(Batch.max_rows, self.rows - self.at);
            const cols = try arena.alloc(column.Column, r.outputs.len + @intFromBool(r.positions));
            var k: usize = 0;
            for (r.outputs, self.nested, cols[0..r.outputs.len], 0..) |o, whole, *c, i| switch (o) {
                .leaf => |li| {
                    const codes = r.codesOnly(r.leaves[li].schema_idx);
                    var p = Pending{ .cursor = &self.cursors.items[k], .arena = arena, .n = n, .keep_codes = (codes != null and codes.?.keep) or self.asCodes(i), .reader = r };
                    k += 1;
                    if (leave and self.later[i]) {
                        self.pending.appendAssumeCapacity(p);
                        c.* = try picker.later(arena, p.cursor.cast.ty, n, .{ .src = &self.pending.items[self.pending.items.len - 1], .vtable = &Pending.vtable });
                    } else c.* = try p.read(arena);
                },
                .nested => c.* = try column.slice(arena, whole.?, self.at, n),
            };
            const from = self.at;
            self.at += n;
            const b = try r.finishBatch(arena, cols, self.turn, from, n);
            if (b.len > 0) return b;
        }
    }

    fn asCodes(self: *const Stream, i: usize) bool {
        return i < self.coded.len and self.coded[i];
    }

    /// Leaves the row group being read, and whatever is held of it.
    pub fn drop(self: *Stream) void {
        self.at = 0;
        self.rows = 0;
    }

    fn open(self: *Stream, r: *Reader) !bool {
        if (self.group == null) self.group = .init(self.back);
        _ = self.group.?.reset(.retain_capacity);
        const a = self.group.?.allocator();
        self.turn = try r.turnGroup(a) orelse return false;
        const g = r.md.row_groups[self.turn.gi];
        self.nested = try a.alloc(?column.Column, r.outputs.len);
        var k: usize = 0;
        for (r.outputs, self.nested, 0..) |o, *whole, i| switch (o) {
            .leaf => |li| {
                whole.* = null;
                if (k == self.cursors.items.len) try self.cursors.append(self.back, .init(self.back));
                const c = &self.cursors.items[k];
                k += 1;
                const lf = r.leaves[li];
                const held = try r.chunkOf(c.clear(), g, lf);
                c.open(held, r.md.schema[lf.schema_idx], lf.max_def, self.turn.rows, r.codesOnly(lf.schema_idx) != null or self.asCodes(i)) catch |e| return r.named(e);
            },
            .nested => |n| whole.* = try r.nestedColumn(a, g, n, self.turn.rows),
        };
        self.at = 0;
        self.rows = self.turn.rows;
        return true;
    }

    pub fn deinit(self: *Stream) void {
        for (self.cursors.items) |*c| c.deinit();
        self.cursors.deinit(self.back);
        self.pending.deinit(self.back);
        if (self.group) |*g| g.deinit();
        self.* = .{ .back = self.back };
    }
};
