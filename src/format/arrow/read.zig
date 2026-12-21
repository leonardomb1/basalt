//! Arrow IPC reader — `FROM 'x.arrow'` / `.feather` / `.ipc` / `.arrows`.
//!
//! A stream is read in order: a schema, then dictionary and record batches as
//! they come. A file (Feather v2: `ARROW1` magic, messages, footer) is read
//! through its footer, which holds the schema and the offset of every block —
//! writers do not agree on what sits between the magic and the first batch, and
//! polars puts its dictionaries after the batches that use them, so a file's
//! dictionaries are all loaded up front and kept for the reader's life.
//!
//! The file is memory-mapped and each record batch is copied out of the mapping
//! into the batch arena, decompressing LZ4-frame or ZSTD bodies as they are
//! met. The copy is the whole cost for the common columns — a fixed-width or
//! `utf8` buffer is already the engine's own layout — which is the point of the
//! format: handing a dataframe to basalt as IPC is close to a memcpy, where
//! Parquet is an encode and a decode. A record batch is decompressed and checked
//! once, then handed out in windows of `window_rows` (a multiple of eight, so
//! validity bits copy as bytes): a writer that puts a whole frame in one batch
//! (polars does) would otherwise be converted and held whole. Field names are
//! duped, since the file is unmapped on close and a schema can outlive its reader.
//!
//! The file is untrusted: `flatbuf.Table` checks every offset before following
//! it, so a bad one is `CorruptArrow`, not a trap. A compressed buffer's declared
//! length may be at most 1024 times its frame (plus 1 MiB), so a hostile length cannot become a
//! huge allocation before a byte is decoded.
//!
//! Types map as the engine can hold them: every integer width to `int` but a
//! UInt64, which is the exact `DECIMAL(20,0)` (`types.unsignedType`), floats to `float`, the
//! three string layouts (`utf8`, `large_utf8`, `utf8_view`) to `string` and the
//! binary ones to `bytes`, `decimal128` to `decimal`, dates, times and
//! timestamps in any unit to basalt's day / microsecond types (a zoned
//! timestamp reads as its UTC wall-clock, as Parquet's does), a duration to its
//! count of microseconds as an `int` (the engine has no interval type),
//! dictionary encodings to their values, and the nested types — lists of any
//! layout, structs, maps — to basalt's own nested columns (`nestedColumn`), which
//! share Arrow's layout. Every column is nullable: the bitmap is the truth. A null-typed column is
//! an all-null `string`. A union is refused by name in `Reader.why` only when a
//! column the query reads holds one; otherwise its buffers are stepped past (a
//! dense union has offsets, and before IPC V5 a union has a validity buffer).
//! Run-end and list-view encodings, a dictionary-encoded nested column, and one
//! dictionary id declared as two types are refused by name whatever is read.
//!
//! A projection is a hint, as for parquet: an unknown name is ignored, and one
//! that names none of the columns still reads rows. Only the first stream of a
//! file is read: a `basalt run --format arrow` capture of several results holds
//! several, and which one a query meant is not something to guess.

const std = @import("std");
const filemap = @import("../../base/filemap.zig");
const pagecache = @import("../../exec/pagecache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");
const column = @import("../../exec/column.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Value = @import("../../exec/value.zig").Value;
const eval = @import("../../exec/eval.zig");
const driver = @import("../../exec/driver.zig");
const codec = @import("../compress/codecs.zig");
const flatbuf = @import("flatbuf.zig");
const civil = @import("../../base/civil.zig");
const jsontext = @import("../../exec/jsontext.zig");

pub const Error = error{
    NotArrow,
    CorruptArrow,
    UnsupportedArrow,
    ArrowIntOverflow,
} || codec.Error || std.mem.Allocator.Error;

const magic = "ARROW1";

pub fn isPath(path: []const u8) bool {
    inline for (.{ ".arrow", ".arrows", ".feather", ".ipc" }) |ext| {
        if (std.ascii.endsWithIgnoreCase(path, ext)) return true;
    }
    return false;
}

const Fb = flatbuf.Table;

const Kind = enum {
    null_,
    int,
    float,
    bool_,
    decimal,
    date_day,
    date_ms,
    time,
    timestamp,
    duration,
    utf8,
    large_utf8,
    utf8_view,
    binary,
    large_binary,
    binary_view,
    fixed_binary,
    list,
    large_list,
    fixed_list,
    struct_,
    map,
    union_,
};

const Field = struct {
    name: []const u8,
    kind: Kind,
    bit_width: u16 = 0,
    signed: bool = true,
    unit: Unit = .us,
    precision: u8 = 0,
    scale: u8 = 0,
    fixed_size: usize = 0,
    dict: ?Dict = null,
    children: []Field = &.{},
    dense: bool = false,

    const Dict = struct { id: i64, index_bits: u16, index_signed: bool };

    /// Whether `o` holds values laid out as `self` does, as a dictionary's batch is read.
    fn sameLayout(self: Field, o: Field) bool {
        return self.kind == o.kind and self.bit_width == o.bit_width and self.signed == o.signed and self.unit == o.unit and
            self.precision == o.precision and self.scale == o.scale and self.fixed_size == o.fixed_size;
    }

    fn basaltType(self: Field) types.Type {
        const t: types.Type = switch (self.kind) {
            .int => if (self.signed) types.Type.init(.int) else types.unsignedType(@intCast(self.bit_width)),
            .duration => types.Type.init(.int),
            .float => types.Type.init(.float),
            .bool_ => types.Type.init(.bool),
            .decimal => types.Type.decimal(self.precision, self.scale),
            .date_day, .date_ms => types.Type.init(.date),
            .time => types.Type.init(.time),
            .timestamp => types.Type.init(.timestamp),
            .utf8, .large_utf8, .utf8_view => types.Type.init(.string),
            .binary, .large_binary, .binary_view, .fixed_binary => types.Type.init(.bytes),
            .null_ => types.Type.nullColumn(false),
            .list, .large_list, .fixed_list, .struct_, .map, .union_ => types.Type.init(.string),
        };
        return t.asNullable();
    }
};

const Unit = civil.Tick;

/// Arrow's TimeUnit code (0..3, seconds to nanoseconds) as a tick.
fn unitOf(v: i16) Error!Unit {
    return switch (v) {
        0 => .s,
        1 => .ms,
        2 => .us,
        3 => .ns,
        else => Error.CorruptArrow,
    };
}

const TypeTag = enum(u8) {
    null_ = 1,
    int = 2,
    floating_point = 3,
    binary = 4,
    utf8 = 5,
    bool_ = 6,
    decimal = 7,
    date = 8,
    time = 9,
    timestamp = 10,
    interval = 11,
    list = 12,
    struct_ = 13,
    union_ = 14,
    fixed_size_binary = 15,
    fixed_size_list = 16,
    map = 17,
    duration = 18,
    large_binary = 19,
    large_utf8 = 20,
    large_list = 21,
    run_end_encoded = 22,
    binary_view = 23,
    utf8_view = 24,
    list_view = 25,
    large_list_view = 26,
    _,
};

fn parseField(arena: std.mem.Allocator, f: Fb, why: *[]const u8) Error!Field {
    return parseFieldAt(arena, f, why, 0);
}

fn parseFieldAt(arena: std.mem.Allocator, f: Fb, why: *[]const u8, depth: usize) Error!Field {
    if (depth > types.max_nesting) {
        why.* = "the schema nests fields more than 64 deep";
        return Error.UnsupportedArrow;
    }
    var out = Field{ .name = try arena.dupe(u8, (try f.string(0)) orelse ""), .kind = .null_ };
    const tag: TypeTag = @enumFromInt(try f.int(u8, 2, 0));
    const t = try f.table(3);
    switch (tag) {
        .null_ => out.kind = .null_,
        .int => {
            const tt = t orelse return Error.CorruptArrow;
            out.kind = .int;
            out.bit_width = std.math.cast(u16, try tt.int(i32, 0, 0)) orelse return Error.CorruptArrow;
            out.signed = (try tt.int(u8, 1, 0)) != 0;
            switch (out.bit_width) {
                8, 16, 32, 64 => {},
                else => return Error.CorruptArrow,
            }
        },
        .floating_point => {
            const p = if (t) |tt| try tt.int(i16, 0, 0) else 0;
            out.kind = .float;
            out.bit_width = switch (p) {
                1 => 32,
                2 => 64,
                else => {
                    why.* = try msgfmt.allocPrint(arena, "column `{s}`: half-precision floats are not supported", .{out.name});
                    return Error.UnsupportedArrow;
                },
            };
        },
        .bool_ => out.kind = .bool_,
        .decimal => {
            const tt = t orelse return Error.CorruptArrow;
            const prec = try tt.int(i32, 0, 0);
            const scale = try tt.int(i32, 1, 0);
            const bw = try tt.int(i32, 2, 128);
            if (bw != 128 or prec < 1 or prec > 38 or scale < 0 or scale > prec) {
                why.* = try msgfmt.allocPrint(arena, "column `{s}`: decimal({d},{d}) at {d} bits does not fit the engine's 38-digit decimal", .{ out.name, prec, scale, bw });
                return Error.UnsupportedArrow;
            }
            out.kind = .decimal;
            out.precision = @intCast(prec);
            out.scale = @intCast(scale);
        },
        .date => {
            const u = if (t) |tt| try tt.int(i16, 0, 1) else 1;
            out.kind = if (u == 0) .date_day else .date_ms;
        },
        .time => {
            const tt = t orelse return Error.CorruptArrow;
            out.kind = .time;
            out.unit = try unitOf(try tt.int(i16, 0, 1));
            out.bit_width = std.math.cast(u16, try tt.int(i32, 1, 32)) orelse return Error.CorruptArrow;
            if (out.bit_width != 32 and out.bit_width != 64) return Error.CorruptArrow;
        },
        .timestamp => {
            const tt = t orelse return Error.CorruptArrow;
            out.kind = .timestamp;
            out.unit = try unitOf(try tt.int(i16, 0, 0));
        },
        .duration => {
            out.kind = .duration;
            out.unit = if (t) |tt| try unitOf(try tt.int(i16, 0, 1)) else .ms;
        },
        .utf8 => out.kind = .utf8,
        .large_utf8 => out.kind = .large_utf8,
        .utf8_view => out.kind = .utf8_view,
        .binary => out.kind = .binary,
        .large_binary => out.kind = .large_binary,
        .binary_view => out.kind = .binary_view,
        .fixed_size_binary => {
            const tt = t orelse return Error.CorruptArrow;
            const w = try tt.int(i32, 0, 0);
            if (w < 0) return Error.CorruptArrow;
            out.kind = .fixed_binary;
            out.fixed_size = @intCast(w);
        },
        .list => out.kind = .list,
        .large_list => out.kind = .large_list,
        .fixed_size_list => {
            const tt = t orelse return Error.CorruptArrow;
            const w = try tt.int(i32, 0, 0);
            if (w < 0) return Error.CorruptArrow;
            out.kind = .fixed_list;
            out.fixed_size = @intCast(w);
        },
        .struct_ => out.kind = .struct_,
        .map => out.kind = .map,
        .union_ => {
            out.kind = .union_;
            out.dense = if (t) |tt| (try tt.int(i16, 0, 0)) == 1 else false;
        },
        else => {
            why.* = try msgfmt.allocPrint(arena, "column `{s}`: the Arrow {s} type is not supported", .{ out.name, tagName(tag) });
            return Error.UnsupportedArrow;
        },
    }
    if (try f.table(4)) |d| {
        const idx = try d.table(1);
        const bits = if (idx) |it| try it.int(i32, 0, 32) else 32;
        out.dict = .{
            .id = try d.int(i64, 0, 0),
            .index_bits = std.math.cast(u16, bits) orelse return Error.CorruptArrow,
            .index_signed = if (idx) |it| (try it.int(u8, 1, 0)) != 0 else true,
        };
        switch (out.dict.?.index_bits) {
            8, 16, 32, 64 => {},
            else => return Error.CorruptArrow,
        }
        switch (out.kind) {
            .list, .large_list, .fixed_list, .struct_, .map, .union_ => {
                why.* = try msgfmt.allocPrint(arena, "column `{s}`: a dictionary-encoded list, struct, map or union is not supported; write it without dictionary encoding", .{out.name});
                return Error.UnsupportedArrow;
            },
            else => {},
        }
    }
    if (try f.vector(5, 4)) |kids| {
        out.children = try arena.alloc(Field, kids.len);
        for (out.children, 0..) |*c, i| c.* = try parseFieldAt(arena, try f.tableAt(kids, i), why, depth + 1);
    }
    const want_children: ?usize = switch (out.kind) {
        .list, .large_list, .fixed_list, .map => 1,
        else => null,
    };
    if (want_children) |n| if (out.children.len != n) return Error.CorruptArrow;
    return out;
}

/// The name of a union a column holds, itself or nested, which reading it would need.
fn unionIn(f: Field) ?[]const u8 {
    if (f.kind == .union_) return f.name;
    for (f.children) |c| if (unionIn(c)) |n| return n;
    return null;
}

fn tagName(t: TypeTag) []const u8 {
    return switch (t) {
        .interval => "Interval",
        .union_ => "Union",
        .run_end_encoded => "RunEndEncoded",
        .list_view => "ListView",
        .large_list_view => "LargeListView",
        else => "unknown",
    };
}

const Buf = struct {
    raw: []const u8,
    compressed: bool,
};

const Arr = struct {
    len: usize,
    null_count: usize,
    bufs: []Buf,
    variadic: []Buf = &.{},
    children: []Arr = &.{},
};

const Walk = struct {
    arena: std.mem.Allocator,
    body: []const u8,
    compressed: ?Codec,
    nodes: Fb.Vec,
    bufs: Fb.Vec,
    variadic_counts: ?Fb.Vec,
    meta: []const u8,
    version: i16,
    ni: usize = 0,
    bi: usize = 0,
    vi: usize = 0,

    /// A field node's length and null count. A length past 2^31-1 is refused, so
    /// every buffer size computed from it (length times width) fits.
    fn node(self: *Walk) Error!struct { len: usize, nulls: usize } {
        if (self.ni >= self.nodes.len) return Error.CorruptArrow;
        const at = self.nodes.at + self.ni * 16;
        self.ni += 1;
        const len = try Fb.rd(i64, self.meta, at);
        const nulls = try Fb.rd(i64, self.meta, at + 8);
        if (len < 0 or len > std.math.maxInt(i32) or nulls < 0 or nulls > len) return Error.CorruptArrow;
        return .{ .len = @intCast(len), .nulls = @intCast(nulls) };
    }

    fn buf(self: *Walk) Error!Buf {
        if (self.bi >= self.bufs.len) return Error.CorruptArrow;
        const at = self.bufs.at + self.bi * 16;
        self.bi += 1;
        const off = try Fb.rd(i64, self.meta, at);
        const len = try Fb.rd(i64, self.meta, at + 8);
        if (off < 0 or len < 0 or off > self.body.len or len > self.body.len - @as(usize, @intCast(off)))
            return Error.CorruptArrow;
        return .{ .raw = self.body[@intCast(off)..][0..@intCast(len)], .compressed = self.compressed != null };
    }

    fn array(self: *Walk, f: Field) Error!Arr {
        const n = try self.node();
        var a = Arr{ .len = n.len, .null_count = n.nulls, .bufs = &.{} };
        if (f.dict != null) {
            a.bufs = try self.take(2);
            return a;
        }
        switch (f.kind) {
            .null_ => {},
            .int, .float, .bool_, .decimal, .date_day, .date_ms, .time, .timestamp, .duration, .fixed_binary => a.bufs = try self.take(2),
            .utf8, .large_utf8, .binary, .large_binary => a.bufs = try self.take(3),
            .utf8_view, .binary_view => {
                a.bufs = try self.take(2);
                const counts = self.variadic_counts orelse return Error.CorruptArrow;
                if (self.vi >= counts.len) return Error.CorruptArrow;
                const nv = try Fb.rd(i64, self.meta, counts.at + self.vi * 8);
                self.vi += 1;
                if (nv < 0 or nv > self.bufs.len) return Error.CorruptArrow;
                a.variadic = try self.take(@intCast(nv));
            },
            .list, .large_list, .map => {
                a.bufs = try self.take(2);
                a.children = try self.arena.alloc(Arr, 1);
                a.children[0] = try self.array(f.children[0]);
            },
            .fixed_list => {
                a.bufs = try self.take(1);
                a.children = try self.arena.alloc(Arr, 1);
                a.children[0] = try self.array(f.children[0]);
            },
            .struct_ => {
                a.bufs = try self.take(1);
                a.children = try self.arena.alloc(Arr, f.children.len);
                for (a.children, f.children) |*c, cf| c.* = try self.array(cf);
            },
            .union_ => {
                const validity: usize = if (self.version < 4) 1 else 0;
                a.bufs = try self.take(validity + @as(usize, if (f.dense) 2 else 1));
                a.children = try self.arena.alloc(Arr, f.children.len);
                for (a.children, f.children) |*c, cf| c.* = try self.array(cf);
            },
        }
        return a;
    }

    fn take(self: *Walk, n: usize) Error![]Buf {
        const out = try self.arena.alloc(Buf, n);
        for (out) |*b| b.* = try self.buf();
        return out;
    }
};

const Codec = enum { lz4_frame, zstd };

/// A buffer's bytes, decompressed if the batch was: an i64 uncompressed length,
/// then the codec's frame, or the bytes as they are when the length is -1.
fn bytesOf(arena: std.mem.Allocator, b: Buf, c: ?Codec) Error![]const u8 {
    if (!b.compressed or b.raw.len == 0) return b.raw;
    if (b.raw.len < 8) return Error.CorruptArrow;
    const ulen = std.mem.readInt(i64, b.raw[0..8], .little);
    const rest = b.raw[8..];
    if (ulen == -1) return rest;
    if (ulen < 0) return Error.CorruptArrow;
    const most = codec.maxExpansion(switch (c.?) {
        .lz4_frame => .lz4,
        .zstd => .zstd,
    }, rest.len).?;
    if (@as(u64, @intCast(ulen)) > most) return Error.CorruptArrow;
    const out = try arena.alloc(u8, @intCast(ulen));
    switch (c.?) {
        .lz4_frame => try codec.lz4Frame(rest, out),
        .zstd => try codec.zstdInto(arena, rest, out),
    }
    return out;
}

/// One IPC message as a stream delivers it: its flatbuffer `Message` and its body.
pub const Fed = struct { meta: []const u8, body: []const u8 };

/// A source of messages: `next` gives the next one, null at the end.
pub const Feed = struct {
    ctx: *anyopaque,
    next: *const fn (*anyopaque) anyerror!?Fed,
};

pub const Reader = struct {
    arena: std.mem.Allocator,
    map: filemap.Map,
    data: []const u8 = &.{},
    end: usize,
    pos: usize,
    blocks: ?[]const Block = null,
    block_i: usize = 0,
    fields: []Field,
    keep: []usize,
    schema: types.Schema,
    dicts: std.AutoHashMap(i64, column.Column),
    why: []const u8 = "",
    path: []const u8 = "",
    done: bool = false,
    rb_arena: std.heap.ArenaAllocator = std.heap.ArenaAllocator.init(pagecache.process),
    cursors: []*Cursor = &.{},
    rb_rows: usize = 0,
    rb_off: usize = 0,
    /// Where the messages come from when they are not in `data`: a stream received
    /// message by message (Arrow Flight's `DoGet`).
    feed: ?Feed = null,

    const window_rows = 64 * 1024;

    pub fn open(arena: std.mem.Allocator, path: []const u8) !*Reader {
        return openProjected(arena, path, null);
    }

    /// `open`, converting only the named columns.
    pub fn openProjected(arena: std.mem.Allocator, path: []const u8, want: ?[]const []const u8) !*Reader {
        if (std.mem.indexOf(u8, path, "://") != null) return Error.UnsupportedArrow;
        const file = try std.fs.cwd().openFile(path, .{});
        defer file.close();
        const map = try filemap.whole(file);
        errdefer filemap.release(map);
        if (map.len < 8) return Error.NotArrow;
        const self = try arena.create(Reader);
        self.* = .{
            .arena = arena,
            .map = map,
            .end = map.len,
            .pos = 0,
            .fields = &.{},
            .keep = &.{},
            .schema = .{ .fields = &.{} },
            .dicts = std.AutoHashMap(i64, column.Column).init(arena),
            .path = path,
        };
        errdefer self.dicts.deinit();
        try self.init(want);
        filemap.noteRead(map.len);
        return self;
    }

    /// Open over bytes already in memory, which must outlive the reader.
    pub fn openBytes(arena: std.mem.Allocator, bytes: []const u8, want: ?[]const []const u8) !*Reader {
        const self = try arena.create(Reader);
        self.* = .{
            .arena = arena,
            .map = &.{},
            .end = bytes.len,
            .pos = 0,
            .fields = &.{},
            .keep = &.{},
            .schema = .{ .fields = &.{} },
            .dicts = std.AutoHashMap(i64, column.Column).init(arena),
        };
        try self.initOver(bytes, want);
        return self;
    }

    /// Open over messages handed one at a time by `feed`, the first a schema. Each
    /// message's bytes must stay valid until `feed` is asked for the next one.
    pub fn openFeed(arena: std.mem.Allocator, feed: Feed, want: ?[]const []const u8) !*Reader {
        const self = try arena.create(Reader);
        self.* = .{
            .arena = arena,
            .map = &.{},
            .end = 0,
            .pos = 0,
            .fields = &.{},
            .keep = &.{},
            .schema = .{ .fields = &.{} },
            .dicts = std.AutoHashMap(i64, column.Column).init(arena),
            .feed = feed,
        };
        errdefer self.dicts.deinit();
        const first = (try self.fedMessage()) orelse return Error.CorruptArrow;
        if (first.header != 1) return Error.CorruptArrow;
        try self.fromSchema(first.table, want, &.{});
        return self;
    }

    fn fedMessage(self: *Reader) !?Message {
        const m = (try self.feed.?.next(self.feed.?.ctx)) orelse return null;
        const msg = try Fb.root(m.meta);
        const body_len = try msg.int(i64, 3, 0);
        if (body_len < 0 or @as(usize, @intCast(body_len)) > m.body.len) return Error.CorruptArrow;
        return .{
            .header = try msg.int(u8, 1, 0),
            .table = (try msg.table(2)) orelse return Error.CorruptArrow,
            .body = m.body[0..@intCast(body_len)],
            .meta = m.meta,
        };
    }

    fn init(self: *Reader, want: ?[]const []const u8) !void {
        return self.initOver(self.map, want);
    }

    fn initOver(self: *Reader, data: []const u8, want: ?[]const []const u8) !void {
        self.data = data;
        var sch: Fb = undefined;
        var dict_blocks: []const Block = &.{};
        if (data.len >= 8 and std.mem.eql(u8, data[0..6], magic)) {
            if (data.len < 8 + 10 or !std.mem.eql(u8, data[data.len - 6 ..], magic)) return Error.CorruptArrow;
            const flen = std.mem.readInt(i32, data[data.len - 10 ..][0..4], .little);
            if (flen < 0 or @as(usize, @intCast(flen)) > data.len - 18) return Error.CorruptArrow;
            const fstart = data.len - 10 - @as(usize, @intCast(flen));
            self.end = fstart;
            const footer = try Fb.root(data[fstart..][0..@intCast(flen)]);
            sch = (try footer.table(1)) orelse return Error.CorruptArrow;
            dict_blocks = try blocksOf(self.arena, footer, 2, fstart);
            self.blocks = try blocksOf(self.arena, footer, 3, fstart);
        } else if (std.mem.readInt(u32, data[0..4], .little) == 0xFFFFFFFF) {
            self.pos = 0;
            self.end = data.len;
            const first = (try self.nextMessage()) orelse return Error.CorruptArrow;
            if (first.header != 1) return Error.CorruptArrow;
            sch = first.table;
        } else return Error.NotArrow;
        try self.fromSchema(sch, want, dict_blocks);
    }

    /// The reader's fields and the columns it keeps, from schema table `sch`; then
    /// the dictionaries a file's footer lists, loaded up front.
    fn fromSchema(self: *Reader, sch: Fb, want: ?[]const []const u8, dict_blocks: []const Block) !void {
        if ((try sch.int(i16, 0, 0)) != 0) return self.refuse("big-endian Arrow data is not supported");
        const fv = (try sch.vector(1, 4)) orelse return Error.CorruptArrow;
        self.fields = try self.arena.alloc(Field, fv.len);
        for (self.fields, 0..) |*f, i| f.* = parseField(self.arena, try sch.tableAt(fv, i), &self.why) catch |e|
            return if (e == Error.UnsupportedArrow) self.refuse(self.why) else e;
        var owners = std.AutoHashMap(i64, DictOwner).init(self.arena);
        for (self.fields) |top| try self.noteDicts(&owners, top.name, top);

        var keep = std.array_list.Managed(usize).init(self.arena);
        for (self.fields, 0..) |f, i| {
            if (want) |w| if (!driver.wantsColumn(w, f.name)) continue;
            try keep.append(i);
        }
        if (keep.items.len == 0 and self.fields.len > 0) {
            for (self.fields, 0..) |f, i| {
                if (unionIn(f) == null) break try keep.append(i);
            } else try keep.append(0);
        }
        self.keep = try keep.toOwnedSlice();
        for (self.keep) |i| if (unionIn(self.fields[i])) |u| {
            const f = self.fields[i];
            return self.refuse(if (f.kind == .union_)
                try msgfmt.allocPrint(self.arena, "column `{s}`: the Arrow Union type is not supported", .{f.name})
            else
                try msgfmt.allocPrint(self.arena, "column `{s}`: its field `{s}` is an Arrow Union, which is not supported", .{ f.name, u }));
        };
        const out = try self.arena.alloc(types.Schema.Field, self.keep.len);
        for (out, self.keep) |*o, i| o.* = .{ .name = self.fields[i].name, .ty = (try fieldType(self.arena, self.fields[i])).asNullable() };
        self.schema = .{ .fields = out };

        for (dict_blocks) |b| {
            const m = try self.messageAt(b);
            if (m.header != 2) return Error.CorruptArrow;
            try self.readDictionary(m);
        }
    }

    const DictOwner = struct { col: []const u8, f: Field };

    /// Refuses a dictionary id that fields declare with different value types: its
    /// batch is laid out as the first one's type, so another would read those values as its own.
    fn noteDicts(self: *Reader, owners: *std.AutoHashMap(i64, DictOwner), col: []const u8, f: Field) !void {
        if (f.dict) |d| {
            const got = try owners.getOrPut(d.id);
            if (!got.found_existing) {
                got.value_ptr.* = .{ .col = col, .f = f };
            } else if (!got.value_ptr.f.sameLayout(f)) {
                return self.refuse(try msgfmt.allocPrint(self.arena, "column `{s}`: dictionary {d} is also column `{s}`'s, as another type; an Arrow dictionary holds one type, so the writer must give each type its own dictionary id", .{ col, d.id, got.value_ptr.col }));
            }
        }
        for (f.children) |c| try self.noteDicts(owners, col, c);
    }

    const Block = struct { offset: usize, meta_len: usize, body_len: usize };

    fn blocksOf(arena: std.mem.Allocator, footer: Fb, slot: usize, limit: usize) Error![]const Block {
        const v = (try footer.vector(slot, 24)) orelse return &.{};
        const out = try arena.alloc(Block, v.len);
        for (out, 0..) |*b, i| {
            const at = v.at + i * 24;
            const off = try Fb.rd(i64, footer.buf, at);
            const ml = try Fb.rd(i32, footer.buf, at + 8);
            const bl = try Fb.rd(i64, footer.buf, at + 16);
            if (off < 8 or ml < 8 or bl < 0) return Error.CorruptArrow;
            const o: usize = @intCast(off);
            if (o > limit or @as(usize, @intCast(ml)) > limit - o or @as(usize, @intCast(bl)) > limit - o - @as(usize, @intCast(ml)))
                return Error.CorruptArrow;
            b.* = .{ .offset = o, .meta_len = @intCast(ml), .body_len = @intCast(bl) };
        }
        return out;
    }

    fn messageAt(self: *Reader, b: Block) Error!Message {
        const data = self.data;
        var at = b.offset;
        var len = std.mem.readInt(u32, data[at..][0..4], .little);
        at += 4;
        if (len == 0xFFFFFFFF) {
            len = std.mem.readInt(u32, data[at..][0..4], .little);
            at += 4;
        }
        if (len > b.offset + b.meta_len - at) return Error.CorruptArrow;
        const meta = data[at..][0..len];
        const msg = try Fb.root(meta);
        const body_at = b.offset + b.meta_len;
        return .{
            .header = try msg.int(u8, 1, 0),
            .table = (try msg.table(2)) orelse return Error.CorruptArrow,
            .body = data[body_at..][0..b.body_len],
            .meta = meta,
        };
    }

    const Message = struct { header: u8, table: Fb, body: []const u8, meta: []const u8 };

    fn nextMessage(self: *Reader) Error!?Message {
        const data = self.data;
        if (self.pos + 4 > self.end) return null;
        var len = std.mem.readInt(u32, data[self.pos..][0..4], .little);
        var at = self.pos + 4;
        if (len == 0xFFFFFFFF) {
            if (at + 4 > self.end) return Error.CorruptArrow;
            len = std.mem.readInt(u32, data[at..][0..4], .little);
            at += 4;
        }
        if (len == 0) return null;
        if (len > self.end - at) return Error.CorruptArrow;
        const meta = data[at..][0..len];
        const msg = try Fb.root(meta);
        const body_len = try msg.int(i64, 3, 0);
        const body_at = at + len;
        if (body_len < 0 or @as(usize, @intCast(body_len)) > self.end - body_at) return Error.CorruptArrow;
        self.pos = body_at + @as(usize, @intCast(body_len));
        return .{
            .header = try msg.int(u8, 1, 0),
            .table = (try msg.table(2)) orelse return Error.CorruptArrow,
            .body = data[body_at..][0..@intCast(body_len)],
            .meta = meta,
        };
    }

    pub fn next(self: *Reader, arena: std.mem.Allocator) !?Batch {
        while (self.rb_off >= self.rb_rows) {
            if (!try self.loadBatch()) return null;
        }
        const n = @min(window_rows, self.rb_rows - self.rb_off);
        const cols = try arena.alloc(column.Column, self.keep.len);
        for (cols, self.cursors) |*c, cur| c.* = try toColumn(arena, cur, self.rb_off, n);
        self.rb_off += n;
        return .{ .schema = &self.schema, .columns = cols, .len = n };
    }

    /// Move to the next record batch; false at the end. A second schema ends the
    /// stream; an empty batch (a writer's trailer) loads like any other and yields no window.
    fn loadBatch(self: *Reader) !bool {
        if (self.blocks) |blocks| {
            if (self.block_i >= blocks.len) return false;
            const m = try self.messageAt(blocks[self.block_i]);
            self.block_i += 1;
            if (m.header != 3) return Error.CorruptArrow;
            try self.openBatch(m.table, m.body, m.meta);
            return true;
        }
        while (!self.done) {
            const m = (if (self.feed != null) try self.fedMessage() else try self.nextMessage()) orelse {
                self.done = true;
                break;
            };
            switch (m.header) {
                2 => try self.readDictionary(m),
                3 => {
                    try self.openBatch(m.table, m.body, m.meta);
                    return true;
                },
                1 => self.done = true,
                else => {},
            }
        }
        return false;
    }

    fn walker(arena: std.mem.Allocator, rb: Fb, body: []const u8, meta: []const u8) Error!Walk {
        var c: ?Codec = null;
        if (try rb.table(3)) |comp| {
            c = switch (try comp.int(i8, 0, 0)) {
                0 => .lz4_frame,
                1 => .zstd,
                else => return Error.CorruptArrow,
            };
            if ((try comp.int(i8, 1, 0)) != 0) return Error.CorruptArrow;
        }
        return .{
            .arena = arena,
            .body = body,
            .compressed = c,
            .nodes = (try rb.vector(1, 16)) orelse return Error.CorruptArrow,
            .bufs = (try rb.vector(2, 16)) orelse return Error.CorruptArrow,
            .variadic_counts = try rb.vector(4, 8),
            .meta = meta,
            .version = try (try Fb.root(meta)).int(i16, 0, 0),
        };
    }

    fn openBatch(self: *Reader, rb: Fb, body: []const u8, meta: []const u8) !void {
        _ = self.rb_arena.reset(.retain_capacity);
        const a = self.rb_arena.allocator();
        const n = try rb.int(i64, 0, 0);
        if (n < 0) return Error.CorruptArrow;
        var w = try walker(a, rb, body, meta);
        const arrs = try a.alloc(Arr, self.fields.len);
        for (arrs, self.fields) |*arr, f| arr.* = try w.array(f);
        self.cursors = try a.alloc(*Cursor, self.keep.len);
        for (self.cursors, self.keep) |*cur, i| {
            if (arrs[i].len != n) return Error.CorruptArrow;
            cur.* = try self.cursor(a, self.fields[i], arrs[i], w.compressed);
        }
        self.rb_rows = @intCast(n);
        self.rb_off = 0;
    }

    /// `why` as the error's account, so the message names what was refused.
    fn refuse(self: *Reader, why: []const u8) Error {
        self.why = why;
        var buf: [480]u8 = undefined;
        const msg = if (self.path.len == 0) why else std.fmt.bufPrint(&buf, "Arrow IPC `{s}`: {s}", .{ self.path, why }) catch why;
        return @errorCast(eval.explain(Error.UnsupportedArrow, msg));
    }

    fn readDictionary(self: *Reader, m: Message) !void {
        const id = try m.table.int(i64, 0, 0);
        const rb = (try m.table.table(1)) orelse return Error.CorruptArrow;
        var vf: ?Field = null;
        var col: []const u8 = "?";
        for (self.fields) |top| if (findDict(top, id)) |d| {
            vf = d;
            col = top.name;
            break;
        };
        if ((try m.table.int(u8, 2, 0)) != 0)
            return self.refuse(try msgfmt.allocPrint(self.arena, "column `{s}`: delta dictionary batches (a dictionary extended mid-stream) are not supported", .{col}));
        var f = vf orelse return;
        f.dict = null;
        var w = try walker(self.arena, rb, m.body, m.meta);
        const a = try w.array(f);
        const cur = try self.cursor(self.arena, f, a, w.compressed);
        try self.dicts.put(id, try toColumn(self.arena, cur, 0, a.len));
    }

    fn findDict(f: Field, id: i64) ?Field {
        if (f.dict) |d| if (d.id == id) return f;
        for (f.children) |c| if (findDict(c, id)) |x| return x;
        return null;
    }

    pub fn close(self: *Reader) void {
        self.rb_arena.deinit();
        self.dicts.deinit();
        filemap.release(self.map);
    }

    pub fn source(self: *Reader) driver.Source {
        return .{ .ptr = self, .vtable = &source_vtable };
    }

    /// Rows `off .. off + n` of a checked array as an engine column; `off` is a multiple of eight.
    fn toColumn(arena: std.mem.Allocator, cur: *const Cursor, off: usize, n: usize) anyerror!column.Column {
        const f = cur.f;
        if (cur.dict == null) switch (f.kind) {
            .list, .large_list, .fixed_list, .struct_, .map => return nestedColumn(arena, cur, off, n),
            else => {},
        };
        const ty = f.basaltType();
        const fixed = cur.dict == null and switch (f.kind) {
            .int => f.bit_width == 64 and f.signed,
            .timestamp => f.unit == .us,
            .time => f.unit == .us and f.bit_width == 64,
            .float => f.bit_width == 64,
            .date_day, .utf8, .binary, .utf8_view, .binary_view, .large_utf8, .large_binary => true,
            else => false,
        };
        if (fixed) {
            const valid = try windowValidity(arena, cur, off, n);
            const data: column.Column.Data = switch (f.kind) {
                .int, .timestamp, .time => .{ .i64 = try copyAs(i64, arena, cur.data[off * 8 ..], n) },
                .float => .{ .f64 = try copyAs(f64, arena, cur.data[off * 8 ..], n) },
                .date_day => .{ .i32 = try copyAs(i32, arena, cur.data[off * 4 ..], n) },
                .utf8, .binary => blk: {
                    const offs = try copyAs(i32, arena, cur.offs32[off * 4 ..], n + 1);
                    const base = offs[0];
                    for (offs) |*o| o.* -= base;
                    const lo: usize = @intCast(base);
                    break :blk .{ .bytes = .{ .offsets = offs, .values = try arena.dupe(u8, cur.data[lo..][0..@intCast(offs[n])]) } };
                },
                .utf8_view, .binary_view, .large_utf8, .large_binary => blk: {
                    var total: usize = 0;
                    for (off..off + n) |i| total += (try cur.slice(i)).len;
                    if (total > std.math.maxInt(i32)) return Error.UnsupportedArrow;
                    const vals = try arena.alloc(u8, total);
                    const offs = try arena.alloc(i32, n + 1);
                    var at: usize = 0;
                    offs[0] = 0;
                    for (off..off + n, 1..) |i, k| {
                        const v = try cur.slice(i);
                        @memcpy(vals[at..][0..v.len], v);
                        at += v.len;
                        offs[k] = @intCast(at);
                    }
                    break :blk .{ .bytes = .{ .offsets = offs, .values = vals } };
                },
                else => unreachable,
            };
            return .{ .ty = ty, .len = n, .validity = valid, .data = data };
        }
        if (cur.dict) |d| {
            if (d.len > 0) return dictColumn(arena, cur, d, ty, off, n);
        } else if (try widened(arena, cur, off, n)) |data| return .{ .ty = ty, .len = n, .validity = try windowValidity(arena, cur, off, n), .data = data };
        var b = try column.Builder.initCapacity(arena, ty, n);
        for (off..off + n) |i| try b.append(try cur.value(arena, i));
        return b.finish();
    }

    fn cursor(self: *Reader, arena: std.mem.Allocator, f: Field, a: Arr, c: ?Codec) Error!*Cursor {
        const cur = try arena.create(Cursor);
        cur.* = .{ .f = f, .a = a, .reader = self };
        if (a.bufs.len > 0) cur.bits = try bytesOf(arena, a.bufs[0], c);
        if (f.kind != .null_ and a.null_count > 0 and cur.bits.len < (a.len + 7) / 8) return Error.CorruptArrow;
        if (f.dict) |d| {
            cur.data = try bytesOf(arena, a.bufs[1], c);
            if (cur.data.len < a.len * (d.index_bits / 8)) return Error.CorruptArrow;
            cur.dict = self.dicts.getPtr(d.id) orelse return Error.CorruptArrow;
            return cur;
        }
        switch (f.kind) {
            .null_ => {},
            .union_ => return Error.UnsupportedArrow,
            .int, .float, .bool_, .decimal, .date_day, .date_ms, .time, .timestamp, .duration, .fixed_binary => {
                cur.data = try bytesOf(arena, a.bufs[1], c);
                const need: usize = switch (f.kind) {
                    .bool_ => (a.len + 7) / 8,
                    .decimal => a.len * 16,
                    .fixed_binary => a.len * f.fixed_size,
                    .date_day => a.len * 4,
                    .date_ms, .timestamp, .duration => a.len * 8,
                    else => a.len * (f.bit_width / 8),
                };
                if (cur.data.len < need) return Error.CorruptArrow;
            },
            .utf8, .binary, .list, .map => {
                const offs = try bytesOf(arena, a.bufs[1], c);
                if (a.len > 0 and offs.len < (a.len + 1) * 4) return Error.CorruptArrow;
                cur.offs32 = offs;
                if (f.kind == .utf8 or f.kind == .binary) cur.data = try bytesOf(arena, a.bufs[2], c);
                const limit = if (f.kind == .utf8 or f.kind == .binary) cur.data.len else a.children[0].len;
                for (0..if (a.len > 0) a.len + 1 else 0) |i| {
                    const o = std.mem.readInt(i32, offs[i * 4 ..][0..4], .little);
                    if (o < 0 or o > limit or (i > 0 and o < std.mem.readInt(i32, offs[(i - 1) * 4 ..][0..4], .little))) return Error.CorruptArrow;
                }
            },
            .large_utf8, .large_binary, .large_list => {
                const offs = try bytesOf(arena, a.bufs[1], c);
                if (a.len > 0 and offs.len < (a.len + 1) * 8) return Error.CorruptArrow;
                cur.offs64 = offs;
                if (f.kind != .large_list) cur.data = try bytesOf(arena, a.bufs[2], c);
                const limit = if (f.kind != .large_list) cur.data.len else a.children[0].len;
                for (0..if (a.len > 0) a.len + 1 else 0) |i| {
                    const o = std.mem.readInt(i64, offs[i * 8 ..][0..8], .little);
                    if (o < 0 or o > limit or (i > 0 and o < std.mem.readInt(i64, offs[(i - 1) * 8 ..][0..8], .little))) return Error.CorruptArrow;
                }
            },
            .utf8_view, .binary_view => {
                cur.data = try bytesOf(arena, a.bufs[1], c);
                if (cur.data.len < a.len * 16) return Error.CorruptArrow;
                const vs = try arena.alloc([]const u8, a.variadic.len);
                for (vs, a.variadic) |*v, vb| v.* = try bytesOf(arena, vb, c);
                cur.views = vs;
            },
            .fixed_list => {
                if (a.children[0].len < a.len * f.fixed_size) return Error.CorruptArrow;
            },
            .struct_ => {},
        }
        if (a.children.len > 0) {
            cur.kids = try arena.alloc(*Cursor, a.children.len);
            for (cur.kids, a.children, f.children) |*k, ca, cf| k.* = try self.cursor(arena, cf, ca, c);
            if (f.kind == .struct_) for (a.children) |ca| if (ca.len < a.len) return Error.CorruptArrow;
        }
        return cur;
    }
};

const Cursor = struct {
    f: Field,
    a: Arr,
    reader: *Reader,
    bits: []const u8 = &.{},
    data: []const u8 = &.{},
    offs32: []const u8 = &.{},
    offs64: []const u8 = &.{},
    views: []const []const u8 = &.{},
    kids: []*Cursor = &.{},
    dict: ?*const column.Column = null,

    fn isNull(self: *const Cursor, i: usize) bool {
        if (self.f.kind == .null_) return true;
        if (self.a.null_count == 0 or self.bits.len == 0) return false;
        return (self.bits[i >> 3] >> @intCast(i & 7)) & 1 == 0;
    }

    fn intAt(data: []const u8, i: usize, bits: u16, signed: bool) Error!i64 {
        return switch (bits) {
            8 => if (signed) @as(i8, @bitCast(data[i])) else data[i],
            16 => if (signed) std.mem.readInt(i16, data[i * 2 ..][0..2], .little) else std.mem.readInt(u16, data[i * 2 ..][0..2], .little),
            32 => if (signed) std.mem.readInt(i32, data[i * 4 ..][0..4], .little) else std.mem.readInt(u32, data[i * 4 ..][0..4], .little),
            64 => if (signed) std.mem.readInt(i64, data[i * 8 ..][0..8], .little) else blk: {
                const u = std.mem.readInt(u64, data[i * 8 ..][0..8], .little);
                break :blk std.math.cast(i64, u) orelse return Error.ArrowIntOverflow;
            },
            else => Error.CorruptArrow,
        };
    }

    fn span(self: *const Cursor, i: usize) Error!struct { lo: usize, hi: usize } {
        if (self.offs64.len > 0) {
            const lo = std.mem.readInt(i64, self.offs64[i * 8 ..][0..8], .little);
            const hi = std.mem.readInt(i64, self.offs64[(i + 1) * 8 ..][0..8], .little);
            return .{ .lo = @intCast(lo), .hi = @intCast(hi) };
        }
        const lo = std.mem.readInt(i32, self.offs32[i * 4 ..][0..4], .little);
        const hi = std.mem.readInt(i32, self.offs32[(i + 1) * 4 ..][0..4], .little);
        return .{ .lo = @intCast(lo), .hi = @intCast(hi) };
    }

    /// A null row's bytes are whatever the writer left (a view may hold garbage), so they read as empty.
    fn slice(self: *const Cursor, i: usize) Error![]const u8 {
        if (self.views.len > 0 or self.f.kind == .utf8_view or self.f.kind == .binary_view) {
            if (self.isNull(i)) return &.{};
            return self.viewAt(i);
        }
        const sp = try self.span(i);
        return self.data[sp.lo..sp.hi];
    }

    fn viewAt(self: *const Cursor, i: usize) Error![]const u8 {
        const v = self.data[i * 16 ..][0..16];
        const n = std.mem.readInt(i32, v[0..4], .little);
        if (n < 0) return Error.CorruptArrow;
        const len: usize = @intCast(n);
        if (len <= 12) return v[4..][0..len];
        const bi = std.mem.readInt(i32, v[8..12], .little);
        const off = std.mem.readInt(i32, v[12..16], .little);
        if (bi < 0 or off < 0 or @as(usize, @intCast(bi)) >= self.views.len) return Error.CorruptArrow;
        const b = self.views[@intCast(bi)];
        if (@as(usize, @intCast(off)) > b.len or len > b.len - @as(usize, @intCast(off))) return Error.CorruptArrow;
        return b[@intCast(off)..][0..len];
    }

    fn value(self: *const Cursor, arena: std.mem.Allocator, i: usize) anyerror!Value {
        if (self.isNull(i)) return .null;
        const f = self.f;
        if (self.dict) |d| {
            const ix = try intAt(self.data, i, f.dict.?.index_bits, f.dict.?.index_signed);
            if (ix < 0 or ix >= d.len) return Error.CorruptArrow;
            return d.getValue(@intCast(ix));
        }
        return switch (f.kind) {
            .null_ => .null,
            .union_ => Error.UnsupportedArrow,
            .int => if (f.bit_width == 64 and !f.signed)
                .{ .decimal = .{ .unscaled = std.mem.readInt(u64, self.data[i * 8 ..][0..8], .little), .scale = 0 } }
            else
                .{ .int = try intAt(self.data, i, f.bit_width, f.signed) },
            .duration => .{ .int = try ticksOf(f.unit, std.mem.readInt(i64, self.data[i * 8 ..][0..8], .little)) },
            .float => .{ .float = if (f.bit_width == 32)
                @as(f32, @bitCast(std.mem.readInt(u32, self.data[i * 4 ..][0..4], .little)))
            else
                @as(f64, @bitCast(std.mem.readInt(u64, self.data[i * 8 ..][0..8], .little))) },
            .bool_ => .{ .bool = (self.data[i >> 3] >> @intCast(i & 7)) & 1 != 0 },
            .decimal => .{ .decimal = .{ .unscaled = std.mem.readInt(i128, self.data[i * 16 ..][0..16], .little), .scale = f.scale } },
            .date_day => .{ .date = std.mem.readInt(i32, self.data[i * 4 ..][0..4], .little) },
            .date_ms => .{ .date = try (DayOfMs{}).of(std.mem.readInt(i64, self.data[i * 8 ..][0..8], .little)) },
            .time => .{ .time = try ticksOf(f.unit, if (f.bit_width == 32)
                std.mem.readInt(i32, self.data[i * 4 ..][0..4], .little)
            else
                std.mem.readInt(i64, self.data[i * 8 ..][0..8], .little)) },
            .timestamp => .{ .timestamp = try ticksOf(f.unit, std.mem.readInt(i64, self.data[i * 8 ..][0..8], .little)) },
            .utf8, .large_utf8 => blk: {
                const s = try self.span(i);
                break :blk .{ .string = self.data[s.lo..s.hi] };
            },
            .binary, .large_binary => blk: {
                const s = try self.span(i);
                break :blk .{ .bytes = self.data[s.lo..s.hi] };
            },
            .utf8_view => .{ .string = try self.viewAt(i) },
            .binary_view => .{ .bytes = try self.viewAt(i) },
            .fixed_binary => .{ .bytes = self.data[i * f.fixed_size ..][0..f.fixed_size] },
            .list, .large_list, .fixed_list, .struct_, .map => blk: {
                var aw = std.Io.Writer.Allocating.init(arena);
                try self.json(arena, i, &aw.writer);
                break :blk .{ .string = aw.written() };
            },
        };
    }

    /// Row `i` as JSON. Numbers and booleans are bare, text and temporal values quoted
    /// as their SQL text, decimals as exact digits, a map as an object keyed by key text.
    fn json(self: *const Cursor, arena: std.mem.Allocator, i: usize, w: *std.Io.Writer) anyerror!void {
        if (self.isNull(i)) return w.writeAll("null");
        switch (self.f.kind) {
            .list, .large_list => {
                const s = try self.span(i);
                try w.writeByte('[');
                for (s.lo..s.hi, 0..) |k, n| {
                    if (n > 0) try w.writeByte(',');
                    try self.kids[0].json(arena, k, w);
                }
                try w.writeByte(']');
            },
            .fixed_list => {
                const n = self.f.fixed_size;
                try w.writeByte('[');
                for (0..n) |k| {
                    if (k > 0) try w.writeByte(',');
                    try self.kids[0].json(arena, i * n + k, w);
                }
                try w.writeByte(']');
            },
            .struct_ => {
                try w.writeByte('{');
                for (self.kids, self.f.children, 0..) |k, cf, n| {
                    if (n > 0) try w.writeByte(',');
                    try jsontext.key(w, cf.name);
                    try k.json(arena, i, w);
                }
                try w.writeByte('}');
            },
            .map => {
                const s = try self.span(i);
                const entries = self.kids[0];
                if (entries.kids.len != 2) return Error.CorruptArrow;
                try w.writeByte('{');
                for (s.lo..s.hi, 0..) |k, n| {
                    if (n > 0) try w.writeByte(',');
                    const key = try entries.kids[0].value(arena, k);
                    try jsontext.key(w, try jsontext.keyText(arena, key));
                    try entries.kids[1].json(arena, k, w);
                }
                try w.writeByte('}');
            },
            else => try jsontext.scalar(w, try self.value(arena, i), jsontext.nested),
        }
    }
};

/// The basalt type an Arrow field reads as: its own for a scalar, a list of its
/// item for any of the list layouts, a struct of its fields, a map of its entries'
/// key (never null) and value.
fn fieldType(arena: std.mem.Allocator, f: Field) Error!types.Type {
    switch (f.kind) {
        .list, .large_list, .fixed_list => {
            if (f.children.len != 1) return Error.CorruptArrow;
            const e = try arena.create(types.Type);
            e.* = try fieldType(arena, f.children[0]);
            return .{ .kind = .array, .nullable = true, .elem = e };
        },
        .struct_ => {
            const fs = try arena.alloc(types.Type.Field, f.children.len);
            for (fs, f.children) |*o, c| o.* = .{ .name = c.name, .ty = try fieldType(arena, c) };
            return .{ .kind = .@"struct", .nullable = true, .fields = fs };
        },
        .map => {
            if (f.children.len != 1 or f.children[0].children.len != 2) return Error.CorruptArrow;
            const kv = f.children[0].children;
            const pair = try arena.dupe(types.Type.Field, &.{
                .{ .name = "key", .ty = (try fieldType(arena, kv[0])).withNull(false) },
                .{ .name = "value", .ty = try fieldType(arena, kv[1]) },
            });
            return .{ .kind = .map, .nullable = true, .fields = pair };
        },
        else => return f.basaltType(),
    }
}

/// Rows `off .. off + n` of a list, struct or map cursor as basalt's nested
/// storage, the children converted as columns of their own. Arrow lets a null
/// struct's children and a null list's slot hold values; basalt holds a null
/// parent's children null and its list empty, so a struct's children are nulled
/// under its nulls and a list keeps only its present rows' entries.
fn nestedColumn(arena: std.mem.Allocator, cur: *const Cursor, off: usize, n: usize) anyerror!column.Column {
    const ty = (try fieldType(arena, cur.f)).asNullable();
    const valid = try windowValidity(arena, cur, off, n);
    const node = try arena.create(column.Nested);
    node.* = .{ .ty = ty, .body = undefined };
    if (cur.f.kind == .struct_) {
        const kids = try arena.alloc(column.Column, cur.kids.len);
        for (kids, cur.kids) |*k, kc| k.* = try nulledUnder(arena, try Reader.toColumn(arena, kc, off, n), valid);
        node.body = .{ .fields = kids };
        return column.Column.derived(ty, n, valid, .{ .nested = node });
    }
    const offsets = try arena.alloc(i32, n + 1);
    offsets[0] = 0;
    var idx = std.array_list.Managed(usize).init(arena);
    var lo_all: usize = std.math.maxInt(usize);
    var hi_all: usize = 0;
    for (0..n) |i| {
        if (valid.get(i)) {
            const sp: struct { lo: usize, hi: usize } = if (cur.f.kind == .fixed_list) .{ .lo = (off + i) * cur.f.fixed_size, .hi = (off + i + 1) * cur.f.fixed_size } else blk: {
                const x = try cur.span(off + i);
                break :blk .{ .lo = x.lo, .hi = x.hi };
            };
            for (sp.lo..sp.hi) |x| try idx.append(x);
            if (sp.hi > sp.lo) {
                lo_all = @min(lo_all, sp.lo);
                hi_all = @max(hi_all, sp.hi);
            }
        }
        offsets[i + 1] = @intCast(try column.checkSpan(idx.items.len));
    }
    if (idx.items.len == 0) lo_all = 0;
    const rel = try arena.alloc(usize, idx.items.len);
    for (rel, idx.items) |*r, x| r.* = x - lo_all;
    const whole = rel.len == hi_all -| lo_all;
    const child: column.Column = if (cur.f.kind == .map) blk: {
        const entries = cur.kids[0];
        if (entries.kids.len != 2) return Error.CorruptArrow;
        const kv = try arena.alloc(column.Column, 2);
        for (kv, entries.kids) |*o, kc| {
            const c = try Reader.toColumn(arena, kc, lo_all, hi_all -| lo_all);
            o.* = if (whole) c else try column.permute(arena, c, rel);
        }
        const et = column.entryType(ty);
        const en = try arena.create(column.Nested);
        en.* = .{ .ty = et, .body = .{ .fields = kv } };
        break :blk column.Column.derived(et, rel.len, try column.Bitmap.initFull(arena, rel.len), .{ .nested = en });
    } else blk: {
        const c = try Reader.toColumn(arena, cur.kids[0], lo_all, hi_all -| lo_all);
        break :blk if (whole) c else try column.permute(arena, c, rel);
    };
    node.body = .{ .list = .{ .offsets = offsets, .child = child } };
    return column.Column.derived(ty, n, valid, .{ .nested = node });
}

/// `c` with its rows null wherever `valid` is not: a scalar's validity narrowed,
/// a nested column's rows copied anew so their own children are null too.
fn nulledUnder(arena: std.mem.Allocator, c: column.Column, valid: column.Bitmap) !column.Column {
    if (valid.allSet(c.len)) return c;
    if (c.data == .nested) {
        var b = try column.Builder.initCapacity(arena, c.ty.asNullable(), c.len);
        for (0..c.len) |r| try b.append(if (valid.get(r)) c.getValue(r) else .null);
        return b.finish();
    }
    var out = c;
    var bm = try column.Bitmap.initFull(arena, c.len);
    for (0..c.len) |r| if (!valid.get(r) or !c.validity.get(r)) bm.setValid(r, false);
    out.validity = bm;
    return out;
}

fn copyAs(comptime T: type, arena: std.mem.Allocator, src: []const u8, n: usize) Error![]T {
    if (src.len < n * @sizeOf(T)) return Error.CorruptArrow;
    const out = try arena.alloc(T, n);
    @memcpy(std.mem.sliceAsBytes(out), src[0 .. n * @sizeOf(T)]);
    return out;
}

/// The validity of rows `off .. off + n`: copied as bytes when `off` is a multiple
/// of eight (a window of a batch), else bit by bit (a nested child's rows).
fn windowValidity(arena: std.mem.Allocator, cur: *const Cursor, off: usize, n: usize) Error!column.Bitmap {
    if (cur.a.null_count == 0 or cur.bits.len == 0) return column.Bitmap.initFull(arena, n);
    if (off % 8 == 0) return .{ .bits = try arena.dupe(u8, cur.bits[off / 8 ..][0 .. (n + 7) / 8]), .len = n };
    var bm = try column.Bitmap.initFull(arena, n);
    for (0..n) |i| if (cur.isNull(off + i)) bm.setValid(i, false);
    return bm;
}

/// The fixed-width kinds whose engine storage is not Arrow's own, converted in one
/// typed pass per window; null for a kind with no such pass.
fn widened(arena: std.mem.Allocator, cur: *const Cursor, off: usize, n: usize) Error!?column.Column.Data {
    const f = cur.f;
    return switch (f.kind) {
        .int => switch (f.bit_width) {
            inline 8, 16, 32, 64 => |w| if (f.signed)
                .{ .i64 = try widen(std.meta.Int(.signed, w), i64, arena, cur, off, n, ToInt(i64){}) }
            else if (w == 64)
                column.decimalData(try widen(u64, column.Elem(.dec), arena, cur, off, n, ToDec{ .scale = 0 }))
            else
                .{ .i64 = try widen(std.meta.Int(.unsigned, w), i64, arena, cur, off, n, ToInt(i64){}) },
            else => return Error.CorruptArrow,
        },
        .float => if (f.bit_width == 32) .{ .f64 = try widen(f32, f64, arena, cur, off, n, ToFloat{}) } else null,
        .bool_ => .{ .b = try unpackBools(arena, cur, off, n) },
        .decimal => column.decimalData(try widen(i128, column.Elem(.dec), arena, cur, off, n, ToDec{ .scale = f.scale })),
        .date_ms => .{ .i32 = try widen(i64, i32, arena, cur, off, n, DayOfMs{}) },
        .timestamp, .duration, .time => switch (f.unit) {
            inline else => |u| .{ .i64 = if (f.kind == .time and f.bit_width == 32)
                try widen(i32, i64, arena, cur, off, n, Micros(u){})
            else
                try widen(i64, i64, arena, cur, off, n, Micros(u){}) },
        },
        else => null,
    };
}

/// Rows `off .. off + n` of a little-endian buffer of `Src`, each through `conv.of`;
/// a null row is `conv.zero()`, so what a writer left under it can never fail.
fn widen(comptime Src: type, comptime Dst: type, arena: std.mem.Allocator, cur: *const Cursor, off: usize, n: usize, conv: anytype) Error![]Dst {
    const w = @sizeOf(Src);
    if (cur.data.len < (off + n) * w) return Error.CorruptArrow;
    const src = cur.data[off * w ..][0 .. n * w];
    const out = try arena.alloc(Dst, n);
    if (cur.a.null_count == 0 or cur.bits.len == 0) {
        for (out, 0..) |*o, k| o.* = try conv.of(load(Src, src, k));
    } else {
        for (out, 0..) |*o, k| o.* = if (cur.isNull(off + k)) conv.zero() else try conv.of(load(Src, src, k));
    }
    return out;
}

fn load(comptime T: type, bytes: []const u8, k: usize) T {
    const U = std.meta.Int(.unsigned, @bitSizeOf(T));
    return @bitCast(std.mem.readInt(U, bytes[k * @sizeOf(T) ..][0..@sizeOf(T)], .little));
}

fn ToInt(comptime Dst: type) type {
    return struct {
        fn of(_: @This(), x: anytype) Error!Dst {
            return std.math.cast(Dst, x) orelse Error.ArrowIntOverflow;
        }
        fn zero(_: @This()) Dst {
            return 0;
        }
    };
}

const ToFloat = struct {
    fn of(_: ToFloat, x: f32) Error!f64 {
        return x;
    }
    fn zero(_: ToFloat) f64 {
        return 0;
    }
};

const ToDec = struct {
    scale: u8,
    fn of(c: ToDec, x: i128) Error!column.Elem(.dec) {
        return .{ .unscaled = x, .scale = c.scale };
    }
    fn zero(c: ToDec) column.Elem(.dec) {
        return .{ .unscaled = 0, .scale = c.scale };
    }
};

const DayOfMs = struct {
    const ms_per_day = civil.us_per_day / 1000;
    fn of(_: DayOfMs, x: i64) Error!i32 {
        return std.math.cast(i32, @divFloor(x, ms_per_day)) orelse Error.CorruptArrow;
    }
    fn zero(_: DayOfMs) i32 {
        return 0;
    }
};

/// Ticks of `u` as micros; a count past i64 micros is a corrupt file, never clamped.
fn ticksOf(u: Unit, x: i64) Error!i64 {
    return u.toMicros(x) catch Error.CorruptArrow;
}

fn Micros(comptime u: Unit) type {
    return struct {
        fn of(_: @This(), x: anytype) Error!i64 {
            return ticksOf(u, x);
        }
        fn zero(_: @This()) i64 {
            return 0;
        }
    };
}

/// A bit-packed boolean buffer as one `bool` per row, false under a null.
fn unpackBools(arena: std.mem.Allocator, cur: *const Cursor, off: usize, n: usize) Error![]bool {
    if (cur.data.len < (off + n + 7) / 8) return Error.CorruptArrow;
    const out = try arena.alloc(bool, n);
    for (out, off..) |*o, i| o.* = (cur.data[i >> 3] >> @intCast(i & 7)) & 1 != 0 and !cur.isNull(i);
    return out;
}

/// A dictionary-encoded window as its values, gathered from the dictionary by index;
/// a null index row is null whatever the dictionary holds at index 0. The dictionary
/// must be of the field's type and storage, since the window keeps its data as it is.
fn dictColumn(arena: std.mem.Allocator, cur: *const Cursor, d: *const column.Column, ty: types.Type, off: usize, n: usize) !column.Column {
    const db = cur.f.dict.?;
    const tag = std.meta.activeTag(d.data);
    if (!d.ty.eql(ty) or (tag != column.storageOf(ty.kind) and !(tag == .d64 and ty.kind == .decimal))) return Error.CorruptArrow;
    const ix = Index{ .len = d.len };
    const idx = switch (db.index_bits) {
        inline 8, 16, 32, 64 => |w| if (db.index_signed)
            try widen(std.meta.Int(.signed, w), usize, arena, cur, off, n, ix)
        else
            try widen(std.meta.Int(.unsigned, w), usize, arena, cur, off, n, ix),
        else => return Error.CorruptArrow,
    };
    var col = try column.permute(arena, d.*, idx);
    col.ty = ty;
    if (cur.a.null_count > 0 and cur.bits.len > 0) {
        for (col.validity.bits, cur.bits[off / 8 ..][0..col.validity.bits.len]) |*o, v| o.* &= v;
    }
    return col;
}

const Index = struct {
    len: usize,
    fn of(c: Index, x: anytype) Error!usize {
        const i = std.math.cast(usize, x) orelse return Error.CorruptArrow;
        return if (i < c.len) i else Error.CorruptArrow;
    }
    fn zero(_: Index) usize {
        return 0;
    }
};

const source_vtable = driver.sourceVTable(Reader);

fn dump(a: std.mem.Allocator, bytes: []const u8, want: ?[]const []const u8) ![]const u8 {
    const r = try Reader.openBytes(a, bytes, want);
    defer r.close();
    var out = std.Io.Writer.Allocating.init(a);
    while (try r.next(a)) |b| {
        for (0..b.len) |i| {
            for (b.columns, r.schema.fields, 0..) |c, f, k| {
                if (k > 0) try out.writer.writeByte(' ');
                const v = c.getValue(i);
                try out.writer.print("{s}={s}", .{ f.name, if (v == .null) "null" else try eval.valueToString(a, v) });
            }
            try out.writer.writeByte('\n');
        }
    }
    return out.written();
}

const polars_want =
    \\i=1 s=a f=1.5 b=true d=2026-01-01 ts=2026-01-01 12:00:00 cat=x dec=1.50 lst=[1]
    \\i=2 s=null f=null b=false d=null ts=null cat=y dec=-2.25 lst=[2,3]
    \\i=null s=a string longer than twelve bytes f=-3 b=null d=1969-12-31 ts=1969-12-31 23:59:59.500000 cat=x dec=null lst=null
    \\
;

test "polars files read the same whether strings are views or large strings" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings(polars_want, try dump(a, @embedFile("../testdata/polars.arrow"), null));
    try std.testing.expectEqualStrings(polars_want, try dump(a, @embedFile("../testdata/polars_compat.arrow"), null));
}

const pyarrow_want =
    \\i8=-1 u64=0 f32=1.5 d64=2026-01-01 t32s=01:02:03 t64ns=01:02:03 ts_ns_utc=2026-01-01 12:00:00.123456 ts_ms=2026-01-01 12:00:00.123000 dec=12.345 ls=alpha fsb=abcd st={"a":1,"b":"x"} mp={"k":1} ll=[1.5,null] fl=[1,2] nul=null dict=p
    \\i8=null u64=null f32=null d64=null t32s=null t64ns=null ts_ns_utc=null ts_ms=null dec=null ls=null fsb=null st=null mp=null ll=null fl=null nul=null dict=q
    \\i8=127 u64=9223372036854775807 f32=-0.25 d64=1969-12-31 t32s=00:00:00 t64ns=00:00:00 ts_ns_utc=1969-12-31 23:59:59.999999 ts_ms=1970-01-01 00:00:00 dec=-0.001 ls=gamma fsb=wxyz st={"a":null,"b":"z"} mp={} ll=[] fl=[5,6] nul=null dict=null
    \\
;
const pyarrow_cols = [_][]const u8{ "i8", "u64", "f32", "d64", "t32s", "t64ns", "ts_ns_utc", "ts_ms", "dec", "ls", "fsb", "st", "mp", "ll", "fl", "nul", "dict" };

test "pyarrow files: LZ4 and ZSTD bodies, a chunked stream, every unit and nested type" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings(pyarrow_want, try dump(a, @embedFile("../testdata/pyarrow_lz4.feather"), &pyarrow_cols));
    try std.testing.expectEqualStrings(pyarrow_want, try dump(a, @embedFile("../testdata/pyarrow_zstd.feather"), &pyarrow_cols));
    try std.testing.expectEqualStrings(pyarrow_want, try dump(a, @embedFile("../testdata/pyarrow_stream.arrows"), &pyarrow_cols));
}

test "a batch past one window converts bools and decimals per window, nulls kept" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const fields = [_]types.Schema.Field{
        .{ .name = "b", .ty = types.Type.init(.bool).asNullable() },
        .{ .name = "d", .ty = types.Type.decimal(10, 2).asNullable() },
    };
    const schema = types.Schema{ .fields = &fields };
    const n = Reader.window_rows + 1003;
    var bb = try column.Builder.initCapacity(a, fields[0].ty, n);
    var db = try column.Builder.initCapacity(a, fields[1].ty, n);
    for (0..n) |i| {
        const x: i64 = @intCast(i);
        try bb.append(if (i % 7 == 3) .null else .{ .bool = i % 3 == 0 });
        try db.append(if (i % 11 == 5) .null else .{ .decimal = .{ .unscaled = x * 7 - 5000, .scale = 2 } });
    }
    var cols = [_]column.Column{ try bb.finish(), try db.finish() };
    var out = std.Io.Writer.Allocating.init(a);
    var sw = try @import("write.zig").StreamWriter.init(a, &out.writer, schema, &.{});
    try sw.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = n });
    try sw.finish();

    const r = try Reader.openBytes(a, out.written(), null);
    defer r.close();
    var at: usize = 0;
    while (try r.next(a)) |b| {
        for (0..b.len) |i| for (b.columns, cols) |got, want| {
            try std.testing.expectEqualDeep(want.getValue(at + i), got.getValue(i));
        };
        at += b.len;
    }
    try std.testing.expectEqual(n, at);
}

test "a projection reads only the columns asked for, in the file's order" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const got = try dump(a, @embedFile("../testdata/polars.arrow"), &.{ "dec", "i", "nosuch" });
    try std.testing.expectEqualStrings("i=1 dec=1.50\ni=2 dec=-2.25\ni=null dec=null\n", got);
}

test "a UInt64 reads as DECIMAL(20,0), every value exact past 2^63-1, on the window and row paths" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const fields = [_]types.Schema.Field{.{ .name = "u", .ty = types.Type.init(.int).asNullable() }};
    const schema = types.Schema{ .fields = &fields };
    var b = column.Builder.init(a, fields[0].ty);
    for ([_]Value{ .{ .int = -1 }, .{ .int = 5 }, .null, .{ .int = std.math.minInt(i64) } }) |v| try b.append(v);
    var cols = [_]column.Column{try b.finish()};
    var out = std.Io.Writer.Allocating.init(a);
    var sw = try @import("write.zig").StreamWriter.init(a, &out.writer, schema, &.{});
    try sw.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 4 });
    try sw.finish();
    const bytes = try a.dupe(u8, out.written());
    const signed_int64 = "\x01\x40\x00\x00\x00";
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, bytes, signed_int64));
    bytes[std.mem.indexOf(u8, bytes, signed_int64).?] = 0;

    const r = try Reader.openBytes(a, bytes, null);
    defer r.close();
    try std.testing.expectEqual(types.TypeKind.decimal, r.schema.fields[0].ty.kind);
    try std.testing.expectEqual(@as(u8, 20), r.schema.fields[0].ty.precision);
    try std.testing.expectEqual(@as(u8, 0), r.schema.fields[0].ty.scale);
    const got = (try r.next(a)).?;
    const want = [_]?i128{ 18446744073709551615, 5, null, 9223372036854775808 };
    for (want, 0..) |w, i| {
        const v = got.columns[0].getValue(i);
        if (w) |x| try std.testing.expectEqual(Value{ .decimal = .{ .unscaled = x, .scale = 0 } }, v) else try std.testing.expect(v.isNull());
    }

    var raw: [8]u8 = undefined;
    std.mem.writeInt(u64, &raw, std.math.maxInt(u64), .little);
    const cur = Cursor{ .f = .{ .name = "u", .kind = .int, .bit_width = 64, .signed = false }, .a = .{ .len = 1, .null_count = 0, .bufs = &.{} }, .reader = undefined, .data = &raw };
    try std.testing.expectEqual(Value{ .decimal = .{ .unscaled = 18446744073709551615, .scale = 0 } }, try cur.value(a, 0));
}

test "types map onto the engine's, every column nullable" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const r = try Reader.openBytes(ar.allocator(), @embedFile("../testdata/pyarrow_lz4.feather"), null);
    defer r.close();
    const Want = struct { name: []const u8, kind: types.TypeKind };
    const want = [_]Want{
        .{ .name = "i8", .kind = .int },       .{ .name = "u64", .kind = .decimal },
        .{ .name = "f32", .kind = .float },    .{ .name = "d64", .kind = .date },
        .{ .name = "t32s", .kind = .time },    .{ .name = "ts_ns_utc", .kind = .timestamp },
        .{ .name = "dec", .kind = .decimal },  .{ .name = "ls", .kind = .string },
        .{ .name = "bin", .kind = .bytes },    .{ .name = "fsb", .kind = .bytes },
        .{ .name = "st", .kind = .@"struct" }, .{ .name = "nul", .kind = .string },
        .{ .name = "dict", .kind = .string },
    };
    for (want) |w| {
        const f = r.schema.fields[r.schema.indexOf(w.name).?];
        try std.testing.expectEqual(w.kind, f.ty.kind);
        try std.testing.expect(f.ty.nullable);
    }
    const dec = r.schema.fields[r.schema.indexOf("dec").?].ty;
    try std.testing.expectEqual(@as(u8, 12), dec.precision);
    try std.testing.expectEqual(@as(u8, 3), dec.scale);
}

test "not arrow, and every truncation of an IPC file, is an error; a truncated stream never crashes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectError(Error.NotArrow, Reader.openBytes(a, "PAR1 and then some", null));
    inline for (.{ "../testdata/polars.arrow", "../testdata/pyarrow_lz4.feather" }) |name| {
        const full = @embedFile(name);
        var n: usize = 8;
        while (n < full.len) : (n += 7) {
            if (dump(a, full[0..n], null)) |_| {
                std.debug.print("{s}: a truncation to {d} of {d} bytes read without error\n", .{ name, n, full.len });
                return error.TestUnexpectedResult;
            } else |_| {}
        }
    }
    const stream = @embedFile("../testdata/pyarrow_stream.arrows");
    var n: usize = 8;
    while (n < stream.len) : (n += 7) {
        _ = dump(a, stream[0..n], null) catch continue;
    }
}

test "a refusal names the column: a union, a delta dictionary" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectError(Error.UnsupportedArrow, Reader.openBytes(a, @embedFile("../testdata/union.arrow"), null));
    try std.testing.expectEqualStrings("column `u`: the Arrow Union type is not supported", eval.takeFailure(Error.UnsupportedArrow).?);
    try std.testing.expectEqualStrings("x=1\nx=2\n", try dump(a, @embedFile("../testdata/union.arrow"), &.{"x"}));
    try std.testing.expectEqualStrings("x=1\nx=2\n", try dump(a, @embedFile("../testdata/union.arrow"), &.{"nope"}));
    for ([_][]const u8{ @embedFile("../testdata/union_mixed_v5.arrow"), @embedFile("../testdata/union_mixed_v4.arrows") }) |bytes| {
        try std.testing.expectEqualStrings("a=1 b=w c=10.5\na=2 b=null c=11.5\na=null b=y c=12.5\na=4 b=z c=null\n", try dump(a, bytes, &.{ "a", "b", "c" }));
        try std.testing.expectError(Error.UnsupportedArrow, dump(a, bytes, &.{"st"}));
        try std.testing.expectEqualStrings("column `st`: its field `u` is an Arrow Union, which is not supported", eval.takeFailure(Error.UnsupportedArrow).?);
        try std.testing.expectError(Error.UnsupportedArrow, dump(a, bytes, &.{ "a", "s" }));
        try std.testing.expectEqualStrings("column `s`: the Arrow Union type is not supported", eval.takeFailure(Error.UnsupportedArrow).?);
    }
    try std.testing.expectError(Error.UnsupportedArrow, dump(a, @embedFile("../testdata/dict_delta.arrows"), null));
    try std.testing.expectEqualStrings("column `d`: delta dictionary batches (a dictionary extended mid-stream) are not supported", eval.takeFailure(Error.UnsupportedArrow).?);
}

test "fuzz: arbitrary bytes behind a valid magic never crash the reader" {
    try std.testing.fuzz({}, struct {
        fn f(_: void, input: []const u8) anyerror!void {
            var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer ar.deinit();
            var buf: [4096]u8 = undefined;
            const n = @min(input.len, buf.len - 8);
            @memcpy(buf[0..8], "\xff\xff\xff\xff\x00\x00\x00\x00"[0..8]);
            std.mem.writeInt(u32, buf[4..8], @intCast(@min(n, 4000)), .little);
            @memcpy(buf[8..][0..n], input[0..n]);
            _ = dump(ar.allocator(), buf[0 .. 8 + n], null) catch return;
        }
    }.f, .{});
}

test "a tick count past i64 micros is a corrupt file on the row and window paths, never a clamp; a null slot's bytes never fail (D2)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const max = std.math.maxInt(i64);
    const min = std.math.minInt(i64);
    inline for (.{ .{ Unit.s, 1_000_000 }, .{ Unit.ms, 1000 } }) |c| {
        inline for (.{ .timestamp, .duration, .time }) |kind| {
            const good = [_]i64{ 0, -1, @divTrunc(max, c[1]), @divTrunc(min, c[1]) };
            var cur = Cursor{ .f = .{ .name = "t", .kind = kind, .unit = c[0], .bit_width = 64 }, .a = .{ .len = good.len, .null_count = 0, .bufs = &.{} }, .reader = undefined, .data = std.mem.sliceAsBytes(&good) };
            const got = (try widened(a, &cur, 0, good.len)).?.i64;
            for (good, got, 0..) |x, us, i| {
                try std.testing.expectEqual(x * c[1], us);
                try std.testing.expectEqual(x * c[1], switch (try cur.value(a, i)) {
                    .timestamp, .time, .int => |v| v,
                    else => return error.TestUnexpectedResult,
                });
            }
            for ([_]i64{ @divTrunc(max, c[1]) + 1, @divTrunc(min, c[1]) - 1, max, min }) |x| {
                const bad = [_]i64{x};
                cur.data = std.mem.sliceAsBytes(&bad);
                cur.a.len = 1;
                try std.testing.expectError(Error.CorruptArrow, widened(a, &cur, 0, 1));
                try std.testing.expectError(Error.CorruptArrow, cur.value(a, 0));
            }
            const under_null = [_]i64{ max, 7 };
            const bits = [_]u8{0b10};
            cur = Cursor{ .f = .{ .name = "t", .kind = kind, .unit = c[0], .bit_width = 64 }, .a = .{ .len = 2, .null_count = 1, .bufs = &.{} }, .reader = undefined, .bits = &bits, .data = std.mem.sliceAsBytes(&under_null) };
            try std.testing.expectEqual(7 * c[1], (try widened(a, &cur, 0, 2)).?.i64[1]);
            try std.testing.expectEqual(Value.null, try cur.value(a, 0));
        }
    }
    for ([_]i16{ 0, 1, 2, 3 }, [_]Unit{ .s, .ms, .us, .ns }) |code, u| try std.testing.expectEqual(u, try unitOf(code));
    try std.testing.expectError(Error.CorruptArrow, unitOf(4));
    try std.testing.expectError(Error.CorruptArrow, unitOf(-1));
}

test "a date in milliseconds is the same day on the row path and the window path, out of range refused on both" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ms = [_]i64{ 0, -1, 86_399_999, 86_400_000, -86_400_000, -86_400_001, 1_767_225_600_000, @as(i64, std.math.maxInt(i32)) * 86_400_000, @as(i64, std.math.minInt(i32)) * 86_400_000 };
    var cur = Cursor{ .f = .{ .name = "d", .kind = .date_ms }, .a = .{ .len = ms.len, .null_count = 0, .bufs = &.{} }, .reader = undefined, .data = std.mem.sliceAsBytes(&ms) };
    const days = (try widened(a, &cur, 0, ms.len)).?.i32;
    for (days, 0..) |d, i| {
        try std.testing.expectEqual(@as(i32, @intCast(@divFloor(ms[i], 86_400_000))), d);
        try std.testing.expectEqual(Value{ .date = d }, try cur.value(a, i));
    }
    for ([_]i64{ (@as(i64, std.math.maxInt(i32)) + 1) * 86_400_000, @as(i64, std.math.minInt(i32)) * 86_400_000 - 1, std.math.maxInt(i64) }) |x| {
        const bad = [_]i64{x};
        cur.data = std.mem.sliceAsBytes(&bad);
        cur.a.len = 1;
        try std.testing.expectError(Error.CorruptArrow, widened(a, &cur, 0, 1));
        try std.testing.expectError(Error.CorruptArrow, cur.value(a, 0));
    }
}

test "a nested leaf through jsontext.scalar(nested) is byte-equal to the reader's own encoder on valid text" {
    const Orig = struct {
        fn oldJsonLeaf(arena: std.mem.Allocator, v: Value, w: *std.Io.Writer) !void {
            switch (v) {
                .null => try w.writeAll("null"),
                .int => |x| try w.print("{d}", .{x}),
                .bool => |b| try w.writeAll(if (b) "true" else "false"),
                .float => |x| if (std.math.isFinite(x)) try w.print("{d}", .{x}) else try w.writeAll("null"),
                .decimal => try w.writeAll(try eval.valueToString(arena, v)),
                else => try std.json.Stringify.encodeJsonString(try eval.valueToString(arena, v), .{}, w),
            }
        }
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const vals = [_]Value{
        .null,
        .{ .bool = true },
        .{ .bool = false },
        .{ .int = 0 },
        .{ .int = -1 },
        .{ .int = std.math.maxInt(i64) },
        .{ .int = std.math.minInt(i64) },
        .{ .float = 0 },
        .{ .float = -0.0 },
        .{ .float = 1.5 },
        .{ .float = -0.25 },
        .{ .float = 1e-7 },
        .{ .float = 0.1 },
        .{ .float = 1e15 },
        .{ .float = 1e300 },
        .{ .float = 123456.789 },
        .{ .float = std.math.nan(f64) },
        .{ .float = std.math.inf(f64) },
        .{ .float = -std.math.inf(f64) },
        .{ .float = std.math.floatMin(f64) },
        .{ .float = std.math.floatMax(f64) },
        .{ .float = 3.0e-5 },
        .{ .float = 9007199254740993.0 },
        .{ .float = @as(f32, 1.1) },
        .{ .decimal = .{ .unscaled = 12345, .scale = 3 } },
        .{ .decimal = .{ .unscaled = -1, .scale = 3 } },
        .{ .decimal = .{ .unscaled = 0, .scale = 0 } },
        .{ .decimal = .{ .unscaled = std.math.maxInt(i128), .scale = 38 } },
        .{ .decimal = .{ .unscaled = 7, .scale = 0 } },
        .{ .string = "" },
        .{ .string = "plain" },
        .{ .string = "q\"b\\s/n\nr\rt\t" },
        .{ .string = "\x00\x01\x1f\x7f" },
        .{ .string = "ação 😀 \u{2028}" },
        .{ .date = 0 },
        .{ .date = -719_528 },
        .{ .date = 3_000_000 },
        .{ .time = 0 },
        .{ .time = 86_399_999_999 },
        .{ .time = 3_723_000_001 },
        .{ .timestamp = 0 },
        .{ .timestamp = -1 },
        .{ .timestamp = 1_767_225_600_123_456 },
    };
    for (vals) |v| {
        var old = std.Io.Writer.Allocating.init(a);
        try Orig.oldJsonLeaf(a, v, &old.writer);
        var new = std.Io.Writer.Allocating.init(a);
        try jsontext.scalar(&new.writer, v, jsontext.nested);
        try std.testing.expectEqualStrings(old.written(), new.written());
    }
    var old = std.Io.Writer.Allocating.init(a);
    try Orig.oldJsonLeaf(a, .{ .string = "\x08\x0c" }, &old.writer);
    try std.testing.expectEqualStrings("\"\\b\\f\"", old.written());
    var new = std.Io.Writer.Allocating.init(a);
    try jsontext.scalar(&new.writer, .{ .string = "\x08\x0c" }, jsontext.nested);
    try std.testing.expectEqualStrings("\"\\u0008\\u000c\"", new.written());
}

test "a struct whose names and text are not UTF-8 reads as JSON that parses; a binary leaf is base64 (D8)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const offs = [_]i32{ 0, 3 };
    var s = Cursor{ .f = .{ .name = "s\xff", .kind = .utf8 }, .a = .{ .len = 1, .null_count = 0, .bufs = &.{} }, .reader = undefined, .offs32 = std.mem.sliceAsBytes(&offs), .data = "a\xffb" };
    var b = Cursor{ .f = .{ .name = "b", .kind = .binary }, .a = .{ .len = 1, .null_count = 0, .bufs = &.{} }, .reader = undefined, .offs32 = std.mem.sliceAsBytes(&offs), .data = "a\xffb" };
    var kids_f = [_]Field{ s.f, b.f };
    var kids = [_]*Cursor{ &s, &b };
    const st = Cursor{ .f = .{ .name = "st", .kind = .struct_, .children = &kids_f }, .a = .{ .len = 1, .null_count = 0, .bufs = &.{} }, .reader = undefined, .kids = &kids };
    const got = (try st.value(a, 0)).string;
    try std.testing.expectEqualStrings("{\"s\u{FFFD}\":\"a\u{FFFD}b\",\"b\":\"Yf9i\"}", got);
    try std.testing.expect(try std.json.validate(a, got));
}

test "D8: binary list elements, map values and map keys are base64, so distinct keys stay distinct" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const leaf_offs = [_]i32{ 0, 1, 2 };
    const one = Arr{ .len = 2, .null_count = 0, .bufs = &.{} };
    var k = Cursor{ .f = .{ .name = "key", .kind = .binary }, .a = one, .reader = undefined, .offs32 = std.mem.sliceAsBytes(&leaf_offs), .data = "\xff\xfe" };
    var v = Cursor{ .f = .{ .name = "value", .kind = .fixed_binary, .fixed_size = 2 }, .a = one, .reader = undefined, .data = "\x00\x01\xfb\xff" };
    var ent_f = [_]Field{ k.f, v.f };
    var ent_k = [_]*Cursor{ &k, &v };
    var ent = Cursor{ .f = .{ .name = "entries", .kind = .struct_, .children = &ent_f }, .a = one, .reader = undefined, .kids = &ent_k };
    const row_offs = [_]i32{ 0, 2 };
    var m_f = [_]Field{ent.f};
    var m_k = [_]*Cursor{&ent};
    const m = Cursor{ .f = .{ .name = "m", .kind = .map, .children = &m_f }, .a = .{ .len = 1, .null_count = 0, .bufs = &.{} }, .reader = undefined, .offs32 = std.mem.sliceAsBytes(&row_offs), .kids = &m_k };
    try std.testing.expectEqualStrings("{\"/w==\":\"AAE=\",\"/g==\":\"+/8=\"}", (try m.value(a, 0)).string);
    var l_f = [_]Field{k.f};
    var l_k = [_]*Cursor{&k};
    const l = Cursor{ .f = .{ .name = "l", .kind = .list, .children = &l_f }, .a = .{ .len = 1, .null_count = 0, .bufs = &.{} }, .reader = undefined, .offs32 = std.mem.sliceAsBytes(&row_offs), .kids = &l_k };
    try std.testing.expectEqualStrings("[\"/w==\",\"/g==\"]", (try l.value(a, 0)).string);
}

/// A stream's messages handed one at a time, each copied into a buffer the next
/// call overwrites, so a reader that kept a message's bytes past it reads garbage.
const TestFeed = struct {
    r: @import("../../base/cursor.zig").Reader(.little, Error.CorruptArrow),
    buf: []u8,

    fn next(p: *anyopaque) anyerror!?Fed {
        const self: *TestFeed = @ptrCast(@alignCast(p));
        @memset(self.buf, 0xAA);
        if (self.r.left() < 8) return null;
        var len = try self.r.int(u32);
        if (len == 0xFFFFFFFF) len = try self.r.int(u32);
        if (len == 0) return null;
        const meta = try self.r.bytes(len);
        const body = try self.r.bytes(@intCast(try (try Fb.root(meta)).int(i64, 3, 0)));
        @memcpy(self.buf[0..meta.len], meta);
        @memcpy(self.buf[meta.len..][0..body.len], body);
        return .{ .meta = self.buf[0..meta.len], .body = self.buf[meta.len..][0..body.len] };
    }
};

test "a stream fed message by message (Arrow Flight) reads as the whole stream does" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const bytes = @embedFile("../testdata/pyarrow_stream.arrows");
    var tf = TestFeed{ .r = .{ .p = bytes }, .buf = try a.alloc(u8, bytes.len) };
    const r = try Reader.openFeed(a, .{ .ctx = &tf, .next = TestFeed.next }, &pyarrow_cols);
    defer r.close();
    var out = std.Io.Writer.Allocating.init(a);
    while (try r.next(a)) |b| {
        for (0..b.len) |i| {
            for (b.columns, r.schema.fields, 0..) |c, f, k| {
                if (k > 0) try out.writer.writeByte(' ');
                const v = c.getValue(i);
                try out.writer.print("{s}={s}", .{ f.name, if (v == .null) "null" else try eval.valueToString(a, v) });
            }
            try out.writer.writeByte('\n');
        }
    }
    try std.testing.expectEqualStrings(pyarrow_want, out.written());
}

/// A field of a crafted test stream: an Int's or Time's bit width, an optional
/// dictionary encoding (its id and index width), and children.
const TestCol = struct {
    name: []const u8,
    tag: TypeTag,
    width: i32 = 64,
    dict: ?struct { id: i64 = 0, bits: i32 = 32 } = null,
    kids: []const TestCol = &.{},
};

/// A crafted record batch, or with `dict` a dictionary batch of that id.
const TestMsg = struct { dict: ?i64 = null, rows: i64, nodes: []const i64, bufs: []const []const u8 };

fn testField(fb: *flatbuf.Builder, a: std.mem.Allocator, c: TestCol) !u32 {
    const kids = try a.alloc(u32, c.kids.len);
    for (kids, c.kids) |*k, kc| k.* = try testField(fb, a, kc);
    const children = try fb.createOffsetVector(kids);
    const name = try fb.createString(c.name);
    try fb.startTable(2);
    switch (c.tag) {
        .int => {
            try fb.addInt(i32, 0, c.width);
            try fb.addBool(1, true);
        },
        .time => try fb.addInt(i32, 1, c.width),
        else => {},
    }
    const ty = try fb.endTable();
    var dict: ?u32 = null;
    if (c.dict) |d| {
        try fb.startTable(2);
        try fb.addInt(i32, 0, d.bits);
        try fb.addBool(1, true);
        const ix = try fb.endTable();
        try fb.startTable(2);
        try fb.addInt(i64, 0, d.id);
        try fb.addOffset(1, ix);
        dict = try fb.endTable();
    }
    try fb.startTable(6);
    try fb.addOffset(0, name);
    try fb.addBool(1, true);
    try fb.addUnion(2, @intFromEnum(c.tag), ty);
    if (dict) |o| try fb.addOffset(4, o);
    try fb.addOffset(5, children);
    return fb.endTable();
}

fn testFrame(w: *std.Io.Writer, fb: *flatbuf.Builder, header: u8, off: u32, bufs: []const []const u8) !void {
    var body: usize = 0;
    for (bufs) |b| body += std.mem.alignForward(usize, b.len, 8);
    try fb.startTable(4);
    try fb.addInt(i16, 0, 4);
    try fb.addUnion(1, header, off);
    try fb.addInt(i64, 3, @intCast(body));
    const meta = try fb.finish(try fb.endTable());
    const padded = std.mem.alignForward(usize, meta.len, 8);
    try w.writeInt(u32, 0xFFFFFFFF, .little);
    try w.writeInt(u32, @intCast(padded), .little);
    try w.writeAll(meta);
    try w.splatByteAll(0, padded - meta.len);
    for (bufs) |b| {
        try w.writeAll(b);
        try w.splatByteAll(0, std.mem.alignForward(usize, b.len, 8) - b.len);
    }
}

/// An IPC stream of `cols`' schema, then `msgs`, then the end-of-stream marker.
fn testStream(a: std.mem.Allocator, cols: []const TestCol, msgs: []const TestMsg) ![]const u8 {
    var out = std.Io.Writer.Allocating.init(a);
    var fb = try flatbuf.Builder.init(a, 256);
    const fields = try a.alloc(u32, cols.len);
    for (fields, cols) |*f, c| f.* = try testField(&fb, a, c);
    const fv = try fb.createOffsetVector(fields);
    try fb.startTable(2);
    try fb.addOffset(1, fv);
    try testFrame(&out.writer, &fb, 1, try fb.endTable(), &.{});
    for (msgs) |m| {
        fb.reset();
        var pairs = std.array_list.Managed(i64).init(a);
        var at: usize = 0;
        for (m.bufs) |b| {
            try pairs.appendSlice(&.{ @intCast(at), @intCast(b.len) });
            at += std.mem.alignForward(usize, b.len, 8);
        }
        const nodes = try fb.createI64PairVector(m.nodes);
        const bufs = try fb.createI64PairVector(pairs.items);
        try fb.startTable(3);
        try fb.addInt(i64, 0, m.rows);
        try fb.addOffset(1, nodes);
        try fb.addOffset(2, bufs);
        var hdr = try fb.endTable();
        if (m.dict) |id| {
            try fb.startTable(2);
            try fb.addInt(i64, 0, id);
            try fb.addOffset(1, hdr);
            hdr = try fb.endTable();
        }
        try testFrame(&out.writer, &fb, if (m.dict == null) 3 else 2, hdr, m.bufs);
    }
    try out.writer.writeInt(u32, 0xFFFFFFFF, .little);
    try out.writer.writeInt(u32, 0, .little);
    return out.written();
}

test "a dictionary two columns share as different types, or a dictionary-encoded list, is refused by name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const shared = try testStream(a, &.{
        .{ .name = "a", .tag = .utf8, .dict = .{} },
        .{ .name = "b", .tag = .int, .dict = .{} },
    }, &.{
        .{ .dict = 0, .rows = 2, .nodes = &.{ 2, 0 }, .bufs = &.{ "", std.mem.sliceAsBytes(&[_]i32{ 0, 1, 2 }), "xy" } },
        .{ .rows = 2, .nodes = &.{ 2, 0, 2, 0 }, .bufs = &.{ "", std.mem.sliceAsBytes(&[_]i32{ 0, 1 }), "", std.mem.sliceAsBytes(&[_]i32{ 1, 0 }) } },
    });
    try std.testing.expectError(Error.UnsupportedArrow, dump(a, shared, null));
    try std.testing.expectEqualStrings("column `b`: dictionary 0 is also column `a`'s, as another type; an Arrow dictionary holds one type, so the writer must give each type its own dictionary id", eval.takeFailure(Error.UnsupportedArrow).?);

    const list = try testStream(a, &.{
        .{ .name = "l", .tag = .list, .dict = .{}, .kids = &.{.{ .name = "item", .tag = .int }} },
    }, &.{
        .{ .dict = 0, .rows = 1, .nodes = &.{ 1, 0, 2, 0 }, .bufs = &.{ "", std.mem.sliceAsBytes(&[_]i32{ 0, 2 }), "", std.mem.sliceAsBytes(&[_]i64{ 1, 2 }) } },
        .{ .rows = 1, .nodes = &.{ 1, 0 }, .bufs = &.{ "", std.mem.sliceAsBytes(&[_]i32{0}) } },
    });
    try std.testing.expectError(Error.UnsupportedArrow, dump(a, list, null));
    try std.testing.expectEqualStrings("column `l`: a dictionary-encoded list, struct, map or union is not supported; write it without dictionary encoding", eval.takeFailure(Error.UnsupportedArrow).?);
}

test "an empty dictionary reads null rows as null and refuses a present one, never reading its indices as values" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cols = [_]TestCol{.{ .name = "i", .tag = .int, .width = 32, .dict = .{} }};
    const empty = TestMsg{ .dict = 0, .rows = 0, .nodes = &.{ 0, 0 }, .bufs = &.{ "", "" } };
    const present = try testStream(a, &cols, &.{ empty, .{ .rows = 2, .nodes = &.{ 2, 0 }, .bufs = &.{ "", std.mem.sliceAsBytes(&[_]i32{ 5, 7 }) } } });
    try std.testing.expectError(Error.CorruptArrow, dump(a, present, null));
    const nulls = try testStream(a, &cols, &.{ empty, .{ .rows = 2, .nodes = &.{ 2, 2 }, .bufs = &.{ "\x00", std.mem.sliceAsBytes(&[_]i32{ 5, 7 }) } } });
    try std.testing.expectEqualStrings("i=null\ni=null\n", try dump(a, nulls, null));
}

test "a zstd buffer of RLE blocks expanding past 1024:1 is read, as the format allows up to 32768:1" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const n = 32 * (128 << 10);
    const frame = try codec.rleZstdFrame(a, 32, 0);
    const raw = try a.alloc(u8, 8 + frame.len);
    std.mem.writeInt(i64, raw[0..8], n, .little);
    @memcpy(raw[8..], frame);
    const out = try bytesOf(a, .{ .raw = raw, .compressed = true }, .zstd);
    try std.testing.expectEqual(@as(usize, n), out.len);
    try std.testing.expect(std.mem.allEqual(u8, out, 0));
    std.mem.writeInt(i64, raw[0..8], @intCast(frame.len * 32768 + 1), .little);
    try std.testing.expectError(Error.CorruptArrow, bytesOf(a, .{ .raw = raw, .compressed = true }, .zstd));
}

test "an Int, Time or dictionary index width past u16 is a corrupt file, not a trap" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]TestCol{
        .{ .name = "i", .tag = .int, .width = -1 },
        .{ .name = "t", .tag = .time, .width = 1 << 20 },
        .{ .name = "d", .tag = .utf8, .dict = .{ .bits = -8 } },
    }) |c| try std.testing.expectError(Error.CorruptArrow, Reader.openBytes(a, try testStream(a, &.{c}, &.{}), null));
}
