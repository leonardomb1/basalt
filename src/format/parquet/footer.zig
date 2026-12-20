//! Parquet file metadata and pages: the footer, the structs needed to locate
//! pages, and page headers and bodies.
//!
//! Layout is `PAR1 <data> <thrift FileMetaData> <u32 LE footer length> PAR1`.
//! Metadata lives at the end so a reader can fetch it with two small ranged reads
//! instead of downloading the object: the last 8 bytes give the footer length,
//! then the footer itself.
//!
//! Only the fields basalt needs are decoded; everything else is skipped, which is
//! what lets this open files written by newer Parquet versions. A `LogicalType`
//! supersedes `converted_type` when present, since writers omit the legacy
//! annotation for what it cannot express (naive timestamps, nanosecond units);
//! members basalt ignores decode to `.other`. Statistics prefer `min_value`/
//! `max_value` over the deprecated `min`/`max`, whose ordering was never consistent.
//!
//! Footer metadata is the first thing read from an untrusted file, so a corrupt or
//! hostile file must produce an error, never a trap or a runaway allocation.
//!
//! The real-file tests use fixtures from an external writer, the same rows in five
//! codecs, because the Snappy and LZ4 decoders in `compress/codecs.zig` are our own and only
//! byte-identical page bodies prove them right.

const std = @import("std");
const thrift = @import("thrift.zig");
const codec = @import("../compress/codecs.zig");

pub const Error = error{
    NotParquet,
    CorruptParquet,
} || thrift.Error || std.mem.Allocator.Error;

/// Convert a wire i32 into `E`, or fail: `@enumFromInt` on an undefined value is
/// illegal behaviour, and a hostile file must produce an error, not a trap.
fn enumFrom(comptime E: type, v: i32) Error!E {
    inline for (@typeInfo(E).@"enum".fields) |f| {
        if (f.value == v) return @field(E, f.name);
    }
    return Error.CorruptParquet;
}

pub const magic = "PAR1";
pub const trailer_len = 8;

pub const PhysicalType = enum(i32) {
    boolean = 0,
    int32 = 1,
    int64 = 2,
    int96 = 3,
    float = 4,
    double = 5,
    byte_array = 6,
    fixed_len_byte_array = 7,
    _,

    /// The type's name for a message; a code the format does not define is named
    /// unknown, since a file may carry any i32 here.
    pub fn label(self: PhysicalType) []const u8 {
        return std.enums.tagName(PhysicalType, self) orelse "an unknown type";
    }
};

pub const Repetition = enum(i32) { required = 0, optional = 1, repeated = 2, _ };

pub const Encoding = enum(i32) {
    plain = 0,
    plain_dictionary = 2,
    rle = 3,
    bit_packed = 4,
    delta_binary_packed = 5,
    delta_length_byte_array = 6,
    delta_byte_array = 7,
    rle_dictionary = 8,
    byte_stream_split = 9,
    _,
};

pub const SchemaElement = struct {
    ty: ?PhysicalType = null,
    type_length: ?i32 = null,
    repetition: ?Repetition = null,
    name: []const u8 = "",
    num_children: i32 = 0,
    converted_type: ?i32 = null,
    scale: ?i32 = null,
    precision: ?i32 = null,
    field_id: ?i32 = null,
    logical_type: ?LogicalType = null,

    pub fn isLeaf(self: SchemaElement) bool {
        return self.num_children == 0;
    }
};

pub const TimeUnit = enum { millis, micros, nanos };

pub const LogicalType = union(enum) {
    string,
    @"enum",
    uuid,
    json,
    bson,
    date,
    decimal: struct { scale: i32 = 0, precision: i32 = 0 },
    time: Temporal,
    timestamp: Temporal,
    integer: struct { bit_width: i8 = 64, signed: bool = true },
    other,

    pub const Temporal = struct { adjusted_to_utc: bool = false, unit: TimeUnit = .micros };
};

pub const Statistics = struct {
    null_count: ?i64 = null,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    legacy: bool = false,
    /// The footer orders the chunk's column by its type (`column_orders`, a
    /// TypeDefinedOrder), under which `min_value`/`max_value` of a byte array
    /// compare as unsigned bytes.
    type_order: bool = false,
};

pub const ColumnMetaData = struct {
    ty: PhysicalType = .boolean,
    encodings: []Encoding = &.{},
    path_in_schema: [][]const u8 = &.{},
    compression: codec.Codec = .uncompressed,
    num_values: i64 = 0,
    total_uncompressed_size: i64 = 0,
    total_compressed_size: i64 = 0,
    data_page_offset: i64 = 0,
    dictionary_page_offset: ?i64 = null,
    stats: Statistics = .{},

    /// Where this chunk's pages start: a dictionary page, when present, precedes the
    /// data pages. Some writers emit 0 for an absent dictionary offset.
    pub fn startOffset(self: ColumnMetaData) i64 {
        if (self.dictionary_page_offset) |d| if (d > 0 and d < self.data_page_offset) return d;
        return self.data_page_offset;
    }
};

pub const ColumnChunk = struct {
    file_path: []const u8 = "",
    file_offset: i64 = 0,
    meta: ?ColumnMetaData = null,
};

pub const RowGroup = struct {
    columns: []ColumnChunk = &.{},
    total_byte_size: i64 = 0,
    num_rows: i64 = 0,
};

pub const FileMetaData = struct {
    version: i32 = 0,
    schema: []SchemaElement = &.{},
    num_rows: i64 = 0,
    row_groups: []RowGroup = &.{},
    created_by: []const u8 = "",
    column_orders: usize = 0,
    /// The Thrift bytes this was parsed from, which it borrows, as `created_by` and
    /// the names do: a copy rewrites the footer from them (`copy.zig`).
    raw: []const u8 = "",

    /// Leaf columns, in the order their chunks appear. The first schema element is
    /// the synthetic root and is never a column.
    pub fn leafCount(self: FileMetaData) usize {
        var n: usize = 0;
        for (self.schema[@min(1, self.schema.len)..]) |e| {
            if (e.isLeaf()) n += 1;
        }
        return n;
    }
};

/// Byte range of the footer, given the file size and its last 8 bytes.
pub fn footerRange(file_size: u64, trailer: []const u8) Error!struct { offset: u64, len: u32 } {
    if (trailer.len < trailer_len) return Error.NotParquet;
    const tail = trailer[trailer.len - trailer_len ..];
    if (!std.mem.eql(u8, tail[4..8], magic)) return Error.NotParquet;
    const len = std.mem.readInt(u32, tail[0..4], .little);
    if (@as(u64, len) + trailer_len > file_size) return Error.NotParquet;
    return .{ .offset = file_size - trailer_len - len, .len = len };
}

/// Parses a whole in-memory Parquet file, validating both magics.
pub fn parseFile(arena: std.mem.Allocator, bytes: []const u8) Error!FileMetaData {
    if (bytes.len < trailer_len + magic.len) return Error.NotParquet;
    if (!std.mem.eql(u8, bytes[0..4], magic)) return Error.NotParquet;
    const r = try footerRange(bytes.len, bytes);
    return parseFooter(arena, bytes[r.offset..][0..r.len]);
}

pub fn parseFooter(arena: std.mem.Allocator, footer: []const u8) Error!FileMetaData {
    var r = thrift.Reader.init(footer);
    var md = FileMetaData{ .raw = footer };
    var typed: []const bool = &.{};

    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => md.version = try r.readI32(),
            2 => md.schema = try readList(SchemaElement, arena, &r, readSchemaElement),
            3 => md.num_rows = try r.readZigZag(),
            4 => md.row_groups = try readList(RowGroup, arena, &r, readRowGroup),
            6 => md.created_by = try r.readBinary(),
            7 => {
                typed = try readList(bool, arena, &r, readColumnOrder);
                md.column_orders = typed.len;
            },
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    for (md.row_groups) |g| {
        const n = @min(g.columns.len, typed.len);
        for (g.columns[0..n], typed[0..n]) |*c, ordered| if (c.meta) |*m| {
            m.stats.type_order = ordered;
        };
    }
    return md;
}

/// Whether one `ColumnOrder` is the type-defined order, its only member the format
/// defines; any other leaves the column's statistics unordered.
fn readColumnOrder(_: std.mem.Allocator, r: *thrift.Reader) Error!bool {
    var typed = false;
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        if (f.id == 1 and f.ty == .@"struct") typed = true;
        try r.skip(f.ty);
    }
    try r.structEnd();
    return typed;
}

fn readList(
    comptime T: type,
    arena: std.mem.Allocator,
    r: *thrift.Reader,
    comptime readOne: fn (std.mem.Allocator, *thrift.Reader) Error!T,
) Error![]T {
    const h = try r.readListHeader();
    const out = try arena.alloc(T, h.size);
    for (out) |*e| e.* = try readOne(arena, r);
    return out;
}

fn readSchemaElement(arena: std.mem.Allocator, r: *thrift.Reader) Error!SchemaElement {
    _ = arena;
    var e = SchemaElement{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => e.ty = @enumFromInt(try r.readI32()),
            2 => e.type_length = try r.readI32(),
            3 => e.repetition = @enumFromInt(try r.readI32()),
            4 => e.name = try r.readBinary(),
            5 => e.num_children = try r.readI32(),
            6 => e.converted_type = try r.readI32(),
            7 => e.scale = try r.readI32(),
            8 => e.precision = try r.readI32(),
            9 => e.field_id = try r.readI32(),
            10 => e.logical_type = if (f.ty == .@"struct") try readLogicalType(r) else blk: {
                try r.skip(f.ty);
                break :blk null;
            },
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return e;
}

fn readLogicalType(r: *thrift.Reader) Error!LogicalType {
    var lt: LogicalType = .other;
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        if (f.ty != .@"struct") {
            try r.skip(f.ty);
            continue;
        }
        lt = switch (f.id) {
            1 => blk: {
                try r.skipStruct();
                break :blk .string;
            },
            4 => blk: {
                try r.skipStruct();
                break :blk .@"enum";
            },
            5 => try readDecimalType(r),
            6 => blk: {
                try r.skipStruct();
                break :blk .date;
            },
            7 => .{ .time = try readTemporalType(r) },
            8 => .{ .timestamp = try readTemporalType(r) },
            10 => try readIntType(r),
            12 => blk: {
                try r.skipStruct();
                break :blk .json;
            },
            13 => blk: {
                try r.skipStruct();
                break :blk .bson;
            },
            14 => blk: {
                try r.skipStruct();
                break :blk .uuid;
            },
            else => blk: {
                try r.skipStruct();
                break :blk .other;
            },
        };
    }
    try r.structEnd();
    return lt;
}

fn readDecimalType(r: *thrift.Reader) Error!LogicalType {
    var d: @FieldType(LogicalType, "decimal") = .{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => d.scale = try r.readI32(),
            2 => d.precision = try r.readI32(),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return .{ .decimal = d };
}

fn readTemporalType(r: *thrift.Reader) Error!LogicalType.Temporal {
    var tt: LogicalType.Temporal = .{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => tt.adjusted_to_utc = try readBool(r, f.ty),
            2 => tt.unit = if (f.ty == .@"struct") try readTimeUnit(r) else blk: {
                try r.skip(f.ty);
                break :blk tt.unit;
            },
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return tt;
}

/// `TimeUnit` is a union of empty structs: MILLIS=1, MICROS=2, NANOS=3.
fn readTimeUnit(r: *thrift.Reader) Error!TimeUnit {
    var u: TimeUnit = .micros;
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => u = .millis,
            2 => u = .micros,
            3 => u = .nanos,
            else => {},
        }
        try r.skip(f.ty);
    }
    try r.structEnd();
    return u;
}

fn readIntType(r: *thrift.Reader) Error!LogicalType {
    var it: @FieldType(LogicalType, "integer") = .{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => {
                if (f.ty != .byte) return Error.CorruptThrift;
                it.bit_width = @bitCast(try r.readByte());
            },
            2 => it.signed = try readBool(r, f.ty),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return .{ .integer = it };
}

/// Compact-protocol booleans live in the field type and carry no bytes.
fn readBool(r: *thrift.Reader, ty: thrift.Type) Error!bool {
    return switch (ty) {
        .bool_true => true,
        .bool_false => false,
        else => blk: {
            try r.skip(ty);
            break :blk false;
        },
    };
}

fn readRowGroup(arena: std.mem.Allocator, r: *thrift.Reader) Error!RowGroup {
    var g = RowGroup{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => g.columns = try readList(ColumnChunk, arena, r, readColumnChunk),
            2 => g.total_byte_size = try r.readZigZag(),
            3 => g.num_rows = try r.readZigZag(),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return g;
}

fn readColumnChunk(arena: std.mem.Allocator, r: *thrift.Reader) Error!ColumnChunk {
    var c = ColumnChunk{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => c.file_path = try r.readBinary(),
            2 => c.file_offset = try r.readZigZag(),
            3 => c.meta = try readColumnMetaData(arena, r),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return c;
}

fn readStatistics(r: *thrift.Reader) Error!Statistics {
    var st = Statistics{};
    var legacy_min: ?[]const u8 = null;
    var legacy_max: ?[]const u8 = null;
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => legacy_max = try r.readBinary(),
            2 => legacy_min = try r.readBinary(),
            3 => st.null_count = try r.readZigZag(),
            5 => st.max = try r.readBinary(),
            6 => st.min = try r.readBinary(),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    st.legacy = (st.min == null and legacy_min != null) or (st.max == null and legacy_max != null);
    if (st.min == null) st.min = legacy_min;
    if (st.max == null) st.max = legacy_max;
    return st;
}

fn readColumnMetaData(arena: std.mem.Allocator, r: *thrift.Reader) Error!ColumnMetaData {
    var m = ColumnMetaData{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => m.ty = @enumFromInt(try r.readI32()),
            2 => {
                const h = try r.readListHeader();
                const out = try arena.alloc(Encoding, h.size);
                for (out) |*e| e.* = @enumFromInt(try r.readI32());
                m.encodings = out;
            },
            3 => {
                const h = try r.readListHeader();
                const out = try arena.alloc([]const u8, h.size);
                for (out) |*e| e.* = try r.readBinary();
                m.path_in_schema = out;
            },
            4 => m.compression = try enumFrom(codec.Codec, try r.readI32()),
            5 => m.num_values = try r.readZigZag(),
            6 => m.total_uncompressed_size = try r.readZigZag(),
            7 => m.total_compressed_size = try r.readZigZag(),
            9 => m.data_page_offset = try r.readZigZag(),
            11 => m.dictionary_page_offset = try r.readZigZag(),
            12 => m.stats = try readStatistics(r),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    return m;
}

pub const PageType = enum(i32) {
    data_page = 0,
    index_page = 1,
    dictionary_page = 2,
    data_page_v2 = 3,
    _,
};

pub const PageHeader = struct {
    ty: PageType = .data_page,
    uncompressed_page_size: i32 = 0,
    compressed_page_size: i32 = 0,
    num_values: i32 = 0,
    encoding: Encoding = .plain,
    header_len: usize = 0,
    def_levels_len: usize = 0,
    rep_levels_len: usize = 0,
    is_compressed: bool = true,
};

pub fn parsePageHeader(bytes: []const u8) Error!PageHeader {
    var r = thrift.Reader.init(bytes);
    var h = PageHeader{};
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => h.ty = @enumFromInt(try r.readI32()),
            2 => h.uncompressed_page_size = try r.readI32(),
            3 => h.compressed_page_size = try r.readI32(),
            5, 7 => try readPageDetail(&r, &h),
            8 => try readPageV2Detail(&r, &h),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
    h.header_len = r.c.i;
    return h;
}

/// DataPageHeaderV2 numbers its fields differently from v1: the encoding is
/// field 4, and the level byte lengths are fields 5 and 6.
fn readPageV2Detail(r: *thrift.Reader, h: *PageHeader) Error!void {
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => h.num_values = try r.readI32(),
            4 => h.encoding = @enumFromInt(try r.readI32()),
            5 => h.def_levels_len = @intCast(@max(0, try r.readI32())),
            6 => h.rep_levels_len = @intCast(@max(0, try r.readI32())),
            7 => h.is_compressed = f.ty == .bool_true,
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
}

fn readPageDetail(r: *thrift.Reader, h: *PageHeader) Error!void {
    try r.structBegin();
    while (true) {
        const f = try r.readField();
        if (f.ty == .stop) break;
        switch (f.id) {
            1 => h.num_values = try r.readI32(),
            2 => h.encoding = @enumFromInt(try r.readI32()),
            else => try r.skip(f.ty),
        }
    }
    try r.structEnd();
}

pub const Codec = codec.Codec;

pub const Page = struct {
    header: PageHeader,
    data: []const u8,
    next_offset: usize,
};

pub const Framed = struct { header: PageHeader, body: []const u8, next: usize };

/// The page at `offset` as it is framed: its header, and its body as stored, which
/// must lie within `bytes`.
pub fn pageAt(bytes: []const u8, offset: usize) Error!Framed {
    if (offset >= bytes.len) return Error.NotParquet;
    const h = try parsePageHeader(bytes[offset..]);
    if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return Error.NotParquet;
    const body_start = offset + h.header_len;
    const clen: usize = @intCast(h.compressed_page_size);
    if (clen > bytes.len - body_start) return Error.NotParquet;
    return .{ .header = h, .body = bytes[body_start..][0..clen], .next = body_start + clen };
}

/// Reads one page at `offset`: thrift header, then the body decompressed with the
/// chunk's codec. In a v2 page the levels precede the values uncompressed, so they
/// are carved off before decompressing.
pub fn readPage(
    arena: std.mem.Allocator,
    bytes: []const u8,
    offset: usize,
    compression: Codec,
) (Error || codec.Error)!Page {
    const pg = try pageAt(bytes, offset);
    const h = pg.header;
    const body = pg.body;
    const ulen: usize = @intCast(h.uncompressed_page_size);

    if (h.ty == .data_page_v2) {
        const lvl = h.rep_levels_len + h.def_levels_len;
        if (lvl > body.len or lvl > ulen) return Error.NotParquet;
        const codec_used: Codec = if (h.is_compressed) compression else .uncompressed;
        const values = try codec.decompress(arena, codec_used, body[lvl..], ulen - lvl);

        const out = try arena.alloc(u8, ulen);
        @memcpy(out[0..lvl], body[0..lvl]);
        @memcpy(out[lvl..], values);
        return .{ .header = h, .data = out, .next_offset = pg.next };
    }

    const raw = try codec.decompress(arena, compression, body, ulen);
    return .{ .header = h, .data = raw, .next_offset = pg.next };
}

const t = std.testing;

test "enumFrom maps codec ids and rejects an unknown one" {
    try t.expectEqual(codec.Codec.zstd, try enumFrom(codec.Codec, 6));
    try t.expectError(Error.CorruptParquet, enumFrom(codec.Codec, 99));
}

test "footerRange locates the footer from the trailer and rejects bad magic" {
    var trailer: [8]u8 = undefined;
    std.mem.writeInt(u32, trailer[0..4], 322, .little);
    @memcpy(trailer[4..8], magic);
    const r = try footerRange(468, &trailer);
    try t.expectEqual(@as(u64, 138), r.offset);
    try t.expectEqual(@as(u32, 322), r.len);

    var bad = trailer;
    bad[4] = 'X';
    try t.expectError(Error.NotParquet, footerRange(468, &bad));

    var big: [8]u8 = undefined;
    std.mem.writeInt(u32, big[0..4], 999_999, .little);
    @memcpy(big[4..8], magic);
    try t.expectError(Error.NotParquet, footerRange(468, &big));
}

test "parseFile rejects anything without both magics" {
    var ar = std.heap.ArenaAllocator.init(t.allocator);
    defer ar.deinit();
    try t.expectError(Error.NotParquet, parseFile(ar.allocator(), "not a parquet file at all"));
    try t.expectError(Error.NotParquet, parseFile(ar.allocator(), "PAR1"));
    const tail_broken = try ar.allocator().dupe(u8, fx_uncompressed);
    tail_broken[tail_broken.len - 1] = 'X';
    try t.expectError(Error.NotParquet, parseFile(ar.allocator(), tail_broken));
    const head_broken = try ar.allocator().dupe(u8, fx_uncompressed);
    head_broken[0] = 'X';
    try t.expectError(Error.NotParquet, parseFile(ar.allocator(), head_broken));
    _ = try parseFile(ar.allocator(), fx_uncompressed);
}

test "startOffset prefers the dictionary page when one precedes the data pages" {
    const with_dict = ColumnMetaData{ .data_page_offset = 500, .dictionary_page_offset = 200 };
    try t.expectEqual(@as(i64, 200), with_dict.startOffset());

    const no_dict = ColumnMetaData{ .data_page_offset = 500 };
    try t.expectEqual(@as(i64, 500), no_dict.startOffset());

    const zero = ColumnMetaData{ .data_page_offset = 500, .dictionary_page_offset = 0 };
    try t.expectEqual(@as(i64, 500), zero.startOffset());
}

const fx_uncompressed = @embedFile("../testdata/uncompressed.parquet");
const fx_snappy = @embedFile("../testdata/snappy.parquet");
const fx_gzip = @embedFile("../testdata/gzip.parquet");
const fx_zstd = @embedFile("../testdata/zstd.parquet");
const fx_lz4 = @embedFile("../testdata/lz4.parquet");

test "footer of a real DuckDB file decodes to the expected schema and layout" {
    var ar = std.heap.ArenaAllocator.init(t.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const md = try parseFile(a, fx_uncompressed);
    try t.expectEqual(@as(i64, 60), md.num_rows);
    try t.expectEqual(@as(usize, 1), md.row_groups.len);
    try t.expectEqual(@as(usize, 4), md.leafCount());
    try t.expect(std.mem.startsWith(u8, md.created_by, "DuckDB"));

    try t.expectEqual(@as(usize, 5), md.schema.len);
    try t.expectEqualStrings("id", md.schema[1].name);
    try t.expectEqual(PhysicalType.int32, md.schema[1].ty.?);
    try t.expectEqualStrings("name", md.schema[2].name);
    try t.expectEqual(PhysicalType.byte_array, md.schema[2].ty.?);
    try t.expectEqualStrings("amt", md.schema[3].name);
    try t.expectEqual(PhysicalType.double, md.schema[3].ty.?);
    try t.expectEqualStrings("flag", md.schema[4].name);
    try t.expectEqual(PhysicalType.boolean, md.schema[4].ty.?);

    const g = md.row_groups[0];
    try t.expectEqual(@as(i64, 60), g.num_rows);
    try t.expectEqual(@as(usize, 4), g.columns.len);
    for (g.columns) |c| {
        const m = c.meta.?;
        try t.expectEqual(@as(i64, 60), m.num_values);
        try t.expectEqual(Codec.uncompressed, m.compression);
        try t.expect(m.startOffset() > 0);
    }
}

test "every codec decompresses a real page to byte-identical output" {
    var ar = std.heap.ArenaAllocator.init(t.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const files = [_][]const u8{ fx_snappy, fx_gzip, fx_zstd, fx_lz4 };
    for (0..4) |col| {
        const want = try firstPage(a, fx_uncompressed, col);
        for (files) |f| {
            const got = try firstPage(a, f, col);
            try t.expectEqualSlices(u8, want, got);
        }
    }
}

test "each fixture reports the codec it was written with" {
    var ar = std.heap.ArenaAllocator.init(t.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_]struct { bytes: []const u8, want: Codec }{
        .{ .bytes = fx_uncompressed, .want = .uncompressed },
        .{ .bytes = fx_snappy, .want = .snappy },
        .{ .bytes = fx_gzip, .want = .gzip },
        .{ .bytes = fx_zstd, .want = .zstd },
        .{ .bytes = fx_lz4, .want = .lz4_raw },
    };
    for (cases) |c| {
        const md = try parseFile(a, c.bytes);
        try t.expectEqual(c.want, md.row_groups[0].columns[0].meta.?.compression);
    }
}

test "page headers of a real file report plain encoding and exact sizes" {
    var ar = std.heap.ArenaAllocator.init(t.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const md = try parseFile(a, fx_zstd);
    const m = md.row_groups[0].columns[0].meta.?;
    const pg = try readPage(a, fx_zstd, @intCast(m.startOffset()), m.compression);
    try t.expectEqual(PageType.data_page, pg.header.ty);
    try t.expectEqual(Encoding.plain, pg.header.encoding);
    try t.expectEqual(@as(i32, 60), pg.header.num_values);
    try t.expectEqual(@as(usize, @intCast(pg.header.uncompressed_page_size)), pg.data.len);
}

fn firstPage(a: std.mem.Allocator, file: []const u8, col: usize) ![]const u8 {
    const md = try parseFile(a, file);
    const m = md.row_groups[0].columns[col].meta.?;
    const pg = try readPage(a, file, @intCast(m.startOffset()), m.compression);
    return pg.data;
}

fn fuzzParse(_: void, input: []const u8) anyerror!void {
    var mem: [256 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&mem);
    var arena = std.heap.ArenaAllocator.init(fba.allocator());
    defer arena.deinit();
    _ = parseFile(arena.allocator(), input) catch return;
}

const fuzzParse_corpus = [_][]const u8{
    @embedFile("../testdata/uncompressed.parquet"),
    @embedFile("../testdata/gzip.parquet"),
    @embedFile("../testdata/v2delta.parquet"),
    @embedFile("../testdata/snappy.parquet"),
};

test "fuzz: file metadata parse survives arbitrary bytes" {
    try std.testing.fuzz({}, fuzzParse, .{ .corpus = &fuzzParse_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzParse, &fuzzParse_corpus);
}
