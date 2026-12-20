//! Parquet writer: per column chunk, a dictionary page plus RLE/bit-packed indices
//! where that is smaller, else PLAIN-encoded pages; one chunk per column per row group.
//!
//! Nullable columns are written OPTIONAL with definition levels; REQUIRED columns
//! carry none. Rows accumulate until `group_rows`, or until the columns hold
//! `group_bytes` as PLAIN, then a row group is flushed.
//! That bounds memory to roughly one row group, the closest a Parquet writer gets
//! to streaming: a chunk's size and offset must be known before its metadata, and
//! the footer indexes every row group, so a file cannot be appended to.
//! Everything that matters only until the group is written (sealed pages,
//! compressed bodies, dictionary strings, statistics) lives in `scratch` and is
//! reset after each flush; on the plan arena a 10M-row write held 1.4 GB.
//! Statistics values are copied there because an incoming `Value` borrows from
//! the batch arena, which is recycled long before the group flushes.
//!
//! The writer's columns are leaves. A flat field is one, at definition level 1 if
//! nullable, else 0. A nested field (a list, map or struct) is its `shape.zig`
//! groups and leaves, each leaf mapped as a flat column of its type would be and
//! encoded by the same typed slice encoders, plus repetition levels. It is shredded
//! from its child columns a leaf at a time (`LeafWalk`), Dremel's record shredding
//! over offsets and null masks, so each leaf's buffers are read in order and none
//! is boxed or parsed. A leaf's page is sealed only between rows, so no row spans
//! two pages. `Lay` places each field's leaves among
//! the columns. The footer writes the groups' elements and each leaf's full path.
//! A nested field has no summary statistics (`summarize`). Its leaf chunks keep theirs.
//!
//! Pages of one chunk must land contiguously, so they are held until the flush.
//! A dictionary is per chunk and emitted whole, for every type but BOOLEAN: a byte
//! array keyed by its bytes, a fixed-width value by its PLAIN encoding. A chunk gives
//! it up past `dict_max_entries` or `dict_max_bytes`, or once it is mostly distinct,
//! and writes PLAIN; at the flush it keeps it only if it is smaller than PLAIN, so
//! codes, dates and categories shrink while unique ids and timestamps do not grow.
//! While the dictionary holds, only its entries and indices are kept, plus a count
//! of the PLAIN size for that comparison; giving it up rebuilds PLAIN from them,
//! which the byte cap bounds.
//!
//! Under `encodings = 'auto'`, the default, a chunk without a dictionary may take a
//! DELTA encoding instead of PLAIN (`dictChoice`, `pagesChoice`): INT32 and INT64
//! values (ints, dates, times, timestamps, decimals stored in them)
//! DELTA_BINARY_PACKED, which also competes with an integer chunk's dictionary;
//! BYTE_ARRAY values DELTA_LENGTH_BYTE_ARRAY, or DELTA_BYTE_ARRAY where neighbours
//! share long prefixes. The pages are still built PLAIN and sealed at
//! `page_target_bytes` of PLAIN values, and each is encoded at the flush, so rows per
//! page, levels, statistics and the byte cap are what PLAIN gives. Data pages stay
//! V1. `encodings = 'plain'` writes PLAIN and dictionary pages alone, byte for byte
//! what the writer wrote before, for a reader that knows no DELTA encoding.
//!
//! The footer gives every leaf column its sort order (`column_orders`, each the
//! type-defined order): Arrow-based readers trust a chunk's min and max only when
//! it is given, and without it ignored every statistic basalt wrote.
//!
//! Both chunk size totals include page headers, per ColumnMetaData's "including
//! the headers": without them a reader that bounds a chunk by
//! `total_compressed_size` (Arrow-based ones do) found the last page short.
//!
//! Output is strictly forward: every byte goes through `emit`, which tracks the
//! running offset and never seeks, so the destination is any `Output`: a local
//! file, a staged object upload, or memory for a lane's unit. Committing the upload
//! happens only after the footer, so a reader never sees a Parquet object without
//! one; an aborted run leaves either a footerless (unreadable) file or no object
//! at all.
//!
//! Decimals take the physical type their precision calls for, as the spec
//! prescribes: INT32 to 9 digits, INT64 to 18, FIXED_LEN_BYTE_ARRAY to the 38-digit
//! i128 ceiling. Everything used to be INT64, so a `numeric(38,18)` could not hold
//! its own values. Scale above precision is refused, as Spark and Arrow do.
//! Timestamps are written with `isAdjustedToUTC` false: basalt has no timezone
//! concept, and claiming UTC would make readers shift every displayed time.
//!
//! In a parallel run each ordered unit is encoded to row groups on the lane that
//! read it (`UnitEnc`, `openEncoder`), and `appendEncoded` places them in order.
//! An encoder's column buffers live in an arena of its own, handed back to the
//! writer's pool when the unit is sealed, so a unit waiting its turn holds only its
//! encoded bytes (on the unit's arena they kept about 25 MB a unit alive, two units
//! a lane), and the next unit reuses those pages already faulted in.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const pagecache = @import("../../exec/pagecache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const parquet = @import("footer.zig");
const logical = @import("logical.zig");
const pqdecode = @import("read.zig");
const thrift = @import("thrift.zig");
const varint = @import("../../base/varint.zig");
const codec = @import("../compress/codecs.zig");
const eval = @import("../../exec/eval.zig");
const decimal = @import("../../base/decimal.zig");
const decimal_ops = @import("../../exec/decimal_ops.zig");
const driver = @import("../../exec/driver.zig");
const Output = @import("../output.zig").Output;
const types = @import("../../lang/types.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const column = @import("../../exec/column.zig");
const keyhash = @import("../../exec/keyhash.zig");
const minmax = @import("../../exec/minmax.zig");
const encoding = @import("encoding.zig");
const Decimal = @import("../../exec/value.zig").Decimal;
const Value = @import("../../exec/value.zig").Value;

const List = std.array_list.Managed;
const shape = @import("shape.zig");

const Lay = struct { first: u32, n: u32, shape: ?*const shape.Shape = null };

const Columns = struct {
    maps: []Mapping,
    lays: []const Lay,
    paths: []const []const []const u8,
};

/// Each schema field's leaves among the writer's columns, their mappings and their
/// paths: one leaf for a flat field, its shape's leaves for a nested one, each leaf
/// mapped as a flat column of its type would be.
fn planColumns(arena: std.mem.Allocator, schema: types.Schema, phys: []const Physical) Error!Columns {
    var maps = List(Mapping).init(arena);
    var paths = List([]const []const u8).init(arena);
    const lays = try arena.alloc(Lay, schema.fields.len);
    for (schema.fields, lays, 0..) |f, *lay, i| {
        const ty = f.ty.sinkType();
        switch (ty.kind) {
            .array, .@"struct", .map => {
                const sh = try arena.create(shape.Shape);
                sh.* = shape.of(arena, f.name, ty) catch |e| return switch (e) {
                    error.OutOfMemory => error.OutOfMemory,
                    error.UnsupportedNestedType => Error.UnsupportedParquetNestedType,
                };
                lay.* = .{ .first = @intCast(maps.items.len), .n = @intCast(sh.leaves.len), .shape = sh };
                const lp: []const Physical = if (i < phys.len) phys[i].leaves else &.{};
                for (sh.leaves, sh.paths, 0..) |l, path, j| {
                    var m = mapPhysical(l.ty, if (j < lp.len) lp[j] else .{}) catch return Error.UnsupportedParquetNestedType;
                    m.optional = l.nullable;
                    try maps.append(m);
                    try paths.append(path);
                }
            },
            else => {
                var m = try mapPhysical(ty, if (i < phys.len) phys[i] else .{});
                m.optional = ty.nullable;
                lay.* = .{ .first = @intCast(maps.items.len), .n = 1 };
                try maps.append(m);
                try paths.append(try arena.dupe([]const u8, &.{f.name}));
            },
        }
    }
    return .{ .maps = maps.items, .lays = lays, .paths = paths.items };
}

/// A column buffer per leaf in `alloc`: a flat leaf's levels are a nullable
/// column's 0 or 1, a nested leaf's its shape's.
fn newCols(arena: std.mem.Allocator, alloc: std.mem.Allocator, c: Columns) Error![]ColBuf {
    const cols = try arena.alloc(ColBuf, c.maps.len);
    for (cols, c.maps) |*cb, m| {
        cb.* = ColBuf.init(alloc);
        cb.dict_eligible = m.phys != .boolean;
        cb.dict_ok = cb.dict_eligible;
        cb.def_width = @intFromBool(m.optional);
    }
    for (c.lays) |lay| if (lay.shape) |sh| for (sh.leaves, cols[lay.first..][0..lay.n]) |l, *cb| {
        cb.present_def = @intCast(l.def);
        cb.def_width = levelWidth(l.def);
        cb.rep_width = levelWidth(l.rep);
    };
    return cols;
}

pub const Error = error{
    UnsupportedParquetWrite,
    UnsupportedParquetNestedType,
    AppendNotSupported,
    UnsupportedParquetDecimal,
    DecimalDropsDigits,
    ParquetValueOutOfRange,
    ParquetNullInRequired,
} || std.mem.Allocator.Error || codec.Error;

pub const row_group_rows = 100_000;

/// A row group is also flushed once its columns reach this many bytes as PLAIN,
/// so wide rows do not hold 100,000 rows' worth.
pub const row_group_bytes = 128 << 20;

pub const page_target_bytes = 1 << 20;

/// Which page encodings a writer may choose: `auto` a DELTA encoding where it is
/// smaller, `plain` PLAIN and dictionary pages alone.
pub const Encodings = enum { auto, plain };

comptime {
    if (@import("builtin").cpu.arch.endian() != .little)
        @compileError("the parquet writer reads its PLAIN pages' integers in host order");
}

const Mapping = struct {
    phys: parquet.PhysicalType,
    converted: ?i32 = null,
    precision: ?i32 = null,
    scale: ?i32 = null,
    type_length: ?i32 = null,
    optional: bool = true,
    int_bits: u8 = 64,
    utc: bool = false,
};

pub const Physical = struct {
    int_bits: u8 = 64,
    float32: bool = false,
    utc: bool = false,
    stats: bool = true,
    leaves: []const Physical = &.{},
};

fn mapType(t: types.Type) Error!Mapping {
    return mapPhysical(t, .{});
}

fn mapPhysical(t: types.Type, ph: Physical) Error!Mapping {
    return switch (t.kind) {
        .bool => .{ .phys = .boolean },
        .int => switch (ph.int_bits) {
            8, 16, 32 => .{ .phys = .int32, .converted = logical.conv_int8 + @as(i32, std.math.log2_int(u8, ph.int_bits)) - 3, .int_bits = ph.int_bits },
            else => .{ .phys = .int64 },
        },
        .float => if (ph.float32) .{ .phys = .float } else .{ .phys = .double },
        .string => .{ .phys = .byte_array, .converted = logical.conv_utf8 },
        .bytes => .{ .phys = .byte_array },
        .date => .{ .phys = .int32, .converted = logical.conv_date },
        .time => .{ .phys = .int64, .converted = logical.conv_time_micros },
        .timestamp => .{ .phys = .int64, .converted = logical.conv_timestamp_micros, .utc = ph.utc },
        .decimal => blk: {
            const p: i32 = @max(1, @min(38, @as(i32, t.precision)));
            const s: i32 = @as(i32, t.scale);
            if (s > p) return Error.UnsupportedParquetDecimal;
            if (p <= 9) break :blk .{ .phys = .int32, .converted = logical.conv_decimal, .precision = p, .scale = s };
            if (p <= 18) break :blk .{ .phys = .int64, .converted = logical.conv_decimal, .precision = p, .scale = s };
            break :blk .{ .phys = .fixed_len_byte_array, .converted = logical.conv_decimal, .precision = p, .scale = s, .type_length = flbaLen(p) };
        },
        .array, .@"struct", .map => Error.UnsupportedParquetWrite,
    };
}

/// Whether a flat leaf `e`, read and written back by this writer, keeps its physical
/// type and width and annotations that mean the same (`logical.meaning`), so its
/// chunk can be copied as it stands. A UINT, INT32, FLOAT, INT96, millisecond or UTC
/// column does not: the writer widens or re-annotates it. Repetition is not
/// compared: the reader types every column nullable, so the writer declares it
/// OPTIONAL, while a copied REQUIRED chunk, which holds no definition levels, stays
/// REQUIRED, its values the same.
pub fn writesAsIs(e: parquet.SchemaElement) bool {
    if (!e.isLeaf() or e.repetition == .repeated) return false;
    const m = mapType((logical.basaltType(e) catch return false).sinkType()) catch return false;
    const w = leafElement(e.name, m);
    if (e.ty != w.ty) return false;
    if (w.ty == .fixed_len_byte_array and e.type_length != w.type_length) return false;
    return std.meta.eql(logical.meaning(e), logical.meaning(w));
}

/// The schema element `writeSchemaLeaf` writes for mapping `m`.
fn leafElement(name: []const u8, m: Mapping) parquet.SchemaElement {
    return .{
        .ty = m.phys,
        .type_length = m.type_length,
        .repetition = if (m.optional) .optional else .required,
        .name = name,
        .converted_type = m.converted,
        .scale = m.scale,
        .precision = m.precision,
        .logical_type = if (m.converted) |c| switch (c) {
            logical.conv_utf8 => .string,
            logical.conv_decimal => .{ .decimal = .{ .scale = m.scale orelse 0, .precision = m.precision orelse 18 } },
            logical.conv_date => .date,
            logical.conv_time_micros => .{ .time = .{ .adjusted_to_utc = false, .unit = .micros } },
            logical.conv_timestamp_micros => .{ .timestamp = .{ .adjusted_to_utc = m.utc, .unit = .micros } },
            logical.conv_int8, logical.conv_int16, logical.conv_int32 => .{ .integer = .{ .bit_width = @intCast(m.int_bits), .signed = true } },
            else => null,
        } else null,
    };
}

/// Narrowest two's-complement byte width that holds every `p`-digit decimal;
/// 16 at p = 38.
fn flbaLen(p: i32) i32 {
    var limit: i128 = 1;
    var k: i32 = 0;
    while (k < p) : (k += 1) limit *= 10;
    var n: i32 = 1;
    while (n < 16) : (n += 1) {
        const span: i128 = @as(i128, 1) << @intCast(8 * n - 1);
        if (span >= limit) return n;
    }
    return 16;
}

/// A chunk gives up its dictionary past either cap and is written PLAIN: 1 MiB is
/// Arrow's default dictionary page limit, and the entry cap holds 8-byte values to it.
pub const dict_max_entries = 1 << 17;

/// A fixed-width value's PLAIN bytes as the dictionary keys them, hashed with two
/// integer mixes: the default hash ran Wyhash over all 16 bytes of every value.
const FixedKey = struct {
    pub fn hash(_: FixedKey, k: u128) u64 {
        return keyhash.fmix64(@as(u64, @truncate(k)) ^ keyhash.fmix64(@truncate(k >> 64)));
    }
    pub fn eql(_: FixedKey, a: u128, b: u128) bool {
        return a == b;
    }
};
pub const dict_max_bytes = 1 << 20;

const PendingPage = struct {
    reps: []const u8,
    defs: []const u8,
    values: []const u8,
    rows: usize,
};

/// A chunk's or a column's MIN and MAX statistics, in `compareValues` order.
const Bounds = minmax.MinMax(minmax.ValueOrder, .poison);

const ColBuf = struct {
    values: List(u8),
    pages: List(PendingPage),
    defs: List(u8),
    reps: List(u8),
    present_def: u8 = 1,
    def_width: u8 = 1,
    rep_width: u8 = 0,
    run_reps: []const u8 = &.{},
    bit_buf: u8 = 0,
    bit_n: u3 = 0,
    nulls: i64 = 0,
    /// The chunk's bounds. Decimals compare as numbers, not mantissas: per-value
    /// scales once ranked `0.5` above `0.10`, wrote min > max, and readers pruned real
    /// rows. A NaN drops them, as the format leaves NaN out of min/max and a reader
    /// could then prune the rows `x > 5` matches.
    bounds: Bounds = .{},
    dict: std.StringHashMap(u32),
    dict_order: List([]const u8),
    /// A fixed-width column's dictionary: its PLAIN bytes (at most 16) as an integer
    /// key, and the entries back to back in `fixed_raw`, the dictionary page's body.
    fixed: std.HashMap(u128, u32, FixedKey, 80),
    fixed_raw: List(u8),
    dict_idx: List(u32),
    dict_ok: bool = false,
    dict_bytes: usize = 0,
    /// The chunk's size as PLAIN, whether its values sit in `values`, in sealed
    /// pages or in the dictionary: what the row group's byte cap counts.
    plain: usize = 0,
    /// Whether the column's type is dictionary-encoded at all; `dict_ok` starts each
    /// row group from it, since a dictionary is per chunk.
    dict_eligible: bool = false,

    fn init(a: std.mem.Allocator) ColBuf {
        return .{
            .values = List(u8).init(a),
            .pages = List(PendingPage).init(a),
            .defs = List(u8).init(a),
            .reps = List(u8).init(a),
            .dict = std.StringHashMap(u32).init(a),
            .dict_order = List([]const u8).init(a),
            .fixed = std.HashMap(u128, u32, FixedKey, 80).init(a),
            .fixed_raw = List(u8).init(a),
            .dict_idx = List(u32).init(a),
        };
    }

    /// A definition level, and the repetition level `run_reps` holds for it next when
    /// a nested leaf's run is being encoded, so the two stay paired as `spill` and
    /// `rebuildPlain` read them.
    inline fn pushDef(self: *ColBuf, d: u8) !void {
        self.defs.appendAssumeCapacity(d);
        if (self.run_reps.len > 0) {
            try self.reps.append(self.run_reps[0]);
            self.run_reps = self.run_reps[1..];
        }
    }

    fn sealPage(self: *ColBuf, arena: std.mem.Allocator) !void {
        if (self.defs.items.len == 0) return;
        try self.flushBits();
        try self.pages.append(.{
            .reps = try packLevels(arena, self.reps.items, self.rep_width),
            .defs = try packLevels(arena, self.defs.items, self.def_width),
            .values = try arena.dupe(u8, self.values.items),
            .rows = self.defs.items.len,
        });
        self.values.clearRetainingCapacity();
        self.defs.clearRetainingCapacity();
        self.reps.clearRetainingCapacity();
    }

    fn reset(self: *ColBuf) void {
        self.values.clearRetainingCapacity();
        self.pages.clearRetainingCapacity();
        self.defs.clearRetainingCapacity();
        self.reps.clearRetainingCapacity();
        self.bit_buf = 0;
        self.bit_n = 0;
        self.nulls = 0;
        self.bounds = .{};
        self.dict.clearRetainingCapacity();
        self.dict_order.clearRetainingCapacity();
        self.fixed.clearRetainingCapacity();
        self.fixed_raw.clearRetainingCapacity();
        self.dict_idx.clearRetainingCapacity();
        self.dict_bytes = 0;
        self.plain = 0;
        self.dict_ok = self.dict_eligible;
    }

    fn entries(self: *const ColBuf) usize {
        return self.dict_order.items.len + self.fixed.count();
    }

    /// Whether a new entry of `len` bytes would take the dictionary past a cap, or
    /// the column has shown it is mostly distinct: past 8192 values with over 80%
    /// distinct, a dictionary cannot beat PLAIN, and hashing every value on to the
    /// end of the row group only to find that out is what slowed the writer.
    fn dictFull(self: *const ColBuf, len: usize) bool {
        const n = self.dict_idx.items.len;
        return self.entries() >= dict_max_entries or self.dict_bytes + len > dict_max_bytes or
            (n >= 8192 and self.entries() * 5 > n * 4);
    }

    /// Records a fixed-width value, given as its PLAIN bytes, against the dictionary.
    /// Returns false, leaving it unrecorded, when it would take the dictionary past a cap.
    fn dictPutFixed(self: *ColBuf, v: []const u8) !bool {
        const key: u128 = switch (v.len) {
            4 => std.mem.readInt(u32, v[0..4], .little),
            8 => std.mem.readInt(u64, v[0..8], .little),
            else => blk: {
                var raw: [16]u8 = @splat(0);
                @memcpy(raw[0..v.len], v);
                break :blk std.mem.readInt(u128, &raw, .little);
            },
        };
        const gop = try self.fixed.getOrPut(key);
        if (!gop.found_existing) {
            if (self.dictFull(v.len)) {
                self.fixed.removeByPtr(gop.key_ptr);
                return false;
            }
            gop.value_ptr.* = @intCast(self.fixed.count() - 1);
            try self.fixed_raw.appendSlice(v);
            self.dict_bytes += v.len;
        }
        try self.dict_idx.append(gop.value_ptr.*);
        return true;
    }

    /// Records a byte-array value against the dictionary. Returns false, leaving it
    /// unrecorded, once the column has too many distinct values to be worth it.
    fn dictPut(self: *ColBuf, arena: std.mem.Allocator, v: []const u8) !bool {
        if (self.dict.get(v)) |ix| {
            try self.dict_idx.append(ix);
            return true;
        }
        if (self.dictFull(v.len)) return false;
        self.dict_bytes += v.len;
        const owned = try arena.dupe(u8, v);
        const ix: u32 = @intCast(self.dict_order.items.len);
        try self.dict.put(owned, ix);
        try self.dict_order.append(owned);
        try self.dict_idx.append(ix);
        return true;
    }

    /// A non-null fixed-width value, as its PLAIN bytes, after its definition level.
    fn putFixed(self: *ColBuf, arena: std.mem.Allocator, v: []const u8) !void {
        self.plain += v.len;
        if (self.dict_ok) {
            if (try self.dictPutFixed(v)) return;
            try self.spill(arena);
        }
        try self.values.appendSlice(v);
    }

    /// A non-null byte-array value after its definition level.
    fn putBytes(self: *ColBuf, arena: std.mem.Allocator, v: []const u8) !void {
        self.plain += 4 + v.len;
        if (self.dict_ok) {
            if (try self.dictPut(arena, v)) return;
            try self.spill(arena);
        }
        var len4: [4]u8 = undefined;
        std.mem.writeInt(u32, &len4, @intCast(v.len), .little);
        try self.values.ensureUnusedCapacity(4 + v.len);
        self.values.appendSliceAssumeCapacity(&len4);
        self.values.appendSliceAssumeCapacity(v);
    }

    /// Gives the dictionary up mid-chunk, for a value whose definition level is
    /// already appended but which the dictionary refused.
    fn spill(self: *ColBuf, arena: std.mem.Allocator) !void {
        const last = self.defs.pop().?;
        const last_rep = if (self.rep_width > 0) self.reps.pop() else null;
        try self.rebuildPlain(arena);
        self.defs.appendAssumeCapacity(last);
        if (last_rep) |r| self.reps.appendAssumeCapacity(r);
    }

    /// The values the dictionary holds, written out PLAIN in row order from
    /// `dict_idx` and sealed into pages as they pass `page_target_bytes`; the
    /// dictionary is then dropped for the rest of the chunk. The byte cap on a row
    /// group counts PLAIN bytes, so this never builds more than a group's worth.
    fn rebuildPlain(self: *ColBuf, arena: std.mem.Allocator) !void {
        self.dict_ok = false;
        const defs = try arena.dupe(u8, self.defs.items);
        const reps = try arena.dupe(u8, self.reps.items);
        self.defs.clearRetainingCapacity();
        self.reps.clearRetainingCapacity();
        const fixed_n = self.fixed.count();
        const w = if (fixed_n == 0) 0 else self.fixed_raw.items.len / fixed_n;
        var k: usize = 0;
        for (defs, 0..) |d, i| {
            if (reps.len > 0 and reps[i] == 0 and self.values.items.len >= page_target_bytes) try self.sealPage(arena);
            self.defs.appendAssumeCapacity(d);
            if (reps.len > 0) self.reps.appendAssumeCapacity(reps[i]);
            if (d != self.present_def) continue;
            const ix = self.dict_idx.items[k];
            k += 1;
            if (fixed_n == 0) {
                const v = self.dict_order.items[ix];
                var len4: [4]u8 = undefined;
                std.mem.writeInt(u32, &len4, @intCast(v.len), .little);
                try self.values.ensureUnusedCapacity(4 + v.len);
                self.values.appendSliceAssumeCapacity(&len4);
                self.values.appendSliceAssumeCapacity(v);
            } else try self.values.appendSlice(self.fixed_raw.items[ix * w ..][0..w]);
            if (reps.len == 0 and self.values.items.len >= page_target_bytes) try self.sealPage(arena);
        }
        self.dict.clearRetainingCapacity();
        self.dict_order.clearRetainingCapacity();
        self.fixed.clearRetainingCapacity();
        self.fixed_raw.clearRetainingCapacity();
        self.dict_idx.clearRetainingCapacity();
        self.dict_bytes = 0;
    }

    fn pushBit(self: *ColBuf, b: bool) !void {
        if (b) self.bit_buf |= @as(u8, 1) << self.bit_n;
        if (self.bit_n == 7) {
            self.plain += 1;
            try self.values.append(self.bit_buf);
            self.bit_buf = 0;
            self.bit_n = 0;
        } else self.bit_n += 1;
    }

    fn flushBits(self: *ColBuf) !void {
        if (self.bit_n != 0) {
            try self.values.append(self.bit_buf);
            self.bit_buf = 0;
            self.bit_n = 0;
        }
    }
};

fn ownOpt(arena: std.mem.Allocator, v: ?Value) !?Value {
    return if (v) |x| try x.own(arena) else null;
}

const ChunkMeta = struct {
    offset: i64,
    dict_offset: i64 = 0,
    dict: bool = false,
    /// A chunk's data pages' encoding when it has no dictionary.
    encoding: parquet.Encoding = .plain,
    num_values: i64,
    uncompressed: i64,
    compressed: i64,
    nulls: i64 = 0,
    min: ?Value = null,
    max: ?Value = null,
};

const RowGroupMeta = struct {
    chunks: []ChunkMeta,
    num_rows: i64,
    total_byte_size: i64,
};

pub const parquet_content_type = "application/vnd.apache.parquet";

pub const Writer = struct {
    arena: std.mem.Allocator,
    scratch: std.heap.ArenaAllocator,
    scratch_live: bool = true,
    col_mem: ?*std.heap.ArenaAllocator = null,
    owner: ?*Writer = null,
    own_mem: ?*std.heap.ArenaAllocator = null,
    pool: std.ArrayListUnmanaged(*std.heap.ArenaAllocator) = .empty,
    pool_mu: std.Thread.Mutex = .{},
    out: *Output,
    schema: types.Schema,
    maps: []Mapping,
    lays: []const Lay,
    paths: []const []const []const u8,
    compression: codec.Codec,
    /// Set after `open`, as `field_ids` is; an encoder `openEncoder` opens takes it.
    encodings: Encodings = .auto,
    cols: []ColBuf,
    rows: usize = 0,
    total_rows: i64 = 0,
    offset: i64 = 0,
    groups: List(RowGroupMeta),
    group_rows: usize = row_group_rows,
    group_bytes: usize = row_group_bytes,
    field_ids: ?*const std.StringHashMapUnmanaged(i32) = null,
    /// Each schema element's field id in the order the footer lists them (the
    /// root left out, a list's `list` and a map's `key_value` groups included),
    /// null where it has none: an Iceberg table's, whose names repeat across
    /// structs. When set it is used in place of `field_ids`.
    element_ids: ?[]const ?i32 = null,

    pub const isPath = pqdecode.Reader.isPath;

    /// `.append` is refused here as well as in the plan layer, so a caller that
    /// forgets the check fails loudly instead of truncating the file. An object
    /// URL must never reach the filesystem: `az://` once became a local `az:` dir.
    pub fn open(
        plan_arena: std.mem.Allocator,
        path: []const u8,
        schema: types.Schema,
        compression: codec.Codec,
        mode: driver.FileMode,
    ) !*Writer {
        return openPhysical(plan_arena, path, schema, compression, mode, &.{});
    }

    /// `open` with each column's `Physical` layout, by position; columns past
    /// `phys` take their type's.
    pub fn openPhysical(
        plan_arena: std.mem.Allocator,
        path: []const u8,
        schema: types.Schema,
        compression: codec.Codec,
        mode: driver.FileMode,
        phys: []const Physical,
    ) !*Writer {
        if (mode == .append) return Error.AppendNotSupported;
        if (!codec.canCompress(compression)) return codec.Error.UnsupportedCodec;
        const mem = try plan_arena.create(std.heap.ArenaAllocator);
        mem.* = std.heap.ArenaAllocator.init(pagecache.process);
        errdefer mem.deinit();
        const arena = mem.allocator();
        const plan = try planColumns(arena, schema, phys);
        const cols = try newCols(arena, arena, plan);

        const self = try plan_arena.create(Writer);
        self.* = .{
            .arena = arena,
            .scratch = std.heap.ArenaAllocator.init(pagecache.process),
            .out = undefined,
            .schema = schema,
            .maps = plan.maps,
            .lays = plan.lays,
            .paths = plan.paths,
            .compression = compression,
            .cols = cols,
            .groups = List(RowGroupMeta).init(arena),
            .own_mem = mem,
        };
        self.out = try Output.open(arena, path, parquet_content_type, .truncate);
        errdefer self.out.abort();
        try self.emit(parquet.magic);
        return self;
    }

    /// A writer of `schema`'s columns that writes no file: its units (`openUnit`),
    /// encoded on the lanes that read their rows, go into the files of a writer of
    /// the same columns by its `takeUnit`, so a sink that rolls from file to file
    /// still has its row groups encoded in parallel. `abort` frees it.
    pub fn openModel(plan_arena: std.mem.Allocator, schema: types.Schema, compression: codec.Codec, phys: []const Physical) !*Writer {
        if (!codec.canCompress(compression)) return codec.Error.UnsupportedCodec;
        const mem = try plan_arena.create(std.heap.ArenaAllocator);
        mem.* = std.heap.ArenaAllocator.init(pagecache.process);
        errdefer mem.deinit();
        const arena = mem.allocator();
        const plan = try planColumns(arena, schema, phys);
        const self = try plan_arena.create(Writer);
        self.* = .{
            .arena = arena,
            .scratch = std.heap.ArenaAllocator.init(pagecache.process),
            .out = try Output.openMemory(arena),
            .schema = schema,
            .maps = plan.maps,
            .lays = plan.lays,
            .paths = plan.paths,
            .compression = compression,
            .cols = try newCols(arena, arena, plan),
            .groups = List(RowGroupMeta).init(arena),
            .own_mem = mem,
        };
        return self;
    }

    /// Unit `u`, sealed, written after everything this writer holds: a unit another
    /// writer of the same columns opened (`openModel`'s), its row groups placed as
    /// its own `commit` would place them in the writer that opened it.
    pub fn takeUnit(self: *Writer, u: driver.UnitEncoder) !void {
        const ue: *UnitEnc = @ptrCast(@alignCast(u.ptr));
        if (ue.enc) |e| return self.appendEncoded(e);
        for (ue.held.items) |b| try self.writeBatch(ue.arena, b);
    }

    fn emit(self: *Writer, bytes: []const u8) !void {
        self.out.writer().writeAll(bytes) catch |e| return self.out.specific(e);
        self.offset += @intCast(bytes.len);
    }

    /// Column at a time over spans of the batch: a span ends at `group_rows`, or
    /// where the batch's bytes per row say `group_bytes` is reached, and each column
    /// encodes its rows of it in slices of `slice_rows`, after each of which a PLAIN
    /// column past `page_target_bytes` seals a page. A group that reached either cap
    /// is flushed after the span. A batch whose rows are uneven can overshoot the
    /// byte cap by up to the span, bytes the batch itself already holds.
    pub fn writeBatch(self: *Writer, arena: std.mem.Allocator, batch: Batch) !void {
        _ = arena;
        if (batch.len == 0) return;
        const sa = self.scratch.allocator();
        const row_bytes = @max(1, batch.heapBytes() / batch.len);
        var start: usize = 0;
        while (start < batch.len) {
            const room = self.group_bytes -| self.bufferedBytes();
            const end = start + @max(1, @min(room / row_bytes, self.group_rows - self.rows, batch.len - start));
            for (batch.columns, self.lays, self.schema.fields) |col, lay, f| {
                self.writeSpan(sa, col, lay, start, end) catch |e| {
                    if (e == Error.DecimalDropsDigits) return decimal_ops.dropsDigitsFailure(f.name, f.ty);
                    return e;
                };
            }
            self.rows += end - start;
            self.total_rows += @intCast(end - start);
            start = end;
            if (self.rows >= self.group_rows or self.bufferedBytes() >= self.group_bytes) try self.flushRowGroup();
        }
    }

    fn writeSpan(self: *Writer, sa: std.mem.Allocator, col: column.Column, lay: Lay, start: usize, end: usize) !void {
        if (lay.shape) |sh| return self.shredRows(sa, sh, lay, col, start, end);
        const cb = &self.cols[lay.first];
        const m = self.maps[lay.first];
        var lo = start;
        while (lo < end) {
            const hi = @min(end, lo + slice_rows);
            try encodeSlice(cb, sa, m, col, lo, hi);
            if (!cb.dict_ok and cb.values.items.len >= page_target_bytes) try cb.sealPage(sa);
            lo = hi;
        }
    }

    /// Rows `lo..hi` of nested column `col` shredded into its leaves, a leaf at a
    /// time (`LeafWalk`) over slices of `slice_rows`: a leaf past
    /// `page_target_bytes` seals its page between slices, so no row spans two pages.
    fn shredRows(self: *Writer, sa: std.mem.Allocator, sh: *const shape.Shape, lay: Lay, col: column.Column, lo: usize, hi: usize) !void {
        for (sh.chains, self.cols[lay.first..][0..lay.n], self.maps[lay.first..][0..lay.n]) |chain, *cb, m| {
            var w = LeafWalk{ .cb = cb, .sa = sa, .m = m, .chain = chain };
            var at = lo;
            while (at < hi) {
                const end = @min(hi, at + slice_rows);
                for (at..end) |r| try w.rowAt(0, col, r, 0);
                try w.flush();
                if (!cb.dict_ok and cb.values.items.len >= page_target_bytes) try cb.sealPage(sa);
                at = end;
            }
        }
    }

    fn bufferedBytes(self: *const Writer) usize {
        var n: usize = 0;
        for (self.cols) |cb| n += cb.plain;
        return n;
    }

    fn flushRowGroup(self: *Writer) !void {
        if (self.rows == 0) return;
        const chunks = try self.arena.alloc(ChunkMeta, self.cols.len);
        const sa = self.scratch.allocator();
        var group_bytes: i64 = 0;

        for (self.cols, chunks, self.maps) |*cb, *cm, m| {
            const held = try self.dictChoice(cb, m);
            if (held == .rle_dictionary) {
                cm.* = try self.writeDictChunk(cb, m);
                group_bytes += cm.uncompressed;
                cb.reset();
                continue;
            }
            if (cb.dict_ok) try cb.rebuildPlain(sa);
            try cb.sealPage(sa);
            const pick = if (held) |e| Pick{ .encoding = e } else try self.pagesChoice(sa, cb, m);

            const start = self.offset;
            var values: i64 = 0;
            var uncompressed: i64 = 0;
            var compressed: i64 = 0;

            for (cb.pages.items, 0..) |pgm, i| {
                var body = List(u8).init(sa);
                try appendLevels(&body, pgm.reps, cb.rep_width);
                try appendLevels(&body, pgm.defs, cb.def_width);
                if (i == 0 and pick.first != null)
                    try body.appendSlice(pick.first.?)
                else
                    try appendValues(sa, &body, pick.encoding, m.phys, pgm.values);

                const raw = body.items;
                const packed_body = try codec.compress(sa, self.compression, raw);
                var hdr = List(u8).init(sa);
                try writePageHeader(&hdr, pick.encoding, raw.len, packed_body.len, pgm.rows, std.hash.Crc32.hash(packed_body));
                try self.emit(hdr.items);
                try self.emit(packed_body);

                values += @intCast(pgm.rows);
                uncompressed += @intCast(hdr.items.len + raw.len);
                compressed += @intCast(hdr.items.len + packed_body.len);
            }

            cm.* = .{
                .offset = start,
                .num_values = values,
                .uncompressed = uncompressed,
                .compressed = compressed,
                .nulls = cb.nulls,
                .min = try ownOpt(self.arena, cb.bounds.min),
                .max = try ownOpt(self.arena, cb.bounds.max),
                .encoding = pick.encoding,
            };
            group_bytes += uncompressed;
            cb.reset();
        }

        try self.groups.append(.{
            .chunks = chunks,
            .num_rows = @intCast(self.rows),
            .total_byte_size = group_bytes,
        });
        self.rows = 0;
        _ = self.scratch.reset(.retain_capacity);
    }

    /// How a chunk still holding its dictionary is written, by encoded size before
    /// the page codec over the whole chunk: as that dictionary where it is smaller
    /// than PLAIN; but an INT32 or INT64 chunk under `encodings = 'auto'` also has its
    /// values, read back through the dictionary in row order, DELTA_BINARY_PACKED,
    /// which wins where it is smaller than both (sorted or clustered keys), and PLAIN
    /// where neither is. Null leaves the choice to `pagesChoice`.
    fn dictChoice(self: *const Writer, cb: *const ColBuf, m: Mapping) !?parquet.Encoding {
        if (!cb.dict_ok or cb.entries() == 0) return null;
        const dict = dictSize(cb, m);
        if (self.encodings == .auto and (m.phys == .int32 or m.phys == .int64)) {
            const delta = switch (m.phys) {
                .int32 => try dictDeltaLen(i32, cb),
                else => try dictDeltaLen(i64, cb),
            };
            if (delta < @min(dict, cb.plain)) return .delta_binary_packed;
            return if (dict < cb.plain) .rle_dictionary else .plain;
        }
        return if (dict < cb.plain) .rle_dictionary else null;
    }

    /// How a chunk of PLAIN pages is written under `encodings = 'auto'`, chosen once
    /// from its first page by encoded size before the page codec: INT32 and INT64
    /// values DELTA_BINARY_PACKED where that is smaller than PLAIN; BYTE_ARRAY values
    /// DELTA_LENGTH_BYTE_ARRAY where that is, or DELTA_BYTE_ARRAY where shared
    /// prefixes take it to three quarters of that or less, as rebuilding each value
    /// from the one before costs a reader more than slicing it out. Any other type,
    /// and `encodings = 'plain'`, stays PLAIN. The first page's values come encoded
    /// with the choice, so they are not encoded twice.
    fn pagesChoice(self: *const Writer, sa: std.mem.Allocator, cb: *const ColBuf, m: Mapping) !Pick {
        if (self.encodings == .plain or cb.pages.items.len == 0) return .{};
        const page = cb.pages.items[0].values;
        switch (m.phys) {
            .int32, .int64 => {
                var d = List(u8).init(sa);
                try appendValues(sa, &d, .delta_binary_packed, m.phys, page);
                return if (d.items.len < page.len) .{ .encoding = .delta_binary_packed, .first = d.items } else .{};
            },
            .byte_array => {
                const vals = try plainByteArrays(sa, page);
                var lens = List(u8).init(sa);
                try encoding.encodeDeltaLengthByteArray(sa, &lens, vals);
                var prefixed = List(u8).init(sa);
                try encoding.encodeDeltaByteArray(sa, &prefixed, vals);
                if (prefixed.items.len < page.len and prefixed.items.len * 4 <= lens.items.len * 3)
                    return .{ .encoding = .delta_byte_array, .first = prefixed.items };
                return if (lens.items.len < page.len) .{ .encoding = .delta_length_byte_array, .first = lens.items } else .{};
            },
            else => return .{},
        }
    }

    fn writeDictChunk(self: *Writer, cb: *ColBuf, m: Mapping) !ChunkMeta {
        const sa = self.scratch.allocator();
        const start = self.offset;
        var uncompressed: i64 = 0;
        var compressed: i64 = 0;

        var dict_body = List(u8).init(sa);
        if (m.phys == .byte_array) {
            for (cb.dict_order.items) |v| {
                var len4: [4]u8 = undefined;
                std.mem.writeInt(u32, &len4, @intCast(v.len), .little);
                try dict_body.appendSlice(&len4);
                try dict_body.appendSlice(v);
            }
        } else try dict_body.appendSlice(cb.fixed_raw.items);
        const dict_packed = try codec.compress(sa, self.compression, dict_body.items);
        var dhdr = List(u8).init(sa);
        try writeDictPageHeader(&dhdr, dict_body.items.len, dict_packed.len, cb.entries(), std.hash.Crc32.hash(dict_packed));
        try self.emit(dhdr.items);
        try self.emit(dict_packed);
        uncompressed += @intCast(dhdr.items.len + dict_body.items.len);
        compressed += @intCast(dhdr.items.len + dict_packed.len);

        const data_start = self.offset;

        var body = List(u8).init(sa);
        try appendLevels(&body, try packLevels(sa, cb.reps.items, cb.rep_width), cb.rep_width);
        try appendLevels(&body, try packLevels(sa, cb.defs.items, cb.def_width), cb.def_width);
        const width = indexWidth(cb.entries());
        try body.append(width);
        try packRleIndices(&body, cb.dict_idx.items, width);

        const packed_body = try codec.compress(sa, self.compression, body.items);
        var hdr = List(u8).init(sa);
        try writePageHeader(&hdr, .rle_dictionary, body.items.len, packed_body.len, cb.defs.items.len, std.hash.Crc32.hash(packed_body));
        try self.emit(hdr.items);
        try self.emit(packed_body);
        uncompressed += @intCast(hdr.items.len + body.items.len);
        compressed += @intCast(hdr.items.len + packed_body.len);

        return .{
            .offset = data_start,
            .dict_offset = start,
            .num_values = @intCast(cb.defs.items.len),
            .uncompressed = uncompressed,
            .compressed = compressed,
            .nulls = cb.nulls,
            .min = try ownOpt(self.arena, cb.bounds.min),
            .max = try ownOpt(self.arena, cb.bounds.max),
            .dict = true,
        };
    }

    pub fn close(self: *Writer) !void {
        _ = try self.finish(null);
    }

    pub const ColumnStats = struct {
        nulls: i64 = 0,
        min: ?Value = null,
        max: ?Value = null,
        bounded: bool = true,
        path: []const []const u8 = &.{},
        leaf: u32 = 0,
        leaves: []ColumnStats = &.{},
    };

    pub const Summary = struct { rows: i64, bytes: u64, columns: []ColumnStats };

    /// `close`, returning the file's row count, size and per-column statistics,
    /// copied into `out`.
    /// The Parquet field id a schema element named `name` takes (`field_ids`, a
    /// column-mapped Delta table's), null for none.
    fn fieldId(self: *const Writer, name: []const u8) ?i32 {
        const m = self.field_ids orelse return null;
        return m.get(name);
    }

    /// The field id of the footer's element `at` (from 0, the root left out), named
    /// `name`: `element_ids`' when set, else `fieldId`'s.
    fn elementId(self: *const Writer, at: usize, name: []const u8) ?i32 {
        if (self.element_ids) |ids| return if (at < ids.len) ids[at] else null;
        return self.fieldId(name);
    }

    pub fn closeSummary(self: *Writer, out: std.mem.Allocator) !Summary {
        return (try self.finish(out)).?;
    }

    fn summarize(self: *Writer, out: std.mem.Allocator) !Summary {
        const cols = try out.alloc(ColumnStats, self.lays.len);
        for (cols, self.lays) |*c, lay| {
            c.* = .{};
            const sh = lay.shape orelse {
                try self.foldStats(out, c, lay.first);
                continue;
            };
            c.bounded = false;
            var leaves = std.ArrayList(ColumnStats).empty;
            for (sh.leaves, sh.paths, 0..) |l, path, j| {
                if (l.rep != 0) continue;
                var ls = ColumnStats{ .path = try out.dupe([]const u8, path[1..]), .leaf = @intCast(j) };
                try self.foldStats(out, &ls, lay.first + j);
                try leaves.append(out, ls);
            }
            c.leaves = leaves.items;
        }
        return .{ .rows = self.total_rows, .bytes = @intCast(self.offset), .columns = cols };
    }

    /// Leaf `k`'s chunks folded into `c`: their nulls summed, their bounds widened.
    fn foldStats(self: *Writer, out: std.mem.Allocator, c: *ColumnStats, k: usize) !void {
        var span = Bounds{ .min = c.min, .max = c.max };
        for (self.groups.items) |g| {
            const ch = g.chunks[k];
            c.nulls += ch.nulls;
            if (ch.num_values - ch.nulls == 0) continue;
            const mn = ch.min orelse {
                c.bounded = false;
                continue;
            };
            const mx = ch.max orelse {
                c.bounded = false;
                continue;
            };
            try span.widen(out, mn, mx);
        }
        c.min = span.min;
        c.max = span.max;
        if (!c.bounded) {
            c.min = null;
            c.max = null;
        }
    }

    fn finish(self: *Writer, out: ?std.mem.Allocator) !?Summary {
        try self.flushRowGroup();
        self.freeScratch();

        var footer = List(u8).init(self.arena);
        try self.writeFileMetaData(&footer);
        try self.emit(footer.items);

        var len4: [4]u8 = undefined;
        std.mem.writeInt(u32, &len4, @intCast(footer.items.len), .little);
        try self.emit(&len4);
        try self.emit(parquet.magic);

        try self.out.finish();
        const sum = if (out) |a| try self.summarize(a) else null;
        self.freeOwn();
        return sum;
    }

    fn freeOwn(self: *Writer) void {
        if (self.own_mem) |m| {
            m.deinit();
            self.own_mem = null;
        }
    }

    /// Once only: `abort` may follow a `close` that failed after freeing it.
    fn freeScratch(self: *Writer) void {
        if (!self.scratch_live) return;
        self.scratch.deinit();
        self.scratch_live = false;
        if (self.col_mem) |cm| {
            self.owner.?.giveColMem(cm);
            self.col_mem = null;
        }
        for (self.pool.items) |cm| {
            cm.deinit();
            platform.gpa.destroy(cm);
        }
        self.pool.deinit(platform.gpa);
        self.pool = .empty;
    }

    pub fn abort(self: *Writer) void {
        self.freeScratch();
        self.out.abort();
        self.freeOwn();
    }

    fn writeFileMetaData(self: *Writer, out: *List(u8)) !void {
        var w = thrift.Writer.init(out);
        try w.structBegin();
        try w.writeI32(1, 1);
        var elements: usize = 1;
        for (self.lays) |lay| elements += if (lay.shape) |sh| sh.elements.len else 1;
        try w.listBegin(2, .@"struct", elements);
        try writeSchemaRoot(&w, self.schema.fields.len);
        var at: usize = 0;
        for (self.schema.fields, self.lays) |f, lay| {
            const sh = lay.shape orelse {
                try writeSchemaLeaf(&w, leafElement(f.name, self.maps[lay.first]), self.elementId(at, f.name));
                at += 1;
                continue;
            };
            var leaf = lay.first;
            for (sh.elements) |e| {
                defer at += 1;
                if (e.num_children > 0) {
                    try writeSchemaGroup(&w, e, self.elementId(at, e.name));
                    continue;
                }
                try writeSchemaLeaf(&w, leafElement(e.name, self.maps[leaf]), self.elementId(at, e.name));
                leaf += 1;
            }
        }

        try w.writeI64(3, self.total_rows);
        try w.listBegin(4, .@"struct", self.groups.items.len);
        for (self.groups.items) |g| try self.writeRowGroup(&w, g);
        try w.writeBinary(6, "basalt version " ++ @import("build_options").version);
        try w.listBegin(7, .@"struct", self.cols.len);
        for (self.cols) |_| {
            try w.structBegin();
            try w.fieldBegin(.@"struct", 1);
            try w.structBegin();
            try w.structEnd();
            try w.structEnd();
        }
        try w.structEnd();
    }

    fn writeRowGroup(self: *Writer, w: *thrift.Writer, g: RowGroupMeta) !void {
        try w.structBegin();
        try w.listBegin(1, .@"struct", g.chunks.len);
        for (g.chunks, self.paths, self.maps) |c, path, m| {
            try w.structBegin();
            try w.writeI64(2, c.offset);
            try w.fieldBegin(.@"struct", 3);
            try w.structBegin();
            try w.writeI32(1, @intFromEnum(m.phys));
            try w.listBegin(2, .i32, 1);
            try w.writeZigZag(@intFromEnum(if (c.dict) parquet.Encoding.rle_dictionary else c.encoding));
            try w.listBegin(3, .binary, path.len);
            for (path) |part| {
                try w.writeVarint(part.len);
                try w.out.appendSlice(part);
            }
            try w.writeI32(4, @intFromEnum(self.compression));
            try w.writeI64(5, c.num_values);
            try w.writeI64(6, c.uncompressed);
            try w.writeI64(7, c.compressed);
            try w.writeI64(9, c.offset);
            if (c.dict) try w.writeI64(11, c.dict_offset);
            try writeStatistics(w, self.arena, m, c);
            try w.structEnd();
            try w.structEnd();
        }
        try w.writeI64(2, g.total_byte_size);
        try w.writeI64(3, g.num_rows);
        try w.structEnd();
    }

    pub fn sink(self: *Writer) driver.Sink {
        return .{ .ptr = self, .vtable = &sink_vtable };
    }

    /// The rows a parallel run's unit should hold: a row group's, twice what a unit
    /// waits for before it encodes on its lane rather than on the writer's thread.
    pub const unit_rows = row_group_rows;

    pub fn openUnit(self: *Writer, arena: std.mem.Allocator) !driver.UnitEncoder {
        const u = try arena.create(UnitEnc);
        u.* = .{ .parent = self, .arena = arena, .held = List(Batch).init(arena) };
        return .{ .ptr = u, .vtable = &UnitEnc.vtable };
    }

    fn openEncoder(self: *Writer, arena: std.mem.Allocator) !*Writer {
        const col_mem = try self.takeColMem();
        errdefer self.giveColMem(col_mem);
        const cols = try newCols(arena, col_mem.allocator(), .{ .maps = self.maps, .lays = self.lays, .paths = self.paths });
        const out = try Output.openMemory(arena);
        const e = try arena.create(Writer);
        e.* = .{
            .arena = arena,
            .scratch = std.heap.ArenaAllocator.init(pagecache.process),
            .out = out,
            .schema = self.schema,
            .maps = self.maps,
            .lays = self.lays,
            .paths = self.paths,
            .compression = self.compression,
            .encodings = self.encodings,
            .cols = cols,
            .groups = List(RowGroupMeta).init(arena),
            .group_rows = unit_group_rows,
            .group_bytes = self.group_bytes,
            .col_mem = col_mem,
            .owner = self,
        };
        return e;
    }

    /// A reset arena for an encoder's column buffers, one a lane released when it
    /// sealed its unit if there is one, so its pages are already faulted in.
    fn takeColMem(self: *Writer) !*std.heap.ArenaAllocator {
        self.pool_mu.lock();
        defer self.pool_mu.unlock();
        if (self.pool.pop()) |cm| return cm;
        const cm = try platform.gpa.create(std.heap.ArenaAllocator);
        cm.* = std.heap.ArenaAllocator.init(pagecache.process);
        return cm;
    }

    fn giveColMem(self: *Writer, cm: *std.heap.ArenaAllocator) void {
        _ = cm.reset(.retain_capacity);
        self.pool_mu.lock();
        defer self.pool_mu.unlock();
        self.pool.append(platform.gpa, cm) catch {
            cm.deinit();
            platform.gpa.destroy(cm);
        };
    }

    /// Place an encoder's row groups after everything written so far. Rows this
    /// writer still buffers came first, so they are flushed as a group of their own.
    fn appendEncoded(self: *Writer, enc: *Writer) !void {
        try self.flushRowGroup();
        const base = self.offset;
        try self.emit(enc.out.written());
        for (enc.groups.items) |g| {
            const chunks = try self.arena.alloc(ChunkMeta, g.chunks.len);
            for (g.chunks, chunks) |c, *o| {
                o.* = c;
                o.offset += base;
                if (c.dict) o.dict_offset += base;
                o.min = try ownOpt(self.arena, c.min);
                o.max = try ownOpt(self.arena, c.max);
            }
            try self.groups.append(.{ .chunks = chunks, .num_rows = g.num_rows, .total_byte_size = g.total_byte_size });
            self.total_rows += g.num_rows;
        }
    }
};

const unit_group_rows = 4 * row_group_rows;

const unit_min_rows = row_group_rows / 2;

const UnitEnc = struct {
    parent: *Writer,
    arena: std.mem.Allocator,
    held: List(Batch),
    held_rows: usize = 0,
    held_bytes: usize = 0,
    enc: ?*Writer = null,

    /// Batches are held until there is half a row group of them, by rows or bytes,
    /// so a small unit goes to the writer whole instead of as a group of its own.
    fn write(self: *UnitEnc, b: Batch) !void {
        if (self.enc) |e| return e.writeBatch(self.arena, b);
        try self.held.append(try b.deepCopy(self.arena));
        self.held_rows += b.len;
        self.held_bytes += b.heapBytes();
        if (self.held_rows < unit_min_rows and self.held_bytes < self.parent.group_bytes / 2) return;
        const e = try self.parent.openEncoder(self.arena);
        self.enc = e;
        for (self.held.items) |hb| try e.writeBatch(self.arena, hb);
        self.held.clearRetainingCapacity();
    }

    fn seal(self: *UnitEnc) !void {
        const e = self.enc orelse return;
        defer e.freeScratch();
        try e.flushRowGroup();
    }

    fn commit(self: *UnitEnc) !void {
        if (self.enc) |e| return self.parent.appendEncoded(e);
        for (self.held.items) |b| try self.parent.writeBatch(self.arena, b);
    }

    fn discard(self: *UnitEnc) void {
        if (self.enc) |e| e.freeScratch();
    }

    const vtable = driver.UnitEncoder.VTable{
        .write = struct {
            fn f(p: *anyopaque, _: std.mem.Allocator, b: Batch) anyerror!void {
                return @as(*UnitEnc, @ptrCast(@alignCast(p))).write(b);
            }
        }.f,
        .seal = struct {
            fn f(p: *anyopaque) anyerror!void {
                return @as(*UnitEnc, @ptrCast(@alignCast(p))).seal();
            }
        }.f,
        .commit = struct {
            fn f(p: *anyopaque) anyerror!void {
                return @as(*UnitEnc, @ptrCast(@alignCast(p))).commit();
            }
        }.f,
        .discard = struct {
            fn f(p: *anyopaque) void {
                @as(*UnitEnc, @ptrCast(@alignCast(p))).discard();
            }
        }.f,
    };
};

/// `Statistics` (ColumnMetaData field 12): `min_value`/`max_value` and `null_count`;
/// legacy `min`/`max` are omitted. parquet.thrift puts max before min in both
/// pairs (fields 5 and 6); swapping them inverts every reader's row-group filter.
fn writeStatistics(w: *thrift.Writer, arena: std.mem.Allocator, m: Mapping, c: ChunkMeta) !void {
    try w.fieldBegin(.@"struct", 12);
    try w.structBegin();
    try w.writeI64(3, c.nulls);
    if (c.max) |mx| {
        if (try statBytes(arena, m, mx)) |b| try w.writeBinary(5, b);
    }
    if (c.min) |mn| {
        if (try statBytes(arena, m, mn)) |b| try w.writeBinary(6, b);
    }
    try w.structEnd();
}

/// PLAIN-encoded, but without the length prefix a byte-array page carries,
/// since the thrift binary field already has one.
fn statBytes(arena: std.mem.Allocator, m: Mapping, v: Value) !?[]const u8 {
    switch (m.phys) {
        .byte_array => return switch (v) {
            .string => |x| x,
            .bytes => |x| x,
            else => null,
        },
        .fixed_len_byte_array => if (m.type_length == null or (v != .decimal and v != .int)) return null,
        else => {},
    }
    var buf: [16]u8 = undefined;
    return try arena.dupe(u8, try plainFixed(&buf, m, v));
}

fn writeSchemaRoot(w: *thrift.Writer, children: usize) !void {
    try w.structBegin();
    try w.writeBinary(4, "basalt_schema");
    try w.writeI32(5, @intCast(children));
    try w.structEnd();
}

/// A nested column's group element: its repetition, children, and for a list or a
/// map the converted and logical type that name it so.
fn writeSchemaGroup(w: *thrift.Writer, e: parquet.SchemaElement, id: ?i32) !void {
    try w.structBegin();
    try w.writeI32(3, @intFromEnum(e.repetition orelse .required));
    try w.writeBinary(4, e.name);
    try w.writeI32(5, e.num_children);
    if (e.converted_type) |c| try w.writeI32(6, c);
    if (id) |x| try w.writeI32(9, x);
    if (e.converted_type) |c| {
        try w.fieldBegin(.@"struct", 10);
        try w.structBegin();
        try emptyVariant(w, if (c == logical.conv_list) 3 else 2);
        try w.structEnd();
    }
    try w.structEnd();
}

fn writeSchemaLeaf(w: *thrift.Writer, e: parquet.SchemaElement, id: ?i32) !void {
    try w.structBegin();
    try w.writeI32(1, @intFromEnum(e.ty.?));
    if (e.type_length) |n| try w.writeI32(2, n);
    try w.writeI32(3, @intFromEnum(e.repetition.?));
    try w.writeBinary(4, e.name);
    if (e.converted_type) |c| try w.writeI32(6, c);
    if (e.scale) |s| try w.writeI32(7, s);
    if (e.precision) |p| try w.writeI32(8, p);
    if (id) |x| try w.writeI32(9, x);
    if (e.logical_type) |lt| try writeLogicalType(w, lt);
    try w.structEnd();
}

/// `LogicalType` (SchemaElement field 10), emitted beside ConvertedType so old and
/// new readers agree; it alone carries a timestamp's unit and UTC flag. The writer
/// counts time in micros.
fn writeLogicalType(w: *thrift.Writer, lt: parquet.LogicalType) !void {
    try w.fieldBegin(.@"struct", 10);
    try w.structBegin();
    switch (lt) {
        .string => try emptyVariant(w, 1),
        .decimal => |d| {
            try w.fieldBegin(.@"struct", 5);
            try w.structBegin();
            try w.writeI32(1, d.scale);
            try w.writeI32(2, d.precision);
            try w.structEnd();
        },
        .date => try emptyVariant(w, 6),
        .time => |tt| try timeVariant(w, 7, tt.adjusted_to_utc),
        .timestamp => |tt| try timeVariant(w, 8, tt.adjusted_to_utc),
        .integer => |it| {
            try w.fieldBegin(.@"struct", 10);
            try w.structBegin();
            try w.fieldBegin(.byte, 1);
            try w.out.append(@bitCast(it.bit_width));
            try w.writeBool(2, it.signed);
            try w.structEnd();
        },
        else => {},
    }
    try w.structEnd();
}

fn emptyVariant(w: *thrift.Writer, id: i16) !void {
    try w.fieldBegin(.@"struct", id);
    try w.structBegin();
    try w.structEnd();
}

fn timeVariant(w: *thrift.Writer, id: i16, utc: bool) !void {
    try w.fieldBegin(.@"struct", id);
    try w.structBegin();
    try w.writeBool(1, utc);
    try w.fieldBegin(.@"struct", 2);
    try w.structBegin();
    try emptyVariant(w, 2);
    try w.structEnd();
    try w.structEnd();
}

/// A V1 data page's header, its values in `enc` and its levels RLE.
fn writePageHeader(
    out: *List(u8),
    enc: parquet.Encoding,
    uncompressed: usize,
    compressed: usize,
    values: usize,
    crc: u32,
) !void {
    var w = thrift.Writer.init(out);
    try w.structBegin();
    try w.writeI32(1, @intFromEnum(parquet.PageType.data_page));
    try w.writeI32(2, @intCast(uncompressed));
    try w.writeI32(3, @intCast(compressed));
    try w.writeI32(4, @bitCast(crc));
    try w.fieldBegin(.@"struct", 5);
    try w.structBegin();
    try w.writeI32(1, @intCast(values));
    try w.writeI32(2, @intFromEnum(enc));
    try w.writeI32(3, @intFromEnum(parquet.Encoding.rle));
    try w.writeI32(4, @intFromEnum(parquet.Encoding.rle));
    try w.structEnd();
    try w.structEnd();
}

/// Repetition or definition levels as an RLE/bit-packed hybrid of `width` bits,
/// with no width byte, as a data page holds them; nothing at width 0, a column
/// whose levels are all zero, which a page leaves out. A column without nulls is a
/// single run.
fn packLevels(arena: std.mem.Allocator, levels: []const u8, width: u8) ![]u8 {
    if (width == 0) return &.{};
    var out = List(u8).init(arena);
    try encodeHybrid(u8, &out, levels, width);
    return out.toOwnedSlice();
}

/// Packed levels as a V1 data page holds them, their byte length first; nothing
/// for a column whose levels a page leaves out (`width` 0).
fn appendLevels(body: *List(u8), levels: []const u8, width: u8) !void {
    if (width == 0) return;
    var len4: [4]u8 = undefined;
    std.mem.writeInt(u32, &len4, @intCast(levels.len), .little);
    try body.appendSlice(&len4);
    try body.appendSlice(levels);
}

/// The bits a level up to `max` takes.
fn levelWidth(max: u32) u8 {
    return if (max == 0) 0 else @intCast(32 - @clz(max));
}

/// The RLE/bit-packed hybrid: a run of at least eight equal values is one RLE run,
/// anything else is bit-packed in groups of eight. A packed stretch ends on a group
/// boundary, borrowing values from the run that follows if need be, so that only
/// the stream's last group is ever padded.
fn encodeHybrid(comptime T: type, out: *List(u8), vals: []const T, width: u8) !void {
    const n = vals.len;
    var i: usize = 0;
    while (i < n) {
        const run = runLen(T, vals, i);
        if (run >= 8) {
            try varint.write(out, @as(u64, run) << 1);
            var v: u64 = vals[i];
            var k: usize = 0;
            while (k < (@as(usize, width) + 7) / 8) : (k += 1) {
                try out.append(@intCast(v & 0xFF));
                v >>= 8;
            }
            i += run;
            continue;
        }
        var j = i;
        while (j < n) {
            const r = runLen(T, vals, j);
            if (r >= 8) {
                const rem = (j - i) % 8;
                if (rem == 0) break;
                j += 8 - rem;
                continue;
            }
            j += r;
        }
        try packBits(T, out, vals[i..j], width);
        i = j;
    }
}

fn runLen(comptime T: type, vals: []const T, at: usize) usize {
    var e = at + 1;
    while (e < vals.len and vals[e] == vals[at]) e += 1;
    return e - at;
}

/// One bit-packed run of `vals`, padded with zeros to a whole group of eight.
fn packBits(comptime T: type, out: *List(u8), vals: []const T, width: u8) !void {
    const groups = (vals.len + 7) / 8;
    try varint.write(out, (@as(u64, groups) << 1) | 1);
    try encoding.packLsb(T, out, vals, groups * 8, @intCast(width));
}

const slice_rows = 1024;

/// Rows `lo..hi` of one column into its chunk. Storage that is its Parquet type
/// already (64-bit ints, times and timestamps, doubles, dates, text) takes a typed
/// loop that keeps min and max natively and observes them once per slice, where
/// `observe` per value spent most of a write comparing tagged values; the rest
/// goes value by value.
fn encodeSlice(cb: *ColBuf, sa: std.mem.Allocator, m: Mapping, col: column.Column, lo: usize, hi: usize) !void {
    const k = col.ty.kind;
    switch (col.data) {
        .i64 => |d| if (m.phys == .int64 and (k == .int or k == .time or k == .timestamp))
            return encodeFixedSlice(i64, cb, sa, m.optional, col, d, lo, hi),
        .f64 => |d| if (m.phys == .double and k == .float)
            return encodeFixedSlice(f64, cb, sa, m.optional, col, d, lo, hi),
        .i32 => |d| if (m.phys == .int32 and k == .date)
            return encodeFixedSlice(i32, cb, sa, m.optional, col, d, lo, hi),
        .bytes => if (m.phys == .byte_array and (k == .string or k == .bytes))
            return encodeBytesSlice(cb, sa, m.optional, col, lo, hi),
        .dec, .d64 => if (k == .decimal and m.phys != .byte_array and m.phys != .boolean and m.phys != .double)
            return encodeDecimalSlice(cb, sa, m, col, column.decimals(col), lo, hi),
        else => {},
    }
    for (lo..hi) |r| try encodeValue(cb, sa, m, col.getValue(r));
}

fn encodeValue(cb: *ColBuf, sa: std.mem.Allocator, m: Mapping, v: Value) !void {
    try cb.defs.ensureUnusedCapacity(1);
    if (v == .null) {
        if (!m.optional) return Error.ParquetNullInRequired;
        try cb.pushDef(cb.present_def - 1);
        cb.nulls += 1;
        return;
    }
    try cb.pushDef(cb.present_def);
    try cb.bounds.fold(sa, v);
    switch (m.phys) {
        .boolean => try cb.pushBit(v == .bool and v.bool),
        .byte_array => try cb.putBytes(sa, switch (v) {
            .string, .bytes => |x| x,
            else => "",
        }),
        else => {
            var buf: [16]u8 = undefined;
            try cb.putFixed(sa, try plainFixed(&buf, m, v));
        },
    }
}

/// One leaf of a nested column shredded from the column's storage. Rows are
/// walked down the leaf's node chain: a null or empty ancestor writes its
/// definition level and no value, and the leaf's own rows reached in order go to
/// `encodeSlice` a run at a time, as a flat column's rows do, at the leaf's full
/// depth (`ColBuf.present_def`) or one short of it when null. Repetition levels
/// follow the walk: 0 at a row, a list's or map's own level for its later entries.
const LeafWalk = struct {
    cb: *ColBuf,
    sa: std.mem.Allocator,
    m: Mapping,
    chain: []const *const shape.Node,
    run_col: column.Column = undefined,
    run_lo: usize = 0,
    run_hi: usize = 0,
    run_reps: std.ArrayListUnmanaged(u8) = .empty,

    fn rowAt(w: *LeafWalk, depth: usize, col: column.Column, row: usize, rep: u32) anyerror!void {
        const n = w.chain[depth];
        if (depth + 1 == w.chain.len) return w.leafRow(col, row, rep);
        if (!col.validity.get(row)) {
            if (!n.nullable) return Error.ParquetNullInRequired;
            return w.structural(rep, n.def - 1);
        }
        const next = w.chain[depth + 1];
        const k = (@intFromPtr(next) - @intFromPtr(n.children.ptr)) / @sizeOf(shape.Node);
        const body = col.data.nested.body;
        switch (n.kind) {
            .group => try w.rowAt(depth + 1, body.fields[k], row, rep),
            .list, .map => {
                const l = body.list;
                const lo: usize = @intCast(l.offsets[row]);
                const hi: usize = @intCast(l.offsets[row + 1]);
                if (lo == hi) return w.structural(rep, n.def);
                const child = if (n.kind == .map) l.child.data.nested.body.fields[k] else l.child;
                for (lo..hi) |x| try w.rowAt(depth + 1, child, x, if (x == lo) rep else n.entry_rep);
            },
            .leaf => unreachable,
        }
    }

    fn leafRow(w: *LeafWalk, col: column.Column, row: usize, rep: u32) !void {
        if (!(w.run_hi > w.run_lo and w.run_hi == row)) {
            try w.flush();
            w.run_col = col;
            w.run_lo = row;
            w.run_hi = row;
        }
        w.run_hi += 1;
        if (w.cb.rep_width > 0) try w.run_reps.append(w.sa, @intCast(rep));
    }

    fn structural(w: *LeafWalk, rep: u32, def: u32) !void {
        try w.flush();
        if (w.cb.rep_width > 0) try w.cb.reps.append(@intCast(rep));
        try w.cb.defs.append(@intCast(def));
        w.cb.nulls += 1;
    }

    fn flush(w: *LeafWalk) !void {
        if (w.run_hi > w.run_lo) {
            w.cb.run_reps = w.run_reps.items;
            try encodeSlice(w.cb, w.sa, w.m, w.run_col, w.run_lo, w.run_hi);
            std.debug.assert(w.cb.run_reps.len == 0);
        }
        w.run_reps.clearRetainingCapacity();
        w.run_lo = 0;
        w.run_hi = 0;
    }
};

fn typedValue(kind: types.TypeKind, x: anytype) Value {
    return switch (@TypeOf(x)) {
        f64 => .{ .float = x },
        i32 => .{ .date = x },
        else => switch (kind) {
            .time => .{ .time = x },
            .timestamp => .{ .timestamp = x },
            else => .{ .int = x },
        },
    };
}

fn encodeFixedSlice(comptime T: type, cb: *ColBuf, sa: std.mem.Allocator, optional: bool, col: column.Column, data: []const T, lo: usize, hi: usize) !void {
    const U = std.meta.Int(.unsigned, @bitSizeOf(T));
    try cb.defs.ensureUnusedCapacity(hi - lo);
    if (!cb.dict_ok) try cb.values.ensureUnusedCapacity((hi - lo) * @sizeOf(T));
    var mn: T = undefined;
    var mx: T = undefined;
    var any = false;
    var nan = false;
    for (lo..hi) |r| {
        if (!col.validity.get(r)) {
            if (!optional) return Error.ParquetNullInRequired;
            try cb.pushDef(cb.present_def - 1);
            cb.nulls += 1;
            continue;
        }
        try cb.pushDef(cb.present_def);
        const x = data[r];
        var le: [@sizeOf(T)]u8 = undefined;
        std.mem.writeInt(U, &le, @bitCast(x), .little);
        try cb.putFixed(sa, &le);
        if (T == f64 and std.math.isNan(x)) {
            nan = true;
            continue;
        }
        if (!any) {
            mn = x;
            mx = x;
            any = true;
        } else {
            if (x < mn) mn = x;
            if (x > mx) mx = x;
        }
    }
    if (nan) try cb.bounds.fold(sa, .{ .float = std.math.nan(f64) });
    if (any) {
        try cb.bounds.fold(sa, typedValue(col.ty.kind, mn));
        try cb.bounds.fold(sa, typedValue(col.ty.kind, mx));
    }
}

/// Each value rescaled to the column's scale as `plainFixed` does, so min and max
/// compare the integers that are written.
fn encodeDecimalSlice(cb: *ColBuf, sa: std.mem.Allocator, m: Mapping, col: column.Column, data: column.DecView, lo: usize, hi: usize) !void {
    const scale = m.scale orelse 0;
    const width: usize = switch (m.phys) {
        .int32 => 4,
        .int64 => 8,
        else => @intCast(m.type_length orelse return Error.UnsupportedParquetDecimal),
    };
    if (width > 16) return Error.UnsupportedParquetDecimal;
    try cb.defs.ensureUnusedCapacity(hi - lo);
    if (!cb.dict_ok) try cb.values.ensureUnusedCapacity((hi - lo) * width);
    var mn: i128 = 0;
    var mx: i128 = 0;
    var any = false;
    for (lo..hi) |r| {
        if (!col.validity.get(r)) {
            if (!m.optional) return Error.ParquetNullInRequired;
            try cb.pushDef(cb.present_def - 1);
            cb.nulls += 1;
            continue;
        }
        try cb.pushDef(cb.present_def);
        var buf: [16]u8 = undefined;
        const out = buf[0..width];
        const x: i128 = switch (m.phys) {
            .int32 => blk: {
                const v = try rescaleTo(i32, data.at(r), scale);
                std.mem.writeInt(i32, out[0..4], v, .little);
                break :blk v;
            },
            .int64 => blk: {
                const v = try rescaleTo(i64, data.at(r), scale);
                std.mem.writeInt(i64, out[0..8], v, .little);
                break :blk v;
            },
            else => blk: {
                const v = try rescaleTo(i128, data.at(r), scale);
                try decimalBytes(out, v);
                break :blk v;
            },
        };
        try cb.putFixed(sa, out);
        if (!any) {
            mn = x;
            mx = x;
            any = true;
        } else {
            if (x < mn) mn = x;
            if (x > mx) mx = x;
        }
    }
    if (any) {
        try cb.bounds.fold(sa, .{ .decimal = .{ .unscaled = mn, .scale = @intCast(scale) } });
        try cb.bounds.fold(sa, .{ .decimal = .{ .unscaled = mx, .scale = @intCast(scale) } });
    }
}

fn encodeBytesSlice(cb: *ColBuf, sa: std.mem.Allocator, optional: bool, col: column.Column, lo: usize, hi: usize) !void {
    const b = col.data.bytes;
    try cb.defs.ensureUnusedCapacity(hi - lo);
    var mn: ?[]const u8 = null;
    var mx: ?[]const u8 = null;
    for (lo..hi) |r| {
        if (!col.validity.get(r)) {
            if (!optional) return Error.ParquetNullInRequired;
            try cb.pushDef(cb.present_def - 1);
            cb.nulls += 1;
            continue;
        }
        try cb.pushDef(cb.present_def);
        const s = b.at(r);
        try cb.putBytes(sa, s);
        if (mn == null or std.mem.order(u8, s, mn.?) == .lt) mn = s;
        if (mx == null or std.mem.order(u8, s, mx.?) == .gt) mx = s;
    }
    const text = col.ty.kind == .string;
    if (mn) |x| try cb.bounds.fold(sa, if (text) Value{ .string = x } else Value{ .bytes = x });
    if (mx) |x| try cb.bounds.fold(sa, if (text) Value{ .string = x } else Value{ .bytes = x });
}

/// A fixed-width value PLAIN-encoded into `buf`: a boolean as one byte (the
/// statistics form; pages bit-pack it), a decimal at the schema's scale.
fn plainFixed(buf: *[16]u8, m: Mapping, v: Value) Error![]const u8 {
    switch (m.phys) {
        .boolean => {
            buf[0] = @intFromBool(v == .bool and v.bool);
            return buf[0..1];
        },
        .int32 => {
            const x: i32 = switch (v) {
                .date => |d| d,
                .int => |i| blk: {
                    const lim = @as(i64, 1) << @intCast(m.int_bits - 1);
                    if (i < -lim or i >= lim) return Error.ParquetValueOutOfRange;
                    break :blk @intCast(i);
                },
                .decimal => |d| try rescaleTo(i32, d, m.scale orelse 0),
                else => 0,
            };
            std.mem.writeInt(i32, buf[0..4], x, .little);
            return buf[0..4];
        },
        .int64 => {
            const x: i64 = switch (v) {
                .int => |i| i,
                .time => |i| i,
                .timestamp => |i| i,
                .decimal => |d| try rescaleTo(i64, d, m.scale orelse 0),
                else => 0,
            };
            std.mem.writeInt(i64, buf[0..8], x, .little);
            return buf[0..8];
        },
        .fixed_len_byte_array => {
            const len: usize = @intCast(m.type_length orelse return Error.UnsupportedParquetDecimal);
            const x: i128 = switch (v) {
                .decimal => |d| try rescaleTo(i128, d, m.scale orelse 0),
                .int => |i| i,
                else => 0,
            };
            if (len > buf.len) return Error.UnsupportedParquetDecimal;
            try decimalBytes(buf[0..len], x);
            return buf[0..len];
        },
        .float => {
            const x: f32 = switch (v) {
                .float => |f| @floatCast(f),
                .int => |i| @floatFromInt(i),
                else => 0,
            };
            std.mem.writeInt(u32, buf[0..4], @bitCast(x), .little);
            return buf[0..4];
        },
        .double => {
            const x: f64 = switch (v) {
                .float => |f| f,
                .int => |i| @floatFromInt(i),
                else => 0,
            };
            std.mem.writeInt(u64, buf[0..8], @bitCast(x), .little);
            return buf[0..8];
        },
        else => return Error.UnsupportedParquetWrite,
    }
}

/// The unscaled integer restated exactly to the schema's scale (`exactAs`). Overflow
/// is an error: clamping once turned `12.5` in a `numeric(38,18)` into
/// `9.223372036854775807`.
fn rescaleTo(comptime T: type, d: Decimal, want: i32) Error!T {
    return (try decimal.exactAs(T, d, @intCast(want))) orelse Error.UnsupportedParquetDecimal;
}

/// Big-endian two's complement in exactly `len` bytes (a FIXED_LEN_BYTE_ARRAY
/// decimal); errors rather than truncating a value the precision cannot hold.
fn decimalBytes(b: []u8, x: i128) Error!void {
    if (!decimal.fixedBigEndian(b, x)) return Error.UnsupportedParquetDecimal;
}

const sink_vtable = driver.sinkVTable(Writer);

const testing = std.testing;

test "a Physical layout narrows integers and floats and marks a timestamp UTC" {
    const short = try mapPhysical(types.Type.init(.int), .{ .int_bits = 16 });
    try testing.expectEqual(parquet.PhysicalType.int32, short.phys);
    try testing.expectEqual(@as(?i32, logical.conv_int16), short.converted);
    try testing.expectEqual(@as(?i32, logical.conv_int8), (try mapPhysical(types.Type.init(.int), .{ .int_bits = 8 })).converted);
    try testing.expectEqual(parquet.PhysicalType.float, (try mapPhysical(types.Type.init(.float), .{ .float32 = true })).phys);
    try testing.expect((try mapPhysical(types.Type.init(.timestamp), .{ .utc = true })).utc);
    var buf: [16]u8 = undefined;
    try testing.expectError(Error.ParquetValueOutOfRange, plainFixed(&buf, short, .{ .int = 40_000 }));
    try testing.expectEqual(@as(usize, 4), (try plainFixed(&buf, short, .{ .int = -32_768 })).len);
}

test "basalt types map onto Parquet physical and converted types" {
    try testing.expectEqual(parquet.PhysicalType.boolean, (try mapType(types.Type.init(.bool))).phys);
    try testing.expectEqual(parquet.PhysicalType.int64, (try mapType(types.Type.init(.int))).phys);
    try testing.expectEqual(parquet.PhysicalType.double, (try mapType(types.Type.init(.float))).phys);
    try testing.expectEqual(parquet.PhysicalType.byte_array, (try mapType(types.Type.init(.string))).phys);
    try testing.expectEqual(@as(?i32, logical.conv_utf8), (try mapType(types.Type.init(.string))).converted);
    try testing.expectEqual(parquet.PhysicalType.int32, (try mapType(types.Type.init(.date))).phys);
    try testing.expectEqual(@as(?i32, logical.conv_date), (try mapType(types.Type.init(.date))).converted);
    try testing.expectEqual(@as(?i32, logical.conv_timestamp_micros), (try mapType(types.Type.init(.timestamp))).converted);

    try testing.expectError(Error.UnsupportedParquetWrite, mapType(types.Type.init(.array)));
}

test "definition levels pack LSB-first into bit-packed groups of eight" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const packed_levels = try packLevels(a, &[_]u8{ 1, 0, 1, 1, 1, 1, 0, 1 }, 1);
    try testing.expectEqual(@as(usize, 2), packed_levels.len);
    try testing.expectEqual(@as(u8, 0x03), packed_levels[0]);
    try testing.expectEqual(@as(u8, 0b10111101), packed_levels[1]);

    const got = try pqdecode.decodeRleHybrid(a, packed_levels, 1, 8);
    try testing.expectEqualSlices(u32, &.{ 1, 0, 1, 1, 1, 1, 0, 1 }, got);
}

test "decimal rescaling restates the unscaled value against the column scale, never rounding" {
    try testing.expectEqual(@as(i128, 1550), try rescaleTo(i128, .{ .unscaled = 155, .scale = 1 }, 2));
    try testing.expectEqual(@as(i128, 155), try rescaleTo(i128, .{ .unscaled = 155, .scale = 2 }, 2));
    try testing.expectEqual(@as(i128, 15), try rescaleTo(i128, .{ .unscaled = 150, .scale = 2 }, 1));
    try testing.expectEqual(@as(i128, -15), try rescaleTo(i128, .{ .unscaled = -1500, .scale = 3 }, 1));
    try testing.expectError(Error.DecimalDropsDigits, rescaleTo(i128, .{ .unscaled = 155, .scale = 2 }, 1));
    try testing.expectError(Error.DecimalDropsDigits, rescaleTo(i128, .{ .unscaled = -12345, .scale = 3 }, 2));
    try testing.expectEqual(@as(i128, 12_500_000_000_000_000_000), try rescaleTo(i128, .{ .unscaled = 125, .scale = 1 }, 18));
    try testing.expectError(Error.UnsupportedParquetDecimal, rescaleTo(i128, .{ .unscaled = std.math.maxInt(i64), .scale = 0 }, 30));
    try testing.expectError(Error.UnsupportedParquetDecimal, rescaleTo(i64, .{ .unscaled = 125, .scale = 1 }, 18));
    try testing.expectEqual(@as(i64, std.math.maxInt(i64)), try rescaleTo(i64, .{ .unscaled = std.math.maxInt(i64), .scale = 0 }, 0));
}

test "the physical type follows the decimal's real precision" {
    const small = try mapType(types.Type.decimal(9, 2));
    try testing.expectEqual(parquet.PhysicalType.int32, small.phys);
    try testing.expectEqual(@as(?i32, 9), small.precision);

    const ten = try mapType(types.Type.decimal(10, 2));
    try testing.expectEqual(parquet.PhysicalType.int64, ten.phys);
    try testing.expectEqual(@as(?i32, 2), ten.scale);
    try testing.expectEqual(@as(?i32, 10), ten.precision);

    const mid = try mapType(types.Type.decimal(18, 4));
    try testing.expectEqual(parquet.PhysicalType.int64, mid.phys);
    try testing.expectEqual(@as(?i32, 18), mid.precision);

    const wide = try mapType(types.Type.decimal(38, 18));
    try testing.expectEqual(parquet.PhysicalType.fixed_len_byte_array, wide.phys);
    try testing.expectEqual(@as(?i32, 38), wide.precision);
    try testing.expectEqual(@as(?i32, 18), wide.scale);
    try testing.expectEqual(@as(?i32, 16), wide.type_length);

    const nc = try mapType(types.Type.decimal(30, 20));
    try testing.expectEqual(@as(?i32, 30), nc.precision);
    try testing.expectEqual(@as(?i32, 20), nc.scale);

    try testing.expectError(Error.UnsupportedParquetDecimal, mapType(types.Type.decimal(10, 12)));
}

test "flba widths and big-endian two's complement match what readers expect" {
    try testing.expectEqual(@as(i32, 16), flbaLen(38));
    try testing.expectEqual(@as(i32, 13), flbaLen(30));
    try testing.expectEqual(@as(i32, 9), flbaLen(20));
    try testing.expectEqual(@as(i32, 1), flbaLen(2));

    var b: [4]u8 = undefined;
    try decimalBytes(&b, 1);
    try testing.expectEqualSlices(u8, &.{ 0, 0, 0, 1 }, &b);
    try decimalBytes(&b, -1);
    try testing.expectEqualSlices(u8, &.{ 0xFF, 0xFF, 0xFF, 0xFF }, &b);
    try decimalBytes(&b, -2);
    try testing.expectEqualSlices(u8, &.{ 0xFF, 0xFF, 0xFF, 0xFE }, &b);

    var wide: [16]u8 = undefined;
    const x: i128 = 12_500_000_000_000_000_000;
    try decimalBytes(&wide, x);
    try testing.expectEqual(x, decimal.bigEndianDecimal(&wide).?);

    var one: [1]u8 = undefined;
    try testing.expectError(Error.UnsupportedParquetDecimal, decimalBytes(&one, 128));
    try testing.expectError(Error.UnsupportedParquetDecimal, decimalBytes(&one, -129));
    try decimalBytes(&one, -128);
    try testing.expectEqual(@as(u8, 0x80), one[0]);
}

test "written files read back with the values and nulls intact, snappy or gzip" {
    for ([_]codec.Codec{ .snappy, .gzip }) |cc| try writeReadBack(cc);
}

fn writeReadBack(cc: codec.Codec) !void {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "out.parquet" });

    const schema = types.Schema{ .fields = &.{
        .{ .name = "id", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "name", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "amt", .ty = types.Type.init(.float).asNullable() },
        .{ .name = "ok", .ty = types.Type.init(.bool).asNullable() },
    } };

    var w = try Writer.open(a, path, schema, cc, .truncate);
    var ids = try column.Builder.initCapacity(a, schema.fields[0].ty, 3);
    var names = try column.Builder.initCapacity(a, schema.fields[1].ty, 3);
    var amts = try column.Builder.initCapacity(a, schema.fields[2].ty, 3);
    var oks = try column.Builder.initCapacity(a, schema.fields[3].ty, 3);
    try ids.append(.{ .int = 1 });
    try ids.append(.null);
    try ids.append(.{ .int = 3 });
    try names.append(.{ .string = "alpha" });
    try names.append(.{ .string = "beta" });
    try names.append(.null);
    try amts.append(.{ .float = 1.5 });
    try amts.append(.{ .float = -2.25 });
    try amts.append(.{ .float = 0 });
    try oks.append(.{ .bool = true });
    try oks.append(.{ .bool = false });
    try oks.append(.{ .bool = true });

    var cols = [_]column.Column{ try ids.finish(), try names.finish(), try amts.finish(), try oks.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 3 });
    try w.close();

    const r = try pqdecode.Reader.open(a, path);
    try testing.expectEqual(@as(usize, 4), r.schema.fields.len);
    try testing.expectEqualStrings("id", r.schema.fields[0].name);
    try testing.expectEqualStrings("ok", r.schema.fields[3].name);

    const b = (try r.next(a)).?;
    try testing.expectEqual(@as(usize, 3), b.len);
    try testing.expectEqual(@as(i64, 1), b.columns[0].getValue(0).int);
    try testing.expect(b.columns[0].getValue(1).isNull());
    try testing.expectEqual(@as(i64, 3), b.columns[0].getValue(2).int);
    try testing.expectEqualStrings("alpha", b.columns[1].getValue(0).string);
    try testing.expect(b.columns[1].getValue(2).isNull());
    try testing.expectEqual(@as(f64, -2.25), b.columns[2].getValue(1).float);
    try testing.expectEqual(true, b.columns[3].getValue(0).bool);
    try testing.expectEqual(false, b.columns[3].getValue(1).bool);
    try testing.expect((try r.next(a)) == null);
}

test "nested columns write the spec's groups and levels, and read back as the nested values they were written from" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "nested.parquet" });

    const str = types.Type.init(.string).asNullable();
    const tags = types.Type{ .kind = .array, .nullable = true, .elem = &str };
    const doc = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "id", .ty = types.Type.init(.int) }, .{ .name = "tags", .ty = tags } } };
    const attrs = types.Type{ .kind = .map, .nullable = true, .fields = &.{ .{ .name = "key", .ty = types.Type.init(.string) }, .{ .name = "value", .ty = types.Type.init(.int).asNullable() } } };
    const schema = types.Schema{ .fields = &.{
        .{ .name = "n", .ty = types.Type.init(.int) },
        .{ .name = "doc", .ty = doc },
        .{ .name = "attrs", .ty = attrs },
    } };

    const docs = [_]?[]const u8{ "{\"id\":1,\"tags\":[\"a\",null]}", "{\"id\":2,\"tags\":[]}", "{\"id\":3}", null };
    const maps = [_]?[]const u8{ "{\"x\":1,\"y\":null}", "{}", null, "{\"z\":7}" };
    var ns = try column.Builder.initCapacity(a, schema.fields[0].ty, 4);
    var ds = try column.Builder.initCapacity(a, doc, 4);
    var ms = try column.Builder.initCapacity(a, attrs, 4);
    for (docs, maps, 0..) |d, m, i| {
        try ns.append(.{ .int = @intCast(i) });
        try ds.append(if (d) |x| .{ .string = x } else .null);
        try ms.append(if (m) |x| .{ .string = x } else .null);
    }
    var cols = [_]column.Column{ try ns.finish(), try ds.finish(), try ms.finish() };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 4 });
    try w.close();

    const r = try pqdecode.Reader.open(a, path);
    const b = (try r.next(a)).?;
    try testing.expectEqual(@as(usize, 4), b.len);
    const docs_back = [_]?[]const u8{ "{\"id\":1,\"tags\":[\"a\",null]}", "{\"id\":2,\"tags\":[]}", "{\"id\":3,\"tags\":null}", null };
    const maps_back = [_]?[]const u8{ "{\"x\":1,\"y\":null}", "{}", null, "{\"z\":7}" };
    for (0..4) |i| {
        try testing.expectEqual(@as(i64, @intCast(i)), b.columns[0].getValue(i).int);
        try expectText(docs_back[i], b.columns[1].getValue(i));
        try expectText(maps_back[i], b.columns[2].getValue(i));
    }

    const bytes = try tmp.dir.readFileAlloc(a, "nested.parquet", 1 << 20);
    const md = try parquet.parseFile(a, bytes);
    const names = [_][]const u8{ "basalt_schema", "n", "doc", "id", "tags", "list", "element", "attrs", "key_value", "key", "value" };
    try testing.expectEqual(names.len, md.schema.len);
    for (names, md.schema) |want, e| try testing.expectEqualStrings(want, e.name);
    try testing.expectEqual(@as(usize, 5), md.row_groups[0].columns.len);
    try testing.expectEqual(@as(usize, 5), md.column_orders);
}

fn expectText(want: ?[]const u8, got: Value) !void {
    const x = want orelse return testing.expect(got.isNull());
    if (got == .nested) {
        var out = std.Io.Writer.Allocating.init(testing.allocator);
        defer out.deinit();
        try @import("../../exec/nested.zig").writeJson(&out.writer, got.nested.node, got.nested.row);
        return testing.expectEqualStrings(x, out.written());
    }
    try testing.expectEqualStrings(x, got.string);
}

test "a nested struct's typed leaves are read from their JSON text: bools, floats, dates, decimals, base64 bytes and plain strings; one that is not its type is refused as the column is built" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "typed.parquet" });

    const rec = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{
        .{ .name = "ok", .ty = types.Type.init(.bool).asNullable() },
        .{ .name = "f", .ty = types.Type.init(.float).asNullable() },
        .{ .name = "d", .ty = types.Type.init(.date).asNullable() },
        .{ .name = "amt", .ty = types.Type.decimal(10, 2).asNullable() },
        .{ .name = "raw", .ty = types.Type.init(.bytes).asNullable() },
        .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
    } };
    const schema = types.Schema{ .fields = &.{
        .{ .name = "rec", .ty = rec },
        .{ .name = "flat", .ty = types.Type.init(.string).asNullable() },
    } };
    var rs = try column.Builder.initCapacity(a, rec, 2);
    var fs = try column.Builder.initCapacity(a, schema.fields[1].ty, 2);
    try rs.append(.{ .string = "{\"ok\":true,\"f\":-1.5,\"d\":\"2024-02-29\",\"amt\":12.34,\"raw\":\"AAH/\",\"s\":\"x\\ny\"}" });
    try rs.append(.{ .string = "{\"ok\":false,\"f\":2,\"d\":null,\"amt\":-0.05,\"raw\":\"\",\"s\":\"z\"}" });
    try fs.append(.{ .string = "x" });
    try fs.append(.{ .string = "z" });
    var cols = [_]column.Column{ try rs.finish(), try fs.finish() };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 2 });
    try w.close();

    const r = try pqdecode.Reader.open(a, path);
    const got = (try r.next(a)).?;
    const b = .{ .columns = got.columns[0].data.nested.body.fields };
    try testing.expectEqual(true, b.columns[0].getValue(0).bool);
    try testing.expectEqual(false, b.columns[0].getValue(1).bool);
    try testing.expectEqual(@as(f64, -1.5), b.columns[1].getValue(0).float);
    try testing.expectEqual(@as(f64, 2), b.columns[1].getValue(1).float);
    try testing.expect(b.columns[2].getValue(1).isNull());
    try testing.expectEqual(@as(i32, 19782), b.columns[2].getValue(0).date);
    try testing.expectEqual(@as(i128, 1234), b.columns[3].getValue(0).decimal.unscaled);
    try testing.expectEqual(@as(i128, -5), b.columns[3].getValue(1).decimal.unscaled);
    try testing.expectEqualSlices(u8, &.{ 0, 1, 0xff }, b.columns[4].getValue(0).bytes);
    try testing.expectEqual(@as(usize, 0), b.columns[4].getValue(1).bytes.len);
    try testing.expectEqualStrings("x\ny", b.columns[5].getValue(0).string);

    var bad = try column.Builder.initCapacity(a, rec, 1);
    try testing.expectError(error.CastFailed, bad.append(.{ .string = "{\"d\":\"not a date\"}" }));
}

test "lists of lists repeat at each depth, an empty and a null inner list apart, and a map's null value stays null" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "lol.parquet" });

    const int = types.Type.init(.int).asNullable();
    const inner = types.Type{ .kind = .array, .nullable = true, .elem = &int };
    const outer = types.Type{ .kind = .array, .nullable = true, .elem = &inner };
    const m = types.Type{ .kind = .map, .nullable = true, .fields = &.{ .{ .name = "key", .ty = types.Type.init(.string) }, .{ .name = "value", .ty = int } } };
    const schema = types.Schema{ .fields = &.{ .{ .name = "l", .ty = outer }, .{ .name = "m", .ty = m } } };
    const ls = [_]?[]const u8{ "[[1,2],[],null]", "[[3]]", "[]", null };
    const ms = [_]?[]const u8{ "{\"a\":1,\"b\":null}", "{}", null, "{\"c\":3}" };
    var lb = column.Builder.init(a, outer);
    var mb = column.Builder.init(a, m);
    for (ls, ms) |l, x| {
        try lb.append(if (l) |t| .{ .string = t } else .null);
        try mb.append(if (x) |t| .{ .string = t } else .null);
    }
    var cols = [_]column.Column{ try lb.finish(), try mb.finish() };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = ls.len });
    try w.close();

    const r = try pqdecode.Reader.open(a, path);
    const b = (try r.next(a)).?;
    for (ls, ms, 0..) |l, x, i| {
        try expectText(l, b.columns[0].getValue(i));
        try expectText(x, b.columns[1].getValue(i));
    }
}

test "a nested column over many pages, dictionary and PLAIN leaves alike, reads back row for row, written directly or through a unit encoder" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");

    const str = types.Type.init(.string).asNullable();
    const tags = types.Type{ .kind = .array, .nullable = true, .elem = &str };
    const schema = types.Schema{ .fields = &.{.{ .name = "tags", .ty = tags }} };
    const n = 60_000;
    var want = try a.alloc(?[]const u8, n);
    var bs = try column.Builder.initCapacity(a, tags, n);
    for (0..n) |i| {
        var t: std.ArrayList(u8) = .empty;
        try t.append(a, '[');
        for (0..i % 5) |k| {
            if (k > 0) try t.append(a, ',');
            if ((i + k) % 7 == 0) try t.appendSlice(a, "null") else if (i % 2 == 0) try t.print(a, "\"{c}\"", .{@as(u8, 'a') + @as(u8, @intCast(k))}) else try t.print(a, "\"tag-{d:0>48}-{d}\"", .{ i, k });
        }
        try t.append(a, ']');
        want[i] = if (i % 11 == 0) null else t.items;
        try bs.append(if (want[i]) |x| .{ .string = x } else .null);
    }
    var cols = [_]column.Column{try bs.finish()};
    const bt = Batch{ .schema = &schema, .columns = &cols, .len = n };
    for ([_]bool{ false, true }) |unit| {
        const path = try std.fs.path.join(a, &.{ dir, if (unit) "unit.parquet" else "direct.parquet" });
        var w = try Writer.open(a, path, schema, .snappy, .truncate);
        if (unit) {
            const u = try w.openUnit(a);
            try u.vtable.write(u.ptr, a, bt);
            try u.vtable.seal(u.ptr);
            try u.vtable.commit(u.ptr);
        } else try w.writeBatch(a, bt);
        try w.close();
        const r = try pqdecode.Reader.open(a, path);
        var row: usize = 0;
        while (try r.next(a)) |b| {
            for (0..b.len) |i| try expectText(want[row + i], b.columns[0].getValue(i));
            row += b.len;
        }
        try testing.expectEqual(@as(usize, n), row);
    }
}

test "a codec without an encoder is refused at open, before any bytes are written" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "x.parquet" });
    const schema = types.Schema{ .fields = &.{.{ .name = "a", .ty = types.Type.init(.int) }} };
    try testing.expectError(codec.Error.UnsupportedCodec, Writer.open(a, path, schema, .zstd, .truncate));
    try testing.expectError(error.FileNotFound, tmp.dir.statFile("x.parquet"));
}

test "statistics record min, max and null count per row group" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "s.parquet" });

    const schema = types.Schema{ .fields = &.{
        .{ .name = "n", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
    } };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    var ns = try column.Builder.initCapacity(a, schema.fields[0].ty, 4);
    var ss = try column.Builder.initCapacity(a, schema.fields[1].ty, 4);
    try ns.append(.{ .int = 5 });
    try ns.append(.null);
    try ns.append(.{ .int = -3 });
    try ns.append(.{ .int = 11 });
    try ss.append(.{ .string = "pear" });
    try ss.append(.{ .string = "apple" });
    try ss.append(.null);
    try ss.append(.{ .string = "zebra" });
    var cols = [_]column.Column{ try ns.finish(), try ss.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 4 });
    try w.close();

    const bytes = try std.fs.cwd().readFileAlloc(a, path, 1 << 20);
    const md = try parquet.parseFile(a, bytes);
    const stats = try readStats(a, bytes, md);
    try testing.expectEqual(@as(i64, 1), stats[0].nulls);
    try testing.expectEqual(@as(i64, -3), std.mem.readInt(i64, stats[0].min[0..8], .little));
    try testing.expectEqual(@as(i64, 11), std.mem.readInt(i64, stats[0].max[0..8], .little));
    try testing.expectEqual(@as(i64, 1), stats[1].nulls);
    try testing.expectEqualStrings("apple", stats[1].min);
    try testing.expectEqualStrings("zebra", stats[1].max);
}

test "a float chunk holding a NaN records no min or max" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "nan.parquet" });

    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = types.Type.init(.float).asNullable() }} };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    var xs = try column.Builder.initCapacity(a, schema.fields[0].ty, 3);
    try xs.append(.{ .float = 1.5 });
    try xs.append(.{ .float = std.math.nan(f64) });
    try xs.append(.{ .float = 0.5 });
    var cols = [_]column.Column{try xs.finish()};
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 3 });
    try w.close();

    const bytes = try std.fs.cwd().readFileAlloc(a, path, 1 << 20);
    const stats = try readStats(a, bytes, try parquet.parseFile(a, bytes));
    try testing.expectEqualStrings("", stats[0].min);
    try testing.expectEqualStrings("", stats[0].max);
}

const Stat = struct { nulls: i64, min: []const u8, max: []const u8 };

fn readStats(arena: std.mem.Allocator, bytes: []const u8, md: parquet.FileMetaData) ![]Stat {
    const r = try parquet.footerRange(bytes.len, bytes);
    var th = thrift.Reader.init(bytes[r.offset..][0..r.len]);
    var out = std.array_list.Managed(Stat).init(arena);
    _ = md;

    try th.structBegin();
    while (true) {
        const f = try th.readField();
        if (f.ty == .stop) break;
        if (f.id != 4) {
            try th.skip(f.ty);
            continue;
        }
        const groups = try th.readListHeader();
        for (0..groups.size) |_| {
            try th.structBegin();
            while (true) {
                const gf = try th.readField();
                if (gf.ty == .stop) break;
                if (gf.id != 1) {
                    try th.skip(gf.ty);
                    continue;
                }
                const chunks = try th.readListHeader();
                for (0..chunks.size) |_| {
                    try th.structBegin();
                    while (true) {
                        const cf = try th.readField();
                        if (cf.ty == .stop) break;
                        if (cf.id != 3) {
                            try th.skip(cf.ty);
                            continue;
                        }
                        try th.structBegin();
                        var st = Stat{ .nulls = 0, .min = "", .max = "" };
                        while (true) {
                            const mf = try th.readField();
                            if (mf.ty == .stop) break;
                            if (mf.id != 12) {
                                try th.skip(mf.ty);
                                continue;
                            }
                            try th.structBegin();
                            while (true) {
                                const sf = try th.readField();
                                if (sf.ty == .stop) break;
                                switch (sf.id) {
                                    3 => st.nulls = try th.readZigZag(),
                                    5 => st.max = try th.readBinary(),
                                    6 => st.min = try th.readBinary(),
                                    else => try th.skip(sf.ty),
                                }
                            }
                            try th.structEnd();
                        }
                        try th.structEnd();
                        try out.append(st);
                    }
                    try th.structEnd();
                }
            }
            try th.structEnd();
        }
        break;
    }
    return out.toOwnedSlice();
}

/// The chunk's size as a dictionary plus bit-packed indices, before compression,
/// which `dictChoice` holds against PLAIN's. Unique ids and timestamps stay PLAIN.
fn dictSize(cb: *const ColBuf, m: Mapping) usize {
    const entries = cb.entries();
    const dict = cb.dict_bytes + if (m.phys == .byte_array) 4 * entries else 0;
    const indices = (cb.dict_idx.items.len * indexWidth(entries) + 7) / 8;
    return dict + indices;
}

/// The bytes a dictionary-held chunk of `T`s takes DELTA_BINARY_PACKED, its values
/// read back through the dictionary in row order; the trial's buffers are freed
/// at once, as a lane may hold several such chunks.
fn dictDeltaLen(comptime T: type, cb: *const ColBuf) !usize {
    const vals = try platform.gpa.alloc(T, cb.dict_idx.items.len);
    defer platform.gpa.free(vals);
    const raw = cb.fixed_raw.items;
    for (vals, cb.dict_idx.items) |*v, ix| v.* = std.mem.readInt(T, raw[ix * @sizeOf(T) ..][0..@sizeOf(T)], .little);
    var out = List(u8).init(platform.gpa);
    defer out.deinit();
    try encoding.encodeDeltaBinaryPacked(T, &out, vals);
    return out.items.len;
}

/// A chunk's data page encoding, and its first page's values already in it.
const Pick = struct { encoding: parquet.Encoding = .plain, first: ?[]const u8 = null };

/// A page's PLAIN values `plain` appended to `body` in `enc`: PLAIN, or a DELTA
/// encoding `dictChoice` or `pagesChoice` chose for its physical type `phys`.
fn appendValues(sa: std.mem.Allocator, body: *List(u8), enc: parquet.Encoding, phys: parquet.PhysicalType, plain: []const u8) !void {
    switch (enc) {
        .delta_binary_packed => switch (phys) {
            .int32 => try encoding.encodeDeltaBinaryPacked(i32, body, std.mem.bytesAsSlice(i32, plain)),
            else => try encoding.encodeDeltaBinaryPacked(i64, body, std.mem.bytesAsSlice(i64, plain)),
        },
        .delta_length_byte_array => try encoding.encodeDeltaLengthByteArray(sa, body, try plainByteArrays(sa, plain)),
        .delta_byte_array => try encoding.encodeDeltaByteArray(sa, body, try plainByteArrays(sa, plain)),
        else => try body.appendSlice(plain),
    }
}

/// A PLAIN BYTE_ARRAY page's values, each written as its 4-byte length and bytes.
fn plainByteArrays(sa: std.mem.Allocator, plain: []const u8) ![]const []const u8 {
    var out = std.ArrayList([]const u8).empty;
    var at: usize = 0;
    while (at < plain.len) {
        const n = std.mem.readInt(u32, plain[at..][0..4], .little);
        try out.append(sa, plain[at + 4 ..][0..n]);
        at += 4 + n;
    }
    return out.items;
}

/// At least 1: a one-entry dictionary with width 0 is legal, but not every reader
/// takes a zero-byte RLE value.
fn indexWidth(n: usize) u8 {
    if (n <= 1) return 1;
    return @intCast(32 - @clz(@as(u32, @intCast(n - 1))));
}

/// Dictionary indices as an RLE/bit-packed hybrid.
fn packRleIndices(out: *List(u8), idx: []const u32, width: u8) !void {
    if (idx.len == 0) return;
    try encodeHybrid(u32, out, idx, width);
}

fn writeDictPageHeader(out: *List(u8), uncompressed: usize, compressed: usize, values: usize, crc: u32) !void {
    var w = thrift.Writer.init(out);
    try w.structBegin();
    try w.writeI32(1, @intFromEnum(parquet.PageType.dictionary_page));
    try w.writeI32(2, @intCast(uncompressed));
    try w.writeI32(3, @intCast(compressed));
    try w.writeI32(4, @bitCast(crc));
    try w.fieldBegin(.@"struct", 7);
    try w.structBegin();
    try w.writeI32(1, @intCast(values));
    try w.writeI32(2, @intFromEnum(parquet.Encoding.plain));
    try w.structEnd();
    try w.structEnd();
}

test "dictionary encoding round-trips low-cardinality strings" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "d.parquet" });

    const schema = types.Schema{ .fields = &.{
        .{ .name = "cat", .ty = types.Type.init(.string).asNullable() },
    } };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);

    var b = try column.Builder.initCapacity(a, schema.fields[0].ty, 300);
    const vals = [_][]const u8{ "alpha", "beta", "gamma" };
    for (0..300) |i| {
        if (i % 37 == 0) try b.append(.null) else try b.append(.{ .string = vals[i % 3] });
    }
    var cols = [_]column.Column{try b.finish()};
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 300 });
    try w.close();

    const bytes = try tmp.dir.readFileAlloc(a, "d.parquet", 1 << 20);
    const md = try parquet.parseFile(a, bytes);
    const meta = md.row_groups[0].columns[0].meta.?;
    try testing.expect(std.mem.indexOfScalar(parquet.Encoding, meta.encodings, .rle_dictionary) != null);
    const dict_at: usize = @intCast(meta.dictionary_page_offset.?);
    try testing.expect(dict_at > 0 and dict_at < meta.data_page_offset);
    const dict = try parquet.parsePageHeader(bytes[dict_at..]);
    try testing.expectEqual(parquet.PageType.dictionary_page, dict.ty);
    try testing.expectEqual(@as(i32, 3), dict.num_values);
    const data = try parquet.parsePageHeader(bytes[@intCast(meta.data_page_offset)..]);
    try testing.expectEqual(parquet.Encoding.rle_dictionary, data.encoding);

    const r = try pqdecode.Reader.open(a, path);
    const back = (try r.next(a)).?;
    try testing.expectEqual(@as(usize, 300), back.len);
    for (0..300) |i| {
        if (i % 37 == 0) {
            try testing.expect(back.columns[0].getValue(i).isNull());
        } else {
            try testing.expectEqualStrings(vals[i % 3], back.columns[0].getValue(i).string);
        }
    }
}

test "index width covers the dictionary size" {
    try testing.expectEqual(@as(u8, 1), indexWidth(1));
    try testing.expectEqual(@as(u8, 1), indexWidth(2));
    try testing.expectEqual(@as(u8, 2), indexWidth(3));
    try testing.expectEqual(@as(u8, 2), indexWidth(4));
    try testing.expectEqual(@as(u8, 3), indexWidth(5));
    try testing.expectEqual(@as(u8, 8), indexWidth(256));
}

test "the RLE/bit-packed hybrid round-trips runs, short stretches and runs that start mid-group" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var vals = List(u32).init(a);
    for (0..20) |_| try vals.append(3);
    for (0..5) |k| try vals.append(@intCast(k));
    for (0..13) |_| try vals.append(7);
    for (0..3) |k| try vals.append(@intCast(k + 1));
    for (0..9) |_| try vals.append(0);
    var x: u32 = 12345;
    for (0..37) |_| {
        x = x *% 1103515245 +% 12345;
        try vals.append((x >> 16) % 6);
    }
    for ([_]u8{ 3, 8, 17 }) |width| {
        var out = List(u8).init(a);
        try encodeHybrid(u32, &out, vals.items, width);
        try testing.expectEqualSlices(u32, vals.items, try pqdecode.decodeRleHybrid(a, out.items, @intCast(width), vals.items.len));
    }

    const all_set = [_]u8{1} ** 100_000;
    const levels = try packLevels(a, &all_set, 1);
    try testing.expect(levels.len <= 4);
    try testing.expectEqualSlices(u32, &([_]u32{1} ** 100_000), try pqdecode.decodeRleHybrid(a, levels, 1, all_set.len));
}

test "fixed-width columns of few values are dictionary-encoded, with nulls, and read back exactly; a unique column stays PLAIN" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "f.parquet" });

    const schema = types.Schema{ .fields = &.{
        .{ .name = "code", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "day", .ty = types.Type.init(.date) },
        .{ .name = "amt", .ty = types.Type.decimal(30, 2) },
        .{ .name = "rate", .ty = types.Type.init(.float) },
        .{ .name = "id", .ty = types.Type.init(.int) },
    } };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    const n = 20_000;
    var bs: [5]column.Builder = undefined;
    for (&bs, schema.fields) |*b, f| b.* = try column.Builder.initCapacity(a, f.ty, n);
    for (0..n) |i| {
        const k: i64 = @intCast(i % 5);
        try bs[0].append(if (i % 11 == 0) .null else .{ .int = k * 100 });
        try bs[1].append(.{ .date = @intCast(20_000 + k) });
        try bs[2].append(.{ .decimal = .{ .unscaled = k * 125, .scale = 2 } });
        try bs[3].append(.{ .float = @as(f64, @floatFromInt(k)) / 4 });
        try bs[4].append(.{ .int = @intCast(i) });
    }
    var cols: [5]column.Column = undefined;
    for (&cols, &bs) |*c, *b| c.* = try b.finish();
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = n });
    try w.close();

    const bytes = try tmp.dir.readFileAlloc(a, "f.parquet", 1 << 22);
    const md = try parquet.parseFile(a, bytes);
    for (md.row_groups[0].columns, 0..) |c, ci| {
        const dict = std.mem.indexOfScalar(parquet.Encoding, c.meta.?.encodings, .rle_dictionary) != null;
        try testing.expectEqual(ci != 4, dict);
    }

    const r = try pqdecode.Reader.open(a, path);
    var seen: usize = 0;
    while (try r.next(a)) |back| {
        for (0..back.len) |j| {
            const i = seen + j;
            const k: i64 = @intCast(i % 5);
            if (i % 11 == 0) try testing.expect(back.columns[0].getValue(j).isNull()) else try testing.expectEqual(k * 100, back.columns[0].getValue(j).int);
            try testing.expectEqual(@as(i32, @intCast(20_000 + k)), back.columns[1].getValue(j).date);
            try testing.expectEqual(@as(i128, k * 125), back.columns[2].getValue(j).decimal.unscaled);
            try testing.expectEqual(@as(f64, @floatFromInt(k)) / 4, back.columns[3].getValue(j).float);
            try testing.expectEqual(@as(i64, @intCast(i)), back.columns[4].getValue(j).int);
        }
        seen += back.len;
    }
    try testing.expectEqual(@as(usize, n), seen);
}

test "an az:// target routes to the blob writer, never the local filesystem" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const schema = types.Schema{ .fields = &.{
        .{ .name = "x", .ty = types.Type.init(.int).asNullable() },
    } };

    if (std.posix.getenv("AZURE_STORAGE_KEY") != null or std.posix.getenv("AZURE_STORAGE_SAS_TOKEN") != null) return error.SkipZigTest;
    try testing.expectError(error.AzureMissingKey, Writer.open(a, "az://acct/ctr/bronze/t.parquet", schema, .snappy, .truncate));
}

test "chunk size totals account for page headers" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "sizes.parquet" });

    const schema = types.Schema{ .fields = &.{
        .{ .name = "id", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "name", .ty = types.Type.init(.string).asNullable() },
    } };

    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    const rows = 500;
    var ids = try column.Builder.initCapacity(a, schema.fields[0].ty, rows);
    var names = try column.Builder.initCapacity(a, schema.fields[1].ty, rows);
    const vals = [_][]const u8{ "alpha", "beta", "gamma" };
    for (0..rows) |i| {
        try ids.append(.{ .int = @intCast(i) });
        try names.append(.{ .string = vals[i % vals.len] });
    }
    var cols = [_]column.Column{ try ids.finish(), try names.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = rows });
    try w.close();

    const bytes = try std.fs.cwd().readFileAlloc(a, path, 1 << 24);
    const trailer = bytes[bytes.len - parquet.trailer_len ..];
    const flen = std.mem.readInt(u32, trailer[0..4], .little);
    const footer_start = bytes.len - parquet.trailer_len - flen;
    const md = try parquet.parseFooter(a, bytes[footer_start..][0..flen]);

    var starts = std.array_list.Managed(i64).init(a);
    for (md.row_groups) |g| for (g.columns) |c| try starts.append((c.meta.?).startOffset());
    std.mem.sort(i64, starts.items, {}, std.sort.asc(i64));

    for (md.row_groups) |g| for (g.columns) |c| {
        const meta = c.meta.?;
        const start = meta.startOffset();
        var end: i64 = @intCast(footer_start);
        for (starts.items) |s| if (s > start) {
            end = s;
            break;
        };
        try testing.expectEqual(end - start, meta.total_compressed_size);
    };
}

/// Test rows: column `c` of row `i` for the dictionary and byte-cap tests.
fn capValue(a: std.mem.Allocator, c: usize, i: usize) !Value {
    return switch (c) {
        0 => if (i % 13 == 0) .null else if (i < 3000) .{ .string = ([_][]const u8{ "red", "green", "blue" })[i % 3] } else .{ .string = try msgfmt.allocPrint(a, "s{d:0>40}", .{i}) },
        1 => if (i % 7 == 0) .null else .{ .int = if (i < 3000) @as(i64, @intCast(i % 4)) else @as(i64, @intCast(i)) * 1_000_003 },
        2 => .{ .string = try msgfmt.allocPrint(a, "u{d}", .{i % 1000}) },
        3 => .{ .decimal = .{ .unscaled = @as(i128, @intCast(i % 1000)) * 99_999_999_999, .scale = 2 } },
        4 => if (i == 5) .{ .string = blk: {
            const big = try a.alloc(u8, (dict_max_bytes * 3) / 2);
            @memset(big, 'z');
            break :blk big;
        } } else .{ .string = "x" },
        else => unreachable,
    };
}

const cap_schema = types.Schema{ .fields = &.{
    .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "i", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "u", .ty = types.Type.init(.string) },
    .{ .name = "d", .ty = types.Type.decimal(38, 2) },
    .{ .name = "big", .ty = types.Type.init(.string) },
} };

fn capBatch(a: std.mem.Allocator, lo: usize, hi: usize) !Batch {
    const cols = try a.alloc(column.Column, cap_schema.fields.len);
    for (cols, cap_schema.fields, 0..) |*c, f, ci| {
        var b = try column.Builder.initCapacity(a, f.ty, hi - lo);
        for (lo..hi) |i| try b.append(try capValue(a, ci, i));
        c.* = try b.finish();
    }
    return .{ .schema = &cap_schema, .columns = cols, .len = hi - lo };
}

fn expectCapRows(a: std.mem.Allocator, path: []const u8, n: usize) !void {
    const r = try pqdecode.Reader.open(a, path);
    var seen: usize = 0;
    while (try r.next(a)) |back| {
        for (0..back.len) |j| {
            for (back.columns, 0..) |col, ci| {
                const want = try capValue(a, ci, seen + j);
                const got = col.getValue(j);
                if (want == .null) {
                    try testing.expect(got.isNull());
                } else {
                    try testing.expectEqual(std.math.Order.eq, eval.compareValues(want, got).?);
                }
            }
        }
        seen += back.len;
    }
    try testing.expectEqual(n, seen);
}

test "a dictionary keeps no PLAIN copy, and one given up mid-chunk rebuilds it exactly" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "c.parquet" });

    var w = try Writer.open(a, path, cap_schema, .snappy, .truncate);
    try w.writeBatch(a, try capBatch(a, 0, 2000));
    for (w.cols[0..4]) |cb| {
        try testing.expect(cb.dict_ok);
        try testing.expectEqual(@as(usize, 0), cb.values.items.len);
        try testing.expectEqual(@as(usize, 0), cb.pages.items.len);
    }
    try testing.expect(!w.cols[4].dict_ok);
    const n = 20_000;
    try w.writeBatch(a, try capBatch(a, 2000, n));
    try testing.expect(!w.cols[0].dict_ok and !w.cols[1].dict_ok);
    try w.close();

    const bytes = try tmp.dir.readFileAlloc(a, "c.parquet", 1 << 24);
    const md = try parquet.parseFile(a, bytes);
    try testing.expectEqual(@as(usize, 1), md.row_groups.len);
    for (md.row_groups[0].columns, 0..) |c, ci| {
        const dict = std.mem.indexOfScalar(parquet.Encoding, c.meta.?.encodings, .rle_dictionary) != null;
        try testing.expectEqual(ci == 2 or ci == 3, dict);
    }
    try expectCapRows(a, path, n);
}

test "a dictionary that loses to PLAIN at the flush is rebuilt as PLAIN" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "l.parquet" });

    var w = try Writer.open(a, path, cap_schema, .snappy, .truncate);
    try w.writeBatch(a, try capBatch(a, 0, 1000));
    try testing.expect(w.cols[2].dict_ok and w.cols[3].dict_ok);
    try w.close();

    const bytes = try tmp.dir.readFileAlloc(a, "l.parquet", 1 << 24);
    const md = try parquet.parseFile(a, bytes);
    for (md.row_groups[0].columns[2..4]) |c|
        try testing.expect(std.mem.indexOfScalar(parquet.Encoding, c.meta.?.encodings, .rle_dictionary) == null);
    try expectCapRows(a, path, 1000);
}

test "a row group is flushed at its byte cap, not only at its row count" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "g.parquet" });

    var w = try Writer.open(a, path, cap_schema, .snappy, .truncate);
    w.group_bytes = 256 << 10;
    const n = 12_000;
    try w.writeBatch(a, try capBatch(a, 0, n / 2));
    try testing.expect(w.bufferedBytes() < w.group_bytes);
    try w.writeBatch(a, try capBatch(a, n / 2, n));
    try w.close();

    const bytes = try tmp.dir.readFileAlloc(a, "g.parquet", 1 << 24);
    const md = try parquet.parseFile(a, bytes);
    try testing.expect(md.row_groups.len >= 4);
    try expectCapRows(a, path, n);
}

test "a moderate write is one row group, whether written directly or through a unit encoder" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const schema = types.Schema{ .fields = &.{
        .{ .name = "id", .ty = types.Type.init(.int) },
        .{ .name = "tag", .ty = types.Type.init(.string).asNullable() },
        .{ .name = "note", .ty = types.Type.init(.string) },
    } };
    const n = 90_000;
    const step = 10_000;
    var batches: [n / step]Batch = undefined;
    for (&batches, 0..) |*bt, k| {
        const cols = try a.alloc(column.Column, 3);
        var bs: [3]column.Builder = undefined;
        for (&bs, schema.fields) |*b, f| b.* = try column.Builder.initCapacity(a, f.ty, step);
        for (k * step..(k + 1) * step) |i| {
            try bs[0].append(.{ .int = @intCast(i) });
            try bs[1].append(if (i % 9 == 0) .null else .{ .string = ([_][]const u8{ "a", "b", "c" })[i % 3] });
            try bs[2].append(.{ .string = try msgfmt.allocPrint(a, "note-{d:0>24}", .{i}) });
        }
        for (cols, &bs) |*c, *b| c.* = try b.finish();
        bt.* = .{ .schema = &schema, .columns = cols, .len = step };
    }
    for ([_]bool{ false, true }) |unit| {
        const name = if (unit) "unit.parquet" else "direct.parquet";
        const path = try std.fs.path.join(a, &.{ dir, name });
        var w = try Writer.open(a, path, schema, .snappy, .truncate);
        if (unit) {
            const u = try w.openUnit(a);
            for (batches) |bt| try u.vtable.write(u.ptr, a, bt);
            try u.vtable.seal(u.ptr);
            try u.vtable.commit(u.ptr);
        } else for (batches) |bt| try w.writeBatch(a, bt);
        try w.close();
        const bytes = try tmp.dir.readFileAlloc(a, name, 1 << 24);
        const md = try parquet.parseFile(a, bytes);
        try testing.expectEqual(@as(usize, 1), md.row_groups.len);
        try testing.expectEqual(@as(i64, n), md.row_groups[0].num_rows);
    }
}

/// Test rows: column `c` of row `i` for the encoding-choice test, `rnd` a
/// full-range 64-bit value of the row.
fn encValue(a: std.mem.Allocator, c: usize, i: usize, rnd: u64) !Value {
    const n: i64 = @intCast(i);
    return switch (c) {
        0 => .{ .int = n },
        1 => if (i % 10 == 9) .null else .{ .int = @divTrunc(n, 4) },
        2 => .{ .int = @mod(n, 5) * 100 },
        3 => .{ .int = @bitCast(rnd) },
        4 => .{ .date = @intCast(20_000 + @divTrunc(n, 10)) },
        5 => .{ .decimal = .{ .unscaled = @mod(n * 37, 1_000_003) - 500_000, .scale = 2 } },
        6 => .{ .string = try msgfmt.allocPrint(a, "https://example.com/catalog/item-{d:0>8}", .{i}) },
        7 => .{ .string = try msgfmt.allocPrint(a, "{x:0>16}", .{rnd}) },
        8 => if (i % 7 == 0) .null else .{ .string = ([_][]const u8{ "red", "green", "blue" })[i % 3] },
        9 => .{ .float = @as(f64, @floatFromInt(i)) * 0.5 },
        10 => .{ .bool = i % 3 == 0 },
        11 => .{ .decimal = .{ .unscaled = @as(i128, n) * 1_000_000_007, .scale = 2 } },
        else => unreachable,
    };
}

const enc_schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = types.Type.init(.int) },
    .{ .name = "key", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "code", .ty = types.Type.init(.int) },
    .{ .name = "rnd", .ty = types.Type.init(.int) },
    .{ .name = "day", .ty = types.Type.init(.date) },
    .{ .name = "amt", .ty = types.Type.decimal(9, 2) },
    .{ .name = "url", .ty = types.Type.init(.string) },
    .{ .name = "hex", .ty = types.Type.init(.string) },
    .{ .name = "cat", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "f", .ty = types.Type.init(.float) },
    .{ .name = "ok", .ty = types.Type.init(.bool) },
    .{ .name = "wide", .ty = types.Type.decimal(30, 2) },
} };

test "under `encodings = 'auto'` each chunk takes the DELTA encoding smaller than its dictionary and PLAIN, its pages saying so, written directly or through a unit encoder; `plain` keeps PLAIN and dictionary pages; every value reads back" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");

    const n = 30_000;
    const rnds = try a.alloc(u64, n);
    var x: u64 = 0x9E37_79B9_7F4A_7C15;
    for (rnds) |*r| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        r.* = x;
    }
    const cols = try a.alloc(column.Column, enc_schema.fields.len);
    for (cols, enc_schema.fields, 0..) |*c, f, ci| {
        var b = try column.Builder.initCapacity(a, f.ty, n);
        for (0..n) |i| try b.append(try encValue(a, ci, i, rnds[i]));
        c.* = try b.finish();
    }
    const batch = Batch{ .schema = &enc_schema, .columns = cols, .len = n };

    const D = parquet.Encoding;
    const auto = [_]D{ .delta_binary_packed, .delta_binary_packed, .rle_dictionary, .plain, .delta_binary_packed, .delta_binary_packed, .delta_byte_array, .delta_length_byte_array, .rle_dictionary, .plain, .plain, .plain };
    const plain = [_]D{ .plain, .rle_dictionary, .rle_dictionary, .plain, .rle_dictionary, .plain, .plain, .plain, .rle_dictionary, .plain, .plain, .plain };
    for ([_]struct { e: Encodings, unit: bool, want: []const D }{
        .{ .e = .auto, .unit = false, .want = &auto },
        .{ .e = .auto, .unit = true, .want = &auto },
        .{ .e = .plain, .unit = false, .want = &plain },
        .{ .e = .plain, .unit = true, .want = &plain },
    }, 0..) |tc, k| {
        const name = try msgfmt.allocPrint(a, "e{d}.parquet", .{k});
        const path = try std.fs.path.join(a, &.{ dir, name });
        var w = try Writer.open(a, path, enc_schema, .snappy, .truncate);
        w.encodings = tc.e;
        if (tc.unit) {
            const u = try w.openUnit(a);
            try u.vtable.write(u.ptr, a, batch);
            try u.vtable.seal(u.ptr);
            try u.vtable.commit(u.ptr);
        } else try w.writeBatch(a, batch);
        try w.close();

        const bytes = try tmp.dir.readFileAlloc(a, name, 1 << 24);
        const md = try parquet.parseFile(a, bytes);
        try testing.expectEqual(@as(usize, 1), md.row_groups.len);
        for (md.row_groups[0].columns, tc.want, 0..) |c, want, ci| {
            const meta = c.meta.?;
            errdefer std.debug.print("{s} column {s}: {any}\n", .{ @tagName(tc.e), enc_schema.fields[ci].name, meta.encodings });
            try testing.expectEqualSlices(D, &.{want}, meta.encodings);
            const page = try parquet.parsePageHeader(bytes[@intCast(meta.data_page_offset)..]);
            try testing.expectEqual(want, page.encoding);
        }

        const r = try pqdecode.Reader.open(a, path);
        var seen: usize = 0;
        while (try r.next(a)) |back| {
            for (0..back.len) |j| for (back.columns, 0..) |col, ci| {
                const want = try encValue(a, ci, seen + j, rnds[seen + j]);
                const got = col.getValue(j);
                if (want == .null) try testing.expect(got.isNull()) else try testing.expectEqual(std.math.Order.eq, eval.compareValues(want, got).?);
            };
            seen += back.len;
        }
        try testing.expectEqual(@as(usize, n), seen);
    }
}

test "a NULL in a REQUIRED column fails the write instead of writing a short page" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const kinds = [_]types.Type{ types.Type.init(.int), types.Type.init(.float), types.Type.init(.date), types.Type.init(.string), types.Type.decimal(10, 2), types.Type.init(.bool) };
    for (kinds, 0..) |t, k| {
        const path = try std.fs.path.join(a, &.{ dir, try msgfmt.allocPrint(a, "req{d}.parquet", .{k}) });
        const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = t }} };
        var w = try Writer.open(a, path, schema, .snappy, .truncate);
        defer w.abort();
        var xs = try column.Builder.initCapacity(a, t.asNullable(), 2);
        try xs.append(.null);
        try xs.append(.null);
        var cols = [_]column.Column{try xs.finish()};
        try testing.expectError(Error.ParquetNullInRequired, w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 2 }));
    }
}

test "a column of unknown type (a bare NULL) is written as a nullable string, not BOOLEAN" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "null.parquet" });
    const schema = types.Schema{ .fields = &.{.{ .name = "n", .ty = types.Type.unknownNull() }} };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    var xs = try column.Builder.initCapacity(a, schema.fields[0].ty, 1);
    try xs.append(.null);
    var cols = [_]column.Column{try xs.finish()};
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 1 });
    try w.close();
    const r = try pqdecode.Reader.open(a, path);
    defer r.close();
    try testing.expectEqual(types.TypeKind.string, r.schema.fields[0].ty.kind);
    try testing.expect(r.schema.fields[0].ty.nullable);
}

test "a projection naming a struct's field reads only that field's leaves, the struct typed by what it keeps" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "p.parquet" });
    const str = types.Type.init(.string).asNullable();
    const tags = types.Type{ .kind = .array, .nullable = true, .elem = &str };
    const inner = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "x", .ty = types.Type.init(.int).asNullable() }, .{ .name = "y", .ty = str } } };
    const rec = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "a", .ty = types.Type.init(.int).asNullable() }, .{ .name = "tags", .ty = tags }, .{ .name = "in", .ty = inner } } };
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = rec }} };
    var b = column.Builder.init(a, rec);
    try b.append(.{ .string = "{\"a\":1,\"tags\":[\"t\"],\"in\":{\"x\":7,\"y\":\"q\"}}" });
    try b.append(.null);
    var cols = [_]column.Column{try b.finish()};
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 2 });
    try w.close();

    const want = [_][]const u8{ "s.a", "s.in.x" };
    const r = try pqdecode.Reader.openProjected(a, path, &want);
    try testing.expectEqual(@as(usize, 2), r.leaves.len);
    try testing.expectEqualStrings("struct(a int, in struct(x int))", try r.schema.fields[0].ty.name(a));
    const got = (try r.next(a)).?;
    try expectText("{\"a\":1,\"in\":{\"x\":7}}", got.columns[0].getValue(0));
    try testing.expect(got.columns[0].getValue(1).isNull());

    const whole = [_][]const u8{ "s.a", "s" };
    const rw = try pqdecode.Reader.openProjected(a, path, &whole);
    try testing.expectEqual(@as(usize, 4), rw.leaves.len);
}

test "a bound on a struct's field skips the row groups its leaf's statistics rule out; one under a list never does" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "g.parquet" });
    const int = types.Type.init(.int).asNullable();
    const ids = types.Type{ .kind = .array, .nullable = true, .elem = &int };
    const rec = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "id", .ty = int }, .{ .name = "ids", .ty = ids } } };
    const schema = types.Schema{ .fields = &.{.{ .name = "doc", .ty = rec }} };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    w.group_rows = 2;
    var b = column.Builder.init(a, rec);
    for (0..6) |i| try b.append(.{ .string = try std.fmt.allocPrint(a, "{{\"id\":{d},\"ids\":[{d}]}}", .{ i, i }) });
    var cols = [_]column.Column{try b.finish()};
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 6 });
    try w.close();

    const r = try pqdecode.Reader.open(a, path);
    try testing.expectEqual(@as(usize, 3), r.md.row_groups.len);
    const hits = [_]pqdecode.Bound{.{ .column = "doc.id", .op = .ge, .value = .{ .int = 4 } }};
    var kept: usize = 0;
    for (r.md.row_groups) |g| kept += @intFromBool(pqdecode.groupMayMatch(r.md.schema, r.leaves, g, &hits));
    try testing.expectEqual(@as(usize, 1), kept);
    const listed = [_]pqdecode.Bound{.{ .column = "doc.ids.list.element", .op = .ge, .value = .{ .int = 4 } }};
    for (r.md.row_groups) |g| try testing.expect(pqdecode.groupMayMatch(r.md.schema, r.leaves, g, &listed));
}

test "a decimal with digits past its column's scale fails the write, naming the column, rather than being rounded" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "d.parquet" });
    const ty = types.Type.decimal(38, 2).asNullable();
    const schema = types.Schema{ .fields = &.{.{ .name = "amount", .ty = ty }} };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    defer w.abort();
    var xs = try column.Builder.initCapacity(a, ty, 2);
    try xs.append(.{ .decimal = .{ .unscaled = 1500, .scale = 3 } });
    try xs.append(.{ .decimal = .{ .unscaled = 1234, .scale = 3 } });
    var cols = [_]column.Column{try xs.finish()};
    try testing.expectError(Error.DecimalDropsDigits, w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 2 }));
    try testing.expect(std.mem.indexOf(u8, eval.takeFailure(Error.DecimalDropsDigits).?, "`amount`") != null);
}

test "writesAsIs: every scalar column this writer writes comes back as it went, and what it would widen or re-annotate does not" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "all.parquet" });
    const kinds = [_]types.Type{
        types.Type.init(.int),    types.Type.init(.float),   types.Type.init(.bool),    types.Type.init(.string),
        types.Type.init(.bytes),  types.Type.init(.date),    types.Type.init(.time),    types.Type.init(.timestamp),
        types.Type.decimal(9, 2), types.Type.decimal(18, 4), types.Type.decimal(30, 5),
    };
    var fields: [kinds.len]types.Schema.Field = undefined;
    var cols: [kinds.len]column.Column = undefined;
    for (kinds, &fields, &cols, 0..) |k, *f, *c, i| {
        f.* = .{ .name = try std.fmt.allocPrint(a, "c{d}", .{i}), .ty = k.asNullable() };
        var b = column.Builder.init(a, f.ty);
        try b.append(.null);
        c.* = try b.finish();
    }
    const schema = types.Schema{ .fields = &fields };
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 1 });
    try w.close();
    const md = try parquet.parseFile(a, try std.fs.cwd().readFileAlloc(a, path, 1 << 20));
    for (md.schema[1..]) |e| testing.expect(writesAsIs(e)) catch |err| {
        std.debug.print("{s} does not come back as written\n", .{e.name});
        return err;
    };

    const tu = @import("testing_util.zig");
    const refused = [_]parquet.SchemaElement{
        .{ .name = "i32", .ty = .int32 },
        .{ .name = "f32", .ty = .float },
        .{ .name = "i96", .ty = .int96 },
        .{ .name = "u32", .ty = .int32, .converted_type = 13 },
        .{ .name = "json", .ty = .byte_array, .converted_type = 19 },
        .{ .name = "ts_conv", .ty = .int64, .converted_type = logical.conv_timestamp_micros },
        tu.logical(.int64, .{ .timestamp = .{ .adjusted_to_utc = false, .unit = .millis } }),
        tu.logical(.int64, .{ .timestamp = .{ .adjusted_to_utc = true, .unit = .micros } }),
        tu.logical(.fixed_len_byte_array, .{ .decimal = .{ .scale = 2, .precision = 12 } }),
        .{ .name = "rep", .ty = .int64, .repetition = .repeated },
    };
    for (refused) |e| testing.expect(!writesAsIs(e)) catch |err| {
        std.debug.print("{s} {any} was taken as written alike\n", .{ e.name, e.ty });
        return err;
    };
    const taken = [_]parquet.SchemaElement{
        .{ .name = "i64", .ty = .int64, .converted_type = 18 },
        .{ .name = "utf8", .ty = .byte_array, .converted_type = logical.conv_utf8, .repetition = .required },
        tu.logical(.int64, .{ .timestamp = .{ .adjusted_to_utc = false, .unit = .micros } }),
        tu.logical(.byte_array, .string),
    };
    for (taken) |e| try testing.expect(writesAsIs(e));
}
