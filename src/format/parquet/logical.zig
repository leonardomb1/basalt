//! Parquet's logical and converted types onto basalt types: temporal units, decimals,
//! JSON, and the unit, sign and decimal rules the page kernel converts values by.

const Error = @import("read.zig").Error;
const parquet = @import("footer.zig");
const std = @import("std");
const types = @import("../../lang/types.zig");
const civil = @import("../../base/civil.zig");
const eval = @import("../../exec/eval.zig");

pub const conv_utf8 = 0;
pub const conv_map = 1;
pub const conv_list = 3;
const conv_enum = 4;
pub const conv_decimal = 5;
pub const conv_date = 6;
const conv_time_millis = 7;
pub const conv_time_micros = 8;
const conv_timestamp_millis = 9;
pub const conv_timestamp_micros = 10;
const conv_uint8 = 11;
const conv_uint16 = 12;
const conv_uint32 = 13;
const conv_uint64 = 14;
pub const conv_int8 = 15;
pub const conv_int16 = 16;
pub const conv_int32 = 17;
const conv_int64 = 18;
const conv_json = 19;
const conv_bson = 20;
const logical = @import("testing_util.zig").logical;
const testing = std.testing;

/// The unit a TIME or TIMESTAMP column counts in, which the page kernel reads as
/// micros through `civil.Tick.toMicros`: the logical type's, else a
/// millisecond converted type's, else micros.
pub fn temporalTick(e: parquet.SchemaElement) civil.Tick {
    if (e.logical_type) |lt| switch (lt) {
        .time, .timestamp => |tt| return tickOf(tt.unit),
        else => {},
    };
    const c = e.converted_type orelse return .us;
    return switch (c) {
        conv_time_millis, conv_timestamp_millis => .ms,
        else => .us,
    };
}

fn tickOf(unit: parquet.TimeUnit) civil.Tick {
    return switch (unit) {
        .millis => .ms,
        .micros => .us,
        .nanos => .ns,
    };
}

/// Modern writers omit the ConvertedType for naive and nanosecond timestamps, so
/// the logical type is preferred. `isAdjustedToUTC` is dropped: basalt has no
/// zoned timestamp, so a UTC instant reads as its UTC wall-clock.
pub fn basaltType(e: parquet.SchemaElement) Error!types.Type {
    const phys = e.ty orelse return Error.UnsupportedParquetSchema;
    if (unsignedBits(e)) |bits| {
        const want: parquet.PhysicalType = if (bits == 64) .int64 else .int32;
        if (phys != want) return unsignedOnWrongPhysical(e, bits, phys, want);
    }
    var t = try logicalBasaltType(e, phys) orelse try convertedBasaltType(e, phys);
    if (e.repetition orelse .required != .required) t = t.asNullable();
    return t;
}

/// An unsigned annotation on a physical type the spec does not allow it on, a
/// UINT64 on anything but INT64 or a narrower one on anything but INT32, is a
/// corrupt file, as DuckDB refuses it.
fn unsignedOnWrongPhysical(e: parquet.SchemaElement, bits: u8, phys: parquet.PhysicalType, want: parquet.PhysicalType) Error {
    var buf: [256]u8 = undefined;
    const msg = std.fmt.bufPrint(&buf, "parquet column `{s}` is a {d}-bit unsigned integer stored as {s}; the format allows it only as {s}", .{ e.name, bits, phys.label(), want.label() }) catch "a parquet unsigned integer on the wrong physical type";
    return @errorCast(eval.explain(Error.CorruptParquetPage, msg));
}

/// Null when the logical type is absent, says nothing basalt acts on, or does
/// not fit its physical type, deferring to the converted type.
fn logicalBasaltType(e: parquet.SchemaElement, phys: parquet.PhysicalType) Error!?types.Type {
    const lt = e.logical_type orelse return null;
    const is_bytes = phys == .byte_array or phys == .fixed_len_byte_array;
    return switch (lt) {
        .string, .@"enum", .json, .bson => if (is_bytes) types.Type.init(.string) else null,
        .date => if (phys == .int32) types.Type.init(.date) else null,
        .time => |tt| switch (phys) {
            .int32 => if (tt.unit == .millis) types.Type.init(.time) else null,
            .int64 => if (tt.unit != .millis) types.Type.init(.time) else null,
            else => null,
        },
        .timestamp => if (phys == .int64) types.Type.init(.timestamp) else null,
        .decimal => |d| switch (phys) {
            .int32, .int64, .byte_array, .fixed_len_byte_array => try decimalOf(.{
                .name = e.name,
                .precision = d.precision,
                .scale = d.scale,
            }),
            else => null,
        },
        .integer => if (phys == .int32 or phys == .int64) intType(e) else null,
        .uuid, .other => null,
    };
}

fn convertedBasaltType(e: parquet.SchemaElement, phys: parquet.PhysicalType) Error!types.Type {
    const conv = e.converted_type;
    return switch (phys) {
        .boolean => types.Type.init(.bool),
        .int32 => blk: {
            if (conv) |c| {
                if (c == conv_date) break :blk types.Type.init(.date);
                if (c == conv_time_millis) break :blk types.Type.init(.time);
                if (c == conv_decimal) break :blk try decimalOf(e);
            }
            break :blk intType(e);
        },
        .int64 => blk: {
            if (conv) |c| {
                if (c == conv_timestamp_millis or c == conv_timestamp_micros)
                    break :blk types.Type.init(.timestamp);
                if (c == conv_time_micros) break :blk types.Type.init(.time);
                if (c == conv_decimal) break :blk try decimalOf(e);
            }
            break :blk intType(e);
        },
        .float, .double => types.Type.init(.float),
        .int96 => types.Type.init(.timestamp),
        .byte_array, .fixed_len_byte_array => blk: {
            if (conv) |c| {
                if (c == conv_utf8 or c == conv_json or c == conv_bson)
                    break :blk types.Type.init(.string);
                if (c == conv_decimal) break :blk try decimalOf(e);
            }
            break :blk types.Type.init(.bytes);
        },
        else => Error.UnsupportedParquetSchema,
    };
}

/// What a leaf's annotations say its values are, the same however a writer spelled
/// it: by a logical type, by the converted type it replaced (a converted temporal is
/// UTC-adjusted, as the spec defines it), or by nothing on a physical type whose bare
/// form already says it (a bare INT32 or INT64 is a signed integer of its width).
pub const Meaning = union(enum) {
    none,
    string,
    @"enum",
    uuid,
    json,
    bson,
    date,
    decimal: struct { precision: i32, scale: i32 },
    time: struct { unit: parquet.TimeUnit, utc: bool },
    timestamp: struct { unit: parquet.TimeUnit, utc: bool },
    integer: struct { bits: i8, signed: bool },
    other,
};

pub fn meaning(e: parquet.SchemaElement) Meaning {
    if (e.logical_type) |lt| return switch (lt) {
        .string => .string,
        .@"enum" => .@"enum",
        .uuid => .uuid,
        .json => .json,
        .bson => .bson,
        .date => .date,
        .decimal => |d| .{ .decimal = .{ .precision = d.precision, .scale = d.scale } },
        .time => |tt| .{ .time = .{ .unit = tt.unit, .utc = tt.adjusted_to_utc } },
        .timestamp => |tt| .{ .timestamp = .{ .unit = tt.unit, .utc = tt.adjusted_to_utc } },
        .integer => |it| .{ .integer = .{ .bits = it.bit_width, .signed = it.signed } },
        .other => .other,
    };
    if (e.converted_type) |c| return switch (c) {
        conv_utf8 => .string,
        conv_enum => .@"enum",
        conv_decimal => .{ .decimal = .{ .precision = e.precision orelse 0, .scale = e.scale orelse 0 } },
        conv_date => .date,
        conv_time_millis => .{ .time = .{ .unit = .millis, .utc = true } },
        conv_time_micros => .{ .time = .{ .unit = .micros, .utc = true } },
        conv_timestamp_millis => .{ .timestamp = .{ .unit = .millis, .utc = true } },
        conv_timestamp_micros => .{ .timestamp = .{ .unit = .micros, .utc = true } },
        conv_uint8 => .{ .integer = .{ .bits = 8, .signed = false } },
        conv_uint16 => .{ .integer = .{ .bits = 16, .signed = false } },
        conv_uint32 => .{ .integer = .{ .bits = 32, .signed = false } },
        conv_uint64 => .{ .integer = .{ .bits = 64, .signed = false } },
        conv_int8 => .{ .integer = .{ .bits = 8, .signed = true } },
        conv_int16 => .{ .integer = .{ .bits = 16, .signed = true } },
        conv_int32 => .{ .integer = .{ .bits = 32, .signed = true } },
        conv_int64 => .{ .integer = .{ .bits = 64, .signed = true } },
        conv_json => .json,
        conv_bson => .bson,
        else => .other,
    };
    return switch (e.ty orelse return .other) {
        .int32 => .{ .integer = .{ .bits = 32, .signed = true } },
        .int64 => .{ .integer = .{ .bits = 64, .signed = true } },
        else => .none,
    };
}

/// The width of an unsigned integer column (`INTEGER(n, false)` or `UINT_n`), whose
/// physical value is stored sign-extended; null for a signed one.
pub fn unsignedBits(e: parquet.SchemaElement) ?u8 {
    if (e.logical_type) |lt| switch (lt) {
        .integer => |it| return if (it.signed) null else @intCast(@max(8, it.bit_width)),
        else => return null,
    };
    return switch (e.converted_type orelse return null) {
        conv_uint8 => 8,
        conv_uint16 => 16,
        conv_uint32 => 32,
        conv_uint64 => 64,
        else => null,
    };
}

/// An integer column's type: `types.unsignedType` for an unsigned one, so a UINT64
/// is the exact DECIMAL(20,0).
fn intType(e: parquet.SchemaElement) types.Type {
    const bits = unsignedBits(e) orelse return types.Type.init(.int);
    return types.unsignedType(bits);
}

/// A decimal past basalt's 38 digits, or a scale outside its precision, is
/// refused rather than clamped, which read every value at the wrong scale.
fn decimalOf(e: parquet.SchemaElement) Error!types.Type {
    const p = e.precision orelse 38;
    const s = e.scale orelse 0;
    if (p < 1 or p > 38 or s < 0 or s > p) {
        var buf: [256]u8 = undefined;
        const msg = std.fmt.bufPrint(&buf, "parquet column `{s}` is DECIMAL({d}, {d}); basalt reads a decimal of 1 to 38 digits with a scale from 0 to its precision", .{ e.name, p, s }) catch "a parquet decimal past 38 digits";
        return @errorCast(eval.explain(Error.UnsupportedParquetSchema, msg));
    }
    return types.Type.decimal(@intCast(p), @intCast(s));
}

test "physical plus converted type maps onto a basalt type" {
    const opt = parquet.Repetition.optional;
    try testing.expectEqual(types.TypeKind.int, (try basaltType(.{ .ty = .int32, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.date, (try basaltType(.{ .ty = .int32, .converted_type = 6, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.timestamp, (try basaltType(.{ .ty = .int64, .converted_type = 10, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.timestamp, (try basaltType(.{ .ty = .int96, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.float, (try basaltType(.{ .ty = .double, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.bytes, (try basaltType(.{ .ty = .byte_array, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.string, (try basaltType(.{ .ty = .byte_array, .converted_type = 0, .repetition = opt })).kind);
    try testing.expectEqual(types.TypeKind.decimal, (try basaltType(.{ .ty = .int64, .converted_type = 5, .precision = 18, .scale = 4, .repetition = opt })).kind);

    try testing.expect((try basaltType(.{ .ty = .int32, .repetition = .required })).nullable == false);
    try testing.expect((try basaltType(.{ .ty = .int32, .repetition = opt })).nullable);
    try testing.expectError(Error.UnsupportedParquetSchema, basaltType(.{ .num_children = 2 }));
}

test "a decimal past 38 digits, or with a scale outside its precision, is refused naming its column" {
    const bad = [_]parquet.SchemaElement{
        .{ .ty = .fixed_len_byte_array, .converted_type = conv_decimal, .precision = 76, .scale = 38 },
        .{ .ty = .fixed_len_byte_array, .converted_type = conv_decimal, .precision = 50, .scale = 45 },
        logical(.fixed_len_byte_array, .{ .decimal = .{ .precision = 45, .scale = 40 } }),
        .{ .ty = .int64, .converted_type = conv_decimal, .precision = 10, .scale = 12 },
        .{ .ty = .int32, .converted_type = conv_decimal, .precision = 9, .scale = -1 },
    };
    for (bad) |e| {
        var named = e;
        named.name = "amount";
        try testing.expectError(Error.UnsupportedParquetSchema, basaltType(named));
        const msg = eval.takeFailure(Error.UnsupportedParquetSchema) orelse return error.TestExpectedFailNote;
        try testing.expect(std.mem.indexOf(u8, msg, "parquet column `amount` is DECIMAL(") != null);
    }
    const max = try basaltType(.{ .ty = .fixed_len_byte_array, .converted_type = conv_decimal, .precision = 38, .scale = 38 });
    try testing.expectEqual(@as(u8, 38), max.precision);
    try testing.expectEqual(@as(u8, 38), max.scale);
}

test "unsigned columns know their width; a UINT64 is DECIMAL(20,0) and a narrower one INT" {
    const u32c = logical(.int32, .{ .integer = .{ .bit_width = 32, .signed = false } });
    try testing.expectEqual(@as(?u8, 32), unsignedBits(u32c));
    try testing.expectEqual(@as(?u8, null), unsignedBits(logical(.int32, .{ .integer = .{ .bit_width = 32, .signed = true } })));
    try testing.expectEqual(@as(?u8, 16), unsignedBits(.{ .ty = .int32, .converted_type = 12 }));
    try testing.expectEqual(@as(?u8, null), unsignedBits(.{ .ty = .int32 }));
    const u64c = logical(.int64, .{ .integer = .{ .bit_width = 64, .signed = false } });
    try testing.expectEqual(@as(?u8, 64), unsignedBits(u64c));
    const dec = try basaltType(u64c);
    try testing.expectEqual(types.TypeKind.decimal, dec.kind);
    try testing.expectEqual(@as(u8, 20), dec.precision);
    try testing.expectEqual(@as(u8, 0), dec.scale);
    try testing.expectEqual(types.TypeKind.decimal, (try basaltType(.{ .ty = .int64, .converted_type = 14 })).kind);
    try testing.expectEqual(types.TypeKind.int, (try basaltType(u32c)).kind);
}

test "an unsigned annotation is refused on any physical type but its own: UINT64 on INT64, narrower on INT32" {
    const bad = [_]parquet.SchemaElement{
        logical(.int32, .{ .integer = .{ .bit_width = 64, .signed = false } }),
        logical(.int64, .{ .integer = .{ .bit_width = 32, .signed = false } }),
        logical(.int64, .{ .integer = .{ .bit_width = 8, .signed = false } }),
        logical(.byte_array, .{ .integer = .{ .bit_width = 64, .signed = false } }),
        .{ .ty = .int32, .converted_type = conv_uint64 },
        .{ .ty = .int96, .converted_type = conv_uint64 },
        .{ .ty = .int64, .converted_type = conv_uint8 },
        .{ .ty = .int64, .converted_type = conv_uint16 },
        .{ .ty = .int64, .converted_type = conv_uint32 },
        .{ .ty = .double, .converted_type = conv_uint32 },
    };
    for (bad) |e| {
        var named = e;
        named.name = "qty";
        try testing.expectError(Error.CorruptParquetPage, basaltType(named));
        const msg = eval.takeFailure(Error.CorruptParquetPage) orelse return error.TestExpectedFailNote;
        try testing.expect(std.mem.indexOf(u8, msg, "parquet column `qty` is a ") != null);
        try testing.expect(std.mem.indexOf(u8, msg, "-bit unsigned integer stored as ") != null);
    }
    const good = [_]parquet.SchemaElement{
        logical(.int64, .{ .integer = .{ .bit_width = 64, .signed = false } }),
        logical(.int32, .{ .integer = .{ .bit_width = 16, .signed = false } }),
        logical(.int64, .{ .integer = .{ .bit_width = 32, .signed = true } }),
        .{ .ty = .int64, .converted_type = conv_uint64 },
        .{ .ty = .int32, .converted_type = conv_uint8 },
    };
    for (good) |e| _ = try basaltType(e);
}

test "an unsigned annotation on a physical type code the format does not define is refused, naming it unknown" {
    const e: parquet.SchemaElement = .{ .name = "qty", .ty = @enumFromInt(42), .converted_type = conv_uint64 };
    try testing.expectError(Error.CorruptParquetPage, basaltType(e));
    const msg = eval.takeFailure(Error.CorruptParquetPage) orelse return error.TestExpectedFailNote;
    try testing.expect(std.mem.indexOf(u8, msg, "stored as an unknown type") != null);
}

fn micros(t: civil.Tick, x: i64) !i64 {
    return t.toMicros(x);
}

test "temporal tick converts millisecond columns and leaves micros alone" {
    try testing.expectEqual(civil.Tick.ms, temporalTick(.{ .converted_type = 9 }));
    try testing.expectEqual(civil.Tick.ms, temporalTick(.{ .converted_type = 7 }));
    try testing.expectEqual(civil.Tick.us, temporalTick(.{ .converted_type = 10 }));
    try testing.expectEqual(civil.Tick.us, temporalTick(.{}));

    try testing.expectEqual(@as(i64, 1_583_298_367_123_000), try micros(.ms, 1_583_298_367_123));
    try testing.expectEqual(@as(i64, 1_583_298_367_123), try micros(.us, 1_583_298_367_123));
}

test "civil.Tick micros equal the old TemporalScale on every unit and edge, and fail where it saturated (D2)" {
    const old = struct {
        fn oldScaleApply(mul: i64, div: i64, x: i64) ?i64 {
            const m = std.math.mul(i64, x, mul) catch return null;
            return if (div == 1) m else @divFloor(m, div);
        }
    };
    const max = std.math.maxInt(i64);
    const min = std.math.minInt(i64);
    const xs = [_]i64{ 0, 1, -1, 999, -999, 1000, -1000, 1001, -1001, 1999, -1_001, max, min, max - 1, min + 1, max / 1000, max / 1000 + 1, max / 1000 - 1, min / 1000, min / 1000 - 1, min / 1000 + 1, max / 10, 1_583_298_367_123, -1_583_298_367_123 };
    const units = [_]struct { parquet.TimeUnit, i64, i64 }{ .{ .millis, 1000, 1 }, .{ .micros, 1, 1 }, .{ .nanos, 1, 1000 } };
    for (units) |u| for (xs) |x| {
        const e = logical(.int64, .{ .timestamp = .{ .unit = u[0] } });
        try testing.expectEqual(old.oldScaleApply(u[1], u[2], x), micros(temporalTick(e), x) catch null);
    };
}

test "a LogicalType-only TIMESTAMP reads as timestamp in every unit" {
    const want: i64 = 1_767_268_800_000_000;
    inline for (.{
        .{ parquet.TimeUnit.millis, want / 1000 },
        .{ parquet.TimeUnit.micros, want },
        .{ parquet.TimeUnit.nanos, want * 1000 },
    }) |c| {
        const e = logical(.int64, .{ .timestamp = .{ .unit = c[0] } });
        try testing.expectEqual(types.TypeKind.timestamp, (try basaltType(e)).kind);
        try testing.expectEqual(want, try micros(temporalTick(e), c[1]));
    }
    const utc = logical(.int64, .{ .timestamp = .{ .adjusted_to_utc = true, .unit = .nanos } });
    try testing.expectEqual(types.TypeKind.timestamp, (try basaltType(utc)).kind);
}

test "nanoseconds floor to micros, including before 1970; millis past i64 are an overflow, not a clamp (D2)" {
    try testing.expectEqual(@as(i64, 1), try micros(.ns, 1_999));
    try testing.expectEqual(@as(i64, -1), try micros(.ns, -1));
    try testing.expectEqual(@as(i64, -2), try micros(.ns, -1_001));
    try testing.expectError(error.Overflow, micros(.ms, std.math.maxInt(i64) / 10));
    try testing.expectError(error.Overflow, micros(.ms, std.math.minInt(i64) / 1000 - 1));
}

test "a LogicalType-only TIME reads as time in millis and micros" {
    const want: i64 = 3_720_000_000;
    const ms = logical(.int32, .{ .time = .{ .unit = .millis } });
    try testing.expectEqual(types.TypeKind.time, (try basaltType(ms)).kind);
    try testing.expectEqual(want, try micros(temporalTick(ms), want / 1000));
    const us = logical(.int64, .{ .time = .{ .unit = .micros } });
    try testing.expectEqual(types.TypeKind.time, (try basaltType(us)).kind);
    try testing.expectEqual(want, try micros(temporalTick(us), want));
    const ns = logical(.int64, .{ .time = .{ .unit = .nanos } });
    try testing.expectEqual(types.TypeKind.time, (try basaltType(ns)).kind);
    try testing.expectEqual(want, try micros(temporalTick(ns), want * 1000));
}

test "LogicalType DATE, DECIMAL, STRING and INTEGER map without a ConvertedType" {
    try testing.expectEqual(types.TypeKind.date, (try basaltType(logical(.int32, .date))).kind);
    const dec = try basaltType(logical(.fixed_len_byte_array, .{ .decimal = .{ .scale = 2, .precision = 12 } }));
    try testing.expectEqual(types.TypeKind.decimal, dec.kind);
    try testing.expectEqual(@as(u8, 12), dec.precision);
    try testing.expectEqual(@as(u8, 2), dec.scale);
    try testing.expectEqual(types.TypeKind.string, (try basaltType(logical(.byte_array, .string))).kind);
    try testing.expectEqual(types.TypeKind.string, (try basaltType(logical(.byte_array, .json))).kind);
    try testing.expectEqual(types.TypeKind.int, (try basaltType(logical(.int32, .{ .integer = .{ .bit_width = 8, .signed = false } }))).kind);
    try testing.expectEqual(types.TypeKind.bytes, (try basaltType(logical(.fixed_len_byte_array, .uuid))).kind);
    try testing.expectEqual(types.TypeKind.bytes, (try basaltType(logical(.byte_array, .{ .timestamp = .{} }))).kind);
}

test "LogicalType wins over a ConvertedType, and agreeing annotations stay put" {
    var both = logical(.int64, .{ .timestamp = .{ .adjusted_to_utc = true, .unit = .millis } });
    both.converted_type = 9;
    try testing.expectEqual(types.TypeKind.timestamp, (try basaltType(both)).kind);
    try testing.expectEqual(civil.Tick.ms, temporalTick(both));

    var dec = logical(.int64, .{ .decimal = .{ .scale = 4, .precision = 18 } });
    dec.converted_type = 5;
    dec.scale = 4;
    dec.precision = 18;
    const d = try basaltType(dec);
    try testing.expectEqual(@as(u8, 18), d.precision);
    try testing.expectEqual(@as(u8, 4), d.scale);

    var other = logical(.int32, .other);
    other.converted_type = 6;
    try testing.expectEqual(types.TypeKind.date, (try basaltType(other)).kind);
}

test "meaning: the same annotation spelled by a logical type, a converted type or a bare physical type" {
    const tu = @import("testing_util.zig");
    try testing.expectEqual(meaning(.{ .ty = .int64 }), meaning(.{ .ty = .int64, .converted_type = conv_int64 }));
    try testing.expectEqual(meaning(.{ .ty = .int64 }), meaning(tu.logical(.int64, .{ .integer = .{ .bit_width = 64, .signed = true } })));
    try testing.expectEqual(meaning(.{ .ty = .byte_array, .converted_type = conv_utf8 }), meaning(tu.logical(.byte_array, .string)));
    try testing.expectEqual(Meaning{ .timestamp = .{ .unit = .micros, .utc = true } }, meaning(.{ .ty = .int64, .converted_type = conv_timestamp_micros }));
    try testing.expect(!std.meta.eql(meaning(.{ .ty = .byte_array, .converted_type = conv_json }), meaning(tu.logical(.byte_array, .string))));
    try testing.expectEqual(Meaning.none, meaning(.{ .ty = .byte_array }));
    try testing.expectEqual(Meaning{ .integer = .{ .bits = 32, .signed = false } }, meaning(.{ .ty = .int32, .converted_type = conv_uint32 }));
}
