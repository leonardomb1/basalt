//! Arrow IPC writer: the `--format arrow` stdout sink (stream format) and the
//! `LOAD INTO 'x.arrow'` file sink (`.feather` and `.ipc` too; `.arrows` writes the
//! stream format), through `Output` to a local file or an object, replaced and
//! never appended to; its footer repeats the schema and indexes every batch's
//! block, for random access.
//!
//! The columnar store is already Arrow's layout for most of what it holds:
//! the validity bitmap is LSB-first with 1 = valid, strings and bytes are an
//! i32 offsets buffer over one values buffer, and the fixed-width stores are
//! contiguous host-order slices. Those are written as they are. Two kinds are
//! repacked per batch: bools (one byte per row here, one bit in Arrow) and
//! decimals (an i128 with a per-value scale here, sixteen bytes at the column's
//! declared scale in Arrow). Dates go out as Date32, times and timestamps in
//! microseconds, which is what the engine keeps. A column of no type (a bare
//! `NULL`) goes out as its `sinkType`, an all-null `utf8`.
//!
//! One record batch per engine batch, framed as the streaming format: a
//! continuation marker, the FlatBuffer message length padded to eight, the
//! message, then the body with every buffer padded to eight. The schema message
//! is written at init, so a run that produced no rows still yields a valid
//! stream, which is what lets a consumer tell an empty result from a failed one.
//! Every column is declared nullable, since the engine's nullability flag is a
//! plan-time promise and the bitmap is the truth. A list, struct or map is written
//! as Arrow's own nested types, which share basalt's layout: a list's i32 offsets
//! over one child, a struct's children, a map's list of key and value structs.
//!
//! Self-description: a script may print several results back to back, so each
//! stream says which one it is. The schema message carries `custom_metadata`
//! (`basalt.statement`, `basalt.kind`, `basalt.line`, `basalt.col`), and just
//! before the end-of-stream marker a zero-row record batch carries the totals in
//! its message's `custom_metadata` (`basalt.rows`, `basalt.elapsed_ms`,
//! `basalt.truncated`). Both are plain Arrow: a reader that ignores metadata sees
//! the same table, one empty batch longer.

const std = @import("std");
const builtin = @import("builtin");
const types = @import("../../lang/types.zig");
const column = @import("../../exec/column.zig");
const Column = column.Column;
const Batch = @import("../../exec/batch.zig").Batch;
const driver = @import("../../exec/driver.zig");
const Output = @import("../output.zig").Output;
const flatbuf = @import("flatbuf.zig");
const decimal = @import("../../base/decimal.zig");
const decimal_ops = @import("../../exec/decimal_ops.zig");
const littleEndian128 = @import("../../base/decimal.zig").littleEndian128;

comptime {
    if (builtin.cpu.arch.endian() != .little)
        @compileError("the arrow writer emits host-order buffers and declares them little-endian");
}

const continuation: u32 = 0xFFFFFFFF;
const version_v5: i16 = 4;

const Header = enum(u8) { schema = 1, record_batch = 3 };

const TypeTag = enum(u8) { int = 2, floating_point = 3, binary = 4, utf8 = 5, bool = 6, decimal = 7, date = 8, time = 9, timestamp = 10, list = 12, struct_ = 13, map = 17 };

pub const KeyValue = struct { key: []const u8, value: []const u8 };

pub const StreamWriter = struct {
    out: *std.Io.Writer,
    fb: flatbuf.Builder,
    gpa: std.mem.Allocator,
    schema: types.Schema,
    written: u64 = 0,
    blocks: ?*std.array_list.Managed(i64) = null,

    pub fn init(gpa: std.mem.Allocator, out: *std.Io.Writer, schema: types.Schema, meta: []const KeyValue) !StreamWriter {
        return initAt(gpa, out, schema, meta, 0, null);
    }

    pub fn initAt(gpa: std.mem.Allocator, out: *std.Io.Writer, schema: types.Schema, meta: []const KeyValue, base: u64, blocks: ?*std.array_list.Managed(i64)) !StreamWriter {
        var self = StreamWriter{ .out = out, .fb = try flatbuf.Builder.init(gpa, 1024), .gpa = gpa, .schema = schema, .written = base, .blocks = blocks };
        errdefer self.fb.deinit();
        try self.writeSchema(schema, meta);
        return self;
    }

    pub fn deinit(self: *StreamWriter) void {
        self.fb.deinit();
    }

    pub fn finish(self: *StreamWriter) !void {
        try self.out.writeInt(u32, continuation, .little);
        try self.out.writeInt(u32, 0, .little);
        self.written += 8;
        try self.out.flush();
    }

    /// The trailer: a zero-row batch carrying `meta`. Every column, and every child
    /// of a list, map or struct, gets its node and as many zero-length buffers as its
    /// layout has (`emptyLayout`), which is what a reader checks.
    pub fn writeTrailer(self: *StreamWriter, meta: []const KeyValue) !void {
        const fb = &self.fb;
        fb.reset();
        var nodes = std.array_list.Managed(i64).init(self.gpa);
        defer nodes.deinit();
        var bufs = std.array_list.Managed(i64).init(self.gpa);
        defer bufs.deinit();
        for (self.schema.fields) |f| try emptyLayout(f.ty, &nodes, &bufs);
        const kv = try keyValues(fb, self.gpa, meta);
        const nodes_vec = try fb.createI64PairVector(nodes.items);
        const bufs_vec = try fb.createI64PairVector(bufs.items);
        try fb.startTable(5);
        try fb.addInt(i64, 0, 0);
        try fb.addOffset(1, nodes_vec);
        try fb.addOffset(2, bufs_vec);
        const rb = try fb.endTable();
        try fb.startTable(5);
        try fb.addInt(i16, 0, version_v5);
        try fb.addUnion(1, @intFromEnum(Header.record_batch), rb);
        try fb.addInt(i64, 3, 0);
        if (kv) |o| try fb.addOffset(4, o);
        const msg = try fb.endTable();
        try self.frame(try fb.finish(msg));
    }

    fn writeSchema(self: *StreamWriter, schema: types.Schema, meta: []const KeyValue) !void {
        const fb = &self.fb;
        fb.reset();
        const sch = try schemaTable(fb, self.gpa, schema, meta);
        const msg = try message(fb, .schema, sch, 0);
        try self.frame(try fb.finish(msg));
    }

    fn schemaTable(fb: *flatbuf.Builder, gpa: std.mem.Allocator, schema: types.Schema, meta: []const KeyValue) !u32 {
        const kv = try keyValues(fb, gpa, meta);
        const offs = try gpa.alloc(u32, schema.fields.len);
        defer gpa.free(offs);
        for (schema.fields, offs) |f, *o| o.* = try fieldTable(fb, gpa, f.name, f.ty.sinkType(), true);
        const fields = try fb.createOffsetVector(offs);
        try fb.startTable(4);
        try fb.addInt(i16, 0, 0);
        try fb.addOffset(1, fields);
        if (kv) |o| try fb.addOffset(2, o);
        return fb.endTable();
    }

    /// A field and, for a nested type, its children: a list's `item`, a struct's
    /// fields, a map's `entries` struct of a never-null `key` and its `value`. Every
    /// other field is declared nullable, as the bitmap is the truth; only the
    /// entries struct is not (`nullable` false), and its first field, the key.
    fn fieldTable(fb: *flatbuf.Builder, gpa: std.mem.Allocator, name: []const u8, ty: types.Type, nullable: bool) anyerror!u32 {
        var kids = std.array_list.Managed(u32).init(gpa);
        defer kids.deinit();
        switch (ty.kind) {
            .array => try kids.append(try fieldTable(fb, gpa, "item", column.childType(ty), true)),
            .@"struct" => for (ty.fields orelse &.{}, 0..) |f, i| try kids.append(try fieldTable(fb, gpa, f.name, f.ty, nullable or i > 0)),
            .map => try kids.append(try fieldTable(fb, gpa, "entries", column.entryType(ty), false)),
            else => {},
        }
        const n = try fb.createString(name);
        const t = try typeTable(fb, ty);
        const children = try fb.createOffsetVector(kids.items);
        try fb.startTable(7);
        try fb.addOffset(0, n);
        try fb.addBool(1, nullable);
        try fb.addUnion(2, @intFromEnum(t.tag), t.off);
        try fb.addOffset(5, children);
        return fb.endTable();
    }

    pub fn writeBatch(self: *StreamWriter, arena: std.mem.Allocator, batch: Batch) !void {
        const n = batch.len;
        if (n == 0) return;
        if (batch.columns.len != self.schema.fields.len) return error.ArrowColumnCountMismatch;
        var body = Body{ .bufs = std.array_list.Managed([]const u8).init(arena), .meta = std.array_list.Managed(i64).init(arena) };
        var nodes = std.array_list.Managed(i64).init(arena);
        for (batch.columns, self.schema.fields) |*col, f| {
            if (f.ty.unknown) {
                const nb = (n + 7) / 8;
                if (col.validity.bits.len < nb) return error.ArrowValidityTooShort;
                const validity = col.validity.bits[0..nb];
                try nodes.appendSlice(&.{ @intCast(n), @intCast(n - validCount(validity, n)) });
                try body.push(validity);
                try pushNullText(arena, &body, n);
                continue;
            }
            const c = if (col.data == .nested) try column.copy(arena, col.*) else col.*;
            pushColumn(arena, &body, &nodes, &c, n) catch |e| {
                if (e == error.DecimalDropsDigits) return decimal_ops.dropsDigitsFailure(f.name, f.ty);
                return e;
            };
        }
        const fb = &self.fb;
        fb.reset();
        const nodes_vec = try fb.createI64PairVector(nodes.items);
        const bufs_vec = try fb.createI64PairVector(body.meta.items);
        try fb.startTable(5);
        try fb.addInt(i64, 0, @intCast(n));
        try fb.addOffset(1, nodes_vec);
        try fb.addOffset(2, bufs_vec);
        const rb = try fb.endTable();
        const msg = try message(fb, .record_batch, rb, body.len);
        const at = self.written;
        try self.frame(try fb.finish(msg));
        if (self.blocks) |bl| try bl.appendSlice(&.{ @intCast(at), @intCast(self.written - at), body.len });
        for (body.bufs.items) |b| {
            try self.out.writeAll(b);
            try self.out.splatByteAll(0, pad8(b.len) - b.len);
        }
        self.written += @intCast(body.len);
    }

    /// End-of-stream, then the footer (schema and every batch's block), its length
    /// and the magic.
    pub fn finishFile(self: *StreamWriter) !void {
        try self.out.writeInt(u32, continuation, .little);
        try self.out.writeInt(u32, 0, .little);
        const fb = &self.fb;
        fb.reset();
        const sch = try schemaTable(fb, self.gpa, self.schema, &.{});
        const batches = try fb.createBlockVector(if (self.blocks) |b| b.items else &.{});
        const dicts = try fb.createBlockVector(&.{});
        try fb.startTable(5);
        try fb.addInt(i16, 0, version_v5);
        try fb.addOffset(1, sch);
        try fb.addOffset(2, dicts);
        try fb.addOffset(3, batches);
        const footer = try fb.finish(try fb.endTable());
        try self.out.writeAll(footer);
        try self.out.writeInt(i32, @intCast(footer.len), .little);
        try self.out.writeAll("ARROW1");
        try self.out.flush();
    }

    fn frame(self: *StreamWriter, meta: []const u8) !void {
        const padded = pad8(meta.len);
        try self.out.writeInt(u32, continuation, .little);
        try self.out.writeInt(u32, @intCast(padded), .little);
        try self.out.writeAll(meta);
        try self.out.splatByteAll(0, padded - meta.len);
        self.written += 8 + padded;
    }
};

const Body = struct {
    bufs: std.array_list.Managed([]const u8),
    meta: std.array_list.Managed(i64),
    len: i64 = 0,

    fn push(self: *Body, bytes: []const u8) !void {
        try self.meta.appendSlice(&.{ self.len, @intCast(bytes.len) });
        try self.bufs.append(bytes);
        self.len += @intCast(pad8(bytes.len));
    }
};

fn keyValues(fb: *flatbuf.Builder, gpa: std.mem.Allocator, meta: []const KeyValue) !?u32 {
    if (meta.len == 0) return null;
    const offs = try gpa.alloc(u32, meta.len);
    defer gpa.free(offs);
    for (meta, offs) |m, *o| {
        const k = try fb.createString(m.key);
        const v = try fb.createString(m.value);
        try fb.startTable(2);
        try fb.addOffset(0, k);
        try fb.addOffset(1, v);
        o.* = try fb.endTable();
    }
    return try fb.createOffsetVector(offs);
}

fn pad8(n: usize) usize {
    return (n + 7) & ~@as(usize, 7);
}

fn validCount(bits: []const u8, n: usize) usize {
    var c: usize = 0;
    const full = n / 8;
    for (bits[0..full]) |b| c += @popCount(b);
    const rem: u3 = @intCast(n % 8);
    if (rem != 0) c += @popCount(bits[full] & ((@as(u8, 1) << rem) - 1));
    return c;
}

fn message(fb: *flatbuf.Builder, header: Header, off: u32, body_len: i64) !u32 {
    try fb.startTable(5);
    try fb.addInt(i16, 0, version_v5);
    try fb.addUnion(1, @intFromEnum(header), off);
    try fb.addInt(i64, 3, body_len);
    return fb.endTable();
}

fn typeTable(fb: *flatbuf.Builder, ty: types.Type) !struct { tag: TypeTag, off: u32 } {
    switch (ty.kind) {
        .bool => {
            try fb.startTable(0);
            return .{ .tag = .bool, .off = try fb.endTable() };
        },
        .int => {
            try fb.startTable(2);
            try fb.addInt(i32, 0, 64);
            try fb.addBool(1, true);
            return .{ .tag = .int, .off = try fb.endTable() };
        },
        .float => {
            try fb.startTable(1);
            try fb.addInt(i16, 0, 2);
            return .{ .tag = .floating_point, .off = try fb.endTable() };
        },
        .decimal => {
            try fb.startTable(3);
            try fb.addInt(i32, 0, if (ty.precision == 0) 38 else ty.precision);
            try fb.addInt(i32, 1, ty.scale);
            try fb.addInt(i32, 2, 128);
            return .{ .tag = .decimal, .off = try fb.endTable() };
        },
        .string => {
            try fb.startTable(0);
            return .{ .tag = .utf8, .off = try fb.endTable() };
        },
        .bytes => {
            try fb.startTable(0);
            return .{ .tag = .binary, .off = try fb.endTable() };
        },
        .date => {
            try fb.startTable(1);
            try fb.addInt(i16, 0, 0);
            return .{ .tag = .date, .off = try fb.endTable() };
        },
        .time => {
            try fb.startTable(2);
            try fb.addInt(i16, 0, 2);
            try fb.addInt(i32, 1, 64);
            return .{ .tag = .time, .off = try fb.endTable() };
        },
        .timestamp => {
            try fb.startTable(2);
            try fb.addInt(i16, 0, 2);
            return .{ .tag = .timestamp, .off = try fb.endTable() };
        },
        .array => {
            try fb.startTable(0);
            return .{ .tag = .list, .off = try fb.endTable() };
        },
        .@"struct" => {
            try fb.startTable(0);
            return .{ .tag = .struct_, .off = try fb.endTable() };
        },
        .map => {
            try fb.startTable(1);
            try fb.addBool(0, false);
            return .{ .tag = .map, .off = try fb.endTable() };
        },
    }
}

/// A column's node, validity and buffers, a nested one's children after its own
/// (a list's or map's offsets, then the child; a struct's fields in order), as
/// Arrow lays a record batch out depth first. A nested column comes compact
/// (`column.copy`), so its offsets start at 0 and its children at their first row.
/// A zero-row column of `ty` laid out as `pushColumn` lays out a column: its node and
/// validity buffer, then its data buffers, or a list's or map's offsets and its child,
/// or a struct's fields, every buffer of zero length.
fn emptyLayout(ty: types.Type, nodes: *std.array_list.Managed(i64), bufs: *std.array_list.Managed(i64)) !void {
    try nodes.appendSlice(&.{ 0, 0 });
    try bufs.appendSlice(&.{ 0, 0 });
    switch (ty.kind) {
        .array => {
            try bufs.appendSlice(&.{ 0, 0 });
            try emptyLayout(column.childType(ty), nodes, bufs);
        },
        .map => {
            try bufs.appendSlice(&.{ 0, 0 });
            try emptyLayout(column.entryType(ty), nodes, bufs);
        },
        .@"struct" => for (ty.fields orelse &.{}) |f| try emptyLayout(f.ty, nodes, bufs),
        else => {
            const data: usize = switch (ty.sinkType().kind) {
                .string, .bytes => 2,
                else => 1,
            };
            for (0..data) |_| try bufs.appendSlice(&.{ 0, 0 });
        },
    }
}

fn pushColumn(arena: std.mem.Allocator, body: *Body, nodes: *std.array_list.Managed(i64), col: *const Column, n: usize) anyerror!void {
    const nb = (n + 7) / 8;
    if (col.validity.bits.len < nb) return error.ArrowValidityTooShort;
    const validity = col.validity.bits[0..nb];
    try nodes.appendSlice(&.{ @intCast(n), @intCast(n - validCount(validity, n)) });
    try body.push(validity);
    if (col.data != .nested) return pushData(arena, body, col, n);
    switch (col.data.nested.body) {
        .list => |l| {
            try body.push(std.mem.sliceAsBytes(l.offsets[0 .. n + 1]));
            try pushColumn(arena, body, nodes, &l.child, @intCast(l.offsets[n]));
        },
        .fields => |fs| for (fs) |*f| try pushColumn(arena, body, nodes, f, n),
    }
}

fn store(data: Column.Data, comptime tag: std.meta.Tag(Column.Data)) !@FieldType(Column.Data, @tagName(tag)) {
    if (data != tag) return error.ArrowColumnStoreMismatch;
    return @field(data, @tagName(tag));
}

/// The buffers of `n` rows of an untyped column, which holds only nulls: zero
/// offsets over no bytes, the utf8 layout `sinkType` declares it as.
fn pushNullText(arena: std.mem.Allocator, body: *Body, n: usize) !void {
    const offs = try arena.alloc(i32, n + 1);
    @memset(offs, 0);
    try body.push(std.mem.sliceAsBytes(offs));
    try body.push(&.{});
}

fn pushData(arena: std.mem.Allocator, body: *Body, col: *const Column, n: usize) !void {
    switch (col.ty.kind) {
        .bool => {
            const src = try store(col.data, .b);
            const bits = try arena.alloc(u8, (n + 7) / 8);
            @memset(bits, 0);
            for (src[0..n], 0..) |v, i| {
                if (v) bits[i >> 3] |= @as(u8, 1) << @intCast(i & 7);
            }
            try body.push(bits);
        },
        .int, .time, .timestamp => try body.push(std.mem.sliceAsBytes((try store(col.data, .i64))[0..n])),
        .float => try body.push(std.mem.sliceAsBytes((try store(col.data, .f64))[0..n])),
        .date => try body.push(std.mem.sliceAsBytes((try store(col.data, .i32))[0..n])),
        .decimal => {
            if (col.data != .dec and col.data != .d64) return error.ArrowColumnStoreMismatch;
            const src = column.decimals(col.*);
            const out = try arena.alloc(u8, n * 16);
            @memset(out, 0);
            for (0..n) |i| {
                if (!col.validity.get(i)) continue;
                if (!try littleEndian128(out[i * 16 ..][0..16], src.at(i), col.ty.scale)) return error.DecimalOverflow;
            }
            try body.push(out);
        },
        .string, .bytes => {
            const b = try store(col.data, .bytes);
            if (b.offsets.len < n + 1) return error.ArrowOffsetsTooShort;
            const offs = b.offsets[0 .. n + 1];
            const base: usize = @intCast(offs[0]);
            const end: usize = @intCast(offs[n]);
            if (base == 0) {
                try body.push(std.mem.sliceAsBytes(offs));
            } else {
                const rebased = try arena.alloc(i32, n + 1);
                for (offs, rebased) |o, *r| r.* = o - offs[0];
                try body.push(std.mem.sliceAsBytes(rebased));
            }
            try body.push(b.values[base..end]);
        },
        .array, .@"struct", .map => unreachable,
    }
}

pub const FileSink = struct {
    gpa: std.mem.Allocator,
    out: *Output,
    sw: StreamWriter = undefined,
    blocks: std.array_list.Managed(i64),
    stream: bool,

    /// The output lives on `arena`, which outlives the sink.
    pub fn open(gpa: std.mem.Allocator, arena: std.mem.Allocator, path: []const u8, schema: types.Schema) !*FileSink {
        const stream = std.ascii.endsWithIgnoreCase(path, ".arrows");
        const out = try Output.open(arena, path, if (stream) stream_content_type else file_content_type, .truncate);
        errdefer out.abort();
        const self = try gpa.create(FileSink);
        errdefer gpa.destroy(self);
        self.* = .{ .gpa = gpa, .out = out, .blocks = std.array_list.Managed(i64).init(gpa), .stream = stream };
        errdefer self.blocks.deinit();
        var base: u64 = 0;
        if (!stream) {
            out.writer().writeAll("ARROW1\x00\x00") catch |e| return out.specific(e);
            base = 8;
        }
        self.sw = StreamWriter.initAt(gpa, out.writer(), schema, &.{}, base, if (stream) null else &self.blocks) catch |e| return out.specific(e);
        return self;
    }

    pub fn writeBatch(self: *FileSink, arena: std.mem.Allocator, batch: Batch) !void {
        self.sw.writeBatch(arena, batch) catch |e| return self.out.specific(e);
    }

    pub fn close(self: *FileSink) !void {
        const out = self.out;
        const done = if (self.stream) self.sw.finish() else self.sw.finishFile();
        self.deinit();
        done catch |e| {
            const err = out.specific(e);
            out.abort();
            return err;
        };
        try out.finish();
    }

    pub fn abort(self: *FileSink) void {
        const out = self.out;
        self.deinit();
        out.abort();
    }

    fn deinit(self: *FileSink) void {
        self.sw.deinit();
        self.blocks.deinit();
        self.gpa.destroy(self);
    }

    pub fn sink(self: *FileSink) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.sinkVTable(FileSink);
};

const file_content_type = "application/vnd.apache.arrow.file";
const stream_content_type = "application/vnd.apache.arrow.stream";

pub const ResultInfo = struct {
    statement: u32 = 0,
    kind: []const u8 = "select",
    line: u32 = 0,
    col: u32 = 0,
    t0_ms: i64 = 0,
    cap: ?*const driver.RowCap = null,
};

pub const ArrowWriter = struct {
    gpa: std.mem.Allocator,
    buf: [1 << 16]u8 = undefined,
    fw: std.fs.File.Writer = undefined,
    sw: StreamWriter = undefined,
    rows: u64 = 0,
    t0_ms: i64 = 0,
    cap: ?*const driver.RowCap = null,

    pub fn open(gpa: std.mem.Allocator, schema: types.Schema, info: ResultInfo) !*ArrowWriter {
        const self = try gpa.create(ArrowWriter);
        errdefer gpa.destroy(self);
        self.* = .{ .gpa = gpa, .t0_ms = info.t0_ms, .cap = info.cap };
        self.fw = std.fs.File.stdout().writerStreaming(&self.buf);
        var nb: [3][16]u8 = undefined;
        const meta = [_]KeyValue{
            .{ .key = "basalt.statement", .value = try std.fmt.bufPrint(&nb[0], "{d}", .{info.statement}) },
            .{ .key = "basalt.kind", .value = info.kind },
            .{ .key = "basalt.line", .value = try std.fmt.bufPrint(&nb[1], "{d}", .{info.line}) },
            .{ .key = "basalt.col", .value = try std.fmt.bufPrint(&nb[2], "{d}", .{info.col}) },
        };
        self.sw = try StreamWriter.init(gpa, &self.fw.interface, schema, &meta);
        return self;
    }

    pub fn writeBatch(self: *ArrowWriter, arena: std.mem.Allocator, batch: Batch) !void {
        try self.sw.writeBatch(arena, batch);
        self.rows += batch.len;
    }

    pub fn bytesWritten(self: *ArrowWriter) ?u64 {
        return self.sw.written;
    }

    pub fn measure(self: *ArrowWriter, arena: std.mem.Allocator, batch: Batch) !u64 {
        var buf: [4096]u8 = undefined;
        var d = std.Io.Writer.Discarding.init(&buf);
        const out = self.sw.out;
        const at = self.sw.written;
        defer {
            self.sw.out = out;
            self.sw.written = at;
        }
        self.sw.out = &d.writer;
        try self.sw.writeBatch(arena, batch);
        return self.sw.written - at;
    }

    pub fn close(self: *ArrowWriter) !void {
        defer self.deinit();
        var nb: [2][24]u8 = undefined;
        const elapsed = @max(0, std.time.milliTimestamp() - self.t0_ms);
        const truncated = if (self.cap) |c| c.truncated else false;
        const meta = [_]KeyValue{
            .{ .key = "basalt.rows", .value = try std.fmt.bufPrint(&nb[0], "{d}", .{self.rows}) },
            .{ .key = "basalt.elapsed_ms", .value = try std.fmt.bufPrint(&nb[1], "{d}", .{elapsed}) },
            .{ .key = "basalt.truncated", .value = if (truncated) "true" else "false" },
        };
        try self.sw.writeTrailer(&meta);
        try self.sw.finish();
    }

    pub fn abort(self: *ArrowWriter) void {
        self.deinit();
    }

    fn deinit(self: *ArrowWriter) void {
        self.sw.deinit();
        self.gpa.destroy(self);
    }

    pub fn sink(self: *ArrowWriter) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.sinkVTable(ArrowWriter);
};

const Frame = struct { meta: []const u8, body: []const u8, next: usize };

fn readFrame(bytes: []const u8, at: usize) !Frame {
    std.debug.assert(std.mem.readInt(u32, bytes[at..][0..4], .little) == continuation);
    const ml: usize = @intCast(std.mem.readInt(u32, bytes[at + 4 ..][0..4], .little));
    const meta = bytes[at + 8 ..][0..ml];
    const msg = try flatbuf.Table.root(meta);
    const body_len: usize = @intCast(try msg.int(i64, 3, 0));
    const body_at = at + 8 + ml;
    return .{ .meta = meta, .body = bytes[body_at..][0..body_len], .next = body_at + body_len };
}

const test_fields = [_]types.Schema.Field{
    .{ .name = "id", .ty = .{ .kind = .int, .nullable = true } },
    .{ .name = "nome", .ty = .{ .kind = .string, .nullable = true } },
    .{ .name = "ok", .ty = .{ .kind = .bool } },
    .{ .name = "valor", .ty = .{ .kind = .decimal, .precision = 18, .scale = 2 } },
    .{ .name = "dia", .ty = .{ .kind = .date } },
    .{ .name = "ts", .ty = .{ .kind = .timestamp } },
    .{ .name = "x", .ty = .{ .kind = .float } },
    .{ .name = "hora", .ty = .{ .kind = .time } },
};

fn testSchema() types.Schema {
    return .{ .fields = &test_fields };
}

fn testBatch(arena: std.mem.Allocator, schema: *const types.Schema) !Batch {
    const V = @import("../../exec/value.zig").Value;
    const cols = try arena.alloc(Column, schema.fields.len);
    const rows = [_][8]V{
        .{ .{ .int = 1 }, .{ .string = "ana" }, .{ .bool = true }, .{ .decimal = .{ .unscaled = 1050, .scale = 2 } }, .{ .date = 20000 }, .{ .timestamp = 1_700_000_000_000_000 }, .{ .float = 1.5 }, .{ .time = 3_600_000_000 } },
        .{ .null, .null, .{ .bool = false }, .{ .decimal = .{ .unscaled = 3, .scale = 0 } }, .{ .date = 20001 }, .{ .timestamp = 1_700_000_000_000_001 }, .{ .float = -2.25 }, .{ .time = 0 } },
        .{ .{ .int = 3 }, .{ .string = "bob" }, .{ .bool = true }, .{ .decimal = .{ .unscaled = -12340, .scale = 3 } }, .{ .date = 20002 }, .{ .timestamp = 0 }, .{ .float = 0 }, .{ .time = 86_399_000_000 } },
    };
    for (schema.fields, cols) |f, *c| {
        var b = column.Builder.init(arena, f.ty);
        for (rows) |r| try b.append(r[schema.indexOf(f.name).?]);
        c.* = try b.finish();
    }
    return .{ .schema = schema, .columns = cols, .len = rows.len };
}

test "stream: schema message declares every column's arrow type" {
    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    var sw = try StreamWriter.init(std.testing.allocator, &aw.writer, testSchema(), &.{});
    defer sw.deinit();
    try sw.finish();

    const bytes = aw.written();
    const f0 = try readFrame(bytes, 0);
    try std.testing.expectEqual(@as(usize, 0), f0.meta.len % 8);
    const msg = try flatbuf.Table.root(f0.meta);
    try std.testing.expectEqual(@as(i16, version_v5), try msg.int(i16, 0, 0));
    try std.testing.expectEqual(@intFromEnum(Header.schema), try msg.int(u8, 1, 0));
    const schema = (try msg.table(2)).?;
    const fields = (try schema.vector(1, 4)).?;
    try std.testing.expectEqual(@as(usize, 8), fields.len);

    const want = [_]struct { name: []const u8, tag: TypeTag }{
        .{ .name = "id", .tag = .int },           .{ .name = "nome", .tag = .utf8 },
        .{ .name = "ok", .tag = .bool },          .{ .name = "valor", .tag = .decimal },
        .{ .name = "dia", .tag = .date },         .{ .name = "ts", .tag = .timestamp },
        .{ .name = "x", .tag = .floating_point }, .{ .name = "hora", .tag = .time },
    };
    for (want, 0..) |w, i| {
        const fld = try schema.tableAt(fields, i);
        try std.testing.expectEqualStrings(w.name, (try fld.string(0)).?);
        try std.testing.expect(try fld.int(u8, 1, 0) == 1);
        try std.testing.expectEqual(@intFromEnum(w.tag), try fld.int(u8, 2, 0));
        try std.testing.expectEqual(@as(usize, 0), (try fld.vector(5, 4)).?.len);
    }
    const int_t = (try (try schema.tableAt(fields, 0)).table(3)).?;
    try std.testing.expectEqual(@as(i32, 64), try int_t.int(i32, 0, 0));
    try std.testing.expectEqual(@as(u8, 1), try int_t.int(u8, 1, 0));
    const dec_t = (try (try schema.tableAt(fields, 3)).table(3)).?;
    try std.testing.expectEqual(@as(i32, 18), try dec_t.int(i32, 0, 0));
    try std.testing.expectEqual(@as(i32, 2), try dec_t.int(i32, 1, 0));
    const time_t = (try (try schema.tableAt(fields, 7)).table(3)).?;
    try std.testing.expectEqual(@as(i16, 2), try time_t.int(i16, 0, 0));
    try std.testing.expectEqual(@as(i32, 64), try time_t.int(i32, 1, 32));

    try std.testing.expectEqual(bytes.len, f0.next + 8);
    try std.testing.expectEqual(continuation, std.mem.readInt(u32, bytes[f0.next..][0..4], .little));
    try std.testing.expectEqual(@as(u32, 0), std.mem.readInt(u32, bytes[f0.next + 4 ..][0..4], .little));
}

test "stream: a record batch carries validity, repacked bools and decimals, raw fixed and bytes buffers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema = testSchema();
    const batch = try testBatch(a, &schema);

    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    var sw = try StreamWriter.init(std.testing.allocator, &aw.writer, schema, &.{});
    defer sw.deinit();
    try sw.writeBatch(a, batch);
    try sw.writeBatch(a, .{ .schema = &schema, .columns = batch.columns, .len = 0 });
    try sw.finish();

    const bytes = aw.written();
    const f0 = try readFrame(bytes, 0);
    const f1 = try readFrame(bytes, f0.next);
    try std.testing.expectEqual(bytes.len, f1.next + 8);
    try std.testing.expectEqual(@as(usize, 0), f1.body.len % 8);

    const msg = try flatbuf.Table.root(f1.meta);
    try std.testing.expectEqual(@intFromEnum(Header.record_batch), try msg.int(u8, 1, 0));
    const rb = (try msg.table(2)).?;
    try std.testing.expectEqual(@as(i64, 3), try rb.int(i64, 0, 0));
    const nodes = (try rb.vector(1, 16)).?;
    try std.testing.expectEqual(@as(usize, 8), nodes.len);
    try std.testing.expectEqual(@as(i64, 3), try flatbuf.Table.rd(i64, rb.buf, nodes.at));
    try std.testing.expectEqual(@as(i64, 1), try flatbuf.Table.rd(i64, rb.buf, nodes.at + 8));
    try std.testing.expectEqual(@as(i64, 0), try flatbuf.Table.rd(i64, rb.buf, nodes.at + 16 * 2 + 8));
    const bufs = (try rb.vector(2, 16)).?;
    try std.testing.expectEqual(@as(usize, 6 * 2 + 3 + 2), bufs.len);

    const Buf = struct { off: usize, len: usize };
    const bufAt = struct {
        fn f(t: flatbuf.Table, at: usize, i: usize) !Buf {
            return .{ .off = @intCast(try flatbuf.Table.rd(i64, t.buf, at + i * 16)), .len = @intCast(try flatbuf.Table.rd(i64, t.buf, at + i * 16 + 8)) };
        }
    }.f;
    const body = f1.body;

    const id_valid = try bufAt(rb, bufs.at, 0);
    try std.testing.expectEqual(@as(u8, 0b101), body[id_valid.off] & 0b111);
    const id_data = try bufAt(rb, bufs.at, 1);
    try std.testing.expectEqual(@as(usize, 24), id_data.len);
    try std.testing.expectEqual(@as(i64, 3), std.mem.readInt(i64, body[id_data.off + 16 ..][0..8], .little));

    const nome_offs = try bufAt(rb, bufs.at, 3);
    const nome_data = try bufAt(rb, bufs.at, 4);
    try std.testing.expectEqual(@as(usize, 16), nome_offs.len);
    try std.testing.expectEqual(@as(i32, 6), std.mem.readInt(i32, body[nome_offs.off + 12 ..][0..4], .little));
    try std.testing.expectEqualStrings("anabob", body[nome_data.off..][0..nome_data.len]);

    const ok_data = try bufAt(rb, bufs.at, 6);
    try std.testing.expectEqual(@as(u8, 0b101), body[ok_data.off]);

    const valor_data = try bufAt(rb, bufs.at, 8);
    try std.testing.expectEqual(@as(usize, 48), valor_data.len);
    try std.testing.expectEqual(@as(i128, 1050), std.mem.readInt(i128, body[valor_data.off..][0..16], .little));
    try std.testing.expectEqual(@as(i128, 300), std.mem.readInt(i128, body[valor_data.off + 16 ..][0..16], .little));
    try std.testing.expectEqual(@as(i128, -1234), std.mem.readInt(i128, body[valor_data.off + 32 ..][0..16], .little));

    const dia_data = try bufAt(rb, bufs.at, 10);
    try std.testing.expectEqual(@as(usize, 12), dia_data.len);
    try std.testing.expectEqual(@as(i32, 20002), std.mem.readInt(i32, body[dia_data.off + 8 ..][0..4], .little));

    const hora_data = try bufAt(rb, bufs.at, 16);
    try std.testing.expectEqual(@as(i64, 86_399_000_000), std.mem.readInt(i64, body[hora_data.off + 16 ..][0..8], .little));
}

fn metaOf(t: flatbuf.Table, slot: usize, key: []const u8) !?[]const u8 {
    const v = (try t.vector(slot, 4)) orelse return null;
    for (0..v.len) |i| {
        const kv = try t.tableAt(v, i);
        if (std.mem.eql(u8, (try kv.string(0)).?, key)) return kv.string(1);
    }
    return null;
}

test "stdout arrow: measure is the bytes writeBatch then writes, and bytesWritten counts every byte" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema = testSchema();
    const batch = try testBatch(a, &schema);
    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    var w = ArrowWriter{ .gpa = std.testing.allocator, .sw = try StreamWriter.init(std.testing.allocator, &aw.writer, schema, &.{}) };
    defer w.sw.deinit();
    try std.testing.expectEqual(@as(u64, aw.written().len), w.bytesWritten().?);
    for ([_]usize{ 3, 1, 0 }) |len| {
        const part = Batch{ .schema = &schema, .columns = batch.columns, .len = len };
        const n = try w.measure(a, part);
        const before = aw.written().len;
        try w.writeBatch(a, part);
        try std.testing.expectEqual(before + n, aw.written().len);
        try std.testing.expectEqual(@as(u64, aw.written().len), w.bytesWritten().?);
    }
}

test "stream: schema metadata says which result it is, a trailer batch carries the totals" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const schema = testSchema();
    const batch = try testBatch(a, &schema);

    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    var sw = try StreamWriter.init(std.testing.allocator, &aw.writer, schema, &.{
        .{ .key = "basalt.statement", .value = "2" },
        .{ .key = "basalt.kind", .value = "select" },
    });
    defer sw.deinit();
    try sw.writeBatch(a, batch);
    try sw.writeTrailer(&.{.{ .key = "basalt.rows", .value = "3" }});
    try sw.finish();

    const bytes = aw.written();
    const f0 = try readFrame(bytes, 0);
    const sch = (try (try flatbuf.Table.root(f0.meta)).table(2)).?;
    try std.testing.expectEqualStrings("2", (try metaOf(sch, 2, "basalt.statement")).?);
    try std.testing.expectEqualStrings("select", (try metaOf(sch, 2, "basalt.kind")).?);

    const f1 = try readFrame(bytes, f0.next);
    const f2 = try readFrame(bytes, f1.next);
    const msg = try flatbuf.Table.root(f2.meta);
    try std.testing.expectEqual(@intFromEnum(Header.record_batch), try msg.int(u8, 1, 0));
    try std.testing.expectEqual(@as(usize, 0), f2.body.len);
    try std.testing.expectEqualStrings("3", (try metaOf(msg, 4, "basalt.rows")).?);
    const rb = (try msg.table(2)).?;
    try std.testing.expectEqual(@as(i64, 0), try rb.int(i64, 0, -1));
    try std.testing.expectEqual(@as(usize, 8), (try rb.vector(1, 16)).?.len);
    try std.testing.expectEqual(@as(usize, 7 * 2 + 3), (try rb.vector(2, 16)).?.len);
    try std.testing.expectEqual(bytes.len, f2.next + 8);
}

test "file sink: the IPC file and stream a sink writes read back through the reader" {
    const arrowread = @import("read.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const schema = testSchema();
    const batch = try testBatch(a, &schema);

    inline for (.{ "t.arrow", "t.arrows" }) |name| {
        const path = try std.fs.path.join(a, &.{ dir, name });
        const fs = try FileSink.open(std.testing.allocator, a, path, schema);
        try fs.writeBatch(a, batch);
        try fs.writeBatch(a, batch);
        try fs.close();

        const r = try arrowread.Reader.open(a, path);
        defer r.close();
        try std.testing.expectEqual(schema.fields.len, r.schema.fields.len);
        for (schema.fields, r.schema.fields) |want, got| {
            try std.testing.expectEqualStrings(want.name, got.name);
            try std.testing.expectEqual(want.ty.kind, got.ty.kind);
        }
        var rows: usize = 0;
        while (try r.next(a)) |b| {
            const dec_want = [_][]const u8{ "10.50", "3.00", "-12.34" };
            try std.testing.expectEqual(schema.fields.len, b.columns.len);
            for (0..b.len) |i| {
                const src = (rows + i) % batch.len;
                for (b.columns, batch.columns, 0..) |got_col, want_col, c| {
                    const got = got_col.getValue(i);
                    if (c == 3) {
                        try std.testing.expectEqualStrings(dec_want[src], try @import("../../exec/eval.zig").valueToString(a, got));
                    } else {
                        try std.testing.expectEqualDeep(want_col.getValue(src), got);
                    }
                }
            }
            rows += b.len;
        }
        try std.testing.expectEqual(@as(usize, 6), rows);
    }
}

test "stream: a trailer lays out a list of structs and a map down to their children, and the stream reads back" {
    const arrowread = @import("read.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const ty = @import("../../lang/sql_parser.zig").parseTypeStr;
    const fields = [_]types.Schema.Field{
        .{ .name = "l", .ty = (ty(a, "list(struct(no int, text string))") orelse return error.TestUnexpectedResult).asNullable() },
        .{ .name = "m", .ty = (ty(a, "map(string, int)") orelse return error.TestUnexpectedResult).asNullable() },
        .{ .name = "s", .ty = (ty(a, "struct(a int, b list(string))") orelse return error.TestUnexpectedResult).asNullable() },
    };
    const schema = types.Schema{ .fields = &fields };
    const V = @import("../../exec/value.zig").Value;
    const nested = @import("../../exec/nested.zig");
    const texts = [_][]const u8{ "[{\"no\":1,\"text\":\"hello\"},{\"no\":2,\"text\":\" worl\"}]", "{\"k\":1}", "{\"a\":3,\"b\":[\"x\",\"y\"]}" };
    const cols = try a.alloc(Column, fields.len);
    for (fields, cols, texts) |f, *c, t| {
        var b = column.Builder.init(a, f.ty);
        const v: V = try nested.parse(a, t, f.ty);
        try b.append(v);
        c.* = try b.finish();
    }
    const path = try std.fs.path.join(a, &.{ dir, "n.arrows" });
    var file = try std.fs.cwd().createFile(path, .{});
    var buf: [4096]u8 = undefined;
    var fw = file.writer(&buf);
    var sw = try StreamWriter.init(std.testing.allocator, &fw.interface, schema, &.{});
    defer sw.deinit();
    try sw.writeBatch(a, .{ .schema = &schema, .columns = cols, .len = 1 });
    try sw.writeTrailer(&.{.{ .key = "basalt.rows", .value = "1" }});
    try sw.finish();
    file.close();

    const r = try arrowread.Reader.open(a, path);
    defer r.close();
    var rows: usize = 0;
    while (try r.next(a)) |b| {
        for (0..b.len) |i| {
            const got = try @import("../../exec/eval.zig").valueToString(a, b.columns[0].getValue(i));
            try std.testing.expect(std.mem.indexOf(u8, got, "worl") != null);
        }
        rows += b.len;
    }
    try std.testing.expectEqual(@as(usize, 1), rows);
}

test "a batch and field length past 2^31-1 is refused by the reader, never multiplied into a wrapped buffer size" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields = [_]types.Schema.Field{.{ .name = "x", .ty = .{ .kind = .int, .nullable = true } }};
    const schema = types.Schema{ .fields = &fields };
    var xs = [_]?i64{ 1, 2, 3 };
    var cols = [_]Column{try column.intColumn(a, &xs)};
    var aw = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer aw.deinit();
    var sw = try StreamWriter.init(std.testing.allocator, &aw.writer, schema, &.{});
    defer sw.deinit();
    try sw.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 3 });
    try sw.finish();

    const bytes = try a.dupe(u8, aw.written());
    const f0 = try readFrame(bytes, 0);
    const meta_at = f0.next + 8;
    const ml: usize = std.mem.readInt(u32, bytes[f0.next + 4 ..][0..4], .little);
    var patched: usize = 0;
    var i: usize = meta_at;
    while (i + 8 <= meta_at + ml) : (i += 8) {
        if (std.mem.readInt(i64, bytes[i..][0..8], .little) == 3) {
            std.mem.writeInt(i64, bytes[i..][0..8], 1 << 61, .little);
            patched += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 2), patched);
    const read = @import("read.zig");
    const r = try read.Reader.openBytes(a, bytes, null);
    try std.testing.expectError(read.Error.CorruptArrow, r.next(a));
}

test "an untyped NULL column is written as an all-null utf8 column, whatever store carries it" {
    const read = @import("read.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fields = [_]types.Schema.Field{
        .{ .name = "n", .ty = types.Type.unknownNull() },
        .{ .name = "i", .ty = .{ .kind = .int, .nullable = true } },
    };
    const schema = types.Schema{ .fields = &fields };
    var xs = [_]?i64{ 1, 2 };
    for ([_]types.Type{ types.Type.unknownNull(), types.Type.init(.string).asNullable() }) |held| {
        var nb = column.Builder.init(a, held);
        try nb.append(.null);
        try nb.append(.null);
        var cols = [_]Column{ try nb.finish(), try column.intColumn(a, &xs) };
        var aw = std.Io.Writer.Allocating.init(a);
        var sw = try StreamWriter.init(std.testing.allocator, &aw.writer, schema, &.{});
        defer sw.deinit();
        try sw.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 2 });
        try sw.writeTrailer(&.{.{ .key = "basalt.rows", .value = "2" }});
        try sw.finish();

        const r = try read.Reader.openBytes(a, aw.written(), null);
        defer r.close();
        try std.testing.expectEqual(types.TypeKind.string, r.schema.fields[0].ty.kind);
        var rows: usize = 0;
        while (try r.next(a)) |b| {
            for (0..b.len) |k| {
                try std.testing.expectEqual(@import("../../exec/value.zig").Value.null, b.columns[0].getValue(k));
                try std.testing.expectEqual(@as(i64, @intCast(rows + k + 1)), b.columns[1].getValue(k).int);
            }
            rows += b.len;
        }
        try std.testing.expectEqual(@as(usize, 2), rows);
    }
}

test "file sink: lists, structs and maps go out as Arrow's own nested types and read back as nested columns, a sliced list rebased" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const arrowread = @import("read.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ dir, "n.arrow" });
    const int = types.Type.init(.int).asNullable();
    const rec = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "a", .ty = int }, .{ .name = "b", .ty = types.Type.init(.string).asNullable() } } };
    const recs = types.Type{ .kind = .array, .nullable = true, .elem = &rec };
    const m = types.Type{ .kind = .map, .nullable = true, .fields = &.{ .{ .name = "key", .ty = types.Type.init(.string) }, .{ .name = "value", .ty = int } } };
    const schema = types.Schema{ .fields = &.{ .{ .name = "r", .ty = recs }, .{ .name = "m", .ty = m } } };
    const rows_r = [_]?[]const u8{ "[{\"a\":1,\"b\":\"x\"},null]", null, "[]", "[{\"a\":null,\"b\":\"y\"}]" };
    const rows_m = [_]?[]const u8{ "{\"k\":1}", "{}", null, "{\"z\":null}" };
    var rb = column.Builder.init(a, recs);
    var mb = column.Builder.init(a, m);
    for (rows_r ++ rows_r, rows_m ++ rows_m) |x, y| {
        try rb.append(if (x) |t| .{ .string = t } else .null);
        try mb.append(if (y) |t| .{ .string = t } else .null);
    }
    var cols = [_]Column{ try column.slice(a, try rb.finish(), 0, 8), try mb.finish() };
    cols[0] = try column.slice(a, cols[0], 0, 4);
    cols[1] = try column.slice(a, cols[1], 0, 4);
    const sink = try FileSink.open(std.testing.allocator, a, path, schema);
    try sink.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = 4 });
    try sink.close();

    const r = try arrowread.Reader.open(a, path);
    defer r.close();
    try std.testing.expectEqualStrings("list(struct(a int, b string))", try r.schema.fields[0].ty.name(a));
    try std.testing.expectEqualStrings("map(string, int)", try r.schema.fields[1].ty.name(a));
    const b = (try r.next(a)).?;
    const nested = @import("../../exec/nested.zig");
    for (rows_r, rows_m, 0..) |x, y, i| {
        const vr = b.columns[0].getValue(i);
        if (x) |t| try std.testing.expectEqualStrings(t, try nested.jsonText(a, vr.nested)) else try std.testing.expect(vr == .null);
        const vm = b.columns[1].getValue(i);
        if (y) |t| try std.testing.expectEqualStrings(t, try nested.jsonText(a, vm.nested)) else try std.testing.expect(vm == .null);
    }
}
