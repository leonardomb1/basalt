//! Columnar storage: a typed, struct-of-arrays column with an out-of-band
//! validity bitmap (Arrow convention: bit set = valid/non-null). This is the
//! hot-path data layout, one contiguous buffer per column indexed by row.
//!
//! `Data` is keyed by storage width, not logical kind (int/time/timestamp share
//! `i64`, string/bytes share `bytes`). Byte payloads use the Arrow
//! variable-size binary layout: one `values` buffer plus `len + 1` offsets, which
//! costs 4 bytes per row instead of a 16-byte slice and one allocation per column;
//! a null row is an empty slot. `gather`, `concat` and `permute` copy typed
//! buffers directly with no per-row `Value` boxing, and their output never borrows
//! from the input. A string column read from a dictionary keeps it (`dict`, row
//! `i` is `values[codes[i]]`, a null row's code is 0) so filters and GROUP BY can
//! work on the entries; anything that makes a new column leaves it behind.
//!
//! A list, map or struct column holds `Nested` storage, Arrow's layout. A struct
//! has one child column per field, each with the parent's rows (under a null
//! parent, a null placeholder). A list has `len + 1` offsets into one child column,
//! row `i` being the child's rows `offsets[i]..offsets[i+1]`. Its first offset is
//! not 0 when the column is a slice of a larger one, so a slice copies nothing. A
//! map is a list whose child is the struct of its `key` and `value` (`entryType`),
//! as Parquet's `key_value` group holds it. Every copy, gather and merge recurses
//! into the children, so it moves typed child buffers as it moves flat ones.
//! A gather of list rows gathers the child rows they span. `Value.nested` reads
//! one row by reference.
//!
//! `Builder` writes validity directly in its final bit-packed form, appended
//! pre-set to all-valid, so a null-free column never touches it beyond growing it
//! (it was once a `[]bool` shadow array folded down in `finish`). The bulk and
//! typed appends exist because boxing every value into a `Value` measured several
//! times slower than the typed path, and any single null used to force it.

const platform = @import("../base/platform.zig");
const std = @import("std");
const types = @import("../lang/types.zig");
const value = @import("value.zig");
const decimal = @import("../base/decimal.zig");
const decimal_ops = @import("decimal_ops.zig");
pub const Dec64 = decimal.Dec64;
const par = @import("par.zig");
const textconv = @import("textconv.zig");

const Value = value.Value;

pub const Bitmap = struct {
    bits: []u8,
    len: usize,

    pub fn initFull(alloc: std.mem.Allocator, n: usize) !Bitmap {
        const nbytes = (n + 7) / 8;
        const bits = try alloc.alloc(u8, nbytes);
        @memset(bits, 0xFF);
        return .{ .bits = bits, .len = n };
    }

    pub fn get(self: Bitmap, i: usize) bool {
        const shift: u3 = @intCast(i & 7);
        return (self.bits[i >> 3] >> shift) & 1 != 0;
    }

    pub fn setValid(self: *Bitmap, i: usize, valid: bool) void {
        const shift: u3 = @intCast(i & 7);
        const mask = @as(u8, 1) << shift;
        if (valid) {
            self.bits[i >> 3] |= mask;
        } else {
            self.bits[i >> 3] &= ~mask;
        }
    }

    /// True if the first `n` bits are all set (no nulls). Checked eight bytes at a
    /// time: it runs ahead of nearly every kernel, so the scan width is the whole cost.
    pub fn allSet(self: Bitmap, n: usize) bool {
        if (n == 0) return true;
        const full = n >> 3;
        var i: usize = 0;
        while (i + @sizeOf(u64) <= full) : (i += @sizeOf(u64)) {
            const word = std.mem.readInt(u64, self.bits[i..][0..@sizeOf(u64)], .little);
            if (word != std.math.maxInt(u64)) return false;
        }
        while (i < full) : (i += 1) {
            if (self.bits[i] != 0xFF) return false;
        }
        const rem: u3 = @intCast(n & 7);
        if (rem != 0) {
            const mask = (@as(u8, 1) << rem) - 1;
            if ((self.bits[full] & mask) != mask) return false;
        }
        return true;
    }
};

/// The most value bytes a string column holds: its offsets are `i32`. A copy,
/// merge or build that would pass it fails as out of memory for the column, never
/// with offsets that wrap negative and index outside it.
pub const max_span: usize = std.math.maxInt(i32);

pub fn checkSpan(n: usize) error{OutOfMemory}!usize {
    if (n > max_span) return error.OutOfMemory;
    return n;
}

/// Float to int rounding half to even, as PostgreSQL casts float8; NaN, the
/// infinities and anything outside i64 are CastFailed, as for a string.
pub fn floatToInt(x: f64) error{CastFailed}!i64 {
    return decimal.floatToInt(x, .half_even) orelse error.CastFailed;
}

pub const Bytes = struct {
    offsets: []i32,
    values: []u8,

    pub fn at(self: Bytes, i: usize) []const u8 {
        const lo: usize = @intCast(self.offsets[i]);
        const hi: usize = @intCast(self.offsets[i + 1]);
        return self.values[lo..hi];
    }

    /// The value bytes of the first `n` rows, which may start past 0 and end before
    /// `values` does when the column views a larger buffer.
    pub fn span(self: Bytes, n: usize) usize {
        if (self.offsets.len == 0) return 0;
        return @as(usize, @intCast(self.offsets[n])) - @as(usize, @intCast(self.offsets[0]));
    }

    fn spanOf(self: Bytes, rows_idx: []const usize) usize {
        var total: usize = 0;
        for (rows_idx) |r| total += self.at(r).len;
        return total;
    }

    fn take(self: Bytes, arena: std.mem.Allocator, rows_idx: []const usize) !Bytes {
        const values = try arena.alloc(u8, try checkSpan(self.spanOf(rows_idx)));
        const offsets = try arena.alloc(i32, rows_idx.len + 1);
        offsets[0] = 0;
        var off: usize = 0;
        for (rows_idx, 0..) |r, w| {
            const s = self.at(r);
            @memcpy(values[off..][0..s.len], s);
            off += s.len;
            offsets[w + 1] = @intCast(off);
        }
        return .{ .offsets = offsets, .values = values };
    }
};

pub const BytesAppender = struct {
    values: std.array_list.Managed(u8),
    offsets: std.array_list.Managed(i32),

    pub fn init(arena: std.mem.Allocator, n: usize) !BytesAppender {
        var offsets = std.array_list.Managed(i32).init(arena);
        try offsets.ensureTotalCapacity(n + 1);
        offsets.appendAssumeCapacity(0);
        return .{ .values = std.array_list.Managed(u8).init(arena), .offsets = offsets };
    }

    pub fn append(self: *BytesAppender, s: []const u8) !void {
        try self.values.appendSlice(s);
    }

    pub fn endRow(self: *BytesAppender) !void {
        try self.offsets.append(@intCast(try checkSpan(self.values.items.len)));
    }

    pub fn push(self: *BytesAppender, s: []const u8) !void {
        try self.append(s);
        try self.endRow();
    }

    pub fn pushNull(self: *BytesAppender) !void {
        try self.endRow();
    }

    pub fn finish(self: *BytesAppender) !Bytes {
        return .{ .offsets = try self.offsets.toOwnedSlice(), .values = try self.values.toOwnedSlice() };
    }
};

/// The rows a `[]bool` mask keeps, worked out once for every column gathered by
/// it, 64 rows at a time: consecutive all-kept words merge into `runs`, each copied
/// as one block, and every other kept row is gathered by `idx`, the source row of
/// each output row outside the runs. An all-dropped word costs nothing per column.
pub const Selection = struct {
    idx: []const u32,
    runs: []const Run,
    kept: usize,

    pub const Run = struct { at: usize, src: usize, len: usize };

    const full = std.math.maxInt(u64);

    pub fn init(arena: std.mem.Allocator, keep: []const bool, kept: usize) !Selection {
        const idx = try arena.alloc(u32, kept + 8);
        var runs = std.ArrayListUnmanaged(Run).empty;
        var w: usize = 0;
        var lo: usize = 0;
        var in_run = false;
        while (lo < keep.len) : (lo += 64) {
            const m = maskWord(keep, lo);
            const was_run = in_run;
            in_run = m == full;
            if (in_run) {
                if (was_run) {
                    runs.items[runs.items.len - 1].len += 64;
                } else try runs.append(arena, .{ .at = w, .src = lo, .len = 64 });
                w += 64;
            } else if (@popCount(m) < sparse_word) {
                var x = m;
                while (x != 0) : (x &= x - 1) {
                    idx[w] = @intCast(lo + @ctz(x));
                    w += 1;
                }
            } else {
                var j: usize = 0;
                while (j < 64) : (j += 8) {
                    const b: u8 = @truncate(m >> @intCast(j));
                    const at: @Vector(8, u32) = byte_rows[b];
                    idx[w..][0..8].* = at + @as(@Vector(8, u32), @splat(@intCast(lo + j)));
                    w += @popCount(b);
                }
            }
        }
        return .{ .idx = idx[0..kept], .runs = runs.items, .kept = kept };
    }

    /// Bit `j` set when row `lo + j` is kept; rows past the mask are not.
    fn maskWord(keep: []const bool, lo: usize) u64 {
        if (lo + 64 <= keep.len) {
            const v: @Vector(64, u8) = @as(*const [64]u8, @ptrCast(keep[lo..].ptr)).*;
            return @bitCast(v != @as(@Vector(64, u8), @splat(0)));
        }
        var m: u64 = 0;
        for (keep[lo..], 0..) |k, j| m |= @as(u64, @intFromBool(k)) << @intCast(j);
        return m;
    }
};

/// A mixed word with fewer kept rows than this has its indices found bit by bit; a
/// denser one eight rows at a time, each byte of its mask writing the positions
/// it sets (`byte_rows`) in one store and advancing by their count.
const sparse_word = 8;

/// For each byte value, the positions of its set bits, lowest first.
const byte_rows: [256][8]u32 = blk: {
    @setEvalBranchQuota(10000);
    var t: [256][8]u32 = undefined;
    for (&t, 0..) |*row, b| {
        row.* = @splat(0);
        var n: usize = 0;
        for (0..8) |bit| if ((b >> bit) & 1 != 0) {
            row[n] = bit;
            n += 1;
        };
    }
    break :blk t;
};

/// What `src` has for each row `sel` keeps.
pub fn selectSlice(comptime T: type, arena: std.mem.Allocator, src: []const T, sel: Selection) ![]T {
    const out = try arena.alloc(T, sel.kept);
    var w: usize = 0;
    for (sel.runs) |r| {
        for (sel.idx[w..r.at], out[w..r.at]) |i, *o| o.* = src[i];
        @memcpy(out[r.at..][0..r.len], src[r.src..][0..r.len]);
        w = r.at + r.len;
    }
    for (sel.idx[w..], out[w..]) |i, *o| o.* = src[i];
    return out;
}

/// Returns the all-valid bitmap untouched when the source has no nulls, as
/// `concat` and `permute` do: this backs the filter hot path.
fn selectValidity(arena: std.mem.Allocator, v: Bitmap, n: usize, sel: Selection) !Bitmap {
    var bm = try Bitmap.initFull(arena, sel.kept);
    if (v.allSet(n)) return bm;
    var w: usize = 0;
    for (sel.runs) |r| {
        for (sel.idx[w..r.at], w..) |i, at| if (!v.get(i)) bm.setValid(at, false);
        for (0..r.len) |j| if (!v.get(r.src + j)) bm.setValid(r.at + j, false);
        w = r.at + r.len;
    }
    for (sel.idx[w..], w..) |i, at| if (!v.get(i)) bm.setValid(at, false);
    return bm;
}

fn selectBytes(arena: std.mem.Allocator, b: Bytes, sel: Selection) !Bytes {
    var span: usize = 0;
    var w: usize = 0;
    for (sel.runs) |r| {
        for (sel.idx[w..r.at]) |i| span += b.at(i).len;
        span += @intCast(b.offsets[r.src + r.len] - b.offsets[r.src]);
        w = r.at + r.len;
    }
    for (sel.idx[w..]) |i| span += b.at(i).len;
    const values = try arena.alloc(u8, try checkSpan(span));
    const offsets = try arena.alloc(i32, sel.kept + 1);
    offsets[0] = 0;
    var off: usize = 0;
    w = 0;
    for (sel.runs) |r| {
        off = takeRows(b, sel.idx[w..r.at], values, offsets[w + 1 ..], off);
        const lo: usize = @intCast(b.offsets[r.src]);
        const hi: usize = @intCast(b.offsets[r.src + r.len]);
        @memcpy(values[off..][0 .. hi - lo], b.values[lo..hi]);
        const shift: i32 = @as(i32, @intCast(off)) - @as(i32, @intCast(lo));
        for (b.offsets[r.src + 1 ..][0..r.len], offsets[r.at + 1 ..][0..r.len]) |x, *dst| dst.* = x + shift;
        off += hi - lo;
        w = r.at + r.len;
    }
    _ = takeRows(b, sel.idx[w..], values, offsets[w + 1 ..], off);
    return .{ .offsets = offsets, .values = values };
}

/// Appends `b`'s rows `idx` at `off` of `values`, each one's end offset into
/// `ends`; the offset past them.
fn takeRows(b: Bytes, idx: []const u32, values: []u8, ends: []i32, off: usize) usize {
    var o = off;
    for (idx, ends[0..idx.len]) |i, *e| {
        const s = b.at(i);
        @memcpy(values[o..][0..s.len], s);
        o += s.len;
        e.* = @intCast(o);
    }
    return o;
}

/// The rows `sel` keeps of `c`, its dictionary view carried along (`carryDict`).
pub fn select(arena: std.mem.Allocator, c: Column, sel: Selection) error{OutOfMemory}!Column {
    if (c.later) |l| {
        const rows = try selRows(arena, sel);
        if (l.rows) |was| for (rows) |*r| {
            r.* = was[r.*];
        };
        var out = c;
        out.len = sel.kept;
        out.later.?.rows = rows;
        return out;
    }
    if (c.codes_only) return codesOf(arena, c, try selectSlice(u32, arena, c.dict.?.codes, sel), try selectValidity(arena, c.validity, c.len, sel));
    const bm = try selectValidity(arena, c.validity, c.len, sel);
    const Op = struct {
        arena: std.mem.Allocator,
        c: Column,
        sel: Selection,
        fn fixed(o: @This(), comptime t: Tag) ![]Elem(t) {
            return selectSlice(Elem(t), o.arena, fixedOf(t, o.c.data), o.sel);
        }
        fn bytes(o: @This()) !Bytes {
            return selectBytes(o.arena, o.c.data.bytes, o.sel);
        }
        fn nested(o: @This()) error{OutOfMemory}!*const Nested {
            return permuteNested(o.arena, o.c.data.nested, try selRows(o.arena, o.sel));
        }
    };
    var out = Column.derived(c.ty, sel.kept, bm, try mapTag(Shape.of(c.data), Op{ .arena = arena, .c = c, .sel = sel }));
    if (c.dict) |d| if (d.values.len <= dict_carry_max) {
        out.dict = try carryDict(arena, d, try selectSlice(u32, arena, d.codes, sel));
    };
    return out;
}

/// The source row of each row `sel` keeps, for storage gathered row by row.
pub fn selRows(arena: std.mem.Allocator, sel: Selection) error{OutOfMemory}![]usize {
    const out = try arena.alloc(usize, sel.kept);
    var w: usize = 0;
    for (sel.runs) |r| {
        for (sel.idx[w..r.at], out[w..r.at]) |i, *o| o.* = i;
        for (out[r.at..][0..r.len], r.src..) |*o, i| o.* = i;
        w = r.at + r.len;
    }
    for (sel.idx[w..], out[w..]) |i, *o| o.* = i;
    return out;
}

/// `c`, or, handed on undecoded, its rows left decoded: into `arena` when some were
/// left out, else as the scan keeps them until its next batch.
pub fn decoded(arena: std.mem.Allocator, c: Column) anyerror!Column {
    const l = c.later orelse return c;
    return if (l.rows == null) l.vtable.all(l.src) else l.vtable.take(l.src, arena, l.rows);
}

/// Rows `idx` of `c`, codes kept as codes, a dictionary carried as `select` carries it.
pub fn pick(arena: std.mem.Allocator, c: Column, idx: []const usize) error{OutOfMemory}!Column {
    if (!c.codes_only) return permute(arena, c, idx);
    const codes = try arena.alloc(u32, idx.len);
    for (codes, idx) |*o, r| o.* = c.dict.?.codes[r];
    return codesOf(arena, c, codes, try permuteValidity(arena, c.validity, c.len, idx));
}

pub fn gather(arena: std.mem.Allocator, c: Column, keep: []const bool, kept: usize) !Column {
    return select(arena, c, try Selection.init(arena, keep, kept));
}

/// The rows `keep` marks of every column of `src`, into `out`, by one selection.
pub fn gatherColumns(arena: std.mem.Allocator, src: []const Column, out: []Column, keep: []const bool, kept: usize) !void {
    const sel = try Selection.init(arena, keep, kept);
    for (src, out) |c, *o| o.* = try select(arena, c, sel);
}

/// A codes-only column over `codes`, `c`'s dictionary carried along.
fn codesOf(arena: std.mem.Allocator, c: Column, codes: []const u32, validity: Bitmap) !Column {
    const d = try arena.create(Column.Dict);
    d.* = .{ .values = c.dict.?.values, .codes = codes, .id = c.dict.?.id };
    const offsets = try arena.alloc(i32, codes.len + 1);
    @memset(offsets, 0);
    return .{ .ty = c.ty, .len = codes.len, .validity = validity, .data = .{ .bytes = .{ .offsets = offsets, .values = &.{} } }, .dict = d, .codes_only = true, .keep_codes = c.keep_codes };
}

/// `c` with its strings written out, when it holds only codes; else `c` itself.
pub fn spell(arena: std.mem.Allocator, c: Column) !Column {
    if (!c.codes_only) return c;
    const d = c.dict.?;
    var total: usize = 0;
    for (d.codes[0..c.len], 0..) |k, r| if (c.validity.get(r)) {
        total += d.values[k].len;
    };
    const values = try arena.alloc(u8, try checkSpan(total));
    const offsets = try arena.alloc(i32, c.len + 1);
    var w: usize = 0;
    offsets[0] = 0;
    for (d.codes[0..c.len], 0..) |k, r| {
        if (c.validity.get(r)) {
            const v = d.values[k];
            @memcpy(values[w..][0..v.len], v);
            w += v.len;
        }
        offsets[r + 1] = @intCast(w);
    }
    var out = c;
    out.codes_only = false;
    out.keep_codes = false;
    out.data = .{ .bytes = .{ .offsets = offsets, .values = values } };
    return out;
}

/// `c`, holding only codes, with its strings written out as `select` leaves a
/// gathered column that holds them: its dictionary view carried only when small
/// (`carryDict`). `c` itself when it holds the strings.
pub fn spellSelected(arena: std.mem.Allocator, c: Column) !Column {
    if (!c.codes_only) return c;
    var out = try spell(arena, c);
    out.dict = try carryDict(arena, c.dict.?, c.dict.?.codes[0..c.len]);
    return out;
}

fn spellAll(arena: std.mem.Allocator, cols: []const Column) ![]const Column {
    for (cols, 0..) |c, i| if (c.codes_only) {
        const out = try arena.dupe(Column, cols);
        for (out[i..]) |*o| o.* = try spell(arena, o.*);
        return out;
    };
    return cols;
}

var dict_ids = platform.Atomic(u64).init(1);

/// The `Dict.id` of a dictionary made now: no other has it, in any thread's hands.
pub fn newDictId() u64 {
    return dict_ids.fetchAdd(1, .monotonic);
}

/// Past this many entries a dictionary view is dropped rather than copied along.
const dict_carry_max = 1024;

/// A dictionary view for a column derived from one that had `d`, over `codes`: the
/// values are copied into `arena`, since they may live in the arena the source
/// column came from, so only a small dictionary is carried; null past
/// `dict_carry_max` entries, the consumer then reading the values themselves.
fn carryDict(arena: std.mem.Allocator, d: *const Column.Dict, codes: []const u32) !?*const Column.Dict {
    if (d.values.len > dict_carry_max) return null;
    const vals = try arena.alloc([]const u8, d.values.len);
    for (vals, d.values) |*o, v| o.* = try arena.dupe(u8, v);
    const out = try arena.create(Column.Dict);
    out.* = .{ .values = vals, .codes = codes, .id = d.id };
    return out;
}

/// The validity of `chunks` laid end to end.
fn concatValidity(arena: std.mem.Allocator, chunks: []const Column, total: usize) !Bitmap {
    var bm = try Bitmap.initFull(arena, total);
    var off: usize = 0;
    for (chunks) |c| {
        if (!c.validity.allSet(c.len)) {
            for (0..c.len) |i| if (!c.validity.get(i)) bm.setValid(off + i, false);
        }
        off += c.len;
    }
    return bm;
}

pub fn concat(arena: std.mem.Allocator, chunks_raw: []const Column, total: usize) error{OutOfMemory}!Column {
    const chunks_in = try spellAll(arena, chunks_raw);
    std.debug.assert(chunks_in.len > 0);
    const chunks = try sameLayout(arena, chunks_in);
    const bm = try concatValidity(arena, chunks, total);
    const Op = struct {
        arena: std.mem.Allocator,
        chunks: []const Column,
        total: usize,
        fn fixed(o: @This(), comptime t: Tag) ![]Elem(t) {
            const out = try o.arena.alloc(Elem(t), o.total);
            var off: usize = 0;
            for (o.chunks) |c| {
                @memcpy(out[off..][0..c.len], fixedOf(t, c.data)[0..c.len]);
                off += c.len;
            }
            return out;
        }
        fn bytes(o: @This()) !Bytes {
            return concatBytes(o.arena, o.chunks, o.total);
        }
        fn nested(o: @This()) error{OutOfMemory}!*const Nested {
            return concatNested(o.arena, o.chunks, o.total);
        }
    };
    return Column.derived(chunks[0].ty, total, bm, try mapTag(Shape.of(chunks[0].data), Op{ .arena = arena, .chunks = chunks, .total = total }));
}

/// `concat` copying the chunks on up to `threads` threads, each chunk to its place;
/// the validity, a chunk's bits landing mid-byte, is copied first on this thread.
pub fn concatThreads(arena: std.mem.Allocator, chunks_raw: []const Column, total: usize, threads: usize) !Column {
    const chunks_in = try spellAll(arena, chunks_raw);
    if (chunks_in.len < 2 or total < 1 << 17 or chunks_in[0].data == .nested) return concat(arena, chunks_in, total);
    const chunks = try sameLayout(arena, chunks_in);
    const bm = try concatValidity(arena, chunks, total);
    const rows = try arena.alloc(usize, chunks.len);
    const bytes = try arena.alloc(usize, chunks.len);
    var off: usize = 0;
    var span: usize = 0;
    for (chunks, rows, bytes) |c, *r, *b| {
        r.* = off;
        b.* = span;
        off += c.len;
        if (c.data == .bytes) span += c.data.bytes.span(c.len);
    }
    const out = try allocData(arena, Shape.of(chunks[0].data), total, span);
    const Copy = struct {
        chunks: []const Column,
        rows: []const usize,
        bytes: []const usize,
        out: Column.Data,
        fn f(x: *const @This(), i: usize) void {
            const c = x.chunks[i];
            const at = x.rows[i];
            switch (c.data) {
                .bytes => |b| {
                    const o = x.out.bytes;
                    const lo: usize = @intCast(b.offsets[0]);
                    const hi: usize = @intCast(b.offsets[c.len]);
                    const base = x.bytes[i];
                    @memcpy(o.values[base..][0 .. hi - lo], b.values[lo..hi]);
                    for (b.offsets[1 .. c.len + 1], o.offsets[at + 1 ..][0..c.len]) |src, *dst| dst.* = @intCast(base + @as(usize, @intCast(src)) - lo);
                },
                .nested => unreachable,
                inline else => |_, tag| @memcpy(fixedOf(tag, x.out)[at..][0..c.len], fixedOf(tag, c.data)[0..c.len]),
            }
        }
    };
    try par.each(threads, chunks.len, &Copy{ .chunks = chunks, .rows = rows, .bytes = bytes, .out = out }, Copy.f);
    return Column.derived(chunks[0].ty, total, bm, out);
}

fn concatBytes(arena: std.mem.Allocator, chunks: []const Column, total: usize) !Bytes {
    var span: usize = 0;
    for (chunks) |c| span += c.data.bytes.span(c.len);
    const values = try arena.alloc(u8, try checkSpan(span));
    const offsets = try arena.alloc(i32, total + 1);
    offsets[0] = 0;

    var off: usize = 0;
    var w: usize = 0;
    for (chunks) |c| {
        const b = c.data.bytes;
        const lo: usize = @intCast(b.offsets[0]);
        const hi: usize = @intCast(b.offsets[c.len]);
        @memcpy(values[off..][0 .. hi - lo], b.values[lo..hi]);
        var i: usize = 0;
        while (i < c.len) : (i += 1) {
            w += 1;
            offsets[w] = @intCast(off + @as(usize, @intCast(b.offsets[i + 1])) - lo);
        }
        off += hi - lo;
    }
    return .{ .offsets = offsets, .values = values };
}

pub fn permute(arena: std.mem.Allocator, c_in: Column, idx: []const usize) error{OutOfMemory}!Column {
    std.debug.assert(c_in.later == null);
    const c = try spell(arena, c_in);
    const bm = try permuteValidity(arena, c.validity, c.len, idx);
    const Op = struct {
        arena: std.mem.Allocator,
        c: Column,
        idx: []const usize,
        fn fixed(o: @This(), comptime t: Tag) ![]Elem(t) {
            const src = fixedOf(t, o.c.data);
            const out = try o.arena.alloc(Elem(t), o.idx.len);
            for (o.idx, 0..) |r, i| out[i] = src[r];
            return out;
        }
        fn bytes(o: @This()) !Bytes {
            return o.c.data.bytes.take(o.arena, o.idx);
        }
        fn nested(o: @This()) error{OutOfMemory}!*const Nested {
            return permuteNested(o.arena, o.c.data.nested, o.idx);
        }
    };
    var out = Column.derived(c.ty, idx.len, bm, try mapTag(Shape.of(c.data), Op{ .arena = arena, .c = c, .idx = idx }));
    if (c.dict) |d| if (d.values.len <= dict_carry_max) {
        const codes = try arena.alloc(u32, idx.len);
        for (codes, idx) |*o, r| o.* = d.codes[r];
        out.dict = try carryDict(arena, d, codes);
    };
    return out;
}

/// The rows `refs` name, each a `.chunk` index into `srcs` and a `.row` in that chunk,
/// in that order: one column gathered across many of `srcs[0]`'s storage, as a sort
/// emits its chunks or a merge interleaves its sources. Rows taken from sources not
/// much longer than they are skip the per-row validity when no source holds a null,
/// as `permuteValidity` does. Dictionary views are dropped, as each chunk's differs.
pub fn takeAcross(a: std.mem.Allocator, srcs_raw: []const Column, refs: anytype) error{OutOfMemory}!Column {
    const srcs_in = try spellAll(a, srcs_raw);
    const srcs = try sameLayout(a, srcs_in);
    var bm = try Bitmap.initFull(a, refs.len);
    var total: usize = 0;
    for (srcs) |s| total += s.len;
    const valid = refs.len * 64 >= total and for (srcs) |s| {
        if (!s.validity.allSet(s.len)) break false;
    } else true;
    if (!valid) for (refs, 0..) |e, i| {
        if (!srcs[e.chunk].validity.get(e.row)) bm.setValid(i, false);
    };
    const Refs = @TypeOf(refs);
    const Op = struct {
        a: std.mem.Allocator,
        srcs: []const Column,
        refs: Refs,
        const ahead = 16;
        pub fn fixed(o: @This(), comptime t: Tag) ![]Elem(t) {
            const out = try o.a.alloc(Elem(t), o.refs.len);
            for (o.refs, out, 0..) |e, *x, i| {
                if (i + ahead < o.refs.len) {
                    const f = o.refs[i + ahead];
                    @prefetch(&fixedOf(t, o.srcs[f.chunk].data)[f.row], .{});
                }
                x.* = fixedOf(t, o.srcs[e.chunk].data)[e.row];
            }
            return out;
        }
        pub fn bytes(o: @This()) !Bytes {
            const parts = try o.a.alloc([]const u8, o.refs.len);
            defer o.a.free(parts);
            var span: usize = 0;
            for (o.refs, parts, 0..) |e, *s, i| {
                if (i + ahead < o.refs.len) {
                    const f = o.refs[i + ahead];
                    @prefetch(&o.srcs[f.chunk].data.bytes.offsets[f.row], .{});
                }
                s.* = o.srcs[e.chunk].data.bytes.at(e.row);
                span += s.len;
            }
            const offsets = try o.a.alloc(i32, o.refs.len + 1);
            const values = try o.a.alloc(u8, try checkSpan(span));
            offsets[0] = 0;
            var off: usize = 0;
            for (parts, offsets[1..], 0..) |s, *end, i| {
                if (i + ahead < parts.len) @prefetch(parts[i + ahead].ptr, .{});
                @memcpy(values[off..][0..s.len], s);
                off += s.len;
                end.* = @intCast(off);
            }
            return .{ .offsets = offsets, .values = values };
        }
        pub fn nested(o: @This()) error{OutOfMemory}!*const Nested {
            return takeAcrossNested(o.a, o.srcs, o.refs);
        }
    };
    const data = try mapTag(Shape.of(srcs[0].data), Op{ .a = a, .srcs = srcs, .refs = refs });
    return Column.derived(srcs[0].ty, refs.len, bm, data);
}

/// Rows `start..start + n` of `c` as a view on its buffers: byte offsets keep indexing
/// the same values buffer and a dictionary keeps its entries over a run of its codes.
/// The validity is a view too when `start` is a multiple of 8, and otherwise copied
/// shifted to row 0, as a view would read another row's bit.
pub fn slice(arena: std.mem.Allocator, c: Column, start: usize, n: usize) error{OutOfMemory}!Column {
    std.debug.assert(start + n <= c.len);
    if (c.later) |l| {
        var out = c;
        out.len = n;
        if (l.vtable == &Column.Later.unread) return out;
        out.later.?.rows = if (l.rows) |r| r[start..][0..n] else blk: {
            const r = try arena.alloc(usize, n);
            for (r, start..) |*x, i| x.* = i;
            break :blk r;
        };
        return out;
    }
    var out = c;
    out.len = n;
    out.validity = if (start % 8 == 0) .{ .bits = c.validity.bits[start / 8 ..][0 .. (n + 7) / 8], .len = n } else blk: {
        var v = try Bitmap.initFull(arena, n);
        for (0..n) |i| if (!c.validity.get(start + i)) v.setValid(i, false);
        break :blk v;
    };
    out.data = switch (c.data) {
        .bytes => |b| .{ .bytes = .{ .offsets = b.offsets[start..][0 .. n + 1], .values = b.values } },
        .nested => |nd| .{ .nested = try sliceNested(arena, nd, start, n) },
        inline else => |_, tag| dataLike(tag, Shape.of(c.data), fixedOf(tag, c.data)[start..][0..n]),
    };
    if (c.dict) |d| {
        const v = try arena.create(Column.Dict);
        v.* = .{ .values = d.values, .codes = d.codes[start..][0..n], .id = d.id };
        out.dict = v;
    }
    return out;
}

/// The validity of rows `idx` of a column of `n` rows. A few rows of a long column (a
/// probe batch's matches in a join's build side) are checked one by one: scanning the
/// whole bitmap for a null first cost more than the rows themselves.
fn permuteValidity(arena: std.mem.Allocator, v: Bitmap, n: usize, idx: []const usize) !Bitmap {
    var bm = try Bitmap.initFull(arena, idx.len);
    if (idx.len * 64 >= n and v.allSet(n)) return bm;
    for (idx, 0..) |r, i| {
        if (!v.get(r)) bm.setValid(i, false);
    }
    return bm;
}

/// `c`'s rows copied into `arena`, one memcpy per buffer: the gather of every row in
/// order, without the gather. Only the rows' own span is copied, as `c` may view a
/// larger buffer; a small dictionary view comes along (`carryDict`).
pub fn copy(arena: std.mem.Allocator, c: Column) error{OutOfMemory}!Column {
    if (c.later != null) return c;
    if (c.codes_only) {
        const bm = try Bitmap.initFull(arena, c.len);
        @memcpy(bm.bits, c.validity.bits[0..bm.bits.len]);
        return codesOf(arena, c, try arena.dupe(u32, c.dict.?.codes[0..c.len]), bm);
    }
    var out = c;
    out.dict = if (c.dict) |d| try carryDict(arena, d, try arena.dupe(u32, d.codes[0..c.len])) else null;
    out.validity = try Bitmap.initFull(arena, c.len);
    @memcpy(out.validity.bits, c.validity.bits[0..out.validity.bits.len]);
    out.data = switch (c.data) {
        .bytes => |b| blk: {
            if (b.offsets.len == 0) break :blk .{ .bytes = .{ .offsets = try arena.alloc(i32, 0), .values = &.{} } };
            const lo: usize = @intCast(b.offsets[0]);
            const hi: usize = @intCast(b.offsets[c.len]);
            const offs = try arena.alloc(i32, c.len + 1);
            for (offs, b.offsets[0 .. c.len + 1]) |*o, x| o.* = x - b.offsets[0];
            break :blk .{ .bytes = .{ .offsets = offs, .values = try arena.dupe(u8, b.values[lo..hi]) } };
        },
        .nested => |nd| .{ .nested = try copyNested(arena, nd, c.len) },
        inline else => |_, tag| dataLike(tag, Shape.of(c.data), try arena.dupe(Elem(tag), fixedOf(tag, c.data)[0..c.len])),
    };
    if (c.ty.isNested()) out.ty = try ownType(arena, c.ty);
    return out;
}

/// Column `c`, its storage already its own (a permute's), with every nested type
/// in it copied into `arena` too, as `copy` owns them.
pub fn ownTypes(arena: std.mem.Allocator, c: Column) error{OutOfMemory}!Column {
    if (!c.ty.isNested() or c.data != .nested) return c;
    var out = c;
    out.ty = try ownType(arena, c.ty);
    const nd = c.data.nested;
    out.data = .{ .nested = try newNested(arena, try ownType(arena, nd.ty), switch (nd.body) {
        .fields => |fs| blk: {
            const kids = try arena.alloc(Column, fs.len);
            for (fs, kids) |f, *k| k.* = try ownTypes(arena, f);
            break :blk .{ .fields = kids };
        },
        .list => |l| .{ .list = .{ .offsets = l.offsets, .child = try ownTypes(arena, l.child) } },
    }) };
    return out;
}

/// Nested type `t` copied into `arena`, its field names and parts with it: a copy
/// of a nested column outlives the reader whose schema its type came from, as a
/// parallel sort's runs outlive their lanes' files.
fn ownType(arena: std.mem.Allocator, t: types.Type) error{OutOfMemory}!types.Type {
    if (!t.isNested()) return t;
    var out = t;
    if (t.fields) |fs| {
        const nf = try arena.alloc(types.Type.Field, fs.len);
        for (nf, fs) |*o, f| o.* = .{ .name = try arena.dupe(u8, f.name), .ty = try ownType(arena, f.ty) };
        out.fields = nf;
    }
    if (t.elem) |e| {
        const ne = try arena.create(types.Type);
        ne.* = try ownType(arena, e.*);
        out.elem = ne;
    }
    return out;
}

/// `permute` on up to `threads` threads for a large `idx`, in chunks of rows: each
/// gathers its own, a string column's chunks first summing their bytes so each knows
/// where its values start.
pub fn permuteThreads(arena: std.mem.Allocator, c_in: Column, idx: []const usize, threads: usize) !Column {
    const c = try spell(arena, c_in);
    const n = idx.len;
    const nc = par.chunks(n, 1 << 16);
    if (threads < 2 or nc < 2 or c.data == .nested) return permute(arena, c, idx);
    var bm = try Bitmap.initFull(arena, n);
    const starts = try arena.alloc(usize, nc);
    var span: usize = 0;
    if (c.data == .bytes) {
        const Span = struct {
            b: Bytes,
            idx: []const usize,
            starts: []usize,
            fn f(x: *const @This(), i: usize) void {
                const r = par.bounds(x.idx.len, x.starts.len, i);
                x.starts[i] = x.b.spanOf(x.idx[r[0]..r[1]]);
            }
        };
        try par.each(threads, nc, &Span{ .b = c.data.bytes, .idx = idx, .starts = starts }, Span.f);
        for (starts) |*st| {
            const len = st.*;
            st.* = span;
            span += len;
        }
    }
    const out = try allocData(arena, Shape.of(c.data), n, span);
    const Gather = struct {
        c: Column,
        idx: []const usize,
        out: Column.Data,
        bm: *Bitmap,
        starts: []const usize,
        nulls: bool,
        fn f(x: *const @This(), i: usize) void {
            const r = par.bounds(x.idx.len, x.starts.len, i);
            const rows = x.idx[r[0]..r[1]];
            if (x.nulls) {
                for (rows, r[0]..) |row, at| if (!x.c.validity.get(row)) x.bm.setValid(at, false);
            }
            switch (x.c.data) {
                .bytes => |b| {
                    const o = x.out.bytes;
                    var off = x.starts[i];
                    for (rows, r[0]..) |row, w| {
                        const v = b.at(row);
                        @memcpy(o.values[off..][0..v.len], v);
                        off += v.len;
                        o.offsets[w + 1] = @intCast(off);
                    }
                },
                .nested => unreachable,
                inline else => |_, tag| {
                    const o = fixedOf(tag, x.out);
                    const s = fixedOf(tag, x.c.data);
                    for (rows, r[0]..) |row, at| o[at] = s[row];
                },
            }
        }
    };
    const g = Gather{ .c = c, .idx = idx, .out = out, .bm = &bm, .starts = starts, .nulls = !c.validity.allSet(c.len) };
    try par.each(threads, nc, &g, Gather.f);
    return Column.derived(c.ty, n, bm, out);
}

/// A column's heap, typed stores plus validity: what holding it costs. A byte
/// column counts only its rows' span, as it may view a larger buffer; a nested one
/// adds its children's, one not decoded nothing.
pub fn heapBytes(c: Column) usize {
    if (c.later != null) return 0;
    return c.validity.bits.len + switch (c.data) {
        .bytes => |b| b.span(c.len) + b.offsets.len * @sizeOf(i32),
        .nested => |nd| switch (nd.body) {
            .fields => |fs| blk: {
                var n: usize = 0;
                for (fs) |f| n += heapBytes(f);
                break :blk n;
            },
            .list => |l| l.offsets.len * @sizeOf(i32) + heapBytes(l.child),
        },
        inline else => |_, t| std.mem.sliceAsBytes(fixedOf(t, c.data)).len,
    };
}

pub const Tag = std.meta.Tag(Column.Data);

/// The storage a column of `kind` holds: the one kind-to-storage mapping, which
/// `Builder`, `Column.getValue` and the aggregate kernels derive theirs from.
pub fn storageOf(kind: types.TypeKind) Tag {
    return switch (kind) {
        .bool => .b,
        .date => .i32,
        .int, .time, .timestamp => .i64,
        .float => .f64,
        .decimal => .dec,
        .string, .bytes => .bytes,
        .array, .@"struct", .map => .nested,
    };
}

pub const Nested = struct {
    ty: types.Type,
    body: Body,

    pub const Body = union(enum) { list: List, fields: []const Column };
    pub const List = struct { offsets: []const i32, child: Column };
};

/// A map's entries as the struct its list holds: `key`, then `value`.
pub fn entryType(map: types.Type) types.Type {
    return .{ .kind = .@"struct", .fields = map.fields orelse &.{} };
}

/// The type of a list's or map's child column.
pub fn childType(ty: types.Type) types.Type {
    if (ty.kind == .map) return entryType(ty);
    return if (ty.elem) |e| e.* else types.Type.init(.string).asNullable();
}

/// The child rows list rows `rows` span, end to end, and the offsets that index
/// them from 0.
fn listTake(arena: std.mem.Allocator, l: Nested.List, rows: []const usize) error{OutOfMemory}!struct { offsets: []i32, idx: []usize } {
    var total: usize = 0;
    for (rows) |r| total += @intCast(l.offsets[r + 1] - l.offsets[r]);
    const offsets = try arena.alloc(i32, rows.len + 1);
    const idx = try arena.alloc(usize, try checkSpan(total));
    offsets[0] = 0;
    var w: usize = 0;
    for (rows, offsets[1..]) |r, *end| {
        for (@as(usize, @intCast(l.offsets[r]))..@as(usize, @intCast(l.offsets[r + 1]))) |x| {
            idx[w] = x;
            w += 1;
        }
        end.* = @intCast(w);
    }
    return .{ .offsets = offsets, .idx = idx };
}

/// A list's first `n` rows' child rows as a column of their own, the child itself
/// when they are all of it.
fn listChild(arena: std.mem.Allocator, l: Nested.List, n: usize) error{OutOfMemory}!Column {
    const lo: usize = @intCast(l.offsets[0]);
    const hi: usize = @intCast(l.offsets[n]);
    if (lo == 0 and hi == l.child.len) return l.child;
    const idx = try arena.alloc(usize, hi - lo);
    for (idx, lo..) |*x, r| x.* = r;
    return permute(arena, l.child, idx);
}

/// One list of type `ty` holding column `child`'s rows, as a value.
pub fn oneList(arena: std.mem.Allocator, ty: types.Type, child: Column) error{OutOfMemory}!value.Value {
    const offsets = try arena.alloc(i32, 2);
    offsets[0] = 0;
    offsets[1] = @intCast(child.len);
    return .{ .nested = .{ .node = try newNested(arena, ty, .{ .list = .{ .offsets = offsets, .child = child } }), .row = 0 } };
}

fn newNested(arena: std.mem.Allocator, ty: types.Type, body: Nested.Body) error{OutOfMemory}!*const Nested {
    const out = try arena.create(Nested);
    out.* = .{ .ty = ty, .body = body };
    return out;
}

/// Rows `rows` of nested storage `n`, its children gathered by them.
pub fn permuteNested(arena: std.mem.Allocator, n: *const Nested, rows: []const usize) error{OutOfMemory}!*const Nested {
    return newNested(arena, n.ty, switch (n.body) {
        .fields => |fs| blk: {
            const kids = try arena.alloc(Column, fs.len);
            for (fs, kids) |f, *k| k.* = try permute(arena, f, rows);
            break :blk .{ .fields = kids };
        },
        .list => |l| blk: {
            const t = try listTake(arena, l, rows);
            break :blk .{ .list = .{ .offsets = t.offsets, .child = try permute(arena, l.child, t.idx) } };
        },
    });
}

const ChildRef = struct { chunk: usize, row: usize };

/// `takeAcross` for nested storage: a struct's children gathered by the same rows
/// across the sources, a list's child by the rows each picked row spans in its own
/// source.
fn takeAcrossNested(a: std.mem.Allocator, srcs: []const Column, refs: anytype) error{OutOfMemory}!*const Nested {
    const n0 = srcs[0].data.nested;
    const kids_of = try a.alloc(Column, srcs.len);
    switch (n0.body) {
        .fields => |fs0| {
            const kids = try a.alloc(Column, fs0.len);
            for (kids, 0..) |*k, i| {
                for (srcs, kids_of) |src, *x| x.* = src.data.nested.body.fields[i];
                k.* = try takeAcross(a, kids_of, refs);
            }
            return newNested(a, n0.ty, .{ .fields = kids });
        },
        .list => {
            var total: usize = 0;
            for (refs) |e| {
                const l = srcs[e.chunk].data.nested.body.list;
                total += @intCast(l.offsets[e.row + 1] - l.offsets[e.row]);
            }
            const offsets = try a.alloc(i32, refs.len + 1);
            const crefs = try a.alloc(ChildRef, try checkSpan(total));
            offsets[0] = 0;
            var w: usize = 0;
            for (refs, offsets[1..]) |e, *end| {
                const l = srcs[e.chunk].data.nested.body.list;
                for (@as(usize, @intCast(l.offsets[e.row]))..@as(usize, @intCast(l.offsets[e.row + 1]))) |x| {
                    crefs[w] = .{ .chunk = e.chunk, .row = x };
                    w += 1;
                }
                end.* = @intCast(w);
            }
            for (srcs, kids_of) |src, *x| x.* = src.data.nested.body.list.child;
            return newNested(a, n0.ty, .{ .list = .{ .offsets = offsets, .child = try takeAcross(a, kids_of, crefs) } });
        },
    }
}

/// `concat` for nested storage: a struct's children laid end to end, a list's
/// offsets rebased onto its children laid end to end.
fn concatNested(arena: std.mem.Allocator, chunks: []const Column, total: usize) error{OutOfMemory}!*const Nested {
    const n0 = chunks[0].data.nested;
    const parts = try arena.alloc(Column, chunks.len);
    switch (n0.body) {
        .fields => |fs0| {
            const kids = try arena.alloc(Column, fs0.len);
            for (kids, 0..) |*k, i| {
                for (chunks, parts) |c, *x| x.* = c.data.nested.body.fields[i];
                k.* = try concat(arena, parts, total);
            }
            return newNested(arena, n0.ty, .{ .fields = kids });
        },
        .list => {
            const offsets = try arena.alloc(i32, total + 1);
            offsets[0] = 0;
            var w: usize = 0;
            var base: usize = 0;
            for (chunks, parts) |c, *x| {
                const l = c.data.nested.body.list;
                x.* = try listChild(arena, l, c.len);
                const lo = l.offsets[0];
                for (l.offsets[1 .. c.len + 1]) |o| {
                    w += 1;
                    offsets[w] = @intCast(base + @as(usize, @intCast(o - lo)));
                }
                base += x.len;
            }
            return newNested(arena, n0.ty, .{ .list = .{ .offsets = offsets, .child = try concat(arena, parts, base) } });
        },
    }
}

/// Rows `start..start + n` of nested storage as a view: a struct's children
/// sliced alike, a list's offsets narrowed over the same child.
fn sliceNested(arena: std.mem.Allocator, nd: *const Nested, start: usize, n: usize) error{OutOfMemory}!*const Nested {
    return newNested(arena, nd.ty, switch (nd.body) {
        .fields => |fs| blk: {
            const kids = try arena.alloc(Column, fs.len);
            for (fs, kids) |f, *k| k.* = try slice(arena, f, start, n);
            break :blk .{ .fields = kids };
        },
        .list => |l| .{ .list = .{ .offsets = l.offsets[start..][0 .. n + 1], .child = l.child } },
    });
}

/// The first `n` rows of nested storage copied into `arena`, a list's child cut to
/// the rows they span.
fn copyNested(arena: std.mem.Allocator, nd: *const Nested, n: usize) error{OutOfMemory}!*const Nested {
    return newNested(arena, try ownType(arena, nd.ty), switch (nd.body) {
        .fields => |fs| blk: {
            const kids = try arena.alloc(Column, fs.len);
            for (fs, kids) |f, *k| k.* = try copy(arena, f);
            break :blk .{ .fields = kids };
        },
        .list => |l| blk: {
            const offsets = try arena.alloc(i32, n + 1);
            for (offsets, l.offsets[0 .. n + 1]) |*o, x| o.* = x - l.offsets[0];
            const whole = l.offsets[0] == 0 and l.offsets[n] == l.child.len;
            break :blk .{ .list = .{ .offsets = offsets, .child = if (whole) try copy(arena, l.child) else try ownTypes(arena, try listChild(arena, l, n)) } };
        },
    });
}

/// The element type of a fixed-width storage.
pub fn Elem(comptime t: Tag) type {
    return switch (t) {
        .dec => value.Decimal,
        .d64 => Dec64,
        else => std.meta.Elem(@FieldType(Column.Data, @tagName(t))),
    };
}

/// A fixed-width storage's elements as a plain slice, for layout-generic code that
/// moves elements without reading them as numbers: copies, gathers, spills, sizes.
/// Decimal values are read through `decimals`.
pub inline fn fixedOf(comptime t: Tag, d: Column.Data) []Elem(t) {
    return switch (t) {
        .dec => d.dec.wide_cells,
        .d64 => d.d64.narrow_cells,
        else => @field(d, @tagName(t)),
    };
}

/// Fixed-width storage over `s`. A narrow decimal needs its scale, so it is built
/// with `dataLike`.
pub inline fn dataOf(comptime t: Tag, s: []Elem(t)) Column.Data {
    if (t == .d64) @compileError("a narrow decimal is built with dataLike");
    return if (t == .dec) decimalData(s) else @unionInit(Column.Data, @tagName(t), s);
}

/// Fixed-width storage over `s`, in the layout `shape` names: the one way generic
/// code builds a `Data` that may be a narrow decimal.
pub inline fn dataLike(comptime t: Tag, shape: Shape, s: []Elem(t)) Column.Data {
    return if (t == .d64) .{ .d64 = .{ .narrow_cells = s, .scale = shape.scale } } else dataOf(t, s);
}

/// The one constructor of wide decimal storage.
pub inline fn decimalData(s: []value.Decimal) Column.Data {
    return .{ .dec = .{ .wide_cells = s } };
}

/// Decimal storage, wide (`DecStore`, each cell its own scale) or narrow
/// (`D64Store`, every cell an i64 at the column's one scale, a third the bytes).
/// Their slices are reachable only through `decimals` (to read values) and `fixedOf`
/// (to move elements), so a tagged capture, `@field` or an `inline else` over `Data`
/// cannot index one without naming either.
pub const DecStore = struct {
    wide_cells: []value.Decimal,
};

pub const D64Store = struct {
    narrow_cells: []Dec64,
    scale: u8,
};

/// What building a `Data` like another's takes besides its elements: the storage,
/// and a narrow decimal's scale.
pub const Shape = struct {
    tag: Tag,
    scale: u8 = 0,

    pub fn of(d: Column.Data) Shape {
        return .{ .tag = d, .scale = if (d == .d64) d.d64.scale else 0 };
    }
};

/// A `Data` of `shape`, from `op.fixed(t)` for a fixed-width storage,
/// `op.bytes()` for bytes and `op.nested()` for nested storage: the per-storage dispatch every column copy, merge and
/// spill read goes through, so none can miss a storage.
pub fn mapTag(shape: Shape, op: anytype) !Column.Data {
    return switch (shape.tag) {
        .bytes => .{ .bytes = try op.bytes() },
        .nested => .{ .nested = try op.nested() },
        inline else => |t| dataLike(t, shape, try op.fixed(t)),
    };
}

/// Unfilled buffers for `n` rows of `shape`; a bytes one gets `span` value bytes and
/// `n + 1` offsets, the first set to 0.
pub fn allocData(arena: std.mem.Allocator, shape: Shape, n: usize, span: usize) !Column.Data {
    const Op = struct {
        arena: std.mem.Allocator,
        n: usize,
        span: usize,
        fn fixed(o: @This(), comptime t: Tag) ![]Elem(t) {
            return o.arena.alloc(Elem(t), o.n);
        }
        fn bytes(o: @This()) !Bytes {
            const offsets = try o.arena.alloc(i32, o.n + 1);
            offsets[0] = 0;
            return .{ .offsets = offsets, .values = try o.arena.alloc(u8, try checkSpan(o.span)) };
        }
        fn nested(_: @This()) !*const Nested {
            unreachable;
        }
    };
    return mapTag(shape, Op{ .arena = arena, .n = n, .span = span });
}

pub const Column = struct {
    ty: types.Type,
    len: usize,
    validity: Bitmap,
    data: Data,
    dict: ?*const Dict = null,
    /// The strings held only as `dict`'s codes: `data` is every row empty. Made for a
    /// pipeline whose readers of the column group by it (`Encoder` reads codes) or
    /// filter on it per dictionary entry (`op/dict_filter.zig`), the filter spelling
    /// out the rows it keeps; whatever else meets one has it spelled out first (`spell`).
    codes_only: bool = false,
    /// With `codes_only`, a filter that reads the column hands it on as codes still:
    /// its read's plan proved the stage after the filters, a select or aggregate,
    /// never names it.
    keep_codes: bool = false,
    /// Set for rows the scan has not decoded: `data` holds nothing. A scan hands such a
    /// column only to an operator that picks rows of it and reads no value
    /// (`runtime/lanes/later.zig`): a filter or a join, which gathers what it keeps or
    /// hands it on so too (`picker.zig`), and the top-k core, which decodes a batch it
    /// keeps a row of (`decoded`).
    later: ?Later = null,

    /// Rows still to be decoded or gathered, all of them or `rows`, by asking whoever
    /// handed them on before its next batch.
    pub const Later = struct {
        src: *anyopaque,
        vtable: *const VTable,
        rows: ?[]const usize = null,

        pub const VTable = struct {
            /// The rows given, all when null, decoded into the arena.
            take: *const fn (*anyopaque, std.mem.Allocator, ?[]const usize) anyerror!Column,
            /// The whole batch's, decoded once however often it is asked for.
            all: *const fn (*anyopaque) anyerror!Column,
        };

        /// Of a column that was handed on undecoded and that nothing will ask for, kept
        /// past the batch it came in.
        pub const unread = VTable{ .take = noRows, .all = nothing };

        fn noRows(_: *anyopaque, _: std.mem.Allocator, _: ?[]const usize) anyerror!Column {
            return error.ColumnNotRead;
        }

        fn nothing(_: *anyopaque) anyerror!Column {
            return error.ColumnNotRead;
        }
    };

    /// A column's values as codes into `values`; `id`, when not 0, names the
    /// dictionary for the process, so a consumer may remember what it made of it.
    pub const Dict = struct { values: []const []const u8, codes: []const u32, id: u64 = 0 };

    pub const Data = union(enum) {
        b: []bool,
        i32: []i32,
        i64: []i64,
        f64: []f64,
        dec: DecStore,
        d64: D64Store,
        bytes: Bytes,
        nested: *const Nested,
    };

    /// A column of no rows.
    pub fn none(arena: std.mem.Allocator, ty: types.Type) !Column {
        var b = try Builder.initCapacity(arena, ty, 0);
        return b.finish();
    }

    /// The text of valid row `i` of a string or bytes column, held as it is or as codes.
    pub inline fn textAt(self: *const Column, i: usize) []const u8 {
        return if (self.codes_only) self.dict.?.values[self.dict.?.codes[i]] else self.data.bytes.at(i);
    }

    pub fn getValue(self: Column, i: usize) Value {
        std.debug.assert(self.later == null);
        if (!self.validity.get(i)) return .null;
        if (self.codes_only) return if (self.ty.kind == .bytes) .{ .bytes = self.textAt(i) } else .{ .string = self.textAt(i) };
        return switch (self.ty.kind) {
            .array, .@"struct", .map => .{ .nested = .{ .node = self.data.nested, .row = i } },
            .decimal => .{ .decimal = decimals(self).at(i) },
            inline else => |k| blk: {
                const t = comptime storageOf(k);
                break :blk @unionInit(Value, @tagName(k), if (t == .bytes) self.data.bytes.at(i) else fixedOf(t, self.data)[i]);
            },
        };
    }

    /// A column built from other columns' rows: it owns its buffers, so it carries
    /// no dictionary, whatever its sources had.
    pub fn derived(ty: types.Type, len: usize, validity: Bitmap, data: Data) Column {
        return .{ .ty = ty, .len = len, .validity = validity, .data = data, .dict = null };
    }
};

/// A decimal column's values, one case per storage layout. A loop switches on it
/// with `inline else`, so each layout gets its own specialized loop.
pub const DecView = union(enum) {
    wide: []value.Decimal,
    narrow: Narrow,

    pub const Narrow = struct {
        cells: []Dec64,
        scale: u8,
    };

    pub inline fn at(v: DecView, i: usize) value.Decimal {
        return switch (v) {
            .wide => |s| s[i],
            .narrow => |n| n.cells[i].at(n.scale),
        };
    }
};

/// The one way to read a decimal column's values; `DecStore` and `D64Store` admit
/// no other.
pub inline fn decimals(c: Column) DecView {
    return switch (c.data) {
        .d64 => |n| .{ .narrow = .{ .cells = n.narrow_cells, .scale = n.scale } },
        else => .{ .wide = c.data.dec.wide_cells },
    };
}

/// A decimal column's cells when its layout is already known, for a loop that
/// settles it once (`decimals` switches on every call).
pub inline fn wideCells(c: Column) []value.Decimal {
    return c.data.dec.wide_cells;
}

pub inline fn narrowCells(c: Column) DecView.Narrow {
    return .{ .cells = c.data.d64.narrow_cells, .scale = c.data.d64.scale };
}

/// Wide decimal cells as narrow storage when every present one has the same scale
/// and an i64 holds it, else as they are; a null's cell reads 0.
pub fn packDecimals(arena: std.mem.Allocator, validity: Bitmap, cells: []value.Decimal) !Column.Data {
    const all = validity.allSet(cells.len);
    var scale: ?u8 = null;
    for (cells, 0..) |d, i| {
        if (!all and !validity.get(i)) continue;
        if (std.math.cast(i64, d.unscaled) == null) return decimalData(cells);
        if (scale) |sc| {
            if (d.scale != sc) return decimalData(cells);
        } else scale = d.scale;
    }
    const out = try arena.alloc(Dec64, cells.len);
    for (cells, out, 0..) |d, *o, i|
        o.* = if (all or validity.get(i)) Dec64.of(@intCast(d.unscaled)) else Dec64.of(0);
    return .{ .d64 = .{ .narrow_cells = out, .scale = scale orelse 0 } };
}

/// `c` with wide decimal storage: as it is unless narrow.
pub fn widened(arena: std.mem.Allocator, c: Column) !Column {
    if (c.data != .d64) return c;
    const cells = try arena.alloc(value.Decimal, c.len);
    const v = decimals(c);
    for (cells, 0..) |*o, i| o.* = v.at(i);
    var out = c;
    out.data = decimalData(cells);
    return out;
}

/// `cols` all in one layout, for code copying cells from one into another's: as
/// they are when their shapes agree, else each decimal one widened.
pub fn sameLayout(arena: std.mem.Allocator, cols: []const Column) ![]const Column {
    if (cols.len < 2) return cols;
    const s0 = Shape.of(cols[0].data);
    for (cols[1..]) |c| {
        const sh = Shape.of(c.data);
        if (sh.tag != s0.tag or sh.scale != s0.scale) break;
    } else return cols;
    const out = try arena.alloc(Column, cols.len);
    for (cols, out) |c, *o| o.* = try widened(arena, c);
    return out;
}

pub const Builder = struct {
    arena: std.mem.Allocator,
    ty: types.Type,
    dict_src: ?u64 = null,
    dict_vals: ?[]const []const u8 = null,
    dict_codes: std.ArrayListUnmanaged(u32) = .empty,
    bits: std.array_list.Managed(u8),
    rows: usize = 0,
    store: Store,
    nscale: u8 = 0,
    /// Dictionary-coded strings kept as codes only (`Column.codes_only`), until a row
    /// arrives otherwise and `spellSoFar` writes them out.
    codes_only: bool = false,

    pub const BytesStore = struct {
        values: std.array_list.Managed(u8),
        ends: std.array_list.Managed(i32),
    };

    pub const Store = union(Tag) {
        b: std.array_list.Managed(bool),
        i32: std.array_list.Managed(i32),
        i64: std.array_list.Managed(i64),
        f64: std.array_list.Managed(f64),
        dec: std.array_list.Managed(value.Decimal),
        d64: std.array_list.Managed(Dec64),
        bytes: BytesStore,
        nested: ?*NestedBuilder,
    };

    pub const NestedBuilder = union(enum) {
        list: struct { ends: std.array_list.Managed(i32), child: Builder },
        fields: []Builder,
    };

    pub const AppendError = error{ OutOfMemory, CastFailed };

    pub fn init(arena: std.mem.Allocator, ty: types.Type) Builder {
        const bytes_store: Store = .{ .bytes = .{
            .values = std.array_list.Managed(u8).init(arena),
            .ends = std.array_list.Managed(i32).init(arena),
        } };
        const narrow = ty.kind == .decimal and ty.precision >= 1;
        const store: Store = if (narrow) .{ .d64 = std.array_list.Managed(Dec64).init(arena) } else switch (storageOf(ty.kind)) {
            .bytes => bytes_store,
            .nested => .{ .nested = null },
            inline else => |t| @unionInit(Store, @tagName(t), std.array_list.Managed(Elem(t)).init(arena)),
        };
        return .{ .arena = arena, .ty = ty, .bits = std.array_list.Managed(u8).init(arena), .store = store, .nscale = ty.scale };
    }

    /// Whether this builder holds its decimals narrow, as `Dec64` cells at `nscale`;
    /// a DECIMAL of known precision starts so, whatever its digits (a SUM is typed
    /// 38 wide but nearly always fits), and widens at the first value that is not
    /// at that scale or not held by an i64, as `finish` would pack it anyway.
    pub fn narrowDecimals(self: *const Builder) bool {
        return self.store == .d64;
    }

    inline fn narrowOf(self: *const Builder, d: value.Decimal) ?Dec64 {
        if (d.scale != self.nscale) return null;
        return Dec64.of(std.math.cast(i64, d.unscaled) orelse return null);
    }

    /// The narrow cells moved to wide ones, capacity kept, for a value they cannot hold.
    fn widen(self: *Builder) !void {
        const l = self.store.d64;
        var w = try std.array_list.Managed(value.Decimal).initCapacity(self.arena, @max(l.capacity, l.items.len + 1));
        for (l.items) |x| w.appendAssumeCapacity(x.at(self.nscale));
        self.store = .{ .dec = w };
    }

    inline fn wideFor(self: *Builder, comptime T: type) !void {
        if (T == value.Decimal and self.store == .d64) try self.widen();
    }

    fn pushValid(self: *Builder, ok: bool) !void {
        if (self.rows & 7 == 0) try self.bits.append(0xFF);
        if (!ok) self.bits.items[self.rows >> 3] &= ~(@as(u8, 1) << @intCast(self.rows & 7));
        self.rows += 1;
    }

    /// Records `count` valid rows, a whole byte at a time; bits of the current
    /// partial byte are set, since nothing clears one except an actual null.
    fn pushValidRun(self: *Builder, count: usize) !void {
        const end = self.rows + count;
        const need = (end + 7) / 8;
        try self.bits.ensureTotalCapacity(need);
        while (self.bits.items.len < need) self.bits.appendAssumeCapacity(0xFF);
        self.rows = end;
    }

    /// Records `count` null rows; the partial byte they end in keeps its later bits
    /// set, as `pushValidRun` expects.
    fn pushNullRun(self: *Builder, count: usize) !void {
        const end = self.rows + count;
        const need = (end + 7) / 8;
        try self.bits.ensureTotalCapacity(need);
        while (self.rows < end and self.rows & 7 != 0) : (self.rows += 1)
            self.bits.items[self.rows >> 3] &= ~(@as(u8, 1) << @intCast(self.rows & 7));
        while (self.bits.items.len < need) self.bits.appendAssumeCapacity(0);
        if (end & 7 != 0 and self.rows < end) self.bits.items[need - 1] |= ~((@as(u8, 1) << @intCast(end & 7)) - 1);
        self.rows = end;
    }

    const BYTES_PER_ROW_HINT = 24;

    /// `init` with the buffers pre-sized for `rows`; otherwise the values buffer
    /// grows by doubling and each growth copies everything appended so far.
    pub fn initCapacity(arena: std.mem.Allocator, ty: types.Type, rows: usize) !Builder {
        var b = init(arena, ty);
        try b.bits.ensureTotalCapacity((rows + 7) / 8);
        switch (b.store) {
            .bytes => |*l| {
                try l.ends.ensureTotalCapacity(rows);
                try l.values.ensureTotalCapacity(rows * BYTES_PER_ROW_HINT);
            },
            .nested => {},
            inline else => |*l| try l.ensureTotalCapacity(rows),
        }
        return b;
    }

    pub fn appendBulk(self: *Builder, comptime T: type, vals: []const T) !void {
        try self.wideFor(T);
        switch (self.store) {
            inline else => |*l| {
                if (@TypeOf(l.items) != []T) return error.BulkTypeMismatch;
                try l.appendSlice(vals);
            },
            .bytes, .nested => return error.BulkTypeMismatch,
        }
        try self.pushValidRun(vals.len);
    }

    /// Room for `n` more values of a fixed-width store, written in place and then
    /// counted, all valid, by `commitSlots`; skips the copy a temporary would cost.
    pub fn reserveSlots(self: *Builder, comptime T: type, n: usize) ![]T {
        try self.wideFor(T);
        switch (self.store) {
            inline else => |*l| {
                if (@TypeOf(l.items) != []T) return error.BulkTypeMismatch;
                try l.ensureUnusedCapacity(n);
                return l.unusedCapacitySlice()[0..n];
            },
            .bytes, .nested => return error.BulkTypeMismatch,
        }
    }

    pub fn commitSlots(self: *Builder, comptime T: type, n: usize) !void {
        try self.wideFor(T);
        switch (self.store) {
            inline else => |*l| {
                if (@TypeOf(l.items) != []T) return error.BulkTypeMismatch;
                l.items.len += n;
            },
            .bytes, .nested => return error.BulkTypeMismatch,
        }
        try self.pushValidRun(n);
    }

    pub fn appendBytesScattered(self: *Builder, vals: []const []const u8, defs: ?[]const u32, max_def: u32) !void {
        if (self.store != .bytes) return error.BulkTypeMismatch;
        const l = &self.store.bytes;
        const all_present = if (defs) |d| d.len == vals.len else true;
        if (all_present) {
            var total: usize = 0;
            for (vals) |s| total += s.len;
            _ = try checkSpan(l.values.items.len + total);
            try l.values.ensureUnusedCapacity(total);
            try l.ends.ensureUnusedCapacity(vals.len);
            for (vals) |s| {
                l.values.appendSliceAssumeCapacity(s);
                l.ends.appendAssumeCapacity(@intCast(l.values.items.len));
            }
            try self.pushValidRun(vals.len);
            return;
        }
        const d = defs.?;
        try l.ends.ensureUnusedCapacity(d.len);
        var j: usize = 0;
        for (d) |lvl| {
            const present = lvl == max_def;
            if (present) {
                if (j >= vals.len) return error.BulkTypeMismatch;
                try l.values.appendSlice(vals[j]);
                j += 1;
            }
            l.ends.appendAssumeCapacity(@intCast(try checkSpan(l.values.items.len)));
            try self.pushValid(present);
        }
    }

    /// Rows given as codes into a dictionary page's values, laid end to end in
    /// `flat` at `offs` with at least 16 bytes to spare past the last: `codes` are the
    /// present rows' in order, `defs` (when given) places them among the nulls. An
    /// entry of 16 bytes or fewer moves in one fixed copy, never a call, and neither
    /// side is read or written past what it holds.
    pub fn appendDictBytes(self: *Builder, flat: []const u8, offs: []const i32, codes: []const u32, defs: ?[]const u32, max_def: u32) !void {
        if (self.store != .bytes) return error.BulkTypeMismatch;
        const l = &self.store.bytes;
        const rows = if (defs) |d| d.len else codes.len;
        try l.ends.ensureUnusedCapacity(rows);
        if (self.codes_only) {
            @memset(l.ends.addManyAsSliceAssumeCapacity(rows), @intCast(l.values.items.len));
            if (defs == null or defs.?.len == codes.len) return self.pushValidRun(codes.len);
            for (defs.?) |lvl| try self.pushValid(lvl == max_def);
            return;
        }
        var total: usize = 0;
        for (codes) |c| total += @intCast(offs[c + 1] - offs[c]);
        _ = try checkSpan(l.values.items.len + total);
        try l.values.ensureUnusedCapacity(total + 16);
        const out = l.values.items.ptr;
        var w = l.values.items.len;
        if (defs == null or defs.?.len == codes.len) {
            for (codes) |c| {
                w = moveEntry(out, w, flat, offs[c], offs[c + 1]);
                l.ends.appendAssumeCapacity(@intCast(w));
            }
            l.values.items.len = w;
            return self.pushValidRun(codes.len);
        }
        var j: usize = 0;
        for (defs.?) |lvl| {
            const present = lvl == max_def;
            if (present) {
                if (j >= codes.len) return error.BulkTypeMismatch;
                w = moveEntry(out, w, flat, offs[codes[j]], offs[codes[j] + 1]);
                j += 1;
            }
            l.ends.appendAssumeCapacity(@intCast(w));
            l.values.items.len = w;
            try self.pushValid(present);
        }
    }

    inline fn moveEntry(out: [*]u8, w: usize, flat: []const u8, lo_i: i32, hi_i: i32) usize {
        const lo: usize = @intCast(lo_i);
        const n: usize = @intCast(hi_i - lo_i);
        if (n <= 16) {
            out[w..][0..16].* = flat[lo..][0..16].*;
        } else @memcpy(out[w..][0..n], flat[lo..][0..n]);
        return w + n;
    }

    /// Bulk append where only present rows supply a value: `defs[i] == max_def`
    /// marks a row present, and a null consumes a slot without one.
    pub fn appendBulkScattered(
        self: *Builder,
        comptime T: type,
        vals: []const T,
        defs: []const u32,
        max_def: u32,
    ) !void {
        if (defs.len == vals.len) return self.appendBulk(T, vals);
        try self.wideFor(T);
        switch (self.store) {
            inline else => |*l| {
                if (@TypeOf(l.items) != []T) return error.BulkTypeMismatch;
                try l.ensureUnusedCapacity(defs.len);
                try self.bits.ensureTotalCapacity((self.rows + defs.len + 7) / 8);
                var j: usize = 0;
                for (defs) |d| {
                    const present = d == max_def;
                    if (present) {
                        if (j >= vals.len) return error.BulkTypeMismatch;
                        l.appendAssumeCapacity(vals[j]);
                        j += 1;
                    } else {
                        l.appendAssumeCapacity(std.mem.zeroes(T));
                    }
                    try self.pushValid(present);
                }
            },
            .bytes, .nested => return error.BulkTypeMismatch,
        }
    }

    /// Typed appends for a producer that already knows the cell's kind (the CSV
    /// reader). The caller guarantees the store matches.
    pub fn appendInt(self: *Builder, x: i64) !void {
        try self.pushValid(true);
        try self.store.i64.append(x);
    }
    pub fn appendFloat(self: *Builder, x: f64) !void {
        try self.pushValid(true);
        try self.store.f64.append(x);
    }
    pub fn appendStr(self: *Builder, s: []const u8) !void {
        try self.pushValid(true);
        const l = &self.store.bytes;
        try l.values.appendSlice(s);
        try l.ends.append(@intCast(try checkSpan(l.values.items.len)));
    }
    /// A decimal goes through `appendDecimal` or `appendDecimalAssumeCapacity`.
    pub fn appendAs(self: *Builder, comptime t: Tag, x: Elem(t)) !void {
        if (t == .dec or t == .d64) @compileError("a decimal is appended with appendDecimal");
        try self.pushValid(true);
        try @field(self.store, @tagName(t)).append(x);
    }
    pub fn appendDecimal(self: *Builder, d: value.Decimal) !void {
        try self.pushValid(true);
        if (self.store == .d64) {
            if (self.narrowOf(d)) |x| return self.store.d64.append(x);
            try self.widen();
        }
        try self.store.dec.append(d);
    }
    /// `appendAs` for a builder `initCapacity` sized for this row, checked only by
    /// the list's own assertion in safe builds.
    pub fn appendAsAssumeCapacity(self: *Builder, comptime t: Tag, x: Elem(t)) void {
        if (t == .dec or t == .d64) @compileError("a decimal is appended with appendDecimal");
        if (self.rows & 7 == 0) self.bits.appendAssumeCapacity(0xFF);
        self.rows += 1;
        @field(self.store, @tagName(t)).appendAssumeCapacity(x);
    }
    pub fn appendDecimalAssumeCapacity(self: *Builder, d: value.Decimal) !void {
        if (self.rows & 7 == 0) self.bits.appendAssumeCapacity(0xFF);
        self.rows += 1;
        if (self.store == .d64) {
            if (self.narrowOf(d)) |x| return self.store.d64.appendAssumeCapacity(x);
            try self.widen();
        }
        self.store.dec.appendAssumeCapacity(d);
    }
    pub fn appendNull(self: *Builder) error{OutOfMemory}!void {
        self.append(.null) catch |e| return switch (e) {
            error.CastFailed => unreachable,
            error.OutOfMemory => error.OutOfMemory,
        };
    }

    /// Room for `n` more bytes of a bytes column's next value, which a producer
    /// fills in place and then records with `commitBytes`.
    pub fn reserveBytes(self: *Builder, n: usize) ![]u8 {
        const l = &self.store.bytes.values;
        try l.ensureUnusedCapacity(n);
        return l.unusedCapacitySlice()[0..n];
    }

    pub fn commitBytes(self: *Builder, n: usize) !void {
        try self.pushValid(true);
        const l = &self.store.bytes;
        l.values.items.len += n;
        try l.ends.append(@intCast(try checkSpan(l.values.items.len)));
    }

    pub fn append(self: *Builder, v: Value) AppendError!void {
        if (self.store == .nested) return self.appendNested(v);
        const int: ?i64 = if (self.store == .i64 and !v.isNull()) self.asI64(v) else null;
        const ok = !v.isNull() and (self.store != .i64 or int != null);
        try self.pushValid(ok);
        switch (self.store) {
            .b => |*l| try l.append(if (ok) v.bool else false),
            .i32 => |*l| try l.append(if (ok) v.date else 0),
            .i64 => |*l| try l.append(int orelse 0),
            .f64 => |*l| try l.append(if (ok) self.asF64(v) else 0),
            .dec => |*l| try l.append(self.asDec(v)),
            .d64 => |*l| {
                const d = self.asDec(v);
                if (self.narrowOf(d)) |x| try l.append(x) else {
                    try self.widen();
                    try self.store.dec.append(d);
                }
            },
            .bytes => |*l| {
                if (ok) try l.values.appendSlice(self.asBytes(v));
                try l.ends.append(@intCast(try checkSpan(l.values.items.len)));
            },
            .nested => unreachable,
        }
    }

    /// The child builders of a nested builder, made at its first row.
    pub fn nestedStore(self: *Builder) error{OutOfMemory}!*NestedBuilder {
        if (self.store.nested) |nb| return nb;
        const nb = try self.arena.create(NestedBuilder);
        nb.* = switch (self.ty.kind) {
            .@"struct" => blk: {
                const fs = self.ty.fields orelse &.{};
                const kids = try self.arena.alloc(Builder, fs.len);
                for (fs, kids) |f, *k| k.* = Builder.init(self.arena, f.ty);
                break :blk .{ .fields = kids };
            },
            else => .{ .list = .{ .ends = std.array_list.Managed(i32).init(self.arena), .child = Builder.init(self.arena, childType(self.ty)) } },
        };
        self.store.nested = nb;
        return nb;
    }

    /// A present nested row begun: its validity set, its children for the caller to
    /// fill (a list's entries closed by `endEntries`).
    pub fn openNested(self: *Builder) error{OutOfMemory}!*NestedBuilder {
        const nb = try self.nestedStore();
        try self.pushValid(true);
        return nb;
    }

    pub fn endEntries(nb: *NestedBuilder) error{OutOfMemory}!void {
        const l = &nb.list;
        try l.ends.append(@intCast(try checkSpan(l.child.rows)));
    }

    /// A nested row from `v`: a null (a struct's children each a null placeholder),
    /// a row of another nested column copied, or JSON text read as `nested.zig`
    /// conforms it.
    fn appendNested(self: *Builder, v: Value) AppendError!void {
        switch (v) {
            .null => {
                const nb = try self.nestedStore();
                try self.pushValid(false);
                switch (nb.*) {
                    .fields => |kids| for (kids) |*k| try k.append(.null),
                    .list => try endEntries(nb),
                }
            },
            .nested => |r| {
                const nb = try self.openNested();
                switch (nb.*) {
                    .fields => |kids| {
                        if (r.node.body != .fields or r.node.body.fields.len != kids.len) return error.CastFailed;
                        for (kids, r.node.body.fields) |*k, c| try k.append(c.getValue(r.row));
                    },
                    .list => |*l| {
                        if (r.node.body != .list) return error.CastFailed;
                        const src = r.node.body.list;
                        for (@as(usize, @intCast(src.offsets[r.row]))..@as(usize, @intCast(src.offsets[r.row + 1]))) |x| try l.child.append(src.child.getValue(x));
                        try endEntries(nb);
                    },
                }
            },
            .string => |t| try @import("nested.zig").appendJson(self, t),
            else => return error.CastFailed,
        }
    }

    /// `n` rows of `v`: the first converted as `append` does, the rest copied from
    /// it in bulk, a byte value into one block reserved for all of them.
    pub fn appendRepeated(self: *Builder, v: Value, n: usize) !void {
        if (n == 0) return;
        if (self.store == .nested) {
            for (0..n) |_| try self.append(v);
            return;
        }
        try self.append(v);
        const k = n - 1;
        if (k == 0) return;
        const last = self.rows - 1;
        const ok = (self.bits.items[last >> 3] >> @intCast(last & 7)) & 1 == 1;
        switch (self.store) {
            .bytes => |*l| {
                const hi = l.values.items.len;
                const lo: usize = if (l.ends.items.len > 1) @intCast(l.ends.items[l.ends.items.len - 2]) else 0;
                const more = std.math.mul(usize, hi - lo, k) catch return error.OutOfMemory;
                _ = try checkSpan(std.math.add(usize, hi, more) catch return error.OutOfMemory);
                try l.values.ensureUnusedCapacity(more);
                try l.ends.ensureUnusedCapacity(k);
                for (0..k) |_| {
                    l.values.appendSliceAssumeCapacity(l.values.items[lo..hi]);
                    l.ends.appendAssumeCapacity(@intCast(l.values.items.len));
                }
            },
            .nested => unreachable,
            inline else => |*l| try l.appendNTimes(l.items[l.items.len - 1], k),
        }
        if (ok) try self.pushValidRun(k) else try self.pushNullRun(k);
    }

    /// `else => 0` once swallowed decimals appended to a numeric column; a kind with
    /// no numeric reading (string, date) still becomes 0 rather than widening `append`'s error set.
    /// A float or decimal rounds as CAST does; one no i64 holds (NaN, infinite, past
    /// 2^63) is null.
    fn asI64(self: *Builder, v: Value) ?i64 {
        return switch (self.ty.kind) {
            .time => v.time,
            .timestamp => v.timestamp,
            else => switch (v) {
                .int => |x| x,
                .float => |x| floatToInt(x) catch null,
                .bool => |x| @intFromBool(x),
                .decimal => |d| floatToInt(@round(d.toF64())) catch null,
                else => 0,
            },
        };
    }

    /// An INT read as a scale-0 decimal, as an INT arm beside a DECIMAL one types.
    fn asDec(self: *Builder, v: Value) value.Decimal {
        return decimal_ops.asDecimal(v) orelse .{ .unscaled = 0, .scale = self.ty.scale };
    }

    /// The missing `.decimal` arm once made `ROUND(AVG(CAST(x AS DECIMAL(p,s))), n)`
    /// answer 0, since AVG materializes its argument as float; keep every numeric kind here.
    fn asF64(_: *Builder, v: Value) f64 {
        return switch (v) {
            .float => |x| x,
            .int => |x| @floatFromInt(x),
            .bool => |x| @floatFromInt(@intFromBool(x)),
            .decimal => |d| d.toF64(),
            else => 0,
        };
    }
    /// Takes either `.string` or `.bytes`: a text-protocol driver decodes a binary
    /// column into `.string`, and keying off the column's kind panicked on that.
    fn asBytes(self: *Builder, v: Value) []const u8 {
        _ = self;
        return switch (v) {
            .string => |s| s,
            .bytes => |s| s,
            else => "",
        };
    }

    /// Whether the rows of dictionary `src` can stay codes: the builder is codes-only
    /// and they extend the one dictionary it holds codes of.
    pub fn takesCodes(self: *const Builder, src: u64) bool {
        if (!self.codes_only) return false;
        if (self.dict_src) |prev| return prev == src and self.dict_vals != null;
        return self.rows == 0;
    }

    /// The codes-only rows so far written out as strings, and the builder an ordinary
    /// one from here on.
    pub fn spellSoFar(self: *Builder) error{OutOfMemory}!void {
        if (!self.codes_only) return;
        self.codes_only = false;
        const vals = self.dict_vals orelse return;
        std.debug.assert(self.dict_codes.items.len >= self.rows);
        const l = &self.store.bytes;
        l.values.clearRetainingCapacity();
        l.ends.clearRetainingCapacity();
        var w: usize = 0;
        for (self.dict_codes.items[0..self.rows], 0..) |k, r| {
            if ((self.bits.items[r >> 3] >> @intCast(r & 7)) & 1 != 0) {
                try l.values.appendSlice(vals[k]);
                w += vals[k].len;
            }
            try l.ends.append(@intCast(w));
        }
    }

    pub fn finish(self: *Builder) error{OutOfMemory}!Column {
        const n = self.rows;
        if (self.codes_only) if (self.dict_vals == null or self.dict_vals.?.len == 0 or self.dict_codes.items.len != n) try self.spellSoFar();
        const bm = Bitmap{ .bits = try self.bits.toOwnedSlice(), .len = n };
        const data: Column.Data = switch (self.store) {
            .bytes => |*l| blk: {
                const offsets = try self.arena.alloc(i32, n + 1);
                offsets[0] = 0;
                @memcpy(offsets[1..], l.ends.items);
                break :blk .{ .bytes = .{ .offsets = offsets, .values = try l.values.toOwnedSlice() } };
            },
            .dec => |*l| try packDecimals(self.arena, bm, try l.toOwnedSlice()),
            .d64 => |*l| .{ .d64 = .{ .narrow_cells = try l.toOwnedSlice(), .scale = self.nscale } },
            .nested => .{ .nested = try self.finishNested() },
            inline else => |*l, t| dataOf(t, try l.toOwnedSlice()),
        };
        var dict: ?*const Column.Dict = null;
        if (self.dict_vals) |vals| if (vals.len > 0 and self.dict_codes.items.len == n) {
            const d = try self.arena.create(Column.Dict);
            d.* = .{ .values = vals, .codes = self.dict_codes.items, .id = self.dict_src.? };
            dict = d;
        };
        return .{ .ty = self.ty, .len = n, .validity = bm, .data = data, .dict = dict, .codes_only = self.codes_only and n > 0 };
    }

    fn finishNested(self: *Builder) error{OutOfMemory}!*const Nested {
        const nb = try self.nestedStore();
        return newNested(self.arena, self.ty, switch (nb.*) {
            .fields => |kids| blk: {
                const cols = try self.arena.alloc(Column, kids.len);
                for (kids, cols) |*k, *c| c.* = try k.finish();
                break :blk .{ .fields = cols };
            },
            .list => |*l| blk: {
                const offsets = try self.arena.alloc(i32, self.rows + 1);
                offsets[0] = 0;
                @memcpy(offsets[1..], l.ends.items);
                break :blk .{ .list = .{ .offsets = offsets, .child = try l.child.finish() } };
            },
        });
    }

    /// Records the dictionary the rows just appended came from (`src`, its process-wide
    /// id; `codes` for present rows, a null taking 0). Rows appended otherwise leave the
    /// count short and `finish` attaches none.
    pub fn noteDict(self: *Builder, src: u64, vals: []const []const u8, codes: []const u32, defs: ?[]const u32, max_def: u32) !void {
        if (self.dict_src) |prev| if (prev != src) {
            self.dict_vals = null;
            return;
        };
        if (self.dict_src == null and self.rows != codes.len + (if (defs) |d| d.len - codes.len else 0)) return;
        self.dict_src = src;
        self.dict_vals = vals;
        if (defs) |d| {
            var j: usize = 0;
            for (d, try self.dict_codes.addManyAsSlice(self.arena, d.len)) |lvl, *o| {
                const present = lvl == max_def;
                o.* = if (present) codes[j] else 0;
                j += @intFromBool(present);
            }
        } else try self.dict_codes.appendSlice(self.arena, codes);
    }
};

pub fn intColumn(alloc: std.mem.Allocator, vals: []const ?i64) !Column {
    var validity = try Bitmap.initFull(alloc, vals.len);
    const store = try alloc.alloc(i64, vals.len);
    for (vals, 0..) |v, i| {
        if (v) |x| {
            store[i] = x;
        } else {
            store[i] = 0;
            validity.setValid(i, false);
        }
    }
    return .{
        .ty = types.Type.init(.int),
        .len = vals.len,
        .validity = validity,
        .data = .{ .i64 = store },
    };
}

test "concat joins typed chunks and carries nulls across offsets" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const v1 = [_]?i64{ 1, null, 3, 4, null };
    const v2 = [_]?i64{ 6, 7, null, null, 10, null };
    const c1 = try intColumn(a, &v1);
    const c2 = try intColumn(a, &v2);
    const out = try concat(a, &.{ c1, c2 }, 11);
    try std.testing.expectEqual(@as(usize, 11), out.len);
    const want = v1 ++ v2;
    for (want, 0..) |w, i| {
        if (w) |x| {
            try std.testing.expectEqual(x, out.getValue(i).int);
        } else {
            try std.testing.expect(out.getValue(i).isNull());
        }
    }
}

test "permute reorders values and validity" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = try intColumn(a, &.{ 10, null, 30 });
    const out = try permute(a, c, &.{ 2, 0, 1 });
    try std.testing.expectEqual(@as(i64, 30), out.getValue(0).int);
    try std.testing.expectEqual(@as(i64, 10), out.getValue(1).int);
    try std.testing.expect(out.getValue(2).isNull());
}

test "takeAcross draws each row from its own source, values, strings and validity" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Ref = struct { chunk: u32, row: u32 };
    const ints = [_]Column{ try intColumn(a, &.{ 10, null, 30 }), try intColumn(a, &.{ 1, 2 }) };
    const out = try takeAcross(a, &ints, @as([]const Ref, &.{ .{ .chunk = 1, .row = 1 }, .{ .chunk = 0, .row = 2 }, .{ .chunk = 0, .row = 1 }, .{ .chunk = 1, .row = 0 }, .{ .chunk = 0, .row = 0 } }));
    try std.testing.expectEqual(@as(usize, 5), out.len);
    try std.testing.expectEqual(@as(i64, 2), out.getValue(0).int);
    try std.testing.expectEqual(@as(i64, 30), out.getValue(1).int);
    try std.testing.expect(out.getValue(2).isNull());
    try std.testing.expectEqual(@as(i64, 1), out.getValue(3).int);
    try std.testing.expectEqual(@as(i64, 10), out.getValue(4).int);

    const full = [_]Column{ try intColumn(a, &.{ 7, 8 }), try intColumn(a, &.{9}) };
    const all = try takeAcross(a, &full, @as([]const Ref, &.{ .{ .chunk = 1, .row = 0 }, .{ .chunk = 0, .row = 1 } }));
    try std.testing.expect(all.validity.allSet(2));
    try std.testing.expectEqual(@as(i64, 9), all.getValue(0).int);
    try std.testing.expectEqual(@as(i64, 8), all.getValue(1).int);

    const ty = types.Type.init(.string).asNullable();
    var strs: [2]Column = undefined;
    for (&strs, [_][]const ?[]const u8{ &.{ "a", null, "ccc" }, &.{ "", "dd" } }) |*c, vals| {
        var bd = Builder.init(a, ty);
        for (vals) |v| try bd.append(if (v) |x| .{ .string = x } else .null);
        c.* = try bd.finish();
    }
    const got = try takeAcross(a, &strs, @as([]const Ref, &.{ .{ .chunk = 0, .row = 2 }, .{ .chunk = 1, .row = 1 }, .{ .chunk = 0, .row = 0 }, .{ .chunk = 1, .row = 0 }, .{ .chunk = 0, .row = 1 } }));
    const want = [_]?[]const u8{ "ccc", "dd", "a", "", null };
    for (want, 0..) |w, i| {
        if (w) |x| try std.testing.expectEqualStrings(x, got.getValue(i).string) else try std.testing.expect(got.getValue(i).isNull());
    }
}

test "gather selects flagged rows preserving validity; all-false keep yields empty" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const c = try intColumn(a, &.{ 1, null, 3, 4 });
    const out = try gather(a, c, &.{ true, true, false, true }, 3);
    try std.testing.expectEqual(@as(usize, 3), out.len);
    try std.testing.expectEqual(@as(i64, 1), out.getValue(0).int);
    try std.testing.expect(out.getValue(1).isNull());
    try std.testing.expectEqual(@as(i64, 4), out.getValue(2).int);

    const none = try gather(a, c, &.{ false, false, false, false }, 0);
    try std.testing.expectEqual(@as(usize, 0), none.len);
}

test "gather by 64-row words agrees with a row-by-row pick at every block boundary and density" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(42);
    const rnd = prng.random();
    const vals = [_][]const u8{ "", "MAIL", "TRUCK AND SHIP", "x" };
    for ([_]usize{ 1, 63, 64, 65, 129, 200, 300 }) |n| {
        var ib = Builder.init(a, types.Type.init(.int).asNullable());
        var sb = Builder.init(a, types.Type.init(.string).asNullable());
        var db = Builder.init(a, types.Type.init(.string));
        const codes = try a.alloc(u32, n);
        for (0..n) |i| {
            const nul = rnd.uintLessThan(u8, 7) == 0;
            try ib.append(if (nul) .null else .{ .int = @intCast(i * 3) });
            try sb.append(if (nul) .null else .{ .string = vals[i % vals.len] });
            codes[i] = rnd.uintLessThan(u32, vals.len);
            try db.append(.{ .string = vals[codes[i]] });
        }
        var dc = try db.finish();
        const d = Column.Dict{ .values = &vals, .codes = codes, .id = 3 };
        dc.dict = &d;
        const srcs = [_]Column{ try ib.finish(), try sb.finish(), dc };
        const keep = try a.alloc(bool, n);
        for (0..6) |pattern| {
            var kept: usize = 0;
            for (keep, 0..) |*k, i| {
                k.* = switch (pattern) {
                    0 => true,
                    1 => false,
                    2 => rnd.uintLessThan(u8, 50) == 0,
                    3 => rnd.uintLessThan(u8, 50) != 0,
                    4 => i < 3 or i >= 70,
                    else => rnd.boolean(),
                };
                kept += @intFromBool(k.*);
            }
            const outs = try a.alloc(Column, srcs.len);
            try gatherColumns(a, &srcs, outs, keep, kept);
            for (srcs, outs) |src, got| {
                try std.testing.expectEqual(kept, got.len);
                var w: usize = 0;
                for (keep, 0..) |k, i| if (k) {
                    const want = src.getValue(i);
                    const have = got.getValue(w);
                    try std.testing.expectEqual(want.isNull(), have.isNull());
                    if (!want.isNull()) switch (want) {
                        .int => |x| try std.testing.expectEqual(x, have.int),
                        .string => |s| try std.testing.expectEqualStrings(s, have.string),
                        else => unreachable,
                    };
                    if (got.dict) |gd| try std.testing.expectEqual(codes[i], gd.codes[w]);
                    w += 1;
                };
            }
            try std.testing.expect(outs[2].dict != null);
        }
    }
}

test "builder finish with zero appended rows yields an empty column" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var b = Builder.init(arena.allocator(), types.Type.init(.int));
    const c = try b.finish();
    try std.testing.expectEqual(@as(usize, 0), c.len);
    try std.testing.expectEqual(@as(usize, 0), c.data.i64.len);
}

test "bitmap set/get across byte boundaries" {
    const alloc = std.testing.allocator;
    var bm = try Bitmap.initFull(alloc, 20);
    defer alloc.free(bm.bits);

    bm.setValid(0, false);
    bm.setValid(9, false);
    bm.setValid(19, false);
    try std.testing.expect(!bm.get(0));
    try std.testing.expect(bm.get(1));
    try std.testing.expect(!bm.get(9));
    try std.testing.expect(bm.get(10));
    try std.testing.expect(!bm.get(19));
}

test "bitmap allSet: word-wise scan agrees with a bit-by-bit one at every length" {
    const alloc = std.testing.allocator;
    const n = 200;
    var bm = try Bitmap.initFull(alloc, n);
    defer alloc.free(bm.bits);

    for (0..n + 1) |k| try std.testing.expect(bm.allSet(k));

    for ([_]usize{ 0, 1, 7, 8, 63, 64, 65, 127, 128, 191, 192, 199 }) |i| {
        bm.setValid(i, false);
        for (0..n + 1) |k| {
            const expect = k <= i;
            try std.testing.expectEqual(expect, bm.allSet(k));
        }
        bm.setValid(i, true);
    }
}

test "builder validity: nulls, bulk runs and partial bytes interleave correctly" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var b = Builder.init(a, types.Type.init(.int).asNullable());
    try b.append(.{ .int = 1 });
    try b.append(.null);
    try b.append(.{ .int = 3 });
    try b.appendBulk(i64, &.{ 4, 5, 6, 7, 8, 9, 10, 11, 12 });
    try b.append(.null);
    try b.append(.{ .int = 14 });

    const c = try b.finish();
    try std.testing.expectEqual(@as(usize, 14), c.len);
    for (0..14) |i| {
        const is_null = i == 1 or i == 12;
        try std.testing.expectEqual(is_null, c.getValue(i).isNull());
        if (!is_null) try std.testing.expectEqual(@as(i64, @intCast(i + 1)), c.getValue(i).int);
    }
    try std.testing.expect(!c.validity.allSet(14));
    try std.testing.expect(c.validity.allSet(1));

    var b2 = Builder.init(a, types.Type.init(.int));
    try b2.appendBulk(i64, &.{ 1, 2, 3 });
    try b2.append(.{ .int = 4 });
    try b2.appendBulk(i64, &.{ 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 });
    const c2 = try b2.finish();
    try std.testing.expectEqual(@as(usize, 17), c2.len);
    for (0..18) |k| try std.testing.expect(c2.validity.allSet(k));
    try std.testing.expectEqual(@as(usize, 3), c2.validity.bits.len);
}

test "a small dictionary view survives gather, permute and copy, each row's code naming its own value" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const vals = [_][]const u8{ "MAIL", "SHIP", "AIR" };
    const codes = [_]u32{ 2, 0, 1, 1, 0, 2 };
    var b = Builder.init(a, types.Type.init(.string));
    for (codes) |cd| try b.append(.{ .string = vals[cd] });
    var c = try b.finish();
    const d = Column.Dict{ .values = &vals, .codes = &codes, .id = 7 };
    c.dict = &d;
    const keep = [_]bool{ true, false, true, true, false, true };
    const idx = [_]usize{ 5, 0, 3 };
    for ([_]Column{ try gather(a, c, &keep, 4), try permute(a, c, &idx), try copy(a, c) }) |got| {
        const gd = got.dict orelse return error.TestExpectedDict;
        try std.testing.expectEqual(@as(u64, 7), gd.id);
        for (0..got.len) |r| try std.testing.expectEqualStrings(got.data.bytes.at(r), gd.values[gd.codes[r]]);
    }
    var big_vals: [dict_carry_max + 1][]const u8 = undefined;
    for (&big_vals) |*v| v.* = "x";
    const big = Column.Dict{ .values = &big_vals, .codes = &codes, .id = 8 };
    c.dict = &big;
    try std.testing.expect((try copy(a, c)).dict == null);
}

test "a slice views its rows: nulls, strings past a nonzero first offset, and dictionary codes, through gather, permute, copy and concat" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const vals = [_][]const u8{ "MAIL", "SHIP", "AIR" };
    var codes: [40]u32 = undefined;
    var b = Builder.init(a, types.Type.init(.string).asNullable());
    for (&codes, 0..) |*cd, i| {
        cd.* = @intCast(i % 3);
        if (i % 7 == 3) {
            cd.* = 0;
            try b.append(.null);
        } else try b.append(.{ .string = vals[cd.*] });
    }
    var c = try b.finish();
    const d = Column.Dict{ .values = &vals, .codes = &codes, .id = 9 };
    c.dict = &d;
    const s = try slice(a, c, 16, 20);
    try std.testing.expect(s.data.bytes.offsets[0] != 0);
    for (0..s.len) |r| {
        try std.testing.expectEqual(c.validity.get(16 + r), s.validity.get(r));
        try std.testing.expectEqualStrings(c.data.bytes.at(16 + r), s.data.bytes.at(r));
        try std.testing.expectEqual(codes[16 + r], s.dict.?.codes[r]);
    }
    var keep: [20]bool = undefined;
    for (&keep, 0..) |*k, i| k.* = i % 2 == 0;
    var idx: [20]usize = undefined;
    for (&idx, 0..) |*x, i| x.* = 19 - i;
    const head = try slice(a, c, 0, 16);
    const parts = [_]Column{ head, s };
    const cat = try concat(a, &parts, 36);
    for ([_]Column{ try gather(a, s, &keep, 10), try permute(a, s, &idx), try copy(a, s), cat }, [_][]const usize{ &.{ 0, 2, 4, 6, 8, 10, 12, 14, 16, 18 }, &.{ 19, 18, 17, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0 }, &.{}, &.{} }) |got, rows| {
        for (0..got.len) |r| {
            const src: usize = if (got.len == 36) r else 16 + (if (rows.len > 0) rows[r] else r);
            try std.testing.expectEqual(c.validity.get(src), got.validity.get(r));
            try std.testing.expectEqualStrings(c.data.bytes.at(src), got.data.bytes.at(r));
        }
    }
}

test "a slice of fixed-width rows views the same values, from an aligned start or any other" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var b = Builder.init(a, types.Type.init(.int).asNullable());
    for (0..30) |i| try b.append(if (i % 5 == 2) .null else .{ .int = @intCast(i) });
    const c = try b.finish();
    for ([_]usize{ 8, 3, 29 }) |at| {
        const s = try slice(a, c, at, 30 - at);
        try std.testing.expectEqual(30 - at, s.data.i64.len);
        for (0..s.len) |r| {
            try std.testing.expectEqual(c.validity.get(at + r), s.validity.get(r));
            if (s.validity.get(r)) try std.testing.expectEqual(@as(i64, @intCast(at + r)), s.data.i64[r]);
        }
        try std.testing.expect(s.len < 3 or !s.validity.allSet(s.len));
    }
    try std.testing.expect((try slice(a, c, 24, 2)).validity.allSet(2));
    try std.testing.expect((try slice(a, c, 23, 2)).validity.allSet(2));
}

test "permute of a few rows of a long column checks only those rows' validity" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var b = Builder.init(a, types.Type.init(.int).asNullable());
    for (0..1000) |i| try b.append(if (i % 100 == 37) .null else .{ .int = @intCast(i) });
    const c = try b.finish();
    const out = try permute(a, c, &.{ 5, 437, 999, 36 });
    try std.testing.expect(out.validity.get(0) and !out.validity.get(1) and out.validity.get(2) and out.validity.get(3));
    try std.testing.expectEqual(@as(i64, 999), out.data.i64[2]);
    try std.testing.expect((try permute(a, c, &.{ 1, 38, 500 })).validity.allSet(3));
}

test "a string column's value bytes stop at the i32 offsets' reach" {
    try std.testing.expectEqual(max_span, try checkSpan(max_span));
    try std.testing.expectError(error.OutOfMemory, checkSpan(max_span + 1));
}

test "an int builder rounds a float or decimal as CAST does, and one no i64 holds is null" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var b = Builder.init(ar.allocator(), types.Type.init(.int));
    for ([_]Value{ .{ .float = 2.5 }, .{ .float = std.math.nan(f64) }, .{ .float = 1e19 }, .{ .decimal = .{ .unscaled = 127, .scale = 1 } }, .{ .int = 7 } }) |v| try b.append(v);
    const c = try b.finish();
    try std.testing.expectEqual(@as(i64, 2), c.data.i64[0]);
    try std.testing.expect(!c.validity.get(1) and !c.validity.get(2));
    try std.testing.expectEqual(@as(i64, 13), c.data.i64[3]);
    try std.testing.expectEqual(@as(i64, 7), c.data.i64[4]);
}

test "appendRepeated matches appending the value row by row, nulls and text included" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cases = [_]struct { ty: types.Type, v: Value }{
        .{ .ty = types.Type.init(.int).asNullable(), .v = .{ .int = 42 } },
        .{ .ty = types.Type.init(.int).asNullable(), .v = .null },
        .{ .ty = types.Type.init(.string).asNullable(), .v = .{ .string = "partition=7" } },
        .{ .ty = types.Type.init(.string).asNullable(), .v = .null },
        .{ .ty = types.Type.init(.date).asNullable(), .v = .{ .date = 19_000 } },
    };
    for (cases) |c| {
        for ([_]usize{ 0, 1, 3, 8, 13, 70 }) |n| {
            var got = Builder.init(a, c.ty);
            var want = Builder.init(a, c.ty);
            try got.append(.null);
            try want.append(.null);
            try got.appendRepeated(c.v, n);
            for (0..n) |_| try want.append(c.v);
            try got.append(c.v);
            try want.append(c.v);
            try got.append(.null);
            try want.append(.null);
            const g = try got.finish();
            const w = try want.finish();
            try std.testing.expectEqual(w.len, g.len);
            for (0..w.len) |i| try std.testing.expect(eqlValue(w.getValue(i), g.getValue(i)));
        }
    }
}

fn eqlValue(x: Value, y: Value) bool {
    if (x.isNull() or y.isNull()) return x.isNull() and y.isNull();
    return switch (x) {
        .string => |s| std.mem.eql(u8, s, y.string),
        .int => |i| i == y.int,
        .date => |d| d == y.date,
        else => false,
    };
}

/// Whether `text` names `DecStore`'s slice: the field not followed by more of an
/// identifier, so a longer name sharing its start does not count.
fn namesDecimalSlice(text: []const u8) bool {
    for ([_][]const u8{ "wide_" ++ "cells", "narrow_" ++ "cells" }) |needle| {
        var from: usize = 0;
        while (std.mem.indexOfPos(u8, text, from, needle)) |at| {
            const end = at + needle.len;
            if (end == text.len or !(std.ascii.isAlphanumeric(text[end]) or text[end] == '_')) return true;
            from = end;
        }
    }
    return false;
}

test "a decimal column of one scale that i64 holds is stored narrow, any other wide, and reads alike" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const D = value.Decimal;
    const ty = types.Type.decimal(12, 2).asNullable();

    var nb = Builder.init(a, ty);
    for ([_]Value{ .{ .decimal = D{ .unscaled = 150, .scale = 2 } }, .null, .{ .decimal = D{ .unscaled = -7, .scale = 2 } } }) |v| try nb.append(v);
    const narrow = try nb.finish();
    try std.testing.expect(narrow.data == .d64);
    try std.testing.expectEqual(D{ .unscaled = 150, .scale = 2 }, narrow.getValue(0).decimal);
    try std.testing.expect(narrow.getValue(1) == .null);
    try std.testing.expectEqual(D{ .unscaled = -7, .scale = 2 }, narrow.getValue(2).decimal);

    var mb = Builder.init(a, ty);
    for ([_]D{ .{ .unscaled = 15, .scale = 1 }, .{ .unscaled = 150, .scale = 2 } }) |d| try mb.appendDecimal(d);
    const mixed = try mb.finish();
    try std.testing.expect(mixed.data == .dec);
    try std.testing.expectEqual(D{ .unscaled = 15, .scale = 1 }, mixed.getValue(0).decimal);

    var wb = Builder.init(a, ty);
    try wb.appendDecimal(.{ .unscaled = @as(i128, std.math.maxInt(i64)) + 1, .scale = 2 });
    try std.testing.expect((try wb.finish()).data == .dec);

    const joined = try concat(a, &.{ narrow, mixed }, 5);
    try std.testing.expect(joined.data == .dec);
    for ([_]usize{ 0, 2, 3, 4 }, [_]D{ .{ .unscaled = 150, .scale = 2 }, .{ .unscaled = -7, .scale = 2 }, .{ .unscaled = 15, .scale = 1 }, .{ .unscaled = 150, .scale = 2 } }) |r, want|
        try std.testing.expectEqual(want, joined.getValue(r).decimal);
    try std.testing.expect(joined.getValue(1) == .null);

    const kept = try copy(a, try slice(a, narrow, 0, 3));
    try std.testing.expect(kept.data == .d64);
    try std.testing.expectEqual(D{ .unscaled = -7, .scale = 2 }, kept.getValue(2).decimal);
}

test "only column.zig names DecStore's slice; the rest go through decimals() and fixedOf()" {
    const gpa = std.testing.allocator;
    var src = try std.fs.cwd().openDir("src", .{ .iterate = true });
    defer src.close();
    var walker = try src.walk(gpa);
    defer walker.deinit();
    var offenders = std.array_list.Managed(u8).init(gpa);
    defer offenders.deinit();
    var seen: usize = 0;
    while (try walker.next()) |e| {
        if (e.kind != .file or !std.mem.endsWith(u8, e.path, ".zig")) continue;
        seen += 1;
        if (std.mem.eql(u8, e.path, "exec/column.zig")) continue;
        const text = try src.readFileAlloc(gpa, e.path, 64 << 20);
        defer gpa.free(text);
        if (namesDecimalSlice(text)) try offenders.writer().print(" src/{s}", .{e.path});
    }
    try std.testing.expect(seen > 100);
    if (offenders.items.len > 0) {
        std.debug.print("DecStore's slice named outside column.zig:{s}\n", .{offenders.items});
        return error.TestUnexpectedResult;
    }
    try std.testing.expect(namesDecimalSlice("c.data.dec." ++ "wide_" ++ "cells[i]"));
    try std.testing.expect(namesDecimalSlice("c.data.d64." ++ "narrow_" ++ "cells"));
    try std.testing.expect(!namesDecimalSlice("wide_" ++ "cellsx"));
}

test "floatToInt through textconv gives what its own half-even body gave" {
    const old = struct {
        fn f(x: f64) error{CastFailed}!i64 {
            if (!(x >= -9223372036854775808.0 and x < 9223372036854775808.0)) return error.CastFailed;
            const fl = @floor(x);
            const d = x - fl;
            const r = if (d < 0.5) fl else if (d > 0.5) fl + 1 else if (@mod(fl, 2) == 0) fl else fl + 1;
            return @intFromFloat(r);
        }
    }.f;
    const edges = [_]f64{
        0,                                  -0.0,                                0.5,                                                  1.5,                 2.5,               -0.5,               -1.5,                   -2.5,
        0.49999999999999994,                -0.49999999999999994,                4503599627370495.5,                                   -4503599627370495.5, 1e19,              -1e19,              -0x1p63,                0x1p63,
        std.math.nextAfter(f64, 0x1p63, 0), std.math.nextAfter(f64, -0x1p63, 0), std.math.nextAfter(f64, -0x1p63, -std.math.inf(f64)), std.math.nan(f64),   std.math.inf(f64), -std.math.inf(f64), std.math.floatMax(f64), std.math.floatTrueMin(f64),
    };
    for (edges) |x| try std.testing.expectEqual(old(x) catch null, floatToInt(x) catch null);
    var rng = std.Random.DefaultPrng.init(0x5eed);
    for (0..100_000) |_| {
        const bits = rng.random().int(u64);
        const x: f64 = @bitCast(bits);
        try std.testing.expectEqual(old(x) catch null, floatToInt(x) catch null);
        const y = @as(f64, @floatFromInt(rng.random().int(i32))) / 4;
        try std.testing.expectEqual(old(y) catch null, floatToInt(y) catch null);
    }
}

test "a codes-only column keeps its codes through slice, select and copy, and spells out the strings it stands for" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const entries = [_][]const u8{ "red", "", "blue" };
    const flat = "redblue";
    const offs = [_]i32{ 0, 3, 3, 7 };
    const codes = [_]u32{ 2, 0, 1, 2, 0, 0, 2, 1, 0, 2, 1, 1, 0, 2, 2, 0 };
    const defs = [_]u32{ 1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1 };
    const present = [_]u32{ 2, 0, 2, 0, 0, 2, 1, 0, 2, 1, 1, 0, 2, 2, 0, 1 };
    var b = Builder.init(a, types.Type.init(.string).asNullable());
    b.codes_only = true;
    try std.testing.expect(b.takesCodes(7));
    try b.appendDictBytes(flat, &offs, &present, &defs, 1);
    try b.noteDict(7, &entries, &present, &defs, 1);
    const c = try b.finish();
    try std.testing.expect(c.codes_only);
    try std.testing.expectEqual(@as(usize, defs.len), c.len);
    try std.testing.expectEqual(Value.null, c.getValue(2));
    try std.testing.expectEqualStrings("blue", c.getValue(3).string);

    const sp = try spell(a, c);
    try std.testing.expect(!sp.codes_only);
    for (0..c.len) |r| {
        if (!c.validity.get(r)) continue;
        try std.testing.expectEqualStrings(c.getValue(r).string, sp.data.bytes.at(r));
    }
    const sl = try slice(a, c, 8, 8);
    try std.testing.expect(sl.codes_only);
    try std.testing.expectEqualStrings(c.getValue(9).string, sl.getValue(1).string);
    var keep: [defs.len]bool = undefined;
    for (&keep, 0..) |*k, r| k.* = r % 3 != 0;
    const g = try gather(a, c, &keep, 11);
    try std.testing.expect(g.codes_only);
    try std.testing.expectEqualStrings(c.getValue(1).string, g.getValue(0).string);
    const cp = try copy(a, c);
    try std.testing.expect(cp.codes_only);
    try std.testing.expectEqualStrings(c.getValue(16).string, cp.getValue(16).string);
    const pm = try permute(a, c, &.{ 3, 0 });
    try std.testing.expect(!pm.codes_only);
    try std.testing.expectEqualStrings("blue", pm.data.bytes.at(0));
    _ = codes;
}

test "a codes-only builder writes its rows out when a value arrives otherwise, then goes on as an ordinary one" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const entries = [_][]const u8{ "aa", "b" };
    const flat = "aab";
    const offs = [_]i32{ 0, 2, 3 };
    const codes = [_]u32{ 1, 0, 0, 1 };
    var b = try Builder.initCapacity(a, types.Type.init(.string), 8);
    b.codes_only = true;
    try b.appendDictBytes(flat, &offs, &codes, null, 0);
    try b.noteDict(3, &entries, &codes, null, 0);
    try b.spellSoFar();
    try b.appendStr("plain");
    const c = try b.finish();
    try std.testing.expect(!c.codes_only);
    const want = [_][]const u8{ "b", "aa", "aa", "b", "plain" };
    for (want, 0..) |s, r| try std.testing.expectEqualStrings(s, c.data.bytes.at(r));
}

const nested_json = @import("nested.zig");

fn nestedOf(a: std.mem.Allocator, ty: types.Type, rows: []const ?[]const u8) !Column {
    var b = Builder.init(a, ty);
    for (rows) |r| try b.append(if (r) |t| .{ .string = t } else .null);
    return b.finish();
}

fn expectNested(a: std.mem.Allocator, c: Column, want: []const ?[]const u8) !void {
    try std.testing.expectEqual(want.len, c.len);
    for (want, 0..) |w, r| {
        const v = c.getValue(r);
        if (w) |x| try std.testing.expectEqualStrings(x, try nested_json.jsonText(a, v.nested)) else try std.testing.expect(v == .null);
    }
}

test "nested columns gather, permute, take across chunks, concatenate, slice and copy into their children" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const str = types.Type.init(.string).asNullable();
    const tags = types.Type{ .kind = .array, .nullable = true, .elem = &str };
    const item = types.Type{ .kind = .@"struct", .nullable = true, .fields = &.{ .{ .name = "a", .ty = types.Type.init(.int).asNullable() }, .{ .name = "b", .ty = tags } } };
    const ty = types.Type{ .kind = .array, .nullable = true, .elem = &item };
    var rows: [20]?[]const u8 = undefined;
    for (&rows, 0..) |*r, i| r.* = switch (i % 4) {
        0 => try std.fmt.allocPrint(a, "[{{\"a\":{d},\"b\":[\"x{d}\",null]}},null]", .{ i, i }),
        1 => "[]",
        2 => null,
        else => try std.fmt.allocPrint(a, "[{{\"a\":null,\"b\":null}},{{\"a\":{d},\"b\":[]}}]", .{i}),
    };
    const c = try nestedOf(a, ty, &rows);
    try expectNested(a, c, &rows);

    var keep: [20]bool = undefined;
    for (&keep, 0..) |*k, i| k.* = i % 3 != 1;
    const g = try gather(a, c, &keep, 13);
    var gw: [13]?[]const u8 = undefined;
    var w: usize = 0;
    for (rows, keep) |r, k| if (k) {
        gw[w] = r;
        w += 1;
    };
    try expectNested(a, g, &gw);

    const idx = [_]usize{ 19, 0, 0, 6, 2 };
    try expectNested(a, try permute(a, c, &idx), &.{ rows[19], rows[0], rows[0], rows[6], rows[2] });

    const s = try slice(a, c, 8, 12);
    try expectNested(a, s, rows[8..]);
    try expectNested(a, try copy(a, s), rows[8..]);
    const both = [_]Column{ s, c };
    const cat = try concat(a, &both, 32);
    try expectNested(a, try slice(a, cat, 0, 12), rows[8..]);
    try expectNested(a, try slice(a, cat, 16, 16), rows[4..]);

    const Ref = struct { chunk: usize, row: usize };
    const refs = [_]Ref{ .{ .chunk = 1, .row = 3 }, .{ .chunk = 0, .row = 0 }, .{ .chunk = 1, .row = 2 } };
    try expectNested(a, try takeAcross(a, &both, &refs), &.{ rows[3], rows[8], rows[2] });

    var b = Builder.init(a, ty);
    try b.append(c.getValue(3));
    try b.append(.null);
    try expectNested(a, try b.finish(), &.{ rows[3], null });
}

test "a nested builder reads JSON by the type, a map keyed by its key type, and refuses what does not fit" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const m = types.Type{ .kind = .map, .nullable = true, .fields = &.{ .{ .name = "key", .ty = types.Type.init(.int) }, .{ .name = "value", .ty = types.Type.init(.bool).asNullable() } } };
    const c = try nestedOf(a, m, &.{ "{\"10\":true,\"02\":null}", "{}", null });
    try expectNested(a, c, &.{ "{\"10\":true,\"2\":null}", "{}", null });
    const kv = c.data.nested.body.list.child;
    try std.testing.expectEqual(@as(i64, 2), kv.data.nested.body.fields[0].getValue(1).int);
    var b = Builder.init(a, m);
    try std.testing.expectError(error.CastFailed, b.append(.{ .string = "{\"x\":true}" }));
    try std.testing.expectError(error.CastFailed, b.append(.{ .string = "[1]" }));
    try std.testing.expectError(error.CastFailed, b.append(.{ .int = 1 }));
}
