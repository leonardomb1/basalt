//! A join's text key as whole numbers: a string is the first build row that holds it, so
//! the join indexes and looks up numbers whatever its keys are. The strings of the build
//! are found by their hashes in tables of 8-byte slots over the build column itself, one
//! table a part of the hashes and each filled by one thread, its rows in build order, so a
//! string's number depends on no timing. A probe batch is looked up in short loops, each
//! asking the caches for what the next one reads: the slots, the build's offsets, its
//! bytes. A dictionary's entries are looked up once each.

const column = @import("../column.zig");
const keytable = @import("../keytable.zig");
const pagecache = @import("../pagecache.zig");
const par = @import("../par.zig");
const std = @import("std");

const Bytes = column.Bytes;
const Column = column.Column;

pub const TextKeys = struct {
    text: Bytes,
    parts: []const []const Slot,

    /// Of the build's strings none is this one.
    pub const none: i64 = -1;

    /// 1 + a build row, 0 for an empty slot, beside some of its string's hash.
    const Slot = extern struct { tag: u32 = 0, row: u32 = 0 };

    /// The rows from which the build is worth several threads; a test's are fewer.
    const parallel_min = if (@import("builtin").is_test) 1 << 9 else 1 << 15;
    const max_parts = 64;

    pub const Made = struct { keys: TextKeys, ids: []i64 };

    /// The index of `col`'s `n` strings, and each row's own number (any for a null).
    pub fn init(a: std.mem.Allocator, col: Column, n: usize, threads: usize) !Made {
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        var tsa = std.heap.ThreadSafeAllocator{ .child_allocator = a };
        const lanes = if (n >= parallel_min) @min(threads, max_parts) else 1;
        var f = Fill{
            .a = tsa.allocator(),
            .col = col,
            .hashes = try scratch.allocator().alloc(u64, n),
            .ids = try a.alloc(i64, n),
            .parts = try a.alloc([]const Slot, std.math.ceilPowerOfTwoAssert(usize, @max(lanes, 1))),
            .nc = par.chunks(n, 1 << 14),
        };
        @memset(f.parts, &.{});
        try par.each(lanes, f.nc, &f, Fill.hash);
        try par.each(lanes, f.parts.len, &f, Fill.part);
        if (f.failed.load(.acquire)) return error.OutOfMemory;
        return .{ .keys = .{ .text = col.data.bytes, .parts = f.parts }, .ids = f.ids };
    }

    /// `col` as codes into its distinct strings, which stay where they are, in `a`; null
    /// when they are more than `most` or hardly fewer than its rows.
    pub fn coded(a: std.mem.Allocator, col: Column, threads: usize, most: usize) !?Column {
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        const plain = try column.spell(a, col);
        const made = try init(scratch.allocator(), plain, col.len, threads);
        const codes = try a.alloc(u32, col.len);
        var values = std.ArrayListUnmanaged([]const u8).empty;
        for (codes, made.ids, 0..) |*c, first, r| {
            if (!col.validity.get(r)) {
                c.* = 0;
            } else if (first == r) {
                if (values.items.len == most) return null;
                c.* = @intCast(values.items.len);
                try values.append(a, plain.data.bytes.at(r));
            } else c.* = codes[@intCast(first)];
        }
        if (values.items.len == 0 or (col.len > most / 16 and values.items.len * 2 > col.len)) return null;
        const d = try a.create(Column.Dict);
        d.* = .{ .values = values.items, .codes = codes, .id = column.newDictId() };
        const offsets = try a.alloc(i32, col.len + 1);
        @memset(offsets, 0);
        return .{ .ty = col.ty, .len = col.len, .validity = col.validity, .data = .{ .bytes = .{ .offsets = offsets, .values = &.{} } }, .dict = d, .codes_only = true, .keep_codes = true };
    }

    const Fill = struct {
        a: std.mem.Allocator,
        col: Column,
        hashes: []u64,
        ids: []i64,
        parts: [][]const Slot,
        nc: usize,
        failed: std.atomic.Value(bool) = .init(false),

        fn hash(f: *Fill, c: usize) void {
            const r0, const r1 = par.bounds(f.hashes.len, f.nc, c);
            for (f.hashes[r0..r1], r0..) |*h, r| h.* = keytable.strHash(f.col.data.bytes.at(r));
        }

        fn part(f: *Fill, p: usize) void {
            f.fill(p) catch f.failed.store(true, .release);
        }

        /// Part `p`'s rows entered a few at a time, the slots of each few asked for first;
        /// the table starts small and doubles as it fills, as a string may have many rows.
        fn fill(f: *Fill, p: usize) !void {
            const gpa = pagecache.process;
            var slots = try gpa.alloc(Slot, 1 << 10);
            defer gpa.free(slots);
            @memset(slots, .{});
            const whole = f.col.validity.allSet(f.hashes.len);
            var count: usize = 0;
            var few: [32]u32 = undefined;
            var k: usize = 0;
            for (f.hashes, 0..) |h, r| {
                if (partOf(f.parts.len, h) == p and (whole or f.col.validity.get(r))) {
                    few[k] = @intCast(r);
                    k += 1;
                    @prefetch(&slots[@intCast(h & (slots.len - 1))], .{ .rw = .write, .locality = 3 });
                }
                if (k < few.len and r + 1 < f.hashes.len) continue;
                for (few[0..k]) |row| count += @intFromBool(f.enter(slots, row));
                k = 0;
                if ((count + few.len) * 10 < slots.len * 7) continue;
                const more = try gpa.alloc(Slot, slots.len * 2);
                @memset(more, .{});
                for (slots) |s| if (s.row != 0) {
                    var i: usize = @intCast(f.hashes[s.row - 1] & (more.len - 1));
                    while (more[i].row != 0) i = (i + 1) & (more.len - 1);
                    more[i] = s;
                };
                gpa.free(slots);
                slots = more;
            }
            f.parts[p] = try f.a.dupe(Slot, slots);
        }

        /// Row `r`'s number, its string put in `slots` when it is the first; whether it was.
        inline fn enter(f: *Fill, slots: []Slot, r: u32) bool {
            const h = f.hashes[r];
            const s = f.col.data.bytes.at(r);
            var i: usize = @intCast(h & (slots.len - 1));
            while (true) : (i = (i + 1) & (slots.len - 1)) {
                const sl = slots[i];
                if (sl.row == 0) {
                    slots[i] = .{ .tag = tagOf(h), .row = r + 1 };
                    f.ids[r] = r;
                    return true;
                }
                if (sl.tag == tagOf(h) and std.mem.eql(u8, f.col.data.bytes.at(sl.row - 1), s)) {
                    f.ids[r] = sl.row - 1;
                    return false;
                }
            }
        }
    };

    /// What a prober remembers of the dictionary it last met: each entry's number once it
    /// was asked for.
    pub const Memo = struct { id: u64 = 0, ents: []i64 = &.{} };
    const unasked: i64 = -2;

    /// The number of each of `col`'s `n` strings, `none` for one the build has not (any
    /// for a null row), into `a`; `memo` keeps what it learns in `keep`.
    pub fn find(self: *const TextKeys, a: std.mem.Allocator, keep: std.mem.Allocator, memo: *Memo, col: Column, n: usize) ![]i64 {
        const out = try a.alloc(i64, n);
        if (col.data != .bytes) {
            @memset(out, none);
            return out;
        }
        if (col.dict) |d| {
            const known = d.id != 0 and memo.id == d.id;
            if (!known) {
                if (memo.ents.len < d.values.len) memo.ents = try keep.alloc(i64, @max(d.values.len, memo.ents.len * 2));
                @memset(memo.ents[0..d.values.len], unasked);
                memo.id = d.id;
            }
            const whole = col.validity.allSet(n);
            for (out, d.codes[0..n], 0..) |*o, c, r| {
                if (!whole and !col.validity.get(r)) {
                    o.* = none;
                    continue;
                }
                if (memo.ents[c] == unasked) memo.ents[c] = self.one(d.values[c]);
                o.* = memo.ents[c];
            }
            return out;
        }
        var at: usize = 0;
        while (at < n) : (at += block) self.findBlock(col.data.bytes, at, out[at..@min(n, at + block)]);
        return out;
    }

    /// The rows looked up at a time.
    const block = 256;

    fn findBlock(self: *const TextKeys, text: Bytes, from: usize, out: []i64) void {
        var hashes: [block]u64 = undefined;
        var rows: [block]u32 = undefined;
        for (hashes[0..out.len], from..) |*h, r| {
            h.* = keytable.strHash(text.at(r));
            const slots = self.parts[partOf(self.parts.len, h.*)];
            @prefetch(&slots[@intCast(h.* & (slots.len - 1))], .{ .rw = .read, .locality = 3 });
        }
        for (hashes[0..out.len], rows[0..out.len]) |h, *row| {
            const slots = self.parts[partOf(self.parts.len, h)];
            var i: usize = @intCast(h & (slots.len - 1));
            while (slots[i].row != 0 and slots[i].tag != tagOf(h)) i = (i + 1) & (slots.len - 1);
            row.* = slots[i].row;
            if (row.* != 0) @prefetch(&self.text.offsets[row.* - 1], .{ .rw = .read, .locality = 3 });
        }
        for (rows[0..out.len]) |row| if (row != 0) {
            @prefetch(self.text.values.ptr + @as(usize, @intCast(self.text.offsets[row - 1])), .{ .rw = .read, .locality = 3 });
        };
        for (out, hashes[0..out.len], rows[0..out.len], from..) |*o, h, row, r| {
            if (row == 0) {
                o.* = none;
            } else if (std.mem.eql(u8, self.text.at(row - 1), text.at(r))) {
                o.* = row - 1;
            } else o.* = self.oneHashed(text.at(r), h);
        }
    }

    fn one(self: *const TextKeys, s: []const u8) i64 {
        return self.oneHashed(s, keytable.strHash(s));
    }

    noinline fn oneHashed(self: *const TextKeys, s: []const u8, h: u64) i64 {
        const slots = self.parts[partOf(self.parts.len, h)];
        var i: usize = @intCast(h & (slots.len - 1));
        while (slots[i].row != 0) : (i = (i + 1) & (slots.len - 1)) {
            if (slots[i].tag == tagOf(h) and std.mem.eql(u8, self.text.at(slots[i].row - 1), s)) return slots[i].row - 1;
        }
        return none;
    }

    /// A hash's part by its top bits, its slot by its low ones, and in the slot the bits
    /// between.
    inline fn partOf(parts: usize, h: u64) usize {
        return if (parts == 1) 0 else @intCast(h >> @intCast(@as(u8, 64) - @ctz(parts)));
    }

    inline fn tagOf(h: u64) u32 {
        return @truncate(h >> 24);
    }
};

test "text keys: every string finds the first row that holds it, on one thread or several, plain or by a dictionary" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const types = @import("../../lang/types.zig");
    var rng = std.Random.DefaultPrng.init(21);
    const r = rng.random();
    const ty = types.Type.init(.string).asNullable();
    for (0..24) |round| {
        const n: usize = if (round % 4 == 0) 4000 else r.uintLessThan(usize, 60);
        const spread = 1 + r.uintLessThan(usize, 2 * n + 2);
        var build = column.Builder.init(a, ty);
        var asked = column.Builder.init(a, ty);
        var first = std.StringHashMap(i64).init(a);
        for (0..n) |i| {
            const s = try std.fmt.allocPrint(a, "{s}{d}", .{ "a long shared beginning "[0 .. r.uintLessThan(usize, 2) * 24], r.uintLessThan(usize, spread) });
            const nul = r.uintLessThan(u8, 12) == 0;
            try build.append(if (nul) .null else .{ .string = s });
            if (!nul) _ = try first.getOrPutValue(s, @intCast(i));
        }
        const m = 700;
        const codes = try a.alloc(u32, m);
        const values = try a.alloc([]const u8, 90);
        for (values) |*v| v.* = try std.fmt.allocPrint(a, "{d}", .{r.uintLessThan(usize, spread + 5)});
        for (codes) |*c| {
            c.* = r.uintLessThan(u32, 90);
            try asked.append(if (r.uintLessThan(u8, 12) == 0) .null else .{ .string = values[c.*] });
        }
        const col = try build.finish();
        const made = try TextKeys.init(a, col, n, if (round % 2 == 0) 5 else 1);
        for (0..n) |i| if (col.validity.get(i)) try std.testing.expectEqual(first.get(col.data.bytes.at(i)).?, made.ids[i]);
        var q = try asked.finish();
        var memo = TextKeys.Memo{};
        for (0..3) |pass| {
            const got = try made.keys.find(a, a, &memo, q, m);
            for (got, 0..) |g, i| if (q.validity.get(i)) try std.testing.expectEqual(first.get(q.data.bytes.at(i)) orelse TextKeys.none, g);
            const d = try a.create(Column.Dict);
            d.* = .{ .values = values, .codes = codes, .id = pass };
            q.dict = d;
        }
        _ = ar.reset(.retain_capacity);
    }
}
