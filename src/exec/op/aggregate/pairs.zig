//! DISTINCT aggregates as a filter in front of the aggregate's own kernel: each one's
//! (group, value) pairs in a key table of its own, under the encodings and `keyhash`
//! rules the group keys use, a NULL never entering. A fold only records pairs; once
//! every row is in, `apply` adds each pair's value to its group's state, so the
//! kernel sees each distinct value of a group once.
//!
//! A group is named by its ordinal in its store (`Layout.ordOf`). Grouped pairs sit
//! in their group's radix partition, so lanes merge a partition at a time and a
//! merge re-keys a source's pairs by the ordinal its group got there (`absorb`). A
//! global aggregate's pairs are partitioned by the value's hash instead, a string's
//! by its text, so each partition unions on its own and the partitions' states fold
//! in partition order.
//!
//! A global aggregate over text keeps its values as text (the boxed store), never
//! interned: fifty million distinct strings interned paid a shared table and a
//! cache for each, three times the boxed pairs; a dictionary-coded batch still
//! pairs each code of its dictionary once. A grouped one interns, as its groups'
//! keys do, where the ids are what its merge re-keys by.
//!
//! A global aggregate over an INT-like argument whose result the order of its
//! values cannot change (`orderFree`) keeps its values as bits instead
//! (`bits.zig`): one bit set a row, the lanes' sets unioned by OR. Its partitions
//! are value ranges, not hashes, so a set that outgrows its bits is turned into
//! pairs (`toPairs`), and once any lane's set is pairs the merge turns them all
//! before it unions (`GroupMerge.settleGlobal`).
//!
//! A grouped one does too, over INT-like values, BOOLs or interned text: a row of bits
//! for each group (`grid.zig`), a grid to a partition, while the bits asked for stay
//! under what the rows seen could have cost as pairs (`Room`). It begins with whichever
//! of the two the first batch calls for and changes over once each way at most, so
//! wide or thinly met values, and many groups of few, stay pairs.

const GroupStore = keytable.GroupStore(keytable.NoPayload);
const FixedStore = keytable.FixedStore(keytable.NoPayload);
const GroupTable = keytable.GroupTable;
const Kernel = @import("kernel.zig").Kernel;
const Layout = @import("kernel.zig").Layout;
const Value = @import("../../value.zig").Value;
const column = @import("../../column.zig");
const eval = @import("../../eval.zig");
const keyhash = @import("../../keyhash.zig");
const keytable = @import("../../keytable.zig");
const ast = @import("../../../lang/ast.zig");
const Bits = @import("bits.zig").Bits;
const grid = @import("grid.zig");
const driver = @import("../../driver.zig");
const par = @import("../../par.zig");
const std = @import("std");
const types = @import("../../../lang/types.zig");

const no_payload = keytable.NoPayload{};

/// In `absorb`'s remap, a group whose pairs are left out.
pub const no_group = std.math.maxInt(u32);

/// Whether a value of `kind` is a whole number, or stands for one, that a bit can be.
fn bitKind(kind: ?keyhash.KeyKind) bool {
    return kind != null and kind != .f64k;
}
const lane_table = @import("drain.zig").lane_table;

pub const Pairs = struct {
    j: usize,
    ty: types.Type,
    kind: ?keyhash.KeyKind,
    grouped: bool,
    parts: []Part,
    alloc: std.mem.Allocator,
    seen: Seen = .{},
    enc: ?keytable.Encoder = null,
    bits: ?Bits = null,
    order_free: bool = false,
    filed: Filed = .group,
    room: ?Room = null,
    bounded: bool,
    gpa: std.mem.Allocator,

    /// Which partition a grouped pair is in: its group's, as a lane's sets are; the
    /// one its group's ordinal falls to in turn, where one store names every group; or
    /// its value's (`shardOf`).
    const Filed = enum { group, dealt, value };

    /// Whether grouped values are held as bits (`on`), and what decides it: the words
    /// they lie in, and the most words to ask for, `least` and `per_row` more for each
    /// row met. Null once pairs are settled on, or for values no bit can stand for.
    const Room = struct {
        on: bool = false,
        range: grid.Range = .{},
        may: usize = least,

        /// Words a set may take however few its rows. This and `most` are less in a test,
        /// so that a small one changes over both ways.
        const least: usize = if (@import("builtin").is_test) 1 << 6 else 1 << 14;
        /// Under the five words a pair's record and its slot take.
        const per_row: usize = 4;
        /// The most words of a lane's set, past which its rows lie too far apart.
        const most: usize = if (@import("builtin").is_test) 1 << 12 else 1 << 21;
    };

    const Seen = struct { id: u64 = 0, bits: []u64 = &.{} };

    pub const Part = struct {
        table: GroupTable,
        store: Store,
        alloc: std.mem.Allocator,
        grid: grid.Grid = .{},
        /// The groups met here, whose rows the grid may not all have yet.
        groups: usize = 0,

        fn rows(self: *const Part) usize {
            return @min(self.groups, self.grid.rows);
        }
    };

    pub const Store = union(enum) { fixed: *FixedStore, boxed: *GroupStore };

    pub const Into = union(enum) {
        groups: *const @import("groups.zig").GroupSet,
        one: [*]u8,

        fn tail(self: Into, ord: usize) [*]u8 {
            return switch (self) {
                .groups => |s| s.tail(ord),
                .one => |t| t,
            };
        }
    };

    /// Aggregate `j`'s pairs over `nparts` partitions, partition `p`'s records in
    /// `allocs[p]` (or `allocs[0]` for all) and its index in `table_alloc`: a lane's
    /// bounded (`GroupTable.initBounded`), as the merge dedups what it repeats, or
    /// sized for `expect` pairs. `order_free`: the aggregate's result does not
    /// depend on its values' order, so a global one over an INT-like argument
    /// keeps bits.
    pub fn init(a: std.mem.Allocator, j: usize, arg_ty: ?types.Type, grouped: bool, nparts: usize, allocs: []const std.mem.Allocator, table_alloc: std.mem.Allocator, bounded: bool, expect: usize, order_free: bool) !Pairs {
        var ty = arg_ty orelse types.Type.init(.string);
        if (arg_ty == null) ty.unknown = true;
        const kind = if (ty.unknown or (!grouped and ty.kind == .string)) null else keyhash.keyKindOf(ty.kind);
        const parts = try a.alloc(Part, nparts);
        var made: usize = 0;
        errdefer for (parts[0..made]) |*p| p.table.deinit();
        for (parts, 0..) |*p, i| {
            const al = allocs[if (allocs.len == 1) 0 else i];
            const table = try newTable(table_alloc, bounded, expect);
            p.* = .{ .table = table, .store = try newStore(al, kind, grouped), .alloc = al };
            made += 1;
        }
        var enc: ?keytable.Encoder = null;
        if (kind) |k| {
            const kinds = try a.dupe(keyhash.KeyKind, &.{k});
            enc = try keytable.Encoder.init(a, &.{0}, kinds);
        }
        const bits: ?Bits = if (!grouped and order_free and (kind == .i64k or kind == .i32k)) .{} else null;
        const room: ?Room = if (grouped and order_free and bitKind(kind)) .{} else null;
        const filed: Filed = if (allocs.len == 1 and nparts > 1) .dealt else .group;
        return .{ .j = j, .ty = ty, .kind = kind, .grouped = grouped, .parts = parts, .alloc = a, .enc = enc, .bits = bits, .order_free = order_free, .filed = filed, .room = room, .bounded = bounded, .gpa = table_alloc };
    }

    /// An empty one-partition set like `like`, sized for `expect` pairs, for a merge
    /// to absorb into; bits when `like` holds bits.
    pub fn initLike(a: std.mem.Allocator, like: *const Pairs, table_alloc: std.mem.Allocator, expect: usize) !Pairs {
        return init(a, like.j, like.ty, like.grouped, 1, &.{a}, table_alloc, false, expect, like.order_free);
    }

    /// An empty set like the grouped fixed-width `like`, its pairs split over
    /// `allocs.len` shards (a power of two) by their value, for a merge whose
    /// threads each absorb one shard (`absorbOn`); a shard's records go in its own
    /// allocator, its index in `table_alloc`, which every shard's thread shares.
    pub fn initSharded(a: std.mem.Allocator, like: *const Pairs, table_alloc: std.mem.Allocator, allocs: []const std.mem.Allocator, expect: usize) !Pairs {
        std.debug.assert(like.grouped and like.kind != null and std.math.isPowerOfTwo(allocs.len));
        var out = try init(a, like.j, like.ty, true, allocs.len, allocs, table_alloc, false, expect / allocs.len, like.order_free);
        out.filed = .value;
        return out;
    }

    /// The partition a pair of group `ord` and value `v` is filed in, `p` its group's.
    inline fn fileOf(self: *const Pairs, p: usize, ord: usize, v: i64) usize {
        return switch (self.filed) {
            .group => p,
            .dealt => ord % self.parts.len,
            .value => self.shardOf(v),
        };
    }

    /// The row of group `ord` in its partition's grid, and the group of a row.
    inline fn rowOf(self: *const Pairs, ord: usize) usize {
        return if (self.filed == .dealt) ord / self.parts.len else ord;
    }

    inline fn ordAt(self: *const Pairs, p: usize, row: usize) usize {
        return if (self.filed == .dealt) row * self.parts.len + p else row;
    }

    /// The words the grids hold, or would, over `r` with `need` rows at least.
    fn wordsFor(self: *const Pairs, r: grid.Range, need: []const u32) usize {
        var n: usize = 0;
        for (self.parts, need) |*p, k| n +|= r.words(@max(p.groups, k));
        return n;
    }

    /// `add` as bits: false when these rows are to be pairs, with those before them.
    fn addBits(self: *Pairs, scratch: std.mem.Allocator, e: keytable.Encoded, n: usize, rs: Rows) !bool {
        const room = &(self.room orelse return false);
        const at = try scratch.alloc(u32, n);
        const pof = try scratch.alloc(u8, n);
        const vals = try scratch.alloc(i64, n);
        var need: [keytable.parts]u32 = @splat(0);
        var range = room.range;
        var m: usize = 0;
        for (0..n) |r| {
            const t = rs.tails[r] orelse continue;
            if (e.mask(r) != 0) continue;
            const ord = rs.layout.ordOf(t);
            const p = self.fileOf(rs.pidx[r], ord, 0);
            const row: u32 = @intCast(self.rowOf(ord));
            need[p] = @max(need[p], row + 1);
            range.take(grid.wordOf(e.keys[r]));
            at[m] = row;
            pof[m] = @intCast(p);
            vals[m] = e.keys[r];
            m += 1;
        }
        if (m == 0) return true;
        room.range = range;
        room.may +|= m * Room.per_row;
        const asked = self.wordsFor(range, need[0..self.parts.len]);
        for (self.parts, need[0..self.parts.len]) |*p, k| p.groups = @max(p.groups, k);
        const most = @min(Room.most, if (room.on) room.may *| 2 else room.may);
        if (asked > most) {
            if (room.on) try self.toPairs();
            if (asked > Room.most) self.room = null;
            return false;
        }
        if (!room.on) try self.toBits();
        for (self.parts, need[0..self.parts.len]) |*p, k| if (k > 0) try p.grid.reach(p.alloc, range, p.groups);
        for (at[0..m], pof[0..m], vals[0..m]) |g, p, v| self.parts[p].grid.set(g, v);
        return true;
    }

    /// The pairs held so far as bits, the records and their indexes let go of.
    fn toBits(self: *Pairs) !void {
        const room = &self.room.?;
        room.on = true;
        for (self.parts) |*p| {
            const st = p.store.fixed;
            if (st.len == 0) continue;
            try p.grid.reach(p.alloc, room.range, p.groups);
            for (0..st.len) |i| {
                const k = st.at(i).keys;
                p.grid.set(self.rowOf(@intCast(k[0])), k[1]);
            }
            p.table.deinit();
            p.table.entries = &.{};
            p.table = try newTable(self.gpa, self.bounded, 0);
            p.store = try newStore(p.alloc, self.kind, true);
        }
    }

    fn holdsBits(self: *const Pairs) bool {
        return if (self.room) |r| r.on else false;
    }

    /// The words partition `p`'s values lie in, or more; looked for among its records
    /// when the set settled on pairs.
    fn rangeOf(self: *const Pairs, p: usize) grid.Range {
        if (self.room) |r| return r.range;
        var out = grid.Range{};
        const st = self.parts[p].store.fixed;
        for (0..st.len) |i| out.take(grid.wordOf(st.at(i).keys[1]));
        return out;
    }

    /// Partition `sp` of `srcs` added to partition `dp` as bits, each group's row
    /// through that source's remap; false when the merged rows are to be pairs, for the
    /// values lie too far apart. Pairs of many groups may well be bits of a few.
    fn absorbBits(self: *Pairs, dp: usize, srcs: []const *const Pairs, sp: usize, remaps: []const []const u32) !bool {
        const room = &(self.room orelse return false);
        var groups = self.parts[dp].groups;
        for (srcs, remaps) |src, rm| {
            const range = src.rangeOf(sp);
            room.range = room.range.with(range);
            room.may +|= if (src.holdsBits()) range.words(src.parts[sp].groups) else src.parts[sp].store.fixed.len * Room.per_row;
            for (rm) |o| if (o != no_group) {
                groups = @max(groups, o + 1);
            };
        }
        if (room.range.words(groups) > room.may) {
            if (room.on) try self.toPairs();
            self.room = null;
            return false;
        }
        room.on = true;
        const d = &self.parts[dp];
        d.groups = groups;
        if (room.range.lo > room.range.hi) return true;
        try d.grid.reach(d.alloc, room.range, groups);
        for (srcs, remaps) |src, rm| {
            const s = &src.parts[sp];
            if (src.holdsBits()) {
                for (rm[0..s.rows()], 0..) |to, g| if (to != no_group) d.grid.take(to, &s.grid, g);
            } else for (0..s.store.fixed.len) |i| {
                const k = s.store.fixed.at(i).keys;
                const to = rm[@intCast(k[0])];
                if (to != no_group) d.grid.set(to, k[1]);
            }
        }
        return true;
    }

    /// Row `g` of `bits` put as pairs of group `ord`, `p` its group's partition.
    fn putRow(self: *Pairs, p: usize, ord: usize, bits: *const grid.Grid, g: usize) !void {
        if (driver.aborting()) return error.Aborted;
        const Put = struct {
            d: *Pairs,
            p: usize,
            ord: usize,
            fn one(c: *const @This(), v: i64) !void {
                const key = [2]i64{ @intCast(c.ord), v };
                try put(&c.d.parts[c.d.fileOf(c.p, c.ord, v)], keytable.fixedHash(&key, 0), &key);
            }
        };
        try bits.each(g, &Put{ .d = self, .p = p, .ord = ord }, Put.one);
    }

    /// Partition `sp` of `src`, held as bits, put as pairs into partition `dp` or the
    /// partitions their values fall in.
    fn putBits(self: *Pairs, dp: usize, src: *const Pairs, sp: usize, remap: []const u32) !void {
        const s = &src.parts[sp];
        for (0..s.rows()) |g| if (remap[g] != no_group) try self.putRow(dp, remap[g], &s.grid, g);
    }

    /// The shard of a sharded set a pair of value word `v` belongs to.
    inline fn shardOf(self: *const Pairs, v: i64) usize {
        const bits: u6 = @intCast(std.math.log2_int(usize, self.parts.len));
        return @intCast((@as(u64, @bitCast(v)) *% 0x9E3779B97F4A7C15) >> @intCast(@as(u7, 64) - bits));
    }

    /// Partition `sp` of each of `srcs` in order, each grouped pair's group ordinal
    /// through that source's remap, as `absorb` into partition 0; sharded, on up to
    /// `threads` threads: each source's pairs first sorted by shard (a thread a
    /// source), then each shard's taken by one thread, every source in order, so a
    /// shard's pairs fall in the same order at any `-j`.
    pub fn absorbOn(self: *Pairs, all: []const *const Pairs, sp: usize, maps: []const []const u32, threads: usize) !void {
        if (try self.absorbBits(0, all, sp, maps)) return;
        if (self.parts.len == 1) {
            for (all, maps) |src, rm| try self.absorb(0, src, sp, rm);
            return;
        }
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();
        const srcs = try a.dupe(*const Pairs, all);
        const remaps = try a.dupe([]const u32, maps);
        var left: usize = 0;
        for (all, maps) |src, rm| {
            if (src.holdsBits()) {
                try self.putBits(0, src, sp, rm);
                continue;
            }
            srcs[left] = src;
            remaps[left] = rm;
            left += 1;
        }
        try self.absorbShards(a, srcs[0..left], sp, remaps[0..left], threads);
    }

    fn absorbShards(self: *Pairs, a: std.mem.Allocator, srcs: []const *const Pairs, sp: usize, remaps: []const []const u32, threads: usize) !void {
        const ns = self.parts.len;
        const order = try a.alloc([]u32, srcs.len);
        const starts = try a.alloc([]usize, srcs.len);
        for (srcs, order, starts) |src, *o, *st| {
            o.* = try a.alloc(u32, src.parts[sp].store.fixed.len);
            st.* = try a.alloc(usize, ns + 1);
        }
        const Ctx = struct {
            d: *Pairs,
            srcs: []const *const Pairs,
            sp: usize,
            remaps: []const []const u32,
            order: []const []u32,
            starts: []const []usize,
            errs: []?anyerror,

            fn sort(c: *const @This(), i: usize) void {
                const st = c.srcs[i].parts[c.sp].store.fixed;
                const at = c.starts[i];
                @memset(at, 0);
                for (0..st.len) |k| at[c.d.shardOf(st.at(k).keys[1]) + 1] += 1;
                for (1..at.len) |t| at[t] += at[t - 1];
                var fill: [64]usize = undefined;
                @memcpy(fill[0 .. at.len - 1], at[0 .. at.len - 1]);
                for (0..st.len) |k| {
                    const t = c.d.shardOf(st.at(k).keys[1]);
                    c.order[i][fill[t]] = @intCast(k);
                    fill[t] += 1;
                }
            }

            fn take(c: *const @This(), t: usize) void {
                c.one(t) catch |e| {
                    c.errs[t] = e;
                };
            }

            fn one(c: *const @This(), t: usize) !void {
                const part = &c.d.parts[t];
                for (c.srcs, c.remaps, c.order, c.starts) |src, rm, o, at| {
                    const st = src.parts[c.sp].store.fixed;
                    for (o[at[t]..at[t + 1]]) |k| {
                        const r = st.at(k);
                        const key = [2]i64{ rm[@intCast(r.keys[0])], r.keys[1] };
                        try put(part, keytable.fixedHash(&key, 0), &key);
                    }
                }
            }
        };
        var errs: [64]?anyerror = @splat(null);
        const ctx = Ctx{ .d = self, .srcs = srcs, .sp = sp, .remaps = remaps, .order = order, .starts = starts, .errs = errs[0..ns] };
        try par.each(threads, srcs.len, &ctx, Ctx.sort);
        try par.each(threads, ns, &ctx, Ctx.take);
        for (ctx.errs) |e| if (e) |err| return err;
    }

    /// Whether aggregate `func` over `arg` gives one result for its distinct values
    /// in any order. Only COUNT takes DISTINCT today, and a count is a count.
    pub fn orderFree(func: ast.AggFunc, arg: ?types.Type) bool {
        return arg != null and func == .count;
    }

    /// How many values partition `p` holds.
    pub fn count(self: *const Pairs, p: usize) usize {
        if (self.bits) |*b| return b.count(p);
        if (self.room) |r| if (r.on) {
            var n: usize = 0;
            for (0..self.parts[p].rows()) |g| {
                n += self.parts[p].grid.count(g);
            }
            return n;
        };
        return self.records(p);
    }

    /// How many pairs partition `p` holds as records, none when it holds bits.
    pub fn records(self: *const Pairs, p: usize) usize {
        return switch (self.parts[p].store) {
            inline else => |st| st.len,
        };
    }

    /// What a merge of partition `p` reads, in records, a word of bits an eighth of one.
    pub fn work(self: *const Pairs, p: usize) usize {
        if (self.bits != null) return self.count(p);
        return self.records(p) + self.parts[p].grid.words.len / 8;
    }

    fn newTable(a: std.mem.Allocator, bounded: bool, expect: usize) !GroupTable {
        return if (bounded) GroupTable.initBounded(a, lane_table, lane_table) else GroupTable.init(a, GroupTable.capFor(expect));
    }

    fn newStore(a: std.mem.Allocator, kind: ?keyhash.KeyKind, grouped: bool) !Store {
        const nk: usize = if (grouped) 2 else 1;
        if (kind != null) {
            const st = try a.create(FixedStore);
            st.* = FixedStore.init(a, nk, &no_payload);
            return .{ .fixed = st };
        }
        const st = try a.create(GroupStore);
        st.* = GroupStore.init(a, nk, &no_payload);
        return .{ .boxed = st };
    }

    pub fn freePart(self: *Pairs, p: usize) void {
        self.parts[p].table.deinit();
    }

    pub fn deinit(self: *Pairs) void {
        for (self.parts) |*p| p.table.deinit();
        if (self.bits) |*b| b.deinit(self.gpa);
        self.bits = null;
    }

    /// The bytes the partitions' indexes hold, for a spilling fold's budget.
    pub fn tableBytes(self: *const Pairs) usize {
        var n: usize = 0;
        for (self.parts) |p| n += p.table.entries.len * @sizeOf(u32);
        if (self.bits) |*b| n += b.bytes();
        return n;
    }

    pub const Rows = struct { tails: []const ?[*]u8, pidx: []const u8, layout: *const Layout };

    /// A batch's pairs: row `r`'s value of `col` with, grouped, the group at
    /// `rows.tails[r]` (none for a row sent to a spill file), filed in `rows.pidx[r]`.
    pub fn add(self: *Pairs, scratch: std.mem.Allocator, col_in: column.Column, n: usize, rows: ?Rows, in: keytable.Interner) !void {
        std.debug.assert(self.grouped == (rows != null));
        const col = try self.typed(scratch, col_in, n);
        const nk: usize = if (self.grouped) 2 else 1;
        const hashes = try scratch.alloc(u64, n);
        const pof = try scratch.alloc(u8, n);
        const keys = try scratch.alloc(i64, n * nk);
        var probes: []Value = &.{};
        var m: usize = 0;
        if (self.kind) |kind| {
            const e = try self.enc.?.encode(scratch, &.{col}, n, in, false);
            if (rows) |rs| {
                if (try self.addBits(scratch, e, n, rs)) return;
                for (0..n) |r| {
                    const t = rs.tails[r] orelse continue;
                    if (e.mask(r) != 0) continue;
                    const k = keys[m * 2 ..][0..2];
                    k[0] = @intCast(rs.layout.ordOf(t));
                    k[1] = e.keys[r];
                    hashes[m] = keytable.fixedHash(k, 0);
                    pof[m] = @intCast(self.fileOf(rs.pidx[r], @intCast(k[0]), k[1]));
                    m += 1;
                }
            } else {
                if (self.bits) |*b| {
                    if (e.masks.len == 0) {
                        if (try b.addAll(self.gpa, e.keys[0..n])) return;
                    } else {
                        for (0..n) |r| if (e.mask(r) == 0) {
                            keys[m] = e.keys[r];
                            m += 1;
                        };
                        if (try b.addAll(self.gpa, keys[0..m])) return;
                    }
                    try self.toPairs();
                    m = 0;
                }
                const d = if (kind == .strk) col.dict else null;
                var none = [_]u64{};
                const seen: []u64 = if (d) |dd| try self.seenOf(dd) else &none;
                for (0..n) |r| {
                    if (e.mask(r) != 0) continue;
                    if (d) |dd| {
                        const c = dd.codes[r];
                        const bit = @as(u64, 1) << @truncate(c);
                        if (seen[c >> 6] & bit != 0) continue;
                        seen[c >> 6] |= bit;
                    }
                    keys[m] = e.keys[r];
                    hashes[m] = keytable.fixedHash(e.hkeys[r..][0..1], 0);
                    pof[m] = @intCast(keytable.partOf(hashes[m]));
                    m += 1;
                }
            }
        } else {
            probes = try scratch.alloc(Value, n * nk);
            const d = if (rows == null) col.dict else null;
            var none = [_]u64{};
            const seen: []u64 = if (d) |dd| try self.seenOf(dd) else &none;
            for (0..n) |r| {
                if (!col.validity.get(r)) continue;
                if (d) |dd| {
                    const c = dd.codes[r];
                    const bit = @as(u64, 1) << @truncate(c);
                    if (seen[c >> 6] & bit != 0) continue;
                    seen[c >> 6] |= bit;
                }
                const k = probes[m * nk ..][0..nk];
                const v = keyhash.canonValue(col.getValue(r));
                if (rows) |rs| {
                    const t = rs.tails[r] orelse continue;
                    k[0] = .{ .int = @intCast(rs.layout.ordOf(t)) };
                    k[1] = v;
                    pof[m] = rs.pidx[r];
                } else k[0] = v;
                hashes[m] = keyhash.MultiKeyCtx.hash(.{}, k);
                if (rows == null) pof[m] = @intCast(keytable.partOf(hashes[m]));
                m += 1;
            }
        }
        if (self.kind != null) {
            try self.insertFixed(scratch, nk, pof[0..m], hashes, keys);
        } else {
            const runs = try keytable.Runs(Value).init(scratch, self.parts.len, nk, pof[0..m], &.{}, hashes, probes, &.{});
            for (self.parts, 0..) |*part, p| {
                var v = Record(GroupStore){ .tb = &part.table, .st = part.store.boxed };
                try keytable.probe(GroupStore, .dupe, &runs, runs.starts[p], runs.starts[p + 1], &v);
            }
        }
    }

    /// Fixed-width keys filed into the partitions `pof` names and recorded where new.
    fn insertFixed(self: *Pairs, scratch: std.mem.Allocator, nk: usize, pof: []const u8, hashes: []const u64, keys: []const i64) !void {
        const runs = try keytable.Runs(i64).init(scratch, self.parts.len, nk, pof, &.{}, hashes, keys, &.{});
        for (self.parts, 0..) |*part, p| {
            var v = Record(FixedStore){ .tb = &part.table, .st = part.store.fixed };
            var lo = runs.starts[p];
            while (lo < runs.starts[p + 1]) {
                if (driver.aborting()) return error.Aborted;
                const hi = @min(lo + (1 << 16), runs.starts[p + 1]);
                try keytable.probe(FixedStore, .dupe, &runs, lo, hi, &v);
                lo = hi;
            }
        }
    }

    /// The bits as pairs, each value hashed and filed as `add` files it: for a set
    /// whose values outgrew its bits, or a merge whose other sets hold pairs. A grouped
    /// set keeps pairs from then on.
    pub fn toPairs(self: *Pairs) !void {
        if (self.room) |r| if (r.on) {
            self.room = null;
            for (0..self.parts.len) |p| {
                const s = self.parts[p];
                self.parts[p].grid = .{};
                for (0..s.rows()) |g| try self.putRow(p, self.ordAt(p, g), &s.grid, g);
            }
            return;
        };
        var b = self.bits orelse return;
        self.bits = null;
        defer b.deinit(self.gpa);
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();
        var vals: std.ArrayListUnmanaged(i64) = .empty;
        const Collect = struct {
            l: *std.ArrayListUnmanaged(i64),
            a: std.mem.Allocator,
            fn put(c: *const @This(), v: i64) !void {
                try c.l.append(c.a, v);
            }
        };
        const ctx = Collect{ .l = &vals, .a = a };
        for (0..keytable.parts) |p| try b.each(p, &ctx, Collect.put);
        const hashes = try a.alloc(u64, vals.items.len);
        const pof = try a.alloc(u8, vals.items.len);
        for (vals.items, hashes, pof) |k, *h, *pp| {
            h.* = keytable.fixedHash(&[1]i64{k}, 0);
            pp.* = if (self.parts.len == 1) 0 else @intCast(keytable.partOf(h.*));
        }
        try self.insertFixed(a, 1, pof, hashes, vals.items);
    }

    /// `add`'s side of `keytable.probe`: a pair only recorded.
    fn Record(comptime S: type) type {
        return struct {
            tb: *GroupTable,
            st: *S,

            pub inline fn hit(_: *@This(), _: usize, _: u64, _: anytype, _: keytable.Hit(S)) !void {}
        };
    }

    /// Which codes of dictionary `d` a global aggregate has paired already, kept while
    /// batches share it, so a value is hashed once a dictionary instead of once a row.
    fn seenOf(self: *Pairs, d: *const column.Column.Dict) ![]u64 {
        if (d.id != 0 and self.seen.id == d.id) return self.seen.bits;
        const bits = try self.alloc.alloc(u64, (d.values.len + 63) / 64);
        @memset(bits, 0);
        self.seen = .{ .id = d.id, .bits = bits };
        return bits;
    }

    /// `col` as the values' type, a column of another kind (a lane's raw text) cast.
    fn typed(self: *const Pairs, scratch: std.mem.Allocator, col: column.Column, n: usize) !column.Column {
        if (self.kind == null or col.ty.kind == self.ty.kind) return col;
        var bd = try column.Builder.initCapacity(scratch, self.ty.asNullable(), n);
        for (0..n) |r| try bd.append(try eval.castValueTyped(scratch, col.getValue(r), self.ty));
        return bd.finish();
    }

    fn put(part: *Part, h: u64, key: []const i64) !void {
        _ = try keytable.upsert(&part.table, part.store.fixed, h, keytable.FixedKey{ .vals = key, .mask = 0 }, .dupe);
    }

    fn putBoxed(part: *Part, h: u64, key: []const Value) !void {
        _ = try keytable.upsert(&part.table, part.store.boxed, h, key, .dupe);
    }

    /// Source partition `sp` of `src` into partition `dp`, each grouped pair's group
    /// ordinal through `remap`, or left out where that says `no_group`.
    pub fn absorb(self: *Pairs, dp: usize, src: *const Pairs, sp: usize, remap: ?[]const u32) !void {
        const part = &self.parts[dp];
        if (self.grouped) {
            if (try self.absorbBits(dp, &.{src}, sp, &.{remap.?})) return;
            if (src.holdsBits()) return self.putBits(dp, src, sp, remap.?);
        }
        if (src.bits) |*sb| {
            if (self.bits) |*db| {
                if (try db.unionPart(self.gpa, sb, sp)) return;
                try self.toPairs();
            }
            const Put = struct {
                part: *Part,
                fn one(c: *const @This(), v: i64) !void {
                    const key = [1]i64{v};
                    try put(c.part, keytable.fixedHash(&key, 0), &key);
                }
            };
            return sb.each(sp, &Put{ .part = part }, Put.one);
        }
        try self.toPairs();
        switch (src.parts[sp].store) {
            .fixed => |st| {
                var sl = driver.slices(0, st.len);
                while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                    const r = st.at(i);
                    if (remap) |rm| {
                        const key = [2]i64{ rm[@intCast(r.keys[0])], r.keys[1] };
                        if (key[0] != no_group) try put(part, keytable.fixedHash(&key, 0), &key);
                    } else try put(part, st.hashAt(i), r.keys);
                };
            },
            .boxed => |st| {
                var sl = driver.slices(0, st.len);
                while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                    const r = st.at(i);
                    if (remap) |rm| {
                        const key = [2]Value{ .{ .int = rm[@intCast(r.keys[0].int)] }, r.keys[1] };
                        if (key[0].int != no_group) try putBoxed(part, keyhash.MultiKeyCtx.hash(.{}, &key), &key);
                    } else try putBoxed(part, st.hashAt(i), r.keys);
                };
            },
        }
    }

    /// Partition `p`'s pairs into their groups' states, in the order they were met.
    pub fn apply(self: *const Pairs, p: usize, into: Into, layout: *const Layout, alloc: std.mem.Allocator, strs: ?*const keytable.StrTable) !void {
        const k: *const Kernel = layout.kernels[self.j];
        const off = layout.offs[self.j];
        const cx = layout.ctx(self.j, alloc);
        if (self.bits) |*b| {
            const Add = struct {
                k: *const Kernel,
                at: [*]u8,
                cx: @TypeOf(cx),
                kind: types.TypeKind,
                fn one(c: *const @This(), v: i64) !void {
                    try c.k.add(c.at, keytable.wordValue(c.kind, v, null), c.cx);
                }
            };
            const add_one = Add{ .k = k, .at = into.tail(0) + off, .cx = cx, .kind = self.ty.kind };
            if (self.parts.len == 1) {
                for (0..keytable.parts) |q| try b.each(q, &add_one, Add.one);
            } else try b.each(p, &add_one, Add.one);
            return;
        }
        if (self.room) |r| if (r.on) {
            const s = &self.parts[p];
            for (0..s.rows()) |g| {
                const n = s.grid.count(g);
                if (n > 0) k.addN.?(into.tail(self.ordAt(p, g)) + off, n);
            }
            return;
        };
        switch (self.parts[p].store) {
            .fixed => |st| {
                var sl = driver.slices(0, st.len);
                while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                    const r = st.at(i);
                    const ord: usize = if (self.grouped) @intCast(r.keys[0]) else 0;
                    const v = keytable.wordValue(self.ty.kind, r.keys[r.keys.len - 1], strs);
                    try k.add(into.tail(ord) + off, v, cx);
                };
            },
            .boxed => |st| {
                var sl = driver.slices(0, st.len);
                while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                    const r = st.at(i);
                    const ord: usize = if (self.grouped) @intCast(r.keys[0].int) else 0;
                    try k.add(into.tail(ord) + off, r.keys[r.keys.len - 1], cx);
                };
            },
        }
    }
};

test "pairs: a dictionary seen again is not re-interned into the state" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    const sa = state.allocator();
    var strs: ?*keytable.StrTable = null;
    var cache: keytable.StrCache = .{};
    const in = keytable.Interner{ .table = &strs, .cache = &cache, .alloc = sa };

    const vals = try sa.alloc([]const u8, 10_000);
    for (vals, 0..) |*v, i| v.* = try std.fmt.allocPrint(sa, "v{d}", .{i});
    const n = 8192;
    const codes = try sa.alloc(u32, n);
    for (codes, 0..) |*c, i| c.* = @intCast(i * 7 % vals.len);
    var bd = column.Builder.init(sa, types.Type.init(.string));
    for (codes) |c| try bd.append(.{ .string = vals[c] });
    var col = try bd.finish();
    const d = column.Column.Dict{ .values = vals, .codes = codes, .id = 5 };
    col.dict = &d;

    var pairs = try Pairs.init(sa, 0, types.Type.init(.string), false, 1, &.{sa}, std.testing.allocator, false, 0, false);
    defer pairs.deinit();
    try pairs.add(scratch.allocator(), col, n, null, in);
    const after_one = state.queryCapacity();
    for (0..50) |_| {
        _ = scratch.reset(.retain_capacity);
        try pairs.add(scratch.allocator(), col, n, null, in);
    }
    try std.testing.expect(state.queryCapacity() - after_one < 64 * 1024);
    try std.testing.expectEqual(@as(usize, 8192), pairs.count(0));
}

test "pairs: a sharded merge holds the pairs a serial one does, each in its value's shard, from sources in any number of threads" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int);
    var srcs: [3]Pairs = undefined;
    for (&srcs, 0..) |*s, si| {
        s.* = try Pairs.init(a, 0, int, true, 1, &.{a}, std.testing.allocator, false, 0, false);
        for (0..5000) |i| {
            const key = [2]i64{ @intCast(i % 3), @intCast((i * 7 + si * 1000) % 9000) };
            try Pairs.put(&s.parts[0], keytable.fixedHash(&key, 0), &key);
        }
    }
    defer for (&srcs) |*s| s.deinit();
    const ptrs = [_]*const Pairs{ &srcs[0], &srcs[1], &srcs[2] };
    const remap = [_]u32{ 2, 0, 1 };
    const remaps = [_][]const u32{ &remap, &remap, &remap };

    var serial = try Pairs.initLike(a, &srcs[0], std.testing.allocator, 0);
    defer serial.deinit();
    try serial.absorbOn(&ptrs, 0, &remaps, 1);
    var want = std.AutoHashMap([2]i64, void).init(a);
    const ss = serial.parts[0].store.fixed;
    for (0..ss.len) |i| try want.put(.{ ss.at(i).keys[0], ss.at(i).keys[1] }, {});

    for ([_]usize{ 1, 4 }) |threads| {
        var arenas: [8]std.heap.ArenaAllocator = undefined;
        var allocs: [8]std.mem.Allocator = undefined;
        for (&arenas, &allocs) |*x, *al| {
            x.* = std.heap.ArenaAllocator.init(std.testing.allocator);
            al.* = x.allocator();
        }
        defer for (&arenas) |*x| x.deinit();
        var sharded = try Pairs.initSharded(a, &srcs[0], std.testing.allocator, &allocs, 100);
        defer sharded.deinit();
        try sharded.absorbOn(&ptrs, 0, &remaps, threads);
        var total: usize = 0;
        for (sharded.parts, 0..) |*p, t| {
            const st = p.store.fixed;
            total += st.len;
            for (0..st.len) |i| {
                const r = st.at(i);
                try std.testing.expectEqual(t, sharded.shardOf(r.keys[1]));
                try std.testing.expect(want.contains(.{ r.keys[0], r.keys[1] }));
            }
        }
        try std.testing.expectEqual(serial.count(0), total);
    }
}

test "pairs: grouped values counted alike whether they stay bits, stay pairs or change over, in one lane or merged from several, dealt out or filed by group" {
    const Case = struct { groups: usize, first: i64, last: i64 };
    const cases = [_]Case{
        .{ .groups = 5, .first = 3000, .last = 3000 },
        .{ .groups = 1, .first = 170_000, .last = 170_000 },
        .{ .groups = 5, .first = 100, .last = 60_000 },
        .{ .groups = 5, .first = 60_000, .last = 100 },
        .{ .groups = 5, .first = 100, .last = 1 << 40 },
        .{ .groups = 700, .first = 9, .last = 9 },
        .{ .groups = 6000, .first = 9, .last = 900 },
        .{ .groups = 900, .first = 9, .last = 1 << 40 },
    };
    const lay = Layout{ .kernels = &.{}, .ctxs = &.{}, .offs = &.{}, .size = 8, .empty = &.{0}, .ord = true };
    var rnd = std.Random.DefaultPrng.init(11);
    const rand = rnd.random();
    for (cases) |c| for ([_]usize{ 1, 3 }) |lanes| {
        var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var want = std.AutoHashMap([2]i64, void).init(a);
        const allocs: []const std.mem.Allocator = if (lanes == 1) &.{a} else try a.dupe(std.mem.Allocator, &([_]std.mem.Allocator{a} ** 4));
        const sets = try a.alloc(Pairs, lanes);
        const ords = try a.alloc(u64, c.groups);
        for (ords, 0..) |*o, i| o.* = if (lanes == 1) i else i / 4;
        for (sets, 0..) |*set, l| {
            set.* = try Pairs.init(a, 0, types.Type.init(.int), true, 4, allocs, std.testing.allocator, lanes > 1, 0, true);
            const batches = 12;
            for (0..batches) |b| {
                const span = if (b * 2 < batches) c.first else c.last;
                var bd = column.Builder.init(a, types.Type.init(.int).asNullable());
                const n = 500;
                const tails = try a.alloc(?[*]u8, n);
                const pidx = try a.alloc(u8, n);
                const seen = 1 + (c.groups - 1) * (b + 1) / batches;
                for (tails, pidx) |*t, *p| {
                    const g = rand.uintLessThan(usize, seen);
                    const v = rand.intRangeAtMost(i64, -@divTrunc(span, 3), span) + @as(i64, @intCast(l)) * 700;
                    const null_row = rand.uintLessThan(usize, 50) == 0;
                    t.* = if (rand.uintLessThan(usize, 50) == 0) null else @ptrCast(&ords[g]);
                    p.* = @intCast(g % 4);
                    try bd.append(if (null_row) .null else .{ .int = v });
                    if (t.* != null and !null_row) try want.put(.{ @intCast(g), v }, {});
                }
                var strs: ?*keytable.StrTable = null;
                var cache: keytable.StrCache = .{};
                try set.add(a, try bd.finish(), n, .{ .tails = tails, .pidx = pidx, .layout = &lay }, .{ .table = &strs, .cache = &cache, .alloc = a });
            }
        }
        defer for (sets) |*set| set.deinit();
        var got: usize = 0;
        if (lanes == 1) {
            for (0..4) |p| got += sets[0].count(p);
        } else for ([_]usize{ 1, 4 }) |shards| {
            got = 0;
            for (0..4) |p| {
                var of: [3]*const Pairs = undefined;
                var remaps: [3][]const u32 = undefined;
                const map = try a.alloc(u32, c.groups / 4 + 1);
                for (map, 0..) |*m, i| m.* = @intCast(map.len - 1 - i);
                for (sets, &of, &remaps) |*set, *o, *m| {
                    o.* = set;
                    m.* = map;
                }
                var own: [4]std.heap.ArenaAllocator = @splat(.init(std.testing.allocator));
                defer for (&own) |*x| x.deinit();
                var each: [4]std.mem.Allocator = undefined;
                for (&each, &own) |*x, *o| x.* = o.allocator();
                var into = if (shards == 1) try Pairs.initLike(a, &sets[0], std.testing.allocator, 0) else try Pairs.initSharded(a, &sets[0], std.testing.allocator, &each, 100);
                defer into.deinit();
                try into.absorbOn(&of, p, &remaps, 2);
                for (0..shards) |k| got += into.count(k);
            }
            try std.testing.expectEqual(want.count(), got);
        }
        try std.testing.expectEqual(want.count(), got);
    };
}
