//! A lane's groups: the group set a lane fills, and the merge of several lanes' sets
//! into one. A set from a lane carries its DISTINCT aggregates' pairs, which the
//! merge unions and applies once every set is in (`settle`).

const Aggregate = @import("../aggregate.zig").Aggregate;
const Agg = Aggregate.Agg;
const BytesStore = Aggregate.BytesStore;
const FixedKey = Aggregate.FixedKey;
const FixedStore = Aggregate.FixedStore;
const GroupStore = Aggregate.GroupStore;
const GroupTable = Aggregate.GroupTable;
const Layout = Aggregate.Layout;
const Pairs = @import("pairs.zig").Pairs;
const Value = @import("../../value.zig").Value;
const column = @import("../../column.zig");
const keyhash = @import("../../keyhash.zig");
const keytable = @import("../../keytable.zig");
const par = @import("../../par.zig");
const std = @import("std");
const pagecache = @import("../../pagecache.zig");
const types = @import("../../../lang/types.zig");

pub const GroupSet = struct {
    store: Store,
    len: usize,
    key_kinds: []const types.TypeKind,
    table: ?*GroupTable = null,
    strs: ?*const keytable.StrTable = null,
    pairs: []Pairs = &.{},
    part: u8 = 0,

    /// Free the index, and the indexes of the pairs this set holds: its own
    /// partition's when grouped, every partition for a global aggregate.
    pub fn freeTable(self: *const GroupSet) void {
        if (self.table) |t| t.deinit();
        for (self.pairs) |*pp| {
            if (pp.grouped) pp.freePart(self.part) else pp.deinit();
        }
    }

    /// Keys as words, a string's its interned id, or as bytes, or boxed ones.
    pub const Store = union(enum) {
        fixed: *FixedStore,
        bytes: *BytesStore,
        boxed: *GroupStore,
        single: *Single,
    };

    pub const Single = struct { layout: *const Layout, tail: [*]u8 };

    pub fn layoutOf(self: *const GroupSet) *const Layout {
        return switch (self.store) {
            .single => |st| st.layout,
            inline else => |st| st.payload,
        };
    }

    /// Group `i`'s key hash, 0 for a global aggregate's one group.
    pub fn hashAt(self: *const GroupSet, i: usize) u64 {
        return switch (self.store) {
            .single => 0,
            inline else => |st| st.hashAt(i),
        };
    }

    /// Group `i`'s state record.
    pub fn tail(self: *const GroupSet, i: usize) [*]u8 {
        return switch (self.store) {
            .single => |st| st.tail,
            inline else => |st| st.at(i).tail,
        };
    }

    pub fn keyValue(self: *const GroupSet, i: usize, j: usize) Value {
        switch (self.store) {
            .boxed => |st| return st.at(i).keys[j],
            .single => unreachable,
            .bytes => |st| {
                var cells = keytable.KeyBytes.Cells{ .rest = st.at(i).key.* };
                for (self.key_kinds[0..j]) |k| _ = cells.next(column.storageOf(k));
                return switch (cells.next(column.storageOf(self.key_kinds[j]))) {
                    .null => .null,
                    .text => |t| .{ .string = t },
                    .word => |w| keytable.wordValue(self.key_kinds[j], w, null),
                };
            },
            .fixed => |st| {
                const rec = st.at(i);
                if (rec.mask.* & (@as(u64, 1) << @intCast(j)) != 0) return .null;
                return keytable.wordValue(self.key_kinds[j], rec.keys[j], self.strs);
            },
        }
    }
};

pub const GroupMerge = struct {
    alloc: std.mem.Allocator,
    aggs: []const Agg,
    own: bool = false,
    /// Whether the set being added outlives this merge (`addKept`).
    stays: bool = false,
    set: GroupSet,
    table: GroupTable,
    threads: usize = 1,
    pairs: []Pairs = &.{},
    globals: std.ArrayListUnmanaged(*const GroupSet) = .empty,
    remap: std.ArrayListUnmanaged(u32) = .empty,
    settled: bool = false,
    shards: []std.heap.ArenaAllocator = &.{},
    /// A key of words as bytes, while it is looked up among keys held as bytes.
    key: std.ArrayListUnmanaged(u8) = .empty,

    /// Free the indexes and lists; safe to repeat, as a lane partition's merge is
    /// freed once merged and again with the partitions.
    pub fn deinit(self: *GroupMerge) void {
        self.table.deinit();
        for (self.pairs) |*pp| pp.deinit();
        self.globals.deinit(pagecache.process);
        self.globals = .empty;
        self.remap.deinit(pagecache.process);
        self.remap = .empty;
        self.key.deinit(pagecache.process);
        self.key = .empty;
        for (self.shards) |*a| a.deinit();
        self.shards = &.{};
    }

    pub fn init(alloc: std.mem.Allocator, like: *const GroupSet, aggs: []const Agg) !GroupMerge {
        return initFor(alloc, like, aggs, .{});
    }

    /// How many groups, and pairs of each DISTINCT aggregate, a merge will be handed
    /// at most, so its indexes are sized once.
    pub const Expect = struct { groups: usize = 0, pairs: []const usize = &.{}, threads: usize = 1 };

    /// The pairs past which a grouped DISTINCT's merge is split over `pair_shards`
    /// shards by value: grouped pairs sit in their group's partition, so a few groups
    /// left most partitions empty and one thread absorbing a group's every value.
    const shard_min_pairs: usize = 1 << 16;
    const pair_shards: usize = 16;

    /// As `init`, the indexes sized at once for what `expect` says is coming.
    pub fn initFor(alloc: std.mem.Allocator, like: *const GroupSet, aggs: []const Agg, expect: Expect) !GroupMerge {
        const store: GroupSet.Store = switch (like.store) {
            .fixed => |st| blk: {
                const n = try alloc.create(FixedStore);
                n.* = FixedStore.init(alloc, st.nkeys, st.payload);
                break :blk .{ .fixed = n };
            },
            .bytes => |st| blk: {
                const n = try alloc.create(BytesStore);
                n.* = BytesStore.init(alloc, st.payload);
                break :blk .{ .bytes = n };
            },
            .boxed => |st| blk: {
                const n = try alloc.create(GroupStore);
                n.* = GroupStore.init(alloc, st.nkeys, st.payload);
                break :blk .{ .boxed = n };
            },
            .single => |st| blk: {
                const n = try alloc.create(GroupSet.Single);
                const t = try alloc.alignedAlloc(u8, .of(Value), @max(st.layout.size, 1));
                st.layout.clear(t.ptr);
                n.* = .{ .layout = st.layout, .tail = t.ptr };
                break :blk .{ .single = n };
            },
        };
        const pairs = try alloc.alloc(Pairs, if (like.store == .single) 0 else like.pairs.len);
        var shards: []std.heap.ArenaAllocator = &.{};
        for (pairs, like.pairs[0..pairs.len], 0..) |*d, *s, i| {
            const n = if (i < expect.pairs.len) expect.pairs[i] else 0;
            if (expect.threads < 2 or n < shard_min_pairs or s.kind == null or !s.grouped) {
                d.* = try Pairs.initLike(alloc, s, alloc, n);
                continue;
            }
            if (shards.len == 0) {
                shards = try alloc.alloc(std.heap.ArenaAllocator, pair_shards);
                for (shards) |*a| a.* = std.heap.ArenaAllocator.init(pagecache.process);
            }
            var allocs: [pair_shards]std.mem.Allocator = undefined;
            for (&allocs, shards) |*al, *a| al.* = a.allocator();
            d.* = try Pairs.initSharded(alloc, s, pagecache.process, &allocs, n);
        }
        return .{
            .shards = shards,
            .threads = expect.threads,
            .alloc = alloc,
            .aggs = aggs,
            .set = .{ .store = store, .len = if (store == .single) 1 else 0, .key_kinds = like.key_kinds, .strs = like.strs },
            .table = try GroupTable.init(alloc, GroupTable.capFor(expect.groups)),
            .pairs = pairs,
        };
    }

    /// Every group of `src`, then its pairs re-keyed by the ordinals its groups got
    /// here; a global set's pairs wait for `settle`, which unions them by partition.
    pub fn addSet(self: *GroupMerge, src: *const GroupSet) !void {
        if (self.set.store == .single) {
            for (0..src.len) |i| _ = try self.add(src, i);
            if (src.pairs.len > 0) try self.globals.append(pagecache.process, src);
            return;
        }
        try self.remap.resize(pagecache.process, if (src.pairs.len == 0) 0 else src.len);
        try self.addAll(src, self.remap.items);
        if (src.pairs.len == 0) return;
        for (self.pairs, src.pairs) |*d, *s| try d.absorb(0, s, src.part, self.remap.items);
    }

    /// As `addSet` for a set that outlives this merge, whose groups may then keep what
    /// `src` holds where it is.
    pub fn addKept(self: *GroupMerge, src: *const GroupSet) !void {
        self.stays = true;
        defer self.stays = false;
        return self.addSet(src);
    }

    /// As `addSet` for each of `srcs` in order, one partition's sets from several
    /// lanes: every group first, then each DISTINCT aggregate's pairs from all of
    /// them at once, so a sharded merge starts its threads once, not once a set.
    pub fn addSets(self: *GroupMerge, srcs: []const *const GroupSet) !void {
        const sharded = for (self.pairs) |pp| {
            if (pp.parts.len > 1) break true;
        } else false;
        if (!sharded or self.set.store == .single) {
            for (srcs) |src| try self.addSet(src);
            return;
        }
        var arena = std.heap.ArenaAllocator.init(pagecache.process);
        defer arena.deinit();
        const a = arena.allocator();
        const remaps = try a.alloc([]const u32, srcs.len);
        for (srcs, remaps) |src, *rm| {
            const r = try a.alloc(u32, src.len);
            try self.addAll(src, r);
            rm.* = r;
        }
        const of = try a.alloc(*const Pairs, srcs.len);
        for (self.pairs, 0..) |*d, k| {
            for (srcs, of) |src, *o| o.* = &src.pairs[k];
            try d.absorbOn(of, srcs[0].part, remaps, self.threads);
        }
    }

    /// Adds every group of `src`, its ordinals here in `ords` when that has room for
    /// them. The slots of the groups a little further on are fetched ahead, then the
    /// records those point to, as both lie anywhere in tables past the cache.
    fn addAll(self: *GroupMerge, src: *const GroupSet, ords: []u32) !void {
        if (src.store == .bytes) try self.keysAsBytes();
        const ahead = 2 * keytable.prefetch_ahead;
        for (0..src.len) |i| {
            if (i + ahead < src.len) {
                self.table.prefetch(src.hashAt(i + ahead));
                switch (self.set.store) {
                    .single => {},
                    inline else => |st| self.table.prefetchRecord(src.hashAt(i + keytable.prefetch_ahead), st),
                }
            }
            const ord = try self.add(src, i);
            if (ords.len > 0) ords[i] = ord;
        }
    }

    /// The groups held so far keyed by bytes from here on, under the hashes they have.
    pub fn keysAsBytes(self: *GroupMerge) !void {
        if (self.set.store != .fixed) return;
        const held = try keytable.byBytes(Layout, self.alloc, self.set.store.fixed, self.set.key_kinds, self.set.strs);
        self.set.store = .{ .bytes = held };
    }

    /// Adds group `i` of `src`, returning its ordinal here.
    pub fn add(self: *GroupMerge, src: *const GroupSet, i: usize) !u32 {
        switch (self.set.store) {
            .single => |dst| {
                for (0..self.aggs.len) |j| try dst.layout.merge(self.alloc, dst.tail, src.tail(i), j, self.stays);
                return 0;
            },
            .fixed => |dst| {
                const sr = src.store.fixed.at(i);
                return self.enter(dst, src.store.fixed.hashAt(i), FixedKey{ .vals = sr.keys, .mask = sr.mask.* }, sr.tail, self.own);
            },
            .bytes => |dst| {
                const key = switch (src.store) {
                    .bytes => |st| st.at(i).key.*,
                    .fixed => |st| blk: {
                        const sr = st.at(i);
                        self.key.clearRetainingCapacity();
                        try keytable.KeyBytes.putWords(&self.key, pagecache.process, src.key_kinds, .{ .vals = sr.keys, .mask = sr.mask.* }, src.strs);
                        break :blk self.key.items;
                    },
                    else => unreachable,
                };
                return self.enter(dst, src.hashAt(i), key, src.tail(i), self.own or src.store == .fixed);
            },
            .boxed => |dst| {
                const sr = src.store.boxed.at(i);
                return self.enter(dst, src.store.boxed.hashAt(i), @as([]const Value, sr.keys), sr.tail, self.own);
            },
        }
    }

    /// The slot of the group of `key`, hashed `h`, the state at `tail` merged into it: a
    /// key of words, of bytes, or boxed, as this merge's store has them, which is copied.
    pub fn take(self: *GroupMerge, h: u64, key: anytype, tail: [*]u8) !u32 {
        const dst = switch (@TypeOf(key)) {
            FixedKey => self.set.store.fixed,
            []const u8 => self.set.store.bytes,
            else => self.set.store.boxed,
        };
        return self.enter(dst, h, key, tail, true);
    }

    fn enter(self: *GroupMerge, dst: anytype, h: u64, key: anytype, tail: [*]u8, copy: bool) !u32 {
        const f = try self.find(dst, h, key);
        if (f.found) {
            for (0..self.aggs.len) |j| try dst.payload.merge(self.alloc, dst.at(f.slot).tail, tail, j, self.stays);
            return f.slot;
        }
        const nr = try dst.place(h);
        switch (@TypeOf(key)) {
            FixedKey => {
                for (nr.keys, key.vals) |*o, w| o.* = w;
                nr.mask.* = key.mask;
            },
            []const u8 => nr.key.* = if (copy) try self.alloc.dupe(u8, key) else key,
            else => if (copy) {
                for (nr.keys, key) |*o, v| o.* = try v.own(self.alloc);
            } else @memcpy(nr.keys, key),
        }
        try self.adoptTail(dst.payload, nr.tail, tail, f.slot);
        return f.slot;
    }

    /// The slot `key` has or, when new, reserves for the record the caller pushes.
    fn find(self: *GroupMerge, dst: anytype, h: u64, key: anytype) !struct { slot: u32, found: bool } {
        const f = try self.table.getOrPut(h, key, dst, @intCast(dst.len));
        if (!f.found) self.set.len += 1;
        return .{ .slot = f.slot, .found = f.found };
    }

    /// A new group's aggregate state, copied, with `own` rebuilt in this merge's
    /// allocator so the source set can be freed once merged.
    fn adoptTail(self: *GroupMerge, layout: *const Layout, dst: [*]u8, src: [*]u8, ord: u32) !void {
        const words = layout.empty.len;
        for (@as([*]u64, @ptrCast(@alignCast(dst)))[0..words], @as([*]const u64, @ptrCast(@alignCast(src)))) |*o, w| o.* = w;
        layout.setOrd(dst, ord);
        if (!self.own) return;
        for (layout.kernels, layout.offs, 0..) |k, off, j| {
            const own = k.own orelse continue;
            try own(dst + off, layout.from(j, self.alloc, self.stays));
        }
    }

    /// Adds every DISTINCT aggregate's pairs to the merged states, once.
    pub fn settle(self: *GroupMerge) !void {
        if (self.settled) return;
        self.settled = true;
        const layout = self.set.layoutOf();
        switch (self.set.store) {
            .single => |one| if (self.globals.items.len > 0) try self.settleGlobal(layout, one.tail),
            else => for (self.pairs) |*pp| {
                for (0..pp.parts.len) |p| try pp.apply(p, .{ .groups = &self.set }, layout, self.alloc, self.set.strs);
                pp.deinit();
            },
        }
    }

    const GlobalCtx = struct {
        m: *GroupMerge,
        layout: *const Layout,
        partials: [][*]u8,
        keep: []std.heap.ArenaAllocator,
        errs: []?anyerror,

        fn run(c: *const GlobalCtx, p: usize) void {
            c.part(p) catch |e| {
                c.errs[p] = e;
            };
        }

        fn part(c: *const GlobalCtx, p: usize) !void {
            var arena = std.heap.ArenaAllocator.init(pagecache.process);
            defer arena.deinit();
            const a = arena.allocator();
            for (c.m.globals.items[0].pairs) |*like| {
                var expect: usize = 0;
                for (c.m.globals.items) |src| {
                    for (src.pairs) |*s| if (s.j == like.j) {
                        expect += s.count(p);
                    };
                }
                var u = try Pairs.initLike(a, like, pagecache.process, expect);
                defer u.deinit();
                for (c.m.globals.items) |src| {
                    for (src.pairs) |*s| if (s.j == like.j) try u.absorb(0, s, p, null);
                }
                try u.apply(0, .{ .one = c.partials[p] }, c.layout, c.keep[p].allocator(), c.m.set.strs);
            }
        }
    };

    /// A global aggregate's pairs, each value-hash partition unioned across the sets
    /// into a partial state of its own, the partials then folded in partition order
    /// and what they hold rebuilt in this merge's allocator. A DISTINCT aggregate
    /// whose sets are bits in some lanes and pairs in others has them all turned to
    /// pairs first, since bits partition by value range and pairs by hash.
    fn settleGlobal(self: *GroupMerge, layout: *const Layout, dst: [*]u8) !void {
        const keep = try self.alloc.alloc(std.heap.ArenaAllocator, keytable.parts);
        for (keep) |*k| k.* = std.heap.ArenaAllocator.init(pagecache.process);
        defer for (keep) |*k| k.deinit();
        const partials = try self.alloc.alloc([*]u8, keytable.parts);
        for (partials) |*pt| {
            pt.* = (try self.alloc.alignedAlloc(u8, .of(Value), @max(layout.size, 1))).ptr;
            layout.clear(pt.*);
        }
        for (self.globals.items[0].pairs) |*like| {
            var bits = false;
            var pairs = false;
            for (self.globals.items) |src| for (src.pairs) |*s| if (s.j == like.j) {
                if (s.bits != null) bits = true else pairs = true;
            };
            if (bits and pairs) for (self.globals.items) |src| for (src.pairs) |*s| if (s.j == like.j) try s.toPairs();
        }
        const errs = try self.alloc.alloc(?anyerror, keytable.parts);
        @memset(errs, null);
        const ctx = GlobalCtx{ .m = self, .layout = layout, .partials = partials, .keep = keep, .errs = errs };
        try par.each(self.threads, keytable.parts, &ctx, GlobalCtx.run);
        for (errs) |e| if (e) |err| return err;
        for (partials) |pt| {
            for (self.globals.items[0].pairs) |*pp| try layout.merge(self.alloc, dst, pt, pp.j, false);
        }
        for (self.globals.items[0].pairs) |*pp| {
            const own = layout.kernels[pp.j].own orelse continue;
            try own(dst + layout.offs[pp.j], layout.ctx(pp.j, self.alloc));
        }
    }

    pub fn result(self: *GroupMerge) !GroupSet {
        try self.settle();
        var set = self.set;
        set.table = null;
        set.pairs = &.{};
        return set;
    }
};

/// A type-returning fn, not a `const` type: `std.testing.refAllDeclsRecursive` dives
/// into container-level types, and diving through this `std.HashMap` built a binary
/// that segfaulted at startup under Zig 0.15.2.
pub fn GroupMap() type {
    return std.HashMap([]const Value, usize, keyhash.MultiKeyCtx, std.hash_map.default_max_load_percentage);
}
