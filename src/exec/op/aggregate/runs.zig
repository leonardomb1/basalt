//! A fold of rows whose keys come in order, a group's rows side by side: a row whose keys
//! are those of the row before goes to the group it went to, any other row begins one, and
//! no key is hashed or looked up. What makes that right is checked as the rows come: each
//! key column, among rows alike in the ones before it, only rises or only falls, with its
//! NULLs all first or all last, so that no key comes back. From the first batch that
//! breaks it on, the groups made so far are put in tables and the fold goes on by hash.

const Aggregate = @import("../aggregate.zig").Aggregate;
const Batch = @import("../../batch.zig").Batch;
const BytesStore = Aggregate.BytesStore;
const FixedStore = Aggregate.FixedStore;
const GroupSet = Aggregate.GroupSet;
const GroupTable = Aggregate.GroupTable;
const KeyKind = Aggregate.KeyKind;
const Layout = Aggregate.Layout;
const column = @import("../../column.zig");
const drain = @import("drain.zig");
const keyhash = @import("../../keyhash.zig");
const keytable = @import("../../keytable.zig");
const std = @import("std");
const types = @import("../../../lang/types.zig");

/// The groups of a fold, `in_order` when every key came in order and their records, which
/// follow it, have no hash yet (`hashRecord`).
pub const Folded = struct { set: GroupSet, in_order: bool };

/// The child's rows folded into groups that belong to this aggregate, key `lead` of `by`
/// being the one the rows are ordered by first.
pub fn drainRuns(self: *Aggregate, lead: usize) anyerror!Folded {
    std.debug.assert(self.part_state == null and self.by.len > 0);
    const kinds = (try kindsOf(self)) orelse return .{ .set = try self.drainSet(), .in_order = false };
    return if (std.mem.indexOfScalar(KeyKind, kinds, .strk) == null) fold(FixedStore, self, kinds, lead) else fold(BytesStore, self, kinds, lead);
}

fn kindsOf(self: *Aggregate) !?[]KeyKind {
    if (self.by.len > keyhash.max_fixed_keys) return null;
    const kinds = try self.state.alloc(KeyKind, self.by.len);
    for (self.by, kinds) |ci, *k| k.* = Aggregate.keyKindOf(self.in_schema.fields[ci].ty.kind) orelse return null;
    return kinds;
}

fn fold(comptime Store: type, self: *Aggregate, kinds: []const KeyKind, lead: usize) anyerror!Folded {
    var scratch = std.heap.ArenaAllocator.init(self.gpa);
    defer scratch.deinit();
    const pull = scratch.allocator();
    const layout = try drain.newIn(self.state, try Layout.init(self.state, self.aggs));
    const store = try drain.newIn(self.state, if (Store == FixedStore) Store.init(self.state, self.by.len, layout) else Store.init(self.state, layout));
    const enc = try keytable.Encoder.init(self.state, self.by, kinds);
    const counts_only = drain.countsOnly(self.aggs);
    var order = try Order.init(self, lead);
    defer order.deinit();
    var paired = false;
    errdefer if (paired) drain.dropPairs(self.pairs);
    var tail: [*]u8 = undefined;
    var part: u8 = 0;
    while (try self.child.next(pull)) |b| : (_ = scratch.reset(.retain_capacity)) {
        if (b.len == 0) continue;
        const fresh = try pull.alloc(bool, b.len);
        if (!try order.next(pull, b, fresh)) {
            if (store.len == 0) {
                self.peeked = b;
                return .{ .set = try self.drainSet(), .in_order = false };
            }
            return .{ .set = try byHash(Store, self, enc, layout, store, b, counts_only), .in_order = false };
        }
        if (!paired) try drain.initPairs(self, true);
        paired = true;

        const news = try pull.alloc(u32, b.len);
        var n: usize = 0;
        for (fresh, 0..) |f, r| {
            news[n] = @intCast(r);
            n += @intFromBool(f);
        }
        const tails = try pull.alloc(?[*]u8, b.len);
        const pidx = try pull.alloc(u8, if (layout.ord) b.len else 0);
        const keys = try Keys(Store).of(self, pull, enc, b, news[0..n]);
        var from: usize = 0;
        for (0..n + 1) |k| {
            const to: usize = if (k == n) b.len else news[k];
            for (tails[from..to]) |*t| t.* = tail;
            if (pidx.len > 0) @memset(pidx[from..to], part);
            from = to;
            if (k == n) break;
            const at = store.len;
            const rec = try store.push(0);
            keys.put(rec, k, to);
            layout.setOrd(rec.tail, at);
            if (layout.ord) part = @intCast(keytable.partOf(hashIn(Store, kinds, store, at)));
            tail = rec.tail;
        }
        if (counts_only) drain.countRows(tails, self.aggs.len) else try drain.foldRows(self, pull, b, layout, tails, @as([]const Aggregate.FoldPart(Store), &.{}), pidx);
    }
    var set = GroupSet{
        .store = if (Store == FixedStore) .{ .fixed = store } else .{ .bytes = store },
        .len = store.len,
        .key_kinds = try self.keyKinds(),
        .strs = self.strs,
    };
    if (paired) try drain.applyPairs(self, .{ .groups = &set }, layout);
    return .{ .set = set, .in_order = true };
}

/// The keys of a batch's rows that begin a group, as `Store` holds them.
fn Keys(comptime Store: type) type {
    return if (Store == FixedStore) struct {
        e: keytable.Encoded,

        fn of(self: *Aggregate, pull: std.mem.Allocator, enc: keytable.Encoder, b: Batch, _: []const u32) !@This() {
            return .{ .e = try enc.encode(pull, b.columns, b.len, self.interner(), false) };
        }

        inline fn put(k: *const @This(), rec: FixedStore.Rec, _: usize, r: usize) void {
            @memcpy(rec.keys, k.e.keys[r * k.e.nk ..][0..k.e.nk]);
            rec.mask.* = k.e.mask(r);
        }
    } else struct {
        bytes: keytable.KeyBytes,

        fn of(self: *Aggregate, _: std.mem.Allocator, _: keytable.Encoder, b: Batch, news: []const u32) !@This() {
            return .{ .bytes = try keytable.KeyBytes.encode(self.state, b.columns, self.by, news, news.len) };
        }

        inline fn put(k: *const @This(), rec: anytype, i: usize, _: usize) void {
            rec.key.* = k.bytes.at(i);
        }
    };
}

/// The rest of the fold from batch `b` on, whose keys may have come before, over the groups
/// `store` holds, each with its keys as bytes under their hash.
fn byHash(comptime Store: type, self: *Aggregate, enc: keytable.Encoder, layout: *const Layout, store: *Store, b: Batch, counts_only: bool) !GroupSet {
    const kinds = enc.kinds;
    for (0..store.len) |i| store.setHash(i, hashIn(Store, kinds, store, i));
    const held: *BytesStore = if (Store == BytesStore) store else try keytable.byBytes(Layout, self.state, store, try self.keyKinds(), self.strs);
    const parts = try self.state.alloc(Aggregate.FoldPart(BytesStore), Aggregate.fold_parts);
    var made: usize = 0;
    errdefer drain.dropTables(parts[0..made]);
    for (parts) |*p| {
        p.* = .{ .table = try GroupTable.init(self.gpa, 16), .store = held, .alloc = self.state };
        made += 1;
    }
    for (0..held.len) |i| {
        const h = held.hashAt(i);
        _ = try parts[keytable.partOf(h)].table.getOrPut(h, held.at(i).key.*, held, @intCast(i));
    }
    made = 0;
    var scratch = std.heap.ArenaAllocator.init(self.gpa);
    defer scratch.deinit();
    return (try drain.drainBytes(self, enc, layout, parts, &scratch, b, counts_only))[0];
}

/// Group `i`'s hash worked out from its keys and kept in its record, for a set `drainRuns`
/// left without.
pub fn hashRecord(set: *const GroupSet, i: usize) !void {
    var kinds: [keyhash.max_fixed_keys]KeyKind = undefined;
    for (set.key_kinds, kinds[0..set.key_kinds.len]) |t, *k| k.* = Aggregate.keyKindOf(t).?;
    switch (set.store) {
        .fixed => |st| st.setHash(i, hashIn(FixedStore, kinds[0..set.key_kinds.len], st, i)),
        .bytes => |st| st.setHash(i, hashIn(BytesStore, kinds[0..set.key_kinds.len], st, i)),
        else => unreachable,
    }
}

/// The hash of record `i`'s keys, as `Encoder.hashes` makes it of their row.
fn hashIn(comptime Store: type, kinds: []const KeyKind, store: *const Store, i: usize) u64 {
    const rec = store.at(i);
    if (Store == FixedStore) return keytable.fixedHash(rec.keys, rec.mask.*);
    var words: [keyhash.max_fixed_keys]i64 = undefined;
    var mask: u64 = 0;
    var cells = keytable.KeyBytes.Cells{ .rest = rec.key.* };
    for (kinds, words[0..kinds.len], 0..) |k, *w, j| switch (cells.next(storageOf(k))) {
        .null => {
            w.* = 0;
            mask |= @as(u64, 1) << @intCast(j);
        },
        .word => |x| w.* = x,
        .text => |t| w.* = @bitCast(keytable.strHash(t)),
    };
    return keytable.fixedHash(words[0..kinds.len], mask);
}

fn storageOf(k: KeyKind) column.Tag {
    return switch (k) {
        .i64k => .i64,
        .i32k => .i32,
        .boolk => .b,
        .f64k => .f64,
        .strk => .bytes,
    };
}

/// How the rows' keys follow one another, and the last row met.
const Order = struct {
    /// The key columns, the one the rows are ordered by first ahead of the others.
    cols: []usize,
    ways: []Way,
    /// The last row's keys, a column of one row for each of `cols`.
    last: []column.Column,
    held: std.heap.ArenaAllocator,
    any: bool = false,

    /// Whether a column rises (1) or falls (-1), and has its NULLs first (1) or last (-1),
    /// as told by the rows so far; 0 for not yet.
    const Way = struct { up: i8 = 0, nulls: i8 = 0 };

    fn init(self: *Aggregate, lead: usize) !Order {
        const n = self.by.len;
        const o = Order{ .cols = try self.state.alloc(usize, n), .ways = try self.state.alloc(Way, n), .last = try self.state.alloc(column.Column, n), .held = .init(self.gpa) };
        @memset(o.ways, .{});
        o.cols[0] = self.by[lead];
        var i: usize = 1;
        for (self.by, 0..) |c, k| if (k != lead) {
            o.cols[i] = c;
            i += 1;
        };
        return o;
    }

    fn deinit(o: *Order) void {
        o.held.deinit();
    }

    /// Marks in `fresh` the rows of `b` whose keys are not those of the row before; false
    /// once a key may have come before.
    fn next(o: *Order, a: std.mem.Allocator, b: Batch, fresh: []bool) !bool {
        @memset(fresh, false);
        for (o.cols, o.ways, o.last) |ci, *w, prev| {
            const c = b.columns[ci];
            if (o.any and !fresh[0]) fresh[0] = follows(w, prev, 0, c, 0) orelse return false;
            if (!(if (c.validity.allSet(b.len)) switch (c.data) {
                inline .i64, .i32 => |xs| rising(w, xs[0..b.len], fresh),
                else => each(w, c, fresh),
            } else each(w, c, fresh))) return false;
        }
        if (!o.any) fresh[0] = true;
        o.any = true;
        _ = o.held.reset(.retain_capacity);
        const row = try a.alloc(column.Column, o.cols.len);
        for (row, o.cols) |*r, ci| r.* = try column.slice(a, b.columns[ci], b.len - 1, 1);
        const one = try (Batch{ .schema = b.schema, .columns = row, .len = 1 }).deepCopy(o.held.allocator());
        @memcpy(o.last, one.columns);
        return true;
    }

    /// The rows of whole numbers without a NULL that begin a run, a run of the columns
    /// before ending one of this one's.
    fn rising(w: *Way, xs: anytype, fresh: []bool) bool {
        var up = false;
        var down = false;
        for (fresh[1..], xs[1..], xs[0 .. xs.len - 1]) |*f, x, p| {
            up = up or (x > p and !f.*);
            down = down or (x < p and !f.*);
            f.* = f.* or x != p;
        }
        if (up and down) return false;
        if (up or down) {
            const way: i8 = if (up) 1 else -1;
            if (w.up == -way) return false;
            w.up = way;
        }
        return true;
    }

    fn each(w: *Way, c: column.Column, fresh: []bool) bool {
        for (fresh[1..], 1..) |*f, r| if (!f.*) {
            f.* = follows(w, c, r - 1, c, r) orelse return false;
        };
        return true;
    }

    /// Whether row `j` of `b` holds another key than row `i` of `a`, the row before; null
    /// when it is one the rows, as ordered so far, are past.
    inline fn follows(w: *Way, a: column.Column, i: usize, b: column.Column, j: usize) ?bool {
        const an = !a.validity.get(i);
        const bn = !b.validity.get(j);
        if (an and bn) return false;
        if (an or bn) return if (turns(&w.nulls, if (an) 1 else -1)) null else true;
        const o = compare(a, i, b, j);
        if (o == .eq) return false;
        return if (turns(&w.up, if (o == .lt) 1 else -1)) null else true;
    }

    inline fn turns(way: *i8, now: i8) bool {
        if (way.* == 0) way.* = now;
        return way.* != now;
    }

    inline fn compare(a: column.Column, i: usize, b: column.Column, j: usize) std.math.Order {
        return switch (b.data) {
            .i64 => |ys| std.math.order(a.data.i64[i], ys[j]),
            .i32 => |ys| std.math.order(a.data.i32[i], ys[j]),
            .b => |ys| std.math.order(@intFromBool(a.data.b[i]), @intFromBool(ys[j])),
            .f64 => |ys| floats(a.data.f64[i], ys[j]),
            .bytes => text(a.textAt(i), b.textAt(j)),
            else => unreachable,
        };
    }

    /// As grouped: every NaN alike and past the numbers, and one zero.
    fn floats(x: f64, y: f64) std.math.Order {
        const xn = std.math.isNan(x);
        const yn = std.math.isNan(y);
        if (xn or yn) return std.math.order(@intFromBool(xn), @intFromBool(yn));
        return std.math.order(x, y);
    }

    inline fn text(x: []const u8, y: []const u8) std.math.Order {
        if (x.len == y.len and x.len >= 8) {
            const p = std.mem.readInt(u64, x[0..8], .big);
            const q = std.mem.readInt(u64, y[0..8], .big);
            if (p != q) return if (p < q) .lt else .gt;
        }
        return std.mem.order(u8, x, y);
    }
};

const testing = std.testing;

/// `agg`'s output over `batches`, folded by runs or by hash, its rows as text in order.
fn answer(a: std.mem.Allocator, plan: Aggregate, batches: []const Batch, runs: bool, in_order: ?*bool) ![]const []const u8 {
    var ts = @import("../testing_util.zig").TestSource{ .schema_ = plan.in_schema.*, .batches = batches };
    var scan = @import("../../op.zig").Scan{ .src = ts.src() };
    var agg = plan;
    agg.child = .{ .scan = &scan };
    const got: Folded = if (runs) try agg.drainRuns(0) else .{ .set = try agg.drainSet(), .in_order = false };
    if (in_order) |o| o.* = got.in_order;
    if (got.in_order) for (0..got.set.len) |i| try hashRecord(&got.set, i);
    var merge = try Aggregate.GroupMerge.init(a, &got.set, plan.aggs);
    defer merge.deinit();
    try merge.addSet(&got.set);
    try testing.expectEqual(got.set.len, (try merge.result()).len);
    const b = try agg.emitSets(a, &.{got.set}, null);
    const rows = try a.alloc([]const u8, b.len);
    for (rows, 0..) |*o, r| {
        var line = std.array_list.Managed(u8).init(a);
        for (b.columns) |c| try line.writer().print("{any}|", .{switch (c.getValue(r)) {
            .string => |s| std.hash.Wyhash.hash(0, s),
            .int => |x| @as(u64, @bitCast(x)),
            .float => |x| @as(u64, @bitCast(x)),
            .null => 0xdead,
            else => unreachable,
        }});
        o.* = line.items;
    }
    std.sort.pdq([]const u8, rows, {}, struct {
        fn less(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.less);
    return rows;
}

test "rows folded by runs of their keys make the groups a fold by hash makes, in order throughout or broken at any batch" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int).asNullable();
    const text = types.Type.init(.string).asNullable();
    const float = types.Type.init(.float).asNullable();
    const in_schema = types.Schema{ .fields = &.{ .{ .name = "k", .ty = int }, .{ .name = "t", .ty = text }, .{ .name = "d", .ty = float }, .{ .name = "v", .ty = int } } };
    const ast = @import("../../../lang/ast.zig");
    const v = ast.Expr{ .field = .{ .parts = &.{"v"} } };
    const t = ast.Expr{ .field = .{ .parts = &.{"t"} } };
    const aggs = [_]Aggregate.Agg{
        .{ .func = .count, .arg = null, .ty = int },
        .{ .func = .sum, .arg = &v, .ty = int, .arg_ty = int },
        .{ .func = .min, .arg = &t, .ty = text, .arg_ty = text },
        .{ .func = .count, .arg = &v, .ty = int, .distinct = true, .arg_ty = int },
    };
    var rnd = std.Random.DefaultPrng.init(11);
    const r = rnd.random();
    const per = 50;
    const nb = 12;
    for ([_][]const usize{ &.{0}, &.{1}, &.{2}, &.{ 0, 3 }, &.{ 1, 0 }, &.{ 0, 1, 2 } }) |by| for ([_]usize{ nb, 0, 1, 5, nb - 1 }) |breaks| for ([_]i64{ 1, -1 }) |way| for ([_]u8{ 0, 1, 2 }) |nulls| {
        var batches: [nb]Batch = undefined;
        var k: i64 = 1000;
        for (&batches, 0..) |*b, bi| {
            var bs: [4]column.Builder = undefined;
            for (&bs, in_schema.fields) |*x, f| x.* = column.Builder.init(a, f.ty);
            for (0..per) |i| {
                if (r.uintLessThan(u8, 3) == 0) k += way * r.intRangeAtMost(i64, 1, 2);
                const at = bi * per + i;
                const x = if (bi >= breaks) 1000 + r.intRangeAtMost(i64, -300, 300) else k;
                const none = (nulls == 1 and at < 70) or (nulls == 2 and at > nb * per - 70);
                try bs[0].append(if (none) .null else .{ .int = x });
                try bs[1].append(if (none) .null else .{ .string = try std.fmt.allocPrint(a, "key {d:0>5}", .{@as(u64, @intCast(x))}) });
                try bs[2].append(if (none) .null else .{ .float = if (x == 1003) std.math.nan(f64) else @as(f64, @floatFromInt(x - 1002)) / 8 });
                try bs[3].append(if (at % 9 == 0) .null else .{ .int = r.intRangeLessThan(i64, 0, 4) });
            }
            const cols = try a.alloc(column.Column, 4);
            for (cols, &bs) |*c, *x| c.* = try x.finish();
            b.* = .{ .schema = &in_schema, .columns = cols, .len = per };
        }
        const fields = try a.alloc(types.Schema.Field, by.len + aggs.len);
        for (by, fields[0..by.len]) |ci, *f| f.* = in_schema.fields[ci];
        for (&aggs, fields[by.len..]) |g, *f| f.* = .{ .name = "x", .ty = g.ty };
        const out_schema = types.Schema{ .fields = fields };
        var strs = keytable.StrTable.init(testing.allocator);
        defer strs.deinit();
        const plan = Aggregate{ .child = undefined, .in_schema = &in_schema, .by = by, .aggs = &aggs, .out_schema = &out_schema, .state = a, .gpa = testing.allocator, .strs = &strs };
        var in_order = false;
        const got = try answer(a, plan, &batches, true, &in_order);
        const want = try answer(a, plan, &batches, false, null);
        errdefer std.debug.print("by {any}, broken at batch {d}, way {d}, nulls {d}\n", .{ by, breaks, way, nulls });
        try testing.expectEqual(want.len, got.len);
        for (want, got) |x, y| try testing.expectEqualStrings(x, y);
        if (breaks == nb and by.len == 1 and by[0] != 2) try testing.expect(in_order);
        if (breaks <= 1) try testing.expect(!in_order);
    };
}
