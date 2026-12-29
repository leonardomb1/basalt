//! The groups of every lane by where their key lies. For one whole-number key whose
//! input says how far its values reach (`Common.over`), each value has its state at its
//! own place in one window the lanes share: no key is hashed, compared or stored, no
//! lane keeps groups of its own, and nothing is merged at the end. A lane sorts a batch's
//! rows by the stripe of the window their keys lie in and folds each stripe's under its
//! lock, so rows of keys met in order go whole to one stripe, and rows of keys met at
//! random wait for no other lane as the stripes are many. The window opens once enough
//! rows came that its memory is worth clearing (`ready`); rows folded before, and those
//! with a null key, make groups the ordinary way, which `adopt` then takes in.

const Aggregate = @import("../aggregate.zig").Aggregate;
const Batch = @import("../../batch.zig").Batch;
const FixedStore = Aggregate.FixedStore;
const Layout = Aggregate.Layout;
const Rows = @import("kernel.zig").Rows;
const column = @import("../../column.zig");
const inAggregate = @import("accumulate.zig").inAggregate;
const keytable = @import("../../keytable.zig");
const std = @import("std");
const types = @import("../../../lang/types.zig");

/// The windows opened, for a test to see that one was.
pub var opened: std.atomic.Value(usize) = .init(0);

pub const Common = struct {
    layout: *const Layout,
    base: i64,
    /// The values the window holds, the bits of a value's place below its stripe's
    /// number, and the stripes.
    width: usize,
    shift: std.math.Log2Int(usize),
    stripes: usize,
    states: []align(page) u8 = &.{},
    seen: []u64 = &.{},
    locks: [most_stripes]Stripe = @splat(.{}),
    told: std.atomic.Value(usize) = .init(0),
    open: std.atomic.Value(bool) = .init(false),
    opening: std.Thread.Mutex = .{},

    const page = std.heap.page_size_min;

    pub const most_stripes = 64;

    /// A stripe's lock, on a line of its own, and whether its states are set up.
    const Stripe = struct { lock: std.Thread.Mutex align(std.atomic.cache_line) = .{}, clear: bool = false };

    /// The values a window may span for each row of the input, and for each that came
    /// before it opens.
    const worth = 4;
    const worth_open = 8;

    /// The window over keys from `lo` to `hi` of `rows` rows, of `most` bytes and more
    /// than `least`; null where it would be another size, or the keys lie too far apart.
    pub fn over(layout: *const Layout, lo: i64, hi: i64, rows: usize, least: usize, most: usize) ?Common {
        if (hi < lo) return null;
        const base = @divFloor(@as(i128, lo), 64) * 64;
        const span = @as(i128, hi) - base + 1;
        if (span > @as(i128, rows) * worth or span > std.math.maxInt(usize) / 2 / layout.size) return null;
        const width = std.mem.alignForward(usize, @intCast(span), 64);
        const n = width * layout.size;
        if (n <= least or n > most) return null;
        const each = std.math.ceilPowerOfTwoAssert(usize, @max(64, std.math.divCeil(usize, width, most_stripes) catch unreachable));
        return .{
            .layout = layout,
            .base = std.math.cast(i64, base) orelse return null,
            .width = width,
            .shift = std.math.log2_int(usize, each),
            .stripes = std.math.divCeil(usize, width, each) catch unreachable,
        };
    }

    pub fn deinit(self: *Common) void {
        if (self.states.len > 0) std.heap.page_allocator.rawFree(self.states, .fromByteUnits(page), @returnAddress());
        std.heap.page_allocator.free(self.seen);
        self.states = &.{};
        self.seen = &.{};
    }

    pub fn bytes(self: *const Common) usize {
        return self.width * self.layout.size;
    }

    /// Whether `n` more rows are folded here.
    pub fn ready(self: *Common, n: usize) !bool {
        if (self.open.load(.acquire)) return true;
        if (self.told.fetchAdd(n, .monotonic) + n < self.width / worth_open) return false;
        self.opening.lock();
        defer self.opening.unlock();
        if (self.open.load(.monotonic)) return true;
        const seen = try std.heap.page_allocator.alloc(u64, self.width / 64);
        errdefer std.heap.page_allocator.free(seen);
        @memset(seen, 0);
        const mem = std.heap.page_allocator.rawAlloc(self.bytes(), .fromByteUnits(page), @returnAddress()) orelse return error.OutOfMemory;
        self.states = @alignCast(mem[0..self.bytes()]);
        self.seen = seen;
        if (@import("builtin").is_test) _ = opened.fetchAdd(1, .monotonic);
        self.open.store(true, .release);
        return true;
    }

    /// The place of a key without a null, null where the window does not hold it.
    inline fn place(self: *const Common, key: i64) ?usize {
        const at = @as(u64, @bitCast(key -% self.base));
        return if (at < self.width) @intCast(at) else null;
    }

    /// Takes stripe `s`, its states set up. The window's memory comes as zeros, which is
    /// what most aggregates start from.
    fn hold(self: *Common, s: usize) void {
        self.locks[s].lock.lock();
        if (self.locks[s].clear) return;
        self.locks[s].clear = true;
        if (std.mem.allEqual(u64, self.layout.empty, 0)) return;
        const size = self.layout.size;
        for (s << self.shift..@min(self.width, (s + 1) << self.shift)) |i| self.layout.clear(self.states.ptr + i * size);
    }

    /// Folds `b`, its keys encoded as `e`, but for the rows given back, whose keys the
    /// window does not hold.
    pub fn fold(self: *Common, agg: *Aggregate, a: std.mem.Allocator, e: keytable.Encoded, b_in: Batch, counts_only: bool) !?Batch {
        if (b_in.len == 0) return null;
        var b = b_in;
        var places = try a.alloc(usize, b.len);
        const out = blk: {
            var n: usize = 0;
            if (e.masks.len == 0) {
                for (e.keys[0..b.len], places) |k, *p| {
                    p.* = @intCast(@as(u64, @bitCast(k -% self.base)));
                    n += @intFromBool(p.* >= self.width);
                }
            } else for (e.keys[0..b.len], e.masks[0..b.len], places) |k, m, *p| {
                p.* = if (m == 0) @intCast(@as(u64, @bitCast(k -% self.base))) else std.math.maxInt(usize);
                n += @intFromBool(p.* >= self.width);
            }
            break :blk n;
        };
        var rest: ?Batch = null;
        if (out > 0) {
            const keep = try a.alloc(bool, b.len);
            for (keep, places) |*k, p| k.* = p >= self.width;
            rest = try pickRows(a, b, keep, out);
            if (out == b.len) return rest;
            var n: usize = 0;
            for (keep, places) |*k, p| {
                k.* = !k.*;
                if (k.*) {
                    places[n] = p;
                    n += 1;
                }
            }
            places = places[0..n];
            b = try pickRows(a, b, keep, n);
        }
        try self.foldPlaced(agg, a, places, b, counts_only);
        return rest;
    }

    fn pickRows(a: std.mem.Allocator, b: Batch, keep: []const bool, n: usize) !Batch {
        const cols = try a.alloc(column.Column, b.columns.len);
        try column.gatherColumns(a, b.columns, cols, keep, n);
        return .{ .schema = b.schema, .columns = cols, .len = n };
    }

    /// Folds `b`, row `r` into the state at `places[r]`: its arguments are worked out
    /// over the whole batch and put in the order of the stripes, unless it lies in one.
    fn foldPlaced(self: *Common, agg: *Aggregate, a: std.mem.Allocator, places: []const usize, b: Batch, counts_only: bool) !void {
        var ends: [most_stripes + 1]usize = @splat(0);
        for (places) |p| ends[(p >> self.shift) + 1] += 1;
        const one = ends[(places[0] >> self.shift) + 1] == b.len;
        for (1..ends.len) |s| ends[s] += ends[s - 1];
        const starts = ends;
        const tails = try a.alloc(?[*]u8, b.len);
        const at = try a.alloc(usize, b.len);
        const size = self.layout.size;
        const states = self.states.ptr;
        const order: []usize = if (one) &.{} else try a.alloc(usize, b.len);
        if (one) @memcpy(at, places) else for (places, 0..) |p, r| {
            const i = &ends[p >> self.shift];
            order[i.*] = r;
            at[i.*] = p;
            i.* += 1;
        }
        for (at, tails) |p, *t| {
            const state = states + p * size;
            @prefetch(state, .{ .rw = .write, .locality = 2 });
            t.* = state;
        }
        const args = try a.alloc(?column.Column, self.layout.kernels.len);
        if (!counts_only) for (args, agg.aggs) |*o, x| {
            const c = if (x.arg) |ex| try agg.argColumn(a, x, ex, b) else null;
            o.* = if (c == null or one) c else try column.pick(a, c.?, order);
        };
        const cxs = try a.alloc(Rows, args.len);
        for (cxs, 0..) |*o, j| {
            o.* = .{ .cx = self.layout.ctx(j, agg.state) };
            o.cx.scratch = a;
        }
        const first = places[0] >> self.shift;
        for (0..self.stripes) |k| {
            const s = (first + k) % self.stripes;
            const lo = starts[s];
            const hi = starts[s + 1];
            if (lo == hi) continue;
            self.hold(s);
            defer self.locks[s].lock.unlock();
            for (at[lo..hi]) |p| self.seen[p >> 6] |= @as(u64, 1) << @truncate(p);
            if (counts_only) {
                for (tails[lo..hi]) |t| for (@as([*]i64, @ptrCast(@alignCast(t.?)))[0..args.len]) |*c| {
                    c.* += 1;
                };
                continue;
            }
            for (self.layout.kernels, args, cxs, 0..) |kern, c, rows, j| {
                const part = if (c) |x| if (one) x else try column.slice(a, x, lo, hi - lo) else null;
                kern.foldRows(tails[lo..hi], self.layout.offs[j], part, rows) catch |err| return inAggregate(agg, err);
            }
        }
    }

    /// Takes in the group of record `rec` when the window holds its key.
    pub fn adopt(self: *Common, a: std.mem.Allocator, rec: FixedStore.Rec) !bool {
        if (rec.mask.* != 0) return false;
        const p = self.place(rec.keys[0]) orelse return false;
        const s = p >> self.shift;
        self.hold(s);
        defer self.locks[s].lock.unlock();
        self.seen[p >> 6] |= @as(u64, 1) << @truncate(p);
        for (0..self.layout.kernels.len) |j| try self.layout.merge(a, self.states.ptr + p * self.layout.size, rec.tail, j, false);
        return true;
    }

    /// Stripe `s`'s groups as records of `into`.
    pub fn give(self: *const Common, s: usize, into: *FixedStore) !void {
        const words = self.layout.empty.len;
        const from = s << self.shift;
        const to = @min(self.width, (s + 1) << self.shift);
        for (self.seen[from >> 6 .. to >> 6], from >> 6..) |w, wi| {
            var left = w;
            while (left != 0) : (left &= left - 1) {
                const i = wi * 64 + @ctz(left);
                const key = self.base +% @as(i64, @intCast(i));
                const rec = try into.place(keytable.fixedHash(&.{key}, 0));
                rec.keys[0] = key;
                rec.mask.* = 0;
                const state: [*]const u64 = @ptrCast(@alignCast(self.states.ptr + i * self.layout.size));
                @memcpy(@as([*]u64, @ptrCast(@alignCast(rec.tail)))[0..words], state[0..words]);
            }
        }
    }
};

const test_schema = types.Schema{ .fields = &.{ .{ .name = "k", .ty = types.Type.init(.int).asNullable() }, .{ .name = "v", .ty = types.Type.init(.int) } } };

test "common: lanes folding rows in any order into one window, null keys and those outside it given back, have each key's groups once" {
    const a = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(a);
    defer ar.deinit();
    const m = ar.allocator();
    const int = types.Type.init(.int);
    const arg = try m.create(@import("../../../lang/ast.zig").Expr);
    arg.* = .{ .field = .{ .parts = &.{"v"} } };
    const aggs = [_]Aggregate.Agg{ .{ .func = .count, .arg = null, .ty = int }, .{ .func = .max, .arg = arg, .ty = int, .arg_ty = int }, .{ .func = .sum, .arg = arg, .ty = int, .arg_ty = int } };
    const layout = try Layout.init(m, &aggs);
    try std.testing.expect(Common.over(&layout, 0, 100, 1000, 1 << 20, 1 << 30) == null);
    try std.testing.expect(Common.over(&layout, 0, 1 << 40, 1000, 0, 1 << 30) == null);
    try std.testing.expect(Common.over(&layout, std.math.minInt(i64), std.math.maxInt(i64), 1000, 0, 1 << 30) == null);
    for ([_]i64{ 0, -3000, 1_000_000_007 }) |lo| {
        var w = Common.over(&layout, lo + 5, lo + 5000, 40_000, 0, 1 << 30).?;
        defer w.deinit();
        const Lane = struct {
            w: *Common,
            aggs: []const Aggregate.Agg,
            lo: i64,
            seed: u64,
            rows: usize = 0,
            back: usize = 0,
            sum: i64 = 0,
            failed: ?anyerror = null,

            fn run(l: *@This()) void {
                l.fold() catch |e| {
                    l.failed = e;
                };
            }

            fn fold(l: *@This()) !void {
                var mem = std.heap.ArenaAllocator.init(std.testing.allocator);
                defer mem.deinit();
                const x = mem.allocator();
                var rnd = std.Random.DefaultPrng.init(l.seed);
                const r = rnd.random();
                var agg = Aggregate{ .child = undefined, .in_schema = &test_schema, .by = &.{0}, .aggs = l.aggs, .out_schema = &test_schema, .state = x, .gpa = x };
                const enc = try keytable.Encoder.init(x, &.{0}, &.{.i64k});
                for (0..40) |turn| {
                    var ks = column.Builder.init(x, test_schema.fields[0].ty);
                    var vs = column.Builder.init(x, test_schema.fields[1].ty);
                    const n = 1 + r.uintLessThan(usize, 400);
                    var sum: i64 = 0;
                    for (0..n) |i| {
                        const near: i64 = @intCast(if (turn % 3 == 0) 700 + i / 9 else 5 + r.uintLessThan(usize, 4996));
                        const odd = turn % 5 == 0 and r.uintLessThan(u8, 10) == 0;
                        const v = r.intRangeAtMost(i64, -900, 900);
                        try ks.append(if (odd and i % 2 == 0) .null else .{ .int = l.lo + if (odd) 9_000_000 else near });
                        try vs.append(.{ .int = v });
                        if (!odd) sum += v;
                    }
                    var cols = [_]column.Column{ try ks.finish(), try vs.finish() };
                    const b = Batch{ .schema = &test_schema, .columns = &cols, .len = n };
                    if (!try l.w.ready(n)) continue;
                    var cache: ?*keytable.StrTable = null;
                    var strs: keytable.StrCache = .{};
                    const e = try enc.encode(x, b.columns, n, .{ .table = &cache, .cache = &strs, .alloc = x }, false);
                    const rest = try l.w.fold(&agg, x, e, b, false);
                    if (rest) |o| for (0..o.len) |i| if (o.columns[0].validity.get(i)) try std.testing.expectEqual(l.lo + 9_000_000, o.columns[0].data.i64[i]);
                    l.back += if (rest) |o| o.len else 0;
                    l.rows += n;
                    l.sum += sum;
                }
            }
        };
        var lanes: [4]Lane = undefined;
        var threads: [4]std.Thread = undefined;
        for (&lanes, &threads, 0..) |*l, *t, i| {
            l.* = .{ .w = &w, .aggs = &aggs, .lo = lo, .seed = i };
            t.* = try std.Thread.spawn(.{}, Lane.run, .{l});
        }
        for (threads) |t| t.join();
        var rows: usize = 0;
        var sum: i64 = 0;
        for (lanes) |l| {
            if (l.failed) |e| return e;
            rows += l.rows - l.back;
            sum += l.sum;
        }
        try std.testing.expect(rows > 10_000);
        var seen = std.AutoHashMap(i64, void).init(m);
        for (0..w.stripes) |s| {
            var st = FixedStore.init(m, 1, &layout);
            try w.give(s, &st);
            for (0..st.len) |i| {
                const rec = st.at(i);
                try std.testing.expect(rec.keys[0] >= lo + 5 and rec.keys[0] <= lo + 5000);
                try seen.putNoClobber(rec.keys[0], {});
                const n = (try layout.kernels[0].finish(rec.tail + layout.offs[0], layout.ctx(0, m))).int;
                try std.testing.expect(n > 0);
                try std.testing.expect((try layout.kernels[1].finish(rec.tail + layout.offs[1], layout.ctx(1, m))).int <= 900);
                rows -= @intCast(n);
                sum -= (try layout.kernels[2].finish(rec.tail + layout.offs[2], layout.ctx(2, m))).int;
            }
        }
        try std.testing.expectEqual(@as(usize, 0), rows);
        try std.testing.expectEqual(@as(i64, 0), sum);
    }
}
