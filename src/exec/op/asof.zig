//! ASOF joins (`ASOF [LEFT] JOIN`): each probe (left) row with the one build (right)
//! row of equal `=` keys nearest it by the inequality, or with none.
//!
//! Build. The right side is drained and its keys indexed by the hash join's
//! `JoinIndex`, under the same cap (`max_build`, else `join_build_byte_cap`) and
//! never spilled. Each key's rows form a group, its chain walked once from its first
//! row; with no `=` key the whole side is one group. The groups lie one after
//! another in `rows`, each ascending by the inequality's right value: the rows are
//! sorted by that value once (`sort.sortIdxThreads`, stable, so ties keep build
//! order) and dealt into their groups in that order. A row with a null key or a null
//! value is in no group. A value is one order-preserving word where both sides are
//! of one kind among int, date, time and timestamp, a date against a timestamp (as
//! its midnight's microseconds, a date past a timestamp's range at its end), or
//! numbers a comparison orders as floats (a float against a float or an int); any
//! other pair (a decimal, text) is kept boxed and ordered by `compareValues`.
//!
//! Probe. A row's key finds its group (`JoinIndex.first`) and a binary search in it
//! the match: for `>=` the last value at most the left one, for `>` the last below
//! it, for `<=` the first at least it, for `<` the first above it. Values tied there
//! go to the row latest in build order for `>=` and `>`, the earliest for `<=` and
//! `<`, the build order breaking the tie as a later value would. A left row with a
//! null key or value, or failing the ON's conditions on the left row alone (`gate`),
//! matches nothing. Each probe batch makes one output batch, no larger: an inner
//! join's matched rows, a left join's every row, its right columns null where none
//! matched.

const Batch = @import("../batch.zig").Batch;
const ErrCtx = @import("../op.zig").ErrCtx;
const JoinIndex = join.JoinIndex;
const Op = @import("../op.zig").Op;
const Stats = @import("../op.zig").Stats;
const TestSource = @import("testing_util.zig").TestSource;
const Value = @import("../value.zig").Value;
const Scan = @import("../op.zig").Scan;
const ast = @import("../../lang/ast.zig");
const civil = @import("../../base/civil.zig");
const column = @import("../column.zig");
const compareValues = @import("../eval/support.zig").compareValues;
const driver = @import("../driver.zig");
const eval = @import("../eval.zig");
const failLabel = @import("../op.zig").failLabel;
const floatord = @import("../floatord.zig");
const join = @import("join.zig");
const keytable = @import("../keytable.zig");
const op_mod = @import("../op.zig");
const pagecache = @import("../pagecache.zig");
const par = @import("../par.zig");
const sort = @import("sort.zig");
const std = @import("std");
const testing = std.testing;
const types = @import("../../lang/types.zig");

/// How a column's cell becomes its order-preserving word.
pub const Word = enum {
    /// An int, time or timestamp as itself, a date as its day.
    int,
    date,
    /// A date as its midnight's microseconds, to meet a timestamp.
    date_us,
    float,
    /// An int as a float, to meet a float.
    int_float,

    pub fn of(w: Word, c: column.Column, i: usize) u64 {
        return switch (w) {
            .int => signFlip(c.data.i64[i]),
            .date => signFlip(c.data.i32[i]),
            .date_us => signFlip(civil.dayMicrosChecked(c.data.i32[i]) orelse if (c.data.i32[i] < 0) std.math.minInt(i64) else std.math.maxInt(i64)),
            .float => floatord.orderedBits(c.data.f64[i]),
            .int_float => floatord.orderedBits(@floatFromInt(c.data.i64[i])),
        };
    }
};

fn signFlip(x: i64) u64 {
    return @as(u64, @bitCast(x)) ^ (1 << 63);
}

/// How the inequality's two sides compare: each as a `Word`, or boxed.
pub const Mode = union(enum) {
    words: struct { left: Word, right: Word },
    boxed,

    /// The mode for a left value of kind `l` against a right one of kind `r`.
    pub fn of(l: types.TypeKind, r: types.TypeKind) Mode {
        const w: ?[2]Word = blk: {
            if (l == r and (l == .int or l == .time or l == .timestamp)) break :blk .{ .int, .int };
            if (l == .date and r == .date) break :blk .{ .date, .date };
            if (l == .date and r == .timestamp) break :blk .{ .date_us, .int };
            if (l == .timestamp and r == .date) break :blk .{ .int, .date_us };
            if (l == .float and r == .float) break :blk .{ .float, .float };
            if (l == .int and r == .float) break :blk .{ .int_float, .float };
            if (l == .float and r == .int) break :blk .{ .float, .int_float };
            break :blk null;
        };
        return if (w) |p| .{ .words = .{ .left = p[0], .right = p[1] } } else .boxed;
    }
};

/// The build side grouped by its keys, each group ascending by the inequality's
/// right value. Read-only once made.
pub const Index = struct {
    keys: *JoinIndex,
    /// The group of each row heading its key's chain (every row's, with no key).
    group_of: []const u32,
    /// Where each group starts in `rows`, the next one's start its end.
    starts: []const u32,
    /// The grouped rows, and their values as `mode` keeps them.
    rows: []const u32,
    words: []const u64 = &.{},
    vals: []const Value = &.{},

    pub fn groups(self: *const Index) usize {
        return self.starts.len - 1;
    }
};

const no_group = std.math.maxInt(u32);

pub const AsofJoin = struct {
    stats: Stats = .{},
    probe: Op,
    build: ?Op,
    left_keys: []const usize,
    right_keys: []const usize,
    /// The inequality: its left column, its right one, the comparison as written.
    left_on: usize,
    right_on: usize,
    op: ast.Asof.Op,
    /// `ASOF LEFT JOIN`: a left row matching nothing comes out, its right side null.
    outer: bool,
    /// The ON's conditions on the left row alone, over `left_schema`.
    gate: ?*const ast.Expr = null,
    left_schema: *const types.Schema,
    right_schema: *const types.Schema,
    out_schema: *const types.Schema,
    state: std.mem.Allocator,
    err: ?*ErrCtx = null,
    build_cap: usize = std.math.maxInt(usize),
    threads: usize = 1,

    /// The probe rows pulled per round.
    round_rows: usize = default_round_rows,

    index: ?*Index = null,
    mode: Mode = .boxed,
    probe_enc: ?keytable.Encoder = null,
    probe_mem: ?std.heap.ArenaAllocator = null,
    round: Round = .{},
    failed: ?anyerror = null,

    pub const default_round_rows: usize = 1 << 17;

    /// A round of the probe side: batches pulled up to `round_rows` rows, each copied
    /// into an arena of its own and joined there, up to `threads` at once, its output
    /// kept there until the next round; the outputs are handed out in order.
    const Round = struct {
        ins: std.ArrayListUnmanaged(Batch) = .empty,
        mems: std.ArrayListUnmanaged(std.heap.ArenaAllocator) = .empty,
        outs: std.ArrayListUnmanaged(Batch) = .empty,
        at: usize = 0,
        ended: bool = false,
    };

    /// The right side is read once the left has a row: no left row has no output.
    pub fn next(self: *AsofJoin, _: std.mem.Allocator) anyerror!?Batch {
        const r = &self.round;
        while (true) {
            while (r.at < r.outs.items.len) {
                const b = r.outs.items[r.at];
                r.at += 1;
                if (b.len > 0) return b;
            }
            if (r.ended) {
                self.release();
                return null;
            }
            try self.nextRound();
        }
    }

    /// Frees the round and the pull arena; the index stays, read-only.
    pub fn release(self: *AsofJoin) void {
        self.freeRound();
        if (self.probe_mem) |*m| m.deinit();
        self.probe_mem = null;
    }

    fn freeRound(self: *AsofJoin) void {
        const r = &self.round;
        for (r.mems.items) |*m| m.deinit();
        r.mems.clearRetainingCapacity();
        r.ins.clearRetainingCapacity();
        r.outs.clearRetainingCapacity();
        r.at = 0;
    }

    fn nextRound(self: *AsofJoin) anyerror!void {
        self.freeRound();
        const r = &self.round;
        var rows: usize = 0;
        while (rows < self.round_rows) {
            const b = (try self.probe.next(join.fresh(self.state, &self.probe_mem))) orelse {
                r.ended = true;
                break;
            };
            if (b.len == 0) continue;
            try r.mems.append(self.state, std.heap.ArenaAllocator.init(pagecache.process));
            try r.ins.append(self.state, try b.deepCopy(r.mems.items[r.mems.items.len - 1].allocator()));
            rows += b.len;
        }
        const n = r.ins.items.len;
        if (n == 0) return;
        _ = try self.ensureIndex();
        try r.outs.resize(self.state, n);
        try par.each(self.threads, n, self, joinOne);
        if (self.failed) |e| return e;
    }

    /// Joins the round's batch `i` in its own arena.
    fn joinOne(self: *AsofJoin, i: usize) void {
        const r = &self.round;
        const a = r.mems.items[i].allocator();
        r.outs.items[i] = self.step(a, a, self.index.?, r.ins.items[i]) catch |e| {
            self.failed = e;
            r.outs.items[i] = .{ .schema = self.out_schema, .columns = &.{}, .len = 0 };
            return;
        };
    }

    fn ensureIndex(self: *AsofJoin) anyerror!*Index {
        if (self.index) |ix| return ix;
        const ix = self.makeIndex() catch |e| {
            if (self.err) |ec| ec.set("{s}", .{failLabel(e)});
            return e;
        };
        self.index = ix;
        return ix;
    }

    /// The build side drained and indexed by its keys, then grouped and each group
    /// sorted; the grouping's arrays count against the cap with the rows.
    fn makeIndex(self: *AsofJoin) anyerror!*Index {
        const a = self.state;
        const build = self.build orelse return error.JoinHasNoBuildSide;
        const kinds = try a.alloc(types.TypeKind, self.left_keys.len);
        for (kinds, self.left_keys) |*k, i| k.* = self.left_schema.fields[i].ty.kind;
        const keys = try JoinIndex.createMeeting(a, build, self.right_schema, self.right_keys, kinds, self.build_cap, self.threads);
        const b = keys.build_batch;
        const n = b.len;
        const lt = self.left_schema.fields[self.left_on].ty;
        const rt = self.right_schema.fields[self.right_on].ty;
        self.mode = if (lt.unknown or rt.unknown) .boxed else Mode.of(lt.kind, rt.kind);
        const per_row: usize = 2 * @sizeOf(u32) + @as(usize, if (self.mode == .boxed) @sizeOf(Value) else @sizeOf(u64));
        if (b.heapBytes() + n * per_row > self.build_cap) return error.JoinBuildTooLarge;

        const group_of = try a.alloc(u32, n);
        var ngroups: u32 = 0;
        if (self.right_keys.len == 0) {
            @memset(group_of, 0);
            ngroups = 1;
        } else {
            @memset(group_of, no_group);
            var sl = driver.slices(0, n);
            while (try sl.next()) |s| for (s[0]..s[1]) |r| {
                if (group_of[r] != no_group or !keys.indexed(r)) continue;
                var x: ?usize = r;
                while (x) |row| : (x = keys.chainNext(row)) group_of[row] = ngroups;
                ngroups += 1;
            };
        }

        const vcol = b.columns[self.right_on];
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        const sa = scratch.allocator();
        const order = try sa.alloc(usize, n);
        for (order, 0..) |*o, i| o.* = i;
        if (n > 1) {
            const arr = try sort.KeyArr.prepareThreads(sa, vcol, .{ .idx = self.right_on, .desc = false, .nulls_first = false }, self.threads);
            try sort.sortIdxThreads(sa, order, &.{arr}, self.threads);
        }

        const starts = try a.alloc(u32, ngroups + 1);
        @memset(starts, 0);
        for (group_of, 0..) |g, r| {
            if (g != no_group and vcol.validity.get(r)) starts[g + 1] += 1;
        }
        for (1..starts.len) |g| starts[g] += starts[g - 1];
        const fill = try sa.dupe(u32, starts[0..ngroups]);
        const rows = try a.alloc(u32, starts[ngroups]);
        var sl = driver.slices(0, n);
        while (try sl.next()) |s| for (order[s[0]..s[1]]) |r| {
            const g = group_of[r];
            if (g == no_group or !vcol.validity.get(r)) continue;
            rows[fill[g]] = @intCast(r);
            fill[g] += 1;
        };

        const ix = try a.create(Index);
        ix.* = .{ .keys = keys, .group_of = group_of, .starts = starts, .rows = rows };
        switch (self.mode) {
            .words => |m| {
                const words = try a.alloc(u64, rows.len);
                for (words, rows) |*w, r| w.* = m.right.of(vcol, r);
                ix.words = words;
            },
            .boxed => {
                const vals = try a.alloc(Value, rows.len);
                for (vals, rows) |*v, r| v.* = vcol.getValue(r);
                ix.vals = vals;
            },
        }
        if (self.left_keys.len > 0) self.probe_enc = try keys.probeEncoder(a, self.left_keys);
        return ix;
    }

    /// Probe batch `lb`'s output: each row's match found, then the rows gathered.
    fn step(self: *AsofJoin, out: std.mem.Allocator, pa: std.mem.Allocator, ix: *Index, lb: Batch) anyerror!Batch {
        const n = lb.len;
        const match = try pa.alloc(u32, n);
        @memset(match, 0);
        if (ix.rows.len > 0) try self.findAll(pa, ix, lb, match);
        const build = ix.keys.build_batch;
        if (self.outer) {
            const ridx = try pa.alloc(usize, n);
            const rnull = try pa.alloc(bool, n);
            for (match, ridx, rnull) |m, *r, *nl| {
                r.* = if (m == 0) 0 else m - 1;
                nl.* = m == 0;
            }
            return join.gatherRows(out, self.out_schema, self.left_schema, .left, build, lb, &.{}, ridx, rnull, n, true);
        }
        const lidx = try pa.alloc(usize, n);
        const ridx = try pa.alloc(usize, n);
        var k: usize = 0;
        for (match, 0..) |m, r| if (m != 0) {
            lidx[k] = r;
            ridx[k] = m - 1;
            k += 1;
        };
        return join.gatherRows(out, self.out_schema, self.left_schema, .inner, build, lb, lidx[0..k], ridx[0..k], &.{}, k, k == n);
    }

    /// Each row's match into `match`, as its build row plus one, 0 for none.
    fn findAll(self: *AsofJoin, pa: std.mem.Allocator, ix: *Index, lb: Batch, match: []u32) anyerror!void {
        const n = lb.len;
        const gate: ?column.Column = if (self.gate) |g| eval.evalColumn(pa, g, lb, types.Type.init(.bool)) catch |e| {
            if (self.err) |ec| ec.set("{s}: in the join's ON condition", .{failLabel(e)});
            return e;
        } else null;
        const pr: ?join.Probe = if (self.left_keys.len > 0) try ix.keys.probe(pa, lb, self.left_keys, self.probe_enc) else null;
        const vcol = lb.columns[self.left_on];
        for (match, 0..) |*m, r| {
            if (pr) |p| {
                if (r + 16 < n and !p.miss[r + 16]) ix.keys.prefetch(p.hashes[r + 16]);
                if (r + 8 < n and !p.miss[r + 8]) ix.keys.prefetchRecord(p.hashes[r + 8]);
            }
            if (!vcol.validity.get(r)) continue;
            if (gate) |g| if (!(g.validity.get(r) and g.data.b[r])) continue;
            const g: u32 = if (pr) |p| ix.group_of[ix.keys.first(p, r) orelse continue] else 0;
            const lo = ix.starts[g];
            const hi = ix.starts[g + 1];
            const at = switch (self.mode) {
                .words => |md| pick(u64, ix.words[lo..hi], md.left.of(vcol, r), self.op),
                .boxed => pick(Value, ix.vals[lo..hi], vcol.getValue(r), self.op),
            } orelse continue;
            m.* = ix.rows[lo + at] + 1;
        }
    }
};

/// The position in `keys` (ascending) that `op` picks for left value `v`, or null.
pub fn pick(comptime T: type, keys: []const T, v: T, op: ast.Asof.Op) ?usize {
    return switch (op) {
        .ge => before(bound(T, keys, v, true)),
        .gt => before(bound(T, keys, v, false)),
        .le => within(bound(T, keys, v, false), keys.len),
        .lt => within(bound(T, keys, v, true), keys.len),
    };
}

fn before(i: usize) ?usize {
    return if (i == 0) null else i - 1;
}

fn within(i: usize, len: usize) ?usize {
    return if (i == len) null else i;
}

/// The first index whose key orders after `v` (`above`), or at least `v`. A boxed
/// key that does not compare with `v` counts as after it.
fn bound(comptime T: type, keys: []const T, v: T, above: bool) usize {
    var lo: usize = 0;
    var hi: usize = keys.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        const o: std.math.Order = if (T == u64) std.math.order(keys[mid], v) else compareValues(keys[mid], v) orelse .gt;
        if (if (above) o == .gt else o != .lt) hi = mid else lo = mid + 1;
    }
    return lo;
}

const t_int = types.Type.init(.int).asNullable();

const asof_left_schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = t_int },
    .{ .name = "k", .ty = t_int },
    .{ .name = "t", .ty = t_int },
} };

const asof_right_schema = types.Schema{ .fields = &.{
    .{ .name = "rid", .ty = t_int },
    .{ .name = "k", .ty = t_int },
    .{ .name = "t", .ty = t_int },
} };

const asof_out_schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = t_int },
    .{ .name = "k", .ty = t_int },
    .{ .name = "t", .ty = t_int },
    .{ .name = "rid", .ty = t_int },
    .{ .name = "k_r", .ty = t_int },
    .{ .name = "t_r", .ty = t_int },
} };

const Row = struct { k: ?i64, t: ?i64 };

fn rowBatches(a: std.mem.Allocator, schema: *const types.Schema, rows: []const Row, per: usize) ![]const Batch {
    var out = std.array_list.Managed(Batch).init(a);
    var at: usize = 0;
    while (at < rows.len) : (at += per) {
        const part = rows[at..@min(rows.len, at + per)];
        const ids = try a.alloc(?i64, part.len);
        const ks = try a.alloc(?i64, part.len);
        const ts = try a.alloc(?i64, part.len);
        for (part, ids, ks, ts, at..) |r, *i, *k, *t, n| {
            i.* = @intCast(n);
            k.* = r.k;
            t.* = r.t;
        }
        const cols = try a.alloc(column.Column, 3);
        cols[0] = try column.intColumn(a, ids);
        cols[1] = try column.intColumn(a, ks);
        cols[2] = try column.intColumn(a, ts);
        try out.append(.{ .schema = schema, .columns = cols, .len = part.len });
    }
    return out.items;
}

/// The right row `op` picks for `l` by scanning every row: among those of its key
/// (any, with `keyed` false) and a value, the nearest; a tie goes to the later row
/// for `ge` and `gt`, the earlier for `le` and `lt`.
fn nearest(l: Row, rs: []const Row, op: ast.Asof.Op, keyed: bool) ?usize {
    const lt = l.t orelse return null;
    if (keyed and l.k == null) return null;
    var best: ?usize = null;
    for (rs, 0..) |r, i| {
        const t = r.t orelse continue;
        if (keyed and (r.k == null or r.k.? != l.k.?)) continue;
        const ok = switch (op) {
            .ge => t <= lt,
            .gt => t < lt,
            .le => t >= lt,
            .lt => t > lt,
        };
        if (!ok) continue;
        const b = best orelse {
            best = i;
            continue;
        };
        const bt = rs[b].t.?;
        const better = switch (op) {
            .ge, .gt => t >= bt,
            .le, .lt => t < bt,
        };
        if (better) best = i;
    }
    return best;
}

test "asof: every comparison, inner and left, keyed and not, matches a scan of every right row, at one thread and four, rounds of a few batches" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(11);
    const r = rnd.random();
    const ls = try a.alloc(Row, 300);
    const rs = try a.alloc(Row, 200);
    for (ls) |*x| x.* = .{ .k = if (r.uintLessThan(u8, 20) == 0) null else r.intRangeAtMost(i64, 0, 5), .t = if (r.uintLessThan(u8, 20) == 0) null else r.intRangeAtMost(i64, -20, 60) };
    for (rs) |*x| x.* = .{ .k = if (r.uintLessThan(u8, 20) == 0) null else r.intRangeAtMost(i64, 0, 5), .t = if (r.uintLessThan(u8, 20) == 0) null else r.intRangeAtMost(i64, 0, 40) };
    for ([_]ast.Asof.Op{ .ge, .gt, .le, .lt }) |op| for ([_]bool{ false, true }) |outer| for ([_]bool{ false, true }) |keyed| for ([_]usize{ 1, 4 }) |threads| {
        var lts = TestSource{ .schema_ = asof_left_schema, .batches = try rowBatches(a, &asof_left_schema, ls, 17) };
        var rts = TestSource{ .schema_ = asof_right_schema, .batches = try rowBatches(a, &asof_right_schema, rs, 23) };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var j = AsofJoin{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = if (keyed) &.{1} else &.{},
            .right_keys = if (keyed) &.{1} else &.{},
            .left_on = 2,
            .right_on = 2,
            .op = op,
            .outer = outer,
            .left_schema = &asof_left_schema,
            .right_schema = &asof_right_schema,
            .out_schema = &asof_out_schema,
            .state = a,
            .threads = threads,
            .round_rows = 50,
        };
        const top = Op{ .asof_join = &j };
        defer top.release();
        var next_id: i64 = 0;
        while (try top.next(a)) |b| for (0..b.len) |row| {
            const id = b.columns[0].getValue(row).int;
            if (outer) try testing.expectEqual(next_id, id);
            while (!outer and next_id < id) : (next_id += 1) try testing.expect(nearest(ls[@intCast(next_id)], rs, op, keyed) == null);
            next_id = id + 1;
            const want = nearest(ls[@intCast(id)], rs, op, keyed);
            const got = b.columns[3].getValue(row);
            if (want) |w| try testing.expectEqual(@as(i64, @intCast(w)), got.int) else try testing.expect(got.isNull());
        };
        if (outer) try testing.expectEqual(@as(i64, @intCast(ls.len)), next_id);
        for (ls[@intCast(next_id)..]) |l| try testing.expect(nearest(l, rs, op, keyed) == null);
    };
}

test "asof: the comparison words order as the values compare, a date as its midnight against a timestamp" {
    try testing.expectEqual(Mode{ .words = .{ .left = .date_us, .right = .int } }, Mode.of(.date, .timestamp));
    try testing.expectEqual(Mode{ .words = .{ .left = .int_float, .right = .float } }, Mode.of(.int, .float));
    try testing.expectEqual(Mode.boxed, Mode.of(.int, .decimal));
    try testing.expectEqual(Mode.boxed, Mode.of(.string, .string));
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var dates = try column.Builder.initCapacity(a, types.Type.init(.date), 2);
    try dates.append(.{ .date = -1 });
    try dates.append(.{ .date = 1 });
    const dc = try dates.finish();
    try testing.expectEqual(signFlip(-civil.us_per_day), Word.date_us.of(dc, 0));
    try testing.expect(Word.date_us.of(dc, 0) < signFlip(0));
    try testing.expectEqual(signFlip(civil.us_per_day), Word.date_us.of(dc, 1));
}

test "asof: a tie on the value goes to the last of its rows for >= and >, the first for <= and <" {
    const keys = [_]u64{ 1, 3, 3, 3, 7 };
    try testing.expectEqual(@as(?usize, 3), pick(u64, &keys, 3, .ge));
    try testing.expectEqual(@as(?usize, 3), pick(u64, &keys, 5, .gt));
    try testing.expectEqual(@as(?usize, 1), pick(u64, &keys, 3, .le));
    try testing.expectEqual(@as(?usize, 1), pick(u64, &keys, 2, .lt));
    try testing.expectEqual(@as(?usize, null), pick(u64, &keys, 0, .ge));
    try testing.expectEqual(@as(?usize, null), pick(u64, &keys, 1, .gt));
    try testing.expectEqual(@as(?usize, null), pick(u64, &keys, 8, .le));
    try testing.expectEqual(@as(?usize, null), pick(u64, &keys, 7, .lt));
    const vals = [_]Value{ .{ .string = "a" }, .{ .string = "c" }, .{ .string = "c" } };
    try testing.expectEqual(@as(?usize, 2), pick(Value, &vals, .{ .string = "d" }, .ge));
    try testing.expectEqual(@as(?usize, 1), pick(Value, &vals, .{ .string = "b" }, .le));
}
