//! ASOF joins (`ASOF [LEFT] JOIN`): each probe (left) row with the one build (right)
//! row of equal `=` keys nearest it by the inequality, or with none.
//!
//! Build. The right side is drained and its keys indexed by the hash join's
//! `JoinIndex`, which numbers them (`createNumbered`), under the same cap
//! (`max_build`, else `join_build_byte_cap`) and never spilled. Each key's rows form
//! a group, numbered as its key; with no `=` key the whole side is one group. The
//! groups lie one after another in `rows`, each ascending by the inequality's right
//! value, values tied in build order. The index's parts are grouped on up to
//! `threads` threads, each part holding its keys' every row: its rows counted by key
//! (`Grouping.count`), then dealt into their groups in build order and each group
//! sorted by its words, a tie by row (`ByWord`), or boxed as the sort orders values,
//! a tie by row (`ByKey`); a group past `big_group` rows is sorted on its own after
//! the parts by the parallel sort, which is stable. A part's rows are spread over the
//! whole side, so their words are first written in the parts' order by a pass over
//! the side in its own (`Places`). Walking each key's chain to find its rows had read
//! the side at random, one row after another, on one thread. A row with a null key
//! or a null value is in no group. A value is one order-preserving word where both
//! sides are of one kind among int, date, time and timestamp, a date against a
//! timestamp (as its midnight's microseconds, a date past a timestamp's range at its
//! end), or numbers a comparison orders as floats (a float against a float or an
//! int); any other pair (a decimal, text) is kept boxed and ordered by
//! `compareValues`. A group is sorted by its right side's own order (`sortWord`), as
//! a `Word` can tie values of a kind that do not tie.
//!
//! Probe. A row's key finds its group (`JoinIndex.keyNumber`) and a binary search in
//! it the match: for `>=` the last value at most the left one, for `>` the last below
//! it, for `<=` the first at least it, for `<` the first above it. Values tied there
//! go to the row latest in build order for `>=` and `>`, the earliest for `<=` and
//! `<`, the build order breaking the tie as a later value would. A left row with a
//! null key or value, or failing the ON's conditions on the left row alone (`gate`),
//! matches nothing. The left rows are pulled in rounds, each cut into pieces that
//! the workers join while the caller pulls the next round (`par.Started`), so the
//! read, the join and what takes its output overlap; a round's whole batches had
//! been the work items, and a reader's batch can be a round's half. A piece finds
//! every row's group first, its hash slot read ahead, then where each group lies,
//! then searches, each group's words and rows read a few rows ahead, as the groups
//! are random reads of the whole right side. Each piece makes one output batch, no
//! larger: an inner join's matched rows, a left join's every row, its right columns
//! null where none matched; the outputs come in the left side's order.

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
    /// Where each group starts in `rows`, the next one's start its end: group g holds
    /// the rows of the key `JoinIndex.keyNumber` numbers g, or every row with no key.
    starts: []const u32,
    /// The grouped rows, and their values as `mode` keeps them.
    rows: []const u32,
    words: []const u64 = &.{},
    vals: []const Value = &.{},

    pub fn groups(self: *const Index) usize {
        return self.starts.len - 1;
    }
};

/// A group longer than this is sorted by the parallel sort on its own, after the
/// parts; a shorter one where its part deals it.
const big_group = 1 << 16;

const no_group = std.math.maxInt(u32);

/// The word a right value is sorted by: its own kind's, so values a `Word` would tie
/// (a date past a timestamp's range, ints one float apart) keep their order.
fn sortWord(w: Word, c: column.Column, i: usize) u64 {
    return switch (w) {
        .date_us => Word.date.of(c, i),
        .int_float => Word.int.of(c, i),
        else => w.of(c, i),
    };
}

/// A group's rows by their words, a tie by row: as they start in build order, the
/// order a stable sort by value gives.
const ByWord = struct {
    words: []u64,
    rows: []u32,

    pub fn lessThan(c: ByWord, i: usize, j: usize) bool {
        return c.words[i] < c.words[j] or (c.words[i] == c.words[j] and c.rows[i] < c.rows[j]);
    }

    pub fn swap(c: ByWord, i: usize, j: usize) void {
        std.mem.swap(u64, &c.words[i], &c.words[j]);
        std.mem.swap(u32, &c.rows[i], &c.rows[j]);
    }
};

/// A boxed group's rows as the sort orders their values, a tie by row.
const ByKey = struct {
    arr: *const sort.KeyArr,
    rows: []u32,

    pub fn lessThan(c: ByKey, i: usize, j: usize) bool {
        const o = c.arr.order(c.rows[i], c.rows[j]);
        return if (o != .eq) o == .lt else c.rows[i] < c.rows[j];
    }

    pub fn swap(c: ByKey, i: usize, j: usize) void {
        std.mem.swap(u32, &c.rows[i], &c.rows[j]);
    }
};

/// Each row a numbered index's key holds, its sort word at its place among the
/// index's rows (`JoinIndex.row_places`), the build rows read in order a chunk at a
/// time: the grouping then reads the words part by part, in place.
const Places = struct {
    keys: *const JoinIndex,
    vcol: column.Column,
    w: Word,
    out: []u64,
    nc: usize,

    fn chunk(x: *const Places, c: usize) void {
        const r0, const r1 = par.bounds(x.vcol.len, x.nc, c);
        for (x.keys.row_places[r0..r1], r0..) |at, r| {
            if (at != JoinIndex.no_place) x.out[at] = sortWord(x.w, x.vcol, r);
        }
    }
};

/// The grouping's shared state over a numbered index, a part at a time: its rows with
/// a value counted by key (`count`), then dealt into their groups in build order and
/// each group but a big one sorted (`place`). A part's groups are numbered together
/// and its rows follow the earlier parts', so no two parts write one place.
const Grouping = struct {
    keys: *const JoinIndex,
    vcol: column.Column,
    mode: Mode,
    arr: ?*const sort.KeyArr,
    /// In words mode, each of the index's rows' sort word (`Places`).
    placed: []const u64 = &.{},
    starts: []u32,
    ends: []u32,
    /// A part's rows with a value, then where its rows start.
    totals: []u32,
    rows: []u32 = &.{},
    words: []u64 = &.{},
    failed: ?anyerror = null,

    fn count(g: *Grouping, p: usize) void {
        const np = g.keys.numberedPart(p);
        const cnt = g.starts[np.base..][0..np.count];
        @memset(cnt, 0);
        var total: u32 = 0;
        for (np.rows, np.keys, 0..) |r, k, i| {
            driver.atStep(i) catch |e| {
                g.failed = e;
                return;
            };
            if (!g.vcol.validity.get(r)) continue;
            cnt[k] += 1;
            total += 1;
        }
        g.totals[p] = total;
    }

    fn place(g: *Grouping, p: usize) void {
        g.deal(p) catch |e| {
            g.failed = e;
        };
    }

    fn deal(g: *Grouping, p: usize) !void {
        const np = g.keys.numberedPart(p);
        const st = g.starts[np.base..][0..np.count];
        const at = g.ends[np.base..][0..np.count];
        var off = g.totals[p];
        for (st, at) |*s, *e| {
            const c = s.*;
            s.* = off;
            e.* = off;
            off += c;
        }
        for (np.rows, np.keys, 0..) |r, k, i| {
            try driver.atStep(i);
            if (!g.vcol.validity.get(r)) continue;
            const pos = at[k];
            at[k] = pos + 1;
            g.rows[pos] = r;
            if (g.mode == .words) g.words[pos] = g.placed[np.at + i];
        }
        for (st, at, 0..) |lo, hi, i| {
            try driver.atStep(i);
            if (hi - lo <= big_group) g.sortSmall(lo, hi);
        }
    }

    /// Rows `lo..hi`, one group dealt in build order, sorted by value where their part
    /// deals them, their words then the inequality's.
    fn sortSmall(g: *const Grouping, lo: usize, hi: usize) void {
        if (hi - lo < 2) return;
        switch (g.mode) {
            .words => |m| {
                std.sort.pdqContext(lo, hi, ByWord{ .words = g.words, .rows = g.rows });
                if (m.right != .date_us and m.right != .int_float) return;
                for (g.words[lo..hi], g.rows[lo..hi]) |*w, r| w.* = m.right.of(g.vcol, r);
            },
            .boxed => std.sort.pdqContext(lo, hi, ByKey{ .arr = g.arr.?, .rows = g.rows }),
        }
    }
};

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

    /// The probe rows pulled per round, and the most a piece of a round joins.
    round_rows: usize = default_round_rows,
    piece_rows: usize = default_piece_rows,

    index: ?*Index = null,
    mode: Mode = .boxed,
    probe_enc: ?keytable.Encoder = null,
    probe_mem: ?std.heap.ArenaAllocator = null,
    /// The round handed out (`cur`) and the other, joining on the workers (`working`)
    /// or the next to be pulled.
    rounds: [2]Round = .{ .{}, .{} },
    cur: usize = 0,
    probe_ended: bool = false,
    pass: Pass = undefined,
    work: Work = undefined,
    working: bool = false,
    failed: ?anyerror = null,

    pub const default_round_rows: usize = 1 << 18;
    pub const default_piece_rows: usize = 1 << 14;

    /// A round of the probe side: batches pulled up to `round_rows` rows, each copied
    /// into an arena of its own and cut into pieces of up to `piece_rows` rows, each
    /// piece joined in an arena of its own, its output kept there until the round is
    /// spent; the outputs are handed out in order. The arenas are reset when the round
    /// is, kept for the next.
    const Round = struct {
        in_mems: std.ArrayListUnmanaged(std.heap.ArenaAllocator) = .empty,
        ins: std.ArrayListUnmanaged(Batch) = .empty,
        pieces: std.ArrayListUnmanaged(Piece) = .empty,
        piece_mems: std.ArrayListUnmanaged(std.heap.ArenaAllocator) = .empty,
        outs: std.ArrayListUnmanaged(Batch) = .empty,
        at: usize = 0,

        fn reset(r: *Round) void {
            for (r.in_mems.items) |*m| _ = m.reset(.retain_capacity);
            for (r.piece_mems.items) |*m| _ = m.reset(.retain_capacity);
            r.ins.clearRetainingCapacity();
            r.pieces.clearRetainingCapacity();
            r.outs.clearRetainingCapacity();
            r.at = 0;
        }

        fn deinit(r: *Round) void {
            r.reset();
            for (r.in_mems.items) |*m| m.deinit();
            for (r.piece_mems.items) |*m| m.deinit();
            r.in_mems.clearRetainingCapacity();
            r.piece_mems.clearRetainingCapacity();
        }
    };

    /// Rows `lo..lo + n` of the round's batch `batch`.
    const Piece = struct { batch: usize, lo: usize, n: usize };

    /// A round's pieces, each joined once by whichever worker takes it.
    const Pass = struct {
        join: *AsofJoin,
        round: *Round,

        fn one(p: *const Pass, i: usize) void {
            p.join.joinOne(p.round, i);
        }
    };

    const Work = par.Started(*const Pass, Pass.one);

    /// The right side is read once the left has a row: no left row has no output. A
    /// batch is handed out copied into `arena`, as every operator's is, since its piece's
    /// arena is reset with its round while a caller holding its input (a join's build
    /// side, a breaker) still reads it.
    pub fn next(self: *AsofJoin, arena: std.mem.Allocator) anyerror!?Batch {
        while (true) {
            const r = &self.rounds[self.cur];
            while (r.at < r.outs.items.len) {
                const b = r.outs.items[r.at];
                r.at += 1;
                if (b.len > 0) return try b.deepCopy(arena);
            }
            if (self.probe_ended and !self.working) {
                self.release();
                return null;
            }
            try self.advance();
        }
    }

    /// Frees the rounds and the pull arena, once a join started is done; the index
    /// stays, read-only.
    pub fn release(self: *AsofJoin) void {
        self.settle() catch {};
        for (&self.rounds) |*r| r.deinit();
        if (self.probe_mem) |*m| m.deinit();
        self.probe_mem = null;
    }

    /// The round handed out is spent: the next is pulled into its arenas while the
    /// other round joins on the workers, the caller then takes that join's last pieces,
    /// that round is handed out next and the pulled one starts joining.
    fn advance(self: *AsofJoin) anyerror!void {
        errdefer self.settle() catch {};
        const spent = &self.rounds[self.cur];
        spent.reset();
        if (!self.probe_ended) try self.pull(spent);
        try self.settle();
        self.cur = 1 - self.cur;
        const n = spent.pieces.items.len;
        if (n == 0) return;
        _ = try self.ensureIndex();
        while (spent.piece_mems.items.len < n) try spent.piece_mems.append(self.state, std.heap.ArenaAllocator.init(pagecache.process));
        try spent.outs.resize(self.state, n);
        self.pass = .{ .join = self, .round = spent };
        self.work = .{ .ctx = &self.pass, .count = n };
        self.working = true;
        self.work.start(self.threads);
    }

    /// The started join finished, the caller taking the pieces no worker has.
    fn settle(self: *AsofJoin) anyerror!void {
        if (!self.working) return;
        self.working = false;
        try self.work.finish();
        if (self.failed) |e| return e;
    }

    /// Probe batches pulled into `r` up to `round_rows` rows, each copied into an arena
    /// of its own and cut into pieces.
    fn pull(self: *AsofJoin, r: *Round) anyerror!void {
        const per = @max(self.piece_rows, 1);
        var rows: usize = 0;
        while (rows < self.round_rows) {
            const b = (try self.probe.next(join.fresh(self.state, &self.probe_mem))) orelse {
                self.probe_ended = true;
                return;
            };
            if (b.len == 0) continue;
            const i = r.ins.items.len;
            if (i == r.in_mems.items.len) try r.in_mems.append(self.state, std.heap.ArenaAllocator.init(pagecache.process));
            try r.ins.append(self.state, try b.deepCopy(r.in_mems.items[i].allocator()));
            var lo: usize = 0;
            while (lo < b.len) : (lo += per) try r.pieces.append(self.state, .{ .batch = i, .lo = lo, .n = @min(per, b.len - lo) });
            rows += b.len;
        }
    }

    /// Joins round `r`'s piece `i` in its own arena.
    fn joinOne(self: *AsofJoin, r: *Round, i: usize) void {
        r.outs.items[i] = self.joinPiece(r, i) catch |e| {
            self.failed = e;
            r.outs.items[i] = .{ .schema = self.out_schema, .columns = &.{}, .len = 0 };
            return;
        };
    }

    fn joinPiece(self: *AsofJoin, r: *Round, i: usize) anyerror!Batch {
        const pc = r.pieces.items[i];
        const a = r.piece_mems.items[i].allocator();
        const b = r.ins.items[pc.batch];
        const lb = if (pc.n == b.len) b else try b.slice(a, pc.lo, pc.n);
        return self.step(a, a, self.index.?, lb);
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

    /// The build side drained and indexed by its keys, numbered, then grouped and each
    /// group sorted; the grouping's arrays count against the cap with the rows.
    fn makeIndex(self: *AsofJoin) anyerror!*Index {
        const a = self.state;
        const build = self.build orelse return error.JoinHasNoBuildSide;
        const kinds = try a.alloc(types.TypeKind, self.left_keys.len);
        for (kinds, self.left_keys) |*k, i| k.* = self.left_schema.fields[i].ty.kind;
        const keyed = self.right_keys.len > 0;
        const keys = if (keyed)
            try JoinIndex.createNumbered(a, build, self.right_schema, self.right_keys, .{ .kinds = kinds }, self.build_cap, self.threads)
        else
            try JoinIndex.createMeeting(a, build, self.right_schema, self.right_keys, .{ .kinds = kinds }, self.build_cap, self.threads);
        const b = keys.build_batch;
        const n = b.len;
        const lt = self.left_schema.fields[self.left_on].ty;
        const rt = self.right_schema.fields[self.right_on].ty;
        self.mode = if (lt.unknown or rt.unknown) .boxed else Mode.of(lt.kind, rt.kind);
        const per_row: usize = 2 * @sizeOf(u32) + @as(usize, if (self.mode == .boxed) @sizeOf(Value) else @sizeOf(u64));
        if (b.heapBytes() + n * per_row > self.build_cap) return error.JoinBuildTooLarge;

        const vcol = b.columns[self.right_on];
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        const sa = scratch.allocator();
        const key: sort.Sort.Key = .{ .idx = self.right_on, .desc = false, .nulls_first = false };
        var arr: ?sort.KeyArr = if (self.mode == .boxed) try sort.KeyArr.prepareThreads(sa, vcol, key, self.threads) else null;
        const ngroups: usize = if (keyed) keys.key_count else 1;
        const starts = try a.alloc(u32, ngroups + 1);
        var g = Grouping{ .keys = keys, .vcol = vcol, .mode = self.mode, .arr = if (arr) |*x| x else null, .starts = starts, .ends = &.{}, .totals = &.{} };
        if (keyed) {
            const np = keys.numberedParts();
            g.totals = try sa.alloc(u32, np);
            g.ends = try sa.alloc(u32, ngroups);
            try par.each(self.threads, np, &g, Grouping.count);
            if (g.failed) |e| return e;
            var off: u32 = 0;
            for (g.totals) |*t| {
                const c = t.*;
                t.* = off;
                off += c;
            }
            starts[ngroups] = off;
            g.rows = try a.alloc(u32, off);
            if (self.mode == .words) {
                g.words = try a.alloc(u64, off);
                const placed = try sa.alloc(u64, keys.part_rows.len);
                const pl = Places{ .keys = keys, .vcol = vcol, .w = self.mode.words.right, .out = placed, .nc = par.chunks(n, 1 << 16) };
                try par.each(self.threads, pl.nc, &pl, Places.chunk);
                g.placed = placed;
            }
            try par.each(self.threads, np, &g, Grouping.place);
            if (g.failed) |e| return e;
        } else {
            var valid: u32 = 0;
            for (0..n) |r| valid += @intFromBool(vcol.validity.get(r));
            g.rows = try a.alloc(u32, valid);
            if (self.mode == .words) g.words = try a.alloc(u64, valid);
            var at: usize = 0;
            var sl = driver.slices(0, n);
            while (try sl.next()) |s| for (s[0]..s[1]) |r| {
                if (!vcol.validity.get(r)) continue;
                g.rows[at] = @intCast(r);
                if (self.mode == .words) g.words[at] = sortWord(self.mode.words.right, vcol, r);
                at += 1;
            };
            starts[0] = 0;
            starts[1] = valid;
            if (valid <= big_group) g.sortSmall(0, valid);
        }
        for (starts[0..ngroups], starts[1..]) |lo, hi| {
            if (hi - lo <= big_group) continue;
            const x = arr orelse blk: {
                arr = try sort.KeyArr.prepareThreads(sa, vcol, key, self.threads);
                break :blk arr.?;
            };
            const idx = try sa.alloc(usize, hi - lo);
            for (idx, g.rows[lo..hi]) |*o, r| o.* = r;
            try sort.sortIdxThreads(sa, idx, &.{x}, self.threads);
            for (g.rows[lo..hi], idx) |*r, o| r.* = @intCast(o);
            if (self.mode == .words) for (g.words[lo..hi], g.rows[lo..hi]) |*w, r| {
                w.* = self.mode.words.right.of(vcol, r);
            };
        }

        const ix = try a.create(Index);
        ix.* = .{ .keys = keys, .starts = starts, .rows = g.rows, .words = g.words };
        if (self.mode == .boxed) {
            const vals = try a.alloc(Value, g.rows.len);
            var sl = driver.slices(0, vals.len);
            while (try sl.next()) |s| for (vals[s[0]..s[1]], g.rows[s[0]..s[1]]) |*v, r| {
                v.* = vcol.getValue(r);
            };
            ix.vals = vals;
        }
        if (keyed) self.probe_enc = try keys.probeEncoder(a, self.left_keys);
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

    /// Each row's match into `match`, as its build row plus one, 0 for none: first
    /// every row's group, its hash slot read a few rows ahead, then where each group
    /// lies, read ahead alike, then each row's search in its group, the group's values
    /// and rows read ahead.
    fn findAll(self: *AsofJoin, pa: std.mem.Allocator, ix: *Index, lb: Batch, match: []u32) anyerror!void {
        const n = lb.len;
        const gate: ?column.Column = if (self.gate) |g| eval.evalColumn(pa, g, lb, types.Type.init(.bool)) catch |e| {
            if (self.err) |ec| ec.set("{s}: in the join's ON condition", .{failLabel(e)});
            return e;
        } else null;
        const pr: ?join.Probe = if (self.left_keys.len > 0) try ix.keys.probe(pa, lb, self.left_keys, self.probe_enc) else null;
        const vcol = lb.columns[self.left_on];
        const groups = try pa.alloc(u32, n);
        for (groups, 0..) |*g, r| {
            if (pr) |p| {
                if (r + 16 < n and !p.miss[r + 16]) ix.keys.prefetch(p.hashes[r + 16]);
                if (r + 8 < n and !p.miss[r + 8]) ix.keys.prefetchRecord(p.hashes[r + 8]);
            }
            g.* = no_group;
            if (!vcol.validity.get(r)) continue;
            if (gate) |gc| if (!(gc.validity.get(r) and gc.data.b[r])) continue;
            g.* = if (pr) |p| ix.keys.keyNumber(p, r) orelse continue else 0;
        }
        const los = try pa.alloc(u32, n);
        const lens = try pa.alloc(u32, n);
        for (los, lens, groups, 0..) |*lo, *len, g, r| {
            if (r + 16 < n and groups[r + 16] != no_group) @prefetch(&ix.starts[groups[r + 16]], .{});
            len.* = 0;
            if (g == no_group) continue;
            lo.* = ix.starts[g];
            len.* = ix.starts[g + 1] - lo.*;
        }
        for (match, los, lens, 0..) |*m, lo, len, r| {
            if (r + search_ahead < n) {
                const alo = los[r + search_ahead];
                const alen = lens[r + search_ahead];
                switch (self.mode) {
                    .words => prefetchSpan(u64, ix.words, alo, alen),
                    .boxed => prefetchSpan(Value, ix.vals, alo, alen),
                }
                prefetchSpan(u32, ix.rows, alo, alen);
            }
            if (len == 0) continue;
            const at = switch (self.mode) {
                .words => |md| pick(u64, ix.words[lo..][0..len], md.left.of(vcol, r), self.op),
                .boxed => pick(Value, ix.vals[lo..][0..len], vcol.getValue(r), self.op),
            } orelse continue;
            m.* = ix.rows[lo + at] + 1;
        }
    }

    /// How many rows ahead a search reads its group.
    const search_ahead = 16;
};

/// Reads up to four cache lines of `items[lo..lo + len]` ahead: every line of a short
/// group, the first steps of a long one's binary search.
fn prefetchSpan(comptime T: type, items: []const T, lo: usize, len: usize) void {
    const step = @max(len / 4, 64 / @sizeOf(T));
    var i: usize = 0;
    while (i < len and i < 4 * step) : (i += step) @prefetch(&items[lo + i], .{});
}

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
/// key that does not compare with `v` counts as after it. Words halve the range
/// without a branch on the comparison, which a random value would mispredict.
fn bound(comptime T: type, keys: []const T, v: T, above: bool) usize {
    if (T == u64) {
        if (keys.len == 0) return 0;
        var base: usize = 0;
        var n = keys.len;
        while (n > 1) {
            const half = n / 2;
            const k = keys[base + half - 1];
            base += if (if (above) k <= v else k < v) half else 0;
            n -= half;
        }
        const k = keys[base];
        return base + @intFromBool(if (above) k <= v else k < v);
    }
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

test "asof: batches held by the caller, as a join's build side holds them, still read right once later rounds reuse the arenas and the join has ended" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(29);
    const r = rnd.random();
    const ls = try a.alloc(Row, 300);
    const rs = try a.alloc(Row, 120);
    for (ls) |*x| x.* = .{ .k = r.intRangeAtMost(i64, 0, 5), .t = r.intRangeAtMost(i64, -20, 60) };
    for (rs) |*x| x.* = .{ .k = r.intRangeAtMost(i64, 0, 5), .t = r.intRangeAtMost(i64, 0, 40) };
    for ([_]usize{ 1, 4 }) |threads| {
        var lts = TestSource{ .schema_ = asof_left_schema, .batches = try rowBatches(a, &asof_left_schema, ls, 17) };
        var rts = TestSource{ .schema_ = asof_right_schema, .batches = try rowBatches(a, &asof_right_schema, rs, 23) };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var j = AsofJoin{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{1},
            .right_keys = &.{1},
            .left_on = 2,
            .right_on = 2,
            .op = .ge,
            .outer = true,
            .left_schema = &asof_left_schema,
            .right_schema = &asof_right_schema,
            .out_schema = &asof_out_schema,
            .state = a,
            .threads = threads,
            .round_rows = 20,
            .piece_rows = 8,
        };
        const top = Op{ .asof_join = &j };
        var held = std.array_list.Managed(Batch).init(a);
        while (try top.next(a)) |b| try held.append(b);
        top.release();
        var id: i64 = 0;
        for (held.items) |b| for (0..b.len) |row| {
            try testing.expectEqual(id, b.columns[0].getValue(row).int);
            const want = nearest(ls[@intCast(id)], rs, .ge, true);
            const got = b.columns[3].getValue(row);
            if (want) |w| try testing.expectEqual(@as(i64, @intCast(w)), got.int) else try testing.expect(got.isNull());
            id += 1;
        };
        try testing.expectEqual(@as(i64, @intCast(ls.len)), id);
    }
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

test "asof: the branchless search picks what a comparison of every key picks, at every length" {
    var rnd = std.Random.DefaultPrng.init(5);
    const r = rnd.random();
    var keys: [40]u64 = undefined;
    for (0..keys.len + 1) |len| for (0..20) |_| {
        for (keys[0..len]) |*k| k.* = r.uintLessThan(u64, 12);
        std.mem.sort(u64, keys[0..len], {}, std.sort.asc(u64));
        const v = r.uintLessThan(u64, 14);
        var lo: usize = 0;
        while (lo < len and keys[lo] < v) lo += 1;
        var hi: usize = lo;
        while (hi < len and keys[hi] <= v) hi += 1;
        try testing.expectEqual(lo, bound(u64, keys[0..len], v, false));
        try testing.expectEqual(hi, bound(u64, keys[0..len], v, true));
    };
}

/// A test row: up to two `=` keys and the inequality's value.
const VRow = struct { k: [2]Value = .{ .null, .null }, t: Value };

/// A side's schema: an `id`, `nk` keys of `key_ty` and the value of `t_ty`.
fn sideSchema(a: std.mem.Allocator, key_ty: [2]types.Type, nk: usize, t_ty: types.Type) !*types.Schema {
    const fields = try a.alloc(types.Schema.Field, nk + 2);
    fields[0] = .{ .name = "id", .ty = t_int };
    for (fields[1 .. nk + 1], key_ty[0..nk]) |*f, ty| f.* = .{ .name = "k", .ty = ty.asNullable() };
    fields[nk + 1] = .{ .name = "t", .ty = t_ty.asNullable() };
    const s = try a.create(types.Schema);
    s.* = .{ .fields = fields };
    return s;
}

/// `rows` as batches of `per` rows over `schema`, each row's id its place.
fn vBatches(a: std.mem.Allocator, schema: *const types.Schema, rows: []const VRow, per: usize) ![]const Batch {
    const nk = schema.fields.len - 2;
    var out = std.array_list.Managed(Batch).init(a);
    var at: usize = 0;
    while (at < rows.len) : (at += per) {
        const part = rows[at..@min(rows.len, at + per)];
        const cols = try a.alloc(column.Column, nk + 2);
        for (cols, schema.fields, 0..) |*c, f, ci| {
            var b = try column.Builder.initCapacity(a, f.ty, part.len);
            for (part, at..) |row, id| try b.append(if (ci == 0) Value{ .int = @intCast(id) } else if (ci <= nk) row.k[ci - 1] else row.t);
            c.* = try b.finish();
        }
        try out.append(.{ .schema = schema, .columns = cols, .len = part.len });
    }
    return out.items;
}

/// The right row `op` picks for `l` by scanning every row of `rs`, values and keys
/// compared as the engine compares them: among the rows of equal keys with a value,
/// the nearest, a tie going to the later row for `ge` and `gt`, the earlier for `le`
/// and `lt`.
fn nearestV(l: VRow, rs: []const VRow, nk: usize, op: ast.Asof.Op) ?usize {
    if (l.t == .null) return null;
    for (l.k[0..nk]) |k| if (k == .null) return null;
    var best: ?usize = null;
    for (rs, 0..) |r, i| {
        if (r.t == .null) continue;
        const same = for (l.k[0..nk], r.k[0..nk]) |x, y| {
            if (y == .null or compareValues(x, y) != .eq) break false;
        } else true;
        if (!same) continue;
        const o = compareValues(r.t, l.t).?;
        const ok = switch (op) {
            .ge => o != .gt,
            .gt => o == .lt,
            .le => o != .lt,
            .lt => o == .gt,
        };
        if (!ok) continue;
        const b = best orelse {
            best = i;
            continue;
        };
        const c = compareValues(r.t, rs[b].t).?;
        const better = switch (op) {
            .ge, .gt => c != .lt,
            .le, .lt => c == .lt,
        };
        if (better) best = i;
    }
    return best;
}

/// A join of `ls` against `rs` to check against `nearestV`.
const Case = struct {
    nk: usize,
    key_ty: [2]types.Type = .{ types.Type.init(.int), types.Type.init(.int) },
    lt: types.Type,
    rt: types.Type,
    ls: []const VRow,
    rs: []const VRow,
    threads: usize = 4,
    round_rows: usize = 40,
    piece_rows: usize = 16,
    lper: usize = 50,
    rper: usize = 700,
};

fn checkAsof(a: std.mem.Allocator, c: Case, op: ast.Asof.Op, outer: bool) !void {
    const lsch = try sideSchema(a, c.key_ty, c.nk, c.lt);
    const rsch = try sideSchema(a, c.key_ty, c.nk, c.rt);
    const out = try a.create(types.Schema);
    out.* = .{ .fields = try std.mem.concat(a, types.Schema.Field, &.{ lsch.fields, rsch.fields }) };
    var lts = TestSource{ .schema_ = lsch.*, .batches = try vBatches(a, lsch, c.ls, c.lper) };
    var rts = TestSource{ .schema_ = rsch.*, .batches = try vBatches(a, rsch, c.rs, c.rper) };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    const keys = [_]usize{ 1, 2 };
    var j = AsofJoin{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = keys[0..c.nk],
        .right_keys = keys[0..c.nk],
        .left_on = c.nk + 1,
        .right_on = c.nk + 1,
        .op = op,
        .outer = outer,
        .left_schema = lsch,
        .right_schema = rsch,
        .out_schema = out,
        .state = a,
        .threads = c.threads,
        .round_rows = c.round_rows,
        .piece_rows = c.piece_rows,
    };
    const top = Op{ .asof_join = &j };
    defer top.release();
    const rid = lsch.fields.len;
    var next_id: usize = 0;
    while (try top.next(a)) |b| for (0..b.len) |row| {
        const id: usize = @intCast(b.columns[0].getValue(row).int);
        if (outer) try testing.expectEqual(next_id, id);
        while (next_id < id) : (next_id += 1) try testing.expect(nearestV(c.ls[next_id], c.rs, c.nk, op) == null);
        next_id = id + 1;
        const want = nearestV(c.ls[id], c.rs, c.nk, op);
        const got = b.columns[rid].getValue(row);
        if (want) |w| try testing.expectEqual(@as(i64, @intCast(w)), got.int) else try testing.expect(got.isNull());
    };
    if (outer) try testing.expectEqual(c.ls.len, next_id);
    for (c.ls[next_id..]) |l| try testing.expect(nearestV(l, c.rs, c.nk, op) == null);
}

/// Each comparison once, inner and left in turn.
fn checkEveryOp(a: std.mem.Allocator, c: Case) !void {
    for ([_]ast.Asof.Op{ .ge, .gt, .le, .lt }, 0..) |op, i| try checkAsof(a, c, op, i % 2 == 1);
}

fn sometimesNull(r: std.Random, v: Value) Value {
    return if (r.uintLessThan(u8, 20) == 0) .null else v;
}

test "asof: past the parallel index's size, a key holding more rows than one part deals, its ties, two keys, and no key" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(23);
    const r = rnd.random();
    const rs = try a.alloc(VRow, 80_000);
    for (rs, 0..) |*x, i| {
        const big = i % 10 != 0;
        const k: i64 = if (big) 0 else r.intRangeAtMost(i64, 1, 400);
        x.* = .{
            .k = .{ if (big or r.uintLessThan(u8, 30) != 0) Value{ .int = k } else .null, .{ .string = if (@mod(k, 3) == 0) "a" else "b" } },
            .t = if (big) .{ .int = r.intRangeAtMost(i64, 0, 2000) } else sometimesNull(r, .{ .int = r.intRangeAtMost(i64, 0, 50) }),
        };
    }
    const ls = try a.alloc(VRow, 48);
    for (ls, 0..) |*x, i| {
        const k: i64 = if (i % 4 == 0) 0 else r.intRangeAtMost(i64, 1, 410);
        x.* = .{ .k = .{ sometimesNull(r, .{ .int = k }), .{ .string = if (@mod(k, 3) == 0) "a" else "b" } }, .t = sometimesNull(r, .{ .int = r.intRangeAtMost(i64, -5, 2005) }) };
    }
    const str = types.Type.init(.string);
    for ([_]usize{ 1, 2, 0 }) |nk| try checkEveryOp(a, .{ .nk = nk, .key_ty = .{ types.Type.init(.int), str }, .lt = t_int, .rt = t_int, .ls = ls, .rs = rs, .rper = 4096 });
}

test "asof: a decimal key, boxed, matches equal keys alone, at one thread and four" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(31);
    const r = rnd.random();
    const dec = types.Type.decimal(18, 2);
    const rs = try a.alloc(VRow, 600);
    for (rs) |*x| x.* = .{ .k = .{ sometimesNull(r, .{ .decimal = .{ .unscaled = r.intRangeAtMost(i64, 0, 9) * 50, .scale = 2 } }), .null }, .t = sometimesNull(r, .{ .int = r.intRangeAtMost(i64, 0, 30) }) };
    const ls = try a.alloc(VRow, 200);
    for (ls) |*x| x.* = .{ .k = .{ sometimesNull(r, .{ .decimal = .{ .unscaled = r.intRangeAtMost(i64, 0, 10) * 50, .scale = 2 } }), .null }, .t = sometimesNull(r, .{ .int = r.intRangeAtMost(i64, -2, 32) }) };
    for ([_]usize{ 1, 4 }) |threads| try checkEveryOp(a, .{ .nk = 1, .key_ty = .{ dec, dec }, .lt = t_int, .rt = t_int, .ls = ls, .rs = rs, .threads = threads, .rper = 90 });
}

test "asof: each pair of kinds the inequality takes, a tie among its words going by build order" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(47);
    const r = rnd.random();
    const Kinds = struct { l: types.TypeKind, r: types.TypeKind };
    const pairs = [_]Kinds{
        .{ .l = .date, .r = .date },
        .{ .l = .date, .r = .timestamp },
        .{ .l = .timestamp, .r = .date },
        .{ .l = .int, .r = .float },
        .{ .l = .float, .r = .int },
        .{ .l = .float, .r = .float },
        .{ .l = .string, .r = .string },
        .{ .l = .timestamp, .r = .timestamp },
    };
    for (pairs) |p| {
        const rs = try a.alloc(VRow, 500);
        for (rs) |*x| x.* = .{ .k = .{ sometimesNull(r, .{ .int = r.intRangeAtMost(i64, 0, 6) }), .null }, .t = sometimesNull(r, try randValue(a, r, p.r, 0, 40)) };
        const ls = try a.alloc(VRow, 300);
        for (ls) |*x| x.* = .{ .k = .{ sometimesNull(r, .{ .int = r.intRangeAtMost(i64, 0, 7) }), .null }, .t = sometimesNull(r, try randValue(a, r, p.l, -3, 43)) };
        try checkEveryOp(a, .{ .nk = 1, .lt = types.Type.init(p.l), .rt = types.Type.init(p.r), .ls = ls, .rs = rs, .rper = 120 });
    }
}

/// A value of `kind` from `lo..hi`: a date that day, a timestamp at a quarter of it
/// (so some fall on midnight and meet a date), a float at its half, with a zero
/// sometimes negative and sometimes NaN, a text zero-padded so it orders as the number.
fn randValue(a: std.mem.Allocator, r: std.Random, kind: types.TypeKind, lo: i64, hi: i64) !Value {
    const x = r.intRangeAtMost(i64, lo, hi);
    return switch (kind) {
        .int => .{ .int = x },
        .date => .{ .date = @intCast(x) },
        .timestamp => .{ .timestamp = x * @divExact(civil.us_per_day, 4) },
        .float => .{ .float = if (x == 0 and r.boolean()) -0.0 else if (x == hi) std.math.nan(f64) else @as(f64, @floatFromInt(x)) / 2 },
        .string => .{ .string = try std.fmt.allocPrint(a, "{d:0>4}", .{x + 10}) },
        else => unreachable,
    };
}

test "asof: an empty right side matches nothing and an empty left side makes no rows, keyed or not" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ls = [_]VRow{ .{ .k = .{ .{ .int = 1 }, .null }, .t = .{ .int = 3 } }, .{ .t = .null }, .{ .k = .{ .{ .int = 2 }, .null }, .t = .{ .int = 0 } } };
    const rs = [_]VRow{ .{ .k = .{ .{ .int = 1 }, .null }, .t = .{ .int = 2 } }, .{ .k = .{ .{ .int = 2 }, .null }, .t = .null } };
    for ([_]usize{ 0, 1 }) |nk| for ([_]usize{ 1, 4 }) |threads| {
        try checkEveryOp(a, .{ .nk = nk, .lt = t_int, .rt = t_int, .ls = &ls, .rs = &.{}, .threads = threads });
        try checkEveryOp(a, .{ .nk = nk, .lt = t_int, .rt = t_int, .ls = &.{}, .rs = &rs, .threads = threads });
        try checkEveryOp(a, .{ .nk = nk, .lt = t_int, .rt = t_int, .ls = &ls, .rs = &rs, .threads = threads, .piece_rows = 1, .round_rows = 1 });
    };
}

test "asof: a consumer that stops after one batch releases the join while its next round joins" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(3);
    const r = rnd.random();
    const ls = try a.alloc(VRow, 3000);
    for (ls) |*x| x.* = .{ .k = .{ .{ .int = r.intRangeAtMost(i64, 0, 9) }, .null }, .t = .{ .int = r.intRangeAtMost(i64, 0, 99) } };
    const rs = try a.alloc(VRow, 400);
    for (rs) |*x| x.* = .{ .k = .{ .{ .int = r.intRangeAtMost(i64, 0, 9) }, .null }, .t = .{ .int = r.intRangeAtMost(i64, 0, 99) } };
    const key_ty = [2]types.Type{ types.Type.init(.int), types.Type.init(.int) };
    const lsch = try sideSchema(a, key_ty, 1, t_int);
    const rsch = try sideSchema(a, key_ty, 1, t_int);
    const out = try a.create(types.Schema);
    out.* = .{ .fields = try std.mem.concat(a, types.Schema.Field, &.{ lsch.fields, rsch.fields }) };
    var lts = TestSource{ .schema_ = lsch.*, .batches = try vBatches(a, lsch, ls, 64) };
    var rts = TestSource{ .schema_ = rsch.*, .batches = try vBatches(a, rsch, rs, 100) };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var j = AsofJoin{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{1},
        .right_keys = &.{1},
        .left_on = 2,
        .right_on = 2,
        .op = .ge,
        .outer = true,
        .left_schema = lsch,
        .right_schema = rsch,
        .out_schema = out,
        .state = a,
        .threads = 4,
        .round_rows = 300,
        .piece_rows = 16,
    };
    const top = Op{ .asof_join = &j };
    const b = (try top.next(a)).?;
    try testing.expectEqual(@as(usize, 16), b.len);
    try testing.expect(j.working);
    top.release();
    try testing.expect(!j.working);
}
