//! `ORDER BY`: a full sort by key words, radix-sorted, parallel past a size, with
//! ties broken by the original row order so the sort is stable.
//!
//! With a `space`, the sort is external once its input passes `spill_at` bytes (the
//! run's `--op-memory`): input is pulled into the sort's own arena and, each time
//! the bytes held pass the limit, sorted in memory and written to a spill file as a
//! sorted run, its batches sized so a merge's sources fit in the limit too
//! (`runRows`), and the arena is reset. At the end the
//! remainder is sorted and kept in memory as the last run. Past `fan_in` sources,
//! consecutive groups of `fan_in` runs are merged into new runs (their files deleted
//! as each group completes) until few enough remain; the last merge streams out
//! `batch_rows`-row batches across pulls. Runs are cut in input order and the merge
//! prefers the earlier source on equal keys, so the result is the stable in-memory
//! sort's row for row. Heads compare with `KeyArr.orderAcross`, the in-memory
//! comparator across two batches: same null placement, DESC, `orderF64` and byte order;
//! decimals, scaled per batch, compare exactly at the larger scale. Input that never
//! passes the limit is sorted in memory exactly as without a space. The disk cap is
//! booked per byte written, merge passes included, and given back as each file is
//! deleted. A sort abandoned before its last batch (a LIMIT, an error downstream)
//! frees its merge, files and mappings on `release`.

const Batch = @import("../batch.zig").Batch;
const Decimal = @import("../value.zig").Decimal;
const Op = @import("../op.zig").Op;
const Space = @import("../space.zig").Space;
const spill = @import("../spill.zig");
const SpillDir = spill.TestDir;
const Stats = @import("../op.zig").Stats;
const Value = @import("../value.zig").Value;
const column = @import("../column.zig");
const eval = @import("../eval.zig");
const floatord = @import("../floatord.zig");
const decimal = @import("../../base/decimal.zig");
const std = @import("std");
const pagecache = @import("../pagecache.zig");
const types = @import("../../lang/types.zig");
const Filter = @import("../op.zig").Filter;
const Project = @import("../op.zig").Project;
const Scan = @import("../op.zig").Scan;
const TestSource = @import("testing_util.zig").TestSource;
const ast = @import("../../lang/ast.zig");
const drainInts = @import("testing_util.zig").drainInts;
const intBatch = @import("testing_util.zig").intBatch;
const int_schema = @import("testing_util.zig").int_schema;
const linearize = @import("../op.zig").linearize;
const par = @import("../par.zig");
const driver = @import("../driver.zig");
const testing = std.testing;

pub const Sort = struct {
    stats: Stats = .{},
    child: Op,
    in_schema: *const types.Schema,
    keys: []const Key,
    done: bool = false,
    threads: usize = 1,
    space: ?Space = null,
    spill_at: usize = std.math.maxInt(usize),
    fan_in: usize = 64,
    batch_rows: usize = 1 << 16,
    gpa: std.mem.Allocator = pagecache.process,
    merge: ?*Merge = null,
    held: ?*Held = null,
    /// The child's batches are a materialized binding's, held uncopied (`Held.adopt`).
    adopt_input: bool = false,
    /// Sorted runs written to disk, kept past the merge for `EXPLAIN ANALYZE`.
    runs: usize = 0,

    /// `nulls_first` places nulls before every value, otherwise after.
    pub const Key = struct { idx: usize, desc: bool, nulls_first: bool };

    pub fn next(self: *Sort, arena: std.mem.Allocator) anyerror!?Batch {
        errdefer self.release();
        if (self.held) |h| return self.emit(arena, h);
        if (self.merge) |m| {
            if (try m.next(arena, @max(self.batch_rows, 1))) |b| return b;
            self.dropMerge();
            return null;
        }
        if (self.done) return null;
        self.done = true;
        const space = self.space orelse {
            const h = try Held.create(self.gpa);
            self.held = h;
            while (try self.child.next(h.pull())) |b| try h.takeIn(b, self.adopt_input);
            return self.start(arena, h);
        };
        return self.external(arena, space);
    }

    /// Drops a merge or sorted input left unfinished by a consumer that stopped
    /// pulling: its files are deleted, their disk charge given back and its memory
    /// freed.
    pub fn release(self: *Sort) void {
        self.dropMerge();
        if (self.held) |h| h.destroy();
        self.held = null;
        self.done = true;
    }

    fn dropMerge(self: *Sort) void {
        const m = self.merge orelse return;
        m.deinit();
        self.merge = null;
    }

    /// Sorts the input `h` holds, which it takes, and hands out its first batch.
    fn start(self: *Sort, arena: std.mem.Allocator, h: *Held) !?Batch {
        self.held = h;
        if (h.rows == 0) {
            h.destroy();
            self.held = null;
            return null;
        }
        try h.order(self.keys, self.threads);
        return self.emit(arena, h);
    }

    /// The next sorted rows of `h`, gathered into `arena`; `h` is freed with the last.
    /// The held rows' next batch, in `arena`; the last one frees the held rows, so
    /// its nested types, which name theirs, are first copied into `arena` too.
    fn emit(self: *Sort, arena: std.mem.Allocator, h: *Held) !?Batch {
        var b = try h.take(arena, self.in_schema, @max(self.batch_rows, 1));
        if (h.pos == h.refs.len) {
            if (b) |x| b = try x.ownTypes(arena);
            h.destroy();
            self.held = null;
        }
        return b;
    }

    /// The input sorted in memory when it never passed `spill_at`, else the merge of its
    /// runs, handed out a batch at a time.
    fn external(self: *Sort, arena: std.mem.Allocator, space: Space) !?Batch {
        if (try self.fill(space)) |h| return self.start(arena, h);
        if (try self.merge.?.next(arena, @max(self.batch_rows, 1))) |b| return b;
        self.dropMerge();
        return null;
    }

    /// Drains the child, writing a sorted run whenever the bytes held and what ordering
    /// them takes (`OrderCost`) pass `spill_at`.
    /// With no run written, the input held, unordered, which the caller takes;
    /// otherwise the remainder stays in memory as the last run, groups of runs are
    /// merged into new ones until `fan_in` sources remain, and the final merge is left
    /// in `merge` for the following pulls.
    pub fn fill(self: *Sort, space: Space) !?*Held {
        var h = try Held.create(self.gpa);
        var h_owned = true;
        defer if (h_owned) h.destroy();
        var paths = std.heap.ArenaAllocator.init(self.gpa);
        defer paths.deinit();
        var runs: std.ArrayListUnmanaged(spill.Run) = .empty;
        defer runs.deinit(self.gpa);
        var runs_owned = true;
        errdefer if (runs_owned) deleteRuns(runs.items);

        var cost = try OrderCost.init(self.gpa, self.keys, self.in_schema);
        defer cost.deinit(self.gpa);
        while (try self.child.next(h.pull())) |b| {
            try h.takeIn(b, self.adopt_input);
            cost.note(b);
            if (h.bytes + cost.bytes(h.rows, self.threads) <= self.spill_at) continue;
            try h.order(self.keys, self.threads);
            try runs.ensureUnusedCapacity(self.gpa, 1);
            runs.appendAssumeCapacity(try self.writeSorted(space, paths.allocator(), h));
            self.runs += 1;
            h.reset();
            cost.reset();
        }

        if (runs.items.len == 0) {
            h_owned = false;
            return h;
        }

        if (h.rows > 0) {
            try h.order(self.keys, self.threads);
            h.donePulling();
        }
        try self.reduceRuns(space, paths.allocator(), &runs, @max(self.fan_in, 2) - @intFromBool(h.rows > 0));

        runs_owned = false;
        const give: ?*Held = if (h.rows > 0) h else null;
        const held_rows = self.runRows(h.bytes, h.rows);
        h_owned = false;
        if (give == null) h.destroy();
        self.merge = try Merge.init(self.gpa, self.in_schema, self.keys, runs.items, give, held_rows);
        return null;
    }

    /// Merges runs until at most `room` remain, each pass the fewest consecutive runs
    /// that bring the count down (at most `fan_in`), taken where they hold the fewest
    /// bytes, so a count just past `room` rewrites a few runs rather than every one
    /// (the smallest first, as an optimal merge pattern does); consecutive runs keep
    /// ties in input order. On failure every run is deleted and `runs` left empty.
    fn reduceRuns(self: *Sort, space: Space, paths: std.mem.Allocator, runs: *std.ArrayListUnmanaged(spill.Run), room: usize) !void {
        const fan_in = @max(self.fan_in, 2);
        while (runs.items.len > @max(room, 1)) {
            const take = @min(fan_in, runs.items.len - @max(room, 1) + 1);
            var at: usize = 0;
            var least: u64 = std.math.maxInt(u64);
            var sum: u64 = 0;
            for (runs.items, 0..) |r, i| {
                sum += r.bytes;
                if (i >= take) sum -= runs.items[i - take].bytes;
                if (i + 1 >= take and sum < least) {
                    least = sum;
                    at = i + 1 - take;
                }
            }
            const merged = self.mergeRuns(space, paths, runs.items[at..][0..take]) catch |e| {
                deleteRuns(runs.items[0..at]);
                deleteRuns(runs.items[at + take ..]);
                runs.clearRetainingCapacity();
                return e;
            };
            runs.items[at] = merged;
            std.mem.copyForwards(spill.Run, runs.items[at + 1 ..], runs.items[at + take ..]);
            runs.shrinkRetainingCapacity(runs.items.len - (take - 1));
        }
    }

    /// Rows a batch of a written run holds, for rows of about `bytes / rows` bytes: a
    /// merge reads `fan_in` runs at once and holds each one's current batch and the one
    /// before, so they fit in `spill_at` rather than grow with the runs merged. At least
    /// 1024 rows, at most `batch_rows`.
    fn runRows(self: *const Sort, bytes: usize, rows: usize) usize {
        const most = @max(self.batch_rows, 1);
        const per_row = @max(1, bytes / @max(rows, 1));
        const budget = self.spill_at / (2 * @max(self.fan_in, 2));
        return std.math.clamp(budget / per_row, @min(1024, most), most);
    }

    /// Writes `h`'s rows, ordered, as a run of `runRows`-row batches. The run's path
    /// is copied into `paths`; the writer's buffer is freed on return.
    fn writeSorted(self: *Sort, space: Space, paths: std.mem.Allocator, h: *Held) !spill.Run {
        var tmp = std.heap.ArenaAllocator.init(self.gpa);
        defer tmp.deinit();
        var chunk = std.heap.ArenaAllocator.init(self.gpa);
        defer chunk.deinit();
        var w = try spill.Writer.init(space, tmp.allocator(), self.in_schema, "sort");
        errdefer w.abort();
        const path = try paths.dupe(u8, w.path);
        const rows = self.runRows(h.bytes, h.rows);
        while (true) {
            _ = chunk.reset(.retain_capacity);
            try w.write((try h.take(chunk.allocator(), self.in_schema, rows)) orelse break);
        }
        var run = try w.finish();
        run.path = path;
        return run;
    }

    /// Merges `group`, consecutive runs in input order, into one new run and deletes
    /// the group's files whatever happens.
    fn mergeRuns(self: *Sort, space: Space, paths: std.mem.Allocator, group: []const spill.Run) !spill.Run {
        const m = try Merge.init(self.gpa, self.in_schema, self.keys, group, null, 0);
        defer m.deinit();
        var tmp = std.heap.ArenaAllocator.init(self.gpa);
        defer tmp.deinit();
        var chunk = std.heap.ArenaAllocator.init(self.gpa);
        defer chunk.deinit();
        var w = try spill.Writer.init(space, tmp.allocator(), self.in_schema, "sort");
        errdefer w.abort();
        const path = try paths.dupe(u8, w.path);
        var bytes: u64 = 0;
        var total: u64 = 0;
        for (group) |r| {
            bytes += r.bytes;
            total += r.rows;
        }
        const rows = self.runRows(@intCast(bytes), @intCast(total));
        while (true) {
            _ = chunk.reset(.retain_capacity);
            const b = (try m.next(chunk.allocator(), rows)) orelse break;
            try w.write(b);
        }
        var run = try w.finish();
        run.path = path;
        return run;
    }
};

/// A sort whose input several workers take at once (`runtime/lanes/sort.zig`), each
/// into its own `Part`, then pulled from `sort` as one. A part that passes `spill_at`
/// writes its rows as a run with each row's place in the input (`Part`) as a last
/// column, `seq_schema`'s, which the merge breaks ties by after `keys`
/// (`seq_keys`), so the rows come out as a serial stable sort's.
pub const Shared = struct {
    sort: Sort,
    seq_schema: *const types.Schema,
    seq_keys: []const Sort.Key,

    /// `sort`, set up without a child to pull, gets the parts' rows in `finish`.
    pub fn init(arena: std.mem.Allocator, sort: Sort) !Shared {
        const n = sort.in_schema.fields.len;
        const fields = try arena.alloc(types.Schema.Field, n + 1);
        @memcpy(fields[0..n], sort.in_schema.fields);
        fields[n] = .{ .name = "", .ty = types.Type.init(.int) };
        const sch = try arena.create(types.Schema);
        sch.* = .{ .fields = fields };
        const keys = try arena.alloc(Sort.Key, sort.keys.len + 1);
        @memcpy(keys[0..sort.keys.len], sort.keys);
        keys[sort.keys.len] = .{ .idx = n, .desc = false, .nulls_first = false };
        var s = sort;
        s.done = true;
        return .{ .sort = s, .seq_schema = sch, .seq_keys = keys };
    }

    /// Sets `sort` up to hand out the rows of every part, which keep holding the rows
    /// they did not spill until `sort` is released: held in input order, and ordered
    /// when `order`, when no part spilled, else the rows left written as one more run
    /// and every run merged. The parts' runs are taken whatever happens.
    pub fn finish(self: *Shared, parts: []const *Part, order: bool) !void {
        const s = &self.sort;
        const gpa = s.gpa;
        var runs: std.ArrayListUnmanaged(spill.Run) = .empty;
        defer runs.deinit(gpa);
        errdefer deleteRuns(runs.items);
        var nchunks: usize = 0;
        for (parts) |p| {
            try runs.appendSlice(gpa, p.runs.items);
            p.runs.clearRetainingCapacity();
            nchunks += p.seqs.items.len;
        }
        const Chunk = struct { seq: u64, b: Batch };
        const all = try gpa.alloc(Chunk, nchunks);
        defer gpa.free(all);
        var at: usize = 0;
        for (parts) |p| for (p.seqs.items, p.held.chunks.items) |q, b| {
            all[at] = .{ .seq = q, .b = b };
            at += 1;
        };
        std.sort.pdq(Chunk, all, {}, struct {
            fn lt(_: void, a: Chunk, b: Chunk) bool {
                return a.seq < b.seq;
            }
        }.lt);
        const h = try Held.create(gpa);
        var h_owned = true;
        defer if (h_owned) h.destroy();
        const seqs = try h.allocator().alloc(u64, all.len);
        for (all, seqs) |c, *q| {
            try h.adopt(c.b);
            q.* = c.seq;
        }
        if (runs.items.len == 0) {
            if (h.rows == 0) return;
            if (order) try h.order(s.keys, s.threads);
            s.held = h;
            h_owned = false;
            return;
        }
        const space = s.space.?;
        var paths = std.heap.ArenaAllocator.init(gpa);
        defer paths.deinit();
        if (h.rows > 0) {
            try h.order(s.keys, s.threads);
            try runs.ensureUnusedCapacity(gpa, 1);
            runs.appendAssumeCapacity(try writeSeqRun(s, space, paths.allocator(), h, seqs, self.seq_schema));
            s.runs += 1;
        }
        var by_seq = s.*;
        by_seq.in_schema = self.seq_schema;
        by_seq.keys = self.seq_keys;
        try by_seq.reduceRuns(space, paths.allocator(), &runs, @max(s.fan_in, 2));
        const taken = runs.items;
        runs.items.len = 0;
        s.merge = try Merge.init(gpa, s.in_schema, self.seq_keys, taken, null, 0);
    }
};

/// A worker's share of a `Shared` sort: the rows of the morsels it claims, held in
/// claim order, with `seqs`, where each chunk starts in the input (its morsel's
/// index high, its first row's place there low). Past `spill_at` they are written,
/// ordered, as a run.
pub const Part = struct {
    held: *Held,
    cost: ?OrderCost = null,
    seqs: std.ArrayListUnmanaged(u64) = .empty,
    runs: std.ArrayListUnmanaged(spill.Run) = .empty,
    paths: std.heap.ArenaAllocator,

    pub fn create(gpa: std.mem.Allocator) !*Part {
        const h = try Held.create(gpa);
        errdefer h.destroy();
        const p = try gpa.create(Part);
        p.* = .{ .held = h, .paths = .init(gpa) };
        return p;
    }

    /// Frees the rows and deletes the runs not taken by `Shared.finish`.
    pub fn destroy(self: *Part) void {
        const gpa = self.held.gpa;
        if (self.cost) |*c| c.deinit(gpa);
        deleteRuns(self.runs.items);
        self.runs.deinit(gpa);
        self.paths.deinit();
        self.held.destroy();
        gpa.destroy(self);
    }

    /// Keeps a copy of `b`, whose first row is at `seq` in the input, writing the
    /// rows held as a run once they and what ordering them takes pass the sort's
    /// `spill_at`.
    pub fn add(self: *Part, sh: *const Shared, b: Batch, seq: u64) !void {
        if (b.len == 0) return;
        const h = self.held;
        const s = &sh.sort;
        if (self.cost == null) self.cost = try OrderCost.init(h.gpa, s.keys, s.in_schema);
        try self.seqs.append(h.allocator(), seq);
        try h.add(b);
        const cost = &self.cost.?;
        cost.note(b);
        if (h.bytes + cost.bytes(h.rows, 1) <= s.spill_at) return;
        const space = s.space orelse return;
        try h.order(s.keys, 1);
        const gpa = h.gpa;
        try self.runs.ensureUnusedCapacity(gpa, 1);
        self.runs.appendAssumeCapacity(try writeSeqRun(s, space, self.paths.allocator(), h, self.seqs.items, sh.seq_schema));
        h.reset();
        cost.reset();
        self.seqs = .empty;
    }
};

/// Writes `h`'s rows, ordered, as a run of `seq_schema`: each row and, last, its
/// place in the input, `seqs[c] + row` for row `row` of chunk `c`.
fn writeSeqRun(s: *const Sort, space: Space, paths: std.mem.Allocator, h: *Held, seqs: []const u64, seq_schema: *const types.Schema) !spill.Run {
    var tmp = std.heap.ArenaAllocator.init(s.gpa);
    defer tmp.deinit();
    var chunk = std.heap.ArenaAllocator.init(s.gpa);
    defer chunk.deinit();
    var w = try spill.Writer.init(space, tmp.allocator(), seq_schema, "sort");
    errdefer w.abort();
    const path = try paths.dupe(u8, w.path);
    const n = s.in_schema.fields.len;
    const max_rows = s.runRows(h.bytes, h.rows);
    while (true) {
        _ = chunk.reset(.retain_capacity);
        const a = chunk.allocator();
        const refs = h.refs[h.pos..@min(h.refs.len, h.pos + max_rows)];
        const cols = try a.alloc(column.Column, n + 1);
        if (try h.gather(a, max_rows, cols[0..n]) == 0) break;
        const at = try a.alloc(i64, refs.len);
        for (at, refs) |*x, r| x.* = @intCast(seqs[r.chunk] + r.row);
        cols[n] = .{ .ty = types.Type.init(.int), .len = refs.len, .validity = try column.Bitmap.initFull(a, refs.len), .data = .{ .i64 = at } };
        try w.write(.{ .schema = seq_schema, .columns = cols, .len = refs.len });
    }
    var run = try w.finish();
    run.path = path;
    return run;
}

/// One row of a `Held` input: its chunk and its row there.
pub const Ref = struct { row: u32, chunk: u32 };

/// The input of a sort or window, pulled chunk by chunk into its own arena and kept
/// as pulled: only the key columns are laid end to end to sort by. The sorted rows
/// go out a batch at a time, each gathered once from the chunks into the caller's
/// arena, so the input is held about once, not also concatenated and permuted whole.
pub const Held = struct {
    gpa: std.mem.Allocator,
    ar: std.heap.ArenaAllocator,
    /// Two arenas pulled into in turn, so the batch of the pull before stays valid
    /// through the next, as a driver's are.
    pulls: [2]std.heap.ArenaAllocator,
    turn: u1 = 0,
    chunks: std.ArrayListUnmanaged(Batch) = .empty,
    rows: usize = 0,
    bytes: usize = 0,
    /// The rows in sorted order, set by `order`.
    refs: []const Ref = &.{},
    /// How many of `refs` `take` has handed out.
    pos: usize = 0,

    pub fn create(gpa: std.mem.Allocator) !*Held {
        const h = try gpa.create(Held);
        h.* = .{ .gpa = gpa, .ar = .init(gpa), .pulls = .{ .init(gpa), .init(gpa) } };
        return h;
    }

    pub fn destroy(self: *Held) void {
        const gpa = self.gpa;
        self.ar.deinit();
        for (&self.pulls) |*p| p.deinit();
        gpa.destroy(self);
    }

    /// The arena the next batch is pulled into, before `add` copies it.
    pub fn pull(self: *Held) std.mem.Allocator {
        self.turn +%= 1;
        _ = self.pulls[self.turn].reset(.retain_capacity);
        return self.pulls[self.turn].allocator();
    }

    /// Frees the arenas batches were pulled into, once no more will be.
    pub fn donePulling(self: *Held) void {
        for (&self.pulls) |*p| {
            p.deinit();
            p.* = .init(self.gpa);
        }
    }

    /// The arena the held rows live in, freed with them.
    pub fn allocator(self: *Held) std.mem.Allocator {
        return self.ar.allocator();
    }

    /// Keeps a copy of `b`, its buffers cut to its rows: a reader's batch can hold
    /// spare capacity it grew into, which would otherwise be held along with it.
    pub fn add(self: *Held, b: Batch) !void {
        if (b.len == 0) return;
        const a = self.ar.allocator();
        try self.chunks.append(a, try b.deepCopy(a));
        self.rows += b.len;
        self.bytes += b.heapBytes();
    }

    /// Keeps `b` as it is, uncopied: a batch that outlives the held rows and holds only
    /// its own rows (a materialized binding's), still counted towards `bytes`.
    pub fn adopt(self: *Held, b: Batch) !void {
        if (b.len == 0) return;
        try self.chunks.append(self.ar.allocator(), try b.ownTypes(self.ar.allocator()));
        self.rows += b.len;
        self.bytes += b.heapBytes();
    }

    /// `adopt` when `keep`, else `add`.
    pub fn takeIn(self: *Held, b: Batch, keep: bool) !void {
        return if (keep) self.adopt(b) else self.add(b);
    }

    /// Takes the rows as they were pulled for their order, already sorted.
    pub fn inOrder(self: *Held) !void {
        const refs = try self.ar.allocator().alloc(Ref, self.rows);
        var at: usize = 0;
        for (self.chunks.items, 0..) |b, c| for (0..b.len) |r| {
            refs[at] = .{ .chunk = @intCast(c), .row = @intCast(r) };
            at += 1;
        };
        self.refs = refs;
        self.pos = 0;
    }

    /// Drops every row held, keeping the arena's capacity for the next.
    pub fn reset(self: *Held) void {
        _ = self.ar.reset(.retain_capacity);
        self.chunks = .empty;
        self.rows = 0;
        self.bytes = 0;
        self.refs = &.{};
        self.pos = 0;
    }

    /// Column `ci` of every chunk laid end to end in `a`, or the one chunk's own.
    fn whole(self: *Held, a: std.mem.Allocator, ci: usize, threads: usize) !column.Column {
        const chunks = self.chunks.items;
        if (chunks.len == 1) return chunks[0].columns[ci];
        const per = try a.alloc(column.Column, chunks.len);
        for (chunks, per) |b, *p| p.* = b.columns[ci];
        return column.concatThreads(a, per, self.rows, threads);
    }

    /// Orders the rows by `keys`, ties in input order, into `refs`; `take` then hands
    /// them out from the first. The key columns are laid end to end in a scratch
    /// arena, freed once sorted.
    pub fn order(self: *Held, keys: []const Sort.Key, threads: usize) !void {
        _ = try self.orderMarked(keys, threads, null);
    }

    /// `order`, and where the ordered rows start a new group of the first `m.np` keys
    /// and of all of them (`Marks`), into `m`'s arrays, sized to the rows; null when the
    /// sort could not read them off its key words.
    pub fn orderMarked(self: *Held, keys: []const Sort.Key, threads: usize, m: ?*Marks) !?*Marks {
        var tmp = std.heap.ArenaAllocator.init(self.gpa);
        defer tmp.deinit();
        const t = tmp.allocator();
        const idx = try self.ar.allocator().alloc(usize, self.rows);
        const nc = par.chunks(idx.len, 1 << 16);
        const Count = struct {
            idx: []usize,
            nc: usize,
            fn f(c: *const @This(), i: usize) void {
                const b = par.bounds(c.idx.len, c.nc, i);
                for (c.idx[b[0]..b[1]], b[0]..) |*x, r| x.* = r;
            }
        };
        if (threads > 1) {
            try par.each(threads, nc, &Count{ .idx = idx, .nc = nc }, Count.f);
        } else {
            var sl = driver.slices(0, idx.len);
            while (try sl.next()) |r| for (idx[r[0]..r[1]], r[0]..) |*x, i| {
                x.* = i;
            };
        }
        const arrs = try t.alloc(KeyArr, keys.len);
        for (keys, arrs) |k, *x| x.* = try KeyArr.prepareThreads(t, try self.whole(t, k.idx, threads), k, threads);
        try sortIdxMarked(t, idx, arrs, threads, m);
        const chunks = self.chunks.items;
        const starts = try t.alloc(usize, chunks.len);
        const chunk_of = try t.alloc(u32, self.rows);
        var at: usize = 0;
        for (chunks, starts, 0..) |b, *st, c| {
            st.* = at;
            @memset(chunk_of[at..][0..b.len], @intCast(c));
            at += b.len;
        }
        const refs: []Ref = if (@sizeOf(Ref) == @sizeOf(usize)) @as([*]Ref, @ptrCast(idx.ptr))[0..idx.len] else try self.ar.allocator().alloc(Ref, idx.len);
        const ToRefs = struct {
            idx: []usize,
            refs: []Ref,
            chunk_of: []const u32,
            starts: []const usize,
            nc: usize,
            fn f(c: *const @This(), i: usize) void {
                const b = par.bounds(c.idx.len, c.nc, i);
                for (b[0]..b[1]) |r| {
                    const g = c.idx[r];
                    const ch = c.chunk_of[g];
                    c.refs[r] = .{ .chunk = ch, .row = @intCast(g - c.starts[ch]) };
                }
            }
        };
        if (threads > 1) {
            try par.each(threads, nc, &ToRefs{ .idx = idx, .refs = refs, .chunk_of = chunk_of, .starts = starts, .nc = nc }, ToRefs.f);
        } else {
            var sl = driver.slices(0, idx.len);
            while (try sl.next()) |r| for (r[0]..r[1]) |i| {
                const g = idx[i];
                const c = chunk_of[g];
                refs[i] = .{ .chunk = c, .row = @intCast(g - starts[c]) };
            };
        }
        self.refs = refs;
        self.pos = 0;
        const mk = m orelse return null;
        return if (mk.ok) mk else null;
    }

    /// Column `ci` of every row, in order, gathered into `a`: past one slice of rows
    /// (`driver.slices`), a slice at a time, so a cancelled run stops the gather within
    /// one, the slices then laid end to end on up to `threads` threads.
    pub fn sortedColumn(self: *Held, a: std.mem.Allocator, ci: usize, threads: usize) !column.Column {
        const srcs = try a.alloc(column.Column, self.chunks.items.len);
        for (srcs, self.chunks.items) |*s, b| s.* = b.columns[ci];
        if (self.refs.len <= driver.slice_steps) return column.takeAcross(a, srcs, self.refs);
        var parts_ar = std.heap.ArenaAllocator.init(self.gpa);
        defer parts_ar.deinit();
        const pa = parts_ar.allocator();
        var parts: std.ArrayList(column.Column) = .empty;
        var sl = driver.slices(0, self.refs.len);
        while (try sl.next()) |s| try parts.append(pa, try column.takeAcross(pa, srcs, self.refs[s[0]..s[1]]));
        return column.concatThreads(a, parts.items, self.refs.len, threads);
    }

    /// Columns of the next up to `max_rows` ordered rows, gathered into `arena`, into
    /// `out`; the rows' count, 0 once all are out.
    pub fn gather(self: *Held, arena: std.mem.Allocator, max_rows: usize, out: []column.Column) !usize {
        const hi = @min(self.refs.len, self.pos + max_rows);
        const refs = self.refs[self.pos..hi];
        if (refs.len == 0) return 0;
        const chunks = self.chunks.items;
        const srcs = try arena.alloc(column.Column, chunks.len);
        for (out, 0..) |*o, ci| {
            for (srcs, chunks) |*s, b| s.* = b.columns[ci];
            o.* = try column.takeAcross(arena, srcs, refs);
        }
        self.pos = hi;
        return refs.len;
    }

    /// The next up to `max_rows` ordered rows as a batch of `schema` in `arena`; null
    /// once all are out.
    pub fn take(self: *Held, arena: std.mem.Allocator, schema: *const types.Schema, max_rows: usize) !?Batch {
        const cols = try arena.alloc(column.Column, schema.fields.len);
        const n = try self.gather(arena, max_rows, cols);
        if (n == 0) return null;
        return .{ .schema = schema, .columns = cols, .len = n };
    }
};

/// What `Held.orderMarked` allocates beyond the rows it orders, kept as batches
/// arrive so a sort spills before ordering would pass its memory: each row's index,
/// ref and chunk number (and a word more for a sort on threads), the key columns
/// laid end to end (`Held.whole`), the arrays `KeyArr.prepare` builds for dates,
/// bools, decimals and text, and the radix records with their copy (`sortRows`),
/// a word for the row and each key word, one more per key that holds nulls.
const OrderCost = struct {
    keys: []const Sort.Key,
    schema: *const types.Schema,
    seen: []Seen,
    keyed: usize = 0,

    const Seen = struct { longest: usize = 0, nulls: bool = false };

    fn init(gpa: std.mem.Allocator, keys: []const Sort.Key, schema: *const types.Schema) !OrderCost {
        const seen = try gpa.alloc(Seen, keys.len);
        @memset(seen, .{});
        return .{ .keys = keys, .schema = schema, .seen = seen };
    }

    fn deinit(self: *OrderCost, gpa: std.mem.Allocator) void {
        gpa.free(self.seen);
    }

    fn note(self: *OrderCost, b: Batch) void {
        for (self.keys, self.seen) |k, *s| {
            const col = b.columns[k.idx];
            self.keyed += column.heapBytes(col);
            if (!s.nulls and !col.validity.allSet(b.len)) s.nulls = true;
            if ((col.ty.kind == .string or col.ty.kind == .bytes) and s.longest <= KeyPlan.max_exact_str and b.len > 0) {
                if (col.codes_only) if (col.dict) |d| {
                    for (d.values) |v| s.longest = @max(s.longest, v.len);
                    continue;
                };
                const offs = col.data.bytes.offsets[0 .. b.len + 1];
                var longest: i32 = 0;
                for (offs[1..], offs[0..b.len]) |hi, lo| longest = @max(longest, hi - lo);
                s.longest = @max(s.longest, @as(usize, @intCast(longest)));
            }
        }
    }

    fn bytes(self: *const OrderCost, rows: usize, threads: usize) usize {
        var stride: usize = 1;
        var per_row: usize = @sizeOf(usize) + @sizeOf(Ref) + @sizeOf(u32) + @as(usize, if (threads > 1) @sizeOf(u64) else 0);
        for (self.keys, self.seen) |k, s| {
            const kind = self.schema.fields[k.idx].ty.kind;
            const words: usize = switch (kind) {
                .string, .bytes => if (s.longest > KeyPlan.max_exact_str) KeyPlan.prefix_words else s.longest / 8 + 1,
                .decimal => 2,
                else => 1,
            };
            stride += words + @intFromBool(s.nulls);
            per_row += switch (kind) {
                .string, .bytes, .decimal => 16,
                .date, .bool => @sizeOf(i64),
                else => 0,
            };
        }
        return self.keyed + rows * (per_row + 2 * stride * @sizeOf(u64));
    }

    fn reset(self: *OrderCost) void {
        self.keyed = 0;
        @memset(self.seen, .{});
    }
};

fn deleteRuns(runs: []const spill.Run) void {
    for (runs) |r| spill.discard(r);
}

/// A k-way merge of sorted sources: spilled runs in input order, then optionally the
/// in-memory remainder `held`, ordered in place and read `held_rows` rows at a time
/// as a run's batches are, so it is never held a second time laid end to end. A binary
/// heap of source indices orders heads by `KeyArr.orderAcross` and, on equal keys,
/// by source index, so ties keep input order. Each output batch gathers its rows from
/// the source batches at once (`takeAcross`); a source is closed, its file
/// deleted, only once the batch reading from its mapping has been copied out.
pub const Merge = struct {
    gpa: std.mem.Allocator,
    schema: *const types.Schema,
    keys: []const Sort.Key,
    cursors: []Cursor,
    heap: []u32,
    live: usize = 0,
    held: ?*Held,
    /// The rows of each batch read from `held`; a `next` takes no more, so a source
    /// moves to a new batch at most once per call and the batch before stays valid
    /// (`Cursor.back`) until the call gathers from it.
    held_rows: usize = 0,

    const Cursor = struct {
        reader: ?spill.Reader = null,
        path: []const u8 = "",
        space: ?Space = null,
        bytes: u64 = 0,
        ar: std.heap.ArenaAllocator,
        back: std.heap.ArenaAllocator,
        held: ?*Held = null,
        held_rows: usize = 0,
        cols: []const column.Column = &.{},
        arrs: []const KeyArr = &.{},
        pos: usize = 0,
        len: usize = 0,
        seg: ?u32 = null,
        exhausted: bool = false,

        fn row(self: *const Cursor) usize {
            return self.pos;
        }

        fn load(self: *Cursor, keys: []const Sort.Key, schema: *const types.Schema) !bool {
            self.seg = null;
            if (self.held) |h| if (h.pos < h.refs.len) {
                std.mem.swap(std.heap.ArenaAllocator, &self.ar, &self.back);
                _ = self.ar.reset(.retain_capacity);
                const a = self.ar.allocator();
                if (try h.take(a, schema, self.held_rows)) |b| {
                    const arrs = try a.alloc(KeyArr, keys.len);
                    for (keys, arrs) |k, *x| x.* = try KeyArr.prepare(a, b.columns[k.idx], k);
                    self.cols = b.columns;
                    self.arrs = arrs;
                    self.pos = 0;
                    self.len = b.len;
                    return true;
                }
            };
            if (self.reader) |*r| {
                while (true) {
                    _ = self.ar.reset(.retain_capacity);
                    const a = self.ar.allocator();
                    const b = (try r.next(a)) orelse break;
                    if (b.len == 0) continue;
                    const arrs = try a.alloc(KeyArr, keys.len);
                    for (keys, arrs) |k, *x| x.* = try KeyArr.prepare(a, b.columns[k.idx], k);
                    self.cols = b.columns;
                    self.arrs = arrs;
                    self.pos = 0;
                    self.len = b.len;
                    return true;
                }
            }
            self.exhausted = true;
            return false;
        }

        fn close(self: *Cursor, gpa: std.mem.Allocator) void {
            if (self.reader) |*r| r.close();
            self.reader = null;
            if (self.path.len > 0) {
                std.fs.cwd().deleteFile(self.path) catch {};
                if (self.space) |s| s.release(self.bytes);
                gpa.free(self.path);
            }
            self.path = "";
        }
    };

    /// Takes ownership of `runs`' files and of `held`, its rows already ordered
    /// (`Held.order`); both are released by `deinit`, or here on failure.
    pub fn init(gpa: std.mem.Allocator, schema: *const types.Schema, keys: []const Sort.Key, runs: []const spill.Run, held: ?*Held, held_rows: usize) !*Merge {
        const self = gpa.create(Merge) catch |e| {
            deleteRuns(runs);
            if (held) |h| h.destroy();
            return e;
        };
        self.* = .{ .gpa = gpa, .schema = schema, .keys = keys, .cursors = &.{}, .heap = &.{}, .held = held, .held_rows = @max(held_rows, 1) };
        const n = runs.len + @intFromBool(held != null);
        self.cursors = gpa.alloc(Cursor, n) catch |e| {
            deleteRuns(runs);
            self.deinit();
            return e;
        };
        for (self.cursors) |*c| c.* = .{ .ar = .init(gpa), .back = .init(gpa) };
        for (self.cursors[0..runs.len], runs) |*c, r| {
            c.path = gpa.dupe(u8, r.path) catch |e| {
                deleteRuns(runs);
                self.deinit();
                return e;
            };
        }
        errdefer self.deinit();
        self.heap = try gpa.alloc(u32, n);
        for (self.cursors[0..runs.len], runs) |*c, r| {
            c.space = r.space;
            c.bytes = r.bytes;
            c.reader = try spill.Reader.open(r);
            if (try c.load(keys, schema)) self.push(c);
        }
        if (held) |h| {
            const c = &self.cursors[runs.len];
            c.held = h;
            c.held_rows = self.held_rows;
            if (try c.load(keys, schema)) self.push(c);
        }
        var i = self.live / 2;
        while (i > 0) {
            i -= 1;
            self.siftDown(i);
        }
        return self;
    }

    pub fn deinit(self: *Merge) void {
        for (self.cursors) |*c| {
            c.close(self.gpa);
            c.ar.deinit();
            c.back.deinit();
        }
        self.gpa.free(self.cursors);
        self.gpa.free(self.heap);
        if (self.held) |h| h.destroy();
        self.gpa.destroy(self);
    }

    fn push(self: *Merge, c: *Cursor) void {
        self.heap[self.live] = @intCast(c - self.cursors.ptr);
        self.live += 1;
    }

    fn less(self: *const Merge, x: u32, y: u32) bool {
        const a = &self.cursors[x];
        const b = &self.cursors[y];
        const ra = a.row();
        const rb = b.row();
        for (a.arrs, b.arrs) |ka, kb| {
            const o = ka.orderAcross(ra, kb, rb);
            if (o != .eq) return o == .lt;
        }
        return x < y;
    }

    fn siftDown(self: *Merge, start: usize) void {
        var i = start;
        while (true) {
            const l = 2 * i + 1;
            if (l >= self.live) return;
            var m = l;
            if (l + 1 < self.live and self.less(self.heap[l + 1], self.heap[l])) m = l + 1;
            if (!self.less(self.heap[m], self.heap[i])) return;
            std.mem.swap(u32, &self.heap[i], &self.heap[m]);
            i = m;
        }
    }

    /// Up to `max_rows` of the merged rows, copied into `arena`; null once every
    /// source is drained.
    pub fn next(self: *Merge, arena: std.mem.Allocator, most: usize) !?Batch {
        if (self.live == 0) return null;
        const max_rows = if (self.held != null) @min(most, self.held_rows) else most;
        for (self.cursors) |*c| c.seg = null;
        var segs: std.ArrayListUnmanaged([]const column.Column) = .empty;
        const refs = try arena.alloc(Ref, max_rows);
        const rows = try arena.alloc(usize, max_rows);
        var n: usize = 0;
        while (n < max_rows and self.live > 0) : (n += 1) {
            const c = &self.cursors[self.heap[0]];
            const s = c.seg orelse blk: {
                try segs.append(arena, try arena.dupe(column.Column, c.cols));
                const s: u32 = @intCast(segs.items.len - 1);
                c.seg = s;
                break :blk s;
            };
            rows[n] = c.row();
            refs[n] = .{ .chunk = s, .row = @intCast(rows[n]) };
            c.pos += 1;
            if (c.pos == c.len and !try c.load(self.keys, self.schema)) {
                self.live -= 1;
                self.heap[0] = self.heap[self.live];
            }
            if (self.live > 0) self.siftDown(0);
        }
        const out = try self.gather(arena, segs.items, refs[0..n], rows[0..n]);
        for (self.cursors) |*c| {
            if (c.exhausted) c.close(self.gpa) else if (c.reader) |*r| r.releaseRead();
        }
        return out;
    }

    /// Output row `i` is row `refs[i].row` (`rows[i]`) of segment `refs[i].chunk`, each
    /// copied once.
    fn gather(self: *Merge, arena: std.mem.Allocator, segs: []const []const column.Column, refs: []const Ref, rows: []const usize) !Batch {
        const cols = try arena.alloc(column.Column, self.schema.fields.len);
        if (segs.len == 1) {
            for (cols, segs[0][0..cols.len]) |*o, c| o.* = try column.permute(arena, c, rows);
            return .{ .schema = self.schema, .columns = cols, .len = rows.len };
        }
        const srcs = try arena.alloc(column.Column, segs.len);
        for (cols, 0..) |*o, ci| {
            for (srcs, segs) |*x, s| x.* = s[ci];
            o.* = try column.takeAcross(arena, srcs, refs);
        }
        return .{ .schema = self.schema, .columns = cols, .len = rows.len };
    }
};

pub const KeyArr = struct {
    desc: bool,
    nulls_first: bool,
    valid: column.Bitmap,
    data: Data,
    col: column.Column,
    scale: u8 = 0,

    const Data = union(enum) {
        ints: []i64,
        floats: []f64,
        decs: []i128,
        /// A narrow decimal column's unscaled cells, all at `scale`: kept in place.
        d64: []const i64,
        strs: [][]const u8,
        boxed: column.Column,
    };

    /// `prepare`, a string key's slices filled on up to `threads` threads.
    pub fn prepareThreads(arena: std.mem.Allocator, col: column.Column, key: Sort.Key, threads: usize) !KeyArr {
        const nc = par.chunks(col.len, 1 << 16);
        if (threads < 2 or nc < 2 or (col.ty.kind != .string and col.ty.kind != .bytes)) return prepare(arena, col, key);
        const Fill = struct {
            b: column.Bytes,
            out: [][]const u8,
            nc: usize,
            fn f(x: *const @This(), c: usize) void {
                const r = par.bounds(x.out.len, x.nc, c);
                for (x.out[r[0]..r[1]], r[0]..) |*o, i| o.* = x.b.at(i);
            }
        };
        const out = try arena.alloc([]const u8, col.len);
        try par.each(threads, nc, &Fill{ .b = col.data.bytes, .out = out, .nc = nc }, Fill.f);
        return .{ .desc = key.desc, .nulls_first = key.nulls_first, .valid = col.validity, .data = .{ .strs = out }, .col = col, .scale = 0 };
    }

    pub fn prepare(arena: std.mem.Allocator, col: column.Column, key: Sort.Key) !KeyArr {
        const n = col.len;
        var scale: u8 = 0;
        const data: Data = switch (col.ty.kind) {
            .int, .time, .timestamp => .{ .ints = col.data.i64 },
            .date => blk: {
                const out = try arena.alloc(i64, n);
                for (out, col.data.i32[0..n]) |*o, x| o.* = x;
                break :blk .{ .ints = out };
            },
            .bool => blk: {
                const out = try arena.alloc(i64, n);
                for (out, col.data.b[0..n]) |*o, x| o.* = @intFromBool(x);
                break :blk .{ .ints = out };
            },
            .float => .{ .floats = col.data.f64 },
            .decimal => blk: {
                switch (column.decimals(col)) {
                    .wide => |v| {
                        scale = decimal.widestScale(v[0..n], col.validity);
                        const out = try arena.alloc(i128, n);
                        if (!decimal.unscaledAt(out, v[0..n], col.validity, scale)) break :blk Data{ .boxed = col };
                        break :blk .{ .decs = out };
                    },
                    .narrow => |nw| {
                        scale = nw.scale;
                        break :blk .{ .d64 = @ptrCast(nw.cells[0..n]) };
                    },
                }
            },
            .string, .bytes => blk: {
                const out = try arena.alloc([]const u8, n);
                for (out, 0..) |*o, i| o.* = col.data.bytes.at(i);
                break :blk .{ .strs = out };
            },
            else => .{ .boxed = col },
        };
        return .{ .desc = key.desc, .nulls_first = key.nulls_first, .valid = col.validity, .data = data, .col = col, .scale = scale };
    }

    /// `order` between row `a` of this batch's key and row `c` of `other`, the same
    /// key prepared over another batch. Decimals were scaled per batch, so they compare
    /// at the larger scale in i256, exactly as one batch holding both would; a kind
    /// either side boxed compares as `.boxed` does.
    pub fn orderAcross(self: KeyArr, a: usize, other: KeyArr, c: usize) std.math.Order {
        const an = !self.valid.get(a);
        const bn = !other.valid.get(c);
        if (an or bn) return nullOrder(an, bn, self.nulls_first);
        const ord: std.math.Order = switch (self.data) {
            .ints => |v| if (other.data == .ints) std.math.order(v[a], other.data.ints[c]) else return self.boxedAcross(a, other, c),
            .floats => |v| if (other.data == .floats) floatord.orderF64(v[a], other.data.floats[c]) else return self.boxedAcross(a, other, c),
            .decs, .d64 => switch (other.data) {
                .decs, .d64 => Decimal.order(.{ .unscaled = self.unscaledAt(a), .scale = self.scale }, .{ .unscaled = other.unscaledAt(c), .scale = other.scale }),
                else => return self.boxedAcross(a, other, c),
            },
            .strs => |v| if (other.data == .strs) std.mem.order(u8, v[a], other.data.strs[c]) else return self.boxedAcross(a, other, c),
            .boxed => return self.boxedAcross(a, other, c),
        };
        return if (self.desc) ord.invert() else ord;
    }

    fn unscaledAt(self: KeyArr, i: usize) i128 {
        return switch (self.data) {
            .decs => |v| v[i],
            .d64 => |v| v[i],
            else => unreachable,
        };
    }

    fn boxedAcross(self: KeyArr, a: usize, other: KeyArr, c: usize) std.math.Order {
        return keyOrder(self.col.getValue(a), other.col.getValue(c), self.desc, self.nulls_first);
    }

    pub fn order(self: KeyArr, a: usize, c: usize) std.math.Order {
        const an = !self.valid.get(a);
        const bn = !self.valid.get(c);
        if (an or bn) return nullOrder(an, bn, self.nulls_first);
        const ord: std.math.Order = switch (self.data) {
            .ints => |v| std.math.order(v[a], v[c]),
            .floats => |v| floatord.orderF64(v[a], v[c]),
            .decs => |v| std.math.order(v[a], v[c]),
            .d64 => |v| std.math.order(v[a], v[c]),
            .strs => |v| std.mem.order(u8, v[a], v[c]),
            .boxed => |col| return keyOrder(col.getValue(a), col.getValue(c), self.desc, self.nulls_first),
        };
        return if (self.desc) ord.invert() else ord;
    }
};

/// Row order by the keys, equal keys by row index: a total order, so an unstable
/// sort of rows held in input order gives the stable result.
pub const SortCtx = struct {
    arrs: []const KeyArr,

    pub fn lessThan(self: SortCtx, a: usize, c: usize) bool {
        for (self.arrs) |k| {
            const o = k.order(a, c);
            if (o != .eq) return o == .lt;
        }
        return a < c;
    }
};

/// Sort `idx`, rows of `arrs` in ascending order (all of them, or some as one group
/// of a join holds), by `arrs`, first key most significant, stably, with the radix
/// scheme the module header describes.
pub fn sortIdx(out_arena: std.mem.Allocator, idx: []usize, arrs: []const KeyArr) !void {
    return sortIdxThreads(out_arena, idx, arrs, 1);
}

pub fn sortIdxThreads(out_arena: std.mem.Allocator, idx: []usize, arrs: []const KeyArr, threads: usize) !void {
    return sortIdxMarked(out_arena, idx, arrs, threads, null);
}

/// Where sorted rows start a new group, read off the sort's own key words: `part[r]`
/// when row r's first `np` keys differ from row r-1's, `peer[r]` when any key does.
/// `ok` only when every key's words are the whole key (no long string prefix, no
/// comparison sort), so equal words are equal keys, as `KeyArr.order` tells them.
pub const Marks = struct { np: usize, part: []bool, peer: []bool, ok: bool = false };

/// `sortIdxThreads`, with `marks` filled where the keys' words tell them.
pub fn sortIdxMarked(out_arena: std.mem.Allocator, idx: []usize, arrs: []const KeyArr, threads: usize, marks: ?*Marks) !void {
    _ = out_arena;
    if (idx.len == 0 or arrs.len == 0) return;
    const boxed = for (arrs) |k| {
        if (k.data == .boxed) break true;
    } else false;
    if (boxed or idx.len > std.math.maxInt(u32)) return std.mem.sortUnstable(usize, idx, SortCtx{ .arrs = arrs }, SortCtx.lessThan);
    const exact = try orderRows(idx, arrs, 0, threads, marks, 0, 0);
    if (marks) |mk| if (exact) {
        mk.part[0] = true;
        mk.peer[0] = true;
        mk.ok = true;
    };
}

const OrderError = error{ OutOfMemory, Aborted };

/// How many times rows alike so far are ordered by what follows before they are left
/// to the comparator: each time takes at least a word more of a key, so only keys made
/// to share ever longer prefixes come near it.
const max_depth = 64;

/// Orders `idx`, in input order where the keys tie, by `arrs`, of whose first key,
/// when text, every row shares `from` bytes: split over `threads` when there are rows
/// enough. The marks of rows 1.. go in `marks` from `at` on. Whether every key's words
/// were the whole key, and so whether they were.
fn orderRows(idx: []usize, arrs: []const KeyArr, from: usize, threads: usize, marks: ?*Marks, at: usize, depth: u8) OrderError!bool {
    var scratch = std.heap.ArenaAllocator.init(pagecache.process);
    defer scratch.deinit();
    const plans = try scratch.allocator().alloc(KeyPlan, arrs.len);
    var exact = true;
    for (arrs, plans, 0..) |k, *p, i| {
        p.* = try KeyPlan.of(k, idx, if (i == 0) from else 0, threads);
        exact = exact and p.exact;
    }
    const m = if (exact) marks else null;
    if (!try @call(.never_inline, orderSplit, .{ idx, arrs, plans, exact, threads, m, at, depth }))
        try sortRows(idx, arrs, plans, exact, m, at, depth);
    return exact;
}

/// The words the radix passes' second buffer is moved off its start. Two large buffers
/// begin alike within their pages, and rows already in order are then read and written
/// at addresses that differ in high bits only, which a CPU's cache takes for one another.
const apart = 64;

/// Sorts `idx` stably: every row's key words (a null flag word first for a key
/// with nulls) and its row number are packed once, in `idx` order, into records
/// that an MSD byte radix then orders without reading a column again. Rows a long
/// text key's words leave alike are then ordered by what follows (`orderTies`).
fn sortRows(idx: []usize, arrs: []const KeyArr, plans: []const KeyPlan, exact: bool, marks: ?*Marks, at: usize, depth: u8) OrderError!void {
    {
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        const arena = scratch.allocator();
        const n = idx.len;
        var stride: usize = 1;
        for (plans) |p| stride += p.words + @intFromBool(p.nulls);
        const recs = try arena.alloc(u64, n * stride);
        const tmp = (try arena.alloc(u64, n * stride + apart))[apart..];
        var sl = driver.slices(0, n);
        while (try sl.next()) |s| for (idx[s[0]..s[1]], s[0]..) |row, r| {
            const rec = recs[r * stride ..][0..stride];
            var o: usize = 0;
            for (arrs, plans) |k, p| {
                if (p.nulls) {
                    rec[o] = @intFromBool(k.valid.get(row) == k.nulls_first);
                    o += 1;
                }
                for (0..p.words) |w| rec[o + w] = encWord(k, p, w, row);
                o += p.words;
            }
            rec[o] = row;
        };
        try msdSort(recs, tmp, stride, 0);
        sl = driver.slices(0, n);
        while (try sl.next()) |s| for (idx[s[0]..s[1]], s[0]..) |*x, r| {
            x.* = @intCast(recs[r * stride + stride - 1]);
        };
        if (marks) |mk| markGroups(recs, stride, plans, mk, at);
    }
    if (!exact) try orderTies(idx, arrs, plans, depth);
}

/// `mk`'s marks for rows 1.. of `recs` (sorted, `stride` words each, the row number
/// last), at `at` onwards: a row's first words up to the end of the leading `mk.np`
/// keys against the row before it, then the rest of its key words.
fn markGroups(recs: []const u64, stride: usize, plans: []const KeyPlan, mk: *Marks, at: usize) void {
    var po: usize = 0;
    for (plans[0..mk.np]) |p| po += p.words + @intFromBool(p.nulls);
    const nk = stride - 1;
    const n = recs.len / stride;
    for (1..n) |r| {
        const a = recs[(r - 1) * stride ..][0..nk];
        const b = recs[r * stride ..][0..nk];
        const part = !std.mem.eql(u64, a[0..po], b[0..po]);
        mk.part[at + r] = part;
        mk.peer[at + r] = part or !std.mem.eql(u64, a[po..], b[po..]);
    }
}

/// MSD radix over `recs`' key words a byte at a time from digit `d0`, the trailing
/// row number left as the tie-break. Bytes every record shares are skipped, found in
/// one pass per word; the scatter is stable, so records equal on every key keep the
/// order they came in, and a small bucket goes to an insertion sort on the words
/// with the row number last. Each pass runs in `driver.slices`, so a cancelled run
/// stops the sort within one.
pub fn msdSort(recs: []u64, tmp: []u64, stride: usize, d0: usize) error{Aborted}!void {
    const n = recs.len / stride;
    if (n < 2) return;
    const nkey = stride - 1;
    if (n <= 24) return insertionSort(recs, tmp[0..stride], stride, d0 / 8);
    var d = d0;
    while (d < nkey * 8) {
        const wi = d / 8;
        const first = recs[wi];
        var diff: u64 = 0;
        var sl = driver.slices(0, n);
        while (try sl.next()) |s| for (s[0]..s[1]) |r| {
            diff |= recs[r * stride + wi] ^ first;
        };
        const done: u6 = @intCast((d % 8) * 8);
        diff &= @as(u64, std.math.maxInt(u64)) >> done;
        if (diff == 0) {
            d = (wi + 1) * 8;
            continue;
        }
        d = wi * 8 + @clz(diff) / 8;
        break;
    } else return;
    const wi = d / 8;
    const sh: u6 = @intCast(56 - (d % 8) * 8);
    var counts = [_]usize{0} ** 257;
    var sl = driver.slices(0, n);
    while (try sl.next()) |s| for (s[0]..s[1]) |r| {
        counts[@as(usize, @intCast((recs[r * stride + wi] >> sh) & 0xff)) + 1] += 1;
    };
    for (1..257) |b| counts[b] += counts[b - 1];
    var fill: [256]usize = counts[0..256].*;
    sl = driver.slices(0, n);
    while (try sl.next()) |s| for (s[0]..s[1]) |r| {
        const b: usize = @intCast((recs[r * stride + wi] >> sh) & 0xff);
        @memcpy(tmp[fill[b] * stride ..][0..stride], recs[r * stride ..][0..stride]);
        fill[b] += 1;
    };
    sl = driver.slices(0, n);
    while (try sl.next()) |s| @memcpy(recs[s[0] * stride .. s[1] * stride], tmp[s[0] * stride .. s[1] * stride]);
    for (0..256) |b| {
        const lo = counts[b];
        const hi = counts[b + 1];
        if (hi - lo > 1) try msdSort(recs[lo * stride .. hi * stride], tmp[lo * stride .. hi * stride], stride, d + 1);
    }
}

fn insertionSort(recs: []u64, hold: []u64, stride: usize, from: usize) void {
    const n = recs.len / stride;
    var i: usize = 1;
    while (i < n) : (i += 1) {
        @memcpy(hold, recs[i * stride ..][0..stride]);
        var j = i;
        while (j > 0 and recLess(hold, recs[(j - 1) * stride ..][0..stride], from)) : (j -= 1)
            @memcpy(recs[j * stride ..][0..stride], recs[(j - 1) * stride ..][0..stride]);
        @memcpy(recs[j * stride ..][0..stride], hold);
    }
}

fn recLess(a: []const u64, b: []const u64, from: usize) bool {
    for (a[from..], b[from..]) |x, y| if (x != y) return x < y;
    return false;
}

/// The passes that deal rows to the sort's ranges, each run on chunks of the rows:
/// `scan` encodes one word of a key once and finds its bounds, `histogram` counts its
/// leading 11 bits, `count` sizes each chunk's share of every range and `scatter`
/// writes the rows there, chunk after chunk, so a range keeps input order.
/// `sortRange` then sorts one range.
const Deal = struct {
    k: KeyArr = undefined,
    p: KeyPlan = undefined,
    /// The word of the key dealt by.
    w: usize = 0,
    /// Each row's word, by its place in the input.
    words: []u64,
    /// The rows in input order, null when row i is the i-th.
    src: ?[]const usize,
    idx: []usize,
    nc: usize,
    lo: []u64,
    hi: []u64,
    nulls: []bool,
    hist: [][1 << 11]u32,
    pos: [][max_ranges]usize,
    lo_all: u64 = 0,
    shift: u6 = 0,
    of_digit: [1 << 11]u8 = undefined,
    null_range: u8 = 0,
    arrs: []const KeyArr,
    plans: []const KeyPlan,
    exact: bool,
    marks: ?*Marks = null,
    at: usize,
    depth: u8,
    start: [max_ranges + 1]usize = undefined,
    errs: [max_ranges]?OrderError = @splat(null),
    /// The rows past which a range is left for all the threads to split again.
    most: usize,

    const max_ranges = 255;

    /// The rows a range is cut toward, so sorting one is a bounded unit of work, which
    /// a cancelled run stops between (`par.each`), however many rows or threads.
    const range_rows = 1 << 20;

    /// The rows from which a sort is worth splitting over threads, fewer in a test so
    /// that it meets every way of splitting.
    const min_rows = if (@import("builtin").is_test) 1 << 10 else 1 << 17;

    fn rows(d: *const Deal, c: usize) [2]usize {
        return par.bounds(d.idx.len, d.nc, c);
    }

    fn rowAt(d: *const Deal, i: usize) usize {
        return if (d.src) |s| s[i] else i;
    }

    fn isNull(d: *const Deal, row: usize) bool {
        return d.p.nulls and !d.k.valid.get(row);
    }

    fn rangeOf(d: *const Deal, i: usize) u8 {
        if (d.isNull(d.rowAt(i))) return d.null_range;
        return d.of_digit[@intCast((d.words[i] - d.lo_all) >> d.shift)];
    }

    fn scan(d: *Deal, c: usize) void {
        const r = d.rows(c);
        var mn: u64 = std.math.maxInt(u64);
        var mx: u64 = 0;
        d.nulls[c] = false;
        for (r[0]..r[1]) |i| {
            const row = d.rowAt(i);
            if (d.isNull(row)) {
                d.nulls[c] = true;
                continue;
            }
            const w = encWord(d.k, d.p, d.w, row);
            d.words[i] = w;
            mn = @min(mn, w);
            mx = @max(mx, w);
        }
        d.lo[c] = mn;
        d.hi[c] = mx;
    }

    /// Takes the first word of the keys that the rows differ in, or a key that only
    /// some of them hold, as the one to deal by, and returns its key; null when every
    /// word is the same or an earlier key's words are not all of it.
    fn pick(d: *Deal, threads: usize) error{Aborted}!?usize {
        for (d.arrs, d.plans, 0..) |k, p, i| {
            d.k = k;
            d.p = p;
            for (0..p.words) |w| {
                d.w = w;
                try par.each(threads, d.nc, d, scan);
                const lo = std.mem.min(u64, d.lo);
                const hi = std.mem.max(u64, d.hi);
                if (lo < hi or (lo == hi and std.mem.indexOfScalar(bool, d.nulls, true) != null)) {
                    const bits: u32 = 64 - @clz(hi - lo);
                    d.lo_all = lo;
                    d.shift = @intCast(if (bits > 11) bits - 11 else 0);
                    return i;
                }
                if (lo > hi) break;
            }
            if (!p.exact) return null;
        }
        return null;
    }

    fn histogram(d: *Deal, c: usize) void {
        const r = d.rows(c);
        const h = &d.hist[c];
        @memset(h, 0);
        for (r[0]..r[1]) |i| {
            if (d.isNull(d.rowAt(i))) continue;
            h[@intCast((d.words[i] - d.lo_all) >> d.shift)] += 1;
        }
    }

    fn count(d: *Deal, c: usize) void {
        const r = d.rows(c);
        const at = &d.pos[c];
        @memset(at, 0);
        for (r[0]..r[1]) |i| at[d.rangeOf(i)] += 1;
    }

    fn scatter(d: *Deal, c: usize) void {
        const r = d.rows(c);
        const at = &d.pos[c];
        for (r[0]..r[1]) |i| {
            const g = d.rangeOf(i);
            d.idx[at[g]] = d.rowAt(i);
            at[g] += 1;
        }
    }

    fn range(d: *const Deal, g: usize) []usize {
        return d.idx[d.start[g]..d.start[g + 1]];
    }

    fn sortRange(d: *Deal, g: usize) void {
        const part = d.range(g);
        if (part.len < 2 or part.len > d.most) return;
        sortRows(part, d.arrs, d.plans, d.exact, d.marks, d.at + d.start[g], d.depth) catch |e| {
            d.errs[g] = e;
        };
    }
};

/// Deal rows, in input order, into ranges of the first key word they differ in, split
/// where a histogram puts about an even share in each, a few per thread so a slow core
/// takes fewer, and no more than about `range_rows` in each where the word's leading
/// bits spread them (nulls in a range of their own, first or last as the key places
/// them, and so one value of those bits that many rows share), and sort each range. One
/// holding more than a thread's share of the rows, as a common value or a far outlier
/// leaves, is split again over all the threads by what its rows still differ in. False
/// when not worth it or no word can split them.
fn orderSplit(idx: []usize, arrs: []const KeyArr, plans: []const KeyPlan, exact: bool, threads: usize, marks: ?*Marks, at: usize, depth: u8) OrderError!bool {
    const n = idx.len;
    if (threads < 2 or n < Deal.min_rows or depth >= max_depth) return false;
    const nc = par.chunks(n, 1 << 16);
    var scratch = std.heap.ArenaAllocator.init(pagecache.process);
    defer scratch.deinit();
    const arena = scratch.allocator();
    var d = Deal{
        .words = try arena.alloc(u64, n),
        .src = if (depth == 0 and n == arrs[0].col.len) null else try arena.dupe(usize, idx),
        .idx = idx,
        .nc = nc,
        .lo = try arena.alloc(u64, nc),
        .hi = try arena.alloc(u64, nc),
        .nulls = try arena.alloc(bool, nc),
        .hist = try arena.alloc([1 << 11]u32, nc),
        .pos = try arena.alloc([Deal.max_ranges]usize, nc),
        .arrs = arrs,
        .plans = plans,
        .exact = exact,
        .marks = marks,
        .at = at,
        .depth = depth,
        .most = @max(n / threads, Deal.min_rows * 2),
    };
    const key = try d.pick(threads) orelse return false;
    try par.each(threads, nc, &d, Deal.histogram);
    var hist = [_]u32{0} ** (1 << 11);
    var nonnull: usize = 0;
    for (d.hist) |h| for (&hist, h) |*t, x| {
        t.* += x;
        nonnull += x;
    };
    const want = @min(@max(threads * 4, (n + Deal.range_rows - 1) / Deal.range_rows), Deal.max_ranges - 1);
    var cur: usize = 0;
    var acc: usize = 0;
    var held: usize = 0;
    for (hist, &d.of_digit) |h, *dg| {
        if (held > 0 and h * want >= nonnull and cur + 1 < want) {
            cur += 1;
            held = 0;
        }
        dg.* = @intCast(cur);
        acc += h;
        held += h;
        if (cur + 1 < want and acc * want >= nonnull * (cur + 1)) {
            cur += 1;
            held = 0;
        }
    }
    const nranges = cur + 2;
    d.null_range = if (d.k.nulls_first) 0 else @intCast(cur + 1);
    if (d.k.nulls_first) {
        for (&d.of_digit) |*dg| dg.* += 1;
    }
    try par.each(threads, nc, &d, Deal.count);
    var size = [_]usize{0} ** Deal.max_ranges;
    for (d.pos) |pp| for (size[0..nranges], pp[0..nranges]) |*t, x| {
        t.* += x;
    };
    if (std.mem.max(usize, size[0..nranges]) == n) return false;
    d.start[0] = 0;
    for (0..nranges) |g| d.start[g + 1] = d.start[g] + size[g];
    var next: [Deal.max_ranges]usize = undefined;
    @memcpy(next[0..nranges], d.start[0..nranges]);
    for (d.pos) |*pp| for (pp[0..nranges], next[0..nranges]) |*x, *t| {
        const c = x.*;
        x.* = t.*;
        t.* += c;
    };
    try par.each(threads, nc, &d, Deal.scatter);
    _ = scratch.reset(.free_all);
    try par.each(threads, nranges, &d, Deal.sortRange);
    for (d.errs[0..nranges]) |e| if (e) |err| return err;
    var left: ?Marks = if (marks) |mk| .{ .np = mk.np -| key, .part = mk.part, .peer = mk.peer } else null;
    for (0..nranges) |g| if (d.range(g).len > d.most) {
        const whole = try orderRows(d.range(g), arrs[key..], plans[key].skip, threads, if (left) |*l| l else null, at + d.start[g], depth + 1);
        std.debug.assert(whole or !exact);
    };
    if (marks) |mk| for (1..nranges) |g| if (d.start[g] > 0 and d.start[g] < d.start[g + 1]) {
        mk.part[at + d.start[g]] = key < mk.np;
        mk.peer[at + d.start[g]] = true;
    };
    return true;
}

/// How a key's words are read off a row: `words` of them, `exact` when they are the
/// whole key, after a word that flags a null when some row holds one. A text key's
/// start past the `skip` bytes that every row's shares, so keys of one long prefix
/// (URLs, paths, timestamps kept as text) are told apart by their first words too.
const KeyPlan = struct {
    words: u8,
    exact: bool,
    nulls: bool,
    skip: usize = 0,

    const max_exact_str = 31;
    const prefix_words = 3;

    /// The plan of `k`, no boxed key, over the rows `idx`, which when it is text share
    /// its first `from` bytes.
    fn of(k: KeyArr, idx: []const usize, from: usize, threads: usize) error{ OutOfMemory, Aborted }!KeyPlan {
        const nulls = if (k.valid.allSet(k.col.len)) false else for (idx) |row| {
            if (!k.valid.get(row)) break true;
        } else false;
        return switch (k.data) {
            .ints, .floats, .d64 => .{ .words = 1, .exact = true, .nulls = nulls },
            .decs => .{ .words = 2, .exact = true, .nulls = nulls },
            .strs => |v| blk: {
                const t = try Text.of(v, if (nulls) k.valid else null, idx, from, threads);
                const words = (t.longest - t.skip) / 8 + 1;
                const exact = t.longest - t.skip <= max_exact_str and (t.longest <= max_exact_str or words <= prefix_words);
                break :blk .{ .words = if (exact) @intCast(words) else prefix_words, .exact = exact, .nulls = nulls, .skip = t.skip };
            },
            .boxed => unreachable,
        };
    }

    /// The longest of the texts at `idx`, and the bytes they all start with.
    const Text = struct {
        longest: usize = 0,
        skip: usize = 0,

        const Look = struct {
            v: []const []const u8,
            valid: ?column.Bitmap,
            idx: []const usize,
            from: usize,
            first: []const u8,
            nc: usize,
            longest: []usize,
            skip: []usize,

            fn f(x: *const Look, c: usize) void {
                const r = par.bounds(x.idx.len, x.nc, c);
                var longest: usize = 0;
                var same = x.first.len;
                for (x.idx[r[0]..r[1]]) |row| {
                    if (x.valid) |b| if (!b.get(row)) continue;
                    const s = x.v[row];
                    longest = @max(longest, s.len);
                    if (same == x.from) continue;
                    const n = @min(same, s.len);
                    same = if (std.mem.indexOfDiff(u8, x.first[x.from..n], s[x.from..n])) |d| x.from + d else n;
                }
                x.longest[c] = longest;
                x.skip[c] = same;
            }
        };

        fn of(v: []const []const u8, valid: ?column.Bitmap, idx: []const usize, from: usize, threads: usize) error{ OutOfMemory, Aborted }!Text {
            const first = for (idx) |row| {
                if (valid) |b| if (!b.get(row)) continue;
                break v[row];
            } else return .{};
            const nc = @min(par.chunks(idx.len, 1 << 16), max_chunks);
            var longest: [max_chunks]usize = undefined;
            var skip: [max_chunks]usize = undefined;
            try par.each(threads, nc, &Look{ .v = v, .valid = valid, .idx = idx, .from = from, .first = first, .nc = nc, .longest = &longest, .skip = &skip }, Look.f);
            return .{ .longest = std.mem.max(usize, longest[0..nc]), .skip = std.mem.min(usize, skip[0..nc]) };
        }

        const max_chunks = 64;
    };
};

/// Word `w` (0 most significant) of row `i`'s key. A null row's words are 0: the
/// flag word places it, and among nulls the key is all equal.
fn encWord(k: KeyArr, p: KeyPlan, w: usize, i: usize) u64 {
    if (p.nulls and !k.valid.get(i)) return 0;
    const word: u64 = switch (k.data) {
        .ints, .floats, .d64 => return orderedWord(k, i),
        .decs => |v| blk: {
            const u: u128 = @as(u128, @bitCast(v[i])) ^ (@as(u128, 1) << 127);
            break :blk if (w == 0) @intCast(u >> 64) else @truncate(u);
        },
        .strs => |v| blk: {
            const str = v[i];
            var b: [8]u8 = @splat(0);
            const lo = p.skip + w * 8;
            if (lo < str.len) {
                const take = @min(8, str.len - lo);
                @memcpy(b[0..take], str[lo..][0..take]);
            }
            if (p.exact and w + 1 == p.words) b[7] = @intCast(str.len - p.skip);
            break :blk std.mem.readInt(u64, &b, .big);
        },
        .boxed => unreachable,
    };
    return if (k.desc) ~word else word;
}

/// The rows alike on a key's words past which they are ordered by the words that
/// follow, and not one against another in full.
const tie_rows = 128;

/// Orders each run of rows that the words of a long text key left alike: by the bytes
/// after those words, and the keys after it, as `orderRows` does. A run is equal on
/// every key's words up to the first inexact key only, so a later key cannot decide
/// between rows that still differ in it. A few rows, nulls, and texts told apart only
/// by where they end (one followed by zero bytes) go to the comparator.
fn orderTies(idx: []usize, arrs: []const KeyArr, plans: []const KeyPlan, depth: u8) OrderError!void {
    var m: usize = 0;
    while (plans[m].exact) m += 1;
    const from = plans[m].skip + plans[m].words * 8;
    var start: usize = 0;
    while (start < idx.len) {
        var end = start + 1;
        while (end < idx.len and sameWords(arrs[0 .. m + 1], plans[0 .. m + 1], idx[start], idx[end])) end += 1;
        const run = idx[start..end];
        start = end;
        if (run.len < 2) continue;
        const deeper = run.len > tie_rows and depth < max_depth and arrs[m].valid.get(run[0]) and for (run) |row| {
            if (arrs[m].data.strs[row].len < from) break false;
        } else true;
        if (deeper) {
            _ = try orderRows(run, arrs[m..], from, 1, null, 0, depth + 1);
        } else std.mem.sortUnstable(usize, run, SortCtx{ .arrs = arrs }, SortCtx.lessThan);
    }
}

fn sameWords(arrs: []const KeyArr, plans: []const KeyPlan, a: usize, b: usize) bool {
    for (arrs, plans) |k, p| {
        if (k.valid.get(a) != k.valid.get(b)) return false;
        var w: usize = 0;
        while (w < p.words) : (w += 1) {
            if (encWord(k, p, w, a) != encWord(k, p, w, b)) return false;
        }
    }
    return true;
}

/// The u64 whose unsigned order is the key's: ints flip the sign bit, floats take
/// `floatord.orderedBits`; `desc` complements.
fn orderedWord(k: KeyArr, i: usize) u64 {
    const w: u64 = switch (k.data) {
        .ints, .d64 => |v| @as(u64, @bitCast(v[i])) ^ (1 << 63),
        .floats => |v| floatord.orderedBits(v[i]),
        else => unreachable,
    };
    return if (k.desc) ~w else w;
}

/// Row `i`'s key as one number whose unsigned order is the key's on its leading word:
/// the null flag `sortRows` writes above the first word `encWord` writes, a null's
/// word 0. The whole key for an integer, date, bool or float (`leadExact`); a
/// string's 8-byte prefix, a decimal's integer part (`decWord`) and any other kind's
/// 0, so equal leads still compare.
pub inline fn leadKey(k: KeyArr, i: usize) u128 {
    const valid = k.valid.get(i);
    const flag: u128 = @intFromBool(valid == k.nulls_first);
    if (!valid) return flag << 64;
    const w: u64 = switch (k.data) {
        .ints, .floats => orderedWord(k, i),
        .strs => encWord(k, .{ .words = 1, .exact = false, .nulls = false }, 0, i),
        .decs => |v| decWord(k, v[i]),
        .d64 => |v| decWord(k, v[i]),
        .boxed => 0,
    };
    return flag << 64 | w;
}

/// A decimal's integer part, `floor(unscaled / 10^scale)` clamped to an i64, as an
/// ordered word: floor and clamp keep order, so whatever two rows' scales, a lower
/// word is a lower decimal, and rows with one integer part compare in full. Leading
/// with 0 sent every comparison of a decimal key through the full compare.
fn decWord(k: KeyArr, u: i128) u64 {
    const narrow = std.math.cast(i64, u);
    const whole: i128 = if (k.scale == 0)
        u
    else if (narrow != null and k.scale <= 18)
        @divFloor(narrow.?, @as(i64, @intCast(decimal.pow10_i128[k.scale])))
    else if (k.scale < decimal.pow10_i128.len)
        @divFloor(u, decimal.pow10_i128[k.scale])
    else if (u < 0) -1 else 0;
    const c: i64 = @intCast(std.math.clamp(whole, std.math.minInt(i64), std.math.maxInt(i64)));
    const w = @as(u64, @bitCast(c)) ^ (1 << 63);
    return if (k.desc) ~w else w;
}

/// Whether `leadKey` of a column of `kind` is its whole key.
pub fn leadExact(kind: types.TypeKind) bool {
    return switch (kind) {
        .int, .time, .timestamp, .date, .bool, .float => true,
        else => false,
    };
}

fn nullOrder(an: bool, bn: bool, nulls_first: bool) std.math.Order {
    if (an and bn) return .eq;
    return if (an == nulls_first) .lt else .gt;
}

/// Order of two sort-key values: nulls before or after every value as `nulls_first`
/// says, `desc` flips non-null order. Shared by `SortCtx.lessThan` and Top-N.
pub fn keyOrder(va: Value, vb: Value, desc: bool, nulls_first: bool) std.math.Order {
    const an = va.isNull();
    const bn = vb.isNull();
    if (an or bn) return nullOrder(an, bn, nulls_first);
    const ord = eval.compareValues(va, vb) orelse return .eq;
    return if (desc) ord.invert() else ord;
}

/// The order of two rows on `keys`, the first key that tells them apart deciding.
pub fn rowOrder(keys: []const Sort.Key, a: []const Value, b: []const Value) std.math.Order {
    for (keys) |k| {
        const o = keyOrder(a[k.idx], b[k.idx], k.desc, k.nulls_first);
        if (o != .eq) return o;
    }
    return .eq;
}

test "sort: nulls first or last in either direction" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const batches = [_]Batch{
        try intBatch(a, &int_schema, &.{ 3, null }),
        try intBatch(a, &int_schema, &.{ 1, 2 }),
    };
    const cases = [_]struct { key: Sort.Key, want: []const ?i64 }{
        .{ .key = .{ .idx = 0, .desc = false, .nulls_first = false }, .want = &.{ 1, 2, 3, null } },
        .{ .key = .{ .idx = 0, .desc = false, .nulls_first = true }, .want = &.{ null, 1, 2, 3 } },
        .{ .key = .{ .idx = 0, .desc = true, .nulls_first = true }, .want = &.{ null, 3, 2, 1 } },
        .{ .key = .{ .idx = 0, .desc = true, .nulls_first = false }, .want = &.{ 3, 2, 1, null } },
    };
    for (cases) |c| {
        var ts = TestSource{ .schema_ = int_schema, .batches = &batches };
        var scan = Scan{ .src = ts.src() };
        var srt = Sort{ .child = .{ .scan = &scan }, .in_schema = &int_schema, .keys = &[_]Sort.Key{c.key} };
        try testing.expectEqualDeep(c.want, try drainInts(a, .{ .sort = &srt }));
    }
}

test "sortIdxThreads: the parallel split places the null range first or last as the key says" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x9a11);
    const rnd = prng.random();
    const n = (1 << 17) + 999;
    var b = column.Builder.init(a, types.Type.init(.int).asNullable());
    for (0..n) |_| try b.append(if (rnd.uintLessThan(u8, 7) == 0) .null else Value{ .int = rnd.intRangeAtMost(i64, -50_000, 50_000) });
    const col = try b.finish();
    for ([_]bool{ false, true }) |desc| for ([_]bool{ false, true }) |nf| {
        const arrs = [_]KeyArr{try KeyArr.prepare(a, col, .{ .idx = 0, .desc = desc, .nulls_first = nf })};
        const want = try a.alloc(usize, n);
        const got = try a.alloc(usize, n);
        for (want, got, 0..) |*x, *y, i| {
            x.* = i;
            y.* = i;
        }
        std.mem.sort(usize, want, SortCtx{ .arrs = &arrs }, SortCtx.lessThan);
        try sortIdxThreads(a, got, &arrs, 4);
        try testing.expectEqualSlices(usize, want, got);
        try testing.expectEqual(nf, !col.validity.get(got[0]));
    };
}

test "sortIdxMarked: the marks read off the key words start a group exactly where the keys change, serial or split; a long string key gives none" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x3a5c);
    const rnd = prng.random();
    for (0..48) |round| {
        const n = if (round % 8 == 7) (1 << 17) + rnd.uintLessThan(usize, 9000) else 1 + rnd.uintLessThan(usize, 500);
        const nkeys = 1 + rnd.uintLessThan(usize, 3);
        const long = round % 12 == 5;
        const arrs = try a.alloc(KeyArr, nkeys);
        for (arrs) |*k| {
            const kind = rnd.uintLessThan(u8, 5);
            const ty: types.Type = switch (kind) {
                0 => types.Type.init(.int),
                1 => types.Type.init(.float),
                2 => types.Type.decimal(18, 3),
                3 => types.Type.decimal(12, 2),
                else => types.Type.init(.string),
            };
            var b = column.Builder.init(a, ty.asNullable());
            for (0..n) |_| {
                if (rnd.uintLessThan(u8, 8) == 0) {
                    try b.append(.null);
                    continue;
                }
                try b.append(switch (kind) {
                    0 => Value{ .int = rnd.intRangeAtMost(i64, -4, 4) },
                    1 => Value{ .float = switch (rnd.uintLessThan(u8, 6)) {
                        0 => std.math.nan(f64),
                        1 => -0.0,
                        2 => 0.0,
                        else => @as(f64, @floatFromInt(rnd.intRangeAtMost(i64, -2, 2))) / 2,
                    } },
                    2 => Value{ .decimal = .{ .unscaled = rnd.intRangeAtMost(i128, -6, 6) * 10, .scale = rnd.uintLessThan(u8, 2) + 1 } },
                    3 => Value{ .decimal = .{ .unscaled = rnd.intRangeAtMost(i128, -5, 5), .scale = 2 } },
                    else => Value{ .string = blk: {
                        const len = rnd.uintLessThan(usize, 3);
                        const tail = try a.alloc(u8, len);
                        for (tail) |*c| c.* = "ab"[rnd.uintLessThan(usize, 2)];
                        break :blk if (long) try std.mem.concat(a, u8, &.{ if (rnd.boolean()) "a" else "b", "-key-longer-than-thirty-one-bytes-", tail }) else tail;
                    } },
                });
            }
            k.* = try KeyArr.prepare(a, try b.finish(), .{ .idx = 0, .desc = rnd.boolean(), .nulls_first = rnd.boolean() });
        }
        const idx = try a.alloc(usize, n);
        for (idx, 0..) |*x, i| x.* = i;
        var mk = Marks{ .np = rnd.uintLessThan(usize, nkeys + 1), .part = try a.alloc(bool, n), .peer = try a.alloc(bool, n) };
        try sortIdxMarked(a, idx, arrs, if (round % 8 == 7 or round % 2 == 0) 4 else 1, &mk);
        var has_long = false;
        for (arrs) |k| has_long = has_long or !(try KeyPlan.of(k, idx, 0, 1)).exact;
        try testing.expectEqual(!has_long, mk.ok);
        if (!mk.ok) continue;
        try testing.expect(mk.part[0] and mk.peer[0]);
        for (1..n) |r| {
            var same_p = true;
            for (arrs[0..mk.np]) |k| same_p = same_p and k.order(idx[r - 1], idx[r]) == .eq;
            var same_all = same_p;
            for (arrs[mk.np..]) |k| same_all = same_all and k.order(idx[r - 1], idx[r]) == .eq;
            testing.expectEqual(!same_p, mk.part[r]) catch |e| {
                std.debug.print("round {d} row {d} part\n", .{ round, r });
                return e;
            };
            testing.expectEqual(!same_all, mk.peer[r]) catch |e| {
                std.debug.print("round {d} row {d} peer\n", .{ round, r });
                return e;
            };
        }
    }
}

test "msdSort: a cancelled run stops a pass within one slice" {
    const n = 3 * driver.slice_steps;
    const recs = try testing.allocator.alloc(u64, n * 2);
    defer testing.allocator.free(recs);
    const tmp = try testing.allocator.alloc(u64, n * 2);
    defer testing.allocator.free(tmp);
    for (0..n) |r| {
        recs[2 * r] = (r * 7919) % 100_003;
        recs[2 * r + 1] = r;
    }
    driver.requestAbort();
    defer driver.resetAbort();
    try testing.expectError(error.Aborted, msdSort(recs, tmp, 2, 0));
}

test "Held.sortedColumn: a gather past one slice, a slice at a time, is the gather in one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const kv = @import("testing_util.zig").kvBatch;
    const schema = @import("testing_util.zig").join_left_schema;
    for ([_]usize{ 1, 4 }) |threads| {
        const h = try Held.create(testing.allocator);
        defer h.destroy();
        for (0..3) |c| {
            const n: usize = 50_000;
            const ints = try a.alloc(?i64, n);
            const strs = try a.alloc(?[]const u8, n);
            for (0..n) |r| {
                const v: i64 = @intCast((r * 7919 + c * 13) % 100_003);
                ints[r] = v;
                strs[r] = if (r % 17 == 0) null else try std.fmt.allocPrint(a, "w{d}", .{v});
            }
            try h.add(try kv(a, &schema, ints, strs));
        }
        try h.order(&.{.{ .idx = 0, .desc = false, .nulls_first = false }}, threads);
        const got = try h.sortedColumn(a, 1, threads);
        const srcs = try a.alloc(column.Column, h.chunks.items.len);
        for (srcs, h.chunks.items) |*x, b| x.* = b.columns[1];
        const want = try column.takeAcross(a, srcs, h.refs);
        try testing.expectEqual(want.len, got.len);
        for (0..want.len) |r| {
            const w = want.getValue(r);
            const g = got.getValue(r);
            if (w.isNull()) try testing.expect(g.isNull()) else try testing.expectEqualStrings(w.string, g.string);
        }
    }
}

test "linearize decomposes map-only pipelines source-to-sink; breakers refuse" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var ts = TestSource{ .schema_ = int_schema, .batches = &.{} };
    var scan = Scan{ .src = ts.src() };
    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var zero = ast.Expr{ .int_lit = 0 };
    var pred = ast.Expr{ .binary = .{ .op = .gt, .l = &fx, .r = &zero } };
    var flt = Filter{ .child = .{ .scan = &scan }, .pred = &pred, .back = a };
    const pcols = [_]Project.Col{.{ .source = .{ .passthrough = 0 }, .ty = types.Type.init(.int).asNullable() }};
    var proj = Project{ .child = .{ .filter = &flt }, .cols = &pcols, .out_schema = &int_schema };

    const lin = (try linearize(a, .{ .project = &proj })).?;
    try testing.expectEqual(@as(usize, 2), lin.stages.len);
    try testing.expect(lin.stages[0] == .filter);
    try testing.expect(lin.stages[1] == .project);
    try testing.expectEqual(@as(*anyopaque, &ts), lin.src.ptr);

    var srt = Sort{ .child = .{ .project = &proj }, .in_schema = &int_schema, .keys = &.{} };
    try testing.expect((try linearize(a, .{ .sort = &srt })) == null);
}

test "sortIdx: the radix words order rows exactly as the comparator does, on one thread or split across four" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0xba5a17);
    const rnd = prng.random();

    const long_base = "a-long-prefix-shared-by-many-";
    for (0..60) |round| {
        const n = if (round % 15 == 14) (1 << 17) + rnd.uintLessThan(usize, 9000) else 1 + rnd.uintLessThan(usize, 400);
        const nkeys = 1 + rnd.uintLessThan(usize, 3);
        const arrs = try a.alloc(KeyArr, nkeys);
        for (arrs) |*k| {
            const kind = rnd.uintLessThan(u8, 4);
            const ty: types.Type = switch (kind) {
                0 => types.Type.init(.int),
                1 => types.Type.init(.float),
                2 => types.Type.decimal(18, 3),
                else => types.Type.init(.string),
            };
            var b = column.Builder.init(a, ty.asNullable());
            for (0..n) |_| {
                if (rnd.uintLessThan(u8, 8) == 0) {
                    try b.append(.null);
                    continue;
                }
                try b.append(switch (kind) {
                    0 => Value{ .int = rnd.intRangeAtMost(i64, -5, 5) * @as(i64, if (rnd.boolean()) 1 else std.math.maxInt(i64) / 7) },
                    1 => Value{ .float = switch (rnd.uintLessThan(u8, 6)) {
                        0 => std.math.nan(f64),
                        1 => -0.0,
                        2 => 0.0,
                        else => @as(f64, @floatFromInt(rnd.intRangeAtMost(i64, -3, 3))) / 2,
                    } },
                    2 => Value{ .decimal = .{ .unscaled = rnd.intRangeAtMost(i128, -30, 30), .scale = rnd.uintLessThan(u8, 3) } },
                    else => Value{ .string = blk: {
                        const len = rnd.uintLessThan(usize, 4);
                        const tail = try a.alloc(u8, len);
                        for (tail) |*c| c.* = "ab\x00"[rnd.uintLessThan(usize, 3)];
                        break :blk if (rnd.boolean()) try std.mem.concat(a, u8, &.{ long_base, tail }) else tail;
                    } },
                });
            }
            k.* = try KeyArr.prepare(a, try b.finish(), .{ .idx = 0, .desc = rnd.boolean(), .nulls_first = rnd.boolean() });
        }
        const want = try a.alloc(usize, n);
        const got = try a.alloc(usize, n);
        for (want, got, 0..) |*x, *y, i| {
            x.* = i;
            y.* = i;
        }
        std.mem.sort(usize, want, SortCtx{ .arrs = arrs }, SortCtx.lessThan);
        try sortIdxThreads(a, got, arrs, if (round % 2 == 0) 4 else 1);
        testing.expectEqualSlices(usize, want, got) catch |e| {
            std.debug.print("sortIdx mismatch in round {d}\n", .{round});
            return e;
        };
    }
}

/// A text key of one of the shapes that a sort by leading words finds hard, `shape`
/// from 0 to 7: one long prefix; the same but for a row in 5000; two prefixes that part
/// late; a prefix every text continues by its own length; texts told apart by zero
/// bytes at their end; one common value; many prefixes; short texts.
fn hardText(a: std.mem.Allocator, rnd: std.Random, shape: usize, many: usize) ![]const u8 {
    const url = "https://www.example.com/products/";
    const n = rnd.uintLessThan(usize, many);
    return switch (shape) {
        0 => std.fmt.allocPrint(a, url ++ "{d}", .{n}),
        1 => if (rnd.uintLessThan(usize, 5000) == 0) std.fmt.allocPrint(a, "ftp://{d}", .{n}) else std.fmt.allocPrint(a, url ++ "{d}", .{n}),
        2 => std.fmt.allocPrint(a, url ++ "a-rather-long-category-name/{s}/{d}", .{ if (rnd.boolean()) "left" else "right", n }),
        3 => blk: {
            const t = try a.alloc(u8, 20 + rnd.uintLessThan(usize, 300));
            @memset(t, 'x');
            if (rnd.boolean()) t[t.len - 1] = 'y';
            break :blk t;
        },
        4 => blk: {
            const t = try a.alloc(u8, rnd.uintLessThan(usize, 60));
            @memset(t, 0);
            break :blk std.mem.concat(a, u8, &.{ "ab", t });
        },
        5 => if (rnd.uintLessThan(usize, 10) > 0) url ++ "the-one-everybody-looks-at" else std.fmt.allocPrint(a, "{d}", .{n}),
        6 => std.fmt.allocPrint(a, "https://host-{d}.example.com/a/b/c/d/e/f/g/{d}", .{ n % 7, n / 7 }),
        else => std.fmt.allocPrint(a, "{d}", .{n}),
    };
}

/// A number key of one of the shapes that leave one range of the sort with most rows,
/// `shape` from 0 to 4: a far outlier; one common value; outliers at every scale; one
/// value; a spread.
fn hardInt(rnd: std.Random, shape: usize) i64 {
    const near = rnd.intRangeLessThan(i64, 0, 1000);
    return switch (shape) {
        0 => if (rnd.uintLessThan(usize, 2000) == 0) std.math.maxInt(i64) else near,
        1 => if (rnd.uintLessThan(usize, 10) > 0) 7 else near,
        2 => if (rnd.uintLessThan(usize, 20) == 0) std.math.shl(i64, 1, rnd.uintLessThan(u6, 63)) else near,
        3 => 42,
        else => @bitCast(rnd.int(u64)),
    };
}

test "fuzz: rows of shared prefixes, common values, far outliers and mostly nulls are ordered as the comparator orders them, their groups marked, on one thread or several" {
    var run = @import("../../testing/fuzzutil.zig").Run.start(160);
    var prng = std.Random.DefaultPrng.init(0x50f7_0e57);
    const rnd = prng.random();
    var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer ar.deinit();
    const a = ar.allocator();
    while (run.next()) |round| {
        _ = ar.reset(.retain_capacity);
        const n = if (round % 40 == 39) (1 << 17) + rnd.uintLessThan(usize, 90_000) else 1 + rnd.uintLessThan(usize, 12_000);
        const arrs = try a.alloc(KeyArr, 1 + rnd.uintLessThan(usize, 3));
        for (arrs) |*k| {
            const shape = rnd.uintLessThan(usize, 13);
            const nulls: usize = switch (rnd.uintLessThan(u8, 4)) {
                0 => 0,
                1 => 90,
                2 => 100,
                else => 5,
            };
            const held = if (nulls == 100 and rnd.uintLessThan(u8, 4) > 0) 0 else nulls;
            var b = column.Builder.init(a, types.Type.init(if (shape < 8) .string else .int).asNullable());
            const many = ([_]usize{ 3, 400, 1 << 30 })[rnd.uintLessThan(usize, 3)];
            for (0..n) |_| {
                if (rnd.uintLessThan(usize, 100) < held) {
                    try b.append(.null);
                } else if (shape < 8) {
                    try b.append(.{ .string = try hardText(a, rnd, shape, many) });
                } else try b.append(.{ .int = hardInt(rnd, shape - 8) });
            }
            k.* = try KeyArr.prepare(a, try b.finish(), .{ .idx = 0, .desc = rnd.boolean(), .nulls_first = rnd.boolean() });
        }
        var rows = std.array_list.Managed(usize).init(a);
        const some = rnd.uintLessThan(u8, 3) == 0;
        for (0..n) |i| if (!some or rnd.uintLessThan(u8, 4) > 0) try rows.append(i);
        if (rows.items.len == 0) continue;
        const want = try a.dupe(usize, rows.items);
        std.mem.sort(usize, want, SortCtx{ .arrs = arrs }, SortCtx.lessThan);
        for ([_]usize{ 1, 4 }) |threads| {
            const got = try a.dupe(usize, rows.items);
            var mk = Marks{ .np = rnd.uintLessThan(usize, arrs.len + 1), .part = try a.alloc(bool, n), .peer = try a.alloc(bool, n) };
            try sortIdxMarked(a, got, arrs, threads, &mk);
            errdefer std.debug.print("round {d}, {d} rows, {d} keys, {d} threads\n", .{ round, n, arrs.len, threads });
            try testing.expect(std.mem.eql(usize, want, got));
            if (!mk.ok) continue;
            for (1..got.len) |r| {
                const part = for (arrs[0..mk.np]) |k| {
                    if (k.order(got[r - 1], got[r]) != .eq) break true;
                } else false;
                const peer = part or for (arrs[mk.np..]) |k| {
                    if (k.order(got[r - 1], got[r]) != .eq) break true;
                } else false;
                try testing.expect(part == mk.part[r] and peer == mk.peer[r]);
            }
        }
    }
}

const mixed_schema = types.Schema{ .fields = &.{
    .{ .name = "i", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "f", .ty = types.Type.init(.float).asNullable() },
    .{ .name = "d", .ty = types.Type.decimal(38, 4).asNullable() },
    .{ .name = "s", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "b", .ty = types.Type.init(.bool).asNullable() },
    .{ .name = "dt", .ty = types.Type.init(.date).asNullable() },
    .{ .name = "seq", .ty = types.Type.init(.int) },
} };

/// Batches of `mixed_schema` with few distinct keys, so ties are common: nulls, NaN,
/// both zeros, decimals whose widest scale differs from batch to batch, and strings
/// past the radix prefix. `seq` numbers the rows, so stability shows in the output.
fn mixedBatches(a: std.mem.Allocator, rnd: std.Random, nbatches: usize, max_rows: usize) ![]Batch {
    const out = try a.alloc(Batch, nbatches);
    const fields = mixed_schema.fields;
    var seq: i64 = 0;
    for (out, 0..) |*bt, bi| {
        const rows = rnd.uintLessThan(usize, max_rows + 1);
        var bs: [fields.len]column.Builder = undefined;
        for (&bs, fields) |*b, f| b.* = column.Builder.init(a, f.ty);
        const top_scale: u8 = @intCast(bi % 4);
        for (0..rows) |_| {
            const tail = try a.alloc(u8, rnd.uintLessThan(usize, 3));
            for (tail) |*c| c.* = "ab\x00"[rnd.uintLessThan(usize, 3)];
            const row = [fields.len]Value{
                if (rnd.uintLessThan(u8, 6) == 0) .null else .{ .int = rnd.intRangeAtMost(i64, -3, 3) },
                if (rnd.uintLessThan(u8, 6) == 0) .null else .{ .float = switch (rnd.uintLessThan(u8, 5)) {
                    0 => std.math.nan(f64),
                    1 => -0.0,
                    2 => 0.0,
                    else => @as(f64, @floatFromInt(rnd.intRangeAtMost(i64, -2, 2))) / 2,
                } },
                if (rnd.uintLessThan(u8, 6) == 0) .null else .{ .decimal = .{ .unscaled = rnd.intRangeAtMost(i128, -20, 20), .scale = rnd.uintLessThan(u8, top_scale + 1) } },
                if (rnd.uintLessThan(u8, 6) == 0) .null else .{ .string = if (rnd.boolean()) try std.mem.concat(a, u8, &.{ "a-long-prefix-shared-by-many-rows-", tail }) else tail },
                if (rnd.uintLessThan(u8, 6) == 0) .null else .{ .bool = rnd.boolean() },
                if (rnd.uintLessThan(u8, 6) == 0) .null else .{ .date = rnd.intRangeAtMost(i32, -2, 2) },
                .{ .int = seq },
            };
            seq += 1;
            for (&bs, row) |*b, v| try b.append(v);
        }
        const cols = try a.alloc(column.Column, fields.len);
        for (cols, &bs) |*c, *b| c.* = try b.finish();
        bt.* = .{ .schema = &mixed_schema, .columns = cols, .len = rows };
    }
    return out;
}

const SortRun = struct { space: ?Space = null, spill_at: usize = std.math.maxInt(usize), fan_in: usize = 64, batch_rows: usize = 1 << 16, runs: ?*usize = null };

fn drainSorted(a: std.mem.Allocator, batches: []const Batch, keys: []const Sort.Key, cfg: SortRun) ![]const []const Value {
    var ts = TestSource{ .schema_ = mixed_schema, .batches = batches };
    var scan = Scan{ .src = ts.src() };
    var srt = Sort{
        .child = .{ .scan = &scan },
        .in_schema = &mixed_schema,
        .keys = keys,
        .space = cfg.space,
        .spill_at = cfg.spill_at,
        .fan_in = cfg.fan_in,
        .batch_rows = cfg.batch_rows,
        .gpa = testing.allocator,
    };
    errdefer srt.dropMerge();
    defer if (cfg.runs) |r| {
        r.* = srt.runs;
    };
    var rows = std.array_list.Managed([]const Value).init(a);
    while (try srt.next(a)) |b| {
        if (cfg.space != null and b.len > cfg.batch_rows and srt.merge != null) return error.TestUnexpectedResult;
        for (0..b.len) |r| {
            const row = try a.alloc(Value, b.columns.len);
            for (row, b.columns) |*v, c| v.* = c.getValue(r);
            try rows.append(row);
        }
    }
    return rows.toOwnedSlice();
}

fn expectSameRows(want: []const []const Value, got: []const []const Value) !void {
    try testing.expectEqual(want.len, got.len);
    for (want, got, 0..) |w, g, r| {
        for (w, g) |x, y| {
            const same = if (x == .float and y == .float)
                @as(u64, @bitCast(x.float)) == @as(u64, @bitCast(y.float))
            else
                std.meta.activeTag(x) == std.meta.activeTag(y) and switch (x) {
                    .string => std.mem.eql(u8, x.string, y.string),
                    else => std.meta.eql(x, y),
                };
            if (!same) {
                std.debug.print("row {d}: want {any} got {any}\n", .{ r, x, y });
                return error.TestUnexpectedResult;
            }
        }
    }
}

test "sort spill: merged runs give the in-memory order row for row on mixed keys, nulls and ties" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x5011);
    const rnd = prng.random();

    for (0..40) |round| {
        const td = try SpillDir.init(std.math.maxInt(u64));
        defer td.deinit();
        const batches = try mixedBatches(a, rnd, 5 + rnd.uintLessThan(usize, 30), 60);
        const nkeys = 1 + rnd.uintLessThan(usize, 3);
        const keys = try a.alloc(Sort.Key, nkeys);
        for (keys) |*k| k.* = .{ .idx = rnd.uintLessThan(usize, 6), .desc = rnd.boolean(), .nulls_first = rnd.boolean() };
        const cfg = SortRun{
            .space = td.ds.space(),
            .spill_at = ([_]usize{ 0, 500, 2000, 6000 })[round % 4],
            .fan_in = ([_]usize{ 2, 3, 64 })[round % 3],
            .batch_rows = ([_]usize{ 1, 7, 1 << 16 })[(round / 3) % 3],
        };
        const want = try drainSorted(a, batches, keys, .{});
        const got = try drainSorted(a, batches, keys, cfg);
        expectSameRows(want, got) catch |e| {
            std.debug.print("spill mismatch in round {d}\n", .{round});
            return e;
        };
        try testing.expectEqual(@as(usize, 0), try td.count());
    }
}

test "sort spill: a sort holds its rows and what ordering them takes within spill_at, and merges the last run from where it is held" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x5012);
    const batches = try mixedBatches(a, prng.random(), 600, 60);
    var total: usize = 0;
    for (batches) |b| total += b.heapBytes();
    const Peak = struct {
        live: usize = 0,
        peak: usize = 0,
        fn allocator(self: *@This()) std.mem.Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
        }
        fn note(self: *@This(), grew: usize, shrank: usize) void {
            self.live = self.live + grew - shrank;
            self.peak = @max(self.peak, self.live);
        }
        fn alloc(p: *anyopaque, n: usize, al: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(p));
            const r = testing.allocator.rawAlloc(n, al, ra) orelse return null;
            self.note(n, 0);
            return r;
        }
        fn resize(p: *anyopaque, m: []u8, al: std.mem.Alignment, n: usize, ra: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            if (!testing.allocator.rawResize(m, al, n, ra)) return false;
            self.note(n, m.len);
            return true;
        }
        fn remap(p: *anyopaque, m: []u8, al: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(p));
            const r = testing.allocator.rawRemap(m, al, n, ra) orelse return null;
            self.note(n, m.len);
            return r;
        }
        fn free(p: *anyopaque, m: []u8, al: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(p));
            testing.allocator.rawFree(m, al, ra);
            self.note(0, m.len);
        }
    };
    const keys = [_]Sort.Key{ .{ .idx = 3, .desc = false, .nulls_first = true }, .{ .idx = 6, .desc = true, .nulls_first = false } };
    const td = try SpillDir.init(std.math.maxInt(u64));
    defer td.deinit();
    var pk = Peak{};
    const spill_at = total * 11 / 20;
    var ts = TestSource{ .schema_ = mixed_schema, .batches = batches };
    var scan = Scan{ .src = ts.src() };
    var srt = Sort{ .child = .{ .scan = &scan }, .in_schema = &mixed_schema, .keys = &keys, .space = td.ds.space(), .spill_at = spill_at, .gpa = pk.allocator() };
    errdefer srt.dropMerge();
    var rows: usize = 0;
    while (try srt.next(a)) |b| rows += b.len;
    try testing.expect(srt.runs > 1);
    var want: usize = 0;
    for (batches) |b| want += b.len;
    try testing.expectEqual(want, rows);
    try testing.expect(pk.peak < spill_at * 2);
}

test "sort spill: a run count just past the fan-in merges the fewest runs again, not every one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x5013);
    const rnd = prng.random();
    var kept = std.array_list.Managed(Batch).init(a);
    for (try mixedBatches(a, rnd, 12, 400)) |b| if (b.len > 0) try kept.append(b);
    const batches = kept.items;
    const keys = [_]Sort.Key{.{ .idx = 3, .desc = false, .nulls_first = true }};
    var peaks: [2]u64 = undefined;
    var rows: [2][]const []const Value = undefined;
    for ([_]usize{ 64, batches.len - 1 }, &peaks, &rows) |fan_in, *peak, *got| {
        const td = try SpillDir.init(std.math.maxInt(u64));
        defer td.deinit();
        var runs: usize = 0;
        got.* = try drainSorted(a, batches, &keys, .{ .space = td.ds.space(), .spill_at = 0, .fan_in = fan_in, .runs = &runs });
        try testing.expectEqual(batches.len, runs);
        peak.* = td.ds.space().peak();
    }
    try expectSameRows(rows[0], rows[1]);
    try testing.expect(peaks[1] * 10 < peaks[0] * 12);
}

test "sort spill: many runs merge in passes past the fan-in, ascending and descending" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0xfa41);
    const rnd = prng.random();

    const batches = try mixedBatches(a, rnd, 90, 40);
    var written: usize = 0;
    for (batches) |b| written += @intFromBool(b.len > 0);
    for ([_]bool{ false, true }) |desc| {
        const keys = [_]Sort.Key{ .{ .idx = 0, .desc = desc, .nulls_first = !desc }, .{ .idx = 3, .desc = !desc, .nulls_first = !desc } };
        const want = try drainSorted(a, batches, &keys, .{});
        for ([_]usize{ 2, 3, 5, 64 }) |fan_in| {
            const td = try SpillDir.init(std.math.maxInt(u64));
            defer td.deinit();
            var runs: usize = 0;
            const got = try drainSorted(a, batches, &keys, .{ .space = td.ds.space(), .spill_at = 0, .fan_in = fan_in, .batch_rows = 16, .runs = &runs });
            try expectSameRows(want, got);
            try testing.expectEqual(written, runs);
            try testing.expect(td.ds.peak.load(.monotonic) > 0);
            try testing.expectEqual(@as(u64, 0), td.ds.used.load(.monotonic));
            try testing.expectEqual(@as(usize, 0), try td.count());
        }
    }
}

test "sort spill: duplicate keys keep input order across runs" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const td = try SpillDir.init(std.math.maxInt(u64));
    defer td.deinit();

    const kv_schema = types.Schema{ .fields = &.{
        .{ .name = "k", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "v", .ty = types.Type.init(.string).asNullable() },
    } };
    const kvBatch = @import("testing_util.zig").kvBatch;
    const batches = [_]Batch{
        try kvBatch(a, &kv_schema, &.{ 2, null, 1 }, &.{ "a", "b", "c" }),
        try kvBatch(a, &kv_schema, &.{ 1, 2 }, &.{ "d", "e" }),
        try kvBatch(a, &kv_schema, &.{ null, 2, 1 }, &.{ "f", "g", "h" }),
        try kvBatch(a, &kv_schema, &.{2}, &.{"i"}),
    };
    var ts = TestSource{ .schema_ = kv_schema, .batches = &batches };
    var scan = Scan{ .src = ts.src() };
    var srt = Sort{
        .child = .{ .scan = &scan },
        .in_schema = &kv_schema,
        .keys = &[_]Sort.Key{.{ .idx = 0, .desc = true, .nulls_first = false }},
        .space = td.ds.space(),
        .spill_at = 0,
        .fan_in = 2,
        .batch_rows = 2,
        .gpa = testing.allocator,
    };
    errdefer srt.dropMerge();
    var vs = std.array_list.Managed([]const u8).init(a);
    while (try srt.next(a)) |b| {
        for (0..b.len) |r| try vs.append(b.columns[1].data.bytes.at(r));
    }
    const want = [_][]const u8{ "a", "e", "g", "i", "c", "d", "h", "b", "f" };
    try testing.expectEqual(want.len, vs.items.len);
    for (want, vs.items) |w, g| try testing.expectEqualStrings(w, g);
    try testing.expectEqual(@as(usize, 0), try td.count());
}

test "sort spill: empty input, empty batches and a single batch" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const td = try SpillDir.init(std.math.maxInt(u64));
    defer td.deinit();
    const keys = [_]Sort.Key{.{ .idx = 0, .desc = false, .nulls_first = false }};
    const cfg = SortRun{ .space = td.ds.space(), .spill_at = 0, .batch_rows = 3 };

    try testing.expectEqual(@as(usize, 0), (try drainSorted(a, &.{}, &keys, cfg)).len);
    var prng = std.Random.DefaultPrng.init(7);
    const empties = try mixedBatches(a, prng.random(), 4, 0);
    try testing.expectEqual(@as(usize, 0), (try drainSorted(a, empties, &keys, cfg)).len);

    const one = try mixedBatches(a, prng.random(), 1, 50);
    try expectSameRows(try drainSorted(a, one, &keys, .{}), try drainSorted(a, one, &keys, cfg));
    try testing.expectEqual(@as(usize, 0), try td.count());
}

test "sort spill: a disk cap too small fails with SpillCapExceeded and leaves no files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const td = try SpillDir.init(2048);
    defer td.deinit();
    var prng = std.Random.DefaultPrng.init(11);
    const batches = try mixedBatches(a, prng.random(), 20, 40);
    const keys = [_]Sort.Key{.{ .idx = 1, .desc = false, .nulls_first = true }};
    try testing.expectError(error.SpillCapExceeded, drainSorted(a, batches, &keys, .{ .space = td.ds.space(), .spill_at = 0 }));
    try testing.expectEqual(@as(usize, 0), try td.count());
}

test "sort spill: input under the limit is sorted in memory without touching the space" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const td = try SpillDir.init(std.math.maxInt(u64));
    defer td.deinit();
    var prng = std.Random.DefaultPrng.init(3);
    const batches = try mixedBatches(a, prng.random(), 10, 30);
    const keys = [_]Sort.Key{ .{ .idx = 3, .desc = false, .nulls_first = false }, .{ .idx = 2, .desc = true, .nulls_first = true } };
    try expectSameRows(try drainSorted(a, batches, &keys, .{}), try drainSorted(a, batches, &keys, .{ .space = td.ds.space(), .spill_at = 1 << 30 }));
    try testing.expectEqual(@as(u64, 0), td.ds.used.load(.monotonic));
}

test "sort: the in-memory sort streams bounded batches gathered from its own copy, and frees it early or at the end" {
    const util = @import("testing_util.zig");
    const keys = [_]Sort.Key{.{ .idx = 0, .desc = false, .nulls_first = false }};
    const td = try SpillDir.init(std.math.maxInt(u64));
    defer td.deinit();
    for ([_]?Space{ null, td.ds.space() }) |space| for ([_]usize{ 3, std.math.maxInt(usize) }) |pulls| {
        var src = util.PullSource{ .schema_ = util.join_right_schema, .count = 64, .rows = 256 };
        var scan = Scan{ .src = src.src() };
        var srt = Sort{ .child = .{ .scan = &scan }, .in_schema = &util.join_right_schema, .keys = &keys, .space = space, .spill_at = 1 << 30, .batch_rows = 1000, .gpa = testing.allocator };
        const top: Op = .{ .sort = &srt };
        errdefer top.release();
        var pull = std.heap.ArenaAllocator.init(testing.allocator);
        defer pull.deinit();
        var want: i64 = 1;
        var n: usize = 0;
        while (n < pulls) : (n += 1) {
            _ = pull.reset(.retain_capacity);
            const b = (try top.next(pull.allocator())) orelse break;
            try testing.expect(b.len <= 1000);
            for (0..b.len) |r| {
                try testing.expectEqual(want, b.columns[0].getValue(r).int);
                var buf: [48]u8 = undefined;
                try testing.expectEqualStrings(try std.fmt.bufPrint(&buf, "{d:0>48}", .{@as(u64, @intCast(want))}), b.columns[1].getValue(r).string);
                want += 1;
            }
            try testing.expect(pull.queryCapacity() < 256 * 1024);
        }
        if (pulls > 3) try testing.expectEqual(@as(i64, 64 * 256 + 1), want);
        top.release();
        try testing.expect(srt.held == null);
    };
}

test "sort spill: a consumer that stops early leaves no file, charge or memory once the tree is released" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(17);
    const batches = try mixedBatches(a, prng.random(), 30, 40);
    const keys = [_]Sort.Key{.{ .idx = 1, .desc = false, .nulls_first = true }};
    for ([_]usize{ 0, 1, 2, std.math.maxInt(usize) }) |pulls| {
        const td = try SpillDir.init(std.math.maxInt(u64));
        defer td.deinit();
        var ts = TestSource{ .schema_ = mixed_schema, .batches = batches };
        var scan = Scan{ .src = ts.src() };
        var srt = Sort{ .child = .{ .scan = &scan }, .in_schema = &mixed_schema, .keys = &keys, .space = td.ds.space(), .spill_at = 200, .fan_in = 4, .batch_rows = 8, .gpa = testing.allocator };
        var lim = @import("../op.zig").Limit{ .child = .{ .sort = &srt }, .remaining = std.math.maxInt(u64), .to_skip = 0 };
        const top: Op = .{ .limit = &lim };
        var n: usize = 0;
        while (n < pulls) : (n += 1) {
            if (try top.next(a) == null) break;
        }
        if (pulls == 1) try testing.expect(srt.merge != null and try td.count() > 0);
        top.release();
        top.release();
        try testing.expectEqual(@as(usize, 0), try td.count());
        try testing.expectEqual(@as(u64, 0), td.ds.used.load(.monotonic));
        try testing.expect(try top.next(a) == null);
    }
}

test "sort spill: a merge pass that fails gives back no more disk than it charged" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(23);
    const batches = try mixedBatches(a, prng.random(), 24, 40);
    const keys = [_]Sort.Key{.{ .idx = 1, .desc = false, .nulls_first = true }};
    const Counting = struct {
        inner: Space,
        charged: u64 = 0,
        released: u64 = 0,

        fn space(self: *@This()) Space {
            return .{ .ctx = self, .createFn = create, .chargeFn = charge, .releaseFn = release };
        }
        fn create(ctx: *anyopaque, arena: std.mem.Allocator, tag: []const u8) anyerror!Space.File {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.inner.create(arena, tag);
        }
        fn charge(ctx: *anyopaque, bytes: u64) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.inner.charge(bytes);
            self.charged += bytes;
        }
        fn release(ctx: *anyopaque, bytes: u64) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.inner.release(bytes);
            self.released += bytes;
        }
    };
    const probe = try SpillDir.init(std.math.maxInt(u64));
    const peak = blk: {
        defer probe.deinit();
        _ = try drainSorted(a, batches, &keys, .{ .space = probe.ds.space(), .spill_at = 0, .fan_in = 1 << 20 });
        break :blk probe.ds.peak.load(.monotonic);
    };
    const td = try SpillDir.init(peak + 1);
    defer td.deinit();
    var cs = Counting{ .inner = td.ds.space() };
    try testing.expectError(error.SpillCapExceeded, drainSorted(a, batches, &keys, .{ .space = cs.space(), .spill_at = 0, .fan_in = 2 }));
    try testing.expectEqual(cs.charged, cs.released);
    try testing.expectEqual(@as(usize, 0), try td.count());
}

test "runRows: a run's batches shrink so a merge's sources fit in spill_at, between 1024 rows and batch_rows" {
    const s = Sort{ .child = undefined, .in_schema = &int_schema, .keys = &.{}, .spill_at = 8 << 20, .fan_in = 64 };
    try testing.expectEqual(@as(usize, 2730), s.runRows(24 << 20, 1 << 20));
    try testing.expectEqual(@as(usize, 1024), s.runRows(1 << 30, 1 << 20));
    try testing.expectEqual(@as(usize, 1 << 16), (Sort{ .child = undefined, .in_schema = &int_schema, .keys = &.{} }).runRows(24 << 20, 1 << 20));
    try testing.expectEqual(@as(usize, 7), (Sort{ .child = undefined, .in_schema = &int_schema, .keys = &.{}, .spill_at = 0, .batch_rows = 7 }).runRows(100, 10));
}
