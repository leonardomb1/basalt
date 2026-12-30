//! Morsels: the units a pipeline's source divides into, each read whole by one
//! worker, the workers claiming them from one atomic cursor until none are left. A
//! Parquet source divides at row groups (at files for a remote folder or a table of
//! many files), a CSV, NDJSON or record file into newline-aligned byte ranges of
//! `RunOptions.morsel_bytes`, a SQL read into key ranges. A file's cut depends on the
//! file alone, never on `-j`, so what is built per morsel and combined in morsel order
//! is the same at every `-j`; a CSV cut once per thread left a P/E-core run waiting
//! on its slowest core. The workers number min(-j, morsels); one runs on the caller.
//! `drive` runs a pipeline of them into a `ParallelSink`, a breaker's input side.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const LaneJoin = @import("join.zig").LaneJoin;
const LaneMem = @import("../parallel.zig").LaneMem;
const OneBatch = @import("../connect.zig").OneBatch;
const MemSource = @import("../env.zig").MemSource;
const analyze = @import("../analyze.zig");
const buildLaneJoinChain = @import("join.zig").buildLaneJoinChain;
const chainOps = @import("../plan.zig").chainOps;
const obs = @import("../../exec/obs.zig");
const op = @import("../../exec/op.zig");
const parallel = @import("../parallel.zig");
const ReaderSource = @import("sources.zig").ReaderSource;
const SplitCtx = @import("../connect.zig").SplitCtx;
const WorkQueue = @import("../parallel.zig").WorkQueue;
const csv = @import("../../format/csv.zig");
const driver = @import("../../exec/driver.zig");
const eval = @import("../../exec/eval.zig");
const openSqlQuery = @import("../connect.zig").openSqlQuery;
const pqdecode = @import("../../format/parquet/read.zig");
const profile = @import("../../exec/profile.zig");
const trace = @import("../../exec/trace.zig");
const types = @import("../../lang/types.zig");
const runtime_filters = @import("../plan/runtime_filters.zig");
const join_spill = @import("join_spill.zig");
const later = @import("later.zig");
const Threshold = @import("../../exec/value.zig").Threshold;
const grouped = @import("grouped.zig");

const max_csv_morsels: usize = 1 << 16;

const coarse_min: usize = 32;

const head_bytes: usize = 1 << 20;

pub const Morsels = union(enum) {
    csv: struct { mapped: *csv.MappedCsv, schema: *const types.Schema, count: usize },
    parquet: PqMorsels,
    sql: struct { split: *const SplitCtx, predicates: []const []const u8, schema: *const types.Schema },
    /// Rows held in memory, a batch a morsel: what a run read into memory first, the
    /// joins before a semi or anti join's (`run/output.zig`).
    mem: Held,
    /// A spilled lane join's partitions, each its join's output (`join_spill.zig`).
    parts: struct { parts: *const join_spill.Parts, schema: *const types.Schema },
    /// The groups of an aggregate, for the pipeline over it (`grouped.zig`).
    groups: *const grouped.Groups,

    pub const Held = struct {
        batches: []const Batch,
        schema: *const types.Schema,
        /// Where each morsel's batches start, and the end of the last's, when a morsel is
        /// more than one.
        cuts: []const usize = &.{},

        pub fn count(self: Held) usize {
            return if (self.cuts.len > 0) self.cuts.len - 1 else self.batches.len;
        }

        pub fn at(self: Held, i: usize) []const Batch {
            return if (self.cuts.len > 0) self.batches[self.cuts[i]..self.cuts[i + 1]] else self.batches[i..][0..1];
        }

        /// `batches` cut into morsels of `rows` rows or a little more, whole batches each.
        pub fn cut(arena: std.mem.Allocator, batches: []const Batch, sch: *const types.Schema, rows: usize) !Held {
            var cuts = std.array_list.Managed(usize).init(arena);
            try cuts.append(0);
            var n: usize = 0;
            for (batches, 1..) |b, i| {
                n += b.len;
                if (n < rows and i < batches.len) continue;
                try cuts.append(i);
                n = 0;
            }
            return .{ .batches = batches, .schema = sch, .cuts = cuts.items };
        }
    };

    /// A mapped file cut into ranges of about `bytes`.
    pub fn ofCsv(mapped: *csv.MappedCsv, sch: *const types.Schema, bytes: usize) Morsels {
        const n = std.math.clamp(mapped.body.len / @max(bytes, 1) + 1, 1, max_csv_morsels);
        return .{ .csv = .{ .mapped = mapped, .schema = sch, .count = n } };
    }

    /// A file cut four times coarser when that still leaves `coarse_min` ranges, for a
    /// sink that keeps a partial per morsel; the cut stays the file's alone, not -j's.
    pub fn coarser(self: *const Morsels) Morsels {
        var m = self.*;
        if (m == .csv and m.csv.count / 4 >= coarse_min) m.csv.count /= 4;
        return m;
    }

    /// A file cut so a range holds about `rows` rows, judged by the bytes a row takes in
    /// the file's first `head_bytes`, for a sink that encodes each unit on the lane that
    /// read it; never finer than it was, nor under `coarse_min` ranges unless it already
    /// was. The cut stays the file's alone, not -j's.
    pub fn perUnit(self: *const Morsels, rows: usize) Morsels {
        var m = self.*;
        if (m != .csv) return m;
        const body = m.csv.mapped.body;
        const row_bytes = headRowBytes(body) orelse return m;
        const want = body.len / @max(rows * row_bytes, 1) + 1;
        m.csv.count = std.math.clamp(want, @min(coarse_min, m.csv.count), m.csv.count);
        return m;
    }

    /// The rows the morsels hold at most: a Parquet source's as its footers count them
    /// past the row groups its bounds rule out, a CSV's judged by the bytes a row takes
    /// in its first `head_bytes`; null for a source that cannot tell without reading.
    pub fn rowsBound(self: *const Morsels, scratch: std.mem.Allocator) !?u64 {
        if (self.* != .parquet) return self.rowsTold();
        const m = &self.parquet;
        var held: ?HeldFile = null;
        defer if (held) |h| h.r.close();
        var n: u64 = 0;
        for (m.items, 0..) |it, i| {
            if (it.rows) |k| {
                n +|= k;
                continue;
            }
            const r = (try openItem(m, scratch, &held, i)) orelse continue;
            n +|= itemRows(r, it, m.bounds);
        }
        return n;
    }

    /// `rowsBound` as far as no file has to be opened for it, null past that.
    pub fn rowsTold(self: *const Morsels) ?u64 {
        var n: u64 = 0;
        switch (self.*) {
            .parquet => |*m| for (m.items) |it| {
                n +|= it.rows orelse itemRows(m.like orelse return null, it, m.bounds);
            },
            .csv => |c| {
                const row_bytes = headRowBytes(c.mapped.body) orelse return 0;
                return c.mapped.body.len / @max(row_bytes, 1);
            },
            .mem => |x| for (x.batches) |b| {
                n += b.len;
            },
            .sql, .parts, .groups => return null,
        }
        return n;
    }

    pub fn count(self: *const Morsels) usize {
        return switch (self.*) {
            .csv => |c| c.count,
            .parquet => |m| m.items.len,
            .sql => |s| s.predicates.len,
            .mem => |x| x.count(),
            .parts => |x| x.parts.count,
            .groups => |g| g.count,
        };
    }

    /// The workers for `lanes`: no more than morsels (a lane past them only idled),
    /// nor than a remote source serves at once.
    pub fn workers(self: *const Morsels, lanes: usize) usize {
        const cap = switch (self.*) {
            .parquet => |m| m.max_lanes,
            .groups => |g| g.max_lanes,
            else => std.math.maxInt(usize),
        };
        return @max(1, @min(lanes, cap, self.count()));
    }

    pub fn schema(self: *const Morsels) *const types.Schema {
        return switch (self.*) {
            .csv => |c| c.schema,
            .parquet => |m| m.src_schema,
            .sql => |s| s.schema,
            .mem => |x| x.schema,
            .parts => |x| x.schema,
            .groups => |g| g.schema(),
        };
    }

    pub fn label(self: *const Morsels) []const u8 {
        return switch (self.*) {
            .csv => "csv",
            .parquet => "parquet",
            .sql => |s| @tagName(s.split.kind),
            .mem => "memory",
            .parts => "join partitions",
            .groups => |g| g.label,
        };
    }

    pub fn unitName(self: *const Morsels) []const u8 {
        return switch (self.*) {
            .csv => "chunks",
            .parquet => |m| if (m.items.len > 0 and m.items[0].rg_end == null) "files" else "row groups",
            .sql => |s| if (s.split.reach.inner) "page ranges" else "key ranges",
            .mem => "batches",
            .parts => "partitions",
            .groups => |g| g.unit,
        };
    }

    /// Morsel `i` as a source, null when it holds nothing (a file that shrank since
    /// planning). Its reader comes from `scratch`, a Parquet file stays open on `rd`
    /// for the worker's next morsel, and closing the source ends the morsel.
    pub fn open(self: *const Morsels, i: usize, rd: *Reader, scratch: std.mem.Allocator) !?driver.Source {
        switch (self.*) {
            .csv => |c| return try c.mapped.lane(scratch, i, c.count, c.schema),
            .parquet => |*m| {
                const r = (try openItem(m, rd.keep.allocator(), &rd.held, i)) orelse return null;
                rd.item.r = r;
                rd.item.schema_ = m.src_schema;
                return .{ .ptr = &rd.item, .vtable = &ReaderSource.vtable };
            },
            .sql => |s| {
                const q = try s.split.rangeQuery(scratch, s.predicates[i]);
                return try openSqlQuery(s.split, rd.gpa, q);
            },
            .mem => |x| {
                const src = try scratch.create(MemSource);
                src.* = .{ .m = .{ .schema = x.schema.*, .batches = x.at(i) } };
                return src.source();
            },
            .parts => |x| return x.parts.open(i, scratch),
            .groups => |g| return try g.open(i, rd),
        }
    }
};

fn itemRows(r: *const pqdecode.Reader, it: PqItem, bounds: []const pqdecode.Bound) u64 {
    const groups = r.md.row_groups;
    var n: u64 = 0;
    for (groups[@min(it.rg, groups.len)..@min(it.rg_end orelse groups.len, groups.len)]) |g| n +|= groupRows(r, g, bounds);
    return n;
}

/// The rows row group `g` of `r` holds, none when `bounds` rule it out.
pub fn groupRows(r: *const pqdecode.Reader, g: anytype, bounds: []const pqdecode.Bound) u64 {
    if (bounds.len > 0 and !pqdecode.groupMayMatch(r.md.schema, r.leaves, g, bounds)) return 0;
    return std.math.cast(u64, g.num_rows) orelse 0;
}

/// The bytes a row takes in `body`'s first `head_bytes`, null when they hold no newline.
fn headRowBytes(body: []const u8) ?usize {
    const head = body[0..@min(body.len, head_bytes)];
    const lines = std.mem.count(u8, head, "\n");
    if (lines == 0) return null;
    return head.len / lines;
}

/// A worker's reading state across the morsels it claims: the Parquet file it has
/// open (reopening a file per row group re-parsed its footer) and its slicer, and
/// the allocator a key range's connection lives in. Init in place; it must not move.
pub const Reader = struct {
    gpa: std.mem.Allocator,
    keep: std.heap.ArenaAllocator,
    held: ?HeldFile = null,
    item: ReaderSource = .{ .r = undefined, .schema_ = undefined, .own = false },
    top: Threshold = .{},
    /// What the worker folds groups in, kept from one unit of them to the next.
    folding: ?*grouped.Local = null,
    /// Set once a worker of the run failed, for one waiting on the others to give up.
    failed: ?*const std.atomic.Value(bool) = null,

    pub fn init(gpa: std.mem.Allocator) Reader {
        return .{ .gpa = gpa, .keep = .init(gpa) };
    }

    pub fn deinit(self: *Reader) void {
        if (self.folding) |l| l.destroy();
        self.folding = null;
        if (self.held) |h| h.r.close();
        self.held = null;
        self.item.stream.deinit();
        self.keep.deinit();
    }
};

/// A worker's share as one source: the morsels it claims off `queue`, read one after
/// another, so a lane builds its chain and opens its sink once. `cur_item` is the
/// morsel being read, which a top-N's ties are broken by.
pub const Stream = struct {
    m: *const Morsels,
    queue: *WorkQueue,
    rd: *Reader,
    scratch: std.mem.Allocator,
    cur: ?driver.Source = null,
    cur_item: usize = 0,
    span: trace.Span = .{ .name = "", .arg = 0, .start = null },

    pub fn source(self: *Stream) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *Stream = @ptrCast(@alignCast(ptr));
        return self.m.schema().*;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *Stream = @ptrCast(@alignCast(ptr));
        while (true) {
            if (self.cur) |src| {
                if (try src.next(arena)) |b| return b;
                src.close();
                self.cur = null;
                self.span.end();
            }
            const i = self.queue.take() orelse return null;
            self.span = trace.begin("morsel", i);
            self.cur_item = i;
            self.cur = try self.m.open(i, self.rd, self.scratch);
        }
    }

    fn closeFn(ptr: *anyopaque) void {
        const self: *Stream = @ptrCast(@alignCast(ptr));
        if (self.cur) |src| src.close();
        self.cur = null;
    }

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };
};

/// A blocking operator's input side (DuckDB's Sink, Combine and Finalize): every
/// worker gets a Local, each morsel it claims is handed to `sink` as that morsel's
/// chain with its index, `combine` takes the Local once its worker ran out of
/// morsels, and `finalize` runs once, on the caller, after every worker joined; it
/// may fan its own work out. The Global is `ptr`, made by the sink's own constructor.
pub const ParallelSink = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        initLocal: *const fn (global: *anyopaque, mem: *LaneMem) anyerror!*anyopaque,
        /// `at` is the morsel the chain's current rows come from: `i` per morsel, the
        /// one it is reading while a worker's chain runs over every morsel it claims.
        sink: *const fn (global: *anyopaque, local: *anyopaque, i: usize, chain: op.Op, at: *const usize) anyerror!void,
        combine: *const fn (global: *anyopaque, local: *anyopaque) anyerror!void,
        finalize: *const fn (global: *anyopaque) anyerror!void,
        /// What the Global holds, for the per-query memory pool still to come.
        sizeHint: ?*const fn (global: *anyopaque) usize = null,
        /// Called once a worker has failed and the run is marked so, for a sink whose
        /// workers wait on each other (an ordered writer's window) to wake them.
        /// Waits until morsel `i` may be read; false once no more are wanted.
        admit: ?*const fn (*anyopaque, usize) bool = null,
        abort: ?*const fn (global: *anyopaque) void = null,
    };
};

/// A pipeline into a parallel sink: each morsel of `m` through the map stages `recs`
/// and then the probes of `joins`. `per_lane` hands the sink one chain per worker,
/// over every morsel it claims in turn, with the worker's index for the morsel's:
/// for a sink whose result does not depend on the order its rows come in.
pub const Pipeline = struct {
    m: *const Morsels,
    recs: []const analyze.Resolved,
    joins: []const LaneJoin = &.{},
    errctx: ?*op.ErrCtx,
    rows_read: *obs.RowCounter,
    per_lane: bool = false,
    /// The read the morsels stand for, for the profile; 0 takes the pipeline's head.
    read_at: u64 = 0,
    /// Runtime filters a planner placed directly above the read (a join build side's),
    /// each morsel's chain taking its own copy, and what `EXPLAIN ANALYZE` names them by.
    slots: []const op.RuntimeFilter.Slot = &.{},
    slots_note: []const u8 = "",
    /// The columns of the rows it is handed that the sink reads itself, when it only
    /// picks rows of the others or never looks at them (`later.zig`); null when it may
    /// read any.
    reads: ?[]const usize = null,
    /// Those of `reads` whose values it takes; it only groups by the others, whose text
    /// may then come as a dictionary's codes. Null when it may take any's.
    texts: ?[]const usize = null,
    /// The sink's first sort key, when it keeps only the best rows by it: a lane then
    /// skips row groups that hold nothing better than the rows it has. It meets morsels
    /// in order, so a row equal to its bound comes later and loses, but by other keys.
    best: ?struct { key: usize, desc: bool, nulls_first: bool, ties: bool } = null,
    /// Set once the sink wants no more rows: every read ends, and no morsel is taken.
    stop: ?*const std.atomic.Value(bool) = null,
};

const Drive = struct { p: Pipeline, snk: ParallelSink, queue: WorkQueue };

/// Run `p` into `snk` on min(`lanes`, morsels) workers, then finalize it; returns the
/// workers used. A morsel that holds nothing is still sunk, empty, so a sink sees
/// every index. A pipeline with a spilled join runs partitioned (`join_spill.drive`).
pub fn drive(arena: std.mem.Allocator, p: Pipeline, snk: ParallelSink, lanes: usize) !usize {
    for (p.joins, 0..) |lj, k| if (lj.spill != null) return join_spill.drive(arena, p, k, snk, lanes);
    var ctx = Drive{ .p = p, .snk = snk, .queue = .{ .nitems = p.m.count() } };
    const used = try parallel.spawnJoin(arena, p.m.workers(lanes), driveLane, &ctx);
    if (ctx.queue.failure()) |e| return e;
    try snk.vtable.finalize(snk.ptr);
    return used;
}

fn driveLane(ctx: *Drive, lane: usize) void {
    driveRun(ctx, lane) catch |e| {
        ctx.queue.fail(e);
        if (ctx.snk.vtable.abort) |f| f(ctx.snk.ptr);
    };
}

fn driveRun(ctx: *Drive, lane: usize) !void {
    var mem: LaneMem = .{};
    mem.init();
    defer mem.deinit();
    var rd = Reader.init(mem.gpa.allocator());
    rd.failed = &ctx.queue.failed;
    defer rd.deinit();
    const vt = ctx.snk.vtable;
    const local = try vt.initLocal(ctx.snk.ptr, &mem);
    if (ctx.p.per_lane) {
        var st = Stream{ .m = ctx.p.m, .queue = &ctx.queue, .rd = &rd, .scratch = mem.work.allocator() };
        defer st.source().close();
        const chain = try chainOver(ctx.p, st.source(), mem.work.allocator(), &rd);
        mem.bound = if (rd.item.threshold != null) &rd.top else null;
        try vt.sink(ctx.snk.ptr, local, lane, chain, &st.cur_item);
    } else while (ctx.queue.take()) |i| {
        if (vt.admit) |f| if (!f(ctx.snk.ptr, i)) break;
        const span = trace.begin("morsel", i);
        defer span.end();
        _ = mem.work.reset(.retain_capacity);
        _ = mem.batch.reset(.retain_capacity);
        const wa = mem.work.allocator();
        var none = OneBatch{ .b = null, .sch = ctx.p.m.schema().* };
        const src = (try ctx.p.m.open(i, &rd, wa)) orelse none.source();
        defer src.close();
        try vt.sink(ctx.snk.ptr, local, i, try chainOver(ctx.p, src, wa, &rd), &i);
    }
    if (!ctx.queue.failed.load(.seq_cst)) try vt.combine(ctx.snk.ptr, local);
}

/// `src` counted, then through `p`'s map stages and join probes, on `wa`, with the
/// runtime filters the probes own, `rd` told which columns to leave undecoded. Rows held in
/// memory, and those an aggregate's groups are made of, were counted where they were read,
/// and are not again.
pub fn chainOver(p: Pipeline, src: driver.Source, wa: std.mem.Allocator, rd: *Reader) !op.Op {
    var counted = src;
    if (p.m.* != .mem and p.m.* != .parts and p.m.* != .groups) {
        const cs = try wa.create(obs.CountingSource);
        cs.* = .{ .inner = src, .count = p.rows_read };
        counted = cs.source();
    }
    if (p.stop != null) counted.stop = p.stop;
    const scan = try wa.create(op.Scan);
    scan.* = .{ .src = counted, .as = p.m.schema() };
    scan.stats.at = if (p.m.* == .groups) profile.merged_at else p.read_at;
    var read: op.Op = .{ .scan = scan };
    if (p.slots.len > 0) {
        const rf = try wa.create(op.RuntimeFilter);
        rf.* = .{ .child = read, .back = wa, .note = p.slots_note };
        rf.stats.at = p.read_at;
        for (p.slots) |sl| try rf.slots.append(wa, .{ .index = sl.index, .cols = sl.cols, .label = sl.label, .trial = sl.trial });
        read = .{ .runtime_filter = rf };
    }
    var chain = try chainOps(wa, p.errctx, p.recs, read);
    for (p.joins) |lj| chain = try buildLaneJoinChain(wa, p.errctx, lj, chain);
    try runtime_filters.wire(wa, &chain);
    const lazy = try later.plan(wa, chain, p.reads, p.texts);
    if (p.m.* == .parquet) {
        rd.item.stream.later = lazy.leave;
        rd.item.stream.coded = lazy.codes;
        if (p.best) |b| if (later.sourceOf(chain, b.key)) |name| {
            rd.top = .{ .column = name, .desc = b.desc, .nulls_first = b.nulls_first, .ties = b.ties };
            rd.item.threshold = &rd.top;
        };
    }
    return chain;
}

pub const PqMorsels = struct {
    files: []const []const u8,
    root: ?[]const u8 = null,
    items: []const PqItem,
    project: ?[][]const u8,
    bounds: []const pqdecode.Bound,
    keys: []const pqdecode.KeyBound = &.{},
    src_schema: *const types.Schema,
    tally: ?*driver.ScanTally = null,
    max_lanes: usize = std.math.maxInt(usize),
    check_in_lane: bool = false,
    /// Columns its readers hand on as dictionary codes only (`plan.codesOnlyColumns`).
    codes_only: []const pqdecode.Codes = &.{},
    /// A single file's reader as planning opened it: lanes reuse its footer and size,
    /// each on its own handle (a lineitem footer parsed again per lane was a quarter
    /// of a scan's page faults).
    like: ?*const pqdecode.Reader = null,
    /// A table's files, each opened fitted to `view`, the table's projected columns.
    layout: ?*const pqdecode.Layout = null,
    view: ?*const pqdecode.View = null,
    /// Opens and reads the files ahead of the lanes, where they come over HTTP and each
    /// is a morsel.
    lead: ?*Lead = null,

    /// The file of item `i` opened on `scratch`, null when its bounds rule it out.
    fn openFile(m: *const PqMorsels, scratch: std.mem.Allocator, i: usize) !?*pqdecode.Reader {
        const file = m.items[i].file;
        if (m.layout) |lay| return lay.open(scratch, m.view.?, file, m.bounds);
        const path = m.files[file];
        const r = if (m.like) |l| try pqdecode.Reader.openLike(scratch, path, l) else try pqdecode.Reader.openProjected(scratch, path, m.project);
        if (m.check_in_lane and file != 0) if (pqdecode.schemaMismatch(scratch, m.src_schema.*, r.schema, m.project)) |why| {
            r.close();
            return eval.explain(error.ParquetFolderMismatch, pqdecode.mismatchMessage(scratch, m.root orelse "", path, m.files[0], why));
        };
        return r;
    }
};

/// The read-ahead of files that are a morsel each, opened as the first lane to ask for
/// one has them (`m`): a pass that filters otherwise opens its own.
pub const Lead = struct {
    ahead: pqdecode.Ahead = .{},
    lock: std.Thread.Mutex = .{},
    m: ?PqMorsels = null,

    fn reader(self: *Lead, m: *const PqMorsels, scratch: std.mem.Allocator, i: usize) !?*pqdecode.Reader {
        const mine = blk: {
            self.lock.lock();
            defer self.lock.unlock();
            if (self.m == null) {
                self.m = m.*;
                try self.ahead.ofFiles(m.items.len, 0, .{ .ctx = self, .open = open });
            }
            const x = &self.m.?;
            break :blk x.items.ptr == m.items.ptr and x.bounds.ptr == m.bounds.ptr and x.keys.ptr == m.keys.ptr and x.view == m.view;
        };
        return if (mine) self.ahead.reader(i, scratch) else m.openFile(scratch, i);
    }

    fn open(ctx: *const anyopaque, arena: std.mem.Allocator, i: usize) anyerror!?*pqdecode.Reader {
        const self: *const Lead = @ptrCast(@alignCast(ctx));
        const m = &self.m.?;
        const r = try m.openFile(arena, i) orelse return null;
        r.bounds = m.bounds;
        r.keys = m.keys;
        return r;
    }
};

/// A Parquet morsel: row groups `rg` to `rg_end` of a file (the whole file when null),
/// and the rows they hold past the row groups its bounds rule out, when planning read
/// its footer.
pub const PqItem = struct { file: u32, rg: u32, rg_end: ?u32, rows: ?u64 = null };

pub const HeldFile = struct { file: u32, r: *pqdecode.Reader };

/// The reader positioned on item `i`, reusing `held` when it is the same file (reopening
/// per row group re-parsed the footer); null when a file shrank since it was planned.
pub fn openItem(m: *const PqMorsels, scratch: std.mem.Allocator, held: *?HeldFile, i: usize) !?*pqdecode.Reader {
    const it = m.items[i];
    if (held.*) |h| if (h.file != it.file) {
        h.r.close();
        held.* = null;
    };
    if (held.* == null) {
        const r = try if (m.lead) |l| l.reader(m, scratch, i) else m.openFile(scratch, i);
        held.* = .{ .file = it.file, .r = r orelse return null };
    }
    return positioned(m, held.*.?.r, it);
}

fn positioned(m: *const PqMorsels, r: *pqdecode.Reader, it: PqItem) ?*pqdecode.Reader {
    r.bounds = m.bounds;
    r.keys = m.keys;
    r.codes_only = m.codes_only;
    r.tally = m.tally;
    r.rg = it.rg;
    r.rg_end = if (it.rg_end) |e| e else null;
    if (r.rg >= r.md.row_groups.len) return null;
    return r;
}

test "a CSV's morsels follow its size, not the lanes" {
    var body: [10_000]u8 = undefined;
    var mapped: csv.MappedCsv = undefined;
    mapped.body = &body;
    const schema = types.Schema{ .fields = &.{} };
    try std.testing.expectEqual(@as(usize, 1), Morsels.ofCsv(&mapped, &schema, 4 << 20).count());
    const m = Morsels.ofCsv(&mapped, &schema, 1000);
    try std.testing.expectEqual(@as(usize, 11), m.count());
    try std.testing.expectEqual(@as(usize, 4), m.workers(4));
    try std.testing.expectEqual(@as(usize, 11), m.workers(16));
    try std.testing.expectEqual(@as(usize, 1), m.workers(0));
}

test "parquet morsels run no more workers than row groups or a remote cap" {
    const schema = types.Schema{ .fields = &.{} };
    const items = [_]PqItem{ .{ .file = 0, .rg = 0, .rg_end = 1 }, .{ .file = 0, .rg = 1, .rg_end = 2 }, .{ .file = 0, .rg = 2, .rg_end = 3 } };
    var m = Morsels{ .parquet = .{ .files = &.{"x.parquet"}, .items = &items, .project = null, .bounds = &.{}, .src_schema = &schema } };
    try std.testing.expectEqual(@as(usize, 3), m.workers(8));
    try std.testing.expectEqual(@as(usize, 2), m.workers(2));
    m.parquet.max_lanes = 1;
    try std.testing.expectEqual(@as(usize, 1), m.workers(8));
}
