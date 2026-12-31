//! Hash joins: the build side materialized and indexed once (`JoinIndex`), the probe
//! side streamed through it, for every join kind.
//!
//! Grace mode. Given a `Space`, a join whose build side passes `spill_at` bytes
//! (the join's `max_build`, else the run's `--op-memory`) spills instead of
//! failing: the build rows already pulled and the rest of the build stream are
//! split by key hash into `grace_parts` files, then the whole probe side (read-
//! ahead replay included) the same way, and each partition is joined on its own —
//! its build file indexed in a fresh arena, its probe file streamed through the
//! usual `probeStep`, its unmatched build rows drained for right and full joins —
//! then freed and its files deleted. Peak memory is about one partition's index
//! plus a probe batch, besides the up to `spill_at` bytes held when the switch
//! happens. The partition is the key hash salted per depth (`spill_parts.partOf`;
//! the index buckets on the unsalted hash's low bits), and each side hashes a key
//! that the other side types differently boxed, so equal int, float and decimal
//! keys land together at every depth. A partition whose build file still passes
//! `spill_at` is split again, both its files, one depth deeper, up to
//! `max_spill_depth` levels (16^4 partitions by default); the deepest partitions
//! are joined first and every file is deleted once split or joined, so the disk
//! holds about one copy of the data plus the partition being split. A partition
//! no split can spread — every build row has one key hash — is not split: it is
//! indexed if it fits `max(spill_at, build_cap)`, else fails at once with
//! `JoinBuildTooLarge` naming the single key; one still too large at the depth
//! limit fails with `SpillTooDeep`. A null-key build row matches nothing: dropped,
//! or for right and full joins kept in a file of its own and streamed out last; a
//! null-key probe row follows partition 0 down. Row order is not kept. NOT IN never spills (a null key
//! anywhere on the build side changes every probe row's answer), nor CROSS: both
//! keep the in-memory cap (the planner gives NOT IN the spill threshold as its
//! cap). CROSS emits its pairs `cross_chunk` at a time, and every other kind its
//! output `out_chunk` rows at a time, so a key that multiplies rows streams. In grace mode `push_probe` is never applied, so a late
//! probe source opens without a key predicate. Without a `Space` the join fails
//! with `JoinBuildTooLarge` past `build_cap`, as before.

const Batch = @import("../batch.zig").Batch;
const ErrCtx = @import("../op.zig").ErrCtx;
const Op = @import("../op.zig").Op;
const driver = @import("../driver.zig");
const Stats = @import("../op.zig").Stats;
const ast = @import("../../lang/ast.zig");
const column = @import("../column.zig");
const failLabel = @import("../op.zig").failLabel;
const keyhash = @import("../keyhash.zig");
const Bloom = @import("bloom.zig").Bloom;
const Picker = picker.Picker;
const picker = @import("../picker.zig");
const DenseKeys = @import("dense_keys.zig").DenseKeys;
const Spans = @import("dense_keys.zig").Spans;
const TextKeys = @import("text_keys.zig").TextKeys;
const keyset = @import("keyset.zig");
const par = @import("../par.zig");
const keytable = @import("../keytable.zig");
const Value = @import("../value.zig").Value;
const spill = @import("../spill.zig");
const SpillDir = spill.TestDir;
const spill_parts = @import("spill_parts.zig");
const Space = @import("../space.zig").Space;
const eval = @import("../eval.zig");
const std = @import("std");
const platform = @import("../../base/platform.zig");
const pagecache = @import("../pagecache.zig");
const op_mod = @import("../op.zig");
const types = @import("../../lang/types.zig");
const JoinRows = @import("testing_util.zig").JoinRows;
const Scan = @import("../op.zig").Scan;
const TestSource = @import("testing_util.zig").TestSource;
const expectSameRows = @import("testing_util.zig").expectSameRows;
const lessStr = @import("testing_util.zig").lessStr;
const join_both_schema = @import("testing_util.zig").join_both_schema;
const join_left_schema = @import("testing_util.zig").join_left_schema;
const join_right_schema = @import("testing_util.zig").join_right_schema;
const kvBatch = @import("testing_util.zig").kvBatch;
const testing = std.testing;

/// The build side's batches, pulled into `pull`, and their bytes. Fails with
/// `JoinBuildTooLarge` as soon as they pass `cap`.
fn drainBuild(pull: std.mem.Allocator, child: Op, bytes_out: *usize, cap: usize) anyerror![]const Batch {
    var chunks = std.array_list.Managed(Batch).init(pull);
    var bytes: usize = 0;
    while (try child.next(pull)) |b| {
        bytes += b.heapBytes();
        if (bytes > cap) return error.JoinBuildTooLarge;
        if (b.len == 0) continue;
        try chunks.append(b);
    }
    bytes_out.* = bytes;
    return chunks.items;
}

/// Each row's string and byte lengths summed over `b`'s columns, or null when it has
/// none of either, so a caller sizing output by bytes skips the count.
fn rowWidths(arena: std.mem.Allocator, b: Batch) !?[]const usize {
    var w: ?[]usize = null;
    for (b.columns) |c| {
        const dict = if (c.codes_only) c.dict.? else null;
        if (dict == null and c.data != .bytes) continue;
        const out = w orelse blk: {
            const z = try arena.alloc(usize, b.len);
            @memset(z, 0);
            w = z;
            break :blk z;
        };
        if (dict) |d| {
            for (out, d.codes[0..b.len]) |*o, k| o.* += d.values[k].len;
        } else for (out, 0..) |*o, i| o.* += c.data.bytes.at(i).len;
    }
    return w;
}

/// A NOT IN subquery past its cap: it never spills, so the way out is more memory.
pub fn notInTooLarge(ec: *ErrCtx, cap: usize) void {
    ec.set("NOT IN subquery's rows pass the {d}-byte limit — a NOT IN build side never spills; raise --op-memory, or filter the subquery", .{cap});
}

/// `chunks` concatenated into one batch in `state` that is never null, so a join
/// can emit right-side nulls for an empty build.
fn concatBatches(state: std.mem.Allocator, chunks: []const Batch, schema: *const types.Schema, total: usize) anyerror!Batch {
    const cols = try state.alloc(column.Column, schema.fields.len);
    if (total == 0) {
        for (cols, schema.fields) |*c, f| {
            var bd = column.Builder.init(state, f.ty);
            c.* = try bd.finish();
        }
    } else {
        const per = try state.alloc(column.Column, chunks.len);
        for (cols, 0..) |*out, ci| {
            for (chunks, 0..) |b, k| per[k] = b.columns[ci];
            out.* = try column.concat(state, per, total);
        }
    }
    return Batch{ .schema = schema, .columns = cols, .len = total };
}

/// What `JoinIndex` adds over `rows` keyed rows of `nk` keys: the table's slots, a
/// record per key (hash, words, mask, first row) and a chain link per row.
fn indexOverhead(rows: usize, nk: usize) usize {
    return keytable.GroupTable.capAtLeast(rows, 16) * @sizeOf(u32) + rows * (3 * @sizeOf(u64) + nk * @sizeOf(i64) + @sizeOf(u32));
}

pub const KeyClass = enum { i64s, bytes, boxed };

/// How a key position compares. Same kind required: `int` and `timestamp` share the
/// i64 store but are never equal. `.i64s` is the kinds `keyhash.keyKindOf` keys by
/// their raw i64.
fn classOf(a: column.Column, b: column.Column) KeyClass {
    if (a.ty.kind != b.ty.kind) return .boxed;
    return switch (a.data) {
        .i64 => if (keyhash.keyKindOf(a.ty.kind) == .i64k and std.meta.activeTag(b.data) == .i64) .i64s else .boxed,
        .bytes => if (std.meta.activeTag(b.data) == .bytes) .bytes else .boxed,
        else => .boxed,
    };
}

/// Composite key hash for one row, folded from the typed store (`keyhash.hashCell`)
/// exactly as `keyhash.MultiKeyCtx` folds boxed values, so build and probe sides agree.
fn hashRowKeys(cols: []const column.Column, keys: []const usize, classes: []const KeyClass, row: usize) u64 {
    var h = std.hash.Wyhash.init(0);
    for (keys, classes) |k, cls| switch (cls) {
        .i64s, .bytes => keyhash.hashCell(&h, &cols[k], row),
        .boxed => keyhash.hashValue(&h, cols[k].getValue(row)),
    };
    return h.final();
}

/// Whether no row of `cols` has a null in a key column, so no row needs checking.
fn keysAllValid(cols: []const column.Column, keys: []const usize, n: usize) bool {
    for (keys) |k| if (!cols[k].validity.allSet(n)) return false;
    return true;
}

fn anyNullKey(cols: []const column.Column, keys: []const usize, row: usize) bool {
    for (keys) |k| {
        if (!cols[k].validity.get(row)) return true;
    }
    return false;
}

pub const grace_parts = spill_parts.fanout;
pub const default_grace_depth: u8 = 4;

/// Which key positions the two sides type differently (int against decimal, say):
/// those hash boxed on both sides, as `classOf` would pair them.
fn mixedKeys(arena: std.mem.Allocator, schema: *const types.Schema, keys: []const usize, other: *const types.Schema, other_keys: []const usize) ![]bool {
    const mixed = try arena.alloc(bool, keys.len);
    for (keys, other_keys, mixed) |k, ok, *m| m.* = schema.fields[k].ty.kind != other.fields[ok].ty.kind;
    return mixed;
}

/// One side's key classes for partitioning `b`.
fn partClasses(arena: std.mem.Allocator, b: Batch, keys: []const usize, mixed: []const bool) ![]KeyClass {
    const classes = try arena.alloc(KeyClass, keys.len);
    for (keys, mixed, classes) |k, m, *c| c.* = if (m) .boxed else classOf(b.columns[k], b.columns[k]);
    return classes;
}

/// A row's partition at `depth`: its key hash salted for that depth by
/// `spill_parts.partOf`. `hashRowKeys` folds equal keys of int, float and decimal
/// alike, so both sides agree at every depth, and the keys of one partition spread
/// over all of the next depth's. A row with a null key goes to `nulls`.
fn partOf(cols: []const column.Column, keys: []const usize, classes: []const KeyClass, row: usize, depth: u8, nulls: u8) u8 {
    if (anyNullKey(cols, keys, row)) return nulls;
    return spill_parts.partOf(hashRowKeys(cols, keys, classes, row), depth);
}

/// A `Split` destination for rows that are written nowhere.
const drop_row: u8 = spill_parts.keep;

/// One side's rows split by key hash into `grace_parts` files at one depth, plus
/// a file at index `grace_parts` for the null-key rows when `nulls` sends them
/// there. A file is made on its first row. The writers' buffers live in the
/// split's own arena, freed by `deinit`, which also deletes the files of a split
/// that never finished; only the paths `finish` copies out outlast it.
const Split = struct {
    arena: std.heap.ArenaAllocator,
    space: Space,
    schema: *const types.Schema,
    keys: []const usize,
    mixed: []const bool,
    depth: u8,
    nulls: u8,
    tag: []const u8,
    ws: [grace_parts + 1]?spill.Writer = @splat(null),

    fn init(space: Space, schema: *const types.Schema, keys: []const usize, mixed: []const bool, depth: u8, nulls: u8, tag: []const u8) Split {
        return .{ .arena = std.heap.ArenaAllocator.init(pagecache.process), .space = space, .schema = schema, .keys = keys, .mixed = mixed, .depth = depth, .nulls = nulls, .tag = tag };
    }

    /// `b`'s rows written to the files of their partitions, gathered in `scratch`.
    fn add(self: *Split, scratch: std.mem.Allocator, b: Batch) !void {
        if (b.len == 0) return;
        const classes = try partClasses(scratch, b, self.keys, self.mixed);
        const parts = try scratch.alloc(u8, b.len);
        for (parts, 0..) |*p, r| p.* = partOf(b.columns, self.keys, classes, r, self.depth, self.nulls);
        const by = try spill_parts.orderBy(scratch, parts, grace_parts + 1);
        const cols = try scratch.alloc(column.Column, b.columns.len);
        for (&self.ws, 0..) |*w, p| {
            const idx = by.rowsOf(p);
            if (idx.len == 0) continue;
            for (cols, b.columns) |*out, col| out.* = try column.permute(scratch, col, idx);
            if (w.* == null) w.* = try spill.Writer.init(self.space, self.arena.allocator(), self.schema, self.tag);
            try w.*.?.write(.{ .schema = b.schema, .columns = cols, .len = idx.len });
        }
    }

    fn addRun(self: *Split, run: spill.Run) !void {
        var r = try spill.Reader.open(run);
        defer r.close();
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        while (try (spill.Joining{ .r = &r }).next(scratch.allocator())) |b| {
            try self.add(scratch.allocator(), b);
            _ = scratch.reset(.retain_capacity);
        }
    }

    /// Closes the files, their paths copied into `keep`; a partition without rows
    /// has none. On failure every file is deleted.
    fn finish(self: *Split, keep: std.mem.Allocator) ![grace_parts + 1]?spill.Run {
        var runs: [grace_parts + 1]?spill.Run = @splat(null);
        errdefer for (runs) |r| if (r) |run| spill.discard(run);
        for (&self.ws, &runs) |*w, *r| if (w.*) |*wr| {
            r.* = try wr.finish();
            w.* = null;
            r.*.?.path = try keep.dupe(u8, r.*.?.path);
        };
        return runs;
    }

    fn deinit(self: *Split) void {
        for (&self.ws) |*w| if (w.*) |*wr| wr.abort();
        self.arena.deinit();
    }
};

/// A partition: its build file and its probe file, either absent when that side
/// has no rows there, and the depth it was split at.
const Pair = struct { build: ?spill.Run = null, probe: ?spill.Run = null, depth: u8 = 0 };

fn dropPair(p: *Pair) void {
    if (p.build) |r| spill.discard(r);
    if (p.probe) |r| spill.discard(r);
    p.* = .{};
}

/// How a partition's build side came to be indexed: within `spill_at`, or past it
/// because no split can help — every row has one key, or the depth limit is reached.
const Fit = enum { fits, one_key, too_deep };

/// A join spilled to disk: a stack of partitions joined one at a time. A partition
/// whose build side passes `spill_at` is split again one depth deeper and its
/// partitions pushed in its place, so the deepest are joined first and the disk
/// holds about one copy of the data plus the partition being split. `cur` is the
/// partition popped and not yet consumed; its files are deleted as they are read,
/// or by `deinit`. `files` holds the stack and the paths; `part_mem` the current
/// partition's index and match flags; `lone` reads a build file whose rows no
/// probe row can match (the null keys, or a partition without probe rows).
const Grace = struct {
    files: std.heap.ArenaAllocator,
    pending: std.ArrayList(Pair) = .empty,
    build_mixed: []const bool = &.{},
    probe_mixed: []const bool = &.{},
    first: usize = 0,
    probed: bool = false,
    done: bool = false,
    deepest: u8 = 0,
    cur: Pair = .{},
    part_mem: ?std.heap.ArenaAllocator = null,
    index: ?*JoinIndex = null,
    reader: ?spill.Reader = null,
    lone: ?spill.Reader = null,

    fn closePart(self: *Grace) void {
        if (self.reader) |*r| r.close();
        self.reader = null;
        if (self.lone) |*r| r.close();
        self.lone = null;
        if (self.part_mem) |*m| m.deinit();
        self.part_mem = null;
        self.index = null;
        dropPair(&self.cur);
    }

    /// Frees what is left and deletes the files not yet joined; later calls are no-ops.
    fn deinit(self: *Grace) void {
        if (self.done) return;
        self.closePart();
        for (self.pending.items) |*p| dropPair(p);
        self.files.deinit();
        self.done = true;
    }
};

/// The record payload of a key: the first build row holding it, the rest chained
/// through `JoinIndex.next` in build order.
const Head = struct {
    size: usize = @sizeOf(u64),

    pub fn clear(_: *const Head, tail: [*]u8) void {
        @as(*u64, @ptrCast(@alignCast(tail))).* = 0;
    }

    fn of(tail: [*]u8) *u64 {
        return @ptrCast(@alignCast(tail));
    }
};

const head_payload = Head{};

/// A probe batch keyed for `JoinIndex.first`: each row's hash, its key in the build's
/// words (or boxed), and `miss`, a row that cannot match (a NULL key, or a value no
/// build key can equal).
pub const Probe = struct {
    hashes: []u64 = &.{},
    miss: []bool = &.{},
    /// Against a `JoinIndex.dense`, where each row's key lies there; nothing else is
    /// worked out then.
    places: []const u32 = &.{},
    /// With `JoinIndex.links`, where its other keys lie.
    rest: []const u32 = &.{},
    enc: ?keytable.Encoded = null,
    boxed: []const Value = &.{},
};

/// The build side materialized and its keys in the shared key table: fixed-width
/// words when every build key has a fixed encoding, boxed values otherwise. A key's
/// record holds its first build row; `next` chains the rest in build order. A large
/// build is split into `keytable.parts` partitions by the key hash's top bits, each
/// filled on its own thread. Read-only once built, so the lanes probe one index.
pub const JoinIndex = struct {
    build_batch: Batch,
    keys: []const usize,
    next: []const u32 = &.{},
    has_null_key: bool = false,
    parts: []Part = &.{},
    fixed: bool = true,
    /// No two build rows share a key, so a probe row matches at most once.
    unique: bool = false,
    kinds: []const keyhash.KeyKind = &.{},
    want: []const types.TypeKind = &.{},
    /// For each key that is text, the numbers its strings are keyed by; empty when none is.
    texts: []const ?TextKeys = &.{},
    /// Each build row's key hash, as `probe` hashes a probe row, and whether its key
    /// has a null: what `filter` is built from.
    hashes: []const u64 = &.{},
    null_keys: []const bool = &.{},
    /// Each build row whose key no probe key can equal (`keytable.Encoded.absent`),
    /// left out of every chain; empty when none is.
    absent: []const bool = &.{},
    /// The allocator the index lives in, which the other indexes of its plan share: what a
    /// lane makes of an index on first use (`filter`, `inCodes`) it takes from it under
    /// `making`, as the lanes allocate nothing else from it while they run.
    state: std.mem.Allocator = undefined,
    bloom: ?Bloom = null,
    bloom_mtx: std.Thread.Mutex = .{},
    /// The trial of the runtime filters standing for this join over its probe rows.
    trial: @import("runtime_filter.zig").Trial = .{},
    threads: usize = 1,
    /// Each build column as codes (`inCodes`), made under `bloom_mtx` as the Bloom filter
    /// is; empty until one is asked for.
    coded: []Coded = &.{},
    /// Made by `createNumbered`: every row a key indexes, part after part and
    /// ascending within a part (part p's at `part_starts[p]..part_starts[p + 1]`),
    /// beside each its key's number within the part (`part_keys`), and each build
    /// row's place among them (`row_places`, `no_place` for a row in none);
    /// `numberedPart` reads one part, `keyNumber` a probe row's key. A numbered
    /// index keeps no chains (`next` is empty). Empty otherwise.
    part_rows: []const u32 = &.{},
    part_starts: []const u32 = &.{},
    part_keys: []const u32 = &.{},
    row_places: []const u32 = &.{},
    /// The distinct keys over every part, numbered `0..key_count` by `keyNumber`.
    key_count: u32 = 0,
    /// The keys as a bitmap over the range they span, when they lie close enough
    /// together: it takes the place of `parts` and `hashes`.
    dense: ?DenseKeys = null,
    /// With `dense` over one of several keys, every build row's `Mate`, in the place of
    /// `next`, and the places of the others (`rest`). Empty otherwise.
    links: []const Mate = &.{},
    rest: Spans = undefined,

    pub const no_place = std.math.maxInt(u32);

    /// Held to allocate from any index's `state` while lanes run, within `bloom_mtx`.
    var making: std.Thread.Mutex = .{};

    /// A text column's rows handed on so far, and once they were as many as the build's,
    /// the column as codes, if its strings are few enough.
    const Coded = struct { rows: usize = 0, tried: bool = false, col: ?column.Column = null };

    /// The strings a build column may have to be handed on as codes.
    const coded_max = 1 << 14;

    /// The next build row with the one key `dense` is over, 1 + it, 0 for none, and where
    /// this row's other keys lie in `rest`.
    const Mate = extern struct { next: u32, rest: u32 };

    /// What the probe side asks of an index: the kinds its key columns are of, one a key,
    /// when they are not the build's, and whether it takes the build's rows or only
    /// whether there is one (`held`), as a semi or anti join on its keys alone does.
    pub const Asks = struct {
        kinds: ?[]const types.TypeKind = null,
        held: bool = false,

        pub fn of(kinds: ?[]const types.TypeKind, kind: ast.JoinKind, residual: bool) Asks {
            return .{ .kinds = kinds, .held = !residual and (kind == .semi or kind == .anti) };
        }
    };

    const Part = struct {
        table: keytable.GroupTable = undefined,
        fixed: *keytable.FixedStore(Head) = undefined,
        boxed: *keytable.GroupStore(Head) = undefined,
        /// For one fixed-width key, the table itself: each slot the key word and its
        /// chain's first row, so a probe reads one slot where `table` reads a slot,
        /// then a record. Empty otherwise.
        ints: []Slot = &.{},
        /// The part's distinct keys, and the number its first key takes among every
        /// part's (the keys of the parts before it).
        keys: u32 = 0,
        base: u32 = 0,
    };

    /// A key word, 1 + the first build row holding it (0 marks an empty slot) and the
    /// key's number within its part, in the order the part met its keys.
    const Slot = extern struct { key: i64, row: u32, id: u32 = 0 };

    /// One part of a numbered index: its rows ascending, each one's key number within
    /// the part, below `count`, `base`, what lifts that number to `keyNumber`'s, and
    /// `at`, where its rows start in `part_rows`.
    pub const NumberedPart = struct { rows: []const u32, keys: []const u32, count: u32, base: u32, at: u32 };

    /// A build at least this large is partitioned and filled in parallel.
    const parallel_min = 1 << 16;

    /// Drain `build` into a scratch arena, materialize it in `state` and index
    /// `right_keys` on up to `threads` threads; the drained batches are freed once
    /// copied, so the build side is held once.
    pub fn create(
        state: std.mem.Allocator,
        build: Op,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        cap: usize,
        threads: usize,
    ) anyerror!*JoinIndex {
        return createMeeting(state, build, right_schema, right_keys, .{}, cap, threads);
    }

    /// `create` keyed for a probe whose key columns are of `asks.kinds`, as `fromBatchesMeeting`.
    pub fn createMeeting(
        state: std.mem.Allocator,
        build: Op,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        asks: Asks,
        cap: usize,
        threads: usize,
    ) anyerror!*JoinIndex {
        return drainAndIndex(state, build, right_schema, right_keys, asks, cap, threads, false);
    }

    /// `createMeeting`, its keys numbered (`part_rows`, `keyNumber`), for a join that
    /// takes each key's rows together rather than walking their chain.
    pub fn createNumbered(
        state: std.mem.Allocator,
        build: Op,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        asks: Asks,
        cap: usize,
        threads: usize,
    ) anyerror!*JoinIndex {
        return drainAndIndex(state, build, right_schema, right_keys, asks, cap, threads, true);
    }

    fn drainAndIndex(
        state: std.mem.Allocator,
        build: Op,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        asks: Asks,
        cap: usize,
        threads: usize,
        numbered: bool,
    ) anyerror!*JoinIndex {
        var pull = std.heap.ArenaAllocator.init(pagecache.process);
        defer pull.deinit();
        var bytes: usize = 0;
        const chunks = try drainBuild(pull.allocator(), build, &bytes, cap);
        return fromBatchesWith(state, chunks, right_schema, right_keys, asks, bytes, cap, threads, numbered);
    }

    /// Index `chunks` (holding `bytes`), copied into `state`; checked against `cap`
    /// before anything is copied. Each partition takes its rows in reverse, so
    /// prepending leaves duplicate chains in build order.
    pub fn fromBatches(
        state: std.mem.Allocator,
        chunks: []const Batch,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        bytes: usize,
        cap: usize,
        threads: usize,
    ) anyerror!*JoinIndex {
        return fromBatchesMeeting(state, chunks, right_schema, right_keys, .{}, bytes, cap, threads);
    }

    /// `fromBatches` keyed for a probe whose key columns are of `asks.kinds` (one kind a
    /// key), each build key column's words from `keyhash.meetKind`.
    pub fn fromBatchesMeeting(
        state: std.mem.Allocator,
        chunks: []const Batch,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        asks: Asks,
        bytes: usize,
        cap: usize,
        threads: usize,
    ) anyerror!*JoinIndex {
        return fromBatchesWith(state, chunks, right_schema, right_keys, asks, bytes, cap, threads, false);
    }

    fn fromBatchesWith(
        state: std.mem.Allocator,
        chunks: []const Batch,
        right_schema: *const types.Schema,
        right_keys: []const usize,
        asks: Asks,
        bytes: usize,
        cap: usize,
        threads: usize,
        numbered: bool,
    ) anyerror!*JoinIndex {
        var n: usize = 0;
        for (chunks) |b| n += b.len;
        if (n >= std.math.maxInt(u32)) return error.JoinBuildTooLarge;
        if (bytes + (if (right_keys.len > 0) indexOverhead(n, right_keys.len) else 0) > cap) return error.JoinBuildTooLarge;
        const batch = try concatBatches(state, chunks, right_schema, n);

        const self = try state.create(JoinIndex);
        self.* = .{ .build_batch = batch, .keys = right_keys, .state = state, .threads = threads };
        if (right_keys.len == 0) return self;

        const want = try state.alloc(types.TypeKind, right_keys.len);
        const kinds = try state.alloc(keyhash.KeyKind, right_keys.len);
        for (right_keys, want, kinds, 0..) |k, *w, *kk, j| {
            const m = keyhash.meetKind(right_schema.fields[k].ty.kind, if (asks.kinds) |p| p[j] else null);
            w.* = m.want;
            kk.* = m.kind orelse blk: {
                self.fixed = false;
                break :blk .i64k;
            };
        }
        if (right_keys.len > keyhash.max_fixed_keys) self.fixed = false;
        self.want = want;
        self.kinds = kinds;
        var b = Build{ .ix = self, .n = n, .nulls = try state.alloc(bool, n) };
        if (self.fixed) {
            const cols = try state.alloc(column.Column, right_keys.len);
            const texts = try state.alloc(?TextKeys, right_keys.len);
            for (right_keys, cols, texts, want, kinds) |k, *c, *t, *w, *kk| {
                c.* = batch.columns[k];
                t.* = null;
                if (kk.* != .strk) continue;
                const made = try TextKeys.init(state, try column.spell(state, c.*), n, threads);
                t.* = made.keys;
                c.* = numberedText(c.*, made.ids);
                w.* = .int;
                kk.* = .i64k;
            }
            self.texts = texts;
            const keyer = (try self.probeEncoder(state, right_keys)).?;
            b.enc = try keyer.enc.encode(state, cols, n, undefined, false);
        }
        if (!numbered and self.fixed) if (try self.fillDense(&b, asks.held, threads)) return self;
        const chain = try self.chains(if (numbered) 0 else n);
        b.hashes = try state.alloc(u64, n);
        const nparts: usize = if (n >= parallel_min and threads > 1) keytable.parts else 1;
        b.nc = par.chunks(n, 1 << 15);
        if (!self.fixed) b.vals = try state.alloc(Value, (b.nc + keytable.parts) * right_keys.len);
        b.counts = try state.alloc(u32, b.nc * nparts);
        @memset(b.counts, 0);
        b.nparts = nparts;
        try par.each(threads, b.nc, &b, Build.hashChunk);
        b.starts = try state.alloc(u32, nparts + 1);
        b.offs = try state.alloc(u32, b.nc * nparts);
        var at: u32 = 0;
        for (0..nparts) |p| {
            b.starts[p] = at;
            for (0..b.nc) |c| {
                b.offs[c * nparts + p] = at;
                at += b.counts[c * nparts + p];
            }
        }
        b.starts[nparts] = at;
        b.order = try state.alloc(u32, at);
        var laid = std.heap.ArenaAllocator.init(pagecache.process);
        defer laid.deinit();
        if (numbered) {
            b.ids = try state.alloc(u32, at);
            b.places = try state.alloc(u32, n);
            if (b.enc != null and right_keys.len == 1) {
                b.laid_keys = try laid.allocator().alloc(i64, at);
                b.laid_hashes = try laid.allocator().alloc(u64, at);
            }
        }
        try par.each(threads, b.nc, &b, Build.scatterChunk);

        const tsa = try state.create(std.heap.ThreadSafeAllocator);
        tsa.* = .{ .child_allocator = state };
        b.alloc = tsa.allocator();
        self.parts = try state.alloc(Part, nparts);
        try par.each(threads, nparts, &b, Build.fillPart);
        if (b.failed) |e| return e;
        if (numbered) {
            var base: u32 = 0;
            for (self.parts) |*pt| {
                pt.base = base;
                base += pt.keys;
            }
            self.key_count = base;
            self.part_rows = b.order;
            self.part_starts = b.starts;
            self.part_keys = b.ids;
            self.row_places = b.places;
        }
        for (b.nulls) |nl| if (nl) {
            self.has_null_key = true;
            break;
        };
        self.unique = if (numbered) self.key_count == at else std.mem.allEqual(u32, chain, 0);
        self.hashes = b.hashes;
        self.null_keys = b.nulls;
        if (b.enc) |e| self.absent = e.absent;
        return self;
    }

    /// `next` for `n` rows, none chained yet.
    fn chains(self: *JoinIndex, n: usize) ![]u32 {
        const chain = try self.state.alloc(u32, n);
        @memset(chain, 0);
        self.next = chain;
        return chain;
    }

    /// Fills `dense`, and the chains of keys met twice, when the keys lie close enough
    /// together; false, with nothing done but the nulls, when they do not. For a probe
    /// that asks only whether a key is `held`, `first` gives some row and no chain.
    fn fillDense(self: *JoinIndex, b: *Build, held: bool, threads: usize) !bool {
        const cols = self.build_batch.columns;
        if (keysAllValid(cols, self.keys, b.n)) @memset(b.nulls, false) else for (b.nulls, 0..) |*nl, r| {
            nl.* = anyNullKey(cols, self.keys, r);
        }
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        const e = b.enc.?;
        const dropped = if (e.absent.len == 0) b.nulls else try scratch.allocator().alloc(bool, b.n);
        if (e.absent.len > 0) for (dropped, 0..) |*d, r| {
            d.* = b.dropped(r);
        };
        const lanes = if (b.n >= parallel_min) threads else 1;
        if (try DenseKeys.init(self.state, scratch.allocator(), e, .all, dropped, lanes)) |made| {
            self.dense = made.keys;
            self.unique = made.keys.count == made.indexed;
            if (!held and !made.in_order) try self.dense.?.fillRows(self.state, made.places, if (self.unique) &.{} else try self.chains(b.n), lanes);
        } else if (e.nk == 1 or !try self.fillByOne(b.n, e, scratch.allocator(), dropped, lanes)) return false;
        self.has_null_key = std.mem.indexOfScalar(bool, b.nulls, true) != null;
        self.null_keys = b.nulls;
        self.absent = e.absent;
        return true;
    }

    /// The rows one of several keys may be shared by, for `dense` to be over it alone.
    const shared_max = 8;

    /// Fills `dense` over the first of `e`'s keys that lies close enough together and
    /// whose every value few rows share (an order's lines, a part's suppliers), and
    /// `links`, which chain them; false when none is so, or the others' range is too large.
    fn fillByOne(self: *JoinIndex, n: usize, e: keytable.Encoded, scratch: std.mem.Allocator, dropped: []const bool, lanes: usize) !bool {
        for (0..e.nk) |j| {
            const rest = (try Spans.over(self.state, e, .{ .but = j }, dropped, std.math.maxInt(u32))) orelse continue;
            const made = (try DenseKeys.init(self.state, scratch, e, .{ .only = j }, dropped, lanes)) orelse continue;
            if (made.keys.count * shared_max < made.indexed) continue;
            var dense = made.keys;
            const next = try scratch.alloc(u32, if (made.in_order) 0 else n);
            @memset(next, 0);
            if (!made.in_order) try dense.fillRows(self.state, made.places, next, lanes);
            const links = try self.state.alloc(Mate, n);
            for (links, try rest.places(scratch, e, n), 0..) |*l, p, r| l.* = .{ .next = if (next.len == 0) 0 else next[r], .rest = p };
            var t = Twins{ .links = links, .nc = par.chunks(n, 1 << 16) };
            try par.each(lanes, t.nc, &t, Twins.look);
            if (t.long.load(.monotonic)) continue;
            self.dense = dense;
            self.links = links;
            self.rest = rest;
            self.unique = !t.found.load(.monotonic);
            return true;
        }
        return false;
    }

    /// Whether any row's chain is past `shared_max`, or has a later row of all its keys.
    const Twins = struct {
        links: []const Mate,
        nc: usize,
        long: std.atomic.Value(bool) = .init(false),
        found: std.atomic.Value(bool) = .init(false),

        fn look(t: *Twins, c: usize) void {
            const r0, const r1 = par.bounds(t.links.len, t.nc, c);
            var twin = false;
            for (t.links[r0..r1]) |l| {
                var at = l.next;
                var steps: usize = 1;
                while (at != 0) : (at = t.links[at - 1].next) {
                    steps += 1;
                    if (steps > shared_max) return t.long.store(true, .monotonic);
                    twin = twin or t.links[at - 1].rest == l.rest;
                }
            }
            if (twin) t.found.store(true, .monotonic);
        }
    };

    /// The first of the rows from `row` on along its chain whose other keys lie at `rest`;
    /// `row` is 1 + it, 0 for none, as `Mate.next`.
    inline fn agreeing(self: *const JoinIndex, rest: u32, row: u32) ?usize {
        var at = row;
        while (at != 0) : (at = self.links[at - 1].next) if (self.links[at - 1].rest == rest) return at - 1;
        return null;
    }

    /// `first` of every probe row at once, 1 + the build row, 0 for none: the first row of
    /// each one's chain, then of those that do not agree the next, and so on, each round
    /// over the rows left without a branch on whether they agree. `who` and `at` are
    /// scratch as long as the batch, as `out` is.
    fn agreeingAll(self: *const JoinIndex, p: Probe, who: []usize, at: []usize, out: []u32) []const u32 {
        const ahead_by = 16;
        @memset(out, 0);
        var left = Join.lookUp(.inner, &self.dense.?, p.places, 0, who, at, &.{});
        while (left > 0) {
            var n: usize = 0;
            for (who[0..left], at[0..left], 0..) |r, b, i| {
                if (i + ahead_by < left) @prefetch(&self.links[at[i + ahead_by]], .{ .rw = .read, .locality = 3 });
                const l = self.links[b];
                const same = l.rest == p.rest[r];
                out[r] = if (same) @intCast(b + 1) else out[r];
                who[n] = r;
                at[n] = l.next -% 1;
                n += @intFromBool(!same and l.next != 0);
            }
            left = n;
        }
        return out;
    }

    /// Whether build row `r` is in its key's chain: its key has no null and some
    /// probe key can equal it.
    pub fn indexed(self: *const JoinIndex, r: usize) bool {
        return !self.null_keys[r] and !(self.absent.len > 0 and self.absent[r]);
    }

    /// Build column `k` as codes into its strings, for `n` more of its rows to be taken as
    /// they are: null while fewer were taken than it has, which is when finding out what
    /// strings it has would cost more than it spares, and when it has many or is not text.
    fn inCodes(self: *JoinIndex, k: usize, n: usize) !?column.Column {
        const c = self.build_batch.columns[k];
        if (c.data != .bytes) return null;
        self.bloom_mtx.lock();
        defer self.bloom_mtx.unlock();
        if (self.coded.len == 0) {
            making.lock();
            defer making.unlock();
            const all = try self.state.alloc(Coded, self.build_batch.columns.len);
            @memset(all, .{});
            self.coded = all;
        }
        const it = &self.coded[k];
        it.rows += n;
        if (it.tried or it.rows < c.len) return it.col;
        it.tried = true;
        making.lock();
        defer making.unlock();
        it.col = try TextKeys.coded(self.state, c, self.threads, coded_max);
        return it.col;
    }

    /// A Bloom filter of the build side's non-null keys, made on the first call; the
    /// lanes probing one index share it.
    pub fn filter(self: *JoinIndex) !*const Bloom {
        self.bloom_mtx.lock();
        defer self.bloom_mtx.unlock();
        if (self.bloom == null) {
            making.lock();
            defer making.unlock();
            var n: usize = 0;
            for (self.null_keys) |nl| n += @intFromBool(!nl);
            const f = try Bloom.init(self.state, n);
            for (self.hashes, self.null_keys) |h, nl| if (!nl) f.insert(h);
            self.bloom = f;
        }
        return &self.bloom.?;
    }

    /// The parallel build's shared state: each row's hash and partition order, filled
    /// a chunk at a time, then each partition's table a partition at a time.
    const Build = struct {
        ix: *JoinIndex,
        n: usize,
        hashes: []u64 = &.{},
        nulls: []bool,
        enc: ?keytable.Encoded = null,
        nc: usize = 0,
        nparts: usize = 1,
        counts: []u32 = &.{},
        offs: []u32 = &.{},
        starts: []u32 = &.{},
        order: []u32 = &.{},
        alloc: std.mem.Allocator = undefined,
        failed: ?anyerror = null,
        vals: []Value = &.{},
        /// For a numbered index, each row of `order`'s key number within its part,
        /// and each build row's place in `order`; for one of one fixed-width key,
        /// each row of `order`'s key word and hash, laid in `order` as the scatter
        /// meets them, so each part reads its own in order.
        ids: []u32 = &.{},
        places: []u32 = &.{},
        laid_keys: []i64 = &.{},
        laid_hashes: []u64 = &.{},

        fn part(b: *const Build, h: u64) usize {
            return if (b.nparts == 1) 0 else keytable.partOf(h);
        }

        /// A row that never matches and is not indexed: a NULL key, or one whose
        /// value has no word of the kind the probe side meets it as. Only the first
        /// makes the index hold a NULL key.
        fn dropped(b: *const Build, r: usize) bool {
            if (b.nulls[r]) return true;
            const e = b.enc orelse return false;
            return e.absent.len > 0 and e.absent[r];
        }

        fn hashChunk(b: *Build, c: usize) void {
            const r0, const r1 = par.bounds(b.n, b.nc, c);
            const cols = b.ix.build_batch.columns;
            const nk = b.ix.keys.len;
            for (r0..r1) |r| {
                b.nulls[r] = anyNullKey(cols, b.ix.keys, r);
                if (b.dropped(r)) continue;
                b.hashes[r] = if (b.enc) |e| e.hash(r) else blk: {
                    const v = b.vals[c * nk ..][0..nk];
                    for (b.ix.keys, v) |k, *x| x.* = cols[k].getValue(r);
                    break :blk keyhash.MultiKeyCtx.hash(.{}, v);
                };
                b.counts[c * b.nparts + b.part(b.hashes[r])] += 1;
            }
        }

        fn scatterChunk(b: *Build, c: usize) void {
            const r0, const r1 = par.bounds(b.n, b.nc, c);
            const offs = b.offs[c * b.nparts ..][0..b.nparts];
            for (r0..r1) |r| {
                if (b.dropped(r)) {
                    if (b.places.len > 0) b.places[r] = no_place;
                    continue;
                }
                const p = b.part(b.hashes[r]);
                if (b.places.len > 0) b.places[r] = offs[p];
                if (b.laid_keys.len > 0) {
                    b.laid_keys[offs[p]] = b.enc.?.keys[r];
                    b.laid_hashes[offs[p]] = b.hashes[r];
                }
                b.order[offs[p]] = @intCast(r);
                offs[p] += 1;
            }
        }

        fn fillPart(b: *Build, p: usize) void {
            b.fill(p) catch |e| {
                b.failed = e;
            };
        }

        fn fill(b: *Build, p: usize) !void {
            const ix = b.ix;
            const rows_ = b.order[b.starts[p]..b.starts[p + 1]];
            const ids = if (b.ids.len > 0) b.ids[b.starts[p]..b.starts[p + 1]] else b.ids[0..0];
            const slots = keytable.GroupTable.capAtLeast(rows_.len, 16);
            const pt = &ix.parts[p];
            pt.* = .{};
            if (b.enc) |e| if (ix.keys.len == 1) return if (ids.len > 0) b.numberInts(pt, p) else b.fillInts(pt, rows_, e.keys, slots);
            pt.table = try keytable.GroupTable.init(b.alloc, if (ids.len > 0) @min(slots, numbered_slots) else slots);
            pt.fixed = try b.alloc.create(keytable.FixedStore(Head));
            pt.fixed.* = .init(b.alloc, ix.keys.len, &head_payload);
            pt.boxed = try b.alloc.create(keytable.GroupStore(Head));
            pt.boxed.* = .init(b.alloc, ix.keys.len, &head_payload);
            const nk = ix.keys.len;
            std.mem.reverse(u32, rows_);
            var sl = driver.slices(0, rows_.len);
            if (b.enc) |e| {
                var v = Link(keytable.FixedStore(Head)){ .ix = ix, .tb = &pt.table, .st = pt.fixed, .ids = ids };
                const runs = keytable.Runs(i64).over(nk, rows_, b.hashes, e.keys, e.masks);
                while (try sl.next()) |r| try keytable.probe(keytable.FixedStore(Head), .alias, &runs, r[0], r[1], &v);
                pt.keys = @intCast(pt.fixed.len);
            } else {
                var v = Link(keytable.GroupStore(Head)){ .ix = ix, .tb = &pt.table, .st = pt.boxed, .ids = ids };
                const vals = keytable.ValueRows{ .cols = ix.build_batch.columns, .idx = ix.keys, .buf = b.vals[(b.nc + p) * nk ..][0..nk], .hashes = b.hashes, .rows = rows_ };
                while (try sl.next()) |r| try keytable.probe(keytable.GroupStore(Head), .alias, &vals, r[0], r[1], &v);
                pt.keys = @intCast(pt.boxed.len);
            }
            if (ids.len > 0) {
                std.mem.reverse(u32, rows_);
                std.mem.reverse(u32, ids);
            }
        }

        /// One key's partition indexed in `Slot`s: each row prepended to its key's
        /// chain, the rows taken in reverse so a chain stays in build order.
        fn fillInts(b: *Build, pt: *Part, rows_: []u32, keys: []const i64, slots: usize) !void {
            const t = try b.alloc.alloc(Slot, slots);
            @memset(t, .{ .key = 0, .row = 0 });
            const m = slots - 1;
            const next = @constCast(b.ix.next);
            var j = rows_.len;
            while (j > 0) {
                j -= 1;
                try driver.atStep(j);
                const r = rows_[j];
                if (j >= 8) @prefetch(&t[@intCast(b.hashes[rows_[j - 8]] & m)], .{ .rw = .write, .locality = 3 });
                const k = keys[r];
                var i: usize = @intCast(b.hashes[r] & m);
                while (true) : (i = (i + 1) & m) {
                    const sl = &t[i];
                    if (sl.row == 0) {
                        sl.* = .{ .key = k, .row = r + 1 };
                        break;
                    }
                    if (sl.key == k) {
                        next[r] = sl.row;
                        sl.row = r + 1;
                        break;
                    }
                }
            }
            pt.ints = t;
        }

        /// A numbered index's one-key partition `p`: each row's key found or added in
        /// build order, its first row kept, and its number set beside the row, the
        /// keys and hashes read in the part's own order (`laid_keys`). The table starts
        /// at `numbered_slots` and doubles as its keys fill it, so it is sized for the
        /// keys rather than the rows: a key can have many rows, and the probe then
        /// reads a table that fits a cache. No chain is kept.
        fn numberInts(b: *Build, pt: *Part, p: usize) !void {
            const lo = b.starts[p];
            const hi = b.starts[p + 1];
            const rows_ = b.order[lo..hi];
            const hashes = b.laid_hashes[lo..hi];
            var t = try b.alloc.alloc(Slot, @min(keytable.GroupTable.capAtLeast(rows_.len, 16), numbered_slots));
            @memset(t, .{ .key = 0, .row = 0 });
            var m = t.len - 1;
            var count: u32 = 0;
            for (rows_, b.laid_keys[lo..hi], hashes, b.ids[lo..hi], 0..) |r, k, h, *id, j| {
                try driver.atStep(j);
                if (j + 8 < hashes.len) @prefetch(&t[@intCast(hashes[j + 8] & m)], .{ .rw = .write, .locality = 3 });
                var i: usize = @intCast(h & m);
                id.* = while (true) : (i = (i + 1) & m) {
                    const sl = &t[i];
                    if (sl.row == 0) {
                        sl.* = .{ .key = k, .row = r + 1, .id = count };
                        count += 1;
                        break sl.id;
                    }
                    if (sl.key == k) break sl.id;
                };
                if ((count + 1) * 10 >= t.len * 7) {
                    t = try b.rehash(t, t.len * 2);
                    m = t.len - 1;
                }
            }
            pt.keys = count;
            pt.ints = t;
        }

        /// The slots a numbered index's tables start with, doubling as its keys fill them.
        const numbered_slots = 1 << 10;

        /// Table `t`'s keys moved into one of `slots` slots, each at its hash's place.
        fn rehash(b: *Build, t: []Slot, slots: usize) ![]Slot {
            const c = try b.alloc.alloc(Slot, slots);
            @memset(c, .{ .key = 0, .row = 0 });
            const m = slots - 1;
            for (t) |s| {
                if (s.row == 0) continue;
                var i: usize = @intCast(b.hashes[s.row - 1] & m);
                while (c[i].row != 0) i = (i + 1) & m;
                c[i] = s;
            }
            b.alloc.free(t);
            return c;
        }

        /// `fill`'s side of `keytable.probe`: each build row prepended to its key's
        /// chain, the rows taken in reverse so a chain stays in build order; for a
        /// numbered index, its key's number set beside it and the key's first row
        /// kept, with no chain.
        fn Link(comptime Store: type) type {
            return struct {
                ix: *JoinIndex,
                tb: *keytable.GroupTable,
                st: *Store,
                /// A numbered index's key numbers, one a row in the order the rows
                /// are met; empty otherwise.
                ids: []u32,
                at: usize = 0,

                pub inline fn hit(c: *@This(), r: usize, _: u64, _: anytype, x: keytable.Hit(Store)) !void {
                    if (c.ids.len == 0) return c.ix.link(Head.of(x.rec.tail), x.found, r);
                    Head.of(x.rec.tail).* = r;
                    c.ids[c.at] = x.slot;
                    c.at += 1;
                }
            };
        }
    };

    /// Prepends build row `r` to its key's chain.
    fn link(self: *JoinIndex, head: *u64, found: bool, r: usize) void {
        if (found) @constCast(self.next)[r] = @intCast(head.* + 1);
        head.* = r;
    }

    /// A text column as the numbers its strings are keyed by.
    fn numberedText(c: column.Column, ids: []i64) column.Column {
        return .{ .ty = if (c.ty.nullable) types.Type.init(.int).asNullable() else types.Type.init(.int), .len = c.len, .validity = c.validity, .data = .{ .i64 = ids } };
    }

    /// What a probing operator keys its batches with, the build's key words its target:
    /// `keys` are its key columns, handed to `enc` side by side, and `memo` what it learnt
    /// of each text key's last dictionary, kept in `keep`.
    pub const Keyer = struct {
        enc: keytable.Encoder,
        keys: []const usize,
        memo: []TextKeys.Memo,
        keep: std.mem.Allocator,

        fn encode(k: Keyer, ix: *const JoinIndex, a: std.mem.Allocator, b: Batch) !keytable.Encoded {
            const cols = try a.alloc(column.Column, k.keys.len);
            for (k.keys, cols, ix.texts, k.memo) |at, *c, t, *m| {
                c.* = b.columns[at];
                if (t) |*x| c.* = numberedText(c.*, try x.find(a, k.keep, m, c.*, b.len));
            }
            return k.enc.encode(a, cols, b.len, undefined, true);
        }
    };

    fn partOfHash(self: *const JoinIndex, h: u64) *const Part {
        return &self.parts[if (self.parts.len == 1) 0 else keytable.partOf(h)];
    }

    pub fn rows(self: *const JoinIndex) usize {
        return self.build_batch.len;
    }

    /// The `Keyer` of a probe whose key columns are `probe_keys`; in `a`, as one index of
    /// a grace join is freed before the next.
    pub fn probeEncoder(self: *const JoinIndex, a: std.mem.Allocator, probe_keys: []const usize) !?Keyer {
        if (!self.fixed or self.keys.len == 0) return null;
        const side = try a.alloc(usize, probe_keys.len);
        for (side, 0..) |*s, j| s.* = j;
        var enc = try keytable.Encoder.init(a, side, try a.dupe(keyhash.KeyKind, self.kinds));
        enc.want = try a.dupe(types.TypeKind, self.want);
        const memo = try a.alloc(TextKeys.Memo, probe_keys.len);
        @memset(memo, .{});
        return .{ .enc = enc, .keys = probe_keys, .memo = memo, .keep = a };
    }

    /// `lb`'s keys hashed and encoded as the build's, column at a time.
    pub fn probe(self: *const JoinIndex, a: std.mem.Allocator, lb: Batch, probe_keys: []const usize, enc: ?Keyer) !Probe {
        if (self.dense) |*d| {
            const e = try enc.?.encode(self, a, lb);
            return .{ .places = try d.spans.places(a, e, lb.len), .rest = if (self.links.len > 0) try self.rest.places(a, e, lb.len) else &.{} };
        }
        const miss = try a.alloc(bool, lb.len);
        const hashes = try a.alloc(u64, lb.len);
        const empty = self.keys.len == 0 or self.build_batch.len == 0;
        if (empty or !keysAllValid(lb.columns, probe_keys, lb.len)) {
            for (miss, 0..) |*m, r| m.* = empty or anyNullKey(lb.columns, probe_keys, r);
        } else @memset(miss, false);
        if (empty) return .{ .hashes = hashes, .miss = miss };
        if (enc) |en| {
            const e = try en.encode(self, a, lb);
            if (e.nk == 1 and e.masks.len == 0 and e.absent.len == 0 and std.mem.allEqual(bool, miss, false)) {
                for (hashes, e.hkeys[0..lb.len]) |*h, k| h.* = keytable.fixedHash(&.{k}, 0);
            } else for (hashes, miss, 0..) |*h, *m, r| {
                if (e.absent.len > 0 and e.absent[r]) m.* = true;
                h.* = if (m.*) 0 else e.hash(r);
            }
            return .{ .hashes = hashes, .miss = miss, .enc = e };
        }
        const nk = probe_keys.len;
        const vals = try a.alloc(Value, lb.len * nk);
        for (hashes, miss, 0..) |*h, m, r| {
            const v = vals[r * nk ..][0..nk];
            for (probe_keys, v) |k, *x| x.* = lb.columns[k].getValue(r);
            h.* = if (m) 0 else keyhash.MultiKeyCtx.hash(.{}, v);
        }
        return .{ .hashes = hashes, .miss = miss, .boxed = vals };
    }

    /// Ahead of looking up row `r`: the slot of the row 16 on prefetched, and the record
    /// of the row 8 on.
    pub inline fn ahead(self: *const JoinIndex, p: Probe, r: usize) void {
        if (self.dense != null) return;
        if (r + 16 < p.miss.len and !p.miss[r + 16]) self.prefetch(p.hashes[r + 16]);
        if (r + 8 < p.miss.len and !p.miss[r + 8]) self.prefetchRecord(p.hashes[r + 8]);
    }

    pub fn prefetch(self: *const JoinIndex, h: u64) void {
        const pt = self.partOfHash(h);
        if (pt.ints.len > 0) return @prefetch(&pt.ints[@intCast(h & (pt.ints.len - 1))], .{ .rw = .read, .locality = 3 });
        pt.table.prefetch(h);
    }

    pub fn prefetchRecord(self: *const JoinIndex, h: u64) void {
        const pt = self.partOfHash(h);
        if (pt.ints.len > 0) return;
        if (self.fixed) pt.table.prefetchRecord(h, pt.fixed) else pt.table.prefetchRecord(h, pt.boxed);
    }

    /// The first build row whose keys equal probe row `r`'s, or null; walk the rest
    /// with `chainNext`.
    pub fn first(self: *const JoinIndex, p: Probe, r: usize) ?usize {
        if (self.dense) |*d| {
            const row = d.row(p.places[r]) orelse return null;
            return if (self.links.len == 0) row else self.agreeing(p.rest[r], @intCast(row + 1));
        }
        if (p.miss[r]) return null;
        const h = p.hashes[r];
        const pt = self.partOfHash(h);
        if (pt.ints.len > 0) {
            const k = p.enc.?.key(r);
            if (k.mask != 0) return null;
            const m = pt.ints.len - 1;
            var i: usize = @intCast(h & m);
            while (true) : (i = (i + 1) & m) {
                const sl = pt.ints[i];
                if (sl.row == 0) return null;
                if (sl.key == k.vals[0]) return sl.row - 1;
            }
        }
        if (self.fixed) {
            const slot = pt.table.find(h, p.enc.?.key(r), pt.fixed) orelse return null;
            return @intCast(Head.of(pt.fixed.at(slot).tail).*);
        }
        const nk = self.keys.len;
        const slot = pt.table.find(h, @as([]const Value, p.boxed[r * nk ..][0..nk]), pt.boxed) orelse return null;
        return @intCast(Head.of(pt.boxed.at(slot).tail).*);
    }

    /// Whether `firstOfAll` serves `p`: one key of a fixed width, hashed. A probe of an
    /// index over no rows has no keys to look up.
    fn oneWord(self: *const JoinIndex, p: Probe) bool {
        return p.enc != null and self.dense == null and self.fixed and self.keys.len == 1 and self.parts.len > 0;
    }

    /// `first` of every probe row at once, for `oneWord`: 1 + the build row, 0 for none. The
    /// first slot of each row is read without a branch on what it holds, and only the rows
    /// whose slot is another key's go on to the next one, round after round: a join that
    /// drops most rows, which `first` tells one at a time, mispredicts none of them.
    /// `who` is scratch as long as the batch, as `out` is.
    fn firstOfAll(self: *const JoinIndex, p: Probe, who: []u32, at: []u32, out: []u32) []const u32 {
        const keys = p.enc.?.keys;
        const one = self.parts.len == 1;
        var size: usize = 0;
        for (self.parts) |*pt| size += pt.ints.len;
        const far = size > far_slots;
        const ahead_by = 16;
        var left: usize = 0;
        for (p.hashes, p.miss, keys[0..out.len], out, 0..) |h, miss, k, *o, r| {
            if (far and r + ahead_by < out.len) {
                const x = p.hashes[r + ahead_by];
                const to = self.parts[if (one) 0 else keytable.partOf(x)].ints;
                @prefetch(&to[@intCast(x & (to.len - 1))], .{ .rw = .read, .locality = 3 });
            }
            const t = self.parts[if (one) 0 else keytable.partOf(h)].ints;
            const i: usize = @intCast(h & (t.len - 1));
            const sl = t[i];
            const same = sl.key == k and !miss;
            o.* = if (same) sl.row else 0;
            who[left] = @intCast(r);
            at[left] = @intCast(i + 1);
            left += @intFromBool(!same and !miss and sl.row != 0);
        }
        while (left > 0) {
            var n: usize = 0;
            for (who[0..left], at[0..left]) |r, j| {
                const t = self.parts[if (one) 0 else keytable.partOf(p.hashes[r])].ints;
                const i = j & (t.len - 1);
                const sl = t[i];
                const same = sl.key == keys[r];
                out[r] = if (same) sl.row else 0;
                who[n] = r;
                at[n] = @intCast(i + 1);
                n += @intFromBool(!same and sl.row != 0);
            }
            left = n;
        }
        return out;
    }

    /// The slots past which a table lies outside the nearer caches.
    const far_slots = 1 << 15;

    /// The number of probe row `r`'s key among a numbered index's keys (as
    /// `numberedPart` numbers them), or null where no build row holds it. It repeats
    /// `first`'s lookup rather than sharing one body with it, through which `first`,
    /// the hash join's probe, ran slower.
    pub fn keyNumber(self: *const JoinIndex, p: Probe, r: usize) ?u32 {
        if (p.miss[r]) return null;
        const h = p.hashes[r];
        const pt = self.partOfHash(h);
        if (pt.ints.len > 0) {
            const k = p.enc.?.key(r);
            if (k.mask != 0) return null;
            const m = pt.ints.len - 1;
            var i: usize = @intCast(h & m);
            while (true) : (i = (i + 1) & m) {
                const sl = pt.ints[i];
                if (sl.row == 0) return null;
                if (sl.key == k.vals[0]) return pt.base + sl.id;
            }
        }
        if (self.fixed) return pt.base + (pt.table.find(h, p.enc.?.key(r), pt.fixed) orelse return null);
        const nk = self.keys.len;
        return pt.base + (pt.table.find(h, @as([]const Value, p.boxed[r * nk ..][0..nk]), pt.boxed) orelse return null);
    }

    /// Part `p` of a numbered index, `0..numberedParts()`.
    pub fn numberedPart(self: *const JoinIndex, p: usize) NumberedPart {
        const lo = self.part_starts[p];
        const hi = self.part_starts[p + 1];
        return .{ .rows = self.part_rows[lo..hi], .keys = self.part_keys[lo..hi], .count = self.parts[p].keys, .base = self.parts[p].base, .at = lo };
    }

    pub fn numberedParts(self: *const JoinIndex) usize {
        return self.parts.len;
    }

    pub fn chainNext(self: *const JoinIndex, row: usize) ?usize {
        if (self.links.len > 0) return self.agreeing(self.links[row].rest, self.links[row].next);
        if (self.next.len == 0) return null;
        const nx = self.next[row];
        return if (nx == 0) null else nx - 1;
    }
};

/// Key pushdown's limits: the probe rows and bytes read ahead before giving up,
/// and the distinct values sent per key before a range stands in for them.
pub const default_prefetch_rows: usize = 100_000;
pub const default_prefetch_bytes: usize = 64 << 20;
pub const default_push_cap: usize = 1000;

pub const Join = struct {
    stats: Stats = .{},
    probe: Op,
    build: ?Op,
    index: ?*JoinIndex = null,
    left_keys: []const usize,
    right_keys: []const usize,
    probe_enc: ?JoinIndex.Keyer = null,
    probe_keyed: bool = false,
    probe_kinds: ?[]const types.TypeKind = null,
    threads: usize = 1,
    left_schema: *const types.Schema,
    right_schema: *const types.Schema,
    out_schema: *const types.Schema,
    kind: ast.JoinKind,
    null_aware: bool = false,
    state: std.mem.Allocator,
    err: ?*ErrCtx = null,
    build_cap: ?usize = null,
    note: []const u8 = "",
    /// The join's right side as written, which a runtime filter standing for it
    /// is named by; `filter_off` keeps it from having one (`runtime_filter = false`).
    name: []const u8 = "",
    filter_off: bool = false,
    /// On a lane, which columns it may hand on undecoded (`runtime/lanes/later.zig`), its
    /// rows then lasting only until it is asked for more.
    leave: ?[]const bool = null,
    /// With `leave`, which text columns may go on as codes alone.
    codes: []const bool = &.{},

    /// Spilling: with a `space`, a build side past `spill_at` bytes switches the
    /// join to grace mode instead of failing, splitting a partition at most
    /// `max_spill_depth` levels deep.
    space: ?Space = null,
    spill_at: usize = std.math.maxInt(usize),
    max_spill_depth: u8 = default_grace_depth,
    grace: ?*Grace = null,

    /// Key pushdown. `push_build` gets the probe side's keys before the build side
    /// is read: the probe is read ahead into memory up to `prefetch_rows` /
    /// `prefetch_bytes` and replayed, and past either the read-ahead stops and no
    /// keys are sent. `push_probe` gets the build side's keys once it is indexed,
    /// before the first probe row. At most `push_cap` distinct values per key.
    /// The rest of an outer join's ON, checked over `pair_schema` (a left row and a
    /// right row side by side): a key match counts only where it holds.
    residual: ?*const ast.Expr = null,
    pair_schema: ?*const types.Schema = null,

    push_build: ?keyset.KeyPush = null,
    push_probe: ?keyset.KeyPush = null,
    /// `push_build` only skips Parquet row groups, so a runtime filter that needs
    /// this join's index first may drop it (`runtime/plan/runtime_filters.zig`).
    push_build_yields: bool = false,
    prefetch_rows: usize = default_prefetch_rows,
    prefetch_bytes: usize = default_prefetch_bytes,
    push_cap: usize = default_push_cap,

    matched: ?[]bool = null,
    shared_matched: ?[]platform.Atomic(u64) = null,
    drain_pos: usize = 0,
    probe_done: bool = false,
    prefetched: bool = false,
    probe_ended: bool = false,
    probe_pushed: bool = false,
    replay: []const Batch = &.{},
    replay_pos: usize = 0,

    probe_mem: ?std.heap.ArenaAllocator = null,
    batch_mem: ?std.heap.ArenaAllocator = null,
    pair_mem: ?std.heap.ArenaAllocator = null,
    pending: ?Pending = null,

    cross_mem: ?std.heap.ArenaAllocator = null,
    cross_batch: ?Batch = null,
    cross_pos: usize = 0,
    cross_chunk: usize = 1 << 16,
    cross_bytes: usize = 16 << 20,
    cross_lw: ?[]const usize = null,
    cross_rw: ?[]const usize = null,
    cross_rw_done: bool = false,

    const drain_chunk = 4096;

    pub fn next(self: *Join, arena: std.mem.Allocator) anyerror!?Batch {
        if (self.push_build != null and !self.prefetched) try self.prefetch(arena);
        const ix = (try self.ensureIndex()) orelse return self.nextGrace(arena);
        if (self.push_probe) |kp| if (!self.probe_pushed) {
            self.probe_pushed = true;
            try kp.apply(kp.ctx, try keyset.collect(self.state, &.{ix.build_batch}, self.right_keys, self.push_cap, kp.ranges));
        };
        if (self.kind == .cross) return self.nextCross(arena, ix);
        if (!self.probe_done) {
            if (try self.probeStep(arena, ix, ProbeSide{ .join = self })) |b| return b;
            self.probe_done = true;
        }
        return self.drain(arena, ix);
    }

    /// CROSS: each probe batch, held in `cross_mem`, paired with every build row
    /// at most `cross_chunk` pairs and about `cross_bytes` of strings per call, so
    /// no output batch grows with the product of the sides, nor with how wide its
    /// rows are. `cross_mem` is backed by `state`, so a consumer that
    /// stops pulling (a LIMIT, an error) leaves nothing behind the plan.
    fn nextCross(self: *Join, arena: std.mem.Allocator, ix: *JoinIndex) anyerror!?Batch {
        const nb = ix.build_batch.len;
        while (true) {
            if (self.cross_batch == null) {
                if (self.probe_done or nb == 0) {
                    if (self.cross_mem) |*m| m.deinit();
                    self.cross_mem = null;
                    return null;
                }
                if (self.cross_mem == null) self.cross_mem = std.heap.ArenaAllocator.init(self.state);
                _ = self.cross_mem.?.reset(.retain_capacity);
                const lb = (try self.nextProbe(self.cross_mem.?.allocator())) orelse {
                    self.probe_done = true;
                    continue;
                };
                if (lb.len == 0) continue;
                self.cross_batch = lb;
                self.cross_pos = 0;
                self.cross_lw = try rowWidths(self.cross_mem.?.allocator(), lb);
                if (!self.cross_rw_done) {
                    self.cross_rw = try rowWidths(self.state, ix.build_batch);
                    self.cross_rw_done = true;
                }
            }
            const lb = self.cross_batch.?;
            const end = self.crossEnd(lb.len * nb, nb);
            const n = end - self.cross_pos;
            const lidx = try arena.alloc(usize, n);
            const ridx = try arena.alloc(usize, n);
            for (lidx, ridx, self.cross_pos..) |*l, *r, p| {
                l.* = p / nb;
                r.* = p % nb;
            }
            self.cross_pos = end;
            if (end == lb.len * nb) self.cross_batch = null;
            return try self.gatherOut(arena, ix, lb, lidx, ridx, &.{}, n, false);
        }
    }

    /// Where the pairs from `cross_pos` stop: `cross_chunk` on, or sooner once their
    /// strings pass `cross_bytes`, never before one pair.
    fn crossEnd(self: *const Join, total: usize, nb: usize) usize {
        const cap = @min(total, self.cross_pos + self.cross_chunk);
        if (self.cross_lw == null and self.cross_rw == null) return cap;
        var bytes: usize = 0;
        var p = self.cross_pos;
        while (p < cap) : (p += 1) {
            if (self.cross_lw) |w| bytes += w[p / nb];
            if (self.cross_rw) |w| bytes += w[p % nb];
            if (bytes > self.cross_bytes and p > self.cross_pos) break;
        }
        return p;
    }

    /// The in-memory probe side as `probeStep` reads it.
    const ProbeSide = struct {
        join: *Join,
        fn next(ps: ProbeSide, arena: std.mem.Allocator) anyerror!?Batch {
            return ps.join.nextProbe(arena);
        }
    };

    fn nextProbe(self: *Join, arena: std.mem.Allocator) anyerror!?Batch {
        if (self.replay_pos < self.replay.len) {
            self.replay_pos += 1;
            return self.replay[self.replay_pos - 1];
        }
        if (self.probe_ended) return null;
        return self.probe.next(arena);
    }

    /// Reads the probe side ahead, kept in `state`, and sends its keys when it ended
    /// within the limits; past them it sends none and the build side reads in full.
    fn prefetch(self: *Join, arena: std.mem.Allocator) anyerror!void {
        self.prefetched = true;
        var held = std.array_list.Managed(Batch).init(self.state);
        var rows: usize = 0;
        var bytes: usize = 0;
        while (rows <= self.prefetch_rows and bytes <= self.prefetch_bytes) {
            const b = (try self.probe.next(arena)) orelse {
                self.probe_ended = true;
                break;
            };
            if (b.len == 0) continue;
            try held.append(try b.deepCopy(self.state));
            rows += b.len;
            bytes += b.heapBytes();
        }
        self.replay = held.items;
        if (self.probe_ended)
            try self.push_build.?.apply(self.push_build.?.ctx, try keyset.collect(self.state, self.replay, self.left_keys, self.push_cap, self.push_build.?.ranges));
    }

    /// The index, or null once the join has gone to grace mode.
    fn ensureIndex(self: *Join) anyerror!?*JoinIndex {
        if (self.grace != null) return null;
        const ix = self.index orelse blk: {
            const made = (self.buildIndex() catch |e| {
                if (self.err) |ec| {
                    if (self.null_aware and e == error.JoinBuildTooLarge)
                        notInTooLarge(ec, self.build_cap orelse op_mod.join_build_byte_cap)
                    else
                        ec.set("{s}", .{failLabel(e)});
                }
                return e;
            }) orelse return null;
            self.index = made;
            break :blk made;
        };
        if ((self.kind == .right or self.kind == .full) and self.matched == null and self.shared_matched == null) {
            const m = try self.state.alloc(bool, ix.build_batch.len);
            @memset(m, false);
            self.matched = m;
        }
        return ix;
    }

    /// Frees a spilled join left unfinished by a consumer that stopped pulling: the
    /// partitions not yet joined are deleted, their disk charge given back, and the
    /// current partition's index and mappings freed.
    pub fn release(self: *Join) void {
        if (self.grace) |g| g.deinit();
        self.pending = null;
        for ([_]*?std.heap.ArenaAllocator{ &self.probe_mem, &self.batch_mem, &self.pair_mem }) |m| {
            if (m.*) |*a| a.deinit();
            m.* = null;
        }
    }

    /// Whether this join may spill: never a CROSS join, which has no key to split
    /// on, nor NOT IN, where one null key anywhere on the build side changes every
    /// probe row's answer.
    fn mayGrace(self: *const Join) bool {
        return self.space != null and !self.null_aware and self.kind != .cross and self.right_keys.len > 0;
    }

    fn partCap(self: *const Join) usize {
        return @max(self.spill_at, self.build_cap orelse op_mod.join_build_byte_cap);
    }

    /// What the probe asks of the index; its key column kinds worked out once.
    fn asks(self: *Join) !JoinIndex.Asks {
        if (self.probe_kinds == null) {
            const p = try self.state.alloc(types.TypeKind, self.left_keys.len);
            for (p, self.left_keys) |*x, k| x.* = self.left_schema.fields[k].ty.kind;
            self.probe_kinds = p;
        }
        return .of(self.probe_kinds, self.kind, self.residual != null);
    }

    /// The in-memory index, or null after switching to grace mode. A join that may
    /// spill pulls its build side into a scratch arena, so what it held is freed
    /// once indexed or written out.
    fn buildIndex(self: *Join) anyerror!?*JoinIndex {
        const build = self.build orelse return error.JoinHasNoBuildSide;
        const cap = self.build_cap orelse op_mod.join_build_byte_cap;
        if (!self.mayGrace()) return try JoinIndex.createMeeting(self.state, build, self.right_schema, self.right_keys, try self.asks(), cap, self.threads);
        var pull = std.heap.ArenaAllocator.init(pagecache.process);
        defer pull.deinit();
        var held = std.array_list.Managed(Batch).init(pull.allocator());
        var bytes: usize = 0;
        var rows: usize = 0;
        while (try build.next(pull.allocator())) |b| {
            if (b.len == 0) continue;
            try held.append(b);
            bytes += b.heapBytes();
            rows += b.len;
            if (bytes > self.spill_at) break;
        } else if (bytes + indexOverhead(rows, self.right_keys.len) <= self.spill_at and rows < std.math.maxInt(u32)) {
            return try JoinIndex.fromBatchesMeeting(self.state, held.items, self.right_schema, self.right_keys, try self.asks(), bytes, std.math.maxInt(usize), self.threads);
        }
        try self.startGrace(&pull, held.items, build);
        return null;
    }

    /// Right and full joins emit the build rows no probe row matches.
    fn emitsBuild(self: *const Join) bool {
        return self.kind == .right or self.kind == .full;
    }

    /// Left, full and anti joins emit the probe rows no build row matches.
    fn emitsProbe(self: *const Join) bool {
        return self.kind == .left or self.kind == .full or self.kind == .anti;
    }

    /// Splits the build side, `held` and then the rest of `build`, into the depth-0
    /// partitions, pushed on the stack in reverse so partition 0 is joined first.
    /// A null-key build row matches nothing: dropped, or for a right or full join
    /// kept apart in a file streamed out last.
    fn startGrace(self: *Join, pull: *std.heap.ArenaAllocator, held: []const Batch, build: Op) anyerror!void {
        const g = try self.state.create(Grace);
        g.* = .{ .files = std.heap.ArenaAllocator.init(pagecache.process) };
        errdefer g.files.deinit();
        const fa = g.files.allocator();
        g.build_mixed = try mixedKeys(fa, self.right_schema, self.right_keys, self.left_schema, self.left_keys);
        g.probe_mixed = try mixedKeys(fa, self.left_schema, self.left_keys, self.right_schema, self.right_keys);
        var sp = Split.init(self.space.?, self.right_schema, self.right_keys, g.build_mixed, 0, if (self.emitsBuild()) grace_parts else drop_row, "join-build");
        defer sp.deinit();
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        for (held) |b| {
            try sp.add(scratch.allocator(), b);
            _ = scratch.reset(.retain_capacity);
        }
        _ = pull.reset(.free_all);
        while (try build.next(scratch.allocator())) |b| {
            try sp.add(scratch.allocator(), b);
            _ = scratch.reset(.retain_capacity);
        }
        try g.pending.ensureUnusedCapacity(fa, grace_parts + 1);
        const runs = try sp.finish(fa);
        if (runs[grace_parts]) |r| g.pending.appendAssumeCapacity(.{ .build = r });
        g.first = g.pending.items.len;
        var i: usize = grace_parts;
        while (i > 0) {
            i -= 1;
            g.pending.appendAssumeCapacity(.{ .build = runs[i] });
        }
        self.grace = g;
        self.probe_pushed = true;
    }

    /// Grace mode: the probe side split into the depth-0 partitions first, then
    /// each partition joined in turn from its build file's index, right and full
    /// joins draining its unmatched build rows before the next one opens.
    fn nextGrace(self: *Join, arena: std.mem.Allocator) anyerror!?Batch {
        const g = self.grace.?;
        if (g.done) return null;
        errdefer g.deinit();
        if (!g.probed) try self.splitProbe(g);
        while (true) {
            if (g.index) |ix| {
                if (!self.probe_done) {
                    if (g.reader) |*r| if (try self.probeStep(arena, ix, spill.Joining{ .r = r })) |b| return b;
                    self.probe_done = true;
                }
                if (try self.drain(arena, ix)) |b| return b;
                g.closePart();
                self.matched = null;
                continue;
            }
            if (g.lone) |*r| {
                if (try (spill.Joining{ .r = r }).next(arena)) |b| {
                    if (b.len > 0) return try self.loneOut(arena, b);
                    continue;
                }
                g.closePart();
                continue;
            }
            if (!try self.nextPart(g)) break;
        }
        g.deinit();
        return null;
    }

    /// Splits the probe side into the depth-0 partitions, each paired with its
    /// build file. A null-key probe row goes to partition 0 if its join kind emits
    /// it, and is dropped otherwise.
    fn splitProbe(self: *Join, g: *Grace) anyerror!void {
        var sp = Split.init(self.space.?, self.left_schema, self.left_keys, g.probe_mixed, 0, if (self.emitsProbe()) 0 else drop_row, "join-probe");
        defer sp.deinit();
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        while (try self.nextProbe(scratch.allocator())) |b| {
            try sp.add(scratch.allocator(), b);
            _ = scratch.reset(.retain_capacity);
        }
        const runs = try sp.finish(g.files.allocator());
        for (runs[0..grace_parts], 0..) |r, i| g.pending.items[g.first + grace_parts - 1 - i].probe = r;
        g.probed = true;
    }

    /// Pops the next partition and readies it: indexed from its build file, its
    /// build rows streamed out as they are when it has no probe file and the join
    /// emits them, split one depth deeper when its build side passes `spill_at` and
    /// a split can spread it, or dropped when it cannot add a row. False once the
    /// stack is empty.
    fn nextPart(self: *Join, g: *Grace) anyerror!bool {
        g.cur = g.pending.pop() orelse return false;
        const build = g.cur.build orelse {
            if (g.cur.probe != null and self.emitsProbe()) try self.openPart(g, .fits) else g.closePart();
            return true;
        };
        if (g.cur.probe == null) {
            if (self.emitsBuild()) g.lone = try spill.Reader.open(build) else g.closePart();
            return true;
        }
        var fit: Fit = .fits;
        const rows: usize = @intCast(build.rows);
        const bytes: usize = @intCast(build.bytes);
        if (bytes + indexOverhead(rows, self.right_keys.len) > self.spill_at) {
            if (try self.oneKey(g, build)) {
                fit = .one_key;
            } else if (g.cur.depth + 1 >= self.max_spill_depth) {
                fit = .too_deep;
            } else {
                try self.resplit(g, g.cur.depth + 1);
                return true;
            }
        }
        try self.openPart(g, fit);
        return true;
    }

    /// Whether every row of the build file `run` has the same key hash, which no
    /// split at any depth can spread.
    fn oneKey(self: *Join, g: *Grace, run: spill.Run) anyerror!bool {
        var r = try spill.Reader.open(run);
        defer r.close();
        var scratch = std.heap.ArenaAllocator.init(pagecache.process);
        defer scratch.deinit();
        var first: ?u64 = null;
        while (try r.next(scratch.allocator())) |b| {
            const classes = try partClasses(scratch.allocator(), b, self.right_keys, g.build_mixed);
            for (0..b.len) |row| {
                if (anyNullKey(b.columns, self.right_keys, row)) return false;
                const h = hashRowKeys(b.columns, self.right_keys, classes, row);
                if (first) |f| {
                    if (f != h) return false;
                } else first = h;
            }
            _ = scratch.reset(.retain_capacity);
        }
        return true;
    }

    /// Splits the current partition at `depth`, deleting each of its files once
    /// split, and pushes the partitions that hold rows.
    fn resplit(self: *Join, g: *Grace, depth: u8) anyerror!void {
        g.deepest = @max(g.deepest, depth);
        const fa = g.files.allocator();
        try g.pending.ensureUnusedCapacity(fa, grace_parts);
        var bs = Split.init(self.space.?, self.right_schema, self.right_keys, g.build_mixed, depth, drop_row, "join-build");
        defer bs.deinit();
        try bs.addRun(g.cur.build.?);
        const bruns = try bs.finish(fa);
        errdefer for (bruns) |r| if (r) |run| spill.discard(run);
        spill.discard(g.cur.build.?);
        g.cur.build = null;
        var pruns: [grace_parts + 1]?spill.Run = @splat(null);
        if (g.cur.probe) |pr| {
            var ps = Split.init(self.space.?, self.left_schema, self.left_keys, g.probe_mixed, depth, 0, "join-probe");
            defer ps.deinit();
            try ps.addRun(pr);
            pruns = try ps.finish(fa);
            spill.discard(pr);
            g.cur.probe = null;
        }
        var i: usize = grace_parts;
        while (i > 0) {
            i -= 1;
            if (bruns[i] == null and pruns[i] == null) continue;
            g.pending.appendAssumeCapacity(.{ .build = bruns[i], .probe = pruns[i], .depth = depth });
        }
    }

    /// The current partition's index, read from its build file (deleted once read;
    /// none is an empty index), and its probe file opened.
    fn openPart(self: *Join, g: *Grace, fit: Fit) anyerror!void {
        g.part_mem = std.heap.ArenaAllocator.init(pagecache.process);
        const pa = g.part_mem.?.allocator();
        const ix = try self.indexPart(pa, g.cur.build, fit);
        if (g.cur.build) |run| spill.discard(run);
        g.cur.build = null;
        if (self.emitsBuild()) {
            const m = try pa.alloc(bool, ix.build_batch.len);
            @memset(m, false);
            self.matched = m;
        }
        self.drain_pos = 0;
        self.probe_done = false;
        if (g.cur.probe) |pr| g.reader = try spill.Reader.open(pr);
        g.index = ix;
    }

    /// `run`'s rows indexed in `pa`, under `partCap`; past it the error says why no
    /// split could help.
    fn indexPart(self: *Join, pa: std.mem.Allocator, run_opt: ?spill.Run, fit: Fit) anyerror!*JoinIndex {
        const run = run_opt orelse return JoinIndex.fromBatchesMeeting(pa, &.{}, self.right_schema, self.right_keys, try self.asks(), 0, std.math.maxInt(usize), self.threads);
        var r = try spill.Reader.open(run);
        defer r.close();
        var held = std.array_list.Managed(Batch).init(pa);
        var bytes: usize = 0;
        while (try (spill.Joining{ .r = &r }).next(pa)) |b| {
            try held.append(b);
            bytes += b.heapBytes();
        }
        const cap = self.partCap();
        return JoinIndex.fromBatchesMeeting(pa, held.items, self.right_schema, self.right_keys, try self.asks(), bytes, cap, self.threads) catch |e| {
            if (e != error.JoinBuildTooLarge) return e;
            const ec = self.err orelse return if (fit == .too_deep) error.SpillTooDeep else e;
            switch (fit) {
                .one_key => ec.set("join build side too large even spilled: a single join key holds {d} rows, more than --op-memory allows (the limit is {d} bytes) — raise --op-memory or the join's max_build with WITH (max_build = '8GB'), or filter that key out", .{ run.rows, cap }),
                .too_deep => ec.set("join build side still too large after {d} levels of spilling: a partition holds {d} rows over the {d}-byte limit — raise --op-memory or the join's max_build with WITH (max_build = '8GB'), or filter the CTE", .{ self.max_spill_depth, run.rows, cap }),
                .fits => ec.set("join build side too large even spilled: a partition holds {d} rows over the {d}-byte limit — raise it with WITH (max_build = '8GB') on the join, filter the CTE, or flip the join", .{ run.rows, cap }),
            }
            return if (fit == .too_deep) error.SpillTooDeep else e;
        };
    }

    /// Build rows no probe row can match, as a right or full join emits them: the
    /// left side null.
    fn loneOut(self: *Join, arena: std.mem.Allocator, b: Batch) anyerror!Batch {
        const nleft = self.left_schema.fields.len;
        const cols = try arena.alloc(column.Column, nleft + b.columns.len);
        for (self.left_schema.fields, 0..) |f, i| cols[i] = try nullColumn(arena, f.ty, b.len);
        const copy = try b.deepCopy(arena);
        @memcpy(cols[nleft..], copy.columns);
        return .{ .schema = self.out_schema, .columns = cols, .len = b.len };
    }

    /// The probe batch being joined and where the join stands in it, kept across
    /// calls so a key that multiplies rows comes out `out_chunk` rows at a time: the
    /// row, whether its chain was looked up, the next build row of that chain and,
    /// with a residual, the rows' matches, the semi/anti window and the pair buffer
    /// (in `pair_mem`). The batch and these live in `probe_mem` until it is done.
    const Pending = struct {
        lb: Batch,
        probe: Probe,
        nulls: []bool,
        empty: bool,
        r: usize = 0,
        started: bool = false,
        cur: ?usize = null,
        hit: bool = false,
        hits: []bool = &.{},
        win: Window = .{},
        in_buf: usize = 0,
        fin: usize = 0,
        cl: std.ArrayListUnmanaged(usize) = .empty,
        cr: std.ArrayListUnmanaged(usize) = .empty,
    };

    const out_chunk = 1 << 16;
    const pair_chunk = 1 << 16;

    /// The next output of the probe side: up to `out_chunk` rows of the pending
    /// batch, a new probe batch read (into `probe_mem`) when none is pending. Null at
    /// the end of the probe side. Index lists live in `batch_mem`, reset per call, and
    /// only the gathered output in `out`. Under NOT IN a null on either side against a
    /// non-empty build is unknown and drops the row.
    fn probeStep(self: *Join, out: std.mem.Allocator, ix: *JoinIndex, read: anytype) anyerror!?Batch {
        while (true) {
            if (self.pending == null) {
                const pa = fresh(self.state, &self.probe_mem);
                const lb = (try read.next(pa)) orelse return null;
                if (lb.len == 0) continue;
                self.pending = try self.startPending(pa, ix, lb);
            }
            const b = if (self.residual != null)
                try self.stepResidual(out, ix)
            else if (self.uniqueStep(ix))
                try self.stepUnique(out, ix)
            else
                try self.stepPlain(out, ix);
            if (b.len > 0) return b;
        }
    }

    fn startPending(self: *Join, pa: std.mem.Allocator, ix: *JoinIndex, lb: Batch) !Pending {
        const empty = ix.keys.len == 0 or ix.build_batch.len == 0;
        if (!self.probe_keyed) {
            self.probe_enc = try ix.probeEncoder(self.state, self.left_keys);
            self.probe_keyed = true;
        }
        const nulls = try pa.alloc(bool, if (self.null_aware) lb.len else 0);
        for (nulls, 0..) |*nl, i| nl.* = empty or anyNullKey(lb.columns, self.left_keys, i);
        const pr = try ix.probe(pa, lb, self.left_keys, self.probe_enc);
        var p = Pending{ .lb = lb, .probe = pr, .nulls = nulls, .empty = empty };
        if (self.residual != null) {
            p.hits = try pa.alloc(bool, lb.len);
            @memset(p.hits, false);
        }
        return p;
    }

    /// Row `r`'s chain looked up.
    fn startRow(_: *Join, ix: *JoinIndex, p: *Pending) void {
        const r = p.r;
        ix.ahead(p.probe, r);
        p.cur = ix.first(p.probe, r);
        p.hit = p.cur != null;
        p.started = true;
        p.win.reset();
        p.in_buf = 0;
    }

    fn nextRow(self: *Join, p: *Pending) void {
        _ = self;
        p.r += 1;
        p.started = false;
    }

    /// Whether the batch can take `stepUnique`: a kind that marks no build row and
    /// keeps each probe row at most once, for its build keys are unique or, a semi or
    /// anti join, it looks no further than whether there is one.
    fn uniqueStep(self: *const Join, ix: *const JoinIndex) bool {
        if (self.matched != null or self.shared_matched != null) return false;
        return switch (self.kind) {
            .inner, .left => ix.unique,
            .semi => true,
            .anti => !self.null_aware,
            else => false,
        };
    }

    /// The pending batch whole, against unique build keys: one lookup per row in a
    /// plain loop, each row matching at most once, so the output is never larger than
    /// the batch and needs no `out_chunk` split. When every row matched, the probe
    /// columns are copied rather than gathered.
    fn stepUnique(self: *Join, out: std.mem.Allocator, ix: *JoinIndex) anyerror!Batch {
        const p = &self.pending.?;
        const lb = p.lb;
        const arena = fresh(self.state, &self.batch_mem);
        const left = self.kind == .left;
        const lidx = try arena.alloc(usize, lb.len - p.r);
        const one_side = self.kind == .semi or self.kind == .anti;
        const ridx = try arena.alloc(usize, if (one_side) 0 else lb.len - p.r);
        const rnull = try arena.alloc(bool, if (left) lb.len - p.r else 0);
        const from = p.r;
        var n: usize = 0;
        var r = p.r;
        const all: ?[]const u32 = if (ix.links.len > 0)
            ix.agreeingAll(p.probe, try arena.alloc(usize, lb.len), try arena.alloc(usize, lb.len), try arena.alloc(u32, lb.len))
        else if (ix.oneWord(p.probe))
            ix.firstOfAll(p.probe, try arena.alloc(u32, lb.len), try arena.alloc(u32, lb.len), try arena.alloc(u32, lb.len))
        else
            null;
        if (all) |rows| {
            for (rows[from..], from..) |row, i| {
                const held = row != 0;
                lidx[n] = i;
                if (!one_side) ridx[n] = row -| 1;
                if (left) rnull[n] = !held;
                n += if (left) 1 else @intFromBool(held != (self.kind == .anti));
            }
            r = lb.len;
        } else if (ix.dense) |*d| {
            n = switch (self.kind) {
                inline .inner, .left, .semi, .anti => |k| lookUp(k, d, p.probe.places[from..], from, lidx, ridx, rnull),
                else => unreachable,
            };
            r = lb.len;
        }
        while (r < lb.len) : (r += 1) {
            ix.ahead(p.probe, r);
            const hit = ix.first(p.probe, r);
            switch (self.kind) {
                .semi, .anti => if ((hit != null) == (self.kind == .semi)) {
                    lidx[n] = r;
                    n += 1;
                },
                .left => {
                    lidx[n] = r;
                    ridx[n] = hit orelse 0;
                    rnull[n] = hit == null;
                    n += 1;
                },
                else => if (hit) |br| {
                    lidx[n] = r;
                    ridx[n] = br;
                    n += 1;
                },
            }
        }
        self.pending = null;
        const same = from == 0 and n == lb.len;
        return self.gatherOut(out, ix, lb, lidx[0..n], if (one_side) &.{} else ridx[0..n], if (left) rnull[0..n] else &.{}, n, same);
    }

    /// How far ahead a bitmap too large for the caches is read.
    const far_ahead = 24;

    /// `stepUnique`'s rows by the bitmap `d`, from row `from` on, whose keys lie at
    /// `places`: a row is written where the next one kept goes and counted only if it is
    /// kept, so whether it is takes no branch. How many are.
    fn lookUp(comptime kind: ast.JoinKind, d: *const DenseKeys, places: []const u32, from: usize, lidx: []usize, ridx: []usize, rnull: []bool) usize {
        const far = d.far();
        var n: usize = 0;
        for (places, 0..) |p, i| {
            if (far and i + far_ahead < places.len) d.prefetch(places[i + far_ahead]);
            const held = d.holds(p);
            lidx[n] = from + i;
            switch (kind) {
                .inner => {
                    ridx[n] = d.before(p);
                    n += @intFromBool(held);
                },
                .left => {
                    ridx[n] = if (held) d.before(p) else 0;
                    rnull[n] = !held;
                    n += 1;
                },
                .semi => n += @intFromBool(held),
                .anti => n += @intFromBool(!held),
                else => comptime unreachable,
            }
        }
        if (d.rows.len > 0 and (kind == .inner or kind == .left)) for (ridx[0..n]) |*x| {
            x.* = d.rows[x.*];
        };
        return n;
    }

    fn stepPlain(self: *Join, out: std.mem.Allocator, ix: *JoinIndex) anyerror!Batch {
        const p = &self.pending.?;
        var o = Outs.init(fresh(self.state, &self.batch_mem), self.kind);
        const lb = p.lb;
        while (p.r < lb.len) {
            if (!p.started) self.startRow(ix, p);
            const r = p.r;
            if (p.hit and o.emit_pairs) {
                while (p.cur) |br| {
                    if (o.lidx.items.len >= out_chunk) return self.gatherOuts(out, ix, lb, o);
                    try o.pair(r, br, self.matched, self.shared_matched);
                    p.cur = ix.chainNext(br);
                }
            } else if (!(self.kind == .anti and self.null_aware and !p.empty and (ix.has_null_key or p.nulls[r]))) try o.finish(r, p.hit);
            self.nextRow(p);
        }
        self.pending = null;
        return self.gatherOuts(out, ix, lb, o);
    }

    /// The plain step with a residual condition: key matches become candidate pairs,
    /// evaluated in buffers of up to `pair_chunk`, so a key with many build rows never
    /// holds every pair at once. Rows are finished in order as their last pairs are
    /// evaluated: a row whose candidates all fail is unmatched. A semi or anti join
    /// needs only a row's first match, so a row's chain is cut at a window that starts
    /// at a `Window`, and walked no further once it matched.
    fn stepResidual(self: *Join, out: std.mem.Allocator, ix: *JoinIndex) anyerror!Batch {
        const p = &self.pending.?;
        var o = Outs.init(fresh(self.state, &self.batch_mem), self.kind);
        const short = self.kind == .semi or self.kind == .anti;
        const lb = p.lb;
        if (p.cl.capacity == 0) try self.beginPairs(p);
        while (p.r < lb.len) {
            if (!p.started) self.startRow(ix, p);
            const r = p.r;
            while (p.cur) |br| {
                if (p.cl.items.len >= pair_chunk or (short and p.in_buf >= p.win.size)) {
                    if (short and p.in_buf >= p.win.size) p.win.widen();
                    try self.flushPairs(ix, p, &o);
                    p.in_buf = 0;
                    if (short and p.hits[r]) {
                        p.cur = null;
                        break;
                    }
                    if (o.lidx.items.len >= out_chunk) return self.gatherOuts(out, ix, lb, o);
                }
                p.cl.appendAssumeCapacity(r);
                p.cr.appendAssumeCapacity(br);
                p.in_buf += 1;
                p.cur = ix.chainNext(br);
            }
            self.nextRow(p);
        }
        try self.flushPairs(ix, p, &o);
        while (p.fin < lb.len) : (p.fin += 1) try o.finish(p.fin, p.hits[p.fin]);
        self.pending = null;
        return self.gatherOuts(out, ix, lb, o);
    }

    /// An empty buffer of `pair_chunk` pairs in a reset `pair_mem`.
    fn beginPairs(self: *Join, p: *Pending) !void {
        const pa = fresh(self.state, &self.pair_mem);
        p.cl = .empty;
        p.cr = .empty;
        try p.cl.ensureTotalCapacity(pa, pair_chunk);
        try p.cr.ensureTotalCapacity(pa, pair_chunk);
    }

    /// The buffered pairs evaluated, their matches recorded, and every row before
    /// the buffer's last finished; the buffer then starts over.
    fn flushPairs(self: *Join, ix: *JoinIndex, p: *Pending, o: *Outs) !void {
        const n = p.cl.items.len;
        if (n > 0) {
            const mask = try evalPairs(self.pair_mem.?.allocator(), self.residual.?, self.pair_schema.?, p.lb, ix.build_batch, p.cl.items, p.cr.items, self.err);
            for (p.cl.items, p.cr.items, 0..) |r, br, i| {
                while (p.fin < r) : (p.fin += 1) try o.finish(p.fin, p.hits[p.fin]);
                if (!(mask.validity.get(i) and mask.data.b[i])) continue;
                p.hits[r] = true;
                try o.pair(r, br, self.matched, self.shared_matched);
            }
        }
        try self.beginPairs(p);
    }

    /// right/full: after the probe ends, every unmatched build row with the left
    /// columns null, in chunks.
    fn drain(self: *Join, arena: std.mem.Allocator, ix: *JoinIndex) anyerror!?Batch {
        if (self.kind != .right and self.kind != .full) return null;
        return drainUnmatched(arena, self.out_schema, self.left_schema, self.kind, ix.build_batch, self.matched orelse return null, &self.drain_pos);
    }

    fn gatherOut(self: *Join, arena: std.mem.Allocator, ix: *JoinIndex, lb: ?Batch, lidx: []const usize, ridx: []const usize, rnull: []const bool, n: usize, same_rows: bool) anyerror!Batch {
        if (self.leave) |lv| if (lb) |b| return self.pickOut(arena, ix, b, lidx, ridx, rnull, n, same_rows, lv);
        return gatherRows(arena, self.out_schema, self.left_schema, self.kind, ix.build_batch, lb, lidx, ridx, rnull, n, same_rows);
    }

    /// `gatherRows` on a lane: a column only the operators further up read is handed on
    /// ungathered, and the probe's own columns uncopied when every row of it is left.
    fn pickOut(self: *Join, arena: std.mem.Allocator, ix: *JoinIndex, lb: Batch, lidx: []const usize, ridx: []const usize, rnull: []const bool, n: usize, same_rows: bool, leave: []const bool) anyerror!Batch {
        const right = if (self.kind == .semi or self.kind == .anti) &.{} else ix.build_batch.columns;
        const cols = try arena.alloc(column.Column, lb.columns.len + right.len);
        const out = Batch{ .schema = self.out_schema, .columns = cols, .len = n };
        if (n == 0) {
            for (cols, 0..) |*o, i| o.* = try column.Column.none(arena, if (i < lb.columns.len) lb.columns[i].ty else right[i - lb.columns.len].ty);
            return out;
        }
        var p = Picker{ .arena = arena, .rows = if (same_rows) null else lidx, .len = n };
        for (lb.columns, cols[0..lb.columns.len], leave[0..lb.columns.len]) |c, *o, l| o.* = try p.take(c, l);
        for (cols[0..lb.columns.len], self.codes[0..lb.columns.len]) |*o, k| if (!k) {
            o.* = try column.spell(arena, o.*);
        };
        var rows = ridx;
        if (rnull.len > 0) {
            const r = try arena.alloc(usize, n);
            for (r, ridx, rnull) |*o, x, none| o.* = if (none) picker.no_row else x;
            rows = r;
        }
        var q = Picker{ .arena = arena, .rows = rows, .len = n, .outer = rnull.len > 0 };
        for (right, cols[lb.columns.len..], leave[lb.columns.len..], self.codes[lb.columns.len..], 0..) |c, *o, l, k, i| {
            o.* = try q.take(if (k and !l) (try ix.inCodes(i, n)) orelse c else c, l);
        }
        return out;
    }

    fn gatherOuts(self: *Join, arena: std.mem.Allocator, ix: *JoinIndex, lb: Batch, o: Outs) anyerror!Batch {
        return self.gatherOut(arena, ix, lb, o.lidx.items, o.ridx.items, o.rnull.items, o.lidx.items.len, false);
    }
};

/// How many of a row's pairs a semi or anti join tries before evaluating them: it
/// starts at `first` for each row and doubles each time the row's pairs are cut
/// there with no match, so a row that matches early walks few pairs and one that
/// never matches costs a logarithmic number of evaluations. Hashed and nested-loop
/// joins both cut by it.
pub const Window = struct {
    size: usize = first,

    const first = 1024;

    pub fn reset(self: *Window) void {
        self.size = first;
    }

    pub fn widen(self: *Window) void {
        self.size *= 2;
    }
};

/// The rows a join step outputs, as probe row, build row and, for an outer join,
/// whether the build side is null: the rules every join kind keeps, hashed or
/// nested loop.
pub const Outs = struct {
    lidx: std.array_list.Managed(usize),
    ridx: std.array_list.Managed(usize),
    rnull: std.array_list.Managed(bool),
    kind: ast.JoinKind,
    emit_pairs: bool,
    fill_right: bool,

    pub fn init(a: std.mem.Allocator, kind: ast.JoinKind) Outs {
        return .{
            .lidx = .init(a),
            .ridx = .init(a),
            .rnull = .init(a),
            .kind = kind,
            .emit_pairs = kind != .semi and kind != .anti,
            .fill_right = kind == .left or kind == .full,
        };
    }

    /// Probe row `r` matched build row `br`: the pair out, unless the join keeps
    /// probe rows only, and `br` marked matched.
    pub inline fn pair(o: *Outs, r: usize, br: usize, matched: ?[]bool, shared: ?[]platform.Atomic(u64)) !void {
        if (!o.emit_pairs) return;
        try o.lidx.append(r);
        try o.ridx.append(br);
        if (o.fill_right) try o.rnull.append(false);
        if (matched) |m| m[br] = true;
        if (shared) |sm| markShared(sm, br);
    }

    /// Probe row `r` with every candidate tried: a semi join's row that matched, an
    /// anti join's row that did not, a left or full join's that did not, its build
    /// side null.
    pub fn finish(o: *Outs, r: usize, hit: bool) !void {
        switch (o.kind) {
            .semi => if (hit) try o.lidx.append(r),
            .anti => if (!hit) try o.lidx.append(r),
            .left, .full => if (!hit) {
                try o.lidx.append(r);
                try o.ridx.append(0);
                try o.rnull.append(true);
            },
            else => {},
        }
    }
};

/// The ON condition `cond` over the pairs of probe row `cl[i]` of `lb` and build row
/// `cr[i]` of `build`, as rows of `pair_schema`: a pair holds where it is true.
pub fn evalPairs(arena: std.mem.Allocator, cond: *const ast.Expr, pair_schema: *const types.Schema, lb: Batch, build: Batch, cl: []const usize, cr: []const usize, err: ?*ErrCtx) !column.Column {
    const nl = lb.columns.len;
    const cols = try arena.alloc(column.Column, nl + build.columns.len);
    for (lb.columns, 0..) |c, i| cols[i] = try takeCol(arena, c, cl, &.{});
    for (build.columns, 0..) |c, k| cols[nl + k] = try takeCol(arena, c, cr, &.{});
    const pairs = Batch{ .schema = pair_schema, .columns = cols, .len = cl.len };
    return eval.evalColumn(arena, cond, pairs, types.Type.init(.bool)) catch |e| {
        if (err) |ec| ec.set("{s}: in the join's ON condition", .{failLabel(e)});
        return e;
    };
}

/// The next up to `drain_chunk` build rows `matched` does not mark, from `pos.*` on,
/// the left columns null, as a right or full join ends; null once none is left.
pub fn drainUnmatched(arena: std.mem.Allocator, out_schema: *const types.Schema, left_schema: *const types.Schema, kind: ast.JoinKind, build: Batch, matched: []const bool, pos: *usize) anyerror!?Batch {
    var ridx = std.array_list.Managed(usize).init(arena);
    while (pos.* < build.len and ridx.items.len < Join.drain_chunk) : (pos.* += 1) {
        if (!matched[pos.*]) try ridx.append(pos.*);
    }
    if (ridx.items.len == 0) return null;
    return try gatherRows(arena, out_schema, left_schema, kind, build, null, &.{}, ridx.items, &.{}, ridx.items.len, false);
}

/// `n` output rows with one gather per column. `lb == null` marks the outer drain,
/// where the whole left side is null; `same_rows` that `lidx` is every probe row once,
/// in order, whose columns are then copied rather than gathered.
pub fn gatherRows(
    arena: std.mem.Allocator,
    out_schema: *const types.Schema,
    left_schema: *const types.Schema,
    kind: ast.JoinKind,
    build: Batch,
    lb: ?Batch,
    lidx: []const usize,
    ridx: []const usize,
    rnull: []const bool,
    n: usize,
    same_rows: bool,
) anyerror!Batch {
    const emit_right = kind != .semi and kind != .anti;
    const nleft = if (lb) |b| b.columns.len else left_schema.fields.len;
    const cols = try arena.alloc(column.Column, nleft + if (emit_right) build.columns.len else 0);
    for (cols[0..nleft], 0..) |*c, i| c.* = if (lb) |b|
        (if (same_rows) try column.copy(arena, b.columns[i]) else try takeCol(arena, b.columns[i], lidx, &.{}))
    else
        try nullColumn(arena, left_schema.fields[i].ty, n);
    if (emit_right) for (build.columns, cols[nleft..]) |c, *o| {
        o.* = try takeCol(arena, c, ridx, rnull);
    };
    return .{ .schema = out_schema, .columns = cols, .len = n };
}

/// `slot`'s arena, made over `state` on first use and reset for this use.
pub fn fresh(state: std.mem.Allocator, slot: *?std.heap.ArenaAllocator) std.mem.Allocator {
    if (slot.* == null) slot.* = std.heap.ArenaAllocator.init(state);
    _ = slot.*.?.reset(.retain_capacity);
    return slot.*.?.allocator();
}

/// Gather rows `idx` of `c`, then null out the `null_mask` positions (the outer-join
/// fill). Only a source with no rows is built as an all-null column instead.
pub fn takeCol(arena: std.mem.Allocator, c: column.Column, idx: []const usize, null_mask: []const bool) !column.Column {
    if (c.len == 0) return nullColumn(arena, c.ty, idx.len);
    var out = try column.permute(arena, c, idx);
    if (null_mask.len == idx.len) {
        out.ty = out.ty.asNullable();
        for (null_mask, 0..) |is_null, i| {
            if (is_null) out.validity.setValid(i, false);
        }
    }
    return out;
}

pub fn nullColumn(arena: std.mem.Allocator, ty: types.Type, n: usize) !column.Column {
    var b = try column.Builder.initCapacity(arena, ty.asNullable(), n);
    try b.appendRepeated(.null, n);
    return b.finish();
}

/// Sets build row `row`'s bit in `shared_matched`, the match bitset of a right or
/// full join whose index several lanes probe: such a join drains nothing itself,
/// its unmatched rows are drained once by whoever ran the lanes. The load first
/// keeps a hot build row's word a shared read once its bit is set.
fn markShared(words: []platform.Atomic(u64), row: usize) void {
    const w = &words[row >> 6];
    const bit = @as(u64, 1) << @intCast(row & 63);
    if (w.load(.monotonic) & bit == 0) _ = w.fetchOr(bit, .monotonic);
}

test "join: inner/left/semi/anti; null keys never match, duplicate build keys fan out" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const Case = struct { kind: ast.JoinKind, keys: []const ?i64, rvs: []const ?[]const u8 };
    const cases = [_]Case{
        .{ .kind = .inner, .keys = &.{ 1, 1 }, .rvs = &.{ "x", "y" } },
        .{ .kind = .left, .keys = &.{ 1, 1, 2, null, 3 }, .rvs = &.{ "x", "y", null, null, null } },
        .{ .kind = .semi, .keys = &.{1}, .rvs = &.{} },
        .{ .kind = .anti, .keys = &.{ 2, null, 3 }, .rvs = &.{} },
    };
    for (cases) |case| {
        const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, null, 3 }, &.{ "a", "b", "n", "c" })};
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 1, 1, 4, null }, &.{ "x", "y", "z", "m" })};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        const emit_right = case.kind == .inner or case.kind == .left;
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = if (emit_right) &join_both_schema else &join_left_schema,
            .kind = case.kind,
            .state = a,
        };
        const got = try JoinRows.collect(a, .{ .join = &jn }, if (emit_right) @as(?usize, 3) else null);
        try got.expect(case.keys, case.rvs);
    }
}

test "join: unique build keys take one lookup per row and give the chained path's rows, past one output chunk" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const n_probe = Join.out_chunk + 4464;
    const pk = try a.alloc(?i64, n_probe);
    const ps = try a.alloc(?[]const u8, n_probe);
    var prng = std.Random.DefaultPrng.init(0x5eed);
    for (pk, ps, 0..) |*k, *v, i| {
        k.* = if (i % 97 == 0) null else prng.random().intRangeLessThan(i64, 0, 2100);
        v.* = if (i % 89 == 0) null else try std.fmt.allocPrint(a, "s{d}", .{@mod(k.* orelse 0, 3)});
    }
    var uk = std.array_list.Managed(?i64).init(a);
    var us = std.array_list.Managed(?[]const u8).init(a);
    var k: i64 = 0;
    while (k < 2000) : (k += 2) {
        try uk.append(k);
        try us.append(try std.fmt.allocPrint(a, "s{d}", .{@mod(k, 3)}));
    }
    var dk = try uk.clone();
    var ds = try us.clone();
    for (0..2) |_| {
        try dk.append(100_001);
        try ds.append("s0");
    }
    const lb = [_]Batch{try kvBatch(a, &join_left_schema, pk, ps)};
    const unique = [_]Batch{try kvBatch(a, &join_right_schema, uk.items, us.items)};
    const chained = [_]Batch{try kvBatch(a, &join_right_schema, dk.items, ds.items)};
    for ([_][]const usize{ &.{0}, &.{ 0, 1 } }) |keys| for ([_]ast.JoinKind{ .inner, .left, .semi }) |kind| {
        var rows: [2]JoinRows = undefined;
        for ([_][]const Batch{ &unique, &chained }, &rows, [_]bool{ true, false }) |rb, *out, want_unique| {
            var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
            var rts = TestSource{ .schema_ = join_right_schema, .batches = rb };
            var lscan = Scan{ .src = lts.src() };
            var rscan = Scan{ .src = rts.src() };
            const emit_right = kind != .semi;
            var jn = Join{
                .probe = .{ .scan = &lscan },
                .build = .{ .scan = &rscan },
                .left_keys = keys,
                .right_keys = keys,
                .left_schema = &join_left_schema,
                .right_schema = &join_right_schema,
                .out_schema = if (emit_right) &join_both_schema else &join_left_schema,
                .kind = kind,
                .state = a,
            };
            out.* = try JoinRows.collect(a, .{ .join = &jn }, if (emit_right) @as(?usize, 3) else null);
            try testing.expectEqual(want_unique, jn.index.?.unique);
        }
        try testing.expectEqualSlices(?i64, rows[1].keys.items, rows[0].keys.items);
        try testing.expectEqual(rows[1].rvs.items.len, rows[0].rvs.items.len);
        for (rows[1].rvs.items, rows[0].rvs.items) |x, y| {
            if (x == null or y == null) try testing.expectEqual(x == null, y == null) else try testing.expectEqualStrings(x.?, y.?);
        }
        if (kind == .left) try testing.expectEqual(@as(usize, n_probe), rows[0].keys.items.len);
    };
}

test "join: key pushdown sends one side's keys first and replays a read-ahead probe unchanged" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Rec = struct {
        got: ?[]const keyset.KeyValues = null,
        calls: usize = 0,
        fn apply(ctx: *anyopaque, keys: []const keyset.KeyValues) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.got = keys;
            self.calls += 1;
        }
    };
    for ([_]struct { rows: usize, sent: bool }{ .{ .rows = 100, .sent = true }, .{ .rows = 1, .sent = false } }) |case| {
        const lb = [_]Batch{
            try kvBatch(a, &join_left_schema, &.{ 1, 2 }, &.{ "a", "b" }),
            try kvBatch(a, &join_left_schema, &.{ null, 3, 1 }, &.{ "n", "c", "d" }),
        };
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 1, 4, null }, &.{ "x", "z", "m" })};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var to_build = Rec{};
        var to_probe = Rec{};
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = &join_both_schema,
            .kind = .left,
            .state = a,
            .push_build = .{ .ctx = &to_build, .apply = Rec.apply },
            .push_probe = .{ .ctx = &to_probe, .apply = Rec.apply },
            .prefetch_rows = case.rows,
        };
        const got = try JoinRows.collect(a, .{ .join = &jn }, 3);
        try got.expect(&.{ 1, 2, null, 3, 1 }, &.{ "x", null, null, null, "x" });
        try testing.expectEqual(@as(usize, if (case.sent) 1 else 0), to_build.calls);
        if (case.sent) try testing.expectEqual(@as(usize, 3), to_build.got.?[0].values.len);
        try testing.expectEqual(@as(usize, 1), to_probe.calls);
        try testing.expectEqual(@as(usize, 2), to_probe.got.?[0].values.len);
    }
}

test "join: a residual over long key chains, past one pair buffer and the semi/anti window, keeps every kind's rows in order" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const rv = try ast.mk(a, .{ .field = .{ .parts = &.{"rv"} } });
    const x = try ast.mk(a, .{ .str_lit = "x" });
    const residual = try ast.mk(a, .{ .binary = .{ .op = .ne, .l = rv, .r = x } });

    var rk = std.array_list.Managed(?i64).init(a);
    var rvs = std.array_list.Managed(?[]const u8).init(a);
    for (0..70_000) |i| {
        try rk.append(1);
        try rvs.append(if (i % 9000 == 8999) "y" else "x");
    }
    for (0..3000) |i| {
        try rk.append(2);
        try rvs.append(if (i == 2999) "y" else "x");
    }
    for (0..10) |_| {
        try rk.append(4);
        try rvs.append("x");
    }
    try rk.append(null);
    try rvs.append("y");
    var prng = std.Random.DefaultPrng.init(0x7e5);
    const rnd = prng.random();
    var lk = std.array_list.Managed(?i64).init(a);
    var lv = std.array_list.Managed(?[]const u8).init(a);
    const pool = [_]?i64{ 1, 2, 3, 4, null };
    for (0..60) |i| {
        try lk.append(pool[rnd.uintLessThan(usize, pool.len)]);
        try lv.append(try std.fmt.allocPrint(a, "p{d}", .{i}));
    }
    var hits = [_]usize{0} ** 5;
    for (rk.items, rvs.items) |k, v| {
        if (k == null or std.mem.eql(u8, v.?, "x")) continue;
        hits[@intCast(k.?)] += 1;
    }
    for ([_]ast.JoinKind{ .inner, .left, .semi, .anti }) |kind| {
        var want = std.array_list.Managed(?[]const u8).init(a);
        for (lk.items, lv.items) |k, v| {
            const m: usize = if (k) |kk| hits[@intCast(kk)] else 0;
            const n: usize = switch (kind) {
                .inner => m,
                .left => @max(m, 1),
                .semi => @intFromBool(m > 0),
                else => @intFromBool(m == 0),
            };
            for (0..n) |_| try want.append(v);
        }
        const lb = [_]Batch{ try kvBatch(a, &join_left_schema, lk.items[0..25], lv.items[0..25]), try kvBatch(a, &join_left_schema, lk.items[25..], lv.items[25..]) };
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, rk.items, rvs.items)};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        const emit_right = kind != .semi and kind != .anti;
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = if (emit_right) &join_both_schema else &join_left_schema,
            .kind = kind,
            .state = a,
            .residual = residual,
            .pair_schema = &join_both_schema,
        };
        const got = try JoinRows.collect(a, .{ .join = &jn }, 1);
        try testing.expectEqual(want.items.len, got.rvs.items.len);
        for (want.items, got.rvs.items) |w, g| try testing.expectEqualStrings(w.?, g.?);
    }
}

test "join: a key that multiplies rows comes out in bounded batches, in order, with or without a residual" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const rv = try ast.mk(a, .{ .field = .{ .parts = &.{"rv"} } });
    const x = try ast.mk(a, .{ .str_lit = "x" });
    const residual = try ast.mk(a, .{ .binary = .{ .op = .ne, .l = rv, .r = x } });
    var rk = std.array_list.Managed(?i64).init(a);
    var rvs = std.array_list.Managed(?[]const u8).init(a);
    for (0..70_000) |_| {
        try rk.append(1);
        try rvs.append("y");
    }
    for (0..10) |_| {
        try rk.append(2);
        try rvs.append("y");
    }
    const lk = [_]?i64{ 1, 2, 3, 1 };
    const lv = [_]?[]const u8{ "p0", "p1", "p2", "p3" };
    for ([_]ast.JoinKind{ .inner, .left, .right, .full }) |kind| for ([_]?*const ast.Expr{ null, residual }) |res| {
        const lb = [_]Batch{try kvBatch(a, &join_left_schema, &lk, &lv)};
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, rk.items, rvs.items)};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = &join_both_schema,
            .kind = kind,
            .state = a,
            .residual = res,
            .pair_schema = if (res != null) &join_both_schema else null,
        };
        var got = std.array_list.Managed([]const u8).init(a);
        var batches: usize = 0;
        while (try jn.next(a)) |b| {
            try testing.expect(b.len <= 2 * Join.out_chunk);
            batches += 1;
            for (0..b.len) |r| {
                const v = b.columns[1].getValue(r);
                if (!v.isNull()) try got.append(v.string);
            }
        }
        try testing.expect(batches >= 3);
        var want = std.array_list.Managed([]const u8).init(a);
        for (0..70_000) |_| try want.append("p0");
        for (0..10) |_| try want.append("p1");
        if (kind == .left or kind == .full) try want.append("p2");
        for (0..70_000) |_| try want.append("p3");
        try testing.expectEqual(want.items.len, got.items.len);
        for (want.items, got.items) |w, g| try testing.expectEqualStrings(w, g);
    };
}

test "join: a residual ON condition decides which key matches count, per join kind" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const rv = try ast.mk(a, .{ .field = .{ .parts = &.{"rv"} } });
    const x = try ast.mk(a, .{ .str_lit = "x" });
    const residual = try ast.mk(a, .{ .binary = .{ .op = .ne, .l = rv, .r = x } });

    const Case = struct { kind: ast.JoinKind, keys: []const ?i64, rvs: []const ?[]const u8 };
    const cases = [_]Case{
        .{ .kind = .inner, .keys = &.{1}, .rvs = &.{"y"} },
        .{ .kind = .left, .keys = &.{ 1, 2, null, 3 }, .rvs = &.{ "y", null, null, null } },
        .{ .kind = .semi, .keys = &.{1}, .rvs = &.{} },
        .{ .kind = .anti, .keys = &.{ 2, null, 3 }, .rvs = &.{} },
        .{ .kind = .right, .keys = &.{ 1, null, null, null }, .rvs = &.{ "y", "x", "z", "m" } },
        .{ .kind = .full, .keys = &.{ 1, 2, null, 3, null, null, null }, .rvs = &.{ "y", null, null, null, "x", "z", "m" } },
    };
    for (cases) |case| {
        const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, null, 3 }, &.{ "a", "b", "n", "c" })};
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 1, 1, 4, null }, &.{ "x", "y", "z", "m" })};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        const emit_right = case.kind != .semi and case.kind != .anti;
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = if (emit_right) &join_both_schema else &join_left_schema,
            .kind = case.kind,
            .state = a,
            .residual = residual,
            .pair_schema = &join_both_schema,
        };
        const got = try JoinRows.collect(a, .{ .join = &jn }, if (emit_right) @as(?usize, 3) else null);
        try got.expect(case.keys, case.rvs);
    }
}

test "join: a null-aware anti join is NOT IN — a NULL on either side is unknown" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const Case = struct { build: []const ?i64, keys: []const ?i64 };
    const cases = [_]Case{
        .{ .build = &.{ 1, 4, null }, .keys = &.{} },
        .{ .build = &.{ 1, 4 }, .keys = &.{ 2, 3 } },
        .{ .build = &.{}, .keys = &.{ 1, 2, null, 3 } },
    };
    for (cases) |case| {
        const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, null, 3 }, &.{ "a", "b", "n", "c" })};
        const rvs = try a.alloc(?[]const u8, case.build.len);
        @memset(rvs, "r");
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, case.build, rvs)};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = &join_left_schema,
            .kind = .anti,
            .null_aware = true,
            .state = a,
        };
        const got = try JoinRows.collect(a, .{ .join = &jn }, null);
        try got.expect(case.keys, &.{});
    }
}

test "join: right and full drain unmatched build rows with a null left side" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    for ([_]ast.JoinKind{ .right, .full }) |kind| {
        const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, null }, &.{ "a", "b", "n" })};
        const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 1, 4, null }, &.{ "x", "z", "m" })};
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = &join_both_schema,
            .kind = kind,
            .state = a,
        };
        const got = try JoinRows.collect(a, .{ .join = &jn }, 3);
        if (kind == .right) {
            try got.expect(&.{ 1, null, null }, &.{ "x", "z", "m" });
        } else {
            try got.expect(&.{ 1, 2, null, null, null }, &.{ "x", null, null, "z", "m" });
        }
    }
}

test "join: multi-key ON (int + string) pairs only fully equal keys" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 1, 2, 3 }, &.{ "a", "b", "a", null })};
    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 1, 2, 1 }, &.{ "a", "z", "a" })};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{ 0, 1 },
        .right_keys = &.{ 0, 1 },
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .inner,
        .state = a,
    };
    const got = try JoinRows.collect(a, .{ .join = &jn }, 3);
    try got.expect(&.{ 1, 1 }, &.{ "a", "a" });
}

test "join: cross pairs every probe row with every build row" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2 }, &.{ "a", "b" })};
    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 7, 8, 9 }, &.{ "x", "y", "z" })};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{},
        .right_keys = &.{},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .cross,
        .state = a,
    };
    const got = try JoinRows.collect(a, .{ .join = &jn }, 3);
    try got.expect(&.{ 1, 1, 1, 2, 2, 2 }, &.{ "x", "y", "z", "x", "y", "z" });
}

test "join: a cross join stops at its next chunk once aborted, its probe batch not yet paired out" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, 3 }, &.{ "a", "b", "c" })};
    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 7, 8, 9 }, &.{ "x", "y", "z" })};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{},
        .right_keys = &.{},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .cross,
        .state = a,
        .cross_chunk = 2,
    };
    const op = Op{ .join = &jn };
    _ = (try op.next(a)).?;
    driver.requestAbort();
    defer driver.resetAbort();
    try testing.expectError(error.Aborted, op.next(a));
}

test "join: cross emits bounded batches and keeps its build cap" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, 3 }, &.{ "a", "b", "c" })};
    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 7, 8, 9 }, &.{ "x", "y", "z" })};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{},
        .right_keys = &.{},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .cross,
        .state = a,
        .cross_chunk = 4,
    };
    var keys = std.array_list.Managed(i64).init(a);
    var rvs = std.array_list.Managed(u8).init(a);
    while (try jn.next(a)) |b| {
        try testing.expect(b.len <= 4);
        for (0..b.len) |r| {
            try keys.append(b.columns[0].getValue(r).int);
            try rvs.appendSlice(b.columns[3].getValue(r).string);
        }
    }
    try testing.expectEqualSlices(i64, &.{ 1, 1, 1, 2, 2, 2, 3, 3, 3 }, keys.items);
    try testing.expectEqualStrings("xyzxyzxyz", rvs.items);

    var lts2 = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts2 = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan2 = Scan{ .src = lts2.src() };
    var rscan2 = Scan{ .src = rts2.src() };
    var capped = Join{
        .probe = .{ .scan = &lscan2 },
        .build = .{ .scan = &rscan2 },
        .left_keys = &.{},
        .right_keys = &.{},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .cross,
        .state = a,
        .build_cap = 8,
    };
    try testing.expectError(error.JoinBuildTooLarge, capped.next(a));
}

test "join: a cross or NOT IN build side is held once, not also in the caller's pull arena" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{1}, &.{"a"})};
    for ([_]ast.JoinKind{ .cross, .anti }) |kind| {
        var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
        var rps = @import("testing_util.zig").PullSource{ .schema_ = join_right_schema, .count = 64, .rows = 256 };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rps.src() };
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = if (kind == .cross) &.{} else &.{0},
            .right_keys = if (kind == .cross) &.{} else &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = if (kind == .cross) &join_both_schema else &join_left_schema,
            .kind = kind,
            .null_aware = kind == .anti,
            .cross_chunk = 16,
            .state = a,
        };
        var pull = std.heap.ArenaAllocator.init(testing.allocator);
        defer pull.deinit();
        _ = try jn.next(pull.allocator());
        try testing.expect(pull.queryCapacity() < 256 * 1024);
    }
}

test "join: cross bounds each batch by its strings' bytes, so wide rows paired many times stream" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const wide = try a.alloc(u8, 1000);
    @memset(wide, 'w');
    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2 }, &.{ wide, wide })};
    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 7, 8, 9, 10, 11 }, &.{ "x", "y", "z", "u", "v" })};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{},
        .right_keys = &.{},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .cross,
        .state = a,
        .cross_bytes = 2500,
    };
    var keys = std.array_list.Managed(i64).init(a);
    var rvs = std.array_list.Managed(u8).init(a);
    while (try jn.next(a)) |b| {
        try testing.expect(b.len <= 3);
        for (0..b.len) |r| {
            try keys.append(b.columns[0].getValue(r).int);
            try rvs.appendSlice(b.columns[3].getValue(r).string);
        }
    }
    try testing.expectEqualSlices(i64, &.{ 1, 1, 1, 1, 1, 2, 2, 2, 2, 2 }, keys.items);
    try testing.expectEqualStrings("xyzuvxyzuv", rvs.items);
}

test "join: a cross join stopped early holds its probe batch in the plan arena, which frees it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1, 2, 3 }, &.{ "a", "b", "c" })};
    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 7, 8, 9 }, &.{ "x", "y", "z" })};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{},
        .right_keys = &.{},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .cross,
        .state = a,
        .cross_chunk = 4,
    };
    try testing.expectEqual(@as(usize, 4), (try jn.next(a)).?.len);
    const child = jn.cross_mem.?.child_allocator;
    try testing.expectEqual(a.ptr, child.ptr);
    try testing.expectEqual(a.vtable, child.vtable);
}

test "join: the build-size guard reports instead of exhausting memory" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const rb = [_]Batch{try kvBatch(a, &join_right_schema, &.{ 1, 2, 3 }, &.{ "x", "y", "z" })};
    const lb = [_]Batch{try kvBatch(a, &join_left_schema, &.{1}, &.{"a"})};
    var lts = TestSource{ .schema_ = join_left_schema, .batches = &lb };
    var rts = TestSource{ .schema_ = join_right_schema, .batches = &rb };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    var ec = ErrCtx{};
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{0},
        .right_keys = &.{0},
        .left_schema = &join_left_schema,
        .right_schema = &join_right_schema,
        .out_schema = &join_both_schema,
        .kind = .inner,
        .state = a,
        .err = &ec,
    };
    const saved = op_mod.join_build_byte_cap;
    op_mod.join_build_byte_cap = 8;
    defer op_mod.join_build_byte_cap = saved;
    const top = Op{ .join = &jn };
    try testing.expectError(error.JoinBuildTooLarge, top.next(a));
    try testing.expect(std.mem.indexOf(u8, ec.msg, "exceeds its cap") != null);
}

const JoinSetup = struct {
    kind: ast.JoinKind,
    left: []const Batch,
    right: []const Batch,
    left_schema: *const types.Schema = &join_left_schema,
    right_schema: *const types.Schema = &join_right_schema,
    out_schema: ?*const types.Schema = null,
    residual: ?*const ast.Expr = null,
    null_aware: bool = false,
    space: ?Space = null,
    spill_at: usize = std.math.maxInt(usize),
    build_cap: ?usize = null,
    max_spill_depth: u8 = default_grace_depth,
    err: ?*ErrCtx = null,
    deepest: ?*u8 = null,
};

const JoinOutcome = struct { rows: []const []const u8, spilled: bool, deepest: u8 };

fn cellText(a: std.mem.Allocator, v: @import("../value.zig").Value) ![]const u8 {
    return switch (v) {
        .null => "~",
        .int => |x| try std.fmt.allocPrint(a, "{d}", .{x}),
        .string => |s| s,
        .decimal => |d| try std.fmt.allocPrint(a, "{d}e-{d}", .{ d.unscaled, d.scale }),
        else => "?",
    };
}

/// The join's rows as sorted `a|b|c` lines, whether it went to grace mode and the
/// deepest level it split to, also left in `s.deepest` when the join fails.
fn runJoin(a: std.mem.Allocator, s: JoinSetup) !JoinOutcome {
    var lts = TestSource{ .schema_ = s.left_schema.*, .batches = s.left };
    var rts = TestSource{ .schema_ = s.right_schema.*, .batches = s.right };
    var lscan = Scan{ .src = lts.src() };
    var rscan = Scan{ .src = rts.src() };
    const emit_right = s.kind != .semi and s.kind != .anti;
    var jn = Join{
        .probe = .{ .scan = &lscan },
        .build = .{ .scan = &rscan },
        .left_keys = &.{0},
        .right_keys = &.{0},
        .left_schema = s.left_schema,
        .right_schema = s.right_schema,
        .out_schema = s.out_schema orelse if (emit_right) &join_both_schema else s.left_schema,
        .kind = s.kind,
        .null_aware = s.null_aware,
        .state = a,
        .err = s.err,
        .residual = s.residual,
        .pair_schema = if (s.residual != null) &join_both_schema else null,
        .space = s.space,
        .spill_at = s.spill_at,
        .build_cap = s.build_cap,
        .max_spill_depth = s.max_spill_depth,
    };
    defer if (s.deepest) |d| {
        d.* = if (jn.grace) |g| g.deepest else 0;
    };
    var rows = std.array_list.Managed([]const u8).init(a);
    const top = Op{ .join = &jn };
    while (try top.next(a)) |b| {
        for (0..b.len) |r| {
            var line = std.array_list.Managed(u8).init(a);
            for (b.columns, 0..) |c, ci| {
                if (ci > 0) try line.append('|');
                try line.appendSlice(try cellText(a, c.getValue(r)));
            }
            try rows.append(line.items);
        }
    }
    std.sort.pdq([]const u8, rows.items, {}, lessStr);
    return .{ .rows = rows.items, .spilled = jn.grace != null, .deepest = if (jn.grace) |g| g.deepest else 0 };
}

/// `n` rows in batches of `per`: key `(i * mul) % mod`, null every `null_every`th
/// row, value `prefix` and `i`, or "x" every third row.
fn genBatches(a: std.mem.Allocator, schema: *const types.Schema, n: usize, per: usize, mul: i64, mod: i64, null_every: usize, prefix: []const u8) ![]const Batch {
    var out = std.array_list.Managed(Batch).init(a);
    var i: usize = 0;
    while (i < n) {
        const m = @min(per, n - i);
        const keys = try a.alloc(?i64, m);
        const vals = try a.alloc(?[]const u8, m);
        for (keys, vals, 0..) |*k, *v, j| {
            const row = i + j;
            const ri: i64 = @intCast(row);
            k.* = if (row % null_every == 0) null else @mod(ri * mul, mod);
            v.* = if (row % 3 == 0) "x" else try std.fmt.allocPrint(a, "{s}{d}", .{ prefix, row });
        }
        try out.append(try kvBatch(a, schema, keys, vals));
        i += m;
    }
    return out.items;
}

test "join spill: every kind, with and without a residual, gives the in-memory rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();

    const rv = try ast.mk(a, .{ .field = .{ .parts = &.{"rv"} } });
    const x = try ast.mk(a, .{ .str_lit = "x" });
    const residual = try ast.mk(a, .{ .binary = .{ .op = .ne, .l = rv, .r = x } });

    const left = try genBatches(a, &join_left_schema, 300, 70, 1, 50, 17, "l");
    const right = try genBatches(a, &join_right_schema, 200, 45, 7, 60, 23, "r");
    const empty_one = [_]Batch{try kvBatch(a, &join_right_schema, &.{}, &.{})};

    const Sides = struct { left: []const Batch, right: []const Batch };
    const sides = [_]Sides{
        .{ .left = left, .right = right },
        .{ .left = left, .right = &.{} },
        .{ .left = left, .right = &empty_one },
        .{ .left = &.{}, .right = right },
    };
    const kinds = [_]ast.JoinKind{ .inner, .left, .right, .full, .semi, .anti };
    for (sides) |sd_case| for (kinds) |kind| for ([_]?*const ast.Expr{ null, residual }) |res| {
        const base = JoinSetup{ .kind = kind, .left = sd_case.left, .right = sd_case.right, .residual = res };
        const want = try runJoin(a, base);
        try testing.expect(!want.spilled);
        var spilled = base;
        spilled.space = sd.ds.space();
        spilled.spill_at = 1;
        const got = try runJoin(a, spilled);
        try testing.expect(got.spilled);
        try expectSameRows(want.rows, got.rows);
        try testing.expectEqual(@as(usize, 0), try sd.count());
    };
}

test "join spill: a build side under the threshold stays in memory" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 50, 20, 1, 10, 7, "l");
    const right = try genBatches(a, &join_right_schema, 30, 10, 1, 10, 7, "r");
    const got = try runJoin(a, .{ .kind = .inner, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1 << 20 });
    try testing.expect(!got.spilled);
    try testing.expectEqual(@as(usize, 0), try sd.count());
}

test "join spill: a consumer that stops early leaves no file or charge once the tree is released" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const left = try genBatches(a, &join_left_schema, 300, 70, 1, 50, 17, "l");
    const right = try genBatches(a, &join_right_schema, 200, 45, 7, 60, 23, "r");
    for ([_]ast.JoinKind{ .inner, .full }) |kind| for ([_]usize{ 0, 1, 3, std.math.maxInt(usize) }) |pulls| {
        const sd = try SpillDir.init(1 << 30);
        defer sd.deinit();
        var lts = TestSource{ .schema_ = join_left_schema, .batches = left };
        var rts = TestSource{ .schema_ = join_right_schema, .batches = right };
        var lscan = Scan{ .src = lts.src() };
        var rscan = Scan{ .src = rts.src() };
        var jn = Join{
            .probe = .{ .scan = &lscan },
            .build = .{ .scan = &rscan },
            .left_keys = &.{0},
            .right_keys = &.{0},
            .left_schema = &join_left_schema,
            .right_schema = &join_right_schema,
            .out_schema = &join_both_schema,
            .kind = kind,
            .state = a,
            .space = sd.ds.space(),
            .spill_at = 1,
        };
        var lim = op_mod.Limit{ .child = .{ .join = &jn }, .remaining = std.math.maxInt(u64), .to_skip = 0 };
        const top = Op{ .limit = &lim };
        var n: usize = 0;
        while (n < pulls) : (n += 1) {
            if (try top.next(a) == null) break;
        }
        if (pulls == 1) try testing.expect(jn.grace != null and try sd.count() > 0);
        top.release();
        top.release();
        try testing.expectEqual(@as(usize, 0), try sd.count());
        try testing.expectEqual(@as(u64, 0), sd.ds.used.load(.monotonic));
        if (jn.grace != null) try testing.expect(try top.next(a) == null);
    };
}

const dec_right_schema = types.Schema{ .fields = &.{
    .{ .name = "rk", .ty = types.Type.decimal(18, 2).asNullable() },
    .{ .name = "rv", .ty = types.Type.init(.string).asNullable() },
} };

const dec_both_schema = types.Schema{ .fields = &.{
    .{ .name = "lk", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "lv", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "rk", .ty = types.Type.decimal(18, 2).asNullable() },
    .{ .name = "rv", .ty = types.Type.init(.string).asNullable() },
} };

fn decBatch(a: std.mem.Allocator, unscaled: []const ?i128, vals: []const ?[]const u8) !Batch {
    const cols = try a.alloc(column.Column, 2);
    var kb = column.Builder.init(a, dec_right_schema.fields[0].ty);
    for (unscaled) |u| try kb.append(if (u) |x| .{ .decimal = .{ .unscaled = x, .scale = 2 } } else .null);
    cols[0] = try kb.finish();
    var vb = column.Builder.init(a, types.Type.init(.string).asNullable());
    for (vals) |v| try vb.append(if (v) |s| .{ .string = s } else .null);
    cols[1] = try vb.finish();
    return .{ .schema = &dec_right_schema, .columns = cols, .len = unscaled.len };
}

test "join spill: decimal build keys and int probe keys that are equal land in the same partition" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const ints = [_]?i64{ 0, 1, 2, 3, 7, 42, 100, -5, 123456 };
    var unscaled: [ints.len]?i128 = undefined;
    var vals: [ints.len]?[]const u8 = undefined;
    for (ints, &unscaled, &vals) |i, *u, *v| {
        u.* = @as(i128, i.?) * 100;
        v.* = "d";
    }
    const db = try decBatch(a, &unscaled, &vals);
    const ib = try kvBatch(a, &join_left_schema, &ints, &vals);
    const dmixed = try mixedKeys(a, &dec_right_schema, &.{0}, &join_left_schema, &.{0});
    const imixed = try mixedKeys(a, &join_left_schema, &.{0}, &dec_right_schema, &.{0});
    try testing.expect(dmixed[0] and imixed[0]);
    const dcls = try partClasses(a, db, &.{0}, dmixed);
    const icls = try partClasses(a, ib, &.{0}, imixed);
    for (0..default_grace_depth) |depth| {
        var seen = [_]bool{false} ** grace_parts;
        for (0..ints.len) |r| {
            const p = partOf(ib.columns, &.{0}, icls, r, @intCast(depth), 0);
            try testing.expectEqual(p, partOf(db.columns, &.{0}, dcls, r, @intCast(depth), 0));
            seen[p] = true;
        }
        var used: usize = 0;
        for (seen) |s| used += @intFromBool(s);
        try testing.expect(used > 1);
    }

    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 200, 64, 1, 40, 11, "l");
    var rights = std.array_list.Managed(Batch).init(a);
    for (0..3) |bi| {
        var us: [20]?i128 = undefined;
        var vs: [20]?[]const u8 = undefined;
        for (&us, &vs, 0..) |*u, *v, j| {
            const k: i128 = @intCast(bi * 20 + j);
            u.* = if (j == 5) null else k * 100 + (if (j % 4 == 0) @as(i128, 50) else 0);
            v.* = try std.fmt.allocPrint(a, "r{d}", .{k});
        }
        try rights.append(try decBatch(a, &us, &vs));
    }
    for ([_]ast.JoinKind{ .inner, .full }) |kind| {
        const base = JoinSetup{ .kind = kind, .left = left, .right = rights.items, .right_schema = &dec_right_schema, .out_schema = &dec_both_schema };
        const want = try runJoin(a, base);
        var spilled = base;
        spilled.space = sd.ds.space();
        spilled.spill_at = 1;
        const got = try runJoin(a, spilled);
        try testing.expect(got.spilled);
        try testing.expect(got.deepest >= 1);
        try testing.expect(want.rows.len > 100);
        try expectSameRows(want.rows, got.rows);
        try testing.expectEqual(@as(usize, 0), try sd.count());
    }
}

test "join spill: NOT IN never spills and still fails past the build cap" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 40, 20, 1, 10, 7, "l");
    const right = try genBatches(a, &join_right_schema, 40, 20, 1, 10, 1000, "r");

    const small = try runJoin(a, .{ .kind = .anti, .null_aware = true, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1 });
    try testing.expect(!small.spilled);

    var ec = ErrCtx{};
    const saved = op_mod.join_build_byte_cap;
    op_mod.join_build_byte_cap = 8;
    defer op_mod.join_build_byte_cap = saved;
    try testing.expectError(error.JoinBuildTooLarge, runJoin(a, .{ .kind = .anti, .null_aware = true, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1, .err = &ec }));
    try testing.expect(std.mem.indexOf(u8, ec.msg, "a NOT IN build side never spills") != null);
    try testing.expectEqual(@as(usize, 0), try sd.count());
}

test "join spill: one key past the cap fails at once, naming the single key, and leaves no files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 40, 20, 1, 10, 7, "l");
    const right = try genBatches(a, &join_right_schema, 400, 50, 0, 1, 1000, "r");
    for ([_]ast.JoinKind{ .inner, .right }) |kind| {
        var ec = ErrCtx{};
        var deepest: u8 = 99;
        try testing.expectError(error.JoinBuildTooLarge, runJoin(a, .{ .kind = kind, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1, .build_cap = 64, .err = &ec, .deepest = &deepest }));
        try testing.expect(std.mem.indexOf(u8, ec.msg, "a single join key holds 399 rows") != null);
        try testing.expect(std.mem.indexOf(u8, ec.msg, "--op-memory") != null);
        try testing.expectEqual(@as(u8, 0), deepest);
        try testing.expectEqual(@as(usize, 0), try sd.count());
    }

    var mixed = std.array_list.Managed(Batch).init(a);
    try mixed.appendSlice(right);
    try mixed.appendSlice(try genBatches(a, &join_right_schema, 300, 50, 1, 300, 1000, "s"));
    var ec = ErrCtx{};
    var deepest: u8 = 99;
    try testing.expectError(error.JoinBuildTooLarge, runJoin(a, .{ .kind = .full, .left = left, .right = mixed.items, .space = sd.ds.space(), .spill_at = 1, .build_cap = 2048, .max_spill_depth = 8, .err = &ec, .deepest = &deepest }));
    try testing.expect(std.mem.indexOf(u8, ec.msg, "a single join key holds 399 rows") != null);
    try testing.expect(deepest < 4);
    try testing.expectEqual(@as(usize, 0), try sd.count());

    const fits = try runJoin(a, .{ .kind = .inner, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1 });
    try testing.expectEqual(@as(u8, 0), fits.deepest);
    try expectSameRows((try runJoin(a, .{ .kind = .inner, .left = left, .right = right })).rows, fits.rows);
    try testing.expectEqual(@as(usize, 0), try sd.count());
}

test "join spill: partitions past spill_at split again, two levels and more, for every kind" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();

    const rv = try ast.mk(a, .{ .field = .{ .parts = &.{"rv"} } });
    const x = try ast.mk(a, .{ .str_lit = "x" });
    const residual = try ast.mk(a, .{ .binary = .{ .op = .ne, .l = rv, .r = x } });

    const left = try genBatches(a, &join_left_schema, 3000, 256, 7, 2500, 31, "l");
    const right = try genBatches(a, &join_right_schema, 4000, 300, 3, 1500, 41, "r");
    const kinds = [_]ast.JoinKind{ .inner, .left, .right, .full, .semi, .anti };
    for (kinds) |kind| for ([_]?*const ast.Expr{ null, residual }) |res| {
        const base = JoinSetup{ .kind = kind, .left = left, .right = right, .residual = res };
        const want = try runJoin(a, base);
        try testing.expect(!want.spilled);
        try testing.expect(want.rows.len > 100);
        for ([_]usize{ 1, 600, 3000 }) |at| {
            var spilled = base;
            spilled.space = sd.ds.space();
            spilled.spill_at = at;
            const got = try runJoin(a, spilled);
            try testing.expect(got.spilled);
            try testing.expect(got.deepest >= if (at == 1) @as(u8, 2) else 1);
            try expectSameRows(want.rows, got.rows);
            try testing.expectEqual(@as(usize, 0), try sd.count());
            try testing.expectEqual(@as(u64, 0), sd.ds.used.load(.monotonic));
        }
    };
}

test "join spill: the disk holds about one copy of the data while partitions split again" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const left = try genBatches(a, &join_left_schema, 3000, 256, 7, 2500, 31, "l");
    const right = try genBatches(a, &join_right_schema, 4000, 300, 3, 1500, 41, "r");

    const flat = try SpillDir.init(1 << 30);
    defer flat.deinit();
    const one = try runJoin(a, .{ .kind = .full, .left = left, .right = right, .space = flat.ds.space(), .spill_at = 1, .max_spill_depth = 1 });
    try testing.expectEqual(@as(u8, 0), one.deepest);

    const deep = try SpillDir.init(1 << 30);
    defer deep.deinit();
    const got = try runJoin(a, .{ .kind = .full, .left = left, .right = right, .space = deep.ds.space(), .spill_at = 1 });
    try testing.expect(got.deepest >= 2);
    try expectSameRows(one.rows, got.rows);
    const once = flat.ds.peak.load(.monotonic);
    try testing.expect(deep.ds.peak.load(.monotonic) < once + once / 2);
}

test "join spill: decimal build keys meet equal int probe keys at every depth" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 3000, 256, 1, 2200, 37, "l");
    var rights = std.array_list.Managed(Batch).init(a);
    var k: usize = 0;
    while (k < 2000) : (k += 100) {
        var us: [100]?i128 = undefined;
        var vs: [100]?[]const u8 = undefined;
        for (&us, &vs, 0..) |*u, *v, j| {
            const key: i128 = @intCast(k + j);
            u.* = if (j == 13) null else key * 100 + (if (j % 5 == 0) @as(i128, 50) else 0);
            v.* = try std.fmt.allocPrint(a, "r{d}", .{key});
        }
        try rights.append(try decBatch(a, &us, &vs));
    }
    for ([_]ast.JoinKind{ .inner, .left, .right, .full, .semi, .anti }) |kind| {
        const emit_right = kind != .semi and kind != .anti;
        const base = JoinSetup{ .kind = kind, .left = left, .right = rights.items, .right_schema = &dec_right_schema, .out_schema = if (emit_right) &dec_both_schema else &join_left_schema };
        const want = try runJoin(a, base);
        var spilled = base;
        spilled.space = sd.ds.space();
        spilled.spill_at = 1;
        const got = try runJoin(a, spilled);
        try testing.expect(got.deepest >= 2);
        try testing.expect(want.rows.len > 100);
        try expectSameRows(want.rows, got.rows);
        try testing.expectEqual(@as(usize, 0), try sd.count());
    }
}

test "join spill: a partition still past the cap at the depth limit fails with SpillTooDeep and leaves no files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(1 << 30);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 500, 100, 1, 500, 1000, "l");
    const right = try genBatches(a, &join_right_schema, 2000, 200, 1, 500, 1000, "r");
    for ([_]u8{ 1, 2 }) |depth| {
        var ec = ErrCtx{};
        var deepest: u8 = 99;
        try testing.expectError(error.SpillTooDeep, runJoin(a, .{ .kind = .full, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1, .build_cap = 1024, .max_spill_depth = depth, .err = &ec, .deepest = &deepest }));
        try testing.expect(std.mem.indexOf(u8, ec.msg, "levels of spilling") != null);
        try testing.expectEqual(depth - 1, deepest);
        try testing.expectEqual(@as(usize, 0), try sd.count());
    }
    const want = try runJoin(a, .{ .kind = .full, .left = left, .right = right });
    const got = try runJoin(a, .{ .kind = .full, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1, .build_cap = 1024 });
    try expectSameRows(want.rows, got.rows);
    try testing.expectEqual(@as(usize, 0), try sd.count());
}

test "join spill: the disk cap stopping a join mid-split leaves no files" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const left = try genBatches(a, &join_left_schema, 1500, 256, 7, 1200, 31, "l");
    const right = try genBatches(a, &join_right_schema, 2000, 300, 3, 900, 41, "r");
    var deep_fail = false;
    var cap: u64 = 4096;
    while (cap < 1 << 20) : (cap += cap / 8) {
        const sd = try SpillDir.init(cap);
        defer sd.deinit();
        var deepest: u8 = 0;
        if (runJoin(a, .{ .kind = .right, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1, .deepest = &deepest })) |_| {} else |e| {
            try testing.expectEqual(error.SpillCapExceeded, e);
            if (deepest >= 1) deep_fail = true;
        }
        try testing.expectEqual(@as(usize, 0), try sd.count());
    }
    try testing.expect(deep_fail);
}

test "join spill: the disk cap stops a spilling join" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const sd = try SpillDir.init(4096);
    defer sd.deinit();
    const left = try genBatches(a, &join_left_schema, 40, 20, 1, 10, 7, "l");
    const right = try genBatches(a, &join_right_schema, 2000, 100, 1, 500, 1000, "r");
    try testing.expectError(error.SpillCapExceeded, runJoin(a, .{ .kind = .inner, .left = left, .right = right, .space = sd.ds.space(), .spill_at = 1 }));
    try testing.expectEqual(@as(usize, 0), try sd.count());
}

const float_key_schema = types.Schema{ .fields = &.{
    .{ .name = "fk", .ty = types.Type.init(.float).asNullable() },
    .{ .name = "fv", .ty = types.Type.init(.string).asNullable() },
} };

fn floatBatch(a: std.mem.Allocator, keys: []const ?f64, vals: []const ?[]const u8) !Batch {
    const cols = try a.alloc(column.Column, 2);
    var kb = column.Builder.init(a, float_key_schema.fields[0].ty);
    for (keys) |k| try kb.append(if (k) |x| .{ .float = x } else .null);
    cols[0] = try kb.finish();
    var vb = column.Builder.init(a, types.Type.init(.string).asNullable());
    for (vals) |v| try vb.append(if (v) |s| .{ .string = s } else .null);
    cols[1] = try vb.finish();
    return .{ .schema = &float_key_schema, .columns = cols, .len = keys.len };
}

test "join: an int key meets a float key as a float, whichever side is built" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const big: i64 = (1 << 53) + 1;
    const ints = [_]Batch{try kvBatch(a, &join_left_schema, &.{ big, 7, null }, &.{ "i0", "i1", "in" })};
    const exact = [_]Batch{try kvBatch(a, &join_left_schema, &.{ 1 << 53, 7 }, &.{ "e0", "e1" })};
    const floats = [_]Batch{try floatBatch(a, &.{ 9007199254740992.0, 7.0, 7.5, null }, &.{ "f0", "f1", "f2", "fn" })};

    const int_built = try runJoin(a, .{ .kind = .semi, .left = &floats, .right = &ints, .left_schema = &float_key_schema, .out_schema = &float_key_schema });
    try expectSameRows(&.{ "?|f0", "?|f1" }, int_built.rows);
    const float_built = try runJoin(a, .{ .kind = .semi, .left = &ints, .right = &floats, .right_schema = &float_key_schema });
    try expectSameRows(&.{ "7|i1", "9007199254740993|i0" }, float_built.rows);
    const int_int = try runJoin(a, .{ .kind = .semi, .left = &exact, .right = &ints });
    try expectSameRows(&.{"7|e1"}, int_int.rows);
}

test "join: a batch looked up at once in a table of single keys finds the row each key finds alone, one part or many, whatever keys share a slot" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(0xba7c);
    const rand = rnd.random();
    const Shape = struct { held: usize, step: i64, threads: usize };
    for ([_]Shape{
        .{ .held = 2, .step = 1 << 40, .threads = 1 },
        .{ .held = 700, .step = 1 << 33, .threads = 1 },
        .{ .held = 70_000, .step = 1 << 20, .threads = 4 },
    }) |sh| {
        const held = try a.alloc(?i64, sh.held);
        for (held, 0..) |*k, i| k.* = (@as(i64, @intCast(i)) - 7) * sh.step;
        rand.shuffle(?i64, held);
        const asked = try a.alloc(?i64, 5000);
        for (asked) |*k| k.* = switch (rand.uintLessThan(u8, 8)) {
            0 => null,
            1, 2 => rand.int(i64),
            else => held[rand.uintLessThan(usize, held.len)],
        };
        const text = try a.alloc(?[]const u8, @max(held.len, asked.len));
        @memset(text, "t");
        const build = try kvBatch(a, &join_right_schema, held, text[0..held.len]);
        const batch = try kvBatch(a, &join_left_schema, asked, text[0..asked.len]);
        const keys = [_]usize{0};
        const ix = try JoinIndex.fromBatchesWith(a, &.{build}, &join_right_schema, &keys, .{}, 0, std.math.maxInt(usize), sh.threads, false);
        try testing.expectEqual(sh.threads > 1, ix.parts.len > 1);
        var pr = try ix.probe(a, batch, &keys, try ix.probeEncoder(a, &keys));
        const miss = try a.dupe(bool, pr.miss);
        for (miss, 0..) |*m, r| m.* = m.* or r % 9 == 0;
        pr.miss = miss;
        try testing.expect(ix.oneWord(pr));
        const got = ix.firstOfAll(pr, try a.alloc(u32, asked.len), try a.alloc(u32, asked.len), try a.alloc(u32, asked.len));
        var found: usize = 0;
        for (asked, got, 0..) |k, row, r| {
            try testing.expectEqual(ix.first(pr, r), if (row == 0) null else @as(usize, row - 1));
            if (row == 0) continue;
            found += 1;
            try testing.expectEqual(k.?, held[row - 1].?);
        }
        try testing.expect(found > asked.len / 2);

        const none = try JoinIndex.fromBatchesWith(a, &.{}, &join_right_schema, &keys, .{}, 0, std.math.maxInt(usize), sh.threads, false);
        const missed = try none.probe(a, batch, &keys, try none.probeEncoder(a, &keys));
        try testing.expect(!none.oneWord(missed));
        try testing.expectEqual(null, none.first(missed, 1));
    }
}

test "join: a numbered index gives equal keys one number and different keys another, holds each part's rows in order, and numbers a probe row's key alike" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rnd = std.Random.DefaultPrng.init(17);
    const rand = rnd.random();
    const t_i = types.Type.init(.int).asNullable();
    const t_s = types.Type.init(.string).asNullable();
    const t_d = types.Type.decimal(18, 2).asNullable();
    const Shape = struct { tys: []const types.Type, n: usize, threads: usize };
    const shapes = [_]Shape{
        .{ .tys = &.{t_i}, .n = 70_000, .threads = 4 },
        .{ .tys = &.{t_i}, .n = 3_000, .threads = 4 },
        .{ .tys = &.{ t_i, t_s }, .n = 70_000, .threads = 4 },
        .{ .tys = &.{t_d}, .n = 70_000, .threads = 4 },
        .{ .tys = &.{ t_i, t_s }, .n = 3_000, .threads = 1 },
    };
    for (shapes) |sh| {
        const fields = try a.alloc(types.Schema.Field, sh.tys.len);
        for (fields, sh.tys) |*f, ty| f.* = .{ .name = "k", .ty = ty };
        const schema = try a.create(types.Schema);
        schema.* = .{ .fields = fields };
        const cols = try a.alloc(column.Column, sh.tys.len);
        for (cols, sh.tys) |*c, ty| {
            var b = try column.Builder.initCapacity(a, ty, sh.n);
            for (0..sh.n) |_| {
                const x = rand.intRangeAtMost(i64, 0, 900);
                try b.append(if (rand.uintLessThan(u8, 25) == 0) .null else switch (ty.kind) {
                    .int => .{ .int = x },
                    .string => .{ .string = if (@mod(x, 3) == 0) "a" else "bb" },
                    else => .{ .decimal = .{ .unscaled = x * 10, .scale = 2 } },
                });
            }
            c.* = try b.finish();
        }
        const batch = Batch{ .schema = schema, .columns = cols, .len = sh.n };
        const keys = try a.alloc(usize, sh.tys.len);
        for (keys, 0..) |*k, i| k.* = i;
        const ix = try JoinIndex.fromBatchesWith(a, &.{batch}, schema, keys, .{}, 0, std.math.maxInt(usize), sh.threads, true);
        try testing.expectEqual(@as(usize, 0), ix.next.len);

        const number = try a.alloc(?u32, sh.n);
        @memset(number, null);
        for (0..ix.numberedParts()) |p| {
            const np = ix.numberedPart(p);
            for (np.rows, np.keys, 0..) |r, k, i| {
                if (i > 0) try testing.expect(np.rows[i - 1] < r);
                try testing.expect(k < np.count);
                try testing.expectEqual(np.at + i, ix.row_places[r]);
                try testing.expect(number[r] == null);
                number[r] = np.base + k;
            }
        }
        var by_key = std.StringHashMap(u32).init(a);
        var first = std.AutoHashMap(u32, usize).init(a);
        for (number, 0..) |num, r| {
            var text = std.array_list.Managed(u8).init(a);
            var has_null = false;
            for (cols) |c| {
                const v = c.getValue(r);
                has_null = has_null or v.isNull();
                try text.appendSlice(try cellText(a, v));
                try text.append('|');
            }
            const g = num orelse {
                try testing.expect(has_null);
                try testing.expectEqual(JoinIndex.no_place, ix.row_places[r]);
                continue;
            };
            try testing.expect(!has_null);
            try testing.expect(g < ix.key_count);
            const got = try by_key.getOrPut(text.items);
            if (got.found_existing) try testing.expectEqual(got.value_ptr.*, g) else got.value_ptr.* = g;
            const f = try first.getOrPut(g);
            if (!f.found_existing) f.value_ptr.* = r;
        }
        try testing.expectEqual(@as(usize, ix.key_count), by_key.count());
        try testing.expectEqual(@as(usize, ix.key_count), first.count());

        const pr = try ix.probe(a, batch, keys, try ix.probeEncoder(a, keys));
        for (number, 0..) |num, r| {
            try testing.expectEqual(num, ix.keyNumber(pr, r));
            if (num) |g| try testing.expectEqual(first.get(g).?, ix.first(pr, r).?);
        }
    }
}
