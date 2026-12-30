//! Streaming pull operators. Each `next(arena)` returns the next batch or null.
//! Operators form a closed set (a tagged union) dispatched once per batch, the cold
//! boundary; per-row work happens in the columnar kernels in `eval.zig`. The scan
//! reads through the abstract `Source` driver seam. Filter, project and explode are
//! also stateless `Stage`s that `linearize` hands to the parallel driver; breakers
//! and limit are order- or state-sensitive and stay serial. Each op's `Stats` are
//! filled as the pipeline is pulled, so a plan prints with actuals beside estimates.
//!
//! Memory: the driver resets the per-pull arena before every `next`, never during
//! one. Anything that lives across pulls (seen-sets, group tables, join indexes,
//! copied string keys) goes in `state`, the plan arena, or in `gpa`. A filter pulls
//! into its own scratch, reset per batch, because a selective predicate can drain
//! the whole source inside one call; that scratch is backed by `back`, the plan
//! arena, since nothing destroys a `Filter` and a page-allocator scratch would
//! orphan its pages (a `FOR EACH` mints a plan per row). Breakers (sort, window,
//! materialize) hold their whole input.
//!
//! `ErrCtx` gives a runtime expression error its stage and column. It keeps an
//! inline buffer so the message outlives the batch arena, is first-wins under a
//! mutex so concurrent lanes report deterministically, and cuts a long message
//! short rather than dropping it.
//!
//! Distinct dedups against a seen-set, O(distinct keys). One fixed-width key dedups
//! on its raw 64-bit word (not floats, which have two zeros). With `track_ords` it
//! reports each surviving row's input ordinal, so parallel lanes that dedup per
//! chunk merge to the same row on every run.
//!
//! Sort lifts each key once into a typed `KeyArr` and packs every row's
//! order-preserving u64 words with its row number into one record, which an MSD
//! byte radix orders, stably, skipping the bytes a bucket shares. Ints and floats are one word, decimals two (scaled to the widest scale
//! present, since postgres NUMERIC carries a per-value scale and raw unscaled ints
//! sorted 0.5 after 0.10), a string up to 31 bytes is its zero-padded bytes with
//! the length in the last byte, and a longer one is a 24-byte prefix whose ties the
//! comparator settles. Nulls sort first or last as each key says (by default as
//! larger than every value: last ascending, first DESC), NaN sorts last and -0.0
//! equals 0.0, as `eval.orderF64`. A comparator sort of 10M strings took 22s. The
//! parallel sort splits rows into ranges on the first key's leading bits, a few
//! per thread handed out as threads free up (`par`), and gives exactly the serial
//! result.
//!
//! TopN fuses `sort | limit N [offset M]` into the top-k core (`topk.zig`) keeping
//! M+N rows, up to `max_rows` (past it a radix sort is faster). Ties rank by input
//! position (`seq_base`, and the row group `item` under a stealing source), so the
//! rows kept are a stable sort's whatever lanes produced them; lanes' rows combine
//! through one more core, at their positions. A row not ranking before the kept
//! bound is rejected off its batch's key column before any copy, and that bound can
//! be published as a `threshold` so a source skips row groups.
//!
//! Window is a breaker: one sort over partition ++ order keys, then one pass per
//! function. Nulls in a partition key group together, as in GROUP BY. The default
//! frame is the peer-based RANGE frame (ties share a value); any ROWS or RANGE frame
//! resolves to two forward-moving edges per row, and an aggregate slides over them,
//! adding and taking back, with a monotonic deque for MIN/MAX (re-walking the frame
//! was O(partition^2)); MEDIAN and BIT_AND/OR recompute a frame that does not only
//! grow. A sliding float frame can drift by rounding; a segment tree is the exact
//! upgrade. Under `WHERE rn <= k` a lone ROW_NUMBER (`top_k`, k up to `max_top_k`)
//! keeps only each partition's best k rows, through the same top-k core. Window SUM skips non-numeric kinds like nulls, and sums
//! as the SUM aggregate does, range-checking only the frame's total.
//!
//! Aggregate is streaming hash aggregation, O(groups). Groups are typed records in
//! blocks: `FixedStore` (raw i64 words plus a null mask) when every key is
//! fixed-width, `GroupStore` (boxed values) otherwise. Keys are followed by each
//! aggregate's state as laid out by `Layout`, so a COUNT pays eight bytes and a SUM
//! its own, and the hash leads the record, so a table grows without rehashing. `GroupTable` slots are one u32 (hash salt plus index), sixteen to a
//! cache line, since at high cardinality the lines a probe touches are the cost;
//! a batch is hashed first and probed `prefetch_ahead` rows behind a prefetch.
//! Groups split over `fold_parts` radix partitions by the hash's top bits (the
//! bucket uses the bottom bits, the salt bits 32-37). Up to four small-range keys
//! (ints, or interned strings) skip hashing through a `Direct` array. String keys are interned ids in a
//! `StrTable` shared by the lanes, but placement hashes the string itself so output
//! order does not follow thread timing. Parallel lanes fold partial `GroupSet`s that
//! `GroupMerge` combines by their raw accumulators; `emitSets` finalizes once.
//!
//! Each aggregate is its math alone (`aggregate/funcs.zig`: a state and its add,
//! merge and finish), and `aggregate/kernel.zig` generates every loop around it —
//! a batch with no nulls, one with, a batch's rows into their groups, a lane's
//! states into another's — once per physical type, chosen per aggregate at plan
//! time. Sums are exact, i128 for ints and i256 for DECIMAL, range-checked once at
//! the end, so the answer cannot depend on how rows split across batches and lanes
//! or on their order (it once came out 5 at -j 1 and an overflow at -j 8). DECIMAL
//! addends are normalized to the output scale. Variances merge with Chan's formula
//! in fixed lane order, reproducible for a given `-j`, like a float SUM. Text
//! arguments are cast before the state (`argCast`); without it SUM panicked on a
//! text cell and AVG returned 0.
//!
//! Join is a hash join: the build (right) side is drained into a `JoinIndex` and
//! the probe (left) side streams through it. The index is three flat arrays (bucket
//! heads, per-row duplicate chains, per-row hashes), read-only after `create`, so
//! parallel lanes share one; the outer-join `matched` flags are written on the
//! probe path and live on the `Join`. Serial plans build it on the first `next`,
//! parallel plans up front. With the run's scratch space, a build side past
//! `--op-memory` (or the join's `max_build`) spills: both sides split by key hash
//! into partition files joined one at a time (`join.zig`). Without one, or under
//! `NOT IN`, it is capped at `join_build_byte_cap` so an oversized one is
//! `JoinBuildTooLarge` rather than an OOM. Sort and GROUP BY spill the same way
//! (`spill.zig` holds the file format).
//! A null key joins nothing, and a null-aware (`NOT IN`) anti join keeps nothing
//! against a build side holding a null. Duplicate keys fan out in build order.
//! A join whose ON has no key is an `NLJoin` (`nljoin.zig`): the build side held
//! in memory under the same cap, never spilled, each probe row paired with its
//! rows and the ON evaluated over the pairs. An ASOF join is an `AsofJoin`
//! (`asof.zig`): the build side keyed by the same index, each key's rows sorted by
//! the inequality's value, and each probe row's match one binary search.
//!
//! The operators with more than a page of logic each live in op/: `aggregate.zig`,
//! `join.zig`, `nljoin.zig`, `asof.zig`, `sort.zig`, `topk.zig`, `topn.zig`, `window.zig`, `distinct.zig` and
//! `explode.zig`, with `dict_filter.zig` for the conjuncts a filter answers per
//! dictionary entry. This file keeps the `Op` union and its dispatch, the simple
//! operators (scan, filter, project, limit, union) and the error labels. Each part
//! carries the tests of its own code; `testing_util.zig` holds the shared helpers.

const std = @import("std");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const column = @import("column.zig");
pub const Batch = @import("batch.zig").Batch;
const eval = @import("eval.zig");
const fieldIndex = @import("eval/support.zig").fieldIndex;
const dict_filter = @import("op/dict_filter.zig");
const picker = @import("picker.zig");
const msgfmt = @import("../base/msgfmt.zig");
const stack = @import("../base/stack.zig");
pub const Value = @import("value.zig").Value;
const driver = @import("driver.zig");
const TestSource = @import("op/testing_util.zig").TestSource;
const drainInts = @import("op/testing_util.zig").drainInts;
const intBatch = @import("op/testing_util.zig").intBatch;
const int_schema = @import("op/testing_util.zig").int_schema;

pub const ErrCtx = struct {
    buf: [512]u8 = undefined,
    msg: []const u8 = "",
    mutex: std.Thread.Mutex = .{},

    pub inline fn set(self: *ErrCtx, comptime fmt: []const u8, args: anytype) void {
        self.setArgs(fmt, &msgfmt.list(fmt, &args));
    }

    fn setArgs(self: *ErrCtx, fmt: []const u8, args: msgfmt.Args) void {
        @branchHint(.cold);
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.msg.len > 0) return;
        self.msg = msgfmt.clipRender(&self.buf, fmt, args);
    }
};

/// The label for an evaluation error, or the builtin's own account of it when it left
/// one (`eval.takeFailure`), e.g. `strptime: '31/02/2026' is not a date in '%d/%m/%Y'`.
pub fn failLabel(e: anyerror) []const u8 {
    return eval.takeFailure(e) orelse errLabel(e);
}

pub fn errLabel(e: anyerror) []const u8 {
    return switch (e) {
        error.CastFailed => "cast failed",
        error.DivByZero => "division by zero",
        error.TypeMismatch => "type mismatch",
        error.IntOverflow => "integer overflow — the value does not fit a 64-bit integer",
        error.JsonNotArray => "JSON_EACH needs a JSON array (got an object or a scalar)",
        error.InvalidJson => "invalid JSON — json_get and JSON_EACH need a JSON document, and the json_* array functions a JSON array",
        error.PatternTooComplex => "regular expression gave up: too much backtracking, or a group repeated more than about 500,000 times in one match — replace a nested quantifier like `(a+)+` with a flat one, and a repeated group with a class or a single quantified character (`(?:a|b)+` as `[ab]+`)",
        error.CsvHeaderMismatch => "a file in the folder has another header than the first — a folder read takes CSVs of one layout",
        error.InterpFailed => "a `${...}` interpolation failed",
        error.JoinBuildTooLarge => "join build side exceeds its cap — raise it with WITH (max_build = '8GB') on the join, filter the CTE, or flip the join",
        error.SpillCapExceeded => "spilling to disk passed the run's cap — raise it with --spill-cap, give operators more memory with --op-memory, or filter earlier",
        error.HttpBodyTooLarge => "an HTTP response body decoded past 256 MiB — ask the endpoint for smaller pages",
        error.StackExhausted => stack.message,
        error.CorruptSpill => "a spill file read back corrupt — the scratch directory was changed or the disk failed during the run",
        else => @errorName(e),
    };
}

/// `at` names the plan stage the operator was built from (`profile.keyOf`), 0 until
/// the planner stamps it, so a profile folds every chain built for one stage together.
pub const Stats = struct {
    ns: u64 = 0,
    rows: u64 = 0,
    calls: u64 = 0,
    at: u64 = 0,
};

pub const Unit = enum { count, bytes, ns };

/// A figure an operator knows beyond time and rows, read off its state once it has
/// run, for `EXPLAIN ANALYZE`: rows built, bytes held, spill depth. Chains' figures
/// add up, except one every chain reads the same of (`max`): a lane's join probes
/// the one index built before the lanes, and summing it counted it once per lane.
pub const Fact = struct {
    name: []const u8,
    value: u64,
    unit: Unit = .count,
    fold: enum { sum, max } = .sum,
};

pub const Op = union(enum) {
    scan: *Scan,
    filter: *Filter,
    project: *Project,
    limit: *Limit,
    distinct: *Distinct,
    sort: *Sort,
    window: *Window,
    aggregate: *Aggregate,
    top_n: *TopN,
    join: *Join,
    nl_join: *NLJoin,
    asof_join: *AsofJoin,
    explode: *Explode,
    union_: *Union,
    runtime_filter: *RuntimeFilter,
    lookup: *Lookup,

    pub fn stats(self: Op) *Stats {
        return switch (self) {
            inline else => |o| &o.stats,
        };
    }

    /// Gives `at` to this operator and every input below it not yet stamped: the
    /// operators one stage built (a join and the projection over it) share its name,
    /// and inputs other stages built keep theirs.
    pub fn stampNew(self: Op, at: u64) void {
        const st = self.stats();
        if (st.at != 0) return;
        st.at = at;
        switch (self) {
            .scan => {},
            .join => |j| {
                j.probe.stampNew(at);
                if (j.build) |b| b.stampNew(at);
            },
            .nl_join => |j| {
                j.probe.stampNew(at);
                if (j.build) |b| b.stampNew(at);
            },
            .asof_join => |j| {
                j.probe.stampNew(at);
                if (j.build) |b| b.stampNew(at);
            },
            .union_ => |u| for (u.children) |c| c.stampNew(at),
            inline else => |o| o.child.stampNew(at),
        }
    }

    /// What the operator can tell beyond `Stats`, written into `buf` (room for four).
    pub fn facts(self: Op, buf: []Fact) []const Fact {
        var n: usize = 0;
        switch (self) {
            .join => |j| {
                const fold: @FieldType(Fact, "fold") = if (j.build == null) .max else .sum;
                if (j.index) |ix| {
                    buf[0] = .{ .name = "build rows", .value = ix.rows(), .fold = fold };
                    buf[1] = .{ .name = "build size", .value = ix.build_batch.heapBytes(), .unit = .bytes, .fold = fold };
                    n = 2;
                }
                if (j.grace) |g| {
                    buf[n] = .{ .name = "spilled, partition levels", .value = @as(u64, g.deepest) + 1, .fold = .max };
                    n += 1;
                }
            },
            .asof_join => |j| if (j.index) |ix| {
                buf[0] = .{ .name = "build rows", .value = ix.keys.rows() };
                buf[1] = .{ .name = "build size", .value = ix.keys.build_batch.heapBytes(), .unit = .bytes };
                buf[2] = .{ .name = "key groups", .value = ix.groups() };
                n = 3;
            },
            .aggregate => |a| if (a.spilled > 0) {
                buf[0] = .{ .name = "spilled, partition levels", .value = a.spilled, .fold = .max };
                n = 1;
            },
            .distinct => |d| if (d.spilled > 0) {
                buf[0] = .{ .name = "spilled, partition levels", .value = d.spilled, .fold = .max };
                n = 1;
            },
            .sort => |s| if (s.runs > 0) {
                buf[0] = .{ .name = "sorted runs spilled", .value = s.runs };
                n = 1;
            },
            .filter => |f| if (f.memo.rows > 0) {
                buf[0] = .{ .name = "row tests answered by dictionary entry", .value = f.memo.rows };
                buf[1] = .{ .name = "dictionary entries tested", .value = f.memo.entries };
                n = 2;
            },
            .runtime_filter => |f| {
                const t = f.tally();
                buf[0] = .{ .name = "rows checked", .value = t.checked };
                buf[1] = .{ .name = "rows dropped", .value = t.dropped };
                n = 2;
                if (t.off > 0) {
                    buf[2] = .{ .name = "joins turned off, too few dropped", .value = t.off, .fold = .max };
                    n = 3;
                }
            },
            else => {},
        }
        return buf[0..n];
    }

    /// How the planner chose to run it, when it made a choice: which side of a join
    /// is held in memory, and on what estimates.
    pub fn note(self: Op) []const u8 {
        return switch (self) {
            .join => |j| j.note,
            .runtime_filter => |f| f.note,
            .nl_join => |j| if (j.range != null) "range join: the right side sorted by its bound" else "nested loop: every left row against every right row",
            else => "",
        };
    }

    /// What this one operator stands for, when its stage cannot say: a union's branch
    /// shares the stage of every other branch, the selects one query plans into share
    /// its position, and so do the filters its WHERE splits into as conjuncts move.
    pub fn label(self: Op) []const u8 {
        return switch (self) {
            .scan => |s| s.label,
            .union_ => |u| u.label,
            .project => |p| p.label,
            .filter => |f| f.label,
            else => "",
        };
    }

    /// Frees what spilling operators in this tree still hold (files, their mappings,
    /// their disk charge and memory) once the consumer is done pulling, whether the
    /// tree ran to its end or not. Idempotent.
    pub fn release(self: Op) void {
        switch (self) {
            .scan => {},
            .sort => |s| {
                s.release();
                s.child.release();
            },
            .window => |w| {
                w.release();
                w.child.release();
            },
            .join => |j| {
                j.release();
                j.probe.release();
                if (j.build) |b| b.release();
            },
            .nl_join => |j| {
                j.probe.release();
                if (j.build) |b| b.release();
            },
            .asof_join => |j| {
                j.release();
                j.probe.release();
                if (j.build) |b| b.release();
            },
            .union_ => |u| for (u.children) |c| c.release(),
            .distinct => |d| {
                d.release();
                d.child.release();
            },
            .aggregate => |g| {
                g.release();
                g.child.release();
            },
            .lookup => |l| {
                l.release();
                l.child.release();
            },
            inline else => |o| o.child.release(),
        }
    }

    /// Checks the abort flag on every call, as a source's pull does: an operator that
    /// makes many batches of one input batch (a CROSS JOIN pairs a probe batch with
    /// every build row) pulls from its source too rarely for that check alone. Checks
    /// the stack too, as each operator pulls through the one below it.
    pub fn next(self: Op, arena: std.mem.Allocator) anyerror!?Batch {
        if (driver.aborting()) return error.Aborted;
        if (stack.exhausted()) return error.StackExhausted;
        const st = self.stats();
        const t0 = std.time.Instant.now() catch {
            return self.nextInner(arena);
        };
        const r = try self.nextInner(arena);
        const t1 = std.time.Instant.now() catch return r;
        st.ns += t1.since(t0);
        st.calls += 1;
        if (r) |b| st.rows += b.len;
        return r;
    }

    /// Each operator's own `next` is kept out of line: inlined, every one of them would
    /// share this frame, and a plan as deep as a long chain of CTEs pays the largest
    /// operator's locals at each level of the pull.
    fn nextInner(self: Op, arena: std.mem.Allocator) anyerror!?Batch {
        return switch (self) {
            inline else => |o| @call(.never_inline, @TypeOf(o.*).next, .{ o, arena }),
        };
    }
};

pub const Union = struct {
    stats: Stats = .{},
    children: []const Op,
    idx: usize = 0,
    label: []const u8 = "",

    pub fn next(self: *Union, arena: std.mem.Allocator) anyerror!?Batch {
        while (self.idx < self.children.len) {
            if (try self.children[self.idx].next(arena)) |b| return b;
            self.idx += 1;
        }
        return null;
    }
};

pub const Stage = union(enum) {
    filter: *Filter,
    project: *Project,
    explode: *Explode,

    pub fn apply(self: Stage, arena: std.mem.Allocator, b: Batch) anyerror!Batch {
        return switch (self) {
            .filter => |f| f.transform(arena, b),
            .project => |p| p.transform(arena, b),
            .explode => |e| e.transform(arena, b),
        };
    }

    /// The operator the stage is, its chain below it.
    pub fn asOp(self: Stage) Op {
        return switch (self) {
            .filter => |f| .{ .filter = f },
            .project => |p| .{ .project = p },
            .explode => |e| .{ .explode = e },
        };
    }
};

pub const Linear = struct { src: driver.Source, stages: []const Stage };

/// Decompose a map-only pipeline (scan, then filter/project/explode) into a source
/// and ordered stages for the parallel driver; null for anything else.
pub fn linearize(arena: std.mem.Allocator, top: Op) !?Linear {
    var rev = std.array_list.Managed(Stage).init(arena);
    var cur = top;
    while (true) {
        switch (cur) {
            .scan => |s| {
                const stages = try arena.alloc(Stage, rev.items.len);
                for (rev.items, 0..) |st, i| stages[rev.items.len - 1 - i] = st;
                return Linear{ .src = s.src, .stages = stages };
            },
            .filter => |f| {
                try rev.append(.{ .filter = f });
                cur = f.child;
            },
            .project => |p| {
                try rev.append(.{ .project = p });
                cur = p.child;
            },
            .explode => |e| {
                try rev.append(.{ .explode = e });
                cur = e.child;
            },
            else => return null,
        }
    }
}

pub const Explode = @import("op/explode.zig").Explode;
pub const Lookup = @import("op/lookup.zig").Lookup;
pub const Window = @import("op/window.zig").Window;
pub const Distinct = @import("op/distinct.zig").Distinct;
pub const Sort = @import("op/sort.zig").Sort;
pub const SortShared = @import("op/sort.zig").Shared;
pub const SortPart = @import("op/sort.zig").Part;
pub const TopN = @import("op/topn.zig").TopN;
pub const keyOrder = @import("op/sort.zig").keyOrder;
pub const Aggregate = @import("op/aggregate.zig").Aggregate;
pub var join_build_byte_cap: usize = @min(4 << 30, std.math.maxInt(usize) / 2);
pub const KeyClass = @import("op/join.zig").KeyClass;
pub const JoinIndex = @import("op/join.zig").JoinIndex;
pub const Join = @import("op/join.zig").Join;
pub const notInTooLarge = @import("op/join.zig").notInTooLarge;
pub const NLJoin = @import("op/nljoin.zig").NLJoin;
pub const AsofJoin = @import("op/asof.zig").AsofJoin;
pub const RuntimeFilter = @import("op/runtime_filter.zig").RuntimeFilter;
pub const FilterTrial = @import("op/runtime_filter.zig").Trial;
pub const nlRangeOf = @import("op/nljoin.zig").rangeOf;
pub const KeyValues = @import("op/keyset.zig").KeyValues;
pub const KeyPush = @import("op/keyset.zig").KeyPush;
pub const collectKeys = @import("op/keyset.zig").collect;
pub const default_prefetch_rows = @import("op/join.zig").default_prefetch_rows;
pub const default_prefetch_bytes = @import("op/join.zig").default_prefetch_bytes;
pub const default_push_cap = @import("op/join.zig").default_push_cap;

pub const Request = struct {
    purpose: Purpose,
    label: []const u8,
    text: []const u8,
    ns: u64 = 0,
    open_ns: u64 = 0,
    rows: u64 = 0,
    calls: u64 = 0,
    claimed: bool = false,
    parent: ?*Request = null,
    pages: u64 = 0,

    pub const Purpose = enum {
        read,
        probe,
        discovery,
        lookup,
        list,
        replay,
        log_read,
        footer,
        stat,
        download,
        login,
        /// Catalog answers a session kept from an earlier run, used instead of asking.
        cached,

        /// The node's name when it is no scan of a source's rows: work on a store.
        pub fn verb(self: Purpose) ?[]const u8 {
            return switch (self) {
                .read, .probe, .discovery, .lookup => null,
                .list => "list",
                .replay => "log replay",
                .log_read => "log read",
                .footer => "footer",
                .stat => "stat",
                .download => "download",
                .login => "login",
                .cached => "catalog cache",
            };
        }

        /// What a store operation's count counts.
        pub fn word(self: Purpose) []const u8 {
            return switch (self) {
                .list => "entries",
                .replay => "live files",
                .log_read, .footer => "reads",
                .download => "files",
                .cached => "answers",
                else => "calls",
            };
        }

        /// Whether calls of this kind under one parent are one node: a folder's
        /// thousand footers read as a count, not a thousand lines.
        pub fn merges(self: Purpose) bool {
            return switch (self) {
                .log_read, .footer, .stat => true,
                else => false,
            };
        }
    };
};

/// `as` is the schema its batches go on under, for a source that ends before what
/// keeps them: a lane's file reader closes with the lane, and a batch names its
/// schema by pointer. Columns past it (the split key a key range's query brings back)
/// end here.
pub const Scan = struct {
    stats: Stats = .{},
    src: driver.Source,
    as: ?*const types.Schema = null,
    request: ?*Request = null,
    label: []const u8 = "",

    pub fn next(self: *Scan, arena: std.mem.Allocator) anyerror!?Batch {
        var b = (try self.src.next(arena)) orelse return null;
        if (self.as) |s| {
            std.debug.assert(s.fields.len <= b.columns.len);
            b.columns = b.columns[0..s.fields.len];
            b.schema = s;
        }
        return b;
    }
};

/// `memo` keeps the answers of conjuncts tested per dictionary entry across the
/// batches `next` pulls (`dict_filter`); `transform` runs on threads that share the
/// filter, so it keeps none.
pub const Filter = struct {
    stats: Stats = .{},
    child: Op,
    pred: *const ast.Expr,
    err: ?*ErrCtx = null,
    back: std.mem.Allocator,
    scratch: ?std.heap.ArenaAllocator = null,
    label: []const u8 = "",
    memo: dict_filter.Memo = .{},
    /// On a lane, which columns it may hand on undecoded (`runtime/lanes/later.zig`), its
    /// rows then lasting only until it is asked for more.
    leave: ?[]const bool = null,

    pub fn next(self: *Filter, arena: std.mem.Allocator) anyerror!?Batch {
        if (self.scratch == null) self.scratch = std.heap.ArenaAllocator.init(self.back);
        while (true) {
            _ = self.scratch.?.reset(.retain_capacity);
            const b = (try self.child.next(self.scratch.?.allocator())) orelse return null;
            if (b.len == 0) continue;
            const out = try self.filterInto(arena, self.scratch.?.allocator(), b, &self.memo);
            if (out.len > 0) return out;
        }
    }

    pub fn transform(self: *Filter, arena: std.mem.Allocator, b: Batch) anyerror!Batch {
        return self.filterInto(arena, null, b, null);
    }

    /// With no `scratch`, the batch and the evaluation live in `out`, so a batch that
    /// keeps every row passes through uncopied.
    fn filterInto(self: *Filter, out: std.mem.Allocator, scratch: ?std.mem.Allocator, b: Batch, memo: ?*dict_filter.Memo) anyerror!Batch {
        return applyFilter(out, scratch, b, self.pred, memo, self.back, if (scratch == null) null else self.leave) catch |e| {
            const own = self.pred.* == .call and std.mem.startsWith(u8, self.pred.call.name, "__change_");
            if (self.err) |ec| if (own) ec.set("{s}", .{failLabel(e)}) else ec.set("{s}: in filter predicate", .{failLabel(e)});
            return e;
        };
    }
};

pub const Project = struct {
    stats: Stats = .{},
    child: Op,
    cols: []const Col,
    out_schema: *const types.Schema,
    err: ?*ErrCtx = null,
    label: []const u8 = "",

    pub const Col = struct {
        source: union(enum) { passthrough: usize, expr: *const ast.Expr },
        ty: types.Type,
    };

    pub fn next(self: *Project, arena: std.mem.Allocator) anyerror!?Batch {
        const b = (try self.child.next(arena)) orelse return null;
        return try self.transform(arena, b);
    }

    pub fn transform(self: *Project, arena: std.mem.Allocator, b: Batch) anyerror!Batch {
        const outcols = try arena.alloc(column.Column, self.cols.len);
        for (self.cols, 0..) |c, i| {
            outcols[i] = switch (c.source) {
                .passthrough => |idx| b.columns[idx],
                .expr => |e| eval.evalColumn(arena, e, b, c.ty) catch |err| {
                    const name = self.out_schema.fields[i].name;
                    if (self.err) |ec| {
                        var lb: [320]u8 = undefined;
                        const label = msgfmt.clipPrint(&lb, "{s}", .{failLabel(err)});
                        var rb: [200]u8 = undefined;
                        const at = failedRow(arena, e, b, &rb);
                        if (name.len > 0 and name[0] == 0) ec.set("{s}{s}", .{ label, at }) else ec.set("{s}: computing column `{s}` in select{s}", .{ label, name, at });
                    }
                    return err;
                },
            };
        }
        return Batch{ .schema = self.out_schema, .columns = outcols, .len = b.len };
    }
};

/// `, at the row n = 2, rec = '…'`: the first row of `b` that `e` fails on, found by
/// evaluating it row by row, shown by its first few columns (a record reader's are
/// its number and text), in `buf`; empty when no row fails alone. A failure the
/// search meets is dropped, as the caller already took the first one's account.
fn failedRow(arena: std.mem.Allocator, e: *const ast.Expr, b: Batch, buf: []u8) []const u8 {
    @branchHint(.cold);
    const row = for (0..b.len) |r| {
        _ = eval.evalRow(arena, e, b, r) catch |x| {
            _ = eval.takeFailure(x);
            break r;
        };
    } else return "";
    var w = std.Io.Writer.fixed(buf);
    w.writeAll(", at the row ") catch return "";
    var shown: usize = 0;
    for (b.schema.fields, b.columns) |f, *col| {
        if (shown == 3) break;
        if (f.name.len == 0 or f.name[0] == 0) continue;
        const v = col.getValue(row);
        const text = if (v.isNull()) "NULL" else eval.valueToString(arena, v) catch continue;
        const quote = v == .string;
        w.print("{s}{s} = {s}{s}{s}", .{ if (shown > 0) ", " else "", f.name, if (quote) "'" else "", text[0..@min(text.len, 40)], if (quote) "'" else "" }) catch break;
        shown += 1;
    }
    if (shown == 0) return "";
    return w.buffered();
}

pub const Limit = struct {
    stats: Stats = .{},
    child: Op,
    remaining: u64,
    to_skip: u64,

    pub fn next(self: *Limit, arena: std.mem.Allocator) anyerror!?Batch {
        while (true) {
            if (self.remaining == 0) return null;
            const b = (try self.child.next(arena)) orelse return null;

            var start: usize = 0;
            if (self.to_skip > 0) {
                if (self.to_skip >= b.len) {
                    self.to_skip -= b.len;
                    continue;
                }
                start = @intCast(self.to_skip);
                self.to_skip = 0;
            }
            var take = b.len - start;
            if (take > self.remaining) take = @intCast(self.remaining);
            self.remaining -= take;
            if (start == 0 and take == b.len) return b;
            return try sliceBatch(arena, b, start, take);
        }
    }
};

/// The rows of `b` for which `pred` is true. A conjunction is evaluated a conjunct at
/// a time, in the written order, each over the rows no conjunct before it found
/// false: once fewer than half remain the batch is narrowed (in `scratch`), so a
/// selective conjunct spares the rest most of the batch. A row an earlier conjunct
/// found null stays in until the end, as `NULL AND x` still evaluates `x` in the row
/// evaluator, then is dropped with the false ones. A conjunct evaluated over rows
/// already found false (the batch not narrowed) that fails is evaluated again over
/// the others only, so an error comes from exactly the rows the row evaluator's
/// short-circuit reaches. A conjunct over one dictionary-coded column is answered
/// per entry (`dict_filter`), and a column the read handed on as codes that the
/// predicate reads leaves spelled out (`spellRead`).
fn applyFilter(arena: std.mem.Allocator, scratch_opt: ?std.mem.Allocator, b: Batch, pred: *const ast.Expr, memo: ?*dict_filter.Memo, back: std.mem.Allocator, leave: ?[]const bool) anyerror!Batch {
    const scratch = scratch_opt orelse arena;
    var conj = std.array_list.Managed(*const ast.Expr).init(scratch);
    try ast.splitAnd(*const ast.Expr, pred, &conj);
    var cur = b;
    var m = Mask{};
    for (conj.items, 0..) |c, ci| {
        const col = (try dict_filter.tested(scratch, c, cur, memo, back, ci, conj.items.len)) orelse
            (eval.evalColumn(scratch, c, cur, types.Type.init(.bool)) catch |e| blk: {
                if (m.alive == null or m.live == cur.len or e == error.OutOfMemory) return e;
                cur = try m.narrow(scratch, cur);
                break :blk try eval.evalColumn(scratch, c, cur, types.Type.init(.bool));
            });
        try m.add(scratch, col, cur.len);
        if (m.live == 0) break;
        if (ci + 1 < conj.items.len and m.live * 2 < cur.len) cur = try m.narrow(scratch, cur);
    }
    const kept = try m.finish(scratch, cur.len);
    if (leave) |lv| if (kept > 0) return spellRead(arena, try picker.gather(arena, cur, m.alive, kept, lv), pred, true);
    if (m.alive) |k| if (kept < cur.len) return spellRead(arena, try gatherBatch(arena, cur, k, kept), pred, true);
    if (scratch_opt == null) return spellRead(arena, cur, pred, false);
    const outcols = try arena.alloc(column.Column, cur.columns.len);
    for (cur.columns, outcols) |c, *o| o.* = try column.copy(arena, c);
    return spellRead(arena, Batch{ .schema = b.schema, .columns = outcols, .len = cur.len }, pred, true);
}

/// `out` with each column the read handed on as codes alone and `pred` reads
/// written out, as the read would have handed it on and the filter left it: after a
/// gather or copy (`gathered`) its dictionary view carried only when small, else
/// kept as it was. A column no conjunct reads, or one whose read proved nothing
/// after takes its text (`keep_codes`), stays codes.
fn spellRead(arena: std.mem.Allocator, out: Batch, pred: *const ast.Expr, gathered: bool) !Batch {
    for (out.columns) |c| {
        if (c.codes_only) break;
    } else return out;
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(pred, &refs);
    const cols = try arena.dupe(column.Column, out.columns);
    for (refs.items) |q| {
        const i = fieldIndex(out.schema.*, q) orelse continue;
        if (!cols[i].codes_only or cols[i].keep_codes) continue;
        cols[i] = if (gathered) try column.spellSelected(arena, cols[i]) else try column.spell(arena, cols[i]);
    }
    return .{ .schema = out.schema, .columns = cols, .len = out.len };
}

/// A WHERE's progress over the current rows: `alive` marks the rows no conjunct has
/// found false (null when all are), `nul` those some conjunct found null, `live`
/// counts `alive`.
const Mask = struct {
    alive: ?[]bool = null,
    nul: ?[]bool = null,
    live: usize = std.math.maxInt(usize),

    fn add(self: *Mask, scratch: std.mem.Allocator, col: column.Column, n: usize) !void {
        const d = col.data.b;
        const fresh = self.alive == null;
        const alive = self.alive orelse try scratch.alloc(bool, n);
        var k: usize = 0;
        if (col.validity.allSet(n)) {
            if (fresh) {
                for (alive, d[0..n]) |*o, x| {
                    o.* = x;
                    k += @intFromBool(x);
                }
            } else for (alive, d[0..n]) |*o, x| {
                o.* = o.* and x;
                k += @intFromBool(o.*);
            }
        } else {
            const nul = self.nul orelse blk: {
                const z = try scratch.alloc(bool, n);
                @memset(z, false);
                break :blk z;
            };
            for (alive, nul, 0..) |*o, *u, i| {
                const valid = col.validity.get(i);
                o.* = (fresh or o.*) and (d[i] or !valid);
                u.* = u.* or !valid;
                k += @intFromBool(o.*);
            }
            self.nul = nul;
        }
        self.alive = alive;
        self.live = k;
    }

    /// `cur`'s alive rows, and the null marks narrowed along.
    fn narrow(self: *Mask, scratch: std.mem.Allocator, cur: Batch) !Batch {
        const alive = self.alive.?;
        const out = try gatherBatch(scratch, cur, alive, self.live);
        if (self.nul) |u| {
            const nu = try scratch.alloc(bool, self.live);
            var w: usize = 0;
            for (alive, u) |a, x| if (a) {
                nu[w] = x;
                w += 1;
            };
            self.nul = nu;
        }
        self.alive = null;
        return out;
    }

    /// The rows every conjunct found true: `alive` without the null ones; their count.
    fn finish(self: *Mask, scratch: std.mem.Allocator, n: usize) !usize {
        const u = self.nul orelse return if (self.alive == null) n else self.live;
        const alive = self.alive orelse blk: {
            const all = try scratch.alloc(bool, n);
            @memset(all, true);
            self.alive = all;
            break :blk all;
        };
        var k: usize = 0;
        for (alive, u) |*a, x| {
            a.* = a.* and !x;
            k += @intFromBool(a.*);
        }
        return k;
    }
};

/// The rows `keep` marks, every column gathered by one selection worked out once.
fn gatherBatch(arena: std.mem.Allocator, b: Batch, keep: []const bool, kept: usize) !Batch {
    const outcols = try arena.alloc(column.Column, b.columns.len);
    try column.gatherColumns(arena, b.columns, outcols, keep, kept);
    return Batch{ .schema = b.schema, .columns = outcols, .len = kept };
}

pub fn sliceBatch(arena: std.mem.Allocator, b: Batch, start: usize, take: usize) anyerror!Batch {
    const outcols = try arena.alloc(column.Column, b.columns.len);
    for (b.columns, outcols) |c, *o| o.* = try column.slice(arena, c, start, take);
    return Batch{ .schema = b.schema, .columns = outcols, .len = take };
}

const testing = std.testing;

test "limit skips offset rows across batch boundaries and stops at count" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const batches = [_]Batch{
        try intBatch(a, &int_schema, &.{ 1, 2, 3 }),
        try intBatch(a, &int_schema, &.{ 4, 5, 6 }),
        try intBatch(a, &int_schema, &.{ 7, 8, 9 }),
    };
    var ts = TestSource{ .schema_ = int_schema, .batches = &batches };
    var scan = Scan{ .src = ts.src() };
    var lim = Limit{ .child = .{ .scan = &scan }, .remaining = 3, .to_skip = 4 };
    try testing.expectEqualDeep(@as([]const ?i64, &.{ 5, 6, 7 }), try drainInts(a, .{ .limit = &lim }));
    try testing.expectEqual(@as(usize, 3), ts.idx);

    var ts2 = TestSource{ .schema_ = int_schema, .batches = &batches };
    var scan2 = Scan{ .src = ts2.src() };
    var lim2 = Limit{ .child = .{ .scan = &scan2 }, .remaining = 3, .to_skip = 1 };
    try testing.expectEqualDeep(@as([]const ?i64, &.{ 2, 3, 4 }), try drainInts(a, .{ .limit = &lim2 }));
    try testing.expectEqual(@as(usize, 2), ts2.idx);
    try testing.expect((try lim2.next(a)) == null);
    try testing.expectEqual(@as(usize, 2), ts2.idx);
}

test "filter keeps only known-true rows: null predicate drops the row (3VL)" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const batches = [_]Batch{try intBatch(a, &int_schema, &.{ 1, null, 5, 3, 2 })};
    var ts = TestSource{ .schema_ = int_schema, .batches = &batches };
    var scan = Scan{ .src = ts.src() };

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var two = ast.Expr{ .int_lit = 2 };
    var pred = ast.Expr{ .binary = .{ .op = .gt, .l = &fx, .r = &two } };
    var flt = Filter{ .child = .{ .scan = &scan }, .pred = &pred, .back = a };
    try testing.expectEqualDeep(@as([]const ?i64, &.{ 5, 3 }), try drainInts(a, .{ .filter = &flt }));
}

test "a filter stage that keeps every row passes its batch through; one that drops rows gathers" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const b = try intBatch(a, &int_schema, &.{ 4, 5, 3 });
    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var two = ast.Expr{ .int_lit = 2 };
    var pred = ast.Expr{ .binary = .{ .op = .gt, .l = &fx, .r = &two } };
    var flt = Filter{ .child = undefined, .pred = &pred, .back = a };
    const kept = try flt.transform(a, b);
    try testing.expectEqual(b.columns.ptr, kept.columns.ptr);
    try testing.expectEqual(@as(usize, 3), kept.len);

    var four = ast.Expr{ .int_lit = 4 };
    var some = ast.Expr{ .binary = .{ .op = .gt, .l = &fx, .r = &four } };
    flt.pred = &some;
    const cut = try flt.transform(a, b);
    try testing.expectEqual(@as(usize, 1), cut.len);
    try testing.expectEqual(@as(i64, 5), cut.columns[0].data.i64[0]);
}

test "filter scratch is backed by the plan arena, so it dies with the plan" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const batches = [_]Batch{try intBatch(a, &int_schema, &.{ 1, 5, 3 })};
    var ts = TestSource{ .schema_ = int_schema, .batches = &batches };
    var scan = Scan{ .src = ts.src() };

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var two = ast.Expr{ .int_lit = 2 };
    var pred = ast.Expr{ .binary = .{ .op = .gt, .l = &fx, .r = &two } };
    var flt = Filter{ .child = .{ .scan = &scan }, .pred = &pred, .back = a };
    _ = try drainInts(a, .{ .filter = &flt });

    const child = flt.scratch.?.child_allocator;
    try testing.expectEqual(a.ptr, child.ptr);
    try testing.expectEqual(a.vtable, child.vtable);
}

test "filter surfaces eval errors through ErrCtx; first error wins" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const batches = [_]Batch{try intBatch(a, &int_schema, &.{1})};
    var ts = TestSource{ .schema_ = int_schema, .batches = &batches };
    var scan = Scan{ .src = ts.src() };

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var zero = ast.Expr{ .int_lit = 0 };
    var one = ast.Expr{ .int_lit = 1 };
    var div = ast.Expr{ .binary = .{ .op = .div, .l = &fx, .r = &zero } };
    var pred = ast.Expr{ .binary = .{ .op = .gt, .l = &div, .r = &one } };

    var ec = ErrCtx{};
    var flt = Filter{ .child = .{ .scan = &scan }, .pred = &pred, .err = &ec, .back = a };
    const top = Op{ .filter = &flt };
    try testing.expectError(error.DivByZero, top.next(a));
    try testing.expectEqualStrings("division by zero: in filter predicate", ec.msg);
    ec.set("later error", .{});
    try testing.expectEqualStrings("division by zero: in filter predicate", ec.msg);
}

test "project passes columns through and computes expressions with null propagation" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const batches = [_]Batch{try intBatch(a, &int_schema, &.{ 10, null })};
    var ts = TestSource{ .schema_ = int_schema, .batches = &batches };
    var scan = Scan{ .src = ts.src() };

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var one = ast.Expr{ .int_lit = 1 };
    var plus = ast.Expr{ .binary = .{ .op = .add, .l = &fx, .r = &one } };
    const out_schema = types.Schema{ .fields = &.{
        .{ .name = "x", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "y", .ty = types.Type.init(.int).asNullable() },
    } };
    const pcols = [_]Project.Col{
        .{ .source = .{ .passthrough = 0 }, .ty = types.Type.init(.int).asNullable() },
        .{ .source = .{ .expr = &plus }, .ty = types.Type.init(.int).asNullable() },
    };
    var proj = Project{ .child = .{ .scan = &scan }, .cols = &pcols, .out_schema = &out_schema };

    const b = (try proj.next(a)).?;
    try testing.expectEqual(@as(usize, 2), b.len);
    try testing.expectEqual(@as(i64, 10), b.columns[0].getValue(0).int);
    try testing.expectEqual(@as(i64, 11), b.columns[1].getValue(0).int);
    try testing.expect(b.columns[0].getValue(1).isNull());
    try testing.expect(b.columns[1].getValue(1).isNull());
}

test "union drains children in order, skipping empty ones" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const b1 = [_]Batch{try intBatch(a, &int_schema, &.{ 1, 2 })};
    const b3 = [_]Batch{try intBatch(a, &int_schema, &.{3})};
    var ts1 = TestSource{ .schema_ = int_schema, .batches = &b1 };
    var ts2 = TestSource{ .schema_ = int_schema, .batches = &.{} };
    var ts3 = TestSource{ .schema_ = int_schema, .batches = &b3 };
    var s1 = Scan{ .src = ts1.src() };
    var s2 = Scan{ .src = ts2.src() };
    var s3 = Scan{ .src = ts3.src() };
    const children = [_]Op{ .{ .scan = &s1 }, .{ .scan = &s2 }, .{ .scan = &s3 } };
    var un = Union{ .children = &children };
    try testing.expectEqualDeep(@as([]const ?i64, &.{ 1, 2, 3 }), try drainInts(a, .{ .union_ = &un }));
}

test {
    _ = @import("op/aggregate.zig");
    _ = @import("op/distinct.zig");
    _ = @import("op/explode.zig");
    _ = @import("op/lookup.zig");
    _ = @import("op/join.zig");
    _ = @import("op/keyset.zig");
    _ = @import("op/bloom.zig");
    _ = @import("op/runtime_filter.zig");
    _ = @import("op/dict_filter.zig");
    _ = @import("op/nljoin.zig");
    _ = @import("op/asof.zig");
    _ = @import("op/sort.zig");
    _ = @import("op/topk.zig");
    _ = @import("op/topn.zig");
    _ = @import("op/window.zig");
    _ = @import("op/testing_util.zig");
    _ = @import("spill.zig");
    _ = @import("space.zig");
}
