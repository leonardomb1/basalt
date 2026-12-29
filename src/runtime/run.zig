//! Runtime entry: parse-tree to execution. `run` walks the statements; each
//! pipeline is planned (plan.zig), resolved to sources/sinks (connect.zig), and
//! either fanned out (lanes.zig) or driven serially here.
//!
//! Statement order is scope order. Expression LETs are folded once before anything
//! runs (a LET nested in a branch is refused rather than missed); a query LET runs
//! in statement order, and a `WITH` is registered where it stands, so two
//! statements may reuse a CTE name and each sees its own (registering all up front
//! once made the last win for both). A `for` body's bindings are scoped to the
//! body and restored after each row. Sources are closed on every way out: they own
//! sockets and gpa memory outside the plan arena. `EXPLAIN ANALYZE` runs at the run's
//! `-j`: every parallel path folds the chains its lanes build into one profile
//! (`exec/profile.zig`), so the plan prints whatever path the pipeline takes, with
//! the spread between lanes a serial run cannot show.
//!
//! Under `--format json` a LOAD run's stdout is the summary object and a SELECT
//! run's the NDJSON rows, never both; a SELECT's summary then goes to a JSON log
//! only. Statement `EXPLAIN` writes to stderr for the same reason, in one
//! `writeAll`: a `File.Writer` opened on stderr mid-run starts at position zero and
//! overwrote the logger's output when stderr was a regular file. Under Arrow
//! output the plan is a one-column result instead.
//!
//! `runOutputBody` prepares a pipeline in a fixed order, each step there because a
//! past bug lived in its absence: inline head bindings so the binding's WHERE
//! reaches the source (a SQL table read through a CTE used to be read whole);
//! refuse unreadable extensions as `check` does (a zip's COUNT(*) once answered
//! 46204); substitute `$param`s in filters before they become SQL; hoist filters
//! past joins so `serialWhere` sees them; carry `SPLIT BY ... JOBS n` from the sink
//! to the read's hints; narrow SQL reads to the needed columns. Then one
//! classification picks the lane shape: `runParquetLane`/`runCsvLane` switch
//! exhaustively over `LaneShape`, since two parallel if-chains drifting apart
//! caused both 0.5.8 lane bugs. Whole-aggregate and top-N descent to a SQL source
//! win over splitting (one small result beats N range queries shipping raw rows);
//! an aggregate that cannot descend is logged, being the costliest silent
//! behaviour the engine has. In the serial driver the ping-pong arenas are
//! declared before the `PipelinedSink` so its `shutdown` defer runs first: the
//! reverse freed the arenas while the writer still serialised from them.
//!
//! The statements run here; an output pipeline's execution is `run/output.zig`,
//! EXPLAIN `run/explain.zig`, and PARAM/LET binding `run/params.zig`. Each run
//! spills into a `Scratch` of its own (`scratch.zig`), handed to operators as
//! `env.space` with `env.op_memory`, and removed when the run ends.
//!
//! A table LET runs where it stands and is held until the run ends (`held.zig`),
//! or in a session's store until the session lets it go; `t` is then a binding that
//! reads the held rows, which a CTE of the name replaces for its statement alone:
//! as each statement ends, the table LETs' bindings are put back.

const ice_catalog = @import("../format/lake/iceberg_catalog.zig");
const std = @import("std");
const scope = @import("../lang/scope.zig");
const builtins = @import("../exec/builtins.zig");
const pagecache = @import("../exec/pagecache.zig");
const msgfmt = @import("../base/msgfmt.zig");
const ast = @import("../lang/ast.zig");
const expand = @import("../lang/expand.zig");
const ftp = @import("../store/ftp.zig");
const types = @import("../lang/types.zig");
const op = @import("../exec/op.zig");
const csv = @import("../format/csv.zig");
const arrow = @import("../format/arrow/write.zig");
const eval = @import("../exec/eval.zig");
const driver = @import("../exec/driver.zig");
const analyze = @import("analyze.zig");
const lake = @import("../format/lake/table.zig");
const obs = @import("../exec/obs.zig");
const placed = @import("run/placed.zig");
const Value = @import("../exec/value.zig").Value;

pub const aborting = @import("env.zig").aborting;
pub const Diag = @import("env.zig").Diag;
const Env = @import("env.zig").Env;
pub const errLabel = @import("env.zig").errLabel;
pub const failLabel = op.failLabel;
pub const isTransient = @import("env.zig").isTransient;
pub const ItemOutcome = @import("env.zig").ItemOutcome;
pub const LogConfig = @import("env.zig").LogConfig;
const LoopRow = @import("env.zig").LoopRow;
const mkLit = @import("env.zig").mkLit;
const no_loop_vars = @import("env.zig").no_loop_vars;
pub const OutcomeSink = @import("env.zig").OutcomeSink;
pub const ParamArg = @import("env.zig").ParamArg;
const aErr = @import("env.zig").aErr;
const planErr = @import("env.zig").planErr;
pub const requestAbort = @import("env.zig").requestAbort;
pub const resetAbort = @import("env.zig").resetAbort;
pub const RunOptions = @import("env.zig").RunOptions;
const setMsg = @import("env.zig").setMsg;
pub const Stats = @import("env.zig").Stats;
pub const StdoutFormat = @import("env.zig").StdoutFormat;
pub const ResultDone = @import("env.zig").ResultDone;
pub const ResultHook = @import("env.zig").ResultHook;
pub const LetHook = @import("env.zig").LetHook;
pub const LoadDone = @import("env.zig").LoadDone;
pub const LoadHook = @import("env.zig").LoadHook;
pub const ChangeDone = @import("env.zig").ChangeDone;
pub const ChangeHook = @import("env.zig").ChangeHook;
pub const ResultInfo = arrow.ResultInfo;
pub const CatalogCache = @import("env.zig").CatalogCache;
pub const ConnPool = @import("connect/pool.zig").Pool;
pub const session_idle_ms = @import("connect/pool.zig").session_idle_ms;
pub const ScanCache = env_mod.ScanCache;
pub const SummaryMode = @import("env.zig").SummaryMode;
pub const terminate = @import("env.zig").terminate;

const guardFileFormat = @import("connect.zig").guardFileFormat;
const registerSftp = @import("connect.zig").registerSftp;
const registerFtp = @import("connect.zig").registerFtp;
const registerAzure = @import("connect.zig").registerAzure;
const registerIceberg = @import("connect.zig").registerIceberg;
const registerSmb = @import("connect.zig").registerSmb;
const openSink = @import("connect.zig").openSink;
const SinkGuard = @import("../exec/guard.zig").SinkGuard;
const env_mod = @import("env.zig");

const buildPipeline = @import("plan.zig").buildPipeline;

const buildScriptScope = @import("script.zig").buildScriptScope;
const bindConnection = @import("script.zig").bindConnection;
const renderBound = @import("script.zig").renderBound;
const renderScriptScope = @import("script.zig").renderScriptScope;
const runCall = @import("script.zig").runCall;
const runForEach = @import("script.zig").runForEach;
const renderForSource = @import("script.zig").renderForSource;
const runPrint = @import("script.zig").runPrint;
const runThrow = @import("script.zig").runThrow;
const runEarlyThrows = @import("script.zig").runEarlyThrows;

const Scratch = @import("scratch.zig").Scratch;
const TableStore = @import("held.zig").TableStore;
const HeldTable = @import("held.zig").HeldTable;

/// `gpa` must be thread-safe: the pipelined writer, lanes and parallel operators
/// allocate from it alongside the reading thread, so an `ArenaAllocator` will not do.
pub fn run(gpa: std.mem.Allocator, raw_program: ast.Program, opts_in: RunOptions, diag: *Diag) !Stats {
    driver.installRangedOpener(@import("../format/bytes.zig").openRanged);
    var opts = opts_in;
    pagecache.setCap(opts.op_memory);
    ftp.beginRun();
    defer {
        if (diag.msg.len > 0) {
            var tmp: [diag.buf.len]u8 = undefined;
            const m = ftp.unlocalize(&tmp, diag.msg);
            var shown_buf: [diag.buf.len]u8 = undefined;
            const shown = scope.unmangleInto(&shown_buf, m);
            @memcpy(diag.buf[0..shown.len], shown);
            diag.msg = diag.buf[0..shown.len];
        }
        ftp.endRun();
    }
    var scratch = Scratch.init(gpa, opts.spill_dir, opts.spill_cap);
    defer scratch.deinit();

    var plan_arena = std.heap.ArenaAllocator.init(gpa);
    defer plan_arena.deinit();
    const arena = plan_arena.allocator();
    if (raw_program.modular) {
        const bound = try arena.alloc(ParamArg, opts.params.len);
        for (opts.params, bound) |kv, *b| b.* = .{ .key = raw_program.inputName(kv.key) orelse kv.key, .val = kv.val };
        opts.params = bound;
    }

    var own_tables = TableStore.forRun(gpa, scratch.space());
    defer own_tables.deinit();
    const table_store = opts.table_store orelse &own_tables;

    var tables = lake.Memo.init(gpa);
    defer tables.deinit();
    try checkFirst(gpa, raw_program, opts, &tables, table_store, diag);
    tables.running = true;

    var expand_msg: []const u8 = "";
    const json_args = try arena.alloc(expand.JsonArg, opts.params.len);
    for (opts.params, json_args) |kv, *ja| ja.* = .{ .name = kv.key, .text = kv.val };
    var expand_at: ?ast.Pos = null;
    const program = expand.expandProgramAt(arena, raw_program, json_args, &expand_msg, &expand_at, builtins.isBuiltin) catch |e| switch (e) {
        error.OutOfMemory => return e,
        error.ExpandFailed => {
            const err = planErr(diag, expand_msg);
            diag.pos = expand_at;
            return err;
        },
    };

    if (program.stmts.len == 0 or program.stmts[0] != .kind)
        return planErr(diag, "internal error: the parsed program has no kind statement");
    var params = std.StringHashMap(Value).init(arena);
    try resolveParams(arena, program, opts.params, &params, diag);
    var params_expr = std.StringHashMap(*const ast.Expr).init(arena);
    var pit = params.iterator();
    while (pit.next()) |kv| try params_expr.put(kv.key_ptr.*, try mkLit(arena, kv.value_ptr.*));
    try resolveLets(arena, program, opts.held, &params, &params_expr, diag);
    if (opts.on_let) |h| for (program.stmts) |s| {
        if (s == .let_const and s.let_const.expr != null)
            if (params.get(s.let_const.name)) |v| h.f(h.ctx, s.let_const.name, v);
    };

    var json_params = std.StringHashMap(std.json.Value).init(arena);
    for (program.stmts) |s| {
        if (s != .param or !s.param.is_json) continue;
        const name = s.param.name;
        var text: ?[]const u8 = if (s.param.default) |d| (if (d.* == .str_lit) d.str_lit else null) else null;
        for (opts.params) |kv| if (std.mem.eql(u8, kv.key, name)) {
            text = kv.val;
        };
        const t = text orelse {
            try json_params.put(name, .null);
            continue;
        };
        if (std.json.parseFromSliceLeaky(std.json.Value, arena, t, .{})) |jv| {
            try json_params.put(name, jv);
        } else |_| return planErr(diag, try msgfmt.allocPrint(arena, "param `{s}`: value is not valid JSON", .{name}));
    }

    var bindings = std.StringHashMap(ast.Pipeline).init(arena);
    var connections = std.StringHashMap(ast.Connection).init(arena);
    var fns = std.StringHashMap(ast.FnDecl).init(arena);
    var runnable: usize = 0;
    const conn_scope = try buildScriptScope(arena, &params);
    for (program.stmts[1..]) |s| switch (s) {
        .connection => |c| try connections.put(c.name, try bindConnection(arena, c, &params, conn_scope)),
        .func => |fd| try fns.put(fd.name, fd),
        .print, .binding => {},
        .output, .for_each, .match, .call, .explain, .refresh => runnable += 1,
        .param, .kind, .let_const, .let_table, .throw => {},
    };

    const run_id: u64 = @intCast(std.time.milliTimestamp());
    var logger = obs.Logger.init(run_id, opts.log.format, if (opts.log.quiet) .err else opts.log.level);
    logger.quiet = opts.log.quiet;
    for (raw_program.notes) |n| {
        const file = raw_program.fileOf(n.pos);
        logger.log(.warn, "{s}{s}{d}:{d}: {s}", .{ file orelse "", if (file != null) ":" else "", n.pos.line, n.pos.col, n.msg });
    }
    const t0 = std.time.milliTimestamp();
    var rows_read = obs.RowCounter.init(0);

    var errctx = op.ErrCtx{};
    errdefer if (errctx.msg.len > 0) {
        const at = diag.pos;
        setMsg(diag, errctx.msg);
        diag.pos = at;
    };

    var shared_arena = std.heap.ArenaAllocator.init(gpa);
    defer shared_arena.deinit();
    var shared = std.heap.ThreadSafeAllocator{ .child_allocator = shared_arena.allocator() };
    var own_pool = @import("connect/pool.zig").Pool.init(gpa);
    defer own_pool.deinit();
    var sources = std.array_list.Managed(driver.Source).init(arena);
    defer for (sources.items) |sc| sc.close();
    var env = Env{ .arena = arena, .shared = shared.allocator(), .gpa = gpa, .params = &params, .bindings = &bindings, .connections = &connections, .sources = &sources, .diag = diag, .log = &logger, .params_expr = &params_expr, .errctx = &errctx, .rows_read = &rows_read, .json_params = &json_params, .stdout_format = opts.stdout_format, .explain = opts.explain, .line_base = opts.line_base, .on_result = opts.on_result, .max_rows = opts.max_rows, .max_bytes = opts.max_bytes, .on_let = opts.on_let, .held = opts.held, .on_load = opts.on_load, .on_change = opts.on_change, .fns = &fns };

    var cit = connections.valueIterator();
    while (cit.next()) |c| {
        try registerSftp(&env, c.*);
        try registerSmb(&env, c.*);
        try registerFtp(&env, c.*);
        try registerAzure(&env, c.*);
        try registerIceberg(&env, c.*);
    }

    var batch_arena = std.heap.ArenaAllocator.init(gpa);
    defer batch_arena.deinit();

    env.tables = &tables;
    env.held_tables = table_store;
    env.own_tables = &own_tables;
    env.fresh_tables = opts.fresh_tables;
    env.space = scratch.space();
    env.op_memory = opts.op_memory;
    env.stdin_free = opts.stdin_free;
    var scan = driver.ScanTally{};
    env.scan = &scan;
    var loads = obs.LoadTally{};
    var own_catalog = env_mod.CatalogCache.init(gpa);
    defer own_catalog.deinit();
    const catalog = opts.catalog_cache orelse &own_catalog;
    env.catalog_cache = catalog;
    env.catalog_run = catalog.beginRun();
    defer catalog.endRun();
    env.conn_pool = opts.conn_pool orelse &own_pool;
    env.scan_cache = opts.scan_cache;
    env.loads = &loads;
    env.items = opts.items and (manyLoads(program.stmts[1..]) or opts.log.format == .json);

    var progress = obs.Progress{ .logger = &logger, .rows = &rows_read };
    if (opts.progress_hook) |h| {
        progress.mode = .hook;
        progress.hook = h;
        progress.start();
        env.progress = &progress;
    } else if (opts.progress) {
        progress.mode = if (opts.log.format == .json) .json else .line;
        progress.start();
        env.progress = &progress;
    }
    defer if (env.progress != null) progress.stop();

    env.script_scope = try buildScriptScope(arena, &params);
    try runEarlyThrows(&env, program.stmts[1..]);

    var stats = Stats{ .run_id = run_id };
    var lanes_used: usize = 1;
    var let_held = std.array_list.Managed([]const u8).init(arena);
    defer for (let_held.items) |name| {
        _ = env.materialized.remove(name);
    };
    defer if (opts.summary_out) |so| {
        so.* = runSummary(&env, run_id, stats.rows_out, rows_read.load(.monotonic), @intCast(@max(0, std.time.milliTimestamp() - t0)), lanes_used, &loads, &scan, runnable == 1);
    };
    try runStmts(&env, program.stmts, opts, &stats, &lanes_used, &batch_arena, &let_held);

    stats.rows_read = rows_read.load(.monotonic);
    stats.elapsed_ms = @intCast(@max(0, std.time.milliTimestamp() - t0));
    stats.source = env.src_name;
    stats.sink = env.sink_name;

    var summary = runSummary(&env, run_id, stats.rows_out, stats.rows_read, stats.elapsed_ms, lanes_used, &loads, &scan, runnable == 1);
    if (opts.outcomes) |o| summary.partial = o.failures() > 0;
    switch (opts.log.summary) {
        .json_stdout => if (env.wrote_sink) {
            var sbuf: [1024]u8 = undefined;
            var sfw = std.fs.File.stdout().writerStreaming(&sbuf);
            summary.renderJson(&sfw.interface) catch {};
            sfw.interface.flush() catch {};
        } else if (opts.log.format == .json) logger.summary(summary),
        .stderr => if (env.wrote_sink or opts.log.format == .json) logger.summary(summary),
        .none => {},
    }
    return stats;
}

/// The script's statements after its kind, in order: kept apart from `run` so the
/// cleanups `run` defers are emitted once, not at each statement's exits.
fn runStmts(env: *Env, stmts: []const ast.Stmt, opts: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, let_held: *std.array_list.Managed([]const u8)) !void {
    for (stmts[1..], 2..) |s, after| {
        env.diag.pos = null;
        errdefer |e| placeFailure(env, s, e);
        switch (s) {
            .binding => |b| try env.bindings.put(b.name, try renderScriptScope(env, b.pipeline)),
            .output => |p| {
                env.noteResult(if (p.show) "show" else "select", p.pos);
                try runOutput(env, try renderScriptScope(env, p), opts, stats, lanes_used, batch_arena);
            },
            .explain => |e| {
                env.noteResult(if (e.mode == .describe) "describe" else "explain", e.pos);
                try runExplain(env, .{ .mode = e.mode, .pipeline = try renderScriptScope(env, e.pipeline), .pos = e.pos }, opts, stats, lanes_used, batch_arena);
            },
            .for_each => |fe| try runForEach(env, try renderForSource(env.arena, fe, env.script_scope), opts, stats, lanes_used, batch_arena, runForBody, &env.script_scope),
            .match => |m| try runStmtMatch(env, m, opts, stats, lanes_used, batch_arena),
            .print => |p| try runPrint(env, p, no_loop_vars),
            .call => |c| try runCall(env, c, no_loop_vars, opts, stats, lanes_used, batch_arena, runForBody),
            .throw => |t| try runThrow(env, t, no_loop_vars),
            .let_const => |l| if (l.query != null) {
                const of_explain = partOfExplain(l, stmts[after..]);
                if (!of_explain and opts.lanes() > 1) try shareWithNext(env, l, stmts[after..], opts, lanes_used, batch_arena, let_held);
                try runScalarLet(env, l, of_explain, opts, lanes_used, batch_arena);
            },
            .let_table => |l| try runTableLet(env, l, opts, lanes_used, batch_arena),
            .refresh => |r| {
                env.noteResult("refresh", r.pos);
                try runRefresh(env, r, stats);
            },
            else => {},
        }
        env.endStatement(env.wrote_sink);
        if (s != .let_const and s != .binding) {
            for (let_held.items) |name| _ = env.materialized.remove(name);
            let_held.clearRetainingCapacity();
        }
        try endsStatement(env, s);
    }
}

/// The whole script through `check`'s analysis before anything runs, so a run
/// refuses what `check` refuses, and a statement's static error stops the run
/// before an earlier statement has written anything. The analysis gets its own
/// arena, freed on return, its refusal copied into `diag`; only the local lake
/// tables it resolves outlive it, in `tables`, for the statement reading each to
/// read the snapshot `check` typed rather than replay the log again.
fn checkFirst(gpa: std.mem.Allocator, program: ast.Program, opts: RunOptions, tables: *lake.Memo, held: *TableStore, diag: *Diag) !void {
    var analysis_arena = std.heap.ArenaAllocator.init(gpa);
    defer analysis_arena.deinit();
    const arena = analysis_arena.allocator();
    const overrides = try arena.alloc(analyze.ParamOverride, opts.params.len);
    for (opts.params, overrides) |kv, *o| o.* = .{ .name = kv.key, .value = kv.val };
    var adiag = analyze.Diag{};
    _ = analyze.analyzeOpts(arena, program, .{ .overrides = overrides, .declarations_only = opts.declarations_only, .tables = tables, .held_tables = try held.factsExcept(arena, opts.fresh_tables), .held_lets = opts.held }, &adiag) catch |e| switch (e) {
        error.OutOfMemory => return e,
        error.AnalyzeFailed => {
            const err = planErr(diag, adiag.msg);
            diag.pos = adiag.pos;
            diag.end = adiag.end;
            if (adiag.thrown) diag.markThrown();
            return err;
        },
    };
}

fn runSummary(env: *const Env, run_id: u64, rows_written: u64, rows_read: u64, elapsed_ms: u64, lanes: usize, loads: *obs.LoadTally, scan: *driver.ScanTally, lone_load: bool) obs.Summary {
    return .{
        .run_id = run_id,
        .source = env.src_name,
        .sink = env.sink_name,
        .rows_read = rows_read,
        .rows_written = rows_written,
        .elapsed_ms = elapsed_ms,
        .threads = lanes,
        .loads = loads.ok.load(.monotonic),
        .loads_failed = loads.failed.load(.monotonic),
        .target = env.last_target,
        .rows_loaded = loads.rows.load(.monotonic),
        .lone_load = lone_load,
        .pushdown = .{
            .row_groups = scan.row_groups.load(.monotonic),
            .row_groups_skipped = scan.row_groups_skipped.load(.monotonic),
            .columns_read = scan.columns_read.load(.monotonic),
            .columns_total = scan.columns_total.load(.monotonic),
            .sql_filtered_reads = scan.sql_filters.load(.monotonic),
        },
    };
}

/// Equality for plan-time `match`. A typed-vs-literal mismatch (a `port:int` subject
/// vs a `"9030"` pattern) falls back to a textual compare instead of never matching.
/// The index of the first `match` arm whose pattern or guard holds (`_` matches), or
/// null. Shared by `runStmtMatch` and `runForMatch`; `ctx` prefixes eval errors.
pub fn matchArmIndex(env: *Env, m: ast.StmtMatch, ns: []const []const u8, vs: []const Value, ctx: []const u8) anyerror!?usize {
    return switch (try analyze.matchArm(env.arena, m, .{ .names = ns, .values = vs }, ctx)) {
        .arm => |i| {
            if (i) |at| explainStep.say(env, "CASE: arm {d} of {d}", .{ at + 1, m.arms.len }) else explainStep.say(env, "CASE: no arm matched", .{});
            return i;
        },
        .problem => |why| {
            const e = planErr(env.diag, why);
            env.diag.pos = m.pos;
            return e;
        },
    };
}

/// `opts`, explaining when `on` (an `EXPLAIN ANALYZE` written before the statement):
/// what it runs moves no data, and `env.explain` says so until the caller restores it.
fn explainedBy(env: *Env, on: bool, opts: RunOptions) RunOptions {
    if (!on) return opts;
    env.explain = true;
    var o = opts;
    o.explain = true;
    return o;
}

/// No matching arm (and no `_`) is a no-op.
fn runStmtMatch(env: *Env, m: ast.StmtMatch, opts_in: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!void {
    const was_explain = env.explain;
    defer env.explain = was_explain;
    const opts = explainedBy(env, m.explain, opts_in);
    const sc = try (LoopRow{ .names = &.{}, .cells = &.{} }).scope(env.arena, env.params);
    const idx = (try matchArmIndex(env, m, sc.names, sc.values, "CASE")) orelse return;
    for (m.arms[idx].body) |*st| {
        try runStmt(env, st, opts, stats, lanes_used, batch_arena);
        try endsStatement(env, st.*);
    }
}

/// A statement of a top-level CASE arm. `checkFirst` refused a LET, PARAM or function
/// declared in one, so a LET here is a scalar subquery lifted out of the arm's query.
fn runStmt(env: *Env, s: *const ast.Stmt, opts: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!void {
    env.diag.pos = null;
    env.folder_memo.clearRetainingCapacity();
    switch (s.*) {
        .output => |p| {
            env.noteResult(if (p.show) "show" else "select", p.pos);
            try runOutput(env, try renderScriptScope(env, p), opts, stats, lanes_used, batch_arena);
        },
        .explain => |e| {
            env.noteResult(if (e.mode == .describe) "describe" else "explain", e.pos);
            try runExplain(env, .{ .mode = e.mode, .pipeline = try renderScriptScope(env, e.pipeline), .pos = e.pos }, opts, stats, lanes_used, batch_arena);
        },
        .for_each => |fe| try runForEach(env, try renderForSource(env.arena, fe, env.script_scope), opts, stats, lanes_used, batch_arena, runForBody, &env.script_scope),
        .match => |mm| try runStmtMatch(env, mm, opts, stats, lanes_used, batch_arena),
        .print => |p| try runPrint(env, p, no_loop_vars),
        .call => |c| try runCall(env, c, no_loop_vars, opts, stats, lanes_used, batch_arena, runForBody),
        .throw => |t| try runThrow(env, t, no_loop_vars),
        .binding => |b| try env.bindings.put(b.name, try renderScriptScope(env, b.pipeline)),
        .connection => |raw| {
            const c = try bindConnection(env.arena, raw, env.params, env.script_scope);
            try env.connections.put(c.name, c);
            try registerSftp(env, c);
            try registerSmb(env, c);
            try registerFtp(env, c);
            try registerAzure(env, c);
            try registerIceberg(env, c);
        },
        .let_const => |l| try runScalarLet(env, l, false, opts, lanes_used, batch_arena),
        .refresh => |r| try runRefresh(env, r, stats),
        .let_table, .param, .func, .kind => unreachable,
    }
}

/// After statement `s`: unless it is a binding or a scalar subquery lifted ahead of
/// the statement that reads it, a CTE named as a table LET is gone with its statement,
/// and the name reads the held table again.
fn endsStatement(env: *Env, s: ast.Stmt) !void {
    if (s == .binding or (s == .let_const and analyze.isScalarSubquery(s.let_const))) return;
    var it = env.table_lets.iterator();
    while (it.next()) |kv| try env.bindings.put(kv.key_ptr.*, kv.value_ptr.*);
}

/// The bindings a query LET reads that the query right after it reads too, each run
/// once into memory for both when its shape holds its rows anyway (TPC-H Q15's
/// revenue view, its maximum taken by the LET and joined by the query); `shared`
/// gets the names, for the caller to drop once that query has run.
fn shareWithNext(env: *Env, l: ast.LetConst, rest: []const ast.Stmt, opts: RunOptions, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, shared: *std.array_list.Managed([]const u8)) !void {
    if (heldValue(env.held, l.name) != null) return;
    var redefined = std.StringHashMap(void).init(env.arena);
    const next = for (rest) |s| switch (s) {
        .output => |p| break p,
        .let_const => {},
        .binding => |b| try redefined.put(b.name, {}),
        else => return,
    } else return;
    var theirs = std.StringHashMap(void).init(env.arena);
    try readsOf(next.stages, &theirs);
    var mine = std.StringHashMap(void).init(env.arena);
    try readsOf(l.query.?.stages, &mine);
    var it = mine.keyIterator();
    while (it.next()) |name| {
        if (!theirs.contains(name.*) or redefined.contains(name.*)) continue;
        _ = try materializeNamed(env, opts, name.*, lanes_used, batch_arena, shared);
    }
}

/// The bindings `stages` read: the one at their head and the ones they join.
fn readsOf(stages: []const ast.Stage, out: *std.StringHashMap(void)) !void {
    for (stages) |st| switch (st.node) {
        .ref => |r| try out.put(r, {}),
        .join => |j| try out.put(j.binding, {}),
        else => {},
    };
}

/// `LET x = (SELECT ...);`: run the query now and keep its single cell as `$x`. Also
/// the desugared form of a WHERE scalar subquery, which becomes a literal that rides
/// filter pushdown. One column required, zero rows is NULL, more than one an error.
/// The query is rendered in the script's scope as every statement's is, so a
/// `'${param}'` path in it names the file it names in a FROM. At `-j` above 1 it runs
/// on the path a statement's query takes, into memory: built in place it ran on one
/// thread, a HAVING's scalar subquery (TPC-H Q11's) the slower half of its query.
fn runScalarLet(env: *Env, l: ast.LetConst, of_explain: bool, opts: RunOptions, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) !void {
    defer env.endStatement(false);
    if (heldValue(env.held, l.name)) |v| {
        try env.params.put(l.name, v);
        try env.params_expr.put(l.name, try mkLit(env.arena, v));
        return;
    }
    const v = try scalarCell(env, l, (try renderScriptScope(env, l.query.?)).stages, of_explain, opts, lanes_used, batch_arena);
    try env.params.put(l.name, v);
    try env.params_expr.put(l.name, try mkLit(env.arena, v));
    if (!std.mem.startsWith(u8, l.name, "__scalar")) if (env.on_let) |h| h.f(h.ctx, l.name, v);
    env.log.log(.debug, "LET {s} = scalar query result ({s})", .{ l.name, @tagName(std.meta.activeTag(v)) });
}

/// `LET t = TABLE (SELECT ...);`: run the query now into a table of its own and hold
/// its rows (`held.zig`), and from here on `t` is a binding that reads them, as a CTE
/// run into memory first is read. A table a session holds is read as it is, its query
/// not run again, as a LET keeps the value it was given.
fn runTableLet(env: *Env, l: ast.LetTable, opts: RunOptions, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) !void {
    defer env.endStatement(false);
    const store = env_mod.tableStoreOf(env, l.name);
    const t = store.find(l.name) orelse try buildTableLet(env, store, l, opts, lanes_used, batch_arena);
    const held = try ast.heldName(env.arena, l.name);
    try env.materialized.put(env.arena, held, .{ .schema = t.schema, .batches = t.batches });
    const one = try env.arena.alloc(ast.Stage, 1);
    one[0] = .{ .node = .{ .ref = held }, .pos = l.pos };
    const reads = ast.Pipeline{ .stages = one, .pos = l.pos };
    try env.table_lets.put(env.arena, l.name, reads);
    try env.bindings.put(l.name, reads);
}

/// Table LET `l`'s query, rendered in the script's scope as every statement's is, run
/// into a table `store` then holds: in memory while the store's tables fit in
/// `--op-memory`, the rest spilled to its scratch space.
fn buildTableLet(env: *Env, store: *TableStore, l: ast.LetTable, opts: RunOptions, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) !*HeldTable {
    const what = try msgfmt.allocPrint(env.arena, "table LET {s}", .{l.name});
    const step = try explainStep.openStep(env, env.explain, what);
    defer explainStep.closeStep(env, step);
    const stages = (try renderScriptScope(env, l.pipeline)).stages;
    if (step) |p| try explainStep.noteStep(env, p, stages);
    const t = try HeldTable.create(env.gpa, l.name);
    errdefer t.destroy(env.gpa);
    const a = t.arena.allocator();
    var ms = env_mod.MemSink{ .arena = a, .batches = std.array_list.Managed(@import("../exec/batch.zig").Batch).init(a), .spill_at = opts.op_memory -| store.memBytes(), .space = try store.space() };
    errdefer if (ms.spilled) |*w| w.abort();
    try runInto(env, opts, stages, what, lanes_used, batch_arena, &ms);
    try t.finish(ms.schema, ms.batches.items, if (ms.spilled) |*w| w else null);
    try store.put(t);
    if (t.spilled > 0)
        env.log.log(.info, "LET {s} = TABLE: {d} rows held, {d} bytes in memory and {d} past --op-memory in a spill file", .{ l.name, t.rows, t.bytes, t.spilled })
    else
        env.log.log(.debug, "LET {s} = TABLE: {d} rows held, {d} bytes in memory", .{ l.name, t.rows, t.bytes });
    return t;
}

/// The single cell query LET `l`'s rendered `stages` give.
fn scalarCell(env: *Env, l: ast.LetConst, stages: []const ast.Stage, of_explain: bool, opts: RunOptions, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) !Value {
    const what = try analyze.queryLetLabel(env.arena, l.name);
    const step = try explainStep.openStep(env, env.explain or of_explain, what);
    defer explainStep.closeStep(env, step);
    if (step) |p| try explainStep.noteStep(env, p, stages);
    if (opts.lanes() > 1) {
        const ms = try runToMemory(env, opts, stages, what, lanes_used, batch_arena);
        if (try analyze.queryLetColumnsProblem(env.arena, l.name, ms.schema.fields.len)) |why| {
            const e = planErr(env.diag, why);
            env.diag.pos = l.pos;
            return e;
        }
        var cell: Value = .null;
        var n: u64 = 0;
        for (ms.batches.items) |b| {
            if (b.len > 0 and n == 0) cell = try b.columns[0].getValue(0).own(env.arena);
            n += b.len;
        }
        if (n > 1) return planErr(env.diag, try msgfmt.allocPrint(env.arena, "{s}: returned more than one row", .{what}));
        return cell;
    }
    var alone = placed.Alone.init(env);
    defer alone.close();
    const pipe = try buildPipeline(env, try alone.hoisted(stages));
    defer pipe.op.release();
    if (try analyze.queryLetColumnsProblem(env.arena, l.name, pipe.schema.fields.len)) |why| {
        const e = planErr(env.diag, why);
        env.diag.pos = l.pos;
        return e;
    }

    var scratch = std.heap.ArenaAllocator.init(env.gpa);
    defer scratch.deinit();

    var v: Value = .null;
    var rows: u64 = 0;
    var cur = pipe.op;
    while (try cur.next(scratch.allocator())) |b| {
        if (b.len > 0 and rows == 0) {
            v = try b.columns[0].getValue(0).own(env.arena);
        }
        rows += b.len;
        if (rows > 1)
            return planErr(env.diag, try msgfmt.allocPrint(env.arena, "{s}: returned more than one row", .{what}));
        _ = scratch.reset(.retain_capacity);
    }
    if (step) |p| try p.absorbStep(pipe.op);
    return v;
}

/// Whether scalar subquery `l` was lifted out of an `EXPLAIN ANALYZE` among `rest`,
/// the statements after it: the report owes its request then.
fn partOfExplain(l: ast.LetConst, rest: []const ast.Stmt) bool {
    if (!std.mem.startsWith(u8, l.name, "__scalar")) return false;
    for (rest) |s| switch (s) {
        .let_const => |o| if (!std.mem.startsWith(u8, o.name, "__scalar")) return false,
        .binding => {},
        .explain => |e| return e.mode == .analyze,
        else => return false,
    };
    return false;
}

const explainStep = @import("run/explain.zig");
pub const runOutput = @import("run/output.zig").runOutput;
const runToMemory = @import("run/output.zig").runToMemory;
const runInto = @import("run/output.zig").runInto;
const materializeNamed = @import("run/output.zig").materializeNamed;
pub const runExplain = @import("run/explain.zig").runExplain;
pub const defaultLanes = @import("parallel.zig").defaultLanes;
pub const printPlanArrow = @import("run/explain.zig").printPlanArrow;
pub const plan_fields = @import("run/explain.zig").plan_fields;
const resolveParams = @import("run/params.zig").resolveParams;
const resolveLets = @import("run/params.zig").resolveLets;
const heldValue = @import("env.zig").heldValue;

const runRefresh = @import("run/refresh.zig").runRefresh;

const describe_fields = [_]types.Schema.Field{
    .{ .name = "column", .ty = types.Type.init(.string) },
    .{ .name = "type", .ty = types.Type.init(.string) },
    .{ .name = "nullable", .ty = types.Type.init(.string) },
};

/// The rows `DESCRIBE` prints for `schema`, as CSV text (no header). The type is
/// quoted like the name, or `decimal(p,s)`'s comma would shift its scale a column.
pub fn describeRows(arena: std.mem.Allocator, schema: types.Schema) ![]const u8 {
    var text = std.array_list.Managed(u8).init(arena);
    for (schema.fields) |f| {
        try csv.writeField(text.writer(), f.name, ',');
        try text.append(',');
        try csv.writeField(text.writer(), try f.ty.name(arena), ',');
        try text.writer().print(",{s}\n", .{if (f.ty.nullable) "yes" else "no"});
    }
    return text.toOwnedSlice();
}

/// Open the source for its schema alone and print one row per column through the
/// ordinary stdout sink, so `--format json|csv` shape it like any result.
pub fn runDescribe(env: *Env, pipe: ast.Pipeline, stats: *Stats) anyerror!void {
    errdefer env.diag.stamp(pipe.pos);
    const step = try explainStep.openStep(env, env.explain, "DESCRIBE");
    defer explainStep.closeStep(env, step);
    const arena = env.arena;
    const stages = pipe.stages[0 .. pipe.stages.len - 1];
    var ddiag = analyze.Diag{};
    env.csv_in = analyze.dialectFromHints(stages[0].hints, &ddiag) catch |e| return aErr(env, &ddiag, e);
    env.fmt_in = analyze.formatFromHints(stages[0].hints, &ddiag) catch |e| return aErr(env, &ddiag, e);
    if (stages[0].node == .read and stages[0].node.read.form == .path and std.mem.eql(u8, stages[0].node.read.connector, "csv"))
        try guardFileFormat(env, stages[0].node.read.form.path, env.fmt_in, "read");

    const base = env.sources.items.len;
    defer {
        for (env.sources.items[base..]) |sc| sc.close();
        env.sources.shrinkRetainingCapacity(base);
    }
    const res = try buildPipeline(env, stages);
    defer res.op.release();

    const schema = types.Schema{ .fields = &describe_fields };
    const batch = try csv.parseSlice(arena, &schema, try describeRows(arena, res.schema));
    var guard = SinkGuard.init(try openSink(env, pipe.stages[pipe.stages.len - 1].node.write, schema));
    defer guard.abort();
    try guard.get().?.writeBatch(arena, batch);
    try guard.close();
    stats.rows_out += batch.len;
}

/// More than one `LOAD` to report: several statements, or a `FOR EACH`, `CASE` or
/// `CALL` that can run one repeatedly. A lone `LOAD` needs no item line.
fn manyLoads(stmts: []const ast.Stmt) bool {
    var n: usize = 0;
    for (stmts) |s| switch (s) {
        .output => n += 1,
        .for_each, .match, .call => return true,
        else => {},
    };
    return n > 1;
}

const LoadFacts = struct { rows: u64, rows_read: u64, elapsed_ms: u64, lanes: usize };

/// The statement `s` a run failed in, as the failure's place when nothing narrower
/// gave one, and the failure's label as its message when nothing else did: a reader's
/// error (a JSON value past its sample, a record's field) then names its line, as an
/// operator's does. An abort, a closed stdout and running out of memory keep their
/// own reports.
fn placeFailure(env: *Env, s: ast.Stmt, e: anyerror) void {
    switch (e) {
        error.Aborted, error.OutOfMemory, error.WriteFailed => return,
        else => {},
    }
    if (env.diag.msg.len == 0 and env.errctx.msg.len == 0 and e != error.PlanFailed) {
        setMsg(env.diag, eval.peekFailure(e) orelse errLabel(e));
        env.diag.retryable = isTransient(e);
    }
    if (env.diag.pos == null) env.diag.pos = ast.stmtPos(s);
}

/// A ^C is not a failed load: the run says `aborted` itself.
pub fn noteLoad(env: *Env, pos: ?ast.Pos, err: ?anyerror, f: LoadFacts) void {
    const failed = err != null;
    if (failed and aborting()) return;
    if (env.loads) |t| {
        _ = (if (failed) &t.failed else &t.ok).fetchAdd(1, .monotonic);
        if (!failed) _ = t.rows.fetchAdd(f.rows, .monotonic);
    }
    const why: []const u8 = if (err) |e|
        (if (env.errctx.msg.len > 0) env.errctx.msg else if (env.diag.msg.len > 0) env.diag.msg else eval.peekFailure(e) orelse errLabel(e))
    else
        "";
    if (env.on_load) |h| {
        const p = pos orelse ast.Pos{ .line = 0, .col = 0 };
        const loop: @TypeOf(env.progress.?.loopState()) = if (env.progress) |pr| pr.loopState() else .{ .done = 0, .total = 0 };
        h.f(h.ctx, .{
            .ordinal = if (env.loads) |t| t.seq.fetchAdd(1, .monotonic) else 0,
            .target = env.last_target,
            .line = if (p.line > env.line_base) p.line - env.line_base else 0,
            .col = if (p.line > env.line_base) p.col else 0,
            .rows_read = f.rows_read,
            .rows_written = if (failed) 0 else f.rows,
            .elapsed_ms = f.elapsed_ms,
            .lanes = f.lanes,
            .ok = !failed,
            .reason = why,
            .transient = if (err) |e| isTransient(e) or env.diag.retryable else false,
            .loop_row = env.loop_row,
            .loop_rows = env.loop_rows,
            .loop_done = loop.done,
            .loop_total = loop.total,
        });
    }
    if (!env.items) return;
    if (failed) {
        env.item_reported = env.log.item(.{ .target = env.last_target, .reason = why });
        return;
    }
    _ = env.log.item(.{ .target = env.last_target, .rows = f.rows, .elapsed_ms = f.elapsed_ms });
}

/// A DELETE or UPDATE at `pos` that ran, to the run's change hook.
pub fn noteChange(env: *Env, pos: ast.Pos, w: ast.Write, t0_ms: i64) void {
    const h = env.on_change orelse return;
    h.f(h.ctx, .{
        .kind = if (w.delete != null) "delete" else "update",
        .target = targetLabel(env.arena, w) catch w.target,
        .line = if (pos.line > env.line_base) pos.line - env.line_base else 0,
        .col = if (pos.line > env.line_base) pos.col else 0,
        .rows = env.changed_rows,
        .elapsed_ms = @intCast(@max(0, std.time.milliTimestamp() - t0_ms)),
    });
}

pub fn targetLabel(arena: std.mem.Allocator, w: ast.Write) ![]const u8 {
    if (std.mem.eql(u8, w.connector, "csv") or w.target.len == 0) return @import("../format/lake/unity_catalog.zig").shown(arena, try ice_catalog.shown(arena, w.target));
    return msgfmt.allocPrint(arena, "{s}.{s}", .{ w.connector, w.target });
}

/// `source → sink` for the progress line, each as the script spelled it.
pub fn moveLabel(arena: std.mem.Allocator, first: ast.Stage, w: ast.Write) ![]const u8 {
    const src: []const u8 = switch (first.node) {
        .read => |rd| switch (rd.form) {
            .table => |q| try msgfmt.allocPrint(arena, "{s}.{s}", .{ rd.connector, try std.mem.join(arena, ".", q.parts) }),
            .path => |p| try @import("../format/lake/unity_catalog.zig").shown(arena, try ice_catalog.shown(arena, p)),
            .query => try msgfmt.allocPrint(arena, "{s} query", .{rd.connector}),
            else => rd.connector,
        },
        .ref => |name| name,
        .union_ => "union",
        else => "?",
    };
    const dst = if (std.mem.eql(u8, w.connector, "stdout")) "stdout" else try targetLabel(arena, w);
    return msgfmt.allocPrint(arena, "{s} → {s}", .{ src, dst });
}

pub fn hasAggregate(stages: []const ast.Stage) bool {
    for (stages) |st| if (st.node == .aggregate) return true;
    return false;
}

pub fn hasSort(stages: []const ast.Stage) bool {
    for (stages) |st| if (st.node == .sort) return true;
    return false;
}

/// Run one row of a `for` body: each pipeline is rendered with the row's `${var}`
/// values; a nested loop's source is rendered with the outer row and chains to it.
/// A scalar subquery lifted out of a body query runs for this row, and its cell is
/// one more variable of the row for the statements after it, so rows run in
/// parallel never share it.
pub fn runForBody(env: *Env, body: []const ast.Stmt, lr: LoopRow, opts: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!void {
    if (lr.badCell(env.arena)) |b|
        return planErr(env.diag, try msgfmt.allocPrint(env.arena, "loop variable `{s}`: `{s}` is not {s}", .{ b.name, b.cell, try b.ty.name(env.arena) }));
    var saved = std.array_list.Managed(struct { name: []const u8, prev: ?ast.Pipeline }).init(env.arena);
    for (body) |st| if (st == .binding) try saved.append(.{ .name = st.binding.name, .prev = env.bindings.get(st.binding.name) });
    defer {
        var i = saved.items.len;
        while (i > 0) {
            i -= 1;
            const sv = saved.items[i];
            if (sv.prev) |p| env.bindings.put(sv.name, p) catch {} else _ = env.bindings.remove(sv.name);
        }
    }
    var row = lr;
    for (body) |*st| {
        if (st.* != .let_const) {
            try runForStmt(env, st, row, opts, stats, lanes_used, batch_arena);
            try endsStatement(env, st.*);
            continue;
        }
        const l = st.let_const;
        const v = blk: {
            defer env.endStatement(false);
            break :blk try scalarCell(env, l, (try renderBound(env, l.query.?, row)).stages, false, opts, lanes_used, batch_arena);
        };
        const outer = try env.arena.create(LoopRow);
        outer.* = row;
        row = .{ .names = try env.arena.dupe([]const u8, &.{l.name}), .cells = try env.arena.dupe([]const u8, &.{""}), .values = try env.arena.dupe(Value, &.{v}), .outer = outer };
    }
}

/// A FOR EACH, CALL or nested CASE body statement; `checkFirst` refused every
/// declaration in a body.
fn runForStmt(env: *Env, s: *const ast.Stmt, lr: LoopRow, opts: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!void {
    switch (s.*) {
        .output => |p| {
            const pipe = try renderBound(env, p, lr);
            try runOutput(env, pipe, opts, stats, lanes_used, batch_arena);
        },
        .explain => |e| {
            const pipe = try renderBound(env, e.pipeline, lr);
            try runExplain(env, .{ .mode = e.mode, .pipeline = pipe, .pos = e.pos }, opts, stats, lanes_used, batch_arena);
        },
        .match => |m| try runForMatch(env, m, lr, opts, stats, lanes_used, batch_arena),
        .print => |p| try runPrint(env, p, lr),
        .call => |c| try runCall(env, c, lr, opts, stats, lanes_used, batch_arena, runForBody),
        .throw => |t| try runThrow(env, t, lr),
        .binding => |b| try env.bindings.put(b.name, try renderBound(env, b.pipeline, lr)),
        .for_each => |fe| try runForEach(env, try renderForSource(env.arena, fe, lr), opts, stats, lanes_used, batch_arena, runForBody, &lr),
        .refresh => |r| try runRefresh(env, r, stats),
        .let_const, .let_table, .param, .kind, .connection, .func => unreachable,
    }
}

/// The loop variables are bound over same-named params. Untyped ones bind as strings;
/// a typed one (`AS (port INT)`) binds the coerced value, so `port >= 1000` compares
/// numerically.
fn runForMatch(env: *Env, m: ast.StmtMatch, lr: LoopRow, opts_in: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!void {
    const was_explain = env.explain;
    defer env.explain = was_explain;
    const opts = explainedBy(env, m.explain, opts_in);
    const sc = try lr.scope(env.arena, env.params);
    const idx = (try matchArmIndex(env, m, sc.names, sc.values, "CASE")) orelse return;
    try runForBody(env, m.arms[idx].body, lr, opts, stats, lanes_used, batch_arena);
}

test {
    _ = @import("env.zig");
    _ = @import("connect.zig");
    _ = @import("plan.zig");
    _ = @import("plan/keypush.zig");
    _ = @import("plan/keypush_tests.zig");
    _ = @import("connect/pool_tests.zig");
    _ = @import("../testing/postgres_fake.zig");
    _ = @import("lanes.zig");
    _ = @import("scratch.zig");
    _ = @import("script.zig");
}

test "DESCRIBE rows: name, engine type (decimal with its precision), nullable" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const fields = [_]types.Schema.Field{
        .{ .name = "id", .ty = types.Type.init(.int) },
        .{ .name = "amt", .ty = types.Type.decimal(10, 2).asNullable() },
        .{ .name = "a,b", .ty = types.Type.init(.string).asNullable() },
    };
    const rows = try describeRows(ar.allocator(), .{ .fields = &fields });
    try std.testing.expectEqualStrings("id,int,no\namt,\"decimal(10,2)\",yes\n\"a,b\",string,yes\n", rows);
}

test {
    _ = @import("run/explain.zig");
    _ = @import("run/feed.zig");
    _ = @import("run/output.zig");
    _ = @import("run/params.zig");
    _ = @import("run/path_tests.zig");
    _ = @import("run/morsel_tests.zig");
    _ = @import("run/condition_fuzz.zig");
}

test "checkFirst frees its analysis; the local Delta table it resolved is kept for the run, and a write frees it unused" {
    const sql_parser = @import("../lang/sql_parser.zig");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("t/_delta_log");
    try tmp.dir.writeFile(.{ .sub_path = "t/_delta_log/00000000000000000000.json", .data = 
        \\{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
        \\{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":0}}
        \\{"add":{"path":"a.parquet","partitionValues":{},"modificationTime":0,"dataChange":true}}
    });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const script = try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS SELECT id FROM '{s}/t/';", .{ base, base });
    var pd: sql_parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try sql_parser.parseSource(a, script, &pd);
    var diag: Diag = .{};
    var tables = lake.Memo.init(std.testing.allocator);
    defer tables.deinit();
    var held = TableStore.forSession(std.testing.allocator, null, 1 << 20);
    defer held.deinit();
    try checkFirst(std.testing.allocator, prog, .{}, &tables, &held, &diag);
    const root = try msgfmt.allocPrint(a, "{s}/t/", .{base});
    try std.testing.expect(tables.find(root, null, .{}) != null);
    tables.endStatement(true);
    try std.testing.expect(tables.find(root, null, .{}) == null);
}
