//! Shared runtime state: the per-run `Env`, the public option and result types,
//! and the diagnostic helpers every runtime module reports through. A leaf: it
//! imports nothing else under runtime/, and `BodyFn` is how run.zig hands loop
//! bodies to script.zig without script.zig importing the runtime.
//!
//! `Diag.msg` points into its own buffer, so a message outlives the plan arena;
//! `pos` is cleared by `setMsg` and stamped as the error unwinds, innermost stage
//! first, so a position always belongs to the message beside it.
//!
//! Loop scope (`LoopRow`): a row's own variables, then each enclosing loop's,
//! then the script's PARAMs and LETs. Script scope is consulted only by `${...}`
//! string interpolation, never when folding a bare name in an expression, where
//! a bare name is a column and a same-named param must not displace it.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const url_text = @import("../base/url.zig");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const op = @import("../exec/op.zig");
const eval = @import("../exec/eval.zig");
const csv = @import("../format/csv.zig");
const pqdecode = @import("../format/parquet/read.zig");
const lake = @import("../format/lake/table.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("../net/conn.zig");
const trust = @import("../net/trust.zig");
const Batch = @import("../exec/batch.zig").Batch;
const sql = @import("../db/sql.zig");
const registry = @import("connect/registry.zig");
const azure = @import("../store/azure.zig");
const s3 = @import("../store/s3.zig");
const sftp = @import("../store/sftp.zig");
const smb = @import("../store/smb.zig");
const ftp = @import("../store/ftp.zig");
const analyze = @import("analyze.zig");
const obs = @import("../exec/obs.zig");
const Value = @import("../exec/value.zig").Value;
const arrow = @import("../format/arrow/write.zig");
const Space = @import("../exec/space.zig").Space;
const spill = @import("../exec/spill.zig");
pub const TableStore = @import("held.zig").TableStore;
const Profile = @import("../exec/profile.zig").Profile;

/// `thrown` is the hash of the last fired THROW's message, so the run failed on
/// the script's own guard only while `msg` still reads the same. A hash, as the
/// diagnostic outlives the run's arena.
pub const Diag = struct {
    buf: [1024]u8 = undefined,
    msg: []const u8 = "",
    retryable: bool = false,
    pos: ?ast.Pos = null,
    end: ?ast.Pos = null,
    thrown: ?u64 = null,

    pub fn stamp(self: *Diag, pos: ast.Pos) void {
        if (self.pos == null) self.pos = pos;
    }

    pub fn markThrown(self: *Diag) void {
        self.thrown = std.hash.Wyhash.hash(0, self.msg);
    }

    pub fn byThrow(self: *const Diag) bool {
        const h = self.thrown orelse return false;
        return self.msg.len > 0 and h == std.hash.Wyhash.hash(0, self.msg);
    }
};

pub const BodyFn = *const fn (env: *Env, body: []const ast.Stmt, lr: LoopRow, opts: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!void;

pub const requestAbort = driver.requestAbort;
pub const aborting = driver.aborting;
pub const errLabel = op.errLabel;
pub const resetAbort = driver.resetAbort;

/// SIGTERM/SIGINT, with atomic stores only (async-signal-safe): the run stops at
/// its next boundary. False once already aborting: the caller exits at once.
pub fn terminate() bool {
    if (driver.aborting()) return false;
    driver.requestAbort();
    return true;
}

/// Connection, network and throttling failures, worth a retry. An unknown host
/// counts too: DNS may not know a host that is still coming up; so does a file
/// replaced halfway through its read, whole again for the next run.
pub fn isTransient(e: anyerror) bool {
    return switch (e) {
        error.ConnectionRefused,
        error.ConnectionTimedOut,
        error.ConnectionResetByPeer,
        error.NetworkUnreachable,
        error.HostUnreachable,
        error.BrokenPipe,
        error.TemporaryNameServerFailure,
        error.NameServerFailure,
        error.HostLacksNetworkAddresses,
        error.UnknownHostName,
        error.HttpServerBusy,
        error.FtpServerBusy,
        error.HttpTransportFailed,
        error.ServerClosedConnection,
        error.ConnectionIoFailed,
        error.HttpBodyTruncated,
        error.TlsHandshakeInterrupted,
        error.SmbDisconnected,
        error.SshConnectionLost,
        error.S3Throttled,
        error.AzureThrottled,
        error.LockConflict,
        error.FileChanged,
        => true,
        else => false,
    };
}
pub const Stats = struct {
    rows_out: u64 = 0,
    rows_read: u64 = 0,
    run_id: u64 = 0,
    elapsed_ms: u64 = 0,
    source: []const u8 = "",
    sink: []const u8 = "",
};
pub const ParamArg = struct { key: []const u8, val: []const u8 };

pub const SummaryMode = enum { none, stderr, json_stdout };

pub const LogConfig = struct {
    format: obs.Format = .auto,
    level: obs.Level = .warn,
    quiet: bool = false,
    summary: SummaryMode = .none,
};

pub const ItemOutcome = struct {
    item: []const u8,
    ok: bool,
    err: []const u8 = "",
    retryable: bool = false,
    shown: bool = false,
};

pub const OutcomeSink = struct {
    alloc: std.mem.Allocator,
    list: std.array_list.Managed(ItemOutcome),
    mutex: std.Thread.Mutex = .{},

    pub fn init(alloc: std.mem.Allocator) OutcomeSink {
        return .{ .alloc = alloc, .list = std.array_list.Managed(ItemOutcome).init(alloc) };
    }
    pub fn deinit(self: *OutcomeSink) void {
        self.list.deinit();
    }
    pub fn record(self: *OutcomeSink, item: []const u8, ok: bool, err: []const u8, retryable: bool) void {
        self.recordShown(item, ok, err, retryable, false);
    }
    pub fn recordShown(self: *OutcomeSink, item: []const u8, ok: bool, err: []const u8, retryable: bool, shown: bool) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        self.list.append(.{
            .item = self.alloc.dupe(u8, item) catch item,
            .ok = ok,
            .err = self.alloc.dupe(u8, err) catch err,
            .retryable = retryable,
            .shown = shown,
        }) catch {};
    }
    pub fn failures(self: *OutcomeSink) usize {
        var n: usize = 0;
        for (self.list.items) |o| {
            if (!o.ok) n += 1;
        }
        return n;
    }
};

pub const RunOptions = struct {
    params: []const ParamArg = &.{},
    /// The `-j` lane count; null picks it per input (`lanes`, `lanes/sources.csvLanes`).
    threads: ?usize = 1,
    log: LogConfig = .{},
    outcomes: ?*OutcomeSink = null,
    explain: bool = false,
    stdout_format: StdoutFormat = .table,
    items: bool = false,
    progress: bool = false,
    line_base: u32 = 0,
    on_result: ?ResultHook = null,
    max_rows: ?u64 = null,
    /// The bytes a shown result's output may hold: its rows stop at the last that
    /// keeps it within them (`driver.RowCap`).
    max_bytes: ?u64 = null,
    progress_hook: ?obs.Progress.EventHook = null,
    on_let: ?LetHook = null,
    held: []const HeldLet = &.{},
    declarations_only: bool = false,
    on_load: ?LoadHook = null,
    on_change: ?ChangeHook = null,
    summary_out: ?*obs.Summary = null,
    spill_dir: ?[]const u8 = null,
    spill_cap: u64 = 8 << 30,
    op_memory: usize = 2 << 30,
    stdin_free: bool = false,
    /// The bytes of a CSV, NDJSON or record file one morsel covers; tests shrink it.
    morsel_bytes: usize = 4 << 20,
    /// The rows a parallel aggregate's input must hold, by its footers or its size,
    /// before a cut that reads it twice is tried (`lanes/agg_cut.zig`): over fewer the
    /// whole aggregate costs less than a second read. Tests shrink it.
    cut_min_rows: u64 = 1 << 21,
    /// A session's catalog answers, kept across its runs (the kernel's, the REPL's);
    /// null gives the run one of its own.
    catalog_cache: ?*CatalogCache = null,
    /// A session's idle SQL connections, kept across its runs (the kernel's, the
    /// REPL's) so a script does not log in again; null gives the run a pool of its own.
    conn_pool: ?*@import("connect/pool.zig").Pool = null,
    /// A session's table LETs, kept across its runs: one it holds is read as held, and
    /// one the run declares is held there. Null gives the run a store of its own.
    table_store: ?*TableStore = null,
    /// A session's scan cache (`run/scan_cache.zig`); null reads every source anew.
    scan_cache: ?*ScanCache = null,
    /// Table LETs the run declares anew that the session does not take (their
    /// declarations did not stand): each runs its query into the run's own store, the
    /// session's table of the name neither read nor replaced.
    fresh_tables: []const []const u8 = &.{},

    /// The lanes a query may fan out on: the `-j` given, or one per physical core.
    pub fn lanes(self: RunOptions) usize {
        return self.threads orelse @import("parallel.zig").defaultLanes();
    }
};

pub const LoadDone = struct {
    ordinal: u64,
    target: []const u8,
    line: u32 = 0,
    col: u32 = 0,
    rows_read: u64 = 0,
    rows_written: u64 = 0,
    elapsed_ms: u64 = 0,
    lanes: usize = 1,
    ok: bool = true,
    reason: []const u8 = "",
    transient: bool = false,
    loop_row: usize = 0,
    loop_rows: usize = 0,
    loop_done: usize = 0,
    loop_total: usize = 0,
};

pub const LoadHook = struct {
    ctx: *anyopaque,
    f: *const fn (ctx: *anyopaque, done: LoadDone) void,
};

/// A DELETE or UPDATE that ran: its table, the rows it changed (null when the
/// database did not say), where the statement stands and how long it took.
pub const ChangeDone = struct {
    kind: []const u8,
    target: []const u8,
    line: u32 = 0,
    col: u32 = 0,
    rows: ?u64 = null,
    elapsed_ms: u64 = 0,
};

pub const ChangeHook = struct {
    ctx: *anyopaque,
    f: *const fn (ctx: *anyopaque, done: ChangeDone) void,
};

/// A LET's value as a session holds it: an entry's LET of that name takes it rather
/// than evaluating its expression or query again, as a variable keeps what it was
/// given until it is declared anew.
pub const HeldLet = struct { name: []const u8, value: Value };

/// The value `held` keeps for LET `name`, if any.
pub fn heldValue(held: []const HeldLet, name: []const u8) ?Value {
    for (held) |h| if (std.mem.eql(u8, h.name, name)) return h.value;
    return null;
}

pub const freshTable = @import("held.zig").freshTable;

/// The store table LET `name` is held in for this run: the run's own for a fresh
/// one, else the session's.
pub fn tableStoreOf(env: *const Env, name: []const u8) *TableStore {
    if (freshTable(env.fresh_tables, name)) if (env.own_tables) |o| return o;
    return env.held_tables.?;
}

pub const LetHook = struct {
    ctx: *anyopaque,
    f: *const fn (ctx: *anyopaque, name: []const u8, value: Value) void,
};

/// A result written whole: `columns` are its columns in the order shown, repeated
/// names kept, and stand only for the hook's call.
pub const ResultDone = struct { info: arrow.ResultInfo, rows: u64, columns: []const types.Schema.Field, truncated: bool = false };

pub const ResultHook = struct {
    ctx: *anyopaque,
    f: *const fn (ctx: *anyopaque, done: ResultDone) void,

    pub fn call(self: ResultHook, done: ResultDone) void {
        self.f(self.ctx, done);
    }
};

pub const StdoutFormat = enum {
    table,
    json,
    csv,
    tsv,
    arrow,
    parquet,
    xlsx,

    /// Whether a result shown so is written as its rows come, its bytes counted as
    /// they go (`driver.Sink.bytesWritten`), which `max_bytes` cuts it by: a table,
    /// Parquet or Excel result is laid out whole when it closes.
    pub fn streams(self: StdoutFormat) bool {
        return switch (self) {
            .json, .csv, .tsv, .arrow => true,
            else => false,
        };
    }
};

/// Why a byte cap (the option or flag the first `{s}` names) cannot cut a result
/// shown as a format that does not `stream`.
pub const max_bytes_format_fmt = "{s} counts a result's bytes as they are written, and a {s} result is laid out whole when it closes: show it as arrow, csv, tsv or json";

pub const SqlKind = registry.SqlKind;

pub const SqlDesc = struct {
    kind: SqlKind,
    dialect: sql.Dialect,
    cfg: DbConfig,
    base_sql: []const u8,
    table: ?[]const u8,
    read: ast.Read = .{ .connector = "", .form = .unit },
};

/// What planning one output pipeline learns for the drivers that run it: the lanes it
/// may use, the SQL source its read opened, and the Parquet file or folder a read last
/// opened, so the code that opened it can tell it was its own. Scoped to the pipeline,
/// so a binding read into memory first plans in its own and leaves the outer's as it was.
pub const Pipe = struct {
    /// The `-j` lanes: the lane cap, and sort, window, join build and merge threads.
    threads: usize = 1,
    /// The SQL source a read opened, last writer wins (a keyed join's right side too).
    sql_desc: ?SqlDesc = null,
    pq_reader: ?*pqdecode.Reader = null,
    pq_folder: ?*pqdecode.Folder = null,
    /// The Parquet files the statement reads over a network (`connect/pqheld.zig`),
    /// the outermost pipeline's; null outside one.
    pq_files: ?*@import("connect/pqheld.zig").Files = null,
    /// The answer a Parquet file's footer gave the ungrouped aggregate `aggs`
    /// when the lanes asked whether it answers (`plan.footerAnswers`), taken by the
    /// serial plan that then answers from it (`plan.metaShortcut`), so the footer is
    /// opened and parsed once.
    pq_footer: ?struct { path: []const u8, aggs: []const ast.AggItem, answer: FooterAnswer } = null,
};

/// What a Parquet footer answers of an ungrouped aggregate: the aggregate resolved
/// over the file's columns, and its values.
pub const FooterAnswer = struct { r: analyze.Resolved, vals: []const Value };

/// A folder's format and files; for a lake table, the files its log keeps live and
/// the table they were resolved from.
pub const FolderRead = struct {
    kind: @import("../store/folder.zig").Kind,
    files: []const []const u8,
    table: ?*const lake.Resolved = null,
};

/// A folder read resolved while planning, kept until its source opens: planning
/// resolves each read several times, and a lake table's resolution replays its log.
pub const FolderMemo = struct { path: []const u8, want: ?analyze.FileFormat, at: lake.At, read: FolderRead };

pub const Probed = struct { key: []const u8, schema: types.Schema };
pub const CatalogCache = @import("connect/catalog_cache.zig").CatalogCache;
pub const ChangeMeta = struct { key: []const u8, meta: @import("connect/changes.zig").Meta };

pub const Env = struct {
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    shared: ?std.mem.Allocator = null,
    params: *std.StringHashMap(Value),
    bindings: *std.StringHashMap(ast.Pipeline),
    connections: *std.StringHashMap(ast.Connection),
    sources: *std.array_list.Managed(driver.Source),
    diag: *Diag,
    log: *obs.Logger,
    progress: ?*obs.Progress = null,
    loads: ?*obs.LoadTally = null,
    items: bool = false,
    item_reported: bool = false,
    on_load: ?LoadHook = null,
    on_change: ?ChangeHook = null,
    /// The rows the running DELETE or UPDATE changed, once it knows them.
    changed_rows: ?u64 = null,
    loop_row: usize = 0,
    loop_rows: usize = 0,
    now_us: ?i64 = null,

    params_expr: *std.StringHashMap(*const ast.Expr),
    errctx: *op.ErrCtx,
    /// What database catalogs answered, for the run or the session (`connect/catalog_cache.zig`).
    catalog_cache: ?*CatalogCache = null,
    /// This run's id in `catalog_cache`, which tells its own answers from earlier runs'.
    catalog_run: u64 = 0,
    /// The servers the running statement may change, whose answers go as it ends.
    catalog_dirty: std.ArrayListUnmanaged([]const u8) = .empty,
    /// The servers whose answers an earlier run got and the running statement used.
    catalog_used: std.ArrayListUnmanaged([]const u8) = .empty,
    /// What the running statement took from the session cache, for `EXPLAIN ANALYZE`.
    catalog_notes: std.ArrayListUnmanaged(@import("connect/catalog_cache.zig").Note) = .empty,
    /// The run's idle SQL connections (`connect/pool.zig`).
    conn_pool: ?*@import("connect/pool.zig").Pool = null,
    /// The session's scan cache, null when off or within a PARALLEL loop's row.
    scan_cache: ?*ScanCache = null,
    scan_cache_seq: usize = 0,
    /// What EXPLAIN ANALYZE names each reference to the scan cache's rows.
    scan_notes: std.StringHashMapUnmanaged([]const u8) = .{},
    /// Connections holding open the transaction whose snapshot a page-range read's
    /// lanes import (`connect/split.zig`), closed as the statement ends.
    snapshot_holders: std.ArrayListUnmanaged(sql.Conn) = .empty,
    rows_read: *obs.RowCounter,
    json_params: *std.StringHashMap(std.json.Value),
    fns: *const std.StringHashMap(ast.FnDecl),
    materialized: std.StringHashMapUnmanaged(Materialized) = .{},
    mem_sink: ?*MemSink = null,
    /// Whether nothing sees the order of the rows the running pipeline writes:
    /// `flipLaterJoin` holds them only to index them for a join an aggregate takes.
    /// Scoped to that run, and cleared for a run into memory nested in it (a binding
    /// it reads); `joinorder.orderFreeIn` reads it.
    out_order_free: bool = false,
    /// The one sink a split-parallel union's branches all write to, so the union is
    /// one result: `openSink` hands it to each branch, and the union closes it.
    union_sink: ?driver.Sink = null,
    /// Set while a split-parallel union's branches run, each into the union's one
    /// target, which the union statement notes as one load.
    union_branch: bool = false,
    script_scope: LoopRow = no_loop_vars,
    call_depth: usize = 0,
    sink_label_prefix: ?[]const u8 = null,
    csv_in: csv.Dialect = .{},
    csv_out: csv.Dialect = .{},
    fmt_in: ?analyze.FileFormat = null,
    fmt_out: ?analyze.FileFormat = null,
    write_opts: analyze.WriteOptions = .csv,
    cutover: @import("../db/replace.zig").Cutover = .truncate,
    /// Whether a SQL Server bulk APPEND may take the table lock (`table_lock`).
    table_lock: bool = true,
    /// The primary key a REPLACE or APPEND gives a table it creates (`primary_key`).
    primary_key: ?[]const []const u8 = null,
    src_name: []const u8 = "",
    /// The running output pipeline's plan state; `runOutputBody` installs a fresh one
    /// and puts the outer back when it returns.
    pipe: Pipe = .{},
    folder_memo: std.ArrayListUnmanaged(FolderMemo) = .empty,
    /// The run's lake tables, each replayed once per statement; null in a PARALLEL
    /// loop's row, which resolves its own.
    tables: ?*lake.Memo = null,
    sink_name: []const u8 = "",
    last_target: []const u8 = "",
    wrote_sink: bool = false,
    stdout_format: StdoutFormat = .table,
    explain: bool = false,
    /// The actuals `EXPLAIN ANALYZE` collects for the pipeline it runs; null otherwise,
    /// so a plain run folds nothing.
    profile: ?*Profile = null,
    probes: std.ArrayListUnmanaged(Probed) = .empty,
    change_meta: std.ArrayListUnmanaged(ChangeMeta) = .empty,
    /// PostgreSQL change feeds a statement read (`connect/changes_pg.zig`), their
    /// meta and decoded range asked once.
    pg_feeds: std.ArrayListUnmanaged(@import("connect/changes_pg.zig").Entry) = .empty,
    pg_feed_seq: usize = 0,
    loop_report: ?*@import("run/explain.zig").LoopReport = null,
    report_row: usize = 0,
    last_request: ?*op.Request = null,
    request_purpose: op.Request.Purpose = .read,
    /// Set while a SQL read is opened only for its schema (`WHERE 1 = 0`), which the
    /// pushdown tally does not count among the reads that carried a filter.
    probing: bool = false,
    result: arrow.ResultInfo = .{},
    results_printed: u32 = 0,
    line_base: u32 = 0,
    scan: ?*driver.ScanTally = null,
    on_result: ?ResultHook = null,
    max_rows: ?u64 = null,
    max_bytes: ?u64 = null,
    /// The cap of the result the running statement shows, once its sink is open, for
    /// the statement's rows out to count what the result kept.
    shown_cap: ?*driver.RowCap = null,
    /// The running statement's row-cap flag when it shows a capped result: every
    /// source it opens carries it, so the cap ends this statement's reads only.
    stop: ?*std.atomic.Value(bool) = null,
    on_let: ?LetHook = null,
    held: []const HeldLet = &.{},
    /// The run's table LETs (`held.zig`): the session's, or the run's own.
    held_tables: ?*TableStore = null,
    /// The run's own store, for the table LETs `fresh_tables` names.
    own_tables: ?*TableStore = null,
    fresh_tables: []const []const u8 = &.{},
    /// The bindings a table LET reads by name, `t` reading `__held_t`, each put back
    /// as a statement ends after a CTE of the name stood in for it.
    table_lets: std.StringArrayHashMapUnmanaged(ast.Pipeline) = .empty,
    space: ?Space = null,
    op_memory: usize = 2 << 30,
    stdin_free: bool = false,

    /// The request the source just opened sent, for the scan built over it to hold.
    pub fn takeRequest(self: *Env) ?*op.Request {
        defer self.last_request = null;
        return self.last_request;
    }

    /// Forgets `path`'s resolutions as its source opens, so a later read of it, after
    /// a statement may have written there, lists it again.
    pub fn forgetFolder(self: *Env, path: []const u8) void {
        var i: usize = 0;
        while (i < self.folder_memo.items.len) {
            if (std.mem.eql(u8, self.folder_memo.items[i].path, path)) {
                _ = self.folder_memo.swapRemove(i);
            } else i += 1;
        }
    }

    /// Forgets every folder's resolution and has every lake table replayed anew, as one
    /// is about to change or just did.
    pub fn forgetTables(self: *Env) void {
        if (self.tables) |m| m.endStatement(true);
        self.folder_memo.clearRetainingCapacity();
    }

    /// A statement ended: the lake tables it read are replayed anew by the next,
    /// and after it `wrote` every table is. The folders it resolved are too, those a
    /// scan cache served among them, whose sources never opened (`forgetFolder`).
    pub fn endStatement(self: *Env, wrote: bool) void {
        if (self.tables) |m| m.endStatement(wrote);
        self.folder_memo.clearRetainingCapacity();
        for (self.snapshot_holders.items) |c| c.close();
        self.snapshot_holders = .empty;
        self.probes = .empty;
        self.change_meta = .empty;
        self.pg_feeds = .empty;
        @import("connect/catalog_cache.zig").endStatement(self);
    }

    /// A copy for a thread of its own, in `arena`: every list and map held by value is
    /// cloned, since a plain copy's entries go into the memory all the copies share.
    pub fn forThread(self: *const Env, arena: std.mem.Allocator) !Env {
        var out = self.*;
        out.arena = arena;
        inline for (@typeInfo(Env).@"struct".fields) |f| {
            if (@typeInfo(f.type) == .@"struct" and @hasDecl(f.type, "clone"))
                @field(out, f.name) = try @field(self, f.name).clone(arena);
        }
        return out;
    }

    pub fn takeResult(self: *Env) arrow.ResultInfo {
        var info = self.result;
        info.statement = self.results_printed;
        self.results_printed += 1;
        return info;
    }

    pub fn noteResult(self: *Env, kind: []const u8, pos: ?ast.Pos) void {
        const p = pos orelse ast.Pos{ .line = 0, .col = 0 };
        self.result = .{
            .kind = kind,
            .line = if (p.line > self.line_base) p.line - self.line_base else 0,
            .col = if (p.line > self.line_base) p.col else 0,
            .t0_ms = std.time.milliTimestamp(),
        };
    }
};

pub const PipeRes = struct { op: op.Op, schema: types.Schema };

pub const ScanCache = @import("run/scan_cache.zig").ScanCache;

/// Rows held in memory under a binding's name. `stands_for` is the estimate of the
/// read they were cut from, when joins are to be laid out as they are over that read
/// (`run/keyed_side.zig`); else they count for the rows they are.
pub const Materialized = struct {
    schema: types.Schema,
    batches: []const Batch,
    stands_for: ?@import("plan/estimate.zig").Estimate = null,
};

pub const MemSink = struct {
    arena: std.mem.Allocator,
    batches: std.array_list.Managed(Batch),
    schema: types.Schema = .{ .fields = &.{} },
    /// The rows it takes before failing with `error.PastMemCap`, which abandons a
    /// run held only as long as it stays small (`run/output.zig`'s `flipLaterJoin`).
    cap_rows: ?u64 = null,
    /// The morsels whose rows these are, of how many, when they come in turn from a file
    /// (`lanes/map.zig`): with `cap_rows`, the run is given up as soon as the first of
    /// them say it will not stay under it (`wontFit`).
    taken: ?*const usize = null,
    of: usize = 0,
    /// The bytes it holds before failing with `error.PastMemCap`: a scan cache entry's.
    cap_bytes: ?u64 = null,
    rows: u64 = 0,
    /// Whether its columns keep the join sides they came from, so that the rest of a
    /// pipeline split there still reads `o.o_orderkey` (`flipLaterJoin`).
    keep_rels: bool = false,
    /// The bytes it may hold before the rest of the rows go to a spill file in `space`
    /// (`spilled`), after those it holds: a table LET's rows past the run's memory.
    spill_at: ?u64 = null,
    space: ?Space = null,
    bytes: u64 = 0,
    spilled: ?spill.Writer = null,
    /// `schema` in `arena`, which every batch kept names: the one it came with may go
    /// with its reader.
    named: ?*types.Schema = null,

    /// Whether the morsels taken, a sixteenth of them and three at least, held so many
    /// rows that all of them would hold a quarter more than `cap`.
    fn wontFit(self: *const MemSink, cap: u64) bool {
        const n = (self.taken orelse return false).*;
        if (n < 3 or n * 16 < self.of) return false;
        return @as(u128, self.rows) * self.of > @as(u128, cap + cap / 4) * n;
    }

    pub fn sink(self: *MemSink) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.Sink.VTable{
        .writeBatch = struct {
            fn f(p: *anyopaque, _: std.mem.Allocator, b: Batch) anyerror!void {
                const self: *MemSink = @ptrCast(@alignCast(p));
                self.rows += b.len;
                if (self.cap_rows) |cap| if (self.rows > cap or self.wontFit(cap)) return error.PastMemCap;
                if (self.cap_bytes) |cap| {
                    self.bytes += b.heapBytes();
                    if (self.bytes > cap) return error.PastMemCap;
                }
                if (self.spill_at) |cap| if (self.space) |sp| {
                    const n = b.heapBytes();
                    if (self.spilled != null or self.bytes + n > cap) {
                        if (self.spilled == null) self.spilled = try spill.Writer.init(sp, self.arena, &self.schema, "table");
                        return self.spilled.?.write(b);
                    }
                    self.bytes += n;
                };
                const named = self.named orelse blk: {
                    const s = try self.arena.create(types.Schema);
                    s.* = self.schema;
                    self.named = s;
                    break :blk s;
                };
                var kept = try b.deepCopy(self.arena);
                kept.schema = named;
                try self.batches.append(kept);
            }
        }.f,
        .close = struct {
            fn f(_: *anyopaque) anyerror!void {}
        }.f,
        .abort = struct {
            fn f(_: *anyopaque) void {}
        }.f,
        .same_thread = true,
    };
};

pub const MemSource = struct {
    m: Materialized,
    next_i: usize = 0,

    pub fn source(self: *MemSource) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// Whether `src` hands out materialized batches as they are held: compact copies
    /// that outlive the output reading them, which an operator may keep uncopied.
    pub fn holds(src: driver.Source) bool {
        return src.vtable == &vtable;
    }

    const vtable = driver.Source.VTable{
        .schema = struct {
            fn f(p: *anyopaque) types.Schema {
                return @as(*MemSource, @ptrCast(@alignCast(p))).m.schema;
            }
        }.f,
        .next = struct {
            fn f(p: *anyopaque, _: std.mem.Allocator) anyerror!?Batch {
                const self: *MemSource = @ptrCast(@alignCast(p));
                if (self.next_i >= self.m.batches.len) return null;
                defer self.next_i += 1;
                return self.m.batches[self.next_i];
            }
        }.f,
        .close = struct {
            fn f(_: *anyopaque) void {}
        }.f,
    };
};

pub const Row = []const []const u8;

pub const LoopRow = struct {
    names: []const []const u8,
    types: []const ?types.Type = &.{},
    cells: Row,
    outer: ?*const LoopRow = null,
    script: bool = false,
    nulls: []const bool = &.{},
    /// The script scope's PARAMs and LETs as the values they hold, so a hole or an
    /// option compares `$n > 1` as the INT it is, not its text.
    values: []const Value = &.{},

    pub fn typeAt(self: LoopRow, i: usize) ?types.Type {
        return if (i < self.types.len) self.types[i] else null;
    }

    /// A cell's value; a NULL PARAM or LET renders as "" but stays NULL here.
    fn valueAt(self: LoopRow, arena: std.mem.Allocator, i: usize) Value {
        if (i < self.values.len) return self.values[i];
        if (i < self.nulls.len and self.nulls[i]) return .null;
        return loopValue(arena, self.cells[i], self.typeAt(i));
    }

    pub fn appendScope(
        self: LoopRow,
        arena: std.mem.Allocator,
        names: *std.array_list.Managed([]const u8),
        vals: *std.array_list.Managed(Value),
    ) !void {
        for (self.names, 0..) |nm, i| {
            try names.append(nm);
            try vals.append(self.valueAt(arena, i));
        }
        if (self.outer) |o| try o.appendScope(arena, names, vals);
    }

    pub const Scope = struct { names: []const []const u8, values: []const Value };

    /// What a constant expression may read here: the loop variables, innermost
    /// first, then `params`.
    pub fn scope(self: LoopRow, arena: std.mem.Allocator, params: *const std.StringHashMap(Value)) !Scope {
        var names = std.array_list.Managed([]const u8).init(arena);
        var values = std.array_list.Managed(Value).init(arena);
        try self.appendLoopVars(arena, &names, &values);
        var it = params.iterator();
        while (it.next()) |kv| {
            try names.append(kv.key_ptr.*);
            try values.append(kv.value_ptr.*);
        }
        return .{ .names = names.items, .values = values.items };
    }

    pub fn appendLoopVars(
        self: LoopRow,
        arena: std.mem.Allocator,
        names: *std.array_list.Managed([]const u8),
        vals: *std.array_list.Managed(Value),
    ) !void {
        if (self.script) return;
        for (self.names, 0..) |nm, i| {
            try names.append(nm);
            try vals.append(self.valueAt(arena, i));
        }
        if (self.outer) |o| try o.appendLoopVars(arena, names, vals);
    }

    pub fn loopVar(self: LoopRow, arena: std.mem.Allocator, name: []const u8) ?Value {
        if (self.script) return null;
        for (self.names, 0..) |nm, i| {
            if (std.mem.eql(u8, nm, name)) return self.valueAt(arena, i);
        }
        return if (self.outer) |o| o.loopVar(arena, name) else null;
    }

    /// This row's first typed variable whose non-blank cell does not parse as its type.
    pub fn badCell(self: LoopRow, arena: std.mem.Allocator) ?struct { name: []const u8, cell: []const u8, ty: types.Type } {
        for (self.names, self.cells, 0..) |nm, cell, i| {
            const t = self.typeAt(i) orelse continue;
            if (cell.len == 0) continue;
            switch (t.kind) {
                .int, .float, .bool => _ = eval.castValue(arena, .{ .string = cell }, t.kind) catch
                    return .{ .name = nm, .cell = cell, .ty = t },
                .date, .time, .timestamp, .decimal => _ = eval.castValueTyped(arena, .{ .string = cell }, t) catch
                    return .{ .name = nm, .cell = cell, .ty = t },
                else => {},
            }
        }
        return null;
    }

    pub fn lookup(self: LoopRow, name: []const u8) ?[]const u8 {
        for (self.names, self.cells) |nm, val| {
            if (std.mem.eql(u8, nm, name)) return val;
        }
        return if (self.outer) |o| o.lookup(name) else null;
    }
};

pub const tls_values_msg = "connection `tls` must be \"off\", \"require\" or \"insecure\"";
pub const auth_values_msg = "connection `auth` must be \"sql\", \"aad\", \"ntlm\" or \"kerberos\"";
pub const ntlm_needs_tls_msg = "connection `auth = 'ntlm'` requires an encrypted channel: set `tls = 'require'`, or `tls = 'insecure'` for a self-signed server certificate";

pub const body_stmt_rule = "a `FOR EACH` or statement-function body may contain only queries, `WITH`, `FOR EACH`, `CASE`, `CALL`, `PRINT`, `EXPLAIN` and `THROW` statements";

pub const no_loop_vars = LoopRow{ .names = &[_][]const u8{}, .cells = &[_][]const u8{} };

pub const DbAuth = enum { sql, aad, ntlm, kerberos };

pub const DbConfig = struct {
    host: []const u8 = "",
    port: u16,
    port_explicit: bool = false,
    user: []const u8 = "",
    password: []const u8 = "",
    database: []const u8 = "",
    tls: sql.TlsMode = .off,
    auth: DbAuth = .sql,
    domain: []const u8 = "",
    realm: []const u8 = "",
    kdc: []const u8 = "",
    spn: []const u8 = "",
    client_id: []const u8 = "",
    resource: []const u8 = "",
    token: []const u8 = "",
    connect_timeout: u32 = netconn.default_connect_timeout_s,
    query_timeout: u32 = 0,
    /// A StarRocks or Doris frontend's Arrow Flight SQL port: when set, reads go
    /// over Flight (`db/flight/client.zig`) rather than the MySQL protocol.
    arrow_flight_port: u16 = 0,

    pub fn timeouts(self: DbConfig) netconn.Timeouts {
        return .{ .connect_s = self.connect_timeout, .query_s = self.query_timeout };
    }
};

pub fn eqlAny(k: []const u8, opts: []const []const u8) bool {
    for (opts) |o| {
        if (std.mem.eql(u8, k, o)) return true;
    }
    return false;
}

/// Keeps `msg` as the plan's failure, any URL in it without its login or query values.
pub fn setMsg(diag: *Diag, msg: []const u8) void {
    diag.msg = url_text.shownIn(&diag.buf, msg);
    diag.pos = null;
    diag.end = null;
}

pub fn srOpenErr(env: *Env, e: anyerror, what: []const u8) error{PlanFailed} {
    const msg = if (env.diag.msg.len == 0)
        msgfmt.allocPrint(env.arena, "{s} ({s})", .{ what, @errorName(e) }) catch what
    else
        msgfmt.allocPrint(env.arena, "{s} ({s}) — {s}", .{ what, @errorName(e), env.diag.msg }) catch what;
    return planErr(env.diag, msg);
}

/// An analyze failure as a plan failure, keeping its position and span.
pub fn aErr(env: *Env, ad: *const analyze.Diag, e: analyze.Error) anyerror {
    return switch (e) {
        error.OutOfMemory => error.OutOfMemory,
        error.AnalyzeFailed => blk: {
            const err = planErr(env.diag, ad.msg);
            env.diag.pos = ad.pos;
            env.diag.end = ad.end;
            break :blk err;
        },
    };
}

pub fn planErr(diag: *Diag, msg: []const u8) error{PlanFailed} {
    setMsg(diag, msg);
    return error.PlanFailed;
}

/// `planErr` that keeps a transient cause's retry intent through `PlanFailed`.
pub fn planErrT(diag: *Diag, e: anyerror, msg: []const u8) error{PlanFailed} {
    if (isTransient(e)) diag.retryable = true;
    setMsg(diag, msg);
    return error.PlanFailed;
}

fn pathLayer(path: []const u8) []const u8 {
    if (azure.isUrl(path)) return "azure blob";
    if (s3.isUrl(path)) return "s3 object";
    if (sftp.isUrl(path)) return "sftp";
    if (smb.isUrl(path)) return "smb";
    if (ftp.isUrl(path)) return "ftp";
    if (lake.isHttp(path)) return "http";
    return "local file";
}

/// Why `path` could not be read or written, as `layer: words`. A local file not found
/// in a folder that does not exist names the first folder on its way that is missing,
/// the one a mistyped or unmade path goes wrong at.
pub fn pathFail(arena: std.mem.Allocator, path: []const u8, e: anyerror) ![]const u8 {
    if (eval.takeFailure(e)) |why| return arena.dupe(u8, why);
    if (connectorNote(e, path)) |n| return msgfmt.allocPrint(arena, "{s}: {s}: {s}", .{ n.layer, @errorName(e), n.why });
    const layer = pathLayer(path);
    if (trust.handshakeWhy(arena, e)) |why| return msgfmt.allocPrint(arena, "{s}: {s}: {s}", .{ layer, @errorName(e), why });
    if (e == error.FileNotFound and std.mem.eql(u8, layer, "local file")) if (missingFolder(path)) |dir|
        return msgfmt.allocPrint(arena, "local file: the folder `{s}` does not exist", .{dir});
    return msgfmt.allocPrint(arena, "{s}: {s}", .{ layer, @errorName(e) });
}

/// The first folder on `path`'s way, from the top, that does not exist, or null when
/// its own folder does.
fn missingFolder(path: []const u8) ?[]const u8 {
    var missing: ?[]const u8 = null;
    var dir = std.fs.path.dirname(path);
    while (dir) |d| : (dir = std.fs.path.dirname(d)) {
        std.fs.cwd().access(d, .{}) catch |x| {
            if (x != error.FileNotFound) return missing;
            missing = d;
            continue;
        };
        return missing;
    }
    return missing;
}

/// A file connector's own words for its last failure on this thread and the layer it
/// is, both shown as `layer: Error: words`.
pub const ConnectorNote = struct { layer: []const u8, why: []const u8 };

/// The thread's `netconn.LoginNote` for `e`, laid at the connector `path` names when
/// there is a path, else at the one the error's name belongs to (a lane reports
/// without its path); null for any other connector or when no words were kept.
pub fn connectorNote(e: anyerror, path: ?[]const u8) ?ConnectorNote {
    const Which = enum { sftp, smb, ftp, none };
    const which: Which = if (path) |p|
        (if (sftp.isUrl(p)) .sftp else if (smb.isUrl(p)) .smb else if (ftp.isUrl(p)) .ftp else .none)
    else blk: {
        const name = @errorName(e);
        if (std.mem.startsWith(u8, name, "Sftp") or std.mem.startsWith(u8, name, "Ssh")) break :blk .sftp;
        if (std.mem.startsWith(u8, name, "Smb")) break :blk .smb;
        break :blk .none;
    };
    if (which == .none) return null;
    const why = netconn.lastNote();
    if (why.len == 0) return null;
    return .{ .layer = @tagName(which), .why = why };
}

/// `512MB`, `8GB`, `2GiB`, `64k` or a bare byte count, case-insensitive; every
/// unit is binary (`1MB` is 1024 KiB). Null when it does not parse or overflows.
pub fn parseByteSize(txt: []const u8) ?u64 {
    const t = std.mem.trim(u8, txt, " \t");
    var n: usize = 0;
    while (n < t.len and std.ascii.isDigit(t[n])) n += 1;
    if (n == 0) return null;
    const v = std.fmt.parseInt(u64, t[0..n], 10) catch return null;
    const unit = std.mem.trim(u8, t[n..], " \t");
    const units = [_]struct { []const u8, u6 }{
        .{ "", 0 },     .{ "b", 0 },
        .{ "k", 10 },   .{ "kb", 10 },
        .{ "kib", 10 }, .{ "m", 20 },
        .{ "mb", 20 },  .{ "mib", 20 },
        .{ "g", 30 },   .{ "gb", 30 },
        .{ "gib", 30 }, .{ "t", 40 },
        .{ "tb", 40 },  .{ "tib", 40 },
    };
    for (units) |u| {
        if (std.ascii.eqlIgnoreCase(unit, u[0])) return std.math.shlExact(u64, v, u[1]) catch null;
    }
    return null;
}

test "parseByteSize: suffixes, case, spaces, and what it refuses" {
    const ok = [_]struct { []const u8, u64 }{
        .{ "0", 0 },             .{ "4096", 4096 },        .{ "12b", 12 },
        .{ "64k", 64 << 10 },    .{ "64KB", 64 << 10 },    .{ "64KiB", 64 << 10 },
        .{ "512MB", 512 << 20 }, .{ "512mib", 512 << 20 }, .{ "8GB", 8 << 30 },
        .{ "2GiB", 2 << 30 },    .{ " 16 gb ", 16 << 30 }, .{ "1TB", 1 << 40 },
    };
    for (ok) |c| try std.testing.expectEqual(@as(?u64, c[1]), parseByteSize(c[0]));
    const bad = [_][]const u8{ "", "GB", "-1GB", "1.5GB", "8 XB", "8GBs", "99999999999999999999", "99999999999TB" };
    for (bad) |b| try std.testing.expectEqual(@as(?u64, null), parseByteSize(b));
}

pub fn schemaPtr(arena: std.mem.Allocator, schema: types.Schema) !*types.Schema {
    const p = try arena.create(types.Schema);
    p.* = schema;
    return p;
}

/// A loop cell as its declared type. A blank cell binds to null, so a typed guard
/// does not match a missing value; one the type cannot parse is refused before the
/// body runs (`LoopRow.badCell`).
pub fn loopValue(arena: std.mem.Allocator, cell: []const u8, ty: ?types.Type) Value {
    const t = ty orelse return .{ .string = cell };
    if (cell.len == 0) return .null;
    return switch (t.kind) {
        .int, .float, .bool => eval.castValue(arena, .{ .string = cell }, t.kind) catch .null,
        .date, .time, .timestamp, .decimal => eval.castValueTyped(arena, .{ .string = cell }, t) catch .null,
        else => .{ .string = cell },
    };
}

pub const mk = ast.mk;

/// The DSL has no date, time or decimal literal, so those become their text
/// cast to their own type: a DATE param stays a DATE and a decimal keeps its digits.
pub fn mkLit(arena: std.mem.Allocator, v: Value) anyerror!*ast.Expr {
    return switch (v) {
        .null => mk(arena, .null_lit),
        .bool => |b| mk(arena, .{ .bool_lit = b }),
        .int => |i| mk(arena, .{ .int_lit = i }),
        .float => |f| mk(arena, .{ .float_lit = f }),
        .string => |s| mk(arena, .{ .str_lit = s }),
        .date => typedLit(arena, v, types.Type.init(.date)),
        .time => typedLit(arena, v, types.Type.init(.time)),
        .timestamp => typedLit(arena, v, types.Type.init(.timestamp)),
        .decimal => |d| typedLit(arena, v, types.Type.decimal(38, d.scale)),
        .nested => |r| typedLit(arena, v, r.node.ty),
        .bytes => |b| blk: {
            const hex = try arena.alloc(u8, b.len * 2);
            for (b, 0..) |c, i| _ = std.fmt.bufPrint(hex[i * 2 ..][0..2], "{X:0>2}", .{c}) catch unreachable;
            const args = try arena.alloc(*ast.Expr, 1);
            args[0] = try mk(arena, .{ .str_lit = hex });
            break :blk mk(arena, .{ .call = .{ .name = "unhex", .args = args } });
        },
    };
}

fn typedLit(arena: std.mem.Allocator, v: Value, ty: types.Type) anyerror!*ast.Expr {
    const text = try mk(arena, .{ .str_lit = try eval.valueToString(arena, v) });
    return mk(arena, .{ .cast = .{ .e = text, .ty = ty } });
}

pub fn forHintName(hints: []const ast.Hint, key: []const u8) ?[]const u8 {
    for (hints) |h| {
        if (std.mem.eql(u8, h.key, key)) return switch (h.value) {
            .ident => |s| s,
            .str => |s| s,
            else => null,
        };
    }
    return null;
}

pub fn hasFlagHint(hints: []const ast.Hint, key: []const u8) bool {
    for (hints) |h| {
        if (std.mem.eql(u8, h.key, key)) return true;
    }
    return false;
}

/// The branch a union takes its schema from: `WITH (schema_from = '...')`.
pub fn unionSchemaFrom(hints: []const ast.Hint) ?[]const u8 {
    return forHintName(hints, "schema_from");
}

pub fn forHintIdent(hints: []const ast.Hint, key: []const u8) ?[]const u8 {
    for (hints) |h| {
        if (std.mem.eql(u8, h.key, key) and h.value == .ident) return h.value.ident;
    }
    return null;
}

test "forThread: what one thread's copy holds in memory or probes, neither the run nor another copy sees" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var run: Env = undefined;
    inline for (@typeInfo(Env).@"struct".fields) |f| {
        if (f.defaultValue()) |v| @field(run, f.name) = v;
    }
    const none = Materialized{ .schema = .{ .fields = &.{} }, .batches = &.{} };
    try run.materialized.put(a, "__held_t", none);
    try run.probes.ensureTotalCapacity(a, 4);
    var one = try run.forThread(a);
    var two = try run.forThread(a);
    try one.materialized.put(a, "v", none);
    try one.probes.append(a, .{ .key = "one", .schema = none.schema });
    try two.probes.append(a, .{ .key = "two", .schema = none.schema });
    try std.testing.expect(one.materialized.contains("__held_t"));
    try std.testing.expect(!two.materialized.contains("v"));
    try std.testing.expect(!run.materialized.contains("v"));
    try std.testing.expectEqualStrings("one", one.probes.items[0].key);
}

test "isTransient: object-store throttling is worth a retry" {
    try std.testing.expect(isTransient(error.S3Throttled));
    try std.testing.expect(isTransient(error.AzureThrottled));
    try std.testing.expect(!isTransient(error.OutOfMemory));
}

test "connectorNote: none for a local path, an error no file connector names, or a connector with no words; pathFail then names the layer" {
    try std.testing.expect(connectorNote(error.FileNotFound, "data/x.csv") == null);
    try std.testing.expect(connectorNote(error.OutOfMemory, null) == null);
    try std.testing.expect(connectorNote(error.ConnectionResetByPeer, null) == null);
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectEqualStrings("local file: FileNotFound", try pathFail(ar.allocator(), "x_not_here.csv", error.FileNotFound));
    try std.testing.expectEqualStrings("local file: the folder `no_such_zz` does not exist", try pathFail(ar.allocator(), "no_such_zz/sub/x.csv", error.FileNotFound));
    try std.testing.expectEqualStrings("s3 object: S3Throttled", try pathFail(ar.allocator(), "s3://b/k", error.S3Throttled));
}

test "a plan error naming a URL with a login shows it without the user and password, even when the message is clipped" {
    var diag: Diag = .{};
    try std.testing.expect(planErr(&diag, "could not read csv `sftp://ana:s3cret@h/in.csv` (sftp: x), then `smb://d;u:pw@srv/share/a b.csv`") == error.PlanFailed);
    try std.testing.expectEqualStrings("could not read csv `sftp://h/in.csv` (sftp: x), then `smb://srv/share/a b.csv`", diag.msg);
    const pad = "x" ** (diag.buf.len - "could not read `sftp://ana:s3".len);
    try std.testing.expect(planErrT(&diag, error.FileNotFound, "could not read `sftp://ana:s3cret@h/in.csv`" ++ pad) == error.PlanFailed);
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "s3") == null);
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "ana") == null);
}

test "pathFail: a failed TLS handshake says what is likely wrong, missing CA certificates, a chain they do not verify or a lost connection" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const words = try pathFail(ar.allocator(), "https://example.org/x.csv", error.TlsInitializationFailed);
    try std.testing.expect(std.mem.startsWith(u8, words, "http: TlsInitializationFailed: "));
    try std.testing.expect(std.mem.indexOf(u8, words, "CA certificates") != null);
    try std.testing.expect(std.mem.indexOf(u8, words, "BASALT_CA_BUNDLE") != null);
    const lost = try pathFail(ar.allocator(), "https://example.org/x.csv", error.TlsHandshakeInterrupted);
    try std.testing.expectEqualStrings("http: TlsHandshakeInterrupted: the connection was lost before the TLS handshake ended", lost);
}

test "terminate: the first signal aborts the run, a second exits" {
    defer driver.resetAbort();
    try std.testing.expect(terminate());
    try std.testing.expect(driver.aborting());
    try std.testing.expect(!terminate());
}

test "Diag.byThrow: only while the message still reads as the THROW left it" {
    var d = Diag{};
    try std.testing.expect(!d.byThrow());
    setMsg(&d, "404 not_found: no order 7");
    d.markThrown();
    try std.testing.expect(d.byThrow());
    setMsg(&d, "for-each row 1: 404 not_found: no order 7");
    try std.testing.expect(!d.byThrow());
    setMsg(&d, "");
    try std.testing.expect(!d.byThrow());
}

test "MemSink: the rows it holds name a schema of its own, not the one of the reader they came from, which may be gone" {
    const column = @import("../exec/column.zig");
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const fields = [_]types.Schema.Field{.{ .name = "id", .ty = types.Type.init(.int) }};
    const readers = try std.testing.allocator.create(types.Schema);
    readers.* = .{ .fields = &fields };
    var b = column.Builder.init(a, fields[0].ty);
    try b.append(.{ .int = 7 });
    var cols = [_]column.Column{try b.finish()};
    var ms = MemSink{ .arena = a, .batches = std.array_list.Managed(Batch).init(a), .schema = .{ .fields = &fields } };
    for (0..2) |_| try ms.sink().writeBatch(a, .{ .schema = readers, .columns = &cols, .len = 1 });
    std.testing.allocator.destroy(readers);
    try std.testing.expectEqual(ms.batches.items[0].schema, ms.batches.items[1].schema);
    for (ms.batches.items) |held| {
        try std.testing.expect(held.schema != readers);
        try std.testing.expectEqualStrings("id", held.schema.fields[0].name);
    }
}
