//! `basalt kernel`: a long-lived session for a notebook or editor frontend.
//!
//! The REPL carries declarations across entries; this exposes the same session
//! to a program. Each script runs against every `CREATE CONNECTION`, `CREATE
//! FUNCTION`, `CREATE VIEW`, `PARAM` and `LET` an earlier script declared —
//! the declarations are kept as text and replayed ahead of the next script, so
//! a script sees exactly what a single file holding them all would. A `WITH`
//! belongs to its query and is not kept: two scripts may reuse a CTE name.
//!
//! Protocol. Requests are NDJSON on stdin, one object per line:
//!
//!   {"op":"run","id":"c1","script":"SELECT 1;","params":{"k":"v"},"format":"arrow","max_rows":5000}
//!   {"op":"run","id":"q1","script":"…","max_bytes":"1MB","timeout_ms":5000,
//!    "max_scan_bytes":"10GB","op_memory":"256MB","spill_cap":"1GB"}
//!   {"op":"complete","id":"c2","script":"SELECT erp.","pos":11}
//!                               what Tab offers there: the status carries
//!                               `complete: {start, end, items: [{text, kind}]}`
//!   {"op":"check","id":"c3","script":"…","tables":["enrich"]}
//!                               every problem in the script, against the session
//!                               and tables other cells hold; nothing runs, the
//!                               session is untouched: the status carries
//!                               `diagnostics: [...]`, as `check --format json`
//!   {"op":"hover","id":"c5","script":"SELECT tax(1);","pos":8}
//!                               what the name there is: the status carries
//!                               `hover: {start, end, kind, signature, type, doc}`
//!   {"op":"definition",...}     where it is declared: `definition: {file, line,
//!                               col, end_line, end_col}`, null for a built-in
//!   {"op":"format","script":"…"} the script laid out, only its blanks changed and
//!                               checked to read the same: `formatted: "…"`
//!   {"op":"catalog","id":"c4"}  every built-in function, keyword and type: the
//!                               status carries `catalog: {...}`, as `basalt
//!                               catalog --format json`
//!   {"op":"cancel","id":"c1"}   stop that run, running, about to start or still
//!                               queued (dropped and answered `cancelled`); with
//!                               no id, the running one, else the next; the
//!                               session survives
//!   {"op":"reset"}              forget every declaration and catalog answer
//!   {"op":"close"}              exit (as does EOF on stdin)
//!
//! `id` is echoed on every frame the request produces; `params` binds PARAMs for
//! that script only; `format`, `max_rows` and `max_bytes` override `--format`,
//! `--max-rows` and `--max-bytes` for that script, `max_bytes` cutting each result
//! at the last row that keeps its bytes within it (`driver.RowCap`), for a format
//! written as its rows come (arrow, csv, tsv, json) and refused for any other.
//! `op_memory` and `spill_cap` hold that run under the kernel's `--op-memory` and
//! `--spill-cap`; a request asking more than those is refused before it runs.
//! `timeout_ms` and `max_scan_bytes` cancel that run as a `cancel` would, past its
//! deadline (counted from where `elapsed_ms` starts) or once it has read that many
//! bytes (its `cost.bytes_read`), a `Watch` thread looking every 25 ms, and its
//! status then says `"limit":"timeout"` or `"limit":"max_scan_bytes"`. A size
//! field takes a byte count or a size as the flags do (`"256MB"`). SIGINT also
//! cancels the running script rather than killing the process.
//!
//! Replies are frames on stdout. Each frame is a JSON header line, and a `data`
//! header is followed by exactly `len` raw bytes:
//!
//!   {"type":"data","id":"c1","len":1234}\n<1234 bytes>
//!   {"type":"result","id":"c1","statement":0,"kind":"select","line":1,"col":1,"rows":3,...}\n
//!   {"type":"status","id":"c1","ok":true,"elapsed_ms":8,"declared":[...],"results":[...]}\n
//!
//! `data` carries whatever the script wrote to stdout — the Arrow IPC streams,
//! NDJSON or CSV of its results, in order, possibly split over several frames.
//! A `result` frame follows each result's last byte, so the data between two of
//! them is one result, and names its `columns` and their types as DESCRIBE does,
//! which the status's `results` leave out. A statement that runs past 400 ms
//! sends a `progress` frame a second (`target`, `rows`, `rows_per_sec`,
//! `elapsed_ms`, and `loop_done`/`loop_total` inside a `FOR EACH`). Each
//! `LOAD` sends a `load` frame as it finishes, written or failed; the status
//! lists them again with the run's totals. Exactly one `status` ends each request; after it, the
//! script wrote nothing more. A failed script's status carries `error` with the
//! message, the line and column in the script as sent (`file` is `script`, an
//! included file's path, or `session` for a declaration an earlier script made),
//! and whether it is `transient`. Logs and `PRINT` stay on stderr, warnings and
//! errors only unless asked, and without the per-run summary the status carries.
//! A run's status carries its `cost` (`Meter`): CPU time, bytes read and written
//! out, and the Parquet row groups read and skipped.
//!
//! `--sandbox FILE` runs FILE, declarations only, as the session's first script,
//! trusted, then holds every request to `analyze.sandbox`'s rules: it reads the
//! views, table functions and table LETs FILE declares and nothing else, its
//! `params` arrive as PARAMs of their JSON types, and `complete`, `hover`,
//! `definition` and `reset` are refused (`Sandbox`, docs/tools/sandbox.md). Before
//! FILE runs, the kernel confines its files with Landlock (`confineFiles`) to what
//! FILE reads, the system files TLS and name lookups read, and its spill folder
//! (`sandboxSpill`), the one it writes in.
//!
//! Unknown request fields are ignored, so a newer frontend can talk to an older
//! kernel. Under `utf16`, `pos` and every offset and column a request is answered
//! with (errors, diagnostics, result and load frames, hover and definition)
//! count UTF-16 units, a JavaScript editor's, not bytes. `check`'s `tables` are names, or
//! `{"name":…,"columns":[{"name":…,"type":…}]}` to type what is read from them.
//! Echoed ids are clipped to 256 bytes; a clipped echo still pairs in order.
//!
//! Threads and fds. A stdin thread reads requests: `cancel` acts there at once,
//! since it must reach a busy script, on the run whose id it names, which may be
//! running, popped and about to start (it then never starts), or still queued (it
//! is taken out and answered `cancelled` there); a finished or unknown id is a
//! no-op. Each queued run carries its id from the moment it is read, and `pop`
//! hands it to the main loop under the queue's lock, so no cancel falls between
//! queue and start; while the main loop is busy (a script running or about to, anything
//! answered or queued), a request that only reads the session (`side_ops`) goes
//! to a side thread, answered at once from a copy of the session and asking no
//! connection; everything else queues for the main loop in order. The main loop alone writes the session, holding `Shared.lock`. ^C
//! cancels the script, never the session (the CLI's own handler exits on a second signal,
//! taking every declaration with it). Frames go to a private dup of stdout; fd 1
//! points at stderr between scripts, so a stray write cannot corrupt the stream,
//! and at a capture pipe while one runs, whose pump thread frames it as `data`.
//! Each result's close swaps in a fresh pipe, so the old one holds exactly that
//! result's bytes and its `result` frame follows them; if a swap fails, later
//! bytes still frame, just without a boundary. The status goes only after fd 1
//! is handed back and the pump has drained. Loads are recorded under a lock
//! because the workers of a parallel `FOR EACH` report them. A run with
//! `timeout_ms` or `max_scan_bytes` has a `Watch` thread of its own, joined before
//! its status goes, which aborts it only while the queue holds it running.
//!
//! What database catalogs answer the session's scripts (a table's column facts,
//! row count and columns, a probe's columns) is kept across them in one
//! `CatalogCache` (`runtime/connect/catalog_cache.zig`), each answer for
//! `--catalog-ttl` seconds (300), until `reset`, or until a script may have
//! changed its database, so a query run again asks the catalog nothing.
//!
//! With `--scan-cache SIZE` the rows file and lake reads decode are kept across
//! scripts in one `ScanCache` (`runtime/run/scan_cache.zig`), checked against the
//! source's version on every read and emptied by `reset`; each `run` status
//! carries its counts.
//!
//! A LET holds the value the script that declares it gave it, not one a later
//! script computes again, and holds it whether or not the rest of that script
//! succeeds. A table LET (`LET t = TABLE (...)`) holds its rows so, in memory while
//! the session's tables fit in the run's operator memory (`--op-memory`, 2 GiB) and
//! past it in a spill file under `$TMPDIR`, until it is declared anew or the session
//! resets or ends; `declared` marks it `"table": true` with the `rows` it holds, and
//! `check`, `complete` and `hover` know its columns. A declaration keeps the comment above it
//! and where its name stood in the script that made it, the request's `id` with it:
//! what `hover` and `definition` answer for it.

const std = @import("std");
const pagecache = @import("../exec/pagecache.zig");
const msgfmt = @import("../base/msgfmt.zig");
const platform = @import("../base/platform.zig");
const filemap = @import("../base/filemap.zig");
const landlock = @import("../base/landlock.zig");
const trust = @import("../net/trust.zig");
const Flags = @import("args.zig").Flags;
const sharedFlag = @import("args.zig").sharedFlag;
const paramProblem = @import("args.zig").paramProblem;
const args_mod = @import("args.zig");
const cli = @import("cli.zig");
const include = @import("../lang/include.zig");
const ast = @import("../lang/ast.zig");
const runtime = @import("../runtime/run.zig");
const env_mod = @import("../runtime/env.zig");
const analyze = @import("../runtime/analyze.zig");
const types = @import("../lang/types.zig");
const parser = @import("../lang/sql_parser.zig");
const obs = @import("../exec/obs.zig");
const jsontext = @import("../exec/jsontext.zig");
const utf16 = @import("../base/utf16.zig");
const copies = @import("../store/copies.zig");
const copies_refresh = @import("../store/copies_refresh.zig");

const Request = struct {
    op: []const u8,
    id: ?[]const u8 = null,
    script: ?[]const u8 = null,
    params: ?std.json.Value = null,
    format: ?[]const u8 = null,
    max_rows: ?u64 = null,
    max_bytes: ?std.json.Value = null,
    op_memory: ?std.json.Value = null,
    spill_cap: ?std.json.Value = null,
    timeout_ms: ?u64 = null,
    max_scan_bytes: ?std.json.Value = null,
    pos: ?usize = null,
    connect: bool = true,
    utf16: bool = false,
    tables: ?std.json.Value = null,
};

/// A request waiting its turn: its line and, for a `run`, its `id`, by which a cancel
/// finds it. Both are owned by the queue's allocator until the item is freed.
const Item = struct {
    line: []u8,
    run: bool = false,
    id: ?[]u8 = null,

    fn free(self: Item, gpa: std.mem.Allocator) void {
        gpa.free(self.line);
        if (self.id) |x| gpa.free(x);
    }
};

const Queue = struct {
    mu: std.Thread.Mutex = .{},
    cond: std.Thread.Condition = .{},
    items: std.array_list.Managed(Item),
    eof: bool = false,
    /// The main loop is answering a request it popped: from `pop` until `idle`.
    busy: bool = false,
    /// The run the main loop popped and has not finished: its `id`, whether it is
    /// running (`active`), and whether a cancel reached it before it started.
    cur_run: bool = false,
    cur_id: ?[]const u8 = null,
    active: bool = false,
    cur_cancelled: bool = false,

    fn push(self: *Queue, item: Item) !void {
        self.mu.lock();
        defer self.mu.unlock();
        try self.items.append(item);
        self.cond.signal();
    }

    fn close(self: *Queue) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.eof = true;
        self.cond.signal();
    }

    /// The next request, now the main loop's: a run becomes the one a cancel finds
    /// as current, under the same lock, so no cancel falls between queue and start.
    fn pop(self: *Queue) ?Item {
        self.mu.lock();
        defer self.mu.unlock();
        while (self.items.items.len == 0 and !self.eof) self.cond.wait(&self.mu);
        if (self.items.items.len == 0) return null;
        const it = self.items.orderedRemove(0);
        self.busy = true;
        self.cur_run = it.run;
        self.cur_id = it.id;
        self.active = false;
        self.cur_cancelled = false;
        return it;
    }

    /// The popped request is answered: a cancel naming it from now on is a no-op.
    fn idle(self: *Queue) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.busy = false;
        self.cur_run = false;
        self.cur_id = null;
        self.active = false;
        self.cur_cancelled = false;
    }

    /// Whether a request sent now would wait: one is being answered or queued.
    fn isBusy(self: *Queue) bool {
        self.mu.lock();
        defer self.mu.unlock();
        return self.busy or self.items.items.len > 0;
    }

    /// Starts the popped run, after the abort flag was reset: false when a cancel
    /// reached it first, so it never runs; from here a cancel aborts it.
    fn start(self: *Queue) bool {
        self.mu.lock();
        defer self.mu.unlock();
        if (self.cur_cancelled) return false;
        self.active = true;
        return true;
    }

    fn stop(self: *Queue) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.active = false;
    }

    /// Aborts the run the main loop is running, as `cancel` aborts it: false when
    /// none is running.
    fn abortRunning(self: *Queue) bool {
        self.mu.lock();
        defer self.mu.unlock();
        if (!self.cur_run or !self.active) return false;
        runtime.requestAbort();
        return true;
    }

    /// Cancels the run `id` names, or, with no `id`, the one running or about to,
    /// else the first queued: a running one is aborted, one popped but not started is
    /// marked to stop when it would start, and a queued one is taken out and returned,
    /// for the caller to answer `cancelled` and free. A run the kernel finished or
    /// never had is left alone.
    fn cancel(self: *Queue, id: ?[]const u8) ?Item {
        self.mu.lock();
        defer self.mu.unlock();
        if (self.cur_run and cancelNames(id, self.cur_id)) {
            if (self.active) runtime.requestAbort() else self.cur_cancelled = true;
            return null;
        }
        for (self.items.items, 0..) |it, i| if (it.run and cancelNames(id, it.id)) return self.items.orderedRemove(i);
        return null;
    }
};

/// Whether a cancel's `want` names a run of id `have`: any run when it names none.
fn cancelNames(want: ?[]const u8, have: ?[]const u8) bool {
    const w = want orelse return true;
    const h = have orelse return false;
    return std.mem.eql(u8, w, h);
}

const Out = struct {
    fd: std.posix.fd_t,
    mu: std.Thread.Mutex = .{},
    /// Where frames go instead of `fd`, for a `Host`.
    mem: ?*std.Io.Writer.Allocating = null,

    fn writeAll(self: *Out, bytes: []const u8) void {
        if (self.mem) |m| return m.writer.writeAll(bytes) catch {};
        var off: usize = 0;
        while (off < bytes.len) {
            const n = std.posix.write(self.fd, bytes[off..]) catch return;
            if (n == 0) return;
            off += n;
        }
    }

    fn data(self: *Out, id: []const u8, bytes: []const u8) void {
        var hbuf: [512]u8 = undefined;
        var w = std.Io.Writer.fixed(&hbuf);
        w.writeAll("{\"type\":\"data\",\"id\":") catch return;
        jsontext.string(&w, clip(id)) catch return;
        w.print(",\"len\":{d}}}\n", .{bytes.len}) catch return;
        self.mu.lock();
        defer self.mu.unlock();
        self.writeAll(w.buffered());
        self.writeAll(bytes);
    }

    fn line(self: *Out, bytes: []const u8) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.writeAll(bytes);
    }
};

fn clip(id: []const u8) []const u8 {
    return jsontext.clipUtf8(id, 256);
}

fn onInterrupt(_: i32) callconv(.c) void {
    runtime.requestAbort();
}

const Opts = struct {
    format: runtime.StdoutFormat = .arrow,
    max_rows: ?u64 = null,
    max_bytes: ?u64 = null,
    threads: ?usize = null,
    /// `--op-memory` and `--spill-cap`: a run's, and the most a request may ask.
    op_memory: usize = (runtime.RunOptions{}).op_memory,
    spill_cap: u64 = (runtime.RunOptions{}).spill_cap,
    /// The folder runs and the session's table LETs spill under: `--sandbox`'s own
    /// (`sandboxSpill`), else `$TMPDIR`'s.
    spill_dir: ?[]const u8 = null,
    log: runtime.LogConfig = .{},
    /// The session's catalog answers, kept across its scripts until `reset`.
    catalog: ?*runtime.CatalogCache = null,
    /// The session's idle SQL connections, kept across its scripts until `reset`.
    conn_pool: ?*runtime.ConnPool = null,
    /// The session's scan cache (`--scan-cache`), kept across its scripts until `reset`.
    scan_cache: ?*runtime.ScanCache = null,
};

/// `--store DIR`, the local copies this kernel reads (`store/copies.zig`), and what lets
/// the one that refreshes them write there.
const StoreFlags = struct {
    dir: ?[]const u8 = null,
    write: bool = false,
    keep_free: ?u64 = null,
    keep_old_s: ?u32 = null,

    /// How long an older version's files stay when `--store-keep-old` does not say.
    const default_keep_old_s = 600;

    /// Reads the flag at `args[i]`; false once a bad one is reported.
    fn take(self: *StoreFlags, args: [][:0]u8, i: *usize, stderr: *std.Io.Writer) !bool {
        const flag = args[i.*];
        if (std.mem.eql(u8, flag, "--store-write")) {
            self.write = true;
            return true;
        }
        const known = for ([_][]const u8{ "--store", "--store-keep-free", "--store-keep-old" }) |k| {
            if (std.mem.eql(u8, flag, k)) break true;
        } else false;
        if (!known) {
            try stderr.print("error: unknown option `{s}` for `kernel` — see `basalt help`\n", .{flag});
            return false;
        }
        const v = (try args_mod.nextVal(args, i, flag, stderr)) orelse return false;
        if (std.mem.eql(u8, flag, "--store")) {
            self.dir = v;
        } else if (std.mem.eql(u8, flag, "--store-keep-free")) {
            self.keep_free = (try args_mod.sizeFlag(v, flag, stderr)) orelse return false;
        } else self.keep_old_s = std.fmt.parseInt(u32, v, 10) catch {
            try stderr.print("error: --store-keep-old takes the seconds an older version's files stay, longer than any run lasts, not `{s}`\n", .{v});
            return false;
        };
        return true;
    }

    /// Opens the store for the process; false once a wrong set of flags, or a folder that
    /// cannot be made, is reported.
    fn open(self: *const StoreFlags, alloc: std.mem.Allocator, sandboxed: bool, stderr: *std.Io.Writer) !bool {
        const writes = self.write or self.keep_free != null or self.keep_old_s != null;
        if (writes and !self.write) {
            try stderr.writeAll("error: --store-keep-free and --store-keep-old are for the kernel that refreshes the store, started with --store-write\n");
            return false;
        }
        const dir = self.dir orelse {
            if (writes) try stderr.writeAll("error: --store-write needs `--store DIR`, the folder to write\n");
            return !writes;
        };
        if (self.write and sandboxed) {
            try stderr.writeAll("error: --store-write is refused with --sandbox: whoever writes the store decides what every kernel reads, so refresh it from a kernel that serves nobody\n");
            return false;
        }
        std.fs.cwd().makePath(dir) catch |e| {
            try stderr.print("error: --store `{s}`: {s}\n", .{ dir, @errorName(e) });
            return false;
        };
        try copies.use(alloc, dir);
        if (self.write) copies_refresh.allow(self.keep_free orelse 0, @as(u64, self.keep_old_s orelse default_keep_old_s) * std.time.ms_per_s);
        return true;
    }

    fn close() void {
        copies_refresh.disallow();
        copies.stop();
    }
};

pub fn cmdKernel(alloc: std.mem.Allocator, args: [][:0]u8) !u8 {
    var err_buf: [4096]u8 = undefined;
    var err_file = std.fs.File.stderr().writerStreaming(&err_buf);
    const stderr = &err_file.interface;
    defer stderr.flush() catch {};

    var fl = Flags{ .log = .{ .level = .warn, .summary = .none } };
    var catalog_cache = runtime.CatalogCache.init(alloc);
    defer catalog_cache.deinit();
    var conn_pool = runtime.ConnPool.init(alloc);
    conn_pool.max_idle_ms = runtime.session_idle_ms;
    defer conn_pool.deinit();
    var scan_cache: ?runtime.ScanCache = null;
    defer if (scan_cache) |*c| c.deinit();
    var sandbox_path: ?[]const u8 = null;
    var store = StoreFlags{};
    var max_bytes: ?u64 = null;
    var i: usize = 2;
    while (i < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], "--catalog-ttl")) {
            const v = if (i + 1 < args.len) args[i + 1] else "";
            i += 1;
            const secs = std.fmt.parseInt(u32, v, 10) catch {
                try stderr.print("error: --catalog-ttl takes the seconds a session keeps what database catalogs answered (0 keeps nothing past a script), not `{s}`\n", .{v});
                return 2;
            };
            catalog_cache.ttl_ms = @as(i64, secs) * std.time.ms_per_s;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--sandbox")) {
            sandbox_path = (try args_mod.nextVal(args, &i, "--sandbox", stderr)) orelse return 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--scan-cache")) {
            const v = (try args_mod.nextVal(args, &i, "--scan-cache", stderr)) orelse return 2;
            const n = (try args_mod.sizeFlag(v, "--scan-cache", stderr)) orelse return 2;
            scan_cache = runtime.ScanCache.init(alloc, n);
            continue;
        }
        if (std.mem.startsWith(u8, args[i], "--store")) {
            if (!try store.take(args, &i, stderr)) return 2;
            continue;
        }
        if (std.mem.eql(u8, args[i], "--max-bytes")) {
            const v = (try args_mod.nextVal(args, &i, "--max-bytes", stderr)) orelse return 2;
            max_bytes = (try args_mod.sizeFlag(v, "--max-bytes", stderr)) orelse return 2;
            continue;
        }
        if (!((try sharedFlag(args, &i, &fl, .{ .output = true, .memory = true }, stderr)) orelse return 2)) {
            try stderr.print("error: unknown option `{s}` for `kernel` — see `basalt help`\n", .{args[i]});
            return 2;
        }
    }
    const format: runtime.StdoutFormat = fl.format orelse .arrow;
    if (max_bytes != null and !format.streams()) {
        try stderr.print("error: " ++ env_mod.max_bytes_format_fmt ++ "\n", .{ "--max-bytes", @tagName(format) });
        return 2;
    }
    if (!try store.open(alloc, sandbox_path != null, stderr)) return 2;
    defer StoreFlags.close();
    var spill_buf: [std.fs.max_path_bytes]u8 = undefined;
    const spill: ?[]const u8 = if (comptime !platform.landlock) null else if (sandbox_path == null) null else (try sandboxSpill(&spill_buf, stderr)) orelse return 2;
    const opts = Opts{ .format = format, .max_rows = fl.max_rows, .max_bytes = max_bytes, .threads = fl.threads, .op_memory = fl.op_memory, .spill_cap = fl.spill_cap, .spill_dir = spill, .log = fl.log, .catalog = &catalog_cache, .conn_pool = &conn_pool, .scan_cache = if (scan_cache) |*c| c else null };

    const act = std.posix.Sigaction{ .handler = .{ .handler = onInterrupt }, .mask = std.posix.sigemptyset(), .flags = 0 };
    std.posix.sigaction(std.posix.SIG.INT, &act, null);

    var out = Out{ .fd = try std.posix.dup(std.posix.STDOUT_FILENO) };
    defer std.posix.close(out.fd);
    try std.posix.dup2(std.posix.STDERR_FILENO, std.posix.STDOUT_FILENO);

    var queue = Queue{ .items = std.array_list.Managed(Item).init(alloc) };
    defer {
        for (queue.items.items) |it| it.free(alloc);
        queue.items.deinit();
    }
    var side_q = Queue{ .items = std.array_list.Managed(Item).init(alloc) };
    defer {
        for (side_q.items.items) |it| it.free(alloc);
        side_q.items.deinit();
    }

    var decls = cli.DeclStore.init(alloc);
    defer decls.deinit();
    decls.tables.spill_dir = spill;
    var catalog = cli.Catalog.init(alloc);
    defer catalog.deinit();
    var shared = Shared{ .decls = &decls, .catalog = &catalog };
    var served: []const []const u8 = &.{};
    defer {
        for (served) |n| alloc.free(n);
        alloc.free(served);
    }
    if (sandbox_path) |path| {
        if (!try runPrelude(alloc, path, &queue, &shared, opts, stderr)) return 2;
        served = try servedTables(alloc, &decls);
        shared.sandbox = .{ .tables = served };
    }

    const side = try std.Thread.spawn(.{}, sideLoop, .{ alloc, &out, &side_q, &shared });
    defer {
        side_q.close();
        side.join();
    }
    const reader = try std.Thread.spawn(.{}, readRequests, .{ alloc, &out, &queue, &side_q });
    reader.detach();

    while (queue.pop()) |item| {
        defer item.free(alloc);
        defer pagecache.trim();
        defer queue.idle();
        const raw = item.line;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const req = std.json.parseFromSliceLeaky(Request, a, raw, .{ .ignore_unknown_fields = true }) catch {
            try reply(a, &out, null, .{ .ok = false, .@"error" = .{ .msg = "request is not a JSON object with an `op`" } });
            continue;
        };
        if (std.mem.eql(u8, req.op, "run")) {
            try runScript(alloc, a, &out, &queue, &shared, req, opts);
        } else if (isSide(req.op)) {
            try answer(alloc, a, &out, &shared, &decls, req);
        } else if (std.mem.eql(u8, req.op, "reset") and shared.sandbox != null) {
            try reply(a, &out, req.id, .{ .ok = false, .@"error" = .{ .msg = "sandbox: `reset` is refused: the prelude's tables stay for the kernel's life" } });
        } else if (std.mem.eql(u8, req.op, "reset")) {
            shared.lock.lock();
            decls.clear();
            shared.lock.unlock();
            shared.catalog_mu.lock();
            catalog.deinit();
            catalog = cli.Catalog.init(alloc);
            shared.catalog_mu.unlock();
            catalog_cache.clear();
            conn_pool.clear();
            if (scan_cache) |*c| c.clear();
            try reply(a, &out, req.id, .{ .ok = true });
        } else if (std.mem.eql(u8, req.op, "close")) {
            try reply(a, &out, req.id, .{ .ok = true });
            break;
        } else {
            const m = try msgfmt.allocPrint(a, "unknown op `{s}` — run, check, complete, hover, definition, format, catalog, cancel, reset or close", .{req.op});
            try reply(a, &out, req.id, .{ .ok = false, .@"error" = .{ .msg = m } });
        }
    }
    return 0;
}

/// What the side thread shares with the main loop: the session, which the main loop
/// alone writes, holding `lock` exclusively, and the side thread reads holding it
/// shared; and Tab's cache of what connections said, which either may fill, under
/// `catalog_mu`.
const Shared = struct {
    decls: *cli.DeclStore,
    catalog: *cli.Catalog,
    lock: std.Thread.RwLock = .{},
    catalog_mu: std.Thread.Mutex = .{},
    /// Set by `--sandbox`: every request after the prelude is checked by it.
    sandbox: ?Sandbox = null,
};

/// A kernel started `--sandbox prelude.sql`: the prelude ran first, trusted, and every
/// request is then held to `analyze.sandbox`'s rules. `tables` are the names the
/// prelude serves (views, table functions, table LETs), which a refusal offers.
const Sandbox = struct { tables: []const []const u8 };

/// Why `text` cannot be a sandbox prelude, or null: it is one file, every statement
/// of it a CREATE CONNECTION, CREATE FUNCTION, CREATE VIEW or LET, as the session
/// keeps only declarations and an included file's are not kept.
fn preludeProblem(a: std.mem.Allocator, text: []const u8) !?[]const u8 {
    if (include.includes(text)) return "a sandbox prelude is one file: write its declarations there, not through `@include`";
    for (try cli.splitStatements(a, text)) |st| {
        const ok = if (cli.declOf(st)) |id| id.kind != .param else false;
        if (!ok) return try msgfmt.allocPrint(a, "a sandbox prelude only declares (CREATE CONNECTION, CREATE FUNCTION, CREATE VIEW, LET), and `{s}` does not", .{clipText(st, 60)});
    }
    return null;
}

fn clipText(s: []const u8, n: usize) []const u8 {
    const one = std.mem.trim(u8, s[0 .. std.mem.indexOfScalar(u8, s, '\n') orelse s.len], " \t\r");
    return jsontext.clipUtf8(one, n);
}

/// The names the session serves as tables once the prelude ran: its views, table
/// functions and table LETs, in declaration order.
fn servedTables(gpa: std.mem.Allocator, decls: *const cli.DeclStore) ![]const []const u8 {
    var out = std.array_list.Managed([]const u8).init(gpa);
    for (decls.items.items) |e| {
        const table = switch (e.kind) {
            .view => true,
            .function => std.ascii.indexOfIgnoreCase(e.text, "returns table") != null,
            .let => cli.isTableLet(e.text),
            else => false,
        };
        if (table) try out.append(try gpa.dupe(u8, e.name));
    }
    return out.toOwnedSlice();
}

/// A sandboxed request's `params` as the PARAMs it reads them by, each typed by its
/// JSON value, for the trusted text ahead of the request, which declares none; null
/// when a name is not an identifier or a value not a scalar.
fn paramDecls(a: std.mem.Allocator, params: ?std.json.Value) !?[]const u8 {
    const v = params orelse return "";
    if (v != .object) return null;
    var out = std.array_list.Managed(u8).init(a);
    var it = v.object.iterator();
    while (it.next()) |kv| {
        const k = kv.key_ptr.*;
        if (k.len == 0 or !(std.ascii.isAlphabetic(k[0]) or k[0] == '_')) return null;
        for (k) |c| if (!(std.ascii.isAlphanumeric(c) or c == '_')) return null;
        const ty = switch (kv.value_ptr.*) {
            .integer => "INT",
            .float, .number_string => "FLOAT",
            .bool => "BOOL",
            .string => "STRING",
            else => return null,
        };
        try out.writer().print("PARAM {s} {s};\n", .{ k, ty });
    }
    return out.items;
}

/// The first sandbox rule `entry` breaks, placed in `script` as sent, or null.
fn sandboxRefusal(a: std.mem.Allocator, sb: Sandbox, entry: cli.Prepared, script: []const u8) !?ErrorInfo {
    const req = analyze.sandbox.Request{ .text = script, .first_line = @intCast(std.mem.count(u8, entry.text[0..entry.entry_at], "\n") + 1), .tables = sb.tables };
    const r = (try analyze.sandbox.checkText(a, req)) orelse (try analyze.sandbox.check(a, entry.prog, req)) orelse return null;
    var ei = ErrorInfo{ .msg = r.msg };
    locate(&ei, entry.text, entry.entry_at, "", r.pos, null);
    return ei;
}

const sandbox_params_msg = "`params` must be an object of scalar values whose names are identifiers";

/// Runs `--sandbox`'s prelude at `path` as the session's first script, trusted, its
/// status kept from stdout, once the kernel confined its files (`confineFiles`);
/// false, the reason told on `stderr`, when it is no prelude or does not run.
fn runPrelude(alloc: std.mem.Allocator, path: []const u8, q: *Queue, shared: *Shared, opts: Opts, stderr: *std.Io.Writer) !bool {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const text = std.fs.cwd().readFileAlloc(a, path, 8 << 20) catch |e| {
        try stderr.print("error: --sandbox `{s}`: {s}\n", .{ path, @errorName(e) });
        return false;
    };
    if (try preludeProblem(a, text)) |why| {
        try stderr.print("error: --sandbox `{s}`: {s}\n", .{ path, why });
        return false;
    }
    if (!try confineFiles(a, path, text, shared.decls, opts.spill_dir, stderr)) return false;
    var mem = std.Io.Writer.Allocating.init(a);
    var pout = Out{ .fd = -1, .mem = &mem };
    try runScript(alloc, a, &pout, q, shared, .{ .op = "run", .id = "sandbox", .script = text }, opts);
    const Told = struct { ok: bool, @"error": ?struct { msg: []const u8 = "", line: ?u32 = null, col: ?u32 = null } = null };
    const line = std.mem.trimRight(u8, mem.written(), "\n");
    const st = std.json.parseFromSliceLeaky(Told, a, line[if (std.mem.lastIndexOfScalar(u8, line, '\n')) |n| n + 1 else 0..], .{ .ignore_unknown_fields = true }) catch {
        try stderr.print("error: --sandbox `{s}`: the prelude gave no status\n", .{path});
        return false;
    };
    if (st.ok) return true;
    const e = st.@"error" orelse return false;
    try preludeError(stderr, path, if (e.line) |ln| .{ .line = ln, .col = e.col orelse 0 } else null, e.msg);
    return false;
}

fn preludeError(stderr: *std.Io.Writer, path: []const u8, pos: ?ast.Pos, msg: []const u8) !void {
    if (pos) |p| try stderr.print("error: --sandbox `{s}`, line {d}, column {d}: {s}\n", .{ path, p.line, p.col, msg }) else try stderr.print("error: --sandbox `{s}`: {s}\n", .{ path, msg });
}

/// The system files a confined kernel still reads: what name lookups read (std.net's
/// and Kerberos's), beside the CA certificates TLS verifies with (`trust.zig`).
const lookup_files = [_][]const u8{ "/etc/hosts", "/etc/resolv.conf" };

/// Confines the kernel's files (`base/landlock.zig`), before the sandbox prelude
/// `text` at `path` runs, to the files the prelude reads
/// (`analyze.sandbox.preludeFiles`), the system files `lookup_files` and TLS read,
/// and `spill`, the one folder it writes in. What `readBytes` and the lane count read
/// is read first and kept. False, the reason on `stderr`, when the prelude reads a
/// file it does not write or one that does not open; where Landlock is unavailable
/// it warns and goes on, the request rules still holding. A prelude that does not
/// parse is left to its run, which says why.
fn confineFiles(a: std.mem.Allocator, path: []const u8, text: []const u8, decls: *const cli.DeclStore, spill: ?[]const u8, stderr: *std.Io.Writer) !bool {
    var diag: include.Diag = .{};
    const entry = cli.prepareEntry(a, decls, text, &diag, null) catch |e| switch (e) {
        error.ParseFailed => return true,
        else => |x| return x,
    };
    const lead: u32 = @intCast(std.mem.count(u8, entry.text[0..entry.entry_at], "\n"));
    const files = switch (try analyze.sandbox.preludeFiles(a, entry.prog, entry.text)) {
        .files => |f| f,
        .refused => |r| {
            try preludeError(stderr, path, if (r.pos) |p| .{ .line = p.line -| lead, .col = p.col } else null, r.msg);
            return false;
        },
    };
    var rules = std.array_list.Managed(landlock.Rule).init(a);
    var named = std.array_list.Managed(?ast.Pos).init(a);
    for (files) |f| {
        if (f.optional and !exists(f.path)) continue;
        try rules.append(.{ .path = f.path });
        try named.append(.{ .line = f.pos.line -| lead, .col = f.pos.col });
    }
    var system = std.array_list.Managed([]const u8).init(a);
    try system.appendSlice(&lookup_files);
    const bundle = for (trust.system_files) |p| {
        if (exists(p)) break p;
    } else null;
    if (bundle) |p| try system.append(p) else try system.appendSlice(&trust.system_dirs);
    if (trust.envBundle(a)) |env| try system.append(env.path);
    for (system.items) |p| if (exists(p)) {
        try rules.append(.{ .path = p });
        try named.append(null);
    };
    if (spill) |s| {
        try rules.append(.{ .path = s, .write = true });
        try named.append(null);
    }
    if (copies.dirPath()) |d| {
        try rules.append(.{ .path = d });
        try named.append(null);
    }
    _ = (runtime.RunOptions{}).lanes();
    _ = platform.readBytes();
    switch (landlock.confine(rules.items)) {
        .confined => return true,
        .unavailable => |why| {
            try stderr.print("warning: --sandbox: the kernel's files are not confined, as {s}; requests are still held to the sandbox's rules\n", .{why});
            return true;
        },
        .missing => |m| {
            const at = for (rules.items, named.items) |r, p| {
                if (r.path.ptr == m.path.ptr) break p;
            } else null;
            const why = switch (m.err) {
                .NOENT => "does not exist",
                .ACCES, .PERM => "is not this user's to open",
                .NOTDIR => "has a file where its path needs a folder",
                else => @tagName(m.err),
            };
            const msg = try msgfmt.allocPrint(a, "`{s}` {s}, and a sandboxed kernel reads only the files and folders its prelude names that stand when it starts", .{ m.path, why });
            try preludeError(stderr, path, at, msg);
            return false;
        },
        .failed => |f| {
            try stderr.print("error: --sandbox: {s} failed ({s}), so the kernel cannot confine its files\n", .{ f.call, @tagName(f.err) });
            return false;
        },
    }
}

fn exists(p: []const u8) bool {
    std.fs.cwd().access(p, .{}) catch return false;
    return true;
}

/// `--sandbox`'s spill folder, `$TMPDIR/basalt-sandbox-<uid>` (`/tmp` without
/// TMPDIR), made private to this user the first time and kept, as every run spills
/// in a folder of its own under it: the one folder a confined kernel writes in. Null,
/// the reason on `stderr`, when it cannot be made or is not this user's alone.
fn sandboxSpill(buf: []u8, stderr: *std.Io.Writer) !?[]const u8 {
    const base = std.mem.trimRight(u8, platform.getenv("TMPDIR") orelse "/tmp", "/");
    const uid = std.os.linux.getuid();
    const dir = std.fmt.bufPrint(buf, "{s}/basalt-sandbox-{d}", .{ base, uid }) catch {
        try stderr.print("error: --sandbox: $TMPDIR is too long a path to spill under\n", .{});
        return null;
    };
    std.posix.mkdir(dir, 0o700) catch |e| if (e != error.PathAlreadyExists) {
        try stderr.print("error: --sandbox: cannot make its spill folder `{s}`: {s}\n", .{ dir, @errorName(e) });
        return null;
    };
    const st = std.posix.fstatat(std.posix.AT.FDCWD, dir, std.posix.AT.SYMLINK_NOFOLLOW) catch |e| {
        try stderr.print("error: --sandbox: cannot read its spill folder `{s}`: {s}\n", .{ dir, @errorName(e) });
        return null;
    };
    if (!std.posix.S.ISDIR(st.mode) or st.uid != uid or st.mode & 0o077 != 0) {
        try stderr.print("error: --sandbox: `{s}` is not a folder this user alone owns and opens, so the kernel will not spill in it; remove it, or set TMPDIR to another folder\n", .{dir});
        return null;
    }
    return dir;
}

/// The requests that only read the session, which the side thread answers while a
/// script runs.
const side_ops = [_][]const u8{ "check", "complete", "hover", "definition", "format", "catalog" };

fn isSide(op: []const u8) bool {
    for (side_ops) |o| if (std.mem.eql(u8, o, op)) return true;
    return false;
}

/// Answers one of `side_ops` against `decls`, from either thread.
fn answer(gpa: std.mem.Allocator, a: std.mem.Allocator, out: *Out, shared: *Shared, decls: *const cli.DeclStore, req: Request) !void {
    if (std.mem.eql(u8, req.op, "check")) return checkScript(a, out, decls, shared.sandbox, req);
    if (shared.sandbox != null and !std.mem.eql(u8, req.op, "format") and !std.mem.eql(u8, req.op, "catalog")) {
        const m = try msgfmt.allocPrint(a, "sandbox: `{s}` is not answered, as it shows the prelude's declarations; `check` says what a request may do", .{req.op});
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = m } });
    }
    if (std.mem.eql(u8, req.op, "format")) return formatScript(a, out, decls, req);
    if (std.mem.eql(u8, req.op, "catalog")) return reply(a, out, req.id, .{ .ok = true, .catalog = try cli.catalogJson() });
    shared.catalog_mu.lock();
    defer shared.catalog_mu.unlock();
    if (std.mem.eql(u8, req.op, "complete")) return completeScript(gpa, a, out, decls, shared.catalog, req);
    return lookupScript(gpa, a, out, decls, shared.catalog, req);
}

/// The side thread: what the reader routes here while the main loop is busy,
/// answered at once from a copy of the session as it stands, with no connection
/// asked, as one may be busy with a script: what connections said before is still
/// offered.
fn sideLoop(alloc: std.mem.Allocator, out: *Out, q: *Queue, shared: *Shared) void {
    while (q.pop()) |item| {
        defer item.free(alloc);
        const raw = item.line;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var req = std.json.parseFromSliceLeaky(Request, a, raw, .{ .ignore_unknown_fields = true }) catch continue;
        req.connect = false;
        shared.lock.lockShared();
        var snap = shared.decls.clone(alloc) catch {
            shared.lock.unlockShared();
            continue;
        };
        shared.lock.unlockShared();
        defer snap.deinit();
        answer(alloc, a, out, shared, &snap, req) catch {};
    }
}

/// Every problem in a cell, in `basalt check --format json`'s shape, against the
/// session and the given `tables`. Nothing runs or connects; the cell's own
/// declarations are checked, not kept.
fn checkScript(a: std.mem.Allocator, out: *Out, decls: *const cli.DeclStore, sb: ?Sandbox, req: Request) !void {
    const script = req.script orelse
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`check` needs a `script`" } });
    var extra: []const u8 = "";
    if (sb) |box| {
        if (include.includes(script))
            return replyDiagnostics(a, out, req, &.{.{ .info = .{ .msg = "sandbox: a request includes no file; `@include` is refused" } }});
        extra = (try paramDecls(a, req.params)) orelse
            return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = sandbox_params_msg } });
        var pdiag: include.Diag = .{};
        if (cli.prepareEntryWith(a, decls, extra, script, &pdiag, null)) |entry| {
            if (try sandboxRefusal(a, box, entry, script)) |refused| {
                var ei = refused;
                if (req.utf16) inUnits(a, &ei, script);
                return replyDiagnostics(a, out, req, &.{.{ .info = ei }});
            }
        } else |e| if (e == error.OutOfMemory) return e;
    }
    const known = knownTables(a, req.tables) catch |e| switch (e) {
        error.OutOfMemory => return e,
        error.BadTables => return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`tables` must be a list of names, or of {\"name\": …, \"columns\": [{\"name\": …, \"type\": …}]}" } }),
        error.BadType => return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "a `tables` column has a type basalt does not know (int, float, decimal(p,s), string, bool, date, time, timestamp, bytes)" } }),
    };
    const params = paramArgs(a, req.params) catch
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`params` must be an object of scalar values" } });
    const overrides = try a.alloc(analyze.ParamOverride, params.len);
    for (params, overrides) |p, *o| o.* = .{ .name = p.key, .value = p.val };

    const st = try cli.sessionTextWith(a, decls, extra, script);
    const held = try @constCast(&decls.tables).facts(a);
    const issues = try cli.checkText(a, st.text, "<repl>", ".", .{ .overrides = overrides, .known = known, .held = held, .held_lets = try cli.heldLetsBut(a, decls, st.pending), .declarations_only = true, .strict_params = .request });

    const diags = try a.alloc(Diagnostic, issues.len);
    for (issues, diags) |is, *d| {
        var e = ErrorInfo{ .msg = is.msg };
        locate(&e, st.text, st.entry_at, is.file orelse "", is.pos, is.end);
        if (req.utf16) inUnits(a, &e, script);
        d.* = .{ .info = e, .warning = is.warning };
    }
    return replyDiagnostics(a, out, req, diags);
}

/// One problem a `check` reports, placed in the script as sent.
const Diagnostic = struct { info: ErrorInfo, warning: bool = false };

/// A `check`'s status: its `diagnostics`, as `check --format json` writes them.
fn replyDiagnostics(a: std.mem.Allocator, out: *Out, req: Request, diags: []const Diagnostic) !void {
    var aw = std.Io.Writer.Allocating.init(a);
    const w = &aw.writer;
    try w.writeByte('[');
    for (diags, 0..) |d, k| {
        const e = d.info;
        if (k > 0) try w.writeByte(',');
        try w.print("{{\"level\":\"{s}\",\"msg\":", .{if (d.warning) "warning" else "error"});
        try jsontext.string(w, e.msg);
        try w.writeAll(",\"file\":");
        try jsontext.string(w, e.file orelse "script");
        if (e.line) |ln| try w.print(",\"line\":{d},\"col\":{d}", .{ ln, e.col.? });
        if (e.end_line) |ln| try w.print(",\"end_line\":{d},\"end_col\":{d}", .{ ln, e.end_col.? });
        try w.writeAll(",\"class\":\"permanent\"}");
    }
    try w.writeByte(']');
    try reply(a, out, req.id, .{ .ok = true, .diagnostics = aw.written() });
}

fn knownTables(a: std.mem.Allocator, v: ?std.json.Value) error{ OutOfMemory, BadTables, BadType }![]const analyze.KnownTable {
    const list = switch (v orelse return &.{}) {
        .array => |arr| arr.items,
        .null => return &.{},
        else => return error.BadTables,
    };
    const out = try a.alloc(analyze.KnownTable, list.len);
    for (list, out) |item, *k| switch (item) {
        .string => |n| k.* = .{ .name = n },
        .object => |o| {
            const name = switch (o.get("name") orelse return error.BadTables) {
                .string => |n| n,
                else => return error.BadTables,
            };
            k.* = .{ .name = name };
            const cols = switch (o.get("columns") orelse continue) {
                .array => |arr| arr.items,
                .null => continue,
                else => return error.BadTables,
            };
            const fields = try a.alloc(types.Schema.Field, cols.len);
            for (cols, fields) |c, *f| {
                const co = switch (c) {
                    .object => |x| x,
                    else => return error.BadTables,
                };
                const cn = switch (co.get("name") orelse return error.BadTables) {
                    .string => |n| n,
                    else => return error.BadTables,
                };
                const tn = switch (co.get("type") orelse return error.BadTables) {
                    .string => |t| t,
                    else => return error.BadTables,
                };
                const ty = parser.parseTypeStr(a, tn) orelse return error.BadType;
                f.* = .{ .name = cn, .ty = ty.asNullable() };
            }
            k.schema = .{ .fields = fields };
        },
        else => return error.BadTables,
    };
    return out;
}

fn completeScript(gpa: std.mem.Allocator, a: std.mem.Allocator, out: *Out, decls: *const cli.DeclStore, catalog: *cli.Catalog, req: Request) !void {
    const script = req.script orelse "";
    const at = if (req.pos) |p| (if (req.utf16) utf16.unitToByte(script, p) else p) else script.len;
    if (at > script.len)
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`pos` is past the end of `script`" } });
    var scope = try cli.scopeFor(gpa, a, decls, script);
    defer scope.deinit();
    const cx = cli.Completer{ .gpa = gpa, .decls = &scope, .catalog = catalog, .connect = req.connect };
    const offer = try cli.suggestFor(a, &cx, script, at);
    var aw = std.Io.Writer.Allocating.init(a);
    try cli.writeOfferIn(&aw.writer, offer, at, script, req.utf16);
    try reply(a, out, req.id, .{ .ok = true, .complete = aw.written() });
}

/// `hover` and `definition`: what the name at `pos` is, and where it is declared,
/// against the session, the script's own declarations and its includes' exports.
/// Nothing runs; connections are asked as `complete` asks them.
fn lookupScript(gpa: std.mem.Allocator, a: std.mem.Allocator, out: *Out, decls: *const cli.DeclStore, catalog: *cli.Catalog, req: Request) !void {
    const script = req.script orelse "";
    const at = if (req.pos) |p| (if (req.utf16) utf16.unitToByte(script, p) else p) else script.len;
    if (at > script.len)
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`pos` is past the end of `script`" } });
    var scope = try cli.scopeFor(gpa, a, decls, script);
    defer scope.deinit();
    const cx = cli.Completer{ .gpa = gpa, .decls = &scope, .catalog = catalog, .connect = req.connect };
    const found = try cli.resolveName(a, &cx, decls, script, at, req.params);
    var aw = std.Io.Writer.Allocating.init(a);
    if (std.mem.eql(u8, req.op, "hover")) {
        try cli.writeHover(&aw.writer, found, script, req.utf16);
        return reply(a, out, req.id, .{ .ok = true, .hover = aw.written() });
    }
    try cli.writeDefinition(&aw.writer, found, req.utf16);
    try reply(a, out, req.id, .{ .ok = true, .definition = aw.written() });
}

/// `format`: the script laid out, checked to read as it did after the session's
/// declarations (less those it declares anew), with `tables` as `check` takes them;
/// refused with why, where the script does not parse, or when the layout would read
/// differently. Nothing runs.
fn formatScript(a: std.mem.Allocator, out: *Out, decls: *const cli.DeclStore, req: Request) !void {
    const script = req.script orelse
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`format` needs a `script`" } });
    var own = std.array_list.Managed(cli.DeclId).init(a);
    for (try cli.splitStatements(a, script)) |st| if (cli.declOf(st)) |d| try own.append(d);
    var prelude = std.array_list.Managed(u8).init(a);
    for (decls.items.items) |e| {
        const shadowed = for (own.items) |d| {
            if (d.kind == e.kind and std.ascii.eqlIgnoreCase(d.name, e.name)) break true;
        } else false;
        if (shadowed) continue;
        try prelude.appendSlice(e.text);
        try prelude.appendSlice(";\n");
    }
    const known = knownTables(a, req.tables) catch |e| switch (e) {
        error.OutOfMemory => return e,
        error.BadTables, error.BadType => return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`tables` must be a list of names, or of {\"name\": …, \"columns\": [{\"name\": …, \"type\": …}]}" } }),
    };
    const names = try a.alloc([]const u8, known.len);
    for (known, names) |k, *n| n.* = k.name;
    switch (try cli.formatScript(a, script, "<repl>", ".", prelude.items, names)) {
        .ok => |text| {
            var aw = std.Io.Writer.Allocating.init(a);
            try jsontext.string(&aw.writer, text);
            try reply(a, out, req.id, .{ .ok = true, .formatted = aw.written() });
        },
        .refused => |r| {
            var e = ErrorInfo{ .msg = r.msg };
            if (r.file.len > 0) e.file = if (std.mem.eql(u8, r.file, "<repl>")) "script" else r.file;
            if (r.line > 0) {
                e.line = r.line;
                e.col = r.col;
            }
            if (req.utf16) inUnits(a, &e, script);
            try reply(a, out, req.id, .{ .ok = false, .@"error" = e });
        },
    }
}

/// `part` as a slice of the script as sent: a slice of it already, or of the
/// prelude-and-script text, whose script part keeps the script's offsets.
fn inScript(script: []const u8, entry: cli.Prepared, part: []const u8) ?[]const u8 {
    if (cli.sliceAt(script, part) != null) return part;
    const off = cli.sliceAt(entry.text, part) orelse return null;
    if (off < entry.entry_at or off - entry.entry_at + part.len > script.len) return null;
    return script[off - entry.entry_at ..][0..part.len];
}

/// Where a declaration a script makes stands in the script as sent, for the session
/// to answer `definition` with.
fn declaredAt(id: []const u8, script: []const u8, entry: cli.Prepared, stmt: []const u8) cli.Origin {
    const d = cli.declOf(stmt) orelse return .{ .file = "session", .id = id };
    const name = inScript(script, entry, d.name) orelse return .{ .file = "session", .id = id };
    return cli.originIn("session", id, script, name);
}

/// A declaration with the comments above it, back to the statement before, which
/// the session keeps as its doc: the parse starts a statement past them.
fn withComments(script: []const u8, entry: cli.Prepared, stmt: []const u8) []const u8 {
    const own = inScript(script, entry, stmt) orelse return stmt;
    const off = cli.sliceAt(script, own).?;
    var from: usize = 0;
    while (cli.nextTopSemi(script, from)) |semi| {
        if (semi >= off) break;
        from = semi + 1;
    }
    return std.mem.trim(u8, script[from .. off + own.len], " \t\r\n");
}

/// Reads requests: a cancel acts at once (`Queue.cancel`), and a queued run it takes
/// out is answered here, `cancelled`; while the main loop is busy, with a script
/// running or about to, or anything else answered or queued, one of `side_ops` goes
/// to the side thread; anything else waits its turn on the main loop, a run marked
/// with its `id`.
fn readRequests(alloc: std.mem.Allocator, out: *Out, q: *Queue, side_q: *Queue) void {
    defer q.close();
    defer side_q.close();
    var buf: [64 * 1024]u8 = undefined;
    var fr = std.fs.File.stdin().readerStreaming(&buf);
    const r = &fr.interface;
    var acc = std.Io.Writer.Allocating.init(alloc);
    defer acc.deinit();
    while (true) {
        acc.clearRetainingCapacity();
        _ = r.streamDelimiterEnding(&acc.writer, '\n') catch return;
        const t = std.mem.trim(u8, acc.written(), " \t\r\n");
        if (t.len > 0) {
            const h = headOf(alloc, t);
            defer h.free(alloc);
            if (std.mem.eql(u8, h.op, "cancel")) {
                if (q.cancel(h.id)) |dropped| answerDropped(alloc, out, dropped);
            } else {
                const line = alloc.dupe(u8, t) catch return;
                const run = std.mem.eql(u8, h.op, "run");
                const id: ?[]u8 = if (run) (if (h.id) |x| (alloc.dupe(u8, x) catch null) else null) else null;
                const item = Item{ .line = line, .run = run, .id = id };
                const to = if (q.isBusy() and isSide(h.op)) side_q else q;
                to.push(item) catch {
                    item.free(alloc);
                    return;
                };
            }
        }
        _ = r.takeByte() catch return;
        stdin_read.store(fr.pos, .monotonic);
    }
}

/// A queued run a cancel took out, answered `cancelled` without running, and freed.
fn answerDropped(alloc: std.mem.Allocator, out: *Out, item: Item) void {
    defer item.free(alloc);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    reply(arena.allocator(), out, item.id, .{ .ok = false, .cancelled = true }) catch {};
}

/// A request line's `op` and `id`, owned by `alloc`; an empty op for a line that is
/// not a JSON object with one, which the main loop then refuses.
const Head = struct {
    op: []u8,
    id: ?[]u8,

    fn free(self: Head, gpa: std.mem.Allocator) void {
        gpa.free(self.op);
        if (self.id) |x| gpa.free(x);
    }
};

fn headOf(alloc: std.mem.Allocator, line: []const u8) Head {
    const C = struct { op: []const u8, id: ?[]const u8 = null };
    const none = Head{ .op = &.{}, .id = null };
    const p = std.json.parseFromSlice(C, alloc, line, .{ .ignore_unknown_fields = true }) catch return none;
    defer p.deinit();
    const op = alloc.dupe(u8, p.value.op) catch return none;
    const id: ?[]u8 = if (p.value.id) |x| (alloc.dupe(u8, x) catch null) else null;
    return .{ .op = op, .id = id };
}

const ErrorInfo = struct {
    msg: []const u8,
    file: ?[]const u8 = null,
    line: ?u32 = null,
    col: ?u32 = null,
    end_line: ?u32 = null,
    end_col: ?u32 = null,
    transient: bool = false,
    thrown: ?bool = null,
};

const Declared = struct { kind: []const u8, name: []const u8, table: ?bool = null, rows: ?u64 = null };

/// What the session holds of each table LET `declared` names: its rows, once a run
/// gave them.
fn heldRows(declared: []Declared, decls: *cli.DeclStore) void {
    for (declared) |*d| if (d.table != null) {
        if (decls.tables.find(d.name)) |t| d.rows = t.rows;
    };
}

const Status = struct {
    ok: bool,
    cancelled: bool = false,
    /// The limit a cancelled run was stopped at (`Limit`), when one stopped it.
    limit: ?Limit = null,
    elapsed_ms: ?u64 = null,
    declared: ?[]const Declared = null,
    results: ?[]const ResultFrame = null,
    loads: ?Loads = null,
    @"error": ?ErrorInfo = null,
    complete: ?[]const u8 = null,
    diagnostics: ?[]const u8 = null,
    catalog: ?[]const u8 = null,
    hover: ?[]const u8 = null,
    definition: ?[]const u8 = null,
    formatted: ?[]const u8 = null,
    scan_cache: ?runtime.ScanCache.Stats = null,
    store: ?copies.Counts = null,
    cost: ?Cost = null,
};

fn anyTruncated(results: ?[]const ResultFrame) bool {
    for (results orelse return false) |r| if (r.truncated) return true;
    return false;
}

fn reply(a: std.mem.Allocator, out: *Out, id: ?[]const u8, st: Status) !void {
    var aw = std.Io.Writer.Allocating.init(a);
    const w = &aw.writer;
    try w.writeAll("{\"type\":\"status\",\"id\":");
    if (id) |s| try jsontext.string(w, clip(s)) else try w.writeAll("null");
    try w.print(",\"ok\":{},\"cancelled\":{},\"truncated\":{}", .{ st.ok, st.cancelled, anyTruncated(st.results) });
    if (st.limit) |l| try w.print(",\"limit\":\"{s}\"", .{@tagName(l)});
    if (st.elapsed_ms) |ms| try w.print(",\"elapsed_ms\":{d}", .{ms});
    if (st.declared) |d| {
        try w.writeAll(",\"declared\":");
        try writeObjects(w, d);
    }
    if (st.results) |r| {
        try w.writeAll(",\"results\":");
        try writeObjects(w, r);
    }
    if (st.loads) |l| {
        try w.writeAll(",\"loads\":[");
        for (l.list, 0..) |ld, k| {
            try w.writeAll(if (k > 0) ",{" else "{");
            try writeLoadFields(w, ld);
            try w.writeByte('}');
        }
        const s = l.summary;
        try w.print("],\"loads_ok\":{d},\"loads_failed\":{d},\"rows_read\":{d},\"rows_loaded\":{d},\"lanes\":{d}", .{ s.loads, s.loads_failed, s.rows_read, s.rows_loaded orelse 0, s.threads });
        try w.writeAll(",\"changes\":");
        try writeObjects(w, l.changes);
        var changed: u64 = 0;
        for (l.changes) |c| changed += c.rows orelse 0;
        try w.print(",\"rows_changed\":{d}", .{changed});
    }
    if (st.scan_cache) |c| try w.print(",\"scan_cache\":{{\"hits\":{d},\"misses\":{d},\"bytes\":{d},\"entries\":{d}}}", .{ c.hits, c.misses, c.bytes, c.entries });
    if (st.store) |c| try w.print(",\"store\":{{\"copy\":{d},\"source\":{d}}}", .{ c.copy, c.source });
    if (st.cost) |c| {
        try w.writeAll(",\"cost\":");
        try writeObject(w, c);
    }
    if (st.complete) |c| {
        try w.writeAll(",\"complete\":");
        try w.writeAll(c);
    }
    if (st.diagnostics) |d| {
        try w.writeAll(",\"diagnostics\":");
        try w.writeAll(d);
    }
    inline for (.{ "catalog", "hover", "definition", "formatted" }) |f| if (@field(st, f)) |raw| {
        try w.writeAll(",\"" ++ f ++ "\":");
        try w.writeAll(raw);
    };
    if (st.@"error") |e| {
        try w.writeAll(",\"error\":");
        try writeObject(w, e);
    }
    try w.writeAll("}\n");
    out.line(aw.written());
}

/// Maps a position in prelude + script back to the script as the frontend sent
/// it; a position inside the prelude belongs to the session.
fn locate(e: *ErrorInfo, prepared_text: []const u8, entry_at: usize, label: []const u8, pos: ?ast.Pos, end: ?ast.Pos) void {
    const p = pos orelse return;
    if (p.line == 0) return;
    var base: u32 = 0;
    if (label.len > 0 and !std.mem.eql(u8, label, "<repl>")) {
        e.file = label;
    } else {
        base = @intCast(std.mem.count(u8, prepared_text[0..@min(entry_at, prepared_text.len)], "\n"));
        if (p.line <= base) {
            e.file = "session";
            return;
        }
        e.file = "script";
    }
    e.line = p.line - base;
    e.col = p.col;
    if (end) |x| if (x.line > base) {
        e.end_line = x.line - base;
        e.end_col = x.col;
    };
}

/// Column `col` (bytes, from 1) of line `line` of `text` in UTF-16 units; a column
/// past the line's end keeps its excess, and one past the text is left as it is.
fn unitCol(text: []const u8, line: u32, col: u32) u32 {
    if (line == 0 or col == 0) return col;
    var start: usize = 0;
    var n: u32 = 1;
    while (n < line) : (n += 1) start = (std.mem.indexOfScalarPos(u8, text, start, '\n') orelse return col) + 1;
    const end = std.mem.indexOfScalarPos(u8, text, start, '\n') orelse text.len;
    const off = @min(col - 1, end - start);
    return @intCast(utf16.byteToUnit(text[start..end], off) + 1 + (col - 1 - off));
}

/// An error's columns in UTF-16 units of the text it is placed in: the script as
/// sent, or an included file, read again; a session's has none.
fn inUnits(a: std.mem.Allocator, e: *ErrorInfo, script: []const u8) void {
    const file = e.file orelse "script";
    const text = if (std.mem.eql(u8, file, "script"))
        script
    else if (std.mem.eql(u8, file, "session"))
        return
    else
        std.fs.cwd().readFileAlloc(a, file, 8 << 20) catch return;
    if (e.line) |ln| if (e.col) |c| {
        e.col = unitCol(text, ln, c);
    };
    if (e.end_line) |ln| if (e.end_col) |c| {
        e.end_col = unitCol(text, ln, c);
    };
}

fn paramArgs(a: std.mem.Allocator, v: ?std.json.Value) ![]runtime.ParamArg {
    const obj = switch (v orelse return &.{}) {
        .object => |o| o,
        else => return error.BadParams,
    };
    var out = std.array_list.Managed(runtime.ParamArg).init(a);
    var it = obj.iterator();
    while (it.next()) |kv| {
        const val: []const u8 = switch (kv.value_ptr.*) {
            .string => |s| s,
            .integer => |n| try msgfmt.allocPrint(a, "{d}", .{n}),
            .float => |f| try msgfmt.allocPrint(a, "{d}", .{f}),
            .number_string => |s| s,
            .bool => |b| if (b) "true" else "false",
            .null => "",
            else => return error.BadParams,
        };
        try out.append(.{ .key = kv.key_ptr.*, .val = val });
    }
    return out.items;
}

/// What a `run` request's run may use: the kernel's flags, or less where the request
/// asks for less (`limitsFor`).
const Limits = struct {
    max_bytes: ?u64,
    op_memory: usize,
    spill_cap: u64,
    timeout_ms: ?u64 = null,
    max_scan_bytes: ?u64 = null,
};

/// A request's limits, or why they are refused before anything runs.
const Asked = union(enum) { ok: Limits, refused: []const u8 };

/// What the host can watch a run by: a thread of its own (`Watch`), and the bytes
/// the process reads (`platform.readBytes`).
const Can = struct { watch: bool, read_bytes: bool };

fn limitsFor(a: std.mem.Allocator, req: Request, opts: Opts, format: runtime.StdoutFormat, can: Can) !Asked {
    var l = Limits{ .max_bytes = opts.max_bytes, .op_memory = opts.op_memory, .spill_cap = opts.spill_cap, .timeout_ms = req.timeout_ms };
    l.max_scan_bytes = sizeField(req.max_scan_bytes) catch return .{ .refused = "`max_scan_bytes` must be a byte count or a size such as 256MB, 8GB or 2GiB" };
    inline for (.{ "timeout_ms", "max_scan_bytes" }) |f| if (@field(l, f) != null and !can.watch)
        return .{ .refused = "`" ++ f ++ "` needs a thread to watch the run, and this host runs each request on its one thread: leave it out" };
    if (l.max_scan_bytes != null and !can.read_bytes)
        return .{ .refused = "`max_scan_bytes` needs the bytes the process reads, which this platform does not count (Linux's /proc/self/io): leave it out" };
    l.max_bytes = (sizeField(req.max_bytes) catch return .{ .refused = "`max_bytes` must be a byte count or a size such as 256MB, 8GB or 2GiB" }) orelse opts.max_bytes;
    if (l.max_bytes != null and !format.streams())
        return .{ .refused = try msgfmt.allocPrint(a, env_mod.max_bytes_format_fmt, .{ "`max_bytes`", @tagName(format) }) };
    var mem: u64 = opts.op_memory;
    if (try sizeWithin(a, req.op_memory, "op_memory", "--op-memory", &mem)) |why| return .{ .refused = why };
    l.op_memory = @intCast(mem);
    if (try sizeWithin(a, req.spill_cap, "spill_cap", "--spill-cap", &l.spill_cap)) |why| return .{ .refused = why };
    return .{ .ok = l };
}

/// A request's size `field`, a byte count or a size as the flags take one (`256MB`),
/// put in `at`, which holds the kernel's own `flag` and the most it may be; a refusal
/// when it is neither, or more.
fn sizeWithin(a: std.mem.Allocator, v: ?std.json.Value, comptime field: []const u8, comptime flag: []const u8, at: *u64) !?[]const u8 {
    const n = sizeField(v) catch return "`" ++ field ++ "` must be a byte count or a size such as 256MB, 8GB or 2GiB";
    const got = n orelse return null;
    if (got > at.*) return try msgfmt.allocPrint(a, "`" ++ field ++ "` {s} is above this kernel's " ++ flag ++ " {s}: a request may ask at most what the kernel was started with", .{ try sizeText(a, got), try sizeText(a, at.*) });
    at.* = got;
    return null;
}

/// A size field's bytes, null when it is absent.
fn sizeField(v: ?std.json.Value) error{BadSize}!?u64 {
    return switch (v orelse return null) {
        .null => null,
        .integer => |n| std.math.cast(u64, n) orelse error.BadSize,
        .number_string, .string => |t| env_mod.parseByteSize(t) orelse error.BadSize,
        else => error.BadSize,
    };
}

/// `n` bytes exactly, in the largest unit that holds it whole: `2 GB`, `256 MB`, `1500 bytes`.
fn sizeText(a: std.mem.Allocator, n: u64) ![]const u8 {
    const units = [_]struct { u6, []const u8 }{ .{ 40, "TB" }, .{ 30, "GB" }, .{ 20, "MB" }, .{ 10, "KB" } };
    for (units) |u| {
        const one = @as(u64, 1) << u[0];
        if (n >= one and n % one == 0) return msgfmt.allocPrint(a, "{d} {s}", .{ n >> u[0], u[1] });
    }
    return msgfmt.allocPrint(a, "{d} bytes", .{n});
}

fn declaresLet(pending: []const cli.Pending) bool {
    for (pending) |p| if (p.id.kind == .let) return true;
    return false;
}

/// After a failed run, each LET the entry declared that the run gave no value or
/// rows taken back out of the session, so later entries do not run it again and
/// fail as it did; `declared` without them.
fn forgetUnset(decls: *cli.DeclStore, kept: []const cli.Pending, declared: []Declared, freezer: *const cli.LetFreezer) []Declared {
    var n: usize = 0;
    for (kept, declared) |p, d| {
        if (p.id.kind == .let and !freezer.gave(p.id.name) and decls.tables.find(p.id.name) == null) {
            decls.forget(.let, p.id.name);
            continue;
        }
        declared[n] = d;
        n += 1;
    }
    return declared[0..n];
}

fn pump(out: *Out, fd: std.posix.fd_t, id: []const u8, sent: *std.atomic.Value(u64)) void {
    var buf: [64 * 1024]u8 = undefined;
    while (true) {
        const n = std.posix.read(fd, &buf) catch return;
        if (n == 0) return;
        out.data(id, buf[0..n]);
        _ = sent.fetchAdd(n, .monotonic);
    }
}

/// The bytes the stdin thread has read of requests, its reader's position: the
/// kernel's own reads, which a run's `bytes_read` leaves out.
var stdin_read: std.atomic.Value(u64) = .init(0);

/// What a run cost the process: CPU time, the bytes it read from files, objects,
/// URLs and databases, the bytes of its output, and the row groups its Parquet reads
/// read and skipped. `cpu_ms` and `bytes_read` are null where the platform cannot
/// tell (`platform.cpuMicros`, `platform.readBytes`).
const Cost = struct {
    cpu_ms: ?u64,
    bytes_read: ?u64,
    bytes_out: u64,
    row_groups_read: u64,
    row_groups_skipped: u64,
};

/// The process's counters as a request starts, its cost their growth: every read the
/// process made, less the kernel's own of stdin and of the pipe it forwards output
/// through, plus what reads took from mapped files, which no syscall counts.
const Meter = struct {
    cpu_us: ?u64,
    read: ?u64,
    mapped: u64,
    stdin: u64,

    fn start() Meter {
        return .{ .cpu_us = platform.cpuMicros(), .read = platform.readBytes(), .mapped = filemap.read_through.load(.monotonic), .stdin = stdin_read.load(.monotonic) };
    }

    /// The bytes read since `start`, `out_bytes` of output forwarded through the pipe
    /// so far: a run's `bytes_read`, at its end or while it goes.
    fn readSince(self: Meter, out_bytes: u64) ?u64 {
        const r0 = self.read orelse return null;
        const r = platform.readBytes() orelse return null;
        return (r -| r0) -| (stdin_read.load(.monotonic) -| self.stdin) -| out_bytes +| (filemap.read_through.load(.monotonic) -| self.mapped);
    }

    fn cost(self: Meter, out_bytes: u64, summary: ?obs.Summary) Cost {
        const cpu: ?u64 = if (self.cpu_us) |t0| (if (platform.cpuMicros()) |t| (t -| t0) / std.time.us_per_ms else null) else null;
        const pd = if (summary) |sm| sm.pushdown else obs.Summary.Pushdown{};
        return .{ .cpu_ms = cpu, .bytes_read = self.readSince(out_bytes), .bytes_out = out_bytes, .row_groups_read = pd.row_groups -| pd.row_groups_skipped, .row_groups_skipped = pd.row_groups_skipped };
    }
};

/// How often a run's `Watch` looks at its clock and the bytes it has read.
const watch_ms = 25;

/// The limit a `Watch` cancelled a run at, its status's `limit`.
const Limit = enum { timeout, max_scan_bytes };

/// A run's `timeout_ms` and `max_scan_bytes`, watched on a thread of its own every
/// `watch_ms` while the run goes: past its deadline, or once it has read that many
/// bytes (`Meter.readSince`, its `cost.bytes_read`), the running run is aborted as a
/// `cancel` aborts it, and `stop` names the limit. No thread when neither is set.
const Watch = struct {
    q: *Queue,
    meter: Meter,
    deadline_ms: ?i64 = null,
    max_scan: ?u64 = null,
    /// The bytes of output the run's capture forwarded, which its reads of the pipe count.
    sent: ?*const std.atomic.Value(u64) = null,
    done: std.Thread.ResetEvent = .{},
    fired: ?Limit = null,
    thread: ?std.Thread = null,

    fn start(self: *Watch) !void {
        if (self.deadline_ms == null and self.max_scan == null) return;
        self.thread = try std.Thread.spawn(.{}, loop, .{self});
    }

    fn loop(self: *Watch) void {
        while (true) {
            if (self.done.timedWait(watch_ms * std.time.ns_per_ms)) |_| return else |_| {}
            const hit = self.over() orelse continue;
            if (self.q.abortRunning()) self.fired = hit;
            return;
        }
    }

    fn over(self: *const Watch) ?Limit {
        if (self.deadline_ms) |d| if (std.time.milliTimestamp() >= d) return .timeout;
        if (self.max_scan) |most| if (self.meter.readSince(if (self.sent) |s| s.load(.monotonic) else 0)) |n| if (n >= most) return .max_scan_bytes;
        return null;
    }

    /// Ends the watch: the limit that cancelled the run, if one did.
    fn stop(self: *Watch) ?Limit {
        self.done.set();
        if (self.thread) |t| t.join();
        self.thread = null;
        return self.fired;
    }
};

const Loads = struct { list: []const runtime.LoadDone, changes: []const runtime.ChangeDone = &.{}, summary: obs.Summary };

/// A flat struct as the object std.json.Stringify writes for it, null fields left
/// out, with its strings through `jsontext` so text that is not UTF-8 stays JSON.
fn writeObject(w: *std.Io.Writer, v: anytype) !void {
    var first = true;
    try w.writeByte('{');
    inline for (std.meta.fields(@TypeOf(v))) |f| {
        const opt = @typeInfo(f.type) == .optional;
        const x = @field(v, f.name);
        if (!opt or x != null) {
            if (!first) try w.writeByte(',');
            first = false;
            try jsontext.key(w, f.name);
            const y = if (opt) x.? else x;
            switch (@TypeOf(y)) {
                []const u8 => try jsontext.string(w, y),
                bool => try w.writeAll(if (y) "true" else "false"),
                else => try w.print("{d}", .{y}),
            }
        }
    }
    try w.writeByte('}');
}

fn writeObjects(w: *std.Io.Writer, items: anytype) !void {
    try w.writeByte('[');
    for (items, 0..) |it, k| {
        if (k > 0) try w.writeByte(',');
        try writeObject(w, it);
    }
    try w.writeByte(']');
}

/// One load's fields without braces, shared by the `load` frame and the status.
/// Fields without a value are left out: `reason`/`transient` on success, the
/// loop's outside one.
fn writeLoadFields(w: *std.Io.Writer, l: runtime.LoadDone) !void {
    try w.print("\"load\":{d},\"target\":", .{l.ordinal});
    try jsontext.string(w, l.target);
    try w.print(",\"line\":{d},\"col\":{d}", .{ l.line, l.col });
    try w.print(",\"rows_read\":{d},\"rows_written\":{d},\"elapsed_ms\":{d},\"lanes\":{d},\"ok\":{}", .{ l.rows_read, l.rows_written, l.elapsed_ms, l.lanes, l.ok });
    if (!l.ok) {
        try w.writeAll(",\"reason\":");
        try jsontext.string(w, l.reason);
        try w.print(",\"transient\":{}", .{l.transient});
    }
    if (l.loop_rows > 0) try w.print(",\"loop_row\":{d},\"loop_rows\":{d}", .{ l.loop_row, l.loop_rows });
    if (l.loop_total > 0) try w.print(",\"loop_done\":{d},\"loop_total\":{d}", .{ l.loop_done, l.loop_total });
}

const ResultFrame = struct {
    statement: u32,
    kind: []const u8,
    line: u32,
    col: u32,
    rows: u64,
    elapsed_ms: u64,
    truncated: bool,
};

/// The `result` frame of request `id`'s result `r`, its `columns` by the type names
/// DESCRIBE prints. The status lists `r` again without them.
fn writeResultFrame(a: std.mem.Allocator, w: *std.Io.Writer, id: []const u8, r: ResultFrame, columns: []const types.Schema.Field) !void {
    try w.writeAll("{\"type\":\"result\",\"id\":");
    try jsontext.string(w, clip(id));
    try w.print(",\"statement\":{d},\"kind\":\"{s}\",\"line\":{d},\"col\":{d},\"rows\":{d},\"elapsed_ms\":{d},\"truncated\":{},\"columns\":[", .{ r.statement, r.kind, r.line, r.col, r.rows, r.elapsed_ms, r.truncated });
    for (columns, 0..) |c, i| {
        try w.writeAll(if (i == 0) "{\"name\":" else ",{\"name\":");
        try jsontext.string(w, c.name);
        try w.writeAll(",\"type\":");
        try jsontext.string(w, try c.ty.name(a));
        try w.writeByte('}');
    }
    try w.writeAll("]}\n");
}

const Capture = struct {
    out: *Out,
    id: []const u8,
    read_fd: std.posix.fd_t = -1,
    thread: ?std.Thread = null,
    results: std.array_list.Managed(ResultFrame),
    broken: bool = false,
    loads: std.array_list.Managed(runtime.LoadDone),
    changes: std.array_list.Managed(runtime.ChangeDone),
    /// Held to add to the lists above or build a frame from their allocator, as a
    /// PARALLEL loop's rows report from several threads.
    mu: std.Thread.Mutex = .{},
    /// The script as sent, when columns count UTF-16 units of it (`utf16`).
    units: ?[]const u8 = null,
    /// The bytes of output the pumps forwarded.
    sent: std.atomic.Value(u64) = .init(0),

    fn start(self: *Capture) !void {
        const pipe = try std.posix.pipe2(.{ .CLOEXEC = true });
        errdefer std.posix.close(pipe[0]);
        std.posix.dup2(pipe[1], std.posix.STDOUT_FILENO) catch |e| {
            std.posix.close(pipe[1]);
            return e;
        };
        std.posix.close(pipe[1]);
        self.thread = try std.Thread.spawn(.{}, pump, .{ self.out, pipe[0], self.id, &self.sent });
        self.read_fd = pipe[0];
    }

    fn drain(self: *Capture, t: ?std.Thread, fd: std.posix.fd_t) void {
        _ = self;
        if (t) |th| th.join();
        if (fd >= 0) std.posix.close(fd);
    }

    /// Handing fd 1 back closes the pipe's last write end, so the pump drains
    /// and stops before the status goes.
    fn stop(self: *Capture) void {
        std.posix.dup2(std.posix.STDERR_FILENO, std.posix.STDOUT_FILENO) catch {};
        self.drain(self.thread, self.read_fd);
        self.thread = null;
        self.read_fd = -1;
    }

    fn onResult(ctx: *anyopaque, done: runtime.ResultDone) void {
        const self: *Capture = @ptrCast(@alignCast(ctx));
        const r = ResultFrame{
            .statement = done.info.statement,
            .kind = done.info.kind,
            .line = done.info.line,
            .col = if (self.units) |t| unitCol(t, done.info.line, done.info.col) else done.info.col,
            .rows = done.rows,
            .elapsed_ms = @intCast(@max(0, std.time.milliTimestamp() - done.info.t0_ms)),
            .truncated = done.truncated,
        };
        self.mu.lock();
        defer self.mu.unlock();
        self.results.append(r) catch {};
        if (self.broken) return;
        const old_t = self.thread;
        const old_fd = self.read_fd;
        self.start() catch {
            self.broken = true;
            return;
        };
        self.drain(old_t, old_fd);
        var aw = std.Io.Writer.Allocating.init(self.results.allocator);
        defer aw.deinit();
        writeResultFrame(self.results.allocator, &aw.writer, self.id, r, done.columns) catch return;
        self.out.line(aw.written());
    }

    fn hook(self: *Capture) runtime.ResultHook {
        return .{ .ctx = self, .f = onResult };
    }

    fn onLoad(ctx: *anyopaque, done: runtime.LoadDone) void {
        const self: *Capture = @ptrCast(@alignCast(ctx));
        self.mu.lock();
        defer self.mu.unlock();
        const a = self.loads.allocator;
        var l = done;
        if (self.units) |t| l.col = unitCol(t, done.line, done.col);
        l.target = a.dupe(u8, done.target) catch "";
        l.reason = a.dupe(u8, done.reason) catch "";
        self.loads.append(l) catch {};
        var aw = std.Io.Writer.Allocating.init(a);
        const w = &aw.writer;
        w.writeAll("{\"type\":\"load\",\"id\":") catch return;
        jsontext.string(w, clip(self.id)) catch return;
        w.writeByte(',') catch return;
        writeLoadFields(w, l) catch return;
        w.writeAll("}\n") catch return;
        self.out.line(aw.written());
    }

    fn onChange(ctx: *anyopaque, done: runtime.ChangeDone) void {
        const self: *Capture = @ptrCast(@alignCast(ctx));
        self.mu.lock();
        defer self.mu.unlock();
        const a = self.changes.allocator;
        var c = done;
        if (self.units) |t| c.col = unitCol(t, done.line, done.col);
        c.target = a.dupe(u8, done.target) catch "";
        self.changes.append(c) catch {};
        var aw = std.Io.Writer.Allocating.init(a);
        const w = &aw.writer;
        w.writeAll("{\"type\":\"change\",\"id\":") catch return;
        jsontext.string(w, clip(self.id)) catch return;
        w.print(",\"kind\":\"{s}\",\"target\":", .{c.kind}) catch return;
        jsontext.string(w, c.target) catch return;
        w.print(",\"line\":{d},\"col\":{d}", .{ c.line, c.col }) catch return;
        if (c.rows) |n| w.print(",\"rows\":{d}", .{n}) catch return;
        w.print(",\"elapsed_ms\":{d}}}\n", .{c.elapsed_ms}) catch return;
        self.out.line(aw.written());
    }

    fn onProgress(ctx: *anyopaque, ev: obs.Progress.Event) void {
        const self: *Capture = @ptrCast(@alignCast(ctx));
        var hbuf: [768]u8 = undefined;
        var w = std.Io.Writer.fixed(&hbuf);
        w.writeAll("{\"type\":\"progress\",\"id\":") catch return;
        jsontext.string(&w, clip(self.id)) catch return;
        w.writeAll(",\"target\":") catch return;
        jsontext.string(&w, ev.target) catch return;
        w.print(",\"rows\":{d},\"rows_per_sec\":{d},\"elapsed_ms\":{d}", .{ ev.rows, ev.rows_per_sec, ev.elapsed_ms }) catch return;
        if (ev.loop_total > 0) w.print(",\"loop_done\":{d},\"loop_total\":{d}", .{ ev.loop_done, ev.loop_total }) catch return;
        w.writeAll("}\n") catch return;
        self.out.line(w.buffered());
    }
};

/// A `run` request's status frame, with the scan cache's counts when it is on.
fn runReply(a: std.mem.Allocator, out: *Out, id: ?[]const u8, opts: Opts, st_in: Status) !void {
    var st = st_in;
    if (opts.scan_cache) |c| st.scan_cache = c.stats();
    st.store = copies.counts();
    return reply(a, out, id, st);
}

fn runScript(
    gpa: std.mem.Allocator,
    a: std.mem.Allocator,
    out: *Out,
    q: *Queue,
    shared: *Shared,
    req: Request,
    opts: Opts,
) !void {
    const meter = Meter.start();
    if (opts.scan_cache) |c| c.beginRequest();
    copies.beginRun();
    const decls = shared.decls;
    const id = req.id orelse "";
    const script = req.script orelse
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = "`run` needs a `script`" } });
    const params = paramArgs(a, req.params) catch
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = "`params` must be an object of scalar values" } });
    var format = opts.format;
    if (req.format) |f| format = std.meta.stringToEnum(runtime.StdoutFormat, f) orelse
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = "`format` must be table|json|csv|tsv|arrow|parquet|xlsx" } });
    const lim = switch (try limitsFor(a, req, opts, format, .{ .watch = true, .read_bytes = meter.read != null })) {
        .ok => |l| l,
        .refused => |why| return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = why } }),
    };

    var extra: []const u8 = "";
    if (shared.sandbox != null) {
        if (include.includes(script))
            return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = "sandbox: a request includes no file; `@include` is refused" } });
        extra = (try paramDecls(a, req.params)) orelse
            return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = sandbox_params_msg } });
    }

    const t0 = std.time.milliTimestamp();
    const deadline: ?i64 = if (lim.timeout_ms) |ms| t0 +| (std.math.cast(i64, ms) orelse std.math.maxInt(i64)) else null;
    var pdiag: include.Diag = .{};
    var text: []const u8 = script;
    const entry = cli.prepareEntryWith(a, decls, extra, script, &pdiag, &text) catch |e| switch (e) {
        error.ParseFailed => {
            var ei = ErrorInfo{ .msg = pdiag.parse.msg };
            const pe = pdiag.parse;
            locate(&ei, text, text.len - script.len, pdiag.label, .{ .line = pe.line, .col = pe.col }, if (pe.end_line > 0) ast.Pos{ .line = pe.end_line, .col = pe.end_col } else null);
            if (req.utf16) inUnits(a, &ei, script);
            return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = ei });
        },
        error.OutOfMemory => return error.OutOfMemory,
    };
    if (shared.sandbox) |sb| if (try sandboxRefusal(a, sb, entry, script)) |refused| {
        var ei = refused;
        if (req.utf16) inUnits(a, &ei, script);
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = ei });
    };
    for (params) |p| if (try paramProblem(a, entry.prog, p.key, .request)) |why|
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .@"error" = .{ .msg = why } });

    const stands = try cli.declarationsStand(a, decls, entry);
    const kept: []const cli.Pending = if (stands) entry.pending else &.{};
    const fresh = try cli.freshTables(a, stands, entry.pending);
    {
        shared.lock.lock();
        defer shared.lock.unlock();
        for (kept) |p| {
            const stmt = withComments(script, entry, p.text);
            try decls.putAt(p.id, stmt, declaredAt(id, script, entry, stmt));
        }
    }
    const declared = try a.alloc(Declared, kept.len);
    for (declared, kept) |*d, p| d.* = .{ .kind = @tagName(p.id.kind), .name = p.id.name, .table = if (p.id.table) true else null };

    if (entry.executable == 0) {
        if (!stands or declaresLet(entry.pending)) {
            runtime.resetAbort();
            if (!q.start()) return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .cancelled = true, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = declared });
            defer q.stop();
            var watch = Watch{ .q = q, .meter = meter, .deadline_ms = deadline, .max_scan = lim.max_scan_bytes };
            watch.start() catch |e| return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = declared, .@"error" = try watchFailed(a, e) });
            defer _ = watch.stop();
            var freezer = cli.LetFreezer.init(a);
            var rdiag: runtime.Diag = .{};
            _ = runtime.run(gpa, entry.prog, .{
                .params = params,
                .log = opts.log,
                .catalog_cache = opts.catalog,
                .conn_pool = opts.conn_pool,
                .scan_cache = opts.scan_cache,
                .op_memory = lim.op_memory,
                .spill_cap = lim.spill_cap,
                .spill_dir = opts.spill_dir,
                .declarations_only = true,
                .on_let = freezer.hook(),
                .held = try decls.heldLets(a),
                .table_store = &decls.tables,
                .fresh_tables = fresh,
            }, &rdiag) catch |e| {
                const limit = watch.stop();
                const left = blk: {
                    shared.lock.lock();
                    defer shared.lock.unlock();
                    decls.pruneTables();
                    break :blk forgetUnset(decls, kept, declared, &freezer);
                };
                if (e == error.OutOfMemory) return error.OutOfMemory;
                if (e == error.Aborted or runtime.aborting()) {
                    runtime.resetAbort();
                    return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .cancelled = true, .limit = limit, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = left });
                }
                var ei = ErrorInfo{
                    .msg = if (rdiag.msg.len > 0) try a.dupe(u8, rdiag.msg) else runtime.failLabel(e),
                    .transient = rdiag.retryable or runtime.isTransient(e),
                    .thrown = if (rdiag.byThrow()) true else null,
                };
                locate(&ei, entry.text, entry.entry_at, entry.prog.fileOf(rdiag.pos) orelse "", rdiag.pos, rdiag.end);
                if (req.utf16) inUnits(a, &ei, script);
                return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = left, .@"error" = ei });
            };
            shared.lock.lock();
            defer shared.lock.unlock();
            decls.pruneTables();
            if (stands) try freezer.commit(decls);
            heldRows(declared, decls);
        }
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = true, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = declared });
    }

    runtime.resetAbort();
    if (!q.start()) return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .cancelled = true, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = declared });
    defer q.stop();
    var cap = Capture{ .out = out, .id = id, .results = std.array_list.Managed(ResultFrame).init(a), .loads = std.array_list.Managed(runtime.LoadDone).init(a), .changes = std.array_list.Managed(runtime.ChangeDone).init(a), .units = if (req.utf16) script else null };
    var summary: obs.Summary = .{ .run_id = 0, .loads = 0 };
    var ran = false;
    var watch = Watch{ .q = q, .meter = meter, .deadline_ms = deadline, .max_scan = lim.max_scan_bytes, .sent = &cap.sent };
    watch.start() catch |e| return runReply(a, out, req.id, opts, .{ .cost = meter.cost(0, null), .ok = false, .elapsed_ms = @intCast(std.time.milliTimestamp() - t0), .declared = declared, .@"error" = try watchFailed(a, e) });
    defer _ = watch.stop();
    cap.start() catch |e| {
        std.posix.dup2(std.posix.STDERR_FILENO, std.posix.STDOUT_FILENO) catch {};
        return e;
    };

    var freezer = cli.LetFreezer.init(a);
    defer {
        shared.lock.lock();
        freezer.commit(decls) catch {};
        shared.lock.unlock();
    }

    var rdiag: runtime.Diag = .{};
    var failed: ?anyerror = null;
    if (entry.prog.explain == .plan) {
        var adiag: analyze.Diag = .{};
        if (analyze.analyzeOpts(a, entry.prog, .{ .lanes = (runtime.RunOptions{ .threads = opts.threads }).lanes(), .held_tables = try decls.tables.factsExcept(a, fresh) }, &adiag)) |plan| {
            var aw = std.Io.Writer.Allocating.init(a);
            try analyze.render(plan, &aw.writer);
            if (format == .arrow) {
                const info = runtime.ResultInfo{ .kind = "explain", .line = 1, .col = 1, .t0_ms = t0 };
                if (runtime.printPlanArrow(gpa, aw.written(), info)) |n| {
                    Capture.onResult(&cap, .{ .info = info, .rows = n, .columns = &runtime.plan_fields });
                } else |e| failed = e;
            } else std.fs.File.stdout().writeAll(aw.written()) catch {};
        } else |e| {
            failed = e;
            rdiag.msg = adiag.msg;
            rdiag.pos = adiag.pos;
            rdiag.end = adiag.end;
        }
    } else {
        _ = runtime.run(gpa, entry.prog, .{
            .params = params,
            .threads = opts.threads,
            .log = opts.log,
            .catalog_cache = opts.catalog,
            .conn_pool = opts.conn_pool,
            .scan_cache = opts.scan_cache,
            .explain = entry.prog.explain == .analyze,
            .stdout_format = format,
            .items = false,
            .line_base = @intCast(std.mem.count(u8, entry.text[0..entry.entry_at], "\n")),
            .on_result = cap.hook(),
            .progress_hook = .{ .ctx = &cap, .f = Capture.onProgress },
            .max_rows = req.max_rows orelse opts.max_rows,
            .max_bytes = lim.max_bytes,
            .op_memory = lim.op_memory,
            .spill_cap = lim.spill_cap,
            .spill_dir = opts.spill_dir,
            .on_let = freezer.hook(),
            .held = try decls.heldLets(a),
            .table_store = &decls.tables,
            .fresh_tables = fresh,
            .on_load = .{ .ctx = &cap, .f = Capture.onLoad },
            .on_change = .{ .ctx = &cap, .f = Capture.onChange },
            .summary_out = &summary,
        }, &rdiag) catch |e| {
            failed = e;
        };
        ran = true;
    }
    const limit = watch.stop();
    q.stop();
    const left = blk: {
        shared.lock.lock();
        defer shared.lock.unlock();
        decls.pruneTables();
        break :blk if (failed != null) forgetUnset(decls, kept, declared, &freezer) else declared;
    };
    heldRows(left, decls);

    cap.stop();
    const results = cap.results.items;
    const loads: ?Loads = if (ran) .{ .list = cap.loads.items, .changes = cap.changes.items, .summary = summary } else null;

    const elapsed: u64 = @intCast(std.time.milliTimestamp() - t0);
    const e = failed orelse return runReply(a, out, req.id, opts, .{ .cost = meter.cost(cap.sent.load(.monotonic), if (ran) summary else null), .ok = true, .elapsed_ms = elapsed, .declared = left, .results = results, .loads = loads });
    if (e == error.OutOfMemory) return error.OutOfMemory;
    if (e == error.Aborted or runtime.aborting()) {
        runtime.resetAbort();
        return runReply(a, out, req.id, opts, .{ .cost = meter.cost(cap.sent.load(.monotonic), if (ran) summary else null), .ok = false, .cancelled = true, .limit = limit, .elapsed_ms = elapsed, .declared = left, .results = results, .loads = loads });
    }
    var ei = ErrorInfo{
        .msg = if (rdiag.msg.len > 0) try a.dupe(u8, rdiag.msg) else runtime.failLabel(e),
        .transient = rdiag.retryable or runtime.isTransient(e),
        .thrown = if (rdiag.byThrow()) true else null,
    };
    locate(&ei, entry.text, entry.entry_at, entry.prog.fileOf(rdiag.pos) orelse "", rdiag.pos, rdiag.end);
    if (req.utf16) inUnits(a, &ei, script);
    return runReply(a, out, req.id, opts, .{ .cost = meter.cost(cap.sent.load(.monotonic), if (ran) summary else null), .ok = false, .elapsed_ms = elapsed, .declared = left, .results = results, .loads = loads, .@"error" = ei });
}

/// A run's status error when its `Watch` could not start: it is not run unwatched.
fn watchFailed(a: std.mem.Allocator, e: anyerror) !ErrorInfo {
    return .{ .msg = try msgfmt.allocPrint(a, "could not start the thread that watches `timeout_ms` and `max_scan_bytes` ({s}), so the run did not start", .{@errorName(e)}), .transient = true };
}

/// The session for a host with no threads, pipes or signals (the WebAssembly
/// build): each request answered at once, its status frame written to `frames`. A
/// `run` writes its results straight to stdout in the format asked, so no `data` or
/// `result` frames come, and nothing cancels it: a run asking `timeout_ms` or
/// `max_scan_bytes` is refused. Requests read no connection's catalog. Call `init`
/// on the Host where it will stay: the session points into it.
pub const Host = struct {
    gpa: std.mem.Allocator,
    decls: cli.DeclStore,
    catalog: cli.Catalog,
    shared: Shared,
    frames: std.Io.Writer.Allocating,
    out: Out,

    pub fn init(self: *Host, gpa: std.mem.Allocator) void {
        self.* = .{ .gpa = gpa, .decls = cli.DeclStore.init(gpa), .catalog = cli.Catalog.init(gpa), .shared = undefined, .frames = std.Io.Writer.Allocating.init(gpa), .out = .{ .fd = -1 } };
        self.shared = .{ .decls = &self.decls, .catalog = &self.catalog };
        self.out.mem = &self.frames;
    }

    /// Answers one request line; its frame is `frames.written()` until the next.
    pub fn request(self: *Host, line: []const u8) !void {
        self.frames.clearRetainingCapacity();
        var arena = std.heap.ArenaAllocator.init(self.gpa);
        defer arena.deinit();
        const a = arena.allocator();
        var req = std.json.parseFromSliceLeaky(Request, a, line, .{ .ignore_unknown_fields = true }) catch
            return reply(a, &self.out, null, .{ .ok = false, .@"error" = .{ .msg = "request is not a JSON object with an `op`" } });
        req.connect = false;
        if (std.mem.eql(u8, req.op, "run")) return runDirect(self.gpa, a, &self.out, &self.decls, req, .{ .format = .csv, .threads = 1 });
        if (isSide(req.op)) return answer(self.gpa, a, &self.out, &self.shared, &self.decls, req);
        if (std.mem.eql(u8, req.op, "reset")) {
            self.decls.clear();
            self.catalog.deinit();
            self.catalog = cli.Catalog.init(self.gpa);
            return reply(a, &self.out, req.id, .{ .ok = true });
        }
        const m = try msgfmt.allocPrint(a, "unknown op `{s}` — run, check, complete, hover, definition, format, catalog or reset", .{req.op});
        return reply(a, &self.out, req.id, .{ .ok = false, .@"error" = .{ .msg = m } });
    }
};

/// `runScript` for a `Host`: the session kept and replayed alike, the results
/// written to stdout as they come, the status naming what was declared or what failed.
fn runDirect(gpa: std.mem.Allocator, a: std.mem.Allocator, out: *Out, decls: *cli.DeclStore, req: Request, opts: Opts) !void {
    const script = req.script orelse
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`run` needs a `script`" } });
    const params = paramArgs(a, req.params) catch
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`params` must be an object of scalar values" } });
    var format = opts.format;
    if (req.format) |f| format = std.meta.stringToEnum(runtime.StdoutFormat, f) orelse
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = "`format` must be table|json|csv|tsv|arrow|parquet|xlsx" } });
    const lim = switch (try limitsFor(a, req, opts, format, .{ .watch = false, .read_bytes = false })) {
        .ok => |l| l,
        .refused => |why| return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = why } }),
    };

    const t0 = std.time.milliTimestamp();
    var pdiag: include.Diag = .{};
    var text: []const u8 = script;
    const entry = cli.prepareEntry(a, decls, script, &pdiag, &text) catch |e| switch (e) {
        error.ParseFailed => {
            var ei = ErrorInfo{ .msg = pdiag.parse.msg };
            const pe = pdiag.parse;
            locate(&ei, text, text.len - script.len, pdiag.label, .{ .line = pe.line, .col = pe.col }, if (pe.end_line > 0) ast.Pos{ .line = pe.end_line, .col = pe.end_col } else null);
            if (req.utf16) inUnits(a, &ei, script);
            return reply(a, out, req.id, .{ .ok = false, .@"error" = ei });
        },
        error.OutOfMemory => return error.OutOfMemory,
    };
    for (params) |p| if (try paramProblem(a, entry.prog, p.key, .request)) |why|
        return reply(a, out, req.id, .{ .ok = false, .@"error" = .{ .msg = why } });

    const stands = try cli.declarationsStand(a, decls, entry);
    const kept: []const cli.Pending = if (stands) entry.pending else &.{};
    const fresh = try cli.freshTables(a, stands, entry.pending);
    for (kept) |p| {
        const stmt = withComments(script, entry, p.text);
        try decls.putAt(p.id, stmt, declaredAt(req.id orelse "", script, entry, stmt));
    }
    const declared = try a.alloc(Declared, kept.len);
    for (declared, kept) |*d, p| d.* = .{ .kind = @tagName(p.id.kind), .name = p.id.name, .table = if (p.id.table) true else null };

    var freezer = cli.LetFreezer.init(a);
    var rdiag: runtime.Diag = .{};
    var failed: ?anyerror = null;
    if (entry.executable == 0 and stands and !declaresLet(entry.pending)) {} else if (entry.executable > 0 and entry.prog.explain == .plan) {
        var adiag: analyze.Diag = .{};
        if (analyze.analyzeOpts(a, entry.prog, .{ .lanes = 1, .held_tables = try decls.tables.factsExcept(a, fresh) }, &adiag)) |plan| {
            var aw = std.Io.Writer.Allocating.init(a);
            try analyze.render(plan, &aw.writer);
            std.fs.File.stdout().writeAll(aw.written()) catch {};
        } else |e| {
            failed = e;
            rdiag.msg = adiag.msg;
            rdiag.pos = adiag.pos;
            rdiag.end = adiag.end;
        }
    } else {
        _ = runtime.run(gpa, entry.prog, .{
            .params = params,
            .threads = opts.threads,
            .log = opts.log,
            .declarations_only = entry.executable == 0,
            .explain = entry.prog.explain == .analyze,
            .stdout_format = format,
            .items = false,
            .line_base = @intCast(std.mem.count(u8, entry.text[0..entry.entry_at], "\n")),
            .max_rows = req.max_rows orelse opts.max_rows,
            .max_bytes = lim.max_bytes,
            .op_memory = lim.op_memory,
            .spill_cap = lim.spill_cap,
            .spill_dir = opts.spill_dir,
            .on_let = freezer.hook(),
            .held = try decls.heldLets(a),
            .table_store = &decls.tables,
            .fresh_tables = fresh,
        }, &rdiag) catch |e| {
            failed = e;
        };
    }
    decls.pruneTables();
    const left = if (failed != null) forgetUnset(decls, kept, declared, &freezer) else declared;
    if (stands or entry.executable > 0) try freezer.commit(decls);
    heldRows(left, decls);

    const elapsed: u64 = @intCast(std.time.milliTimestamp() - t0);
    const e = failed orelse return reply(a, out, req.id, .{ .ok = true, .elapsed_ms = elapsed, .declared = left });
    if (e == error.OutOfMemory) return error.OutOfMemory;
    var ei = ErrorInfo{
        .msg = if (rdiag.msg.len > 0) try a.dupe(u8, rdiag.msg) else runtime.failLabel(e),
        .transient = rdiag.retryable or runtime.isTransient(e),
        .thrown = if (rdiag.byThrow()) true else null,
    };
    locate(&ei, entry.text, entry.entry_at, entry.prog.fileOf(rdiag.pos) orelse "", rdiag.pos, rdiag.end);
    if (req.utf16) inUnits(a, &ei, script);
    return reply(a, out, req.id, .{ .ok = false, .elapsed_ms = elapsed, .declared = left, .@"error" = ei });
}

test "unitCol: a byte column as UTF-16 units of its line, past text that is not ASCII" {
    const text = "SELECT 1;\nSELECT 'é😀' AS a, nope;";
    try std.testing.expectEqual(@as(u32, 20), unitCol(text, 2, 23));
    try std.testing.expectEqual(@as(u32, 5), unitCol(text, 1, 5));
    try std.testing.expectEqual(@as(u32, 9), unitCol("ab", 1, 9));
    try std.testing.expectEqual(@as(u32, 7), unitCol(text, 3, 7));
}

test "locate: positions count in the script as sent, not the replayed prelude" {
    const text = "CREATE FUNCTION f(x) AS x;\nPARAM n INT DEFAULT 1;\nSELECT 1;\nSELECT nope;";
    const entry_at = std.mem.indexOf(u8, text, "SELECT 1").?;

    var e = ErrorInfo{ .msg = "" };
    locate(&e, text, entry_at, "", .{ .line = 4, .col = 8 }, .{ .line = 4, .col = 12 });
    try std.testing.expectEqualStrings("script", e.file.?);
    try std.testing.expectEqual(@as(?u32, 2), e.line);
    try std.testing.expectEqual(@as(?u32, 8), e.col);
    try std.testing.expectEqual(@as(?u32, 2), e.end_line);
    try std.testing.expectEqual(@as(?u32, 12), e.end_col);

    var p = ErrorInfo{ .msg = "" };
    locate(&p, text, entry_at, "", .{ .line = 1, .col = 1 }, null);
    try std.testing.expectEqualStrings("session", p.file.?);
    try std.testing.expectEqual(@as(?u32, null), p.line);

    var inc = ErrorInfo{ .msg = "" };
    locate(&inc, text, entry_at, "lib.sql", .{ .line = 7, .col = 3 }, null);
    try std.testing.expectEqualStrings("lib.sql", inc.file.?);
    try std.testing.expectEqual(@as(?u32, 7), inc.line);

    var none = ErrorInfo{ .msg = "" };
    locate(&none, text, entry_at, "", null, null);
    try std.testing.expectEqual(@as(?[]const u8, null), none.file);
}

test "paramArgs: JSON scalars bind as the text a -p would carry" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const v = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"s\":\"x\",\"n\":21,\"f\":1.5,\"b\":true}", .{});
    const got = try paramArgs(a, v);
    try std.testing.expectEqual(@as(usize, 4), got.len);
    try std.testing.expectEqualStrings("x", got[0].val);
    try std.testing.expectEqualStrings("21", got[1].val);
    try std.testing.expectEqualStrings("1.5", got[2].val);
    try std.testing.expectEqualStrings("true", got[3].val);
    try std.testing.expectEqual(@as(usize, 0), (try paramArgs(a, null)).len);

    const arr = try std.json.parseFromSliceLeaky(std.json.Value, a, "[1]", .{});
    try std.testing.expectError(error.BadParams, paramArgs(a, arr));
    const nested = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"o\":{}}", .{});
    try std.testing.expectError(error.BadParams, paramArgs(a, nested));
}

/// What the native kernel can watch a run by, in tests.
const native = Can{ .watch = true, .read_bytes = true };

test "limitsFor: a run's op_memory and spill_cap are the request's, never above the kernel's" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const opts = Opts{ .op_memory = 2 << 30, .spill_cap = 8 << 30 };
    const parse = struct {
        fn f(al: std.mem.Allocator, line: []const u8) !Request {
            return std.json.parseFromSliceLeaky(Request, al, line, .{ .ignore_unknown_fields = true });
        }
    }.f;
    const own = (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"op_memory\":\"256MB\",\"spill_cap\":1048576}"), opts, .arrow, native)).ok;
    try std.testing.expectEqual(@as(usize, 256 << 20), own.op_memory);
    try std.testing.expectEqual(@as(u64, 1 << 20), own.spill_cap);
    const flags = (try limitsFor(a, try parse(a, "{\"op\":\"run\"}"), opts, .arrow, native)).ok;
    try std.testing.expectEqual(opts.op_memory, flags.op_memory);
    try std.testing.expectEqual(opts.spill_cap, flags.spill_cap);
    try std.testing.expectEqual(opts.op_memory, (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"op_memory\":\"2GB\"}"), opts, .arrow, native)).ok.op_memory);
    try std.testing.expectEqualStrings("`op_memory` 4 GB is above this kernel's --op-memory 2 GB: a request may ask at most what the kernel was started with", (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"op_memory\":\"4GB\"}"), opts, .arrow, native)).refused);
    try std.testing.expectEqualStrings("`spill_cap` 8589934593 bytes is above this kernel's --spill-cap 8 GB: a request may ask at most what the kernel was started with", (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"spill_cap\":8589934593}"), opts, .arrow, native)).refused);
    for ([_][]const u8{ "\"lots\"", "-1", "1.5", "[1]" }) |bad| {
        const line = try std.fmt.allocPrint(a, "{{\"op\":\"run\",\"spill_cap\":{s}}}", .{bad});
        try std.testing.expectEqualStrings("`spill_cap` must be a byte count or a size such as 256MB, 8GB or 2GiB", (try limitsFor(a, try parse(a, line), opts, .arrow, native)).refused);
    }
}

test "limitsFor: a request's max_bytes overrides --max-bytes, and only a result written as it goes takes one" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parse = struct {
        fn f(al: std.mem.Allocator, line: []const u8) !Request {
            return std.json.parseFromSliceLeaky(Request, al, line, .{ .ignore_unknown_fields = true });
        }
    }.f;
    const flag = Opts{ .max_bytes = 1 << 20 };
    try std.testing.expectEqual(@as(?u64, 1 << 20), (try limitsFor(a, try parse(a, "{\"op\":\"run\"}"), flag, .csv, native)).ok.max_bytes);
    try std.testing.expectEqual(@as(?u64, 4096), (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"max_bytes\":\"4KB\"}"), flag, .json, native)).ok.max_bytes);
    try std.testing.expectEqual(@as(?u64, 0), (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"max_bytes\":0}"), .{}, .arrow, native)).ok.max_bytes);
    try std.testing.expectEqual(@as(?u64, null), (try limitsFor(a, try parse(a, "{\"op\":\"run\"}"), .{}, .table, native)).ok.max_bytes);
    try std.testing.expectEqualStrings("`max_bytes` counts a result's bytes as they are written, and a parquet result is laid out whole when it closes: show it as arrow, csv, tsv or json", (try limitsFor(a, try parse(a, "{\"op\":\"run\"}"), flag, .parquet, native)).refused);
    try std.testing.expectEqualStrings("`max_bytes` must be a byte count or a size such as 256MB, 8GB or 2GiB", (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"max_bytes\":true}"), .{}, .csv, native)).refused);
}

test "limitsFor: timeout_ms and max_scan_bytes need a thread to watch the run, and max_scan_bytes the bytes the process reads" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parse = struct {
        fn f(al: std.mem.Allocator, line: []const u8) !Request {
            return std.json.parseFromSliceLeaky(Request, al, line, .{ .ignore_unknown_fields = true });
        }
    }.f;
    const both = try parse(a, "{\"op\":\"run\",\"timeout_ms\":250,\"max_scan_bytes\":\"64MB\"}");
    const got = (try limitsFor(a, both, .{}, .arrow, native)).ok;
    try std.testing.expectEqual(@as(?u64, 250), got.timeout_ms);
    try std.testing.expectEqual(@as(?u64, 64 << 20), got.max_scan_bytes);
    const none = (try limitsFor(a, try parse(a, "{\"op\":\"run\"}"), .{}, .arrow, .{ .watch = false, .read_bytes = false })).ok;
    try std.testing.expect(none.timeout_ms == null and none.max_scan_bytes == null);
    try std.testing.expectEqualStrings("`timeout_ms` needs a thread to watch the run, and this host runs each request on its one thread: leave it out", (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"timeout_ms\":5}"), .{}, .arrow, .{ .watch = false, .read_bytes = false })).refused);
    try std.testing.expectEqualStrings("`max_scan_bytes` needs a thread to watch the run, and this host runs each request on its one thread: leave it out", (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"max_scan_bytes\":5}"), .{}, .arrow, .{ .watch = false, .read_bytes = false })).refused);
    try std.testing.expectEqualStrings("`max_scan_bytes` needs the bytes the process reads, which this platform does not count (Linux's /proc/self/io): leave it out", (try limitsFor(a, both, .{}, .arrow, .{ .watch = true, .read_bytes = false })).refused);
    try std.testing.expectEqualStrings("`max_scan_bytes` must be a byte count or a size such as 256MB, 8GB or 2GiB", (try limitsFor(a, try parse(a, "{\"op\":\"run\",\"max_scan_bytes\":\"x\"}"), .{}, .arrow, native)).refused);
}

/// Waits up to two seconds for the abort flag a `Watch` sets.
fn awaitAbort() bool {
    var waited: usize = 0;
    while (!runtime.aborting() and waited < 2000) : (waited += 5) std.Thread.sleep(5 * std.time.ns_per_ms);
    return runtime.aborting();
}

test "Watch: past its deadline or its bytes read the running run is aborted as a cancel aborts it, naming the limit; a run not running is left alone" {
    const a = std.testing.allocator;
    var q = Queue{ .items = std.array_list.Managed(Item).init(a) };
    defer {
        for (q.items.items) |it| it.free(a);
        q.items.deinit();
    }
    defer runtime.resetAbort();
    try q.push(try testRun(a, "w1"));
    const it = q.pop().?;
    defer it.free(a);
    runtime.resetAbort();
    try std.testing.expect(q.start());

    var idle = Watch{ .q = &q, .meter = Meter.start() };
    try idle.start();
    try std.testing.expect(idle.thread == null);
    try std.testing.expectEqual(@as(?Limit, null), idle.stop());

    var late = Watch{ .q = &q, .meter = Meter.start(), .deadline_ms = std.time.milliTimestamp() + 40 };
    try late.start();
    try std.testing.expect(awaitAbort());
    try std.testing.expectEqual(@as(?Limit, .timeout), late.stop());
    runtime.resetAbort();

    var early = Watch{ .q = &q, .meter = Meter.start(), .deadline_ms = std.time.milliTimestamp() + 60_000, .max_scan = 1 << 30 };
    try early.start();
    std.Thread.sleep(3 * watch_ms * std.time.ns_per_ms);
    try std.testing.expectEqual(@as(?Limit, null), early.stop());
    try std.testing.expect(!runtime.aborting());

    if (platform.procfs) {
        var scan = Watch{ .q = &q, .meter = Meter.start(), .max_scan = 1 << 20 };
        try scan.start();
        filemap.noteRead(2 << 20);
        try std.testing.expect(awaitAbort());
        try std.testing.expectEqual(@as(?Limit, .max_scan_bytes), scan.stop());
        runtime.resetAbort();
    }

    q.stop();
    var stopped = Watch{ .q = &q, .meter = Meter.start(), .deadline_ms = std.time.milliTimestamp() };
    try stopped.start();
    std.Thread.sleep(3 * watch_ms * std.time.ns_per_ms);
    try std.testing.expectEqual(@as(?Limit, null), stopped.stop());
    try std.testing.expect(!runtime.aborting());
    q.idle();
}

test "sizeText: a size exactly, in the largest unit that holds it whole" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("2 GB", try sizeText(a, 2 << 30));
    try std.testing.expectEqualStrings("1536 MB", try sizeText(a, 3 << 29));
    try std.testing.expectEqualStrings("64 KB", try sizeText(a, 64 << 10));
    try std.testing.expectEqualStrings("1500 bytes", try sizeText(a, 1500));
    try std.testing.expectEqualStrings("0 bytes", try sizeText(a, 0));
}

test "headOf: a line's op and id, an empty op for a line that is not a request" {
    const a = std.testing.allocator;
    const run = headOf(a, "{\"op\":\"run\",\"id\":\"r1\",\"script\":\"SELECT 'cancel';\"}");
    defer run.free(a);
    try std.testing.expectEqualStrings("run", run.op);
    try std.testing.expectEqualStrings("r1", run.id.?);
    const bare = headOf(a, "{\"op\":\"cancel\"}");
    defer bare.free(a);
    try std.testing.expect(bare.id == null);
    const junk = headOf(a, "not json");
    defer junk.free(a);
    try std.testing.expectEqual(@as(usize, 0), junk.op.len);
}

fn testRun(a: std.mem.Allocator, id: ?[]const u8) !Item {
    return .{ .line = try a.dupe(u8, "{}"), .run = true, .id = if (id) |x| try a.dupe(u8, x) else null };
}

test "Queue.cancel: a queued run is taken out, one popped but not started never starts, a running one is aborted" {
    const a = std.testing.allocator;
    var q = Queue{ .items = std.array_list.Managed(Item).init(a) };
    defer {
        for (q.items.items) |it| it.free(a);
        q.items.deinit();
    }
    try q.push(try testRun(a, "r1"));
    try q.push(try testRun(a, "r2"));
    const dropped = q.cancel("r2").?;
    try std.testing.expectEqualStrings("r2", dropped.id.?);
    dropped.free(a);
    try std.testing.expect(q.cancel("nope") == null);

    const it = q.pop().?;
    defer it.free(a);
    try std.testing.expect(q.cancel("r1") == null);
    runtime.resetAbort();
    try std.testing.expect(!q.start());
    try std.testing.expect(!runtime.aborting());
    q.idle();
    try std.testing.expect(q.cancel("r1") == null);

    try q.push(try testRun(a, "r3"));
    const it3 = q.pop().?;
    defer it3.free(a);
    try std.testing.expect(q.start());
    defer runtime.resetAbort();
    try std.testing.expect(q.cancel(null) == null);
    try std.testing.expect(runtime.aborting());
}

test "Queue.cancel: with no id, the run popped or else the first queued; a finished one is left alone" {
    const a = std.testing.allocator;
    var q = Queue{ .items = std.array_list.Managed(Item).init(a) };
    defer {
        for (q.items.items) |it| it.free(a);
        q.items.deinit();
    }
    try q.push(.{ .line = try a.dupe(u8, "{}") });
    try q.push(try testRun(a, null));
    try q.push(try testRun(a, "r5"));
    const side = q.pop().?;
    defer side.free(a);
    const first = q.cancel(null).?;
    try std.testing.expect(first.id == null);
    first.free(a);
    q.idle();
    const r5 = q.pop().?;
    defer r5.free(a);
    try std.testing.expect(q.cancel(null) == null);
    try std.testing.expect(!q.start());
    q.idle();
    try std.testing.expect(q.cancel(null) == null);
}

test "clip: an echoed id cut at 256 bytes never splits a codepoint, so the frame stays JSON" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const id = "a" ** 255 ++ "ç" ++ "tail";
    var aw = std.Io.Writer.Allocating.init(a);
    try jsontext.string(&aw.writer, clip(id));
    const back = try std.json.parseFromSliceLeaky([]const u8, a, aw.written(), .{});
    try std.testing.expectEqualStrings("a" ** 255, back);
    try std.testing.expectEqualStrings("a" ** 200, clip("a" ** 200));
    try std.testing.expectEqualStrings("a" ** 256, clip("a" ** 300));
}

test "writeObject: the status frame's objects match std.json's spelling on UTF-8" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const errs = [_]ErrorInfo{
        .{ .msg = "" },
        .{ .msg = "bad \"x\"\n\x01 é😀", .file = "a/b.sql", .line = 3, .col = 7, .end_line = 3, .end_col = 9, .transient = true },
        .{ .msg = "m", .line = 1, .col = 2 },
        .{ .msg = "m", .file = "", .end_col = 0 },
    };
    for (errs) |e| {
        var old = std.Io.Writer.Allocating.init(a);
        try std.json.Stringify.value(e, .{ .emit_null_optional_fields = false }, &old.writer);
        var new = std.Io.Writer.Allocating.init(a);
        try writeObject(&new.writer, e);
        try std.testing.expectEqualStrings(old.written(), new.written());
    }
    const decl = [_]Declared{ .{ .kind = "connection", .name = "pg" }, .{ .kind = "let", .name = "a\"b" }, .{ .kind = "let", .name = "t", .table = true, .rows = 3 } };
    const res = [_]ResultFrame{.{ .statement = 1, .kind = "select", .line = 2, .col = 1, .rows = 1 << 40, .elapsed_ms = 0, .truncated = true }};
    inline for (.{ @as([]const Declared, &decl), @as([]const Declared, &.{}), @as([]const ResultFrame, &res) }) |items| {
        var old = std.Io.Writer.Allocating.init(a);
        try std.json.Stringify.value(items, .{ .emit_null_optional_fields = false }, &old.writer);
        var new = std.Io.Writer.Allocating.init(a);
        try writeObjects(&new.writer, items);
        try std.testing.expectEqualStrings(old.written(), new.written());
    }
}

test "a result frame names every column and its type, any name as JSON, and is whole however wide" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const inner = [_]types.Type.Field{.{ .name = "a \"b\"", .ty = types.Type.init(.int) }};
    var cols = std.array_list.Managed(types.Schema.Field).init(a);
    try cols.append(.{ .name = "q\"\n\xff", .ty = .{ .kind = .@"struct", .fields = &inner } });
    for (0..400) |_| try cols.append(.{ .name = "same_name", .ty = .{ .kind = .decimal, .precision = 10, .scale = 2 } });
    const r = ResultFrame{ .statement = 1, .kind = "select", .line = 2, .col = 1, .rows = 0, .elapsed_ms = 3, .truncated = false };
    var aw = std.Io.Writer.Allocating.init(a);
    try writeResultFrame(a, &aw.writer, "id", r, cols.items);
    const Col = struct { name: []const u8, type: []const u8 };
    const got = try std.json.parseFromSliceLeaky(struct { type: []const u8, rows: u64, columns: []const Col }, a, aw.written(), .{ .ignore_unknown_fields = true });
    try std.testing.expectEqualStrings("result", got.type);
    try std.testing.expectEqual(cols.items.len, got.columns.len);
    try std.testing.expect(std.mem.startsWith(u8, got.columns[0].name, "q\"\n"));
    try std.testing.expectEqualStrings(try cols.items[0].ty.name(a), got.columns[0].type);
    try std.testing.expectEqualStrings("same_name", got.columns[400].name);
    try std.testing.expectEqualStrings("decimal(10,2)", got.columns[400].type);
    aw.clearRetainingCapacity();
    try writeResultFrame(a, &aw.writer, "id", r, &.{});
    try std.testing.expect(std.mem.endsWith(u8, aw.written(), ",\"truncated\":false,\"columns\":[]}\n"));
}

test "writeObject: a run error whose message is not UTF-8 still makes a JSON status" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var aw = std.Io.Writer.Allocating.init(a);
    try writeObject(&aw.writer, ErrorInfo{ .msg = "cannot cast 'caf\xe9'", .file = "x\xff.sql", .line = 1, .col = 1 });
    const got = try std.json.parseFromSliceLeaky(ErrorInfo, a, aw.written(), .{});
    try std.testing.expectEqualStrings("cannot cast 'caf\u{FFFD}'", got.msg);
    try std.testing.expectEqualStrings("x\u{FFFD}.sql", got.file.?);
}

test "StoreFlags: a store is written by the one kernel told to, which serves nobody else's queries" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "a", "store" });
    const cases = [_]struct { args: []const []const u8, boxed: bool = false, want: ?[]const u8 }{
        .{ .args = &.{}, .want = null },
        .{ .args = &.{ "--store", dir }, .boxed = true, .want = null },
        .{ .args = &.{ "--store", dir, "--store-write", "--store-keep-free", "40GB", "--store-keep-old", "90" }, .want = null },
        .{ .args = &.{ "--store", dir, "--store-write" }, .boxed = true, .want = "refused with --sandbox" },
        .{ .args = &.{"--store-write"}, .want = "needs `--store DIR`" },
        .{ .args = &.{ "--store", dir, "--store-keep-old", "90" }, .want = "started with --store-write" },
        .{ .args = &.{ "--store", dir, "--store-write", "--store-keep-old", "soon" }, .want = "not `soon`" },
        .{ .args = &.{ "--store", dir, "--store-write", "--store-keep-free", "lots" }, .want = "invalid --store-keep-free `lots`" },
        .{ .args = &.{"--stored"}, .want = "unknown option `--stored`" },
        .{ .args = &.{"--store"}, .want = "missing value after `--store`" },
        .{ .args = &.{ "--store", "/dev/null/x" }, .want = "error: --store `/dev/null/x`" },
    };
    for (cases) |c| {
        defer StoreFlags.close();
        var aw = std.Io.Writer.Allocating.init(a);
        const argv = try args_mod.testArgv(a, c.args);
        var fl = StoreFlags{};
        var i: usize = 0;
        const ok = while (i < argv.len) : (i += 1) {
            if (!try fl.take(argv, &i, &aw.writer)) break false;
        } else try fl.open(std.testing.allocator, c.boxed, &aw.writer);
        errdefer std.debug.print("{s}\n", .{aw.written()});
        try std.testing.expectEqual(c.want == null, ok);
        if (c.want) |w| try std.testing.expect(std.mem.indexOf(u8, aw.written(), w) != null);
        try std.testing.expectEqual(ok and c.args.len > 0, copies.dirPath() != null);
    }
}
