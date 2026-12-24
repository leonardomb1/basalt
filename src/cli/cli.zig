//! Command-line surface:
//!   basalt run   <script>|-c <script> [-p k=v ...] [-j N]
//!   basalt check <script>|-c <script>
//!   basalt repl
//!   basalt kernel
//! `run` executes; `check` validates and plans without running. A script comes
//! from a file path or, with `-c/--command`, inline; `@include` resolves against
//! its directory, or the cwd for an inline or stdin script. SIGTERM and SIGINT ask
//! a run to stop at its next boundary, which is how the control plane cancels a
//! job; a second signal exits 130. `--log-format json` is read before parsing, so
//! a parse error has a runtime error's shape. Progress is a live line on a
//! terminal, a `progress` event a second under a JSON log, and nothing on a pipe
//! or under `-q`.
//!
//! `repl` is an interactive loop that runs on `;` and prints results through a
//! `write stdout` table sink. Declarations carry across entries in a `DeclStore`:
//! order-preserving, as one may reference another; re-declaring a kind and name
//! replaces the text in place; text is duped, as the input buffer is reused.
//! Each entry is parsed with the stored declarations as a prelude, and its own
//! are committed only once it parses. An `@include` in an entry lasts for that
//! entry; `\i` joins a file to the session. An entry that opens with `EXPLAIN`
//! renders its plan without running, as `basalt run` does. A LET's value is
//! frozen as a literal in the entry that declares it, since replaying `LET t =
//! now()` ahead of every later entry would give each its own instant. Arrow is
//! not a REPL format: a binary stream in a terminal is noise. The startup file,
//! `$XDG_CONFIG_HOME/basalt/repl.sql` (else `~/.config/...`), holds the
//! declarations a session starts with and is where `\save` writes.
//!
//! Completion (the REPL's Tab, `basalt complete`, the kernel's `complete`) draws
//! on the declarations in scope and a `Catalog` of what sources said, fetched
//! once each. A source that could not be asked is cached as empty, so a dead
//! connection costs one wait, not one per Tab. Without `connect`, only local
//! files, whose headers cost no round trip, contribute columns. The `\connect`
//! form asks for the keys the runtime reads (`parseDbConfig`,
//! `resolveStreamLoadConfig`, `http_client.connFromKvs`); a default with `<…>` in
//! it is only a pattern, and a blank there writes nothing.
//!
//! This file keeps the signal handling, the dispatch and the usage text. Each
//! command is its own file (`cmd_run.zig`, `cmd_check.zig`, `cmd_complete.zig`,
//! `cmd_catalog.zig`, `fmt.zig`, `lookup.zig` (hover and definition),
//! `repl/repl.zig`, `kernel.zig`), with what they share in
//! `args.zig` (script and flags), `entry.zig` (statements and the session's
//! declarations), `prepare.zig` (an entry made runnable), `repl/catalog.zig` (what Tab
//! fetches) and `repl/wizard.zig` (`\connect`).

const std = @import("std");
const table = @import("../format/table.zig");
const ast = @import("../lang/ast.zig");
const aggregates = @import("../lang/aggregates.zig");
const stats = @import("../lang/parse/stats.zig");
const runtime = @import("../runtime/run.zig");
const complete = @import("repl/complete.zig");
const hilite = @import("repl/hilite.zig");
const table_builtins = @import("../runtime/connect/table_builtins.zig");
const kernel = @import("kernel.zig");
const eval = @import("../exec/eval.zig");

/// The first signal asks the run to stop at its next boundary; once aborting, a
/// further signal exits 130 at once, so ^C ^C is not held hostage by a slow read.
fn onTerminate(_: i32) callconv(.c) void {
    if (!runtime.terminate()) std.posix.exit(130);
}

fn installSignalHandlers() void {
    const term = std.posix.Sigaction{ .handler = .{ .handler = onTerminate }, .mask = std.posix.sigemptyset(), .flags = 0 };
    std.posix.sigaction(std.posix.SIG.TERM, &term, null);
    std.posix.sigaction(std.posix.SIG.INT, &term, null);
}

pub fn run(alloc: std.mem.Allocator) !void {
    installSignalHandlers();
    const args = try std.process.argsAlloc(alloc);
    defer std.process.argsFree(alloc, args);

    var stderr_buf: [4096]u8 = undefined;
    var stderr_file = std.fs.File.stderr().writerStreaming(&stderr_buf);
    const stderr = &stderr_file.interface;

    if (args.len < 2) {
        try usage(stderr);
        try stderr.flush();
        std.process.exit(2);
    }

    const verb = args[1];
    if (std.mem.eql(u8, verb, "check")) {
        std.process.exit(try cmdCheck(alloc, args));
    } else if (std.mem.eql(u8, verb, "run")) {
        std.process.exit(try cmdRun(alloc, args));
    } else if (std.mem.eql(u8, verb, "complete")) {
        std.process.exit(try cmdComplete(alloc, args));
    } else if (std.mem.eql(u8, verb, "catalog")) {
        std.process.exit(try cmdCatalog(alloc, args));
    } else if (std.mem.eql(u8, verb, "fmt")) {
        std.process.exit(try cmdFmt(alloc, args));
    } else if (std.mem.eql(u8, verb, "kernel")) {
        std.process.exit(try kernel.cmdKernel(alloc, args));
    } else if (std.mem.eql(u8, verb, "repl")) {
        if (try unexpectedArg(args, stderr)) std.process.exit(2);
        std.process.exit(try cmdRepl(alloc));
    } else if (std.mem.eql(u8, verb, "version") or std.mem.eql(u8, verb, "--version") or std.mem.eql(u8, verb, "-V")) {
        if (try unexpectedArg(args, stderr)) std.process.exit(2);
        var stdout_buf: [256]u8 = undefined;
        var stdout_file = std.fs.File.stdout().writerStreaming(&stdout_buf);
        try stdout_file.interface.print("basalt {s}\n", .{@import("build_options").version});
        try stdout_file.interface.flush();
        return;
    } else if (std.mem.eql(u8, verb, "help") or std.mem.eql(u8, verb, "-h") or std.mem.eql(u8, verb, "--help")) {
        var stdout_buf: [4096]u8 = undefined;
        var stdout_file = std.fs.File.stdout().writerStreaming(&stdout_buf);
        try usage(&stdout_file.interface);
        try stdout_file.interface.flush();
        return;
    }

    try stderr.print("error: unknown command `{s}`\n\n", .{verb});
    try usage(stderr);
    try stderr.flush();
    std.process.exit(2);
}

/// Reports and flushes the first argument after a verb that takes none.
fn unexpectedArg(args: [][:0]u8, stderr: *std.Io.Writer) !bool {
    if (args.len <= 2) return false;
    if (!try unknownOption(args[2], args[1], stderr))
        try stderr.print("error: unexpected argument `{s}`: `{s}` takes none\n", .{ args[2], args[1] });
    try stderr.flush();
    return true;
}

const unknownOption = @import("args.zig").unknownOption;
pub const parseLogFormat = @import("args.zig").parseLogFormat;
pub const CheckIssue = @import("cmd_check.zig").CheckIssue;
pub const CheckOpts = @import("cmd_check.zig").CheckOpts;
pub const checkText = @import("cmd_check.zig").checkText;
const cmdCheck = @import("cmd_check.zig").cmdCheck;
const cmdComplete = @import("cmd_complete.zig").cmdComplete;
const cmdCatalog = @import("cmd_catalog.zig").cmdCatalog;
const cmdFmt = @import("fmt.zig").cmdFmt;
pub const catalogJson = @import("cmd_catalog.zig").json;
pub const formatScript = @import("fmt.zig").format;
pub const scopeFor = @import("lookup.zig").scopeFor;
pub const resolveName = @import("lookup.zig").resolve;
pub const writeHover = @import("lookup.zig").writeHover;
pub const writeDefinition = @import("lookup.zig").writeDefinition;
pub const Origin = @import("entry.zig").Origin;
pub const originIn = @import("entry.zig").originIn;
pub const declOf = @import("entry.zig").declOf;
pub const isTableLet = @import("entry.zig").isTableLet;
pub const sliceAt = @import("entry.zig").sliceAt;
pub const nextTopSemi = @import("entry.zig").nextTopSemi;
pub const splitStatements = @import("entry.zig").splitStatements;
pub const declareFrom = @import("cmd_complete.zig").declareFrom;
pub const writeOfferIn = @import("cmd_complete.zig").writeOfferIn;
pub const writeOffer = @import("cmd_complete.zig").writeOffer;
const cmdRun = @import("cmd_run.zig").cmdRun;
pub const DeclKind = @import("entry.zig").DeclKind;
pub const DeclId = @import("entry.zig").DeclId;
pub const DeclStore = @import("entry.zig").DeclStore;
pub const Catalog = @import("repl/catalog.zig").Catalog;
pub const Completer = @import("repl/catalog.zig").Completer;
pub const Offer = @import("repl/catalog.zig").Offer;
pub const suggestFor = @import("repl/catalog.zig").suggestFor;
const cmdRepl = @import("repl/repl.zig").cmdRepl;
pub const Pending = @import("prepare.zig").Pending;
pub const Prepared = @import("prepare.zig").Prepared;
pub const PrepareError = @import("prepare.zig").PrepareError;
pub const sessionText = @import("prepare.zig").sessionText;
pub const sessionTextWith = @import("prepare.zig").sessionTextWith;
pub const declarationsStand = @import("prepare.zig").declarationsStand;
pub const heldLetsBut = @import("prepare.zig").heldLetsBut;
pub const freshTables = @import("prepare.zig").freshTables;
pub const prepareEntry = @import("prepare.zig").prepareEntry;
pub const prepareEntryWith = @import("prepare.zig").prepareEntryWith;
pub const LetFreezer = @import("prepare.zig").LetFreezer;
pub const appendDisplaySinks = @import("repl/repl.zig").appendDisplaySinks;

fn usage(w: anytype) !void {
    try w.writeAll(
        \\basalt — a SQL-driven data pipeline engine
        \\
        \\usage:
        \\  basalt run   <script>|-|-c <script> [-p key=value ...] [-j N]
        \\               run a pipeline
        \\  basalt check <script>|-|-c <script> [--format json] [--known t1,t2] [--pin]
        \\               parse and validate without running, reporting every problem;
        \\               `EXPLAIN` prints the plan; json: an array of diagnostics with
        \\               their ranges; --known: tables the script reads, undeclared
        \\  basalt complete <script>|-|-c <script> --pos N [--connect] [--utf16]
        \\               what Tab offers at offset N (bytes, or UTF-16 units), as JSON
        \\  basalt fmt   <script>|-|-c <script> [--check] [--known t1,t2]
        \\               lay a script out in the house style, changing only blanks;
        \\               a file is rewritten, --check only says whether it would be
        \\  basalt catalog [--format json]
        \\               every built-in function, keyword and type, with signatures
        \\               and docs
        \\  basalt repl  interactive read-eval-print loop
        \\  basalt kernel [--format FMT] [-j N] [--catalog-ttl S] [--scan-cache SIZE]
        \\               [--max-rows N] [--max-bytes SIZE] [--op-memory SIZE]
        \\               [--spill-cap SIZE] [--sandbox FILE] [--store DIR]
        \\               [--store-write] [--store-keep-free SIZE]
        \\               [--store-keep-old S]
        \\               a session for a notebook: NDJSON requests on stdin, framed
        \\               results and a JSON status per script on stdout; what
        \\               database catalogs answered is kept S seconds (300), and
        \\               with --scan-cache the rows file and lake reads decode, up
        \\               to SIZE, while their source's version stands; with
        \\               --sandbox FILE, FILE's declarations run first, trusted,
        \\               each request may read only the tables they serve, and on
        \\               Linux the kernel opens only the files FILE reads; with
        \\               --store DIR, what materialized views copied there is
        \\               read in their sources' place, and with --store-write
        \\               REFRESH MATERIALIZED VIEW renews it
        \\  basalt version  print the version and exit
        \\  basalt help  show this help
        \\
        \\script:
        \\  a path, `-` for stdin, or `-c <script>` for an inline script
        \\  a terminal `SELECT ...;` prints a table; `LOAD INTO <target> AS <query>;` writes
        \\  see https://leonardomb1.github.io/basalt/ (or docs/ in the source) for the dialect
        \\
        \\sources and sinks:
        \\  files      CSV and Parquet, by path or URL, Arrow IPC (.arrow, .feather,
        \\             .ipc, .arrows; local), Excel (.xlsx, read and written;
        \\             WITH (sheet = 'Name'), reads also range = 'B3:F200',
        \\             header = false), JSON (.json, .ndjson, .jsonl;
        \\             WITH (items = 'data.rows') on a read, WITH (array = true)
        \\             on a write for one array, not NDJSON), XML (.xml; WITH
        \\             (row = 'Item') on a read, (root = .., row = ..) on a write)
        \\             and Avro (.avro, read and written; WITH (compression =
        \\             'deflate'|'snappy'|'none') on a write)
        \\             — the extension picks the format; another needs WITH (format
        \\             = 'csv'|'parquet'|'arrow'|'json'|'ndjson'|'xml'|'avro').
        \\             WITH (delimiter = ';', encoding = 'latin1') for non-comma,
        \\             non-UTF-8 CSV (also cp1252; delimiter works on a sink too).
        \\             WITH (format = 'records', newline = 'crlf') writes one
        \\             STRING or BYTES column a row verbatim (fixed-width files)
        \\  delta      a folder holding _delta_log/ reads as the Delta table: its live
        \\             files, typed by its schema; WITH (version = N) an older one,
        \\             WITH (timestamp = '2026-11-02 06:00:00') the one of that time,
        \\             WITH (changes_from = N[, changes_to = M]) its change feed.
        \\             LOAD INTO 'folder/' appends to it, REPLACEs it, or
        \\             UPSERT ON (k) [PARTIAL COLS (c)] merges rows into it; WITH
        \\             (format = 'delta', partition_by = 'c') creates one;
        \\             table_properties = 'delta.enableChangeDataFeed=true, ...'
        \\             turns features on (UniForm: delta.enableIcebergCompatV2).
        \\             conn.catalog.schema.table through CREATE CONNECTION <conn>
        \\             TYPE unity OPTIONS (uri = '...'), a Unity Catalog, its
        \\             managed tables committed through it. CALL delta_restore,
        \\             delta_vacuum, delta_optimize; FROM table_history('<table>')
        \\  iceberg    a folder holding metadata/*.metadata.json reads as the Iceberg
        \\             table (v1-v3, past its deletes): WITH (snapshot_id = N) or
        \\             (timestamp = '...') an older snapshot; a metadata file's path
        \\             that version; conn.ns.table through CREATE CONNECTION <conn>
        \\             TYPE iceberg OPTIONS (uri = '...'), a REST catalog. LOAD
        \\             INTO appends, REPLACEs or UPSERTs; INSERT, DELETE, UPDATE
        \\             merge on read; WITH (format = 'iceberg', partition_by =
        \\             'day(ts), bucket(16, id)') creates one (a catalog's: its
        \\             first write), format_version = 3, sort_by = 'v DESC';
        \\             on a table partition_by and sort_by evolve it, merge_schema
        \\             adds columns, equality_deletes = true UPSERTs unread;
        \\             CALL iceberg_expire_snapshots('<table>'),
        \\             CALL iceberg_remove_orphan_files('<table>'),
        \\             CALL iceberg_optimize('<table>') compacts small files
        \\  stdin      FROM STDIN reads CSV, or JSON/NDJSON/XML/Avro WITH (format =
        \\             'avro'), piped in; not when the script itself comes from stdin
        \\  archives   file.csv.gz / .csv.zst stream through the codec;
        \\             'archive.zip :: inner.csv' reads one member (`::` optional
        \\             when the zip holds one file). Neither is splittable, so
        \\             both read serially whatever -j says
        \\  object     az://<account>/<container>/<path> or s3://<bucket>/<key>, and a
        \\             trailing / reads every object under that prefix as one table;
        \\             az://<conn>/... through CREATE CONNECTION <conn> TYPE azure
        \\  sftp       sftp://<conn>/<path> through CREATE CONNECTION <conn> TYPE sftp
        \\             (or sftp://user@host/path), read and written; the host key is
        \\             checked against known_hosts or a pinned host_key, never trusted
        \\  smb        smb://<conn>/<share>/<path> through CREATE CONNECTION <conn> TYPE smb
        \\             (or smb://user@host/share/path), read and written; NTLMv2 or
        \\             Kerberos (realm), every message signed (SMB 2.1 to 3.1.1)
        \\  ftp        ftp://[user[:pass]@]host/path or ftp://<conn>/path through
        \\             CREATE CONNECTION <conn> TYPE ftp, read only; anonymous by
        \\             default; each file is downloaded once per run and read
        \\             locally, a trailing / a folder with its subfolders
        \\  databases  postgres, mysql, sqlserver, starrocks, doris, clickhouse
        \\             (CREATE CONNECTION ... TYPE ...)
        \\  http       REST sources and sinks
        \\
        \\credentials:
        \\  a connection named `erp` reads ERP_USER / ERP_PASS from the environment;
        \\  explicit user = ... / password = ... override it. Azure uses AZURE_STORAGE_KEY
        \\  or AZURE_STORAGE_SAS_TOKEN (and AZURE_BLOB_ENDPOINT to point at an emulator),
        \\  an azure connection its own key or sas_token; S3 uses AWS_ACCESS_KEY_ID /
        \\  AWS_SECRET_ACCESS_KEY (+ AWS_SESSION_TOKEN, AWS_REGION, and AWS_ENDPOINT_URL
        \\  for MinIO and friends). HTTP(S) goes through HTTPS_PROXY / HTTP_PROXY /
        \\  ALL_PROXY (user:password@ in the URL for proxy auth) except NO_PROXY hosts;
        \\  BASALT_CA_BUNDLE or SSL_CERT_FILE adds an internal CA to the system's.
        \\
        \\options:
        \\  -p, --param k=v    bind a PARAM declared by the script (repeatable)
        \\  -j, --threads N    parallelism: key-range lanes for a splittable SQL read,
        \\                     byte-range chunks for a local CSV, and row-group morsels
        \\                     for a Parquet — over aggregate / distinct / top-N / join /
        \\                     map-only pipelines. `EXPLAIN` names which one a query gets.
        \\                     (default: one per physical core; a map pipeline keeps file order at
        \\                     any -j, except into a table, which has none. A float SUM is
        \\                     reproducible for a given -j but not across values of it —
        \\                     CAST to DECIMAL for a total that never varies.)
        \\  --max-rows N       a SELECT printed to stdout keeps its first N rows and stops
        \\                     reading there — a preview of a huge source in milliseconds
        \\  --op-memory SIZE   memory one join, sort or aggregate may hold before it
        \\                     spills to disk (default 2GB; SIZE as 512MB, 8GB, 2GiB)
        \\  --spill-dir DIR    where spills go (default $TMPDIR, else /tmp), in a
        \\                     directory of the run's own, removed when the run ends
        \\  --spill-cap SIZE   disk a run may spill to (default 8GB); past it the
        \\                     run fails cleanly
        \\  --format FMT       table|json|csv|tsv|arrow|parquet|xlsx — what a SELECT writes to stdout.
        \\                     table: every row and column, for reading, closed by a
        \\                     `(N rows)` line. json: NDJSON rows (and a summary object
        \\                     for a LOAD run). csv, tsv: a header and the rows, quoted
        \\                     as a .csv sink quotes them, nothing else. arrow: an Arrow
        \\                     IPC stream per result, each naming its statement, kind
        \\                     and position in schema metadata; EXPLAIN is a result
        \\  --log-format FMT   text|json — stderr log format (default text;
        \\                     json is NDJSON, one object per line, for collectors)
        \\  --log-level LVL    error|warn|info|debug (default warn)
        \\  --trace FILE       run: write a timeline of its parallel work (lanes, row
        \\                     groups, merge partitions, emits) as Chrome trace JSON,
        \\                     for ui.perfetto.dev or chrome://tracing
        \\  --no-progress      no live progress line (it is only ever drawn when
        \\                     stderr is a terminal, and never under -q or
        \\                     --log-format json)
        \\  -q, --quiet        suppress warnings too: errors only (the run summary
        \\                     still prints)
        \\
    );
}

test "every meta command the REPL handles is one Tab offers, and the other way round" {
    const src = @embedFile("repl/repl.zig");
    for (complete.meta_commands) |m| {
        if (std.mem.eql(u8, m, "\\quit") or std.mem.eql(u8, m, "\\h") or std.mem.eql(u8, m, "\\q") or std.mem.eql(u8, m, "\\help") or std.mem.eql(u8, m, "\\cls") or std.mem.eql(u8, m, "\\clear")) continue;
        var needle_buf: [64]u8 = undefined;
        const needle = try std.fmt.bufPrint(&needle_buf, "\"\\\\{s}\"", .{m[1..]});
        if (std.mem.indexOf(u8, src, needle) == null) {
            std.debug.print("Tab offers `{s}` but metaCommand does not handle it\n", .{m});
            return error.TestUnexpectedResult;
        }
    }
    const body_start = std.mem.indexOf(u8, src, "\nfn metaCommand(").?;
    const body_end = std.mem.indexOfPos(u8, src, body_start + 1, "\nfn ").?;
    var it = std.mem.splitSequence(u8, src[body_start..body_end], "std.mem.eql(u8, cmd, \"\\\\");
    _ = it.next();
    var scraped: usize = 0;
    while (it.next()) |rest| {
        const end = std.mem.indexOfScalar(u8, rest, '"') orelse continue;
        scraped += 1;
        var cmd_buf: [64]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&cmd_buf, "\\{s}", .{rest[0..end]});
        var offered = false;
        for (complete.meta_commands) |m| if (std.mem.eql(u8, m, cmd)) {
            offered = true;
        };
        if (!offered) {
            std.debug.print("metaCommand handles `{s}` but Tab does not offer it\n", .{cmd});
            return error.TestUnexpectedResult;
        }
    }
    try std.testing.expect(scraped >= 17);
}

test "Tab's built-in functions are exactly the engine's: every scalar, aggregate, window and table function, nothing else" {
    const listed = struct {
        fn has(n: []const u8) bool {
            for (complete.builtin_functions) |f| if (std.mem.eql(u8, f.name, n)) return true;
            return false;
        }
    };
    for (eval.builtins) |b| if (!std.mem.startsWith(u8, b.name, "__") and !listed.has(b.name)) {
        std.debug.print("scalar builtin `{s}` is missing from complete.builtin_functions\n", .{b.name});
        return error.TestUnexpectedResult;
    };
    for (aggregates.specs) |sp| for (sp.names) |n| if (!listed.has(n)) {
        std.debug.print("aggregate `{s}` is missing from complete.builtin_functions\n", .{n});
        return error.TestUnexpectedResult;
    };
    for (stats.names) |n| if (!listed.has(n)) {
        std.debug.print("statistic `{s}` is missing from complete.builtin_functions\n", .{n});
        return error.TestUnexpectedResult;
    };
    inline for (@typeInfo(ast.WinKind).@"enum".fields) |f| try std.testing.expect(listed.has(f.name));
    const syntax = [_][]const u8{ "cast", "try_cast", "if" };
    for (complete.builtin_functions, 0..) |f, i| {
        for (complete.builtin_functions[0..i]) |prev| try std.testing.expect(!std.mem.eql(u8, prev.name, f.name));
        try std.testing.expect(std.mem.startsWith(u8, f.sig, f.name) and f.sig[f.name.len] == '(');
        const known = eval.lookupBuiltin(f.name) != null or
            aggregates.lookup(f.name) != null or
            stats.isStat(f.name) or
            std.meta.stringToEnum(ast.WinKind, f.name) != null or
            table_builtins.lookup(f.name) != null or
            for (syntax) |x| (if (std.mem.eql(u8, x, f.name)) break true) else false;
        if (!known) {
            std.debug.print("complete.builtin_functions lists `{s}`, which the engine does not know\n", .{f.name});
            return error.TestUnexpectedResult;
        }
    }
}

test "Tab offers every table builtin, as a keyword or a function" {
    for (table_builtins.table) |b| {
        const offered = for (hilite.keywords) |k| {
            if (std.ascii.eqlIgnoreCase(k, b.sig.name)) break true;
        } else for (complete.builtin_functions) |f| {
            if (std.ascii.eqlIgnoreCase(f.name, b.sig.name)) break true;
        } else false;
        if (!offered) {
            std.debug.print("table builtin `{s}` is not offered by Tab\n", .{b.sig.name});
            return error.TestUnexpectedResult;
        }
    }
}

test {
    _ = @import("args.zig");
    _ = @import("repl/catalog.zig");
    _ = @import("cmd_catalog.zig");
    _ = @import("cmd_check.zig");
    _ = @import("cmd_complete.zig");
    _ = @import("cmd_run.zig");
    _ = @import("entry.zig");
    _ = @import("lookup.zig");
    _ = @import("fmt.zig");
    _ = @import("prepare.zig");
    _ = @import("repl/repl.zig");
    _ = @import("repl/wizard.zig");
}
