//! What every command shares: loading the script (a path, `-` or `-c`), finding it
//! among the flags, `-j`, and printing a diagnostic as text or JSON.

const ast = @import("../lang/ast.zig");
const include = @import("../lang/include.zig");
const include_fetch = @import("../net/include_fetch.zig");
const obs = @import("../exec/obs.zig");
const env = @import("../runtime/env.zig");
const parseByteSize = @import("../runtime/env.zig").parseByteSize;
const jsontext = @import("../exec/jsontext.zig");
const std = @import("std");
const scope = @import("../lang/scope.zig");
const msgfmt = @import("../base/msgfmt.zig");

const Source = struct { label: []const u8, text: []const u8, dir: []const u8 = "." };

/// `Usage` is a command line without a script (exit 2); `Unreadable` a script that
/// could not be read (exit 1). Either is reported on `stderr` here.
pub const LoadError = error{ Usage, Unreadable };

/// The exit code for a script that could not be loaded.
pub fn loadExit(e: LoadError) u8 {
    return switch (e) {
        error.Usage => 2,
        error.Unreadable => 1,
    };
}

/// Exactly one script: a second path, or a path beside `-c`, is a `Usage` error
/// rather than silently ignored.
pub fn loadSource(arena: std.mem.Allocator, verb: []const u8, args: [][:0]u8, stderr: *std.Io.Writer) !Source {
    const first = scriptArg(args);
    var i: usize = 2;
    while (i < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], "-c") or std.mem.eql(u8, args[i], "--command")) {
            if (i + 1 >= args.len) {
                try stderr.print("error: missing script after `{s}`\n", .{args[i]});
                return error.Usage;
            }
            if (first) |p| {
                try stderr.print("error: `{s}` and a script path `{s}` both given; give one\n", .{ args[i], args[p] });
                return error.Usage;
            }
            return Source{ .label = "<command>", .text = args[i + 1] };
        }
    }
    const at = first orelse {
        try stderr.print("error: `{s}` requires a <script> path, `-` for stdin, or `-c <script>`\n", .{verb});
        return error.Usage;
    };
    if (nextPositional(args, at + 1)) |extra| {
        try stderr.print("error: unexpected argument `{s}`: `{s}` takes one script\n", .{ args[extra], verb });
        return error.Usage;
    }
    if (std.mem.eql(u8, args[at], "-")) {
        const text = std.fs.File.stdin().readToEndAlloc(arena, 8 << 20) catch |e| {
            try stderr.print("error: cannot read script from stdin: {s}\n", .{@errorName(e)});
            return error.Unreadable;
        };
        return Source{ .label = "<stdin>", .text = text };
    }
    const path = args[at];
    const text = std.fs.cwd().readFileAlloc(arena, path, 8 << 20) catch |e| {
        try stderr.print("error: cannot read `{s}`: {s}\n", .{ path, @errorName(e) });
        return error.Unreadable;
    };
    return Source{ .label = path, .text = text, .dir = std.fs.path.dirname(path) orelse "." };
}

const valued_flags = [_][]const u8{ "-c", "--command", "-p", "--param", "-j", "--threads", "--format", "--log-format", "--log-level", "--max-rows", "--pos", "--known", "--spill-dir", "--spill-cap", "--op-memory", "--trace" };

/// The first argument that is neither a flag nor a flag's value, `-` included, so the
/// script may come before or after its flags.
pub fn scriptArg(args: [][:0]u8) ?usize {
    return nextPositional(args, 2);
}

fn nextPositional(args: [][:0]u8, from: usize) ?usize {
    var i = from;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        if (std.mem.eql(u8, a, "-")) return i;
        if (a.len > 0 and a[0] == '-') {
            for (valued_flags) |f| if (std.mem.eql(u8, a, f)) {
                i += 1;
                break;
            };
            continue;
        }
        return i;
    }
    return null;
}

/// Where a binding came from: a `-p` flag, or a kernel request's `params` object.
pub const ParamVia = enum { flag, request };

/// Why a binding of `name` cannot bind in `prog`: a LET, or no such PARAM (a typo would
/// otherwise run on the default). Null when a PARAM of that name is declared.
pub fn paramProblem(arena: std.mem.Allocator, prog: ast.Program, name: []const u8, via: ParamVia) !?[]const u8 {
    if (prog.modular) {
        if (prog.inputName(name) != null) return null;
        const bare = if (std.mem.indexOfScalar(u8, name, '.')) |dot| name[dot + 1 ..] else name;
        for (prog.stmts) |s| if (s == .param and std.mem.eql(u8, scope.shown(s.param.name), bare)) {
            for (prog.inputs) |in| if (std.mem.eql(u8, in.internal, s.param.name))
                return try msgfmt.allocPrint(arena, "`{s}`: this script binds that PARAM as `{s}`", .{ name, in.external });
            const where = prog.fileOf(s.param.pos) orelse "an included file";
            return try msgfmt.allocPrint(arena, "`{s}`: PARAM `{s}` is declared in `{s}`, which the script does not expose; declare it `EXPORT PARAM` there and include that file from the script to bind it", .{ name, bare, where });
        };
    }
    for (prog.stmts) |s| switch (s) {
        .param => |p| if (std.mem.eql(u8, p.name, name)) return null,
        .let_const => |l| if (std.mem.eql(u8, l.name, name))
            return try msgfmt.allocPrint(arena, "`{s}` is a LET, not a PARAM — it cannot be bound externally", .{name}),
        .let_table => |l| if (std.mem.eql(u8, l.name, name))
            return try msgfmt.allocPrint(arena, "`{s}` is a LET, not a PARAM — it cannot be bound externally", .{name}),
        else => {},
    };
    return switch (via) {
        .flag => try msgfmt.allocPrint(arena, "`-p {s}`: the script declares no PARAM `{s}`", .{ name, name }),
        .request => try msgfmt.allocPrint(arena, "`params.{s}`: neither the script nor the session declares a PARAM `{s}`", .{ name, name }),
    };
}

/// The first `-p` key given twice, which would otherwise bind one of the values silently.
pub fn repeatedKey(keys: []const []const u8) ?[]const u8 {
    for (keys, 0..) |k, i| for (keys[i + 1 ..]) |o| if (std.mem.eql(u8, k, o)) return k;
    return null;
}

/// Reports a dash-prefixed argument no branch claimed (`-` alone is stdin), so the
/// caller exits 2: a typo like `--treads` once ran single-threaded without a word.
pub fn unknownOption(arg: []const u8, verb: []const u8, stderr: *std.Io.Writer) !bool {
    if (arg.len < 2 or arg[0] != '-') return false;
    try stderr.print("error: unknown option `{s}` for `{s}` — see `basalt help`\n", .{ arg, verb });
    return true;
}

pub fn parseLogFormat(v: []const u8) ?obs.Format {
    if (std.mem.eql(u8, v, "text")) return .text;
    if (std.mem.eql(u8, v, "json")) return .json;
    if (std.mem.eql(u8, v, "auto")) return .auto;
    return null;
}

fn printDiag(stderr: *std.Io.Writer, label: []const u8, level: []const u8, tag: []const u8, pos: ?ast.Pos, msg: []const u8) !void {
    if (pos) |p|
        try stderr.print("{s}:{d}:{d}: {s}{s}: {s}\n", .{ label, p.line, p.col, level, tag, msg })
    else
        try stderr.print("{s}: {s}{s}: {s}\n", .{ label, level, tag, msg });
}

pub const ErrOut = struct {
    w: *std.Io.Writer,
    json: bool,
    label: []const u8,
    bare: bool = false,
    files: []const []const u8 = &.{},

    const Located = struct {
        msg: []const u8,
        pos: ?ast.Pos = null,
        end: ?ast.Pos = null,
        file: ?[]const u8 = null,
        transient: bool = false,
        event: []const u8 = "script_error",
        level: []const u8 = "error",
    };

    pub fn report(self: ErrOut, e: Located) !void {
        const file = e.file orelse (ast.Program{ .stmts = &.{}, .files = self.files }).fileOf(e.pos) orelse self.label;
        if (!self.json) {
            return printDiag(self.w, file, e.level, if (e.transient) " (transient)" else "", e.pos, e.msg);
        }
        if (self.bare)
            try self.w.print("{{\"level\":\"{s}\",\"msg\":", .{e.level})
        else
            try self.w.print("{{\"ts\":{d},\"level\":\"{s}\",\"event\":\"{s}\",\"msg\":", .{ std.time.milliTimestamp(), e.level, e.event });
        try jsontext.string(self.w, e.msg);
        try self.w.writeAll(",\"file\":");
        try jsontext.string(self.w, file);
        if (e.pos) |p| {
            try self.w.print(",\"line\":{d},\"col\":{d}", .{ p.line, p.col });
            if (e.end) |x| try self.w.print(",\"end_line\":{d},\"end_col\":{d}", .{ x.line, x.col });
        }
        try self.w.print(",\"class\":\"{s}\"}}", .{if (e.transient) "transient" else "permanent"});
        if (!self.bare) try self.w.writeByte('\n');
    }
};

/// Whether `--log-format` asks for JSON, read before the flags are parsed: the last
/// one wins, as in the parse.
pub fn wantsJsonLog(args: [][:0]u8) bool {
    var json = false;
    var i: usize = 2;
    while (i + 1 < args.len) : (i += 1) {
        if (std.mem.eql(u8, args[i], "--log-format")) json = parseLogFormat(args[i + 1]) == .json;
    }
    return json;
}

test "sharedFlag: every command spells -j alike, and takes only its own groups" {
    var w = std.Io.Writer.Discarding.init(&.{});
    var argv = [_][:0]u8{ @constCast("basalt"), @constCast("kernel"), @constCast("-j8"), @constCast("--threads=3"), @constCast("--log-level"), @constCast("info") };
    var f = Flags{};
    var i: usize = 2;
    try std.testing.expect((try sharedFlag(&argv, &i, &f, .{ .output = true }, &w.writer)).?);
    try std.testing.expectEqual(@as(?usize, 8), f.threads);
    i = 3;
    try std.testing.expect((try sharedFlag(&argv, &i, &f, .{ .output = true }, &w.writer)).?);
    try std.testing.expectEqual(@as(?usize, 3), f.threads);
    i = 4;
    try std.testing.expect(!(try sharedFlag(&argv, &i, &f, .{ .log = false, .output = true }, &w.writer)).?);
    try std.testing.expect((try sharedFlag(&argv, &i, &f, .{}, &w.writer)).?);
    try std.testing.expectEqual(obs.Level.info, f.log.level);
}

test "sharedFlag: --op-memory and --spill-cap take sizes, only for a command that takes memory flags" {
    var w = std.Io.Writer.Allocating.init(std.testing.allocator);
    defer w.deinit();
    var argv = [_][:0]u8{ @constCast("basalt"), @constCast("kernel"), @constCast("--op-memory"), @constCast("64MB"), @constCast("--spill-cap"), @constCast("1GB"), @constCast("--spill-cap"), @constCast("lots") };
    var f = Flags{};
    try std.testing.expectEqual((env.RunOptions{}).op_memory, f.op_memory);
    var i: usize = 2;
    try std.testing.expect(!(try sharedFlag(&argv, &i, &f, .{ .output = true }, &w.writer)).?);
    try std.testing.expect((try sharedFlag(&argv, &i, &f, .{ .memory = true }, &w.writer)).?);
    try std.testing.expectEqual(@as(usize, 64 << 20), f.op_memory);
    i = 4;
    try std.testing.expect((try sharedFlag(&argv, &i, &f, .{ .memory = true }, &w.writer)).?);
    try std.testing.expectEqual(@as(u64, 1 << 30), f.spill_cap);
    i = 6;
    try std.testing.expect((try sharedFlag(&argv, &i, &f, .{ .memory = true }, &w.writer)) == null);
    try std.testing.expectEqualStrings("error: invalid --spill-cap `lots` — a size such as 512MB, 8GB or 2GiB\n", w.written());
}

test "ErrOut: a JSON error whose message or file is not UTF-8 still parses" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var aw = std.Io.Writer.Allocating.init(a);
    const out = ErrOut{ .w = &aw.writer, .json = true, .label = "s.sql", .bare = true };
    try out.report(.{ .msg = "cannot read 'caf\xe9'", .file = "d\xedr/x.csv" });
    const Got = struct { level: []const u8, msg: []const u8, file: []const u8, class: []const u8 };
    const got = try std.json.parseFromSliceLeaky(Got, a, aw.written(), .{});
    try std.testing.expectEqualStrings("cannot read 'caf\u{FFFD}'", got.msg);
    try std.testing.expectEqualStrings("d\u{FFFD}r/x.csv", got.file);
}

test "wantsJsonLog: the last --log-format wins" {
    var argv = [_][:0]u8{ @constCast("basalt"), @constCast("run"), @constCast("--log-format"), @constCast("json"), @constCast("--log-format"), @constCast("text") };
    try std.testing.expect(!wantsJsonLog(&argv));
    argv[5] = @constCast("json");
    try std.testing.expect(wantsJsonLog(&argv));
}

/// The AST slices into `src.text` and the included files' texts, so all must outlive
/// it. An error in an included file names that file's path and lines.
pub fn parseSrcTo(arena: std.mem.Allocator, src: Source, eo: ErrOut) !?ast.Program {
    var diag: include.Diag = .{};
    return include.loadProgramOpts(arena, src.text, src.label, src.dir, &diag, .{ .fetch = include_fetch.fetch(), .parse = .{ .is_builtin = @import("../exec/builtins.zig").isBuiltin } }) catch |e| switch (e) {
        error.ParseFailed => {
            const p = diag.parse;
            try eo.report(.{
                .msg = p.msg,
                .pos = .{ .line = p.line, .col = p.col },
                .end = if (p.end_line > 0) ast.Pos{ .line = p.end_line, .col = p.end_col } else null,
                .file = if (diag.label.len > 0) diag.label else null,
                .event = "parse_error",
            });
            return null;
        },
        error.OutOfMemory => return e,
    };
}

pub fn nextVal(args: [][:0]u8, i: *usize, flag: []const u8, stderr: *std.Io.Writer) !?[]const u8 {
    i.* += 1;
    if (i.* >= args.len) {
        try stderr.print("error: missing value after `{s}`\n", .{flag});
        return null;
    }
    return args[i.*];
}

/// A byte-size flag's value (`512MB`, `8GB`, `2GiB`); null once a bad one is
/// reported, for the caller to exit 2.
pub fn sizeFlag(v: []const u8, flag: []const u8, stderr: *std.Io.Writer) !?u64 {
    if (parseByteSize(v)) |n| return n;
    try stderr.print("error: invalid {s} `{s}` — a size such as 512MB, 8GB or 2GiB\n", .{ flag, v });
    return null;
}

/// The flags several commands share, as parsed so far.
pub const Flags = struct {
    log: env.LogConfig = .{},
    format: ?env.StdoutFormat = null,
    max_rows: ?u64 = null,
    threads: ?usize = null,
    op_memory: usize = (env.RunOptions{}).op_memory,
    spill_cap: u64 = (env.RunOptions{}).spill_cap,
};

/// Which of the shared flags a command takes: logging, output shape and lanes, and
/// the memory and disk a run's operators hold (`--op-memory`, `--spill-cap`).
pub const FlagSet = struct { log: bool = true, output: bool = false, memory: bool = false };

/// Parse `args[i.*]` when it is one of `set`'s flags: true when it was, false when
/// it is not one, null once a bad value has been reported (exit 2).
pub fn sharedFlag(args: [][:0]u8, i: *usize, f: *Flags, comptime set: FlagSet, stderr: *std.Io.Writer) !?bool {
    const a = args[i.*];
    const eql = std.mem.eql;
    if (set.log) {
        if (eql(u8, a, "--quiet") or eql(u8, a, "-q")) {
            f.log.quiet = true;
            return true;
        }
        if (eql(u8, a, "--log-format")) {
            const v = (try nextVal(args, i, a, stderr)) orelse return null;
            f.log.format = parseLogFormat(v) orelse return badFlag(stderr, "--log-format must be auto|text|json", .{});
            return true;
        }
        if (eql(u8, a, "--log-level")) {
            const v = (try nextVal(args, i, a, stderr)) orelse return null;
            f.log.level = obs.Level.parse(v) orelse return badFlag(stderr, "--log-level must be error|warn|info|debug", .{});
            return true;
        }
    }
    if (set.output) {
        if (threadFlagValue(a, args, i)) |tv| {
            f.threads = @max(1, std.fmt.parseInt(usize, tv, 10) catch return badFlag(stderr, "invalid --threads `{s}`", .{tv}));
            return true;
        }
        if (eql(u8, a, "--format")) {
            const v = (try nextVal(args, i, a, stderr)) orelse return null;
            f.format = std.meta.stringToEnum(env.StdoutFormat, v) orelse return badFlag(stderr, "--format must be table|json|csv|tsv|arrow|parquet|xlsx", .{});
            return true;
        }
        if (eql(u8, a, "--max-rows")) {
            const v = (try nextVal(args, i, a, stderr)) orelse return null;
            f.max_rows = std.fmt.parseInt(u64, v, 10) catch return badFlag(stderr, "invalid --max-rows `{s}`", .{v});
            return true;
        }
    }
    if (set.memory) {
        if (eql(u8, a, "--spill-cap")) {
            const v = (try nextVal(args, i, a, stderr)) orelse return null;
            f.spill_cap = (try sizeFlag(v, a, stderr)) orelse return null;
            return true;
        }
        if (eql(u8, a, "--op-memory")) {
            const v = (try nextVal(args, i, a, stderr)) orelse return null;
            const n = (try sizeFlag(v, a, stderr)) orelse return null;
            f.op_memory = std.math.cast(usize, n) orelse return badFlag(stderr, "--op-memory `{s}` is more than this machine can address", .{v});
            return true;
        }
    }
    return false;
}

fn badFlag(stderr: *std.Io.Writer, comptime fmt: []const u8, args: anytype) !?bool {
    try stderr.print("error: " ++ fmt ++ "\n", args);
    return null;
}

pub fn threadFlagValue(a: []const u8, args: [][:0]u8, i: *usize) ?[]const u8 {
    if (std.mem.eql(u8, a, "-j") or std.mem.eql(u8, a, "--threads")) {
        if (i.* + 1 < args.len) {
            i.* += 1;
            return args[i.*];
        }
        return "";
    }
    if (std.mem.startsWith(u8, a, "-j")) return a[2..];
    if (std.mem.startsWith(u8, a, "--threads=")) return a["--threads=".len..];
    return null;
}

pub fn testArgv(arena: std.mem.Allocator, strs: []const []const u8) ![][:0]u8 {
    const out = try arena.alloc([:0]u8, strs.len);
    for (strs, 0..) |s, i| out[i] = try arena.dupeZ(u8, s);
    return out;
}

test "scriptArg: the script is found whatever order flags and it come in" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { argv: []const []const u8, want: ?usize };
    const cases = [_]Case{
        .{ .argv = &.{ "basalt", "run", "x.sql", "--format", "json" }, .want = 2 },
        .{ .argv = &.{ "basalt", "run", "--format", "json", "x.sql" }, .want = 4 },
        .{ .argv = &.{ "basalt", "run", "--format", "json", "-" }, .want = 4 },
        .{ .argv = &.{ "basalt", "run", "-p", "k=v", "-j", "4", "--quiet", "x.sql" }, .want = 7 },
        .{ .argv = &.{ "basalt", "run", "-j8", "x.sql" }, .want = 3 },
        .{ .argv = &.{ "basalt", "run", "--format", "json" }, .want = null },
        .{ .argv = &.{ "basalt", "check", "-p", "out.sql" }, .want = null },
        .{ .argv = &.{ "basalt", "check", "--known", "t1,t2", "x.sql" }, .want = 4 },
        .{ .argv = &.{ "basalt", "run", "-c", "SELECT 1 AS v;", "--format", "json" }, .want = null },
        .{ .argv = &.{ "basalt", "run", "--spill-dir", "/scratch", "--spill-cap", "1GB", "--op-memory", "64MB", "x.sql" }, .want = 8 },
    };
    for (cases) |c| try std.testing.expectEqual(c.want, scriptArg(try testArgv(a, c.argv)));
}

test "loadSource: a second script, or a path beside -c, is a usage error" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var out: [512]u8 = undefined;
    const bad = [_][]const []const u8{
        &.{ "basalt", "run", "s.sql", "other.sql" },
        &.{ "basalt", "run", "s.sql", "-c", "SELECT 1 AS v;" },
        &.{ "basalt", "run", "-c", "SELECT 1 AS v;", "s.sql" },
    };
    for (bad) |argv| {
        var w = std.Io.Writer.fixed(&out);
        try std.testing.expectError(error.Usage, loadSource(a, "run", try testArgv(a, argv), &w));
        try std.testing.expect(std.mem.indexOf(u8, w.buffered(), ".sql`") != null);
    }
    var w = std.Io.Writer.fixed(&out);
    const src = try loadSource(a, "run", try testArgv(a, &.{ "basalt", "run", "-p", "k=v", "-c", "SELECT 1 AS v;", "--format", "json" }), &w);
    try std.testing.expectEqualStrings("SELECT 1 AS v;", src.text);
}

test "paramProblem and repeatedKey: -p must name a declared PARAM, once" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: include.Diag = .{};
    const prog = try include.loadProgram(a, "PARAM d INT DEFAULT 0; LET k = 1; SELECT $d AS v;", "t.sql", ".", &diag);
    try std.testing.expect((try paramProblem(a, prog, "d", .flag)) == null);
    try std.testing.expect(std.mem.indexOf(u8, (try paramProblem(a, prog, "k", .flag)).?, "is a LET") != null);
    try std.testing.expectEqualStrings("`-p zz`: the script declares no PARAM `zz`", (try paramProblem(a, prog, "zz", .flag)).?);
    try std.testing.expectEqualStrings("`params.zz`: neither the script nor the session declares a PARAM `zz`", (try paramProblem(a, prog, "zz", .request)).?);
    try std.testing.expectEqualStrings("d", repeatedKey(&.{ "d", "e", "d" }).?);
    try std.testing.expect(repeatedKey(&.{ "d", "e" }) == null);
}

test "paramProblem: an included PARAM binds by the name the script sees it under, and a private one not at all" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "lib.sql", .data = "EXPORT PARAM env STRING DEFAULT 'dev';\nPARAM key STRING DEFAULT 'k';\nEXPORT FUNCTION f() AS $key;\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    var diag: include.Diag = .{};
    const plain = try include.loadProgram(a, "@include 'lib.sql';\nSELECT $env AS e;", "t.sql", base, &diag);
    const lib = try include.loadProgram(a, "@include 'lib.sql' AS l;\nSELECT $l.env AS e;", "t.sql", base, &diag);
    try std.testing.expect((try paramProblem(a, plain, "env", .flag)) == null);
    try std.testing.expect((try paramProblem(a, lib, "l.env", .flag)) == null);
    try std.testing.expectEqualStrings("`env`: this script binds that PARAM as `l.env`", (try paramProblem(a, lib, "env", .flag)).?);
    for ([_]ast.Program{ plain, lib }, [_][]const u8{ "key", "l.key" }) |p, n| {
        const msg = (try paramProblem(a, p, n, .flag)).?;
        try std.testing.expect(std.mem.indexOf(u8, msg, "PARAM `key` is declared in `") != null);
        try std.testing.expect(std.mem.endsWith(u8, msg, "lib.sql`, which the script does not expose; declare it `EXPORT PARAM` there and include that file from the script to bind it"));
    }
}

test "a streaming writer appends to a file others also write" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("err", .{ .read = true });
    defer f.close();
    try f.writeAll("a progress line\n");
    var buf: [64]u8 = undefined;
    var fw = f.writerStreaming(&buf);
    try fw.interface.writeAll("error: boom\n");
    try fw.interface.flush();
    var rb: [64]u8 = undefined;
    const n = try f.preadAll(&rb, 0);
    try std.testing.expectEqualStrings("a progress line\nerror: boom\n", rb[0..n]);
}

test "threadFlagValue recognizes all four -j/--threads spellings" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var args = try testArgv(a, &.{ "-j", "4" });
    var i: usize = 0;
    try std.testing.expectEqualStrings("4", threadFlagValue(args[0], args, &i).?);
    try std.testing.expectEqual(@as(usize, 1), i);
    args = try testArgv(a, &.{ "--threads", "8" });
    i = 0;
    try std.testing.expectEqualStrings("8", threadFlagValue(args[0], args, &i).?);
    try std.testing.expectEqual(@as(usize, 1), i);

    args = try testArgv(a, &.{"-j16"});
    i = 0;
    try std.testing.expectEqualStrings("16", threadFlagValue(args[0], args, &i).?);
    try std.testing.expectEqual(@as(usize, 0), i);
    args = try testArgv(a, &.{"--threads=2"});
    i = 0;
    try std.testing.expectEqualStrings("2", threadFlagValue(args[0], args, &i).?);

    args = try testArgv(a, &.{"-j"});
    i = 0;
    try std.testing.expectEqualStrings("", threadFlagValue(args[0], args, &i).?);

    args = try testArgv(a, &.{ "-p", "k=v" });
    i = 0;
    try std.testing.expect(threadFlagValue(args[0], args, &i) == null);
    try std.testing.expectEqual(@as(usize, 0), i);
}

test "sizeFlag: a size reads as bytes; a bad one is named with its flag" {
    var out: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&out);
    try std.testing.expectEqual(@as(?u64, 512 << 20), try sizeFlag("512MB", "--op-memory", &w));
    try std.testing.expectEqual(@as(?u64, 2 << 30), try sizeFlag("2GiB", "--spill-cap", &w));
    try std.testing.expectEqual(@as(usize, 0), w.end);
    try std.testing.expectEqual(@as(?u64, null), try sizeFlag("lots", "--spill-cap", &w));
    try std.testing.expectEqualStrings("error: invalid --spill-cap `lots` — a size such as 512MB, 8GB or 2GiB\n", w.buffered());
}
