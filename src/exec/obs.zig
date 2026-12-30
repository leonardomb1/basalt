//! Observability core: a logger and a run summary with two renderings each.
//!
//! Convention (matches git/npm/curl for humans, mongod/12-factor for machines):
//!   - stdout = data only (a sink, or the `--json` run summary).
//!   - stderr = logs + diagnostics, plain human text. `--log-format json` opts
//!     into NDJSON (one object per line) for collectors; nothing switches format
//!     on its own (`auto` resolves to text).
//! Every line and the summary carry the `run_id` for correlation.
//!
//! `Logger` is thread-safe, since lanes log concurrently. `PRINT` output is not a
//! diagnostic: no log level gates it and only `-q` silences it, but it stays on
//! stderr so stdout remains the data channel `--format json` makes a contract.
//!
//! `Progress` is a live one-line status for a person at a TTY: spinner, what is
//! moving where, rows, rate and clock, with `[3/12]` under a fanning-out
//! `FOR EACH`. It shares the logger's mutex and every log write erases it first,
//! so the two never collide; nothing is drawn for the first `quiet_ms`, and inside
//! a loop the line stays up between rows. Its `json` mode writes a `progress`
//! event once a second instead, and `hook` hands the event to a caller.
//!
//! `RowCounter` and `LoadTally` are shared by pointer across the workers of a
//! parallel `FOR EACH`: one `fetchAdd` credits every link of a counter chain, so
//! the run total and each worker's own count both see every row. The JSON
//! summary's rate is over rows processed, not written: an aggregate folding six
//! million rows into four once reported `11 rows/s`. The sentence's rate is over
//! the rows it names first, read or loaded, so it never contradicts its words.

const std = @import("std");
const platform = @import("../base/platform.zig");
const scope = @import("../lang/scope.zig");
const builtin = @import("builtin");
const driver = @import("driver.zig");
const msgfmt = @import("../base/msgfmt.zig");
const wcwidth = @import("../base/wcwidth.zig");
const jsontext = @import("jsontext.zig");
const types = @import("../lang/types.zig");
const Batch = @import("batch.zig").Batch;

pub const Format = enum { auto, text, json };

/// Logs through `logger` when the runtime wired one, else a raw stderr line, so
/// standalone use stays debuggable; under the test runner the raw line is dropped.
pub fn logOr(logger: ?*Logger, level: Level, comptime fmt: []const u8, args: anytype) void {
    if (logger) |lg| {
        lg.log(level, fmt, args);
    } else if (!builtin.is_test) {
        std.debug.print(fmt ++ "\n", args);
    }
}

pub const Level = enum(u8) {
    err = 0,
    warn = 1,
    info = 2,
    debug = 3,

    pub fn label(self: Level) []const u8 {
        return switch (self) {
            .err => "error",
            .warn => "warn",
            .info => "info",
            .debug => "debug",
        };
    }

    pub fn parse(s: []const u8) ?Level {
        inline for (.{ .{ "error", Level.err }, .{ "warn", Level.warn }, .{ "info", Level.info }, .{ "debug", Level.debug } }) |p| {
            if (std.mem.eql(u8, s, p[0])) return p[1];
        }
        return null;
    }
};

pub const Logger = struct {
    file: std.fs.File,
    json: bool,
    min: Level,
    run_id: u64,
    quiet: bool = false,
    mutex: std.Thread.Mutex = .{},
    progress_drawn: bool = false,

    /// Caller holds `mutex`.
    fn progressEvent(self: *Logger, ev: Progress.Event) void {
        var buf: [512]u8 = undefined;
        var w = std.Io.Writer.fixed(&buf);
        w.print("{{\"ts\":{d},\"level\":\"info\",\"run_id\":{d},\"event\":\"progress\",\"target\":", .{ std.time.milliTimestamp(), self.run_id }) catch return;
        jsontext.string(&w, ev.target) catch return;
        w.print(",\"rows\":{d},\"rows_per_sec\":{d},\"elapsed_ms\":{d}", .{ ev.rows, ev.rows_per_sec, ev.elapsed_ms }) catch return;
        if (ev.loop_total > 0) w.print(",\"loop_done\":{d},\"loop_total\":{d}", .{ ev.loop_done, ev.loop_total }) catch return;
        w.writeAll("}\n") catch return;
        self.put(w.buffered()) catch {};
    }

    /// Writes a log line, every program-internal name in it shown as its file wrote it.
    fn put(self: *Logger, bytes: []const u8) !void {
        var buf: [4096]u8 = undefined;
        var fw = self.file.writerStreaming(&buf);
        try scope.writeShown(&fw.interface, bytes);
        try fw.interface.flush();
    }

    fn eraseProgress(self: *Logger) void {
        if (!self.progress_drawn) return;
        self.file.writeAll("\r\x1b[2K") catch {};
        self.progress_drawn = false;
    }

    pub fn init(run_id: u64, format: Format, min: Level) Logger {
        const file = std.fs.File.stderr();
        return .{ .file = file, .json = format == .json, .min = min, .run_id = run_id };
    }

    pub fn enabled(self: *Logger, level: Level) bool {
        return @intFromEnum(level) <= @intFromEnum(self.min);
    }

    pub fn script(self: *Logger, msg: []const u8) void {
        if (self.quiet) return;
        self.mutex.lock();
        defer self.mutex.unlock();
        var lbuf: [4096]u8 = undefined;
        var w = std.Io.Writer.fixed(&lbuf);
        if (self.json) {
            w.print("{{\"ts\":{d},\"level\":\"print\",\"run_id\":{d},\"msg\":\"", .{ std.time.milliTimestamp(), self.run_id }) catch return;
            jsontext.chars(&w, msg) catch return;
            w.writeAll("\"}\n") catch return;
        } else {
            w.print("{s}\n", .{msg}) catch return;
        }
        self.eraseProgress();
        self.put(w.buffered()) catch return;
    }

    pub fn summary(self: *Logger, s: Summary) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var lbuf: [2048]u8 = undefined;
        var w = std.Io.Writer.fixed(&lbuf);
        if (self.json) {
            w.print("{{\"ts\":{d},\"level\":\"info\",\"run_id\":{d},\"event\":\"run_complete\",", .{ std.time.milliTimestamp(), s.run_id }) catch return;
            s.renderJsonFields(&w) catch return;
        } else {
            s.renderText(&w) catch return;
        }
        self.eraseProgress();
        self.put(w.buffered()) catch return;
    }

    /// One finished `LOAD` of several, printed above the live progress line when
    /// `items` asked for it; a `load_complete` / `load_failed` event under JSON,
    /// gated as the text line is: only `-q` hides either, not the log level.
    /// False when nothing was written, so a failure is reported another way.
    pub fn item(self: *Logger, it: Item) bool {
        if (self.quiet) return false;
        self.mutex.lock();
        defer self.mutex.unlock();
        var lbuf: [1024]u8 = undefined;
        var w = std.Io.Writer.fixed(&lbuf);
        if (self.json) it.renderJson(&w, self.run_id) catch return false else it.renderText(&w) catch return false;
        self.eraseProgress();
        self.put(w.buffered()) catch return false;
        return true;
    }

    /// Lines over the 16 KiB buffer are cut, not dropped.
    /// Under the test runner a log to the process's stderr is dropped: the failures a
    /// test provokes on purpose are not output, and a test that checks logs writes to a file.
    pub inline fn log(self: *Logger, level: Level, comptime fmt: []const u8, args: anytype) void {
        if (!self.enabled(level)) return;
        self.logArgs(level, fmt, &msgfmt.list(fmt, &args));
    }

    fn logArgs(self: *Logger, level: Level, fmt: []const u8, args: msgfmt.Args) void {
        if (builtin.is_test and self.file.handle == std.posix.STDERR_FILENO) return;
        var buf: [16384]u8 = undefined;
        self.emit(level, msgfmt.bufRender(&buf, fmt, args) catch buf[0..]);
    }

    noinline fn emit(self: *Logger, level: Level, msg: []const u8) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var lbuf: [17408]u8 = undefined;
        var w = std.Io.Writer.fixed(&lbuf);
        if (self.json) {
            w.print("{{\"ts\":{d},\"level\":\"{s}\",\"run_id\":{d},\"msg\":\"", .{ std.time.milliTimestamp(), level.label(), self.run_id }) catch return;
            jsontext.chars(&w, msg) catch return;
            w.writeAll("\"}\n") catch return;
        } else {
            w.print("{s}: {s}\n", .{ level.label(), msg }) catch return;
        }
        self.eraseProgress();
        self.put(w.buffered()) catch return;
    }
};

pub const Progress = struct {
    logger: *Logger,
    rows: *RowCounter,
    thread: ?std.Thread = null,
    stop_flag: std.Thread.ResetEvent = .{},
    active: usize = 0,
    label_buf: [192]u8 = undefined,
    label_len: usize = 0,
    base_rows: u64 = 0,
    began_ms: i64 = 0,
    loop_depth: usize = 0,
    loop_total: usize = 0,
    loop_done: usize = 0,
    loop_began_ms: i64 = 0,
    frame: usize = 0,
    color: bool = true,
    mode: Mode = .line,
    hook: ?EventHook = null,
    last_event_ms: i64 = 0,
    /// The labels of the moves running now, so the line goes back to one of them
    /// when the one it names ends first.
    running: [max_running]Running = @splat(.{}),
    running_seq: u64 = 0,

    pub const Mode = enum { line, json, hook };

    const max_running = 32;
    const Running = struct { buf: [192]u8 = undefined, len: usize = 0, seq: u64 = 0, used: bool = false };

    /// What `begin` hands out and `end` takes back; `untracked` once every slot of
    /// `running` is taken.
    pub const Slot = usize;
    pub const untracked: Slot = max_running;

    pub const Event = struct {
        target: []const u8,
        rows: u64,
        rows_per_sec: u64,
        elapsed_ms: u64,
        loop_done: usize = 0,
        loop_total: usize = 0,
    };

    pub const EventHook = struct {
        ctx: *anyopaque,
        f: *const fn (ctx: *anyopaque, ev: Event) void,
    };

    const quiet_ms = 400;
    const event_ms = 1000;
    const tick_ns = 100 * std.time.ns_per_ms;
    const frames = [_][]const u8{ "⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏" };

    pub fn start(self: *Progress) void {
        self.color = !platform.hasEnv("NO_COLOR");
        self.thread = platform.spawn(.{}, ticker, .{self}) catch null;
    }

    /// Signals the ticker's wait rather than letting it finish a sleep, which once
    /// added 100 ms to every run.
    pub fn stop(self: *Progress) void {
        self.stop_flag.set();
        if (self.thread) |t| t.join();
        self.thread = null;
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        self.logger.eraseProgress();
    }

    /// Calls nest under a parallel `FOR EACH`; the line names the most recent one
    /// still running.
    pub fn begin(self: *Progress, label: []const u8) Slot {
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        if (self.active == 0) {
            self.base_rows = self.rows.load(.monotonic);
            self.began_ms = std.time.milliTimestamp();
        }
        self.active += 1;
        self.show(label);
        for (&self.running, 0..) |*r, i| if (!r.used) {
            r.len = @min(label.len, r.buf.len);
            @memcpy(r.buf[0..r.len], label[0..r.len]);
            self.running_seq += 1;
            r.seq = self.running_seq;
            r.used = true;
            return i;
        };
        return untracked;
    }

    /// When moves are still running, the line names the most recent of them; when
    /// none is, it keeps the last label, which a loop shows between its rows.
    pub fn end(self: *Progress, slot: Slot) void {
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        if (self.active > 0) self.active -= 1;
        if (slot < max_running) self.running[slot].used = false;
        var newest: ?*const Running = null;
        for (&self.running) |*r| if (r.used and (newest == null or r.seq > newest.?.seq)) {
            newest = r;
        };
        if (newest) |r| self.show(r.buf[0..r.len]);
        if (self.active == 0 and self.loop_depth == 0) self.logger.eraseProgress();
    }

    /// Caller holds the logger's mutex.
    fn show(self: *Progress, label: []const u8) void {
        self.label_len = @min(label.len, self.label_buf.len);
        @memcpy(self.label_buf[0..self.label_len], label[0..self.label_len]);
    }

    /// Only the outermost loop is counted; the result says whether this is it, and
    /// is what `loopTick` takes.
    pub fn loopBegin(self: *Progress, total: usize) bool {
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        self.loop_depth += 1;
        if (self.loop_depth != 1) return false;
        self.loop_total = total;
        self.loop_done = 0;
        self.loop_began_ms = std.time.milliTimestamp();
        return true;
    }

    pub fn loopState(self: *Progress) struct { done: usize, total: usize } {
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        return .{ .done = self.loop_done, .total = self.loop_total };
    }

    pub fn loopTick(self: *Progress, counted: bool) void {
        if (!counted) return;
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        self.loop_done += 1;
    }

    pub fn loopEnd(self: *Progress) void {
        self.logger.mutex.lock();
        defer self.logger.mutex.unlock();
        if (self.loop_depth > 0) self.loop_depth -= 1;
        if (self.loop_depth != 0) return;
        self.loop_total = 0;
        if (self.active == 0) self.logger.eraseProgress();
    }

    fn ticker(self: *Progress) void {
        while (true) {
            self.stop_flag.timedWait(tick_ns) catch {};
            if (self.stop_flag.isSet()) return;
            self.logger.mutex.lock();
            defer self.logger.mutex.unlock();
            const looping = self.loop_depth > 0;
            if (self.active == 0 and !(looping and self.label_len > 0)) continue;
            const now = std.time.milliTimestamp();
            if (now - (if (looping) self.loop_began_ms else self.began_ms) < quiet_ms) continue;
            if (self.mode != .line) {
                if (now - self.last_event_ms < event_ms) continue;
                self.last_event_ms = now;
                const rows = self.rows.load(.monotonic) -| self.base_rows;
                const elapsed: u64 = @intCast(@max(1, now - self.began_ms));
                const ev = Event{
                    .target = self.label_buf[0..self.label_len],
                    .rows = rows,
                    .rows_per_sec = rows * 1000 / elapsed,
                    .elapsed_ms = elapsed,
                    .loop_done = self.loop_done,
                    .loop_total = self.loop_total,
                };
                if (self.hook) |h| h.f(h.ctx, ev) else self.logger.progressEvent(ev);
                continue;
            }
            var buf: [512]u8 = undefined;
            var w = std.Io.Writer.fixed(&buf);
            self.frame +%= 1;
            render(&w, .{
                .spinner = frames[self.frame % frames.len],
                .label = self.label_buf[0..self.label_len],
                .rows = self.rows.load(.monotonic) -| self.base_rows,
                .elapsed_ms = @intCast(now - self.began_ms),
                .clock_ms = @intCast(now - (if (looping) self.loop_began_ms else self.began_ms)),
                .loop_done = self.loop_done,
                .loop_total = self.loop_total,
                .width = termWidth(self.logger.file),
                .color = self.color,
            }) catch continue;
            self.logger.file.writeAll("\r\x1b[2K") catch continue;
            self.logger.file.writeAll(w.buffered()) catch continue;
            self.logger.progress_drawn = true;
        }
    }

    pub const Line = struct {
        spinner: []const u8,
        label: []const u8,
        rows: u64,
        elapsed_ms: u64,
        clock_ms: ?u64 = null,
        loop_done: usize = 0,
        loop_total: usize = 0,
        width: usize = 80,
        color: bool = false,
    };

    /// Never wider than `width` columns, since a wrapped line cannot be erased with a
    /// carriage return. The label gives way first; colour codes are not measured.
    pub fn render(w: *std.Io.Writer, l: Line) !void {
        var tail_buf: [96]u8 = undefined;
        var tw = std.Io.Writer.fixed(&tail_buf);
        try tw.writeAll("  ");
        try writeThousands(&tw, l.rows);
        try tw.writeAll(" rows  ");
        try writeRate(&tw, if (l.elapsed_ms == 0) l.rows else l.rows * 1000 / l.elapsed_ms);
        const secs = (l.clock_ms orelse l.elapsed_ms) / 1000;
        try tw.print(" rows/s  {d}:{d:0>2}", .{ secs / 60, secs % 60 });
        const tail = tw.buffered();
        var ctail_buf: [160]u8 = undefined;
        var cw = std.Io.Writer.fixed(&ctail_buf);
        if (l.color) {
            try cw.writeAll("  \x1b[32m");
            try writeThousands(&cw, l.rows);
            try cw.writeAll(" rows\x1b[0m  \x1b[2m");
            try cw.writeAll(tail[tail.len - (tail.len - std.mem.indexOf(u8, tail, "rows  ").? - 6) ..]);
            try cw.writeAll("\x1b[0m");
        }

        var head_buf: [32]u8 = undefined;
        var hw = std.Io.Writer.fixed(&head_buf);
        if (l.loop_total > 0) try hw.print("[{d}/{d}] ", .{ @min(l.loop_done + 1, l.loop_total), l.loop_total });
        const head = hw.buffered();

        const fixed = 2 + head.len + tail.len;
        const room = if (l.width > fixed + 1) l.width - fixed - 1 else 0;
        if (l.color) try w.print("\x1b[36m{s}\x1b[0m \x1b[1m{s}\x1b[0m", .{ l.spinner, head }) else try w.print("{s} {s}", .{ l.spinner, head });
        try writeFitted(w, l.label, room);
        try w.writeAll(if (l.color) cw.buffered() else tail);
    }
};

fn termWidth(file: std.fs.File) usize {
    var ws: std.posix.winsize = undefined;
    const rc = std.posix.system.ioctl(file.handle, std.posix.T.IOCGWINSZ, @intFromPtr(&ws));
    if (std.posix.errno(rc) != .SUCCESS or ws.col == 0) return 80;
    return ws.col;
}

const columns = wcwidth.width;

/// Elides the middle, since a path or a qualified table says most at its ends. Both
/// ends break between characters, the right one where a character takes columns,
/// so neither a wide character nor its marks are split.
fn writeFitted(w: *std.Io.Writer, s: []const u8, room: usize) !void {
    const total = columns(s);
    if (total <= room) return w.writeAll(s);
    if (room < 4) return;
    const keep = room - 1;
    const left = keep / 2;
    const right = keep - left;
    const i = wcwidth.fit(s, left).end;
    var j: usize = s.len;
    var it = wcwidth.Iter{ .s = s };
    var before: usize = 0;
    while (it.next()) |c| {
        if (c.start >= i and c.cols > 0 and total - before <= right) {
            j = c.start;
            break;
        }
        before += c.cols;
    }
    try w.writeAll(s[0..i]);
    try w.writeAll("…");
    try w.writeAll(s[j..]);
}

fn writeThousands(w: anytype, n: u64) !void {
    var digits: [24]u8 = undefined;
    const s = std.fmt.bufPrint(&digits, "{d}", .{n}) catch unreachable;
    for (s, 0..) |c, i| {
        if (i != 0 and (s.len - i) % 3 == 0) try w.writeByte(',');
        try w.writeByte(c);
    }
}

/// `n` and its noun, singular for one: `1 row`, `1,204,112 rows`.
fn writeCount(w: anytype, n: u64, comptime noun: []const u8) !void {
    try writeThousands(w, n);
    try w.writeAll(if (n == 1) " " ++ noun else " " ++ noun ++ "s");
}

fn writeDuration(w: anytype, ms: u64) !void {
    if (ms < 1000) return w.print("{d}ms", .{ms});
    if (ms < 60_000) return w.print("{d}.{d}s", .{ ms / 1000, ms % 1000 / 100 });
    return w.print("{d}m {d}s", .{ ms / 60_000, ms % 60_000 / 1000 });
}

/// A duration as the run summary writes it (`0ms`, `8.2s`, `3m 12s`), for the other
/// lines that report one; a negative clock difference reads as zero.
pub fn durationText(buf: *[32]u8, ms: i64) []const u8 {
    var w = std.Io.Writer.fixed(buf);
    writeDuration(&w, @intCast(@max(ms, 0))) catch {};
    return w.buffered();
}

fn writeRate(w: anytype, r: u64) !void {
    if (r >= 1_000_000) return w.print("{d}.{d}M", .{ r / 1_000_000, r % 1_000_000 / 100_000 });
    if (r >= 10_000) return w.print("{d}.{d}k", .{ r / 1000, r % 1000 / 100 });
    return writeThousands(w, r);
}

pub const RowCounter = struct {
    n: platform.Atomic(u64) = .init(0),
    up: ?*RowCounter = null,

    pub fn init(v: u64) RowCounter {
        return .{ .n = .init(v) };
    }
    pub fn fetchAdd(self: *RowCounter, k: u64, comptime order: std.builtin.AtomicOrder) u64 {
        var c = self.up;
        while (c) |x| : (c = x.up) _ = x.n.fetchAdd(k, order);
        return self.n.fetchAdd(k, order);
    }
    /// Takes back the `k` rows a pass given up had read, which the run reads again.
    pub fn uncount(self: *RowCounter, k: u64) void {
        var c: ?*RowCounter = self;
        while (c) |x| : (c = x.up) _ = x.n.fetchSub(k, .monotonic);
    }
    pub fn load(self: *const RowCounter, comptime order: std.builtin.AtomicOrder) u64 {
        return self.n.load(order);
    }
};

pub const LoadTally = struct {
    ok: platform.Atomic(u64) = platform.Atomic(u64).init(0),
    failed: platform.Atomic(u64) = platform.Atomic(u64).init(0),
    rows: platform.Atomic(u64) = platform.Atomic(u64).init(0),
    seq: platform.Atomic(u64) = platform.Atomic(u64).init(0),
};

pub const Item = struct {
    target: []const u8,
    rows: u64 = 0,
    elapsed_ms: u64 = 0,
    reason: ?[]const u8 = null,

    pub fn renderText(self: Item, w: *std.Io.Writer) !void {
        if (self.reason) |why| return w.print(" x {s}  {s}\n", .{ self.target, why });
        try w.print(" + {s}", .{self.target});
        var pad = columns(self.target);
        while (pad < 32) : (pad += 1) try w.writeByte(' ');
        var nbuf: [32]u8 = undefined;
        var nw = std.Io.Writer.fixed(&nbuf);
        try writeThousands(&nw, self.rows);
        try w.print("  {s: >13} {s}", .{ nw.buffered(), if (self.rows == 1) "row   " else "rows  " });
        var dbuf: [16]u8 = undefined;
        var dw = std.Io.Writer.fixed(&dbuf);
        try writeDuration(&dw, self.elapsed_ms);
        try w.print("{s: >7}\n", .{dw.buffered()});
    }

    fn renderJson(self: Item, w: *std.Io.Writer, run_id: u64) !void {
        try w.print("{{\"ts\":{d},\"level\":\"info\",\"run_id\":{d},\"event\":\"{s}\",\"target\":\"", .{ std.time.milliTimestamp(), run_id, if (self.reason == null) "load_complete" else "load_failed" });
        try jsontext.chars(w, self.target);
        try w.print("\",\"rows_written\":{d},\"elapsed_ms\":{d}", .{ self.rows, self.elapsed_ms });
        if (self.reason) |why| {
            try w.writeAll(",\"reason\":\"");
            try jsontext.chars(w, why);
            try w.writeByte('"');
        }
        try w.writeAll("}\n");
    }
};

pub const Summary = struct {
    run_id: u64,
    source: []const u8 = "",
    sink: []const u8 = "",
    rows_read: u64 = 0,
    rows_written: u64 = 0,
    elapsed_ms: u64 = 0,
    threads: usize = 1,
    loads: u64 = 1,
    loads_failed: u64 = 0,
    target: []const u8 = "",
    rows_loaded: ?u64 = null,
    lone_load: bool = true,
    partial: bool = false,
    pushdown: Pushdown = .{},

    pub const Pushdown = struct {
        row_groups: u64 = 0,
        row_groups_skipped: u64 = 0,
        columns_read: u64 = 0,
        columns_total: u64 = 0,
        sql_filtered_reads: u64 = 0,

        fn any(self: Pushdown) bool {
            return self.row_groups > 0 or self.columns_total > 0 or self.sql_filtered_reads > 0;
        }
    };

    /// Rows read per second, falling back to rows written for a sourceless run: the
    /// JSON summary's `rows_per_sec`.
    pub fn rate(self: Summary) u64 {
        return self.per(if (self.rows_read > 0) self.rows_read else self.rows_written);
    }

    fn per(self: Summary, rows: u64) u64 {
        if (self.elapsed_ms == 0) return rows;
        return rows * 1000 / self.elapsed_ms;
    }

    /// `Loaded 20,000,000 rows into sr.bronze.orders in 8.2s (2.4M rows/s, 12 lanes)`.
    /// The run id is left out; both JSON renderings carry it. The rate is over the
    /// first count of rows the sentence names, rows read after `Read`, else rows
    /// loaded, so `Loaded 0 rows` never shows the rate of the rows the run read.
    pub fn renderText(self: Summary, w: anytype) !void {
        const total = self.loads + self.loads_failed;
        const loaded = self.rows_loaded orelse self.rows_written;
        var counted = loaded;
        if (total > 1 or self.loads_failed > 0) {
            try w.writeAll("Loaded ");
            if (self.loads_failed > 0) {
                try w.print("{d} of ", .{self.loads});
                try writeCount(w, total, "target");
            } else try writeCount(w, self.loads, "target");
            try w.writeAll(", ");
            try writeCount(w, loaded, "row");
        } else {
            if (self.lone_load and self.rows_read != loaded and self.rows_read > 0) {
                counted = self.rows_read;
                try w.writeAll("Read ");
                try writeCount(w, self.rows_read, "row");
                try w.writeAll(", loaded ");
                try writeThousands(w, loaded);
            } else {
                try w.writeAll("Loaded ");
                try writeCount(w, loaded, "row");
            }
            try w.print(" into {s}", .{if (self.target.len > 0) self.target else self.sink});
        }
        try w.writeAll(" in ");
        try writeDuration(w, self.elapsed_ms);
        try w.writeAll(" (");
        try writeRate(w, self.per(counted));
        try w.writeAll(" rows/s");
        if (self.threads > 1) try w.print(", {d} lanes", .{self.threads});
        try w.writeAll(")\n");
        if (self.loads_failed > 0) try w.print("{d} failed\n", .{self.loads_failed});
    }

    /// `status` is `partial` once any load or `FOR EACH` item failed.
    pub fn renderJson(self: Summary, w: *std.Io.Writer) !void {
        const status = if (self.partial or self.loads_failed > 0) "partial" else "ok";
        try w.print("{{\"status\":\"{s}\",\"run_id\":{d},", .{ status, self.run_id });
        try self.renderJsonFields(w);
    }

    fn renderJsonFields(self: Summary, w: *std.Io.Writer) !void {
        try jsontext.key(w, "source");
        try jsontext.string(w, self.source);
        try w.writeByte(',');
        try jsontext.key(w, "sink");
        try jsontext.string(w, self.sink);
        try w.print(
            ",\"rows_read\":{d},\"rows_written\":{d},\"elapsed_ms\":{d},\"rows_per_sec\":{d},\"loads\":{d},\"loads_failed\":{d}",
            .{ self.rows_read, self.rows_written, self.elapsed_ms, self.rate(), self.loads, self.loads_failed },
        );
        const p = self.pushdown;
        if (p.any()) try w.print(
            ",\"pushdown\":{{\"row_groups\":{d},\"row_groups_skipped\":{d},\"columns_read\":{d},\"columns_total\":{d},\"sql_filtered_reads\":{d}}}",
            .{ p.row_groups, p.row_groups_skipped, p.columns_read, p.columns_total, p.sql_filtered_reads },
        );
        try w.writeAll("}\n");
    }
};

pub const CountingSource = struct {
    inner: driver.Source,
    count: *RowCounter,

    pub fn source(self: *CountingSource) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.Source.VTable{ .schema = vtSchema, .next = vtNext, .close = vtClose };

    fn vtSchema(ptr: *anyopaque) types.Schema {
        const self: *CountingSource = @ptrCast(@alignCast(ptr));
        return self.inner.schema();
    }
    fn vtNext(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *CountingSource = @ptrCast(@alignCast(ptr));
        const b = try self.inner.next(arena);
        if (b) |bb| _ = self.count.fetchAdd(bb.len, .monotonic);
        return b;
    }
    fn vtClose(ptr: *anyopaque) void {
        const self: *CountingSource = @ptrCast(@alignCast(ptr));
        self.inner.close();
    }
};

test "progress line: counts, rate and clock, and a label that gives way to the width" {
    var buf: [512]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try Progress.render(&w, .{ .spinner = "*", .label = "erp.orders → sr.bronze.orders", .rows = 1204112, .elapsed_ms = 24_900, .width = 120 });
    try std.testing.expectEqualStrings("* erp.orders → sr.bronze.orders  1,204,112 rows  48.3k rows/s  0:24", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try Progress.render(&w, .{ .spinner = "*", .label = "erp.dbo.a_very_long_table_name → az://lakeacct/bronze/a_very_long_table_name.parquet", .rows = 950, .elapsed_ms = 61_000, .loop_done = 2, .loop_total = 12, .width = 70 });
    const line = w.buffered();
    try std.testing.expect(columns(line) <= 69);
    try std.testing.expect(std.mem.startsWith(u8, line, "* [3/12] erp.dbo."));
    try std.testing.expect(std.mem.indexOf(u8, line, "…") != null);
    try std.testing.expect(std.mem.endsWith(u8, line, ".parquet  950 rows  15 rows/s  1:01"));

    w = std.Io.Writer.fixed(&buf);
    try Progress.render(&w, .{ .spinner = "*", .label = "a → b", .rows = 12, .elapsed_ms = 2000, .loop_done = 0, .loop_total = 3, .width = 80, .color = true });
    var plain: [256]u8 = undefined;
    var n: usize = 0;
    var i: usize = 0;
    const c = w.buffered();
    while (i < c.len) : (i += 1) {
        if (c[i] == 0x1b) {
            while (c[i] != 'm') i += 1;
            continue;
        }
        plain[n] = c[i];
        n += 1;
    }
    try std.testing.expectEqualStrings("* [1/3] a → b  12 rows  6 rows/s  0:02", plain[0..n]);
}

test "Level.parse" {
    try std.testing.expectEqual(Level.err, Level.parse("error").?);
    try std.testing.expectEqual(Level.warn, Level.parse("warn").?);
    try std.testing.expect(Level.parse("nope") == null);
}

test "JSON log message: quotes, backslashes and control characters are escaped; \\b and \\f as \\u00XX" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("log", .{ .read = true });
    defer f.close();
    var lg = Logger{ .file = f, .json = true, .min = .info, .run_id = 1 };
    lg.script("a\"b\nc\\d\t\r\x01\x08\x0c");
    var buf: [256]u8 = undefined;
    const line = try readLog(f, &buf);
    try std.testing.expect(std.mem.endsWith(u8, line, ",\"msg\":\"a\\\"b\\nc\\\\d\\t\\r\\u0001\\u0008\\u000c\"}\n"));
}

test "summary renderJson: one status-ok object with every metric field" {
    var buf: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    const s = Summary{ .run_id = 7, .source = "csv", .sink = "starrocks", .rows_read = 10, .rows_written = 8, .elapsed_ms = 2000 };
    try s.renderJson(&w);
    try std.testing.expectEqualStrings(
        "{\"status\":\"ok\",\"run_id\":7,\"source\":\"csv\",\"sink\":\"starrocks\",\"rows_read\":10,\"rows_written\":8,\"elapsed_ms\":2000,\"rows_per_sec\":5,\"loads\":1,\"loads_failed\":0}\n",
        w.buffered(),
    );
}

test "summary: a failed load or item makes the status partial; zero rows loaded show a zero rate" {
    var buf: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .loads = 1, .loads_failed = 1 }).renderJson(&w);
    try std.testing.expect(std.mem.startsWith(u8, w.buffered(), "{\"status\":\"partial\","));
    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .partial = true }).renderJson(&w);
    try std.testing.expect(std.mem.startsWith(u8, w.buffered(), "{\"status\":\"partial\","));

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .rows_read = 2, .elapsed_ms = 1, .loads = 0, .loads_failed = 2, .rows_loaded = 0 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 0 of 2 targets, 0 rows in 1ms (0 rows/s)\n2 failed\n", w.buffered());
}

test "summary renderJson: a pushdown object only when a source was spared something" {
    var buf: [512]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    const s = Summary{ .run_id = 7, .source = "parquet", .sink = "stdout", .rows_read = 10, .rows_written = 1, .elapsed_ms = 1, .pushdown = .{ .row_groups = 4, .row_groups_skipped = 3, .columns_read = 1, .columns_total = 5 } };
    try s.renderJson(&w);
    try std.testing.expect(std.mem.endsWith(u8, w.buffered(), ",\"pushdown\":{\"row_groups\":4,\"row_groups_skipped\":3,\"columns_read\":1,\"columns_total\":5,\"sql_filtered_reads\":0}}\n"));
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, w.buffered(), .{});
    parsed.deinit();
}

test "progress event: one NDJSON line with the target and the counts" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("log", .{ .read = true });
    defer f.close();
    var lg = Logger{ .file = f, .json = true, .min = .info, .run_id = 9 };
    lg.progressEvent(.{ .target = "a.csv → \"b\"", .rows = 1200, .rows_per_sec = 600, .elapsed_ms = 2000, .loop_done = 1, .loop_total = 3 });
    try f.seekTo(0);
    var rb: [512]u8 = undefined;
    const n = try f.readAll(&rb);
    const line = rb[0..n];
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, line, "\n"));
    const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, line, .{});
    defer parsed.deinit();
    const o = parsed.value.object;
    try std.testing.expectEqualStrings("progress", o.get("event").?.string);
    try std.testing.expectEqualStrings("a.csv → \"b\"", o.get("target").?.string);
    try std.testing.expectEqual(@as(i64, 1200), o.get("rows").?.integer);
    try std.testing.expectEqual(@as(i64, 3), o.get("loop_total").?.integer);
}

test "summary sentence: one load, a load that reduces, and a run of several with failures" {
    var buf: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "starrocks", .target = "sr.bronze.orders", .rows_read = 20_000_000, .rows_written = 20_000_000, .elapsed_ms = 8200, .threads = 12 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 20,000,000 rows into sr.bronze.orders in 8.2s (2.4M rows/s, 12 lanes)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "csv", .target = "agg_out.csv", .rows_read = 4_000_000, .rows_written = 7, .elapsed_ms = 1900 }).renderText(&w);
    try std.testing.expectEqualStrings("Read 4,000,000 rows, loaded 7 into agg_out.csv in 1.9s (2.1M rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "parquet", .target = "/tmp/h.parquet", .rows_read = 291, .rows_written = 117, .rows_loaded = 112, .lone_load = false, .elapsed_ms = 771 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 112 rows into /tmp/h.parquet in 771ms (145 rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .rows_read = 9_482_004, .rows_written = 9_482_004, .elapsed_ms = 192_000, .threads = 12, .loads = 11, .loads_failed = 1 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 11 of 12 targets, 9,482,004 rows in 3m 12s (49.3k rows/s, 12 lanes)\n1 failed\n", w.buffered());
}

test "summary sentence: one row is singular, and the rate is over the rows the sentence names first" {
    var buf: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "csv", .target = "one.csv", .rows_read = 1, .rows_written = 1, .elapsed_ms = 4 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 1 row into one.csv in 4ms (250 rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "csv", .target = "one.csv", .rows_read = 1, .rows_written = 0, .elapsed_ms = 4 }).renderText(&w);
    try std.testing.expectEqualStrings("Read 1 row, loaded 0 into one.csv in 4ms (250 rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "mysql", .target = "dw.t", .rows_read = 980_000, .rows_written = 0, .rows_loaded = 0, .lone_load = false, .elapsed_ms = 234 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 0 rows into dw.t in 234ms (0 rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "csv", .target = "top.csv", .rows_read = 200_000, .rows_written = 4, .elapsed_ms = 50 }).renderText(&w);
    try std.testing.expectEqualStrings("Read 200,000 rows, loaded 4 into top.csv in 50ms (4.0M rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .sink = "csv", .target = "top.csv", .rows_read = 200_000, .rows_written = 4, .lone_load = false, .elapsed_ms = 50 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 4 rows into top.csv in 50ms (80 rows/s)\n", w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try (Summary{ .run_id = 7, .rows_read = 9, .rows_written = 1, .elapsed_ms = 10, .loads = 0, .loads_failed = 1 }).renderText(&w);
    try std.testing.expectEqualStrings("Loaded 0 of 1 target, 1 row in 10ms (100 rows/s)\n1 failed\n", w.buffered());

    const s = Summary{ .run_id = 7, .rows_read = 200_000, .rows_written = 4, .elapsed_ms = 50 };
    try std.testing.expectEqual(@as(u64, 4_000_000), s.rate());
}

test "durationText: the summary's duration, a negative clock difference as zero" {
    var b: [32]u8 = undefined;
    try std.testing.expectEqualStrings("0ms", durationText(&b, 0));
    try std.testing.expectEqualStrings("0ms", durationText(&b, -3));
    try std.testing.expectEqualStrings("8.2s", durationText(&b, 8_250));
    try std.testing.expectEqualStrings("3m 12s", durationText(&b, 192_000));
}

test "item lines: a finished load is aligned, a failed one says why" {
    var buf: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try (Item{ .target = "sr.bronze.sc5010", .rows = 1_204_112, .elapsed_ms = 24_100 }).renderText(&w);
    try std.testing.expectEqualStrings(" + sr.bronze.sc5010                      1,204,112 rows    24.1s\n", w.buffered());
    w = std.Io.Writer.fixed(&buf);
    try (Item{ .target = "sr.bronze.sc5010", .rows = 1, .elapsed_ms = 3 }).renderText(&w);
    try std.testing.expectEqualStrings(" + sr.bronze.sc5010                              1 row       3ms\n", w.buffered());
    w = std.Io.Writer.fixed(&buf);
    try (Item{ .target = "sr.bronze.sb1010", .reason = "connection reset by peer" }).renderText(&w);
    try std.testing.expectEqualStrings(" x sr.bronze.sb1010  connection reset by peer\n", w.buffered());
}

test "summary rate: an aggregate reports the rows it processed, not the rows it wrote" {
    const agg = Summary{ .run_id = 1, .rows_read = 6_001_215, .rows_written = 4, .elapsed_ms = 350 };
    try std.testing.expectEqual(@as(u64, 17_146_328), agg.rate());

    const move = Summary{ .run_id = 1, .rows_read = 1000, .rows_written = 1000, .elapsed_ms = 500 };
    try std.testing.expectEqual(@as(u64, 2000), move.rate());

    const sourceless = Summary{ .run_id = 1, .rows_read = 0, .rows_written = 50, .elapsed_ms = 100 };
    try std.testing.expectEqual(@as(u64, 500), sourceless.rate());

    const instant = Summary{ .run_id = 1, .rows_read = 42, .rows_written = 1, .elapsed_ms = 0 };
    try std.testing.expectEqual(@as(u64, 42), instant.rate());

    const instant_sourceless = Summary{ .run_id = 1, .rows_read = 0, .rows_written = 42, .elapsed_ms = 0 };
    try std.testing.expectEqual(@as(u64, 42), instant_sourceless.rate());
}

fn testLogAll(dir: std.fs.Dir, name: []const u8, format: Format, buf: []u8) ![]const u8 {
    const f = try dir.createFile(name, .{ .read = true });
    defer f.close();
    var lg = Logger.init(1, format, .info);
    lg.file = f;
    lg.log(.err, "e{d}", .{1});
    lg.log(.warn, "w{d}", .{2});
    lg.log(.info, "i\"{d}\n", .{3});
    lg.log(.debug, "d{d}", .{4});
    try f.seekTo(0);
    const n = try f.readAll(buf);
    return buf[0..n];
}

test "Logger.log: min=info writes err, warn and info and drops debug; only explicit json is NDJSON" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [1024]u8 = undefined;

    try std.testing.expectEqualStrings("error: e1\nwarn: w2\ninfo: i\"3\n\n", try testLogAll(tmp.dir, "auto", .auto, &buf));
    try std.testing.expectEqualStrings("error: e1\nwarn: w2\ninfo: i\"3\n\n", try testLogAll(tmp.dir, "text", .text, &buf));

    const out = try testLogAll(tmp.dir, "json", .json, &buf);
    try std.testing.expectEqual(@as(usize, 3), std.mem.count(u8, out, "\n"));
    var it = std.mem.splitScalar(u8, out[0 .. out.len - 1], '\n');
    const want = [_][2][]const u8{ .{ "error", "e1" }, .{ "warn", "w2" }, .{ "info", "i\"3\n" } };
    for (want) |wl| {
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, it.next().?, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(wl[0], parsed.value.object.get("level").?.string);
        try std.testing.expectEqualStrings(wl[1], parsed.value.object.get("msg").?.string);
    }
    try std.testing.expect(it.next() == null);
}

const test_empty_schema = types.Schema{ .fields = &.{} };
var test_no_cols: [0]@import("column.zig").Column = .{};

const FakeSource = struct {
    batches: []const usize,
    i: usize = 0,

    fn source(self: *FakeSource) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = driver.Source.VTable{ .schema = vtSchema, .next = vtNext, .close = vtClose };
    fn vtSchema(_: *anyopaque) types.Schema {
        return test_empty_schema;
    }
    fn vtNext(ptr: *anyopaque, _: std.mem.Allocator) anyerror!?Batch {
        const self: *FakeSource = @ptrCast(@alignCast(ptr));
        if (self.i >= self.batches.len) return null;
        const n = self.batches[self.i];
        self.i += 1;
        return Batch{ .schema = &test_empty_schema, .columns = &test_no_cols, .len = n };
    }
    fn vtClose(_: *anyopaque) void {}
};

test "CountingSource accumulates emitted rows across batches and forwards EOF" {
    var cnt = RowCounter.init(0);
    var fake = FakeSource{ .batches = &.{ 2, 3 } };
    var cs = CountingSource{ .inner = fake.source(), .count = &cnt };
    const src = cs.source();
    try std.testing.expectEqual(@as(usize, 0), src.schema().fields.len);
    try std.testing.expectEqual(@as(usize, 2), ((try src.next(std.testing.allocator)) orelse unreachable).len);
    try std.testing.expectEqual(@as(usize, 3), ((try src.next(std.testing.allocator)) orelse unreachable).len);
    try std.testing.expect((try src.next(std.testing.allocator)) == null);
    try std.testing.expectEqual(@as(u64, 5), cnt.load(.monotonic));
}

fn readLog(f: std.fs.File, buf: []u8) ![]const u8 {
    try f.seekTo(0);
    return buf[0..try f.readAll(buf)];
}

test "Logger.script, summary and item: a text line or one NDJSON object, nothing when quiet" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [2048]u8 = undefined;

    const tf = try tmp.dir.createFile("text", .{ .read = true });
    defer tf.close();
    var tl = Logger{ .file = tf, .json = false, .min = .info, .run_id = 3 };
    tl.script("hello \"x\"");
    tl.summary(.{ .run_id = 3, .sink = "csv", .target = "o.csv", .rows_read = 10, .rows_written = 10, .elapsed_ms = 1000 });
    try std.testing.expect(tl.item(.{ .target = "o.csv", .reason = "boom" }));
    try std.testing.expectEqualStrings("hello \"x\"\nLoaded 10 rows into o.csv in 1.0s (10 rows/s)\n x o.csv  boom\n", try readLog(tf, &buf));

    const qf = try tmp.dir.createFile("quiet", .{ .read = true });
    defer qf.close();
    var ql = Logger{ .file = qf, .json = false, .min = .info, .run_id = 3, .quiet = true };
    ql.script("dropped");
    try std.testing.expect(!ql.item(.{ .target = "o.csv" }));
    try std.testing.expectEqualStrings("", try readLog(qf, &buf));

    const jf = try tmp.dir.createFile("json", .{ .read = true });
    defer jf.close();
    var jl = Logger{ .file = jf, .json = true, .min = .info, .run_id = 4 };
    jl.script("say \"hi\"\n");
    jl.summary(.{ .run_id = 4, .source = "csv", .sink = "parquet", .rows_read = 6, .rows_written = 2, .elapsed_ms = 3 });
    try std.testing.expect(jl.item(.{ .target = "t", .rows = 2, .elapsed_ms = 3, .reason = "bad \"row\"" }));
    var wl = Logger{ .file = jf, .json = true, .min = .warn, .run_id = 4 };
    try std.testing.expect(wl.item(.{ .target = "u", .reason = "gone" }));
    var qjl = Logger{ .file = jf, .json = true, .min = .warn, .run_id = 4, .quiet = true };
    try std.testing.expect(!qjl.item(.{ .target = "v" }));

    const out = try readLog(jf, &buf);
    var it = std.mem.splitScalar(u8, std.mem.trimRight(u8, out, "\n"), '\n');
    const want = [_]struct { level: []const u8, key: []const u8, val: []const u8 }{
        .{ .level = "print", .key = "msg", .val = "say \"hi\"\n" },
        .{ .level = "info", .key = "event", .val = "run_complete" },
        .{ .level = "info", .key = "reason", .val = "bad \"row\"" },
        .{ .level = "info", .key = "target", .val = "u" },
    };
    for (want) |wl_| {
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, it.next().?, .{});
        defer parsed.deinit();
        const o = parsed.value.object;
        try std.testing.expectEqualStrings(wl_.level, o.get("level").?.string);
        try std.testing.expectEqualStrings(wl_.val, o.get(wl_.key).?.string);
        try std.testing.expectEqual(@as(i64, 4), o.get("run_id").?.integer);
    }
    try std.testing.expect(it.next() == null);
}

test "JSON logs: every line parses, invalid UTF-8 in a message, target, reason or label repaired to U+FFFD" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [4096]u8 = undefined;
    const jf = try tmp.dir.createFile("json", .{ .read = true });
    defer jf.close();
    var jl = Logger{ .file = jf, .json = true, .min = .info, .run_id = 5 };
    jl.script("caf\xe9");
    jl.log(.info, "bad byte {s}", .{"\xff"});
    try std.testing.expect(jl.item(.{ .target = "t\xc3.csv", .reason = "r\x80" }));
    jl.progressEvent(.{ .target = "p\xfe", .rows = 1, .rows_per_sec = 1, .elapsed_ms = 1 });
    jl.summary(.{ .run_id = 5, .source = "my\"src", .sink = "s\xff" });
    const out = try readLog(jf, &buf);
    try std.testing.expect(std.unicode.utf8ValidateSlice(out));
    var it = std.mem.splitScalar(u8, std.mem.trimRight(u8, out, "\n"), '\n');
    const want = [_]struct { key: []const u8, val: []const u8 }{
        .{ .key = "msg", .val = "caf\u{FFFD}" },
        .{ .key = "msg", .val = "bad byte \u{FFFD}" },
        .{ .key = "reason", .val = "r\u{FFFD}" },
        .{ .key = "target", .val = "p\u{FFFD}" },
        .{ .key = "sink", .val = "s\u{FFFD}" },
    };
    for (want) |w| {
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, it.next().?, .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(w.val, parsed.value.object.get(w.key).?.string);
        if (parsed.value.object.get("source")) |src| try std.testing.expectEqualStrings("my\"src", src.string);
    }
    try std.testing.expect(it.next() == null);
}

test "progress loops: only the outermost loop counts, and its state survives nested ones" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("log", .{ .read = true });
    defer f.close();
    var lg = Logger{ .file = f, .json = false, .min = .info, .run_id = 1 };
    var rows = RowCounter.init(0);
    var p = Progress{ .logger = &lg, .rows = &rows };
    const outer = p.loopBegin(3);
    const inner = p.loopBegin(7);
    try std.testing.expect(outer);
    try std.testing.expect(!inner);
    p.loopTick(outer);
    p.loopTick(inner);
    p.loopTick(outer);
    const st = p.loopState();
    try std.testing.expectEqual(@as(usize, 2), st.done);
    try std.testing.expectEqual(@as(usize, 3), st.total);
    p.loopEnd();
    try std.testing.expectEqual(@as(usize, 3), p.loopState().total);
    p.loopEnd();
    try std.testing.expectEqual(@as(usize, 0), p.loopState().total);
    p.loopEnd();
    try std.testing.expectEqual(@as(usize, 0), p.loop_depth);
}

test "progress label: when a move ends while others run, the line names the most recent one still running" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("log", .{ .read = true });
    defer f.close();
    var lg = Logger{ .file = f, .json = false, .min = .info, .run_id = 1 };
    var rows = RowCounter.init(0);
    var p = Progress{ .logger = &lg, .rows = &rows };
    const a = p.begin("a → x");
    const b = p.begin("b → y");
    try std.testing.expectEqualStrings("b → y", p.label_buf[0..p.label_len]);
    p.end(b);
    try std.testing.expectEqualStrings("a → x", p.label_buf[0..p.label_len]);
    const c = p.begin("c → z");
    p.end(a);
    try std.testing.expectEqualStrings("c → z", p.label_buf[0..p.label_len]);
    p.end(c);
    try std.testing.expectEqualStrings("c → z", p.label_buf[0..p.label_len]);
    try std.testing.expectEqual(@as(usize, 0), p.active);

    var slots: [Progress.untracked + 1]Progress.Slot = undefined;
    for (&slots) |*s| s.* = p.begin("many");
    try std.testing.expectEqual(Progress.untracked, slots[Progress.untracked]);
    for (slots) |s| p.end(s);
    try std.testing.expectEqual(@as(usize, 0), p.active);
    const again = p.begin("d → w");
    try std.testing.expect(again != Progress.untracked);
    p.end(again);
}

const HookSeen = struct {
    got: std.Thread.ResetEvent = .{},
    ev: Progress.Event = undefined,
    target: [64]u8 = undefined,

    fn f(ctx: *anyopaque, ev: Progress.Event) void {
        const self: *HookSeen = @ptrCast(@alignCast(ctx));
        if (self.got.isSet()) return;
        self.ev = ev;
        @memcpy(self.target[0..ev.target.len], ev.target);
        self.ev.target = self.target[0..ev.target.len];
        self.got.set();
    }
};

test "progress ticker: past the quiet time a hook gets the move's counts, and a line is drawn then erased" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const f = try tmp.dir.createFile("log", .{ .read = true });
    defer f.close();
    var lg = Logger{ .file = f, .json = false, .min = .info, .run_id = 1 };

    var rows = RowCounter.init(100);
    var seen = HookSeen{};
    var hp = Progress{ .logger = &lg, .rows = &rows, .mode = .hook, .hook = .{ .ctx = &seen, .f = HookSeen.f } };
    hp.start();
    const hs = hp.begin("a.csv → b.csv");
    _ = rows.fetchAdd(500, .monotonic);
    try seen.got.timedWait(10 * std.time.ns_per_s);
    hp.end(hs);
    hp.stop();
    try std.testing.expectEqualStrings("a.csv → b.csv", seen.ev.target);
    try std.testing.expectEqual(@as(u64, 500), seen.ev.rows);
    try std.testing.expect(seen.ev.elapsed_ms >= Progress.quiet_ms);
    try std.testing.expectEqual(@as(usize, 0), seen.ev.loop_total);

    var lp = Progress{ .logger = &lg, .rows = &rows };
    lp.start();
    try std.testing.expect(lp.loopBegin(4));
    const ls = lp.begin("x → y");
    var waited: usize = 0;
    while (waited < 200) : (waited += 1) {
        lg.mutex.lock();
        const drawn = lg.progress_drawn;
        lg.mutex.unlock();
        if (drawn) break;
        std.Thread.sleep(50 * std.time.ns_per_ms);
    }
    lp.end(ls);
    lp.loopTick(true);
    lp.loopEnd();
    lp.stop();
    var buf: [4096]u8 = undefined;
    const out = try readLog(f, &buf);
    try std.testing.expect(std.mem.startsWith(u8, out, "\r\x1b[2K"));
    try std.testing.expect(std.mem.indexOf(u8, out, " [1/4] x → y") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, " rows") != null);
    try std.testing.expect(std.mem.endsWith(u8, out, "\r\x1b[2K"));
    try std.testing.expect(!lg.progress_drawn);
}
