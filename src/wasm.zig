//! The WebAssembly entry: a script run as `basalt run` runs it, its files read and
//! written through the host's WASI filesystem and its results written to standard
//! output as the host asked (table, JSON, CSV, TSV, Arrow). The host passes the
//! script in memory from `alloc` and reads a failure's text from `error_ptr` and
//! `error_len`; wasm/basalt.mjs is that host for JavaScript.
const std = @import("std");
const sql_parser = @import("lang/sql_parser.zig");
const run_mod = @import("runtime/run.zig");

const gpa = std.heap.wasm_allocator;
var err_buf: [2048]u8 = undefined;
var err_len: usize = 0;

export fn alloc(n: usize) ?[*]u8 {
    const s = gpa.alloc(u8, n) catch return null;
    return s.ptr;
}

export fn free(p: [*]u8, n: usize) void {
    gpa.free(p[0..n]);
}

/// Runs `src` with results as `format` says (0 table, 1 json, 2 csv, 3 tsv, 4
/// arrow): 0, or -1 with the failure's text kept for `error_ptr`.
export fn run(src: [*]const u8, len: usize, format: u32) i32 {
    err_len = 0;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    var pd: sql_parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const program = sql_parser.parseSource(arena.allocator(), src[0..len], &pd) catch |e| return fail("{d}:{d}: {s} ({s})", .{ pd.line, pd.col, pd.msg, @errorName(e) });
    var rd: run_mod.Diag = .{};
    const fmt: run_mod.StdoutFormat = switch (format) {
        1 => .json,
        2 => .csv,
        3 => .tsv,
        4 => .arrow,
        else => .table,
    };
    _ = run_mod.run(gpa, program, .{ .threads = 1, .stdout_format = fmt }, &rd) catch |e| return fail("{s} ({s})", .{ rd.msg, @errorName(e) });
    return 0;
}

fn fail(comptime fmt: []const u8, args: anytype) i32 {
    err_len = (std.fmt.bufPrint(&err_buf, fmt, args) catch err_buf[0..]).len;
    return -1;
}

export fn error_ptr() [*]const u8 {
    return &err_buf;
}

export fn error_len() usize {
    return err_len;
}
