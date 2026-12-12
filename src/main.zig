//! The basalt executable's entry point. Debug builds run on a leak-checking
//! DebugAllocator, release builds on `pagecache.process` (the SMP allocator for
//! small requests, recycled blocks for large ones); everything else is
//! `cli.run`, on a thread with a deep stack. The test block pulls every
//! declaration under root.zig into the test build.

const std = @import("std");
const builtin = @import("builtin");
const root = @import("root.zig");
const platform = @import("base/platform.zig");

pub fn main() !void {
    var debug_gpa = std.heap.DebugAllocator(.{}){};
    defer if (builtin.mode == .Debug) {
        _ = debug_gpa.deinit();
    };
    const gpa = if (builtin.mode == .Debug) debug_gpa.allocator() else root.pagecache.process;
    var failed: ?anyerror = null;
    const t = platform.spawn(.{ .stack_size = query_stack }, runCli, .{ gpa, &failed }) catch return root.cli.run(gpa);
    t.join();
    if (failed) |e| return e;
}

/// The stack `cli.run` gets, past the 8 MiB the main thread usually has: a query's
/// analysis, plan and operators recurse once per level of its nesting, and pages of
/// it the run never reaches are never touched.
const query_stack = 256 << 20;

fn runCli(gpa: std.mem.Allocator, failed: *?anyerror) void {
    root.cli.run(gpa) catch |e| {
        failed.* = e;
    };
}

test {
    std.testing.refAllDeclsRecursive(root);
}
