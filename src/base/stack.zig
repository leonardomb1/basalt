//! How deep the running thread may still recurse. Analysis, planning and the pull
//! through a plan's operators each recurse once per level of a query, so a query
//! nested deep enough would run off the end of the stack; they check here first and
//! fail with a message instead, as PostgreSQL's `check_stack_depth` does. A thread
//! learns its bound from the stack it was given (`enter`); one that never did is
//! never stopped.
const std = @import("std");

/// Stack left unused below the bound: room for the frames between two checks (the
/// largest single frame is under 20 KiB) and for unwinding with the error.
const reserve = 512 * 1024;

threadlocal var floor: usize = 0;

/// Bounds the running thread's recursion to the `size` bytes of stack below here.
pub fn enter(size: usize) void {
    const room = if (size > 2 * reserve) size - reserve else size / 2;
    floor = @frameAddress() -| room;
}

/// Whether the running thread is past its bound.
pub inline fn exhausted() bool {
    return @frameAddress() < floor;
}

/// What a query that nests past the stack is told, for each place that checks.
pub const message = "the query nests too deep to run: a chain of CTEs or subqueries this long runs out of stack — write part of the chain to a table or file first and read that";

test "a thread bounded to its own stack is exhausted only past the bound" {
    const T = struct {
        fn depth(n: usize) usize {
            if (exhausted()) return n;
            var pad: [4096]u8 = undefined;
            std.mem.doNotOptimizeAway(&pad);
            return depth(n + 1);
        }
        fn run(out: *usize) void {
            enter(4 << 20);
            out.* = depth(0);
        }
    };
    var got: usize = 0;
    const t = try std.Thread.spawn(.{ .stack_size = 4 << 20 }, T.run, .{&got});
    t.join();
    try std.testing.expect(got > 100);
    try std.testing.expect(got < 1024);
}
