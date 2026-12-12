//! The WebAssembly entry: a session as `basalt kernel` keeps one, its files read and
//! written through the host's WASI filesystem. The host passes a kernel request (a
//! JSON object: `run`, `check`, `complete`, `hover`, `definition`, `format`,
//! `catalog` or `reset`) in memory from `alloc` to `request`, and reads the status
//! frame it answers from `status_ptr` and `status_len`; a `run`'s results go to
//! standard output in the format asked. Each script runs against the connections,
//! functions, PARAMs and LETs earlier ones declared, and a table LET's rows are held
//! in memory between them. wasm/basalt.mjs is that host for JavaScript. Every
//! allocation, `std.heap.page_allocator`'s included, goes through
//! `platform.wasm_heap`, so running out of memory fails the request and leaves the
//! heap whole.
const std = @import("std");
const kernel = @import("cli/kernel.zig");
const platform = @import("base/platform.zig");
const stack = @import("base/stack.zig");

pub const os = struct {
    pub const heap = struct {
        pub const page_allocator = platform.wasm_heap;
    };
};

const gpa = platform.gpa;
var host: kernel.Host = undefined;
var ready = false;

export fn alloc(n: usize) ?[*]u8 {
    const s = gpa.alloc(u8, n) catch return null;
    return s.ptr;
}

export fn free(p: [*]u8, n: usize) void {
    gpa.free(p[0..n]);
}

/// How much of the module's 16 MiB stack a request may recurse through: the host's
/// own call-stack limit (V8's, about 1 MiB of native stack) ends a deeper query
/// first, with an error that unwinds past every cleanup the request had pending.
const recursion_stack = 4 << 20;

/// Answers the request `src[0..len]`: 0, or -1 when even the status could not be
/// written (out of memory). The request recurses only as deep as `recursion_stack`.
export fn request(src: [*]const u8, len: usize) i32 {
    stack.enter(recursion_stack);
    if (!ready) {
        host.init(gpa);
        ready = true;
    }
    host.request(src[0..len]) catch return -1;
    return 0;
}

export fn status_ptr() [*]const u8 {
    return host.frames.written().ptr;
}

export fn status_len() usize {
    return host.frames.written().len;
}
