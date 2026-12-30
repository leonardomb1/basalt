//! What the target can do, known when compiling: a branch on one of these that is
//! false is never analyzed, so the WebAssembly build leaves out the network, the
//! threads and the disk without the native build paying anything for the choice.
//! The native build has every capability; the wasm build runs on one thread and
//! reads and writes files through the host's WASI filesystem, without mapping them.
const builtin = @import("builtin");
const std = @import("std");
const stack = @import("stack.zig");

pub const wasm = builtin.target.cpu.arch.isWasm();

/// More than one thread: lanes, parallel sorts and joins, background writers.
pub const threads = !builtin.single_threaded;

/// Sockets: databases, HTTP, SFTP, SMB, object stores, Kerberos.
pub const net = !wasm;

/// Files mapped into memory; without it a file is read whole into a buffer.
pub const mmap = !wasm;

/// `std.Thread.spawn`, or `error.ThreadQuotaExceeded` without threads, which every
/// caller already meets by doing the work on its own thread. The thread bounds its
/// recursion to the stack it was given (`stack.enter`). `f` and `args` travel as one
/// `Packed`, so `std.Thread.spawn` is instanced once for every caller; an error `f`
/// returns is printed as `std.Thread.spawn` prints it.
pub fn spawn(config: std.Thread.SpawnConfig, comptime f: anytype, args: anytype) std.Thread.SpawnError!std.Thread {
    if (comptime !threads) return error.ThreadQuotaExceeded;
    const A = @TypeOf(args);
    if (@sizeOf(A) > Packed.len or @alignOf(A) > Packed.alignment) @compileError("spawn arguments wider than Packed: " ++ @typeName(A));
    const Thunk = struct {
        fn call(raw: *const anyopaque) void {
            const a: *const A = @ptrCast(@alignCast(raw));
            switch (@typeInfo(@typeInfo(@TypeOf(f)).@"fn".return_type.?)) {
                .error_union => @call(.auto, f, a.*) catch |err| {
                    std.debug.print("error: {s}\n", .{@errorName(err)});
                    if (@errorReturnTrace()) |trace| std.debug.dumpStackTrace(trace.*);
                },
                else => _ = @call(.auto, f, a.*),
            }
        }
    };
    var p: Packed = .{ .size = config.stack_size, .call = Thunk.call, .args = undefined };
    @as(*A, @ptrCast(@alignCast(&p.args))).* = args;
    return std.Thread.spawn(config, Packed.run, .{p});
}

/// A spawned thread's stack size, the thunk that calls its function, and the
/// function's arguments as bytes the thunk reads back as their own type.
const Packed = struct {
    const len = 64;
    const alignment = 16;

    size: usize,
    call: *const fn (*const anyopaque) void,
    args: [len]u8 align(alignment),

    fn run(p: Packed) void {
        stack.enter(p.size);
        p.call(&p.args);
    }
};

/// `std.atomic.Value(T)`; where one thread runs and the target has no atomics as
/// wide as `T` (64 bits on wasm32), a plain cell with the same calls.
pub fn Atomic(comptime T: type) type {
    if (threads or @bitSizeOf(T) <= @bitSizeOf(usize)) return std.atomic.Value(T);
    return Cell(T);
}

/// A plain cell with `std.atomic.Value`'s calls, for one thread.
pub fn Cell(comptime T: type) type {
    return struct {
        raw: T,

        const Self = @This();
        const Order = std.builtin.AtomicOrder;

        pub fn init(v: T) Self {
            return .{ .raw = v };
        }
        pub fn load(self: *const Self, comptime _: Order) T {
            return self.raw;
        }
        pub fn store(self: *Self, v: T, comptime _: Order) void {
            self.raw = v;
        }
        pub fn swap(self: *Self, v: T, comptime _: Order) T {
            defer self.raw = v;
            return self.raw;
        }
        pub fn fetchAdd(self: *Self, v: T, comptime _: Order) T {
            defer self.raw = if (@typeInfo(T) == .int) self.raw +% v else self.raw + v;
            return self.raw;
        }
        pub fn fetchSub(self: *Self, v: T, comptime _: Order) T {
            defer self.raw = if (@typeInfo(T) == .int) self.raw -% v else self.raw - v;
            return self.raw;
        }
        pub fn fetchMax(self: *Self, v: T, comptime _: Order) T {
            defer self.raw = @max(self.raw, v);
            return self.raw;
        }
        pub fn fetchMin(self: *Self, v: T, comptime _: Order) T {
            defer self.raw = @min(self.raw, v);
            return self.raw;
        }
        pub fn fetchOr(self: *Self, v: T, comptime _: Order) T {
            defer self.raw |= v;
            return self.raw;
        }
        pub fn cmpxchgStrong(self: *Self, expected: T, new: T, comptime _: Order, comptime _: Order) ?T {
            if (self.raw != expected) return self.raw;
            self.raw = new;
            return null;
        }
        pub fn cmpxchgWeak(self: *Self, expected: T, new: T, comptime s: Order, comptime f: Order) ?T {
            return self.cmpxchgStrong(expected, new, s, f);
        }
    };
}

/// `T` where the network is built in, else `noreturn`: a union field of this type
/// never holds a value in a build without it, so the compiler skips every switch
/// prong on it and the code it calls stays out of the build.
pub fn Net(comptime T: type) type {
    return if (net) T else noreturn;
}

/// `std.posix.getenv`; null where the target has no process environment to read
/// without an allocator (WASI).
pub fn getenv(name: []const u8) ?[:0]const u8 {
    if (comptime wasm) return null;
    return std.posix.getenv(name);
}

/// Whether `name` is set; never where `getenv` reads nothing.
pub fn hasEnv(comptime name: []const u8) bool {
    if (comptime wasm) return false;
    return std.process.hasEnvVarConstant(name);
}

/// The process's general-purpose allocator: `std.heap.smp_allocator`, or the wasm
/// allocator in a build without threads.
pub const gpa: std.mem.Allocator = if (wasm) wasm_heap else std.heap.smp_allocator;

/// `std.heap.page_allocator`, or the wasm allocator, which takes whole wasm pages.
pub const pages: std.mem.Allocator = if (wasm) wasm_heap else std.heap.page_allocator;

/// `std.heap.wasm_allocator` refusing what it cannot hold: in Zig 0.15 a block of
/// 2^15 64 KiB pages or more indexes past its free lists, and reads a stray word as
/// a free block, so one request for over a GiB corrupts the heap for good where it
/// should fail as out of memory.
pub const wasm_heap: std.mem.Allocator = if (wasm) .{ .ptr = undefined, .vtable = &WasmHeap.vtable } else undefined;

const WasmHeap = struct {
    const inner = std.heap.WasmAllocator.vtable;
    const max_len: usize = (1 << 30) - (1 << 17);
    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = inner.free };

    fn fits(len: usize, a: std.mem.Alignment) bool {
        return len <= max_len and a.toByteUnits() <= max_len;
    }
    fn alloc(ctx: *anyopaque, len: usize, a: std.mem.Alignment, ret: usize) ?[*]u8 {
        return if (fits(len, a)) inner.alloc(ctx, len, a, ret) else null;
    }
    fn resize(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, len: usize, ret: usize) bool {
        return fits(len, a) and inner.resize(ctx, buf, a, len, ret);
    }
    fn remap(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        return if (fits(len, a)) inner.remap(ctx, buf, a, len, ret) else null;
    }
};

/// POSIX file semantics: modes and owners copied to a replacement, files and
/// directories synced to disk. The wasm build's files are its host's memory.
pub const posix_fs = !wasm;

/// `f.sync()` where files are POSIX (`posix_fs`), else nothing to sync.
pub fn syncFile(f: std.fs.File) std.fs.File.SyncError!void {
    if (comptime !posix_fs) return;
    return f.sync();
}

/// Linux's `SYNC_FILE_RANGE_WRITE`.
const sync_file_range_write = 2;

/// Has the system start writing `len` bytes of `f` from `at` to its disk, not waiting for
/// them: a hint, which leaves a sync after it to be asked for and less for it to wait on.
/// Nothing where the system has no such call or `f` lies on no disk.
pub fn startWriting(f: std.fs.File, at: u64, len: u64) void {
    if (comptime builtin.target.os.tag != .linux or @sizeOf(usize) != 8) return;
    _ = std.os.linux.syscall4(.sync_file_range, @bitCast(@as(isize, f.handle)), at, len, sync_file_range_write);
}

/// `std.posix.fsync` of a directory, so a rename in it survives a crash.
pub fn syncDir(fd: std.posix.fd_t) std.posix.SyncError!void {
    if (comptime !posix_fs) return;
    return std.posix.fsync(fd);
}

/// The bytes this user may still write on the disk holding `path`, a folder; null where
/// Linux does not say.
pub fn freeBytes(path: []const u8) ?u64 {
    if (comptime !procfs) return null;
    const linux = std.os.linux;
    const Statfs = extern struct { type: isize, bsize: isize, blocks: u64, bfree: u64, bavail: u64, files: u64, ffree: u64, fsid: [2]i32, namelen: isize, frsize: isize, flags: isize, spare: [4]isize };
    const z = std.posix.toPosixPath(path) catch return null;
    var st: Statfs = undefined;
    if (linux.E.init(linux.syscall2(.statfs, @intFromPtr(&z), @intFromPtr(&st))) != .SUCCESS) return null;
    return st.bavail *| @as(u64, @intCast(@max(if (st.frsize > 0) st.frsize else st.bsize, 0)));
}

/// The process's own CPU time (`getrusage`).
pub const rusage = !wasm;

/// Linux's per-process I/O counters, `/proc/self/io`.
pub const procfs = builtin.target.os.tag == .linux;

/// The open files the process's table has room for from the start: a file a partition and
/// lane of a join past `--op-memory`, for as many lanes as a large machine has.
const files_at_start = 4096;

/// Makes room for `files_at_start` open files, or as many as the process may have, while it
/// has one thread. Linux doubles the table as files open, and once threads share it each
/// time waits until none can be reading the old one, holding up every thread that opens a
/// file meanwhile. What fails here leaves the table to grow as it would.
pub fn reserveFiles() void {
    if (comptime builtin.target.os.tag != .linux) return;
    const linux = std.os.linux;
    const limit = std.posix.getrlimit(.NOFILE) catch return;
    const made = linux.eventfd(0, linux.EFD.CLOEXEC);
    if (linux.E.init(made) != .SUCCESS) return;
    const fd: i32 = @intCast(made);
    defer _ = linux.close(fd);
    const high = linux.fcntl(fd, linux.F.DUPFD, @min(files_at_start, limit.cur) -| 1);
    if (linux.E.init(high) == .SUCCESS) _ = linux.close(@intCast(high));
}

/// Linux's Landlock, which a process confines its own files with (`landlock.zig`).
pub const landlock = builtin.target.os.tag == .linux;

/// The CPU time the process has used, user and system, in microseconds; null without
/// `rusage`.
pub fn cpuMicros() ?u64 {
    if (comptime !rusage) return null;
    const ru = std.posix.getrusage(std.posix.rusage.SELF);
    const us = struct {
        fn of(t: std.posix.timeval) u64 {
            return @as(u64, @intCast(@max(t.sec, 0))) * std.time.us_per_s + @as(u64, @intCast(@max(t.usec, 0)));
        }
    }.of;
    return us(ru.utime) + us(ru.stime);
}

/// The bytes the process has read through `read`, `readv` and `pread`, every
/// thread's, sockets, pipes and files alike but not memory maps (`rchar` in
/// `/proc/self/io`), less what these calls read of it; null without `procfs` or
/// when it cannot be read.
pub fn readBytes() ?u64 {
    if (comptime !procfs) return null;
    const fd = procIo() orelse return null;
    var buf: [512]u8 = undefined;
    const own = proc_io_read.load(.monotonic);
    const n = std.posix.pread(fd, &buf, 0) catch return null;
    _ = proc_io_read.fetchAdd(n, .monotonic);
    const key = "rchar: ";
    const at = std.mem.indexOf(u8, buf[0..n], key) orelse return null;
    const rest = buf[at + key.len .. n];
    const rchar = std.fmt.parseInt(u64, rest[0 .. std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len], 10) catch return null;
    return rchar -| own;
}

/// `/proc/self/io`, opened by the first `readBytes` and kept, so a process that
/// confines its files after (`landlock.zig`) still reads it; and the bytes
/// `readBytes` has read of it, which `rchar` counts too.
var proc_io = std.atomic.Value(i32).init(-1);
var proc_io_read = Atomic(u64).init(0);

fn procIo() ?i32 {
    const fd = proc_io.load(.acquire);
    if (fd >= 0) return fd;
    const f = std.fs.openFileAbsolute("/proc/self/io", .{}) catch return null;
    if (proc_io.cmpxchgStrong(-1, f.handle, .acq_rel, .acquire)) |won| {
        f.close();
        return won;
    }
    return f.handle;
}

test "spawn hands the thread its arguments and bounds it to its stack" {
    const T = struct {
        fn depth(n: usize) usize {
            if (stack.exhausted()) return n;
            var pad: [4096]u8 = undefined;
            std.mem.doNotOptimizeAway(&pad);
            return depth(n + 1);
        }
        fn run(out: *[3]usize, k: u64, s: []const u8) !void {
            if (s.len == 0) return error.Empty;
            out.* = .{ k, s.len, depth(0) };
        }
        fn bump(n: *std.atomic.Value(u32), by: u8) void {
            _ = n.fetchAdd(by, .monotonic);
        }
    };
    var got: [3]usize = .{ 0, 0, 0 };
    const t = try spawn(.{ .stack_size = 4 << 20 }, T.run, .{ &got, @as(u64, 41), @as([]const u8, "basalt") });
    t.join();
    try std.testing.expectEqual(@as(usize, 41), got[0]);
    try std.testing.expectEqual(@as(usize, 6), got[1]);
    try std.testing.expect(got[2] > 100 and got[2] < 1024);
    var n = std.atomic.Value(u32).init(0);
    var ts: [4]std.Thread = undefined;
    for (&ts, 1..) |*h, i| h.* = try spawn(.{}, T.bump, .{ &n, @as(u8, @intCast(i)) });
    for (ts) |h| h.join();
    try std.testing.expectEqual(@as(u32, 10), n.load(.monotonic));
}

test "a cell answers each call as std.atomic.Value does" {
    var a = std.atomic.Value(u64).init(5);
    var c = Cell(u64).init(5);
    try std.testing.expectEqual(a.fetchAdd(3, .monotonic), c.fetchAdd(3, .monotonic));
    try std.testing.expectEqual(a.fetchSub(1, .monotonic), c.fetchSub(1, .monotonic));
    try std.testing.expectEqual(a.fetchMax(20, .monotonic), c.fetchMax(20, .monotonic));
    try std.testing.expectEqual(a.fetchOr(1, .monotonic), c.fetchOr(1, .monotonic));
    try std.testing.expectEqual(a.swap(9, .monotonic), c.swap(9, .monotonic));
    try std.testing.expectEqual(a.cmpxchgStrong(1, 2, .monotonic, .monotonic), c.cmpxchgStrong(1, 2, .monotonic, .monotonic));
    try std.testing.expectEqual(a.cmpxchgStrong(9, 2, .monotonic, .monotonic), c.cmpxchgStrong(9, 2, .monotonic, .monotonic));
    try std.testing.expectEqual(a.load(.monotonic), c.load(.monotonic));
    var w = Cell(u64).init(std.math.maxInt(u64));
    try std.testing.expectEqual(std.math.maxInt(u64), w.fetchAdd(1, .monotonic));
    try std.testing.expectEqual(@as(u64, 0), w.load(.monotonic));
}

test "readBytes counts a file's bytes as the process reads them, not its own, and cpuMicros only grows" {
    if (comptime !procfs) return error.SkipZigTest;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const data = [_]u8{'x'} ** 65536;
    try tmp.dir.writeFile(.{ .sub_path = "f", .data = &data });
    const f = try tmp.dir.openFile("f", .{});
    defer f.close();
    const idle = readBytes().?;
    try std.testing.expectEqual(idle, readBytes().?);
    const before = readBytes().?;
    var buf: [65536]u8 = undefined;
    try std.testing.expectEqual(buf.len, try f.readAll(&buf));
    try std.testing.expect(readBytes().? - before >= buf.len);
    const t0 = cpuMicros().?;
    var x: u64 = 0;
    for (0..1_000_000) |i| x +%= i *% i;
    std.mem.doNotOptimizeAway(x);
    try std.testing.expect(cpuMicros().? >= t0);
}

test "reserveFiles leaves room for the files it says and none of them open" {
    if (comptime builtin.target.os.tag != .linux) return error.SkipZigTest;
    const open = struct {
        fn count() !usize {
            var dir = try std.fs.openDirAbsolute("/proc/self/fd", .{ .iterate = true });
            defer dir.close();
            var it = dir.iterate();
            var n: usize = 0;
            while (try it.next()) |_| n += 1;
            return n;
        }
    };
    const before = try open.count();
    reserveFiles();
    try std.testing.expectEqual(before, try open.count());
    var buf: [4096]u8 = undefined;
    const status = try std.fs.cwd().readFile("/proc/self/status", &buf);
    const key = "FDSize:";
    const rest = status[(std.mem.indexOf(u8, status, key) orelse return error.SkipZigTest) + key.len ..];
    const room = try std.fmt.parseInt(u64, std.mem.trim(u8, rest[0..std.mem.indexOfScalar(u8, rest, '\n').?], " \t"), 10);
    try std.testing.expect(room >= @min(files_at_start, (try std.posix.getrlimit(.NOFILE)).cur));
}
