//! Reads the row groups of a remote file ahead of the readers that will ask for them,
//! while those decode: over a network a row group's request takes far longer than its
//! decoding, so readers that each ask for one at a time spend a scan waiting. The
//! readers of one file, a lane each or the only one, share an `Ahead`, as they take
//! its row groups in order between them.
//!
//! It asks only once a second row group has been, one more ahead with each after that
//! up to `max_requests` and `max_bytes`, so a read that stops early (a LIMIT) costs
//! little more, and leaves out the row groups the readers' bounds and keys skip. A row
//! group it could not fetch is the reader's to ask for, and to fail on, and it then
//! asks for no other.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const driver = @import("../../exec/driver.zig");
const Reader = @import("read.zig").Reader;

/// The most row groups asked for or waiting ahead of the readers: an object store
/// takes about as long to begin any answer, however short, so a scan of a few columns
/// is as fast as the requests it has under way.
const max_requests = 64;

/// The most requests under way ahead of every reader of the process, each a thread and
/// a connection of its own: a file past them is read at its readers' pace.
const max_threads = 256;

var threads_running: std.atomic.Value(usize) = .init(0);

/// The most bytes of them, past the first, whatever its size.
const max_bytes: u64 = 64 << 20;

const Slot = struct {
    state: enum { idle, asked, here, gone } = .idle,
    mem: std.heap.ArenaAllocator = .init(platform.gpa),
    held: []const Reader.Held = &.{},
    bytes: u64 = 0,
};

pub const Ahead = struct {
    mutex: std.Thread.Mutex = .{},
    changed: std.Thread.Condition = .{},
    /// Holds the slots and the source each thread shares; touched under `mutex`.
    mem: std.heap.ArenaAllocator = .init(platform.gpa),
    slots: []Slot = &.{},
    like: Reader = undefined,
    taken: usize = 0,
    cursor: usize = 0,
    waiting: usize = 0,
    bytes: u64 = 0,
    stop: bool = false,
    threads: [max_requests]std.Thread = undefined,
    started: usize = 0,

    /// Row group `gi`'s chunks on `arena`, waited for when they were asked for; null
    /// when they were not, or failed. `r` is any of the file's readers, all alike.
    pub fn take(self: *Ahead, r: *const Reader, gi: usize, arena: std.mem.Allocator) !?[]const Reader.Held {
        const slot = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();
            if (self.slots.len == 0) {
                const a = self.mem.allocator();
                const src = try r.src.share(a) orelse return null;
                errdefer src.close();
                self.slots = try a.alloc(Slot, r.md.row_groups.len);
                @memset(self.slots, .{});
                self.like = r.*;
                self.like.src = src;
            }
            self.taken += 1;
            self.cursor = @max(self.cursor, gi + 1);
            self.start();
            self.changed.broadcast();
            const s = &self.slots[gi];
            while (s.state == .asked) self.changed.wait(&self.mutex);
            if (s.state != .here) {
                s.state = .gone;
                return null;
            }
            break :blk s;
        };
        defer self.drop(slot);
        const out = try arena.alloc(Reader.Held, slot.held.len);
        for (out, slot.held) |*o, h| o.* = .{ .start = h.start, .bytes = try arena.dupe(u8, h.bytes) };
        return out;
    }

    fn drop(self: *Ahead, slot: *Slot) void {
        slot.mem.deinit();
        self.mutex.lock();
        defer self.mutex.unlock();
        slot.state = .gone;
        self.waiting -= 1;
        self.bytes -= slot.bytes;
        self.changed.broadcast();
    }

    fn window(self: *const Ahead) usize {
        return @min(self.taken -| 1, max_requests);
    }

    /// Starts the threads the window and the process have room for; one that cannot
    /// start is done without.
    fn start(self: *Ahead) void {
        while (self.started < self.window() and !self.stop) : (self.started += 1) {
            if (threads_running.fetchAdd(1, .monotonic) >= max_threads) return leave();
            self.threads[self.started] = platform.spawn(.{}, run, .{self}) catch return leave();
        }
    }

    fn leave() void {
        _ = threads_running.fetchSub(1, .monotonic);
    }

    fn run(self: *Ahead) void {
        defer leave();
        var own = std.heap.ArenaAllocator.init(platform.gpa);
        defer own.deinit();
        self.mutex.lock();
        defer self.mutex.unlock();
        var r = self.like;
        r.src = (self.like.src.share(own.allocator()) catch return) orelse return;
        defer r.src.close();
        while (!self.stop and !driver.aborting()) {
            while (self.cursor < self.slots.len and !(self.slots[self.cursor].state == .idle and r.wants(self.cursor))) self.cursor += 1;
            if (self.cursor == self.slots.len) return;
            const gi = self.cursor;
            const n = r.groupBytes(gi);
            if (self.waiting >= self.window() or (self.waiting > 0 and self.bytes +| n > max_bytes)) {
                self.changed.wait(&self.mutex);
                continue;
            }
            const slot = &self.slots[gi];
            slot.bytes = n;
            self.bytes += n;
            self.cursor += 1;
            self.waiting += 1;
            slot.state = .asked;
            self.mutex.unlock();
            const got = r.fetchGroup(slot.mem.allocator(), r.md.row_groups[gi], r.leaves) catch null;
            self.mutex.lock();
            if (got) |held| {
                slot.held = held;
                slot.state = .here;
            } else {
                _ = slot.mem.reset(.free_all);
                self.waiting -= 1;
                self.bytes -= n;
                slot.state = .gone;
                self.stop = true;
            }
            self.changed.broadcast();
        }
    }

    /// Ends the threads, each once its request is answered, and frees what no reader took.
    pub fn close(self: *Ahead) void {
        self.mutex.lock();
        self.stop = true;
        self.changed.broadcast();
        self.mutex.unlock();
        for (self.threads[0..self.started]) |t| t.join();
        self.started = 0;
        for (self.slots) |*s| if (s.state == .here) s.mem.deinit();
        if (self.slots.len > 0) self.like.src.close();
        self.slots = &.{};
        self.mem.deinit();
    }
};

const testing = std.testing;
const parquet = @import("footer.zig");

/// A reader over `data` as `n` row groups of one column and one row each, of `size`
/// bytes, the sixth empty.
fn readerOf(a: std.mem.Allocator, data: []const u8, n: usize, size: usize) !Reader {
    const groups = try a.alloc(parquet.RowGroup, n);
    const ends = try a.alloc(u64, n + 1);
    for (groups, 0..) |*g, i| {
        const cols = try a.alloc(parquet.ColumnChunk, 1);
        cols[0] = .{ .meta = .{ .data_page_offset = @intCast(i * size) } };
        g.* = .{ .columns = cols, .num_rows = if (i == 5) 0 else 1 };
    }
    for (ends, 0..) |*e, i| e.* = i * size;
    const leaves = try a.dupe(@import("schema.zig").Leaf, &.{.{ .schema_idx = 1, .chunk_idx = 0, .name = "x", .max_def = 0, .max_rep = 0 }});
    return .{ .arena = a, .src = .{ .memory = data }, .md = .{ .row_groups = groups }, .schema = .{ .fields = &.{} }, .leaves = leaves, .boundaries = ends };
}

test "row groups past the second are fetched ahead of the reader, no more than it has shown it takes, an empty one left out" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const data = try a.alloc(u8, 40 * 100);
    for (data, 0..) |*x, i| x.* = @truncate(i *% 7 >> 2);
    const r = try readerOf(a, data, 40, 100);
    var ahead = Ahead{};
    defer ahead.close();
    try testing.expect(try ahead.take(&r, 0, a) == null);
    try testing.expectEqual(@as(usize, 0), ahead.started);
    try testing.expect(try ahead.take(&r, 1, a) == null);
    for (2..40) |gi| {
        if (gi == 5) continue;
        for (0..2000) |_| {
            ahead.mutex.lock();
            defer ahead.mutex.unlock();
            try testing.expect(ahead.waiting <= @min(gi - 1, max_requests));
            if (ahead.slots[gi].state == .here) break;
            ahead.mutex.unlock();
            defer ahead.mutex.lock();
            std.Thread.sleep(std.time.ns_per_ms);
        }
        const got = (try ahead.take(&r, gi, a)).?;
        try testing.expectEqual(@as(usize, 1), got.len);
        try testing.expectEqual(@as(u64, gi * 100), got[0].start);
        try testing.expectEqualSlices(u8, data[gi * 100 ..][0..100], got[0].bytes);
    }
    try testing.expect(ahead.slots[5].state == .idle and ahead.waiting == 0 and ahead.bytes == 0);
    try testing.expect(try ahead.take(&r, 7, a) == null);
}

test "a row group that cannot be fetched ahead is left to its reader, and no other is asked for" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const r = try readerOf(a, "short", 30, 100);
    var ahead = Ahead{};
    defer ahead.close();
    for (0..2) |gi| try testing.expect(try ahead.take(&r, gi, a) == null);
    for (0..2000) |_| {
        ahead.mutex.lock();
        defer ahead.mutex.unlock();
        if (ahead.stop) break;
        ahead.mutex.unlock();
        defer ahead.mutex.lock();
        std.Thread.sleep(std.time.ns_per_ms);
    }
    for (2..30) |gi| try testing.expect(try ahead.take(&r, gi, a) == null);
    try testing.expect(ahead.stop and ahead.started == 1 and ahead.waiting == 0 and ahead.bytes == 0);
}

test "no thread starts past those the process may have, the row groups left to their readers, and each gives its place back" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const data = try a.alloc(u8, 40 * 100);
    @memset(data, 3);
    const r = try readerOf(a, data, 40, 100);
    const before = threads_running.load(.seq_cst);
    for ([_]usize{ max_threads, max_threads - 2, 0 }, [_]usize{ 0, 2, 9 }) |busy, want| {
        threads_running.store(busy, .seq_cst);
        var ahead = Ahead{};
        for (0..10) |gi| _ = try ahead.take(&r, gi, a);
        try testing.expectEqual(want, ahead.started);
        ahead.close();
        try testing.expectEqual(busy, threads_running.load(.seq_cst));
    }
    threads_running.store(before, .seq_cst);
}

test "readers on several threads get each row group once between them, those left unread freed" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const data = try a.alloc(u8, 200 * 64);
    for (data, 0..) |*x, i| x.* = @truncate(i *% 13 >> 3);
    const r = try readerOf(a, data, 200, 64);
    var ahead = Ahead{};
    defer ahead.close();
    const Lane = struct {
        fn go(h: *Ahead, x: *const Reader, all: []const u8, next: *std.atomic.Value(usize), bad: *std.atomic.Value(usize)) void {
            var mem = std.heap.ArenaAllocator.init(platform.gpa);
            defer mem.deinit();
            while (true) {
                const gi = next.fetchAdd(1, .seq_cst);
                if (gi >= 150) return;
                const got = (h.take(x, gi, mem.allocator()) catch null) orelse continue;
                if (got.len != 1 or !std.mem.eql(u8, got[0].bytes, all[gi * 64 ..][0..64])) _ = bad.fetchAdd(1, .seq_cst);
            }
        }
    };
    var next = std.atomic.Value(usize).init(0);
    var bad = std.atomic.Value(usize).init(0);
    var lanes: [4]std.Thread = undefined;
    for (&lanes) |*t| t.* = try std.Thread.spawn(.{}, Lane.go, .{ &ahead, &r, data, &next, &bad });
    for (lanes) |t| t.join();
    try testing.expectEqual(@as(usize, 0), bad.load(.seq_cst));
}
