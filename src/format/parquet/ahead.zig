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
//!
//! Of a read whose filters compare columns with constants (`Reader.bounds`) it may ask
//! for those columns alone, and for the others only where some row of the row group may
//! pass: one with none is ruled out whole, as its statistics would have. A row group is
//! never handed on in part, and the filters still run over what is. The first are asked
//! for whole and tested once here, which tells what testing them first would have
//! spared; it is done from then on only while that outweighs the round trip each row
//! group kept takes besides (`pays`).

const std = @import("std");
const platform = @import("../../base/platform.zig");
const driver = @import("../../exec/driver.zig");
const Leaf = @import("read.zig").Leaf;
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

/// The bytes the filters' columns have to leave in a file for them to be asked for
/// first: a smaller read ends about as soon as the first of them would tell. Fewer in
/// a test.
const worth_bytes: u64 = if (@import("builtin").is_test) 1 << 10 else 64 << 20;

/// The row groups tested before the share ruled out is judged, fewer in a test.
const trial = if (@import("builtin").is_test) 2 else 8;

/// What became of a row group: not asked for, or not fetched, and so the reader's to
/// ask for; ruled out by the filters; or its bytes.
pub const Got = union(enum) { none, ruled_out, held: []const Reader.Held };

const Slot = struct {
    state: enum { idle, asked, here, ruled_out, gone } = .idle,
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
    /// The filters' columns, and what they are for; the row groups tested on them, and
    /// those of them ruled out.
    first: []const Leaf = &.{},
    mode: Mode = .whole,
    tested: u64 = 0,
    ruled: u64 = 0,
    threads: [max_requests]std.Thread = undefined,
    started: usize = 0,

    /// Whether a row group is asked for whole; whole, then tested on the filters'
    /// columns; or those first, and the others where a row may pass.
    const Mode = enum { whole, watch, first };

    /// Row group `gi`'s chunks on `arena`, waited for when they were asked for. `r` is
    /// any of the file's readers, all alike.
    pub fn take(self: *Ahead, r: *const Reader, gi: usize, arena: std.mem.Allocator) !Got {
        const slot = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();
            if (self.slots.len == 0) {
                const a = self.mem.allocator();
                const src = try r.src.share(a) orelse return .none;
                errdefer src.close();
                self.slots = try a.alloc(Slot, r.md.row_groups.len);
                @memset(self.slots, .{});
                self.like = r.*;
                self.like.src = src;
                self.first = try r.filtersFirst(a, worth_bytes);
                if (self.first.len > 0) self.mode = .watch;
            }
            self.taken += 1;
            self.cursor = @max(self.cursor, gi + 1);
            self.start();
            self.changed.broadcast();
            const s = &self.slots[gi];
            while (s.state == .asked) self.changed.wait(&self.mutex);
            if (s.state == .ruled_out) return .ruled_out;
            if (s.state != .here) {
                s.state = .gone;
                return .none;
            }
            break :blk s;
        };
        defer self.drop(slot);
        const out = try arena.alloc(Reader.Held, slot.held.len);
        for (out, slot.held) |*o, h| o.* = .{ .start = h.start, .bytes = try arena.dupe(u8, h.bytes) };
        return .{ .held = out };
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
        var scratch = std.heap.ArenaAllocator.init(platform.gpa);
        defer scratch.deinit();
        while (!self.stop and !driver.aborting()) {
            while (self.cursor < self.slots.len and !(self.slots[self.cursor].state == .idle and r.wants(self.cursor))) self.cursor += 1;
            if (self.cursor == self.slots.len) return;
            const gi = self.cursor;
            const mode = self.mode;
            const n = self.expected(&r, gi);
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
            const got: Got = fetch(&r, gi, mode, self.first, slot.mem.allocator(), scratch.allocator()) catch .none;
            _ = scratch.reset(.free_all);
            self.mutex.lock();
            if (mode != .whole and got != .none) self.judge(&r, gi, got == .ruled_out);
            switch (got) {
                .held => |held| {
                    slot.held = held;
                    slot.state = .here;
                    slot.bytes = r.groupBytes(gi, r.leaves);
                    self.bytes = self.bytes - n + slot.bytes;
                },
                .none, .ruled_out => {
                    _ = slot.mem.reset(.free_all);
                    self.waiting -= 1;
                    self.bytes -= n;
                    slot.state = if (got == .ruled_out) .ruled_out else .gone;
                    self.stop = self.stop or got == .none;
                },
            }
            self.changed.broadcast();
        }
    }

    /// Row group `gi`'s bytes on `arena` as `mode` asks for them, `first` being the
    /// filters' columns.
    fn fetch(r: *Reader, gi: usize, mode: Mode, first: []const Leaf, arena: std.mem.Allocator, scratch: std.mem.Allocator) !Got {
        const g = r.md.row_groups[gi];
        const got = try r.fetchGroup(arena, g, if (mode == .first) first else r.leaves);
        if (mode == .whole) return .{ .held = got };
        r.held = got;
        defer r.held = &.{};
        if (!try r.mayPass(scratch, gi, first)) return .ruled_out;
        if (mode == .watch) return .{ .held = got };
        const rest = try r.fetchGroup(arena, g, try r.notHeld(scratch, g));
        return .{ .held = try std.mem.concat(arena, Reader.Held, &.{ got, rest }) };
    }

    /// The bytes row group `gi` is counted for until it is here: all of them, or the
    /// filters' columns' and the others' times the share of row groups that needed them.
    fn expected(self: *const Ahead, r: *const Reader, gi: usize) u64 {
        const all = r.groupBytes(gi, r.leaves);
        if (self.mode != .first) return all;
        const some = r.groupBytes(gi, self.first);
        return some + (all - some) * (self.tested - self.ruled) / self.tested;
    }

    /// Counts a row group tested, and once enough were, settles how the next are asked
    /// for; whole again, they stay so.
    fn judge(self: *Ahead, r: *const Reader, gi: usize, ruled_out: bool) void {
        self.tested += 1;
        self.ruled += @intFromBool(ruled_out);
        if (self.tested < trial or self.mode == .whole) return;
        const spared = r.groupBytes(gi, r.leaves) - r.groupBytes(gi, self.first);
        self.mode = if (pays(self.tested, self.ruled, spared)) .first else .whole;
    }

    /// Whether ruling out `ruled` of `tested` row groups, `spared` bytes each, outweighs
    /// the round trip more that each of the others took, counted as the bytes that one is
    /// worth (`Reader.hole_limit`).
    fn pays(tested: u64, ruled: u64, spared: u64) bool {
        return ruled *| spared > (tested - ruled) *| Reader.hole_limit;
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
    try testing.expect(try ahead.take(&r, 0, a) == .none);
    try testing.expectEqual(@as(usize, 0), ahead.started);
    try testing.expect(try ahead.take(&r, 1, a) == .none);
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
        const got = (try ahead.take(&r, gi, a)).held;
        try testing.expectEqual(@as(usize, 1), got.len);
        try testing.expectEqual(@as(u64, gi * 100), got[0].start);
        try testing.expectEqualSlices(u8, data[gi * 100 ..][0..100], got[0].bytes);
    }
    try testing.expect(ahead.slots[5].state == .idle and ahead.waiting == 0 and ahead.bytes == 0);
    try testing.expect(try ahead.take(&r, 7, a) == .none);
}

test "a row group that cannot be fetched ahead is left to its reader, and no other is asked for" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const r = try readerOf(a, "short", 30, 100);
    var ahead = Ahead{};
    defer ahead.close();
    for (0..2) |gi| try testing.expect(try ahead.take(&r, gi, a) == .none);
    for (0..2000) |_| {
        ahead.mutex.lock();
        defer ahead.mutex.unlock();
        if (ahead.stop) break;
        ahead.mutex.unlock();
        defer ahead.mutex.lock();
        std.Thread.sleep(std.time.ns_per_ms);
    }
    for (2..30) |gi| try testing.expect(try ahead.take(&r, gi, a) == .none);
    try testing.expect(ahead.stop and ahead.started == 1 and ahead.waiting == 0 and ahead.bytes == 0);
}

test "row groups are tested on the filters' columns while that pays, those with no row to pass ruled out and the others whole" {
    const Writer = @import("write.zig").Writer;
    const column = @import("../../exec/column.zig");
    const types = @import("../../lang/types.zig");
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "t.parquet" });
    const schema = types.Schema{ .fields = &.{ .{ .name = "k", .ty = types.Type.init(.int).asNullable() }, .{ .name = "pad", .ty = types.Type.init(.string) } } };
    const groups = 60;
    const rows = 20;
    var w = try Writer.open(a, path, schema, .snappy, .truncate);
    w.group_rows = rows;
    var ks = column.Builder.init(a, schema.fields[0].ty);
    var pads = column.Builder.init(a, schema.fields[1].ty);
    var rnd = std.Random.DefaultPrng.init(7);
    for (0..groups * rows) |i| {
        const g = i / rows;
        try ks.append(switch (i % rows) {
            0 => .{ .int = 0 },
            1 => .{ .int = 1000 },
            2 => .null,
            3 => .{ .int = if (g % 20 == 17) 500 else 501 },
            else => .{ .int = 7 },
        });
        const pad = try a.alloc(u8, 6000);
        for (pad) |*x| x.* = rnd.random().intRangeAtMost(u8, 'a', 'z');
        try pads.append(.{ .string = pad });
    }
    var cols = [_]column.Column{ try ks.finish(), try pads.finish() };
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = groups * rows });
    try w.close();
    const f = try Reader.open(a, path);
    defer f.close();
    try testing.expectEqual(@as(usize, groups), f.md.row_groups.len);
    var r = f.*;
    r.src = .{ .memory = try tmp.dir.readFileAlloc(a, "t.parquet", 1 << 26) };

    for ([_]i64{ 500, 7 }) |v| {
        r.bounds = &.{.{ .column = "k", .op = .eq, .value = .{ .int = v } }};
        var ahead = Ahead{};
        defer ahead.close();
        var ruled: usize = 0;
        for (0..groups) |gi| {
            if (gi > 1) for (0..5000) |_| {
                ahead.mutex.lock();
                defer ahead.mutex.unlock();
                if (ahead.slots[gi].state != .idle) break;
                ahead.mutex.unlock();
                defer ahead.mutex.lock();
                std.Thread.sleep(std.time.ns_per_ms);
            };
            switch (try ahead.take(&r, gi, a)) {
                .ruled_out => {
                    try testing.expect(v == 500 and gi % 20 != 17);
                    ruled += 1;
                },
                .none => try testing.expect(gi < 2),
                .held => |h| {
                    r.held = h;
                    defer r.held = &.{};
                    try testing.expectEqual(@as(usize, 0), (try r.notHeld(a, r.md.row_groups[gi])).len);
                },
            }
        }
        try testing.expectEqual(@as(usize, if (v == 500) groups - 2 - 3 else 0), ruled);
        try testing.expectEqual(if (v == 500) Ahead.Mode.first else .whole, ahead.mode);
        try testing.expect(ahead.waiting == 0 and ahead.bytes == 0);
    }

    const lying = try a.dupe(parquet.RowGroup, f.md.row_groups);
    lying[3].num_rows = 1 << 40;
    r.md.row_groups = lying;
    r.held = try r.fetchGroup(a, lying[3], r.leaves);
    var few = std.heap.FixedBufferAllocator.init(try a.alloc(u8, 32 << 20));
    try testing.expectError(error.CorruptParquetPage, r.mayPass(few.allocator(), 3, r.leaves[0..1]));
}

test "testing first pays while the bytes ruled out outweigh a round trip for each row group kept" {
    const trip = Reader.hole_limit;
    try testing.expect(Ahead.pays(16, 16, 1));
    try testing.expect(!Ahead.pays(16, 0, 100 * trip));
    try testing.expect(Ahead.pays(16, 8, trip + 1));
    try testing.expect(!Ahead.pays(16, 8, trip));
    try testing.expect(Ahead.pays(571, 420, 3 * trip));
    try testing.expect(!Ahead.pays(571, 67, 3 * trip));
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
                const g = h.take(x, gi, mem.allocator()) catch continue;
                const got = if (g == .held) g.held else continue;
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
