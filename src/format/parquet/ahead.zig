//! Reads the row groups of a remote file ahead of the readers that will ask for them,
//! while those decode: over a network a row group's request takes far longer than its
//! decoding, so readers that each ask for one at a time spend a scan waiting. The
//! readers of one file, a lane each or the only one, share an `Ahead`, as they take
//! its row groups in order between them.
//!
//! The files of a folder or a table share one too (`ofFiles`), each read by one lane:
//! the next files are opened before a lane comes to them, and of the requests there is
//! room for, each file being read has an equal share, the files to come what is left.
//!
//! It asks only once a second row group has been, one more ahead with each after that
//! up to `max_requests` and `max_bytes`, so a read that stops early (a LIMIT) costs
//! little more, and leaves out the row groups the readers' bounds and keys skip. A row
//! group it could not fetch, or a file it could not open, is the reader's to ask for,
//! and to fail on, and it then asks for no other.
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
const trace = @import("../../base/iotrace.zig");
const bytes_mod = @import("../bytes.zig");
const driver = @import("../../exec/driver.zig");
const Leaf = @import("read.zig").Leaf;
const Reader = @import("read.zig").Reader;

/// The most row groups asked for or waiting ahead of the readers, and files opened
/// ahead of them: an object store takes about as long to begin any answer, however
/// short, so a scan of a few columns is as fast as the requests it has under way.
const max_requests = 64;

/// The most requests under way ahead of every reader of the process, each a thread and
/// a connection of its own: a file past them is read at its readers' pace.
const max_threads = 256;

var threads_running: std.atomic.Value(usize) = .init(0);

/// The most bytes of them, past the first, whatever its size.
const max_bytes: u64 = 64 << 20;

/// A gap between two chunks read through rather than asked around. Smaller than what a
/// reader on its own reads through (`Reader.hole_limit`): with many requests under way
/// one more costs little, and the bytes nobody reads hold up those of the others.
const hole_limit: u64 = 256 << 10;

/// The bytes the filters' columns have to leave in a read for them to be asked for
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

/// One file. `like` is what its readers are made after, `slots` its row groups, asked
/// for up to `cursor`, `waiting` of them asked for or here, and `bytes` what came of it
/// with its footer.
const File = struct {
    state: enum { idle, opening, open, taken, done, ruled_out, failed } = .idle,
    mem: std.heap.ArenaAllocator = .init(platform.gpa),
    like: Reader = undefined,
    slots: []Slot = &.{},
    /// The columns its filters compare, where they may be asked for first.
    first: []const Leaf = &.{},
    cursor: usize = 0,
    waiting: usize = 0,
    fetching: usize = 0,
    bytes: u64 = 0,

    /// Whether a row group is left to ask for, `cursor` moved on to it.
    fn more(f: *File) bool {
        while (f.cursor < f.slots.len and !(f.slots[f.cursor].state == .idle and f.like.wants(f.cursor))) f.cursor += 1;
        return f.cursor < f.slots.len;
    }

    fn ready(f: *File, a: std.mem.Allocator, worth: u64) !void {
        f.slots = try a.alloc(Slot, if (f.like.src.arrived()) 0 else f.like.md.row_groups.len);
        @memset(f.slots, .{});
        f.first = try f.like.filtersFirst(a, worth);
    }
};

/// What a thread does next.
const Job = union(enum) { open: usize, group: struct { file: usize, gi: usize } };

pub const Ahead = struct {
    mutex: std.Thread.Mutex = .{},
    changed: std.Thread.Condition = .{},
    /// Holds `files`; touched under `mutex`.
    mem: std.heap.ArenaAllocator = .init(platform.gpa),
    files: []File = &.{},
    /// How one of several files is opened; null for the one file its readers open.
    from: ?Opener = null,
    /// The files before this one have nothing left to ask for.
    low: usize = 0,
    /// Row groups and files the readers have taken, and whether any was a row group: a
    /// top-N's readers ask for each themselves, once they know what it has to beat.
    taken: usize = 0,
    groups: bool = false,
    waiting: usize = 0,
    bytes: u64 = 0,
    stop: bool = false,
    /// How row groups are asked for, and those tested on the filters' columns, and those
    /// of them ruled out.
    mode: Mode = .watch,
    tested: u64 = 0,
    ruled: u64 = 0,
    threads: [max_requests]std.Thread = undefined,
    started: usize = 0,
    running: usize = 0,

    /// Whether a row group is asked for whole; whole, then tested on the filters'
    /// columns; or those first, and the others where a row may pass.
    const Mode = enum { whole, watch, first };

    /// Opens the `i`th file on `arena`, its bounds and keys set, or gives null where they
    /// rule all of it out. Called from any thread, for one file from one at a time.
    pub const Opener = struct {
        ctx: *const anyopaque,
        open: *const fn (ctx: *const anyopaque, arena: std.mem.Allocator, i: usize) anyerror!?*Reader,
    };

    /// Makes this the read-ahead of `n` files, those before the `low`th read otherwise.
    pub fn ofFiles(self: *Ahead, n: usize, low: usize, from: Opener) !void {
        self.files = try self.mem.allocator().alloc(File, n);
        @memset(self.files, .{});
        self.low = low;
        self.from = from;
    }

    /// The `i`th file's reader on `arena`, waited for when it is being opened, or null
    /// where its bounds rule it out. Closing it ends the file here (`done`).
    pub fn reader(self: *Ahead, i: usize, arena: std.mem.Allocator) !?*Reader {
        const f = &self.files[i];
        const t0 = std.time.Instant.now() catch null;
        self.mutex.lock();
        defer self.mutex.unlock();
        if (f.state == .done) self.again();
        self.taken += 1;
        if (f.state == .idle) {
            f.state = .opening;
            f.state = if (try self.open(i)) .taken else .ruled_out;
        }
        self.start();
        self.changed.broadcast();
        while (f.state == .opening) self.changed.wait(&self.mutex);
        if (f.state == .open) {
            f.state = .taken;
            self.waiting -= 1;
            if (trace.current != null) trace.record(.footer, f.like.path, if (t0) |s| (std.time.Instant.now() catch s).since(s) else 0, 1);
        }
        if (f.state == .ruled_out) return null;
        if (f.state == .failed) return self.from.?.open(self.from.?.ctx, arena, i);
        if (f.like.src.arrived() and f.like.src.size() > bytes_mod.end_len) self.stop = true;
        const r = try arena.create(Reader);
        r.* = f.like;
        r.arena = arena;
        r.src = try f.like.src.share(arena) orelse return self.from.?.open(self.from.?.ctx, arena, i);
        r.ahead = self;
        r.nth = i;
        r.alone = true;
        return r;
    }

    /// Opens the `i`th file, `mutex` let go of meanwhile; false where its bounds rule it
    /// out. The caller says what state it then is in, but for one that failed.
    fn open(self: *Ahead, i: usize) !bool {
        const f = &self.files[i];
        errdefer f.state = .failed;
        self.mutex.unlock();
        defer self.mutex.lock();
        const a = f.mem.allocator();
        const r = try self.from.?.open(self.from.?.ctx, a, i) orelse return false;
        f.like = r.*;
        errdefer r.src.close();
        try f.ready(a, worth_bytes / self.files.len);
        if (r.deletes != null) for (0..r.md.row_groups.len) |gi| if (r.wants(gi)) {
            try f.like.loadDeletes();
            break;
        };
        return true;
    }

    /// The files done with made ready to be read once more, for a second pass over them.
    fn again(self: *Ahead) void {
        for (self.files) |*f| if (f.state == .done) {
            while (f.fetching > 0) self.changed.wait(&self.mutex);
            f.mem.deinit();
            f.* = .{};
        };
        self.low = 0;
    }

    /// Ends file `i`, whose reader is closed: what was asked for of it is dropped.
    pub fn done(self: *Ahead, i: usize) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        const f = &self.files[i];
        if (f.state != .taken) return;
        f.state = .done;
        for (f.slots) |*s| if (s.state == .here) {
            s.mem.deinit();
            self.release(f, s);
        };
        self.bytes -= f.bytes;
        f.bytes = 0;
        f.like.src.close();
        self.changed.broadcast();
    }

    /// Row group `gi`'s chunks on `arena`, waited for when they were asked for. `r` is
    /// any of the file's readers, all alike.
    pub fn take(self: *Ahead, r: *const Reader, gi: usize, arena: std.mem.Allocator) !Got {
        const slot = blk: {
            self.mutex.lock();
            defer self.mutex.unlock();
            if (self.files.len == 0) {
                const a = self.mem.allocator();
                const src = try r.src.share(a) orelse return .none;
                errdefer src.close();
                const files = try a.alloc(File, 1);
                files[0] = .{ .state = .taken, .like = r.* };
                files[0].like.src = src;
                try files[0].ready(a, worth_bytes);
                self.files = files;
            }
            const f = &self.files[r.nth];
            if (gi >= f.slots.len) return .none;
            self.taken += 1;
            self.groups = true;
            f.cursor = @max(f.cursor, gi + 1);
            self.start();
            self.changed.broadcast();
            const s = &f.slots[gi];
            while (s.state == .asked) self.changed.wait(&self.mutex);
            if (s.state == .ruled_out) return .ruled_out;
            if (s.state != .here) {
                s.state = .gone;
                return .none;
            }
            break :blk s;
        };
        defer {
            slot.mem.deinit();
            self.mutex.lock();
            defer self.mutex.unlock();
            self.release(&self.files[r.nth], slot);
            self.changed.broadcast();
        }
        const out = try arena.alloc(Reader.Held, slot.held.len);
        for (out, slot.held) |*o, h| o.* = .{ .start = h.start, .bytes = try arena.dupe(u8, h.bytes) };
        return .{ .held = out };
    }

    /// Gives back the room a row group took, its bytes freed.
    fn release(self: *Ahead, f: *File, slot: *Slot) void {
        slot.state = .gone;
        self.waiting -= 1;
        f.waiting -= 1;
        self.bytes -= slot.bytes;
    }

    /// The requests there may be ahead of the readers: none for the first row group, or
    /// the first file and its first.
    fn window(self: *const Ahead) usize {
        return @min(self.taken -| @as(usize, if (self.from == null) 1 else 2), max_requests);
    }

    /// Starts the threads the window and the process have room for, over again where all
    /// ended with nothing to ask for; one that cannot start is done without.
    fn start(self: *Ahead) void {
        if (self.stop) return;
        if (self.running == 0) self.join();
        while (self.started < self.window()) : (self.started += 1) {
            if (threads_running.fetchAdd(1, .monotonic) >= max_threads) return leave();
            self.threads[self.started] = platform.spawn(.{}, run, .{self}) catch return leave();
            self.running += 1;
        }
    }

    fn leave() void {
        _ = threads_running.fetchSub(1, .monotonic);
    }

    /// What to ask for next, while there is room for it: a row group of the file being
    /// read that has the fewest ahead of its reader, up to its share; or for the files to
    /// come, in order, a row group of one opened or the next one's footer.
    fn next(self: *Ahead) union(enum) { job: Job, wait, over } {
        while (self.low < self.files.len) : (self.low += 1) switch (self.files[self.low].state) {
            .idle, .opening => break,
            .open, .taken => if (self.files[self.low].more()) break,
            .done, .ruled_out, .failed => {},
        };
        if (self.low == self.files.len) return .over;
        const room = self.window();
        if (self.waiting >= room) return .wait;
        var reading: usize = 0;
        var least: ?usize = null;
        var later: ?Job = null;
        var coming = false;
        for (self.files[self.low..], self.low..) |*f, i| switch (f.state) {
            .taken => if (self.groups and f.more()) {
                reading += 1;
                if (least == null or f.waiting < self.files[least.?].waiting) least = i;
            },
            .open => if (self.groups and f.more()) {
                coming = true;
                if (later == null and f.waiting * reading < room) later = .{ .group = .{ .file = i, .gi = f.cursor } };
            },
            .opening => coming = true,
            .idle => {
                if (later == null) later = .{ .open = i };
                break;
            },
            else => {},
        };
        if (least) |i| if (self.files[i].waiting * reading < room) return .{ .job = .{ .group = .{ .file = i, .gi = self.files[i].cursor } } };
        if (later) |j| return .{ .job = j };
        return if (coming or least != null) .wait else .over;
    }

    fn run(self: *Ahead) void {
        defer leave();
        var own = std.heap.ArenaAllocator.init(platform.gpa);
        defer own.deinit();
        self.mutex.lock();
        defer self.mutex.unlock();
        defer self.running -= 1;
        while (!self.stop and !driver.aborting()) {
            _ = own.reset(.free_all);
            const job = switch (self.next()) {
                .over => return,
                .wait => null,
                .job => |j| j,
            };
            const n = if (job) |j| switch (j) {
                .open => bytes_mod.end_len,
                .group => |g| self.expected(&self.files[g.file], g.gi),
            } else 0;
            if (job == null or (self.waiting > 0 and self.bytes +| n > max_bytes)) {
                self.changed.wait(&self.mutex);
                continue;
            }
            self.waiting += 1;
            self.bytes += n;
            switch (job.?) {
                .open => |i| self.openAhead(i, n),
                .group => |g| self.fetchAhead(&self.files[g.file], g.gi, n, own.allocator()),
            }
            self.changed.broadcast();
        }
    }

    /// Opens file `i`, counted as `n` bytes until it is here.
    fn openAhead(self: *Ahead, i: usize, n: u64) void {
        const f = &self.files[i];
        f.state = .opening;
        const here = self.open(i) catch blk: {
            self.stop = true;
            break :blk false;
        };
        self.bytes -= n;
        if (!here) {
            if (f.state == .opening) f.state = .ruled_out;
            self.waiting -= 1;
            return;
        }
        f.state = .open;
        f.bytes = f.like.src.held();
        self.bytes += f.bytes;
    }

    /// Fetches row group `gi` of `f`, counted as `n` bytes until it is here.
    fn fetchAhead(self: *Ahead, f: *File, gi: usize, n: u64, own: std.mem.Allocator) void {
        const slot = &f.slots[gi];
        slot.bytes = n;
        slot.state = .asked;
        f.cursor += 1;
        f.waiting += 1;
        f.fetching += 1;
        const mode: Mode = if (f.first.len == 0) .whole else self.mode;
        var r = f.like;
        const src = f.like.src.share(own) catch null;
        self.mutex.unlock();
        const got: Got = if (src) |x| blk: {
            r.src = x;
            defer x.close();
            break :blk fetch(&r, gi, mode, f.first, slot.mem.allocator(), own) catch .none;
        } else .none;
        self.mutex.lock();
        f.fetching -= 1;
        if (mode != .whole and got != .none) self.judge(&r, f, gi, got == .ruled_out);
        slot.state = .here;
        switch (got) {
            .held => |held| {
                slot.held = held;
                slot.bytes = r.groupBytes(gi, r.leaves);
                self.bytes = self.bytes - n + slot.bytes;
                if (f.state == .done) {
                    slot.mem.deinit();
                    self.release(f, slot);
                }
            },
            .none, .ruled_out => {
                slot.mem.deinit();
                self.release(f, slot);
                if (got == .ruled_out) slot.state = .ruled_out;
                self.stop = self.stop or got == .none;
            },
        }
    }

    /// Row group `gi`'s bytes on `arena` as `mode` asks for them, `first` being the
    /// filters' columns.
    fn fetch(r: *Reader, gi: usize, mode: Mode, first: []const Leaf, arena: std.mem.Allocator, scratch: std.mem.Allocator) !Got {
        const g = r.md.row_groups[gi];
        const got = try r.fetchGroup(arena, g, if (mode == .first) first else r.leaves, hole_limit);
        if (mode == .whole) return .{ .held = got };
        r.held = got;
        defer r.held = &.{};
        if (!try r.mayPass(scratch, gi, first)) return .ruled_out;
        if (mode == .watch) return .{ .held = got };
        const rest = try r.fetchGroup(arena, g, try r.notHeld(scratch, g), hole_limit);
        return .{ .held = try std.mem.concat(arena, Reader.Held, &.{ got, rest }) };
    }

    /// The bytes row group `gi` is counted for until it is here: all of them, or the
    /// filters' columns' and the others' times the share of row groups that needed them.
    fn expected(self: *const Ahead, f: *const File, gi: usize) u64 {
        const all = f.like.groupBytes(gi, f.like.leaves);
        if (self.mode != .first or f.first.len == 0) return all;
        const some = f.like.groupBytes(gi, f.first);
        return some + (all - some) * (self.tested - self.ruled) / self.tested;
    }

    /// Counts a row group tested, and once enough were, settles how the next are asked
    /// for; whole again, they stay so.
    fn judge(self: *Ahead, r: *const Reader, f: *const File, gi: usize, ruled_out: bool) void {
        self.tested += 1;
        self.ruled += @intFromBool(ruled_out);
        if (self.tested < trial or self.mode == .whole) return;
        const spared = r.groupBytes(gi, r.leaves) - r.groupBytes(gi, f.first);
        self.mode = if (pays(self.tested, self.ruled, spared)) .first else .whole;
    }

    /// Whether ruling out `ruled` of `tested` row groups, `spared` bytes each, outweighs
    /// the round trip more that each of the others took, counted as the bytes that one is
    /// worth (`Reader.hole_limit`).
    fn pays(tested: u64, ruled: u64, spared: u64) bool {
        return ruled *| spared > (tested - ruled) *| Reader.hole_limit;
    }

    fn join(self: *Ahead) void {
        for (self.threads[0..self.started]) |t| t.join();
        self.started = 0;
    }

    /// Ends the threads, each once its request is answered, and frees what no reader took.
    pub fn close(self: *Ahead) void {
        self.mutex.lock();
        self.stop = true;
        self.changed.broadcast();
        self.mutex.unlock();
        self.join();
        for (self.files) |*f| {
            for (f.slots) |*s| if (s.state == .here) s.mem.deinit();
            if (f.state == .open or f.state == .taken) f.like.src.close();
            f.mem.deinit();
        }
        self.files = &.{};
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
            if (ahead.files[0].slots[gi].state == .here) break;
            ahead.mutex.unlock();
            defer ahead.mutex.lock();
            std.Thread.sleep(std.time.ns_per_ms);
        }
        const got = (try ahead.take(&r, gi, a)).held;
        try testing.expectEqual(@as(usize, 1), got.len);
        try testing.expectEqual(@as(u64, gi * 100), got[0].start);
        try testing.expectEqualSlices(u8, data[gi * 100 ..][0..100], got[0].bytes);
    }
    try testing.expect(ahead.files[0].slots[5].state == .idle and ahead.waiting == 0 and ahead.bytes == 0);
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
                if (ahead.files[0].slots[gi].state != .idle) break;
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
    r.held = try r.fetchGroup(a, lying[3], r.leaves, hole_limit);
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

/// Files in memory of `sizes` row groups each, of a byte a row group told by its place.
/// Those a multiple of 7 are ruled out, and the `bad`th does not open.
const Many = struct {
    sizes: []const usize,
    bad: usize = std.math.maxInt(usize),
    opened: std.atomic.Value(usize) = .init(0),
    left: std.atomic.Value(usize) = .init(0),
    wrong: std.atomic.Value(usize) = .init(0),
    ahead: Ahead = .{},

    fn openAt(ctx: *const anyopaque, a: std.mem.Allocator, i: usize) anyerror!?*Reader {
        const self: *Many = @ptrCast(@alignCast(@constCast(ctx)));
        _ = self.opened.fetchAdd(1, .monotonic);
        if (i == self.bad) return error.NoSuchFile;
        if (i % 7 == 0) return null;
        const data = try a.alloc(u8, self.sizes[i] * 100);
        for (data, 0..) |*x, k| x.* = @truncate(i * 31 + k / 100);
        const r = try a.create(Reader);
        r.* = try readerOf(a, data, self.sizes[i], 100);
        r.src = .{ .memory = data };
        return r;
    }

    fn lane(self: *Many, _: usize) void {
        self.work() catch {
            _ = self.wrong.fetchAdd(1, .monotonic);
        };
    }

    fn work(self: *Many) !void {
        var mem = std.heap.ArenaAllocator.init(testing.allocator);
        defer mem.deinit();
        const a = mem.allocator();
        while (true) {
            const i = self.left.fetchAdd(1, .monotonic);
            if (i >= self.sizes.len) return;
            const r = try self.ahead.reader(i, a) orelse {
                if (i % 7 != 0) return error.Lost;
                continue;
            };
            defer r.close();
            for (0..r.md.row_groups.len) |gi| {
                if (gi == 5) continue;
                if (i % 5 == 1 and gi > 8) break;
                switch (try self.ahead.take(r, gi, a)) {
                    .none => {},
                    .ruled_out => return error.RuledOut,
                    .held => |h| if (h.len != 1 or h[0].start != gi * 100 or h[0].bytes[0] != @as(u8, @truncate(i * 31 + gi))) return error.Differs,
                }
                if (gi % 3 == 0) std.Thread.sleep(20 * std.time.ns_per_us);
            }
        }
    }
};

test "the files of a folder are opened and read ahead of the lanes that take them, over two passes, and nothing asked for is left" {
    var sizes: [60]usize = undefined;
    for (&sizes, 0..) |*n, i| n.* = if (i % 4 == 0) 40 else 1 + i % 3;
    var many = Many{ .sizes = &sizes };
    try many.ahead.ofFiles(sizes.len, 0, .{ .ctx = &many, .open = Many.openAt });
    defer many.ahead.close();
    for (0..2) |pass| {
        many.left.store(0, .monotonic);
        var lanes: [4]std.Thread = undefined;
        for (&lanes, 0..) |*l, i| l.* = try std.Thread.spawn(.{}, Many.lane, .{ &many, i });
        for (lanes) |l| l.join();
        try testing.expectEqual(@as(usize, 0), many.wrong.load(.monotonic));
        try testing.expect(many.opened.load(.monotonic) <= sizes.len * (pass + 1));
        try testing.expect(many.ahead.started > 0);
    }
    many.ahead.mutex.lock();
    defer many.ahead.mutex.unlock();
    while (many.ahead.running > 0) many.ahead.changed.wait(&many.ahead.mutex);
    try testing.expect(many.ahead.waiting == 0 and many.ahead.bytes == 0);
}

test "a file that does not open ahead is opened by its reader, which fails on it, and no other is opened ahead" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var many = Many{ .sizes = &(.{3} ** 30), .bad = 9 };
    try many.ahead.ofFiles(30, 1, .{ .ctx = &many, .open = Many.openAt });
    defer many.ahead.close();
    for (1..9) |i| if (try many.ahead.reader(i, a)) |r| {
        for (0..3) |gi| _ = try many.ahead.take(r, gi, a);
        r.close();
    };
    try testing.expectError(error.NoSuchFile, many.ahead.reader(9, a));
    try testing.expectError(error.NoSuchFile, many.ahead.reader(9, a));
}
