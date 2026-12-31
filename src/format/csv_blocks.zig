//! The records of a local CSV that no offset can split (a compressed one, one with a
//! newline inside quotes), cut into blocks as they come and parsed by several threads at
//! once. Read a line at a time on one thread, a gzipped file took nearly twice as long to
//! parse as to inflate, which was then waited for by every lane past the first.
//!
//! One thread at a time fills a block from the stream and ends it after its last whole
//! record, by the quoting rule the reader cuts records by, the rest carried into the next
//! block; then it parses the block (`CsvSliceReader`) while another fills the next. The
//! blocks' batches are handed on in the stream's order. Without threads the caller fills
//! and parses each block itself: the blocks, and so the batches, are the same at every
//! `-j`, and a sum of floats with them.
//!
//! A failure is raised where its rows would have come and on the caller's thread, where
//! the words explaining it belong: a worker only says where in its block parsing stopped,
//! and the caller, who alone knows the lines before that block, parses from there again.

const std = @import("std");
const platform = @import("../base/platform.zig");
const pagecache = @import("../exec/pagecache.zig");
const types = @import("../lang/types.zig");
const Batch = @import("../exec/batch.zig").Batch;
const csv = @import("csv.zig");
const CsvSliceReader = csv.CsvSliceReader;

/// What a block is filled to: enough that taking turns at the stream costs nothing and few
/// batches end short of full, little enough that the blocks held stay small.
const block_len = if (@import("builtin").is_test) 4 << 10 else 1 << 20;

/// The threads that help at most: a decoder is outrun by fewer.
const max_workers = 16;

pub const Error = error{
    /// The stream failed after the rows handed on; the caller asks it why.
    StreamBroke,
    /// A record of one line, or of several, is longer than the caller allows.
    LineTooLong,
    RecordTooLong,
    OutOfMemory,
};

/// Where the last whole record of a block being filled ends.
const Cut = struct {
    quotes: csv.QuoteScan = .{},
    end: usize = 0,

    /// Reads `data` on from where it stopped, `more` of it to come.
    fn advance(self: *Cut, data: []const u8, delim: u8, more: bool) void {
        while (true) {
            const from = self.quotes.at;
            const outside = !self.quotes.in_q;
            const q = self.quotes.next(data, delim, more) orelse break;
            if (outside) self.pass(data, from, q);
        }
        if (self.quotes.in_q) return;
        self.pass(data, self.quotes.at, data.len);
        self.quotes.at = data.len;
    }

    fn pass(self: *Cut, data: []const u8, from: usize, to: usize) void {
        if (std.mem.lastIndexOfScalar(u8, data[from..to], '\n')) |nl| self.end = from + nl + 1;
    }
};

const Block = struct {
    state: enum { free, filling, ready } = .free,
    text: std.ArrayListUnmanaged(u8) = .empty,
    /// The bytes of `text` to parse, the rest being the next block's.
    len: usize = 0,
    /// The lines of `text` that end in this block.
    lines: u64 = 0,
    last: bool = false,
    fail: ?Error = null,
    arena: std.heap.ArenaAllocator = .init(pagecache.process),
    batches: std.ArrayListUnmanaged(Batch) = .empty,
    /// Where parsing stopped at a record that does not parse.
    bad_at: ?usize = null,

    fn deinit(self: *Block) void {
        self.text.deinit(pagecache.process);
        self.arena.deinit();
    }
};

/// What a file is read and parsed by.
pub const From = struct {
    rdr: *std.Io.Reader,
    schema: *const types.Schema,
    dialect: csv.Dialect,
    slot: ?[]const i16,
    blind: bool,
    path: []const u8,
    max_record: usize,
};

pub const Blocks = struct {
    from: From,
    /// The lines of the file before the block being handed on.
    lines: u64,
    threads: usize,
    ring: []Block,
    /// The block handed on, and the next to fill, counted from the first.
    head: usize = 0,
    tail: usize = 0,
    /// The next batch of block `head`, and where parsing it goes on without threads.
    batch: usize = 0,
    pos: usize = 0,
    carry: std.ArrayListUnmanaged(u8) = .empty,
    filling: bool = false,
    ended: bool = false,
    stopping: bool = false,
    mtx: std.Thread.Mutex = .{},
    cv: std.Thread.Condition = .{},
    workers: [max_workers]std.Thread = undefined,
    spawned: usize = 0,

    /// Blocks read by up to `threads` threads; `self` must not move until `close`.
    pub fn init(self: *Blocks, arena: std.mem.Allocator, from: From, lines: u64, threads: usize) !void {
        const n = @min(threads, max_workers);
        self.* = .{ .from = from, .lines = lines, .threads = n, .ring = try arena.alloc(Block, if (n > 1) n + 2 else 1) };
        for (self.ring) |*b| b.* = .{};
    }

    /// Goes on with another file, the last one read to its end.
    pub fn reopen(self: *Blocks, from: From, lines: u64) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        self.from = from;
        self.lines = lines;
        self.ended = false;
        self.cv.broadcast();
    }

    pub fn close(self: *Blocks) void {
        self.mtx.lock();
        self.stopping = true;
        self.cv.broadcast();
        self.mtx.unlock();
        for (self.workers[0..self.spawned]) |t| t.join();
        self.spawned = 0;
        for (self.ring) |*b| b.deinit();
        self.carry.deinit(pagecache.process);
        self.ring = &.{};
    }

    /// The file's next rows, in `arena`; null at its end.
    pub fn next(self: *Blocks, arena: std.mem.Allocator) !?Batch {
        if (self.ring.len == 1) return self.nextAlone(arena);
        while (true) {
            const b = &self.ring[self.head % self.ring.len];
            {
                self.mtx.lock();
                defer self.mtx.unlock();
                if (self.ended and self.head == self.tail) return null;
                while (self.head == self.tail or b.state != .ready) {
                    if (self.spawned == 0) break;
                    self.cv.wait(&self.mtx);
                    if (self.ended and self.head == self.tail) return null;
                }
            }
            if (self.spawned == 0 and b.state != .ready) {
                self.tail += 1;
                try self.fill(b);
                self.ended = b.last;
                self.parse(b);
                b.state = .ready;
                if (!b.last) self.spawn();
            }
            if (self.batch < b.batches.items.len) {
                const got = b.batches.items[self.batch];
                self.batch += 1;
                return try got.deepCopy(arena);
            }
            if (b.bad_at) |at| {
                var r = self.reader(b, at, self.lines);
                const got = try r.next(arena);
                b.bad_at = if (got == null) null else r.pos;
                if (got) |batch| return batch;
            }
            if (b.fail) |e| return self.failed(b, e);
            self.lines += b.lines;
            self.batch = 0;
            self.mtx.lock();
            defer self.mtx.unlock();
            b.state = .free;
            self.head += 1;
            self.cv.broadcast();
        }
    }

    /// `next` without threads, each batch parsed as it is asked for: up to a record the
    /// block leaves open, where the cut would have been.
    fn nextAlone(self: *Blocks, arena: std.mem.Allocator) !?Batch {
        const b = &self.ring[0];
        while (true) {
            if (b.state == .free) {
                if (self.ended) return null;
                try self.begin(b);
                try self.load(b, block_len);
                self.pos = 0;
                b.state = .ready;
            }
            const text = b.text.items;
            const goes_on = !b.last or b.fail != null;
            b.len = if (goes_on) (if (std.mem.lastIndexOfScalar(u8, text, '\n')) |nl| nl + 1 else 0) else text.len;
            var r = self.reader(b, self.pos, self.lines);
            r.partial = goes_on;
            const got = try r.next(arena);
            self.pos = r.pos;
            if (got) |batch| return batch;
            if (b.last) {
                b.lines = lineBreaks(text);
                if (b.fail) |e| return self.failed(b, e);
                self.ended = true;
            } else if (self.pos == 0) {
                if (self.tooLong(b)) |e| return e;
                try self.load(b, longer(text.len));
                continue;
            } else {
                try self.carry.appendSlice(pagecache.process, text[self.pos..]);
                b.lines = lineBreaks(text[0..self.pos]);
            }
            self.lines += b.lines;
            b.state = .free;
        }
    }

    fn failed(self: *Blocks, b: *const Block, e: Error) Error {
        self.lines += b.lines;
        return e;
    }

    /// The parser of `b` from `pos` on, `lines` of the file being before the block.
    fn reader(self: *const Blocks, b: *const Block, pos: usize, lines: u64) CsvSliceReader {
        const f = self.from;
        return .{ .data = b.text.items[0..b.len], .pos = pos, .schema = f.schema, .dialect = f.dialect, .slot = f.slot, .blind = f.blind, .path = f.path, .line_base = lines };
    }

    /// Workers for the rest of the file, as many as start: the first block was parsed by
    /// the caller, so a small file starts none.
    fn spawn(self: *Blocks) void {
        while (self.spawned < self.threads) : (self.spawned += 1)
            self.workers[self.spawned] = platform.spawn(.{}, work, .{self}) catch return;
    }

    fn work(self: *Blocks) void {
        self.mtx.lock();
        defer self.mtx.unlock();
        while (true) {
            while (!self.stopping and (self.filling or self.ended or self.tail - self.head == self.ring.len)) self.cv.wait(&self.mtx);
            if (self.stopping) return;
            const b = &self.ring[self.tail % self.ring.len];
            b.state = .filling;
            self.tail += 1;
            self.filling = true;
            self.mtx.unlock();
            self.fill(b) catch |e| {
                b.fail = e;
                b.last = true;
                b.len = 0;
            };
            self.mtx.lock();
            self.filling = false;
            self.ended = b.last;
            self.cv.broadcast();
            self.mtx.unlock();
            self.parse(b);
            self.mtx.lock();
            b.state = .ready;
            self.cv.broadcast();
        }
    }

    /// Fills `b` from the stream, whole records only but at the end of the file, a record
    /// longer than a block making it as long.
    fn fill(self: *Blocks, b: *Block) error{OutOfMemory}!void {
        try self.begin(b);
        var cut = Cut{};
        var want: usize = block_len;
        while (true) {
            try self.load(b, want);
            cut.advance(b.text.items, self.from.dialect.delim, !b.last);
            if (cut.end > 0 or b.last) break;
            if (self.tooLong(b)) |e| {
                b.fail = e;
                b.last = true;
                b.len = 0;
                b.lines = 0;
                return;
            }
            want = longer(b.text.items.len);
        }
        b.len = if (b.last and b.fail == null) b.text.items.len else cut.end;
        if (!b.last) try self.carry.appendSlice(pagecache.process, b.text.items[b.len..]);
        b.lines = lineBreaks(b.text.items[0..if (b.last) b.text.items.len else b.len]);
    }

    /// Starts `b` with what the block before it left.
    fn begin(self: *Blocks, b: *Block) error{OutOfMemory}!void {
        b.text.clearRetainingCapacity();
        b.last = false;
        b.fail = null;
        try b.text.appendSlice(pagecache.process, self.carry.items);
        self.carry.clearRetainingCapacity();
    }

    /// Reads on until `b` holds `want` bytes, or the stream ends (`last`) or breaks;
    /// nothing where what the block before left is as much, which may be more than a block
    /// after a long record.
    fn load(self: *Blocks, b: *Block, want: usize) error{OutOfMemory}!void {
        if (b.text.items.len >= want) return;
        try b.text.ensureTotalCapacity(pagecache.process, want);
        var w: std.Io.Writer = .fixed(b.text.allocatedSlice()[b.text.items.len..want]);
        while (!b.last and w.end < w.buffer.len) _ = self.from.rdr.stream(&w, .limited(w.buffer.len - w.end)) catch |e| {
            if (e != error.EndOfStream) b.fail = error.StreamBroke;
            b.last = true;
        };
        b.text.items.len += w.end;
    }

    /// Why the record `b` starts with is not read on for its end, or null.
    fn tooLong(self: *const Blocks, b: *const Block) ?Error {
        if (b.text.items.len < self.from.max_record) return null;
        return if (std.mem.indexOfScalar(u8, b.text.items, '\n') == null) error.LineTooLong else error.RecordTooLong;
    }

    fn longer(len: usize) usize {
        return len + @max(block_len, len / 2);
    }

    fn lineBreaks(text: []const u8) u64 {
        return std.mem.count(u8, text, "\n");
    }

    fn parse(self: *Blocks, b: *Block) void {
        _ = b.arena.reset(.retain_capacity);
        b.batches = .empty;
        b.bad_at = null;
        const a = b.arena.allocator();
        var r = self.reader(b, 0, 0);
        while (true) {
            const at = r.pos;
            const got = r.next(a) catch {
                b.bad_at = at;
                return;
            };
            b.batches.append(a, got orelse return) catch {
                b.bad_at = at;
                return;
            };
        }
    }
};

const testing = std.testing;
const CsvReader = csv.CsvReader;
const eval = @import("../exec/eval.zig");

/// A CSV of about `rows` rows with what makes one hard to cut in it, records of several
/// blocks after one another among them, and past the sampled rows, now and then, one record
/// that does not parse.
fn awkward(a: std.mem.Allocator, rand: std.Random, rows: usize, header: bool) ![]const u8 {
    var w: std.Io.Writer.Allocating = .init(a);
    const eol = if (rand.boolean()) "\r\n" else "\n";
    if (rand.boolean()) try w.writer.writeAll("\xef\xbb\xbf");
    if (header) try w.writer.print("text,id,n{s}", .{eol});
    const texts = [_][]const u8{ "plain", "", "\"\"", "\"a,b\"", "\"line\nbreak\"", "\"say \"\"hi\"\"\"", "12\" pipe", "\"\"\"\"", "\"tail\" on", "é", "\"\n\n\"", "\"x\"\"\"" };
    const bad: ?usize = if (rand.uintLessThan(u8, 3) == 0) csv.SAMPLE_ROWS + rand.uintLessThan(usize, rows) else null;
    var long = false;
    for (0..csv.SAMPLE_ROWS + rows) |i| {
        if (rand.uintLessThan(u8, 40) == 0) try w.writer.writeAll(eol);
        if (bad == i) {
            try w.writer.writeAll(switch (rand.uintLessThan(u8, 5)) {
                0 => "1,2",
                1 => "plain,x,1",
                2 => "\xff,1,2",
                3 => "\"never closed,1,2",
                else => "1,2,3,4",
            });
        } else {
            long = rand.uintLessThan(u16, if (long) 2 else 400) == 0;
            if (long)
                try w.writer.print("\"{s}\"", .{("long \n" ** 5000)[0 .. 6 * rand.uintAtMost(usize, 5000)]})
            else
                try w.writer.writeAll(texts[rand.uintLessThan(usize, texts.len)]);
            try w.writer.print(",{d},{d}", .{ i, rand.int(i16) });
        }
        if (i + 1 < csv.SAMPLE_ROWS + rows or rand.boolean()) try w.writer.writeAll(eol);
    }
    return w.written();
}

const Said = struct { rows: []const u8, err: ?anyerror = null, why: []const u8 = "" };

/// What reading `files` gives, a line at a time as before or in blocks by `threads`, its
/// batches all held to the end as a sort holds them.
fn said(a: std.mem.Allocator, files: []const []const u8, header: bool, threads: ?usize) !Said {
    const r = try CsvReader.openList(a, files, .{ .header = header });
    defer r.close();
    if (threads) |n| r.threads = n else r.blocks = .no;
    var got = Said{ .rows = "" };
    var held = std.array_list.Managed(Batch).init(a);
    while (true) {
        const b = r.next(a) catch |e| {
            got.err = e;
            got.why = try a.dupe(u8, eval.takeFailure(e) orelse "");
            break;
        };
        try held.append(b orelse break);
    }
    if (threads != null) try testing.expect(r.blocks == .yes);
    var out: std.Io.Writer.Allocating = .init(a);
    for (held.items) |b| try csv.renderRows(&out.writer, b, ',');
    got.rows = out.written();
    return got;
}

/// `files` read in blocks by one, two and four threads against a line at a time.
fn sameAsLines(a: std.mem.Allocator, files: []const []const u8, header: bool) !Said {
    const want = try said(a, files, header, null);
    for ([_]usize{ 1, 2, 4 }) |n| {
        errdefer std.debug.print("{d} threads\n{s}\n", .{ n, want.why });
        const got = try said(a, files, header, n);
        try testing.expectEqual(want.err, got.err);
        try testing.expectEqualStrings(want.why, got.why);
        const k = if (want.err == null) want.rows.len else @min(want.rows.len, got.rows.len);
        if (want.err == null) try testing.expectEqual(want.rows.len, got.rows.len);
        try testing.expectEqualStrings(want.rows[0..k], got.rows[0..k]);
    }
    return want;
}

fn writeFile(a: std.mem.Allocator, path: []const u8, text: []const u8) !void {
    const o = try @import("output.zig").Output.open(a, path, "", .truncate);
    try o.compress(path);
    try o.writer().writeAll(text);
    try o.finish();
}

/// The quoting rule a byte at a time, which the scans from quote to quote are held to.
const Walk = struct {
    in_q: bool = false,
    at_field: bool = true,

    /// Steps over `s`, stopping at the first newline outside a quoted field, whose index it
    /// returns; null when `s` holds none.
    fn scan(self: *Walk, s: []const u8, delim: u8) ?usize {
        var i: usize = 0;
        while (i < s.len) : (i += 1) {
            const c = s[i];
            if (c == '"') {
                if (self.in_q) {
                    if (std.mem.startsWith(u8, s[i..], "\"\"")) {
                        i += 1;
                        continue;
                    }
                    self.in_q = false;
                } else if (self.at_field) {
                    self.in_q = true;
                }
                self.at_field = false;
            } else if (c == delim and !self.in_q) {
                self.at_field = true;
            } else if (c == '\n' and !self.in_q) {
                return i;
            } else {
                self.at_field = false;
            }
        }
        return null;
    }
};

test "the end of the last whole record is found wherever the text so far stops, as the reader cuts records" {
    var prng = std.Random.DefaultPrng.init(7);
    const rand = prng.random();
    var buf: [60]u8 = undefined;
    for (0..20_000) |_| {
        const data = buf[0..rand.uintLessThan(usize, buf.len + 1)];
        for (data) |*c| c.* = "\"\"\"\",,\n\nab"[rand.uintLessThan(usize, 10)];
        var grown = Cut{};
        var at: usize = 0;
        while (at < data.len) {
            at = @min(data.len, at + 1 + rand.uintLessThan(usize, 8));
            grown.advance(data[0..at], ',', at < data.len);
        }
        var end: usize = 0;
        errdefer std.debug.print("`{s}`\n", .{data});
        while (end < data.len) {
            const rec = csv.scanRecord(data, end, ',');
            var w = Walk{};
            const nl = w.scan(data[end..], ',');
            try testing.expectEqual(if (nl) |n| end + n + 1 else data.len, rec.next);
            try testing.expectEqual(nl == null and w.in_q, rec.open);
            if (nl == null) break;
            end = rec.next;
        }
        try testing.expectEqual(end, grown.end);
    }
}

test "a gzipped CSV cut short says after which line, and a later file without a header starts past its byte order mark" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const cut = try std.fs.path.join(a, &.{ base, "cut.csv.gz" });
    var w: std.Io.Writer.Allocating = .init(a);
    var prng = std.Random.DefaultPrng.init(3);
    for (0..6_000) |i| try w.writer.print("{d},\"a\nb\",{d}\n", .{ i, prng.random().int(u32) });
    try writeFile(a, cut, w.written());
    {
        const file = try std.fs.cwd().openFile(cut, .{ .mode = .read_write });
        defer file.close();
        try file.setEndPos((try file.getEndPos()) * 3 / 4);
    }
    const short = try sameAsLines(a, &.{cut}, false);
    try testing.expectEqual(error.ReadFailed, short.err.?);
    try testing.expect(std.mem.indexOf(u8, short.why, "truncated or corrupt (it broke after line") != null);

    const first = try std.fs.path.join(a, &.{ base, "1.csv" });
    const second = try std.fs.path.join(a, &.{ base, "2.csv" });
    try writeFile(a, first, w.written());
    try writeFile(a, second, try std.mem.concat(a, u8, &.{ "\xef\xbb\xbf", w.written() }));
    try testing.expectEqual(null, (try sameAsLines(a, &.{ first, second }, false)).err);
}

test "a quote right after a byte order mark opens the first field, read a line at a time or in blocks, in the first file and in a later one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "bom.csv" });
    const text = "\xef\xbb\xbf\", ,\",0\n\"x\ny\",1\n" ++ "z,2\n" ** 1100;
    try writeFile(a, path, text);
    const want = "\", ,\",0\n\"x\ny\",1\n" ++ "z,2\n" ** 1100;
    try testing.expectEqualStrings(want ** 2, (try sameAsLines(a, &.{ path, path }, false)).rows);
}

test "a CSV read in blocks, by one thread or several, gives the rows and the words of failure it gives a line at a time" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var failures: usize = 0;
    for (0..24) |seed| {
        var ar = std.heap.ArenaAllocator.init(testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var prng = std.Random.DefaultPrng.init(seed);
        const rand = prng.random();
        const header = rand.boolean();
        const base = try tmp.dir.realpathAlloc(a, ".");
        const files = try a.alloc([]const u8, 1 + rand.uintLessThan(usize, 3));
        for (files, 0..) |*f, i| {
            const text = try awkward(a, rand, 200 + rand.uintLessThan(usize, 900), header);
            f.* = try std.fmt.allocPrint(a, "{s}/{d}.csv{s}", .{ base, i, if (rand.boolean()) ".gz" else "" });
            try writeFile(a, f.*, text);
        }
        errdefer std.debug.print("seed {d}\n", .{seed});
        failures += @intFromBool((try sameAsLines(a, files, header)).err != null);
    }
    try testing.expect(failures >= 5);
}
