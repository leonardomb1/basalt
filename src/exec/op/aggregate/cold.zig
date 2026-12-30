//! The rows a lane's fold sets aside once its groups hardly repeat: from there on a
//! group record a row, several times the row's own size, is written only for the merge
//! to read it again and write it into a larger table. The rows are kept instead as
//! they came, a block at a time with those of one hash partition together, and each
//! partition's are folded once, over every lane's, into the groups the lanes had made
//! by then (`Onto`). A fold whose groups are to come in the order of its input sets all
//! its rows aside or none, told by its first (`judge`).

const std = @import("std");
const Batch = @import("../../batch.zig").Batch;
const Encoder = @import("../../keytable.zig").Encoder;
const GroupMerge = @import("groups.zig").GroupMerge;
const Ref = @import("../sort.zig").Ref;
const Sketch = @import("sketch.zig").Sketch;
const Snug = @import("../../pagecache.zig").Snug;
const column = @import("../../column.zig");
const driver = @import("../../driver.zig");
const keytable = @import("../../keytable.zig");
const types = @import("../../../lang/types.zig");

const nparts = keytable.parts;

/// Where a partition's fold of the rows set aside adds its groups.
pub const Onto = struct { part: usize, merge: *GroupMerge };

pub const Cold = struct {
    /// The blocks, held until every partition has been folded.
    held: Snug,
    blocks: std.ArrayListUnmanaged(Block) = .empty,
    /// The batches of the block to come.
    pend: std.heap.ArenaAllocator,
    batches: std.ArrayListUnmanaged(Batch) = .empty,
    rows: usize = 0,
    on: bool = false,
    seen: usize = 0,
    /// Whether all of a fold's rows are set aside or none, as its first tell.
    at_once: bool = false,
    /// Where the lanes count the keys of the rows they set aside.
    sketch: ?*Sketch = null,

    /// Rows sorted by partition, partition `p`'s from `starts[p]` to `starts[p + 1]`.
    const Block = struct { batch: Batch, starts: [nparts + 1]u32 };

    /// The rows of a block: enough for a partition's to be a batch worth folding, few
    /// enough to stay cached while they are sorted.
    const block_rows = if (@import("builtin").is_test) 1 << 10 else 1 << 17;

    /// The rows folded before a lane may tell that its groups hardly repeat, and the
    /// share of them, in percent, that made a new record for it to say so: most of the
    /// first, or still many once its tables have held all they can.
    const judged = [2]Judged{ .{ .rows = 1 << 16, .new = 70 }, .{ .rows = 1 << 18, .new = 40 } };
    const Judged = struct { rows: usize, new: usize };

    /// A test's rows are fewer.
    const scale = if (@import("builtin").is_test) 1 << 8 else 1;

    pub fn init(child: std.mem.Allocator) Cold {
        return .{ .held = .init(child), .pend = .init(child) };
    }

    pub fn deinit(self: *Cold) void {
        self.held.deinit();
        self.pend.deinit();
    }

    /// Drops the blocks, once their rows are folded.
    pub fn empty(self: *Cold) void {
        const child = self.held.rest.child_allocator;
        self.held.deinit();
        self.held = .init(child);
        self.blocks = .empty;
        self.seen = 0;
    }

    pub fn bytes(self: *const Cold) usize {
        return self.held.bytes() + self.pend.queryCapacity();
    }

    /// Whether the next batch's rows are set aside, `groups` records made of the rows
    /// folded so far.
    pub fn takes(self: *Cold, groups: usize) bool {
        for (judged) |j| {
            if (self.seen >= j.rows / scale and groups * 100 >= self.seen * j.new) self.on = true;
        }
        return self.on;
    }

    /// Whether every row of a fold is set aside, `b` being its first batch, as told by the
    /// share of its first rows whose key none before had: one that hardly drops over so
    /// few says there are more keys than the fold will see rows.
    pub fn judge(self: *Cold, scratch: std.mem.Allocator, enc: Encoder, b: Batch) !void {
        const n: usize = @min(b.len, sample);
        if (n < sample / 8) return;
        const hs = try scratch.alloc(u64, n);
        const cols = try scratch.alloc(column.Column, b.columns.len);
        for (cols, b.columns) |*o, c| o.* = if (c.later != null) c else try column.slice(scratch, c, 0, n);
        try enc.hashes(scratch, cols, n, hs);
        const met = try scratch.alloc(u64, 1 << (met_bits - 6));
        @memset(met, 0);
        var new: usize = 0;
        for (hs) |h| {
            const at = h >> (64 - met_bits);
            const bit = @as(u64, 1) << @truncate(at);
            new += @intFromBool(met[@intCast(at >> 6)] & bit == 0);
            met[@intCast(at >> 6)] |= bit;
        }
        self.on = new * 100 >= n * hardly;
    }

    /// The rows `judge` looks at, the bits it marks their hashes in, and the share of them,
    /// in percent, that have to be new.
    const sample = 1 << 13;
    const met_bits = 20;
    const hardly = 94;

    pub fn add(self: *Cold, scratch: std.mem.Allocator, enc: Encoder, b: Batch) !void {
        if (b.len == 0) return;
        const a = self.pend.allocator();
        try self.batches.append(a, try (try written(scratch, b)).deepCopy(a));
        self.rows += b.len;
        if (self.rows >= block_rows) try self.close(scratch, enc);
    }

    /// `b` with the text of its dictionary columns written out: a dictionary is the read's,
    /// gone with the row group it came with.
    fn written(a: std.mem.Allocator, b: Batch) !Batch {
        const cols = try a.dupe(column.Column, b.columns);
        for (cols) |*c| if (c.dict != null) {
            c.* = try column.spell(a, c.*);
            c.dict = null;
        };
        return .{ .schema = b.schema, .columns = cols, .len = b.len };
    }

    /// Ends the last block, no more rows coming.
    pub fn finish(self: *Cold, scratch: std.mem.Allocator, enc: Encoder) !void {
        try self.close(scratch, enc);
        _ = self.pend.reset(.free_all);
    }

    /// Ends the block the pending batches are.
    pub noinline fn close(self: *Cold, scratch: std.mem.Allocator, enc: Encoder) !void {
        if (self.rows == 0) return;
        const hashes = try scratch.alloc([]u64, self.batches.items.len);
        var out = Block{ .batch = undefined, .starts = @splat(0) };
        for (self.batches.items, hashes) |b, *hs| {
            hs.* = try scratch.alloc(u64, b.len);
            try enc.hashes(scratch, b.columns, b.len, hs.*);
            for (hs.*) |h| out.starts[keytable.partOf(h) + 1] += 1;
            if (self.sketch) |s| s.add(hs.*);
        }
        for (1..nparts + 1) |p| out.starts[p] += out.starts[p - 1];
        var fill: [nparts]u32 = out.starts[0..nparts].*;
        const refs = try scratch.alloc(Ref, self.rows);
        for (hashes, 0..) |hs, c| for (hs, 0..) |h, r| {
            const at = &fill[keytable.partOf(h)];
            refs[at.*] = .{ .chunk = @intCast(c), .row = @intCast(r) };
            at.* += 1;
        };
        const a = self.held.allocator();
        const had = self.held.used();
        defer if (self.sketch) |s| s.took(out.batch.len, self.held.used() - had);
        const first = self.batches.items[0];
        const cols = try a.alloc(column.Column, first.columns.len);
        const per = try scratch.alloc(column.Column, self.batches.items.len);
        for (cols, 0..) |*o, ci| {
            for (per, self.batches.items) |*p, b| p.* = b.columns[ci];
            o.* = if (first.columns[ci].later != null) try unread(a, first.columns[ci].ty, self.rows) else try column.takeAcross(a, per, @as([]const Ref, refs));
        }
        out.batch = .{ .schema = first.schema, .columns = cols, .len = self.rows };
        try self.blocks.append(a, out);
        self.batches = .empty;
        self.rows = 0;
        _ = self.pend.reset(.retain_capacity);
    }

    /// The place of a column the lane left undecoded, as the aggregate reads none of it.
    fn unread(a: std.mem.Allocator, ty: types.Type, n: usize) !column.Column {
        var c = try column.Column.none(a, ty);
        c.len = n;
        c.later = .{ .src = undefined, .vtable = &column.Column.Later.unread };
        return c;
    }

    /// The rows set aside, of every partition.
    pub fn total(self: *const Cold) usize {
        var n: usize = 0;
        for (self.blocks.items) |*b| n += b.starts[b.starts.len - 1] - b.starts[0];
        return n;
    }

    pub fn count(self: *const Cold, p: usize) usize {
        var n: usize = 0;
        for (self.blocks.items) |*b| n += b.starts[p + 1] - b.starts[p];
        return n;
    }
};

/// The rows of partition `p` that `lanes` set aside, a batch a block.
pub const Rows = struct {
    schema: *const types.Schema,
    lanes: []const *const Cold,
    p: usize,
    lane: usize = 0,
    block: usize = 0,

    const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };

    pub fn source(self: *Rows) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *Rows = @ptrCast(@alignCast(ptr));
        return self.schema.*;
    }

    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *Rows = @ptrCast(@alignCast(ptr));
        while (self.lane < self.lanes.len) {
            const blocks = self.lanes[self.lane].blocks.items;
            if (self.block == blocks.len) {
                self.lane += 1;
                self.block = 0;
                continue;
            }
            const b = &blocks[self.block];
            self.block += 1;
            const lo = b.starts[self.p];
            const n = b.starts[self.p + 1] - lo;
            if (n > 0) return try b.batch.slice(arena, lo, n);
        }
        return null;
    }

    fn closeFn(_: *anyopaque) void {}
};
