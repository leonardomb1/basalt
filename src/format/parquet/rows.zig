//! A few rows of a file read by their positions in it: the row groups that hold them,
//! on up to `threads` threads, each streamed with every column left undecoded
//! (`Column.Later`) and only the rows wanted taken from it.

const std = @import("std");
const column = @import("../../exec/column.zig");
const pagecache = @import("../../exec/pagecache.zig");
const par = @import("../../exec/par.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Reader = @import("read.zig").Reader;
const Stream = @import("cursor.zig").Stream;
const Error = @import("read.zig").Error;

/// The rows wanted of one row group, by their place in it, ascending, and their columns.
const Group = struct { gi: usize, rows: []usize, mem: std.heap.ArenaAllocator, cols: []column.Column = &.{} };

/// The rows of `like`'s file at `positions`, each once, in that order, with the columns
/// `like` reads.
pub fn read(arena: std.mem.Allocator, like: *const Reader, positions: []const i64, threads: usize) !Batch {
    const order = try arena.alloc(usize, positions.len);
    for (order, 0..) |*o, i| o.* = i;
    std.sort.pdq(usize, order, positions, struct {
        fn less(at: []const i64, a: usize, b: usize) bool {
            return at[a] < at[b];
        }
    }.less);
    var groups = std.array_list.Managed(Group).init(arena);
    defer for (groups.items) |*g| g.mem.deinit();
    var first: u64 = 0;
    var k: usize = 0;
    for (like.md.row_groups, 0..) |g, gi| {
        const end = first +| (std.math.cast(u64, g.num_rows) orelse return Error.CorruptParquetPage);
        const from = k;
        while (k < order.len and positions[order[k]] < end) k += 1;
        if (k > from) {
            const rows = try arena.alloc(usize, k - from);
            for (rows, order[from..k]) |*r, o| r.* = @intCast(@as(u64, @intCast(positions[o])) - first);
            try groups.append(.{ .gi = gi, .rows = rows, .mem = .init(pagecache.process) });
        }
        first = end;
    }
    if (k != order.len) return Error.CorruptParquetPage;

    var job = Job{ .like = like, .groups = groups.items };
    try par.each(threads, @min(threads, groups.items.len), &job, Job.worker);
    if (job.failed) |e| return e;

    const back = try arena.alloc(usize, order.len);
    for (order, 0..) |o, i| back[o] = i;
    const parts = try arena.alloc(column.Column, groups.items.len);
    const cols = try arena.alloc(column.Column, like.outputs.len);
    for (cols, 0..) |*c, i| {
        for (parts, groups.items) |*p, g| p.* = g.cols[i];
        c.* = try column.permute(arena, try column.concat(arena, parts, order.len), back);
    }
    return .{ .schema = &like.schema, .columns = cols, .len = order.len };
}

const Job = struct {
    like: *const Reader,
    groups: []Group,
    mtx: std.Thread.Mutex = .{},
    failed: ?anyerror = null,
    next: std.atomic.Value(usize) = .init(0),

    /// Takes row groups until none are left, over one reader and one stream's buffers.
    fn worker(self: *Job, _: usize) void {
        self.run() catch |e| {
            self.mtx.lock();
            defer self.mtx.unlock();
            if (self.failed == null) self.failed = e;
        };
    }

    fn run(self: *Job) !void {
        var work = std.heap.ArenaAllocator.init(pagecache.process);
        defer work.deinit();
        const r = try Reader.openLike(work.allocator(), self.like.path, self.like);
        defer r.close();
        r.ahead = null;
        const all = try work.allocator().alloc(bool, r.outputs.len);
        @memset(all, true);
        var st = Stream{ .later = all };
        defer st.deinit();
        var batch = std.heap.ArenaAllocator.init(pagecache.process);
        defer batch.deinit();
        while (par.claim(&self.next, self.groups.len, .monotonic)) |i| {
            const g = &self.groups[i];
            r.rg = g.gi;
            r.rg_end = g.gi + 1;
            st.drop();
            try take(r, &st, &batch, g);
        }
    }

    fn take(r: *Reader, st: *Stream, batch: *std.heap.ArenaAllocator, g: *Group) !void {
        const a = g.mem.allocator();
        const parts = try a.alloc(std.array_list.Managed(column.Column), r.outputs.len);
        for (parts) |*p| p.* = .init(a);
        var at: usize = 0;
        var k: usize = 0;
        while (k < g.rows.len) {
            _ = batch.reset(.retain_capacity);
            const b = try st.next(r, batch.allocator()) orelse return Error.CorruptParquetPage;
            const from = k;
            while (k < g.rows.len and g.rows[k] < at + b.len) k += 1;
            if (k > from) {
                const idx = try batch.allocator().alloc(usize, k - from);
                for (idx, g.rows[from..k]) |*o, x| o.* = x - at;
                for (parts, b.columns) |*p, c| try p.append(if (c.later) |l| try l.vtable.take(l.src, a, idx) else try column.pick(a, c, idx));
            }
            at += b.len;
        }
        g.cols = try a.alloc(column.Column, parts.len);
        for (g.cols, parts) |*c, p| c.* = try column.concat(a, p.items, g.rows.len);
    }
};
