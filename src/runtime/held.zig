//! Table LETs: `LET t = TABLE (<query>)` runs its query once, where the script
//! reaches it, and holds the rows for the statements after it to read as the table
//! `t` (`run.zig`'s `runTableLet`). The rows are held as a binding run into memory
//! is (`env.materialized`, read through a `MemSource`), under `ast.heldName`, which a
//! binding named `t` reads, so a CTE `t` stands in for it through its statement.
//!
//! Memory: the table LETs of one store share the run's operator memory
//! (`--op-memory`). A table's rows are kept in memory while the store's tables fit
//! in it; the rest go to a spill file, written as a spilling sort writes its runs
//! (`exec/spill.zig`) and read back through a read-only memory mapping, so a large
//! table costs disk and page cache, not memory of the process's own, and its batches
//! stay where they are for every read.
//!
//! Lifetime: a run's own store (`TableStore.forRun`) spills into the run's scratch
//! space and goes with the run. A session's (`forSession`: the kernel's, the REPL's)
//! outlives its runs, spilling into a scratch directory of its own, and holds each
//! table until the session declares the name anew, resets or ends; its file goes with
//! it. The session's side thread reads a copy of the facts alone (`cloneFacts`),
//! which `mu` guards against the main loop's changes; only the main loop reads rows.

const std = @import("std");
const types = @import("../lang/types.zig");
const Batch = @import("../exec/batch.zig").Batch;
const spill = @import("../exec/spill.zig");
const Space = @import("../exec/space.zig").Space;
const Scratch = @import("scratch.zig").Scratch;
const KnownTable = @import("analyze.zig").KnownTable;
const dupeSchema = @import("connect/catalog_cache.zig").dupeSchema;

pub const HeldTable = struct {
    name: []const u8,
    schema: types.Schema = .{ .fields = &.{} },
    /// The rows: those in memory, then those read back from the spill file.
    batches: []Batch = &.{},
    rows: u64 = 0,
    /// The bytes of the rows held in memory, which count against the store's budget.
    bytes: u64 = 0,
    /// The bytes of the spill file, when rows went past the budget.
    spilled: u64 = 0,
    arena: std.heap.ArenaAllocator,
    run: ?spill.Run = null,
    reader: ?spill.Reader = null,

    pub fn create(gpa: std.mem.Allocator, name: []const u8) !*HeldTable {
        const t = try gpa.create(HeldTable);
        t.* = .{ .name = "", .arena = std.heap.ArenaAllocator.init(gpa) };
        errdefer t.destroy(gpa);
        t.name = try t.arena.allocator().dupe(u8, name);
        return t;
    }

    /// Frees the rows, unmaps the spill file and removes it.
    pub fn destroy(self: *HeldTable, gpa: std.mem.Allocator) void {
        if (self.reader) |*r| r.close();
        if (self.run) |r| spill.discard(r);
        self.arena.deinit();
        gpa.destroy(self);
    }

    /// Takes the rows a query wrote: `held`, copied into the table's arena already,
    /// then those `spilled` wrote past the budget, its file finished and mapped back;
    /// each batch names the table's own copy of `schema`.
    pub fn finish(self: *HeldTable, schema: types.Schema, held: []const Batch, spilled: ?*spill.Writer) !void {
        const a = self.arena.allocator();
        self.schema = try dupeSchema(a, schema);
        var all = try std.ArrayListUnmanaged(Batch).initCapacity(a, held.len);
        for (held) |b| {
            var c = b;
            c.schema = &self.schema;
            all.appendAssumeCapacity(c);
            self.rows += b.len;
            self.bytes += b.heapBytes();
        }
        if (spilled) |w| {
            var run = try w.finish();
            run.schema = &self.schema;
            self.run = run;
            self.spilled = run.bytes;
            self.reader = try spill.Reader.open(run);
            while (try self.reader.?.next(a)) |b| {
                var c = b;
                c.schema = &self.schema;
                try all.append(a, c);
                self.rows += b.len;
            }
        }
        self.batches = all.items;
    }

    /// The table as `check` and EXPLAIN know it: its name, columns and rows.
    pub fn fact(self: *const HeldTable, a: std.mem.Allocator) !KnownTable {
        return .{ .name = try a.dupe(u8, self.name), .schema = try dupeSchema(a, self.schema), .rows = self.rows, .table_let = true };
    }
};

/// Whether table LET `name` is one `fresh` names: declared anew by an entry the
/// session does not take, so a run neither reads nor replaces the session's table.
pub fn freshTable(fresh: []const []const u8, name: []const u8) bool {
    for (fresh) |f| if (std.ascii.eqlIgnoreCase(f, name)) return true;
    return false;
}

pub const TableStore = struct {
    gpa: std.mem.Allocator,
    list: std.ArrayListUnmanaged(*HeldTable) = .empty,
    /// The run's scratch space, for a store that ends with the run.
    lent: ?Space = null,
    /// A session's scratch directory, made at the first table that spills.
    own: ?*Scratch = null,
    spill_dir: ?[]const u8 = null,
    spill_cap: u64 = 8 << 30,
    mu: std.Thread.Mutex = .{},

    /// A store for one run, spilling into the run's scratch space `sp`.
    pub fn forRun(gpa: std.mem.Allocator, sp: Space) TableStore {
        return .{ .gpa = gpa, .lent = sp };
    }

    /// A store a session keeps across its runs, spilling under `spill_dir` (or
    /// `$TMPDIR`), at most `cap` bytes.
    pub fn forSession(gpa: std.mem.Allocator, spill_dir: ?[]const u8, cap: u64) TableStore {
        return .{ .gpa = gpa, .spill_dir = spill_dir, .spill_cap = cap };
    }

    pub fn deinit(self: *TableStore) void {
        self.clear();
        self.list.deinit(self.gpa);
    }

    /// Where a table's rows past the budget go.
    pub fn space(self: *TableStore) !Space {
        if (self.lent) |s| return s;
        if (self.own == null) {
            const s = try self.gpa.create(Scratch);
            s.* = Scratch.init(self.gpa, self.spill_dir, self.spill_cap);
            self.own = s;
        }
        return self.own.?.space();
    }

    pub fn find(self: *const TableStore, name: []const u8) ?*HeldTable {
        for (self.list.items) |t| if (std.mem.eql(u8, t.name, name)) return t;
        return null;
    }

    /// Holds `t`, in place of a table of its name.
    pub fn put(self: *TableStore, t: *HeldTable) !void {
        self.mu.lock();
        defer self.mu.unlock();
        try self.list.ensureUnusedCapacity(self.gpa, 1);
        self.dropLocked(t.name, false);
        self.list.appendAssumeCapacity(t);
    }

    /// Frees the table named `name` in any case, as a session's declarations are
    /// named, if the store holds one.
    pub fn drop(self: *TableStore, name: []const u8) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.dropLocked(name, true);
    }

    fn dropLocked(self: *TableStore, name: []const u8, fold: bool) void {
        var i: usize = 0;
        while (i < self.list.items.len) {
            const t = self.list.items[i];
            const same = if (fold) std.ascii.eqlIgnoreCase(t.name, name) else std.mem.eql(u8, t.name, name);
            if (!same) {
                i += 1;
                continue;
            }
            _ = self.list.orderedRemove(i);
            t.destroy(self.gpa);
        }
    }

    /// Frees every table, and the session's scratch directory with their files.
    pub fn clear(self: *TableStore) void {
        self.mu.lock();
        defer self.mu.unlock();
        for (self.list.items) |t| t.destroy(self.gpa);
        self.list.clearRetainingCapacity();
        if (self.own) |s| {
            s.deinit();
            self.gpa.destroy(s);
            self.own = null;
        }
    }

    /// Frees each table `keep` says no to: a session's tables whose declaration did
    /// not stand.
    pub fn retain(self: *TableStore, ctx: anytype, keep: fn (@TypeOf(ctx), []const u8) bool) void {
        self.mu.lock();
        defer self.mu.unlock();
        var i: usize = 0;
        while (i < self.list.items.len) {
            const t = self.list.items[i];
            if (keep(ctx, t.name)) {
                i += 1;
                continue;
            }
            _ = self.list.orderedRemove(i);
            t.destroy(self.gpa);
        }
    }

    /// The bytes the store's tables hold in memory, against the run's operator memory.
    pub fn memBytes(self: *const TableStore) u64 {
        var n: u64 = 0;
        for (self.list.items) |t| n += t.bytes;
        return n;
    }

    /// Each table's name, columns and rows, copied into `a`.
    pub fn facts(self: *TableStore, a: std.mem.Allocator) ![]const KnownTable {
        self.mu.lock();
        defer self.mu.unlock();
        const out = try a.alloc(KnownTable, self.list.items.len);
        for (self.list.items, out) |t, *o| o.* = try t.fact(a);
        return out;
    }

    /// `facts`, but for the tables `fresh` names (`freshTable`), whose queries a run
    /// checks anew.
    pub fn factsExcept(self: *TableStore, a: std.mem.Allocator, fresh: []const []const u8) ![]const KnownTable {
        self.mu.lock();
        defer self.mu.unlock();
        var out = std.ArrayListUnmanaged(KnownTable).empty;
        for (self.list.items) |t| if (!freshTable(fresh, t.name)) try out.append(a, try t.fact(a));
        return out.items;
    }

    /// A store of the same tables' names, columns and rows without their rows, for a
    /// copy of the session that only answers questions about it.
    pub fn cloneFacts(self: *TableStore, gpa: std.mem.Allocator) !TableStore {
        self.mu.lock();
        defer self.mu.unlock();
        var c = forSession(gpa, self.spill_dir, self.spill_cap);
        errdefer c.deinit();
        for (self.list.items) |t| {
            const n = try HeldTable.create(gpa, t.name);
            errdefer n.destroy(gpa);
            n.schema = try dupeSchema(n.arena.allocator(), t.schema);
            n.rows = t.rows;
            try c.list.append(gpa, n);
        }
        return c;
    }
};

const testing = std.testing;
const column = @import("../exec/column.zig");

fn intBatch(a: std.mem.Allocator, schema: *const types.Schema, from: i64, n: usize) !Batch {
    var b = column.Builder.init(a, schema.fields[0].ty);
    for (0..n) |k| try b.append(.{ .int = from + @as(i64, @intCast(k)) });
    const cols = try a.alloc(column.Column, 1);
    cols[0] = try b.finish();
    return .{ .schema = schema, .columns = cols, .len = n };
}

test "a held table keeps its rows in memory, then those past the budget in a file mapped back, in order; destroy removes the file" {
    const dir = try spill.TestDir.init(1 << 20);
    defer dir.deinit();
    var store = TableStore.forRun(testing.allocator, dir.ds.space());
    defer store.deinit();
    const schema = types.Schema{ .fields = &.{.{ .name = "n", .ty = types.Type.init(.int) }} };
    var src = std.heap.ArenaAllocator.init(testing.allocator);
    defer src.deinit();

    const t = try HeldTable.create(testing.allocator, "t");
    var put = false;
    defer if (!put) t.destroy(testing.allocator);
    const first = try (try intBatch(src.allocator(), &schema, 0, 3)).deepCopy(t.arena.allocator());
    var w = try spill.Writer.init(try store.space(), t.arena.allocator(), &schema, "table");
    try w.write(try intBatch(src.allocator(), &schema, 3, 4));
    try t.finish(schema, &.{first}, &w);
    try store.put(t);
    put = true;

    try testing.expectEqual(@as(u64, 7), t.rows);
    try testing.expect(t.spilled > 0);
    try testing.expectEqual(@as(usize, 2), t.batches.len);
    var want: i64 = 0;
    for (t.batches) |b| {
        try testing.expect(b.schema == &t.schema);
        for (0..b.len) |r| {
            try testing.expectEqual(want, b.columns[0].getValue(r).int);
            want += 1;
        }
    }
    try testing.expectEqual(@as(usize, 1), try dir.count());

    var facts_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer facts_arena.deinit();
    const fs = try store.facts(facts_arena.allocator());
    try testing.expectEqualStrings("t", fs[0].name);
    try testing.expectEqual(@as(?u64, 7), fs[0].rows);
    try testing.expectEqualStrings("n", fs[0].schema.?.fields[0].name);

    var copy = try store.cloneFacts(testing.allocator);
    defer copy.deinit();
    try testing.expectEqual(@as(u64, 7), copy.find("t").?.rows);
    try testing.expectEqual(@as(usize, 0), copy.find("t").?.batches.len);

    store.drop("T");
    try testing.expect(store.find("t") == null);
    try testing.expectEqual(@as(usize, 0), try dir.count());
}

test "a session's store spills into a scratch directory of its own, made at the first spill and removed with its tables" {
    var tmp = testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(testing.allocator, ".");
    defer testing.allocator.free(base);
    var store = TableStore.forSession(testing.allocator, base, 1 << 20);
    defer store.deinit();
    const schema = types.Schema{ .fields = &.{.{ .name = "n", .ty = types.Type.init(.int) }} };
    var src = std.heap.ArenaAllocator.init(testing.allocator);
    defer src.deinit();

    var it = tmp.dir.iterate();
    try testing.expect((try it.next()) == null);
    const t = try HeldTable.create(testing.allocator, "t");
    var put = false;
    defer if (!put) t.destroy(testing.allocator);
    var w = try spill.Writer.init(try store.space(), t.arena.allocator(), &schema, "table");
    try w.write(try intBatch(src.allocator(), &schema, 0, 5));
    try t.finish(schema, &.{}, &w);
    try store.put(t);
    put = true;
    try testing.expectEqual(@as(u64, 5), t.rows);
    try testing.expectEqual(@as(u64, 0), t.bytes);
    try testing.expectEqual(@as(u64, 0), store.memBytes());

    it = tmp.dir.iterate();
    try testing.expect((try it.next()) != null);
    store.clear();
    it = tmp.dir.iterate();
    try testing.expect((try it.next()) == null);
}
