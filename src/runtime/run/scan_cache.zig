//! The kernel's scan cache (`basalt kernel --scan-cache SIZE`): the columns a file
//! or lake read decodes are held across a session's runs, so a later run's read of
//! the same source at the same version is served from memory, as if the script had
//! held the read itself in a table LET. Every stage after the read still runs over
//! the held rows: a filter, a PARAM in it included, applies to them as to a read.
//!
//! What is cached: a read of a path (local or S3/Azure file, a local plain folder,
//! a Delta or Iceberg table, pinned or not) whose hints are all literals. A change
//! feed (`changes_from`), a remote plain folder, other remote stores and database
//! reads are read as before.
//!
//! Key and validity: an entry is the source's path and hints, the source's version
//! and the top-level columns it holds. The version is checked on every read, never
//! aged out: a local file's size, mtime and inode (each file of a plain folder), an
//! S3 or Azure object's ETag by a HEAD, a lake table's resolved snapshot (its label
//! and live files, resolved per statement as any read resolves it). An entry of an
//! older version is dropped when the read finds a newer one.
//!
//! Columns: a read asks for the columns the stages after it take. An entry holding
//! them, or more, serves the read a view of exactly those; one holding fewer is
//! replaced by a read of both sets, so one source keeps one entry.
//!
//! Memory: entries share the budget and never spill. A read is held only while its
//! rows fit in the budget; one past it is abandoned and read as before, and that
//! version is not tried again. Admitting an entry evicts the least recently used
//! entries no running statement reads; the entries the running request reads stay
//! until it ends, so the budget may be passed by them until the next request.
//!
//! Lifetime: the kernel owns one cache, cleared on `reset`. Runs touch it from the
//! main thread only; a PARALLEL loop's rows read without it.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const column = @import("../../exec/column.zig");
const driver = @import("../../exec/driver.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const objstore = @import("../../store/objstore.zig");
const folder = @import("../../store/folder.zig");
const lake = @import("../../format/lake/table.zig");
const env_mod = @import("../env.zig");
const Env = env_mod.Env;
const RunOptions = env_mod.RunOptions;
const HeldTable = @import("../held.zig").HeldTable;
const analyze = @import("../analyze.zig");
const readProjection = @import("../plan.zig").readProjection;
const resolveFolder = @import("../connect/source.zig").resolveFolder;
const offlineSchema = @import("../analyze/targets.zig").offlineSchema;
const runInto = @import("output.zig").runInto;

pub const ScanCache = struct {
    gpa: std.mem.Allocator,
    budget: u64,
    bytes: u64 = 0,
    entries: std.ArrayListUnmanaged(*Entry) = .empty,
    /// Source versions whose rows did not fit in the budget.
    too_big: std.ArrayListUnmanaged(Seen) = .empty,
    tick: u64 = 0,
    /// The running request; an entry it read is not evicted before it ends.
    request: u64 = 0,
    /// The running request's reads served from the cache, and those held anew.
    hits: u64 = 0,
    misses: u64 = 0,

    const Entry = struct {
        key: []const u8,
        version: u64,
        /// The source's top-level columns, held or not.
        file_cols: []const []const u8,
        table: *HeldTable,
        used: u64,
        request: u64,
        /// Replaced, by a wider entry or a newer version, while the running request
        /// still read it: freed once it ends.
        dead: bool = false,
    };

    const Seen = struct { key: []const u8, version: u64 };

    pub fn init(gpa: std.mem.Allocator, budget: u64) ScanCache {
        return .{ .gpa = gpa, .budget = budget };
    }

    pub fn deinit(self: *ScanCache) void {
        self.clear();
        self.entries.deinit(self.gpa);
        self.too_big.deinit(self.gpa);
    }

    /// Drops every entry, as a session's `reset` does.
    pub fn clear(self: *ScanCache) void {
        for (self.entries.items) |e| self.free(e);
        self.entries.clearRetainingCapacity();
        for (self.too_big.items) |s| self.gpa.free(s.key);
        self.too_big.clearRetainingCapacity();
        self.bytes = 0;
    }

    /// A request starts: its counts start at zero, and what the last one kept
    /// past the budget is evicted.
    pub fn beginRequest(self: *ScanCache) void {
        self.request += 1;
        self.hits = 0;
        self.misses = 0;
        self.trim();
    }

    pub const Stats = struct { hits: u64, misses: u64, bytes: u64, entries: u64 };

    pub fn stats(self: *const ScanCache) Stats {
        return .{ .hits = self.hits, .misses = self.misses, .bytes = self.bytes, .entries = self.entries.items.len };
    }

    fn free(self: *ScanCache, e: *Entry) void {
        e.table.destroy(self.gpa);
        self.gpa.free(e.key);
        for (e.file_cols) |c| self.gpa.free(c);
        self.gpa.free(e.file_cols);
        self.gpa.destroy(e);
    }

    fn removeAt(self: *ScanCache, i: usize) void {
        const e = self.entries.orderedRemove(i);
        self.bytes -|= e.table.bytes;
        self.free(e);
    }

    /// The entry for `key` at `version`; an entry of `key` at another version is
    /// dropped, or once the running request ends when it reads it.
    fn find(self: *ScanCache, key: []const u8, version: u64) ?*Entry {
        var i: usize = 0;
        while (i < self.entries.items.len) {
            const e = self.entries.items[i];
            if (e.dead or !std.mem.eql(u8, e.key, key)) {
                i += 1;
                continue;
            }
            if (e.version == version) return e;
            if (e.request == self.request) {
                e.dead = true;
                i += 1;
                continue;
            }
            self.removeAt(i);
        }
        return null;
    }

    fn tooBig(self: *const ScanCache, key: []const u8, version: u64) bool {
        for (self.too_big.items) |s| if (s.version == version and std.mem.eql(u8, s.key, key)) return true;
        return false;
    }

    fn markTooBig(self: *ScanCache, key: []const u8, version: u64) !void {
        for (self.too_big.items) |*s| if (std.mem.eql(u8, s.key, key)) {
            s.version = version;
            return;
        };
        const own = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(own);
        try self.too_big.append(self.gpa, .{ .key = own, .version = version });
    }

    fn touch(self: *ScanCache, e: *Entry) void {
        self.tick += 1;
        e.used = self.tick;
        e.request = self.request;
    }

    /// Takes `t` as `key`'s entry at `version`, in place of the one it widens.
    fn admit(self: *ScanCache, key: []const u8, version: u64, file_cols: []const []const u8, t: *HeldTable, widened: ?*Entry) !*Entry {
        const e = try self.gpa.create(Entry);
        errdefer self.gpa.destroy(e);
        const own_key = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(own_key);
        const cols = try self.gpa.alloc([]const u8, file_cols.len);
        var n: usize = 0;
        errdefer {
            for (cols[0..n]) |c| self.gpa.free(c);
            self.gpa.free(cols);
        }
        for (cols, file_cols) |*o, c| {
            o.* = try self.gpa.dupe(u8, c);
            n += 1;
        }
        try self.entries.ensureUnusedCapacity(self.gpa, 1);
        if (widened) |w| for (self.entries.items, 0..) |x, i| if (x == w) {
            if (w.request == self.request) w.dead = true else self.removeAt(i);
            break;
        };
        e.* = .{ .key = own_key, .version = version, .file_cols = cols, .table = t, .used = 0, .request = 0 };
        self.entries.appendAssumeCapacity(e);
        self.bytes += t.bytes;
        self.touch(e);
        self.trim();
        return e;
    }

    /// Evicts the least recently used entries the running request does not read
    /// while the entries pass the budget.
    fn trim(self: *ScanCache) void {
        var at: usize = 0;
        while (at < self.entries.items.len) {
            const e = self.entries.items[at];
            if (e.dead and e.request != self.request) self.removeAt(at) else at += 1;
        }
        while (self.bytes > self.budget) {
            var pick: ?usize = null;
            for (self.entries.items, 0..) |e, i| {
                if (e.request == self.request) continue;
                if (pick == null or e.used < self.entries.items[pick.?].used) pick = i;
            }
            self.removeAt(pick orelse return);
        }
    }
};

const ref_prefix = "\x00scan_cache";

/// `stages` with each cacheable read the statement runs replaced by a reference to
/// held rows: its head read, and the head reads of the bindings it reads or joins,
/// those bindings changed in place with their old pipelines in `swapped` for the
/// caller to restore. Each name the run gets is put in `held`, for the caller to drop.
pub fn apply(env: *Env, opts: RunOptions, stages: []const ast.Stage, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, held: *std.array_list.Managed([]const u8), swapped: anytype) anyerror![]const ast.Stage {
    if (env.scan_cache == null) return stages;
    return applyAt(env, opts, stages, lanes_used, batch_arena, held, swapped, 0);
}

fn applyAt(env: *Env, opts: RunOptions, stages: []const ast.Stage, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, held: *std.array_list.Managed([]const u8), swapped: anytype, depth: usize) anyerror![]const ast.Stage {
    if (stages.len == 0 or depth > 16) return stages;
    var out = stages;
    if (stages[0].node == .read) if (try serve(env, opts, stages[0], stages[1..], lanes_used, batch_arena)) |name| {
        try held.append(name);
        const copy = try env.arena.dupe(ast.Stage, stages);
        copy[0] = .{ .node = .{ .ref = name }, .pos = stages[0].pos };
        out = copy;
    };
    for (out) |st| switch (st.node) {
        .ref => |name| try applyBinding(env, opts, name, lanes_used, batch_arena, held, swapped, depth),
        .join => |j| try applyBinding(env, opts, j.binding, lanes_used, batch_arena, held, swapped, depth),
        else => {},
    };
    return out;
}

fn applyBinding(env: *Env, opts: RunOptions, name: []const u8, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, held: *std.array_list.Managed([]const u8), swapped: anytype, depth: usize) anyerror!void {
    if (env.materialized.contains(name)) return;
    const b = env.bindings.getPtr(name) orelse return;
    for (swapped.items) |s| if (std.mem.eql(u8, s.name, name)) return;
    const was = b.*;
    const now = try applyAt(env, opts, was.stages, lanes_used, batch_arena, held, swapped, depth + 1);
    if (now.ptr == was.stages.ptr) return;
    try swapped.append(.{ .name = name, .was = was });
    env.bindings.getPtr(name).?.stages = now;
}

/// The name of held rows serving read `st`, which the stages `after` follow, or
/// null when it is read as before.
fn serve(env: *Env, opts: RunOptions, st: ast.Stage, after: []const ast.Stage, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!?[]const u8 {
    const cache = env.scan_cache.?;
    const rd = st.node.read;
    if (!std.mem.eql(u8, rd.connector, "csv") or rd.form != .path) return null;
    if (rd.where.len > 0 or rd.shape != null) return null;
    const key = (try keyOf(env.arena, rd.form.path, st.hints)) orelse return null;
    const need = try needed(env, rd, st.hints, after);
    if (need) |n| if (n.len == 0) return null;
    const version = (try versionOf(env, rd.form.path, st.hints)) orelse return null;
    if (cache.tooBig(key, version)) return null;
    const found = cache.find(key, version);
    if (found) |e| if (covers(e, need)) {
        cache.touch(e);
        cache.hits += 1;
        return try hold(env, e, need, rd.form.path, "hit");
    };
    const sch = offlineSchema(env.arena, rd, st.hints, env.tables);
    const want = if (sch == null) null else try widen(env.arena, if (found) |e| e.table.schema else null, need);
    var file_cols = std.array_list.Managed([]const u8).init(env.arena);
    if (sch) |s| for (s.fields) |f| try file_cols.append(f.name);
    const t = (try fill(env, opts, st, want, file_cols.items, lanes_used, batch_arena)) orelse {
        try cache.markTooBig(key, version);
        return null;
    };
    if (sch == null) for (t.schema.fields) |f| try file_cols.append(f.name);
    const e = try cache.admit(key, version, file_cols.items, t, found);
    cache.misses += 1;
    return try hold(env, e, need, rd.form.path, "miss");
}

/// The read's path and hints as an entry's key; null when a hint is not a literal,
/// or names a change feed.
fn keyOf(arena: std.mem.Allocator, path: []const u8, hints: []const ast.Hint) !?[]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    try out.appendSlice(path);
    for (hints) |h| {
        if (std.mem.startsWith(u8, h.key, "changes")) return null;
        try out.append(0);
        try out.appendSlice(h.key);
        try out.append('=');
        switch (h.value) {
            .flag => {},
            .str => |s| {
                try out.append('s');
                try out.appendSlice(s);
            },
            .ident => |s| {
                try out.append('i');
                try out.appendSlice(s);
            },
            .int => |n| try out.writer().print("n{d}", .{n}),
            else => return null,
        }
    }
    return try out.toOwnedSlice();
}

/// The top-level columns the stages after read `rd` take, null for all of them.
fn needed(env: *Env, rd: ast.Read, hints: []const ast.Hint, after: []const ast.Stage) !?[]const []const u8 {
    const proj: ?[]const []const u8 = (try readProjection(env, rd, hints, after)) orelse
        if (rd.projected or rd.cols.len > 0) rd.cols else null;
    const p = proj orelse return null;
    if (driver.leftOut(p) != null) return null;
    var out = std.array_list.Managed([]const u8).init(env.arena);
    for (p) |name| {
        const top = name[0 .. std.mem.indexOfScalar(u8, name, '.') orelse name.len];
        if (!ast.nameIn(out.items, top)) try out.append(top);
    }
    return out.items;
}

/// Whether entry `e` holds every column `need` names that its source has.
fn covers(e: *const ScanCache.Entry, need: ?[]const []const u8) bool {
    const n = need orelse return e.table.schema.fields.len == e.file_cols.len;
    for (n) |name| {
        if (!ast.nameIn(e.file_cols, name)) continue;
        if (e.table.schema.indexOf(name) == null) return false;
    }
    return true;
}

/// The columns to read: `need` and those `held` already holds, or null for all.
fn widen(arena: std.mem.Allocator, held: ?types.Schema, need: ?[]const []const u8) !?[]const []const u8 {
    const n = need orelse return null;
    const h = held orelse return n;
    var out = std.array_list.Managed([]const u8).init(arena);
    for (h.fields) |f| try out.append(f.name);
    for (n) |name| if (!ast.nameIn(out.items, name)) try out.append(name);
    return out.items;
}

/// The version of the source at `path`, or null when the cache cannot tell one.
fn versionOf(env: *Env, path: []const u8, hints: []const ast.Hint) !?u64 {
    var h = std.hash.Wyhash.init(0);
    if (lake.isTablePath(path)) {
        const fr = (try resolveFolder(env, path, hints)) orelse return null;
        if (fr.table) |t| {
            h.update(t.root);
            h.update(t.label);
            for (t.layout.files) |f| {
                h.update(f.path);
                const size: u64 = f.size orelse 0;
                h.update(std.mem.asBytes(&size));
            }
            return h.final();
        }
        if (objstore.isUrl(path) or std.mem.indexOf(u8, path, "://") != null) return null;
        for (fr.files) |f| if (!try statInto(&h, f)) return null;
        return h.final();
    }
    if (std.mem.indexOf(u8, path, "://") != null) {
        if (!objstore.isUrl(path)) return null;
        const tag = (objstore.etagOf(env.arena, path) catch return null) orelse return null;
        h.update(path);
        h.update(tag);
        return h.final();
    }
    return if (try statInto(&h, path)) h.final() else null;
}

/// Adds local file `path`'s name, size, mtime and inode to `h`; false when it
/// cannot be read.
fn statInto(h: *std.hash.Wyhash, path: []const u8) !bool {
    const s = std.fs.cwd().statFile(path) catch return false;
    h.update(path);
    h.update(std.mem.asBytes(&s.size));
    h.update(std.mem.asBytes(&s.mtime));
    h.update(std.mem.asBytes(&s.inode));
    return true;
}

/// Read `st` run into a table of the cache's own: the columns `want` names among
/// `file_cols`, or all of them for null, as for a source whose columns are known
/// only once read; null when its rows pass the budget.
fn fill(env: *Env, opts: RunOptions, st: ast.Stage, want: ?[]const []const u8, file_cols: []const []const u8, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) !?*HeldTable {
    const cache = env.scan_cache.?;
    var items = std.array_list.Managed(ast.SelectItem).init(env.arena);
    if (want) |w| {
        for (file_cols) |c| if (ast.nameIn(w, c)) {
            const parts = try env.arena.dupe([]const u8, &.{c});
            try items.append(.{ .field = .{ .parts = parts } });
        };
        if (items.items.len == 0) return null;
    } else try items.append(.star);
    var rd = st.node.read;
    rd.cols = &.{};
    rd.projected = false;
    const stages = try env.arena.alloc(ast.Stage, 2);
    stages[0] = .{ .node = .{ .read = rd }, .hints = st.hints, .pos = st.pos };
    stages[1] = .{ .node = .{ .select = items.items }, .pos = st.pos };
    const t = try HeldTable.create(cache.gpa, "scan cache");
    errdefer t.destroy(cache.gpa);
    const a = t.arena.allocator();
    var ms = env_mod.MemSink{ .arena = a, .batches = std.array_list.Managed(Batch).init(a), .cap_bytes = cache.budget };
    env.scan_cache = null;
    defer env.scan_cache = cache;
    runInto(env, opts, stages, "scan cache", lanes_used, batch_arena, &ms) catch |e| {
        if (e != error.PastMemCap) return e;
        t.destroy(cache.gpa);
        return null;
    };
    try t.finish(ms.schema, ms.batches.items, null);
    return t;
}

/// Entry `e`'s rows as the read takes them, the columns `need` names (all for
/// null), under a name of the run's own; EXPLAIN ANALYZE names it as `outcome`.
fn hold(env: *Env, e: *const ScanCache.Entry, need: ?[]const []const u8, path: []const u8, outcome: []const u8) ![]const u8 {
    const t = e.table;
    const m = try view(env.arena, t.schema, t.batches, need);
    const name = try msgfmt.allocPrint(env.arena, "{s}{d}", .{ ref_prefix, env.scan_cache_seq });
    env.scan_cache_seq += 1;
    try env.materialized.put(env.arena, name, m);
    try env.scan_notes.put(env.arena, name, try msgfmt.allocPrint(env.arena, "scan cache {s}: {s} ({d} rows, {d} of {d} columns)", .{ outcome, path, t.rows, m.schema.fields.len, e.file_cols.len }));
    return name;
}

/// `batches` of `schema` cut to the columns `need` names, in their order there.
fn view(arena: std.mem.Allocator, schema: types.Schema, batches: []const Batch, need: ?[]const []const u8) !env_mod.Materialized {
    const n = need orelse return .{ .schema = schema, .batches = batches };
    var idx = std.array_list.Managed(usize).init(arena);
    for (schema.fields, 0..) |f, i| if (ast.nameIn(n, f.name)) try idx.append(i);
    if (idx.items.len == schema.fields.len) return .{ .schema = schema, .batches = batches };
    const fields = try arena.alloc(types.Schema.Field, idx.items.len);
    for (fields, idx.items) |*o, i| o.* = schema.fields[i];
    const sch = try arena.create(types.Schema);
    sch.* = .{ .fields = fields };
    const out = try arena.alloc(Batch, batches.len);
    for (out, batches) |*o, b| {
        const cols = try arena.alloc(column.Column, idx.items.len);
        for (cols, idx.items) |*c, i| c.* = b.columns[i];
        o.* = .{ .schema = sch, .columns = cols, .len = b.len };
    }
    return .{ .schema = sch.*, .batches = out };
}

/// What EXPLAIN ANALYZE names a reference to held rows of the cache, if it is one.
pub fn note(env: *const Env, name: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, name, ref_prefix)) return null;
    return env.scan_notes.get(name);
}

const testing = std.testing;

fn testEntry(c: *ScanCache, key: []const u8, version: u64, bytes: u64) !*ScanCache.Entry {
    const t = try HeldTable.create(c.gpa, key);
    t.bytes = bytes;
    return c.admit(key, version, &.{}, t, null);
}

test "scan cache: eviction takes the least recently used entry no running request reads" {
    var c = ScanCache.init(testing.allocator, 100);
    defer c.deinit();
    c.beginRequest();
    _ = try testEntry(&c, "a", 1, 40);
    _ = try testEntry(&c, "b", 1, 40);
    try testing.expectEqual(@as(u64, 80), c.bytes);
    _ = try testEntry(&c, "c", 1, 40);
    try testing.expectEqual(@as(u64, 120), c.bytes);
    try testing.expectEqual(@as(usize, 3), c.entries.items.len);
    c.beginRequest();
    try testing.expect(c.find("a", 1) == null);
    try testing.expectEqual(@as(u64, 80), c.bytes);
    c.touch(c.find("b", 1).?);
    _ = try testEntry(&c, "d", 1, 40);
    try testing.expect(c.find("c", 1) == null);
    try testing.expect(c.find("b", 1) != null);
    try testing.expect(c.find("d", 1) != null);
    try testing.expectEqual(@as(u64, 80), c.bytes);
}

test "scan cache: a newer version drops the old entry, once no running request reads it" {
    var c = ScanCache.init(testing.allocator, 1000);
    defer c.deinit();
    c.beginRequest();
    _ = try testEntry(&c, "a", 1, 10);
    try testing.expect(c.find("a", 2) == null);
    try testing.expectEqual(@as(usize, 1), c.entries.items.len);
    try testing.expect(c.find("a", 1) == null);
    c.beginRequest();
    try testing.expectEqual(@as(usize, 0), c.entries.items.len);
    try testing.expectEqual(@as(u64, 0), c.bytes);
    _ = try testEntry(&c, "b", 1, 10);
    c.beginRequest();
    try testing.expect(c.find("b", 2) == null);
    try testing.expectEqual(@as(usize, 0), c.entries.items.len);
}

test "scan cache: a key holds literal hints only, never a change feed" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const pos = ast.Pos{ .line = 1, .col = 1 };
    const k1 = (try keyOf(a, "t.csv", &.{.{ .key = "delimiter", .value = .{ .str = ";" }, .pos = pos }})).?;
    const k2 = (try keyOf(a, "t.csv", &.{.{ .key = "delimiter", .value = .{ .str = "," }, .pos = pos }})).?;
    try testing.expect(!std.mem.eql(u8, k1, k2));
    try testing.expect((try keyOf(a, "t.csv", &.{.{ .key = "header", .value = .later, .pos = pos }})) == null);
    try testing.expect((try keyOf(a, "lake/", &.{.{ .key = "changes_from", .value = .{ .int = 3 }, .pos = pos }})) == null);
}
