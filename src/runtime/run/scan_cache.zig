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
//! S3 or Azure object's ETag by a HEAD, or by the open of a Parquet one, a lake table's resolved snapshot (its label
//! and live files, resolved per statement as any read resolves it). An entry of an
//! older version is dropped when the read finds a newer one.
//!
//! Columns: a read asks for the columns the stages after it take. An entry holding
//! them, or more, serves the read a view of exactly those; one holding fewer is
//! replaced by a read of both sets, so one source keeps one entry.
//!
//! What is filled when: holding a source reads its columns whole, without the row
//! groups or table files the query's filters would skip. So a read whose filters skip
//! some is let past the cache, and read as before, until the reads let past add up to
//! one of the whole; the next one fills it. Sources read once by a few keys are then
//! never read whole, and one read often costs at most twice what holding it at once
//! would have. Only filters count: what a join's keys will skip is not known yet.
//!
//! Memory: entries share the budget and never spill. A Parquet file whose footer
//! shows that the columns cannot fit in the budget is read as before, with nothing
//! tried. Any other read is held only while its rows fit; one past it is abandoned
//! and read as before, and that version is not tried again. Admitting an entry evicts the least recently used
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
const connect = @import("../connect.zig");
const Bound = pqread.Bound;
const filterBounds = @import("../plan.zig").filterBounds;
const footerAnswers = @import("../plan.zig").footerAnswers;
const hoistFilters = @import("../pushdown.zig").hoistFilters;
const namedBindings = @import("output.zig").namedBindings;
const pqheld = @import("../connect/pqheld.zig");
const pqread = @import("../../format/parquet/read.zig");
const readProjection = @import("../plan.zig").readProjection;
const rightStagesFor = @import("../plan.zig").rightStagesFor;
const resolveFolder = @import("../connect/source.zig").resolveFolder;
const offlineSchema = @import("../analyze/targets.zig").offlineSchema;
const runInto = @import("output.zig").runInto;

pub const ScanCache = struct {
    gpa: std.mem.Allocator,
    budget: u64,
    bytes: u64 = 0,
    entries: std.ArrayListUnmanaged(*Entry) = .empty,
    /// What reads the cache did not hold told of their sources.
    seen: std.ArrayListUnmanaged(Seen) = .empty,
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

    const Seen = struct {
        key: []const u8,
        version: u64,
        /// Its rows did not fit in the budget.
        too_big: bool = false,
        /// The whole reads that those let past the cache add up to.
        read: f64 = 0,
    };

    pub fn init(gpa: std.mem.Allocator, budget: u64) ScanCache {
        return .{ .gpa = gpa, .budget = budget };
    }

    pub fn deinit(self: *ScanCache) void {
        self.clear();
        self.entries.deinit(self.gpa);
        self.seen.deinit(self.gpa);
    }

    /// Drops every entry, as a session's `reset` does.
    pub fn clear(self: *ScanCache) void {
        for (self.entries.items) |e| self.free(e);
        self.entries.clearRetainingCapacity();
        for (self.seen.items) |s| self.gpa.free(s.key);
        self.seen.clearRetainingCapacity();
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

    /// Whether an entry holds `key` at some version.
    fn holds(self: *const ScanCache, key: []const u8) bool {
        for (self.entries.items) |e| if (std.mem.eql(u8, e.key, key)) return true;
        return false;
    }

    fn tooBig(self: *const ScanCache, key: []const u8, version: u64) bool {
        for (self.seen.items) |s| if (s.version == version and std.mem.eql(u8, s.key, key)) return s.too_big;
        return false;
    }

    /// What is known of `key` at `version`, nothing yet for a version not met before.
    fn seenAt(self: *ScanCache, key: []const u8, version: u64) !*Seen {
        for (self.seen.items) |*s| if (std.mem.eql(u8, s.key, key)) {
            if (s.version != version) s.* = .{ .key = s.key, .version = version };
            return s;
        };
        const own = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(own);
        try self.seen.append(self.gpa, .{ .key = own, .version = version });
        return &self.seen.items[self.seen.items.len - 1];
    }

    /// Whether a read taking `share` of its columns' bytes goes past the cache; once
    /// those let past add up to one whole read, it does not.
    fn letPast(self: *ScanCache, key: []const u8, version: u64, share: f64) !bool {
        if (share >= 1) return false;
        const s = try self.seenAt(key, version);
        s.read += share;
        if (s.read < 1) return true;
        s.read = 0;
        return false;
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
/// A read the cache does not hold and whose file's footer answers the statement is left
/// alone, as it reads no row.
pub fn apply(env: *Env, opts: RunOptions, stages: []const ast.Stage, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, held: *std.array_list.Managed([]const u8), swapped: anytype) anyerror![]const ast.Stage {
    if (env.scan_cache == null) return stages;
    if (stages.len >= 3 and !try holdsHead(env, stages[0]) and try footerAnswers(env, stages[0 .. stages.len - 1])) return stages;
    return applyAt(env, opts, stages, lanes_used, batch_arena, held, swapped, .{ .stages = stages }, 0);
}

fn holdsHead(env: *Env, st: ast.Stage) !bool {
    if (st.node != .read or st.node.read.form != .path) return false;
    return env.scan_cache.?.holds((try keyOf(env.arena, st.node.read.form.path, st.hints)) orelse return false);
}

/// Where a read stands in its statement, for the filters that reach it: at the head
/// of `stages`, or of the binding `side` that they join.
const Around = struct { stages: []const ast.Stage, side: ?[]const u8 = null };

/// The filters on the read `at` places, wherever the statement wrote them, as the
/// bounds its row groups and files are skipped by.
fn boundsOn(env: *Env, at: Around) ![]const Bound {
    const stages = try placed(env, at);
    if (stages.len == 0 or stages[0].node != .read) return &.{};
    return filterBounds(env, stages[1..]);
}

/// The stages from the head `at` places on, each filter at the read or the join side
/// it holds for; none when the join of `at.side` is gone.
fn placed(env: *Env, at: Around) ![]const ast.Stage {
    const stages = try lowered(env, at.stages);
    const name = at.side orelse return stages;
    const j = for (stages) |st| {
        if (st.node == .join and std.mem.eql(u8, st.node.join.binding, name)) break st.node.join;
    } else return &.{};
    return rightStagesFor(env, j, null);
}

/// Where the head of a binding's `stages` stands when `at` places a reference to it:
/// ahead of the stages that follow the reference, unless the plan put the binding's
/// own in its place already. A binding of a window's stays a reference.
fn through(env: *Env, at: Around, stages: []const ast.Stage) !Around {
    const out = try placed(env, at);
    if (out.len == 0 or out[0].node != .ref) return .{ .stages = out };
    return .{ .stages = try std.mem.concat(env.arena, ast.Stage, &.{ stages, out[1..] }) };
}

/// `stages` with its parameters' values in its filters, each at the read or the join
/// side it holds for.
fn lowered(env: *Env, stages: []const ast.Stage) ![]const ast.Stage {
    const known = try analyze.knownFilters(env.arena, stages, env.params_expr);
    return (try hoistFilters(env.arena, env.gpa, known, try namedBindings(env), env.tables)) orelse known;
}

fn applyAt(env: *Env, opts: RunOptions, stages: []const ast.Stage, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, held: *std.array_list.Managed([]const u8), swapped: anytype, at: Around, depth: usize) anyerror![]const ast.Stage {
    if (stages.len == 0 or depth > 16) return stages;
    var out = stages;
    if (stages[0].node == .read) if (try serve(env, opts, stages[0], stages[1..], at, lanes_used, batch_arena)) |name| {
        try held.append(name);
        const copy = try env.arena.dupe(ast.Stage, stages);
        if (planned(stages[0].node.read)) {
            copy[0].node.read.held = name;
            copy[0].node.read.names = try namesOf(env.arena, env.materialized.get(name).?.schema);
        } else copy[0] = .{ .node = .{ .ref = name }, .pos = stages[0].pos };
        out = copy;
    };
    for (out) |st| switch (st.node) {
        .ref => |name| if (!env.materialized.contains(name)) if (env.bindings.get(name)) |b|
            try applyBinding(env, opts, name, lanes_used, batch_arena, held, swapped, try through(env, at, b.stages), depth),
        .join => |j| try applyBinding(env, opts, j.binding, lanes_used, batch_arena, held, swapped, .{ .stages = stages, .side = j.binding }, depth),
        else => {},
    };
    return out;
}

/// Whether a read is one the lanes take from its file, whose plan its held rows then
/// keep (`ast.Read.held`): which side of a join is held, what runs into memory first and
/// what filters a join's keys make are all chosen for a file, and over rows bound to a
/// name the joins ran as written. Any other read becomes a reference to its rows.
fn planned(rd: ast.Read) bool {
    return connect.isParquetFileRead(rd) or connect.isFolderRead(rd) or connect.isLocalCsvRead(rd);
}

/// The rows of read `rd` that are in memory already, cut to the columns `project` names
/// (all for null); null for a read that is to be opened.
pub fn heldRows(env: *Env, rd: ast.Read, project: ?[]const []const u8) !?env_mod.Materialized {
    const m = env.materialized.get(rd.held orelse return null) orelse return null;
    const p = project orelse return m;
    const tops = try env.arena.alloc([]const u8, p.len);
    for (tops, p) |*t, name| t.* = topOf(name);
    return try view(env.arena, m.schema, m.batches, tops);
}

fn namesOf(arena: std.mem.Allocator, sch: types.Schema) ![]const []const u8 {
    const out = try arena.alloc([]const u8, sch.fields.len);
    for (out, sch.fields) |*o, f| o.* = f.name;
    return out;
}

/// The top-level column a dotted name is in.
fn topOf(name: []const u8) []const u8 {
    return name[0 .. std.mem.indexOfScalar(u8, name, '.') orelse name.len];
}

fn applyBinding(env: *Env, opts: RunOptions, name: []const u8, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, held: *std.array_list.Managed([]const u8), swapped: anytype, at: Around, depth: usize) anyerror!void {
    if (env.materialized.contains(name)) return;
    const b = env.bindings.getPtr(name) orelse return;
    for (swapped.items) |s| if (std.mem.eql(u8, s.name, name)) return;
    const was = b.*;
    const now = try applyAt(env, opts, was.stages, lanes_used, batch_arena, held, swapped, at, depth + 1);
    if (now.ptr == was.stages.ptr) return;
    try swapped.append(.{ .name = name, .was = was });
    env.bindings.getPtr(name).?.stages = now;
}

/// The name of held rows serving read `st`, which the stages `after` follow, or
/// null when it is read as before.
fn serve(env: *Env, opts: RunOptions, st: ast.Stage, after: []const ast.Stage, at: Around, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator) anyerror!?[]const u8 {
    const cache = env.scan_cache.?;
    const rd = st.node.read;
    if (!std.mem.eql(u8, rd.connector, "csv") or rd.form != .path) return null;
    if (rd.where.len > 0 or rd.shape != null or rd.held != null) return null;
    const key = (try keyOf(env.arena, rd.form.path, st.hints)) orelse return null;
    const need = try needed(env, rd, st.hints, after);
    if (need) |n| if (n.len == 0) return null;
    const version = (try versionOf(env, rd.form.path, st.hints, cache.holds(key))) orelse return null;
    if (cache.tooBig(key, version)) return null;
    const found = cache.find(key, version);
    if (found) |e| if (covers(e, need)) {
        cache.touch(e);
        cache.hits += 1;
        return try hold(env, e, need, rd.form.path, "hit");
    };
    const look = try lookAt(env, rd, st.hints, need, if (found) |e| e.table.schema else null, at);
    if (look.held - look.held / 8 > cache.budget) return null;
    if (try cache.letPast(key, version, look.share)) return null;
    const sch = look.schema;
    const want = look.want;
    var file_cols = std.array_list.Managed([]const u8).init(env.arena);
    if (sch) |s| for (s.fields) |f| try file_cols.append(f.name);
    const t = (try fill(env, opts, st, want, file_cols.items, lanes_used, batch_arena)) orelse {
        (try cache.seenAt(key, version)).too_big = true;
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
        const top = topOf(name);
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

/// What is known of a source before any of it is read.
const Look = struct {
    /// Its columns, null when only a read tells them.
    schema: ?types.Schema,
    /// The columns holding it would read, null for all.
    want: ?[]const []const u8 = null,
    /// About the least memory those would take: a text column's data as its pages hold
    /// it, which a dictionary of nearly as many values as rows can pass by a little.
    held: u64 = 0,
    /// The part the query reads of the bytes of the columns it takes, its filters
    /// skipping the rest.
    share: f64 = 1,
};

/// Looks at the source of `rd`, whose columns `need` the query takes and `held` an
/// entry has: at a Parquet file's footer, which its read then goes on from
/// (`connect/pqheld.zig`), or at a table's log.
fn lookAt(env: *Env, rd: ast.Read, hints: []const ast.Hint, need: ?[]const []const u8, held: ?types.Schema, at: Around) !Look {
    const path = rd.form.path;
    if (!lake.isTablePath(path) and pqread.Reader.isPath(path)) {
        const r = pqheld.open(env, path, null) catch return .{ .schema = null };
        defer if (!pqheld.giveBack(env, r)) r.close();
        var out = Look{ .schema = r.schema, .want = try widen(env.arena, held, need) };
        const bounds = try boundsOn(env, at);
        var whole: u64 = 0;
        var part: u64 = 0;
        for (r.md.row_groups) |g| {
            const reads = pqread.groupMayMatch(r.md.schema, r.leaves, g, bounds);
            for (r.schema.fields, r.outputs) |f, *o| {
                if (out.want) |w| if (!ast.nameIn(w, f.name)) continue;
                const taken = if (need) |n| ast.nameIn(n, f.name) else true;
                const leaves: []const usize = switch (o.*) {
                    .leaf => |*i| i[0..1],
                    .nested => |n| n.leaves,
                };
                var plain: u64 = 0;
                for (leaves) |i| {
                    const at_chunk = r.leaves[i].chunk_idx;
                    const meta = (if (at_chunk < g.columns.len) g.columns[at_chunk].meta else null) orelse continue;
                    const size = std.math.cast(u64, meta.total_compressed_size) orelse 0;
                    if (taken) whole +|= size;
                    if (taken and reads) part +|= size;
                    plain +|= std.math.cast(u64, meta.total_uncompressed_size) orelse 0;
                }
                out.held +|= leastHeld(f.ty.kind, std.math.cast(u64, g.num_rows) orelse 0, plain);
            }
        }
        out.share = shareOf(part, whole);
        return out;
    }
    const sch = offlineSchema(env.arena, rd, hints, env.tables) orelse return .{ .schema = null };
    var out = Look{ .schema = sch, .want = try widen(env.arena, held, need) };
    const t = ((try resolveFolder(env, path, hints)) orelse return out).table orelse return out;
    const bounds = try boundsOn(env, at);
    var whole: u64 = 0;
    var part: u64 = 0;
    for (t.layout.files, 0..) |f, k| {
        const size = f.size orelse return out;
        whole +|= size;
        if (!t.layout.pruned(k, bounds)) part +|= size;
    }
    out.share = shareOf(part, whole);
    return out;
}

fn shareOf(part: u64, whole: u64) f64 {
    if (whole == 0) return 1;
    return @as(f64, @floatFromInt(part)) / @as(f64, @floatFromInt(whole));
}

/// The least memory `rows` values of a `kind` column take, `plain` the bytes of its
/// uncompressed pages; nothing is counted for a nested one.
fn leastHeld(kind: types.TypeKind, rows: u64, plain: u64) u64 {
    return switch (column.storageOf(kind)) {
        .b => rows,
        .i32 => rows *| 4,
        .i64, .f64, .dec, .d64 => rows *| 8,
        .bytes => @max(rows *| 4, plain),
        .nested => 0,
    };
}

/// The version of the source at `path`, or null when the cache cannot tell one. A
/// Parquet object none of whose versions is `held` will be read whatever its ETag, so
/// that is taken from its open.
fn versionOf(env: *Env, path: []const u8, hints: []const ast.Hint, held: bool) !?u64 {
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
        const opened = pqheld.etag(env, path, !held);
        if (pqheld.failed(env, path)) return null;
        const tag = opened orelse (objstore.etagOf(env.arena, path) catch return null) orelse return null;
        h.update(path);
        h.update(objstore.bareTag(tag));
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

test "scan cache: reads a filter narrows go past until they add up to a whole one, counted anew for a newer version" {
    var c = ScanCache.init(testing.allocator, 100);
    defer c.deinit();
    try testing.expect(!try c.letPast("a", 1, 1));
    for (0..3) |_| try testing.expect(try c.letPast("a", 1, 0.25));
    try testing.expect(try c.letPast("b", 1, 0.5));
    try testing.expect(!try c.letPast("a", 1, 0.25));
    try testing.expect(try c.letPast("a", 1, 0.75));
    try testing.expect(try c.letPast("a", 2, 0.75));
    try testing.expect(!try c.letPast("a", 2, 0.75));
    for (0..9) |_| try testing.expect(try c.letPast("a", 2, 0));
    (try c.seenAt("a", 2)).too_big = true;
    try testing.expect(c.tooBig("a", 2) and !c.tooBig("a", 3) and !c.tooBig("b", 1));
}

test "scan cache: the least a column takes held is its rows' width, or for text what its pages hold" {
    try testing.expectEqual(@as(u64, 800), leastHeld(.int, 100, 5));
    try testing.expectEqual(@as(u64, 400), leastHeld(.date, 100, 5000));
    try testing.expectEqual(@as(u64, 100), leastHeld(.bool, 100, 13));
    try testing.expectEqual(@as(u64, 400), leastHeld(.string, 100, 13));
    try testing.expectEqual(@as(u64, 5000), leastHeld(.string, 100, 5000));
    try testing.expectEqual(@as(u64, 0), leastHeld(.array, 100, 5000));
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
