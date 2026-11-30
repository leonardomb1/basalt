//! What database catalogs answered about tables, kept so a plan asks each question
//! once: a table's column facts (`facts.zig`), its row statistic (`plan/estimate.zig`),
//! the columns a zero-row read of all of it returns, the key and size a read cut
//! across lanes is planned on (`sql_read.planSplit`), and each zero-row probe's
//! columns by the probe's SQL, a table's or a query's (`sql_read.probedSchema`).
//!
//! A plain `basalt run` keeps one cache for the run and forgets it as the run ends. The
//! kernel and the REPL hand every run of their session the same cache, so a query run
//! again asks nothing: an answer an earlier run got is used while it is younger than
//! `ttl_ms` (5 minutes, the kernel's `--catalog-ttl`), and one made of a failure (a
//! catalog that could not be asked, a zero-row read refused) lasts only the run that met
//! it. Within a run an answer is kept however old, as before. Answers are keyed by the
//! server, database and login they came from (`serverKey`), then the table or the
//! probe's SQL, so two connection names on one database share them and a connection
//! declared anew against another server does not.
//!
//! Dropping: `reset` forgets everything (`clear`); a statement that may change a
//! server's tables (a LOAD or DML into one of its tables, `execute_on`, a `conn.query('...')`
//! read) drops every answer of that server as it ends (`Env.endStatement`); a statement
//! that fails after using answers an earlier run got drops their servers' answers, so
//! running it again asks afresh. An answer still being asked when its server's are
//! dropped is not kept: its asker uses it and the next asker asks again (`Table.gen`).
//! The memory a dropped answer used is freed only once no run is using the cache, as a
//! plan may still hold it.
//!
//! A cached zero-row read is checked against what the read returns when it opens
//! (`sql_read.checkRead`): a column the read returns of another type than cached,
//! missing from the cached columns, or a `*` read returning another set of columns
//! fails the statement, saying the table changed, and drops the server's answers, so
//! a stale schema never types rows silently; a pushed-down join's read is checked
//! against its plan as it opens (`source.shapedSource`) and drops them the same way.
//! A column's collation kept among its facts is not checked: one changed by another
//! session counts once its answer is older than `ttl_ms`.
//!
//! Each answer is asked outside the lock: the first asker claims it, askers of the same
//! answer wait for it, others go ahead, and a failed asking gives the claim up for the
//! next waiter. `prefetch.zig` claims a statement's answers up front and asks them on
//! threads of its own while the planner waits where it needs one.

const std = @import("std");
const Env = @import("../env.zig").Env;
const DbConfig = @import("../env.zig").DbConfig;
const SqlConnInfo = @import("../connect.zig").SqlConnInfo;
const ast = @import("../../lang/ast.zig");
const Facts = @import("../pushdown.zig").Facts;
const msgfmt = @import("../../base/msgfmt.zig");
const op = @import("../../exec/op.zig");
const resolveDbConfig = @import("dbconfig.zig").resolveDbConfig;
const sql = @import("../../db/sql.zig");
const split = @import("split.zig");
const sqlConnInfo = @import("../connect.zig").sqlConnInfo;
const types = @import("../../lang/types.zig");

pub const default_ttl_ms: i64 = 5 * std.time.ms_per_min;

/// A table's answers: its column facts, its row statistic, the columns a zero-row
/// read of all of it returns, and, for a read cut across lanes, its key to cut by
/// (`split.introspectKey`) and its size in pages (`split.tablePages`).
pub const Part = enum { facts, rows, columns, key, pages };

pub fn ValueOf(comptime part: Part) type {
    return switch (part) {
        .facts => *const Facts,
        .rows => ?u64,
        .columns => types.Schema,
        .key => ?split.KeyInfo,
        .pages => ?split.Pages,
    };
}

const State = enum { absent, pending, ready, failed };

fn Slot(comptime V: type) type {
    return struct {
        state: State = .absent,
        value: V = undefined,
        arena: ?*std.heap.ArenaAllocator = null,
        at_ms: i64 = 0,
        run: u64 = 0,
        keep: bool = true,
    };
}

/// One table's answers. `gen` counts the times they were dropped, so an answer asked
/// before a drop is not kept after it.
pub const Table = struct {
    gen: u64 = 0,
    facts: Slot(*const Facts) = .{},
    rows: Slot(?u64) = .{},
    columns: Slot(types.Schema) = .{},
    key: Slot(?split.KeyInfo) = .{},
    pages: Slot(?split.Pages) = .{},
};

const Probe = struct { schema: types.Schema, arena: *std.heap.ArenaAllocator, at_ms: i64, run: u64 };

/// An answer, and how long ago an earlier run got it when one did.
pub fn Got(comptime V: type) type {
    return struct { value: V, age_ms: ?i64 = null };
}

/// What asking hands back: `keep` false for an answer made of a failure.
pub fn Answer(comptime V: type) type {
    return struct { value: V, keep: bool = true };
}

/// A table's answers as they stood when a caller claimed one of them or set out to
/// ask: what it publishes or offers is kept only while they stand so.
pub const Claim = struct { table: *Table, gen: u64 };

pub const CatalogCache = struct {
    gpa: std.mem.Allocator,
    mu: std.Thread.Mutex = .{},
    settled: std.Thread.Condition = .{},
    tables: std.StringHashMapUnmanaged(*Table) = .{},
    probes: std.StringHashMapUnmanaged(Probe) = .{},
    retired: std.ArrayListUnmanaged(*std.heap.ArenaAllocator) = .empty,
    active: usize = 0,
    seq: u64 = 0,
    ttl_ms: i64 = default_ttl_ms,
    clock: *const fn () i64 = wallMs,

    pub fn init(gpa: std.mem.Allocator) CatalogCache {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *CatalogCache) void {
        self.freeAll();
        self.tables.deinit(self.gpa);
        self.probes.deinit(self.gpa);
        self.retired.deinit(self.gpa);
    }

    /// A run starts using the cache; its id tells its own answers from earlier runs'.
    pub fn beginRun(self: *CatalogCache) u64 {
        self.mu.lock();
        defer self.mu.unlock();
        self.active += 1;
        self.seq += 1;
        return self.seq;
    }

    /// A run is done: the answers made of its failures go (every answer, with no
    /// `ttl_ms` to keep them for), and with no run left using the cache, the memory of
    /// dropped answers is freed.
    pub fn endRun(self: *CatalogCache) void {
        self.mu.lock();
        defer self.mu.unlock();
        var it = self.tables.valueIterator();
        while (it.next()) |t| inline for (comptime std.meta.fieldNames(Part)) |f| {
            const s = &@field(t.*, f);
            if (s.state != .pending and s.state != .absent and (s.state == .failed or !s.keep or self.ttl_ms <= 0)) self.clearSlot(s);
        };
        if (self.ttl_ms <= 0) self.dropProbes("");
        self.active -|= 1;
        if (self.active == 0) self.freeRetired();
    }

    /// Forgets every answer, as a session's `reset` does.
    pub fn clear(self: *CatalogCache) void {
        self.mu.lock();
        defer self.mu.unlock();
        if (self.active == 0) self.freeAll() else self.dropLocked("");
    }

    /// Drops every answer of server `server` (`serverKey`).
    pub fn dropServer(self: *CatalogCache, server: []const u8) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.dropLocked(server);
    }

    fn dropLocked(self: *CatalogCache, server: []const u8) void {
        var it = self.tables.iterator();
        while (it.next()) |e| {
            if (!ofServer(e.key_ptr.*, server)) continue;
            const t = e.value_ptr.*;
            t.gen += 1;
            inline for (comptime std.meta.fieldNames(Part)) |f| {
                const s = &@field(t, f);
                if (s.state != .pending) self.clearSlot(s);
            }
        }
        self.dropProbes(server);
        self.settled.broadcast();
    }

    fn dropProbes(self: *CatalogCache, server: []const u8) void {
        while (true) {
            var it = self.probes.iterator();
            const hit = while (it.next()) |e| {
                if (ofServer(e.key_ptr.*, server)) break e;
            } else return;
            const key = hit.key_ptr.*;
            self.retire(hit.value_ptr.arena);
            _ = self.probes.remove(key);
            self.gpa.free(key);
        }
    }

    /// Claims `part` of table `key` for the caller to ask: null when it is answered
    /// for run `run` or another caller is asking it.
    pub fn claim(self: *CatalogCache, comptime part: Part, key: []const u8, run: u64) !?Claim {
        self.mu.lock();
        defer self.mu.unlock();
        const t = try self.tableLocked(key);
        const s = &@field(t, @tagName(part));
        switch (s.state) {
            .pending => return null,
            .ready, .failed => {
                if (self.fresh(s, run)) return null;
                self.clearSlot(s);
            },
            .absent => {},
        }
        s.state = .pending;
        return .{ .table = t, .gen = t.gen };
    }

    /// Table `key`'s answers as they stand, for answers asked without a claim (`offer`).
    pub fn pin(self: *CatalogCache, key: []const u8) !Claim {
        self.mu.lock();
        defer self.mu.unlock();
        const t = try self.tableLocked(key);
        return .{ .table = t, .gen = t.gen };
    }

    /// The answer to claim `c`: `value`, its memory in `arena` (null for none).
    pub fn publish(self: *CatalogCache, comptime part: Part, c: Claim, value: ValueOf(part), arena: ?*std.heap.ArenaAllocator, keep: bool, run: u64) void {
        self.mu.lock();
        defer self.mu.unlock();
        defer self.settled.broadcast();
        const s = &@field(c.table, @tagName(part));
        if (c.table.gen != c.gen) {
            if (arena) |ar| self.retire(ar);
            s.state = .absent;
            return;
        }
        s.* = .{ .state = .ready, .value = value, .arena = arena, .at_ms = self.clock(), .run = run, .keep = keep };
    }

    /// Claim `c` could not be answered: askers of it in run `run` do without.
    pub fn fail(self: *CatalogCache, comptime part: Part, c: Claim, run: u64) void {
        self.mu.lock();
        defer self.mu.unlock();
        defer self.settled.broadcast();
        const s = &@field(c.table, @tagName(part));
        s.* = .{ .state = if (c.table.gen == c.gen) .failed else .absent, .run = run, .keep = false };
    }

    /// Claim `c` is given up: the next asker asks.
    pub fn withdraw(self: *CatalogCache, comptime part: Part, c: Claim) void {
        self.mu.lock();
        defer self.mu.unlock();
        defer self.settled.broadcast();
        @field(c.table, @tagName(part)).state = .absent;
    }

    /// An answer asked beside a claimed one, kept when nothing holds its place.
    pub fn offer(self: *CatalogCache, comptime part: Part, c: Claim, value: ValueOf(part), arena: ?*std.heap.ArenaAllocator, keep: bool, run: u64) void {
        self.mu.lock();
        defer self.mu.unlock();
        const s = &@field(c.table, @tagName(part));
        const open = c.table.gen == c.gen and switch (s.state) {
            .absent => true,
            .pending => false,
            .ready, .failed => !self.fresh(s, run),
        };
        if (!open) {
            if (arena) |ar| self.retire(ar);
            return;
        }
        self.clearSlot(s);
        s.* = .{ .state = .ready, .value = value, .arena = arena, .at_ms = self.clock(), .run = run, .keep = keep };
        self.settled.broadcast();
    }

    /// `part` of table `key`: kept, being asked by another caller (waited for), or
    /// asked now with `compute(ctx, arena, claim)`, whose answer lives in `arena`.
    pub fn get(self: *CatalogCache, comptime part: Part, key: []const u8, run: u64, ctx: anytype, comptime compute: anytype) !Got(ValueOf(part)) {
        const c = blk: {
            self.mu.lock();
            defer self.mu.unlock();
            const t = try self.tableLocked(key);
            const s = &@field(t, @tagName(part));
            while (true) switch (s.state) {
                .pending => self.settled.wait(&self.mu),
                .ready => {
                    if (self.fresh(s, run)) return .{ .value = s.value, .age_ms = self.age(s, run) };
                    self.clearSlot(s);
                },
                .failed => {
                    if (self.fresh(s, run)) return error.CatalogUnanswered;
                    self.clearSlot(s);
                },
                .absent => break,
            };
            s.state = .pending;
            break :blk Claim{ .table = t, .gen = t.gen };
        };
        const arena = self.gpa.create(std.heap.ArenaAllocator) catch |e| {
            self.withdraw(part, c);
            return e;
        };
        arena.* = std.heap.ArenaAllocator.init(self.gpa);
        const ans: Answer(ValueOf(part)) = compute(ctx, arena.allocator(), c) catch |e| {
            arena.deinit();
            self.gpa.destroy(arena);
            self.withdraw(part, c);
            return e;
        };
        self.publish(part, c, ans.value, arena, ans.keep, run);
        return .{ .value = ans.value };
    }

    /// Table `key`'s columns from a zero-row read of all of it, waited for while one is
    /// being asked when `wait`; null when none is kept for run `run`.
    pub fn columns(self: *CatalogCache, key: []const u8, run: u64, wait: bool) ?Got(types.Schema) {
        self.mu.lock();
        defer self.mu.unlock();
        const t = self.tables.get(key) orelse return null;
        while (wait and t.columns.state == .pending) self.settled.wait(&self.mu);
        const s = &t.columns;
        if (s.state != .ready or !self.fresh(s, run)) return null;
        return .{ .value = s.value, .age_ms = self.age(s, run) };
    }

    /// The columns zero-row probe `key` (its server and SQL) returned, when kept.
    pub fn probe(self: *CatalogCache, key: []const u8, run: u64) ?Got(types.Schema) {
        self.mu.lock();
        defer self.mu.unlock();
        const p = self.probes.getPtr(key) orelse return null;
        if (p.run != run and self.clock() - p.at_ms >= self.ttl_ms) return null;
        return .{ .value = p.schema, .age_ms = if (p.run == run) null else self.clock() - p.at_ms };
    }

    /// Keeps what probe `key` returned, in memory of the cache's own.
    pub fn keepProbe(self: *CatalogCache, key: []const u8, schema: types.Schema, run: u64) !void {
        const arena = try self.gpa.create(std.heap.ArenaAllocator);
        arena.* = std.heap.ArenaAllocator.init(self.gpa);
        errdefer {
            arena.deinit();
            self.gpa.destroy(arena);
        }
        const kept = try dupeSchema(arena.allocator(), schema);
        self.mu.lock();
        defer self.mu.unlock();
        const gop = try self.probes.getOrPut(self.gpa, key);
        if (gop.found_existing) {
            self.retire(gop.value_ptr.arena);
        } else {
            gop.key_ptr.* = self.gpa.dupe(u8, key) catch |e| {
                _ = self.probes.remove(key);
                return e;
            };
        }
        gop.value_ptr.* = .{ .schema = kept, .arena = arena, .at_ms = self.clock(), .run = run };
    }

    /// The table of `key`, made empty when there is none. Caller holds `mu`.
    fn tableLocked(self: *CatalogCache, key: []const u8) !*Table {
        if (self.tables.get(key)) |t| return t;
        const owned = try self.gpa.dupe(u8, key);
        errdefer self.gpa.free(owned);
        const t = try self.gpa.create(Table);
        errdefer self.gpa.destroy(t);
        t.* = .{};
        try self.tables.put(self.gpa, owned, t);
        return t;
    }

    fn fresh(self: *CatalogCache, s: anytype, run: u64) bool {
        if (s.run == run) return true;
        return s.state == .ready and s.keep and self.clock() - s.at_ms < self.ttl_ms;
    }

    fn age(self: *CatalogCache, s: anytype, run: u64) ?i64 {
        return if (s.run == run) null else self.clock() - s.at_ms;
    }

    fn clearSlot(self: *CatalogCache, s: anytype) void {
        if (s.arena) |ar| self.retire(ar);
        s.* = .{};
    }

    fn retire(self: *CatalogCache, arena: *std.heap.ArenaAllocator) void {
        if (self.active == 0) {
            arena.deinit();
            self.gpa.destroy(arena);
            return;
        }
        self.retired.append(self.gpa, arena) catch {};
    }

    fn freeRetired(self: *CatalogCache) void {
        for (self.retired.items) |ar| {
            ar.deinit();
            self.gpa.destroy(ar);
        }
        self.retired.clearRetainingCapacity();
    }

    fn freeAll(self: *CatalogCache) void {
        var it = self.tables.iterator();
        while (it.next()) |e| {
            inline for (comptime std.meta.fieldNames(Part)) |f| if (@field(e.value_ptr.*, f).arena) |ar| {
                ar.deinit();
                self.gpa.destroy(ar);
            };
            self.gpa.destroy(e.value_ptr.*);
            self.gpa.free(e.key_ptr.*);
        }
        self.tables.clearRetainingCapacity();
        var pit = self.probes.iterator();
        while (pit.next()) |e| {
            e.value_ptr.arena.deinit();
            self.gpa.destroy(e.value_ptr.arena);
            self.gpa.free(e.key_ptr.*);
        }
        self.probes.clearRetainingCapacity();
        self.freeRetired();
    }
};

fn wallMs() i64 {
    return std.time.milliTimestamp();
}

/// Whether cache key `key` is one of server `server`'s; every key is one of "".
fn ofServer(key: []const u8, server: []const u8) bool {
    if (server.len == 0) return true;
    return key.len > server.len and std.mem.startsWith(u8, key, server) and key[server.len] == 0;
}

/// A schema with its names and types copied into `a`.
pub fn dupeSchema(a: std.mem.Allocator, s: types.Schema) !types.Schema {
    const fields = try a.alloc(types.Schema.Field, s.fields.len);
    for (s.fields, fields) |f, *o| o.* = .{ .name = try a.dupe(u8, f.name), .ty = try f.ty.dupe(a) };
    return .{ .fields = fields };
}

/// What a zero-row read of `cols` returns, from what one of all the table's columns
/// (`all`) returned: each named column as `all` has it, spelled exactly so, as a read
/// of one column returns what a read of all returns of it. Null when one is not there
/// as spelled, for a probe of its own to tell. No column named is all of them.
pub fn projected(arena: std.mem.Allocator, all: types.Schema, cols: []const []const u8) !?types.Schema {
    if (cols.len == 0) return try dupeSchema(arena, all);
    const fields = try arena.alloc(types.Schema.Field, cols.len);
    for (cols, fields) |c, *o| {
        const i = all.indexOf(c) orelse return null;
        o.* = .{ .name = try arena.dupe(u8, all.fields[i].name), .ty = try all.fields[i].ty.dupe(arena) };
    }
    return .{ .fields = fields };
}

fn sameType(a: types.Type, b: types.Type) bool {
    return a.kind == b.kind and a.nullable == b.nullable and a.unknown == b.unknown and a.precision == b.precision and a.scale == b.scale;
}

/// Why a read's columns (`got`) are not what was cached of its table: null when each
/// is as `want` (a whole table's columns, or the probe of the same columns when
/// `exact`) says. A read of every column (`star`) must return exactly the cached ones;
/// a read of some must find each, by name or else in any case, of the same type.
pub fn mismatch(arena: std.mem.Allocator, got: types.Schema, want: types.Schema, star: bool, exact: bool) !?[]const u8 {
    if ((star or exact) and got.fields.len != want.fields.len)
        return try msgfmt.allocPrint(arena, "it returns {d} columns where {d} were cached", .{ got.fields.len, want.fields.len });
    for (got.fields, 0..) |g, i| {
        const w = if (star or exact) want.fields[i] else blk: {
            if (want.indexOf(g.name)) |k| break :blk want.fields[k];
            for (want.fields) |f| if (std.ascii.eqlIgnoreCase(f.name, g.name)) break :blk f;
            return try msgfmt.allocPrint(arena, "its column `{s}` was not among the cached ones", .{g.name});
        };
        if (!std.ascii.eqlIgnoreCase(w.name, g.name))
            return try msgfmt.allocPrint(arena, "its column {d} is `{s}` where `{s}` was cached", .{ i + 1, g.name, w.name });
        if (!sameType(g.ty, w.ty))
            return try msgfmt.allocPrint(arena, "its column `{s}` is {s} where {s} was cached", .{ g.name, @tagName(g.ty.kind), @tagName(w.ty.kind) });
    }
    return null;
}

/// The server, database and login answers are kept under, for a database connection.
pub fn serverKey(arena: std.mem.Allocator, dialect: sql.Dialect, cfg: DbConfig) ![]const u8 {
    return msgfmt.allocPrint(arena, "{s}\x1f{s}\x1f{d}\x1f{s}\x1f{s}", .{ @tagName(dialect), cfg.host, cfg.port, cfg.database, cfg.user });
}

/// A database connection as the cache knows it: its server key, and what asking it takes.
pub const Server = struct { key: []const u8, conn: ast.Connection, info: SqlConnInfo, cfg: DbConfig };

/// Connection `connector` as the cache knows it; null for one that is not a
/// database's or whose settings do not resolve (its read then fails on them itself).
pub fn serverOf(env: *Env, connector: []const u8) ?Server {
    const conn = env.connections.get(connector) orelse return null;
    const info = sqlConnInfo(conn) orelse return null;
    const saved = env.diag.*;
    defer env.diag.* = saved;
    const cfg = resolveDbConfig(env, conn, info.port) catch return null;
    return .{ .key = serverKey(env.arena, info.dialect, cfg) catch return null, .conn = conn, .info = info, .cfg = cfg };
}

/// Table `parts` of a connection as the cache keys it: `name` as a report shows it.
pub const TableKey = struct { server: Server, key: []const u8, name: []const u8 };

pub fn tableKey(env: *Env, connector: []const u8, parts: []const []const u8) ?TableKey {
    const server = serverOf(env, connector) orelse return null;
    const name = std.mem.join(env.arena, ".", parts) catch return null;
    const key = std.mem.concat(env.arena, u8, &.{ server.key, "\x00", name }) catch return null;
    return .{ .server = server, .key = key, .name = name };
}

/// The key of zero-row probe `text` on `server`.
pub fn probeKey(arena: std.mem.Allocator, server: Server, text: []const u8) ![]const u8 {
    return std.mem.concat(arena, u8, &.{ server.key, "\x00\x00", text });
}

/// Statement-end bookkeeping: what it marked as changed (`dirty`) is dropped.
pub fn endStatement(env: *Env) void {
    const cache = env.catalog_cache orelse {
        env.catalog_dirty = .empty;
        env.catalog_used = .empty;
        env.catalog_notes = .empty;
        return;
    };
    for (env.catalog_dirty.items) |server| cache.dropServer(server);
    env.catalog_dirty = .empty;
    env.catalog_used = .empty;
    env.catalog_notes = .empty;
}

/// Drops every answer kept for connection `connector`'s server, now.
pub fn dropKept(env: *Env, connector: []const u8) void {
    const cache = env.catalog_cache orelse return;
    const server = serverOf(env, connector) orelse return;
    cache.dropServer(server.key);
}

/// The statement may change connection `connector`'s tables: its server's answers go
/// as it ends.
pub fn markChanged(env: *Env, connector: []const u8) void {
    const server = serverOf(env, connector) orelse return;
    for (env.catalog_dirty.items) |s| if (std.mem.eql(u8, s, server.key)) return;
    env.catalog_dirty.append(env.arena, server.key) catch {};
}

/// The running statement failed: the servers whose answers an earlier run got and it
/// used are dropped now, as one of them may be why.
pub fn statementFailed(env: *Env) void {
    const cache = env.catalog_cache orelse return;
    for (env.catalog_used.items) |server| cache.dropServer(server);
    env.catalog_used = .empty;
}

/// A note in `EXPLAIN ANALYZE` of what a statement took from the session cache rather
/// than ask: one node per table or probe, naming the answers.
pub const Note = struct { name: []const u8, prof: *const anyopaque, req: *op.Request, parts: u8 = 0, age_ms: i64 = 0 };

const part_words = [_][]const u8{ "column facts", "row count", "columns", "split key", "size in pages" };

/// The statement used `part` of `name` on `server`, which a run `age_ms` ago got.
pub fn noteCached(env: *Env, server: []const u8, name: []const u8, part: Part, age_ms: i64) !void {
    var used = false;
    for (env.catalog_used.items) |s| used = used or std.mem.eql(u8, s, server);
    if (!used) try env.catalog_used.append(env.arena, server);
    const p = env.profile orelse return;
    const dialect = server[0 .. std.mem.indexOfScalar(u8, server, 0x1f) orelse server.len];
    const shown = try msgfmt.allocPrint(env.arena, "{s} {s}", .{ dialect, name });
    const note = for (env.catalog_notes.items) |*n| {
        if (n.prof == @as(*const anyopaque, p) and std.mem.eql(u8, n.name, shown)) break n;
    } else blk: {
        const r = try p.request(.cached, shown, shown);
        try env.catalog_notes.append(env.arena, .{ .name = shown, .prof = p, .req = r });
        break :blk &env.catalog_notes.items[env.catalog_notes.items.len - 1];
    };
    note.parts |= @as(u8, 1) << @intFromEnum(part);
    note.age_ms = @max(note.age_ms, age_ms);
    var words = std.array_list.Managed([]const u8).init(env.arena);
    for (part_words, 0..) |w, i| if (note.parts & (@as(u8, 1) << @intCast(i)) != 0) try words.append(w);
    const text = try msgfmt.allocPrint(env.arena, "{s}: {s} from the session cache, asked {d}.{d} s ago", .{ shown, try std.mem.join(env.arena, ", ", words.items), @divTrunc(note.age_ms, 1000), @divTrunc(@rem(note.age_ms, 1000), 100) });
    try p.relabel(note.req, text, words.items.len);
}

const testing = std.testing;

const Fake = struct {
    var now: i64 = 1000;
    fn clock() i64 {
        return now;
    }
};

const Count = struct {
    n: u64,
    asked: *std.atomic.Value(u32),
    fn compute(x: Count, _: std.mem.Allocator, _: Claim) !Answer(?u64) {
        _ = x.asked.fetchAdd(1, .monotonic);
        return .{ .value = x.n };
    }
};

test "catalog cache: an answer is asked once per run and, while young, not again by the next run" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    cache.clock = Fake.clock;
    Fake.now = 1000;
    var asked = std.atomic.Value(u32).init(0);
    const r1 = cache.beginRun();
    const a = try cache.get(.rows, "pg\x00t", r1, Count{ .n = 7, .asked = &asked }, Count.compute);
    try testing.expectEqual(@as(?u64, 7), a.value);
    try testing.expectEqual(@as(?i64, null), a.age_ms);
    _ = try cache.get(.rows, "pg\x00t", r1, Count{ .n = 9, .asked = &asked }, Count.compute);
    cache.endRun();
    Fake.now = 1000 + default_ttl_ms - 1;
    const r2 = cache.beginRun();
    const b = try cache.get(.rows, "pg\x00t", r2, Count{ .n = 9, .asked = &asked }, Count.compute);
    try testing.expectEqual(@as(?u64, 7), b.value);
    try testing.expectEqual(@as(?i64, default_ttl_ms - 1), b.age_ms);
    cache.endRun();
    try testing.expectEqual(@as(u32, 1), asked.load(.monotonic));

    Fake.now = 1000 + default_ttl_ms;
    const r3 = cache.beginRun();
    const c = try cache.get(.rows, "pg\x00t", r3, Count{ .n = 9, .asked = &asked }, Count.compute);
    try testing.expectEqual(@as(?u64, 9), c.value);
    try testing.expectEqual(@as(?i64, null), c.age_ms);
    Fake.now += 10 * default_ttl_ms;
    _ = try cache.get(.rows, "pg\x00t", r3, Count{ .n = 11, .asked = &asked }, Count.compute);
    cache.endRun();
    try testing.expectEqual(@as(u32, 2), asked.load(.monotonic));
}

test "catalog cache: an answer made of a failure lasts only its run" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    cache.clock = Fake.clock;
    Fake.now = 5;
    const Unknown = struct {
        fn compute(_: void, _: std.mem.Allocator, _: Claim) !Answer(?u64) {
            return .{ .value = null, .keep = false };
        }
    };
    var asked = std.atomic.Value(u32).init(0);
    const r1 = cache.beginRun();
    try testing.expectEqual(@as(?u64, null), (try cache.get(.rows, "pg\x00t", r1, {}, Unknown.compute)).value);
    try testing.expectEqual(@as(?u64, null), (try cache.get(.rows, "pg\x00t", r1, Count{ .n = 3, .asked = &asked }, Count.compute)).value);
    const c = (try cache.claim(.columns, "pg\x00t", r1)).?;
    cache.fail(.columns, c, r1);
    try testing.expect(cache.columns("pg\x00t", r1, true) == null);
    try testing.expect((try cache.claim(.columns, "pg\x00t", r1)) == null);
    cache.endRun();
    const r2 = cache.beginRun();
    try testing.expectEqual(@as(?u64, 3), (try cache.get(.rows, "pg\x00t", r2, Count{ .n = 3, .asked = &asked }, Count.compute)).value);
    try testing.expect((try cache.claim(.columns, "pg\x00t", r2)) != null);
    cache.endRun();
}

test "catalog cache: a server's answers are dropped, another's kept, and an answer asked across the drop not kept" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    var asked = std.atomic.Value(u32).init(0);
    const run = cache.beginRun();
    defer cache.endRun();
    _ = try cache.get(.rows, "a\x00t", run, Count{ .n = 1, .asked = &asked }, Count.compute);
    _ = try cache.get(.rows, "ab\x00t", run, Count{ .n = 2, .asked = &asked }, Count.compute);
    try cache.keepProbe("a\x00\x00SELECT 1", .{ .fields = &.{} }, run);
    cache.dropServer("a");
    try testing.expect(cache.probe("a\x00\x00SELECT 1", run) == null);
    _ = try cache.get(.rows, "a\x00t", run, Count{ .n = 1, .asked = &asked }, Count.compute);
    _ = try cache.get(.rows, "ab\x00t", run, Count{ .n = 2, .asked = &asked }, Count.compute);
    try testing.expectEqual(@as(u32, 3), asked.load(.monotonic));

    const c = (try cache.claim(.rows, "a\x00u", run)).?;
    cache.dropServer("a");
    cache.publish(.rows, c, 5, null, true, run);
    try testing.expectEqual(@as(?u64, 6), (try cache.get(.rows, "a\x00u", run, Count{ .n = 6, .asked = &asked }, Count.compute)).value);
    const pinned = try cache.pin("a\x00v");
    cache.dropServer("a");
    cache.offer(.rows, pinned, 8, null, true, run);
    try testing.expectEqual(@as(?u64, 9), (try cache.get(.rows, "a\x00v", run, Count{ .n = 9, .asked = &asked }, Count.compute)).value);
}

test "catalog cache: reset forgets every answer" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    var asked = std.atomic.Value(u32).init(0);
    const r1 = cache.beginRun();
    _ = try cache.get(.rows, "a\x00t", r1, Count{ .n = 1, .asked = &asked }, Count.compute);
    try cache.keepProbe("a\x00\x00SELECT 1", .{ .fields = &.{} }, r1);
    cache.endRun();
    cache.clear();
    const r2 = cache.beginRun();
    defer cache.endRun();
    try testing.expect(cache.probe("a\x00\x00SELECT 1", r2) == null);
    _ = try cache.get(.rows, "a\x00t", r2, Count{ .n = 1, .asked = &asked }, Count.compute);
    try testing.expectEqual(@as(u32, 2), asked.load(.monotonic));
}

const OnceTest = struct {
    asked: std.atomic.Value(u32) = .init(0),
    claimed: std.Thread.ResetEvent = .{},
    release: std.Thread.ResetEvent = .{},

    fn slow(t: *OnceTest, _: std.mem.Allocator, _: Claim) !Answer(?u64) {
        _ = t.asked.fetchAdd(1, .monotonic);
        t.claimed.set();
        t.release.timedWait(5 * std.time.ns_per_s) catch {};
        return .{ .value = 42 };
    }
    fn fails(t: *OnceTest, _: std.mem.Allocator, _: Claim) !Answer(?u64) {
        t.claimed.set();
        t.release.timedWait(5 * std.time.ns_per_s) catch {};
        return error.Unreachable;
    }
    fn waitsForB(t: *OnceTest, _: std.mem.Allocator, _: Claim) !Answer(?u64) {
        t.claimed.set();
        try t.release.timedWait(5 * std.time.ns_per_s);
        return .{ .value = 1 };
    }
    fn b(t: *OnceTest, _: std.mem.Allocator, _: Claim) !Answer(?u64) {
        t.release.set();
        return .{ .value = 2 };
    }
};

test "catalog cache: another answer is asked while the first is still out" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    const run = cache.beginRun();
    defer cache.endRun();
    var t = OnceTest{};
    var a_err: ?anyerror = null;
    const Run = struct {
        fn go(c: *CatalogCache, r: u64, tt: *OnceTest, err: *?anyerror) void {
            _ = c.get(.rows, "pg\x00a", r, tt, OnceTest.waitsForB) catch |e| {
                err.* = e;
            };
        }
    };
    const th = try std.Thread.spawn(.{}, Run.go, .{ &cache, run, &t, &a_err });
    try t.claimed.timedWait(5 * std.time.ns_per_s);
    try testing.expectEqual(@as(?u64, 2), (try cache.get(.rows, "pg\x00b", run, &t, OnceTest.b)).value);
    th.join();
    try testing.expectEqual(@as(?anyerror, null), a_err);
}

test "catalog cache: with no time to keep answers, a run's answers go as it ends" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    cache.ttl_ms = 0;
    var asked = std.atomic.Value(u32).init(0);
    const r1 = cache.beginRun();
    _ = try cache.get(.rows, "pg\x00t", r1, Count{ .n = 1, .asked = &asked }, Count.compute);
    _ = try cache.get(.rows, "pg\x00t", r1, Count{ .n = 1, .asked = &asked }, Count.compute);
    try cache.keepProbe("pg\x00\x00SELECT 1", .{ .fields = &.{} }, r1);
    cache.endRun();
    try testing.expectEqual(@as(usize, 0), cache.probes.count());
    const r2 = cache.beginRun();
    defer cache.endRun();
    _ = try cache.get(.rows, "pg\x00t", r2, Count{ .n = 1, .asked = &asked }, Count.compute);
    try testing.expectEqual(@as(u32, 2), asked.load(.monotonic));
}

test "catalog cache: one answer is asked once while its other askers wait, and a failed ask hands it on" {
    var cache = CatalogCache.init(testing.allocator);
    defer cache.deinit();
    const run = cache.beginRun();
    defer cache.endRun();
    var t = OnceTest{};
    var got: [4]?u64 = @splat(null);
    const Run = struct {
        fn go(c: *CatalogCache, r: u64, tt: *OnceTest, out: *?u64) void {
            out.* = (c.get(.rows, "pg\x00t", r, tt, OnceTest.slow) catch return).value;
        }
    };
    var threads: [4]std.Thread = undefined;
    threads[0] = try std.Thread.spawn(.{}, Run.go, .{ &cache, run, &t, &got[0] });
    try t.claimed.timedWait(5 * std.time.ns_per_s);
    for (threads[1..], got[1..]) |*th, *g| th.* = try std.Thread.spawn(.{}, Run.go, .{ &cache, run, &t, g });
    std.Thread.sleep(20 * std.time.ns_per_ms);
    t.release.set();
    for (threads) |th| th.join();
    try testing.expectEqual(@as(u32, 1), t.asked.load(.monotonic));
    for (got) |g| try testing.expectEqual(@as(?u64, 42), g);

    var f = OnceTest{};
    var first: ?anyerror = null;
    const Fails = struct {
        fn go(c: *CatalogCache, r: u64, tt: *OnceTest, err: *?anyerror) void {
            _ = c.get(.rows, "pg\x00u", r, tt, OnceTest.fails) catch |e| {
                err.* = e;
            };
        }
    };
    const th = try std.Thread.spawn(.{}, Fails.go, .{ &cache, run, &f, &first });
    try f.claimed.timedWait(5 * std.time.ns_per_s);
    const Release = struct {
        fn go(tt: *OnceTest) void {
            std.Thread.sleep(20 * std.time.ns_per_ms);
            tt.release.set();
        }
    };
    const rel = try std.Thread.spawn(.{}, Release.go, .{&f});
    try testing.expectEqual(@as(?u64, 42), (try cache.get(.rows, "pg\x00u", run, &f, OnceTest.slow)).value);
    th.join();
    rel.join();
    try testing.expectEqual(@as(?anyerror, error.Unreachable), first);
}

test "catalog cache: a probe's columns come from a read of all of them, spelled exactly; a read is checked against what was cached" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const str = types.Type.init(.string).asNullable();
    const flt = types.Type.init(.float).asNullable();
    const all = types.Schema{ .fields = &.{ .{ .name = "RA_MAT", .ty = str }, .{ .name = "RA_NOME", .ty = str }, .{ .name = "RA_SALARIO", .ty = flt } } };
    const p = (try projected(a, all, &.{ "RA_SALARIO", "RA_MAT" })).?;
    try testing.expectEqualStrings("RA_SALARIO", p.fields[0].name);
    try testing.expectEqual(types.TypeKind.float, p.fields[0].ty.kind);
    try testing.expectEqualStrings("RA_MAT", p.fields[1].name);
    try testing.expect((try projected(a, all, &.{"ra_mat"})) == null);
    try testing.expectEqual(@as(usize, 3), (try projected(a, all, &.{})).?.fields.len);

    try testing.expect((try mismatch(a, p, all, false, false)) == null);
    const lower = types.Schema{ .fields = &.{.{ .name = "ra_nome", .ty = str }} };
    try testing.expect((try mismatch(a, lower, all, false, false)) == null);
    const retyped = types.Schema{ .fields = &.{.{ .name = "RA_SALARIO", .ty = str }} };
    try testing.expectEqualStrings("its column `RA_SALARIO` is string where float was cached", (try mismatch(a, retyped, all, false, false)).?);
    const added = types.Schema{ .fields = &.{.{ .name = "RA_NEW", .ty = str }} };
    try testing.expect((try mismatch(a, added, all, false, false)) != null);
    try testing.expectEqualStrings("it returns 2 columns where 3 were cached", (try mismatch(a, p, all, true, false)).?);
    try testing.expect((try mismatch(a, all, all, true, false)) == null);
    try testing.expect((try mismatch(a, p, p, false, true)) == null);
}

test "catalog cache: keys tell servers apart by database and login, and a key is its server's alone" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const one = try serverKey(a, .postgres, .{ .host = "h", .port = 5432, .database = "it", .user = "u" });
    const two = try serverKey(a, .postgres, .{ .host = "h", .port = 5432, .database = "it2", .user = "u" });
    try testing.expect(!std.mem.eql(u8, one, two));
    try testing.expect(!std.mem.eql(u8, one, try serverKey(a, .mysql, .{ .host = "h", .port = 5432, .database = "it", .user = "u" })));
    try testing.expect(ofServer(try std.mem.concat(a, u8, &.{ one, "\x00t" }), one));
    try testing.expect(!ofServer(try std.mem.concat(a, u8, &.{ two, "\x00t" }), one));
    try testing.expect(ofServer("x\x00t", ""));
}
