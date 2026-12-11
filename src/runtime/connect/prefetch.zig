//! A statement's catalog questions asked before it is planned, side by side: planning
//! a join of three SQL Server tables asked nine questions one after another (each
//! table's column facts, its row count for the join order, a zero-row read of the
//! columns it reads), each a round trip of its own on a WAN.
//!
//! `start` walks what the statement reads (its head, the bindings it reads, joined
//! and union sides) for database tables. When there are two or more, it asks, for
//! each server: one catalog query for every such table's facts and row statistic
//! (`facts.batchQuery`), and a zero-row read of all of each table's columns, whose
//! columns serve every narrower zero-row read of it (`catalog_cache.projected`).
//! These run on threads of their own, at most `pool.max_idle` per server, each on a
//! connection from the run's pool, dialed within the connection's `connect_timeout`
//! as any other. Each answer is claimed in the catalog cache before the threads
//! start, so the planner waits where it needs one rather than ask it again. A table
//! whose answers the cache holds asks nothing; StarRocks and Doris, which have no
//! such query, are asked as before, when the planner needs each answer.
//!
//! What the threads ask only adds answers. A catalog query that fails gives its
//! claims up and the planner asks each table as before, so a failure surfaces, and
//! reads, exactly as it did; one whose server could not be reached at all leaves
//! the facts and statistic unknown for the run, as the planner's own asking would.
//! A zero-row read that fails leaves the planner to probe the columns it reads, as
//! before. `finish` waits for the threads, before the statement's profile is printed.
//!
//! The walk also marks the servers a `conn.query('...')` read is sent to: its SQL may change
//! their tables, so their cached answers go as the statement ends.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const Env = @import("../env.zig").Env;
const DbConfig = @import("../env.zig").DbConfig;
const SqlKind = @import("../env.zig").SqlKind;
const Profile = @import("../../exec/profile.zig").Profile;
const ast = @import("../../lang/ast.zig");
const catalog = @import("catalog_cache.zig");
const changes = @import("changes.zig");
const facts_mod = @import("facts.zig");
const netconn = @import("../../net/conn.zig");
const obs = @import("../../exec/obs.zig");
const observe = @import("observe.zig");
const pool_mod = @import("pool.zig");
const pooledSql = @import("../connect.zig").pooledSql;
const pushdown = @import("../pushdown.zig");
const readLabel = @import("../connect.zig").readLabel;
const sql_read = @import("sql_read.zig");

pub const Prefetch = struct {
    threads: []std.Thread = &.{},
    n: usize = 0,

    /// Waits for every question `start` sent out.
    pub fn finish(self: *Prefetch) void {
        for (self.threads[0..self.n]) |t| t.join();
        self.n = 0;
    }
};

const Found = struct { tk: catalog.TableKey, rd: ast.Read, hints: []const ast.Hint };

/// One server's questions and what its threads share.
const Group = struct {
    cache: *catalog.CatalogCache,
    run: u64,
    pool: ?*pool_mod.Pool,
    kind: SqlKind,
    cfg: DbConfig,
    prof: ?*Profile,
    log: *obs.Logger,
    jobs: []Job,
    next: std.atomic.Value(usize) = .init(0),
};

const Member = struct { pin: catalog.Claim, facts: ?catalog.Claim, rows: ?catalog.Claim };

const Job = union(enum) {
    batch: struct { query: []const u8, members: []Member },
    probe: struct { query: []const u8, label: []const u8, claim: catalog.Claim },
};

/// Sends out the catalog questions of `stages`' database tables when they read two
/// or more, and marks the servers its `conn.query('...')` reads go to.
pub fn start(env: *Env, stages: []const ast.Stage) !Prefetch {
    var found = std.array_list.Managed(Found).init(env.arena);
    try survey(env, stages, &found, 0);
    const cache = env.catalog_cache orelse return .{};
    if (found.items.len < 2) return .{};

    var servers = std.StringArrayHashMap(std.array_list.Managed(Found)).init(env.arena);
    for (found.items) |f| {
        switch (f.tk.server.info.dialect) {
            .sqlserver, .postgres, .mysql, .clickhouse => {},
            .starrocks, .doris => continue,
        }
        const gop = try servers.getOrPut(f.tk.server.key);
        if (!gop.found_existing) gop.value_ptr.* = .init(env.arena);
        try gop.value_ptr.append(f);
    }

    var out = Prefetch{ .threads = try env.arena.alloc(std.Thread, servers.count() * pool_mod.max_idle) };
    errdefer out.finish();
    for (servers.values()) |tables| {
        const first = tables.items[0].tk.server;
        const parts = try env.arena.alloc([]const []const u8, tables.items.len);
        for (tables.items, parts) |f, *p| p.* = f.rd.form.table.parts;
        const batch = (try facts_mod.batchQuery(env.arena, first.info.dialect, parts)).?;
        const members = try env.arena.alloc(Member, tables.items.len);
        const probes = try env.arena.alloc(Job, tables.items.len);
        for (tables.items, probes) |f, *j| {
            var all = f.rd;
            all.cols = &.{};
            all.where = "1 = 0";
            j.* = .{ .probe = .{ .query = try sql_read.readSql(env, all), .label = try readLabel(env, f.rd, f.hints), .claim = undefined } };
        }
        for (tables.items, members) |f, *m| m.* = .{ .pin = try cache.pin(f.tk.key), .facts = null, .rows = null };
        const jobs = try env.arena.alloc(Job, tables.items.len + 1);
        const g = try env.arena.create(Group);
        g.* = .{ .cache = cache, .run = env.catalog_run, .pool = env.conn_pool, .kind = first.info.kind, .cfg = first.cfg, .prof = env.profile, .log = env.log, .jobs = jobs };

        var n: usize = 0;
        var asks = false;
        for (tables.items, members) |f, *m| {
            m.facts = cache.claim(.facts, f.tk.key, env.catalog_run) catch null;
            m.rows = cache.claim(.rows, f.tk.key, env.catalog_run) catch null;
            asks = asks or m.facts != null or m.rows != null;
        }
        if (asks) {
            jobs[n] = .{ .batch = .{ .query = batch, .members = members } };
            n += 1;
        }
        for (tables.items, probes) |f, j| {
            const c = (cache.claim(.columns, f.tk.key, env.catalog_run) catch null) orelse continue;
            jobs[n] = j;
            jobs[n].probe.claim = c;
            n += 1;
        }
        g.jobs = jobs[0..n];

        const want = @min(pool_mod.max_idle, g.jobs.len);
        var k: usize = 0;
        while (k < want) : (k += 1) {
            out.threads[out.n] = platform.spawn(.{}, worker, .{g}) catch break;
            out.n += 1;
        }
        if (k == 0) worker(g);
    }
    return out;
}

/// The database tables `stages` read, each once, and the servers its `conn.query('...')`
/// reads go to marked as changed.
fn survey(env: *Env, stages: []const ast.Stage, out: *std.array_list.Managed(Found), depth: usize) !void {
    if (depth > 16) return;
    for (stages) |st| switch (st.node) {
        .read => |rd| try surveyRead(env, rd, st.hints, out),
        .ref => |name| if (!env.materialized.contains(name)) if (env.bindings.get(name)) |b| try survey(env, b.stages, out, depth + 1),
        .join => |j| if (!env.materialized.contains(j.binding)) if (env.bindings.get(j.binding)) |b| try survey(env, b.stages, out, depth + 1),
        .union_ => |u| for (u.branches) |br| {
            try surveyRead(env, br.read, &.{}, out);
            if (br.pipeline) |pl| try survey(env, pl.stages, out, depth + 1);
        },
        .filter, .select, .explode, .limit, .distinct, .sort, .aggregate, .window, .write, .lookup => {},
    };
}

fn surveyRead(env: *Env, rd: ast.Read, hints: []const ast.Hint, out: *std.array_list.Managed(Found)) !void {
    switch (rd.form) {
        .query => if (rd.shape == null) catalog.markChanged(env, rd.connector),
        .table => |t| {
            if (rd.shape != null or changes.asked(hints)) return;
            const tk = catalog.tableKey(env, rd.connector, t.parts) orelse return;
            for (out.items) |f| if (std.mem.eql(u8, f.tk.key, tk.key)) return;
            try out.append(.{ .tk = tk, .rd = rd, .hints = hints });
        },
        .path, .builtin, .unit, .values => {},
    }
}

fn worker(g: *Group) void {
    while (true) {
        const i = @import("../parallel.zig").claim(&g.next, g.jobs.len, .monotonic) orelse return;
        switch (g.jobs[i]) {
            .batch => |j| askBatch(g, j.query, j.members),
            .probe => |j| askProbe(g, j.query, j.label, j.claim),
        }
    }
}

/// One catalog query for a server's tables, each table's claimed answers published
/// and the others offered.
fn askBatch(g: *Group, query: []const u8, members: []Member) void {
    const gpa = g.cache.gpa;
    const arenas = gpa.alloc(*std.heap.ArenaAllocator, members.len) catch return giveUp(g, members);
    defer gpa.free(arenas);
    const answers = gpa.alloc(facts_mod.TableAnswer, members.len) catch return giveUp(g, members);
    defer gpa.free(answers);
    var made: usize = 0;
    defer for (arenas[0..made]) |ar| {
        ar.deinit();
        gpa.destroy(ar);
    };
    for (arenas, answers) |*ar, *ans| {
        ar.* = gpa.create(std.heap.ArenaAllocator) catch return giveUp(g, members);
        ar.*.* = std.heap.ArenaAllocator.init(gpa);
        made += 1;
        const f = ar.*.allocator().create(pushdown.Facts) catch return giveUp(g, members);
        f.* = pushdown.Facts.init(ar.*.allocator());
        ans.* = .{ .facts = f };
    }
    const clock = observe.Clock.start();
    var conn = pooledSql(gpa, g.pool, g.kind, g.cfg) catch |e| {
        if (!netconn.transientNet(e)) return giveUp(g, members);
        g.log.log(.debug, "catalog of {d} tables: the server could not be reached ({s}); facts and row counts unknown", .{ members.len, @errorName(e) });
        for (members) |m| {
            if (m.facts) |c| g.cache.publish(.facts, c, &empty_facts, null, false, g.run);
            if (m.rows) |c| g.cache.publish(.rows, c, null, null, false, g.run);
        }
        return;
    };
    if (g.prof) |p| conn = observe.lookups(p, conn, sql_read.lookupLabel(g.kind), clock.ns()) catch return giveUp(g, members);
    const cur = conn.queryCursor(query) catch |e| {
        g.log.log(.debug, "catalog of {d} tables in one query failed ({s}: {s}); asking each", .{ members.len, @errorName(e), conn.lastError() });
        conn.close();
        return giveUp(g, members);
    };
    var scratch = std.heap.ArenaAllocator.init(gpa);
    defer scratch.deinit();
    while (true) {
        const b = (cur.nextBatch(scratch.allocator()) catch {
            cur.close();
            return giveUp(g, members);
        }) orelse break;
        facts_mod.takeRows(answers, b) catch {
            cur.close();
            return giveUp(g, members);
        };
    }
    cur.close();
    for (members, answers, arenas) |m, ans, ar| {
        if (m.facts) |c| g.cache.publish(.facts, c, ans.facts, ar, true, g.run) else g.cache.offer(.facts, m.pin, ans.facts, ar, true, g.run);
        if (m.rows) |c| g.cache.publish(.rows, c, ans.rows, null, true, g.run) else g.cache.offer(.rows, m.pin, ans.rows, null, true, g.run);
    }
    made = 0;
}

const empty_facts = pushdown.Facts.init(platform.pages);

fn giveUp(g: *Group, members: []Member) void {
    for (members) |m| {
        if (m.facts) |c| g.cache.withdraw(.facts, c);
        if (m.rows) |c| g.cache.withdraw(.rows, c);
    }
}

/// A zero-row read of all of a table's columns, which the planner's narrower ones of
/// it are cut from.
fn askProbe(g: *Group, query: []const u8, label: []const u8, claim: catalog.Claim) void {
    const gpa = g.cache.gpa;
    const req = if (g.prof) |p| p.request(.probe, label, query) catch null else null;
    const clock = observe.Clock.start();
    defer if (req) |r| {
        r.ns += clock.ns();
        r.calls += 1;
    };
    const conn = pooledSql(gpa, g.pool, g.kind, g.cfg) catch return g.cache.fail(.columns, claim, g.run);
    const cur = conn.queryCursor(query) catch {
        conn.close();
        return g.cache.fail(.columns, claim, g.run);
    };
    defer cur.close();
    const arena = gpa.create(std.heap.ArenaAllocator) catch return g.cache.fail(.columns, claim, g.run);
    arena.* = std.heap.ArenaAllocator.init(gpa);
    const schema = catalog.dupeSchema(arena.allocator(), cur.schema()) catch {
        arena.deinit();
        gpa.destroy(arena);
        return g.cache.fail(.columns, claim, g.run);
    };
    var scratch = std.heap.ArenaAllocator.init(gpa);
    defer scratch.deinit();
    while (true) {
        const b = (cur.nextBatch(scratch.allocator()) catch {
            arena.deinit();
            gpa.destroy(arena);
            return g.cache.fail(.columns, claim, g.run);
        }) orelse break;
        if (req) |r| r.rows += b.len;
    }
    g.cache.publish(.columns, claim, schema, arena, true, g.run);
}
