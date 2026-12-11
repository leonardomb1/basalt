//! What a SQL read sends: its query, the columns it asks for, `* EXCEPT`, the WHERE it
//! carries, and how it splits across lanes.

const DbConfig = @import("../env.zig").DbConfig;
const Env = @import("../env.zig").Env;
const SplitCtx = @import("../connect.zig").SplitCtx;
const SqlDesc = @import("../env.zig").SqlDesc;
pub const SqlKind = @import("../env.zig").SqlKind;
const ast = @import("../../lang/ast.zig");
const pooledSql = @import("../connect.zig").pooledSql;
const connectSql = @import("../connect.zig").connectSql;
const connectorType = @import("../connect.zig").connectorType;
const forHintName = @import("../env.zig").forHintName;
const openSourceProjected = @import("source.zig").openSourceProjected;
const planErr = @import("../env.zig").planErr;
const projectedColumns = @import("../plan.zig").projectedColumns;
const qualStr = @import("facts.zig").qualStr;
const readReport = @import("../connect.zig").readReport;
const resolveDbConfig = @import("dbconfig.zig").resolveDbConfig;
const split = @import("split.zig");
const sql = @import("../../db/sql.zig");
const sqlConnInfo = @import("../connect.zig").sqlConnInfo;
const std = @import("std");
const changes = @import("changes.zig");
const catalog = @import("catalog_cache.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const observe = @import("observe.zig");
const columnFacts = @import("facts.zig").columnFacts;
const dupeSchema = @import("../connect.zig").dupeSchema;
const types = @import("../../lang/types.zig");
const collectFields = @import("../pushdown.zig").collectFields;
const translatePred = @import("../pushdown.zig").translatePred;

pub fn readSql(env: *Env, rd: ast.Read) ![]const u8 {
    const base = switch (rd.form) {
        .query => |q| queryText(q),
        .table => |t| try msgfmt.allocPrint(env.arena, "SELECT {s} FROM {s}", .{ try selectList(env, rd), try fromName(env, rd.connector, t) }),
        else => return planErr(env.diag, "a DB read needs `table <name>` or `query \"...\"`"),
    };
    return sqlWithWhere(env.arena, base, rd.form == .query, rd.where);
}

/// Whether pushdowns may wrap read `rd` as a subquery: a table always; a query unless
/// SQL Server would refuse it in a derived table, as it does a leading `WITH` or a
/// top-level `ORDER BY`. Such a query is then read as written, filtered here.
pub fn pushableRead(dialect: sql.Dialect, rd: ast.Read) bool {
    return switch (rd.form) {
        .table => true,
        .query => |q| dialect != .sqlserver or wrappableTsql(queryText(q)),
        else => false,
    };
}

fn wrappableTsql(q: []const u8) bool {
    var depth: usize = 0;
    var i: usize = 0;
    var first = true;
    while (i < q.len) {
        const c = q[i];
        if (c == '\'' or c == '"' or c == '[') {
            const close: u8 = if (c == '[') ']' else c;
            i += 1;
            while (i < q.len and q[i] != close) i += 1;
            i += 1;
            continue;
        }
        if (c == '-' and i + 1 < q.len and q[i + 1] == '-') {
            i = std.mem.indexOfScalarPos(u8, q, i, '\n') orelse q.len;
            continue;
        }
        if (c == '/' and i + 1 < q.len and q[i + 1] == '*') {
            i = if (std.mem.indexOfPos(u8, q, i + 2, "*/")) |e| e + 2 else q.len;
            continue;
        }
        if (c == '(') depth += 1;
        if (c == ')' and depth > 0) depth -= 1;
        if (std.ascii.isAlphabetic(c) and (i == 0 or !isWordByte(q[i - 1]))) {
            var e = i;
            while (e < q.len and isWordByte(q[e])) e += 1;
            const word = q[i..e];
            if (first and std.ascii.eqlIgnoreCase(word, "with")) return false;
            first = false;
            if (depth == 0 and std.ascii.eqlIgnoreCase(word, "order")) {
                var k = e;
                while (k < q.len and std.ascii.isWhitespace(q[k])) k += 1;
                if (k + 2 <= q.len and std.ascii.eqlIgnoreCase(q[k .. k + 2], "by") and (k + 2 == q.len or !isWordByte(q[k + 2]))) return false;
            }
            i = e;
            continue;
        }
        if (!std.ascii.isWhitespace(c)) first = false;
        i += 1;
    }
    return true;
}

fn isWordByte(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '_';
}

/// A `query "..."` read's text without its trailing `;`: pushdowns wrap it as a
/// subquery, where the terminator is a syntax error.
fn queryText(q: []const u8) []const u8 {
    return std.mem.trimRight(u8, q, " \t\r\n;");
}

/// Each part quoted for the source's dialect, as a write names the table, so a
/// mixed-case or reserved name reads back what a LOAD created.
fn fromName(env: *Env, connector: []const u8, t: ast.QualName) ![]const u8 {
    const conn = env.connections.get(connector) orelse return qualStr(env.arena, t);
    const info = sqlConnInfo(conn) orelse return qualStr(env.arena, t);
    return sql.quoteParts(env.arena, info.dialect, t.parts);
}

fn selectList(env: *Env, rd: ast.Read) ![]const u8 {
    const conn = env.connections.get(rd.connector) orelse return "*";
    const info = sqlConnInfo(conn) orelse return "*";
    if (info.dialect == .clickhouse) return clickhouseSelectList(env, rd);
    if (rd.cols.len == 0) return "*";
    return selectListFor(env.arena, info.dialect, rd.cols);
}

/// A ClickHouse table read's columns, each one Arrow carries only in its stored form
/// (an `Enum` as its number, an `IPv4` as an integer, a `UUID`, an `IPv6` and the
/// 128- and 256-bit integers as raw bytes) read as `toString(col)`, its text, by the
/// type the catalog declares; `*` keeps its order as `* REPLACE (...)`.
fn clickhouseSelectList(env: *Env, rd: ast.Read) ![]const u8 {
    const d = sql.Dialect.clickhouse;
    const facts = try columnFacts(env, rd);
    var out = std.array_list.Managed(u8).init(env.arena);
    if (rd.cols.len == 0) {
        const f = facts orelse return "*";
        var names = std.array_list.Managed([]const u8).init(env.arena);
        var it = f.iterator();
        while (it.next()) |kv| if (storedForm(kv.value_ptr.declared)) try names.append(kv.key_ptr.*);
        if (names.items.len == 0) return "*";
        std.mem.sort([]const u8, names.items, {}, struct {
            fn lt(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.lessThan(u8, a, b);
            }
        }.lt);
        try out.appendSlice("* REPLACE (");
        for (names.items, 0..) |n, i| {
            const q = try sql.quoteName(env.arena, d, n);
            try out.writer().print("{s}toString({s}) AS {s}", .{ if (i > 0) ", " else "", q, q });
        }
        try out.append(')');
        return out.toOwnedSlice();
    }
    for (rd.cols, 0..) |c, i| {
        if (i > 0) try out.appendSlice(", ");
        const q = try sql.quoteName(env.arena, d, c);
        const wrap = if (facts) |f| (if (f.get(c)) |cf| storedForm(cf.declared) else false) else false;
        if (wrap) try out.writer().print("toString({s}) AS {s}", .{ q, q }) else try out.appendSlice(q);
    }
    return out.toOwnedSlice();
}

/// Whether ClickHouse type `declared` (within `Nullable`/`LowCardinality`) reaches
/// Arrow only in its stored form.
fn storedForm(declared: []const u8) bool {
    var t = declared;
    while (true) {
        inline for (.{ "Nullable(", "LowCardinality(" }) |w| if (std.mem.startsWith(u8, t, w) and std.mem.endsWith(u8, t, ")")) {
            t = t[w.len .. t.len - 1];
            break;
        } else {} else break;
    }
    if (std.mem.startsWith(u8, t, "Enum8(") or std.mem.startsWith(u8, t, "Enum16(")) return true;
    for ([_][]const u8{ "UUID", "IPv4", "IPv6", "Int128", "UInt128", "Int256", "UInt256" }) |n| if (std.mem.eql(u8, t, n)) return true;
    return false;
}

test "ClickHouse types read in their stored form, Nullable or not" {
    try std.testing.expect(storedForm("UUID"));
    try std.testing.expect(storedForm("Nullable(UUID)"));
    try std.testing.expect(storedForm("LowCardinality(Nullable(IPv4))"));
    try std.testing.expect(storedForm("Enum8('x' = 1, 'y' = 2)"));
    try std.testing.expect(storedForm("UInt256"));
    try std.testing.expect(!storedForm("UInt64"));
    try std.testing.expect(!storedForm("Nullable(String)"));
    try std.testing.expect(!storedForm("Array(UUID)"));
}

pub fn selectListFor(arena: std.mem.Allocator, dialect: sql.Dialect, cols: []const []const u8) ![]const u8 {
    if (cols.len == 0) return "*";
    var out = std.array_list.Managed(u8).init(arena);
    for (cols, 0..) |c, i| {
        if (i > 0) try out.appendSlice(", ");
        try out.appendSlice(try sql.quoteName(arena, dialect, c));
    }
    return out.toOwnedSlice();
}

/// After a join an unqualified name may be the other side's, so only the table's
/// own columns are kept, learnt from a zero-row probe; a failed probe reads all.
pub fn projectSqlRead(env: *Env, stages_in: []const ast.Stage) ![]const ast.Stage {
    if (stages_in.len == 0 or stages_in[0].node != .read) return stages_in;
    const stages = try exceptedFiltersDown(env, stages_in);
    const rd = stages[0].node.read;
    if (rd.form != .table or rd.cols.len > 0) return stages;
    const conn = env.connections.get(rd.connector) orelse return stages;
    if (sqlConnInfo(conn) == null) return stages;
    const cols = (try projectedColumns(env, stages[1..])) orelse blk: {
        const except = (try exceptPastFilters(env.arena, stages[1..], true)) orelse return stages;
        break :blk (try exceptColumns(env, rd, stages[0].hints, except)) orelse return stages;
    };
    if (cols.len == 0) return stages;
    for (cols) |c| if (std.mem.indexOfScalar(u8, c, '.') != null) return stages;
    var own = cols;
    for (stages[1..]) |st| if (st.node == .join) {
        own = (try tableColumnsAmong(env, rd, stages[0].hints, cols)) orelse return stages;
        break;
    };
    if (own.len == 0) return stages;
    const out = try env.arena.dupe(ast.Stage, stages);
    var nrd = rd;
    nrd.cols = own;
    out[0].node = .{ .read = nrd };
    return out;
}

/// A joined side's SQL table read narrowed to what the join and the stages after it
/// may take from it (`needs`, names after the side's own stages, traced back through
/// them), kept to the table's own columns, as `needs` holds the other side's names
/// too. Unchanged when the side already asks for columns or anything is unprovable.
pub fn projectJoinedSqlRead(env: *Env, stages: []const ast.Stage, needs: []const []const u8) ![]const ast.Stage {
    if (stages.len == 0 or stages[0].node != .read) return stages;
    const rd = stages[0].node.read;
    if (rd.form != .table or rd.cols.len > 0) return stages;
    const conn = env.connections.get(rd.connector) orelse return stages;
    if (sqlConnInfo(conn) == null) return stages;
    const items = try env.arena.alloc(ast.SelectItem, needs.len);
    for (needs, items) |n, *it| {
        const parts = try env.arena.alloc([]const u8, 1);
        parts[0] = n;
        it.* = .{ .field = .{ .parts = parts } };
    }
    const tail = [_]ast.Stage{.{ .node = .{ .select = items }, .pos = stages[0].pos }};
    const cols = (try projectedColumns(env, try std.mem.concat(env.arena, ast.Stage, &.{ stages[1..], &tail }))) orelse return stages;
    if (cols.len == 0) return stages;
    const own = (try tableColumnsAmong(env, rd, stages[0].hints, try plainNames(env.arena, cols))) orelse return stages;
    if (own.len == 0) return stages;
    const out = try env.arena.dupe(ast.Stage, stages);
    var nrd = rd;
    nrd.cols = own;
    out[0].node = .{ .read = nrd };
    return out;
}

/// `cols` as plain names a read can be asked for. A dotted one may be a column of an
/// earlier join's side (`e.nome`, which no stage rewrote) or a path into a column of
/// this read, so it stands for its head and its last part: at worst a like-named
/// column is read for nothing, and whoever filters these against the read's own
/// columns drops the rest.
pub fn plainNames(arena: std.mem.Allocator, cols: []const []const u8) ![]const []const u8 {
    var out = std.array_list.Managed([]const u8).init(arena);
    for (cols) |c| {
        const dot = std.mem.indexOfScalar(u8, c, '.') orelse {
            try out.append(c);
            continue;
        };
        try out.append(c[0..dot]);
        try out.append(c[std.mem.lastIndexOfScalar(u8, c, '.').? + 1 ..]);
    }
    return out.toOwnedSlice();
}

/// Those of `names` that are table `rd`'s columns, spelled as the table does: from
/// its catalog when the run has asked or can ask it, as the run keeps that answer,
/// else from a zero-row probe. Null when neither answers.
pub fn tableColumnsAmong(env: *Env, rd: ast.Read, hints: []const ast.Hint, names: []const []const u8) !?[]const []const u8 {
    var out = std.array_list.Managed([]const u8).init(env.arena);
    if (try columnFacts(env, rd)) |facts| if (facts.count() > 0) {
        var it = facts.keyIterator();
        while (it.next()) |k| for (names) |n| if (std.ascii.eqlIgnoreCase(n, k.*)) {
            try out.append(try env.arena.dupe(u8, k.*));
            break;
        };
        std.sort.pdq([]const u8, out.items, {}, struct {
            fn lt(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.lessThan(u8, a, b);
            }
        }.lt);
        return try out.toOwnedSlice();
    };
    var probe = rd;
    probe.where = "1 = 0";
    probe.cols = &.{};
    const schema = probedSchema(env, probe, hints) catch return null;
    for (schema.fields) |f| {
        for (names) |n| if (std.ascii.eqlIgnoreCase(n, f.name)) {
            try out.append(try env.arena.dupe(u8, f.name));
            break;
        };
    }
    return try out.toOwnedSlice();
}

/// The schema zero-row read `probe` gets back, asked of a table once per statement: a
/// table joined twice asks the same question, each a round trip. Its empty reply is
/// read to the end, so its connection goes back to the run's pool. A pushed-down
/// join's read (`ast.Read.shape`) keeps each column's join side.
///
/// What a probe returned is kept in the catalog cache by its server and SQL, a
/// table's or a query's (a pushed-down join's, probed once as it is planned and again
/// as the run plans its read), for the run or the session; a table's probe is cut from
/// a zero-row read of all its columns when one is kept (`catalog_cache.projected`), as
/// a statement's prefetch asks (`prefetch.zig`). A probe of the columns of a table that
/// a kept read of all of them lacks, as spelled in any case, tells that read is stale:
/// its server's answers are dropped.
pub fn probedSchema(env: *Env, probe: ast.Read, hints: []const ast.Hint) !types.Schema {
    const key = if (probe.form == .table) try msgfmt.allocPrint(env.arena, "{s}\x00{s}", .{ probe.connector, try readSql(env, probe) }) else "";
    if (key.len > 0) for (env.probes.items) |p| if (std.mem.eql(u8, p.key, key)) return p.schema;
    const kept = try keptProbe(env, probe, hints);
    if (kept.schema) |s| {
        const schema = if (probe.shape) |sh| sh.schema else s;
        if (key.len > 0) try env.probes.append(env.arena, .{ .key = key, .schema = schema });
        return schema;
    }
    const src = blk: {
        const was = env.probing;
        env.probing = true;
        defer env.probing = was;
        break :blk try openSourceProjected(env, probe, hints, null, &.{});
    };
    defer src.close();
    const got = try dupeSchema(env.arena, src.schema());
    const schema = if (probe.shape) |sh| sh.schema else got;
    if (key.len > 0) try env.probes.append(env.arena, .{ .key = key, .schema = schema });
    var scratch = std.heap.ArenaAllocator.init(env.gpa);
    defer scratch.deinit();
    _ = src.next(scratch.allocator()) catch null;
    try keepProbe(env, probe, kept, got);
    return schema;
}

/// Where a probe's answer is kept in the catalog cache, and the answer when it is.
const Kept = struct {
    schema: ?types.Schema = null,
    server: ?catalog.Server = null,
    key: []const u8 = "",
    table: ?catalog.TableKey = null,
    all: ?types.Schema = null,
};

/// Probe `probe`'s columns as the catalog cache has them: its own, or a table's cut
/// from a read of all of its columns, which a prefetch may still be asking.
fn keptProbe(env: *Env, probe: ast.Read, hints: []const ast.Hint) !Kept {
    const cache = env.catalog_cache orelse return .{};
    if (changes.asked(hints)) return .{};
    switch (probe.form) {
        .table, .query => {},
        .path, .builtin, .unit, .values => return .{},
    }
    const server = catalog.serverOf(env, probe.connector) orelse return .{};
    var out = Kept{ .server = server, .key = try catalog.probeKey(env.arena, server, try readSql(env, probe)) };
    const name = if (probe.form == .table) try qualStr(env.arena, probe.form.table) else "query";
    if (cache.probe(out.key, env.catalog_run)) |got| {
        out.schema = try catalog.dupeSchema(env.arena, got.value);
        if (got.age_ms) |age| try catalog.noteCached(env, server.key, name, .columns, age);
        return out;
    }
    if (probe.form != .table or !std.mem.eql(u8, probe.where, "1 = 0")) return out;
    const tk = catalog.tableKey(env, probe.connector, probe.form.table.parts) orelse return out;
    out.table = tk;
    const all = cache.columns(tk.key, env.catalog_run, true) orelse return out;
    out.all = all.value;
    out.schema = (try catalog.projected(env.arena, all.value, probe.cols)) orelse return out;
    if (all.age_ms) |age| try catalog.noteCached(env, server.key, tk.name, .columns, age);
    return out;
}

/// Keeps what probe `probe` returned (`got`) where `kept` says, a read of all of a
/// table's columns as that table's columns too; drops its server's answers when a
/// kept read of all of them lacks one it returned.
fn keepProbe(env: *Env, probe: ast.Read, kept: Kept, got: types.Schema) !void {
    const cache = env.catalog_cache orelse return;
    const server = kept.server orelse return;
    if (kept.all) |all| if (try catalog.mismatch(env.arena, got, all, false, false) != null) cache.dropServer(server.key);
    try cache.keepProbe(kept.key, got, env.catalog_run);
    const tk = kept.table orelse return;
    if (probe.cols.len > 0) return;
    const arena = try cache.gpa.create(std.heap.ArenaAllocator);
    arena.* = std.heap.ArenaAllocator.init(cache.gpa);
    const all = catalog.dupeSchema(arena.allocator(), got) catch |e| {
        arena.deinit();
        cache.gpa.destroy(arena);
        return e;
    };
    const pin = cache.pin(tk.key) catch |e| {
        arena.deinit();
        cache.gpa.destroy(arena);
        return e;
    };
    cache.offer(.columns, pin, all, arena, true, env.catalog_run);
}

/// Whether a table read that just opened returns the columns its statement was
/// planned on, as the catalog cache holds them: a read of all of the table's against
/// its kept columns, a narrower one each of its columns against them or its own kept
/// probe. A table changed since fails the statement saying so, its server's answers
/// dropped, rather than rows typed by stale columns.
pub fn checkRead(env: *Env, rd: ast.Read, got: types.Schema) !void {
    if (rd.form != .table or rd.shape != null) return;
    const cache = env.catalog_cache orelse return;
    const tk = catalog.tableKey(env, rd.connector, rd.form.table.parts) orelse return;
    const why = if (cache.columns(tk.key, env.catalog_run, false)) |all|
        try catalog.mismatch(env.arena, got, all.value, rd.cols.len == 0, false)
    else blk: {
        var probe = rd;
        probe.where = "1 = 0";
        const own = cache.probe(try catalog.probeKey(env.arena, tk.server, try readSql(env, probe)), env.catalog_run) orelse return;
        break :blk try catalog.mismatch(env.arena, got, own.value, false, true);
    };
    const w = why orelse return;
    cache.dropServer(tk.server.key);
    return planErr(env.diag, try msgfmt.allocPrint(env.arena, "{s} table `{s}` changed after its columns were read to plan this statement: {s}; the catalog answers kept for its database are dropped, and running the statement again reads them anew", .{ @tagName(tk.server.info.dialect), tk.name, w }));
}

/// Under a `SELECT * EXCEPT (...)` past the read's filters, each condition of those
/// filters that reads an excepted column and that the source applies exactly is
/// moved into the read's own WHERE and out of the engine's filter, so the column it
/// reads is not fetched to evaluate it again (`IS NOT NULL` on a blob). A condition
/// the source cannot apply exactly stays, and keeps its column in the read.
fn exceptedFiltersDown(env: *Env, stages: []const ast.Stage) ![]const ast.Stage {
    const arena = env.arena;
    const rd = stages[0].node.read;
    if (rd.form != .table) return stages;
    const conn = env.connections.get(rd.connector) orelse return stages;
    const d = (sqlConnInfo(conn) orelse return stages).dialect;
    if (!pushableRead(d, rd)) return stages;
    var k: usize = 1;
    while (k < stages.len and stages[k].node == .filter) k += 1;
    if (k == 1 or k == stages.len or stages[k].node != .select) return stages;
    const names = for (stages[k].node.select) |it| {
        if (it == .star_except) break it.star_except;
    } else return stages;
    const facts = try columnFacts(env, rd);
    var moved = std.array_list.Managed([]const u8).init(arena);
    const out = try arena.dupe(ast.Stage, stages);
    var kept = std.array_list.Managed(ast.Stage).init(arena);
    try kept.append(out[0]);
    for (out[1..k]) |st| {
        var conj = std.array_list.Managed(*ast.Expr).init(arena);
        try ast.splitAnd(*ast.Expr, st.node.filter, &conj);
        var rest: ?*ast.Expr = null;
        for (conj.items) |c| {
            var read = std.StringHashMap(void).init(arena);
            try collectFields(c, &read);
            if (readsAny(read, names)) if (try translatePred(arena, c, d, .{ .facts = facts, .need = .exact })) |sql_text| {
                try moved.append(sql_text);
                continue;
            };
            rest = if (rest) |r| try ast.mk(arena, .{ .binary = .{ .op = .@"and", .l = r, .r = c } }) else c;
        }
        if (rest) |r| {
            var nst = st;
            nst.node = .{ .filter = r };
            try kept.append(nst);
        }
    }
    if (moved.items.len == 0) return stages;
    var nrd = rd;
    const joined = try std.mem.join(arena, ") AND (", moved.items);
    nrd.where = if (rd.where.len > 0) try msgfmt.allocPrint(arena, "({s}) AND ({s})", .{ rd.where, joined }) else try msgfmt.allocPrint(arena, "({s})", .{joined});
    kept.items[0].node = .{ .read = nrd };
    try kept.appendSlice(out[k..]);
    return kept.items;
}

/// Whether any of `names` is among the columns `read`, matched as a catalog does,
/// in any case.
fn readsAny(read: std.StringHashMap(void), names: []const []const u8) bool {
    var it = read.keyIterator();
    while (it.next()) |k| for (names) |n| {
        if (std.ascii.eqlIgnoreCase(k.*, n)) return true;
    };
    return false;
}

/// The names a `SELECT * EXCEPT (...)` leaves out of the read, past the filters
/// before it (a WHERE stands between a read and its select): those of them a filter
/// or another item of the select reads (`* EXCEPT (x), x + 1 AS y`, a `* REPLACE`'s
/// expression) are kept, as the source never hands those on. Null when no such
/// select follows, or, `sole`, when it holds another star.
pub fn exceptPastFilters(arena: std.mem.Allocator, after: []const ast.Stage, sole: bool) !?[]const []const u8 {
    var read = std.StringHashMap(void).init(arena);
    var i: usize = 0;
    while (i < after.len and after[i].node == .filter) : (i += 1) try collectFields(after[i].node.filter, &read);
    if (i == after.len or after[i].node != .select) return null;
    var found: ?[]const []const u8 = null;
    for (after[i].node.select) |it| switch (it) {
        .star_except => |names| found = names,
        .star, .star_rename, .star_replace, .star_of => if (sole) return null,
        .field => |q| if (!q.dollar) try read.put(q.parts[0], {}),
        .computed => |c| try collectFields(c.expr, &read),
    };
    const names = found orelse return null;
    var out = std.array_list.Managed([]const u8).init(arena);
    for (names) |n| if (!readsAny(read, &.{n})) try out.append(n);
    return out.items;
}

pub fn exceptColumns(env: *Env, rd: ast.Read, hints: []const ast.Hint, except: []const []const u8) !?[]const []const u8 {
    var probe = rd;
    probe.where = "1 = 0";
    probe.cols = &.{};
    const schema = probedSchema(env, probe, hints) catch return null;
    var out = std.array_list.Managed([]const u8).init(env.arena);
    for (schema.fields) |f| {
        var drop = false;
        for (except) |x| if (std.ascii.eqlIgnoreCase(x, f.name)) {
            drop = true;
        };
        if (!drop) try out.append(try env.arena.dupe(u8, f.name));
    }
    if (out.items.len == 0 or out.items.len == schema.fields.len) return null;
    return try out.toOwnedSlice();
}

/// Table reads get a plain `WHERE`; query reads are wrapped as a subquery. An
/// empty predicate (a `${var}` that rendered empty) means a full scan.
pub fn sqlWithWhere(arena: std.mem.Allocator, base: []const u8, is_query: bool, where: []const u8) ![]const u8 {
    if (where.len == 0) return base;
    if (is_query) return msgfmt.allocPrint(arena, "SELECT * FROM ({s}) _w WHERE {s}", .{ base, where });
    return msgfmt.allocPrint(arena, "{s} WHERE {s}", .{ base, where });
}

pub fn sqlDescFor(env: *Env, kind: SqlKind, dialect: sql.Dialect, cfg: DbConfig, base_sql: []const u8, rd: ast.Read) !SqlDesc {
    const table: ?[]const u8 = switch (rd.form) {
        .table => |t| try qualStr(env.arena, t),
        else => null,
    };
    return .{ .kind = kind, .dialect = dialect, .cfg = cfg, .base_sql = base_sql, .table = table, .read = rd };
}

/// Recomputed rather than read from `env.pipe.sql_desc`, which is last-writer-wins: a
/// join plans its build side after the probe read. Null for a non-splittable read,
/// and for a change-feed read, whose query is the feed's and known only as it opens:
/// the table's own would push a top-N or cut key ranges over the table, not its
/// changes.
pub fn sqlDescForStage(env: *Env, stage: ast.Stage) !?SqlDesc {
    if (stage.node != .read) return null;
    if (changes.asked(stage.hints)) return null;
    const rd = stage.node.read;
    const conn = env.connections.get(rd.connector) orelse return null;
    const info = sqlConnInfo(conn) orelse return null;
    if (!pushableRead(info.dialect, rd)) return null;
    const cfg = try resolveDbConfig(env, conn, info.port);
    return try sqlDescFor(env, info.kind, info.dialect, cfg, try readSql(env, rd), rd);
}

const SplitHints = struct { col: ?[]const u8 = null, count: ?usize = null, kind: ?split.KeyKind = null };

fn splitHints(stage: ast.Stage) SplitHints {
    var h = SplitHints{};
    for (stage.hints) |hint| {
        if (std.mem.eql(u8, hint.key, "split")) {
            if (hint.value == .ident) h.col = hint.value.ident;
        } else if (std.mem.eql(u8, hint.key, "splits")) {
            if (hint.value == .int and hint.value.int > 0) h.count = @intCast(hint.value.int);
        } else if (std.mem.eql(u8, hint.key, "split_kind")) {
            if (hint.value == .ident) h.kind = std.meta.stringToEnum(split.KeyKind, hint.value.ident);
        }
    }
    return h;
}

/// Whether `lead`'s SQL read may be cut into key ranges as far as its hints and the
/// sink tell: a key named, or a table's primary key asked; into a PostgreSQL COPY
/// sink only when a key or a count is named. The key and the size are the run's.
pub fn splitMayCut(lead: ast.Stage, pg_copy: bool) bool {
    const h = splitHints(lead);
    if (h.count) |n| if (n < 2) return false;
    if (h.col == null and h.count == null and pg_copy) return false;
    return h.col != null or (lead.node == .read and lead.node.read.form == .table);
}

/// `splitMayCut` for a read written by `w`.
pub fn splitMayCutInto(env: *Env, lead: ast.Stage, w: ast.Write) bool {
    return splitMayCut(lead, isPostgresCopySink(env, w));
}

fn isPostgresCopySink(env: *Env, w: ast.Write) bool {
    return w.mode != .upsert and std.mem.eql(u8, connectorType(env, w.connector), "postgres");
}

/// Null (run serial) when the read is not splittable, no key is usable, or the
/// table is too small. A projection that dropped the split key takes it back.
pub fn planSplit(env: *Env, desc: SqlDesc, lead: ast.Stage, threads: usize, w: ast.Write) !?split.Plan {
    const hints = splitHints(lead);
    const forced = hints.col != null or hints.count != null;
    if (!splitMayCut(lead, isPostgresCopySink(env, w))) return null;
    const m: usize = hints.count orelse @min(@as(usize, 64), threads * 4);

    var pctx = SplitCtx{ .gpa = env.gpa, .kind = desc.kind, .cfg = desc.cfg, .base_sql = desc.base_sql, .report = try readReport(env, @tagName(desc.kind)), .prof = env.profile, .pool = env.conn_pool };
    const prober = split.Prober{ .ctx = &pctx, .openFn = proberOpen };

    var key: split.Key = undefined;
    if (hints.col) |col| {
        key = .{ .col = col, .kind = hints.kind orelse .auto };
    } else if (desc.read.form == .table) {
        if (desc.dialect == .postgres) if (try pagePlan(env, desc, prober, m, forced)) |p| return p;
        const info = (try keptSplit(.key, env, desc, prober)) orelse return null;
        if (!forced and info.est_rows < split.min_rows_to_split) return null;
        key = info.key;
    } else {
        return null;
    }
    var base = desc.base_sql;
    if (desc.read.cols.len > 0) {
        var has = false;
        for (desc.read.cols) |c| if (std.ascii.eqlIgnoreCase(c, key.col)) {
            has = true;
        };
        if (!has) {
            var rd = desc.read;
            const cols = try env.arena.alloc([]const u8, rd.cols.len + 1);
            @memcpy(cols[0..rd.cols.len], rd.cols);
            cols[rd.cols.len] = key.col;
            rd.cols = cols;
            base = try readSql(env, rd);
            pctx.base_sql = base;
        }
    }
    var why: split.NoSplit = .not_rangeable;
    const p = try split.plan(env.arena, prober, desc.dialect, base, key, m, &why);
    if (p == null) if (hints.col) |col| switch (why) {
        .one_lane => {},
        .no_rows => env.log.log(.debug, "SPLIT BY ({s}): the read has no rows with a key to cut; reading on one lane", .{col}),
        .one_value => env.log.log(.warn, "SPLIT BY ({s}): no key ranges to cut, as the column holds one value; reading on one lane", .{col}),
        .not_rangeable => env.log.log(.warn, "SPLIT BY ({s}): no key ranges to cut, as the column is not an integer, date or timestamp; reading on one lane", .{col}),
        .unprobed => env.log.log(.warn, "SPLIT BY ({s}): no key ranges to cut, as the column's MIN and MAX could not be read; reading on one lane", .{col}),
    };
    return p;
}

/// A PostgreSQL table cut by pages (`split.zig`): its size from the catalog, its
/// lanes under one exported snapshot. Null to cut it by key or read it whole: a table
/// under `split.min_rows_page_split` estimated rows (or, never analyzed, under
/// `split.min_pages_page_split` pages), a server before PostgreSQL 14, or one that
/// exports no snapshot, as a standby may not.
fn pagePlan(env: *Env, desc: SqlDesc, prober: split.Prober, m: usize, forced: bool) !?split.Plan {
    const pg = (try keptSplit(.pages, env, desc, prober)) orelse return null;
    const big = if (pg.est_rows >= 0) pg.est_rows >= split.min_rows_page_split else pg.pages >= split.min_pages_page_split;
    if (!forced and !big) return null;
    const preds = try split.pageRangePreds(env.arena, pg.pages, m);
    if (preds.len < 2) return null;
    const snap = (try exportSnapshot(env, desc)) orelse return null;
    var rd = desc.read;
    const own_where = rd.where;
    rd.where = "";
    return .{
        .key = .{ .col = "ctid", .kind = .int },
        .predicates = preds,
        .base_sql = try readSql(env, rd),
        .reach = .{ .inner = true, .own_where = own_where, .snapshot = snap },
    };
}

/// The key a table read is cut by (`.key`, `split.introspectKey`) or its size in
/// pages (`.pages`, `split.tablePages`), asked once and kept in the catalog cache as
/// the table's other catalog answers are.
fn keptSplit(comptime part: catalog.Part, env: *Env, desc: SqlDesc, prober: split.Prober) !catalog.ValueOf(part) {
    const parts = desc.read.form.table.parts;
    const Ask = struct { prober: split.Prober, dialect: sql.Dialect, parts: []const []const u8 };
    const ask = struct {
        fn compute(x: Ask, a: std.mem.Allocator, _: catalog.Claim) !catalog.Answer(catalog.ValueOf(part)) {
            return .{ .value = switch (part) {
                .key => try split.introspectKey(a, x.prober, x.dialect, x.parts),
                .pages => try split.tablePages(a, x.prober, x.parts),
                .facts, .rows, .columns => comptime unreachable,
            } };
        }
    }.compute;
    const x = Ask{ .prober = prober, .dialect = desc.dialect, .parts = parts };
    const cache = env.catalog_cache orelse return (try ask(x, env.arena, undefined)).value;
    const tk = catalog.tableKey(env, desc.read.connector, parts) orelse return (try ask(x, env.arena, undefined)).value;
    const got = try cache.get(part, tk.key, env.catalog_run, x, ask);
    if (got.age_ms) |age| try catalog.noteCached(env, tk.server.key, tk.name, part, age);
    return got.value;
}

/// A snapshot exported by a read-only repeatable-read transaction held open on a
/// connection of its own until the statement ends (`Env.snapshot_holders`), so each
/// lane can import it; null when the server does not export one.
fn exportSnapshot(env: *Env, desc: SqlDesc) !?[]const u8 {
    const conn = connectSql(env.gpa, desc.kind, desc.cfg) catch return null;
    conn.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY") catch {
        conn.close();
        return null;
    };
    const cur = conn.queryCursor("SELECT pg_export_snapshot()") catch {
        conn.close();
        return null;
    };
    var id: ?[]const u8 = null;
    while (cur.nextBatch(env.arena) catch null) |b| {
        if (id == null and b.len > 0) switch (b.columns[0].getValue(0)) {
            .string => |s| id = try env.arena.dupe(u8, s),
            else => {},
        };
    }
    if (!cur.release()) return null;
    const got = id orelse {
        conn.close();
        return null;
    };
    try env.snapshot_holders.append(env.arena, conn);
    return got;
}

pub fn proberOpen(ctx_ptr: *anyopaque) anyerror!sql.Conn {
    const ctx: *SplitCtx = @ptrCast(@alignCast(ctx_ptr));
    const clock = observe.Clock.start();
    const conn = try pooledSql(ctx.gpa, ctx.pool, ctx.kind, ctx.cfg);
    const p = ctx.prof orelse return conn;
    return observe.lookups(p, conn, lookupLabel(ctx.kind), clock.ns());
}

/// A lookup's name in the report; static, as a connection wrapper keeps it.
pub fn lookupLabel(kind: SqlKind) []const u8 {
    return switch (kind) {
        inline else => |k| @tagName(k) ++ " lookup",
    };
}

test "sqlWithWhere: table appends WHERE, query wraps, empty is a no-op" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings(
        "SELECT * FROM SC1010 WHERE S_T_A_M_P_ >= '2026-05-09'",
        try sqlWithWhere(a, "SELECT * FROM SC1010", false, "S_T_A_M_P_ >= '2026-05-09'"),
    );
    try std.testing.expectEqualStrings(
        "SELECT * FROM (SELECT id FROM t WHERE x = 1) _w WHERE id > 5",
        try sqlWithWhere(a, "SELECT id FROM t WHERE x = 1", true, "id > 5"),
    );
    try std.testing.expectEqualStrings(
        "SELECT * FROM SC1010",
        try sqlWithWhere(a, "SELECT * FROM SC1010", false, ""),
    );
}

test "a query read's trailing semicolons are dropped before any pushdown wraps it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectEqualStrings("SELECT * FROM (SELECT id FROM t) _w WHERE id > 5", try sqlWithWhere(ar.allocator(), queryText("SELECT id FROM t;  \n"), true, "id > 5"));
    try std.testing.expectEqualStrings("SELECT ';'", queryText("SELECT ';' ;;"));
}

test "a projected SQL read asks for its columns, quoted per dialect; none means *" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("*", try selectListFor(a, .sqlserver, &.{}));
    try std.testing.expectEqualStrings("[E1_NUM], [E1_VALOR]", try selectListFor(a, .sqlserver, &.{ "E1_NUM", "E1_VALOR" }));
    try std.testing.expectEqualStrings("\"id\", \"amount\"", try selectListFor(a, .postgres, &.{ "id", "amount" }));
    try std.testing.expectEqualStrings("`id`", try selectListFor(a, .mysql, &.{"id"}));
}

test "a dotted or quote-bearing column name stays one quoted name in a read" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("\"a.b\"", try selectListFor(a, .postgres, &.{"a.b"}));
    try std.testing.expectEqualStrings("[a.b], [x]]y]", try selectListFor(a, .sqlserver, &.{ "a.b", "x]y" }));
}

test "a SQL Server query with a leading WITH or a top-level ORDER BY is never wrapped" {
    const q = struct {
        fn of(text: []const u8) ast.Read {
            return .{ .connector = "db", .form = .{ .query = text } };
        }
    }.of;
    try std.testing.expect(pushableRead(.sqlserver, q("SELECT id FROM t WHERE x = 1")));
    try std.testing.expect(!pushableRead(.sqlserver, q("  WITH c AS (SELECT 1 AS id) SELECT id FROM c")));
    try std.testing.expect(!pushableRead(.sqlserver, q("-- note\nwith c AS (SELECT 1 AS id) SELECT id FROM c;")));
    try std.testing.expect(!pushableRead(.sqlserver, q("SELECT id FROM t ORDER BY id")));
    try std.testing.expect(pushableRead(.sqlserver, q("SELECT id FROM (SELECT TOP 5 id FROM t ORDER BY id) s")));
    try std.testing.expect(pushableRead(.sqlserver, q("SELECT 'ORDER BY x' AS s, [order by] FROM t")));
    try std.testing.expect(pushableRead(.postgres, q("WITH c AS (SELECT 1) SELECT * FROM c ORDER BY 1")));
}

test "SELECT * EXCEPT narrows a read past the WHERE before it, keeping an excepted column a filter reads" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../../lang/sql_parser.zig");
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const Case = struct { src: []const u8, sole: bool, want: ?[]const []const u8 };
    const cases = [_]Case{
        .{ .src = "SELECT * EXCEPT (pdf, note) FROM 't.csv';", .sole = true, .want = &.{ "pdf", "note" } },
        .{ .src = "SELECT * EXCEPT (pdf, note) FROM 't.csv' WHERE n > 1;", .sole = true, .want = &.{ "pdf", "note" } },
        .{ .src = "SELECT * EXCEPT (pdf, note) FROM 't.csv' WHERE n > 1 AND NOTE IS NULL;", .sole = true, .want = &.{"pdf"} },
        .{ .src = "SELECT * EXCEPT (pdf, note), length(pdf) AS size FROM 't.csv';", .sole = true, .want = &.{"note"} },
        .{ .src = "SELECT * EXCEPT (pdf, note) REPLACE (upper(note) AS n) FROM 't.csv';", .sole = true, .want = &.{"pdf"} },
        .{ .src = "SELECT n FROM 't.csv' WHERE n > 1;", .sole = true, .want = null },
    };
    for (cases) |c| {
        errdefer std.debug.print("{s}\n", .{c.src});
        const prog = try parser.parseSource(a, c.src, &diag);
        const stages = prog.stmts[prog.stmts.len - 1].output.stages;
        const got = try exceptPastFilters(a, stages[1..], c.sole);
        if (c.want) |w| {
            try std.testing.expectEqual(w.len, got.?.len);
            for (w, got.?) |x, y| try std.testing.expectEqualStrings(x, y);
        } else try std.testing.expect(got == null);
    }
}
