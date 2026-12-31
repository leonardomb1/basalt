//! Plan building: turns analyzed stages into the operator tree (projections,
//! filters, joins, aggregates, windows, unions and set operations), the
//! per-stage schema derivations, and row discovery (a pipeline drained for the
//! rows a `for`/`union` expands over).
//!
//! Each stage is typed once (`analyze.resolve`) into the record its operator is
//! built from. Parallel plans build their map chains per worker on a thread arena
//! from the shared records (`chainOps`), so no mutable operator state is shared
//! across threads and a worker never types a stage.
//!
//! Source-side optimisations are only allowed to lose speed, never rows:
//! `projectedColumns` and `filterBounds` under-report rather than guess (a missed
//! column fails loudly, a missed bound only skips less), and the Parquet footer
//! shortcut for `COUNT(*)`/`MIN`/`MAX` applies only to an unfiltered, ungrouped
//! read of the file, or of a local folder's or pattern's plain files, itself. A
//! field qualified by a joined right side is that side's column and is never asked
//! of the read. A CTE, derived table or joined side is planned with its filters
//! moved toward its read and the select columns its reader leaves unused dropped
//! (`pruneSelects`), so neither boundary widens the read.
//!
//! Union branches are reconciled to a canon schema by a synthesized `select` of
//! casts, widened column by column across every branch with SQL's UNION type
//! resolution: taking branch 0 verbatim once truncated a later float branch's 2.7
//! to 2. A `SELECT * EXCEPT` right after a union is taken out of the canon before
//! reconciling, so an incompatible column is never cast. INTERSECT and EXCEPT
//! group the marked union on every column (which, unlike a join key, puts NULLs
//! together) and keep groups seen on both sides or the left only.
//!
//! Unions and set operations are planned in `plan/union.zig`, FOR EACH discovery
//! rows in `plan/discover.zig`.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const stack = @import("../base/stack.zig");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const op = @import("../exec/op.zig");
const dict_filter = @import("../exec/op/dict_filter.zig");
const profile = @import("../exec/profile.zig");
const column = @import("../exec/column.zig");
const csv = @import("../format/csv.zig");
const pqdecode = @import("../format/parquet/read.zig");
const folder = @import("../store/folder.zig");
const analyze = @import("analyze.zig");
const pushdown = @import("pushdown.zig");
const fold = @import("pushdown/fold.zig");
const reused = @import("pushdown/reused.zig");
const keypush = @import("plan/keypush.zig");
const changes = @import("connect/changes.zig");
const pqheld = @import("connect/pqheld.zig");
const path_mod = @import("path.zig");
const runtime_filters = @import("plan/runtime_filters.zig");
const joinorder = @import("plan/joinorder.zig");
const obs = @import("../exec/obs.zig");
const Threshold = @import("../exec/value.zig").Threshold;
const Value = @import("../exec/value.zig").Value;

const Env = @import("env.zig").Env;
const FooterAnswer = @import("env.zig").FooterAnswer;
const MemSource = @import("env.zig").MemSource;
const heldRows = @import("run/scan_cache.zig").heldRows;
const options = @import("analyze/options.zig");
const PipeRes = @import("env.zig").PipeRes;
const aErr = @import("env.zig").aErr;
const planErr = @import("env.zig").planErr;
const schemaPtr = @import("env.zig").schemaPtr;

const ConstSource = @import("connect.zig").ConstSource;
const OneBatch = @import("connect.zig").OneBatch;
const openSourceProjected = @import("connect.zig").openSourceProjected;
const resolveFolder = @import("connect.zig").resolveFolder;
const projectSqlRead = @import("connect.zig").projectSqlRead;
const projectJoinedSqlRead = @import("connect/sql_read.zig").projectJoinedSqlRead;
const sql_read = @import("connect/sql_read.zig");
const factsIfWanted = @import("connect.zig").factsIfWanted;
const sqlConnInfo = @import("connect.zig").sqlConnInfo;
const sourceLabel = @import("connect.zig").sourceLabel;

/// Rebuild a map-only `filter`/`select` chain against the projected source schema
/// for `parallel.run`, keeping column indices in step; null if anything does not fit.
pub fn rebuildMapStages(env: *Env, middle: []const ast.Stage, proj_schema: *const types.Schema) ?[]const op.Stage {
    for (middle) |st| if (!analyze.isMap(st.node, false)) return null;
    var ad = analyze.Diag{};
    const c = analyze.resolveChain(env.arena, proj_schema.*, middle, env.params_expr, &ad) catch return null;
    const ob = env.arena.create(OneBatch) catch return null;
    ob.* = .{ .b = null, .sch = proj_schema.* };
    const scan = env.arena.create(op.Scan) catch return null;
    scan.* = .{ .src = ob.source() };
    const chain = chainOps(env.arena, env.errctx, c.recs, .{ .scan = scan }) catch return null;
    const lin = (op.linearize(env.arena, chain) catch return null) orelse return null;
    return lin.stages;
}

/// `analyze.resolve` for the run, its error the run's.
pub fn resolveAt(env: *Env, in: types.Schema, st: ast.Stage) !analyze.Resolved {
    var ad = analyze.Diag{};
    return analyze.resolve(env.arena, in, st, env.params_expr, &ad) catch |e| return aErr(env, &ad, e);
}

/// `analyze.resolveChain` for the run, its error the run's, placed at its stage.
pub fn chainAt(env: *Env, in: types.Schema, stages: []const ast.Stage) !analyze.Chain {
    var ad = analyze.Diag{};
    return analyze.resolveChain(env.arena, in, stages, env.params_expr, &ad) catch |e| return aErr(env, &ad, e);
}

/// The streaming operator map record `r` stands for over `child`, made on `ta` (a
/// lane's arena) from the shared record. `errctx` says where a row failed; without it
/// a lane's error was a bare `cast failed`.
pub fn mapOp(ta: std.mem.Allocator, errctx: ?*op.ErrCtx, r: analyze.Resolved, child: op.Op) !op.Op {
    switch (r.plan) {
        .filter => |pred| {
            const f = try ta.create(op.Filter);
            f.* = .{ .child = child, .pred = pred, .err = errctx, .back = ta };
            return .{ .filter = f };
        },
        .project => |cols| {
            const p = try ta.create(op.Project);
            p.* = .{ .child = child, .cols = cols, .out_schema = r.out, .err = errctx };
            return .{ .project = p };
        },
        .explode => |ep| {
            const ex = r.stage.node.explode;
            const o = try ta.create(op.Explode);
            o.* = .{ .child = child, .field_idx = ep.idx, .keep = ep.keep, .delim = ex.delim orelse ",", .json = ex.json, .out_schema = r.out };
            return .{ .explode = o };
        },
        else => unreachable,
    }
}

/// The map records `recs` as operators over `start`, each keyed to its stage.
pub fn chainOps(ta: std.mem.Allocator, errctx: ?*op.ErrCtx, recs: []const analyze.Resolved, start: op.Op) !op.Op {
    var cur = start;
    for (recs) |r| {
        cur = try mapOp(ta, errctx, r, cur);
        cur.stats().at = profile.keyOf(r.stage.pos);
    }
    return cur;
}

/// Source columns the stages after a read need, or null when unprovable. A join
/// adds its keys and both sides' names; abandoning it once decoded 17 columns, not 4.
/// A key whose side the plan places by schema (`deferred`) adds every name either
/// value of its `=` uses, so the placement sees the same columns. A select of `*`
/// plus computed columns (a computed join key's) passes every column through and
/// asks only for what its expressions read; a lone `* EXCEPT` (the drop of those
/// keys after the join) passes the rest through. A `* REPLACE` takes the columns it
/// replaces too, as it puts each value where one stood and fails where none did. A
/// `search` of a star reads whole rows, so it proves nothing, and an ORDER BY of a
/// position counts them, so it needs them all.
pub fn projectedColumns(env: *Env, stages: []const ast.Stage) !?[][]const u8 {
    var w = Needs.init(env.arena, null);
    w.checked = true;
    return w.walk(stages);
}

/// The columns a read of `rd` decodes for the stages `after` it: what they provably
/// take (`projectedColumns`), else, when they drop columns by name (a `* EXCEPT`
/// past the filters before it) and the read's columns are known without running it
/// (a local file's, `offlineSchema`), every column but those, so a dropped column is
/// never decoded nor its values checked, then `driver.all_but` and the dropped names,
/// so a reader still fails on a column no sample met; null for every column.
pub fn readProjection(env: *Env, rd: ast.Read, hints: []const ast.Hint, after: []const ast.Stage) !?[][]const u8 {
    if (try projectedColumns(env, after)) |p| return p;
    if (rd.form != .path or rd.cols.len > 0) return null;
    const except = (try @import("connect/sql_read.zig").exceptPastFilters(env.arena, after, true)) orelse return null;
    if (except.len == 0) return null;
    const sch = @import("analyze/targets.zig").offlineSchema(env.arena, rd, hints, env.tables) orelse return null;
    var out = std.array_list.Managed([]const u8).init(env.arena);
    for (sch.fields) |f| if (!ast.nameIn(except, f.name)) try out.append(f.name);
    if (out.items.len == sch.fields.len) return null;
    try out.append(@import("../exec/driver.zig").all_but);
    try out.appendSlice(except);
    return try out.toOwnedSlice();
}

/// The names a join and the stages after it (`after`) may take from its right side:
/// its keys (a pair's left name too, written without its table) and every name its ON
/// uses, then what the rest uses that is the side's (qualified by its alias) or could be
/// (unqualified, a clash's `_r` suffix also read as the bare name). Null when the rest
/// keeps every column or cannot be read.
pub fn rightNeeds(env: *Env, j: ast.Join, after: []const ast.Stage) !?[][]const u8 {
    var w = Needs.init(env.arena, if (j.alias.len > 0) j.alias else j.binding);
    for (j.right_keys, 0..) |q, i| {
        try w.key(q);
        if (!j.pin(i).left) try w.key(j.left_keys[i]);
    }
    if (j.asof) |a| try w.key(a.right);
    for (j.deferred) |d| {
        try w.expr(d.a);
        try w.expr(d.b);
    }
    if (j.residual) |e| try w.expr(e);
    return w.walk(after);
}

/// What `projectedColumns` and `rightNeeds` collect. `own`, when set, is the alias
/// whose qualified names are the read's own; names a join or a pass-through select
/// made (`made`) are no source's.
const Needs = struct {
    arena: std.mem.Allocator,
    own: ?[]const u8,
    set: std.StringHashMap(void),
    right: std.array_list.Managed([]const u8),
    made: std.StringHashMap(void),
    joined: bool = false,
    whole_row: bool = false,
    /// Whether the columns a join only checks for (`Join.own_cols`) are taken too, as a
    /// condition folded away leaves one that nothing else reads.
    checked: bool = false,

    fn init(arena: std.mem.Allocator, own: ?[]const u8) Needs {
        return .{
            .arena = arena,
            .own = own,
            .set = std.StringHashMap(void).init(arena),
            .right = std.array_list.Managed([]const u8).init(arena),
            .made = std.StringHashMap(void).init(arena),
            .joined = own != null,
        };
    }

    fn walk(self: *Needs, stages: []const ast.Stage) !?[][]const u8 {
        var defines_output = false;
        for (stages) |st| {
            switch (st.node) {
                .filter => |e| try self.expr(e),
                .sort => |so| for (so.keys) |k| {
                    if (k.position != 0) return null;
                    try self.field(k.field);
                },
                .distinct => |d| {
                    const on = d.on orelse return null;
                    for (on) |q| try self.field(q);
                },
                .aggregate => |ag| {
                    if (ag.by_rest != null) return null;
                    for (ag.by) |q| try self.field(q);
                    for (ag.aggs) |a| if (a.arg) |e| try self.expr(e);
                    defines_output = true;
                    break;
                },
                .select => |items| {
                    if (starThrough(items)) {
                        for (items[1..]) |it| switch (it) {
                            .field => |q| try self.field(q),
                            .computed => |c| try self.expr(c.expr),
                            else => {},
                        };
                        for (items[1..]) |it| if (it == .computed) try self.made.put(it.computed.name, {});
                        continue;
                    }
                    if (items.len == 1 and items[0] == .star_replace) {
                        for (items[0].star_replace) |r| {
                            try self.name(r.to);
                            try self.made.put(r.to, {});
                        }
                        continue;
                    }
                    for (items) |it| switch (it) {
                        .star, .star_except, .star_rename, .star_replace, .star_of => return null,
                        .field => |q| try self.field(q),
                        .computed => |c| try self.expr(c.expr),
                    };
                    defines_output = true;
                    break;
                },
                .limit => {},
                .explode => |ex| {
                    try self.name(ex.field);
                    try self.made.put(ex.as_name orelse ex.field, {});
                },
                .window => |wd| {
                    for (wd.partition_by) |q| try self.field(q);
                    for (wd.order_by) |k| try self.field(k.field);
                    for (wd.funcs) |f| if (f.arg) |q| try self.field(q);
                    for (wd.funcs) |f| try self.made.put(f.out, {});
                },
                .join => |j| {
                    for (j.left_keys, 0..) |q, i| {
                        try self.key(q);
                        if (!j.pin(i).right) try self.key(j.right_keys[i]);
                    }
                    if (j.asof) |a| try self.key(a.left);
                    if (self.checked) for (j.own_cols) |q| try self.key(q);
                    for (j.deferred) |d| {
                        try self.expr(d.a);
                        if (!d.b_right) try self.expr(d.b);
                        try self.made.put(d.left_name, {});
                        try self.made.put(d.right_name, {});
                    }
                    try self.right.append(if (j.alias.len > 0) j.alias else j.binding);
                    self.joined = true;
                    if (j.residual) |e| try self.expr(e);
                },
                else => return null,
            }
        }
        if (!defines_output or self.whole_row) return null;
        var out = std.array_list.Managed([]const u8).init(self.arena);
        var it = self.set.keyIterator();
        while (it.next()) |k| try out.append(k.*);
        return try out.toOwnedSlice();
    }

    /// `*` followed only by computed columns: every input column passes through.
    fn passThrough(items: []const ast.SelectItem) bool {
        if (items.len < 2 or items[0] != .star) return false;
        for (items[1..]) |it| if (it != .computed) return false;
        return true;
    }

    /// `*` or `* EXCEPT`, then only columns and computed ones: what a later stage reads
    /// of its output is what it reads of its input, but for the names it computes. A
    /// window's select, or a `* REPLACE`'s, is one.
    fn starThrough(items: []const ast.SelectItem) bool {
        if (items.len == 0 or (items[0] != .star and items[0] != .star_except)) return false;
        for (items[1..]) |it| if (it != .computed and it != .field) return false;
        return true;
    }

    fn name(self: *Needs, n: []const u8) !void {
        if (self.made.contains(n)) return;
        try self.set.put(n, {});
        if (self.joined) if (clashBase(n)) |b| try self.set.put(b, {});
    }

    fn field(self: *Needs, q: ast.QualName) !void {
        if (q.dollar) return;
        if (q.parts.len > 1) {
            if (self.own) |o| if (std.ascii.eqlIgnoreCase(o, q.parts[0])) return self.path(q.parts[1..]);
            for (self.right.items) |r| if (std.ascii.eqlIgnoreCase(r, q.parts[0])) return;
        }
        try self.path(q.parts);
    }

    /// A column, or a struct path into one (`s.city`), which a Parquet read prunes
    /// the struct to; `s.*` asks for all of `s`.
    fn path(self: *Needs, parts: []const []const u8) !void {
        const n = if (std.mem.eql(u8, parts[parts.len - 1], "*")) parts[0 .. parts.len - 1] else parts;
        if (n.len == 1 or self.made.contains(n[0])) return self.name(n[0]);
        try self.name(try std.mem.join(self.arena, ".", n));
    }

    fn key(self: *Needs, q: ast.QualName) !void {
        if (q.parts.len > 1) if (self.own) |o| if (std.ascii.eqlIgnoreCase(o, q.parts[0])) return self.name(q.parts[1]);
        try self.name(q.parts[q.parts.len - 1]);
    }

    fn expr(self: *Needs, e: *const ast.Expr) !void {
        if (ast.searchesRows(e)) self.whole_row = true;
        var quals = std.array_list.Managed(ast.QualName).init(self.arena);
        try refsOf(self.arena, e, &quals);
        if (!self.joined) {
            for (quals.items) |q| if (!q.dollar) try self.path(q.parts);
            return;
        }
        for (quals.items) |q| try self.field(q);
    }
};

/// `stages` with each select's columns that no later stage reads dropped, so a CTE
/// or derived table never reads a column its reader leaves unused. A select stays
/// whole when what follows is unprovable (a `*`, a plain DISTINCT, whose rows a column
/// sets apart, a `search` of a star, or no later select or aggregate fixing the
/// output) or when two of its items share a name, which a drop would rename. A
/// computed column that may fail on a row is kept, so a run that failed on it still
/// fails. A window's functions are dropped alike, and a window left with none goes
/// (`windowKept`). A join's own columns keep only what it or a later stage reads
/// (`keepOwn`), so the join never asks the left side for a column the pruning dropped, a
/// self-join's other side's included.
pub fn pruneSelects(arena: std.mem.Allocator, stages_in: []const ast.Stage) ![]const ast.Stage {
    return pruneBelow(arena, stages_in, stages_in.len);
}

/// `pruneSelects` dropping columns only from the selects and windows before `limit`:
/// the stages from `limit` on are read as they stand, which a caller that keeps them
/// unpruned needs, or a binding pruned to what a pruned copy of its reader takes
/// loses a column the reader still names.
fn pruneBelow(arena: std.mem.Allocator, stages_in: []const ast.Stage, limit: usize) ![]const ast.Stage {
    var out: ?[]ast.Stage = null;
    var gone = std.array_list.Managed(usize).init(arena);
    var i = limit;
    outer: while (i > 0) {
        i -= 1;
        const cur: []const ast.Stage = out orelse stages_in;
        const items = switch (cur[i].node) {
            .select => |s| s,
            .window => |wd| {
                const funcs = (try windowKept(arena, wd, cur[i + 1 ..])) orelse continue;
                const o = out orelse try arena.dupe(ast.Stage, stages_in);
                o[i].node.window.funcs = funcs;
                if (funcs.len == 0) try gone.append(i);
                out = o;
                continue;
            },
            else => continue,
        };
        const used = (try laterNames(arena, cur[i + 1 ..])) orelse continue;
        var names = std.StringHashMap(void).init(arena);
        var keep = std.array_list.Managed(ast.SelectItem).init(arena);
        for (items) |it| {
            const name = switch (it) {
                .field => |q| q.last(),
                .computed => |c| c.name,
                else => continue :outer,
            };
            if (std.mem.indexOf(u8, name, "${") != null) continue :outer;
            if ((try names.getOrPut(name)).found_existing) continue :outer;
            const raises = it == .computed and pushdown.mayRaise(it.computed.expr);
            if (raises or used.contains(name)) try keep.append(it);
        }
        if (keep.items.len == items.len) continue;
        if (keep.items.len == 0) try keep.append(items[0]);
        const o = out orelse try arena.dupe(ast.Stage, stages_in);
        o[i].node = .{ .select = try keep.toOwnedSlice() };
        out = o;
    }
    return keepOwn(arena, if (gone.items.len == 0) out orelse return stages_in else try without(arena, out.?, gone.items));
}

/// `stages`, each join's own columns only those it or a stage after it still reads.
fn keepOwn(arena: std.mem.Allocator, stages: []const ast.Stage) ![]const ast.Stage {
    for (stages) |st| {
        if (st.node == .join and st.node.join.own_cols.len > 0) break;
    } else return stages;
    const o = try arena.dupe(ast.Stage, stages);
    for (o) |*st| if (st.node == .join) {
        st.node.join.own_cols = &.{};
    };
    for (stages, o, 0..) |was, *st, i| {
        if (was.node != .join or was.node.join.own_cols.len == 0) continue;
        const later = try laterNames(arena, o[i..]);
        var own = std.array_list.Managed(ast.QualName).init(arena);
        for (was.node.join.own_cols) |q| if (later == null or later.?.contains(q.last())) try own.append(q);
        st.node.join.own_cols = try own.toOwnedSlice();
    }
    return o;
}

/// `stages` as the statement's columns and values leave them: the aliases its items and
/// filters reuse settled where the columns can be asked for (`pushdown/reused.zig`), its
/// filters settled
/// (`analyze.settleFilters`), a subquery's mark they still need made an inner join
/// (`matchedMarks`), and no join asking its left side for a column only a condition
/// now gone read.
pub fn settle(env: *Env, stages: []const ast.Stage, bindings: *const std.StringHashMap(ast.Pipeline)) ![]const ast.Stage {
    const named = try reused.settle(env.arena, try namedSorts(env, stages), bindings, env.tables, .{ .ctx = env, .f = columnsOf });
    const known = try analyze.settleFilters(env.arena, named, env.params_expr);
    const out = try pushdown.matchedMarks(env.arena, known, bindings);
    return if (known.ptr == stages.ptr) out else keepOwn(env.arena, out);
}

/// `stages` with each ORDER BY of a position (`SELECT * FROM 'f' ORDER BY 2`) by the name
/// of the column there, where nothing between the read and the sort changes the columns
/// and they are known without asking the source: the read then takes no more of them than
/// the rest of the query does. Any other, one whose name another column has too among
/// them, is left to the sort, which counts them.
fn namedSorts(env: *Env, stages: []const ast.Stage) ![]const ast.Stage {
    if (stages.len == 0 or stages[0].node != .read) return stages;
    var out: ?[]ast.Stage = null;
    var cols: ?types.Schema = null;
    for (stages[1..], 1..) |st, i| switch (st.node) {
        .filter, .limit, .distinct => {},
        .sort => |so| {
            if (for (so.keys) |k| {
                if (k.position != 0) break false;
            } else true) continue;
            const sch = cols orelse @import("analyze/targets.zig").offlineSchema(env.arena, stages[0].node.read, stages[0].hints, env.tables) orelse break;
            cols = sch;
            const keys = try env.arena.dupe(ast.SortKey, so.keys);
            for (keys) |*k| {
                if (k.position == 0 or k.position > sch.fields.len or sch.ambiguous(sch.fields[k.position - 1].name)) continue;
                k.field = try ast.QualName.one(env.arena, sch.fields[k.position - 1].name);
                k.position = 0;
            }
            if (out == null) out = try env.arena.dupe(ast.Stage, stages);
            out.?[i].node = .{ .sort = .{ .keys = keys } };
        },
        else => break,
    };
    return out orelse stages;
}

/// The columns of a database table, asked for once a statement, or of a remote Parquet
/// file, whose footer its read goes on from; null for any other read.
fn columnsOf(ctx: *anyopaque, rd: ast.Read, hints: []const ast.Hint) ?types.Schema {
    const env: *Env = @ptrCast(@alignCast(ctx));
    if (std.mem.eql(u8, rd.connector, "csv")) {
        if (rd.form != .path or folder.isMany(rd.form.path) or !pqdecode.Reader.isPath(rd.form.path)) return null;
        const r = pqheld.open(env, rd.form.path, null) catch return null;
        defer if (!pqheld.giveBack(env, r)) r.close();
        return r.schema;
    }
    if (keypush.sqlDialect(env, &.{.{ .node = .{ .read = rd }, .hints = hints, .pos = .{ .line = 0, .col = 0 } }}) == null) return null;
    var probe = rd;
    if (probe.form == .table and probe.where.len == 0) probe.where = "1 = 0";
    return sql_read.probedSchema(env, probe, hints) catch null;
}

/// `stages` but those at `gone`, given from the last to the first.
fn without(arena: std.mem.Allocator, stages: []ast.Stage, gone: []const usize) ![]ast.Stage {
    const kept = try arena.alloc(ast.Stage, stages.len - gone.len);
    var next = gone.len;
    var w: usize = 0;
    for (stages, 0..) |st, j| {
        if (next > 0 and gone[next - 1] == j) {
            next -= 1;
            continue;
        }
        kept[w] = st;
        w += 1;
    }
    return kept;
}

/// The window's functions a later stage reads or that may fail on a row, none when
/// no later stage reads any; null when that is all of them, when what follows is
/// unprovable, or when the window also keeps only its top rows (`top_k`). An unread
/// SUM or AVG is kept marked `unread`, for `buildStage` to drop over a float.
fn windowKept(arena: std.mem.Allocator, wd: ast.Window, after: []const ast.Stage) !?[]const ast.WindowFunc {
    if (wd.top_k != null) return null;
    const used = (try laterNames(arena, after)) orelse return null;
    var keep = std.array_list.Managed(ast.WindowFunc).init(arena);
    var marked = false;
    for (wd.funcs) |f| {
        if (used.contains(f.out)) {
            try keep.append(f);
        } else if (!windowTotal(f)) {
            var k = f;
            k.unread = sumOverFloat(f, null);
            marked = marked or k.unread;
            try keep.append(k);
        }
    }
    if (keep.items.len == wd.funcs.len and !marked) return null;
    return try keep.toOwnedSlice();
}

/// Whether `f` is a SUM or AVG without expressions of its own, over a float when
/// `in` says the argument's type: a float sum has no overflow to fail on.
fn sumOverFloat(f: ast.WindowFunc, in: ?types.Schema) bool {
    if (f.offset_expr != null or f.default != null or f.distinct) return false;
    if (f.func != .agg or (f.func.agg != .sum and f.func.agg != .avg)) return false;
    const q = f.arg orelse return false;
    const s = in orelse return true;
    const i = s.resolve(q.parts) orelse return false;
    return s.fields[i].ty.kind == .float;
}

/// `stage`, a window, without its unread functions that cannot fail over `in`; null
/// when it drops none.
pub fn withoutUnread(arena: std.mem.Allocator, stage: ast.Stage, in: types.Schema) !?ast.Stage {
    const wd = stage.node.window;
    var keep = std.array_list.Managed(ast.WindowFunc).init(arena);
    for (wd.funcs) |f| if (!f.unread or !sumOverFloat(f, in)) try keep.append(f);
    if (keep.items.len == wd.funcs.len) return null;
    var out = stage;
    out.node.window.funcs = try keep.toOwnedSlice();
    return out;
}

/// Whether `f` has a value on every row: a ranking, or an offset or a count, min or
/// max without expressions of its own. A sum or an average may overflow.
fn windowTotal(f: ast.WindowFunc) bool {
    if (f.offset_expr != null or f.default != null) return false;
    return switch (f.func) {
        .win => true,
        .agg => |a| a == .count or a == .min or a == .max,
    };
}

/// Every name the stages up to the next select or aggregate may read, each part of a
/// qualified one and a clash-renamed `x_r`'s `x` too; null when unprovable.
pub fn laterNames(arena: std.mem.Allocator, stages: []const ast.Stage) !?std.StringHashMap(void) {
    var set = std.StringHashMap(void).init(arena);
    for (stages) |st| switch (try stageReads(arena, st, &set)) {
        .opaque_ => return null,
        .defines => return set,
        .passes => {},
    };
    return null;
}

const Reads = enum { passes, defines, opaque_ };

/// Adds the names `st` reads to `set`, and says whether its output is its input's
/// rows and columns (`passes`), a new set of columns (`defines`), or unprovable.
fn stageReads(arena: std.mem.Allocator, st: ast.Stage, set: *std.StringHashMap(void)) !Reads {
    switch (st.node) {
        .filter => |e| if (!try exprNames(arena, e, set)) return .opaque_,
        .limit => {},
        .sort => |so| for (so.keys) |k| {
            if (k.position != 0) return .opaque_;
            try qualNames(k.field, set);
        },
        .distinct => |d| for (d.on orelse return .opaque_) |q| try qualNames(q, set),
        .window => |wd| {
            for (wd.partition_by) |q| try qualNames(q, set);
            for (wd.order_by) |k| try qualNames(k.field, set);
            for (wd.funcs) |f| {
                if (f.arg) |q| try qualNames(q, set);
                if (f.offset_expr) |e| if (!try exprNames(arena, e, set)) return .opaque_;
                if (f.default) |e| if (!try exprNames(arena, e, set)) return .opaque_;
            }
        },
        .join => |j| {
            for (j.left_keys, 0..) |q, i| {
                try qualNames(q, set);
                if (!j.pin(i).right) try qualNames(j.right_keys[i], set);
            }
            if (j.asof) |a| try qualNames(a.left, set);
            for (j.own_cols) |q| try qualNames(q, set);
            for (j.deferred) |d| {
                if (!try exprNames(arena, d.a, set)) return .opaque_;
                if (!d.b_right and !try exprNames(arena, d.b, set)) return .opaque_;
            }
            if (j.residual) |e| if (!try exprNames(arena, e, set)) return .opaque_;
        },
        .aggregate => |ag| {
            if (ag.by_rest != null) return .opaque_;
            for (ag.by) |q| try qualNames(q, set);
            for (ag.aggs) |a| if (a.arg) |e| if (!try exprNames(arena, e, set)) return .opaque_;
            return .defines;
        },
        .select => |items| {
            const through = Needs.passThrough(items) or (items.len == 1 and items[0] == .star_except);
            for (items) |it| switch (it) {
                .star, .star_except => if (!through) return .opaque_,
                .star_rename, .star_replace, .star_of => return .opaque_,
                .field => |q| try qualNames(q, set),
                .computed => |c| if (!try exprNames(arena, c.expr, set)) return .opaque_,
            };
            if (!through) return .defines;
        },
        else => return .opaque_,
    }
    return .passes;
}

/// The columns a read may hand on as dictionary codes only (`Column.codes_only`), of
/// the filters right after it and a GROUP BY after them. A column those filters read
/// only in conjuncts a filter answers per dictionary entry (`dict_filter`); the filter
/// spells out the rows it keeps for what follows, unless the stage after the filters
/// is a select or aggregate that names it nowhere (`keep`). A grouping key stays
/// spelled: a selective filter leaves the grouping fewer rows than the entries of
/// each dictionary it would read. And a grouping key no conjunct and no aggregate
/// argument names, which the grouping reads as codes. Every other use would want
/// the strings.
pub fn codesOnlyColumns(arena: std.mem.Allocator, after: []const ast.Stage) ![]const pqdecode.Codes {
    var i: usize = 0;
    while (i < after.len and after[i].node == .filter) i += 1;
    var conj = std.array_list.Managed(*const ast.Expr).init(arena);
    for (after[0..i]) |st| try ast.splitAnd(*const ast.Expr, st.node.filter, &conj);
    var used = std.StringHashMap(void).init(arena);
    var tested = std.array_list.Managed([]const u8).init(arena);
    for (conj.items) |c| {
        if (dict_filter.plannedColumn(c)) |q| {
            if (q.parts.len == 1) try tested.append(q.last()) else try qualNames(q, &used);
        } else if (!try exprNames(arena, c, &used)) return &.{};
    }
    var reads = std.StringHashMap(void).init(arena);
    const keeps = i < after.len and switch (after[i].node) {
        .aggregate => |ag| ag.by_rest == null and for (ag.aggs) |a| {
            if (a.arg) |e| if (!try exprNames(arena, e, &reads)) break false;
        } else for (ag.by) |q| {
            try qualNames(q, &reads);
        } else true,
        .select => (try stageReads(arena, after[i], &reads)) == .defines,
        else => false,
    };
    var out = std.array_list.Managed(pqdecode.Codes).init(arena);
    for (tested.items) |name| {
        if (used.contains(name) or codesNamed(out.items, name)) continue;
        try out.append(.{ .name = name, .keep = keeps and !reads.contains(name) });
    }
    if (i >= after.len or after[i].node != .aggregate) return out.items;
    const ag = after[i].node.aggregate;
    for (ag.aggs) |a| if (a.arg) |e| if (!try exprNames(arena, e, &used)) return out.items;
    for (ag.by) |q| {
        if (q.dollar or q.parts.len != 1 or used.contains(q.last()) or ast.nameIn(tested.items, q.last())) continue;
        try out.append(.{ .name = q.last(), .keep = true });
    }
    return out.items;
}

fn codesNamed(cs: []const pqdecode.Codes, name: []const u8) bool {
    for (cs) |c| if (std.mem.eql(u8, c.name, name)) return true;
    return false;
}

/// The names `e` reads, onto `set`; false when it reads columns it does not name.
pub fn exprNames(arena: std.mem.Allocator, e: *const ast.Expr, set: *std.StringHashMap(void)) !bool {
    if (ast.searchesRows(e)) return false;
    var quals = std.array_list.Managed(ast.QualName).init(arena);
    try refsOf(arena, e, &quals);
    for (quals.items) |q| try qualNames(q, set);
    return true;
}

/// The columns `e` reads: its references, and the columns a `search` of a `(a, b)`
/// list searches.
fn refsOf(arena: std.mem.Allocator, e: *const ast.Expr, out: *std.array_list.Managed(ast.QualName)) !void {
    try ast.fieldsOf(e, out);
    try ast.searchFields(arena, e, out);
}

fn qualNames(q: ast.QualName, set: *std.StringHashMap(void)) !void {
    if (q.dollar) return;
    for (q.parts) |p| try set.put(p, {});
    if (clashBase(q.last())) |b| try set.put(b, {});
}

/// `stages` with the select columns `after`, the stages reading their output, leave
/// unused dropped.
fn pruneFor(arena: std.mem.Allocator, stages: []const ast.Stage, after: []const ast.Stage) ![]const ast.Stage {
    if (stages.len == 0 or after.len == 0) return stages;
    const whole = try std.mem.concat(arena, ast.Stage, &.{ stages, after });
    const pruned = try pruneBelow(arena, whole, stages.len);
    return pruned[0 .. pruned.len - after.len];
}

/// `pruneSelects` where every source `stages` reads has columns known offline
/// (`pushdown.sourcesKnown`); elsewhere unchanged, so a column a database lacks still
/// reaches its read and fails there.
pub fn pruneKnown(env: *Env, stages_in: []const ast.Stage) ![]const ast.Stage {
    const stages = try markExplodes(env.arena, stages_in);
    if (!pushdown.sourcesKnown(env.arena, env.bindings, stages, env.tables)) return stages;
    return pruneSelects(env.arena, stages);
}

/// Each UNNEST given the names the stages after it read (`ast.Explode.used`), where
/// they are known, so the columns beside the list that nothing reads are not copied
/// onto every element's row: `UNNEST(JSON_EACH(f(doc)))` would otherwise carry the
/// whole `doc` once per element.
pub fn markExplodes(arena: std.mem.Allocator, stages: []const ast.Stage) ![]const ast.Stage {
    var out: ?[]ast.Stage = null;
    for (stages, 0..) |st, i| {
        if (st.node != .explode or st.node.explode.used != null) continue;
        const used = (try laterNames(arena, stages[i + 1 ..])) orelse continue;
        const names = try arena.alloc([]const u8, used.count());
        var it = used.keyIterator();
        var n: usize = 0;
        while (it.next()) |k| : (n += 1) names[n] = k.*;
        const o = out orelse try arena.dupe(ast.Stage, stages);
        o[i].node.explode.used = names;
        out = o;
    }
    return out orelse stages;
}

/// A select of `needs`, standing for what reads a joined side (its `rightNeeds`).
fn needsTail(arena: std.mem.Allocator, needs: []const []const u8) ![]const ast.Stage {
    const items = try arena.alloc(ast.SelectItem, needs.len);
    for (needs, items) |n, *it| it.* = .{ .field = .{ .parts = try arena.dupe([]const u8, &.{n}) } };
    const tail = try arena.alloc(ast.Stage, 1);
    tail[0] = .{ .node = .{ .select = items }, .pos = .{ .line = 0, .col = 0 } };
    return tail;
}

/// `x` for a right column renamed `x_r` or `x_r2` on clashing with a left one.
fn clashBase(n: []const u8) ?[]const u8 {
    const at = std.mem.lastIndexOf(u8, n, "_r") orelse return null;
    if (at == 0) return null;
    for (n[at + 2 ..]) |c| if (!std.ascii.isDigit(c)) return null;
    return n[0..at];
}

/// `column <op> value` conjuncts of a filter, AND-joined only, and the OR of
/// equalities on one column (`AnyOf`), usable to skip row groups from their
/// statistics: only the filters a read's rows meet before any stage that changes
/// which rows reach them (a LIMIT, a window's numbering) or names.
pub fn filterBounds(env: *Env, stages: []const ast.Stage) ![]pqdecode.Bound {
    var out = std.array_list.Managed(pqdecode.Bound).init(env.arena);
    for (stages) |st| {
        switch (st.node) {
            .filter => |e| try collectBounds(e, &out),
            .read, .ref, .sort => {},
            else => break,
        }
    }
    return out.toOwnedSlice();
}

fn collectBounds(e: *const ast.Expr, out: *std.array_list.Managed(pqdecode.Bound)) !void {
    const b = switch (e.*) {
        .binary => |x| x,
        else => return,
    };
    if (b.op == .@"and") {
        try collectBounds(b.l, out);
        try collectBounds(b.r, out);
        return;
    }
    if (b.op == .@"or") {
        var set = AnyOf{ .values = .init(out.allocator) };
        if (try set.gather(e) and set.values.items.len > 0) try out.append(.{ .column = set.column, .op = .in, .values = set.values.items });
        return;
    }
    const c = (try comparison(out.allocator, b)) orelse return;
    if (c.value != .null) try out.append(.{ .column = c.column, .op = c.op, .value = c.value });
}

/// The values of an OR whose every branch is an equality of one column with a
/// constant, as `x IN (…)` parses: a row it keeps holds one of them. A branch
/// against NULL is never true, so it adds none.
const AnyOf = struct {
    column: []const u8 = "",
    values: std.array_list.Managed(Value),

    /// Takes in `e`'s branches; false once one is anything else, which rows the
    /// values say nothing of may pass.
    fn gather(self: *AnyOf, e: *const ast.Expr) !bool {
        if (e.* != .binary) return false;
        const b = e.binary;
        if (b.op == .@"or") return try self.gather(b.l) and try self.gather(b.r);
        const c = (try comparison(self.values.allocator, b)) orelse return false;
        if (c.op != .eq) return false;
        if (self.column.len == 0) self.column = c.column;
        if (!std.mem.eql(u8, self.column, c.column)) return false;
        if (c.value != .null) try self.values.append(c.value);
        return true;
    }
};

const Comparison = struct { column: []const u8, op: pqdecode.Bound.Op, value: Value };

/// `b` as a column against a constant, whichever side of it the column is on, the
/// operator turned when it is on the right (`5 < x` is `x > 5`); null for any other
/// expression. A struct path (`doc.id`) names the leaf of that dotted name, whose
/// chunk statistics are its rows' values when no list lies above it; a read's own
/// table qualifier is stripped before this.
fn comparison(arena: std.mem.Allocator, b: ast.Expr.Binary) !?Comparison {
    const bop: pqdecode.Bound.Op = switch (b.op) {
        .lt => .lt,
        .le => .le,
        .gt => .gt,
        .ge => .ge,
        .eq => .eq,
        else => return null,
    };
    const col: ast.QualName, const other: *const ast.Expr, const at: pqdecode.Bound.Op = if (isColumn(b.l))
        .{ b.l.field, b.r, bop }
    else if (isColumn(b.r))
        .{ b.r.field, b.l, switch (bop) {
            .lt => .gt,
            .le => .ge,
            .gt => .lt,
            .ge => .le,
            .eq, .in => bop,
        } }
    else
        return null;
    const v = (try boundValue(arena, other)) orelse return null;
    return .{ .column = if (col.parts.len == 1) col.parts[0] else try std.mem.join(arena, ".", col.parts), .op = at, .value = v };
}

fn isColumn(e: *const ast.Expr) bool {
    return e.* == .field and !e.field.dollar;
}

/// What a column is compared with: a literal's own value, a quoted one as its
/// text; else, when it reads no column, the value it folds to as SQL pushdown folds
/// it (`CAST('2025-12-11' AS DATE)`, a DATE LET, `date_add(...)`, `1 + 2`). Null for
/// what does not fold.
fn boundValue(arena: std.mem.Allocator, e: *const ast.Expr) !?Value {
    return switch (e.*) {
        .int_lit => |x| .{ .int = x },
        .float_lit => |x| .{ .float = x },
        .dec_lit => |x| .{ .decimal = .{ .unscaled = x.unscaled, .scale = x.scale } },
        .str_lit => |x| .{ .string = x },
        else => try fold.value(arena, e),
    };
}

/// The Parquet file, local or remote, or the local folder or pattern, an ungrouped
/// aggregate reads straight off, which its footers may answer (`metaShortcut`), what
/// follows taking its one row; null for any other pipeline.
fn footerPath(stages: []const ast.Stage) ?[]const u8 {
    if (stages.len < 2 or !path_mod.takesRow(stages[2..])) return null;
    if (stages[0].node != .read or stages[1].node != .aggregate) return null;
    const rd = stages[0].node.read;
    if (!std.mem.eql(u8, rd.connector, "csv") or rd.held != null) return null;
    const path = switch (rd.form) {
        .path => |p| p,
        else => return null,
    };
    if (folder.isMany(path)) {
        if (std.mem.indexOf(u8, path, "://") != null) return null;
    } else if (!pqdecode.Reader.isPath(path)) return null;
    const ag = stages[1].node.aggregate;
    if (ag.by_rest != null or ag.by.len != 0 or ag.aggs.len == 0) return null;
    for (ag.aggs) |a| if (!path_mod.footerHolds(a)) return null;
    return path;
}

/// What one aggregate folds from file to file: a count's rows, a MIN's or MAX's
/// statistics.
const FooterFold = union(enum) { rows: i64, range: pqdecode.MinMax };

/// `agg`'s values from the footers of the Parquet `files`: `COUNT(*)` their rows,
/// `COUNT(col)` the rows less the column's NULLs (`fileNonNulls`), `MIN(col)` and
/// `MAX(col)` the column's over every row group's statistics (`fileMinMax`), each
/// file's folded into those before it (`mergeMinMax`); null as soon as one aggregate is
/// another, or a file cannot be opened, does not match the first one's columns as
/// its read would require (`schemaMismatch`) or lacks a column's statistics, so the
/// read then goes on as it would have. `project` is what the read decodes.
fn footersOf(env: *Env, files: []const []const u8, project: ?[]const []const u8, agg: ast.Stage) !?FooterAnswer {
    if (files.len == 0) return null;
    var r: analyze.Resolved = undefined;
    var first: types.Schema = undefined;
    var folds: []FooterFold = &.{};
    for (files, 0..) |f, k| {
        const rdr = pqheld.open(env, f, project) catch return null;
        defer if (!pqheld.giveBack(env, rdr)) rdr.close();
        if (k == 0) {
            var ad = analyze.Diag{};
            r = analyze.resolve(env.arena, rdr.schema, agg, env.params_expr, &ad) catch return null;
            first = rdr.schema;
            folds = try env.arena.alloc(FooterFold, r.plan.aggregate.aggs.len);
        } else if (pqdecode.schemaMismatch(env.arena, first, rdr.schema, project) != null) return null;
        for (r.plan.aggregate.aggs, folds) |ra, *acc| {
            if (ra.distinct) return null;
            const here: FooterFold = switch (ra.func) {
                .count => blk: {
                    const arg = ra.arg orelse break :blk .{ .rows = rdr.md.num_rows };
                    if (arg.* != .field) return null;
                    break :blk .{ .rows = pqdecode.fileNonNulls(rdr, arg.field.last()) orelse return null };
                },
                .min, .max => blk: {
                    const arg = ra.arg orelse return null;
                    if (arg.* != .field) return null;
                    const mm = pqdecode.fileMinMax(rdr, arg.field.last()) orelse return null;
                    break :blk .{ .range = .{ .min = try mm.min.own(env.arena), .max = try mm.max.own(env.arena) } };
                },
                else => return null,
            };
            acc.* = if (k == 0) here else switch (here) {
                .rows => |n| .{ .rows = acc.rows + n },
                .range => |mm| .{ .range = pqdecode.mergeMinMax(acc.range, mm) orelse return null },
            };
        }
    }
    const vals = try env.arena.alloc(Value, folds.len);
    for (r.plan.aggregate.aggs, folds, vals) |ra, acc, *out| out.* = switch (acc) {
        .rows => |n| .{ .int = n },
        .range => |mm| if (ra.func == .min) mm.min else mm.max,
    };
    return .{ .r = r, .vals = vals };
}

/// `agg`'s values from the footers `stages` reads: one Parquet file's, or a local
/// folder's or pattern's plain Parquet files' (not a lake table's, whose files the
/// log may delete rows of), opened and closed here; null when they do not answer.
/// A folder answered is listed afresh by a later read (`Env.forgetFolder`).
fn readFooter(env: *Env, stages: []const ast.Stage, path: []const u8) !?FooterAnswer {
    if (!folder.isMany(path)) return footersOf(env, (&path)[0..1], null, stages[1]);
    const rd = stages[0].node.read;
    const fr = (try resolveFolder(env, path, stages[0].hints)) orelse return null;
    if (fr.kind != .parquet or fr.table != null) return null;
    const fa = (try footersOf(env, fr.files, try readProjection(env, rd, stages[0].hints, stages[1..]), stages[1])) orelse return null;
    env.forgetFolder(path);
    return fa;
}

/// Whether the plan answers `stages` (their write left off) from Parquet footers
/// (`metaShortcut`), each MIN and MAX by statistics every row group holds: the lanes
/// leave such a read to the serial path, which reads no row and takes the answer
/// kept here (`Pipe.pq_footer`) rather than read the footers again.
pub fn footerAnswers(env: *Env, stages: []const ast.Stage) !bool {
    const path = footerPath(stages) orelse return false;
    if (env.pipe.pq_footer) |h| if (h.aggs.ptr == stages[1].node.aggregate.aggs.ptr and std.mem.eql(u8, h.path, path)) return true;
    const fa = (try readFooter(env, stages, path)) orelse return false;
    env.pipe.pq_footer = .{ .path = path, .aggs = stages[1].node.aggregate.aggs, .answer = fa };
    return true;
}

/// The answer `footerAnswers` kept for `agg` over `path`, taken so it serves once;
/// null when it kept none for them.
fn heldFooter(env: *Env, path: []const u8, agg: ast.Stage) ?FooterAnswer {
    const h = env.pipe.pq_footer orelse return null;
    if (h.aggs.ptr != agg.node.aggregate.aggs.ptr or !std.mem.eql(u8, h.path, path)) return null;
    env.pipe.pq_footer = null;
    return h.answer;
}

/// The one row of the ungrouped aggregate `stages` start with, when footers answer it.
fn metaShortcut(env: *Env, stages: []const ast.Stage) anyerror!?PipeRes {
    const path = footerPath(stages) orelse return null;
    const fa = heldFooter(env, path, stages[1]) orelse (try readFooter(env, stages, path)) orelse return null;
    const r = fa.r;
    const aggs = r.plan.aggregate.aggs;
    const vals = fa.vals;

    const out = r.out;
    const cols = try env.arena.alloc(column.Column, aggs.len);
    for (aggs, vals, cols) |ra, v, *c| {
        var bd = column.Builder.init(env.arena, ra.ty);
        try bd.append(v);
        c.* = try bd.finish();
    }

    const cs = try env.arena.create(ConstSource);
    cs.* = .{ .batch = .{ .schema = out, .columns = cols, .len = 1 }, .out = out };
    const scan = try env.arena.create(op.Scan);
    scan.* = .{ .src = .{ .ptr = cs, .vtable = &ConstSource.vtable } };
    if (env.src_name.len == 0) env.src_name = "parquet";
    return .{ .op = .{ .scan = scan }, .schema = out.* };
}

pub fn buildPipeline(env: *Env, stages_in: []const ast.Stage) anyerror!PipeRes {
    return buildPipelineWith(env, stages_in, null, false);
}

/// `buildPipeline` whose leading SQL read sends its query only on its first pull,
/// its schema taken from a `WHERE 1 = 0` probe (one per table and statement): for a
/// plan that may still read the table cut into key ranges and close this read
/// unread. A change-feed read opens as usual, as its query is the feed's.
pub fn buildPipelineLateLead(env: *Env, stages_in: []const ast.Stage) anyerror!PipeRes {
    return buildPipelineWith(env, stages_in, null, true);
}

/// A join's request that the pipeline's read take its keys: a SQL read opens late,
/// a Parquet one keeps its reader.
const LateReq = struct { want: keypush.Want, out: *?keypush.Taker };

/// The pipeline's own read taking the keys of the first join after it, which hands
/// it the right side's keys; `prefix` is what lies between them.
/// `later` for a join after the first, whose qualified keys name another side's
/// columns and never reach the read.
pub const ProbeTake = struct { late: keypush.Taker, prefix: []const ast.Stage, later: bool = false };

/// The first join after `stages[0]` whose right side's keys narrow this SQL or
/// Parquet read: only filters and selects between, a kind that drops unmatched left
/// rows, and a right side that is not itself taking the left side's keys.
fn probeTaker(env: *Env, stages: []const ast.Stage) !?struct { idx: usize, want: keypush.Want } {
    for (stages[1..], 1..) |st, i| switch (st.node) {
        .filter, .select => {},
        .join => |j| {
            if (keypush.disabled(st.hints) or !keypush.leftMayNarrow(j)) return null;
            const want = (try keypush.takerFor(env, stages[0..i])) orelse return null;
            if (try rightTakes(env, j, st.hints)) return null;
            if (want == .parquet and try rightTakesParquet(env, j, st.hints)) return null;
            return .{ .idx = i, .want = want };
        },
        else => return null,
    };
    return null;
}

/// Whether the join's right side is a SQL read that takes the left side's keys.
pub fn rightTakes(env: *Env, j: ast.Join, hints: []const ast.Hint) !bool {
    if (keypush.disabled(hints) or !keypush.rightMayNarrow(j)) return false;
    const b = env.bindings.get(j.binding) orelse return false;
    return keypush.sqlDialect(env, try inlineHeadBindings(env, try j.rightStages(env.arena, b.stages))) != null;
}

fn rightTakesParquet(env: *Env, j: ast.Join, hints: []const ast.Hint) !bool {
    if (keypush.disabled(hints) or !keypush.rightMayNarrow(j)) return false;
    const b = env.bindings.get(j.binding) orelse return false;
    return keypush.parquetSide(env, try inlineHeadBindings(env, try j.rightStages(env.arena, b.stages)));
}

const Taken = struct { src: @import("../exec/driver.zig").Source, taker: ?keypush.Taker, own: OwnParquet = .{} };

/// The pipeline's read opened to take a join's keys: a SQL read late, a Parquet one
/// as usual with its reader or folder kept. No taker when it did not open as Parquet.
fn openTaker(env: *Env, stages: []const ast.Stage, want: keypush.Want) !Taken {
    const rd = stages[0].node.read;
    switch (want) {
        .sql => |d| {
            const l = try keypush.LateSql.open(env, rd, stages[0].hints, d);
            return .{ .src = l.source(), .taker = .{ .sql = l } };
        },
        .parquet => {
            const r0 = env.pipe.pq_reader;
            const f0 = env.pipe.pq_folder;
            const src = try openSourceProjected(env, rd, stages[0].hints, try readProjection(env, rd, stages[0].hints, stages[1..]), try filterBounds(env, stages[1..]));
            const pk = try env.arena.create(keypush.ParquetKeys);
            pk.* = .{ .arena = env.arena };
            if (env.pipe.pq_reader != r0) pk.reader = env.pipe.pq_reader;
            if (env.pipe.pq_folder != f0) pk.folder = env.pipe.pq_folder;
            if (pk.reader == null and pk.folder == null) return .{ .src = src, .taker = null };
            return .{ .src = src, .taker = .{ .parquet = pk }, .own = .{ .reader = pk.reader, .folder = pk.folder } };
        },
    }
}

fn buildPipelineWith(env: *Env, stages_in: []const ast.Stage, late_req: ?LateReq, late_lead: bool) anyerror!PipeRes {
    if (stack.exhausted()) return planErr(env.diag, stack.message);
    var ld = analyze.Diag{};
    const bound = analyze.bindLimits(env.arena, stages_in, env.params_expr, &ld) catch |e| return aErr(env, &ld, e);
    const stages = try projectSqlRead(env, bound);
    if (stages.len == 0) return planErr(env.diag, "empty pipeline");
    const answered = try metaShortcut(env, stages);

    var current: op.Op = undefined;
    var schema: types.Schema = undefined;
    var take: ?ProbeTake = null;
    var take_at: usize = 0;
    var own: OwnParquet = .{};
    var join_lefts = std.array_list.Managed(JoinLeft).init(env.arena);

    if (answered) |r| {
        current = r.op;
        schema = r.schema;
    } else switch (stages[0].node) {
        .read => |rd| if (try heldRows(env, rd, if (rd.held != null) try readProjection(env, rd, stages[0].hints, stages[1..]) orelse if (rd.projected or rd.cols.len > 0) rd.cols else null else null)) |m| {
            const ms = try env.arena.create(MemSource);
            ms.* = .{ .m = m };
            const scan = try env.arena.create(op.Scan);
            scan.* = .{ .src = ms.source() };
            current = .{ .scan = scan };
            schema = m.schema;
        } else {
            const raw = if (late_req) |lr| blk: {
                const t = try openTaker(env, stages, lr.want);
                lr.out.* = t.taker;
                own = t.own;
                break :blk t.src;
            } else if (try probeTaker(env, stages)) |pt| blk: {
                const t = try openTaker(env, stages, pt.want);
                if (t.taker) |tk| {
                    take = .{ .late = tk, .prefix = stages[1..pt.idx] };
                    take_at = pt.idx;
                }
                own = t.own;
                break :blk t.src;
            } else if (if (late_lead and !changes.asked(stages[0].hints)) keypush.sqlDialect(env, stages[0..1]) else null) |d|
                (try keypush.LateSql.open(env, rd, stages[0].hints, d)).source()
            else blk: {
                const before = env.pipe.pq_reader;
                const before_folder = env.pipe.pq_folder;
                const s = try openSourceProjected(env, rd, stages[0].hints, try readProjection(env, rd, stages[0].hints, stages[1..]), try filterBounds(env, stages[1..]));
                if (env.pipe.pq_reader) |pr| if (pr != before) {
                    pr.codes_only = try codesOnlyColumns(env.arena, stages[1..]);
                    own.reader = pr;
                };
                if (env.pipe.pq_folder) |f| if (f != before_folder) {
                    f.codes_only = try codesOnlyColumns(env.arena, stages[1..]);
                    own.folder = f;
                };
                break :blk s;
            };
            const cs = try env.arena.create(obs.CountingSource);
            cs.* = .{ .inner = raw, .count = env.rows_read };
            const src = cs.source();
            try env.sources.append(src);
            if (env.src_name.len == 0) env.src_name = sourceLabel(env, rd, stages[0].hints);
            const scan = try env.arena.create(op.Scan);
            scan.* = .{ .src = src, .request = env.takeRequest() };
            current = .{ .scan = scan };
            schema = src.schema();
        },
        .ref => |name| {
            if (env.materialized.get(name)) |m| {
                const ms = try env.arena.create(MemSource);
                ms.* = .{ .m = m };
                const scan = try env.arena.create(op.Scan);
                scan.* = .{ .src = ms.source() };
                current = .{ .scan = scan };
                schema = m.schema;
            } else {
                const b = (try stampedBinding(env, name)) orelse
                    return planErr(env.diag, try msgfmt.allocPrint(env.arena, "unknown binding `{s}`", .{name}));
                const r = if (b.stages.len == 1 and b.stages[0].node == .union_)
                    try buildUnion(env, b.stages[0].node.union_, b.stages[0].hints, stages[1..])
                else
                    try buildPipeline(env, try prepareSide(env, (try windowTopK(env.arena, b.stages, stages[1..])) orelse b.stages, stages[1..]));
                current = r.op;
                schema = r.schema;
            }
        },
        .union_ => |u| {
            const r = try buildUnion(env, u, stages[0].hints, stages[1..]);
            current = r.op;
            schema = r.schema;
        },
        else => return planErr(env.diag, "a pipeline must start with `read`, `union`, or a binding reference"),
    }
    if (answered == null) current.stampNew(profile.keyOf(stages[0].pos));

    var si: usize = if (answered == null) 1 else 2;
    while (si < stages.len) : (si += 1) {
        const stage = stages[si];
        if (stage.node == .sort and si + 1 < stages.len and stages[si + 1].node == .limit and op.TopN.fits(stages[si + 1].node.limit)) {
            const target = try topNTarget(env.arena, own, stages[0..si], join_lefts.items, stage.node.sort);
            const r = try buildTopN(env, try resolveAt(env, schema, stage), stages[si + 1].node.limit, current, target);
            current = r.op;
            schema = r.schema;
            current.stampNew(profile.keyOf(stage.pos));
            si += 1;
            continue;
        }
        if (stage.node == .join) {
            const tk: ?ProbeTake = if (take) |t| blk: {
                if (si == take_at) break :blk t;
                if (t.late != .sql or keypush.disabled(stage.hints) or !keypush.leftMayNarrow(stage.node.join) or !keypush.laterReach(stages[0..si])) break :blk null;
                var lt = t;
                lt.later = true;
                break :blk lt;
            } else null;
            const j = try joinorder.buildAt(env, stages, si, current, schema, tk);
            if (own.reader != null or own.folder != null) try join_lefts.append(.{ .from = si, .to = j.next, .schema = schema });
            current = j.res.op;
            schema = j.res.schema;
            current.stampNew(profile.keyOf(stage.pos));
            si = j.next - 1;
            continue;
        }
        const r = try buildStage(env, stage, current, schema);
        current = r.op;
        schema = r.schema;
        current.stampNew(profile.keyOf(stage.pos));
        if (env.profile != null) switch (current) {
            .project => |p| if (stage.node == .select) {
                p.label = try profile.stageText(env.arena, stage);
            },
            .filter => |f| if (stage.node == .filter) {
                f.label = try profile.stageText(env.arena, stage);
            },
            else => {},
        };
    }
    try runtime_filters.wire(env.arena, &current);
    return .{ .op = current, .schema = schema };
}

/// The Parquet file or folder a pipeline's own head read opened, the one read whose
/// row groups a top-N over that pipeline may skip.
const OwnParquet = struct { reader: ?*pqdecode.Reader = null, folder: ?*pqdecode.Folder = null };

/// Where a top-N publishes its running K-th-best bound: its own read, and the
/// column the one sort key is there.
pub const TopNTarget = struct { own: OwnParquet, column: []const u8 };

/// The left input of the join stages `from..to` that planning built at once (a
/// reordered chain), whose columns pass through those joins under their own names.
const JoinLeft = struct { from: usize, to: usize, schema: types.Schema };

/// The target for a top-N sorting `s` after `stages` (the pipeline's head read and
/// what follows it up to the sort), or null. A group's statistics bound a column of
/// the file, so the key must be one of the head read's columns, carried unchanged
/// through filters, selects (`keypush.traceKey`) and joins that pass every left row
/// on as it is (`keepsLeftRows`), the key a column of the join's left input
/// (`lefts`). Another read of the pipeline, an aggregate, or a key computed or
/// renamed from another column would skip groups holding rows that still beat the
/// bound; so would a right or full join, whose unmatched right rows depend on the
/// left rows skipped.
fn topNTarget(arena: std.mem.Allocator, own: OwnParquet, stages: []const ast.Stage, lefts: []const JoinLeft, s: ast.Sort) !?TopNTarget {
    if (own.reader == null and own.folder == null) return null;
    if (s.keys.len != 1 or s.keys[0].position != 0 or s.keys[0].field.parts.len != 1) return null;
    var col = s.keys[0].field.last();
    var i = stages.len;
    while (i > 1) {
        i -= 1;
        switch (stages[i].node) {
            .filter => {},
            .select => {
                const e = (try keypush.traceKey(arena, stages[i .. i + 1], col)) orelse return null;
                col = (try keypush.plainColumns(arena, &.{e}))[0] orelse return null;
            },
            .join => |j| {
                if (!keepsLeftRows(j.kind)) return null;
                const left = for (lefts) |l| {
                    if (i >= l.from and i < l.to) break l.schema;
                } else return null;
                if (left.indexOf(col) == null) return null;
            },
            else => return null,
        }
    }
    return .{ .own = own, .column = col };
}

/// Whether a join's output holds each left row's columns as they were, and only
/// rows made from left rows, so dropping left rows drops only rows made from them.
fn keepsLeftRows(kind: ast.JoinKind) bool {
    return switch (kind) {
        .inner, .left, .semi, .anti, .cross, .asof, .asof_left => true,
        .right, .full => false,
    };
}

/// A top-N over `child`, publishing its running K-th-best bound to `target`'s read,
/// which then skips row groups its statistics rule out. `srt` is the sort's record.
pub fn buildTopN(env: *Env, srt: analyze.Resolved, lim: ast.Limit, child: op.Op, target: ?TopNTarget) anyerror!PipeRes {
    const arena = env.arena;
    const s = srt.stage.node.sort;
    const o = try arena.create(op.TopN);
    o.* = .{ .child = child, .in_schema = srt.in, .keys = srt.plan.sort, .count = lim.count, .offset = lim.offset, .state = arena, .gpa = env.gpa };
    if (target) |tg| {
        const t = try arena.create(Threshold);
        t.* = .{ .column = tg.column, .desc = s.keys[0].desc, .nulls_first = s.keys[0].nulls_first };
        if (tg.own.reader) |pr| pr.threshold = t;
        if (tg.own.folder) |f| f.threshold = t;
        o.threshold = t;
    }
    return .{ .op = .{ .top_n = o }, .schema = srt.in.* };
}

pub fn readName(rd: ast.Read) []const u8 {
    return switch (rd.form) {
        .table => |q| q.last(),
        else => "",
    };
}

pub const synthReconcile = @import("plan/union.zig").synthReconcile;
pub const unionSpecs = @import("plan/union.zig").unionSpecs;
pub const branchWhere = @import("plan/union.zig").branchWhere;
pub const canonOf = @import("plan/union.zig").canonOf;
pub const unionCanon = @import("plan/union.zig").unionCanon;
pub const setOpName = @import("plan/union.zig").setOpName;
const windowTopK = @import("plan/union.zig").windowTopK;
pub const unionExceptNames = @import("plan/union.zig").unionExceptNames;
const buildUnion = @import("plan/union.zig").buildUnion;
pub const discoverRows = @import("plan/discover.zig").discoverRows;
pub const discoverRowsPipeline = @import("plan/discover.zig").discoverRowsPipeline;
pub const discoverRowsJson = @import("plan/discover.zig").discoverRowsJson;

pub fn buildStage(env: *Env, stage: ast.Stage, child: op.Op, schema: types.Schema) anyerror!PipeRes {
    errdefer env.diag.stamp(stage.pos);
    if (stage.node == .join) return buildJoin(env, stage.node.join, stage.hints, schema, child, null);
    if (stage.node == .window) if (try withoutUnread(env.arena, stage, schema)) |w| {
        if (w.node.window.funcs.len == 0) return .{ .op = child, .schema = schema };
        return buildOp(env, try resolveAt(env, schema, w), child);
    };
    return buildOp(env, try resolveAt(env, schema, stage), child);
}

/// The grouped aggregate a LIMIT reads straight, or through projections that only
/// pass columns on, whose every result finishes without fail: its emit may stop at
/// the limit, as no group past it could have changed the answer or failed.
fn cappedAggregate(child: op.Op) ?*op.Aggregate {
    var cur = child;
    while (cur == .project) {
        for (cur.project.cols) |c| if (c.source != .passthrough) return null;
        cur = cur.project.child;
    }
    if (cur != .aggregate) return null;
    const ag = cur.aggregate;
    if (ag.by.len == 0 or !op.Aggregate.finishesAlways(ag.aggs)) return null;
    return ag;
}

/// The operator record `r` stands for over `child`. A window's `$param` offsets and
/// LAG/LEAD defaults are folded here, from the run's values.
pub fn buildOp(env: *Env, r: analyze.Resolved, child: op.Op) anyerror!PipeRes {
    errdefer env.diag.stamp(r.stage.pos);
    const arena = env.arena;
    const o: op.Op = switch (r.plan) {
        .filter, .project, .explode => try mapOp(arena, env.errctx, r, child),
        .lookup => |lp| .{ .lookup = try @import("run/lookup.zig").build(env, r.stage.node.lookup, lp, child, r.out) },
        .limit => blk: {
            const lim = r.stage.node.limit;
            if (!lim.with_ties and lim.count_expr == null and lim.offset_expr == null) if (cappedAggregate(child)) |ag| {
                ag.emit_cap = lim.count +| lim.offset;
            };
            const l = try arena.create(op.Limit);
            l.* = .{ .child = child, .remaining = lim.count, .to_skip = lim.offset };
            break :blk .{ .limit = l };
        },
        .distinct => |keys| blk: {
            const d = try arena.create(op.Distinct);
            const st = try ownState(env);
            d.* = .{ .child = child, .in_schema = r.in, .keys = keys, .state = st.allocator(), .own_state = st, .gpa = env.gpa, .err = env.errctx, .space = env.space, .spill_at = env.op_memory };
            break :blk .{ .distinct = d };
        },
        .sort => |ks| blk: {
            const so = try arena.create(op.Sort);
            so.* = .{ .child = child, .in_schema = r.in, .keys = ks, .threads = env.pipe.threads, .space = env.space, .spill_at = env.op_memory, .gpa = env.gpa, .adopt_input = heldInput(child) };
            break :blk .{ .sort = so };
        },
        .window => |wp| blk: {
            const wd = r.stage.node.window;
            const pk = try arena.alloc(op.Sort.Key, wp.part.len);
            for (wp.part, pk) |idx, *k| k.* = .{ .idx = idx, .desc = false, .nulls_first = false };
            const ok = try arena.alloc(op.Sort.Key, wp.ord.len);
            for (wd.order_by, wp.ord, ok) |sk, idx, *k| k.* = .{ .idx = idx, .desc = sk.desc, .nulls_first = sk.nulls_first };
            const funcs = try arena.dupe(op.Window.Func, wp.funcs);
            for (wd.funcs, funcs, 0..) |f, *out, i| {
                if (f.offset_expr) |e| {
                    var od = analyze.Diag{};
                    out.offset = analyze.windowOffset(arena, f, try analyze.substExpr(arena, e, env.params_expr), &od) catch |err| return aErr(env, &od, err);
                }
                const d = f.default orelse continue;
                const q = f.arg orelse continue;
                const ty = r.out.fields[r.in.fields.len + i].ty;
                out.default = switch (try analyze.lagDefault(arena, try analyze.substExpr(arena, d, env.params_expr), q, ty)) {
                    .value => |v| v,
                    .problem => |why| return planErr(env.diag, why),
                };
            }
            const w = try arena.create(op.Window);
            w.* = .{
                .child = child,
                .in_schema = r.in,
                .out_schema = r.out,
                .part = pk,
                .ord = ok,
                .funcs = funcs,
                .range = wp.range,
                .err = env.errctx,
                .top_k = wd.top_k,
                .gpa = env.gpa,
                .threads = env.pipe.threads,
                .adopt_input = heldInput(child),
                .space = env.space,
                .spill_at = env.op_memory,
            };
            break :blk .{ .window = w };
        },
        .aggregate => |ag| blk: {
            const a = try arena.create(op.Aggregate);
            const st = try ownState(env);
            a.* = .{ .child = child, .in_schema = r.in, .by = ag.by, .aggs = ag.aggs, .out_schema = r.out, .err = env.errctx, .state = st.allocator(), .own_state = st, .gpa = env.gpa, .space = env.space, .spill_at = env.op_memory, .on_empty = r.stage.node.aggregate.on_empty };
            break :blk .{ .aggregate = a };
        },
    };
    return .{ .op = o, .schema = r.out.* };
}

/// Whether `child` scans a materialized binding, whose batches a sort or window may
/// hold as they are rather than copy a second time.
fn heldInput(child: op.Op) bool {
    return child == .scan and MemSource.holds(child.scan.src);
}

pub fn buildProject(env: *Env, items: []const ast.SelectItem, in_schema: types.Schema, child: op.Op) anyerror!PipeRes {
    const r = try resolveAt(env, in_schema, .{ .node = .{ .select = items }, .pos = .{ .line = 0, .col = 0 } });
    return .{ .op = try mapOp(env.arena, env.errctx, r, child), .schema = r.out.* };
}

/// A grouping operator's own state arena on the run's gpa, freed by the operator's
/// `release` when its statement or loop row is done: on the plan arena, every
/// row of a sequential FOR EACH kept its groups until the run ended.
fn ownState(env: *Env) !*std.heap.ArenaAllocator {
    const st = try env.arena.create(std.heap.ArenaAllocator);
    st.* = std.heap.ArenaAllocator.init(env.gpa);
    return st;
}

pub fn joinBuildCap(env: *Env, hints: []const ast.Hint) !usize {
    for (hints) |h| {
        if (!std.mem.eql(u8, h.key, "max_build")) continue;
        return switch (try options.maxBuild(env.arena, h)) {
            .bytes => |cap| cap,
            .problem => |why| planErr(env.diag, why),
        };
    }
    return op.join_build_byte_cap;
}

/// Replace the binding chain at the head of `stages` with the stages it stands for —
/// a binding over a read, or over another binding — except a materialized binding
/// or one holding a window (`windowTopK` needs it apart).
pub fn inlineHeadBindings(env: *Env, stages_in: []const ast.Stage) ![]const ast.Stage {
    var stages = stages_in;
    var n: usize = 0;
    while (stages[0].node == .ref and n < 16) : (n += 1) {
        const name = stages[0].node.ref;
        if (env.materialized.contains(name)) break;
        const b = (try stampedBinding(env, name)) orelse break;
        if (b.stages.len == 0 or (b.stages[0].node != .read and b.stages[0].node != .ref)) break;
        for (b.stages) |st| {
            if (st.node == .window) return stages;
        }
        const joined = try env.arena.alloc(ast.Stage, b.stages.len + stages.len - 1);
        @memcpy(joined[0..b.stages.len], b.stages);
        @memcpy(joined[b.stages.len..], stages[1..]);
        stages = joined;
    }
    return stages;
}

/// `stages` as a statement of their own, run without `renderBound` (a query LET, a
/// FOR EACH discovery): `env.now_us` set to a fresh instant and stamped on them.
pub fn ownClock(env: *Env, stages: []const ast.Stage) ![]const ast.Stage {
    const at = std.time.microTimestamp();
    env.now_us = at;
    return ast.stampClock(env.arena, stages, at);
}

/// The binding `name` as the statement planning it runs it: its `now()` and
/// `today()` on the statement's instant, not the one the binding was rendered at.
pub fn stampedBinding(env: *Env, name: []const u8) !?ast.Pipeline {
    var b = env.bindings.get(name) orelse return null;
    if (env.now_us) |at| b.stages = try ast.stampClock(env.arena, b.stages, at);
    return b;
}

/// The implicit pushdown: the contiguous WHERE right after a SQL read, translated
/// into that read's own query. A query read has no catalog to tell its text columns,
/// so a text function there costs one zero-row probe for the read's schema.
pub fn descendLeadingWhere(env: *Env, stages: []const ast.Stage) ![]const ast.Stage {
    if (stages[0].node != .read) return stages;
    const arena = env.arena;
    const rd = stages[0].node.read;
    const conn = env.connections.get(rd.connector) orelse return stages;
    const d = (sqlConnInfo(conn) orelse return stages).dialect;
    if (!sql_read.pushableRead(d, rd)) return stages;
    const facts = try factsIfWanted(env, rd, d, stages[1..], .{ .fields = &.{} }, false, .superset);
    var wanted = false;
    var found = try pushdown.serialWhereWith(arena, d, stages, facts, &wanted);
    if (wanted and facts == null and rd.form != .table) {
        var probe = rd;
        probe.where = "1 = 0";
        probe.cols = &.{};
        if (sql_read.probedSchema(env, probe, stages[0].hints)) |schema| {
            found = try pushdown.serialWhereTyped(arena, d, stages, schema);
        } else |_| {}
    }
    const extra = found orelse return stages;
    const out = try arena.dupe(ast.Stage, stages);
    var nrd = rd;
    nrd.where = if (rd.where.len > 0)
        try msgfmt.allocPrint(arena, "({s}) AND ({s})", .{ rd.where, extra })
    else
        extra;
    out[0].node = .{ .read = nrd };
    return out;
}

/// A join's right side readied like a query's head pipeline, with filters moved
/// and the SQL read narrowed, so a joined CTE no longer reads its whole table.
pub fn prepareJoinSide(env: *Env, stages_in: []const ast.Stage) ![]const ast.Stage {
    return prepareSide(env, stages_in, &.{});
}

/// `prepareJoinSide`, the select columns `after` (the stages reading the side's
/// output) leaves unused dropped before the read is narrowed to what remains.
fn prepareSide(env: *Env, stages_in: []const ast.Stage, after: []const ast.Stage) ![]const ast.Stage {
    if (stages_in.len == 0) return stages_in;
    var stages = try settle(env, try inlineHeadBindings(env, stages_in), env.bindings);
    if (try pushdown.hoistFilters(env.arena, env.gpa, stages, env.bindings, env.tables)) |h| stages = h;
    if (pushdown.sourcesKnown(env.arena, env.bindings, stages, env.tables)) stages = try pruneFor(env.arena, stages, after);
    stages = try projectSqlRead(env, stages);
    return descendLeadingWhere(env, stages);
}

/// The build-side bytes past which a join spills: its `max_build` when given,
/// else the run's per-operator memory.
pub fn joinSpillAt(env: *Env, hints: []const ast.Hint) !usize {
    for (hints) |h| {
        if (std.mem.eql(u8, h.key, "max_build")) return joinBuildCap(env, hints);
    }
    return env.op_memory;
}

/// Whether the serial join could spill where a lane's in-memory index cannot:
/// there is a scratch space and the join is neither NOT IN nor CROSS.
pub fn joinMaySpill(env: *Env, j: ast.Join) bool {
    return env.space != null and !j.null_aware and j.kind != .cross;
}

/// The cap a lane's shared index is built under: the spill threshold where the
/// serial join could spill instead, so a larger build side falls back to it.
pub fn laneJoinCap(env: *Env, j: ast.Join, hints: []const ast.Hint) !usize {
    return if (joinMaySpill(env, j)) joinSpillAt(env, hints) else hashJoinCap(env, j, hints);
}

/// A hash join's in-memory cap: NOT IN, which never spills, fails past the spill
/// threshold; every other join holds up to `max_build` or the 4 GiB default.
fn hashJoinCap(env: *Env, j: ast.Join, hints: []const ast.Hint) !usize {
    return if (j.null_aware) joinSpillAt(env, hints) else joinBuildCap(env, hints);
}

fn buildJoin(env: *Env, j: ast.Join, hints: []const ast.Hint, left_schema: types.Schema, probe: op.Op, take: ?ProbeTake) anyerror!PipeRes {
    const a = try assembleJoin(env, j, hints, try joinSide(env, j, hints, null), left_schema, probe, take);
    if (a.other) |r| return r;
    return .{ .op = .{ .join = a.o }, .schema = a.schema };
}

pub const JoinSide = struct { rstages: []const ast.Stage, build: PipeRes, right_late: ?keypush.Taker };

/// A join's right side, planned, with its SQL or Parquet read when that read takes
/// the left side's keys. `after` is what follows the join in its pipeline, when
/// known: a SQL table read then asks only for the columns those stages may take.
pub fn joinSide(env: *Env, j: ast.Join, hints: []const ast.Hint, after: ?[]const ast.Stage) anyerror!JoinSide {
    const rstages = try rightStagesFor(env, j, after);
    var right_late: ?keypush.Taker = null;
    const a_want: ?keypush.Want = if (keypush.disabled(hints) or !keypush.rightMayNarrow(j))
        null
    else
        try keypush.takerFor(env, rstages);
    const build = if (a_want) |w|
        try buildPipelineWith(env, rstages, .{ .want = w, .out = &right_late }, false)
    else
        try buildPipeline(env, rstages);
    return .{ .rstages = rstages, .build = build, .right_late = right_late };
}

/// A join's right side prepared to be planned: when `after` (what follows the join)
/// is known, narrowed to the columns the join and those stages may take, so a read
/// decodes or fetches no other column.
pub fn rightStagesFor(env: *Env, j: ast.Join, after: ?[]const ast.Stage) ![]const ast.Stage {
    const bstages = (try joinBindingStages(env, j)) orelse
        return planErr(env.diag, try msgfmt.allocPrint(env.arena, "unknown binding `{s}` in join", .{j.binding}));
    const needs = if (after) |rest| try rightNeeds(env, j, rest) else null;
    const tail: []const ast.Stage = if (needs) |n| try needsTail(env.arena, n) else &.{};
    var rstages = try prepareSide(env, try j.rightStages(env.arena, bstages), tail);
    if (needs) |n| {
        rstages = try projectJoinedSqlRead(env, rstages, n);
        rstages = try projectJoinedFileRead(env, rstages, n);
    }
    return rstages;
}

/// A joined side's file read, with nothing but filters after it, asked for only the
/// columns those filters and `needs` name. `needs` holds the other side's names too,
/// which the Parquet, Arrow and CSV readers pass over as names they lack, so no
/// probe of the file is needed; the other formats read every column regardless.
fn projectJoinedFileRead(env: *Env, stages: []const ast.Stage, needs: []const []const u8) ![]const ast.Stage {
    if (stages.len == 0 or stages[0].node != .read) return stages;
    const rd = stages[0].node.read;
    if (rd.form != .path or rd.cols.len > 0 or !std.mem.eql(u8, rd.connector, "csv")) return stages;
    for (stages[1..]) |st| if (st.node != .filter) return stages;
    const cols = (try projectedColumns(env, try std.mem.concat(env.arena, ast.Stage, &.{ stages[1..], try needsTail(env.arena, needs) }))) orelse return stages;
    if (cols.len == 0) return stages;
    const out = try env.arena.dupe(ast.Stage, stages);
    var nrd = rd;
    nrd.cols = try @import("connect/sql_read.zig").plainNames(env.arena, cols);
    nrd.projected = true;
    out[0].node = .{ .read = nrd };
    return out;
}

/// The stages a join's right side starts from: a reference to its binding when the
/// binding is held in memory (`run/output.zig` ran it on lanes first), else the
/// binding's own; null for an unknown binding.
pub fn joinBindingStages(env: *Env, j: ast.Join) !?[]const ast.Stage {
    const b = (try stampedBinding(env, j.binding)) orelse return null;
    if (!env.materialized.contains(j.binding)) return b.stages;
    const one = try env.arena.alloc(ast.Stage, 1);
    one[0] = .{ .node = .{ .ref = j.binding }, .pos = b.pos };
    return one;
}

/// A hash join (`o`), or the plan of one the hash join does not run (`other`): a
/// nested loop for a join with no key, an ASOF join.
pub const Assembled = struct { o: *op.Join = undefined, schema: types.Schema, other: ?PipeRes = null };

/// The join as written over a planned right side: `probe` streams, the right side
/// is indexed, and the output is the left columns then the right.
pub fn assembleJoin(env: *Env, j: ast.Join, hints: []const ast.Hint, side: JoinSide, left_schema: types.Schema, probe: op.Op, take: ?ProbeTake) anyerror!Assembled {
    const arena = env.arena;
    const rstages = side.rstages;
    const build = side.build;
    const right_late = side.right_late;

    var ad = analyze.Diag{};
    const jr = analyze.resolveJoin(arena, left_schema, build.schema, j, env.params_expr, &ad) catch |e| return aErr(env, &ad, e);
    const prep = jr.keys;
    const out = try schemaPtr(arena, jr.plan.schema);
    const probe_chain = try chainOps(arena, env.errctx, jr.left.recs, probe);
    const build_chain = try chainOps(arena, env.errctx, jr.right.recs, build.op);
    if (jr.plan.asof) |ap| return .{ .schema = out.*, .other = try buildAsofJoin(env, jr, ap, hints, out, probe_chain, build_chain) };
    if (prep.join.keyless()) return .{ .schema = out.*, .other = try buildNLJoin(env, jr, hints, out, probe_chain, build_chain) };
    const o = try arena.create(op.Join);
    o.* = .{
        .probe = probe_chain,
        .build = build_chain,
        .index = null,
        .left_keys = jr.plan.lks,
        .right_keys = jr.plan.rks,
        .left_schema = jr.left.out,
        .right_schema = jr.right.out,
        .out_schema = out,
        .kind = j.kind,
        .null_aware = j.null_aware,
        .state = arena,
        .err = env.errctx,
        .build_cap = try hashJoinCap(env, j, hints),
        .threads = env.pipe.threads,
        .space = env.space,
        .spill_at = try joinSpillAt(env, hints),
        .name = if (j.alias.len > 0) j.alias else j.binding,
        .filter_off = runtime_filters.disabled(hints),
    };
    if (jr.residual) |rp| {
        o.residual = rp.pred;
        o.pair_schema = try schemaPtr(arena, rp.schema);
    }
    const right_takes = if (right_late) |rl| rl == .sql or take == null else false;
    if (right_takes) {
        if (try keyExprs(arena, try std.mem.concat(arena, ast.Stage, &.{ rstages[1..], prep.right }), jr.right.out.*, jr.plan.rks)) |ex| {
            o.push_build = try right_late.?.bind(ex);
            o.push_build_yields = right_late.? == .parquet;
        }
    } else if (take) |t| {
        if (try keyExprs(arena, try std.mem.concat(arena, ast.Stage, &.{ t.prefix, prep.left }), jr.left.out.*, jr.plan.lks)) |ex| {
            if (t.later) for (prep.join.left_keys, jr.plan.lks, @constCast(ex)) |q, at, *e| {
                if (q.parts.len > 1 or jr.left.out.fields[at].rel.len > 0) e.* = null;
            };
            for (ex) |e| if (e != null) {
                o.push_probe = try t.late.bind(ex);
                break;
            };
        }
    }
    return .{ .o = o, .schema = out.* };
}

/// An ASOF join: its right side indexed by its `=` keys, each key's rows sorted by
/// the inequality, under the join's build cap; it takes no key pushdown and never
/// spills.
fn buildAsofJoin(env: *Env, jr: analyze.JoinResolved, ap: analyze.AsofPlan, hints: []const ast.Hint, out: *const types.Schema, probe: op.Op, build: op.Op) anyerror!PipeRes {
    const o = try env.arena.create(op.AsofJoin);
    o.* = .{
        .probe = probe,
        .build = build,
        .left_keys = jr.plan.lks,
        .right_keys = jr.plan.rks,
        .left_on = ap.l,
        .right_on = ap.r,
        .op = ap.op,
        .outer = jr.keys.join.kind == .asof_left,
        .gate = jr.gate,
        .left_schema = jr.left.out,
        .right_schema = jr.right.out,
        .out_schema = out,
        .state = env.arena,
        .err = env.errctx,
        .build_cap = try joinBuildCap(env, hints),
        .threads = env.pipe.threads,
    };
    return .{ .op = .{ .asof_join = o }, .schema = out.* };
}

/// A join with no key: a nested loop over its ON, with the range path when the ON
/// bounds a left value by right ones. It takes no key pushdown and never spills.
fn buildNLJoin(env: *Env, jr: analyze.JoinResolved, hints: []const ast.Hint, out: *const types.Schema, probe: op.Op, build: op.Op) anyerror!PipeRes {
    const arena = env.arena;
    const o = try arena.create(op.NLJoin);
    o.* = .{
        .probe = probe,
        .build = build,
        .left_schema = jr.left.out,
        .right_schema = jr.right.out,
        .out_schema = out,
        .kind = jr.keys.join.kind,
        .state = arena,
        .err = env.errctx,
        .build_cap = try joinBuildCap(env, hints),
    };
    if (jr.residual) |rp| {
        o.cond = rp.pred;
        o.pair_schema = try schemaPtr(arena, rp.schema);
        o.range = try op.nlRangeOf(arena, rp.pred, rp.schema, jr.left.out.fields.len);
    }
    return .{ .op = .{ .nl_join = o }, .schema = out.* };
}

/// Whether a pipeline over a local file small enough to read ahead runs serially,
/// so a join's SQL right side can take its keys: the lanes read the right side in
/// full. A larger file would pass the read-ahead cap and gain nothing.
pub fn keysPreferSerial(env: *Env, stages: []const ast.Stage) !bool {
    if (stages.len == 0 or stages[0].node != .read) return false;
    const rd = stages[0].node.read;
    if (rd.form != .path or csv.CsvReader.isUrl(rd.form.path)) return false;
    const st = std.fs.cwd().statFile(rd.form.path) catch return false;
    if (st.kind != .file or st.size > op.default_prefetch_bytes) return false;
    for (stages[1..]) |s| if (s.node == .join and try rightTakes(env, s.node.join, s.hints)) return true;
    return false;
}

/// Each join key, a column of `schema`, traced to its read's columns, or null when none
/// of them is. By the name the column has there: `b.id` of a join the read itself runs
/// is its `id_r`, not its `id`.
pub fn keyExprs(arena: std.mem.Allocator, stages: []const ast.Stage, schema: types.Schema, keys: []const usize) !?[]const ?*ast.Expr {
    const out = try arena.alloc(?*ast.Expr, keys.len);
    var any = false;
    for (keys, out) |k, *e| {
        e.* = try keypush.traceKey(arena, stages, schema.fields[k].name);
        if (e.* != null) any = true;
    }
    return if (any) out else null;
}

pub fn jsonToStr(arena: std.mem.Allocator, v: std.json.Value) ![]const u8 {
    return switch (v) {
        .null => "",
        .bool => |b| if (b) "true" else "false",
        .integer => |i| try msgfmt.allocPrint(arena, "{d}", .{i}),
        .float => |f| try msgfmt.allocPrint(arena, "{d}", .{f}),
        .number_string, .string => |s| s,
        .array, .object => try std.json.Stringify.valueAlloc(arena, v, .{}),
    };
}

test "prepareJoinSide: a CTE joined in reads its table with its own WHERE, its columns narrowed" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    const env_mod = @import("env.zig");

    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', database = 'd');
        \\WITH c AS (SELECT cid, name AS nm FROM pg.public.customers WHERE active = 1)
        \\SELECT o.id, c.nm FROM 'o.csv' o JOIN c ON o.id = c.cid;
    , &pd);
    var params = std.StringHashMap(Value).init(a);
    var bindings = std.StringHashMap(ast.Pipeline).init(a);
    var connections = std.StringHashMap(ast.Connection).init(a);
    for (prog.stmts) |st| switch (st) {
        .connection => |c| try connections.put(c.name, c),
        .binding => |b| try bindings.put(b.name, b.pipeline),
        else => {},
    };
    var sources = std.array_list.Managed(@import("../exec/driver.zig").Source).init(a);
    var diag = env_mod.Diag{};
    var log = obs.Logger.init(0, .text, .err);
    var params_expr = std.StringHashMap(*const ast.Expr).init(a);
    var errctx = op.ErrCtx{};
    var rows = obs.RowCounter.init(0);
    var json = std.StringHashMap(std.json.Value).init(a);
    const fns = std.StringHashMap(ast.FnDecl).init(a);
    var env = Env{ .arena = a, .gpa = a, .params = &params, .bindings = &bindings, .connections = &connections, .sources = &sources, .diag = &diag, .log = &log, .params_expr = &params_expr, .errctx = &errctx, .rows_read = &rows, .json_params = &json, .fns = &fns };

    const side = [_]ast.Stage{.{ .node = .{ .ref = "c" }, .pos = .{ .line = 0, .col = 0 } }};
    const out = try prepareJoinSide(&env, &side);
    const rd = out[0].node.read;
    try std.testing.expectEqualStrings("(\"active\" = 1)", rd.where);
    try std.testing.expectEqual(@as(usize, 3), rd.cols.len);
    try std.testing.expectEqualStrings("active", rd.cols[0]);
    try std.testing.expectEqualStrings("name", rd.cols[1]);
    try std.testing.expectEqualStrings("cid", rd.cols[2]);
}

test "a WHERE over a join of SQL reads: the FROM table's conjunct reaches its query, the joined CTE's its side, whose read still asks for every column the CTE names" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    const env_mod = @import("env.zig");

    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = 'h', database = 'd');
        \\WITH d AS (SELECT k, nm, extra FROM pg.public.dim)
        \\SELECT o.id, d.nm FROM pg.public.orders o JOIN d ON o.k = d.k WHERE o.status = 1 AND d.nm = 'x';
    , &pd);
    var params = std.StringHashMap(Value).init(a);
    var bindings = std.StringHashMap(ast.Pipeline).init(a);
    var connections = std.StringHashMap(ast.Connection).init(a);
    var stages: []const ast.Stage = &.{};
    for (prog.stmts) |st| switch (st) {
        .connection => |c| try connections.put(c.name, c),
        .binding => |b| try bindings.put(b.name, b.pipeline),
        .output => |o| stages = o.stages,
        else => {},
    };
    var sources = std.array_list.Managed(@import("../exec/driver.zig").Source).init(a);
    var diag = env_mod.Diag{};
    var log = obs.Logger.init(0, .text, .err);
    var params_expr = std.StringHashMap(*const ast.Expr).init(a);
    var errctx = op.ErrCtx{};
    var rows = obs.RowCounter.init(0);
    var json = std.StringHashMap(std.json.Value).init(a);
    const fns = std.StringHashMap(ast.FnDecl).init(a);
    var env = Env{ .arena = a, .gpa = a, .params = &params, .bindings = &bindings, .connections = &connections, .sources = &sources, .diag = &diag, .log = &log, .params_expr = &params_expr, .errctx = &errctx, .rows_read = &rows, .json_params = &json, .fns = &fns };

    const hoisted = (try pushdown.hoistFilters(a, a, stages, &bindings, null)).?;
    const out = try descendLeadingWhere(&env, hoisted);
    try std.testing.expect(std.mem.indexOf(u8, out[0].node.read.where, "\"status\" = 1") != null);
    try std.testing.expect(out[1].node == .filter and out[2].node == .join);
    const j = out[2].node.join;
    try std.testing.expect(j.right_filter != null);

    const needs = (try rightNeeds(&env, j, out[3 .. out.len - 1])).?;
    const side = try prepareSide(&env, try j.rightStages(a, bindings.get("d").?.stages), try needsTail(a, needs));
    const cols = side[0].node.read.cols;
    try std.testing.expectEqual(@as(usize, 3), cols.len);
    for (cols) |c| try std.testing.expect(std.mem.eql(u8, c, "k") or std.mem.eql(u8, c, "nm") or std.mem.eql(u8, c, "extra"));
}

fn sortedNames(names: ?[][]const u8) ![]const []const u8 {
    const n = names orelse return error.TestUnexpectedResult;
    std.sort.pdq([]const u8, n, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.order(u8, x, y) == .lt;
        }
    }.lt);
    return n;
}

test "projectedColumns and rightNeeds: computed and deferred join keys narrow both sides to what they read" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    const env_mod = @import("env.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\SELECT s.qty, c.name FROM 's.csv' s JOIN 'c.csv' c ON trim(c.code) = CAST(s.cr AS varchar);
        \\SELECT qty, nm_r FROM 's.csv' JOIN 'c.csv' ON trim(code) = CAST(cr AS varchar);
        \\SELECT * FROM 's.csv' s JOIN 'c.csv' c ON trim(c.code) = CAST(s.cr AS varchar);
    , &pd);
    var params = std.StringHashMap(Value).init(a);
    var bindings = std.StringHashMap(ast.Pipeline).init(a);
    var connections = std.StringHashMap(ast.Connection).init(a);
    var sources = std.array_list.Managed(@import("../exec/driver.zig").Source).init(a);
    var diag = env_mod.Diag{};
    var log = obs.Logger.init(0, .text, .err);
    var params_expr = std.StringHashMap(*const ast.Expr).init(a);
    var errctx = op.ErrCtx{};
    var rows = obs.RowCounter.init(0);
    var json = std.StringHashMap(std.json.Value).init(a);
    const fns = std.StringHashMap(ast.FnDecl).init(a);
    var env = Env{ .arena = a, .gpa = a, .params = &params, .bindings = &bindings, .connections = &connections, .sources = &sources, .diag = &diag, .log = &log, .params_expr = &params_expr, .errctx = &errctx, .rows_read = &rows, .json_params = &json, .fns = &fns };

    var outs = std.array_list.Managed([]const ast.Stage).init(a);
    for (prog.stmts) |st| if (st == .output) try outs.append(st.output.stages);
    const want = [_][]const []const u8{
        &.{ "cr", "qty" },
        &.{ "code", "cr", "nm", "nm_r", "qty" },
    };
    const want_right = [_][]const []const u8{
        &.{ "__jk", "name", "qty" },
        &.{ "code", "cr", "nm", "nm_r", "qty" },
    };
    for (outs.items[0..2], want, want_right) |stages, w, wr| {
        const got = try sortedNames(try projectedColumns(&env, stages[1..]));
        try std.testing.expectEqual(w.len, got.len);
        for (w, got) |x, y| try std.testing.expectEqualStrings(x, y);
        for (stages[1..], 1..) |st, i| if (st.node == .join) {
            const r = try sortedNames(try rightNeeds(&env, st.node.join, stages[i + 1 ..]));
            try std.testing.expectEqual(wr.len, r.len);
            for (wr, r) |x, y| try std.testing.expectEqualStrings(if (std.mem.eql(u8, x, "__jk")) st.node.join.right_keys[0].last() else x, y);
        };
    }
    try std.testing.expect((try projectedColumns(&env, outs.items[2][1..])) == null);
}

/// `projectedColumns` of the stages after the read in `cteAndReader(src)`, sorted.
fn cteNeeds(a: std.mem.Allocator, src: []const u8) !?[]const []const u8 {
    const env_mod = @import("env.zig");
    var params = std.StringHashMap(Value).init(a);
    var bindings = std.StringHashMap(ast.Pipeline).init(a);
    var connections = std.StringHashMap(ast.Connection).init(a);
    var sources = std.array_list.Managed(@import("../exec/driver.zig").Source).init(a);
    var diag = env_mod.Diag{};
    var log = obs.Logger.init(0, .text, .err);
    var params_expr = std.StringHashMap(*const ast.Expr).init(a);
    var errctx = op.ErrCtx{};
    var rows = obs.RowCounter.init(0);
    var json = std.StringHashMap(std.json.Value).init(a);
    const fns = std.StringHashMap(ast.FnDecl).init(a);
    var env = Env{ .arena = a, .gpa = a, .params = &params, .bindings = &bindings, .connections = &connections, .sources = &sources, .diag = &diag, .log = &log, .params_expr = &params_expr, .errctx = &errctx, .rows_read = &rows, .json_params = &json, .fns = &fns };
    const stages = try cteAndReader(a, src);
    const got = (try projectedColumns(&env, stages[1..])) orelse return null;
    return try sortedNames(got);
}

test "projectedColumns: a `* EXCEPT` beside computed columns, a window's select and a `* REPLACE` narrow a CTE's read to what its reader takes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { src: []const u8, want: ?[]const []const u8 };
    for ([_]Case{
        .{ .src = "WITH c AS (SELECT * EXCEPT (note) REPLACE (amt * 2 AS amt) FROM 't.parquet') SELECT cat, sum(amt) AS s FROM c WHERE region = 'x' GROUP BY cat;", .want = &.{ "amt", "cat", "region" } },
        .{ .src = "WITH c AS (SELECT * EXCEPT (note), amt * 2 AS amt2 FROM 't.parquet') SELECT cat, sum(amt2) AS s FROM c GROUP BY cat;", .want = &.{ "amt", "cat" } },
        .{ .src = "WITH c AS (SELECT *, row_number() OVER (PARTITION BY cat ORDER BY amt DESC) AS rn FROM 't.parquet') SELECT cat, amt FROM c WHERE rn = 1;", .want = &.{ "amt", "cat" } },
        .{ .src = "WITH c AS (SELECT * REPLACE (upper(cat) AS cat) FROM 't.parquet') SELECT * FROM c;", .want = null },
        .{ .src = "WITH c AS (SELECT * REPLACE (upper(cat) AS cat) FROM 't.parquet') SELECT DISTINCT * FROM c;", .want = null },
    }) |c| {
        errdefer std.debug.print("{s}\n", .{c.src});
        const got = try cteNeeds(a, c.src);
        const w = c.want orelse {
            try std.testing.expect(got == null);
            continue;
        };
        try std.testing.expectEqual(w.len, got.?.len);
        for (w, got.?) |x, y| try std.testing.expectEqualStrings(x, y);
    }
}

fn cteAndReader(a: std.mem.Allocator, src: []const u8) ![]const ast.Stage {
    const parser = @import("../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, src, &pd);
    var cte: []const ast.Stage = &.{};
    for (prog.stmts) |st| switch (st) {
        .binding => |b| if (std.mem.eql(u8, b.name, "c")) {
            cte = b.pipeline.stages;
        },
        .output => |o| return std.mem.concat(a, ast.Stage, &.{ cte, o.stages[1..] }),
        else => {},
    };
    return error.TestUnexpectedResult;
}

fn selectNames(a: std.mem.Allocator, st: ast.Stage) ![]const u8 {
    var out = std.array_list.Managed(u8).init(a);
    for (st.node.select) |it| {
        if (out.items.len > 0) try out.append(',');
        try out.appendSlice(switch (it) {
            .field => |q| q.last(),
            .computed => |c| c.name,
            else => "*",
        });
    }
    return out.toOwnedSlice();
}

fn explodeUsed(stages: []const ast.Stage) ?[]const []const u8 {
    for (stages) |st| if (st.node == .explode) return st.node.explode.used;
    return null;
}

test "markExplodes: an UNNEST of a computed list carries on only what the stages after it read, everything under a `*`" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const used = explodeUsed(try markExplodes(a, try cteAndReader(a,
        \\WITH c AS (SELECT records, id FROM 'r.json')
        \\SELECT id, count(*) AS n FROM c CROSS JOIN UNNEST(JSON_EACH(json_transform(records, (x, i) -> x))) AS e GROUP BY id;
    ))).?;
    var has_id = false;
    for (used) |u| {
        try std.testing.expect(!std.mem.eql(u8, u, "records"));
        if (std.mem.eql(u8, u, "id")) has_id = true;
    }
    try std.testing.expect(has_id);
    try std.testing.expect(explodeUsed(try markExplodes(a, try cteAndReader(a,
        \\WITH c AS (SELECT records, id FROM 'r.json')
        \\SELECT * FROM c CROSS JOIN UNNEST(JSON_EACH(json_transform(records, (x, i) -> x))) AS e;
    ))) == null);
}

test "pruneSelects: a CTE's columns its reader leaves unused are dropped, through a window" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const whole = try cteAndReader(a,
        \\WITH c AS (SELECT f.ev, p.cat, f.amt, f.region,
        \\  ROW_NUMBER() OVER (PARTITION BY p.cat ORDER BY f.amt DESC) AS rn
        \\  FROM 'f.parquet' f JOIN 'p.parquet' p ON f.pid = p.pid WHERE f.ev = 'x')
        \\SELECT cat, SUM(amt) AS total FROM c WHERE rn <= 10 GROUP BY cat;
    );
    const out = try pruneSelects(a, whole);
    var sels = std.array_list.Managed([]const u8).init(a);
    for (out) |st| if (st.node == .select) try sels.append(try selectNames(a, st));
    try std.testing.expectEqual(@as(usize, 2), sels.items.len);
    try std.testing.expect(std.mem.indexOf(u8, sels.items[0], "region") == null and std.mem.indexOf(u8, sels.items[0], "ev") == null);
    try std.testing.expect(std.mem.indexOf(u8, sels.items[0], "amt") != null);
    try std.testing.expectEqualStrings("cat,amt,rn", sels.items[1]);
    for (out) |st| if (st.node == .join) for (st.node.join.own_cols) |q| {
        try std.testing.expect(!std.mem.eql(u8, q.last(), "region"));
    };
}

test "pruneSelects: a window function no later stage reads is dropped, and the window with it when none is left" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { src: []const u8, funcs: []const u8 };
    for ([_]Case{
        .{ .src = "WITH c AS (SELECT k, ROW_NUMBER() OVER (ORDER BY k) AS r FROM 't.csv') SELECT k FROM c;", .funcs = "" },
        .{ .src = "WITH c AS (SELECT k, ROW_NUMBER() OVER (ORDER BY k) AS r, RANK() OVER (ORDER BY k) AS q FROM 't.csv') SELECT k, q FROM c;", .funcs = "rank" },
        .{ .src = "WITH c AS (SELECT k, SUM(k) OVER (ORDER BY k) AS s, COUNT(*) OVER (ORDER BY k) AS n FROM 't.csv') SELECT k FROM c;", .funcs = "sum" },
        .{ .src = "WITH c AS (SELECT k, ROW_NUMBER() OVER (ORDER BY k) AS r FROM 't.csv') SELECT k FROM c WHERE r > 1;", .funcs = "row_number" },
    }) |cs| {
        const out = try pruneSelects(a, try cteAndReader(a, cs.src));
        var names = std.array_list.Managed(u8).init(a);
        for (out) |st| if (st.node == .window) for (st.node.window.funcs) |f| try names.appendSlice(f.func.name());
        std.testing.expectEqualStrings(cs.funcs, names.items) catch |e| {
            std.debug.print("{s}\n", .{cs.src});
            return e;
        };
    }
}

test "withoutUnread: an unread SUM or AVG goes over a float and stays over an integer, which may overflow" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const out = try pruneSelects(a, try cteAndReader(a, "WITH c AS (SELECT k, f, SUM(f) OVER (ORDER BY k) AS s, AVG(k) OVER (ORDER BY k) AS m FROM 't.csv') SELECT k FROM c;"));
    const w = for (out) |st| {
        if (st.node == .window) break st;
    } else return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 2), w.node.window.funcs.len);
    for (w.node.window.funcs) |f| try std.testing.expect(f.unread);
    const in = types.Schema{ .fields = &[_]types.Schema.Field{
        .{ .name = "k", .ty = types.Type.init(.int) },
        .{ .name = "f", .ty = types.Type.init(.float) },
    } };
    const kept = (try withoutUnread(a, w, in)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(usize, 1), kept.node.window.funcs.len);
    try std.testing.expectEqual(ast.AggFunc.avg, kept.node.window.funcs[0].func.agg);
    const all_float = types.Schema{ .fields = &[_]types.Schema.Field{
        .{ .name = "k", .ty = types.Type.init(.float) },
        .{ .name = "f", .ty = types.Type.init(.float) },
    } };
    try std.testing.expectEqual(@as(usize, 0), (try withoutUnread(a, w, all_float)).?.node.window.funcs.len);
}

test "pruneSelects: a select stays whole before a plain DISTINCT, a `*`, a search or the output, or keeps what may fail" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{
        "WITH c AS (SELECT DISTINCT a, b FROM 't.csv') SELECT a FROM c;",
        "WITH c AS (SELECT a, b FROM 't.csv') SELECT * FROM c;",
        "WITH c AS (SELECT a, b FROM 't.csv') SELECT a FROM c WHERE search(*, 'x');",
        "WITH c AS (SELECT a, b FROM 't.csv') SELECT a, b FROM c;",
        "WITH c AS (SELECT a, CAST(b AS INT) AS bi FROM 't.csv') SELECT a FROM c;",
    }) |src| {
        const whole = try cteAndReader(a, src);
        const out = try pruneSelects(a, whole);
        for (whole, out) |w, o| if (w.node == .select) try std.testing.expectEqual(w.node.select.len, o.node.select.len);
    }
    const counted = try pruneSelects(a, try cteAndReader(a, "WITH c AS (SELECT a, b FROM 't.csv') SELECT COUNT(*) AS n FROM c;"));
    try std.testing.expectEqual(@as(usize, 1), counted[1].node.select.len);
}

test "pruneFor: a joined CTE keeps only the columns the join and what follows may take" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const side = try cteAndReader(a, "WITH c AS (SELECT k, w AS ww, s, category FROM 'r.csv' WHERE w > 1) SELECT * FROM c;");
    const out = try pruneFor(a, side[0..3], try needsTail(a, &.{ "k", "category", "id" }));
    try std.testing.expectEqualStrings("k,category", try selectNames(a, out[2]));
    try std.testing.expect(out[1].node == .filter);
}

test {
    _ = @import("plan/estimate.zig");
    _ = @import("plan/joinorder.zig");
    _ = @import("plan/runtime_filters.zig");
    _ = @import("plan/discover.zig");
    _ = @import("plan/union.zig");
}

test "filterBounds: a filter past a LIMIT prunes no row group, one past a sort still does" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const pos = ast.Pos{ .line = 0, .col = 0 };
    const gt = ast.Stage{ .node = .{ .filter = try parser.parseExprStr(a, "x > 5", &pd) }, .pos = pos };
    const lt = ast.Stage{ .node = .{ .filter = try parser.parseExprStr(a, "x < 9", &pd) }, .pos = pos };
    const lim = ast.Stage{ .node = .{ .limit = .{ .count = 5 } }, .pos = pos };
    const srt = ast.Stage{ .node = .{ .sort = .{ .keys = &.{} } }, .pos = pos };
    var env: Env = undefined;
    env.arena = a;
    try std.testing.expectEqual(@as(usize, 2), (try filterBounds(&env, &.{ gt, srt, lt })).len);
    try std.testing.expectEqual(@as(usize, 1), (try filterBounds(&env, &.{ gt, lim, lt })).len);
    try std.testing.expectEqual(@as(usize, 0), (try filterBounds(&env, &.{ lim, gt })).len);
}

test "filterBounds: a column on either side of a value that folds bounds it; random(), an unstamped clock, a failed cast and NULL bound nothing" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const eval = @import("../exec/eval.zig");
    const S = struct {
        fn of(env: *Env, src: []const u8) ![]pqdecode.Bound {
            const parser = @import("../lang/sql_parser.zig");
            var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const st = ast.Stage{ .node = .{ .filter = try parser.parseExprStr(env.arena, src, &pd) }, .pos = .{ .line = 0, .col = 0 } };
            return filterBounds(env, &.{st});
        }
    };
    var env: Env = undefined;
    env.arena = a;
    const day: i64 = eval.parseDateText("2025-12-11").?;

    const cast = try S.of(&env, "dia >= CAST('2025-12-11' AS DATE)");
    try std.testing.expectEqual(@as(usize, 1), cast.len);
    try std.testing.expectEqual(pqdecode.Bound.Op.ge, cast[0].op);
    try std.testing.expectEqual(day, @as(i64, cast[0].value.date));

    const added = try S.of(&env, "dia < date_add('day', 1, CAST('2025-12-10' AS DATE))");
    try std.testing.expectEqual(pqdecode.Bound.Op.lt, added[0].op);
    try std.testing.expectEqual(day, @as(i64, added[0].value.date));

    const flipped = try S.of(&env, "5 < x AND '2025-12-11' >= dia");
    try std.testing.expectEqual(@as(usize, 2), flipped.len);
    try std.testing.expectEqualStrings("x", flipped[0].column);
    try std.testing.expectEqual(pqdecode.Bound.Op.gt, flipped[0].op);
    try std.testing.expectEqual(@as(i64, 5), flipped[0].value.int);
    try std.testing.expectEqual(pqdecode.Bound.Op.le, flipped[1].op);
    try std.testing.expectEqualStrings("2025-12-11", flipped[1].value.string);

    const sum = try S.of(&env, "x > 1 + 2");
    try std.testing.expectEqual(@as(i64, 3), sum[0].value.int);
    try std.testing.expectEqualStrings("2025-12-11", (try S.of(&env, "dia >= '2025-12-11'"))[0].value.string);

    for ([_][]const u8{ "x > random()", "x > now()", "x > CAST('bad' AS DATE)", "x = NULL", "x > CAST(NULL AS DATE)", "x > y + 1", "$p > 3" }) |src|
        try std.testing.expectEqual(@as(usize, 0), (try S.of(&env, src)).len);
    try std.testing.expect(eval.takeFailure(error.CastFailed) == null);
}

test "filterBounds: an IN list or an OR of equalities on one column bounds it by the set of its values; any other OR, and a NOT IN, bound nothing" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const S = struct {
        fn of(env: *Env, src: []const u8) ![]pqdecode.Bound {
            const parser = @import("../lang/sql_parser.zig");
            var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const st = ast.Stage{ .node = .{ .filter = try parser.parseExprStr(env.arena, src, &pd) }, .pos = .{ .line = 0, .col = 0 } };
            return filterBounds(env, &.{st});
        }
    };
    var env: Env = undefined;
    env.arena = a;

    for ([_][]const u8{ "x IN (7, 3, 1 + 4)", "x = 7 OR 3 = x OR x = 5", "x IN (7, 3) OR x = 5", "x IN (7, NULL, 3, 5)", "x = NULL OR x IN (7, 3, 5)" }) |src| {
        const b = try S.of(&env, src);
        try std.testing.expectEqual(@as(usize, 1), b.len);
        try std.testing.expectEqualStrings("x", b[0].column);
        try std.testing.expectEqual(pqdecode.Bound.Op.in, b[0].op);
        try std.testing.expectEqual(@as(usize, 3), b[0].values.len);
        for (b[0].values, [_]i64{ 7, 3, 5 }) |v, want| try std.testing.expectEqual(want, v.int);
    }
    const mixed = try S.of(&env, "doc.id IN ('a', 2, CAST('2025-12-11' AS DATE)) AND y > 1");
    try std.testing.expectEqual(@as(usize, 2), mixed.len);
    try std.testing.expectEqualStrings("doc.id", mixed[0].column);
    try std.testing.expect(mixed[0].values[0] == .string and mixed[0].values[1] == .int and mixed[0].values[2] == .date);

    for ([_][]const u8{
        "x NOT IN (1, 2)",   "NOT (x = 1 OR x = 2)",       "x = 1 OR y = 2",  "x IN (1, 2) OR y = 3",
        "x = 1 OR x > 5",    "x = 1 OR x IS NULL",         "x = 1 OR x = y",  "x IN (1, random())",
        "x IN (NULL, NULL)", "x + 0 IN (1, 2)",            "x = 1 OR x <> 2", "x IN (1, CAST('bad' AS DATE))",
        "x = 1 OR true",     "x = 1 OR (x = 2 AND y = 3)", "x IN ($p, 2)",    "CAST(x AS varchar) IN ('1', '2')",
    }) |src|
        std.testing.expectEqual(@as(usize, 0), (try S.of(&env, src)).len) catch |e| {
            std.debug.print("{s}\n", .{src});
            return e;
        };
}

test "a change-feed read has no descriptor from its stage alone, so no top-N, whole aggregate or key range goes over the table instead of its changes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    const env_mod = @import("env.zig");

    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a,
        \\CREATE CONNECTION ms TYPE sqlserver OPTIONS (host = 'h', database = 'd', user = 'u', password = 'p');
        \\SELECT id FROM ms.dbo.t WITH (changes_from = 5) ORDER BY id LIMIT 3;
        \\SELECT id FROM ms.dbo.t WITH (split = id) ORDER BY id LIMIT 3;
    , &pd);
    var params = std.StringHashMap(Value).init(a);
    var bindings = std.StringHashMap(ast.Pipeline).init(a);
    var connections = std.StringHashMap(ast.Connection).init(a);
    var leads = std.array_list.Managed(ast.Stage).init(a);
    for (prog.stmts) |st| switch (st) {
        .connection => |c| try connections.put(c.name, c),
        .output => |o| try leads.append(o.stages[0]),
        else => {},
    };
    var sources = std.array_list.Managed(@import("../exec/driver.zig").Source).init(a);
    var diag = env_mod.Diag{};
    var log = obs.Logger.init(0, .text, .err);
    var params_expr = std.StringHashMap(*const ast.Expr).init(a);
    var errctx = op.ErrCtx{};
    var rows = obs.RowCounter.init(0);
    var json = std.StringHashMap(std.json.Value).init(a);
    const fns = std.StringHashMap(ast.FnDecl).init(a);
    var env = Env{ .arena = a, .gpa = a, .params = &params, .bindings = &bindings, .connections = &connections, .sources = &sources, .diag = &diag, .log = &log, .params_expr = &params_expr, .errctx = &errctx, .rows_read = &rows, .json_params = &json, .fns = &fns };

    try std.testing.expectEqual(@as(usize, 2), leads.items.len);
    try std.testing.expect((try sql_read.sqlDescForStage(&env, leads.items[0])) == null);
    const split_desc = (try sql_read.sqlDescForStage(&env, leads.items[1])).?;
    try std.testing.expect(std.mem.indexOf(u8, split_desc.base_sql, "[t]") != null);
}

test "codesOnlyColumns: a column the filters after the read test only per dictionary entry, and a GROUP BY key nothing else names, are read as codes, kept so past the filter where nothing after takes its text" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const parser = @import("../lang/sql_parser.zig");
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT count(*) AS n FROM 't.parquet' WHERE url LIKE '%g%';", "url:kept" },
        .{ "SELECT url, k FROM 't.parquet' WHERE url NOT LIKE '%g%' AND k > 1 AND s IN ('a', 'b', 'c');", "url,s:kept" },
        .{ "SELECT url FROM 't.parquet' WHERE url = 'a' OR k > 1;", "" },
        .{ "SELECT url FROM 't.parquet' WHERE length(url) > 3 AND url LIKE 'a%';", "" },
        .{ "SELECT p, min(url) AS m, count(*) AS c FROM 't.parquet' WHERE url LIKE '%g%' AND p <> '' GROUP BY p;", "url,p" },
        .{ "SELECT g, count(*) AS c FROM 't.parquet' WHERE s IS NOT NULL GROUP BY g;", "s:kept,g:kept" },
        .{ "SELECT * FROM 't.parquet' WHERE s = 'a';", "s" },
        .{ "SELECT id FROM 't.parquet' WHERE s = 'a' ORDER BY id;", "s:kept" },
        .{ "SELECT g, count(*) AS c FROM 't.parquet' WHERE length(g) > 1 GROUP BY g;", "" },
        .{ "SELECT g, max(g) AS m FROM 't.parquet' GROUP BY g;", "" },
        .{ "SELECT url FROM 't.parquet' WHERE url = $p OR url IS NULL;", "url" },
        .{ "SELECT url FROM 't.parquet' WHERE search(*, 'x') AND url LIKE 'a%';", "" },
    }) |case| {
        const src, const want = case;
        errdefer std.debug.print("{s}\n", .{src});
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const prog = try parser.parseSource(a, src, &pd);
        const stages = for (prog.stmts) |st| {
            if (st == .output) break st.output.stages;
        } else return error.TestUnexpectedResult;
        var got = std.array_list.Managed(u8).init(a);
        for (try codesOnlyColumns(a, stages[1..]), 0..) |c, ci| try got.print("{s}{s}{s}", .{ if (ci > 0) "," else "", c.name, if (c.keep) ":kept" else "" });
        try std.testing.expectEqualStrings(want, got.items);
    }
}

test "keyExprs: a key goes to the read by the name its column has there, the second table's `id` of a pushed join by `id_r`" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const int = types.Type.init(.int);
    const read = types.Schema{ .fields = &.{ .{ .name = "id", .ty = int }, .{ .name = "id_r", .ty = int, .rel = "b", .base = "id" } } };
    const got = (try keyExprs(ar.allocator(), &.{}, read, &.{ 1, 0 })).?;
    try std.testing.expectEqualStrings("id_r", got[0].?.field.last());
    try std.testing.expectEqualStrings("id", got[1].?.field.last());
}
