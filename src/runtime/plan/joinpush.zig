//! Join pushdown: the joins at the head of a pipeline between tables of the SQL
//! connection its FROM table reads run in that database, as one query whose rows are
//! the ones the engine's joins would have made (`pushdown/join.zig` writes it).
//!
//! The shape is `read A | filter* | JOIN B | filter* | JOIN C …`: each side a table
//! of the same connection read with its filters, then selects that only pass columns
//! on (a CTE or derived table that is just that, readied as a joined side is), each
//! joined `INNER` or `LEFT` on `=` keys of plain columns. Every side keeps the columns
//! and the WHERE it would have read, as a derived table of the query (`sideOf`). A
//! left-joined side's filters must translate exactly (`Need.exact`), as they decide
//! which rows the join extends with NULLs; an inner-joined side's that do not stay in
//! the engine over the joined columns, as an inner join drops a row of its side before
//! or after it alike. The FROM table's filters and those between the joins read only
//! left rows, which an inner or left join keeps unchanged, so they stay in the engine
//! after the read. The read's rows take the schema the engine's joins would have
//! output (`ast.ReadShape`): its names, `_r` suffixes included, its types and each
//! column's side, so a later `i.preco` reads the same column; it asks only for the
//! columns the stages after it may read. A zero-row run of the query must type each
//! column as planned, or the joins stay.
//!
//! A chain descends as far as each join passes (`joinWhy`, then `Chain.add`): the first
//! refused stays in the engine with the rest of the pipeline after the read. A join on
//! a text key the source may match more widely gets the engine's byte-for-byte check
//! of each pair after the read (`recheck`), which also keeps an aggregate over it in
//! the engine. `WITH (join_pushdown = false)` on a join, or `join_pushdown = false` in
//! the connection's OPTIONS, turns it off; StarRocks and Doris keep the engine's
//! joins. A same-connection join that stays says why in an `info` line.

const Env = @import("../env.zig").Env;
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const analyze = @import("../analyze.zig");
const connect = @import("../connect.zig");
const sql_read = @import("../connect/sql_read.zig");
const changes = @import("../connect/changes.zig");
const options_schema = @import("../connect/options_schema.zig");
const plan = @import("../plan.zig");
const translate = @import("../pushdown/translate.zig");
const join = @import("../pushdown/join.zig");
const textconv = @import("../../exec/textconv.zig");
const Residual = @import("../analyze/schema.zig").Residual;

pub const Dialect = join.Dialect;

/// Whether `WITH (join_pushdown = false)` turned the join's pushdown off.
pub fn disabled(hints: []const ast.Hint) bool {
    for (hints) |h| {
        if (!std.ascii.eqlIgnoreCase(h.key, "join_pushdown")) continue;
        return switch (h.value) {
            .ident, .str => |s| textconv.boolText(.join_pushdown, s) == false,
            .int => |i| i == 0,
            .flag, .later, .expr => false,
        };
    }
    return false;
}

/// Whether connection `conn`'s `join_pushdown` option turns pushdown off.
pub fn connectionOff(conn: ast.Connection) bool {
    for (conn.config) |a| {
        if (!std.ascii.eqlIgnoreCase(a.key, "join_pushdown")) continue;
        return switch (options_schema.cfgBool(a.value)) {
            .ok => |b| !b,
            .problem => false,
        };
    }
    return false;
}

/// Why the dialect keeps a same-connection join in the engine, or null where it descends.
pub fn dialectWhy(d: Dialect) ?[]const u8 {
    return switch (d) {
        .postgres, .mysql, .sqlserver, .clickhouse => null,
        .starrocks, .doris => "join pushdown is enabled for postgres, mysql, sqlserver and clickhouse",
    };
}

/// Why join `j` (its hints `hints`) stays in the engine before its side is read, or null.
pub fn joinWhy(j: ast.Join, hints: []const ast.Hint) ?[]const u8 {
    if (disabled(hints)) return "turned off by WITH (join_pushdown = false)";
    switch (j.kind) {
        .inner, .left => {},
        .right, .full => return "a RIGHT or FULL join stays in the engine for now",
        .semi, .anti => return "an IN, EXISTS or their negation stays in the engine for now",
        .cross => return "a CROSS join stays in the engine",
        .asof, .asof_left => return "an ASOF join stays in the engine",
    }
    if (j.null_aware) return "a NOT IN stays in the engine for now";
    if (j.turned) return "a comma list with a RIGHT or FULL join past its first comma stays in the engine";
    if (j.deferred.len > 0) return "a key computed from an expression, or written in the WHERE, stays in the engine for now";
    if (j.keyless()) return "a join without an `=` key stays in the engine";
    for (j.left_keys, j.right_keys) |l, r| if (l.dollar or r.dollar) return "a key that is no column stays in the engine";
    return null;
}

/// The SQL read hints a pushed join's read keeps: `buffer`, but no key-range cut, as
/// the join is one statement.
fn keptHint(h: ast.Hint) bool {
    return std.mem.eql(u8, h.key, "buffer");
}

fn splitHint(h: ast.Hint) bool {
    for ([_][]const u8{ "split", "splits", "split_kind" }) |k| if (std.mem.eql(u8, h.key, k)) return true;
    return false;
}

/// Whether the FROM table's read hint `h` lets its joins descend: `buffer`, or a
/// key-range cut the one statement drops.
pub fn headHint(h: ast.Hint) bool {
    return keptHint(h) or splitHint(h);
}

/// Whether a select hands its input's columns on, renamed or not, computing none.
pub fn passesColumns(items: []const ast.SelectItem) bool {
    for (items) |it| switch (it) {
        .star, .star_except => {},
        .field => |q| if (q.parts.len != 1 or q.dollar) return false,
        .computed => |c| if (c.expr.* != .field or c.expr.field.parts.len != 1 or c.expr.field.dollar) return false,
        .star_rename, .star_replace, .star_of => return false,
    };
    return true;
}

/// Whether `stages` are a side a join pushdown takes as far as can be told without
/// the database: a table read of `connector` without options, its filters, then
/// selects that pass columns on.
pub fn plainSide(stages: []const ast.Stage, connector: []const u8) bool {
    if (stages.len == 0 or stages[0].node != .read or stages[0].hints.len > 0) return false;
    const rd = stages[0].node.read;
    if (rd.form != .table or !std.mem.eql(u8, rd.connector, connector)) return false;
    var k: usize = 1;
    while (k < stages.len and stages[k].node == .filter) k += 1;
    for (stages[k..]) |st| if (st.node != .select or !passesColumns(st.node.select)) return false;
    return true;
}

/// The stages with the head's same-connection joins sent to the database as one read,
/// or null to run them in the engine (`info` names why for a join of the same
/// connection that stays).
pub fn pushJoins(env: *Env, stages: []const ast.Stage) !?[]const ast.Stage {
    if (stages.len < 3 or stages[0].node != .read or stages[stages.len - 1].node != .write) return null;
    const rd = stages[0].node.read;
    if (rd.form != .table or rd.shape != null) return null;
    const conn = env.connections.get(rd.connector) orelse return null;
    const info = connect.sqlConnInfo(conn) orelse return null;
    var first: usize = 1;
    while (first < stages.len and (stages[first].node == .filter or stages[first].node == .select)) first += 1;
    if (first >= stages.len or stages[first].node != .join) return null;
    const j1 = stages[first].node.join;
    if (!try sameConnection(env, j1, rd.connector)) return null;
    const label = sideLabel(j1);
    var c = Chain{ .env = env, .dialect = info.dialect, .connector = rd.connector, .first = label };
    if (dialectWhy(info.dialect)) |why| return c.stay(label, why);
    if (connectionOff(conn)) return c.stay(label, "turned off by the connection's join_pushdown = false");
    for (stages[0].hints) |h| if (!keptHint(h) and !splitHint(h))
        return c.stay(label, if (changes.asked(stages[0].hints)) "the FROM table is read as a change feed" else "the FROM table's read has options of its own");
    if (try c.start(stages[0..first])) |why| return c.stay(label, why);

    var between = std.array_list.Managed(ast.Stage).init(env.arena);
    var pending: []const ast.Stage = &.{};
    var end = first;
    var k = first;
    while (k < stages.len and stages[k].node == .join) {
        const j = stages[k].node.join;
        if (!try sameConnection(env, j, rd.connector)) break;
        if (try c.add(j, stages[k].hints, stages[k + 1 .. stages.len - 1])) |why| {
            if (c.links.items.len == 0) return c.stay(sideLabel(j), why);
            _ = c.stay(sideLabel(j), why);
            break;
        }
        try between.appendSlice(pending);
        end = k + 1;
        var n = k + 1;
        while (n < stages.len and stages[n].node == .filter) n += 1;
        pending = stages[k + 1 .. n];
        k = n;
    }
    if (c.links.items.len == 0) return null;

    var tail = std.array_list.Managed(ast.Stage).init(env.arena);
    for (c.recheck.items) |pair| try tail.append(.{ .node = .{ .filter = try eqOf(env.arena, pair[0], pair[1]) }, .pos = stages[first].pos });
    for (c.post.items) |f| try tail.append(.{ .node = .{ .filter = @constCast(f) }, .pos = stages[first].pos });
    try tail.appendSlice(c.kept);
    try tail.appendSlice(between.items);
    try tail.appendSlice(stages[end..]);

    var hints = std.array_list.Managed(ast.Hint).init(env.arena);
    for (stages[0].hints) |h| if (keptHint(h)) try hints.append(h);
    const read = (try c.finish(tail.items)) orelse return null;
    const out = try env.arena.alloc(ast.Stage, tail.items.len + 1);
    out[0] = .{ .node = .{ .read = read }, .hints = try hints.toOwnedSlice(), .pos = stages[0].pos };
    @memcpy(out[1..], tail.items);
    env.log.log(.debug, "join pushdown: {d} join(s) run in {s} as one query", .{ c.links.items.len, @tagName(info.dialect) });
    return out;
}

fn sideLabel(j: ast.Join) []const u8 {
    return if (j.alias.len > 0) j.alias else j.binding;
}

/// Whether join `j`'s side, its binding chain laid out, starts with a read of `connector`.
fn sameConnection(env: *Env, j: ast.Join, connector: []const u8) !bool {
    const bstages = (try plan.joinBindingStages(env, j)) orelse return false;
    if (bstages.len == 0) return false;
    const head = try plan.inlineHeadBindings(env, bstages);
    return head[0].node == .read and std.mem.eql(u8, head[0].node.read.connector, connector);
}

/// `l = r` over the joined read's columns `l` and `r`.
fn eqOf(arena: std.mem.Allocator, l: []const u8, r: []const u8) !*ast.Expr {
    const a = try ast.mk(arena, .{ .field = try ast.QualName.one(arena, l) });
    const b = try ast.mk(arena, .{ .field = try ast.QualName.one(arena, r) });
    return ast.mk(arena, .{ .binary = .{ .op = .eq, .l = a, .r = b } });
}

/// A side as the joined query takes it: its table read with the WHERE it sends, the
/// columns it hands the join under their names past its selects, the read column each
/// one is, and the catalog's facts of its table.
const Side = struct {
    rd: ast.Read,
    schema: types.Schema,
    cols: []const []const u8,
    facts: ?*const translate.Facts,
    /// Its filters the engine keeps, over the read's columns (`Chain.Filters.inner`).
    post: []const *const ast.Expr = &.{},
};

/// The joins taken so far: each side's query and table, the joined columns with the
/// side column each is, and the pairs the engine checks again byte for byte.
const Chain = struct {
    env: *Env,
    dialect: Dialect,
    connector: []const u8,
    /// The first joined side's name, for a line on the whole chain.
    first: []const u8,
    sides: std.array_list.Managed([]const u8) = undefined,
    tables: std.array_list.Managed(ast.QualName) = undefined,
    facts: std.array_list.Managed(?*const translate.Facts) = undefined,
    links: std.array_list.Managed(join.Link) = undefined,
    schema: types.Schema = .{ .fields = &.{} },
    refs: std.array_list.Managed(join.Ref) = undefined,
    recheck: std.array_list.Managed([2][]const u8) = undefined,
    /// The FROM side's filters, which run in the engine after the read.
    kept: []const ast.Stage = &.{},
    /// Inner-joined sides' filters the engine keeps, over the joined columns.
    post: std.array_list.Managed(*const ast.Expr) = undefined,

    fn stay(self: *Chain, label: []const u8, why: []const u8) ?[]const ast.Stage {
        self.env.log.log(.info, "join with `{s}` runs in the engine, not in {s}: {s}", .{ label, @tagName(self.dialect), why });
        return null;
    }

    /// Takes the FROM table's read and the stages before the first join (`lead`) as
    /// side 0; why it cannot be one, or null. Its filters stay in the engine where no
    /// select renames what they read, else they must go into its WHERE exactly.
    fn start(self: *Chain, lead: []const ast.Stage) !?[]const u8 {
        const a = self.env.arena;
        self.sides = .init(a);
        self.tables = .init(a);
        self.facts = .init(a);
        self.links = .init(a);
        self.refs = .init(a);
        self.recheck = .init(a);
        self.post = .init(a);
        self.kept = &.{};
        const selected = for (lead[1..]) |st| {
            if (st.node == .select) break true;
        } else false;
        const s = switch (try self.sideOf(lead, if (selected) .exact else .engine)) {
            .side => |s| s,
            .why => |why| return why,
        };
        if (!selected) self.kept = lead[1..];
        try self.sides.append(try sql_read.readSql(self.env, s.rd));
        try self.tables.append(s.rd.form.table);
        try self.facts.append(s.facts);
        self.schema = s.schema;
        for (s.cols) |c| try self.refs.append(.{ .side = 0, .column = c });
        return null;
    }

    const SideOr = union(enum) { side: Side, why: []const u8 };

    /// Where a side's filters run: all in the engine after the read (the FROM table's,
    /// read without a select), all in its WHERE exactly, or, for an inner join's side,
    /// in its WHERE exactly where they translate so, else in the engine after the read
    /// over the joined columns, as an inner join drops a side's row before or after it
    /// alike (its read's own WHERE already holds them as an advisory superset).
    const Filters = enum { engine, exact, inner };

    /// `stages` (a table read, filters, then selects passing columns on, renamed or
    /// not) as a side of the joined query, its filters placed as `mode` says.
    fn sideOf(self: *Chain, stages: []const ast.Stage, mode: Filters) !SideOr {
        const env = self.env;
        const arena = env.arena;
        if (stages.len == 0 or stages[0].node != .read) return .{ .why = "the joined side is not a table read" };
        const rd = stages[0].node.read;
        if (rd.form != .table or rd.shape != null) return .{ .why = "the joined side is not a table of the connection" };
        const schema = probe(env, rd, stages[0].hints) orelse return .{ .why = "the side's columns could not be probed" };
        const facts = try connect.columnFacts(env, rd);
        var k: usize = 1;
        while (k < stages.len and stages[k].node == .filter) k += 1;
        var where = std.array_list.Managed(u8).init(arena);
        var post = std.array_list.Managed(*const ast.Expr).init(arena);
        if (rd.where.len > 0) try where.writer().print("({s})", .{rd.where});
        if (mode != .engine) for (stages[1..k]) |st| {
            const fs = try connect.factsIfWanted(env, rd, self.dialect, stages[1..k], schema, true, .exact);
            const frag = (try translate.translatePred(arena, st.node.filter, self.dialect, .{ .schema = schema, .check_fields = true, .facts = fs, .need = .exact })) orelse {
                if (mode == .exact) return .{ .why = "a WHERE on the joined side does not translate exactly (a text comparison its collation decides otherwise, or an untranslatable piece)" };
                try post.append(st.node.filter);
                continue;
            };
            if (where.items.len > 0) try where.appendSlice(" AND ");
            try where.writer().print("({s})", .{frag});
        };
        var fields = try arena.dupe(types.Schema.Field, schema.fields);
        var cols = try arena.alloc([]const u8, schema.fields.len);
        for (schema.fields, cols) |f, *c| c.* = f.name;
        for (stages[k..]) |st| {
            if (st.node != .select) return .{ .why = "the side is more than a table read, its WHERE and the columns it selects (an aggregate, a USING's renamed keys, a filter past a select)" };
            var nf = std.array_list.Managed(types.Schema.Field).init(arena);
            var nc = std.array_list.Managed([]const u8).init(arena);
            for (st.node.select) |it| switch (it) {
                .star => {
                    try nf.appendSlice(fields);
                    try nc.appendSlice(cols);
                },
                .star_except => |drop| for (fields, cols) |f, c| if (!ast.nameIn(drop, f.name)) {
                    try nf.append(f);
                    try nc.append(c);
                },
                .field, .computed => {
                    const q = if (it == .field) it.field else if (it.computed.expr.* == .field) it.computed.expr.field else return .{ .why = if (std.mem.startsWith(u8, it.computed.name, "__jk"))
                        "a key computed from an expression stays in the engine for now"
                    else
                        "the side computes a column" };
                    if (q.parts.len != 1 or q.dollar) return .{ .why = "the side selects a column that is no plain one of its table" };
                    const i = (types.Schema{ .fields = fields }).indexOf(q.parts[0]) orelse return .{ .why = "the side selects a column that is no plain one of its table" };
                    try nf.append(.{ .name = if (it == .computed) it.computed.name else q.parts[0], .ty = fields[i].ty });
                    try nc.append(cols[i]);
                },
                .star_rename => |rs| return .{ .why = if (rs.len > 0 and std.mem.startsWith(u8, rs[0].to, "__u"))
                    "a USING join's merged keys stay in the engine for now"
                else
                    "the side renames its columns by a star" },
                .star_replace, .star_of => return .{ .why = "the side renames its columns by a star" },
            };
            for (nf.items, 0..) |f, i| if ((types.Schema{ .fields = nf.items[0..i] }).indexOf(f.name) != null) return .{ .why = "the side selects two columns of one name" };
            fields = nf.items;
            cols = nc.items;
        }
        var srd = rd;
        srd.where = where.items;
        return .{ .side = .{ .rd = srd, .schema = .{ .fields = fields }, .cols = cols, .facts = facts, .post = post.items } };
    }

    /// Joins `j`'s side to the chain; why it cannot, leaving the chain as it was, or null.
    fn add(self: *Chain, j: ast.Join, hints: []const ast.Hint, after: []const ast.Stage) !?[]const u8 {
        const env = self.env;
        const arena = env.arena;
        if (joinWhy(j, hints)) |why| return why;
        if (self.schema.hasRel(sideLabel(j))) return "its alias names an earlier side too";
        const rst = try plan.rightStagesFor(env, j, after);
        if (rst.len > 0 and rst[0].hints.len > 0) return "the joined side's read has options of its own";
        const s = switch (try self.sideOf(rst, if (j.kind == .inner) .inner else .exact)) {
            .side => |s| s,
            .why => |why| return why,
        };
        const side_schema = s.schema;
        const side_facts = s.facts;
        const side_rd = s.rd;

        var ad = analyze.Diag{};
        const jr = analyze.resolveJoin(arena, self.schema, side_schema, j, env.params_expr, &ad) catch return "the join does not plan over the probed columns";
        if (jr.keys.left.len > 0 or jr.keys.right.len > 0 or jr.left.recs.len > 0 or jr.right.recs.len > 0) return "a key computed from an expression stays in the engine for now";
        if (!jr.plan.emit_right) return "the join keeps no column of its side";
        const side = self.sides.items.len;
        const keys = try arena.alloc([2]join.Ref, jr.plan.lks.len);
        const sized = try arena.alloc(bool, jr.plan.lks.len);
        @memset(sized, false);
        var checks = std.array_list.Managed([2][]const u8).init(arena);
        for (jr.plan.lks, jr.plan.rks, keys, sized) |li, ri, *kp, *sz| {
            const lref = self.refs.items[li];
            const rref = join.Ref{ .side = side, .column = s.cols[ri] };
            const lf = self.facts.items[lref.side];
            const lkey = join.KeyCol{ .label = self.schema.fields[li].name, .ty = self.schema.fields[li].ty, .facts = if (lf) |fs| fs.get(lref.column) else null };
            const rkey = join.KeyCol{ .label = try msgfmt.allocPrint(arena, "{s}.{s}", .{ sideLabel(j), side_schema.fields[ri].name }), .ty = side_schema.fields[ri].ty, .facts = if (side_facts) |fs| fs.get(rref.column) else null };
            switch (try join.keyPair(arena, self.dialect, j.kind, lkey, rkey)) {
                .plain => {},
                .sized => sz.* = true,
                .recheck => try checks.append(.{ jr.plan.schema.fields[li].name, jr.plan.schema.fields[self.schema.fields.len + ri].name }),
                .refuse => |why| return why,
            }
            kp.* = .{ lref, rref };
        }
        var on: ?[]const u8 = null;
        if (jr.residual) |rp| on = (try self.residualSql(rp, side, s.cols, side_facts)) orelse
            return "the rest of the ON does not translate exactly";
        var post = std.array_list.Managed(*const ast.Expr).init(arena);
        for (s.post) |f| {
            var cx = Joined{ .arena = arena, .cols = s.cols, .out = jr.plan.schema.fields[self.schema.fields.len..] };
            try post.append(cx.expr(f) catch |e| switch (e) {
                error.Unplaced => return "a WHERE on the joined side reads a column its select leaves out, and does not translate exactly",
                error.OutOfMemory => return error.OutOfMemory,
            });
        }

        try self.sides.append(try sql_read.readSql(env, side_rd));
        try self.tables.append(side_rd.form.table);
        try self.facts.append(side_facts);
        try self.links.append(.{ .kind = if (j.kind == .left) .left else .inner, .keys = keys, .sized = sized, .on = on });
        for (s.cols) |c| try self.refs.append(.{ .side = side, .column = c });
        try self.recheck.appendSlice(checks.items);
        try self.post.appendSlice(post.items);
        self.schema = jr.plan.schema;
        return null;
    }

    /// The residual ON `rp` as exact SQL over the sides' columns, each read through its
    /// derived table; null when a piece does not translate exactly.
    fn residualSql(self: *Chain, rp: Residual, side: usize, side_cols: []const []const u8, side_facts: ?*const translate.Facts) !?[]const u8 {
        const arena = self.env.arena;
        const left_n = self.schema.fields.len;
        var cx = Rename{ .arena = arena, .pair = rp.schema, .fields = .init(arena), .seen = .init(arena) };
        const pred = cx.expr(rp.pred) catch |e| switch (e) {
            error.Unplaced => return null,
            error.OutOfMemory => return error.OutOfMemory,
        };
        var names = std.StringHashMap([]const u8).init(arena);
        var facts = translate.Facts.init(arena);
        for (cx.fields.items) |f| {
            const idx = cx.seen.get(f.name).?;
            const ref: join.Ref = if (idx < left_n) self.refs.items[idx] else .{ .side = side, .column = side_cols[idx - left_n] };
            try names.put(f.name, try join.colSql(arena, self.dialect, ref));
            const fs = if (idx < left_n) self.facts.items[ref.side] else side_facts;
            if (fs) |m| if (m.get(ref.column)) |cf| try facts.put(f.name, cf);
        }
        return translate.translatePred(arena, pred, self.dialect, .{
            .schema = .{ .fields = cx.fields.items },
            .check_fields = true,
            .facts = &facts,
            .need = .exact,
            .names = &names,
        });
    }

    /// The read the chain makes, asking only for the columns `after` (the stages after
    /// it) may read; null, with an `info` line, where its query would type a column
    /// otherwise than the engine's joins.
    fn finish(self: *Chain, after: []const ast.Stage) !?ast.Read {
        const env = self.env;
        const arena = env.arena;
        const used = try plan.laterNames(arena, after);
        var fields = std.array_list.Managed(types.Schema.Field).init(arena);
        var cols = std.array_list.Managed(join.Col).init(arena);
        var origins = std.array_list.Managed(ast.ReadShape.Origin).init(arena);
        for (self.schema.fields, self.refs.items) |f, ref| {
            if (used) |u| if (!u.contains(f.name) and !(f.base.len > 0 and u.contains(f.base))) continue;
            try fields.append(f);
            try cols.append(.{ .ref = ref, .name = f.name });
            try origins.append(.{ .name = f.name, .table = self.tables.items[ref.side], .column = ref.column });
        }
        if (fields.items.len == 0) {
            try fields.append(self.schema.fields[0]);
            try cols.append(.{ .ref = self.refs.items[0], .name = self.schema.fields[0].name });
            try origins.append(.{ .name = self.schema.fields[0].name, .table = self.tables.items[0], .column = self.refs.items[0].column });
        }
        for (fields.items) |f| if (try join.nameTooLong(arena, self.dialect, f.name)) |why| {
            _ = self.stay(self.first, why);
            return null;
        };
        const text = try join.render(arena, self.dialect, self.sides.items, self.links.items, cols.items);
        const raw = ast.Read{ .connector = self.connector, .form = .{ .query = text } };
        var p = raw;
        p.where = "1 = 0";
        const got = sql_read.probedSchema(env, p, &.{}) catch {
            _ = self.stay(self.first, try msgfmt.allocPrint(arena, "the joined query could not be probed ({s})", .{env.diag.msg}));
            return null;
        };
        if (got.fields.len != fields.items.len) {
            _ = self.stay(self.first, try msgfmt.allocPrint(arena, "the joined query returns {d} columns, where the engine's join has {d}", .{ got.fields.len, fields.items.len }));
            return null;
        }
        for (got.fields, fields.items) |g, w| if (g.ty.kind != w.ty.kind) {
            _ = self.stay(self.first, try msgfmt.allocPrint(arena, "the joined query types `{s}` as {s}, where the engine's join has {s}", .{ w.name, @tagName(g.ty.kind), @tagName(w.ty.kind) }));
            return null;
        };
        const shape = try arena.create(ast.ReadShape);
        shape.* = .{ .schema = .{ .fields = try fields.toOwnedSlice() }, .origins = try origins.toOwnedSlice() };
        var out = raw;
        out.shape = shape;
        return out;
    }
};

/// A residual ON's columns renamed to names of their own (`\x00jN`), each standing for
/// the column `pair` resolves it to, so a column of either side translates as itself.
const Rename = struct {
    arena: std.mem.Allocator,
    pair: types.Schema,
    fields: std.array_list.Managed(types.Schema.Field),
    seen: std.StringHashMap(usize),

    fn expr(cx: *Rename, e: *const ast.Expr) error{ OutOfMemory, Unplaced }!*ast.Expr {
        if (e.* == .field) {
            const q = e.field;
            if (q.dollar) return error.Unplaced;
            const idx = cx.pair.resolve(q.parts) orelse return error.Unplaced;
            const name = try msgfmt.allocPrint(cx.arena, "\x00j{d}", .{idx});
            if (!cx.seen.contains(name)) {
                try cx.seen.put(name, idx);
                try cx.fields.append(.{ .name = name, .ty = cx.pair.fields[idx].ty });
            }
            return ast.mk(cx.arena, .{ .field = try ast.QualName.one(cx.arena, name) });
        }
        return ast.rebuildExpr(cx.arena, e, cx, expr);
    }
};

/// A joined side's filter over its read's columns (`cols`, each its output column's)
/// rewritten over the joined read's, the side's output columns there being `out`.
const Joined = struct {
    arena: std.mem.Allocator,
    cols: []const []const u8,
    out: []const types.Schema.Field,

    fn expr(cx: *Joined, e: *const ast.Expr) error{ OutOfMemory, Unplaced }!*ast.Expr {
        if (e.* == .field) {
            const q = e.field;
            if (q.dollar) return @constCast(e);
            if (q.parts.len != 1) return error.Unplaced;
            for (cx.cols, cx.out) |c, f| if (std.mem.eql(u8, c, q.parts[0]))
                return ast.mk(cx.arena, .{ .field = try ast.QualName.one(cx.arena, f.name) });
            return error.Unplaced;
        }
        return ast.rebuildExpr(cx.arena, e, cx, expr);
    }
};

/// The columns read `rd` would hand on, from a zero-row read of it; null when that fails.
fn probe(env: *Env, rd: ast.Read, hints: []const ast.Hint) ?types.Schema {
    var p = rd;
    p.where = "1 = 0";
    return sql_read.probedSchema(env, p, hints) catch null;
}
