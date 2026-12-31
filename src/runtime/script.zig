//! Script-level statements: FOR EACH discovery and rendering, `${...}`
//! interpolation, CALL, PRINT, THROW, and the script scope they resolve in.
//!
//! A loop body is a template rendered per discovered row: `${...}` holes in
//! read/write targets, keys and string literals are interpolated, and a `$name`
//! loop variable used as a value folds to the row's cell. A bare name stays a
//! column even when a loop variable shares it, and multi-part `$job.x` paths
//! belong to expand.zig. Loop variables shadow same-named params everywhere
//! (for-each, CALL, PRINT, THROW). A hole is parsed and evaluated fresh, without
//! plan-time expansion, so `let … in` and `?.` are refused inside one.
//!
//! PARALLEL for-each workers each get a private arena, a copy of the run's Env,
//! their own `WITH` bindings and a row counter chained to the run's; only the
//! counters and the first-error buffer are shared, under atomics and a mutex.

const std = @import("std");
const platform = @import("../base/platform.zig");
const msgfmt = @import("../base/msgfmt.zig");
const lake = @import("../format/lake/table.zig");
const parser = @import("../lang/sql_parser.zig");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const obs = @import("../exec/obs.zig");
const op = @import("../exec/op.zig");

const eval = @import("../exec/eval.zig");
const driver = @import("../exec/driver.zig");
const parallel = @import("parallel.zig");
const analyze = @import("analyze.zig");
const procedures = @import("procedures.zig");
const holes = @import("analyze/holes.zig");
const Value = @import("../exec/value.zig").Value;

const aborting = @import("env.zig").aborting;
const BodyFn = @import("env.zig").BodyFn;
const Diag = @import("env.zig").Diag;
const Env = @import("env.zig").Env;
const forHintIdent = @import("env.zig").forHintIdent;
const isTransient = @import("env.zig").isTransient;
const LoopRow = @import("env.zig").LoopRow;
const mk = @import("env.zig").mk;
const mkLit = @import("env.zig").mkLit;
const no_loop_vars = @import("env.zig").no_loop_vars;
const OutcomeSink = @import("env.zig").OutcomeSink;
const aErr = @import("env.zig").aErr;
const planErr = @import("env.zig").planErr;
const Row = @import("env.zig").Row;
const RunOptions = @import("env.zig").RunOptions;
const Stats = @import("env.zig").Stats;

const explain = @import("run/explain.zig");
const discoverRows = @import("plan.zig").discoverRows;
const discoverRowsJson = @import("plan.zig").discoverRowsJson;
const discoverRowsPipeline = @import("plan.zig").discoverRowsPipeline;

const ForMode = enum { sequential, parallel };
const OnError = enum { stop, continue_ };

/// Identify a for-each row the way the script names it (`n=0`, `db=sales, tbl=orders`),
/// falling back to the first cell if the label cannot be built, and empty for a
/// row of no cells (a `CALL` of a function without parameters).
fn rowLabel(arena: std.mem.Allocator, names: []const []const u8, row: Row) []const u8 {
    const first: []const u8 = if (row.len > 0) row[0] else "";
    var out: []const u8 = "";
    for (names, 0..) |n, i| {
        if (i >= row.len) break;
        const sep: []const u8 = if (out.len > 0) ", " else "";
        out = msgfmt.allocPrint(arena, "{s}{s}{s}={s}", .{ out, sep, n, row[i] }) catch return first;
    }
    return if (out.len > 0) out else first;
}

/// `e` with the `${...}` holes of each text literal in it rendered against `lr`, as a
/// statement's string literals are: a procedure's arguments, `$$...$$` bodies too.
fn renderTextHoles(arena: std.mem.Allocator, e: *ast.Expr, lr: LoopRow) anyerror!*ast.Expr {
    const Cx = struct { arena: std.mem.Allocator, lr: LoopRow };
    const S = struct {
        fn recur(cx: Cx, node: *const ast.Expr) anyerror!*ast.Expr {
            if (node.* == .str_lit and std.mem.indexOf(u8, node.str_lit, "${") != null)
                return mk(cx.arena, .{ .str_lit = try interpAll(cx.arena, node.str_lit, cx.lr) });
            return ast.rebuildExpr(cx.arena, node, cx, recur);
        }
    };
    return S.recur(.{ .arena = arena, .lr = lr }, e);
}

/// Render every `${...}` in `s`. A bare `${var}` substitutes the loop variable,
/// leaving an unknown one verbatim; anything else is evaluated as an expression.
pub fn interpAll(arena: std.mem.Allocator, s: []const u8, lr: LoopRow) ![]const u8 {
    if (std.mem.indexOf(u8, s, "${") == null) return s;
    var out = std.array_list.Managed(u8).init(arena);
    errdefer out.deinit();
    var i: usize = 0;
    while (i < s.len) {
        if (s[i] == '$' and i + 1 < s.len and s[i + 1] == '{') {
            const close = holes.close(s, i + 2) orelse {
                try out.appendSlice(s[i..]);
                break;
            };
            const inner = s[i + 2 .. close];
            if (holes.bare(inner)) {
                if (lr.lookup(inner)) |val| {
                    try out.appendSlice(val);
                } else {
                    try out.appendSlice(s[i .. close + 1]);
                }
            } else {
                try out.appendSlice(try evalInterpExpr(arena, inner, lr));
            }
            i = close + 1;
        } else {
            try out.append(s[i]);
            i += 1;
        }
    }
    return out.toOwnedSlice();
}

/// `InterpFailed`, with why as the note its error message shows.
fn interpFail(arena: std.mem.Allocator, text: []const u8, why: []const u8) anyerror {
    const msg = holes.failMsg(arena, text, why) catch return error.InterpFailed;
    return eval.explain(error.InterpFailed, msg);
}

/// Variables bind as strings unless the `for` header typed them (`port INT`), so
/// `${if(port > 1000, ...)}` compares numerically. A failure is permanent.
fn evalInterpExpr(arena: std.mem.Allocator, text: []const u8, lr: LoopRow) ![]const u8 {
    return switch (try evalHole(arena, text, lr)) {
        .value => |v| eval.valueToString(arena, v),
        .fail => |why| interpFail(arena, text, why),
    };
}

const Hole = union(enum) { value: Value, fail: []const u8 };

/// A `${...}` hole's text parsed and evaluated against the scope, or why it cannot be.
fn evalHole(arena: std.mem.Allocator, text: []const u8, lr: LoopRow) !Hole {
    const e = switch (try holes.parse(arena, text)) {
        .expr => |x| x,
        .fail => |why| return .{ .fail = why },
    };
    var names = std.array_list.Managed([]const u8).init(arena);
    var vals = std.array_list.Managed(Value).init(arena);
    try lr.appendScope(arena, &names, &vals);
    const v = eval.constEval(arena, e, names.items, vals.items) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return .{ .fail = if (eval.takeFailure(err)) |why| try arena.dupe(u8, why) else op.errLabel(err) };
    };
    return .{ .value = v };
}

fn renderQual(arena: std.mem.Allocator, q: ast.QualName, lr: LoopRow) !ast.QualName {
    for (q.parts) |p| {
        if (std.mem.indexOf(u8, p, "${") != null) break;
    } else return q;
    const parts = try arena.alloc([]const u8, q.parts.len);
    for (q.parts, parts) |s, *dst| dst.* = try interpAll(arena, s, lr);
    return .{ .parts = parts, .safe = q.safe, .span = q.span, .dollar = q.dollar };
}

fn renderRead(arena: std.mem.Allocator, rd: ast.Read, lr: LoopRow) !ast.Read {
    var out = rd;
    out.form = switch (rd.form) {
        .table => |q| .{ .table = try renderQual(arena, q, lr) },
        .query => |s| .{ .query = try interpAll(arena, s, lr) },
        .path => |s| .{ .path = try interpAll(arena, s, lr) },
        .unit => .unit,
        .values => |rows| blk: {
            const out_rows = try arena.alloc([]const *ast.Expr, rows.len);
            for (rows, out_rows) |row, *dst| {
                const r = try arena.alloc(*ast.Expr, row.len);
                for (row, r) |e, *x| x.* = try renderExpr(arena, e, lr);
                dst.* = r;
            }
            break :blk .{ .values = out_rows };
        },
        .builtin => |b| blk: {
            const args = try arena.alloc(*ast.Expr, b.args.len);
            for (b.args, args) |e, *dst| dst.* = try renderExpr(arena, e, lr);
            break :blk .{ .builtin = .{ .name = b.name, .args = args } };
        },
    };
    out.where = try interpAll(arena, rd.where, lr);
    return out;
}

/// A nested `FOR EACH`'s source rendered with the enclosing row, so it can discover
/// from `IDENTIFIER($outer)`; the body renders per inner row.
pub fn renderForSource(arena: std.mem.Allocator, fe: ast.ForEach, lr: LoopRow) anyerror!ast.ForEach {
    var out = fe;
    out.source = switch (fe.source) {
        .read => |rd| .{ .read = try renderRead(arena, rd, lr) },
        .pipeline => |p| .{ .pipeline = try renderPipeline(arena, p, lr) },
        .json_path => |p| .{ .json_path = p },
    };
    return out;
}

fn renderUnion(arena: std.mem.Allocator, u: ast.Union, lr: LoopRow) anyerror!ast.Union {
    if (u.branches.len > 0) {
        const branches = try arena.alloc(ast.UnionBranch, u.branches.len);
        for (u.branches, branches) |b, *o| o.* = .{
            .read = try renderRead(arena, b.read, lr),
            .tag = if (b.tag) |t| try interpAll(arena, t, lr) else null,
            .pipeline = if (b.pipeline) |p| try renderPipeline(arena, p, lr) else null,
        };
        return .{ .branches = branches, .discover_conn = u.discover_conn, .discover_query = u.discover_query, .discover_json = u.discover_json, .discover_pipeline = u.discover_pipeline, .positional = u.positional, .set = u.set, .set_all = u.set_all, .pos = u.pos };
    }
    return .{
        .branches = u.branches,
        .discover_conn = u.discover_conn,
        .discover_query = try interpAll(arena, u.discover_query, lr),
        .discover_json = try interpAll(arena, u.discover_json, lr),
        .discover_pipeline = if (u.discover_pipeline) |p| try renderPipeline(arena, p, lr) else null,
        .pos = u.pos,
    };
}

fn renderMode(arena: std.mem.Allocator, mode: ast.WriteMode, lr: LoopRow) !ast.WriteMode {
    switch (mode) {
        .upsert => |u| {
            const keys = try arena.alloc([]const u8, u.keys.len);
            for (u.keys, keys) |k, *dst| dst.* = try interpAll(arena, k, lr);
            var partial: ?[]const []const u8 = null;
            if (u.partial) |pc| {
                const out = try arena.alloc([]const u8, pc.len);
                for (pc, out) |c, *dst| dst.* = try interpAll(arena, c, lr);
                partial = out;
            }
            return .{ .upsert = .{ .keys = keys, .partial = partial } };
        },
        else => return mode,
    }
}

fn renderWrite(arena: std.mem.Allocator, w: ast.Write, lr: LoopRow) !ast.Write {
    var out = w;
    out.form = if (w.form) |f| try interpAll(arena, f, lr) else null;
    out.target = try interpAll(arena, w.target, lr);
    out.mode = try renderMode(arena, w.mode, lr);
    out.split = if (w.split) |sp| .{ .col = try interpAll(arena, sp.col, lr), .jobs = sp.jobs, .pos = sp.pos } else null;
    return out;
}

/// A query parameter whose whole value is a NULL (`a = $p` with `$p` NULL) is left
/// out, as `a = NULL` is. A value that is one hole, or a `$name` in scope, takes the
/// value's type (`page_size = 10 * $n` an INT); a `$name` out of scope is left for
/// the read that binds it (`changes_from = $since`).
fn renderHints(arena: std.mem.Allocator, hints: []const ast.Hint, lr: LoopRow) ![]const ast.Hint {
    if (hints.len == 0) return hints;
    var out = try std.array_list.Managed(ast.Hint).initCapacity(arena, hints.len);
    for (hints) |h| {
        if (h.value == .str and std.mem.startsWith(u8, h.key, "query:") and try holeIsNull(arena, h.value.str, lr)) continue;
        var o = h;
        o.value = switch (h.value) {
            .str => |s| if (wholeHole(s)) |inner| try holeHint(arena, s, inner, lr) else .{ .str = try interpAll(arena, s, lr) },
            .ident => |s| if (s.len > 1 and s[0] == '$' and lr.lookup(s[1..]) != null) try holeHint(arena, s, s[1..], lr) else .{ .ident = try interpAll(arena, s, lr) },
            .expr => |e| try exprHint(arena, h.key, e, lr),
            else => h.value,
        };
        out.appendAssumeCapacity(o);
    }
    return out.items;
}

/// An option given as an expression, evaluated against the scope as a hole is and
/// typed as `holeHint` types one.
fn exprHint(arena: std.mem.Allocator, key: []const u8, e: *const ast.Expr, lr: LoopRow) !ast.HintVal {
    var names = std.array_list.Managed([]const u8).init(arena);
    var vals = std.array_list.Managed(Value).init(arena);
    try lr.appendScope(arena, &names, &vals);
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &refs);
    for (refs.items) |q| if (q.dollar and q.parts.len == 1 and !ast.nameIn(names.items, q.parts[0]))
        return eval.explain(error.InterpFailed, try msgfmt.allocPrint(arena, "option `{s}` names `${s}`, which no PARAM, LET or loop variable declares", .{ key, q.parts[0] }));
    const v = eval.constEval(arena, e, names.items, vals.items) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        const why = eval.takeFailure(err) orelse op.errLabel(err);
        return eval.explain(error.InterpFailed, try msgfmt.allocPrint(arena, "option `{s}`: {s}", .{ key, why }));
    };
    return hintOf(arena, v);
}

/// A rendered option's value: an INT as a number, anything else as its text, NULL
/// as empty text, as `interpAll` splices it.
fn hintOf(arena: std.mem.Allocator, v: Value) !ast.HintVal {
    return switch (v) {
        .int => |n| .{ .int = n },
        .null => .{ .str = "" },
        else => .{ .str = try eval.valueToString(arena, v) },
    };
}

/// The expression inside `s` when `s` is one `${...}` hole and nothing else.
fn wholeHole(s: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, s, "${") or holes.close(s, 2) != s.len - 1) return null;
    return s[2 .. s.len - 1];
}

/// An option whose whole value is the hole `inner` of `text`: an INT as a number,
/// anything else as its text, NULL as empty text, as `interpAll` splices it; a bare
/// name nothing binds is left as written.
fn holeHint(arena: std.mem.Allocator, text: []const u8, inner: []const u8, lr: LoopRow) !ast.HintVal {
    if (holes.bare(inner) and lr.lookup(inner) == null) return .{ .str = text };
    return switch (try evalHole(arena, inner, lr)) {
        .value => |v| hintOf(arena, v),
        .fail => |why| interpFail(arena, inner, why),
    };
}

/// Whether `s` is one `${...}` hole, bound, whose value is NULL.
fn holeIsNull(arena: std.mem.Allocator, s: []const u8, lr: LoopRow) !bool {
    if (!std.mem.startsWith(u8, s, "${") or holes.close(s, 2) != s.len - 1) return false;
    const inner = s[2 .. s.len - 1];
    if (holes.bare(inner) and lr.lookup(inner) == null) return false;
    return switch (try evalHole(arena, inner, lr)) {
        .value => |v| v.isNull(),
        .fail => false,
    };
}

pub fn renderPipeline(arena: std.mem.Allocator, body: ast.Pipeline, lr: LoopRow) anyerror!ast.Pipeline {
    const stages = try arena.alloc(ast.Stage, body.stages.len);
    for (body.stages, stages) |src, *dst| dst.* = try renderStage(arena, src, lr);
    return .{ .stages = stages, .pos = body.pos, .show = body.show };
}

fn renderStage(arena: std.mem.Allocator, src: ast.Stage, lr: LoopRow) anyerror!ast.Stage {
    var dst = src;
    dst.hints = try renderHints(arena, src.hints, lr);
    switch (src.node) {
        .read => |rd| dst.node = .{ .read = try renderRead(arena, rd, lr) },
        .union_ => |u| dst.node = .{ .union_ = try renderUnion(arena, u, lr) },
        .write => |w| dst.node = .{ .write = try renderWrite(arena, w, lr) },
        .filter => |e| dst.node = .{ .filter = try renderExpr(arena, e, lr) },
        .select => |items| dst.node = .{ .select = try renderSelect(arena, items, lr) },
        .aggregate => |ag| {
            const aggs = try arena.alloc(ast.AggItem, ag.aggs.len);
            for (ag.aggs, 0..) |a, i| aggs[i] = .{ .name = a.name, .func = a.func, .arg = if (a.arg) |e| try renderExpr(arena, e, lr) else null, .distinct = a.distinct };
            const rolls = if (ag.rolls) |r| blk: {
                const out = try arena.create(ast.Rolls);
                out.* = .{ .keys = try renderQuals(arena, r.keys, lr), .sets = r.sets, .bits = r.bits };
                break :blk out;
            } else null;
            dst.node = .{ .aggregate = .{ .aggs = aggs, .by = try renderQuals(arena, ag.by, lr), .by_rest = ag.by_rest, .on_empty = ag.on_empty, .rolls = rolls } };
        },
        .distinct => |d| if (d.on) |on| {
            dst.node = .{ .distinct = .{ .on = try renderQuals(arena, on, lr) } };
        },
        .sort => |st| {
            const keys = try arena.alloc(ast.SortKey, st.keys.len);
            for (st.keys, keys) |k, *o| o.* = .{ .field = try renderQual(arena, k.field, lr), .desc = k.desc, .nulls_first = k.nulls_first, .position = k.position };
            dst.node = .{ .sort = .{ .keys = keys, .hidden = st.hidden } };
        },
        .limit => |l| {
            var r = l;
            if (l.count_expr) |e| r.count_expr = try renderExpr(arena, e, lr);
            if (l.offset_expr) |e| r.offset_expr = try renderExpr(arena, e, lr);
            dst.node = .{ .limit = r };
        },
        .lookup => |lk| {
            var r = lk;
            r.path = try interpAll(arena, lk.path, lr);
            r.hints = try renderHints(arena, lk.hints, lr);
            const args = try arena.alloc(*ast.Expr, lk.args.len);
            for (lk.args, args) |e, *o| o.* = try renderExpr(arena, e, lr);
            r.args = args;
            dst.node = .{ .lookup = r };
        },
        .join => |j| {
            var r = j;
            r.left_keys = try renderQuals(arena, j.left_keys, lr);
            r.right_keys = try renderQuals(arena, j.right_keys, lr);
            r.own_cols = try renderQuals(arena, j.own_cols, lr);
            if (j.asof) |a| r.asof = .{ .op = a.op, .left = try renderQual(arena, a.left, lr), .right = try renderQual(arena, a.right, lr) };
            if (j.right_filter) |e| r.right_filter = try renderExpr(arena, e, lr);
            if (j.residual) |e| r.residual = try renderExpr(arena, e, lr);
            if (j.deferred.len > 0) {
                const keys = try arena.alloc(ast.DeferredKey, j.deferred.len);
                for (j.deferred, keys) |k, *o| {
                    o.* = k;
                    o.a = try renderExpr(arena, k.a, lr);
                    o.b = try renderExpr(arena, k.b, lr);
                    if (k.where) |w| o.where = try renderExpr(arena, w, lr);
                }
                r.deferred = keys;
            }
            dst.node = .{ .join = r };
        },
        .window => |w| {
            var r = w;
            r.partition_by = try renderQuals(arena, w.partition_by, lr);
            const keys = try arena.alloc(ast.SortKey, w.order_by.len);
            for (w.order_by, keys) |k, *o| o.* = .{ .field = try renderQual(arena, k.field, lr), .desc = k.desc, .nulls_first = k.nulls_first };
            r.order_by = keys;
            const funcs = try arena.alloc(ast.WindowFunc, w.funcs.len);
            for (w.funcs, funcs) |f, *o| {
                o.* = f;
                if (f.arg) |q| o.arg = try renderQual(arena, q, lr);
                if (f.default) |e| o.default = try renderExpr(arena, e, lr);
                if (f.offset_expr) |e| o.offset_expr = try renderExpr(arena, e, lr);
            }
            r.funcs = funcs;
            dst.node = .{ .window = r };
        },
        else => {},
    }
    return dst;
}

const RenderCtx = struct { arena: std.mem.Allocator, lr: LoopRow };

fn renderRecur(ctx: RenderCtx, e: *const ast.Expr) anyerror!*ast.Expr {
    return renderExpr(ctx.arena, e, ctx.lr);
}

fn renderExpr(arena: std.mem.Allocator, e: *const ast.Expr, lr: LoopRow) anyerror!*ast.Expr {
    if (e.* == .str_lit) return try mk(arena, .{ .str_lit = try interpAll(arena, e.str_lit, lr) });
    if (e.* == .field) {
        if (e.field.dollar) if (e.field.single()) |nm| {
            if (lr.loopVar(arena, nm)) |v| return mkLit(arena, v);
        };
        const q = try renderQual(arena, e.field, lr);
        if (q.parts.ptr != e.field.parts.ptr) return mk(arena, .{ .field = q });
    }
    return ast.rebuildExpr(arena, e, RenderCtx{ .arena = arena, .lr = lr }, renderRecur);
}

fn renderQuals(arena: std.mem.Allocator, qs: []const ast.QualName, lr: LoopRow) ![]const ast.QualName {
    const out = try arena.alloc(ast.QualName, qs.len);
    for (qs, out) |q, *o| o.* = try renderQual(arena, q, lr);
    return out;
}

fn renderSelect(arena: std.mem.Allocator, items: []const ast.SelectItem, lr: LoopRow) ![]const ast.SelectItem {
    const out = try arena.alloc(ast.SelectItem, items.len);
    for (items, 0..) |it, i| out[i] = switch (it) {
        .field => |q| .{ .field = try renderQual(arena, q, lr) },
        .computed => |c| .{ .computed = .{
            .name = try interpAll(arena, c.name, lr),
            .expr = try renderExpr(arena, c.expr, lr),
        } },
        .star_except => |names| blk: {
            var rendered = std.array_list.Managed([]const u8).init(arena);
            for (names) |n| {
                const text = if (std.mem.indexOf(u8, n, "${") != null) try interpAll(arena, n, lr) else n;
                var parts = std.mem.splitScalar(u8, text, ',');
                while (parts.next()) |p| {
                    const nm = std.mem.trim(u8, p, " \t\r\n");
                    if (nm.len > 0) try rendered.append(nm);
                }
            }
            break :blk .{ .star_except = try rendered.toOwnedSlice() };
        },
        else => it,
    };
    return out;
}

const ForCtx = struct {
    owns_report: bool = false,
    fe: ast.ForEach,
    needles: []const []const u8,
    rows: []const Row,
    base: *Env,
    body: BodyFn,
    worker_opts: RunOptions,
    on_error: OnError,
    outcomes: ?*OutcomeSink = null,
    outer: *const LoopRow,
    counted: bool = false,
    next: std.atomic.Value(usize) = std.atomic.Value(usize).init(0),
    rows_out: platform.Atomic(u64) = platform.Atomic(u64).init(0),
    failures: platform.Atomic(u64) = platform.Atomic(u64).init(0),
    wrote_sink: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    stop: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    mu: std.Thread.Mutex = .{},
    first_err_buf: [640]u8 = undefined,
    first_err_len: usize = 0,
    first_retryable: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    src_name: []const u8 = "",
    sink_name: []const u8 = "",
};

/// `item` is the retry identity in the outcome sink (the first cell); `label` the
/// human row identity and `msg` the resolved diagnostic.
fn forRecordFail(ctx: *ForCtx, item: []const u8, label: []const u8, msg: []const u8, retryable: bool, shown: bool) void {
    _ = ctx.failures.fetchAdd(1, .monotonic);
    if (ctx.outcomes) |sink| sink.recordShown(item, false, msg, retryable, shown);
    ctx.mu.lock();
    defer ctx.mu.unlock();
    if (ctx.first_err_len == 0) {
        const lab = label[0..@min(label.len, 96)];
        const why = msg[0..@min(msg.len, 512)];
        const s = std.fmt.bufPrint(&ctx.first_err_buf, "row {s}: {s}", .{ lab, why }) catch ctx.first_err_buf[0..0];
        ctx.first_err_len = s.len;
        ctx.first_retryable.store(retryable, .monotonic);
    }
    if (ctx.on_error == .stop) ctx.stop.store(true, .release);
}

/// A sequential loop row's own arena, as a PARALLEL row has one: what a row
/// plans, reads and groups goes when it ends, so a long loop runs in the memory of
/// one row. What a row may leave in `env` pointing into that arena is put back as
/// it was, or, for the target read after the row, copied out; the source and sink
/// names are static or the program's, and a message is in `Diag`'s own buffer.
const RowScope = struct {
    arena: std.mem.Allocator,
    materialized: @FieldType(Env, "materialized"),
    folder_memo: @FieldType(Env, "folder_memo"),
    tables: @FieldType(Env, "tables"),
    pipe: @FieldType(Env, "pipe"),
    mem_sink: @FieldType(Env, "mem_sink"),
    sink_label_prefix: @FieldType(Env, "sink_label_prefix"),
    last_target: []const u8,

    fn enter(env: *Env, row: std.mem.Allocator, row_tables: *lake.Memo) RowScope {
        const kept = RowScope{ .arena = env.arena, .materialized = env.materialized, .folder_memo = env.folder_memo, .tables = env.tables, .pipe = env.pipe, .mem_sink = env.mem_sink, .sink_label_prefix = env.sink_label_prefix, .last_target = env.last_target };
        env.arena = row;
        env.folder_memo = .empty;
        if (env.tables != null) env.tables = row_tables;
        return kept;
    }

    fn leave(self: RowScope, env: *Env) void {
        env.arena = self.arena;
        env.materialized = self.materialized;
        env.folder_memo = self.folder_memo;
        env.tables = self.tables;
        env.pipe = self.pipe;
        env.mem_sink = self.mem_sink;
        env.sink_label_prefix = self.sink_label_prefix;
        env.last_target = self.keep(env.last_target, self.last_target);
    }

    fn keep(self: RowScope, now: []const u8, before: []const u8) []const u8 {
        if (now.ptr == before.ptr and now.len == before.len) return now;
        return self.arena.dupe(u8, now) catch before;
    }
};

/// The worker Env is a copy of the run's (`Env.forThread`), not a field list: listing
/// fields once dropped `explain`, `stdout_format` and the replay label pinning in
/// PARALLEL loops.
fn forWorker(ctx: *ForCtx, _: usize) void {
    const gpa = ctx.base.gpa;
    while (true) {
        if (aborting()) break;
        if (ctx.on_error == .stop and ctx.stop.load(.acquire)) break;
        const i = parallel.claim(&ctx.next, ctx.rows.len, .monotonic) orelse break;
        const row = ctx.rows[i];

        var w_arena = std.heap.ArenaAllocator.init(gpa);
        defer w_arena.deinit();
        var w_batch = std.heap.ArenaAllocator.init(gpa);
        defer w_batch.deinit();
        var w_sources = std.array_list.Managed(driver.Source).init(w_arena.allocator());
        var w_diag = Diag{};
        var w_errctx = op.ErrCtx{};
        var w_env = ctx.base.forThread(w_arena.allocator()) catch {
            forRecordFail(ctx, row[0], rowLabel(w_arena.allocator(), ctx.needles, row), "OutOfMemory", false, false);
            break;
        };
        w_env.folder_memo = .empty;
        w_env.catalog_dirty = .empty;
        w_env.catalog_used = .empty;
        w_env.catalog_notes = .empty;
        w_env.tables = null;
        w_env.scan_cache = null;
        w_env.gpa = gpa;
        w_env.sources = &w_sources;
        w_env.diag = &w_diag;
        w_env.errctx = &w_errctx;
        w_env.item_reported = false;
        w_env.loop_row = i + 1;
        w_env.loop_rows = ctx.rows.len;
        if (ctx.owns_report) w_env.report_row = i + 1;
        var w_rows = obs.RowCounter{ .up = ctx.base.rows_read };
        w_env.rows_read = &w_rows;
        var w_bindings = ctx.base.bindings.cloneWithAllocator(w_arena.allocator()) catch {
            forRecordFail(ctx, row[0], rowLabel(w_arena.allocator(), ctx.needles, row), "OutOfMemory", false, false);
            break;
        };
        w_env.bindings = &w_bindings;
        var st = Stats{ .run_id = 0 };
        var lanes: usize = 1;
        const lr = LoopRow{ .names = ctx.needles, .types = ctx.fe.var_types, .cells = row, .outer = ctx.outer };
        if (ctx.body(&w_env, ctx.fe.body, lr, ctx.worker_opts, &st, &lanes, &w_batch)) |_| {
            _ = ctx.rows_out.fetchAdd(st.rows_out, .monotonic);
            if (ctx.outcomes) |sink| sink.record(row[0], true, "", false);
        } else |e| {
            if (e == error.Aborted) {
                for (w_sources.items) |sc| sc.close();
                break;
            }
            const emsg = if (w_diag.msg.len > 0) w_diag.msg else op.failLabel(e);
            const label = rowLabel(w_arena.allocator(), ctx.needles, row);
            if (ctx.on_error == .continue_ and !w_env.item_reported) w_env.log.log(.err, "for-each row {s}: {s}", .{ label, emsg });
            forRecordFail(ctx, row[0], label, emsg, isTransient(e) or w_diag.retryable, w_env.item_reported);
        }
        if (w_env.wrote_sink) ctx.wrote_sink.store(true, .monotonic);
        {
            ctx.mu.lock();
            defer ctx.mu.unlock();
            if (ctx.src_name.len == 0) ctx.src_name = w_env.src_name;
            if (ctx.sink_name.len == 0) ctx.sink_name = w_env.sink_name;
        }
        for (w_sources.items) |sc| sc.close();
        if (ctx.base.progress) |p| p.loopTick(ctx.counted);
    }
}

const max_call_depth = 16;

/// The PARAMs and LETs as interpolation bindings, rendered to text like a
/// discovery cell; `resolveLets` has already folded LETs into `params`.
pub fn buildScriptScope(arena: std.mem.Allocator, params: *std.StringHashMap(Value)) !LoopRow {
    const n = params.count();
    if (n == 0) return no_loop_vars;
    const names = try arena.alloc([]const u8, n);
    const cells = try arena.alloc([]const u8, n);
    const nulls = try arena.alloc(bool, n);
    const values = try arena.alloc(Value, n);
    var i: usize = 0;
    var it = params.iterator();
    while (it.next()) |kv| {
        names[i] = kv.key_ptr.*;
        cells[i] = try eval.valueToString(arena, kv.value_ptr.*);
        nulls[i] = kv.value_ptr.isNull();
        values[i] = kv.value_ptr.*;
        i += 1;
    }
    return .{ .names = names, .cells = cells, .script = true, .nulls = nulls, .values = values };
}

/// `c` with its options bound to the script's PARAMs and LETs once, before any read:
/// a value that is one `$name` becomes that value's literal, and each `${...}` in a
/// text value, or in a PAGINATE / WITH value, is rendered against `scope`, so a
/// token a LET computed reaches `header_value = $tok` as written.
pub fn bindConnection(arena: std.mem.Allocator, c: ast.Connection, params: *const std.StringHashMap(Value), scope: LoopRow) !ast.Connection {
    var out = c;
    const config = try arena.alloc(ast.Attr, c.config.len);
    for (c.config, config) |a, *dst| {
        dst.* = a;
        switch (a.value.*) {
            .field => |q| if (q.dollar and q.parts.len == 1) if (params.get(q.parts[0])) |v| {
                dst.value = try mkLit(arena, v);
            },
            .str_lit => |t| if (std.mem.indexOf(u8, t, "${") != null) {
                dst.value = try mk(arena, .{ .str_lit = try interpAll(arena, t, scope) });
            },
            else => {},
        }
    }
    out.config = config;
    out.hints = try renderHints(arena, c.hints, scope);
    return out;
}

/// Interpolate `${...}` holes against script scope alone, for statements outside
/// any `FOR EACH`. Runs even with no PARAM or LET, as a hole may be `today()`.
pub fn renderScriptScope(env: *Env, p: ast.Pipeline) !ast.Pipeline {
    return renderBound(env, p, .{
        .names = &[_][]const u8{},
        .cells = &[_][]const u8{},
        .outer = &env.script_scope,
    });
}

/// `renderPipeline`, its `now()` and `today()` stamped with this statement's one
/// instant (`env.now_us`, which the bindings it plans are stamped with too), then
/// its LIMIT and OFFSET expressions evaluated against the script's PARAMs and LETs,
/// before anything plans on their numbers.
pub fn renderBound(env: *Env, p: ast.Pipeline, lr: LoopRow) !ast.Pipeline {
    env.now_us = std.time.microTimestamp();
    const rendered = try env.arena.alloc(ast.Stage, p.stages.len);
    for (p.stages, rendered) |src, *dst| dst.* = renderStage(env.arena, src, lr) catch |e| {
        if (e == error.OutOfMemory) return e;
        const err = planErr(env.diag, op.failLabel(e));
        env.diag.pos = src.pos;
        return err;
    };
    const r = ast.Pipeline{ .stages = try ast.stampClock(env.arena, rendered, env.now_us.?), .pos = p.pos, .show = p.show };
    var ad = analyze.Diag{};
    const stages = analyze.bindLimits(env.arena, r.stages, env.params_expr, &ad) catch |e| return aErr(env, &ad, e);
    return .{ .stages = stages, .pos = r.pos, .show = r.show };
}

/// `CALL f(a, b)`: a plan-time statement macro run as one sequential FOR EACH
/// iteration over a hand-built row of its arguments. Depth is capped since a cycle would never end.
/// The program was expanded first, which refused a CALL of an unknown, scalar or table
/// function and filled its defaults, so the callee is a statement function taking every argument.
pub fn runCall(env: *Env, c: ast.CallStmt, outer: LoopRow, opts: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, run_body: BodyFn) anyerror!void {
    const fd = env.fns.get(c.name) orelse {
        const p = procedures.lookup(c.name) orelse unreachable;
        const sc = try outer.scope(env.arena, env.params);
        const dry = env.explain or c.explain;
        const step = try explain.openStep(env, dry, c.name);
        defer explain.closeStep(env, step);
        var rendered = c;
        const holes_row = if (outer.outer == null and !outer.script) LoopRow{ .names = outer.names, .types = outer.types, .cells = outer.cells, .nulls = outer.nulls, .values = outer.values, .outer = &env.script_scope } else outer;
        const args = try env.arena.alloc(*ast.Expr, c.args.len);
        for (c.args, args) |a, *o| o.* = try renderTextHoles(env.arena, a, holes_row);
        rendered.args = args;
        return procedures.run(env, p, rendered, .{ .names = sc.names, .values = sc.values }, dry);
    };
    const body = switch (fd.body) {
        .stmts => |b| b,
        .expr, .table => unreachable,
    };
    std.debug.assert(c.args.len == fd.params.len);
    if (env.call_depth >= max_call_depth) {
        const e = planErr(env.diag, try msgfmt.allocPrint(env.arena, "CALL nesting too deep (recursive?) at `{s}`", .{c.name}));
        env.diag.pos = c.pos;
        return e;
    }

    const sc = try outer.scope(env.arena, env.params);

    const pnames = try env.arena.alloc([]const u8, fd.params.len);
    const ptypes = try env.arena.alloc(?types.Type, fd.params.len);
    for (fd.params, 0..) |p, i| {
        pnames[i] = p.name;
        ptypes[i] = p.ty;
    }
    const cells = switch (try analyze.callArgs(env.arena, c, fd.params, .{ .names = sc.names, .values = sc.values })) {
        .cells => |cs| cs,
        .problem => |why| {
            const e = planErr(env.diag, why);
            env.diag.pos = c.pos;
            return e;
        },
    };

    env.log.log(.info, "call {s}: {d} argument(s) [depth {d}]", .{ c.name, cells.len, env.call_depth + 1 });
    env.call_depth += 1;
    defer env.call_depth -= 1;
    const was_explain = env.explain;
    var body_opts = opts;
    if (c.explain) {
        env.explain = true;
        body_opts.explain = true;
    }
    defer env.explain = was_explain;
    explain.say(env, "CALL {s}({s})", .{ c.name, rowLabel(env.arena, pnames, cells) });
    try run_body(env, body, .{ .names = pnames, .types = ptypes, .cells = cells, .outer = &env.script_scope }, body_opts, stats, lanes_used, batch_arena);
}

/// Render a `PRINT` argument with the helper that formats any cell, so a
/// non-string renders as it would in a sink.
pub fn printText(arena: std.mem.Allocator, e: *const ast.Expr, lr: LoopRow, params: *std.StringHashMap(Value)) !analyze.Printed {
    const sc = try lr.scope(arena, params);
    return analyze.printed(arena, e, .{ .names = sc.names, .values = sc.values });
}

/// Logs at `info` on stderr through the run logger (level filter, JSON format,
/// no lane interleaving); stdout stays reserved for data.
pub fn runPrint(env: *Env, p: ast.Print, lr: LoopRow) anyerror!void {
    switch (try printText(env.arena, p.expr, lr, env.params)) {
        .text => |text| env.log.script(text),
        .problem => |why| {
            const e = planErr(env.diag, why);
            env.diag.pos = p.pos;
            return e;
        },
    }
}

/// `THROW 'msg' [WHEN cond]`: only a `true` condition fires, an absent one always
/// does. A fired guard is permanent, so `retryable` is cleared.
pub fn runThrow(env: *Env, t: ast.Throw, outer: LoopRow) anyerror!void {
    const sc = try outer.scope(env.arena, env.params);
    errdefer env.diag.stamp(t.pos);
    const why = (try analyze.throwVerdict(env.arena, t, .{ .names = sc.names, .values = sc.values })) orelse return;
    env.diag.retryable = false;
    const err = planErr(env.diag, why);
    env.diag.markThrown();
    return err;
}

/// The top-level THROWs that read only PARAMs and expression LETs, decided before
/// anything runs; the rest (over a query LET) fire where they stand.
pub fn runEarlyThrows(env: *Env, stmts: []const ast.Stmt) anyerror!void {
    for (stmts) |s| {
        if (s != .throw) continue;
        const known = for ([_]?*ast.Expr{ s.throw.when, s.throw.message }) |maybe| {
            const e = maybe orelse continue;
            if (!try readsOnlyParams(env, e)) break false;
        } else true;
        if (known) try runThrow(env, s.throw, no_loop_vars);
    }
}

fn readsOnlyParams(env: *Env, e: *const ast.Expr) !bool {
    const Walk = struct {
        env: *Env,
        ok: *bool,
        fn recur(w: @This(), x: *const ast.Expr) anyerror!*ast.Expr {
            if (x.* == .field and !(x.field.dollar and w.env.params.contains(x.field.parts[0]))) w.ok.* = false;
            return ast.rebuildExpr(w.env.arena, x, w, recur);
        }
    };
    var ok = true;
    _ = try Walk.recur(.{ .env = env, .ok = &ok }, e);
    return ok;
}

/// Run the body once per discovered row; `mode` (sequential|parallel) and
/// `on_error` (stop|continue) come from `@[...]`.
pub fn runForEach(env: *Env, fe: ast.ForEach, opts_in: RunOptions, stats: *Stats, lanes_used: *usize, batch_arena: *std.heap.ArenaAllocator, run_body: BodyFn, outer: *const LoopRow) !void {
    const was_explain = env.explain;
    defer env.explain = was_explain;
    var opts = opts_in;
    if (fe.explain) {
        env.explain = true;
        opts.explain = true;
    }
    const mode: ForMode = if (forHintIdent(fe.hints, "mode")) |m|
        (if (std.mem.eql(u8, m, "parallel")) ForMode.parallel else ForMode.sequential)
    else
        .sequential;
    const on_error: OnError = if (forHintIdent(fe.hints, "on_error")) |m|
        (if (std.mem.eql(u8, m, "continue")) OnError.continue_ else OnError.stop)
    else
        .stop;

    const rows = blk: {
        errdefer env.diag.stamp(fe.pos);
        const step = try explain.openStep(env, env.explain, "FOR EACH discovery");
        defer explain.closeStep(env, step);
        break :blk switch (fe.source) {
            .read => |rd| try discoverRows(env, rd, fe.var_names.len),
            .json_path => |p| try discoverRowsJson(env, p, fe.var_names),
            .pipeline => |p| try discoverRowsPipeline(env, p, fe.var_names.len),
        };
    };
    env.log.log(.debug, "for-each {s}: {d} row(s) [{s}, on_error={s}]", .{ fe.var_names[0], rows.len, @tagName(mode), if (on_error == .continue_) "continue" else "stop" });
    if (rows.len == 0) return;
    var report: explain.LoopReport = undefined;
    const owns_report = env.explain and env.loop_report == null;
    if (owns_report) {
        const labels = try env.arena.alloc([]const u8, rows.len);
        for (rows, labels) |row, *l| l.* = rowLabel(env.arena, fe.var_names, row);
        report = .{ .gpa = env.gpa, .labels = labels, .text = .init(env.gpa) };
        env.loop_report = &report;
    }
    defer if (owns_report) {
        env.loop_report = null;
        report.finish(env.arena);
    };
    const needles = fe.var_names;
    const counted = if (env.progress) |p| p.loopBegin(rows.len) else false;
    defer if (env.progress) |p| p.loopEnd();

    const outer_row = env.loop_row;
    const outer_rows = env.loop_rows;
    defer {
        env.loop_row = outer_row;
        env.loop_rows = outer_rows;
    }
    switch (mode) {
        .sequential => {
            var failures: usize = 0;
            var first_err: ?[]const u8 = null;
            for (rows, 0..) |row, ri| {
                if (aborting()) return error.Aborted;
                env.loop_row = ri + 1;
                env.loop_rows = rows.len;
                if (owns_report) env.report_row = ri + 1;
                if (ri > 0) if (env.progress) |p| p.loopTick(counted);
                explain.say(env, "FOR EACH row {d} of {d}: {s}", .{ ri + 1, rows.len, rowLabel(env.arena, needles, row) });
                const base = env.sources.items.len;
                env.diag.retryable = false;
                env.diag.msg = "";
                env.diag.pos = null;
                const lr = LoopRow{ .names = needles, .types = fe.var_types, .cells = row, .outer = outer };
                var row_mem = std.heap.ArenaAllocator.init(env.gpa);
                defer row_mem.deinit();
                var row_tables = lake.Memo{ .gpa = env.gpa, .running = true };
                defer row_tables.deinit();
                const kept = RowScope.enter(env, row_mem.allocator(), &row_tables);
                const ran = run_body(env, fe.body, lr, opts, stats, lanes_used, batch_arena);
                kept.leave(env);
                if (ran) |_| {
                    for (env.sources.items[base..]) |sc| sc.close();
                    env.sources.shrinkRetainingCapacity(base);
                    if (opts.outcomes) |sink| sink.record(row[0], true, "", false);
                } else |e| {
                    for (env.sources.items[base..]) |sc| sc.close();
                    env.sources.shrinkRetainingCapacity(base);
                    if (e == error.Aborted) return error.Aborted;
                    failures += 1;
                    const emsg = if (env.diag.msg.len > 0) env.diag.msg else op.failLabel(e);
                    const label = rowLabel(env.arena, needles, row);
                    if (opts.outcomes) |sink| sink.recordShown(row[0], false, emsg, isTransient(e) or env.diag.retryable, env.item_reported);
                    if (on_error == .continue_ and !env.item_reported) env.log.log(.err, "for-each row {s}: {s}", .{ label, emsg });
                    env.item_reported = false;
                    if (first_err == null)
                        first_err = msgfmt.allocPrint(env.arena, "row {s}: {s}", .{ label, emsg }) catch null;
                    if (on_error == .stop) {
                        if (isTransient(e)) env.diag.retryable = true;
                        if (first_err) |why| {
                            const at = env.diag.pos;
                            const err = planErr(env.diag, try msgfmt.allocPrint(env.arena, "for-each {s}", .{why}));
                            env.diag.pos = at orelse fe.pos;
                            return err;
                        }
                        return error.PlanFailed;
                    }
                }
            }
            if (failures > 0 and opts.outcomes == null) {
                const err = planErr(env.diag, try msgfmt.allocPrint(env.arena, "for-each: {d}/{d} failed (first: {s})", .{ failures, rows.len, first_err orelse "?" }));
                env.diag.pos = fe.pos;
                return err;
            }
        },
        .parallel => {
            var wopts = opts;
            wopts.threads = 1;
            const nworkers = @min(@max(opts.lanes(), @as(usize, 1)), rows.len);
            var ctx = ForCtx{ .owns_report = owns_report, .fe = fe, .needles = needles, .rows = rows, .base = env, .body = run_body, .worker_opts = wopts, .on_error = on_error, .outcomes = opts.outcomes, .outer = outer, .counted = counted };
            const lanes = try parallel.spawnJoin(env.arena, nworkers, forWorker, &ctx);
            if (aborting()) return error.Aborted;
            stats.rows_out += ctx.rows_out.load(.monotonic);
            lanes_used.* = @max(lanes_used.*, lanes);
            if (ctx.wrote_sink.load(.monotonic)) env.wrote_sink = true;
            if (env.src_name.len == 0) env.src_name = ctx.src_name;
            if (env.sink_name.len == 0) env.sink_name = ctx.sink_name;
            const fails = ctx.failures.load(.monotonic);
            if (fails > 0 and (on_error == .stop or opts.outcomes == null)) {
                if (ctx.first_retryable.load(.monotonic)) env.diag.retryable = true;
                const first = ctx.first_err_buf[0..ctx.first_err_len];
                const why = if (on_error == .stop)
                    try msgfmt.allocPrint(env.arena, "for-each {s}", .{first})
                else
                    try msgfmt.allocPrint(env.arena, "for-each: {d}/{d} failed (first: {s})", .{ fails, rows.len, first });
                const err = planErr(env.diag, why);
                env.diag.pos = fe.pos;
                return err;
            }
        },
    }
}

test "interpAll: bare-var fast path and expression bodies" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const names = [_][]const u8{ "name", "pk" };

    const empty = [_][]const u8{ "Account", "" };
    const empty_row = LoopRow{ .names = &names, .cells = &empty };
    try std.testing.expectEqualStrings("Account", try interpAll(a, "${name}", empty_row));
    try std.testing.expectEqualStrings("${nope}", try interpAll(a, "${nope}", empty_row));

    try std.testing.expectEqualStrings("crm_account", try interpAll(a, "crm_${lower(name)}", empty_row));
    try std.testing.expectEqualStrings("ACCOUNT", try interpAll(a, "${upper(name)}", empty_row));

    const key = "${if(pk == '', concat(lower(name), 'id'), pk)}";
    try std.testing.expectEqualStrings("accountid", try interpAll(a, key, empty_row));

    const given = [_][]const u8{ "ListMember", "lm_custom_id" };
    try std.testing.expectEqualStrings("lm_custom_id", try interpAll(a, key, .{ .names = &names, .cells = &given }));

    try std.testing.expectEqualStrings("}", try interpAll(a, "${if(pk == '', '}', pk)}", empty_row));
}

test "interpAll: malformed bodies error" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const names = [_][]const u8{ "name", "pk" };
    const vals = [_][]const u8{ "Account", "" };
    const row = LoopRow{ .names = &names, .cells = &vals };
    try std.testing.expectError(error.InterpFailed, interpAll(a, "${if(pk ==)}", row));
    try std.testing.expectError(error.InterpFailed, interpAll(a, "${name:lower}", row));
}

test "interpAll: a typed loop var binds as its type in an expression body" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const names = [_][]const u8{"port"};
    const expr = "${if(port >= 1000, 'big', 'small')}";

    const typed = [_]?types.Type{types.Type.init(.int)};
    try std.testing.expectEqualStrings("big", try interpAll(a, expr, .{ .names = &names, .types = &typed, .cells = &[_][]const u8{"9030"} }));
    try std.testing.expectEqualStrings("small", try interpAll(a, expr, .{ .names = &names, .types = &typed, .cells = &[_][]const u8{"80"} }));

    const untyped = [_]?types.Type{null};
    try std.testing.expectError(error.InterpFailed, interpAll(a, expr, .{ .names = &names, .types = &untyped, .cells = &[_][]const u8{"9030"} }));
}

test "PRINT renders literals, `||` over params, and a loop variable" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var params = std.StringHashMap(Value).init(a);
    try params.put("since", .{ .string = "2024-01-01" });
    try params.put("n", .{ .int = 7 });

    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const lit = try parser.parseExprStr(a, "'loading'", &pdiag);
    try std.testing.expectEqualStrings("loading", (try printText(a, lit, no_loop_vars, &params)).text);

    const cat = try parser.parseExprStr(a, "'since ' || $since", &pdiag);
    try std.testing.expectEqualStrings("since 2024-01-01", (try printText(a, cat, no_loop_vars, &params)).text);

    const num = try parser.parseExprStr(a, "$n", &pdiag);
    try std.testing.expectEqualStrings("7", (try printText(a, num, no_loop_vars, &params)).text);

    const lr = LoopRow{ .names = &[_][]const u8{"name"}, .cells = &[_][]const u8{"acme"} };
    const row = try parser.parseExprStr(a, "'company ' || $name", &pdiag);
    try std.testing.expectEqualStrings("company acme", (try printText(a, row, lr, &params)).text);
}

test "bindConnection: a `$name` option becomes its value's literal, a `${...}` in a text option or a WITH value is rendered, the rest kept" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var params = std.StringHashMap(Value).init(a);
    try params.put("tok", .{ .string = "abc" });
    try params.put("port", .{ .int = 5433 });
    const scope = try buildScriptScope(a, &params);
    const pos: ast.Pos = .{ .line = 1, .col = 1 };
    const tok_ref = try mk(a, .{ .field = .{ .parts = try a.dupe([]const u8, &.{"tok"}), .dollar = true } });
    const port_ref = try mk(a, .{ .field = .{ .parts = try a.dupe([]const u8, &.{"port"}), .dollar = true } });
    const config = [_]ast.Attr{
        .{ .key = "header_value", .value = tok_ref, .pos = pos },
        .{ .key = "port", .value = port_ref, .pos = pos },
        .{ .key = "base_url", .value = try mk(a, .{ .str_lit = "https://h/${upper(tok)}" }), .pos = pos },
        .{ .key = "user", .value = try mk(a, .{ .str_lit = "plain" }), .pos = pos },
    };
    const hints = [_]ast.Hint{.{ .key = "header", .value = .{ .str = "X-T: ${tok}" }, .pos = pos }};
    const c = try bindConnection(a, .{ .name = "h", .connector = "http", .config = &config, .pos = pos, .hints = &hints }, &params, scope);
    try std.testing.expectEqualStrings("abc", c.config[0].value.str_lit);
    try std.testing.expectEqual(@as(i64, 5433), c.config[1].value.int_lit);
    try std.testing.expectEqualStrings("https://h/ABC", c.config[2].value.str_lit);
    try std.testing.expectEqual(config[3].value, c.config[3].value);
    try std.testing.expectEqualStrings("X-T: abc", c.hints[0].value.str);
}

test "renderHints: a query parameter whose value is a NULL PARAM is left out, as a literal NULL is" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var params = std.StringHashMap(Value).init(a);
    try params.put("p", .null);
    try params.put("e", .{ .string = "" });
    const scope = try buildScriptScope(a, &params);
    const lr = LoopRow{ .names = &.{}, .cells = &.{}, .outer = &scope };
    const pos: ast.Pos = .{ .line = 1, .col = 1 };
    const hints = [_]ast.Hint{
        .{ .key = "query:a", .value = .{ .str = "${p}" }, .pos = pos },
        .{ .key = "query:b", .value = .{ .str = "${upper(p)}" }, .pos = pos },
        .{ .key = "query:c", .value = .{ .str = "${e}" }, .pos = pos },
        .{ .key = "query:d", .value = .{ .str = "${coalesce(p, 'x')}" }, .pos = pos },
        .{ .key = "query:f", .value = .{ .str = "${nope}" }, .pos = pos },
    };
    const out = try renderHints(a, &hints, lr);
    try std.testing.expectEqual(@as(usize, 3), out.len);
    try std.testing.expectEqualStrings("query:c", out[0].key);
    try std.testing.expectEqualStrings("", out[0].value.str);
    try std.testing.expectEqualStrings("x", out[1].value.str);
    try std.testing.expectEqualStrings("${nope}", out[2].value.str);
}
