//! Window calls. A call followed by `OVER` anywhere in a SELECT item, `f(args)
//! [IGNORE NULLS | RESPECT NULLS] [FILTER (WHERE c)] OVER (spec)` or `OVER w`, is
//! lifted out of its expression as it is parsed: it is recorded on the select core's
//! list (`Parser.win_sink`) and a hidden column `__w<n>` takes its place, the way a
//! scalar subquery leaves a `$__scalar<n>`. Outside a SELECT list (and ORDER BY)
//! there is no list, so OVER in WHERE, GROUP BY, HAVING or ON is refused.
//!
//! `Lower` turns the calls into stages: a projection computing every expression key
//! or argument into a hidden `__wa<n>` column (one per distinct expression) and
//! carrying the columns later items read, one window stage per distinct PARTITION
//! BY / ORDER BY, each sorting its own input, and the SELECT list's projection, which
//! evaluates an expression around a window over its hidden column. Every call writes
//! its hidden column, renamed by that last projection, so an alias never shadows a
//! column a window reads (`SUM(x) OVER (...) AS x`); a column a SELECT item renames
//! or computes over (`-x AS x`) is read under a hidden name too, the input's as SQL
//! has it (`Lower.shadowed`). Over a GROUP BY the windows run
//! after the aggregate and HAVING, their aggregates lifted into the aggregate stage
//! like any other (`SUM(SUM(x)) OVER ()`).
//!
//! Stages without ORDER BY run first, in order of appearance, so the first reads the
//! input order; a later one that depends on that order (a value function, a ROWS
//! frame) orders by a hidden ROW_NUMBER taken before any stage sorts.
//!
//! A call's `Spec` is its own keys and frame, or a named window (`base`) taken whole
//! when `bare` (`OVER w`), else extended (`OVER (w ORDER BY t)`).
//!
//! FILTER is desugared where it is written: `agg(x) FILTER (WHERE c)` is
//! `agg(if(c, x, null))` and `COUNT(*) FILTER (WHERE c)` is `count_if(c)`, exact
//! since every aggregate skips nulls, so GROUP BY, the parallel lanes and windows
//! all see an ordinary aggregate.
//!
//! A frame is `ROWS|RANGE <start>` (ending at CURRENT ROW) or `ROWS|RANGE BETWEEN
//! <start> AND <end>`. Checked here: a start after its end, UNBOUNDED FOLLOWING as a
//! start or UNBOUNDED PRECEDING as an end, a ROWS offset that is not a whole number,
//! and a RANGE offset without exactly one ORDER BY key; the key's type is checked by
//! the analyzer. Over a date or timestamp key a RANGE offset is a number of days or
//! an `INTERVAL 'n' DAY|HOUR|MINUTE|SECOND`.

const AliasSet = @import("../sql_parser.zig").AliasSet;
const Parser = @import("../sql_parser.zig").Parser;
const Error = @import("../sql_parser.zig").Error;
const Pos = @import("../sql_parser.zig").Pos;
const aggregates = @import("../aggregates.zig");
const stats = @import("stats.zig");
const ast = @import("../ast.zig");
const civil = @import("../../base/civil.zig");
const std = @import("std");
const scope = @import("../scope.zig");

pub const OrderExpr = struct { e: *ast.Expr, desc: bool, nulls_first: bool };

pub const Spec = struct {
    base: ?[]const u8 = null,
    bare: bool = false,
    partition: []const *ast.Expr = &.{},
    order: []const OrderExpr = &.{},
    frame: ?ast.WinFrame = null,
    pos: Pos,
};

pub const WinCall = struct {
    hidden: []const u8,
    name: []const u8,
    func: ast.WinFn,
    arg: ?*ast.Expr = null,
    offset: i64 = 1,
    offset_expr: ?*ast.Expr = null,
    default: ?*ast.Expr = null,
    distinct: bool = false,
    ignore_nulls: bool = false,
    spec: Spec,
    pos: Pos,
    out: ?[]const u8 = null,
};

pub const NamedWindow = struct { name: []const u8, spec: Spec };

/// `IGNORE NULLS` (true) or `RESPECT NULLS` (false), consumed, or null.
pub fn parseNullTreatment(self: *Parser) ?bool {
    if (!(self.isKw("ignore") or self.isKw("respect")) or !self.peekKw("nulls")) return null;
    const ignore = self.isKw("ignore");
    _ = self.advance();
    _ = self.advance();
    return ignore;
}

/// A further `IGNORE NULLS` / `RESPECT NULLS` into `nulls`, refused when one was
/// already given.
pub fn moreNullTreatment(self: *Parser, nulls: *?bool) Error!void {
    const pos = self.curPos();
    const n = parseNullTreatment(self) orelse return;
    if (nulls.* != null) return self.fail(pos, "IGNORE NULLS / RESPECT NULLS is given twice in one call", .{});
    nulls.* = n;
}

/// `FILTER (WHERE c)` after a call, or null with nothing consumed.
pub fn parseFilterClause(self: *Parser) Error!?*ast.Expr {
    if (!(self.isKw("filter") and self.peekTag() == .lparen)) return null;
    _ = self.advance();
    _ = self.advance();
    try self.expectKw("where");
    const c = try self.parseExpr();
    _ = try self.expect(.rparen);
    return c;
}

/// An aggregate call with its FILTER folded into the argument.
pub fn applyFilter(self: *Parser, name: []const u8, args: []*ast.Expr, c: *ast.Expr, pos: Pos) Error!struct { name: []const u8, args: []*ast.Expr } {
    if (aggregates.lookup(name) == null)
        return self.fail(pos, "FILTER (WHERE …) applies to an aggregate; `{s}` is not one", .{name});
    if (args.len == 0) {
        if (aggregates.lookup(name) != .count) return self.fail(pos, "`{s}` needs an argument", .{name});
        const one = try self.arena.alloc(*ast.Expr, 1);
        one[0] = c;
        return .{ .name = "count_if", .args = one };
    }
    const out = try self.arena.dupe(*ast.Expr, args);
    if (args[0].* == .call and std.mem.eql(u8, args[0].call.name, aggregates.percentile_fn)) {
        const inner = try self.arena.dupe(*ast.Expr, args[0].call.args);
        inner[0] = try self.mk(.{ .cond = .{ .cond = c, .then = inner[0], .els = try self.mk(.null_lit) } });
        out[0] = try self.mk(.{ .call = .{ .name = aggregates.percentile_fn, .args = inner } });
        return .{ .name = name, .args = out };
    }
    out[0] = try self.mk(.{ .cond = .{ .cond = c, .then = args[0], .els = try self.mk(.null_lit) } });
    return .{ .name = name, .args = out };
}

/// The call `name(args)` just parsed, at `OVER`: recorded on the select core's list,
/// and replaced by its hidden column.
pub fn parseWindowCall(self: *Parser, name: []const u8, args: []const *ast.Expr, distinct: bool, nulls: ?bool, pos: Pos) Error!*ast.Expr {
    return windowCall(self, name, args, distinct, nulls, pos, try parseOver(self, pos));
}

/// `OVER (...)` or `OVER name`, at `OVER`.
pub fn parseOver(self: *Parser, pos: Pos) Error!Spec {
    if (self.win_sink == null)
        return self.fail(pos, "a window function is only allowed in the SELECT list or ORDER BY — compute it in a derived table or CTE to filter, group or join on it", .{});
    _ = self.advance();
    if (self.eat(.lparen)) return self.parseSpecBody(pos);
    return .{ .base = try self.expectIdent(), .bare = true, .pos = pos };
}

/// `name(args)` over the window `spec`, recorded on the select core's list and
/// replaced by its hidden column.
pub fn windowCall(self: *Parser, name: []const u8, args: []const *ast.Expr, distinct: bool, nulls: ?bool, pos: Pos, spec: Spec) Error!*ast.Expr {
    const sink = self.win_sink orelse
        return self.fail(pos, "a window function is only allowed in the SELECT list or ORDER BY — compute it in a derived table or CTE to filter, group or join on it", .{});
    const func: ast.WinFn = if (std.meta.stringToEnum(ast.WinKind, name)) |k|
        .{ .win = k }
    else if (aggregates.lookup(name)) |a|
        .{ .agg = a }
    else
        return self.fail(pos, "`{s}` is not a window function — over a window, basalt computes every aggregate and row_number, rank, dense_rank, percent_rank, cume_dist, ntile, lag, lead, first_value, last_value and nth_value", .{name});
    var call = WinCall{ .hidden = "", .name = name, .func = func, .distinct = distinct, .ignore_nulls = nulls orelse false, .spec = .{ .pos = pos }, .pos = pos };
    try self.windowArgs(&call, args);
    if (nulls != null) {
        const takes = func == .win and switch (func.win) {
            .lag, .lead, .first_value, .last_value, .nth_value => true,
            else => false,
        };
        if (!takes) return self.fail(pos, "IGNORE NULLS and RESPECT NULLS apply to LAG, LEAD, FIRST_VALUE, LAST_VALUE and NTH_VALUE, not `{s}`", .{name});
    }
    call.spec = spec;
    for (sink.items) |prev| {
        if (call.arg) |a| if (refsName(a, prev.hidden)) return nested(self, pos);
        for (call.spec.partition) |e| if (refsName(e, prev.hidden)) return nested(self, pos);
        for (call.spec.order) |o| if (refsName(o.e, prev.hidden)) return nested(self, pos);
    }
    call.hidden = try self.freshName("__w{d}");
    try sink.append(call);
    return self.mk(.{ .field = try self.singleName(call.hidden) });
}

fn nested(self: *Parser, pos: Pos) Error {
    return self.fail(pos, "window functions cannot be nested — compute the inner one in a derived table or CTE first", .{});
}

fn wholeNumber(e: *const ast.Expr) ?i64 {
    return if (e.* == .int_lit) e.int_lit else null;
}

/// Whether `e` reads no column, so the planner can fold it (`1 + 1`, `$n`).
fn constant(e: *const ast.Expr) bool {
    const S = struct {
        fn column(_: void, n: *const ast.Expr) ?bool {
            return if (n.* == .field) !n.field.dollar else null;
        }
    };
    return !ast.anyExpr(e, {}, S.column);
}

pub fn windowArgs(self: *Parser, call: *WinCall, args: []const *ast.Expr) Error!void {
    const name = call.name;
    switch (call.func) {
        .win => |k| {
            if (call.distinct) return self.fail(call.pos, "DISTINCT applies to an aggregate, not `{s}`", .{name});
            switch (k) {
                .row_number, .rank, .dense_rank, .percent_rank, .cume_dist => if (args.len != 0)
                    return self.fail(call.pos, "`{s}()` takes no arguments", .{name}),
                .ntile => {
                    if (args.len != 1) return self.fail(call.pos, "NTILE takes one argument, the number of buckets", .{});
                    if (wholeNumber(args[0]) == null and constant(args[0])) {
                        call.offset_expr = args[0];
                    } else {
                        const n = wholeNumber(args[0]) orelse 0;
                        if (n < 1) return self.fail(call.pos, "NTILE takes a positive whole number of buckets", .{});
                        call.offset = n;
                    }
                },
                .lag, .lead => {
                    if (args.len < 1 or args.len > 3) return self.fail(call.pos, "`{s}` takes (column[, offset[, default]])", .{name});
                    call.arg = args[0];
                    if (args.len >= 2) {
                        const o = args[1];
                        if (o.* == .unary and o.unary.op == .neg and o.unary.e.* == .int_lit)
                            return self.fail(call.pos, "LAG/LEAD offset must not be negative — use the other function", .{});
                        if (wholeNumber(o)) |n| {
                            call.offset = n;
                        } else if (constant(o)) {
                            call.offset_expr = o;
                        } else return self.fail(call.pos, "LAG/LEAD offset must be a constant integer", .{});
                    }
                    if (args.len == 3) {
                        if (!constant(args[2]))
                            return self.fail(call.pos, "LAG/LEAD default must be a constant — a literal, an expression of literals or a $param", .{});
                        call.default = args[2];
                    }
                },
                .first_value, .last_value => {
                    if (args.len != 1) return self.fail(call.pos, "`{s}` takes one argument", .{name});
                    call.arg = args[0];
                },
                .nth_value => {
                    if (args.len != 2) return self.fail(call.pos, "NTH_VALUE takes (column, n)", .{});
                    call.arg = args[0];
                    if (wholeNumber(args[1]) == null and constant(args[1])) {
                        call.offset_expr = args[1];
                    } else {
                        const n = wholeNumber(args[1]) orelse 0;
                        if (n < 1) return self.fail(call.pos, "NTH_VALUE's position must be a positive whole number", .{});
                        call.offset = n;
                    }
                },
            }
        },
        .agg => |a| {
            if (!aggregates.spec(a).windowed) return self.fail(call.pos, "`{s}` is not available over a window — aggregate in a derived table or CTE and join it back", .{name});
            if (args.len == 0 and a != .count) return self.fail(call.pos, "`{s}` needs an argument", .{name});
            if (call.distinct and a != .count) return self.fail(call.pos, "DISTINCT over a window is only supported inside COUNT", .{});
            if (call.distinct and args.len == 0) return self.fail(call.pos, "COUNT(DISTINCT …) needs an argument", .{});
            if (args.len > 0) call.arg = args[0];
        },
    }
}

/// The inside of `OVER (...)` or `WINDOW w AS (...)`, past its `(`.
pub fn parseSpecBody(self: *Parser, pos: Pos) Error!Spec {
    var spec = Spec{ .pos = pos };
    if (self.atName() and !self.isKw("partition") and !self.isKw("order") and !self.isKw("rows") and !self.isKw("range") and !self.isKw("groups"))
        spec.base = try self.expectIdent();
    if (self.eatKw("partition")) {
        try self.expectKw("by");
        var keys = std.array_list.Managed(*ast.Expr).init(self.arena);
        while (true) {
            try keys.append(try self.parseExpr());
            if (!self.eat(.comma)) break;
        }
        spec.partition = try keys.toOwnedSlice();
    }
    if (self.eatKw("order")) {
        try self.expectKw("by");
        spec.order = try parseOrderKeys(self);
    }
    if (self.isKw("rows") or self.isKw("range") or self.isKw("groups")) spec.frame = try self.parseFrame();
    _ = try self.expect(.rparen);
    return spec;
}

/// The keys of an `ORDER BY` whose two words are behind.
pub fn parseOrderKeys(self: *Parser) Error![]const OrderExpr {
    var keys = std.array_list.Managed(OrderExpr).init(self.arena);
    while (true) {
        const e = try self.parseExpr();
        var desc = false;
        if (self.eatKw("desc")) desc = true else _ = self.eatKw("asc");
        try keys.append(.{ .e = e, .desc = desc, .nulls_first = try self.parseNullsFirst(desc) });
        if (!self.eat(.comma)) break;
    }
    return keys.toOwnedSlice();
}

/// The one argument a packing aggregate folds: `args`, then its sort keys, packed
/// (`exec/agg_args.zig`). `percentile_*(p) WITHIN GROUP (ORDER BY x)` folds `x`, `p`
/// riding along.
pub fn packAggArgs(self: *Parser, f: aggregates.AggFunc, name: []const u8, args: []const *ast.Expr, order: []const OrderExpr, pos: Pos) Error![]*ast.Expr {
    const percentile = f == .percentile_cont or f == .percentile_disc;
    if (percentile) return percentileArg(self, name, args, order, pos);
    const want: usize = switch (f) {
        .string_agg, .arg_max, .arg_min => 2,
        else => 1,
    };
    if (args.len != want) return self.fail(pos, "`{s}` takes {d} argument{s}, not {d}", .{ name, want, if (want == 1) "" else "s", args.len });
    if (percentile and order.len != 1) return self.fail(pos, "`{s}(fraction)` needs WITHIN GROUP (ORDER BY one expression)", .{name});
    if (!percentile and order.len > 0 and (f == .arg_max or f == .arg_min)) return self.fail(pos, "`{s}` orders by its second argument, and takes no ORDER BY", .{name});
    const leading: usize = if (percentile) 2 else args.len;
    const out = try self.arena.alloc(*ast.Expr, 1 + leading + order.len);
    var flags = try self.arena.alloc(u8, 1 + order.len);
    flags[0] = '0' + @as(u8, @intCast(leading));
    for (order, flags[1..]) |k, *fl| fl.* = 'a' + @as(u8, @intFromBool(k.desc)) + 2 * @as(u8, @intFromBool(k.nulls_first));
    out[0] = try self.mk(.{ .str_lit = flags });
    if (percentile) {
        out[1] = order[0].e;
        out[2] = @constCast(args[0]);
    } else for (args, out[1 .. 1 + leading]) |a, *o| {
        o.* = @constCast(a);
    }
    for (order, out[1 + leading ..]) |k, *o| o.* = k.e;
    const one = try self.arena.alloc(*ast.Expr, 1);
    one[0] = try self.mk(.{ .call = .{ .name = aggregates.packed_fn, .args = out } });
    return one;
}

/// `percentile_*(p) WITHIN GROUP (ORDER BY x)`'s one argument,
/// `__percentile(x, p, desc)`: the values are `x`'s, and `p`, a constant, is read by
/// the aggregate once rather than carried by every row.
fn percentileArg(self: *Parser, name: []const u8, args: []const *ast.Expr, order: []const OrderExpr, pos: Pos) Error![]*ast.Expr {
    if (args.len != 1) return self.fail(pos, "`{s}` takes 1 argument, not {d}", .{ name, args.len });
    if (order.len != 1) return self.fail(pos, "`{s}(fraction)` needs WITHIN GROUP (ORDER BY one expression)", .{name});
    const p: f64 = switch (args[0].*) {
        .int_lit => |x| @floatFromInt(x),
        .float_lit => |x| x,
        .dec_lit => |d| @as(f64, @floatFromInt(d.unscaled)) / std.math.pow(f64, 10, @floatFromInt(d.scale)),
        else => return self.fail(pos, "`{s}`'s fraction is a constant between 0 and 1, e.g. `{s}(0.9)`", .{ name, name }),
    };
    if (!(p >= 0 and p <= 1)) return self.fail(pos, "`{s}`'s fraction is a constant between 0 and 1, not {d}", .{ name, p });
    const call = try self.arena.dupe(*ast.Expr, &.{ order[0].e, try self.mk(.{ .float_lit = p }), try self.mk(.{ .bool_lit = order[0].desc }) });
    const one = try self.arena.alloc(*ast.Expr, 1);
    one[0] = try self.mk(.{ .call = .{ .name = aggregates.percentile_fn, .args = call } });
    return one;
}

fn boundWord(b: ast.FrameBound) []const u8 {
    return switch (b) {
        .unbounded_preceding => "UNBOUNDED PRECEDING",
        .preceding => "PRECEDING",
        .current_row => "CURRENT ROW",
        .following => "FOLLOWING",
        .unbounded_following => "UNBOUNDED FOLLOWING",
    };
}

fn offsetNum(o: ast.FrameOffset) f64 {
    return std.fmt.parseFloat(f64, o.text) catch 0;
}

pub fn parseFrame(self: *Parser) Error!ast.WinFrame {
    const fpos = self.curPos();
    if (self.isKw("groups")) return self.fail(fpos, "GROUPS frames are not supported — use ROWS or RANGE", .{});
    const unit: ast.FrameUnit = if (self.eatKw("rows")) .rows else blk: {
        try self.expectKw("range");
        break :blk .range;
    };
    var start: ast.FrameBound = undefined;
    var end: ast.FrameBound = .current_row;
    if (self.eatKw("between")) {
        start = try self.parseBound();
        try self.expectKw("and");
        end = try self.parseBound();
    } else {
        start = try self.parseBound();
    }
    var exclude: ast.FrameExclude = .none;
    if (self.eatKw("exclude")) {
        if (self.eatKw("current")) {
            try self.expectKw("row");
            exclude = .current_row;
        } else if (self.eatKw("group")) {
            exclude = .group;
        } else if (self.eatKw("ties")) {
            exclude = .ties;
        } else if (self.eatKw("no")) {
            try self.expectKw("others");
        } else return self.fail(self.curPos(), "EXCLUDE takes CURRENT ROW, GROUP, TIES or NO OTHERS", .{});
    }
    if (start == .unbounded_following) return self.fail(fpos, "a frame cannot start at UNBOUNDED FOLLOWING", .{});
    if (end == .unbounded_preceding) return self.fail(fpos, "a frame cannot end at UNBOUNDED PRECEDING", .{});
    if (start.rank() > end.rank())
        return self.fail(fpos, "this frame starts after it ends — {s} comes after {s}", .{ boundWord(start), boundWord(end) });
    if (start.rank() == end.rank() and start.hasOffset()) {
        const a = switch (start) {
            .preceding, .following => |o| o,
            else => unreachable,
        };
        const b = switch (end) {
            .preceding, .following => |o| o,
            else => unreachable,
        };
        if (a.unit == b.unit) {
            const later = if (start == .preceding) offsetNum(a) < offsetNum(b) else offsetNum(a) > offsetNum(b);
            if (later) return self.fail(fpos, "this frame starts after it ends — {s} {s} comes after {s} {s}", .{ a.text, boundWord(start), b.text, boundWord(end) });
        }
    }
    if (unit == .rows) for ([_]ast.FrameBound{ start, end }) |b| switch (b) {
        .preceding, .following => |o| if (o.unit != null or std.mem.indexOfAny(u8, o.text, ".eE") != null)
            return self.fail(fpos, "a ROWS offset is a whole number of rows", .{}),
        else => {},
    };
    return .{ .unit = unit, .start = start, .end = end, .exclude = exclude };
}

/// A frame's INTERVAL unit: a fixed-length `civil.Part`, singular or plural.
fn intervalUnit(word: []const u8) ?ast.IntervalUnit {
    return switch (civil.Part.parse(word) orelse return null) {
        .day => .day,
        .hour => .hour,
        .minute => .minute,
        .second => .second,
        .year, .month, .week => null,
    };
}

fn validNumber(text: []const u8) bool {
    const v = std.fmt.parseFloat(f64, text) catch return false;
    return v >= 0 and std.math.isFinite(v) and text.len > 0 and text[0] != '-' and text[0] != '+';
}

pub fn parseBound(self: *Parser) Error!ast.FrameBound {
    const bpos = self.curPos();
    if (self.eatKw("unbounded")) {
        if (self.eatKw("preceding")) return .unbounded_preceding;
        if (self.eatKw("following")) return .unbounded_following;
        return self.fail(self.curPos(), "expected PRECEDING or FOLLOWING after UNBOUNDED", .{});
    }
    if (self.eatKw("current")) {
        try self.expectKw("row");
        return .current_row;
    }
    var off: ast.FrameOffset = undefined;
    if (self.isKw("interval")) {
        _ = self.advance();
        const s = std.mem.trim(u8, (try self.expect(.string)).text, " ");
        const sp = std.mem.indexOfScalar(u8, s, ' ');
        const word = if (sp) |k| std.mem.trim(u8, s[k + 1 ..], " ") else try self.expectIdent();
        off = .{ .text = if (sp) |k| s[0..k] else s, .unit = intervalUnit(word) orelse
            return self.fail(bpos, "unknown INTERVAL unit `{s}` in a frame — DAY, HOUR, MINUTE or SECOND", .{word}) };
        if (!validNumber(off.text)) return self.fail(bpos, "a frame's INTERVAL must be a non-negative number, not `{s}`", .{off.text});
    } else if (self.at(.int) or self.at(.float)) {
        off = .{ .text = self.advance().text };
        if (!validNumber(off.text)) return self.fail(bpos, "bad frame offset `{s}`", .{off.text});
    } else if (self.at(.minus)) {
        return self.fail(bpos, "a frame offset must not be negative", .{});
    } else {
        return self.fail(bpos, "expected a frame bound — UNBOUNDED PRECEDING, <n> PRECEDING, CURRENT ROW, <n> FOLLOWING or UNBOUNDED FOLLOWING", .{});
    }
    if (self.eatKw("preceding")) return .{ .preceding = off };
    if (self.eatKw("following")) return .{ .following = off };
    return self.fail(self.curPos(), "expected PRECEDING or FOLLOWING after the frame offset `{s}`, found `{s}` — an offset is plain digits, without an exponent", .{ off.text, self.toks[self.i].text });
}

/// `WINDOW w AS (...)[, ...]` after HAVING.
pub fn parseWindowClause(self: *Parser, named: *std.array_list.Managed(NamedWindow)) Error!void {
    while (true) {
        const pos = self.curPos();
        const name = try self.expectIdent();
        for (named.items) |nw| if (std.ascii.eqlIgnoreCase(nw.name, name))
            return self.fail(pos, "window `{s}` is defined twice", .{name});
        try self.expectKw("as");
        _ = try self.expect(.lparen);
        try named.append(.{ .name = name, .spec = try self.parseSpecBody(pos) });
        if (!self.eat(.comma)) break;
    }
}

/// `spec` with the named window it builds on merged in, as SQL copies one: `OVER w`
/// takes it whole; `OVER (w ...)` may add an ORDER BY it lacks and a frame, never a
/// PARTITION BY, and never extends a window that has a frame.
pub fn resolveSpec(self: *Parser, spec: Spec, named: []const NamedWindow, depth: usize) Error!Spec {
    const b = spec.base orelse return spec;
    if (depth > 16) return self.fail(spec.pos, "named windows refer to each other more than 16 deep", .{});
    const nw = for (named) |n| {
        if (std.ascii.eqlIgnoreCase(n.name, b)) break n;
    } else return self.fail(spec.pos, "unknown window `{s}` — define it after HAVING: WINDOW {s} AS (...)", .{ b, b });
    const base = try self.resolveSpec(nw.spec, named, depth + 1);
    if (spec.bare) return .{ .partition = base.partition, .order = base.order, .frame = base.frame, .pos = spec.pos };
    if (spec.partition.len > 0) return self.fail(spec.pos, "OVER ({s} ...) cannot add a PARTITION BY to the window it names", .{b});
    if (spec.order.len > 0 and base.order.len > 0) return self.fail(spec.pos, "OVER ({s} ...) cannot replace the ORDER BY of the window it names", .{b});
    if (base.frame != null) return self.fail(spec.pos, "window `{s}` has a frame, so OVER ({s} ...) cannot extend it — write OVER {s}", .{ b, b, b });
    return .{ .partition = base.partition, .order = if (spec.order.len > 0) spec.order else base.order, .frame = spec.frame, .pos = spec.pos };
}

/// What each function asks of its window: ranking and offsets an ORDER BY to number
/// by and no frame, a RANGE offset exactly one ORDER BY key.
pub fn checkCall(self: *Parser, call: WinCall, spec: Spec) Error!void {
    const ordered = call.func == .win and switch (call.func.win) {
        .first_value, .last_value, .nth_value => false,
        else => true,
    };
    if (ordered and spec.order.len == 0)
        return self.fail(call.pos, "a window function needs ORDER BY inside OVER (...) to number by", .{});
    const f = spec.frame orelse return;
    if (ordered)
        return self.fail(spec.pos, "a frame applies to an aggregate, FIRST_VALUE, LAST_VALUE or NTH_VALUE over a window; `{s}` does not take one", .{call.name});
    if (f.unit == .range and f.hasOffset() and spec.order.len != 1)
        return self.fail(spec.pos, "RANGE with an offset needs exactly one ORDER BY key inside OVER (...), a number, date or timestamp", .{});
}

/// Over a GROUP BY a window reads the aggregate's output: each column `e` names
/// must be a grouping key, an aggregate already lifted, or another window's. A
/// column of a table this query lacks is left to `settleQuals`, as it belongs to
/// the query around; a correlated subquery's value is refused as such.
pub fn groupedOnly(self: *Parser, e: *ast.Expr, group: []const ast.QualName, aggs: []const ast.AggItem, calls: []const WinCall, pos: Pos) Error!void {
    const Ctx = struct { p: *Parser, group: []const ast.QualName, aggs: []const ast.AggItem, calls: []const WinCall, bad: *?ast.QualName };
    const S = struct {
        fn recur(cx: Ctx, node: *const ast.Expr) Error!*ast.Expr {
            if (node.* == .field) {
                const q = node.field;
                if (q.dollar) return @constCast(node);
                const n = q.last();
                for (cx.group) |k| if (std.mem.eql(u8, k.last(), n)) return @constCast(node);
                for (cx.aggs) |a| if (std.mem.eql(u8, a.name, n)) return @constCast(node);
                for (cx.calls) |c| if (std.mem.eql(u8, c.hidden, n)) return @constCast(node);
                if (q.parts.len > 1) if (cx.p.key_aliases) |al| if (!al.knows(q.parts[0])) return @constCast(node);
                if (cx.bad.* == null) cx.bad.* = q;
                return @constCast(node);
            }
            return ast.rebuildExpr(cx.p.arena, node, cx, recur);
        }
    };
    var bad: ?ast.QualName = null;
    _ = try S.recur(.{ .p = self, .group = group, .aggs = aggs, .calls = calls, .bad = &bad }, e);
    if (bad) |q| if (std.mem.startsWith(u8, q.last(), "__sq"))
        return self.fail(pos, "a correlated subquery in the SELECT list of a grouped query is not supported outside an aggregate — it is evaluated per input row; wrap it in an aggregate, or group in a derived table and correlate the query around it", .{});
    if (bad) |q| {
        if (try unknownCall(self, e)) |c| return self.fail(if (c.span) |sp| sp.start else pos, "unknown function `{s}`: no builtin, aggregate or function of this script has that name", .{c.name});
        return self.fail(pos, "`{s}` is neither an aggregate nor a grouping key — wrap it in an aggregate, or name it in GROUP BY", .{try self.spelled(q)});
    }
}

/// The first call in `e` to a name nothing defines: no scalar builtin (asked only
/// when the caller handed the parser `is_builtin`), aggregate, statistic, or
/// function this script or its includes declare. A misspelled aggregate is then
/// named for itself rather than for the column it reads.
fn unknownCall(self: *Parser, e: *ast.Expr) Error!?ast.Expr.Call {
    const is_builtin = self.is_builtin orelse return null;
    const Ctx = struct { p: *Parser, is_builtin: *const fn ([]const u8) bool, found: *?ast.Expr.Call };
    const S = struct {
        fn recur(cx: Ctx, node: *const ast.Expr) Error!*ast.Expr {
            if (cx.found.* == null and node.* == .call and !known(cx, node.call.name)) cx.found.* = node.call;
            return ast.rebuildExpr(cx.p.arena, node, cx, recur);
        }
        fn known(cx: Ctx, name: []const u8) bool {
            if (cx.is_builtin(name) or aggregates.lookup(name) != null or stats.isStat(name)) return true;
            for (cx.p.known_names) |k| if (std.ascii.eqlIgnoreCase(k, name)) return true;
            if (!std.mem.eql(u8, scope.shown(name), name)) return true;
            for (cx.p.scopes) |sc| for (sc.own) |n| if (n.kind == .func and std.ascii.eqlIgnoreCase(n.internal, name)) return true;
            const toks = cx.p.toks;
            for (toks, 0..) |t, i| {
                if (t.tag == .ident and std.ascii.eqlIgnoreCase(t.text, "function") and i + 1 < toks.len and std.ascii.eqlIgnoreCase(toks[i + 1].text, name)) return true;
            }
            return false;
        }
    };
    var found: ?ast.Expr.Call = null;
    _ = try S.recur(.{ .p = self, .is_builtin = is_builtin, .found = &found }, e);
    return found;
}

/// `e` with each part that a computed grouping key spells (through the SELECT
/// list's aliases: `upper(g)` grouped as `G2`, or the hidden name of a key the list
/// leaves out) read from that key's column, the only form of it left past the
/// aggregate, and with each alias of an item that only shows a key read as that key.
pub fn groupKeyRefs(self: *Parser, e: *ast.Expr, group: []const ast.QualName, map: []const Parser.ExprAlias) Error!*ast.Expr {
    const Ctx = struct { p: *Parser, group: []const ast.QualName, map: []const Parser.ExprAlias };
    const S = struct {
        fn recur(cx: Ctx, node: *const ast.Expr) Error!*ast.Expr {
            switch (node.*) {
                .field => |q| if (q.parts.len == 1) return if (Parser.keyShownAs(cx.map, cx.group, q)) |k| cx.p.mk(.{ .field = k }) else @constCast(node),
                .null_lit, .bool_lit, .int_lit, .float_lit, .dec_lit, .str_lit, .lambda_var => return @constCast(node),
                .call => |c| if (aggregates.lookup(c.name) != null) return @constCast(node),
                else => {},
            }
            var buf = std.array_list.Managed(u8).init(cx.p.arena);
            try cx.p.exprKey(node, &buf);
            var aliased = false;
            for (cx.map) |m| if (std.mem.eql(u8, m.synth, buf.items)) {
                aliased = true;
                if (key(cx.group, m.out)) |k| return cx.p.mk(.{ .field = k });
            };
            for (cx.p.hidden_keys.items) |hk| if (std.mem.eql(u8, hk[0], buf.items)) {
                if (key(cx.group, hk[1])) |k| return cx.p.mk(.{ .field = k });
            };
            if (!aliased) if (key(cx.group, buf.items)) |k| return cx.p.mk(.{ .field = k });
            return ast.rebuildExpr(cx.p.arena, node, cx, recur);
        }

        fn key(group_: []const ast.QualName, name: []const u8) ?ast.QualName {
            for (group_) |k| if (k.parts.len == 1 and std.mem.eql(u8, k.parts[0], name)) return k;
            return null;
        }
    };
    return S.recur(.{ .p = self, .group = group, .map = map }, e);
}

/// `e`, an expression over the groups, as they have it: its keys by their names there
/// (`groupKeyRefs`), its columns without the FROM table's alias. One written with its
/// table is refused unless it is a key: past the grouping its bare name may be an
/// aggregate's (`SELECT SUM(v) AS v, t.v + 1 ...`), which is another value.
pub fn groupedRefs(self: *Parser, e: *ast.Expr, group: []const ast.QualName, map: []const Parser.ExprAlias, aliases: *const AliasSet, pos: Pos) Error!*ast.Expr {
    const keyed = if (group.len == 0) e else try self.groupKeyRefs(e, group, map);
    const Cx = struct {
        aliases: *const AliasSet,
        own: *std.array_list.Managed(*const ast.Expr),
        full: *bool,

        fn note(cx: @This(), n: *const ast.Expr) ?bool {
            if (n.* == .call and aggregates.lookup(n.call.name) != null) return false;
            if (n.* == .field and !n.field.dollar and n.field.parts.len == 2 and cx.aliases.knows(n.field.parts[0]))
                cx.own.append(n) catch {
                    cx.full.* = true;
                };
            return null;
        }
    };
    var own = std.array_list.Managed(*const ast.Expr).init(self.arena);
    var full = false;
    _ = ast.anyExpr(keyed, Cx{ .aliases = aliases, .own = &own, .full = &full }, Cx.note);
    if (full) return error.OutOfMemory;
    for (own.items) |n| try self.groupedOnly(try self.stripExpr(@constCast(n), aliases), group, &.{}, &.{}, pos);
    return self.stripExpr(keyed, aliases);
}

/// Whether `e` reads the column `name`.
pub fn refsName(e: *const ast.Expr, name: []const u8) bool {
    const S = struct {
        fn hit(n: []const u8, at: *const ast.Expr) ?bool {
            if (at.* != .field) return null;
            const q = at.field;
            return !q.dollar and q.parts.len == 1 and std.mem.eql(u8, q.parts[0], n);
        }
    };
    return ast.anyExpr(e, name, S.hit);
}

/// Whether `e` reads any call's hidden column.
pub fn refsWindow(e: *const ast.Expr, calls: []const WinCall) bool {
    for (calls) |c| if (refsName(e, c.hidden)) return true;
    return false;
}

/// Whether functions over a window without ORDER BY read the rows' input order: a
/// value function, or a ROWS frame narrower than the partition.
fn inputOrdered(funcs: []const ast.WindowFunc) bool {
    for (funcs) |f| {
        if (f.func == .win) return true;
        const fr = f.frame orelse continue;
        if (fr.unit == .rows and !(fr.start == .unbounded_preceding and fr.end == .unbounded_following)) return true;
    }
    return false;
}

pub const Lower = struct {
    p: *Parser,
    calls: []WinCall,
    pre: std.array_list.Managed(ast.SelectItem),
    hidden: std.array_list.Managed([]const u8),
    carries: std.array_list.Managed(ast.QualName),
    seen: std.array_list.Managed([2][]const u8),
    /// The SELECT list's items computed beside the windows' inputs, windows left out.
    items: []const ast.SelectItem = &.{},
    /// Columns a window, or an expression around one, names with the FROM table
    /// (`t.x`), which are the input's whatever an item is called.
    own: []const []const u8 = &.{},

    pub fn init(p: *Parser, calls: []WinCall) Lower {
        return .{
            .p = p,
            .calls = calls,
            .pre = std.array_list.Managed(ast.SelectItem).init(p.arena),
            .hidden = std.array_list.Managed([]const u8).init(p.arena),
            .carries = std.array_list.Managed(ast.QualName).init(p.arena),
            .seen = std.array_list.Managed([2][]const u8).init(p.arena),
        };
    }

    /// A bare column the windows pass through, kept as written so a name its join
    /// sides stamp (`stripQual`) is still judged for a clash past the windows.
    fn carry(self: *Lower, q: ast.QualName) Error!void {
        const name = q.parts[0];
        for (self.calls) |c| if (std.mem.eql(u8, c.hidden, name)) return;
        for (self.carries.items) |*c| if (std.mem.eql(u8, c.parts[0], name)) {
            if (c.sides.len == 0) c.* = q;
            return;
        };
        try self.carries.append(q);
    }

    /// Whether the input's column `name` comes to the windows as another item's: one
    /// aliased so that the SELECT list shows the input to have a `name` as well, by
    /// reading it, as GROUP BY judges an alias; a joined table's; or, as names are
    /// told apart by case, an item whose name differs from it only so. An alias no
    /// item proves an input column is what the window reads.
    fn shadowed(self: *const Lower, name: []const u8) bool {
        var alike = false;
        for (self.items) |it| switch (it) {
            .field => |q| if (std.mem.eql(u8, q.last(), name)) {
                return q.parts.len > 1 and ast.nameIn(self.own, name);
            } else if (std.ascii.eqlIgnoreCase(q.last(), name)) {
                alike = true;
            },
            .computed => |c| if (std.mem.eql(u8, c.name, name)) {
                if (c.expr.* == .field and refsName(c.expr, name)) return false;
                if (ast.nameIn(self.own, name)) return true;
                for (self.items) |o| switch (o) {
                    .field => |q| if (!q.dollar and q.parts.len == 1 and std.mem.eql(u8, q.parts[0], name)) return true,
                    .computed => |oc| if (refsName(oc.expr, name)) return true,
                    else => {},
                };
                return false;
            } else if (std.ascii.eqlIgnoreCase(c.name, name)) {
                alike = true;
            },
            else => {},
        };
        return alike;
    }

    /// The column a window reads for `e`: itself when a bare column no item shadows,
    /// else a hidden one computing it, shared by every equal expression.
    pub fn column(self: *Lower, e: *ast.Expr) Error!ast.QualName {
        if (e.* == .field and !e.field.dollar and e.field.parts.len == 1 and !self.shadowed(e.field.parts[0])) {
            try self.carry(e.field);
            return e.field;
        }
        var buf = std.array_list.Managed(u8).init(self.p.arena);
        try self.p.exprKey(e, &buf);
        const key = buf.items;
        for (self.seen.items) |s| if (std.mem.eql(u8, s[0], key)) return self.p.singleName(s[1]);
        const name = try self.p.freshName("__wa{d}");
        try self.pre.append(.{ .computed = .{ .name = name, .expr = e } });
        try self.hidden.append(name);
        try self.seen.append(.{ key, name });
        return self.p.singleName(name);
    }

    /// The expression a computed first ORDER BY key was written as, for messages.
    fn label(self: *const Lower, ord: []const ast.SortKey) ?[]const u8 {
        if (ord.len == 0) return null;
        for (self.seen.items) |s| if (std.mem.eql(u8, s[1], ord[0].field.last())) return s[0];
        return null;
    }

    /// `e`, an item evaluated after the windows, with each column it reads carried
    /// through them; a qualified one (`b.amt`), or one an item shadows, is computed
    /// into a hidden column.
    pub fn carryExpr(self: *Lower, e: *ast.Expr) Error!*ast.Expr {
        const S = struct {
            fn recur(l: *Lower, node: *const ast.Expr) Error!*ast.Expr {
                if (node.* == .field) {
                    if (node.field.dollar) return @constCast(node);
                    if (node.field.parts.len == 1 and !l.shadowed(node.field.parts[0])) {
                        try l.carry(node.field);
                        return @constCast(node);
                    }
                    return l.p.mk(.{ .field = try l.column(@constCast(node)) });
                }
                return ast.rebuildExpr(l.p.arena, node, l, recur);
            }
        };
        return S.recur(self, e);
    }

    /// The window stages, one per distinct PARTITION BY / ORDER BY, the calls'
    /// specs already resolved into `specs`.
    pub fn stages(self: *Lower, specs: []const Spec, pos: Pos) Error![]const ast.Stage {
        const Group = struct {
            key: []const u8,
            label: ?[]const u8,
            part: []const ast.QualName,
            ord: []const ast.SortKey,
            funcs: std.array_list.Managed(ast.WindowFunc),
        };
        var groups = std.array_list.Managed(Group).init(self.p.arena);
        for (self.calls, specs) |c, sp| {
            const part = try self.p.arena.alloc(ast.QualName, sp.partition.len);
            for (sp.partition, part) |e, *q| q.* = try self.column(e);
            const ord = try self.p.arena.alloc(ast.SortKey, sp.order.len);
            for (sp.order, ord) |o, *k| k.* = .{ .field = try self.column(o.e), .desc = o.desc, .nulls_first = o.nulls_first };
            var key = std.array_list.Managed(u8).init(self.p.arena);
            for (part) |q| {
                try key.appendSlice(q.last());
                try key.append(',');
            }
            try key.append('|');
            for (ord) |k| {
                try key.appendSlice(k.field.last());
                try key.appendSlice(if (k.desc) " desc" else "");
                try key.appendSlice(if (k.nulls_first) " nf," else ",");
            }
            const arg: ?ast.QualName = if (c.arg) |a| try self.column(a) else null;
            try self.hidden.append(c.hidden);
            const wf = ast.WindowFunc{
                .func = c.func,
                .out = c.hidden,
                .arg = arg,
                .offset = c.offset,
                .offset_expr = c.offset_expr,
                .default = c.default,
                .distinct = c.distinct,
                .ignore_nulls = c.ignore_nulls,
                .frame = sp.frame,
            };
            const g = for (groups.items) |*g| {
                if (std.mem.eql(u8, g.key, key.items)) break g;
            } else blk: {
                try groups.append(.{ .key = key.items, .label = self.label(ord), .part = part, .ord = ord, .funcs = std.array_list.Managed(ast.WindowFunc).init(self.p.arena) });
                break :blk &groups.items[groups.items.len - 1];
            };
            try g.funcs.append(wf);
        }
        var plan = std.array_list.Managed(Group).init(self.p.arena);
        for (groups.items) |g| if (g.ord.len == 0) try plan.append(g);
        for (groups.items) |g| if (g.ord.len > 0) try plan.append(g);
        var ordinal: ?ast.QualName = null;
        for (plan.items[@min(1, plan.items.len)..]) |*g| {
            if (g.ord.len > 0 or !inputOrdered(g.funcs.items)) continue;
            if (ordinal == null) {
                const name = try self.p.freshName("__w{d}");
                try self.hidden.append(name);
                ordinal = try self.p.singleName(name);
            }
            const ord = try self.p.arena.alloc(ast.SortKey, 1);
            ord[0] = .{ .field = ordinal.?, .desc = false, .nulls_first = false };
            g.ord = ord;
            for (g.funcs.items) |*f| {
                if (f.frame == null or f.frame.?.unit == .range) f.frame = .{ .unit = .rows, .start = .unbounded_preceding, .end = .unbounded_following };
            }
        }
        const lead: usize = if (ordinal != null) 1 else 0;
        const out = try self.p.arena.alloc(ast.Stage, lead + plan.items.len);
        if (ordinal) |q| {
            const f = try self.p.arena.alloc(ast.WindowFunc, 1);
            f[0] = .{ .func = .{ .win = .row_number }, .out = q.last() };
            out[0] = .{ .node = .{ .window = .{ .funcs = f } }, .pos = pos };
        }
        for (plan.items, out[lead..]) |*g, *st| st.* = .{
            .node = .{ .window = .{ .funcs = try g.funcs.toOwnedSlice(), .partition_by = g.part, .order_by = g.ord, .key_label = g.label } },
            .hints = &.{},
            .pos = pos,
        };
        return out;
    }
};

test "window: intervalUnit on civil.Part reads the same words as the table it replaced" {
    const old = struct {
        fn unit(word: []const u8) ?ast.IntervalUnit {
            const units = [_]struct { []const u8, ast.IntervalUnit }{
                .{ "day", .day },       .{ "days", .day },
                .{ "hour", .hour },     .{ "hours", .hour },
                .{ "minute", .minute }, .{ "minutes", .minute },
                .{ "second", .second }, .{ "seconds", .second },
            };
            for (units) |u| if (std.ascii.eqlIgnoreCase(u[0], word)) return u[1];
            return null;
        }
    };
    const corpus = [_][]const u8{
        "day",         "DAY",          "Days",  "dayss", "hour",    "HOURS", "minute",   "Minutes", "second", "SECONDS",
        "week",        "weeks",        "WEEK",  "month", "months",  "year",  "years",    "",        "s",      "d",
        "day ",        " day",         "secs",  "sec",   "min",     "hr",    "daysdays", "hourss",  "MiNuTe", "seconds_",
        "millisecond", "microseconds", "ÿday", "dAyS",  "x" ** 20,
    };
    for (corpus) |w| try std.testing.expectEqual(old.unit(w), intervalUnit(w));
}
