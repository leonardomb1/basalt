//! The schema each stage leaves: select lists, aggregates (and their result types),
//! windows, explodes and joins, with the errors a mistyped stage gets at check time.

const Diag = @import("../analyze.zig").Diag;
const dollarRefs = @import("../analyze.zig").dollarRefs;
const eval = @import("../../exec/eval.zig");
const Value = @import("../../exec/value.zig").Value;
const Error = @import("../analyze.zig").Error;
const ParamMap = std.StringHashMap(*const ast.Expr);
const aggregates = @import("../../lang/aggregates.zig");
const isVolatile = @import("../pushdown/fold.zig").isVolatile;
const ast = @import("../../lang/ast.zig");
const civil = @import("../../base/civil.zig");
const column = @import("../../exec/column.zig");
const decimal = @import("../../base/decimal.zig");
const exprType = @import("../analyze.zig").exprType;
const fail = @import("../analyze.zig").fail;
const failPos = @import("../analyze.zig").failPos;
const failAt = @import("../analyze.zig").failAt;
const lastPart = @import("../analyze.zig").lastPart;
const mk = @import("../analyze.zig").mk;
const op = @import("../../exec/op.zig");
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const substExpr = @import("../analyze.zig").substExpr;
const coerceLits = @import("../analyze.zig").coerceLits;
const exprText = @import("update.zig").exprText;
const types = @import("../../lang/types.zig");
const tfld = @import("testing_util.zig").tfld;

pub const Col = struct {
    name: []const u8,
    ty: types.Type,
    source: union(enum) { passthrough: usize, expr: *const ast.Expr },
    rel: []const u8 = "",
    base: []const u8 = "",
    clash: bool = false,
};

fn colNamed(cols: []const Col, name: []const u8) bool {
    for (cols) |c| if (std.mem.eql(u8, c.name, name)) return true;
    return false;
}

/// `want` unless an earlier column took it; then `joined`, the name the column has
/// in its input when a query can write it, suffixed `_r` (`_r2`, …) until free.
fn freeName(arena: std.mem.Allocator, cols: []const Col, want: []const u8, joined: []const u8) Error![]const u8 {
    if (!colNamed(cols, want)) return want;
    const from = if (std.mem.indexOfScalar(u8, joined, 0) != null) want else joined;
    var nm = from;
    var n: usize = 0;
    while (colNamed(cols, nm)) : (n += 1) {
        nm = if (n == 0)
            try msgfmt.allocPrint(arena, "{s}_r", .{from})
        else
            try msgfmt.allocPrint(arena, "{s}_r{d}", .{ from, n + 1 });
    }
    return nm;
}

/// `b.x` is called `x` in the output, as in SQL, unless `a.x` is already there
/// (`freeName`); so is each column of `b.*`.
pub fn selectCols(arena: std.mem.Allocator, in: types.Schema, items: []const ast.SelectItem, params: *const ParamMap, diag: *Diag) Error![]Col {
    var cols = std.array_list.Managed(Col).init(arena);
    for (items) |item| switch (item) {
        .star => for (in.fields, 0..) |f, idx| try cols.append(.{ .name = f.name, .ty = f.ty, .source = .{ .passthrough = idx }, .rel = f.rel, .base = f.base, .clash = f.clash }),
        .star_except => |names| for (in.fields, 0..) |f, idx| {
            if (ast.nameIn(names, f.name)) continue;
            try cols.append(.{ .name = f.name, .ty = f.ty, .source = .{ .passthrough = idx }, .rel = f.rel, .base = f.base, .clash = f.clash });
        },
        .star_rename => |renames| {
            for (renames) |r| if (in.indexOf(r.from) == null) {
                if (std.mem.startsWith(u8, r.to, "__uk"))
                    return fail(diag, "USING column `{s}` is not a column of the joined side", .{r.from});
                if (std.mem.startsWith(u8, r.to, "__ul"))
                    return fail(diag, "USING column `{s}` is not a column of the left side", .{r.from});
                return fail(diag, "unknown rename field `{s}`", .{r.from});
            };
            for (in.fields, 0..) |f, idx| {
                const nm = renameTo(renames, f.name) orelse f.name;
                for (in.fields[0..idx]) |g|
                    if (std.mem.eql(u8, nm, renameTo(renames, g.name) orelse g.name) and !std.mem.eql(u8, f.name, g.name))
                        return fail(diag, "`* rename` produces duplicate column `{s}`", .{nm});
                const rel = for (renames) |r| {
                    if (r.rel.len > 0 and std.mem.eql(u8, r.from, f.name)) break r.rel;
                } else null;
                try cols.append(.{ .name = nm, .ty = f.ty, .source = .{ .passthrough = idx }, .rel = rel orelse f.rel, .base = if (rel != null) nm else f.base, .clash = f.clash and nm.ptr == f.name.ptr });
            }
        },
        .star_replace => |rs| {
            for (rs) |r| if (in.indexOf(r.to) == null)
                return fail(diag, "`* REPLACE` names `{s}`, which is not among the columns of its `*`", .{r.to});
            for (in.fields, 0..) |f, idx| {
                if (renameTo(rs, f.name) != null) continue;
                const from = if (renameFrom(rs, f.name)) |h| in.indexOf(h) orelse return fail(diag, "`* REPLACE` lost the value of `{s}`", .{f.name}) else idx;
                try cols.append(.{ .name = f.name, .ty = in.fields[from].ty, .source = .{ .passthrough = from }, .rel = f.rel, .base = f.base, .clash = f.clash });
            }
        },
        .star_of => |so| for (in.fields, 0..) |f, idx| {
            const head = so.rel.len == 0;
            const base = if (f.base.len > 0 and !head) f.base else f.name;
            if (so.rel.len > 0) {
                if (!std.mem.eql(u8, f.rel, so.rel)) continue;
            } else if (ast.nameIn(so.rights, f.rel)) continue;
            if ((so.only.len > 0 and !ast.nameIn(so.only, base)) or ast.nameIn(so.less, base)) continue;
            if (renameTo(so.copies, f.name)) |key| {
                try cols.append(.{ .name = try freeName(arena, cols.items, key, key), .ty = f.ty, .source = .{ .passthrough = idx }, .rel = f.rel, .base = f.base, .clash = so.marks and !std.mem.eql(u8, key, base) });
                continue;
            }
            if (ast.nameIn(so.drop, f.name)) continue;
            const nm = try freeName(arena, cols.items, base, f.name);
            const own = so.as.len > 0;
            try cols.append(.{ .name = nm, .ty = f.ty, .source = .{ .passthrough = idx }, .rel = if (own) so.as else f.rel, .base = if (own) f.name else f.base, .clash = so.marks and ((head and !own and f.clash) or !std.mem.eql(u8, nm, base)) });
        },
        .field => |q| {
            try single(in, q, diag);
            const idx = in.resolve(q.parts) orelse {
                if (std.mem.eql(u8, lastPart(q), "*")) {
                    try structStar(arena, in, q, &cols, diag);
                    continue;
                }
                if (eval.structPath(in, q)) |_| {
                    const e = try mk(arena, .{ .field = q });
                    try cols.append(.{ .name = try freeName(arena, cols.items, lastPart(q), lastPart(q)), .ty = try exprType(arena, in, e, diag), .source = .{ .expr = e } });
                    continue;
                }
                if (q.parts.len > 1) _ = try exprType(arena, in, try mk(arena, .{ .field = q }), diag);
                if (q.parts.len > 1) return failAt(diag, q.span, "unknown column `{s}`", .{try std.mem.join(arena, ".", q.parts)});
                return failAt(diag, q.span, "unknown field `{s}`", .{lastPart(q)});
            };
            const nm = try freeName(arena, cols.items, lastPart(q), in.fields[idx].name);
            try cols.append(.{ .name = nm, .ty = in.fields[idx].ty, .source = .{ .passthrough = idx }, .rel = in.fields[idx].rel, .base = in.fields[idx].base });
        },
        .computed => |c| {
            const e = try substExpr(arena, c.expr, params);
            const ty = try exprType(arena, in, e, diag);
            try cols.append(.{ .name = c.name, .ty = ty, .source = .{ .expr = try coerceLits(arena, in, e) } });
        },
    };
    return cols.toOwnedSlice();
}

/// `s.*`: the fields of struct column `s` (or of a struct path to one) as columns
/// of their own, each named for its field.
fn structStar(arena: std.mem.Allocator, in: types.Schema, q: ast.QualName, cols: *std.array_list.Managed(Col), diag: *Diag) Error!void {
    const base = ast.QualName{ .parts = q.parts[0 .. q.parts.len - 1], .span = q.span };
    const t = try exprType(arena, in, try mk(arena, .{ .field = base }), diag);
    if (t.kind != .@"struct") return failAt(diag, q.span, "unknown alias `{s}` in `{s}.*`: no table of this FROM is named so, and `{s}` is {s}, not a struct", .{ base.parts[0], base.parts[0], base.parts[0], try t.name(arena) });
    for (t.fields orelse &.{}) |f| {
        const e = try mk(arena, .{ .field = .{ .parts = try std.mem.concat(arena, []const u8, &.{ base.parts, &.{f.name} }), .span = q.span } });
        try cols.append(.{ .name = try freeName(arena, cols.items, f.name, f.name), .ty = try exprType(arena, in, e, diag), .source = .{ .expr = e } });
    }
}

/// Refuses an unqualified name two columns of `in` share, as SQL does: a derived
/// table, CTE or file may repeat a name, but a reference to it is ambiguous.
pub fn single(in: types.Schema, q: ast.QualName, diag: *Diag) Error!void {
    if (q.parts.len == 1 and (in.ambiguous(q.parts[0]) or in.clashes(q.parts[0], q.sides)))
        return failAt(diag, q.span, "column reference `{s}` is ambiguous", .{q.parts[0]});
}

pub fn schemaOfCols(arena: std.mem.Allocator, cols: []const Col) Error!types.Schema {
    const fields = try arena.alloc(types.Schema.Field, cols.len);
    for (cols, fields) |c, *f| f.* = .{ .name = c.name, .ty = c.ty, .rel = c.rel, .base = c.base, .clash = c.clash };
    return .{ .fields = fields };
}

/// `e` with each condition of its ANDs that no type is known of cast to the booleans a
/// filter reads each of them as, as its NULLs may be held as text.
fn asBools(arena: std.mem.Allocator, in: types.Schema, e: *const ast.Expr, diag: *Diag) Error!*const ast.Expr {
    var parts = std.array_list.Managed(*const ast.Expr).init(arena);
    try ast.splitAnd(*const ast.Expr, e, &parts);
    var any = false;
    for (parts.items) |*p| if (p.*.* != .null_lit and (try exprType(arena, in, p.*, diag)).unknown) {
        p.* = try mk(arena, .{ .cast = .{ .e = @constCast(p.*), .ty = types.Type.init(.bool) } });
        any = true;
    };
    if (!any) return e;
    var out = parts.items[0];
    for (parts.items[1..]) |p| out = try mk(arena, .{ .binary = .{ .op = .@"and", .l = @constCast(out), .r = @constCast(p) } });
    return out;
}

/// `pred0` as a filter over `in` evaluates it.
pub fn checkFilter(arena: std.mem.Allocator, in: types.Schema, pred0: *const ast.Expr, params: *const ParamMap, diag: *Diag) Error!*const ast.Expr {
    const pred = try substExpr(arena, pred0, params);
    const t = try exprType(arena, in, pred, diag);
    if (!(t.kind == .bool or t.unknown)) return fail(diag, "filter predicate must be bool", .{});
    return asBools(arena, in, try coerceLits(arena, in, pred), diag);
}

pub fn fieldIndices(arena: std.mem.Allocator, in: types.Schema, names: []const ast.QualName, diag: *Diag) Error![]usize {
    const idxs = try arena.alloc(usize, names.len);
    for (names) |q| try single(in, q, diag);
    for (names, 0..) |q, i| idxs[i] = in.resolve(q.parts) orelse {
        if (q.parts.len > 1) return failAt(diag, q.span, "unknown column `{s}.{s}`", .{ q.parts[q.parts.len - 2], lastPart(q) });
        return failAt(diag, q.span, "unknown field `{s}`", .{lastPart(q)});
    };
    return idxs;
}

pub const Agg = struct { func: ast.AggFunc, arg: ?*const ast.Expr, ty: types.Type, name: []const u8, distinct: bool = false, arg_ty: ?types.Type = null };

pub const AggregatePlan = struct { by: []usize, aggs: []Agg, schema: types.Schema };

pub fn aggregatePlan(arena: std.mem.Allocator, in: types.Schema, ag: ast.Aggregate, params: *const ParamMap, diag: *Diag) Error!AggregatePlan {
    var fields = std.array_list.Managed(types.Schema.Field).init(arena);
    const by = if (ag.by_rest) |rest| blk: {
        var kept = std.array_list.Managed(usize).init(arena);
        for (rest) |name| {
            const known = for (in.fields) |f| {
                if (std.ascii.eqlIgnoreCase(f.name, name)) break true;
            } else false;
            if (!known) return fail(diag, "PIVOT names `{s}`, which its input does not have", .{name});
        }
        for (in.fields, 0..) |f, idx| {
            const dropped = for (rest) |name| {
                if (std.ascii.eqlIgnoreCase(f.name, name)) break true;
            } else false;
            if (dropped) continue;
            try kept.append(idx);
            try fields.append(.{ .name = f.name, .ty = f.ty, .rel = f.rel, .base = f.base });
        }
        break :blk try kept.toOwnedSlice();
    } else blk: {
        const out = try arena.alloc(usize, ag.by.len);
        for (ag.by, 0..) |q, i| {
            try single(in, q, diag);
            const idx = in.resolve(q.parts) orelse return fail(diag, "unknown group field `{s}`", .{lastPart(q)});
            out[i] = idx;
            try fields.append(.{ .name = lastPart(q), .ty = in.fields[idx].ty, .rel = in.fields[idx].rel, .base = in.fields[idx].base });
        }
        break :blk out;
    };
    const aggs = try arena.alloc(Agg, ag.aggs.len);
    for (ag.aggs, 0..) |item, i| {
        const sub: ?*const ast.Expr = if (item.arg) |a| try substExpr(arena, a, params) else null;
        const ty = try aggResultType(arena, item.func, sub, in, diag);
        const arg_ty: ?types.Type = if (sub) |a| try exprType(arena, in, a, diag) else null;
        const arg: ?*const ast.Expr = if (sub) |a| try coerceLits(arena, in, a) else null;
        aggs[i] = .{ .func = item.func, .arg = arg, .ty = ty, .name = item.name, .distinct = item.distinct, .arg_ty = arg_ty };
        try fields.append(.{ .name = item.name, .ty = ty });
    }
    return .{ .by = by, .aggs = aggs, .schema = .{ .fields = try fields.toOwnedSlice() } };
}

/// Refuses `SUM('Kick-Off')`: single quotes make a string, which once summed to 0. A
/// decimal sum stays decimal; typed as int it once reported the unscaled integer.
/// A text sum is exact: DECIMAL(38, s) when the text's sampled numbers show `s`
/// decimal places (a sniffed CSV column's `scale`), else INT.
pub fn aggResultType(arena: std.mem.Allocator, func: ast.AggFunc, arg: ?*const ast.Expr, in: types.Schema, diag: *Diag) Error!types.Type {
    const sp = aggregates.spec(func);
    if (sp.arg == .star_or_any) return types.Type.init(.int);
    const a = aggregates.typedArg(arg orelse return fail(diag, "this aggregate requires an argument", .{}));
    if (sp.arg == .numeric and a.* == .str_lit)
        return fail(diag, "`{s}('{s}')` reads the text '{s}', not a column — a name with spaces or symbols takes double quotes: {s}(\"{s}\")", .{ sp.names[0], a.str_lit, a.str_lit, sp.names[0], a.str_lit });
    const at = try exprType(arena, in, a, diag);
    if (!sp.arg.accepts(at))
        return fail(diag, "`{s}` needs {s} argument, got {s}", .{ sp.names[0], sp.arg.word(), try at.name(arena) });
    return switch (sp.result) {
        .count => types.Type.init(.int),
        .sum => aggregates.sumType(at),
        .float => types.Type.init(.float).withNull(true),
        .same => at.withNull(true),
        .bool => types.Type.init(.bool).withNull(true),
        .int => types.Type.init(.int).withNull(true),
        .string => types.Type.init(.string).withNull(true),
        .list => blk: {
            const elem = try arena.create(types.Type);
            elem.* = at.withNull(true);
            break :blk types.Type{ .kind = .array, .nullable = true, .elem = elem };
        },
    };
}

/// Ranking, NTILE and the counts are a non-null int, PERCENT_RANK and CUME_DIST a
/// non-null float; LAG, LEAD, the value functions, MIN and MAX keep the column's type;
/// SUM is a float over floats, a DECIMAL(38) of the column's scale over decimals and an
/// INT otherwise, as the SUM aggregate is; any other aggregate is typed as under GROUP
/// BY. With an argument it is nullable (an empty frame, the first LAG).
pub fn windowFuncType(f: ast.WinFn, src: types.Type) types.Type {
    return switch (f) {
        .win => |k| switch (k) {
            .row_number, .rank, .dense_rank, .ntile => types.Type.init(.int),
            .percent_rank, .cume_dist => types.Type.init(.float),
            .lag, .lead, .first_value, .last_value, .nth_value => src.asNullable(),
        },
        .agg => |a| switch (aggregates.spec(a).result) {
            .count => types.Type.init(.int),
            .sum => aggregates.sumType(src),
            .float => types.Type.init(.float).asNullable(),
            .same => src.asNullable(),
            .bool => types.Type.init(.bool).asNullable(),
            .int => types.Type.init(.int).asNullable(),
            .list, .string => src.asNullable(),
        },
    };
}

pub const WindowPlan = struct {
    part: []usize,
    ord: []usize,
    funcs: []op.Window.Func,
    range: op.Window.RangeConv,
    schema: types.Schema,
};

/// A window stage as the operator runs it: key columns, each function with its
/// frame in the order key's units, and the schema it leaves (the input then one
/// column per function). LAG/LEAD defaults are left to the caller, which knows the
/// parameters.
pub fn windowPlan(arena: std.mem.Allocator, in: types.Schema, wd: ast.Window, diag: *Diag) Error!WindowPlan {
    const part = try fieldIndices(arena, in, wd.partition_by, diag);
    const oqs = try arena.alloc(ast.QualName, wd.order_by.len);
    for (wd.order_by, oqs) |sk, *q| q.* = sk.field;
    const ord = try fieldIndices(arena, in, oqs, diag);
    var conv: op.Window.RangeConv = .{};
    var key_kind: types.TypeKind = .int;
    for (wd.funcs) |f| if (f.frame) |fr| if (fr.unit == .range and fr.hasOffset()) {
        if (ord.len != 1) return fail(diag, "RANGE with an offset needs exactly one ORDER BY key inside OVER (...), a number, date or timestamp", .{});
        const kt = in.fields[ord[0]].ty;
        key_kind = kt.kind;
        conv = try rangeConv(arena, kt, try keyText(arena, wd.key_label orelse lastPart(oqs[0])), wd.funcs, diag);
        break;
    };
    const fields = try arena.alloc(types.Schema.Field, in.fields.len + wd.funcs.len);
    @memcpy(fields[0..in.fields.len], in.fields);
    const funcs = try arena.alloc(op.Window.Func, wd.funcs.len);
    for (wd.funcs, funcs, 0..) |f, *o, i| {
        var src = types.Type.init(.int);
        var arg: ?usize = null;
        if (f.arg) |q| {
            arg = (try fieldIndices(arena, in, &[_]ast.QualName{q}, diag))[0];
            src = in.fields[arg.?].ty;
        }
        if (f.func == .agg) {
            const sp = aggregates.spec(f.func.agg);
            if (sp.arg != .star_or_any and !sp.arg.accepts(src))
                return fail(diag, "`{s}` needs {s} argument, got {s}", .{ sp.names[0], sp.arg.word(), try src.name(arena) });
        }
        fields[in.fields.len + i] = .{ .name = f.out, .ty = windowFuncType(f.func, src) };
        o.* = .{
            .func = f.func,
            .arg = arg,
            .offset = f.offset,
            .distinct = f.distinct,
            .ignore_nulls = f.ignore_nulls,
            .frame = if (f.frame) |fr| try opFrame(fr, conv, key_kind) else .{},
        };
    }
    return .{ .part = part, .ord = ord, .funcs = funcs, .range = conv, .schema = .{ .fields = fields } };
}

/// A constant NTILE count, NTH_VALUE position or LAG/LEAD offset, folded from `e`
/// (its parameters already substituted) and checked as the literal would be.
pub fn windowOffset(arena: std.mem.Allocator, f: ast.WindowFunc, e: *const ast.Expr, diag: *Diag) Error!i64 {
    const lag = f.func == .win and (f.func.win == .lag or f.func.win == .lead);
    const v = eval.constEval(arena, e, &.{}, &.{}) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return fail(diag, "{s}: {s}", .{ f.func.name(), @import("../env.zig").errLabel(err) });
    };
    const n: ?i64 = if (v == .int) v.int else null;
    if (lag) {
        if (n == null or n.? < 0) return fail(diag, "LAG/LEAD offset must be a non-negative integer", .{});
    } else if (n == null or n.? < 1) {
        if (f.func.win == .ntile) return fail(diag, "NTILE takes a positive whole number of buckets", .{});
        return fail(diag, "NTH_VALUE's position must be a positive whole number", .{});
    }
    return n.?;
}

const us_per_day: i128 = civil.us_per_day;

fn unitMicros(u: ast.IntervalUnit) i128 {
    return switch (u) {
        inline else => |t| comptime @field(civil.Part, @tagName(t)).fixedMicros().?,
    };
}

/// Digits after the point in a frame offset's text, as its exact scale.
fn fracDigits(text: []const u8) u8 {
    if (std.mem.indexOfAny(u8, text, "eE") != null) return 6;
    const dot = std.mem.indexOfScalar(u8, text, '.') orelse return 0;
    return @intCast(@min(text.len - dot - 1, 18));
}

/// The largest RANGE offset kept: past any span of int, date or timestamp keys, yet any
/// key, a DECIMAL(38) one too, plus or minus it still fits an i128.
const off_max: i128 = 1 << 125;

/// Whether `text` is decimal digits with at most one point, `_` only between digits
/// before it, the form read exactly.
fn plainDecimal(text: []const u8) bool {
    var dots: usize = 0;
    var digits: usize = 0;
    for (text, 0..) |c, i| switch (c) {
        '0'...'9' => digits += 1,
        '.' => dots += 1,
        '_' => if (dots > 0 or i == 0 or i + 1 == text.len or !std.ascii.isDigit(text[i - 1]) or !std.ascii.isDigit(text[i + 1])) return false,
        else => return false,
    };
    return dots <= 1 and digits > 0;
}

/// `text` in any form the parser accepts (an exponent, hex, `_` separators) times
/// `mul`, rounded through f64, saturating at `off_max`.
fn roundedFloat(text: []const u8, mul: i128) i128 {
    const f = std.fmt.parseFloat(f64, text) catch return 0;
    const x = @round(f * @as(f64, @floatFromInt(mul)));
    if (!(@abs(x) < @as(f64, @floatFromInt(off_max)))) return off_max;
    return @intFromFloat(x);
}

/// `text` as an integer at `scale` decimal places, exactly when it is plain digits
/// and through f64 otherwise, saturating at `off_max`.
fn scaledText(text: []const u8, scale: u8) i128 {
    const p = decimal.pow10Checked(scale) orelse return off_max;
    if (!plainDecimal(text)) return roundedFloat(text, p);
    const dot = std.mem.indexOfScalar(u8, text, '.') orelse text.len;
    var v: i128 = if (dot == 0) 0 else std.fmt.parseInt(i128, text[0..dot], 10) catch return off_max;
    v = std.math.mul(i128, v, p) catch return off_max;
    if (dot < text.len) {
        const frac = text[dot + 1 ..];
        var place = p;
        for (frac) |c| {
            place = @divTrunc(place, 10);
            if (place == 0) break;
            v = std.math.add(i128, v, @as(i128, c - '0') * place) catch return off_max;
        }
    }
    return @min(v, off_max);
}

/// A non-negative offset of `unit_us` microseconds each, rounded to the microsecond:
/// exact for plain digits, through f64 for any other form, saturating at `off_max`.
fn scaledMicros(text: []const u8, unit_us: i128) i128 {
    if (!plainDecimal(text)) return roundedFloat(text, unit_us);
    const s = fracDigits(text);
    const p = decimal.pow10Checked(s) orelse return off_max;
    const m = std.math.mul(i128, scaledText(text, s), unit_us) catch return off_max;
    const r = std.math.add(i128, m, @divTrunc(p, 2)) catch return off_max;
    return @min(@divTrunc(r, p), off_max);
}

/// A window's ORDER BY key for a message: as written, or for one only the parser's
/// hidden name spells, what it is.
fn keyText(arena: std.mem.Allocator, key: []const u8) Error![]const u8 {
    if (std.mem.indexOf(u8, key, "__") != null) return "the ORDER BY expression";
    return msgfmt.allocPrint(arena, "`{s}`", .{key});
}

/// How a stage's single ORDER BY key reads as a number for its RANGE offsets: a
/// float as itself, an int at the scale its offsets need, a decimal at its own or
/// theirs, a date or timestamp in microseconds. A plain number over a date or
/// timestamp is days; a TIME takes only an INTERVAL.
fn rangeConv(arena: std.mem.Allocator, kt: types.Type, key: []const u8, funcs: []const ast.WindowFunc, diag: *Diag) Error!op.Window.RangeConv {
    var digits: u8 = 0;
    var interval = false;
    var plain = false;
    for (funcs) |f| if (f.frame) |fr| if (fr.unit == .range) for ([_]ast.FrameBound{ fr.start, fr.end }) |b| switch (b) {
        .preceding, .following => |o| {
            if (o.unit != null) interval = true else plain = true;
            digits = @max(digits, fracDigits(o.text));
        },
        else => {},
    };
    if (kt.unknown) return .{};
    switch (kt.kind) {
        .int, .float, .decimal => if (interval)
            return fail(diag, "an INTERVAL frame offset needs a date or timestamp ORDER BY key; {s} is {s}", .{ key, try kt.name(arena) }),
        .time => if (plain)
            return fail(diag, "a RANGE offset over the TIME key {s} is an INTERVAL, e.g. INTERVAL '5' MINUTE", .{key}),
        .date, .timestamp => {},
        else => return fail(diag, "RANGE with an offset needs a numeric, date or timestamp ORDER BY key; {s} is {s}", .{ key, try kt.name(arena) }),
    }
    return switch (kt.kind) {
        .float => .{ .float = true },
        .int => .{ .mul = decimal.pow10Checked(digits) orelse 1, .scale = digits },
        .decimal => .{ .scale = @max(kt.scale, digits) },
        .date => .{ .mul = us_per_day },
        else => .{},
    };
}

fn opOff(o: ast.FrameOffset, unit: ast.FrameUnit, conv: op.Window.RangeConv, key_kind: types.TypeKind) op.Window.Off {
    if (unit == .rows) return .{ .rows = std.fmt.parseInt(i64, o.text, 10) catch std.math.maxInt(i64) };
    if (conv.float) return .{ .float = std.fmt.parseFloat(f64, o.text) catch 0 };
    return switch (key_kind) {
        .date, .timestamp, .time => .{ .int = scaledMicros(o.text, if (o.unit) |u| unitMicros(u) else us_per_day) },
        else => .{ .int = scaledText(o.text, conv.scale) },
    };
}

fn opBound(b: ast.FrameBound, unit: ast.FrameUnit, conv: op.Window.RangeConv, key_kind: types.TypeKind) op.Window.Bound {
    return switch (b) {
        .unbounded_preceding => .unbounded_preceding,
        .preceding => |o| .{ .preceding = opOff(o, unit, conv, key_kind) },
        .current_row => .current_row,
        .following => |o| .{ .following = opOff(o, unit, conv, key_kind) },
        .unbounded_following => .unbounded_following,
    };
}

fn opFrame(fr: ast.WinFrame, conv: op.Window.RangeConv, key_kind: types.TypeKind) Error!op.Window.Frame {
    return .{ .range = fr.unit == .range, .start = opBound(fr.start, fr.unit, conv, key_kind), .end = opBound(fr.end, fr.unit, conv, key_kind), .exclude = fr.exclude };
}

/// A literal LAG/LEAD default must fit its column, as the run requires; one over
/// `$params` is left to the run, which knows their values.
fn checkLagDefault(arena: std.mem.Allocator, d: *const ast.Expr, q: ast.QualName, ty: types.Type, diag: *Diag) Error!void {
    if (try exprHasDollar(arena, d)) return;
    switch (try lagDefault(arena, d, q, ty)) {
        .problem => |why| return fail(diag, "{s}", .{why}),
        .value => {},
    }
}

pub const LagDefault = union(enum) { value: Value, problem: []const u8 };

/// A LAG/LEAD default, its params already literals, as a value of its column's type.
pub fn lagDefault(arena: std.mem.Allocator, d: *const ast.Expr, q: ast.QualName, ty: types.Type) Error!LagDefault {
    const v = eval.constEval(arena, d, &.{}, &.{}) catch |e| {
        if (e == error.OutOfMemory) return error.OutOfMemory;
        return .{ .problem = try msgfmt.allocPrint(arena, "LAG/LEAD default: {s}", .{@import("../env.zig").errLabel(e)}) };
    };
    if (v.isNull()) return .{ .value = .null };
    const typed = eval.castValueTyped(arena, v, ty.asNullable()) catch
        return .{ .problem = try msgfmt.allocPrint(arena, "LAG/LEAD default does not fit `{s}` ({s})", .{ q.last(), try ty.name(arena) }) };
    return .{ .value = typed };
}

fn exprHasDollar(arena: std.mem.Allocator, e: *const ast.Expr) Error!bool {
    return (try dollarRefs(arena, e)).len > 0;
}

/// `keep`: which input columns a later stage reads, the list's own always; null
/// when not known, every column then carried to each element's row.
pub const ExplodePlan = struct { idx: usize, schema: types.Schema, keep: ?[]const bool = null };

pub fn explodePlan(arena: std.mem.Allocator, in: types.Schema, ex: ast.Explode, diag: *Diag) Error!ExplodePlan {
    const idx = if (ex.rel.len > 0)
        in.resolve(&.{ ex.rel, ex.field }) orelse return fail(diag, "unknown column `{s}.{s}`", .{ ex.rel, ex.field })
    else blk: {
        if (in.ambiguous(ex.field)) return fail(diag, "column reference `{s}` is ambiguous", .{ex.field});
        break :blk in.indexOf(ex.field) orelse return fail(diag, "unknown field `{s}`", .{ex.field});
    };
    const fty = in.fields[idx].ty;
    const listed = fty.kind == .array or fty.kind == .map;
    if (listed and (ex.json or ex.delim != null))
        return fail(diag, "`{s}` is {s}: UNNEST({s}) takes it as it is, with no JSON_EACH or SPLIT", .{ ex.field, try fty.name(arena), ex.field });
    if (!(fty.kind == .string or fty.kind == .bytes or listed))
        return fail(diag, "UNNEST needs a list, a map, or a string column (it splits a delimited value or a JSON array)", .{});
    const fields = try arena.alloc(types.Schema.Field, in.fields.len);
    for (in.fields, fields, 0..) |f, *out, i| {
        const ty = if (listed) column.childType(fty).asNullable() else if (ex.json) types.Type.init(.string).asNullable() else types.Type.init(.string);
        out.* = if (i == idx) .{ .name = ex.as_name orelse f.name, .ty = ty } else f;
    }
    const keep: ?[]const bool = if (ex.used) |used| blk: {
        const k = try arena.alloc(bool, in.fields.len);
        for (in.fields, k, 0..) |f, *o, i| o.* = i == idx or for (used) |u| {
            if (std.mem.eql(u8, u, f.name) or (f.base.len > 0 and std.mem.eql(u8, u, f.base))) break true;
        } else false;
        break :blk k;
    } else null;
    return .{ .idx = idx, .schema = .{ .fields = fields }, .keep = keep };
}

pub const JoinPlan = struct {
    lks: []const usize,
    rks: []const usize,
    schema: types.Schema,
    emit_right: bool,
    right_nullable: bool,
    left_nullable: bool,
    /// An ASOF join's inequality: its left column, its right one, and the comparison.
    asof: ?AsofPlan = null,
};

pub const AsofPlan = struct { l: usize, r: usize, op: ast.Asof.Op };

/// Whether an ASOF join's inequality orders a left value of `a` against a right one
/// of `b`, as a comparison of the two would: any two numbers, a date with a
/// timestamp (the date as its midnight), or two of one kind among date, timestamp,
/// time and text. A type known only at run time is left to the run.
pub fn asofOrders(a: types.Type, b: types.Type) bool {
    if (a.unknown or b.unknown) return true;
    if (isNumeric(a.kind) and isNumeric(b.kind)) return true;
    if ((a.kind == .date and b.kind == .timestamp) or (a.kind == .timestamp and b.kind == .date)) return true;
    if (a.kind != b.kind) return false;
    return switch (a.kind) {
        .date, .timestamp, .time, .string => true,
        else => false,
    };
}

/// An ASOF join's inequality placed as written, its left value a column of `left`
/// and its right one of `right`, of types it orders.
fn asofPair(arena: std.mem.Allocator, j: ast.Join, left: types.Schema, right: types.Schema, a: ast.Asof, diag: *Diag) Error!AsofPlan {
    const ln = lastPart(a.left);
    const rn = lastPart(a.right);
    try if (std.mem.startsWith(u8, rn, "__uk")) usingLeft(left, a.left, diag) else onlyNear(j, left, right, a.left, diag);
    try single(left, a.left, diag);
    if (a.right.parts.len == 1 and right.ambiguous(rn)) return failAt(diag, a.right.span, "column reference `{s}` is ambiguous", .{rn});
    const li = left.resolve(a.left.parts) orelse
        return failAt(diag, a.left.span, "unknown column `{s}` in the ASOF JOIN's inequality — the tables before the join have none of that name", .{ln});
    const ri = right.indexOf(rn) orelse
        return failAt(diag, a.right.span, "unknown column `{s}` in the ASOF JOIN's inequality — the joined side has none of that name", .{rn});
    const lt = left.fields[li].ty;
    const rt = right.fields[ri].ty;
    if (!asofOrders(lt, rt))
        return fail(diag, "the ASOF JOIN's inequality compares {s} ({s}) with {s} ({s}) — it orders numbers, dates against dates or timestamps, times or text; CAST one side to the other's type", .{ try keyLabel(arena, left.fields[li].name, ln), try lt.name(arena), try keyLabel(arena, right.fields[ri].name, rn), try rt.name(arena) });
    return .{ .l = li, .r = ri, .op = a.op };
}

/// Refuses the left key `lq` of a USING (its right one is a side's own copy, `__uk…`)
/// that stands in a part of a comma list and may be a column of a table before the comma:
/// `QualName.sides` are the names its table may have.
fn usingLeft(left: types.Schema, lq: ast.QualName, diag: *Diag) Error!void {
    if (lq.sides.len == 0) return;
    const ln = lastPart(lq);
    if (left.clashes(ln, lq.sides))
        return fail(diag, "USING ({s}) is ambiguous — a table before the comma has a column `{s}` too; write it as `ON a.{s} = b.{s}`", .{ ln, ln, ln, ln });
    const at = left.resolve(lq.parts) orelse return;
    if (!ast.nameIn(lq.sides, left.fields[at].rel))
        return fail(diag, "USING ({s}) joins the tables since the comma, and none of them has a column `{s}`", .{ ln, ln });
}

/// Refuses `q`, a name an ON reads without its table and takes for a column of the left
/// side, when that column is of no table the ON sees (`Join.near`) and the joined side has
/// one of the name, which is the one SQL reads; in a list read out of order, whether it
/// has or not, as the order written has the other table come later.
fn onlyNear(j: ast.Join, left: types.Schema, right: types.Schema, q: ast.QualName, diag: *Diag) Error!void {
    if (j.near.len == 0 or q.dollar or q.parts.len != 1 or q.sides.len == 0) return;
    const at = left.indexOf(q.parts[0]) orelse return;
    if (ast.nameIn(j.near, left.fields[at].rel) or (!j.turned and right.indexOf(q.parts[0]) == null)) return;
    return failAt(diag, q.span, "`{s}` is a column of a table on the other side of a comma, which a JOIN's ON does not see — write the one it means with its table", .{q.parts[0]});
}

fn onlyNearIn(arena: std.mem.Allocator, j: ast.Join, left: types.Schema, right: types.Schema, e: *const ast.Expr, diag: *Diag) Error!void {
    if (j.near.len == 0) return;
    var refs = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &refs);
    try ast.searchFields(arena, e, &refs);
    for (refs.items) |q| try onlyNear(j, left, right, q, diag);
}

/// A pair the parser pinned by a qualifier binds as written. A loose one, its columns
/// written without a table, is placed by where each name resolves; both readings
/// resolving is ambiguous, even for one name on both sides (`ON code = code`). A
/// left key may carry an earlier join's alias.
fn joinPair(j: ast.Join, left: types.Schema, right: types.Schema, lq: ast.QualName, rq: ast.QualName, pin: ast.KeyPin, diag: *Diag) Error![2]usize {
    const ln = lastPart(lq);
    const rn = lastPart(rq);
    const using = std.mem.startsWith(u8, rn, "__uk");
    if (using) try usingLeft(left, lq, diag);
    try single(left, lq, diag);
    if (rq.parts.len == 1 and right.ambiguous(rn)) return failAt(diag, rq.span, "column reference `{s}` is ambiguous", .{rn});
    const l_in_l = left.resolve(lq.parts);
    const l_in_r = right.indexOf(ln);
    const r_in_l = left.resolve(rq.parts);
    const r_in_r = right.indexOf(rn);

    if (pin.left or pin.right) {
        const li = l_in_l orelse return fail(diag, "unknown left join key `{s}`", .{ln});
        const ri = r_in_r orelse return fail(diag, "join key `{s}` is not a column of the joined side", .{rn});
        if (!using) try onlyNear(j, left, right, lq, diag);
        return .{ li, ri };
    }
    const as_written = l_in_l != null and r_in_r != null;
    const flipped = r_in_l != null and l_in_r != null;
    if (as_written and flipped) {
        if (std.mem.eql(u8, ln, rn))
            return fail(diag, "join key `{s}` is ambiguous — both sides have `{s}`; qualify it (`a.{s} = b.{s}`) or join USING ({s})", .{ ln, ln, ln, ln, ln });
        return fail(diag, "join key `{s}` is ambiguous — `{s}` and `{s}` both exist on both sides; qualify them", .{ ln, ln, rn });
    }
    if (as_written) {
        if (!using) try onlyNear(j, left, right, lq, diag);
        return .{ l_in_l.?, r_in_r.? };
    }
    if (flipped) {
        try single(left, rq, diag);
        try onlyNear(j, left, right, rq, diag);
        return .{ r_in_l.?, l_in_r.? };
    }
    if (l_in_l == null and l_in_r == null) return fail(diag, "unknown left join key `{s}`", .{ln});
    if (r_in_r == null and r_in_l == null) return fail(diag, "unknown right join key `{s}`", .{rn});
    if (l_in_l != null and r_in_l != null) return fail(diag, "join key `{s}` is not a column of the joined side", .{rn});
    return fail(diag, "join key `{s}` is not a column of the joined side", .{ln});
}

/// A join with its deferred keys placed: `join` keys them like any other, and `left`
/// and `right` are the stages each side runs first, computing those keys (and
/// filtering by an `=` both of whose values are one side's).
pub const KeyPrep = struct {
    join: ast.Join,
    left: []const ast.Stage = &.{},
    right: []const ast.Stage = &.{},
};

const Fit = struct { left: bool = true, right: bool = true, unknown: ?[]const u8 = null };

/// Whether every column of `e` is the left side's, and whether every one is the
/// right side's; the first that is neither's, for the error.
/// Whether `q` reads a field of a struct column of `s` (`c.text`, `c` an UNNEST's).
fn structHead(s: types.Schema, q: ast.QualName) bool {
    if (q.parts.len < 2) return false;
    const i = s.indexOf(q.parts[0]) orelse return false;
    return s.fields[i].ty.kind == .@"struct";
}

fn fitOf(arena: std.mem.Allocator, e: *const ast.Expr, left: types.Schema, right: types.Schema) !Fit {
    var quals = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(e, &quals);
    var f = Fit{};
    for (quals.items) |q| {
        if (q.dollar) continue;
        const in_l = left.resolve(q.parts) != null or structHead(left, q);
        const in_r = (q.parts.len == 1 and right.indexOf(q.parts[0]) != null) or structHead(right, q);
        f.left = f.left and in_l;
        f.right = f.right and in_r;
        if (!in_l and !in_r and f.unknown == null) f.unknown = lastPart(q);
    }
    return f;
}

/// Which side alone has both columns of the key pair `lq = rq`, one of them written
/// without its table and not a column of the side the parser took it for (`ON a.k = b.k
/// AND x = b.y`, `x` one of `b`'s): such a pair compares two values of one row, and keys
/// nothing. Null for a pair the join is keyed by, or that `joinPair` has to refuse.
fn oneSided(left: types.Schema, right: types.Schema, lq: ast.QualName, rq: ast.QualName, pin: ast.KeyPin) ?enum { left, right } {
    if ((pin.left and pin.right) or std.mem.eql(u8, lq.last(), rq.last())) return null;
    const l_in_l = left.resolve(lq.parts) != null;
    const l_in_r = lq.parts.len == 1 and right.indexOf(lq.last()) != null;
    const r_in_l = left.resolve(rq.parts) != null;
    const r_in_r = right.indexOf(rq.last()) != null;
    if (l_in_l and r_in_r) return null;
    if (!pin.left and !pin.right and r_in_l and l_in_r) return null;
    if (!pin.right and !r_in_r and l_in_l and r_in_l) return .left;
    if (!pin.left and !l_in_l and l_in_r and r_in_r) return .right;
    return null;
}

/// What a join's keys and conditions become as `orientKeys` places them: the stages
/// that narrow each side, and the condition left for each pair of rows.
const Placing = struct {
    arena: std.mem.Allocator,
    j: ast.Join,
    left: std.array_list.Managed(ast.Stage),
    right: std.array_list.Managed(ast.Stage),
    residual: ?*ast.Expr,

    /// An `=` whose columns are all the left side's: a filter of the left rows where the
    /// join drops those that match nothing, a condition of each pair where it keeps them.
    fn onLeft(self: *Placing, l: *ast.Expr, r: *ast.Expr, pos: ast.Pos) !void {
        const eq = try eqExpr(self.arena, l, r);
        if (self.j.kind == .inner) {
            try self.left.append(.{ .node = .{ .filter = eq }, .pos = pos });
        } else try self.pair(eq);
    }

    /// An `=` whose columns are all the right side's, written over its own names.
    fn onRight(self: *Placing, l: *ast.Expr, r: *ast.Expr, pos: ast.Pos) !void {
        if (self.j.kind != .right and self.j.kind != .full) {
            try self.right.append(.{ .node = .{ .filter = try eqExpr(self.arena, try within(self.arena, l), try within(self.arena, r)) }, .pos = pos });
        } else try self.pair(try eqExpr(self.arena, try self.ofRight(l), try self.ofRight(r)));
    }

    /// `e`, over the right side's own names, with its columns written with that side's
    /// table, as a condition over both sides reads them.
    fn ofRight(self: *Placing, e: *const ast.Expr) !*ast.Expr {
        const rel = if (self.j.alias.len > 0) self.j.alias else self.j.binding;
        const Ctx = struct { arena: std.mem.Allocator, rel: []const u8 };
        const S = struct {
            fn recur(cx: Ctx, node: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
                if (node.* != .field or node.field.dollar) return ast.rebuildExpr(cx.arena, node, cx, recur);
                var q = node.field;
                q.parts = try std.mem.concat(cx.arena, []const u8, &.{ &.{cx.rel}, q.parts });
                q.safe = if (q.safe.len == 0) &.{} else try std.mem.concat(cx.arena, bool, &.{ &.{false}, q.safe });
                q.sides = &.{};
                return ast.mk(cx.arena, .{ .field = q });
            }
        };
        return S.recur(.{ .arena = self.arena, .rel = rel }, e);
    }

    fn pair(self: *Placing, e: *ast.Expr) !void {
        self.residual = if (self.residual) |r| try ast.mk(self.arena, .{ .binary = .{ .op = .@"and", .l = r, .r = e } }) else e;
    }
};

/// `e`, over a join's right side's own names, without the FROM's join sides, one of which
/// that side may have joined for itself.
fn within(arena: std.mem.Allocator, e: *const ast.Expr) error{OutOfMemory}!*ast.Expr {
    if (e.* != .field or e.field.sides.len == 0) return ast.rebuildExpr(arena, e, arena, within);
    var q = e.field;
    q.sides = &.{};
    return ast.mk(arena, .{ .field = q });
}

fn eqExpr(arena: std.mem.Allocator, l: *ast.Expr, r: *ast.Expr) !*ast.Expr {
    return ast.mk(arena, .{ .binary = .{ .op = .eq, .l = l, .r = r } });
}

/// Places each deferred key by where its columns resolve, as `joinPair` does for a
/// plain one: a value of each side makes a computed key; two of the left side make
/// a filter of an inner join's left rows, two of the right side narrow the right, and
/// so does a plain key whose two columns prove one side's (`oneSided`). Two of a side
/// the join keeps unmatched (the left of a left join, the right of a right one) cannot
/// filter it, so they join the residual condition instead, as a value over both sides
/// does. With no key left the join runs as a nested loop over the residual.
pub fn orientKeys(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, j: ast.Join, diag: *Diag) Error!KeyPrep {
    const stray = for (j.left_keys, 0..) |lq, i| {
        if (i < j.right_keys.len and oneSided(left, right, lq, j.right_keys[i], j.pin(i)) != null) break true;
    } else false;
    if (j.deferred.len == 0 and !stray) return .{ .join = j };
    var lk = std.array_list.Managed(ast.QualName).init(arena);
    var rk = std.array_list.Managed(ast.QualName).init(arena);
    var pins = std.array_list.Managed(ast.KeyPin).init(arena);
    var lcomp = std.array_list.Managed(ast.SelectItem).init(arena);
    var rcomp = std.array_list.Managed(ast.SelectItem).init(arena);
    var to = Placing{ .arena = arena, .j = j, .left = .init(arena), .right = .init(arena), .residual = j.residual };
    for (j.left_keys, 0..) |lq, i| {
        const rq = if (i < j.right_keys.len) j.right_keys[i] else return fail(diag, "join has mismatched key lists", .{});
        const side = oneSided(left, right, lq, rq, j.pin(i)) orelse {
            try lk.append(lq);
            try rk.append(rq);
            try pins.append(j.pin(i));
            continue;
        };
        const l = try ast.mk(arena, .{ .field = lq });
        const r = try ast.mk(arena, .{ .field = rq });
        const pos: ast.Pos = if (lq.span orelse rq.span) |sp| sp.start else .{ .line = 0, .col = 0 };
        switch (side) {
            .left => {
                for ([_]ast.QualName{ lq, rq }) |q| try onlyNear(j, left, right, q, diag);
                try to.onLeft(l, r, pos);
            },
            .right => try to.onRight(l, r, pos),
        }
    }
    const rname = if (j.alias.len > 0) j.alias else j.binding;
    for (j.deferred) |d| {
        var fa = try fitOf(arena, d.a, left, right);
        var fb = try fitOf(arena, d.b, left, right);
        if (d.a_left) fa.right = false;
        if (d.b_left) fb.right = false;
        if (d.b_right) fb.left = false;
        const as_written = fa.left and fb.right;
        const flipped = fb.left and fa.right;
        if (fa.unknown orelse fb.unknown) |u| {
            if (d.where != null) return failPos(diag, d.pos, "unknown column `{s}` in the WHERE — neither `{s}` nor the tables before it have it", .{ u, rname });
            return failPos(diag, d.pos, "unknown column `{s}` in the ON of the join with `{s}` — neither side has it", .{ u, rname });
        }
        if (as_written and flipped)
            return failPos(diag, d.pos, "the ON of the join with `{s}` is ambiguous — the columns of each side of its `=` exist on both sides; qualify them (`{s}.col`)", .{ rname, rname });
        if (as_written or flipped) {
            const le = if (as_written) d.a else d.b;
            const re = if (as_written) d.b else d.a;
            if (d.where == null) try onlyNearIn(arena, j, left, right, le, diag);
            if (d.where) |w| {
                if (!hashable(arena, left, right, le, re)) {
                    try to.pair(w);
                    continue;
                }
                if (le.* == .field and re.* == .field) {
                    try lk.append(le.field);
                    try rk.append(re.field);
                    try pins.append(.{ .left = true, .right = true });
                    continue;
                }
            }
            try lcomp.append(.{ .computed = .{ .name = d.left_name, .expr = le } });
            try rcomp.append(.{ .computed = .{ .name = d.right_name, .expr = try within(arena, re) } });
            try lk.append(try qualOne(arena, d.left_name));
            try rk.append(try qualOne(arena, d.right_name));
            try pins.append(.{});
        } else if (fa.left and fb.left) {
            for ([_]*const ast.Expr{ d.a, d.b }) |e| try onlyNearIn(arena, j, left, right, e, diag);
            try to.onLeft(d.a, d.b, d.pos);
        } else if (fa.right and fb.right) {
            try to.onRight(d.a, d.b, d.pos);
        } else try to.pair(try eqExpr(arena, d.a, if (d.b_right) try to.ofRight(d.b) else d.b));
    }
    if (lcomp.items.len > 0) {
        try lcomp.insert(0, .star);
        try to.left.append(.{ .node = .{ .select = try lcomp.toOwnedSlice() }, .pos = j.deferred[0].pos });
    }
    if (rcomp.items.len > 0) {
        try rcomp.insert(0, .star);
        try to.right.append(.{ .node = .{ .select = try rcomp.toOwnedSlice() }, .pos = j.deferred[0].pos });
    }
    var out = j;
    out.left_keys = try lk.toOwnedSlice();
    out.right_keys = try rk.toOwnedSlice();
    out.pins = try pins.toOwnedSlice();
    out.deferred = &.{};
    out.residual = to.residual;
    return .{ .join = out, .left = try to.left.toOwnedSlice(), .right = try to.right.toOwnedSlice() };
}

/// Whether a key's two values, typed over their sides, are ones the join's hash
/// compares: one type, or any two numbers. Unknown types count as comparable, for the
/// key plan to judge.
fn hashable(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, le: *const ast.Expr, re: *const ast.Expr) bool {
    var lc = eval.TypeCtx{ .schema = left, .arena = arena };
    var rc = eval.TypeCtx{ .schema = right, .arena = arena };
    const lt = lc.typeOf(le) catch return true;
    const rt = rc.typeOf(re) catch return true;
    return types.Type.unify(lt, rt) != null or (isNumeric(lt.kind) and isNumeric(rt.kind));
}

fn qualOne(arena: std.mem.Allocator, name: []const u8) !ast.QualName {
    const parts = try arena.alloc([]const u8, 1);
    parts[0] = name;
    return .{ .parts = parts };
}

pub const Residual = struct { pred: *const ast.Expr, schema: types.Schema };

/// A join's residual ON condition checked over both sides' columns side by side,
/// laid out as an inner join lays them out, with that schema; null without one.
fn residualPlan(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, j: ast.Join, params: *const ParamMap, diag: *Diag) Error!?Residual {
    const res = j.residual orelse return null;
    var pj = j;
    pj.kind = .inner;
    pj.residual = null;
    const pair = (try joinPlan(arena, left, right, pj, diag)).schema;
    return .{ .pred = try checkFilter(arena, pair, res, params, diag), .schema = pair };
}

/// The `_r` suffix keeps bumping until free: two output fields with one name make the
/// second unreachable, since every lookup goes through `Schema.indexOf`. Any two
/// numeric keys compare, as the key hash folds int, float and decimal alike. A left
/// column still carrying the right side's name from a CTE's own join loses it, as
/// that name now means the right side.
pub fn joinPlan(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, j: ast.Join, diag: *Diag) Error!JoinPlan {
    if (j.left_keys.len != j.right_keys.len) return fail(diag, "join has mismatched key lists", .{});
    if (j.deferred.len > 0) return fail(diag, "internal error: a join's keys were not placed (orientKeys) before planning it", .{});

    for (j.own_cols) |q| if (left.indexOf(q.last()) == null)
        return failAt(diag, q.span, "unknown column `{s}.{s}`", .{ q.parts[0], q.last() });

    const lks = try arena.alloc(usize, j.left_keys.len);
    const rks = try arena.alloc(usize, j.right_keys.len);
    for (j.left_keys, j.right_keys, lks, rks, 0..) |lq, rq, *lo, *ro, i| {
        const pair = try joinPair(j, left, right, lq, rq, j.pin(i), diag);
        lo.* = pair[0];
        ro.* = pair[1];
        const lt = left.fields[pair[0]].ty;
        const rt = right.fields[pair[1]].ty;
        if (types.Type.unify(lt, rt) == null and !(isNumeric(lt.kind) and isNumeric(rt.kind)) and std.mem.startsWith(u8, right.fields[pair[1]].name, "__sq"))
            return fail(diag, "a correlated subquery compares {s} ({s}) with a column of its own ({s}) — make them one type in the subquery's WHERE: `CAST(x AS string) = y`", .{ try keyLabel(arena, left.fields[pair[0]].name, lq.last()), @tagName(lt.kind), @tagName(rt.kind) });
        if (types.Type.unify(lt, rt) == null and !(isNumeric(lt.kind) and isNumeric(rt.kind)))
            return fail(diag, "join keys {s} ({s}) and {s} ({s}) are not comparable — make them one type in the ON: `CAST(x AS string) = y`", .{ try keyLabel(arena, left.fields[pair[0]].name, lq.last()), @tagName(lt.kind), try keyLabel(arena, right.fields[pair[1]].name, lq.last()), @tagName(rt.kind) });
    }

    const asof: ?AsofPlan = if (j.asof) |a| try asofPair(arena, j, left, right, a, diag) else null;
    const emit_right = (j.kind != .semi and j.kind != .anti);
    const right_nullable = (j.kind == .left or j.kind == .full or j.kind == .asof_left);
    const left_nullable = (j.kind == .right or j.kind == .full);

    const rel = if (j.alias.len != 0) j.alias else j.binding;
    var fields = std.array_list.Managed(types.Schema.Field).init(arena);
    for (left.fields) |f| {
        const stale = std.mem.eql(u8, f.rel, rel);
        try fields.append(.{ .name = f.name, .ty = if (left_nullable) f.ty.asNullable() else f.ty, .rel = if (stale) "" else f.rel, .base = if (stale) "" else f.base, .clash = f.clash and !stale });
    }
    if (emit_right) for (right.fields) |f| {
        var name = f.name;
        var n: usize = 0;
        while ((types.Schema{ .fields = fields.items }).indexOf(name) != null) : (n += 1) {
            name = if (n == 0)
                try msgfmt.allocPrint(arena, "{s}{s}", .{ f.name, j.clashMark() })
            else
                try msgfmt.allocPrint(arena, "{s}{s}{d}", .{ f.name, j.clashMark(), n + 1 });
        }
        try fields.append(.{
            .name = name,
            .ty = if (right_nullable) f.ty.asNullable() else f.ty,
            .rel = if (j.alias.len != 0) j.alias else j.binding,
            .base = f.name,
            .clash = n > 0,
        });
    };
    return .{
        .lks = lks,
        .rks = rks,
        .schema = .{ .fields = try fields.toOwnedSlice() },
        .emit_right = emit_right,
        .right_nullable = right_nullable,
        .left_nullable = left_nullable,
        .asof = asof,
    };
}

/// A stage typed over its input: what its operator is built from. `resolve` (and
/// `resolveJoin` for a join) is the one place a stage is typed; the checker, the plan
/// builder and the lanes all read its records, which are never changed once made, so
/// lanes share them and each builds only its own operators.
pub const Resolved = struct {
    stage: ast.Stage,
    in: *const types.Schema,
    out: *const types.Schema,
    plan: Plan,

    pub const Plan = union(enum) {
        filter: *const ast.Expr,
        project: []const op.Project.Col,
        explode: struct { idx: usize, keep: ?[]const bool },
        limit,
        distinct: ?[]const usize,
        sort: []const op.Sort.Key,
        window: WindowPlan,
        aggregate: struct { by: []const usize, aggs: []const op.Aggregate.Agg },
        lookup: LookupPlan,
    };
};

/// A lookup's arguments with their types, and the schema of its reply items.
/// A lookup typed: its arguments and their types, and each reply item's columns,
/// `exprs` (the body's CASTs) computing `items` from a reply's fields.
pub const LookupPlan = struct {
    args: []const *const ast.Expr,
    arg_types: []const types.Type,
    exprs: []const *const ast.Expr,
    items: *const types.Schema,
    item_fields: []const types.Type.Field,
    list_ty: types.Type,
};

/// `lk` over `in`: its arguments typed, the hidden list of its items appended. An
/// item's type is its CAST's, so nothing is called to learn it.
pub fn lookupPlan(arena: std.mem.Allocator, in: types.Schema, lk: ast.Lookup, params: *const ParamMap, diag: *Diag) Error!struct { plan: LookupPlan, schema: types.Schema } {
    const args = try arena.alloc(*const ast.Expr, lk.args.len);
    const tys = try arena.alloc(types.Type, lk.args.len);
    for (lk.args, args, tys) |a, *e, *t| {
        e.* = try substExpr(arena, a, params);
        t.* = try exprType(arena, in, e.*, diag);
    }
    const exprs = try arena.alloc(*const ast.Expr, lk.items.len);
    const tfields = try arena.alloc(types.Type.Field, lk.items.len);
    const fields = try arena.alloc(types.Schema.Field, lk.items.len);
    for (lk.items, exprs, tfields, fields) |it, *e, *tf, *f| {
        e.* = try substExpr(arena, it.computed.expr, params);
        tf.* = .{ .name = it.computed.name, .ty = it.computed.expr.cast.ty.asNullable() };
        f.* = .{ .name = tf.name, .ty = tf.ty };
    }
    const st = try arena.create(types.Type);
    st.* = .{ .kind = .@"struct", .fields = tfields, .nullable = true };
    const list_ty = types.Type{ .kind = .array, .elem = st, .nullable = true };
    const out = try arena.alloc(types.Schema.Field, in.fields.len + 1);
    @memcpy(out[0..in.fields.len], in.fields);
    out[in.fields.len] = .{ .name = lk.hidden, .ty = list_ty };
    return .{
        .plan = .{ .args = args, .arg_types = tys, .exprs = exprs, .items = try schemaRef(arena, .{ .fields = fields }), .item_fields = tfields, .list_ty = list_ty },
        .schema = .{ .fields = out },
    };
}

/// Records of `stages`, each over the schema the one before leaves; `out` is the last's.
pub const Chain = struct { recs: []const Resolved, out: *const types.Schema };

/// A filter or select, and an explode when `explode`: a stage that maps each batch
/// on its own. File lanes take an explode only on a plain map (`lanes/shape.zig`).
pub fn isMap(node: ast.Stage.Node, explode: bool) bool {
    return switch (node) {
        .filter, .select => true,
        .explode => explode,
        else => false,
    };
}

fn schemaRef(arena: std.mem.Allocator, s: types.Schema) Error!*const types.Schema {
    const p = try arena.create(types.Schema);
    p.* = s;
    return p;
}

/// What an alias read by another item is settled by once the columns are known.
const Columns = struct {
    in: types.Schema,
    /// An alias read that no column has and whose expression no two readings agree on.
    volatile_alias: ?ast.QualName = null,

    fn column(ctx: *anyopaque, q: ast.QualName, e: *const ast.Expr) ?bool {
        const self: *Columns = @ptrCast(@alignCast(ctx));
        if (self.in.indexOf(q.last()) != null or self.in.clashes(q.last(), q.sides)) return true;
        if (isVolatile(e)) self.volatile_alias = q;
        return false;
    }
};

/// `st`, any stage but a join, typed over `in`. A window's literal LAG/LEAD default
/// and offset are checked here; one over `$params` is left to the run.
pub fn resolve(arena: std.mem.Allocator, in: types.Schema, st_in: ast.Stage, params: *const ParamMap, diag: *Diag) Error!Resolved {
    const st = if (ast.reusesAlias(st_in)) blk: {
        var cols = Columns{ .in = in };
        const settled = try ast.settleReused(arena, st_in, .{ .ctx = &cols, .f = Columns.column });
        if (cols.volatile_alias) |q|
            return failAt(diag, q.span, "`{s}` gives another value each time it is read — compute it in a derived table or CTE, and read it from there", .{q.last()});
        break :blk settled;
    } else st_in;
    const in_ref = try schemaRef(arena, in);
    var out = in_ref;
    const plan: Resolved.Plan = switch (st.node) {
        .filter => |p| .{ .filter = try checkFilter(arena, in, p, params, diag) },
        .select => |items| blk: {
            const rcols = try selectCols(arena, in, items, params, diag);
            const cols = try arena.alloc(op.Project.Col, rcols.len);
            for (rcols, cols) |rc, *c| c.* = .{ .source = switch (rc.source) {
                .passthrough => |x| .{ .passthrough = x },
                .expr => |e| .{ .expr = e },
            }, .ty = rc.ty };
            out = try schemaRef(arena, try schemaOfCols(arena, rcols));
            break :blk .{ .project = cols };
        },
        .limit => .limit,
        .explode => |ex| blk: {
            const ep = try explodePlan(arena, in, ex, diag);
            out = try schemaRef(arena, ep.schema);
            break :blk .{ .explode = .{ .idx = ep.idx, .keep = ep.keep } };
        },
        .lookup => |lk| blk: {
            const lp = try lookupPlan(arena, in, lk, params, diag);
            out = try schemaRef(arena, lp.schema);
            break :blk .{ .lookup = lp.plan };
        },
        .distinct => |d| blk: {
            const on: ?[]usize = if (d.on) |f| try fieldIndices(arena, in, f, diag) else null;
            break :blk .{ .distinct = on };
        },
        .sort => |s| blk: {
            var qs = std.array_list.Managed(ast.QualName).init(arena);
            for (s.keys) |sk| if (sk.position == 0) try qs.append(sk.field);
            const named = try fieldIndices(arena, in, qs.items, diag);
            const idxs = try arena.alloc(usize, s.keys.len);
            var ni: usize = 0;
            for (s.keys, idxs) |sk, *idx| {
                if (sk.position == 0) {
                    idx.* = named[ni];
                    ni += 1;
                } else if (sk.position > in.fields.len -| s.hidden) {
                    return fail(diag, "ORDER BY position {d} is out of range: the query has {d} columns", .{ sk.position, in.fields.len -| s.hidden });
                } else idx.* = sk.position - 1;
            }
            const ks = try arena.alloc(op.Sort.Key, s.keys.len);
            for (s.keys, idxs, ks) |sk, idx, *k| k.* = .{ .idx = idx, .desc = sk.desc, .nulls_first = sk.nulls_first };
            break :blk .{ .sort = ks };
        },
        .window => |wd| blk: {
            const wp = try windowPlan(arena, in, wd, diag);
            for (wd.funcs) |f| {
                if (f.default) |d| if (f.arg) |q| try checkLagDefault(arena, d, q, in.fields[(try fieldIndices(arena, in, &[_]ast.QualName{q}, diag))[0]].ty, diag);
                if (f.offset_expr) |e| if (!try exprHasDollar(arena, e)) {
                    _ = try windowOffset(arena, f, e, diag);
                };
            }
            out = try schemaRef(arena, wp.schema);
            break :blk .{ .window = wp };
        },
        .aggregate => |ag| blk: {
            const ap = try aggregatePlan(arena, in, ag, params, diag);
            const aggs = try arena.alloc(op.Aggregate.Agg, ap.aggs.len);
            for (ap.aggs, aggs) |ra, *a| a.* = .{ .func = ra.func, .arg = ra.arg, .ty = ra.ty, .distinct = ra.distinct, .arg_ty = ra.arg_ty };
            out = try schemaRef(arena, ap.schema);
            break :blk .{ .aggregate = .{ .by = ap.by, .aggs = aggs } };
        },
        .join, .read, .ref, .write, .union_ => return fail(diag, "unexpected operator in the middle of a pipeline", .{}),
    };
    return .{ .stage = st, .in = in_ref, .out = out, .plan = plan };
}

/// `stages`, none a join, resolved in turn over `in`; an error is placed at its stage.
pub fn resolveChain(arena: std.mem.Allocator, in: types.Schema, stages: []const ast.Stage, params: *const ParamMap, diag: *Diag) Error!Chain {
    const recs = try arena.alloc(Resolved, stages.len);
    var sch = in;
    for (stages, recs) |st, *r| {
        errdefer diag.stamp(st.pos);
        r.* = try resolve(arena, sch, st, params, diag);
        sch = r.out.*;
    }
    return .{ .recs = recs, .out = if (recs.len > 0) recs[recs.len - 1].out else try schemaRef(arena, in) };
}

/// A join resolved over both sides: its keys placed (`keys`), the stages each side
/// runs first to compute them (`left`, `right`), its key plan over what they leave,
/// and its residual ON.
pub const JoinResolved = struct {
    keys: KeyPrep,
    left: Chain,
    right: Chain,
    plan: JoinPlan,
    residual: ?Residual,
    /// An ASOF join's ON conditions on the left row alone, which it must meet to
    /// match at all; typed over the left side.
    gate: ?*const ast.Expr = null,
};

pub fn resolveJoin(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, j: ast.Join, params: *const ParamMap, diag: *Diag) Error!JoinResolved {
    const keys = try narrowRight(arena, left, right, try orientKeys(arena, left, right, j, diag));
    if (keys.join.residual) |e| try onlyNearIn(arena, j, left, right, e, diag);
    const l = try resolveChain(arena, left, keys.left, params, diag);
    const r = try resolveChain(arena, right, keys.right, params, diag);
    const plan = try joinPlan(arena, l.out.*, r.out.*, keys.join, diag);
    if (keys.join.asof != null)
        return .{ .keys = keys, .left = l, .right = r, .plan = plan, .residual = null, .gate = try asofGate(arena, l.out.*, r.out.*, keys.join, params, diag) };
    return .{ .keys = keys, .left = l, .right = r, .plan = plan, .residual = try residualPlan(arena, l.out.*, r.out.*, keys.join, params, diag) };
}

/// The ON conditions of an ASOF or a keyed left join on the right side's columns alone,
/// written without its table (`v <> 'c'`, a `v` the left side lacks), moved out of its
/// residual to narrow that side before the join, as the parser moves one written with
/// it: an ASOF join picks the nearest of the rows that meet them, and a left row whose
/// matches all fail them has none.
fn narrowRight(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, kp: KeyPrep) Error!KeyPrep {
    if (kp.join.asof == null and (kp.join.kind != .left or kp.join.keyless())) return kp;
    const res = kp.join.residual orelse return kp;
    var conj = std.array_list.Managed(*ast.Expr).init(arena);
    try ast.splitAnd(*ast.Expr, res, &conj);
    var keep = std.array_list.Managed(*ast.Expr).init(arena);
    var rstages = std.array_list.Managed(ast.Stage).init(arena);
    try rstages.appendSlice(kp.right);
    for (conj.items) |c| {
        var quals = std.array_list.Managed(ast.QualName).init(arena);
        try ast.fieldsOf(c, &quals);
        var any = false;
        const right_only = for (quals.items) |q| {
            if (q.dollar) continue;
            if (q.parts.len != 1 or right.indexOf(q.parts[0]) == null or left.resolve(q.parts) != null) break false;
            any = true;
        } else true;
        if (right_only and any) {
            try rstages.append(.{ .node = .{ .filter = try within(arena, c) }, .pos = .{ .line = 0, .col = 0 } });
        } else try keep.append(c);
    }
    if (keep.items.len == conj.items.len) return kp;
    var out = kp;
    out.right = try rstages.toOwnedSlice();
    out.join.residual = if (keep.items.len == 0) null else keep.items[0];
    for (keep.items[@min(1, keep.items.len)..]) |c| out.join.residual = try ast.mk(arena, .{ .binary = .{ .op = .@"and", .l = out.join.residual.?, .r = c } });
    return out;
}

/// An ASOF join's ON past its `=` keys and its inequality, and past the conditions
/// on the right side's columns, which narrow that side before the join: what is
/// left must read the left row alone. One reading the right side's columns as well
/// (`a.x <> b.y`), or one of them written without its table, is refused.
fn asofGate(arena: std.mem.Allocator, left: types.Schema, right: types.Schema, j: ast.Join, params: *const ParamMap, diag: *Diag) Error!?*const ast.Expr {
    const res = j.residual orelse return null;
    const rname = if (j.alias.len > 0) j.alias else j.binding;
    var quals = std.array_list.Managed(ast.QualName).init(arena);
    try ast.fieldsOf(res, &quals);
    for (quals.items) |q| {
        if (q.dollar) continue;
        const named = q.parts.len > 1 and std.mem.eql(u8, q.parts[0], rname);
        const bare = q.parts.len == 1 and right.indexOf(q.parts[0]) != null and left.resolve(q.parts) == null;
        if (named or bare)
            return fail(diag, "an ASOF JOIN's ON takes `=` keys, one inequality, and conditions on one side's columns alone, the right side's written with its table (`{s}.x`); `{s}` reads the right side's `{s}` beside the left row — filter by it after the join, in a WHERE", .{ rname, try exprText(arena, res), q.last() });
    }
    return try checkFilter(arena, left, res, params, diag);
}

/// A join key for a message: its column; a USING side's copy by the key's name
/// (`using`); a key the parser computed from an ON expression as that.
fn keyLabel(arena: std.mem.Allocator, name: []const u8, using: []const u8) Error![]const u8 {
    if (std.mem.startsWith(u8, name, "__u")) return msgfmt.allocPrint(arena, "`{s}`", .{using});
    if (std.mem.startsWith(u8, name, "__")) return "an ON expression";
    return msgfmt.allocPrint(arena, "`{s}`", .{name});
}

fn isNumeric(k: types.TypeKind) bool {
    return k == .int or k == .float or k == .decimal;
}

fn renameTo(renames: []const ast.SelectItem.Rename, n: []const u8) ?[]const u8 {
    for (renames) |r| if (std.mem.eql(u8, r.from, n)) return r.to;
    return null;
}

/// The column renamed to `n`, the inverse of `renameTo`.
fn renameFrom(renames: []const ast.SelectItem.Rename, n: []const u8) ?[]const u8 {
    for (renames) |r| if (std.mem.eql(u8, r.to, n)) return r.from;
    return null;
}

/// Body-scoped variables (loop vars, statement-fn params) bound to typed
/// placeholders, so `$var` used as a value is lenient instead of an unknown field.
pub fn bindBodyVars(arena: std.mem.Allocator, stmts: []const ast.Stmt, map: *ParamMap) Error!void {
    for (stmts) |s| switch (s) {
        .for_each => |fe| {
            for (fe.var_names, 0..) |vn, i| {
                if (map.contains(vn)) continue;
                const ty: ?types.Type = if (i < fe.var_types.len) fe.var_types[i] else null;
                try map.put(vn, if (ty) |t| try typedZero(arena, t) else try mk(arena, .null_lit));
            }
            try bindBodyVars(arena, fe.body, map);
        },
        .func => |fd| if (fd.body == .stmts) {
            for (fd.params) |p| {
                if (map.contains(p.name)) continue;
                try map.put(p.name, if (p.ty) |t| try typedZero(arena, t) else try mk(arena, .null_lit));
            }
            try bindBodyVars(arena, fd.body.stmts, map);
        },
        .match => |m| for (m.arms) |arm| try bindBodyVars(arena, arm.body, map),
        else => {},
    };
}

/// A literal of the right type (value irrelevant) to stand in for a param during
/// type-flow when it has no declared default.
pub fn typedZero(arena: std.mem.Allocator, ty: types.Type) Error!*const ast.Expr {
    return ast.mk(arena, switch (ty.kind) {
        .int => .{ .int_lit = 0 },
        .float => .{ .float_lit = 0 },
        .string, .bytes => .{ .str_lit = "" },
        .bool => .{ .bool_lit = false },
        else => .null_lit,
    });
}

const both_pinned: []const ast.KeyPin = &.{.{ .left = true, .right = true }};

test "joinPlan: collision suffix `_r`, left-nullability, semi/anti drop the right side" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const I = types.Type.init(.int);
    const S = types.Type.init(.string);
    const left = types.Schema{ .fields = &.{ .{ .name = "id", .ty = I }, .{ .name = "code", .ty = S } } };
    const right = types.Schema{ .fields = &.{ .{ .name = "code", .ty = S }, .{ .name = "label", .ty = S } } };
    const key = ast.QualName{ .parts = &.{"code"} };
    var diag = Diag{};

    const keys: []const ast.QualName = &.{key};

    const inner = try joinPlan(a, left, right, .{ .kind = .inner, .binding = "r", .left_keys = keys, .right_keys = keys, .pins = both_pinned }, &diag);
    try std.testing.expectEqual(@as(usize, 1), inner.lks[0]);
    try std.testing.expectEqual(@as(usize, 0), inner.rks[0]);
    try std.testing.expectEqual(@as(usize, 4), inner.schema.fields.len);
    try std.testing.expectEqualStrings("code_r", inner.schema.fields[2].name);
    try std.testing.expectEqualStrings("label", inner.schema.fields[3].name);
    try std.testing.expect(!inner.schema.fields[3].ty.nullable);

    const lj = try joinPlan(a, left, right, .{ .kind = .left, .binding = "r", .left_keys = keys, .right_keys = keys, .pins = both_pinned }, &diag);
    try std.testing.expect(lj.right_nullable);
    try std.testing.expect(lj.schema.fields[2].ty.nullable and lj.schema.fields[3].ty.nullable);
    try std.testing.expect(!lj.schema.fields[0].ty.nullable);

    const semi = try joinPlan(a, left, right, .{ .kind = .semi, .binding = "r", .left_keys = keys, .right_keys = keys, .pins = both_pinned }, &diag);
    try std.testing.expect(!semi.emit_right);
    try std.testing.expectEqual(@as(usize, 2), semi.schema.fields.len);

    const rj = try joinPlan(a, left, right, .{ .kind = .right, .binding = "r", .left_keys = keys, .right_keys = keys, .pins = both_pinned }, &diag);
    try std.testing.expect(rj.left_nullable and !rj.right_nullable);
    try std.testing.expect(rj.schema.fields[0].ty.nullable);
    const fj = try joinPlan(a, left, right, .{ .kind = .full, .binding = "r", .left_keys = keys, .right_keys = keys, .pins = both_pinned }, &diag);
    try std.testing.expect(fj.left_nullable and fj.right_nullable);
    const cj = try joinPlan(a, left, right, .{ .kind = .cross, .binding = "r", .left_keys = &.{}, .right_keys = &.{} }, &diag);
    try std.testing.expectEqual(@as(usize, 0), cj.lks.len);
    try std.testing.expectEqual(@as(usize, 4), cj.schema.fields.len);

    try std.testing.expectError(error.AnalyzeFailed, joinPlan(a, left, right, .{ .kind = .inner, .binding = "r", .left_keys = &.{.{ .parts = &.{"nope"} }}, .right_keys = keys, .pins = both_pinned }, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "unknown left join key") != null);
}

test "joinPlan: the `_r` suffix keeps bumping until the name is actually free" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const I = types.Type.init(.int);
    const S = types.Type.init(.string);
    const left = types.Schema{ .fields = &.{
        .{ .name = "id", .ty = I },
        .{ .name = "x", .ty = S },
        .{ .name = "x_r", .ty = S },
    } };
    const right = types.Schema{ .fields = &.{
        .{ .name = "id", .ty = I },
        .{ .name = "x", .ty = S },
        .{ .name = "x_r", .ty = S },
    } };
    var diag = Diag{};
    const keys: []const ast.QualName = &.{.{ .parts = &.{"id"} }};
    const p = try joinPlan(a, left, right, .{ .kind = .inner, .binding = "r", .left_keys = keys, .right_keys = keys, .pins = both_pinned }, &diag);
    try std.testing.expectEqual(@as(usize, 6), p.schema.fields.len);
    try std.testing.expectEqualStrings("id_r", p.schema.fields[3].name);
    try std.testing.expectEqualStrings("x_r2", p.schema.fields[4].name);
    try std.testing.expectEqualStrings("x_r_r", p.schema.fields[5].name);
    for (p.schema.fields, 0..) |f, i| try std.testing.expectEqual(i, p.schema.indexOf(f.name).?);
}

test "joinPlan: pair orientation, ambiguity, per-pair comparability" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const I = types.Type.init(.int);
    const S = types.Type.init(.string);
    const left = types.Schema{ .fields = &.{ .{ .name = "id", .ty = I }, .{ .name = "day", .ty = S }, .{ .name = "amount", .ty = I } } };
    const right = types.Schema{ .fields = &.{ .{ .name = "d", .ty = S }, .{ .name = "ref", .ty = I }, .{ .name = "note", .ty = S } } };
    const k_ref = ast.QualName{ .parts = &.{"ref"} };
    const k_id = ast.QualName{ .parts = &.{"id"} };
    const k_day = ast.QualName{ .parts = &.{"day"} };
    const k_d = ast.QualName{ .parts = &.{"d"} };
    const k_amount = ast.QualName{ .parts = &.{"amount"} };
    const k_a = ast.QualName{ .parts = &.{"a"} };
    const k_b = ast.QualName{ .parts = &.{"b"} };
    var diag = Diag{};

    const p = try joinPlan(a, left, right, .{
        .kind = .inner,
        .binding = "r",
        .left_keys = &.{ k_ref, k_day },
        .right_keys = &.{ k_id, k_d },
    }, &diag);
    try std.testing.expectEqualSlices(usize, &.{ 0, 1 }, p.lks);
    try std.testing.expectEqualSlices(usize, &.{ 1, 0 }, p.rks);

    try std.testing.expectError(error.AnalyzeFailed, joinPlan(a, left, right, .{
        .kind = .inner,
        .binding = "r",
        .left_keys = &.{k_amount},
        .right_keys = &.{k_d},
    }, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "not comparable") != null);

    const both_l = types.Schema{ .fields = &.{ .{ .name = "a", .ty = I }, .{ .name = "b", .ty = I } } };
    const both_r = types.Schema{ .fields = &.{ .{ .name = "b", .ty = I }, .{ .name = "a", .ty = I } } };
    try std.testing.expectError(error.AnalyzeFailed, joinPlan(a, both_l, both_r, .{
        .kind = .inner,
        .binding = "r",
        .left_keys = &.{k_a},
        .right_keys = &.{k_b},
    }, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "ambiguous") != null);

    try std.testing.expectError(error.AnalyzeFailed, joinPlan(a, both_l, both_r, .{
        .kind = .inner,
        .binding = "r",
        .left_keys = &.{k_a},
        .right_keys = &.{k_a},
    }, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "both sides have `a`") != null);

    const same = try joinPlan(a, both_l, both_r, .{
        .kind = .inner,
        .binding = "r",
        .left_keys = &.{k_a},
        .right_keys = &.{k_a},
        .pins = &.{.{ .left = true, .right = true }},
    }, &diag);
    try std.testing.expectEqualSlices(usize, &.{0}, same.lks);
    try std.testing.expectEqualSlices(usize, &.{1}, same.rks);

    const pinned = try joinPlan(a, both_l, both_r, .{
        .kind = .inner,
        .binding = "r",
        .left_keys = &.{k_a},
        .right_keys = &.{k_b},
        .pins = &.{.{ .left = true }},
    }, &diag);
    try std.testing.expectEqualSlices(usize, &.{0}, pinned.lks);
    try std.testing.expectEqualSlices(usize, &.{0}, pinned.rks);
}

test "joinPlan: a float key joins a decimal key, as an int one does" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const left = types.Schema{ .fields = &.{.{ .name = "f", .ty = types.Type.init(.float) }} };
    const right = types.Schema{ .fields = &.{.{ .name = "d", .ty = types.Type.decimal(4, 1) }} };
    var diag = Diag{};
    const p = try joinPlan(a, left, right, .{ .kind = .inner, .binding = "r", .left_keys = &.{.{ .parts = &.{"f"} }}, .right_keys = &.{.{ .parts = &.{"d"} }} }, &diag);
    try std.testing.expectEqualSlices(usize, &.{0}, p.lks);
    try std.testing.expectEqualSlices(usize, &.{0}, p.rks);
}

test "aggregatePlan: result types per function and group-key passthrough" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const in = types.Schema{ .fields = &.{
        .{ .name = "g", .ty = types.Type.init(.string) },
        .{ .name = "v", .ty = types.Type.init(.int) },
    } };
    const by = try a.alloc(ast.QualName, 1);
    by[0] = .{ .parts = &.{"g"} };
    const aggs = try a.alloc(ast.AggItem, 4);
    aggs[0] = .{ .name = "n", .func = .count, .arg = null };
    aggs[1] = .{ .name = "s", .func = .sum, .arg = try tfld(a, "v") };
    aggs[2] = .{ .name = "m", .func = .avg, .arg = try tfld(a, "v") };
    aggs[3] = .{ .name = "lo", .func = .min, .arg = try tfld(a, "g") };
    var pm = std.StringHashMap(*const ast.Expr).init(a);
    var diag = Diag{};
    const plan = try aggregatePlan(a, in, .{ .aggs = aggs, .by = by }, &pm, &diag);

    try std.testing.expectEqual(@as(usize, 1), plan.by.len);
    try std.testing.expectEqual(@as(usize, 0), plan.by[0]);
    const f = plan.schema.fields;
    try std.testing.expectEqual(@as(usize, 5), f.len);
    try std.testing.expectEqual(types.TypeKind.string, f[0].ty.kind);
    try std.testing.expect(f[1].ty.kind == .int and !f[1].ty.nullable);
    try std.testing.expect(f[2].ty.kind == .int and f[2].ty.nullable);
    try std.testing.expect(f[3].ty.kind == .float and f[3].ty.nullable);
    try std.testing.expect(f[4].ty.kind == .string and f[4].ty.nullable);

    const bad = try a.alloc(ast.QualName, 1);
    bad[0] = .{ .parts = &.{"zzz"} };
    try std.testing.expectError(error.AnalyzeFailed, aggregatePlan(a, in, .{ .aggs = aggs, .by = bad }, &pm, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "zzz") != null);
}

test "selectCols: `* except` drops the named columns and keeps source order" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const I = types.Type.init(.int);
    const in = types.Schema{ .fields = &.{
        .{ .name = "a", .ty = I },
        .{ .name = "b", .ty = I },
        .{ .name = "c", .ty = I },
    } };
    var pm = std.StringHashMap(*const ast.Expr).init(a);
    var diag = Diag{};
    const items = [_]ast.SelectItem{.{ .star_except = &.{"b"} }};
    const cols = try selectCols(a, in, &items, &pm, &diag);
    try std.testing.expectEqual(@as(usize, 2), cols.len);
    try std.testing.expectEqualStrings("a", cols[0].name);
    try std.testing.expectEqualStrings("c", cols[1].name);
    try std.testing.expectEqual(@as(usize, 0), cols[0].source.passthrough);
    try std.testing.expectEqual(@as(usize, 2), cols[1].source.passthrough);
}

test "analyze: a numeric aggregate of a string literal says to double-quote a column name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const f = [_]types.Schema.Field{.{ .name = "Kick-Off", .ty = types.Type.init(.int) }};
    var diag = Diag{};
    const lit = try ast.mk(a, .{ .str_lit = "Kick-Off" });
    try std.testing.expectError(error.AnalyzeFailed, aggResultType(a, .sum, lit, .{ .fields = &f }, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "sum(\"Kick-Off\")") != null);
}

test "orientKeys: each value goes to the side its columns are on; one side's pair is a filter; ambiguity and strays are refused" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int);
    const str = types.Type.init(.string);
    const left = types.Schema{ .fields = &.{ .{ .name = "cr", .ty = int }, .{ .name = "d", .ty = int } } };
    const right = types.Schema{ .fields = &.{ .{ .name = "code", .ty = str }, .{ .name = "e", .ty = int } } };
    const both = types.Schema{ .fields = &.{ .{ .name = "cr", .ty = int }, .{ .name = "code", .ty = str } } };
    const pos = ast.Pos{ .line = 1, .col = 1 };
    const fld = tfld;
    var diag = Diag{};

    const flipped = ast.Join{ .kind = .inner, .binding = "r", .left_keys = &.{}, .right_keys = &.{}, .deferred = &.{
        .{ .a = try fld(a, "code"), .b = try fld(a, "cr"), .left_name = "__l", .right_name = "__r", .pos = pos },
        .{ .a = try fld(a, "d"), .b = try fld(a, "cr"), .left_name = "__l2", .right_name = "__r2", .pos = pos },
    } };
    const p = try orientKeys(a, left, right, flipped, &diag);
    try std.testing.expectEqual(@as(usize, 1), p.join.left_keys.len);
    try std.testing.expectEqualStrings("__l", p.join.left_keys[0].parts[0]);
    try std.testing.expectEqualStrings("__r", p.join.right_keys[0].parts[0]);
    try std.testing.expect(p.left[0].node == .filter);
    try std.testing.expectEqualStrings("cr", p.left[1].node.select[1].computed.expr.field.parts[0]);
    try std.testing.expectEqualStrings("code", p.right[0].node.select[1].computed.expr.field.parts[0]);

    const stray = ast.Join{ .kind = .inner, .binding = "r", .left_keys = &.{}, .right_keys = &.{}, .deferred = &.{
        .{ .a = try fld(a, "cr"), .b = try fld(a, "nope"), .left_name = "__l", .right_name = "__r", .pos = pos },
    } };
    try std.testing.expectError(error.AnalyzeFailed, orientKeys(a, left, right, stray, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "unknown column `nope`") != null);

    const amb = ast.Join{ .kind = .inner, .binding = "r", .left_keys = &.{}, .right_keys = &.{}, .deferred = &.{
        .{ .a = try fld(a, "code"), .b = try fld(a, "cr"), .left_name = "__l", .right_name = "__r", .pos = pos },
    } };
    try std.testing.expectError(error.AnalyzeFailed, orientKeys(a, both, both, amb, &diag));
    try std.testing.expect(std.mem.indexOf(u8, diag.msg, "ambiguous") != null);

    const qualified = ast.Join{ .kind = .inner, .binding = "r", .left_keys = &.{}, .right_keys = &.{}, .deferred = &.{
        .{ .a = try fld(a, "code"), .b = try fld(a, "cr"), .left_name = "__l", .right_name = "__r", .pos = pos, .b_left = true },
    } };
    const qp = try orientKeys(a, both, both, qualified, &diag);
    try std.testing.expectEqualStrings("cr", qp.left[0].node.select[1].computed.expr.field.parts[0]);
    try std.testing.expectEqualStrings("code", qp.right[0].node.select[1].computed.expr.field.parts[0]);

    const left_only = ast.Join{ .kind = .left, .binding = "r", .left_keys = &.{}, .right_keys = &.{}, .deferred = &.{
        .{ .a = try fld(a, "code"), .b = try fld(a, "cr"), .left_name = "__l", .right_name = "__r", .pos = pos },
        .{ .a = try fld(a, "cr"), .b = try fld(a, "d"), .left_name = "__l2", .right_name = "__r2", .pos = pos },
    } };
    const lp = try orientKeys(a, left, right, left_only, &diag);
    try std.testing.expectEqual(@as(usize, 1), lp.join.left_keys.len);
    try std.testing.expect(lp.join.residual.?.* == .binary);
    try std.testing.expectEqual(@as(usize, 1), lp.left.len);

    const one = struct {
        fn keys(al: std.mem.Allocator, l: types.Schema, r: types.Schema, lk: []const u8, rk: []const u8, pin: ast.KeyPin, dg: *Diag) !KeyPrep {
            const j = ast.Join{ .kind = .left, .binding = "r", .left_keys = try al.dupe(ast.QualName, &.{try qualOne(al, lk)}), .right_keys = try al.dupe(ast.QualName, &.{try qualOne(al, rk)}), .pins = try al.dupe(ast.KeyPin, &.{pin}) };
            return orientKeys(al, l, r, j, dg);
        }
    }.keys;
    const turned = try one(a, both, right, "code", "cr", .{}, &diag);
    try std.testing.expectEqual(@as(usize, 1), turned.join.left_keys.len);
    try std.testing.expect(turned.join.residual == null and turned.right.len == 0);
    const theirs = try one(a, left, both, "code", "cr", .{ .right = true }, &diag);
    try std.testing.expect(theirs.join.left_keys.len == 0 and theirs.right[0].node == .filter);
    const ours = try one(a, left, right, "cr", "d", .{ .left = true }, &diag);
    try std.testing.expect(ours.join.left_keys.len == 0 and ours.join.residual != null);

    const own = try ast.mk(a, .{ .unary = .{ .op = .not, .e = try fld(a, "code") } });
    const both_sides = try ast.mk(a, .{ .binary = .{ .op = .lt, .l = try fld(a, "code"), .r = try fld(a, "d") } });
    var narrowed = ast.Join{ .kind = .left, .binding = "r", .left_keys = lp.join.left_keys, .right_keys = lp.join.right_keys, .residual = try ast.mk(a, .{ .binary = .{ .op = .@"and", .l = own, .r = both_sides } }) };
    const np = try narrowRight(a, left, right, .{ .join = narrowed });
    try std.testing.expectEqual(@as(usize, 1), np.right.len);
    try std.testing.expect(np.join.residual.? == both_sides);
    narrowed.kind = .right;
    try std.testing.expectEqual(@as(usize, 0), (try narrowRight(a, left, right, .{ .join = narrowed })).right.len);
}

test "opOff: an INTERVAL or day offset is exact in microseconds and saturates past any key span" {
    const ts: op.Window.RangeConv = .{};
    const date: op.Window.RangeConv = .{ .mul = us_per_day };
    try std.testing.expectEqual(@as(i128, 5_400_000_000), opOff(.{ .text = "1.5", .unit = .hour }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 43_200_000_000), opOff(.{ .text = ".5", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 1), opOff(.{ .text = "0.000001", .unit = .second }, .range, ts, .time).int);
    try std.testing.expectEqual(@as(i128, 1), opOff(.{ .text = "0.0000005", .unit = .second }, .range, ts, .time).int);
    try std.testing.expectEqual(@as(i128, 2 * us_per_day), opOff(.{ .text = "2" }, .range, date, .date).int);
    try std.testing.expectEqual(@as(i128, 123_456_789_012_345_678 * us_per_day), opOff(.{ .text = "123456789012345678", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "1e40", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "1e40" }, .range, date, .date).int);
    try std.testing.expectEqual(@as(i128, 5), opOff(.{ .text = ".5" }, .range, .{ .mul = 10, .scale = 1 }, .int).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "1e40" }, .range, .{ .mul = 10, .scale = 1 }, .int).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "99999999999999999999999999999999999999999" }, .range, .{}, .int).int);
}

test "windowFuncType: SUM over an untyped NULL is an INT, as the SUM aggregate is" {
    var t = types.Type.init(.bool).asNullable();
    t.unknown = true;
    try std.testing.expectEqual(types.TypeKind.int, windowFuncType(.{ .agg = .sum }, t).kind);
    try std.testing.expectEqual(types.TypeKind.float, windowFuncType(.{ .agg = .sum }, types.Type.init(.float)).kind);
    try std.testing.expectEqual(types.TypeKind.int, windowFuncType(.{ .agg = .sum }, types.Type.init(.int)).kind);
}

test "opOff: an offset with an exponent, in hex or with separators rounds as before, and saturates past any key span" {
    const ts: op.Window.RangeConv = .{};
    try std.testing.expectEqual(@as(i128, 216_000), opOff(.{ .text = "2.5e-6", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 10_627), opOff(.{ .text = "1.23e-7", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 90_000_000_000), opOff(.{ .text = "1.5E3", .unit = .minute }, .range, ts, .time).int);
    try std.testing.expectEqual(@as(i128, 16 * us_per_day), opOff(.{ .text = "0x10", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 14 * us_per_day), opOff(.{ .text = "0xe", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 8 * 3_600_000_000), opOff(.{ .text = "0x1p3", .unit = .hour }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 2 * us_per_day), opOff(.{ .text = "0x2" }, .range, .{ .mul = us_per_day }, .date).int);
    try std.testing.expectEqual(@as(i128, 1_000_000_000), opOff(.{ .text = "1_000", .unit = .second }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "0x1p200", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "1e300", .unit = .second }, .range, ts, .time).int);
    try std.testing.expectEqual(@as(i128, 16), opOff(.{ .text = "0x10" }, .range, .{}, .int).int);
    try std.testing.expectEqual(@as(i128, 1000), opOff(.{ .text = "1_000" }, .range, .{}, .int).int);
    try std.testing.expectEqual(@as(i128, 9_007_199_254_740_993), opOff(.{ .text = "9_007_199_254_740_993" }, .range, .{}, .int).int);
    try std.testing.expectEqual(@as(i128, 90_071_992_547_409_935), opOff(.{ .text = "9_007_199_254_740_993.5" }, .range, .{ .mul = 10, .scale = 1 }, .int).int);
    try std.testing.expectEqual(@as(i128, 9_007_199_254_740_993 * us_per_day), opOff(.{ .text = "9_007_199_254_740_993", .unit = .day }, .range, ts, .timestamp).int);
    try std.testing.expectEqual(@as(i128, 150), opOff(.{ .text = "1.5e1" }, .range, .{ .mul = 10, .scale = 1 }, .int).int);
    try std.testing.expectEqual(off_max, opOff(.{ .text = "0x1p200" }, .range, .{}, .int).int);
}

test "SUM's type under GROUP BY and as a window equals the old switches, over every kind" {
    const old = struct {
        fn groupBy(at: types.Type) types.Type {
            return switch (at.kind) {
                .float => types.Type.init(.float).withNull(true),
                .string => if (at.scale > 0) types.Type.decimal(38, at.scale).withNull(true) else types.Type.init(.int).withNull(true),
                .decimal => types.Type.decimal(38, at.scale).withNull(true),
                else => types.Type.init(.int).withNull(true),
            };
        }
        fn window(src: types.Type) types.Type {
            return switch (src.kind) {
                .int => types.Type.init(.int).asNullable(),
                .decimal => types.Type.decimal(38, src.scale).asNullable(),
                .string => if (src.scale > 0) types.Type.decimal(38, src.scale).asNullable() else types.Type.init(.int).asNullable(),
                .float => types.Type.init(.float).asNullable(),
                else => types.Type.init(.int).asNullable(),
            };
        }
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for (std.enums.values(types.TypeKind)) |k| for ([_]u8{ 0, 3 }) |scale| for ([_]bool{ false, true }) |nullable| for ([_]bool{ false, true }) |unknown| {
        var t = types.Type.init(k);
        t.scale = scale;
        t.nullable = nullable;
        t.unknown = unknown;
        if (k == .decimal) t.precision = 18;
        for ([_]types.Type{ windowFuncType(.{ .agg = .sum }, t), old.window(t) }, [_]types.Type{ old.window(t), old.groupBy(t) }) |got, want| {
            try std.testing.expect(types.Type.eql(want, got));
            try std.testing.expectEqual(want.nullable, got.nullable);
            try std.testing.expectEqual(want.unknown, got.unknown);
        }
        if (!aggregates.Arg.numeric.accepts(t)) continue;
        const fields = [_]types.Schema.Field{.{ .name = "x", .ty = t }};
        const e = try ast.mk(a, .{ .field = .{ .parts = &.{"x"} } });
        var diag = Diag{};
        const got = try aggResultType(a, .sum, e, .{ .fields = &fields }, &diag);
        try std.testing.expect(types.Type.eql(old.groupBy(t), got));
        try std.testing.expectEqual(old.groupBy(t).nullable, got.nullable);
    };
}

test "unitMicros: a day, an hour, a minute and a second in microseconds" {
    try std.testing.expectEqual(@as(i128, 24 * 3_600_000_000), unitMicros(.day));
    try std.testing.expectEqual(@as(i128, 3_600_000_000), unitMicros(.hour));
    try std.testing.expectEqual(@as(i128, 60_000_000), unitMicros(.minute));
    try std.testing.expectEqual(@as(i128, 1_000_000), unitMicros(.second));
}
