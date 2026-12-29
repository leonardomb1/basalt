//! The aggregate factory: `make(Op)` turns an aggregate's math (`funcs.zig`) into a
//! `Kernel` holding every loop the operator runs, chosen once per aggregate by
//! `kernelFor`. A loop is generated once per lane of column kinds the op reads
//! alike (`read.Lane`), with a tight path for a batch with no nulls (the op's
//! `addAll` where it has one) and a validity-checked one otherwise; every kind the
//! op cannot take directly shares one lane, read value by value and cast. The
//! grouped loop adds row `r` into the state at `tails[r] + off`, skipping a row with
//! no group (one sent to a spill file). An op taking DECIMALs that sets `fold_expr`
//! also gets `foldExpr`/`foldExprRows`, which take a decimal arithmetic argument's
//! values straight from its operands (`eval.decFold`), no column built between.
//!
//! `Layout` places each aggregate's state after a group's keys, so a COUNT pays
//! eight bytes and a SUM its own, and carries the per-aggregate `Ctx`. With a
//! DISTINCT aggregate a group's record starts with its ordinal in its store, which
//! names the group in the aggregate's pairs (`pairs.zig`).

const Agg = @import("../aggregate.zig").Aggregate.Agg;
const Batch = @import("../../batch.zig").Batch;
const Decimal = @import("../../value.zig").Decimal;
const Value = @import("../../value.zig").Value;
const aggregates = @import("../../../lang/aggregates.zig");
const ast = @import("../../../lang/ast.zig");
const column = @import("../../column.zig");
const eval = @import("../../eval.zig");
const funcs = @import("funcs.zig");
const read = @import("read.zig");
const simd = @import("../../simd.zig");
const std = @import("std");
const types = @import("../../../lang/types.zig");

pub const Ctx = funcs.Ctx;

/// A grouped batch's rows: each row's group allocator is `allocs[pidx[r]]`, or
/// the context's own when the fold has one store.
pub const Rows = struct {
    cx: Ctx,
    allocs: []const std.mem.Allocator = &.{},
    pidx: []const u8 = &.{},

    inline fn at(self: Rows, r: usize) Ctx {
        if (self.allocs.len == 0) return self.cx;
        var cx = self.cx;
        cx.alloc = self.allocs[self.pidx[r]];
        return cx;
    }
};

pub const Kernel = struct {
    size: usize,
    init: *const fn ([*]u8) void,
    add: *const fn ([*]u8, Value, Ctx) anyerror!void,
    fold: *const fn ([*]u8, ?column.Column, usize, Ctx) anyerror!void,
    foldRows: *const fn ([]const ?[*]u8, usize, ?column.Column, Rows) anyerror!void,
    merge: *const fn ([*]u8, [*]const u8, Ctx) anyerror!void,
    finish: *const fn ([*]const u8, Ctx) anyerror!Value,
    finishAll: *const fn ([]const [*]const u8, usize, Ctx, *column.Builder) anyerror!void,
    own: ?*const fn ([*]u8, Ctx) anyerror!void,
    foldExpr: ?*const fn ([*]u8, *const ast.Expr, Batch, Ctx) anyerror!bool = null,
    foldExprRows: ?*const fn ([]const ?[*]u8, usize, *const ast.Expr, Batch, Rows) anyerror!bool = null,
    /// `n` values at once, for an aggregate that only counts them.
    addN: ?*const fn ([*]u8, usize) void = null,
    /// Whether a merge may leave what its source holds where it is (`Ctx.stays`).
    shares: bool = false,
};

fn hasAddAll(comptime Op: type) bool {
    return @hasDecl(Op, "addAll") and @TypeOf(Op.addAll) != void;
}

fn foldsExpr(comptime Op: type) bool {
    if (!@hasDecl(Op, "fold_expr") or !Op.fold_expr) return false;
    comptime std.debug.assert(Op.In == Decimal);
    return true;
}

const kinds = std.enums.values(types.TypeKind);

/// Each column kind's lane when read as `In`, indexed by the kind.
fn lanes(comptime In: type) *const [kinds.len]read.Lane {
    const L = struct {
        const of = blk: {
            var t: [kinds.len]read.Lane = undefined;
            for (kinds, &t) |k, *l| l.* = read.lane(In, k);
            break :blk t;
        };
    };
    return &L.of;
}

pub fn make(comptime Op: type) Kernel {
    const K = struct {
        fn st(p: [*]u8) *Op.State {
            return @ptrCast(@alignCast(p));
        }
        fn cst(p: [*]const u8) *const Op.State {
            return @ptrCast(@alignCast(p));
        }
        fn init(p: [*]u8) void {
            st(p).* = .{};
        }

        fn add(p: [*]u8, v: Value, cx: Ctx) anyerror!void {
            if (v.isNull()) return;
            if (Op.In == void) return Op.add(st(p), {}, cx);
            try Op.add(st(p), try read.fromValue(Op.In, v, cx), cx);
        }

        fn fold(p: [*]u8, col: ?column.Column, n: usize, cx: Ctx) anyerror!void {
            const s = st(p);
            if (Op.In == void) return Op.addN(s, if (col) |c| simd.popcountValid(c.validity.bits, n) else n);
            const c = try native(col.?, n, cx);
            const all = c.validity.allSet(n);
            switch (lanes(Op.In)[@intFromEnum(c.ty.kind)]) {
                inline else => |l| if (comptime l == .slow) unreachable else if (comptime read.laneKind(Op.In, l)) |kind| {
                    if (comptime read.Phys(kind)) |S| if (comptime S == Op.In and hasAddAll(Op)) if (all) return Op.addAll(s, read.slice(S, c, n), cx);
                    if (comptime kind != .decimal) return foldLoop(kind, .any, s, c, n, all, cx);
                    if (comptime @hasDecl(Op, "addCells")) if (all and c.data == .d64) {
                        const v = column.decimals(c).narrow;
                        if (Op.addCells(s, @ptrCast(v.cells[0..n]), v.scale, cx)) return;
                    };
                    return switch (read.layoutOf(c)) {
                        inline .wide, .narrow => |lay| foldLoop(kind, lay, s, c, n, all, cx),
                        .any => unreachable,
                    };
                } else unreachable,
            }
        }

        inline fn foldLoop(comptime kind: types.TypeKind, comptime lay: read.Layout, s: *Op.State, c: column.Column, n: usize, all: bool, cx: Ctx) anyerror!void {
            if (all) {
                for (0..n) |i| if (try read.atValidIn(Op.In, kind, lay, c, i, cx)) |x| try Op.add(s, x, cx);
            } else for (0..n) |i| if (try read.atIn(Op.In, kind, lay, c, i, cx)) |x| try Op.add(s, x, cx);
        }

        /// A column of a kind `Op` cannot read directly, cast once to its own.
        fn native(c: column.Column, n: usize, cx: Ctx) !column.Column {
            if (comptime std.mem.indexOfScalar(read.Lane, lanes(Op.In), .slow) == null) return c;
            if (lanes(Op.In)[@intFromEnum(c.ty.kind)] != .slow) return c;
            return read.asNative(Op.In, c, n, cx);
        }

        fn foldRows(tails: []const ?[*]u8, off: usize, col: ?column.Column, rows: Rows) anyerror!void {
            const c = try native(col orelse {
                if (Op.In != void) unreachable;
                for (tails) |t| if (t) |tp| try Op.add(st(tp + off), {}, rows.cx);
                return;
            }, tails.len, rows.cx);
            const all = c.validity.allSet(tails.len);
            switch (lanes(Op.In)[@intFromEnum(c.ty.kind)]) {
                inline else => |l| if (comptime l == .slow) unreachable else if (comptime read.laneKind(Op.In, l)) |kind| {
                    if (comptime kind != .decimal) return foldRowsLoop(kind, .any, tails, off, c, rows, all);
                    if (comptime @hasDecl(Op, "addCell")) if (all and c.data == .d64) {
                        const v = column.decimals(c).narrow;
                        if (Op.cellsAt(v.scale, rows.cx)) return foldCells(tails, off, @ptrCast(v.cells[0..tails.len]));
                    };
                    return switch (read.layoutOf(c)) {
                        inline .wide, .narrow => |lay| foldRowsLoop(kind, lay, tails, off, c, rows, all),
                        .any => unreachable,
                    };
                } else unreachable,
            }
        }

        /// Whole-number cells, each into its row's group.
        fn foldCells(tails: []const ?[*]u8, off: usize, cells: []const i64) void {
            for (tails, cells) |t, x| if (t) |tp| Op.addCell(st(tp + off), x);
        }

        inline fn foldRowsLoop(comptime kind: types.TypeKind, comptime lay: read.Layout, tails: []const ?[*]u8, off: usize, c: column.Column, rows: Rows, all: bool) anyerror!void {
            const needs_alloc = @hasDecl(Op, "needs_alloc") and Op.needs_alloc;
            for (tails, 0..) |t, r| {
                const tp = t orelse continue;
                const cx = if (needs_alloc) rows.at(r) else rows.cx;
                const x = (if (all) try read.atValidIn(Op.In, kind, lay, c, r, cx) else try read.atIn(Op.In, kind, lay, c, r, cx)) orelse continue;
                try Op.add(st(tp + off), x, cx);
            }
        }

        fn foldExpr(p: [*]u8, e: *const ast.Expr, b: Batch, cx: Ctx) anyerror!bool {
            const Sink = struct {
                s: *Op.State,
                cx: Ctx,
                pub inline fn put(self: @This(), _: usize, d: Decimal) eval.EvalError!void {
                    try @call(.always_inline, Op.add, .{ self.s, d, self.cx });
                }
                /// Every row's value at once, whole numbers at `scale`; false when they
                /// are to come one by one.
                pub fn all(self: @This(), cells: []const i64, scale: u8) bool {
                    return if (comptime @hasDecl(Op, "addCells")) Op.addCells(self.s, cells, scale, self.cx) else false;
                }
            };
            return eval.decFold(cx.scratch, e, b, Sink{ .s = st(p), .cx = cx });
        }

        fn foldExprRows(tails: []const ?[*]u8, off: usize, e: *const ast.Expr, b: Batch, rows: Rows) anyerror!bool {
            const needs_alloc = @hasDecl(Op, "needs_alloc") and Op.needs_alloc;
            const Sink = struct {
                tails: []const ?[*]u8,
                off: usize,
                rows: Rows,
                pub inline fn put(self: @This(), r: usize, d: Decimal) eval.EvalError!void {
                    const tp = self.tails[r] orelse return;
                    try @call(.always_inline, Op.add, .{ st(tp + self.off), d, if (needs_alloc) self.rows.at(r) else self.rows.cx });
                }
                pub fn all(self: @This(), cells: []const i64, scale: u8) bool {
                    if (comptime !@hasDecl(Op, "addCell")) return false;
                    if (!Op.cellsAt(scale, self.rows.cx)) return false;
                    foldCells(self.tails, self.off, cells);
                    return true;
                }
            };
            return eval.decFold(rows.cx.scratch, e, b, Sink{ .tails = tails, .off = off, .rows = rows });
        }

        fn addN(p: [*]u8, n: usize) void {
            Op.addN(st(p), n);
        }
        fn merge(d: [*]u8, s: [*]const u8, cx: Ctx) anyerror!void {
            return Op.merge(st(d), cst(s), cx);
        }
        fn finish(p: [*]const u8, cx: Ctx) anyerror!Value {
            return Op.finish(cst(p), cx);
        }
        fn finishAll(tails: []const [*]const u8, off: usize, cx: Ctx, out: *column.Builder) anyerror!void {
            for (tails) |t| try out.append(try Op.finish(cst(t + off), cx));
        }
        fn own(p: [*]u8, cx: Ctx) anyerror!void {
            return Op.own(st(p), cx);
        }
    };
    comptime std.debug.assert(@alignOf(Op.State) <= 8);
    return .{
        .size = std.mem.alignForward(usize, @sizeOf(Op.State), 8),
        .init = K.init,
        .add = K.add,
        .fold = K.fold,
        .foldRows = K.foldRows,
        .merge = K.merge,
        .finish = K.finish,
        .finishAll = K.finishAll,
        .own = if (@hasDecl(Op, "own") and (!@hasDecl(Op, "needs_alloc") or Op.needs_alloc)) K.own else null,
        .foldExpr = if (foldsExpr(Op)) K.foldExpr else null,
        .foldExprRows = if (foldsExpr(Op)) K.foldExprRows else null,
        .addN = if (@hasDecl(Op, "addN") and Op.In == void) K.addN else null,
        .shares = @hasDecl(Op, "shares") and Op.shares,
    };
}

fn kernelOf(comptime Op: type) *const Kernel {
    const S = struct {
        const k = make(Op);
    };
    return &S.k;
}

fn extreme(kind: types.TypeKind) *const Kernel {
    return switch (kind) {
        inline else => |k| if (comptime read.Phys(k)) |T| kernelOf(funcs.Extreme(T)) else kernelOf(funcs.ExtremeValue()),
    };
}

/// An aggregate's kernel and the type its values are read as, from the declared
/// types: the state never changes type when one batch's column does.
pub fn kernelFor(agg: Agg) struct { k: *const Kernel, ty: types.Type } {
    const arg = agg.arg_ty orelse agg.ty;
    const float = types.Type.init(.float);
    const packed_ty = types.Type.init(.bytes);
    return switch (agg.func) {
        .count => .{ .k = kernelOf(funcs.Count), .ty = agg.ty },
        .sum => switch (agg.ty.kind) {
            .decimal => .{ .k = kernelOf(funcs.SumDecimal), .ty = agg.ty },
            .float => .{ .k = kernelOf(funcs.SumFloat), .ty = agg.ty },
            else => .{ .k = kernelOf(funcs.SumInt), .ty = agg.ty },
        },
        .avg => switch (arg.kind) {
            .int => .{ .k = kernelOf(funcs.AvgInt), .ty = arg },
            .decimal => .{ .k = kernelOf(funcs.AvgDecimal), .ty = arg },
            else => .{ .k = kernelOf(funcs.AvgFloat), .ty = float },
        },
        .min, .max => .{ .k = if (agg.ty.unknown) kernelOf(funcs.ExtremeValue()) else extreme(agg.ty.kind), .ty = agg.ty },
        .median, .percentile_cont => .{ .k = kernelOf(funcs.Quantile), .ty = float },
        .count_if => .{ .k = kernelOf(funcs.CountIf), .ty = types.Type.init(.bool) },
        .bool_and => .{ .k = kernelOf(funcs.BoolFold(true)), .ty = types.Type.init(.bool) },
        .bool_or => .{ .k = kernelOf(funcs.BoolFold(false)), .ty = types.Type.init(.bool) },
        .bit_and => .{ .k = kernelOf(funcs.Bits(.@"and")), .ty = types.Type.init(.int) },
        .bit_or => .{ .k = kernelOf(funcs.Bits(.@"or")), .ty = types.Type.init(.int) },
        .bit_xor => .{ .k = kernelOf(funcs.Bits(.xor)), .ty = types.Type.init(.int) },
        .var_samp => if (arg.kind == .int) .{ .k = kernelOf(funcs.Spread(.var_samp, true)), .ty = arg } else .{ .k = kernelOf(funcs.Spread(.var_samp, false)), .ty = float },
        .var_pop => if (arg.kind == .int) .{ .k = kernelOf(funcs.Spread(.var_pop, true)), .ty = arg } else .{ .k = kernelOf(funcs.Spread(.var_pop, false)), .ty = float },
        .stddev_samp => if (arg.kind == .int) .{ .k = kernelOf(funcs.Spread(.stddev_samp, true)), .ty = arg } else .{ .k = kernelOf(funcs.Spread(.stddev_samp, false)), .ty = float },
        .stddev_pop => if (arg.kind == .int) .{ .k = kernelOf(funcs.Spread(.stddev_pop, true)), .ty = arg } else .{ .k = kernelOf(funcs.Spread(.stddev_pop, false)), .ty = float },
        .any_value => .{ .k = kernelOf(funcs.AnyValue), .ty = agg.ty },
        .arg_max => .{ .k = kernelOf(funcs.ArgBest(.gt)), .ty = packed_ty },
        .arg_min => .{ .k = kernelOf(funcs.ArgBest(.lt)), .ty = packed_ty },
        .array_agg => .{ .k = kernelOf(funcs.Collect(funcs.finishList)), .ty = packed_ty },
        .string_agg => .{ .k = kernelOf(funcs.Collect(funcs.finishString)), .ty = packed_ty },
        .percentile_disc => .{ .k = switch (agg.ty.kind) {
            inline else => |k| if (agg.ty.unknown) kernelOf(funcs.Disc(Value)) else if (comptime read.Phys(k)) |T| kernelOf(funcs.Disc(T)) else kernelOf(funcs.Disc(Value)),
        }, .ty = agg.ty },
        .skewness => .{ .k = kernelOf(funcs.Shape(.skewness)), .ty = float },
        .kurtosis => .{ .k = kernelOf(funcs.Shape(.kurtosis)), .ty = float },
        .product => .{ .k = kernelOf(funcs.Product), .ty = float },
        inline .mode, .entropy => |f| .{ .k = switch (arg.kind) {
            inline else => |k| if (arg.unknown) kernelOf(funcs.Tally(Value, f)) else if (comptime read.Phys(k)) |T| kernelOf(funcs.Tally(T, f)) else kernelOf(funcs.Tally(Value, f)),
        }, .ty = arg },
    };
}

/// The fraction and order of a percentile's argument, `__percentile(x, frac, desc)`.
fn percentileOf(arg: ?*const ast.Expr) ?struct { frac: f64, desc: bool } {
    const e = arg orelse return null;
    if (e.* != .call or !std.mem.eql(u8, e.call.name, aggregates.percentile_fn)) return null;
    const f = e.call.args[1];
    const frac: f64 = switch (f.*) {
        .float_lit => |x| x,
        .int_lit => |x| @floatFromInt(x),
        else => return null,
    };
    return .{ .frac = frac, .desc = e.call.args[2].* == .bool_lit and e.call.args[2].bool_lit };
}

/// What a group's record holds and how each aggregate reads it. The merged groups of
/// every partition may share one, on as many lanes, so it lends no memory: `ctx`
/// gives an aggregate its caller's.
pub const Layout = struct {
    kernels: []const *const Kernel,
    ctxs: []const Ctx,
    offs: []const usize,
    size: usize,
    ord: bool,
    /// A record no row has been folded into, in the words `clear` copies.
    empty: []const u64,

    pub fn init(a: std.mem.Allocator, aggs: []const Agg) !Layout {
        const kernels = try a.alloc(*const Kernel, aggs.len);
        const ctxs = try a.alloc(Ctx, aggs.len);
        const offs = try a.alloc(usize, aggs.len);
        var ord = false;
        for (aggs) |agg| ord = ord or agg.distinct;
        var at: usize = if (ord) @sizeOf(u64) else 0;
        for (aggs, kernels, ctxs, offs) |agg, *k, *cx, *o| {
            const kf = kernelFor(agg);
            k.* = kf.k;
            cx.* = .{ .out = agg.ty, .ty = kf.ty, .alloc = undefined, .scratch = undefined, .want = if (agg.func == .max) .gt else .lt };
            if (percentileOf(agg.arg)) |pc| {
                cx.frac = pc.frac;
                cx.desc = pc.desc;
            }
            o.* = at;
            at += kf.k.size;
        }
        const empty = try a.alloc(u64, std.math.divExact(usize, at, @sizeOf(u64)) catch unreachable);
        @memset(empty, 0);
        for (kernels, offs) |k, o| k.init(@as([*]u8, @ptrCast(empty.ptr)) + o);
        return .{ .kernels = kernels, .ctxs = ctxs, .offs = offs, .size = at, .ord = ord, .empty = empty };
    }

    pub fn setOrd(self: Layout, tail: [*]u8, i: usize) void {
        if (self.ord) @as(*u64, @ptrCast(@alignCast(tail))).* = i;
    }

    pub fn ordOf(_: Layout, tail: [*]const u8) usize {
        return @intCast(@as(*const u64, @ptrCast(@alignCast(tail))).*);
    }

    pub fn clear(self: Layout, tail: [*]u8) void {
        for (self.empty, @as([*]u64, @ptrCast(@alignCast(tail)))) |w, *o| o.* = w;
    }

    /// The context of aggregate `j`, `alloc` holding what its groups keep and its
    /// working memory, until the caller gives that an arena of its own.
    pub fn ctx(self: Layout, j: usize, alloc: std.mem.Allocator) Ctx {
        var cx = self.ctxs[j];
        cx.alloc = alloc;
        cx.scratch = alloc;
        return cx;
    }

    pub fn merge(self: Layout, alloc: std.mem.Allocator, dst: [*]u8, src: [*]const u8, j: usize, stays: bool) !void {
        try self.kernels[j].merge(dst + self.offs[j], src + self.offs[j], self.from(j, alloc, stays));
    }

    /// The context of aggregate `j` for a merge from a state that `stays`, or does not.
    pub fn from(self: Layout, j: usize, alloc: std.mem.Allocator, stays: bool) Ctx {
        var cx = self.ctx(j, alloc);
        cx.stays = stays;
        return cx;
    }

    /// Aggregate `j`'s results a record at a time, each of which `scratch` may hold.
    pub fn results(self: Layout, scratch: std.mem.Allocator, j: usize) Results {
        return .{ .k = self.kernels[j], .off = self.offs[j], .cx = self.ctx(j, scratch) };
    }

    pub const Results = struct {
        k: *const Kernel,
        off: usize,
        cx: Ctx,

        pub inline fn of(self: *const Results, tail: [*]const u8) !Value {
            return self.k.finish(tail + self.off, self.cx);
        }
    };

    /// Aggregate `j`'s result for every record of `tails`, in order, into `out`;
    /// `scratch` lives as long as what `out` builds.
    pub fn finishAll(self: Layout, scratch: std.mem.Allocator, tails: []const [*]const u8, j: usize, out: *column.Builder) !void {
        return self.kernels[j].finishAll(tails, self.offs[j], self.ctx(j, scratch), out);
    }
};
