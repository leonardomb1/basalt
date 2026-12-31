//! The vectorized evaluator: an expression over a whole batch at once, as typed
//! column kernels. What a kernel cannot take (an error in a branch not taken, a
//! function with no vector form) falls back to the row evaluator for that node.

const Batch = @import("../batch.zig").Batch;
const Decimal = @import("../value.zig").Decimal;
const EvalError = @import("../eval.zig").EvalError;
const Type = @import("../../lang/types.zig").Type;
const Value = @import("../value.zig").Value;
const decimal = @import("../../base/decimal.zig");
const decimal_ops = @import("../decimal_ops.zig");
const asDecimal = decimal_ops.asDecimal;
const ast = @import("../../lang/ast.zig");
const cast = @import("cast.zig");
const cmpResult = @import("row.zig").cmpResult;
const column = @import("../column.zig");
const nested_json = @import("../nested.zig");
const decimalArithType = @import("../decimal_ops.zig").decimalArithType;
const decimalOp = @import("../decimal_ops.zig").decimalOp;
const evalRow = @import("row.zig").evalRow;
const fieldColumn = @import("support.zig").fieldColumn;
const support = @import("support.zig");
const forgetFailure = @import("support.zig").forgetFailure;
const rescaleTo = @import("../../base/decimal.zig").rescaleTo;
const addAtScale = @import("../decimal_ops.zig").addAtScale;
const cmpBound = @import("../decimal_ops.zig").cmpBound;
const intOp = @import("row.zig").intOp;
const lookupBuiltin = @import("functions.zig").lookupBuiltin;
const max_digits = @import("../../base/decimal.zig").max_digits;
const floatord = @import("../floatord.zig");
const parseDateText = @import("time.zig").parseDateText;
const parseTimestampText = @import("time.zig").parseTimestampText;
const parseIsoTime = @import("time.zig").parseIsoTime;
const std = @import("std");
const types = @import("../../lang/types.zig");
const TypeCtx = @import("../eval.zig").TypeCtx;
const compareValues = @import("support.zig").compareValues;
const evalLit = @import("testing_util.zig").evalLit;
const parser = @import("../../lang/sql_parser.zig");
const vectorized = @import("fn_vec.zig").vectorized;

/// `expr` over `batch`, vectorized where it can be. A value error the vector form
/// raises is rechecked row by row, the reference: the vector form evaluates every
/// branch and side, so the failing value may sit where no row's result reads it.
pub fn evalColumn(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch, out_ty: Type) EvalError!column.Column {
    forgetFailure();
    const v = evalVec(arena, expr, batch) catch |e| switch (e) {
        error.Unsupported => return evalColumnRowwise(arena, expr, batch, out_ty),
        error.CastFailed, error.DivByZero, error.IntOverflow, error.PatternTooComplex, error.InvalidJson => {
            forgetFailure();
            return evalColumnRowwise(arena, expr, batch, out_ty);
        },
        error.TypeMismatch => return error.TypeMismatch,
        error.OutOfMemory => return error.OutOfMemory,
    };
    return switch (v) {
        .col => |c| if (numericDrift(c.ty, out_ty))
            rebuildAs(arena, c, out_ty)
        else if (nullsOfAnother(c, out_ty))
            broadcastScalar(arena, .null, out_ty, c.len)
        else
            c,
        .scalar => |s| broadcastScalar(arena, s, out_ty, batch.len),
    };
}

/// Whether a column's numeric kind differs from the one its expression types as:
/// `coalesce(f, 0.5)` over a FLOAT `f` that is null all batch holds decimals.
fn numericDrift(have: Type, want: Type) bool {
    return !want.unknown and have.kind != want.kind and have.kind.isNumeric() and want.kind.isNumeric();
}

/// Whether a column holds nulls alone, under another kind than its expression types as:
/// `least(k * 2, k)` over a `k` of a file with no rows, whose type no value told.
fn nullsOfAnother(c: Column, want: Type) bool {
    if (want.unknown or c.ty.kind == want.kind) return false;
    for (0..c.len) |i| if (c.validity.get(i)) return false;
    return true;
}

fn rebuildAs(arena: std.mem.Allocator, c: Column, ty: Type) EvalError!Column {
    var b = column.Builder.init(arena, ty);
    for (0..c.len) |i| try b.append(c.getValue(i));
    return b.finish();
}

pub fn evalColumnRowwise(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch, out_ty: Type) EvalError!column.Column {
    var ty = out_ty;
    if (ty.unknown) ty = Type.init(.string).asNullable();
    var b = column.Builder.init(arena, ty);
    var i: usize = 0;
    while (i < batch.len) : (i += 1) {
        try b.append(try evalRow(arena, expr, batch, i));
    }
    return b.finish();
}

const Column = column.Column;

pub const Bitmap = column.Bitmap;

pub const VecError = error{ Unsupported, CastFailed, DivByZero, TypeMismatch, IntOverflow, PatternTooComplex, InvalidJson, OutOfMemory };

pub const Vec = union(enum) {
    col: Column,
    scalar: Value,
};

pub const Num = union(enum) {
    icol: struct { d: []const i64, v: Bitmap },
    fcol: struct { d: []const f64, v: Bitmap },
    iscalar: i64,
    fscalar: f64,
};

pub const Str = union(enum) {
    col: struct { d: column.Bytes, v: Bitmap },
    scalar: []const u8,
};

const BoolOp = union(enum) {
    col: struct { d: []const bool, v: Bitmap },
    scalar: ?bool,
};

pub fn evalVec(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch) VecError!Vec {
    return evalVecNode(arena, expr, batch) catch |e| switch (e) {
        error.Unsupported => rowwiseVec(arena, expr, batch),
        else => e,
    };
}

pub fn evalVecNode(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch) VecError!Vec {
    switch (expr.*) {
        .null_lit => return .{ .scalar = .null },
        .bool_lit => |b| return .{ .scalar = .{ .bool = b } },
        .int_lit => |i| return .{ .scalar = .{ .int = i } },
        .float_lit => |f| return .{ .scalar = .{ .float = f } },
        .dec_lit => |d| return .{ .scalar = .{ .decimal = .{ .unscaled = d.unscaled, .scale = d.scale } } },
        .str_lit => |s| return .{ .scalar = .{ .string = s } },
        .field => |q| {
            const c = fieldColumn(batch, q) orelse return error.TypeMismatch;
            return .{ .col = if (c.codes_only) try column.spell(arena, c) else c };
        },
        .unary => |u| return unaryVec(arena, u, batch),
        .is_null => |n| return isNullVec(arena, n, batch),
        .binary => |b| return binaryVec(arena, b, batch),
        .cast => |c| return castVec(arena, c, batch),
        .index => |x| return indexVec(arena, x, batch),
        .cond => |c| return condVec(arena, c, batch),
        .call => |c| return callVec(arena, c, batch),
        .match => |m| return matchVec(arena, m, batch),
        .let_in, .lambda, .lambda_var => return error.Unsupported,
    }
}

/// Row-wise evaluation of one node as a column, typed by widening every non-null
/// value's type (the first value's alone made the answer depend on where a batch
/// began). Kinds with no common type decline. `unify` is idempotent, so a value
/// typed as the one before it skips it.
fn rowwiseVec(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch) VecError!Vec {
    const n = batch.len;
    const vals = try arena.alloc(Value, n);
    var ty: ?Type = null;
    var last: ?Type = null;
    for (vals, 0..) |*v, i| {
        v.* = evalRow(arena, expr, batch, i) catch return error.Unsupported;
        const vt: Type = switch (v.*) {
            .null => continue,
            .bool => Type.init(.bool),
            .int => Type.init(.int),
            .float => Type.init(.float),
            .string => Type.init(.string),
            .bytes => Type.init(.bytes),
            .date => Type.init(.date),
            .time => Type.init(.time),
            .timestamp => Type.init(.timestamp),
            .decimal => |d| Type.decimal(0, d.scale),
            .nested => |r| r.node.ty,
        };
        if (last) |l| if (l.kind == vt.kind and l.scale == vt.scale) continue;
        last = vt;
        ty = if (ty) |t| Type.unify(t, vt) orelse return error.Unsupported else vt;
    }
    const t = ty orelse return .{ .scalar = .null };
    var b = column.Builder.init(arena, t.asNullable());
    for (vals) |v| try b.append(v);
    return .{ .col = try b.finish() };
}

/// CASE, both forms: each arm's condition becomes a row mask, folded back to
/// front over the default so an earlier arm's rows override a later one's. An arm
/// no row of the batch reaches, the default too, is not computed (`untaken`).
fn matchVec(arena: std.mem.Allocator, m: ast.Match, batch: Batch) VecError!Vec {
    const n = batch.len;
    const takes = try arena.alloc([]bool, m.arms.len);
    var narms: usize = 0;
    var default: ?*const ast.Expr = null;
    for (m.arms) |arm| {
        if (arm.is_default) {
            default = arm.value;
            break;
        }
        const take = try arena.alloc(bool, n);
        @memset(take, false);
        if (m.subject) |se| {
            for (arm.pats) |p| {
                var same = ast.Expr{ .binary = .{ .op = .eq, .l = se, .r = p } };
                try orInto(take, try evalVec(arena, &same, batch));
            }
        } else {
            try orInto(take, try evalVec(arena, arm.guard.?, batch));
        }
        takes[narms] = take;
        narms += 1;
    }
    const claimed = try arena.alloc(bool, n);
    @memset(claimed, false);
    const reached = try arena.alloc(bool, narms);
    for (takes[0..narms], reached) |t, *r| {
        r.* = n == 0;
        for (t, claimed) |x, *c| {
            if (x and !c.*) {
                c.* = true;
                r.* = true;
            }
        }
    }
    var acc: Vec = .{ .scalar = .null };
    if (default) |d| acc = try branchVec(arena, d, batch, n == 0 or std.mem.indexOfScalar(bool, claimed, false) != null);
    var i = narms;
    while (i > 0) {
        i -= 1;
        acc = try pickVec(arena, takes[i], try branchVec(arena, m.arms[i].value, batch, reached[i]), acc);
    }
    return acc;
}

/// A CASE or IF branch over `batch` when some row takes it; else a column of nulls of
/// its type, from the batch's schema, or from the branch over no rows where the
/// schema cannot type it: an IPv6 decoder under `CASE WHEN length(h) = 8` is neither
/// compiled nor run on a batch of IPv4 rows, yet the branches' types still have to
/// agree as when every one is computed.
fn branchVec(arena: std.mem.Allocator, e: *const ast.Expr, batch: Batch, reached: bool) VecError!Vec {
    if (reached) return evalVecLazy(arena, e, batch);
    var tc = TypeCtx{ .schema = batch.schema.*, .arena = arena };
    const known: ?Type = if (tc.typeOf(e)) |t| (if (t.unknown) null else t) else |_| null;
    if (known) |t| return .{ .col = try broadcastScalar(arena, .null, t.asNullable(), batch.len) };
    const v = try evalVecLazy(arena, e, try batch.slice(arena, 0, 0));
    return if (v == .col) .{ .col = try broadcastScalar(arena, .null, v.col.ty.asNullable(), batch.len) } else v;
}

fn orInto(take: []bool, c: Vec) VecError!void {
    switch (c) {
        .scalar => |s| if (s == .bool and s.bool) {
            @memset(take, true);
        } else if (s != .bool and s != .null) return error.Unsupported,
        .col => |cc| {
            if (cc.ty.kind != .bool) return error.Unsupported;
            for (take, 0..) |*x, i| x.* = x.* or (cc.validity.get(i) and cc.data.b[i]);
        },
    }
}

/// What `e` is over the rows its condition holds for, when it is NULL over all others:
/// `IF(c, x, NULL)`, or a CASE of one condition and no ELSE.
pub const Guarded = struct {
    cond: *const ast.Expr,
    value: *const ast.Expr,

    pub fn of(e: *const ast.Expr) ?Guarded {
        switch (e.*) {
            .cond => |c| return if (c.els.* == .null_lit) .{ .cond = c.cond, .value = c.then } else null,
            .match => |m| {
                if (m.subject != null or m.arms.len == 0 or m.arms.len > 2 or m.arms[0].is_default) return null;
                if (m.arms.len == 2 and !(m.arms[1].is_default and m.arms[1].value.* == .null_lit)) return null;
                return .{ .cond = m.arms[0].guard.?, .value = m.arms[0].value };
            },
            else => return null,
        }
    }

    /// The rows of `batch` the condition holds for; null where it fails or is no BOOL,
    /// which is for the whole expression to report.
    pub fn rows(self: Guarded, arena: std.mem.Allocator, batch: Batch) error{OutOfMemory}!?[]const bool {
        const v = evalVec(arena, self.cond, batch) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else null;
        if (v == .col and v.col.ty.kind == .bool and v.col.validity.allSet(batch.len)) return v.col.data.b[0..batch.len];
        const take = try arena.alloc(bool, batch.len);
        @memset(take, false);
        orInto(take, v) catch return null;
        return take;
    }
};

/// Per row, `t` where `take[i]` else `e`. A null scalar on either side is an
/// all-null column of the other's type, so `IF(c, x, NULL)` stays vectorized.
pub fn pickVec(arena: std.mem.Allocator, take: []const bool, t: Vec, e: Vec) VecError!Vec {
    const n = take.len;
    const tn = t == .scalar and t.scalar.isNull();
    const en = e == .scalar and e.scalar.isNull();
    if (tn and en) return .{ .scalar = .null };
    const tc = if (tn) null else (try realize(arena, t, n)) orelse return error.Unsupported;
    const ec = if (en) null else (try realize(arena, e, n)) orelse return error.Unsupported;
    const tcol = tc orelse try broadcastScalar(arena, .null, ec.?.ty.asNullable(), n);
    const ecol = ec orelse try broadcastScalar(arena, .null, tc.?.ty.asNullable(), n);
    if (tcol.ty.kind != ecol.ty.kind) return error.Unsupported;
    return mergeCols(arena, take, tcol, ecol);
}

pub fn strArg(arena: std.mem.Allocator, e: *const ast.Expr, batch: Batch) VecError!Str {
    const v = try evalVec(arena, e, batch);
    return asStr(v) orelse error.Unsupported;
}

fn callVec(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
    const b = lookupBuiltin(c.name) orelse return error.Unsupported;
    const f = b.vec_fn orelse return error.Unsupported;
    return f(arena, c, batch);
}

fn unaryVec(arena: std.mem.Allocator, u: ast.Expr.Unary, batch: Batch) VecError!Vec {
    const v = try evalVec(arena, u.e, batch);
    switch (u.op) {
        .neg => switch (v) {
            .scalar => |s| return .{ .scalar = switch (s) {
                .null => .null,
                .int => |x| .{ .int = std.math.negate(x) catch return error.IntOverflow },
                .float => |x| .{ .float = -x },
                .decimal => |d| .{ .decimal = decimal.negate(d) },
                else => return error.Unsupported,
            } },
            .col => |c| {
                const n = c.len;
                switch (c.ty.kind) {
                    .int => {
                        const out = try arena.alloc(i64, n);
                        for (c.data.i64, 0..) |x, i| {
                            out[i] = if (c.validity.get(i)) std.math.negate(x) catch return error.IntOverflow else 0;
                        }
                        return mkCol(c.ty, n, c.validity, .{ .i64 = out });
                    },
                    .float => {
                        const out = try arena.alloc(f64, n);
                        for (c.data.f64, 0..) |x, i| out[i] = -x;
                        return mkCol(c.ty, n, c.validity, .{ .f64 = out });
                    },
                    else => return error.Unsupported,
                }
            },
        },
        .not => switch (v) {
            .scalar => |s| return .{ .scalar = switch (s) {
                .null => .null,
                .bool => |x| .{ .bool = !x },
                else => return error.Unsupported,
            } },
            .col => |c| {
                if (c.ty.kind != .bool) return error.Unsupported;
                const n = c.len;
                const out = try arena.alloc(bool, n);
                for (c.data.b, 0..) |x, i| out[i] = !x;
                return mkCol(c.ty, n, c.validity, .{ .b = out });
            },
        },
        .bit_not => return error.Unsupported,
    }
}

fn isNullVec(arena: std.mem.Allocator, n: ast.Expr.IsNull, batch: Batch) VecError!Vec {
    if (n.kind == .is_empty) return error.Unsupported;
    const v = try evalVec(arena, n.e, batch);
    switch (v) {
        .scalar => |s| {
            const r = s.isNull();
            return .{ .scalar = .{ .bool = if (n.negated) !r else r } };
        },
        .col => |c| {
            const rows = c.len;
            const out = try arena.alloc(bool, rows);
            var i: usize = 0;
            while (i < rows) : (i += 1) {
                const isn = !c.validity.get(i);
                out[i] = if (n.negated) !isn else isn;
            }
            const bm = try Bitmap.initFull(arena, rows);
            return mkCol(Type.init(.bool), rows, bm, .{ .b = out });
        },
    }
}

/// Bitwise ops are refused here and run row-wise. A date column against an ISO
/// literal is tried as a temporal comparison before the string path.
fn binaryVec(arena: std.mem.Allocator, b: ast.Expr.Binary, batch: Batch) VecError!Vec {
    switch (b.op) {
        .@"and" => return boolOpVec(arena, b.op, b.l, b.r, batch),
        .@"or" => {
            if (try inListVec(arena, b, batch)) |v| return v;
            return boolOpVec(arena, b.op, b.l, b.r, batch);
        },
        .bit_and, .bit_or, .bit_xor, .shl, .shr, .distinct, .not_distinct => return error.Unsupported,
        .add, .sub, .mul, .div, .mod => {
            const l = try evalVec(arena, b.l, batch);
            const r = try evalVec(arena, b.r, batch);
            if (scalarNull(l) or scalarNull(r)) return .{ .scalar = .null };
            if (b.op == .sub and temporalKind(l) == .date and temporalKind(r) == .date) {
                const tp = (try temporalPair(arena, l, r, batch.len)).?;
                return numOpVec(arena, .sub, tp[0], tp[1], batch.len);
            }
            if (try decOpVec(arena, b.op, l, r, batch.len)) |v| return v;
            const ln = (try asNum(arena, l, batch.len)) orelse return error.Unsupported;
            const rn = (try asNum(arena, r, batch.len)) orelse return error.Unsupported;
            return numOpVec(arena, b.op, ln, rn, batch.len);
        },
        .eq, .ne, .lt, .le, .gt, .ge => {
            if (try decOpCmpVec(arena, b, batch)) |v| return v;
            const l = try evalVec(arena, b.l, batch);
            const r = try evalVec(arena, b.r, batch);
            return compareVecs(arena, b.op, l, r, batch.len);
        },
    }
}

/// `l op r` over evaluated operands, for a comparison `op`.
pub fn compareVecs(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!Vec {
    if (scalarNull(l) or scalarNull(r)) return .{ .scalar = .null };
    if (try intDecCmpVec(arena, op, l, r, n)) |v| return v;
    if (try decColCmpVec(arena, op, l, r, n)) |v| return v;
    if (try decCmpVec(arena, op, l, r, n)) |v| return v;
    if (try asNum(arena, l, n)) |ln| {
        if (try asNum(arena, r, n)) |rn| return numOpVec(arena, op, ln, rn, n);
    }
    if (try dateCmpVec(arena, op, l, r, n)) |v| return v;
    if (try temporalPair(arena, l, r, n)) |tp| {
        return numOpVec(arena, op, tp[0], tp[1], n);
    }
    if (try dictCmpVec(arena, op, l, r, n)) |v| return v;
    if (asStr(l)) |ls| {
        if (asStr(r)) |rs| return cmpStrVec(arena, op, ls, rs, n);
    }
    return error.Unsupported;
}

fn numOpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Num, r: Num, n: usize) VecError!Vec {
    return if (isIntNum(l) and isIntNum(r)) numOpVecT(i64, arena, op, l, r, n) else numOpVecT(f64, arena, op, l, r, n);
}

/// One operand of a lane kernel: a column's values (an INT column widened once for
/// the float lane) or one value for every row.
fn Lane(comptime T: type) type {
    return union(enum) { col: []const T, one: T };
}

fn laneOf(comptime T: type, arena: std.mem.Allocator, x: Num, n: usize) VecError!Lane(T) {
    return switch (x) {
        .icol => |c| if (T == i64) .{ .col = c.d } else blk: {
            const out = try arena.alloc(f64, n);
            for (out, c.d[0..n]) |*o, v| o.* = @floatFromInt(v);
            break :blk .{ .col = out };
        },
        .fcol => |c| if (T == f64) .{ .col = c.d } else unreachable,
        .iscalar, .fscalar => .{ .one = numAt(T, x, 0) },
    };
}

inline fn laneVal(comptime T: type, x: Lane(T), i: usize) T {
    return switch (x) {
        .col => |c| c[i],
        .one => |v| v,
    };
}

fn numValidity(x: Num) ?Bitmap {
    return switch (x) {
        .icol => |c| c.v,
        .fcol => |c| c.v,
        else => null,
    };
}

/// `op` elementwise over operands widened to comptime `T`, the operands' validity
/// adopted as the result's. A comparison or a float `+ - *` cannot fail, so it
/// runs every row and has its null slots zeroed after; any other op skips null
/// rows, so only a valid row raises.
fn numOpVecT(comptime T: type, arena: std.mem.Allocator, op: ast.BinOp, l: Num, r: Num, n: usize) VecError!Vec {
    const bm = try Bitmap.initFull(arena, n);
    for ([_]?Bitmap{ numValidity(l), numValidity(r) }) |v| if (v) |src| for (bm.bits, src.bits[0..bm.bits.len]) |*o, x| {
        o.* &= x;
    };
    const a = try laneOf(T, arena, l, n);
    const b = try laneOf(T, arena, r, n);
    switch (op) {
        .eq, .ne, .lt, .le, .gt, .ge => {
            var f = try Filled(bool).masked(arena, n, bm);
            cmpLanes(T, op, f.d, a, b);
            return f.finish(Type.init(.bool));
        },
        inline .add, .sub, .mul, .div, .mod => |cop| {
            var f = try Filled(T).masked(arena, n, bm);
            const total = T == f64 and (cop == .add or cop == .sub or cop == .mul);
            if (total or !f.any) {
                try zipLanes(T, cop, f.d, a, b);
            } else for (f.d, 0..) |*o, i| {
                if (bm.get(i)) o.* = try applyOp(T, cop, laneVal(T, a, i), laneVal(T, b, i));
            }
            return f.finish(Type.init(if (T == i64) .int else .float));
        },
        else => unreachable,
    }
}

/// Comparison `op` over two lanes, mirrored so a constant is on the right and two
/// columns meet under `=`, `<>`, `>` or `>=` only, which halves the loops.
fn cmpLanes(comptime T: type, op: ast.BinOp, out: []bool, a: Lane(T), b: Lane(T)) void {
    const flip = (a == .one and b == .col) or (a == .col and b == .col and (op == .lt or op == .le));
    const x = if (flip) b else a;
    const y = if (flip) a else b;
    const mop: ast.BinOp = if (!flip) op else switch (op) {
        .lt => .gt,
        .le => .ge,
        .gt => .lt,
        .ge => .le,
        else => op,
    };
    switch (mop) {
        inline .eq, .ne, .lt, .le, .gt, .ge => |cop| zipLanes(T, cop, out, x, y) catch unreachable,
        else => unreachable,
    }
}

/// `op` over every row of two lanes, one loop per operand shape so each compiles
/// to a plain vectorizable loop. A comparison never sees the shapes `cmpLanes`
/// mirrors away.
fn zipLanes(comptime T: type, comptime op: ast.BinOp, out: []OpOut(T, op), a: Lane(T), b: Lane(T)) VecError!void {
    const cmp = OpOut(T, op) == bool;
    switch (a) {
        .col => |x| switch (b) {
            .col => |y| if (cmp and (op == .lt or op == .le)) unreachable else for (out, x[0..out.len], y[0..out.len]) |*o, p, q| {
                o.* = try applyOp(T, op, p, q);
            },
            .one => |q| for (out, x[0..out.len]) |*o, p| {
                o.* = try applyOp(T, op, p, q);
            },
        },
        .one => |p| switch (b) {
            .col => |y| if (cmp) unreachable else for (out, y[0..out.len]) |*o, q| {
                o.* = try applyOp(T, op, p, q);
            },
            .one => |q| if (out.len > 0) @memset(out, try applyOp(T, op, p, q)),
        },
    }
}

/// A date compared with a date, each a null-free column or one value (a date
/// literal or text that reads as one), on the stored days: no widening to i64.
/// Null when the operands are not that shape.
fn dateCmpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!?Vec {
    if (l != .col and r != .col) return null;
    const ls = dateSide(l, n) orelse return null;
    const rs = dateSide(r, n) orelse return null;
    switch (op) {
        .eq, .ne, .lt, .le, .gt, .ge => {},
        else => return null,
    }
    const out = try arena.alloc(bool, n);
    cmpLanes(i32, op, out, ls, rs);
    return mkCol(Type.init(.bool), n, try Bitmap.initFull(arena, n), .{ .b = out });
}

fn dateSide(v: Vec, n: usize) ?Lane(i32) {
    return switch (v) {
        .col => |c| if (c.ty.kind == .date and c.validity.allSet(n)) .{ .col = c.data.i32 } else null,
        .scalar => |x| switch (x) {
            .date => |d| .{ .one = d },
            .string => |t| if (parseDateText(t)) |d| (if (std.math.cast(i32, d)) |v32| Lane(i32){ .one = v32 } else null) else null,
            else => null,
        },
    };
}

fn OpOut(comptime T: type, comptime op: ast.BinOp) type {
    return switch (op) {
        .eq, .ne, .lt, .le, .gt, .ge => bool,
        else => T,
    };
}

/// Div/mod raise on a zero divisor and int add/sub/mul on overflow.
inline fn applyOp(comptime T: type, comptime op: ast.BinOp, a: T, d: T) VecError!OpOut(T, op) {
    return switch (op) {
        .add => if (T == i64) intOp(op, a, d) else a + d,
        .sub => if (T == i64) intOp(op, a, d) else a - d,
        .mul => if (T == i64) intOp(op, a, d) else a * d,
        .div => if (T == i64) intOp(op, a, d) else if (d == 0) error.DivByZero else a / d,
        .mod => if (T == i64) intOp(op, a, d) else if (d == 0) error.DivByZero else @rem(a, d),
        .eq, .ne, .lt, .le, .gt, .ge => cmpLane(T, op, a, d),
        else => unreachable,
    };
}

/// A comparison without branches. f64 follows `floatord`'s total order, where NaN
/// equals NaN and sorts above every number, so the lanes vectorize.
inline fn cmpLane(comptime T: type, comptime op: ast.BinOp, a: T, d: T) bool {
    if (T != f64) return switch (op) {
        .eq => a == d,
        .ne => a != d,
        .lt => a < d,
        .le => a <= d,
        .gt => a > d,
        .ge => a >= d,
        else => unreachable,
    };
    const eq = floatord.eqF64(a, d);
    const lt = floatord.ltF64(a, d);
    const gt = floatord.ltF64(d, a);
    return switch (op) {
        .eq => eq,
        .ne => !eq,
        .lt => lt,
        .le => !gt,
        .gt => gt,
        .ge => !lt,
        else => unreachable,
    };
}

/// A dictionary column against a string literal: each entry compared once and the
/// answer gathered through the codes. Null when the operands are not that shape.
fn dictCmpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!?Vec {
    const col, const lit, const flip = blk: {
        if (l == .col and r == .scalar) if (l.col.dict != null and r.scalar == .string) break :blk .{ l.col, r.scalar.string, false };
        if (r == .col and l == .scalar) if (r.col.dict != null and l.scalar == .string) break :blk .{ r.col, l.scalar.string, true };
        return null;
    };
    const d = col.dict.?;
    if (d.values.len == 0) return null;
    const per = try arena.alloc(bool, d.values.len);
    for (d.values, per) |v, *o| o.* = cmpResult(op, if (flip) std.mem.order(u8, lit, v) else std.mem.order(u8, v, lit));
    var f = try Filled(bool).masked(arena, n, try copyBits(arena, col.validity, n));
    for (f.d, d.codes[0..n]) |*o, c| o.* = per[c];
    return f.finish(Type.init(.bool));
}

fn cmpStrVec(arena: std.mem.Allocator, op: ast.BinOp, l: Str, r: Str, n: usize) VecError!Vec {
    var f = try Filled(bool).init(arena, n);
    for (0..n) |i| {
        const ls = strAt(l, i) orelse {
            f.setNull(i);
            continue;
        };
        const rs = strAt(r, i) orelse {
            f.setNull(i);
            continue;
        };
        f.d[i] = cmpResult(op, std.mem.order(u8, ls, rs));
    }
    return f.finish(Type.init(.bool));
}

/// Evaluates a subexpression the row evaluator might never need (an untaken
/// branch, a short-circuited side), demoting a value-dependent error to Unsupported.
fn evalVecLazy(arena: std.mem.Allocator, e: *const ast.Expr, batch: Batch) VecError!Vec {
    return evalVec(arena, e, batch) catch |err| switch (err) {
        error.DivByZero, error.CastFailed, error.IntOverflow, error.PatternTooComplex, error.InvalidJson => error.Unsupported,
        else => err,
    };
}

fn boolOpVec(arena: std.mem.Allocator, op: ast.BinOp, le: *const ast.Expr, re: *const ast.Expr, batch: Batch) VecError!Vec {
    const lv = try evalVecLazy(arena, le, batch);
    const rv = try evalVecLazy(arena, re, batch);
    const l = asBool(lv) orelse return error.Unsupported;
    const r = asBool(rv) orelse return error.Unsupported;
    return boolCombine(arena, op, l, r, batch.len);
}

/// `l op r` for AND or OR over evaluated sides, in three-valued logic.
fn boolCombine(arena: std.mem.Allocator, op: ast.BinOp, l: BoolOp, r: BoolOp, n: usize) VecError!Vec {
    if (l == .col and r == .col and l.col.v.allSet(n) and r.col.v.allSet(n)) {
        const out = try arena.alloc(bool, n);
        if (op == .@"and") {
            for (out, l.col.d[0..n], r.col.d[0..n]) |*o, x, y| o.* = x and y;
        } else for (out, l.col.d[0..n], r.col.d[0..n]) |*o, x, y| o.* = x or y;
        return mkCol(Type.init(.bool), n, try Bitmap.initFull(arena, n), .{ .b = out });
    }
    const out = try arena.alloc(bool, n);
    var bm = try Bitmap.initFull(arena, n);
    var any: bool = false;
    var i: usize = 0;
    while (i < n) : (i += 1) {
        const lk = boolKnown(l, i);
        const lval = boolVal(l, i);
        const rk = boolKnown(r, i);
        const rval = boolVal(r, i);
        var res: ?bool = null;
        if (op == .@"and") {
            if ((lk and !lval) or (rk and !rval)) {
                res = false;
            } else if (lk and lval and rk and rval) {
                res = true;
            }
        } else {
            if ((lk and lval) or (rk and rval)) {
                res = true;
            } else if (lk and !lval and rk and !rval) {
                res = false;
            }
        }
        if (res) |b| {
            out[i] = b;
        } else {
            out[i] = false;
            bm.setValid(i, false);
            any = true;
        }
    }
    return mkCol(Type.init(.bool).withNull(any), n, bm, .{ .b = out });
}

/// An `x IN (a, b, c, ...)` the parser wrote as an OR of `x = a`, `x = b`, ... over
/// one `x` (shared, or copied alike by a rewrite): `x` evaluated once, each constant compared against it, the
/// results ORed. Evaluating the chain as written computed `x` once per element (a
/// `substr` seven times a row for TPC-H Q22's country codes). Null when the OR is
/// not such a chain, or an element is not a constant, or `x` is a decimal
/// expression, whose comparison against a number has its own exact path.
fn inListVec(arena: std.mem.Allocator, b: ast.Expr.Binary, batch: Batch) VecError!?Vec {
    var leaves = std.array_list.Managed(*const ast.Expr).init(arena);
    var todo = std.array_list.Managed(*const ast.Expr).init(arena);
    try todo.append(b.l);
    try todo.append(b.r);
    while (todo.pop()) |e| {
        if (e.* != .binary) return null;
        switch (e.binary.op) {
            .@"or" => {
                try todo.append(e.binary.l);
                try todo.append(e.binary.r);
            },
            .eq => try leaves.append(e),
            else => return null,
        }
    }
    if (leaves.items.len < 3) return null;
    const x = leaves.items[0].binary.l;
    for (leaves.items) |e| if (e.binary.l != x and !ast.sameShape(ast.Expr, e.binary.l.*, x.*)) return null;
    if (x.* == .binary) switch (x.binary.op) {
        .add, .sub, .mul, .mod => return null,
        else => {},
    };
    const xv = try evalVecLazy(arena, x, batch);
    var acc: ?Vec = null;
    var i = leaves.items.len;
    while (i > 0) {
        i -= 1;
        const rv = try evalVecLazy(arena, leaves.items[i].binary.r, batch);
        if (rv != .scalar) return null;
        const one = try compareVecs(arena, .eq, xv, rv, batch.len);
        const ob = asBool(one) orelse return error.Unsupported;
        acc = if (acc) |prev| try boolCombine(arena, .@"or", asBool(prev).?, ob, batch.len) else one;
    }
    return acc.?;
}

/// `try_cast` and any value that does not convert go to the row-wise path, which
/// yields per-row nulls or stops at the failing row and names it.
fn castVec(arena: std.mem.Allocator, c: ast.Expr.Cast, batch: Batch) VecError!Vec {
    if (c.safe) return error.Unsupported;
    const v = try evalVec(arena, c.e, batch);
    const out: VecError!Vec = switch (v) {
        .scalar => |s| if (s.isNull()) v else if (cast.castValueTyped(arena, s, c.ty)) |r| .{ .scalar = r } else |e| e,
        .col => |col| castColVec(arena, col, c.ty, batch.len),
    };
    return out catch |e| switch (e) {
        error.CastFailed, error.IntOverflow => error.Unsupported,
        else => e,
    };
}

/// The casts a column takes here, every pair `castElem` converts; any other goes
/// to the row path.
const vec_casts = blk: {
    const kinds = [_]types.TypeKind{ .bool, .int, .float, .decimal, .string, .date, .time, .timestamp };
    var pairs: []const [2]types.TypeKind = &.{};
    for (kinds) |f| for (kinds) |t| if (cast.hasElemCast(f, t)) {
        pairs = pairs ++ .{.{ f, t }};
    };
    break :blk pairs;
};

fn castColVec(arena: std.mem.Allocator, col: Column, ty: Type, n: usize) VecError!Vec {
    if (col.ty.kind == ty.kind and ty.kind != .decimal and !ty.isNested()) return .{ .col = col };
    if (ty.isNested()) return nestedCast(arena, col, ty);
    inline for (vec_casts) |p| if (col.ty.kind == p[0] and ty.kind == p[1]) return switch (p[0]) {
        .string => castColWith(p[0], p[1], arena, col.data.bytes, col, ty, n),
        .decimal => switch (column.decimals(col)) {
            inline else => |xs| castColWith(p[0], p[1], arena, xs, col, ty, n),
        },
        else => castColWith(p[0], p[1], arena, column.fixedOf(comptime column.storageOf(p[0]), col.data), col, ty, n),
    };
    return error.Unsupported;
}

/// `e[key]` over a column: a struct's field by its constant name is the child
/// column itself; a list's element or a map's value one gather of the child by
/// the row each row picks, a row that picks none (past the end, no such key, a
/// null list or key) null. A nested element is copied row by row instead, so a
/// row that picks none is a null whose own children are null too.
fn indexVec(arena: std.mem.Allocator, x: ast.Expr.Index, batch: Batch) VecError!Vec {
    const base = switch (try evalVec(arena, x.e, batch)) {
        .col => |c| c,
        .scalar => return error.Unsupported,
    };
    if (base.data != .nested) return error.Unsupported;
    const nd = base.data.nested;
    const n = base.len;
    switch (nd.body) {
        .fields => |fs| {
            if (x.key.* != .str_lit) return error.Unsupported;
            for (nd.ty.fields orelse &.{}, fs) |f, c| if (std.mem.eql(u8, f.name, x.key.str_lit)) return .{ .col = c };
            return error.Unsupported;
        },
        .list => |l| {
            const keys = try evalVec(arena, x.key, batch);
            const idx = try arena.alloc(usize, n);
            const hit = try arena.alloc(bool, n);
            const map = nd.ty.kind == .map;
            const kv = if (map) l.child.data.nested.body.fields else &.{};
            for (0..n) |r| {
                hit[r] = false;
                idx[r] = 0;
                if (!base.validity.get(r)) continue;
                const k: Value = switch (keys) {
                    .scalar => |s| s,
                    .col => |kc| kc.getValue(r),
                };
                if (k.isNull()) continue;
                const lo: usize = @intCast(l.offsets[r]);
                const hi: usize = @intCast(l.offsets[r + 1]);
                if (!map) {
                    if (k != .int or k.int < 1 or k.int > hi - lo) continue;
                    idx[r] = lo + @as(usize, @intCast(k.int)) - 1;
                    hit[r] = true;
                    continue;
                }
                for (lo..hi) |e| if (compareValues(kv[0].getValue(e), k) == .eq) {
                    idx[r] = e;
                    hit[r] = true;
                    break;
                };
            }
            const vals = if (map) kv[1] else l.child;
            if (vals.len == 0 or vals.data == .nested) {
                var b = try column.Builder.initCapacity(arena, vals.ty.asNullable(), n);
                for (0..n) |r| try b.append(if (hit[r]) vals.getValue(idx[r]) else .null);
                return .{ .col = try b.finish() };
            }
            var out = try column.permute(arena, vals, idx);
            var bm = try Bitmap.initFull(arena, n);
            for (0..n) |r| if (!hit[r] or !out.validity.get(r)) bm.setValid(r, false);
            out.validity = bm;
            out.ty = out.ty.asNullable();
            return .{ .col = out };
        },
    }
}

/// A column cast to nested type `ty`: JSON text parsed into one builder for the
/// batch, the same nested type kept as it is, another one read again from its
/// JSON. A value that does not fit goes to the row path, which names it.
fn nestedCast(arena: std.mem.Allocator, col: Column, ty: Type) VecError!Vec {
    if (col.ty.isNested() and col.ty.eql(ty)) return .{ .col = col };
    if (col.ty.kind != .string and !col.ty.isNested()) return error.Unsupported;
    var b = try column.Builder.initCapacity(arena, ty.asNullable(), col.len);
    for (0..col.len) |r| {
        const v = col.getValue(r);
        const text: Value = switch (v) {
            .nested => |x| .{ .string = try nested_json.jsonText(arena, x) },
            else => v,
        };
        b.append(text) catch |e| return switch (e) {
            error.OutOfMemory => error.OutOfMemory,
            error.CastFailed => error.Unsupported,
        };
    }
    return .{ .col = try b.finish() };
}

/// The one loop of a column cast: `castElem` per row over `xs`, the column's values.
/// Only a pair from INT or BOOL that cannot fail runs straight; every other skips
/// null rows, whose slots it does not trust to hold a value it can convert.
fn castColWith(comptime from: types.TypeKind, comptime to: types.TypeKind, arena: std.mem.Allocator, xs: anytype, col: Column, ty: Type, n: usize) VecError!Vec {
    const Out = cast.Elem(to);
    const zero: Out = if (to == .decimal) .{ .unscaled = 0, .scale = ty.scale } else std.mem.zeroes(Out);
    const out = try arena.alloc(Out, n);
    const At = struct {
        inline fn at(v: @TypeOf(xs), i: usize) cast.Elem(from) {
            if (@TypeOf(v) == column.DecView.Narrow) return v.cells[i].at(v.scale);
            return if (from == .string) v.at(i) else v[i];
        }
    };
    const R = @typeInfo(@TypeOf(cast.castElem(from, to, At.at(xs, 0), ty))).error_union.error_set;
    const straight = comptime (from == .int or from == .bool) and @typeInfo(R).error_set.?.len == 0;
    for (out, 0..) |*o, i| {
        o.* = if (straight or col.validity.get(i)) try cast.castElem(from, to, At.at(xs, i), ty) else zero;
    }
    const t = if (to == .decimal) Type.decimal(ty.precision, ty.scale) else Type.init(to);
    const data = if (to == .decimal) try column.packDecimals(arena, col.validity, out) else column.dataOf(comptime column.storageOf(to), out);
    return mkCol(t.withNull(col.ty.nullable), n, col.validity, data);
}

fn condVec(arena: std.mem.Allocator, c: ast.Expr.Cond, batch: Batch) VecError!Vec {
    const cond = try evalVec(arena, c.cond, batch);
    const take = try arena.alloc(bool, batch.len);
    @memset(take, false);
    try orInto(take, cond);
    const n = batch.len;
    const tv = try branchVec(arena, c.then, batch, n == 0 or std.mem.indexOfScalar(bool, take, true) != null);
    const ev = try branchVec(arena, c.els, batch, n == 0 or std.mem.indexOfScalar(bool, take, false) != null);
    return pickVec(arena, take, tv, ev);
}

fn mergeCols(arena: std.mem.Allocator, take: []const bool, t_in: Column, e_in: Column) VecError!Vec {
    const n = take.len;
    const pair = [_]Column{ t_in, e_in };
    const both = try column.sameLayout(arena, &pair);
    const t = both[0];
    const e = both[1];
    var bm = try Bitmap.initFull(arena, n);
    const Op = struct {
        arena: std.mem.Allocator,
        take: []const bool,
        t: Column,
        e: Column,
        bm: *Bitmap,
        pub fn fixed(o: @This(), comptime tag: column.Tag) ![]column.Elem(tag) {
            const out = try o.arena.alloc(column.Elem(tag), o.take.len);
            mergePick(column.Elem(tag), out, o.bm, o.take, column.fixedOf(tag, o.t.data), column.fixedOf(tag, o.e.data), o.t.validity, o.e.validity);
            return out;
        }
        pub fn bytes(o: @This()) !column.Bytes {
            return mergeBytes(o.arena, o.bm, o.take, o.t.data.bytes, o.e.data.bytes, o.t.validity, o.e.validity);
        }
        pub fn nested(o: @This()) error{OutOfMemory}!*const column.Nested {
            const Ref = struct { chunk: usize, row: usize };
            const refs = try o.arena.alloc(Ref, o.take.len);
            for (refs, o.take, 0..) |*r, k, i| {
                r.* = .{ .chunk = if (k) 0 else 1, .row = i };
                if (!(if (k) o.t.validity.get(i) else o.e.validity.get(i))) o.bm.setValid(i, false);
            }
            return (try column.takeAcross(o.arena, &.{ o.t, o.e }, refs)).data.nested;
        }
    };
    const data = try column.mapTag(column.Shape.of(t.data), Op{ .arena = arena, .take = take, .t = t, .e = e, .bm = &bm });
    return .{ .col = Column.derived(t.ty.withNull(true), n, bm, data) };
}

/// Rows that take the same side in a row are copied as one run.
fn mergeBytes(arena: std.mem.Allocator, bm: *Bitmap, take: []const bool, ts: column.Bytes, es: column.Bytes, tv: Bitmap, ev: Bitmap) !column.Bytes {
    const n = take.len;
    var span: usize = 0;
    for (take, ts.offsets[0..n], ts.offsets[1 .. n + 1], es.offsets[0..n], es.offsets[1 .. n + 1]) |k, tl, th, el, eh| {
        span += @intCast(if (k) th - tl else eh - el);
    }
    const values = try arena.alloc(u8, try column.checkSpan(span));
    const offsets = try arena.alloc(i32, n + 1);
    offsets[0] = 0;
    var off: usize = 0;
    var i: usize = 0;
    while (i < n) {
        const side = take[i];
        const src = if (side) ts else es;
        const lo: usize = @intCast(src.offsets[i]);
        var j = i;
        while (j < n and take[j] == side) : (j += 1) {
            offsets[j + 1] = @intCast(off + @as(usize, @intCast(src.offsets[j + 1])) - lo);
        }
        const hi: usize = @intCast(src.offsets[j]);
        @memcpy(values[off..][0 .. hi - lo], src.values[lo..hi]);
        off += hi - lo;
        i = j;
    }
    if (!tv.allSet(n) or !ev.allSet(n)) for (take, 0..) |k, r| {
        if (!(if (k) tv.get(r) else ev.get(r))) bm.setValid(r, false);
    };
    return .{ .offsets = offsets, .values = values };
}

fn mergePick(comptime T: type, out: []T, bm: *Bitmap, take: []const bool, ts: []const T, es: []const T, tv: Bitmap, ev: Bitmap) void {
    if (tv.allSet(out.len) and ev.allSet(out.len)) {
        for (out, take, ts[0..out.len], es[0..out.len]) |*o, k, x, y| o.* = if (k) x else y;
        return;
    }
    for (0..out.len) |i| {
        if (take[i]) {
            out[i] = ts[i];
            if (!tv.get(i)) bm.setValid(i, false);
        } else {
            out[i] = es[i];
            if (!ev.get(i)) bm.setValid(i, false);
        }
    }
}

fn scalarNull(v: Vec) bool {
    return v == .scalar and v.scalar.isNull();
}

pub fn asNum(arena: std.mem.Allocator, v: Vec, n: usize) VecError!?Num {
    switch (v) {
        .scalar => |s| return switch (s) {
            .int => |x| Num{ .iscalar = x },
            .float => |x| Num{ .fscalar = x },
            .decimal => |d| Num{ .fscalar = d.keyF64() },
            else => null,
        },
        .col => |c| return switch (c.ty.kind) {
            .int => Num{ .icol = .{ .d = c.data.i64, .v = c.validity } },
            .float => Num{ .fcol = .{ .d = c.data.f64, .v = c.validity } },
            .decimal => blk: {
                const out = try arena.alloc(f64, n);
                switch (column.decimals(c)) {
                    .wide => |ds| for (ds, 0..) |d, i| {
                        out[i] = d.keyF64();
                    },
                    .narrow => |nw| for (nw.cells, 0..) |x, i| {
                        out[i] = x.at(nw.scale).keyF64();
                    },
                }
                break :blk Num{ .fcol = .{ .d = out, .v = c.validity } };
            },
            else => null,
        },
    }
}

/// The exact lane for `decimalArithType`; null when the operands or the op are
/// not its case, and the float kernels take over.
fn decOpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!?Vec {
    const ty = decimalArithType(op, vecType(l) orelse return null, vecType(r) orelse return null) orelse return null;
    const bm = try bothValid(arena, l, r, n);
    const any = !bm.allSet(n);
    const cells = try arena.alloc(column.Dec64, n);
    if (!any) if (decLane(op, l, r)) |ln| if (ln.s == ty.scale and decimal_ops.wholeBatch(op, ln.lk, ln.rk, ln.a, ln.b, @ptrCast(cells)))
        return mkCol(ty.withNull(any), n, bm, column.dataLike(.d64, .{ .tag = .d64, .scale = ty.scale }, cells));
    if (any) @memset(cells, column.Dec64.of(0));
    var sink = NarrowSink{ .arena = arena, .out = cells, .scale = ty.scale };
    try decApply(op, l, r, &sink, bm, any);
    const data = if (sink.odd.items.len == 0)
        column.dataLike(.d64, .{ .tag = .d64, .scale = ty.scale }, cells)
    else wide: {
        const wide = try arena.alloc(Decimal, n);
        for (wide, cells) |*o, x| o.* = x.at(ty.scale);
        for (sink.odd.items) |e| wide[e.row] = e.d;
        break :wide column.decimalData(wide);
    };
    return mkCol(ty.withNull(any), n, bm, data);
}

/// A decimal result written narrow at `scale`; a row it cannot hold there (another
/// scale, or past i64) is kept aside, and any such row makes the result wide.
const NarrowSink = struct {
    arena: std.mem.Allocator,
    out: []column.Dec64,
    scale: u8,
    odd: std.ArrayListUnmanaged(Odd) = .empty,

    const Odd = struct { row: usize, d: Decimal };

    pub inline fn put(self: *NarrowSink, i: usize, d: Decimal) VecError!void {
        if (d.scale == self.scale) if (std.math.cast(i64, d.unscaled)) |u| {
            self.out[i] = column.Dec64.of(u);
            return;
        };
        self.out[i] = column.Dec64.of(0);
        try self.odd.append(self.arena, .{ .row = i, .d = d });
    }
};

/// Each valid row's `l op r` handed to `sink.put(row, value)`, the values `evalColumn`
/// would hold, with no decimal column built between; false, before evaluating
/// anything, when `expr` is not a decimal operation.
pub fn decFold(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch, sink: anytype) EvalError!bool {
    return decFoldVec(arena, expr, batch, sink) catch |e| switch (e) {
        error.Unsupported => false,
        else => |x| x,
    };
}

fn decFoldVec(arena: std.mem.Allocator, expr: *const ast.Expr, batch: Batch, sink: anytype) VecError!bool {
    if (expr.* != .binary) return false;
    const b = expr.binary;
    switch (b.op) {
        .add, .sub, .mul, .div, .mod => {},
        else => return false,
    }
    if (numKind(expr, batch) != .decimal) return false;
    forgetFailure();
    const l = try evalVec(arena, b.l, batch);
    const r = try evalVec(arena, b.r, batch);
    if (scalarNull(l) or scalarNull(r)) return true;
    const bm = try bothValid(arena, l, r, batch.len);
    const any = !bm.allSet(batch.len);
    if (!any) if (decLane(b.op, l, r)) |ln| {
        const cells = try arena.alloc(i64, batch.len);
        if (decimal_ops.wholeBatch(b.op, ln.lk, ln.rk, ln.a, ln.b, cells)) {
            if (comptime std.meta.hasMethod(@TypeOf(sink), "all")) if (sink.all(cells, ln.s)) return true;
            for (cells, 0..) |x, i| try sink.put(i, .{ .unscaled = x, .scale = ln.s });
            return true;
        }
    };
    try decApply(b.op, l, r, sink, bm, any);
    return true;
}

fn bothValid(arena: std.mem.Allocator, l: Vec, r: Vec, n: usize) VecError!Bitmap {
    const bm = try Bitmap.initFull(arena, n);
    for ([_]Vec{ l, r }) |v| if (v == .col) for (bm.bits, v.col.validity.bits[0..bm.bits.len]) |*o, x| {
        o.* &= x;
    };
    return bm;
}

/// Every valid row's `decimalOp` handed to `sink` in row order: through a lane
/// kernel when `decLane` plans one, else row by row.
fn decApply(op: ast.BinOp, l: Vec, r: Vec, sink: anytype, valid: Bitmap, any: bool) VecError!void {
    if (decLane(op, l, r)) |lane| return switch (op) {
        inline .add, .sub, .mul, .mod => |cop| switch (lane.lk) {
            inline else => |lk| switch (lane.rk) {
                inline else => |rk| if (comptime !laneShape(cop, lk, rk))
                    unreachable
                else if ((comptime decimal_ops.narrowable(cop, lk, rk)) and lane.narrow)
                    decimal_ops.laneLoop(VecError, cop, lk, rk, true, lane, sink, valid, any)
                else
                    decimal_ops.laneLoop(VecError, cop, lk, rk, false, lane, sink, valid, any),
            },
        },
        else => unreachable,
    };
    for (0..valid.len) |i| {
        if (any and !valid.get(i)) continue;
        try sink.put(i, try decRow(op, &l, &r, i));
    }
}

const Side = decimal_ops.Side;

/// The operand shapes `decLane` hands out for `op`: never two constants or two INT
/// columns, and for a commutative `+` or `*` a decimal column first, or an INT
/// column with a constant.
fn laneShape(comptime op: ast.BinOp, comptime lk: Side, comptime rk: Side) bool {
    if (lk == .one and rk == .one) return false;
    if (op == .sub or op == .mod) return true;
    return lk != .one;
}

/// An INT column is read as a narrow decimal at scale 0, the same i64 elements.
fn sideOf(v: Vec) Side {
    return switch (v) {
        .scalar => .one,
        .col => |c| if (c.ty.kind == .int or c.data == .d64) .d64 else .dec,
    };
}

fn isIntCol(v: Vec) bool {
    return v == .col and v.col.ty.kind == .int;
}

fn sideScale(v: Vec) u8 {
    return switch (v) {
        .scalar => |s| asDecimal(s).?.scale,
        .col => |c| if (c.ty.kind == .int) 0 else c.ty.scale,
    };
}

/// `decimalOp` over whole operands, each read at one scale (0 for an INT column, a
/// decimal column's type scale) and brought to the result scale once. An element
/// off its side's scale, or one i128 cannot settle, takes `decimalOp` itself, so
/// values and errors match the row path.
const DecLane = struct {
    l: Vec,
    r: Vec,
    a: decimal_ops.LaneSrc,
    b: decimal_ops.LaneSrc,
    s: u8,
    lk: Side,
    rk: Side,
    narrow: bool,

    pub inline fn at(ln: *const DecLane, op: ast.BinOp, i: usize) VecError!Decimal {
        return decRow(op, &ln.l, &ln.r, i);
    }
};

/// The lane plan for `op` over `l` and `r`, a commutative op's operands swapped to
/// a `laneShape`; null when no lane fits (`/`, two constants, two INT
/// columns, or a scale `lanePlan` refuses), and the rows take `decimalOp`.
noinline fn decLane(op: ast.BinOp, l0: Vec, r0: Vec) ?DecLane {
    if (op != .add and op != .sub and op != .mul and op != .mod) return null;
    const swap = (op == .add or op == .mul) and (sideOf(l0) == .one or isIntCol(l0) and !isIntCol(r0) and r0 == .col);
    const l = if (swap) r0 else l0;
    const r = if (swap) l0 else r0;
    const lk = sideOf(l);
    const rk = sideOf(r);
    if (lk == .one and rk == .one or isIntCol(l) and isIntCol(r)) return null;
    const ls = sideScale(l);
    const rs = sideScale(r);
    const plan = decimal_ops.lanePlan(op, ls, rs) orelse return null;
    const lc: i128 = if (lk == .one) std.math.mul(i128, asDecimal(l.scalar).?.unscaled, plan.fl) catch return null else 0;
    const rc: i128 = if (rk == .one) std.math.mul(i128, asDecimal(r.scalar).?.unscaled, plan.fr) catch return null else 0;
    return .{
        .l = l,
        .r = r,
        .a = laneSrc(l, ls, plan.fl, lc),
        .b = laneSrc(r, rs, plan.fr, rc),
        .s = plan.s,
        .lk = lk,
        .rk = rk,
        .narrow = op == .mul and lk != .dec and rk != .dec and decimal_ops.narrowLane(lc, rc),
    };
}

/// Row `i`'s `decimalOp`, out of line: the lanes call it only for a row they cannot
/// settle, and `/` for every row.
noinline fn decRow(op: ast.BinOp, l: *const Vec, r: *const Vec, i: usize) VecError!Decimal {
    return try (decimalOp(op, decAt(l.*, i), decAt(r.*, i)) orelse unreachable);
}

fn laneSrc(v: Vec, scale: u8, f: i128, c: i128) decimal_ops.LaneSrc {
    return switch (v) {
        .scalar => .{ .scale = scale, .f = f, .c = c },
        .col => |col| if (col.ty.kind == .int) .{ .narrow = @ptrCast(col.data.i64), .nscale = 0, .scale = scale, .f = f, .c = c } else switch (column.decimals(col)) {
            .wide => |ds| .{ .decs = ds, .scale = scale, .f = f, .c = c },
            .narrow => |nw| .{ .narrow = nw.cells, .nscale = nw.scale, .scale = scale, .f = f, .c = c },
        },
    };
}

/// An INT column against a decimal constant (`x > 2.5`), exactly but on the int
/// lane. Null when the operands are not that shape or the bound passes INT's range.
fn intDecCmpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!?Vec {
    const flip = l == .scalar;
    const col = if (flip) r else l;
    const lit = if (flip) l else r;
    if (col != .col or col.col.ty.kind != .int or lit != .scalar or lit.scalar != .decimal) return null;
    const pick = cmpBound(op, flip, lit.scalar.decimal, 0, std.math.minInt(i64)) orelse return null;
    const bound = std.math.cast(i64, pick.bound) orelse return null;
    const ln = (try asNum(arena, col, n)).?;
    return try numOpVec(arena, pick.op, ln, .{ .iscalar = bound }, n);
}

/// A decimal operation against a numeric literal (`x * 0.5 > 100`), each row's
/// result compared as it is made instead of built into a column first.
fn decOpCmpVec(arena: std.mem.Allocator, b: ast.Expr.Binary, batch: Batch) VecError!?Vec {
    const flip = isNumLit(b.l);
    const arith = if (flip) b.r else b.l;
    if (!isNumLit(if (flip) b.l else b.r) or arith.* != .binary) return null;
    const a = arith.binary;
    switch (a.op) {
        .add, .sub, .mul, .mod => {},
        else => return null,
    }
    if (numKind(arith, batch) != .decimal) return null;
    const lit = (try evalVecNode(arena, if (flip) b.l else b.r, batch)).scalar;
    const l = try evalVec(arena, a.l, batch);
    const r = try evalVec(arena, a.r, batch);
    if (scalarNull(l) or scalarNull(r)) return .{ .scalar = .null };
    _ = decimalArithType(a.op, vecType(l) orelse return null, vecType(r) orelse return null) orelse return null;
    const n = batch.len;
    const d = asDecimal(lit) orelse return null;
    const sc = decimal_ops.resultScale(a.op, sideScale(l), sideScale(r));
    const pick = if (sc <= max_digits) cmpBound(b.op, flip, d, @intCast(sc), std.math.minInt(i128)) else null;
    var f = try Filled(bool).masked(arena, n, try bothValid(arena, l, r, n));
    var sink = CmpSink{
        .out = f.d,
        .op = b.op,
        .flip = flip,
        .lit = d,
        .scale = if (pick != null) @intCast(sc) else 0xFF,
        .fast_op = if (pick) |p| p.op else b.op,
        .bound = if (pick) |p| p.bound else 0,
    };
    try decApply(a.op, l, r, &sink, f.bm, f.any);
    return f.finish(Type.init(.bool));
}

/// The numeric kind an arithmetic tree evaluates to, read off the batch without
/// evaluating it; null for anything else.
fn numKind(e: *const ast.Expr, batch: Batch) ?types.TypeKind {
    return switch (e.*) {
        .int_lit => .int,
        .dec_lit => .decimal,
        .float_lit => .float,
        .field => |q| (fieldColumn(batch, q) orelse return null).ty.kind,
        .unary => |u| if (u.op == .neg) numKind(u.e, batch) else null,
        .binary => |b| switch (b.op) {
            .add, .sub, .mul, .div, .mod => {
                const lk = numKind(b.l, batch) orelse return null;
                const rk = numKind(b.r, batch) orelse return null;
                for ([_]types.TypeKind{ lk, rk }) |k| if (k != .int and k != .decimal and k != .float) return null;
                if (lk == .float or rk == .float) return .float;
                return if (lk == .decimal or rk == .decimal) .decimal else .int;
            },
            else => null,
        },
        else => null,
    };
}

fn isNumLit(e: *const ast.Expr) bool {
    return e.* == .int_lit or e.* == .dec_lit;
}

const CmpSink = struct {
    out: []bool,
    op: ast.BinOp,
    flip: bool,
    lit: Decimal,
    scale: u8,
    fast_op: ast.BinOp,
    bound: i128,

    pub inline fn put(self: *CmpSink, i: usize, d: Decimal) VecError!void {
        self.out[i] = decimal_ops.cmpAtScale(d, self.fast_op, self.bound, self.scale, self.op, self.flip, self.lit, cmpResult);
    }
};

/// A decimal column against an INT or decimal constant, compared on the unscaled
/// values at the column's type scale; an element at another scale compares in full.
fn decColCmpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!?Vec {
    const flip = l == .scalar;
    const col = if (flip) r else l;
    const lit = if (flip) l else r;
    if (col != .col or col.col.ty.kind != .decimal or lit != .scalar) return null;
    const d = asDecimal(lit.scalar) orelse return null;
    const c = col.col;
    const pick = cmpBound(op, flip, d, c.ty.scale, std.math.minInt(i128)) orelse return null;
    var f = try Filled(bool).masked(arena, n, try copyBits(arena, c.validity, n));
    switch (pick.op) {
        inline .eq, .ne, .lt, .le, .gt, .ge => |cop| switch (column.decimals(c)) {
            .wide => |v| for (v[0..n], f.d) |x, *o| {
                o.* = decimal_ops.cmpAtScale(x, cop, pick.bound, c.ty.scale, op, flip, d, cmpResult);
            },
            .narrow => |nw| if (nw.scale == c.ty.scale) {
                for (nw.cells[0..n], f.d) |x, *o| o.* = cmpResult(cop, std.math.order(@as(i128, x.int()), pick.bound));
            } else for (nw.cells[0..n], f.d) |x, *o| {
                o.* = decimal_ops.cmpAtScale(x.at(nw.scale), cop, pick.bound, c.ty.scale, op, flip, d, cmpResult);
            },
        },
        else => unreachable,
    }
    return f.finish(Type.init(.bool));
}

/// Exact comparison when one side is a decimal and the other a decimal or an int;
/// the float kernels would merge decimals past 15 digits.
fn decCmpVec(arena: std.mem.Allocator, op: ast.BinOp, l: Vec, r: Vec, n: usize) VecError!?Vec {
    const lt = vecType(l) orelse return null;
    const rt = vecType(r) orelse return null;
    if (lt.kind != .decimal and rt.kind != .decimal) return null;
    var f = try Filled(bool).init(arena, n);
    for (0..n) |i| {
        if (!vecValid(l, i) or !vecValid(r, i)) f.setNull(i) else f.d[i] = cmpResult(op, decAt(l, i).order(decAt(r, i)));
    }
    return f.finish(Type.init(.bool));
}

fn vecType(v: Vec) ?Type {
    return switch (v) {
        .scalar => |s| switch (s) {
            .int => Type.init(.int),
            .decimal => |d| Type.decimal((ast.Expr.DecLit{ .unscaled = d.unscaled, .scale = d.scale }).precision(), d.scale),
            else => null,
        },
        .col => |c| if (c.ty.kind == .int or c.ty.kind == .decimal) c.ty else null,
    };
}

inline fn vecValid(v: Vec, i: usize) bool {
    return switch (v) {
        .scalar => true,
        .col => |c| c.validity.get(i),
    };
}

inline fn decAt(v: Vec, i: usize) Decimal {
    return switch (v) {
        .scalar => |s| asDecimal(s).?,
        .col => |c| if (c.ty.kind == .decimal) column.decimals(c).at(i) else Decimal{ .unscaled = c.data.i64[i], .scale = 0 },
    };
}

fn temporalKind(v: Vec) ?types.TypeKind {
    return switch (v) {
        .col => |c| switch (c.ty.kind) {
            .date, .time, .timestamp => c.ty.kind,
            else => null,
        },
        .scalar => |x| switch (x) {
            .date => .date,
            .time => .time,
            .timestamp => .timestamp,
            else => null,
        },
    };
}

fn temporalNum(arena: std.mem.Allocator, v: Vec, want: types.TypeKind, n: usize) VecError!?Num {
    switch (v) {
        .col => |c| switch (c.ty.kind) {
            .date => {
                const out = try arena.alloc(i64, n);
                for (c.data.i32[0..n], out) |d, *o| o.* = d;
                return Num{ .icol = .{ .d = out, .v = c.validity } };
            },
            .time, .timestamp => return Num{ .icol = .{ .d = c.data.i64, .v = c.validity } },
            else => return null,
        },
        .scalar => |x| switch (x) {
            .date => |d| return Num{ .iscalar = d },
            .time => |t| return Num{ .iscalar = t },
            .timestamp => |t| return Num{ .iscalar = t },
            .string, .bytes => |str| {
                const parsed = switch (want) {
                    .date => parseDateText(str),
                    .timestamp => parseTimestampText(str),
                    .time => parseIsoTime(str),
                    else => null,
                } orelse return null;
                return Num{ .iscalar = parsed };
            },
            else => return null,
        },
    }
}

/// Both sides of a temporal comparison as i64 lanes (dates widened once per batch),
/// or null when they do not line up, including a date against a timestamp.
fn temporalPair(arena: std.mem.Allocator, l: Vec, r: Vec, n: usize) VecError!?[2]Num {
    const lk = temporalKind(l);
    const rk = temporalKind(r);
    const kind = lk orelse rk orelse return null;
    if (lk != null and rk != null and lk.? != rk.?) return null;
    const ln = (try temporalNum(arena, l, kind, n)) orelse return null;
    const rn = (try temporalNum(arena, r, kind, n)) orelse return null;
    return [2]Num{ ln, rn };
}

pub fn asStr(v: Vec) ?Str {
    switch (v) {
        .scalar => |s| return switch (s) {
            .string => |x| Str{ .scalar = x },
            .bytes => |x| Str{ .scalar = x },
            else => null,
        },
        .col => |c| return switch (c.ty.kind) {
            .string, .bytes => Str{ .col = .{ .d = c.data.bytes, .v = c.validity } },
            else => null,
        },
    }
}

fn asBool(v: Vec) ?BoolOp {
    switch (v) {
        .scalar => |s| return switch (s) {
            .bool => |x| BoolOp{ .scalar = x },
            .null => BoolOp{ .scalar = null },
            else => null,
        },
        .col => |c| return if (c.ty.kind == .bool) BoolOp{ .col = .{ .d = c.data.b, .v = c.validity } } else null,
    }
}

pub inline fn isIntNum(x: Num) bool {
    return x == .icol or x == .iscalar;
}

pub inline fn numI(x: Num, i: usize) i64 {
    return switch (x) {
        .icol => |c| c.d[i],
        .iscalar => |s| s,
        else => unreachable,
    };
}

inline fn numF(x: Num, i: usize) f64 {
    return switch (x) {
        .icol => |c| @floatFromInt(c.d[i]),
        .fcol => |c| c.d[i],
        .iscalar => |s| @floatFromInt(s),
        .fscalar => |s| s,
    };
}

pub inline fn numAt(comptime T: type, x: Num, i: usize) T {
    return if (T == i64) numI(x, i) else numF(x, i);
}

pub inline fn numValid(x: Num, i: usize) bool {
    return switch (x) {
        .icol => |c| c.v.get(i),
        .fcol => |c| c.v.get(i),
        else => true,
    };
}

pub inline fn strAt(x: Str, i: usize) ?[]const u8 {
    return switch (x) {
        .col => |c| if (c.v.get(i)) c.d.at(i) else null,
        .scalar => |s| s,
    };
}

inline fn boolKnown(x: BoolOp, i: usize) bool {
    return switch (x) {
        .col => |c| c.v.get(i),
        .scalar => |s| s != null,
    };
}

inline fn boolVal(x: BoolOp, i: usize) bool {
    return switch (x) {
        .col => |c| c.d[i],
        .scalar => |s| s orelse false,
    };
}

pub fn mkCol(ty: Type, n: usize, validity: Bitmap, data: Column.Data) Vec {
    return .{ .col = .{ .ty = ty, .len = n, .validity = validity, .data = data } };
}

pub fn copyBits(arena: std.mem.Allocator, v: Bitmap, n: usize) VecError!Bitmap {
    return .{ .bits = try arena.dupe(u8, v.bits[0 .. (n + 7) / 8]), .len = n };
}

/// The column a kernel fills: its values, its validity, and whether any row is
/// null. Rows are marked null one by one (`setNull`), or a validity worked out first
/// is adopted (`masked`) and its null rows zeroed at `finish`; either way a null
/// slot holds zero, since some consumers read a slot before its validity.
pub fn Filled(comptime T: type) type {
    return struct {
        d: []T,
        bm: Bitmap,
        any: bool = false,
        zero_masked: bool = false,

        const zero: T = if (T == Decimal) .{ .unscaled = 0, .scale = 0 } else std.mem.zeroes(T);

        pub fn init(arena: std.mem.Allocator, n: usize) VecError!@This() {
            return .{ .d = try arena.alloc(T, n), .bm = try Bitmap.initFull(arena, n) };
        }

        pub fn masked(arena: std.mem.Allocator, n: usize, bm: Bitmap) VecError!@This() {
            const any = !bm.allSet(n);
            return .{ .d = try arena.alloc(T, n), .bm = bm, .any = any, .zero_masked = any };
        }

        pub fn setNull(self: *@This(), i: usize) void {
            self.d[i] = zero;
            self.bm.setValid(i, false);
            self.any = true;
        }

        pub fn finish(self: *@This(), ty: Type) Vec {
            if (self.zero_masked) for (self.d, 0..) |*o, i| if (!self.bm.get(i)) {
                o.* = if (T == Decimal) .{ .unscaled = 0, .scale = ty.scale } else zero;
            };
            const data: Column.Data = switch (T) {
                bool => .{ .b = self.d },
                i32 => .{ .i32 = self.d },
                i64 => .{ .i64 = self.d },
                f64 => .{ .f64 = self.d },
                Decimal => column.decimalData(self.d),
                else => @compileError("no column of this type"),
            };
            return mkCol(ty.withNull(self.any), self.d.len, self.bm, data);
        }
    };
}

fn realize(arena: std.mem.Allocator, v: Vec, n: usize) VecError!?Column {
    switch (v) {
        .col => |c| return c,
        .scalar => |s| {
            const ty: Type = switch (s) {
                .bool => Type.init(.bool),
                .int => Type.init(.int),
                .float => Type.init(.float),
                .string => Type.init(.string),
                .bytes => Type.init(.bytes),
                .decimal => Type.init(.decimal),
                else => return null,
            };
            return try broadcastScalar(arena, s, ty, n);
        },
    }
}

/// `s` in each of `n` rows of an `out_ty` column, converted once as `Builder.append`
/// converts it and then copied.
fn broadcastScalar(arena: std.mem.Allocator, s: Value, out_ty: Type, n: usize) EvalError!Column {
    var ty = out_ty;
    if (ty.unknown) ty = Type.init(.string).asNullable();
    var b = column.Builder.init(arena, ty);
    try b.append(s);
    const one = try b.finish();
    const bm = try Bitmap.initFull(arena, n);
    if (s.isNull()) @memset(bm.bits, 0);
    const Op = struct {
        arena: std.mem.Allocator,
        one: Column,
        n: usize,
        pub fn fixed(o: @This(), comptime tag: column.Tag) ![]column.Elem(tag) {
            const out = try o.arena.alloc(column.Elem(tag), o.n);
            @memset(out, column.fixedOf(tag, o.one.data)[0]);
            return out;
        }
        pub fn bytes(o: @This()) !column.Bytes {
            const v = o.one.data.bytes.at(0);
            _ = std.math.cast(i32, v.len * o.n) orelse return error.OutOfMemory;
            const values = try o.arena.alloc(u8, v.len * o.n);
            const offsets = try o.arena.alloc(i32, o.n + 1);
            for (offsets, 0..) |*off, i| off.* = @intCast(i * v.len);
            if (values.len > 0) {
                @memcpy(values[0..v.len], v);
                var filled = v.len;
                while (filled < values.len) {
                    const k = @min(filled, values.len - filled);
                    @memcpy(values[filled..][0..k], values[0..k]);
                    filled += k;
                }
            }
            return .{ .offsets = offsets, .values = values };
        }
        pub fn nested(o: @This()) error{OutOfMemory}!*const column.Nested {
            const idx = try o.arena.alloc(usize, o.n);
            @memset(idx, 0);
            return (try column.permute(o.arena, o.one, idx)).data.nested;
        }
    };
    const data = try column.mapTag(column.Shape.of(one.data), Op{ .arena = arena, .one = one, .n = n });
    return Column.derived(one.ty, n, bm, data);
}

/// Evaluates an expression at plan time against named scalar bindings (params,
/// loop variables) by materializing them as a one-row batch for `evalRow`: only the
/// bindings the expression names, so a script of n LETs, each evaluated against all
/// before it, does not build n columns n times.
pub fn constEval(arena: std.mem.Allocator, expr: *const ast.Expr, names: []const []const u8, values: []const Value) EvalError!Value {
    var named = std.array_list.Managed([]const u8).init(arena);
    const wide = ast.searchesRows(expr) or fieldParts(expr, &named);
    var n: usize = 0;
    for (names) |nm| {
        if (wide or nameAmong(named.items, nm)) n += 1;
    }
    const fields = try arena.alloc(types.Schema.Field, n);
    const cols = try arena.alloc(column.Column, n);
    var i: usize = 0;
    for (names, values) |nm, v| {
        if (!wide and !nameAmong(named.items, nm)) continue;
        const ty = scalarType(v);
        fields[i] = .{ .name = nm, .ty = ty };
        var b = column.Builder.init(arena, ty);
        try b.append(v);
        cols[i] = try b.finish();
        i += 1;
    }
    const schema = types.Schema{ .fields = fields };
    const batch = Batch{ .schema = &schema, .columns = cols, .len = 1 };
    return evalRow(arena, expr, batch, 0) catch |e| {
        if (e != error.TypeMismatch or support.peekFailure(e) != null) return e;
        var tc = TypeCtx{ .schema = schema, .arena = arena, .dollar_fields = true };
        _ = tc.typeOf(expr) catch |te| {
            if (te == error.OutOfMemory) return error.OutOfMemory;
            return support.failWith(error.TypeMismatch, "{s}", .{tc.msg});
        };
        return e;
    };
}

fn nameAmong(names: []const []const u8, n: []const u8) bool {
    for (names) |x| if (std.ascii.eqlIgnoreCase(x, n)) return true;
    return false;
}

/// Adds every part of every field `e` references to `out`; true when that could not
/// be done (out of memory), and every binding should be taken.
fn fieldParts(e: *const ast.Expr, out: *std.array_list.Managed([]const u8)) bool {
    const S = struct {
        fn hit(o: *std.array_list.Managed([]const u8), n: *const ast.Expr) ?bool {
            if (n.* != .field) return null;
            o.appendSlice(n.field.parts) catch return true;
            return null;
        }
    };
    return ast.anyExpr(e, out, S.hit);
}

fn scalarType(v: Value) Type {
    return switch (v) {
        .null => Type.init(.string).asNullable(),
        .bool => Type.init(.bool),
        .int => Type.init(.int),
        .float => Type.init(.float),
        .decimal => Type.init(.decimal),
        .string => Type.init(.string),
        .bytes => Type.init(.bytes),
        .date => Type.init(.date),
        .time => Type.init(.time),
        .timestamp => Type.init(.timestamp),
        .nested => |r| r.node.ty,
    };
}

pub fn isEmptyVal(v: Value) bool {
    return switch (v) {
        .string, .bytes => |s| s.len == 0,
        else => false,
    };
}

test "constEval builds only the bindings its expression names" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n = 10_000;
    const names = try a.alloc([]const u8, n);
    const values = try a.alloc(Value, n);
    for (names, values, 0..) |*nm, *v, i| {
        nm.* = try std.fmt.allocPrint(a, "v{d}", .{i});
        v.* = .{ .int = @intCast(i) };
    }
    var v7 = ast.Expr{ .field = .{ .parts = &[_][]const u8{"v7"}, .dollar = true } };
    var one = ast.Expr{ .int_lit = 1 };
    var sum = ast.Expr{ .binary = .{ .op = .add, .l = &v7, .r = &one } };
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    const r = try constEval(scratch.allocator(), &sum, names, values);
    try std.testing.expectEqual(@as(i64, 8), r.int);
    try std.testing.expect(scratch.queryCapacity() < 64 * 1024);
}

test "constEval folds an expression over plan-time bindings" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tbl = ast.Expr{ .field = .{ .parts = &[_][]const u8{"tbl"} } };
    var prefix = ast.Expr{ .str_lit = "SD1" };
    var sw_args = [_]*ast.Expr{ &tbl, &prefix };
    var sw = ast.Expr{ .call = .{ .name = "starts_with", .args = &sw_args } };
    const r = try constEval(a, &sw, &[_][]const u8{"tbl"}, &[_]Value{.{ .string = "SD1010" }});
    try std.testing.expect(r.bool);

    var four = ast.Expr{ .int_lit = 4 };
    var two = ast.Expr{ .int_lit = 2 };
    var ss_args = [_]*ast.Expr{ &tbl, &four, &two };
    var ss = ast.Expr{ .call = .{ .name = "substr", .args = &ss_args } };
    const e = try constEval(a, &ss, &[_][]const u8{"tbl"}, &[_]Value{.{ .string = "SD1010" }});
    try std.testing.expectEqualStrings("01", e.string);
}

test "type-check and evaluate an if-expression with 3VL" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const pred = try parser.parseExprStr(a, "amount > 100", &diag);
    const sel = try parser.parseExprStr(a, "if(amount >= 100, 'yes', 'no')", &diag);

    const schema = types.Schema{ .fields = &.{.{ .name = "amount", .ty = Type.init(.int).asNullable() }} };
    var ctx = TypeCtx{ .schema = schema, .arena = a };
    try std.testing.expectEqual(types.TypeKind.bool, (try ctx.typeOf(pred)).kind);
    const sel_ty = try ctx.typeOf(sel);
    try std.testing.expectEqual(types.TypeKind.string, sel_ty.kind);

    const amt = try column.intColumn(a, &.{ 50, 150, null });
    var cols = [_]column.Column{amt};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 3 };

    const out = try evalColumn(a, sel, batch, sel_ty);
    try std.testing.expectEqualStrings("no", out.getValue(0).string);
    try std.testing.expectEqualStrings("yes", out.getValue(1).string);
    try std.testing.expectEqualStrings("no", out.getValue(2).string);
}

test "a date column compares on the vectorized path, and matches rowwise" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const days = [_]?i32{ 9130, 9131, 9132, null };
    var validity = try column.Bitmap.initFull(a, days.len);
    const store = try a.alloc(i32, days.len);
    for (days, 0..) |d, i| {
        if (d) |x| store[i] = x else {
            store[i] = 0;
            validity.setValid(i, false);
        }
    }
    const dcol = column.Column{
        .ty = Type.init(.date).asNullable(),
        .len = days.len,
        .validity = validity,
        .data = .{ .i32 = store },
    };
    const schema = types.Schema{ .fields = &.{.{ .name = "d", .ty = Type.init(.date).asNullable() }} };
    var cols = [_]column.Column{dcol};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = days.len };

    const sqlp = @import("../../lang/sql_parser.zig");
    const cases = [_]struct { src: []const u8, want: [4]?bool }{
        .{ .src = "d < '1995-01-01'", .want = .{ true, false, false, null } },
        .{ .src = "d > '1995-01-01'", .want = .{ false, false, true, null } },
        .{ .src = "d <= '1995-01-01'", .want = .{ true, true, false, null } },
        .{ .src = "d >= '1995-01-01'", .want = .{ false, true, true, null } },
        .{ .src = "d = '1995-01-01'", .want = .{ false, true, false, null } },
        .{ .src = "d <> '1995-01-01'", .want = .{ true, false, true, null } },
    };
    for (cases) |tc| {
        var diag: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try sqlp.parseExprStr(a, tc.src, &diag);
        _ = evalVecNode(a, e, batch) catch |err| {
            std.debug.print("expr de-vectorized: {s}: {s}\n", .{ tc.src, @errorName(err) });
            return err;
        };
        const out = try evalColumn(a, e, batch, Type.init(.bool).asNullable());
        for (tc.want, 0..) |w, i| {
            const got = out.getValue(i);
            if (w) |b| {
                try std.testing.expectEqual(b, got.bool);
            } else {
                try std.testing.expect(got.isNull());
            }
            const rw = try evalRow(a, e, batch, i);
            if (w) |b| try std.testing.expectEqual(b, rw.bool) else try std.testing.expect(rw.isNull());
        }
    }

    var d2: sqlp.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const bad = try sqlp.parseExprStr(a, "d < 'not-a-date'", &d2);
    try std.testing.expectError(error.TypeMismatch, evalColumn(a, bad, batch, Type.init(.bool).asNullable()));
}

test "vectorized kernels match the rowwise evaluator" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const x = try column.intColumn(a, &.{ 10, 20, null, 40, 0 });
    const y = try column.intColumn(a, &.{ 3, null, 7, 8, 5 });
    const schema = types.Schema{ .fields = &.{
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
        .{ .name = "y", .ty = Type.init(.int).asNullable() },
    } };
    var cols = [_]column.Column{ x, y };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 5 };

    const exprs = [_]struct { src: []const u8, vectorized: bool }{
        .{ .src = "x + y", .vectorized = true },
        .{ .src = "x * y - 1", .vectorized = true },
        .{ .src = "x / y", .vectorized = true },
        .{ .src = "x > y", .vectorized = true },
        .{ .src = "x >= 10 and y < 8", .vectorized = true },
        .{ .src = "x == 40 or y == 5", .vectorized = true },
        .{ .src = "if(x > y, x, y)", .vectorized = true },
        .{ .src = "-x", .vectorized = true },
        .{ .src = "x is null", .vectorized = true },
        .{ .src = "if(x > 1000, y / 0, x)", .vectorized = true },
        .{ .src = "if(x < 1000 or x is null, x, y / 0)", .vectorized = true },
        .{ .src = "case when x > 1000 then y / 0 when y > 1000 then x / 0 else x + y end", .vectorized = true },
        .{ .src = "case when x >= 0 or x is null then x when y > 0 then y / 0 else y / 0 end", .vectorized = true },
        .{ .src = "if(x != 0, y / x, 0)", .vectorized = false },
        .{ .src = "x != 0 and y / x > 1", .vectorized = false },
        .{ .src = "x == 0 or y / x > 1", .vectorized = false },
    };
    for (exprs) |tc| {
        const body = tc.src;
        var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, body, &diag);
        var ctx = TypeCtx{ .schema = schema, .arena = a };
        const ty = try ctx.typeOf(e);

        if (tc.vectorized) {
            _ = evalVecNode(a, e, batch) catch |err| {
                std.debug.print("expr de-vectorized: {s}: {s}\n", .{ body, @errorName(err) });
                return err;
            };
        }

        const vec = try evalColumn(a, e, batch, ty);
        const rowwise = try evalColumnRowwise(a, e, batch, ty);
        try std.testing.expectEqual(rowwise.len, vec.len);
        var i: usize = 0;
        while (i < vec.len) : (i += 1) {
            const want = rowwise.getValue(i);
            const got = vec.getValue(i);
            try std.testing.expectEqual(want.isNull(), got.isNull());
            if (!want.isNull()) {
                if (compareValues(want, got)) |ord| {
                    try std.testing.expect(ord == .eq);
                } else try std.testing.expect(false);
            }
        }
    }
}

test "float comparisons on the vector lanes order NaN and signed zero as the row path does" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const nan = std.math.nan(f64);
    const inf = std.math.inf(f64);
    const fs = [_]?f64{ nan, -0.0, 0.0, 1.5, null, nan, -inf, 2 };
    const gs = [_]?f64{ nan, 0.0, nan, 1.5, 2, -inf, nan, null };
    var fb = column.Builder.init(a, Type.init(.float).asNullable());
    var gb = column.Builder.init(a, Type.init(.float).asNullable());
    for (fs, gs) |f, g| {
        try fb.append(if (f) |x| .{ .float = x } else .null);
        try gb.append(if (g) |x| .{ .float = x } else .null);
    }
    const x = try column.intColumn(a, &.{ 1, 0, 0, 2, 3, null, 7, 2 });
    const schema = types.Schema{ .fields = &.{
        .{ .name = "f", .ty = Type.init(.float).asNullable() },
        .{ .name = "g", .ty = Type.init(.float).asNullable() },
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
    } };
    var cols = [_]column.Column{ try fb.finish(), try gb.finish(), x };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = fs.len };
    try @import("testing_util.zig").expectVecMatchesRows(a, batch, &.{
        "f < g",   "f <= g",  "f = g",         "f <> g",  "f > g",  "f >= g",
        "f = 0e0", "f < 0e0", "0.5e0 >= f",    "f > x",   "x <= f", "x = f",
        "x < 2",   "2 >= x",  "f = 0.0 / 0e0", "1e0 < 2",
    }, true);
}

test "a constant and an IF or CASE with a constant arm come out as the row path's values" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    var db = column.Builder.init(a, Type.decimal(10, 2).asNullable());
    const words = [_]?[]const u8{ "apple", null, "", "kiwi", "banana split", null, "x" };
    for (words, 0..) |w, i| {
        try sb.append(if (w) |s| .{ .string = s } else .null);
        try db.append(if (i == 3) .null else .{ .decimal = .{ .unscaled = @as(i128, @intCast(i)) * 15, .scale = if (i % 2 == 0) 2 else 1 } });
    }
    const x = try column.intColumn(a, &.{ 1, 2, 3, null, 5, 6, 7 });
    const schema = types.Schema{ .fields = &.{
        .{ .name = "s", .ty = Type.init(.string).asNullable() },
        .{ .name = "d", .ty = Type.decimal(10, 2).asNullable() },
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
    } };
    var cols = [_]column.Column{ try sb.finish(), try db.finish(), x };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = words.len };
    try @import("testing_util.zig").expectVecMatchesRows(a, batch, &.{
        "'x'",                                                    "''",
        "42",                                                     "2.50",
        "true",                                                   "if(x > 2, s, 'neg')",
        "if(x > 2, 'pos', s)",                                    "if(x > 2, s, null)",
        "if(x > 2, x, 0)",                                        "if(x > 2, d, 1.5)",
        "case when x > 5 then 'a' when x > 2 then s else '' end", "case when x > 3 then x else 7 end",
    }, true);
    try @import("testing_util.zig").expectVecMatchesRows(a, batch, &.{"null"}, false);
}

test "vectorized string kernels match the rowwise evaluator" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    try sb.append(.{ .string = "  Apple " });
    try sb.append(.null);
    try sb.append(.{ .string = "banana" });
    try sb.append(.{ .string = "" });
    try sb.append(.{ .string = "Cherry pie" });
    const s = try sb.finish();
    const x = try column.intColumn(a, &.{ 1, 2, null, 4, 5 });
    const schema = types.Schema{ .fields = &.{
        .{ .name = "s", .ty = Type.init(.string).asNullable() },
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
    } };
    var cols = [_]column.Column{ s, x };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 5 };

    const exprs = [_][]const u8{
        "upper(s)",
        "lower(s)",
        "trim(s)",
        "length(s)",
        "concat(s, '-', s)",
        "starts_with(s, 'b')",
        "ends_with(s, 'e')",
        "contains(s, 'an')",
        "like(s, '%an%')",
        "substr(s, 2, 3)",
        "replace(s, 'an', 'AN')",
        "coalesce(s, 'fallback')",
        "if(contains(s, 'p'), upper(s), s)",
        "length(trim(s)) > 5 and contains(s, 'e')",
    };
    for (exprs) |body| {
        var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, body, &diag);
        var ctx = TypeCtx{ .schema = schema, .arena = a };
        const ty = try ctx.typeOf(e);

        _ = evalVecNode(a, e, batch) catch |err| {
            std.debug.print("expr de-vectorized: {s}: {s}\n", .{ body, @errorName(err) });
            return err;
        };

        const vec = try evalColumn(a, e, batch, ty);
        const rowwise = try evalColumnRowwise(a, e, batch, ty);
        try std.testing.expectEqual(rowwise.len, vec.len);
        var i: usize = 0;
        while (i < vec.len) : (i += 1) {
            const want = rowwise.getValue(i);
            const got = vec.getValue(i);
            try std.testing.expectEqual(want.isNull(), got.isNull());
            if (!want.isNull()) {
                if (compareValues(want, got)) |ord| {
                    try std.testing.expect(ord == .eq);
                } else try std.testing.expect(false);
            }
        }
    }
}

test "bitwise operators and hex builtins" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const schema = types.Schema{ .fields = &.{
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
        .{ .name = "s", .ty = Type.init(.string) },
    } };
    const x = try column.intColumn(a, &.{ -8, null });
    var sb = column.Builder.init(a, Type.init(.string));
    try sb.append(.{ .string = "0xFF" });
    try sb.append(.{ .string = "ff" });
    var cols = [_]column.Column{ x, try sb.finish() };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 2 };

    const S = struct {
        fn checked(al: std.mem.Allocator, sch: types.Schema, src: []const u8) !struct { *ast.Expr, Type } {
            var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const e = try parser.parseExprStr(al, src, &diag);
            var ctx = TypeCtx{ .schema = sch, .arena = al };
            return .{ e, try ctx.typeOf(e) };
        }
    };

    const ints = [_]struct { src: []const u8, want: i64 }{
        .{ .src = "1 | 2 & 3", .want = 3 },
        .{ .src = "6 & 3", .want = 2 },
        .{ .src = "6 ^ 3", .want = 5 },
        .{ .src = "1 + 1 << 2", .want = 8 },
        .{ .src = "~0", .want = -1 },
        .{ .src = "~x", .want = 7 },
        .{ .src = "x >> 1", .want = -4 },
        .{ .src = "1 << 63 >> 63", .want = -1 },
        .{ .src = "1 << 64", .want = 0 },
        .{ .src = "8 << -1", .want = 0 },
        .{ .src = "8 >> 100", .want = 0 },
        .{ .src = "x >> 100", .want = -1 },
        .{ .src = "x >> -1", .want = 0 },
        .{ .src = "bit_count(255)", .want = 8 },
        .{ .src = "bit_count(~0)", .want = 64 },
        .{ .src = "bit_count(0)", .want = 0 },
        .{ .src = "from_hex('ff')", .want = 255 },
        .{ .src = "from_hex('0xFF')", .want = 255 },
        .{ .src = "from_hex(s)", .want = 255 },
        .{ .src = "from_hex(to_hex(x))", .want = -8 },
        .{ .src = "from_hex(to_hex(0))", .want = 0 },
    };
    for (ints) |c| {
        const e, const t = try S.checked(a, schema, c.src);
        try std.testing.expectEqual(types.TypeKind.int, t.kind);
        const col = try evalColumn(a, e, batch, t);
        try std.testing.expectEqual(c.want, col.getValue(0).int);
        try std.testing.expectEqual(c.want, (try evalRow(a, e, batch, 0)).int);
    }

    const hex = [_]struct { src: []const u8, want: []const u8 }{
        .{ .src = "to_hex(255)", .want = "ff" },
        .{ .src = "to_hex(0)", .want = "0" },
        .{ .src = "to_hex(-1)", .want = "ffffffffffffffff" },
        .{ .src = "to_hex(x)", .want = "fffffffffffffff8" },
    };
    for (hex) |c| {
        const e, const t = try S.checked(a, schema, c.src);
        try std.testing.expectEqual(types.TypeKind.string, t.kind);
        const col = try evalColumn(a, e, batch, t);
        try std.testing.expectEqualStrings(c.want, col.getValue(0).string);
    }

    const nulls = [_][]const u8{ "x & 1", "x | 1", "x ^ 1", "x << 1", "x >> 1", "~x", "bit_count(x)", "to_hex(x)", "from_hex(to_hex(x))" };
    for (nulls) |src| {
        const e, const t = try S.checked(a, schema, src);
        try std.testing.expect(t.nullable);
        try std.testing.expect((try evalColumn(a, e, batch, t)).getValue(1).isNull());
        try std.testing.expect((try evalRow(a, e, batch, 1)).isNull());
    }

    {
        const pair = try S.checked(a, schema, "x & 1");
        try std.testing.expectError(error.Unsupported, evalVecNode(a, pair[0], batch));
        const v = try evalVec(a, pair[0], batch);
        try std.testing.expect(v == .col and v.col.ty.kind == .int);
        try std.testing.expectEqual(@as(i64, 0), v.col.getValue(0).int);
        try std.testing.expect(v.col.getValue(1).isNull());
    }

    for ([_][]const u8{ "from_hex('zz')", "from_hex('')", "from_hex('0x')", "from_hex('1ffffffffffffffff')" }) |src| {
        const e, const t = try S.checked(a, schema, src);
        try std.testing.expectError(error.CastFailed, evalRow(a, e, batch, 0));
        try std.testing.expectError(error.CastFailed, evalColumn(a, e, batch, t));
    }

    for ([_][]const u8{ "s & 1", "1.5 & 1", "1 << 1.5", "~s", "bit_count(s)", "to_hex(s)", "from_hex(1)" }) |src| {
        var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, src, &diag);
        var ctx = TypeCtx{ .schema = schema, .arena = a };
        try std.testing.expectError(error.TypeError, ctx.typeOf(e));
    }
}

test "division and modulo by zero raise DivByZero for every numeric kind" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = Type.init(.int).asNullable() }} };
    const x = try column.intColumn(a, &.{ 6, null });
    var cols = [_]column.Column{x};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 2 };

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var zero = ast.Expr{ .int_lit = 0 };
    var div = ast.Expr{ .binary = .{ .op = .div, .l = &fx, .r = &zero } };
    var mod = ast.Expr{ .binary = .{ .op = .mod, .l = &fx, .r = &zero } };
    try std.testing.expectError(error.DivByZero, evalColumn(a, &div, batch, Type.init(.int).asNullable()));
    try std.testing.expectError(error.DivByZero, evalRow(a, &div, batch, 0));
    try std.testing.expectError(error.DivByZero, evalRow(a, &mod, batch, 0));

    var fzero = ast.Expr{ .float_lit = 0.0 };
    var fdiv = ast.Expr{ .binary = .{ .op = .div, .l = &fx, .r = &fzero } };
    try std.testing.expectError(error.DivByZero, evalColumn(a, &fdiv, batch, Type.init(.float).asNullable()));
    var dzero = ast.Expr{ .dec_lit = .{ .unscaled = 0, .scale = 1 } };
    var ddiv = ast.Expr{ .binary = .{ .op = .div, .l = &fx, .r = &dzero } };
    try std.testing.expectError(error.DivByZero, evalColumn(a, &ddiv, batch, Type.decimal(38, 16).asNullable()));
}

test "an INT column against a decimal constant compares exactly on the int lane, either side" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = Type.init(.int).asNullable() }} };
    const x = try column.intColumn(a, &.{ -3, -2, -1, 0, 1, 2, 3, null });
    var cols = [_]column.Column{x};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 8 };
    const ops = [_][]const u8{ "<", "<=", ">", ">=", "=", "<>" };
    const lits = [_][]const u8{ "-1.5", "2.0", "0.5", "-2", "99999999999999999999.5" };
    for (ops) |op| for (lits) |lit| for ([_]bool{ false, true }) |flip| {
        const src = if (flip) try std.fmt.allocPrint(a, "{s} {s} x", .{ lit, op }) else try std.fmt.allocPrint(a, "x {s} {s}", .{ op, lit });
        var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, src, &diag);
        const got = try evalColumn(a, e, batch, Type.init(.bool).asNullable());
        for (0..batch.len) |i| {
            const want = try evalRow(a, e, batch, i);
            const have = got.getValue(i);
            try std.testing.expectEqual(want.isNull(), have.isNull());
            if (!want.isNull()) try std.testing.expectEqual(want.bool, have.bool);
        }
    };
}

test "evalColumn over an empty batch yields an empty column" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = Type.init(.int) }} };
    const x = try column.intColumn(a, &.{});
    var cols = [_]column.Column{x};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 0 };

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var one = ast.Expr{ .int_lit = 1 };
    var plus = ast.Expr{ .binary = .{ .op = .add, .l = &fx, .r = &one } };
    const out = try evalColumn(a, &plus, batch, Type.init(.int));
    try std.testing.expectEqual(@as(usize, 0), out.len);
}

test "try_cast yields null exactly where cast raises" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "try_cast('3' as int)")).int);
    try std.testing.expect((try evalLit(a, "try_cast('x' as int)")).isNull());
    try std.testing.expectError(error.CastFailed, evalLit(a, "cast('x' as int)"));

    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try parser.parseExprStr(a, "try_cast(s as int)", &diag);
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = Type.init(.string) }} };
    var ctx = TypeCtx{ .schema = schema, .arena = a };
    const ty = try ctx.typeOf(e);
    try std.testing.expectEqual(types.TypeKind.int, ty.kind);
    try std.testing.expect(ty.nullable);

    var sb = column.Builder.init(a, Type.init(.string));
    try sb.append(.{ .string = "3" });
    try sb.append(.{ .string = "x" });
    var cols = [_]column.Column{try sb.finish()};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 2 };
    const out = try evalColumn(a, e, batch, ty);
    try std.testing.expectEqual(@as(i64, 3), out.getValue(0).int);
    try std.testing.expect(out.getValue(1).isNull());
}

const TestSum = struct {
    sum: i256 = 0,
    nvalid: usize = 0,
    scale: u8,

    pub fn put(self: *TestSum, _: usize, d: Decimal) VecError!void {
        try addAtScale(&self.sum, d, self.scale);
        self.nvalid += 1;
    }
};

fn testSum(a: std.mem.Allocator, e: *const ast.Expr, batch: Batch, scale: u8) EvalError!?TestSum {
    var sink = TestSum{ .scale = scale };
    return if (try decFold(a, e, batch, &sink)) sink else null;
}

test "decFold declines a non-decimal expression before evaluating it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = Type.init(.int) }} };
    var xs = [_]?i64{ std.math.maxInt(i64), 2 };
    var cols = [_]column.Column{try column.intColumn(a, &xs)};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 2 };
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    for ([_][]const u8{ "x * 2", "x * 2.5e0", "x || 'a'" }) |src| {
        try std.testing.expect((try testSum(a, try parser.parseExprStr(a, src, &diag), batch, 2)) == null);
    }
    const got = (try testSum(a, try parser.parseExprStr(a, "-1.25 - x", &diag), batch, 2)).?;
    try std.testing.expectEqual(@as(usize, 2), got.nvalid);
    try std.testing.expectEqual(@as(i256, -(@as(i256, std.math.maxInt(i64)) + 2) * 100 - 250), got.sum);
}

test "decimal arithmetic and comparisons on the vector lanes match the row path, values and errors" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const dec_ty = Type.decimal(38, 2).asNullable();
    const schema = types.Schema{ .fields = &.{
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
        .{ .name = "d", .ty = dec_ty },
        .{ .name = "e", .ty = dec_ty },
    } };
    const top: i128 = std.math.powi(i128, 10, 38) catch unreachable;
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rnd = prng.random();
    const exprs = [_][]const u8{
        "x * 0.5",                                          "0.5 * x",                                      "x * 1.25 + 3",
        "x - 0.25",                                         "-1.25 - x",                                    "x % 7.5",
        "x % 0.00",                                         "d * 2",                                        "d * x",
        "d + e",                                            "d - e",                                        "d * e",
        "d % e",                                            "d % -3.5",                                     "e + 99999999999999999999999999999999.99",
        "x * 0.00000000000000000000000000000000001",        "d * 0.00000000000000000000000000000000000001", "x + 0.0000000000000000000001",
        "d * -1",                                           "x * 9999999999999999999999.5",                 "x * 0.5 > 100",
        "d > 2.5",                                          "2.5 < d",                                      "d = 1.5",
        "d <> 1.505",                                       "d >= x",                                       "d <= -0.001",
        "e < 3",                                            "d = 100000000000000000000000000000000000.5",   "100 < x * 0.5",
        "x * 1.25 + 3 >= 50",                               "d * 2 = 5",                                    "d + e < -3.5",
        "d * 0.00000000000000000000000000000000000001 > 0", "x % 7.5 <> 2",                                 "x % 0.00 > 1",
        "e - x <= 0.001",                                   "x * d",                                        "x + e",
        "1.5 + d",                                          "1 - d",                                        "0.5 * x * d",
    };
    for (0..2) |round| {
        const wide = round == 1;
        const n = 160;
        var xs: [n]?i64 = undefined;
        var db = column.Builder.init(a, dec_ty);
        var eb = column.Builder.init(a, dec_ty);
        for (0..n) |i| {
            xs[i] = switch (rnd.uintLessThan(u8, 10)) {
                0 => null,
                1 => if (wide) std.math.minInt(i64) else 0,
                2 => if (wide) std.math.maxInt(i64) else -1,
                else => if (wide) rnd.int(i64) else rnd.intRangeAtMost(i64, -100_000, 100_000),
            };
            for ([_]*column.Builder{ &db, &eb }) |b| {
                const pick = rnd.uintLessThan(u8, 12);
                if (pick == 0) {
                    try b.append(.null);
                    continue;
                }
                const scale: u8 = switch (pick) {
                    1 => 0,
                    2 => 5,
                    else => 2,
                };
                const unscaled: i128 = if (!wide)
                    rnd.intRangeAtMost(i128, -10_000_000, 10_000_000)
                else switch (pick % 4) {
                    0 => top - 1,
                    1 => -(top - 1),
                    else => rnd.intRangeAtMost(i128, -(top - 1), top - 1),
                };
                try b.append(.{ .decimal = .{ .unscaled = unscaled, .scale = scale } });
            }
        }
        var cols = [_]column.Column{ try column.intColumn(a, &xs), try db.finish(), try eb.finish() };
        const batch = Batch{ .schema = &schema, .columns = &cols, .len = n };
        for (exprs) |src| {
            var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const e = try parser.parseExprStr(a, src, &diag);
            var ctx = TypeCtx{ .schema = schema, .arena = a };
            const ty = try ctx.typeOf(e);
            if (evalVecNode(a, e, batch)) |_| {} else |err| try std.testing.expect(err != error.Unsupported);
            const got = evalColumn(a, e, batch, ty) catch |err| {
                const first = for (0..n) |i| {
                    _ = evalRow(a, e, batch, i) catch |row_err| break row_err;
                } else return error.TestUnexpectedResult;
                try std.testing.expectEqual(first, err);
                if (ty.kind == .decimal) try std.testing.expectError(first, testSum(a, e, batch, ty.scale));
                continue;
            };
            var sum: ?i256 = 0;
            var nvalid: usize = 0;
            for (0..n) |i| {
                const want = try evalRow(a, e, batch, i);
                const have = got.getValue(i);
                try std.testing.expectEqual(want.isNull(), have.isNull());
                if (want.isNull()) continue;
                switch (want) {
                    .bool => |w| try std.testing.expectEqual(w, have.bool),
                    .decimal => |w| {
                        try std.testing.expectEqual(w.unscaled, have.decimal.unscaled);
                        try std.testing.expectEqual(w.scale, have.decimal.scale);
                        nvalid += 1;
                        if (sum) |acc| sum = if (rescaleTo(w, ty.scale)) |x| acc + x.unscaled else null;
                    },
                    else => return error.TestUnexpectedResult,
                }
            }
            if (ty.kind != .decimal) continue;
            if (sum) |want| {
                const got_sum = (try testSum(a, e, batch, ty.scale)).?;
                try std.testing.expectEqual(want, got_sum.sum);
                try std.testing.expectEqual(nvalid, got_sum.nvalid);
            } else try std.testing.expectError(error.IntOverflow, testSum(a, e, batch, ty.scale));
        }
    }
}

test "an error only an untaken branch or a short-circuited side would raise fails no row" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
        .{ .name = "y", .ty = Type.init(.int).asNullable() },
    } };
    var xs = [_]?i64{ 5, 9_000_000_000_000_000_000 };
    var ys = [_]?i64{ 0, 2 };
    var cols = [_]column.Column{ try column.intColumn(a, &xs), try column.intColumn(a, &ys) };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 2 };
    const cases = [_]struct { src: []const u8, want: [2]i64 }{
        .{ .src = "case when y = 0 then 0 when x / y > 1 then 1 else 2 end", .want = .{ 0, 1 } },
        .{ .src = "if(x > 100, 0, x * 10)", .want = .{ 50, 0 } },
        .{ .src = "case when x > 100 then 0 else x * 10 end", .want = .{ 50, 0 } },
    };
    for (cases) |c| {
        var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const e = try parser.parseExprStr(a, c.src, &diag);
        var ctx = TypeCtx{ .schema = schema, .arena = a };
        const col = try evalColumn(a, e, batch, try ctx.typeOf(e));
        for (c.want, 0..) |w, i| try std.testing.expectEqual(w, col.getValue(i).int);
    }
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const or_e = try parser.parseExprStr(a, "y = 2 or x * 10 > 0", &diag);
    const ored = try evalColumn(a, or_e, batch, Type.init(.bool).asNullable());
    for (0..2) |i| try std.testing.expect(ored.getValue(i).bool);
    const fails = try parser.parseExprStr(a, "x * 10", &diag);
    try std.testing.expectError(error.IntOverflow, evalColumn(a, fails, batch, Type.init(.int).asNullable()));
}

test "an all-null column carrying an empty dictionary compares to null, never reading an entry it lacks" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = Type.init(.string).asNullable() }} };
    var b = column.Builder.init(a, Type.init(.string).asNullable());
    for (0..3) |_| try b.append(.null);
    var c = try b.finish();
    const codes = [_]u32{ 0, 0, 0 };
    const d = column.Column.Dict{ .values = &.{}, .codes = &codes, .id = 9 };
    c.dict = &d;
    var cols = [_]column.Column{c};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 3 };
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try parser.parseExprStr(a, "s = 'x'", &diag);
    const got = try evalColumn(a, e, batch, Type.init(.bool).asNullable());
    for (0..3) |i| try std.testing.expect(got.getValue(i).isNull());
}

test "an IN list over an expression evaluates it once and matches the row path, nulls and NOT IN included" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    for ([_]?[]const u8{ "13-555", null, "31-000", "99-1", "", "18-x" }) |v| try sb.append(if (v) |t| .{ .string = t } else .null);
    const x = try column.intColumn(a, &.{ 1, 2, null, 4, 5, 6 });
    const schema = types.Schema{ .fields = &.{
        .{ .name = "s", .ty = Type.init(.string).asNullable() },
        .{ .name = "x", .ty = Type.init(.int).asNullable() },
    } };
    var cols = [_]column.Column{ try sb.finish(), x };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 6 };
    try @import("testing_util.zig").expectVecMatchesRows(a, batch, &.{
        "substr(s, 1, 2) IN ('13', '31', '23', '18')",
        "substr(s, 1, 2) NOT IN ('13', '31', '23', '18')",
        "substr(s, 1, 2) IN ('13', NULL, '31')",
        "substr(s, 1, 2) NOT IN ('13', NULL, '31')",
        "x * 2 IN (2, 8, 12)",
        "x IN (1, 4, 6) OR x = 2",
        "x + 1 IN (2.0, 5, 7)",
    }, true);
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try parser.parseExprStr(a, "substr(s, 1, 2) IN ('13', '31', '23')", &diag);
    try std.testing.expect(try inListVec(a, e.binary, batch) != null);
}
