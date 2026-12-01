//! The elementary math functions: logarithms and exponentials, trigonometry,
//! integer number theory, the float class tests and `width_bucket`. An argument
//! outside a function's domain answers NULL, as `sqrt(-1)` does; a float that
//! overflows is IEEE `inf`, as `power` gives; an integer that overflows is an
//! error, as `abs` raises; `width_bucket` refuses what PostgreSQL's refuses.

const std = @import("std");
const Cx = @import("scalar.zig").Cx;
const EvalError = @import("../eval.zig").EvalError;
const Batch = @import("../batch.zig").Batch;
const Decimal = @import("../value.zig").Decimal;
const TypeCtx = @import("../eval.zig").TypeCtx;
const TypeError = @import("../eval.zig").TypeError;
const Value = @import("../value.zig").Value;
const Vec = @import("vec.zig").Vec;
const VecError = @import("vec.zig").VecError;
const ast = @import("../../lang/ast.zig");
const pow10_i256 = @import("../../base/decimal.zig").pow10_i256;
const failWith = @import("support.zig").failWith;
const scalar = @import("scalar.zig");
const types = @import("../../lang/types.zig");

/// A real function of one number as a FLOAT, NULL where `f` answers null.
fn Real(comptime f: fn (f64) ?f64) type {
    return struct {
        pub const args = .{.num};
        pub const signature = "(x)";
        pub const may_null = true;
        pub fn apply(_: Cx, x: f64) EvalError!?f64 {
            return f(x);
        }
    };
}

/// A real function of two numbers as a FLOAT, NULL where `f` answers null.
fn Real2(comptime sig: []const u8, comptime f: fn (f64, f64) ?f64) type {
    return struct {
        pub const args = .{ .num, .num };
        pub const signature = sig;
        pub const may_null = true;
        pub fn apply(_: Cx, a: f64, b: f64) EvalError!?f64 {
            return f(a, b);
        }
    };
}

fn positive(comptime f: fn (f64) f64) fn (f64) ?f64 {
    return struct {
        fn g(x: f64) ?f64 {
            return if (x > 0) f(x) else null;
        }
    }.g;
}

fn total(comptime f: fn (f64) f64) fn (f64) ?f64 {
    return struct {
        fn g(x: f64) ?f64 {
            return f(x);
        }
    }.g;
}

fn unit(comptime f: fn (f64) f64) fn (f64) ?f64 {
    return struct {
        fn g(x: f64) ?f64 {
            return if (x >= -1 and x <= 1) f(x) else null;
        }
    }.g;
}

fn exp(x: f64) f64 {
    return @exp(x);
}
fn ln(x: f64) f64 {
    return @log(x);
}
fn log10(x: f64) f64 {
    return @log10(x);
}
fn log2(x: f64) f64 {
    return @log2(x);
}
fn cbrt(x: f64) f64 {
    return std.math.cbrt(x);
}
fn sin(x: f64) f64 {
    return @sin(x);
}
fn cos(x: f64) f64 {
    return @cos(x);
}
fn tan(x: f64) f64 {
    return @tan(x);
}
fn asin(x: f64) f64 {
    return std.math.asin(x);
}
fn acos(x: f64) f64 {
    return std.math.acos(x);
}
fn atan(x: f64) f64 {
    return std.math.atan(x);
}
fn degrees(x: f64) f64 {
    return x * (180.0 / std.math.pi);
}
fn radians(x: f64) f64 {
    return x * (std.math.pi / 180.0);
}

fn cot(x: f64) ?f64 {
    const t = @tan(x);
    return if (t == 0) null else 1 / t;
}

/// `log(b, x)`: NULL for a base that is not positive or is 1, or an `x` not positive.
fn logBase(b: f64, x: f64) ?f64 {
    if (b <= 0 or b == 1 or x <= 0) return null;
    return @log(x) / @log(b);
}

fn atan2(y: f64, x: f64) ?f64 {
    return std.math.atan2(y, x);
}

pub const Exp = Real(total(exp));
pub const Ln = Real(positive(ln));
pub const Log10 = Real(positive(log10));
pub const Log2 = Real(positive(log2));
pub const Log = Real2("(base, x)", logBase);
pub const Cbrt = Real(total(cbrt));
pub const Sin = Real(total(sin));
pub const Cos = Real(total(cos));
pub const Tan = Real(total(tan));
pub const Cot = Real(cot);
pub const Asin = Real(unit(asin));
pub const Acos = Real(unit(acos));
pub const Atan = Real(total(atan));
pub const Atan2 = Real2("(y, x)", atan2);
pub const Degrees = Real(total(degrees));
pub const Radians = Real(total(radians));

pub const Pi = struct {
    pub const args = .{};
    pub const signature = "()";
    pub fn apply(_: Cx) EvalError!f64 {
        return std.math.pi;
    }
};

/// `isnan`, `isinf` and `isfinite` over a number, by `class`.
pub fn Class(comptime class: enum { nan, inf, finite }) type {
    return struct {
        pub const args = .{.num};
        pub const signature = "(x)";
        pub fn apply(_: Cx, x: f64) EvalError!bool {
            return switch (class) {
                .nan => std.math.isNan(x),
                .inf => std.math.isInf(x),
                .finite => std.math.isFinite(x),
            };
        }
    };
}

/// The greatest common divisor, never negative; `gcd(0, 0)` is 0. One that is
/// 2^63 overflows.
pub const Gcd = struct {
    pub const args = .{ .exact_int, .exact_int };
    pub const signature = "(a, b)";
    pub fn apply(_: Cx, a: i64, b: i64) EvalError!i64 {
        return gcd(a, b);
    }
};

fn gcd(a: i64, b: i64) EvalError!i64 {
    var x: u64 = @abs(a);
    var y: u64 = @abs(b);
    while (y != 0) {
        const r = x % y;
        x = y;
        y = r;
    }
    return std.math.cast(i64, x) orelse error.IntOverflow;
}

/// The least common multiple, never negative; 0 when either is 0.
pub const Lcm = struct {
    pub const args = .{ .exact_int, .exact_int };
    pub const signature = "(a, b)";
    pub fn apply(_: Cx, a: i64, b: i64) EvalError!i64 {
        if (a == 0 or b == 0) return 0;
        const g = try gcd(a, b);
        const m = std.math.mul(i64, @divExact(a, g), b) catch return error.IntOverflow;
        return std.math.cast(i64, @abs(m)) orelse error.IntOverflow;
    }
};

/// `width_bucket(x, low, high, count)` as PostgreSQL numbers it: the bucket of
/// `count` equal ones from `low` up to `high` that `x` falls in, 1 to `count`, 0
/// below `low` and `count + 1` at or past `high`; with `low` above `high` the
/// buckets count down from `low`. It computes as PostgreSQL resolves the call: a
/// DECIMAL among `x`, `low` and `high` and no FLOAT make it numeric's, exact; any
/// other mix, INTs alone included, float8's. A `count` not above 0, equal bounds, a
/// NaN or an infinite bound fail the run, as they fail PostgreSQL's; `check`
/// refuses a literal count not above 0.
pub const WidthBucket = struct {
    pub const signature = BucketFloat.signature;
    pub const typing = scalar.typeRule(BucketFloat);

    pub fn eval(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch, row: usize) EvalError!Value {
        var given: [4]?Value = @splat(null);
        for (given[0..@min(given.len, c.args.len)], c.args[0..@min(given.len, c.args.len)]) |*g, e| g.* = try @import("row.zig").evalRow(arena, e, batch, row);
        var kinds: [3]?types.TypeKind = @splat(null);
        for (given[0..3], &kinds) |g, *k| k.* = if (g) |v| (if (v == .float) .float else if (v == .decimal) .decimal else null) else null;
        if (numeric(&kinds)) return scalar.Scalar(BucketExact).evalWith(arena, c, batch, row, &given);
        return scalar.Scalar(BucketFloat).evalWith(arena, c, batch, row, &given);
    }

    pub fn vec(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        var given: [4]?Vec = @splat(null);
        for (given[0..@min(given.len, c.args.len)], c.args[0..@min(given.len, c.args.len)]) |*g, e| g.* = try @import("vec.zig").evalVec(arena, e, batch);
        var kinds: [3]?types.TypeKind = @splat(null);
        for (given[0..3], &kinds) |g, *k| k.* = if (g) |v| scalar.vecType(v).kind else null;
        if (numeric(&kinds)) return scalar.Scalar(BucketExact).vecWith(arena, c, batch, &given, 0);
        return scalar.Scalar(BucketFloat).vecWith(arena, c, batch, &given, 0);
    }

    /// Whether PostgreSQL resolves the call to its numeric form: a DECIMAL among the
    /// operand and bounds, and no FLOAT.
    fn numeric(kinds: []const ?types.TypeKind) bool {
        var dec = false;
        for (kinds) |k| {
            if (k == .float) return false;
            if (k == .decimal) dec = true;
        }
        return dec;
    }
};

fn bucketCount(n: i64) EvalError!void {
    if (n <= 0) return failWith(error.CastFailed, "width_bucket: count must be greater than zero, got {d}", .{n});
}

fn sameBounds() EvalError {
    return failWith(error.CastFailed, "width_bucket: the lower bound cannot equal the upper bound", .{});
}

fn pastHigh(n: i64) EvalError!i64 {
    return std.math.add(i64, n, 1) catch error.IntOverflow;
}

/// float8's buckets, its arithmetic: a quotient rounding up to 1 stays in the last
/// bucket, and bounds whose difference overflows are halved first. Its arguments
/// type the call, a literal count not above 0 refused.
const BucketFloat = struct {
    pub const args = .{ .num, .num, .num, .exact_int };
    pub const signature = "(x, low, high, count)";
    pub fn check(self: *TypeCtx, c: ast.Expr.Call) TypeError!void {
        const n: ?i64 = switch (c.args[3].*) {
            .int_lit => |v| v,
            .unary => |u| if (u.op == .neg and u.e.* == .int_lit and u.e.int_lit >= 0) -u.e.int_lit else null,
            else => null,
        };
        if (n) |v| if (v <= 0) return self.err("`width_bucket` count must be greater than zero, got {d}", .{v});
    }
    pub fn apply(_: Cx, x: f64, lo: f64, hi: f64, n: i64) EvalError!i64 {
        try bucketCount(n);
        if (std.math.isNan(x) or std.math.isNan(lo) or std.math.isNan(hi))
            return failWith(error.CastFailed, "width_bucket: the operand and the bounds cannot be NaN", .{});
        if (std.math.isInf(lo) or std.math.isInf(hi))
            return failWith(error.CastFailed, "width_bucket: the lower and upper bounds must be finite", .{});
        if (lo == hi) return sameBounds();
        const up = lo < hi;
        if (if (up) x < lo else x > lo) return 0;
        if (if (up) x >= hi else x <= hi) return pastHigh(n);
        const nf: f64 = @floatFromInt(n);
        const span = if (up) hi - lo else lo - hi;
        const q = if (std.math.isFinite(span))
            (if (up) x - lo else lo - x) / span
        else
            (if (up) x / 2 - lo / 2 else lo / 2 - x / 2) / (if (up) hi / 2 - lo / 2 else lo / 2 - hi / 2);
        const r = nf * q;
        if (r >= nf) return n;
        const k: i64 = @intFromFloat(r);
        return @min(k, n - 1) + 1;
    }
};

/// numeric's buckets, exact: the bounds and `x` at one scale, `(x - low) * count`
/// divided by `high - low` and truncated. Values whose scales lie too far apart to
/// meet in 512 bits take float8's quotient. An INT is read as a DECIMAL of scale 0.
const BucketExact = struct {
    pub const args = .{ .dec, .dec, .dec, .exact_int };
    pub fn apply(cx: Cx, x: Decimal, lo: Decimal, hi: Decimal, n: i64) EvalError!i64 {
        try bucketCount(n);
        const up = switch (lo.order(hi)) {
            .eq => return sameBounds(),
            .lt => true,
            .gt => false,
        };
        if (x.order(lo) == (if (up) std.math.Order.lt else std.math.Order.gt)) return 0;
        const past = x.order(hi);
        if (past == .eq or past == (if (up) std.math.Order.gt else std.math.Order.lt)) return pastHigh(n);
        const s = @max(x.scale, lo.scale, hi.scale);
        const xw = widen(x, s) orelse return BucketFloat.apply(cx, x.toF64(), lo.toF64(), hi.toF64(), n);
        const lw = widen(lo, s) orelse return BucketFloat.apply(cx, x.toF64(), lo.toF64(), hi.toF64(), n);
        const hw = widen(hi, s) orelse return BucketFloat.apply(cx, x.toF64(), lo.toF64(), hi.toF64(), n);
        const num = (if (up) xw - lw else lw - xw) * n;
        const k = @divTrunc(num, if (up) hw - lw else lw - hw);
        return @as(i64, @intCast(k)) + 1;
    }

    fn widen(d: Decimal, scale: u8) ?i512 {
        const by = scale - d.scale;
        if (by >= pow10_i256.len) return null;
        return @as(i512, d.unscaled) * pow10_i256[by];
    }
};

/// `n!`: NULL for a negative `n`, an overflow past 20!.
pub const Factorial = struct {
    pub const args = .{.exact_int};
    pub const signature = "(n)";
    pub const may_null = true;
    pub fn apply(_: Cx, n: i64) EvalError!?i64 {
        if (n < 0) return null;
        if (n > 20) return error.IntOverflow;
        var f: i64 = 1;
        var k: i64 = 2;
        while (k <= n) : (k += 1) f *= k;
        return f;
    }
};
