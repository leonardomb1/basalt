//! The vector kernels of the built-in functions that have one.

const Batch = @import("../batch.zig").Batch;
const Bitmap = @import("vec.zig").Bitmap;
const Str = @import("vec.zig").Str;
const Type = @import("../../lang/types.zig").Type;
const Vec = @import("vec.zig").Vec;
const VecError = @import("vec.zig").VecError;
const ast = @import("../../lang/ast.zig");
const column = @import("../column.zig");
const mkCol = @import("vec.zig").mkCol;
const std = @import("std");
const civil = @import("../../base/civil.zig");
const clockOf = @import("support.zig").clockOf;
const strArg = @import("vec.zig").strArg;
const asStr = @import("vec.zig").asStr;
const Filled = @import("vec.zig").Filled;
const Scalar = @import("scalar.zig").Scalar;
const allStamps = @import("scalar.zig").allStamps;
const copyBits = @import("vec.zig").copyBits;
const fn_scalar = @import("fn_scalar.zig");
const time = @import("time.zig");
const Match = @import("fn_scalar.zig").Match;
const Like = @import("strings.zig").Like;
const caseMapInto = @import("strings.zig").caseMapInto;
const simd = @import("../simd.zig");
const strAt = @import("vec.zig").strAt;
const compareVecs = @import("vec.zig").compareVecs;
const evalVec = @import("vec.zig").evalVec;
const pickVec = @import("vec.zig").pickVec;
const vecType = @import("scalar.zig").vecType;
const TypeKind = @import("../../lang/types.zig").TypeKind;

pub const vectorized = struct {
    pub fn now(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        _ = arena;
        _ = batch;
        return .{ .scalar = .{ .timestamp = clockOf(c) } };
    }

    pub fn today(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        _ = arena;
        _ = batch;
        return .{ .scalar = .{ .date = @intCast(civil.dayOf(clockOf(c))) } };
    }

    /// A column of new FLOATs in [0, 1), one a row, never one value for the batch.
    pub fn random(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        _ = c;
        var out = try Filled(f64).init(arena, batch.len);
        for (out.d) |*x| x.* = std.crypto.random.float(f64);
        return out.finish(Type.init(.float));
    }

    /// A percentile's values: its first argument's, as they are.
    pub fn percentile(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        return evalVec(arena, c.args[0], batch);
    }

    /// Packing has no kernel: it reads values of any kind, row by row.
    pub fn aggArgs(_: std.mem.Allocator, _: ast.Expr.Call, _: Batch) VecError!Vec {
        return error.Unsupported;
    }

    /// A list's or map's length per row, straight from its offsets.
    pub fn cardinality(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        const col = switch (try evalVec(arena, c.args[0], batch)) {
            .col => |x| x,
            .scalar => return error.Unsupported,
        };
        if (col.data != .nested or col.data.nested.body != .list) return error.Unsupported;
        const o = col.data.nested.body.list.offsets;
        const out = try arena.alloc(i64, col.len);
        for (out, 0..) |*x, r| x.* = o[r + 1] - o[r];
        const bm = try Bitmap.initFull(arena, col.len);
        @memcpy(bm.bits, col.validity.bits[0..bm.bits.len]);
        return .{ .col = column.Column.derived(Type.init(.int).asNullable(), col.len, bm, .{ .i64 = out }) };
    }

    pub fn coalesce(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        const n = batch.len;
        if (c.args.len == 0) return error.Unsupported;
        const parts = try arena.alloc(Str, c.args.len);
        for (c.args, parts) |a, *sp| sp.* = try strArg(arena, a, batch);
        var out = try column.BytesAppender.init(arena, n);
        var bm = try Bitmap.initFull(arena, n);
        var any = false;
        var i: usize = 0;
        rows: while (i < n) : (i += 1) {
            for (parts) |sp| {
                if (strAt(sp, i)) |sv| {
                    try out.push(sv);
                    continue :rows;
                }
            }
            try out.pushNull();
            bm.setValid(i, false);
            any = true;
        }
        return mkCol(Type.init(.string).withNull(any), n, bm, .{ .bytes = try out.finish() });
    }

    /// `s LIKE p` over a string column and one pattern, by `likeColumn`. Any other
    /// shape runs row by row, as `Match(.like)`.
    pub fn like(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        if (c.args.len != 2) return error.Unsupported;
        const sv = try evalVec(arena, c.args[0], batch);
        const pv = try evalVec(arena, c.args[1], batch);
        const str = asStr(sv);
        if (pv != .scalar or pv.scalar != .string or str == null or str.? != .col) {
            return Scalar(Match(.like)).vecWith(arena, c, batch, &.{ sv, pv }, 0);
        }
        return likeColumn(arena, str.?.col.d, str.?.col.v, sv.col.ty.nullable, pv.scalar.string, batch.len);
    }

    /// `s ILIKE p` over a string column and one pattern: the column's values and the
    /// pattern lowered as `lower()` lowers them, a value at a time, then `like`'s
    /// kernel over them. Any other shape runs row by row, as `Match(.ilike)`.
    pub fn ilike(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        if (c.args.len != 2) return error.Unsupported;
        const sv = try evalVec(arena, c.args[0], batch);
        const pv = try evalVec(arena, c.args[1], batch);
        const str = asStr(sv);
        if (pv != .scalar or pv.scalar != .string or str == null or str.? != .col) {
            return Scalar(Match(.ilike)).vecWith(arena, c, batch, &.{ sv, pv }, 0);
        }
        const d = str.?.col.d;
        const valid = str.?.col.v;
        const n = batch.len;
        var low = try column.BytesAppender.init(arena, n);
        for (0..n) |i| {
            if (valid.get(i)) try caseMapInto(&low.values, d.at(i), false);
            try low.endRow();
        }
        var pat = std.array_list.Managed(u8).init(arena);
        try caseMapInto(&pat, pv.scalar.string, false);
        return likeColumn(arena, try low.finish(), valid, sv.col.ty.nullable, pat.items, n);
    }

    /// `like`'s kernel, the pattern read once (`Like`): its longest piece is searched
    /// for across the batch's bytes at once, and only a row the piece lies wholly
    /// inside is matched, so a row without it is never visited.
    fn likeColumn(arena: std.mem.Allocator, d: column.Bytes, valid: Bitmap, nullable: bool, pattern: []const u8, n: usize) VecError!Vec {
        const l = Like.init(pattern);
        var out = try Filled(bool).init(arena, n);
        @memset(out.d, false);
        for (0..n) |i| if (!valid.get(i)) out.setNull(i);
        if (l.needle()) |nd| {
            const end: usize = @intCast(d.offsets[n]);
            var at: usize = @intCast(d.offsets[0]);
            var r: usize = 0;
            while (r < n) {
                const hit = simd.find(d.values[0..end], nd, at) orelse break;
                while (@as(usize, @intCast(d.offsets[r + 1])) <= hit) r += 1;
                if (hit + nd.len > @as(usize, @intCast(d.offsets[r + 1]))) {
                    at = hit + 1;
                    continue;
                }
                if (valid.get(r)) out.d[r] = l.match(d.at(r));
                r += 1;
                if (r < n) at = @intCast(d.offsets[r]);
            }
        } else for (0..n) |i| {
            if (valid.get(i)) out.d[i] = l.match(d.at(i));
        }
        var res = out.finish(Type.init(.bool));
        res.col.ty = Type.init(.bool).withNull(nullable or out.any);
        return res;
    }

    /// `extract` of one field over a DATE, TIME or TIMESTAMP column, the field picked
    /// once for the batch and a DATE read from its days, every one a midnight a
    /// timestamp holds (else the rows answer, as the row form checks each). Any
    /// other shape runs as `Extract`'s kernel.
    pub fn extract(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        if (c.args.len != 2) return error.Unsupported;
        const fv = try evalVec(arena, c.args[0], batch);
        const tv = try evalVec(arena, c.args[1], batch);
        if (fv == .scalar and fv.scalar == .string and tv == .col) if (time.timeField(fv.scalar.string)) |u| {
            const col = tv.col;
            const n = batch.len;
            const fast = switch (col.ty.kind) {
                .date => allStamps(col.data.i32[0..n]),
                .time, .timestamp => true,
                else => false,
            };
            if (fast) {
                var out = try Filled(i64).masked(arena, n, try copyBits(arena, col.validity, n));
                if (col.ty.kind == .date) time.extractDays(u, col.data.i32[0..n], out.d) else time.extractMicros(u, col.data.i64[0..n], out.d);
                return out.finish(Type.init(.int));
            }
        };
        return Scalar(fn_scalar.Extract).vecWith(arena, c, batch, &.{ fv, tv }, 0);
    }

    /// `strftime` of a DATE or TIMESTAMP column under one format: the format read
    /// once (`Layout`), each row's date worked out once, from its days for a DATE
    /// (every one a midnight a timestamp holds, else the rows answer), and written
    /// into room made once. Any other shape runs as `Strftime`'s kernel.
    pub fn strftime(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        if (c.args.len != 2) return error.Unsupported;
        const tv = try evalVec(arena, c.args[0], batch);
        const fv = try evalVec(arena, c.args[1], batch);
        if (tv == .col and fv == .scalar and fv.scalar == .string) if (time.Layout.init(fv.scalar.string)) |l| {
            const col = tv.col;
            const n = batch.len;
            switch (col.ty.kind) {
                .date => if (allStamps(col.data.i32[0..n])) return strftimeColumn(arena, l, col, true, n),
                .timestamp => return strftimeColumn(arena, l, col, false, n),
                else => {},
            }
        } else |_| {};
        return Scalar(fn_scalar.Strftime).vecWith(arena, c, batch, &.{ tv, fv }, 0);
    }

    /// `strftime`'s kernel: each valid row of `col`, its days or its instants,
    /// written under `l`.
    fn strftimeColumn(arena: std.mem.Allocator, l: time.Layout, col: column.Column, comptime days: bool, n: usize) VecError!Vec {
        var app = try column.BytesAppender.init(arena, n);
        try app.values.ensureTotalCapacity(n * l.usual);
        const bm = try copyBits(arena, col.validity, n);
        for (0..n) |i| {
            if (bm.get(i)) {
                try app.values.ensureUnusedCapacity(l.most);
                const day: i64 = if (days) col.data.i32[i] else civil.dayOf(col.data.i64[i]);
                const tod: i64 = if (days) 0 else civil.timeOfDay(col.data.i64[i]);
                app.values.items.len += l.write(app.values.unusedCapacitySlice(), day, tod);
            }
            try app.endRow();
        }
        return mkCol(Type.init(.string).withNull(!bm.allSet(n)), n, bm, .{ .bytes = try app.finish() });
    }

    /// NULL where `a = b`, else `a`, for operands of one kind (others run row by row).
    pub fn nullif(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
        const a = try evalVec(arena, c.args[0], batch);
        const b = try evalVec(arena, c.args[1], batch);
        const k = kindOf(a) orelse return error.Unsupported;
        if (kindOf(b) != k) return error.Unsupported;
        const take = try holds(arena, try compareVecs(arena, .eq, a, b, batch.len), batch.len);
        return typed(try pickVec(arena, take, .{ .scalar = .null }, a), vecType(a).asNullable());
    }

    /// The first of the greatest (or least) non-null arguments, for arguments of one
    /// kind (others run row by row).
    pub fn Extreme(comptime greatest: bool) type {
        return struct {
            pub fn vec(arena: std.mem.Allocator, c: ast.Expr.Call, batch: Batch) VecError!Vec {
                const n = batch.len;
                var acc: ?Vec = null;
                var ty: ?Type = null;
                for (c.args) |e| {
                    const v = try evalVec(arena, e, batch);
                    if (v == .scalar and v.scalar == .null) continue;
                    const k = kindOf(v) orelse return error.Unsupported;
                    ty = if (ty) |t| Type.unify(t, vecType(v)) orelse return error.Unsupported else vecType(v);
                    const cur = acc orelse {
                        acc = v;
                        continue;
                    };
                    if (kindOf(cur) != k) return error.Unsupported;
                    const wins = try holds(arena, try compareVecs(arena, if (greatest) .gt else .lt, v, cur, n), n);
                    for (wins, 0..) |*w, i| w.* = validAt(v, i) and (w.* or !validAt(cur, i));
                    acc = try pickVec(arena, wins, v, cur);
                }
                return typed(acc orelse return .{ .scalar = .null }, ty.?.asNullable());
            }
        };
    }
};

/// `v` with its column typed `ty`, as the typing rule types it.
fn typed(v: Vec, ty: Type) Vec {
    var out = v;
    if (out == .col) out.col.ty = ty;
    return out;
}

/// The kind of an operand the comparison kernels order as `compareValues` does.
fn kindOf(v: Vec) ?TypeKind {
    const k: TypeKind = switch (v) {
        .col => |col| col.ty.kind,
        .scalar => |s| switch (s) {
            .int => .int,
            .float => .float,
            .decimal => .decimal,
            .string => .string,
            .date => .date,
            .timestamp => .timestamp,
            else => return null,
        },
    };
    return switch (k) {
        .int, .float, .decimal, .string, .date, .timestamp => k,
        else => null,
    };
}

fn validAt(v: Vec, i: usize) bool {
    return switch (v) {
        .col => |col| col.validity.get(i),
        .scalar => |s| !s.isNull(),
    };
}

/// The rows where a comparison holds: true, not NULL.
fn holds(arena: std.mem.Allocator, v: Vec, n: usize) VecError![]bool {
    const out = try arena.alloc(bool, n);
    switch (v) {
        .scalar => |s| @memset(out, s == .bool and s.bool),
        .col => |col| {
            if (col.ty.kind != .bool) return error.Unsupported;
            for (out, col.data.b[0..n], 0..) |*o, x, i| o.* = x and col.validity.get(i);
        },
    }
    return out;
}
