//! Typed expression evaluation. `TypeCtx` resolves and type-checks an expression
//! against an input schema (filling `msg` and `span` on failure); `evalColumn`
//! evaluates an expression over a whole batch into a new column. Null handling
//! follows SQL three-valued logic: any null operand in a comparison/arithmetic
//! yields null; `and`/`or` use the 3VL truth tables; `is null` is total.
//!
//! Every scalar builtin is one `Builtin` entry (plan-time typing, row-wise
//! evaluator, optional whole-batch kernel) found by `lookupBuiltin`; the table is
//! re-exported by `exec/builtins.zig`. One internal call stays out of the table,
//! so neither Tab nor pushdown offers it: `__one_row(n, v)`, through which a
//! correlated scalar subquery yields `v` and fails when its row got `n` > 1 rows.
//! Check time catches what it can so a bad input fails `check`, not the run: a
//! literal regex pattern or `strftime` format is compiled, and a string literal
//! compared to a date/timestamp must be strict ISO, bending to the column's type
//! (never the reverse, so `'01/07/2013'` is an error instead of a text
//! comparison). A `$name` still present at typing time names nothing and is
//! never read as a column.
//!
//! Two evaluators. `evalVec` works on whole typed column slices with no per-row
//! `Value` boxing; a node it does not cover (bitwise ops, `try_cast`, most string
//! functions) is evaluated row-wise by itself and handed back as a column, so its
//! parent stays vectorized. The vector path is eager, so a value-dependent error
//! (zero divisor, failed cast) there is demoted to `Unsupported` and the
//! expression re-runs on the lazy row-wise `evalRow`, which raises it only for a
//! row that really takes the branch, and names that row. The row-wise evaluator
//! is the reference both paths must agree with. Temporal comparisons vectorize as
//! i64 lanes with the ISO literal parsed once per batch (row-wise they were 43x
//! slower than the same comparison on an int column).
//!
//! Numeric rules, each fixed after a wrong answer: i64 arithmetic is checked,
//! since the shipped ReleaseFast build makes overflow undefined (and `minInt / -1`
//! traps with SIGFPE); `%` takes the dividend's sign for ints, floats and
//! decimals alike; a literal with a point is a DECIMAL and DECIMAL `+ - * / %` is
//! exact on i128 unscaled integers (any float operand makes a float), so `1.1 +
//! 0.3` is not 1.4000000000000001, and `/` takes PostgreSQL's numeric scale. A
//! zero divisor fails for every kind, a float's too.
//! Every decimal rounding (casts, sinks, aggregates, `round`) is half away from
//! zero, as PostgreSQL does, and a float becomes a decimal through its 15
//! significant digits, so 12.345 rounds to 12.35. Floats order totally, NaN equal
//! to itself and above everything (PostgreSQL's rule), because `std.math.order`
//! reaches `unreachable` on NaN. Text functions count characters, not bytes; a
//! byte that does not start valid UTF-8 counts as one character, so non-UTF-8
//! text degrades to byte semantics. Generated strings are capped at
//! `max_str_bytes` (1 MiB).
//!
//! Per-thread state, since parallel lanes evaluate concurrently: `field_memo`
//! (column index per name, verified on every hit so a stale entry costs one
//! compare, never a wrong column), `RegexCache` (keyed by pattern bytes, not
//! address, because batch-arena patterns reuse addresses), and `fail_note`, the
//! human reason for the last builtin failure. A note is tied to the error code it
//! explains and dropped when evaluation restarts, so an error swallowed by
//! TRY_CAST or a fallback never lends its note to a later one.
//!
//! Rendering: `valueToString` spells a value as text; years before 0 print with
//! a sign.
//! Dates are day counts and timestamps microseconds since 1970-01-01.
//!
//! The evaluator's parts are in eval/: `vec.zig` and `row.zig` are the two
//! evaluators, `functions.zig` the built-in table with each function's typing,
//! row and vector forms in `fn_typing.zig`, `fn_row.zig` and `fn_vec.zig`;
//! `cast.zig`, `format.zig`, `time.zig` and `strings.zig` the value helpers, and
//! `support.zig` the shared caches, failure notes and value ordering. This file
//! keeps the types and `TypeCtx`, and re-exports the public API. Each part carries
//! the tests of its own code; `testing_util.zig` holds the helpers they share.

const std = @import("std");
const pagecache = @import("pagecache.zig");
const ast = @import("../lang/ast.zig");
const types = @import("../lang/types.zig");
const msgfmt = @import("../base/msgfmt.zig");
pub const Value = @import("value.zig").Value;
pub const Batch = @import("batch.zig").Batch;

const Type = types.Type;

pub const TypeError = error{ TypeError, OutOfMemory };
pub const EvalError = error{ CastFailed, DivByZero, TypeMismatch, IntOverflow, PatternTooComplex, InvalidJson, OutOfMemory };
const evalLit = @import("eval/testing_util.zig").evalLit;

/// Where an expression was written, as far as its columns and calls tell.
fn exprSpan(e: *const ast.Expr) ?ast.Span {
    return switch (e.*) {
        .field => |q| q.span,
        .call => |c| c.span,
        .cast => |c| exprSpan(c.e),
        .unary => |u| exprSpan(u.e),
        .binary => |b| joinSpans(exprSpan(b.l), exprSpan(b.r)),
        else => null,
    };
}

fn joinSpans(a: ?ast.Span, b: ?ast.Span) ?ast.Span {
    if (a != null and b != null) return .{ .start = a.?.start, .end = b.?.end };
    return a orelse b;
}

/// A comparison operand as the message names it: a column, a literal, else its kind
/// (a column the parser named `__…` stands for an expression the query wrote).
fn operandText(arena: std.mem.Allocator, e: *const ast.Expr) error{OutOfMemory}![]const u8 {
    return switch (e.*) {
        .field => |q| if (std.mem.startsWith(u8, lastPart(q), "__")) "an expression" else try std.fmt.allocPrint(arena, "`{s}{s}`", .{ if (q.dollar) "$" else "", lastPart(q) }),
        .str_lit => |v| try std.fmt.allocPrint(arena, "'{s}'", .{v}),
        .int_lit => |v| try std.fmt.allocPrint(arena, "{d}", .{v}),
        .float_lit => |v| try std.fmt.allocPrint(arena, "{e}", .{v}),
        .dec_lit => |d| try formatDecimal(arena, d.unscaled, d.scale),
        .bool_lit => |v| if (v) "true" else "false",
        .call => |c| try std.fmt.allocPrint(arena, "`{s}(…)`", .{c.name}),
        else => "an expression",
    };
}

pub const TypeCtx = struct {
    schema: types.Schema,
    arena: std.mem.Allocator,
    msg: []const u8 = "",
    span: ?ast.Span = null,
    /// `$name` is a field of `schema`, as when plan-time values are typed by name.
    dollar_fields: bool = false,

    pub fn typeOf(self: *TypeCtx, expr: *const ast.Expr) TypeError!Type {
        switch (expr.*) {
            .null_lit => return Type.unknownNull(),
            .bool_lit => return Type.init(.bool),
            .int_lit => return Type.init(.int),
            .float_lit => return Type.init(.float),
            .dec_lit => |d| return Type.decimal(d.precision(), d.scale),
            .str_lit => return Type.init(.string),
            .field => |q| {
                self.span = q.span;
                if (q.dollar and !self.dollar_fields) return self.err("unknown `${s}`: no PARAM, LET or loop variable of that name", .{q.parts[0]});
                if (q.safe.len > 0) return self.err("`?.` (safe navigation) only applies to JSON-param paths, not column `{s}`", .{lastPart(q)});
                if (q.parts.len == 1 and (self.schema.ambiguous(q.parts[0]) or self.schema.clashes(q.parts[0], q.sides))) return self.err("column reference `{s}` is ambiguous", .{q.parts[0]});
                const idx = fieldIndex(self.schema, q) orelse {
                    if (structPath(self.schema, q)) |p| {
                        self.span = null;
                        return pathType(self.schema.fields[p.col].ty, p.fields).?;
                    }
                    if (q.parts.len > 1) return self.pathErr(q);
                    return self.err("unknown field `{s}`", .{lastPart(q)});
                };
                self.span = null;
                return self.schema.fields[idx].ty;
            },
            .unary => |u| {
                const t = try self.typeOf(u.e);
                return switch (u.op) {
                    .neg => if (numericish(t)) t else self.err("`-` needs a numeric operand", .{}),
                    .not => if (boolish(t)) Type.init(.bool).withNull(t.nullable) else self.err("`not` needs a bool operand", .{}),
                    .bit_not => if (intish(t)) Type.init(.int).withNull(t.nullable or t.unknown) else self.err("`~` needs an INT operand", .{}),
                };
            },
            .binary => |b| return self.typeOfBinary(b),
            .call => |c| return self.typeOfCall(c),
            .cond => |c| {
                const ct = try self.typeOf(c.cond);
                if (!boolish(ct)) return self.err("`if` condition must be bool", .{});
                const a = try self.typeOf(c.then);
                const d = try self.typeOf(c.els);
                const u = Type.unify(a, d) orelse return self.err("`if` branches have incompatible types", .{});
                return u.withNull(u.nullable or ct.nullable);
            },
            .match => |m| return self.typeOfMatch(m),
            .index => |x| {
                const t = try self.typeOf(x.e);
                const k = try self.typeOf(x.key);
                switch (t.kind) {
                    .array => {
                        if (!k.unknown and k.kind != .int) return self.err("a list's index must be an INT (counted from 1), got {s}", .{k.name(self.arena) catch "?"});
                        return (if (t.elem) |e| e.* else Type.init(.string)).asNullable();
                    },
                    .map => {
                        const kv = t.fields orelse return self.err("a MAP without key and value types cannot be indexed", .{});
                        if (!k.unknown and Type.unify(k, kv[0].ty) == null and !(k.kind.isNumeric() and kv[0].ty.kind.isNumeric()))
                            return self.err("this map's keys are {s}, not {s}", .{ kv[0].ty.name(self.arena) catch "?", k.name(self.arena) catch "?" });
                        return kv[1].ty.asNullable();
                    },
                    .@"struct" => {
                        if (x.key.* != .str_lit) return self.err("a struct's field is named by a constant: `s.name` or `s['name']`", .{});
                        for (t.fields orelse &.{}) |f| if (std.mem.eql(u8, f.name, x.key.str_lit)) return f.ty.asNullable();
                        return self.err("struct has no field `{s}` (its fields: {s})", .{ x.key.str_lit, fieldList(self.arena, t) catch "?" });
                    },
                    else => {
                        if (t.unknown) return Type.unknownNull();
                        return self.err("`[ ]` takes a list, a map or a struct, got {s}", .{t.name(self.arena) catch "?"});
                    },
                }
            },
            .cast => |c| {
                const s = try self.typeOf(c.e);
                if (c.ty.isNested() and !s.unknown and s.kind != .string and !s.isNested())
                    return self.err("CAST to {s} takes JSON text or a nested value, got {s}", .{ try c.ty.name(self.arena), try s.name(self.arena) });
                if (!c.safe) try self.castCanSucceed(c, s);
                return c.ty.withNull(s.nullable or c.safe);
            },
            .is_null => |n| {
                if (n.kind == .is_empty) {
                    const t = try self.typeOf(n.e);
                    if (!(t.kind == .string or t.kind == .bytes or t.unknown))
                        return self.err("`is empty` needs a string operand (got {s}); use `is null`", .{@tagName(t.kind)});
                }
                return Type.init(.bool);
            },
            .let_in => return self.err("internal: `let … in` should have been expanded before type-checking", .{}),
            .lambda => return self.err("a lambda (`x -> …`) is only an argument of the json_* and list_* lambdas: filter, transform, any, all and reduce", .{}),
            .lambda_var => |n| return self.err("internal: lambda parameter `{s}` typed outside its function", .{n}),
        }
    }

    /// A comparison of two types that never compare: both operands and types named,
    /// the span covering what of them is known.
    fn incomparable(self: *TypeCtx, b: ast.Expr.Binary, lt: Type, rt: Type) TypeError {
        self.span = joinSpans(exprSpan(b.l), exprSpan(b.r));
        return self.err("cannot compare {s} ({s}) with {s} ({s}) — CAST one side to the other's type", .{
            try operandText(self.arena, b.l), try lt.name(self.arena), try operandText(self.arena, b.r), try rt.name(self.arena),
        });
    }

    fn typeOfBinary(self: *TypeCtx, b: ast.Expr.Binary) TypeError!Type {
        const lt = try self.typeOf(b.l);
        const rt = try self.typeOf(b.r);
        const nn = lt.nullable or rt.nullable or lt.unknown or rt.unknown;
        switch (b.op) {
            .add, .sub, .mul, .div, .mod => {
                if (!(numericish(lt) and numericish(rt))) {
                    if (b.op == .sub and lt.kind == .date and rt.kind == .date)
                        return Type.init(.int).withNull(nn);
                    const dated = lt.kind == .date or lt.kind == .timestamp or rt.kind == .date or rt.kind == .timestamp;
                    self.span = joinSpans(exprSpan(b.l), exprSpan(b.r));
                    if (b.op == .sub and temporalish(lt) and temporalish(rt))
                        return self.err("one timestamp less another is no value here (DATE - DATE alone is, a count of days): compare them, `b > a + INTERVAL '30' MINUTE` (which `b - a > INTERVAL '30' MINUTE` reads as), or count the seconds between, date_diff('second', a, b) > 1800", .{});
                    if (dated and (b.op == .add or b.op == .sub))
                        return self.err("a date moves by an INTERVAL (`d + INTERVAL 30 DAY`) or date_add('day', 30, d), and two dates part by date_diff('day', a, b)", .{});
                    return self.err("arithmetic needs numeric operands, got {s} ({s}) and {s} ({s}); `||` joins text", .{
                        try operandText(self.arena, b.l), try lt.name(self.arena), try operandText(self.arena, b.r), try rt.name(self.arena),
                    });
                }
                if (decimalArithType(b.op, lt, rt)) |dt| return dt.withNull(nn);
                const k: types.TypeKind = if (lt.kind == .float or rt.kind == .float or lt.kind == .decimal or rt.kind == .decimal) .float else .int;
                return Type{ .kind = k, .nullable = nn };
            },
            .bit_and, .bit_or, .bit_xor, .shl, .shr => {
                if (!(intish(lt) and intish(rt))) return self.err("bitwise operators need INT operands", .{});
                return Type{ .kind = .int, .nullable = nn };
            },
            .eq, .ne, .lt, .le, .gt, .ge, .distinct, .not_distinct => {
                if (!comparable(lt, rt) and
                    !dateBesideTimestamp(lt, rt) and
                    !try self.temporalLit(b.r, lt) and
                    !try self.temporalLit(b.l, rt) and
                    !try self.typedLit(b.r, lt) and
                    !try self.typedLit(b.l, rt)) return self.incomparable(b, lt, rt);
                return Type{ .kind = .bool, .nullable = nn and b.op != .distinct and b.op != .not_distinct };
            },
            .@"and", .@"or" => {
                if (!(boolish(lt) and boolish(rt))) return self.err("`and`/`or` need bool operands", .{});
                return Type{ .kind = .bool, .nullable = nn };
            },
        }
    }

    /// A date, timestamp or time compared against a string literal: the literal must
    /// parse as the column's type, validated here so a bad one fails `check` rather
    /// than the run (a time's read as `CAST(… AS TIME)` reads it, `litAs`).
    fn temporalLit(self: *TypeCtx, e: *const ast.Expr, other: Type) TypeError!bool {
        if (e.* != .str_lit or other.unknown) return false;
        const ok = switch (other.kind) {
            .date => parseDateText(e.str_lit) != null,
            .timestamp => parseTimestampText(e.str_lit) != null,
            .time => parseIsoTime(e.str_lit) != null,
            else => return false,
        };
        if (!ok) return self.err("`{s}` is not a valid {s} literal", .{ e.str_lit, @tagName(other.kind) });
        return true;
    }

    /// A CAST that cannot succeed on any row, refused before the run as `temporalLit`
    /// refuses a bad comparison literal: a quoted literal that does not read as the
    /// DATE, TIME or TIMESTAMP it is cast to, and a TIME made a TIMESTAMP, as a TIME
    /// has no date to give it.
    fn castCanSucceed(self: *TypeCtx, c: ast.Expr.Cast, s: Type) TypeError!void {
        if (s.kind == .time and !s.unknown and c.ty.kind == .timestamp) {
            self.span = exprSpan(c.e);
            return self.err("a TIME cannot be CAST to a TIMESTAMP: it has no date", .{});
        }
        if (c.e.* != .str_lit) return;
        switch (c.ty.kind) {
            .date, .time, .timestamp => {},
            else => return,
        }
        _ = castValueTyped(self.arena, .{ .string = c.e.str_lit }, c.ty) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return self.err("`{s}` is not a valid {s} literal", .{ c.e.str_lit, @tagName(c.ty.kind) }),
        };
    }

    /// A number or bool compared against a string literal: the literal must read as
    /// that type, checked here as `temporalLit` checks a date's.
    fn typedLit(self: *TypeCtx, e: *const ast.Expr, other: Type) TypeError!bool {
        if (e.* != .str_lit or other.unknown) return false;
        if (!other.kind.isNumeric() and other.kind != .bool) return false;
        if (try litAs(self.arena, e.str_lit, other) == null)
            return self.err("`{s}` is not a valid {s} literal", .{ e.str_lit, @tagName(other.kind) });
        return true;
    }

    /// An argument's own error names its own span; one about the call as a whole
    /// (arity, argument types) underlines the function name.
    fn typeOfCall(self: *TypeCtx, c: ast.Expr.Call) TypeError!Type {
        const name = c.name;
        self.span = c.span;
        inline for (.{ "count", "sum", "avg", "min", "max" }) |agg| {
            if (std.mem.eql(u8, name, agg)) return self.err("aggregate `{s}` is only valid inside `aggregate`", .{name});
        }
        if (std.mem.eql(u8, name, "__one_row") and c.args.len == 2) {
            _ = try self.typeOf(c.args[0]);
            return (try self.typeOf(c.args[1])).asNullable();
        }
        const b = lookupBuiltin(name) orelse {
            if (std.mem.eql(u8, name, "env") or std.mem.eql(u8, name, "secret"))
                return self.err("`{s}()` reads the environment only in a LET or a connection option, once before the run: `LET k = {s}('NAME')`, then `$k`", .{ name, name });
            if (std.mem.eql(u8, name, "__interval"))
                return self.err("an INTERVAL is taken only added to or subtracted from a date or timestamp, or by date_add or date_sub", .{});
            return self.err("unknown function `{s}`", .{name});
        };
        self.span = null;
        return b.type_fn(self, c) catch |e| {
            if (self.span == null) self.span = c.span;
            return e;
        };
    }

    fn typeOfMatch(self: *TypeCtx, m: ast.Match) TypeError!Type {
        var subj: ?Type = null;
        if (m.subject) |s| subj = try self.typeOf(s);
        var result: ?Type = null;
        var has_default = false;
        for (m.arms) |arm| {
            if (arm.is_default) {
                has_default = true;
            } else if (arm.guard) |g| {
                const gt = try self.typeOf(g);
                if (!boolish(gt)) return self.err("CASE WHEN takes a condition, and this one is {s}: compare it (`x = 'S'`) or CAST it to BOOL", .{try self.typeName(gt)});
            } else {
                for (arm.pats) |p| {
                    const pt = try self.typeOf(p);
                    if (subj) |st| if (!comparable(st, pt)) return self.err("CASE compares its value, {s}, with each WHEN, and this one is {s}: CAST one to the other's type", .{ try self.typeName(st), try self.typeName(pt) });
                }
            }
            const vt = try self.typeOf(arm.value);
            result = if (result) |r| (Type.unify(r, vt) orelse return self.err("match arms have incompatible types", .{})) else vt;
        }
        var r = result orelse return self.err("match has no arms", .{});
        if (!has_default) r.nullable = true;
        return r;
    }

    pub fn argType(self: *TypeCtx, c: ast.Expr.Call, i: usize) TypeError!Type {
        if (i >= c.args.len) return self.err("`{s}` is missing an argument", .{c.name});
        return self.typeOf(c.args[i]);
    }

    /// A dotted name that is neither a table's column nor a struct's field: which
    /// part is missing, in the terms the name was meant in. A part that is text may
    /// hold JSON, as an API's nested object often comes as a string, so the message
    /// shows the `json_get` that reads the rest of the path from it.
    fn pathErr(self: *TypeCtx, q: ast.QualName) TypeError {
        const i = self.schema.indexOf(q.parts[0]) orelse {
            if (q.parts.len == 2 and !self.schema.hasRel(q.parts[0]))
                return self.err("unknown table `{s}` in `{s}.{s}` — no table of this FROM is named or aliased `{s}`, and no column of that name is a struct", .{ q.parts[0], q.parts[0], q.parts[1], q.parts[0] });
            return self.err("unknown column `{s}.{s}`", .{ q.parts[q.parts.len - 2], lastPart(q) });
        };
        var t = self.schema.fields[i].ty;
        for (q.parts[1..], 1..) |name, k| {
            const at = std.mem.join(self.arena, ".", q.parts[0..k]) catch "?";
            if (t.kind == .string and !t.unknown) {
                const rest = std.mem.join(self.arena, ".", q.parts[k..]) catch "?";
                return self.err("`{s}` is string, not a struct, so it has no field `{s}`; if it holds JSON, `json_get({s}, '{s}')` reads it, or CAST it to a STRUCT", .{ at, name, at, rest });
            }
            if (t.kind != .@"struct") return self.err("`{s}` is {s}, not a struct, so it has no field `{s}`", .{ at, t.name(self.arena) catch "?", name });
            t = for (t.fields orelse &.{}) |f| {
                if (std.mem.eql(u8, f.name, name)) break f.ty;
            } else return self.err("struct `{s}` has no field `{s}` (its fields: {s})", .{ at, name, fieldList(self.arena, t) catch "?" });
        }
        return self.err("unknown column `{s}.{s}`", .{ q.parts[q.parts.len - 2], lastPart(q) });
    }

    fn fieldList(arena: std.mem.Allocator, t: Type) ![]const u8 {
        var out = std.array_list.Managed(u8).init(arena);
        for (t.fields orelse &.{}, 0..) |f, i| {
            if (i > 0) try out.appendSlice(", ");
            try out.appendSlice(f.name);
        }
        return out.items;
    }

    /// `t`'s name as an error message spells it, upper case as SQL writes a type.
    fn typeName(self: *TypeCtx, t: Type) TypeError![]const u8 {
        const n = t.name(self.arena) catch return error.OutOfMemory;
        return std.ascii.allocUpperString(self.arena, n) catch return error.OutOfMemory;
    }

    pub inline fn err(self: *TypeCtx, comptime fmt: []const u8, args: anytype) TypeError {
        return self.errArgs(fmt, &msgfmt.list(fmt, &args));
    }

    fn errArgs(self: *TypeCtx, fmt: []const u8, args: msgfmt.Args) TypeError {
        @branchHint(.cold);
        self.msg = msgfmt.allocRender(self.arena, fmt, args) catch "out of memory";
        return error.TypeError;
    }

    /// A text parameter: strings, bytes and every scalar the runtime renders as text,
    /// since `concat(id, '-', name)` is too common to refuse. Only nested values fail.
    pub fn wantText(self: *TypeCtx, c: ast.Expr.Call, i: usize) TypeError!Type {
        const t = try self.argType(c, i);
        if (t.isNested())
            return self.err("`{s}` argument {d} must be text, got {s}", .{ c.name, i + 1, @tagName(t.kind) });
        return t;
    }

    pub fn wantInt(self: *TypeCtx, c: ast.Expr.Call, i: usize, what: []const u8) TypeError!Type {
        const t = try self.argType(c, i);
        if (!intish(t)) return self.err("`{s}` {s} must be an INT, got {s}", .{ c.name, what, @tagName(t.kind) });
        return t;
    }
};

/// A quoted literal read as a number, bool or time of `ty`'s kind, as SQL types an
/// untyped literal by the operand it meets: an INT strictly, a FLOAT or DECIMAL as
/// written (a decimal at its own scale, so `'1.005'` stays exact), a bool as CAST
/// reads one (`t`, `yes`, `1`, any case), a time as `CAST(… AS TIME)` of the text.
/// Null when it does not read so.
pub const reduceType = @import("eval/row.zig").reduceType;

pub fn litAs(arena: std.mem.Allocator, text: []const u8, ty: Type) error{OutOfMemory}!?ast.Expr {
    const s = std.mem.trim(u8, text, " \t\r\n");
    switch (ty.kind) {
        .int => return .{ .int_lit = parseIntStrict(s) orelse return null },
        .float => return .{ .float_lit = parseFloatStrict(s) orelse return null },
        .decimal => {
            const d = decimal_ops.asDecimalValue(.{ .string = s }) orelse return null;
            const inner = try ast.mk(arena, .{ .str_lit = try formatDecimal(arena, d.unscaled, d.scale) });
            return .{ .cast = .{ .e = inner, .ty = Type.decimal(38, d.scale) } };
        },
        .bool => return .{ .bool_lit = textconv.boolText(.sql, s) orelse return null },
        .time => {
            if (parseIsoTime(text) == null) return null;
            return .{ .cast = .{ .e = try ast.mk(arena, .{ .str_lit = text }), .ty = Type.init(.time) } };
        },
        else => return null,
    }
}

/// A PARAM's text (`-p name=text`, a PARAM default) as a value of its declared
/// type, read as CAST reads text: an INT or FLOAT strictly after trimming (no `_`
/// or hex), a DATE, TIME, TIMESTAMP or DECIMAL through the cast, a STRING or
/// BYTES as the text itself; a BOOL as CAST reads one. A FLOAT past
/// the f64 range is an infinity, as PARAMs always bound it. Null when the text
/// does not read as `ty` or `ty` is not bound from text.
pub fn paramFromText(arena: std.mem.Allocator, ty: Type, text: []const u8) error{OutOfMemory}!?Value {
    const s = std.mem.trim(u8, text, " \t\r\n");
    return switch (ty.kind) {
        .int => .{ .int = parseIntStrict(s) orelse return null },
        .float => .{ .float = paramFloat(s) orelse return null },
        .bool => .{ .bool = textconv.boolText(.sql, text) orelse return null },
        .string => .{ .string = text },
        .bytes => .{ .bytes = text },
        .date, .time, .timestamp, .decimal => castValueTyped(arena, .{ .string = text }, ty) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return null,
        },
        else => null,
    };
}

/// `parseFloatStrict`, but a number past the f64 range (`1e400`) is the infinity
/// `std.fmt.parseFloat` rounds it to rather than a failure.
fn paramFloat(s: []const u8) ?f64 {
    if (parseFloatStrict(s)) |x| return x;
    if (std.mem.indexOfAny(u8, s, "_xX") != null) return null;
    const x = std.fmt.parseFloat(f64, s) catch return null;
    return if (std.math.isInf(x)) x else null;
}

pub fn numericish(t: Type) bool {
    return t.kind.isNumeric() or t.unknown;
}
pub fn boolish(t: Type) bool {
    return t.kind == .bool or t.unknown;
}
pub fn temporalish(t: Type) bool {
    return t.kind == .date or t.kind == .timestamp or t.unknown;
}
pub fn intish(t: Type) bool {
    return t.kind == .int or t.unknown;
}
pub fn comparable(a: Type, b: Type) bool {
    if (a.unknown or b.unknown) return true;
    if (a.kind.isNumeric() and b.kind.isNumeric()) return true;
    return a.kind == b.kind;
}

/// A DATE against a TIMESTAMP, which a comparison takes as the TIMESTAMP of the
/// date's midnight, as PostgreSQL promotes it (`analyze.coerceLits` casts it so).
pub fn dateBesideTimestamp(a: Type, b: Type) bool {
    if (a.unknown or b.unknown) return false;
    return (a.kind == .date and b.kind == .timestamp) or (a.kind == .timestamp and b.kind == .date);
}

pub const evalColumn = @import("eval/vec.zig").evalColumn;
pub const Guarded = @import("eval/vec.zig").Guarded;
pub const decFold = @import("eval/vec.zig").decFold;
pub const constEval = @import("eval/vec.zig").constEval;
pub const evalRow = @import("eval/row.zig").evalRow;
const decimal = @import("../base/decimal.zig");
const decimal_ops = @import("decimal_ops.zig");
const textconv = @import("textconv.zig");
const decimalArithType = decimal_ops.decimalArithType;
pub const jsonPath = @import("eval/row.zig").jsonPath;
pub const jsonToValue = @import("eval/row.zig").jsonToValue;
pub const bindLambda = @import("eval/row.zig").bindLambda;
pub const Builtin = @import("eval/functions.zig").Builtin;
pub const builtins = @import("eval/functions.zig").builtins;
pub const lookupBuiltin = @import("eval/functions.zig").lookupBuiltin;
pub const castValueTyped = @import("eval/cast.zig").castValueTyped;
pub const exactSumText = @import("eval/cast.zig").exactSumText;
pub const parseIntStrict = @import("eval/cast.zig").parseIntStrict;
pub const parseFloatStrict = @import("eval/cast.zig").parseFloatStrict;
pub const castFailure = @import("eval/support.zig").castFailure;
pub const castValue = @import("eval/cast.zig").castValue;
pub const writeDate = @import("eval/format.zig").writeDate;
pub const writeTime = @import("eval/format.zig").writeTime;
pub const writeTimestamp = @import("eval/format.zig").writeTimestamp;
pub const valueToString = @import("eval/format.zig").valueToString;
pub const formatDate = @import("eval/format.zig").formatDate;
pub const formatTime = @import("eval/format.zig").formatTime;
pub const formatTimestamp = @import("eval/format.zig").formatTimestamp;
pub const TimeUnit = @import("eval/time.zig").TimeUnit;
pub const timeUnit = @import("eval/time.zig").timeUnit;
pub const timeField = @import("eval/time.zig").timeField;
pub const unit_names = @import("eval/time.zig").unit_names;
pub const field_names = @import("eval/time.zig").field_names;
pub const badStrftime = @import("eval/time.zig").badStrftime;
pub const strftime_codes = @import("eval/time.zig").strftime_codes;
pub const daysFromCivil = @import("eval/time.zig").daysFromCivil;
pub const parseIsoDate = @import("eval/time.zig").parseIsoDate;
pub const parseIsoTime = @import("eval/time.zig").parseIsoTime;
pub const parseIsoTimestamp = @import("eval/time.zig").parseIsoTimestamp;
pub const parseDateText = @import("eval/time.zig").parseDateText;
pub const parseTimestampText = @import("eval/time.zig").parseTimestampText;
pub const civilFromDays = @import("eval/time.zig").civilFromDays;
const formatDecimal = decimal_ops.formatDecimal;
const fieldIndex = @import("eval/support.zig").fieldIndex;
pub const structPath = @import("eval/support.zig").structPath;
const pathType = @import("eval/support.zig").pathType;
const lastPart = @import("eval/support.zig").lastPart;
pub const toF64 = @import("eval/support.zig").toF64;
pub const explain = @import("eval/support.zig").explain;
pub const takeFailure = @import("eval/support.zig").takeFailure;
pub const peekFailure = @import("eval/support.zig").peekFailure;
pub const clip = @import("eval/support.zig").clip;
pub const orderF64 = @import("eval/support.zig").orderF64;
pub const compareValues = @import("eval/support.zig").compareValues;

const parser = @import("../lang/sql_parser.zig");

test "type errors: unknown field and non-bool not" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = Type.init(.int) }} };

    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const pred = try parser.parseExprStr(a, "missing > 1", &diag);
    var ctx = TypeCtx{ .schema = schema, .arena = a };
    try std.testing.expectError(error.TypeError, ctx.typeOf(pred));
    try std.testing.expect(std.mem.indexOf(u8, ctx.msg, "unknown field") != null);

    var fx = ast.Expr{ .field = .{ .parts = &[_][]const u8{"x"} } };
    var notx = ast.Expr{ .unary = .{ .op = .not, .e = &fx } };
    try std.testing.expectError(error.TypeError, ctx.typeOf(&notx));
    try std.testing.expect(std.mem.indexOf(u8, ctx.msg, "bool operand") != null);
}

/// Asserts `src` evaluates to the DECIMAL `unscaled` at `scale`.
fn dec(al: std.mem.Allocator, src: []const u8, unscaled: i128, scale: u8) !void {
    const d = (try evalLit(al, src)).decimal;
    try std.testing.expectEqual(unscaled, d.unscaled);
    try std.testing.expectEqual(scale, d.scale);
}

test "math builtins: rounding direction, mod by zero, domain edges, decimal in decimal out" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expectEqual(@as(i64, 7), (try evalLit(a, "abs(-7)")).int);
    try dec(a, "abs(-2.50)", 250, 2);
    try std.testing.expectEqual(@as(f64, 2.5), (try evalLit(a, "abs(-2.5e0)")).float);
    try std.testing.expect((try evalLit(a, "abs(null)")).isNull());

    try std.testing.expectEqual(@as(i64, 5), (try evalLit(a, "floor(5)")).int);
    try std.testing.expectEqual(@as(i64, 5), (try evalLit(a, "round(5)")).int);
    try dec(a, "floor(2.7)", 2, 0);
    try dec(a, "floor(-2.5)", -3, 0);
    try dec(a, "ceil(2.1)", 3, 0);
    try dec(a, "ceil(-0.5)", 0, 0);
    try std.testing.expectEqual(@as(f64, 2.0), (try evalLit(a, "floor(2.7e0)")).float);

    try dec(a, "round(2.5)", 3, 0);
    try dec(a, "round(-2.5)", -3, 0);
    try dec(a, "round(2.125, 2)", 213, 2);
    try std.testing.expectEqual(@as(f64, 2.13), (try evalLit(a, "round(2.125e0, 2)")).float);

    try std.testing.expectEqual(@as(i64, 1), (try evalLit(a, "mod(7, 3)")).int);
    try std.testing.expectEqual(@as(i64, -1), (try evalLit(a, "mod(-7, 3)")).int);
    try dec(a, "mod(-7.5, 2.25)", -75, 2);
    try std.testing.expectError(error.DivByZero, evalLit(a, "mod(7, 0)"));

    try std.testing.expectEqual(@as(f64, 8.0), (try evalLit(a, "power(2, 3)")).float);
    try std.testing.expectEqual(@as(f64, 3.0), (try evalLit(a, "sqrt(9)")).float);
    try std.testing.expect((try evalLit(a, "sqrt(-1)")).isNull());

    try dec(a, "sign(-0.5)", -1, 0);
    try std.testing.expectEqual(@as(f64, -1), (try evalLit(a, "sign(-0.5e0)")).float);
    try std.testing.expectEqual(@as(i64, 0), (try evalLit(a, "sign(0)")).int);
    try std.testing.expectEqual(@as(i64, 1), (try evalLit(a, "sign(42)")).int);
}

test "math: logs, powers, trigonometry and number theory answer NULL outside their domain and fail on integer overflow" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const close = struct {
        fn f(want: f64, got: Value) !void {
            try std.testing.expectApproxEqAbs(want, got.float, 1e-12);
        }
    }.f;
    try close(std.math.e, try evalLit(a, "exp(1)"));
    try close(1, try evalLit(a, "ln(exp(1))"));
    try close(3, try evalLit(a, "log10(1000)"));
    try close(10, try evalLit(a, "log2(1024)"));
    try close(3, try evalLit(a, "log(2, 8)"));
    try close(-3, try evalLit(a, "cbrt(-27)"));
    try close(std.math.pi, try evalLit(a, "pi()"));
    try close(180, try evalLit(a, "degrees(pi())"));
    try close(std.math.pi / 2.0, try evalLit(a, "radians(90)"));
    try close(1, try evalLit(a, "sin(radians(90))"));
    try close(-1, try evalLit(a, "cos(pi())"));
    try close(1, try evalLit(a, "tan(pi() / 4)"));
    try close(1, try evalLit(a, "cot(pi() / 4)"));
    try close(std.math.pi / 2.0, try evalLit(a, "asin(1)"));
    try close(0, try evalLit(a, "acos(1)"));
    try close(std.math.pi / 4.0, try evalLit(a, "atan(1)"));
    try close(3 * std.math.pi / 4.0, try evalLit(a, "atan2(1, -1)"));
    for ([_][]const u8{ "ln(0)", "ln(-1)", "log10(0)", "log2(-4)", "log(1, 8)", "log(-2, 8)", "log(2, 0)", "asin(1.5)", "acos(-2)", "cot(0)", "factorial(-1)", "ln(NULL)" }) |src|
        try std.testing.expect((try evalLit(a, src)).isNull());
    try std.testing.expect(std.math.isInf((try evalLit(a, "exp(1000)")).float));

    try std.testing.expectEqual(@as(i64, 6), (try evalLit(a, "gcd(12, -18)")).int);
    try std.testing.expectEqual(@as(i64, 0), (try evalLit(a, "gcd(0, 0)")).int);
    try std.testing.expectEqual(@as(i64, 12), (try evalLit(a, "lcm(-4, 6)")).int);
    try std.testing.expectEqual(@as(i64, 0), (try evalLit(a, "lcm(0, 6)")).int);
    try std.testing.expectEqual(@as(i64, 2432902008176640000), (try evalLit(a, "factorial(20)")).int);
    try std.testing.expectEqual(@as(i64, 1), (try evalLit(a, "factorial(0)")).int);
    try std.testing.expectError(error.IntOverflow, evalLit(a, "factorial(21)"));
    try std.testing.expectError(error.IntOverflow, evalLit(a, "lcm(9223372036854775807, 2)"));

    try std.testing.expect((try evalLit(a, "isnan(CAST('nan' AS DOUBLE))")).bool);
    try std.testing.expect((try evalLit(a, "isinf(exp(1000))")).bool);
    try std.testing.expect(!(try evalLit(a, "isfinite(exp(1000))")).bool);
    try std.testing.expect((try evalLit(a, "isfinite(1)")).bool);

    try dec(a, "trunc(2.7)", 2, 0);
    try dec(a, "trunc(-2.7)", -2, 0);
    try dec(a, "trunc(2.129, 2)", 212, 2);
    try dec(a, "trunc(-123.456, -1)", -120, 0);
    try std.testing.expectEqual(@as(i64, 17), (try evalLit(a, "trunc(17)")).int);
    try std.testing.expectEqual(@as(f64, -2.12), (try evalLit(a, "trunc(-2.129e0, 2)")).float);
}

test "nullif propagates nulls; greatest/least ignore them" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expect((try evalLit(a, "nullif(3, 3)")).isNull());
    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "nullif(3, 4)")).int);
    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "nullif(3, null)")).int);
    try std.testing.expect((try evalLit(a, "nullif(null, 3)")).isNull());

    try std.testing.expectEqual(@as(i64, 9), (try evalLit(a, "greatest(1, 9, 4)")).int);
    try std.testing.expectEqual(@as(i64, 1), (try evalLit(a, "least(1, 9, 4)")).int);
    try std.testing.expectEqual(@as(i64, 9), (try evalLit(a, "greatest(null, 9)")).int);
    try std.testing.expectEqual(@as(i64, 9), (try evalLit(a, "least(null, 9)")).int);
    try std.testing.expect((try evalLit(a, "least(null, null)")).isNull());
    try std.testing.expectEqualStrings("pear", (try evalLit(a, "greatest('apple', 'pear')")).string);
}

test "string builtins: padding truncates, ends take negatives, split_part clamps" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expectEqualStrings("00042", (try evalLit(a, "lpad('42', 5, '0')")).string);
    try std.testing.expectEqualStrings("42   ", (try evalLit(a, "rpad('42', 5)")).string);
    try std.testing.expectEqualStrings("abc", (try evalLit(a, "lpad('abcdef', 3)")).string);
    try std.testing.expectEqualStrings("abc", (try evalLit(a, "rpad('abcdef', 3)")).string);

    try std.testing.expectEqualStrings("ab", (try evalLit(a, "left('abcde', 2)")).string);
    try std.testing.expectEqualStrings("de", (try evalLit(a, "right('abcde', 2)")).string);
    try std.testing.expectEqualStrings("abc", (try evalLit(a, "left('abcde', -2)")).string);
    try std.testing.expectEqualStrings("cde", (try evalLit(a, "right('abcde', -2)")).string);

    try std.testing.expectEqualStrings("b", (try evalLit(a, "split_part('a,b,c', ',', 2)")).string);
    try std.testing.expectEqualStrings("", (try evalLit(a, "split_part('a,b,c', ',', 9)")).string);
    try std.testing.expectEqualStrings("", (try evalLit(a, "split_part('a,b,c', ',', 0)")).string);
    try std.testing.expectEqualStrings("a,b,c", (try evalLit(a, "split_part('a,b,c', '', 1)")).string);
    try std.testing.expectEqualStrings("a,b,c", (try evalLit(a, "split_part('a,b,c', '', -1)")).string);
    try std.testing.expectEqualStrings("", (try evalLit(a, "split_part('a,b,c', '', 2)")).string);
    try std.testing.expectEqualStrings("c", (try evalLit(a, "split_part('a,b,c', ',', -1)")).string);
    try std.testing.expectEqualStrings("a", (try evalLit(a, "split_part('a,b,c', ',', -3)")).string);
    try std.testing.expectEqualStrings("", (try evalLit(a, "split_part('a,b,c', ',', -4)")).string);
    try std.testing.expectEqualStrings("h", (try evalLit(a, "substr('hello', 0, 2)")).string);
    try std.testing.expectEqualStrings("h", (try evalLit(a, "substr('hello', -1, 3)")).string);

    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "strpos('abcd', 'cd')")).int);
    try std.testing.expectEqual(@as(i64, 0), (try evalLit(a, "strpos('abcd', 'z')")).int);

    try std.testing.expectEqualStrings("abab", (try evalLit(a, "repeat('ab', 2)")).string);
    try std.testing.expectEqualStrings("", (try evalLit(a, "repeat('ab', 0)")).string);
    try std.testing.expectError(error.CastFailed, evalLit(a, "repeat('ab', 1000000)"));

    try std.testing.expectEqualStrings("cba", (try evalLit(a, "reverse('abc')")).string);
    try std.testing.expect((try evalLit(a, "reverse(null)")).isNull());
}

test "trim, ltrim and rtrim strip spaces, or each character of a set, multi-byte ones included, at their ends" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][2][]const u8{
        .{ "trim(' \tx y\r\n')", "x y" },                .{ "ltrim('  x  ')", "x  " },            .{ "rtrim('  x  ')", "  x" },
        .{ "trim('xxhixx', 'x')", "hi" },                .{ "ltrim('xxhixx', 'x')", "hixx" },     .{ "rtrim('xxhixx', 'x')", "xxhi" },
        .{ "trim('-.12.3.-', '.-')", "12.3" },           .{ "trim('ãçhãçç', 'çã')", "h" }, .{ "ltrim('ééeé', 'é')", "eé" },
        .{ "rtrim('aéé', 'é')", "a" },                .{ "trim('—a—', '—a')", "" },      .{ "trim('abc', '')", "abc" },
        .{ "rtrim('São Paulo  ', ' o')", "São Paul" }, .{ "ltrim('0001230', '0')", "1230" },    .{ "trim(' x ', ' ')", "x" },
    }) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        try std.testing.expectEqualStrings(c[1], (try evalLit(a, c[0])).string);
    }
    for ([_][]const u8{ "trim(NULL, 'x')", "trim('x', NULL)", "ltrim(NULL)", "rtrim('x', NULL)" }) |src|
        try std.testing.expect((try evalLit(a, src)).isNull());
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var ctx = TypeCtx{ .schema = .{ .fields = &.{} }, .arena = a };
    try std.testing.expectError(error.TypeError, ctx.typeOf(try parser.parseExprStr(a, "trim('a', 'b', 'c')", &diag)));
    try std.testing.expectEqualStrings("`trim` takes (s[, characters])", ctx.msg);
}

test "text cleanup: translate, initcap, unaccent, ascii, chr" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const str = struct {
        fn f(al: std.mem.Allocator, src: []const u8) ![]const u8 {
            return (try evalLit(al, src)).string;
        }
    }.f;

    try std.testing.expectEqualStrings("12345678000190", try str(a, "translate('12.345.678/0001-90', './-', '')"));
    try std.testing.expectEqualStrings("xc", try str(a, "translate('abc', 'ab', 'x')"));
    try std.testing.expectEqualStrings("acao", try str(a, "translate('ação', 'ãç', 'ac')"));

    try std.testing.expectEqualStrings("Hello World-Foo Bar_Baz 2nd", try str(a, "initcap('hello wORLD-foo bar_baz 2ND')"));
    try std.testing.expectEqualStrings("São Paulo Élan", try str(a, "initcap('SÃO PAULO élan')"));

    try std.testing.expectEqualStrings("Sao Paulo Acao U n", try str(a, "unaccent('São Paulo Ação Ü ñ')"));
    try std.testing.expectEqualStrings("AEther strasse Lodz OEuvre ×", try str(a, "strip_accents('Æther straße Łódź Œuvre ×')"));
    try std.testing.expectEqualStrings("Sao", try str(a, "unaccent('Sa\u{0303}o')"));

    try std.testing.expectEqual(@as(i64, 65), (try evalLit(a, "ascii('ABC')")).int);
    try std.testing.expectEqual(@as(i64, 0xE3), (try evalLit(a, "ascii('ã')")).int);
    try std.testing.expectEqual(@as(i64, 0), (try evalLit(a, "ascii('')")).int);
    try std.testing.expectEqualStrings("ã", try str(a, "chr(227)"));
    try std.testing.expectError(error.CastFailed, evalLit(a, "chr(0)"));
    try std.testing.expectError(error.CastFailed, evalLit(a, "chr(1114112)"));
}

test "regex and hashes: regexp_matches, regexp_extract, md5, sha256, xxhash64, concat_ws" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    try std.testing.expect((try evalLit(a, "regexp_matches('abc123', '[0-9]+')")).bool);
    try std.testing.expect(!(try evalLit(a, "regexp_matches('abc', '^[0-9]+$')")).bool);
    try std.testing.expectEqualStrings("123", (try evalLit(a, "regexp_extract('abc123', '[0-9]+')")).string);
    try std.testing.expectEqualStrings("12", (try evalLit(a, "regexp_extract('ab-12', '([a-z]+)-([0-9]+)', 2)")).string);
    try std.testing.expect((try evalLit(a, "regexp_extract('abc', '[0-9]+')")) == .null);
    try std.testing.expect((try evalLit(a, "regexp_extract('b', '(a)?b', 1)")) == .null);

    try std.testing.expectEqualStrings("900150983cd24fb0d6963f7d28e17f72", (try evalLit(a, "md5('abc')")).string);
    try std.testing.expectEqualStrings("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", (try evalLit(a, "sha256('abc')")).string);
    try std.testing.expectEqual(@as(i64, 4952883123889572249), (try evalLit(a, "xxhash64('abc')")).int);
    try std.testing.expect((try evalLit(a, "md5(NULL)")) == .null);

    try std.testing.expectEqualStrings("a|c", (try evalLit(a, "concat_ws('|', 'a', NULL, 'c')")).string);
    try std.testing.expectEqualStrings("", (try evalLit(a, "concat_ws('|', NULL, NULL)")).string);
    try std.testing.expect((try evalLit(a, "concat_ws(NULL, 'a')")) == .null);
}

test "check-time errors: regexp group past the pattern's count, malformed pattern" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var ctx = TypeCtx{ .schema = .{ .fields = &.{} }, .arena = a };
    try std.testing.expectError(error.TypeError, ctx.typeOf(try parser.parseExprStr(a, "regexp_extract('x', '(a)', 2)", &diag)));
    try std.testing.expectError(error.TypeError, ctx.typeOf(try parser.parseExprStr(a, "regexp_matches('x', '(')", &diag)));
    _ = try ctx.typeOf(try parser.parseExprStr(a, "regexp_extract('x', '(a)', 1)", &diag));
}

test "json builders and encodings: json_object, json_array, base64, url" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const str = struct {
        fn f(al: std.mem.Allocator, src: []const u8) ![]const u8 {
            return (try evalLit(al, src)).string;
        }
    }.f;

    try std.testing.expectEqualStrings(
        \\{"a":1,"b":"x \"q\"","c":null,"d":[1,"two"],"e":true}
    , try str(a, "json_object('a', 1, 'b', 'x \"q\"', 'c', NULL, 'd', json_array(1, 'two'), 'e', 1 = 1)"));
    try std.testing.expectEqualStrings("{}", try str(a, "json_object()"));
    try std.testing.expectEqualStrings("[]", try str(a, "json_array()"));
    try std.testing.expectEqualStrings(
        \\{"k":{"y":1}}
    , try str(a, "json_object('k', json_get('{\"x\": {\"y\": 1}}', 'x'))"));
    try std.testing.expectEqualStrings(
        \\["[not json"]
    , try str(a, "json_array('[not json')"));
    try std.testing.expectError(error.CastFailed, evalLit(a, "json_object(NULL, 1)"));
    try std.testing.expectEqualStrings(
        \\[1.5,null,null,12.30,"2026-10-03"]
    , try str(a, "json_array(1.5, CAST('nan' AS DOUBLE), -CAST('inf' AS DOUBLE), CAST('12.30' AS DECIMAL(10,2)), CAST('2026-10-03' AS DATE))"));

    try std.testing.expectEqualStrings("aGVsbG8=", try str(a, "to_base64('hello')"));
    try std.testing.expectEqualStrings("hello", (try evalLit(a, "from_base64('aGVsbG8=')")).bytes);
    try std.testing.expectError(error.CastFailed, evalLit(a, "from_base64('!!')"));

    try std.testing.expectEqualStrings("a%20b%26c%3Dd%2F%C3%A9", try str(a, "url_encode('a b&c=d/é')"));
    try std.testing.expectEqualStrings("a+b cé", try str(a, "url_decode('a+b%20c%C3%A9')"));
    try std.testing.expectEqualStrings("%zz%4", try str(a, "url_decode('%zz%4')"));
}

test "array helpers: chars, json_range, json_length, json_slice, json_concat" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const str = struct {
        fn f(al: std.mem.Allocator, src: []const u8) ![]const u8 {
            return (try evalLit(al, src)).string;
        }
    }.f;

    try std.testing.expectEqualStrings("[\"a\",\"ã\",\"\\\"\"]", try str(a, "chars('aã\"')"));
    try std.testing.expectEqualStrings("[]", try str(a, "chars('')"));
    try std.testing.expectEqualStrings("[0,1,2]", try str(a, "json_range(3)"));
    try std.testing.expectEqualStrings("[2,3,4]", try str(a, "json_range(2, 5)"));
    try std.testing.expectEqualStrings("[]", try str(a, "json_range(3, 1)"));
    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "json_length('[1, [2, 3], {}]')")).int);
    try std.testing.expectError(error.InvalidJson, evalLit(a, "json_length('{}')"));
    try std.testing.expectEqualStrings("[2,3]", try str(a, "json_slice('[1,2,3,4]', 1, 3)"));
    try std.testing.expectEqualStrings("[3,4]", try str(a, "json_slice('[1,2,3,4]', -2)"));
    try std.testing.expectEqualStrings("[]", try str(a, "json_slice('[1,2,3,4]', 9)"));
    try std.testing.expectEqualStrings("[1,{\"k\":2},3]", try str(a, "json_concat('[1]', '[{\"k\": 2}, 3]')"));
    try std.testing.expect((try evalLit(a, "json_concat('[1]', NULL)")) == .null);
    try std.testing.expectEqual(@as(i64, 8), (try evalLit(a, "11 - json_reduce(chars('112223330001'), 0, (acc, c, i) -> acc + (ascii(c) - 48) * CAST(json_get('[5,4,3,2,9,8,7,6,5,4,3,2]', CAST(i AS STRING)) AS INT)) % 11")).int);

    try std.testing.expectError(error.TypeMismatch, evalLit(a, "json_reduce('[1, \"a\"]', 0, (s, x) -> s + x)"));
    try std.testing.expectEqualStrings("json_reduce: the lambda could not compute with element [1], \"a\" — text is not a number; CAST it or drop it with json_filter first", takeFailure(error.TypeMismatch).?);
    try std.testing.expectError(error.CastFailed, evalLit(a, "json_reduce('[1, 2.5]', 0, (s, x) -> s + x)"));
    try std.testing.expect(std.mem.startsWith(u8, takeFailure(error.CastFailed).?, "json_reduce: element [1], 2.5, made the lambda return 3.5"));
}

test "check-time errors: bad strftime directive, sub-day date_add on a date" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const schema = types.Schema{ .fields = &.{
        .{ .name = "ts", .ty = Type.init(.timestamp) },
        .{ .name = "d", .ty = Type.init(.date) },
    } };
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var ctx = TypeCtx{ .schema = schema, .arena = a };

    const bad_fmt = try parser.parseExprStr(a, "strftime(ts, '%Q')", &diag);
    try std.testing.expectError(error.TypeError, ctx.typeOf(bad_fmt));
    try std.testing.expect(std.mem.indexOf(u8, ctx.msg, "strftime") != null);

    ctx.msg = "";
    const bad_unit = try parser.parseExprStr(a, "date_add('hour', 1, d)", &diag);
    try std.testing.expectError(error.TypeError, ctx.typeOf(bad_unit));
    try std.testing.expect(std.mem.indexOf(u8, ctx.msg, "date_add") != null);

    ctx.msg = "";
    const ok = try parser.parseExprStr(a, "date_add('day', 7, d)", &diag);
    try std.testing.expectEqual(types.TypeKind.date, (try ctx.typeOf(ok)).kind);
}

test "check-time errors: a temporal CAST of a literal that does not read, a TIME made a TIMESTAMP" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "tm", .ty = Type.init(.time) }} };
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const bad = [_]struct { src: []const u8, msg: []const u8 }{
        .{ .src = "CAST('2025-13-45' AS DATE)", .msg = "`2025-13-45` is not a valid date literal" },
        .{ .src = "CAST('2025-12-17 25:00:00' AS TIMESTAMP)", .msg = "`2025-12-17 25:00:00` is not a valid timestamp literal" },
        .{ .src = "CAST('10:61' AS TIME)", .msg = "`10:61` is not a valid time literal" },
        .{ .src = "CAST(tm AS TIMESTAMP)", .msg = "a TIME cannot be CAST to a TIMESTAMP: it has no date" },
    };
    for (bad) |cs| {
        var ctx = TypeCtx{ .schema = schema, .arena = a };
        try std.testing.expectError(error.TypeError, ctx.typeOf(try parser.parseExprStr(a, cs.src, &diag)));
        try std.testing.expectEqualStrings(cs.msg, ctx.msg);
    }
    for ([_][]const u8{ "CAST('2025-12-17' AS DATE)", "CAST('2025-12-17 10:00' AS TIMESTAMP)", "CAST('10:30' AS TIME)", "TRY_CAST('2025-13-45' AS DATE)", "TRY_CAST(tm AS TIMESTAMP)", "CAST(tm AS STRING)" }) |src| {
        var ctx = TypeCtx{ .schema = schema, .arena = a };
        _ = try ctx.typeOf(try parser.parseExprStr(a, src, &diag));
    }
}

test "numeric semantics: % truncates for every kind; decimals round, negate and cast exactly" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqual(@as(f64, -2), (try evalLit(a, "-5.0e0 % 3")).float);
    try std.testing.expectEqual(@as(f64, -1.5), (try evalLit(a, "-5.5e0 % 2")).float);
    try std.testing.expectEqual(@as(i128, -15), (try evalLit(a, "-5.5 % 2")).decimal.unscaled);
    const m = (try evalLit(a, "CAST(-1.005 AS DECIMAL(10,3)) % 2")).decimal;
    try std.testing.expectEqual(@as(i128, -1005), m.unscaled);
    try std.testing.expectEqual(@as(u8, 3), m.scale);

    const r = (try evalLit(a, "round(CAST(-1.005 AS DECIMAL(10,3)), 2)")).decimal;
    try std.testing.expectEqual(@as(i128, -101), r.unscaled);
    try std.testing.expectEqual(@as(u8, 2), r.scale);
    try std.testing.expectEqual(@as(i128, 3), (try evalLit(a, "round(CAST(2.5 AS DECIMAL(4,1)))")).decimal.unscaled);
    try std.testing.expectEqual(@as(i128, 100), (try evalLit(a, "round(CAST(149.9 AS DECIMAL(5,1)), -2)")).decimal.unscaled);

    try std.testing.expectEqual(@as(i128, -25), (try evalLit(a, "-CAST(2.5 AS DECIMAL(4,1))")).decimal.unscaled);
    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "CAST(2.5 AS INT)")).int);
    try std.testing.expectEqual(@as(i64, -3), (try evalLit(a, "CAST(-2.5 AS INT)")).int);
    try std.testing.expectEqual(@as(i64, 2), (try evalLit(a, "CAST(2.5e0 AS INT)")).int);
    try std.testing.expectEqual(@as(f64, 2.5), (try evalLit(a, "CAST(2.5 AS DOUBLE)")).float);
}

test "numeric literals: a point makes an exact DECIMAL, an exponent a FLOAT, a wide integer a DECIMAL" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var ctx = TypeCtx{ .schema = .{ .fields = &.{} }, .arena = a };
    const typed = struct {
        fn f(c: *TypeCtx, al: std.mem.Allocator, d: *parser.Diagnostic, src: []const u8) !Type {
            return c.typeOf(try parser.parseExprStr(al, src, d));
        }
    }.f;

    const t = try typed(&ctx, a, &diag, "10.00");
    try std.testing.expectEqual(types.TypeKind.decimal, t.kind);
    try std.testing.expectEqual(@as(u8, 4), t.precision);
    try std.testing.expectEqual(@as(u8, 2), t.scale);
    try std.testing.expectEqual(@as(u8, 2), (try typed(&ctx, a, &diag, "0.05")).precision);
    try std.testing.expectEqual(@as(u8, 1), (try typed(&ctx, a, &diag, ".5")).scale);
    try std.testing.expectEqual(types.TypeKind.float, (try typed(&ctx, a, &diag, "1e3")).kind);
    try std.testing.expectEqual(types.TypeKind.float, (try typed(&ctx, a, &diag, "2.5E-1")).kind);
    try std.testing.expectEqual(types.TypeKind.decimal, (try typed(&ctx, a, &diag, "9223372036854775808")).kind);
    try std.testing.expectEqual(types.TypeKind.int, (try typed(&ctx, a, &diag, "-9223372036854775808")).kind);
    try std.testing.expect(std.meta.isError(parser.parseExprStr(a, "123456789012345678901234567890123456789", &diag)));

    try std.testing.expect((try evalLit(a, "0.1 + 0.2 = 0.3")).bool);
    try std.testing.expectEqual(@as(f64, 1000), (try evalLit(a, "1e3")).float);
    try std.testing.expectEqual(@as(f64, 0.25), (try evalLit(a, ".25e0")).float);
}

test "division: INT / INT truncates, a DECIMAL quotient takes PostgreSQL's scale, any zero divisor fails" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const decText = struct {
        fn f(al: std.mem.Allocator, src: []const u8, want: []const u8) !void {
            const d = (try evalLit(al, src)).decimal;
            try std.testing.expectEqualStrings(want, try formatDecimal(al, d.unscaled, d.scale));
        }
    }.f;
    try std.testing.expectEqual(@as(i64, 3), (try evalLit(a, "7 / 2")).int);
    try std.testing.expectEqual(@as(i64, -3), (try evalLit(a, "-7 / 2")).int);
    try decText(a, "1 / 3.0", "0.33333333333333333333");
    try decText(a, "10 / 3.0", "3.3333333333333333");
    try decText(a, "7.0 / 2", "3.5000000000000000");
    try decText(a, "9999 / 10000.0", "0.99990000000000000000");
    try decText(a, "10000 / 9999.0", "1.0001000100010001");
    try decText(a, "1 / 3000000.0", "0.000000333333333333333333");
    try decText(a, "2 / 0.0001", "20000.000000000000");
    try decText(a, "-1 / 6.0", "-0.16666666666666666667");
    try decText(a, "12345678901234567890.5 / 0.0003", "41152263004115226301666.6667");
    try decText(a, "123456789012345678901234567890 / 7", "17636684144620811271604938270");
    try std.testing.expectEqual(@as(f64, 2.5), (try evalLit(a, "5 / 2e0")).float);
    try std.testing.expectError(error.DivByZero, evalLit(a, "1 / 0"));
    try std.testing.expectError(error.DivByZero, evalLit(a, "1 / 0.0"));
    try std.testing.expectError(error.DivByZero, evalLit(a, "1 / 0e0"));
    try std.testing.expectError(error.DivByZero, evalLit(a, "1.5 % 0"));
}

test "a BOOL reads one word set as a CAST, a literal it meets and a PARAM, on the row and the batch path (D6)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "t", " Yes ", "Y", "1", "TRUE" }) |w| {
        const src = try std.fmt.allocPrint(a, "CAST('{s}' AS BOOL)", .{w});
        try std.testing.expectEqual(true, (try evalLit(a, src)).bool);
        try std.testing.expectEqual(true, (try paramFromText(a, Type.init(.bool), w)).?.bool);
        try std.testing.expectEqual(true, (try litAs(a, w, Type.init(.bool))).?.bool_lit);
    }
    for ([_][]const u8{ "f", "no", "N", "0", " false" }) |w| {
        const src = try std.fmt.allocPrint(a, "CAST('{s}' AS BOOL)", .{w});
        try std.testing.expectEqual(false, (try evalLit(a, src)).bool);
        try std.testing.expectEqual(false, (try paramFromText(a, Type.init(.bool), w)).?.bool);
        try std.testing.expectEqual(false, (try litAs(a, w, Type.init(.bool))).?.bool_lit);
    }
    for ([_][]const u8{ "on", "off", "tr", "fa", "ye", "2", "" }) |w| {
        const src = try std.fmt.allocPrint(a, "CAST('{s}' AS BOOL)", .{w});
        try std.testing.expectError(error.CastFailed, evalLit(a, src));
        try std.testing.expectEqual(@as(?Value, null), try paramFromText(a, Type.init(.bool), w));
        try std.testing.expectEqual(@as(?ast.Expr, null), try litAs(a, w, Type.init(.bool)));
    }
    const column = @import("column.zig");
    var sb = column.Builder.init(a, Type.init(.string).asNullable());
    for ([_]?[]const u8{ "t", " yes ", "0", null, "N", "on" }) |w| try sb.append(if (w) |x| .{ .string = x } else .null);
    var cols = [_]column.Column{try sb.finish()};
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = cols[0].ty }} };
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 6 };
    try @import("eval/testing_util.zig").expectVecMatchesRows(a, batch, &.{ "CAST(s AS BOOL)", "TRY_CAST(s AS BOOL)" }, false);
}

test "now() and today() read their own statement's clock on every row and batch, alternately and on two threads" {
    const column = @import("column.zig");
    const Stmt = struct {
        now_e: *const ast.Expr,
        today_e: *const ast.Expr,
        at: i64,
        day: i32,
        ok: bool = false,

        fn stamped(a: std.mem.Allocator, at: i64, day: i32) !@This() {
            var diag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const items = [_]ast.SelectItem{
                .{ .computed = .{ .name = "t", .expr = try parser.parseExprStr(a, "CASE WHEN x > 0 THEN coalesce(now(), now()) ELSE now() END", &diag) } },
                .{ .computed = .{ .name = "d", .expr = try parser.parseExprStr(a, "today()", &diag) } },
            };
            const stages = [_]ast.Stage{.{ .node = .{ .select = &items }, .pos = .{ .line = 1, .col = 1 } }};
            const out = try ast.stampClock(a, &stages, at);
            try std.testing.expect(items[1].computed.expr.call.now_us == null);
            const sel = out[0].node.select;
            return .{ .now_e = sel[0].computed.expr, .today_e = sel[1].computed.expr, .at = at, .day = day };
        }

        fn check(s: *const @This(), a: std.mem.Allocator, batch: Batch) !void {
            for (0..batch.len) |r| {
                try std.testing.expectEqual(s.at, (try evalRow(a, s.now_e, batch, r)).timestamp);
                try std.testing.expectEqual(s.day, (try evalRow(a, s.today_e, batch, r)).date);
            }
            const col = try evalColumn(a, s.now_e, batch, Type.init(.timestamp));
            for (0..batch.len) |r| try std.testing.expectEqual(s.at, col.getValue(r).timestamp);
            try std.testing.expectEqual(s.day, (try evalColumn(a, s.today_e, batch, Type.init(.date))).getValue(batch.len - 1).date);
        }

        fn loop(s: *@This(), batch: Batch) void {
            var ar = std.heap.ArenaAllocator.init(pagecache.process);
            defer ar.deinit();
            for (0..500) |_| {
                s.check(ar.allocator(), batch) catch return;
                _ = ar.reset(.retain_capacity);
            }
            s.ok = true;
        }
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "x", .ty = Type.init(.int) }} };
    var cols = [_]column.Column{try column.intColumn(a, &.{ 1, -2, 3, -4, 5 })};
    const batch = Batch{ .schema = &schema, .columns = &cols, .len = 5 };
    var s1 = try Stmt.stamped(a, 1_000_000_000_123_456, 11_574);
    var s2 = try Stmt.stamped(a, 86_400_000_000 * 20_000 + 7, 20_000);
    for (0..3) |_| {
        try s1.check(a, batch);
        try s2.check(a, batch);
    }
    const t1 = try std.Thread.spawn(.{}, Stmt.loop, .{ &s1, batch });
    const t2 = try std.Thread.spawn(.{}, Stmt.loop, .{ &s2, batch });
    t1.join();
    t2.join();
    try std.testing.expect(s1.ok and s2.ok);
    try std.testing.expect(@abs((try evalLit(a, "now()")).timestamp - std.time.microTimestamp()) < 60_000_000);
}

test "a PARAM's text reads as CAST reads it: no `_`, hex or untrimmed failures" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = Type.init(.int);
    const float = Type.init(.float);
    try std.testing.expect(try paramFromText(a, int, "1_000") == null);
    try std.testing.expect(try paramFromText(a, int, "0x10") == null);
    try std.testing.expect(try paramFromText(a, float, "0x1p3") == null);
    try std.testing.expect(try paramFromText(a, float, "1_0.5") == null);
    try std.testing.expectEqual(@as(i64, 5), (try paramFromText(a, int, " 5")).?.int);
    try std.testing.expectEqual(@as(i64, -42), (try paramFromText(a, int, "-42")).?.int);
    try std.testing.expectEqual(@as(f64, 1000), (try paramFromText(a, float, "1e3")).?.float);
    try std.testing.expect(std.math.isPositiveInf((try paramFromText(a, float, "1e400")).?.float));
    try std.testing.expect(std.math.isNan((try paramFromText(a, float, "nan")).?.float));
    try std.testing.expect(try paramFromText(a, int, "") == null);
    for ([_][]const u8{ "1_000", "0x10", " 5", "-42", "x", "", "9223372036854775808" }) |s| {
        const via_cast: ?i64 = if (castValue(a, .{ .string = s }, .int)) |v| v.int else |_| null;
        const p = try paramFromText(a, int, s);
        try std.testing.expectEqual(via_cast, if (p) |v| v.int else null);
    }
    try std.testing.expect((try paramFromText(a, Type.init(.bool), "true")).?.bool);
    try std.testing.expect(!(try paramFromText(a, Type.init(.bool), "false")).?.bool);
    try std.testing.expect((try paramFromText(a, Type.init(.bool), "TRUE")).?.bool);
    try std.testing.expect(try paramFromText(a, Type.init(.bool), "on") == null);
    try std.testing.expectEqual(@as(i32, 20729), (try paramFromText(a, Type.init(.date), "2026-10-03")).?.date);
    try std.testing.expect(try paramFromText(a, Type.init(.date), "2026-13-03") == null);
    try std.testing.expectEqual(@as(i128, 1250), (try paramFromText(a, Type.decimal(10, 2), "12.5")).?.decimal.unscaled);
    try std.testing.expectEqualStrings(" x ", (try paramFromText(a, Type.init(.string), " x ")).?.string);
}

test {
    _ = @import("eval/cast.zig");
    _ = @import("eval/fn_row.zig");
    _ = @import("eval/fn_typing.zig");
    _ = @import("eval/fn_vec.zig");
    _ = @import("eval/fn_similarity.zig");
    _ = @import("eval/fn_chunks.zig");
    _ = @import("eval/fn_split.zig");
    _ = @import("eval/fn_fuzzy.zig");
    _ = @import("eval/fn_extract_all.zig");
    _ = @import("eval/format.zig");
    _ = @import("eval/functions.zig");
    _ = @import("eval/row.zig");
    _ = @import("eval/strings.zig");
    _ = @import("eval/support.zig");
    _ = @import("eval/time.zig");
    _ = @import("eval/vec.zig");
    _ = @import("eval/testing_util.zig");
}
