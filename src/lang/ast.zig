//! Abstract syntax tree for the DSL. All nodes are arena-allocated by the parser;
//! recursive expression nodes use `*Expr` pointers into that same arena. Nothing
//! here is freed individually: the parser owns one arena for the whole program,
//! and the tree is immutable, so passes rebuild through `rebuildExpr`.
//!
//! Names and scope. A `Span` is 1-based with `end` just past the last character,
//! as an editor's range takes it. In a `QualName`, `safe[i]` says the separator
//! before `parts[i+1]` was `?.`; empty means none was. Only JSON-param paths honor
//! `?.` (a missing key yields null); on a plain column it is a type-check error.
//! A `$name` (`dollar`) is script scope: a PARAM, LET, loop variable or JSON
//! param. A bare name is a column, a `LET … IN` or a function binding, and nothing
//! script-scoped may stand in for it. A `lambda_var` is never a column, so no pass
//! collecting a query's columns takes `t` in `t -> t > 1` for one; lambdas are
//! values only as arguments of the JSON array functions.
//!
//! `Write.changes` is `USING changes (...)`, a change feed applied as a plain
//! UPSERT into any table that takes one: the arguments' values are the hidden
//! columns `Changes.seq_col`, `del_col` and `pos_col` a select stage computes,
//! and the stages after it keep each key's latest change (`parse/query.zig`
//! `changeStages`), so the write gets one row per key, its `position` column the
//! largest the key's changes held and `_deleted` its delete; `drop` names the
//! other columns the arguments read, which those stages leave out.
//!
//! Expressions. `LetIn` is inlined by `expand.zig`, so the type-checker and
//! evaluator never see it. `TRY_CAST` is `Cast` with `safe`: a failed conversion
//! is null, so it is always nullable. `is empty` is true for null or an empty
//! string; both null tests are total. A `Match` has a subject with `,`-alternated
//! patterns per arm, or no subject and a boolean guard per arm; `_` has neither.
//!
//! Set by the runtime, never surface syntax: `Read.where` (raw SQL pushed down
//! from a union stage's `@[where]`, untranslated), `Read.cols` (the columns later
//! stages provably need; empty is all, since a narrow `SELECT` once fetched all
//! 300 columns of a wide table), `Read.shape` (the schema a SQL read that runs a
//! pushed-down join hands on), `Join.right_filter` (a WHERE on the right side's
//! columns pushed into where that side is read) and a window's `top_k`.
//!
//! Semantics the nodes carry. A null-aware anti join (`NOT IN (SELECT ...)`),
//! unlike `NOT EXISTS`, keeps no row when the subquery returned a NULL, and keeps
//! a NULL `x` only against an empty one. `INTERSECT`/`EXCEPT` compare NULLs equal,
//! unlike join keys. A `UNION ALL BY NAME` reconciles arms to a canon schema by
//! name (take, NULL-fill, drop, cast); plain `UNION ALL` aligns by position. A
//! window stage is a breaker, bounded by its largest partition; its keys and
//! arguments are plain columns (the parser computes expressions into hidden ones
//! first). A function is an aggregate or one that exists only over a window
//! (`WinKind`); `offset` is LAG/LEAD's step, NTILE's bucket count and NTH_VALUE's
//! position. A frame offset is kept as written, a non-negative number or an
//! `INTERVAL`, for the plan to read in the order key's units. Without a frame it is
//! the whole partition, or with `ORDER BY` everything up to the current row's peers.
//! `FROM RANGE` bounds and `CALL` arguments resolve at plan time.
//!
//! Statements. A statement `LET` is folded once at plan time in declaration order
//! and is sealed: never bound from outside. Its query form takes one column of one
//! row, and zero rows read as NULL. `PRINT` writes through the run logger to stderr, never stdout, which is
//! the data contract. A fired `THROW` aborts before a row is read and is never
//! transient. A function body is an expression (inlined by `expand.zig`, recursion
//! rejected), a statement block run by `CALL` with its parameters as loop
//! variables, or a table query whose tokens re-parse at every `FROM f(args)`, so
//! nothing downstream sees the call. Without `OR REPLACE` a duplicate function is
//! an error; a parameter's declared type is checked only against literal
//! arguments, and defaults may only trail. `FOR EACH` runs its body per row of a
//! discovery read, a JSON-array param or an in-engine query; declared loop types
//! let a `match` compare as that type rather than as strings. A statement `match`
//! with no matching arm and no `_` is a no-op. `EXPLAIN COSTS` is refused, as
//! there is no cost model.

const std = @import("std");
const msgfmt = @import("../base/msgfmt.zig");
const types = @import("types.zig");
const token = @import("token.zig");

/// `file` indexes `Program.files`: 0 is the script itself, others an `@include`d file.
pub const Pos = struct { line: u32, col: u32, file: u16 = 0 };

pub const Span = struct { start: Pos, end: Pos };

pub const QualName = struct {
    parts: []const []const u8,
    safe: []const bool = &.{},
    dollar: bool = false,
    span: ?Span = null,
    sides: []const []const u8 = &.{},

    pub fn single(self: QualName) ?[]const u8 {
        return if (self.parts.len == 1) self.parts[0] else null;
    }
    pub fn last(self: QualName) []const u8 {
        return self.parts[self.parts.len - 1];
    }
    pub fn one(arena: std.mem.Allocator, name: []const u8) error{OutOfMemory}!QualName {
        const parts = try arena.alloc([]const u8, 1);
        parts[0] = name;
        return .{ .parts = parts };
    }
    /// Whether both name the same parts, as written.
    pub fn eql(a: QualName, b: QualName) bool {
        if (a.parts.len != b.parts.len) return false;
        for (a.parts, b.parts) |x, y| if (!std.mem.eql(u8, x, y)) return false;
        return true;
    }
};

/// `distinct` and `not_distinct` are `IS [NOT] DISTINCT FROM`: `<>` and `=` that treat
/// two nulls as equal and a null as unequal to any value, never null themselves.
pub const BinOp = enum { add, sub, mul, div, mod, bit_and, bit_or, bit_xor, shl, shr, eq, ne, lt, le, gt, ge, @"and", @"or", distinct, not_distinct };
pub const UnOp = enum { neg, not, bit_not };

pub const Expr = union(enum) {
    null_lit,
    bool_lit: bool,
    int_lit: i64,
    float_lit: f64,
    dec_lit: DecLit,
    str_lit: []const u8,
    field: QualName,
    unary: Unary,
    binary: Binary,
    call: Call,
    cond: Cond,
    match: Match,
    cast: Cast,
    is_null: IsNull,
    index: Index,
    let_in: LetIn,
    lambda: Lambda,
    lambda_var: []const u8,

    pub const DecLit = struct {
        unscaled: i128 align(8),
        scale: u8,

        /// Its digits, at least its scale and one: `0.05` is `DECIMAL(2,2)`.
        pub fn precision(self: DecLit) u8 {
            var n: u8 = 0;
            var u = @abs(self.unscaled);
            while (u > 0) : (u /= 10) n += 1;
            return @max(n, self.scale, 1);
        }

        /// The literal as SQL writes it, every scale digit kept: `10.00`, `0.5`.
        pub fn format(self: DecLit, w: *std.Io.Writer) std.Io.Writer.Error!void {
            var buf: [48]u8 = undefined;
            const digits = std.fmt.bufPrint(&buf, "{d}", .{@abs(self.unscaled)}) catch unreachable;
            if (self.unscaled < 0) try w.writeByte('-');
            if (digits.len <= self.scale) {
                try w.writeAll("0.");
                try w.splatByteAll('0', self.scale - digits.len);
                return w.writeAll(digits);
            }
            const int_len = digits.len - self.scale;
            try w.writeAll(digits[0..int_len]);
            if (self.scale > 0) {
                try w.writeByte('.');
                try w.writeAll(digits[int_len..]);
            }
        }
    };
    pub const Unary = struct { op: UnOp, e: *Expr };
    pub const Binary = struct { op: BinOp, l: *Expr, r: *Expr };
    /// `acc`: a top-level `json_reduce`'s accumulator type, settled at plan time over
    /// its input's schema (`analyze.coerceLits`); unset, the run types it per row.
    pub const Call = struct { name: []const u8, args: []const *Expr, distinct: bool = false, span: ?Span = null, now_us: ?i64 = null, acc: ?types.Type = null };
    pub const Cond = struct { cond: *Expr, then: *Expr, els: *Expr };
    pub const LetIn = struct { name: []const u8, value: *Expr, body: *Expr };
    pub const Lambda = struct { params: []const []const u8, body: *Expr };
    pub const Cast = struct { e: *Expr, ty: types.Type, safe: bool = false };
    /// `e[key]`: a list's element (1-based), a map's value, or a struct's field by
    /// its constant name (`e.name` after an index parses so).
    pub const Index = struct { e: *Expr, key: *Expr };
    pub const NullTest = enum { is_null, is_empty };
    pub const IsNull = struct { e: *Expr, negated: bool, kind: NullTest = .is_null };
};

pub const Match = struct {
    subject: ?*Expr,
    arms: []const MatchArm,
};

pub const MatchArm = struct {
    pats: []const *Expr,
    guard: ?*Expr,
    value: *Expr,
    is_default: bool,
};

/// `e` in a node of its own in `arena`, the one way an expression is allocated.
/// Whether two values of an AST type say the same thing wherever their text stood:
/// positions and spans are passed over, as are a token's line and column, so a
/// script and its reformatted text compare equal.
pub fn sameShape(comptime T: type, a: T, b: T) bool {
    if (T == Pos or T == Span or T == ?Pos or T == ?Span) return true;
    if (T == token.Token) return a.tag == b.tag and std.mem.eql(u8, a.text, b.text);
    switch (@typeInfo(T)) {
        .@"struct" => |s| {
            inline for (s.fields) |f| if (!sameShape(f.type, @field(a, f.name), @field(b, f.name))) return false;
            return true;
        },
        .@"union" => |u| {
            const Tag = u.tag_type orelse @compileError("sameShape needs a tagged union: " ++ @typeName(T));
            if (@as(Tag, a) != @as(Tag, b)) return false;
            inline for (u.fields) |f| if (@as(Tag, a) == @field(Tag, f.name)) return sameShape(f.type, @field(a, f.name), @field(b, f.name));
            unreachable;
        },
        .pointer => |p| switch (p.size) {
            .one => return sameShape(p.child, a.*, b.*),
            .slice => {
                if (a.len != b.len) return false;
                if (p.child == u8) return std.mem.eql(u8, a, b);
                for (a, b) |x, y| if (!sameShape(p.child, x, y)) return false;
                return true;
            },
            else => return a == b,
        },
        .optional => |o| {
            if (a == null or b == null) return a == null and b == null;
            return sameShape(o.child, a.?, b.?);
        },
        .array => |arr| {
            for (a, b) |x, y| if (!sameShape(arr.child, x, y)) return false;
            return true;
        },
        .float => return @as(std.meta.Int(.unsigned, @bitSizeOf(T)), @bitCast(a)) == @as(std.meta.Int(.unsigned, @bitSizeOf(T)), @bitCast(b)),
        .void => return true,
        .@"enum", .int, .bool => return a == b,
        else => @compileError("sameShape cannot compare " ++ @typeName(T)),
    }
}

pub noinline fn mk(arena: std.mem.Allocator, e: Expr) error{OutOfMemory}!*Expr {
    const p = try arena.create(Expr);
    p.* = e;
    return p;
}

/// Rebuilds `e` with each child replaced by `recur(ctx, child)`, copying every own
/// field exactly; leaves are shared. The single place that enumerates `Expr`'s
/// fields, so no pass can drop one on rebuild (that bug hit `is_null.kind` three times).
pub fn rebuildExpr(arena: std.mem.Allocator, e: *const Expr, ctx: anytype, comptime recur: anytype) !*Expr {
    return switch (e.*) {
        .null_lit, .bool_lit, .int_lit, .float_lit, .dec_lit, .str_lit, .field, .lambda_var => @constCast(e),
        .lambda => |l| try mk(arena, .{ .lambda = .{ .params = l.params, .body = try recur(ctx, l.body) } }),
        .unary => |u| try mk(arena, .{ .unary = .{ .op = u.op, .e = try recur(ctx, u.e) } }),
        .binary => |b| try mk(arena, .{ .binary = .{ .op = b.op, .l = try recur(ctx, b.l), .r = try recur(ctx, b.r) } }),
        .cond => |c| try mk(arena, .{ .cond = .{ .cond = try recur(ctx, c.cond), .then = try recur(ctx, c.then), .els = try recur(ctx, c.els) } }),
        .cast => |c| try mk(arena, .{ .cast = .{ .e = try recur(ctx, c.e), .ty = c.ty, .safe = c.safe } }),
        .index => |x| try mk(arena, .{ .index = .{ .e = try recur(ctx, x.e), .key = try recur(ctx, x.key) } }),
        .is_null => |n| try mk(arena, .{ .is_null = .{ .e = try recur(ctx, n.e), .negated = n.negated, .kind = n.kind } }),
        .let_in => |l| try mk(arena, .{ .let_in = .{ .name = l.name, .value = try recur(ctx, l.value), .body = try recur(ctx, l.body) } }),
        .call => |c| blk: {
            const args = try arena.alloc(*Expr, c.args.len);
            for (c.args, args) |a, *out| out.* = try recur(ctx, a);
            break :blk try mk(arena, .{ .call = .{ .name = c.name, .args = args, .distinct = c.distinct, .span = c.span, .now_us = c.now_us, .acc = c.acc } });
        },
        .match => |m| blk: {
            const subject = if (m.subject) |s| try recur(ctx, s) else null;
            const arms = try arena.alloc(MatchArm, m.arms.len);
            for (m.arms, arms) |arm, *out| {
                const pats = try arena.alloc(*Expr, arm.pats.len);
                for (arm.pats, pats) |p, *po| po.* = try recur(ctx, p);
                out.* = .{
                    .pats = pats,
                    .guard = if (arm.guard) |g| try recur(ctx, g) else null,
                    .value = try recur(ctx, arm.value),
                    .is_default = arm.is_default,
                };
            }
            break :blk try mk(arena, .{ .match = .{ .subject = subject, .arms = arms } });
        },
    };
}

/// `stages` with every `now()` and `today()` call in them, wherever an expression
/// sits, carrying `now_us`, so a statement reads one instant on every
/// row, batch and lane while another statement keeps its own. What holds an
/// expression is copied into `arena`; `stages` is left as it was.
pub fn stampClock(arena: std.mem.Allocator, stages: []const Stage, now_us: i64) error{OutOfMemory}![]const Stage {
    return Clock.walk([]const Stage, .{ .arena = arena, .now_us = now_us }, stages);
}

const Clock = struct {
    arena: std.mem.Allocator,
    now_us: i64,

    fn expr(cx: Clock, e: *const Expr) error{OutOfMemory}!*Expr {
        const out = try rebuildExpr(cx.arena, e, cx, expr);
        if (out.* == .call and out.call.args.len == 0 and (std.mem.eql(u8, out.call.name, "now") or std.mem.eql(u8, out.call.name, "today")))
            out.call.now_us = cx.now_us;
        return out;
    }

    /// `v` rebuilt through every field, optional, slice and union arm its type has,
    /// down to each `*Expr`; text and other pointers are shared.
    fn walk(comptime T: type, cx: Clock, v: T) error{OutOfMemory}!T {
        if (T == Expr) return (try cx.expr(&v)).*;
        switch (@typeInfo(T)) {
            .pointer => |p| {
                if (p.child == Expr and p.size == .one) return cx.expr(v);
                if (p.size != .slice or p.child == u8 or p.child == []const u8) return v;
                const out = try cx.arena.alloc(p.child, v.len);
                for (v, out) |x, *o| o.* = try walk(p.child, cx, x);
                return out;
            },
            .optional => |o| return if (v) |x| try walk(o.child, cx, x) else null,
            .@"struct" => |s| {
                var out = v;
                inline for (s.fields) |f| {
                    if (!f.is_comptime) @field(out, f.name) = try walk(f.type, cx, @field(v, f.name));
                }
                return out;
            },
            .@"union" => |u| {
                if (u.tag_type == null) return v;
                switch (v) {
                    inline else => |x, tag| return @unionInit(T, @tagName(tag), try walk(@TypeOf(x), cx, x)),
                }
            },
            else => return v,
        }
    }
};

/// The call a SELECT item's alias is read through where another item, or WHERE, names
/// it. Its two arguments are the column of that name and the item's own expression: it
/// is the first where the rows read have such a column, else the second. A query that
/// named a column before items could be reused so still means that column.
pub const reused_call = "\x00reused";

pub fn isReused(e: *const Expr) bool {
    return e.* == .call and std.mem.eql(u8, e.call.name, reused_call);
}

/// Whether `st`, a SELECT or a filter, reads an alias through `reused_call`; the parser
/// writes one nowhere else.
pub fn reusesAlias(st: Stage) bool {
    const S = struct {
        fn hit(_: void, n: *const Expr) ?bool {
            return if (isReused(n)) true else null;
        }
    };
    return switch (st.node) {
        .filter => |e| anyExpr(e, {}, S.hit),
        .select => |items| for (items) |it| {
            if (it == .computed and anyExpr(it.computed.expr, {}, S.hit)) break true;
        } else false,
        else => false,
    };
}

/// What settles an alias read through `reused_call`, given its two arguments: true for
/// the column, false for the expression, null to leave it.
pub const Settler = struct {
    ctx: *anyopaque,
    f: *const fn (*anyopaque, QualName, *const Expr) ?bool,
};

/// `st` with each alias it reads settled by `by`.
pub fn settleReused(arena: std.mem.Allocator, st: Stage, by: Settler) error{OutOfMemory}!Stage {
    const Cx = struct {
        arena: std.mem.Allocator,
        by: Settler,

        fn recur(cx: @This(), e: *const Expr) error{OutOfMemory}!*Expr {
            if (isReused(e)) if (cx.by.f(cx.by.ctx, e.call.args[0].field, e.call.args[1])) |own|
                return if (own) e.call.args[0] else recur(cx, e.call.args[1]);
            return rebuildExpr(cx.arena, e, cx, recur);
        }
    };
    const cx = Cx{ .arena = arena, .by = by };
    var out = st;
    switch (st.node) {
        .filter => |e| out.node = .{ .filter = try Cx.recur(cx, e) },
        .select => |items| {
            const o = try arena.dupe(SelectItem, items);
            for (o) |*it| if (it.* == .computed) {
                it.computed.expr = try Cx.recur(cx, it.computed.expr);
            };
            out.node = .{ .select = o };
        },
        else => {},
    }
    return out;
}

pub const Hint = struct { key: []const u8, value: HintVal, pos: Pos };

pub const HintVal = union(enum) {
    flag,
    str: []const u8,
    int: i64,
    ident: []const u8,
    /// A constant expression (`10 * $n`, `CAST($d AS STRING)`), which the run
    /// evaluates against the script's and the loop's names before anything reads it.
    expr: *const Expr,
    /// A value known only once the statement runs (a `$name` or a `${...}` hole),
    /// as `check` sees it: its key is checked, its value when it runs.
    later,
};

pub const Read = struct {
    connector: []const u8,
    form: ReadForm,
    where: []const u8 = "",
    cols: []const []const u8 = &.{},
    /// Whether `cols` is what the stages after the read take, which may be no column
    /// at all (a `count(*)`): the query names its columns, so a reader may pass over
    /// one it never sampled. False when nothing narrowed the read.
    projected: bool = false,
    /// Set by the runtime on a SQL query read that stands for engine stages the source
    /// now runs (a join, an aggregate over one): the schema those stages would have
    /// output, which the read's rows take in place of the source's own.
    shape: ?*const ReadShape = null,
    /// Set by the runtime on a file's read whose rows are in memory already, as the scan
    /// cache's are: their name there (`Env.materialized`). The plan is the file's, and
    /// what opens the read takes those rows instead.
    held: ?[]const u8 = null,
    /// Set by the runtime on a read whose columns no plan could tell offline, once it knows
    /// them: their names, by which a bare name in a condition is told to be this side's.
    names: ?[]const []const u8 = null,
};

/// The columns a pushed-down SQL read hands on: `schema` as the engine stages it stands
/// for would have typed them, each column's join side in `rel` and `base`, and where
/// known, the table column each one reads (`origins`), for the catalog's facts.
pub const ReadShape = struct {
    schema: types.Schema,
    origins: []const Origin = &.{},

    pub const Origin = struct { name: []const u8, table: QualName, column: []const u8 };
};

pub const ReadForm = union(enum) {
    table: QualName,
    query: []const u8,
    path: []const u8,
    builtin: BuiltinRead,
    unit,
    /// `VALUES (..), (..)`: the rows as written, read through the `unit` connector.
    values: []const []const *Expr,
};

pub const BuiltinRead = struct { name: []const u8, args: []const *Expr };

pub const SelectItem = union(enum) {
    star,
    star_except: []const []const u8,
    star_rename: []const Rename,
    /// The second half of `* REPLACE (e AS c)`: every input column in its place, each
    /// `to` (`c`) holding the value of the hidden column `from` that the select before
    /// it computed, which is dropped; the rest pass through as they stand.
    star_replace: []const Rename,
    star_of: StarOf,
    field: QualName,
    computed: Computed,

    pub const Computed = struct { name: []const u8, expr: *Expr };
    /// `rel`, when set, is the table the renamed column reads as being of, so a
    /// grouping set's key copy still answers to `r.r_name`.
    pub const Rename = struct { from: []const u8, to: []const u8, rel: []const u8 = "" };
    /// `t.*` over a join: the columns of the join side `rel`, or with `rel` empty the
    /// FROM table's, those of none of the join sides `rights`; less the hidden `drop`. A
    /// join side's go by the names they have in it, as the join may have named one apart,
    /// the FROM table's by their own.
    /// A USING side's own key copy (`copies`) is listed in its place under its key's name.
    /// `marks`: a column not under its table's name is so for a clash, which a bare
    /// reference to that name after it still is. `as` is what the FROM table's columns are
    /// then known by. `only` and `less` pick among `rel`'s by the names they have in their
    /// table, those alone and all but those.
    pub const StarOf = struct {
        rel: []const u8 = "",
        rights: []const []const u8 = &.{},
        drop: []const []const u8 = &.{},
        copies: []const Rename = &.{},
        marks: bool = false,
        as: []const u8 = "",
        only: []const []const u8 = &.{},
        less: []const []const u8 = &.{},
    };
};

/// `UNNEST(col)`: `field` is the column's name, `rel` the table it was qualified
/// with (`UNNEST(t.col)`), empty when bare.
/// `used`: the names the stages after it read, up to the next that makes its own
/// columns, when the planner proved them (`plan.markExplodes`); null when unknown.
pub const Explode = struct { field: []const u8, as_name: ?[]const u8, delim: ?[]const u8 = null, json: bool = false, rel: []const u8 = "", used: ?[]const []const u8 = null };

/// `count_expr` and `offset_expr` are a LIMIT or OFFSET written as an expression of
/// `$name`s and literals, evaluated into `count` and `offset` once the script's values
/// are known; until then `count` is no bound.
pub const Limit = struct { count: u64, offset: u64 = 0, count_expr: ?*Expr = null, offset_expr: ?*Expr = null, with_ties: bool = false };

pub const Distinct = struct { on: ?[]const QualName };

/// `nulls_first` is resolved at parse time: as written, or else as DESC.
/// `position`, when not 0, is `ORDER BY n` over a SELECT list with a `*`: the n-th
/// column of the input, known once its schema is; `field` then spells n.
pub const SortKey = struct {
    field: QualName,
    desc: bool,
    nulls_first: bool,
    position: u32 = 0,

    pub fn nullsLabel(self: SortKey) []const u8 {
        if (self.nulls_first == self.desc) return "";
        return if (self.nulls_first) " NULLS FIRST" else " NULLS LAST";
    }
};
/// `hidden`: how many columns of the input, its last, no position counts, being keys carried
/// beside a list with a `*`.
pub const Sort = struct { keys: []const SortKey, hidden: usize = 0 };

pub const AggFunc = enum {
    count,
    sum,
    avg,
    min,
    max,
    median,
    count_if,
    bool_and,
    bool_or,
    bit_and,
    bit_or,
    bit_xor,
    var_samp,
    var_pop,
    stddev_samp,
    stddev_pop,
    any_value,
    arg_max,
    arg_min,
    array_agg,
    string_agg,
    percentile_cont,
    percentile_disc,
    skewness,
    kurtosis,
    product,
    mode,
    entropy,
};
pub const AggItem = struct { name: []const u8, func: AggFunc, arg: ?*Expr, distinct: bool = false };
pub const Aggregate = struct { aggs: []const AggItem, by: []const QualName, by_rest: ?[]const []const u8 = null, on_empty: []const []const u8 = &.{}, rolls: ?*const Rolls = null };

/// What an aggregate over grouping sets comes to, beside the stages that spell it out:
/// the groups of all of `keys`, rolled up into each of `sets` (places in `keys`). Those
/// three stages before it make a row for every set of each row; a run that can merge
/// groups groups the rows once and merges them instead. Its own `by` is, for each key,
/// the key and, where `bits` says so, its GROUPING() column, then the set's id.
pub const Rolls = struct { keys: []const QualName, sets: []const []const usize, bits: []const bool };

/// `asof` and `asof_left` are `ASOF [LEFT] JOIN`: each left row with the one right
/// row of equal keys nearest it by `Join.asof`'s inequality, or none.
pub const JoinKind = enum { inner, left, semi, anti, right, full, cross, asof, asof_left };

/// An ASOF join's inequality, `left op right`: the left side's column and the right
/// side's (a computed value under its hidden name), `op` as written with the left
/// value first. `ge` takes the right row of the greatest value at most the left one,
/// `gt` strictly below it, `le` the least at least it, `lt` strictly above.
pub const Asof = struct {
    op: Op,
    left: QualName,
    right: QualName,

    pub const Op = enum { ge, gt, le, lt };

    pub fn text(op: Op) []const u8 {
        return switch (op) {
            .ge => ">=",
            .gt => ">",
            .le => "<=",
            .lt => "<",
        };
    }
};

/// Whether `n` is one of `names`, byte for byte.
pub fn nameIn(names: []const []const u8, n: []const u8) bool {
    for (names) |x| if (std.mem.eql(u8, x, n)) return true;
    return false;
}
/// Whether `e` calls `search`, which reads whole rows, or an alias not settled yet
/// (`reused_call`): no column list proves what it needs, so a filter holding one is
/// never moved across a select or a join.
pub fn hasSearch(e: *const Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const Expr) ?bool {
            return if (n.* == .call and (std.mem.eql(u8, n.call.name, "search") or isReused(n))) true else null;
        }
    };
    return anyExpr(e, {}, S.hit);
}

/// Whether a `search` in `e` reads whole rows: it searches a star (`*`, `t.*`,
/// `* EXCEPT`), which no column list proves. One searching `(a, b)` reads those
/// columns alone, which `searchFields` gives. So, for all a column list tells, does an
/// alias not settled yet (`reused_call`).
pub fn searchesRows(e: *const Expr) bool {
    const S = struct {
        fn hit(_: void, n: *const Expr) ?bool {
            if (isReused(n)) return true;
            if (n.* != .call or !std.mem.eql(u8, n.call.name, "search")) return null;
            const items = searchList(n.call) orelse return true;
            for (items) |it| if (!std.mem.startsWith(u8, it.str_lit, "=")) return true;
            return null;
        }
    };
    return anyExpr(e, {}, S.hit);
}

/// The columns the `(a, t.b)` lists of `e`'s `search` calls name, appended to `out`
/// as references, a qualified one split as `search` resolves it.
pub fn searchFields(arena: std.mem.Allocator, e: *const Expr, out: *std.array_list.Managed(QualName)) error{OutOfMemory}!void {
    const S = struct {
        arena: std.mem.Allocator,
        out: *std.array_list.Managed(QualName),
        fn add(s: *const @This(), n: *const Expr) ?bool {
            if (n.* != .call or !std.mem.eql(u8, n.call.name, "search")) return null;
            for (searchList(n.call) orelse return null) |it| if (std.mem.startsWith(u8, it.str_lit, "=")) {
                var parts = std.array_list.Managed([]const u8).init(s.arena);
                var split = std.mem.splitScalar(u8, it.str_lit[1..], '.');
                while (split.next()) |p| parts.append(p) catch return true;
                s.out.append(.{ .parts = parts.items }) catch return true;
            };
            return null;
        }
    };
    if (anyExpr(e, &S{ .arena = arena, .out = out }, S.add)) return error.OutOfMemory;
}

/// The tables a `search` in `e` searches whole (`t.*`), each appended to `out` as `t.*`.
pub fn searchTables(arena: std.mem.Allocator, e: *const Expr, out: *std.array_list.Managed(QualName)) error{OutOfMemory}!void {
    const S = struct {
        arena: std.mem.Allocator,
        out: *std.array_list.Managed(QualName),
        fn add(s: *const @This(), n: *const Expr) ?bool {
            if (n.* != .call or !std.mem.eql(u8, n.call.name, "search")) return null;
            for (searchList(n.call) orelse return null) |it| if (std.mem.startsWith(u8, it.str_lit, "*@")) {
                const parts = s.arena.dupe([]const u8, &.{ it.str_lit[2..], "*" }) catch return true;
                s.out.append(.{ .parts = parts }) catch return true;
            };
            return null;
        }
    };
    if (anyExpr(e, &S{ .arena = arena, .out = out }, S.add)) return error.OutOfMemory;
}

/// A `search` call's column items, each a string the parser wrote (`*`, `*@t`, `-c`,
/// `=c`), or null when its first argument is not that list.
fn searchList(c: Expr.Call) ?[]const *Expr {
    if (c.args.len < 2 or c.args[0].* != .call or !std.mem.eql(u8, c.args[0].call.name, "search_cols")) return null;
    for (c.args[0].call.args) |a| if (a.* != .str_lit) return null;
    return c.args[0].call.args;
}

/// The input column a projection outputs as `name`, or null when it computes it,
/// drops it, fills it from a `$param`, or outputs two columns of that name (a
/// reference to it is ambiguous). The one trace of a name through a SELECT that
/// pushdown keeps, so filters and top-N keys descend by the same rule, and the one the
/// parser's ORDER BY placement walks back by.
pub fn projectedFrom(arena: std.mem.Allocator, items: []const SelectItem, name: []const u8) !?QualName {
    var named: usize = 0;
    var all = false;
    for (items) |it| switch (it) {
        .field => |q| if (std.mem.eql(u8, q.last(), name)) {
            named += 1;
        },
        .computed => |c| if (std.mem.eql(u8, c.name, name)) {
            named += 1;
        },
        .star => all = true,
        .star_except => |names| all = all or for (names) |x| {
            if (std.mem.eql(u8, x, name)) break false;
        } else true,
        else => {},
    };
    if (named > 1 or (named == 1 and all)) return null;
    var star = false;
    for (items) |it| switch (it) {
        .star => star = true,
        .star_except => |names| {
            for (names) |x| if (std.mem.eql(u8, x, name)) return null;
            star = true;
        },
        .star_rename, .star_replace => |rs| {
            for (rs) |r| {
                if (std.mem.eql(u8, r.to, name)) return try QualName.one(arena, r.from);
                if (std.mem.eql(u8, r.from, name)) return null;
            }
            star = true;
        },
        .star_of => return null,
        .field => |q| if (std.mem.eql(u8, q.last(), name)) return q,
        .computed => |c| if (std.mem.eql(u8, c.name, name)) {
            if (c.expr.* == .field and !c.expr.field.dollar) return c.expr.field;
            return null;
        },
    };
    return if (star) try QualName.one(arena, name) else null;
}

/// The conjuncts of `e`, its `AND` chain flattened left to right; `P` is `*Expr` or
/// `*const Expr`, as the caller's list holds.
pub fn splitAnd(comptime P: type, e: P, out: *std.array_list.Managed(P)) std.mem.Allocator.Error!void {
    if (e.* == .binary and e.binary.op == .@"and") {
        try splitAnd(P, e.binary.l, out);
        return splitAnd(P, e.binary.r, out);
    }
    try out.append(e);
}

/// Every column reference in `e`, `$param` and LET references included, in the order
/// `anyExpr` meets them; a lambda's parameter is none.
pub fn fieldsOf(e: *const Expr, out: *std.array_list.Managed(QualName)) error{OutOfMemory}!void {
    const S = struct {
        fn add(o: *std.array_list.Managed(QualName), n: *const Expr) ?bool {
            if (n.* != .field) return null;
            o.append(n.field) catch return true;
            return false;
        }
    };
    if (anyExpr(e, out, S.add)) return error.OutOfMemory;
}

/// Whether `pred` holds of `e` or of an expression inside it: `pred` answers true
/// (found), false (not here, nor below) or null (look inside). With `rebuildExpr`,
/// the one place that enumerates `Expr`'s children.
pub fn anyExpr(e: *const Expr, ctx: anytype, comptime pred: fn (@TypeOf(ctx), *const Expr) ?bool) bool {
    if (pred(ctx, e)) |hit| return hit;
    return switch (e.*) {
        .null_lit, .bool_lit, .int_lit, .float_lit, .dec_lit, .str_lit, .field, .lambda_var => false,
        .lambda => |l| anyExpr(l.body, ctx, pred),
        .unary => |u| anyExpr(u.e, ctx, pred),
        .binary => |b| anyExpr(b.l, ctx, pred) or anyExpr(b.r, ctx, pred),
        .cond => |c| anyExpr(c.cond, ctx, pred) or anyExpr(c.then, ctx, pred) or anyExpr(c.els, ctx, pred),
        .cast => |c| anyExpr(c.e, ctx, pred),
        .index => |x| anyExpr(x.e, ctx, pred) or anyExpr(x.key, ctx, pred),
        .is_null => |n| anyExpr(n.e, ctx, pred),
        .let_in => |l| anyExpr(l.value, ctx, pred) or anyExpr(l.body, ctx, pred),
        .call => |c| for (c.args) |a| {
            if (anyExpr(a, ctx, pred)) break true;
        } else false,
        .match => |m| blk: {
            if (m.subject) |s| if (anyExpr(s, ctx, pred)) break :blk true;
            for (m.arms) |arm| {
                for (arm.pats) |p| if (anyExpr(p, ctx, pred)) break :blk true;
                if (arm.guard) |g| if (anyExpr(g, ctx, pred)) break :blk true;
                if (anyExpr(arm.value, ctx, pred)) break :blk true;
            }
            break :blk false;
        },
    };
}

/// An `=` of the ON whose sides the parser cannot tell apart, its columns written
/// without a table (`trim(code) = cast(cr AS string)`). The plan decides by where
/// the columns resolve: one side each makes a computed key, named `left_name` and
/// `right_name` on the side that computes it; both on one side make a filter. A
/// value with a column qualified by a left table's name (`a_left`, `b_left`) is
/// the left side's, and a `b` written with the joined table's alone (`b_right`, the
/// name taken off) the right side's.
pub const DeferredKey = struct {
    a: *Expr,
    b: *Expr,
    left_name: []const u8,
    right_name: []const u8,
    pos: Pos,
    a_left: bool = false,
    b_left: bool = false,
    b_right: bool = false,
    /// The WHERE equality this key came from (`FROM a, b WHERE a.k = b.k`), over both
    /// sides as written: the condition each pair is tested by when the hash cannot
    /// compare the two values (a DATE with a TIMESTAMP). Null for an ON's key.
    where: ?*Expr = null,
};

/// Whether a key pair's left and right columns were placed by a qualifier (`e.mgr =
/// m.id`); a loose one, or a pair past the end of `Join.pins`, is placed by where
/// its names resolve.
pub const KeyPin = struct { left: bool = false, right: bool = false };

/// `x` for a right column a join called `x_r` or `x_r2` as a left one has its name
/// (`Join.clashMark`).
pub fn clashBase(n: []const u8) ?[]const u8 {
    const at = std.mem.lastIndexOf(u8, n, "_r") orelse return null;
    for (n[at + 2 ..]) |c| if (!std.ascii.isDigit(c)) return null;
    const base = std.mem.trimRight(u8, n[0..at], "\x00");
    return if (base.len > 0) base else null;
}

pub const Join = struct {
    kind: JoinKind,
    binding: []const u8,
    alias: []const u8 = "",
    left_keys: []const QualName,
    right_keys: []const QualName,
    pins: []const KeyPin = &.{},
    null_aware: bool = false,
    right_filter: ?*Expr = null,
    deferred: []const DeferredKey = &.{},
    /// The rest of an outer join's ON, over a left row and a right row together:
    /// a pair joins only where it holds, so an unmatched row still comes out. With
    /// no key it is the whole ON, of any join kind.
    residual: ?*Expr = null,
    /// Columns written with the FROM table's alias (`l.x`), which that table, this
    /// join's left input, must have.
    own_cols: []const QualName = &.{},
    /// The join is of a comma list read out of order (`parse/comma.zig`), so what a clash
    /// calls a column is not what the list as written has it called, and is no name a
    /// query can read (`clashMark`).
    turned: bool = false,
    /// In a part of a comma list past the first: the tables ahead of this one since the
    /// comma, the only ones its ON sees, and an empty name for an UNNEST's columns.
    near: []const []const u8 = &.{},
    /// An ASOF join's inequality, set exactly for the `asof` kinds; its `=` keys are
    /// `left_keys` and `right_keys`, none at all for one over the whole right side.
    asof: ?Asof = null,

    /// What a right side's column whose name is taken gets after it, `2`, `3`, ... past it
    /// where that is taken too.
    pub fn clashMark(self: Join) []const u8 {
        return if (self.turned) "\x00_r" else "_r";
    }

    /// An ON with no `=` key, run as a nested-loop join.
    pub fn keyless(self: Join) bool {
        return self.kind != .cross and self.asof == null and self.left_keys.len == 0 and self.deferred.len == 0;
    }

    /// Which names of key pair `i` a qualifier placed. One it did not may be either
    /// side's until each side's columns are known.
    pub fn pin(self: Join, i: usize) KeyPin {
        return if (i < self.pins.len) self.pins[i] else .{};
    }

    pub fn rightStages(self: Join, arena: std.mem.Allocator, stages: []const Stage) ![]const Stage {
        const f = self.right_filter orelse return stages;
        const out = try arena.alloc(Stage, stages.len + 1);
        @memcpy(out[0..stages.len], stages);
        out[stages.len] = .{ .node = .{ .filter = f }, .pos = if (stages.len > 0) stages[0].pos else .{ .line = 0, .col = 0 } };
        return out;
    }
};

pub const Write = struct {
    connector: []const u8,
    form: ?[]const u8,
    target: []const u8,
    mode: WriteMode,
    split: ?SplitBy = null,
    changes: ?Changes = null,
    /// Set for an `INSERT INTO`: an APPEND to an existing table that lands whole or
    /// not at all, its columns matched by name.
    insert: ?Insert = null,
    /// Set for a `DELETE FROM`: the stages before the write are the rows to delete
    /// (the table read, its conditions, the IN and EXISTS subqueries as semi and anti
    /// joins), run as a delete on the table rather than read.
    delete: ?Delete = null,
    /// Set for an `UPDATE`: the stages before the write are the rows to change (the
    /// table read, joined to its FROM source when it has one, its conditions and
    /// subqueries), each given the values `sets` computes from it.
    update: ?Update = null,
};

/// A `DELETE`'s table as its conditions name it: `t` in `DELETE FROM pg.public.orders t`.
pub const Delete = struct { alias: []const u8 };

/// An `UPDATE`'s table as its expressions name it, the alias its FROM source goes
/// by (null with no FROM), and each column it sets with the expression giving it.
pub const Update = struct {
    alias: []const u8,
    from: ?[]const u8 = null,
    sets: []const Set,

    pub const Set = struct { column: []const u8, expr: *Expr, pos: Pos };
};

/// An `INSERT`'s column list: the names the query's columns take, in order; none
/// when the query's own names are the table's.
pub const Insert = struct { columns: []const []const u8 = &.{} };

pub const Changes = struct {
    /// The column `position` names, kept in the table: `$since` is its largest value there.
    position: []const u8,
    drop: []const []const u8 = &.{},
    pos: Pos,

    /// The column a change's delete is kept as, true for a key the source deleted.
    pub const deleted_col = "_deleted";

    /// Why a `USING changes` statement is refused when its `$since` would read a
    /// PARAM or LET of that name.
    pub const since_taken = "`$since` is bound by `USING changes` to the position the table holds; rename the PARAM or LET named `since`";

    pub const seq_col = "\x00change_seq";
    pub const del_col = "\x00change_del";
    pub const pos_col = "\x00change_pos";
    pub const rank_col = "\x00change_rank";
    pub const next_col = "\x00change_next";
    pub const top_col = "\x00change_top";
    pub const need_fn = "__change_need";
    pub const last_fn = "__change_last";
};

/// `SPLIT BY (col) [JOBS n]`: a clause of its own, so a `WITH` key cannot spell it.
pub const SplitBy = struct {
    col: []const u8,
    jobs: ?usize = null,
    pos: Pos,
};

pub const WriteMode = union(enum) {
    default,
    append,
    overwrite,
    upsert: Upsert,

    pub const Upsert = struct {
        keys: []const []const u8,
        partial: ?[]const []const u8 = null,
    };
};

pub const UnionBranch = struct { read: Read, tag: ?[]const u8, pipeline: ?Pipeline = null };

pub const Union = struct {
    branches: []const UnionBranch = &.{},
    discover_conn: []const u8 = "",
    discover_query: []const u8 = "",
    discover_json: []const u8 = "",
    discover_pipeline: ?Pipeline = null,
    positional: bool = false,
    set: SetOp = .union_all,
    set_all: bool = false,
    /// A set operation's branches put together with their side marks, the operation
    /// left to the stages after it (`runtime/plan/union.zig` `setOpStages`).
    marks_only: bool = false,
    pos: Pos,
};

pub const SetOp = enum { union_all, intersect, except };

pub const Stage = struct {
    node: Node,
    hints: []const Hint = &.{},
    pos: Pos,

    pub const Node = union(enum) {
        ref: []const u8,
        read: Read,
        union_: Union,
        filter: *Expr,
        select: []const SelectItem,
        explode: Explode,
        limit: Limit,
        distinct: Distinct,
        sort: Sort,
        aggregate: Aggregate,
        join: Join,
        window: Window,
        write: Write,
        lookup: Lookup,
    };
};

/// A table function whose body reads an http connection, called with each row's
/// arguments (`JOIN LATERAL f(c.text) x`, `run/lookup.zig`): the body's request
/// (`conn`, `path`, `hints`, its `${p}` holes filled per request), and its SELECT
/// `items`, each a CAST, over every item a reply holds, as a list in column
/// `hidden`, which an explode turns into `x`. `outer` (a LEFT JOIN LATERAL) keeps a
/// row whose reply holds no item.
pub const Lookup = struct {
    conn: []const u8,
    name: []const u8,
    path: []const u8,
    hints: []const Hint,
    params: []const []const u8,
    args: []const *Expr,
    items: []const SelectItem,
    hidden: []const u8,
    outer: bool = false,
};

pub const WinKind = enum { row_number, rank, dense_rank, percent_rank, cume_dist, ntile, lag, lead, first_value, last_value, nth_value };
pub const WinFn = union(enum) {
    win: WinKind,
    agg: AggFunc,

    pub fn name(self: WinFn) []const u8 {
        return switch (self) {
            .win => |k| @tagName(k),
            .agg => |a| @tagName(a),
        };
    }
};
/// `default` is LAG/LEAD's third argument, the value past the partition's edge.
pub const WindowFunc = struct {
    func: WinFn,
    out: []const u8,
    arg: ?QualName = null,
    offset: i64 = 1,
    offset_expr: ?*Expr = null,
    default: ?*Expr = null,
    distinct: bool = false,
    ignore_nulls: bool = false,
    frame: ?WinFrame = null,
    /// No later stage reads it, but only its argument's type, known when the plan is
    /// built, says whether it may fail (`plan.windowKept`).
    unread: bool = false,
};
pub const FrameUnit = enum { rows, range };
pub const IntervalUnit = enum { day, hour, minute, second };
pub const FrameOffset = struct { text: []const u8, unit: ?IntervalUnit = null };
pub const FrameBound = union(enum) {
    unbounded_preceding,
    preceding: FrameOffset,
    current_row,
    following: FrameOffset,
    unbounded_following,

    pub fn rank(self: FrameBound) u8 {
        return switch (self) {
            .unbounded_preceding => 0,
            .preceding => 1,
            .current_row => 2,
            .following => 3,
            .unbounded_following => 4,
        };
    }

    pub fn hasOffset(self: FrameBound) bool {
        return self == .preceding or self == .following;
    }
};
pub const FrameExclude = enum { none, current_row, group, ties };

pub const WinFrame = struct {
    unit: FrameUnit,
    start: FrameBound,
    end: FrameBound,
    exclude: FrameExclude = .none,

    pub fn hasOffset(self: WinFrame) bool {
        return self.start.hasOffset() or self.end.hasOffset();
    }

    /// The frame as SQL writes it, for EXPLAIN.
    pub fn render(self: WinFrame, arena: std.mem.Allocator) ![]const u8 {
        return msgfmt.allocPrint(arena, "{s} BETWEEN {s} AND {s}{s}", .{
            if (self.unit == .rows) "ROWS" else "RANGE",
            try renderBound(self.start, arena),
            try renderBound(self.end, arena),
            switch (self.exclude) {
                .none => "",
                .current_row => " EXCLUDE CURRENT ROW",
                .group => " EXCLUDE GROUP",
                .ties => " EXCLUDE TIES",
            },
        });
    }

    fn renderBound(b: FrameBound, arena: std.mem.Allocator) ![]const u8 {
        return switch (b) {
            .unbounded_preceding => "UNBOUNDED PRECEDING",
            .current_row => "CURRENT ROW",
            .unbounded_following => "UNBOUNDED FOLLOWING",
            .preceding, .following => |o| msgfmt.allocPrint(arena, "{s}{s}{s}{s} {s}", .{
                if (o.unit != null) "INTERVAL '" else "",
                o.text,
                if (o.unit != null) "' " else "",
                if (o.unit) |u| @tagName(u) else "",
                if (b == .preceding) "PRECEDING" else "FOLLOWING",
            }),
        };
    }
};

/// A window stage for EXPLAIN: its keys, then each function with its frame.
pub fn windowDetail(arena: std.mem.Allocator, wd: Window) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    const w = out.writer();
    if (wd.partition_by.len > 0) {
        try w.writeAll("PARTITION BY ");
        for (wd.partition_by, 0..) |q, i| try w.print("{s}{s}", .{ if (i > 0) ", " else "", q.last() });
    }
    if (wd.order_by.len > 0) {
        try w.writeAll(if (wd.partition_by.len > 0) " ORDER BY " else "ORDER BY ");
        for (wd.order_by, 0..) |k, i| try w.print("{s}{s}{s}{s}", .{ if (i > 0) ", " else "", k.field.last(), if (k.desc) " DESC" else "", k.nullsLabel() });
    }
    if (wd.partition_by.len + wd.order_by.len == 0) try w.writeAll("whole input");
    try w.writeAll(": ");
    for (wd.funcs, 0..) |f, i| {
        try w.print("{s}{s}", .{ if (i > 0) "; " else "", f.func.name() });
        if (f.frame) |fr| {
            try w.print(" {s}", .{try fr.render(arena)});
        } else switch (f.func) {
            .agg => try w.writeAll(if (wd.order_by.len > 0) " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" else " whole partition"),
            .win => |k| switch (k) {
                .first_value, .last_value, .nth_value => try w.writeAll(if (wd.order_by.len > 0) " RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW" else " whole partition"),
                else => {},
            },
        }
        if (f.ignore_nulls) try w.writeAll(" IGNORE NULLS");
    }
    return out.toOwnedSlice();
}

pub const Window = struct {
    funcs: []const WindowFunc,
    top_k: ?u64 = null,
    partition_by: []const QualName = &.{},
    order_by: []const SortKey = &.{},
    key_label: ?[]const u8 = null,
};

pub const Pipeline = struct {
    stages: []const Stage,
    pos: Pos,
    show: bool = false,
};

pub const Param = struct {
    name: []const u8,
    ty: types.Type,
    default: ?*Expr,
    pos: Pos,
    is_json: bool = false,
    exported: bool = false,
};

pub const Attr = struct { key: []const u8, value: *Expr, pos: Pos };

pub const Connection = struct {
    name: []const u8,
    connector: []const u8,
    config: []const Attr,
    pos: Pos,
    hints: []const Hint = &.{},
    exported: bool = false,
};

pub const Let = struct { name: []const u8, pipeline: Pipeline, pos: Pos };

pub const LetConst = struct { name: []const u8, expr: ?*Expr, query: ?Pipeline = null, pos: Pos, exported: bool = false };

/// `LET t = TABLE (<query>);`: the query run once, where the script reaches it, and
/// its rows held for the statements after it to read as the table `t`
/// (`runtime/held.zig`). Its name is a table's, as a CTE's is, never a `$` value.
pub const LetTable = struct { name: []const u8, pipeline: Pipeline, pos: Pos };

/// How the run holds table LET `t`'s rows: under `__held_t`, which a binding named `t`
/// reads, so a CTE `t` replaces that binding for its statement and never the rows. A
/// CTE's own body reads the table LET by this name (`heldName`).
pub const held_prefix = "__held_";

pub fn heldName(arena: std.mem.Allocator, name: []const u8) error{OutOfMemory}![]const u8 {
    return std.mem.concat(arena, u8, &.{ held_prefix, name });
}

pub const Print = struct { expr: *Expr, pos: Pos };

pub const FnParam = struct {
    name: []const u8,
    ty: ?types.Type = null,
    default: ?*Expr = null,
    pos: ?Pos = null,
};

pub const FnBody = union(enum) {
    expr: *Expr,
    stmts: []const Stmt,
    table: []const token.Token,
};

pub const FnDecl = struct {
    name: []const u8,
    params: []const FnParam,
    body: FnBody,
    replace: bool = false,
    pos: Pos,
    table_check: ?TableCheck = null,
    /// Declared `EXPORT FUNCTION`: what a library included `AS` lets its includer call.
    exported: bool = false,
    /// Declared `CREATE VIEW`: a table function of no parameters, read by its bare
    /// name (`FROM v`) as well as called (`FROM v()`).
    view: bool = false,
    /// Declared `CREATE MATERIALIZED VIEW`: the source its query reads whole, of which
    /// a kernel's store keeps a copy, and how often that is refreshed.
    copied: ?Copied = null,
};

pub const Copied = struct { path: []const u8, every_ms: u64 };

/// `REFRESH MATERIALIZED VIEW a, b`: the views named, and the sources of all those
/// declared by then, whose copies stay.
pub const Refresh = struct {
    views: []const struct { name: []const u8, copied: Copied },
    declared: []const []const u8,
    pos: Pos,
};

/// A table function's body as parsed where it is declared, its `$params` left
/// unbound, kept so `check` can type it whether or not anything calls it.
pub const TableCheck = struct { bindings: []const Stmt, pipeline: Pipeline };

pub const CallStmt = struct {
    name: []const u8,
    args: []const *Expr,
    pos: Pos,
    explain: bool = false,
};

pub const Throw = struct {
    message: *Expr,
    when: ?*Expr = null,
    pos: Pos,
};

pub const ForSource = union(enum) {
    read: Read,
    json_path: QualName,
    pipeline: Pipeline,
};

pub const ForEach = struct {
    var_names: []const []const u8,
    var_types: []const ?types.Type = &.{},
    source: ForSource,
    hints: []const Hint,
    body: []const Stmt,
    pos: Pos,
    explain: bool = false,
};

/// The program's lead statement: every program starts with one, so the body is `stmts[1..]`.
pub const KindDecl = struct { pos: Pos };

pub const StmtMatch = struct {
    subject: ?*Expr,
    arms: []const StmtArm,
    pos: Pos,
    explain: bool = false,
};

pub const StmtArm = struct {
    pats: []const *Expr,
    guard: ?*Expr,
    body: []const Stmt,
    is_default: bool,
};

pub const Stmt = union(enum) {
    kind: KindDecl,
    param: Param,
    connection: Connection,
    binding: Let,
    output: Pipeline,
    for_each: ForEach,
    match: StmtMatch,
    func: FnDecl,
    let_const: LetConst,
    let_table: LetTable,
    print: Print,
    call: CallStmt,
    throw: Throw,
    explain: ExplainStmt,
    refresh: Refresh,
};

pub fn stmtPos(s: Stmt) ?Pos {
    return switch (s) {
        .kind => |k| k.pos,
        .param => |p| p.pos,
        .connection => |c| c.pos,
        .binding => |b| b.pos,
        .output => |p| p.pos,
        .for_each => |fe| fe.pos,
        .match => |m| m.pos,
        .func => |fd| fd.pos,
        .let_const => |l| l.pos,
        .let_table => |l| l.pos,
        .print => |p| p.pos,
        .call => |c| c.pos,
        .throw => |t| t.pos,
        .explain => |e| e.pos,
        .refresh => |r| r.pos,
    };
}

pub const ExplainMode = enum { none, plan, analyze, describe };

pub const ExplainStmt = struct {
    mode: ExplainMode,
    pipeline: Pipeline,
    pos: Pos,
};

pub const Note = struct { pos: Pos, msg: []const u8 };

pub const Input = struct { external: []const u8, internal: []const u8 };

pub const Program = struct {
    stmts: []const Stmt,
    explain: ExplainMode = .none,
    files: []const []const u8 = &.{},
    notes: []const Note = &.{},
    /// Whether the program's files are modules (it has `@include`s), whose PARAMs a
    /// run binds through `inputs` alone.
    modular: bool = false,
    /// The PARAMs a run may bind (`-p`, a kernel's params): those in the root
    /// script's scope, by the name it reads them by (`x`, or `lib.x` through an
    /// alias), each with the program's name for it.
    inputs: []const Input = &.{},

    /// The program's name for the PARAM a run binds as `name` (`-p`, a kernel's
    /// params): one of `inputs` in a modular program, else `name` itself; null
    /// when the root script cannot bind that name.
    pub fn inputName(self: Program, name: []const u8) ?[]const u8 {
        if (!self.modular) return name;
        for (self.inputs) |in| if (std.mem.eql(u8, in.external, name)) return in.internal;
        return null;
    }

    /// The file a position lies in, or null for the script itself.
    pub fn fileOf(self: Program, pos: ?Pos) ?[]const u8 {
        const p = pos orelse return null;
        if (p.file == 0 or p.file >= self.files.len) return null;
        return self.files[p.file];
    }
};

test "rebuildExpr identity copies every field — no silent drop" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Id = struct {
        fn r(arena: std.mem.Allocator, e: *const Expr) anyerror!*Expr {
            return rebuildExpr(arena, e, arena, r);
        }
    };
    const x = try mk(a, .{ .field = .{ .parts = &[_][]const u8{"x"} } });
    const empty = try mk(a, .{ .is_null = .{ .e = x, .negated = true, .kind = .is_empty } });
    const casted = try mk(a, .{ .cast = .{ .e = empty, .ty = types.Type.init(.int), .safe = true } });

    const out = try Id.r(a, casted);
    try std.testing.expect(out.* == .cast);
    try std.testing.expectEqual(types.TypeKind.int, out.cast.ty.kind);
    try std.testing.expect(out.cast.safe);
    try std.testing.expect(out.cast.e.* == .is_null);
    try std.testing.expectEqual(Expr.NullTest.is_empty, out.cast.e.is_null.kind);
    try std.testing.expect(out.cast.e.is_null.negated);

    const bound = try mk(a, .{ .let_in = .{ .name = "v", .value = casted, .body = x } });
    const out2 = try Id.r(a, bound);
    try std.testing.expect(out2.* == .let_in);
    try std.testing.expectEqualStrings("v", out2.let_in.name);
    try std.testing.expect(out2.let_in.value.* == .cast);

    const args = try a.alloc(*Expr, 2);
    args[0] = x;
    args[1] = empty;
    const span: Span = .{ .start = .{ .line = 3, .col = 5 }, .end = .{ .line = 3, .col = 17 } };
    const call = try mk(a, .{ .call = .{ .name = "concat", .args = args, .distinct = true, .span = span } });
    const out3 = try Id.r(a, call);
    try std.testing.expect(out3.* == .call);
    try std.testing.expectEqualStrings("concat", out3.call.name);
    try std.testing.expectEqual(@as(usize, 2), out3.call.args.len);
    try std.testing.expect(out3.call.args[1].* == .is_null);
    try std.testing.expect(out3.call.distinct);
    try std.testing.expectEqual(span, out3.call.span.?);

    const one = try mk(a, .{ .int_lit = 1 });
    const two = try mk(a, .{ .int_lit = 2 });
    const pats = try a.alloc(*Expr, 2);
    pats[0] = one;
    pats[1] = two;
    const arms = try a.alloc(MatchArm, 3);
    arms[0] = .{ .pats = pats, .guard = null, .value = x, .is_default = false };
    arms[1] = .{ .pats = &.{}, .guard = empty, .value = one, .is_default = false };
    arms[2] = .{ .pats = &.{}, .guard = null, .value = two, .is_default = true };
    const m = try mk(a, .{ .match = .{ .subject = x, .arms = arms } });
    const out4 = try Id.r(a, m);
    try std.testing.expect(out4.* == .match);
    try std.testing.expect(out4.match.subject.?.* == .field);
    try std.testing.expectEqual(@as(usize, 3), out4.match.arms.len);
    try std.testing.expectEqual(@as(usize, 2), out4.match.arms[0].pats.len);
    try std.testing.expectEqual(@as(i64, 1), out4.match.arms[0].pats[0].int_lit);
    try std.testing.expectEqual(@as(i64, 2), out4.match.arms[0].pats[1].int_lit);
    try std.testing.expect(out4.match.arms[0].guard == null);
    try std.testing.expect(!out4.match.arms[0].is_default);
    try std.testing.expect(out4.match.arms[0].value.* == .field);
    try std.testing.expect(out4.match.arms[1].guard.?.* == .is_null);
    try std.testing.expect(!out4.match.arms[1].is_default);
    try std.testing.expectEqual(@as(i64, 1), out4.match.arms[1].value.int_lit);
    try std.testing.expect(out4.match.arms[2].is_default);
    try std.testing.expect(out4.match.arms[2].guard == null);
    try std.testing.expectEqual(@as(usize, 0), out4.match.arms[2].pats.len);
    try std.testing.expectEqual(@as(i64, 2), out4.match.arms[2].value.int_lit);

    const bin = try mk(a, .{ .binary = .{ .op = .ge, .l = x, .r = two } });
    const out5 = try Id.r(a, bin);
    try std.testing.expect(out5.* == .binary);
    try std.testing.expectEqual(BinOp.ge, out5.binary.op);
    try std.testing.expect(out5.binary.l.* == .field);
    try std.testing.expectEqual(@as(i64, 2), out5.binary.r.int_lit);

    const un = try mk(a, .{ .unary = .{ .op = .bit_not, .e = one } });
    const out6 = try Id.r(a, un);
    try std.testing.expect(out6.* == .unary);
    try std.testing.expectEqual(UnOp.bit_not, out6.unary.op);
    try std.testing.expectEqual(@as(i64, 1), out6.unary.e.int_lit);

    const lam = try mk(a, .{ .lambda = .{ .params = &[_][]const u8{ "acc", "t" }, .body = bin } });
    const out7 = try Id.r(a, lam);
    try std.testing.expect(out7.* == .lambda);
    try std.testing.expectEqual(@as(usize, 2), out7.lambda.params.len);
    try std.testing.expectEqualStrings("acc", out7.lambda.params[0]);
    try std.testing.expectEqualStrings("t", out7.lambda.params[1]);
    try std.testing.expect(out7.lambda.body.* == .binary);
    try std.testing.expectEqual(BinOp.ge, out7.lambda.body.binary.op);
}
