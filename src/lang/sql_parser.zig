//! Parser for the basalt SQL dialect (the book in docs/). Produces the
//! `ast.Program` the planner, analyzer, pushdown and executor share.
//!
//! Mapping highlights:
//!   PARAM x INT DEFAULT 7           -> Param (referenced as $x)
//!   CREATE CONNECTION c TYPE t ...  -> Connection (+ credential convention:
//!                                      user/password default to env(C_USER/C_PASS))
//!   LOAD INTO tgt USING f ... AS q  -> output Pipeline ending in a write stage
//!   terminal SELECT                 -> output Pipeline ending in `write stdout`
//!   WITH name AS (...)              -> Let binding (+ ref stage when sourced)
//!   WHERE / GROUP BY / ORDER BY ... -> filter / aggregate / sort / limit stages
//!   UNION [ALL] [BY NAME]           -> union_ stage (+ distinct; tag col = literal-as-alias)
//!   FOR EACH ROW OF (...) AS (...)  -> ForEach (PARALLEL / ON ERROR -> hints)
//!   CASE ... THEN <stmts> END CASE  -> StmtMatch (plan-time dispatch)
//!
//! Most SQL is desugared here rather than given plan nodes of its own. A derived
//! table, a CTE, a join's reading side and a table-function call each lower to a
//! binding under a generated name, gathered in `pending_bindings` and drained by
//! `parseQuery` ahead of the statement that reads it; bindings share one namespace
//! per script, and binding under the written alias once let a second `r` silently
//! replace the first. Aliases resolve by name at parse time (`AliasSet`), so a
//! repeated alias is refused where it is written. `IN (SELECT ...)` becomes a semi
//! or anti join stage (NOT IN null-aware): a sentinel expression, matched by
//! pointer, holds its place in the WHERE until it is lifted out, so it is accepted
//! only as a top-level AND conjunct, and a WHERE lifts only the sentinels it
//! registered itself. A scalar subquery becomes a query LET referenced as `$name`,
//! a constant by plan time that can push down, and so does an uncorrelated
//! `EXISTS`. A subquery in the SELECT list or WHERE that references the query
//! around it is decorrelated into a semi, anti or LEFT join once that query's
//! FROM is known (`parse/correlate.zig`). BETWEEN becomes `>= AND <=`. Table
//! functions are expanded while parsing, so their declarations, including
//! `@include`d ones, must be in hand.
//!
//! Aggregation: the aggregate stage emits grouping keys first, then aggregates. A
//! projection before it carries the columns the aggregates read; one after it
//! restores the SELECT order, evaluates arithmetic around lifted aggregates
//! (`round(avg(x), 2)`), renames aliased keys, places constant items and drops
//! aggregates only HAVING needed. A column neither grouped nor aggregated is
//! refused, never silently dropped. Sort keys, `DISTINCT ON` keys and window
//! references the SELECT list leaves out ride along as hidden columns and are
//! dropped last. With a window, DISTINCT runs after it.
//!
//! `$name` is always script scope (a PARAM, LET, loop variable or statement-function
//! parameter, possibly from an `@include`); a bare name is a column even when a
//! PARAM shares it. A double-quoted name is always a column, never a keyword or a
//! string; `'...'` is the only string syntax.
//!
//! Stack safety: every later pass recurses on the expression tree, so one deeper
//! than `max_expr_depth` is refused (a 4000-element IN list once segfaulted in
//! `run`); AND/OR chains are balanced first, so long IN lists stay shallow. Query
//! nesting, unary nesting and table-function recursion are bounded too.
//!
//! With `Options.errors`, each failed statement is recorded and parsing resumes at
//! the next; an error inside a block statement (FOR, CASE, CREATE) ends the parse,
//! since resuming mid-body would report errors the block does not have.
//!
//! `Parser` keeps the token cursor, its state and small types here; its grammar
//! is in parse/, one file per area (`stmt.zig`, `decl.zig`, `query.zig`,
//! `tablefn.zig`, `correlate.zig`, `window.zig`, `from.zig`, `control.zig`,
//! `rewrite.zig`, `expr.zig`), each method aliased back into `Parser` so
//! `self.parseExpr()` reads as before. The parser's tests are in `parse/tests/expr.zig`,
//! `parse/tests/query.zig`, `parse/tests/script.zig` and `parse/tests/window.zig`.

const std = @import("std");
const utf8 = @import("../base/utf8.zig");
const token = @import("token.zig");
const lexer = @import("sql_lexer.zig");
const scope = @import("scope.zig");
const ast = @import("ast.zig");
const quote = @import("quote.zig");
const msgfmt = @import("../base/msgfmt.zig");
const types = @import("types.zig");

pub const Token = token.Token;
const Tag = token.Tag;
pub const Pos = ast.Pos;

pub const Diagnostic = struct {
    msg: []const u8,
    line: u32,
    col: u32,
    end_line: u32 = 0,
    end_col: u32 = 0,
    file: u16 = 0,
};
pub const Error = error{ ParseFailed, OutOfMemory };

pub fn parseSource(arena: std.mem.Allocator, src: []const u8, diag: *Diagnostic) Error!ast.Program {
    return parseSourceWith(arena, src, diag, &.{});
}

/// `parseSource` for a file parsed after its `@include`s, whose connections are `known`.
pub fn parseSourceWith(arena: std.mem.Allocator, src: []const u8, diag: *Diagnostic, known: []const ast.Connection) Error!ast.Program {
    return parseSourceOpts(arena, src, diag, .{ .known_conns = known });
}

pub const Options = struct {
    known_conns: []const ast.Connection = &.{},
    known_fns: []const ast.FnDecl = &.{},
    known_tables: []const []const u8 = &.{},
    /// Whether a name is a scalar builtin, which this layer cannot ask the engine;
    /// with it, a grouped query calling a function nothing defines is refused as
    /// that, rather than for the column the call reads.
    is_builtin: ?*const fn ([]const u8) bool = null,
    /// The functions the program's other files (its includes) declare.
    known_names: []const []const u8 = &.{},
    errors: ?*std.array_list.Managed(Diagnostic) = null,
    file: u16 = 0,
    /// Every file's scope by file number, this one's included (`lang/scope.zig`);
    /// empty for a program of one file, whose names are all its own.
    scopes: []const scope.Scope = &.{},
};

pub fn parseSourceOpts(arena: std.mem.Allocator, src: []const u8, diag: *Diagnostic, opts: Options) Error!ast.Program {
    const toks = lexer.tokenize(arena, src) catch return error.OutOfMemory;
    for (toks) |*t| t.file = opts.file;
    var p = Parser{ .arena = arena, .toks = toks, .diag = diag, .scopes = opts.scopes, .derived_n = @as(usize, opts.file) * 1_000_000 };
    for (toks) |t| {
        if (t.tag == .invalid) return p.failInvalid(t);
    }
    p.known_conns = opts.known_conns;
    p.known_fns = opts.known_fns;
    p.known_tables = opts.known_tables;
    p.is_builtin = opts.is_builtin;
    p.known_names = opts.known_names;
    p.errors = opts.errors;
    if (p.scopes.len > 0) {
        var feed_end: usize = 0;
        for (toks, 0..) |*t, k| {
            if (k >= feed_end) if (changeFeedEnd(toks, k)) |end| {
                feed_end = end;
            };
            if (t.tag != .string) continue;
            p.change_feed = k < feed_end;
            t.text = try p.scopedText(t.text, .{ .line = t.line, .col = t.col, .file = t.file });
        }
        p.change_feed = false;
    }
    return p.parseProgram();
}

/// The token just past the statement a `LOAD` at `toks[k]` opens, when that statement
/// is a change feed (`LOAD INTO ... USING changes ...`): its strings are read where
/// `$since` is the position the table holds.
fn changeFeedEnd(toks: []const Token, k: usize) ?usize {
    if (toks[k].tag != .ident or !eqlNoCase(toks[k].text, "load")) return null;
    if (k + 1 >= toks.len or toks[k + 1].tag != .ident or !eqlNoCase(toks[k + 1].text, "into")) return null;
    var depth: usize = 0;
    var feed = false;
    var j = k + 2;
    while (j < toks.len) : (j += 1) {
        switch (toks[j].tag) {
            .lparen => depth += 1,
            .rparen => depth -|= 1,
            .semi => if (depth == 0) break,
            .ident => if (eqlNoCase(toks[j].text, "using") and j + 1 < toks.len and toks[j + 1].tag == .ident and eqlNoCase(toks[j + 1].text, "changes")) {
                feed = true;
            },
            else => {},
        }
    }
    return if (feed) j else null;
}

/// `text` as a message can carry it: bytes that are not UTF-8 become `\xNN`, so a
/// JSON diagnostic stays valid.
fn shownText(arena: std.mem.Allocator, text: []const u8) error{OutOfMemory}![]const u8 {
    if (utf8.valid(text)) return text;
    var out = std.Io.Writer.Allocating.init(arena);
    var i: usize = 0;
    while (i < text.len) {
        const n = std.unicode.utf8ByteSequenceLength(text[i]) catch 1;
        if (n > 1 and i + n <= text.len and utf8.valid(text[i .. i + n])) {
            out.writer.writeAll(text[i .. i + n]) catch return error.OutOfMemory;
            i += n;
        } else {
            if (text[i] < 0x80) out.writer.writeByte(text[i]) catch return error.OutOfMemory else out.writer.print("\\x{X:0>2}", .{text[i]}) catch return error.OutOfMemory;
            i += 1;
        }
    }
    return out.written();
}

/// A type name as a `PARAM` or `CAST` spells it, or null when it is none.
pub fn parseTypeStr(arena: std.mem.Allocator, src: []const u8) ?types.Type {
    const toks = lexer.tokenize(arena, src) catch return null;
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    var p = Parser{ .arena = arena, .toks = toks, .diag = &diag };
    const ty = p.parseTypeName() catch return null;
    if (!p.at(.eof)) return null;
    return ty;
}

/// Parse one standalone expression, the body of a `${ <expr> }` hole. Fails on trailing input.
pub fn parseExprStr(arena: std.mem.Allocator, src: []const u8, diag: *Diagnostic) Error!*ast.Expr {
    const toks = lexer.tokenize(arena, src) catch return error.OutOfMemory;
    var p = Parser{ .arena = arena, .toks = toks, .diag = diag };
    for (toks) |t| {
        if (t.tag == .invalid) return p.failInvalid(t);
    }
    const e = try p.parseExpr();
    if (!p.at(.eof)) return p.fail(p.curPos(), "unexpected trailing input in expression", .{});
    return e;
}

pub noinline fn eqlNoCase(a: []const u8, b: []const u8) bool {
    return std.ascii.eqlIgnoreCase(a, b);
}

/// Whether two names of kind `kind` are one: a function's ignoring case, as calls
/// are lower-cased; a connection's and a variable's exactly.
fn sameName(kind: scope.Kind, a: []const u8, b: []const u8) bool {
    return if (kind == .func) eqlNoCase(a, b) else std.mem.eql(u8, a, b);
}

/// The declaration that would share `n`: `EXPORT FUNCTION`, `EXPORT CONNECTION`,
/// `EXPORT PARAM` or `EXPORT LET`'s keyword.
fn declWord(n: scope.Name) []const u8 {
    return switch (n.kind) {
        .func => if (n.view) "VIEW" else "FUNCTION",
        .conn => "CONNECTION",
        .variable => if (n.param) "PARAM" else "LET",
    };
}

fn kindNoun(k: scope.Kind) []const u8 {
    return switch (k) {
        .func => "function",
        .conn => "connection",
        .variable => "PARAM or LET",
    };
}

/// Whether `name` is local to a block of the file `sc` scopes (a FOR EACH
/// variable, a function's parameter), which a module variable does not shadow.
fn local(sc: *const scope.Scope, name: []const u8) bool {
    for (sc.locals) |l| if (std.mem.eql(u8, l, name)) return true;
    return false;
}

/// The index of the `}` closing a `${` hole whose body starts at `text[from]`,
/// across nested braces and quoted text; null when it never closes.
fn holeEnd(text: []const u8, from: usize) ?usize {
    var depth: usize = 0;
    var i = from;
    while (i < text.len) : (i += 1) {
        switch (text[i]) {
            '\'' => {
                i += 1;
                while (i < text.len and text[i] != '\'') i += 1;
            },
            '{' => depth += 1,
            '}' => {
                if (depth == 0) return i;
                depth -= 1;
            },
            else => {},
        }
    }
    return null;
}

const MAX_ALIASES = 32;

pub const AliasSet = struct {
    pub const Kind = enum { left, right, reserved };

    /// A `JOIN ... USING` key `key`: the left side's own column kept as `left`, the
    /// joined side's as `right`, each a one-part name, beside the merged `key`. `later`, of
    /// a part of a comma list past the first, which the FROM table is not in; `own`, of one
    /// whose merged column is the left side's own, kept as it stands (`parseUsing`).
    pub const UsingKey = struct { key: []const u8, left: []const []const u8, right: []const []const u8, later: bool = false, own: bool = false };

    names: [MAX_ALIASES][]const u8 = undefined,
    kinds: [MAX_ALIASES]Kind = undefined,
    usings: [MAX_ALIASES][]const UsingKey = undefined,
    /// The one column of an UNNEST's `AS t(col)`, which `t.col` reads; empty for any
    /// other name.
    cols: [MAX_ALIASES][]const u8 = undefined,
    n: usize = 0,
    implicit: []const u8 = "",
    sides: []const []const u8 = &.{},

    pub fn put(self: *AliasSet, name: []const u8, kind: Kind) error{ AliasTaken, TooManyAliases }!void {
        for (self.names[0..self.n]) |a| if (std.mem.eql(u8, a, name)) return error.AliasTaken;
        if (self.n == MAX_ALIASES) return error.TooManyAliases;
        self.names[self.n] = name;
        self.kinds[self.n] = kind;
        self.usings[self.n] = &.{};
        self.cols[self.n] = "";
        self.n += 1;
    }
    /// Records that `name` is an UNNEST's one-column table, its column `col`.
    pub fn setColumn(self: *AliasSet, name: []const u8, col: []const u8) void {
        for (self.names[0..self.n], 0..) |a, i| if (std.mem.eql(u8, a, name)) {
            self.cols[i] = col;
        };
    }
    /// Whether `t.col` names an UNNEST's column through its `AS t(col)`.
    pub fn isUnnestColumn(self: *const AliasSet, t: []const u8, col: []const u8) bool {
        for (self.names[0..self.n], self.cols[0..self.n]) |a, c| {
            if (std.mem.eql(u8, a, t)) return c.len > 0 and std.mem.eql(u8, c, col);
        }
        return false;
    }
    /// Records the keys a `JOIN ... USING` side `name` merged.
    pub fn setUsing(self: *AliasSet, name: []const u8, keys: []const UsingKey) void {
        for (self.names[0..self.n], 0..) |a, i| if (std.mem.eql(u8, a, name)) {
            self.usings[i] = keys;
        };
    }
    /// The kept copy `t.col` names under USING, as PostgreSQL reads it: the joined
    /// side's own key for that side, and for the FROM table its own, which the first
    /// USING on `col` kept.
    pub fn usingCopy(self: *const AliasSet, t: []const u8, col: []const u8) ?[]const []const u8 {
        for (self.names[0..self.n], self.usings[0..self.n]) |a, keys| {
            if (!std.mem.eql(u8, a, t)) continue;
            for (keys) |k| if (std.mem.eql(u8, k.key, col)) return k.right;
        }
        if (!self.strips(t)) return null;
        for (self.usings[0..self.n]) |keys| for (keys) |k| if (!k.later and std.mem.eql(u8, k.key, col)) return k.left;
        return null;
    }
    /// Every USING key, for the SELECT list: `hidden` gets each side's kept copy, which
    /// a plain `*` leaves out; `copies` those `t.*` lists in place under the key's name;
    /// `drop` what no `t.*` lists, the merged keys and a later USING's copy of one.
    pub fn usingCols(self: *const AliasSet, drop: *std.array_list.Managed([]const u8), copies: *std.array_list.Managed(ast.SelectItem.Rename), hidden: *std.array_list.Managed([]const u8)) !void {
        for (self.usings[0..self.n]) |ks| for (ks) |k| {
            if (k.own) {
                try hidden.append(k.right[0]);
                try copies.append(.{ .from = k.right[0], .to = k.key });
                continue;
            }
            try drop.append(k.key);
            try hidden.append(k.left[0]);
            try hidden.append(k.right[0]);
            const seen = for (copies.items) |c| {
                if (std.mem.eql(u8, c.to, k.key)) break true;
            } else false;
            if (seen) try drop.append(k.left[0]) else try copies.append(.{ .from = k.left[0], .to = k.key });
            try copies.append(.{ .from = k.right[0], .to = k.key });
        };
    }

    /// Whether `name` is the FROM table's alias, which its own columns drop.
    pub fn strips(self: *const AliasSet, name: []const u8) bool {
        for (self.names[0..self.n], self.kinds[0..self.n]) |a, k| {
            if (std.mem.eql(u8, a, name)) return k == .left;
        }
        return self.implicit.len > 0 and std.mem.eql(u8, self.implicit, name);
    }
    /// What the FROM table is called, a name no query writes when nothing calls it.
    pub fn head(self: *const AliasSet) []const u8 {
        for (self.names[0..self.n], self.kinds[0..self.n]) |a, k| if (k == .left) return a;
        return if (self.strips(self.implicit)) self.implicit else @import("parse/comma.zig").nameless;
    }
    /// Whether `name` is any table of this FROM: a join side without an alias too,
    /// and the FROM table's own name when it has none (`implicit`: `FROM c`, `FROM
    /// conn.db.t`, `FROM 'dir/l.csv'`), which `strips` only while no join claims it.
    pub fn knows(self: *const AliasSet, name: []const u8) bool {
        for (self.names[0..self.n]) |a| if (std.mem.eql(u8, a, name)) return true;
        return self.implicit.len > 0 and std.mem.eql(u8, self.implicit, name);
    }
    /// The names of the join sides, which a joined row's columns carry as `rel`.
    pub fn rights(self: *const AliasSet, arena: std.mem.Allocator) ![]const []const u8 {
        var out = std.array_list.Managed([]const u8).init(arena);
        for (self.names[0..self.n], self.kinds[0..self.n]) |a, k| if (k != .left) try out.append(a);
        return out.toOwnedSlice();
    }
    pub fn has(self: *const AliasSet, name: []const u8) bool {
        for (self.names[0..self.n], self.kinds[0..self.n]) |a, k| {
            if (std.mem.eql(u8, a, name)) return k != .reserved;
        }
        return false;
    }
};

/// The words that end a source in `FROM`, never read as its alias.
pub const reserved_after_source = [_][]const u8{
    "where",  "group",   "order",  "limit",     "union",  "join",     "inner",
    "left",   "right",   "full",   "cross",     "semi",   "anti",     "on",
    "with",   "as",      "end",    "when",      "then",   "else",     "case",
    "select", "from",    "load",   "for",       "using",  "natural",  "upsert",
    "append", "replace", "split",  "jobs",      "offset", "paginate", "retry",
    "create", "param",   "having", "and",       "or",     "not",      "explain",
    "costs",  "analyze", "except", "intersect", "window", "fetch",    "qualify",
    "pivot",  "unpivot", "asof",
};

fn isKwIn(name: []const u8, kws: []const []const u8) bool {
    for (kws) |k| if (eqlNoCase(name, k)) return true;
    return false;
}

pub fn isReservedAfterSource(name: []const u8) bool {
    return isKwIn(name, &reserved_after_source);
}

/// Words that may follow a whole query somewhere in a script, besides the ones that
/// end a source.
const after_query = [_][]const u8{ "into", "returning", "minus", "do", "loop", "nulls", "rows", "by", "all", "distinct", "name" };

/// Whether a token right after a SELECT's last clause can follow no query anywhere:
/// a literal, a parenthesis, a comma or a word no clause or statement starts with.
fn strayAfterQuery(t: Token) bool {
    return switch (t.tag) {
        .lparen, .string, .int, .float, .qident, .dollar_ident, .comma => true,
        .ident => !isKwIn(t.text, &reserved_after_source) and !isKwIn(t.text, &after_query),
        else => false,
    };
}

/// Whether a computed path spells an extension after its last `${...}` hole: the
/// format is sniffed from it when the read opens.
/// A dynamic path read with no literal extension reads by its `format` hint;
/// refused without one, as nothing else names its reader.
fn settleDynamicExt(self: *Parser, hints: []const ast.Hint) Error!void {
    const pos = self.ext_pending orelse return;
    self.ext_pending = null;
    for (hints) |h| if (std.ascii.eqlIgnoreCase(h.key, "format")) return;
    return self.fail(pos, "dynamic path needs a literal extension (end it with `|| '.csv'`, `|| '.parquet'`, …) or a `WITH (format = 'csv')`", .{});
}

pub fn hasLiteralExt(tmpl: []const u8) bool {
    const tail = if (std.mem.lastIndexOfScalar(u8, tmpl, '}')) |i| tmpl[i + 1 ..] else tmpl;
    const dot = std.mem.lastIndexOfScalar(u8, tail, '.') orelse return false;
    return dot + 1 < tail.len;
}

pub fn isGroupKey(group: []const ast.QualName, q: ast.QualName) bool {
    for (group) |k| {
        if (std.mem.eql(u8, k.last(), q.last())) return true;
    }
    return false;
}

/// Whether the SELECT list orders columns otherwise than the aggregate stage emits
/// them (keys first) or emits a grouping key it never asked for, so the caller must add
/// a projection.
pub fn aggOrderDiffers(post: []const ast.SelectItem, group: []const ast.QualName, aggs: []const ast.AggItem) bool {
    for (post) |it| if (outName(it) == null) return false;
    if (post.len != group.len + aggs.len) return true;
    for (post, 0..) |it, i| {
        const want = outName(it).?;
        const natural = if (i < group.len) group[i].last() else aggs[i - group.len].name;
        if (!std.mem.eql(u8, want, natural)) return true;
    }
    return false;
}

const KeyHome = union(enum) { as_is, renamed: []const u8, missing };

/// Where the SELECT list carries a sort or `DISTINCT ON` key: its own name, an alias,
/// or nowhere. A qualified key (`b.amt`) matches only the same reference.
pub fn keyHome(items: []const ast.SelectItem, k: ast.QualName) KeyHome {
    for (items) |it| switch (it) {
        .field => |f| if (ast.QualName.eql(f, k)) return .as_is,
        .computed => |c| if (k.parts.len == 1 and std.mem.eql(u8, c.name, k.last())) return .as_is,
        else => {},
    };
    if (k.parts.len == 1) for (items) |it| {
        if (it == .field and std.mem.eql(u8, it.field.last(), k.last())) return .as_is;
    };
    for (items) |it| {
        if (it == .computed and it.computed.expr.* == .field and ast.QualName.eql(it.computed.expr.field, k)) return .{ .renamed = it.computed.name };
    }
    return .missing;
}

/// Whether the SELECT list outputs the column of a key written with its table
/// (`a.s`, stripped to `s`) under the key's own name: the same reference, first of
/// its name. Otherwise `s` there may be another table's column, so the key rides
/// along under a hidden name.
pub fn ownsStrippedKey(items: []const ast.SelectItem, k: ast.QualName) bool {
    for (items, 0..) |it, i| {
        if (it != .field or !ast.QualName.eql(it.field, k)) continue;
        return !nameTaken(items[0..i], k.last());
    }
    return false;
}

/// The column a SELECT item outputs: a column's own name or an item's alias; null
/// for a star.
pub fn outName(it: ast.SelectItem) ?[]const u8 {
    return switch (it) {
        .field => |q| q.last(),
        .computed => |c| c.name,
        .star, .star_except, .star_rename, .star_replace, .star_of => null,
    };
}

fn nameTaken(items: []const ast.SelectItem, name: []const u8) bool {
    for (items) |it| if (outName(it)) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}

/// Names a plain column apart from an earlier item of the same name (`SELECT b.s,
/// a.s`) as `selectCols` would, `s_r`, so a projection that keeps the outputs by
/// name after hidden keys finds each one.
pub fn nameApart(arena: std.mem.Allocator, items: []ast.SelectItem) !void {
    for (items, 0..) |*it, i| {
        if (it.* != .field or !nameTaken(items[0..i], it.field.last())) continue;
        var nm = try msgfmt.allocPrint(arena, "{s}_r", .{it.field.last()});
        var n: usize = 2;
        while (nameTaken(items, nm)) : (n += 1) nm = try msgfmt.allocPrint(arena, "{s}_r{d}", .{ it.field.last(), n });
        const e = try ast.mk(arena, .{ .field = it.field });
        it.* = .{ .computed = .{ .name = nm, .expr = e } };
    }
}

/// The projection that keeps `items`' outputs and none of the hidden keys beside them;
/// a plain column is kept by reference, so `b.amt` still finds the right side's column.
pub fn keepOutputs(arena: std.mem.Allocator, items: []const ast.SelectItem) ![]const ast.SelectItem {
    const outs = try arena.alloc(ast.SelectItem, items.len);
    for (items, outs) |it, *o| o.* = switch (it) {
        .computed => |c| .{ .field = try ast.QualName.one(arena, c.name) },
        else => it,
    };
    return outs;
}

/// What to call a SELECT item in a diagnostic.
pub fn itemLabel(it: ast.SelectItem) []const u8 {
    return outName(it) orelse "*";
}

/// Where a select item's text starts, as far as its first column reference shows it.
pub fn itemPos(it: ast.SelectItem) ?Pos {
    return switch (it) {
        .field => |q| if (q.span) |s| s.start else null,
        .computed => |c| exprPos(c.expr),
        else => null,
    };
}

fn exprPos(e: *const ast.Expr) ?Pos {
    return switch (e.*) {
        .field => |q| if (q.span) |s| s.start else null,
        .unary => |u| exprPos(u.e),
        .binary => |b| exprPos(b.l) orelse exprPos(b.r),
        .cast => |c| exprPos(c.e),
        .is_null => |n| exprPos(n.e),
        .cond => |c| exprPos(c.cond) orelse exprPos(c.then) orelse exprPos(c.els),
        .call => |c| for (c.args) |a| {
            if (exprPos(a)) |p| break p;
        } else null,
        else => null,
    };
}

pub const TableFrame = struct {
    names: []const []const u8,
    args: []const *ast.Expr,
    ctes: std.array_list.Managed([2][]const u8),
    id: usize,

    pub fn arg(self: *const TableFrame, name: []const u8) ?*ast.Expr {
        for (self.names, self.args) |n, a| if (std.mem.eql(u8, n, name)) return a;
        return null;
    }

    pub fn cte(self: *const TableFrame, name: []const u8) ?[]const u8 {
        for (self.ctes.items) |m| if (std.mem.eql(u8, m[0], name)) return m[1];
        return null;
    }
};

pub const max_tvf_depth = 16;

pub const Parser = struct {
    arena: std.mem.Allocator,
    toks: []const Token,
    i: usize = 0,
    diag: *Diagnostic,

    known_conns: []const ast.Connection = &.{},
    known_fns: []const ast.FnDecl = &.{},
    known_tables: []const []const u8 = &.{},
    is_builtin: ?*const fn ([]const u8) bool = null,
    known_names: []const []const u8 = &.{},
    errors: ?*std.array_list.Managed(Diagnostic) = null,
    scopes: []const scope.Scope = &.{},
    table_fns: std.array_list.Managed(ast.FnDecl) = undefined,
    tvf: ?*TableFrame = null,
    /// Where a FROM read of `IDENTIFIER(...)` with no literal extension stands,
    /// until its hints say `format` (`settleExt`).
    ext_pending: ?Pos = null,
    tvf_depth: usize = 0,
    lambda_names: [24][]const u8 = undefined,
    lambda_n: usize = 0,
    conn_names: std.array_list.Managed([]const u8) = undefined,
    conn_types: std.array_list.Managed([]const u8) = undefined,
    let_names: std.array_list.Managed([]const u8) = undefined,
    /// The table LETs declared so far (`LET t = TABLE (...)`), whose names are
    /// tables (in `let_names` too) and never `$` values.
    table_lets: std.ArrayList([]const u8) = .empty,
    /// The names local to a block anywhere in the script (FOR EACH variables, function
    /// parameters), found once when first asked (`blockLocal`).
    block_locals: ?[]const []const u8 = null,
    pending_bindings: std.array_list.Managed(ast.Stmt) = undefined,
    derived_n: usize = 0,
    hidden_keys: std.ArrayList([2][]const u8) = .empty,
    pending_semijoins: std.array_list.Managed(PendingSemiJoin) = undefined,
    in_where: bool = false,
    /// While the query of a `LOAD ... USING changes` is read, whose `$since` is the
    /// position the table holds, never a PARAM or LET of that name.
    change_feed: bool = false,
    win_sink: ?*std.array_list.Managed(WinCall) = null,
    qual_sink: ?*std.array_list.Managed(QualRef) = null,
    notes: std.ArrayListUnmanaged(ast.Note) = .empty,
    query_depth: usize = 0,
    stmt_depth: usize = 0,
    /// The token after a SELECT's last clause while that SELECT is checked: a check
    /// that fails with a token there no query can be followed by reports the syntax
    /// error at that token instead, the first mistake in the text.
    core_end: ?usize = null,
    top_names: OutNames = .nested,
    key_aliases: ?*const AliasSet = null,
    corr: ?*CorrScope = null,
    query_where_end: ?usize = null,
    /// The columns the last query parsed outputs, in order; null when its SELECT
    /// list has a `*` or names a column twice, which only the plan settles.
    query_out_names: ?[]const ast.QualName = null,
    expr_nest: usize = 0,
    unary_nest: usize = 0,

    /// A column written with a table (`t.x`) inside a query; `depth` counts the
    /// nested queries that did not know `t` and handed it out to the query around.
    pub const QualRef = struct { q: ast.QualName, pos: Pos, depth: u8 = 0 };

    /// Records a qualified column for the query being parsed to check against its
    /// tables once they are all known. JSON-param paths, lambda parameters, `?.`
    /// paths (refused when checked) and a table function's own markers are not
    /// columns of a table.
    pub fn noteQual(self: *Parser, q: ast.QualName, pos: Pos) Error!void {
        const sink = self.qual_sink orelse return;
        if (q.dollar or q.safe.len > 0 or q.parts.len < 2 or q.parts[0].len == 0 or q.parts[0][0] == 0) return;
        if (self.lambdaParam(q.parts[0]) != null) return;
        try sink.append(.{ .q = q, .pos = pos });
    }

    /// Settles a query's qualified columns once its FROM is known: a table of
    /// its own is fine, unless the column came from a nested query that was not
    /// decorrelated (`parse/correlate.zig` takes those of a subquery in the SELECT
    /// list or WHERE first); any other is handed out to `outer`, the query around
    /// this one. With none it is a struct column's field (`s.city`), or else an
    /// unknown table, which the type check tells apart once the columns are known.
    pub fn settleQuals(self: *Parser, refs: []const QualRef, aliases: *const AliasSet, outer: ?*std.array_list.Managed(QualRef)) Error!void {
        for (refs) |r| {
            const t = r.q.parts[0];
            if (aliases.knows(t)) {
                if (r.depth > 0)
                    return self.fail(r.pos, "`{s}.{s}` names `{s}` of the query around this subquery — only a subquery in the SELECT list or WHERE may reference the query around it; a derived table or CTE in FROM or JOIN, and a subquery in ON, GROUP BY, HAVING, ORDER BY or LIMIT, cannot", .{ t, r.q.last(), t });
                continue;
            }
            if (outer) |o| {
                var up = r;
                up.depth +|= 1;
                try o.append(up);
                continue;
            }
        }
    }

    /// Hands the first join of `stages` each column written with the FROM table's
    /// alias, which drops it: that table must have the column, as no other may stand in.
    pub fn noteOwnCols(self: *Parser, stages: []ast.Stage, refs: []const QualRef, aliases: *const AliasSet) Error!void {
        const j = for (stages) |*st| {
            if (st.node == .join) break &st.node.join;
        } else return;
        var own = std.array_list.Managed(ast.QualName).init(self.arena);
        try own.appendSlice(j.own_cols);
        for (refs) |r| {
            if (r.q.parts.len != 2 or !aliases.strips(r.q.parts[0])) continue;
            var q = r.q;
            if (q.span == null) q.span = .{ .start = r.pos, .end = r.pos };
            try own.append(q);
        }
        j.own_cols = try own.toOwnedSlice();
    }

    /// A `*` that leaves out a column a sort key names keeps it through the sort, as
    /// an input column the output does not show (`SELECT * EXCEPT (x) ... ORDER BY
    /// x`, a USING key copy `a.k`): every `* EXCEPT` on the key's way back from the
    /// last stage (`excludedOnWay`) passes it on. The names kept, which the caller
    /// drops after the sort; none when no key was left out.
    pub fn keepSortedCopies(self: *Parser, stages: []ast.Stage, keys: []const ast.SortKey) Error![]const []const u8 {
        var kept = std.array_list.Managed([]const u8).init(self.arena);
        for (keys) |k| {
            if (k.position != 0 or k.field.parts.len != 1 or ast.nameIn(kept.items, k.field.parts[0])) continue;
            const n = k.field.parts[0];
            var buf: [max_way]usize = undefined;
            const way = try excludedOnWay(self.arena, stages, n, &buf);
            if (way.len == 0) continue;
            for (way) |si| {
                const items = try self.arena.dupe(ast.SelectItem, stages[si].node.select);
                for (items) |*it| if (it.* == .star_except and ast.nameIn(it.star_except, n)) {
                    var rest = std.array_list.Managed([]const u8).init(self.arena);
                    for (it.star_except) |x| if (!std.mem.eql(u8, x, n)) try rest.append(x);
                    it.* = .{ .star_except = try rest.toOwnedSlice() };
                };
                stages[si].node.select = items;
            }
            try kept.append(n);
        }
        return kept.toOwnedSlice();
    }

    /// The selects that leave column `name` out by `* EXCEPT`, walking back from the
    /// last of `stages` through those that pass their input's columns on (a select
    /// with a `*`, a window, a filter, a limit) until one outputs `name` itself, by
    /// an item or as a rename (`ast.projectedFrom`), or none passes it on; at most
    /// `buf.len` of them, in `buf`.
    pub fn excludedOnWay(arena: std.mem.Allocator, stages: []const ast.Stage, name: []const u8, buf: *[max_way]usize) Error![]const usize {
        var n: usize = 0;
        var i = stages.len;
        walk: while (i > 0) {
            i -= 1;
            switch (stages[i].node) {
                .filter, .limit, .window => {},
                .select => |items| {
                    for (items) |it| if (it == .field or it == .computed) if (outName(it)) |on| if (std.mem.eql(u8, on, name)) break :walk;
                    const star = for (items) |it| {
                        if (it != .field and it != .computed) break true;
                    } else false;
                    if (!star) break :walk;
                    if (try ast.projectedFrom(arena, items, name)) |src| {
                        if (!std.mem.eql(u8, src.last(), name)) break :walk;
                        continue;
                    }
                    const leaves = for (items) |it| {
                        if (it == .star_except and ast.nameIn(it.star_except, name)) break true;
                    } else false;
                    if (!leaves or n == buf.len) break :walk;
                    buf[n] = i;
                    n += 1;
                },
                else => break :walk,
            }
        }
        return buf[0..n];
    }

    pub const max_way = 8;

    /// An `IN (SELECT ...)` or `EXISTS (...)` held in the WHERE by its sentinel;
    /// `corr` when the subquery was correlated, with the join it lowers to.
    pub const PendingSemiJoin = struct {
        sentinel: *ast.Expr,
        lhs: ?*ast.Expr,
        binding: []const u8,
        right_col: []const u8 = "",
        negated: bool,
        pos: Pos,
        what: []const u8 = "IN (SELECT ...)",
        corr: ?Corr = null,
        /// Under OR, NOT or CASE, where no semi or anti join can stand: LEFT JOINed
        /// as a mark the WHERE tests instead (`Correlate.markJoins`).
        mark: bool = false,
        /// A correlated IN's correlation before its `x = y`, `right_col` its value.
        in_corr: ?Corr = null,
    };

    /// A correlated subquery's join: the outer columns as written (stripped once
    /// the outer FROM is known), the hidden right-side columns they meet, and the
    /// rest of the correlation as a residual over both rows.
    pub const Corr = struct {
        outer_keys: []const ast.QualName,
        right_keys: []const ast.QualName,
        residual: ?*ast.Expr = null,
        refs: []const QualRef,
    };

    /// A correlated scalar subquery, LEFT JOINed under `binding`; `hidden` are the
    /// right-side columns the join adds, which no `*` shows.
    pub const CorrScalar = struct { binding: []const u8, corr: Corr, hidden: []const []const u8, in_where: bool, pos: Pos };

    /// The correlated scalar subqueries of the select core being parsed.
    pub const CorrScope = struct { scalars: std.array_list.Managed(CorrScalar) };

    pub fn cur(self: *Parser) Token {
        return self.toks[self.i];
    }
    pub fn curTag(self: *Parser) Tag {
        return self.toks[self.i].tag;
    }
    pub fn curPos(self: *Parser) Pos {
        const t = self.toks[self.i];
        return .{ .line = t.line, .col = t.col, .file = t.file };
    }
    /// A column as the query wrote it, for a message: a hidden name the parser gave
    /// it (a USING side's copy `__ul1` of `a.k`) read back from its span.
    pub fn spelled(self: *Parser, q: ast.QualName) Error![]const u8 {
        const sp = q.span orelse return q.last();
        if (!std.mem.startsWith(u8, q.last(), "__")) return q.last();
        var out = std.array_list.Managed(u8).init(self.arena);
        for (self.toks) |t| {
            const after_start = t.line > sp.start.line or (t.line == sp.start.line and t.col >= sp.start.col);
            const before_end = t.line < sp.end.line or (t.line == sp.end.line and t.col < sp.end.col);
            if (t.file == sp.start.file and after_start and before_end) try out.appendSlice(t.text);
        }
        return if (out.items.len > 0) out.items else q.last();
    }

    pub fn spanFrom(self: *Parser, start: Pos) ast.Span {
        const t = self.toks[if (self.i > 0) self.i - 1 else 0];
        return .{ .start = start, .end = .{ .line = t.end_line, .col = t.end_col, .file = t.file } };
    }
    pub fn peekTag(self: *Parser) Tag {
        const j = self.i + 1;
        return if (j < self.toks.len) self.toks[j].tag else .eof;
    }
    pub fn peekTok(self: *Parser) Token {
        const j = self.i + 1;
        return if (j < self.toks.len) self.toks[j] else self.toks[self.toks.len - 1];
    }
    pub fn advance(self: *Parser) Token {
        const t = self.toks[self.i];
        if (t.tag != .eof) self.i += 1;
        return t;
    }
    pub fn at(self: *Parser, tag: Tag) bool {
        return self.curTag() == tag;
    }
    pub fn eat(self: *Parser, tag: Tag) bool {
        if (self.at(tag)) {
            _ = self.advance();
            return true;
        }
        return false;
    }
    /// Whether a query in parentheses starts here: `(`, any more `(`, then SELECT,
    /// WITH or VALUES, as SQL lets a query or a set operation's operand be written.
    pub fn parenQueryAhead(self: *Parser) bool {
        return self.parenQueryAt(self.i);
    }

    /// `parenQueryAhead` at the token `j0`.
    pub fn parenQueryAt(self: *Parser, j0: usize) bool {
        var j = j0;
        while (j < self.toks.len and self.toks[j].tag == .lparen) j += 1;
        if (j == j0 or j >= self.toks.len or self.toks[j].tag != .ident) return false;
        const w = self.toks[j].text;
        if (eqlNoCase(w, "select") or eqlNoCase(w, "with")) return true;
        return eqlNoCase(w, "values") and j + 1 < self.toks.len and self.toks[j + 1].tag == .lparen;
    }

    /// Whether the `(` at `j0` opens a query that a set operation, ORDER BY or LIMIT
    /// follows, `((SELECT ...) UNION (SELECT ...))`: where a list of values may also
    /// stand (`x IN ((SELECT 1), 2)`), only that makes it a query.
    pub fn setOperandAt(self: *Parser, j0: usize) bool {
        if (j0 >= self.toks.len or !self.parenQueryAt(j0)) return false;
        var depth: usize = 0;
        var j = j0;
        while (j < self.toks.len) : (j += 1) switch (self.toks[j].tag) {
            .lparen => depth += 1,
            .rparen => {
                depth -= 1;
                if (depth == 0) break;
            },
            .eof => return false,
            else => {},
        };
        if (j + 1 >= self.toks.len or self.toks[j + 1].tag != .ident) return false;
        const w = self.toks[j + 1].text;
        for ([_][]const u8{ "union", "intersect", "except", "order", "limit", "offset", "fetch" }) |k| if (eqlNoCase(w, k)) return true;
        return false;
    }

    /// Whether a query starts here, bare or in parentheses.
    pub fn atQuery(self: *Parser) bool {
        return self.isKw("with") or self.isKw("select") or (self.isKw("values") and self.peekTag() == .lparen) or self.parenQueryAhead();
    }

    pub noinline fn isKw(self: *Parser, kw: []const u8) bool {
        const t = self.cur();
        return t.tag == .ident and eqlNoCase(t.text, kw);
    }
    pub noinline fn peekKw(self: *Parser, kw: []const u8) bool {
        const t = self.peekTok();
        return t.tag == .ident and eqlNoCase(t.text, kw);
    }
    pub noinline fn eatKw(self: *Parser, kw: []const u8) bool {
        if (self.isKw(kw)) {
            _ = self.advance();
            return true;
        }
        return false;
    }
    /// A sort key's optional `NULLS FIRST | NULLS LAST`, defaulting as PostgreSQL does:
    /// nulls sort as larger than every value, so first exactly when the key is DESC.
    pub fn parseNullsFirst(self: *Parser, desc: bool) Error!bool {
        if (!self.eatKw("nulls")) return desc;
        if (self.eatKw("first")) return true;
        if (self.eatKw("last")) return false;
        return self.fail(self.curPos(), "expected FIRST or LAST after NULLS", .{});
    }
    /// A statement's end: its `;`, which the script's last statement may leave out.
    pub fn endStmt(self: *Parser) Error!void {
        if (self.at(.eof)) return;
        _ = try self.expect(.semi);
    }

    pub fn expect(self: *Parser, tag: Tag) Error!Token {
        if (self.at(tag)) return self.advance();
        return self.fail(self.curPos(), "expected {s}, found {s}", .{ tag.describe(), self.curTag().describe() });
    }
    pub fn expectIdent(self: *Parser) Error![]const u8 {
        if (self.at(.ident) or self.at(.qident)) return self.advance().text;
        return self.fail(self.curPos(), "expected identifier, found {s}", .{self.curTag().describe()});
    }

    pub fn prevPos(self: *Parser) Pos {
        const t = self.toks[if (self.i > 0) self.i - 1 else 0];
        return .{ .line = t.line, .col = t.col, .file = t.file };
    }

    /// `AS` before a source's alias, eaten only when an alias follows, so `... AS SELECT`
    /// stays the statement's.
    pub fn eatAliasAs(self: *Parser) void {
        if (!self.isKw("as")) return;
        const next = self.peekTok();
        if (next.tag == .ident and !isReservedAfterSource(next.text)) _ = self.advance();
    }

    /// Whether an alias follows: a name no clause after a source claims.
    pub fn atAlias(self: *Parser) bool {
        return self.at(.ident) and !isReservedAfterSource(self.cur().text);
    }

    pub fn claimAlias(self: *Parser, aliases: *AliasSet, name: []const u8, pos: Pos, kind: AliasSet.Kind) Error!void {
        aliases.put(name, kind) catch |e| return switch (e) {
            error.AliasTaken => self.fail(pos, "`{s}` names two tables in this FROM; give one of them a different alias", .{name}),
            error.TooManyAliases => self.fail(pos, "more than {d} tables in one FROM", .{MAX_ALIASES}),
        };
        if (kind != .left) aliases.sides = try aliases.rights(self.arena);
    }

    /// An identifier in either spelling. `isKw` stays bare-ident only: `"select"` is a
    /// column named select, never a keyword.
    pub fn atName(self: *Parser) bool {
        return self.at(.ident) or self.at(.qident);
    }
    pub noinline fn expectKw(self: *Parser, kw: []const u8) Error!void {
        if (self.eatKw(kw)) return;
        return self.fail(self.curPos(), "expected `{s}`, found {s}", .{ kw, self.curTag().describe() });
    }
    /// A select item's alias: `AS name`, or a bare name (`SUM(v) total`) unless the word
    /// is a clause that follows the item.
    pub fn itemAlias(self: *Parser) Error!?[]const u8 {
        if (self.eatKw("as")) return try self.expectColName();
        if (self.at(.qident)) return self.advance().text;
        if (self.atAlias() and !isKwIn(self.cur().text, &.{ "into", "over", "filter", "window", "qualify", "fetch" }))
            return self.advance().text;
        return null;
    }

    /// A column name: an identifier, or a quoted string so '${var}' can build it.
    pub fn expectColName(self: *Parser) Error![]const u8 {
        if (self.atName() or self.at(.string)) return self.advance().text;
        return self.fail(self.curPos(), "expected a column name, found {s}", .{self.curTag().describe()});
    }

    /// Name for a computed item written without `AS`, joined from its tokens lowercased
    /// (`count(*)`); a string literal keeps its quotes and case, so `upper('cat')` is not
    /// `upper(cat)`. ORDER BY synthesizes the same text to find a window item it repeats.
    pub fn synthName(self: *Parser, start: usize) Error![]const u8 {
        return self.synthRange(start, self.i);
    }

    pub fn synthRange(self: *Parser, start: usize, end: usize) Error![]const u8 {
        var buf = std.array_list.Managed(u8).init(self.arena);
        for (self.toks[start..end]) |t| {
            if (t.tag == .string) {
                try quote.strLit(&buf, t.text);
            } else for (t.text) |c| try buf.append(std.ascii.toLower(c));
        }
        return buf.toOwnedSlice();
    }

    /// An `.invalid` token refused; an unclosed comment or dollar quote, whose text
    /// runs to the end of the script, is named by its opener, and a `0x` number
    /// is pointed at the bytes literal and the function it may have meant.
    fn failInvalid(self: *Parser, t: Token) Error {
        const pos: Pos = .{ .line = t.line, .col = t.col };
        if (std.mem.startsWith(u8, t.text, "/*")) return self.fail(pos, "a `/*` comment here is never closed by `*/`", .{});
        if (t.text.len > 1 and t.text[0] == '$') return self.fail(pos, "a `$`-quoted string here is never closed", .{});
        if (t.text.len > 2 and t.text[0] == '0' and (t.text[1] == 'x' or t.text[1] == 'X')) {
            const h = try shownText(self.arena, t.text[2..]);
            return self.fail(pos, "`{s}` is not a literal: write the bytes as x'{s}', or the integer as from_hex('{s}')", .{ try shownText(self.arena, t.text), h, h });
        }
        return self.fail(pos, "invalid token `{s}`", .{try shownText(self.arena, t.text)});
    }

    pub inline fn fail(self: *Parser, pos: Pos, comptime fmt: []const u8, args: anytype) Error {
        return self.failArgs(pos, fmt, &msgfmt.list(fmt, &args));
    }

    fn failArgs(self: *Parser, pos: Pos, fmt: []const u8, args: msgfmt.Args) Error {
        @branchHint(.cold);
        if (self.core_end) |end| {
            self.core_end = null;
            if (strayAfterQuery(self.toks[end])) return self.failStray(end);
        }
        return self.failMsg(pos, msgfmt.allocRender(self.arena, fmt, args) catch "out of memory formatting diagnostic");
    }

    /// The syntax error at token `end`, which ends no query: what the enclosing text
    /// expects there, `)` inside parentheses and `;` outside.
    fn failStray(self: *Parser, end: usize) Error {
        @branchHint(.cold);
        var open: isize = 0;
        for (self.toks[0..end]) |t| switch (t.tag) {
            .lparen => open += 1,
            .rparen => open -= 1,
            else => {},
        };
        self.i = end;
        const want: Tag = if (open > 0) .rparen else .semi;
        return self.failMsg(self.curPos(), msgfmt.allocPrint(self.arena, "expected {s}, found {s}", .{ want.describe(), self.curTag().describe() }) catch "out of memory formatting diagnostic");
    }

    /// `fail` with its message formatted: the diagnostic, underlining the token at `pos`.
    noinline fn failMsg(self: *Parser, pos: Pos, msg: []const u8) Error {
        @branchHint(.cold);
        self.diag.* = .{
            .msg = msg,
            .line = pos.line,
            .col = pos.col,
            .file = pos.file,
        };
        const lo = if (self.i >= 4) self.i - 4 else 0;
        const hi = @min(self.toks.len, self.i + 2);
        for (self.toks[lo..hi]) |t| {
            if (t.file == pos.file and t.line == pos.line and t.col == pos.col and t.end_line > 0 and t.tag != .eof) {
                self.diag.end_line = t.end_line;
                self.diag.end_col = t.end_col;
                break;
            }
        }
        return error.ParseFailed;
    }

    /// A hidden name no query writes: `fmt` with the parser's next number.
    pub fn freshName(self: *Parser, comptime fmt: []const u8) Error![]const u8 {
        self.derived_n += 1;
        return msgfmt.allocPrint(self.arena, fmt, .{self.derived_n});
    }

    /// Binds `stages` under the hidden `name`, which the query then reads as a CTE.
    pub fn bindHidden(self: *Parser, name: []const u8, stages: []const ast.Stage, pos: Pos) Error!void {
        try self.let_names.append(name);
        try self.pending_bindings.append(.{ .binding = .{ .name = name, .pipeline = .{ .stages = stages, .pos = pos }, .pos = pos } });
    }

    pub fn mk(self: *Parser, e: ast.Expr) Error!*ast.Expr {
        return ast.mk(self.arena, e);
    }

    pub fn isConn(self: *Parser, name: []const u8) bool {
        for (self.conn_names.items) |c| {
            if (std.mem.eql(u8, c, name)) return true;
        }
        return false;
    }
    /// The scope of file `file`, whose tokens these are; null in a program of one
    /// file, where every name is the file's own and none needs resolving.
    pub fn scopeOf(self: *const Parser, file: u16) ?*const scope.Scope {
        if (file >= self.scopes.len) return null;
        return &self.scopes[file];
    }

    /// `name`, of kind `kind`, as file `file` sees it: one it declares, or one a file
    /// it includes without `AS` exports; null when neither, or in a one-file program.
    pub fn resolveName(self: *const Parser, kind: scope.Kind, name: []const u8, file: u16) ?[]const u8 {
        const sc = self.scopeOf(file) orelse return null;
        for (sc.own) |n| if (n.kind == kind and sameName(kind, n.name, name)) return n.internal;
        for (sc.imports) |h| if (h.name.kind == kind and sameName(kind, h.name.name, name)) return h.name.internal;
        return null;
    }

    /// The program's name for `name`, of kind `kind`, which the file being parsed
    /// declares (its just-read token's): an included file's internal name, the
    /// root's as written; in a one-file program, the name itself.
    pub fn ownName(self: *Parser, kind: scope.Kind, name: []const u8) Error![]const u8 {
        if (self.scopes.len == 0) return name;
        const file = self.prevPos().file;
        if (self.scopeOf(file)) |sc| for (sc.own) |n| if (n.kind == kind and sameName(kind, n.name, name)) return n.internal;
        return scope.internalName(self.arena, file, kind, name);
    }

    /// The library file `file` includes `AS alias`, if `alias` is one.
    pub fn libOf(self: *const Parser, alias: []const u8, file: u16) ?*const scope.Lib {
        const sc = self.scopeOf(file) orelse return null;
        for (sc.libs) |*l| if (eqlNoCase(l.alias, alias)) return l;
        return null;
    }

    /// `alias.name`, of kind `kind`, in library `lib`: its program name, or a refusal
    /// saying it is private there or not declared, with what the library exports.
    pub fn libName(self: *Parser, lib: *const scope.Lib, kind: scope.Kind, name: []const u8, pos: Pos) Error![]const u8 {
        var exports = std.array_list.Managed(u8).init(self.arena);
        for (lib.names) |n| if (n.exported) {
            if (exports.items.len > 0) try exports.appendSlice(", ");
            try exports.appendSlice(n.name);
        };
        const shown = if (exports.items.len > 0) exports.items else "nothing";
        for (lib.names) |n| if (n.kind == kind and sameName(kind, n.name, name)) {
            if (n.exported) return n.internal;
            return self.fail(pos, "`{s}.{s}` is private to `{s}`, which exports {s}; declare it `EXPORT {s}` there to use it here", .{ lib.alias, name, lib.path, shown, declWord(n) });
        };
        return self.fail(pos, "`{s}.{s}`: `{s}` exports no {s} `{s}`; it exports {s}", .{ lib.alias, name, lib.path, kindNoun(kind), name, shown });
    }

    /// Refuses `name`, which nothing in file `file`'s scope has, when a file it
    /// includes declares it without `EXPORT`: the fix is to export it there.
    pub fn refuseHidden(self: *Parser, kind: scope.Kind, name: []const u8, file: u16, pos: Pos) Error!void {
        const sc = self.scopeOf(file) orelse return;
        for (sc.hidden) |h| if (h.name.kind == kind and sameName(kind, h.name.name, name)) {
            if (h.via.len > 0)
                return self.fail(pos, "`{s}` is exported by `{s}`, which this file includes only through `{s}`; a file sees the exports of the files it includes itself — include `{s}` here", .{ name, h.path, h.via, h.path });
            return self.fail(pos, "`{s}` is declared in `{s}` without EXPORT, so only that file sees it; declare it `EXPORT {s}` there to use it here", .{ name, h.path, declWord(h.name) });
        };
    }

    /// The connection the identifier `name`, just read, names, as the program knows
    /// it: one of this file's, one an include exports, or, written `alias.name`, one
    /// its library exports (the `.name` is read here); null when it names none.
    pub fn connRef(self: *Parser, name: []const u8) Error!?[]const u8 {
        const pos = self.prevPos();
        if (self.scopes.len == 0) return if (self.isConn(name)) name else null;
        if (self.resolveName(.conn, name, pos.file)) |n| return n;
        if (self.libOf(name, pos.file)) |lib| if (self.at(.dot) and (self.peekTag() == .ident or self.peekTag() == .qident)) {
            _ = self.advance();
            const c = self.advance();
            return try self.libName(lib, .conn, c.text, .{ .line = c.line, .col = c.col, .file = c.file });
        };
        try self.refuseHidden(.conn, name, pos.file, pos);
        return null;
    }

    /// A variable reference `$name...` (its parts) as file `file`'s scope makes it:
    /// the first part a module variable's program name, or `$alias.x` one its library
    /// exports; a block's own name (a loop variable, a parameter) as is, and `$since`
    /// too where the file sees no PARAM or LET of that name, the change feed's position.
    /// A table LET's name is refused: its rows are read `FROM t`, never as a value.
    pub fn scopedVar(self: *Parser, parts: []const []const u8, pos: Pos) Error![]const []const u8 {
        if (parts.len > 0 and self.isTableLet(parts[0]) and !try self.blockLocal(parts[0], pos))
            return self.fail(pos, "`${s}` names table LET `{s}`, which holds rows, not a value: read it as a table, `FROM {s}`", .{ parts[0], parts[0], parts[0] });
        if (self.scopes.len == 0 or parts.len == 0) return parts;
        const sc = self.scopeOf(pos.file) orelse return parts;
        const first = parts[0];
        if (local(sc, first)) return parts;
        if (self.resolveName(.variable, first, pos.file)) |n| {
            if (self.change_feed and std.mem.eql(u8, first, "since")) return self.fail(pos, "{s}", .{ast.Changes.since_taken});
            const out = try self.arena.dupe([]const u8, parts);
            out[0] = n;
            return out;
        }
        if (parts.len > 1) if (self.libOf(first, pos.file)) |lib| {
            const out = try self.arena.alloc([]const u8, parts.len - 1);
            out[0] = try self.libName(lib, .variable, parts[1], pos);
            @memcpy(out[1..], parts[2..]);
            return out;
        };
        if (std.mem.eql(u8, first, "since")) return parts;
        try self.refuseHidden(.variable, first, pos.file, pos);
        return parts;
    }

    /// A function call's name as file `file` sees it: one of its own or an export of
    /// a file it includes; a builtin or one nothing declares stays as written.
    pub fn scopedFn(self: *Parser, name: []const u8, pos: Pos) Error![]const u8 {
        if (self.scopes.len == 0) return name;
        if (self.resolveName(.func, name, pos.file)) |n| return n;
        const builtin = if (self.is_builtin) |f| f(name) else false;
        if (!builtin) try self.refuseHidden(.func, name, pos.file, pos);
        return name;
    }

    /// A string literal of file `file` as its scope makes it: the `${...}` holes'
    /// variables and functions by their program names, and an `sftp://`, `smb://`,
    /// `ftp://` or `az://` URL whose host names a connection (or `alias.conn`) by its.
    fn scopedText(self: *Parser, text: []const u8, pos: Pos) Error![]const u8 {
        var out = text;
        if (std.mem.indexOf(u8, out, "${") != null) out = try self.scopedHoles(out, pos);
        return self.scopedUrl(out, pos.file);
    }

    fn scopedUrl(self: *Parser, text: []const u8, file: u16) Error![]const u8 {
        const schemes = [_][]const u8{ "sftp://", "smb://", "ftp://", "az://" };
        for (schemes) |sch| {
            if (text.len <= sch.len or !std.ascii.startsWithIgnoreCase(text, sch)) continue;
            const rest = text[sch.len..];
            const end = std.mem.indexOfAny(u8, rest, "/:@") orelse rest.len;
            const host = rest[0..end];
            const name = if (std.mem.indexOfScalar(u8, host, '.')) |dot| blk: {
                const lib = self.libOf(host[0..dot], file) orelse break :blk null;
                for (lib.names) |n| if (n.kind == .conn and n.exported and std.mem.eql(u8, n.name, host[dot + 1 ..])) break :blk n.internal;
                break :blk null;
            } else self.resolveName(.conn, host, file);
            const n = name orelse return text;
            return std.mem.concat(self.arena, u8, &.{ text[0..sch.len], n, rest[end..] });
        }
        return text;
    }

    /// Each `${...}` hole of `text`, the string at `pos`, with its names resolved in
    /// its file's scope; a hole that does not lex is left for the run to report.
    fn scopedHoles(self: *Parser, text: []const u8, pos: Pos) Error![]const u8 {
        const file = pos.file;
        const sc = self.scopeOf(file) orelse return text;
        var out = std.array_list.Managed(u8).init(self.arena);
        var i: usize = 0;
        while (std.mem.indexOfPos(u8, text, i, "${")) |open| {
            const close = holeEnd(text, open + 2) orelse break;
            try out.appendSlice(text[i .. open + 2]);
            const inner = text[open + 2 .. close];
            const toks = lexer.tokenize(self.arena, inner) catch return error.OutOfMemory;
            var copied: usize = 0;
            var k: usize = 0;
            while (k < toks.len) : (k += 1) {
                const t = toks[k];
                if (t.tag != .ident and t.tag != .dollar_ident) continue;
                const start = @intFromPtr(t.text.ptr) - @intFromPtr(inner.ptr);
                if (start > inner.len) continue;
                const after_dot = k > 0 and toks[k - 1].tag == .dot;
                if (after_dot) continue;
                const calls = k + 1 < toks.len and toks[k + 1].tag == .lparen;
                const dotted = k + 2 < toks.len and toks[k + 1].tag == .dot and (toks[k + 2].tag == .ident);
                var repl: ?[]const u8 = null;
                var span_end = start + t.text.len;
                if (dotted) if (self.libOf(t.text, file)) |lib| {
                    const second = toks[k + 2];
                    const kind: scope.Kind = if (t.tag == .ident and k + 3 < toks.len and toks[k + 3].tag == .lparen) .func else .variable;
                    for (lib.names) |n| if (n.kind == kind and n.exported and sameName(kind, n.name, second.text)) {
                        repl = n.internal;
                    };
                    if (repl != null) {
                        span_end = @intFromPtr(second.text.ptr) - @intFromPtr(inner.ptr) + second.text.len;
                        k += 2;
                    }
                };
                if (repl == null) {
                    if (calls) {
                        repl = self.resolveName(.func, t.text, file);
                    } else if (!local(sc, t.text)) {
                        repl = self.resolveName(.variable, t.text, file);
                        if (repl != null and self.change_feed and std.mem.eql(u8, t.text, "since")) return self.fail(pos, "{s}", .{ast.Changes.since_taken});
                    }
                }
                const r = repl orelse continue;
                try out.appendSlice(inner[copied..start]);
                try out.appendSlice(r);
                copied = span_end;
            }
            try out.appendSlice(inner[copied..]);
            i = close;
        }
        try out.appendSlice(text[i..]);
        return out.items;
    }

    pub fn isLet(self: *Parser, name: []const u8) bool {
        for (self.let_names.items) |c| {
            if (std.mem.eql(u8, c, name)) return true;
        }
        for (self.known_tables) |c| {
            if (std.mem.eql(u8, c, name)) return true;
        }
        return false;
    }

    pub fn isTableLet(self: *Parser, name: []const u8) bool {
        for (self.table_lets.items) |c| if (std.mem.eql(u8, c, name)) return true;
        return false;
    }

    /// Whether the tokens from `i` open a table LET: `LET name = TABLE (`.
    pub fn letTableAt(self: *const Parser, i: usize) bool {
        if (i + 4 >= self.toks.len) return false;
        const t = self.toks[i..];
        return t[0].tag == .ident and eqlNoCase(t[0].text, "let") and (t[1].tag == .ident or t[1].tag == .qident) and
            t[2].tag == .assign and t[3].tag == .ident and eqlNoCase(t[3].text, "table") and t[4].tag == .lparen;
    }

    /// Where a table LET named `name` is declared after the token at `from`, for the
    /// refusal of a read that comes before it.
    pub fn laterTableLet(self: *const Parser, name: []const u8, from: usize) ?Pos {
        var i = from;
        while (i < self.toks.len) : (i += 1) {
            if (!self.letTableAt(i) or !std.mem.eql(u8, self.toks[i + 1].text, name)) continue;
            const t = self.toks[i];
            return .{ .line = t.line, .col = t.col, .file = t.file };
        }
        return null;
    }

    /// Whether `name` is a block's own somewhere in the file at `pos` (a FOR EACH
    /// variable, a function's parameter), or the running table function's parameter:
    /// a `$name` there may be that, not a table LET.
    fn blockLocal(self: *Parser, name: []const u8, pos: Pos) Error!bool {
        if (self.tvf) |f| if (f.arg(name) != null) return true;
        if (self.scopeOf(pos.file)) |sc| return local(sc, name);
        if (self.block_locals == null) self.block_locals = (try scope.prescan(self.arena, self.toks, 0)).locals;
        return ast.nameIn(self.block_locals.?, name);
    }

    pub const parseProgram = @import("parse/stmt.zig").parseProgram;
    pub const opensBlock = @import("parse/stmt.zig").opensBlock;
    pub const parseStatement = @import("parse/stmt.zig").parseStatement;
    pub const parseDescribe = @import("parse/stmt.zig").parseDescribe;
    pub const parseShow = @import("parse/stmt.zig").parseShow;
    pub const connType = @import("parse/stmt.zig").connType;
    pub const parseExplainStmt = @import("parse/stmt.zig").parseExplainStmt;
    pub const parseLetStmt = @import("parse/stmt.zig").parseLetStmt;
    pub const parseLetTable = @import("parse/stmt.zig").parseLetTable;
    pub const parsePrintStmt = @import("parse/stmt.zig").parsePrintStmt;
    pub const parseCreate = @import("parse/stmt.zig").parseCreate;
    pub const parseNameSegment = @import("parse/stmt.zig").parseNameSegment;
    pub const parseColRef = @import("parse/stmt.zig").parseColRef;
    pub const parseTargetSegment = @import("parse/stmt.zig").parseTargetSegment;
    pub const exprToTemplate = @import("parse/stmt.zig").exprToTemplate;
    pub const templatePart = @import("parse/stmt.zig").templatePart;
    pub const unparse = @import("parse/stmt.zig").unparse;
    pub const parseConnection = @import("parse/decl.zig").parseConnection;
    pub const parseHttpClauses = @import("parse/decl.zig").parseHttpClauses;
    pub const parseHttpCall = @import("parse/decl.zig").parseHttpCall;
    pub const isHttpVerb = @import("parse/decl.zig").isHttpVerb;
    pub const envCall = @import("parse/decl.zig").envCall;
    pub const parseFunction = @import("parse/decl.zig").parseFunction;
    pub const parseView = @import("parse/decl.zig").parseView;
    pub const parseRefresh = @import("parse/decl.zig").parseRefresh;
    pub const parseFnParam = @import("parse/decl.zig").parseFnParam;
    pub const parseCallStmt = @import("parse/decl.zig").parseCallStmt;
    pub const parseThrowStmt = @import("parse/decl.zig").parseThrowStmt;
    pub const parseParam = @import("parse/decl.zig").parseParam;
    pub const parseTypeName = @import("parse/decl.zig").parseTypeName;
    pub const expectU8 = @import("parse/decl.zig").expectU8;
    pub const parseLoadInto = @import("parse/query.zig").parseLoadInto;
    pub const parseInsertInto = @import("parse/query.zig").parseInsertInto;
    pub const parseDeleteFrom = @import("parse/query.zig").parseDeleteFrom;
    pub const parseUpdate = @import("parse/query.zig").parseUpdate;
    pub const parseWriteTarget = @import("parse/query.zig").parseWriteTarget;
    pub const parseLoadUsing = @import("parse/query.zig").parseLoadUsing;
    pub const changeStages = @import("parse/query.zig").changeStages;
    pub const unnestCol = @import("parse/query.zig").unnestCol;
    pub const changeNeed = @import("parse/query.zig").changeNeed;
    pub const parseTerminalQuery = @import("parse/query.zig").parseTerminalQuery;
    pub const parseWithHints = @import("parse/query.zig").parseWithHints;
    pub const parseOptionValue = @import("parse/query.zig").parseOptionValue;
    pub const parseQuery = @import("parse/query.zig").parseQuery;
    pub const lastSelectIdx = @import("parse/query.zig").lastSelectIdx;
    pub const distinctDropTail = @import("parse/query.zig").distinctDropTail;
    pub const BranchInfo = struct { read: ast.Read, tag: ?[]const u8, tag_col: ?[]const u8 };

    /// `key` is set where the SELECT item called `synth` shows the grouping key `key`
    /// alone (`SELECT region AS r ... GROUP BY 1`): past the grouping either name is it.
    pub const ExprAlias = struct { synth: []const u8, out: []const u8, expr: ?*const ast.Expr = null, key: ?ast.QualName = null };

    pub const resolveExprAlias = @import("parse/query.zig").resolveExprAlias;
    pub const keyShownAs = @import("parse/query.zig").keyShownAs;
    pub const Core = struct {
        stages: []const ast.Stage,
        aliases: AliasSet,
        union_branch: ?BranchInfo,
        expr_aliases: []const ExprAlias = &.{},
        /// `expr_aliases` by the names the aggregate gives, a hidden one for an output
        /// called as a key is.
        agg_aliases: []const ExprAlias = &.{},
        out_keys: ?[]const ast.QualName = null,
        group: ?[]const ast.QualName = null,
        /// The keys of a `GROUP BY ALL` over a `*` are the plan's to know.
        star_groups: bool = false,
        /// The GROUP BY keys, a grouping set's hidden `__gb_` columns included, for
        /// an ORDER BY's `GROUPING(...)`; none without a GROUP BY.
        grouping: []const ast.QualName = &.{},
        dups: []const DupName = &.{},
        final_names: ?[]const ast.SelectItem = null,
        where_end: usize = 0,
    };

    /// A name two or more SELECT items share, and whether they are all the same
    /// expression, which keeps an ORDER BY or GROUP BY on the name unambiguous.
    pub const DupName = struct { name: []const u8, same: bool };

    /// Where a query's own SELECT list ends up: a result shown, which may repeat a
    /// name as SQL allows; a LOAD target, which needs each column named apart; or
    /// another query (a CTE, a derived table, a subquery), which reads them by name;
    /// or a table LET, which holds each column under its own name as a LOAD writes it.
    pub const OutNames = enum { nested, load, show, table };

    pub const parseSelectCore = @import("parse/query.zig").parseSelectCore;
    pub const parseUsing = @import("parse/query.zig").parseUsing;
    pub const unionBranchFromStages = @import("parse/query.zig").unionBranchFromStages;
    pub const parseUnionTail = @import("parse/query.zig").parseUnionTail;
    pub const SetOpTok = struct {
        pub const Kind = enum { union_, intersect, except };
        kind: Kind,
        all: bool,
        named: bool,
        pos: Pos,
    };

    pub const parseSetOps = @import("parse/query.zig").parseSetOps;
    pub const setOpStages = @import("parse/query.zig").setOpStages;
    pub const appendUnion = @import("parse/query.zig").appendUnion;
    pub const cteName = @import("parse/tablefn.zig").cteName;
    pub const checkTableBody = @import("parse/tablefn.zig").checkTableBody;
    pub const LateralKey = struct { left: ast.QualName, right: []const u8 };

    /// A table function call: the binding its body lowered to, the keys a LATERAL
    /// one joins on, or, for an http body called per row, the lookup that calls it.
    pub const TableCall = struct { binding: []const u8 = "", keys: []const LateralKey = &.{}, lookup: ?ast.Lookup = null };

    pub const callTableFn = @import("parse/tablefn.zig").callTableFn;
    pub const findView = @import("parse/tablefn.zig").findView;
    pub const readView = @import("parse/tablefn.zig").readView;
    pub const Correlated = struct { param: []const u8, arg: *ast.Expr, marker: *ast.Expr };

    pub const decorrelate = @import("parse/tablefn.zig").decorrelate;
    pub const inTableFn = @import("parse/tablefn.zig").inTableFn;
    pub const perRowOnly = @import("parse/tablefn.zig").perRowOnly;
    pub const parseDerivedTable = @import("parse/tablefn.zig").parseDerivedTable;
    pub const Derived = struct { binding: []const u8, alias: ?[]const u8, alias_pos: Pos, join_hints: []const ast.Hint = &.{}, own: []const u8 = "" };

    pub const parseJoinRead = @import("parse/tablefn.zig").parseJoinRead;
    pub const parseSubqueryPipeline = @import("parse/tablefn.zig").parseSubqueryPipeline;
    pub const firstOutName = @import("parse/tablefn.zig").firstOutName;
    pub const stageWord = @import("parse/tablefn.zig").stageWord;
    pub const stageMentions = @import("parse/tablefn.zig").stageMentions;
    pub const eqOfMarker = @import("parse/tablefn.zig").eqOfMarker;
    pub const outputNameOf = @import("parse/tablefn.zig").outputNameOf;
    pub const containsExpr = @import("parse/tablefn.zig").containsExpr;
    pub const isSentinel = @import("parse/tablefn.zig").isSentinel;
    pub const liftSemiJoins = @import("parse/tablefn.zig").liftSemiJoins;
    pub const captureSubquery = @import("parse/correlate.zig").captureSubquery;
    pub const existsSubquery = @import("parse/correlate.zig").existsSubquery;
    pub const correlatedIn = @import("parse/correlate.zig").correlatedIn;
    pub const correlatedScalar = @import("parse/correlate.zig").correlatedScalar;
    pub const checkCorrRefs = @import("parse/correlate.zig").checkCorrRefs;
    pub const WinCall = @import("parse/window.zig").WinCall;
    pub const NamedWindow = @import("parse/window.zig").NamedWindow;
    pub const parseNullTreatment = @import("parse/window.zig").parseNullTreatment;
    pub const moreNullTreatment = @import("parse/window.zig").moreNullTreatment;
    pub const parseFilterClause = @import("parse/window.zig").parseFilterClause;
    pub const applyFilter = @import("parse/window.zig").applyFilter;
    pub const parseWindowCall = @import("parse/window.zig").parseWindowCall;
    pub const windowArgs = @import("parse/window.zig").windowArgs;
    pub const parseSpecBody = @import("parse/window.zig").parseSpecBody;
    pub const parseFrame = @import("parse/window.zig").parseFrame;
    pub const parseBound = @import("parse/window.zig").parseBound;
    pub const parseWindowClause = @import("parse/window.zig").parseWindowClause;
    pub const resolveSpec = @import("parse/window.zig").resolveSpec;
    pub const checkCall = @import("parse/window.zig").checkCall;
    pub const groupedOnly = @import("parse/window.zig").groupedOnly;
    pub const groupKeyRefs = @import("parse/window.zig").groupKeyRefs;
    pub const groupedRefs = @import("parse/window.zig").groupedRefs;
    pub const parseFromSource = @import("parse/from.zig").parseFromSource;
    pub const settleExt = settleDynamicExt;
    pub const parseSubQuery = @import("parse/from.zig").parseSubQuery;
    pub const parseEachTableOf = @import("parse/from.zig").parseEachTableOf;
    pub const parsePaginate = @import("parse/from.zig").parsePaginate;
    pub const parseRetry = @import("parse/from.zig").parseRetry;
    pub const parseForEach = @import("parse/control.zig").parseForEach;
    pub const parseDollarPath = @import("parse/control.zig").parseDollarPath;
    pub const parseCaseStmt = @import("parse/control.zig").parseCaseStmt;
    pub const joinKeyFail = @import("parse/rewrite.zig").joinKeyFail;
    pub const parseJoinKey = @import("parse/rewrite.zig").parseJoinKey;
    pub const parseQualNameTok = @import("parse/rewrite.zig").parseQualNameTok;
    pub const exprKey = @import("parse/rewrite.zig").exprKey;
    pub const bindName = @import("parse/rewrite.zig").bindName;
    pub const containsAgg = @import("parse/rewrite.zig").containsAgg;
    pub const repointPostItem = @import("parse/rewrite.zig").repointPostItem;
    pub const constItemExpr = @import("parse/rewrite.zig").constItemExpr;
    pub const liftAggs = @import("parse/rewrite.zig").liftAggs;
    pub const singleName = @import("parse/rewrite.zig").singleName;
    pub const stripRightExpr = @import("parse/rewrite.zig").stripRightExpr;
    pub const stripExpr = @import("parse/rewrite.zig").stripExpr;
    pub const parseCallArg = @import("parse/expr.zig").parseCallArg;
    pub const lambdaHead = @import("parse/expr.zig").lambdaHead;
    pub const lambdaParam = @import("parse/expr.zig").lambdaParam;
    pub const parseExpr = @import("parse/expr.zig").parseExpr;
    pub const max_expr_depth = 1000;
    pub const max_paren_depth = 256;
    pub const max_query_depth = 32;
    pub const max_stmt_depth = 64;

    pub const deeperThan = @import("parse/expr.zig").deeperThan;
    pub const balanceChain = @import("parse/expr.zig").balanceChain;
    pub const buildBalanced = @import("parse/expr.zig").buildBalanced;
    pub const andAll = @import("parse/expr.zig").andAll;
    pub const BinInfo = struct { op: ast.BinOp, lbp: u8 };

    pub const binInfo = @import("parse/expr.zig").binInfo;
    pub const parseBin = @import("parse/expr.zig").parseBin;
    pub const parseUnary = @import("parse/expr.zig").parseUnary;
    pub const parsePrimary = @import("parse/expr.zig").parsePrimary;
    pub const parseQualNameField = @import("parse/expr.zig").parseQualNameField;
    pub const qualRest = @import("parse/expr.zig").qualRest;
    pub const parseWhenHead = @import("parse/expr.zig").parseWhenHead;
    pub const parseCaseExpr = @import("parse/expr.zig").parseCaseExpr;
    pub const parseSearch = @import("parse/expr.zig").parseSearch;
};

pub fn qualHasPrefix(q: ast.QualName, prefix: []const u8) bool {
    return q.parts.len > 1 and std.mem.eql(u8, q.parts[0], prefix);
}

pub fn stripPrefix(q: ast.QualName, prefix: []const u8) ast.QualName {
    if (qualHasPrefix(q, prefix)) return .{ .parts = q.parts[1..], .safe = if (q.safe.len > 0) q.safe[1..] else &.{}, .span = q.span };
    return q;
}

/// `t.x` as `x` where `t` is the FROM table; a USING key `t.k` as that table's own
/// copy of it, not the merged `k`. A name written bare carries the FROM's join
/// sides, against which `Schema.clashes` judges it.
pub fn stripQual(q: ast.QualName, aliases: *const AliasSet) ast.QualName {
    if (q.dollar) return q;
    if (q.parts.len < 2) {
        var out = q;
        if (out.sides.len == 0) out.sides = aliases.sides;
        return out;
    }
    if (q.parts.len == 2) if (aliases.usingCopy(q.parts[0], q.parts[1])) |copy| return .{ .parts = copy, .span = q.span };
    if (q.parts.len == 2 and aliases.isUnnestColumn(q.parts[0], q.parts[1])) return stripPrefix(q, q.parts[0]);
    return if (aliases.strips(q.parts[0])) stripPrefix(q, q.parts[0]) else q;
}

test {
    _ = @import("parse/comma.zig");
    _ = @import("parse/control.zig");
    _ = @import("parse/correlate.zig");
    _ = @import("parse/decl.zig");
    _ = @import("parse/expr.zig");
    _ = @import("parse/from.zig");
    _ = @import("parse/query.zig");
    _ = @import("parse/rewrite.zig");
    _ = @import("parse/starkey.zig");
    _ = @import("parse/stmt.zig");
    _ = @import("parse/tablefn.zig");
    _ = @import("parse/window.zig");
    _ = @import("parse/tests/expr.zig");
    _ = @import("parse/tests/query.zig");
    _ = @import("parse/tests/script.zig");
    _ = @import("parse/tests/window.zig");
    _ = @import("parse/testing_util.zig");
}

/// Arbitrary text through the parser as `run` meets it (the first error ends it) and
/// as `check` does (each statement that fails is noted and parsing resumes), and as
/// a `${ }` hole's expression and a type name.
fn fuzzParse(_: void, input: []const u8) anyerror!void {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var diag: Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    _ = parseSource(a, input, &diag) catch {};
    var errs = std.array_list.Managed(Diagnostic).init(a);
    _ = parseSourceOpts(a, input, &diag, .{ .errors = &errs }) catch {};
    _ = parseExprStr(a, input, &diag) catch {};
    _ = parseTypeStr(a, input);
}

const script_corpus = @import("../testing/script_corpus.zig");

test "fuzz: sql parser survives arbitrary scripts" {
    try std.testing.fuzz({}, fuzzParse, .{ .corpus = &script_corpus.corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzParse, &script_corpus.corpus);
    try @import("../testing/fuzzutil.zig").poundText(fuzzParse, &script_corpus.corpus, &script_corpus.dict);
}
