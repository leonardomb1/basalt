//! Expressions: precedence climbing with depth limits, unary and primary terms,
//! calls and lambdas, field references and the CASE expression.

const Parser = @import("../sql_parser.zig").Parser;
const BinInfo = Parser.BinInfo;
const Error = @import("../sql_parser.zig").Error;
const Pos = @import("../sql_parser.zig").Pos;
const Window = @import("window.zig");
const aggregates = @import("../aggregates.zig");
const stats = @import("stats.zig");
const ast = @import("../ast.zig");
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const max_expr_depth = Parser.max_expr_depth;
const max_paren_depth = Parser.max_paren_depth;
const std = @import("std");
const scope = @import("../scope.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const clock_words = @import("../expand.zig").clock_words;

/// One call argument: an expression, or a lambda `x -> body` / `(acc, x) -> body`,
/// which only the JSON array functions accept.
pub fn parseCallArg(self: *Parser) Error!*ast.Expr {
    const n = self.lambdaHead() orelse return self.parseExpr();
    const pos = self.curPos();
    const paren = self.at(.lparen);
    if (paren) _ = self.advance();
    const params = try self.arena.alloc([]const u8, n);
    for (params, 0..) |*pp, k| {
        if (k > 0) _ = self.advance();
        const t = self.advance();
        for (params[0..k]) |prev| {
            if (std.mem.eql(u8, prev, t.text)) return self.fail(.{ .line = t.line, .col = t.col }, "lambda parameter `{s}` is named twice", .{t.text});
        }
        pp.* = t.text;
    }
    if (paren) _ = self.advance();
    _ = self.advance();
    if (self.lambda_n + n > self.lambda_names.len)
        return self.fail(pos, "lambdas nest too deep ({d} parameters in scope at most)", .{self.lambda_names.len});
    for (params) |pp| {
        self.lambda_names[self.lambda_n] = pp;
        self.lambda_n += 1;
    }
    defer self.lambda_n -= n;
    const body = try self.parseExpr();
    return self.mk(.{ .lambda = .{ .params = params, .body = body } });
}

/// The parameter count when the tokens ahead open a lambda (`x ->` or `(a, b) ->`),
/// else null.
pub fn lambdaHead(self: *Parser) ?usize {
    if (self.at(.ident)) return if (self.peekTag() == .arrow) 1 else null;
    if (!self.at(.lparen)) return null;
    var j = self.i + 1;
    var n: usize = 0;
    while (j + 1 < self.toks.len and self.toks[j].tag == .ident) : (j += 2) {
        n += 1;
        switch (self.toks[j + 1].tag) {
            .comma => continue,
            .rparen => return if (j + 2 < self.toks.len and self.toks[j + 2].tag == .arrow) n else null,
            else => return null,
        }
    }
    return null;
}

/// The lambda parameter `name` refers to, innermost first, if any is in scope.
pub fn lambdaParam(self: *Parser, name: []const u8) ?[]const u8 {
    var i = self.lambda_n;
    while (i > 0) {
        i -= 1;
        if (std.mem.eql(u8, self.lambda_names[i], name)) return self.lambda_names[i];
    }
    return null;
}

pub fn parseExpr(self: *Parser) Error!*ast.Expr {
    const pos = self.curPos();
    self.expr_nest += 1;
    defer self.expr_nest -= 1;
    const e = try self.parseBin(0);
    if (deeperThan(e, max_expr_depth))
        return self.fail(pos, "expression nests more than {d} levels deep — a long chain of `+`, `||` or comparisons; split it, or build the value in steps", .{max_expr_depth});
    return e;
}

/// Whether `e` is more than `limit` levels deep, stopping at the limit so the check
/// cannot exhaust the stack itself. Every variant is listed, with no catch-all, so
/// a new kind of node cannot hide a deep tree from it.
pub fn deeperThan(e: *const ast.Expr, limit: usize) bool {
    if (limit == 0) return true;
    const l = limit - 1;
    return switch (e.*) {
        .null_lit, .bool_lit, .int_lit, .float_lit, .dec_lit, .str_lit, .field, .lambda_var => false,
        .binary => |b| deeperThan(b.l, l) or deeperThan(b.r, l),
        .unary => |u| deeperThan(u.e, l),
        .is_null => |n| deeperThan(n.e, l),
        .cast => |c| deeperThan(c.e, l),
        .index => |x| deeperThan(x.e, l) or deeperThan(x.key, l),
        .call => |c| for (c.args) |a| {
            if (deeperThan(a, l)) break true;
        } else false,
        .cond => |c| deeperThan(c.cond, l) or deeperThan(c.then, l) or deeperThan(c.els, l),
        .match => |m| blk: {
            if (m.subject) |s| if (deeperThan(s, l)) break :blk true;
            for (m.arms) |arm| {
                for (arm.pats) |p| if (deeperThan(p, l)) break :blk true;
                if (arm.guard) |g| if (deeperThan(g, l)) break :blk true;
                if (deeperThan(arm.value, l)) break :blk true;
            }
            break :blk false;
        },
        .let_in => |li| deeperThan(li.value, l) or deeperThan(li.body, l),
        .lambda => |la| deeperThan(la.body, l),
    };
}

/// A left-deep run of one AND or OR rebuilt balanced, operands in order: both are
/// associative under three-valued logic, and the depth drops from n to log n.
pub fn balanceChain(self: *Parser, e: *ast.Expr) Error!*ast.Expr {
    if (e.* != .binary) return e;
    const op = e.binary.op;
    if (op != .@"and" and op != .@"or") return e;
    var n: usize = 1;
    var node = e;
    while (node.* == .binary and node.binary.op == op) : (node = node.binary.l) n += 1;
    if (n <= 4) return e;
    const items = try self.arena.alloc(*ast.Expr, n);
    node = e;
    var i = n - 1;
    while (node.* == .binary and node.binary.op == op) : (node = node.binary.l) {
        items[i] = node.binary.r;
        i -= 1;
    }
    items[0] = node;
    return self.buildBalanced(op, items);
}

/// The AND of `items`, balanced so a rewrite that regathers conjuncts keeps the depth
/// at log n; null when there are none.
pub fn andAll(self: *Parser, items: []const *ast.Expr) Error!?*ast.Expr {
    if (items.len == 0) return null;
    return try self.buildBalanced(.@"and", items);
}

pub fn buildBalanced(self: *Parser, op: ast.BinOp, items: []const *ast.Expr) Error!*ast.Expr {
    if (items.len == 1) return items[0];
    const mid = items.len / 2;
    return self.mk(.{ .binary = .{ .op = op, .l = try self.buildBalanced(op, items[0..mid]), .r = try self.buildBalanced(op, items[mid..]) } });
}

/// `LIKE`, `ILIKE`, `IN` and `BETWEEN` bind tighter than comparisons, as in
/// PostgreSQL: `a = b LIKE c` is `a = (b LIKE c)`.
const like_bp = 41;

/// Binding powers, low to high: `or` 10, `and` 20, unary `not` 25, `??` 30, comparisons
/// and `IS` 40, `LIKE IN BETWEEN` 41 (`like_bp`), `|` 42, `^` 44, `&` 46, shifts 48,
/// `+ - ||` 50, `* / %` 60.
pub fn binInfo(self: *Parser) ?BinInfo {
    switch (self.curTag()) {
        .eq, .assign => return .{ .op = .eq, .lbp = 40 },
        .ne => return .{ .op = .ne, .lbp = 40 },
        .lt => return .{ .op = .lt, .lbp = 40 },
        .le => return .{ .op = .le, .lbp = 40 },
        .gt => return .{ .op = .gt, .lbp = 40 },
        .ge => return .{ .op = .ge, .lbp = 40 },
        .bar => return .{ .op = .bit_or, .lbp = 42 },
        .caret => return .{ .op = .bit_xor, .lbp = 44 },
        .amp => return .{ .op = .bit_and, .lbp = 46 },
        .shl => return .{ .op = .shl, .lbp = 48 },
        .shr => return .{ .op = .shr, .lbp = 48 },
        .plus => return .{ .op = .add, .lbp = 50 },
        .minus => return .{ .op = .sub, .lbp = 50 },
        .star => return .{ .op = .mul, .lbp = 60 },
        .slash => return .{ .op = .div, .lbp = 60 },
        .percent => return .{ .op = .mod, .lbp = 60 },
        .ident => {
            if (self.isKw("and")) return .{ .op = .@"and", .lbp = 20 };
            if (self.isKw("or")) return .{ .op = .@"or", .lbp = 10 };
            return null;
        },
        else => return null,
    }
}

/// BETWEEN's bounds parse above AND's binding power, since BETWEEN uses AND as its
/// separator.
pub fn parseBin(self: *Parser, min_bp: u8) Error!*ast.Expr {
    var lhs = try self.parseUnary();
    while (true) {
        if (self.isKw("is") and min_bp < 40) {
            _ = self.advance();
            const negated = self.eatKw("not");
            if (self.eatKw("null")) {
                lhs = try self.mk(.{ .is_null = .{ .e = lhs, .negated = negated, .kind = .is_null } });
            } else if (self.eatKw("empty")) {
                lhs = try self.mk(.{ .is_null = .{ .e = lhs, .negated = negated, .kind = .is_empty } });
            } else if (self.eatKw("distinct")) {
                try self.expectKw("from");
                const rhs = try self.parseBin(40);
                lhs = try self.mk(.{ .binary = .{ .op = if (negated) .not_distinct else .distinct, .l = lhs, .r = rhs } });
            } else {
                return self.fail(self.curPos(), "expected NULL, EMPTY or DISTINCT FROM after IS", .{});
            }
            continue;
        }
        if ((self.isKw("like") or self.isKw("ilike")) and min_bp < like_bp) {
            const name: []const u8 = if (self.isKw("like")) "like" else "ilike";
            _ = self.advance();
            const pat = try self.parseBin(like_bp);
            const args = try self.arena.alloc(*ast.Expr, 2);
            args[0] = lhs;
            args[1] = pat;
            lhs = try self.mk(.{ .call = .{ .name = name, .args = args } });
            continue;
        }
        if (self.isKw("not") and (self.peekKw("like") or self.peekKw("ilike")) and min_bp < like_bp) {
            _ = self.advance();
            const name: []const u8 = if (self.isKw("like")) "like" else "ilike";
            _ = self.advance();
            const pat = try self.parseBin(like_bp);
            const args = try self.arena.alloc(*ast.Expr, 2);
            args[0] = lhs;
            args[1] = pat;
            const call = try self.mk(.{ .call = .{ .name = name, .args = args } });
            lhs = try self.mk(.{ .unary = .{ .op = .not, .e = call } });
            continue;
        }
        if ((self.isKw("in") or (self.isKw("not") and self.peekKw("in"))) and min_bp < like_bp) {
            const negated = self.isKw("not");
            if (negated) _ = self.advance();
            const inpos = self.curPos();
            _ = self.advance();
            _ = try self.expect(.lparen);
            if (self.isKw("select") or self.isKw("with")) {
                if (!self.in_where)
                    return self.fail(inpos, "IN (SELECT ...) is only supported in a WHERE clause", .{});
                const cap = try self.captureSubquery();
                if (cap.refs.len > 0) {
                    if (lhs.* != .field)
                        return self.fail(inpos, "the left side of a correlated IN (SELECT ...) must be a plain column", .{});
                    lhs = try self.correlatedIn(lhs, cap, negated, inpos);
                    continue;
                }
                const pipe = cap.pipe;
                const col = self.firstOutName(pipe.stages) orelse
                    return self.fail(inpos, "the subquery of IN must produce exactly one named column", .{});
                const bname = try self.freshName("__insq{d}");
                try self.let_names.append(bname);
                try self.pending_bindings.append(.{ .binding = .{
                    .name = bname,
                    .pipeline = pipe,
                    .pos = inpos,
                } });
                const sentinel = try self.mk(.{ .bool_lit = true });
                try self.pending_semijoins.append(.{
                    .sentinel = sentinel,
                    .lhs = lhs,
                    .binding = bname,
                    .right_col = col,
                    .negated = negated,
                    .pos = inpos,
                });
                lhs = sentinel;
                continue;
            }
            var alt: ?*ast.Expr = null;
            while (true) {
                const v = try self.parseExpr();
                const cmp = try self.mk(.{ .binary = .{ .op = .eq, .l = lhs, .r = v } });
                alt = if (alt) |acc| try self.mk(.{ .binary = .{ .op = .@"or", .l = acc, .r = cmp } }) else cmp;
                if (!self.eat(.comma)) break;
            }
            _ = try self.expect(.rparen);
            alt = try self.balanceChain(alt.?);
            lhs = if (negated) try self.mk(.{ .unary = .{ .op = .not, .e = alt.? } }) else alt.?;
            continue;
        }
        if ((self.isKw("between") or (self.isKw("not") and self.peekKw("between"))) and min_bp < like_bp) {
            const negated = self.isKw("not");
            if (negated) _ = self.advance();
            _ = self.advance();
            const lo = try self.parseBin(like_bp);
            if (!self.eatKw("and"))
                return self.fail(self.curPos(), "expected `AND` between the bounds of BETWEEN", .{});
            const hi = try self.parseBin(like_bp);
            const ge = try self.mk(.{ .binary = .{ .op = .ge, .l = lhs, .r = lo } });
            const le = try self.mk(.{ .binary = .{ .op = .le, .l = lhs, .r = hi } });
            const both = try self.mk(.{ .binary = .{ .op = .@"and", .l = ge, .r = le } });
            lhs = if (negated) try self.mk(.{ .unary = .{ .op = .not, .e = both } }) else both;
            continue;
        }
        if (self.at(.qq) and min_bp < 30) {
            _ = self.advance();
            const rhs = try self.parseBin(30);
            const args = try self.arena.alloc(*ast.Expr, 2);
            args[0] = lhs;
            args[1] = rhs;
            lhs = try self.mk(.{ .call = .{ .name = "coalesce", .args = args } });
            continue;
        }
        if (self.at(.pipe) and min_bp < 50) {
            _ = self.advance();
            const rhs = try self.parseBin(50);
            const args = try self.arena.alloc(*ast.Expr, 2);
            args[0] = lhs;
            args[1] = rhs;
            lhs = try self.mk(.{ .call = .{ .name = "concat", .args = args } });
            continue;
        }
        const info = self.binInfo() orelse break;
        if (info.lbp <= min_bp) break;
        _ = self.advance();
        const rhs = try self.parseBin(info.lbp);
        lhs = try self.mk(.{ .binary = .{ .op = info.op, .l = lhs, .r = rhs } });
    }
    return self.balanceChain(lhs);
}

pub fn parseUnary(self: *Parser) Error!*ast.Expr {
    if (self.unary_nest >= max_paren_depth)
        return self.fail(self.curPos(), "expression nests more than {d} levels of parentheses, calls or unary operators", .{max_paren_depth});
    self.unary_nest += 1;
    defer self.unary_nest -= 1;
    if (self.eat(.minus)) {
        const e = try self.parseUnary();
        if (e.* == .dec_lit and e.dec_lit.scale == 0 and e.dec_lit.unscaled == -@as(i128, std.math.minInt(i64)))
            return self.mk(.{ .int_lit = std.math.minInt(i64) });
        return self.mk(.{ .unary = .{ .op = .neg, .e = e } });
    }
    if (self.eat(.tilde)) {
        const e = try self.parseUnary();
        return self.mk(.{ .unary = .{ .op = .bit_not, .e = e } });
    }
    if (self.isKw("not") and self.peekKw("exists") and self.i + 2 < self.toks.len and self.toks[self.i + 2].tag == .lparen) {
        const pos = self.curPos();
        _ = self.advance();
        _ = self.advance();
        return self.existsSubquery(true, pos);
    }
    if (self.isKw("not") and !self.peekKw("like") and !self.peekKw("ilike") and !self.peekKw("in")) {
        _ = self.advance();
        const e = try self.parseBin(25);
        return self.mk(.{ .unary = .{ .op = .not, .e = e } });
    }
    var e = try self.parsePrimary();
    while (self.eat(.lbracket)) {
        const key = try self.parseExpr();
        _ = try self.expect(.rbracket);
        e = try self.mk(.{ .index = .{ .e = e, .key = key } });
        while (self.at(.dot) and (self.peekTag() == .ident or self.peekTag() == .qident)) {
            _ = self.advance();
            const name = try self.expectIdent();
            e = try self.mk(.{ .index = .{ .e = e, .key = try self.mk(.{ .str_lit = name }) } });
        }
    }
    return e;
}

/// An integer that fits INT is one; one with a point is an exact DECIMAL, as is an
/// integer past INT's range; one with an exponent is a FLOAT. Kept out of
/// `parsePrimary` so the recursion through it keeps a small frame.
noinline fn numberLiteral(self: *Parser) Error!*ast.Expr {
    const pos = self.curPos();
    const t = self.advance();
    if (std.mem.indexOfAny(u8, t.text, "eE") != null) {
        const v = std.fmt.parseFloat(f64, t.text) catch
            return self.fail(pos, "bad float `{s}`", .{t.text});
        return self.mk(.{ .float_lit = v });
    }
    if (t.tag == .int) if (std.fmt.parseInt(i64, t.text, 10)) |v| return self.mk(.{ .int_lit = v }) else |_| {};
    const d = decimalLiteral(t.text) orelse
        return self.fail(pos, "numeric literal `{s}` has more than 38 digits", .{t.text});
    return self.mk(.{ .dec_lit = d });
}

/// `INTERVAL 30 DAY`, `INTERVAL '30' DAY`, `INTERVAL (n) DAY` or `INTERVAL '30 days'`,
/// as `__interval(n, 'day')`: `lang/expand.zig` makes a date or timestamp plus or
/// minus one a `date_add`, the one place it means anything.
fn parseInterval(self: *Parser) Error!*ast.Expr {
    const pos = self.curPos();
    _ = self.advance();
    const t = self.cur();
    var n: *ast.Expr = undefined;
    var unit: ?[]const u8 = null;
    switch (t.tag) {
        .string => {
            _ = self.advance();
            var it = std.mem.tokenizeAny(u8, t.text, " \t");
            const num = it.next() orelse return self.fail(pos, "INTERVAL '{s}' holds no number", .{t.text});
            const v = std.fmt.parseInt(i64, num, 10) catch return self.fail(pos, "INTERVAL takes a whole number of units, not `{s}`", .{num});
            n = try self.mk(.{ .int_lit = v });
            if (it.next()) |u| {
                if (it.next() != null) return self.fail(pos, "INTERVAL takes one number and one unit, not `{s}`", .{t.text});
                unit = u;
            }
        },
        .lparen => {
            _ = self.advance();
            n = try self.parseExpr();
            _ = try self.expect(.rparen);
        },
        else => n = try numberLiteral(self),
    }
    const u = unit orelse try self.expectIdent();
    const canon = intervalUnit(u) orelse return self.fail(pos, "INTERVAL's unit `{s}` is not year, month, week, day, hour, minute or second", .{u});
    const args = try self.arena.alloc(*ast.Expr, 2);
    args[0] = n;
    args[1] = try self.mk(.{ .str_lit = canon });
    return self.mk(.{ .call = .{ .name = "__interval", .args = args } });
}

/// The type a typed literal's word names, `DATE '2025-12-17'` read as
/// `CAST('2025-12-17' AS DATE)` (DATETIME is a TIMESTAMP), as standard SQL types
/// one; null for any other word.
fn typedLiteralKind(word: []const u8) ?@import("../types.zig").TypeKind {
    if (eqlNoCase(word, "date")) return .date;
    if (eqlNoCase(word, "time")) return .time;
    if (eqlNoCase(word, "timestamp") or eqlNoCase(word, "datetime")) return .timestamp;
    return null;
}

fn intervalUnit(u: []const u8) ?[]const u8 {
    for ([_][]const u8{ "year", "month", "week", "day", "hour", "minute", "second" }) |name| {
        if (std.ascii.eqlIgnoreCase(u, name)) return name;
        if (u.len == name.len + 1 and std.ascii.eqlIgnoreCase(u[0..name.len], name) and (u[name.len] == 's' or u[name.len] == 'S')) return name;
    }
    return null;
}

/// `SUBSTRING(s FROM a [FOR n])` or `SUBSTRING(s, a [, n])`, as a `substring` call,
/// which `lang/expand.zig` makes `substr` unless the script defines its own.
fn parseSubstring(self: *Parser) Error!*ast.Expr {
    const t = self.advance();
    _ = self.advance();
    var args = std.array_list.Managed(*ast.Expr).init(self.arena);
    try args.append(try self.parseExpr());
    if (self.eatKw("from")) {
        try args.append(try self.parseExpr());
        if (self.eatKw("for")) try args.append(try self.parseExpr());
    } else while (self.eat(.comma)) try args.append(try self.parseExpr());
    _ = try self.expect(.rparen);
    const span = ast.Span{ .start = .{ .line = t.line, .col = t.col, .file = t.file }, .end = .{ .line = t.end_line, .col = t.end_col, .file = t.file } };
    return self.mk(.{ .call = .{ .name = "substring", .args = try args.toOwnedSlice(), .span = span } });
}

fn decimalLiteral(text: []const u8) ?ast.Expr.DecLit {
    const d = @import("../../base/decimal.zig").literal(text) orelse return null;
    return .{ .unscaled = d.unscaled, .scale = d.scale };
}

/// An aggregate refuses arguments past its maximum: extras were once dropped, so
/// `SUM(x, id)` answered `SUM(x)`.
pub fn parsePrimary(self: *Parser) Error!*ast.Expr {
    var t = self.cur();
    switch (t.tag) {
        .int, .float => return numberLiteral(self),
        .string => {
            _ = self.advance();
            return self.mk(.{ .str_lit = t.text });
        },
        .dollar_ident => {
            const q = try self.parseDollarPath();
            if (self.tvf) |f| if (q.parts.len == 1) if (f.arg(q.parts[0])) |a| return a;
            return self.mk(.{ .field = q });
        },
        .lparen => {
            if (self.peekKw("select") or self.peekKw("with")) {
                const spos = self.curPos();
                if (self.query_depth == 0)
                    return self.fail(spos, "a scalar subquery is only supported inside a query — bind it first with `LET x = (SELECT ...);`", .{});
                _ = self.advance();
                const cap = try self.captureSubquery();
                if (cap.refs.len > 0) return self.correlatedScalar(cap, spos);
                const pipe = cap.pipe;
                const name = try self.freshName("__scalar{d}");
                try self.pending_bindings.append(.{ .let_const = .{ .name = name, .expr = null, .query = pipe, .pos = spos } });
                var q = try self.singleName(name);
                q.dollar = true;
                return self.mk(.{ .field = q });
            }
            _ = self.advance();
            const e = try self.parseExpr();
            _ = try self.expect(.rparen);
            return e;
        },
        .qident => {
            const q = try self.parseQualNameField();
            try self.noteQual(q, q.span.?.start);
            return self.mk(.{ .field = q });
        },
        .ident => {
            if (eqlNoCase(t.text, "x") and self.i + 1 < self.toks.len) {
                const lit = self.toks[self.i + 1];
                if (lit.tag == .string and lit.line == t.line and lit.col == t.col + 1) {
                    _ = self.advance();
                    _ = self.advance();
                    const args = try self.arena.alloc(*ast.Expr, 1);
                    args[0] = try self.mk(.{ .str_lit = lit.text });
                    return self.mk(.{ .call = .{ .name = "unhex", .args = args } });
                }
            }
            if (self.peekTag() == .string) if (typedLiteralKind(t.text)) |kind| {
                _ = self.advance();
                const lit = self.advance();
                const text = try self.mk(.{ .str_lit = lit.text });
                return self.mk(.{ .cast = .{ .e = text, .ty = .init(kind) } });
            };
            if (eqlNoCase(t.text, "null")) {
                _ = self.advance();
                return self.mk(.null_lit);
            }
            if (eqlNoCase(t.text, "true")) {
                _ = self.advance();
                return self.mk(.{ .bool_lit = true });
            }
            if (eqlNoCase(t.text, "false")) {
                _ = self.advance();
                return self.mk(.{ .bool_lit = false });
            }
            if (self.peekTag() != .dot and self.peekTag() != .lparen) if (try clockWord(self, t.text)) |e| {
                _ = self.advance();
                return e;
            };
            if (eqlNoCase(t.text, "case")) return self.parseCaseExpr();
            if (eqlNoCase(t.text, "exists") and self.peekTag() == .lparen and self.i + 2 < self.toks.len and
                self.toks[self.i + 2].tag == .ident and (eqlNoCase(self.toks[self.i + 2].text, "select") or eqlNoCase(self.toks[self.i + 2].text, "with")))
            {
                _ = self.advance();
                return self.existsSubquery(false, .{ .line = t.line, .col = t.col, .file = t.file });
            }
            if (eqlNoCase(t.text, "search") and self.peekTag() == .lparen) {
                if (self.col_uses) |u| u.opaqueUse(true);
                return self.parseSearch();
            }
            if (eqlNoCase(t.text, "interval") and self.i + 1 < self.toks.len) switch (self.toks[self.i + 1].tag) {
                .string, .int, .float, .lparen => return parseInterval(self),
                else => {},
            };
            if (eqlNoCase(t.text, "substring") and self.peekTag() == .lparen) return parseSubstring(self);
            if (eqlNoCase(t.text, "extract") and self.peekTag() == .lparen) {
                _ = self.advance();
                _ = self.advance();
                const unit = try self.expectColName();
                if (!self.eatKw("from")) _ = try self.expect(.comma);
                const src = try self.parseExpr();
                _ = try self.expect(.rparen);
                const xargs = try self.arena.alloc(*ast.Expr, 2);
                xargs[0] = try self.mk(.{ .str_lit = unit });
                xargs[1] = src;
                return self.mk(.{ .call = .{ .name = "extract", .args = xargs } });
            }
            if ((eqlNoCase(t.text, "cast") or eqlNoCase(t.text, "try_cast")) and self.peekTag() == .lparen) {
                const safe = eqlNoCase(t.text, "try_cast");
                _ = self.advance();
                _ = self.advance();
                const e = try self.parseExpr();
                if (e.* == .field and !e.field.dollar) if (self.col_uses) |u| try u.castUse(self.arena, e.field);
                try self.expectKw("as");
                const ty = try self.parseTypeName();
                _ = try self.expect(.rparen);
                return self.mk(.{ .cast = .{ .e = e, .ty = ty, .safe = safe } });
            }
            if (eqlNoCase(t.text, "identifier") and self.peekTag() == .lparen) {
                if (self.col_uses) |u| u.opaqueUse(true);
                return self.mk(.{ .field = try self.parseColRef() });
            }
            if (eqlNoCase(t.text, "if") and self.peekTag() == .lparen) {
                _ = self.advance();
                _ = self.advance();
                const c = try self.parseExpr();
                _ = try self.expect(.comma);
                const then = try self.parseExpr();
                _ = try self.expect(.comma);
                const els = try self.parseExpr();
                _ = try self.expect(.rparen);
                return self.mk(.{ .cond = .{ .cond = c, .then = then, .els = els } });
            }
            if (eqlNoCase(t.text, "let")) {
                _ = self.advance();
                const name = try self.expectIdent();
                _ = try self.expect(.assign);
                const value = try self.parseBin(like_bp);
                try self.expectKw("in");
                const body = try self.parseExpr();
                return self.mk(.{ .let_in = .{ .name = name, .value = value, .body = body } });
            }
            var lib_fn: ?*const scope.Lib = null;
            if (self.scopes.len > 0 and self.peekTag() == .dot and self.i + 3 < self.toks.len and self.toks[self.i + 2].tag == .ident and self.toks[self.i + 3].tag == .lparen) {
                if (self.libOf(t.text, t.file)) |lib| {
                    lib_fn = lib;
                    _ = self.advance();
                    _ = self.advance();
                    t = self.cur();
                }
            }
            if (self.peekTag() == .lparen) {
                _ = self.advance();
                _ = self.advance();
                var args = std.array_list.Managed(*ast.Expr).init(self.arena);
                var call_distinct = false;
                var nulls: ?bool = null;
                if (!self.at(.rparen)) {
                    call_distinct = self.eatKw("distinct");
                    if (self.at(.star) and self.peekTag() == .rparen) {
                        _ = self.advance();
                    } else {
                        try args.append(try self.parseCallArg());
                        nulls = self.parseNullTreatment();
                        while (self.eat(.comma)) try args.append(try self.parseCallArg());
                    }
                }
                try self.moreNullTreatment(&nulls);
                const tpos: Pos = .{ .line = t.line, .col = t.col, .file = t.file };
                var lower: []const u8 = try std.ascii.allocLowerString(self.arena, t.text);
                lower = if (lib_fn) |lib| try self.libName(lib, .func, lower, tpos) else try self.scopedFn(lower, tpos);
                const packing: ?aggregates.AggFunc = if (aggregates.lookup(lower)) |f| (if (aggregates.spec(f).packs or f == .percentile_cont or f == .percentile_disc) f else null) else null;
                var agg_order: []const Window.OrderExpr = &.{};
                if (packing != null and self.eatKw("order")) {
                    try self.expectKw("by");
                    agg_order = try Window.parseOrderKeys(self);
                }
                _ = try self.expect(.rparen);
                if (packing != null and self.isKw("within")) {
                    _ = self.advance();
                    try self.expectKw("group");
                    _ = try self.expect(.lparen);
                    try self.expectKw("order");
                    try self.expectKw("by");
                    if (agg_order.len > 0) return self.fail(tpos, "`{s}` takes its ORDER BY inside the call or in WITHIN GROUP, not both", .{lower});
                    agg_order = try Window.parseOrderKeys(self);
                    _ = try self.expect(.rparen);
                }
                if (stats.isStat(lower)) {
                    if (nulls != null) return self.fail(tpos, "IGNORE NULLS and RESPECT NULLS do not apply to `{s}`", .{lower});
                    return stats.expand(self, lower, args.items, call_distinct, tpos);
                }
                if (aggregates.lookup(lower)) |f| if (args.items.len > aggregates.spec(f).max_args) {
                    const most = aggregates.spec(f).max_args;
                    if (most == 1) return self.fail(tpos, "`{s}` takes one argument, not {d}", .{ lower, args.items.len });
                    return self.fail(tpos, "`{s}` takes {d} arguments, not {d}", .{ lower, most, args.items.len });
                };
                try self.moreNullTreatment(&nulls);
                var call_args = try args.toOwnedSlice();
                if (packing) |f| {
                    if (self.isKw("over")) return self.fail(tpos, "`{s}` is not available over a window — aggregate in a derived table or CTE and join it back", .{lower});
                    call_args = try Window.packAggArgs(self, f, lower, call_args, agg_order, tpos);
                }
                if (try self.parseFilterClause()) |c| {
                    const f = try self.applyFilter(lower, call_args, c, tpos);
                    lower = f.name;
                    call_args = f.args;
                }
                if (self.isKw("over")) return self.parseWindowCall(lower, call_args, call_distinct, nulls, tpos);
                if (nulls != null)
                    return self.fail(tpos, "IGNORE NULLS and RESPECT NULLS belong to a window function — `{s}(...)` needs OVER (...)", .{lower});
                const name_span = ast.Span{ .start = .{ .line = t.line, .col = t.col, .file = t.file }, .end = .{ .line = t.end_line, .col = t.end_col, .file = t.file } };
                return self.mk(.{ .call = .{ .name = lower, .args = call_args, .distinct = call_distinct, .span = name_span } });
            }
            if (self.peekTag() != .dot) if (self.lambdaParam(t.text)) |name| {
                _ = self.advance();
                return self.mk(.{ .lambda_var = name });
            };
            const q = try self.parseQualNameField();
            try self.noteQual(q, q.span.?.start);
            return self.mk(.{ .field = q });
        },
        else => return self.fail(self.curPos(), "expected an expression, found {s}", .{t.tag.describe()}),
    }
}

/// SQL's clock keywords as PostgreSQL reads them, reserved words and never a
/// column: `current_date` and `current_timestamp` as the builtins `clock_words`
/// names, `current_time` as `CAST(now() AS TIME)`. Null for any other word; a
/// column so named is written quoted (`"current_date"`) or after its table.
fn clockWord(self: *Parser, word: []const u8) Error!?*ast.Expr {
    for (clock_words) |w| if (eqlNoCase(word, w[0])) return try self.mk(.{ .call = .{ .name = w[1], .args = &.{} } });
    if (!eqlNoCase(word, "current_time")) return null;
    const now = try self.mk(.{ .call = .{ .name = "now", .args = &.{} } });
    return try self.mk(.{ .cast = .{ .e = now, .ty = .init(.time) } });
}

/// A column reference in an expression: `a`, `t.col`, `a.b.c` (with `?.`).
pub fn parseQualNameField(self: *Parser) Error!ast.QualName {
    const start = self.curPos();
    return self.qualRest(start, try self.expectIdent(), true);
}

/// A qualified name from its `first` part on: each `.x` or `?.x` after it, taken only
/// when an identifier follows if `checked`; `t.IDENTIFIER(<expr>)` names the column
/// the expression computes, as `IDENTIFIER(<expr>)` alone does.
pub fn qualRest(self: *Parser, start: Pos, first: []const u8, comptime checked: bool) Error!ast.QualName {
    var parts = std.array_list.Managed([]const u8).init(self.arena);
    var safes = std.array_list.Managed(bool).init(self.arena);
    try parts.append(first);
    while ((self.at(.dot) or self.at(.qdot)) and (!checked or self.peekTag() == .ident or self.peekTag() == .qident)) {
        const safe = self.at(.qdot);
        _ = self.advance();
        if (self.isKw("identifier") and self.peekTag() == .lparen) {
            if (self.col_uses) |u| u.opaqueUse(true);
            try parts.append(try self.parseNameSegment());
        } else try parts.append(try self.expectIdent());
        try safes.append(safe);
    }
    var any_safe = false;
    for (safes.items) |s| any_safe = any_safe or s;
    return .{
        .parts = try parts.toOwnedSlice(),
        .safe = if (any_safe) try safes.toOwnedSlice() else &.{},
        .span = self.spanFrom(start),
    };
}

/// CASE expression -> ast.Match (subject + `,` alternation, or guard form).
pub fn parseCaseExpr(self: *Parser) Error!*ast.Expr {
    try self.expectKw("case");
    var subject: ?*ast.Expr = null;
    if (!self.isKw("when")) subject = try self.parseExpr();

    var arms = std.array_list.Managed(ast.MatchArm).init(self.arena);
    while (self.eatKw("when")) {
        const head = try self.parseWhenHead(subject != null);
        const value = try self.parseExpr();
        try arms.append(.{ .pats = head.pats, .guard = head.guard, .value = value, .is_default = false });
    }
    if (self.eatKw("else")) {
        const value = try self.parseExpr();
        try arms.append(.{ .pats = &.{}, .guard = null, .value = value, .is_default = true });
    }
    try self.expectKw("end");
    if (arms.items.len == 0)
        return self.fail(self.curPos(), "CASE needs at least one WHEN arm", .{});
    return self.mk(.{ .match = .{ .subject = subject, .arms = try arms.toOwnedSlice() } });
}

/// A CASE arm's `WHEN … THEN` head: the `,`-separated patterns under a subject, else
/// the guard.
pub fn parseWhenHead(self: *Parser, has_subject: bool) Error!struct { pats: []*ast.Expr, guard: ?*ast.Expr } {
    var pats = std.array_list.Managed(*ast.Expr).init(self.arena);
    var guard: ?*ast.Expr = null;
    if (has_subject) {
        try pats.append(try self.parseExpr());
        while (self.eat(.comma)) try pats.append(try self.parseExpr());
    } else {
        guard = try self.parseExpr();
    }
    try self.expectKw("then");
    return .{ .pats = try pats.toOwnedSlice(), .guard = guard };
}

/// `search(cols, query[, options])`. The columns become string items of a `search_cols` call
/// (`*`; `*@t` for `t.*`; `-name` for each `EXCEPT` name; `=col` or `=t.col` for a
/// listed column) so that no pass reading column references mistakes them for
/// some: the evaluator resolves them against the rows it is given.
pub fn parseSearch(self: *Parser) Error!*ast.Expr {
    const start = self.advance();
    _ = self.advance();
    var items = std.array_list.Managed(*ast.Expr).init(self.arena);
    if (self.at(.lparen)) {
        _ = self.advance();
        while (true) {
            const q = try self.parseQualNameField();
            try items.append(try self.mk(.{ .str_lit = try msgfmt.allocPrint(self.arena, "={s}", .{try std.mem.join(self.arena, ".", q.parts)}) }));
            if (!self.eat(.comma)) break;
        }
        _ = try self.expect(.rparen);
    } else {
        var star = false;
        if (self.at(.star)) {
            _ = self.advance();
            try items.append(try self.mk(.{ .str_lit = "*" }));
            star = true;
        } else if (self.at(.ident) and self.peekTag() == .dot and self.i + 2 < self.toks.len and self.toks[self.i + 2].tag == .star) {
            const rel = self.advance().text;
            _ = self.advance();
            _ = self.advance();
            try items.append(try self.mk(.{ .str_lit = try msgfmt.allocPrint(self.arena, "*@{s}", .{rel}) }));
            star = true;
        } else {
            const q = try self.parseQualNameField();
            try items.append(try self.mk(.{ .str_lit = try msgfmt.allocPrint(self.arena, "={s}", .{try std.mem.join(self.arena, ".", q.parts)}) }));
        }
        if (star and self.eatKw("except")) {
            _ = try self.expect(.lparen);
            while (true) {
                const name = try self.expectColName();
                try items.append(try self.mk(.{ .str_lit = try msgfmt.allocPrint(self.arena, "-{s}", .{name}) }));
                if (!self.eat(.comma)) break;
            }
            _ = try self.expect(.rparen);
        }
    }
    if (!self.eat(.comma))
        return self.fail(self.curPos(), "search takes the columns, then the text: `search(*, 'sp 2026')`, `search(t.*, 'x')`, `search((a, b), 'x')`", .{});
    const query = try self.parseExpr();
    const options: ?*ast.Expr = if (self.eat(.comma)) try self.parseExpr() else null;
    _ = try self.expect(.rparen);
    const args = try self.arena.alloc(*ast.Expr, if (options != null) 3 else 2);
    args[0] = try self.mk(.{ .call = .{ .name = "search_cols", .args = try items.toOwnedSlice() } });
    args[1] = query;
    if (options) |o| args[2] = o;
    const span = ast.Span{ .start = .{ .line = start.line, .col = start.col, .file = start.file }, .end = .{ .line = start.end_line, .col = start.end_col, .file = start.file } };
    return self.mk(.{ .call = .{ .name = "search", .args = args, .span = span } });
}
