//! `FROM a, b RIGHT JOIN c ON b.y = c.z`: a comma binds looser than a JOIN, so the RIGHT
//! JOIN is of `b` and `c` alone and `a` is paired with each row of it. The stages join
//! from left to right, which gives any other join the same rows, but would have a RIGHT
//! or FULL one keep `c`'s unmatched rows once, beside no row of `a`, and not once for
//! each. Such a list is read with that part first (`Turn`), as `FROM b RIGHT JOIN c ON b.y
//! = c.z CROSS JOIN a`, which is the same.
//!
//! What tells the two orders apart is the order of the columns and the names a clash gives
//! them (`v`, `v_r`, `v_r2`). A `*` is written out as each table's own, `a.*, b.*, c.*`, in
//! the order of the list (`star`), and what else goes by either is refused. The name of a
//! clash is one no query can write (`ast.Join.clashMark`), so a read of `v_r` is an unknown
//! column and never another table's. `star` also puts the columns a USING merged in a part
//! past the first at the head of that part, where SQL has them, as the join puts them first
//! of all.
//!
//! A list of two such parts has no order that is right for both, and is refused. So is a
//! USING after two tables of a part past the first, on a column a table before the comma
//! has as well: which of the two has it the parser cannot tell, and the merged column would
//! go by the name of that other table's.

const std = @import("std");
const Parser = @import("../sql_parser.zig").Parser;
const AliasSet = @import("../sql_parser.zig").AliasSet;
const Error = @import("../sql_parser.zig").Error;
const Token = @import("../sql_parser.zig").Token;
const eqlNoCase = @import("../sql_parser.zig").eqlNoCase;
const table_builtins = @import("../table_builtins.zig");
const ast = @import("../ast.zig");

/// The words that open a join after a read, `JOIN` alone an inner one.
pub const join_words = std.StaticStringMapWithEql(ast.JoinKind, std.static_string_map.eqlAsciiIgnoreCase).initComptime(.{
    .{ "inner", .inner }, .{ "left", .left },   .{ "right", .right }, .{ "full", .full },  .{ "semi", .semi },
    .{ "anti", .anti },   .{ "cross", .cross }, .{ "asof", .asof },   .{ "join", .inner },
});

/// The words that end a FROM at its own depth.
const after_from = [_][]const u8{
    "where", "group",  "having",    "order",  "limit",   "offset", "fetch",
    "union", "except", "intersect", "window", "qualify", "select", "paginate",
    "retry",
};

/// Sources read only as the first of a FROM.
const only_first = [_][]const u8{ "stdin", "each", "http" };

/// Sources that read the tables before them.
const only_later = [_][]const u8{ "unnest", "lateral" };

/// What the FROM table is called when nothing in the query calls it.
pub const nameless = "\x00from";

/// The refusal of a list form that goes by the names or places of a joined row, over a list
/// read out of order.
pub const no_order = "{s} goes by the order and names of the joined columns, which a comma list with a {s} past its first comma does not keep — list the columns, or put it in a subquery: `SELECT ... FROM (SELECT * FROM ...) q`";

/// Where the parser is in a comma list read out of order. A place yet to come is kept by
/// the tokens from it to the end, as reading a source may put tokens in ahead of it.
pub const Turn = struct {
    /// The first token of the list, and of the part read first.
    list: usize,
    part: usize,
    at: enum { part, before, after } = .part,
    part_left: usize = 0,
    rest_left: usize = 0,
    /// The stages of the tables written before that part.
    from: usize = 0,
    to: usize = 0,
    /// The qualified names read ahead of the list, up to the end of the part and up to the
    /// end of the tables before it.
    quals: usize,
    part_quals: usize = 0,
    lead_quals: usize = 0,
    /// The part's tables, the first of `AliasSet.names`.
    tables: usize = 0,

    /// Moves the parser on at the end of a source or a join, `stages` and `quals` made so
    /// far: past the part to the list's start, true as a comma stands for the turn, and
    /// past the last table before the part to what follows it.
    pub fn step(self: *Turn, p: *Parser, stages: usize, quals: usize, aliases: *const AliasSet) bool {
        switch (self.at) {
            .part => {
                if (!p.at(.comma) and p.cur().tag == .ident and (join_words.has(p.cur().text) or p.isKw("natural"))) return false;
                self.part_left = p.toks.len - self.part;
                self.rest_left = p.toks.len - p.i;
                self.from = stages;
                self.part_quals = quals;
                self.tables = aliases.n;
                self.at = .before;
                p.i = self.list;
                return true;
            },
            .before => if (p.at(.comma) and p.toks.len - p.i - 1 == self.part_left) {
                self.to = stages;
                self.lead_quals = quals;
                self.at = .after;
                p.i = p.toks.len - self.rest_left;
            },
            .after => {},
        }
        return false;
    }

    /// The first of `refs`, the qualified names read so far, that an ON on one side of the
    /// comma before the part reads of a table on the other; null when none does.
    pub fn stranger(self: Turn, refs: []const Parser.QualRef, aliases: *const AliasSet) ?Parser.QualRef {
        if (self.at != .after) return null;
        for (refs[self.quals..self.lead_quals], self.quals..) |r, i| {
            const name = r.q.parts[0];
            const own = ast.nameIn(aliases.names[0..self.tables], name) or !ast.nameIn(aliases.names[0..aliases.n], name);
            if (aliases.knows(name) and own != (i < self.part_quals)) return r;
        }
        return null;
    }
};

/// A key a USING of a part past the first merged, last USING first, and the place among the
/// FROM's tables (`AliasSet.names`) of the first of that part, whose columns it leads.
/// `owner`: the table of the part whose own column it is, empty for a column of its own.
pub const Merged = struct { at: usize, key: []const u8, owner: []const u8 = "" };

/// A part of a comma list past the first, whose tables are those of `aliases` from `at` on:
/// `merged` holds the keys each USING of the list merged so far, `stages` what the part made.
pub const Part = struct {
    aliases: *const AliasSet,
    merged: *std.array_list.Managed(Merged),
    at: usize,
    stages: []const ast.Stage,

    /// The table that has `key`, a USING's, on its left, the joined table being the part's
    /// last: the part's only other one, or the one a USING before told. Empty when neither
    /// tells it.
    pub fn owner(self: Part, key: []const u8) []const u8 {
        for (self.merged.items) |m| if (m.at == self.at and std.mem.eql(u8, m.key, key)) return m.owner;
        const alone = self.stages.len == 1 and self.stages[0].node == .join;
        return if (alone) self.aliases.names[self.at] else "";
    }

    /// The names the part's columns ahead of its last table carry as `rel`: those of its
    /// tables, and an empty one for an UNNEST's (`Join.near`).
    pub fn near(self: Part, p: *Parser) Error![]const []const u8 {
        const bare = for (self.stages) |st| {
            if (st.node == .explode or st.node == .lookup) break true;
        } else false;
        return std.mem.concat(p.arena, []const u8, &.{ self.aliases.names[self.at .. self.aliases.n - 1], if (bare) &.{""} else &.{} });
    }

    /// `near`, for the left column of a USING on `key`: an empty name for one merged
    /// before too.
    pub fn sides(self: Part, p: *Parser, key: []const u8) Error![]const []const u8 {
        const bare = for (self.merged.items) |m| {
            if (m.at == self.at and std.mem.eql(u8, m.key, key)) break true;
        } else false;
        return std.mem.concat(p.arena, []const u8, &.{ try self.near(p), if (bare) &.{""} else &.{} });
    }

    /// Notes `keys` as merged, each of its table in `of`.
    pub fn merge(self: Part, keys: []const []const u8, of: []const []const u8) Error!void {
        for (keys, of, 0..) |k, o, i| {
            for (self.merged.items, 0..) |m, at| if (m.at == self.at and std.mem.eql(u8, m.key, k)) {
                _ = self.merged.orderedRemove(at);
                break;
            };
            try self.merged.insert(i, .{ .at = self.at, .key = k, .owner = o });
        }
    }
};

/// What a `*` lists: every column in the place and, with its clashes marked, under the name
/// it has with the tables joined as written, but the `hidden` ones. Null when an UNNEST or a
/// lookup gave columns no name of a table tells.
pub fn star(p: *Parser, turned: ?Turn, merged: []const Merged, stages: []const ast.Stage, aliases: *const AliasSet, hidden: []const []const u8) Error!?[]const ast.SelectItem {
    for (stages) |st| if (st.node == .explode or st.node == .lookup) return null;
    var lead = std.array_list.Managed([]const u8).init(p.arena);
    if (turned) |t| for (stages[t.from..t.to]) |st| {
        if (st.node == .join) try lead.append(st.node.join.alias);
    };
    var apart = std.array_list.Managed([]const u8).init(p.arena);
    try apart.appendSlice(hidden);
    for (merged) |m| if (m.owner.len == 0) try apart.append(m.key);
    var items = std.array_list.Managed(ast.SelectItem).init(p.arena);
    for (lead.items) |name| try table(p, &items, merged, aliases, name, hidden);
    try items.append(.{ .star_of = .{ .rights = try aliases.rights(p.arena), .drop = apart.items, .marks = true, .as = aliases.head() } });
    for (aliases.names[0..aliases.n], aliases.kinds[0..aliases.n]) |name, kind| {
        if (kind != .left and !ast.nameIn(lead.items, name)) try table(p, &items, merged, aliases, name, hidden);
    }
    return try items.toOwnedSlice();
}

/// The columns of join side `name`, after the keys merged in the part it begins.
fn table(p: *Parser, items: *std.array_list.Managed(ast.SelectItem), merged: []const Merged, aliases: *const AliasSet, name: []const u8, hidden: []const []const u8) Error!void {
    var given = std.array_list.Managed([]const u8).init(p.arena);
    for (merged) |m| {
        if (std.mem.eql(u8, m.owner, name)) try given.append(m.key);
        if (!std.mem.eql(u8, aliases.names[m.at], name)) continue;
        try items.append(if (m.owner.len == 0)
            .{ .field = try p.singleName(m.key) }
        else
            .{ .star_of = .{ .rel = m.owner, .only = try p.arena.dupe([]const u8, &.{m.key}), .marks = true } });
    }
    try items.append(.{ .star_of = .{ .rel = name, .drop = hidden, .less = given.items, .marks = true } });
}

/// The turn a FROM list at the parser's token needs, which moves the parser to the part to
/// read first; null for a list its joins read right as they stand, and for one that has no
/// such order, which the first RIGHT or FULL JOIN after a comma then refuses.
pub fn turn(p: *Parser, quals: usize) ?Turn {
    const list = p.i;
    var depth: usize = 0;
    var start = list;
    var part: ?usize = null;
    for (p.toks[list..], list..) |t, i| switch (t.tag) {
        .lparen, .lbracket, .lbrace => depth += 1,
        .rparen, .rbracket, .rbrace => {
            if (depth == 0) break;
            depth -= 1;
        },
        .semi, .eof => break,
        .comma => if (depth == 0) {
            start = i + 1;
        },
        .ident => {
            if (depth > 0 or qualified(p.toks, i)) continue;
            if (isIn(t.text, &after_from)) break;
            if (isIn(t.text, &.{ "pivot", "unpivot" })) return null;
            if (!isIn(t.text, &.{ "right", "full" }) or !wordAt(p.toks, i + 1, &.{ "join", "outer" })) continue;
            if (i == start or !ends(p.toks[i - 1])) continue;
            part = start;
        },
        else => {},
    };
    const at = part orelse return null;
    if (at == list or wordAt(p.toks, list, &only_first) or wordAt(p.toks, at, &only_later)) return null;
    if (p.toks[list].tag == .ident and p.toks[list + 1].tag == .lparen and table_builtins.lookup(p.toks[list].text) != null) return null;
    p.i = at;
    return .{ .list = list, .part = at, .quals = quals };
}

/// Whether the tokens from `from` to `to`, or to the end of their SELECT, call `search`
/// outside a subquery: it finds columns by their names and places in the joined row.
pub fn searches(toks: []const Token, from: usize, to: usize) bool {
    var depth: usize = 0;
    var query: ?usize = null;
    for (toks[from..to], from..) |t, i| switch (t.tag) {
        .lparen => {
            depth += 1;
            if (query == null and wordAt(toks, i + 1, &.{ "select", "with", "values" })) query = depth;
        },
        .rparen => {
            if (depth == 0) return false;
            if (query == depth) query = null;
            depth -= 1;
        },
        .semi, .eof => return false,
        .ident => if (query == null and !qualified(toks, i)) {
            if (depth == 0 and isIn(t.text, &.{ "union", "intersect", "except" })) return false;
            if (eqlNoCase(t.text, "search") and toks[i + 1].tag == .lparen) return true;
        },
        else => {},
    };
    return false;
}

/// Whether a table or a condition may end at `t`, so that a RIGHT or FULL after it opens a
/// join and is no name.
fn ends(t: Token) bool {
    return switch (t.tag) {
        .ident => !isIn(t.text, &.{ "join", "on", "and", "or", "not" }),
        .qident, .string, .int, .float, .rparen, .rbracket, .dollar_ident => true,
        else => false,
    };
}

/// Whether the name at `i` is a part of a longer one.
fn qualified(toks: []const Token, i: usize) bool {
    return i > 0 and (toks[i - 1].tag == .dot or toks[i - 1].tag == .qdot);
}

fn wordAt(toks: []const Token, i: usize, words: []const []const u8) bool {
    return i < toks.len and toks[i].tag == .ident and isIn(toks[i].text, words);
}

fn isIn(text: []const u8, words: []const []const u8) bool {
    for (words) |w| if (eqlNoCase(text, w)) return true;
    return false;
}
