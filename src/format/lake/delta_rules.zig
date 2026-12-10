//! The rules a Delta table puts on the rows written to it, which basalt applies as
//! Spark does: its CHECK constraints (`delta.constraints.<name>` in its
//! configuration) and column invariants (`delta.invariants`), each an expression
//! every row must not make false; its generated columns (`delta.generationExpression`),
//! computed from the row where the rows lack them and checked against it where they
//! give one; its identity columns (`delta.identity.*`), numbered from the column's
//! high-water mark by its step where the rows lack them, and given only where it
//! allows that (`allowExplicitInsert`); and its column defaults (`CURRENT_DEFAULT`)
//! where the rows lack the column. The expressions are Spark SQL as the table keeps
//! them, `` `name` `` read as `"name"`; one basalt cannot read refuses the write,
//! naming it, rather than letting a row through unchecked.
//!
//! A row an UPSERT inserts takes them as an appended row does; one it matches keeps
//! what `PARTIAL COLS` keeps of it. The identity columns' new high-water marks go
//! into the commit's `metaData`, so a concurrent writer numbering rows too makes it
//! a conflict rather than a duplicate.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const sql_parser = @import("../../lang/sql_parser.zig");
const column = @import("../../exec/column.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const Value = @import("../../exec/value.zig").Value;
const vec = @import("../../exec/eval/vec.zig");
const cast = @import("../../exec/eval/cast.zig");
const format = @import("../../exec/eval/format.zig");
const join = @import("../../exec/op/join.zig");
const dtypes = @import("delta_types.zig");
const table = @import("table.zig");

const refuse = table.refuse;

pub const Check = struct { name: []const u8, text: []const u8, expr: *ast.Expr };
pub const Gen = struct { col: usize, text: []const u8, expr: *ast.Expr };
pub const Ident = struct { col: usize, start: i64, step: i64, hwm: ?i64 };
pub const Default = struct { col: usize, text: []const u8, value: Value };

pub const Rules = struct {
    checks: []const Check = &.{},
    generated: []const Gen = &.{},
    identity: []const Ident = &.{},
    defaults: []const Default = &.{},

    pub fn any(self: *const Rules) bool {
        return self.checks.len + self.generated.len + self.identity.len + self.defaults.len > 0;
    }
};

/// A column as the rules see it: its name, type, and where the incoming rows hold
/// it (null when they lack it).
pub const ColView = struct { name: []const u8, ty: types.Type, src: ?usize };

/// The rules of a table of schema `fields` and configuration `config`, for a write
/// whose rows hold columns `cols`; null when it has none.
pub fn of(arena: std.mem.Allocator, name: []const u8, config: ?std.json.Value, fields: []const dtypes.Field, cols: []const ColView) !?*Rules {
    var checks = std.array_list.Managed(Check).init(arena);
    var gens = std.array_list.Managed(Gen).init(arena);
    var idents = std.array_list.Managed(Ident).init(arena);
    var defaults = std.array_list.Managed(Default).init(arena);
    if (config) |c| if (c == .object) {
        var it = c.object.iterator();
        while (it.next()) |kv| {
            const k = kv.key_ptr.*;
            if (!std.mem.startsWith(u8, k, "delta.constraints.")) continue;
            const text = if (kv.value_ptr.* == .string) kv.value_ptr.string else return refuse("{s} has CHECK constraint `{s}` that is not text", .{ name, k });
            try checks.append(.{ .name = k["delta.constraints.".len..], .text = text, .expr = try parse(arena, name, "CHECK constraint", text) });
        }
    };
    for (fields) |f| {
        const md = f.metadata orelse continue;
        const at = for (cols, 0..) |c, i| {
            if (std.mem.eql(u8, c.name, f.name)) break i;
        } else continue;
        if (md.get("delta.invariants")) |inv| {
            const text = try invariantText(arena, name, f.name, inv);
            try checks.append(.{ .name = try std.fmt.allocPrint(arena, "invariant of `{s}`", .{f.name}), .text = text, .expr = try parse(arena, name, "invariant", text) });
        }
        if (md.get("delta.generationExpression")) |g| {
            const text = if (g == .string) g.string else return refuse("{s}'s column `{s}` has a generation expression that is not text", .{ name, f.name });
            try gens.append(.{ .col = at, .text = text, .expr = try parse(arena, name, "generation expression", text) });
        }
        if (md.get("delta.identity.start") != null or md.get("delta.identity.step") != null) {
            const step = int(md.get("delta.identity.step")) orelse 1;
            if (step == 0) return refuse("{s}'s identity column `{s}` has a step of 0", .{ name, f.name });
            const explicit = if (md.get("delta.identity.allowExplicitInsert")) |v| v == .bool and v.bool else false;
            if (cols[at].src != null and !explicit)
                return refuse("{s}'s column `{s}` is an identity column GENERATED ALWAYS, which numbers its rows itself; leave it out of the rows", .{ name, f.name });
            try idents.append(.{ .col = at, .start = int(md.get("delta.identity.start")) orelse 1, .step = step, .hwm = int(md.get("delta.identity.highWaterMark")) });
        }
        if (md.get("CURRENT_DEFAULT")) |d| {
            const text = if (d == .string) d.string else return refuse("{s}'s column `{s}` has a default that is not text", .{ name, f.name });
            const e = try parse(arena, name, "default", text);
            const v = vec.constEval(arena, e, &.{}, &.{}) catch return refuse("{s}'s column `{s}` has default `{s}`, which basalt cannot compute before the rows are written", .{ name, f.name, text });
            const typed = if (v == .null) v else cast.castValueTyped(arena, v, cols[at].ty) catch return refuse("{s}'s column `{s}` has default `{s}`, which is not of its type", .{ name, f.name, text });
            try defaults.append(.{ .col = at, .text = text, .value = typed });
        }
    }
    const r = try arena.create(Rules);
    r.* = .{ .checks = checks.items, .generated = gens.items, .identity = idents.items, .defaults = defaults.items };
    return if (r.any()) r else null;
}

fn int(v: ?std.json.Value) ?i64 {
    const x = v orelse return null;
    return switch (x) {
        .integer => |i| i,
        .string => |s| std.fmt.parseInt(i64, s, 10) catch null,
        else => null,
    };
}

/// An invariant's expression text: `{"expression":{"expression":"..."}}`, kept as
/// a JSON string or an object.
fn invariantText(arena: std.mem.Allocator, name: []const u8, col: []const u8, v: std.json.Value) ![]const u8 {
    const o = switch (v) {
        .string => |s| std.json.parseFromSliceLeaky(std.json.Value, arena, s, .{}) catch return refuse("{s}'s column `{s}` has an invariant that is not JSON", .{ name, col }),
        else => v,
    };
    if (o == .object) if (o.object.get("expression")) |e| if (e == .object) if (e.object.get("expression")) |t| if (t == .string) return t.string;
    return refuse("{s}'s column `{s}` has an invariant basalt cannot read", .{ name, col });
}

/// Spark SQL text as basalt reads it: a `` `name` `` (a doubled backtick inside
/// it one) as `"name"`, what is inside quotes as it is.
pub fn sparkText(arena: std.mem.Allocator, text: []const u8) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    var i: usize = 0;
    while (i < text.len) : (i += 1) {
        const ch = text[i];
        if (ch == '\'') {
            const end = closing(text, i, '\'');
            try out.appendSlice(text[i..end]);
            i = end - 1;
            continue;
        }
        if (ch != '`') {
            try out.append(ch);
            continue;
        }
        try out.append('"');
        i += 1;
        while (i < text.len) : (i += 1) {
            if (text[i] == '`') {
                if (i + 1 < text.len and text[i + 1] == '`') {
                    try out.append('`');
                    i += 1;
                    continue;
                }
                break;
            }
            if (text[i] == '"') try out.append('"');
            try out.append(text[i]);
        }
        try out.append('"');
    }
    return out.items;
}

/// Where the quoted text starting at `start` ends, past its closing quote; a
/// doubled quote and a backslash-escaped one stay inside.
fn closing(text: []const u8, start: usize, q: u8) usize {
    var i = start + 1;
    while (i < text.len) : (i += 1) {
        if (text[i] == '\\') {
            i += 1;
            continue;
        }
        if (text[i] == q) {
            if (i + 1 < text.len and text[i + 1] == q) {
                i += 1;
                continue;
            }
            return i + 1;
        }
    }
    return text.len;
}

fn parse(arena: std.mem.Allocator, name: []const u8, what: []const u8, text: []const u8) !*ast.Expr {
    var d: sql_parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    return sql_parser.parseExprStr(arena, try sparkText(arena, text), &d) catch
        refuse("{s} has {s} `{s}`, which basalt cannot read ({s}), so it does not write the table", .{ name, what, text, d.msg });
}

/// Applies the rules to rows `b`: the columns `cols` says where to find, those the
/// rows lack built (in every row; or, `fill` set, only where a row holds NULL, as an
/// UPSERT's matched rows keep theirs), checked and returned in `cols`' order;
/// `next` the identity columns' counters, advanced.
pub fn apply(arena: std.mem.Allocator, r: *const Rules, name: []const u8, cols: []const ColView, fill: []const bool, b: Batch, next: []?i64) ![]column.Column {
    const out = try arena.alloc(column.Column, cols.len);
    const fields = try arena.alloc(types.Schema.Field, cols.len);
    for (cols, out, fields) |c, *o, *f| {
        o.* = if (c.src) |k| b.columns[k] else try join.nullColumn(arena, c.ty, b.len);
        f.* = .{ .name = c.name, .ty = c.ty.asNullable() };
    }
    const schema = try arena.create(types.Schema);
    schema.* = .{ .fields = fields };
    const view = Batch{ .schema = schema, .columns = out, .len = b.len };
    for (r.identity, 0..) |id, i| {
        if (!wanted(fill, cols, id.col)) continue;
        out[id.col] = try filled(arena, cols[id.col].ty, out[id.col], cols[id.col].src == null, struct {
            n: *?i64,
            it: Ident,
            fn value(self: @This()) Value {
                const at = if (self.n.*) |v| v + self.it.step else self.it.start;
                self.n.* = at;
                return .{ .int = at };
            }
        }{ .n = &next[i], .it = id });
    }
    for (r.defaults) |d| {
        if (!wanted(fill, cols, d.col)) continue;
        out[d.col] = try filled(arena, cols[d.col].ty, out[d.col], cols[d.col].src == null, struct {
            v: Value,
            fn value(self: @This()) Value {
                return self.v;
            }
        }{ .v = d.value });
    }
    for (r.generated) |g| {
        const c = cols[g.col];
        const got = vec.evalColumn(arena, g.expr, view, c.ty) catch |e| {
            if (e == error.OutOfMemory) return e;
            return refuse("{s}'s column `{s}` is generated as `{s}`, which basalt could not compute for the rows ({s})", .{ name, c.name, g.text, @errorName(e) });
        };
        var bd = try column.Builder.initCapacity(arena, c.ty.asNullable(), b.len);
        for (0..b.len) |row| {
            const v = got.getValue(row);
            const want = if (v == .null) v else cast.castValueTyped(arena, v, c.ty) catch return refuse("{s}'s column `{s}` is generated as `{s}`, whose value is not of its type", .{ name, c.name, g.text });
            if (c.src != null and !fill[g.col]) {
                const have = out[g.col].getValue(row);
                if (!same(have, want)) return refuse("{s}'s column `{s}` is generated as `{s}`, which is {s} for a row the write gives {s}; leave the column out of the rows to have it computed", .{ name, c.name, g.text, try format.valueToString(arena, want), try format.valueToString(arena, have) });
            }
            try bd.append(want);
        }
        out[g.col] = try bd.finish();
    }
    const bool_ty = types.Type.init(.bool).asNullable();
    for (r.checks) |ck| {
        const got = vec.evalColumn(arena, ck.expr, view, bool_ty) catch |e| {
            if (e == error.OutOfMemory) return e;
            return refuse("{s}'s CHECK constraint `{s}` (`{s}`) could not be computed for the rows ({s})", .{ name, ck.name, ck.text, @errorName(e) });
        };
        for (0..b.len) |row| {
            const v = got.getValue(row);
            if (v == .bool and !v.bool) return refuse("a row breaks {s}'s CHECK constraint `{s}` (`{s}`){s}", .{ name, ck.name, ck.text, try rowText(arena, cols, out, row) });
        }
    }
    return out;
}

/// Whether column `k` is to be filled: the rows lack it, or hold it only where an
/// UPSERT's rows gave it.
fn wanted(fill: []const bool, cols: []const ColView, k: usize) bool {
    return fill[k] or cols[k].src == null;
}

/// Column `have` (of type `ty`) with `gen`'s values: in every row when `all` or it
/// is wholly absent, else in its NULL rows only.
fn filled(arena: std.mem.Allocator, ty: types.Type, have: column.Column, all: bool, gen: anytype) !column.Column {
    var bd = try column.Builder.initCapacity(arena, ty.asNullable(), have.len);
    for (0..have.len) |row| {
        const v = have.getValue(row);
        try bd.append(if (!all and v != .null) v else gen.value());
    }
    return bd.finish();
}

fn same(a: Value, b: Value) bool {
    if (a == .null or b == .null) return a == .null and b == .null;
    return @import("../../exec/eval/support.zig").compareValues(a, b) == .eq;
}

/// ` (a = 1, b = 'x')`: a failing row's first columns, for the message.
fn rowText(arena: std.mem.Allocator, cols: []const ColView, out: []const column.Column, row: usize) ![]const u8 {
    var w = std.Io.Writer.Allocating.init(arena);
    try w.writer.writeAll(" for the row (");
    for (cols[0..@min(cols.len, 6)], 0..) |c, i| {
        if (i > 0) try w.writer.writeAll(", ");
        try w.writer.print("{s} = {s}", .{ c.name, try format.valueToString(arena, out[i].getValue(row)) });
    }
    if (cols.len > 6) try w.writer.writeAll(", …");
    try w.writer.writeByte(')');
    return w.written();
}

test "delta_rules: Spark's backtick names read as basalt's quoted names, quoted text left alone" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("\"a b\" > 0 AND x = '`no`'", try sparkText(a, "`a b` > 0 AND x = '`no`'"));
    try std.testing.expectEqualStrings("\"a`b\" IS NOT NULL", try sparkText(a, "`a``b` IS NOT NULL"));
}
