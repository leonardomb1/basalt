//! A WHERE conjunct over one dictionary-coded string column, tested once per
//! dictionary entry rather than once per row. The entries the batch's codes reach
//! and the filter has not tested yet are laid out as a column of their own, the
//! ordinary evaluator runs the conjunct over it, and each row takes its code's
//! answer; a null row takes the conjunct's answer over NULL. The shapes taken
//! (`testedColumn`) read one column against constants and cannot fail on a value:
//! a comparison with a string or NULL, LIKE and ILIKE with a literal pattern, IS
//! [NOT] NULL, and NOT, AND and OR over them, which IN, NOT IN and BETWEEN are.
//!
//! A filter keeps the answers per conjunct (`Memo`) while its batches carry the
//! same dictionary (`Column.Dict.id`), so a row group's entries are tested once
//! however its rows are sliced. A column without a dictionary (a chunk with PLAIN
//! pages), or a conjunct the evaluator fails on over the entries, is left to the
//! row path. A Parquet read hands such a column on as codes alone
//! (`Column.codes_only`, `plan.codesOnlyColumns`), and the filter spells out only
//! the rows it keeps, so the strings of the rows it drops are never written.

const Batch = @import("../batch.zig").Batch;
const ast = @import("../../lang/ast.zig");
const column = @import("../column.zig");
const eval = @import("../eval.zig");
const fieldIndex = @import("../eval/support.zig").fieldIndex;
const std = @import("std");
const types = @import("../../lang/types.zig");

const Column = column.Column;

/// An entry's answer: not tested yet, false, true, NULL, or met in this batch and
/// about to be tested.
const unknown: u8 = 0;
const no: u8 = 1;
const yes: u8 = 2;
const nul: u8 = 3;
const pending: u8 = 4;

/// The column conjunct `e` reads when it is a shape tested per entry; null for any
/// other, which may read more columns or fail on a value.
pub fn testedColumn(e: *const ast.Expr) ?ast.QualName {
    return shapeOf(e, false);
}

/// `testedColumn` before a plan binds its parameters: a `$name` stands where a
/// constant may.
pub fn plannedColumn(e: *const ast.Expr) ?ast.QualName {
    return shapeOf(e, true);
}

fn shapeOf(e: *const ast.Expr, params: bool) ?ast.QualName {
    var q: ?ast.QualName = null;
    return if (walk(e, params, &q)) q else null;
}

fn walk(e: *const ast.Expr, params: bool, q: *?ast.QualName) bool {
    return switch (e.*) {
        .binary => |b| switch (b.op) {
            .@"and", .@"or" => walk(b.l, params, q) and walk(b.r, params, q),
            .eq, .ne, .lt, .le, .gt, .ge => if (constant(b.r, params)) same(b.l, q) else constant(b.l, params) and same(b.r, q),
            else => false,
        },
        .unary => |u| u.op == .not and walk(u.e, params, q),
        .is_null => |n| n.kind == .is_null and same(n.e, q),
        .call => |c| c.args.len == 2 and (std.mem.eql(u8, c.name, "like") or std.mem.eql(u8, c.name, "ilike")) and
            constant(c.args[1], params) and same(c.args[0], q),
        else => false,
    };
}

fn constant(e: *const ast.Expr, params: bool) bool {
    return switch (e.*) {
        .str_lit, .null_lit => true,
        .field => |f| params and f.dollar,
        else => false,
    };
}

fn same(e: *const ast.Expr, q: *?ast.QualName) bool {
    if (e.* != .field or e.field.dollar) return false;
    if (q.*) |p| return p.eql(e.field);
    q.* = e.field;
    return true;
}

/// A filter's answers, a slot per conjunct, and what `EXPLAIN ANALYZE` counts of
/// the path: the rows each conjunct answered from entries, summed, and the entries
/// tested.
pub const Memo = struct {
    slots: []Slot = &.{},
    rows: u64 = 0,
    entries: u64 = 0,
};

/// One conjunct's answers for the dictionary `id` names (`len` entries), whether
/// any of them is NULL, and its answer over NULL, which no dictionary changes.
pub const Slot = struct {
    id: u64 = 0,
    len: usize = 0,
    states: []u8 = &.{},
    null_answers: bool = false,
    on_null: u8 = unknown,

    /// The answers for `d`, those of the dictionary before cleared when `d` is
    /// another (`fresh`), room grown in `alloc`.
    fn statesFor(s: *Slot, alloc: std.mem.Allocator, d: *const Column.Dict) !struct { states: []u8, fresh: bool } {
        if (d.id != 0 and s.id == d.id and s.len == d.values.len) return .{ .states = s.states[0..s.len], .fresh = false };
        if (s.states.len < d.values.len) s.states = try alloc.alloc(u8, @max(d.values.len, s.states.len * 2));
        @memset(s.states[0..d.values.len], unknown);
        s.id = d.id;
        s.len = d.values.len;
        s.null_answers = false;
        return .{ .states = s.states[0..s.len], .fresh = true };
    }

    fn fail(s: *Slot) ?Column {
        s.id = 0;
        s.len = 0;
        return null;
    }

    /// The answers `res` gives entries `at`, or every entry in order.
    fn note(s: *Slot, states: []u8, at: ?[]const u32, res: Column) void {
        for (0..res.len) |j| {
            const a = answer(res, j);
            states[if (at) |x| x[j] else j] = a;
            s.null_answers = s.null_answers or a == nul;
        }
    }
};

/// Conjunct `ci` of `n`, `e`, over `cur` as a bool column, tested per entry of the
/// dictionary of the column it reads; null when it is no shape `testedColumn`
/// takes, that column has no dictionary, or the evaluator fails over the entries.
/// With `memo` its answers are kept, in `back`, for the batches after; without one
/// (a filter threads share) each batch's entries are tested afresh.
pub fn tested(scratch: std.mem.Allocator, e: *const ast.Expr, cur: Batch, memo: ?*Memo, back: std.mem.Allocator, ci: usize, n: usize) !?Column {
    const q = testedColumn(e) orelse return null;
    const k = fieldIndex(cur.schema.*, q) orelse return null;
    const col = cur.columns[k];
    const d = col.dict orelse return null;
    if (col.data != .bytes or (col.ty.kind != .string and col.ty.kind != .bytes)) return null;
    if (d.values.len == 0 or d.codes.len < cur.len) return null;
    var fresh: Slot = .{};
    var s: *Slot = &fresh;
    var alloc = scratch;
    if (memo) |m| if (d.id != 0) {
        if (m.slots.len != n) {
            m.slots = try back.alloc(Slot, n);
            @memset(m.slots, .{});
        }
        s = &m.slots[ci];
        alloc = back;
    };
    const got = try s.statesFor(alloc, d);
    const states = got.states;
    const codes = d.codes[0..cur.len];
    var tested_n: usize = 0;
    const whole = if (got.fresh and (s != &fresh or d.values.len <= cur.len)) try inPlace(scratch, col.ty, d) else null;
    if (whole) |all| {
        const res = (try over(scratch, e, cur, k, all)) orelse return s.fail();
        s.note(states, null, res);
        tested_n = all.len;
    } else {
        var todo = std.array_list.Managed(u32).init(scratch);
        for (codes) |c| if (states[c] == unknown) {
            states[c] = pending;
            try todo.append(c);
        };
        if (todo.items.len > 0) {
            const res = (try over(scratch, e, cur, k, try entries(scratch, col.ty, d, todo.items))) orelse return s.fail();
            s.note(states, todo.items, res);
        }
        tested_n = todo.items.len;
    }
    const nulls = !col.validity.allSet(cur.len);
    if (nulls and s.on_null == unknown) {
        const res = (try over(scratch, e, cur, k, try nullEntry(scratch, col.ty))) orelse return null;
        s.on_null = answer(res, 0);
    }
    if (memo) |m| {
        m.rows += cur.len;
        m.entries += tested_n;
    }
    return try gather(scratch, col, codes, states, nulls or s.null_answers, s.on_null);
}

/// Each row's answer, its code's or, when null, `on_null`; a NULL answer a null
/// slot. `mixed` says whether any row may take NULL, else validity is not read.
fn gather(scratch: std.mem.Allocator, col: Column, codes: []const u32, states: []const u8, mixed: bool, on_null: u8) !Column {
    const n = codes.len;
    const out = try scratch.alloc(bool, n);
    var bm = try column.Bitmap.initFull(scratch, n);
    var any = false;
    if (!mixed) {
        for (out, codes) |*o, c| o.* = states[c] == yes;
    } else for (out, codes, 0..) |*o, c, r| {
        const a = if (col.validity.get(r)) states[c] else on_null;
        o.* = a == yes;
        if (a == nul) {
            bm.setValid(r, false);
            any = true;
        }
    }
    return .{ .ty = types.Type.init(.bool).withNull(any), .len = n, .validity = bm, .data = .{ .b = out } };
}

fn answer(res: Column, j: usize) u8 {
    if (!res.validity.get(j)) return nul;
    return if (res.data.b[j]) yes else no;
}

/// `e` over `cur` with its column `k` replaced by `vals`, one row per value: the
/// conjunct reads no other column, so the rest stand as they are. Null when the
/// evaluator fails or answers anything but a bool a row.
fn over(scratch: std.mem.Allocator, e: *const ast.Expr, cur: Batch, k: usize, vals: Column) !?Column {
    const cols = try scratch.dupe(Column, cur.columns);
    cols[k] = vals;
    const res = eval.evalColumn(scratch, e, .{ .schema = cur.schema, .columns = cols, .len = vals.len }, types.Type.init(.bool)) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => {
            _ = eval.takeFailure(err);
            return null;
        },
    };
    if (res.data != .b or res.len != vals.len) return null;
    return res;
}

/// Entries `idx` of `d` end to end as a column of type `ty`, every row present.
fn entries(scratch: std.mem.Allocator, ty: types.Type, d: *const Column.Dict, idx: []const u32) !Column {
    var total: usize = 0;
    for (idx) |c| total += d.values[c].len;
    const values = try scratch.alloc(u8, try column.checkSpan(total));
    const offsets = try scratch.alloc(i32, idx.len + 1);
    offsets[0] = 0;
    var w: usize = 0;
    for (idx, offsets[1..]) |c, *o| {
        const v = d.values[c];
        @memcpy(values[w..][0..v.len], v);
        w += v.len;
        o.* = @intCast(w);
    }
    return .{ .ty = ty, .len = idx.len, .validity = try column.Bitmap.initFull(scratch, idx.len), .data = .{ .bytes = .{ .offsets = offsets, .values = values } } };
}

/// Every entry of `d` as a column of type `ty` over the entries' own bytes, when
/// they lie end to end as a dictionary page decodes them; null otherwise, the entries
/// then copied (`entries`). The evaluator only reads a column it is given.
fn inPlace(scratch: std.mem.Allocator, ty: types.Type, d: *const Column.Dict) !?Column {
    const vals = d.values;
    const base = vals[0].ptr;
    const offsets = try scratch.alloc(i32, vals.len + 1);
    offsets[0] = 0;
    var at: usize = 0;
    for (vals, offsets[1..]) |v, *o| {
        if (v.len > 0 and v.ptr != base + at) return null;
        at += v.len;
        o.* = std.math.cast(i32, at) orelse return null;
    }
    return .{ .ty = ty, .len = vals.len, .validity = try column.Bitmap.initFull(scratch, vals.len), .data = .{ .bytes = .{ .offsets = offsets, .values = @constCast(base[0..at]) } } };
}

/// A column of one null row of type `ty`.
fn nullEntry(scratch: std.mem.Allocator, ty: types.Type) !Column {
    const bits = try scratch.alloc(u8, 1);
    bits[0] = 0;
    const offsets = try scratch.alloc(i32, 2);
    @memset(offsets, 0);
    return .{ .ty = ty.asNullable(), .len = 1, .validity = .{ .bits = bits, .len = 1 }, .data = .{ .bytes = .{ .offsets = offsets, .values = &.{} } } };
}

const testing = std.testing;
const parser = @import("../../lang/sql_parser.zig");

/// A batch of one string column over `vals` (`codedColumn`).
fn codedBatch(a: std.mem.Allocator, schema: *const types.Schema, vals: []const ?[]const u8, id: u64, codes_only: bool) !Batch {
    const cols = try a.alloc(Column, 1);
    cols[0] = try codedColumn(a, vals, id, codes_only);
    return .{ .schema = schema, .columns = cols, .len = vals.len };
}

/// A string column over `vals` (null where null), coded through a dictionary of its
/// distinct values in first-seen order, with `id`; `codes_only` leaves the strings
/// out, as a Parquet read asked for codes hands it on. An odd `id` lays the entries
/// end to end, as a dictionary page does, an even one apart.
fn codedColumn(a: std.mem.Allocator, vals: []const ?[]const u8, id: u64, codes_only: bool) !Column {
    var b = column.Builder.init(a, types.Type.init(.string).asNullable());
    var dict = std.array_list.Managed([]const u8).init(a);
    const codes = try a.alloc(u32, vals.len);
    for (vals, codes) |v, *c| {
        try b.append(if (v) |x| .{ .string = x } else .null);
        const x = v orelse {
            c.* = 0;
            continue;
        };
        c.* = for (dict.items, 0..) |y, i| {
            if (std.mem.eql(u8, x, y)) break @intCast(i);
        } else blk: {
            try dict.append(x);
            break :blk @intCast(dict.items.len - 1);
        };
    }
    if (dict.items.len == 0) try dict.append("");
    if (id % 2 == 1) {
        var flat = std.array_list.Managed(u8).init(a);
        for (dict.items) |v| try flat.appendSlice(v);
        var at: usize = 0;
        for (dict.items) |*v| {
            const len = v.len;
            v.* = flat.items[at..][0..len];
            at += len;
        }
    }
    var col = try b.finish();
    const d = try a.create(Column.Dict);
    d.* = .{ .values = dict.items, .codes = codes, .id = id };
    col.dict = d;
    if (codes_only) {
        const offs = try a.alloc(i32, vals.len + 1);
        @memset(offs, 0);
        col.data = .{ .bytes = .{ .offsets = offs, .values = &.{} } };
        col.codes_only = true;
    }
    return col;
}

fn parse(a: std.mem.Allocator, src: []const u8) !*const ast.Expr {
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    return parser.parseExprStr(a, src, &pd);
}

test "testedColumn takes one column against constants, LIKE and IS NULL under NOT, AND and OR, and nothing that reads two columns or may fail" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{
        "s = 'a'",             "'a' <> s",              "s IN ('a', 'b', 'c', 'd')",  "s NOT IN ('a', 'b')",
        "s LIKE '%x%'",        "s NOT LIKE 'a_c'",      "s ILIKE 'É%'",              "s IS NULL",
        "s IS NOT NULL",       "s BETWEEN 'a' AND 'm'", "NOT (s = 'a' OR s IS NULL)", "s = NULL",
        "s < 'b' AND s >= ''",
    }) |src| {
        errdefer std.debug.print("{s}\n", .{src});
        try testing.expectEqualStrings("s", testedColumn(try parse(a, src)).?.last());
    }
    for ([_][]const u8{ "s = t", "s = 'a' OR t = 'b'", "length(s) > 2", "s = 1", "s LIKE t", "lower(s) = 'a'", "s IS EMPTY", "s = $p", "s || 'x' = 'ax'", "CAST(s AS INT) = 1" }) |src| {
        errdefer std.debug.print("{s}\n", .{src});
        try testing.expect(testedColumn(try parse(a, src)) == null);
    }
    try testing.expectEqualStrings("s", plannedColumn(try parse(a, "s = $p OR s LIKE $q")).?.last());
}

test "a conjunct tested per dictionary entry answers every row as the row path does: nulls, empty and non-ASCII strings, LIKE wildcards, IN lists and NOT, AND, OR mixes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = types.Type.init(.string).asNullable() }} };
    const pool = [_]?[]const u8{ null, "", "a", "ab", "abc", "b", "ba", "%", "_", "a%c", "a_c", "\\", "a\\b", "é", "ÉA", "日本", "é%", "z", "google.com/x", "x.google" };
    var prng = std.Random.DefaultPrng.init(0xd1c7);
    const r = prng.random();
    const preds = [_][]const u8{
        "s = 'a'",                   "s <> ''",                      "s < 'b'",                    "s >= 'ab'",
        "s IN ('a', 'é', '', 'z')", "s NOT IN ('a', 'b')",          "s LIKE '%a%'",               "s LIKE 'a_c'",
        "s LIKE '\\%'",              "s LIKE '%\\\\%'",              "s NOT LIKE '%google%'",      "s LIKE '_'",
        "s LIKE ''",                 "s ILIKE 'é%'",                "s IS NULL",                  "s IS NOT NULL",
        "s IS NULL OR s = 'b'",      "NOT (s = 'a' OR s LIKE 'b%')", "s BETWEEN 'a' AND 'b'",      "s = NULL",
        "s LIKE '%%'",               "s = 'a' AND s LIKE 'a%'",      "NOT s IS NULL AND s <> 'z'", "s LIKE '日%'",
    };
    for (0..40) |round| {
        const n = 1 + r.uintLessThan(usize, 300);
        const vals = try a.alloc(?[]const u8, n);
        const nulls = round % 3 != 0;
        for (vals) |*v| {
            v.* = pool[r.uintLessThan(usize, pool.len)];
            if (!nulls and v.* == null) v.* = "a";
        }
        for (preds) |src| {
            errdefer std.debug.print("round {d}: {s}\n", .{ round, src });
            const e = try parse(a, src);
            const plain = try codedBatch(a, &schema, vals, 0, false);
            var nodict = plain;
            nodict.columns = try a.dupe(Column, plain.columns);
            nodict.columns[0].dict = null;
            const want = try eval.evalColumn(a, e, nodict, types.Type.init(.bool));
            var memo = Memo{};
            for ([_]bool{ false, true }) |coded| {
                const b = try codedBatch(a, &schema, vals, 7 + round, coded);
                for (0..2) |_| {
                    const got = (try tested(a, e, b, &memo, a, 0, 1)).?;
                    for (0..n) |i| {
                        try testing.expectEqual(want.validity.get(i), got.validity.get(i));
                        if (want.validity.get(i)) try testing.expectEqual(want.data.b[i], got.data.b[i]);
                    }
                }
                const once = (try tested(a, e, b, null, a, 0, 1)).?;
                for (0..n) |i| try testing.expectEqual(want.validity.get(i) and want.data.b[i], once.validity.get(i) and once.data.b[i]);
            }
        }
    }
}

test "a filter's memo tests a dictionary's entries once across batches, afresh for another dictionary, and not at all for a column without one" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = types.Type.init(.string).asNullable() }} };
    const e = try parse(a, "s LIKE '%b%'");
    var memo = Memo{};
    const first = try codedBatch(a, &schema, &.{ "ab", "c", "ab", null, "bb" }, 41, true);
    _ = (try tested(a, e, first, &memo, a, 0, 1)).?;
    try testing.expectEqual(@as(u64, 3), memo.entries);
    _ = (try tested(a, e, first, &memo, a, 0, 1)).?;
    try testing.expectEqual(@as(u64, 3), memo.entries);
    try testing.expectEqual(@as(u64, 10), memo.rows);
    const other = try codedBatch(a, &schema, &.{ "ab", "c" }, 42, true);
    _ = (try tested(a, e, other, &memo, a, 0, 1)).?;
    try testing.expectEqual(@as(u64, 5), memo.entries);
    var plain = try codedBatch(a, &schema, &.{ "ab", "c" }, 43, false);
    plain.columns[0].dict = null;
    try testing.expect((try tested(a, e, plain, &memo, a, 0, 1)) == null);
}

test "a filter over columns read as codes keeps the rows the row path keeps, hands on spelled out the ones it reads and leaves codes the one it does not, pulled or as a stage" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const op = @import("../op.zig");
    const TestSource = @import("testing_util.zig").TestSource;
    const st = types.Type.init(.string).asNullable();
    const schema = types.Schema{ .fields = &.{ .{ .name = "s", .ty = st }, .{ .name = "g", .ty = st } } };
    const s_vals = [_]?[]const u8{ "ab", null, "c", "", "b", "ab", "é", null, "xb" };
    const g_vals = [_]?[]const u8{ "k1", "k2", "k1", null, "k3", "k1", "k2", "k2", "k1" };
    for ([_]struct { []const u8, u64 }{
        .{ "s LIKE '%b%' OR s IS NULL", 9 },
        .{ "s <> '' AND s NOT IN ('c', 'xb')", 18 },
        .{ "s = 'ab'", 9 },
        .{ "s IS NOT NULL", 9 },
        .{ "length(s) = 1", 0 },
    }) |case| {
        const src, const tested_rows = case;
        errdefer std.debug.print("{s}\n", .{src});
        const pred = try parse(a, src);
        var want = std.array_list.Managed(?[]const u8).init(a);
        {
            const cols = try a.alloc(Column, 2);
            cols[0] = try codedColumn(a, &s_vals, 0, false);
            cols[0].dict = null;
            cols[1] = try codedColumn(a, &g_vals, 0, false);
            var flt = op.Filter{ .child = undefined, .pred = pred, .back = a };
            const out = try flt.transform(a, .{ .schema = &schema, .columns = cols, .len = s_vals.len });
            for (0..out.len) |r| try want.append(if (out.columns[0].getValue(r).isNull()) null else out.columns[0].getValue(r).string);
        }
        for ([_]bool{ true, false }) |pulled| {
            const batches = try a.alloc(Batch, 2);
            for (batches) |*b| {
                const cols = try a.alloc(Column, 2);
                cols[0] = try codedColumn(a, &s_vals, 91, true);
                cols[1] = try codedColumn(a, &g_vals, 92, true);
                b.* = .{ .schema = &schema, .columns = cols, .len = s_vals.len };
            }
            var ts = TestSource{ .schema_ = schema, .batches = batches };
            var scan = op.Scan{ .src = ts.src() };
            var flt = op.Filter{ .child = .{ .scan = &scan }, .pred = pred, .back = a };
            var got: usize = 0;
            for (0..2) |bi| {
                const out = if (pulled) (try flt.next(a)) orelse break else try flt.transform(a, batches[bi]);
                try testing.expect(!out.columns[0].codes_only);
                try testing.expect(out.columns[1].codes_only);
                try testing.expectEqual(want.items.len, out.len);
                for (want.items, 0..) |w, r| {
                    const v = out.columns[0].getValue(r);
                    if (w) |x| try testing.expectEqualStrings(x, v.string) else try testing.expect(v.isNull());
                    if (out.columns[0].validity.get(r)) try testing.expectEqualStrings(v.string, out.columns[0].data.bytes.at(r));
                }
                got += 1;
            }
            try testing.expectEqual(@as(usize, 2), got);
            if (pulled) try testing.expectEqual(2 * tested_rows, flt.memo.rows);
        }
    }
}

test "a filter hands on as codes a column it reads whose read proved nothing after takes its text, the rows it keeps the same" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const op = @import("../op.zig");
    const st = types.Type.init(.string).asNullable();
    const schema = types.Schema{ .fields = &.{.{ .name = "s", .ty = st }} };
    const vals = [_]?[]const u8{ "ab", null, "c", "", "b", "ab" };
    var b = try codedBatch(a, &schema, &vals, 61, true);
    b.columns[0].keep_codes = true;
    var flt = op.Filter{ .child = undefined, .pred = try parse(a, "s LIKE '%b%'"), .back = a };
    const out = try flt.transform(a, b);
    try testing.expect(out.columns[0].codes_only and out.columns[0].keep_codes);
    try testing.expectEqual(@as(usize, 3), out.len);
    for ([_][]const u8{ "ab", "b", "ab" }, 0..) |w, r| try testing.expectEqualStrings(w, out.columns[0].getValue(r).string);
    const spelled = try column.spell(a, out.columns[0]);
    try testing.expect(!spelled.codes_only and !spelled.keep_codes);
}
