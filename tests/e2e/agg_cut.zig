//! End-to-end cuts of a GROUP BY that keeps a few groups: the top-k by count
//! (`lanes/agg_cut.zig`), the emit stopping at a LIMIT and the lanes folding one key
//! hash partition for it. Each shape runs with the cut and without, at several `-j`
//! and past a tiny `--op-memory`, checked row for row, ties at the cut included, and
//! EXPLAIN ANALYZE names the path each took.

const std = @import("std");
const basalt = @import("basalt");
const Diag = basalt.env.Diag;
const exec = @import("harness.zig").exec;
const StderrCapture = @import("harness.zig").StderrCapture;

const T = basalt.types.Type;

/// The rows the cut tests read: `k` an INT key whose first 30 values come 352, 344, …
/// times and the rest one to three times, NULL 300 times; `s` the text of `k`; `g`
/// and `f` small cycles; `v` a number; `i` the row's own number. The rows are
/// shuffled so every key is spread across the row groups.
fn writeSkewed(a: std.mem.Allocator, path: []const u8, rows: usize) !void {
    var keys = std.array_list.Managed(?i64).init(a);
    for (1..31) |k| for (0..360 - 8 * k) |_| try keys.append(@intCast(k));
    for (0..300) |_| try keys.append(null);
    var prng = std.Random.DefaultPrng.init(0xc07);
    const rnd = prng.random();
    var light: i64 = 1000;
    while (keys.items.len < rows) : (light += 1) {
        for (0..rnd.intRangeAtMost(usize, 1, 3)) |_| try keys.append(light);
    }
    rnd.shuffle(?i64, keys.items);
    try writeKeys(a, path, keys.items);
}

/// `keys` as the rows of `writeSkewed`'s schema, 4000 rows a row group.
fn writeKeys(a: std.mem.Allocator, path: []const u8, keys: []const ?i64) !void {
    return writeKeysIn(a, path, keys, 4000);
}

/// `keys` as the rows of `writeSkewed`'s schema, `group_rows` rows a row group.
fn writeKeysIn(a: std.mem.Allocator, path: []const u8, keys: []const ?i64, group_rows: usize) !void {
    const schema = basalt.types.Schema{ .fields = &.{
        .{ .name = "k", .ty = T.init(.int).asNullable() },
        .{ .name = "s", .ty = T.init(.string).asNullable() },
        .{ .name = "g", .ty = T.init(.int).asNullable() },
        .{ .name = "f", .ty = T.init(.int).asNullable() },
        .{ .name = "v", .ty = T.init(.int).asNullable() },
        .{ .name = "i", .ty = T.init(.int).asNullable() },
    } };
    var w = try basalt.pqwrite.Writer.open(a, path, schema, .snappy, .truncate);
    w.group_rows = group_rows;
    var b: [6]basalt.column.Builder = undefined;
    for (&b, schema.fields) |*x, fd| x.* = basalt.column.Builder.init(a, fd.ty);
    for (keys, 0..) |k, r| {
        try b[0].append(if (k) |x| .{ .int = x } else .null);
        try b[1].append(if (k) |x| .{ .string = try std.fmt.allocPrint(a, "s{d}", .{x}) } else .null);
        try b[2].append(.{ .int = @intCast(r % 5) });
        try b[3].append(.{ .int = @intCast(r % 7) });
        try b[4].append(.{ .int = @intCast((r * 13) % 1000) });
        try b[5].append(.{ .int = @intCast(r) });
    }
    var cols: [6]basalt.column.Column = undefined;
    for (&cols, &b) |*c, *x| c.* = try x.finish();
    try w.writeBatch(a, .{ .schema = &schema, .columns = &cols, .len = keys.len });
    try w.close();
}

/// What `q` (its input `$B`) writes as CSV, run with `opts`.
fn runQ(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, base: []const u8, q: []const u8, opts: basalt.env.RunOptions) ![]u8 {
    const body = try std.mem.replaceOwned(u8, alloc, q, "$B", base);
    defer alloc.free(body);
    const script = try std.fmt.allocPrint(alloc, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, body });
    defer alloc.free(script);
    var o = opts;
    o.log = .{ .quiet = true, .summary = .none };
    var diag: Diag = .{};
    _ = try exec(alloc, script, o, &diag);
    return tmp.dir.readFileAlloc(alloc, "out.csv", 1 << 24);
}

/// What `EXPLAIN ANALYZE` of `q` prints, run with `opts`.
fn profileQ(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, base: []const u8, q: []const u8, opts: basalt.env.RunOptions) ![]u8 {
    const body = try std.mem.replaceOwned(u8, alloc, q, "$B", base);
    defer alloc.free(body);
    const script = try std.fmt.allocPrint(alloc, "LET n = 1;\nEXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, body });
    defer alloc.free(script);
    var o = opts;
    o.log = .{ .quiet = true, .summary = .none };
    var diag: Diag = .{};
    var cap = try StderrCapture.begin(tmp.dir);
    const res = exec(alloc, script, o, &diag);
    const prof = try cap.end(alloc);
    _ = res catch |e| {
        alloc.free(prof);
        return e;
    };
    return prof;
}

const no_cut = std.math.maxInt(u64);

/// Each of `cases` the same row for row without the cut at -j 1 and 4, with it at
/// -j 1, 4 and 16, and, unless groups tie (a spilled GROUP BY writes its groups in
/// another order), with and without it past a tiny --op-memory; its path the one named.
fn expectAlike(alloc: std.mem.Allocator, tmp: *std.testing.TmpDir, base: []const u8, cases: []const Case, ties: bool) !void {
    const spill_dir = try std.fs.path.join(alloc, &.{ base, "spill" });
    defer alloc.free(spill_dir);
    for (cases) |c| {
        errdefer std.debug.print("case: {s}\n", .{c.q});
        const want = try runQ(alloc, tmp, base, c.q, .{ .threads = 1, .cut_min_rows = no_cut });
        defer alloc.free(want);
        try std.testing.expect(std.mem.count(u8, want, "\n") > 1);
        const runs = [_]basalt.env.RunOptions{
            .{ .threads = 4, .cut_min_rows = no_cut },
            .{ .threads = 1, .cut_min_rows = 0 },
            .{ .threads = 4, .cut_min_rows = 0 },
            .{ .threads = 16, .cut_min_rows = 0 },
            .{ .threads = 4, .cut_min_rows = 0, .op_memory = 1 << 20, .spill_dir = spill_dir },
            .{ .threads = 4, .cut_min_rows = no_cut, .op_memory = 1 << 20, .spill_dir = spill_dir },
        };
        for (runs[0 .. runs.len - @as(usize, if (ties) 2 else 0)]) |o| {
            errdefer std.debug.print("-j {?d} cut_min_rows {d} op_memory {d}\n", .{ o.threads, o.cut_min_rows, o.op_memory });
            const got = try runQ(alloc, tmp, base, c.q, o);
            defer alloc.free(got);
            try std.testing.expectEqualStrings(want, got);
        }
        const prof = try profileQ(alloc, tmp, base, c.q, .{ .threads = 4, .cut_min_rows = 0 });
        defer alloc.free(prof);
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, c.path) != null);
    }
}

const Case = struct { q: []const u8, path: []const u8 };

const cut_path = "Path: parquet parallel aggregate cut to its top ";
const whole_path = "Path: parquet parallel aggregate, ";
const by_row_group_path = "Path: parquet parallel aggregate a row group at a time, as no two hold the same keys, then parallel top-n, ";

test "a top-k by COUNT(*) over skewed keys is cut to the cells of its groups and writes the whole aggregate's rows: int, text, NULL and composite keys, a filter, an offset, a reordering projection" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(ar.allocator(), ".");
    try writeSkewed(ar.allocator(), try std.fs.path.join(ar.allocator(), &.{ base, "t.parquet" }), 40_000);
    try expectAlike(alloc, &tmp, base, &.{
        .{ .q = "SELECT k, count(*) AS c, sum(v) AS sv, min(v) AS mn, max(s) AS mx FROM '$B/t.parquet' GROUP BY k ORDER BY c DESC LIMIT 10", .path = cut_path ++ "10 by count" },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/t.parquet' WHERE s <> 's3' GROUP BY s ORDER BY c DESC, s LIMIT 7 OFFSET 3", .path = cut_path ++ "10 by count" },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/t.parquet' WHERE f <> 3 GROUP BY s ORDER BY c DESC, s LIMIT 7 OFFSET 3", .path = whole_path },
        .{ .q = "SELECT k, g, count(*) AS c, max(v) AS mv FROM '$B/t.parquet' GROUP BY k, g ORDER BY c DESC, k, g LIMIT 12", .path = cut_path ++ "12 by count" },
        .{ .q = "SELECT count(*) AS c, k FROM '$B/t.parquet' GROUP BY k ORDER BY count(*) DESC LIMIT 5", .path = cut_path ++ "5 by count" },
        .{ .q = "SELECT g, count(*) AS c FROM '$B/t.parquet' GROUP BY g ORDER BY c DESC, g LIMIT 50", .path = whole_path },
        .{ .q = "SELECT k, count(*) AS c FROM '$B/t.parquet' GROUP BY k ORDER BY c DESC, k LIMIT 1000", .path = whole_path },
        .{ .q = "SELECT i, count(*) AS c FROM '$B/t.parquet' GROUP BY i ORDER BY c DESC, i LIMIT 5", .path = by_row_group_path },
        .{ .q = "SELECT k, count(*) AS c FROM '$B/t.parquet' WHERE f <> 3 GROUP BY k ORDER BY c DESC, k LIMIT 5", .path = whole_path },
        .{ .q = "SELECT k, count(*) AS c, sum(v) AS sv FROM '$B/t.parquet' GROUP BY k ORDER BY c DESC LIMIT 3 OFFSET 2", .path = whole_path },
    }, false);
    const spill_dir = try std.fs.path.join(ar.allocator(), &.{ base, "spill" });
    const q = "SELECT k, count(*) AS c, sum(v) AS sv, min(v) AS mn, max(s) AS mx FROM '$B/t.parquet' GROUP BY k ORDER BY c DESC LIMIT 10";
    for ([_]struct { cut: u64, path: []const u8 }{
        .{ .cut = no_cut, .path = "Path: parquet parallel aggregate partitioned to disk, " },
        .{ .cut = 0, .path = cut_path ++ "10 by count" },
    }) |c| {
        const prof = try profileQ(alloc, &tmp, base, q, .{ .threads = 4, .cut_min_rows = c.cut, .op_memory = 1 << 20, .spill_dir = spill_dir });
        defer alloc.free(prof);
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, c.path) != null);
    }
}

test "a top-k cut never reads its input again for the whole aggregate: a key on most rows is cut; text coded by a small dictionary, few keys, keys unique over the probe's sample and a filter leaving few rows keep the whole aggregate" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeSkewed(a, try std.fs.path.join(a, &.{ base, "t.parquet" }), 40_000);
    var keys = std.array_list.Managed(?i64).init(a);
    for (0..32_000) |_| try keys.append(0);
    for (1..31) |k| for (0..240 - 4 * k) |_| try keys.append(@intCast(k));
    var light: i64 = 1000;
    while (keys.items.len < 40_000) : (light += 1) try keys.append(light);
    var prng = std.Random.DefaultPrng.init(0xd0e);
    prng.random().shuffle(?i64, keys.items);
    try writeKeys(a, try std.fs.path.join(a, &.{ base, "d.parquet" }), keys.items);
    keys.clearRetainingCapacity();
    for (0..40_000) |r| try keys.append(@intCast((r * 7919) % 1000));
    try writeKeysIn(a, try std.fs.path.join(a, &.{ base, "few.parquet" }), keys.items, 20_000);
    keys.clearRetainingCapacity();
    for (0..40_000) |r| try keys.append(@intCast(r % 5000));
    try writeKeysIn(a, try std.fs.path.join(a, &.{ base, "cycle.parquet" }), keys.items, 20_000);
    for ([_]Case{
        .{ .q = "SELECT k, count(*) AS c FROM '$B/few.parquet' GROUP BY k ORDER BY c DESC, k LIMIT 10", .path = whole_path },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/few.parquet' GROUP BY s ORDER BY c DESC, s LIMIT 10", .path = whole_path },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/cycle.parquet' GROUP BY s ORDER BY c DESC, s LIMIT 25", .path = whole_path },
        .{ .q = "SELECT k, count(*) AS c FROM '$B/d.parquet' GROUP BY k ORDER BY c DESC, k LIMIT 5", .path = cut_path ++ "5 by count" },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/d.parquet' GROUP BY s ORDER BY c DESC, s LIMIT 5", .path = whole_path },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/t.parquet' WHERE s = 's1' OR s = 's2' GROUP BY s ORDER BY c DESC LIMIT 2", .path = whole_path },
    }) |c| {
        const q = c.q;
        errdefer std.debug.print("case: {s}\n", .{q});
        const prof = try profileQ(alloc, &tmp, base, q, .{ .threads = 4, .cut_min_rows = 0 });
        defer alloc.free(prof);
        errdefer std.debug.print("{s}\n", .{prof});
        try std.testing.expect(std.mem.indexOf(u8, prof, "the cut then given up") == null);
        try std.testing.expect(std.mem.indexOf(u8, prof, c.path) != null);
        const want = try runQ(alloc, &tmp, base, q, .{ .threads = 1, .cut_min_rows = no_cut });
        defer alloc.free(want);
        const got = try runQ(alloc, &tmp, base, q, .{ .threads = 4, .cut_min_rows = 0 });
        defer alloc.free(got);
        try std.testing.expectEqualStrings(want, got);
    }
}

/// The aggregate's partition of a group keyed by the one INT `k`, or the one text `s`
/// (strings place by their own hash, `keytable.StrId.h`).
fn intPart(k: i64) usize {
    return basalt.op.Aggregate.partOf(basalt.op.Aggregate.fixedHash(&.{k}, 0));
}

fn textPart(s: []const u8) usize {
    const h: i64 = @bitCast(std.hash.Wyhash.hash(0x5bd1e995, s));
    return basalt.op.Aggregate.partOf(basalt.op.Aggregate.fixedHash(&.{h}, 0));
}

test "groups tied at the cut's last count come in hash-partition order, as the whole aggregate writes them, at every -j" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");

    const int_tied = try tiedKeys(a, intPart);
    try writeTies(a, try std.fs.path.join(a, &.{ base, "ties.parquet" }), int_tied);
    try writeTies(a, try std.fs.path.join(a, &.{ base, "tiet.parquet" }), try tiedKeys(a, textOf));
    try expectAlike(alloc, &tmp, base, &.{
        .{ .q = "SELECT k, count(*) AS c FROM '$B/ties.parquet' GROUP BY k ORDER BY c DESC LIMIT 6", .path = cut_path ++ "6 by count" },
        .{ .q = "SELECT k, count(*) AS c FROM '$B/ties.parquet' GROUP BY k ORDER BY c DESC LIMIT 4 OFFSET 5", .path = cut_path ++ "9 by count" },
        .{ .q = "SELECT s, count(*) AS c FROM '$B/tiet.parquet' GROUP BY s ORDER BY c DESC LIMIT 7", .path = cut_path ++ "7 by count" },
    }, true);
    const got = try runQ(alloc, &tmp, base, "SELECT k, count(*) AS c FROM '$B/ties.parquet' GROUP BY k ORDER BY c DESC LIMIT 6", .{ .threads = 4, .cut_min_rows = 0 });
    defer alloc.free(got);
    const want = try std.fmt.allocPrint(a, "k,c\n1,600\n2,540\n3,480\n{d},300\n{d},300\n{d},300\n", .{ int_tied[0], int_tied[1], int_tied[2] });
    try std.testing.expectEqualStrings(want, got);
}

fn textOf(k: i64) usize {
    var buf: [24]u8 = undefined;
    return textPart(std.fmt.bufPrint(&buf, "s{d}", .{k}) catch unreachable);
}

/// Eight keys whose groups fall in eight partitions by `part`, in partition order.
fn tiedKeys(a: std.mem.Allocator, comptime part: fn (i64) usize) ![]i64 {
    var tied = std.array_list.Managed(i64).init(a);
    var taken: [basalt.op.Aggregate.fold_parts]bool = @splat(false);
    var k: i64 = 100;
    while (tied.items.len < 8) : (k += 1) {
        if (taken[part(k)]) continue;
        taken[part(k)] = true;
        try tied.append(k);
    }
    const Ord = struct {
        fn less(_: void, x: i64, y: i64) bool {
            return part(x) < part(y);
        }
    };
    std.sort.pdq(i64, tied.items, {}, Ord.less);
    return tied.items;
}

/// Keys 1, 2 and 3 600, 540 and 480 times, each of `tied` 300 times, first met in the
/// order given, and single keys up to 24000 rows, shuffled.
fn writeTies(a: std.mem.Allocator, path: []const u8, tied: []const i64) !void {
    var keys = std.array_list.Managed(?i64).init(a);
    for (tied) |t| try keys.append(t);
    var rest = std.array_list.Managed(?i64).init(a);
    for ([_]i64{ 1, 2, 3 }, [_]usize{ 600, 540, 480 }) |h, n| for (0..n) |_| try rest.append(h);
    for (tied) |t| for (0..299) |_| try rest.append(t);
    var light: i64 = 100_000;
    while (rest.items.len < 24_000) : (light += 1) try rest.append(light);
    var prng = std.Random.DefaultPrng.init(0x71e5);
    prng.random().shuffle(?i64, rest.items);
    try keys.appendSlice(rest.items);
    try writeKeys(a, path, keys.items);
}

test "an aggregate argument that could fail on a row the cut skips keeps the whole aggregate, and its failure" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var csv = std.array_list.Managed(u8).init(alloc);
    defer csv.deinit();
    try csv.appendSlice("k,x\n");
    for (0..40_000) |r| {
        const key: usize = if (r % 13 == 0) r % 7 else 1000 + r;
        if (r == 5) try csv.writer().print("{d},oops\n", .{key}) else try csv.writer().print("{d},{d}\n", .{ key, r % 11 });
    }
    try tmp.dir.writeFile(.{ .sub_path = "x.csv", .data = csv.items });
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    for ([_]usize{ 1, 4 }) |j| {
        const res = runQ(alloc, &tmp, base, "SELECT k, count(*) AS c, sum(x) AS sx FROM '$B/x.csv' GROUP BY k ORDER BY c DESC LIMIT 3", .{ .threads = j, .cut_min_rows = 0, .morsel_bytes = 16 << 10 });
        if (res) |out| {
            alloc.free(out);
            return error.TestExpectedError;
        } else |_| {}
    }
}

test "GROUP BY with a LIMIT and no ORDER BY emits only the groups the limit keeps, on lanes folds only the first key hash partition once it holds them, the rows the whole emit gives, and still fails a SUM past its range" {
    const alloc = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(alloc);
    defer ar.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(ar.allocator(), ".");
    try writeSkewed(ar.allocator(), try std.fs.path.join(ar.allocator(), &.{ base, "t.parquet" }), 40_000);
    const first = "its LIMIT's groups from the first key hash partition";
    const cases = [_]struct { j: usize, q: []const u8, skip: usize, keep: usize, path: ?[]const u8 = null }{
        .{ .j = 1, .q = "SELECT k, s, count(*) AS c FROM '$B/t.parquet' GROUP BY k, s", .skip = 0, .keep = 7 },
        .{ .j = 1, .q = "SELECT k, count(*) AS c FROM '$B/t.parquet' WHERE f <> 2 GROUP BY k", .skip = 3, .keep = 5 },
        .{ .j = 4, .q = "SELECT k, sum(CAST(v AS DOUBLE)) AS sv FROM '$B/t.parquet' GROUP BY k", .skip = 2, .keep = 7, .path = first },
        .{ .j = 16, .q = "SELECT g, k, min(v) AS mv, sum(CAST(v AS DOUBLE)) AS sv FROM '$B/t.parquet' GROUP BY g, k", .skip = 0, .keep = 9, .path = first },
        .{ .j = 4, .q = "SELECT s, sum(CAST(v AS DOUBLE)) AS sv, max(v) AS mv FROM '$B/t.parquet' WHERE f <> 1 GROUP BY s", .skip = 4, .keep = 6, .path = first },
        .{ .j = 4, .q = "SELECT CAST(k AS DECIMAL(12,2)) AS dk, sum(CAST(v AS DOUBLE)) AS sv FROM '$B/t.parquet' GROUP BY dk", .skip = 1, .keep = 8, .path = first },
        .{ .j = 4, .q = "SELECT g, sum(CAST(v AS DOUBLE)) AS sv FROM '$B/t.parquet' GROUP BY g", .skip = 1, .keep = 2, .path = "Path: parquet parallel aggregate, " },
    };
    for (cases) |c| {
        errdefer std.debug.print("case: {s} at -j {d}\n", .{ c.q, c.j });
        const all = try runQ(alloc, &tmp, base, c.q, .{ .threads = c.j });
        defer alloc.free(all);
        var lines = std.mem.splitScalar(u8, all, '\n');
        var want = std.array_list.Managed(u8).init(alloc);
        defer want.deinit();
        try want.appendSlice(lines.next().?);
        try want.append('\n');
        for (0..c.skip) |_| _ = lines.next();
        for (0..c.keep) |_| {
            try want.appendSlice(lines.next().?);
            try want.append('\n');
        }
        const q = try std.fmt.allocPrint(alloc, "{s} LIMIT {d} OFFSET {d}", .{ c.q, c.keep, c.skip });
        defer alloc.free(q);
        const got = try runQ(alloc, &tmp, base, q, .{ .threads = c.j });
        defer alloc.free(got);
        try std.testing.expectEqualStrings(want.items, got);
        const prof = try profileQ(alloc, &tmp, base, q, .{ .threads = c.j });
        defer alloc.free(prof);
        errdefer std.debug.print("{s}\n", .{prof});
        const emitted = try std.fmt.allocPrint(alloc, "-> {d}   batches", .{c.skip + c.keep});
        defer alloc.free(emitted);
        try std.testing.expect(std.mem.indexOf(u8, prof, emitted) != null);
        if (c.path) |p| try std.testing.expect(std.mem.indexOf(u8, prof, p) != null);
    }

    var big = std.array_list.Managed(u8).init(alloc);
    defer big.deinit();
    try big.appendSlice("g,x\n");
    for (0..20_000) |r| try big.writer().print("{d},{d}\n", .{ r % 2, if (r % 2 == 1) @as(i64, std.math.maxInt(i64) / 4) else 1 });
    try tmp.dir.writeFile(.{ .sub_path = "big.csv", .data = big.items });
    for ([_]usize{ 1, 4 }) |j| {
        const res = runQ(alloc, &tmp, base, "SELECT g, sum(x) AS s FROM '$B/big.csv' GROUP BY g LIMIT 1", .{ .threads = j, .morsel_bytes = 16 << 10 });
        if (res) |out| {
            alloc.free(out);
            return error.TestExpectedError;
        } else |_| {}
    }
}
