//! The path oracle: for each pipeline shape, the path a plain `EXPLAIN` names is
//! the path `EXPLAIN ANALYZE` takes, over local CSV, Parquet and record files and
//! the in-process PostgreSQL fake (`testing/postgres_fake.zig`). Paths compare by
//! their head, the text before any count or `unless`; a row whose source vetoes
//! its path at run time (a quoted newline, one row group) names the static head
//! apart. Both outputs are captured from fd 2, and fd 1 is held too, so nothing
//! reaches the test runner's channel.

const std = @import("std");
const FakePg = @import("../../testing/postgres_fake.zig").FakePg;
const Table = @import("../../testing/postgres_fake.zig").Table;
const column = @import("../../exec/column.zig");
const env_mod = @import("../env.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const parser = @import("../../lang/sql_parser.zig");
const pqwrite = @import("../../format/parquet/write.zig");
const run = @import("../run.zig").run;
const types = @import("../../lang/types.zig");

const testing = std.testing;

const Case = struct {
    q: []const u8,
    want: []const u8,
    static: ?[]const u8 = null,
    threads: usize = 4,
    select: bool = false,
    into: []const u8 = "never.csv",
};

const cases = [_]Case{
    .{ .q = "SELECT id, v FROM '$B/in.csv' WHERE v > 2", .want = "csv parallel map" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g", .want = "csv parallel aggregate" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g ORDER BY s DESC LIMIT 2", .want = "csv parallel aggregate" },
    .{ .q = "SELECT DISTINCT COUNT(*) AS n FROM '$B/in.csv' GROUP BY g", .want = "csv parallel aggregate" },
    .{ .q = "SELECT DISTINCT g FROM '$B/in.csv'", .want = "csv parallel distinct" },
    .{ .q = "SELECT id, v FROM '$B/in.csv' ORDER BY v DESC, id LIMIT 5", .want = "csv parallel top-n" },
    .{ .q = "SELECT id FROM '$B/in.csv' ORDER BY v DESC, id LIMIT 5", .want = "csv parallel top-n" },
    .{ .q = "SELECT id, list_cosine_similarity(CAST(concat('[', v, ',1]') AS LIST(DOUBLE)), CAST('[1,2]' AS LIST(DOUBLE))) AS s FROM '$B/p.parquet' ORDER BY s DESC NULLS LAST, id LIMIT 5", .want = "parquet parallel top-n" },
    .{ .q = "SELECT id FROM '$B/in.csv' ORDER BY v, id", .want = "csv parallel sort" },
    .{ .q = "SELECT id, SUM(v) OVER (PARTITION BY g) AS s FROM '$B/in.csv'", .want = "csv parallel window" },
    .{ .q = "SELECT * FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM '$B/in.csv') r WHERE rn <= 2", .want = "serial" },
    .{ .q = "SELECT id, x FROM '$B/in.csv' CROSS JOIN UNNEST(SPLIT(g, ',')) AS x", .want = "csv parallel map" },
    .{ .q = "SELECT id, x FROM '$B/p.parquet' CROSS JOIN UNNEST(SPLIT(g, ',')) AS x WHERE v > 2", .want = "parquet parallel map" },
    .{ .q = "SELECT id FROM '$B/in.csv' LIMIT 5", .want = "serial" },
    .{ .q = "SELECT id FROM '$B/in.csv' WHERE v > 2 LIMIT 5", .want = "csv parallel limit" },
    .{ .q = "SELECT id FROM '$B/p.parquet' WHERE v > 2 LIMIT 5 OFFSET 3", .want = "parquet parallel limit" },
    .{ .q = "SELECT t.id, k.label FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g LIMIT 5", .want = "csv parallel limit" },
    .{ .q = "SELECT g, string_agg(id, ',') AS s FROM '$B/in.csv' GROUP BY g", .want = "serial" },
    .{ .q = "SELECT g, any_value(id) AS a FROM '$B/p.parquet' GROUP BY g", .want = "serial" },
    .{ .q = "SELECT g, percentile_cont(0.5) WITHIN GROUP (ORDER BY v) AS m FROM '$B/p.parquet' GROUP BY g", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT g, COUNT(*) AS n FROM '$B/in.csv' GROUP BY ROLLUP(g)", .want = "csv parallel aggregate" },
    .{ .q = "SELECT g, AVG(v) AS a FROM '$B/in.csv' GROUP BY ROLLUP(g)", .want = "csv parallel aggregate rolled up" },
    .{ .q = "SELECT g, id % 2 AS o, COUNT(DISTINCT v) AS n FROM '$B/p.parquet' GROUP BY CUBE(g, id % 2)", .want = "parquet parallel aggregate rolled up" },
    .{ .q = "SELECT k.label, MEDIAN(v) AS n FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g GROUP BY ROLLUP(k.label)", .want = "csv parallel aggregate over joins rolled up" },
    .{ .q = "SELECT g, string_agg(id, ',') AS s FROM '$B/in.csv' GROUP BY ROLLUP(g)", .want = "serial" },
    .{ .q = "SELECT * FROM '$B/in.csv' PIVOT (SUM(v) FOR g IN ('a'))", .want = "csv parallel aggregate" },
    .{ .q = "SELECT id, g FROM '$B/in.csv' QUALIFY ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) = 1", .want = "serial" },
    .{ .q = "SELECT t.id, k.label FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g", .want = "csv parallel map+join" },
    .{ .q = "SELECT t.id, k.label FROM '$B/in.csv' t RIGHT JOIN '$B/k.csv' k ON t.g = k.g", .want = "csv parallel map+join" },
    .{ .q = "SELECT k.label, COUNT(*) AS n FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g GROUP BY k.label", .want = "csv parallel aggregate over joins" },
    .{ .q = "SELECT t.id, k.label FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g ORDER BY t.v, t.id LIMIT 5", .want = "csv parallel top-n over joins" },
    .{ .q = "SELECT t.id FROM '$B/in.csv' t LEFT JOIN '$B/k.csv' k ON t.g = k.g ORDER BY k.label, t.v", .want = "csv parallel sort over joins" },
    .{ .q = "SELECT t.id FROM '$B/in.csv' t RIGHT JOIN '$B/k.csv' k ON t.g = k.g ORDER BY t.id", .want = "serial" },
    .{ .q = "SELECT t.id, k.label FROM '$B/in.csv' t JOIN '$B/k.csv' k ON t.g = k.g JOIN '$B/k.csv' l ON l.g = t.g ORDER BY t.id LIMIT 5", .want = "serial" },
    .{ .q = "SELECT k.label, COUNT(*) AS n FROM '$B/in.csv' t RIGHT JOIN '$B/k.csv' k ON t.g = k.g GROUP BY k.label", .want = "serial" },
    .{ .q = "SELECT COUNT(*) AS n FROM (SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g) d", .want = "__derived1_d read into memory first (csv parallel aggregate)" },
    .{ .q = "WITH c AS (SELECT id, v FROM '$B/in.csv' WHERE v > 1) SELECT id FROM c", .want = "csv parallel map" },
    .{ .q = "WITH t AS (SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g) SELECT g, s FROM t ORDER BY g", .want = "t read into memory first (csv parallel aggregate)" },
    .{ .q = "SELECT * FROM '$B/q.csv'", .want = "serial", .static = "csv parallel map" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/in.csv' GROUP BY g", .want = "serial", .threads = 1 },
    .{ .q = "SELECT s.v, c.g FROM '$B/in.csv' s JOIN pg.public.t c ON c.id = s.id", .want = "serial", .static = "csv parallel map+join" },
    .{ .q = "SELECT * FROM lines('$B/l.txt')", .want = "csv parallel map" },
    .{ .q = "SELECT id, v FROM '$B/p.parquet' WHERE v > 2", .want = "parquet parallel map" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/p.parquet' GROUP BY g", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT id, v FROM '$B/p.parquet' ORDER BY v DESC, id LIMIT 5", .want = "parquet parallel top-n" },
    .{ .q = "SELECT id FROM '$B/p.parquet' ORDER BY v DESC, id LIMIT 5", .want = "parquet parallel top-n" },
    .{ .q = "SELECT g, COUNT(*) AS n FROM (SELECT g, v FROM '$B/p.parquet' ORDER BY v DESC, id LIMIT 50) t GROUP BY g ORDER BY g", .want = "parquet parallel top-n" },
    .{ .q = "SELECT DISTINCT g FROM '$B/p.parquet'", .want = "parquet parallel distinct" },
    .{ .q = "SELECT id FROM '$B/p.parquet' ORDER BY v, id", .want = "parquet parallel sort" },
    .{ .q = "SELECT COUNT(*) AS n FROM '$B/p.parquet'", .want = "serial" },
    .{ .q = "SELECT COUNT(*) AS n FROM '$B/p.parquet' WHERE v > 0", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT MIN(id) AS lo, MAX(v) AS hi, COUNT(*) AS n FROM '$B/p.parquet'", .want = "serial", .static = "parquet parallel aggregate" },
    .{ .q = "SELECT MIN(id) AS lo, MAX(g) AS hi FROM '$B/p.parquet'", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT id, v FROM '$B/p.parquet' WHERE false", .want = "serial" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/in.csv' WHERE 1 = 0 AND v > 3 GROUP BY g", .want = "serial" },
    .{ .q = "SELECT id, v FROM '$B/p1.parquet'", .want = "serial", .static = "parquet parallel map" },
    .{ .q = "SELECT s.g, COUNT(*) AS n FROM '$B/p1.parquet' s JOIN '$B/p.parquet' l ON l.id = s.id GROUP BY s.g", .want = "parquet parallel aggregate over joins" },
    .{ .q = "SELECT v, id AS key FROM '$B/p.parquet'", .into = "never.parquet", .want = "parquet chunk copy" },
    .{ .q = "SELECT * FROM '$B/p.parquet'", .into = "never.parquet", .want = "parquet chunk copy" },
    .{ .q = "SELECT id, v FROM '$B/p.parquet' WHERE v > 2", .into = "never.parquet", .want = "parquet parallel map" },
    .{ .q = "SELECT id + 1 AS x FROM '$B/p.parquet'", .into = "never.parquet", .want = "parquet parallel map" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/pf/' GROUP BY g", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT id, v FROM '$B/pf/' WHERE v > 2", .want = "parquet parallel map" },
    .{ .q = "SELECT COUNT(*) AS n FROM '$B/pf/'", .want = "serial", .static = "parquet parallel aggregate" },
    .{ .q = "SELECT MIN(id) AS lo, MAX(v) AS hi, COUNT(*) AS n FROM '$B/pf/*.parquet'", .want = "serial", .static = "parquet parallel aggregate" },
    .{ .q = "SELECT COUNT(*) AS n FROM '$B/pf/*.parquet' WHERE v > 0", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT g, SUM(v) AS s FROM '$B/pf/?.parquet' GROUP BY g", .want = "parquet parallel aggregate" },
    .{ .q = "SELECT id, v FROM pg.public.t WHERE v > 1", .want = "postgres split-parallel" },
    .{ .q = "SELECT id, x FROM pg.public.t CROSS JOIN UNNEST(SPLIT(g, ',')) AS x", .want = "postgres split-parallel" },
    .{ .q = "SELECT id, v FROM pg.public.t", .want = "serial", .threads = 1 },
    .{ .q = "SELECT t.id, k.label FROM pg.public.t t JOIN '$B/k.csv' k ON t.g = k.g", .want = "postgres split-parallel map+join" },
    .{ .q = "SELECT k.label, COUNT(*) AS n FROM pg.public.t t JOIN '$B/k.csv' k ON t.g = k.g GROUP BY k.label", .want = "serial" },
    .{ .q = "SELECT id FROM pg.public.t ORDER BY id LIMIT 3", .want = "serial; ORDER BY ... LIMIT runs in the source" },
    .{ .q = "SELECT id FROM pg.public.t LIMIT 3", .want = "serial; ORDER BY ... LIMIT runs in the source" },
    .{ .q = "SELECT id FROM '$B/in.csv' ORDER BY v, id", .want = "serial", .threads = 1 },
    .{ .q = "SELECT id, v FROM pg.public.t ORDER BY v", .want = "serial" },
    .{ .q = "SELECT id, v FROM pg.QUERY($$SELECT * FROM t$$)", .want = "serial" },
    .{ .q = "SELECT 'a' AS tag, t.* FROM pg.public.t t UNION ALL BY NAME SELECT 'b' AS tag, t.* FROM pg.public.t2 t", .want = "serial" },
};

const split_cases = [_]Case{
    .{ .q = "SELECT g, COUNT(*) AS n FROM pg.public.t GROUP BY g", .want = "postgres split-parallel aggregate", .static = "serial; the aggregate runs in the source" },
    .{ .q = "SELECT DISTINCT COUNT(*) AS n FROM pg.public.t GROUP BY g", .want = "postgres split-parallel aggregate", .static = "serial; the aggregate runs in the source" },
    .{ .q = "SELECT upper(g) AS k, COUNT(*) AS n FROM pg.public.t GROUP BY upper(g)", .want = "postgres split-parallel aggregate" },
};

const select_cases = [_]Case{
    .{ .q = "SELECT 'a' AS tag, t.* FROM pg.public.t t UNION ALL BY NAME SELECT 'b' AS tag, t.* FROM pg.public.t2 t", .want = "union split-parallel", .select = true },
};

fn pgRows(a: std.mem.Allocator) ![]const []const ?[]const u8 {
    const rows = try a.alloc([]const ?[]const u8, 40);
    for (rows, 0..) |*r, i| {
        const row = try a.alloc(?[]const u8, 3);
        row[0] = try msgfmt.allocPrint(a, "{d}", .{i + 1});
        row[1] = "abcde"[i % 5 ..][0..1];
        row[2] = try msgfmt.allocPrint(a, "{d}", .{i % 7});
        r.* = row;
    }
    return rows;
}

const pq_schema = types.Schema{ .fields = &.{
    .{ .name = "id", .ty = types.Type.init(.int).asNullable() },
    .{ .name = "g", .ty = types.Type.init(.string).asNullable() },
    .{ .name = "v", .ty = types.Type.init(.int).asNullable() },
} };

/// A Parquet file of `rows` rows cut into row groups of `group` rows.
fn writeParquet(a: std.mem.Allocator, path: []const u8, rows: usize, group: usize) !void {
    return writeParquetAs(a, path, &pq_schema, rows, group);
}

/// `writeParquet` with the names `schema` gives its columns.
fn writeParquetAs(a: std.mem.Allocator, path: []const u8, schema: *const types.Schema, rows: usize, group: usize) !void {
    var w = try pqwrite.Writer.open(a, path, schema.*, .snappy, .truncate);
    w.group_rows = group;
    var ids = column.Builder.init(a, pq_schema.fields[0].ty);
    var gs = column.Builder.init(a, pq_schema.fields[1].ty);
    var vs = column.Builder.init(a, pq_schema.fields[2].ty);
    for (0..rows) |i| {
        try ids.append(.{ .int = @intCast(i) });
        try gs.append(.{ .string = "abcde"[i % 5 ..][0..1] });
        try vs.append(.{ .int = @intCast(i % 10) });
    }
    var cols = [_]column.Column{ try ids.finish(), try gs.finish(), try vs.finish() };
    try w.writeBatch(a, .{ .schema = schema, .columns = &cols, .len = rows });
    try w.close();
}

/// fd `fd` pointed at `name` in `dir` until `end`.
const Capture = struct {
    file: std.fs.File,
    saved: std.posix.fd_t,
    fd: std.posix.fd_t,

    fn begin(dir: std.fs.Dir, fd: std.posix.fd_t, name: []const u8) !Capture {
        const file = try dir.createFile(name, .{ .read = true, .truncate = true });
        errdefer file.close();
        const saved = try std.posix.dup(fd);
        errdefer std.posix.close(saved);
        try std.posix.dup2(file.handle, fd);
        return .{ .file = file, .saved = saved, .fd = fd };
    }

    fn end(self: *Capture, a: std.mem.Allocator) ![]u8 {
        std.posix.dup2(self.saved, self.fd) catch {};
        std.posix.close(self.saved);
        defer self.file.close();
        try self.file.seekTo(0);
        return self.file.readToEndAlloc(a, 1 << 20);
    }
};

/// What `script` prints on stderr, run with `threads` lanes.
fn printedBy(a: std.mem.Allocator, dir: std.fs.Dir, script: []const u8, threads: usize, explain: bool) ![]const u8 {
    return printedOver(a, dir, script, threads, explain, null);
}

/// `printedBy` as a request of a session that keeps what it reads in `cache`, when given.
fn printedOver(a: std.mem.Allocator, dir: std.fs.Dir, script: []const u8, threads: usize, explain: bool, cache: ?*env_mod.ScanCache) ![]const u8 {
    if (cache) |c| c.beginRequest();
    return printedWith(a, dir, script, .{ .threads = threads, .explain = explain, .scan_cache = cache });
}

/// What `script` says on stderr, run as `opts` say, its log left out.
fn printedWith(a: std.mem.Allocator, dir: std.fs.Dir, script: []const u8, opts_in: env_mod.RunOptions) ![]const u8 {
    var opts = opts_in;
    opts.log = .{ .quiet = true, .summary = .none };
    var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = try parser.parseSource(a, script, &pd);
    var diag = env_mod.Diag{};
    var out = try Capture.begin(dir, std.posix.STDOUT_FILENO, "stdout.txt");
    var err = try Capture.begin(dir, std.posix.STDERR_FILENO, "stderr.txt");
    const res = run(testing.allocator, prog, opts, &diag);
    const printed = try err.end(a);
    _ = try out.end(a);
    _ = res catch |e| {
        std.debug.print("{s}\n{s}\n{s}\n", .{ script, diag.msg, printed });
        return e;
    };
    return printed;
}

/// The `Path:` text `script` prints, run with `threads` lanes.
fn pathOf(a: std.mem.Allocator, dir: std.fs.Dir, script: []const u8, threads: usize) ![]const u8 {
    const printed = try printedBy(a, dir, script, threads, false);
    const at = std.mem.indexOf(u8, printed, "Path: ") orelse {
        std.debug.print("{s}\n{s}\n", .{ script, printed });
        return error.TestUnexpectedResult;
    };
    const rest = printed[at + "Path: ".len ..];
    return rest[0 .. std.mem.indexOfScalar(u8, rest, '\n') orelse rest.len];
}

/// A path's text up to its first count or condition; a prelude keeps its inner
/// path's head.
fn head(a: std.mem.Allocator, t: []const u8) ![]const u8 {
    const pre = " read into memory first (";
    if (std.mem.indexOf(u8, t, pre)) |i| {
        const end = std.mem.lastIndexOf(u8, t, "), then serial") orelse t.len;
        return msgfmt.allocPrint(a, "{s}{s}{s})", .{ t[0..i], pre, try head(a, t[i + pre.len .. end]) });
    }
    var end = t.len;
    for ([_][]const u8{ ", ", " (" }) |cut| {
        if (std.mem.indexOf(u8, t, cut)) |i| end = @min(end, i);
    }
    return t[0..end];
}

/// Whether `c` runs and explains as it says, each mismatch printed.
fn caseHolds(a: std.mem.Allocator, tmp: *std.testing.TmpDir, base: []const u8, port: u16, c: Case, split: bool) !bool {
    const conn = try msgfmt.allocPrint(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');\n", .{port});
    const q = try std.mem.replaceOwned(u8, a, c.q, "$B", base);
    const into = if (c.select) "" else try msgfmt.allocPrint(a, "LOAD INTO '{s}/{s}'{s} AS ", .{ base, c.into, if (split) " SPLIT BY (id)" else "" });
    const ran = try head(a, try pathOf(a, tmp.dir, try msgfmt.allocPrint(a, "{s}EXPLAIN ANALYZE {s}{s};", .{ conn, into, q }), c.threads));
    const said = try head(a, try pathOf(a, tmp.dir, try msgfmt.allocPrint(a, "{s}EXPLAIN {s}{s};", .{ conn, into, q }), c.threads));
    const ok = std.mem.eql(u8, c.want, ran) and std.mem.eql(u8, c.static orelse c.want, said);
    if (!ok) std.debug.print("{s}\n  took: {s} (want {s})\n  said: {s} (want {s})\n", .{ c.q, ran, c.want, said, c.static orelse c.want });
    return ok;
}

test "path oracle: EXPLAIN names the path EXPLAIN ANALYZE takes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");

    var input = std.array_list.Managed(u8).init(a);
    try input.appendSlice("id,g,v\n");
    for (0..6000) |i| try input.writer().print("{d},{c},{d}\n", .{ i, "abcde"[i % 5], i % 10 });
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = input.items });
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "g,label\na,A\nb,B\nc,C\n" });
    try tmp.dir.writeFile(.{ .sub_path = "q.csv", .data = "id,note\n1,\"two\nlines\"\n2,plain\n" });
    try tmp.dir.writeFile(.{ .sub_path = "l.txt", .data = "one\ntwo\nthree\nfour\n" });
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 1000, 100);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p1.parquet" }), 100, 1000);
    try tmp.dir.makeDir("pf");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "pf", "a.parquet" }), 100, 1000);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "pf", "b.parquet" }), 100, 1000);

    const cols = [_]@import("../../testing/postgres_fake.zig").Col{ .{ .name = "id", .oid = 20 }, .{ .name = "g" }, .{ .name = "v", .oid = 20 } };
    const rows = try pgRows(a);
    const tables = [_]Table{
        .{ .name = "t", .cols = &cols, .rows = rows, .key = "id", .est_rows = 3_000_000 },
        .{ .name = "t2", .cols = &cols, .rows = rows, .key = "id", .est_rows = 3_000_000 },
    };
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    var held = true;
    for (cases) |c| held = try caseHolds(a, &tmp, base, srv.port(), c, false) and held;
    for (split_cases) |c| held = try caseHolds(a, &tmp, base, srv.port(), c, true) and held;
    for (select_cases) |c| held = try caseHolds(a, &tmp, base, srv.port(), c, false) and held;
    try testing.expect(held);
}

const ReportCase = struct {
    script: []const u8,
    threads: usize = 1,
    explain: bool = false,
    says: []const []const u8 = &.{},
    never: []const []const u8 = &.{},
};

const unread: []const []const u8 = &.{"opened and not read"};

const report_cases = [_]ReportCase{
    .{ .script = "EXPLAIN ANALYZE SELECT id, v FROM pg.public.t WHERE v > 1;", .says = &.{"scan (#3)  postgres table public.t\n            sent: SELECT \"v\", \"id\" FROM \"public\".\"t\" WHERE (\"v\" > 1)\n"} },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/never.csv' AS SELECT id, v FROM pg.public.t WHERE v > 1;", .threads = 4, .says = &.{ "outside the plan (actuals)", "postgres lookup", "schema probe", "sent: once per key range: SELECT" }, .never = unread },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/never.csv' SPLIT BY (id) AS SELECT g, COUNT(*) AS n FROM pg.public.t GROUP BY g;", .threads = 4, .says = &.{ "outside the plan (actuals)", "sent: once per key range: SELECT" }, .never = unread },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/never.csv' SPLIT BY (id) AS SELECT t.id, k.g FROM pg.public.t t JOIN '$B/in.csv' k ON t.g = k.g;", .threads = 4, .says = &.{"sent: once per key range: SELECT"}, .never = unread },
    .{ .script = "EXPLAIN ANALYZE SELECT id FROM pg.public.t ORDER BY id LIMIT 3;", .threads = 4, .says = &.{"schema probe"}, .never = unread },
    .{ .script = "EXPLAIN ANALYZE SELECT * FROM pg.public.t LIMIT 3;", .threads = 4, .says = &.{"LIMIT 3"}, .never = unread },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/never.parquet' AS SELECT v, id AS key FROM '$B/p.parquet';", .says = &.{ "Path: parquet chunk copy, 10 row groups, 2 of 3 columns", "copy the column chunks" } },
    .{ .script = "EXPLAIN ANALYZE SELECT s.v, c.g FROM '$B/in.csv' s JOIN pg.public.t c ON c.id = s.id;", .says = &.{"schema probe"} },
    .{ .script = "EXPLAIN ANALYZE SELECT s.v, c.g FROM '$B/in.csv' s JOIN pg.public.t c ON c.id = s.id;", .threads = 4 },
    .{ .script = "EXPLAIN ANALYZE SELECT * FROM EACH TABLE OF (pg.QUERY($$SELECT \"tname\", \"tag\" FROM catalog$$));", .says = &.{ "postgres query, discovery", "union (#", "2 branches, from discovery", "postgres table t\n", "postgres table t2\n" } },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/never.csv' AS SELECT * FROM EACH TABLE OF (pg.QUERY($$SELECT \"tname\", \"tag\" FROM catalog$$));", .threads = 4, .says = &.{"postgres query, discovery"}, .never = unread },
    .{ .script = "EXPLAIN ANALYZE SELECT 'a' AS tag, t.* FROM pg.public.t t UNION ALL BY NAME SELECT 'b' AS tag, t.* FROM pg.public.t2 t;", .threads = 4, .says = &.{"sent: once per key range: SELECT"}, .never = unread },
    .{ .script = "EXPLAIN ANALYZE SELECT * FROM EACH TABLE OF (SELECT tname, tag FROM pg.public.catalog);", .says = &.{"2 branches, from discovery"} },
    .{ .script = "EXPLAIN ANALYZE SELECT * FROM EACH TABLE OF (pg.QUERY($$SELECT \"tname\" FROM catalog$$)) AS (table_name);", .says = &.{ "2 branches, from discovery", "postgres table t2\n" } },
    .{ .script = "EXPLAIN ANALYZE SELECT id FROM '$B/in.csv' WHERE v = (SELECT MAX(v) AS m FROM pg.public.t);", .says = &.{"scalar subquery (actuals)"} },
    .{ .script = "LET top = (SELECT MAX(v) AS m FROM pg.public.t);\nLOAD INTO '$B/never.csv' AS SELECT id FROM '$B/in.csv' WHERE v = $top;", .explain = true, .says = &.{"LET `top` (actuals)"} },
    .{ .script = "FOR EACH ROW OF (SELECT tname, tag FROM pg.public.catalog) AS (a, b)\n  LOAD INTO '$B/never.csv' AS SELECT id FROM pg.public.t;\nEND FOR;", .explain = true, .says = &.{"FOR EACH discovery (actuals)"} },
    .{ .script = "FOR EACH ROW OF (pg.QUERY($$SELECT \"tname\", \"tag\" FROM catalog$$)) AS (a, b)\n  LOAD INTO '$B/never.csv' AS SELECT id FROM pg.public.t;\nEND FOR;", .explain = true, .says = &.{ "FOR EACH discovery (actuals)", "postgres query, discovery", "FOR EACH 2 rows of 2 share this plan, its figures summed over them: a=t, b=a; a=t2, b=b" } },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/never.xlsx' AS SELECT a.id FROM '$B/in.csv' a JOIN '$B/twice.csv' b ON a.g = b.g;", .says = &.{ "Sink: xlsx ", "(2.0x)", "project (#1)  id\n" } },
    .{ .script = "EXPLAIN ANALYZE SELECT s.g, COUNT(*) AS n FROM '$B/p1.parquet' s JOIN '$B/p.parquet' l ON l.id = s.id JOIN '$B/p.parquet' m ON m.id = l.v GROUP BY s.g;", .says = &.{"build: left (est."} },
    .{ .script = "EXPLAIN ANALYZE SELECT a.id FROM '$B/in.csv' a JOIN '$B/twice.csv' b ON a.g = b.g WHERE a.v > 1 AND a.v + length(b.g) > 2;", .says = &.{ "filter (#2)  (v + length(b.g)) > 2\n", "filter (#4)  v > 1\n" } },
    .{ .script = "EXPLAIN ANALYZE SELECT g, string_agg(id, ',') AS s FROM pg.public.t GROUP BY g;", .threads = 4 },
    .{ .script = "EXPLAIN ANALYZE SELECT * FROM pg.public.t PIVOT (SUM(v) FOR g IN ('a'));", .threads = 4, .says = &.{"by the other columns"} },
    .{ .script = "EXPLAIN ANALYZE SELECT g, COUNT(*) AS n FROM pg.public.t GROUP BY ROLLUP(g);", .threads = 4 },
    .{ .script = "EXPLAIN ANALYZE SELECT id, v FROM pg.public.t UNPIVOT (x FOR w IN (g));", .threads = 4 },
    .{ .script = "DESCRIBE pg.public.t;", .explain = true, .says = &.{"DESCRIBE (actuals)"} },
    .{ .script = "CREATE FUNCTION f(a) AS BEGIN\n  LOAD INTO '$B/never.csv' AS SELECT id FROM pg.public.t;\nEND;\nCALL f('x');", .explain = true, .says = &.{"CALL f(a=x)"} },
    .{ .script = "CASE WHEN 1 = 2 THEN PRINT 'no'; WHEN 1 = 1 THEN LOAD INTO '$B/never.csv' AS SELECT id FROM pg.public.t; END CASE;", .explain = true, .says = &.{"CASE: arm 2 of 2"} },
    .{ .script = "LOAD INTO '$B/d/' WITH (format = 'delta') AS SELECT id, v FROM '$B/in.csv';\nEXPLAIN ANALYZE SELECT id FROM '$B/d/';", .says = &.{ "log replay (#", "live files: ", "└─ log read (#", "├─ list (#", "entries: " } },
    .{ .script = "EXPLAIN ANALYZE LOAD INTO '$B/d/' WITH (merge_schema = true) UPSERT ON (id) USING changes (sequence_by = id, position = id) AS SELECT id, v FROM '$B/in.csv';", .says = &.{ "log replay (#", "Sink: delta " } },
    .{ .script = "EXPLAIN ANALYZE SELECT g, SUM(v) AS s FROM '$B/pf/' GROUP BY g;", .threads = 4, .says = &.{ "list (#", "footer (#", "reads: " } },
    .{ .script = "EXPLAIN ANALYZE SELECT id FROM '$B/p.parquet' WHERE v > 2;", .threads = 4, .says = &.{"footer (#"} },
    .{ .script = "EXPLAIN ANALYZE SELECT MIN(id) AS lo, MAX(v) AS hi FROM '$B/p.parquet';", .threads = 4, .says = &.{ "Rows read: 0 ", "Path: serial\n", "footer (#1)" } },
    .{ .script = "EXPLAIN ANALYZE SELECT COUNT(*) AS n, SUM(v) AS s FROM '$B/p.parquet' WHERE 1 = 0 AND v > 3;", .threads = 4, .says = &.{ "Rows read: 0 ", "Rows out: 1 ", "limit (#" } },
    .{ .script = "EXPLAIN SELECT MIN(id) AS lo, MAX(v) AS hi FROM '$B/p.parquet';", .threads = 4, .says = &.{"Path: parquet parallel aggregate, unless its footer's statistics answer each MIN and MAX (then serial, reading no row) or it holds one row group"} },
    .{ .script = "EXPLAIN ANALYZE SELECT COUNT(*) AS n, MIN(id) AS lo FROM '$B/pf/';", .threads = 4, .says = &.{ "Rows read: 0 ", "Path: serial\n", "footer (#" } },
    .{ .script = "EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM '$B/pf/*.parquet';", .says = &.{ "Rows read: 0 ", "Path: serial\n", "list (#", "footer (#" } },
    .{ .script = "EXPLAIN SELECT COUNT(*) AS n FROM '$B/pf/';", .threads = 4, .says = &.{"Path: parquet parallel aggregate, unless its files' footers answer the aggregate (then serial, reading no row) or it holds fewer than two Parquet row groups or files"} },
    .{ .script = "EXPLAIN SELECT COUNT(*) AS n FROM '$B/d/';", .threads = 4, .says = &.{"unless it holds fewer than two Parquet row groups or files"}, .never = &.{"footers answer"} },
    .{ .script = "EXPLAIN ANALYZE SELECT COUNT(*) AS n FROM '$B/d/';", .threads = 4, .says = &.{"log replay (#"}, .never = &.{"Rows read: 0 "} },
};

fn count(hay: []const u8, needle: []const u8) usize {
    return std.mem.count(u8, hay, needle);
}

/// Whether the server got no query `printed` does not show: each on a `sent:` line of
/// its own as many times as it went out, a key range's holding the query shown once
/// for them all, and an explained loop's rows that share a plan showing it once.
fn reportShowsAll(a: std.mem.Allocator, printed: []const u8, got: []const []const u8) !bool {
    var ranges = std.array_list.Managed([]const u8).init(a);
    var lines = std.mem.splitScalar(u8, printed, '\n');
    while (lines.next()) |ln| {
        const mark = "sent: once per key range: ";
        const at = std.mem.indexOf(u8, ln, mark) orelse continue;
        try ranges.append(ln[at + mark.len ..]);
    }
    var seen = std.StringHashMap(usize).init(a);
    for (got) |q| (try seen.getOrPutValue(try @import("explain.zig").sentText(a, q), 0)).value_ptr.* += 1;
    var held = true;
    var it = seen.iterator();
    while (it.next()) |e| {
        const shown = count(printed, try msgfmt.allocPrint(a, "sent: {s}\n", .{e.key_ptr.*}));
        if (shown == e.value_ptr.*) continue;
        if (shown >= 1 and std.mem.indexOf(u8, printed, "share this plan") != null) continue;
        const in_range = shown == 0 and for (ranges.items) |r| {
            if (std.mem.indexOf(u8, e.key_ptr.*, r) != null) break true;
        } else false;
        if (in_range) continue;
        std.debug.print("sent {d}x, shown {d}x: {s}\n", .{ e.value_ptr.*, shown, e.key_ptr.* });
        held = false;
    }
    return held;
}

test "the report shows every query the server got, once, on its scan or in a tree of its own" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try tmp.dir.writeFile(.{ .sub_path = "in.csv", .data = "id,g,v\n1,a,1\n2,b,2\n3,c,3\n" });
    try tmp.dir.writeFile(.{ .sub_path = "twice.csv", .data = "g\na\na\nb\nb\nc\nc\n" });
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 1000, 100);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p1.parquet" }), 100, 1000);
    try tmp.dir.makeDir("pf");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "pf", "a.parquet" }), 100, 50);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "pf", "b.parquet" }), 100, 50);

    const Col = @import("../../testing/postgres_fake.zig").Col;
    const cols = [_]Col{ .{ .name = "id", .oid = 20 }, .{ .name = "g" }, .{ .name = "v", .oid = 20 } };
    const rows = try pgRows(a);
    const cat_cols = [_]Col{ .{ .name = "tname" }, .{ .name = "tag" } };
    const cat_rows = [_][]const ?[]const u8{ &.{ "t", "a" }, &.{ "t2", "b" } };
    const tables = [_]Table{
        .{ .name = "t", .cols = &cols, .rows = rows, .key = "id", .est_rows = 3_000_000 },
        .{ .name = "t2", .cols = &cols, .rows = rows, .key = "id", .est_rows = 3_000_000 },
        .{ .name = "catalog", .cols = &cat_cols, .rows = &cat_rows },
    };
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();
    const conn = try msgfmt.allocPrint(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');\n", .{srv.port()});

    var held = true;
    for (report_cases) |c| {
        const before = (try srv.received(a)).len;
        const script = try msgfmt.allocPrint(a, "{s}{s}", .{ conn, try std.mem.replaceOwned(u8, a, c.script, "$B", base) });
        const printed = try printedBy(a, tmp.dir, script, c.threads, c.explain);
        const got = (try srv.received(a))[before..];
        var ok = try reportShowsAll(a, printed, got);
        for (c.says) |s| if (std.mem.indexOf(u8, printed, s) == null) {
            std.debug.print("missing: {s}\n", .{s});
            ok = false;
        };
        for (c.never) |s| if (std.mem.indexOf(u8, printed, s) != null) {
            std.debug.print("unwanted: {s}\n", .{s});
            ok = false;
        };
        if (!ok) std.debug.print("{s}\n{s}\n", .{ c.script, printed });
        held = ok and held;
    }
    try testing.expect(held);
}

test "a union and each join after it ask their tables only for the columns the query takes" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");

    const Col = @import("../../testing/postgres_fake.zig").Col;
    const head_cols = [_]Col{ .{ .name = "resp" }, .{ .name = "dept" }, .{ .name = "unused_h" }, .{ .name = "deleted" } };
    const head_rows = [_][]const ?[]const u8{&.{ "1", "d", "x", "" }};
    const emp_cols = [_]Col{ .{ .name = "mat" }, .{ .name = "nome" }, .{ .name = "depto" }, .{ .name = "unused_e" }, .{ .name = "deleted" } };
    const emp_rows = [_][]const ?[]const u8{&.{ "1", "n", "d", "x", "" }};
    const cat_cols = [_]Col{ .{ .name = "tname" }, .{ .name = "tag" } };
    const cat_rows = [_][]const ?[]const u8{ &.{ "h1", "a" }, &.{ "h2", "b" } };
    const tables = [_]Table{
        .{ .name = "h1", .cols = &head_cols, .rows = &head_rows },
        .{ .name = "h2", .cols = &head_cols, .rows = &head_rows },
        .{ .name = "emp", .cols = &emp_cols, .rows = &emp_rows },
        .{ .name = "catalog", .cols = &cat_cols, .rows = &cat_rows },
    };
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();
    const script = try msgfmt.allocPrint(a,
        \\CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');
        \\LOAD INTO '{s}/out.csv' AS
        \\WITH h AS (
        \\  SELECT resp, dept, grp FROM EACH TABLE OF (pg.QUERY($$SELECT "tname", "tag" FROM catalog$$)) AS (tname, grp)
        \\  WITH (schema_from = 'h1')
        \\  WHERE trim(resp) <> '' AND deleted <> '*'
        \\),
        \\s AS (
        \\  SELECT h.grp, e.mat, e.nome, m.nome AS boss
        \\  FROM h
        \\  INNER JOIN pg.public.emp AS e ON trim(e.depto) = trim(h.dept) AND e.deleted <> '*'
        \\  LEFT JOIN pg.public.emp AS m ON trim(m.mat) = trim(h.resp) AND m.deleted <> '*'
        \\)
        \\SELECT * FROM s;
    , .{ srv.port(), base });
    const printed = try printedBy(a, tmp.dir, script, 1, false);
    errdefer std.debug.print("{s}\n", .{printed});
    const got = try srv.received(a);
    var bad = false;
    var late_reads: usize = 0;
    for (got) |q| {
        if (std.mem.indexOf(u8, q, "1 = 0") != null or std.mem.indexOf(u8, q, "catalog") != null or std.mem.indexOf(u8, q, "pg_attribute") != null) continue;
        late_reads += 1;
        if (std.mem.indexOf(u8, q, "SELECT *") == null and std.mem.indexOf(u8, q, "unused_") == null) continue;
        std.debug.print("reads more than it takes: {s}\n", .{q});
        bad = true;
    }
    try testing.expect(!bad);
    try testing.expectEqual(@as(usize, 4), late_reads);
    var seen = std.StringHashMap(void).init(a);
    for (got) |q| if (std.mem.indexOf(u8, q, "1 = 0") != null) {
        if ((try seen.getOrPut(q)).found_existing) {
            std.debug.print("asked twice: {s}\n", .{q});
            bad = true;
        }
    };
    try testing.expect(!bad);
    try testing.expectEqualStrings("grp,mat,nome,boss\nb,1,n,n\na,1,n,n\n", try sortedOut(a, tmp.dir));
}

test "a parallel map and join reads from its head file only the columns the stages after the join take" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 1000, 100);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "k.parquet" }), 10, 100);

    const q = try msgfmt.allocPrint(a, "SELECT p.id, k.v FROM '{s}/p.parquet' p JOIN '{s}/k.parquet' k ON p.v = k.id AND p.id > k.v * 100", .{ base, base });
    const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q }), 4, true);
    errdefer std.debug.print("{s}\n", .{printed});
    const at = std.mem.indexOf(u8, printed, "Path: ").? + "Path: ".len;
    try testing.expectEqualStrings("parquet parallel map+join", try head(a, printed[at .. at + std.mem.indexOfScalar(u8, printed[at..], '\n').?]));
    try testing.expect(std.mem.indexOf(u8, printed, "Columns read: 4 of 6") != null);

    _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS SELECT COUNT(*) AS n, SUM(id) AS s, SUM(v) AS t FROM ({s}) j;", .{ base, q }), 4, false);
    try testing.expectEqualStrings("n,s,t\n549,356400,1650\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
}

/// The file descriptors this process holds open.
fn openFds() !usize {
    var dir = try std.fs.openDirAbsolute("/proc/self/fd", .{ .iterate = true });
    defer dir.close();
    var n: usize = 0;
    var it = dir.iterate();
    while (try it.next()) |_| n += 1;
    return n;
}

test "a COUNT(*), MIN or MAX a Parquet footer answers closes the file it read, serially and on lanes" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 1000, 100);

    const queries = [_][]const u8{ "SELECT MIN(id) AS lo, MAX(v) AS hi FROM '$B/p.parquet'", "SELECT COUNT(*) AS n FROM '$B/p.parquet'" };
    const scripts = try a.alloc([]const u8, queries.len);
    for (queries, scripts) |q, *s| s.* = try std.mem.replaceOwned(u8, a, try msgfmt.allocPrint(a, "LOAD INTO '$B/out.csv' AS {s};", .{q}), "$B", base);
    _ = try printedBy(a, tmp.dir, scripts[0], 4, false);
    const before = try openFds();
    for (0..5) |_| for (scripts) |s| for ([_]usize{ 1, 4 }) |threads| {
        _ = try printedBy(a, tmp.dir, s, threads, false);
    };
    try testing.expectEqual(before, try openFds());
    try testing.expectEqualStrings("n\n1000\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
}

/// The footer reads EXPLAIN ANALYZE counts in `printed`.
fn footerReads(printed: []const u8) !usize {
    const at = std.mem.indexOf(u8, printed, "footer (#") orelse return error.TestUnexpectedResult;
    const mark = "reads: ";
    const from = (std.mem.indexOfPos(u8, printed, at, mark) orelse return error.TestUnexpectedResult) + mark.len;
    const end = std.mem.indexOfAnyPos(u8, printed, from, " \n") orelse printed.len;
    return std.fmt.parseInt(usize, printed[from..end], 10);
}

test "a MIN and MAX a Parquet footer answers on lanes reads the footer as often as at -j 1: the serial answer takes what the lanes' look found" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 1000, 100);

    const explained = try msgfmt.allocPrint(a, "EXPLAIN ANALYZE SELECT MIN(id) AS lo, MAX(v) AS hi FROM '{s}/p.parquet';", .{base});
    const serial = try printedBy(a, tmp.dir, explained, 1, true);
    const lanes = try printedBy(a, tmp.dir, explained, 4, true);
    errdefer std.debug.print("{s}\n{s}\n", .{ serial, lanes });
    try testing.expect(std.mem.indexOf(u8, lanes, "Path: serial\n") != null);
    try testing.expectEqual(try footerReads(serial), try footerReads(lanes));

    _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{0s}/out.csv' AS SELECT MIN(id) AS lo, MAX(v) AS hi, COUNT(*) AS n FROM '{0s}/p.parquet';", .{base}), 4, false);
    try testing.expectEqualStrings("lo,hi,n\n0,9,1000\n", try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
}

test "the joins held before a turned last join choose their sides by the rule every join takes, and turn their own last join, as EXPLAIN ANALYZE shows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "big.parquet" }), 300_000, 10_000);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "mid.parquet" }), 40_000, 1000);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "wide.parquet" }), 300_000, 10_000);
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "cv,seg,nk\n0,x,0\n1,y,1\n2,x,1\n3,y,1\n4,x,1\n5,y,1\n6,x,1\n7,y,1\n8,x,1\n9,y,1\n" });
    try tmp.dir.writeFile(.{ .sub_path = "n.csv", .data = "nk,name\n0,n0\n1,n1\n" });

    const q3 = "SELECT o.g, COUNT(*) AS n, SUM(b.v) AS t FROM '$B/c.csv' c JOIN '$B/mid.parquet' o ON o.v = c.cv$W JOIN '$B/big.parquet' b ON b.id = o.id WHERE c.seg = 'x' GROUP BY o.g";
    const four = "SELECT o.g, COUNT(*) AS n, SUM(b.v) AS t FROM '$B/n.csv' n JOIN '$B/c.csv' c ON c.nk = n.nk WITH (join_order = 'written') JOIN '$B/wide.parquet' o ON o.v = c.cv$W JOIN '$B/big.parquet' b ON b.id = o.id WHERE n.name = 'n0' GROUP BY o.g";
    const Want = struct { q: []const u8, w: []const u8, held: usize };
    for ([_]Want{
        .{ .q = q3, .w = "", .held = 2 },
        .{ .q = q3, .w = " WITH (join_order = 'written')", .held = 1 },
        .{ .q = four, .w = "", .held = 2 },
        .{ .q = four, .w = " WITH (join_order = 'written')", .held = 1 },
    }) |c| {
        const q = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, c.q, "$W", c.w), "$B", base);
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q }), 4, true);
        errdefer std.debug.print("{s}\n", .{printed});
        try testing.expect(std.mem.indexOf(u8, printed, "read into memory first") != null);
        try testing.expectEqual(c.held, std.mem.count(u8, printed, "build: left"));
    }
    var want: ?[]const u8 = null;
    for ([_][]const u8{ " WITH (join_order = 'written')", "" }) |w| for ([_]usize{ 1, 4 }) |threads| {
        const q = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, four, "$W", w), "$B", base);
        _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s} ORDER BY o.g;", .{ base, q }), threads, false);
        const got = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
        if (want) |x| try testing.expectEqualStrings(x, got) else want = got;
    };
    try testing.expect(std.mem.count(u8, want.?, "\n") == 2);
}

test "a Delta or Iceberg table turns a join around as a Parquet file does, its rows estimated from its log, and gives the same rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "big.parquet" }), 300_000, 10_000);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "mid.parquet" }), 40_000, 1000);
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "cv,seg\n0,x\n1,y\n2,x\n3,y\n4,x\n5,y\n6,x\n7,y\n8,x\n9,y\n" });
    const load = "LOAD INTO '$B/bd/' WITH (format = 'delta') AS SELECT * FROM '$B/big.parquet';\nLOAD INTO '$B/bi/' WITH (format = 'iceberg') AS SELECT * FROM '$B/big.parquet';";
    _ = try printedBy(a, tmp.dir, try std.mem.replaceOwned(u8, a, load, "$B", base), 1, false);
    const q = "SELECT o.g, COUNT(*) AS n, SUM(b.v) AS t FROM '$B/c.csv' c JOIN '$B/mid.parquet' o ON o.v = c.cv JOIN $T b ON b.id = o.id WHERE c.seg = 'x' GROUP BY o.g";
    var want: ?[]const u8 = null;
    for ([_][]const u8{ "'$B/big.parquet'", "'$B/bd/'", "'$B/bi/'" }) |t| {
        const text = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, q, "$T", t), "$B", base);
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, text }), 4, true);
        errdefer std.debug.print("{s}\n", .{printed});
        try testing.expect(std.mem.indexOf(u8, printed, "that join turned around") != null);
        _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s} ORDER BY o.g;", .{ base, text }), 4, false);
        const got = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
        if (want) |x| try testing.expectEqualStrings(x, got) else want = got;
    }
}

/// `out.csv`'s header and its rows in reverse order, the order of the rows being a
/// union's, so a test reads one spelling of them.
fn sortedOut(a: std.mem.Allocator, dir: std.fs.Dir) ![]const u8 {
    const text = try dir.readFileAlloc(a, "out.csv", 1 << 20);
    const nl = std.mem.indexOfScalar(u8, text, '\n').?;
    var rows = std.array_list.Managed([]const u8).init(a);
    var it = std.mem.splitScalar(u8, std.mem.trimRight(u8, text[nl + 1 ..], "\n"), '\n');
    while (it.next()) |r| try rows.append(r);
    std.sort.pdq([]const u8, rows.items, {}, struct {
        fn gt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, y, x);
        }
    }.gt);
    var out = std.array_list.Managed(u8).init(a);
    try out.appendSlice(text[0 .. nl + 1]);
    for (rows.items) |r| {
        try out.appendSlice(r);
        try out.append('\n');
    }
    return out.items;
}

test "the report counts an HTTP read's pages on its scan, and shows no query value" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const http_fake = @import("../../testing/http_fake.zig");
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        http_fake.FakeServer.reply("200 OK", "", "[{\"id\":1}]"),
        http_fake.FakeServer.reply("200 OK", "", "[{\"id\":2}]"),
        http_fake.FakeServer.reply("200 OK", "", "[]"),
    });
    defer srv.stop();
    const url = try srv.url(a, "/items?token=hidden");
    const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LET n = 1;\nEXPLAIN ANALYZE SELECT * FROM HTTP('{s}') WITH (paginate = 'page');", .{url}), 1, false);
    errdefer std.debug.print("{s}\n", .{printed});
    try testing.expect(std.mem.indexOf(u8, printed, "pages: 3") != null);
    try testing.expect(std.mem.indexOf(u8, printed, "token=...") != null);
    try testing.expect(std.mem.indexOf(u8, printed, "hidden") == null);
}

test "a key range typed otherwise than the probe fails its lane, on every split path" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try tmp.dir.writeFile(.{ .sub_path = "k.csv", .data = "g,label\na,A\nb,B\nc,C\n" });

    const cols = [_]@import("../../testing/postgres_fake.zig").Col{ .{ .name = "id", .oid = 20 }, .{ .name = "g" }, .{ .name = "v", .oid = 20 } };
    const tables = [_]Table{.{ .name = "t", .cols = &cols, .rows = try pgRows(a), .key = "id", .est_rows = 3_000_000 }};
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();
    srv.retype_on = " >= ";
    srv.retype_oid = 701;

    const queries = [_][]const u8{
        "SELECT id, v FROM pg.public.t WHERE v > 1",
        "SELECT t.id, k.label FROM pg.public.t t JOIN '$B/k.csv' k ON t.g = k.g",
        "SELECT g, COUNT(*) AS n FROM pg.public.t GROUP BY g",
    };
    for (queries) |q| {
        const script = try msgfmt.allocPrint(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');\nLOAD INTO '{s}/out.csv' SPLIT BY (id) AS {s};", .{ srv.port(), base, try std.mem.replaceOwned(u8, a, q, "$B", base) });
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const prog = try parser.parseSource(a, script, &pd);
        var diag = env_mod.Diag{};
        var out = try Capture.begin(tmp.dir, std.posix.STDOUT_FILENO, "stdout.txt");
        var err = try Capture.begin(tmp.dir, std.posix.STDERR_FILENO, "stderr.txt");
        const res = run(testing.allocator, prog, .{ .threads = 4, .log = .{ .quiet = true, .summary = .none } }, &diag);
        const printed = try err.end(a);
        _ = try out.end(a);
        if (res) |_| {
            std.debug.print("{s}\n{s}\n", .{ q, printed });
            return error.TestExpectedError;
        } else |e| {
            testing.expectEqual(error.SplitSchemaChanged, e) catch |x| {
                std.debug.print("{s}\n{s}\n{s}\n", .{ q, diag.msg, printed });
                return x;
            };
            try testing.expect(std.mem.indexOf(u8, diag.msg, "as float, the probe as") != null);
        }
    }
}

test "a split-parallel union shown on stdout is one result, as the serial union is" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();

    const cols = [_]@import("../../testing/postgres_fake.zig").Col{ .{ .name = "id", .oid = 20 }, .{ .name = "g" }, .{ .name = "v", .oid = 20 } };
    const rows = (try pgRows(a))[0..3];
    const tables = [_]Table{
        .{ .name = "t", .cols = &cols, .rows = rows, .key = "id", .est_rows = 3_000_000 },
        .{ .name = "t2", .cols = &cols, .rows = rows, .key = "id", .est_rows = 3_000_000 },
    };
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();

    const script = try msgfmt.allocPrint(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');\nSELECT 'a' AS tag, t.* FROM pg.public.t t UNION ALL BY NAME SELECT 'b' AS tag, t.* FROM pg.public.t2 t;", .{srv.port()});
    for ([_]usize{ 1, 4 }) |threads| {
        var pd: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
        const prog = try parser.parseSource(a, script, &pd);
        var diag = env_mod.Diag{};
        var out = try Capture.begin(tmp.dir, std.posix.STDOUT_FILENO, "stdout.txt");
        var err = try Capture.begin(tmp.dir, std.posix.STDERR_FILENO, "stderr.txt");
        const res = run(testing.allocator, prog, .{ .threads = threads, .log = .{ .quiet = true, .summary = .none } }, &diag);
        const printed = try err.end(a);
        const shown = try out.end(a);
        _ = res catch |e| {
            std.debug.print("{s}\n{s}\n", .{ diag.msg, printed });
            return e;
        };
        testing.expect(std.mem.count(u8, shown, "tag  id") == 1 and std.mem.count(u8, shown, " rows)") == 1 and
            std.mem.indexOf(u8, shown, "a    1") != null and std.mem.indexOf(u8, shown, "b    1") != null) catch |e| {
            std.debug.print("-j {d}:\n{s}\n", .{ threads, shown });
            return e;
        };
    }
}

test "a filtered join turns around alike over local files, the objects of a store and their local copies" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const copies = @import("../../store/copies.zig");
    const copies_refresh = @import("../../store/copies_refresh.zig");
    var srv: @import("../../testing/http_fake.zig").BucketServer = undefined;
    try srv.start(testing.allocator);
    defer srv.stop();
    try srv.use(a);
    var views: [2]copies_refresh.View = undefined;
    for ([_][]const u8{ "big.parquet", "wide.parquet" }, &views) |name, *v| {
        const file = try std.fs.path.join(a, &.{ base, name });
        try writeParquet(a, file, 300_000, 10_000);
        try srv.put(name, try tmp.dir.readFileAlloc(a, name, 64 << 20));
        v.* = .{ .name = name, .path = try msgfmt.allocPrint(a, "s3://buck/{s}", .{name}), .every_ms = 60_000 };
    }
    defer copies.stop();
    defer copies_refresh.disallow();
    const q = "SELECT w.g, COUNT(*) AS n, SUM(w.id) AS t FROM '$P/big.parquet' b JOIN '$P/wide.parquet' w ON b.id = w.id WHERE b.v = 3 GROUP BY w.g";
    var want: ?[]const u8 = null;
    for ([_][]const u8{ base, "s3://buck", "s3://buck" }, 0..) |from, i| {
        if (i == 2) {
            try copies.use(testing.allocator, try std.fs.path.join(a, &.{ base, "store" }));
            copies_refresh.allow(0, 60_000);
            for (try copies_refresh.refresh(a, &views, &.{ views[0].path, views[1].path })) |r| try testing.expect(r.outcome == .copied);
            copies.beginRun();
        }
        const here = try std.mem.replaceOwned(u8, a, q, "$P", from);
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, here }), 4, true);
        errdefer std.debug.print("{s}\n", .{printed});
        try testing.expect(std.mem.indexOf(u8, printed, "that join turned around") != null);
        _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s} ORDER BY w.g;", .{ base, here }), 4, false);
        const got = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
        if (want) |x| try testing.expectEqualStrings(x, got) else want = got;
    }
    try testing.expectEqual(copies.Counts{ .copy = 2 }, copies.counts().?);
}

test "a sort or top-N over a join prints the same rows in the same order at every -j, ties included, whichever side is held" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "big.parquet" }), 200_000, 10_000);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "small.parquet" }), 20_000, 1000);
    const joined = [_]struct { []const u8, []const u8 }{
        .{ "SELECT b.id, s.id AS sid FROM '$B/big.parquet' b JOIN '$B/small.parquet' s ON s.id = b.id WHERE b.id % 7 > 0 ORDER BY b.v DESC", "sort over joins" },
        .{ "SELECT b.id, s.id AS sid FROM '$B/big.parquet' b JOIN (SELECT * FROM '$B/small.parquet' WHERE id % 40 = 3) s ON s.v = b.v ORDER BY s.v LIMIT 5000", "top-n over joins" },
        .{ "SELECT b.id FROM '$B/big.parquet' b LEFT JOIN '$B/small.parquet' s ON s.id = b.id WHERE s.id IS NULL ORDER BY b.v LIMIT 700", "top-n over joins" },
        .{ "SELECT s.id, b.id AS bid FROM '$B/small.parquet' s JOIN '$B/big.parquet' b ON b.id = s.id ORDER BY s.v LIMIT 900", "with the left side's keys" },
        .{ "SELECT b.id FROM '$B/big.parquet' b WHERE EXISTS (SELECT 1 FROM '$B/small.parquet' s WHERE s.id = b.id AND s.v = 2) ORDER BY b.v DESC, b.g LIMIT 1000", "top-n over joins" },
    };
    for (joined) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        const q = try std.mem.replaceOwned(u8, a, c[0], "$B", base);
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q }), 4, true);
        errdefer std.debug.print("{s}\n", .{printed});
        try testing.expect(std.mem.indexOf(u8, printed, c[1]) != null);
        var want: ?[]const u8 = null;
        for ([_]usize{ 1, 2, 4, 7 }) |threads| {
            _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q }), threads, false);
            const got = try tmp.dir.readFileAlloc(a, "out.csv", 16 << 20);
            if (want) |x| try testing.expect(std.mem.eql(u8, x, got)) else want = got;
        }
        try testing.expect(std.mem.count(u8, want.?, "\n") > 500);
    }
}

test "a chain of joins reads each large file for the few rows the joins before it leave, the rows and their order the written chain's" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{ "a.parquet", "b.parquet", "c.parquet" }) |n| try writeParquet(a, try std.fs.path.join(a, &.{ base, n }), 200_000, 10_000);
    const chains = [_]struct { []const u8, usize }{
        .{ "SELECT a.id, b.v, c.g FROM '$B/a.parquet' a JOIN '$B/b.parquet' b ON b.id = a.id$W JOIN '$B/c.parquet' c ON c.id = b.id$W WHERE a.v = 3 AND a.id < 20000 ORDER BY b.v DESC, a.id LIMIT 500", 2 },
        .{ "SELECT a.id, b.v, c.g FROM '$B/a.parquet' a JOIN '$B/b.parquet' b ON b.id = a.id$W LEFT JOIN '$B/c.parquet' c ON c.id = a.id AND c.v = 3$W WHERE a.v = 3 AND a.id < 20000 ORDER BY a.id", 2 },
        .{ "SELECT a.id, b.g FROM '$B/a.parquet' a JOIN '$B/b.parquet' b ON b.id = a.id$W WHERE a.v = 3 AND a.id < 20000", 1 },
        .{ "SELECT a.id, b.g FROM '$B/a.parquet' a JOIN '$B/b.parquet' b ON b.id = a.id$W WHERE a.v > 0", 0 },
    };
    for (chains) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        const here = try std.mem.replaceOwned(u8, a, c[0], "$B", base);
        const q = try std.mem.replaceOwned(u8, a, here, "$W", "");
        const plain = try std.mem.replaceOwned(u8, a, here, "$W", " WITH (key_pushdown = false, join_order = 'written')");
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q }), 4, true);
        errdefer std.debug.print("{s}\n", .{printed});
        try testing.expectEqual(c[1], std.mem.count(u8, printed, "semi on "));
        var want: ?[]const u8 = null;
        for ([_][]const u8{ plain, q, q, q }, [_]usize{ 1, 1, 2, 4 }) |x, threads| {
            _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, x }), threads, false);
            const got = try tmp.dir.readFileAlloc(a, "out.csv", 64 << 20);
            if (want) |w| try testing.expect(std.mem.eql(u8, w, got)) else want = got;
        }
        try testing.expect(std.mem.count(u8, want.?, "\n") > 500);
    }
}

/// The rows each join of a printed plan held, in the order it prints them.
fn heldBy(a: std.mem.Allocator, printed: []const u8) ![]const u8 {
    var out = std.array_list.Managed(u8).init(a);
    var it = std.mem.splitSequence(u8, printed, "build rows: ");
    _ = it.next();
    while (it.next()) |x| {
        try out.appendSlice(x[0..std.mem.indexOfAny(u8, x, " \n").?]);
        try out.append(' ');
    }
    return out.items;
}

test "a join's side is read for the keys a join before it on the same key holds, unless it hands on its unmatched rows, and the rows are the written plan's" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{ "big.parquet", "b.parquet", "s.parquet" }, [_]usize{ 150_000, 60_000, 3_000 }) |n, rows|
        try writeParquet(a, try std.fs.path.join(a, &.{ base, n }), rows, if (rows > 3_000) 10_000 else 1_000);
    const Case2 = struct { from: []const u8, held: []const u8, b: []const u8 = "b.v", narrowed: bool = true };
    const over_big = "'$B/big.parquet' a JOIN '$B/s.parquet' s ON s.id = a.id$W ";
    const over_s = "'$B/s.parquet' s JOIN '$B/big.parquet' a ON a.id = s.id ";
    for ([_]Case2{
        .{ .from = over_big ++ "JOIN '$B/b.parquet' b ON b.id = a.id$W", .held = "3.0K " },
        .{ .from = over_big ++ "JOIN '$B/b.parquet' b ON b.id = s.id$W", .held = "3.0K " },
        .{ .from = over_big ++ "JOIN '$B/b.parquet' b ON b.v = a.v AND b.id = s.id$W", .held = "3.0K " },
        .{ .from = over_big ++ "LEFT JOIN '$B/b.parquet' b ON b.id = a.id AND b.v > 2$W", .held = "2.1K " },
        .{ .from = over_big ++ "RIGHT JOIN '$B/b.parquet' b ON b.id = a.id$W", .held = "60.0K ", .narrowed = false },
        .{ .from = over_big ++ "FULL JOIN '$B/b.parquet' b ON b.id = a.id$W", .held = "60.0K ", .narrowed = false },
        .{ .from = over_big ++ "WHERE EXISTS (SELECT 1 FROM '$B/b.parquet' b WHERE b.id = a.id AND b.v < 3)", .held = "900 ", .b = "a.v" },
        .{ .from = over_big ++ "WHERE NOT EXISTS (SELECT 1 FROM '$B/b.parquet' b WHERE b.id = a.id AND b.v < 3)", .held = "900 ", .b = "a.v" },
        .{ .from = over_big ++ "WHERE a.id NOT IN (SELECT b.id FROM '$B/b.parquet' b WHERE b.v < 3)", .held = "18.0K ", .b = "a.v", .narrowed = false },
        .{ .from = "'$B/big.parquet' a JOIN '$B/s.parquet' s ON s.id = a.id AND s.v = a.v$W JOIN '$B/b.parquet' b ON b.id = a.id$W", .held = "60.0K ", .narrowed = false },
        .{ .from = "'$B/big.parquet' a LEFT JOIN '$B/s.parquet' s ON s.id = a.id$W JOIN '$B/b.parquet' b ON b.id = a.id$W", .held = "60.0K ", .narrowed = false },
        .{ .from = "(SELECT s.id AS sid, t.id, t.v FROM (SELECT * FROM '$B/big.parquet' a JOIN '$B/s.parquet' s ON s.id = a.id$W) t JOIN (SELECT id AS k, id + 20000 AS id FROM '$B/s.parquet') s ON s.k = t.id$W) a JOIN '$B/b.parquet' b ON b.id = a.sid$W", .held = "60.0K ", .narrowed = false },
        .{ .from = over_s ++ "JOIN '$B/b.parquet' b ON b.id = a.id$W", .held = "3.0K 3.0K " },
        .{ .from = over_s ++ "LEFT JOIN '$B/b.parquet' b ON b.id = s.id AND b.v = a.v$W", .held = "3.0K 3.0K " },
    }) |c| {
        errdefer std.debug.print("{s}\n", .{c.from});
        const q = try std.mem.replaceOwned(u8, a, try msgfmt.allocPrint(a, "SELECT COUNT(*) AS n, SUM(a.id) AS i, SUM({s}) AS v FROM {s}", .{ c.b, c.from }), "$B", base);
        const wired = try std.mem.replaceOwned(u8, a, q, "$W", "");
        const plain = try std.mem.replaceOwned(u8, a, q, "$W", " WITH (runtime_filter = false, join_order = 'written')");
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, wired }), 4, true);
        errdefer std.debug.print("{s}\n", .{printed});
        const held = try heldBy(a, printed);
        try testing.expect(std.mem.startsWith(u8, held, c.held));
        if (c.narrowed) try testing.expectEqual(0, count(printed, "<probe> runtime filter") + count(printed, "rows checked: 0 "));
        for ([_][]const u8{ "s.parquet", "big.parquet", "b.parquet" }) |n| try testing.expect(count(printed, try msgfmt.allocPrint(a, "/{s}\n", .{n})) > 0);
        var want: ?[]const u8 = null;
        for ([_][]const u8{ plain, wired, wired }, [_]usize{ 1, 1, 4 }) |x, threads| {
            _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, x }), threads, false);
            const got = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10);
            if (want) |w| try testing.expectEqualStrings(w, got) else want = got;
        }
    }
}

test "placing the filters and joins of a statement opens each of its files a few times, however many names it places" {
    const filememo = @import("../analyze/filememo.zig");
    const was = filememo.settled;
    filememo.settled = 0;
    defer filememo.settled = was;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{ "a", "b", "c", "d", "e" }) |n| {
        const fields = try a.dupe(types.Schema.Field, pq_schema.fields);
        for (fields) |*f| f.name = try msgfmt.allocPrint(a, "{s}_{s}", .{ n, f.name });
        try writeParquetAs(a, try msgfmt.allocPrint(a, "{s}/{s}.parquet", .{ base, n }), &.{ .fields = fields }, 200, 100);
    }
    const q = "SELECT a_g, COUNT(*) AS n, SUM(e_v) AS s FROM '$B/a.parquet', '$B/b.parquet', '$B/c.parquet', '$B/d.parquet', '$B/e.parquet' WHERE a_id = b_id AND b_id = c_id AND c_id = d_id AND d_id = e_id AND a_v < 5 AND b_v < 6 AND c_v < 7 AND d_v < 8 GROUP BY a_g";
    const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, try std.mem.replaceOwned(u8, a, q, "$B", base) }), 4, true);
    errdefer std.debug.print("{s}\n", .{printed});
    try testing.expect(try footerReads(printed) <= 5 * 6);
}

test "rows held in memory before a turned join or a semi join keep each table's column of a shared name its own, whichever the query names first" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    for ([_][]const u8{ "x.parquet", "y.parquet", "big.parquet" }, [_]usize{ 40_000, 3_000, 300_000 }) |n, rows|
        try writeParquet(a, try std.fs.path.join(a, &.{ base, n }), rows, 10_000);
    const pair = "'$B/x.parquet' x JOIN (SELECT id * 10 AS id, id AS k, g, v FROM '$B/y.parquet') y ON x.id = y.k ";
    const over_big = pair ++ "JOIN '$B/big.parquet' b ON b.id = y.k";
    const semis = pair ++ "WHERE y.id IN (SELECT id FROM '$B/big.parquet' WHERE v < 9) AND x.id IN (SELECT id FROM '$B/big.parquet' WHERE v < 4)";
    for ([_]struct { []const u8, []const u8 }{
        .{ "SELECT SUM(x.id) AS xs, SUM(y.id) AS ys, COUNT(*) AS n FROM " ++ over_big, "xs,ys,n\n4498500,44985000,3000\n" },
        .{ "SELECT SUM(y.id) AS ys, SUM(x.id) AS xs, COUNT(*) AS n FROM " ++ over_big, "ys,xs,n\n44985000,4498500,3000\n" },
        .{ "SELECT y.id % 20 AS k, MAX(x.id) AS xm, MAX(y.id) AS ym FROM " ++ over_big ++ " GROUP BY 1 ORDER BY 1", "k,xm,ym\n0,2998,29980\n10,2999,29990\n" },
        .{ "SELECT SUM(y.id) AS ys, SUM(x.id) AS xs, COUNT(*) AS n FROM " ++ semis, "ys,xs,n\n17958000,1795800,1200\n" },
        .{ "SELECT SUM(x.id) AS xs, SUM(y.id) AS ys, COUNT(*) AS n FROM " ++ semis, "xs,ys,n\n1795800,17958000,1200\n" },
    }) |c| for ([_]usize{ 1, 4 }) |threads| {
        errdefer std.debug.print("-j{d} {s}\n", .{ threads, c[0] });
        const q = try std.mem.replaceOwned(u8, a, c[0], "$B", base);
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q }), threads, true);
        try testing.expect(std.mem.indexOf(u8, printed, "read into memory first") != null);
        _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q }), threads, false);
        try testing.expectEqualStrings(c[1], try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10));
    };
}

test "a join written with bare names, its keys in the WHERE or not, holds the sides the one with every name written out does and gives its rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const sizes = [_]usize{ 100_000, 100_000, 3_000, 10 };
    for ([_][]const u8{ "a", "c", "d", "e" }, sizes) |n, rows| {
        const fields = try a.dupe(types.Schema.Field, pq_schema.fields);
        for (fields) |*f| f.name = try msgfmt.allocPrint(a, "{s}_{s}", .{ n, f.name });
        const file = try msgfmt.allocPrint(a, "{s}/{s}.parquet", .{ base, n });
        try writeParquetAs(a, file, &.{ .fields = fields }, rows, 10_000);
    }
    const Pair = struct { bare: []const u8, full: []const u8, held: []const u8 };
    const pairs = [_]Pair{
        .{
            .bare = "SELECT d_g, COUNT(a_id) AS n FROM '$B/d.parquet' LEFT JOIN '$B/a.parquet' ON d_id = a_id AND a_v = 3 GROUP BY d_g ORDER BY d_g",
            .full = "SELECT d.d_g, COUNT(a.a_id) AS n FROM '$B/d.parquet' d LEFT JOIN '$B/a.parquet' a ON d.d_id = a.a_id AND a.a_v = 3 GROUP BY d.d_g ORDER BY d.d_g",
            .held = "3.0K ",
        },
        .{
            .bare = "SELECT SUM(a_id) AS s FROM '$B/a.parquet', '$B/d.parquet' d WHERE a_id = d_id AND d_v = 3 AND a_v >= (SELECT AVG(c_v) FROM '$B/c.parquet' WHERE c_id = d.d_id)",
            .full = "SELECT SUM(a.a_id) AS s FROM '$B/a.parquet' a JOIN '$B/d.parquet' d ON a.a_id = d.d_id WHERE d.d_v = 3 AND a.a_v >= (SELECT AVG(c.c_v) FROM '$B/c.parquet' c WHERE c.c_id = d.d_id)",
            .held = "300 300 300 ",
        },
        .{
            .bare = "SELECT e_g, COUNT(*) AS n FROM '$B/d.parquet', '$B/a.parquet', '$B/c.parquet', '$B/e.parquet' WHERE d_id = a_id AND c_id = a_id AND c_v = e_id AND d_v = e_id AND a_v < 5 GROUP BY e_g ORDER BY e_g",
            .full = "SELECT e.e_g, COUNT(*) AS n FROM '$B/d.parquet' d JOIN '$B/a.parquet' a ON d.d_id = a.a_id JOIN '$B/c.parquet' c ON c.c_id = a.a_id JOIN '$B/e.parquet' e ON c.c_v = e.e_id AND d.d_v = e.e_id WHERE a.a_v < 5 GROUP BY e.e_g ORDER BY e.e_g",
            .held = "10 3.0K 3.0K ",
        },
        .{
            .bare = "WITH x AS (SELECT * FROM '$B/d.parquet' LEFT JOIN '$B/a.parquet' ON d_id = a_id AND a_v = 3) SELECT d_g, COUNT(a_id) AS n FROM x WHERE d_id > 5 GROUP BY d_g ORDER BY d_g",
            .full = "WITH x AS (SELECT * FROM '$B/d.parquet' d LEFT JOIN '$B/a.parquet' a ON d.d_id = a.a_id AND a.a_v = 3) SELECT d_g, COUNT(a_id) AS n FROM x WHERE d_id > 5 GROUP BY d_g ORDER BY d_g",
            .held = "3.0K ",
        },
    };
    for (pairs) |p| {
        errdefer std.debug.print("{s}\n", .{p.bare});
        var want: ?[]const u8 = null;
        for ([_][]const u8{ p.full, p.bare }) |given| {
            const q = try std.mem.replaceOwned(u8, a, given, "$B", base);
            const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q }), 4, true);
            errdefer std.debug.print("{s}\n", .{printed});
            try testing.expectEqualStrings(p.held, try heldBy(a, printed));
            for ([_]usize{ 1, 4 }) |threads| {
                _ = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q }), threads, false);
                const got = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 20);
                if (want) |w| try testing.expectEqualStrings(w, got) else want = got;
            }
        }
    }
}

test "a query over files a session keeps in memory runs the plan it has over the files themselves, local or on a store, and gives its rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    var srv: @import("../../testing/http_fake.zig").BucketServer = undefined;
    try srv.start(testing.allocator);
    defer srv.stop();
    try srv.use(a);
    const sizes = [_]usize{ 140_000, 140_000, 3_000 };
    for ([_][]const u8{ "a", "c", "d" }, sizes) |n, rows| {
        const fields = try a.dupe(types.Schema.Field, pq_schema.fields);
        for (fields) |*f| f.name = try msgfmt.allocPrint(a, "{s}_{s}", .{ n, f.name });
        const name = try msgfmt.allocPrint(a, "{s}.parquet", .{n});
        try writeParquetAs(a, try std.fs.path.join(a, &.{ base, name }), &.{ .fields = fields }, rows, 10_000);
        try srv.put(name, try tmp.dir.readFileAlloc(a, name, 64 << 20));
    }
    const queries = [_]struct { q: []const u8, held: []const u8 = "", says: []const u8 = "" }{
        .{ .q = "SELECT d_g, COUNT(*) AS n, SUM(a_v) AS s FROM '$P/d.parquet' JOIN '$P/a.parquet' ON d_id = a_id WHERE a_v > 3 GROUP BY d_g ORDER BY d_g", .held = "3.0K " },
        .{ .q = "SELECT d_g, COUNT(a_id) AS n FROM '$P/d.parquet' LEFT JOIN '$P/a.parquet' ON d_id = a_id AND a_v = 3 GROUP BY d_g ORDER BY d_g", .held = "3.0K " },
        .{ .q = "SELECT a_g, COUNT(*) AS n FROM '$P/d.parquet', '$P/a.parquet', '$P/c.parquet' WHERE d_id = a_id AND c_id = a_id AND d_v < 5 GROUP BY a_g ORDER BY a_g" },
        .{ .q = "SELECT a_id, SUM(a_v) AS s FROM '$P/a.parquet' GROUP BY a_id HAVING SUM(a_v) > 8 ORDER BY a_id LIMIT 50", .says = "at a time, as no two hold the same keys" },
        .{ .q = "SELECT a_g, SUM(a_v) AS s FROM '$P/a.parquet' GROUP BY a_g ORDER BY a_g" },
        .{ .q = "SELECT * FROM (SELECT a_g, a_id, ROW_NUMBER() OVER (PARTITION BY a_g ORDER BY a_v DESC, a_id) AS r FROM '$P/a.parquet') x WHERE r <= 2 ORDER BY a_g, r" },
    };
    for ([_][]const u8{ base, "s3://buck" }) |from| {
        var cache = env_mod.ScanCache.init(testing.allocator, 1 << 30);
        defer cache.deinit();
        for (queries) |c| {
            errdefer std.debug.print("{s} over {s}\n", .{ c.q, from });
            const q = try std.mem.replaceOwned(u8, a, c.q, "$P", from);
            const load = try msgfmt.allocPrint(a, "LOAD INTO '{s}/out.csv' AS {s};", .{ base, q });
            const explain = try msgfmt.allocPrint(a, "EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ base, q });
            _ = try printedBy(a, tmp.dir, load, 4, false);
            const want = try tmp.dir.readFileAlloc(a, "out.csv", 16 << 20);
            const plan = try printedBy(a, tmp.dir, explain, 4, true);
            try testing.expect(std.mem.indexOf(u8, plan, "cross") == null);
            var gets: usize = 0;
            for ([_]usize{ 4, 4, 1 }, 0..) |threads, i| {
                _ = try printedOver(a, tmp.dir, load, threads, false, &cache);
                if (i == 0) gets = srv.gets.load(.monotonic);
                try testing.expectEqualStrings(want, try tmp.dir.readFileAlloc(a, "out.csv", 16 << 20));
            }
            const kept = try printedOver(a, tmp.dir, explain, 4, true, &cache);
            try testing.expectEqual(gets, srv.gets.load(.monotonic));
            errdefer std.debug.print("{s}\n{s}\n", .{ plan, kept });
            try testing.expectEqual(0, cache.stats().misses);
            try testing.expect(cache.stats().hits > 0);
            try testing.expect(std.mem.indexOf(u8, kept, "cross") == null);
            if (from.ptr == base.ptr) try testing.expectEqualStrings(try heldBy(a, plan), try heldBy(a, kept));
            if (c.held.len > 0) try testing.expectEqualStrings(c.held, try heldBy(a, kept));
            try testing.expect(std.mem.indexOf(u8, kept, c.says) != null);
        }
    }
}

test "a comma join of database tables, or of one and a store's file, whose columns are named bare joins on its WHERE and sends each side its own conditions" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const Col = @import("../../testing/postgres_fake.zig").Col;
    const tables = [_]Table{
        .{ .name = "ord", .cols = &[_]Col{ .{ .name = "o_id", .oid = 20 }, .{ .name = "o_cust", .oid = 20 } }, .rows = &.{ &.{ "1", "7" }, &.{ "2", "8" }, &.{ "3", "7" } } },
        .{ .name = "cust", .cols = &[_]Col{ .{ .name = "c_id", .oid = 20 }, .{ .name = "c_name" } }, .rows = &.{ &.{ "7", "x" }, &.{ "8", "y" } } },
    };
    const srv = try FakePg.start(testing.allocator, &tables);
    defer srv.finish();
    var store: @import("../../testing/http_fake.zig").BucketServer = undefined;
    try store.start(testing.allocator);
    defer store.stop();
    try store.use(a);
    try store.put("tags.csv", "t_id,t_tag\n1,p\n3,q\n");
    const conn = try msgfmt.allocPrint(a, "CREATE CONNECTION pg TYPE postgres OPTIONS (host = '127.0.0.1', port = {d}, database = 'd', user = 'u', password = 'p');\n", .{srv.port()});
    const cases_ = [_]struct { q: []const u8, want: []const u8 }{
        .{ .q = "SELECT o_id, c_name FROM pg.public.ord, pg.public.cust WHERE o_cust = c_id AND o_id > 1 ORDER BY o_id", .want = "o_id,c_name\n2,y\n3,x\n" },
        .{ .q = "SELECT o_id, t_tag, c_name FROM pg.public.ord, 's3://buck/tags.csv', pg.public.cust WHERE t_id = o_id AND c_id = o_cust ORDER BY o_id", .want = "o_id,t_tag,c_name\n1,p,x\n3,q,x\n" },
        .{ .q = "SELECT n FROM (SELECT COUNT(*) AS n FROM pg.public.ord, pg.public.cust WHERE o_cust = c_id) x", .want = "n\n3\n" },
        .{ .q = "SELECT COUNT(*) AS n FROM pg.public.ord, pg.public.cust WHERE o_cust < c_id", .want = "n\n2\n" },
    };
    for (cases_, 0..) |c, i| {
        const load = try msgfmt.allocPrint(a, "{s}LOAD INTO '{s}/out.csv' AS {s};", .{ conn, base, c.q });
        _ = try printedBy(a, tmp.dir, load, 1, false);
        try testing.expectEqualStrings(c.want, try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16));
        const printed = try printedBy(a, tmp.dir, try msgfmt.allocPrint(a, "{s}EXPLAIN ANALYZE LOAD INTO '{s}/never.csv' AS {s};", .{ conn, base, c.q }), 1, true);
        errdefer std.debug.print("{s}\n{s}\n", .{ c.q, printed });
        try testing.expectEqual(i == 3, std.mem.indexOf(u8, printed, "cross") != null);
        if (i == 0) try testing.expect(std.mem.indexOf(u8, printed, "WHERE (\"o_id\" > 1)") != null);
    }
}

test "a comma join whose columns are named bare joins on its WHERE wherever its query stands, on one lane and four, local or on a store" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    var srv: @import("../../testing/http_fake.zig").BucketServer = undefined;
    try srv.start(testing.allocator);
    defer srv.stop();
    try srv.use(a);
    for ([_][]const u8{ "a", "c" }) |n| {
        const fields = try a.dupe(types.Schema.Field, pq_schema.fields);
        for (fields) |*f| f.name = try msgfmt.allocPrint(a, "{s}_{s}", .{ n, f.name });
        const name = try msgfmt.allocPrint(a, "{s}.parquet", .{n});
        try writeParquetAs(a, try std.fs.path.join(a, &.{ base, name }), &.{ .fields = fields }, 2_000, 1_000);
        try srv.put(name, try tmp.dir.readFileAlloc(a, name, 1 << 20));
    }
    const join = "FROM '$P/a.parquet', '$P/c.parquet' WHERE a_id = c_id AND a_v = 3";
    const places = [_][]const u8{
        "LOAD INTO '$O' AS SELECT COUNT(*) AS n FROM '$P/a.parquet' WHERE a_id < (SELECT COUNT(*) " ++ join ++ ");",
        "LET v = (SELECT COUNT(*) " ++ join ++ "); LOAD INTO '$O' AS SELECT $v AS n;",
        "FOR EACH ROW OF (SELECT a_id + 197 AS k " ++ join ++ " ORDER BY k LIMIT 1) AS (k) LOAD INTO '$O' AS SELECT CAST($k AS INT) AS n; END FOR;",
        "LOAD INTO '$O' AS SELECT COUNT(DISTINCT a_id) AS n FROM (SELECT a_id " ++ join ++ " UNION ALL SELECT a_id " ++ join ++ ") x;",
    };
    for (places) |c| for ([_][]const u8{ base, "s3://buck" }) |from| for ([_]usize{ 1, 4 }) |threads| {
        const here = try std.mem.replaceOwned(u8, a, try std.mem.replaceOwned(u8, a, c, "$P", from), "$O", try std.fs.path.join(a, &.{ base, "out.csv" }));
        _ = try printedBy(a, tmp.dir, here, threads, false);
        const wrote = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 10);
        const printed = try printedBy(a, tmp.dir, here, threads, true);
        errdefer std.debug.print("{s}\n{s}\n{s}\n", .{ here, wrote, printed });
        try testing.expectEqualStrings("n\n200\n", wrote);
        for ([_][]const u8{ "(400000)", "(4000000)" }) |pairs| try testing.expect(std.mem.indexOf(u8, printed, pairs) == null);
    };
}

/// The operators of the tree `title` heads in `printed`, a line each: up to the summary
/// or the next tree.
fn treeOf(a: std.mem.Allocator, printed: []const u8, title: []const u8) ![]const []const u8 {
    var out = std.array_list.Managed([]const u8).init(a);
    var it = std.mem.splitScalar(u8, printed, '\n');
    var in = false;
    while (it.next()) |ln| {
        if (std.mem.endsWith(u8, ln, "(actuals)")) in = std.mem.startsWith(u8, ln, title) else if (std.mem.startsWith(u8, ln, "Summary")) in = false;
        if (in and std.mem.indexOf(u8, ln, " (#") != null) try out.append(ln);
    }
    return out.items;
}

test "a scalar subquery, a LET and a table LET report every operator they ran, each named, as a statement does, on one lane and four" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 2_000, 100);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p1.parquet" }), 200, 100);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "big.parquet" }), 70_000, 35_000);
    const grouped = [_][]const u8{ "aggregate (#", "scan (#", "p.parquet" };
    const steps = [_]struct { script: []const u8, tree: []const u8, says: []const []const u8, held: []const u8 = "" }{
        .{ .script = "SELECT COUNT(*) AS n FROM '$B/p1.parquet' WHERE v > (SELECT AVG(v) FROM '$B/p.parquet' WHERE id > 5);", .tree = "scalar subquery", .says = &.{ "avg(v)", "filter (#", "id > 5", "p.parquet" } },
        .{ .script = "LET top = (SELECT MAX(v) FROM '$B/p.parquet'); SELECT $top AS n;", .tree = "LET `top`", .says = &.{ "scan (#", "p.parquet" } },
        .{ .script = "LET t = TABLE (SELECT v, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY v); SELECT COUNT(*) AS n FROM t;", .tree = "table LET t", .says = &grouped },
        .{ .script = "SELECT COUNT(*) AS n FROM '$B/p.parquet' a JOIN '$B/p1.parquet' b ON b.id = a.id WHERE b.v > 3;", .tree = "plan", .says = &.{"filter (#"} },
        .{ .script = "WITH r AS (SELECT v, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY v) SELECT b.id FROM '$B/p1.parquet' b JOIN r ON r.v = b.id WHERE r.n = (SELECT MAX(n) FROM r);", .tree = "plan", .says = &.{"join (#"}, .held = "r, in memory" },
        .{ .script = "SELECT COUNT(*) AS n FROM '$B/p1.parquet' WHERE id IN (SELECT v FROM '$B/p.parquet' GROUP BY v HAVING COUNT(*) > 5);", .tree = "plan", .says = &.{"join (#"}, .held = "2, in memory" },
        .{ .script = "SELECT a.id FROM '$B/p1.parquet' a WHERE a.id < 9 AND a.v = (SELECT MIN(b.v) FROM '$B/p.parquet' b WHERE b.id = a.id);", .tree = "plan", .says = &.{"join (#"}, .held = "with the left side's keys, in memory" },
        .{ .script = "WITH r AS (SELECT id, COUNT(*) AS n FROM '$B/big.parquet' GROUP BY id) SELECT n, COUNT(*) AS c FROM r GROUP BY n ORDER BY c;", .tree = "plan", .says = &.{ "sort (#", "aggregate (#" }, .held = "r, in memory" },
        .{ .script = "SELECT COUNT(*) AS n, SUM(id) AS s FROM (SELECT id, v, ROW_NUMBER() OVER (PARTITION BY v ORDER BY id) AS rn FROM '$B/p.parquet') x WHERE rn <= 2;", .tree = "plan", .says = &.{"aggregate (#"}, .held = "the top-k window, in memory" },
    };
    for (steps) |c| for ([_]usize{ 1, 4 }) |threads| {
        const printed = try printedBy(a, tmp.dir, try std.mem.replaceOwned(u8, a, c.script, "$B", base), threads, true);
        errdefer std.debug.print("-j{d} {s}\n{s}\n", .{ threads, c.script, printed });
        const tree = try treeOf(a, printed, c.tree);
        const text = try std.mem.join(a, "\n", tree);
        for (c.says) |s| try testing.expect(std.mem.indexOf(u8, text, s) != null);
        if (threads > 1) try testing.expect(std.mem.indexOf(u8, text, c.held) != null);
        for (tree) |ln| try testing.expect(std.mem.indexOfScalarPos(u8, ln, std.mem.indexOf(u8, ln, " (#").?, ')').? + 1 < ln.len);
        try testing.expect(std.mem.indexOf(u8, text, "__keys_") == null);
    };
}

/// An operator of a report's tree: its line, how deep it is, and the rows it gave.
const Shown = struct { line: []const u8, depth: usize, rows: u64 };

fn shownIn(a: std.mem.Allocator, printed: []const u8) ![]const Shown {
    var out = std.array_list.Managed(Shown).init(a);
    const plan = std.mem.indexOf(u8, printed, "\nplan (actuals)\n") orelse return error.NoPlan;
    var it = std.mem.splitScalar(u8, printed[plan..], '\n');
    while (it.next()) |ln| {
        if (std.mem.indexOf(u8, ln, "─ ")) |at| {
            var depth: usize = 0;
            for (ln[0..at]) |c| depth += @intFromBool(c == ' ');
            try out.append(.{ .line = ln, .depth = depth, .rows = 0 });
        } else if (std.mem.indexOf(u8, ln, "  rows: ")) |at| out.items[out.items.len - 1].rows = countOf(ln[at + 8 .. std.mem.indexOf(u8, ln, "   batches").?]);
    }
    return out.items;
}

/// The last count of `text`, as the report writes one: `7`, or `40.0K (40000)`.
fn countOf(text: []const u8) u64 {
    const last = if (std.mem.lastIndexOf(u8, text, "-> ")) |i| text[i + 3 ..] else text;
    if (std.mem.indexOfScalar(u8, last, '(')) |i| if (std.fmt.parseInt(u64, last[i + 1 .. std.mem.indexOfScalarPos(u8, last, i, ')').?], 10)) |n| return n else |_| {};
    return std.fmt.parseInt(u64, last[0 .. std.mem.indexOfScalar(u8, last, ' ') orelse last.len], 10) catch 0;
}

test "a plan past --op-memory, or a grouping of groups, reports what gave the result in one tree: every row read once, each operator with its own text" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "p.parquet" }), 20_000, 2_000);
    try writeParquet(a, try std.fs.path.join(a, &.{ base, "q.parquet" }), 8_000, 1_000);
    const Op = struct { text: []const u8, rows: u64 };
    const plans = [_]struct { q: []const u8, kb: usize = 512, disk: bool = true, reads: u64 = 20_000, out: u64 = 1, ops: []const Op }{
        .{ .q = "SELECT id * 7 AS k, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY 1", .out = 20_000, .ops = &.{.{ .text = "by k; count(*)", .rows = 20_000 }} },
        .{ .q = "SELECT DISTINCT id * 7 AS k, v FROM '$B/p.parquet'", .out = 20_000, .ops = &.{.{ .text = "distinct (#", .rows = 20_000 }} },
        .{ .q = "SELECT COUNT(DISTINCT id) AS n, SUM(v) AS s FROM '$B/p.parquet'", .kb = 64, .ops = &.{} },
        .{ .q = "SELECT COUNT(*) AS n, MAX(q.v) AS m FROM '$B/p.parquet' p JOIN '$B/q.parquet' q ON q.id = p.id % 8000", .kb = 128, .reads = 28_000, .ops = &.{.{ .text = "inner on", .rows = 20_000 }} },
        .{ .q = "SELECT p.id * 3 + q.v AS k, MAX(q.g) AS g FROM '$B/p.parquet' p JOIN '$B/q.parquet' q ON q.id = p.id % 8000 GROUP BY 1", .kb = 256, .reads = 28_000, .out = 20_000, .ops = &.{ .{ .text = "inner on", .rows = 20_000 }, .{ .text = "by k; max(q.g)", .rows = 20_000 } } },
        .{ .q = "SELECT n, COUNT(*) AS c FROM (SELECT id, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY id) x GROUP BY n ORDER BY c", .kb = 1 << 20, .disk = false, .ops = &.{ .{ .text = "by id; count(*)", .rows = 20_000 }, .{ .text = "by n; count(*)", .rows = 1 } } },
        .{ .q = "SELECT n, COUNT(*) AS c FROM (SELECT id * 7 AS k, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY 1) x GROUP BY n ORDER BY c", .kb = 1 << 20, .disk = false, .ops = &.{ .{ .text = "by k; count(*)", .rows = 20_000 }, .{ .text = "by n; count(*)", .rows = 1 } } },
        .{ .q = "SELECT MAX(n) AS m FROM (SELECT id * 7 AS k, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY 1) x", .kb = 1 << 20, .disk = false, .ops = &.{ .{ .text = "by k; count(*)", .rows = 20_000 }, .{ .text = "max(n)", .rows = 1 } } },
        .{ .q = "SELECT MAX(c) AS m FROM (SELECT n, COUNT(*) AS c FROM (SELECT id, COUNT(*) AS n FROM '$B/p.parquet' GROUP BY id) x GROUP BY n) y", .kb = 1 << 20, .disk = false, .ops = &.{ .{ .text = "by id; count(*)", .rows = 20_000 }, .{ .text = "by n; count(*)", .rows = 1 }, .{ .text = "max(c)", .rows = 1 } } },
    };
    for (plans) |c| for ([_]usize{ 1, 4 }) |threads| {
        const script = try msgfmt.allocPrint(a, "LOAD INTO '$B/never.csv' AS {s};", .{c.q});
        const printed = try printedWith(a, tmp.dir, try std.mem.replaceOwned(u8, a, script, "$B", base), .{ .threads = threads, .explain = true, .op_memory = c.kb << 10, .spill_dir = base });
        errdefer std.debug.print("-j{d} {s}\n{s}\n", .{ threads, c.q, printed });
        const ops = try shownIn(a, printed);
        var roots: usize = 0;
        var held = false;
        var disk = false;
        for (ops, 0..) |o, n| {
            const number = o.line[std.mem.indexOf(u8, o.line, " (#").?..][0 .. std.mem.indexOfScalar(u8, o.line[std.mem.indexOf(u8, o.line, " (#").?..], ')').? + 1];
            for (ops[0..n]) |before| try testing.expect(std.mem.indexOf(u8, before.line, number) == null);
            roots += @intFromBool(o.depth == 0);
            held = held or std.mem.endsWith(u8, o.line, ", in memory");
            disk = disk or std.mem.endsWith(u8, o.line, "the rows, partitioned to disk by key");
            if (std.mem.endsWith(u8, o.line, "/p.parquet")) try testing.expectEqual(@as(u64, 20_000), o.rows);
            if (std.mem.endsWith(u8, o.line, "/q.parquet")) try testing.expectEqual(@as(u64, 8_000), o.rows);
            if (std.mem.indexOf(u8, o.line, "distinct (#") == null and std.mem.indexOf(u8, o.line, "runtime filter (#") == null)
                try testing.expect(!std.mem.endsWith(u8, o.line, ")") or std.mem.indexOf(u8, o.line, ")  ") != null);
        }
        try testing.expect(roots == 1 or held);
        if (threads > 1 and c.disk) try testing.expect(disk);
        for (c.ops) |want| {
            var found: usize = 0;
            for (ops) |o| if (std.mem.indexOf(u8, o.line, want.text) != null) {
                found += 1;
                if (threads > 1 and c.disk) try testing.expectEqual(want.rows, o.rows) else try testing.expect(o.rows >= want.rows);
            };
            try testing.expectEqual(@as(usize, 1), found);
        }
        const read = std.mem.indexOf(u8, printed, "Rows read: ").? + "Rows read: ".len;
        const out = std.mem.indexOf(u8, printed, "   Rows out: ").?;
        try testing.expectEqual(c.reads, countOf(printed[read..out]));
        try testing.expectEqual(c.out, countOf(printed[out + "   Rows out: ".len .. std.mem.indexOf(u8, printed, "   Path: ").?]));
    };
}
