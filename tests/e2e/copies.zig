//! Materialized views end to end: what a script reads through a store's copies is what
//! it reads from the object store, for every format, folder and lane count, and what it
//! writes back never covers a newer object.

const std = @import("std");
const basalt = @import("basalt");
const harness = @import("harness.zig");
const checkAndRun = harness.checkAndRun;
const copies = basalt.copies;
const BucketServer = basalt.http_fake.BucketServer;

const Fixture = struct {
    srv: BucketServer = undefined,
    ar: std.heap.ArenaAllocator,
    tmp: *std.testing.TmpDir,

    /// A bucket holding the `$B` files `names`, under their own names, and an empty store.
    fn start(self: *Fixture, names: []const []const u8) !void {
        const a = self.ar.allocator();
        try self.srv.start(std.testing.allocator);
        errdefer self.srv.stop();
        try self.srv.use(a);
        for (names) |n| try self.putFile(n);
        try copies.use(std.testing.allocator, try std.fs.path.join(a, &.{ try self.tmp.dir.realpathAlloc(a, "."), "store" }));
        basalt.copies_refresh.allow(0, 60_000);
    }

    fn putFile(self: *Fixture, name: []const u8) !void {
        try self.srv.put(name, try self.tmp.dir.readFileAlloc(self.ar.allocator(), name, 64 << 20));
    }

    fn stop(self: *Fixture) void {
        basalt.copies_refresh.disallow();
        copies.stop();
        self.srv.stop();
        self.ar.deinit();
    }

    fn run(self: *Fixture, script: []const u8, threads: usize) !void {
        copies.beginRun();
        try checkAndRun(std.testing.allocator, self.tmp, script, threads, &.{});
    }

    /// `script`, a refresh, run; what it answered, as CSV.
    fn refresh(self: *Fixture, script: []const u8) ![]const u8 {
        copies.beginRun();
        var diag: basalt.runtime.Diag = .{};
        var out = try harness.StderrCapture.beginFd(self.tmp.dir, std.posix.STDOUT_FILENO, "stdout.txt");
        const res = harness.exec(std.testing.allocator, script, .{ .threads = 1, .stdout_format = .csv, .log = .{ .quiet = true, .summary = .none } }, &diag);
        const printed = try out.end(self.ar.allocator());
        _ = res catch |e| {
            std.debug.print("{s}\n", .{diag.msg});
            return e;
        };
        return printed;
    }

    fn text(self: *Fixture, name: []const u8) ![]const u8 {
        return self.tmp.dir.readFileAlloc(self.ar.allocator(), name, 64 << 20);
    }
};

const refresh_all =
    \\CREATE MATERIALIZED VIEW one REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/t.parquet';
    \\CREATE MATERIALIZED VIEW text REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/t.csv.gz';
    \\CREATE MATERIALIZED VIEW years REFRESH EVERY 1 DAY AS SELECT * FROM 's3://buck/d/years/';
    \\CREATE MATERIALIZED VIEW lake REFRESH EVERY 2 HOURS AS SELECT * FROM 's3://buck/d/lake/';
    \\REFRESH MATERIALIZED VIEW one, text, years, lake;
;

test "reads of a file, a member of a folder, a folder, a gzipped CSV and a Delta table give from their copies what the store gives, asking it for nothing" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("d/years");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/d/t.parquet' AS SELECT range AS id, range % 7 AS g, 'v' || CAST(range * 7919 % 100003 AS VARCHAR) AS s FROM RANGE(300000);
        \\LOAD INTO '$B/d/t.csv.gz' AS SELECT range AS id, range % 7 AS g FROM RANGE(5000);
        \\LOAD INTO '$B/d/years/2024.parquet' AS SELECT range AS id, 2024 AS y FROM RANGE(1000);
        \\LOAD INTO '$B/d/years/2025.parquet' AS SELECT range AS id, 2025 AS y FROM RANGE(3000);
        \\LOAD INTO '$B/d/lake/' WITH (format = 'delta') AS SELECT range AS id, range % 3 AS g FROM RANGE(900);
        \\DELETE FROM '$B/d/lake/' WHERE g = 1;
    , 1, &.{});
    var fx = Fixture{ .ar = .init(alloc), .tmp = &tmp };
    var names = std.array_list.Managed([]const u8).init(alloc);
    defer {
        for (names.items) |n| alloc.free(n);
        names.deinit();
    }
    var top = try tmp.dir.openDir("d", .{ .iterate = true });
    defer top.close();
    var w = try top.walk(alloc);
    defer w.deinit();
    while (try w.next()) |e| if (e.kind == .file) try names.append(try std.fs.path.join(alloc, &.{ "d", e.path }));
    try fx.start(names.items);
    defer fx.stop();
    const a = fx.ar.allocator();
    const queries = [_][]const u8{
        "SELECT g, count(*) AS n, sum(id) AS t, max(s) AS m FROM 's3://buck/d/t.parquet' GROUP BY g ORDER BY g",
        "SELECT id, s FROM 's3://buck/d/t.parquet' WHERE id % 50000 = 7 ORDER BY id",
        "SELECT count(*) AS n, min(id) AS lo, max(id) AS hi FROM 's3://buck/d/t.parquet'",
        "SELECT g, sum(id) AS t FROM 's3://buck/d/t.csv.gz' GROUP BY g ORDER BY g",
        "SELECT y, count(*) AS n, sum(id) AS t FROM 's3://buck/d/years/' GROUP BY y ORDER BY y",
        "SELECT count(*) AS n FROM 's3://buck/d/years/2025.parquet'",
        "SELECT g, count(*) AS n FROM 's3://buck/d/lake/' GROUP BY g ORDER BY g",
        "SELECT a.g, count(*) AS n FROM 's3://buck/d/t.parquet' a JOIN 's3://buck/d/lake/' b ON a.id = b.id GROUP BY a.g ORDER BY a.g",
    };
    var want: [queries.len][]const u8 = undefined;
    for (queries, &want) |q, *o| {
        try fx.run(try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{q}), 4);
        o.* = try fx.text("got.csv");
        try std.testing.expect(copies.counts().?.copy == 0 and copies.counts().?.source > 0);
    }
    const answer = try fx.refresh(refresh_all);
    try std.testing.expect(std.mem.startsWith(u8, answer, "name,outcome,bytes,files,seconds,checked_at,reason\none,copied,"));
    try std.testing.expectEqual(@as(usize, 5), std.mem.count(u8, answer, "\n"));
    const lists = fx.srv.lists.load(.seq_cst);
    const gets = fx.srv.gets.load(.seq_cst);
    for (queries, want) |q, o| for ([_]usize{ 1, 4 }) |threads| {
        errdefer std.debug.print("{s} -j {d}\n", .{ q, threads });
        try fx.run(try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS {s};", .{q}), threads);
        try std.testing.expectEqualStrings(o, try fx.text("got.csv"));
        const c = copies.counts().?;
        try std.testing.expect(c.source == 0 and c.copy == @as(u64, if (std.mem.indexOf(u8, q, "JOIN") != null) 2 else 1));
    };
    try std.testing.expect(lists == fx.srv.lists.load(.seq_cst) and gets == fx.srv.gets.load(.seq_cst));
    copies.beginRun();
    try harness.expectRunRefuses(alloc, &tmp, "SELECT * FROM 's3://buck/d/years/1999.parquet';", 1, "S3KeyNotFound");
}

test "a run reads one version of a source to its end, the next the one refreshed since; an UPDATE made from an older copy never covers a newer object" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("d");
    try tmp.dir.writeFile(.{ .sub_path = "d/t.csv", .data = "id,v\n1,old\n2,old\n" });
    var fx = Fixture{ .ar = .init(alloc), .tmp = &tmp };
    try fx.start(&.{"d/t.csv"});
    defer fx.stop();
    const view = "CREATE MATERIALIZED VIEW t REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/t.csv';\n";
    _ = try fx.refresh(view ++ "REFRESH MATERIALIZED VIEW t;");
    try fx.srv.put("d/t.csv", "id,v\n1,new\n");
    try fx.run(view ++ "LOAD INTO '$B/got.csv' AS SELECT * FROM t;", 1);
    try harness.expectFile(&tmp, "got.csv", "id,v\n1,old\n2,old\n");

    copies.beginRun();
    try harness.expectRunRefuses(alloc, &tmp, "UPDATE 's3://buck/d/t.csv' SET v = 'mine' WHERE id = 2;", 1, "changed");
    try std.testing.expectEqualStrings("id,v\n1,new\n", fx.srv.objects.get("d/t.csv").?);

    const answer = try fx.refresh(view ++ "SELECT * FROM t;\nREFRESH MATERIALIZED VIEW t;\nSELECT * FROM t;");
    try std.testing.expect(std.mem.startsWith(u8, answer, "id,v\n1,old\n2,old\n") and std.mem.endsWith(u8, answer, "id,v\n1,new\n"));
}

test "REFRESH answers a row a view, and says what it needs where there is no store or no right to write it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const view = "CREATE MATERIALIZED VIEW t REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/t.csv';\nREFRESH MATERIALIZED VIEW t;";
    try harness.expectRunRefuses(alloc, &tmp, view, 1, "--store DIR --store-write");
    const base = try tmp.dir.realpathAlloc(alloc, ".");
    defer alloc.free(base);
    try copies.use(alloc, base);
    defer copies.stop();
    try harness.expectRunRefuses(alloc, &tmp, view, 1, "which this kernel only reads");
}
