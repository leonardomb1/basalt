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

    /// Has the copies in the store look last checked an hour before they were.
    fn age(self: *Fixture) !void {
        const a = self.ar.allocator();
        var store = try self.tmp.dir.openDir("store", .{ .iterate = true });
        defer store.close();
        var it = store.iterate();
        while (try it.next()) |e| if (e.kind == .directory) {
            const path = try std.fs.path.join(a, &.{ e.name, "current" });
            const was = try store.readFileAlloc(a, path, 1 << 20);
            const at = std.mem.indexOf(u8, was, "\"checked_ms\":").? + "\"checked_ms\":".len;
            const end = std.mem.indexOfAnyPos(u8, was, at, ",}").?;
            const ms = try std.fmt.parseInt(i64, was[at..end], 10);
            try store.writeFile(.{ .sub_path = path, .data = try std.fmt.allocPrint(a, "{s}{d}{s}", .{ was[0..at], ms - std.time.ms_per_hour, was[end..] }) });
        };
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

test "a run reads one version of a source to its end, the next the one refreshed since" {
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

    const answer = try fx.refresh(view ++ "SELECT * FROM t;\nREFRESH MATERIALIZED VIEW t;\nSELECT * FROM t;");
    try std.testing.expect(std.mem.startsWith(u8, answer, "id,v\n1,old\n2,old\n") and std.mem.endsWith(u8, answer, "id,v\n1,new\n"));
}

test "a script that writes a copied path reads it from the source, what it writes over included, and so do the runs after it until a refresh has seen the write" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const view = "CREATE MATERIALIZED VIEW t REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/';\nREFRESH MATERIALIZED VIEW t;";
    const cases = [_][2][]const u8{
        .{ "UPDATE 's3://buck/d/t.csv' SET v = 'mine' WHERE id = 2", "id,v\n1,new\n2,mine\n" },
        .{ "UPDATE 's3://buck/d/t.csv' SET v = 'mine' WHERE id = 2; UPDATE 's3://buck/d/t.csv' SET v = 'ours' WHERE id = 1", "id,v\n1,ours\n2,mine\n" },
        .{ "DELETE FROM 's3://buck/d/t.csv' WHERE v = 'new' AND id = 1", "id,v\n2,new\n" },
        .{ "INSERT INTO 's3://buck/d/t.csv' SELECT 3 AS id, 'more' AS v", "id,v\n1,new\n2,new\n3,more\n" },
        .{ "LOAD INTO 's3://buck/d/t.csv' REPLACE AS SELECT id, v || '!' AS v FROM 's3://buck/d/t.csv'", "id,v\n1,new!\n2,new!\n" },
        .{ "SELECT count(*) AS n FROM 's3://buck/d/t.csv'; LOAD INTO 's3://buck/d/t.csv' REPLACE AS SELECT id, v || '!' AS v FROM 's3://buck/d/'", "id,v\n1,new!\n2,new!\n" },
    };
    for (cases) |c| {
        errdefer std.debug.print("{s}\n", .{c[0]});
        try tmp.dir.makePath("d");
        try tmp.dir.writeFile(.{ .sub_path = "d/t.csv", .data = "id,v\n1,old\n2,old\n" });
        var fx = Fixture{ .ar = .init(alloc), .tmp = &tmp };
        try fx.start(&.{"d/t.csv"});
        defer fx.stop();
        _ = try fx.refresh(view);
        try fx.srv.put("d/t.csv", "id,v\n1,new\n2,new\n");
        const read = "LOAD INTO '$B/got.csv' AS SELECT * FROM 's3://buck/d/t.csv' ORDER BY id;";
        try fx.run(read, 1);
        try harness.expectFile(&tmp, "got.csv", "id,v\n1,old\n2,old\n");
        const script = try std.fmt.allocPrint(fx.ar.allocator(), "{s};\n{s}", .{ c[0], read });
        _ = try fx.refresh(try std.mem.replaceOwned(u8, fx.ar.allocator(), script, "$B", try tmp.dir.realpathAlloc(fx.ar.allocator(), ".")));
        try harness.expectFile(&tmp, "got.csv", c[1]);
        try std.testing.expectEqualStrings(c[1], fx.srv.objects.get("d/t.csv").?);
        try fx.run(read, 1);
        try harness.expectFile(&tmp, "got.csv", c[1]);
        try std.testing.expect(copies.counts().?.copy == 0);

        std.Thread.sleep(2 * std.time.ns_per_ms);
        _ = try fx.refresh(view);
        try fx.run(read, 1);
        try harness.expectFile(&tmp, "got.csv", c[1]);
        try std.testing.expectEqual(copies.Counts{ .copy = 1 }, copies.counts().?);
    }
}

test "a copy past its limit is read when its source stays silent for two short tries, and the store's other copies at once from then on" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.makePath("d/f");
    try checkAndRun(alloc, &tmp,
        \\LOAD INTO '$B/d/a.parquet' AS SELECT range AS id FROM RANGE(1000);
        \\LOAD INTO '$B/d/b.csv' AS SELECT range AS id FROM RANGE(100);
        \\LOAD INTO '$B/d/c.json' AS SELECT range AS id FROM RANGE(10);
        \\LOAD INTO '$B/d/f/1.parquet' AS SELECT range AS id FROM RANGE(5);
    , 1, &.{});
    const reads = [_]struct { []const u8, []const u8 }{ .{ "a.parquet", "1000" }, .{ "b.csv", "100" }, .{ "c.json", "10" }, .{ "f/", "5" }, .{ "f/1.parquet", "5" } };
    for (reads) |first| {
        errdefer std.debug.print("{s} first\n", .{first[0]});
        var fx = Fixture{ .ar = .init(alloc), .tmp = &tmp };
        try fx.start(&.{ "d/a.parquet", "d/b.csv", "d/c.json", "d/f/1.parquet" });
        defer fx.stop();
        const a = fx.ar.allocator();
        _ = try fx.refresh(
            \\CREATE MATERIALIZED VIEW a REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/a.parquet';
            \\CREATE MATERIALIZED VIEW b REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/b.csv';
            \\CREATE MATERIALIZED VIEW c REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/c.json';
            \\CREATE MATERIALIZED VIEW f REFRESH EVERY 1 MINUTE AS SELECT * FROM 's3://buck/d/f/';
            \\REFRESH MATERIALIZED VIEW a, b, c, f;
        );
        try fx.age();
        fx.srv.hush(.all);
        var t0 = std.time.milliTimestamp();
        try fx.run(try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS SELECT count(*) AS n FROM 's3://buck/d/{s}';", .{first[0]}), 4);
        try harness.expectFile(&tmp, "got.csv", try std.fmt.allocPrint(a, "n\n{s}\n", .{first[1]}));
        try std.testing.expectEqual(copies.Counts{ .copy = 1 }, copies.counts().?);
        try std.testing.expect(std.time.milliTimestamp() - t0 < 10_000);
        t0 = std.time.milliTimestamp();
        for (reads) |r| {
            try fx.run(try std.fmt.allocPrint(a, "LOAD INTO '$B/got.csv' AS SELECT count(*) AS n FROM 's3://buck/d/{s}';", .{r[0]}), 4);
            try harness.expectFile(&tmp, "got.csv", try std.fmt.allocPrint(a, "n\n{s}\n", .{r[1]}));
        }
        try std.testing.expect(std.time.milliTimestamp() - t0 < 1000);
    }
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
