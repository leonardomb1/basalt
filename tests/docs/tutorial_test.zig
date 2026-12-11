//! The tutorial's runnable blocks (```sql,basalt in docs/tutorial/) run as a reader
//! runs them in the book's playground: each page in a fresh folder holding the
//! sample files of docs/playground/data/, its blocks one after another, so a block
//! reads what an earlier block of its page wrote. A block also tagged `error` must
//! fail. What the blocks print goes to a file, not to stdout, on which the test
//! runner speaks to the build.

const std = @import("std");
const basalt = @import("basalt");
const parser = basalt.sql_parser;
const Diag = basalt.env.Diag;

const samples = [_][]const u8{ "orders.csv", "customers.json", "products.csv" };

pub const Block = struct { line: usize, text: []const u8, expect_error: bool };

/// Whether a fence's info string (what follows ```sql) carries `tag`, its tags
/// separated by commas or blanks.
pub fn hasTag(info: []const u8, tag: []const u8) bool {
    var it = std.mem.tokenizeAny(u8, info, ", ");
    while (it.next()) |t| if (std.mem.eql(u8, t, tag)) return true;
    return false;
}

/// The ```sql,basalt blocks of one page, in order.
pub fn runnable(a: std.mem.Allocator, text: []const u8) ![]Block {
    var out = std.array_list.Managed(Block).init(a);
    var lines = std.mem.splitScalar(u8, text, '\n');
    var n: usize = 0;
    while (lines.next()) |raw| {
        n += 1;
        if (!std.mem.startsWith(u8, raw, "```sql")) continue;
        const info = raw["```sql".len..];
        const start = n + 1;
        var body = std.array_list.Managed(u8).init(a);
        while (lines.next()) |l| {
            n += 1;
            if (std.mem.startsWith(u8, l, "```")) break;
            try body.appendSlice(l);
            try body.append('\n');
        }
        if (hasTag(info, "basalt")) try out.append(.{ .line = start, .text = body.items, .expect_error = hasTag(info, "error") });
    }
    return out.items;
}

test "every runnable block of the tutorial runs, page by page, over the sample files" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var pages = std.array_list.Managed([]const u8).init(a);
    var dir = try std.fs.cwd().openDir("docs/tutorial", .{ .iterate = true });
    defer dir.close();
    var it = dir.iterate();
    while (try it.next()) |e| if (e.kind == .file and std.mem.endsWith(u8, e.name, ".md")) try pages.append(try a.dupe(u8, e.name));
    std.mem.sort([]const u8, pages.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    try std.testing.expect(pages.items.len > 0);

    const home = try std.process.getCwdAlloc(a);
    const data = try std.fs.path.join(a, &.{ home, "docs", "playground", "data" });
    var failures: usize = 0;
    var ran: usize = 0;
    for (pages.items) |page| {
        const blocks = try runnable(a, try dir.readFileAlloc(a, page, 1 << 20));
        if (blocks.len == 0) continue;
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        for (samples) |s| try std.fs.cwd().copyFile(try std.fs.path.join(a, &.{ data, s }), tmp.dir, s, .{});
        const printed = try tmp.dir.createFile("printed.txt", .{});
        defer printed.close();
        const saved = try std.posix.dup(std.posix.STDOUT_FILENO);
        try std.posix.dup2(printed.handle, std.posix.STDOUT_FILENO);
        try tmp.dir.setAsCwd();
        defer {
            std.posix.dup2(saved, std.posix.STDOUT_FILENO) catch {};
            std.posix.close(saved);
            std.posix.chdir(home) catch {};
        }
        for (blocks) |b| {
            ran += 1;
            const why = try runBlock(a, b.text);
            if (b.expect_error and why == null) {
                std.debug.print("docs/tutorial/{s}:{d}: expected an error, but the block runs\n", .{ page, b.line });
                failures += 1;
            } else if (!b.expect_error and why != null) {
                std.debug.print("docs/tutorial/{s}:{d}: {s}\n", .{ page, b.line, why.? });
                failures += 1;
            }
        }
    }
    try std.testing.expect(ran > 0);
    if (failures > 0) {
        std.debug.print("{d} of {d} tutorial blocks failed\n", .{ failures, ran });
        return error.TestUnexpectedResult;
    }
}

/// Why `text` fails to parse or run, null when it runs.
fn runBlock(a: std.mem.Allocator, text: []const u8) !?[]const u8 {
    var parena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer parena.deinit();
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = parser.parseSource(parena.allocator(), text, &pdiag) catch
        return try std.fmt.allocPrint(a, "parse: {s}", .{pdiag.msg});
    var rdiag: Diag = .{};
    _ = basalt.runtime.run(std.testing.allocator, prog, .{ .threads = 1, .log = .{ .quiet = true } }, &rdiag) catch |e|
        return try std.fmt.allocPrint(a, "run: {s} ({s})", .{ rdiag.msg, @errorName(e) });
    return null;
}
