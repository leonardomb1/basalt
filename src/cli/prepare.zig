//! An entry made runnable: the session's declarations as a prelude, each LET holding
//! the value it was given when its entry ran, shared by the REPL and the kernel.

const DeclId = @import("entry.zig").DeclId;
const DeclStore = @import("entry.zig").DeclStore;
const HeldLet = @import("../runtime/env.zig").HeldLet;
const HeldTable = @import("../runtime/held.zig").HeldTable;
const types = @import("../lang/types.zig");
const checkText = @import("cmd_check.zig").checkText;
const Value = @import("../exec/value.zig").Value;
const ast = @import("../lang/ast.zig");
const declOf = @import("entry.zig").declOf;
const entryStatements = @import("repl/repl.zig").entryStatements;
const include = @import("../lang/include.zig");
const include_fetch = @import("../net/include_fetch.zig");
const runtime = @import("../runtime/run.zig");
const splitStatements = @import("entry.zig").splitStatements;
const std = @import("std");
const nested = @import("../exec/nested.zig");
const parser = @import("../lang/sql_parser.zig");

pub const Pending = struct { id: DeclId, text: []const u8 };

pub const Prepared = struct {
    text: []const u8,
    entry_at: usize,
    prog: ast.Program,
    pending: []const Pending,
    executable: usize,
};

pub const PrepareError = error{ ParseFailed, OutOfMemory };

/// A declaration the entry makes again is left out of the prelude, so no name is declared
/// twice. The entry's own `@include` lines lead the text, as an include must precede
/// every statement, and are blanked where they stood so the entry's lines keep their
/// numbers.
fn withPrelude(a: std.mem.Allocator, decls: *const DeclStore, extra: []const u8, pending: []const Pending, block: []const u8) !struct { text: []const u8, entry_at: usize } {
    var buf = std.array_list.Managed(u8).init(a);
    const cut = include.directivesEnd(block);
    try buf.appendSlice(block[0..cut]);
    if (cut > 0 and block[cut - 1] != '\n') try buf.append('\n');
    for (decls.items.items) |e| {
        var shadowed = false;
        for (pending) |p| {
            if (p.id.kind.sameSpace(e.kind) and std.ascii.eqlIgnoreCase(p.id.name, e.name)) shadowed = true;
        }
        if (shadowed) continue;
        try buf.appendSlice(e.text);
        try buf.appendSlice(";\n");
    }
    try buf.appendSlice(extra);
    const entry_at = buf.items.len;
    for (block[0..cut]) |c| try buf.append(if (c == '\n') '\n' else ' ');
    try buf.appendSlice(block[cut..]);
    return .{ .text = buf.items, .entry_at = entry_at };
}

/// A block as the session runs it: its text after the session's declarations, where
/// the block starts in it, and the declarations the block makes.
pub const SessionText = struct { text: []const u8, entry_at: usize, pending: []const Pending };

pub fn sessionText(a: std.mem.Allocator, decls: *const DeclStore, block: []const u8) !SessionText {
    return sessionTextWith(a, decls, "", block);
}

/// `sessionText` with `extra`, declarations of the caller's own, between the
/// session's and the block's: a sandboxed request's params as PARAMs.
pub fn sessionTextWith(a: std.mem.Allocator, decls: *const DeclStore, extra: []const u8, block: []const u8) !SessionText {
    var pending = std.array_list.Managed(Pending).init(a);
    for (try splitStatements(a, block)) |st| {
        if (declOf(st)) |id| try pending.append(.{ .id = id, .text = st });
    }
    const j = try withPrelude(a, decls, extra, pending.items, block);
    return .{ .text = j.text, .entry_at = j.entry_at, .pending = pending.items };
}

/// The values the session holds for its LETs, less those `pending` declares anew,
/// whose expressions are checked again.
pub fn heldLetsBut(a: std.mem.Allocator, decls: *const DeclStore, pending: []const Pending) ![]const HeldLet {
    var out = std.array_list.Managed(HeldLet).init(a);
    for (try decls.heldLets(a)) |h| {
        const anew = for (pending) |p| {
            if (p.id.kind == .let and std.ascii.eqlIgnoreCase(p.id.name, h.name)) break true;
        } else false;
        if (!anew) try out.append(h);
    }
    return out.items;
}

/// Nothing is committed here: the caller commits `pending` once the entry stands, so a
/// typo cannot poison the session. Statements are re-read from the parse, as a function
/// body's `;`s fool the pre-scan, except under `@include`, whose positions are elsewhere.
pub fn prepareEntry(a: std.mem.Allocator, decls: *const DeclStore, block: []const u8, diag: *include.Diag, text_out: ?*[]const u8) PrepareError!Prepared {
    return prepareEntryWith(a, decls, "", block, diag, text_out);
}

/// `prepareEntry` with `extra`, declarations of the caller's own, between the
/// session's and the block's, as `sessionTextWith` places them.
pub fn prepareEntryWith(a: std.mem.Allocator, decls: *const DeclStore, extra: []const u8, block: []const u8, diag: *include.Diag, text_out: ?*[]const u8) PrepareError!Prepared {
    var pending = std.array_list.Managed(Pending).init(a);
    var executable: usize = 0;
    for (try splitStatements(a, block)) |st| {
        const id = declOf(st) orelse {
            executable += 1;
            continue;
        };
        try pending.append(.{ .id = id, .text = st });
    }

    const joined = try withPrelude(a, decls, extra, pending.items, block);
    const text = joined.text;
    const entry_at = joined.entry_at;
    if (text_out) |t| t.* = text;

    const prog = include.loadProgramOpts(a, text, "<repl>", ".", diag, .{ .fetch = include_fetch.fetch(), .parse = .{ .is_builtin = @import("../exec/builtins.zig").isBuiltin } }) catch |e| switch (e) {
        error.ParseFailed => return error.ParseFailed,
        error.OutOfMemory => return error.OutOfMemory,
    };

    if (std.mem.indexOf(u8, block, "@include") == null) {
        const parsed = try entryStatements(a, text, entry_at, prog);
        pending.clearRetainingCapacity();
        executable = 0;
        for (parsed) |p| {
            if (p.id) |id| try pending.append(.{ .id = id, .text = p.text }) else executable += 1;
        }
    }
    return .{ .text = text, .entry_at = entry_at, .prog = prog, .pending = pending.items, .executable = executable };
}

/// Whether the session's declarations, with an entry's own (`pending`) in place of
/// those they declare anew, check without error by themselves. An entry whose
/// declarations do not is still run, to report why, but leaves the session as it
/// was, so a declaration that cannot stand never fails the entries after it.
/// They check under the entry's own `@include` lines, which an entry's declarations
/// may read as its other statements do, and against the LETs the session holds, whose
/// queries and expressions are not asked again, but for those the entry declares anew.
pub fn declarationsStand(a: std.mem.Allocator, decls: *const DeclStore, entry: Prepared) !bool {
    const pending = entry.pending;
    if (pending.len == 0) return true;
    var buf = std.array_list.Managed(u8).init(a);
    const cut = include.directivesEnd(entry.text);
    try buf.appendSlice(entry.text[0..cut]);
    if (cut > 0 and entry.text[cut - 1] != '\n') try buf.append('\n');
    for (decls.items.items) |e| {
        const shadowed = for (pending) |p| {
            if (p.id.kind == e.kind and std.ascii.eqlIgnoreCase(p.id.name, e.name)) break true;
        } else false;
        if (shadowed) continue;
        try buf.appendSlice(e.text);
        try buf.appendSlice(";\n");
    }
    var anew = std.array_list.Managed([]const u8).init(a);
    for (pending) |p| {
        try buf.appendSlice(p.text);
        try buf.appendSlice(";\n");
        if (p.id.kind == .let and p.id.table) try anew.append(p.id.name);
    }
    const held = try @constCast(&decls.tables).factsExcept(a, anew.items);
    const issues = try checkText(a, buf.items, "<repl>", ".", .{ .held = held, .held_lets = try heldLetsBut(a, decls, pending), .declarations_only = true, .fetch = include_fetch.fetch() });
    for (issues) |is| if (!is.warning) return false;
    return true;
}

/// The table LETs an entry declares anew whose declarations do not stand: the run
/// that reports why runs their queries, never reading the session's tables of those
/// names (`RunOptions.fresh_tables`).
pub fn freshTables(a: std.mem.Allocator, stands: bool, pending: []const Pending) ![]const []const u8 {
    if (stands) return &.{};
    var out = std.array_list.Managed([]const u8).init(a);
    for (pending) |p| if (p.id.kind == .let and p.id.table) try out.append(p.id.name);
    return out.toOwnedSlice();
}

/// Collects the values an entry's LETs are given as it runs, copied out of the run,
/// for the session to hold once the entry stands.
pub const LetFreezer = struct {
    arena: std.mem.Allocator,
    given: std.array_list.Managed(Given),

    const Given = struct { name: []const u8, value: Value };

    pub fn init(arena: std.mem.Allocator) LetFreezer {
        return .{ .arena = arena, .given = std.array_list.Managed(Given).init(arena) };
    }

    pub fn hook(self: *LetFreezer) runtime.LetHook {
        return .{ .ctx = self, .f = onLet };
    }

    fn onLet(ctx: *anyopaque, name: []const u8, v: Value) void {
        const self: *LetFreezer = @ptrCast(@alignCast(ctx));
        const n = self.arena.dupe(u8, name) catch return;
        const kept = nested.detach(self.arena, v) catch return;
        self.given.append(.{ .name = n, .value = kept }) catch {};
    }

    /// Whether the run gave LET `name` a value.
    pub fn gave(self: *const LetFreezer, name: []const u8) bool {
        for (self.given.items) |g| if (std.ascii.eqlIgnoreCase(g.name, name)) return true;
        return false;
    }

    pub fn commit(self: *const LetFreezer, decls: *DeclStore) !void {
        for (self.given.items) |g| {
            for (decls.items.items) |e| {
                if (e.kind == .let and std.ascii.eqlIgnoreCase(e.name, g.name)) break;
            } else continue;
            try decls.hold(g.name, g.value);
        }
    }
};

test "a declaration under a leading comment replaces the session's own, so the entry checks and its declarations stand" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var diag: include.Diag = .{};
    const first = try prepareEntry(a, &decls, "-- file one\nPARAM p BOOL DEFAULT false;\nSELECT 1 AS a;", &diag, null);
    try std.testing.expect(try declarationsStand(a, &decls, first));
    for (first.pending) |x| try decls.put(x.id, x.text);

    const second = try prepareEntry(a, &decls, "-- file two\nPARAM p BOOL DEFAULT false;\n/* lib */ CREATE FUNCTION ws(s STRING) AS trim(s);\nSELECT ws(' a ') AS w;", &diag, null);
    try std.testing.expectEqual(@as(usize, 2), second.pending.len);
    try std.testing.expect(try declarationsStand(a, &decls, second));
    for (try checkText(a, second.text, "<repl>", ".", .{})) |is| try std.testing.expect(is.warning);
}

test "a LET whose query holds a WITH is one declaration, its whole text, and stands; the CTE is no statement of the entry" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var diag: include.Diag = .{};
    const cases = [_]struct { entry: []const u8, decl: []const u8, table: bool, executable: usize }{
        .{ .entry = "LET a = TABLE (WITH b AS (SELECT 5 AS n) SELECT n FROM b); SELECT * FROM a;", .decl = "LET a = TABLE (WITH b AS (SELECT 5 AS n) SELECT n FROM b)", .table = true, .executable = 1 },
        .{ .entry = "LET x = (WITH b AS (SELECT 6 AS n) SELECT n FROM b);", .decl = "LET x = (WITH b AS (SELECT 6 AS n) SELECT n FROM b)", .table = false, .executable = 0 },
        .{ .entry = "LET t = TABLE (SELECT n FROM (WITH b AS (SELECT 7 AS n) SELECT n FROM b) s);", .decl = "LET t = TABLE (SELECT n FROM (WITH b AS (SELECT 7 AS n) SELECT n FROM b) s)", .table = true, .executable = 0 },
    };
    for (cases) |c| {
        const e = try prepareEntry(a, &decls, c.entry, &diag, null);
        try std.testing.expectEqual(@as(usize, 1), e.pending.len);
        try std.testing.expectEqualStrings(c.decl, e.pending[0].text);
        try std.testing.expectEqual(c.table, e.pending[0].id.table);
        try std.testing.expectEqual(c.executable, e.executable);
        try std.testing.expect(try declarationsStand(a, &decls, e));
    }
}

test "an entry's declarations that read what its @include exports stand, as they check in the entry" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "lib.sql", .data = "EXPORT FUNCTION twice(x) AS $x * 2;\n" });
    const lib = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "lib.sql" });

    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    const block = try std.fmt.allocPrint(a, "@include '{s}';\nLET t = TABLE (SELECT twice(21) AS c);\nLET n = twice(2);\nSELECT 1 AS ok;", .{lib});
    var diag: include.Diag = .{};
    const e = try prepareEntry(a, &decls, block, &diag, null);
    try std.testing.expectEqual(@as(usize, 2), e.pending.len);
    try std.testing.expect(try declarationsStand(a, &decls, e));

    for (e.pending) |x| try decls.put(x.id, x.text);
    try decls.hold("n", .{ .int = 4 });
    const t = try HeldTable.create(std.testing.allocator, "t");
    t.schema = .{ .fields = try t.arena.allocator().dupe(types.Schema.Field, &.{.{ .name = "c", .ty = types.Type.init(.int) }}) };
    t.rows = 1;
    decls.tables.put(t) catch |err| {
        t.destroy(std.testing.allocator);
        return err;
    };
    const later = try prepareEntry(a, &decls, "LET m = $n + 1;\nSELECT $m AS m, (SELECT COUNT(*) FROM t) AS k;", &diag, null);
    try std.testing.expect(try declarationsStand(a, &decls, later));
    for (try checkText(a, later.text, "<repl>", ".", .{ .held = try decls.tables.facts(a), .held_lets = try heldLetsBut(a, &decls, later.pending) })) |is| try std.testing.expect(is.warning);
}

test "an entry's @include runs after the session has declarations, its lines keeping their numbers" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "lib.sql", .data = "EXPORT FUNCTION twice(x) AS x * 2;\n" });
    const lib = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "lib.sql" });

    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    const param = "PARAM n INT DEFAULT 1";
    try decls.put(declOf(param).?, param);

    const block = try std.fmt.allocPrint(a, "@include '{s}';\nSELECT twice($n) AS m;", .{lib});
    var diag: include.Diag = .{};
    const p = try prepareEntry(a, &decls, block, &diag, null);
    try std.testing.expectEqual(std.mem.count(u8, block[0..std.mem.indexOf(u8, block, "SELECT").?], "\n"), std.mem.count(u8, p.text[p.entry_at..std.mem.indexOf(u8, p.text, "SELECT").?], "\n"));
}
