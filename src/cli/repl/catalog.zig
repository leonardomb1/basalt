//! What Tab completion fetches: a connection's tables and columns, a file's columns,
//! and local paths, cached per session.

const DeclStore = @import("../entry.zig").DeclStore;
const isTableLet = @import("../entry.zig").isTableLet;
const HeldTable = @import("../../runtime/held.zig").HeldTable;
const Editor = @import("line.zig").Editor;
const Session = @import("repl.zig").Session;
const analyze = @import("../../runtime/analyze.zig");
const complete = @import("complete.zig");
const parser = @import("../../lang/sql_parser.zig");
const runtime = @import("../../runtime/run.zig");
const sql = @import("../../db/sql.zig");
const sql_lexer = @import("../../lang/sql_lexer.zig");
const std = @import("std");
const platform = @import("../../base/platform.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const declareFrom = @import("../cmd_complete.zig").declareFrom;
const writeOffer = @import("../cmd_complete.zig").writeOffer;
const writeOfferIn = @import("../cmd_complete.zig").writeOfferIn;

pub const Catalog = struct {
    arena: std.heap.ArenaAllocator,
    tables: std.StringHashMap([]const []const u8),
    columns: std.StringHashMap([]const complete.Column),

    pub fn init(gpa: std.mem.Allocator) Catalog {
        return .{ .arena = std.heap.ArenaAllocator.init(gpa), .tables = std.StringHashMap([]const []const u8).init(gpa), .columns = std.StringHashMap([]const complete.Column).init(gpa) };
    }
    pub fn deinit(self: *Catalog) void {
        self.tables.deinit();
        self.columns.deinit();
        self.arena.deinit();
    }
};

pub const Completer = struct {
    gpa: std.mem.Allocator,
    decls: *const DeclStore,
    catalog: *Catalog,
    connect: bool = true,
};

pub const Offer = struct { start: usize = 0, items: []const complete.Candidate = &.{} };

/// How Tab asks a source a question without printing anything; errors read as no rows.
fn fetchColumn(cx: *const Completer, select: []const u8) []const []const u8 {
    const a = cx.catalog.arena.allocator();
    const rows = fetchRows(cx, select);
    const out = a.alloc([]const u8, rows.len) catch return &.{};
    for (rows, out) |r, *o| o.* = r[0];
    return out;
}

/// Every row of `SELECT ...` as its cells, split as basalt's own CSV writes them:
/// on commas outside quotes, a doubled quote read as one.
fn fetchRows(cx: *const Completer, select: []const u8) []const []const []const u8 {
    if (comptime !platform.net) return &.{};
    const a = cx.catalog.arena.allocator();
    var scratch = std.heap.ArenaAllocator.init(cx.gpa);
    defer scratch.deinit();
    const sa = scratch.allocator();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = @import("repl.zig").tmpPath(&path_buf, "tab", "csv") catch return &.{};
    defer std.fs.cwd().deleteFile(path) catch {};

    var text = std.array_list.Managed(u8).init(sa);
    for (cx.decls.items.items) |e| {
        text.appendSlice(e.text) catch return &.{};
        text.appendSlice(";\n") catch return &.{};
    }
    text.writer().print("LOAD INTO '{s}' AS {s};", .{ path, select }) catch return &.{};
    var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const prog = parser.parseSource(sa, text.items, &pdiag) catch return &.{};
    var rdiag: runtime.Diag = .{};
    _ = runtime.run(cx.gpa, prog, .{ .log = .{ .quiet = true, .summary = .none } }, &rdiag) catch return &.{};
    const data = std.fs.cwd().readFileAlloc(sa, path, 1 << 22) catch return &.{};

    var out = std.array_list.Managed([]const []const u8).init(a);
    var lines = std.mem.splitScalar(u8, data, '\n');
    _ = lines.next();
    while (lines.next()) |ln| {
        if (ln.len == 0) continue;
        out.append(csvCells(a, ln) catch return &.{}) catch return &.{};
    }
    return out.toOwnedSlice() catch &.{};
}

pub fn csvCells(a: std.mem.Allocator, line: []const u8) ![]const []const u8 {
    var cells = std.array_list.Managed([]const u8).init(a);
    var cell = std.array_list.Managed(u8).init(a);
    var quoted = false;
    var i: usize = 0;
    while (i < line.len) : (i += 1) {
        const c = line[i];
        if (quoted) {
            if (c != '"') {
                try cell.append(c);
            } else if (i + 1 < line.len and line[i + 1] == '"') {
                try cell.append('"');
                i += 1;
            } else quoted = false;
        } else if (c == '"') {
            quoted = true;
        } else if (c == ',') {
            try cells.append(try cell.toOwnedSlice());
        } else if (c != '\r') try cell.append(c);
    }
    try cells.append(try cell.toOwnedSlice());
    return cells.toOwnedSlice();
}

/// Whether `conn` is a declared http connection, which has no tables to list.
fn isHttp(cx: *const Completer, conn: []const u8) bool {
    for (cx.decls.items.items) |e| {
        if (e.kind == .connection and std.ascii.eqlIgnoreCase(e.name, conn))
            return std.ascii.eqlIgnoreCase(connTypeOf(e.text) orelse "", "http");
    }
    return false;
}

pub fn connTables(cx: *const Completer, conn: []const u8) []const []const u8 {
    if (cx.catalog.tables.get(conn)) |t| return t;
    if (!cx.connect) return &.{};
    const a = cx.catalog.arena.allocator();
    const q = msgfmt.allocPrint(a, "SELECT table_schema || '.' || table_name AS t FROM {s}.QUERY($$SELECT TABLE_SCHEMA AS table_schema, TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE IN ('BASE TABLE', 'VIEW') AND TABLE_SCHEMA NOT IN ('information_schema', 'pg_catalog', 'mysql', 'performance_schema', 'sys', '_statistics_') ORDER BY 1, 2$$)", .{conn}) catch return &.{};
    const rows = fetchColumn(cx, q);
    cx.catalog.tables.put(a.dupe(u8, conn) catch return rows, rows) catch {};
    return rows;
}

/// Table names are queried in upper case, as `SHOW TABLES` spells them, and
/// aliased so every dialect answers the same names.
fn sourceColumns(cx: *const Completer, key: []const u8) []const complete.Column {
    if (cx.catalog.columns.get(key)) |c| return c;
    const a = cx.catalog.arena.allocator();
    var rows: []const complete.Column = &.{};
    if (key[0] == '\'') {
        var scratch = std.heap.ArenaAllocator.init(cx.gpa);
        defer scratch.deinit();
        const sa = scratch.allocator();
        blk: {
            const text = msgfmt.allocPrint(sa, "SELECT * FROM {s};", .{key}) catch break :blk;
            var pdiag: parser.Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
            const prog = parser.parseSource(sa, text, &pdiag) catch break :blk;
            var adiag = analyze.Diag{};
            const plan = analyze.analyze(sa, prog, &adiag) catch break :blk;
            const schema = plan.outputs[0].source.schema orelse break :blk;
            const cols = a.alloc(complete.Column, schema.fields.len) catch break :blk;
            for (schema.fields, cols) |f, *c| c.* = .{
                .name = a.dupe(u8, f.name) catch break :blk,
                .type = f.ty.name(a) catch break :blk,
            };
            rows = cols;
        }
    } else {
        if (!cx.connect) return rows;
        var parts = std.mem.splitScalar(u8, key, '.');
        const conn = parts.next().?;
        const schema = parts.next() orelse return rows;
        const tbl = parts.next() orelse return rows;
        const q = (columnsProbe(a, connDialect(cx, conn), conn, schema, tbl) catch return rows) orelse return rows;
        const got = fetchRows(cx, q);
        const cols = a.alloc(complete.Column, got.len) catch return rows;
        for (got, cols) |r, *c| c.* = .{ .name = r[0], .type = if (r.len > 1) r[1] else "" };
        rows = cols;
    }
    cx.catalog.columns.put(a.dupe(u8, key) catch return rows, rows) catch {};
    return rows;
}

/// The columns query for `schema.tbl`, the names as the connection's string
/// literals; null when a name would end the `$$` around it.
fn columnsProbe(a: std.mem.Allocator, d: sql.Dialect, conn: []const u8, schema: []const u8, tbl: []const u8) !?[]const u8 {
    const s = try d.strLit(a, schema);
    const t = try d.strLit(a, tbl);
    if (std.mem.indexOf(u8, s, "$$") != null or std.mem.indexOf(u8, t, "$$") != null) return null;
    return try msgfmt.allocPrint(a, "SELECT col_name, col_type FROM {s}.QUERY($$SELECT COLUMN_NAME AS col_name, DATA_TYPE AS col_type FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = {s} AND TABLE_NAME = {s} ORDER BY ORDINAL_POSITION$$)", .{ conn, s, t });
}

fn connDialect(cx: *const Completer, conn: []const u8) sql.Dialect {
    for (cx.decls.items.items) |e| {
        if (e.kind != .connection or !std.ascii.eqlIgnoreCase(e.name, conn)) continue;
        var buf: [16]u8 = undefined;
        const ty = connTypeOf(e.text) orelse break;
        if (ty.len > buf.len) break;
        return std.meta.stringToEnum(sql.Dialect, std.ascii.lowerString(&buf, ty)) orelse break;
    }
    return .postgres;
}

pub fn connTypeOf(text: []const u8) ?[]const u8 {
    var it = std.mem.tokenizeAny(u8, text, " \t\r\n(");
    while (it.next()) |w| {
        if (std.ascii.eqlIgnoreCase(w, "type")) return it.next();
    }
    return null;
}

pub fn suggest(ctx: *anyopaque, arena: std.mem.Allocator, text: []const u8, cursor: usize) anyerror!Editor.Suggestions {
    const sess: *Session = @ptrCast(@alignCast(ctx));
    const cx = sess.completer();
    const offer = try suggestFor(arena, &cx, text, cursor);
    const items = try arena.alloc([]const u8, offer.items.len);
    for (offer.items, items) |cand, *it| it.* = cand.text;
    return .{ .start = offer.start, .items = items };
}

/// The variables of every `FOR EACH ... AS (a, b INT)` still open at `cursor`, read
/// from the text past the lexer's strings and comments, as a script being typed
/// will not parse.
fn loopVarsAt(text: []const u8, cursor: usize, out: *std.array_list.Managed([]const u8)) !void {
    const upto = text[0..@min(cursor, text.len)];
    var open: [16]usize = undefined;
    var n: usize = 0;
    var i: usize = 0;
    while (i < upto.len) : (i += 1) {
        if (sql_lexer.spanAt(upto, i)) |sp| {
            if (!sp.closed and sp.kind == .string) return;
            i = sp.end - 1;
            continue;
        }
        if (i > 0 and (std.ascii.isAlphanumeric(upto[i - 1]) or upto[i - 1] == '_')) continue;
        if (wordsAt(upto, i, "for", "each")) {
            if (n < open.len) open[n] = i;
            n += 1;
        } else if (wordsAt(upto, i, "end", "for")) {
            n -|= 1;
        }
    }
    for (open[0..@min(n, open.len)]) |start| {
        var depth: usize = 0;
        var k = start;
        while (k < upto.len) : (k += 1) {
            if (sql_lexer.spanAt(upto, k)) |sp| {
                if (!sp.closed) break;
                k = sp.end - 1;
                continue;
            }
            switch (upto[k]) {
                '(' => depth += 1,
                ')' => depth -|= 1,
                else => if (depth == 0 and wordsAt(upto, k, "as", "(") and !(std.ascii.isAlphanumeric(upto[k - 1]) or upto[k - 1] == '_')) {
                    const lp = std.mem.indexOfScalarPos(u8, upto, k, '(').?;
                    const rp = std.mem.indexOfScalarPos(u8, upto, lp, ')') orelse break;
                    var it = std.mem.splitScalar(u8, upto[lp + 1 .. rp], ',');
                    while (it.next()) |item| {
                        const w = std.mem.trimLeft(u8, item, " \t\r\n");
                        var e: usize = 0;
                        while (e < w.len and (std.ascii.isAlphanumeric(w[e]) or w[e] == '_')) e += 1;
                        if (e > 0) try out.append(w[0..e]);
                    }
                    break;
                },
            }
        }
    }
}

/// `a` then `b` at `i`, case-insensitive, separated by whitespace; `b` may be `(`.
fn wordsAt(s: []const u8, i: usize, a: []const u8, b: []const u8) bool {
    if (i + a.len > s.len or !std.ascii.eqlIgnoreCase(s[i .. i + a.len], a)) return false;
    var j = i + a.len;
    if (j < s.len and (std.ascii.isAlphanumeric(s[j]) or s[j] == '_')) return false;
    while (j < s.len and std.ascii.isWhitespace(s[j])) j += 1;
    if (j + b.len > s.len or !std.ascii.eqlIgnoreCase(s[j .. j + b.len], b)) return false;
    return b[0] == '(' or j + b.len == s.len or !(std.ascii.isAlphanumeric(s[j + b.len]) or s[j + b.len] == '_');
}

/// Never asks for the columns of a name the cursor is still typing at the end of the
/// text, which would send a catalog query on every keystroke.
pub fn suggestFor(arena: std.mem.Allocator, cx: *const Completer, text: []const u8, cursor: usize) anyerror!Offer {
    var conns = std.array_list.Managed([]const u8).init(arena);
    var fns = std.array_list.Managed([]const u8).init(arena);
    var params = std.array_list.Managed([]const u8).init(arena);
    var tables = std.array_list.Managed(complete.Named).init(arena);
    for (cx.decls.items.items) |e| switch (e.kind) {
        .connection => try conns.append(e.name),
        .function => try fns.append(e.name),
        .view => try tables.append(.{ .name = e.name, .detail = "view" }),
        .param => try params.append(e.name),
        .let => if (isTableLet(e.text)) {
            const held = cx.decls.tables.find(e.name);
            try tables.append(.{ .name = e.name, .detail = if (held) |t| try msgfmt.allocPrint(arena, "table LET, {d} row{s}", .{ t.rows, if (t.rows == 1) "" else "s" }) else "table LET" });
        } else try params.append(e.name),
    };
    try loopVarsAt(text, cursor, &params);

    var ctes = std.array_list.Managed([]const u8).init(arena);
    var i: usize = 0;
    while (i + 4 < text.len) : (i += 1) {
        const at_with = std.ascii.eqlIgnoreCase(text[i..@min(text.len, i + 4)], "with") and (i == 0 or !std.ascii.isAlphanumeric(text[i - 1]));
        if (!(at_with or text[i] == ',')) continue;
        var j = if (at_with) i + 4 else i + 1;
        while (j < text.len and (text[j] == ' ' or text[j] == '\n')) j += 1;
        const ns = j;
        while (j < text.len and (std.ascii.isAlphanumeric(text[j]) or text[j] == '_')) j += 1;
        if (j == ns) continue;
        var k = j;
        while (k < text.len and text[k] == ' ') k += 1;
        if (k + 2 < text.len and std.ascii.eqlIgnoreCase(text[k .. k + 2], "as") and text[k + 2] == ' ') try ctes.append(text[ns..j]);
    }

    const src = try sourcesIn(arena, cx, text, cursor, conns.items, true);
    const r = try complete.complete(arena, .{
        .connections = conns.items,
        .ctes = ctes.items,
        .table_lets = tables.items,
        .functions = fns.items,
        .params = params.items,
        .tables = src.tables,
        .columns = src.columns,
    }, text, cursor);
    switch (r) {
        .none => return .{ .start = complete.wordStart(text, cursor) },
        .candidates => |c| return .{ .start = c.start, .items = c.items },
        .path => |p| {
            const paths = try listPaths(arena, p.partial);
            const items = try arena.alloc(complete.Candidate, paths.len);
            for (paths, items) |pth, *it| it.* = .{ .text = pth, .kind = .path };
            return .{ .start = p.start, .items = items };
        },
    }
}

const Sources = struct { tables: []const complete.ConnTables, columns: []const complete.Column };

/// The columns of the tables and files `text` names, and, with `tables`, the tables
/// of each connection it names; a name still being typed at `cursor` is not asked.
fn sourcesIn(arena: std.mem.Allocator, cx: *const Completer, text: []const u8, cursor: usize, conns: []const []const u8, with_tables: bool) !Sources {
    var tables = std.array_list.Managed(complete.ConnTables).init(arena);
    var columns = std.array_list.Managed(complete.Column).init(arena);
    for (conns) |c| {
        var pos: usize = 0;
        var wanted = false;
        while (std.mem.indexOfPos(u8, text, pos, c)) |p| : (pos = p + c.len) {
            if (p > 0 and (std.ascii.isAlphanumeric(text[p - 1]) or text[p - 1] == '_')) continue;
            if (p + c.len >= text.len or text[p + c.len] != '.') continue;
            wanted = true;
            var e = p + c.len + 1;
            var dots: usize = 0;
            while (e < text.len and (std.ascii.isAlphanumeric(text[e]) or text[e] == '_' or text[e] == '.')) : (e += 1) {
                if (text[e] == '.') dots += 1;
            }
            const typing = cursor > p and cursor <= e;
            if (dots == 1 and !typing and (e == text.len or text[e] != '(')) for (sourceColumns(cx, text[p..e])) |col| try columns.append(col);
        }
        if (wanted and with_tables) try tables.append(.{ .conn = c, .tables = if (isHttp(cx, c)) &.{} else connTables(cx, c) });
    }
    var q: usize = 0;
    while (q < text.len) {
        const sp = sql_lexer.spanAt(text, q) orelse {
            q += 1;
            continue;
        };
        const open = q;
        q = sp.end;
        if (sp.kind != .string or !sp.closed or (q >= cursor and open < cursor)) continue;
        const lit = text[open..q];
        const file_like = for ([_][]const u8{ ".csv'", ".parquet'", ".gz'", ".zst'", ".arrow'", ".arrows'", ".feather'", ".ipc'", ".avro'" }) |ext| {
            if (std.ascii.endsWithIgnoreCase(lit, ext)) break true;
        } else false;
        if (file_like)
            for (sourceColumns(cx, lit)) |col| try columns.append(col);
    }
    for (cx.decls.tables.list.items) |t| if (namesWord(text, t.name))
        for (try heldColumns(arena, t)) |col| try columns.append(col);
    return .{ .tables = tables.items, .columns = columns.items };
}

/// The columns a held table LET has, with their types.
pub fn heldColumns(arena: std.mem.Allocator, t: *const HeldTable) ![]const complete.Column {
    const out = try arena.alloc(complete.Column, t.schema.fields.len);
    for (t.schema.fields, out) |f, *c| c.* = .{ .name = f.name, .type = try f.ty.name(arena) };
    return out;
}

/// Whether `text` has `name` as a word of its own, outside strings and comments.
fn namesWord(text: []const u8, name: []const u8) bool {
    var i: usize = 0;
    while (i < text.len) {
        if (sql_lexer.spanAt(text, i)) |sp| {
            i = sp.end;
            continue;
        }
        const starts = i == 0 or !(std.ascii.isAlphanumeric(text[i - 1]) or text[i - 1] == '_' or text[i - 1] == '$' or text[i - 1] == '.');
        const end = i + name.len;
        if (starts and end <= text.len and std.ascii.eqlIgnoreCase(text[i..end], name) and (end == text.len or !(std.ascii.isAlphanumeric(text[end]) or text[end] == '_' or text[end] == '.' or text[end] == '('))) return true;
        i += 1;
    }
    return false;
}

/// The columns, with their types, of the tables and files `text` names: what a
/// name under `cursor` may be. Connections are asked only under `connect`.
pub fn columnsIn(arena: std.mem.Allocator, cx: *const Completer, text: []const u8, cursor: usize) ![]const complete.Column {
    var conns = std.array_list.Managed([]const u8).init(arena);
    for (cx.decls.items.items) |e| if (e.kind == .connection) try conns.append(e.name);
    return (try sourcesIn(arena, cx, text, cursor, conns.items, false)).columns;
}

/// The columns of `conn.schema.table`, asked of the connection only under `connect`.
pub fn tableColumns(cx: *const Completer, qualified: []const u8) []const complete.Column {
    return sourceColumns(cx, qualified);
}

fn listPaths(arena: std.mem.Allocator, partial: []const u8) ![]const []const u8 {
    const slash = std.mem.lastIndexOfScalar(u8, partial, '/');
    const dir_part = if (slash) |s| partial[0 .. s + 1] else "";
    const name_part = if (slash) |s| partial[s + 1 ..] else partial;
    var dir = std.fs.cwd().openDir(if (dir_part.len == 0) "." else dir_part, .{ .iterate = true }) catch return &.{};
    defer dir.close();
    var out = std.array_list.Managed([]const u8).init(arena);
    var it = dir.iterate();
    while (try it.next()) |e| {
        if (name_part.len == 0 and e.name[0] == '.') continue;
        if (!std.mem.startsWith(u8, e.name, name_part)) continue;
        try out.append(try msgfmt.allocPrint(arena, "{s}{s}{s}", .{ dir_part, e.name, if (e.kind == .directory) "/" else "" }));
    }
    std.sort.pdq([]const u8, out.items, {}, struct {
        fn lt(_: void, x: []const u8, y: []const u8) bool {
            return std.mem.lessThan(u8, x, y);
        }
    }.lt);
    return out.toOwnedSlice();
}

test "suggestFor: a half-typed script's own declarations and a local file's columns" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "order_id,order_total\n1,2\n" });
    const dir = try tmp.dir.realpathAlloc(a, ".");

    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var catalog = Catalog.init(std.testing.allocator);
    defer catalog.deinit();
    const text = try msgfmt.allocPrint(a, "CREATE FUNCTION tax(x) AS x * 2;\nPARAM since DATE;\nSELECT ta FROM '{s}/t.csv' WHERE order_", .{dir});
    try declareFrom(&decls, a, text);
    const cx = Completer{ .gpa = std.testing.allocator, .decls = &decls, .catalog = &catalog, .connect = false };

    const at_fn = std.mem.indexOf(u8, text, "SELECT ta").? + "SELECT ta".len;
    const fns = try suggestFor(a, &cx, text, at_fn);
    try std.testing.expectEqualStrings("tax", fns.items[0].text);
    try std.testing.expectEqual(complete.Kind.function, fns.items[0].kind);

    const cols = try suggestFor(a, &cx, text, text.len);
    try std.testing.expectEqual(@as(usize, 2), cols.items.len);
    try std.testing.expectEqualStrings("order_id", cols.items[0].text);
    try std.testing.expectEqual(complete.Kind.column, cols.items[1].kind);
    try std.testing.expectEqual(text.len - "order_".len, cols.start);

    var aw = std.Io.Writer.Allocating.init(a);
    try writeOffer(&aw.writer, cols, text.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, aw.written(), .{});
    try std.testing.expectEqual(@as(usize, 2), parsed.value.object.get("items").?.array.items.len);
}

test "suggestFor: a FOR EACH body offers its loop variables, and only inside the loop" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var catalog = Catalog.init(std.testing.allocator);
    defer catalog.deinit();
    const cx = Completer{ .gpa = std.testing.allocator, .decls = &decls, .catalog = &catalog, .connect = false };

    const inside = "FOR EACH ROW OF (WITH w AS (SELECT name AS has FROM 'u.csv') SELECT has, 1 FROM w) AS (nm, nx INT)\n  SELECT $n";
    const got = try suggestFor(a, &cx, inside, inside.len);
    try std.testing.expectEqual(@as(usize, 2), got.items.len);
    try std.testing.expectEqualStrings("$nm", got.items[0].text);
    try std.testing.expectEqualStrings("$nx", got.items[1].text);

    const after = "FOR EACH ROW OF ('u.csv') AS (nm)\n  SELECT 1 AS v;\nEND FOR;\nSELECT $n";
    try std.testing.expectEqual(@as(usize, 0), (try suggestFor(a, &cx, after, after.len)).items.len);
}

test "an offer with no candidates still starts at the word being typed, not the top of the cell" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var catalog = Catalog.init(std.testing.allocator);
    defer catalog.deinit();
    const cx = Completer{ .gpa = std.testing.allocator, .decls = &decls, .catalog = &catalog, .connect = false };

    const text = "SELECT * FROM sal";
    const none = try suggestFor(a, &cx, text, text.len);
    try std.testing.expectEqual(@as(usize, 0), none.items.len);
    try std.testing.expectEqual(@as(usize, 14), none.start);

    const gap = try suggestFor(a, &cx, "SELECT ", 7);
    try std.testing.expectEqual(@as(usize, 0), gap.items.len);
    try std.testing.expectEqual(@as(usize, 7), gap.start);

    const wide = "SELECT 'é' FROM sal";
    const w = try suggestFor(a, &cx, wide, wide.len);
    var aw = std.Io.Writer.Allocating.init(a);
    try writeOfferIn(&aw.writer, w, wide.len, wide, true);
    try std.testing.expectEqualStrings("{\"start\":16,\"end\":19,\"items\":[]}", aw.written());
}

test "a file's columns are offered with their type, in the offer and in its JSON" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "name,amount,when_at\nx,1.5,2024-01-02\n" });
    const dir = try tmp.dir.realpathAlloc(a, ".");

    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var catalog = Catalog.init(std.testing.allocator);
    defer catalog.deinit();
    const cx = Completer{ .gpa = std.testing.allocator, .decls = &decls, .catalog = &catalog, .connect = false };

    const text = try msgfmt.allocPrint(a, "SELECT * FROM '{s}/t.csv' WHERE na", .{dir});
    const n = try suggestFor(a, &cx, text, text.len);
    try std.testing.expectEqualStrings("name", n.items[0].text);
    try std.testing.expectEqual(complete.Kind.column, n.items[0].kind);
    for (n.items[1..]) |c| try std.testing.expect(c.kind != .column);
    try std.testing.expectEqualStrings("string", n.items[0].detail);

    var aw = std.Io.Writer.Allocating.init(a);
    try writeOffer(&aw.writer, n, text.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, aw.written(), .{});
    const item = parsed.value.object.get("items").?.array.items[0].object;
    try std.testing.expectEqualStrings("string", item.get("detail").?.string);

    const wtext = try msgfmt.allocPrint(a, "SELECT * FROM '{s}/t.csv' WHERE wh", .{dir});
    const w = try suggestFor(a, &cx, wtext, wtext.len);
    var found = false;
    for (w.items) |c| if (std.mem.eql(u8, c.text, "when_at")) {
        found = true;
        try std.testing.expectEqual(complete.Kind.column, c.kind);
        try std.testing.expectEqualStrings("date", c.detail);
    };
    try std.testing.expect(found);
}

test "columnsProbe: a quote or backslash in a name stays inside its literal, a $$ skips the probe" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const pg = (try columnsProbe(a, .postgres, "pg", "o'neil", "a\\b")).?;
    try std.testing.expect(std.mem.indexOf(u8, pg, "TABLE_SCHEMA = 'o''neil' AND TABLE_NAME = 'a\\b' ORDER") != null);
    const my = (try columnsProbe(a, .mysql, "my", "s", "it's\\")).?;
    try std.testing.expect(std.mem.indexOf(u8, my, "TABLE_SCHEMA = 's' AND TABLE_NAME = 'it''s\\\\' ORDER") != null);
    try std.testing.expect(try columnsProbe(a, .postgres, "pg", "a$$b", "t") == null);
    try std.testing.expect(try columnsProbe(a, .postgres, "pg", "s", "t$") != null);

    var decls = DeclStore.init(std.testing.allocator);
    defer decls.deinit();
    var catalog = Catalog.init(std.testing.allocator);
    defer catalog.deinit();
    try declareFrom(&decls, a, "CREATE CONNECTION my TYPE MySQL OPTIONS (host = 'h');\nCREATE CONNECTION sr TYPE starrocks;\nCREATE CONNECTION f TYPE sftp;");
    const cx = Completer{ .gpa = std.testing.allocator, .decls = &decls, .catalog = &catalog, .connect = false };
    try std.testing.expectEqual(sql.Dialect.mysql, connDialect(&cx, "MY"));
    try std.testing.expectEqual(sql.Dialect.starrocks, connDialect(&cx, "sr"));
    try std.testing.expectEqual(sql.Dialect.postgres, connDialect(&cx, "f"));
}

test "csvCells: quoted cells keep their commas and doubled quotes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const c = try csvCells(ar.allocator(), "amt,\"numeric(10,2)\",\"say \"\"hi\"\"\"\r");
    try std.testing.expectEqual(@as(usize, 3), c.len);
    try std.testing.expectEqualStrings("amt", c[0]);
    try std.testing.expectEqualStrings("numeric(10,2)", c[1]);
    try std.testing.expectEqualStrings("say \"hi\"", c[2]);
}
