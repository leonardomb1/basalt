//! Excel workbook reader: `FROM 'report.xlsx'` / `.xlsm`, with
//! `WITH (sheet = '...', header = false, range = 'B3:F200')`.
//!
//! An `.xlsx` is a zip of XML parts, found through relationship files rather than
//! fixed names: `_rels/.rels` names the workbook, the workbook's own `.rels` its
//! sheets, shared strings and styles, and a target may be relative or absolute.
//! Each part streams out of the zip through `xml.Tokenizer`.
//!
//! A sheet is read twice. The first pass, at plan time, walks every row to decide
//! each column's type and the rows that hold data; the second streams those rows
//! out as batches, and a cell that no longer fits its column means the file changed
//! between the passes. Cells carry their own types, so the first pass is not a
//! sniff: a "Total" row of text at the bottom of a number column makes that column
//! text rather than failing the load where it is reached. What stays in memory is
//! the shared-string table (capped at `max_strings_bytes`), not the rows.
//!
//! Types, per column: numbers are `int` when every one is an integer below 2^53
//! (past that a double has already lost digits) and `float` otherwise; numbers in
//! a date or time format are `date`, `timestamp` or `time`; booleans are `bool`;
//! any text makes the column `string`, where a number keeps the digits the file
//! stored. Empty cells and error values (`#N/A`, `#DIV/0!`) are null. A formula
//! reads as the value Excel last computed; nothing is evaluated. An ISO 8601 date
//! cell, as strict OOXML writes it, stays text.

const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const textconv = @import("../../exec/textconv.zig");
const types = @import("../../lang/types.zig");
const Value = @import("../../exec/value.zig").Value;
const column = @import("../../exec/column.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const driver = @import("../../exec/driver.zig");
const zipsrc = @import("../compress/zip.zig");
const xml = @import("../xml/token.zig");
const serial = @import("serial.zig");

pub const Error = error{
    NotXlsx,
    XlsxSheetNotFound,
    XlsxBadRange,
    XlsxTooManyStrings,
    XlsxChanged,
    BadXml,
    XmlTokenTooLong,
    OutOfMemory,
    ReadFailed,
};

const max_strings_bytes: usize = 512 << 20;

const batch_rows = 4096;

const max_cols = 16384;
const max_rows = 1048576;
/// Cells one row may list: one per column, with room for the duplicates some
/// writers leave, so a small zip cannot inflate one row into gigabytes of cells.
const max_row_cells = 4 * max_cols;

pub fn isPath(path: []const u8) bool {
    return std.ascii.endsWithIgnoreCase(path, ".xlsx") or std.ascii.endsWithIgnoreCase(path, ".xlsm");
}

pub const Options = struct {
    sheet: ?[]const u8 = null,
    header: bool = true,
    range: ?Range = null,
};

pub const Range = struct {
    c0: u32,
    r0: u32,
    c1: ?u32 = null,
    r1: ?u32 = null,
};

pub fn parseRange(s: []const u8) ?Range {
    const colon = std.mem.indexOfScalar(u8, s, ':');
    const a = cellRef(if (colon) |c| s[0..c] else s) orelse return null;
    var r = Range{ .c0 = a.col, .r0 = a.row orelse 1 };
    if (colon) |c| {
        const b = cellRef(s[c + 1 ..]) orelse return null;
        if (b.col < r.c0) return null;
        r.c1 = b.col;
        if (b.row) |br| {
            if (br < r.r0) return null;
            r.r1 = br;
        }
    }
    return r;
}

const Ref = struct { col: u32, row: ?u32 };

/// `C5` is column 2, row 5; `C` alone is column 2, no row.
fn cellRef(s: []const u8) ?Ref {
    var i: usize = 0;
    var col: u32 = 0;
    while (i < s.len and std.ascii.isAlphabetic(s[i])) : (i += 1) {
        col = col * 26 + (std.ascii.toUpper(s[i]) - 'A' + 1);
        if (col > max_cols) return null;
    }
    if (i == 0) return null;
    if (i == s.len) return .{ .col = col - 1, .row = null };
    const row = std.fmt.parseInt(u32, s[i..], 10) catch return null;
    if (row == 0 or row > max_rows) return null;
    return .{ .col = col - 1, .row = row };
}

pub fn colName(arena: std.mem.Allocator, col: u32) ![]const u8 {
    var buf: [4]u8 = undefined;
    var n: usize = 0;
    var c = col + 1;
    while (c > 0) : (n += 1) {
        buf[3 - n] = @intCast('A' + (c - 1) % 26);
        c = (c - 1) / 26;
    }
    return arena.dupe(u8, buf[4 - n ..]);
}

const Fmt = enum { number, date, datetime, time };

/// Built-in format ids that are dates and times. 27-36 and 50-58 are East Asian
/// locale dates; 46 (`[h]:mm:ss`) is a duration and stays a number.
fn builtinFmt(id: u32) Fmt {
    return switch (id) {
        14...17, 27...36, 50...58 => .date,
        22 => .datetime,
        18...21, 45, 47 => .time,
        else => .number,
    };
}

/// Date and time tokens outside quoted text, `[...]` sections and escapes, in the first
/// section. `m` is a month beside `y`/`d` and a minute beside `h`/`s`; `[h]` is a duration.
fn customFmt(code: []const u8) Fmt {
    var date = false;
    var time = false;
    var i: usize = 0;
    while (i < code.len) : (i += 1) {
        const c = code[i];
        switch (c) {
            '"' => {
                i += 1;
                while (i < code.len and code[i] != '"') i += 1;
            },
            '\\', '_', '*' => i += 1,
            '[' => {
                const end = std.mem.indexOfScalarPos(u8, code, i, ']') orelse return .number;
                const inner = code[i + 1 .. end];
                if (inner.len > 0 and (std.ascii.toLower(inner[0]) == 'h' or std.ascii.toLower(inner[0]) == 's' or std.ascii.toLower(inner[0]) == 'm') and
                    std.mem.indexOfNone(u8, inner, "hHmMsS") == null) return .number;
                i = end;
            },
            ';' => break,
            else => switch (std.ascii.toLower(c)) {
                'y', 'd' => date = true,
                'h', 's' => time = true,
                else => {},
            },
        }
    }
    if (date and time) return .datetime;
    if (date) return .date;
    if (time) return .time;
    return .number;
}

const CellType = enum {
    number,
    shared,
    formula_text,
    inline_text,
    boolean,
    err,
    iso_date,

    /// Parsed where the tag is read: the attribute's bytes live in the tokenizer's
    /// buffer, which the next read may move.
    fn of(t: ?[]const u8) CellType {
        const v = t orelse return .number;
        if (std.mem.eql(u8, v, "s")) return .shared;
        if (std.mem.eql(u8, v, "str")) return .formula_text;
        if (std.mem.eql(u8, v, "inlineStr")) return .inline_text;
        if (std.mem.eql(u8, v, "b")) return .boolean;
        if (std.mem.eql(u8, v, "e")) return .err;
        if (std.mem.eql(u8, v, "d")) return .iso_date;
        return .number;
    }
};

const Cell = struct {
    col: u32,
    kind: enum { empty, number, text, boolean, err },
    text: []const u8 = "",
    num: f64 = 0,
    fmt: Fmt = .number,
};

const Stats = struct {
    text: bool = false,
    boolean: bool = false,
    number: bool = false,
    integral: bool = true,
    dated: bool = false,
    timed: bool = false,
    fraction: bool = false,
    any: bool = false,
    header: ?[]const u8 = null,

    fn note(self: *Stats, c: Cell) void {
        switch (c.kind) {
            .empty, .err => return,
            .text => self.text = true,
            .boolean => self.boolean = true,
            .number => switch (c.fmt) {
                .number => {
                    self.number = true;
                    if (c.num != @trunc(c.num) or @abs(c.num) >= 9007199254740992.0) self.integral = false;
                },
                .date, .datetime => {
                    self.dated = true;
                    if (c.fmt == .datetime or c.num != @trunc(c.num)) self.fraction = true;
                },
                .time => {
                    self.timed = true;
                    if (c.num >= 1) self.fraction = true;
                },
            },
        }
        self.any = true;
    }

    fn kind(self: Stats) types.TypeKind {
        if (!self.any or self.text) return .string;
        const nkinds = @as(u8, @intFromBool(self.boolean)) + @intFromBool(self.number) + @intFromBool(self.dated or self.timed);
        if (nkinds > 1) return .string;
        if (self.boolean) return .bool;
        if (self.number) return if (self.integral) .int else .float;
        if (self.timed and !self.dated and !self.fraction) return .time;
        if (self.dated and !self.timed and !self.fraction) return .date;
        return .timestamp;
    }
};

const Part = struct { arena: std.mem.Allocator, member: *zipsrc.Member, tk: xml.Tokenizer };
const Book = zipsrc.Archive;

fn openPart(arena: std.mem.Allocator, gpa: std.mem.Allocator, book: *Book, name: []const u8) !Part {
    const m = try book.member(arena, name);
    return .{ .arena = arena, .member = m, .tk = xml.Tokenizer.init(gpa, m.reader) };
}

fn closePart(p: *Part) void {
    p.tk.deinit();
    p.member.close();
}

/// `target` from a relationship in part `base`: relative to `base`'s folder, or from
/// the package root when it starts with `/`. `..` steps out of a folder.
fn resolveTarget(arena: std.mem.Allocator, base: []const u8, target: []const u8) ![]const u8 {
    if (target.len > 0 and target[0] == '/') return arena.dupe(u8, target[1..]);
    const dir = if (std.mem.lastIndexOfScalar(u8, base, '/')) |i| base[0 .. i + 1] else "";
    var parts = std.array_list.Managed([]const u8).init(arena);
    var it = std.mem.tokenizeScalar(u8, dir, '/');
    while (it.next()) |p| try parts.append(p);
    var jt = std.mem.tokenizeScalar(u8, target, '/');
    while (jt.next()) |p| {
        if (std.mem.eql(u8, p, "..")) {
            _ = parts.pop();
        } else if (!std.mem.eql(u8, p, ".")) try parts.append(p);
    }
    return std.mem.join(arena, "/", parts.items);
}

/// The relationships part of `part` (`xl/_rels/workbook.xml.rels` for `xl/workbook.xml`).
pub fn relsOf(arena: std.mem.Allocator, part: []const u8) ![]const u8 {
    const slash = std.mem.lastIndexOfScalar(u8, part, '/');
    const dir = if (slash) |i| part[0 .. i + 1] else "";
    const base = if (slash) |i| part[i + 1 ..] else part;
    return msgfmt.allocPrint(arena, "{s}_rels/{s}.rels", .{ dir, base });
}

const Rel = struct { id: []const u8, kind: []const u8, target: []const u8 };

/// The relationships in `rels`, targets resolved against `base`. A part that is not
/// there has none.
fn readRels(arena: std.mem.Allocator, gpa: std.mem.Allocator, book: *Book, rels: []const u8, base: []const u8) ![]Rel {
    var p = openPart(arena, gpa, book, rels) catch |e| switch (e) {
        error.ZipMemberNotFound => return &.{},
        else => return e,
    };
    defer closePart(&p);
    var out = std.array_list.Managed(Rel).init(arena);
    while (try p.tk.next()) |t| switch (t) {
        .open => |o| if (std.mem.eql(u8, o.name, "Relationship")) {
            if (o.attr("TargetMode")) |m| if (std.mem.eql(u8, m, "External")) continue;
            const ty = o.attr("Type") orelse continue;
            try out.append(.{
                .id = try decodeAttr(arena, o.attr("Id") orelse continue),
                .kind = try arena.dupe(u8, ty[if (std.mem.lastIndexOfScalar(u8, ty, '/')) |i| i + 1 else 0..]),
                .target = try resolveTarget(arena, base, try decodeAttr(arena, o.attr("Target") orelse continue)),
            });
        },
        else => {},
    };
    return out.items;
}

fn decodeAttr(arena: std.mem.Allocator, raw: []const u8) ![]const u8 {
    if (std.mem.indexOfScalar(u8, raw, '&') == null) return arena.dupe(u8, raw);
    var out = std.array_list.Managed(u8).init(arena);
    try xml.decodeInto(&out, raw, false);
    return out.items;
}

fn relKind(rels: []const Rel, kind: []const u8) ?[]const u8 {
    for (rels) |r| if (std.mem.eql(u8, r.kind, kind)) return r.target;
    return null;
}

/// Where a workbook keeps what an edit of one of its sheets needs: the workbook part,
/// the sheet's part and name (`sheet`, else the first), the other sheets' parts and
/// names, the styles part, and whether it counts dates from 1904.
pub const Located = struct {
    workbook: []const u8,
    sheet_part: []const u8,
    sheet_name: []const u8,
    others: []const []const u8,
    styles: ?[]const u8,
    date1904: bool = false,
};

pub fn locate(arena: std.mem.Allocator, gpa: std.mem.Allocator, path: []const u8, sheet: ?[]const u8) !Located {
    var one = Book{ .arena = arena, .path = path };
    defer one.close();
    const book = &one;
    const root = try readRels(arena, gpa, book, "_rels/.rels", "");
    const wb_part = relKind(root, "officeDocument") orelse return error.NotXlsx;
    const wb_rels = try readRels(arena, gpa, book, try relsOf(arena, wb_part), wb_part);
    var chosen: ?[]const u8 = null;
    var chosen_name: []const u8 = "";
    var date1904 = false;
    var others = std.array_list.Managed([]const u8).init(arena);
    var p = try openPart(arena, gpa, book, wb_part);
    defer closePart(&p);
    while (try p.tk.next()) |t| switch (t) {
        .open => |o| if (std.mem.eql(u8, o.name, "workbookPr")) {
            if (o.attr("date1904")) |v| date1904 = textconv.boolText(.ooxml_flag, v) orelse false;
        } else if (std.mem.eql(u8, o.name, "sheet")) {
            const name = try decodeAttr(arena, o.attr("name") orelse continue);
            const rid = o.attr("id") orelse continue;
            for (wb_rels) |r| {
                if (!std.mem.eql(u8, r.id, rid)) continue;
                if (!std.mem.eql(u8, r.kind, "worksheet")) break;
                const want = if (sheet) |w| std.ascii.eqlIgnoreCase(w, name) else chosen == null;
                if (want and chosen == null) {
                    chosen = r.target;
                    chosen_name = name;
                } else try others.append(r.target);
                break;
            }
        },
        else => {},
    };
    return .{ .workbook = wb_part, .sheet_part = chosen orelse return error.XlsxSheetNotFound, .sheet_name = chosen_name, .others = others.items, .styles = relKind(wb_rels, "styles"), .date1904 = date1904 };
}

/// What writing one sheet into an existing workbook needs: the workbook part and its
/// relationships part, the styles part, and the part and name of the worksheet named
/// `sheet` (case aside, as Excel tells sheet names apart), null when it has none;
/// `taken` when a chart or dialog sheet holds that name instead; and whether it counts
/// dates from 1904.
pub const Layout = struct {
    workbook: []const u8,
    workbook_rels: []const u8,
    styles: ?[]const u8,
    sheet_part: ?[]const u8,
    sheet_name: []const u8,
    taken: bool = false,
    date1904: bool = false,
};

pub fn layout(arena: std.mem.Allocator, gpa: std.mem.Allocator, path: []const u8, sheet: []const u8) !Layout {
    var one = Book{ .arena = arena, .path = path };
    defer one.close();
    const book = &one;
    const root = try readRels(arena, gpa, book, "_rels/.rels", "");
    const wb_part = relKind(root, "officeDocument") orelse return error.NotXlsx;
    const rels_part = try relsOf(arena, wb_part);
    const wb_rels = try readRels(arena, gpa, book, rels_part, wb_part);
    const loc: ?Located = locate(arena, gpa, path, sheet) catch |e| switch (e) {
        error.XlsxSheetNotFound => null,
        else => return e,
    };
    var taken = false;
    var date1904 = if (loc) |l| l.date1904 else false;
    if (loc == null) {
        var p = try openPart(arena, gpa, book, wb_part);
        defer closePart(&p);
        while (try p.tk.next()) |t| switch (t) {
            .open => |o| if (std.mem.eql(u8, o.name, "workbookPr")) {
                if (o.attr("date1904")) |v| date1904 = textconv.boolText(.ooxml_flag, v) orelse false;
            } else if (std.mem.eql(u8, o.name, "sheet")) {
                if (std.ascii.eqlIgnoreCase(try decodeAttr(arena, o.attr("name") orelse continue), sheet)) taken = true;
            },
            else => {},
        };
    }
    return .{
        .workbook = wb_part,
        .workbook_rels = rels_part,
        .styles = relKind(wb_rels, "styles"),
        .sheet_part = if (loc) |l| l.sheet_part else null,
        .sheet_name = if (loc) |l| l.sheet_name else sheet,
        .taken = taken,
        .date1904 = date1904,
    };
}

pub const Reader = struct {
    arena: std.mem.Allocator,
    gpa: std.mem.Allocator,
    book: Book,
    sheet_part: []const u8,
    strings: []const []const u8,
    styles: []const Fmt,
    date1904: bool,
    schema: types.Schema,
    c0: u32,
    c1: u32,
    first_row: u32,
    last_row: u32,
    kinds: []types.TypeKind,

    part: ?Part = null,
    next_row: u32 = 0,
    seen: u32 = 0,
    pending: ?u32 = null,
    row_cells: std.array_list.Managed(Cell),
    row_arena: std.heap.ArenaAllocator,
    done: bool = false,

    pub fn open(arena: std.mem.Allocator, gpa: std.mem.Allocator, path: []const u8, opts: Options) !*Reader {
        const self = try arena.create(Reader);
        self.* = undefined;
        self.arena = arena;
        self.gpa = gpa;
        self.book = .{ .arena = arena, .path = path };
        const book = &self.book;
        errdefer book.close();
        self.part = null;
        self.seen = 0;
        self.pending = null;
        self.done = false;
        self.row_cells = .init(gpa);
        errdefer self.row_cells.deinit();
        self.row_arena = std.heap.ArenaAllocator.init(gpa);
        errdefer self.row_arena.deinit();

        const root = try readRels(arena, gpa, book, "_rels/.rels", "");
        const wb_part = relKind(root, "officeDocument") orelse return error.NotXlsx;
        const wb_rels = try readRels(arena, gpa, book, try relsOf(arena, wb_part), wb_part);

        var chosen: ?[]const u8 = null;
        self.date1904 = false;
        {
            var p = try openPart(arena, gpa, book, wb_part);
            defer closePart(&p);
            while (try p.tk.next()) |t| switch (t) {
                .open => |o| if (std.mem.eql(u8, o.name, "workbookPr")) {
                    if (o.attr("date1904")) |v| self.date1904 = textconv.boolText(.ooxml_flag, v).?;
                } else if (std.mem.eql(u8, o.name, "sheet")) {
                    const name = try decodeAttr(arena, o.attr("name") orelse continue);
                    const rid = o.attr("id") orelse continue;
                    for (wb_rels) |r| {
                        if (!std.mem.eql(u8, r.id, rid)) continue;
                        if (!std.mem.eql(u8, r.kind, "worksheet")) break;
                        const want = if (opts.sheet) |w| std.ascii.eqlIgnoreCase(w, name) else chosen == null;
                        if (want and chosen == null) chosen = r.target;
                        break;
                    }
                },
                else => {},
            };
        }
        self.sheet_part = chosen orelse return error.XlsxSheetNotFound;

        self.strings = if (relKind(wb_rels, "sharedStrings")) |sp| try readStrings(arena, gpa, book, sp) else &.{};
        self.styles = if (relKind(wb_rels, "styles")) |sp| try readStyles(arena, gpa, book, sp) else &.{};
        try self.firstPass(opts);
        return self;
    }

    fn firstPass(self: *Reader, opts: Options) !void {
        const a = self.arena;
        var stats = std.array_list.Managed(Stats).init(a);
        var p = try openPart(a, self.gpa, &self.book, self.sheet_part);
        defer closePart(&p);
        var row_cells = std.array_list.Managed(Cell).init(self.gpa);
        defer row_cells.deinit();
        var scratch = std.heap.ArenaAllocator.init(self.gpa);
        defer scratch.deinit();

        const rng = opts.range;
        var header_row: ?u32 = if (rng) |r| (if (opts.header) r.r0 else null) else null;
        const data_from: ?u32 = if (rng) |r| (if (opts.header) r.r0 + 1 else r.r0) else null;
        var first: ?u32 = null;
        var last: u32 = 0;
        var cmin: u32 = std.math.maxInt(u32);
        var cmax: u32 = 0;
        var prev_row: u32 = 0;

        while (try nextRow(&p.tk, &row_cells, scratch.allocator(), self, &prev_row)) |row| {
            defer _ = scratch.reset(.retain_capacity);
            if (rng) |r| {
                if (row < r.r0) continue;
                if (r.r1) |r1| if (row > r1) break;
            }
            var any = false;
            for (row_cells.items) |c| {
                if (c.kind == .empty) continue;
                if (rng) |r| {
                    if (c.col < r.c0) continue;
                    if (r.c1) |c1| if (c.col > c1) continue;
                }
                any = true;
            }
            if (!any and header_row == null) continue;
            if (header_row == null) {
                if (opts.header) header_row = row;
            }
            const is_header = header_row != null and row == header_row.?;
            if (!is_header and data_from != null and row < data_from.?) continue;
            for (row_cells.items) |c| {
                if (c.kind == .empty) continue;
                if (rng) |r| {
                    if (c.col < r.c0) continue;
                    if (r.c1) |c1| if (c.col > c1) continue;
                }
                if (c.col >= stats.items.len) try stats.appendNTimes(.{}, c.col + 1 - stats.items.len);
                cmin = @min(cmin, c.col);
                cmax = @max(cmax, c.col);
                if (is_header) {
                    stats.items[c.col].header = try a.dupe(u8, try renderText(scratch.allocator(), c, self.date1904));
                } else stats.items[c.col].note(c);
            }
            if (is_header) continue;
            if (first == null) first = row;
            if (any) last = row;
        }

        if (rng) |r| {
            cmin = r.c0;
            if (r.c1) |c1| cmax = c1 else if (cmax < cmin) cmax = cmin;
        } else if (cmin == std.math.maxInt(u32)) {
            cmin = 0;
            cmax = 0;
        }
        if (cmax >= stats.items.len) try stats.appendNTimes(.{}, cmax + 1 - stats.items.len);
        self.c0 = cmin;
        self.c1 = cmax;
        self.first_row = first orelse 1;
        self.last_row = if (first == null) 0 else last;

        const n = cmax - cmin + 1;
        const fields = try a.alloc(types.Schema.Field, n);
        self.kinds = try a.alloc(types.TypeKind, n);
        var seen = std.StringHashMap(void).init(a);
        for (fields, self.kinds, 0..) |*f, *k, i| {
            const st = stats.items[cmin + i];
            k.* = st.kind();
            const want = if (st.header) |h| (if (h.len > 0) h else try colName(a, @intCast(cmin + i))) else try colName(a, @intCast(cmin + i));
            var name = want;
            var dup: usize = 2;
            while (seen.contains(name)) : (dup += 1) name = try msgfmt.allocPrint(a, "{s}_{d}", .{ want, dup });
            try seen.put(name, {});
            f.* = .{ .name = name, .ty = types.Type.init(k.*).asNullable() };
        }
        self.schema = .{ .fields = fields };
    }

    pub fn source(self: *Reader) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }

    pub fn close(self: *Reader) void {
        if (self.part) |*p| closePart(p);
        self.part = null;
        self.book.close();
        self.row_cells.deinit();
        self.row_arena.deinit();
    }

    /// Rows the file left out between data rows are emitted empty, as are rows past the
    /// file's last up to `last_row`.
    pub fn next(self: *Reader, arena: std.mem.Allocator) !?Batch {
        if (self.done or self.last_row == 0) return null;
        if (self.part == null) {
            self.part = try openPart(self.arena, self.gpa, &self.book, self.sheet_part);
            self.next_row = self.first_row;
        }
        const n = self.c1 - self.c0 + 1;
        const builders = try arena.alloc(column.Builder, n);
        for (builders, self.schema.fields) |*b, f| b.* = column.Builder.init(arena, f.ty);
        var rows: usize = 0;
        while (rows < batch_rows and self.next_row <= self.last_row) {
            if (self.pending == null) {
                _ = self.row_arena.reset(.retain_capacity);
                self.pending = (try nextRow(&self.part.?.tk, &self.row_cells, self.row_arena.allocator(), self, &self.seen)) orelse max_rows + 1;
            }
            const num = self.pending.?;
            if (num < self.next_row) {
                self.pending = null;
                continue;
            }
            defer {
                self.next_row += 1;
                rows += 1;
            }
            if (num > self.next_row) {
                for (builders) |*b| try b.append(.null);
                continue;
            }
            self.pending = null;
            const cells = self.row_cells.items;
            var slot: usize = 0;
            for (builders, self.kinds, 0..) |*b, k, i| {
                const col: u32 = self.c0 + @as(u32, @intCast(i));
                while (slot < cells.len and cells[slot].col < col) slot += 1;
                const c: Cell = if (slot < cells.len and cells[slot].col == col) cells[slot] else .{ .col = col, .kind = .empty };
                try b.append(try self.convert(self.row_arena.allocator(), c, k));
            }
        }
        if (self.next_row > self.last_row) self.done = true;
        if (rows == 0) return null;
        const cols = try arena.alloc(column.Column, n);
        for (builders, cols) |*b, *c| c.* = try b.finish();
        return Batch{ .schema = &self.schema, .columns = cols, .len = rows };
    }

    /// A cell as its column's value; text rendered into `scratch`, which outlives the append.
    fn convert(self: *Reader, scratch: std.mem.Allocator, c: Cell, k: types.TypeKind) !Value {
        if (c.kind == .empty or c.kind == .err) return .null;
        return switch (k) {
            .string => .{ .string = try renderText(scratch, c, self.date1904) },
            .bool => if (c.kind == .boolean) Value{ .bool = c.num != 0 } else error.XlsxChanged,
            .int => if (c.kind == .number and @abs(c.num) < 9007199254740992.0) Value{ .int = @intFromFloat(c.num) } else error.XlsxChanged,
            .float => if (c.kind == .number) Value{ .float = c.num } else error.XlsxChanged,
            .date => Value{ .date = @intCast(serial.days(try serialOf(c), self.date1904)) },
            .timestamp => Value{ .timestamp = serial.micros(try serialOf(c), self.date1904) },
            .time => Value{ .time = serial.timeMicros(try serialOf(c)) },
            else => error.XlsxChanged,
        };
    }

    /// A date, time or timestamp cell's serial, in the range the first pass typed it by.
    fn serialOf(c: Cell) !f64 {
        if (c.kind != .number or !(c.num >= 0 and c.num < serial.max_serial)) return error.XlsxChanged;
        return c.num;
    }

    const vtable = driver.sourceVTable(Reader);
};

pub fn sheetNames(arena: std.mem.Allocator, gpa: std.mem.Allocator, path: []const u8) ![]const []const u8 {
    var one = Book{ .arena = arena, .path = path };
    defer one.close();
    const book = &one;
    const root = try readRels(arena, gpa, book, "_rels/.rels", "");
    const wb_part = relKind(root, "officeDocument") orelse return error.NotXlsx;
    const wb_rels = try readRels(arena, gpa, book, try relsOf(arena, wb_part), wb_part);
    var names = std.array_list.Managed([]const u8).init(arena);
    var p = try openPart(arena, gpa, book, wb_part);
    defer closePart(&p);
    while (try p.tk.next()) |t| switch (t) {
        .open => |o| if (std.mem.eql(u8, o.name, "sheet")) {
            const rid = o.attr("id") orelse continue;
            for (wb_rels) |r| if (std.mem.eql(u8, r.id, rid) and std.mem.eql(u8, r.kind, "worksheet")) {
                try names.append(try decodeAttr(arena, o.attr("name") orelse break));
                break;
            };
        },
        else => {},
    };
    return names.items;
}

test "a cell the first pass would not have typed so is refused, and a time just short of midnight stays in its day" {
    var rd: Reader = undefined;
    rd.date1904 = false;
    const a = std.testing.allocator;
    const bad = [_]f64{ std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64), 1e300, -1 };
    for (bad) |v| {
        const c = Cell{ .col = 0, .kind = .number, .num = v };
        try std.testing.expectError(error.XlsxChanged, rd.convert(a, c, .date));
        try std.testing.expectError(error.XlsxChanged, rd.convert(a, c, .timestamp));
        try std.testing.expectError(error.XlsxChanged, rd.convert(a, c, .time));
        if (v != -1) try std.testing.expectError(error.XlsxChanged, rd.convert(a, c, .int));
    }
    try std.testing.expectEqual(@as(i64, 86_399_999_000), (try rd.convert(a, .{ .col = 0, .kind = .number, .num = 0.9999999999 }, .time)).time);
}

fn renderText(arena: std.mem.Allocator, c: Cell, date1904: bool) ![]const u8 {
    return switch (c.kind) {
        .empty, .err => "",
        .text => c.text,
        .boolean => if (c.num != 0) "true" else "false",
        .number => switch (c.fmt) {
            .number => c.text,
            .date => serial.text(arena, serial.days(c.num, date1904), serial.date_layout),
            .datetime => serial.text(arena, serial.micros(c.num, date1904), serial.timestamp_layout),
            .time => if (c.num < 1)
                serial.text(arena, serial.timeMicros(c.num), serial.time_layout)
            else
                serial.text(arena, serial.micros(c.num, date1904), serial.timestamp_layout),
        },
    };
}

/// The next `<row>` into `out` (cells in column order), or null after the last. Rows
/// and cells without an `r` attribute follow the one before.
fn nextRow(tk: *xml.Tokenizer, out: *std.array_list.Managed(Cell), scratch: std.mem.Allocator, rd: *const Reader, prev_row: *u32) !?u32 {
    out.clearRetainingCapacity();
    while (try tk.next()) |t| {
        const o = switch (t) {
            .open => |o| o,
            else => continue,
        };
        if (!std.mem.eql(u8, o.name, "row")) continue;
        const num = if (o.attr("r")) |r| (std.fmt.parseInt(u32, r, 10) catch return error.BadXml) else prev_row.* + 1;
        if (num == 0 or num > max_rows) return error.BadXml;
        prev_row.* = num;
        if (o.self_closing) return num;
        var col: u32 = 0;
        var started = false;
        while (try tk.next()) |ct| switch (ct) {
            .open => |c| {
                if (!std.mem.eql(u8, c.name, "c")) {
                    try tk.skip(c);
                    continue;
                }
                const at = if (c.attr("r")) |r| ((cellRef(r) orelse return error.BadXml).col) else if (started) col + 1 else 0;
                if (at >= max_cols or out.items.len >= max_row_cells) return error.BadXml;
                started = true;
                col = at;
                var cell = Cell{ .col = at, .kind = .empty };
                const ty = CellType.of(c.attr("t"));
                if (c.attr("s")) |sv| {
                    const si = std.fmt.parseInt(usize, sv, 10) catch 0;
                    if (si < rd.styles.len) cell.fmt = rd.styles[si];
                }
                if (!c.self_closing) try readCell(tk, &cell, ty, scratch, rd);
                if (cell.kind == .number and cell.fmt != .number and !(cell.num >= 0 and cell.num < serial.max_serial)) cell.fmt = .number;
                try out.append(cell);
            },
            .close => |name| if (std.mem.eql(u8, name, "row")) break,
            else => {},
        };
        try sortCells(out.items, scratch);
        return num;
    }
    return null;
}

/// Cells into column order, duplicates kept in document order: a scan when already in
/// order, as writers emit them, else n log n whatever the input.
fn sortCells(cells: []Cell, scratch: std.mem.Allocator) !void {
    var i: usize = 1;
    while (i < cells.len and cells[i - 1].col <= cells[i].col) i += 1;
    if (i >= cells.len) return;
    const seq = try scratch.alloc(u32, cells.len);
    for (seq, 0..) |*s, k| s.* = @intCast(k);
    const Ctx = struct {
        cells: []Cell,
        seq: []u32,
        pub fn lessThan(c: @This(), a: usize, b: usize) bool {
            if (c.cells[a].col != c.cells[b].col) return c.cells[a].col < c.cells[b].col;
            return c.seq[a] < c.seq[b];
        }
        pub fn swap(c: @This(), a: usize, b: usize) void {
            std.mem.swap(Cell, &c.cells[a], &c.cells[b]);
            std.mem.swap(u32, &c.seq[a], &c.seq[b]);
        }
    };
    std.sort.pdqContext(0, cells.len, Ctx{ .cells = cells, .seq = seq });
}

/// The body of a `<c>`, read as its `t` says. A formula (`<f>`) is skipped: its cached
/// `<v>` is the value.
fn readCell(tk: *xml.Tokenizer, cell: *Cell, ty: CellType, scratch: std.mem.Allocator, rd: *const Reader) !void {
    while (try tk.next()) |t| switch (t) {
        .open => |o| {
            if (std.mem.eql(u8, o.name, "v")) {
                const v = try collectText(tk, o, scratch, false);
                switch (ty) {
                    .shared => {
                        const i = std.fmt.parseInt(usize, std.mem.trim(u8, v, " "), 10) catch return error.BadXml;
                        if (i >= rd.strings.len) return error.BadXml;
                        cell.* = .{ .col = cell.col, .kind = .text, .text = rd.strings[i] };
                    },
                    .formula_text, .inline_text => {
                        var out = std.array_list.Managed(u8).init(scratch);
                        try out.appendSlice(v);
                        xml.unescapeOoxml(&out, 0);
                        cell.* = .{ .col = cell.col, .kind = .text, .text = out.items };
                    },
                    .boolean => cell.* = .{ .col = cell.col, .kind = .boolean, .num = if (std.mem.eql(u8, std.mem.trim(u8, v, " "), "1")) 1 else 0 },
                    .err => cell.kind = .err,
                    .iso_date => cell.* = .{ .col = cell.col, .kind = .text, .text = v },
                    .number => {
                        const digits = std.mem.trim(u8, v, " \t\r\n");
                        if (digits.len == 0) continue;
                        const num = std.fmt.parseFloat(f64, digits) catch return error.BadXml;
                        cell.kind = .number;
                        cell.num = num;
                        cell.text = digits;
                    },
                }
            } else if (std.mem.eql(u8, o.name, "is")) {
                cell.* = .{ .col = cell.col, .kind = .text, .text = try collectText(tk, o, scratch, true) };
            } else try tk.skip(o);
        },
        .close => |name| if (std.mem.eql(u8, name, "c")) return,
        else => {},
    };
    return error.BadXml;
}

/// The text inside `open` up to its close, decoded. With `runs`, only `<t>` counts (a
/// rich-text string's runs, joined) and a phonetic hint (`<rPh>`) is skipped.
fn collectText(tk: *xml.Tokenizer, open: xml.Tag, arena: std.mem.Allocator, runs: bool) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    if (open.self_closing) return out.items;
    var in_t = !runs;
    var depth: usize = 1;
    while (try tk.next()) |t| switch (t) {
        .open => |o| {
            if (runs and std.mem.eql(u8, o.name, "rPh")) {
                try tk.skip(o);
                continue;
            }
            if (runs and std.mem.eql(u8, o.name, "t")) in_t = !o.self_closing;
            if (!o.self_closing) depth += 1;
        },
        .close => |name| {
            depth -= 1;
            if (depth == 0) return out.items;
            if (runs and std.mem.eql(u8, name, "t")) in_t = false;
        },
        .text => |s| if (in_t) try xml.decodeInto(&out, s, runs),
        .cdata => |s| if (in_t) try out.appendSlice(s),
    };
    return error.BadXml;
}

fn readStrings(arena: std.mem.Allocator, gpa: std.mem.Allocator, book: *Book, part: []const u8) ![]const []const u8 {
    var p = openPart(arena, gpa, book, part) catch |e| switch (e) {
        error.ZipMemberNotFound => return &.{},
        else => return e,
    };
    defer closePart(&p);
    var out = std.array_list.Managed([]const u8).init(arena);
    var bytes: usize = 0;
    while (try p.tk.next()) |t| switch (t) {
        .open => |o| if (std.mem.eql(u8, o.name, "si")) {
            const s = try collectText(&p.tk, o, arena, true);
            bytes += s.len + @sizeOf([]const u8);
            if (bytes > max_strings_bytes) return error.XlsxTooManyStrings;
            try out.append(s);
        },
        else => {},
    };
    return out.items;
}

/// Per cell format (`cellXfs`, by index), what its number format makes of a number.
/// `cellStyleXfs` is skipped: cells point into `cellXfs`.
fn readStyles(arena: std.mem.Allocator, gpa: std.mem.Allocator, book: *Book, part: []const u8) ![]const Fmt {
    var p = openPart(arena, gpa, book, part) catch |e| switch (e) {
        error.ZipMemberNotFound => return &.{},
        else => return e,
    };
    defer closePart(&p);
    var custom = std.AutoHashMap(u32, Fmt).init(arena);
    var out = std.array_list.Managed(Fmt).init(arena);
    var in_xfs = false;
    while (try p.tk.next()) |t| switch (t) {
        .open => |o| {
            if (std.mem.eql(u8, o.name, "numFmt")) {
                const id = std.fmt.parseInt(u32, o.attr("numFmtId") orelse continue, 10) catch continue;
                const code = try decodeAttr(arena, o.attr("formatCode") orelse continue);
                try custom.put(id, customFmt(code));
            } else if (std.mem.eql(u8, o.name, "cellXfs")) {
                in_xfs = !o.self_closing;
            } else if (std.mem.eql(u8, o.name, "cellStyleXfs")) {
                try p.tk.skip(o);
            } else if (in_xfs and std.mem.eql(u8, o.name, "xf")) {
                const id = std.fmt.parseInt(u32, o.attr("numFmtId") orelse "0", 10) catch 0;
                try out.append(custom.get(id) orelse builtinFmt(id));
                if (!o.self_closing) try p.tk.skip(o);
            }
        },
        .close => |name| if (std.mem.eql(u8, name, "cellXfs")) {
            in_xfs = false;
        },
        else => {},
    };
    return out.items;
}

test "cells out of column order: sorted, duplicates in document order, a reversed full-width row" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rd: Reader = undefined;
    rd.strings = &.{};
    rd.styles = &.{};
    var cells = std.array_list.Managed(Cell).init(a);
    var prev: u32 = 0;

    var tk = xml.Tokenizer.initSlice("<row r=\"1\"><c r=\"C1\"><v>3</v></c><c r=\"A1\"><v>1</v></c><c r=\"B1\"><v>2</v></c><c r=\"A1\"><v>9</v></c></row>");
    try std.testing.expectEqual(@as(?u32, 1), try nextRow(&tk, &cells, a, &rd, &prev));
    const want_col = [_]u32{ 0, 0, 1, 2 };
    const want_num = [_]f64{ 1, 9, 2, 3 };
    try std.testing.expectEqual(want_col.len, cells.items.len);
    for (cells.items, want_col, want_num) |c, col, num| {
        try std.testing.expectEqual(col, c.col);
        try std.testing.expectEqual(num, c.num);
    }

    var doc = std.array_list.Managed(u8).init(a);
    try doc.appendSlice("<row r=\"2\">");
    var col: u32 = max_cols;
    while (col > 0) : (col -= 1) {
        const name = try colName(a, col - 1);
        try doc.print("<c r=\"{s}2\"><v>{d}</v></c><c r=\"{s}2\"><v>{d}</v></c>", .{ name, col, name, col + max_cols });
    }
    try doc.appendSlice("</row>");
    tk = xml.Tokenizer.initSlice(doc.items);
    try std.testing.expectEqual(@as(?u32, 2), try nextRow(&tk, &cells, a, &rd, &prev));
    try std.testing.expectEqual(@as(usize, 2 * max_cols), cells.items.len);
    for (cells.items, 0..) |c, i| {
        const want: u32 = @intCast(i / 2);
        try std.testing.expectEqual(want, c.col);
        try std.testing.expectEqual(@as(f64, @floatFromInt(want + 1 + if (i % 2 == 1) @as(u32, max_cols) else 0)), c.num);
    }
}

test "a row number, column or cell count past the sheet's is refused, and a date serial past 9999 reads as a number" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var rd: Reader = undefined;
    rd.strings = &.{};
    const styles = [_]Fmt{ .number, .date };
    rd.styles = &styles;
    var cells = std.array_list.Managed(Cell).init(a);
    var prev: u32 = 0;
    var tk = xml.Tokenizer.initSlice("<row r=\"4000000000\"/>");
    try std.testing.expectError(error.BadXml, nextRow(&tk, &cells, a, &rd, &prev));
    var wide = std.array_list.Managed(u8).init(a);
    try wide.appendSlice("<row r=\"1\">");
    for (0..max_cols + 1) |_| try wide.appendSlice("<c><v>1</v></c>");
    try wide.appendSlice("</row>");
    tk = xml.Tokenizer.initSlice(wide.items);
    try std.testing.expectError(error.BadXml, nextRow(&tk, &cells, a, &rd, &prev));
    prev = 0;
    tk = xml.Tokenizer.initSlice("<row r=\"1\"><c s=\"1\"><v>1e20</v></c><c s=\"1\"><v>45000</v></c></row>");
    try std.testing.expectEqual(@as(?u32, 1), try nextRow(&tk, &cells, a, &rd, &prev));
    try std.testing.expectEqual(Fmt.number, cells.items[0].fmt);
    try std.testing.expectEqual(Fmt.date, cells.items[1].fmt);
}

test "ranges, cell references, column names" {
    const r = parseRange("B3:F200").?;
    try std.testing.expectEqual(@as(u32, 1), r.c0);
    try std.testing.expectEqual(@as(u32, 3), r.r0);
    try std.testing.expectEqual(@as(u32, 5), r.c1.?);
    try std.testing.expectEqual(@as(u32, 200), r.r1.?);
    const open_end = parseRange("AA10:AC").?;
    try std.testing.expectEqual(@as(u32, 26), open_end.c0);
    try std.testing.expect(open_end.r1 == null);
    try std.testing.expect(parseRange("F3:B4") == null);
    try std.testing.expect(parseRange("3:4") == null);
    try std.testing.expect(parseRange("A0") == null);
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    try std.testing.expectEqualStrings("A", try colName(ar.allocator(), 0));
    try std.testing.expectEqualStrings("Z", try colName(ar.allocator(), 25));
    try std.testing.expectEqualStrings("AA", try colName(ar.allocator(), 26));
    try std.testing.expectEqualStrings("XFD", try colName(ar.allocator(), 16383));
}

test "number formats: dates, times, durations, quoted text" {
    try std.testing.expectEqual(Fmt.date, customFmt("dd/mm/yyyy;@"));
    try std.testing.expectEqual(Fmt.datetime, customFmt("yyyy-mm-dd h:mm:ss"));
    try std.testing.expectEqual(Fmt.time, customFmt("hh:mm"));
    try std.testing.expectEqual(Fmt.number, customFmt("[h]:mm:ss"));
    try std.testing.expectEqual(Fmt.number, customFmt("0.00 \"dias\""));
    try std.testing.expectEqual(Fmt.number, customFmt("#,##0.00;[Red]-#,##0.00"));
    try std.testing.expectEqual(Fmt.date, customFmt("[$-416]d \"de\" mmmm \"de\" yyyy"));
    try std.testing.expectEqual(Fmt.number, customFmt("General"));
    try std.testing.expectEqual(Fmt.date, builtinFmt(14));
    try std.testing.expectEqual(Fmt.time, builtinFmt(21));
    try std.testing.expectEqual(Fmt.number, builtinFmt(46));
}

test "relationship targets resolve against their part" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("xl/worksheets/sheet1.xml", try resolveTarget(a, "xl/workbook.xml", "worksheets/sheet1.xml"));
    try std.testing.expectEqualStrings("xl/worksheets/sheet1.xml", try resolveTarget(a, "xl/workbook.xml", "/xl/worksheets/sheet1.xml"));
    try std.testing.expectEqualStrings("xl/sharedStrings.xml", try resolveTarget(a, "xl/sub/workbook.xml", "../sharedStrings.xml"));
    try std.testing.expectEqualStrings("xl/_rels/workbook.xml.rels", try relsOf(a, "xl/workbook.xml"));
}

test "a workbook replaced between two of its parts is refused, never one version's strings under another's cells" {
    const http_fake = @import("../../testing/http_fake.zig");
    var srv: http_fake.RangeServer = undefined;
    try srv.start(@embedFile("../testdata/duckdb.xlsx"), false);
    defer srv.stop();
    srv.tagged = true;
    var pad = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pad.deinit();
    srv.data = try padded(pad.allocator(), srv.data);
    {
        var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer ar.deinit();
        (try Reader.open(ar.allocator(), std.testing.allocator, try srv.url(ar.allocator(), "/f.xlsx"), .{})).close();
    }
    const all = srv.requests();
    try std.testing.expect(all > 4);
    srv.later = @embedFile("../testdata/openpyxl.xlsx");
    for (1..all) |k| {
        var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer ar.deinit();
        srv.swap_at = srv.requests() + k;
        try std.testing.expectError(error.FileChanged, Reader.open(ar.allocator(), std.testing.allocator, try srv.url(ar.allocator(), "/f.xlsx"), .{}));
    }
}

/// The archive `zip` with a megabyte between its members and its directory, so none of
/// them comes with it.
fn padded(arena: std.mem.Allocator, zip: []const u8) ![]const u8 {
    const by = 1 << 20;
    const end = std.mem.lastIndexOf(u8, zip, &std.zip.end_record_sig).?;
    const cd = std.mem.readInt(u32, zip[end + 16 ..][0..4], .little);
    const out = try arena.alloc(u8, zip.len + by);
    @memset(out, 0);
    @memcpy(out[0..cd], zip[0..cd]);
    @memcpy(out[cd + by ..], zip[cd..]);
    std.mem.writeInt(u32, out[by + end + 16 ..][0..4], cd + by, .little);
    return out;
}

test "a small workbook over HTTP is read in one request, all its parts" {
    const http_fake = @import("../../testing/http_fake.zig");
    var srv: http_fake.RangeServer = undefined;
    try srv.start(@embedFile("../testdata/duckdb.xlsx"), false);
    defer srv.stop();
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const r = try Reader.open(a, std.testing.allocator, try srv.url(a, "/f.xlsx"), .{});
    defer r.close();
    while (try r.next(a)) |_| {}
    try std.testing.expectEqual(@as(usize, 1), srv.requests());
}

/// `name:type,...` then one `|`-joined line per row, null as `∅`, for tests.
fn dumpFixture(arena: std.mem.Allocator, bytes: []const u8, opts: Options) ![]const u8 {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "f.xlsx", .data = bytes });
    const path = try tmp.dir.realpathAlloc(arena, "f.xlsx");
    const r = try Reader.open(arena, std.testing.allocator, path, opts);
    defer r.close();
    var out = std.array_list.Managed(u8).init(arena);
    const w = out.writer();
    for (r.schema.fields, 0..) |f, i| try w.print("{s}{s}:{s}", .{ if (i > 0) "," else "", f.name, @tagName(f.ty.kind) });
    try w.writeByte('\n');
    while (try r.next(arena)) |b| {
        for (0..b.len) |row| {
            for (b.columns, 0..) |*c, i| {
                if (i > 0) try w.writeByte('|');
                switch (c.getValue(row)) {
                    .null => try w.writeAll("∅"),
                    .int => |v| try w.print("{d}", .{v}),
                    .float => |v| try w.print("{d}", .{v}),
                    .bool => |v| try w.writeAll(if (v) "true" else "false"),
                    .string => |v| try w.writeAll(v),
                    .date => |v| try w.writeAll(try serial.text(arena, v, serial.date_layout)),
                    .timestamp => |v| try w.writeAll(try serial.text(arena, v, serial.timestamp_layout)),
                    .time => |v| try w.writeAll(try serial.text(arena, v, serial.time_layout)),
                    else => try w.writeAll("?"),
                }
            }
            try w.writeByte('\n');
        }
    }
    return out.items;
}

test "openpyxl workbook: inline strings, typed columns, the first sheet, a styled empty tail" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const got = try dumpFixture(ar.allocator(), @embedFile("../testdata/openpyxl.xlsx"), .{});
    try std.testing.expectEqualStrings(
        \\id:int,nome:string,valor:float,ativo:bool,dia:date,quando:timestamp,hora:time,misto:string
        \\1|São Paulo|10.5|true|2026-10-03|2026-10-03 12:30:15|08:15:00|7
        \\2|Ação, "aspas"|-3|false|2024-02-29|2024-02-29 23:59:59.500|23:00:30|texto
        \\3|∅|0.001|∅|∅|∅|∅|∅
        \\4|line
        \\break|12345678.25|true|1999-12-31|1999-12-31 00:00:00|00:00:01|2.5
        \\
    , got);
}

test "openpyxl workbook: a named sheet, a range under a title, no header" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const bytes = @embedFile("../testdata/openpyxl.xlsx");
    try std.testing.expectEqualStrings("codigo:string,qtd:int\nx1|5\nx2|7\n", try dumpFixture(a, bytes, .{ .sheet = "notas", .range = parseRange("A3:B5").? }));
    try std.testing.expectEqualStrings("A:string,B:int\nx1|5\nx2|7\n", try dumpFixture(a, bytes, .{ .sheet = "Notas", .header = false, .range = parseRange("A4:B").? }));
    try std.testing.expectError(error.XlsxSheetNotFound, dumpFixture(a, bytes, .{ .sheet = "Nope" }));
}

test "duckdb workbook: shared strings, relative targets" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const got = try dumpFixture(ar.allocator(), @embedFile("../testdata/duckdb.xlsx"), .{});
    try std.testing.expectEqualStrings(
        \\id:int,nome:string,valor:float,dia:date
        \\1|nome 1|1.25|2026-01-02
        \\2|nome 2|2.5|2026-01-03
        \\3|nome 3|3.75|2026-01-04
        \\4|nome 4|5|2026-01-05
        \\5|nome 5|6.25|2026-01-06
        \\
    , got);
}

test "edge workbook: prefixes, rows and cells without r, escapes, 1904 dates, a chartsheet first" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const got = try dumpFixture(ar.allocator(), @embedFile("../testdata/edge.xlsx"), .{});
    try std.testing.expectEqualStrings(
        "nome:string,2026:date,C:string,total:string,total_2:string,F:float,G:string\n" ++
            "rich|1904-01-01|∅|9007199254740993|merged|∅|∅\n" ++
            "line\rtwo|2027-01-02|in_x0041_line|1|∅|0.1|Silva & Filhos\r&lt;\n" ++
            "∅|∅|∅|∅|∅|∅|∅\n" ++
            "nome!|∅|∅|true|∅|∅|∅\n",
        got,
    );
}

/// The parts of a small workbook a fuzz input stands in for, by its first byte:
/// relationships, workbook, shared strings, styles or a sheet.
const fuzz_parts = [_][2][]const u8{
    .{ "_rels/.rels", "<Relationships><Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument\" Target=\"xl/workbook.xml\"/></Relationships>" },
    .{ "xl/_rels/workbook.xml.rels", "<Relationships><Relationship Id=\"rId9\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/chartsheet\" Target=\"chartsheets/sheet1.xml\"/><Relationship Id=\"rId1\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" Target=\"/xl/worksheets/dados.xml\"/><Relationship Id=\"rId2\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/sharedStrings\" Target=\"sharedStrings.xml\"/><Relationship Id=\"rId3\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles\" Target=\"styles.xml\"/></Relationships>" },
    .{ "xl/workbook.xml", "<x:workbook xmlns:x=\"m\" xmlns:r=\"r\"><x:workbookPr date1904=\"1\"/><x:sheets><x:sheet name=\"Grafico\" sheetId=\"1\" r:id=\"rId9\"/><x:sheet name=\"Dados &amp; mais\" sheetId=\"2\" r:id=\"rId1\"/></x:sheets></x:workbook>" },
    .{ "xl/sharedStrings.xml", "<x:sst count=\"5\" uniqueCount=\"5\"><x:si><x:t>nome</x:t></x:si><x:si><x:r><x:t>ric</x:t></x:r><x:r><x:rPr><x:b/></x:rPr><x:t>h</x:t></x:r><x:rPh sb=\"0\" eb=\"1\"><x:t>P</x:t></x:rPh></x:si><x:si><x:t xml:space=\"preserve\">line_x000D_two</x:t></x:si><x:si><x:t>total</x:t></x:si><x:si><x:t>merged</x:t></x:si></x:sst>" },
    .{ "xl/styles.xml", "<styleSheet><numFmts count=\"2\"><numFmt numFmtId=\"170\" formatCode=\"dd/mm/yyyy;@\"/><numFmt numFmtId=\"171\" formatCode=\"[h]:mm:ss&quot;x&quot;\"/></numFmts><cellStyleXfs count=\"1\"><xf numFmtId=\"14\"/></cellStyleXfs><cellXfs count=\"4\"><xf numFmtId=\"0\"/><xf numFmtId=\"170\"/><xf numFmtId=\"4\"/><xf numFmtId=\"171\"/></cellXfs></styleSheet>" },
    .{ "xl/worksheets/dados.xml", "<x:worksheet><x:sheetData><x:row r=\"1\"><x:c t=\"s\"><x:v>0</x:v></x:c><x:c><x:v>2026</x:v></x:c><x:c/><x:c t=\"s\"><x:v>3</x:v></x:c><x:c r=\"E1\" t=\"s\"><x:v>3</x:v></x:c></x:row>" ++
        "<x:row r=\"2\"><x:c r=\"A2\" t=\"s\"><x:v>1</x:v></x:c><x:c r=\"B2\" s=\"1\"><x:v>0</x:v></x:c><x:c r=\"C2\" t=\"e\"><x:v>#N/A</x:v></x:c><x:c r=\"D2\"><x:v>9007199254740993</x:v></x:c><x:c r=\"E2\" s=\"3\"><x:v>1.5</x:v></x:c></x:row>" ++
        "<x:row r=\"3\"><x:c r=\"A3\" t=\"s\"><x:v>2</x:v></x:c><x:c r=\"B3\" s=\"1\"><x:v>44927.75</x:v></x:c><x:c r=\"C3\" t=\"inlineStr\"><x:is><x:t>in_x005F_x0041_line</x:t></x:is></x:c><x:c r=\"D3\"><x:v>1</x:v></x:c><x:c r=\"F3\" s=\"2\"><x:v>0.1</x:v></x:c><x:c r=\"G3\" t=\"str\"><x:f>\"S\"&amp;\"F\"</x:f><x:v>S &amp; F_x000D_</x:v></x:c></x:row>" ++
        "<x:row r=\"5\"><x:c r=\"A5\" t=\"str\"><x:v>nome!</x:v></x:c><x:c r=\"D5\" t=\"b\"><x:v>1</x:v></x:c></x:row><x:row><x:c r=\"A6\" s=\"2\"/><x:c s=\"1\"/></x:row></x:sheetData></x:worksheet>" },
    .{ "xl/chartsheets/sheet1.xml", "<chartsheet/>" },
};

/// A stored workbook whose part `input[0]` picks is the rest of the input, read
/// through every entry point a query reaches: its sheet names, a write's layout, and
/// the reader on the default sheet or a named one, with or without a header or range.
fn fuzzXlsx(_: void, input: []const u8) anyerror!void {
    const ctl: u8 = if (input.len > 0) input[0] else 0;
    const body = if (input.len > 0) input[1..] else input;
    const which = (ctl & 7) % (fuzz_parts.len - 1);
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var aw = std.Io.Writer.Allocating.init(a);
    const z = try @import("../compress/zipwrite.zig").Writer.init(a, &aw.writer);
    defer z.deinit();
    for (fuzz_parts, 0..) |p, i| try z.addStored(p[0], if (i == which) body else p[1]);
    try z.finish();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "f.xlsx", .data = aw.written() });
    const path = try tmp.dir.realpathAlloc(a, "f.xlsx");
    _ = sheetNames(a, std.testing.allocator, path) catch {};
    _ = layout(a, std.testing.allocator, path, "Dados & mais") catch {};
    const opts = Options{
        .sheet = if (ctl & 8 != 0) "dados & MAIS" else null,
        .header = ctl & 16 == 0,
        .range = if (ctl & 32 != 0) parseRange("B2:F") else if (ctl & 64 != 0) parseRange("C1:AB1048576") else null,
    };
    const r = Reader.open(a, std.testing.allocator, path, opts) catch return;
    defer r.close();
    while (r.next(a) catch return) |b| for (b.columns) |*c| {
        for (0..b.len) |row| switch (c.getValue(row)) {
            .date, .timestamp, .time => |v| _ = serial.text(a, v, serial.timestamp_layout) catch {},
            else => {},
        };
    };
}

const fuzzXlsx_corpus = blk: {
    var out: [fuzz_parts.len - 1][]const u8 = undefined;
    for (&out, 0..) |*o, i| o.* = &[_]u8{@intCast(i)} ++ fuzz_parts[i][1];
    break :blk out;
};

const fuzzXlsx_dict = [_][]const u8{ "<", ">", "/>", "</", "\"", "&amp;", "&#", "_x", "_x000D_", " r=\"", " t=\"", " s=\"", "\"s\"", "\"b\"", "\"e\"", "\"str\"", "\"inlineStr\"", "<x:c>", "</x:c>", "<x:v>", "</x:v>", "<x:row>", "</x:row>", "<x:t>", "</x:t>", "<x:si>", "</x:si>", "<xf numFmtId=\"", "formatCode=\"", "Target=\"", "../", "/", "XFD", "1048577", "4294967296", "-1", "1e308", "9", "0" };

test "fuzz: xlsx reader survives arbitrary workbook parts" {
    try std.testing.fuzz({}, fuzzXlsx, .{ .corpus = &fuzzXlsx_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzXlsx, &fuzzXlsx_corpus);
    try @import("../../testing/fuzzutil.zig").poundText(fuzzXlsx, &fuzzXlsx_corpus, &fuzzXlsx_dict);
}

fn fuzzXlsxFile(_: void, input: []const u8) anyerror!void {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    _ = dumpFixture(ar.allocator(), input, .{}) catch {};
}

const fuzzXlsxFile_corpus = [_][]const u8{ @embedFile("../testdata/edge.xlsx"), @embedFile("../testdata/duckdb.xlsx") };

test "fuzz: xlsx reader survives arbitrary file bytes" {
    try std.testing.fuzz({}, fuzzXlsxFile, .{ .corpus = &fuzzXlsxFile_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzXlsxFile, &fuzzXlsxFile_corpus);
}
