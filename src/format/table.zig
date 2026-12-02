//! `write stdout` sink: renders batches as a left-aligned text table on stdout.
//! Rows are accumulated (stringified into the sink's own allocator, since batch
//! arenas are reset between calls) and the table is laid out on `close`, once all
//! column widths are known. Intended for the REPL and ad-hoc `pipeline run`.
//!
//! `interactive` is set by the REPL alone: tables are fitted to the terminal and
//! the last result is kept as a `Grid` for `\view`. A grid holds the first
//! `keep_max` rows row-major, plus a ring of the last few in `tail` so a summary
//! still shows both ends; a fitted table shows `show_max` rows, cuts cells at
//! `cell_max` and elides middle columns pandas-style (`fitColumns`). `basalt run`
//! leaves it off, so its stdout is the whole result whether or not a terminal is
//! watching. Colours use only foreground and plain attributes, so they read on
//! dark and light terminals alike.

const std = @import("std");
const platform = @import("../base/platform.zig");
const msgfmt = @import("../base/msgfmt.zig");
const types = @import("../lang/types.zig");
const Batch = @import("../exec/batch.zig").Batch;
const celltext = @import("../exec/celltext.zig");
const textconv = @import("../exec/textconv.zig");
const driver = @import("../exec/driver.zig");
const hex = @import("../base/hex.zig");
const wcwidth = @import("../base/wcwidth.zig");

pub const Grid = struct {
    names: []const []const u8,
    types: []const []const u8,
    right: []const bool,
    cells: []const ?[]const u8,
    tail: []const ?[]const u8 = &.{},
    total_rows: usize,

    pub fn ncols(self: Grid) usize {
        return self.names.len;
    }
    pub fn kept(self: Grid) usize {
        return if (self.names.len == 0) 0 else self.cells.len / self.names.len;
    }
    pub fn cell(self: Grid, r: usize, c: usize) ?[]const u8 {
        return self.cells[r * self.names.len + c];
    }
};

pub var interactive: bool = false;
var last_store: ?*TableWriter = null;

/// Counts the results kept, so a caller can tell whether a run made a new one.
pub var kept_results: u64 = 0;

/// The most recent retained result, valid until the next one replaces it.
pub fn last() ?Grid {
    return if (last_store) |t| t.grid() else null;
}

pub fn dropLast() void {
    if (last_store) |t| t.deinit();
    last_store = null;
}

pub const TableWriter = struct {
    gpa: std.mem.Allocator,
    names: []const []const u8,
    type_labels: []const []const u8,
    right: []const bool,
    ncols: usize,
    cells: std.array_list.Managed(?[]const u8),
    cell_text: std.heap.ArenaAllocator,
    tail: std.array_list.Managed(?[]const u8),
    tail_at: usize = 0,
    nrows: usize = 0,
    tty: bool,

    pub const keep_max = 10_000;
    const tail_rows = 20;
    pub const show_max = 40;

    pub fn open(gpa: std.mem.Allocator, schema: types.Schema) !*TableWriter {
        const self = try gpa.create(TableWriter);
        errdefer gpa.destroy(self);
        const names = try gpa.alloc([]const u8, schema.fields.len);
        errdefer gpa.free(names);
        const labels = try gpa.alloc([]const u8, schema.fields.len);
        errdefer gpa.free(labels);
        const right = try gpa.alloc(bool, schema.fields.len);
        errdefer gpa.free(right);
        var made: usize = 0;
        errdefer for (names[0..made], labels[0..made]) |n, l| {
            gpa.free(n);
            gpa.free(l);
        };
        for (schema.fields, 0..) |f, i| {
            names[i] = try gpa.dupe(u8, f.name);
            errdefer gpa.free(names[i]);
            labels[i] = try typeLabel(gpa, f.ty);
            right[i] = f.ty.kind.isNumeric();
            made += 1;
        }
        self.* = .{
            .gpa = gpa,
            .names = names,
            .type_labels = labels,
            .right = right,
            .ncols = schema.fields.len,
            .cells = std.array_list.Managed(?[]const u8).init(gpa),
            .cell_text = std.heap.ArenaAllocator.init(gpa),
            .tail = std.array_list.Managed(?[]const u8).init(gpa),
            .tty = interactive and std.posix.isatty(std.fs.File.stdout().handle),
        };
        return self;
    }

    /// Kept cells live in `cell_text`, one arena for the whole result; the tail ring's
    /// on the heap, as each is freed when a newer row replaces it.
    pub fn writeBatch(self: *TableWriter, _: std.mem.Allocator, batch: Batch) !void {
        var buf: [celltext.scalar_bound]u8 = undefined;
        const kept = self.cell_text.allocator();
        var r: usize = 0;
        while (r < batch.len) : (r += 1) {
            const overflow = self.tty and self.nrows >= keep_max;
            const into = if (overflow) self.gpa else kept;
            for (batch.columns, 0..) |*col, c| {
                const s: ?[]const u8 = if (celltext.isNull(col, r)) null else if (col.ty.kind == .bytes) try bytesCell(into, col.data.bytes.at(r)) else try into.dupe(u8, celltext.text(col, r, &buf, celltext.Plain{}));
                if (!overflow) {
                    try self.cells.append(s);
                } else if (self.tail.items.len < tail_rows * self.ncols) {
                    try self.tail.append(s);
                } else {
                    const at = self.tail_at * self.ncols + c;
                    if (self.tail.items[at]) |old| self.gpa.free(old);
                    self.tail.items[at] = s;
                }
            }
            if (overflow and self.tail.items.len == tail_rows * self.ncols and self.nrows >= keep_max + tail_rows)
                self.tail_at = (self.tail_at + 1) % tail_rows;
            self.nrows += 1;
        }
    }

    fn grid(self: *TableWriter) Grid {
        return .{ .names = self.names, .types = self.type_labels, .right = self.right, .cells = self.cells.items, .tail = self.tail.items, .total_rows = self.nrows };
    }

    /// Writes stdout streaming, not positional: a second SELECT's writer would
    /// otherwise start at offset 0 and overwrite the first in a redirected file.
    pub fn close(self: *TableWriter) !void {
        var keep = false;
        defer if (!keep) self.deinit();

        var buf: [8192]u8 = undefined;
        var fw = std.fs.File.stdout().writerStreaming(&buf);
        const out = &fw.interface;
        if (self.tty) {
            self.settleTail();
            const size = termSize(std.fs.File.stdout());
            try renderFitted(out, self.grid(), .{ .width = size.cols, .color = !platform.hasEnv("NO_COLOR"), .hint = "\\view scrolls it" });
            try out.flush();
            dropLast();
            last_store = self;
            kept_results += 1;
            keep = true;
            return;
        }
        try self.renderPlain(out);
        try out.flush();
    }

    /// Rotate the tail ring so its rows read oldest first.
    fn settleTail(self: *TableWriter) void {
        if (self.tail_at == 0 or self.ncols == 0) return;
        std.mem.rotate(?[]const u8, self.tail.items, self.tail_at * self.ncols);
        self.tail_at = 0;
    }

    /// Every row and every column, left-aligned: what a pipe or a file receives. A null
    /// is spelled `NULL`, so it is never mistaken for an empty string.
    fn renderPlain(self: *TableWriter, out: *std.Io.Writer) !void {
        const gpa = self.gpa;
        const widths = try gpa.alloc(usize, self.ncols);
        defer gpa.free(widths);
        for (self.names, 0..) |n, i| widths[i] = displayWidth(n);
        for (0..self.nrows) |r| {
            for (0..self.ncols) |c| {
                const len = displayWidth(self.cells.items[r * self.ncols + c] orelse "NULL");
                if (len > widths[c]) widths[c] = len;
            }
        }
        for (self.names, 0..) |n, i| {
            if (i > 0) try out.writeAll("  ");
            try padded(out, n, widths[i]);
        }
        try out.writeByte('\n');
        for (0..self.ncols) |i| {
            if (i > 0) try out.writeAll("  ");
            try out.splatBytesAll("-", widths[i]);
        }
        try out.writeByte('\n');
        for (0..self.nrows) |r| {
            for (0..self.ncols) |c| {
                if (c > 0) try out.writeAll("  ");
                try padded(out, self.cells.items[r * self.ncols + c] orelse "NULL", widths[c]);
            }
            try out.writeByte('\n');
        }
        try out.print("({d} row{s})\n", .{ self.nrows, if (self.nrows == 1) "" else "s" });
    }

    pub fn abort(self: *TableWriter) void {
        self.deinit();
    }

    fn deinit(self: *TableWriter) void {
        self.cell_text.deinit();
        self.cells.deinit();
        for (self.tail.items) |c| if (c) |s| self.gpa.free(s);
        self.tail.deinit();
        for (self.names) |n| self.gpa.free(n);
        self.gpa.free(self.names);
        for (self.type_labels) |n| self.gpa.free(n);
        self.gpa.free(self.type_labels);
        self.gpa.free(self.right);
        self.gpa.destroy(self);
    }

    pub fn sink(self: *TableWriter) driver.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable = driver.sinkVTable(TableWriter);
};

fn typeLabel(gpa: std.mem.Allocator, t: types.Type) ![]const u8 {
    const q: []const u8 = if (t.nullable) "?" else "";
    if (t.kind == .decimal) return msgfmt.allocPrint(gpa, "decimal({d},{d}){s}", .{ t.precision, t.scale, q });
    return msgfmt.allocPrint(gpa, "{s}{s}", .{ @tagName(t.kind), q });
}

pub fn kindOf(label: []const u8) ?types.TypeKind {
    const end = std.mem.indexOfAny(u8, label, "?(") orelse label.len;
    return std.meta.stringToEnum(types.TypeKind, label[0..end]);
}

pub const palette = struct {
    pub const name = "\x1b[1m";
    pub const type_label = "\x1b[2m";
    pub const rule = "\x1b[2m";
    pub const null_ = "\x1b[2;3m";
    pub const reset = "\x1b[0m";

    pub fn value(kind: ?types.TypeKind, cell: []const u8) []const u8 {
        const k = kind orelse return "";
        return switch (k) {
            .int, .float, .decimal => if (cell.len > 0 and cell[0] == '-') "\x1b[31m" else "\x1b[36m",
            .date, .time, .timestamp => "\x1b[35m",
            .bool => if (textconv.boolText(.printed, cell).?) "\x1b[32m" else "\x1b[31m",
            .array, .@"struct", .map => "\x1b[33m",
            .bytes => "\x1b[2m",
            .string => "",
        };
    }
};

/// A BYTES cell as PostgreSQL shows one, `\x` and its hex, so a NUL, an escape or
/// a line break in it can neither break the grid nor reach the terminal.
fn bytesCell(into: std.mem.Allocator, b: []const u8) ![]const u8 {
    const out = try into.alloc(u8, 2 + 2 * b.len);
    out[0] = '\\';
    out[1] = 'x';
    _ = hex.encode(out[2..], b, .lower);
    return out;
}

pub const TermSize = struct { cols: usize = 80, rows: usize = 24 };

pub fn termSize(file: std.fs.File) TermSize {
    if (comptime platform.wasm) return .{};
    var ws: std.posix.winsize = undefined;
    const rc = std.posix.system.ioctl(file.handle, std.posix.T.IOCGWINSZ, @intFromPtr(&ws));
    if (std.posix.errno(rc) != .SUCCESS or ws.col == 0) return .{};
    return .{ .cols = ws.col, .rows = if (ws.row == 0) 24 else ws.row };
}

pub const Fit = struct {
    width: usize = 80,
    color: bool = false,
    max_rows: usize = TableWriter.show_max,
    hint: []const u8 = "",
};

pub const cell_max = 40;

pub const ColumnFit = struct { left: usize, right: usize };

pub fn fitColumns(widths: []const usize, width: usize) ColumnFit {
    var all: usize = 0;
    for (widths, 0..) |w, i| all += w + @as(usize, if (i > 0) 2 else 0);
    if (all <= width or widths.len <= 1) return .{ .left = widths.len, .right = 0 };
    var used: usize = 3;
    var left: usize = 0;
    var right: usize = 0;
    while (left + right < widths.len) {
        const take_left = left <= right;
        const idx = if (take_left) left else widths.len - 1 - right;
        const cost = widths[idx] + 2;
        if (used + cost > width and left + right > 0) break;
        used += cost;
        if (take_left) left += 1 else right += 1;
    }
    return .{ .left = left, .right = right };
}

/// A row of types under the names, numbers right-aligned, `NULL` spelled out and
/// `…` for what does not fit; the footer always gives the true size.
pub fn renderFitted(out: *std.Io.Writer, g: Grid, fit: Fit) !void {
    const n = g.ncols();
    if (n == 0) return out.print("({d} row{s})\n", .{ g.total_rows, if (g.total_rows == 1) "" else "s" });
    const kept = g.kept();
    const elide_rows = g.total_rows > fit.max_rows;
    const head: usize = if (elide_rows) fit.max_rows / 2 else kept;
    const tail_n: usize = if (elide_rows) fit.max_rows / 2 else 0;
    const tail_rows_kept = g.tail.len / n;
    const tail_from_ring = elide_rows and tail_rows_kept >= tail_n;

    var width_buf: [512]usize = undefined;
    const shown_cols = @min(n, width_buf.len);
    const widths = width_buf[0..shown_cols];
    for (widths, 0..) |*w, c| {
        w.* = @max(displayWidth(g.names[c]), displayWidth(g.types[c]));
        for (0..head) |r| w.* = @max(w.*, cellWidth(g.cell(r, c)));
        for (0..tail_n) |t| w.* = @max(w.*, cellWidth(tailCell(g, tail_from_ring, tail_n, t, c)));
        w.* = @min(w.*, cell_max);
    }
    const cf = fitColumns(widths, fit.width);
    const dim = if (fit.color) "\x1b[2m" else "";
    const bold = if (fit.color) "\x1b[1m" else "";
    const reset = if (fit.color) "\x1b[0m" else "";

    const Row = struct {
        fn write(o: *std.Io.Writer, gg: Grid, ws: []const usize, c: ColumnFit, style: []const u8, rs: []const u8, dm: []const u8, ctx: anytype) !void {
            var first = true;
            for (0..ws.len) |i| {
                const in_left = i < c.left;
                const in_right = i >= ws.len - c.right;
                if (!in_left and !in_right) continue;
                if (!first) try o.writeAll("  ");
                if (in_right and i == ws.len - c.right and c.left + c.right < ws.len) try o.print("{s}…{s}  ", .{ dm, rs });
                first = false;
                try ctx.cell(o, gg, i, ws[i], style, rs, dm);
            }
            if (c.right == 0 and c.left < ws.len) try o.print("  {s}…{s}", .{ dm, rs });
            try o.writeByte('\n');
        }
    };

    const Names = struct {
        fn cell(_: @This(), o: *std.Io.Writer, gg: Grid, i: usize, w: usize, style: []const u8, rs: []const u8, _: []const u8) !void {
            try o.writeAll(style);
            try aligned(o, gg.names[i], w, gg.right[i]);
            try o.writeAll(rs);
        }
    };
    const Types = struct {
        fn cell(_: @This(), o: *std.Io.Writer, gg: Grid, i: usize, w: usize, style: []const u8, rs: []const u8, _: []const u8) !void {
            try o.writeAll(style);
            try aligned(o, gg.types[i], w, gg.right[i]);
            try o.writeAll(rs);
        }
    };
    const Rule = struct {
        fn cell(_: @This(), o: *std.Io.Writer, _: Grid, _: usize, w: usize, _: []const u8, rs: []const u8, dm: []const u8) !void {
            try o.writeAll(dm);
            try o.splatBytesAll("-", w);
            try o.writeAll(rs);
        }
    };
    const Gap = struct {
        fn cell(_: @This(), o: *std.Io.Writer, gg: Grid, i: usize, w: usize, _: []const u8, rs: []const u8, dm: []const u8) !void {
            try o.writeAll(dm);
            try aligned(o, "…", w, gg.right[i]);
            try o.writeAll(rs);
        }
    };
    const Data = struct {
        value: *const fn (Grid, usize, usize) ?[]const u8,
        row: usize,
        color: bool,
        fn cell(self: @This(), o: *std.Io.Writer, gg: Grid, i: usize, w: usize, _: []const u8, rs: []const u8, _: []const u8) !void {
            if (self.value(gg, self.row, i)) |s| {
                const st = if (self.color) palette.value(kindOf(gg.types[i]), s) else "";
                try o.writeAll(st);
                try alignedCell(o, s, w, gg.right[i]);
                if (st.len > 0) try o.writeAll(rs);
                return;
            }
            if (self.color) try o.writeAll(palette.null_);
            try aligned(o, "NULL", w, gg.right[i]);
            try o.writeAll(rs);
        }
    };
    const Pick = struct {
        fn kept_(gg: Grid, r: usize, c: usize) ?[]const u8 {
            return gg.cell(r, c);
        }
        fn ring(gg: Grid, r: usize, c: usize) ?[]const u8 {
            return gg.tail[r * gg.names.len + c];
        }
    };

    try Row.write(out, g, widths, cf, bold, reset, dim, Names{});
    try Row.write(out, g, widths, cf, dim, reset, dim, Types{});
    try Row.write(out, g, widths, cf, "", reset, dim, Rule{});
    for (0..head) |r| try Row.write(out, g, widths, cf, "", reset, dim, Data{ .value = Pick.kept_, .row = r, .color = fit.color });
    if (elide_rows) {
        try Row.write(out, g, widths, cf, "", reset, dim, Gap{});
        for (0..tail_n) |t| {
            if (tail_from_ring)
                try Row.write(out, g, widths, cf, "", reset, dim, Data{ .value = Pick.ring, .row = tail_rows_kept - tail_n + t, .color = fit.color })
            else
                try Row.write(out, g, widths, cf, "", reset, dim, Data{ .value = Pick.kept_, .row = kept - tail_n + t, .color = fit.color });
        }
    }

    const cols_cut = cf.left + cf.right < n;
    try out.writeAll(dim);
    try out.writeByte('(');
    try thousands(out, g.total_rows);
    try out.print(" row{s}", .{if (g.total_rows == 1) "" else "s"});
    if (cols_cut or elide_rows) try out.print(" × {d} columns", .{n});
    if (cols_cut) try out.print(", {d} shown", .{cf.left + cf.right});
    if ((cols_cut or elide_rows) and fit.hint.len > 0) try out.print(" — {s}", .{fit.hint});
    try out.print("){s}\n", .{reset});
}

fn tailCell(g: Grid, from_ring: bool, tail_n: usize, t: usize, c: usize) ?[]const u8 {
    const n = g.names.len;
    if (from_ring) return g.tail[(g.tail.len / n - tail_n + t) * n + c];
    return g.cell(g.kept() - tail_n + t, c);
}

fn cellWidth(s: ?[]const u8) usize {
    return displayWidth(s orelse "NULL");
}

fn thousands(out: *std.Io.Writer, v: usize) !void {
    var digits: [24]u8 = undefined;
    const s = std.fmt.bufPrint(&digits, "{d}", .{v}) catch unreachable;
    for (s, 0..) |ch, i| {
        if (i != 0 and (s.len - i) % 3 == 0) try out.writeByte(',');
        try out.writeByte(ch);
    }
}

fn aligned(out: *std.Io.Writer, s: []const u8, width: usize, right: bool) !void {
    const w = displayWidth(s);
    const pad = if (width > w) width - w else 0;
    if (right) try out.splatBytesAll(" ", pad);
    try out.writeAll(s);
    if (!right) try out.splatBytesAll(" ", pad);
}

/// Control characters become spaces so a newline in a value cannot break the
/// grid; overflow is cut with `…` (`cut`).
pub fn alignedCell(out: *std.Io.Writer, s: []const u8, width: usize, right: bool) !void {
    const c = cut(s, width);
    if (right) try out.splatBytesAll(" ", c.pad);
    var it = wcwidth.Iter{ .s = s[0..c.end] };
    while (it.next()) |ch| try shownChar(out, s[ch.start..ch.end]);
    if (c.ellipsis) try out.writeAll("…");
    if (!right) try out.splatBytesAll(" ", c.pad);
}

/// One character of a cell as drawn: a control character as a space.
pub fn shownChar(out: *std.Io.Writer, ch: []const u8) !void {
    if (ch[0] < 0x20 or ch[0] == 0x7f) return out.writeByte(' ');
    return out.writeAll(ch);
}

/// How `s` fills `width` columns: its first `end` bytes, then `…` when it is cut,
/// then `pad` spaces. A cut ends on a character, so a wide one that would straddle
/// the `…` is left out and its column padded instead.
pub const Cut = struct { end: usize, ellipsis: bool, pad: usize };

pub fn cut(s: []const u8, width: usize) Cut {
    const w = displayWidth(s);
    if (w <= width) return .{ .end = s.len, .ellipsis = false, .pad = width - w };
    if (width == 0) return .{ .end = 0, .ellipsis = false, .pad = 0 };
    const f = wcwidth.fit(s, width - 1);
    return .{ .end = f.end, .ellipsis = true, .pad = width - 1 - f.cols };
}

/// Width in terminal columns, not bytes: padding by bytes misaligned every
/// non-ASCII row, and by code points every CJK or emoji one.
pub const displayWidth = wcwidth.width;

fn padded(out: *std.Io.Writer, s: []const u8, width: usize) !void {
    try out.writeAll(s);
    const w = displayWidth(s);
    try out.splatBytesAll(" ", if (width > w) width - w else 0);
}

test "fitColumns: everything when it fits, else both ends around an elided middle" {
    try std.testing.expectEqual(ColumnFit{ .left = 3, .right = 0 }, fitColumns(&.{ 4, 4, 4 }, 80));
    try std.testing.expectEqual(ColumnFit{ .left = 2, .right = 1 }, fitColumns(&.{ 10, 10, 10, 10, 10, 10 }, 40));
    try std.testing.expectEqual(ColumnFit{ .left = 1, .right = 0 }, fitColumns(&.{ 90, 5 }, 40));
}

test "renderFitted: types row, right-aligned numbers, NULL, cut cells, elided rows and columns" {
    const names = [_][]const u8{ "id", "name", "note", "amount" };
    const tys = [_][]const u8{ "int", "string?", "string", "float" };
    const right = [_]bool{ true, false, false, true };
    var cells: [6 * 4]?[]const u8 = undefined;
    const ids = [_][]const u8{ "1", "2", "3", "4", "5", "6" };
    for (0..6) |r| {
        cells[r * 4 + 0] = ids[r];
        cells[r * 4 + 1] = if (r == 1) null else "ana";
        cells[r * 4 + 2] = "a value that is much longer than forty columns wide";
        cells[r * 4 + 3] = "10.5";
    }
    const g = Grid{ .names = &names, .types = &tys, .right = &right, .cells = &cells, .total_rows = 6 };

    var buf: [2048]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try renderFitted(&w, g, .{ .width = 30, .max_rows = 4, .hint = "\\view scrolls it" });
    try std.testing.expectEqualStrings(
        \\ id  name     …  amount
        \\int  string?  …   float
        \\---  -------  …  ------
        \\  1  ana      …    10.5
        \\  2  NULL     …    10.5
        \\  …  …        …       …
        \\  5  ana      …    10.5
        \\  6  ana      …    10.5
        \\(6 rows × 4 columns, 3 shown — \view scrolls it)
        \\
    , w.buffered());

    w = std.Io.Writer.fixed(&buf);
    try renderFitted(&w, g, .{ .width = 200 });
    var it = std.mem.splitScalar(u8, w.buffered(), '\n');
    _ = it.next();
    _ = it.next();
    _ = it.next();
    try std.testing.expectEqualStrings("  1  ana      a value that is much longer than forty …    10.5", it.next().?);
}

test "renderFitted measures CJK, emoji, a combining mark, a ZWJ family and a flag by the columns a terminal gives them" {
    const names = [_][]const u8{ "k", "v" };
    const tys = [_][]const u8{ "string", "int" };
    const right = [_]bool{ false, true };
    const cells = [_]?[]const u8{
        "東京",                                   "1",
        "😀",                                     "2",
        "cafe\u{0301}",                             "3",
        "👨\u{200D}👩\u{200D}👧\u{200D}👦", "4",
        "🇧🇷",                                 "5",
    };
    const g = Grid{ .names = &names, .types = &tys, .right = &right, .cells = &cells, .total_rows = 5 };
    var buf: [1024]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try renderFitted(&w, g, .{ .width = 80 });
    try std.testing.expectEqualStrings(
        "k         v\n" ++
            "string  int\n" ++
            "------  ---\n" ++
            "東京      1\n" ++
            "😀        2\n" ++
            "cafe\u{0301}      3\n" ++
            "👨\u{200D}👩\u{200D}👧\u{200D}👦        4\n" ++
            "🇧🇷        5\n" ++
            "(5 rows)\n",
        w.buffered(),
    );
}

test "renderFitted pads Thai, Hebrew and Arabic marks, a zero-width space and decomposed Hangul by the columns a terminal draws, a soft hyphen one" {
    const names = [_][]const u8{ "k", "v" };
    const tys = [_][]const u8{ "string", "int" };
    const right = [_]bool{ false, true };
    const cells = [_]?[]const u8{
        "\u{0E17}\u{0E35}\u{0E48}",                                                 "1",
        "a\u{200B}b",                                                               "2",
        "\u{1112}\u{1161}\u{11AB}\u{1100}\u{116E}\u{11A8}",                         "3",
        "\u{05E9}\u{05B8}\u{05C1}\u{05DC}\u{05D5}\u{05B9}\u{05DD}",                 "4",
        "\u{0645}\u{064E}\u{0631}\u{0652}\u{062D}\u{064E}\u{0628}\u{064B}\u{0627}", "5",
        "co\u{00AD}op",                                                             "6",
        "abc",                                                                      "7",
    };
    const g = Grid{ .names = &names, .types = &tys, .right = &right, .cells = &cells, .total_rows = 7 };
    var buf: [1024]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try renderFitted(&w, g, .{ .width = 80 });
    try std.testing.expectEqualStrings(
        "k         v\n" ++
            "string  int\n" ++
            "------  ---\n" ++
            "\u{0E17}\u{0E35}\u{0E48}         1\n" ++
            "a\u{200B}b        2\n" ++
            "\u{1112}\u{1161}\u{11AB}\u{1100}\u{116E}\u{11A8}      3\n" ++
            "\u{05E9}\u{05B8}\u{05C1}\u{05DC}\u{05D5}\u{05B9}\u{05DD}      4\n" ++
            "\u{0645}\u{064E}\u{0631}\u{0652}\u{062D}\u{064E}\u{0628}\u{064B}\u{0627}     5\n" ++
            "co\u{00AD}op     6\n" ++
            "abc       7\n" ++
            "(7 rows)\n",
        w.buffered(),
    );

    w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "\u{0E17}\u{0E35}\u{0E48}\u{0E17}\u{0E35}\u{0E48}x", 2, false);
    try std.testing.expectEqualStrings("\u{0E17}\u{0E35}\u{0E48}…", w.buffered());
}

test "renderFitted gives a text-style symbol one column and an emoji-presentation one two: ✓ ★ ❤ one, ✅ ⭐ and ❤ with VS16 two" {
    const names = [_][]const u8{ "k", "v" };
    const tys = [_][]const u8{ "string", "int" };
    const right = [_]bool{ false, true };
    const cells = [_]?[]const u8{
        "\u{2713}",         "1",
        "\u{2605}",         "2",
        "\u{2705}",         "3",
        "\u{2B50}",         "4",
        "\u{2764}",         "5",
        "\u{2764}\u{FE0F}", "6",
    };
    for ([_][]const u8{ "\u{2713}", "\u{2605}", "\u{2764}" }) |s| try std.testing.expectEqual(@as(usize, 1), displayWidth(s));
    for ([_][]const u8{ "\u{2705}", "\u{2B50}", "\u{2764}\u{FE0F}" }) |s| try std.testing.expectEqual(@as(usize, 2), displayWidth(s));
    const g = Grid{ .names = &names, .types = &tys, .right = &right, .cells = &cells, .total_rows = 6 };
    var buf: [1024]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try renderFitted(&w, g, .{ .width = 80 });
    try std.testing.expectEqualStrings(
        "k         v\n" ++
            "string  int\n" ++
            "------  ---\n" ++
            "\u{2713}         1\n" ++
            "\u{2605}         2\n" ++
            "\u{2705}        3\n" ++
            "\u{2B50}        4\n" ++
            "\u{2764}         5\n" ++
            "\u{2764}\u{FE0F}        6\n" ++
            "(6 rows)\n",
        w.buffered(),
    );

    w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "\u{2764}\u{FE0F}\u{2605}", 2, false);
    try std.testing.expectEqualStrings("… ", w.buffered());
    w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "\u{2764}\u{2605}x", 2, false);
    try std.testing.expectEqualStrings("\u{2764}…", w.buffered());
}

test "a cut cell ends on a character: a wide one that would straddle the … is left out and its column padded" {
    var buf: [64]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "東京都庁", 4, false);
    try std.testing.expectEqualStrings("東… ", w.buffered());
    w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "東京都庁", 4, true);
    try std.testing.expectEqualStrings(" 東…", w.buffered());
    w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "東京都庁", 5, false);
    try std.testing.expectEqualStrings("東京…", w.buffered());
    w = std.Io.Writer.fixed(&buf);
    try alignedCell(&w, "naïve\ttext", 7, false);
    try std.testing.expectEqualStrings("naïve …", w.buffered());
    try std.testing.expectEqual(@as(usize, 7), displayWidth(w.buffered()));
}

test "table cells of every kind" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const batches = try celltext.goldenBatches(a);
    const cells = try a.alloc([]const u8, batches.len);
    for (batches, cells) |batch, *c| {
        const tw = try TableWriter.open(std.testing.allocator, batch.schema.*);
        defer tw.deinit();
        try tw.writeBatch(a, batch);
        var w = std.Io.Writer.Allocating.init(a);
        for (tw.cells.items, 0..) |cell, i| {
            if (i > 0) try w.writer.writeByte(' ');
            if (cell) |s| try w.writer.print("[{s}]", .{s}) else try w.writer.writeAll("null");
        }
        c.* = w.written();
    }
    const tiny = celltext.golden_tiny;
    try celltext.expectGolden(&.{
        "[true] [false] null",
        "[0] [-1] [-9223372036854775808] [9223372036854775807] null",
        "[0.1] [0] [-0] [" ++ tiny ++ "] [1000000000000000000000] [-2.25] [nan] [inf] [-inf] null",
        "[123.45] [-0.0007] [5] [0.12345] [-18446744073709.551615] [0.00] null",
        "[] [plain] [tab\there] [line\nbreak] [cr\rlf\r\n] [say \"hi\"] [O'Brien] [back\\slash\\] [a\\Nb] [\\N ] [NULL] [a\x01b\x02c] [a,b;c:d.e-1 0] [\xc3\xb3 \xf0\x9f\x98\x80] [\x00nul] [sixteen bytes and more\x01] null",
        "[\\x] [\\x706c61696e] [\\x0102205c20090a22] [\\xc3b3] null",
        "[1970-01-01] [2024-01-01] [0000-01-01] [-5877641-06-24] null",
        "[00:00:00] [01:02:03.000001] [23:59:59.999999] null",
        "[1970-01-01 00:00:00] [2024-01-01 00:00:00.123456] [1969-12-31 23:59:59.999999] [0001-01-01 00:00:00] null",
        "[[\"a b\",null]] null",
        "[1] [a b] [2.50] null null null [-2] [] [-0.1]",
    }, cells);
}

test "renderPlain spells a null NULL, so it is never read as an empty string" {
    const gpa = std.testing.allocator;
    const fields = [_]types.Schema.Field{
        .{ .name = "prev", .ty = types.Type.init(.int).asNullable() },
        .{ .name = "empty", .ty = types.Type.init(.string) },
    };
    const tw = try TableWriter.open(gpa, .{ .fields = &fields });
    defer tw.deinit();
    try tw.cells.appendSlice(&.{ null, try gpa.dupe(u8, "") });
    tw.nrows = 1;

    var buf: [256]u8 = undefined;
    var w = std.Io.Writer.fixed(&buf);
    try tw.renderPlain(&w);
    try std.testing.expectEqualStrings("prev  empty\n----  -----\nNULL       \n(1 row)\n", w.buffered());
}
