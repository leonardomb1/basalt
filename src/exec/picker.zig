//! Rows picked of a batch's columns by a lane's filter, runtime filter or join, which
//! hands on undecoded (`Column.Later`) the columns the operator above reads no value of
//! (`runtime/lanes/later.zig`): only which rows of them are left is worked out, so a
//! column carried through several joins is gathered once, for the rows at the end of
//! them, and one nothing reads any more never is. What is handed on so, and a column of
//! which every row is left, lives as long as the operator's input batch does.

const Batch = @import("batch.zig").Batch;
const column = @import("column.zig");
const std = @import("std");
const takeCol = @import("op/join.zig").takeCol;
const types = @import("../lang/types.zig");

const Column = column.Column;

/// The row of a build side that a left join's row with no match takes: a null.
pub const no_row = std.math.maxInt(usize);

pub const Picker = struct {
    arena: std.mem.Allocator,
    /// The rows left, in order; null for all of them.
    rows: ?[]const usize,
    len: usize,
    /// Some of `rows` are `no_row`.
    outer: bool = false,
    /// The last rows a column came with, and those of them left: the columns a scan or a
    /// join hands on together share them.
    seen: ?[]const usize = null,
    left: []const usize = &.{},

    /// `c`'s rows left: as they are to be gathered later when `leave`, else gathered.
    pub fn take(self: *Picker, c: Column, leave: bool) !Column {
        if (c.later) |l| {
            const rows = if (l.rows) |was| try self.of(was) else self.rows;
            if (!leave) return self.typed(try l.vtable.take(l.src, self.arena, rows));
            var out = c;
            out.len = self.len;
            out.later.?.rows = rows;
            return self.typed(out);
        }
        if (leave and !c.codes_only) {
            const w = try self.arena.create(Whole);
            w.* = .{ .c = c, .outer = self.outer };
            return self.typed(try later(self.arena, c.ty, self.len, .{ .src = w, .vtable = &Whole.vtable, .rows = self.rows }));
        }
        const rows = self.rows orelse return c;
        return self.typed(try (Whole{ .c = c, .outer = self.outer }).pick(self.arena, rows));
    }

    fn typed(self: *const Picker, c: Column) Column {
        var out = c;
        if (self.outer) out.ty = c.ty.asNullable();
        return out;
    }

    fn of(self: *Picker, was: []const usize) ![]const usize {
        const rows = self.rows orelse return was;
        if (self.seen) |s| if (s.ptr == was.ptr and s.len == was.len) return self.left;
        const out = try self.arena.alloc(usize, rows.len);
        if (self.outer) {
            for (out, rows) |*o, r| o.* = if (r == no_row) no_row else was[r];
        } else for (out, rows) |*o, r| o.* = was[r];
        self.seen = was;
        self.left = out;
        return out;
    }
};

/// The `kept` rows of `b` that `alive` marks, all when null, each column gathered or, as
/// `leave` lets it, handed on undecoded.
pub fn gather(arena: std.mem.Allocator, b: Batch, alive: ?[]const bool, kept: usize, leave: []const bool) !Batch {
    const cols = try arena.alloc(Column, b.columns.len);
    var p = Picker{ .arena = arena, .rows = null, .len = kept };
    const out = Batch{ .schema = b.schema, .columns = cols, .len = kept };
    if (kept == 0) {
        for (b.columns, cols) |c, *o| o.* = try Column.none(arena, c.ty);
        return out;
    }
    const sel = if (kept == b.len) null else try column.Selection.init(arena, alive.?, kept);
    for (b.columns, cols, leave) |c, *o, l| {
        const s = sel orelse {
            o.* = try p.take(c, l);
            continue;
        };
        if (c.later == null and (c.codes_only or !l)) {
            o.* = try column.select(arena, c, s);
            continue;
        }
        if (p.rows == null) p.rows = try column.selRows(arena, s);
        o.* = try p.take(c, l);
    }
    return out;
}

/// A column of `len` rows of `ty` that holds none of them yet.
pub fn later(arena: std.mem.Allocator, ty: types.Type, len: usize, l: Column.Later) !Column {
    var c = try Column.none(arena, ty);
    c.len = len;
    c.later = l;
    return c;
}

/// A decoded column whose rows were picked but not gathered.
const Whole = struct {
    c: Column,
    outer: bool,

    fn pick(self: Whole, arena: std.mem.Allocator, rows: []const usize) !Column {
        if (!self.outer) return column.pick(arena, self.c, rows);
        const at = try arena.alloc(usize, rows.len);
        const none = try arena.alloc(bool, rows.len);
        for (rows, at, none) |r, *a, *n| {
            n.* = r == no_row;
            a.* = if (n.*) 0 else r;
        }
        if (!self.c.codes_only) return takeCol(arena, self.c, at, none);
        var out = try column.pick(arena, self.c, at);
        for (none, 0..) |nul, i| if (nul) out.validity.setValid(i, false);
        return out;
    }

    fn take(p: *anyopaque, arena: std.mem.Allocator, rows: ?[]const usize) anyerror!Column {
        const self: *Whole = @ptrCast(@alignCast(p));
        return if (rows) |r| self.pick(arena, r) else self.c;
    }

    fn all(p: *anyopaque) anyerror!Column {
        const self: *Whole = @ptrCast(@alignCast(p));
        return self.c;
    }

    const vtable = Column.Later.VTable{ .take = take, .all = all };
};
