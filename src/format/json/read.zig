//! JSON and NDJSON as rows, for a file, stdin or a REST response alike. The input
//! is a run of JSON values (NDJSON, or values one after another), a top-level array
//! whose elements are the rows, or, with `items`, the array at that path of one
//! document. A row is an object; anything else is a row of NULLs, and a single
//! object is one row.
//!
//! Columns come from the first `sample` rows (`Infer`): their keys in the order first
//! met, each typed from the values it took there, NULLs aside: integers INT, any
//! float FLOAT, booleans BOOL, strings, nested objects and arrays, or a mix of kinds,
//! STRING, nested values as compact JSON text. A key never seen with a value is a
//! STRING, of unknown type when the sample read the whole input, so it unifies with
//! any type as a CSV column of NULLs does (`Type.nullColumn`); the first of several
//! files is not the whole input. Every row, sampled or later, is read into those
//! columns as `CAST` reads a value (`Rows`): a key missing from a row is NULL, while
//! a value its column cannot read fails the read (`JsonPastSample`), as a CSV cell
//! past its sniffed type does, and so does a key not among the columns. A read the
//! query projects (`project`) decodes only the columns it names and passes over every
//! other key, so no value or key it never asked for fails it; `sample` widens the
//! rows the columns are typed from.
//!
//! The input streams: values are cut out of a buffer that holds about one batch of
//! rows (`Scan`), each validated and read in place by `exec/json.zig`, never built
//! into a tree. Only `items` reads its document whole, to find the path in it.

const Batch = @import("../../exec/batch.zig").Batch;
const Value = @import("../../exec/value.zig").Value;
const column = @import("../../exec/column.zig");
const cell = @import("../../exec/cell.zig");
const driver = @import("../../exec/driver.zig");
const eval = @import("../../exec/eval.zig");
const jt = @import("../../exec/json.zig");
const stream = @import("../stream.zig");
const std = @import("std");
const filemap = @import("../../base/filemap.zig");
const types = @import("../../lang/types.zig");

pub const Error = error{ InvalidJson, JsonPastSample, OutOfMemory } || std.Io.Reader.ShortError;

pub const Shape = enum { auto, ndjson, json };

pub const Options = struct {
    shape: Shape = .auto,
    items: ?[]const u8 = null,
    sample: usize = 1024,
    batch_rows: usize = 2048,
    chunk: usize = 64 << 10,
    schema: ?types.Schema = null,
    /// The columns the query takes, when it names them (a projection, perhaps of
    /// none): only those are decoded (`projected`), and a key past the sample is one it
    /// never asked for, passed over. Null hands on every column, and such a key fails
    /// the read, as its values would be lost.
    project: ?[]const []const u8 = null,
    /// Whether this input is all that is read, so a sample that reaches its end has
    /// seen every row; false for the first of several files.
    alone: bool = true,
    /// The file read, naming it in a message (`files.Files` sets it per file).
    source_name: []const u8 = "",
    /// The whole mapped file a lane's slice of it lies in, so a message names a row
    /// by its line in the file rather than its place in the slice.
    whole: []const u8 = "",
};

pub const Infer = struct {
    names: std.ArrayListUnmanaged([]const u8) = .empty,
    samples: std.ArrayListUnmanaged(types.Sample) = .empty,
    index: std.StringHashMapUnmanaged(usize) = .empty,
    /// Whether the noted rows are the whole input, so a key never seen with a value
    /// is of unknown type (`Type.nullColumn`).
    whole: bool = false,

    /// Notes one row's keys and value kinds.
    pub fn note(self: *Infer, arena: std.mem.Allocator, row: []const u8) Error!void {
        if (row[0] != '{') return;
        var m = jt.Members.root(row);
        while (m.next()) |mem| {
            const key = try jt.decodeString(arena, mem.key);
            const gop = try self.index.getOrPut(arena, key);
            if (!gop.found_existing) {
                gop.key_ptr.* = try arena.dupe(u8, key);
                gop.value_ptr.* = self.names.items.len;
                try self.names.append(arena, gop.key_ptr.*);
                try self.samples.append(arena, .none);
            }
            const s = &self.samples.items[gop.value_ptr.*];
            if (kindOf(mem.value)) |k| s.* = types.widenSample(s.*, k);
        }
    }

    /// A value's kind, null for JSON null; strings and nested values are text, but
    /// for the strings the writer spells a float JSON has no number for.
    fn kindOf(raw: []const u8) ?types.TypeKind {
        return switch (raw[0]) {
            'n' => null,
            't', 'f' => .bool,
            '"' => if (nonFiniteText(raw)) .float else .string,
            '{', '[' => .string,
            else => switch (jt.number(raw)) {
                .int => .int,
                .float, .text => .float,
            },
        };
    }

    pub fn schema(self: *const Infer, arena: std.mem.Allocator) Error!types.Schema {
        const fields = try arena.alloc(types.Schema.Field, self.names.items.len);
        for (fields, self.names.items, self.samples.items) |*f, n, s| f.* = .{
            .name = n,
            .ty = if (s.kind()) |k| types.Type.init(k).asNullable() else types.Type.nullColumn(self.whole),
        };
        return .{ .fields = fields };
    }
};

/// `"NaN"`, `"Infinity"` or `"-Infinity"`, as `jsontext.nonFinite` writes them.
fn nonFiniteText(raw: []const u8) bool {
    for ([_][]const u8{ "\"NaN\"", "\"Infinity\"", "\"-Infinity\"" }) |t| if (std.mem.eql(u8, raw, t)) return true;
    return false;
}

/// What a read takes of its rows: `all` hands on every column, so a key in none fails
/// it, as its values would be lost; `named` takes the columns a query names and passes
/// over every other key, its value never read; `all_but` hands on every column but
/// those a `* EXCEPT` left out (`driver.all_but`), passing over only their keys;
/// `none` reads no value, its one column, kept as a batch needs a column to count
/// (`driver.narrowed`), all NULLs.
pub const Take = enum { all, named, all_but, none };

/// `schema` narrowed to `project`, the columns the query takes, and how a read takes
/// its rows; every column, `all`, without one.
pub fn projected(arena: std.mem.Allocator, schema: types.Schema, project: ?[]const []const u8) Error!struct { schema: types.Schema, take: Take } {
    const p = project orelse return .{ .schema = schema, .take = .all };
    const n = try driver.narrowed(arena, schema, p);
    return .{ .schema = n.schema, .take = if (n.blind) .none else if (driver.leftOut(p) != null) .all_but else .named };
}

pub const Rows = struct {
    schema: types.Schema,
    index: std.StringHashMapUnmanaged(usize) = .empty,
    /// The columns a key may land in: `schema`'s, or none when `Take.none` reads none.
    picks: []const types.Schema.Field,
    builders: []column.Builder,
    fast: []Fast,
    vals: []?[]const u8,
    /// Whether each picked value is a plain string (`jt.objectMembers`), which a
    /// STRING column takes as it stands.
    plain: []bool,
    len: usize = 0,
    /// A key in no column is passed over rather than refused: the read is projected.
    skip_strays: bool,
    /// Under `Take.all_but`, the keys passed over, those a `* EXCEPT` left out; any
    /// other key in no column fails the read.
    left_out: []const []const u8 = &.{},
    /// Where the row at hand is, for a message (`located`): numbered from `first` as
    /// a `noun` of the input `source`, or, when `whole` maps the file the row's text
    /// lies in, by the line that text starts on.
    first: u64 = 0,
    source: []const u8 = "",
    noun: []const u8 = "JSON row",
    whole: []const u8 = "",

    /// A column's shortcut, chosen once from its type: a plain number or a literal
    /// appended as `read` would append it, without the `Value` and cast between.
    const Fast = enum { none, int, float, bool, str };

    /// `e`, a key or value past the sample in the row `text`, its message led by
    /// where the row is.
    fn located(self: *const Rows, e: Error, text: []const u8) Error {
        @branchHint(.cold);
        if (e != error.JsonPastSample) return e;
        const msg = eval.takeFailure(e) orelse return e;
        var at_buf: [96]u8 = undefined;
        var buf: [640]u8 = undefined;
        const full = std.fmt.bufPrint(&buf, "{s}{s}{s}: {s}", .{ self.source, if (self.source.len > 0) ": " else "", self.where(&at_buf, text), msg }) catch msg;
        return @errorCast(eval.explain(error.JsonPastSample, full));
    }

    /// The row `text` is not JSON: the read fails naming where it is.
    fn invalid(self: *const Rows, text: []const u8) Error {
        @branchHint(.cold);
        var at_buf: [96]u8 = undefined;
        var buf: [640]u8 = undefined;
        const full = std.fmt.bufPrint(&buf, "{s}{s}{s} is not valid JSON", .{ self.source, if (self.source.len > 0) ": " else "", self.where(&at_buf, text) }) catch "a JSON row is not valid JSON";
        return @errorCast(eval.explain(error.InvalidJson, full));
    }

    /// Where the row `text` is: its line in the file when `whole` maps it, else its
    /// number among the rows.
    fn where(self: *const Rows, buf: []u8, text: []const u8) []const u8 {
        const base = @intFromPtr(self.whole.ptr);
        const p = @intFromPtr(text.ptr);
        return if (self.whole.len > 0 and p >= base and p <= base + self.whole.len)
            std.fmt.bufPrint(buf, "JSON line {d}", .{std.mem.count(u8, self.whole[0 .. p - base], "\n") + 1}) catch ""
        else
            std.fmt.bufPrint(buf, "{s} {d}", .{ self.noun, self.first + self.len + 1 }) catch "";
    }

    pub fn init(arena: std.mem.Allocator, schema: types.Schema, take: Take, capacity: usize) Error!Rows {
        var r = Rows{
            .schema = schema,
            .picks = if (take == .none) &.{} else schema.fields,
            .skip_strays = take == .named or take == .none,
            .builders = try arena.alloc(column.Builder, schema.fields.len),
            .fast = try arena.alloc(Fast, schema.fields.len),
            .vals = try arena.alloc(?[]const u8, schema.fields.len),
            .plain = try arena.alloc(bool, schema.fields.len),
        };
        for (r.builders, r.fast, schema.fields, 0..) |*b, *fa, f, i| {
            b.* = try column.Builder.initCapacity(arena, f.ty, @max(capacity, 1));
            fa.* = switch (f.ty.kind) {
                .int => .int,
                .float => .float,
                .bool => .bool,
                .string => .str,
                else => .none,
            };
            if (take != .none) try r.index.put(arena, f.name, i);
        }
        return r;
    }

    /// Appends one row, validated here: each column's key, the last of its name, read as
    /// its column's type, NULL when absent or unreadable. An object is validated and its
    /// members picked in one pass (`jt.objectMembers`); a key not among the columns is
    /// refused only once the whole row is known to be JSON, as a validated row's was.
    pub fn add(self: *Rows, arena: std.mem.Allocator, row: []const u8) Error!void {
        @memset(self.vals, null);
        @memset(self.plain, false);
        if (row[0] == '{') {
            var pick = Pick{ .rows = self, .arena = arena };
            jt.objectMembers(row, &pick) catch |e| switch (e) {
                error.Fallback => return self.addDeep(arena, row),
                error.InvalidJson => return self.invalid(row),
                error.OutOfMemory => return error.OutOfMemory,
            };
            if (pick.stray) |key| return self.located(strayKey(key), row);
        } else jt.validate(arena, row) catch |e| return if (e == error.InvalidJson) self.invalid(row) else e;
        return self.append(arena, row);
    }

    /// The object row at the start of `t` read in the one pass that finds its end: how
    /// many bytes it took, or null when it is not read so, the caller then cutting the
    /// row out and handing it to `add`. Nothing is appended unless it was read whole.
    pub fn addPrefix(self: *Rows, arena: std.mem.Allocator, t: []const u8) Error!?usize {
        @memset(self.vals, null);
        @memset(self.plain, false);
        var pick = Pick{ .rows = self, .arena = arena };
        const end = jt.objectPrefix(t, &pick) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            error.InvalidJson, error.Fallback => return null,
        };
        if (pick.stray) |key| return self.located(strayKey(key), t);
        try self.append(arena, t);
        return end;
    }

    /// A row nested past what `jt.objectMembers` reads alone, validated whole first.
    fn addDeep(self: *Rows, arena: std.mem.Allocator, row: []const u8) Error!void {
        jt.validate(arena, row) catch |e| return if (e == error.InvalidJson) self.invalid(row) else e;
        var pick = Pick{ .rows = self, .arena = arena };
        var m = jt.Members.root(row);
        while (m.next()) |mem| try pick.member(mem.key, false, mem.value, false);
        if (pick.stray) |key| return self.located(strayKey(key), row);
        return self.append(arena, row);
    }

    /// Where each member of a row goes: rows mostly repeat one key order, so a key is
    /// first tried as the column after the last one matched.
    const Pick = struct {
        rows: *Rows,
        arena: std.mem.Allocator,
        at: usize = 0,
        stray: ?[]const u8 = null,

        pub inline fn member(p: *Pick, raw_key: []const u8, plain: bool, value: []const u8, plain_value: bool) jt.Error!void {
            const key = if (plain) raw_key else try jt.decodeString(p.arena, raw_key);
            const fields = p.rows.picks;
            const ci = if (p.at < fields.len and sameName(fields[p.at].name, key)) p.at else p.rows.index.get(key) orelse {
                if (!p.rows.skip_strays and p.stray == null and !listed(p.rows.left_out, key)) p.stray = key;
                return;
            };
            p.rows.vals[ci] = value;
            p.rows.plain[ci] = plain_value;
            p.at = ci + 1;
        }
    };

    /// `std.mem.eql` for a key against a column's name, a name of 8 bytes or more
    /// compared as its first and last 8, which cover it.
    inline fn sameName(name: []const u8, key: []const u8) bool {
        if (name.len != key.len) return false;
        if (name.len < 8) return std.mem.eql(u8, name, key);
        const head = std.mem.readInt(u64, name[0..8], .little) == std.mem.readInt(u64, key[0..8], .little);
        const tail = std.mem.readInt(u64, name[name.len - 8 ..][0..8], .little) == std.mem.readInt(u64, key[key.len - 8 ..][0..8], .little);
        return head and tail and (name.len <= 16 or std.mem.eql(u8, name[8 .. name.len - 8], key[8 .. key.len - 8]));
    }

    fn strayKey(key: []const u8) Error {
        return pastSample("the key `{s}` is not among the keys of the rows sampled to type the columns, so its values would be dropped", .{clip(key)});
    }

    /// The picked values of the row `text` appended to their columns.
    fn append(self: *Rows, arena: std.mem.Allocator, text: []const u8) Error!void {
        const fields = self.schema.fields;
        for (self.builders, self.vals, fields, self.fast, self.plain) |*b, raw, f, fa, plain| {
            if (raw) |t| if (try appendFast(b, fa, t, plain)) continue;
            const v = read(arena, raw, f) catch |e| return self.located(e, text);
            b.append(v) catch |e| return switch (e) {
                error.OutOfMemory => error.OutOfMemory,
                error.CastFailed => error.InvalidJson,
            };
        }
        self.len += 1;
    }

    /// Appends `raw` by its column's shortcut when it is the plain case the shortcut
    /// reads exactly as `read` would; false leaves it to `read`. A fixed-width cell
    /// assumes its room: `init` sized every column for the rows a `Rows` ever holds.
    fn appendFast(b: *column.Builder, fa: Fast, raw: []const u8, plain: bool) Error!bool {
        switch (fa) {
            .none => return false,
            .str => {
                if (!plain) return false;
                b.appendStr(raw[1 .. raw.len - 1]) catch return error.OutOfMemory;
            },
            .int => b.appendAsAssumeCapacity(.i64, cell.intFast(raw) orelse return false),
            .float => {
                const x = cell.floatFast(raw) orelse return false;
                if (x == 0) return false;
                b.appendAsAssumeCapacity(.f64, x);
            },
            .bool => b.appendAsAssumeCapacity(.b, switch (raw[0]) {
                't' => true,
                'f' => false,
                else => return false,
            }),
        }
        return true;
    }

    pub fn finish(self: *Rows, arena: std.mem.Allocator, schema: *const types.Schema) Error!Batch {
        const cols = try arena.alloc(column.Column, self.builders.len);
        for (self.builders, cols) |*b, *c| c.* = try b.finish();
        return .{ .schema = schema, .columns = cols, .len = self.len };
    }

    /// A JSON value as its column's type, as CAST reads it; a STRING column takes any
    /// value as text, and a value another column cannot read fails the read.
    fn read(arena: std.mem.Allocator, raw_in: ?[]const u8, f: types.Schema.Field) Error!Value {
        const raw = raw_in orelse return .null;
        if (f.ty.kind == .string) return switch (try jt.cell(arena, raw)) {
            .null => .null,
            .text => |t| .{ .string = t },
        };
        const src: Value = switch (raw[0]) {
            'n' => return .null,
            't' => .{ .bool = true },
            'f' => .{ .bool = false },
            '"' => .{ .string = try jt.decodeString(arena, raw[1 .. raw.len - 1]) },
            '{', '[' => return mismatch(raw, f),
            else => switch (jt.number(raw)) {
                .int => |x| .{ .int = x },
                .float => |x| .{ .float = x },
                .text => |t| .{ .string = t },
            },
        };
        return eval.castValueTyped(arena, src, f.ty) catch |e| switch (e) {
            error.OutOfMemory => error.OutOfMemory,
            else => mismatch(raw, f),
        };
    }

    fn mismatch(raw: []const u8, f: types.Schema.Field) Error {
        return pastSample("the value {s} in `{s}` is not {s}, the type the sampled rows gave the column", .{ clip(raw), clip(f.name), @tagName(f.ty.kind) });
    }
};

/// A read that met a key or value its sampled columns cannot hold: refused, never
/// dropped or NULLed, with the way to widen the sample.
fn pastSample(comptime fmt: []const u8, args: anytype) Error {
    var buf: [400]u8 = undefined;
    const head = std.fmt.bufPrint(&buf, fmt, args) catch "a JSON key or value falls outside its sampled columns";
    var full: [480]u8 = undefined;
    const msg = std.fmt.bufPrint(&full, "{s}; read with a larger WITH (sample = N) so the sample reaches it", .{head}) catch head;
    return @errorCast(eval.explain(error.JsonPastSample, msg));
}

fn listed(names: []const []const u8, key: []const u8) bool {
    for (names) |n| if (std.mem.eql(u8, n, key)) return true;
    return false;
}

fn clip(s: []const u8) []const u8 {
    return if (s.len <= 60) s else s[0..60];
}

/// The columns of `rows`, each a validated row's text, from the first `sample`.
pub fn schemaOf(arena: std.mem.Allocator, rows: []const []const u8, sample: usize) Error!types.Schema {
    var infer = Infer{};
    for (rows[0..@min(rows.len, sample)]) |row| try infer.note(arena, row);
    return infer.schema(arena);
}

/// `rows`, each a validated row's text, read into `schema`'s columns as one batch,
/// taken as `take` says (`projected`): an API's items, `first` of them read before,
/// as a message counts them.
pub fn batchOf(arena: std.mem.Allocator, schema: *const types.Schema, rows: []const []const u8, take: Take, first: u64) Error!Batch {
    var r = try Rows.init(arena, schema.*, take, rows.len);
    r.first = first;
    r.noun = "API item";
    for (rows) |row| try r.add(arena, row);
    return r.finish(arena, schema);
}

/// The rows of one validated document: the array at `items`, or the document itself,
/// each element a row and an object a single row. Null when `items` is absent or
/// null, or what it names is neither an array nor an object.
pub fn rowsOf(arena: std.mem.Allocator, doc: []const u8, items: ?[]const u8) Error!?[]const []const u8 {
    const at = if (items) |p| (try field(arena, doc, p)) orelse return null else doc;
    const t = std.mem.trimLeft(u8, at, " \t\r\n");
    switch (t[0]) {
        '[' => {
            var out = std.array_list.Managed([]const u8).init(arena);
            var it = jt.Elements.root(t);
            while (it.next()) |e| try out.append(e);
            return out.items;
        },
        '{' => return try arena.dupe([]const u8, &.{t}),
        else => return null,
    }
}

/// The value at `path` (`a.b`, `a[0].b`) of a validated document, null when missing
/// or JSON null.
pub fn field(arena: std.mem.Allocator, doc: []const u8, path: []const u8) Error!?[]const u8 {
    const v = (try jt.path(arena, doc, path)) orelse return null;
    return if (std.mem.eql(u8, v, "null")) null else v;
}

pub const Scan = struct {
    in: ?*std.Io.Reader,
    gpa: std.mem.Allocator,
    buf: std.ArrayListUnmanaged(u8) = .empty,
    at: usize = 0,
    eof: bool = false,
    chunk: usize,
    array: bool = false,
    state: enum { start, first, more, done } = .start,
    mapped: bool = false,
    released: usize = 0,
    /// Bytes of the input dropped from the front of `buf`, so `base + at` is where
    /// the scan stands in the input; and the span of the value `next` last returned.
    base: u64 = 0,
    last_start: u64 = 0,
    last_end: u64 = 0,

    const release_every = 4 << 20;

    /// A scan of `text`, a slice of a file mapping read in place: nothing is copied,
    /// and the pages behind the scan are released as it goes (`filemap.dropPages`).
    pub fn ofMapped(gpa: std.mem.Allocator, text: []const u8) Scan {
        var sc = Scan{ .in = null, .gpa = gpa, .chunk = 0, .eof = true, .mapped = true };
        sc.buf.items = @constCast(text);
        return sc;
    }

    pub fn deinit(self: *Scan) void {
        if (!self.mapped) self.buf.deinit(self.gpa);
    }

    /// Reads at least `min` more bytes unless the stream ends first; false when nothing came.
    fn fill(self: *Scan, min: usize) Error!bool {
        if (self.eof) return false;
        if (self.at > 0 and self.at * 2 >= self.buf.items.len) {
            const rest = self.buf.items.len - self.at;
            std.mem.copyForwards(u8, self.buf.items[0..rest], self.buf.items[self.at..]);
            self.buf.items.len = rest;
            self.base += self.at;
            self.at = 0;
        }
        const want = @max(min, self.chunk);
        try self.buf.ensureUnusedCapacity(self.gpa, want);
        var got: usize = 0;
        while (got < want) {
            const dst = self.buf.unusedCapacitySlice();
            const ask = @min(dst.len, want - got);
            const n = try self.in.?.readSliceShort(dst[0..ask]);
            self.buf.items.len += n;
            got += n;
            if (n < ask) {
                self.eof = true;
                break;
            }
        }
        return got > 0;
    }

    /// The next byte after whitespace, reading more as needed; null at the end.
    fn peek(self: *Scan) Error!?u8 {
        while (true) {
            while (self.at < self.buf.items.len) : (self.at += 1) switch (self.buf.items[self.at]) {
                ' ', '\t', '\n', '\r' => {},
                else => return self.buf.items[self.at],
            };
            if (!try self.fill(0)) return null;
        }
    }

    /// The unread text from the next non-blank byte, for a reader that finds a row's
    /// end itself and then takes it with `advance`; null at the end of what is held.
    pub fn unread(self: *Scan) Error!?[]const u8 {
        if (self.array) return null;
        _ = (try self.peek()) orelse return null;
        return self.buf.items[self.at..];
    }

    /// Where the line holding the value at `i` in `buf` starts, when only spaces and
    /// tabs come before it there; else the value's own start. In the input's offsets.
    pub fn lead(self: *const Scan, i: usize) u64 {
        var j = i;
        while (j > 0 and (self.buf.items[j - 1] == ' ' or self.buf.items[j - 1] == '\t')) j -= 1;
        if (j > 0 and self.buf.items[j - 1] != '\n') j = i;
        if (j == 0 and self.base > 0) j = i;
        return self.base + j;
    }

    /// Takes the next `n` bytes as read, releasing the mapped pages behind them.
    pub fn advance(self: *Scan, n: usize) void {
        self.at += n;
        if (self.mapped and self.at - self.released >= release_every) {
            filemap.dropPages(self.buf.items[self.released..self.at]);
            self.released = self.at;
        }
    }

    /// Whether the input is one top-level array, judged by its first byte.
    pub fn detect(self: *Scan) Error!bool {
        return (try self.peek()) == '[';
    }

    /// The next whole value's text, or null at the end; in `array` mode the elements
    /// of the one top-level array. The text lives until the next call.
    pub fn next(self: *Scan) Error!?[]const u8 {
        if (self.array) {
            switch (self.state) {
                .start => {
                    if ((try self.peek()) != '[') return error.InvalidJson;
                    self.at += 1;
                    self.state = .first;
                },
                .done => return null,
                else => {},
            }
            const c = (try self.peek()) orelse return error.InvalidJson;
            if (c == ']') {
                self.at += 1;
                self.state = .done;
                if ((try self.peek()) != null) return error.InvalidJson;
                return null;
            }
            if (self.state == .more) {
                if (c != ',') return error.InvalidJson;
                self.at += 1;
            }
            self.state = .more;
        }
        _ = (try self.peek()) orelse {
            if (self.array) return error.InvalidJson;
            return null;
        };
        while (true) {
            const t = self.buf.items[self.at..];
            if (valueEnd(t, self.eof)) |end| {
                self.last_start = self.lead(self.at);
                self.advance(end);
                self.last_end = self.base + self.at;
                return t[0..end];
            }
            if (self.eof) return error.InvalidJson;
            _ = try self.fill(t.len);
        }
    }

    /// Just past the value at the start of `t`, or null when `t` ends inside it. A
    /// number or literal ends at a delimiter, or at the end of the input.
    fn valueEnd(t: []const u8, eof: bool) ?usize {
        switch (t[0]) {
            '"' => return stringEnd(t, 0),
            '{', '[' => return jt.skipNested(t, 0),
            else => {
                const e = std.mem.indexOfAny(u8, t, " \t\r\n,]}") orelse return if (eof) t.len else null;
                return if (e == 0) 1 else e;
            },
        }
    }

    fn stringEnd(t: []const u8, i: usize) ?usize {
        var j = i + 1;
        while (jt.findAny("\"\\", t, j)) |k| {
            if (t[k] == '"') return k + 1;
            j = k + 2;
        }
        return null;
    }
};

pub const Reader = struct {
    arena: std.mem.Allocator,
    scan: Scan,
    opts: Options,
    schema: types.Schema,
    take: Take = .all,
    whole: ?[]const u8 = null,
    elems: ?jt.Elements = null,
    held: []const []const u8 = &.{},
    held_spans: []const [2]u64 = &.{},
    held_at: usize = 0,
    rows_seen: u64 = 0,
    /// The rows handed on so far, numbering the next batch's for a message.
    emitted: u64 = 0,
    done: bool = false,
    /// Whether typing the columns read the whole input: an `items` document, or a
    /// sample that reached its end.
    read_all: bool = false,

    pub fn open(arena: std.mem.Allocator, gpa: std.mem.Allocator, in: *std.Io.Reader, opts: Options) Error!*Reader {
        return start(arena, .{ .in = in, .gpa = gpa, .chunk = opts.chunk }, opts);
    }

    /// A reader of `text`, a slice of a file mapping, read in place (`Scan.ofMapped`).
    pub fn openMapped(arena: std.mem.Allocator, gpa: std.mem.Allocator, text: []const u8, opts: Options) Error!*Reader {
        return start(arena, Scan.ofMapped(gpa, text), opts);
    }

    fn start(arena: std.mem.Allocator, scan: Scan, opts: Options) Error!*Reader {
        const self = try arena.create(Reader);
        self.* = .{ .arena = arena, .scan = scan, .opts = opts, .schema = undefined };
        errdefer self.scan.deinit();
        if (opts.items) |path| {
            while (try self.scan.fill(0)) {}
            const doc = self.scan.buf.items;
            try jt.validateItems(arena, doc, path);
            if (std.mem.trim(u8, doc, " \t\r\n").len == 0) return error.InvalidJson;
            const from = try jt.pathAt(arena, doc, path);
            const at = if (from) |i| doc[i..] else "[]";
            self.read_all = true;
            if (jt.rootKind(at) == .array) {
                self.whole = at;
                self.elems = jt.Elements.root(at);
            } else {
                const one = (try jt.path(arena, doc, path)).?;
                self.whole = one;
                self.held = try arena.dupe([]const u8, &.{one});
            }
        } else {
            self.scan.array = switch (opts.shape) {
                .ndjson => false,
                .json, .auto => try self.scan.detect(),
            };
        }
        if (opts.schema) |sch| {
            self.schema = sch;
            return self.narrow();
        }
        var infer = Infer{};
        var held = std.array_list.Managed([]const u8).init(arena);
        var spans = std.array_list.Managed([2]u64).init(arena);
        try held.appendSlice(self.held);
        for (self.held) |_| try spans.append(.{ 0, 0 });
        while (held.items.len < opts.sample) {
            const row = (try self.nextRow(arena, true)) orelse {
                infer.whole = opts.alone;
                self.read_all = true;
                break;
            };
            try held.append(try arena.dupe(u8, row));
            try spans.append(.{ self.scan.last_start, self.scan.last_end });
        }
        for (held.items) |row| try infer.note(arena, row);
        self.held = held.items;
        self.held_spans = spans.items;
        self.schema = try infer.schema(arena);
        return self.narrow();
    }

    /// `schema` narrowed to the columns the query takes; narrowing again changes
    /// nothing, so a later file or a lane handed the narrowed columns reads alike.
    fn narrow(self: *Reader) Error!*Reader {
        const p = try projected(self.arena, self.schema, self.opts.project);
        self.schema = p.schema;
        self.take = p.take;
        return self;
    }

    pub fn next(self: *Reader, arena: std.mem.Allocator) Error!?Batch {
        return self.nextInto(arena, null);
    }

    /// `next`, each row's span in the input appended to `spans` (its start, then
    /// the byte past its value).
    fn nextInto(self: *Reader, arena: std.mem.Allocator, spans: ?*[2]column.Builder) Error!?Batch {
        if (self.done) return null;
        var rows = try Rows.init(arena, self.schema, self.take, self.opts.batch_rows);
        if (self.opts.project) |p| rows.left_out = driver.leftOut(p) orelse &.{};
        rows.first = self.emitted;
        rows.source = self.opts.source_name;
        rows.whole = self.opts.whole;
        while (rows.len < self.opts.batch_rows) {
            if (self.held_at < self.held.len) {
                try rows.add(arena, self.held[self.held_at]);
                if (spans) |sp| try spanOf(sp, self.held_spans[self.held_at]);
                self.held_at += 1;
                continue;
            }
            if (self.elems == null and self.whole == null) if (try self.scan.unread()) |t| if (t[0] == '{') {
                if (try rows.addPrefix(arena, t)) |n| {
                    const from = self.scan.lead(self.scan.at);
                    self.scan.advance(n);
                    self.rows_seen += 1;
                    if (spans) |sp| try spanOf(sp, .{ from, self.scan.base + self.scan.at });
                    continue;
                }
            };
            const row = (try self.nextRow(arena, false)) orelse {
                self.done = true;
                break;
            };
            try rows.add(arena, row);
            if (spans) |sp| try spanOf(sp, .{ self.scan.last_start, self.scan.last_end });
        }
        if (rows.len == 0) return null;
        self.emitted += rows.len;
        return try rows.finish(arena, &self.schema);
    }

    fn spanOf(sp: *[2]column.Builder, at: [2]u64) Error!void {
        for (sp, at) |*b, v| b.append(.{ .int = @intCast(v) }) catch |e| return if (e == error.OutOfMemory) error.OutOfMemory else unreachable;
    }

    /// The next row's text after the held ones, checked as typing needs when `check`
    /// (`jt.validateRow`); every row is left to `Rows.add`, which validates it whole.
    fn nextRow(self: *Reader, arena: std.mem.Allocator, check: bool) Error!?[]const u8 {
        const row = if (self.elems) |*e| e.next() else if (self.whole != null) null else try self.scan.next();
        const r = row orelse return null;
        self.rows_seen += 1;
        if (check) try jt.validateRow(arena, r);
        return r;
    }

    pub fn close(self: *Reader) void {
        self.scan.deinit();
    }

    const vtable = driver.sourceVTable(Reader);

    pub fn source(self: *Reader) driver.Source {
        return .{ .ptr = self, .vtable = &vtable };
    }
};

pub const span_start = "\x00span_start";
pub const span_end = "\x00span_end";

/// One NDJSON input read serially, each row with the span of its object in the input
/// as two last columns (the start of its line when only spaces lead the object there,
/// else its first byte; and the byte past its closing brace), for a
/// rewrite that copies the bytes around the rows it changes as they stand. A
/// top-level array, or an `items` path, has no rows of their own lines: null.
pub const Spans = struct {
    reader: *Reader,
    schema: types.Schema,

    pub fn open(arena: std.mem.Allocator, reader: *Reader) Error!?*Spans {
        if (reader.scan.array or reader.whole != null or reader.elems != null or reader.opts.items != null) return null;
        const n = reader.schema.fields.len;
        const fields = try arena.alloc(types.Schema.Field, n + 2);
        @memcpy(fields[0..n], reader.schema.fields);
        fields[n] = .{ .name = span_start, .ty = types.Type.init(.int) };
        fields[n + 1] = .{ .name = span_end, .ty = types.Type.init(.int) };
        const self = try arena.create(Spans);
        self.* = .{ .reader = reader, .schema = .{ .fields = fields } };
        return self;
    }

    pub fn next(self: *Spans, arena: std.mem.Allocator) Error!?Batch {
        const cap = self.reader.opts.batch_rows;
        var sp = [2]column.Builder{ try column.Builder.initCapacity(arena, types.Type.init(.int), cap), try column.Builder.initCapacity(arena, types.Type.init(.int), cap) };
        const b = (try self.reader.nextInto(arena, &sp)) orelse return null;
        const cols = try arena.alloc(column.Column, b.columns.len + 2);
        @memcpy(cols[0..b.columns.len], b.columns);
        cols[b.columns.len] = try sp[0].finish();
        cols[b.columns.len + 1] = try sp[1].finish();
        return .{ .schema = &self.schema, .columns = cols, .len = b.len };
    }

    pub fn close(self: *Spans) void {
        self.reader.close();
    }

    pub fn source(self: *Spans) driver.Source {
        return .{ .ptr = self, .vtable = &spans_vtable };
    }

    const spans_vtable = driver.sourceVTable(Spans);
};

/// JSON files read as one table (`files.Files`); the first of several is not `alone`.
pub const Files = struct {
    const Table = @import("../files.zig").Files(Reader, Options);

    pub fn open(arena: std.mem.Allocator, gpa: std.mem.Allocator, files: []const []const u8, opts: Options) !*Table {
        var o = opts;
        o.alone = opts.alone and files.len <= 1;
        if (files.len > 1 and o.schema == null) o.schema = try sampleAcross(arena, gpa, files, opts);
        return Table.open(arena, gpa, files, o);
    }

    /// A folder's columns typed from up to `sample` rows read across its files in
    /// order, so a key a later file brings is in the sample once it reaches that file.
    fn sampleAcross(arena: std.mem.Allocator, gpa: std.mem.Allocator, files: []const []const u8, opts: Options) !types.Schema {
        var infer = Infer{};
        var left = opts.sample;
        var every = true;
        for (files) |path| {
            if (left == 0) {
                every = false;
                break;
            }
            const s = try stream.Stream.open(arena, path);
            defer s.close();
            var o = opts;
            o.sample = left;
            o.alone = false;
            const r = try Reader.open(arena, gpa, s.reader, o);
            defer r.close();
            for (r.held) |row| try infer.note(arena, row);
            if (r.held.len >= left) every = false;
            left -|= r.held.len;
        }
        infer.whole = every and opts.alone;
        return infer.schema(arena);
    }

    pub fn on(arena: std.mem.Allocator, gpa: std.mem.Allocator, s: *stream.Stream, rest: []const []const u8, opts: Options) !*Table {
        var o = opts;
        o.alone = opts.alone and rest.len == 0;
        return Table.on(arena, gpa, s, rest, o);
    }
};

const testing = std.testing;

fn readAll(a: std.mem.Allocator, text: []const u8, opts: Options) !struct { schema: types.Schema, rows: []const []const Value } {
    var in = std.Io.Reader.fixed(text);
    const r = try Reader.open(a, testing.allocator, &in, opts);
    defer r.close();
    var out = std.array_list.Managed([]const Value).init(a);
    while (try r.next(a)) |b| {
        for (0..b.len) |i| {
            const row = try a.alloc(Value, b.columns.len);
            for (row, b.columns) |*v, c| v.* = c.getValue(i);
            try out.append(row);
        }
    }
    return .{ .schema = r.schema, .rows = out.items };
}

test "NDJSON, an array and a lone object read as the same rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const forms = [_][]const u8{
        "{\"id\":1,\"name\":\"a\"}\n{\"id\":2,\"name\":\"b\"}\n",
        "  [ {\"id\":1,\"name\":\"a\"} , {\"id\":2,\"name\":\"b\"} ]  ",
        "{\"id\":1,\"name\":\"a\"}{\"id\":2,\"name\":\"b\"}",
    };
    for (forms) |text| {
        const got = try readAll(a, text, .{});
        try testing.expectEqual(@as(usize, 2), got.rows.len);
        try testing.expectEqualStrings("id", got.schema.fields[0].name);
        try testing.expectEqual(types.TypeKind.int, got.schema.fields[0].ty.kind);
        try testing.expectEqual(@as(i64, 2), got.rows[1][0].int);
        try testing.expectEqualStrings("b", got.rows[1][1].string);
    }
    const one = try readAll(a, "{\"x\":true}", .{});
    try testing.expectEqual(@as(usize, 1), one.rows.len);
    try testing.expect(one.rows[0][0].bool);
    const empty = try readAll(a, "[]", .{});
    try testing.expectEqual(@as(usize, 0), empty.rows.len);
    try testing.expectEqual(@as(usize, 0), (try readAll(a, " \n", .{})).rows.len);
}

test "columns come from the sampled rows: keys in first-met order, types widened" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const got = try readAll(a,
        \\{"a":1,"b":null}
        \\{"a":2.5,"c":true,"b":"x"}
        \\{"a":3,"d":[1,2],"e":null,"c":1}
    , .{ .sample = 3 });
    const want = [_]struct { []const u8, types.TypeKind }{ .{ "a", .float }, .{ "b", .string }, .{ "c", .string }, .{ "d", .string }, .{ "e", .string } };
    try testing.expectEqual(want.len, got.schema.fields.len);
    for (want, got.schema.fields) |w, f| {
        try testing.expectEqualStrings(w[0], f.name);
        try testing.expectEqual(w[1], f.ty.kind);
    }
    try testing.expectEqual(@as(f64, 1), got.rows[0][0].float);
    try testing.expectEqualStrings("true", got.rows[1][2].string);
    try testing.expectEqualStrings("[1,2]", got.rows[2][3].string);
}

test "a key with no value is of unknown type only when the sample read the whole input" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const text = "{\"k\":1,\"n\":null}\n{\"k\":2}\n";
    const Case = struct { doc: []const u8, o: Options, unknown: bool };
    const cases = [_]Case{
        .{ .doc = text, .o = .{}, .unknown = true },
        .{ .doc = text, .o = .{ .sample = 3 }, .unknown = true },
        .{ .doc = text, .o = .{ .sample = 2 }, .unknown = false },
        .{ .doc = text, .o = .{ .alone = false }, .unknown = false },
        .{ .doc = text, .o = .{ .sample = 1 }, .unknown = false },
        .{ .doc = "[{\"k\":1,\"n\":null},{\"k\":2}]", .o = .{}, .unknown = true },
        .{ .doc = "{\"rows\":[{\"k\":1,\"n\":null},{\"k\":2}]}", .o = .{ .items = "rows" }, .unknown = true },
        .{ .doc = "{\"rows\":{\"k\":1,\"n\":null}}", .o = .{ .items = "rows" }, .unknown = true },
    };
    for (cases) |c| {
        const n = (try readAll(a, c.doc, c.o)).schema.fields[1].ty;
        try testing.expectEqual(types.TypeKind.string, n.kind);
        try testing.expect(n.nullable);
        try testing.expectEqual(c.unknown, n.unknown);
    }
    try testing.expect(!(try schemaOf(a, &.{"{\"n\":null}"}, 8)).fields[0].ty.unknown);
}

test "Infer on widenSample types every key as the lattice it replaced did" {
    const Orig = struct {
        fn oracleInferKinds(arena: std.mem.Allocator, rows: []const []const u8) ![]const types.TypeKind {
            const Kind = enum { none, boolean, int, float, text };
            var names = std.StringArrayHashMap(Kind).init(arena);
            for (rows) |row| {
                if (row[0] != '{') continue;
                var m = jt.Members.root(row);
                while (m.next()) |mem| {
                    const gop = try names.getOrPut(try jt.decodeString(arena, mem.key));
                    if (!gop.found_existing) gop.value_ptr.* = .none;
                    const b: Kind = switch (mem.value[0]) {
                        'n' => .none,
                        't', 'f' => .boolean,
                        '"', '{', '[' => .text,
                        else => switch (jt.number(mem.value)) {
                            .int => .int,
                            .float, .text => .float,
                        },
                    };
                    const x = gop.value_ptr.*;
                    gop.value_ptr.* = if (x == .none) b else if (b == .none or x == b) x else if ((x == .int and b == .float) or (x == .float and b == .int)) .float else .text;
                }
            }
            const out = try arena.alloc(types.TypeKind, names.count());
            for (names.values(), out) |k, *o| o.* = switch (k) {
                .boolean => .bool,
                .int => .int,
                .float => .float,
                .none, .text => .string,
            };
            return out;
        }
    };
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x1f_e5);
    const r = prng.random();
    const vals = [_][]const u8{ "null", "true", "false", "1", "-7", "2.5", "1e3", "18446744073709551616", "\"s\"", "\"\"", "{\"x\":1}", "[1]", "[]" };
    const keys = [_][]const u8{ "a", "b", "c", "d" };
    var rows: [6][]const u8 = undefined;
    for (0..20_000) |_| {
        const nrows = 1 + r.uintLessThan(usize, rows.len);
        for (rows[0..nrows]) |*row| {
            var t = std.Io.Writer.Allocating.init(a);
            try t.writer.writeByte('{');
            for (0..r.uintLessThan(usize, keys.len + 1)) |i| {
                if (i > 0) try t.writer.writeByte(',');
                try t.writer.print("\"{s}\":{s}", .{ keys[r.uintLessThan(usize, keys.len)], vals[r.uintLessThan(usize, vals.len)] });
            }
            try t.writer.writeByte('}');
            row.* = t.written();
        }
        const want = try Orig.oracleInferKinds(a, rows[0..nrows]);
        const got = try schemaOf(a, rows[0..nrows], nrows);
        try testing.expectEqual(want.len, got.fields.len);
        for (want, got.fields) |k, f| {
            try testing.expectEqual(k, f.ty.kind);
            try testing.expect(f.ty.nullable and !f.ty.unknown);
        }
    }
}

test "a value its column reads as CAST would is kept; strings and escaped keys decode" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const got = try readAll(a,
        \\[{"ok":true,"n":1,"s\u0074":"a\nb"},{"ok":false,"n":"9","st":2},{"ok":null,"n":null,"st":[1]}]
    , .{ .sample = 1 });
    try testing.expectEqualStrings("st", got.schema.fields[2].name);
    try testing.expectEqualStrings("a\nb", got.rows[0][2].string);
    try testing.expectEqual(@as(i64, 9), got.rows[1][1].int);
    try testing.expectEqualStrings("2", got.rows[1][2].string);
    try testing.expect(got.rows[2][0].isNull());
    try testing.expectEqualStrings("[1]", got.rows[2][2].string);
}

test "past the sample, a value its column cannot read, or a key it never met, fails the read; a larger sample reads it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const bad = [_][]const u8{
        "{\"ok\":true,\"n\":1}\n{\"ok\":\"maybe\",\"n\":2}\n",
        "{\"ok\":true,\"n\":1}\n{\"ok\":true,\"n\":1e300}\n",
        "{\"ok\":true,\"n\":1}\n{\"ok\":true,\"n\":{\"x\":1}}\n",
        "{\"ok\":true,\"n\":1}\n{\"ok\":true,\"n\":2,\"late\":\"x\"}\n",
    };
    for (bad) |doc| {
        try testing.expectError(error.JsonPastSample, readAll(a, doc, .{ .sample = 1 }));
        try testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.JsonPastSample).?, "WITH (sample = N)") != null);
        _ = try readAll(a, doc, .{ .sample = 2 });
    }
}

test "items picks the array at a path; a value larger than the read chunk is whole" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const got = try readAll(a, "{\"meta\":{\"n\":2},\"data\":{\"rows\":[{\"k\":1},{\"k\":2}]}}", .{ .items = "data.rows" });
    try testing.expectEqual(@as(usize, 2), got.rows.len);
    try testing.expectEqual(@as(i64, 2), got.rows[1][0].int);
    try testing.expectEqual(@as(usize, 0), (try readAll(a, "{\"data\":{}}", .{ .items = "data.rows" })).rows.len);

    var big = std.array_list.Managed(u8).init(a);
    for (0..3) |i| {
        try big.writer().print("{{\"i\":{d},\"pad\":\"", .{i});
        try big.appendNTimes('x', 5000);
        try big.appendSlice("\",\"tail\":{\"q\":[1,[2,\"]}\"]]}}\n");
    }
    const long = try readAll(a, big.items, .{ .chunk = 7, .batch_rows = 2, .sample = 1 });
    try testing.expectEqual(@as(usize, 3), long.rows.len);
    try testing.expectEqual(@as(i64, 2), long.rows[2][0].int);
    try testing.expectEqual(@as(usize, 5000), long.rows[2][1].string.len);
}

test "malformed or truncated input is an error, not rows" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "{\"a\":1", "[{\"a\":1},", "[{\"a\":1} {\"a\":2}]", "{\"a\":tru}", "[1] x" }) |bad| {
        try testing.expectError(error.InvalidJson, readAll(a, bad, .{}));
    }
}

test "a folder whose later file cannot be opened fails once and frees each reader once" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "1.jsonl", .data = "{\"k\":1}\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const files = [_][]const u8{ try std.fs.path.join(a, &.{ base, "1.jsonl" }), try std.fs.path.join(a, &.{ base, "gone.jsonl" }) };
    const f = try Files.open(a, std.testing.allocator, &files, .{ .sample = 1 });
    defer f.close();
    try std.testing.expect((try f.next(a)) != null);
    try std.testing.expectError(error.FileNotFound, f.next(a));
    try std.testing.expectError(error.FileNotFound, Files.open(a, std.testing.allocator, &files, .{}));
}

test "a folder's columns are typed from rows across its files, so a key a later file brings is read" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "1.jsonl", .data = "{\"k\":1}\n" });
    try tmp.dir.writeFile(.{ .sub_path = "2.jsonl", .data = "{\"k\":2,\"new\":true}\n" });
    const base = try tmp.dir.realpathAlloc(a, ".");
    const files = [_][]const u8{ try std.fs.path.join(a, &.{ base, "1.jsonl" }), try std.fs.path.join(a, &.{ base, "2.jsonl" }) };
    const f = try Files.open(a, std.testing.allocator, &files, .{});
    defer f.close();
    try std.testing.expectEqual(@as(usize, 2), f.schema.fields.len);
    try std.testing.expectEqualStrings("new", f.schema.fields[1].name);
    try std.testing.expectEqual(types.TypeKind.bool, f.schema.fields[1].ty.kind);
    var rows: usize = 0;
    while (try f.next(a)) |b| rows += b.len;
    try std.testing.expectEqual(@as(usize, 2), rows);
}

test "the column shortcuts append exactly what the general path does, whenever they take a value" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x15_0a);
    const r = prng.random();
    const alphabet = "0123456789000-.eE+";
    const edges = [_][]const u8{ "0", "-0", "007", "9223372036854775807", "-9223372036854775808", "123456789012345678", "1234567890123456", "0.1", "-0.0", "1e5", "2.50", "true", "false", "null", "\"9\"" };
    var taken: usize = 0;
    for (0..200_000 + edges.len) |n| {
        const raw = if (n < edges.len) edges[n] else blk: {
            const t = try a.alloc(u8, 1 + r.uintLessThan(usize, 20));
            for (t) |*c| c.* = alphabet[r.uintLessThan(usize, alphabet.len)];
            break :blk t;
        };
        for ([_]Rows.Fast{ .int, .float, .bool }) |fa| {
            const ty = types.Type.init(switch (fa) {
                .int => .int,
                .float => .float,
                else => .bool,
            }).asNullable();
            var fast = try column.Builder.initCapacity(a, ty, 1);
            if (!try Rows.appendFast(&fast, fa, raw, false)) continue;
            taken += 1;
            var slow = column.Builder.init(a, ty);
            try slow.append(try Rows.read(a, raw, .{ .name = "c", .ty = ty }));
            const want = (try slow.finish()).getValue(0);
            const got = (try fast.finish()).getValue(0);
            const same = switch (want) {
                .float => |x| got == .float and @as(u64, @bitCast(x)) == @as(u64, @bitCast(got.float)),
                else => std.meta.eql(want, got),
            };
            if (!same) {
                std.debug.print("{s} `{s}`: general {any}, shortcut {any}\n", .{ @tagName(fa), raw, want, got });
                return error.TestUnexpectedResult;
            }
        }
    }
    for ([_][]const u8{ "\"\"", "\"x\"", "\"1996-03-13\"", "\"DELIVER IN PERSON\"", "\"a b:c,{d}[e]\"" }) |raw| {
        const ty = types.Type.init(.string).asNullable();
        var fast = column.Builder.init(a, ty);
        try std.testing.expect(try Rows.appendFast(&fast, .str, raw, true));
        try std.testing.expect(!try Rows.appendFast(&fast, .str, raw, false));
        var slow = column.Builder.init(a, ty);
        try slow.append(try Rows.read(a, raw, .{ .name = "c", .ty = ty }));
        try std.testing.expectEqualStrings((try slow.finish()).getValue(0).string, (try fast.finish()).getValue(0).string);
    }
    try testing.expect(taken > 10_000);
}

/// The read a fuzz input's first byte picks: shape, an `items` path, a projection and
/// a read chunk of a few bytes, so values cross its edge; the rest is the document.
fn fuzzOptions(ctl: u8) Options {
    return .{
        .shape = ([_]Shape{ .auto, .ndjson, .json, .auto })[ctl & 3],
        .items = if (ctl & 4 != 0) "data.rows" else null,
        .project = if (ctl & 8 != 0) &.{ "a", "b" } else null,
        .sample = if (ctl & 16 != 0) 1 else 1024,
        .batch_rows = if (ctl & 32 != 0) 2 else 2048,
        .chunk = if (ctl & 64 != 0) 5 else 64 << 10,
    };
}

fn fuzzDrain(r: *Reader, a: std.mem.Allocator) void {
    while (r.next(a) catch return) |b| for (b.columns) |c| {
        for (0..b.len) |i| _ = c.getValue(i);
    };
}

/// The streaming reader, its spans, and the mapped one whole and cut into two lanes
/// at a newline, as `MappedCsv.lane` reads an NDJSON file, each typed by the first.
fn fuzzJson(_: void, input: []const u8) anyerror!void {
    const ctl: u8 = if (input.len > 0) input[0] else 0;
    const body = if (input.len > 0) input[1..] else input;
    const opts = fuzzOptions(ctl);
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    streamed: {
        var in = std.Io.Reader.fixed(body);
        const r = Reader.open(a, testing.allocator, &in, opts) catch break :streamed;
        defer r.close();
        if (ctl & 128 != 0) {
            const sp = (Spans.open(a, r) catch break :streamed) orelse break :streamed;
            while (sp.next(a) catch break :streamed) |_| {}
        } else fuzzDrain(r, a);
    }

    if (opts.items != null) return;
    var whole = opts;
    whole.shape = .ndjson;
    const first = Reader.openMapped(a, testing.allocator, body, whole) catch return;
    defer first.close();
    const mid = if (std.mem.indexOfScalarPos(u8, body, body.len / 2, '\n')) |n| n + 1 else body.len;
    for ([_][]const u8{ body[0..mid], body[mid..] }) |part| {
        var lane = whole;
        lane.schema = first.schema;
        lane.whole = body;
        const r = Reader.openMapped(a, testing.allocator, part, lane) catch continue;
        defer r.close();
        fuzzDrain(r, a);
    }
    fuzzDrain(first, a);
}

const fuzzJson_corpus = [_][]const u8{
    "\x00{\"a\":1,\"b\":\"x\",\"c\":[1,{\"d\":null}]}\n{\"a\":2.5,\"b\":true}\n{\"e\":\"\\u00e9\\n\"}\n",
    "\x02[{\"a\":1},{\"a\":-2e3,\"b\":{\"k\":[]}},7,\"s\"]",
    "\x04{\"meta\":{\"n\":2},\"data\":{\"rows\":[{\"a\":1},{\"b\":2}]}}",
    "\x11{\"a\":1}\n{\"a\":\"no\"}\n{\"z\":0}\n",
    "\x68{\"a\":\"\\\"]}\",\"b\":[[[[1]]]]}\r\n\n{\"a\":12345678901234567890,\"b\":1e400}\n",
    "\x80{\"a\":1} {\"a\":2}{\"a\":3}",
};

const fuzzJson_dict = [_][]const u8{ "{", "}", "[", "]", "\"", ":", ",", "\\", "\\u", "\\ud800", "\n", " ", "null", "true", "false", "-", "0", "1e", ".5", "\"a\"", "\"b\"", "\xff" };

test "fuzz: json and ndjson reader survives arbitrary bytes" {
    try std.testing.fuzz({}, fuzzJson, .{ .corpus = &fuzzJson_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzJson, &fuzzJson_corpus);
    try @import("../../testing/fuzzutil.zig").poundText(fuzzJson, &fuzzJson_corpus, &fuzzJson_dict);
}
