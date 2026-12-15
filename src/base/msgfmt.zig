//! Message formatting for cold error paths. A comptime format of only `{s}` and `{d}`
//! over text and integers is rendered at run time by one shared function, so each
//! message costs a call instead of its own `std.fmt` instantiation; any other format
//! goes to `std.fmt`. Either way the text is what `std.fmt` prints.
const std = @import("std");
const Writer = std.Io.Writer;

pub const Arg = union(enum) {
    s: []const u8,
    u: usize,
    i: isize,
    f: struct { v: *const anyopaque, print: *const fn (*const anyopaque, *Writer) Writer.Error!void },
};

pub const Args = []const Arg;

fn Printer(comptime spec: []const u8, comptime T: type) type {
    return struct {
        fn print(v: *const anyopaque, w: *Writer) Writer.Error!void {
            return w.print("{" ++ spec ++ "}", .{@as(*const T, @ptrCast(@alignCast(v))).*});
        }
    };
}

fn Static(comptime T: type, comptime x: T) type {
    return struct {
        const c: T = x;
    };
}

fn positional(comptime fmt: []const u8) bool {
    @setEvalBranchQuota(fmt.len * 40 + 1000);
    var i: usize = 0;
    while (std.mem.indexOfScalarPos(u8, fmt, i, '{')) |k| : (i = k + 2) {
        if (k + 1 < fmt.len and (fmt[k + 1] == '[' or std.ascii.isDigit(fmt[k + 1]))) return true;
    }
    return false;
}

fn specsOf(comptime fmt: []const u8, comptime n: usize) [n][]const u8 {
    @setEvalBranchQuota(fmt.len * 40 + 1000);
    var out: [n][]const u8 = undefined;
    var next: usize = 0;
    var i: usize = 0;
    while (i < fmt.len) : (i += 1) {
        if (fmt[i] != '{' and fmt[i] != '}') continue;
        if (i + 1 < fmt.len and fmt[i + 1] == fmt[i]) {
            i += 1;
            continue;
        }
        if (fmt[i] == '}') @compileError("unmatched } in " ++ fmt);
        const close = std.mem.indexOfScalarPos(u8, fmt, i, '}') orelse @compileError("unclosed { in " ++ fmt);
        const spec = fmt[i + 1 .. close];
        if (std.mem.indexOfAny(u8, spec, "{[") != null or (spec.len > 0 and std.ascii.isDigit(spec[0])))
            @compileError("positional or named placeholder in " ++ fmt);
        if (next >= n) @compileError("too few arguments for " ++ fmt);
        out[next] = spec;
        next += 1;
        i = close;
    }
    if (next != n) @compileError("too many arguments for " ++ fmt);
    return out;
}

/// `specsOf`, worked out once per format in a scope of its own: comptime branches
/// add up over a whole function body, so one holding many messages would run out
/// of them summing every message's.
fn Specs(comptime fmt: []const u8, comptime n: usize) type {
    return struct {
        const of = specsOf(fmt, n);
    };
}

/// `args.*` as `render` takes them, so a helper formats every message in one
/// non-generic function: `{s}` over text and `{d}` over an integer render
/// directly, any other placeholder through `std.fmt` from a pointer into `args`.
pub inline fn list(comptime fmt: []const u8, args: anytype) [@typeInfo(@TypeOf(args.*)).@"struct".fields.len]Arg {
    const fields = @typeInfo(@TypeOf(args.*)).@"struct".fields;
    const specs = Specs(fmt, fields.len).of;
    var out: [fields.len]Arg = undefined;
    inline for (fields, specs, 0..) |f, spec, k| {
        const v = if (f.is_comptime) &Static(f.type, @field(args, f.name)).c else &@field(args, f.name);
        out[k] = switch (comptime direct(spec, f.type)) {
            .s => .{ .s = v.* },
            .u => .{ .u = v.* },
            .i => .{ .i = v.* },
            .f => .{ .f = .{ .v = @ptrCast(v), .print = Printer(spec, f.type).print } },
        };
    }
    return out;
}

fn direct(comptime spec: []const u8, comptime T: type) std.meta.Tag(Arg) {
    const kind = argKind(T) orelse return .f;
    if (std.mem.eql(u8, spec, "s")) return if (kind == .s) .s else .f;
    if (std.mem.eql(u8, spec, "d")) return if (kind == .s) .f else kind;
    return .f;
}

fn argKind(comptime T: type) ?std.meta.Tag(Arg) {
    return switch (@typeInfo(T)) {
        .comptime_int => .i,
        .int => |n| if (n.bits > @bitSizeOf(usize)) null else if (n.signedness == .signed) .i else .u,
        .pointer => |p| switch (p.size) {
            .slice => if (p.child == u8) .s else null,
            .one => switch (@typeInfo(p.child)) {
                .array => |a| if (a.child == u8) .s else null,
                else => null,
            },
            else => null,
        },
        else => null,
    };
}

fn render(w: *Writer, fmt: []const u8, args: []const Arg) Writer.Error!void {
    var rest = fmt;
    var next: usize = 0;
    while (std.mem.indexOfAny(u8, rest, "{}")) |k| {
        if (rest[k + 1] == rest[k]) {
            try w.writeAll(rest[0 .. k + 1]);
            rest = rest[k + 2 ..];
            continue;
        }
        try w.writeAll(rest[0..k]);
        switch (args[next]) {
            .s => |s| try w.writeAll(s),
            .u => |u| try w.printInt(u, 10, .lower, .{}),
            .i => |v| try w.printInt(v, 10, .lower, .{}),
            .f => |f| try f.print(f.v, w),
        }
        next += 1;
        rest = rest[std.mem.indexOfScalarPos(u8, rest, k, '}').? + 1 ..];
    }
    try w.writeAll(rest);
}

pub fn bufRender(buf: []u8, fmt: []const u8, args: []const Arg) error{NoSpaceLeft}![]u8 {
    var w: Writer = .fixed(buf);
    render(&w, fmt, args) catch return error.NoSpaceLeft;
    return w.buffered();
}

pub fn clipRender(buf: []u8, fmt: []const u8, args: []const Arg) []u8 {
    return bufRender(buf, fmt, args) catch clip(buf);
}

pub fn allocRender(gpa: std.mem.Allocator, fmt: []const u8, args: []const Arg) error{OutOfMemory}![]u8 {
    var aw = try Writer.Allocating.initCapacity(gpa, fmt.len);
    defer aw.deinit();
    render(&aw.writer, fmt, args) catch return error.OutOfMemory;
    return aw.toOwnedSlice();
}

/// `std.fmt.bufPrint`.
pub inline fn bufPrint(buf: []u8, comptime fmt: []const u8, args: anytype) error{NoSpaceLeft}![]u8 {
    return bufRender(buf, fmt, &list(fmt, &args));
}

/// `std.fmt.allocPrint`.
pub inline fn allocPrint(gpa: std.mem.Allocator, comptime fmt: []const u8, args: anytype) error{OutOfMemory}![]u8 {
    if (comptime positional(fmt)) return std.fmt.allocPrint(gpa, fmt, args);
    return allocRender(gpa, fmt, &list(fmt, &args));
}

/// `Writer.print`.
pub inline fn print(w: *Writer, comptime fmt: []const u8, args: anytype) Writer.Error!void {
    return render(w, fmt, &list(fmt, &args));
}

/// `bufPrint` filling `buf`, ending in `...` when the message does not fit.
pub inline fn clipPrint(buf: []u8, comptime fmt: []const u8, args: anytype) []u8 {
    return clipRender(buf, fmt, &list(fmt, &args));
}

fn clip(buf: []u8) []u8 {
    @memcpy(buf[buf.len - 3 ..], "...");
    return buf;
}

fn expectSame(comptime fmt: []const u8, args: anytype) !void {
    var a: [64]u8 = undefined;
    var b: [64]u8 = undefined;
    try std.testing.expectEqualStrings(try std.fmt.bufPrint(&a, fmt, args), try bufPrint(&b, fmt, args));
}

test "runtime rendering prints what std.fmt prints" {
    const s: []const u8 = "x";
    const n: u8 = 200;
    const m: i64 = -42;
    try expectSame("plain", .{});
    try expectSame("{s} and {d}, {d}{{}}{s}", .{ s, n, m, "lit" });
    try expectSame("{{{d}}} {d}", .{ 7, @as(usize, 0) });
}

test "clipPrint ends a message too long for its buffer in ..." {
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("abcde...", clipPrint(&buf, "abc{s}", .{"defghij"}));
    try std.testing.expectEqualStrings("ab1", clipPrint(&buf, "ab{d}", .{1}));
}

fn expectList(comptime fmt: []const u8, args: anytype) !void {
    var a: [128]u8 = undefined;
    var b: [128]u8 = undefined;
    try std.testing.expectEqualStrings(try std.fmt.bufPrint(&a, fmt, args), try bufRender(&b, fmt, &list(fmt, &args)));
}

test "list renders every spec as std.fmt does" {
    const s: []const u8 = "x";
    const o: ?[]const u8 = null;
    const z: [:0]const u8 = "zz";
    const n: u32 = 0xbeef;
    const m: i64 = -42;
    const f: f64 = 1.5;
    const big: u128 = 1 << 100;
    const E = enum { alpha };
    try expectList("plain", .{});
    try expectList("{s} and {d}, {d}{{}}{s} {s}", .{ s, n, m, "lit", z });
    try expectList("{{{d}}} {d}", .{ 7, @as(usize, 0) });
    try expectList("{x:0>8}|{X}|{x:0>2}|{c}", .{ n, n, @as(u8, 7), @as(u8, 'q') });
    try expectList("{d} {d:.2} {e} {d}", .{ f, f, f, big });
    try expectList("{?s} {any} {s: <6}| {t} {d}", .{ o, E.alpha, s, E.alpha, 12 });
    var buf: [8]u8 = undefined;
    try std.testing.expectEqualStrings("abcde...", clipRender(&buf, "abc{s}", &list("abc{s}", &.{"defghij"})));
}
