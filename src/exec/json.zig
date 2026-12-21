//! JSON read in place. `json_get`, `JSON_EACH` and the JSON array functions parse
//! one document per row, and `std.json` built a whole tree for each (a hash map per
//! object, a list per array, a copy of every string) to hand back one value or one
//! array's elements. This reads the text where it lies, in the On-Demand style of
//! simdjson and sonic-rs: `validate` checks the document without allocating, then
//! `path` and `Elements` locate values as slices of the original text, and only
//! what is returned is decoded. Everything after `validate` assumes it passed and
//! does not check the text again.
//!
//! What it accepts and refuses is `std.json`'s exactly, with duplicate keys allowed
//! as RFC 8259 allows them and the last one read (`duplicate_field_behavior =
//! .use_last`): a cell that is not JSON was an error and still is. A document
//! nested deeper than `max_depth` is handed to `std.json` to decide, so that case
//! is exact by construction. The values it returns are `std.json`'s too, as
//! `eval.jsonToValue` makes them (strings unquoted, numbers and booleans as their
//! text, containers as compact JSON); a randomized test holds the two against each
//! other.

const std = @import("std");
const utf8 = @import("../base/utf8.zig");
const jsontext = @import("jsontext.zig");
const hex = @import("../base/hex.zig");

pub const Error = error{ InvalidJson, OutOfMemory };

const max_depth = 128;

const parse_options: std.json.ParseOptions = .{ .duplicate_field_behavior = .use_last };

pub fn validate(arena: std.mem.Allocator, text: []const u8) Error!void {
    var v = Validator{ .t = text };
    v.run() catch |e| switch (e) {
        error.Invalid => return error.InvalidJson,
        error.Fallback => {
            _ = std.json.parseFromSliceLeaky(std.json.Value, arena, text, parse_options) catch |e2|
                return if (e2 == error.OutOfMemory) error.OutOfMemory else error.InvalidJson;
        },
    };
}

/// `validate` for a row sampled to type a read: its members checked, a value it
/// nests (an object or array inside it) only found whole by its brackets, as typing
/// takes such a value by its first byte. The read validates each row in full, so
/// what this lets by fails there.
pub fn validateRow(arena: std.mem.Allocator, text: []const u8) Error!void {
    var v = Validator{ .t = text, .shallow = true };
    v.run() catch |e| switch (e) {
        error.Invalid => return error.InvalidJson,
        error.Fallback => return validate(arena, text),
    };
}

/// `validate` for a document read by its `items` path: each container in the array
/// at `path` (a row) only found whole by its brackets (`skipNested`), as the read
/// validates each row it takes in full; everything else checked as `validate`
/// checks it. A document that repeats the path's last key is validated whole.
pub fn validateItems(arena: std.mem.Allocator, text: []const u8, p_in: []const u8) Error!void {
    const p = if (std.mem.startsWith(u8, p_in, "$")) p_in[1..] else p_in;
    var steps = std.array_list.Managed([]const u8).init(arena);
    var it = std.mem.tokenizeAny(u8, p, ".[]");
    while (it.next()) |s| try steps.append(s);
    var v = Validator{ .t = text, .steps = steps.items, .cur_on = 0 };
    v.run() catch |e| switch (e) {
        error.Invalid => return error.InvalidJson,
        error.Fallback => return validate(arena, text),
    };
    if (v.hits > 1) return validate(arena, text);
}

/// Just past the container opening at `i`, by its brackets outside strings, 64
/// bytes at a time: the bytes inside strings are the prefix XOR of the quotes'
/// mask, and the brackets outside them are counted, walked one by one only in a
/// block where the depth can reach zero. A block holding a backslash, and the last
/// few bytes, are walked byte by byte. Null when the text ends first, or a bracket
/// closes what was never opened.
pub fn skipNested(t: []const u8, i: usize) ?usize {
    var depth: usize = 0;
    var in_str = false;
    var j = i;
    while (j + 64 <= t.len) {
        const lo: @Vector(32, u8) = t[j..][0..32].*;
        const hi: @Vector(32, u8) = t[j + 32 ..][0..32].*;
        if (mask64(lo, hi, '\\') != 0) {
            const r = walk(t, j, j + 64, &depth, &in_str);
            if (r.done) return r.at;
            j = r.at.?;
            continue;
        }
        var inside = prefixXor(mask64(lo, hi, '"'));
        if (in_str) inside = ~inside;
        in_str = inside >> 63 == 1;
        const op = (mask64(lo, hi, '{') | mask64(lo, hi, '[')) & ~inside;
        const cl = (mask64(lo, hi, '}') | mask64(lo, hi, ']')) & ~inside;
        if (@popCount(cl) < depth) {
            depth = depth + @popCount(op) - @popCount(cl);
        } else {
            var bits = op | cl;
            while (bits != 0) : (bits &= bits - 1) {
                const b: u6 = @intCast(@ctz(bits));
                if (op >> b & 1 == 1) {
                    depth += 1;
                } else {
                    if (depth == 0) return null;
                    depth -= 1;
                    if (depth == 0) return j + b + 1;
                }
            }
        }
        j += 64;
    }
    const r = walk(t, j, t.len, &depth, &in_str);
    return if (r.done) r.at else null;
}

/// `skipNested` byte by byte over `t[from..to]`: done with the index past the
/// container when it closes, else where the next block starts (past `to` when an
/// escape straddles it).
fn walk(t: []const u8, from: usize, to: usize, depth: *usize, in_str: *bool) struct { done: bool, at: ?usize } {
    var k = from;
    while (k < to) : (k += 1) {
        const c = t[k];
        if (in_str.*) {
            if (c == '\\') {
                k += 1;
            } else if (c == '"') in_str.* = false;
            continue;
        }
        switch (c) {
            '"' => in_str.* = true,
            '{', '[' => depth.* += 1,
            '}', ']' => {
                if (depth.* == 0) return .{ .done = true, .at = null };
                depth.* -= 1;
                if (depth.* == 0) return .{ .done = true, .at = k + 1 };
            },
            else => {},
        }
    }
    return .{ .done = false, .at = k };
}

fn mask64(lo: @Vector(32, u8), hi: @Vector(32, u8), comptime b: u8) u64 {
    const V = @Vector(32, u8);
    return @as(u64, maskOf(lo == @as(V, @splat(b)))) | @as(u64, maskOf(hi == @as(V, @splat(b)))) << 32;
}

/// Each bit the XOR of itself and every bit below it: set from an opening quote up
/// to, not including, its closing one.
fn prefixXor(x_in: u64) u64 {
    var x = x_in;
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

const Validator = struct {
    t: []const u8,
    i: usize = 0,
    depth: usize = 0,
    /// `validateRow`'s: a container below the top one skipped by `skipNested`.
    shallow: bool = false,
    /// `validateItems`'s path, as object keys: `cur_on` is how many of them lead to
    /// the value about to be read, null off the path; the containers in the array
    /// all of them lead to are skipped by `skipNested`. `hits` counts the times the
    /// path's last key was met.
    steps: []const []const u8 = &.{},
    cur_on: ?usize = null,
    hits: usize = 0,

    const E = error{ Invalid, Fallback };

    fn members(v: *Validator, sink: anytype, whole: bool) MembersError!void {
        return readMembers(v, sink, whole);
    }

    fn run(v: *Validator) E!void {
        v.ws();
        try v.value();
        v.ws();
        if (v.i != v.t.len) return error.Invalid;
    }

    fn ws(v: *Validator) void {
        while (v.i < v.t.len) switch (v.t[v.i]) {
            ' ', '\t', '\n', '\r' => v.i += 1,
            else => return,
        };
    }

    fn value(v: *Validator) E!void {
        if (v.i >= v.t.len) return error.Invalid;
        if (v.shallow and v.depth > 0 and (v.t[v.i] == '{' or v.t[v.i] == '[')) {
            v.i = skipNested(v.t, v.i) orelse return error.Invalid;
            return;
        }
        const on = v.cur_on;
        v.cur_on = null;
        switch (v.t[v.i]) {
            '{' => try v.object(on),
            '[' => try v.array(on),
            '"' => _ = try v.string(),
            't' => try v.literal("true"),
            'f' => try v.literal("false"),
            'n' => try v.literal("null"),
            '-', '0'...'9' => try v.number(),
            else => return error.Invalid,
        }
    }

    fn literal(v: *Validator, word: []const u8) E!void {
        if (!std.mem.startsWith(u8, v.t[v.i..], word)) return error.Invalid;
        v.i += word.len;
    }

    /// `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`; what follows is the enclosing
    /// value's to judge, so `01` and `1a` fail there.
    fn number(v: *Validator) E!void {
        const t = v.t;
        var i = v.i;
        if (t[i] == '-') i += 1;
        if (i >= t.len) return error.Invalid;
        if (t[i] == '0') {
            i += 1;
        } else if (t[i] >= '1' and t[i] <= '9') {
            while (i < t.len and isDigit(t[i])) i += 1;
        } else return error.Invalid;
        if (i < t.len and t[i] == '.') {
            i += 1;
            const s = i;
            while (i < t.len and isDigit(t[i])) i += 1;
            if (i == s) return error.Invalid;
        }
        if (i < t.len and (t[i] == 'e' or t[i] == 'E')) {
            i += 1;
            if (i < t.len and (t[i] == '+' or t[i] == '-')) i += 1;
            const s = i;
            while (i < t.len and isDigit(t[i])) i += 1;
            if (i == s) return error.Invalid;
        }
        v.i = i;
    }

    /// A string's text, 32 bytes at a time up to its next quote, backslash or control
    /// byte, a byte past ASCII anywhere in a block marking it for the UTF-8 check.
    fn string(v: *Validator) E![]const u8 {
        const t = v.t;
        v.i += 1;
        const start = v.i;
        var high = false;
        while (true) {
            const V = @Vector(32, u8);
            while (v.i + 32 <= t.len) {
                const c: V = t[v.i..][0..32].*;
                if (maskOf(c >= @as(V, @splat(0x80))) != 0) high = true;
                const stop = maskOf(c == @as(V, @splat('"'))) | maskOf(c == @as(V, @splat('\\'))) | maskOf(c < @as(V, @splat(0x20)));
                if (stop != 0) {
                    v.i += @ctz(stop);
                    break;
                }
                v.i += 32;
            }
            if (v.i >= t.len) return error.Invalid;
            switch (t[v.i]) {
                '"' => break,
                '\\' => {
                    v.i += 1;
                    if (v.i >= t.len) return error.Invalid;
                    switch (t[v.i]) {
                        '"', '\\', '/', 'b', 'f', 'n', 'r', 't' => v.i += 1,
                        'u' => {
                            const cp = hex4(t, v.i + 1) orelse return error.Invalid;
                            v.i += 5;
                            if (cp >= 0xD800 and cp <= 0xDBFF) {
                                if (v.i + 6 > t.len or t[v.i] != '\\' or t[v.i + 1] != 'u') return error.Invalid;
                                const lo = hex4(t, v.i + 2) orelse return error.Invalid;
                                if (lo < 0xDC00 or lo > 0xDFFF) return error.Invalid;
                                v.i += 6;
                            } else if (cp >= 0xDC00 and cp <= 0xDFFF) return error.Invalid;
                        },
                        else => return error.Invalid,
                    }
                },
                0...0x1F => return error.Invalid,
                0x80...0xFF => {
                    high = true;
                    v.i += 1;
                },
                else => v.i += 1,
            }
        }
        const raw = t[start..v.i];
        v.i += 1;
        if (high and !utf8.valid(raw)) return error.Invalid;
        return raw;
    }

    /// Refuses a key repeated in one object, as `std.json` does.
    fn object(v: *Validator, on: ?usize) E!void {
        if (v.depth == max_depth) return error.Fallback;
        v.depth += 1;
        defer v.depth -= 1;
        const t = v.t;
        v.i += 1;
        v.ws();
        if (v.i < t.len and t[v.i] == '}') {
            v.i += 1;
            return;
        }
        while (true) {
            v.ws();
            if (v.i >= t.len or t[v.i] != '"') return error.Invalid;
            const key = try v.string();
            v.ws();
            if (v.i >= t.len or t[v.i] != ':') return error.Invalid;
            v.i += 1;
            v.ws();
            if (on) |o| if (o < v.steps.len and std.mem.eql(u8, key, v.steps[o])) {
                v.cur_on = o + 1;
                if (o + 1 == v.steps.len) v.hits += 1;
            };
            try v.value();
            v.ws();
            if (v.i >= t.len) return error.Invalid;
            switch (t[v.i]) {
                ',' => v.i += 1,
                '}' => {
                    v.i += 1;
                    return;
                },
                else => return error.Invalid,
            }
        }
    }

    fn array(v: *Validator, on: ?usize) E!void {
        const rows = on != null and on.? == v.steps.len;
        if (v.depth == max_depth) return error.Fallback;
        v.depth += 1;
        defer v.depth -= 1;
        const t = v.t;
        v.i += 1;
        v.ws();
        if (v.i < t.len and t[v.i] == ']') {
            v.i += 1;
            return;
        }
        while (true) {
            v.ws();
            if (rows and v.i < t.len and (t[v.i] == '{' or t[v.i] == '[')) {
                v.i = skipNested(t, v.i) orelse return error.Invalid;
            } else try v.value();
            v.ws();
            if (v.i >= t.len) return error.Invalid;
            switch (t[v.i]) {
                ',' => v.i += 1,
                ']' => {
                    v.i += 1;
                    return;
                },
                else => return error.Invalid,
            }
        }
    }
};

pub const ReadError = error{ InvalidJson, OutOfMemory, Fallback };

/// Object `t` validated and read in one pass, each member handed in order to
/// `sink.member(key, plain_key, value, plain_value)`: `key` the text between its
/// quotes, `plain_key` when it holds neither an escape nor a byte past ASCII (so it
/// reads as it stands), `value` the value's raw text, `plain_value` when it is a
/// string as plain. It accepts and refuses what `validate` does: a
/// plain string is found a vector at a time, and anything else, an escape, a byte
/// past ASCII, a number, a literal or a nested value, goes through `Validator`'s own
/// steps. `error.Fallback` leaves a document nested past `max_depth` to the caller,
/// for `validate` to decide.
pub fn objectMembers(t: []const u8, sink: anytype) ReadError!void {
    _ = try readObject(t, sink, true);
}

/// `objectMembers` over the object at the start of `t`, after any whitespace, with
/// whatever follows it left alone: how far it reached, the object's last byte
/// included. A row read straight from a scan's buffer this way is found and read in
/// the one pass.
pub fn objectPrefix(t: []const u8, sink: anytype) ReadError!usize {
    return readObject(t, sink, false);
}

fn readObject(t: []const u8, sink: anytype, whole: bool) ReadError!usize {
    var v = Validator{ .t = t };
    v.members(sink, whole) catch |e| return switch (e) {
        error.Invalid => error.InvalidJson,
        error.Fallback => error.Fallback,
        error.OutOfMemory => error.OutOfMemory,
        error.InvalidJson => error.InvalidJson,
    };
    return v.i;
}

const MembersError = Validator.E || Error;

fn readMembers(v: *Validator, sink: anytype, whole: bool) MembersError!void {
    const t = v.t;
    v.ws();
    if (v.i >= t.len or t[v.i] != '{') return error.Invalid;
    v.i += 1;
    v.depth = 1;
    v.ws();
    if (v.i < t.len and t[v.i] == '}') {
        v.i += 1;
    } else while (true) {
        v.ws();
        if (v.i >= t.len or t[v.i] != '"') return error.Invalid;
        var key: []const u8 = undefined;
        var plain = true;
        if (plainStringEnd(t, v.i + 1)) |k| {
            key = t[v.i + 1 .. k];
            v.i = k + 1;
        } else {
            key = try v.string();
            plain = false;
        }
        v.ws();
        if (v.i >= t.len or t[v.i] != ':') return error.Invalid;
        v.i += 1;
        v.ws();
        const vs = v.i;
        var plain_value = false;
        if (v.i < t.len and t[v.i] == '"') {
            if (plainStringEnd(t, v.i + 1)) |k| {
                v.i = k + 1;
                plain_value = true;
            } else _ = try v.string();
        } else if (v.i < t.len and (isDigit(t[v.i]) or t[v.i] == '-')) {
            try v.number();
        } else try v.value();
        try sink.member(key, plain, t[vs..v.i], plain_value);
        v.ws();
        if (v.i >= t.len) return error.Invalid;
        switch (t[v.i]) {
            ',' => v.i += 1,
            '}' => {
                v.i += 1;
                break;
            },
            else => return error.Invalid,
        }
    }
    if (!whole) return;
    v.ws();
    if (v.i != t.len) return error.Invalid;
}

/// The closing quote of the string whose content starts at `i`, when that content is
/// plain: printable ASCII with no escape, the string `Validator.string` accepts as it
/// stands. Null leaves the string to `Validator.string`.
fn plainStringEnd(t: []const u8, i: usize) ?usize {
    const n = 32;
    const V = @Vector(n, u8);
    var j = i;
    while (j + n <= t.len) : (j += n) {
        const c: V = t[j..][0..n].*;
        const stop = maskOf(c == @as(V, @splat('"'))) | maskOf(c == @as(V, @splat('\\'))) |
            maskOf(c < @as(V, @splat(0x20))) | maskOf(c >= @as(V, @splat(0x80)));
        if (stop != 0) {
            const k = j + @ctz(stop);
            return if (t[k] == '"') k else null;
        }
    }
    while (j < t.len) : (j += 1) switch (t[j]) {
        '"' => return j,
        '\\', 0...0x1F, 0x80...0xFF => return null,
        else => {},
    };
    return null;
}

fn maskOf(b: @Vector(32, bool)) u32 {
    return @bitCast(b);
}

/// The first byte at or after `from` in `t` that is one of `set`, a vector at a time:
/// `std.mem.indexOfAnyPos` tests each byte against the set in turn.
pub fn findAny(comptime set: []const u8, t: []const u8, from: usize) ?usize {
    const n = 32;
    const V = @Vector(n, u8);
    var j = from;
    while (j + n <= t.len) : (j += n) {
        const c: V = t[j..][0..n].*;
        var m: u32 = 0;
        inline for (set) |b| m |= maskOf(c == @as(V, @splat(b)));
        if (m != 0) return j + @ctz(m);
    }
    while (j < t.len) : (j += 1) inline for (set) |b| if (t[j] == b) return j;
    return null;
}

fn isDigit(c: u8) bool {
    return c >= '0' and c <= '9';
}

/// Four hex digits exactly, not `std.fmt.parseInt`, which takes a sign and `_`.
fn hex4(t: []const u8, at: usize) ?u21 {
    if (at + 4 > t.len) return null;
    var v: u21 = 0;
    for (t[at..][0..4]) |c| {
        v = v * 16 + (hex.digit(c) orelse return null);
    }
    return v;
}

fn skipWs(t: []const u8, i_in: usize) usize {
    var i = i_in;
    while (i < t.len) switch (t[i]) {
        ' ', '\t', '\n', '\r' => i += 1,
        else => return i,
    };
    return i;
}

fn stringEnd(t: []const u8, i: usize) usize {
    var j = i + 1;
    while (true) {
        j = findAny("\"\\", t, j).?;
        if (t[j] == '"') return j + 1;
        j += 2;
    }
}

/// Just past the value starting at `i`. A container is skipped by counting its
/// brackets outside strings (`skipNested`), the way simdjson and sonic-rs skip one.
fn valueEnd(t: []const u8, i: usize) usize {
    switch (t[i]) {
        '"' => return stringEnd(t, i),
        '{', '[' => return skipNested(t, i).?,
        else => {
            var j = i;
            while (j < t.len) switch (t[j]) {
                ',', ']', '}', ' ', '\t', '\n', '\r' => break,
                else => j += 1,
            };
            return j;
        },
    }
}

/// Where the value of `key` starts in the object at `i`; of the last one when the
/// key repeats.
fn member(arena: std.mem.Allocator, t: []const u8, i: usize, key: []const u8) Error!?usize {
    var j = skipWs(t, i + 1);
    if (t[j] == '}') return null;
    var found: ?usize = null;
    while (true) {
        const ke = stringEnd(t, j);
        const raw = t[j + 1 .. ke - 1];
        j = skipWs(t, skipWs(t, ke) + 1);
        const hit = if (std.mem.indexOfScalar(u8, raw, '\\') == null)
            std.mem.eql(u8, raw, key)
        else
            std.mem.eql(u8, try decodeString(arena, raw), key);
        if (hit) found = j;
        j = skipWs(t, valueEnd(t, j));
        if (t[j] == '}') return found;
        j = skipWs(t, j + 1);
    }
}

fn element(t: []const u8, i: usize, n: usize) ?usize {
    var it = Elements.at(t, i);
    var k: usize = 0;
    while (it.nextStart()) |s| : (k += 1) {
        if (k == n) return s;
        it.i = it.after(s);
    }
    return null;
}

/// The value `path` names (`a.b`, `a[0].b` or `a.0.b`, leading `$` allowed) as a slice
/// of `t`; null when a key is missing, an index is past the end, or a step lands on a
/// scalar. The same walk as `eval.jsonPath` over a `std.json` tree.
pub fn path(arena: std.mem.Allocator, t: []const u8, p: []const u8) Error!?[]const u8 {
    const cur = (try pathAt(arena, t, p)) orelse return null;
    return t[cur..valueEnd(t, cur)];
}

/// Where the value `path` names starts in `t`, without finding where it ends: an
/// array read element by element (`Elements.root(t[at..])`) stops at its own `]`.
pub fn pathAt(arena: std.mem.Allocator, t: []const u8, p_in: []const u8) Error!?usize {
    var p = p_in;
    if (std.mem.startsWith(u8, p, "$")) p = p[1..];
    var cur = skipWs(t, 0);
    var steps = std.mem.tokenizeAny(u8, p, ".[]");
    while (steps.next()) |step| {
        cur = switch (t[cur]) {
            '{' => (try member(arena, t, cur, step)) orelse return null,
            '[' => element(t, cur, std.fmt.parseInt(usize, step, 10) catch return null) orelse return null,
            else => return null,
        };
    }
    return cur;
}

/// What `setPath` writes: a number, or text, which always goes as a JSON string.
pub const SetValue = union(enum) { int: i64, text: []const u8 };

/// `t`, a JSON object, with the member `p` names (dotted keys, `paging.page`) set to
/// `v`. A value already there is replaced keeping its kind, a string staying a string,
/// so a `"page":"1"` an API reads as text goes on as `"page":"2"`; a missing one is
/// added, a number as a number, inside objects made for the keys missing on the way.
/// Null when `t` is not an object or a key on the way holds something else.
pub fn setPath(arena: std.mem.Allocator, t: []const u8, p: []const u8, v: SetValue) Error!?[]const u8 {
    try validate(arena, t);
    var cur = skipWs(t, 0);
    if (cur >= t.len or t[cur] != '{') return null;
    var keys = std.array_list.Managed([]const u8).init(arena);
    var it = std.mem.tokenizeScalar(u8, p, '.');
    while (it.next()) |k| try keys.append(k);
    if (keys.items.len == 0) return null;
    for (keys.items, 0..) |k, i| {
        const at = (try member(arena, t, cur, k)) orelse {
            var add = std.Io.Writer.Allocating.init(arena);
            const w = &add.writer;
            const end = valueEnd(t, cur) - 1;
            if (skipWs(t, cur + 1) != end) w.writeByte(',') catch return error.OutOfMemory;
            for (keys.items[i..], i..) |rest, d| {
                jsontext.stdString(w, rest) catch return error.OutOfMemory;
                w.writeByte(':') catch return error.OutOfMemory;
                if (d + 1 < keys.items.len) w.writeByte('{') catch return error.OutOfMemory;
            }
            writeSet(w, v, false) catch return error.OutOfMemory;
            for (keys.items[i + 1 ..]) |_| w.writeByte('}') catch return error.OutOfMemory;
            return try std.mem.concat(arena, u8, &.{ t[0..end], add.written(), t[end..] });
        };
        if (i + 1 < keys.items.len) {
            if (t[at] != '{') return null;
            cur = at;
            continue;
        }
        var put = std.Io.Writer.Allocating.init(arena);
        writeSet(&put.writer, v, t[at] == '"') catch return error.OutOfMemory;
        return try std.mem.concat(arena, u8, &.{ t[0..at], put.written(), t[valueEnd(t, at)..] });
    }
    unreachable;
}

fn writeSet(w: *std.Io.Writer, v: SetValue, as_text: bool) std.Io.Writer.Error!void {
    switch (v) {
        .int => |n| if (as_text) try w.print("\"{d}\"", .{n}) else try w.print("{d}", .{n}),
        .text => |s| try jsontext.stdString(w, s),
    }
}

pub fn rootKind(t: []const u8) enum { array, null, other } {
    return switch (t[skipWs(t, 0)]) {
        '[' => .array,
        'n' => .null,
        else => .other,
    };
}

pub const Elements = struct {
    t: []const u8,
    i: usize,

    pub fn root(t: []const u8) Elements {
        return at(t, skipWs(t, 0));
    }

    fn at(t: []const u8, open: usize) Elements {
        return .{ .t = t, .i = skipWs(t, open + 1) };
    }

    pub fn next(self: *Elements) ?[]const u8 {
        const s = self.nextStart() orelse return null;
        const e = valueEnd(self.t, s);
        self.i = self.past(e);
        return self.t[s..e];
    }

    fn nextStart(self: *Elements) ?usize {
        if (self.i >= self.t.len or self.t[self.i] == ']') return null;
        return self.i;
    }

    fn after(self: *Elements, s: usize) usize {
        return self.past(valueEnd(self.t, s));
    }

    /// The next element's start, or the closing bracket, after a value ending at `e`.
    fn past(self: *Elements, e: usize) usize {
        const j = skipWs(self.t, e);
        if (self.t[j] == ',') return skipWs(self.t, j + 1);
        return j;
    }
};

/// A validated object's members in the order written: each key's content as written
/// (escapes unresolved, `decodeString` resolves them) and its value, as slices of the
/// text.
pub const Members = struct {
    t: []const u8,
    i: usize,

    pub const Member = struct { key: []const u8, value: []const u8 };

    pub fn root(t: []const u8) Members {
        return .{ .t = t, .i = skipWs(t, skipWs(t, 0) + 1) };
    }

    pub fn next(self: *Members) ?Member {
        if (self.i >= self.t.len or self.t[self.i] == '}') return null;
        const ke = stringEnd(self.t, self.i);
        const key = self.t[self.i + 1 .. ke - 1];
        const vs = skipWs(self.t, skipWs(self.t, ke) + 1);
        const ve = valueEnd(self.t, vs);
        var j = skipWs(self.t, ve);
        if (j < self.t.len and self.t[j] == ',') j = skipWs(self.t, j + 1);
        self.i = j;
        return .{ .key = key, .value = self.t[vs..ve] };
    }
};

/// Object `t`'s values for the names `items` hold (each item's `.name`), into `out`
/// in their order, null where the object has none: one pass over its members,
/// a key's escapes resolved before it is matched, a key written twice its last.
pub fn pick(arena: std.mem.Allocator, t: []const u8, items: anytype, out: []?[]const u8) Error!void {
    @memset(out, null);
    var it = Members.root(t);
    while (it.next()) |m| {
        const k = try decodeString(arena, m.key);
        for (items, 0..) |x, i| if (std.mem.eql(u8, x.name, k)) {
            out[i] = m.value;
            break;
        };
    }
}

pub const Cell = union(enum) { null, text: []const u8 };

pub fn cell(arena: std.mem.Allocator, raw: []const u8) Error!Cell {
    return switch (raw[0]) {
        '"' => .{ .text = try decodeString(arena, raw[1 .. raw.len - 1]) },
        't' => .{ .text = "true" },
        'f' => .{ .text = "false" },
        'n' => .null,
        '{', '[' => .{ .text = try compact(arena, raw) },
        else => .{ .text = try numberText(arena, raw, .cell) },
    };
}

pub const Number = union(enum) { int: i64, float: f64, text: []const u8 };

/// A number as `std.json` reads one: an int when written as one and it fits an i64, a
/// float when finite, else its text.
pub fn number(raw: []const u8) Number {
    if (!std.mem.eql(u8, raw, "-0") and std.mem.indexOfAny(u8, raw, ".eE") == null) {
        return if (std.fmt.parseInt(i64, raw, 10)) |i| .{ .int = i } else |_| .{ .text = raw };
    }
    const f = std.fmt.parseFloat(f64, raw) catch return .{ .text = raw };
    return if (std.math.isFinite(f)) .{ .float = f } else .{ .text = raw };
}

const NumberStyle = enum { cell, json };

/// `.cell` renders a float as `jsonToValue` does (`{d}`); `.json` as
/// `std.json.Stringify` writes one (`{}`).
fn numberText(arena: std.mem.Allocator, raw: []const u8, style: NumberStyle) Error![]const u8 {
    return switch (number(raw)) {
        .int, .text => raw,
        .float => |f| switch (style) {
            .cell => try std.fmt.allocPrint(arena, "{d}", .{f}),
            .json => try std.fmt.allocPrint(arena, "{}", .{f}),
        },
    };
}

/// Escapes resolved and `\u` pairs joined; the content itself when it holds no escape.
pub fn decodeString(arena: std.mem.Allocator, content: []const u8) Error![]const u8 {
    if (std.mem.indexOfScalar(u8, content, '\\') == null) return content;
    const buf = try arena.alloc(u8, content.len);
    return decodeInto(buf, content);
}

/// Decode into `buf`, which a decoded string never outgrows: every escape is at least
/// as long as what it stands for.
fn decodeInto(buf: []u8, content: []const u8) []const u8 {
    var o: usize = 0;
    var i: usize = 0;
    while (i < content.len) {
        const c = content[i];
        if (c != '\\') {
            buf[o] = c;
            o += 1;
            i += 1;
            continue;
        }
        const e = content[i + 1];
        i += 2;
        const lit: u8 = switch (e) {
            'b' => 0x08,
            'f' => 0x0C,
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'u' => {
                var cp: u21 = hex4(content, i).?;
                i += 4;
                if (cp >= 0xD800 and cp <= 0xDBFF) {
                    const lo = hex4(content, i + 2).?;
                    i += 6;
                    cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                }
                o += std.unicode.utf8Encode(cp, buf[o..]) catch unreachable;
                continue;
            },
            else => e,
        };
        buf[o] = lit;
        o += 1;
    }
    return buf[0..o];
}

/// Written as `std.json.Stringify` writes the parsed tree: no insignificant whitespace,
/// strings re-escaped, numbers in its form. A string with no escape is copied as is.
pub fn compact(arena: std.mem.Allocator, raw: []const u8) Error![]const u8 {
    if (isCompact(raw)) return raw;
    var aw = std.Io.Writer.Allocating.init(arena);
    try compactInto(arena, raw, &aw.writer);
    return aw.written();
}

pub fn compactInto(arena: std.mem.Allocator, raw: []const u8, w: *std.Io.Writer) Error!void {
    if (isCompact(raw)) return w.writeAll(raw) catch error.OutOfMemory;
    var i: usize = 0;
    while (i < raw.len) {
        const c = raw[i];
        switch (c) {
            ' ', '\t', '\n', '\r' => i += 1,
            '{', '}', '[', ']', ':', ',' => {
                w.writeByte(c) catch return error.OutOfMemory;
                i += 1;
            },
            '"' => {
                const e = stringEnd(raw, i);
                const content = raw[i + 1 .. e - 1];
                if (std.mem.indexOfScalar(u8, content, '\\') == null) {
                    w.writeAll(raw[i..e]) catch return error.OutOfMemory;
                } else {
                    jsontext.stdString(w, try decodeString(arena, content)) catch return error.OutOfMemory;
                }
                i = e;
            },
            't', 'f', 'n' => {
                const word: []const u8 = switch (c) {
                    't' => "true",
                    'f' => "false",
                    else => "null",
                };
                w.writeAll(word) catch return error.OutOfMemory;
                i += word.len;
            },
            else => {
                const e = valueEnd(raw, i);
                w.writeAll(try numberText(arena, raw[i..e], .json)) catch return error.OutOfMemory;
                i = e;
            },
        }
    }
}

/// Whether validated `raw` is already what `compactInto` writes, found a vector at a
/// time: no whitespace outside a string, no escape inside one, and no number it
/// writes anew (a fraction, an exponent, `-0`).
pub fn isCompact(raw: []const u8) bool {
    var i: usize = 0;
    while (findAny("\"\\ \t\n\r.eE-", raw, i)) |j| {
        switch (raw[j]) {
            '"' => {
                const k = findAny("\"\\", raw, j + 1).?;
                if (raw[k] == '\\') return false;
                i = k + 1;
            },
            'e' => {
                if (j == 0 or (raw[j - 1] != 'u' and raw[j - 1] != 's')) return false;
                i = j + 1;
            },
            '-' => {
                if (j + 1 < raw.len and raw[j + 1] == '0') return false;
                i = j + 1;
            },
            else => return false,
        }
    }
    return true;
}

const testing = std.testing;
const eval = @import("eval.zig");
const Value = @import("value.zig").Value;

test "json: setPath replaces a member keeping its kind, adds a missing one as a number through new objects, and refuses a non-object" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const Case = struct { doc: []const u8, path: []const u8, v: SetValue, want: ?[]const u8 };
    const cases = [_]Case{
        .{ .doc = "{\"q\":\"x\",\"page\":\"1\"}", .path = "page", .v = .{ .int = 2 }, .want = "{\"q\":\"x\",\"page\":\"2\"}" },
        .{ .doc = "{\"page\": 1, \"q\": 3}", .path = "page", .v = .{ .int = 7 }, .want = "{\"page\": 7, \"q\": 3}" },
        .{ .doc = "{}", .path = "page", .v = .{ .int = 1 }, .want = "{\"page\":1}" },
        .{ .doc = " { \"q\" : 1 } ", .path = "$skip", .v = .{ .int = 50 }, .want = " { \"q\" : 1 ,\"$skip\":50} " },
        .{ .doc = "{\"q\":1}", .path = "paging.page", .v = .{ .int = 3 }, .want = "{\"q\":1,\"paging\":{\"page\":3}}" },
        .{ .doc = "{\"paging\":{\"page\":1}}", .path = "paging.size", .v = .{ .int = 20 }, .want = "{\"paging\":{\"page\":1,\"size\":20}}" },
        .{ .doc = "{\"paging\":{\"page\":\"1\",\"n\":[1]}}", .path = "paging.page", .v = .{ .int = 4 }, .want = "{\"paging\":{\"page\":\"4\",\"n\":[1]}}" },
        .{ .doc = "{\"cursor\":null}", .path = "cursor", .v = .{ .text = "a\"b" }, .want = "{\"cursor\":\"a\\\"b\"}" },
        .{ .doc = "{\"paging\":5}", .path = "paging.page", .v = .{ .int = 1 }, .want = null },
        .{ .doc = "[1,2]", .path = "page", .v = .{ .int = 1 }, .want = null },
    };
    for (cases) |c| {
        const got = try setPath(a, c.doc, c.path, c.v);
        if (c.want) |w| try std.testing.expectEqualStrings(w, got.?) else try std.testing.expect(got == null);
        if (got) |g| try validate(a, g);
    }
    try std.testing.expectError(error.InvalidJson, setPath(a, "{\"a\":", "page", .{ .int = 1 }));
}

test "json: accepts and refuses what std.json does" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const cases = [_][]const u8{
        "{\"a\":1,\"a\":2}", "{\"a\":1,\"\\u0061\":2}", "{\"a\":{\"b\":1},\"b\":{\"b\":2}}", " [1, 2] \n",
        "\xef\xbb\xbf[1]",   "[1,]",                    "[01]",                              "[1.]",
        "[-0]",              "[1e5]",                   "[1E+2]",                            "[\"\\u00e9\"]",
        "[\"\\ud800\"]",     "[\"\\udc00\"]",           "[\"\\ud83d\\ude00\"]",              "[\"a\tb\"]",
        "[\"\xff\"]",        "[\"\xed\xa0\x80\"]",      "[\"\xc3\xa9\"]",                    "[99999999999999999999]",
        "[1.5e400]",         "[true,false,null]",       "[tru]",                             "{}",
        "{\"k\" :  [ ] }",   "nul",                     "[\"\\/\"]",                         "[\"\\x\"]",
        "1 2",               "",                        "  ",                                "\"x\"",
        "-",                 "[1e]",                    "[1e+]",                             "[.5]",
        "[\"\\u12\"]",       "[\"\\u+123\"]",           "[\"\\u_123\"]",                     "{\"a\" 1}",
        "{,}",               "[,1]",                    "{\"a\":1,}",                        "[[[[]]]]",
        "{\"\":0}",          "[\"\x7f\"]",              "truex",                             "[1]x",
    };
    for (cases) |c| {
        const want = if (std.json.parseFromSliceLeaky(std.json.Value, a, c, parse_options)) |_| true else |_| false;
        const got = if (validate(a, c)) |_| true else |_| false;
        if (want != got) {
            std.debug.print("validate disagrees on `{s}`: std.json {}, here {}\n", .{ c, want, got });
            return error.TestUnexpectedResult;
        }
    }
    const dup = "{\"a\":1,\"b\":{\"c\":2},\"\\u0061\":3}";
    try testing.expectEqualStrings("3", (try path(a, dup, "a")).?);
    try testing.expectEqualStrings("2", (try path(a, dup, "b.c")).?);
}

fn genValue(r: std.Random, w: *std.Io.Writer, depth: usize) !void {
    const kind = r.uintLessThan(u8, if (depth > 4) 5 else 7);
    switch (kind) {
        0 => try w.writeAll(([_][]const u8{ "true", "false", "null" })[r.uintLessThan(usize, 3)]),
        1 => try w.writeAll(([_][]const u8{ "0", "-0", "7", "-12", "3.25", "1e5", "2.50", "1E-3", "99999999999999999999", "1.5e400", "-0.0", "123456789012" })[r.uintLessThan(usize, 12)]),
        2, 3 => try genString(r, w),
        4 => try w.writeAll(([_][]const u8{ "[]", "{}" })[r.uintLessThan(usize, 2)]),
        5 => {
            try w.writeByte('[');
            const n = r.uintLessThan(usize, 5);
            for (0..n) |k| {
                if (k > 0) try w.writeAll(([_][]const u8{ ",", " , ", ",\n" })[r.uintLessThan(usize, 3)]);
                try genValue(r, w, depth + 1);
            }
            try w.writeByte(']');
        },
        else => {
            try w.writeAll(([_][]const u8{ "{", "{ " })[r.uintLessThan(usize, 2)]);
            const n = r.uintLessThan(usize, 5);
            for (0..n) |k| {
                if (k > 0) try w.writeByte(',');
                try w.writeAll(([_][]const u8{ "\"a\"", "\"b\"", "\"c\"", "\"\\u0061\"", "\"k\\n\"", "\"0\"" })[r.uintLessThan(usize, 6)]);
                try w.writeAll(([_][]const u8{ ":", " : " })[r.uintLessThan(usize, 2)]);
                try genValue(r, w, depth + 1);
            }
            try w.writeByte('}');
        },
    }
}

fn genString(r: std.Random, w: *std.Io.Writer) !void {
    try w.writeByte('"');
    const parts = [_][]const u8{ "x", "vip", " ", "\\n", "\\t", "\\\"", "\\\\", "\\/", "\\u00e9", "\\u0001", "\\ud83d\\ude00", "\xc3\xa9", "\xe2\x82\xac", "\\b", "\\f" };
    const n = r.uintLessThan(usize, 5);
    for (0..n) |_| try w.writeAll(parts[r.uintLessThan(usize, parts.len)]);
    try w.writeByte('"');
}

fn sameCell(a: std.mem.Allocator, mine: Cell, theirs: Value) !bool {
    _ = a;
    return switch (mine) {
        .null => theirs == .null,
        .text => |s| theirs == .string and std.mem.eql(u8, s, theirs.string),
    };
}

test "json: reads every generated document as std.json does, and every damaged one too" {
    var prng = std.Random.DefaultPrng.init(20261003);
    const r = prng.random();
    const paths = [_][]const u8{ "a", "b", "0", "$.a", "a.b", "a[0]", "[1]", "c.0.a", "k\n", "$[0].b", "x" };
    var checked: usize = 0;
    for (0..20000) |round| {
        var ar = std.heap.ArenaAllocator.init(testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var aw = std.Io.Writer.Allocating.init(a);
        try genValue(r, &aw.writer, 0);
        var doc: []u8 = try a.dupe(u8, aw.written());
        if (round % 3 == 0 and doc.len > 0) {
            const at = r.uintLessThan(usize, doc.len);
            doc[at] = ([_]u8{ '"', '\\', ',', ']', '}', '1', ' ', 0x01, 0xff, 'e' })[r.uintLessThan(usize, 10)];
        }

        const tree = std.json.parseFromSliceLeaky(std.json.Value, a, doc, parse_options) catch null;
        const ok = if (validate(a, doc)) |_| true else |_| false;
        if (ok != (tree != null)) {
            std.debug.print("validate disagrees on `{s}`: std.json {}, here {}\n", .{ doc, tree != null, ok });
            return error.TestUnexpectedResult;
        }
        const t = tree orelse continue;
        checked += 1;
        const dups = if (std.json.parseFromSliceLeaky(std.json.Value, a, doc, .{})) |_| false else |_| true;
        for (paths) |p| {
            const leaf = eval.jsonPath(t, p);
            if (dups and leaf != null and (leaf.? == .object or leaf.? == .array)) continue;
            const want: Value = if (leaf) |l| try eval.jsonToValue(a, l) else .null;
            const mine: Cell = if (try path(a, doc, p)) |raw| try cell(a, raw) else .null;
            if (!try sameCell(a, mine, want)) {
                std.debug.print("path `{s}` of `{s}`: std.json {any}, here {any}\n", .{ p, doc, want, mine });
                return error.TestUnexpectedResult;
            }
        }
        if (dups) continue;
        if (t == .array) {
            var it = Elements.root(doc);
            for (t.array.items) |item| {
                const raw = it.next() orelse return error.TestUnexpectedResult;
                if (!try sameCell(a, try cell(a, raw), try eval.jsonToValue(a, item))) {
                    std.debug.print("element of `{s}` differs\n", .{doc});
                    return error.TestUnexpectedResult;
                }
            }
            try testing.expect(it.next() == null);
        }
        const want_text = try std.json.Stringify.valueAlloc(a, t, .{});
        const mine_text = try compact(a, doc[skipWs(doc, 0)..valueEnd(doc, skipWs(doc, 0))]);
        if (!std.mem.eql(u8, want_text, mine_text)) {
            std.debug.print("compact `{s}`: std.json `{s}`, here `{s}`\n", .{ doc, want_text, mine_text });
            return error.TestUnexpectedResult;
        }
    }
    try testing.expect(checked > 8000);
}

fn genLongString(r: std.Random, w: *std.Io.Writer) !void {
    try w.writeByte('"');
    const n = r.uintLessThan(usize, 90);
    const odd = if (r.boolean()) r.uintLessThan(usize, n + 1) else n + 1;
    for (0..n + 1) |k| {
        if (k == odd) {
            try w.writeAll(([_][]const u8{ "\\n", "\\\"", "\xc3\xa9", "\\u00e9", "\x01", "\\" })[r.uintLessThan(usize, 6)]);
        } else if (k < n) try w.writeByte("abcdefghijklmnopqrstuvwxyz0123456789 -_:,{}[]"[r.uintLessThan(usize, 45)]);
    }
    try w.writeByte('"');
}

const TestPick = struct {
    got: std.ArrayListUnmanaged(Members.Member) = .empty,
    a: std.mem.Allocator,

    pub fn member(p: *TestPick, key: []const u8, plain: bool, value: []const u8, plain_value: bool) Error!void {
        if (plain) for (key) |c| if (c == '\\' or c >= 0x80) return error.InvalidJson;
        if (plain_value) for (value[1 .. value.len - 1]) |c| if (c == '\\' or c >= 0x80) return error.InvalidJson;
        try p.got.append(p.a, .{ .key = key, .value = value });
    }
};

test "json: objectMembers accepts and refuses what validate does, and hands back the members Members reads" {
    var prng = std.Random.DefaultPrng.init(20261114);
    const r = prng.random();
    var agreed: usize = 0;
    for (0..30000) |round| {
        var ar = std.heap.ArenaAllocator.init(testing.allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var aw = std.Io.Writer.Allocating.init(a);
        const w = &aw.writer;
        try w.writeAll(([_][]const u8{ "{", " { " })[r.uintLessThan(usize, 2)]);
        const n = r.uintLessThan(usize, 6);
        for (0..n) |k| {
            if (k > 0) try w.writeAll(([_][]const u8{ ",", " , " })[r.uintLessThan(usize, 2)]);
            if (r.boolean()) try genLongString(r, w) else try genString(r, w);
            try w.writeAll(([_][]const u8{ ":", " : " })[r.uintLessThan(usize, 2)]);
            if (r.uintLessThan(u8, 3) == 0) try genLongString(r, w) else try genValue(r, w, 1);
        }
        try w.writeAll(([_][]const u8{ "}", "} ", "}\n" })[r.uintLessThan(usize, 3)]);
        var doc: []u8 = try a.dupe(u8, aw.written());
        if (round % 3 == 0) doc[r.uintLessThan(usize, doc.len)] = ([_]u8{ '"', '\\', ',', ']', '}', '1', ' ', 0x01, 0xff, 'e', ':' })[r.uintLessThan(usize, 11)];

        const valid = if (validate(a, doc)) |_| true else |_| false;
        var picked = TestPick{ .a = a };
        const mine = if (objectMembers(doc, &picked)) |_| true else |e| switch (e) {
            error.Fallback => valid,
            else => false,
        };
        if (mine != valid) {
            std.debug.print("objectMembers {} but validate {} on `{s}`\n", .{ mine, valid, doc });
            return error.TestUnexpectedResult;
        }
        if (!valid) continue;
        agreed += 1;
        var it = Members.root(doc[skipWs(doc, 0)..]);
        for (picked.got.items) |m| {
            const want = it.next() orelse return error.TestUnexpectedResult;
            try testing.expectEqualStrings(want.key, m.key);
            try testing.expectEqualStrings(want.value, m.value);
        }
        try testing.expect(it.next() == null);
    }
    try testing.expect(agreed > 15000);
}

test "json: compact text is handed back as written only when std.json would write it alike" {
    const Case = struct { raw: []const u8, same: bool };
    const cases = [_]Case{
        .{ .raw = "{\"a\":1,\"b\":[true,false,null],\"c\":\"x.e- E\"}", .same = true },
        .{ .raw = "[-1,12345678901234567890,\"\"]", .same = true },
        .{ .raw = "{\"a\": 1}", .same = false },
        .{ .raw = "{\"a\":1.5}", .same = false },
        .{ .raw = "[1e5]", .same = false },
        .{ .raw = "[2E1]", .same = false },
        .{ .raw = "[-0]", .same = false },
        .{ .raw = "{\"a\":\"\\n\"}", .same = false },
    };
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    for (cases) |c| {
        try testing.expectEqual(c.same, isCompact(c.raw));
        const v = try std.json.parseFromSliceLeaky(std.json.Value, ar.allocator(), c.raw, .{});
        const want = try std.json.Stringify.valueAlloc(ar.allocator(), v, .{});
        try testing.expectEqualStrings(want, try compact(ar.allocator(), c.raw));
    }
}

test "json: a container is skipped to the byte past it across 64-byte blocks, strings, escapes and nesting, and an unclosed one is not" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const r = prng.random();
    const pieces = [_][]const u8{ "{\"a\":1}", "[1,2]", "\"x\"", "\"]}[{\"", "\"\\\"]\"", "\"\\\\\"", "{\"k\":[{\"z\":\"}\"}]}", "\"" ++ "y" ** 70 ++ "\"", "null" };
    for (0..400) |_| {
        var buf = std.array_list.Managed(u8).init(a);
        try buf.append('[');
        const n = r.uintLessThan(usize, 40);
        for (0..n) |k| {
            if (k > 0) try buf.append(',');
            try buf.appendSlice(pieces[r.uintLessThan(usize, pieces.len)]);
        }
        try buf.append(']');
        const doc = buf.items;
        try validate(a, doc);
        const tail = "  ,{\"after\":\"]\"}";
        const t = try std.mem.concat(a, u8, &.{ doc, tail });
        try testing.expectEqual(@as(?usize, doc.len), skipNested(t, 0));
        try testing.expectEqual(@as(?usize, null), skipNested(doc[0 .. doc.len - 1], 0));
    }
}

test "json: validateItems leaves the rows at its path to the read, and checks the rest of the document as validate does" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try validateItems(a, "{\"meta\":{\"n\":2},\"records\":[{\"a\":1},[2],3]}", "records");
    try validateItems(a, "{\"records\":[{\"a\":01},[\"x\" 1]]}", "records");
    try testing.expectError(error.InvalidJson, validateItems(a, "{\"meta\":{\"n\":02},\"records\":[]}", "records"));
    try testing.expectError(error.InvalidJson, validateItems(a, "{\"records\":[{\"a\":1} {\"a\":2}]}", "records"));
    try testing.expectError(error.InvalidJson, validateItems(a, "{\"records\":[01]}", "records"));
    try testing.expectError(error.InvalidJson, validateItems(a, "{\"records\":[{\"a\":1}]", "records"));
    try testing.expectError(error.InvalidJson, validateItems(a, "{\"records\":[{\"a\":01}],\"records\":[]}", "records"));
    try validateItems(a, "{\"d\":{\"rows\":[{\"a\":01}]}}", "$.d.rows");
    try testing.expectError(error.InvalidJson, validateItems(a, "{\"d\":[{\"rows\":[{\"a\":01}]}]}", "d[0].rows"));
}
