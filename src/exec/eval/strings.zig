//! UTF-8 string helpers: character counts and offsets, substr, padding, trimming,
//! reversal, case mapping, accent stripping and LIKE matching.

const EvalError = @import("../eval.zig").EvalError;
const failWith = @import("support.zig").failWith;
const max_str_bytes = @import("functions.zig").max_str_bytes;
const pow10f = @import("../../base/decimal.zig").pow10f;
const simd = @import("../simd.zig");
const std = @import("std");
const Rounding = @import("../../base/decimal.zig").Rounding;

pub inline fn charWidth(s: []const u8, i: usize) usize {
    const b = s[i];
    if (b < 0x80) return 1;
    const n = std.unicode.utf8ByteSequenceLength(b) catch return 1;
    if (i + n > s.len) return 1;
    _ = std.unicode.utf8Decode(s[i..][0..n]) catch return 1;
    return n;
}

pub fn isAscii(s: []const u8) bool {
    var i: usize = 0;
    while (i + 8 <= s.len) : (i += 8) {
        if (std.mem.readInt(u64, s[i..][0..8], .little) & 0x8080808080808080 != 0) return false;
    }
    while (i < s.len) : (i += 1) {
        if (s[i] >= 0x80) return false;
    }
    return true;
}

pub fn charCount(s: []const u8) usize {
    if (isAscii(s)) return s.len;
    var i: usize = 0;
    var n: usize = 0;
    while (i < s.len) : (n += 1) i += charWidth(s, i);
    return n;
}

pub fn charOffset(s: []const u8, k: usize) usize {
    var i: usize = 0;
    var c: usize = 0;
    while (c < k and i < s.len) : (c += 1) i += charWidth(s, i);
    return i;
}

/// Postgres `substr` by characters: positions count from 1, and a start before
/// the first character still spends `len` from there (`substr('hello', 0, 2)` is
/// `h`).
pub fn substrChars(arena: std.mem.Allocator, s: []const u8, start1: i64, len_opt: ?i64) ![]const u8 {
    var start: usize = 0;
    if (start1 > 1) start = charOffset(s, @intCast(start1 - 1));
    var end: usize = s.len;
    if (len_opt) |l| {
        if (l <= 0) return "";
        const stop = start1 +| l;
        if (stop <= 1) return "";
        end = start + charOffset(s[start..], @intCast(stop - @max(start1, 1)));
    }
    return arena.dupe(u8, s[start..end]);
}

/// `x` to `digits` places by `mode`: half away from zero (2.5 to 3, -2.5 to -3),
/// not banker's rounding, or toward zero. Engines disagree on the first, so `round`
/// stays out of the pushdown whitelist in runtime/pushdown.zig.
pub fn roundFloat(x: f64, digits: i64, mode: Rounding) f64 {
    const f = switch (mode) {
        .half_away => &roundWhole,
        .toward_zero => &truncWhole,
    };
    if (digits == 0) return f(x);
    const s = pow10f(@intCast(@min(@abs(digits), 22)));
    return if (digits > 0) f(x * s) / s else f(x / s) * s;
}

fn roundWhole(x: f64) f64 {
    return @round(x);
}

fn truncWhole(x: f64) f64 {
    return @trunc(x);
}

/// Which ends `trimChars` strips.
pub const Ends = enum { both, left, right };

/// Postgres `btrim`/`ltrim`/`rtrim`: `s` without the characters of `set` (UTF-8
/// code points, in any order, each standing for itself) at the ends `ends` names;
/// an empty `set` strips nothing. An ASCII set strips by bytes, which no byte of a
/// longer character can match; another is read into its characters once a call,
/// and the right end is walked back from the end, so a call costs the characters
/// it strips, not the whole of `s`.
pub fn trimChars(s: []const u8, set: []const u8, ends: Ends) []const u8 {
    if (isAscii(set)) return switch (ends) {
        .both => std.mem.trim(u8, s, set),
        .left => std.mem.trimLeft(u8, s, set),
        .right => std.mem.trimRight(u8, s, set),
    };
    const chars = TrimSet.init(set);
    var start: usize = 0;
    if (ends != .right) while (start < s.len) {
        const w = charWidth(s, start);
        if (!chars.has(s[start..][0..w])) break;
        start += w;
    };
    if (ends == .left) return s[start..];
    var end = s.len;
    while (end > start) {
        const j = charStartBefore(s, end);
        if (!chars.has(s[j..end])) break;
        end = j;
    }
    return s[start..end];
}

/// The characters of a trim's set, each one's bytes packed into a `u32`, which a
/// character of one to four bytes fills uniquely as each byte after a lead is a
/// nonzero continuation byte; a set of more than `cap` is searched in place.
const TrimSet = struct {
    const cap = 32;
    keys: [cap]u32 = undefined,
    n: usize = 0,
    set: []const u8,

    fn init(set: []const u8) TrimSet {
        var t = TrimSet{ .set = set };
        var i: usize = 0;
        while (i < set.len) {
            if (t.n == cap) return .{ .n = cap + 1, .set = set };
            const w = charWidth(set, i);
            t.keys[t.n] = packed4(set[i..][0..w]);
            t.n += 1;
            i += w;
        }
        return t;
    }

    fn has(self: *const TrimSet, ch: []const u8) bool {
        if (self.n > cap) return inSet(self.set, ch);
        const k = packed4(ch);
        for (self.keys[0..self.n]) |x| {
            if (x == k) return true;
        }
        return false;
    }
};

fn packed4(ch: []const u8) u32 {
    var k: u32 = 0;
    for (ch, 0..) |b, i| k |= @as(u32, b) << @intCast(8 * i);
    return k;
}

/// Where the character of `s` ending at `end` starts, as `charWidth` splits `s`
/// from its start: at a lead byte up to three bytes back whose valid sequence ends
/// at `end`, else one byte back, a byte that is not UTF-8 being one of its own.
fn charStartBefore(s: []const u8, end: usize) usize {
    var j = end - 1;
    const lo = end -| 4;
    while (j > lo and s[j] & 0xC0 == 0x80) j -= 1;
    return if (j + charWidth(s, j) == end) j else end - 1;
}

fn inSet(set: []const u8, ch: []const u8) bool {
    var i: usize = 0;
    while (i < set.len) {
        const w = charWidth(set, i);
        if (std.mem.eql(u8, set[i..][0..w], ch)) return true;
        i += w;
    }
    return false;
}

/// Postgres `lpad`/`rpad`: pads to exactly `n` characters and truncates a longer
/// `s` to its first `n`; an empty `fill` leaves a short `s` unchanged.
pub fn padChars(arena: std.mem.Allocator, s: []const u8, n: i64, fill: []const u8, left: bool) ![]const u8 {
    if (n <= 0) return "";
    const want: usize = @intCast(n);
    if (want > max_str_bytes) return padTooLarge(left);
    const have = charCount(s);
    if (have >= want) return arena.dupe(u8, s[0..charOffset(s, want)]);
    if (fill.len == 0) return arena.dupe(u8, s);
    var pad = std.array_list.Managed(u8).init(arena);
    var fi: usize = 0;
    var k: usize = 0;
    while (k < want - have) : (k += 1) {
        if (fi == fill.len) fi = 0;
        const w = charWidth(fill, fi);
        try pad.appendSlice(fill[fi..][0..w]);
        fi += w;
    }
    if (pad.items.len + s.len > max_str_bytes) return padTooLarge(left);
    return std.mem.concat(arena, u8, if (left) &.{ pad.items, s } else &.{ s, pad.items });
}

fn padTooLarge(left: bool) EvalError {
    return failWith(error.CastFailed, "{s}: the result would pass the {d}-byte string limit", .{ if (left) "lpad" else "rpad", max_str_bytes });
}

/// Postgres `left`/`right`: a negative `n` means all but the last/first |n|
/// characters, rather than clamping to empty.
pub fn endSlice(s: []const u8, n: i64, left: bool) []const u8 {
    const slen: i64 = @intCast(charCount(s));
    var take: i64 = if (n >= 0) n else slen + n;
    if (take < 0) take = 0;
    if (take > slen) take = slen;
    const k: usize = @intCast(take);
    return if (left) s[0..charOffset(s, k)] else s[charOffset(s, @intCast(slen - take))..];
}

pub fn reverseChars(arena: std.mem.Allocator, s: []const u8) ![]const u8 {
    const out = try arena.alloc(u8, s.len);
    var i: usize = 0;
    while (i < s.len) {
        const w = charWidth(s, i);
        @memcpy(out[s.len - i - w ..][0..w], s[i..][0..w]);
        i += w;
    }
    return out;
}

/// One-to-one case mapping for ASCII, Latin-1, Latin Extended-A, Greek and
/// Cyrillic; anything else, and length-changing mappings like `ß`, stay as is.
pub fn caseMap(cp: u21, up: bool) u21 {
    if (cp < 0x80) return if (up) std.ascii.toUpper(@intCast(cp)) else std.ascii.toLower(@intCast(cp));
    if (up) {
        if ((cp >= 0xE0 and cp <= 0xFE and cp != 0xF7)) return cp - 0x20;
        if (cp == 0xFF) return 0x178;
        if (cp >= 0x100 and cp <= 0x17F) return latinExtA(cp, true);
        if (cp >= 0x3B1 and cp <= 0x3C9 and cp != 0x3C2) return cp - 0x20;
        if (cp == 0x3C2) return 0x3A3;
        if (cp == 0x3AC) return 0x386;
        if (cp >= 0x3AD and cp <= 0x3AF) return cp - 0x25;
        if (cp == 0x3CC) return 0x38C;
        if (cp == 0x3CD or cp == 0x3CE) return cp - 0x3F;
        if (cp >= 0x430 and cp <= 0x44F) return cp - 0x20;
        if (cp >= 0x450 and cp <= 0x45F) return cp - 0x50;
    } else {
        if ((cp >= 0xC0 and cp <= 0xDE and cp != 0xD7)) return cp + 0x20;
        if (cp == 0x178) return 0xFF;
        if (cp >= 0x100 and cp <= 0x17F) return latinExtA(cp, false);
        if (cp >= 0x391 and cp <= 0x3A9 and cp != 0x3A2) return cp + 0x20;
        if (cp == 0x386) return 0x3AC;
        if (cp >= 0x388 and cp <= 0x38A) return cp + 0x25;
        if (cp == 0x38C) return 0x3CC;
        if (cp == 0x38E or cp == 0x38F) return cp + 0x3F;
        if (cp >= 0x410 and cp <= 0x42F) return cp + 0x20;
        if (cp >= 0x400 and cp <= 0x40F) return cp + 0x50;
    }
    return cp;
}

/// Latin Extended-A pairs on adjacent code points: even/odd through U+0137 and from
/// U+014A, odd/even across U+0139-U+0148 and U+0179-U+017E; the rest have no partner.
fn latinExtA(cp: u21, up: bool) u21 {
    if (cp == 0x130 or cp == 0x131 or cp == 0x138 or cp == 0x149 or cp == 0x17F or cp == 0x178) return cp;
    const odd_upper = (cp >= 0x139 and cp <= 0x148) or (cp >= 0x179 and cp <= 0x17E);
    const is_upper = if (odd_upper) cp % 2 == 1 else cp % 2 == 0;
    if (up and !is_upper) return if (odd_upper) cp - 1 else cp - 1;
    if (!up and is_upper) return cp + 1;
    return cp;
}

const unaccent_base = "AAAAAA*CEEEEIIIIDNOOOOO-OUUUUY**" ++ "aaaaaa*ceeeeiiiidnooooo-ouuuuy*y" ++
    "AaAaAaCcCcCcCcDdDdEeEeEeEeEeGgGgGgGgHhHhIiIiIiIiIi**JjKkkLlLlLlLlLlNnNnNnnNnOoOoOo**RrRrRrSsSsSsSsTtTtTtUuUuUuUuUuUuWwYyYZzZzZzs";

comptime {
    std.debug.assert(unaccent_base.len == 0x180 - 0xC0);
}

/// What `unaccent` writes for `cp`, or null to keep it. In `unaccent_base`, `*`
/// marks a ligature spelled here and `-` a non-letter; combining accents are dropped.
pub fn unaccentCp(cp: u21) ?[]const u8 {
    if (cp >= 0x300 and cp <= 0x36F) return "";
    if (cp < 0xC0 or cp >= 0x180) return null;
    const b = unaccent_base[cp - 0xC0];
    if (b == '-') return null;
    if (b != '*') return unaccent_base[cp - 0xC0 ..][0..1];
    return switch (cp) {
        0xC6 => "AE",
        0xE6 => "ae",
        0xDE => "TH",
        0xFE => "th",
        0xDF => "ss",
        0x132 => "IJ",
        0x133 => "ij",
        0x152 => "OE",
        0x153 => "oe",
        else => unreachable,
    };
}

pub fn isWordChar(cp: u21, w: usize) bool {
    if (cp < 0x80) return std.ascii.isAlphanumeric(@intCast(cp));
    if (w == 1) return false;
    return cp == 0xDF or caseMap(cp, true) != cp or caseMap(cp, false) != cp;
}

pub fn caseMapInto(out: *std.array_list.Managed(u8), s: []const u8, up: bool) !void {
    var i: usize = 0;
    while (i < s.len) {
        const w = charWidth(s, i);
        if (w == 1) {
            try out.append(if (s[i] < 0x80) (if (up) std.ascii.toUpper(s[i]) else std.ascii.toLower(s[i])) else s[i]);
        } else {
            const cp = std.unicode.utf8Decode(s[i..][0..w]) catch unreachable;
            var buf: [4]u8 = undefined;
            const n = std.unicode.utf8Encode(caseMap(cp, up), &buf) catch unreachable;
            try out.appendSlice(buf[0..n]);
        }
        i += w;
    }
}

/// SQL `LIKE`. `%` is tested before the literal compare: otherwise a `%` in the
/// text matched a `%` in the pattern literally, and `'50% off' LIKE '50%'` was false.
pub fn likeMatch(s: []const u8, pat: []const u8) bool {
    var si: usize = 0;
    var pi: usize = 0;
    var star: ?usize = null;
    var smark: usize = 0;
    while (si < s.len) {
        if (pi < pat.len and pat[pi] == '%') {
            star = pi;
            smark = si;
            pi += 1;
        } else if (pi < pat.len and pat[pi] == '_') {
            si += charWidth(s, si);
            pi += 1;
        } else if (pi < pat.len and pat[pi] == s[si]) {
            si += 1;
            pi += 1;
        } else if (star) |st| {
            pi = st + 1;
            smark += charWidth(s, smark);
            si = smark;
        } else return false;
    }
    while (pi < pat.len and pat[pi] == '%') pi += 1;
    return pi == pat.len;
}

/// A LIKE pattern read once. With no `_`, a pattern is literal pieces between
/// `%`s: the first held to the start unless the pattern opens with `%`, the last
/// to the end unless it closes with one, each between them found leftmost after
/// the one before, which is all a `%` can do. A piece is matched byte for byte,
/// as `likeMatch` matches it: a piece of a UTF-8 pattern starts on a character,
/// so it is found only where a character starts. A `_` (it counts characters),
/// a pattern that is not UTF-8, or one of more than `max_pieces` pieces is left to
/// `likeMatch`.
pub const Like = struct {
    pat: []const u8,
    pieces: [max_pieces][]const u8 = undefined,
    n: usize = 0,
    lead: bool = false,
    trail: bool = false,
    general: bool = false,

    const max_pieces = 8;

    pub fn init(pat: []const u8) Like {
        var l = Like{ .pat = pat };
        if (std.mem.indexOfScalar(u8, pat, '_') != null or !std.unicode.utf8ValidateSlice(pat)) {
            l.general = true;
            return l;
        }
        l.lead = pat.len > 0 and pat[0] == '%';
        l.trail = pat.len > 0 and pat[pat.len - 1] == '%';
        var it = std.mem.tokenizeScalar(u8, pat, '%');
        while (it.next()) |p| {
            if (l.n == max_pieces) {
                l.general = true;
                return l;
            }
            l.pieces[l.n] = p;
            l.n += 1;
        }
        return l;
    }

    pub fn match(self: *const Like, s: []const u8) bool {
        if (self.general) return likeMatch(s, self.pat);
        if (self.n == 0) return self.lead or s.len == 0;
        var lo: usize = 0;
        var hi: usize = s.len;
        var first: usize = 0;
        var stop: usize = self.n;
        if (!self.lead) {
            const p = self.pieces[0];
            if (!std.mem.startsWith(u8, s, p)) return false;
            if (self.n == 1 and !self.trail) return s.len == p.len;
            lo = p.len;
            first = 1;
        }
        if (!self.trail) {
            const p = self.pieces[self.n - 1];
            if (hi - lo < p.len or !std.mem.endsWith(u8, s, p)) return false;
            hi -= p.len;
            stop = self.n - 1;
        }
        for (self.pieces[first..stop]) |p| {
            const at = simd.find(s[0..hi], p, lo) orelse return false;
            lo = at + p.len;
        }
        return true;
    }

    /// A piece every match holds somewhere, the longest, for finding candidate
    /// rows in many values at once; null when the pattern names none.
    pub fn needle(self: *const Like) ?[]const u8 {
        if (self.general or self.n == 0) return null;
        var best = self.pieces[0];
        for (self.pieces[1..self.n]) |p| if (p.len > best.len) {
            best = p;
        };
        return best;
    }
};

test "Like matches as likeMatch does, on generated strings and patterns, UTF-8 and stray bytes included" {
    var prng = std.Random.DefaultPrng.init(0x11ce);
    const r = prng.random();
    const text_parts = [_][]const u8{ "a", "b", "ab", "%", "_", "é", "\xff", "\xc3" };
    const pat_parts = [_][]const u8{ "a", "b", "ab", "ba", "%", "%", "é", "_" };
    var sbuf: [32]u8 = undefined;
    var pbuf: [32]u8 = undefined;
    for (0..20000) |_| {
        var sl: usize = 0;
        for (0..r.uintLessThan(usize, 7)) |_| {
            const t = text_parts[r.uintLessThan(usize, text_parts.len)];
            @memcpy(sbuf[sl..][0..t.len], t);
            sl += t.len;
        }
        var pl: usize = 0;
        for (0..r.uintLessThan(usize, 6)) |_| {
            const t = pat_parts[r.uintLessThan(usize, pat_parts.len)];
            @memcpy(pbuf[pl..][0..t.len], t);
            pl += t.len;
        }
        const s = sbuf[0..sl];
        const p = pbuf[0..pl];
        const l = Like.init(p);
        try std.testing.expectEqual(likeMatch(s, p), l.match(s));
        if (l.needle()) |nd| if (l.match(s)) try std.testing.expect(std.mem.indexOf(u8, s, nd) != null);
    }
}

test "trimChars strips whole characters: one sharing a lead byte with the set stays, and a stray byte is a character of its own" {
    try std.testing.expectEqualStrings("\u{e8}x\u{e9}", trimChars("\u{e9}\u{e8}x\u{e9}", "\u{e9}", .left));
    try std.testing.expectEqualStrings("\u{e9}\u{e8}x", trimChars("\u{e9}\u{e8}x\u{e9}", "\u{e9}", .right));
    try std.testing.expectEqualStrings("\u{e8}x", trimChars("\u{e9}\u{e8}x\u{e9}", "\u{e9}", .both));
    try std.testing.expectEqualStrings("a", trimChars("\xff\u{e9}a\xff", "\xff\u{e9}", .both));
    try std.testing.expectEqualStrings("\xc3a", trimChars("\xc3a\xc3", "\xc3\u{e9}", .right));
    try std.testing.expectEqualStrings("", trimChars("\u{e9}\u{e9}", "\u{e9}", .right));
    try std.testing.expectEqualStrings("\u{e9}\u{e9}", trimChars("\u{e9}\u{e9}", "", .both));
}

test "trimChars walks the right end back a character at a time: multi-byte ends, 3- and 4-byte sets, a string of set characters only, stray bytes and a long string" {
    const t = std.testing;
    try t.expectEqualStrings("abc", trimChars("€€abc€", "€", .both));
    try t.expectEqualStrings("abc€", trimChars("€€abc€", "€", .left));
    try t.expectEqualStrings("€€abc", trimChars("€€abc€", "€", .right));
    try t.expectEqualStrings("x😀y", trimChars("😀€x😀y€😀", "€😀", .both));
    try t.expectEqualStrings("😀€x😀y", trimChars("😀€x😀y€😀", "😀€", .right));
    for ([_]Ends{ .both, .left, .right }) |e| try t.expectEqualStrings("", trimChars("é€😀é", "😀€é", e));
    try t.expectEqualStrings("a\u{e9}\xa9", trimChars("a\u{e9}\xa9", "\u{e9}", .right));
    try t.expectEqualStrings("a", trimChars("a\u{e9}\xa9", "\u{e9}\xa9", .right));
    try t.expectEqualStrings("ab", trimChars("ab\xe6\x9d", "\xe6\x9d", .right));
    try t.expectEqualStrings("ab\xe6\x9d", trimChars("ab\xe6\x9d", "\u{6765}", .right));
    try t.expectEqualStrings("\xf0\x9f\x98", trimChars("\xf0\x9f\x98😀", "😀", .right));
    try t.expectEqualStrings("x", trimChars("\xa9\xa9x\xa9\xa9", "\xa9é", .both));

    var wide: [64 * 2]u8 = undefined;
    for (0..64) |k| _ = try std.unicode.utf8Encode(@intCast(0xC0 + k), wide[k * 2 ..][0..2]);
    try t.expectEqualStrings("x\u{e9}y", trimChars("\u{ff}\u{c0}x\u{e9}y\u{e9}\u{d7}", &wide, .both));
    try t.expectEqualStrings("\u{ff}\u{c0}x\u{e9}y", trimChars("\u{ff}\u{c0}x\u{e9}y\u{e9}\u{d7}", &wide, .right));

    const long = try t.allocator.alloc(u8, 6 * 200_000 + 4);
    defer t.allocator.free(long);
    for (0..200_000) |k| @memcpy(long[k * 6 ..][0..6], "abcd\u{e9}");
    @memcpy(long[6 * 200_000 ..], "\u{e9}\u{e9}");
    try t.expectEqual(@as(usize, 6 * 200_000 - 2), trimChars(long, "\u{e9}", .right).len);
    try t.expectEqual(long.len, trimChars(long, "\u{e9}", .left).len);
}

test "trimChars answers as stripping by a forward walk did on strings of whole, cut and stray UTF-8" {
    const Orig = struct {
        /// `trimChars` before its right end was walked backwards, the oracle the new one must match.
        fn trim(s: []const u8, set: []const u8, ends: Ends) []const u8 {
            if (isAscii(set)) return switch (ends) {
                .both => std.mem.trim(u8, s, set),
                .left => std.mem.trimLeft(u8, s, set),
                .right => std.mem.trimRight(u8, s, set),
            };
            var start: usize = 0;
            if (ends != .right) while (start < s.len) {
                const w = charWidth(s, start);
                if (!inSet(set, s[start..][0..w])) break;
                start += w;
            };
            if (ends == .left) return s[start..];
            var end = start;
            var i = start;
            while (i < s.len) {
                const w = charWidth(s, i);
                if (!inSet(set, s[i..][0..w])) end = i + w;
                i += w;
            }
            return s[start..end];
        }
    };
    const parts = [_][]const u8{ "a", "e", "\u{e9}", "\u{e8}", "\xc3", "\xa9", "€", "\xe2\x82", "😀", "\xf0\x9f\x98", "\x9f", "\xff", "\xed\xa0\x80", "\xc0\xaf" };
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    var sb: [64]u8 = undefined;
    var setb: [32]u8 = undefined;
    for (0..20_000) |_| {
        var sl: usize = 0;
        for (0..r.uintLessThan(usize, 10)) |_| {
            const p = parts[r.uintLessThan(usize, parts.len)];
            @memcpy(sb[sl..][0..p.len], p);
            sl += p.len;
        }
        var setl: usize = 0;
        for (0..1 + r.uintLessThan(usize, 4)) |_| {
            const p = parts[r.uintLessThan(usize, parts.len)];
            @memcpy(setb[setl..][0..p.len], p);
            setl += p.len;
        }
        const s = sb[0..sl];
        const set = setb[0..setl];
        for ([_]Ends{ .both, .left, .right }) |e| try std.testing.expectEqualStrings(Orig.trim(s, set, e), trimChars(s, set, e));
    }
}

test "UTF-8 string helpers: substr, like, reverse, pad, case-map" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try std.testing.expectEqualStrings("01", try substrChars(a, "SD1010", 4, 2));
    try std.testing.expectEqualStrings("SD1", try substrChars(a, "SD1010", 1, 3));
    try std.testing.expectEqualStrings("010", try substrChars(a, "SD1010", 4, null));
    try std.testing.expectEqualStrings("", try substrChars(a, "SD1010", 99, 2));
    try std.testing.expectEqualStrings("h", try substrChars(a, "hello", 0, 2));
    try std.testing.expectEqualStrings("h", try substrChars(a, "hello", -1, 3));
    try std.testing.expectEqualStrings("", try substrChars(a, "hello", -3, 3));
    try std.testing.expectEqualStrings("hello", try substrChars(a, "hello", -3, null));
    try std.testing.expectEqualStrings("", try substrChars(a, "hello", std.math.minInt(i64), std.math.maxInt(i64)));
    try std.testing.expectEqualStrings("llo", try substrChars(a, "hello", 3, std.math.maxInt(i64)));

    try std.testing.expect(likeMatch("hello, world", "hello%"));
    try std.testing.expect(likeMatch("hello", "h_llo"));
    try std.testing.expect(likeMatch("anything", "%"));
    try std.testing.expect(!likeMatch("hello", "h_l"));
    try std.testing.expect(!likeMatch("paid", "pending%"));

    try std.testing.expect(likeMatch("%%", "%"));
    try std.testing.expect(likeMatch("50% off", "50%"));
    try std.testing.expect(likeMatch("ab%c", "ab%"));
    try std.testing.expect(likeMatch("a%b", "a%b"));
    try std.testing.expect(!likeMatch("a%b", "a%c"));

    try std.testing.expectEqualStrings("ïv", try substrChars(a, "naïve", 3, 2));
    try std.testing.expectEqual(@as(usize, 5), charCount("naïve"));
    try std.testing.expectEqual(@as(usize, 3), charCount("a\xe9b"));
    try std.testing.expectEqualStrings("本日", try reverseChars(a, "日本"));
    try std.testing.expectEqualStrings("aç", endSlice("ação", -2, true));
    try std.testing.expectEqualStrings("ão", endSlice("ação", 2, false));
    try std.testing.expectEqualStrings("çã", endSlice("çãoo", 2, true));
    try std.testing.expectEqualStrings("ñ-ñ-a", try padChars(a, "a", 5, "ñ-", true));
    try std.testing.expectEqualStrings("日", try padChars(a, "日本", 1, " ", false));
    try std.testing.expect(likeMatch("ünï", "_n_"));
    try std.testing.expect(!likeMatch("ü", "__"));
    var out = std.array_list.Managed(u8).init(a);
    try caseMapInto(&out, "café ação ÿ łódź πσς ελληνικά ώ жё", true);
    try std.testing.expectEqualStrings("CAFÉ AÇÃO Ÿ ŁÓDŹ ΠΣΣ ΕΛΛΗΝΙΚΆ Ώ ЖЁ", out.items);
    out.clearRetainingCapacity();
    try caseMapInto(&out, "CAFÉ AÇÃO Ÿ ŁÓDŹ ΠΣ ЖЁ ß", false);
    try std.testing.expectEqualStrings("café ação ÿ łódź πσ жё ß", out.items);
}
