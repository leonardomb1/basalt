//! UTF-8 over whole strings: whether one is ASCII, whether one is valid (RFC 3629, as
//! `std.unicode.utf8ValidateSlice` tells) and how many characters a valid one holds,
//! a vector of bytes at a time while the text is ASCII and two-byte sequences, as
//! most Latin, Greek and Cyrillic text is, and sequence by sequence past a longer lead.

const std = @import("std");

const L = std.simd.suggestVectorLength(u8) orelse 16;
const V = @Vector(L, u8);
const Mask = std.meta.Int(.unsigned, L);

/// What `twoByte` tells of a string: its characters, a lead of three or four bytes
/// (or C0/C1) met, or a lead or continuation out of place.
const Two = union(enum) { chars: usize, longer, invalid };

/// How far `s` is ASCII, sixteen bytes at a time and then its tail at once: `s.len`
/// when all of it is, else where the first block, or the tail, holding a byte past
/// 0x7F starts.
fn asciiPrefix(s: []const u8) usize {
    const W = @Vector(16, u8);
    var i: usize = 0;
    while (i + 16 <= s.len) : (i += 16) {
        if (@as(u16, @bitCast(@as(W, s[i..][0..16].*) >= @as(W, @splat(0x80)))) != 0) return i;
    }
    var tail: u8 = 0;
    for (s[i..]) |b| tail |= b;
    return if (tail < 0x80) s.len else i;
}

/// The characters of `s` when it is ASCII and two-byte sequences only, each lead
/// C2-DF followed by one continuation, in one pass from `from`, where its ASCII
/// prefix ends. Past a longer lead the rest is `scalarValid`'s to judge; a
/// continuation with no two-byte lead before it, or such a lead with none after it,
/// is invalid whatever follows.
fn twoByte(s: []const u8, from: usize) Two {
    var carry: Mask = 0;
    var conts: usize = 0;
    var i: usize = from;
    while (i + L <= s.len) : (i += L) {
        const v: V = s[i..][0..L].*;
        if (@reduce(.Or, (v >= @as(V, @splat(0xE0))) | ((v >= @as(V, @splat(0xC0))) & (v < @as(V, @splat(0xC2)))))) return .longer;
        const lead: Mask = @bitCast(v >= @as(V, @splat(0xC2)));
        const cont: Mask = @bitCast((v & @as(V, @splat(0xC0))) == @as(V, @splat(0x80)));
        if (cont != ((lead << 1) | carry)) return .invalid;
        conts += @popCount(cont);
        carry = lead >> (L - 1);
    }
    var want = carry != 0;
    while (i < s.len) : (i += 1) {
        const b = s[i];
        if (b >= 0xE0 or (b >= 0xC0 and b < 0xC2)) return .longer;
        const is_cont = b & 0xC0 == 0x80;
        if (is_cont != want) return .invalid;
        conts += @intFromBool(is_cont);
        want = b >= 0xC2;
    }
    return if (want) .invalid else .{ .chars = s.len - conts };
}

/// Whether `s` is valid UTF-8, sequence by sequence: no overlong form, surrogate or
/// code point past U+10FFFF.
fn scalarValid(s: []const u8) bool {
    var i: usize = 0;
    const n = s.len;
    while (i < n) {
        const b = s[i];
        if (b < 0x80) {
            i += 1;
        } else if (b >= 0xC2 and b <= 0xDF) {
            if (i + 1 >= n or s[i + 1] & 0xC0 != 0x80) return false;
            i += 2;
        } else if (b >= 0xE0 and b <= 0xEF) {
            if (i + 2 >= n or s[i + 1] & 0xC0 != 0x80 or s[i + 2] & 0xC0 != 0x80) return false;
            if ((b == 0xE0 and s[i + 1] < 0xA0) or (b == 0xED and s[i + 1] > 0x9F)) return false;
            i += 3;
        } else if (b >= 0xF0 and b <= 0xF4) {
            if (i + 3 >= n or s[i + 1] & 0xC0 != 0x80 or s[i + 2] & 0xC0 != 0x80 or s[i + 3] & 0xC0 != 0x80) return false;
            if ((b == 0xF0 and s[i + 1] < 0x90) or (b == 0xF4 and s[i + 1] > 0x8F)) return false;
            i += 4;
        } else return false;
    }
    return true;
}

/// The continuation bytes of `s`.
fn continuations(s: []const u8) usize {
    var n: usize = 0;
    var i: usize = 0;
    while (i + L <= s.len) : (i += L) {
        const v: V = s[i..][0..L].*;
        n += @popCount(@as(Mask, @bitCast((v & @as(V, @splat(0xC0))) == @as(V, @splat(0x80)))));
    }
    while (i < s.len) : (i += 1) n += @intFromBool(s[i] & 0xC0 == 0x80);
    return n;
}

/// Whether every byte of `s` is below 0x80.
pub fn ascii(s: []const u8) bool {
    return asciiPrefix(s) == s.len;
}

/// Whether `s` is valid UTF-8.
pub fn valid(s: []const u8) bool {
    const at = asciiPrefix(s);
    if (at == s.len) return true;
    return switch (twoByte(s, at)) {
        .chars => true,
        .longer => scalarValid(s[at..]),
        .invalid => false,
    };
}

/// The characters of `s` when it is valid UTF-8, else null.
pub fn chars(s: []const u8) ?usize {
    const at = asciiPrefix(s);
    if (at == s.len) return s.len;
    return switch (twoByte(s, at)) {
        .chars => |n| n,
        .longer => if (scalarValid(s[at..])) s.len - continuations(s[at..]) else null,
        .invalid => null,
    };
}

test "valid and chars agree with std on text of every kind, past every vector width" {
    var prng = std.Random.DefaultPrng.init(0x7f8);
    const r = prng.random();
    var buf: [300]u8 = undefined;
    for (0..200_000) |round| {
        var n: usize = 0;
        const cap = r.intRangeAtMost(usize, 0, 280);
        if (round % 2 == 0) {
            while (n < cap) {
                const cp: u21 = switch (r.intRangeLessThan(u8, 0, 5)) {
                    0, 1 => r.intRangeLessThan(u21, 0x20, 0x80),
                    2 => r.intRangeLessThan(u21, 0x80, 0x800),
                    3 => r.intRangeLessThan(u21, 0x800, 0xd800),
                    else => r.intRangeLessThan(u21, 0x10000, 0x110000),
                };
                n += std.unicode.utf8Encode(cp, buf[n..]) catch unreachable;
            }
            if (round % 6 == 0 and n > 0) buf[r.intRangeLessThan(usize, 0, n)] = r.int(u8);
        } else {
            n = cap;
            for (buf[0..n]) |*b| b.* = switch (r.intRangeLessThan(u8, 0, 4)) {
                0 => r.intRangeLessThan(u8, 0x20, 0x80),
                1 => r.intRangeLessThan(u8, 0x80, 0xc0),
                2 => r.intRangeLessThan(u8, 0xc2, 0xe0),
                else => r.int(u8),
            };
        }
        const s = buf[0..n];
        const want = std.unicode.utf8ValidateSlice(s);
        try std.testing.expectEqual(want, valid(s));
        const all_ascii = for (s) |b| {
            if (b >= 0x80) break false;
        } else true;
        try std.testing.expectEqual(all_ascii, ascii(s));
        try std.testing.expectEqual(if (want) std.unicode.utf8CountCodepoints(s) catch unreachable else null, chars(s));
    }
}

test "valid refuses overlong forms, surrogates, code points past U+10FFFF and cut sequences" {
    for ([_][]const u8{ "\xc0\xaf", "\xc1\xbf", "\xe0\x80\xaf", "\xed\xa0\x80", "\xf0\x80\x80\xaf", "\xf4\x90\x80\x80", "\xf5\x80\x80\x80", "\xc3", "\xe2\x82", "\x80", "a\xc3\xa9\xc3" }) |s| {
        try std.testing.expect(!valid(s));
        try std.testing.expectEqual(@as(?usize, null), chars(s));
    }
    try std.testing.expectEqual(@as(?usize, 6), chars("p\xc3\xa9 \xe2\x82\xac\xf0\x9f\x98\x80!"));
}
