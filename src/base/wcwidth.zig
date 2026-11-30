//! The columns a terminal gives text, for every grid and padded line basalt draws:
//! the result table, the REPL's view, the progress line and the per-load lines.
//! Counted per character, not per byte or code point, as glibc's wcwidth counts:
//! a character Unicode 15.0 marks East Asian Wide or Fullwidth takes two columns
//! (CJK, Hangul, fullwidth forms, and the emoji drawn as emoji by default, ✅ ⭐ 😀),
//! including the unassigned code points of the CJK blocks and planes 2 and 3, which
//! default to wide; a text-style symbol (✓ ★ ❤ ☐ 🌡) takes one, and two when a
//! variation selector 16 asks for its emoji form (❤️), the pair one character so a
//! cut never parts them. Combining marks, variation selectors, skin-tone modifiers,
//! a zero-width joiner and the character it joins take none, so a ZWJ family is one
//! emoji wide and a flag's two regional indicators are two. A byte that is not
//! UTF-8 takes one column when it leads a character and none when it continues one,
//! as the lead-byte count this replaced measured it; a control character takes
//! one, as the table draws it as a space.

const std = @import("std");

const Range = struct { lo: u21, hi: u21, cols: u2 };

/// Sorted and disjoint; everything outside them is one column wide. The wide ones
/// are East_Asian_Width W and F, merged across unassigned code points.
const ranges = [_]Range{
    .{ .lo = 0x0300, .hi = 0x036F, .cols = 0 },
    .{ .lo = 0x1100, .hi = 0x115F, .cols = 2 },
    .{ .lo = 0x1AB0, .hi = 0x1AFF, .cols = 0 },
    .{ .lo = 0x1DC0, .hi = 0x1DFF, .cols = 0 },
    .{ .lo = 0x200D, .hi = 0x200D, .cols = 0 },
    .{ .lo = 0x20D0, .hi = 0x20FF, .cols = 0 },
    .{ .lo = 0x231A, .hi = 0x231B, .cols = 2 },
    .{ .lo = 0x2329, .hi = 0x232A, .cols = 2 },
    .{ .lo = 0x23E9, .hi = 0x23EC, .cols = 2 },
    .{ .lo = 0x23F0, .hi = 0x23F0, .cols = 2 },
    .{ .lo = 0x23F3, .hi = 0x23F3, .cols = 2 },
    .{ .lo = 0x25FD, .hi = 0x25FE, .cols = 2 },
    .{ .lo = 0x2614, .hi = 0x2615, .cols = 2 },
    .{ .lo = 0x2648, .hi = 0x2653, .cols = 2 },
    .{ .lo = 0x267F, .hi = 0x267F, .cols = 2 },
    .{ .lo = 0x2693, .hi = 0x2693, .cols = 2 },
    .{ .lo = 0x26A1, .hi = 0x26A1, .cols = 2 },
    .{ .lo = 0x26AA, .hi = 0x26AB, .cols = 2 },
    .{ .lo = 0x26BD, .hi = 0x26BE, .cols = 2 },
    .{ .lo = 0x26C4, .hi = 0x26C5, .cols = 2 },
    .{ .lo = 0x26CE, .hi = 0x26CE, .cols = 2 },
    .{ .lo = 0x26D4, .hi = 0x26D4, .cols = 2 },
    .{ .lo = 0x26EA, .hi = 0x26EA, .cols = 2 },
    .{ .lo = 0x26F2, .hi = 0x26F3, .cols = 2 },
    .{ .lo = 0x26F5, .hi = 0x26F5, .cols = 2 },
    .{ .lo = 0x26FA, .hi = 0x26FA, .cols = 2 },
    .{ .lo = 0x26FD, .hi = 0x26FD, .cols = 2 },
    .{ .lo = 0x2705, .hi = 0x2705, .cols = 2 },
    .{ .lo = 0x270A, .hi = 0x270B, .cols = 2 },
    .{ .lo = 0x2728, .hi = 0x2728, .cols = 2 },
    .{ .lo = 0x274C, .hi = 0x274C, .cols = 2 },
    .{ .lo = 0x274E, .hi = 0x274E, .cols = 2 },
    .{ .lo = 0x2753, .hi = 0x2755, .cols = 2 },
    .{ .lo = 0x2757, .hi = 0x2757, .cols = 2 },
    .{ .lo = 0x2795, .hi = 0x2797, .cols = 2 },
    .{ .lo = 0x27B0, .hi = 0x27B0, .cols = 2 },
    .{ .lo = 0x27BF, .hi = 0x27BF, .cols = 2 },
    .{ .lo = 0x2B1B, .hi = 0x2B1C, .cols = 2 },
    .{ .lo = 0x2B50, .hi = 0x2B50, .cols = 2 },
    .{ .lo = 0x2B55, .hi = 0x2B55, .cols = 2 },
    .{ .lo = 0x2E80, .hi = 0x3029, .cols = 2 },
    .{ .lo = 0x302A, .hi = 0x302D, .cols = 0 },
    .{ .lo = 0x302E, .hi = 0x303E, .cols = 2 },
    .{ .lo = 0x3041, .hi = 0x3096, .cols = 2 },
    .{ .lo = 0x3099, .hi = 0x309A, .cols = 0 },
    .{ .lo = 0x309B, .hi = 0x3247, .cols = 2 },
    .{ .lo = 0x3250, .hi = 0x4DBF, .cols = 2 },
    .{ .lo = 0x4E00, .hi = 0xA4C6, .cols = 2 },
    .{ .lo = 0xA960, .hi = 0xA97C, .cols = 2 },
    .{ .lo = 0xAC00, .hi = 0xD7A3, .cols = 2 },
    .{ .lo = 0xF900, .hi = 0xFAFF, .cols = 2 },
    .{ .lo = 0xFE00, .hi = 0xFE0F, .cols = 0 },
    .{ .lo = 0xFE10, .hi = 0xFE19, .cols = 2 },
    .{ .lo = 0xFE20, .hi = 0xFE2F, .cols = 0 },
    .{ .lo = 0xFE30, .hi = 0xFE6B, .cols = 2 },
    .{ .lo = 0xFF01, .hi = 0xFF60, .cols = 2 },
    .{ .lo = 0xFFE0, .hi = 0xFFE6, .cols = 2 },
    .{ .lo = 0x16FE0, .hi = 0x16FE3, .cols = 2 },
    .{ .lo = 0x16FE4, .hi = 0x16FE4, .cols = 0 },
    .{ .lo = 0x16FF0, .hi = 0x1B2FB, .cols = 2 },
    .{ .lo = 0x1F004, .hi = 0x1F004, .cols = 2 },
    .{ .lo = 0x1F0CF, .hi = 0x1F0CF, .cols = 2 },
    .{ .lo = 0x1F18E, .hi = 0x1F18E, .cols = 2 },
    .{ .lo = 0x1F191, .hi = 0x1F19A, .cols = 2 },
    .{ .lo = 0x1F200, .hi = 0x1F320, .cols = 2 },
    .{ .lo = 0x1F32D, .hi = 0x1F335, .cols = 2 },
    .{ .lo = 0x1F337, .hi = 0x1F37C, .cols = 2 },
    .{ .lo = 0x1F37E, .hi = 0x1F393, .cols = 2 },
    .{ .lo = 0x1F3A0, .hi = 0x1F3CA, .cols = 2 },
    .{ .lo = 0x1F3CF, .hi = 0x1F3D3, .cols = 2 },
    .{ .lo = 0x1F3E0, .hi = 0x1F3F0, .cols = 2 },
    .{ .lo = 0x1F3F4, .hi = 0x1F3F4, .cols = 2 },
    .{ .lo = 0x1F3F8, .hi = 0x1F3FA, .cols = 2 },
    .{ .lo = 0x1F3FB, .hi = 0x1F3FF, .cols = 0 },
    .{ .lo = 0x1F400, .hi = 0x1F43E, .cols = 2 },
    .{ .lo = 0x1F440, .hi = 0x1F440, .cols = 2 },
    .{ .lo = 0x1F442, .hi = 0x1F4FC, .cols = 2 },
    .{ .lo = 0x1F4FF, .hi = 0x1F53D, .cols = 2 },
    .{ .lo = 0x1F54B, .hi = 0x1F54E, .cols = 2 },
    .{ .lo = 0x1F550, .hi = 0x1F567, .cols = 2 },
    .{ .lo = 0x1F57A, .hi = 0x1F57A, .cols = 2 },
    .{ .lo = 0x1F595, .hi = 0x1F596, .cols = 2 },
    .{ .lo = 0x1F5A4, .hi = 0x1F5A4, .cols = 2 },
    .{ .lo = 0x1F5FB, .hi = 0x1F64F, .cols = 2 },
    .{ .lo = 0x1F680, .hi = 0x1F6C5, .cols = 2 },
    .{ .lo = 0x1F6CC, .hi = 0x1F6CC, .cols = 2 },
    .{ .lo = 0x1F6D0, .hi = 0x1F6D2, .cols = 2 },
    .{ .lo = 0x1F6D5, .hi = 0x1F6DF, .cols = 2 },
    .{ .lo = 0x1F6EB, .hi = 0x1F6EC, .cols = 2 },
    .{ .lo = 0x1F6F4, .hi = 0x1F6FC, .cols = 2 },
    .{ .lo = 0x1F7E0, .hi = 0x1F7F0, .cols = 2 },
    .{ .lo = 0x1F90C, .hi = 0x1F93A, .cols = 2 },
    .{ .lo = 0x1F93C, .hi = 0x1F945, .cols = 2 },
    .{ .lo = 0x1F947, .hi = 0x1F9FF, .cols = 2 },
    .{ .lo = 0x1FA70, .hi = 0x1FAF8, .cols = 2 },
    .{ .lo = 0x20000, .hi = 0x3FFFD, .cols = 2 },
};

const zwj: u21 = 0x200D;
const vs16 = "\u{FE0F}";

/// The columns `cp` takes on its own. It, `width` and `fit` are one copy each, not
/// inlined at the thirty-odd places that measure text.
pub noinline fn of(cp: u21) u2 {
    if (cp < ranges[0].lo) return 1;
    var lo: usize = 0;
    var hi: usize = ranges.len;
    while (lo < hi) {
        const mid = (lo + hi) / 2;
        const r = ranges[mid];
        if (cp < r.lo) {
            hi = mid;
        } else if (cp > r.hi) {
            lo = mid + 1;
        } else return r.cols;
    }
    return 1;
}

/// One character of the text: a lead byte and the continuation bytes after it,
/// and the variation selector 16 after a one-column character.
pub const Char = struct { start: usize, end: usize, cols: u2 };

/// Walks text a character at a time, the one after a zero-width joiner taking no
/// columns and a one-column one followed by a variation selector 16 taking two.
pub const Iter = struct {
    s: []const u8,
    i: usize = 0,
    joined: bool = false,

    pub fn next(self: *Iter) ?Char {
        const s = self.s;
        const i = self.i;
        if (i >= s.len) return null;
        var j = i + 1;
        while (j < s.len and s[j] & 0xC0 == 0x80) j += 1;
        const b = s[i];
        const cp: ?u21 = if (b < 0x80) b else decode(s[i..j]);
        var cols: u2 = if (cp) |c|
            (if (b < 0x80) 1 else if (self.joined) 0 else of(c))
        else if (b & 0xC0 == 0x80) 0 else 1;
        self.joined = if (cp) |c| c == zwj else false;
        if (cols == 1 and std.mem.startsWith(u8, s[j..], vs16)) {
            j += vs16.len;
            cols = 2;
        }
        self.i = j;
        return .{ .start = i, .end = j, .cols = cols };
    }
};

fn decode(bytes: []const u8) ?u21 {
    const n = std.unicode.utf8ByteSequenceLength(bytes[0]) catch return null;
    if (n != bytes.len) return null;
    return std.unicode.utf8Decode(bytes) catch null;
}

/// The columns `s` takes.
pub noinline fn width(s: []const u8) usize {
    var it = Iter{ .s = s };
    var n: usize = 0;
    while (it.next()) |c| n += c.cols;
    return n;
}

pub const Fit = struct { end: usize, cols: usize };

/// Where to end `s` so that it takes at most `room` columns, never splitting a
/// character, a wide one included, and keeping the marks that follow the last
/// character kept; `cols` is what the kept part takes.
pub noinline fn fit(s: []const u8, room: usize) Fit {
    var it = Iter{ .s = s };
    var cols: usize = 0;
    while (it.next()) |c| {
        if (cols + c.cols > room) return .{ .end = c.start, .cols = cols };
        cols += c.cols;
    }
    return .{ .end = s.len, .cols = cols };
}

test "the table is sorted and disjoint" {
    for (ranges[0 .. ranges.len - 1], ranges[1..]) |a, b| {
        try std.testing.expect(a.lo <= a.hi);
        try std.testing.expect(a.hi < b.lo);
    }
}

test "ASCII and Latin text take a column a character, as the lead-byte count did" {
    for ([_][]const u8{ "", "id", "a value", "José", "Øystein", "naïve café", "tab\there", "\x7f\x01" }) |s| {
        var lead: usize = 0;
        for (s) |c| {
            if (c & 0xC0 != 0x80) lead += 1;
        }
        try std.testing.expectEqual(lead, width(s));
    }
}

test "CJK, Hangul, fullwidth forms and emoji-presentation characters take two columns" {
    try std.testing.expectEqual(@as(usize, 4), width("東京"));
    try std.testing.expectEqual(@as(usize, 6), width("한국어"));
    try std.testing.expectEqual(@as(usize, 4), width("ＡＢ"));
    try std.testing.expectEqual(@as(usize, 2), width("😀"));
    try std.testing.expectEqual(@as(usize, 6), width("a🚀b😀"));
    try std.testing.expectEqual(@as(usize, 2), width("𠀋"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{2705}"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{2B50}"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{231A}"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{2614}"));
}

test "text-style symbols take one column, and two with a variation selector 16" {
    for ([_]u21{ 0x2713, 0x2714, 0x2717, 0x2605, 0x2764, 0x2665, 0x2610, 0x2600, 0x263A, 0x27A1, 0x303F, 0x4DC0, 0x1F321, 0x1F54A, 0x1F5A5 }) |cp| {
        var buf: [4]u8 = undefined;
        const n = try std.unicode.utf8Encode(cp, &buf);
        try std.testing.expectEqual(@as(usize, 1), width(buf[0..n]));
    }
    try std.testing.expectEqual(@as(usize, 2), width("\u{2764}\u{FE0F}"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{1F5A5}\u{FE0F}"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{2B50}\u{FE0F}"));
    try std.testing.expectEqual(@as(usize, 2), width("1\u{FE0F}\u{20E3}"));
    try std.testing.expectEqual(@as(usize, 3), width("\u{2713} \u{2605}"));
}

test "combining marks, variation selectors, skin tones and a ZWJ sequence take no columns of their own" {
    try std.testing.expectEqual(@as(usize, 4), width("cafe\u{0301}"));
    try std.testing.expectEqual(@as(usize, 2), width("👍\u{1F3FD}"));
    try std.testing.expectEqual(@as(usize, 2), width("👨\u{200D}👩\u{200D}👧\u{200D}👦"));
    try std.testing.expectEqual(@as(usize, 2), width("👨\u{200D}\u{2764}\u{FE0F}\u{200D}👨"));
    try std.testing.expectEqual(@as(usize, 2), width("🇧🇷"));
    try std.testing.expectEqual(@as(usize, 2), width("か\u{3099}"));
}

test "bytes that are not UTF-8 take a column when they lead a character" {
    try std.testing.expectEqual(@as(usize, 3), width("a\xffb"));
    try std.testing.expectEqual(@as(usize, 2), width("\xe6\x9dx"));
    try std.testing.expectEqual(@as(usize, 1), width("\x80\x80a"));
}

test "fit never splits a wide character, nor a symbol from its variation selector, and keeps the marks of the last one kept" {
    const a = fit("東京都", 3);
    try std.testing.expectEqual(@as(usize, 3), a.end);
    try std.testing.expectEqual(@as(usize, 2), a.cols);
    const b = fit("cafe\u{0301}s", 4);
    try std.testing.expectEqualStrings("cafe\u{0301}", "cafe\u{0301}s"[0..b.end]);
    const c = fit("abc", 9);
    try std.testing.expectEqual(@as(usize, 3), c.end);
    try std.testing.expectEqual(@as(usize, 3), c.cols);
    const d = fit("a\u{2764}\u{FE0F}b", 2);
    try std.testing.expectEqual(@as(usize, 1), d.end);
    try std.testing.expectEqual(@as(usize, 1), d.cols);
    const e = fit("a\u{2764}b", 2);
    try std.testing.expectEqualStrings("a\u{2764}", "a\u{2764}b"[0..e.end]);
}
