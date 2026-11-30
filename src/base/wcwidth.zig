//! The columns a terminal gives text, for every grid and padded line basalt draws:
//! the result table, the REPL's view, the progress line and the per-load lines.
//! Counted per character, not per byte or code point: East Asian wide and
//! fullwidth characters and emoji take two columns; combining marks, variation
//! selectors, skin-tone modifiers, a zero-width joiner and the character it joins
//! take none, so a ZWJ family is one emoji wide and a flag's two regional
//! indicators are two. The table is a few ranges, the blocks most terminals draw
//! wide, not all of Unicode's EastAsianWidth.txt. A byte that is not UTF-8 takes
//! one column when it leads a character and none when it continues one, as the
//! lead-byte count this replaced measured it; a control character takes one, as
//! the table draws it as a space.

const std = @import("std");

const Range = struct { lo: u21, hi: u21, cols: u2 };

/// Sorted and disjoint; everything outside them is one column wide.
const ranges = [_]Range{
    .{ .lo = 0x0300, .hi = 0x036F, .cols = 0 },
    .{ .lo = 0x1100, .hi = 0x115F, .cols = 2 },
    .{ .lo = 0x1AB0, .hi = 0x1AFF, .cols = 0 },
    .{ .lo = 0x1DC0, .hi = 0x1DFF, .cols = 0 },
    .{ .lo = 0x200D, .hi = 0x200D, .cols = 0 },
    .{ .lo = 0x20D0, .hi = 0x20FF, .cols = 0 },
    .{ .lo = 0x2600, .hi = 0x27BF, .cols = 2 },
    .{ .lo = 0x2E80, .hi = 0xA4CF, .cols = 2 },
    .{ .lo = 0xAC00, .hi = 0xD7A3, .cols = 2 },
    .{ .lo = 0xF900, .hi = 0xFAFF, .cols = 2 },
    .{ .lo = 0xFE00, .hi = 0xFE0F, .cols = 0 },
    .{ .lo = 0xFE20, .hi = 0xFE2F, .cols = 0 },
    .{ .lo = 0xFE30, .hi = 0xFE4F, .cols = 2 },
    .{ .lo = 0xFF00, .hi = 0xFF60, .cols = 2 },
    .{ .lo = 0xFFE0, .hi = 0xFFE6, .cols = 2 },
    .{ .lo = 0x1F300, .hi = 0x1F3FA, .cols = 2 },
    .{ .lo = 0x1F3FB, .hi = 0x1F3FF, .cols = 0 },
    .{ .lo = 0x1F400, .hi = 0x1F64F, .cols = 2 },
    .{ .lo = 0x1F680, .hi = 0x1F6FF, .cols = 2 },
    .{ .lo = 0x1F900, .hi = 0x1F9FF, .cols = 2 },
    .{ .lo = 0x1FA70, .hi = 0x1FAFF, .cols = 2 },
    .{ .lo = 0x20000, .hi = 0x3FFFD, .cols = 2 },
};

const zwj: u21 = 0x200D;

/// The columns `cp` takes on its own.
pub fn of(cp: u21) u2 {
    if (cp < ranges[0].lo) return 1;
    for (ranges) |r| {
        if (cp < r.lo) return 1;
        if (cp <= r.hi) return r.cols;
    }
    return 1;
}

/// One character of the text: a lead byte and the continuation bytes after it.
pub const Char = struct { start: usize, end: usize, cols: u2 };

/// Walks text a character at a time, the one after a zero-width joiner taking no
/// columns.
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
        self.i = j;
        const b = s[i];
        if (b < 0x80) {
            self.joined = false;
            return .{ .start = i, .end = j, .cols = 1 };
        }
        const cp = decode(s[i..j]) orelse {
            self.joined = false;
            return .{ .start = i, .end = j, .cols = if (b & 0xC0 == 0x80) 0 else 1 };
        };
        const cols: u2 = if (self.joined) 0 else of(cp);
        self.joined = cp == zwj;
        return .{ .start = i, .end = j, .cols = cols };
    }
};

fn decode(bytes: []const u8) ?u21 {
    const n = std.unicode.utf8ByteSequenceLength(bytes[0]) catch return null;
    if (n != bytes.len) return null;
    return std.unicode.utf8Decode(bytes) catch null;
}

/// The columns `s` takes.
pub fn width(s: []const u8) usize {
    var it = Iter{ .s = s };
    var n: usize = 0;
    while (it.next()) |c| n += c.cols;
    return n;
}

/// Where to end `s` so that it takes at most `room` columns, never splitting a
/// character, a wide one included, and keeping the marks that follow the last
/// character kept; `cols` is what the kept part takes.
pub fn fit(s: []const u8, room: usize) struct { end: usize, cols: usize } {
    var it = Iter{ .s = s };
    var cols: usize = 0;
    while (it.next()) |c| {
        if (cols + c.cols > room) return .{ .end = c.start, .cols = cols };
        cols += c.cols;
    }
    return .{ .end = s.len, .cols = cols };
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

test "CJK, Hangul and fullwidth forms take two columns; emoji too" {
    try std.testing.expectEqual(@as(usize, 4), width("東京"));
    try std.testing.expectEqual(@as(usize, 6), width("한국어"));
    try std.testing.expectEqual(@as(usize, 4), width("ＡＢ"));
    try std.testing.expectEqual(@as(usize, 2), width("😀"));
    try std.testing.expectEqual(@as(usize, 6), width("a🚀b😀"));
    try std.testing.expectEqual(@as(usize, 2), width("𠀋"));
}

test "combining marks, variation selectors, skin tones and a ZWJ sequence take no columns of their own" {
    try std.testing.expectEqual(@as(usize, 4), width("cafe\u{0301}"));
    try std.testing.expectEqual(@as(usize, 2), width("\u{2764}\u{FE0F}"));
    try std.testing.expectEqual(@as(usize, 2), width("👍\u{1F3FD}"));
    try std.testing.expectEqual(@as(usize, 2), width("👨\u{200D}👩\u{200D}👧\u{200D}👦"));
    try std.testing.expectEqual(@as(usize, 2), width("🇧🇷"));
}

test "bytes that are not UTF-8 take a column when they lead a character" {
    try std.testing.expectEqual(@as(usize, 3), width("a\xffb"));
    try std.testing.expectEqual(@as(usize, 2), width("\xe6\x9dx"));
    try std.testing.expectEqual(@as(usize, 1), width("\x80\x80a"));
}

test "fit never splits a wide character and keeps the marks of the last one kept" {
    const a = fit("東京都", 3);
    try std.testing.expectEqual(@as(usize, 3), a.end);
    try std.testing.expectEqual(@as(usize, 2), a.cols);
    const b = fit("cafe\u{0301}s", 4);
    try std.testing.expectEqualStrings("cafe\u{0301}", "cafe\u{0301}s"[0..b.end]);
    const c = fit("abc", 9);
    try std.testing.expectEqual(@as(usize, 3), c.end);
    try std.testing.expectEqual(@as(usize, 3), c.cols);
}
