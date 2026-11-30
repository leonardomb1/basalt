//! The columns a terminal gives text, for every grid and padded line basalt draws:
//! the result table, the REPL's view, the progress line and the per-load lines.
//! Counted per character, not per byte or code point, as glibc's wcwidth counts:
//! a character Unicode 15.0 marks East Asian Wide or Fullwidth takes two columns
//! (CJK, Hangul, fullwidth forms, and the emoji drawn as emoji by default, ✅ ⭐ 😀),
//! including the unassigned code points of the CJK blocks and planes 2 and 3, which
//! default to wide; a text-style symbol (✓ ★ ❤ ☐ 🌡) takes one, and two when a
//! variation selector 16 asks for its emoji form (❤️), the pair one character so a
//! cut never parts them. A character takes none where glibc gives it none: a
//! nonspacing or enclosing mark of any script (an accent, Thai, Hebrew and Arabic
//! vowel marks, a Devanagari vowel sign drawn above or below its letter), a
//! default-ignorable one (zero-width space, joiners, word joiner, BOM, bidi
//! controls, variation selectors, tags) but the soft hyphen, and a Hangul medial
//! vowel or final consonant, so a decomposed syllable is two wide as its composed
//! form is. Skin-tone modifiers and the character a zero-width joiner joins take
//! none too, so a ZWJ family is one emoji wide; a flag's two regional indicators
//! are two. A byte that is not UTF-8 takes one column when it leads a character
//! and none when it continues one, as the lead-byte count this replaced measured
//! it; a control character takes one, as the table draws it as a space.

const std = @import("std");

const Range = packed struct(u64) { lo: u21, hi: u21, cols: u2, _: u20 = 0 };

/// Sorted and disjoint; everything outside them is one column wide. Made from the
/// Unicode 15.0 data as glibc 2.41 makes its width table: two for East_Asian_Width
/// W and F, none for general category Mn and Me, bidi class NSM, the
/// Default_Ignorable_Code_Point characters but U+00AD and U+115F, Hangul 1160–11FF
/// and D7B0–D7FF, and the skin-tone modifiers, none winning over two; a run takes
/// in the unassigned code points between two of its own.
const ranges = [_]Range{
    .{ .lo = 0x0300, .hi = 0x036F, .cols = 0 },
    .{ .lo = 0x0483, .hi = 0x0489, .cols = 0 },
    .{ .lo = 0x0591, .hi = 0x05BD, .cols = 0 },
    .{ .lo = 0x05BF, .hi = 0x05BF, .cols = 0 },
    .{ .lo = 0x05C1, .hi = 0x05C2, .cols = 0 },
    .{ .lo = 0x05C4, .hi = 0x05C5, .cols = 0 },
    .{ .lo = 0x05C7, .hi = 0x05C7, .cols = 0 },
    .{ .lo = 0x0610, .hi = 0x061A, .cols = 0 },
    .{ .lo = 0x061C, .hi = 0x061C, .cols = 0 },
    .{ .lo = 0x064B, .hi = 0x065F, .cols = 0 },
    .{ .lo = 0x0670, .hi = 0x0670, .cols = 0 },
    .{ .lo = 0x06D6, .hi = 0x06DC, .cols = 0 },
    .{ .lo = 0x06DF, .hi = 0x06E4, .cols = 0 },
    .{ .lo = 0x06E7, .hi = 0x06E8, .cols = 0 },
    .{ .lo = 0x06EA, .hi = 0x06ED, .cols = 0 },
    .{ .lo = 0x0711, .hi = 0x0711, .cols = 0 },
    .{ .lo = 0x0730, .hi = 0x074A, .cols = 0 },
    .{ .lo = 0x07A6, .hi = 0x07B0, .cols = 0 },
    .{ .lo = 0x07EB, .hi = 0x07F3, .cols = 0 },
    .{ .lo = 0x07FD, .hi = 0x07FD, .cols = 0 },
    .{ .lo = 0x0816, .hi = 0x0819, .cols = 0 },
    .{ .lo = 0x081B, .hi = 0x0823, .cols = 0 },
    .{ .lo = 0x0825, .hi = 0x0827, .cols = 0 },
    .{ .lo = 0x0829, .hi = 0x082D, .cols = 0 },
    .{ .lo = 0x0859, .hi = 0x085B, .cols = 0 },
    .{ .lo = 0x0898, .hi = 0x089F, .cols = 0 },
    .{ .lo = 0x08CA, .hi = 0x08E1, .cols = 0 },
    .{ .lo = 0x08E3, .hi = 0x0902, .cols = 0 },
    .{ .lo = 0x093A, .hi = 0x093A, .cols = 0 },
    .{ .lo = 0x093C, .hi = 0x093C, .cols = 0 },
    .{ .lo = 0x0941, .hi = 0x0948, .cols = 0 },
    .{ .lo = 0x094D, .hi = 0x094D, .cols = 0 },
    .{ .lo = 0x0951, .hi = 0x0957, .cols = 0 },
    .{ .lo = 0x0962, .hi = 0x0963, .cols = 0 },
    .{ .lo = 0x0981, .hi = 0x0981, .cols = 0 },
    .{ .lo = 0x09BC, .hi = 0x09BC, .cols = 0 },
    .{ .lo = 0x09C1, .hi = 0x09C4, .cols = 0 },
    .{ .lo = 0x09CD, .hi = 0x09CD, .cols = 0 },
    .{ .lo = 0x09E2, .hi = 0x09E3, .cols = 0 },
    .{ .lo = 0x09FE, .hi = 0x0A02, .cols = 0 },
    .{ .lo = 0x0A3C, .hi = 0x0A3C, .cols = 0 },
    .{ .lo = 0x0A41, .hi = 0x0A51, .cols = 0 },
    .{ .lo = 0x0A70, .hi = 0x0A71, .cols = 0 },
    .{ .lo = 0x0A75, .hi = 0x0A75, .cols = 0 },
    .{ .lo = 0x0A81, .hi = 0x0A82, .cols = 0 },
    .{ .lo = 0x0ABC, .hi = 0x0ABC, .cols = 0 },
    .{ .lo = 0x0AC1, .hi = 0x0AC8, .cols = 0 },
    .{ .lo = 0x0ACD, .hi = 0x0ACD, .cols = 0 },
    .{ .lo = 0x0AE2, .hi = 0x0AE3, .cols = 0 },
    .{ .lo = 0x0AFA, .hi = 0x0B01, .cols = 0 },
    .{ .lo = 0x0B3C, .hi = 0x0B3C, .cols = 0 },
    .{ .lo = 0x0B3F, .hi = 0x0B3F, .cols = 0 },
    .{ .lo = 0x0B41, .hi = 0x0B44, .cols = 0 },
    .{ .lo = 0x0B4D, .hi = 0x0B56, .cols = 0 },
    .{ .lo = 0x0B62, .hi = 0x0B63, .cols = 0 },
    .{ .lo = 0x0B82, .hi = 0x0B82, .cols = 0 },
    .{ .lo = 0x0BC0, .hi = 0x0BC0, .cols = 0 },
    .{ .lo = 0x0BCD, .hi = 0x0BCD, .cols = 0 },
    .{ .lo = 0x0C00, .hi = 0x0C00, .cols = 0 },
    .{ .lo = 0x0C04, .hi = 0x0C04, .cols = 0 },
    .{ .lo = 0x0C3C, .hi = 0x0C3C, .cols = 0 },
    .{ .lo = 0x0C3E, .hi = 0x0C40, .cols = 0 },
    .{ .lo = 0x0C46, .hi = 0x0C56, .cols = 0 },
    .{ .lo = 0x0C62, .hi = 0x0C63, .cols = 0 },
    .{ .lo = 0x0C81, .hi = 0x0C81, .cols = 0 },
    .{ .lo = 0x0CBC, .hi = 0x0CBC, .cols = 0 },
    .{ .lo = 0x0CBF, .hi = 0x0CBF, .cols = 0 },
    .{ .lo = 0x0CC6, .hi = 0x0CC6, .cols = 0 },
    .{ .lo = 0x0CCC, .hi = 0x0CCD, .cols = 0 },
    .{ .lo = 0x0CE2, .hi = 0x0CE3, .cols = 0 },
    .{ .lo = 0x0D00, .hi = 0x0D01, .cols = 0 },
    .{ .lo = 0x0D3B, .hi = 0x0D3C, .cols = 0 },
    .{ .lo = 0x0D41, .hi = 0x0D44, .cols = 0 },
    .{ .lo = 0x0D4D, .hi = 0x0D4D, .cols = 0 },
    .{ .lo = 0x0D62, .hi = 0x0D63, .cols = 0 },
    .{ .lo = 0x0D81, .hi = 0x0D81, .cols = 0 },
    .{ .lo = 0x0DCA, .hi = 0x0DCA, .cols = 0 },
    .{ .lo = 0x0DD2, .hi = 0x0DD6, .cols = 0 },
    .{ .lo = 0x0E31, .hi = 0x0E31, .cols = 0 },
    .{ .lo = 0x0E34, .hi = 0x0E3A, .cols = 0 },
    .{ .lo = 0x0E47, .hi = 0x0E4E, .cols = 0 },
    .{ .lo = 0x0EB1, .hi = 0x0EB1, .cols = 0 },
    .{ .lo = 0x0EB4, .hi = 0x0EBC, .cols = 0 },
    .{ .lo = 0x0EC8, .hi = 0x0ECE, .cols = 0 },
    .{ .lo = 0x0F18, .hi = 0x0F19, .cols = 0 },
    .{ .lo = 0x0F35, .hi = 0x0F35, .cols = 0 },
    .{ .lo = 0x0F37, .hi = 0x0F37, .cols = 0 },
    .{ .lo = 0x0F39, .hi = 0x0F39, .cols = 0 },
    .{ .lo = 0x0F71, .hi = 0x0F7E, .cols = 0 },
    .{ .lo = 0x0F80, .hi = 0x0F84, .cols = 0 },
    .{ .lo = 0x0F86, .hi = 0x0F87, .cols = 0 },
    .{ .lo = 0x0F8D, .hi = 0x0FBC, .cols = 0 },
    .{ .lo = 0x0FC6, .hi = 0x0FC6, .cols = 0 },
    .{ .lo = 0x102D, .hi = 0x1030, .cols = 0 },
    .{ .lo = 0x1032, .hi = 0x1037, .cols = 0 },
    .{ .lo = 0x1039, .hi = 0x103A, .cols = 0 },
    .{ .lo = 0x103D, .hi = 0x103E, .cols = 0 },
    .{ .lo = 0x1058, .hi = 0x1059, .cols = 0 },
    .{ .lo = 0x105E, .hi = 0x1060, .cols = 0 },
    .{ .lo = 0x1071, .hi = 0x1074, .cols = 0 },
    .{ .lo = 0x1082, .hi = 0x1082, .cols = 0 },
    .{ .lo = 0x1085, .hi = 0x1086, .cols = 0 },
    .{ .lo = 0x108D, .hi = 0x108D, .cols = 0 },
    .{ .lo = 0x109D, .hi = 0x109D, .cols = 0 },
    .{ .lo = 0x1100, .hi = 0x115F, .cols = 2 },
    .{ .lo = 0x1160, .hi = 0x11FF, .cols = 0 },
    .{ .lo = 0x135D, .hi = 0x135F, .cols = 0 },
    .{ .lo = 0x1712, .hi = 0x1714, .cols = 0 },
    .{ .lo = 0x1732, .hi = 0x1733, .cols = 0 },
    .{ .lo = 0x1752, .hi = 0x1753, .cols = 0 },
    .{ .lo = 0x1772, .hi = 0x1773, .cols = 0 },
    .{ .lo = 0x17B4, .hi = 0x17B5, .cols = 0 },
    .{ .lo = 0x17B7, .hi = 0x17BD, .cols = 0 },
    .{ .lo = 0x17C6, .hi = 0x17C6, .cols = 0 },
    .{ .lo = 0x17C9, .hi = 0x17D3, .cols = 0 },
    .{ .lo = 0x17DD, .hi = 0x17DD, .cols = 0 },
    .{ .lo = 0x180B, .hi = 0x180F, .cols = 0 },
    .{ .lo = 0x1885, .hi = 0x1886, .cols = 0 },
    .{ .lo = 0x18A9, .hi = 0x18A9, .cols = 0 },
    .{ .lo = 0x1920, .hi = 0x1922, .cols = 0 },
    .{ .lo = 0x1927, .hi = 0x1928, .cols = 0 },
    .{ .lo = 0x1932, .hi = 0x1932, .cols = 0 },
    .{ .lo = 0x1939, .hi = 0x193B, .cols = 0 },
    .{ .lo = 0x1A17, .hi = 0x1A18, .cols = 0 },
    .{ .lo = 0x1A1B, .hi = 0x1A1B, .cols = 0 },
    .{ .lo = 0x1A56, .hi = 0x1A56, .cols = 0 },
    .{ .lo = 0x1A58, .hi = 0x1A60, .cols = 0 },
    .{ .lo = 0x1A62, .hi = 0x1A62, .cols = 0 },
    .{ .lo = 0x1A65, .hi = 0x1A6C, .cols = 0 },
    .{ .lo = 0x1A73, .hi = 0x1A7F, .cols = 0 },
    .{ .lo = 0x1AB0, .hi = 0x1B03, .cols = 0 },
    .{ .lo = 0x1B34, .hi = 0x1B34, .cols = 0 },
    .{ .lo = 0x1B36, .hi = 0x1B3A, .cols = 0 },
    .{ .lo = 0x1B3C, .hi = 0x1B3C, .cols = 0 },
    .{ .lo = 0x1B42, .hi = 0x1B42, .cols = 0 },
    .{ .lo = 0x1B6B, .hi = 0x1B73, .cols = 0 },
    .{ .lo = 0x1B80, .hi = 0x1B81, .cols = 0 },
    .{ .lo = 0x1BA2, .hi = 0x1BA5, .cols = 0 },
    .{ .lo = 0x1BA8, .hi = 0x1BA9, .cols = 0 },
    .{ .lo = 0x1BAB, .hi = 0x1BAD, .cols = 0 },
    .{ .lo = 0x1BE6, .hi = 0x1BE6, .cols = 0 },
    .{ .lo = 0x1BE8, .hi = 0x1BE9, .cols = 0 },
    .{ .lo = 0x1BED, .hi = 0x1BED, .cols = 0 },
    .{ .lo = 0x1BEF, .hi = 0x1BF1, .cols = 0 },
    .{ .lo = 0x1C2C, .hi = 0x1C33, .cols = 0 },
    .{ .lo = 0x1C36, .hi = 0x1C37, .cols = 0 },
    .{ .lo = 0x1CD0, .hi = 0x1CD2, .cols = 0 },
    .{ .lo = 0x1CD4, .hi = 0x1CE0, .cols = 0 },
    .{ .lo = 0x1CE2, .hi = 0x1CE8, .cols = 0 },
    .{ .lo = 0x1CED, .hi = 0x1CED, .cols = 0 },
    .{ .lo = 0x1CF4, .hi = 0x1CF4, .cols = 0 },
    .{ .lo = 0x1CF8, .hi = 0x1CF9, .cols = 0 },
    .{ .lo = 0x1DC0, .hi = 0x1DFF, .cols = 0 },
    .{ .lo = 0x200B, .hi = 0x200F, .cols = 0 },
    .{ .lo = 0x202A, .hi = 0x202E, .cols = 0 },
    .{ .lo = 0x2060, .hi = 0x206F, .cols = 0 },
    .{ .lo = 0x20D0, .hi = 0x20F0, .cols = 0 },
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
    .{ .lo = 0x2CEF, .hi = 0x2CF1, .cols = 0 },
    .{ .lo = 0x2D7F, .hi = 0x2D7F, .cols = 0 },
    .{ .lo = 0x2DE0, .hi = 0x2DFF, .cols = 0 },
    .{ .lo = 0x2E80, .hi = 0x3029, .cols = 2 },
    .{ .lo = 0x302A, .hi = 0x302D, .cols = 0 },
    .{ .lo = 0x302E, .hi = 0x303E, .cols = 2 },
    .{ .lo = 0x3041, .hi = 0x3096, .cols = 2 },
    .{ .lo = 0x3099, .hi = 0x309A, .cols = 0 },
    .{ .lo = 0x309B, .hi = 0x3163, .cols = 2 },
    .{ .lo = 0x3164, .hi = 0x3164, .cols = 0 },
    .{ .lo = 0x3165, .hi = 0x3247, .cols = 2 },
    .{ .lo = 0x3250, .hi = 0x4DBF, .cols = 2 },
    .{ .lo = 0x4E00, .hi = 0xA4C6, .cols = 2 },
    .{ .lo = 0xA66F, .hi = 0xA672, .cols = 0 },
    .{ .lo = 0xA674, .hi = 0xA67D, .cols = 0 },
    .{ .lo = 0xA69E, .hi = 0xA69F, .cols = 0 },
    .{ .lo = 0xA6F0, .hi = 0xA6F1, .cols = 0 },
    .{ .lo = 0xA802, .hi = 0xA802, .cols = 0 },
    .{ .lo = 0xA806, .hi = 0xA806, .cols = 0 },
    .{ .lo = 0xA80B, .hi = 0xA80B, .cols = 0 },
    .{ .lo = 0xA825, .hi = 0xA826, .cols = 0 },
    .{ .lo = 0xA82C, .hi = 0xA82C, .cols = 0 },
    .{ .lo = 0xA8C4, .hi = 0xA8C5, .cols = 0 },
    .{ .lo = 0xA8E0, .hi = 0xA8F1, .cols = 0 },
    .{ .lo = 0xA8FF, .hi = 0xA8FF, .cols = 0 },
    .{ .lo = 0xA926, .hi = 0xA92D, .cols = 0 },
    .{ .lo = 0xA947, .hi = 0xA951, .cols = 0 },
    .{ .lo = 0xA960, .hi = 0xA97C, .cols = 2 },
    .{ .lo = 0xA980, .hi = 0xA982, .cols = 0 },
    .{ .lo = 0xA9B3, .hi = 0xA9B3, .cols = 0 },
    .{ .lo = 0xA9B6, .hi = 0xA9B9, .cols = 0 },
    .{ .lo = 0xA9BC, .hi = 0xA9BD, .cols = 0 },
    .{ .lo = 0xA9E5, .hi = 0xA9E5, .cols = 0 },
    .{ .lo = 0xAA29, .hi = 0xAA2E, .cols = 0 },
    .{ .lo = 0xAA31, .hi = 0xAA32, .cols = 0 },
    .{ .lo = 0xAA35, .hi = 0xAA36, .cols = 0 },
    .{ .lo = 0xAA43, .hi = 0xAA43, .cols = 0 },
    .{ .lo = 0xAA4C, .hi = 0xAA4C, .cols = 0 },
    .{ .lo = 0xAA7C, .hi = 0xAA7C, .cols = 0 },
    .{ .lo = 0xAAB0, .hi = 0xAAB0, .cols = 0 },
    .{ .lo = 0xAAB2, .hi = 0xAAB4, .cols = 0 },
    .{ .lo = 0xAAB7, .hi = 0xAAB8, .cols = 0 },
    .{ .lo = 0xAABE, .hi = 0xAABF, .cols = 0 },
    .{ .lo = 0xAAC1, .hi = 0xAAC1, .cols = 0 },
    .{ .lo = 0xAAEC, .hi = 0xAAED, .cols = 0 },
    .{ .lo = 0xAAF6, .hi = 0xAAF6, .cols = 0 },
    .{ .lo = 0xABE5, .hi = 0xABE5, .cols = 0 },
    .{ .lo = 0xABE8, .hi = 0xABE8, .cols = 0 },
    .{ .lo = 0xABED, .hi = 0xABED, .cols = 0 },
    .{ .lo = 0xAC00, .hi = 0xD7A3, .cols = 2 },
    .{ .lo = 0xD7B0, .hi = 0xD7FF, .cols = 0 },
    .{ .lo = 0xF900, .hi = 0xFAFF, .cols = 2 },
    .{ .lo = 0xFB1E, .hi = 0xFB1E, .cols = 0 },
    .{ .lo = 0xFE00, .hi = 0xFE0F, .cols = 0 },
    .{ .lo = 0xFE10, .hi = 0xFE19, .cols = 2 },
    .{ .lo = 0xFE20, .hi = 0xFE2F, .cols = 0 },
    .{ .lo = 0xFE30, .hi = 0xFE6B, .cols = 2 },
    .{ .lo = 0xFEFF, .hi = 0xFEFF, .cols = 0 },
    .{ .lo = 0xFF01, .hi = 0xFF60, .cols = 2 },
    .{ .lo = 0xFFA0, .hi = 0xFFA0, .cols = 0 },
    .{ .lo = 0xFFE0, .hi = 0xFFE6, .cols = 2 },
    .{ .lo = 0xFFF0, .hi = 0xFFF8, .cols = 0 },
    .{ .lo = 0x101FD, .hi = 0x101FD, .cols = 0 },
    .{ .lo = 0x102E0, .hi = 0x102E0, .cols = 0 },
    .{ .lo = 0x10376, .hi = 0x1037A, .cols = 0 },
    .{ .lo = 0x10A01, .hi = 0x10A0F, .cols = 0 },
    .{ .lo = 0x10A38, .hi = 0x10A3F, .cols = 0 },
    .{ .lo = 0x10AE5, .hi = 0x10AE6, .cols = 0 },
    .{ .lo = 0x10D24, .hi = 0x10D27, .cols = 0 },
    .{ .lo = 0x10EAB, .hi = 0x10EAC, .cols = 0 },
    .{ .lo = 0x10EFD, .hi = 0x10EFF, .cols = 0 },
    .{ .lo = 0x10F46, .hi = 0x10F50, .cols = 0 },
    .{ .lo = 0x10F82, .hi = 0x10F85, .cols = 0 },
    .{ .lo = 0x11001, .hi = 0x11001, .cols = 0 },
    .{ .lo = 0x11038, .hi = 0x11046, .cols = 0 },
    .{ .lo = 0x11070, .hi = 0x11070, .cols = 0 },
    .{ .lo = 0x11073, .hi = 0x11074, .cols = 0 },
    .{ .lo = 0x1107F, .hi = 0x11081, .cols = 0 },
    .{ .lo = 0x110B3, .hi = 0x110B6, .cols = 0 },
    .{ .lo = 0x110B9, .hi = 0x110BA, .cols = 0 },
    .{ .lo = 0x110C2, .hi = 0x110C2, .cols = 0 },
    .{ .lo = 0x11100, .hi = 0x11102, .cols = 0 },
    .{ .lo = 0x11127, .hi = 0x1112B, .cols = 0 },
    .{ .lo = 0x1112D, .hi = 0x11134, .cols = 0 },
    .{ .lo = 0x11173, .hi = 0x11173, .cols = 0 },
    .{ .lo = 0x11180, .hi = 0x11181, .cols = 0 },
    .{ .lo = 0x111B6, .hi = 0x111BE, .cols = 0 },
    .{ .lo = 0x111C9, .hi = 0x111CC, .cols = 0 },
    .{ .lo = 0x111CF, .hi = 0x111CF, .cols = 0 },
    .{ .lo = 0x1122F, .hi = 0x11231, .cols = 0 },
    .{ .lo = 0x11234, .hi = 0x11234, .cols = 0 },
    .{ .lo = 0x11236, .hi = 0x11237, .cols = 0 },
    .{ .lo = 0x1123E, .hi = 0x1123E, .cols = 0 },
    .{ .lo = 0x11241, .hi = 0x11241, .cols = 0 },
    .{ .lo = 0x112DF, .hi = 0x112DF, .cols = 0 },
    .{ .lo = 0x112E3, .hi = 0x112EA, .cols = 0 },
    .{ .lo = 0x11300, .hi = 0x11301, .cols = 0 },
    .{ .lo = 0x1133B, .hi = 0x1133C, .cols = 0 },
    .{ .lo = 0x11340, .hi = 0x11340, .cols = 0 },
    .{ .lo = 0x11366, .hi = 0x11374, .cols = 0 },
    .{ .lo = 0x11438, .hi = 0x1143F, .cols = 0 },
    .{ .lo = 0x11442, .hi = 0x11444, .cols = 0 },
    .{ .lo = 0x11446, .hi = 0x11446, .cols = 0 },
    .{ .lo = 0x1145E, .hi = 0x1145E, .cols = 0 },
    .{ .lo = 0x114B3, .hi = 0x114B8, .cols = 0 },
    .{ .lo = 0x114BA, .hi = 0x114BA, .cols = 0 },
    .{ .lo = 0x114BF, .hi = 0x114C0, .cols = 0 },
    .{ .lo = 0x114C2, .hi = 0x114C3, .cols = 0 },
    .{ .lo = 0x115B2, .hi = 0x115B5, .cols = 0 },
    .{ .lo = 0x115BC, .hi = 0x115BD, .cols = 0 },
    .{ .lo = 0x115BF, .hi = 0x115C0, .cols = 0 },
    .{ .lo = 0x115DC, .hi = 0x115DD, .cols = 0 },
    .{ .lo = 0x11633, .hi = 0x1163A, .cols = 0 },
    .{ .lo = 0x1163D, .hi = 0x1163D, .cols = 0 },
    .{ .lo = 0x1163F, .hi = 0x11640, .cols = 0 },
    .{ .lo = 0x116AB, .hi = 0x116AB, .cols = 0 },
    .{ .lo = 0x116AD, .hi = 0x116AD, .cols = 0 },
    .{ .lo = 0x116B0, .hi = 0x116B5, .cols = 0 },
    .{ .lo = 0x116B7, .hi = 0x116B7, .cols = 0 },
    .{ .lo = 0x1171D, .hi = 0x1171F, .cols = 0 },
    .{ .lo = 0x11722, .hi = 0x11725, .cols = 0 },
    .{ .lo = 0x11727, .hi = 0x1172B, .cols = 0 },
    .{ .lo = 0x1182F, .hi = 0x11837, .cols = 0 },
    .{ .lo = 0x11839, .hi = 0x1183A, .cols = 0 },
    .{ .lo = 0x1193B, .hi = 0x1193C, .cols = 0 },
    .{ .lo = 0x1193E, .hi = 0x1193E, .cols = 0 },
    .{ .lo = 0x11943, .hi = 0x11943, .cols = 0 },
    .{ .lo = 0x119D4, .hi = 0x119DB, .cols = 0 },
    .{ .lo = 0x119E0, .hi = 0x119E0, .cols = 0 },
    .{ .lo = 0x11A01, .hi = 0x11A0A, .cols = 0 },
    .{ .lo = 0x11A33, .hi = 0x11A38, .cols = 0 },
    .{ .lo = 0x11A3B, .hi = 0x11A3E, .cols = 0 },
    .{ .lo = 0x11A47, .hi = 0x11A47, .cols = 0 },
    .{ .lo = 0x11A51, .hi = 0x11A56, .cols = 0 },
    .{ .lo = 0x11A59, .hi = 0x11A5B, .cols = 0 },
    .{ .lo = 0x11A8A, .hi = 0x11A96, .cols = 0 },
    .{ .lo = 0x11A98, .hi = 0x11A99, .cols = 0 },
    .{ .lo = 0x11C30, .hi = 0x11C3D, .cols = 0 },
    .{ .lo = 0x11C3F, .hi = 0x11C3F, .cols = 0 },
    .{ .lo = 0x11C92, .hi = 0x11CA7, .cols = 0 },
    .{ .lo = 0x11CAA, .hi = 0x11CB0, .cols = 0 },
    .{ .lo = 0x11CB2, .hi = 0x11CB3, .cols = 0 },
    .{ .lo = 0x11CB5, .hi = 0x11CB6, .cols = 0 },
    .{ .lo = 0x11D31, .hi = 0x11D45, .cols = 0 },
    .{ .lo = 0x11D47, .hi = 0x11D47, .cols = 0 },
    .{ .lo = 0x11D90, .hi = 0x11D91, .cols = 0 },
    .{ .lo = 0x11D95, .hi = 0x11D95, .cols = 0 },
    .{ .lo = 0x11D97, .hi = 0x11D97, .cols = 0 },
    .{ .lo = 0x11EF3, .hi = 0x11EF4, .cols = 0 },
    .{ .lo = 0x11F00, .hi = 0x11F01, .cols = 0 },
    .{ .lo = 0x11F36, .hi = 0x11F3A, .cols = 0 },
    .{ .lo = 0x11F40, .hi = 0x11F40, .cols = 0 },
    .{ .lo = 0x11F42, .hi = 0x11F42, .cols = 0 },
    .{ .lo = 0x13440, .hi = 0x13440, .cols = 0 },
    .{ .lo = 0x13447, .hi = 0x13455, .cols = 0 },
    .{ .lo = 0x16AF0, .hi = 0x16AF4, .cols = 0 },
    .{ .lo = 0x16B30, .hi = 0x16B36, .cols = 0 },
    .{ .lo = 0x16F4F, .hi = 0x16F4F, .cols = 0 },
    .{ .lo = 0x16F8F, .hi = 0x16F92, .cols = 0 },
    .{ .lo = 0x16FE0, .hi = 0x16FE3, .cols = 2 },
    .{ .lo = 0x16FE4, .hi = 0x16FE4, .cols = 0 },
    .{ .lo = 0x16FF0, .hi = 0x1B2FB, .cols = 2 },
    .{ .lo = 0x1BC9D, .hi = 0x1BC9E, .cols = 0 },
    .{ .lo = 0x1BCA0, .hi = 0x1CF46, .cols = 0 },
    .{ .lo = 0x1D167, .hi = 0x1D169, .cols = 0 },
    .{ .lo = 0x1D173, .hi = 0x1D182, .cols = 0 },
    .{ .lo = 0x1D185, .hi = 0x1D18B, .cols = 0 },
    .{ .lo = 0x1D1AA, .hi = 0x1D1AD, .cols = 0 },
    .{ .lo = 0x1D242, .hi = 0x1D244, .cols = 0 },
    .{ .lo = 0x1DA00, .hi = 0x1DA36, .cols = 0 },
    .{ .lo = 0x1DA3B, .hi = 0x1DA6C, .cols = 0 },
    .{ .lo = 0x1DA75, .hi = 0x1DA75, .cols = 0 },
    .{ .lo = 0x1DA84, .hi = 0x1DA84, .cols = 0 },
    .{ .lo = 0x1DA9B, .hi = 0x1DAAF, .cols = 0 },
    .{ .lo = 0x1E000, .hi = 0x1E02A, .cols = 0 },
    .{ .lo = 0x1E08F, .hi = 0x1E08F, .cols = 0 },
    .{ .lo = 0x1E130, .hi = 0x1E136, .cols = 0 },
    .{ .lo = 0x1E2AE, .hi = 0x1E2AE, .cols = 0 },
    .{ .lo = 0x1E2EC, .hi = 0x1E2EF, .cols = 0 },
    .{ .lo = 0x1E4EC, .hi = 0x1E4EF, .cols = 0 },
    .{ .lo = 0x1E8D0, .hi = 0x1E8D6, .cols = 0 },
    .{ .lo = 0x1E944, .hi = 0x1E94A, .cols = 0 },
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
    .{ .lo = 0xE0000, .hi = 0xE0FFF, .cols = 0 },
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

/// How many bytes at the start of `s` take a column each, found sixteen at a time:
/// all of them when `s` is ASCII, else those before the ASCII byte just ahead of
/// its first byte past 0x7F, as a variation selector 16 there widens that one. A
/// walk resuming there has nothing joined, as no ZWJ comes before it.
fn asciiRun(s: []const u8) usize {
    const n = 16;
    const V = @Vector(n, u8);
    var i: usize = 0;
    while (i + n <= s.len) : (i += n) {
        const v: V = s[i..][0..n].*;
        const high: u16 = @bitCast(v >= @as(V, @splat(0x80)));
        if (high != 0) return (i + @ctz(high)) -| 1;
    }
    while (i < s.len) : (i += 1) {
        if (s[i] >= 0x80) return i -| 1;
    }
    return s.len;
}

/// The columns `s` takes.
pub noinline fn width(s: []const u8) usize {
    const p = asciiRun(s);
    var it = Iter{ .s = s, .i = p };
    var n: usize = p;
    while (it.next()) |c| n += c.cols;
    return n;
}

pub const Fit = struct { end: usize, cols: usize };

/// Where to end `s` so that it takes at most `room` columns, never splitting a
/// character, a wide one included, and keeping the marks that follow the last
/// character kept; `cols` is what the kept part takes.
pub noinline fn fit(s: []const u8, room: usize) Fit {
    const p = asciiRun(s);
    if (room < p) return .{ .end = room, .cols = room };
    var it = Iter{ .s = s, .i = p };
    var cols: usize = p;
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

test "width and fit skip an ASCII run sixteen bytes at a time and answer as walking every character does" {
    const Walk = struct {
        fn width(s: []const u8) usize {
            var it = Iter{ .s = s };
            var n: usize = 0;
            while (it.next()) |c| n += c.cols;
            return n;
        }
        fn fit(s: []const u8, room: usize) Fit {
            var it = Iter{ .s = s };
            var cols: usize = 0;
            while (it.next()) |c| {
                if (cols + c.cols > room) return .{ .end = c.start, .cols = cols };
                cols += c.cols;
            }
            return .{ .end = s.len, .cols = cols };
        }
    };
    const ascii = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    const tails = [_][]const u8{ "", "\u{FE0F}", "\u{FE0F}\u{20E3}x", "\u{0301}", "東京", "\u{200D}😀", "\xff", "\x80a", "é", "\u{2764}\u{FE0F}b" };
    var buf: [128]u8 = undefined;
    for ([_]usize{ 0, 1, 2, 15, 16, 17, 31, 32, 33, 47, 62 }) |k| for (tails) |t| {
        @memcpy(buf[0..k], ascii[0..k]);
        @memcpy(buf[k..][0..t.len], t);
        const s = buf[0 .. k + t.len];
        const w = width(s);
        try std.testing.expectEqual(Walk.width(s), w);
        for (0..w + 2) |room| try std.testing.expectEqual(Walk.fit(s, room), fit(s, room));
    };
    try std.testing.expectEqual(@as(usize, 18), width("abcdefghijklmnop1\u{FE0F}"));
    try std.testing.expectEqual(Fit{ .end = 16, .cols = 16 }, fit("abcdefghijklmnop1\u{FE0F}", 17));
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

test "every script's nonspacing marks, the default-ignorable characters and Hangul medial and final jamo take none, as glibc's wcswidth gives them" {
    const cases = [_]struct { usize, []const u8 }{
        .{ 1, "\u{0E17}\u{0E35}\u{0E48}" },
        .{ 7, "ภาษาไทย" },
        .{ 4, "\u{05E9}\u{05B8}\u{05C1}\u{05DC}\u{05D5}\u{05B9}\u{05DD}" },
        .{ 5, "\u{0645}\u{064E}\u{0631}\u{0652}\u{062D}\u{064E}\u{0628}\u{064B}\u{0627}" },
        .{ 1, "\u{0915}\u{0941}" },
        .{ 4, "\u{0939}\u{093F}\u{0902}\u{0926}\u{0940}" },
        .{ 2, "a\u{200B}b" },
        .{ 2, "a\u{200C}b" },
        .{ 2, "a\u{2060}b" },
        .{ 2, "a\u{200E}b" },
        .{ 1, "\u{FEFF}x" },
        .{ 2, "\u{1112}\u{1161}\u{11AB}" },
        .{ 6, "\u{1112}\u{1161}\u{11AB}\u{1100}\u{116E}\u{11A8}\u{110B}\u{1165}" },
        .{ 2, "\u{1100}\u{D7B0}" },
        .{ 5, "co\u{00AD}op" },
        .{ 1, "\u{0600}" },
        .{ 2, "\u{1F3F4}\u{E0067}\u{E0062}\u{E0073}\u{E0063}\u{E0074}\u{E007F}" },
        .{ 2, "\u{845B}\u{E0100}" },
    };
    for (cases) |c| try std.testing.expectEqual(c[0], width(c[1]));
    const f = fit("\u{0E17}\u{0E35}\u{0E48}x", 1);
    try std.testing.expectEqualStrings("\u{0E17}\u{0E35}\u{0E48}", "\u{0E17}\u{0E35}\u{0E48}x"[0..f.end]);
    try std.testing.expectEqual(@as(usize, 1), f.cols);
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
