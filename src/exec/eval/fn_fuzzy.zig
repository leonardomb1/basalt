//! Text similarity: `levenshtein` and `damerau_levenshtein` count the edits from one
//! text to the other, `jaro_similarity` and `jaro_winkler_similarity` score the
//! characters the two share within reach of each other, `trigram_similarity`
//! compares their sets of three-character runs as PostgreSQL's pg_trgm does, and
//! `soundex` codes a name by its sound as PostgreSQL's fuzzystrmatch does. All of
//! them run here, never in a source.
//!
//! A character is a Unicode code point, a byte that starts no valid UTF-8 sequence
//! one of its own (as the regex matcher counts them). DuckDB's `levenshtein`,
//! `damerau_levenshtein` and jaro functions count bytes, so the two agree on ASCII
//! text and differ on an accented letter, one edit here and two there. Two ASCII
//! texts are compared as their bytes; any other pair is decoded to code points
//! first.
//!
//! The working memory (the decoded texts, a few rows of a distance table, the match
//! flags, the trigram sets) is a stack buffer when it fits, else the call's scratch
//! buffer, which a kernel reuses from row to row, so a batch allocates only while it
//! warms that buffer. The distances and the jaro scores take time in the product of
//! the two lengths, so a pair past `max_cells` fails rather than run for minutes.

const std = @import("std");
const utf8 = @import("../../base/utf8.zig");
const Cx = @import("scalar.zig").Cx;
const EvalError = @import("../eval.zig").EvalError;
const caseMap = @import("strings.zig").caseMap;
const charCount = @import("strings.zig").charCount;
const charWidth = @import("strings.zig").charWidth;
const failWith = @import("support.zig").failWith;
const isWordChar = @import("strings.zig").isWordChar;

/// The most character pairs one comparison may weigh, the product of the two
/// lengths: two texts of 10,000 characters, a few tenths of a second.
pub const max_cells: u64 = 100_000_000;

const stack_bytes = 8 * 1024;

/// The number a byte that starts no valid UTF-8 sequence is decoded to, past the
/// code points, so it equals only the same byte.
const invalid_base: u21 = 0x110000;

pub const Levenshtein = Pair(Edits);
pub const DamerauLevenshtein = Pair(Swaps);
pub const Jaro = Pair(JaroScore);
pub const JaroWinkler = Pair(WinklerScore);
pub const Trigram = Pair(TrigramScore);

const Edits = struct {
    pub const name = "levenshtein";
    pub const Result = i64;
    pub const bounded = true;

    pub fn work(m: usize, n: usize) usize {
        return 4 * (@min(m, n) + 1);
    }

    /// The common prefix and suffix cost nothing and are dropped first; a shorter
    /// text of up to 64 characters is then one machine word (`myers`), a longer one
    /// a row of the table.
    pub fn run(comptime T: type, a0: []const T, b0: []const T, al: std.mem.Allocator) !i64 {
        var a, var b = longerFirst(T, a0, b0);
        const head = std.mem.indexOfDiff(T, a, b) orelse return 0;
        a = a[head..];
        b = b[head..];
        var tail: usize = 0;
        while (tail < b.len and a[a.len - 1 - tail] == b[b.len - 1 - tail]) tail += 1;
        a = a[0 .. a.len - tail];
        b = b[0 .. b.len - tail];
        if (b.len == 0) return @intCast(a.len);
        if (b.len <= 64) return myers(T, a, b);
        const row = try al.alloc(u32, b.len + 1);
        for (row, 0..) |*r, j| r.* = @intCast(j);
        for (a, 1..) |ca, i| {
            var diag = row[0];
            row[0] = @intCast(i);
            for (b, 1..) |cb, j| {
                const up = row[j];
                row[j] = @min(@min(up, row[j - 1]) + 1, diag + @intFromBool(ca != cb));
                diag = up;
            }
        }
        return row[b.len];
    }
};

/// The edit distance by bit-parallel columns (Myers, as Hyyrö gives it for whole
/// texts): bit `i` of `pv`/`mv` says the distance to `p[0..i+1]` rose or fell by one
/// from the row above, so a column of `t` costs a dozen word operations. `p` is
/// 1 to 64 characters; bits past its length carry upward only and never reach the
/// last one. Where in `p` each character stands is a table for ASCII and a short
/// list for the rest, which a text holds few of (`ç`, `ã`, `é`).
fn myers(comptime T: type, t: []const T, p: []const T) i64 {
    var peq: [128]u64 = @splat(0);
    var wide: [64]T = undefined;
    var wide_eq: [64]u64 = undefined;
    var nwide: usize = 0;
    for (p, 0..) |c, i| {
        const bit = @as(u64, 1) << @intCast(i);
        if (c < 128) {
            peq[c] |= bit;
        } else {
            const k = std.mem.indexOfScalar(T, wide[0..nwide], c) orelse blk: {
                wide[nwide] = c;
                wide_eq[nwide] = 0;
                nwide += 1;
                break :blk nwide - 1;
            };
            wide_eq[k] |= bit;
        }
    }
    const last = @as(u64, 1) << @intCast(p.len - 1);
    var pv: u64 = std.math.maxInt(u64);
    var mv: u64 = 0;
    var score: i64 = @intCast(p.len);
    for (t) |c| {
        const eq = if (c < 128) peq[c] else if (std.mem.indexOfScalar(T, wide[0..nwide], c)) |k| wide_eq[k] else 0;
        const xv = eq | mv;
        const xh = (((eq & pv) +% pv) ^ pv) | eq;
        var ph = mv | ~(xh | pv);
        var mh = pv & xh;
        score += @as(i64, @intFromBool(ph & last != 0)) - @intFromBool(mh & last != 0);
        ph = (ph << 1) | 1;
        mh <<= 1;
        pv = mh | ~(xv | ph);
        mv = ph & xv;
    }
    return score;
}

/// DuckDB's `damerau_levenshtein`: the unrestricted distance (Lowrance and Wagner),
/// where a swapped pair may have other edits between its letters, so `ca` to `abc`
/// is 2 (`ca`, `ac`, `abc`) where the restricted count is 3.
const Swaps = struct {
    pub const name = "damerau_levenshtein";
    pub const Result = i64;
    pub const bounded = true;

    pub fn work(m: usize, n: usize) usize {
        return 4 * 5 * (@min(m, n) + 1);
    }

    /// The table over the shorter text's columns, a row at a time. A transposition
    /// from row `k` and column `l` (the last earlier ones holding the letters swapped)
    /// costs `d[k-1][l-1] + (i-k) + (j-l) - 1`, and a plain path between the same
    /// cells costs at most the larger gap, so it can win only when `k` is the row
    /// above or `l` the column before: the first reads two rows back, the second the
    /// value `t[j]` kept for column `j` when its letter last matched (`at[j]` the row),
    /// so five rows of memory hold the whole table.
    pub fn run(comptime T: type, a0: []const T, b0: []const T, al: std.mem.Allocator) !i64 {
        const a, const b = longerFirst(T, a0, b0);
        if (b.len == 0) return @intCast(a.len);
        const w = b.len + 1;
        const mem = try al.alloc(u32, 5 * w);
        var r2 = mem[0..w];
        var r1 = mem[w .. 2 * w];
        var r0 = mem[2 * w .. 3 * w];
        const at = mem[3 * w .. 4 * w];
        const t = mem[4 * w .. 5 * w];
        @memset(at, 0);
        for (r1, 0..) |*x, j| x.* = @intCast(j);
        for (a, 1..) |ca, i| {
            r0[0] = @intCast(i);
            var l: usize = 0;
            for (b, 1..) |cb, j| {
                const k: usize = at[j];
                const same = ca == cb;
                var v = @min(@min(r1[j], r0[j - 1]) + 1, r1[j - 1] + @intFromBool(!same));
                if (k > 0 and l > 0) {
                    if (k == i - 1) {
                        v = @min(v, r2[l - 1] + @as(u32, @intCast(j - l)));
                    } else if (l == j - 1) {
                        v = @min(v, t[j] + @as(u32, @intCast(i - k)));
                    }
                }
                if (same) {
                    l = j;
                    at[j] = @intCast(i);
                    t[j] = if (j >= 2) r1[j - 2] else 0;
                }
                r0[j] = v;
            }
            const spare = r2;
            r2 = r1;
            r1 = r0;
            r0 = spare;
        }
        return r1[b.len];
    }
};

const JaroScore = struct {
    pub const name = "jaro_similarity";
    pub const Result = f64;
    pub const bounded = true;

    pub fn work(m: usize, n: usize) usize {
        return m + n;
    }

    pub fn run(comptime T: type, a: []const T, b: []const T, al: std.mem.Allocator) !f64 {
        return jaro(T, a, b, al);
    }
};

/// The jaro score plus a tenth of what it lacks of 1 for each of the first four
/// characters the texts share, when it is above 0.7 (DuckDB's rule; at or under it
/// the score is the jaro one), added in one fused multiply-add as DuckDB's build
/// adds it, so the two agree to the last bit.
const WinklerScore = struct {
    pub const name = "jaro_winkler_similarity";
    pub const Result = f64;
    pub const bounded = true;

    pub fn work(m: usize, n: usize) usize {
        return m + n;
    }

    pub fn run(comptime T: type, a: []const T, b: []const T, al: std.mem.Allocator) !f64 {
        var sim = try jaro(T, a, b, al);
        if (sim > 0.7) {
            const most = @min(a.len, b.len, 4);
            const prefix = std.mem.indexOfDiff(T, a[0..most], b[0..most]) orelse most;
            sim = @mulAdd(f64, @as(f64, @floatFromInt(prefix)) * 0.1, 1.0 - sim, sim);
        }
        return sim;
    }
};

/// The jaro score as DuckDB's (rapidfuzz's) computes it: each character of `b`, in
/// order, matches the first unmatched equal one of `a` at most half the longer
/// length less one away; a matched pair out of order is half a transposition,
/// rounded down; the score is the mean of the share of `a` matched, the share of
/// `b` matched and the share of matches in order. An empty text scores 0, even
/// against another. An `a` of up to 256 characters is matched by bit masks
/// (`jaroBits`), a longer one by scanning (`jaroScan`); both find the same matches.
fn jaro(comptime T: type, a: []const T, b: []const T, al: std.mem.Allocator) !f64 {
    if (a.len == 0 or b.len == 0) return 0;
    if (a.len <= 64) return jaroBits(T, 1, a, b);
    if (a.len <= 128) return jaroBits(T, 2, a, b);
    if (a.len <= 256) return jaroBits(T, 4, a, b);
    return jaroScan(T, a, b, al);
}

/// `jaroScan`'s matches found a word of positions at a time: bit `i` of a
/// character's mask says `a[i]` is that character, so the match of `b[j]` is the
/// lowest bit of its mask, less the matched positions, inside the window around
/// `j`. The window only moves right and ends at `a`'s end, so once it starts past
/// that end no later character of `b` matches. The transpositions pair the matched
/// positions of `a`, in order, with the matched characters of `b`, as the scan does.
fn jaroBits(comptime T: type, comptime W: usize, a: []const T, b: []const T) f64 {
    var pm: Masks(T, W) = undefined;
    pm.init(a);
    const reach = @max(@max(a.len, b.len) / 2, 1) - 1;
    var fa: [W]u64 = @splat(0);
    var mb: [64 * W]T = undefined;
    var m: usize = 0;
    for (b, 0..) |cb, j| {
        const lo = j -| reach;
        const hi = @min(j + reach + 1, a.len);
        if (lo >= hi) break;
        const eq = pm.of(cb);
        found: inline for (0..W) |w| {
            const cand = eq[w] & ~fa[w] & span(lo, hi, w);
            if (cand != 0) {
                fa[w] |= cand & (~cand +% 1);
                mb[m] = cb;
                m += 1;
                break :found;
            }
        }
    }
    if (m == 0) return 0;
    var swapped: usize = 0;
    var k: usize = 0;
    inline for (0..W) |w| {
        var bits = fa[w];
        while (bits != 0) : (bits &= bits - 1) {
            swapped += @intFromBool(a[64 * w + @ctz(bits)] != mb[k]);
            k += 1;
        }
    }
    return jaroOf(m, a.len, b.len, swapped);
}

/// The bits of positions `[lo, hi)` that fall in word `w`.
inline fn span(lo: usize, hi: usize, comptime w: usize) u64 {
    const l = std.math.clamp(lo, 64 * w, 64 * w + 64) - 64 * w;
    const h = std.math.clamp(hi, 64 * w, 64 * w + 64) - 64 * w;
    if (h <= l) return 0;
    return (~@as(u64, 0) >> @intCast(64 - (h - l))) << @intCast(l);
}

/// Where each character of a text of up to `64 * W` stands, a bit a position: an
/// ASCII character's mask from a table, any other's from a list of the text's own.
fn Masks(comptime T: type, comptime W: usize) type {
    return struct {
        ascii: [128][W]u64,
        wide: [64 * W]T,
        wide_eq: [64 * W][W]u64,
        nwide: usize,

        fn init(self: *@This(), s: []const T) void {
            @memset(&self.ascii, @splat(0));
            self.nwide = 0;
            for (s, 0..) |c, i| {
                const bit = @as(u64, 1) << @intCast(i % 64);
                if (c < 128) {
                    self.ascii[c][i / 64] |= bit;
                    continue;
                }
                const k = std.mem.indexOfScalar(T, self.wide[0..self.nwide], c) orelse blk: {
                    self.wide[self.nwide] = c;
                    self.wide_eq[self.nwide] = @splat(0);
                    self.nwide += 1;
                    break :blk self.nwide - 1;
                };
                self.wide_eq[k][i / 64] |= bit;
            }
        }

        inline fn of(self: *const @This(), c: T) [W]u64 {
            if (c < 128) return self.ascii[c];
            const k = std.mem.indexOfScalar(T, self.wide[0..self.nwide], c) orelse return @splat(0);
            return self.wide_eq[k];
        }
    };
}

/// The jaro score of `m` matches, `swapped` of them out of order, between texts of
/// `la` and `lb` characters.
fn jaroOf(m: usize, la: usize, lb: usize, swapped: usize) f64 {
    const mf: f64 = @floatFromInt(m);
    var sim = mf / @as(f64, @floatFromInt(la));
    sim += mf / @as(f64, @floatFromInt(lb));
    sim += (mf - @as(f64, @floatFromInt(swapped / 2))) / mf;
    return sim / 3.0;
}

/// The matches found by scanning each window of `a` for the first unmatched equal
/// character, with a flag a character of each text.
fn jaroScan(comptime T: type, a: []const T, b: []const T, al: std.mem.Allocator) !f64 {
    if (a.len == 0 or b.len == 0) return 0;
    const reach = @max(@max(a.len, b.len) / 2, 1) - 1;
    const fa = try al.alloc(bool, a.len);
    const fb = try al.alloc(bool, b.len);
    @memset(fa, false);
    @memset(fb, false);
    var m: usize = 0;
    for (b, fb, 0..) |cb, *f, j| {
        const hi = @min(j + reach + 1, a.len);
        var i = j -| reach;
        while (i < hi) : (i += 1) {
            if (!fa[i] and a[i] == cb) {
                fa[i] = true;
                f.* = true;
                m += 1;
                break;
            }
        }
    }
    if (m == 0) return 0;
    var swapped: usize = 0;
    var i: usize = 0;
    for (b, fb) |cb, f| if (f) {
        while (!fa[i]) i += 1;
        swapped += @intFromBool(a[i] != cb);
        i += 1;
    };
    return jaroOf(m, a.len, b.len, swapped);
}

/// pg_trgm's `similarity`: the trigrams both texts hold over those either holds, 0
/// when either holds none. It is computed exactly, where PostgreSQL answers a REAL
/// (the same ratio to about 7 digits).
const TrigramScore = struct {
    pub const name = "trigram_similarity";
    pub const Result = f64;
    pub const bounded = false;

    pub fn work(m: usize, n: usize) usize {
        return 8 * 2 * (m + n);
    }

    pub fn run(comptime T: type, a: []const T, b: []const T, al: std.mem.Allocator) !f64 {
        const ta = trigrams(T, a, try al.alloc(u64, 2 * a.len));
        const tb = trigrams(T, b, try al.alloc(u64, 2 * b.len));
        if (ta.len == 0 or tb.len == 0) return 0;
        var common: usize = 0;
        var i: usize = 0;
        var j: usize = 0;
        while (i < ta.len and j < tb.len) {
            if (ta[i] == tb[j]) common += 1;
            const x = ta[i];
            i += @intFromBool(x <= tb[j]);
            j += @intFromBool(tb[j] <= x);
        }
        return @as(f64, @floatFromInt(common)) / @as(f64, @floatFromInt(ta.len + tb.len - common));
    }
};

/// The distinct trigrams of `s` as pg_trgm's `show_trgm` makes them, sorted: each
/// run of letters and digits (as `initcap` reads them) lowercased and padded with
/// two spaces before and one after, every three consecutive characters packed in
/// one word. `out` holds two per character, as a word of `n` makes `n + 1`.
fn trigrams(comptime T: type, s: []const T, out: []u64) []u64 {
    var n: usize = 0;
    var i: usize = 0;
    while (i < s.len) {
        if (!wordChar(T, s[i])) {
            i += 1;
            continue;
        }
        var x: u64 = ' ';
        var y: u64 = ' ';
        while (i < s.len and wordChar(T, s[i])) : (i += 1) {
            const z: u64 = lower(T, s[i]);
            out[n] = x << 42 | y << 21 | z;
            n += 1;
            x = y;
            y = z;
        }
        out[n] = x << 42 | y << 21 | ' ';
        n += 1;
    }
    const all = out[0..n];
    std.sort.pdq(u64, all, {}, comptime std.sort.asc(u64));
    var k: usize = 0;
    for (all, 0..) |g, at| {
        if (at > 0 and g == all[k - 1]) continue;
        all[k] = g;
        k += 1;
    }
    return all[0..k];
}

fn wordChar(comptime T: type, c: T) bool {
    if (T == u8) return std.ascii.isAlphanumeric(c);
    return c < invalid_base and isWordChar(c, if (c < 0x80) 1 else 2);
}

fn lower(comptime T: type, c: T) u21 {
    if (T == u8) return std.ascii.toLower(c);
    return caseMap(c, false);
}

/// PostgreSQL's `soundex`: the first ASCII letter, upper case, then the digits of
/// the letters after it (`bfpv` 1, `cgjkqsxz` 2, `dt` 3, `l` 4, `mn` 5, `r` 6, the
/// vowels and `hwy` none) to three, zeros after; a letter whose digit is the one
/// of the character just before it is not coded again. That character may be any:
/// `h` and `w` separate two letters of one digit as a vowel does (`Ashcraft` is
/// `A226`, where the census rule gives `A261`), and so does a space, a hyphen or a
/// letter outside A–Z, which is never coded (`unaccent` first keeps `É` an `E`).
/// A text with no ASCII letter is `''`.
pub const Soundex = struct {
    pub const args = .{.str};
    pub const signature = "(s)";

    pub fn apply(cx: Cx, s: []const u8) EvalError![]const u8 {
        var i: usize = 0;
        while (i < s.len and !std.ascii.isAlphabetic(s[i])) i += 1;
        if (i == s.len) return "";
        const o = try cx.extend(4);
        o[0] = std.ascii.toUpper(s[i]);
        var k: usize = 1;
        var prev = code(s[i]);
        i += 1;
        while (i < s.len and k < 4) : (i += 1) {
            const c = code(s[i]);
            if (std.ascii.isAlphabetic(s[i]) and c != prev and c != '0') {
                o[k] = c;
                k += 1;
            }
            prev = c;
        }
        @memset(o[k..], '0');
        return cx.written();
    }

    /// A letter's digit, any other byte itself, as PostgreSQL compares them.
    fn code(b: u8) u8 {
        if (!std.ascii.isAlphabetic(b)) return b;
        return "01230120022455012623010202"[std.ascii.toUpper(b) - 'A'];
    }
};

/// A measure of two texts as the scalar factory takes it: `M.run(T, a, b, al)` over
/// their characters, `al` holding the `M.work(m, n)` bytes it asks of lengths `m`
/// and `n`, and the pair refused past `max_cells` when `M.bounded`.
fn Pair(comptime M: type) type {
    return struct {
        pub const args = .{ .str, .str };
        pub const signature = "(a, b)";

        pub fn apply(cx: Cx, a: []const u8, b: []const u8) EvalError!M.Result {
            var stack: [stack_bytes]u8 align(16) = undefined;
            const slack = 64;
            if (utf8.ascii(a) and utf8.ascii(b)) {
                if (M.bounded) try guard(M.name, a.len, b.len);
                var fba = std.heap.FixedBufferAllocator.init(try workspace(cx, &stack, M.work(a.len, b.len) + slack));
                return M.run(u8, a, b, fba.allocator());
            }
            const m = charCount(a);
            const n = charCount(b);
            if (M.bounded) try guard(M.name, m, n);
            var fba = std.heap.FixedBufferAllocator.init(try workspace(cx, &stack, 4 * (m + n) + M.work(m, n) + slack));
            const al = fba.allocator();
            return M.run(u21, decode(a, try al.alloc(u21, m)), decode(b, try al.alloc(u21, n)), al);
        }
    };
}

fn guard(comptime name: []const u8, m: usize, n: usize) EvalError!void {
    if (@as(u64, m) * n <= max_cells) return;
    return failWith(error.CastFailed, name ++ ": texts of {d} and {d} characters pass the {d} character pairs one comparison may weigh (its time grows with the product); compare a part, as left(s, 1000)", .{ m, n, max_cells });
}

/// `n` bytes of working memory for one row: the stack buffer when they fit, else
/// the call's scratch, which a kernel reuses from row to row.
fn workspace(cx: Cx, stack: []u8, n: usize) EvalError![]u8 {
    if (n <= stack.len) return stack[0..n];
    const at = cx.buf.items.len;
    try cx.buf.resize(at + n);
    return cx.buf.items[at..];
}

/// The characters of `s`, as many as `out` holds.
fn decode(s: []const u8, out: []u21) []u21 {
    var i: usize = 0;
    for (out) |*c| {
        const w = charWidth(s, i);
        c.* = if (w > 1) std.unicode.utf8Decode(s[i..][0..w]) catch unreachable else if (s[i] < 0x80) s[i] else invalid_base + s[i];
        i += w;
    }
    return out;
}

/// The two texts, the longer first.
fn longerFirst(comptime T: type, a: []const T, b: []const T) struct { []const T, []const T } {
    return if (a.len >= b.len) .{ a, b } else .{ b, a };
}

const testing_util = @import("testing_util.zig");

test "levenshtein and damerau_levenshtein: edits by character, an accented letter one, a swap one or two" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]struct { []const u8, i64 }{
        .{ "levenshtein('kitten', 'sitting')", 3 },
        .{ "levenshtein('', '')", 0 },
        .{ "levenshtein('abc', '')", 3 },
        .{ "levenshtein('', 'abc')", 3 },
        .{ "levenshtein('BRACADEIRA', 'ABRACADEIRA')", 1 },
        .{ "levenshtein('SCASFON-RUX', 'SCAFOM-RUX')", 2 },
        .{ "levenshtein('ab', 'ba')", 2 },
        .{ "levenshtein('ação', 'acao')", 2 },
        .{ "levenshtein('ação', 'ação')", 0 },
        .{ "levenshtein('São Paulo', 'sao paulo')", 3 },
        .{ "levenshtein(12345, 12354)", 2 },
        .{ "damerau_levenshtein('ab', 'ba')", 1 },
        .{ "damerau_levenshtein('ca', 'abc')", 2 },
        .{ "damerau_levenshtein('abcdef', 'badcfe')", 3 },
        .{ "damerau_levenshtein('a cat', 'an act')", 2 },
        .{ "damerau_levenshtein('', 'abc')", 3 },
        .{ "damerau_levenshtein('çã', 'ãç')", 1 },
        .{ "damerau_levenshtein('DIXON', 'DICKSONX')", 4 },
    }) |cs| {
        errdefer std.debug.print("{s}\n", .{cs[0]});
        try std.testing.expectEqual(cs[1], (try testing_util.evalLit(a, cs[0])).int);
    }
    try std.testing.expect((try testing_util.evalLit(a, "levenshtein(NULL, 'a')")).isNull());
    try std.testing.expect((try testing_util.evalLit(a, "damerau_levenshtein('a', NULL)")).isNull());
}

test "jaro_similarity and jaro_winkler_similarity: DuckDB's scores, the prefix boost above 0.7 only, 0 for an empty text" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]struct { []const u8, f64 }{
        .{ "jaro_similarity('MARTHA', 'MARHTA')", 0.9444444444444445 },
        .{ "jaro_winkler_similarity('MARTHA', 'MARHTA')", 0.9611111111111111 },
        .{ "jaro_winkler_similarity('DIXON', 'DICKSONX')", 0.8133333333333332 },
        .{ "jaro_winkler_similarity('TREVESSA', 'TRAVESSA')", 0.8952380952380953 },
        .{ "jaro_winkler_similarity('SCASFON-RUX', 'SCAFOM-RUX')", 0.9342424242424243 },
        .{ "jaro_winkler_similarity('BRACADEIRA', 'ABRACADEIRA')", 0.8030303030303031 },
        .{ "jaro_winkler_similarity('a', 'ab')", 0.8500000000000001 },
        .{ "jaro_winkler_similarity('a cat', 'an act')", 0.8900000000000001 },
        .{ "jaro_similarity('kitten', 'sitting')", 0.746031746031746 },
        .{ "jaro_winkler_similarity('crate', 'trace')", 0.7333333333333334 },
        .{ "jaro_winkler_similarity('tubo', 'tCbou')", 0.805 },
        .{ "jaro_winkler_similarity('JELLYFISH', 'JLELYFISH')", 0.9666666666666667 },
        .{ "jaro_similarity('ab', 'ba')", 0 },
        .{ "jaro_similarity('', '')", 0 },
        .{ "jaro_winkler_similarity('', 'a')", 0 },
        .{ "jaro_similarity('a', 'a')", 1 },
        .{ "jaro_winkler_similarity('ação', 'ação')", 1 },
        .{ "jaro_similarity('ação', 'acao')", 2.0 / 3.0 },
    }) |cs| {
        errdefer std.debug.print("{s}\n", .{cs[0]});
        try std.testing.expectEqual(cs[1], (try testing_util.evalLit(a, cs[0])).float);
    }
}

test "jaro's bit masks score every pair as the scan does, to the last bit, over bytes and code points of one to four words and past them" {
    var prng = std.Random.DefaultPrng.init(0x7a20);
    const rnd = prng.random();
    var x: [300]u8 = undefined;
    var y: [300]u8 = undefined;
    var wide_x: [300]u21 = undefined;
    var wide_y: [300]u21 = undefined;
    var mem: [4096]u8 = undefined;
    const accented = [8]u21{ 'a', 0xE7, 'b', 0xE3, 0x20AC, 'c', invalid_base + 0xff, 0x10FFFF };
    const lens = [_]usize{ 8, 24, 70, 140, 300 };
    for (0..40_000) |round| {
        const alphabet = 1 + rnd.uintLessThan(u8, 8);
        const nx = rnd.uintAtMost(usize, lens[rnd.uintLessThan(usize, lens.len)]);
        const ny = rnd.uintAtMost(usize, lens[rnd.uintLessThan(usize, lens.len)]);
        for (x[0..nx], wide_x[0..nx]) |*c, *wc| {
            c.* = 'a' + rnd.uintLessThan(u8, alphabet);
            wc.* = accented[c.* - 'a'];
        }
        for (y[0..ny], wide_y[0..ny]) |*c, *wc| {
            c.* = 'a' + rnd.uintLessThan(u8, if (round % 9 == 0) 8 else alphabet);
            wc.* = accented[c.* - 'a'];
        }
        errdefer std.debug.print("`{s}` `{s}`\n", .{ x[0..nx], y[0..ny] });
        var fba = std.heap.FixedBufferAllocator.init(&mem);
        try std.testing.expectEqual(try jaroScan(u8, x[0..nx], y[0..ny], fba.allocator()), try jaro(u8, x[0..nx], y[0..ny], fba.allocator()));
        fba.reset();
        try std.testing.expectEqual(try jaroScan(u8, y[0..ny], x[0..nx], fba.allocator()), try jaro(u8, y[0..ny], x[0..nx], fba.allocator()));
        fba.reset();
        try std.testing.expectEqual(try jaroScan(u21, wide_x[0..nx], wide_y[0..ny], fba.allocator()), try jaro(u21, wide_x[0..nx], wide_y[0..ny], fba.allocator()));
    }
}

test "trigram_similarity: pg_trgm's words, padding and lower case; soundex: PostgreSQL's codes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_]struct { []const u8, f64 }{
        .{ "trigram_similarity('word', 'two words')", 4.0 / 11.0 },
        .{ "trigram_similarity('BRACADEIRA', 'ABRACADEIRA')", 9.0 / 14.0 },
        .{ "trigram_similarity('ação', 'acao')", 1.0 / 9.0 },
        .{ "trigram_similarity('ÁGUA', 'água')", 1 },
        .{ "trigram_similarity('foo_bar', 'bar foo')", 1 },
        .{ "trigram_similarity('a', 'a b')", 0.5 },
        .{ "trigram_similarity('', '')", 0 },
        .{ "trigram_similarity('--', 'a')", 0 },
    }) |cs| {
        errdefer std.debug.print("{s}\n", .{cs[0]});
        try std.testing.expectEqual(cs[1], (try testing_util.evalLit(a, cs[0])).float);
    }
    for ([_][2][]const u8{
        .{ "Ashcraft", "A226" }, .{ "Robert", "R163" },   .{ "Rupert", "R163" }, .{ "Tymczak", "T522" },
        .{ "Pfister", "P236" },  .{ "Honeyman", "H555" }, .{ "Lee", "L000" },    .{ "a", "A000" },
        .{ "Tom Tom", "T535" },  .{ "B-B", "B100" },      .{ "BB", "B000" },     .{ "B1B", "B000" },
        .{ "O''Hara", "O600" },  .{ "Ébano", "B500" },   .{ "éa", "A000" },    .{ "Mürz", "M620" },
        .{ "", "" },             .{ "123", "" },
    }) |cs| {
        errdefer std.debug.print("{s}\n", .{cs[0]});
        const src = try std.fmt.allocPrint(a, "soundex('{s}')", .{cs[0]});
        try std.testing.expectEqualStrings(cs[1], (try testing_util.evalLit(a, src)).string);
    }
    try std.testing.expect((try testing_util.evalLit(a, "soundex(NULL)")).isNull());
    try std.testing.expect((try testing_util.evalLit(a, "trigram_similarity(NULL, 'a')")).isNull());
}

/// The edit distance over the whole table, as the definition reads.
fn refEdits(a: []const u8, b: []const u8, al: std.mem.Allocator) !usize {
    const w = b.len + 1;
    const d = try al.alloc(usize, (a.len + 1) * w);
    for (0..a.len + 1) |i| for (0..w) |j| {
        d[i * w + j] = if (i == 0) j else if (j == 0) i else @min(@min(d[(i - 1) * w + j], d[i * w + j - 1]) + 1, d[(i - 1) * w + j - 1] + @intFromBool(a[i - 1] != b[j - 1]));
    };
    return d[a.len * w + b.len];
}

/// The unrestricted Damerau–Levenshtein distance over the whole table, with the
/// last row of each letter (Lowrance and Wagner, as DuckDB computes it).
fn refSwaps(a: []const u8, b: []const u8, al: std.mem.Allocator) !usize {
    const w = b.len + 2;
    const d = try al.alloc(usize, (a.len + 2) * w);
    const big = a.len + b.len;
    var da: [256]usize = @splat(0);
    d[0] = big;
    for (0..a.len + 1) |i| {
        d[(i + 1) * w] = big;
        d[(i + 1) * w + 1] = i;
    }
    for (0..b.len + 1) |j| {
        d[j + 1] = big;
        d[w + j + 1] = j;
    }
    for (1..a.len + 1) |i| {
        var db: usize = 0;
        for (1..b.len + 1) |j| {
            const k = da[b[j - 1]];
            const l = db;
            const cost: usize = if (a[i - 1] == b[j - 1]) 0 else 1;
            if (cost == 0) db = j;
            d[(i + 1) * w + j + 1] = @min(
                @min(d[i * w + j] + cost, d[(i + 1) * w + j] + 1),
                @min(d[i * w + j + 1] + 1, d[k * w + l] + (i - k - 1) + 1 + (j - l - 1)),
            );
        }
        da[a[i - 1]] = i;
    }
    return d[(a.len + 1) * w + b.len + 1];
}

test "levenshtein and damerau_levenshtein agree with the whole-table definitions, over bytes and accented code points, short and past one word" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(0xf022);
    const rnd = prng.random();
    var x: [90]u8 = undefined;
    var y: [90]u8 = undefined;
    var wide_x: [90]u21 = undefined;
    var wide_y: [90]u21 = undefined;
    var mem: [64 * 1024]u8 = undefined;
    const accented = [4]u21{ 'a', 0xE7, 0xE3, 0x20AC };
    for (0..3000) |round| {
        const alphabet: u8 = if (round % 3 == 0) 2 else 4;
        const nx = rnd.uintLessThan(usize, if (round % 5 == 0) 90 else 12);
        const ny = rnd.uintLessThan(usize, if (round % 7 == 0) 90 else 12);
        for (x[0..nx], wide_x[0..nx]) |*c, *wc| {
            c.* = 'a' + rnd.uintLessThan(u8, alphabet);
            wc.* = accented[c.* - 'a'];
        }
        for (y[0..ny], wide_y[0..ny]) |*c, *wc| {
            c.* = 'a' + rnd.uintLessThan(u8, alphabet);
            wc.* = accented[c.* - 'a'];
        }
        errdefer std.debug.print("`{s}` `{s}`\n", .{ x[0..nx], y[0..ny] });
        const edits: i64 = @intCast(try refEdits(x[0..nx], y[0..ny], a));
        const swaps: i64 = @intCast(try refSwaps(x[0..nx], y[0..ny], a));
        var fba = std.heap.FixedBufferAllocator.init(&mem);
        try std.testing.expectEqual(edits, try Edits.run(u8, x[0..nx], y[0..ny], fba.allocator()));
        try std.testing.expectEqual(edits, try Edits.run(u21, wide_x[0..nx], wide_y[0..ny], fba.allocator()));
        try std.testing.expectEqual(swaps, try Swaps.run(u8, x[0..nx], y[0..ny], fba.allocator()));
        try std.testing.expectEqual(swaps, try Swaps.run(u21, wide_x[0..nx], wide_y[0..ny], fba.allocator()));
        try std.testing.expectEqual(swaps, try Swaps.run(u8, y[0..ny], x[0..nx], fba.allocator()));
    }
}

test "the similarity kernels give each row what the row forms do: NULL, empty, accented, stray bytes, and texts past the stack buffer" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const column = @import("../column.zig");
    const types = @import("../../lang/types.zig");
    const long_a = "abcdefghij" ** 300;
    const long_b = "abcdefgxij" ** 290 ++ "ação" ** 10;
    const xs = [_]?[]const u8{ "BRACADEIRA", null, "", "ação", "a\xffb", long_a, "TREVESSA METALICA", "x", long_b };
    const ys = [_]?[]const u8{ "ABRACADEIRA", "a", "", "acao", "a\xfeb", long_b, "TRAVESSA METALICA", null, long_a };
    var xb = column.Builder.init(a, types.Type.init(.string).asNullable());
    var yb = column.Builder.init(a, types.Type.init(.string).asNullable());
    for (xs, ys) |p, q| {
        try xb.append(if (p) |s| .{ .string = s } else .null);
        try yb.append(if (q) |s| .{ .string = s } else .null);
    }
    var cols = [_]column.Column{ try xb.finish(), try yb.finish() };
    const schema = types.Schema{ .fields = &.{ .{ .name = "x", .ty = cols[0].ty }, .{ .name = "y", .ty = cols[1].ty } } };
    const batch = @import("../batch.zig").Batch{ .schema = &schema, .columns = &cols, .len = xs.len };
    try testing_util.expectVecMatchesRows(a, batch, &.{
        "levenshtein(x, y)",        "damerau_levenshtein(x, y)", "jaro_similarity(x, y)",    "jaro_winkler_similarity(x, y)",
        "trigram_similarity(x, y)", "soundex(x)",                "levenshtein(x, 'ação')", "jaro_winkler_similarity('TRAVESSA', y)",
    }, true);
    var diag: @import("../../lang/sql_parser.zig").Diagnostic = .{ .msg = "", .line = 0, .col = 0 };
    const e = try @import("../../lang/sql_parser.zig").parseExprStr(a, "levenshtein(x, y)", &diag);
    try std.testing.expectEqual(@as(i64, 1), (try @import("row.zig").evalRow(a, e, batch, 4)).int);
}

test "a comparison past max_cells fails naming the lengths, before any table is built" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectError(error.CastFailed, testing_util.evalLit(a, "levenshtein(repeat('a', 20000), repeat('b', 10000))"));
    try std.testing.expectEqualStrings("levenshtein: texts of 20000 and 10000 characters pass the 100000000 character pairs one comparison may weigh (its time grows with the product); compare a part, as left(s, 1000)", @import("support.zig").takeFailure(error.CastFailed).?);
    try std.testing.expectError(error.CastFailed, testing_util.evalLit(a, "jaro_similarity(repeat('ã', 20000), repeat('b', 10000))"));
    try std.testing.expectEqual(@as(f64, 1), (try testing_util.evalLit(a, "trigram_similarity(repeat('ab ', 20000), 'ab')")).float);
    try std.testing.expectEqual(@as(i64, 2), (try testing_util.evalLit(a, "levenshtein(repeat('ab', 1000), repeat('ba', 1000))")).int);
    try std.testing.expectEqual(@as(i64, 2), (try testing_util.evalLit(a, "damerau_levenshtein(repeat('ab', 1000), repeat('ba', 1000))")).int);
}
