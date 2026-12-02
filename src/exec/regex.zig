//! A small backtracking regular-expression matcher, enough for the pattern
//! vocabulary SQL queries actually use: anchors, word boundaries (`\b`, `\B`,
//! between a `\w` character and another), `.`, character classes, capturing and
//! non-capturing groups, alternation, and quantifiers (`*`, `+`, `?`, counted
//! `{n}`/`{n,}`/`{n,m}`), each greedy or lazy, and a character by its code point
//! (`\xHH`, `\x{H…}`). Deliberately a subset, with no lookaround and no
//! backreferences inside the pattern, so it stays a few hundred lines instead of
//! pulling in a regex dependency. What is out of scope fails with `BadPattern`
//! rather than matching literally: `(?=` and friends, a backreference or other
//! unknown letter escape (`\1`, `\A`), a POSIX class (`[:alpha:]`), a malformed
//! `{...}` count (`\{` is the literal brace), a quantifier with nothing to repeat,
//! a third quantifier character. Quietly misreading a pattern would return wrong
//! rows. `compileWhy` also says what it refused and where (`Why`), and `explain`
//! words that for an error message.
//!
//! Compilation takes an allocator so callers can hand it a
//! `FixedBufferAllocator` over stack memory. Most patterns are matched by a DFA
//! built as the subject needs it (`Dfa`, over the program `Prog` compiles the
//! pattern to), in time linear in the subject: a forward pass finds where the
//! leftmost-first match ends, keeping the order the backtracker below tries its
//! paths in and dropping every path a match makes it never try, and the pattern
//! reversed, run back from that end, finds where it starts; `matches` stops at the
//! first end it meets. A start the DFA would reach in its idle state is skipped to
//! with the prefix or first-byte prefilters. Captures come from a backtracker
//! over the same program kept to the match the DFA found, which marks each
//! instruction and place it tries and never tries one twice (`Prog.captures`);
//! a match too long for its marks goes to the backtracker below, run once from
//! the start the DFA found. The DFA's states live in a room taken
//! from the compile's allocator, as much as it has up to a bound, and last across
//! calls (so a `Regex` with one is used by one thread at a time); a search that
//! outgrows the room falls back to the backtracker, which the DFA leaves off for
//! good after a few, as does a pattern the DFA does not take: a group repeated
//! past its minimum that can match nothing (`(a*)*`, whose rule below needs the
//! place each repetition began) or counts past `Prog.max_insts` instructions
//! (`a{1,5000}`).
//!
//! The backtracker is continuation-passing
//! (`Cont` is what remains once the current atom succeeds, an index into
//! `Machine.conts`; `seq` resumes an item after a repetition that began at
//! `start`), which is what lets a group backtrack into the sequence that follows
//! it, run as a loop over an explicit stack of choice points (`Choice`: a step to
//! retry, a lazy group's one more repetition, a group's next alternative, a
//! repeated single-unit item giving back or taking one more unit, or a capture to
//! put back). A short match stays in a stack buffer, and a group repeated once
//! per character of a long subject grows the stacks on the heap rather than
//! recursing; continuations made after a choice point are dropped when it is
//! taken, so both stacks hold only the current path. Either stack past
//! `Machine.max_frames` (about 70 MiB at worst, a group repeated about 500,000
//! times in one match) gives up with `PatternTooComplex`. The subject is matched by
//! character: `.`, a class or a literal takes one UTF-8 code point, and a byte
//! that starts no valid sequence is a character of its own.
//!
//! Backtracking is worst-case exponential, so every backtracker run is under a
//! step budget and gives up with `PatternTooComplex`, an error and never a null, so
//! a pathological pattern cannot read as a non-matching one: on the backtracker
//! alone `(a|aa)+b` against a run of `a`s doubles its splits per character (28 took
//! 2.5 seconds, 40 would take hours). On the DFA such a search ends in one pass, so
//! the budget binds only a pattern the DFA does not take and the captures of a
//! long match it found. The allowance has a per-character term so a long subject with a
//! cheap pattern never trips it. A repetition of a group beyond its minimum that
//! matches nothing ends the loop, so `(a*)*` cannot spin.

const std = @import("std");
const platform = @import("../base/platform.zig");
const simd = @import("simd.zig");
const hex = @import("../base/hex.zig");

pub const Error = error{ BadPattern, OutOfMemory, PatternTooComplex };

pub const max_groups = 10;
pub const Captures = [max_groups]?[2]usize;

/// One unit of the subject: a UTF-8 code point, or a byte that starts no valid
/// sequence, numbered past the code points (`invalid_base + byte`).
const Unit = struct { cp: u21, len: u3 };

const invalid_base: u21 = 0x110000;

fn unitAt(s: []const u8, pos: usize) Unit {
    const c = s[pos];
    if (c < 0x80) return .{ .cp = c, .len = 1 };
    const lone: Unit = .{ .cp = invalid_base + c, .len = 1 };
    const n = std.unicode.utf8ByteSequenceLength(c) catch return lone;
    if (pos + n > s.len) return lone;
    const cp = std.unicode.utf8Decode(s[pos..][0..n]) catch return lone;
    return .{ .cp = cp, .len = n };
}

/// The start of the unit that ends at `p`, no earlier than `lo` (both unit
/// boundaries): a valid sequence ending there is the unit, else the last byte.
fn unitBefore(s: []const u8, lo: usize, p: usize) usize {
    var len: usize = @min(4, p - lo);
    while (len > 1) : (len -= 1) {
        const q = p - len;
        if (s[q] >= 0xC0 and unitAt(s, q).len == len) return q;
    }
    return p - 1;
}

const Class = struct {
    neg: bool = false,
    bits: [32]u8 = .{0} ** 32,
    ranges: []const [2]u21 = &.{},

    fn has(self: Class, cp: u21) bool {
        const in = if (cp < 256)
            (self.bits[cp >> 3] >> @intCast(cp & 7)) & 1 != 0
        else for (self.ranges) |r| {
            if (cp >= r[0] and cp <= r[1]) break true;
        } else false;
        return in != self.neg;
    }

    fn set(self: *Class, c: u8) void {
        self.bits[c >> 3] |= @as(u8, 1) << @intCast(c & 7);
    }
};

const Atom = union(enum) {
    lit: u21,
    any,
    class: Class,
    bol,
    eol,
    /// `\b` (true) or `\B` (false): whether the place is between a word character
    /// and another, as `wordEdge` reads it.
    boundary: bool,
    group: Group,
};

/// Whether `pos` lies between a `\w` character and one that is not, the start and
/// end of the subject counting as not. `\w` is ASCII, so the bytes either side tell.
fn wordEdge(s: []const u8, pos: usize) bool {
    const before = pos > 0 and isWordByte(s[pos - 1]);
    const after = pos < s.len and isWordByte(s[pos]);
    return before != after;
}

fn isWordByte(b: u8) bool {
    return std.ascii.isAlphanumeric(b) or b == '_';
}

/// What a refused pattern holds: an unsupported construct, or a malformed one.
pub const What = enum {
    lookahead,
    negative_lookahead,
    lookbehind,
    negative_lookbehind,
    named_group,
    atomic_group,
    inline_flags,
    comment,
    group_syntax,
    backreference,
    anchor,
    unicode_class,
    quoting,
    escape,
    class_escape,
    posix_class,
    possessive,
    nothing_to_repeat,
    repeated_quantifier,
    unclosed_group,
    stray_paren,
    unclosed_class,
    bad_count,
    reversed_count,
    count_too_large,
    bad_hex,
    trailing_backslash,
    too_many_groups,
};

/// Why `compileWhy` refused a pattern: what, and the bytes of the pattern it is.
pub const Why = struct {
    what: What = .group_syntax,
    at: usize = 0,
    len: usize = 0,
};

/// The message for a refused pattern, written into `buf` (cut short if it does not
/// fit): the pattern, past 60 characters the 24 either side of the place, the construct, and
/// its position counted in characters from 1, e.g. regular expression `(?<=x)a`:
/// lookbehind `(?<=` at position 1 is not supported.
pub fn explain(buf: []u8, pattern: []const u8, why: Why) []const u8 {
    var w = std.Io.Writer.fixed(buf);
    describe(&w, pattern, why) catch {};
    return w.buffered();
}

fn describe(w: *std.Io.Writer, pattern: []const u8, why: Why) !void {
    const at = @min(why.at, pattern.len);
    const end = @min(at + why.len, pattern.len);
    const part = pattern[at..end];
    const pos = charsIn(pattern[0..at]) + 1;
    try w.writeAll("regular expression `");
    const short = charAhead(pattern, 0, 60) == pattern.len;
    const lo = if (short) 0 else charBack(pattern, at, 24);
    const hi = if (short) pattern.len else charAhead(pattern, end, 24);
    if (lo > 0) try w.writeAll("…");
    try w.writeAll(pattern[lo..hi]);
    if (hi < pattern.len) try w.writeAll("…");
    try w.writeAll("`: ");
    const no = "{s} `{s}` at position {d} is not supported";
    return switch (why.what) {
        .lookahead => w.print(no, .{ "lookahead", part, pos }),
        .negative_lookahead => w.print(no, .{ "negative lookahead", part, pos }),
        .lookbehind => w.print(no, .{ "lookbehind", part, pos }),
        .negative_lookbehind => w.print(no, .{ "negative lookbehind", part, pos }),
        .named_group => w.print(no, .{ "named group", part, pos }),
        .atomic_group => w.print(no, .{ "atomic group", part, pos }),
        .inline_flags => w.print(no, .{ "inline flag group", part, pos }),
        .comment => w.print(no, .{ "comment group", part, pos }),
        .group_syntax => w.print(no, .{ "group", part, pos }),
        .backreference => w.print(no, .{ "backreference", part, pos }),
        .anchor => w.print(no, .{ "anchor", part, pos }),
        .unicode_class => w.print(no, .{ "Unicode class", part, pos }),
        .quoting => w.print(no, .{ "quoting", part, pos }),
        .escape => w.print(no, .{ "escape", part, pos }),
        .posix_class => w.print(no, .{ "POSIX class", part, pos }),
        .possessive => w.print(no, .{ "possessive quantifier", part, pos }),
        .class_escape => w.print("`{s}` at position {d} is not supported inside a class", .{ part, pos }),
        .nothing_to_repeat => w.print("quantifier `{s}` at position {d} has nothing to repeat", .{ part, pos }),
        .repeated_quantifier => w.print("quantifier `{s}` at position {d} follows another", .{ part, pos }),
        .unclosed_group => w.print("group `(` at position {d} is not closed", .{pos}),
        .stray_paren => w.print("`)` at position {d} closes no group", .{pos}),
        .unclosed_class => w.print("class `[` at position {d} is not closed", .{pos}),
        .bad_count => w.print("count `{s}` at position {d} is not `{{n}}`, `{{n,}}` or `{{n,m}}` (`\\{{` is a brace)", .{ part, pos }),
        .reversed_count => w.print("count `{s}` at position {d} has its least past its most", .{ part, pos }),
        .count_too_large => w.print("count `{s}` at position {d} passes {d}", .{ part, pos, std.math.maxInt(u32) }),
        .bad_hex => w.print("`{s}` at position {d} is not `\\xHH` or `\\x{{H…}}` of a character", .{ part, pos }),
        .trailing_backslash => w.print("`\\` at position {d} ends the pattern", .{pos}),
        .too_many_groups => w.print("capturing group `(` at position {d} is past the {d} a pattern may hold (write `(?:…)` for a group not extracted)", .{ pos, max_groups - 1 }),
    };
}

/// The characters in `s`, each unit one.
fn charsIn(s: []const u8) usize {
    var n: usize = 0;
    var i: usize = 0;
    while (i < s.len) : (n += 1) i += unitAt(s, i).len;
    return n;
}

/// The start of the `n`-th unit before `p`, or 0.
fn charBack(s: []const u8, p: usize, n: usize) usize {
    var q = p;
    var k: usize = 0;
    while (q > 0 and k < n) : (k += 1) q = unitBefore(s, 0, q);
    return q;
}

/// The end of the `n`-th unit from `p`, or the end of `s`.
fn charAhead(s: []const u8, p: usize, n: usize) usize {
    var q = p;
    var k: usize = 0;
    while (q < s.len and k < n) : (k += 1) q += unitAt(s, q).len;
    return q;
}

const Group = struct { alt: []const []const Item, cap: ?u8 };

const Item = struct { atom: Atom, min: u32 = 1, max: u32 = 1, lazy: bool = false };

/// `icase` matches a letter in either case, as a literal and inside a class. `dfa`
/// builds the DFA with the compile; without it the backtracker matches until
/// `Regex.addDfa`.
pub const Options = struct { icase: bool = false, dfa: bool = true };

/// `regexp_replace`'s flags: `g` replaces every match, `i` ignores case. Null for
/// any other letter.
pub const Flags = struct { global: bool = false, icase: bool = false };

pub fn parseFlags(s: []const u8) ?Flags {
    var f = Flags{};
    for (s) |c| switch (c) {
        'g' => f.global = true,
        'i' => f.icase = true,
        else => return null,
    };
    return f;
}

pub const Regex = struct {
    alt: []const []const Item,
    ngroups: u8,
    lead_any: bool = false,
    /// Every branch opens with `^`: only `from` can start a match.
    anchored: bool = false,
    /// The literal every branch opens with, as UTF-8: a match starts only where it
    /// occurs. Lead bytes never occur inside a character, so each place it is found
    /// is a character's start.
    prefix: []const u8 = "",
    /// A literal every match holds (one branch's longest run of exact literals): a
    /// subject without it has no match.
    need: []const u8 = "",
    /// The bytes a match can start with, when every branch opens with a literal or
    /// a class; never a continuation byte, so a byte found in it starts a character.
    /// These three only skip starts that cannot match, and are left out when the
    /// compile's allocator has no room for them.
    first: ?*const [256]bool = null,
    /// The whole pattern when it is one run of exact literals, perhaps opening with
    /// `^` and closing with `$`, and captures nothing: matched as bytes, no machine.
    whole: ?Literal = null,
    /// The DFA's states, null where the pattern is matched by the backtracker alone:
    /// one `Dfa` does not take, a whole literal, or a compile whose allocator had no
    /// room. Mutable behind the pointer, so a copy of the `Regex` shares it.
    lazy: ?*Lazy = null,

    const Literal = struct {
        text: []const u8,
        bol: bool,
        eol: bool,

        fn find(self: Literal, s: []const u8, from: usize) ?[2]usize {
            if (from > s.len) return null;
            const n = self.text.len;
            if (self.bol) {
                if (from != 0 or !std.mem.startsWith(u8, s, self.text) or (self.eol and s.len != n)) return null;
                return .{ 0, n };
            }
            if (self.eol) {
                if (s.len < from + n or !std.mem.endsWith(u8, s, self.text)) return null;
                return .{ s.len - n, s.len };
            }
            const at = simd.find(s, self.text, from) orelse return null;
            return .{ at, at + n };
        }
    };

    pub fn compile(gpa: std.mem.Allocator, pattern: []const u8) Error!Regex {
        return compileOpts(gpa, pattern, .{});
    }

    pub fn compileOpts(gpa: std.mem.Allocator, pattern: []const u8, opts: Options) Error!Regex {
        return compileWhy(gpa, pattern, opts, null);
    }

    /// `compileOpts`, with what a refused pattern holds and where set in `why`.
    pub fn compileWhy(gpa: std.mem.Allocator, pattern: []const u8, opts: Options, why: ?*Why) Error!Regex {
        var p = Parser{ .src = pattern, .gpa = gpa, .icase = opts.icase };
        errdefer if (why) |out| {
            out.* = p.why;
        };
        const alt = try p.parseAlt();
        if (p.i != pattern.len) return p.refuse(.stray_paren, p.i, 1);
        var re = Regex{ .alt = alt, .ngroups = p.ngroup, .lead_any = leadsWithAny(alt) };
        re.anchored = for (alt) |branch| {
            if (branch.len == 0 or branch[0].atom != .bol or branch[0].min == 0) break false;
        } else alt.len > 0;
        re.prefix = commonPrefix(gpa, alt) catch "";
        if (alt.len == 1) re.need = longestLiteral(gpa, alt[0]) catch "";
        if (re.prefix.len == 0 and !re.anchored) re.first = firstBytes(gpa, alt) catch null;
        if (alt.len == 1 and re.ngroups == 1) re.whole = wholeLiteral(gpa, alt[0]) catch null;
        if (opts.dfa) re.addDfa(gpa);
        return re;
    }

    /// Builds the DFA in `gpa`, where its states then grow: 2 to 16 KiB for each
    /// direction, as much as `gpa` has room for. Left out for a whole literal, a
    /// pattern `Dfa` does not take, or an allocator short of that room.
    pub fn addDfa(self: *Regex, gpa: std.mem.Allocator) void {
        if (self.lazy == null and self.whole == null) self.lazy = Lazy.init(gpa, self.alt) catch null;
    }

    /// `branch` past the zero-width assertions it opens with (`\b`, `^`): a match
    /// starts where the first item after them matches.
    fn afterAsserts(branch: []const Item) []const Item {
        var k: usize = 0;
        while (k < branch.len and isAssert(branch[k].atom)) k += 1;
        return branch[k..];
    }

    /// `branch` as a `Literal` when it is nothing but exact literals between an
    /// optional `^` and `$`.
    fn wholeLiteral(gpa: std.mem.Allocator, branch: []const Item) !?Literal {
        var items = branch;
        const once = struct {
            fn f(it: Item, a: std.meta.Tag(Atom)) bool {
                return it.atom == a and it.min == 1 and it.max == 1;
            }
        }.f;
        const bol = items.len > 0 and once(items[0], .bol);
        if (bol) items = items[1..];
        const eol = items.len > 0 and once(items[items.len - 1], .eol);
        if (eol) items = items[0 .. items.len - 1];
        var out: std.ArrayList(u8) = .empty;
        for (items) |it| try appendLit(gpa, &out, exactLit(it) orelse return null);
        return .{ .text = out.items, .bol = bol, .eol = eol };
    }

    fn appendLit(gpa: std.mem.Allocator, out: *std.ArrayList(u8), cp: u21) !void {
        var buf: [4]u8 = undefined;
        const n = std.unicode.utf8Encode(cp, &buf) catch return error.BadPattern;
        try out.appendSlice(gpa, buf[0..n]);
    }

    fn exactLit(it: Item) ?u21 {
        if (it.min != 1 or it.max != 1) return null;
        return if (it.atom == .lit) it.atom.lit else null;
    }

    /// The exact literals every branch opens with, past its leading assertions.
    fn commonPrefix(gpa: std.mem.Allocator, alt: []const []const Item) ![]const u8 {
        if (alt.len == 0) return "";
        var out: std.ArrayList(u8) = .empty;
        const head = afterAsserts(alt[0]);
        var k: usize = 0;
        while (true) : (k += 1) {
            const cp = if (k < head.len) exactLit(head[k]) orelse break else break;
            for (alt[1..]) |branch| {
                const b = afterAsserts(branch);
                if (k >= b.len or exactLit(b[k]) != cp) return out.items;
            }
            try appendLit(gpa, &out, cp);
        }
        return out.items;
    }

    /// The longest run of exact literals in `branch`'s own items, each of which a
    /// match must pass through once.
    fn longestLiteral(gpa: std.mem.Allocator, branch: []const Item) ![]const u8 {
        var best: []const Item = &.{};
        var at: usize = 0;
        for (branch, 0..) |it, k| {
            if (exactLit(it) == null) {
                at = k + 1;
                continue;
            }
            if (k + 1 - at > best.len) best = branch[at .. k + 1];
        }
        var out: std.ArrayList(u8) = .empty;
        for (best) |it| try appendLit(gpa, &out, it.atom.lit);
        return out.items;
    }

    /// The first bytes of what each branch's first item past its leading assertions
    /// can match, when that item is a literal or a class that must match once; null
    /// for anything else. A class that takes a stray byte (`[\W]`) adds it, and
    /// then holds every lead byte too, so no character's inside is skipped to.
    fn firstBytes(gpa: std.mem.Allocator, alt: []const []const Item) !?*const [256]bool {
        if (alt.len == 0) return null;
        const set = try gpa.create([256]bool);
        @memset(set, false);
        for (alt) |whole_branch| {
            const branch = afterAsserts(whole_branch);
            if (branch.len == 0 or branch[0].min == 0) return null;
            switch (branch[0].atom) {
                .lit => |cp| {
                    var buf: [4]u8 = undefined;
                    _ = std.unicode.utf8Encode(cp, &buf) catch return null;
                    set[buf[0]] = true;
                },
                .class => |cl| {
                    if (cl.neg) return null;
                    for (0..128) |c| {
                        if (cl.has(@intCast(c))) set[c] = true;
                    }
                    var wide = cl.ranges.len > 0;
                    for (128..256) |c| wide = wide or cl.has(@intCast(c));
                    if (wide) for (0xC2..0x100) |c| {
                        set[c] = true;
                    };
                    for (0x80..0x100) |c| {
                        if (cl.has(invalid_base + @as(u21, @intCast(c)))) set[c] = true;
                    }
                },
                else => return null,
            }
        }
        return set;
    }

    /// Every branch opens with an unbounded `.`: a match starting later also
    /// starts at `from`, so only that start needs trying.
    fn leadsWithAny(alt: []const []const Item) bool {
        for (alt) |branch| {
            if (branch.len == 0) return false;
            const it = branch[0];
            if (it.atom != .any or it.max != std.math.maxInt(u32)) return false;
        }
        return alt.len > 0;
    }

    /// Leftmost match span at or after `from`, with `caps` filled (index 0 is
    /// the whole match). `PatternTooComplex` means gave up, not no match.
    pub fn find(self: Regex, s: []const u8, from: usize, caps: *Captures) Error!?[2]usize {
        if (self.whole) |w| {
            caps.* = .{null} ** max_groups;
            const span = w.find(s, from) orelse return null;
            caps[0] = span;
            return span;
        }
        if (from > s.len) return null;
        if (self.need.len > 0 and simd.find(s, self.need, from) == null) return null;
        if (self.dfa()) |lz| {
            if (lz.span(self, s, from)) |got| {
                const span = got orelse return null;
                caps.* = .{null} ** max_groups;
                if (self.ngroups == 1) {
                    caps[0] = span;
                    return span;
                }
                if (try lz.fwd.prog.captures(s, span, caps)) return span;
                if (try self.captureAt(s, span[0], caps)) |m| return m;
            } else |_| lz.overflowed();
        }
        return self.backtrack(s, from, caps);
    }

    /// Whether the pattern matches anywhere in `s`: `find` with no span, which the
    /// DFA answers at the first end it meets.
    pub fn matches(self: Regex, s: []const u8) Error!bool {
        var caps: Captures = undefined;
        if (self.whole != null) return (try self.find(s, 0, &caps)) != null;
        if (self.need.len > 0 and simd.find(s, self.need, 0) == null) return false;
        if (self.dfa()) |lz| {
            if (lz.forward(self, s, 0, true)) |end| return end != null else |_| lz.overflowed();
        }
        return (try self.backtrack(s, 0, &caps)) != null;
    }

    fn dfa(self: Regex) ?*Lazy {
        const lz = self.lazy orelse return null;
        return if (lz.on()) lz else null;
    }

    fn budget(s: []const u8) u64 {
        return 10_000_000 + 4 * @as(u64, s.len);
    }

    /// `find` on the backtracker alone, trying each start from `from` the
    /// prefilters leave.
    fn backtrack(self: Regex, s: []const u8, from: usize, caps: *Captures) Error!?[2]usize {
        var sfa = std.heap.stackFallback(8 * 1024, platform.gpa);
        var m = Machine{ .s = s, .caps = caps, .gpa = sfa.get(), .steps = budget(s) };
        defer m.deinit();
        if (self.need.len > 0 and simd.find(s, self.need, from) == null) return null;
        var start = from;
        while (start <= s.len) : (start += if (start < s.len) unitAt(s, start).len else 1) {
            if (self.prefix.len > 0 or self.first != null) start = self.nextStart(s, start) orelse return null;
            caps.* = .{null} ** max_groups;
            for (self.alt) |branch| {
                if (try m.run(branch, start)) |end| {
                    caps[0] = .{ start, end };
                    return .{ start, end };
                }
            }
            if (self.lead_any or self.anchored) break;
        }
        return null;
    }

    /// The match the backtracker finds starting at `start`, with its captures: the
    /// groups of the one the DFA found there.
    fn captureAt(self: Regex, s: []const u8, start: usize, caps: *Captures) Error!?[2]usize {
        var sfa = std.heap.stackFallback(8 * 1024, platform.gpa);
        var m = Machine{ .s = s, .caps = caps, .gpa = sfa.get(), .steps = budget(s) };
        defer m.deinit();
        for (self.alt) |branch| {
            if (try m.run(branch, start)) |end| {
                caps[0] = .{ start, end };
                return .{ start, end };
            }
        }
        return null;
    }

    /// The first place at or after `from` the prefix occurs, or a byte of `first`;
    /// null where none does and so no match can start.
    fn nextStart(self: Regex, s: []const u8, from: usize) ?usize {
        if (self.prefix.len > 0) return simd.find(s, self.prefix, from);
        const set = self.first.?;
        var i = from;
        while (i < s.len and !set[s[i]]) i += 1;
        return if (i < s.len) i else null;
    }
};

fn isAssert(a: Atom) bool {
    return switch (a) {
        .bol, .eol, .boundary => true,
        else => false,
    };
}

/// Whether some branch can match without taking a character, assertions read as
/// holding.
fn nullable(alt: []const []const Item) bool {
    for (alt) |branch| {
        for (branch) |it| {
            const takes = switch (it.atom) {
                .lit, .any, .class => true,
                .group => |g| !nullable(g.alt),
                else => false,
            };
            if (it.min > 0 and takes) break;
        } else return true;
    }
    return false;
}

const Op = enum(u8) { unit, split, jmp, save, bol, eol, word, not_word, match };

/// One instruction of a `Prog`: `unit` takes a character atom `x` matches,
/// `split` goes on at `x` and, after every path from there, at `y`, `jmp` at `x`;
/// `save` notes the place in capture slot `x` (a group's start `2g`, its end
/// `2g + 1`) and the DFA passes over it; the assertions go on at the next
/// instruction where they hold.
const Inst = struct { op: Op, x: u16 = 0, y: u16 = 0 };

const any_atom: Atom = .any;

/// The pattern as instructions for `Dfa`: `fwd` reads it left to right, from 0
/// for a match at the start or from `seek`, a lazy `.*?` before it, for one
/// anywhere, and `rev` reads it right to left from a match's end (its `^` and `$`
/// swapped). Characters fall into classes that every atom matches whole or not at
/// all, so a state steps on a class.
const Prog = struct {
    fwd: []const Inst,
    rev: []const Inst,
    seek: u16,
    /// The class of each code point below 256; above, that of the run from each of
    /// `cuts` to the next, `cuts[0]` being 256.
    low: [256]u8,
    cuts: []const u32,
    cut_class: []const u8,
    /// Per class: bit j set when atom j matches it, and `word_bit` when it is a
    /// `\w` character.
    accept: []const u64,
    /// A state's row of transitions is `1 << shift` wide.
    shift: u4,
    /// Whether the pattern holds `\b` or `\B`, and `^` or `$`: a state keeps the
    /// flag those read only when it does.
    word: bool,
    edge: bool,

    const max_insts = 1000;
    const max_atoms = 63;
    const word_bit: u64 = 1 << 63;
    const none = std.math.maxInt(u16);

    fn build(gpa: std.mem.Allocator, alt: []const []const Item) !*const Prog {
        var atoms: Atoms = .{};
        var e = Emit{ .atoms = &atoms };
        try e.alt(alt);
        _ = try e.add(.{ .op = .match });
        const seek = try e.add(.{ .op = .split, .x = 0, .y = e.n + 1 });
        _ = try e.add(.{ .op = .unit, .x = try atoms.index(&any_atom) });
        _ = try e.add(.{ .op = .jmp, .x = seek });
        const p = try gpa.create(Prog);
        p.fwd = try gpa.dupe(Inst, e.insts[0..e.n]);
        e = .{ .atoms = &atoms, .rev = true };
        try e.alt(alt);
        _ = try e.add(.{ .op = .match });
        p.rev = try gpa.dupe(Inst, e.insts[0..e.n]);
        p.seek = seek;
        p.word = false;
        p.edge = false;
        for (p.fwd) |in| switch (in.op) {
            .word, .not_word => p.word = true,
            .bol, .eol => p.edge = true,
            else => {},
        };
        try p.partition(gpa, atoms.list[0..atoms.n]);
        return p;
    }

    /// The classes: code points alike to every atom, and to `\w`, share one.
    fn partition(p: *Prog, gpa: std.mem.Allocator, atoms: []const *const Atom) !void {
        var sigs: [256]u64 = undefined;
        var k: usize = 0;
        for (0..256) |cp| p.low[cp] = try classFor(&sigs, &k, signature(atoms, @intCast(cp)));
        var ncut: usize = 1;
        for (atoms) |a| ncut += switch (a.*) {
            .lit => 2,
            .class => |cl| 2 * cl.ranges.len,
            else => 0,
        };
        const cuts = try gpa.alloc(u32, ncut);
        cuts[0] = 256;
        var n: usize = 1;
        const top: u32 = invalid_base + 0x100;
        for (atoms) |a| switch (a.*) {
            .lit => |cp| {
                cuts[n] = @min(@max(cp, 256), top);
                cuts[n + 1] = @min(@max(@as(u32, cp) + 1, 256), top);
                n += 2;
            },
            .class => |cl| for (cl.ranges) |r| {
                cuts[n] = @min(@max(r[0], 256), top);
                cuts[n + 1] = @min(@max(@as(u32, r[1]) + 1, 256), top);
                n += 2;
            },
            else => {},
        };
        std.sort.pdq(u32, cuts[0..n], {}, std.sort.asc(u32));
        var m: usize = 0;
        for (cuts[0..n]) |c| {
            if (c >= top or (m > 0 and cuts[m - 1] == c)) continue;
            cuts[m] = c;
            m += 1;
        }
        const cut_class = try gpa.alloc(u8, m);
        for (cuts[0..m], cut_class) |c, *cls| cls.* = try classFor(&sigs, &k, signature(atoms, @intCast(c)));
        p.cuts = cuts[0..m];
        p.cut_class = cut_class;
        p.accept = try gpa.dupe(u64, sigs[0..k]);
        p.shift = @intCast(std.math.log2_int_ceil(usize, k));
    }

    fn signature(atoms: []const *const Atom, cp: u21) u64 {
        var m: u64 = if (cp < 0x80 and isWordByte(@intCast(cp))) word_bit else 0;
        for (atoms, 0..) |a, j| {
            const in = switch (a.*) {
                .lit => |c| c == cp,
                .any => true,
                .class => |cl| cl.has(cp),
                else => unreachable,
            };
            if (in) m |= @as(u64, 1) << @intCast(j);
        }
        return m;
    }

    fn classFor(sigs: *[256]u64, k: *usize, sig: u64) error{Unsupported}!u8 {
        for (sigs[0..k.*], 0..) |s, i| if (s == sig) return @intCast(i);
        if (k.* == sigs.len) return error.Unsupported;
        sigs[k.*] = sig;
        k.* += 1;
        return @intCast(k.* - 1);
    }

    fn classOf(p: *const Prog, cp: u21) u8 {
        if (cp < 256) return p.low[cp];
        var lo: usize = 0;
        var hi: usize = p.cuts.len;
        while (hi - lo > 1) {
            const mid = (lo + hi) / 2;
            if (p.cuts[mid] <= cp) lo = mid else hi = mid;
        }
        return p.cut_class[lo];
    }

    /// The class of the character `s[q..i]`, as the backward pass reads it.
    fn classBefore(p: *const Prog, s: []const u8, q: usize, i: usize) u8 {
        if (i - q > 1) return p.classOf(unitAt(s, q).cp);
        return if (s[q] < 0x80) p.low[s[q]] else p.classOf(invalid_base + @as(u21, s[q]));
    }

    /// How many (instruction, place) marks `captures` keeps, on the stack.
    const max_marks = 1 << 18;

    const Job = struct { pc: u16 = 0, slot: u16 = none, pos: usize };

    /// The captures of the leftmost-first match the DFA found at `span`, into
    /// `caps`: a backtracker over `fwd` from `span[0]` that marks each instruction
    /// and place it tries and never tries one twice (where a place leads does not
    /// hang on how it was reached), keeps to the span, and takes the first path to
    /// reach `match` at its end, the one `Machine` takes. False where the marks
    /// would pass `max_marks`.
    fn captures(p: *const Prog, s: []const u8, span: [2]usize, caps: *Captures) error{OutOfMemory}!bool {
        const width = span[1] - span[0] + 1;
        if (p.fwd.len * width > max_marks) return false;
        var marks: [max_marks / 64]u64 = undefined;
        @memset(marks[0 .. (p.fwd.len * width + 63) / 64], 0);
        var slots: [2 * max_groups]usize = @splat(std.math.maxInt(usize));
        var sfa = std.heap.stackFallback(4096, platform.gpa);
        const gpa = sfa.get();
        var jobs: std.ArrayList(Job) = .empty;
        defer jobs.deinit(gpa);
        try jobs.append(gpa, .{ .pos = span[0] });
        while (jobs.pop()) |job| {
            if (job.slot != none) {
                slots[job.slot] = job.pos;
                continue;
            }
            var pc = job.pc;
            var pos = job.pos;
            while (true) {
                const bit = @as(usize, pc) * width + (pos - span[0]);
                if (marks[bit >> 6] >> @intCast(bit & 63) & 1 != 0) break;
                marks[bit >> 6] |= @as(u64, 1) << @intCast(bit & 63);
                const in = p.fwd[pc];
                switch (in.op) {
                    .unit => {
                        if (pos == span[1]) break;
                        const u = unitAt(s, pos);
                        const cls = if (u.len == 1 and s[pos] < 0x80) p.low[s[pos]] else p.classOf(u.cp);
                        if (pos + u.len > span[1] or p.accept[cls] >> @intCast(in.x) & 1 == 0) break;
                        pos += u.len;
                        pc += 1;
                    },
                    .split => {
                        try jobs.append(gpa, .{ .pc = in.y, .pos = pos });
                        pc = in.x;
                    },
                    .jmp => pc = in.x,
                    .save => {
                        try jobs.append(gpa, .{ .slot = in.x, .pos = slots[in.x] });
                        slots[in.x] = pos;
                        pc += 1;
                    },
                    .bol => if (pos == 0) {
                        pc += 1;
                    } else break,
                    .eol => if (pos == s.len) {
                        pc += 1;
                    } else break,
                    .word, .not_word => if (wordEdge(s, pos) == (in.op == .word)) {
                        pc += 1;
                    } else break,
                    .match => {
                        if (pos != span[1]) break;
                        for (caps, 0..) |*c, g| c.* = if (slots[2 * g] == std.math.maxInt(usize)) null else .{ slots[2 * g], slots[2 * g + 1] };
                        caps[0] = span;
                        return true;
                    },
                }
            }
        }
        return false;
    }
};

/// The character atoms of a `Prog`, each numbered once however often its item is
/// repeated.
const Atoms = struct {
    list: [Prog.max_atoms]*const Atom = undefined,
    n: u16 = 0,

    fn index(self: *Atoms, a: *const Atom) error{Unsupported}!u16 {
        for (self.list[0..self.n], 0..) |b, i| if (b == a) return @intCast(i);
        if (self.n == Prog.max_atoms) return error.Unsupported;
        self.list[self.n] = a;
        self.n += 1;
        return self.n - 1;
    }
};

/// Writes a pattern's items as `Prog` instructions, reversed for `rev`. A counted
/// item is written out once per repetition, the optional ones each a `split` past
/// all of them; `Unsupported` for what the DFA does not take.
const Emit = struct {
    insts: [Prog.max_insts]Inst = undefined,
    n: u16 = 0,
    atoms: *Atoms,
    rev: bool = false,

    fn add(e: *Emit, in: Inst) error{Unsupported}!u16 {
        if (e.n == Prog.max_insts) return error.Unsupported;
        e.insts[e.n] = in;
        e.n += 1;
        return e.n - 1;
    }

    fn alt(e: *Emit, branches: []const []const Item) error{Unsupported}!void {
        var chain: u16 = Prog.none;
        for (branches, 0..) |b, k| {
            if (k + 1 == branches.len) {
                try e.seq(b);
                break;
            }
            const sp = try e.add(.{ .op = .split, .x = e.n + 1 });
            try e.seq(b);
            chain = try e.add(.{ .op = .jmp, .x = chain });
            e.insts[sp].y = e.n;
        }
        while (chain != Prog.none) {
            const next = e.insts[chain].x;
            e.insts[chain].x = e.n;
            chain = next;
        }
    }

    fn seq(e: *Emit, items: []const Item) error{Unsupported}!void {
        for (0..items.len) |k| try e.item(&items[if (e.rev) items.len - 1 - k else k]);
    }

    fn item(e: *Emit, it: *const Item) error{Unsupported}!void {
        const assert_op: ?Op = switch (it.atom) {
            .bol => if (e.rev) .eol else .bol,
            .eol => if (e.rev) .bol else .eol,
            .boundary => |edge| if (edge) .word else .not_word,
            else => null,
        };
        if (assert_op) |op| {
            if (it.min > 0) _ = try e.add(.{ .op = op });
            return;
        }
        const inf = std.math.maxInt(u32);
        if (it.min > Prog.max_insts or (it.max != inf and it.max > Prog.max_insts)) return error.Unsupported;
        if (it.max > it.min and it.atom == .group and nullable(it.atom.group.alt)) return error.Unsupported;
        for (0..it.min) |_| try e.once(it);
        if (it.max == inf) {
            const sp = try e.add(.{ .op = .split });
            try e.once(it);
            _ = try e.add(.{ .op = .jmp, .x = sp });
            e.fork(sp, it.lazy);
            return;
        }
        var chain: u16 = Prog.none;
        for (it.min..it.max) |_| {
            chain = try e.add(.{ .op = .split, .y = chain });
            try e.once(it);
        }
        while (chain != Prog.none) {
            const prev = e.insts[chain].y;
            e.fork(chain, it.lazy);
            chain = prev;
        }
    }

    /// The `split` at `sp` set to enter what follows it or go past the end, in the
    /// order its quantifier prefers.
    fn fork(e: *Emit, sp: u16, lazy: bool) void {
        e.insts[sp].x = if (lazy) e.n else sp + 1;
        e.insts[sp].y = if (lazy) sp + 1 else e.n;
    }

    fn once(e: *Emit, it: *const Item) error{Unsupported}!void {
        switch (it.atom) {
            .group => |g| {
                const cap = if (e.rev) null else g.cap;
                if (cap) |c| _ = try e.add(.{ .op = .save, .x = 2 * @as(u16, c) });
                try e.alt(g.alt);
                if (cap) |c| _ = try e.add(.{ .op = .save, .x = 2 * @as(u16, c) + 1 });
            },
            else => _ = try e.add(.{ .op = .unit, .x = try e.atoms.index(&it.atom) }),
        }
    }
};

/// A lazily built DFA over one of a `Prog`'s programs. A state is the ordered list
/// of instructions its threads stand at, before the assertions ahead of them are
/// read, with the flags those need: whether it is at the subject's edge (the start
/// of its pass) and whether the character it last took was `\w`. Stepping on a
/// class follows each thread through splits and assertions, which the class's
/// `\w`-ness decides, and takes the class where a `unit` matches it; in `first`
/// (leftmost-first) order a thread reaching `match` drops every thread after it,
/// as a backtracker that succeeds there never tries them. A transition is cached
/// per state and class, with whether a match ended just before the class.
const Dfa = struct {
    prog: *const Prog,
    insts: []const Inst,
    first: bool,
    seek: ?u16,
    states: []Node,
    trans: []u32,
    pool: []u16,
    table: []u32,
    n: u32 = 0,
    used: u32 = 0,
    /// States 1 to `idle` are `seek` alone, a search with nothing under way.
    idle: u32 = 0,
    /// The start states, by entry (0, `seek`) and flags.
    starts: [2][4]u32 = undefined,

    const Node = struct { off: u32, len: u16, flags: u8, eof: u8 = 0 };
    const edge_flag: u8 = 1;
    const word_flag: u8 = 2;
    const matched: u32 = 1 << 31;
    const dead: u32 = 0;
    /// The largest and smallest room tried, in bytes, halving from one to the other
    /// until the allocator has it.
    const max_room = 16 * 1024;
    const min_room = 2 * 1024;

    /// A DFA whose states fit in one block of about `room` bytes, each with eight
    /// instructions on average.
    fn init(gpa: std.mem.Allocator, prog: *const Prog, insts: []const Inst, first: bool, seek: ?u16) !Dfa {
        const row = @as(usize, 1) << prog.shift;
        var room: usize = max_room;
        const block, const cap = while (true) : (room /= 2) {
            const cap = @max(16, room / (4 * row + @sizeOf(Node) + 2 * @sizeOf(u32) + 8 * @sizeOf(u16)));
            const words = 2 * cap + cap * row + std.math.ceilPowerOfTwoAssert(usize, 2 * cap) + 4 * cap;
            if (gpa.alloc(u32, words)) |b| break .{ b, cap } else |e| if (room <= min_room) return e;
        };
        const slots = std.math.ceilPowerOfTwoAssert(usize, 2 * cap);
        var d = Dfa{
            .prog = prog,
            .insts = insts,
            .first = first,
            .seek = seek,
            .states = std.mem.bytesAsSlice(Node, std.mem.sliceAsBytes(block[0 .. 2 * cap])),
            .trans = block[2 * cap ..][0 .. cap * row],
            .table = block[2 * cap + cap * row ..][0..slots],
            .pool = std.mem.bytesAsSlice(u16, std.mem.sliceAsBytes(block[2 * cap + cap * row + slots ..][0 .. 4 * cap])),
        };
        d.reset();
        return d;
    }

    fn reset(d: *Dfa) void {
        d.states[0] = .{ .off = 0, .len = 0, .flags = 0 };
        d.n = 1;
        d.used = 0;
        @memset(d.table, 0);
        for (0..4) |f| d.starts[1][f] = if (d.seek) |sk| d.intern(&.{sk}, d.flagsFor(f & 1 != 0, f & 2 != 0)) catch unreachable else dead;
        d.idle = d.n - 1;
        for (0..4) |f| d.starts[0][f] = d.intern(&.{0}, d.flagsFor(f & 1 != 0, f & 2 != 0)) catch unreachable;
    }

    fn flagsFor(d: *const Dfa, edge: bool, word: bool) u8 {
        return (if (edge and d.prog.edge) edge_flag else 0) | (if (word and d.prog.word) word_flag else 0);
    }

    fn start(d: *const Dfa, seeking: bool, edge: bool, word: bool) u32 {
        return d.starts[@intFromBool(seeking)][@as(usize, @intFromBool(edge)) | @as(usize, @intFromBool(word)) << 1];
    }

    fn intern(d: *Dfa, pcs: []const u16, flags: u8) error{DfaFull}!u32 {
        if (pcs.len == 0) return dead;
        const mask = d.table.len - 1;
        var i: usize = @intCast(std.hash.Wyhash.hash(flags, std.mem.sliceAsBytes(pcs)) & mask);
        while (d.table[i] != 0) : (i = (i + 1) & mask) {
            const id = d.table[i] - 1;
            const st = d.states[id];
            if (st.flags == flags and std.mem.eql(u16, d.pool[st.off..][0..st.len], pcs)) return id;
        }
        if (d.n == d.states.len or d.used + pcs.len > d.pool.len) return error.DfaFull;
        @memcpy(d.pool[d.used..][0..pcs.len], pcs);
        d.states[d.n] = .{ .off = d.used, .len = @intCast(pcs.len), .flags = flags };
        @memset(d.trans[@as(usize, d.n) << d.prog.shift ..][0 .. @as(usize, 1) << d.prog.shift], 0);
        d.table[i] = d.n + 1;
        d.used += @intCast(pcs.len);
        d.n += 1;
        return d.n - 1;
    }

    const Closure = struct { len: usize, matched: bool };

    /// The `unit` instructions the threads of `st` reach, in order, where the next
    /// character is `\w` per `nw` and the place is the end of the pass per `eol`.
    fn closure(d: *const Dfa, st: Node, eol: bool, nw: bool, out: *[Prog.max_insts]u16) Closure {
        const bol = st.flags & edge_flag != 0;
        const pw = st.flags & word_flag != 0;
        var seen = std.StaticBitSet(Prog.max_insts).initEmpty();
        var stack: [2 * Prog.max_insts + 1]u16 = undefined;
        var n: usize = 0;
        var hit = false;
        for (d.pool[st.off..][0..st.len]) |root| {
            stack[0] = root;
            var sp: usize = 1;
            while (sp > 0) {
                sp -= 1;
                const pc = stack[sp];
                if (seen.isSet(pc)) continue;
                seen.set(pc);
                const in = d.insts[pc];
                const go: ?u16 = switch (in.op) {
                    .unit => blk: {
                        out[n] = pc;
                        n += 1;
                        break :blk null;
                    },
                    .match => {
                        hit = true;
                        if (d.first) return .{ .len = n, .matched = true };
                        continue;
                    },
                    .jmp => in.x,
                    .save => pc + 1,
                    .split => blk: {
                        stack[sp] = in.y;
                        sp += 1;
                        break :blk in.x;
                    },
                    .bol => if (bol) pc + 1 else null,
                    .eol => if (eol) pc + 1 else null,
                    .word => if (pw != nw) pc + 1 else null,
                    .not_word => if (pw == nw) pc + 1 else null,
                };
                if (go) |g| {
                    stack[sp] = g;
                    sp += 1;
                }
            }
        }
        return .{ .len = n, .matched = hit };
    }

    /// The transition of state `id` on class `cls`, computed and cached.
    fn step(d: *Dfa, id: u32, cls: u8) error{DfaFull}!u32 {
        const p = d.prog;
        const nw = p.accept[cls] & Prog.word_bit != 0;
        var units: [Prog.max_insts]u16 = undefined;
        const c = d.closure(d.states[id], false, nw, &units);
        var next: [Prog.max_insts]u16 = undefined;
        var seen = std.StaticBitSet(Prog.max_insts).initEmpty();
        var k: usize = 0;
        for (units[0..c.len]) |pc| {
            if (p.accept[cls] >> @intCast(d.insts[pc].x) & 1 == 0) continue;
            var t = pc + 1;
            while (d.insts[t].op == .jmp) t = d.insts[t].x;
            if (seen.isSet(t)) continue;
            seen.set(t);
            next[k] = t;
            k += 1;
        }
        const to = try d.intern(next[0..k], d.flagsFor(false, nw));
        const entry = (to + 1) | (if (c.matched) matched else 0);
        d.trans[(@as(usize, id) << p.shift) | cls] = entry;
        return entry;
    }

    /// Whether a match ends where state `id` stands at the end of its pass, the
    /// subject's edge per `edge` and the character past it `\w` per `nw`.
    fn eof(d: *Dfa, id: u32, edge: bool, nw: bool) bool {
        const bit: u3 = @intCast(2 * (@as(u8, @intFromBool(edge)) << 1 | @intFromBool(nw)));
        const st = &d.states[id];
        if (st.eof >> bit & 1 == 0) {
            var units: [Prog.max_insts]u16 = undefined;
            const m = d.closure(st.*, edge, nw, &units).matched;
            st.eof |= (@as(u8, 1) | @as(u8, @intFromBool(m)) << 1) << bit;
        }
        return st.eof >> bit & 2 != 0;
    }
};

/// A pattern's two DFAs: forward in leftmost-first order, and backward over the
/// reversed program to the leftmost start, in which no order matters.
const Lazy = struct {
    fwd: Dfa,
    rev: Dfa,
    /// Searches that outgrew the states' room; past `max_overflows` the DFA is left
    /// off and the backtracker takes every search.
    overflows: u8 = 0,

    const max_overflows = 2;

    fn init(gpa: std.mem.Allocator, alt: []const []const Item) !*Lazy {
        const p = try Prog.build(gpa, alt);
        const lz = try gpa.create(Lazy);
        lz.* = .{ .fwd = try Dfa.init(gpa, p, p.fwd, true, p.seek), .rev = try Dfa.init(gpa, p, p.rev, false, null) };
        return lz;
    }

    fn on(lz: *const Lazy) bool {
        return lz.overflows <= max_overflows;
    }

    fn overflowed(lz: *Lazy) void {
        lz.overflows +|= 1;
        lz.fwd.reset();
        lz.rev.reset();
    }

    /// The leftmost-first match at or after `from`.
    fn span(lz: *Lazy, re: Regex, s: []const u8, from: usize) error{DfaFull}!?[2]usize {
        const end = try lz.forward(re, s, from, false) orelse return null;
        if (re.anchored or re.lead_any) return .{ from, end };
        return .{ try lz.backward(s, from, end) orelse return error.DfaFull, end };
    }

    /// Where the leftmost-first match at or after `from` ends, or with `earliest`
    /// the first place any match ends.
    fn forward(lz: *Lazy, re: Regex, s: []const u8, from: usize, earliest: bool) error{DfaFull}!?usize {
        const d = &lz.fwd;
        const p = d.prog;
        const trans = d.trans;
        const shift = p.shift;
        const seeking = !re.anchored;
        const idle = if (seeking and (re.prefix.len > 0 or re.first != null)) d.idle else 0;
        var id = d.start(seeking, from == 0, from > 0 and isWordByte(s[from - 1]));
        var i = from;
        var last: ?usize = null;
        while (true) {
            if (id <= idle) {
                const c = re.nextStart(s, i) orelse return last;
                if (c > i) {
                    i = c;
                    id = d.start(true, false, isWordByte(s[c - 1]));
                }
            }
            if (i == s.len) return if (d.eof(id, true, false)) s.len else last;
            const b = s[i];
            var cls: u8 = undefined;
            var len: usize = 1;
            if (b < 0x80) {
                cls = p.low[b];
            } else {
                const u = unitAt(s, i);
                cls = p.classOf(u.cp);
                len = u.len;
            }
            var t = trans[(@as(usize, id) << shift) | cls];
            if (t == 0) t = try d.step(id, cls);
            if (t & Dfa.matched != 0) {
                last = i;
                if (earliest) return i;
            }
            id = (t & ~Dfa.matched) - 1;
            if (id == Dfa.dead) return last;
            i += len;
        }
    }

    /// The leftmost start of a match that ends at `end`, read back to `from`.
    fn backward(lz: *Lazy, s: []const u8, from: usize, end: usize) error{DfaFull}!?usize {
        const d = &lz.rev;
        const p = d.prog;
        const trans = d.trans;
        const shift = p.shift;
        var id = d.start(false, end == s.len, end < s.len and isWordByte(s[end]));
        var i = end;
        var last: ?usize = null;
        while (true) {
            if (i == from) return if (d.eof(id, from == 0, from > 0 and isWordByte(s[from - 1]))) from else last;
            const b = s[i - 1];
            var q = i - 1;
            var cls: u8 = undefined;
            if (b < 0x80) {
                cls = p.low[b];
            } else {
                q = unitBefore(s, from, i);
                cls = p.classBefore(s, q, i);
            }
            var t = trans[(@as(usize, id) << shift) | cls];
            if (t == 0) t = try d.step(id, cls);
            if (t & Dfa.matched != 0) last = i;
            id = (t & ~Dfa.matched) - 1;
            if (id == Dfa.dead) return last;
            i = q;
        }
    }
};

const Cont = union(enum) {
    done,
    seq: struct { items: []const Item, i: usize, rep: u32, start: usize, next: u32 },
    close: struct { cap: u8, start: usize, next: u32 },
};

const StepAt = struct { items: []const Item, i: usize, rep: u32, pos: usize, cont: u32 };

const Choice = union(enum) {
    step: StepAt,
    more: StepAt,
    branch: struct { items: []const Item, i: usize, b: usize, pos: usize, cont: u32 },
    units: struct { items: []const Item, i: usize, rep: u32, start: usize, p: usize, n: u32, cont: u32 },
    restore: struct { cap: u8, saved: ?[2]usize },
};

const Frame = struct { choice: Choice, nconts: u32 };

const State = union(enum) { step: StepAt, resume_: struct { cont: u32, pos: usize }, fail };

const Machine = struct {
    s: []const u8,
    caps: *Captures,
    gpa: std.mem.Allocator,
    conts: std.ArrayList(Cont) = .empty,
    stack: std.ArrayList(Frame) = .empty,
    steps: u64,

    const max_frames = 1 << 20;

    fn deinit(m: *Machine) void {
        m.conts.deinit(m.gpa);
        m.stack.deinit(m.gpa);
    }

    fn cont(m: *Machine, c: Cont) Error!u32 {
        if (m.conts.items.len >= max_frames) return Error.PatternTooComplex;
        try m.conts.append(m.gpa, c);
        return @intCast(m.conts.items.len - 1);
    }

    fn push(m: *Machine, c: Choice) Error!void {
        if (m.stack.items.len >= max_frames) return Error.PatternTooComplex;
        try m.stack.append(m.gpa, .{ .choice = c, .nconts = @intCast(m.conts.items.len) });
    }

    /// Whether `items` match at `pos`, and where the match ends.
    fn run(m: *Machine, items: []const Item, pos: usize) Error!?usize {
        m.conts.clearRetainingCapacity();
        m.stack.clearRetainingCapacity();
        _ = try m.cont(.done);
        var st: State = .{ .step = .{ .items = items, .i = 0, .rep = 0, .pos = pos, .cont = 0 } };
        while (true) {
            if (m.steps == 0) return Error.PatternTooComplex;
            m.steps -= 1;
            st = switch (st) {
                .step => |x| try m.step(x),
                .resume_ => |x| switch (m.conts.items[x.cont]) {
                    .done => return x.pos,
                    .seq => |q| if (x.pos == q.start and q.rep > q.items[q.i].min and !isUnit(q.items[q.i].atom))
                        .fail
                    else
                        .{ .step = .{ .items = q.items, .i = q.i, .rep = q.rep, .pos = x.pos, .cont = q.next } },
                    .close => |c| blk: {
                        try m.push(.{ .restore = .{ .cap = c.cap, .saved = m.caps[c.cap] } });
                        m.caps[c.cap] = .{ c.start, x.pos };
                        break :blk .{ .resume_ = .{ .cont = c.next, .pos = x.pos } };
                    },
                },
                .fail => try m.backtrack() orelse return null,
            };
        }
    }

    fn backtrack(m: *Machine) Error!?State {
        while (m.stack.pop()) |f| {
            if (f.choice == .restore) {
                m.caps[f.choice.restore.cap] = f.choice.restore.saved;
                continue;
            }
            m.conts.shrinkRetainingCapacity(f.nconts);
            return switch (f.choice) {
                .step => |x| .{ .step = x },
                .more => |x| try m.repeat(x),
                .branch => |x| try m.branch(x.items, x.i, x.b, x.pos, x.cont),
                .units => |x| try m.unitsAgain(x.items, x.i, x.rep, x.start, x.p, x.n, x.cont),
                .restore => unreachable,
            };
        }
        return null;
    }

    /// Match `items[i..]` where the item at `i` has already matched `rep` times.
    /// Greedy tries one more repetition before settling for fewer; lazy inverts
    /// only that order, so the set of reachable matches is the same.
    fn step(m: *Machine, x: StepAt) Error!State {
        if (x.i == x.items.len) return .{ .resume_ = .{ .cont = x.cont, .pos = x.pos } };
        const it = x.items[x.i];
        if (isUnit(it.atom)) return m.units(x);
        const next: StepAt = .{ .items = x.items, .i = x.i + 1, .rep = 0, .pos = x.pos, .cont = x.cont };
        if (it.lazy and x.rep >= it.min) {
            if (x.rep < it.max) try m.push(.{ .more = x });
            return .{ .step = next };
        }
        if (x.rep < it.max) {
            if (x.rep >= it.min) try m.push(.{ .step = next });
            return m.repeat(x);
        }
        return if (x.rep >= it.min) .{ .step = next } else .fail;
    }

    /// One more repetition of the group or anchor at `items[i]`.
    fn repeat(m: *Machine, x: StepAt) Error!State {
        const k = try m.cont(.{ .seq = .{ .items = x.items, .i = x.i, .rep = x.rep + 1, .start = x.pos, .next = x.cont } });
        return switch (x.items[x.i].atom) {
            .bol => if (x.pos == 0) .{ .resume_ = .{ .cont = k, .pos = x.pos } } else .fail,
            .eol => if (x.pos == m.s.len) .{ .resume_ = .{ .cont = k, .pos = x.pos } } else .fail,
            .boundary => |edge| if (wordEdge(m.s, x.pos) == edge) .{ .resume_ = .{ .cont = k, .pos = x.pos } } else .fail,
            .group => m.branch(x.items, x.i, 0, x.pos, k),
            else => unreachable,
        };
    }

    fn branch(m: *Machine, items: []const Item, i: usize, b: usize, pos: usize, k: u32) Error!State {
        const g = items[i].atom.group;
        if (b + 1 < g.alt.len) try m.push(.{ .branch = .{ .items = items, .i = i, .b = b + 1, .pos = pos, .cont = k } });
        const next = if (g.cap) |ci| try m.cont(.{ .close = .{ .cap = ci, .start = pos, .next = k } }) else k;
        return .{ .step = .{ .items = g.alt[b], .i = 0, .rep = 0, .pos = pos, .cont = next } };
    }

    /// A repeated single-unit atom (literal, `.`, class) walked in a loop, one choice
    /// point for all its repetitions: greedy takes every unit it can, then gives them
    /// back one at a time; lazy takes one more only when the rest fails.
    fn units(m: *Machine, x: StepAt) Error!State {
        const it = x.items[x.i];
        var n = x.rep;
        var p = x.pos;
        const want = if (it.lazy) it.min else it.max;
        while (n < want) {
            p = unitMatch(it.atom, m.s, p) orelse break;
            n += 1;
        }
        if (n < it.min) return .fail;
        const again = if (it.lazy) n < it.max else n > x.rep and n > it.min;
        if (again) try m.push(.{ .units = .{ .items = x.items, .i = x.i, .rep = x.rep, .start = x.pos, .p = p, .n = n, .cont = x.cont } });
        return .{ .step = .{ .items = x.items, .i = x.i + 1, .rep = 0, .pos = p, .cont = x.cont } };
    }

    fn unitsAgain(m: *Machine, items: []const Item, i: usize, rep: u32, start: usize, p0: usize, n0: u32, k: u32) Error!State {
        const it = items[i];
        const p = if (it.lazy) unitMatch(it.atom, m.s, p0) orelse return .fail else unitBefore(m.s, start, p0);
        const n = if (it.lazy) n0 + 1 else n0 - 1;
        const again = if (it.lazy) n < it.max else n > rep and n > it.min;
        if (again) try m.push(.{ .units = .{ .items = items, .i = i, .rep = rep, .start = start, .p = p, .n = n, .cont = k } });
        return .{ .step = .{ .items = items, .i = i + 1, .rep = 0, .pos = p, .cont = k } };
    }
};

fn isUnit(a: Atom) bool {
    return switch (a) {
        .lit, .any, .class => true,
        else => false,
    };
}

/// Where a single-unit atom ends when it matches at `pos`. Inline: it runs once a
/// character of every repeat, and left a call (as it was once `find` grew its
/// start prefilters) it made class patterns such as `[A-Z]+` about 40% slower.
inline fn unitMatch(a: Atom, s: []const u8, pos: usize) ?usize {
    if (pos >= s.len) return null;
    const u = unitAt(s, pos);
    const ok = switch (a) {
        .lit => |c| u.cp == c,
        .any => true,
        .class => |cl| cl.has(u.cp),
        else => unreachable,
    };
    return if (ok) pos + u.len else null;
}

const Parser = struct {
    src: []const u8,
    i: usize = 0,
    gpa: std.mem.Allocator,
    ngroup: u8 = 1,
    icase: bool = false,
    depth: usize = 0,
    why: Why = .{},

    /// How deep groups may nest: the parse, and the match after it, recurse per
    /// level, so a pattern from data nested deeper fails rather than overflow the stack.
    const max_depth = 128;

    /// `BadPattern`, with what is refused and the `len` bytes from `at` it is noted.
    fn refuse(self: *Parser, what: What, at: usize, len: usize) Error {
        self.why = .{ .what = what, .at = at, .len = @min(len, self.src.len -| at) };
        return Error.BadPattern;
    }

    fn parseAlt(self: *Parser) Error![]const []const Item {
        var branches = std.array_list.Managed([]const Item).init(self.gpa);
        try branches.append(try self.parseSeq());
        while (self.i < self.src.len and self.src[self.i] == '|') {
            self.i += 1;
            try branches.append(try self.parseSeq());
        }
        return branches.toOwnedSlice();
    }

    fn parseSeq(self: *Parser) Error![]const Item {
        var items = std.array_list.Managed(Item).init(self.gpa);
        while (self.i < self.src.len and self.src[self.i] != '|' and self.src[self.i] != ')') {
            var it = Item{ .atom = try self.parseAtom() };
            const quant = self.i;
            var quantified = false;
            if (self.i < self.src.len) switch (self.src[self.i]) {
                '*' => {
                    it.min = 0;
                    it.max = std.math.maxInt(u32);
                    self.i += 1;
                    quantified = true;
                },
                '+' => {
                    it.min = 1;
                    it.max = std.math.maxInt(u32);
                    self.i += 1;
                    quantified = true;
                },
                '?' => {
                    it.min = 0;
                    it.max = 1;
                    self.i += 1;
                    quantified = true;
                },
                '{' => {
                    try self.parseCount(&it);
                    quantified = true;
                },
                else => {},
            };
            if (quantified and self.i < self.src.len and self.src[self.i] == '?') {
                it.lazy = true;
                self.i += 1;
            }
            if (quantified and self.i < self.src.len and std.mem.indexOfScalar(u8, "*+?{", self.src[self.i]) != null) {
                if (self.src[self.i] == '+' and !it.lazy) return self.refuse(.possessive, quant, self.i + 1 - quant);
                return self.refuse(.repeated_quantifier, self.i, 1);
            }
            try items.append(it);
        }
        return items.toOwnedSlice();
    }

    fn parseCount(self: *Parser, it: *Item) Error!void {
        const open = self.i;
        self.i += 1;
        const min = (try self.parseCountNum(open)) orelse return self.refuse(.bad_count, open, self.i + 1 - open);
        var max = min;
        if (self.i < self.src.len and self.src[self.i] == ',') {
            self.i += 1;
            max = (try self.parseCountNum(open)) orelse std.math.maxInt(u32);
        }
        if (self.i >= self.src.len or self.src[self.i] != '}') return self.refuse(.bad_count, open, self.i + 1 - open);
        self.i += 1;
        if (min > max) return self.refuse(.reversed_count, open, self.i - open);
        it.min = min;
        it.max = max;
    }

    fn parseCountNum(self: *Parser, open: usize) Error!?u32 {
        const start = self.i;
        var n: u64 = 0;
        while (self.i < self.src.len and self.src[self.i] >= '0' and self.src[self.i] <= '9') : (self.i += 1) {
            const d: u64 = self.src[self.i] - '0';
            n = n * 10 + d;
            if (n > std.math.maxInt(u32)) return self.refuse(.count_too_large, open, self.i + 1 - open);
        }
        if (self.i == start) return null;
        const v: u32 = @intCast(n);
        return v;
    }

    fn parseAtom(self: *Parser) Error!Atom {
        const c = self.src[self.i];
        self.i += 1;
        switch (c) {
            '^' => return .bol,
            '$' => return .eol,
            '.' => return .any,
            '(' => {
                const open = self.i - 1;
                var cap: ?u8 = null;
                if (self.i + 1 < self.src.len and self.src[self.i] == '?' and self.src[self.i + 1] == ':') {
                    self.i += 2;
                } else if (self.i < self.src.len and self.src[self.i] == '?') {
                    return self.refuseGroup(open);
                } else {
                    if (self.ngroup >= max_groups) return self.refuse(.too_many_groups, open, 1);
                    cap = self.ngroup;
                    self.ngroup += 1;
                }
                if (self.depth >= max_depth) return Error.PatternTooComplex;
                self.depth += 1;
                const alt = try self.parseAlt();
                self.depth -= 1;
                if (self.i >= self.src.len or self.src[self.i] != ')') return self.refuse(.unclosed_group, open, 1);
                self.i += 1;
                return .{ .group = .{ .alt = alt, .cap = cap } };
            },
            '[' => return .{ .class = try self.parseClass() },
            '{', '*', '+', '?' => return self.refuse(.nothing_to_repeat, self.i - 1, 1),
            '\\' => {
                if (self.i >= self.src.len) return self.refuse(.trailing_backslash, self.i - 1, 1);
                const e = self.src[self.i];
                if (e >= 0x80) return .{ .lit = self.unit() };
                self.i += 1;
                if (e == 'x') return self.literal(try self.hexEscape(self.i - 2));
                return escapeAtom(e) orelse return self.refuseEscape(self.i - 2);
            },
            else => {
                if (c >= 0x80) {
                    self.i -= 1;
                    return .{ .lit = self.unit() };
                }
                return self.literal(c);
            },
        }
    }

    /// The atom matching `c`, either case of an ASCII letter under `icase`.
    fn literal(self: *Parser, c: u21) Atom {
        if (!self.icase or c >= 0x80 or !std.ascii.isAlphabetic(@intCast(c))) return .{ .lit = c };
        var cl = Class{};
        cl.set(std.ascii.toLower(@intCast(c)));
        cl.set(std.ascii.toUpper(@intCast(c)));
        return .{ .class = cl };
    }

    /// The character a `\x` escape names, its `x` consumed, its backslash at `at`:
    /// `\xHH`, two hex digits, or `\x{H…}`, one to six, a code point as RE2 and PCRE
    /// read them, not a byte.
    fn hexEscape(self: *Parser, at: usize) Error!u21 {
        const braced = self.i < self.src.len and self.src[self.i] == '{';
        const lo = self.i + @intFromBool(braced);
        var hi = lo;
        while (hi < self.src.len and hi - lo < 6 and hex.digit(self.src[hi]) != null) hi += 1;
        if (braced) {
            if (hi == lo or hi >= self.src.len or self.src[hi] != '}') return self.refuse(.bad_hex, at, hi + 1 - at);
        } else if (hi - lo < 2) return self.refuse(.bad_hex, at, hi + 1 - at) else hi = lo + 2;
        const span = hi + @intFromBool(braced) - at;
        const cp = hex.int(u21, self.src[lo..hi]) orelse return self.refuse(.bad_hex, at, span);
        if (cp > 0x10FFFF or (cp >= 0xD800 and cp <= 0xDFFF)) return self.refuse(.bad_hex, at, span);
        self.i = hi + @intFromBool(braced);
        return cp;
    }

    /// The group opening `(?` at `open` names, other than `(?:`, refused.
    fn refuseGroup(self: *Parser, open: usize) Error {
        const rest = self.src[open + 2 ..];
        const Lead = struct { []const u8, What };
        for ([_]Lead{
            .{ "=", .lookahead },    .{ "!", .negative_lookahead }, .{ "<=", .lookbehind },    .{ "<!", .negative_lookbehind },
            .{ ">", .atomic_group }, .{ "#", .comment },            .{ "P=", .backreference },
        }) |l| {
            if (std.mem.startsWith(u8, rest, l[0])) return self.refuse(l[1], open, 2 + l[0].len);
        }
        if (std.mem.startsWith(u8, rest, "<") or std.mem.startsWith(u8, rest, "P<") or std.mem.startsWith(u8, rest, "'")) {
            const close = std.mem.indexOfAny(u8, rest, ">'") orelse 0;
            return self.refuse(.named_group, open, 3 + close);
        }
        var k: usize = 0;
        while (k < rest.len and (std.ascii.isAlphabetic(rest[k]) or rest[k] == '-')) k += 1;
        if (k > 0 and k < rest.len and (rest[k] == ')' or rest[k] == ':')) return self.refuse(.inline_flags, open, 3 + k);
        return self.refuse(.group_syntax, open, 3);
    }

    /// The letter or digit escape at `at` that `escapeAtom` does not read, refused.
    fn refuseEscape(self: *Parser, at: usize) Error {
        const e = self.src[at + 1];
        return switch (e) {
            '1'...'9', 'k' => self.refuse(.backreference, at, 2),
            'A', 'z', 'Z', 'G' => self.refuse(.anchor, at, 2),
            'p', 'P' => self.refuse(.unicode_class, at, if (at + 2 < self.src.len and self.src[at + 2] == '{') (std.mem.indexOfScalarPos(u8, self.src, at, '}') orelse self.src.len) + 1 - at else 3),
            'Q', 'E' => self.refuse(.quoting, at, 2),
            else => self.refuse(.escape, at, 2),
        };
    }

    /// The pattern's unit at `i`, consumed.
    fn unit(self: *Parser) u21 {
        const u = unitAt(self.src, self.i);
        self.i += u.len;
        return u.cp;
    }

    fn parseClass(self: *Parser) Error!Class {
        const open = self.i - 1;
        var cl = Class{};
        var ranges = std.array_list.Managed([2]u21).init(self.gpa);
        if (self.i < self.src.len and self.src[self.i] == '^') {
            cl.neg = true;
            self.i += 1;
        }
        var first = true;
        while (self.i < self.src.len and (self.src[self.i] != ']' or first)) {
            first = false;
            var lo: u21 = undefined;
            if (self.src[self.i] == '[' and self.i + 1 < self.src.len and self.src[self.i + 1] == ':') {
                if (std.mem.indexOfPos(u8, self.src, self.i + 2, ":]")) |end| return self.refuse(.posix_class, self.i, end + 2 - self.i);
            }
            if (self.src[self.i] == '\\' and self.i + 1 < self.src.len and self.src[self.i + 1] < 0x80) {
                const e = self.src[self.i + 1];
                self.i += 2;
                if (e == 'x') {
                    lo = try self.hexEscape(self.i - 2);
                } else switch (escapeAtom(e) orelse return self.refuseEscape(self.i - 2)) {
                    .class => |sub| {
                        for (0..256) |b| {
                            if (sub.has(@intCast(b))) cl.set(@intCast(b));
                        }
                        if (sub.neg) try ranges.append(.{ 256, std.math.maxInt(u21) });
                        continue;
                    },
                    .lit => |l| lo = l,
                    .any, .bol, .eol, .boundary, .group => return self.refuse(.class_escape, self.i - 2, 2),
                }
            } else {
                if (self.src[self.i] == '\\') {
                    self.i += 1;
                    if (self.i >= self.src.len) return self.refuse(.trailing_backslash, self.i - 1, 1);
                }
                lo = self.unit();
            }
            var hi = lo;
            if (self.i + 1 < self.src.len and self.src[self.i] == '-' and self.src[self.i + 1] != ']') {
                self.i += 1;
                hi = self.unit();
            }
            var b: u21 = lo;
            while (b <= hi and b < 256) : (b += 1) cl.set(@intCast(b));
            if (hi >= 256 and hi >= lo) try ranges.append(.{ @max(lo, 256), hi });
        }
        if (self.i >= self.src.len) return self.refuse(.unclosed_class, open, 1);
        self.i += 1;
        cl.ranges = try ranges.toOwnedSlice();
        if (self.icase) for ('a'..'z' + 1) |lc| {
            const l: u8 = @intCast(lc);
            const u = std.ascii.toUpper(l);
            const in = (cl.bits[l >> 3] >> @intCast(l & 7)) & 1 != 0 or (cl.bits[u >> 3] >> @intCast(u & 7)) & 1 != 0;
            if (in) {
                cl.set(l);
                cl.set(u);
            }
        };
        return cl;
    }
};

/// The atom an escape names; null for a letter or digit outside the supported set,
/// which is refused rather than read as the character: `\1` would otherwise match
/// a literal `1` and `\A` an `A`.
fn escapeAtom(e: u8) ?Atom {
    var cl = Class{};
    switch (e) {
        'b' => return .{ .boundary = true },
        'B' => return .{ .boundary = false },
        'd', 'D' => {
            for ('0'..'9' + 1) |b| cl.set(@intCast(b));
            cl.neg = e == 'D';
        },
        'w', 'W' => {
            for ('a'..'z' + 1) |b| cl.set(@intCast(b));
            for ('A'..'Z' + 1) |b| cl.set(@intCast(b));
            for ('0'..'9' + 1) |b| cl.set(@intCast(b));
            cl.set('_');
            cl.neg = e == 'W';
        },
        's', 'S' => {
            for ([_]u8{ ' ', '\t', '\n', '\r', 11, 12 }) |b| cl.set(b);
            cl.neg = e == 'S';
        },
        'n' => return .{ .lit = '\n' },
        't' => return .{ .lit = '\t' },
        'r' => return .{ .lit = '\r' },
        else => {
            if (std.ascii.isAlphanumeric(e)) return null;
            return .{ .lit = e };
        },
    }
    return .{ .class = cl };
}

/// `regexp_replace` without the global flag: `\1`..`\9` in `repl` expand to
/// captures, `\0` to the whole match.
pub fn replaceFirstRe(
    out: std.mem.Allocator,
    re: Regex,
    s: []const u8,
    repl: []const u8,
) Error![]const u8 {
    return replaceRe(out, re, s, repl, false);
}

/// Every non-overlapping match replaced, left to right; after an empty match the
/// next character is copied, so the scan always advances.
pub fn replaceAllRe(
    out: std.mem.Allocator,
    re: Regex,
    s: []const u8,
    repl: []const u8,
) Error![]const u8 {
    return replaceRe(out, re, s, repl, true);
}

fn replaceRe(out: std.mem.Allocator, re: Regex, s: []const u8, repl: []const u8, all: bool) Error![]const u8 {
    var caps: Captures = undefined;
    var buf = std.array_list.Managed(u8).init(out);
    var at: usize = 0;
    var replaced = false;
    while (at <= s.len) {
        const span = (try re.find(s, at, &caps)) orelse break;
        replaced = true;
        try buf.appendSlice(s[at..span[0]]);
        try expandReplacement(&buf, s, repl, &caps);
        at = span[1];
        if (!all) break;
        if (span[0] == span[1]) {
            const n: usize = if (at < s.len) unitAt(s, at).len else 1;
            if (at < s.len) try buf.appendSlice(s[at..][0..n]);
            at += n;
        }
    }
    if (!replaced) return s;
    if (at < s.len) try buf.appendSlice(s[at..]);
    return buf.toOwnedSlice();
}

fn expandReplacement(buf: *std.array_list.Managed(u8), s: []const u8, repl: []const u8, caps: *const Captures) Error!void {
    var i: usize = 0;
    while (i < repl.len) : (i += 1) {
        if (repl[i] == '\\' and i + 1 < repl.len and repl[i + 1] >= '0' and repl[i + 1] <= '9') {
            const g = repl[i + 1] - '0';
            if (caps[g]) |c| try buf.appendSlice(s[c[0]..c[1]]);
            i += 1;
        } else {
            try buf.append(repl[i]);
        }
    }
}

test "regex: literals, classes, anchors, groups" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    var re = try Regex.compile(a, "^ab+c$");
    try std.testing.expect((try re.find("abbbc", 0, &caps)) != null);
    try std.testing.expect((try re.find("ac", 0, &caps)) == null);

    re = try Regex.compile(a, "[a-z]+[0-9]");
    try std.testing.expect((try re.find("xyz7", 0, &caps)) != null);
    try std.testing.expect((try re.find("XYZ7", 0, &caps)) == null);

    re = try Regex.compile(a, "a|bc");
    try std.testing.expect((try re.find("zzbc", 0, &caps)) != null);

    re = try Regex.compile(a, "x(b+)(c?)d");
    try std.testing.expectEqual(@as(?[2]usize, .{ 1, 6 }), try re.find("zxbbbd", 0, &caps));
    try std.testing.expectEqual(@as(?[2]usize, .{ 1, 6 }), caps[0]);
    try std.testing.expectEqual(@as(?[2]usize, .{ 2, 5 }), caps[1]);
    try std.testing.expectEqual(@as(?[2]usize, .{ 5, 5 }), caps[2]);
}

test "regex: the ClickBench host-extraction pattern" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const pat = "^https?://(?:www\\.)?([^/]+)/.*$";

    const got = try replaceFirstRe(std.testing.allocator, try Regex.compile(ar.allocator(), pat), "http://www.example.com/a/b", "\\1");
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualStrings("example.com", got);

    const got2 = try replaceFirstRe(std.testing.allocator, try Regex.compile(ar.allocator(), pat), "https://sub.host.org/x", "\\1");
    defer std.testing.allocator.free(got2);
    try std.testing.expectEqualStrings("sub.host.org", got2);
}

test "regex: counted quantifiers" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    var re = try Regex.compile(a, "^a{3}$");
    try std.testing.expect((try re.find("aaa", 0, &caps)) != null);
    try std.testing.expect((try re.find("aa", 0, &caps)) == null);

    re = try Regex.compile(a, "a{2,}");
    try std.testing.expectEqual([2]usize{ 0, 4 }, (try re.find("aaaa", 0, &caps)).?);

    re = try Regex.compile(a, "a{2,3}");
    try std.testing.expectEqual([2]usize{ 0, 3 }, (try re.find("aaaa", 0, &caps)).?);

    re = try Regex.compile(a, "(ab){2}");
    try std.testing.expectEqual([2]usize{ 0, 4 }, (try re.find("abab", 0, &caps)).?);
    try std.testing.expect((try re.find("ab", 0, &caps)) == null);
}

test "regex: lazy quantifiers" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    var re = try Regex.compile(a, "a+?");
    try std.testing.expectEqual([2]usize{ 0, 1 }, (try re.find("aaa", 0, &caps)).?);

    re = try Regex.compile(a, "a*?b");
    try std.testing.expectEqual([2]usize{ 0, 3 }, (try re.find("aab", 0, &caps)).?);

    re = try Regex.compile(a, "ab??");
    try std.testing.expectEqual([2]usize{ 0, 1 }, (try re.find("ab", 0, &caps)).?);

    re = try Regex.compile(a, "a{2,4}?");
    try std.testing.expectEqual([2]usize{ 0, 2 }, (try re.find("aaaa", 0, &caps)).?);

    re = try Regex.compile(a, "<(.*?)>");
    try std.testing.expectEqual([2]usize{ 0, 3 }, (try re.find("<x><y>", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 1, 2 }, caps[1].?);
}

test "regex: malformed quantifiers are rejected" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const bad = [_][]const u8{ "a{", "a{}", "a{2", "a{2,1}", "a{x}", "a{,3}", "a*??", "a**", "a*+", "{2}" };
    for (bad) |pat| {
        try std.testing.expectError(Error.BadPattern, Regex.compile(a, pat));
    }
}

test "regex: a backreference or an unknown letter escape is refused, a punctuation escape is literal" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][]const u8{ "(a)\\1", "\\Aa", "a\\z", "[\\b]", "[\\B]" }) |pat| {
        try std.testing.expectError(Error.BadPattern, Regex.compile(a, pat));
    }
    var caps: Captures = undefined;
    const re = try Regex.compile(a, "\\.\\$\\\\\\-");
    try std.testing.expectEqual([2]usize{ 0, 4 }, (try re.find(".$\\-", 0, &caps)).?);
}

test "regex: \\xHH and \\x{H..} name a code point, in a class and out, folded under icase, and a malformed one is refused" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    var re = try Regex.compile(a, "^\\x41\\x{42}c$");
    try std.testing.expect((try re.find("ABc", 0, &caps)) != null);
    re = try Regex.compile(a, "^\\x411$");
    try std.testing.expect((try re.find("A1", 0, &caps)) != null);
    re = try Regex.compile(a, "^[\\x30-\\x39\\x{e9}]+$");
    try std.testing.expect((try re.find("09\u{e9}5", 0, &caps)) != null);
    try std.testing.expect((try re.find("0a", 0, &caps)) == null);
    re = try Regex.compile(a, "\\x{20AC}");
    try std.testing.expectEqual([2]usize{ 1, 4 }, (try re.find("x\u{20ac}", 0, &caps)).?);
    re = try Regex.compileOpts(a, "^\\x61$", .{ .icase = true });
    try std.testing.expect((try re.find("A", 0, &caps)) != null);
    for ([_][]const u8{ "\\x", "\\x4", "\\xg1", "\\x{}", "\\x{41", "\\x{110000}", "\\x{d800}", "[\\x4]" }) |pat| {
        try std.testing.expectError(Error.BadPattern, Regex.compile(a, pat));
    }
}

test "regex: characters are UTF-8 code points, a stray byte one of its own" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    var re = try Regex.compile(a, "^a.ão$");
    try std.testing.expect((try re.find("ação", 0, &caps)) != null);
    re = try Regex.compile(a, "[ç]");
    try std.testing.expectEqual([2]usize{ 1, 3 }, (try re.find("ação", 0, &caps)).?);
    re = try Regex.compile(a, "^[à-ú]+$");
    try std.testing.expect((try re.find("çãé", 0, &caps)) != null);
    try std.testing.expect((try re.find("çaé", 0, &caps)) == null);
    re = try Regex.compile(a, "^ç{2}€?$");
    try std.testing.expect((try re.find("çç€", 0, &caps)) != null);
    re = try Regex.compile(a, "^[^a]$");
    try std.testing.expect((try re.find("€", 0, &caps)) != null);
    try std.testing.expect((try re.find("\xff", 0, &caps)) != null);
    re = try Regex.compile(a, "^.{3}$");
    try std.testing.expect((try re.find("a\xffç", 0, &caps)) != null);
    re = try Regex.compile(a, "\\W+");
    try std.testing.expectEqual([2]usize{ 1, 6 }, (try re.find("aç€b", 0, &caps)).?);
    re = try Regex.compile(a, "^.*ç");
    try std.testing.expectEqual([2]usize{ 0, 7 }, (try re.find("éçxç", 0, &caps)).?);
    re = try Regex.compile(a, "^(.+)€\xffx$");
    try std.testing.expectEqual([2]usize{ 0, 9 }, (try re.find("€a€\xffx", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 0, 4 }, caps[1].?);
    try std.testing.expectEqualStrings("-é-ç-", try replaceAllRe(a, try Regex.compile(a, "x*"), "éç", "-"));
}

test "regex: no match leaves the subject alone" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const got = try replaceFirstRe(std.testing.allocator, try Regex.compile(ar.allocator(), "^x(y)z$"), "plain", "\\1");
    try std.testing.expectEqualStrings("plain", got);
}

test "regex: a pathological pattern ends in one pass on the DFA, and gives up on the backtracker instead of hanging" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    const re = try Regex.compile(a, "(a|aa)+b");
    try std.testing.expect((try re.find("a" ** 40 ++ "cb", 0, &caps)) == null);
    try std.testing.expect(!try re.matches("a" ** 40 ++ "cb"));
    try std.testing.expect((try re.find("a" ** 40 ++ "c", 0, &caps)) == null);
    try std.testing.expectEqual([2]usize{ 0, 41 }, (try re.find("a" ** 40 ++ "b", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 39, 40 }, caps[1].?);
    const slow = try Regex.compile(a, "(a|aa|)+b");
    try std.testing.expect(slow.lazy == null);
    try std.testing.expectError(Error.PatternTooComplex, slow.find("a" ** 40 ++ "cb", 0, &caps));

    const deep = try Regex.compile(a, "a{1,1000000}b");
    try std.testing.expectError(Error.PatternTooComplex, deep.find("a" ** 100_000 ++ "cb", 0, &caps));
    try std.testing.expect((try deep.find("a" ** 100_000, 0, &caps)) == null);

    const n = 100_000;
    const run = "a" ** n;
    const plain = try Regex.compile(a, "[a-z]+9");
    const hit = run ++ "9";
    try std.testing.expectEqual([2]usize{ 0, n + 1 }, (try plain.find(hit, 0, &caps)).?);
    try std.testing.expect((try plain.find(hit[0..2000], 0, &caps)) == null);
    for ([_][]const u8{ "^a+$", "^a+?$", "^.*$", "^[^b]{2,}$" }) |pat| {
        const re2 = try Regex.compile(a, pat);
        try std.testing.expectEqual([2]usize{ 0, n }, (try re2.find(run, 0, &caps)).?);
    }
    const grp = try Regex.compile(a, "^(a)+$");
    try std.testing.expectEqual([2]usize{ 0, n }, (try grp.find(run, 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ n - 1, n }, caps[1].?);
    const alt = try Regex.compile(a, "^(?:a|b)*?(a)$");
    try std.testing.expectEqual([2]usize{ 0, n }, (try alt.find(run, 0, &caps)).?);
    const huge = try std.testing.allocator.alloc(u8, Machine.max_frames);
    defer std.testing.allocator.free(huge);
    @memset(huge, 'a');
    try std.testing.expectError(Error.PatternTooComplex, grp.find(huge, 0, &caps));

    const long = "b" ** 200_000 ++ "zq";
    const lit = try Regex.compile(a, "zq");
    try std.testing.expectEqual([2]usize{ 200_000, 200_002 }, (try lit.find(long, 0, &caps)).?);
}

test "regex: a leading .* tries one start, so a long non-matching subject stays linear" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    const line = "2026-10-22 12:00:01 INFO request served in 12ms from cache\n";
    const text = line ** 1000;
    for ([_][]const u8{ ".*timeout", ".*foo.*", ".+?timeout", ".{2,}timeout" }) |pat| {
        const re = try Regex.compile(a, pat);
        try std.testing.expect((try re.find(text, 0, &caps)) == null);
    }
    const hit = try Regex.compile(a, ".*(cache)");
    try std.testing.expectEqual([2]usize{ 3, line.len - 1 }, (try hit.find(line, 3, &caps)).?);
    try std.testing.expectEqual([2]usize{ line.len - 6, line.len - 1 }, caps[1].?);
    const mixed = try Regex.compile(a, ".*z|ca");
    try std.testing.expectEqual([2]usize{ line.len - 6, line.len - 4 }, (try mixed.find(line, 0, &caps)).?);
}

test "regex: groups nested past 128 deep are too complex, not a stack overflow" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;
    const deep = try std.mem.concat(a, u8, &.{ "(?:" ** 30_000, "a", ")" ** 30_000 });
    try std.testing.expectError(Error.PatternTooComplex, Regex.compile(a, deep));
    const ok = try std.mem.concat(a, u8, &.{ "(?:" ** 100, "a", ")" ** 100 });
    const re = try Regex.compile(a, ok);
    try std.testing.expectEqual([2]usize{ 0, 1 }, (try re.find("a", 0, &caps)).?);
}

test "regex: a repetition of a group that matches nothing ends the loop" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    try std.testing.expectEqual([2]usize{ 0, 3 }, (try (try Regex.compile(a, "^(a*)*b$")).find("aab", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 0, 3 }, (try (try Regex.compile(a, "(a|)+b")).find("aab", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 0, 0 }, (try (try Regex.compile(a, "^(a?){2}$")).find("", 0, &caps)).?);
    try std.testing.expect((try (try Regex.compile(a, "^(a*)+$")).find("aab", 0, &caps)) == null);
}

test "regex: icase folds literals and classes, a negated class included; replaceAllRe advances past empty matches" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;

    var re = try Regex.compileOpts(a, "hello", .{ .icase = true });
    try std.testing.expect((try re.find("say HeLLo", 0, &caps)) != null);
    re = try Regex.compileOpts(a, "[a-c]+", .{ .icase = true });
    try std.testing.expectEqual([2]usize{ 0, 3 }, (try re.find("AbC", 0, &caps)).?);
    re = try Regex.compileOpts(a, "[^a-z]", .{ .icase = true });
    try std.testing.expect((try re.find("ABC", 0, &caps)) == null);
    re = try Regex.compile(a, "hello");
    try std.testing.expect((try re.find("HELLO", 0, &caps)) == null);

    try std.testing.expectEqualStrings("a+b+c", try replaceAllRe(a, try Regex.compile(a, "-"), "a-b-c", "+"));
    try std.testing.expectEqualStrings("-a-b-c-", try replaceAllRe(a, try Regex.compile(a, "x*"), "abc", "-"));
    try std.testing.expectEqualStrings("a[1][2]", try replaceAllRe(a, try Regex.compile(a, "(\\d)"), "a12", "[\\1]"));
    try std.testing.expectEqualStrings("a+b-c", try replaceFirstRe(a, try Regex.compile(a, "-"), "a-b-c", "+"));
    try std.testing.expectEqualStrings("abc", try replaceAllRe(a, try Regex.compile(a, "z"), "abc", "+"));

    try std.testing.expectEqual(Flags{ .global = true, .icase = true }, parseFlags("gi").?);
    try std.testing.expect(parseFlags("gx") == null);
}

test "regex: the start prefilters find the match, and the captures, the plain search finds" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const patterns = [_][]const u8{
        "special.*requests", "pinto beans", "^furiously [a-z]+ ", "[0-9]",   "blithely|quickly",
        "ab|ac",             "abc|abd|ab",  "a?bc",               "(ab)+c",  "x*y",
        "^a|b",              "é+",         "[é-ü]x",           "[^a]b",   "",
        "a$",                "(?:ab|ac)d",  "c(a|b)",             "ab.*?ba", "^$",
        ".*z",               "[a-c]{2,}d",  "éa|éb",            "\\.a",    "a+",
        "^ab",               "ab$",         "^éa$",              "^",       "$",
        "^furiously",        "c d",         "[\\W]",              "[\\S]b",  "\\bab",
        "\\Bc|\\ba",         "[^\\d]+",
    };
    const pieces = [_][]const u8{ "a", "b", "c", "d", "x", "y", "z", " ", ".", "é", "ü", "\xff", "\xc3", "\x80", "0", "special", "requests", "pinto beans", "furiously ", "blithely", "quickly" };
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rnd = prng.random();
    for (patterns) |pat| for ([_]bool{ false, true }) |icase| {
        const re = Regex.compileOpts(a, pat, .{ .icase = icase }) catch |e| {
            std.debug.print("{s}: {s}\n", .{ pat, @errorName(e) });
            return e;
        };
        var plain = re;
        plain.anchored = false;
        plain.prefix = "";
        plain.need = "";
        plain.whole = null;
        plain.first = null;
        plain.lazy = null;
        for (0..400) |_| {
            var s = std.ArrayList(u8).empty;
            for (0..rnd.uintLessThan(usize, 8)) |_| try s.appendSlice(a, pieces[rnd.uintLessThan(usize, pieces.len)]);
            for ([_]usize{ 0, 1, 3 }) |from| {
                if (from > s.items.len) continue;
                var c1: Captures = undefined;
                var c2: Captures = undefined;
                const got = try re.find(s.items, from, &c1);
                const want = try plain.find(s.items, from, &c2);
                std.testing.expectEqual(want, got) catch |e| {
                    std.debug.print("pattern `{s}` icase {} subject `{s}` from {d}\n", .{ pat, icase, s.items, from });
                    return e;
                };
                if (want != null) try std.testing.expectEqualDeep(c2, c1);
            }
        }
    };
}

test "regex: a pattern of literals alone, perhaps anchored, is matched as bytes; one that captures or folds case is not" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try std.testing.expectEqualStrings("pinto beans", (try Regex.compile(a, "pinto beans")).whole.?.text);
    const fur = (try Regex.compile(a, "^furiously")).whole.?;
    try std.testing.expect(fur.bol and !fur.eol);
    try std.testing.expect((try Regex.compile(a, "^a\\.b$")).whole.?.eol);
    for ([_][]const u8{ "(ab)", "a+", "a|b", "a.b", "^a*" }) |pat| try std.testing.expect((try Regex.compile(a, pat)).whole == null);
    try std.testing.expect((try Regex.compileOpts(a, "ab", .{ .icase = true })).whole == null);
}

test "regex: \\b and \\B stand between a \\w character and another, the ends of the subject counting as neither, an accented letter as no word character" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;
    const Case = struct { []const u8, []const u8, usize, ?[2]usize };
    for ([_]Case{
        .{ "\\bbar\\b", "foo bar", 0, .{ 4, 7 } },
        .{ "\\bbar", "foobar", 0, null },
        .{ "bar\\b", "bars", 0, null },
        .{ "\\Bbar", "foobar", 0, .{ 3, 6 } },
        .{ "\\b", "", 0, null },
        .{ "\\B", "", 0, .{ 0, 0 } },
        .{ "\\b", "  ab", 0, .{ 2, 2 } },
        .{ "\\b", "ab", 1, .{ 2, 2 } },
        .{ "\\B", "a b", 0, null },
        .{ "\\B", "ab", 0, .{ 1, 1 } },
        .{ "\\b\\w+\\b", "ação", 0, .{ 0, 1 } },
        .{ "\\b\\w+\\b", "ação", 1, .{ 5, 6 } },
        .{ "\\bM\\d+\\b", "PARAFUSO M8X1", 0, null },
        .{ "\\bM\\d+\\b", "PARAFUSO M8 X1", 0, .{ 9, 11 } },
        .{ "\\b_x", "a _x", 0, .{ 2, 4 } },
        .{ "(?:\\b[a-z])+", "ab", 0, .{ 0, 1 } },
        .{ "x\\b*y", "xy", 0, .{ 0, 2 } },
    }) |cs| {
        errdefer std.debug.print("`{s}` in `{s}` from {d}\n", .{ cs[0], cs[1], cs[2] });
        try std.testing.expectEqual(cs[3], try (try Regex.compile(a, cs[0])).find(cs[1], cs[2], &caps));
    }
    try std.testing.expectEqualStrings("[x] [y]", try replaceAllRe(a, try Regex.compile(a, "\\b(\\w)\\b"), "x y", "[\\1]"));
    try std.testing.expectEqualStrings("|ab| |c|", try replaceAllRe(a, try Regex.compile(a, "\\b"), "ab c", "|"));
    try std.testing.expect((try (try Regex.compileOpts(a, "\\bFOO\\b", .{ .icase = true })).find("a foo", 0, &caps)) != null);
}

test "regex: a refused pattern names what it holds and where, in characters from 1, clipped around the place when long" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    for ([_][2][]const u8{
        .{ "ab(?<=x)c", "regular expression `ab(?<=x)c`: lookbehind `(?<=` at position 3 is not supported" },
        .{ "(?<!x)", "regular expression `(?<!x)`: negative lookbehind `(?<!` at position 1 is not supported" },
        .{ "a(?=b)", "regular expression `a(?=b)`: lookahead `(?=` at position 2 is not supported" },
        .{ "a(?!b)", "regular expression `a(?!b)`: negative lookahead `(?!` at position 2 is not supported" },
        .{ "(?<year>\\d{4})", "regular expression `(?<year>\\d{4})`: named group `(?<year>` at position 1 is not supported" },
        .{ "(?P<y>a)", "regular expression `(?P<y>a)`: named group `(?P<y>` at position 1 is not supported" },
        .{ "(?i)abc", "regular expression `(?i)abc`: inline flag group `(?i)` at position 1 is not supported" },
        .{ "(?>a)", "regular expression `(?>a)`: atomic group `(?>` at position 1 is not supported" },
        .{ "(?#x)", "regular expression `(?#x)`: comment group `(?#` at position 1 is not supported" },
        .{ "(?", "regular expression `(?`: group `(?` at position 1 is not supported" },
        .{ "(a)\\1", "regular expression `(a)\\1`: backreference `\\1` at position 4 is not supported" },
        .{ "\\Aab", "regular expression `\\Aab`: anchor `\\A` at position 1 is not supported" },
        .{ "\\p{L}+", "regular expression `\\p{L}+`: Unicode class `\\p{L}` at position 1 is not supported" },
        .{ "\\Qa.b\\E", "regular expression `\\Qa.b\\E`: quoting `\\Q` at position 1 is not supported" },
        .{ "ç\\q", "regular expression `ç\\q`: escape `\\q` at position 2 is not supported" },
        .{ "[\\b]", "regular expression `[\\b]`: `\\b` at position 2 is not supported inside a class" },
        .{ "[[:alpha:]]+", "regular expression `[[:alpha:]]+`: POSIX class `[:alpha:]` at position 2 is not supported" },
        .{ "a*+", "regular expression `a*+`: possessive quantifier `*+` at position 2 is not supported" },
        .{ "a{2}+", "regular expression `a{2}+`: possessive quantifier `{2}+` at position 2 is not supported" },
        .{ "*a", "regular expression `*a`: quantifier `*` at position 1 has nothing to repeat" },
        .{ "a|?", "regular expression `a|?`: quantifier `?` at position 3 has nothing to repeat" },
        .{ "a**", "regular expression `a**`: quantifier `*` at position 3 follows another" },
        .{ "a*??", "regular expression `a*??`: quantifier `?` at position 4 follows another" },
        .{ "(ab", "regular expression `(ab`: group `(` at position 1 is not closed" },
        .{ "ab)", "regular expression `ab)`: `)` at position 3 closes no group" },
        .{ "a[bc", "regular expression `a[bc`: class `[` at position 2 is not closed" },
        .{ "a{2", "regular expression `a{2`: count `{2` at position 2 is not `{n}`, `{n,}` or `{n,m}` (`\\{` is a brace)" },
        .{ "a{x}", "regular expression `a{x}`: count `{x` at position 2 is not `{n}`, `{n,}` or `{n,m}` (`\\{` is a brace)" },
        .{ "a{3,1}", "regular expression `a{3,1}`: count `{3,1}` at position 2 has its least past its most" },
        .{ "a{99999999999}", "regular expression `a{99999999999}`: count `{9999999999` at position 2 passes 4294967295" },
        .{ "\\x4", "regular expression `\\x4`: `\\x4` at position 1 is not `\\xHH` or `\\x{H…}` of a character" },
        .{ "\\x{d800}", "regular expression `\\x{d800}`: `\\x{d800}` at position 1 is not `\\xHH` or `\\x{H…}` of a character" },
        .{ "ab\\", "regular expression `ab\\`: `\\` at position 3 ends the pattern" },
        .{ "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)", "regular expression `(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)`: capturing group `(` at position 28 is past the 9 a pattern may hold (write `(?:…)` for a group not extracted)" },
        .{ "abcdefghijklmnopqrstuvwxyz0123456789(?=x)abcdefghijklmnopqrstuvwxyz", "regular expression `…mnopqrstuvwxyz0123456789(?=x)abcdefghijklmnopqrstuv…`: lookahead `(?=` at position 37 is not supported" },
    }) |cs| {
        errdefer std.debug.print("`{s}`\n", .{cs[0]});
        var why: Why = .{};
        try std.testing.expectError(Error.BadPattern, Regex.compileWhy(a, cs[0], .{}, &why));
        var buf: [512]u8 = undefined;
        try std.testing.expectEqualStrings(cs[1], explain(&buf, cs[0], why));
    }
}

/// A random pattern of the vocabulary the engine reads, groups nested at most
/// `depth` deep and capturing at most nine.
fn randomPattern(rnd: std.Random, gpa: std.mem.Allocator, out: *std.ArrayList(u8), depth: u8, caps: *u8) !void {
    const atoms = [_][]const u8{ "a", "b", "c", "l", "y", " ", "é", "_", "1", ".", "\\w", "\\W", "\\d", "\\s", "\\S", "[ab]", "[^a]", "[a-c]", "[é-ü]", "[\\W]", "[^\\s]", "[\\w-]", "\\x{e9}", "ly" };
    const asserts = [_][]const u8{ "\\b", "\\B", "^", "$" };
    const quants = [_][]const u8{ "*", "+", "?", "{2}", "{1,3}", "{0,2}", "{2,}", "{0}" };
    const branches = 1 + @as(usize, if (rnd.uintLessThan(u8, 5) == 0) rnd.uintLessThan(u8, 3) else 0);
    for (0..branches) |b| {
        if (b > 0) try out.append(gpa, '|');
        for (0..rnd.uintLessThan(usize, 5)) |_| {
            const pick = rnd.uintLessThan(u8, 20);
            if (pick < 3) {
                try out.appendSlice(gpa, asserts[rnd.uintLessThan(usize, asserts.len)]);
            } else if (pick < 6 and depth > 0) {
                const capture = caps.* < max_groups - 1 and rnd.boolean();
                if (capture) caps.* += 1;
                try out.appendSlice(gpa, if (capture) "(" else "(?:");
                try randomPattern(rnd, gpa, out, depth - 1, caps);
                try out.append(gpa, ')');
            } else {
                try out.appendSlice(gpa, atoms[rnd.uintLessThan(usize, atoms.len)]);
            }
            if (rnd.boolean()) {
                try out.appendSlice(gpa, quants[rnd.uintLessThan(usize, quants.len)]);
                if (rnd.uintLessThan(u8, 3) == 0) try out.append(gpa, '?');
            }
        }
    }
}

const Walk = union(enum) { found: []const Captures, failed: Error };

/// Every match of `re` in `s` as `regexp_extract_all` walks them, with its
/// captures, or the error that stopped the walk.
fn walkMatches(gpa: std.mem.Allocator, re: Regex, s: []const u8) !Walk {
    var out: std.ArrayList(Captures) = .empty;
    var caps: Captures = undefined;
    var at: usize = 0;
    while (at <= s.len) {
        const span = (re.find(s, at, &caps) catch |e| return .{ .failed = e }) orelse break;
        try out.append(gpa, caps);
        at = span[1];
        if (span[0] == span[1]) at += if (at < s.len) unitAt(s, at).len else 1;
    }
    return .{ .found = out.items };
}

/// `rounds` random patterns, each against random subjects: the DFA's matches,
/// spans and captures, walked as `regexp_extract_all` walks them, and `matches`,
/// against the backtracker's with no prefilter, which may give up where the DFA
/// answers but never the reverse. Returns how many patterns took the DFA.
fn differential(seed: u64, rounds: usize) !usize {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var prng = std.Random.DefaultPrng.init(seed);
    const rnd = prng.random();
    const pieces = [_][]const u8{ "a", "b", "c", "l", "y", "ly", " ", "é", "ü", "_", "1", "\xff", "\x80", "\xc3", "aa", "ab", "-" };
    var on_dfa: usize = 0;
    for (0..rounds) |_| {
        _ = ar.reset(.retain_capacity);
        const a = ar.allocator();
        var pat: std.ArrayList(u8) = .empty;
        var ngroups: u8 = 0;
        try randomPattern(rnd, a, &pat, 2, &ngroups);
        const re = Regex.compileOpts(a, pat.items, .{ .icase = rnd.uintLessThan(u8, 8) == 0 }) catch |e| switch (e) {
            error.BadPattern => continue,
            else => return e,
        };
        if (re.lazy != null) on_dfa += 1;
        var plain = re;
        plain.anchored = false;
        plain.prefix = "";
        plain.need = "";
        plain.whole = null;
        plain.first = null;
        plain.lazy = null;
        for (0..12) |_| {
            var s: std.ArrayList(u8) = .empty;
            for (0..rnd.uintLessThan(usize, 10)) |_| try s.appendSlice(a, pieces[rnd.uintLessThan(usize, pieces.len)]);
            errdefer std.debug.print("pattern `{s}` subject `{s}`\n", .{ pat.items, s.items });
            const want = try walkMatches(a, plain, s.items);
            const got = try walkMatches(a, re, s.items);
            if (want == .failed) continue;
            try std.testing.expect(got == .found);
            try std.testing.expectEqualDeep(want.found, got.found);
            try std.testing.expectEqual(want.found.len > 0, try re.matches(s.items));
            for ([_]usize{ 1, 2 }) |from| {
                if (from > s.items.len) continue;
                var c1: Captures = undefined;
                var c2: Captures = undefined;
                const w = plain.find(s.items, from, &c2) catch continue;
                try std.testing.expectEqual(w, try re.find(s.items, from, &c1));
                if (w != null) try std.testing.expectEqualDeep(c2, c1);
            }
        }
    }
    return on_dfa;
}

test "regex: the DFA finds the matches, spans and captures the backtracker finds, on random patterns and subjects" {
    const on_dfa = try differential(0xdfa5eed, 1500);
    try std.testing.expect(on_dfa > 1000);
}

test "regex: a search whose DFA outgrows its room falls back to the backtracker, and past a few the DFA is left off" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var prng = std.Random.DefaultPrng.init(7);
    const rnd = prng.random();
    const re = try Regex.compile(a, "(?:a|b)*a(?:a|b){9}c");
    var plain = re;
    plain.lazy = null;
    var s: [400]u8 = undefined;
    for (0..12) |k| {
        for (&s) |*c| c.* = if (rnd.boolean()) 'a' else 'b';
        s[s.len - 1] = if (k % 2 == 0) 'c' else 'a';
        var c1: Captures = undefined;
        var c2: Captures = undefined;
        const want = try plain.find(&s, 0, &c2);
        try std.testing.expectEqual(want, try re.find(&s, 0, &c1));
        try std.testing.expectEqual(want != null, try re.matches(&s));
    }
    try std.testing.expect(!re.lazy.?.on());
}

test "regex: \\b before the first character skips to where a match can start, and a class with a stray byte starts at one" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var caps: Captures = undefined;
    const fin = try Regex.compile(a, "\\bfinal\\b");
    try std.testing.expectEqualStrings("final", fin.prefix);
    try std.testing.expectEqual([2]usize{ 10, 15 }, (try fin.find("finally a final word", 0, &caps)).?);
    const ly = try Regex.compile(a, "\\b\\w+ly\\b");
    try std.testing.expect(ly.first.?['q'] and !ly.first.?[' ']);
    try std.testing.expectEqual([2]usize{ 4, 11 }, (try ly.find("the quickly", 0, &caps)).?);
    const stray = try Regex.compile(a, "[\\W]");
    try std.testing.expect(stray.first.?[0x80] and stray.first.?[0xc3]);
    try std.testing.expectEqual([2]usize{ 1, 2 }, (try stray.find("a\x80", 0, &caps)).?);
}
