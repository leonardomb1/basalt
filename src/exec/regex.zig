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
//! `FixedBufferAllocator` over stack memory. Matching is continuation-passing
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
//! Backtracking is worst-case exponential, so every `find` runs under a step
//! budget and gives up with `PatternTooComplex`, an error and never a null, so a
//! pathological pattern cannot read as a non-matching one: `(a|aa)+b` against a
//! run of `a`s doubles its splits per character (28 took 2.5 seconds, 40 would
//! take hours). The allowance has a per-character term so a long subject with a
//! cheap pattern never trips it. A repetition of a group beyond its minimum that matches
//! nothing ends the loop, so `(a*)*` cannot spin.

const std = @import("std");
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

/// `icase` matches a letter in either case, as a literal and inside a class.
pub const Options = struct { icase: bool = false };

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
        return re;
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

    /// The exact literals every branch opens with.
    fn commonPrefix(gpa: std.mem.Allocator, alt: []const []const Item) ![]const u8 {
        if (alt.len == 0) return "";
        var out: std.ArrayList(u8) = .empty;
        var k: usize = 0;
        while (true) : (k += 1) {
            const cp = if (k < alt[0].len) exactLit(alt[0][k]) orelse break else break;
            for (alt[1..]) |b| {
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

    /// The first bytes of what each branch's first item can match, when that item is
    /// a literal or a class that must match once; null for anything else. A class
    /// that takes a stray byte (`[\W]`) adds it, and then holds every lead byte too,
    /// so no character's inside is skipped to.
    fn firstBytes(gpa: std.mem.Allocator, alt: []const []const Item) !?*const [256]bool {
        if (alt.len == 0) return null;
        const set = try gpa.create([256]bool);
        @memset(set, false);
        for (alt) |branch| {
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
        var sfa = std.heap.stackFallback(8 * 1024, std.heap.smp_allocator);
        var m = Machine{ .s = s, .caps = caps, .gpa = sfa.get(), .steps = 10_000_000 + 4 * @as(u64, s.len) };
        defer m.deinit();
        if (self.need.len > 0 and simd.find(s, self.need, from) == null) return null;
        var start = from;
        while (start <= s.len) : (start += if (start < s.len) unitAt(s, start).len else 1) {
            if (self.prefix.len > 0) {
                start = simd.find(s, self.prefix, start) orelse return null;
            } else if (self.first) |set| {
                while (start < s.len and !set[s[start]]) start += 1;
                if (start == s.len) return null;
            }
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
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const pat = "^https?://(?:www\\.)?([^/]+)/.*$";

    const got = try replaceFirstRe(std.testing.allocator, try Regex.compile(fba.allocator(), pat), "http://www.example.com/a/b", "\\1");
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualStrings("example.com", got);

    fba.reset();
    const got2 = try replaceFirstRe(std.testing.allocator, try Regex.compile(fba.allocator(), pat), "https://sub.host.org/x", "\\1");
    defer std.testing.allocator.free(got2);
    try std.testing.expectEqualStrings("sub.host.org", got2);
}

test "regex: counted quantifiers" {
    var buf: [32 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
    var buf: [32 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
    const bad = [_][]const u8{ "a{", "a{}", "a{2", "a{2,1}", "a{x}", "a{,3}", "a*??", "a**", "a*+", "{2}" };
    for (bad) |pat| {
        try std.testing.expectError(Error.BadPattern, Regex.compile(a, pat));
    }
}

test "regex: a backreference or an unknown letter escape is refused, a punctuation escape is literal" {
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
    for ([_][]const u8{ "(a)\\1", "\\Aa", "a\\z", "[\\b]", "[\\B]" }) |pat| {
        try std.testing.expectError(Error.BadPattern, Regex.compile(a, pat));
    }
    var caps: Captures = undefined;
    const re = try Regex.compile(a, "\\.\\$\\\\\\-");
    try std.testing.expectEqual([2]usize{ 0, 4 }, (try re.find(".$\\-", 0, &caps)).?);
}

test "regex: \\xHH and \\x{H..} name a code point, in a class and out, folded under icase, and a malformed one is refused" {
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
    var buf: [8 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const got = try replaceFirstRe(std.testing.allocator, try Regex.compile(fba.allocator(), "^x(y)z$"), "plain", "\\1");
    try std.testing.expectEqualStrings("plain", got);
}

test "regex: a pathological pattern gives up instead of hanging" {
    var buf: [32 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
    var caps: Captures = undefined;

    const re = try Regex.compile(a, "(a|aa)+b");
    try std.testing.expectError(Error.PatternTooComplex, re.find("a" ** 40 ++ "cb", 0, &caps));
    try std.testing.expect((try re.find("a" ** 40 ++ "c", 0, &caps)) == null);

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
    var buf: [32 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
    var buf: [16 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
    var caps: Captures = undefined;

    try std.testing.expectEqual([2]usize{ 0, 3 }, (try (try Regex.compile(a, "^(a*)*b$")).find("aab", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 0, 3 }, (try (try Regex.compile(a, "(a|)+b")).find("aab", 0, &caps)).?);
    try std.testing.expectEqual([2]usize{ 0, 0 }, (try (try Regex.compile(a, "^(a?){2}$")).find("", 0, &caps)).?);
    try std.testing.expect((try (try Regex.compile(a, "^(a*)+$")).find("aab", 0, &caps)) == null);
}

test "regex: icase folds literals and classes, a negated class included; replaceAllRe advances past empty matches" {
    var buf: [32 * 1024]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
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
        "^furiously",        "c d",         "[\\W]",              "[\\S]b",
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
