//! Time zones: the offset from UTC a zone keeps at an instant, from the IANA
//! database basalt carries (`tzdata.bin`, built by `tools/tzdata.py`), or written as
//! a fixed offset (`UTC`, `+03:00`, `-0300`). The database is the binary's own, so a
//! query gives the same answer on any machine, with or without a zoneinfo folder;
//! TZDIR, when set, names a folder whose TZif files (RFC 8536) are read first, for a
//! newer release than the one carried.
//!
//! A zone is its transitions and, past the last, a POSIX TZ rule
//! (`EST5EDT,M3.2.0,M11.1.0`) for every date after the year the data was built;
//! both are read here. Leap seconds are not counted, as a TIMESTAMP does not count
//! them. The carried database is inflated on first use, and a zone is decoded once
//! and kept for the process.
//!
//! A wall clock read back into UTC (`utcOfLocal`) is ambiguous twice a year in a
//! zone with daylight time: a time the clocks skip is taken at the offset before
//! the change, as PostgreSQL and java.time do (02:30 on a spring-forward night is
//! 03:30 after it), and a time that happens twice is its first occurrence.

const std = @import("std");
const platform = @import("platform.zig");
const civil = @import("civil.zig");
const inflate = @import("../format/compress/inflate.zig");

const carried = @embedFile("tzdata.bin");

pub const Zone = struct {
    /// UTC seconds at which each transition takes effect, ascending.
    times: []const i64 = &.{},
    /// The offset in seconds east of UTC from each transition on.
    offs: []const i32 = &.{},
    /// The offset before the first transition, or always when there is none.
    first: i32 = 0,
    rule: ?Rule = null,

    /// The offset in seconds east of UTC that the zone keeps at UTC second `t`.
    pub fn offsetAt(self: *const Zone, t: i64) i32 {
        if (self.times.len == 0 or t < self.times[0]) {
            if (self.times.len == 0) if (self.rule) |r| return r.offsetAt(t);
            return self.first;
        }
        const last = self.times.len - 1;
        if (t >= self.times[last]) if (self.rule) |r| return r.offsetAt(t);
        var lo: usize = 0;
        var hi: usize = self.times.len;
        while (hi - lo > 1) {
            const mid = lo + (hi - lo) / 2;
            if (self.times[mid] <= t) lo = mid else hi = mid;
        }
        return self.offs[lo];
    }

    /// The UTC second at which the zone's clocks read local second `local`.
    pub fn utcOfLocal(self: *const Zone, local: i64) i64 {
        const before = self.offsetAt(local - std.time.s_per_day);
        const after = self.offsetAt(local + std.time.s_per_day);
        const before_ok = self.offsetAt(local - before) == before;
        const after_ok = self.offsetAt(local - after) == after;
        if (before_ok and after_ok) return local - @max(before, after);
        if (after_ok) return local - after;
        return local - before;
    }
};

/// A POSIX TZ rule: standard time, and daylight time between two yearly dates.
pub const Rule = struct {
    std_off: i32,
    dst: ?Dst = null,

    pub const Dst = struct { off: i32, start: When, end: When };

    /// A yearly local date and time: day `day` of the year counting Feb 29
    /// (`n`), day `day` of a 365-day year (`Jn`), or weekday `wday` of week
    /// `week` of month `month` (`Mm.w.d`, week 5 the last); then `secs` past its
    /// midnight, which may be negative or past a day.
    pub const When = struct {
        kind: enum { julian0, julian1, month },
        day: u16 = 0,
        month: u8 = 0,
        week: u8 = 0,
        wday: u8 = 0,
        secs: i32 = 7200,

        /// The local second, from 1970, at which it falls in year `y`.
        fn localIn(self: When, y: i64) i64 {
            const jan1 = civil.daysFromCivil(y, 1, 1);
            const day: i64 = switch (self.kind) {
                .julian0 => jan1 + self.day,
                .julian1 => jan1 + self.day - 1 + @intFromBool(civil.isLeap(y) and self.day >= 60),
                .month => blk: {
                    const m1 = civil.daysFromCivil(y, self.month, 1);
                    const first = m1 + @mod(@as(i64, self.wday) - civil.weekday(m1), 7);
                    var d = first + 7 * (@as(i64, self.week) - 1);
                    const len = civil.daysInMonth(y, self.month);
                    while (d >= m1 + len) d -= 7;
                    break :blk d;
                },
            };
            return day * std.time.s_per_day + self.secs;
        }
    };

    pub fn offsetAt(self: Rule, t: i64) i32 {
        const d = self.dst orelse return self.std_off;
        const y = civil.civilFromDays(@divFloor(t + self.std_off, std.time.s_per_day)).y;
        const start = d.start.localIn(y) - self.std_off;
        const end = d.end.localIn(y) - d.off;
        const in_dst = if (start < end) t >= start and t < end else !(t >= end and t < start);
        return if (in_dst) d.off else self.std_off;
    }
};

/// `text` as a POSIX TZ rule, null when it is not one.
pub fn parseRule(text: []const u8) ?Rule {
    var p = RuleParser{ .s = text };
    return p.rule();
}

const RuleParser = struct {
    s: []const u8,
    i: usize = 0,

    fn rule(p: *RuleParser) ?Rule {
        if (!p.name()) return null;
        const std_west = p.offset() orelse return null;
        var r = Rule{ .std_off = -std_west };
        if (p.i == p.s.len) return r;
        if (!p.name()) return null;
        var dst_off = r.std_off + 3600;
        if (p.i < p.s.len and p.s[p.i] != ',') dst_off = -(p.offset() orelse return null);
        var start = Rule.When{ .kind = .month, .month = 3, .week = 2, .wday = 0 };
        var end = Rule.When{ .kind = .month, .month = 11, .week = 1, .wday = 0 };
        if (p.i < p.s.len) {
            if (p.s[p.i] != ',') return null;
            p.i += 1;
            start = p.when() orelse return null;
            if (p.i >= p.s.len or p.s[p.i] != ',') return null;
            p.i += 1;
            end = p.when() orelse return null;
        }
        if (p.i != p.s.len) return null;
        r.dst = .{ .off = dst_off, .start = start, .end = end };
        return r;
    }

    fn name(p: *RuleParser) bool {
        if (p.i < p.s.len and p.s[p.i] == '<') {
            const close = std.mem.indexOfScalarPos(u8, p.s, p.i, '>') orelse return false;
            if (close - p.i < 4) return false;
            p.i = close + 1;
            return true;
        }
        const from = p.i;
        while (p.i < p.s.len and std.ascii.isAlphabetic(p.s[p.i])) p.i += 1;
        return p.i - from >= 3;
    }

    /// `[+-]hh[:mm[:ss]]` in seconds, hours up to 167 as RFC 8536 lets a rule's time be.
    fn offset(p: *RuleParser) ?i32 {
        var sign: i32 = 1;
        if (p.i < p.s.len and (p.s[p.i] == '+' or p.s[p.i] == '-')) {
            if (p.s[p.i] == '-') sign = -1;
            p.i += 1;
        }
        const h = p.number(167) orelse return null;
        var total: i32 = h * 3600;
        inline for (.{ 60, 1 }) |unit| {
            if (p.i < p.s.len and p.s[p.i] == ':') {
                p.i += 1;
                total += (p.number(59) orelse return null) * unit;
            }
        }
        return sign * total;
    }

    fn number(p: *RuleParser, max: i32) ?i32 {
        const from = p.i;
        var v: i32 = 0;
        while (p.i < p.s.len and std.ascii.isDigit(p.s[p.i]) and p.i - from < 3) : (p.i += 1) v = v * 10 + (p.s[p.i] - '0');
        if (p.i == from or v > max) return null;
        return v;
    }

    fn when(p: *RuleParser) ?Rule.When {
        var w: Rule.When = undefined;
        if (p.i < p.s.len and p.s[p.i] == 'M') {
            p.i += 1;
            const m = p.number(12) orelse return null;
            if (m < 1 or p.i >= p.s.len or p.s[p.i] != '.') return null;
            p.i += 1;
            const wk = p.number(5) orelse return null;
            if (wk < 1 or p.i >= p.s.len or p.s[p.i] != '.') return null;
            p.i += 1;
            const wd = p.number(6) orelse return null;
            w = .{ .kind = .month, .month = @intCast(m), .week = @intCast(wk), .wday = @intCast(wd) };
        } else if (p.i < p.s.len and p.s[p.i] == 'J') {
            p.i += 1;
            const d = p.number(365) orelse return null;
            if (d < 1) return null;
            w = .{ .kind = .julian1, .day = @intCast(d) };
        } else {
            const d = p.number(365) orelse return null;
            w = .{ .kind = .julian0, .day = @intCast(d) };
        }
        w.secs = 7200;
        if (p.i < p.s.len and p.s[p.i] == '/') {
            p.i += 1;
            w.secs = p.offset() orelse return null;
        }
        return w;
    }
};

/// `+03:00`, `-0300`, `+3`, `UTC`, `GMT` or `Z` as a fixed offset east of UTC.
pub fn parseFixed(text: []const u8) ?i32 {
    for ([_][]const u8{ "UTC", "GMT", "Z", "Etc/UTC", "Etc/GMT" }) |n| if (std.ascii.eqlIgnoreCase(text, n)) return 0;
    if (text.len < 2 or (text[0] != '+' and text[0] != '-')) return null;
    const sign: i32 = if (text[0] == '-') -1 else 1;
    const body = text[1..];
    const digits = std.mem.indexOfNone(u8, body, "0123456789") orelse body.len;
    var h: i32 = 0;
    var m: i32 = 0;
    if (digits == body.len and body.len == 4) {
        h = std.fmt.parseInt(i32, body[0..2], 10) catch return null;
        m = std.fmt.parseInt(i32, body[2..4], 10) catch return null;
    } else {
        if (digits == 0 or digits > 2) return null;
        h = std.fmt.parseInt(i32, body[0..digits], 10) catch return null;
        if (digits < body.len) {
            if (body[digits] != ':' or body.len != digits + 3) return null;
            m = std.fmt.parseInt(i32, body[digits + 1 ..], 10) catch return null;
        }
    }
    if (h > 18 or m > 59) return null;
    return sign * (h * 3600 + m * 60);
}

pub const ParseError = error{ BadZoneFile, OutOfMemory };

/// A TZif file's zone; its v2+ (64-bit) block when it has one.
pub fn parseTzif(a: std.mem.Allocator, data: []const u8) ParseError!Zone {
    var r = Cursor{ .data = data };
    const v1 = try r.header();
    if (v1.version == 0) return r.block(a, v1, 4);
    try r.skip(v1.blockLen(4));
    const v2 = try r.header();
    var z = try r.block(a, v2, 8);
    if (r.pos < data.len and data[r.pos] == '\n') {
        const rest = data[r.pos + 1 ..];
        const end = std.mem.indexOfScalar(u8, rest, '\n') orelse return z;
        if (end > 0) z.rule = parseRule(rest[0..end]) orelse return error.BadZoneFile;
    }
    return z;
}

const Cursor = struct {
    data: []const u8,
    pos: usize = 0,

    const Header = struct {
        version: u8,
        isut: u32,
        isstd: u32,
        leap: u32,
        time: u32,
        typ: u32,
        chars: u32,

        fn blockLen(h: Header, tsize: usize) usize {
            return h.time * tsize + h.time + h.typ * 6 + h.chars + h.leap * (tsize + 4) + h.isstd + h.isut;
        }
    };

    fn take(r: *Cursor, n: usize) ParseError![]const u8 {
        if (r.data.len - r.pos < n) return error.BadZoneFile;
        defer r.pos += n;
        return r.data[r.pos..][0..n];
    }

    fn skip(r: *Cursor, n: usize) ParseError!void {
        _ = try r.take(n);
    }

    fn u32be(r: *Cursor) ParseError!u32 {
        return std.mem.readInt(u32, (try r.take(4))[0..4], .big);
    }

    fn header(r: *Cursor) ParseError!Header {
        if (!std.mem.eql(u8, try r.take(4), "TZif")) return error.BadZoneFile;
        const v = (try r.take(1))[0];
        try r.skip(15);
        const h = Header{ .version = if (v == 0) 0 else v - '0', .isut = try r.u32be(), .isstd = try r.u32be(), .leap = try r.u32be(), .time = try r.u32be(), .typ = try r.u32be(), .chars = try r.u32be() };
        if (h.typ == 0 or h.typ > 256) return error.BadZoneFile;
        return h;
    }

    fn block(r: *Cursor, a: std.mem.Allocator, h: Header, tsize: usize) ParseError!Zone {
        const end = r.pos + h.blockLen(tsize);
        if (end > r.data.len) return error.BadZoneFile;
        const times = try a.alloc(i64, h.time);
        for (times) |*t| t.* = if (tsize == 8) std.mem.readInt(i64, (try r.take(8))[0..8], .big) else std.mem.readInt(i32, (try r.take(4))[0..4], .big);
        const idx = try r.take(h.time);
        const types_raw = try r.take(h.typ * 6);
        const offs = try a.alloc(i32, h.time);
        for (idx, offs) |k, *o| {
            if (k >= h.typ) return error.BadZoneFile;
            o.* = std.mem.readInt(i32, types_raw[k * 6 ..][0..4], .big);
        }
        r.pos = end;
        return .{ .times = times, .offs = offs, .first = std.mem.readInt(i32, types_raw[0..4], .big) };
    }
};

/// Whether `name` may name a file under a zoneinfo folder: `Area/Location` parts
/// of letters, digits, `_`, `-` and `+`, none `.` or `..`.
fn validName(name: []const u8) bool {
    if (name.len == 0 or name.len > 128 or name[0] == '/' or name[name.len - 1] == '/') return false;
    var it = std.mem.splitScalar(u8, name, '/');
    while (it.next()) |part| {
        if (part.len == 0 or part[0] == '.' or part[0] == '-') return false;
        for (part) |c| if (!(std.ascii.isAlphanumeric(c) or c == '_' or c == '-' or c == '+')) return false;
    }
    return true;
}

/// Zone `name` from the TZif file under TZDIR, when that is set and holds one.
fn loadFile(a: std.mem.Allocator, name: []const u8) ?Zone {
    if (platform.wasm or !validName(name)) return null;
    const dir = platform.getenv("TZDIR") orelse return null;
    if (dir.len == 0) return null;
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = std.fmt.bufPrint(&buf, "{s}/{s}", .{ dir, name }) catch return null;
    const f = (if (std.fs.path.isAbsolute(path)) std.fs.openFileAbsolute(path, .{}) else std.fs.cwd().openFile(path, .{})) catch return null;
    defer f.close();
    const data = f.readToEndAlloc(a, 1 << 20) catch return null;
    defer a.free(data);
    return parseTzif(a, data) catch null;
}

var carried_body: ?[]const u8 = null;

/// The carried database's body, inflated the first time it is asked for.
fn carriedBody(a: std.mem.Allocator) ?[]const u8 {
    if (carried_body) |b| return b;
    const len = std.mem.readInt(u32, carried[0..4], .little);
    const out = a.alloc(u8, len) catch return null;
    const scratch = a.alloc(u8, inflate.history_len + (64 << 10)) catch {
        a.free(out);
        return null;
    };
    defer a.free(scratch);
    inflate.decompress(carried[4..], out, .raw, scratch) catch {
        a.free(out);
        return null;
    };
    carried_body = out;
    return out;
}

/// The release of the IANA database basalt carries, as `2026f`.
pub fn carriedVersion() []const u8 {
    const b = carriedBody(platform.gpa) orelse return "";
    return b[5..][0..b[4]];
}

/// Zone `name` from database body `body` (the layout `tools/tzdata.py` writes),
/// null when it holds no such name.
pub fn fromCarried(a: std.mem.Allocator, body: []const u8, name: []const u8) ParseError!?Zone {
    var r = Varints{ .data = body };
    if (!std.mem.eql(u8, try r.take(4), "BTZ1")) return error.BadZoneFile;
    _ = try r.take((try r.take(1))[0]);
    const names = try r.size();
    var want: ?usize = null;
    for (0..names) |_| {
        const n = try r.take((try r.take(1))[0]);
        const idx = try r.size();
        if (std.mem.eql(u8, n, name)) want = idx;
    }
    const target = want orelse return null;
    const datas = try r.size();
    if (target >= datas) return error.BadZoneFile;
    for (0..target) |_| _ = try r.take(try r.size());
    var d = Varints{ .data = try r.take(try r.size()) };
    const noffs = (try d.take(1))[0];
    if (noffs == 0) return error.BadZoneFile;
    const uniq = try a.alloc(i32, noffs);
    defer a.free(uniq);
    for (uniq) |*u| u.* = std.math.cast(i32, try d.zigzag()) orelse return error.BadZoneFile;
    const first = (try d.take(1))[0];
    if (first >= noffs) return error.BadZoneFile;
    const n = try d.size();
    if (n > d.data.len) return error.BadZoneFile;
    const times = try a.alloc(i64, n);
    errdefer a.free(times);
    const offs = try a.alloc(i32, n);
    errdefer a.free(offs);
    var t: i64 = 0;
    for (times, offs) |*ti, *o| {
        t = std.math.add(i64, t, try d.zigzag()) catch return error.BadZoneFile;
        ti.* = t;
        const k = (try d.take(1))[0];
        if (k >= noffs) return error.BadZoneFile;
        o.* = uniq[k];
    }
    const foot = try d.take((try d.take(1))[0]);
    var z = Zone{ .times = times, .offs = offs, .first = uniq[first] };
    if (foot.len > 0) z.rule = parseRule(foot) orelse return error.BadZoneFile;
    return z;
}

const Varints = struct {
    data: []const u8,
    pos: usize = 0,

    fn take(r: *Varints, n: usize) ParseError![]const u8 {
        if (r.data.len - r.pos < n) return error.BadZoneFile;
        defer r.pos += n;
        return r.data[r.pos..][0..n];
    }

    fn varint(r: *Varints) ParseError!u64 {
        var v: u64 = 0;
        var shift: u7 = 0;
        while (shift < 64) : (shift += 7) {
            const b = (try r.take(1))[0];
            v |= @as(u64, b & 0x7f) << @intCast(shift);
            if (b < 0x80) return v;
        }
        return error.BadZoneFile;
    }

    fn size(r: *Varints) ParseError!usize {
        return std.math.cast(usize, try r.varint()) orelse error.BadZoneFile;
    }

    fn zigzag(r: *Varints) ParseError!i64 {
        const v = try r.varint();
        return @bitCast((v >> 1) ^ (0 -% (v & 1)));
    }
};

var cache_mtx: std.Thread.Mutex = .{};
var cache: std.StringHashMapUnmanaged(?*const Zone) = .empty;

/// The zone `name` names, a fixed offset or an IANA name (TZDIR's when set and it
/// holds one, else the carried database's), null when neither; each is read once
/// for the process.
pub fn find(name: []const u8) ?*const Zone {
    cache_mtx.lock();
    defer cache_mtx.unlock();
    if (cache.get(name)) |z| return z;
    const a = platform.gpa;
    const zone: ?*const Zone = blk: {
        const z = if (parseFixed(name)) |off| Zone{ .first = off } else loadFile(a, name) orelse
            ((fromCarried(a, carriedBody(a) orelse break :blk null, name) catch null) orelse break :blk null);
        const p = a.create(Zone) catch return null;
        p.* = z;
        break :blk p;
    };
    const key = a.dupe(u8, name) catch return zone;
    cache.put(a, key, zone) catch a.free(key);
    return zone;
}

const testing = std.testing;

fn utc(y: i64, m: u32, d: u32, h: i64, mi: i64) i64 {
    return civil.daysFromCivil(y, m, d) * std.time.s_per_day + h * 3600 + mi * 60;
}

test "fixed offsets read in ISO spellings; anything else is not one" {
    try testing.expectEqual(@as(?i32, 0), parseFixed("UTC"));
    try testing.expectEqual(@as(?i32, 0), parseFixed("z"));
    try testing.expectEqual(@as(?i32, -3 * 3600), parseFixed("-03:00"));
    try testing.expectEqual(@as(?i32, -3 * 3600), parseFixed("-0300"));
    try testing.expectEqual(@as(?i32, -3 * 3600), parseFixed("-3"));
    try testing.expectEqual(@as(?i32, 5 * 3600 + 30 * 60), parseFixed("+05:30"));
    for ([_][]const u8{ "", "+", "3", "+3:0", "+19", "+05:60", "+123", "America/Sao_Paulo", "-03:00x" }) |bad| try testing.expectEqual(@as(?i32, null), parseFixed(bad));
}

test "a POSIX rule gives daylight time between its dates, northern and southern, and a rule without one a fixed offset" {
    const ny = parseRule("EST5EDT,M3.2.0,M11.1.0").?;
    try testing.expectEqual(@as(i32, -5 * 3600), ny.offsetAt(utc(2040, 1, 15, 12, 0)));
    try testing.expectEqual(@as(i32, -4 * 3600), ny.offsetAt(utc(2040, 7, 15, 12, 0)));
    try testing.expectEqual(@as(i32, -5 * 3600), ny.offsetAt(utc(2040, 3, 11, 6, 59)));
    try testing.expectEqual(@as(i32, -4 * 3600), ny.offsetAt(utc(2040, 3, 11, 7, 0)));
    try testing.expectEqual(@as(i32, -4 * 3600), ny.offsetAt(utc(2040, 11, 4, 5, 59)));
    try testing.expectEqual(@as(i32, -5 * 3600), ny.offsetAt(utc(2040, 11, 4, 6, 0)));
    const syd = parseRule("AEST-10AEDT,M10.1.0,M4.1.0/3").?;
    try testing.expectEqual(@as(i32, 11 * 3600), syd.offsetAt(utc(2040, 1, 15, 0, 0)));
    try testing.expectEqual(@as(i32, 10 * 3600), syd.offsetAt(utc(2040, 7, 15, 0, 0)));
    try testing.expectEqual(@as(i32, -3 * 3600), parseRule("<-03>3").?.offsetAt(utc(2040, 1, 1, 0, 0)));
    try testing.expectEqual(@as(i32, 5 * 3600 + 1800), parseRule("IST-5:30").?.offsetAt(0));
    for ([_][]const u8{ "", "E5", "EST", "EST5EDT,M3.2.0", "EST5EDT,M13.2.0,M11.1.0", "EST5x" }) |bad| try testing.expect(parseRule(bad) == null);
}

test "a wall clock reads back to UTC: a skipped time at the offset before the change, a repeated one at its first occurrence" {
    const z = Zone{ .rule = parseRule("EST5EDT,M3.2.0,M11.1.0").? };
    try testing.expectEqual(utc(2040, 7, 1, 16, 0), z.utcOfLocal(utc(2040, 7, 1, 12, 0)));
    try testing.expectEqual(utc(2040, 3, 11, 7, 30), z.utcOfLocal(utc(2040, 3, 11, 2, 30)));
    try testing.expectEqual(utc(2040, 11, 4, 5, 30), z.utcOfLocal(utc(2040, 11, 4, 1, 30)));
    try testing.expectEqual(utc(2040, 1, 1, 5, 0), z.utcOfLocal(utc(2040, 1, 1, 0, 0)));
}

fn tzifFile(a: std.mem.Allocator, times: []const i64, idx: []const u8, offs: []const i32, footer: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    const hdr = struct {
        fn put(o: *std.ArrayList(u8), al: std.mem.Allocator, v: u8, n_time: usize, n_typ: usize) !void {
            try o.appendSlice(al, "TZif");
            try o.append(al, v);
            try o.appendNTimes(al, 0, 15);
            for ([_]usize{ 0, 0, 0, n_time, n_typ, 4 }) |c| {
                var b: [4]u8 = undefined;
                std.mem.writeInt(u32, &b, @intCast(c), .big);
                try o.appendSlice(al, &b);
            }
        }
    }.put;
    try hdr(&out, a, '2', 0, 1);
    try out.appendSlice(a, &.{ 0, 0, 0, 0, 0, 0 });
    try out.appendSlice(a, "UTC\x00");
    try hdr(&out, a, '2', times.len, offs.len);
    for (times) |t| {
        var b: [8]u8 = undefined;
        std.mem.writeInt(i64, &b, t, .big);
        try out.appendSlice(a, &b);
    }
    try out.appendSlice(a, idx);
    for (offs) |o| {
        var b: [4]u8 = undefined;
        std.mem.writeInt(i32, &b, o, .big);
        try out.appendSlice(a, &b);
        try out.appendSlice(a, &.{ 0, 0 });
    }
    try out.appendSlice(a, "LMT\x00");
    try out.append(a, '\n');
    try out.appendSlice(a, footer);
    try out.append(a, '\n');
    return out.items;
}

test "a TZif file's transitions give the offset up to the last, its footer's rule after it" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const t0 = utc(2018, 11, 4, 3, 0);
    const t1 = utc(2019, 2, 17, 2, 0);
    const data = try tzifFile(a, &.{ t0, t1 }, &.{ 1, 2 }, &.{ -11188, -2 * 3600, -3 * 3600 }, "<-03>3");
    const z = try parseTzif(a, data);
    try testing.expectEqual(@as(i32, -11188), z.offsetAt(t0 - 1));
    try testing.expectEqual(@as(i32, -2 * 3600), z.offsetAt(t0));
    try testing.expectEqual(@as(i32, -3 * 3600), z.offsetAt(t1));
    try testing.expectEqual(@as(i32, -3 * 3600), z.offsetAt(utc(2050, 1, 1, 0, 0)));
    try testing.expectError(error.BadZoneFile, parseTzif(a, data[0 .. data.len - 30]));
    try testing.expectError(error.BadZoneFile, parseTzif(a, "TZif"));
}

test "a zone name is a relative path of plain parts, never one that climbs out of the folder" {
    for ([_][]const u8{ "America/Sao_Paulo", "UTC", "Etc/GMT+3", "America/Port-au-Prince" }) |ok| try testing.expect(validName(ok));
    for ([_][]const u8{ "", "/etc/passwd", "../x", "America/../../etc", "a//b", "a/", ".hidden", "a b", "-x" }) |bad| try testing.expect(!validName(bad));
}

test "find gives a fixed offset, a zone of the carried database, its legacy links too, and null for a name that is neither" {
    try testing.expectEqual(@as(i32, -3 * 3600), find("-03:00").?.offsetAt(0));
    try testing.expect(find("No/Such_Zone") == null);
    try testing.expect(find("../../etc/passwd") == null);
    for ([_][]const u8{ "America/Sao_Paulo", "Brazil/East" }) |name| {
        const z = find(name).?;
        try testing.expectEqual(@as(i32, -2 * 3600), z.offsetAt(utc(2018, 1, 15, 12, 0)));
        try testing.expectEqual(@as(i32, -3 * 3600), z.offsetAt(utc(2018, 7, 15, 12, 0)));
        try testing.expectEqual(@as(i32, -3 * 3600), z.offsetAt(utc(2030, 1, 15, 12, 0)));
    }
    for ([_][]const u8{ "America/New_York", "US/Eastern" }) |name| {
        const z = find(name).?;
        try testing.expectEqual(@as(i32, -4 * 3600), z.offsetAt(utc(2060, 7, 1, 0, 0)));
        try testing.expectEqual(@as(i32, -5 * 3600), z.offsetAt(utc(2060, 1, 1, 0, 0)));
    }
    try testing.expectEqual(@as(i32, 5 * 3600 + 1800), find("Asia/Kolkata").?.offsetAt(utc(2026, 1, 1, 0, 0)));
    try testing.expect(carriedVersion().len > 0);
}

test "every zone of the carried database decodes, and a damaged body is an error, never a wrong zone" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const body = carriedBody(platform.gpa).?;
    var r = Varints{ .data = body };
    _ = try r.take(4);
    _ = try r.take((try r.take(1))[0]);
    const names = try r.size();
    try testing.expect(names > 400);
    for (0..names) |_| {
        const n = try r.take((try r.take(1))[0]);
        _ = try r.varint();
        try testing.expect((try fromCarried(a, body, n)) != null);
    }
    try testing.expectError(error.BadZoneFile, fromCarried(a, "BTZ0", "UTC"));
    try testing.expectError(error.BadZoneFile, fromCarried(a, body[0 .. body.len / 2], "Pacific/Kiritimati"));
}
