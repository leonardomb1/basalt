//! Local copies of object-store files and folders (`basalt kernel --store DIR`), read
//! in the source's place wherever a script names its path. This is the reading side and
//! the store's format; `copies_refresh.zig` makes the copies.
//!
//! The store holds a folder a source, named by a hash of its path. Its `current` file
//! names the source, how old a copy of it may be, when it was last found to be the
//! source's newest, and the files of the version in use: each object's name under the
//! source, ETag, size, and the local file holding its bytes, whose name is a hash of
//! the first two. A local file is never written again once it has that name. A refresh
//! adds the files of a new version beside the old ones and then renames a new `current`
//! over the last, so a reader has one version or the other, and a run that began on the
//! old one goes on reading its files, which stay for a while (`copies_refresh.zig`).
//!
//! A run looks a source up once and keeps what it found to its end (`beginRun`), so two
//! reads of one path never see two versions. A copy serves a run while its last good
//! check is recent enough (`limitMs`), or while the refresh says that the source cannot
//! be reached. An older one serves only once the source itself cannot be reached
//! (`fallback`). A path in a copied folder is served by the folder's copy, and one that
//! the copy lacks is missing, as in the source. The source is what a script names, so a
//! message and a file name in a result show its path, never the store's.

const std = @import("std");
const jsontext = @import("../exec/jsontext.zig");
const netconn = @import("../net/conn.zig");
const objstore = @import("objstore.zig");
const platform = @import("../base/platform.zig");

/// The least a copy may go without a good check, however often it is refreshed: one
/// late or failed check does not send every read to the source.
const least_ms = 5 * std.time.ms_per_min;

/// How long a copy refreshed every `every` serves past its last good check: two
/// intervals, one check missed, and never under `least_ms`.
pub fn limitMs(every: u64) u64 {
    return @max(every *| 2, least_ms);
}

/// One object of a version: `name` is its path under the source, empty for the source
/// itself when that is a file, and `local` its file in the source's folder.
pub const File = struct { name: []const u8, etag: []const u8, size: u64, local: []const u8 };

/// A local file no version in use names any more, and since when.
pub const Retired = struct { local: []const u8, at_ms: i64 };

/// A source's `current` file.
pub const State = struct {
    path: []const u8,
    every_ms: u64,
    checked_ms: i64,
    /// When a check last failed to reach the source, if none has succeeded since.
    unreachable_ms: ?i64 = null,
    files: []const File,
    retired: []const Retired = &.{},

    fn serves(self: *const State, now: i64) bool {
        const limit = limitMs(self.every_ms);
        const since = self.unreachable_ms orelse self.checked_ms;
        return now -| @max(since, self.checked_ms) <= limit;
    }

    pub fn file(self: *const State, name: []const u8) ?*const File {
        for (self.files) |*f| if (std.mem.eql(u8, f.name, name)) return f;
        return null;
    }
};

/// The bytes of an object as the store holds them.
pub const Copy = struct { local: []const u8, etag: []const u8, size: u64 };

pub const Found = union(enum) { source, copy: Copy, missing };

/// The reads of a run served by a copy and by their source, a folder counting once.
pub const Counts = struct { copy: u64 = 0, source: u64 = 0 };

pub const Store = struct {
    gpa: std.mem.Allocator,
    dir: []const u8,
    mu: std.Thread.Mutex = .{},
    arena: std.heap.ArenaAllocator,
    seen: std.StringHashMapUnmanaged(Seen) = .empty,
    /// The folders listed from their source, whose files then count as one read.
    listed: std.StringHashMapUnmanaged(void) = .empty,
    counted: std.StringHashMapUnmanaged(void) = .empty,
    counts: Counts = .{},
    /// The paths this kernel's runs passed the copies over for, on `gpa`, each with when
    /// the last that did so was over, `running` until it is: a copy last checked before
    /// that may lack what the run wrote.
    passed: std.StringArrayHashMapUnmanaged(i64) = .empty,

    /// The store a read last fell back on a copy for (`rootOf`, hashed), and until when
    /// this kernel's runs read the old copies of its objects without asking it again.
    down: struct { root: u64 = 0, until_ms: i64 = 0 } = .{},

    /// What a run found of a source: nothing copied, a copy that serves it, or one too
    /// old to unless the source cannot be reached.
    const Seen = union(enum) { none, serving: *const State, old: *const State };

    const At = struct { state: *const State, name: []const u8 };

    /// The copy serving `path`: its own, or that of a folder above it.
    fn at(self: *Store, path: []const u8) !?At {
        var up = path;
        while (true) {
            if (try self.look(up) == .serving) return .{ .state = self.seen.get(up).?.serving, .name = path[up.len..] };
            up = folderAbove(up) orelse return null;
        }
    }

    fn look(self: *Store, source: []const u8) !Seen {
        const found = self.seen.get(source) orelse blk: {
            const a = self.arena.allocator();
            const st = try read(a, self.dir, source);
            const now = std.time.milliTimestamp();
            const s: Seen = if (st) |x| (if (x.serves(now) or self.isDown(source, now)) .{ .serving = x } else .{ .old = x }) else .none;
            try self.seen.put(a, try a.dupe(u8, source), s);
            break :blk s;
        };
        return switch (found) {
            .none => .none,
            .serving, .old => |x| if (self.isPassed(x)) .none else found,
        };
    }

    fn isDown(self: *const Store, source: []const u8, now: i64) bool {
        return now < self.down.until_ms and self.down.root == rootOf(source);
    }

    /// Whether this kernel passed over `st` or a part of it since the check that found it
    /// the newest began.
    fn isPassed(self: *const Store, st: *const State) bool {
        for (self.passed.keys(), self.passed.values()) |p, over_ms| {
            if (st.checked_ms <= over_ms and (std.mem.startsWith(u8, p, st.path) or std.mem.startsWith(u8, st.path, p))) return true;
        }
        return false;
    }

    /// Notes `path`; false when the run had done so before. Past `max_passed` paths it
    /// notes the empty one in their place, which every other begins with.
    fn note(self: *Store, path: []const u8) !bool {
        for (self.passed.keys(), self.passed.values()) |p, over_ms| {
            if (over_ms == running and std.mem.startsWith(u8, path, p)) return false;
        }
        const full = self.passed.count() >= max_passed;
        const key = try self.gpa.dupe(u8, if (full) "" else path);
        errdefer self.gpa.free(key);
        if (full) self.clearPassed();
        const got = try self.passed.getOrPut(self.gpa, key);
        if (got.found_existing) self.gpa.free(key);
        got.value_ptr.* = running;
        return true;
    }

    fn clearPassed(self: *Store) void {
        for (self.passed.keys()) |k| self.gpa.free(k);
        self.passed.clearRetainingCapacity();
    }

    /// Counts a read of the object at `path`, one of a folder's once for all of them.
    fn count(self: *Store, path: []const u8, copied: ?*const State) !void {
        const a = self.arena.allocator();
        const key = if (copied) |s| s.path else self.sourceOf(path);
        const got = try self.counted.getOrPut(a, key);
        if (got.found_existing) return;
        got.key_ptr.* = try a.dupe(u8, key);
        if (copied != null) self.counts.copy += 1 else self.counts.source += 1;
    }

    /// What a read of `path` from its source counts as: the folder listed for it, else
    /// itself.
    fn sourceOf(self: *Store, path: []const u8) []const u8 {
        var up = folderAbove(path);
        while (up) |f| : (up = folderAbove(f)) if (self.listed.contains(f)) return f;
        return path;
    }

    fn localOf(self: *Store, arena: std.mem.Allocator, x: At) !Found {
        const f = x.state.file(x.name) orelse return .missing;
        return .{ .copy = .{ .local = try std.fs.path.join(arena, &.{ self.dir, &keyOf(x.state.path), f.local }), .etag = try arena.dupe(u8, f.etag), .size = f.size } };
    }
};

/// When a run is over, while it goes on.
const running = std.math.maxInt(i64);

/// How many paths passed over a kernel tells apart.
const max_passed = 1024;

/// The kernel's store, set before its first run and for its life.
var store: ?*Store = null;

pub fn use(gpa: std.mem.Allocator, dir: []const u8) !void {
    const s = try gpa.create(Store);
    s.* = .{ .gpa = gpa, .dir = dir, .arena = .init(gpa) };
    store = s;
}

pub fn stop() void {
    const s = store orelse return;
    store = null;
    s.clearPassed();
    s.passed.deinit(s.gpa);
    s.arena.deinit();
    s.gpa.destroy(s);
}

/// The store's folder, null without one.
pub fn dirPath() ?[]const u8 {
    return if (store) |s| s.dir else null;
}

/// Forgets what the last run found, so the next reads the copies as they now are, those
/// of what it wrote once a refresh has seen that.
pub fn beginRun() void {
    forget();
    const s = store orelse return;
    s.mu.lock();
    defer s.mu.unlock();
    s.counts = .{};
    const now = std.time.milliTimestamp();
    for (s.passed.values()) |*over_ms| {
        if (over_ms.* == running) over_ms.* = now;
    }
}

/// Has the run read `path` from its source from here on, and the folders it is in and the
/// objects under it, and the runs after it until a copy was checked since. For a path it
/// is about to write, as a copy would hide the write from the script that made it, or
/// have it put older rows over newer ones; and for a table whose catalog says which
/// version is the newest. True when a copy may have served it so far.
pub fn passOver(path: []const u8) error{OutOfMemory}!bool {
    const s = store orelse return false;
    if (!objstore.isUrl(path)) return false;
    s.mu.lock();
    defer s.mu.unlock();
    return s.note(path);
}

/// Has the rest of the run read the copies as they now are, after it renewed them.
pub fn forget() void {
    const s = store orelse return;
    s.mu.lock();
    defer s.mu.unlock();
    s.seen = .empty;
    s.listed = .empty;
    s.counted = .empty;
    _ = s.arena.reset(.retain_capacity);
}

/// What the run's reads were served by; null without a store.
pub fn counts() ?Counts {
    const s = store orelse return null;
    s.mu.lock();
    defer s.mu.unlock();
    return s.counts;
}

/// Where this run reads the object at `path`, a copy's names on `arena`.
pub fn find(arena: std.mem.Allocator, path: []const u8) Found {
    const s = store orelse return .source;
    if (!objstore.isUrl(path)) return .source;
    s.mu.lock();
    defer s.mu.unlock();
    const x = (s.at(path) catch return .source) orelse {
        s.count(path, null) catch {};
        return .source;
    };
    s.count(path, x.state) catch {};
    return s.localOf(arena, x) catch .source;
}

/// Whether this run reads `path`, an object or a folder, from its copy.
pub fn serves(path: []const u8) bool {
    const s = store orelse return false;
    if (!objstore.isUrl(path)) return false;
    s.mu.lock();
    defer s.mu.unlock();
    return (s.at(path) catch null) != null;
}

/// The URLs under `prefix` in the copy that serves it, or null when none does.
pub fn listed(arena: std.mem.Allocator, prefix: []const u8) !?[]const []const u8 {
    const s = store orelse return null;
    if (!objstore.isUrl(prefix)) return null;
    s.mu.lock();
    defer s.mu.unlock();
    const x = (try s.at(prefix)) orelse {
        const a = s.arena.allocator();
        try s.listed.put(a, try a.dupe(u8, prefix), {});
        return null;
    };
    if (!std.mem.endsWith(u8, x.state.path, "/")) return null;
    var out = std.array_list.Managed([]const u8).init(arena);
    for (x.state.files) |f| if (std.mem.startsWith(u8, f.name, x.name)) try out.append(try std.mem.concat(arena, u8, &.{ x.state.path, f.name }));
    if (out.items.len == 0) return objstore.find(prefix).?.empty_prefix;
    return out.items;
}

/// Whether `e` says that a store could not be reached, or sent back every try: a
/// connection, a name lookup, or a server that is busy.
pub fn outOfReach(e: anyerror) bool {
    return objstore.transient(e) or netconn.transientRun(e);
}

/// Has the rest of the run read `path` from the last copy, however old, as its source
/// failed with `e`: false when that does not say the source cannot be reached, or there
/// is no copy. The read then counts as the copy's alone.
pub fn fallback(path: []const u8, e: anyerror) bool {
    const s = store orelse return false;
    if (!outOfReach(e)) return false;
    s.mu.lock();
    defer s.mu.unlock();
    var up: ?[]const u8 = path;
    while (up) |p| : (up = folderAbove(p)) {
        const got = s.seen.getPtr(p) orelse continue;
        const state = if (got.* == .old and !s.isPassed(got.old)) got.old else continue;
        got.* = .{ .serving = state };
        s.down = .{ .root = rootOf(p), .until_ms = std.time.milliTimestamp() + down_for_ms };
        if (s.counted.remove(s.sourceOf(path))) s.counts.source -= 1;
        return true;
    }
    return false;
}

/// Whether the run has a last copy of `path` to read should its source be out of reach
/// (`fallback`), which is then asked in haste.
pub fn spare(path: []const u8) bool {
    const s = store orelse return false;
    if (!objstore.isUrl(path)) return false;
    s.mu.lock();
    defer s.mu.unlock();
    var up: ?[]const u8 = path;
    while (up) |p| : (up = folderAbove(p)) switch (s.look(p) catch return false) {
        .old => return true,
        .serving => return false,
        .none => {},
    };
    return false;
}

/// How long a store that was out of reach is not asked for what an old copy holds.
const down_for_ms = 60_000;

/// The store `path` is of, by a hash of its bucket or account.
fn rootOf(path: []const u8) u64 {
    const at = if (std.mem.indexOf(u8, path, "://")) |i| i + 3 else 0;
    return std.hash.Wyhash.hash(0, path[0 .. std.mem.indexOfScalarPos(u8, path, at, '/') orelse path.len]);
}

/// `path`'s folder with its `/`, null above the first one of a store's bucket or
/// container.
pub fn folderAbove(path: []const u8) ?[]const u8 {
    const scheme_end = (std.mem.indexOf(u8, path, "://") orelse return null) + 3;
    const cut = std.mem.lastIndexOfScalar(u8, std.mem.trimRight(u8, path, "/"), '/') orelse return null;
    return if (cut < scheme_end) null else path[0 .. cut + 1];
}

const key_len = 32;

/// The name of the folder of `source`'s copies.
pub fn keyOf(source: []const u8) [key_len]u8 {
    return hashOf(&.{source});
}

pub fn hashOf(parts: []const []const u8) [key_len]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    for (parts) |p| {
        h.update(p);
        h.update(&.{0});
    }
    var d: [32]u8 = undefined;
    h.final(&d);
    return std.fmt.bytesToHex(d[0 .. key_len / 2].*, .lower);
}

/// `source`'s `current` file in the store `dir`; null where there is none, or it does
/// not read as one of `source`'s.
pub fn read(arena: std.mem.Allocator, dir: []const u8, source: []const u8) !?*const State {
    const path = try std.fs.path.join(arena, &.{ dir, &keyOf(source), current_name });
    const st = (try readFile(arena, path)) orelse return null;
    return if (std.mem.eql(u8, st.path, source)) st else null;
}

pub const current_name = "current";
const format_version = 1;

pub fn readFile(arena: std.mem.Allocator, path: []const u8) !?*const State {
    const text = std.fs.cwd().readFileAlloc(arena, path, 64 << 20) catch |e| return if (e == error.OutOfMemory) e else null;
    return parse(arena, text) catch |e| if (e == error.OutOfMemory) error.OutOfMemory else null;
}

fn parse(arena: std.mem.Allocator, text: []const u8) !*const State {
    const root = try std.json.parseFromSliceLeaky(std.json.Value, arena, text, .{});
    const o = try object(root);
    if (try int(o, "v") != format_version) return error.OtherFormat;
    const st = try arena.create(State);
    st.* = .{
        .path = try string(o, "path"),
        .every_ms = std.math.cast(u64, try int(o, "every_ms")) orelse return error.BadStore,
        .checked_ms = try int(o, "checked_ms"),
        .unreachable_ms = if (o.get("unreachable_ms")) |_| try int(o, "unreachable_ms") else null,
        .files = undefined,
    };
    const files = try array(o, "files");
    const fs = try arena.alloc(File, files.len);
    for (files, fs) |v, *f| {
        const x = try object(v);
        f.* = .{ .name = try string(x, "name"), .etag = try string(x, "etag"), .size = std.math.cast(u64, try int(x, "size")) orelse return error.BadStore, .local = try localName(x) };
    }
    st.files = fs;
    const gone = try array(o, "retired");
    const rs = try arena.alloc(Retired, gone.len);
    for (gone, rs) |v, *r| r.* = .{ .local = try localName(try object(v)), .at_ms = try int(try object(v), "at_ms") };
    st.retired = rs;
    return st;
}

/// A local file's name, refused with a `/` in it: a `current` file names files of its
/// own folder alone.
fn localName(o: std.json.ObjectMap) ![]const u8 {
    const s = try string(o, "local");
    return if (s.len == 0 or std.mem.indexOfScalar(u8, s, '/') != null or s[0] == '.') error.BadStore else s;
}

fn object(v: std.json.Value) !std.json.ObjectMap {
    return if (v == .object) v.object else error.BadStore;
}

fn string(o: std.json.ObjectMap, key: []const u8) ![]const u8 {
    const v = o.get(key) orelse return error.BadStore;
    return if (v == .string) v.string else error.BadStore;
}

fn int(o: std.json.ObjectMap, key: []const u8) !i64 {
    const v = o.get(key) orelse return error.BadStore;
    return if (v == .integer) v.integer else error.BadStore;
}

fn array(o: std.json.ObjectMap, key: []const u8) ![]const std.json.Value {
    const v = o.get(key) orelse return error.BadStore;
    return if (v == .array) v.array.items else error.BadStore;
}

/// Puts `st` in place of its source's `current` file in the store `dir`, in one rename.
/// `sync` has it reach the disk first, with its folder after: for a new version, whose
/// files did. A check's time alone may be lost to a crash, as the next check writes it.
pub fn write(arena: std.mem.Allocator, dir: []const u8, st: *const State, sync: bool) !void {
    var aw = std.Io.Writer.Allocating.init(arena);
    const w = &aw.writer;
    try w.print("{{\"v\":{d},\"path\":", .{format_version});
    try jsontext.string(w, st.path);
    try w.print(",\"every_ms\":{d},\"checked_ms\":{d}", .{ st.every_ms, st.checked_ms });
    if (st.unreachable_ms) |t| try w.print(",\"unreachable_ms\":{d}", .{t});
    try w.writeAll(",\"files\":[");
    for (st.files, 0..) |f, i| {
        try w.writeAll(if (i > 0) ",{\"name\":" else "{\"name\":");
        try jsontext.string(w, f.name);
        try w.writeAll(",\"etag\":");
        try jsontext.string(w, f.etag);
        try w.print(",\"size\":{d},\"local\":", .{f.size});
        try jsontext.string(w, f.local);
        try w.writeByte('}');
    }
    try w.writeAll("],\"retired\":[");
    for (st.retired, 0..) |r, i| {
        try w.writeAll(if (i > 0) ",{\"local\":" else "{\"local\":");
        try jsontext.string(w, r.local);
        try w.print(",\"at_ms\":{d}}}", .{r.at_ms});
    }
    try w.writeAll("]}\n");

    const folder = try std.fs.path.join(arena, &.{ dir, &keyOf(st.path) });
    var d = try std.fs.cwd().makeOpenPath(folder, .{ .iterate = true });
    defer d.close();
    const next = current_name ++ part_suffix;
    {
        const f = try d.createFile(next, .{});
        defer f.close();
        try f.writeAll(aw.written());
        if (sync) try f.sync();
    }
    try d.rename(next, current_name);
    if (sync) try platform.syncDir(d.fd);
}

/// The end of the name of a file still being written.
pub const part_suffix = ".part";

const testing = std.testing;

/// A store of one source at `dir`, its files' bytes `data` in order.
fn put(a: std.mem.Allocator, dir: []const u8, st: State, data: []const []const u8) !void {
    try write(a, dir, &st, true);
    for (st.files, data) |f, bytes| try std.fs.cwd().writeFile(.{ .sub_path = try std.fs.path.join(a, &.{ dir, &keyOf(st.path), f.local }), .data = bytes });
}

test "a run reads a file, a folder and a file in it from their copies, the same version to its end, and what no copy holds from the source" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const now = std.time.milliTimestamp();
    var one = State{ .path = "s3://b/one.parquet", .every_ms = 60_000, .checked_ms = now, .files = &.{.{ .name = "", .etag = "\"1\"", .size = 3, .local = "x1" }} };
    try put(a, dir, one, &.{"one"});
    try put(a, dir, .{ .path = "s3://b/f/", .every_ms = 60_000, .checked_ms = now, .files = &.{
        .{ .name = "2024.parquet", .etag = "\"a\"", .size = 1, .local = "fa" },
        .{ .name = "sub/2025.parquet", .etag = "\"b\"", .size = 2, .local = "fb" },
    } }, &.{ "a", "bb" });

    try testing.expect(find(a, "s3://b/one.parquet") == .source and counts() == null);
    try use(testing.allocator, dir);
    defer stop();
    beginRun();
    const c = find(a, "s3://b/one.parquet").copy;
    try testing.expectEqualStrings("one", try std.fs.cwd().readFileAlloc(a, c.local, 10));
    try testing.expectEqualStrings("\"1\"", c.etag);
    try testing.expectEqualStrings("a", try std.fs.cwd().readFileAlloc(a, find(a, "s3://b/f/2024.parquet").copy.local, 10));
    try testing.expect(find(a, "s3://b/f/2023.parquet") == .missing);
    try testing.expect(find(a, "s3://b/two.parquet") == .source and find(a, "s3://b/one.parquet.gz") == .source);
    try testing.expect(find(a, "/etc/passwd") == .source and find(a, "https://h/b/one.parquet") == .source);
    try testing.expect(serves("s3://b/f/") and serves("s3://b/f/sub/") and !serves("s3://b/") and !serves("s3://b/f"));
    const got = (try listed(a, "s3://b/f/")).?;
    try testing.expectEqual(@as(usize, 2), got.len);
    try testing.expectEqualStrings("s3://b/f/sub/2025.parquet", got[1]);
    try testing.expectEqual(@as(usize, 1), (try listed(a, "s3://b/f/sub/")).?.len);
    try testing.expectError(objstore.find("s3://b/").?.empty_prefix, listed(a, "s3://b/f/none/"));
    try testing.expectEqual(Counts{ .copy = 2, .source = 2 }, counts().?);
    try testing.expect(try listed(a, "s3://b/g/_delta_log/") == null and try listed(a, "s3://b/g/") == null);
    try testing.expectEqual(Counts{ .copy = 2, .source = 2 }, counts().?);
    for ([_][]const u8{ "s3://b/g/1", "s3://b/g/s/2", "s3://b/g/1" }) |p| try testing.expect(find(a, p) == .source);
    try testing.expectEqual(Counts{ .copy = 2, .source = 3 }, counts().?);

    one.files = &.{.{ .name = "", .etag = "\"2\"", .size = 3, .local = "x2" }};
    try put(a, dir, one, &.{"two"});
    try testing.expectEqualStrings("\"1\"", find(a, "s3://b/one.parquet").copy.etag);
    beginRun();
    try testing.expectEqualStrings("\"2\"", find(a, "s3://b/one.parquet").copy.etag);
    try testing.expectEqual(Counts{ .copy = 1 }, counts().?);
}

test "what a run passed over is read from its source, no last copy in its place, until a copy checked since; past a number of paths, everything is" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const file = [_]File{.{ .name = "", .etag = "\"1\"", .size = 1, .local = "x" }};
    const then = std.time.milliTimestamp() - 1000;
    var one = State{ .path = "s3://b/one", .every_ms = 60_000, .checked_ms = then, .files = &file };
    var many = State{ .path = "s3://b/f/", .every_ms = 60_000, .checked_ms = then, .files = &.{.{ .name = "a", .etag = "\"1\"", .size = 1, .local = "y" }} };
    try put(a, dir, one, &.{"1"});
    try put(a, dir, many, &.{"1"});
    try testing.expect(!try passOver("s3://b/one"));
    try use(testing.allocator, dir);
    defer stop();
    beginRun();
    try testing.expect(serves("s3://b/one") and serves("s3://b/f/a"));
    try testing.expect(!try passOver("/tmp/one") and !try passOver(""));
    try testing.expect(try passOver("s3://b/f/new") and !try passOver("s3://b/f/new"));
    try testing.expect(serves("s3://b/one") and !serves("s3://b/f/a") and !serves("s3://b/f/"));
    try testing.expect(try passOver("s3://b/") and !try passOver("s3://b/one"));
    try testing.expect(find(a, "s3://b/one") == .source and !fallback("s3://b/one", error.ConnectionRefused));
    beginRun();
    try testing.expect(!serves("s3://b/one") and !serves("s3://b/f/"));
    many.checked_ms = std.time.milliTimestamp() + 1000;
    try put(a, dir, many, &.{"1"});
    beginRun();
    try testing.expect(!serves("s3://b/one") and serves("s3://b/f/a"));

    one.checked_ms = many.checked_ms;
    try put(a, dir, one, &.{"1"});
    beginRun();
    for (store.?.passed.count()..max_passed) |i| try testing.expect(try passOver(try std.fmt.allocPrint(a, "s3://c/{d}/", .{i})));
    try testing.expect(serves("s3://b/one"));
    try testing.expect(try passOver("s3://c/more") and !serves("s3://b/one") and !serves("s3://b/f/a"));
    try testing.expectEqual(@as(usize, 1), store.?.passed.count());
}

test "a copy serves until two intervals, five minutes at least, past its last good check, longer while the source is known to be out of reach" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    try testing.expectEqual(@as(u64, 300_000), limitMs(1000));
    try testing.expectEqual(@as(u64, 300_000), limitMs(150_000));
    try testing.expectEqual(@as(u64, 172_800_000), limitMs(86_400_000));
    try testing.expectEqual(std.math.maxInt(u64), limitMs(std.math.maxInt(u64)));

    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const now = std.time.milliTimestamp();
    const file = [_]File{.{ .name = "", .etag = "\"1\"", .size = 1, .local = "x" }};
    const old = now - 400_000;
    const cases = [_]struct { State, bool }{
        .{ .{ .path = "s3://b1/x", .every_ms = 60_000, .checked_ms = now - 200_000, .files = &file }, true },
        .{ .{ .path = "s3://b2/x", .every_ms = 60_000, .checked_ms = old, .files = &file }, false },
        .{ .{ .path = "s3://b3/x", .every_ms = 300_000, .checked_ms = old, .files = &file }, true },
        .{ .{ .path = "s3://b4/x", .every_ms = 60_000, .checked_ms = old, .unreachable_ms = now - 1000, .files = &file }, true },
        .{ .{ .path = "s3://b5/x", .every_ms = 60_000, .checked_ms = old - 900_000, .unreachable_ms = old, .files = &file }, false },
        .{ .{ .path = "s3://b6/x", .every_ms = 60_000, .checked_ms = now + 3_600_000, .files = &file }, true },
    };
    try use(testing.allocator, dir);
    defer stop();
    for (cases) |c| {
        try put(a, dir, c[0], &.{"1"});
        beginRun();
        try testing.expectEqual(c[1], serves(c[0].path));
        try testing.expect(!fallback(c[0].path, error.S3KeyNotFound));
        if (!c[1]) try testing.expect(find(a, c[0].path) == .source);
        try testing.expectEqual(!c[1], fallback(c[0].path, error.ConnectionRefused));
        try testing.expect(find(a, c[0].path) == .copy);
        try testing.expectEqual(Counts{ .copy = 1 }, counts().?);
    }
    try testing.expect(!fallback("s3://b/none", error.ConnectionRefused));
}

test "once a store was out of reach its old copies serve at once, for the runs of a minute, but not a source the run read already nor another store's" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const file = [_]File{.{ .name = "", .etag = "\"1\"", .size = 1, .local = "x" }};
    const paths = [_][]const u8{ "s3://b/1", "s3://b/2", "s3://b/3", "s3://c/1" };
    for (paths) |p| try put(a, dir, .{ .path = p, .every_ms = 60_000, .checked_ms = 5, .files = &file }, &.{"1"});
    try use(testing.allocator, dir);
    defer stop();
    beginRun();
    try testing.expect(spare(paths[0]) and spare(paths[1]) and !spare("s3://b/4") and !spare("/tmp/1"));
    try testing.expect(fallback(paths[0], error.ConnectionTimedOut));
    try testing.expect(serves(paths[0]) and !spare(paths[0]) and !serves(paths[1]) and serves(paths[2]) and !serves(paths[3]));
    beginRun();
    try testing.expect(serves(paths[1]) and !serves(paths[3]));
    store.?.down.until_ms = std.time.milliTimestamp();
    beginRun();
    for (paths) |p| try testing.expect(!serves(p) and spare(p));
}

test "a current file that is cut, of another format or another source, or names a file outside its folder is no copy" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realpathAlloc(a, ".");
    const st = State{ .path = "s3://b/x", .every_ms = 1, .checked_ms = -5, .files = &.{.{ .name = "a \"b\"/é", .etag = "\"1\"", .size = 9, .local = "l.parquet" }}, .retired = &.{.{ .local = "o", .at_ms = 7 }} };
    try write(a, dir, &st, false);
    const back = (try read(a, dir, "s3://b/x")).?;
    try testing.expectEqualStrings("a \"b\"/é", back.files[0].name);
    try testing.expect(back.checked_ms == -5 and back.retired[0].at_ms == 7 and back.unreachable_ms == null);

    const path = try std.fs.path.join(a, &.{ dir, &keyOf("s3://b/x"), current_name });
    const good = try std.fs.cwd().readFileAlloc(a, path, 1 << 20);
    const bad = [_][]const u8{
        "",                                                                     good[0 .. good.len / 2],
        try std.mem.replaceOwned(u8, a, good, "\"v\":1", "\"v\":2"),            try std.mem.replaceOwned(u8, a, good, "s3://b/x", "s3://b/y"),
        try std.mem.replaceOwned(u8, a, good, "l.parquet", "../../etc/passwd"), try std.mem.replaceOwned(u8, a, good, "\"size\":9", "\"size\":-9"),
        "[]",
    };
    for (bad) |text| {
        try std.fs.cwd().writeFile(.{ .sub_path = path, .data = text });
        try testing.expect(try read(a, dir, "s3://b/x") == null);
    }
}

test "folderAbove goes up to the bucket and no further" {
    const cases = [_][2]?[]const u8{ .{ "s3://b/a/c.x", "s3://b/a/" }, .{ "s3://b/a/", "s3://b/" }, .{ "s3://b/a", "s3://b/" }, .{ "s3://b/", null }, .{ "s3://b", null }, .{ "x/y", null } };
    for (cases) |c| {
        const got = folderAbove(c[0].?);
        if (c[1]) |want| try testing.expectEqualStrings(want, got.?) else try testing.expect(got == null);
    }
}
