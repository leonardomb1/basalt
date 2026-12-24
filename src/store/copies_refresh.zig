//! Makes and renews the local copies `copies.zig` reads, for `REFRESH MATERIALIZED
//! VIEW` in the one kernel started `--store-write`.
//!
//! One process writes a store: the first refresh takes a lock on its `lock` file and
//! keeps it until the process ends, however it ends, and every other process's refresh
//! answers `busy` at once.
//!
//! A refresh lists the sources, several under one prefix by one listing, and compares
//! each object's name, ETag and size with the copy's. A source that stands as it was
//! only has its check's time written. Of one that changed, the objects the store lacks
//! are fetched in pieces over several connections, each held to the listed ETag, into
//! `.part` files that take their names once whole and synced; then the new `current`
//! file goes over the last. So a process killed at any point leaves the version in use,
//! and the objects already whole are not fetched again. Sources that stand go first and
//! the smallest changes after them, and a refresh that takes long lists again between
//! two sources, so that no check waits for another source's bytes.
//!
//! A source that cannot be reached has that written beside its copy, which then serves
//! on (`copies.State.serves`). One whose new version would leave less than `keep_free`
//! on the disk is skipped. The files of an older version, and the copies of sources no
//! view names any more, are deleted once no run can still be reading them
//! (`keep_old_ms`).

const std = @import("std");
const bytes = @import("../format/bytes.zig");
const copies = @import("copies.zig");
const driver = @import("../exec/driver.zig");
const eval = @import("../exec/eval/support.zig");
const HttpClient = @import("../net/http_std.zig");
const http_client = @import("../net/http_client.zig");
const msgfmt = @import("../base/msgfmt.zig");
const objstore = @import("objstore.zig");
const par = @import("../exec/par.zig");
const platform = @import("../base/platform.zig");

const File = copies.File;
const State = copies.State;

/// A view to refresh: the source it copies, and how often it is to be refreshed.
pub const View = struct { name: []const u8, path: []const u8, every_ms: u64 };

pub const Outcome = enum { unchanged, copied, skipped, failed, @"unreachable", busy };

/// What a refresh did for a view: `files` objects of `bytes` in all fetched in
/// `seconds`; when its copy was last found to be the source's newest, null for never;
/// and why, for one skipped, failed or out of reach.
pub const Row = struct { name: []const u8, outcome: Outcome, bytes: u64 = 0, files: u64 = 0, seconds: f64 = 0, checked_ms: ?i64 = null, reason: ?[]const u8 = null };

const Writer = struct {
    keep_free: u64,
    keep_old_ms: u64,
    lock: ?std.fs.File = null,
    client: ?HttpClient = null,

    /// The connections a refresh asks the stores over, its own: a refresh holds the lock
    /// and comes again soon, so it gives a silent store less time and fewer tries than a
    /// query does.
    fn asks(self: *Writer) *HttpClient {
        if (self.client == null) {
            self.client = http_client.initClient(platform.gpa);
            self.client.?.io_timeout_s = silent_s;
            self.client.?.read_tries = 3;
        }
        return &self.client.?;
    }
};

const silent_s = if (@import("builtin").is_test) 1 else 15;

/// Set in the kernel that may write the store.
var writer: ?Writer = null;

/// Lets this process refresh the store: `keep_free` bytes of its disk are left free, and
/// an old version's files stay `keep_old_ms`.
pub fn allow(keep_free: u64, keep_old_ms: u64) void {
    writer = .{ .keep_free = keep_free, .keep_old_ms = keep_old_ms };
}

pub fn disallow() void {
    if (writer) |*w| {
        if (w.lock) |f| f.close();
        if (w.client) |*c| c.deinit();
    }
    writer = null;
}

/// A source as one refresh finds it.
const Job = struct {
    path: []const u8,
    every_ms: u64,
    was: ?*const State = null,
    want: []const File = &.{},
    /// The bytes of the objects of `want` the store lacks.
    lacks: u64 = 0,
    row: ?Row = null,

    fn end(self: *Job, outcome: Outcome, why: ?[]const u8) void {
        self.row = .{ .name = "", .outcome = outcome, .reason = why, .checked_ms = if (self.was) |w| w.checked_ms else null };
    }
};

/// A listing of the sources under `prefix`, or the reason there is none.
const Group = struct { prefix: []const u8, of: usize = 1, got: []const objstore.Listed = &.{}, err: ?anyerror = null, why: []const u8 = "" };

/// How long after a listing a refresh lists again before the next source it copies.
const again_ms = 60 * std.time.ms_per_s;

/// Brings the copies of `views` up to date, a row a view in their order. `declared` are
/// the sources of all the views there are, whose copies stay.
pub fn refresh(arena: std.mem.Allocator, views: []const View, declared: []const []const u8) anyerror![]const Row {
    if (comptime !platform.net or !platform.posix_fs) return error.NoStore;
    const dir = copies.dirPath() orelse return error.NoStore;
    const w = &(writer orelse return error.StoreReadOnly);
    var jobs = std.array_list.Managed(Job).init(arena);
    const of = try arena.alloc(usize, views.len);
    for (views, of) |v, *k| {
        k.* = for (jobs.items, 0..) |*j, i| {
            if (!std.mem.eql(u8, j.path, v.path)) continue;
            j.every_ms = @min(j.every_ms, v.every_ms);
            break i;
        } else jobs.items.len;
        if (k.* == jobs.items.len) try jobs.append(.{ .path = v.path, .every_ms = v.every_ms, .was = try copies.read(arena, dir, v.path) });
    }
    if (try takeLock(arena, dir, w)) {
        var r = Refresh{ .arena = arena, .dir = dir, .w = w, .jobs = jobs.items };
        try r.run(declared);
    } else for (jobs.items) |*j| j.end(.busy, null);

    const rows = try arena.alloc(Row, views.len);
    for (views, of, rows, 0..) |v, k, *row, i| {
        row.* = jobs.items[k].row.?;
        row.name = v.name;
        if (std.mem.indexOfScalar(usize, of[0..i], k) != null) {
            row.bytes = 0;
            row.files = 0;
            row.seconds = 0;
        }
    }
    return rows;
}

/// Whether this process holds the store's lock, taken now if nobody does; what a
/// process that held it before left half written is then removed.
fn takeLock(arena: std.mem.Allocator, dir: []const u8, w: *Writer) !bool {
    if (w.lock != null) return true;
    try std.fs.cwd().makePath(dir);
    const f = try std.fs.cwd().createFile(try std.fs.path.join(arena, &.{ dir, "lock" }), .{ .truncate = false });
    errdefer f.close();
    if (!try f.tryLock(.exclusive)) {
        f.close();
        return false;
    }
    w.lock = f;
    try dropParts(arena, dir);
    return true;
}

fn dropParts(arena: std.mem.Allocator, dir: []const u8) !void {
    var top = try std.fs.cwd().openDir(dir, .{ .iterate = true });
    defer top.close();
    var it = top.iterate();
    while (try it.next()) |e| {
        if (e.kind != .directory) continue;
        var d = top.openDir(e.name, .{ .iterate = true }) catch continue;
        defer d.close();
        var names = std.array_list.Managed([]const u8).init(arena);
        var files = d.iterate();
        while (try files.next()) |f| if (std.mem.endsWith(u8, f.name, copies.part_suffix)) try names.append(try arena.dupe(u8, f.name));
        for (names.items) |n| d.deleteFile(n) catch {};
    }
}

const Refresh = struct {
    arena: std.mem.Allocator,
    dir: []const u8,
    w: *Writer,
    jobs: []Job,
    listed_ms: i64 = 0,

    fn run(self: *Refresh, declared: []const []const u8) !void {
        try self.check();
        var left = std.array_list.Managed(*Job).init(self.arena);
        for (self.jobs) |*j| if (j.row == null) try left.append(j);
        std.sort.pdq(*Job, left.items, {}, struct {
            fn lt(_: void, a: *Job, b: *Job) bool {
                return a.lacks < b.lacks;
            }
        }.lt);
        for (left.items) |j| {
            if (std.time.milliTimestamp() - self.listed_ms > again_ms) try self.check();
            if (j.row == null) try self.renew(j);
        }
        try self.forget(declared);
    }

    /// Lists every source, and settles those that stand as they were or cannot be
    /// copied; one that changed is left with what it is now. A source copied already in
    /// this refresh is checked again with the others.
    fn check(self: *Refresh) !void {
        const groups = try groupsOf(self.arena, self.jobs);
        const now = std.time.milliTimestamp();
        for (groups) |*g| {
            if (driver.aborting()) return error.Aborted;
            g.got = objstore.listObjects(self.arena, self.w.asks(), g.prefix) catch |e| blk: {
                if (e != objstore.find(g.prefix).?.empty_prefix) {
                    g.err = e;
                    g.why = try reasonOf(self.arena, e);
                }
                break :blk &.{};
            };
        }
        self.listed_ms = now;
        for (self.jobs) |*j| {
            const g = groupFor(groups, j.path);
            const settled = j.row;
            if (g.err) |e| {
                if (settled == null) try self.lost(j, e, g.why);
                continue;
            }
            const want = (try self.wanted(j, g.got)) orelse continue;
            if (j.was) |was| if (sameFiles(was.files, want) and try self.lacking(j.path, want) == 0) {
                self.stand(j, was) catch |e| {
                    if (settled == null) try self.unwritten(j, e);
                    continue;
                };
                if (settled) |s| {
                    j.row = s;
                    j.row.?.checked_ms = now;
                }
                continue;
            };
            if (settled != null) continue;
            j.want = want;
            j.lacks = try self.lacking(j.path, want);
        }
    }

    /// The objects of `j`'s source in the listing `got`, or null once it is settled that
    /// they cannot be copied.
    fn wanted(self: *Refresh, j: *Job, got: []const objstore.Listed) !?[]const File {
        const many = std.mem.endsWith(u8, j.path, "/");
        var out = std.array_list.Managed(File).init(self.arena);
        for (got) |o| {
            if (if (many) !std.mem.startsWith(u8, o.name, j.path) or std.mem.endsWith(u8, o.name, "/") else !std.mem.eql(u8, o.name, j.path)) continue;
            const name = o.name[j.path.len..];
            const etag = o.etag orelse return self.refuse(j, "the store does not give the version of `{s}`", .{o.name});
            const size = o.size orelse return self.refuse(j, "the store does not give the size of `{s}`", .{o.name});
            try out.append(.{ .name = name, .etag = etag, .size = size, .local = try localName(self.arena, o.name, name, etag) });
        }
        if (out.items.len == 0) return self.refuse(j, "the store has no object {s} `{s}`", .{ if (many) "under" else "at", j.path });
        return out.items;
    }

    fn refuse(self: *Refresh, j: *Job, comptime fmt: []const u8, args: anytype) !?[]const File {
        if (j.row == null) j.end(.failed, try msgfmt.allocPrint(self.arena, fmt, args));
        return null;
    }

    /// The bytes of `want` that are not in the store yet.
    fn lacking(self: *Refresh, path: []const u8, want: []const File) !u64 {
        var n: u64 = 0;
        for (want) |f| if (!try self.holds(path, f)) {
            n += @max(f.size, 1);
        };
        return n;
    }

    fn holds(self: *Refresh, path: []const u8, f: File) !bool {
        const st = std.fs.cwd().statFile(try self.localPath(path, f.local)) catch return false;
        return st.kind == .file and st.size == f.size;
    }

    fn localPath(self: *Refresh, path: []const u8, local: []const u8) ![]const u8 {
        return std.fs.path.join(self.arena, &.{ self.dir, &copies.keyOf(path), local });
    }

    /// Notes that `j`'s copy is still its source's newest.
    fn stand(self: *Refresh, j: *Job, was: *const State) !void {
        const st = try self.arena.create(State);
        st.* = .{ .path = was.path, .every_ms = j.every_ms, .checked_ms = self.listed_ms, .files = was.files, .retired = try self.dropRetired(was.path, was.retired) };
        try copies.write(self.arena, self.dir, st, false);
        j.was = st;
        j.end(.unchanged, null);
    }

    /// Settles a source whose listing or fetch failed with `e`; one out of reach has
    /// that noted beside its copy, which then serves on.
    fn lost(self: *Refresh, j: *Job, e: anyerror, why: []const u8) !void {
        if (!copies.outOfReach(e)) return j.end(.failed, why);
        if (j.was) |was| {
            var st = was.*;
            st.every_ms = j.every_ms;
            st.unreachable_ms = std.time.milliTimestamp();
            copies.write(self.arena, self.dir, &st, false) catch |x| return self.unwritten(j, x);
        }
        j.end(.@"unreachable", why);
    }

    /// Settles a source whose `current` file could not be written, as on a full disk;
    /// the others go on.
    fn unwritten(self: *Refresh, j: *Job, e: anyerror) !void {
        if (e == error.OutOfMemory) return error.OutOfMemory;
        j.end(.failed, try msgfmt.allocPrint(self.arena, "its folder in the store could not be written ({s})", .{@errorName(e)}));
    }

    /// Fetches what the store lacks of `j`'s source and puts the new version in use.
    fn renew(self: *Refresh, j: *Job) !void {
        const need = try self.lacking(j.path, j.want);
        if (platform.freeBytes(self.dir)) |free| if (free < need +| self.w.keep_free) {
            return j.end(.skipped, try msgfmt.allocPrint(self.arena, "its {d} MB to fetch would leave less than the {d} MB to be kept free on the disk, which has {d} MB", .{ need / 1_000_000, self.w.keep_free / 1_000_000, free / 1_000_000 }));
        };
        const t0 = std.time.milliTimestamp();
        var got: struct { files: u64 = 0, bytes: u64 = 0 } = .{};
        var todo = std.array_list.Managed(File).init(self.arena);
        for (j.want) |f| if (!try self.holds(j.path, f)) {
            try todo.append(f);
            got.files += 1;
            got.bytes += f.size;
        };
        fetchAll(self.arena, self.w.asks(), self.dir, j.path, todo.items) catch |e| switch (e) {
            error.Aborted, error.OutOfMemory => return e,
            else => return self.lost(j, e, try reasonOf(self.arena, e)),
        };
        const old: []const File = if (j.was) |w| w.files else &.{};
        var retired = std.array_list.Managed(copies.Retired).init(self.arena);
        if (j.was) |w| try retired.appendSlice(try self.dropRetired(j.path, w.retired));
        const now = std.time.milliTimestamp();
        for (old) |f| if (!named(j.want, f.local)) try retired.append(.{ .local = f.local, .at_ms = now });
        var i: usize = 0;
        while (i < retired.items.len) if (named(j.want, retired.items[i].local)) {
            _ = retired.swapRemove(i);
        } else {
            i += 1;
        };
        const st = try self.arena.create(State);
        st.* = .{ .path = j.path, .every_ms = j.every_ms, .checked_ms = self.listed_ms, .files = j.want, .retired = retired.items };
        if (now - self.listed_ms > least_again_ms) st.checked_ms = try self.recheck(j) orelse self.listed_ms;
        copies.write(self.arena, self.dir, st, true) catch |e| return self.unwritten(j, e);
        j.was = st;
        j.end(.copied, null);
        j.row.?.files = got.files;
        j.row.?.bytes = got.bytes;
        j.row.?.seconds = @as(f64, @floatFromInt(std.time.milliTimestamp() - t0)) / std.time.ms_per_s;
    }

    /// When `j`'s source was found, just now, to stand as it was listed; null when it
    /// does not, or cannot be asked.
    fn recheck(self: *Refresh, j: *Job) !?i64 {
        const now = std.time.milliTimestamp();
        const got = objstore.listObjects(self.arena, self.w.asks(), j.path) catch return null;
        var probe = Job{ .path = j.path, .every_ms = j.every_ms };
        const want = (try self.wanted(&probe, got)) orelse return null;
        return if (sameFiles(j.want, want)) now else null;
    }

    /// `retired` without the files deleted now, as no run can still be reading them.
    fn dropRetired(self: *Refresh, path: []const u8, retired: []const copies.Retired) ![]const copies.Retired {
        const now = std.time.milliTimestamp();
        var out = std.array_list.Managed(copies.Retired).init(self.arena);
        for (retired) |r| {
            if (now -| r.at_ms > self.w.keep_old_ms) {
                std.fs.cwd().deleteFile(try self.localPath(path, r.local)) catch |e| if (e != error.FileNotFound) try out.append(r);
            } else try out.append(r);
        }
        return out.items;
    }

    /// Deletes the copies of sources that no view names, once they have not served for
    /// as long as an old version stays.
    fn forget(self: *Refresh, declared: []const []const u8) !void {
        var top = try std.fs.cwd().openDir(self.dir, .{ .iterate = true });
        defer top.close();
        var gone = std.array_list.Managed([]const u8).init(self.arena);
        const now = std.time.milliTimestamp();
        var it = top.iterate();
        each: while (try it.next()) |e| {
            if (e.kind != .directory) continue;
            for (declared) |d| if (std.mem.eql(u8, &copies.keyOf(d), e.name)) continue :each;
            const st = (try copies.readFile(self.arena, try std.fs.path.join(self.arena, &.{ self.dir, e.name, copies.current_name }))) orelse continue;
            if (!std.mem.eql(u8, &copies.keyOf(st.path), e.name)) continue;
            const last = @max(st.checked_ms, st.unreachable_ms orelse st.checked_ms);
            if (now -| last > copies.limitMs(st.every_ms) +| self.w.keep_old_ms) try gone.append(try self.arena.dupe(u8, e.name));
        }
        for (gone.items) |n| top.deleteTree(n) catch {};
    }
};

/// How old a listing may be for a version just fetched to be dated by it.
const least_again_ms = 10 * std.time.ms_per_s;

fn named(files: []const File, local: []const u8) bool {
    for (files) |f| if (std.mem.eql(u8, f.local, local)) return true;
    return false;
}

fn sameFiles(a: []const File, b: []const File) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| if (x.size != y.size or !std.mem.eql(u8, x.name, y.name) or !std.mem.eql(u8, x.etag, y.etag) or !std.mem.eql(u8, x.local, y.local)) return false;
    return true;
}

/// An object's file: a hash of its name and version, then its extension for whoever
/// looks into the store.
fn localName(arena: std.mem.Allocator, url: []const u8, name: []const u8, etag: []const u8) ![]const u8 {
    const ext = std.fs.path.extension(url);
    const plain = ext.len <= 12 and for (ext[@min(1, ext.len)..]) |c| {
        if (!std.ascii.isAlphanumeric(c)) break false;
    } else true;
    return std.mem.concat(arena, u8, &.{ &copies.hashOf(&.{ name, etag }), if (plain) ext else "" });
}

fn reasonOf(arena: std.mem.Allocator, e: anyerror) ![]const u8 {
    if (eval.takeFailure(e)) |why| return arena.dupe(u8, why);
    return @errorName(e);
}

/// The listings that show every job's source: one for all those under a folder of one
/// bucket or container, else one each.
fn groupsOf(arena: std.mem.Allocator, jobs: []const Job) ![]Group {
    var out = std.array_list.Managed(Group).init(arena);
    each: for (jobs) |j| {
        for (out.items) |*g| if (common(g.prefix, j.path)) |p| {
            g.prefix = p;
            g.of += 1;
            continue :each;
        };
        try out.append(.{ .prefix = j.path });
    }
    return out.items;
}

fn groupFor(groups: []const Group, path: []const u8) *const Group {
    for (groups) |*g| if (std.mem.startsWith(u8, path, g.prefix)) return g;
    unreachable;
}

/// The deepest folder over both sources, null when that is no folder of a bucket or
/// container, whose whole listing may be long.
fn common(a: []const u8, b: []const u8) ?[]const u8 {
    const n = std.mem.indexOfDiff(u8, a, b) orelse return a;
    const cut = (std.mem.lastIndexOfScalar(u8, a[0..n], '/') orelse return null) + 1;
    const top = copies.folderAbove(a[0..cut]) orelse return null;
    if (std.ascii.startsWithIgnoreCase(a, "az://") and copies.folderAbove(top) == null) return null;
    return a[0..cut];
}

const piece_bytes = 8 << 20;
const max_fetchers = 16;

/// The most files of a source open for writing at once.
const batch_files = 64;

const Target = struct { file: File, url: []const u8, part: []const u8, to: []const u8, out: std.fs.File, left: std.atomic.Value(u64) };
const Piece = struct { of: *Target, off: u64, len: usize };

/// What the threads fetching a source share.
const Fetch = struct {
    client: *HttpClient,
    pieces: []const Piece,
    next: std.atomic.Value(usize) = .init(0),
    mu: std.Thread.Mutex = .{},
    failed: ?anyerror = null,
    why: [256]u8 = undefined,
    why_len: usize = 0,

    fn run(self: *Fetch) void {
        self.work() catch |e| {
            self.mu.lock();
            defer self.mu.unlock();
            if (self.failed != null) return;
            self.failed = e;
            const w = eval.takeFailure(e) orelse return;
            self.why_len = @min(w.len, self.why.len);
            @memcpy(self.why[0..self.why_len], w[0..self.why_len]);
        };
    }

    fn work(self: *Fetch) !void {
        var held = std.heap.ArenaAllocator.init(platform.gpa);
        defer held.deinit();
        var scratch = std.heap.ArenaAllocator.init(platform.gpa);
        defer scratch.deinit();
        var from: ?struct { t: *Target, r: *bytes.Remote } = null;
        defer if (from) |f| f.r.close();
        while (true) {
            {
                self.mu.lock();
                defer self.mu.unlock();
                if (self.failed != null) return;
            }
            if (driver.aborting()) return error.Aborted;
            const p = self.pieces[par.claim(&self.next, self.pieces.len, .monotonic) orelse return];
            if (from == null or from.?.t != p.of) {
                if (from) |f| f.r.close();
                from = null;
                _ = held.reset(.retain_capacity);
                from = .{ .t = p.of, .r = try bytes.Remote.openAs(held.allocator(), p.of.url, .{ .size = p.of.file.size, .etag = objstore.bareTag(p.of.file.etag) }) };
                from.?.r.client = self.client;
            }
            if (p.len > 0) try p.of.out.pwriteAll(try from.?.r.read(scratch.allocator(), p.off, p.len), p.off);
            _ = scratch.reset(.free_all);
            if (p.of.left.fetchSub(1, .acq_rel) == 1) try land(p.of);
        }
    }

    /// Gives a file fetched whole its name, once it is on the disk.
    fn land(t: *Target) !void {
        try platform.syncFile(t.out);
        try std.fs.cwd().rename(t.part, t.to);
    }
};

/// Fetches `files` of `source` into the store, each whole or not at all.
fn fetchAll(arena: std.mem.Allocator, client: *HttpClient, dir: []const u8, source: []const u8, files: []const File) !void {
    const folder = try std.fs.path.join(arena, &.{ dir, &copies.keyOf(source) });
    try std.fs.cwd().makePath(folder);
    var at: usize = 0;
    while (at < files.len) : (at += batch_files) try fetchSome(arena, client, folder, source, files[at..@min(at + batch_files, files.len)]);
    var d = try std.fs.cwd().openDir(folder, .{ .iterate = true });
    defer d.close();
    try platform.syncDir(d.fd);
}

fn fetchSome(arena: std.mem.Allocator, client: *HttpClient, folder: []const u8, source: []const u8, files: []const File) !void {
    const targets = try arena.alloc(Target, files.len);
    var opened: usize = 0;
    defer for (targets[0..opened]) |*t| {
        t.out.close();
        if (t.left.load(.acquire) > 0) std.fs.cwd().deleteFile(t.part) catch {};
    };
    var pieces = std.array_list.Managed(Piece).init(arena);
    for (files, targets) |f, *t| {
        const to = try std.fs.path.join(arena, &.{ folder, f.local });
        const part = try std.mem.concat(arena, u8, &.{ to, copies.part_suffix });
        const n = @max(1, std.math.divCeil(u64, f.size, piece_bytes) catch unreachable);
        t.* = .{ .file = f, .url = try std.mem.concat(arena, u8, &.{ source, f.name }), .part = part, .to = to, .out = try std.fs.cwd().createFile(part, .{}), .left = .init(n) };
        opened += 1;
        for (0..n) |k| {
            const off = k * piece_bytes;
            try pieces.append(.{ .of = t, .off = off, .len = @intCast(@min(piece_bytes, f.size - off)) });
        }
    }
    var fetch = Fetch{ .client = client, .pieces = pieces.items };
    var threads: [max_fetchers - 1]std.Thread = undefined;
    var started: usize = 0;
    while (started < threads.len and started + 1 < pieces.items.len) : (started += 1)
        threads[started] = platform.spawn(.{}, Fetch.run, .{&fetch}) catch break;
    fetch.run();
    for (threads[0..started]) |t| t.join();
    if (fetch.failed) |e| return if (fetch.why_len > 0) eval.explain(e, fetch.why[0..fetch.why_len]) else e;
}

const testing = std.testing;
const BucketServer = @import("../testing/http_fake.zig").BucketServer;

/// A store and a bucket of a test, `t.ago` turning its clock back for every copy.
const Fixture = struct {
    srv: BucketServer = undefined,
    dir: []const u8 = "",
    a: std.mem.Allocator,

    fn start(self: *Fixture, tmp: *std.testing.TmpDir, keep_free: u64, keep_old_ms: u64) !void {
        self.dir = try std.fs.path.join(self.a, &.{ try tmp.dir.realpathAlloc(self.a, "."), "store" });
        try self.srv.start(testing.allocator);
        try self.srv.use(self.a);
        try copies.use(testing.allocator, self.dir);
        allow(keep_free, keep_old_ms);
    }

    fn stop(self: *Fixture) void {
        disallow();
        copies.stop();
        self.srv.stop();
    }

    fn refreshed(self: *Fixture, views: []const View) ![]const Row {
        const paths = try self.a.alloc([]const u8, views.len);
        for (views, paths) |v, *p| p.* = v.path;
        const rows = try refresh(self.a, views, paths);
        copies.beginRun();
        return rows;
    }

    fn text(self: *Fixture, path: []const u8) ![]const u8 {
        return std.fs.cwd().readFileAlloc(self.a, copies.find(self.a, path).copy.local, 64 << 20);
    }

    /// Has the copy of `path` last checked `ms` ago, and what it retired as long ago.
    fn age(self: *Fixture, path: []const u8, ms: i64) !void {
        var st = (try copies.read(self.a, self.dir, path)).?.*;
        st.checked_ms -= ms;
        const rs = try self.a.dupe(copies.Retired, st.retired);
        for (rs) |*r| r.at_ms -= ms;
        st.retired = rs;
        try copies.write(self.a, self.dir, &st, false);
        copies.beginRun();
    }

    fn files(self: *Fixture, path: []const u8) !usize {
        var d = std.fs.cwd().openDir(try std.fs.path.join(self.a, &.{ self.dir, &copies.keyOf(path) }), .{ .iterate = true }) catch return 0;
        defer d.close();
        var it = d.iterate();
        var n: usize = 0;
        while (try it.next()) |_| n += 1;
        return n;
    }
};

test "a refresh copies files and folders by one listing, then only what changed, and keeps an old version's files a while" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var fx = Fixture{ .a = a };
    try fx.start(&tmp, 0, 60_000);
    defer fx.stop();
    const big = try a.alloc(u8, 2 * piece_bytes + 12_345);
    for (big, 0..) |*x, i| x.* = @truncate(i *% 2654435761 >> 13);
    try fx.srv.put("serve/big.parquet", big);
    try fx.srv.put("serve/empty.csv", "");
    try fx.srv.put("serve/f/2024.parquet", "y24");
    try fx.srv.put("serve/f/2025.parquet", "y25");
    try fx.srv.put("serve/f/", "");
    try fx.srv.put("serve/other", "not asked for");
    const views = [_]View{
        .{ .name = "big", .path = "s3://b/serve/big.parquet", .every_ms = 60_000 },
        .{ .name = "f", .path = "s3://b/serve/f/", .every_ms = 60_000 },
        .{ .name = "e", .path = "s3://b/serve/empty.csv", .every_ms = 60_000 },
        .{ .name = "big2", .path = "s3://b/serve/big.parquet", .every_ms = 1_000 },
        .{ .name = "none", .path = "s3://b/serve/none.parquet", .every_ms = 60_000 },
    };
    const first = try fx.refreshed(&views);
    for (first[0..4]) |r| try testing.expect(r.outcome == .copied and r.reason == null and r.checked_ms != null);
    try testing.expect(first[0].bytes == big.len and first[0].files == 1 and first[1].files == 2 and first[1].bytes == 6 and first[3].files == 0);
    try testing.expect(first[4].outcome == .failed and first[4].checked_ms == null);
    try testing.expectEqualStrings("the store has no object at `s3://b/serve/none.parquet`", first[4].reason.?);
    try testing.expectEqual(@as(usize, 1), fx.srv.lists.load(.seq_cst));
    try testing.expectEqual(@as(usize, 3 + 2), fx.srv.gets.load(.seq_cst));
    try testing.expect(std.mem.eql(u8, big, try fx.text(views[0].path)));
    try testing.expectEqualStrings("", try fx.text(views[2].path));
    try testing.expectEqualStrings("y25", try fx.text("s3://b/serve/f/2025.parquet"));
    try testing.expectEqual(@as(u64, 1_000), (try copies.read(a, fx.dir, views[0].path)).?.every_ms);

    try fx.srv.put("serve/f/2025.parquet", "y25 again");
    try fx.srv.put("serve/f/2026.parquet", "y26");
    fx.srv.remove("serve/f/2024.parquet");
    const gets = fx.srv.gets.load(.seq_cst);
    const second = try fx.refreshed(views[0..4]);
    try testing.expect(second[0].outcome == .unchanged and second[0].bytes == 0 and second[2].outcome == .unchanged);
    try testing.expect(second[1].outcome == .copied and second[1].files == 2 and second[1].bytes == 12);
    try testing.expectEqual(gets + 2, fx.srv.gets.load(.seq_cst));
    try testing.expectEqualStrings("y25 again", try fx.text("s3://b/serve/f/2025.parquet"));
    try testing.expect(copies.find(a, "s3://b/serve/f/2024.parquet") == .missing);

    try testing.expectEqual(@as(usize, 1 + 4), try fx.files(views[1].path));
    _ = try fx.refreshed(views[1..2]);
    try testing.expectEqual(@as(usize, 1 + 4), try fx.files(views[1].path));
    try fx.age(views[1].path, 61_000);
    _ = try fx.refreshed(views[1..2]);
    try testing.expectEqual(@as(usize, 1 + 2), try fx.files(views[1].path));
}

test "a source out of reach is noted and its copy serves on; a fetch cut short leaves the version in use, and the next one makes it whole" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var fx = Fixture{ .a = a };
    try fx.start(&tmp, 0, 60_000);
    defer fx.stop();
    const retry = @import("../net/retry.zig");
    retry.no_wait = true;
    defer retry.no_wait = false;
    const v = [_]View{ .{ .name = "x", .path = "s3://b/d/x.parquet", .every_ms = 60_000 }, .{ .name = "y", .path = "s3://b/d/y.parquet", .every_ms = 60_000 } };
    try fx.srv.put("d/x.parquet", "one");
    _ = try fx.refreshed(v[0..1]);
    try fx.age(v[0].path, 3_600_000);
    try testing.expect(!copies.serves(v[0].path));

    fx.srv.down.store(true, .seq_cst);
    const down = try fx.refreshed(&v);
    try testing.expect(down[0].outcome == .@"unreachable" and down[1].outcome == .@"unreachable" and down[0].reason != null);
    try testing.expect(down[0].checked_ms.? < std.time.milliTimestamp() - 3_500_000 and down[1].checked_ms == null);
    try testing.expect(copies.serves(v[0].path) and !copies.serves(v[1].path));

    fx.srv.down.store(false, .seq_cst);
    try fx.srv.put("d/x.parquet", "two two two");
    fx.srv.cut.store(100, .seq_cst);
    const cut = try fx.refreshed(v[0..1]);
    try testing.expect(cut[0].outcome == .@"unreachable");
    try testing.expectEqualStrings("one", try fx.text(v[0].path));
    try testing.expectEqual(@as(usize, 2), try fx.files(v[0].path));

    fx.srv.cut.store(0, .seq_cst);
    const ok = try fx.refreshed(v[0..1]);
    try testing.expect(ok[0].outcome == .copied);
    try testing.expectEqualStrings("two two two", try fx.text(v[0].path));
    try testing.expect((try copies.read(a, fx.dir, v[0].path)).?.unreachable_ms == null);
}

test "a store that takes a request and says nothing is out of reach within a few tries, in a listing and in a fetch" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var fx = Fixture{ .a = a };
    try fx.start(&tmp, 0, 60_000);
    defer fx.stop();
    const retry = @import("../net/retry.zig");
    retry.no_wait = true;
    defer retry.no_wait = false;
    const v = [_]View{.{ .name = "x", .path = "s3://b/d/x.parquet", .every_ms = 60_000 }};
    try fx.srv.put("d/x.parquet", "one");
    _ = try fx.refreshed(&v);
    try fx.srv.put("d/x.parquet", "two");
    for ([_]BucketServer.Silent{ .all, .gets }) |s| {
        try fx.age(v[0].path, 3_600_000);
        fx.srv.hush(s);
        const t0 = std.time.milliTimestamp();
        const r = try fx.refreshed(&v);
        try testing.expect(r[0].outcome == .@"unreachable" and std.time.milliTimestamp() - t0 < 8_000);
        try testing.expectEqualStrings("one", try fx.text(v[0].path));
    }
    fx.srv.hush(.none);
    try testing.expect((try fx.refreshed(&v))[0].outcome == .copied);
}

test "a refresh leaves the disk its free bytes, one process at a time writes the store, and a half written file goes with the next that does" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var fx = Fixture{ .a = a };
    try fx.start(&tmp, std.math.maxInt(u64), 60_000);
    defer fx.stop();
    const v = [_]View{.{ .name = "x", .path = "s3://b/x.parquet", .every_ms = 60_000 }};
    try fx.srv.put("x.parquet", "one");
    const full = try fx.refreshed(&v);
    try testing.expect(full[0].outcome == .skipped and std.mem.indexOf(u8, full[0].reason.?, "to be kept free on the disk") != null);
    try testing.expect(copies.find(a, v[0].path) == .source);

    disallow();
    allow(0, 60_000);
    const held = try std.fs.cwd().openFile(try std.fs.path.join(a, &.{ fx.dir, "lock" }), .{});
    try testing.expect(try held.tryLock(.exclusive));
    const busy = try fx.refreshed(&v);
    try testing.expect(busy[0].outcome == .busy and busy[0].reason == null and busy[0].checked_ms == null);
    held.close();
    const folder = try std.fs.path.join(a, &.{ fx.dir, &copies.keyOf(v[0].path) });
    try std.fs.cwd().makePath(folder);
    try std.fs.cwd().writeFile(.{ .sub_path = try std.fs.path.join(a, &.{ folder, "ab.parquet.part" }), .data = "half" });
    try testing.expect((try fx.refreshed(&v))[0].outcome == .copied);
    try testing.expectEqual(@as(usize, 2), try fx.files(v[0].path));
}

test "the copies of a source no view names go once they have long stopped serving, a declared one's stay" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var fx = Fixture{ .a = a };
    try fx.start(&tmp, 0, 60_000);
    defer fx.stop();
    const v = [_]View{ .{ .name = "x", .path = "s3://b/d/x", .every_ms = 60_000 }, .{ .name = "y", .path = "s3://b/d/y", .every_ms = 60_000 }, .{ .name = "z", .path = "s3://b/d/z", .every_ms = 60_000 } };
    for ([_][]const u8{ "d/x", "d/y", "d/z" }) |k| try fx.srv.put(k, k);
    _ = try fx.refreshed(&v);
    try fx.age(v[1].path, 3_600_000);
    try fx.age(v[2].path, 3_600_000);
    _ = try refresh(a, v[0..1], &.{ v[0].path, v[1].path });
    try testing.expect(try fx.files(v[0].path) == 2 and try fx.files(v[1].path) == 2 and try fx.files(v[2].path) == 0);
    try fx.age(v[1].path, 0);
    _ = try refresh(a, v[0..1], &.{v[0].path});
    try testing.expectEqual(@as(usize, 0), try fx.files(v[1].path));
}

test "sources of one bucket's folder share a listing, others have their own" {
    const cases = [_]struct { []const u8, []const u8, ?[]const u8 }{
        .{ "s3://b/serve/x.parquet", "s3://b/serve/f/", "s3://b/serve/" },
        .{ "s3://b/serve/a/x", "s3://b/serve/a/y", "s3://b/serve/a/" },
        .{ "s3://b/serve/", "s3://b/serve/f/", "s3://b/serve/" },
        .{ "s3://b/x", "s3://b/y", null },
        .{ "s3://b/serve/x", "s3://b/lake/x", null },
        .{ "s3://b/d/x", "s3://c/d/x", null },
        .{ "az://acct/c/x", "az://acct/c/y", null },
        .{ "az://acct/c/d/x", "az://acct/c/d/y", "az://acct/c/d/" },
        .{ "az://acct/c/x", "az://acct/d/x", null },
    };
    for (cases) |c| {
        const got = common(c[0], c[1]);
        if (c[2]) |want| try testing.expectEqualStrings(want, got.?) else try testing.expect(got == null);
    }
}
