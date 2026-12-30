//! The columns of a local file typed offline, kept for the next time they are asked
//! for. Placing a statement's filters and joins asks which columns a file has once for
//! every name it places, and each answer opened the file: a Parquet footer copied, a
//! CSV sampled, a workbook unzipped, hundreds of times over a statement of a few joins.
//!
//! A file is known by its path, inode, size and times, with the options it is read
//! under. A rewrite within one tick of the filesystem's clock can leave all of those as
//! they were, so a file is kept only when its last change was `settled` old as it was
//! read, and one just written is typed again until then. A folder, a pattern, an
//! archive's member and anything not local are typed each time, as is a read with an
//! option whose value only the run knows.

const ast = @import("../../lang/ast.zig");
const csv = @import("../../format/csv.zig");
const dupeSchema = @import("../connect/catalog_cache.zig").dupeSchema;
const folder = @import("../../store/folder.zig");
const ftp = @import("../../store/ftp.zig");
const platform = @import("../../base/platform.zig");
const std = @import("std");
const types = @import("../../lang/types.zig");

const slots = 64;

/// How old a file's last change must be: past the coarsest clock a filesystem keeps
/// (FAT's two seconds). A test over files of its own sets it to 0.
pub var settled: i128 = 2 * std.time.ns_per_s;

pub const Key = struct {
    path: []const u8,
    opts: u64,
    inode: std.fs.File.INode,
    size: u64,
    changed: i128,
    written: i128,
    keep: bool,

    fn same(a: Key, b: Key) bool {
        return a.opts == b.opts and a.inode == b.inode and a.size == b.size and a.changed == b.changed and a.written == b.written and std.mem.eql(u8, a.path, b.path);
    }
};

const Entry = struct { arena: *std.heap.ArenaAllocator, key: Key, schema: types.Schema };

var lock: std.Thread.Mutex = .{};
var entries: [slots]?Entry = @splat(null);
var next_slot: usize = 0;

/// What the file at `path`, read under `hints`, is known by, taken before it is read;
/// null when it is not one local file or its options are not all known.
pub fn keyOf(path: []const u8, hints: []const ast.Hint) ?Key {
    if (csv.CsvReader.isUrl(path) or ftp.isUrl(path) or folder.isMany(path)) return null;
    const opts = digest(hints) orelse return null;
    const now = std.time.nanoTimestamp();
    const st = std.fs.cwd().statFile(path) catch return null;
    if (st.kind != .file) return null;
    return .{ .path = path, .opts = opts, .inode = st.inode, .size = st.size, .changed = st.ctime, .written = st.mtime, .keep = @max(st.ctime, st.mtime) <= now - settled };
}

fn digest(hints: []const ast.Hint) ?u64 {
    var h = std.hash.Wyhash.init(0);
    for (hints) |x| {
        std.hash.autoHashStrat(&h, x.key, .Deep);
        std.hash.autoHash(&h, std.meta.activeTag(x.value));
        switch (x.value) {
            .flag => {},
            .str, .ident => |s| std.hash.autoHashStrat(&h, s, .Deep),
            .int => |i| std.hash.autoHash(&h, i),
            .expr, .later => return null,
        }
    }
    return h.final();
}

/// The columns kept for `key`, copied into `arena`.
pub fn get(arena: std.mem.Allocator, key: Key) ?types.Schema {
    lock.lock();
    defer lock.unlock();
    for (&entries) |*slot| if (slot.*) |e| if (e.key.same(key)) return dupeSchema(arena, e.schema) catch null;
    return null;
}

/// Keeps `schema` as the columns of the file `key` was taken of, in the place of what
/// was kept of that path and options before.
pub fn put(key: Key, schema: types.Schema) void {
    if (!key.keep) return;
    const ar = platform.gpa.create(std.heap.ArenaAllocator) catch return;
    ar.* = std.heap.ArenaAllocator.init(platform.gpa);
    var e = Entry{ .arena = ar, .key = key, .schema = dupeSchema(ar.allocator(), schema) catch return drop(ar) };
    e.key.path = ar.allocator().dupe(u8, key.path) catch return drop(ar);
    lock.lock();
    defer lock.unlock();
    for (&entries) |*slot| if (slot.*) |old| if (old.key.opts == key.opts and std.mem.eql(u8, old.key.path, key.path)) {
        drop(old.arena);
        slot.* = e;
        return;
    };
    if (entries[next_slot]) |old| drop(old.arena);
    entries[next_slot] = e;
    next_slot = (next_slot + 1) % slots;
}

fn drop(ar: *std.heap.ArenaAllocator) void {
    ar.deinit();
    platform.gpa.destroy(ar);
}

test "filememo: a file's columns are kept until it changes, by its options, and never while its last change is fresh" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "a\n1\n" });
    const path = try tmp.dir.realpathAlloc(a, "d.csv");
    const schema = types.Schema{ .fields = &.{.{ .name = "a", .ty = types.Type.init(.int) }} };
    const fresh = keyOf(path, &.{}).?;
    try std.testing.expect(!fresh.keep);
    put(fresh, schema);
    try std.testing.expect(get(a, fresh) == null);

    const was = settled;
    settled = 0;
    defer settled = was;
    put(keyOf(path, &.{}).?, schema);
    try std.testing.expectEqualStrings("a", get(a, keyOf(path, &.{}).?).?.fields[0].name);
    const delim = [_]ast.Hint{.{ .key = "delimiter", .value = .{ .str = ";" }, .pos = .{ .line = 1, .col = 1 } }};
    try std.testing.expect(get(a, keyOf(path, &delim).?) == null);
    const later = [_]ast.Hint{.{ .key = "delimiter", .value = .later, .pos = .{ .line = 1, .col = 1 } }};
    try std.testing.expect(keyOf(path, &later) == null);
    try std.testing.expect(keyOf(std.fs.path.dirname(path).?, &.{}) == null);
    try tmp.dir.writeFile(.{ .sub_path = "d.csv", .data = "b,c\n1,2\n" });
    try std.testing.expect(get(a, keyOf(path, &.{}).?) == null);
}
