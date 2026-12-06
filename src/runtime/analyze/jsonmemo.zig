//! The columns of a JSON input typed offline, kept for the next statement or pass
//! that types it again. A run types one input in its check, again where it pushes
//! down, and a document the inference reads whole (an `items` path, one object of
//! rows) costs each of them a full parse. Only an input read whole is kept: its key
//! is its path, size and a hash of its bytes, so a file rewritten since, by this run
//! or a host, is typed afresh, and hashing it costs a fraction of the parse it
//! saves. An input sampled from its first rows is cheap to type and never hashed.

const std = @import("std");
const types = @import("../../lang/types.zig");
const json = @import("../../format/json/read.zig");
const filemap = @import("../../base/filemap.zig");
const platform = @import("../../base/platform.zig");

const slots = 8;

const Entry = struct {
    arena: *std.heap.ArenaAllocator,
    path: []const u8,
    size: u64,
    hash: u64,
    opts: u64,
    schema: types.Schema,
};

var lock: std.Thread.Mutex = .{};
var entries: [slots]?Entry = @splat(null);
var next_slot: usize = 0;

fn optsKey(o: json.Options) u64 {
    var h = std.hash.Wyhash.init(0);
    h.update(o.items orelse "\x00");
    h.update(std.mem.asBytes(&o.shape));
    h.update(std.mem.asBytes(&o.sample));
    return h.final();
}

fn sizeOf(path: []const u8) ?u64 {
    const st = std.fs.cwd().statFile(path) catch return null;
    return st.size;
}

fn hashOf(path: []const u8) ?u64 {
    const f = std.fs.cwd().openFile(path, .{}) catch return null;
    defer f.close();
    const m = filemap.whole(f) catch return null;
    defer filemap.release(m);
    return std.hash.Wyhash.hash(0, m);
}

fn copy(a: std.mem.Allocator, s: types.Schema) error{OutOfMemory}!types.Schema {
    const fields = try a.alloc(types.Schema.Field, s.fields.len);
    for (s.fields, fields) |f, *o| o.* = .{ .name = try a.dupe(u8, f.name), .ty = try f.ty.dupe(a), .rel = try a.dupe(u8, f.rel), .base = try a.dupe(u8, f.base), .clash = f.clash };
    return .{ .fields = fields };
}

/// The columns kept for `path` read with `opts`, copied into `arena`, when its
/// bytes are still the ones typed.
pub fn get(arena: std.mem.Allocator, path: []const u8, opts: json.Options) ?types.Schema {
    lock.lock();
    defer lock.unlock();
    const size = sizeOf(path) orelse return null;
    const ok = optsKey(opts);
    var hash: ?u64 = null;
    for (&entries) |*slot| if (slot.*) |e| {
        if (e.size != size or e.opts != ok or !std.mem.eql(u8, e.path, path)) continue;
        if (hash == null) hash = hashOf(path) orelse return null;
        if (e.hash != hash.?) continue;
        return copy(arena, e.schema) catch null;
    };
    return null;
}

/// Keeps `schema` as the columns of `path` read with `opts`.
pub fn put(path: []const u8, opts: json.Options, schema: types.Schema) void {
    lock.lock();
    defer lock.unlock();
    const size = sizeOf(path) orelse return;
    const hash = hashOf(path) orelse return;
    const ar = platform.gpa.create(std.heap.ArenaAllocator) catch return;
    ar.* = std.heap.ArenaAllocator.init(platform.gpa);
    const a = ar.allocator();
    const e = Entry{
        .arena = ar,
        .path = a.dupe(u8, path) catch return drop(ar),
        .size = size,
        .hash = hash,
        .opts = optsKey(opts),
        .schema = copy(a, schema) catch return drop(ar),
    };
    for (&entries) |*slot| if (slot.*) |old| if (old.opts == e.opts and std.mem.eql(u8, old.path, path)) {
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

test "jsonmemo: a file typed whole is answered again while its bytes stand, and typed afresh once they change" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "d.json", .data = "{\"a\":1}" });
    const path = try tmp.dir.realpathAlloc(a, "d.json");
    const opts = json.Options{ .items = "rows" };
    const schema = types.Schema{ .fields = &.{.{ .name = "a", .ty = types.Type.init(.int) }} };
    try std.testing.expect(get(a, path, opts) == null);
    put(path, opts, schema);
    const got = get(a, path, opts).?;
    try std.testing.expectEqualStrings("a", got.fields[0].name);
    try std.testing.expect(get(a, path, .{ .items = "other" }) == null);
    try tmp.dir.writeFile(.{ .sub_path = "d.json", .data = "{\"b\":1}" });
    try std.testing.expect(get(a, path, opts) == null);
}
