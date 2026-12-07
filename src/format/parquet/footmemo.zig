//! Parsed Parquet footers kept for the next open of the same file. A run opens one
//! file's footer several times (the check types it, pushdown types it again, the plan
//! estimates it and the read opens it), and on a wide file the Thrift parse is most
//! of what a small query costs. A footer is matched by its bytes, which the open
//! reads anyway, so a rewritten file is parsed afresh, and each open is handed its
//! own copy in its own arena: nothing it holds lives in the memo.

const std = @import("std");
const platform = @import("../../base/platform.zig");
const parquet = @import("footer.zig");

const slots = 16;
const max_footer = 4 << 20;

const Entry = struct {
    arena: *std.heap.ArenaAllocator,
    hash: u64,
    md: parquet.FileMetaData,
};

var lock: std.Thread.Mutex = .{};
var entries: [slots]?Entry = @splat(null);
var next_slot: usize = 0;

/// The footer `bytes` parse to, copied into `arena`: from the memo when these bytes
/// were parsed before, else parsed and kept.
pub fn parse(arena: std.mem.Allocator, bytes: []const u8) parquet.Error!parquet.FileMetaData {
    if (bytes.len > max_footer) return parquet.parseFooter(arena, bytes);
    const h = std.hash.Wyhash.hash(0, bytes);
    if (get(arena, h, bytes)) |md| return md;
    const md = try parquet.parseFooter(arena, bytes);
    put(h, md);
    return md;
}

fn get(arena: std.mem.Allocator, h: u64, bytes: []const u8) ?parquet.FileMetaData {
    lock.lock();
    defer lock.unlock();
    for (&entries) |*slot| if (slot.*) |e| {
        if (e.hash != h or !std.mem.eql(u8, e.md.raw, bytes)) continue;
        return copy(arena, e.md) catch null;
    };
    return null;
}

fn put(h: u64, md: parquet.FileMetaData) void {
    const ar = platform.gpa.create(std.heap.ArenaAllocator) catch return;
    ar.* = std.heap.ArenaAllocator.init(platform.gpa);
    const kept = copy(ar.allocator(), md) catch {
        ar.deinit();
        platform.gpa.destroy(ar);
        return;
    };
    lock.lock();
    defer lock.unlock();
    for (&entries) |*slot| if (slot.*) |e| if (e.hash == h and std.mem.eql(u8, e.md.raw, md.raw)) {
        drop(ar);
        return;
    };
    if (entries[next_slot]) |old| drop(old.arena);
    entries[next_slot] = .{ .arena = ar, .hash = h, .md = kept };
    next_slot = (next_slot + 1) % slots;
}

fn drop(ar: *std.heap.ArenaAllocator) void {
    ar.deinit();
    platform.gpa.destroy(ar);
}

/// `md` copied into `a`: its footer bytes once, the names and statistics the parse
/// left pointing into them pointed into the copy, every other slice copied.
fn copy(a: std.mem.Allocator, md: parquet.FileMetaData) error{OutOfMemory}!parquet.FileMetaData {
    const c = Copy{ .a = a, .from = md.raw, .to = try a.dupe(u8, md.raw) };
    var out = try c.deep(parquet.FileMetaData, md);
    out.raw = c.to;
    return out;
}

const Copy = struct {
    a: std.mem.Allocator,
    from: []const u8,
    to: []const u8,

    /// `v` with every slice it reaches copied, bytes within the footer rebased.
    fn deep(c: Copy, comptime T: type, v: T) error{OutOfMemory}!T {
        switch (@typeInfo(T)) {
            .pointer => |p| {
                comptime std.debug.assert(p.size == .slice);
                if (p.child == u8 and p.is_const) if (c.within(v)) |at| return c.to[at..][0..v.len];
                const out = try c.a.alloc(p.child, v.len);
                if (comptime flat(p.child)) @memcpy(out, v) else for (v, out) |x, *o| {
                    o.* = try c.deep(p.child, x);
                }
                return out;
            },
            .optional => |o| return if (v) |x| try c.deep(o.child, x) else null,
            .@"struct" => |s| {
                var out = v;
                inline for (s.fields) |f| @field(out, f.name) = try c.deep(f.type, @field(v, f.name));
                return out;
            },
            .@"union" => switch (v) {
                inline else => |x, tag| return @unionInit(T, @tagName(tag), try c.deep(@TypeOf(x), x)),
            },
            else => return v,
        }
    }

    fn within(c: Copy, b: []const u8) ?usize {
        const lo = @intFromPtr(c.from.ptr);
        const at = @intFromPtr(b.ptr);
        if (at < lo or at + b.len > lo + c.from.len) return null;
        return at - lo;
    }
};

/// Whether a `T` holds no slice, so a slice of them copies as bytes.
fn flat(comptime T: type) bool {
    return switch (@typeInfo(T)) {
        .pointer => false,
        .optional => |o| flat(o.child),
        .@"struct" => |s| inline for (s.fields) |f| {
            if (!flat(f.type)) break false;
        } else true,
        .@"union" => |u| inline for (u.fields) |f| {
            if (!flat(f.type)) break false;
        } else true,
        else => true,
    };
}

test "footmemo: a footer parsed once is handed back as a copy of its own, and other bytes parse afresh" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const footer = [_]u8{ 0x15, 0x02, 0x19, 0x1c, 0x48, 0x01, 0x74, 0x00, 0x16, 0x06, 0x19, 0x0c, 0x00 };
    const one = try parse(a, &footer);
    const two = try parse(a, &footer);
    try std.testing.expectEqual(one.num_rows, two.num_rows);
    try std.testing.expectEqualStrings("t", two.schema[0].name);
    try std.testing.expect(two.schema.ptr != one.schema.ptr);
    try std.testing.expect(two.schema[0].name.ptr != one.schema[0].name.ptr);
    var other = footer;
    other[9] = 0x08;
    const three = try parse(a, &other);
    try std.testing.expectEqual(@as(i64, 4), three.num_rows);
    try std.testing.expectEqual(@as(i64, 3), two.num_rows);
}
