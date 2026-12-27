//! Groups rolled up: those of all the keys of a GROUP BY over grouping sets merged into
//! the groups of one set, which keeps some of the keys and has the others NULL. Every
//! accumulator merges, DISTINCT values too, so a set costs its groups and not the rows
//! again. A set's groups are kept apart from the other sets', so a NULL a key's data
//! holds never meets the NULL of a key the set leaves out.

const Aggregate = @import("../aggregate.zig").Aggregate;
const FixedKey = Aggregate.FixedKey;
const GroupMerge = @import("groups.zig").GroupMerge;
const Value = @import("../../value.zig").Value;
const column = @import("../../column.zig");
const driver = @import("../../driver.zig");
const keyhash = @import("../../keyhash.zig");
const keytable = @import("../../keytable.zig");
const pagecache = @import("../../pagecache.zig");
const pairs = @import("pairs.zig");
const std = @import("std");

/// The keys a set keeps, and which of `of` shares of its groups, by their hash, to
/// make: a set of many groups is made on several threads, a share each.
pub const Take = struct { keeps: []const bool, share: usize = 0, of: usize = 1 };

/// Merges the groups of `src`, a merge of one partition not settled yet, into `dst`,
/// started like it, which may take several in turn. `src` is only read. Keys held as
/// words in one partition and as bytes in another hash alike, a text by its own hash.
pub fn into(dst: *GroupMerge, src: *const GroupMerge, take: Take) !void {
    var tmp = std.heap.ArenaAllocator.init(pagecache.process);
    defer tmp.deinit();
    const scratch = tmp.allocator();
    const remap = try scratch.alloc(u32, src.set.len);
    const kinds = src.set.key_kinds;
    var key: std.ArrayListUnmanaged(u8) = .empty;
    switch (src.set.store) {
        .fixed => |st| {
            const vals = try scratch.alloc(i64, st.nkeys);
            const hashed = try scratch.alloc(i64, st.nkeys);
            var sl = driver.slices(0, src.set.len);
            while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                const rec = st.at(i);
                var mask = rec.mask.*;
                for (vals, hashed, rec.keys, take.keeps, kinds, 0..) |*v, *hv, k, keep, kind, j| {
                    const bit = @as(u64, 1) << @intCast(j);
                    if (!keep) mask |= bit;
                    v.* = if (keep) k else 0;
                    hv.* = if (mask & bit == 0 and column.storageOf(kind) == .bytes) @bitCast(keytable.strHash(src.set.strs.?.at(@intCast(k)))) else v.*;
                }
                const h = keytable.fixedHash(hashed, mask);
                const words = FixedKey{ .vals = vals, .mask = mask };
                if (!mine(h, take)) {
                    remap[i] = pairs.no_group;
                } else if (dst.set.store == .fixed) {
                    remap[i] = try dst.take(h, words, rec.tail);
                } else {
                    key.clearRetainingCapacity();
                    try keytable.KeyBytes.putWords(&key, scratch, kinds, words, src.set.strs);
                    remap[i] = try dst.take(h, @as([]const u8, key.items), rec.tail);
                }
            };
        },
        .bytes => |st| {
            try dst.keysAsBytes();
            const hashed = try scratch.alloc(i64, take.keeps.len);
            var sl = driver.slices(0, src.set.len);
            while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                const rec = st.at(i);
                key.clearRetainingCapacity();
                var mask: u64 = 0;
                var cells = keytable.KeyBytes.Cells{ .rest = rec.key.* };
                for (hashed, take.keeps, kinds, 0..) |*hv, keep, kind, j| {
                    const was = cells.rest;
                    const cell = cells.next(column.storageOf(kind));
                    const held = keep and cell != .null;
                    if (!held) mask |= @as(u64, 1) << @intCast(j);
                    hv.* = if (!held) 0 else switch (cell) {
                        .word => |w| w,
                        .text => |t| @bitCast(keytable.strHash(t)),
                        .null => unreachable,
                    };
                    if (held) try key.appendSlice(scratch, was[0 .. was.len - cells.rest.len]) else try keytable.KeyBytes.putNull(&key, scratch, kind);
                }
                const h = keytable.fixedHash(hashed, mask);
                remap[i] = if (mine(h, take)) try dst.take(h, @as([]const u8, key.items), rec.tail) else pairs.no_group;
            };
        },
        .boxed => |st| {
            const vals = try scratch.alloc(Value, take.keeps.len);
            var sl = driver.slices(0, src.set.len);
            while (try sl.next()) |s| for (s[0]..s[1]) |i| {
                const rec = st.at(i);
                for (vals, rec.keys, take.keeps) |*v, k, keep| v.* = if (keep) k else .null;
                const h = keyhash.MultiKeyCtx.hash(.{}, vals);
                remap[i] = if (mine(h, take)) try dst.take(h, @as([]const Value, vals), rec.tail) else pairs.no_group;
            };
        },
        .single => unreachable,
    }
    for (dst.pairs, src.pairs) |*d, *s| {
        for (0..s.parts.len) |p| try d.absorb(0, s, p, remap);
    }
}

inline fn mine(h: u64, take: Take) bool {
    return take.of == 1 or keytable.partOf(h) % take.of == take.share;
}

test "roll: a set's groups are the same whether the partitions hold their keys as words, as bytes or boxed, in one share or several, distinct values and medians with them" {
    const testing = std.testing;
    const tu = @import("../testing_util.zig");
    const ast = @import("../../../lang/ast.zig");
    const types = @import("../../../lang/types.zig");
    const Batch = @import("../../batch.zig").Batch;
    const Scan = @import("../../op.zig").Scan;
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const int = types.Type.init(.int).asNullable();
    const text = types.Type.init(.string).asNullable();
    const v = ast.Expr{ .field = .{ .parts = &[_][]const u8{"v"} } };
    const dec = types.Type.decimal(10, 0).asNullable();
    const n = 3000;
    const takes = [_][]const bool{ &.{ true, false }, &.{ false, true }, &.{ false, false } };
    for ([_][3]usize{ .{ 7, 7, 7 }, .{ 7, n, 7 }, .{ n, 7, 7 } }) |distinct_keys| for ([_]bool{ false, true }) |boxed| for (takes) |keeps| for ([_]usize{ 1, 3 }) |of| {
        const jty = if (boxed) dec else int;
        const in = types.Schema{ .fields = &.{ .{ .name = "k", .ty = text }, .{ .name = "j", .ty = jty }, .{ .name = "v", .ty = int } } };
        const out = types.Schema{ .fields = &.{ .{ .name = "k", .ty = text }, .{ .name = "j", .ty = jty }, .{ .name = "n", .ty = int }, .{ .name = "m", .ty = types.Type.init(.float).asNullable() } } };
        const aggs = [_]Aggregate.Agg{ .{ .func = .count, .arg = &v, .ty = int, .distinct = true, .arg_ty = int }, .{ .func = .median, .arg = &v, .ty = out.fields[3].ty, .arg_ty = int } };
        var strs = keytable.StrTable.init(a);
        var want = std.StringHashMap(std.AutoArrayHashMap(i64, usize)).init(a);
        var parts: [3]GroupMerge = undefined;
        for (&parts, distinct_keys, 0..) |*part, nk, p| {
            var ks = column.Builder.init(a, text);
            var js = column.Builder.init(a, jty);
            var vs = column.Builder.init(a, int);
            for (0..n) |i| {
                const k: ?[]const u8 = if (i % 11 == 0) null else try std.fmt.allocPrint(a, "k{d}", .{(i * 7) % nk});
                const j: ?i64 = if (i % 13 == 0) null else @intCast(i % 4);
                const x: i64 = @intCast((i * 31 + p) % 97);
                try ks.append(if (k) |t| .{ .string = t } else .null);
                try js.append(if (j) |w| (if (boxed) .{ .decimal = .{ .unscaled = w, .scale = 0 } } else .{ .int = w }) else .null);
                try vs.append(.{ .int = x });
                const name = try std.fmt.allocPrint(a, "{s}|{?d}", .{ if (keeps[0]) k orelse "-" else "", if (keeps[1]) j orelse -1 else null });
                const e = try want.getOrPut(name);
                if (!e.found_existing) e.value_ptr.* = .init(a);
                (try e.value_ptr.getOrPutValue(x, 0)).value_ptr.* += 1;
            }
            const cols = try a.dupe(column.Column, &.{ try ks.finish(), try js.finish(), try vs.finish() });
            const batches = try a.dupe(Batch, &.{.{ .schema = &in, .columns = cols, .len = n }});
            const ts = try a.create(tu.TestSource);
            ts.* = .{ .schema_ = in, .batches = batches };
            const scan = try a.create(Scan);
            scan.* = .{ .src = ts.src() };
            const allocs = try a.alloc(std.mem.Allocator, Aggregate.fold_parts);
            @memset(allocs, a);
            const lane = try a.create(Aggregate);
            lane.* = .{ .child = .{ .scan = scan }, .in_schema = &in, .by = &.{ 0, 1 }, .aggs = &aggs, .out_schema = &out, .state = a, .gpa = a, .strs = &strs, .part_state = allocs[0..Aggregate.fold_parts] };
            const sets = try lane.drainParts();
            part.* = try GroupMerge.init(a, &sets[0], &aggs);
            for (sets) |*s| if (s.len > 0) try part.addSet(s);
        }
        if (boxed) {
            for (parts) |p| try testing.expect(p.set.store == .boxed);
        } else for (&parts, 1..) |*p, k| try testing.expect((p.set.store == .bytes) == (std.mem.indexOfScalar(usize, distinct_keys[0..k], n) != null));
        var got: usize = 0;
        for (0..of) |share| {
            var like = parts[0].set;
            like.pairs = parts[0].pairs;
            var m = try GroupMerge.init(a, &like, &aggs);
            m.own = true;
            for (&parts) |*p| try into(&m, p, .{ .keeps = keeps, .share = share, .of = of });
            const set = try m.result();
            var em = Aggregate{ .child = undefined, .in_schema = &in, .by = &.{ 0, 1 }, .aggs = &aggs, .out_schema = &out, .state = a, .gpa = a };
            const b = try em.emitSets(a, &.{set}, null);
            got += b.len;
            for (0..b.len) |r| {
                const k = b.columns[0].getValue(r);
                const j = b.columns[1].getValue(r);
                const name = try std.fmt.allocPrint(a, "{s}|{?d}", .{ if (keeps[0]) (if (k.isNull()) "-" else k.string) else "", if (keeps[1]) (if (j.isNull()) -1 else if (boxed) @as(i64, @intCast(j.decimal.unscaled)) else j.int) else null });
                const e = want.get(name) orelse return error.TestUnexpectedResult;
                try testing.expectEqual(@as(i64, @intCast(e.count())), b.columns[2].getValue(r).int);
            }
        }
        try testing.expectEqual(want.count(), got);
    };
}
