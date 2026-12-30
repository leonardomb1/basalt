//! A runtime filter: directly above a scan, the rows a later hash join is sure to
//! drop are dropped as they are read, before the joins and stages between pay for
//! them. Each slot is one such join (`runtime/plan/runtime_filters.zig` places
//! them): the scan columns its probe keys are, and the join's index, read once it
//! is built. A row passes a slot when no key is null, its key can be encoded as the
//! build side's, and the index's Bloom filter may hold its hash, hashed by the
//! index's own `probe`, or its bitmap holds its key, so the filter agrees with
//! the join by construction. A slot
//! whose index is not built (a join that spilled) passes every row.
//!
//! Once the filters standing for one join have checked `min_checked` rows between
//! them and dropped under one in `min_drop_ratio`, they turn off: the hash per row
//! costs more than it saves. The count (`Trial`) is the join index's, shared by every
//! lane and morsel, so a run cut into many morsels does not pay the trial once each; a
//! filter over another join's build side has one of its own, as what it drops there
//! says nothing of the probe rows.
//! When they stop follows the lanes' timing; the rows that come out, and their
//! order, are the same either way. A batch whose rows all drop comes out empty rather than pulled past, so
//! the caller's arena is reset between batches however selective the filter is.

const Batch = @import("../batch.zig").Batch;
const Bloom = @import("bloom.zig").Bloom;
const JoinIndex = @import("join.zig").JoinIndex;
const join = @import("join.zig");
const Op = @import("../op.zig").Op;
const Stats = @import("../op.zig").Stats;
const column = @import("../column.zig");
const keytable = @import("../keytable.zig");
const picker = @import("../picker.zig");
const platform = @import("../../base/platform.zig");
const std = @import("std");

pub const min_checked: u64 = 1 << 16;
pub const min_drop_ratio: u64 = 8;

/// What the filters standing for one join checked and dropped, over every lane and
/// morsel, and whether they gave up.
pub const Trial = struct {
    checked: platform.Atomic(u64) = .init(0),
    dropped: platform.Atomic(u64) = .init(0),
    off: std.atomic.Value(bool) = .init(false),

    /// Counts a batch, turning the filters off once they drop too few.
    fn count(self: *Trial, checked: u64, dropped: u64) void {
        const c = self.checked.fetchAdd(checked, .monotonic) + checked;
        const d = self.dropped.fetchAdd(dropped, .monotonic) + dropped;
        if (c >= min_checked and d * min_drop_ratio < c) self.off.store(true, .monotonic);
    }
};

pub const RuntimeFilter = struct {
    stats: Stats = .{},
    child: Op,
    back: std.mem.Allocator,
    slots: std.ArrayListUnmanaged(Slot) = .empty,
    scratch: ?std.heap.ArenaAllocator = null,
    /// The joins the slots stand for, as `EXPLAIN ANALYZE` prints them.
    note: []const u8 = "",
    /// On a lane, which columns it may hand on undecoded (`runtime/lanes/later.zig`).
    leave: ?[]const bool = null,

    pub const Slot = struct {
        index: *const ?*JoinIndex,
        cols: []const usize,
        /// The join it stands for, as `EXPLAIN ANALYZE` names it.
        label: []const u8,
        /// Its trial, when not the index's.
        trial: ?*Trial = null,
        ready: bool = false,
        enc: ?JoinIndex.Keyer = null,
        bloom: *const Bloom = undefined,
        checked: u64 = 0,
        dropped: u64 = 0,
        off: bool = false,

        /// Whether the join may hold row `r`'s key: exactly, by its bitmap.
        inline fn mayMatch(s: *const Slot, ix: *const JoinIndex, p: join.Probe, r: usize) bool {
            return if (ix.dense) |*d| (if (ix.links.len == 0) d.holds(p.places[r]) else ix.first(p, r) != null) else !p.miss[r] and s.bloom.mayContain(p.hashes[r]);
        }
    };

    pub fn next(self: *RuntimeFilter, arena: std.mem.Allocator) anyerror!?Batch {
        const b = (try self.child.next(arena)) orelse return null;
        if (b.len == 0) return b;
        if (self.scratch == null) self.scratch = std.heap.ArenaAllocator.init(self.back);
        defer _ = self.scratch.?.reset(.retain_capacity);
        return try self.narrow(arena, self.scratch.?.allocator(), b);
    }

    fn narrow(self: *RuntimeFilter, arena: std.mem.Allocator, scratch: std.mem.Allocator, b: Batch) !Batch {
        var keep: ?[]bool = null;
        var kept = b.len;
        for (self.slots.items) |*s| {
            if (s.off) continue;
            const ix = s.index.* orelse continue;
            const trial = s.trial orelse &ix.trial;
            if (trial.off.load(.monotonic)) {
                s.off = true;
                continue;
            }
            if (!s.ready) {
                s.enc = try ix.probeEncoder(self.back, s.cols);
                if (ix.dense == null) s.bloom = try ix.filter();
                s.ready = true;
            }
            var dropped: usize = 0;
            if (keep != null and kept * 2 <= b.len) {
                const k = keep.?;
                const p = try ix.probe(scratch, try liveKeys(scratch, b, k, kept, s.cols), s.cols, s.enc);
                var j: usize = 0;
                for (k) |*live| {
                    if (!live.*) continue;
                    if (!s.mayMatch(ix, p, j)) {
                        live.* = false;
                        dropped += 1;
                    }
                    j += 1;
                }
            } else {
                const p = try ix.probe(scratch, b, s.cols, s.enc);
                const k = keep orelse blk: {
                    const m = try scratch.alloc(bool, b.len);
                    @memset(m, true);
                    keep = m;
                    break :blk m;
                };
                for (k, 0..) |*live, r| {
                    if (!live.*) continue;
                    if (!s.mayMatch(ix, p, r)) {
                        live.* = false;
                        dropped += 1;
                    }
                }
            }
            s.checked += kept;
            s.dropped += dropped;
            trial.count(kept, dropped);
            s.off = trial.off.load(.monotonic);
            kept -= dropped;
            if (kept == 0) break;
        }
        if (self.leave) |lv| return picker.gather(arena, b, keep, kept, lv);
        const k = keep orelse return b;
        if (kept == b.len) return b;
        const cols = try arena.alloc(column.Column, b.columns.len);
        try column.gatherColumns(arena, b.columns, cols, k, kept);
        return .{ .schema = b.schema, .columns = cols, .len = kept };
    }

    /// `b` with only the key columns `cols`, and only its `kept` live rows: what a
    /// later slot probes once earlier ones dropped most of the batch, rather than
    /// hashing rows already gone.
    fn liveKeys(scratch: std.mem.Allocator, b: Batch, keep: []const bool, kept: usize, cols: []const usize) !Batch {
        const sel = try column.Selection.init(scratch, keep, kept);
        const out = try scratch.dupe(column.Column, b.columns);
        for (cols) |c| out[c] = try column.select(scratch, b.columns[c], sel);
        return .{ .schema = b.schema, .columns = out, .len = kept };
    }

    /// The rows the slots checked and dropped, and the slots turned off, summed.
    pub fn tally(self: *const RuntimeFilter) struct { checked: u64, dropped: u64, off: u64 } {
        var c: u64 = 0;
        var d: u64 = 0;
        var o: u64 = 0;
        for (self.slots.items) |s| {
            c += s.checked;
            d += s.dropped;
            o += @intFromBool(s.off);
        }
        return .{ .checked = c, .dropped = d, .off = o };
    }
};
