//! How a read divides into morsels (`morsels.zig`): a Parquet file's or folder's row
//! groups or files, a mapped CSV, NDJSON or record file; and a lane source over one
//! open Parquet reader.

const Env = @import("../env.zig").Env;
const Lead = @import("morsels.zig").Lead;
const PqItem = @import("morsels.zig").PqItem;
const PqMorsels = @import("morsels.zig").PqMorsels;
const groupRows = @import("morsels.zig").groupRows;
const Morsels = @import("morsels.zig").Morsels;
const Batch = @import("../../exec/batch.zig").Batch;
const RunOptions = @import("../env.zig").RunOptions;
const env_mod = @import("../env.zig");
const heldRows = @import("../run/scan_cache.zig").heldRows;
const mem_lane_rows = @import("../lanes.zig").mem_lane_rows;
const analyze = @import("../analyze.zig");
const ast = @import("../../lang/ast.zig");
const connect_mod = @import("../connect.zig");
const csv = @import("../../format/csv.zig");
const driver = @import("../../exec/driver.zig");
const filterBounds = @import("../plan.zig").filterBounds;
const codesOnlyColumns = @import("../plan.zig").codesOnlyColumns;
const lake = @import("../../format/lake/table.zig");
const planErr = @import("../env.zig").planErr;
const planErrT = @import("../env.zig").planErrT;
const pqdecode = @import("../../format/parquet/read.zig");
const pqheld = @import("../connect/pqheld.zig");
const projectedColumns = @import("../plan.zig").projectedColumns;
const schemaPtr = @import("../env.zig").schemaPtr;
const sftp = @import("../../store/sftp.zig");
const table_builtins = @import("../connect/table_builtins.zig");
const builtinArgs = @import("../connect/source.zig").builtinArgs;
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const obs = @import("../../exec/obs.zig");
const op = @import("../../exec/op.zig");
const Reader = @import("morsels.zig").Reader;
const chainAt = @import("../plan.zig").chainAt;
const chainOps = @import("../plan.zig").chainOps;
const recordsOf = @import("../plan/estimate.zig").recordsOf;
const types = @import("../../lang/types.zig");
const Threshold = @import("../../exec/value.zig").Threshold;
const copies = @import("../../store/copies.zig");
const isRemote = @import("../../format/bytes.zig").isRemote;

/// One open Parquet reader as a lane source, its row groups read in batches of
/// `Batch.max_rows`. `own` says whether closing the source closes the reader and gives
/// the stream's buffers back; a lane that keeps its reader open across items (a morsel
/// worker, a join build lane) points `r` at each in turn and keeps the stream's pages
/// warm across them, releasing it when it finishes.
pub const ReaderSource = struct {
    r: *pqdecode.Reader,
    schema_: *const types.Schema,
    own: bool = true,
    stream: pqdecode.Stream = .{},
    /// The running bound of a top-N over these rows, which row groups are skipped by.
    threshold: ?*const Threshold = null,

    fn schemaFn(ptr: *anyopaque) types.Schema {
        const self: *ReaderSource = @ptrCast(@alignCast(ptr));
        return self.schema_.*;
    }
    fn nextFn(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *ReaderSource = @ptrCast(@alignCast(ptr));
        if (self.threshold) |t| self.r.threshold = t;
        const b = try self.stream.next(self.r, arena);
        if (b == null and self.own) self.stream.deinit();
        return b;
    }
    fn closeFn(ptr: *anyopaque) void {
        const self: *ReaderSource = @ptrCast(@alignCast(ptr));
        if (!self.own) {
            self.stream.drop();
            return;
        }
        self.r.close();
        self.stream.deinit();
    }
    pub const vtable = driver.Source.VTable{ .schema = schemaFn, .next = nextFn, .close = closeFn };
};

/// Open `rd`'s parquet input as splittable, or null. Local files split at row groups,
/// each footer checked here; a remote folder splits at files; a single remote file
/// splits at row groups when it has two or more, each lane over the footer read here
/// and on its own connection, or over the file's bytes when all of them came with it.
/// `push_stages` stops before a map path's join, whose names are the join's.
pub fn parquetSplit(env: *Env, rd: ast.Read, hints: []const ast.Hint, push_stages: []const ast.Stage, w: ast.Write, opts: RunOptions) anyerror!?Morsels {
    const arena = env.arena;
    const path = switch (rd.form) {
        .path => |p| p,
        else => return null,
    };
    if (w.mode == .upsert and w.mode.upsert.keys.len == 0) return null;
    if (try heldRows(env, rd, if (rd.held != null) try readColumns(env, rd, hints, push_stages) else null)) |m| return heldSplit(env, m);

    var files: []const []const u8 = &.{};
    var root: ?[]const u8 = null;
    if (lake.isTablePath(path)) {
        const fr = (try connect_mod.resolveFolder(env, path, hints)) orelse return null;
        if (fr.kind != .parquet) return null;
        if (fr.table) |t| return tableSplit(env, t.layout, path, rd, push_stages, opts.lanes());
        files = fr.files;
        root = path;
    } else {
        const one = try arena.alloc([]const u8, 1);
        one[0] = path;
        files = one;
    }
    const remote = csv.CsvReader.isUrl(path) and !copies.serves(path);

    const project = try readColumns(env, rd, hints, push_stages);
    const bounds = try filterBounds(env, push_stages);
    const single = remote and root == null;
    if (single and pqheld.failed(env, path)) return null;
    const probe = (if (single) pqheld.open(env, path, project) else pqdecode.Reader.openProjected(arena, files[0], project)) catch return null;
    var hold = false;
    defer if (!hold) probe.close();
    var schema = probe.schema;
    if (root != null) {
        const fields = try arena.alloc(types.Schema.Field, schema.fields.len);
        for (fields, schema.fields) |*f, x| f.* = .{ .name = x.name, .ty = x.ty.asNullable() };
        schema = .{ .fields = fields };
    }

    var items = std.array_list.Managed(PqItem).init(arena);
    var like: ?*const pqdecode.Reader = null;
    const here = single and pqheld.arrived(env, path);
    if (single) {
        if ((probe.src.arrived() and !here) or probe.md.row_groups.len < 2) {
            hold = pqheld.giveBack(env, probe);
            return null;
        }
        for (0..probe.md.row_groups.len) |g| try items.append(.{ .file = 0, .rg = @intCast(g), .rg_end = @intCast(g + 1) });
        like = probe;
    } else if (remote) {
        if (files.len < 2) return null;
        for (0..files.len) |k| try items.append(.{ .file = @intCast(k), .rg = 0, .rg_end = null });
    } else {
        for (files, 0..) |f, k| {
            const r = if (k == 0) probe else pqdecode.Reader.openProjected(arena, f, project) catch |e|
                return planErrT(env.diag, e, try msgfmt.allocPrint(arena, "could not read parquet `{s}` ({s})", .{ f, @errorName(e) }));
            defer if (k != 0) r.close();
            if (k != 0) if (pqdecode.schemaMismatch(arena, schema, r.schema, project)) |why|
                return planErr(env.diag, pqdecode.mismatchMessage(arena, root.?, f, files[0], why));
            for (r.md.row_groups, 0..) |rg, g| try items.append(.{ .file = @intCast(k), .rg = @intCast(g), .rg_end = @intCast(g + 1), .rows = groupRows(r, rg, bounds) });
        }
        if (items.items.len < 2) return null;
        if (root == null) like = probe;
    }
    if (root != null) env.forgetFolder(path);
    if (env.scan) |t| {
        driver.ScanTally.add(&t.columns_read, probe.leaves.len);
        driver.ScanTally.add(&t.columns_total, probe.md.leafCount());
    }

    return .{ .parquet = .{
        .tally = env.scan,
        .files = files,
        .root = root,
        .items = items.items,
        .project = project,
        .bounds = bounds,
        .src_schema = try schemaPtr(arena, schema),
        .max_lanes = if (!remote or here) std.math.maxInt(usize) else if (sftp.isUrl(path)) 4 else 8,
        .check_in_lane = remote and root != null,
        .lead = if (remote and root != null) try leadOf(env, path) else null,
        .like = like,
        .codes_only = try codesOnlyColumns(arena, push_stages),
    } };
}

/// The columns a split read decodes: what the stages after it provably take, or, for
/// a file read with `hints`, every column a `* EXCEPT` leaves (`plan.readProjection`),
/// else the read's own `cols` (a joined side narrowed to what follows it), else all.
fn readColumns(env: *Env, rd: ast.Read, hints: ?[]const ast.Hint, push_stages: []const ast.Stage) !?[][]const u8 {
    if (hints) |h| {
        if (try @import("../plan.zig").readProjection(env, rd, h, push_stages)) |p| return p;
    } else if (try projectedColumns(env, push_stages)) |p| return p;
    return if (rd.cols.len > 0) @constCast(rd.cols) else null;
}

/// Rows in memory as morsels of about half `mem_lane_rows`, for the last ones not to keep lanes waiting;
/// null for too few to be worth lanes.
fn heldSplit(env: *Env, m: env_mod.Materialized) !?Morsels {
    var rows: usize = 0;
    for (m.batches) |b| rows += b.len;
    if (rows < mem_lane_rows) return null;
    const held = try Morsels.Held.cut(env.arena, m.batches, try schemaPtr(env.arena, m.schema), mem_lane_rows / 2);
    return if (held.cuts.len < 3) null else .{ .mem = held };
}

/// What reads the files of `path`, a morsel each, ahead of the lanes over HTTP.
fn leadOf(env: *Env, path: []const u8) !?*Lead {
    if (!isRemote(path)) return null;
    const l = try env.arena.create(Lead);
    l.* = .{};
    return if (try pqheld.keepAhead(env, &l.ahead)) l else null;
}

/// Live files per lane at which a local table splits at files rather than row
/// groups: planning then opens no footer per file, and lanes stay busy.
const files_per_lane = 8;

/// A table's live files split at files when they are remote or many (`files_per_lane`
/// for each lane), each opened only by its lane, the first here for the scan's
/// column counts; otherwise at row groups, each file opened here so one that does
/// not fit the table fails the plan. A file its partition values rule out is left out.
fn tableSplit(env: *Env, layout: *const pqdecode.Layout, path: []const u8, rd: ast.Read, push_stages: []const ast.Stage, lanes: usize) anyerror!?Morsels {
    const arena = env.arena;
    const project = try readColumns(env, rd, null, push_stages);
    const bounds = try filterBounds(env, push_stages);
    const view = try layout.view(arena, project);
    var live: usize = 0;
    for (layout.files, 0..) |_, k| {
        if (!layout.pruned(k, bounds)) live += 1;
    }
    const remote = csv.CsvReader.isUrl(path) and !copies.serves(path);
    const by_file = remote or live >= lanes *| files_per_lane;
    var items = std.array_list.Managed(PqItem).init(arena);
    var noted = false;
    for (layout.files, 0..) |_, k| {
        if (layout.pruned(k, bounds)) continue;
        if (by_file) try items.append(.{ .file = @intCast(k), .rg = 0, .rg_end = null });
        if (by_file and (remote or noted)) continue;
        const r = (try layout.open(arena, view, k, &.{})).?;
        defer r.close();
        if (!noted) {
            noted = true;
            if (env.scan) |t| {
                driver.ScanTally.add(&t.columns_read, r.leaves.len);
                driver.ScanTally.add(&t.columns_total, r.md.leafCount());
            }
        }
        if (by_file) continue;
        for (r.md.row_groups, 0..) |rg, g| try items.append(.{ .file = @intCast(k), .rg = @intCast(g), .rg_end = @intCast(g + 1), .rows = groupRows(r, rg, bounds) });
    }
    if (items.items.len < 2) return null;
    env.forgetFolder(path);
    return .{ .parquet = .{
        .tally = env.scan,
        .files = try layout.paths(arena),
        .root = path,
        .items = items.items,
        .project = project,
        .bounds = bounds,
        .src_schema = &view.schema,
        .max_lanes = if (!remote) std.math.maxInt(usize) else if (sftp.isUrl(path)) 4 else 8,
        .layout = layout,
        .view = view,
        .lead = if (remote) try leadOf(env, path) else null,
        .codes_only = try codesOnlyColumns(arena, push_stages),
    } };
}

/// Map `rd`'s CSV, NDJSON or record file for splitting, or null; the caller must `close()` it. A
/// quoted newline makes a CSV's byte boundaries undecidable, so that file is closed
/// here and read serially (leaking it before the caller's defer exhausted fds in a FOR
/// EACH); a JSON file that is one array is read serially too.
pub fn csvSplitFile(env: *Env, rd: ast.Read, hints: []const ast.Hint, w: ast.Write) anyerror!?*csv.MappedCsv {
    const path = switch (rd.form) {
        .path => |p| p,
        .builtin => |b| return recordSplitFile(env, b, w),
        else => return null,
    };
    if (rd.held != null) return null;
    if (w.mode == .upsert and w.mode.upsert.keys.len == 0) return null;
    switch (analyze.readFormat(path, env.fmt_in)) {
        .csv => {},
        .json => {
            const m = csv.MappedCsv.openNdjson(env.arena, path, analyze.jsonOptions(hints)) catch return null;
            if (rd.projected or rd.cols.len > 0) try m.project(env.arena, rd.cols);
            return m;
        },
        else => return null,
    }

    var ddiag = analyze.Diag{};
    const d = analyze.csvReadDialect(hints, &ddiag) catch return null;
    const mapped = csv.MappedCsv.open(env.arena, path, d, env.pipe.threads) catch return null;
    if (mapped.quoted_newlines) {
        mapped.close();
        return null;
    }
    if (rd.projected or rd.cols.len > 0) try mapped.project(env.arena, rd.cols);
    return mapped;
}

/// A record builtin's file mapped for lanes, or null when it reads serially: not a
/// record reader, remote, compressed, or cut only by reading its records in order.
fn recordSplitFile(env: *Env, call: ast.BuiltinRead, w: ast.Write) anyerror!?*csv.MappedCsv {
    const mode_of = table_builtins.of(call).mode orelse return null;
    if (w.mode == .upsert and w.mode.upsert.keys.len == 0) return null;
    const args = builtinArgs(env, call) catch |e| switch (e) {
        error.OutOfMemory => return e,
        else => return null,
    };
    return csv.MappedCsv.openRecords(env.arena, args[0].string, mode_of(args)) catch |e| switch (e) {
        error.OutOfMemory => return e,
        else => null,
    };
}

/// The rows the filtered read `pre` (a read, then map stages) is estimated to leave
/// of its `total`: its first morsel, or its first `limit` rows of it, run through it
/// on this thread, the pass rate scaled up. A table's total is first cut to the rows
/// of the files its partitions leave (`reachedRows`), as its first morsel is one of
/// them. A read the lanes cannot split counts as passing every row.
pub fn passingRows(env: *Env, pre: []const ast.Stage, w: ast.Write, opts: RunOptions, total_in: u64, limit: u64) !u64 {
    const src_base = env.sources.items.len;
    defer {
        for (env.sources.items[src_base..]) |sc| sc.close();
        env.sources.shrinkRetainingCapacity(src_base);
    }
    const rd = pre[0].node.read;
    var mapped: ?*csv.MappedCsv = null;
    defer if (mapped) |mc| mc.close();
    const m: Morsels = if (try parquetSplit(env, rd, pre[0].hints, pre[1..], w, opts)) |pm| pm else blk: {
        mapped = (try csvSplitFile(env, rd, pre[0].hints, w)) orelse return total_in;
        break :blk Morsels.ofCsv(mapped.?, &mapped.?.schema, opts.morsel_bytes);
    };
    if (m.count() == 0) return 0;
    const total = @min(total_in, reachedRows(&m) orelse total_in);
    const recs = (try chainAt(env, m.schema().*, pre[1..])).recs;
    var ar = std.heap.ArenaAllocator.init(env.gpa);
    defer ar.deinit();
    var rdr = Reader.init(env.gpa);
    defer rdr.deinit();
    const src = (try m.open(0, &rdr, ar.allocator())) orelse return total;
    defer src.close();
    var seen = obs.RowCounter{};
    var cs = obs.CountingSource{ .inner = src, .count = &seen };
    var scan = op.Scan{ .src = cs.source() };
    const chain = try chainOps(ar.allocator(), env.errctx, recs, .{ .scan = &scan });
    var kept: u64 = 0;
    while (seen.load(.monotonic) < limit) {
        const b = (try chain.next(ar.allocator())) orelse break;
        kept += b.len;
    }
    const n = seen.load(.monotonic);
    if (n == 0) return total;
    return @intCast(std.math.mulWide(u64, kept, total) / n);
}

/// The rows a table's morsels reach, summed over the files' log entries; null for
/// other morsels or when an entry carries no count. A file's items are adjacent.
fn reachedRows(m: *const Morsels) ?u64 {
    if (m.* != .parquet) return null;
    const lay = m.parquet.layout orelse return null;
    var n: u64 = 0;
    var last: ?u32 = null;
    for (m.parquet.items) |it| {
        if (last == it.file) continue;
        last = it.file;
        n += recordsOf(lay.files[it.file].stats) orelse return null;
    }
    return n;
}
