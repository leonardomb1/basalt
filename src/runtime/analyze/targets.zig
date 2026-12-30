//! What a read or write reaches, decided without connecting: its file format and
//! dialect hints, the problems an unreadable or unwritable target has, archive members,
//! how a read splits across lanes, and a file's schema when it can be read offline.

const Diag = @import("../analyze.zig").Diag;
const Error = @import("../analyze.zig").Error;
const arrowread = @import("../../format/arrow/read.zig");
const avroread = @import("../../format/avro/read.zig");
const avrowrite = @import("../../format/avro/write.zig");
const ast = @import("../../lang/ast.zig");
const pqcodec = @import("../../format/compress/codecs.zig");
const csv = @import("../../format/csv.zig");
const json = @import("../../format/json/read.zig");
const filememo = @import("filememo.zig");
const jsonmemo = @import("jsonmemo.zig");
const jsonwrite = @import("../../format/json/write.zig");
const xmlread = @import("../../format/xml/read.zig");
const xmlwrite = @import("../../format/xml/write.zig");
const recordswrite = @import("../../format/records/write.zig");
const fail = @import("../analyze.zig").fail;
const copies = @import("../../store/copies.zig");
const folder = @import("../../store/folder.zig");
const ftp = @import("../../store/ftp.zig");
const pqdecode = @import("../../format/parquet/read.zig");
const pqwrite = @import("../../format/parquet/write.zig");
const std = @import("std");
const msgfmt = @import("../../base/msgfmt.zig");
const table_builtins = @import("../connect/table_builtins.zig");
const textconv = @import("../../exec/textconv.zig");
const replace = @import("../../db/replace.zig");
const types = @import("../../lang/types.zig");
const xlsx = @import("../../format/xlsx/read.zig");
const xlsxwrite = @import("../../format/xlsx/write.zig");
const zipsrc = @import("../../format/compress/zip.zig");
const formats = @import("../../format/formats.zig");
const formats_open = @import("../connect/formats_open.zig");
const lake = @import("../../format/lake/table.zig");

pub const FileFormat = formats.FileFormat;

/// The named format, else the extension's, else CSV. The one place the CSV fast paths
/// ask, so a binary format is never memory-mapped and parsed as text.
pub fn readFormat(path: []const u8, explicit: ?FileFormat) FileFormat {
    return explicit orelse formatOfPath(path) orelse .csv;
}

pub fn hintText(hints: []const ast.Hint, key: []const u8) ?[]const u8 {
    for (hints) |h| {
        if (!std.mem.eql(u8, h.key, key)) continue;
        return switch (h.value) {
            .str => |s| s,
            .ident => |s| s,
            else => null,
        };
    }
    return null;
}

/// Validated here, not at the reader, so `check` rejects a typo before anything opens.
/// The delimiter is one byte; a tab may be spelled out, since SQL's `'\t'` is no escape.
pub fn dialectFromHints(hints: []const ast.Hint, diag: *Diag) Error!csv.Dialect {
    var d = csv.Dialect{};
    if (hintText(hints, "delimiter") orelse hintText(hints, "delim")) |s| {
        const one: ?u8 = if (s.len == 1)
            s[0]
        else if (std.mem.eql(u8, s, "\\t") or std.mem.eql(u8, s, "tab"))
            '\t'
        else
            null;
        d.delim = one orelse return fail(diag, "delimiter must be a single character (or `tab`), got `{s}`", .{s});
        if (d.delim == '"' or d.delim == '\n' or d.delim == '\r')
            return fail(diag, "delimiter cannot be a quote or a newline", .{});
    }
    if (try encodingFromHints(hints, diag)) |e| d.encoding = e;
    return d;
}

/// A CSV file read's dialect: `dialectFromHints`, and the options only a CSV read
/// takes, which another connector's read names otherwise (a REST read's `header` is
/// an HTTP header): `header = false` reads every record as data, `all_varchar = true`
/// every column as its text, and `comment` is the one byte that starts a line to pass
/// over, neither the delimiter nor a quote.
pub fn csvReadDialect(hints: []const ast.Hint, diag: *Diag) Error!csv.Dialect {
    var d = try dialectFromHints(hints, diag);
    if (try hintBool(hints, "header", diag)) |b| d.header = b;
    if (try hintBool(hints, "all_varchar", diag)) |b| d.all_varchar = b;
    if (hintText(hints, "comment")) |c| {
        if (c.len != 1 or c[0] == d.delim or c[0] == '"' or c[0] == '\n' or c[0] == '\r')
            return fail(diag, "`comment` is the one character that starts a line to pass over (`'#'`), not the delimiter or a quote; got `{s}`", .{c});
        d.comment = c[0];
    }
    return d;
}

/// The `encoding` option, null when unset; a read decodes from it, a records sink
/// encodes its text to it.
pub fn encodingFromHints(hints: []const ast.Hint, diag: *Diag) Error!?csv.Encoding {
    const s = hintText(hints, "encoding") orelse return null;
    return csv.parseEncoding(s) orelse
        fail(diag, "unknown encoding `{s}` (utf8, latin1 / iso-8859-1, cp1252 / windows-1252)", .{s});
}

pub fn formatFromHints(hints: []const ast.Hint, diag: *Diag) Error!?FileFormat {
    const s = hintText(hints, "format") orelse return null;
    if (formats.byName(s)) |f| return f.tag;
    return fail(diag, "unknown format `{s}` (" ++ formats.names_list ++ ")", .{s});
}

/// What a lake table read is pinned to: `version = N`, a Delta commit number,
/// `snapshot_id = N`, an Iceberg snapshot, or `timestamp = '2026-11-01 08:00:00'`,
/// the table as it stood then (UTC); one of them.
/// `changes_from` (and `changes_to`), each a version or a time, read the changes
/// over that range instead, and pin nothing else.
pub fn lakeAt(hints: []const ast.Hint, diag: *Diag) Error!lake.At {
    var at = lake.At{};
    var to: ?lake.At.Point = null;
    for (hints) |h| {
        if (h.value == .later or (h.value == .ident and std.mem.startsWith(u8, h.value.ident, "$"))) continue;
        const which: ?[]const u8 = if (std.mem.eql(u8, h.key, "changes_from")) "changes_from" else if (std.mem.eql(u8, h.key, "changes_to")) "changes_to" else null;
        if (which) |k| {
            const p = try changePoint(h.value, k, diag);
            if (std.mem.eql(u8, k, "changes_from")) at.changes = .{ .from = p } else to = p;
            continue;
        }
        if (std.mem.eql(u8, h.key, "timestamp")) {
            const t = switch (h.value) {
                .str, .ident => |s| s,
                else => return fail(diag, "`timestamp` is the time to read a Delta or Iceberg table as of, as text: `timestamp = '2026-11-01 08:00:00'`", .{}),
            };
            at.timestamp_us = @import("../../exec/eval.zig").parseTimestampText(t) orelse
                return fail(diag, "`timestamp = '{s}'` is not a date or timestamp (`2026-11-01` or `2026-11-01 08:00:00`, UTC)", .{t});
            continue;
        }
        const n: ?i64 = switch (h.value) {
            .int => |i| i,
            .str, .ident => |s| std.fmt.parseInt(i64, s, 10) catch null,
            .flag, .later, .expr => null,
        };
        if (std.mem.eql(u8, h.key, "version")) {
            const v = n orelse -1;
            if (v < 0) return fail(diag, "`version` is a Delta table's commit number, a whole number from 0", .{});
            at.version = @intCast(v);
        }
        if (std.mem.eql(u8, h.key, "snapshot_id"))
            at.snapshot_id = n orelse return fail(diag, "`snapshot_id` is an Iceberg table's snapshot id, a whole number", .{});
    }
    const pins = @as(u8, @intFromBool(at.version != null)) + @intFromBool(at.snapshot_id != null) + @intFromBool(at.timestamp_us != null);
    if (pins > 1)
        return fail(diag, "`version`, `snapshot_id` and `timestamp` each pin the table read; give one", .{});
    if (to) |p| {
        if (at.changes == null) return fail(diag, "`changes_to` ends a range of changes that `changes_from` starts; give `changes_from` too", .{});
        at.changes.?.to = p;
    }
    if (at.changes != null and (at.version != null or at.snapshot_id != null or at.timestamp_us != null))
        return fail(diag, "`changes_from` reads the changes over a range of versions, which `version` and `timestamp` do not pin; give one or the other", .{});
    return at;
}

/// A `changes_from` or `changes_to` value `v`: a whole number is a commit
/// version, text that is not one a time (UTC).
fn changePoint(v: ast.HintVal, key: []const u8, diag: *Diag) Error!lake.At.Point {
    const text = switch (v) {
        .int => |i| return if (i >= 0) .{ .version = @intCast(i) } else fail(diag, "`{s}` is a commit version from 0, or a time as text", .{key}),
        .str, .ident => |s| s,
        .flag, .later, .expr => return fail(diag, "`{s}` is a commit version (`{s} = 3`) or a time (`{s} = '2026-11-01 08:00:00'`)", .{ key, key, key }),
    };
    if (std.fmt.parseInt(u64, text, 10)) |n| return .{ .version = n } else |_| {}
    const us = @import("../../exec/eval.zig").parseTimestampText(text) orelse
        return fail(diag, "`{s} = '{s}'` is neither a commit version nor a date or timestamp (`2026-11-01` or `2026-11-01 08:00:00`, UTC)", .{ key, text });
    return .{ .us = us };
}

/// How a JSON read cuts its input into rows: `format = 'ndjson'` (or `'jsonl'`)
/// reads one value per line however it starts, `'json'` and the extension let the
/// first byte decide, and `items` names the array of one document.
pub fn jsonOptions(hints: []const ast.Hint) json.Options {
    var o = json.Options{ .items = hintText(hints, "items") };
    if (hintText(hints, "format")) |f| {
        if (std.ascii.eqlIgnoreCase(f, "ndjson") or std.ascii.eqlIgnoreCase(f, "jsonl")) o.shape = .ndjson;
    }
    if (sampleHint(hints)) |n| o.sample = n;
    return o;
}

/// A read's `sample`, the rows a JSON source types its columns from; null when not
/// given or not a whole number of 1 or more, which `checkSourceForm` refuses.
pub fn sampleHint(hints: []const ast.Hint) ?usize {
    for (hints) |h| if (std.mem.eql(u8, h.key, "sample")) {
        if (h.value == .int and h.value.int >= 1) return @intCast(h.value.int);
        return null;
    };
    return null;
}

/// The format a file write names, else a folder's (an Iceberg table's when a catalog
/// path or a local folder holding one, else a Delta table's), else the extension's;
/// null when none says. A remote folder holding an Iceberg table is found so as the
/// write opens.
pub fn writeFormat(w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!?FileFormat {
    if (try formatFromHints(hints, diag)) |f| return f;
    if (@import("../../format/lake/iceberg_catalog.zig").isUrl(w.target)) return .iceberg;
    if (folder.isFolder(w.target)) return if (localIceberg(w.target)) .iceberg else .delta;
    return formatOfPath(w.target);
}

/// Whether local folder `root` holds an Iceberg table and no Delta log.
fn localIceberg(root: []const u8) bool {
    if (std.mem.indexOf(u8, root, "://") != null) return false;
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const log = std.fmt.bufPrint(&buf, "{s}_delta_log", .{root}) catch return false;
    if (std.fs.cwd().access(log, .{})) |_| return false else |_| {}
    var dir = std.fs.cwd().openDir(std.fmt.bufPrint(&buf, "{s}metadata", .{root}) catch return false, .{ .iterate = true }) catch return false;
    defer dir.close();
    var it = dir.iterate();
    while (it.next() catch return false) |e| if (@import("../../format/lake/iceberg.zig").metadataNumber(e.name) != null) return true;
    return false;
}

/// Whether a file write goes to a Delta table: a folder, or `format = 'delta'`.
pub fn deltaTarget(w: ast.Write, hints: []const ast.Hint) bool {
    if (!std.mem.eql(u8, w.connector, "csv") or w.target.len == 0) return false;
    var d = Diag{};
    return (writeFormat(w, hints, &d) catch return false) == .delta;
}

/// A Parquet sink's page codec, `compression = 'snappy' | 'gzip' | 'zstd' |
/// 'none'`, null when unset: snappy for a file, and for a Delta or Iceberg table the
/// codec its data files have. An Avro file reads the key as `avroCodecFromHints` does.
/// Any other target refuses it: a CSV file takes its codec from a `.gz` suffix.
pub fn parquetCodecFromHints(w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!?pqcodec.Codec {
    const s = hintText(hints, "compression") orelse return null;
    const file = std.mem.eql(u8, w.connector, "csv") and w.target.len > 0;
    const fmt = if (file) try writeFormat(w, hints, diag) else null;
    if (!file)
        return fail(diag, "`compression` applies to a Parquet or Avro file target only; a starrocks or doris load is compressed by the connection's `compression` option", .{});
    if (fmt == .avro) return null;
    if (fmt != .parquet and fmt != .delta and fmt != .iceberg)
        return fail(diag, "`compression` applies to a Parquet or Avro file target only; a CSV file is gzipped by a `.gz` suffix", .{});
    if (std.ascii.eqlIgnoreCase(s, "snappy")) return .snappy;
    if (std.ascii.eqlIgnoreCase(s, "gzip")) return .gzip;
    if (std.ascii.eqlIgnoreCase(s, "zstd")) return .zstd;
    if (std.ascii.eqlIgnoreCase(s, "none")) return .uncompressed;
    return fail(diag, "unknown Parquet compression `{s}` (snappy, gzip, zstd, none)", .{s});
}

/// A Parquet sink's page encodings, `encodings = 'auto' | 'plain'`, auto when unset:
/// auto lets each column chunk take a DELTA encoding where that is smaller
/// (`parquet/write.zig`), plain keeps PLAIN and dictionary pages, for a reader that
/// knows no DELTA encoding. A Delta or Iceberg table's data files take it too; any
/// other target refuses it, as `parquetCodecFromHints` refuses `compression`. A
/// value known only when the statement runs is checked then.
pub fn parquetEncodingsFromHints(w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!pqwrite.Encodings {
    const h = for (hints) |h| {
        if (std.mem.eql(u8, h.key, "encodings")) break h;
    } else return .auto;
    const file = std.mem.eql(u8, w.connector, "csv") and w.target.len > 0;
    const fmt = if (file) try writeFormat(w, hints, diag) else null;
    if (fmt != .parquet and fmt != .delta and fmt != .iceberg)
        return fail(diag, "`encodings` applies to a Parquet file target only, or a Delta or Iceberg table's data files: it says which page encodings the Parquet writer may choose", .{});
    const s = switch (h.value) {
        .str, .ident => |x| x,
        .later, .expr => return .auto,
        .flag, .int => return fail(diag, "`encodings` is a quoted name: 'auto' (the default, a DELTA encoding where a column chunk is smaller with it) or 'plain' (PLAIN and dictionary pages only)", .{}),
    };
    if (std.ascii.eqlIgnoreCase(s, "auto")) return .auto;
    if (std.ascii.eqlIgnoreCase(s, "plain")) return .plain;
    return fail(diag, "unknown Parquet `encodings = '{s}'` ('auto', the default, takes a DELTA encoding where a column chunk is smaller with it; 'plain' keeps PLAIN and dictionary pages only)", .{s});
}

/// An Avro sink's block codec, `compression = 'deflate' | 'snappy' | 'none'`,
/// deflate when unset, the one codec besides none that every Avro reader must read.
/// Only an Avro target reads this; `parquetCodecFromHints` refuses the key elsewhere.
pub fn avroCodecFromHints(hints: []const ast.Hint, diag: *Diag) Error!avrowrite.Codec {
    const s = hintText(hints, "compression") orelse return .deflate;
    if (std.ascii.eqlIgnoreCase(s, "deflate")) return .deflate;
    if (std.ascii.eqlIgnoreCase(s, "snappy")) return .snappy;
    if (std.ascii.eqlIgnoreCase(s, "none") or std.ascii.eqlIgnoreCase(s, "null")) return .null;
    if (std.ascii.eqlIgnoreCase(s, "zstandard") or std.ascii.eqlIgnoreCase(s, "zstd"))
        return fail(diag, "basalt reads zstandard Avro blocks but does not write them (deflate, snappy, none)", .{});
    return fail(diag, "unknown Avro compression `{s}` (deflate, snappy, none)", .{s});
}

/// How a REPLACE into a database table clears the target at its cutover,
/// `cutover = 'truncate' | 'delete'`, truncate when unset (see `db/replace.zig`).
/// The key's target kind is judged by `checkSinkForm`; its mode and value here.
pub fn cutoverFromHints(w: ast.Write, hints: []const ast.Hint) Error!?replace.Cutover {
    const s = hintText(hints, "cutover") orelse return null;
    if (w.mode != .overwrite) return error.AnalyzeFailed;
    if (std.ascii.eqlIgnoreCase(s, "truncate")) return .truncate;
    if (std.ascii.eqlIgnoreCase(s, "delete")) return .delete;
    return error.AnalyzeFailed;
}

pub fn cutoverProblem(w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!replace.Cutover {
    const s = hintText(hints, "cutover") orelse return .truncate;
    if (w.mode != .overwrite)
        return fail(diag, "`cutover` applies to a REPLACE only: it says how the target is cleared once the new rows are staged", .{});
    return (cutoverFromHints(w, hints) catch null) orelse
        fail(diag, "unknown `cutover = '{s}'` (truncate, delete)", .{s});
}

/// Whether a bulk load into a SQL Server table may take its table lock,
/// `table_lock = true | false`, true when unset (see `db/sqlserver/tds.zig`): only an
/// APPEND into a table reads it, a REPLACE's staging table being its run's own.
pub fn tableLockProblem(w: ast.Write, hints: []const ast.Hint, connector: []const u8, diag: *Diag) Error!bool {
    const s = hintText(hints, "table_lock") orelse return true;
    if (!std.mem.eql(u8, connector, "sqlserver"))
        return fail(diag, "`table_lock` applies to a sqlserver table, whose bulk load takes the table lock", .{});
    if (w.mode == .overwrite or w.mode == .upsert)
        return fail(diag, "`table_lock` applies to an APPEND: a REPLACE loads a staging table of its own under the lock, and an UPSERT takes no bulk load", .{});
    return textconv.boolText(.hint, s) orelse fail(diag, "`table_lock` is true or false, not `{s}`", .{s});
}

/// `primary_key = 'id, k'`: the primary key a REPLACE or APPEND gives a PostgreSQL
/// or MySQL table it creates, so a later `UPSERT ON (id, k)` merges into it; a table
/// already there must have one on exactly those columns (`connect/sink.zig`). An
/// UPSERT's table takes its keys from `ON`, and an INSERT creates no table.
pub fn primaryKeyProblem(arena: std.mem.Allocator, w: ast.Write, hints: []const ast.Hint, connector: []const u8, diag: *Diag) Error!?[]const []const u8 {
    const s = hintText(hints, "primary_key") orelse return null;
    if (!std.mem.eql(u8, connector, "postgres") and !std.mem.eql(u8, connector, "mysql"))
        return fail(diag, "`primary_key` applies to a postgres or mysql table: it gives a table the LOAD creates its primary key", .{});
    if (w.mode == .upsert)
        return fail(diag, "`primary_key` applies to a REPLACE or APPEND: an UPSERT's table takes its keys from `ON (...)`", .{});
    if (w.insert != null)
        return fail(diag, "`primary_key` applies to a LOAD, which may create its table; an INSERT writes into one that is there", .{});
    var out = std.array_list.Managed([]const u8).init(arena);
    var it = std.mem.splitScalar(u8, s, ',');
    while (it.next()) |part| {
        const n = std.mem.trim(u8, part, " \t");
        if (n.len == 0) return fail(diag, "`primary_key = '{s}'` names an empty column; list them as `primary_key = 'c1, c2'`", .{s});
        if (ast.nameIn(out.items, n)) return fail(diag, "`primary_key = '{s}'` names `{s}` twice", .{ s, n });
        out.append(n) catch return error.OutOfMemory;
    }
    return out.items;
}

/// Validated here so `check` turns away a malformed range before a run.
pub fn xlsxOptions(hints: []const ast.Hint, diag: *Diag) Error!xlsx.Options {
    var o = xlsx.Options{};
    o.sheet = hintText(hints, "sheet");
    if (hintText(hints, "range")) |r| o.range = xlsx.parseRange(r) orelse
        return fail(diag, "`range = '{s}'` is not a cell range like `A1:F100`, `B3` or `B3:F`", .{r});
    if (try hintBool(hints, "header", diag)) |b| o.header = b;
    return o;
}

/// A yes-or-no option: bare (`WITH (header)`), a number, or `true`/`false`.
pub fn hintBool(hints: []const ast.Hint, key: []const u8, diag: *Diag) Error!?bool {
    for (hints) |h| {
        if (!std.mem.eql(u8, h.key, key)) continue;
        return switch (h.value) {
            .flag => true,
            .int => |n| n != 0,
            .str, .ident => |s| textconv.boolText(textconv.Words.hint, s) orelse fail(diag, "`{s}` is true or false, not `{s}`", .{ key, s }),
            .later, .expr => null,
        };
    }
    return null;
}

/// A JSON sink's shape, `array = true` for one top-level array, else NDJSON. Any
/// other target refuses the key.
pub fn jsonShapeFromHints(w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!jsonwrite.Shape {
    const array = (try hintBool(hints, "array", diag)) orelse return .ndjson;
    const file = std.mem.eql(u8, w.connector, "csv") and w.target.len > 0;
    const fmt = if (file) (try formatFromHints(hints, diag)) orelse formatOfPath(w.target) else null;
    if (fmt != .json)
        return fail(diag, "`array` applies to a JSON file target only: it writes one top-level array instead of a row a line", .{});
    if (array and w.mode == .append)
        return fail(diag, json_array_append_fmt, .{w.target});
    return if (array) .array else .ndjson;
}

/// A file write's options, parsed once for its format; a target that is not a file
/// is `.csv`, its keys still checked by each format's parser so it refuses theirs.
pub const WriteOptions = union(FileFormat) {
    csv: void,
    parquet: ParquetOptions,
    arrow: void,
    xlsx: []const u8,
    json: jsonwrite.Shape,
    xml: xmlwrite.Names,
    records: recordswrite.Options,
    delta: DeltaOptions,
    iceberg: IcebergOptions,
    avro: avrowrite.Codec,
};

/// A Parquet file write's page codec and the page encodings it may choose.
pub const ParquetOptions = struct { codec: pqcodec.Codec = .snappy, encodings: pqwrite.Encodings = .auto };

/// An Iceberg write's options: its data file codec, the table's partitioning and
/// sort order, a schema change the rows may make, and the format version.
pub const IcebergOptions = @import("../../format/lake/iceberg_write.zig").Options;

/// An Iceberg write's options; `create` is the caller's to set.
pub fn icebergOptions(in: WriteOptionsIn) Error!IcebergOptions {
    return .{
        .codec = in.codec,
        .encodings = in.encodings,
        .partition_by = try partitionBy(in.arena, in.hints, in.diag),
        .sort_by = try listHint(in.arena, in.hints, "sort_by", in.diag),
        .evolve = try evolveOf(in.hints, in.diag),
        .format_version = try formatVersion(in.hints, in.diag),
        .properties = try listHint(in.arena, in.hints, "table_properties", in.diag),
        .equality = (try hintBool(in.hints, "equality_deletes", in.diag)) orelse false,
    };
}

/// `format_version = 2` or `3`: the Iceberg format version a write creates a table
/// at, or upgrades one to.
pub fn formatVersion(hints: []const ast.Hint, diag: *Diag) Error!?i64 {
    for (hints) |h| {
        if (!std.mem.eql(u8, h.key, "format_version")) continue;
        const v: ?i64 = switch (h.value) {
            .int => |n| n,
            .str, .ident => |s| std.fmt.parseInt(i64, s, 10) catch null,
            else => null,
        };
        if (v) |x| if (x == 2 or x == 3) return x;
        return fail(diag, "`format_version` is 2 or 3, the Iceberg format versions basalt writes", .{});
    }
    return null;
}

/// A Delta write's data file codec and, for a table it creates, its partition
/// columns.
pub const DeltaOptions = struct {
    codec: ?pqcodec.Codec = null,
    encodings: pqwrite.Encodings = .auto,
    partition_by: ?[]const []const u8 = null,
    evolve: @import("../../format/lake/delta_write.zig").Evolve = .keep,
    /// An Iceberg table's options, for a folder that turns out to hold one; a
    /// Delta table refuses them.
    sort_by: ?[]const []const u8 = null,
    format_version: ?i64 = null,
    properties: ?[]const []const u8 = null,
    equality: bool = false,
};

/// `merge_schema = true` (the rows may add columns and leave some out) or
/// `overwrite_schema = true` (a REPLACE gives the table the rows' schema); not both.
pub fn evolveOf(hints: []const ast.Hint, diag: *Diag) Error!@import("../../format/lake/delta_write.zig").Evolve {
    const merge = (try hintBool(hints, "merge_schema", diag)) orelse false;
    const over = (try hintBool(hints, "overwrite_schema", diag)) orelse false;
    if (merge and over) return fail(diag, "`merge_schema` and `overwrite_schema` are two ways to change a table's schema; give one", .{});
    return if (over) .overwrite else if (merge) .merge else .keep;
}

/// `partition_by = 'c1, c2'`: the columns a created Delta table is partitioned
/// by, in order.
pub fn partitionBy(arena: std.mem.Allocator, hints: []const ast.Hint, diag: *Diag) Error!?[]const []const u8 {
    return listHint(arena, hints, "partition_by", diag);
}

/// Option `key`'s comma-separated entries, a comma inside parentheses kept
/// (`bucket(16, id)`).
pub fn listHint(arena: std.mem.Allocator, hints: []const ast.Hint, key: []const u8, diag: *Diag) Error!?[]const []const u8 {
    const s = hintText(hints, key) orelse return null;
    var out = std.array_list.Managed([]const u8).init(arena);
    var depth: usize = 0;
    var start: usize = 0;
    for (s, 0..) |ch, i| {
        switch (ch) {
            '(' => depth += 1,
            ')' => depth -|= 1,
            else => {},
        }
        if ((ch == ',' and depth == 0) or i == s.len - 1) {
            const n = std.mem.trim(u8, s[start..if (ch == ',' and depth == 0) i else i + 1], " \t");
            if (n.len == 0) return fail(diag, "`{s} = '{s}'` names an empty column; list them as `{s} = 'c1, c2'`", .{ key, s, key });
            out.append(n) catch return error.OutOfMemory;
            start = i + 1;
        }
    }
    if (s.len == 0 or s[s.len - 1] == ',') return fail(diag, "`{s} = '{s}'` names an empty column; list them as `{s} = 'c1, c2'`", .{ key, s, key });
    return out.items;
}

/// What a file write parses whatever its format, so each format refuses the keys of
/// the others; its format's `options` (`connect/formats_open.zig`) keeps its own.
pub const WriteOptionsIn = struct {
    arena: std.mem.Allocator,
    hints: []const ast.Hint,
    diag: *Diag,
    codec: ?pqcodec.Codec,
    encodings: pqwrite.Encodings,
    shape: jsonwrite.Shape,
    names: xmlwrite.Names,
    sheet: []const u8,
};

pub fn writeOptions(arena: std.mem.Allocator, w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!WriteOptions {
    const in = WriteOptionsIn{
        .arena = arena,
        .hints = hints,
        .diag = diag,
        .codec = try parquetCodecFromHints(w, hints, diag),
        .encodings = try parquetEncodingsFromHints(w, hints, diag),
        .shape = try jsonShapeFromHints(w, hints, diag),
        .names = try xmlNamesFromHints(w, hints, diag),
        .sheet = try xlsxSheetFromHints(hints, diag),
    };
    const file = std.mem.eql(u8, w.connector, "csv") and w.target.len > 0;
    const fmt: FileFormat = if (file) (try writeFormat(w, hints, diag)) orelse .csv else .csv;
    return formats_open.of(fmt).options(in);
}

/// A records sink's line ending and text encoding; parsed only for a records target,
/// whose keys no other target takes.
pub fn recordsOptions(hints: []const ast.Hint, diag: *Diag) Error!recordswrite.Options {
    var o = recordswrite.Options{};
    if (hintText(hints, "newline")) |s| o.newline = recordswrite.parseNewline(s) orelse
        return fail(diag, "unknown `newline = '{s}'` (" ++ recordswrite.newline_names ++ ")", .{s});
    if (try encodingFromHints(hints, diag)) |e| o.encoding = e;
    return o;
}

/// An XML sink's root and row element names, `rows` and `row` when unset. Any other
/// target refuses the keys.
pub fn xmlNamesFromHints(w: ast.Write, hints: []const ast.Hint, diag: *Diag) Error!xmlwrite.Names {
    var n = xmlwrite.Names{};
    const root = hintText(hints, "root");
    const row = hintText(hints, "row");
    if (root == null and row == null) return n;
    const file = std.mem.eql(u8, w.connector, "csv") and w.target.len > 0;
    const fmt = if (file) (try formatFromHints(hints, diag)) orelse formatOfPath(w.target) else null;
    if (fmt != .xml)
        return fail(diag, "`root` and `row` apply to an XML file target only: they name its root and row elements", .{});
    if (root) |r| n.root = if (r.len > 0) r else return fail(diag, "`root` names an element, so it cannot be empty", .{});
    if (row) |r| n.row = if (r.len > 0) r else return fail(diag, "`row` names an element, so it cannot be empty", .{});
    return n;
}

pub const json_array_append_fmt = "`APPEND` into `{s}` is not supported: a JSON array closes on its last byte, so appending means rewriting the file. Write NDJSON (no `array`) to append, or use `REPLACE`";

/// An Excel sink's worksheet name, empty when unset (a new workbook's is then
/// `Sheet1`, an INSERT's the workbook's first); validated here so `check` refuses a
/// name Excel would.
pub fn xlsxSheetFromHints(hints: []const ast.Hint, diag: *Diag) Error![]const u8 {
    for (hints) |h| {
        if (!std.mem.eql(u8, h.key, "sheet")) continue;
        const name = switch (h.value) {
            .str, .ident => |s| s,
            else => return fail(diag, "`sheet` is a quoted worksheet name, like `sheet = 'Vendas'`", .{}),
        };
        if (xlsxwrite.sheetNameProblem(name)) |why| return fail(diag, "`sheet = '{s}'`: {s}", .{ name, why });
        return name;
    }
    return "";
}

/// An XML read's options: `row` names the row element, `encoding` overrides the
/// declared one, `all_varchar` takes every column as its text; validated here so `check` refuses a bad one before a run.
pub fn xmlOptions(hints: []const ast.Hint, diag: *Diag) Error!xmlread.Options {
    var o = xmlread.Options{ .row = hintText(hints, "row") };
    if (try hintBool(hints, "all_varchar", diag)) |b| o.all_varchar = b;
    if (try encodingFromHints(hints, diag)) |e| o.encoding = e;
    if (sampleHint(hints)) |n| o.sample = n;
    return o;
}

/// `csv.dataName` walks the chain first, so `orders.csv.gz` and `inf.zip :: x.csv`
/// both answer `.csv`.
pub fn formatOfPath(path: []const u8) ?FileFormat {
    return formats.ofPath(path);
}

/// The format actually resolved, not the connector: every bare path is `csv`, which
/// once labelled parquet scans as csv. A malformed hint falls back to the extension.
pub fn formatLabel(path: []const u8, hints: []const ast.Hint) []const u8 {
    var d = Diag{};
    const explicit = formatFromHints(hints, &d) catch null;
    return @tagName(explicit orelse formatOfPath(path) orelse .csv);
}

/// Why STDIN cannot be read as `fmt`, or null: stdin is a stream, so it takes only
/// the formats read front to back.
pub fn stdinProblem(fmt: FileFormat) ?[]const u8 {
    if (formats.readRefused(fmt)) |why| return why;
    if (formats.of(fmt).stdin) return null;
    return "STDIN is read as a stream, so it takes " ++ formats.stdin_labels ++ "; a file needing random access is read from a path";
}

/// Why `path` cannot be written beyond `targetProblem`; a CSV is gzipped for a
/// `.gz` name, nothing else is.
pub fn unwritableTarget(path: []const u8, explicit: ?FileFormat) ?[]const u8 {
    if (explicit) |f| if (formats.of(f).write_refused) |why| return why;
    if (std.ascii.endsWithIgnoreCase(csv.dataName(path), ".xlsm"))
        return "basalt writes `.xlsx`; a macro-enabled `.xlsm` holds macros it cannot write";
    if (csv.splitArchive(path) != null)
        return "basalt reads `.zip` archives but does not write them; write a `.csv` or `.csv.gz`";
    const codec = csv.splitCodec(path).codec;
    if (codec == .none) return null;
    const fmt = formats.of(explicit orelse formatOfPath(path) orelse .csv);
    if (fmt.write.gzip_refused) |why| return why;
    if (codec == .zstd) return "basalt compresses " ++ formats.gzip_labels ++ " output as gzip; name it `.gz`, as zstd output is not supported";
    return null;
}

/// Why `path` cannot be read or written as a table, or null. A trailing `/` is a folder
/// and an archive is `archiveProblem`'s to judge.
pub fn targetProblem(path: []const u8, explicit: ?FileFormat) ?[]const u8 {
    if (std.mem.endsWith(u8, path, "/")) return null;
    if (explicit == .delta) return "a Delta table is read from its root folder: end the path with `/`";

    if (csv.splitArchive(path) != null) return null;

    const tag = explicit orelse formatOfPath(path) orelse
        return "basalt handles " ++ formats.handled_list ++ "; name the format with `WITH (format = 'csv')` if the extension differs";
    const fmt = formats.of(tag);
    if (csv.splitCodec(path).codec != .none) if (fmt.compressed_read_refused) |why| return why;
    return null;
}

/// Why `path` cannot be read as a table, or null: `targetProblem`, or a URL naming a
/// format read only from a local file. A local pattern's files, as a folder's, are
/// judged once listed.
pub fn unreadableTarget(path: []const u8, explicit: ?FileFormat) ?[]const u8 {
    if (folder.isPattern(path) and explicit != .delta) return null;
    if (targetProblem(path, explicit)) |why| return why;
    if (std.mem.endsWith(u8, path, "/") or csv.splitArchive(path) != null) return null;
    const tag = explicit orelse formatOfPath(path) orelse return null;
    if (std.mem.indexOf(u8, path, "://") != null) if (formats.of(tag).local_only) |why| return why;
    return null;
}

/// Opens the archive and stays quiet when it cannot (data may not be fetched yet), so
/// a `.json` member is refused like a `.json` file. A remote one is opened only when
/// `online`.
pub fn archiveProblem(arena: std.mem.Allocator, path: []const u8, explicit: ?FileFormat, online: bool) ?[]const u8 {
    const ar = csv.splitArchive(path) orelse return null;
    if (!online and (csv.CsvReader.isUrl(ar.archive) or ftp.isUrl(ar.archive))) {
        const m = ar.member orelse return null;
        return memberProblem(arena, m, explicit);
    }

    const members = zipsrc.names(arena, ar.archive) catch return null;
    if (members.len == 0) return "the archive holds no files";

    const chosen = if (ar.member) |want| blk: {
        for (members) |m| if (std.mem.eql(u8, m, want)) break :blk m;
        return msgfmt.allocPrint(arena, "no file `{s}` in the archive ({s})", .{ want, joinNames(arena, members) }) catch null;
    } else if (members.len > 1)
        return msgfmt.allocPrint(arena, "the archive holds {d} files; name one with `:: <name>` ({s})", .{ members.len, joinNames(arena, members) }) catch null
    else
        members[0];

    return memberProblem(arena, chosen, explicit);
}

fn memberProblem(arena: std.mem.Allocator, chosen: []const u8, explicit: ?FileFormat) ?[]const u8 {
    const tag = explicit orelse formatOfPath(chosen) orelse
        return msgfmt.allocPrint(arena, "`{s}` inside it has no extension basalt reads; name the format with `WITH (format = 'csv')`", .{chosen}) catch null;
    return formats.of(tag).archive_refused;
}

fn joinNames(arena: std.mem.Allocator, items: []const []const u8) []const u8 {
    var out: []const u8 = "";
    for (items, 0..) |m, i| {
        if (i == 3) return msgfmt.allocPrint(arena, "{s}, …", .{out}) catch out;
        out = msgfmt.allocPrint(arena, "{s}{s}{s}", .{ out, if (i == 0) "" else ", ", m }) catch return out;
    }
    return out;
}

/// Whether a file read's hints still let it fan out: a CSV dialect, or a `format`
/// agreeing with the extension. `lanes.laneEligible` and EXPLAIN both ask this.
pub fn laneHints(st: ast.Stage) bool {
    for (st.hints) |h| {
        if (ast.nameIn(&.{ "delimiter", "delim", "encoding", "header", "comment", "all_varchar" }, h.key)) continue;
        if (std.mem.eql(u8, h.key, "format")) {
            if (st.node != .read or st.node.read.form != .path) return false;
            var d = Diag{};
            const f = (formatFromHints(st.hints, &d) catch return false) orelse return false;
            const p = st.node.read.form.path;
            const in_folder = (folder.isMany(p) and f == .parquet) or (lake.Kind.of(f) != null and lake.isTablePath(p));
            if (!in_folder and f != readFormat(p, null)) return false;
            continue;
        }
        if (ast.nameIn(&lake.pin_keys, h.key) and st.node == .read and st.node.read.form == .path and lake.isTablePath(st.node.read.form.path)) continue;
        return false;
    }
    return true;
}

/// Whether a read the lanes could cut is not ruled out by its literal path: a
/// compressed stream or archive member has no offset-to-row mapping (`MappedCsv.open`'s
/// `NotMappable`), and a record reader's literal arguments may say it reads in order.
pub fn mayDivide(rd: ast.Read) bool {
    return switch (rd.form) {
        .builtin => |b| recordLanes(b),
        .path => |p| csv.splitCodec(p).codec == .none and csv.splitArchive(p) == null,
        else => true,
    };
}

/// What only the run learns of a file the lanes cut that keeps it on one lane.
pub fn sourceVeto(parquet: bool, rd: ast.Read) []const u8 {
    const p = switch (rd.form) {
        .path => |p| p,
        else => return if (rd.form == .builtin and rd.form.builtin.args[0].* != .str_lit) "its path is remote or compressed" else "",
    };
    if (!parquet) return if (readFormat(p, null) == .json) "the file is one JSON array" else "a quoted field holds a newline";
    if (lake.isTablePath(p)) return "it holds fewer than two Parquet row groups or files";
    if (csv.CsvReader.isUrl(p)) return "its server ignores range requests or it holds one row group";
    return "it holds one row group";
}

/// `st` as the run reads it: a file on an FTP server is downloaded first, so its
/// read is a local one.
pub fn downloaded(st: ast.Stage) ast.Stage {
    if (st.node != .read or st.node.read.form != .path or !ftp.isUrl(st.node.read.form.path)) return st;
    var out = st;
    out.node.read.form = .{ .path = std.fs.path.basename(st.node.read.form.path) };
    return out;
}

/// Whether a record builtin's read maps for lanes, as far as its literal arguments
/// tell: a remote or compressed path and a longer `split` terminator read on one
/// lane; a path from a param is assumed local.
fn recordLanes(call: ast.BuiltinRead) bool {
    if (table_builtins.of(call).mode == null) return false;
    if (call.args[0].* == .str_lit) {
        const path = call.args[0].str_lit;
        if (std.mem.indexOf(u8, path, "://") != null or csv.splitCodec(path).codec != .none or csv.splitArchive(path) != null) return false;
    }
    if (std.ascii.eqlIgnoreCase(call.name, "split") and call.args.len > 1 and call.args[1].* == .str_lit)
        return call.args[1].str_lit.len == 1;
    return true;
}

/// A local CSV header, parquet footer, Parquet folder's first file, workbook's first
/// pass or JSON file's (or JSON folder's first file's) sampled rows, as the run reads
/// them, an object's this run reads from its local copy (`store/copies.zig`) too;
/// everything else stays unresolved. A local file is opened for them once (`filememo`).
pub fn offlineSchema(arena: std.mem.Allocator, rd: ast.Read, hints: []const ast.Hint, tables: ?*lake.Memo) ?types.Schema {
    const key = if (std.mem.eql(u8, rd.connector, "csv") and rd.form == .path) filememo.keyOf(rd.form.path, hints) else null;
    if (key) |k| if (filememo.get(arena, k)) |s| return s;
    const s = typedOffline(arena, rd, hints, tables) orelse return null;
    if (key) |k| filememo.put(k, s);
    return s;
}

fn typedOffline(arena: std.mem.Allocator, rd: ast.Read, hints: []const ast.Hint, tables: ?*lake.Memo) ?types.Schema {
    if (std.mem.eql(u8, rd.connector, "unit")) {
        if (rd.form == .values) return switch (@import("../connect/values.zig").schemaOf(arena, rd.form.values) catch return null) {
            .schema => |s| s,
            else => null,
        };
        return .{ .fields = &.{} };
    }
    if (rd.form == .builtin) return .{ .fields = arena.dupe(types.Schema.Field, table_builtins.schemaOf(rd.form.builtin).fields) catch return null };
    if (std.mem.eql(u8, rd.connector, "csv") and rd.form == .path) {
        if ((csv.CsvReader.isUrl(rd.form.path) or ftp.isUrl(rd.form.path)) and !copies.serves(rd.form.path)) return null;
        if (folder.isMany(rd.form.path)) {
            if (offlineTable(arena, rd.form.path, hints, tables) catch null) |t| return t.layout.schema;
            var fdiag = Diag{};
            const explicit = formatFromHints(hints, &fdiag) catch return null;
            if (lake.Kind.of(explicit) != null) return null;
            const all = folder.list(arena, rd.form.path) catch return null;
            if (explicit == .json or (explicit == null and std.meta.eql(folder.kindOf(all), folder.Verdict{ .kind = .json }))) {
                const files = folder.only(arena, all, .json) catch return null;
                if (files.len == 0) return null;
                return jsonSchema(arena, files, hints);
            }
            if (explicit == .xml or (explicit == null and std.meta.eql(folder.kindOf(all), folder.Verdict{ .kind = .xml }))) {
                const files = folder.only(arena, all, .xml) catch return null;
                if (files.len == 0) return null;
                return xmlSchema(arena, files, hints);
            }
            if (explicit == .avro or (explicit == null and std.meta.eql(folder.kindOf(all), folder.Verdict{ .kind = .avro }))) {
                const files = folder.only(arena, all, .avro) catch return null;
                if (files.len == 0) return null;
                return avroSchema(arena, files);
            }
            if (explicit != null and explicit.? != .parquet) return null;
            if (explicit == null and !std.meta.eql(folder.kindOf(all), folder.Verdict{ .kind = .parquet })) return null;
            const files = folder.only(arena, all, .parquet) catch return null;
            if (files.len == 0) return null;
            const pf = pqdecode.Folder.open(arena, rd.form.path, files, null) catch return null;
            defer pf.close();
            return pf.schema;
        }
        if (csv.splitCodec(rd.form.path).codec == .none and csv.splitArchive(rd.form.path) == null and
            pqdecode.Reader.isPath(rd.form.path))
        {
            const pr = pqdecode.Reader.open(arena, rd.form.path) catch return null;
            defer pr.close();
            return pr.schema;
        }
        var fdiag = Diag{};
        const explicit = formatFromHints(hints, &fdiag) catch return null;
        if (readFormat(rd.form.path, explicit) == .arrow) {
            const ar = arrowread.Reader.open(arena, rd.form.path) catch return null;
            defer ar.close();
            return ar.schema;
        }
        if (readFormat(rd.form.path, explicit) == .xlsx) {
            var odiag = Diag{};
            const opts = xlsxOptions(hints, &odiag) catch return null;
            const xr = xlsx.Reader.open(arena, arena, rd.form.path, opts) catch return null;
            defer xr.close();
            return xr.schema;
        }
        if (readFormat(rd.form.path, explicit) == .json) return jsonSchema(arena, &.{rd.form.path}, hints);
        if (readFormat(rd.form.path, explicit) == .xml) return xmlSchema(arena, &.{rd.form.path}, hints);
        if (readFormat(rd.form.path, explicit) == .avro) return avroSchema(arena, &.{rd.form.path});
        var hdiag = Diag{};
        const d = csvReadDialect(hints, &hdiag) catch return null;
        const reader = csv.CsvReader.open(arena, rd.form.path, d) catch return null;
        const schema = reader.schema;
        reader.close();
        return schema;
    }
    return null;
}

/// A local lake table resolved as a run would, for `check` to type and to refuse
/// what a run refuses; null for a plain folder, a pattern's files, a remote one, or
/// one not there yet. With `tables` the run's, it is resolved there, once for the
/// statement reading it.
pub fn offlineTable(arena: std.mem.Allocator, path: []const u8, hints: []const ast.Hint, tables: ?*lake.Memo) !?*const lake.Resolved {
    var d = Diag{};
    const explicit = formatFromHints(hints, &d) catch return null;
    const named = lake.Kind.of(explicit);
    if (explicit != null and named == null) return null;
    if (!lake.isTablePath(path) or folder.isPattern(path)) return null;
    if (!copies.serves(path)) {
        if (std.mem.indexOf(u8, path, "://") != null) return null;
        std.fs.cwd().access(path, .{}) catch return null;
    }
    const at = lakeAt(hints, &d) catch return null;
    if (tables) |m| if (m.find(path, named, at)) |t| return t;
    const found: lake.Found = if (named) |k| .{ .kind = k } else (lake.detect(arena, path) catch |e| return if (e == lake.Error.LakeTableRefused) e else null) orelse
        (if (at.pinned()) return lake.notPinnable(path) else return null);
    const got = if (tables) |m| m.resolve(path, found.kind, at, found.listed) else lake.resolve(arena, path, found.kind, at, found.listed);
    return got catch |e| if (e == lake.Error.LakeTableRefused) e else null;
}

fn xmlSchema(arena: std.mem.Allocator, files: []const []const u8, hints: []const ast.Hint) ?types.Schema {
    var d = Diag{};
    const f = xmlread.Files.open(arena, arena, files, xmlOptions(hints, &d) catch return null) catch return null;
    defer f.close();
    return f.schema;
}

fn avroSchema(arena: std.mem.Allocator, files: []const []const u8) ?types.Schema {
    const f = avroread.Files.open(arena, arena, files, .{}) catch return null;
    defer f.close();
    return f.schema;
}

/// One file read whole is typed once a run (`jsonmemo`).
fn jsonSchema(arena: std.mem.Allocator, files: []const []const u8, hints: []const ast.Hint) ?types.Schema {
    const opts = jsonOptions(hints);
    if (files.len == 1) if (jsonmemo.get(arena, files[0], opts)) |s| return s;
    const f = json.Files.open(arena, arena, files, opts) catch return null;
    defer f.close();
    if (files.len == 1) if (f.reader) |r| if (r.read_all) jsonmemo.put(files[0], opts, f.schema);
    return f.schema;
}

test "unreadableTarget: an extension basalt does not read is refused" {
    try std.testing.expect(unreadableTarget("/data/x.csv", null) == null);
    try std.testing.expect(unreadableTarget("/data/X.CSV", null) == null);
    try std.testing.expect(unreadableTarget("/data/x.parquet", null) == null);
    try std.testing.expect(unreadableTarget("https://h/d.csv?token=abc", null) == null);
    try std.testing.expect(unreadableTarget("s3://bkt/bronze/", null) == null);

    try std.testing.expect(unreadableTarget("/data/x.csv.gz", null) == null);
    try std.testing.expect(unreadableTarget("/data/x.csv.zst", null) == null);
    try std.testing.expect(unreadableTarget("/data/inf.zip", null) == null);
    try std.testing.expect(unreadableTarget("/data/inf.zip :: a.csv", null) == null);
    try std.testing.expect(unreadableTarget("/data/x.parquet.gz", null) != null);

    try std.testing.expect(unreadableTarget("/data/rows.yaml", null) != null);
    try std.testing.expect(unreadableTarget("/data/book.xlsx", null) == null);
    try std.testing.expect(unreadableTarget("/data/book.xlsx.gz", null) != null);
    try std.testing.expect(unreadableTarget("/data/book.xls", null) != null);
    try std.testing.expect(unreadableTarget("/data/noext", null) != null);
    try std.testing.expect(unreadableTarget("/data/weird.dat", .csv) == null);
}

test "dialectFromHints: parses, and rejects what cannot work" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const mkh = struct {
        fn hint(al: std.mem.Allocator, k: []const u8, v: []const u8) ![]const ast.Hint {
            const h = try al.alloc(ast.Hint, 1);
            h[0] = .{ .key = k, .value = .{ .str = v }, .pos = .{ .line = 1, .col = 1 } };
            return h;
        }
    };

    var d = Diag{};
    try std.testing.expectEqual(@as(u8, ','), (try dialectFromHints(&.{}, &d)).delim);
    try std.testing.expectEqual(@as(u8, ';'), (try dialectFromHints(try mkh.hint(a, "delimiter", ";"), &d)).delim);
    try std.testing.expectEqual(@as(u8, '\t'), (try dialectFromHints(try mkh.hint(a, "delimiter", "tab"), &d)).delim);
    try std.testing.expectEqual(@as(u8, '|'), (try dialectFromHints(try mkh.hint(a, "delim", "|"), &d)).delim);
    try std.testing.expectEqual(csv.Encoding.latin1, (try dialectFromHints(try mkh.hint(a, "encoding", "iso-8859-1"), &d)).encoding);

    try std.testing.expectError(error.AnalyzeFailed, dialectFromHints(try mkh.hint(a, "delimiter", ";;"), &d));
    try std.testing.expectError(error.AnalyzeFailed, dialectFromHints(try mkh.hint(a, "delimiter", "\""), &d));
    const csv_d = try csvReadDialect(try mkh.hint(a, "comment", "#"), &d);
    try std.testing.expectEqual(@as(?u8, '#'), csv_d.comment);
    try std.testing.expect(!(try csvReadDialect(try mkh.hint(a, "header", "false"), &d)).header);
    try std.testing.expect((try dialectFromHints(try mkh.hint(a, "header", "X-Token: t"), &d)).header);
    for ([_][]const u8{ "##", ",", "\"" }) |c| try std.testing.expectError(error.AnalyzeFailed, csvReadDialect(try mkh.hint(a, "comment", c), &d));
    try std.testing.expectError(error.AnalyzeFailed, csvReadDialect(try mkh.hint(a, "header", "talvez"), &d));
    try std.testing.expectError(error.AnalyzeFailed, dialectFromHints(try mkh.hint(a, "encoding", "latin9"), &d));
}

test "laneHints: a CSV dialect and an agreeing format fan out; anything else stays serial" {
    const rd = ast.Stage.Node{ .read = .{ .connector = "csv", .form = .{ .path = "x.csv" } } };
    const pos = ast.Pos{ .line = 1, .col = 1 };
    const Case = struct { hints: []const ast.Hint, ok: bool };
    const cases = [_]Case{
        .{ .hints = &.{}, .ok = true },
        .{ .hints = &.{ .{ .key = "delimiter", .value = .{ .str = ";" }, .pos = pos }, .{ .key = "encoding", .value = .{ .str = "latin1" }, .pos = pos } }, .ok = true },
        .{ .hints = &.{.{ .key = "format", .value = .{ .str = "csv" }, .pos = pos }}, .ok = true },
        .{ .hints = &.{.{ .key = "format", .value = .{ .str = "parquet" }, .pos = pos }}, .ok = false },
        .{ .hints = &.{.{ .key = "split", .value = .{ .str = "id" }, .pos = pos }}, .ok = false },
    };
    for (cases) |c| try std.testing.expectEqual(c.ok, laneHints(.{ .node = rd, .hints = c.hints, .pos = pos }));
}

test "formatLabel names the reader, not the connector" {
    const no_hints: []const ast.Hint = &.{};
    try std.testing.expectEqualStrings("parquet", formatLabel("t.parquet", no_hints));
    try std.testing.expectEqualStrings("csv", formatLabel("t.csv", no_hints));
    try std.testing.expectEqualStrings("csv", formatLabel("t.csv.gz", no_hints));
    try std.testing.expectEqualStrings("csv", formatLabel("a.zip :: t.csv", no_hints));
    const as_parquet: []const ast.Hint = &.{.{ .key = "format", .value = .{ .str = "parquet" }, .pos = .{ .line = 1, .col = 1 } }};
    try std.testing.expectEqualStrings("parquet", formatLabel("t.dat", as_parquet));
    try std.testing.expectEqualStrings("csv", formatLabel("t.dat", no_hints));
}
