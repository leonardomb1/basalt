//! Minimal CSV source and sink. The source reads a header row and produces
//! batches of columns typed by sniffing; the sink writes a header then
//! serializes each batch. RFC 4180 quoting: fields containing the delimiter, a
//! quote or a newline are double-quoted with `""` escaping, and a newline inside
//! a quoted field belongs to the value. Only a quote at the start of a field
//! opens one; a mid-field `"` (`12" pipe`) is data, since treating it as an
//! opener once swallowed every following row. Unquoted empty is null and `""`
//! is an empty string. Lines end in `\n`, `\r\n` or, when the stream starts so, a
//! bare `\r`; a line longer than the read buffer is gathered, and a record past
//! `MAX_RECORD` is refused (no CSV, or a quote left open) to keep memory bounded. A
//! row with more or fewer fields than the header is an error naming its file and line.
//!
//! The delimiter and the source encoding are a `Dialect`, because the CSV a
//! statistics office or regulator publishes is often `;`-separated latin-1.
//! Only single-byte encodings exist, since a multi-byte one would break the
//! parallel reader's byte-range chunking. Byte `b` of latin-1 is U+00`b`, so no
//! byte sequence can hold a delimiter or newline. Files labelled latin-1 are
//! often really cp1252, whose 0x80–0x9F block holds curly quotes, dashes and the
//! euro sign (its five unassigned slots decode to their C1 controls, as Windows'
//! bestfit1252 table, WHATWG and MySQL read them, and encode back).
//!
//! Where the bytes come from (a file, a URL, an object, SFTP, SMB, a zip member)
//! and their gzip or zstd decoding is `stream.zig`'s; the reader parses its
//! `Stream.reader` and moves to a folder's next file with `Stream.reopen`.
//!
//! Types are sniffed from the first `SAMPLE_ROWS` lines by the same rules in the
//! serial and parallel readers, so both agree on a file's schema: int ⊂ float ⊂
//! string, and a column of only `YYYY-MM-DD` cells is a DATE. A quoted cell is
//! text, and a leading zero or `+` rules out int so "007" round-trips. A later
//! cell that no longer parses as the inferred type is an error, not corruption.
//! When a query reads only some columns, the rest are cut past, never parsed.
//!
//! A prefix read or a folder is one CSV: every later file must repeat the first
//! one's header, or the read would splice mismatched columns, and sniffing goes
//! on into the next file. `MappedCsv` maps a local, uncompressed, non-archive
//! file once so workers parse disjoint newline-aligned chunks in parallel (the
//! parse, not the read, is the bottleneck). A file with a newline inside a quoted
//! field cannot be split so, as no offset tells whether a newline is quoted, nor can a
//! compressed one: a local one is cut into blocks as it is read, which threads parse
//! (`csv_blocks.zig`). An archive's member and what comes over a network are read a line
//! at a time.
//!
//! The sink appends to a `.gz` by adding a gzip member. On failure a local file
//! keeps the rows already flushed (a CSV has no transaction); an object is never
//! committed, so its staged blocks or multipart upload stay invisible (`az://`
//! reaps them after a week, `s3://` only with a lifecycle rule), and an SFTP
//! `.part` is removed. Committing on close is what makes the object appear.

const std = @import("std");
const utf8 = @import("../base/utf8.zig");
const filemap = @import("../base/filemap.zig");
const par = @import("../exec/par.zig");
const msgfmt = @import("../base/msgfmt.zig");
const types = @import("../lang/types.zig");
const column = @import("../exec/column.zig");
const celltext = @import("../exec/celltext.zig");
const Batch = @import("../exec/batch.zig").Batch;
const Value = @import("../exec/value.zig").Value;
const eval = @import("../exec/eval.zig");
const driver = @import("../exec/driver.zig");
const csv_blocks = @import("csv_blocks.zig");
const http_fake = @import("../testing/http_fake.zig");
const Output = @import("output.zig").Output;
const texttype = @import("texttype.zig");
const cell = @import("../exec/cell.zig");
const stream = @import("stream.zig");
const Stream = stream.Stream;
const json = @import("json/read.zig");
const records = @import("records/read.zig");
const release = filemap.dropPages;
const Gunzip = @import("../base/inflate.zig").Gunzip;
const explainf = stream.explainf;
const codecBuffer = stream.codecBuffer;
const folder = @import("../store/folder.zig");
const deflate = @import("compress/deflate.zig");
const charset = @import("../exec/charset.zig");

const BATCH_ROWS = 1024;
const LINE_BUF = stream.LINE_BUF;
const MAX_RECORD = 64 * 1024 * 1024;

/// A text encoding CSV, records and XML read and write: a `Charset` other than EBCDIC.
pub const Encoding = charset.Charset;

/// An `Encoding` by name as `Charset.parse` reads one, EBCDIC (`cp037`, `ebcdic`,
/// `ibm037`) refused.
pub fn parseEncoding(s: []const u8) ?Encoding {
    const cs = charset.Charset.parse(s) orelse return null;
    return if (cs == .cp037) null else cs;
}

pub const Codec = stream.Codec;
pub const ArchiveRef = stream.ArchiveRef;
pub const splitCodec = stream.splitCodec;
pub const splitArchive = stream.splitArchive;
pub const isArchive = stream.isArchive;
pub const dataName = stream.dataName;

pub const Dialect = struct {
    delim: u8 = ',',
    encoding: Encoding = .utf8,
    /// Whether a read hands on every column as its text, sniffing none
    /// (`WITH (all_varchar = true)`).
    all_varchar: bool = false,
    /// A writer's line ending: `\r\n` where true, else `\n`.
    crlf: bool = false,
    /// Whether a read's first record names the columns; else every record is data and
    /// the columns are `column1`, `column2`, … (`WITH (header = false)`).
    header: bool = true,
    /// A record a read meets that starts with this byte is a comment, passed over
    /// wherever it is, before the header too (`WITH (comment = '#')`).
    comment: ?u8 = null,
};

/// Whether `line` is a comment under `d`: it starts with the comment byte.
inline fn isComment(line: []const u8, d: Dialect) bool {
    const c = d.comment orelse return false;
    return line.len > 0 and line[0] == c;
}

/// The columns of a file read without a header, named `column1` … `column{n}`, each a
/// nullable string until sniffed.
fn numberedFields(arena: std.mem.Allocator, n: usize) ![]types.Schema.Field {
    const fields = try arena.alloc(types.Schema.Field, n);
    for (fields, 1..) |*f, i| f.* = .{ .name = try std.fmt.allocPrint(arena, "column{d}", .{i}), .ty = types.Type.init(.string).asNullable() };
    return fields;
}

/// The columns of a read whose first record is `first`: named by it, or numbered as
/// many as its fields when the file has no header.
fn firstFields(arena: std.mem.Allocator, first: []const u8, d: Dialect) ![]types.Schema.Field {
    const named = try headerFields(arena, first, d);
    return if (d.header) named else numberedFields(arena, named.len);
}

/// The column names of a header line, every one a nullable string until sniffed. A
/// quoted name loses its quotes (`""` is one quote) and may hold the delimiter; an
/// unquoted one is trimmed of spaces and tabs. Names are copied onto `arena`, as the
/// line lives in a read buffer or a mapping that outlasts neither the read nor `close`.
fn headerFields(arena: std.mem.Allocator, header: []const u8, d: Dialect) ![]types.Schema.Field {
    var fields = std.array_list.Managed(types.Schema.Field).init(arena);
    var i: usize = 0;
    while (i <= header.len) {
        while (i < header.len and (header[i] == ' ' or header[i] == '\t')) i += 1;
        var f = takeField(header, &i, d.delim);
        if (f.quoted) f.tail = std.mem.trim(u8, f.tail, " \t") else f.text = std.mem.trim(u8, f.text, " \t");
        try fields.append(.{
            .name = try arena.dupe(u8, try decodeField(arena, d.encoding, try f.value(arena))),
            .ty = types.Type.init(.string).asNullable(),
        });
    }
    return fields.toOwnedSlice();
}

/// Returns the input untouched when already UTF-8 or all ASCII, as most fields of a
/// latin-1 file are, so the ordinary field costs one scan and no allocation.
pub fn decodeField(arena: std.mem.Allocator, enc: Encoding, s: []const u8) ![]const u8 {
    return charset.decode(arena, enc, s);
}

/// `decodeField` reversed: UTF-8 text as `enc`'s bytes, the input itself when it is
/// already that (UTF-8, or all ASCII). A character `enc` cannot hold, or text that is
/// not UTF-8, is `error.Unencodable`.
pub fn encodeField(arena: std.mem.Allocator, enc: Encoding, text: []const u8) ![]const u8 {
    return charset.encode(arena, enc, text);
}

pub const CsvReader = struct {
    arena: std.mem.Allocator,
    dialect: Dialect = .{},
    stream: *Stream,
    rdr: *std.Io.Reader = undefined,
    schema: types.Schema,
    pending: []const Pending = &.{},
    pending_i: usize = 0,
    stream_eof: bool = false,
    done: bool = false,
    rest_urls: []const []const u8 = &.{},
    header_line: []const u8 = "",
    join_buf: std.array_list.Managed(u8) = undefined,
    long_buf: std.array_list.Managed(u8) = undefined,
    path: []const u8 = "",
    eol: u8 = '\n',
    line_no: u64 = 0,
    rec_line: u64 = 0,
    slot: ?[]const i16 = null,
    /// `Projection.blind`: the one column is NULLs, no cell converted.
    blind: bool = false,
    /// Bytes of the current file's decoded stream taken so far, and the span of the
    /// record `readLine` last returned.
    offset: u64 = 0,
    rec_start: u64 = 0,
    rec_end: u64 = 0,
    /// The threads that may parse a local file's blocks (`csv_blocks.zig`), and those
    /// blocks once `next` reads by them: not a file with comments or bare `\r` line ends,
    /// nor a stream that may keep a thread waiting when nobody wants its rows any more.
    threads: usize = 1,
    blocks: enum { undecided, no, yes } = .undecided,
    block: csv_blocks.Blocks = undefined,

    const Pending = struct { text: []const u8, line_no: u64, path: []const u8, start: u64 = 0, end: u64 = 0 };

    pub fn project(self: *CsvReader, names: []const []const u8) !void {
        const p = (try Projection.of(self.arena, self.schema, names)) orelse return;
        self.slot = p.slot;
        self.schema = p.schema;
        self.blind = p.blind;
    }

    /// Starts reading `path` from its newly opened stream: its line ending and line count.
    fn begin(self: *CsvReader, path: []const u8) void {
        self.path = path;
        self.line_no = 0;
        self.offset = 0;
        self.rdr = self.stream.reader;
        self.eol = sniffEol(self.rdr);
    }

    pub const isUrl = stream.isUrl;

    pub fn open(arena: std.mem.Allocator, path: []const u8, dialect: Dialect) !*CsvReader {
        const self = try arena.create(CsvReader);
        self.* = .{
            .arena = arena,
            .dialect = dialect,
            .stream = undefined,
            .schema = undefined,
            .done = false,
            .join_buf = std.array_list.Managed(u8).init(arena),
            .long_buf = std.array_list.Managed(u8).init(arena),
        };
        if (folder.isMany(path)) {
            const all = try folder.list(arena, path);
            if (all.len == 0) return error.EmptyFolder;
            const urls = try folder.only(arena, all, .csv);
            if (urls.len == 0) return error.NoCsvInFolder;
            return openList(arena, urls, dialect);
        }
        return self.openFirst(path);
    }

    pub fn openList(arena: std.mem.Allocator, files: []const []const u8, dialect: Dialect) !*CsvReader {
        if (files.len == 0) return error.EmptyFolder;
        const self = try arena.create(CsvReader);
        self.* = .{
            .arena = arena,
            .dialect = dialect,
            .stream = undefined,
            .schema = undefined,
            .done = false,
            .join_buf = std.array_list.Managed(u8).init(arena),
            .long_buf = std.array_list.Managed(u8).init(arena),
            .rest_urls = files[1..],
        };
        return self.openFirst(files[0]);
    }

    /// A reader of `s`, a stream opened elsewhere (stdin), named by `s.name`.
    pub fn openStream(arena: std.mem.Allocator, s: *Stream, dialect: Dialect) !*CsvReader {
        const self = try arena.create(CsvReader);
        self.* = .{
            .arena = arena,
            .dialect = dialect,
            .stream = s,
            .schema = undefined,
            .done = false,
            .join_buf = std.array_list.Managed(u8).init(arena),
            .long_buf = std.array_list.Managed(u8).init(arena),
        };
        return self.start(s.name);
    }

    fn openFirst(self: *CsvReader, first: []const u8) !*CsvReader {
        self.stream = try Stream.open(self.arena, first);
        return self.start(first);
    }

    /// The header and the type sample of the stream just opened, its first file `first`.
    /// Without a header the first record is the first row, sampled as the others.
    fn start(self: *CsvReader, first: []const u8) !*CsvReader {
        const arena = self.arena;
        self.begin(first);

        const head = (try self.nextRecord()) orelse return error.EmptyCsv;
        self.header_line = if (self.dialect.header) try arena.dupe(u8, std.mem.trim(u8, head, " \t\r")) else "";
        var fields = std.array_list.Managed(types.Schema.Field).fromOwnedSlice(arena, try firstFields(arena, head, self.dialect));

        var sniff = try TypeSniffer.init(arena, fields.items.len, self.dialect.delim);
        var pending = std.array_list.Managed(Pending).init(arena);
        if (!self.dialect.header and !skipsBlank(head, fields.items.len)) {
            const own = try arena.dupe(u8, head);
            sniff.feed(own);
            try pending.append(.{ .text = own, .line_no = self.rec_line, .path = self.path, .start = self.rec_start, .end = self.rec_end });
        }
        while (pending.items.len <= SAMPLE_ROWS) {
            const line = (try self.nextRecord()) orelse {
                if (try self.advance()) continue;
                self.stream_eof = true;
                break;
            };
            if (skipsBlank(line, fields.items.len)) continue;
            const own = try arena.dupe(u8, line);
            if (pending.items.len < SAMPLE_ROWS) sniff.feed(own);
            try pending.append(.{ .text = own, .line_no = self.rec_line, .path = self.path, .start = self.rec_start, .end = self.rec_end });
        }
        sniff.whole = self.stream_eof;
        texttype.settle(fields.items, sniff.cols, sniff.whole, self.dialect.all_varchar);

        self.pending = try pending.toOwnedSlice();
        self.schema = .{ .fields = try fields.toOwnedSlice() };
        return self;
    }

    pub fn next(self: *CsvReader, arena: std.mem.Allocator) !?Batch {
        if (self.blocks == .undecided) {
            self.blocks = .no;
            if (self.inBlocks()) {
                try self.block.init(self.arena, self.blocksFrom(), self.line_no, self.threads);
                self.blocks = .yes;
            }
        }
        if (self.blocks == .no or self.pending_i < self.pending.len) return self.nextInto(arena, null);
        while (!self.done) {
            if (!self.stream_eof) if (self.block.next(arena) catch |e| return self.blockFailed(e)) |b| return b;
            self.stream_eof = false;
            if (!try self.advance()) {
                self.done = true;
                break;
            }
            if (!self.inBlocks()) {
                self.block.close();
                self.blocks = .no;
                return self.nextInto(arena, null);
            }
            if (!self.dialect.header) if (self.rdr.peek(3) catch null) |b| if (stripBom(b).len == 0) self.rdr.toss(3);
            self.block.reopen(self.blocksFrom(), self.line_no);
        }
        return null;
    }

    fn inBlocks(self: *const CsvReader) bool {
        return self.eol == '\n' and self.dialect.comment == null and self.stream.isLocalFile();
    }

    fn blocksFrom(self: *const CsvReader) csv_blocks.From {
        return .{ .rdr = self.rdr, .schema = &self.schema, .dialect = self.dialect, .slot = self.slot, .blind = self.blind, .path = self.path, .max_record = MAX_RECORD };
    }

    fn blockFailed(self: *CsvReader, e: anyerror) anyerror {
        self.line_no = self.block.lines;
        return switch (e) {
            error.StreamBroke => self.readFailed(),
            error.LineTooLong => self.lineTooLong(),
            error.RecordTooLong => self.recordTooLong(self.line_no + 1),
            else => e,
        };
    }

    fn lineTooLong(self: *const CsvReader) anyerror {
        return explainf(error.CsvRecordTooLong, "`{s}` line {d} is longer than {d} MiB — is it a CSV?", .{ self.path, self.line_no + 1, MAX_RECORD >> 20 });
    }

    fn recordTooLong(self: *const CsvReader, line: u64) anyerror {
        return explainf(error.CsvRecordTooLong, "`{s}`: the record from line {d} runs past {d} MiB without closing its quote — is a quote left open?", .{ self.path, line, MAX_RECORD >> 20 });
    }

    /// `next`, each row's record span appended to `spans` (its start, then its end).
    fn nextInto(self: *CsvReader, arena: std.mem.Allocator, spans: ?*[2]column.Builder) !?Batch {
        if (self.done) return null;
        const ncols = self.schema.fields.len;
        const width = widthOf(self.slot, ncols);
        const builders = try arena.alloc(column.Builder, ncols);
        for (builders, self.schema.fields) |*b, f| b.* = try column.Builder.initCapacity(arena, f.ty, BATCH_ROWS);

        var rows: usize = 0;
        while (rows < BATCH_ROWS) {
            var line: []const u8 = undefined;
            var at: Pending = .{ .text = "", .line_no = 0, .path = "" };
            if (self.pending_i < self.pending.len) {
                at = self.pending[self.pending_i];
                line = at.text;
                self.pending_i += 1;
            } else {
                if (self.blocks == .yes) break;
                if (self.stream_eof) {
                    if (!(try self.advance())) {
                        self.done = true;
                        break;
                    }
                    self.stream_eof = false;
                }
                line = (try self.nextRecord()) orelse blk: {
                    if (try self.advance()) break :blk (try self.nextRecord()) orelse {
                        self.done = true;
                        break;
                    };
                    self.done = true;
                    break;
                };
                at = .{ .text = line, .line_no = self.rec_line, .path = self.path, .start = self.rec_start, .end = self.rec_end };
            }
            if (skipsBlank(line, width)) continue;
            splitInto(arena, line, builders, self.dialect, self.slot) catch |e|
                return rowFailure(e, at.path, at.line_no, line, self.schema, self.dialect, self.slot);
            if (spans) |sp| {
                try sp[0].append(.{ .int = @intCast(at.start) });
                try sp[1].append(.{ .int = @intCast(at.end) });
            }
            rows += 1;
        }
        if (rows == 0) return null;
        if (self.blind) try builders[0].appendRepeated(.null, rows);

        const cols = try arena.alloc(column.Column, ncols);
        for (builders, 0..) |*b, i| cols[i] = try b.finish();
        return Batch{ .schema = &self.schema, .columns = cols, .len = rows };
    }

    fn advance(self: *CsvReader) !bool {
        if (self.rest_urls.len == 0) return false;
        const url = self.rest_urls[0];
        self.rest_urls = self.rest_urls[1..];

        try self.stream.reopen(url);
        try self.nextHeader(url);
        return true;
    }

    /// A later file of a folder: its header checked against the first file's, none
    /// read when the files have no header.
    fn nextHeader(self: *CsvReader, url: []const u8) !void {
        self.begin(url);
        if (!self.dialect.header) return;
        const hdr = (try self.nextRecord()) orelse return error.EmptyCsv;
        const got = std.mem.trim(u8, hdr, " \t\r");
        if (!std.mem.eql(u8, got, self.header_line))
            return explainf(error.CsvHeaderMismatch, "`{s}` has the header `{s}`, not the first file's `{s}` — a folder read takes CSVs of one layout", .{ url, clip(got), clip(self.header_line) });
    }

    pub fn close(self: *CsvReader) void {
        if (self.blocks == .yes) self.block.close();
        self.blocks = .no;
        self.stream.close();
    }

    pub fn source(self: *CsvReader) driver.Source {
        return .{ .ptr = self, .vtable = &source_vtable };
    }

    /// The next record past any comment, a file's first without its byte order mark.
    fn nextRecord(self: *CsvReader) !?[]const u8 {
        while (try self.readLine()) |raw| {
            const line = if (self.rec_line == 1) stripBom(raw) else raw;
            if (isComment(line, self.dialect)) continue;
            return line;
        }
        return null;
    }

    /// One record, which may span physical lines. Balanced quotes take the zero-copy
    /// path; only a continued record is joined, into a buffer reused across records,
    /// and only its new line is scanned for quotes. A `\r` is cut only where the record
    /// ends, so a quoted CRLF keeps it.
    fn readLine(self: *CsvReader) !?[]const u8 {
        self.rec_line = self.line_no + 1;
        self.rec_start = self.offset;
        const first = (try self.takePhysical()) orelse return null;
        self.rec_end = self.offset;
        const text = if (self.rec_line == 1) stripBom(first) else first;
        if (isComment(text, self.dialect) or !quotesOpen(text, self.dialect.delim, false)) return trimCr(first);

        self.join_buf.clearRetainingCapacity();
        try self.join_buf.appendSlice(first);
        var quoted = true;
        while (quoted) {
            const more = (try self.takePhysical()) orelse return unterminated(self.path, self.rec_line);
            quoted = quotesOpen(more, self.dialect.delim, true);
            if (self.join_buf.items.len + more.len >= MAX_RECORD)
                return self.recordTooLong(self.rec_line);
            try self.join_buf.append(self.eol);
            try self.join_buf.appendSlice(more);
        }
        self.rec_end = self.offset;
        return trimCr(self.join_buf.items);
    }

    /// A line past the read buffer is gathered into `long_buf`, up to `MAX_RECORD`; a
    /// truncated or corrupt compressed stream is named with where it broke. `offset`
    /// counts each line with its ending, one byte too many for a last line without one.
    fn takePhysical(self: *CsvReader) !?[]const u8 {
        const line = self.rdr.takeDelimiter(self.eol) catch |e| switch (e) {
            error.StreamTooLong => {
                const long = try self.takeLong();
                self.offset += long.len + 1;
                return long;
            },
            error.ReadFailed => return self.readFailed(),
        };
        if (line) |l| {
            self.line_no += 1;
            self.offset += l.len + 1;
        }
        return line;
    }

    fn takeLong(self: *CsvReader) ![]const u8 {
        self.long_buf.clearRetainingCapacity();
        while (true) {
            const part = self.rdr.takeDelimiter(self.eol) catch |e| switch (e) {
                error.StreamTooLong => {
                    const held = self.rdr.buffered();
                    if (self.long_buf.items.len + held.len >= MAX_RECORD)
                        return self.lineTooLong();
                    try self.long_buf.appendSlice(held);
                    self.rdr.toss(held.len);
                    continue;
                },
                error.ReadFailed => return self.readFailed(),
            };
            if (part) |p| try self.long_buf.appendSlice(p);
            self.line_no += 1;
            return self.long_buf.items;
        }
    }

    fn readFailed(self: *CsvReader) anyerror {
        const e = self.stream.failure(error.ReadFailed);
        if (e != error.ReadFailed or self.stream.codec == .none) return e;
        return explainf(error.ReadFailed, "`{s}`: the {s} stream is truncated or corrupt (it broke after line {d})", .{ self.path, @tagName(self.stream.codec), self.line_no });
    }
};

fn trimCr(s: []const u8) []const u8 {
    return if (s.len > 0 and s[s.len - 1] == '\r') s[0 .. s.len - 1] else s;
}

/// `\r` when the start of the stream ends its lines with a bare carriage return
/// (classic Mac OS, some exports), else `\n`.
fn sniffEol(r: *std.Io.Reader) u8 {
    const head = r.peekGreedy(1) catch return '\n';
    if (std.mem.indexOfScalar(u8, head, '\n') != null) return '\n';
    const cr = std.mem.indexOfScalar(u8, head, '\r') orelse return '\n';
    return if (cr + 1 < head.len) '\r' else '\n';
}

fn clip(s: []const u8) []const u8 {
    return if (s.len <= 80) s else s[0..80];
}

/// A header without the UTF-8 byte-order mark Excel writes before "CSV UTF-8" files,
/// which would otherwise stick to the first column's name.
fn stripBom(line: []const u8) []const u8 {
    return if (std.mem.startsWith(u8, line, "\xef\xbb\xbf")) line[3..] else line;
}

pub const MappedCsv = struct {
    data: filemap.Map,
    body: []const u8,
    schema: types.Schema,
    file: std.fs.File,
    path: []const u8 = "",
    quoted_newlines: bool = false,
    quote_free: bool = false,
    ndjson: ?json.Options = null,
    recs: ?*records.Mapped = null,
    dialect: Dialect = .{},
    slot: ?[]const i16 = null,
    blind: bool = false,

    /// Narrows the columns each lane reads to `names`; an NDJSON lane's reader narrows
    /// the sampled columns alike (`json.Options.project`).
    pub fn project(self: *MappedCsv, arena: std.mem.Allocator, names: []const []const u8) !void {
        if (self.recs != null) return;
        if (self.ndjson) |*o| {
            o.project = names;
            self.schema = (try json.projected(arena, self.schema, names)).schema;
            return;
        }
        const p = (try Projection.of(arena, self.schema, names)) orelse return;
        self.slot = p.slot;
        self.schema = p.schema;
        self.blind = p.blind;
    }

    /// A local NDJSON file mapped for lanes, its columns from its sampled rows. Every
    /// newline ends a row, as a JSON string cannot hold a raw one, so it cuts where a
    /// CSV does. A top-level array or an `items` path has no row per line and is
    /// `NotMappable`, read serially instead.
    pub fn openNdjson(arena: std.mem.Allocator, path: []const u8, opts: json.Options) !*MappedCsv {
        if (splitCodec(path).codec != .none or splitArchive(path) != null or opts.items != null) return error.NotMappable;
        const self = try arena.create(MappedCsv);
        const file = try std.fs.cwd().openFile(path, .{});
        errdefer file.close();
        const data = try filemap.whole(file);
        errdefer filemap.release(data);
        if (data.len == 0) return error.NotMappable;
        const first = std.mem.indexOfNone(u8, data, " \t\r\n") orelse return error.NotMappable;
        if (data[first] == '[' and opts.shape != .ndjson) return error.NotMappable;
        var sample = opts;
        sample.shape = .ndjson;
        const r = json.Reader.openMapped(arena, arena, data, sample) catch return error.NotMappable;
        self.* = .{ .data = data, .body = data, .schema = r.schema, .file = file, .path = try arena.dupe(u8, path), .quote_free = true, .ndjson = sample };
        return self;
    }

    /// A local, uncompressed file mapped for `lines()`, `fixed()`, `split()` or
    /// `chunks()` lanes, cut where `records.Mapped` finds record boundaries.
    pub fn openRecords(arena: std.mem.Allocator, path: []const u8, mode: records.Mode) !*MappedCsv {
        if (std.mem.indexOf(u8, path, "://") != null or splitCodec(path).codec != .none or splitArchive(path) != null) return error.NotMappable;
        const file = try std.fs.cwd().openFile(path, .{});
        errdefer file.close();
        const data = try filemap.whole(file);
        errdefer filemap.release(data);
        if (data.len == 0) return error.NotMappable;
        const recs = try arena.create(records.Mapped);
        recs.* = try records.Mapped.init(data, mode, try arena.dupe(u8, path));
        const self = try arena.create(MappedCsv);
        self.* = .{ .data = data, .body = data, .schema = .{ .fields = &records.fields }, .file = file, .path = recs.name, .quote_free = true, .recs = recs };
        return self;
    }

    /// Lane `i` of `n`'s rows as a source, read from `scratch`: a CSV chunk through
    /// `reader`, an NDJSON one in place through `json.Reader`, records through
    /// `records.Mapped`.
    pub fn lane(self: *const MappedCsv, scratch: std.mem.Allocator, i: usize, n: usize, schema: *const types.Schema) !driver.Source {
        if (self.recs) |r| return r.lane(scratch, scratch, i, n);
        if (self.ndjson) |o| {
            var opts = o;
            opts.schema = schema.*;
            opts.whole = self.data;
            opts.source_name = self.path;
            const part = self.chunk(i, n);
            const r = try json.Reader.openMapped(scratch, scratch, part, opts);
            filemap.noteRead(part.len);
            return r.source();
        }
        const rd = try scratch.create(CsvSliceReader);
        rd.* = self.reader(i, n, schema);
        filemap.noteRead(rd.data.len);
        return rd.source();
    }

    pub fn open(arena: std.mem.Allocator, path: []const u8, dialect: Dialect, threads: usize) !*MappedCsv {
        if (splitCodec(path).codec != .none or splitArchive(path) != null) return error.NotMappable;
        const self = try arena.create(MappedCsv);
        const file = try std.fs.cwd().openFile(path, .{});
        errdefer file.close();
        const data = try filemap.whole(file);
        errdefer filemap.release(data);
        if (data.len == 0) return error.EmptyCsv;

        if (std.mem.indexOfScalar(u8, data, '\n') == null) return error.NotMappable;
        var at: usize = 0;
        var head = scanDialect(data, 0, dialect);
        while (true) {
            if (head.open) return unterminated(path, std.mem.count(u8, data[0..at], "\n") + 1);
            if (!isComment(if (at == 0) stripBom(head.line) else head.line, dialect)) break;
            if (head.next >= data.len) return error.EmptyCsv;
            at = head.next;
            head = scanDialect(data, at, dialect);
        }
        const first = if (at == 0) stripBom(head.line) else head.line;
        if (dialect.header and data[head.next - 1] != '\n') return error.EmptyCsv;
        var fields = std.array_list.Managed(types.Schema.Field).fromOwnedSlice(arena, try firstFields(arena, first, dialect));

        const body = if (dialect.header) data[head.next..] else data[at + head.line.len - first.len ..];
        const body_at = data.len - body.len;
        var sniff = try TypeSniffer.init(arena, fields.items.len, dialect.delim);
        var fed: usize = 0;
        var pos: usize = 0;
        while (pos < body.len) {
            const rec = scanDialect(body, pos, dialect);
            if (rec.open) return unterminated(path, std.mem.count(u8, data[0 .. body_at + pos], "\n") + 1);
            if (rec.line.len > 0 and !isComment(rec.line, dialect)) {
                if (fed == SAMPLE_ROWS) break;
                sniff.feed(rec.line);
                fed += 1;
            }
            pos = rec.next;
        }
        sniff.whole = pos >= body.len;
        texttype.settle(fields.items, sniff.cols, sniff.whole, dialect.all_varchar);

        self.* = .{
            .data = data,
            .body = body,
            .schema = .{ .fields = try fields.toOwnedSlice() },
            .file = file,
            .path = try arena.dupe(u8, path),
            .dialect = dialect,
        };
        const quotes = try scanQuotes(body, dialect, threads);
        self.quoted_newlines = quotes == .quoted_newlines;
        self.quote_free = quotes == .none;
        return self;
    }

    /// A reader of the i-th of `n` chunks, its failures naming this file and line. In a
    /// quote-free file it releases the pages it has read as it goes; in one with quotes,
    /// whose pages the open-time scan already mapped, releasing them cost a third of
    /// the read, so they stay.
    pub fn reader(self: *const MappedCsv, i: usize, n: usize, schema: *const types.Schema) CsvSliceReader {
        return .{ .data = self.chunk(i, n), .schema = schema, .dialect = self.dialect, .slot = self.slot, .blind = self.blind, .path = self.path, .whole = self.data, .release = self.quote_free };
    }

    /// The i-th of `n` newline-aligned chunks of the body; a line belongs to the
    /// chunk holding its first byte. May be empty.
    pub fn chunk(self: *const MappedCsv, i: usize, n: usize) []const u8 {
        const lo = self.lineStart(self.body.len * i / n);
        const hi = self.lineStart(self.body.len * (i + 1) / n);
        return self.body[lo..hi];
    }

    /// Whether the body has a quote, and then whether a quoted field holds a newline.
    /// A quote-free file costs a `memchr` over it, which releases the pages behind it as
    /// it goes, so checking it never holds all of it resident; a file with quotes is
    /// walked record by record.
    const Quotes = enum { none, quotes, quoted_newlines };

    fn scanQuotes(body: []const u8, d: Dialect, threads: usize) error{Aborted}!Quotes {
        if (!try hasQuote(body, threads)) return .none;
        return if (d.comment == null) quotedLines(false, body, d) else quotedLines(true, body, d);
    }

    /// Whether `body` holds a quote, its `scan_window`s searched by up to `threads`
    /// threads as the lanes will read it, each releasing a window's pages once past it:
    /// a file not yet in the page cache comes in from the disk as fast as parallel
    /// reads bring it, where one thread's search read it at one stream's pace before
    /// any lane started. A window found holding one stops the others at their next.
    fn hasQuote(body: []const u8, threads: usize) error{Aborted}!bool {
        var found = std.atomic.Value(bool).init(false);
        const Search = struct {
            body: []const u8,
            found: *std.atomic.Value(bool),
            fn window(c: @This(), i: usize) void {
                if (c.found.load(.monotonic)) return;
                const lo = i * scan_window;
                const hi = @min(c.body.len, lo + scan_window);
                if (std.mem.indexOfScalar(u8, c.body[lo..hi], '"') != null) return c.found.store(true, .monotonic);
                release(c.body[lo..hi]);
            }
        };
        const windows = (body.len + scan_window - 1) / scan_window;
        try par.each(threads, windows, Search{ .body = body, .found = &found }, Search.window);
        return found.load(.monotonic);
    }

    /// Whether a record of `body` holds a newline inside quotes, each comment a line of
    /// its own when `comments`; fixed per file, as the walk runs over every record
    /// before the lanes start.
    fn quotedLines(comptime comments: bool, body: []const u8, d: Dialect) Quotes {
        var pos: usize = 0;
        while (pos < body.len) {
            const rec = if (comments) scanDialect(body, pos, d) else scanRecord(body, pos, d.delim);
            if (std.mem.indexOfScalar(u8, rec.line, '\n') != null) return .quoted_newlines;
            pos = rec.next;
        }
        return .quotes;
    }

    const scan_window = 4 << 20;

    fn lineStart(self: *const MappedCsv, raw: usize) usize {
        if (raw == 0) return 0;
        if (raw >= self.body.len) return self.body.len;
        var p = raw;
        while (p < self.body.len and self.body[p] != '\n') p += 1;
        return if (p < self.body.len) p + 1 else self.body.len;
    }

    pub fn close(self: *MappedCsv) void {
        if (self.recs) |r| r.deinit();
        filemap.release(self.data);
        self.file.close();
    }
};

/// A chunk of a mapped file, read a batch at a time; with `release`, every
/// `release_every` bytes the pages already read are released, so a lane holds a few
/// MiB of its chunk resident, not all of it.
/// A blank line is no record where a row has several fields; in a one-column file it
/// is that column's NULL, as the writer spells one. `ncols` is the file's columns, not
/// the ones a projection reads (`widthOf`).
inline fn skipsBlank(line: []const u8, ncols: usize) bool {
    return line.len == 0 and ncols > 1;
}

/// The fields a row of the file has: all its columns, which a projection's `slot`
/// spans, else the `ncols` read.
inline fn widthOf(slot: ?[]const i16, ncols: usize) usize {
    return if (slot) |sl| sl.len else ncols;
}

pub const CsvSliceReader = struct {
    data: []const u8,
    pos: usize = 0,
    release: bool = false,
    released: usize = 0,
    schema: *const types.Schema,
    dialect: Dialect = .{},
    slot: ?[]const i16 = null,
    blind: bool = false,
    path: []const u8 = "",
    whole: []const u8 = "",
    /// The lines of the file before `whole`, or before `data` when it is not given.
    line_base: u64 = 0,
    /// Whether the text goes on past `data`: a record it leaves open is not read, `pos`
    /// staying where it starts.
    partial: bool = false,

    pub fn next(self: *CsvSliceReader, arena: std.mem.Allocator) !?Batch {
        if (self.pos >= self.data.len) return null;
        const ncols = self.schema.fields.len;
        const builders = try arena.alloc(column.Builder, ncols);
        for (builders, self.schema.fields) |*b, f| b.* = try column.Builder.initCapacity(arena, f.ty, BATCH_ROWS);

        const one = widthOf(self.slot, ncols) == 1;
        const rows = if (self.dialect.comment == null)
            (if (one) try self.fill(true, false, arena, builders) else try self.fill(false, false, arena, builders))
        else if (one) try self.fill(true, true, arena, builders) else try self.fill(false, true, arena, builders);
        if (rows == 0) return null;
        if (self.blind) try builders[0].appendRepeated(.null, rows);
        const cols = try arena.alloc(column.Column, ncols);
        for (builders, 0..) |*b, i| cols[i] = try b.finish();
        if (self.release and (self.pos - self.released >= release_every or self.pos >= self.data.len)) {
            release(self.data[self.released..self.pos]);
            self.released = self.pos;
        }
        return Batch{ .schema = self.schema, .columns = cols, .len = rows };
    }

    /// Up to a batch of records into `builders`, the blank-line rule of `skipsBlank` and
    /// whether comments are passed over fixed per file, as a branch per record costs
    /// the many-column hot loop.
    fn fill(self: *CsvSliceReader, comptime one_column: bool, comptime comments: bool, arena: std.mem.Allocator, builders: []column.Builder) !usize {
        var rows: usize = 0;
        while (rows < BATCH_ROWS and self.pos < self.data.len) {
            const rec = if (comments) scanDialect(self.data, self.pos, self.dialect) else scanRecord(self.data, self.pos, self.dialect.delim);
            const line = rec.line;
            if (rec.open) {
                if (self.partial) break;
                return unterminated(self.path, self.lineOf(line));
            }
            self.pos = rec.next;
            if (comments and isComment(line, self.dialect)) continue;
            if (skipsBlank(line, if (one_column) 1 else 2)) continue;
            splitInto(arena, line, builders, self.dialect, self.slot) catch |e|
                return rowFailure(e, self.path, self.lineOf(line), line, self.schema.*, self.dialect, self.slot);
            rows += 1;
        }
        return rows;
    }

    const release_every = 4 << 20;

    pub fn source(self: *CsvSliceReader) driver.Source {
        return .{ .ptr = self, .vtable = &slice_vtable };
    }

    pub fn close(_: *CsvSliceReader) void {}

    /// Counted only for an error message.
    fn lineOf(self: *const CsvSliceReader, line: []const u8) u64 {
        const base = if (self.whole.len > 0) self.whole else self.data;
        const off = @intFromPtr(line.ptr) -| @intFromPtr(base.ptr);
        return self.line_base + std.mem.count(u8, base[0..@min(off, base.len)], "\n") + 1;
    }
};

const slice_vtable = driver.sourceVTable(CsvSliceReader);

pub const SAMPLE_ROWS = 1024;

/// A CSV sample's columns, each line split on the dialect's delimiter into
/// `texttype.Column`s.
const TypeSniffer = struct {
    cols: []texttype.Column,
    delim: u8,
    whole: bool = false,

    fn init(arena: std.mem.Allocator, ncols: usize, delim: u8) !TypeSniffer {
        const cols = try arena.alloc(texttype.Column, ncols);
        for (cols) |*c| c.* = .{};
        return .{ .cols = cols, .delim = delim };
    }

    fn feed(self: *TypeSniffer, line: []const u8) void {
        var i: usize = 0;
        for (self.cols) |*c| {
            if (i > line.len) break;
            const f = takeField(line, &i, self.delim);
            c.note(f.text, f.quoted);
        }
    }

    fn resolve(self: *const TypeSniffer, j: usize) types.Type {
        return self.cols[j].resolve(self.whole);
    }
};

/// `scanRecord` under dialect `d`: a comment ends at its line's end, whatever quotes
/// it holds, a file's first after its byte order mark.
fn scanDialect(data: []const u8, start: usize, d: Dialect) struct { line: []const u8, next: usize, open: bool = false } {
    if (d.comment != null and start < data.len) {
        const from = if (start == 0) data.len - stripBom(data).len else start;
        if (isComment(data[from..], d)) {
            const nl = std.mem.indexOfScalarPos(u8, data, start, '\n') orelse return .{ .line = trimCr(data[start..]), .next = data.len };
            return .{ .line = trimCr(data[start..nl]), .next = nl + 1 };
        }
    }
    const r = scanRecord(data, start, d.delim);
    return .{ .line = r.line, .next = r.next, .open = r.open };
}

/// One record from `data[start]`, where the next begins, and whether it ends inside a
/// quote the data never closes.
pub fn scanRecord(data: []const u8, start: usize, delim: u8) struct { line: []const u8, next: usize, open: bool = false } {
    var open = false;
    var from = start;
    while (std.mem.indexOfScalarPos(u8, data, from, '\n')) |nl| {
        open = quotesOpen(data[from..nl], delim, open);
        if (!open) return .{ .line = trimCr(data[start..nl]), .next = nl + 1 };
        from = nl + 1;
    }
    return .{ .line = trimCr(data[start..]), .next = data.len, .open = quotesOpen(data[from..], delim, open) };
}

/// A record's quoting, from quote to quote, each found by SIMD: the one rule the readers,
/// the cut of a stream into blocks and the append header go by. A quote opens a field only
/// where a field starts, and inside one `""` is a quote.
pub const QuoteScan = struct {
    in_q: bool = false,
    at: usize = 0,

    /// Passes the next quote of `data`, returning where it is; null past the last, or at a
    /// closing one that ends `data` when there is `more` to come, as it may be the first of
    /// two.
    pub inline fn next(self: *QuoteScan, data: []const u8, delim: u8, more: bool) ?usize {
        const q = std.mem.indexOfScalarPos(u8, data, self.at, '"') orelse return null;
        if (!self.in_q) {
            self.in_q = q == 0 or data[q - 1] == delim or data[q - 1] == '\n';
        } else if (q + 1 < data.len and data[q + 1] == '"') {
            self.at = q + 2;
            return q;
        } else {
            if (more and q + 1 == data.len) return null;
            self.in_q = false;
        }
        self.at = q + 1;
        return q;
    }
};

/// Whether a quoted field is left open at the end of `line`, which starts inside one
/// when `in_quote` (a continuation line), so a long record is scanned once, not once
/// per line.
fn quotesOpen(line: []const u8, delim: u8, in_quote: bool) bool {
    var q = QuoteScan{ .in_q = in_quote };
    while (q.next(line, delim, false)) |_| {}
    return q.in_q;
}

/// The error for a quote opened on `line_no` that the data never closes.
fn unterminated(path: []const u8, line_no: u64) anyerror {
    return explainf(error.CsvUnterminatedQuote, "`{s}`: the quote opened on line {d} is never closed, so every line after it would read as one field", .{ path, line_no });
}

pub const Projection = struct {
    slot: []const i16,
    schema: types.Schema,
    /// `driver.narrowed`'s: no column is read, the one kept being NULLs.
    blind: bool = false,

    /// Null when every column is wanted. A query naming none (a `COUNT(*)`) keeps the
    /// first, blind, as a batch still needs a column to count.
    pub fn of(arena: std.mem.Allocator, full: types.Schema, names: []const []const u8) !?Projection {
        const slot = try arena.alloc(i16, full.fields.len);
        for (full.fields, slot) |f, *sl| sl.* = if (driver.wantsColumn(names, f.name)) 0 else -1;
        const n = try driver.narrowed(arena, full, names);
        if (n.schema.fields.len == full.fields.len and !n.blind) return null;
        var at: i16 = 0;
        for (slot) |*sl| if (sl.* == 0) {
            sl.* = at;
            at += 1;
        };
        return .{ .slot = slot, .schema = n.schema, .blind = n.blind };
    }
};

/// A row with more or fewer fields than the header is `CsvRaggedRow`: padding or
/// cutting it once loaded a shifted row without a word. A quoted field with no
/// `""` is a slice of the line. Text after a closing quote stays in the field up to
/// the delimiter: ending at the quote once silently shifted a row's values by one.
fn splitInto(arena: std.mem.Allocator, line: []const u8, builders: []column.Builder, d: Dialect, slot: ?[]const i16) !void {
    const ncols = if (slot) |sl| sl.len else builders.len;
    if (std.mem.indexOfScalar(u8, line, '"') == null) return splitPlain(arena, line, builders, d, slot, ncols);
    var i: usize = 0;
    var col: usize = 0;
    while (col < ncols) : (col += 1) {
        const dest: ?*column.Builder = if (slot) |sl| (if (sl[col] >= 0) &builders[@intCast(sl[col])] else null) else &builders[col];
        if (i < line.len and line[i] == '"') {
            const f = takeField(line, &i, d.delim);
            if (dest) |bld| try putCell(arena, bld, try f.value(arena), true, d.encoding);
        } else {
            const end = std.mem.indexOfScalarPos(u8, line, i, d.delim) orelse line.len;
            if (dest) |bld| try putCell(arena, bld, line[i..end], false, d.encoding);
            i = end + 1;
        }
        if ((i <= line.len) != (col + 1 < ncols)) return error.CsvRaggedRow;
    }
}

/// A quoteless line, its delimiters found 32 bytes at a time as a walked bitmask.
fn splitPlain(arena: std.mem.Allocator, line: []const u8, builders: []column.Builder, d: Dialect, slot: ?[]const i16, ncols: usize) !void {
    const V = 32;
    const Vec = @Vector(V, u8);
    const dv: Vec = @splat(d.delim);
    var col: usize = 0;
    var start: usize = 0;
    var i: usize = 0;
    while (i + V <= line.len) : (i += V) {
        var m: u32 = @bitCast(@as(Vec, line[i..][0..V].*) == dv);
        while (m != 0) : (m &= m - 1) {
            const p = i + @ctz(m);
            if (col + 1 == ncols) return error.CsvRaggedRow;
            try putField(arena, builders, slot, col, line[start..p], d.encoding);
            start = p + 1;
            col += 1;
        }
    }
    while (i < line.len) : (i += 1) if (line[i] == d.delim) {
        if (col + 1 == ncols) return error.CsvRaggedRow;
        try putField(arena, builders, slot, col, line[start..i], d.encoding);
        start = i + 1;
        col += 1;
    };
    if (col + 1 != ncols) return error.CsvRaggedRow;
    try putField(arena, builders, slot, col, line[start..], d.encoding);
}

/// The file, line and field behind a row `splitInto` refused, found by walking the
/// row again; only a failing read pays for it.
fn rowFailure(e: anyerror, path: []const u8, line_no: u64, line: []const u8, schema: types.Schema, d: Dialect, slot: ?[]const i16) anyerror {
    const ncols = if (slot) |sl| sl.len else schema.fields.len;
    var where_buf: [std.fs.max_path_bytes + 32]u8 = undefined;
    const where = (if (path.len > 0)
        std.fmt.bufPrint(&where_buf, "`{s}` line {d}", .{ path, line_no })
    else
        std.fmt.bufPrint(&where_buf, "line {d}", .{line_no})) catch "a row";
    var i: usize = 0;
    var n: usize = 0;
    while (i <= line.len) : (n += 1) {
        const raw = takeField(line, &i, d.delim).text;
        if ((e != error.TextTypeMismatch and e != error.InvalidUtf8) or n >= ncols) continue;
        const f = if (slot) |sl| (if (sl[n] >= 0) schema.fields[@intCast(sl[n])] else continue) else schema.fields[n];
        if (charset.badUtf8(raw)) |bad| return notUtf8(where, f.name, bad);
        if (e != error.TextTypeMismatch or texttype.cellParses(f.ty.kind, raw)) continue;
        const want: []const u8 = switch (f.ty.kind) {
            .int => "an INT",
            .float => if (cell.floatLoses(raw)) "a number a FLOAT keeps every digit of" else "a FLOAT",
            .date => "a DATE",
            else => @tagName(f.ty.kind),
        };
        return explainf(e, "{s}, column `{s}`: '{s}' is not {s}, the type sniffed from the first {d} rows — read the file WITH (all_varchar = true), which takes every column as its text, and CAST the columns that need a type", .{ where, f.name, clip(raw), want, SAMPLE_ROWS });
    }
    if (e == error.CsvRaggedRow)
        return explainf(e, "{s} has {d} fields, the header {d} — a row must have one field per column", .{ where, n, ncols });
    if (e == error.InvalidUtf8) {
        const bad = charset.badUtf8(line) orelse charset.BadByte{ .offset = 0, .byte = 0 };
        return explainf(e, "{s}: not valid UTF-8 (byte 0x{x:0>2} at offset {d} of the line); read it WITH (encoding = 'latin1') or 'cp1252' if it is not UTF-8", .{ where, bad.byte, bad.offset });
    }
    return e;
}

/// A data cell that is not UTF-8, named by file, line and column: it is refused,
/// never repaired, as DuckDB's reader refuses it, so a value is never altered.
fn notUtf8(where: []const u8, col: []const u8, bad: charset.BadByte) anyerror {
    return explainf(error.InvalidUtf8, "{s}, column `{s}`: not valid UTF-8 (byte 0x{x:0>2} at offset {d}); read it WITH (encoding = 'latin1') or 'cp1252' if it is not UTF-8", .{ where, clip(col), bad.byte, bad.offset });
}

/// One field of a record as written: `text`, between its quotes when `quoted`, each
/// `""` in it still doubled when `escaped`, and `tail`, any text after the closing
/// quote, which stays in the field.
const Field = struct {
    text: []const u8,
    quoted: bool = false,
    escaped: bool = false,
    tail: []const u8 = "",

    /// The field's value: `""` as one quote and the tail appended, a slice of the
    /// line unless it has to be rebuilt on `arena`.
    fn value(f: Field, arena: std.mem.Allocator) ![]const u8 {
        if (!f.escaped and f.tail.len == 0) return f.text;
        var buf = try std.array_list.Managed(u8).initCapacity(arena, f.text.len + f.tail.len);
        var rest = f.text;
        while (f.escaped) {
            const q = std.mem.indexOfScalar(u8, rest, '"') orelse break;
            buf.appendSliceAssumeCapacity(rest[0 .. q + 1]);
            rest = rest[@min(q + 2, rest.len)..];
        }
        buf.appendSliceAssumeCapacity(rest);
        buf.appendSliceAssumeCapacity(f.tail);
        return buf.items;
    }
};

/// The field at `line[i.*]`, moving `i` past its delimiter, so `i` passes `line.len`
/// once the last field is taken; a quote left open runs to the end of the line.
/// The bytes of each field of `record` (one record, its line ending cut) as written,
/// quotes and all, split as the reader splits it; the encodings CSV reads keep the
/// delimiter and the quote as their ASCII bytes, so a split on those bytes is exact.
pub fn rawFields(arena: std.mem.Allocator, record: []const u8, delim: u8) ![]const []const u8 {
    var out = std.array_list.Managed([]const u8).init(arena);
    var i: usize = 0;
    while (i <= record.len) {
        const start = i;
        _ = takeField(record, &i, delim);
        try out.append(record[start..@min(i - 1, record.len)]);
    }
    return out.items;
}

fn takeField(line: []const u8, i: *usize, delim: u8) Field {
    const start = i.*;
    if (start >= line.len or line[start] != '"') {
        const end = std.mem.indexOfScalarPos(u8, line, @min(start, line.len), delim) orelse line.len;
        i.* = end + 1;
        return .{ .text = line[@min(start, line.len)..end] };
    }
    var j = start + 1;
    var escaped = false;
    const hi = while (std.mem.indexOfScalarPos(u8, line, j, '"')) |q| {
        if (q + 1 < line.len and line[q + 1] == '"') {
            escaped = true;
            j = q + 2;
            continue;
        }
        break q;
    } else line.len;
    const after = @min(hi + 1, line.len);
    const end = std.mem.indexOfScalarPos(u8, line, after, delim) orelse line.len;
    i.* = end + 1;
    return .{ .text = line[start + 1 .. hi], .quoted = true, .escaped = escaped, .tail = line[after..end] };
}

inline fn putField(arena: std.mem.Allocator, builders: []column.Builder, slot: ?[]const i16, col: usize, raw: []const u8, enc: Encoding) !void {
    if (slot) |sl| {
        if (sl[col] < 0) return;
        return putCell(arena, &builders[@intCast(sl[col])], raw, false, enc);
    }
    return putCell(arena, &builders[col], raw, false, enc);
}

inline fn putCell(arena: std.mem.Allocator, b: *column.Builder, raw: []const u8, quoted: bool, enc: Encoding) !void {
    if (enc != .utf8) return texttype.appendCell(b, try decodeField(arena, enc, raw), quoted);
    if (b.ty.kind == .string and !utf8.valid(raw)) return error.InvalidUtf8;
    return texttype.appendCell(b, raw, quoted);
}

const source_vtable = driver.sourceVTable(CsvReader);

/// The hidden columns a `Spans` read adds: where a row's record starts in the decoded
/// stream, and the byte past its end, its line ending included.
pub const span_start = "\x00span_start";
pub const span_end = "\x00span_end";

/// One CSV file read serially, each row with its record's span as two last columns,
/// for a rewrite that copies the bytes around the records it changes as they stand.
pub const Spans = struct {
    reader: *CsvReader,
    schema: types.Schema,

    pub fn open(arena: std.mem.Allocator, reader: *CsvReader) !*Spans {
        const n = reader.schema.fields.len;
        const fields = try arena.alloc(types.Schema.Field, n + 2);
        @memcpy(fields[0..n], reader.schema.fields);
        fields[n] = .{ .name = span_start, .ty = types.Type.init(.int) };
        fields[n + 1] = .{ .name = span_end, .ty = types.Type.init(.int) };
        const self = try arena.create(Spans);
        self.* = .{ .reader = reader, .schema = .{ .fields = fields } };
        return self;
    }

    pub fn next(self: *Spans, arena: std.mem.Allocator) !?Batch {
        var sp = [2]column.Builder{ try column.Builder.initCapacity(arena, types.Type.init(.int), BATCH_ROWS), try column.Builder.initCapacity(arena, types.Type.init(.int), BATCH_ROWS) };
        const b = (try self.reader.nextInto(arena, &sp)) orelse return null;
        const cols = try arena.alloc(column.Column, b.columns.len + 2);
        @memcpy(cols[0..b.columns.len], b.columns);
        cols[b.columns.len] = try sp[0].finish();
        cols[b.columns.len + 1] = try sp[1].finish();
        return .{ .schema = &self.schema, .columns = cols, .len = b.len };
    }

    pub fn close(self: *Spans) void {
        self.reader.close();
    }

    pub fn source(self: *Spans) driver.Source {
        return .{ .ptr = self, .vtable = &spans_vtable };
    }
};

const spans_vtable = driver.sourceVTable(Spans);

/// Rows of `batch` as CSV text under `delim`, each ending in `\n`, as the sink
/// renders them.
pub fn renderRows(w: *std.Io.Writer, batch: Batch, delim: u8) !void {
    if (scalarCanNeedQuote(delim)) return renderCells(w, batch, CsvText(true){ .delim = delim });
    return renderCells(w, batch, CsvText(false){ .delim = delim });
}

pub const CsvWriter = struct {
    out: *Output,
    dialect: Dialect = .{},
    /// Under an INSERT, the file's columns in its order, each the rows' column of that
    /// name or null (written empty); `file` their schema.
    order: ?[]const ?usize = null,
    file: types.Schema = .{ .fields = &.{} },

    /// `.append` resumes at the file's end and writes the header only to an empty file,
    /// so a second header never lands among the rows; a file with rows must already
    /// have this header, and one missing its last newline gets it first, or the first
    /// new row would join the last old one. Objects, SFTP and SMB are written whole
    /// (through a `.part`), so they cannot append; a local file is written whole too
    /// unless appended to.
    pub fn open(arena: std.mem.Allocator, path: []const u8, schema: types.Schema, mode: driver.FileMode, dialect: Dialect) !*CsvWriter {
        const self = try arena.create(CsvWriter);
        self.* = .{ .out = try Output.open(arena, path, "text/csv", mode), .dialect = dialect };
        errdefer self.out.abort();
        var header = true;
        var newline = false;
        if (mode == .append and self.out.end > 0) {
            if (try self.out.lastByte(arena, path)) |last| {
                header = false;
                newline = last != '\n';
                try checkAppendHeader(arena, path, try appendHeader(arena, path, self.out.localFile().?, splitCodec(path).codec, dialect.delim), schema, dialect);
            }
        }
        try self.out.compress(path);
        if (newline) try self.out.writer().writeByte('\n');
        if (header) try self.headerOut(arena, schema);
        return self;
    }

    fn writeHeader(w: *std.Io.Writer, schema: types.Schema, dialect: Dialect) !void {
        for (schema.fields, 0..) |f, i| {
            if (i > 0) try w.writeByte(dialect.delim);
            try writeHeaderField(w, f.name, dialect.delim);
        }
        try w.writeByte('\n');
    }

    /// The header record of the file an append extends, read from its start; a `.gz`
    /// is read through its decoder. A quote opens a field only at its start, as the
    /// reader decides; a line past the read buffer is gathered and a header past
    /// `MAX_RECORD` is refused, as the reader's limits are.
    fn appendHeader(arena: std.mem.Allocator, path: []const u8, file: std.fs.File, codec: Codec, delim: u8) ![]const u8 {
        const buf = try arena.alloc(u8, LINE_BUF);
        var fr = file.reader(buf);
        var gz: Gunzip = undefined;
        var r: *std.Io.Reader = &fr.interface;
        if (codec == .gzip) {
            gz.init(r, try arena.alloc(u8, codecBuffer(.gzip)), try arena.alloc(u8, LINE_BUF));
            r = &gz.interface;
        }
        var head = std.array_list.Managed(u8).init(arena);
        var in_q = false;
        while (true) {
            const line = (try appendLine(r, &head, path, in_q)) orelse {
                if (in_q) return explainf(error.CsvUnterminatedQuote, "`{s}`: the header's quote is never closed", .{path});
                return head.items;
            };
            in_q = quotesOpen(line, delim, in_q);
            if (!in_q) return head.items;
        }
    }

    /// One more physical line of the header appended to `head` after a `\n` when it
    /// continues a record, gathered past the read buffer as the reader's `takeLong`
    /// does; null at the end of the stream.
    fn appendLine(r: *std.Io.Reader, head: *std.array_list.Managed(u8), path: []const u8, in_q: bool) !?[]const u8 {
        const mark = head.items.len;
        if (mark > 0) try head.append('\n');
        const start = head.items.len;
        while (true) {
            const part = r.takeDelimiter('\n') catch |e| switch (e) {
                error.StreamTooLong => {
                    const held = r.buffered();
                    if (head.items.len + held.len >= MAX_RECORD) return headerTooLong(path, in_q);
                    try head.appendSlice(held);
                    r.toss(held.len);
                    continue;
                },
                else => |x| return x,
            };
            if (part) |p| {
                if (head.items.len + p.len >= MAX_RECORD) return headerTooLong(path, in_q);
                try head.appendSlice(p);
            } else if (head.items.len == start) {
                head.shrinkRetainingCapacity(mark);
                return null;
            }
            return head.items[start..];
        }
    }

    fn headerTooLong(path: []const u8, in_q: bool) anyerror {
        if (in_q) return explainf(error.CsvRecordTooLong, "`{s}`: the header runs past {d} MiB without closing its quote — is a quote left open?", .{ path, MAX_RECORD >> 20 });
        return explainf(error.CsvRecordTooLong, "`{s}`: the header line is longer than {d} MiB — is it a CSV?", .{ path, MAX_RECORD >> 20 });
    }

    fn checkAppendHeader(arena: std.mem.Allocator, path: []const u8, line: []const u8, schema: types.Schema, d: Dialect) !void {
        const have_line = trimCr(stripBom(line));
        const have = try headerFields(arena, have_line, d);
        const same = have.len == schema.fields.len and for (have, schema.fields) |h, f| {
            if (!std.mem.eql(u8, h.name, f.name)) break false;
        } else true;
        if (same) return;
        var want = std.array_list.Managed(u8).init(arena);
        for (schema.fields, 0..) |f, i| {
            if (i > 0) try want.append(d.delim);
            try want.appendSlice(f.name);
        }
        return explainf(error.AppendHeaderMismatch, "`{s}` has the header `{s}`, but this APPEND writes `{s}` — appended rows must have the file's columns, in its order", .{ path, clip(have_line), clip(want.items) });
    }

    pub fn openStdout(arena: std.mem.Allocator, schema: types.Schema, dialect: Dialect) !*CsvWriter {
        return openBorrowed(arena, std.fs.File.stdout(), schema, dialect);
    }

    /// Writes to a file someone else owns (`Output.openBorrowed`).
    pub fn openBorrowed(arena: std.mem.Allocator, file: std.fs.File, schema: types.Schema, dialect: Dialect) !*CsvWriter {
        const self = try arena.create(CsvWriter);
        self.* = .{ .out = try Output.openBorrowed(arena, file), .dialect = dialect };
        try writeHeader(self.out.writer(), schema, dialect);
        return self;
    }

    pub fn writeBatch(self: *CsvWriter, arena: std.mem.Allocator, batch: Batch) !void {
        if (self.order != null or self.dialect.encoding != .utf8) return self.writeRendered(try self.renderBatch(arena, batch));
        self.renderRows(self.out.writer(), batch) catch |e| return self.out.specific(e);
    }

    /// Split from `writeBatch` so a parallel lane renders into its own buffer and holds
    /// the shared sink's lock only for the append (`driver.Sink.VTable.renderBatch`).
    fn renderRows(self: *CsvWriter, w: *std.Io.Writer, batch: Batch) !void {
        const d = self.dialect.delim;
        const crlf = self.dialect.crlf;
        if (scalarCanNeedQuote(d)) return renderCells(w, batch, CsvText(true){ .delim = d, .crlf = crlf });
        return renderCells(w, batch, CsvText(false){ .delim = d, .crlf = crlf });
    }

    pub fn renderBatch(self: *CsvWriter, arena: std.mem.Allocator, batch: Batch) ![]const u8 {
        var aw = std.Io.Writer.Allocating.init(arena);
        try aw.ensureUnusedCapacity(batch.len * 64 + 64);
        const b = if (self.order) |o| try self.reordered(arena, batch, o) else batch;
        self.renderRows(&aw.writer, b) catch |e| return self.out.specific(e);
        if (self.dialect.encoding == .utf8) return aw.writer.buffered();
        return encodeField(arena, self.dialect.encoding, aw.writer.buffered()) catch |e| switch (e) {
            error.Unencodable => explainf(e, "a row holds a character {s} cannot hold", .{@tagName(self.dialect.encoding)}),
            else => e,
        };
    }

    /// `batch` laid out as the file's columns: each the rows' column of its name, or
    /// an empty one.
    fn reordered(self: *CsvWriter, arena: std.mem.Allocator, batch: Batch, order: []const ?usize) !Batch {
        const cols = try arena.alloc(column.Column, order.len);
        for (cols, order) |*c, o| c.* = if (o) |i| batch.columns[i] else blk: {
            var bd = try column.Builder.initCapacity(arena, types.Type.init(.string).asNullable(), batch.len);
            for (0..batch.len) |_| try bd.append(.null);
            break :blk try bd.finish();
        };
        return .{ .schema = &self.file, .columns = cols, .len = batch.len };
    }

    /// An INSERT into the existing CSV `path`: the rows' columns matched to its header
    /// by name, one it lacks refused and one the rows lack written empty, each row
    /// ending as the file's lines do (`\r\n` or `\n`) and in `dialect`'s encoding. A
    /// local file is appended to in place; a remote one, which is written whole, is
    /// copied into its new upload first. A file whose last byte is no line ending is
    /// refused: its last line may be one a failed write cut short.
    pub fn openInsert(arena: std.mem.Allocator, path: []const u8, schema: types.Schema, dialect_in: Dialect) !*CsvWriter {
        var dialect = dialect_in;
        const remote = stream.isUrl(path);
        const out = try Output.open(arena, path, "text/csv", if (remote) .truncate else .append);
        errdefer out.abort();
        var head: []const u8 = "";
        var last: ?u8 = null;
        if (remote) {
            try out.compress(path);
            const in = try Stream.open(arena, path);
            defer in.close();
            const r = in.reader;
            var first = true;
            var hb = std.array_list.Managed(u8).init(arena);
            while (true) {
                const chunk = r.peekGreedy(1) catch |e| switch (e) {
                    error.EndOfStream => break,
                    else => |x| return x,
                };
                if (first) {
                    const nl = std.mem.indexOfScalar(u8, chunk, '\n');
                    try hb.appendSlice(chunk[0 .. nl orelse chunk.len]);
                    if (nl != null) first = false;
                }
                try out.writer().writeAll(chunk);
                last = chunk[chunk.len - 1];
                r.toss(chunk.len);
            }
            head = hb.items;
        } else if (out.end > 0) {
            last = try out.lastByte(arena, path);
            head = try appendHeader(arena, path, out.localFile().?, splitCodec(path).codec, dialect.delim);
            try out.compress(path);
        } else try out.compress(path);
        const self = try arena.create(CsvWriter);
        self.* = .{ .out = out, .dialect = dialect };
        if (last == null) {
            try self.headerOut(arena, schema);
            return self;
        }
        if (last.? != '\n' and last.? != '\r')
            return explainf(error.CsvTornTail, "`{s}` does not end in a line break, so its last line may be one a failed write cut short; check it, and if it is whole add the line break and run again", .{path});
        dialect.crlf = head.len > 0 and head[head.len - 1] == '\r';
        self.dialect = dialect;
        const have = try headerFields(arena, trimCr(stripBom(head)), dialect);
        const order = try arena.alloc(?usize, have.len);
        for (order, have) |*o, h| o.* = for (schema.fields, 0..) |f, i| {
            if (std.mem.eql(u8, f.name, h.name)) break i;
        } else null;
        for (schema.fields) |f| if (for (have) |h| {
            if (std.mem.eql(u8, f.name, h.name)) break false;
        } else true)
            return explainf(error.AppendHeaderMismatch, "`{s}` has no column `{s}`; an INSERT writes only the file's columns, `{s}`", .{ path, f.name, clip(trimCr(stripBom(head))) });
        self.order = order;
        self.file = .{ .fields = have };
        return self;
    }

    /// The header of `schema` in the writer's dialect and encoding.
    fn headerOut(self: *CsvWriter, arena: std.mem.Allocator, schema: types.Schema) !void {
        var aw = std.Io.Writer.Allocating.init(arena);
        for (schema.fields, 0..) |f, i| {
            if (i > 0) try aw.writer.writeByte(self.dialect.delim);
            try writeHeaderField(&aw.writer, f.name, self.dialect.delim);
        }
        try aw.writer.writeAll(if (self.dialect.crlf) "\r\n" else "\n");
        try self.out.writer().writeAll(try encodeField(arena, self.dialect.encoding, aw.written()));
    }

    pub fn writeRendered(self: *CsvWriter, bytes: []const u8) !void {
        self.out.writer().writeAll(bytes) catch |e| return self.out.specific(e);
    }

    pub fn bytesWritten(self: *CsvWriter) ?u64 {
        return self.out.bytesWritten();
    }

    pub fn measure(self: *CsvWriter, arena: std.mem.Allocator, batch: Batch) !u64 {
        if (self.order != null or self.dialect.encoding != .utf8) return (try self.renderBatch(arena, batch)).len;
        var buf: [4096]u8 = undefined;
        var d = std.Io.Writer.Discarding.init(&buf);
        try self.renderRows(&d.writer, batch);
        return d.fullCount();
    }

    pub fn close(self: *CsvWriter) !void {
        return self.out.finish();
    }

    pub fn abort(self: *CsvWriter) void {
        self.out.abort();
    }

    pub fn sink(self: *CsvWriter) driver.Sink {
        return .{ .ptr = self, .vtable = &sink_vtable };
    }
};

const sink_vtable = driver.sinkVTable(CsvWriter);

/// Numbers and timestamps render with only digits and `+-.:eE `, so under an
/// ordinary delimiter they skip the quote scan; a `.` or `-` delimiter cannot.
fn renderCells(w: *std.Io.Writer, batch: Batch, p: anytype) !void {
    for (0..batch.len) |r| {
        for (batch.columns, 0..) |*col, i| {
            if (i > 0) try w.writeByte(p.delim);
            try celltext.write(w, col, r, p);
        }
        try w.writeAll(if (p.crlf) "\r\n" else "\n");
    }
}

/// The `celltext.write` policy for CSV: null is empty and a field is quoted as
/// `writeField` decides; with a delimiter a number, date or boolean can hold,
/// every field's text goes through that decision.
fn CsvText(comptime quote_scalars: bool) type {
    return struct {
        delim: u8,
        crlf: bool = false,

        pub const null_text = "";
        pub const bool_true = "true";
        pub const bool_false = "false";
        pub const escape_scalars = quote_scalars;

        pub fn string(self: @This(), w: *std.Io.Writer, s: []const u8) !void {
            return writeField(w, s, self.delim);
        }

        /// Base64, as JSON, XML and Excel write it and `CAST(… AS BYTES)` reads it
        /// back, never the raw bytes, which may hold a NUL, a quote or a line break;
        /// quoted when empty, so it is not NULL, or under a delimiter its alphabet holds.
        pub fn bytes(self: @This(), w: *std.Io.Writer, s: []const u8) !void {
            const q = s.len == 0 or std.ascii.isAlphanumeric(self.delim) or self.delim == '+' or self.delim == '/' or self.delim == '=';
            if (q) try w.writeByte('"');
            try std.base64.standard.Encoder.encodeWriter(w, s);
            if (q) try w.writeByte('"');
        }
    };
}

fn scalarCanNeedQuote(delim: u8) bool {
    return switch (delim) {
        '0'...'9', '+', '-', '.', ':', 'e', 'E', ' ', '"', '\n', '\r' => true,
        else => false,
    };
}

pub fn writeField(w: anytype, s: []const u8, delim: u8) !void {
    return writeQuotedIf(w, s, needsQuote(s, delim, false));
}

/// A header name with a leading or trailing space or tab is quoted too, so an append
/// reads the name back exactly.
fn writeHeaderField(w: anytype, s: []const u8, delim: u8) !void {
    return writeQuotedIf(w, s, needsQuote(s, delim, true));
}

fn writeQuotedIf(w: anytype, s: []const u8, quote: bool) !void {
    if (quote) {
        try w.writeByte('"');
        for (s) |c| {
            if (c == '"') try w.writeByte('"');
            try w.writeByte(c);
        }
        try w.writeByte('"');
    } else {
        try w.writeAll(s);
    }
}

/// An empty string is quoted, since unquoted empty is how the reader spells null;
/// emitting it bare once turned `""` into NULL on the next read. A leading or
/// trailing space or tab is quoted too, as the header reader trims a bare name.
fn needsQuote(s: []const u8, delim: u8, edges: bool) bool {
    if (s.len == 0) return true;
    if (edges and (s[0] == ' ' or s[0] == '\t' or s[s.len - 1] == ' ' or s[s.len - 1] == '\t')) return true;
    for (s) |c| {
        if (c == delim or c == '"' or c == '\n' or c == '\r') return true;
    }
    return false;
}

test "CsvReader streams a CSV over http" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{http_fake.FakeServer.reply("200 OK", "", "id,name\n1,alpha\n2,beta\n")});
    defer srv.stop();
    const r = try CsvReader.open(a, try srv.url(a, "/data.csv"), .{});
    defer r.close();
    try std.testing.expectEqual(@as(usize, 2), r.schema.fields.len);
    try std.testing.expectEqualStrings("id", r.schema.fields[0].name);
    try std.testing.expectEqualStrings("name", r.schema.fields[1].name);

    const b = (try r.next(a)).?;
    try std.testing.expectEqual(@as(usize, 2), b.len);
    try std.testing.expectEqual(@as(i64, 1), b.columns[0].getValue(0).int);
    try std.testing.expectEqualStrings("alpha", b.columns[1].getValue(0).string);
    try std.testing.expectEqualStrings("beta", b.columns[1].getValue(1).string);
    try std.testing.expect((try r.next(a)) == null);
}

test "CsvReader reads a list of http CSVs, each decoded per its Content-Encoding" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const gz = http_fake.FakeServer.reply("200 OK", "content-encoding: gzip\r\n", fx_gz);
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{ gz, gz });
    defer srv.stop();
    const urls = [_][]const u8{ try srv.url(a, "/a.csv"), try srv.url(a, "/b.csv") };
    const r = try CsvReader.openList(a, &urls, .{});
    defer r.close();
    var rows: usize = 0;
    while (try r.next(a)) |b| rows += b.len;
    try std.testing.expectEqual(@as(usize, 6), rows);
}

test "CsvReader fails at once on a 4xx" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{http_fake.FakeServer.reply("404 Not Found", "", "nope")});
    defer srv.stop();
    try std.testing.expectError(error.HttpNotFound, CsvReader.open(a, try srv.url(a, "/missing.csv"), .{}));
    try std.testing.expectEqual(@as(usize, 1), srv.requests());
}

test "CsvReader retries a 503, a reset and a 502 before the 200" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const reply = http_fake.FakeServer.reply;
    var srv: http_fake.FakeServer = undefined;
    try srv.start(&.{
        reply("503 Service Unavailable", "", ""),
        null,
        reply("502 Bad Gateway", "", ""),
        reply("200 OK", "", "id,name\n1,a\n2,b\n"),
    });
    defer srv.stop();
    const r = try CsvReader.open(a, try srv.url(a, "/data.csv"), .{});
    defer r.close();
    var rows: usize = 0;
    while (try r.next(a)) |b| rows += b.len;
    try std.testing.expectEqual(@as(usize, 2), rows);
    try std.testing.expectEqual(@as(usize, 4), srv.requests());
}

pub fn parseSlice(a: std.mem.Allocator, schema: *const types.Schema, data: []const u8) !Batch {
    var r = CsvSliceReader{ .data = data, .schema = schema };
    return (try r.next(a)).?;
}

fn stringSchema(a: std.mem.Allocator, names: []const []const u8) !types.Schema {
    const fields = try a.alloc(types.Schema.Field, names.len);
    for (names, 0..) |n, i| fields[i] = .{ .name = n, .ty = types.Type.init(.string).asNullable() };
    return .{ .fields = fields };
}

test "csv parsing: quoted fields, escaped quotes, empty fields" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = try stringSchema(a, &.{ "a", "b", "c" });

    const b = try parseSlice(a, &schema, "\"x,y\",\"say \"\"hi\"\"\",\n1,2,3\n");
    try std.testing.expectEqual(@as(usize, 2), b.len);
    try std.testing.expectEqualStrings("x,y", b.columns[0].getValue(0).string);
    try std.testing.expectEqualStrings("say \"hi\"", b.columns[1].getValue(0).string);
    try std.testing.expect(b.columns[2].getValue(0).isNull());
    try std.testing.expectEqualStrings("3", b.columns[2].getValue(1).string);
}

test "csv parsing: CRLF endings, blank lines, and a ragged row is an error naming its line" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = try stringSchema(a, &.{ "a", "b", "c" });

    const b = try parseSlice(a, &schema, "1,2,3\r\n\r\n4,5,\r\n6,7,8\n");
    try std.testing.expectEqual(@as(usize, 3), b.len);
    try std.testing.expectEqualStrings("3", b.columns[2].getValue(0).string);
    try std.testing.expect(b.columns[2].getValue(1).isNull());
    try std.testing.expectEqualStrings("8", b.columns[2].getValue(2).string);

    try std.testing.expectError(error.CsvRaggedRow, parseSlice(a, &schema, "1,2,3\n4,5\n"));
    try std.testing.expectEqualStrings("line 2 has 2 fields, the header 3 — a row must have one field per column", eval.takeFailure(error.CsvRaggedRow).?);
    try std.testing.expectError(error.CsvRaggedRow, parseSlice(a, &schema, "1,2,3,4\n"));
    try std.testing.expectError(error.CsvRaggedRow, parseSlice(a, &schema, "1,\"2,x\",3,\n"));
    try std.testing.expectError(error.CsvRaggedRow, parseSlice(a, &schema, "1,\"2\"\n"));
}

test "csv parsing: leading/trailing empty fields and last line without newline" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = try stringSchema(a, &.{ "a", "b", "c" });

    const b = try parseSlice(a, &schema, ",mid,\nx,y,z");
    try std.testing.expectEqual(@as(usize, 2), b.len);
    try std.testing.expect(b.columns[0].getValue(0).isNull());
    try std.testing.expectEqualStrings("mid", b.columns[1].getValue(0).string);
    try std.testing.expect(b.columns[2].getValue(0).isNull());
    try std.testing.expectEqualStrings("z", b.columns[2].getValue(1).string);
}

test "writeField quotes exactly the fields that need it, doubling quotes" {
    var buf = std.array_list.Managed(u8).init(std.testing.allocator);
    defer buf.deinit();
    try writeField(buf.writer(), "plain", ',');
    try buf.append('|');
    try writeField(buf.writer(), "a,b", ',');
    try buf.append('|');
    try writeField(buf.writer(), "say \"hi\"", ',');
    try buf.append('|');
    try writeField(buf.writer(), "line\nbreak", ',');
    try buf.append('|');
    try writeField(buf.writer(), "", ',');
    try buf.append('|');
    try writeField(buf.writer(), " lead", ',');
    try buf.append('|');
    try writeField(buf.writer(), "trail\t", ',');
    try buf.append('|');
    try writeField(buf.writer(), "in side", ',');
    try std.testing.expectEqualStrings("plain|\"a,b\"|\"say \"\"hi\"\"\"|\"line\nbreak\"|\"\"| lead|trail\t|in side", buf.items);
}

test "quoted values and an empty string survive a write/read round-trip, the empty string distinct from null" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const schema = try stringSchema(a, &.{ "a", "b" });

    var line = std.array_list.Managed(u8).init(a);
    try writeField(line.writer(), "", ',');
    try line.append(',');
    try line.append('\n');
    try writeField(line.writer(), "O'Neil, \"Jr\"", ',');
    try line.append(',');
    try writeField(line.writer(), "plain", ',');
    try line.append('\n');
    const b = try parseSlice(a, &schema, line.items);
    try std.testing.expectEqual(@as(usize, 2), b.len);
    try std.testing.expect(!b.columns[0].getValue(0).isNull());
    try std.testing.expectEqualStrings("", b.columns[0].getValue(0).string);
    try std.testing.expect(b.columns[1].getValue(0).isNull());
    try std.testing.expectEqualStrings("O'Neil, \"Jr\"", b.columns[0].getValue(1).string);
    try std.testing.expectEqualStrings("plain", b.columns[1].getValue(1).string);
}

test "TypeSniffer: int/float promotion, leading zeros and quoted cells force string, empties only mark nulls" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var s = try TypeSniffer.init(ar.allocator(), 7, ',');
    s.feed("1,1.5,abc,007,\"9\",,5");
    s.feed("-2,2,x,12,3,,");
    s.feed("3,2,y,1,4,,6");
    try std.testing.expectEqual(types.TypeKind.int, s.resolve(0).kind);
    try std.testing.expectEqual(types.TypeKind.float, s.resolve(1).kind);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(2).kind);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(3).kind);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(4).kind);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(5).kind);
    try std.testing.expectEqual(types.TypeKind.int, s.resolve(6).kind);
}

test "TypeSniffer: a column with no value is of unknown type only when the sample read the whole file" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var s = try TypeSniffer.init(ar.allocator(), 2, ',');
    s.feed("1,");
    try std.testing.expect(!s.resolve(1).unknown);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(1).kind);
    s.whole = true;
    try std.testing.expect(s.resolve(1).unknown);
    try std.testing.expect(!s.resolve(0).unknown);
}

test "TypeSniffer: a text column keeps its sampled numbers' most decimal places for SUM" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var s = try TypeSniffer.init(ar.allocator(), 3, ',');
    s.feed("\"1.5\",\"7\",\"1e3\"");
    s.feed("\"-2.125\",\"007\",\"a.b\"");
    try std.testing.expectEqual(@as(u8, 3), s.resolve(0).scale);
    try std.testing.expectEqual(@as(u8, 0), s.resolve(1).scale);
    try std.testing.expectEqual(@as(u8, 0), s.resolve(2).scale);
}

test "TypeSniffer: cells split on the dialect's delimiter, not always a comma" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var s = try TypeSniffer.init(ar.allocator(), 4, ';');
    s.feed("2026-07-01;1140469.50;1;1,5");
    s.feed("2026-07-02;0.00;12;2,25");
    try std.testing.expectEqual(types.TypeKind.date, s.resolve(0).kind);
    try std.testing.expectEqual(types.TypeKind.float, s.resolve(1).kind);
    try std.testing.expectEqual(types.TypeKind.int, s.resolve(2).kind);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(3).kind);
}

test "TypeSniffer: text after a closing quote stays in its field, as the loader keeps it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var s = try TypeSniffer.init(ar.allocator(), 3, ',');
    s.feed("\"x\"y,1,z");
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(0).kind);
    try std.testing.expectEqual(types.TypeKind.int, s.resolve(1).kind);
    try std.testing.expectEqual(types.TypeKind.string, s.resolve(2).kind);
}

test "serial and mapped readers infer the same schema; mismatch past the sample errors" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var data = std.array_list.Managed(u8).init(a);
    try data.appendSlice("id,name\n");
    for (0..SAMPLE_ROWS + 10) |i| try data.writer().print("{d},n{d}\n", .{ i + 1, i + 1 });
    try tmp.dir.writeFile(.{ .sub_path = "ok.csv", .data = data.items });
    try data.appendSlice("oops,tail\n");
    try tmp.dir.writeFile(.{ .sub_path = "bad.csv", .data = data.items });
    const base = try tmp.dir.realpathAlloc(a, ".");

    const ok_path = try std.fs.path.join(a, &.{ base, "ok.csv" });
    const r = try CsvReader.open(a, ok_path, .{});
    defer r.close();
    const m = try MappedCsv.open(a, ok_path, .{}, 4);
    defer m.close();
    try std.testing.expectEqual(types.TypeKind.int, r.schema.fields[0].ty.kind);
    try std.testing.expectEqual(types.TypeKind.int, m.schema.fields[0].ty.kind);
    try std.testing.expectEqual(types.TypeKind.string, r.schema.fields[1].ty.kind);
    try std.testing.expectEqual(types.TypeKind.string, m.schema.fields[1].ty.kind);

    const bad_path = try std.fs.path.join(a, &.{ base, "bad.csv" });
    const rb = try CsvReader.open(a, bad_path, .{});
    defer rb.close();
    var err: ?anyerror = null;
    while (rb.next(a) catch |e| blk: {
        err = e;
        break :blk null;
    }) |_| {}
    try std.testing.expectEqual(@as(?anyerror, error.TextTypeMismatch), err);
    const why = eval.takeFailure(error.TextTypeMismatch).?;
    try std.testing.expect(std.mem.indexOf(u8, why, "bad.csv` line 1036, column `id`: 'oops' is not an INT, the type sniffed from the first 1024 rows") != null);
    try std.testing.expect(std.mem.endsWith(u8, why, "read the file WITH (all_varchar = true), which takes every column as its text, and CAST the columns that need a type"));

    const mb = try MappedCsv.open(a, bad_path, .{}, 4);
    defer mb.close();
    var sr = mb.reader(0, 1, &mb.schema);
    err = null;
    while (sr.next(a) catch |e| blk: {
        err = e;
        break :blk null;
    }) |_| {}
    try std.testing.expectEqual(@as(?anyerror, error.TextTypeMismatch), err);
    try std.testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.TextTypeMismatch).?, "bad.csv` line 1036, column `id`: 'oops' is not an INT, the type sniffed from the first 1024 rows") != null);
}

test "serial and mapped readers agree whether the sample read the whole file" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ base, "e.csv" });

    for ([_]usize{ SAMPLE_ROWS - 1, SAMPLE_ROWS, SAMPLE_ROWS + 1 }) |rows| {
        for ([_][]const u8{ "", "\n", "\n\n" }) |tail| {
            var data = std.array_list.Managed(u8).init(a);
            try data.appendSlice("id,e");
            for (0..rows) |i| try data.writer().print("\n{d},", .{i + 1});
            try data.appendSlice(tail);
            try tmp.dir.writeFile(.{ .sub_path = "e.csv", .data = data.items });

            const r = try CsvReader.open(a, path, .{});
            defer r.close();
            const m = try MappedCsv.open(a, path, .{}, 4);
            defer m.close();
            try std.testing.expectEqual(rows <= SAMPLE_ROWS, r.schema.fields[1].ty.unknown);
            try std.testing.expectEqual(rows <= SAMPLE_ROWS, m.schema.fields[1].ty.unknown);
            var n: usize = 0;
            while (try r.next(a)) |b| n += b.len;
            try std.testing.expectEqual(rows, n);
        }
    }
}

test "a cell past the sample that only lenient parsers accept is named with its file, line and column" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ base, "lax.csv" });

    const cases = [_]struct { row: []const u8, want: []const u8 }{
        .{ .row = "1_000,1.5\n", .want = "lax.csv` line 1026, column `i`: '1_000' is not an INT, the type sniffed from the first 1024 rows" },
        .{ .row = "7,0x1p3\n", .want = "lax.csv` line 1026, column `f`: '0x1p3' is not a FLOAT, the type sniffed from the first 1024 rows" },
        .{ .row = "7,1e400\n", .want = "lax.csv` line 1026, column `f`: '1e400' is not a FLOAT, the type sniffed from the first 1024 rows" },
    };
    for (cases) |c| {
        var data = std.array_list.Managed(u8).init(a);
        try data.appendSlice("i,f\n");
        for (0..SAMPLE_ROWS) |i| try data.writer().print("{d},{d}.5\n", .{ i, i });
        try data.appendSlice(c.row);
        try tmp.dir.writeFile(.{ .sub_path = "lax.csv", .data = data.items });

        const r = try CsvReader.open(a, path, .{});
        defer r.close();
        var err: ?anyerror = null;
        while (r.next(a) catch |e| blk: {
            err = e;
            break :blk null;
        }) |_| {}
        try std.testing.expectEqual(@as(?anyerror, error.TextTypeMismatch), err);
        try std.testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.TextTypeMismatch).?, c.want) != null);

        const m = try MappedCsv.open(a, path, .{}, 4);
        defer m.close();
        var sr = m.reader(0, 1, &m.schema);
        err = null;
        while (sr.next(a) catch |e| blk: {
            err = e;
            break :blk null;
        }) |_| {}
        try std.testing.expectEqual(@as(?anyerror, error.TextTypeMismatch), err);
        try std.testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.TextTypeMismatch).?, c.want) != null);
    }
}

test "a data cell that is not UTF-8 fails the read naming file, line and column; a header name is repaired" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ base, "u.csv" });

    const cases = [_]struct { head: []const u8, row: []const u8, at: usize, want: []const u8 }{
        .{ .head = "id,name\n", .row = "7,caf\xe9\n", .at = 3, .want = "u.csv` line 4, column `name`: not valid UTF-8 (byte 0xe9 at offset 3); read it WITH (encoding = 'latin1') or 'cp1252' if it is not UTF-8" },
        .{ .head = "id,name\n", .row = "7,\"a,\xff\"\n", .at = 3, .want = "u.csv` line 4, column `name`: not valid UTF-8 (byte 0xff at offset 2)" },
        .{ .head = "id,name\n", .row = "\xc3\x28,x\n", .at = 3, .want = "u.csv` line 4, column `id`: not valid UTF-8 (byte 0xc3 at offset 0)" },
        .{ .head = "id,name\n", .row = "8,a\xe2\x82\n", .at = 1030, .want = "u.csv` line 1031, column `name`: not valid UTF-8 (byte 0xe2 at offset 1)" },
        .{ .head = "id,n\xe9\n", .row = "7,ok\n", .at = 3, .want = "" },
    };
    for (cases) |c| {
        var data = std.array_list.Managed(u8).init(a);
        try data.appendSlice(c.head);
        for (0..c.at - 1) |i| try data.writer().print("{d},\u{e7}\u{20ac}{d}\n", .{ i, i });
        try data.appendSlice(c.row);
        try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = data.items });

        const r = try CsvReader.open(a, path, .{});
        defer r.close();
        var err: ?anyerror = null;
        var rows: usize = 0;
        while (r.next(a) catch |e| blk: {
            err = e;
            break :blk null;
        }) |b| rows += b.len;
        const why: ?[]const u8 = if (err != null) try a.dupe(u8, eval.takeFailure(error.InvalidUtf8) orelse "") else null;
        const m = try MappedCsv.open(a, path, .{}, 4);
        defer m.close();
        var sr = m.reader(0, 1, &m.schema);
        var merr: ?anyerror = null;
        while (sr.next(a) catch |e| blk: {
            merr = e;
            break :blk null;
        }) |_| {}
        if (c.want.len == 0) {
            try std.testing.expectEqual(@as(?anyerror, null), err);
            try std.testing.expectEqual(@as(?anyerror, null), merr);
            try std.testing.expectEqualStrings("n\u{FFFD}", r.schema.fields[1].name);
            try std.testing.expectEqual(c.at, rows);
            continue;
        }
        try std.testing.expectEqual(@as(?anyerror, error.InvalidUtf8), err);
        try std.testing.expect(std.mem.indexOf(u8, why.?, c.want) != null);
        try std.testing.expectEqual(@as(?anyerror, error.InvalidUtf8), merr);
        try std.testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.InvalidUtf8).?, c.want) != null);
    }

    try tmp.dir.writeFile(.{ .sub_path = "u.csv", .data = "id,name\n1,caf\xe9\n2,\x80\n" });
    for ([_]Encoding{ .latin1, .cp1252 }, [_][]const u8{ "\u{80}", "\u{20ac}" }) |enc, euro| {
        const r = try CsvReader.open(a, path, .{ .encoding = enc });
        defer r.close();
        const b = (try r.next(a)).?;
        try std.testing.expectEqualStrings("caf\u{e9}", b.columns[1].data.bytes.at(0));
        try std.testing.expectEqualStrings(euro, b.columns[1].data.bytes.at(1));
    }
}

test "TypeSniffer: a sample cell that is not UTF-8 types the column as text, without a crash" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    var ts = try TypeSniffer.init(ar.allocator(), 3, ',');
    ts.feed("1,2020-01-01,a");
    ts.feed("\xff,2020-01-0\xe9,\"\xc3\"");
    ts.feed("\xf0\x9f,\xe2\x82,\xed\xa0\x80");
    for (0..3) |j| try std.testing.expectEqual(types.TypeKind.string, ts.resolve(j).kind);
}

fn readAllRows(a: std.mem.Allocator, path: []const u8) ![]const []const u8 {
    const r = try CsvReader.open(a, path, .{});
    defer r.close();
    var out = std.array_list.Managed([]const u8).init(a);
    for (r.schema.fields) |f| try out.append(f.name);
    while (try r.next(a)) |b| {
        for (0..b.len) |i| for (b.columns) |c| try out.append(try eval.valueToString(a, c.getValue(i)));
    }
    return out.items;
}

test "a quote left open is refused by the mapped reader as by the streaming one, never read as one long field" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "open.csv", .data = "a,b\n1,\"x\n2,y\n3,z\n" });
    const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "open.csv" });

    try std.testing.expectError(error.CsvUnterminatedQuote, CsvReader.open(a, path, .{}));
    try std.testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.CsvUnterminatedQuote).?, "the quote opened on line 2 is never closed") != null);

    const err: ?anyerror = mapped: {
        const m = MappedCsv.open(a, path, .{}, 4) catch |e| break :mapped e;
        defer m.close();
        var sr = m.reader(0, 1, &m.schema);
        while (sr.next(a) catch |e| break :mapped e) |_| {}
        break :mapped null;
    };
    try std.testing.expectEqual(@as(?anyerror, error.CsvUnterminatedQuote), err);
    try std.testing.expect(std.mem.indexOf(u8, eval.takeFailure(error.CsvUnterminatedQuote).?, "the quote opened on line 2 is never closed") != null);
}

test "csv reader: a quoted CRLF keeps its CR, bare-CR files read, no line is too long" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const long = try a.alloc(u8, 3 * LINE_BUF);
    @memset(long, 'x');
    try tmp.dir.writeFile(.{ .sub_path = "crlf.csv", .data = "id,v\r\n1,\"a\r\nb\"\r\n2,c\r\n" });
    try tmp.dir.writeFile(.{ .sub_path = "cr.csv", .data = "id,n\r1,x\r2,\"y\rz\"\r" });
    try tmp.dir.writeFile(.{ .sub_path = "long.csv", .data = try std.mem.concat(a, u8, &.{ "a,b\n1,", long, "\n2,\"", long, "\n", long, "\"\n" }) });

    const crlf = try readAllRows(a, try tmp.dir.realpathAlloc(a, "crlf.csv"));
    try std.testing.expectEqualStrings("a\r\nb", crlf[3]);
    try std.testing.expectEqualStrings("c", crlf[5]);

    const cr = try readAllRows(a, try tmp.dir.realpathAlloc(a, "cr.csv"));
    try std.testing.expectEqual(@as(usize, 6), cr.len);
    try std.testing.expectEqualStrings("n", cr[1]);
    try std.testing.expectEqualStrings("y\rz", cr[5]);

    const lg = try readAllRows(a, try tmp.dir.realpathAlloc(a, "long.csv"));
    try std.testing.expectEqual(@as(usize, 6), lg.len);
    try std.testing.expectEqual(long.len, lg[3].len);
    try std.testing.expectEqual(2 * long.len + 1, lg[5].len);
}

test "a quoted header name may hold a newline, in the serial and the mapped reader" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "h.csv", .data = "\"multi\nline\",b\n1,2\n" });
    const path = try tmp.dir.realpathAlloc(a, "h.csv");
    const rows = try readAllRows(a, path);
    try std.testing.expectEqualStrings("multi\nline", rows[0]);
    try std.testing.expectEqualStrings("2", rows[3]);
    const m = try MappedCsv.open(a, path, .{}, 4);
    defer m.close();
    try std.testing.expectEqualStrings("multi\nline", m.schema.fields[0].name);
    var sr = m.reader(0, 1, &m.schema);
    const b = (try sr.next(a)).?;
    try std.testing.expectEqual(@as(i64, 2), b.columns[1].getValue(0).int);
}

test "a UTF-8 byte-order mark, as Excel writes it, is not part of the first column's name" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "a.csv", .data = "\xef\xbb\xbfid,name\n1,x\n" });
    try tmp.dir.writeFile(.{ .sub_path = "b.csv", .data = "\xef\xbb\xbfid,name\n2,y\n" });
    const a_path = try tmp.dir.realpathAlloc(a, "a.csv");
    const b_path = try tmp.dir.realpathAlloc(a, "b.csv");

    const m = try MappedCsv.open(a, a_path, .{}, 4);
    defer m.close();
    try std.testing.expectEqualStrings("id", m.schema.fields[0].name);
    try std.testing.expectEqualStrings("1,x\n", m.body);

    const r = try CsvReader.openList(a, &.{ a_path, b_path }, .{});
    defer r.close();
    try std.testing.expectEqualStrings("id", r.schema.fields[0].name);
    var rows: usize = 0;
    while (try r.next(a)) |b| rows += b.len;
    try std.testing.expectEqual(@as(usize, 2), rows);
}

test "MappedCsv chunks are newline-aligned, disjoint, and covering" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const body = "1,alpha\n22,bb\n333,c\n4444,dddd\n5,e\n";
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id,name\n" ++ body });
    const path = try tmp.dir.realpathAlloc(a, "t.csv");

    const m = try MappedCsv.open(a, path, .{}, 4);
    defer m.close();
    try std.testing.expectEqual(@as(usize, 2), m.schema.fields.len);
    try std.testing.expectEqualStrings("name", m.schema.fields[1].name);
    try std.testing.expectEqualStrings(body, m.body);

    const n = 3;
    var reassembled = std.array_list.Managed(u8).init(a);
    for (0..n) |i| {
        const c = m.chunk(i, n);
        if (c.len > 0) try std.testing.expectEqual(@as(u8, '\n'), c[c.len - 1]);
        try reassembled.appendSlice(c);
    }
    try std.testing.expectEqualStrings(body, reassembled.items);

    var total: usize = 0;
    for (0..16) |i| total += m.chunk(i, 16).len;
    try std.testing.expectEqual(body.len, total);
}

test "CsvSliceReader over a MappedCsv chunk parses only its rows" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.csv", .data = "id\n1\n2\n3\n4\n" });
    const path = try tmp.dir.realpathAlloc(a, "t.csv");
    const m = try MappedCsv.open(a, path, .{}, 4);
    defer m.close();

    const want = [_][]const i64{ &.{ 1, 2, 3 }, &.{4} };
    for (0..2) |i| {
        var r = CsvSliceReader{ .data = m.chunk(i, 2), .schema = &m.schema };
        var ids = std.array_list.Managed(i64).init(a);
        while (try r.next(a)) |b| {
            for (0..b.len) |j| try ids.append(b.columns[0].getValue(j).int);
        }
        try std.testing.expectEqualSlices(i64, want[i], ids.items);
    }
}

const fx_gz = @embedFile("testdata/rows.csv.gz");

test "csv reader: a gzip stream decompresses and types normally" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "rows.csv.gz", .data = fx_gz });
    const path = try tmp.dir.realpathAlloc(a, "rows.csv.gz");

    const r = try CsvReader.open(a, path, .{});
    defer r.close();
    try std.testing.expectEqual(@as(usize, 2), r.schema.fields.len);
    try std.testing.expectEqual(types.TypeKind.int, r.schema.fields[0].ty.kind);
    const b = (try r.next(a)).?;
    try std.testing.expectEqual(@as(usize, 3), b.len);
    try std.testing.expectEqualStrings("gamma", b.columns[1].data.bytes.at(2));
}

const fx_zst = @embedFile("testdata/rows.csv.zst");

test "csv reader: a zstd stream decompresses" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "rows.csv.zst", .data = fx_zst });
    const path = try tmp.dir.realpathAlloc(a, "rows.csv.zst");

    const r = try CsvReader.open(a, path, .{});
    defer r.close();
    const b = (try r.next(a)).?;
    try std.testing.expectEqual(@as(usize, 3), b.len);
    try std.testing.expectEqualStrings("gamma", b.columns[1].data.bytes.at(2));
}

test "csv reader: a zip member reads, and MappedCsv refuses both containers" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "t.zip", .data = @embedFile("testdata/two_members.zip") });
    try tmp.dir.writeFile(.{ .sub_path = "rows.csv.gz", .data = fx_gz });
    const zpath = try tmp.dir.realpathAlloc(a, "t.zip");
    const gpath = try tmp.dir.realpathAlloc(a, "rows.csv.gz");

    const ref = try msgfmt.allocPrint(a, "{s} :: a.csv", .{zpath});
    const r = try CsvReader.open(a, ref, .{});
    defer r.close();
    const b = (try r.next(a)).?;
    try std.testing.expectEqual(@as(usize, 2), b.len);

    try std.testing.expectError(error.NotMappable, MappedCsv.open(a, ref, .{}, 4));
    try std.testing.expectError(error.NotMappable, MappedCsv.open(a, gpath, .{}, 4));
    try std.testing.expectError(error.NotMappable, MappedCsv.open(a, zpath, .{}, 4));
}

test "csv reader: a lone zip member's own name picks its codec" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "zg.zip", .data = @embedFile("testdata/gz_member.zip") });
    const rows = try readAllRows(a, try tmp.dir.realpathAlloc(a, "zg.zip"));
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqualStrings("x", rows[0]);
    try std.testing.expectEqualStrings("2", rows[2]);
}

test "parseEncoding accepts the spellings the wild uses and refuses EBCDIC" {
    try std.testing.expectEqual(Encoding.latin1, parseEncoding("latin1").?);
    try std.testing.expectEqual(Encoding.latin1, parseEncoding("ISO-8859-1").?);
    try std.testing.expectEqual(Encoding.latin1, parseEncoding("iso_8859_1").?);
    try std.testing.expectEqual(Encoding.cp1252, parseEncoding("cp1252").?);
    try std.testing.expectEqual(Encoding.cp1252, parseEncoding("Windows-1252").?);
    try std.testing.expectEqual(Encoding.utf8, parseEncoding("UTF8").?);
    try std.testing.expect(parseEncoding("latin9") == null);
    try std.testing.expect(parseEncoding("") == null);
    for ([_][]const u8{ "cp037", "EBCDIC", "ibm-037" }) |n| try std.testing.expect(parseEncoding(n) == null);
}

test "encodeField: UTF-8 narrows to latin-1 and cp1252, a character neither holds is refused" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const ascii = "plain";
    try std.testing.expect((try encodeField(a, .latin1, ascii)).ptr == ascii.ptr);
    try std.testing.expectEqualStrings("LIQUIDA\xC7\xC3O", try encodeField(a, .latin1, "LIQUIDAÇÃO"));
    try std.testing.expectEqualStrings("\x93hi\x94 \x80", try encodeField(a, .cp1252, "“hi” €"));
    try std.testing.expectEqualStrings("“hi”", try encodeField(a, .utf8, "“hi”"));
    try std.testing.expectError(error.Unencodable, encodeField(a, .latin1, "€"));
    try std.testing.expectEqualStrings("\x81\x9d", try encodeField(a, .cp1252, "\u{0081}\u{009D}"));
    try std.testing.expectError(error.Unencodable, encodeField(a, .cp1252, "\u{0080}"));
    try std.testing.expectError(error.Unencodable, encodeField(a, .latin1, "caf\xe9"));
}

test "decodeField: latin-1 and cp1252 widen to UTF-8, ASCII is passed through" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const ascii = "2020-10-27";
    try std.testing.expect((try decodeField(a, .latin1, ascii)).ptr == ascii.ptr);
    try std.testing.expectEqualStrings("\u{FFFD}\u{FFFD}", try decodeField(a, .utf8, "\xC7\xC3"));

    try std.testing.expectEqualStrings("LIQUIDAÇÃO", try decodeField(a, .latin1, "LIQUIDA\xC7\xC3O"));
    try std.testing.expectEqualStrings("“hi”", try decodeField(a, .cp1252, "\x93hi\x94"));
    try std.testing.expectEqualStrings("€", try decodeField(a, .cp1252, "\x80"));
    try std.testing.expectEqualStrings("\u{0081}\u{008D}\u{008F}\u{0090}\u{009D}", try decodeField(a, .cp1252, "\x81\x8d\x8f\x90\x9d"));
    try std.testing.expectEqualStrings("ção éáíóúâêô x", try decodeField(a, .latin1, "\xe7\xe3o \xe9\xe1\xed\xf3\xfa\xe2\xea\xf4 x"));
    try std.testing.expectEqualStrings("€€€€€€€€€€ ok", try decodeField(a, .cp1252, "\x80" ** 10 ++ " ok"));
}

test "csv dialect: a semicolon latin-1 file reads as UTF-8 columns" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{
        .sub_path = "cad.csv",
        .data = "SIT;DENOM\r\nLIQUIDA\xC7\xC3O;A\xC7\xD5ES\r\nCANCELADA;PLAIN\r\n",
    });
    const path = try tmp.dir.realpathAlloc(a, "cad.csv");

    const r = try CsvReader.open(a, path, .{ .delim = ';', .encoding = .latin1 });
    defer r.close();
    try std.testing.expectEqual(@as(usize, 2), r.schema.fields.len);
    try std.testing.expectEqualStrings("SIT", r.schema.fields[0].name);
    try std.testing.expectEqualStrings("DENOM", r.schema.fields[1].name);

    const b = (try r.next(a)).?;
    try std.testing.expectEqual(@as(usize, 2), b.len);
    try std.testing.expectEqualStrings("LIQUIDAÇÃO", b.columns[0].data.bytes.at(0));
    try std.testing.expectEqualStrings("AÇÕES", b.columns[1].data.bytes.at(0));
    try std.testing.expectEqualStrings("CANCELADA", b.columns[0].data.bytes.at(1));
}

test "csv dialect: a cp1252 file reads its unassigned bytes as C1 controls, as WHATWG and MySQL do (D5)" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "c.csv", .data = "A;B\r\n\x93x\x94;\x81\x8d\x8f\x90\x9d\r\n" });
    const path = try tmp.dir.realpathAlloc(a, "c.csv");
    const r = try CsvReader.open(a, path, .{ .delim = ';', .encoding = .cp1252 });
    defer r.close();
    const b = (try r.next(a)).?;
    try std.testing.expectEqualStrings("“x”", b.columns[0].data.bytes.at(0));
    try std.testing.expectEqualStrings("\u{81}\u{8d}\u{8f}\u{90}\u{9d}", b.columns[1].data.bytes.at(0));
}

test "csv dialect: the same file read with the default dialect is one column" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "cad.csv", .data = "SIT;DENOM\nX;Y\n" });
    const path = try tmp.dir.realpathAlloc(a, "cad.csv");
    const r = try CsvReader.open(a, path, .{});
    defer r.close();
    try std.testing.expectEqual(@as(usize, 1), r.schema.fields.len);
}

test "csv: text after a closing quote stays in the field" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "q.csv", .data = "a;b;c\n1;\"2\" and more;3\n" });
    const path = try tmp.dir.realpathAlloc(a, "q.csv");
    const r = try CsvReader.open(a, path, .{ .delim = ';' });
    defer r.close();
    const b = (try r.next(a)).?;
    try std.testing.expectEqual(@as(usize, 1), b.len);
    try std.testing.expectEqualStrings("2 and more", b.columns[1].data.bytes.at(0));
    try std.testing.expectEqual(@as(i64, 3), b.columns[2].getValue(0).int);
}

test "csv writer: the delimiter carries to the header, rows and quoting" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ base, "o.csv" });

    var names = [_][]const u8{ "x", "y" };
    const schema = try stringSchema(a, &names);
    const w = try CsvWriter.open(a, path, schema, .truncate, .{ .delim = ';' });
    const b = try parseSlice(a, &schema, "a;b,c\n");
    try w.writeBatch(a, b);
    try w.close();

    const got = try tmp.dir.readFileAlloc(a, "o.csv", 1 << 16);
    try std.testing.expectEqualStrings("x;y\n\"a;b\";c\n", got);
}

test "csv writer on a borrowed file: header and rows only, tsv quotes a tab, the file stays open" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile("o.tsv", .{ .read = true });
    defer file.close();

    var names = [_][]const u8{ "x", "y" };
    const schema = try stringSchema(a, &names);
    const w = try CsvWriter.openBorrowed(a, file, schema, .{ .delim = '\t' });
    try w.writeBatch(a, try parseSlice(a, &schema, "plain,\"has\ttab\"\n\"a,b\",\n"));
    try w.close();

    try file.writeAll("# still writable\n");
    const got = try tmp.dir.readFileAlloc(a, "o.tsv", 1 << 16);
    try std.testing.expectEqualStrings("x\ty\nplain\t\"has\ttab\"\na,b\t\n# still writable\n", got);
}

test "two borrowed-file writers in a row append: a second SELECT must not overwrite the first" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile("out.csv", .{});
    defer file.close();

    var first = [_][]const u8{"a"};
    var second = [_][]const u8{"b"};
    const s1 = try stringSchema(a, &first);
    const s2 = try stringSchema(a, &second);
    const w1 = try CsvWriter.openBorrowed(a, file, s1, .{});
    try w1.writeBatch(a, try parseSlice(a, &s1, "1\n"));
    try w1.close();
    const w2 = try CsvWriter.openBorrowed(a, file, s2, .{});
    try w2.writeBatch(a, try parseSlice(a, &s2, "2\n"));
    try w2.close();

    const got = try tmp.dir.readFileAlloc(a, "out.csv", 1 << 16);
    try std.testing.expectEqualStrings("a\n1\nb\n2\n", got);
}

fn typedSchema(a: std.mem.Allocator, names: []const []const u8, kinds: []const types.TypeKind) !types.Schema {
    const fields = try a.alloc(types.Schema.Field, names.len);
    for (names, kinds, 0..) |n, k, i| fields[i] = .{ .name = n, .ty = types.Type.init(k).asNullable() };
    return .{ .fields = fields };
}

test "csv writer: typed columns render without quoting, and nulls stay empty" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ base, "o.csv" });

    var names = [_][]const u8{ "i", "f", "s" };
    var kinds = [_]types.TypeKind{ .int, .float, .string };
    const schema = try typedSchema(a, &names, &kinds);
    const w = try CsvWriter.open(a, path, schema, .truncate, .{});
    const b = try parseSlice(a, &schema, "1,2.5,ok\n-7,,\n");
    try w.writeBatch(a, b);
    try w.close();

    const got = try tmp.dir.readFileAlloc(a, "o.csv", 1 << 16);
    try std.testing.expectEqualStrings("i,f,s\n1,2.5,ok\n-7,,\n", got);
}

test "csv writer: a delimiter that collides with a number still round-trips" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    const cases = [_]struct { delim: u8, kinds: [2]types.TypeKind, csv: []const u8, want: []const u8, first: Value }{
        .{ .delim = '.', .kinds = .{ .float, .int }, .csv = "2.5,7\n", .want = "f.i\n\"2.5\".7\n", .first = .{ .float = 2.5 } },
        .{ .delim = '-', .kinds = .{ .int, .int }, .csv = "-3,7\n", .want = "f-i\n\"-3\"-7\n", .first = .{ .int = -3 } },
    };

    for (cases) |c| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        const base = try tmp.dir.realpathAlloc(a, ".");
        const path = try std.fs.path.join(a, &.{ base, "o.csv" });

        var names = [_][]const u8{ "f", "i" };
        var kinds = c.kinds;
        const schema = try typedSchema(a, &names, &kinds);
        var in_names = [_][]const u8{ "f", "i" };
        const in_schema = try typedSchema(a, &in_names, &kinds);
        const b = try parseSlice(a, &in_schema, c.csv);

        const w = try CsvWriter.open(a, path, schema, .truncate, .{ .delim = c.delim });
        try w.writeBatch(a, b);
        try w.close();

        const got = try tmp.dir.readFileAlloc(a, "o.csv", 1 << 16);
        try std.testing.expectEqualStrings(c.want, got);

        var rd = CsvSliceReader{
            .data = got[std.mem.indexOfScalar(u8, got, '\n').? + 1 ..],
            .schema = &schema,
            .dialect = .{ .delim = c.delim },
        };
        const back = (try rd.next(a)).?;
        try std.testing.expectEqual(@as(usize, 1), back.len);
        try std.testing.expectEqual(@as(usize, 2), back.columns.len);
        try std.testing.expectEqual(@as(i64, 7), back.columns[1].getValue(0).int);
        try std.testing.expectEqualDeep(c.first, back.columns[0].getValue(0));
    }
}

test "csv writer: an append ends a last line first, keeps the header it finds, writes one where none is" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const schema = try typedSchema(a, &.{"a"}, &.{.int});
    const batch = try parseSlice(a, &schema, "2\n");
    const append = struct {
        fn run(al: std.mem.Allocator, path: []const u8, s: types.Schema, b: Batch) !void {
            const w = try CsvWriter.open(al, path, s, .append, .{});
            try w.writeBatch(al, b);
            try w.close();
        }
    }.run;

    try tmp.dir.writeFile(.{ .sub_path = "ap.csv", .data = "a\n1" });
    const ap = try tmp.dir.realpathAlloc(a, "ap.csv");
    try append(a, ap, schema, batch);
    try std.testing.expectEqualStrings("a\n1\n2\n", try tmp.dir.readFileAlloc(a, "ap.csv", 1024));

    const gz_path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "ap.csv.gz" });
    const gz_bytes = [_]u8{ 0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 3, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    try tmp.dir.writeFile(.{ .sub_path = "ap.csv.gz", .data = &gz_bytes });
    try append(a, gz_path, schema, batch);
    try append(a, gz_path, schema, batch);
    const r = try CsvReader.open(a, gz_path, .{});
    defer r.close();
    try std.testing.expectEqualStrings("a", r.schema.fields[0].name);
    try std.testing.expectEqual(@as(usize, 2), (try r.next(a)).?.len);

    try tmp.dir.writeFile(.{ .sub_path = "m.csv", .data = "b,a\nx,1\n" });
    try std.testing.expectError(error.AppendHeaderMismatch, append(a, try tmp.dir.realpathAlloc(a, "m.csv"), schema, batch));
    try std.testing.expect(std.mem.endsWith(u8, eval.takeFailure(error.AppendHeaderMismatch).?, "m.csv` has the header `b,a`, but this APPEND writes `a` — appended rows must have the file's columns, in its order"));
    try std.testing.expectEqualStrings("b,a\nx,1\n", try tmp.dir.readFileAlloc(a, "m.csv", 1024));
}

test "csv writer: an append reads back a header with an edge space or a mid-field quote" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const append = struct {
        fn run(al: std.mem.Allocator, path: []const u8, s: types.Schema, b: Batch) !void {
            const w = try CsvWriter.open(al, path, s, .append, .{});
            try w.writeBatch(al, b);
            try w.close();
        }
    }.run;

    const sp = try typedSchema(a, &.{ " a", "b\t" }, &.{ .int, .int });
    const sp_batch = try parseSlice(a, &sp, "1,2\n");
    const sp_path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), "sp.csv" });
    try append(a, sp_path, sp, sp_batch);
    try append(a, sp_path, sp, sp_batch);
    try std.testing.expectEqualStrings("\" a\",\"b\t\"\n1,2\n1,2\n", try tmp.dir.readFileAlloc(a, "sp.csv", 1024));

    const q = try typedSchema(a, &.{ "a\"b", "c" }, &.{ .int, .int });
    try tmp.dir.writeFile(.{ .sub_path = "q.csv", .data = "a\"b,c\n1,2\n" });
    try append(a, try tmp.dir.realpathAlloc(a, "q.csv"), q, try parseSlice(a, &q, "3,4\n"));
    try std.testing.expectEqualStrings("a\"b,c\n1,2\n3,4\n", try tmp.dir.readFileAlloc(a, "q.csv", 1024));

    const ml = try typedSchema(a, &.{ "x\ny", "z" }, &.{ .int, .int });
    try tmp.dir.writeFile(.{ .sub_path = "ml.csv", .data = "\"x\ny\",z\n1,2\n" });
    try append(a, try tmp.dir.realpathAlloc(a, "ml.csv"), ml, try parseSlice(a, &ml, "3,4\n"));
    try std.testing.expectEqualStrings("\"x\ny\",z\n1,2\n3,4\n", try tmp.dir.readFileAlloc(a, "ml.csv", 1024));

    const long = try a.alloc(u8, LINE_BUF + 16);
    @memset(long, 'h');
    long[0] = '"';
    try tmp.dir.writeFile(.{ .sub_path = "open.csv", .data = long });
    try std.testing.expectError(error.CsvUnterminatedQuote, append(a, try tmp.dir.realpathAlloc(a, "open.csv"), q, try parseSlice(a, &q, "3,4\n")));
    _ = eval.takeFailure(error.CsvUnterminatedQuote);
}

test "csv writer: an append reads a header longer than the read buffer, bare or with a quoted newline" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const append = struct {
        fn run(al: std.mem.Allocator, path: []const u8, s: types.Schema, b: Batch) !void {
            const w = try CsvWriter.open(al, path, s, .append, .{});
            try w.writeBatch(al, b);
            try w.close();
        }
    }.run;

    const name = try a.alloc(u8, 2 * LINE_BUF + 7);
    @memset(name, 'h');
    const bare = try typedSchema(a, &.{ name, "c" }, &.{ .int, .int });
    const bare_file = try std.mem.concat(a, u8, &.{ name, ",c\n1,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "bare.csv", .data = bare_file });
    try append(a, try tmp.dir.realpathAlloc(a, "bare.csv"), bare, try parseSlice(a, &bare, "3,4\n"));
    try std.testing.expectEqualStrings(try std.mem.concat(a, u8, &.{ bare_file, "3,4\n" }), try tmp.dir.readFileAlloc(a, "bare.csv", 4 * LINE_BUF));

    const nl_name = try std.mem.concat(a, u8, &.{ "x\n", name });
    const nl = try typedSchema(a, &.{ nl_name, "c" }, &.{ .int, .int });
    const nl_file = try std.mem.concat(a, u8, &.{ "\"x\n", name, "\",c\n1,2\n" });
    try tmp.dir.writeFile(.{ .sub_path = "nl.csv", .data = nl_file });
    try append(a, try tmp.dir.realpathAlloc(a, "nl.csv"), nl, try parseSlice(a, &nl, "3,4\n"));
    try std.testing.expectEqualStrings(try std.mem.concat(a, u8, &.{ nl_file, "3,4\n" }), try tmp.dir.readFileAlloc(a, "nl.csv", 4 * LINE_BUF));
}

test "csv writer: renderBatch produces exactly what writeBatch writes" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");

    var names = [_][]const u8{ "i", "f", "s" };
    var kinds = [_]types.TypeKind{ .int, .float, .string };
    const schema = try typedSchema(a, &names, &kinds);
    const rows = "1,2.5,ok\n-7,,\n0,-0.125,\"has,comma\"\n";

    const direct = try std.fs.path.join(a, &.{ base, "direct.csv" });
    const wd = try CsvWriter.open(a, direct, schema, .truncate, .{});
    try wd.writeBatch(a, try parseSlice(a, &schema, rows));
    try wd.close();

    const staged = try std.fs.path.join(a, &.{ base, "staged.csv" });
    const ws = try CsvWriter.open(a, staged, schema, .truncate, .{});
    const bytes = try ws.renderBatch(a, try parseSlice(a, &schema, rows));
    try ws.writeRendered(bytes);
    try ws.close();

    const got_direct = try tmp.dir.readFileAlloc(a, "direct.csv", 1 << 16);
    const got_staged = try tmp.dir.readFileAlloc(a, "staged.csv", 1 << 16);
    try std.testing.expectEqualStrings(got_direct, got_staged);
    try std.testing.expectEqualStrings("1,2.5,ok\n-7,,\n0,-0.125,\"has,comma\"\n", bytes);

    try std.testing.expect(ws.sink().canRender());
}

test "csv writer: measure is the bytes writeBatch then writes, and bytesWritten counts them with the header" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var names = [_][]const u8{ "i", "f", "s" };
    var kinds = [_]types.TypeKind{ .int, .float, .string };
    const schema = try typedSchema(a, &names, &kinds);
    for ([_]Dialect{ .{}, .{ .delim = '\t' }, .{ .encoding = .latin1 } }) |d| {
        var w = CsvWriter{ .out = try Output.openMemory(a), .dialect = d };
        try CsvWriter.writeHeader(w.out.writer(), schema, d);
        const head = w.bytesWritten().?;
        const batch = try parseSlice(a, &schema, "1,2.5,ok\n-7,,\n0,-0.125,\"has,comma\"\n");
        const n = try w.measure(a, batch);
        try w.writeBatch(a, batch);
        try std.testing.expectEqual(head + n, w.bytesWritten().?);
        try std.testing.expectEqual(w.out.written().len, w.bytesWritten().?);
    }
}

fn goldenCsv(a: std.mem.Allocator, d: u8) ![]const []const u8 {
    const batches = try celltext.goldenBatches(a);
    const out = try a.alloc([]const u8, batches.len);
    var w = CsvWriter{ .out = try Output.openBorrowed(a, std.fs.File.stdout()), .dialect = .{ .delim = d } };
    for (batches, out) |batch, *o| o.* = try w.renderBatch(a, batch);
    return out;
}

test "csv writer: rows of every kind, for every kind of delimiter" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const tiny = celltext.golden_tiny;
    const want = [_]struct { u8, [11][]const u8 }{
        .{ ',', .{
            "true\nfalse\n\n",
            "0\n-1\n-9223372036854775808\n9223372036854775807\n\n",
            "0.1\n0\n-0\n" ++ tiny ++ "\n1000000000000000000000\n-2.25\nnan\ninf\n-inf\n\n",
            "123.45\n-0.0007\n5\n0.12345\n-18446744073709.551615\n0.00\n\n",
            "\"\"\nplain\ntab\there\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\nsixteen bytes and more\x01\n\n",
            "\"\"\ncGxhaW4=\nAQIgXCAJCiI=\nw7M=\n\n",
            "1970-01-01\n2024-01-01\n0000-01-01\n-5877641-06-24\n\n",
            "00:00:00\n01:02:03.000001\n23:59:59.999999\n\n",
            "1970-01-01 00:00:00\n2024-01-01 00:00:00.123456\n1969-12-31 23:59:59.999999\n0001-01-01 00:00:00\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1,a b,2.50\n,,\n-2,\"\",-0.1\n",
        } },
        .{ '\t', .{
            "true\nfalse\n\n",
            "0\n-1\n-9223372036854775808\n9223372036854775807\n\n",
            "0.1\n0\n-0\n" ++ tiny ++ "\n1000000000000000000000\n-2.25\nnan\ninf\n-inf\n\n",
            "123.45\n-0.0007\n5\n0.12345\n-18446744073709.551615\n0.00\n\n",
            "\"\"\nplain\n\"tab\there\"\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\na,b;c:d.e-1 0\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\nsixteen bytes and more\x01\n\n",
            "\"\"\ncGxhaW4=\nAQIgXCAJCiI=\nw7M=\n\n",
            "1970-01-01\n2024-01-01\n0000-01-01\n-5877641-06-24\n\n",
            "00:00:00\n01:02:03.000001\n23:59:59.999999\n\n",
            "1970-01-01 00:00:00\n2024-01-01 00:00:00.123456\n1969-12-31 23:59:59.999999\n0001-01-01 00:00:00\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1\ta b\t2.50\n\t\t\n-2\t\"\"\t-0.1\n",
        } },
        .{ '.', .{
            "true\nfalse\n\n",
            "0\n-1\n-9223372036854775808\n9223372036854775807\n\n",
            "\"0.1\"\n0\n-0\n\"" ++ tiny ++ "\"\n1000000000000000000000\n\"-2.25\"\nnan\ninf\n-inf\n\n",
            "\"123.45\"\n\"-0.0007\"\n5\n\"0.12345\"\n\"-18446744073709.551615\"\n\"0.00\"\n\n",
            "\"\"\nplain\ntab\there\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\nsixteen bytes and more\x01\n\n",
            "\"\"\ncGxhaW4=\nAQIgXCAJCiI=\nw7M=\n\n",
            "1970-01-01\n2024-01-01\n0000-01-01\n-5877641-06-24\n\n",
            "00:00:00\n\"01:02:03.000001\"\n\"23:59:59.999999\"\n\n",
            "1970-01-01 00:00:00\n\"2024-01-01 00:00:00.123456\"\n\"1969-12-31 23:59:59.999999\"\n0001-01-01 00:00:00\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1.a b.\"2.50\"\n..\n-2.\"\".\"-0.1\"\n",
        } },
        .{ '-', .{
            "true\nfalse\n\n",
            "0\n\"-1\"\n\"-9223372036854775808\"\n9223372036854775807\n\n",
            "0.1\n0\n\"-0\"\n" ++ tiny ++ "\n1000000000000000000000\n\"-2.25\"\nnan\ninf\n\"-inf\"\n\n",
            "123.45\n\"-0.0007\"\n5\n0.12345\n\"-18446744073709.551615\"\n0.00\n\n",
            "\"\"\nplain\ntab\there\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\nsixteen bytes and more\x01\n\n",
            "\"\"\ncGxhaW4=\nAQIgXCAJCiI=\nw7M=\n\n",
            "\"1970-01-01\"\n\"2024-01-01\"\n\"0000-01-01\"\n\"-5877641-06-24\"\n\n",
            "00:00:00\n01:02:03.000001\n23:59:59.999999\n\n",
            "\"1970-01-01 00:00:00\"\n\"2024-01-01 00:00:00.123456\"\n\"1969-12-31 23:59:59.999999\"\n\"0001-01-01 00:00:00\"\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1-a b-2.50\n--\n\"-2\"-\"\"-\"-0.1\"\n",
        } },
        .{ ':', .{
            "true\nfalse\n\n",
            "0\n-1\n-9223372036854775808\n9223372036854775807\n\n",
            "0.1\n0\n-0\n" ++ tiny ++ "\n1000000000000000000000\n-2.25\nnan\ninf\n-inf\n\n",
            "123.45\n-0.0007\n5\n0.12345\n-18446744073709.551615\n0.00\n\n",
            "\"\"\nplain\ntab\there\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\nsixteen bytes and more\x01\n\n",
            "\"\"\ncGxhaW4=\nAQIgXCAJCiI=\nw7M=\n\n",
            "1970-01-01\n2024-01-01\n0000-01-01\n-5877641-06-24\n\n",
            "\"00:00:00\"\n\"01:02:03.000001\"\n\"23:59:59.999999\"\n\n",
            "\"1970-01-01 00:00:00\"\n\"2024-01-01 00:00:00.123456\"\n\"1969-12-31 23:59:59.999999\"\n\"0001-01-01 00:00:00\"\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1:a b:2.50\n::\n-2:\"\":-0.1\n",
        } },
        .{ 'e', .{
            "\"true\"\n\"false\"\n\n",
            "0\n-1\n-9223372036854775808\n9223372036854775807\n\n",
            "0.1\n0\n-0\n" ++ tiny ++ "\n1000000000000000000000\n-2.25\nnan\ninf\n-inf\n\n",
            "123.45\n-0.0007\n5\n0.12345\n-18446744073709.551615\n0.00\n\n",
            "\"\"\nplain\n\"tab\there\"\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\n\"O'Brien\"\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\n\"sixteen bytes and more\x01\"\n\n",
            "\"\"\n\"cGxhaW4=\"\n\"AQIgXCAJCiI=\"\n\"w7M=\"\n\n",
            "1970-01-01\n2024-01-01\n0000-01-01\n-5877641-06-24\n\n",
            "00:00:00\n01:02:03.000001\n23:59:59.999999\n\n",
            "1970-01-01 00:00:00\n2024-01-01 00:00:00.123456\n1969-12-31 23:59:59.999999\n0001-01-01 00:00:00\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1ea be2.50\nee\n-2e\"\"e-0.1\n",
        } },
        .{ '0', .{
            "true\nfalse\n\n",
            "\"0\"\n-1\n\"-9223372036854775808\"\n\"9223372036854775807\"\n\n",
            "\"0.1\"\n\"0\"\n\"-0\"\n\"" ++ tiny ++ "\"\n\"1000000000000000000000\"\n-2.25\nnan\ninf\n-inf\n\n",
            "123.45\n\"-0.0007\"\n5\n\"0.12345\"\n\"-18446744073709.551615\"\n\"0.00\"\n\n",
            "\"\"\nplain\ntab\there\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\\N \nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\xc3\xb3 \xf0\x9f\x98\x80\n\x00nul\nsixteen bytes and more\x01\n\n",
            "\"\"\n\"cGxhaW4=\"\n\"AQIgXCAJCiI=\"\n\"w7M=\"\n\n",
            "\"1970-01-01\"\n\"2024-01-01\"\n\"0000-01-01\"\n\"-5877641-06-24\"\n\n",
            "\"00:00:00\"\n\"01:02:03.000001\"\n23:59:59.999999\n\n",
            "\"1970-01-01 00:00:00\"\n\"2024-01-01 00:00:00.123456\"\n1969-12-31 23:59:59.999999\n\"0001-01-01 00:00:00\"\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "10a b0\"2.50\"\n00\n-20\"\"0\"-0.1\"\n",
        } },
        .{ ' ', .{
            "true\nfalse\n\n",
            "0\n-1\n-9223372036854775808\n9223372036854775807\n\n",
            "0.1\n0\n-0\n" ++ tiny ++ "\n1000000000000000000000\n-2.25\nnan\ninf\n-inf\n\n",
            "123.45\n-0.0007\n5\n0.12345\n-18446744073709.551615\n0.00\n\n",
            "\"\"\nplain\ntab\there\n\"line\nbreak\"\n\"cr\rlf\r\n\"\n\"say \"\"hi\"\"\"\nO'Brien\nback\\slash\\\na\\Nb\n\"\\N \"\nNULL\na\x01b\x02c\n\"a,b;c:d.e-1 0\"\n\"\xc3\xb3 \xf0\x9f\x98\x80\"\n\x00nul\n\"sixteen bytes and more\x01\"\n\n",
            "\"\"\ncGxhaW4=\nAQIgXCAJCiI=\nw7M=\n\n",
            "1970-01-01\n2024-01-01\n0000-01-01\n-5877641-06-24\n\n",
            "00:00:00\n01:02:03.000001\n23:59:59.999999\n\n",
            "\"1970-01-01 00:00:00\"\n\"2024-01-01 00:00:00.123456\"\n\"1969-12-31 23:59:59.999999\"\n\"0001-01-01 00:00:00\"\n\n",
            "\"[\"\"a b\"\",null]\"\n\n",
            "1 \"a b\" 2.50\n  \n-2 \"\" -0.1\n",
        } },
    };
    for (want) |x| try celltext.expectGolden(&x[1], try goldenCsv(a, x[0]));
}

test "scalarCanNeedQuote: only a delimiter a number could contain forces the scan" {
    for ([_]u8{ ',', ';', '\t', '|', '#', '^' }) |d| try std.testing.expect(!scalarCanNeedQuote(d));
    for ([_]u8{ '0', '9', '+', '-', '.', ':', 'e', 'E', ' ', '"', '\n', '\r' }) |d| {
        try std.testing.expect(scalarCanNeedQuote(d));
    }
}

test "scanRecord: a newline inside a quoted field stays in the value" {
    const data = "1,\"line A\nline B\"\n2,plain\n";
    const r1 = scanRecord(data, 0, ',');
    try std.testing.expectEqualStrings("1,\"line A\nline B\"", r1.line);
    const r2 = scanRecord(data, r1.next, ',');
    try std.testing.expectEqualStrings("2,plain", r2.line);
    try std.testing.expectEqual(data.len, r2.next);

    const esc = "a,\"he said \"\"hi\"\"\nand left\"\n";
    try std.testing.expectEqualStrings("a,\"he said \"\"hi\"\"\nand left\"", scanRecord(esc, 0, ',').line);

    try std.testing.expectEqualStrings("x,y", scanRecord("x,y\r\n", 0, ',').line);
    try std.testing.expectEqualStrings("x,y", scanRecord("x,y", 0, ',').line);
}

test "quotesOpen / scanQuotes drive the continuation and split decisions" {
    try std.testing.expect(quotesOpen("1,\"line A", ',', false));
    try std.testing.expect(!quotesOpen("1,\"line A\"", ',', false));
    try std.testing.expect(!quotesOpen("plain,row", ',', false));
    try std.testing.expect(!quotesOpen("a,\"he said \"\"hi\"\"\"", ',', false));
    try std.testing.expect(quotesOpen("still inside", ',', true));
    try std.testing.expect(!quotesOpen("end\",2", ',', true));
    try std.testing.expect(quotesOpen("end\",\"again", ',', true));
    try std.testing.expect(quotesOpen("a \"\"quoted\"\" word", ',', true));

    try std.testing.expect((try MappedCsv.scanQuotes("1,\"a\nb\"\n", .{}, 1)) == .quoted_newlines);
    try std.testing.expect((try MappedCsv.scanQuotes("1,\"a b\"\n2,c\n", .{}, 1)) == .quotes);
    try std.testing.expect((try MappedCsv.scanQuotes("1,a\n2,b\n", .{}, 1)) == .none);
}

test "CsvReader reads every member of a multi-member .csv.gz, as pigz and an append write it" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var file: std.Io.Writer.Allocating = .init(a);
    for ([_][]const u8{ "id,name\n1,alpha\n", "2,beta\n" }) |part| {
        const gz = try deflate.Deflate.init(std.testing.allocator, &file.writer, .{});
        defer gz.deinit(std.testing.allocator);
        try gz.interface.writeAll(part);
        try gz.finish();
    }
    try tmp.dir.writeFile(.{ .sub_path = "two.csv.gz", .data = file.written() });
    const path = try tmp.dir.realpathAlloc(a, "two.csv.gz");
    const r = try CsvReader.open(a, path, .{});
    defer r.close();
    var ids = std.array_list.Managed(i64).init(a);
    var names = std.array_list.Managed([]const u8).init(a);
    while (try r.next(a)) |b| {
        for (0..b.len) |i| {
            try ids.append(b.columns[0].getValue(i).int);
            try names.append(b.columns[1].getValue(i).string);
        }
    }
    try std.testing.expectEqualSlices(i64, &.{ 1, 2 }, ids.items);
    try std.testing.expectEqual(@as(usize, 2), names.items.len);
    try std.testing.expectEqualStrings("alpha", names.items[0]);
    try std.testing.expectEqualStrings("beta", names.items[1]);
}

test "splitInto: delimiter bitmask across chunk edges, missing and extra fields refused, a projection" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const S = types.Type.init(.string).asNullable();
    const I = types.Type.init(.int).asNullable();

    var bs = [_]column.Builder{ column.Builder.init(a, I), column.Builder.init(a, S), column.Builder.init(a, S), column.Builder.init(a, I) };
    try splitInto(a, "12345678901,abcdefghijklmnopqrstu,vwxyzABCDEFGHIJKLMNOP,42", &bs, .{}, null);
    try splitInto(a, "7,x,,", &bs, .{}, null);
    try splitInto(a, "8,\"q,\"\"t\"\"\",,9", &bs, .{}, null);
    var extra = [_]column.Builder{ column.Builder.init(a, I), column.Builder.init(a, S), column.Builder.init(a, S), column.Builder.init(a, I) };
    try std.testing.expectError(error.CsvRaggedRow, splitInto(a, "12345678901,abcdefghijklmnopqrstu,vwxyzABCDEFGHIJKLMNOP,42,extra,more", &extra, .{}, null));
    try std.testing.expectError(error.CsvRaggedRow, splitInto(a, "7,x", &extra, .{}, null));
    const c0 = try bs[0].finish();
    const c1 = try bs[1].finish();
    const c2 = try bs[2].finish();
    const c3 = try bs[3].finish();
    try std.testing.expectEqual(@as(i64, 12345678901), c0.getValue(0).int);
    try std.testing.expectEqualStrings("abcdefghijklmnopqrstu", c1.getValue(0).string);
    try std.testing.expectEqualStrings("vwxyzABCDEFGHIJKLMNOP", c2.getValue(0).string);
    try std.testing.expectEqual(@as(i64, 42), c3.getValue(0).int);
    try std.testing.expect(c2.getValue(1).isNull() and c3.getValue(1).isNull());
    try std.testing.expectEqualStrings("q,\"t\"", c1.getValue(2).string);
    try std.testing.expect(c2.getValue(2).isNull());
    try std.testing.expectEqual(@as(i64, 9), c3.getValue(2).int);

    const full = types.Schema{ .fields = &.{ .{ .name = "a", .ty = I }, .{ .name = "b", .ty = S }, .{ .name = "c", .ty = S }, .{ .name = "d", .ty = I } } };
    const p = (try Projection.of(a, full, &.{ "d", "b" })).?;
    try std.testing.expectEqualStrings("b", p.schema.fields[0].name);
    var ps = [_]column.Builder{ column.Builder.init(a, S), column.Builder.init(a, I) };
    try splitInto(a, "not-an-int,bee,\"skipped \"\"x\"\"\",5", &ps, .{}, p.slot);
    try splitInto(a, "x,b2,c,6", &ps, .{}, p.slot);
    const pb = try ps[0].finish();
    const pd = try ps[1].finish();
    try std.testing.expectEqualStrings("bee", pb.getValue(0).string);
    try std.testing.expectEqual(@as(i64, 6), pd.getValue(1).int);
    try std.testing.expect((try Projection.of(a, full, &.{ "a", "b", "c", "d" })) == null);
    const none = (try Projection.of(a, full, &.{"zz"})).?;
    try std.testing.expectEqualStrings("a", none.schema.fields[0].name);
    try std.testing.expect(none.blind and none.schema.fields[0].ty.nullable);
    for (none.slot) |sl| try std.testing.expectEqual(@as(i16, -1), sl);
    var nb = [_]column.Builder{column.Builder.init(a, none.schema.fields[0].ty)};
    try splitInto(a, "not-an-int,b,c,d", &nb, .{}, none.slot);
    try std.testing.expectEqual(@as(usize, 0), nb[0].rows);
}

test "a header's quoted names lose their quotes and may hold the delimiter" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const fields = try headerFields(ar.allocator(), "\"Valor Total\",\"a,b\", c ,\"x\"\"y\",", .{});
    try std.testing.expectEqual(@as(usize, 5), fields.len);
    for ([_][]const u8{ "Valor Total", "a,b", "c", "x\"y", "" }, fields) |want, f| try std.testing.expectEqualStrings(want, f.name);
}

test "header = false numbers the columns and reads the first record as a row; a comment is passed over anywhere, quotes and all, by the serial and the mapped reader alike" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Case = struct { name: []const u8, data: []const u8, d: Dialect, want: []const u8 };
    const cases = [_]Case{
        .{ .name = "feed.csv", .data = "\xef\xbb\xbf##,,\n# Format: x,\"open\n10.0.0.0/8,BR,SP\n# mid\n10.1.0.0/16,US,\n", .d = .{ .header = false, .comment = '#' }, .want = "column1|column2|column3|10.0.0.0/8|BR|SP|10.1.0.0/16|US|NULL|" },
        .{ .name = "named.csv", .data = "# top\nid,v\n1,a\n#x,\"y\n2,b\n", .d = .{ .comment = '#' }, .want = "id|v|1|a|2|b|" },
        .{ .name = "bare.csv", .data = "1,a\n2,b\n", .d = .{ .header = false }, .want = "column1|column2|1|a|2|b|" },
        .{ .name = "hash.csv", .data = "id,v\n#1,a\n2,b\n", .d = .{}, .want = "id|v|#1|a|2|b|" },
    };
    for (cases) |c| {
        try tmp.dir.writeFile(.{ .sub_path = c.name, .data = c.data });
        const path = try std.fs.path.join(a, &.{ try tmp.dir.realpathAlloc(a, "."), c.name });
        const r = try CsvReader.open(a, path, c.d);
        defer r.close();
        const m = try MappedCsv.open(a, path, c.d, 4);
        defer m.close();
        for ([_]driver.Source{ r.source(), try m.lane(a, 0, 1, &m.schema) }, [_]types.Schema{ r.schema, m.schema }) |src, sch| {
            var out = std.array_list.Managed(u8).init(a);
            for (sch.fields) |f| try out.writer().print("{s}|", .{f.name});
            while (try src.next(a)) |b| for (0..b.len) |i| for (b.columns) |col| {
                const v = col.getValue(i);
                try out.writer().print("{s}|", .{if (v.isNull()) "NULL" else try eval.valueToString(a, v)});
            };
            std.testing.expectEqualStrings(c.want, out.items) catch |e| {
                std.debug.print("{s}\n", .{c.name});
                return e;
            };
        }
    }
}

test "a file of several scan windows is found quote-free, quoted or holding a quoted newline whatever window holds the quote and however many threads search it" {
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    const a = ar.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realpathAlloc(a, ".");
    const path = try std.fs.path.join(a, &.{ base, "w.csv" });
    var plain = std.array_list.Managed(u8).init(a);
    try plain.appendSlice("id,s\n");
    while (plain.items.len < 3 * MappedCsv.scan_window + 4096) try plain.writer().print("{d},abcdefghij\n", .{plain.items.len});
    const Case = struct { row: []const u8, first: bool, quote_free: bool, quoted_newlines: bool };
    for ([_]Case{
        .{ .row = "", .first = false, .quote_free = true, .quoted_newlines = false },
        .{ .row = "1,\"x,y\"\n", .first = false, .quote_free = false, .quoted_newlines = false },
        .{ .row = "1,\"x\ny\"\n", .first = false, .quote_free = false, .quoted_newlines = true },
        .{ .row = "1,\"x,y\"\n", .first = true, .quote_free = false, .quoted_newlines = false },
        .{ .row = "1,\"x\ny\"\n", .first = true, .quote_free = false, .quoted_newlines = true },
    }) |c| {
        var data = std.array_list.Managed(u8).init(a);
        if (c.first) {
            try data.appendSlice("id,s\n");
            try data.appendSlice(c.row);
            try data.appendSlice(plain.items["id,s\n".len..]);
        } else {
            try data.appendSlice(plain.items);
            try data.appendSlice(c.row);
        }
        try tmp.dir.writeFile(.{ .sub_path = "w.csv", .data = data.items });
        for ([_]usize{ 1, 4 }) |threads| {
            const m = try MappedCsv.open(a, path, .{}, threads);
            defer m.close();
            try std.testing.expectEqual(c.quote_free, m.quote_free);
            try std.testing.expectEqual(c.quoted_newlines, m.quoted_newlines);
        }
    }
}

/// The dialect a fuzz input's first byte picks: delimiter, header, comment byte,
/// encoding and whether the read projects its first column; the rest is the file.
fn fuzzDialect(ctl: u8) Dialect {
    return .{
        .delim = ",;\t|"[ctl & 3],
        .header = ctl & 4 == 0,
        .comment = if (ctl & 8 != 0) '#' else null,
        .encoding = ([_]Encoding{ .utf8, .utf8, .latin1, .cp1252 })[(ctl >> 4) & 3],
    };
}

fn fuzzDrain(src: anytype, a: std.mem.Allocator) void {
    while (src.next(a) catch return) |b| for (b.columns) |c| {
        for (0..b.len) |i| _ = c.getValue(i);
    };
}

/// Both readers on one input: the streaming one through a read buffer of a few bytes,
/// so every record crosses its edge, and the mapped one whole and cut into lanes as
/// the parallel read cuts a file without quoted newlines.
fn fuzzCsv(_: void, input: []const u8) anyerror!void {
    const ctl: u8 = if (input.len > 0) input[0] else 0;
    const body = if (input.len > 0) input[1..] else input;
    const d = fuzzDialect(ctl);
    const project = ctl & 64 != 0;
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();

    serial: {
        const buf = try a.alloc(u8, 16 + (ctl >> 7) * 48);
        const calls = [_]std.testing.Reader.Call{.{ .buffer = body }};
        var tr = std.testing.Reader.init(buf, &calls);
        tr.artificial_limit = .limited(7);
        const s = try a.create(Stream);
        s.* = .{ .reader = &tr.interface, .name = "fuzz.csv", .arena = a, .backend = .{ .borrowed = undefined } };
        const r = CsvReader.openStream(a, s, d) catch break :serial;
        if (project and r.schema.fields.len > 0) r.project(&.{r.schema.fields[0].name}) catch break :serial;
        if (ctl & 32 != 0) {
            const sp = try Spans.open(a, r);
            fuzzDrain(sp, a);
        } else fuzzDrain(r, a);
    }

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(.{ .sub_path = "f.csv", .data = body });
    const path = try tmp.dir.realpathAlloc(a, "f.csv");
    const m = MappedCsv.open(a, path, d, 1) catch return;
    defer m.close();
    if (project and m.schema.fields.len > 0) m.project(a, &.{m.schema.fields[0].name}) catch return;
    const lanes: usize = if (m.quoted_newlines) 1 else 3;
    for (0..lanes) |i| {
        var sr = m.reader(i, lanes, &m.schema);
        fuzzDrain(&sr, a);
    }
}

const fuzzCsv_corpus = [_][]const u8{
    "\x00id,name,amount,day\n1,ana,10.5,2026-01-02\n2,\"b,o\"\"b\",-3,2026-02-03\n3,,7,\n",
    "\x00a,b,c\r\n\"x\ny\",2,3\r\n4,\"5\",\"\"\r\n",
    "\x05a;b\n1;\"q;q\"\n#c\n2;x\n",
    "\x0a#note\nx\ty\n1\t2\n# mid\n3\t4\n",
    "\x24\xef\xbb\xbfh\n\n007\n+1\n",
    "\x23a|b\n\xe9|\x80\n",
    "\x00one\n\n\n2\n",
    "\x40a,b\n12\" pipe,2\n\"open,3\n",
};

const fuzzCsv_dict = [_][]const u8{ "\"", "\"\"", ",", ";", "\t", "|", "\n", "\r\n", "\r", "#", "\xef\xbb\xbf", "\xff", "\xc3", "1", "-", ".", "2026-01-01", "e", "  " };

test "fuzz: csv readers survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzCsv, .{ .corpus = &fuzzCsv_corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzCsv, &fuzzCsv_corpus);
    try @import("../testing/fuzzutil.zig").poundText(fuzzCsv, &fuzzCsv_corpus, &fuzzCsv_dict);
}
