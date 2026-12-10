//! The Avro files an Iceberg commit writes, a manifest and a manifest list, in the
//! schemas the spec gives them (field ids and all, v2 or v3) and with the header
//! metadata a reader looks for (`schema`, `partition-spec`, `format-version`,
//! `content`; `snapshot-id`, `sequence-number` on a manifest list). One block,
//! uncompressed: a manifest is small, and every reader takes the `null` codec.
//! Encoding is Avro's binary encoding: zigzag varint longs and ints, length-prefixed
//! bytes and strings, a union's branch index before its value, an array's items in
//! one counted block ended by a zero count.

const std = @import("std");
const varint = @import("../../base/varint.zig");
const testing = std.testing;

pub const Enc = struct {
    out: *std.array_list.Managed(u8),

    pub fn long(e: Enc, v: i64) !void {
        try varint.write(e.out, varint.zigzag(v));
    }

    pub fn bytes(e: Enc, b: []const u8) !void {
        try e.long(@intCast(b.len));
        try e.out.appendSlice(b);
    }

    pub fn boolean(e: Enc, b: bool) !void {
        try e.out.append(@intFromBool(b));
    }

    /// A `["null", T]` union's null branch.
    pub fn none(e: Enc) !void {
        try e.long(0);
    }

    /// A `["null", T]` union's value branch; the value follows.
    pub fn some(e: Enc) !void {
        try e.long(1);
    }

    /// An array's (or map's) one block of `n` items, which follow, then its end.
    pub fn block(e: Enc, n: usize) !void {
        if (n > 0) try e.long(@intCast(n));
    }

    pub fn end(e: Enc) !void {
        try e.long(0);
    }
};

/// An object container file of `count` records (`body`, encoded) under schema
/// `schema`, with `meta` beside `avro.schema` and `avro.codec` in its header.
pub fn container(arena: std.mem.Allocator, schema: []const u8, meta: []const [2][]const u8, count: usize, body: []const u8) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    const e = Enc{ .out = &out };
    try out.appendSlice("Obj\x01");
    try e.block(meta.len + 2);
    try e.bytes("avro.schema");
    try e.bytes(schema);
    try e.bytes("avro.codec");
    try e.bytes("null");
    for (meta) |kv| {
        try e.bytes(kv[0]);
        try e.bytes(kv[1]);
    }
    try e.end();
    var sync: [16]u8 = undefined;
    std.crypto.random.bytes(&sync);
    try out.appendSlice(&sync);
    if (count > 0) {
        try e.long(@intCast(count));
        try e.long(@intCast(body.len));
        try out.appendSlice(body);
        try out.appendSlice(&sync);
    }
    return out.items;
}

/// A manifest list's schema (`manifest_file`), v2 or v3 (which adds `first_row_id`).
pub fn manifestListSchema(v3: bool) []const u8 {
    return if (v3) manifest_list_v2_head ++ manifest_list_v3_tail else manifest_list_v2_head ++ "]}";
}

const manifest_list_v2_head =
    \\{"type":"record","name":"manifest_file","fields":[
    \\{"name":"manifest_path","type":"string","doc":"Location URI with FS scheme","field-id":500},
    \\{"name":"manifest_length","type":"long","doc":"Total file size in bytes","field-id":501},
    \\{"name":"partition_spec_id","type":"int","doc":"Spec ID used to write","field-id":502},
    \\{"name":"content","type":"int","doc":"Contents of the manifest: 0=data, 1=deletes","field-id":517},
    \\{"name":"sequence_number","type":"long","doc":"Sequence number when the manifest was added","field-id":515},
    \\{"name":"min_sequence_number","type":"long","doc":"Lowest sequence number in the manifest","field-id":516},
    \\{"name":"added_snapshot_id","type":"long","doc":"Snapshot ID that added the manifest","field-id":503},
    \\{"name":"added_files_count","type":"int","doc":"Added entry count","field-id":504},
    \\{"name":"existing_files_count","type":"int","doc":"Existing entry count","field-id":505},
    \\{"name":"deleted_files_count","type":"int","doc":"Deleted entry count","field-id":506},
    \\{"name":"added_rows_count","type":"long","doc":"Added rows count","field-id":512},
    \\{"name":"existing_rows_count","type":"long","doc":"Existing rows count","field-id":513},
    \\{"name":"deleted_rows_count","type":"long","doc":"Deleted rows count","field-id":514},
    \\{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[
    \\{"name":"contains_null","type":"boolean","doc":"True if any file has a null partition value","field-id":509},
    \\{"name":"contains_nan","type":["null","boolean"],"doc":"True if any file has a nan partition value","default":null,"field-id":518},
    \\{"name":"lower_bound","type":["null","bytes"],"doc":"Partition lower bound for all files","default":null,"field-id":510},
    \\{"name":"upper_bound","type":["null","bytes"],"doc":"Partition upper bound for all files","default":null,"field-id":511}]},
    \\"element-id":508}],"doc":"Summary for each partition","default":null,"field-id":507},
    \\{"name":"key_metadata","type":["null","bytes"],"doc":"Encryption key metadata blob","default":null,"field-id":519}
;

const manifest_list_v3_tail =
    \\,{"name":"first_row_id","type":["null","long"],"doc":"Starting row ID to assign to new rows in ADDED data files","default":null,"field-id":520}]}
;

/// A manifest's entry schema (`manifest_entry`), its `partition` record's fields
/// given as Avro field JSON, v2 or v3 (which adds a data file's row lineage and a
/// deletion vector's place).
pub fn manifestSchema(arena: std.mem.Allocator, partition_fields: []const []const u8, v3: bool) ![]const u8 {
    var out = std.array_list.Managed(u8).init(arena);
    try out.appendSlice(entry_head);
    for (partition_fields, 0..) |f, i| {
        if (i > 0) try out.append(',');
        try out.appendSlice(f);
    }
    try out.appendSlice(entry_mid);
    if (v3) try out.appendSlice(entry_v3);
    try out.appendSlice("]},\"field-id\":2}]}");
    return out.items;
}

const entry_head =
    \\{"type":"record","name":"manifest_entry","fields":[
    \\{"name":"status","type":"int","field-id":0},
    \\{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
    \\{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
    \\{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
    \\{"name":"data_file","type":{"type":"record","name":"r2","fields":[
    \\{"name":"content","type":"int","doc":"Contents of the file: 0=data, 1=position deletes, 2=equality deletes","field-id":134},
    \\{"name":"file_path","type":"string","doc":"Location URI with FS scheme","field-id":100},
    \\{"name":"file_format","type":"string","doc":"File format name: avro, orc, or parquet","field-id":101},
    \\{"name":"partition","type":{"type":"record","name":"r102","fields":[
;

const entry_mid =
    \\]},"doc":"Partition data tuple, schema based on the partition spec","field-id":102},
    \\{"name":"record_count","type":"long","doc":"Number of records in the file","field-id":103},
    \\{"name":"file_size_in_bytes","type":"long","doc":"Total file size in bytes","field-id":104},
    \\{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"logicalType":"map"}],"doc":"Map of column id to total size on disk","default":null,"field-id":108},
    \\{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"logicalType":"map"}],"doc":"Map of column id to total count, including null and NaN","default":null,"field-id":109},
    \\{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"logicalType":"map"}],"doc":"Map of column id to null value count","default":null,"field-id":110},
    \\{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"logicalType":"map"}],"doc":"Map of column id to number of NaN values in the column","default":null,"field-id":137},
    \\{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"logicalType":"map"}],"doc":"Map of column id to lower bound","default":null,"field-id":125},
    \\{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"logicalType":"map"}],"doc":"Map of column id to upper bound","default":null,"field-id":128},
    \\{"name":"key_metadata","type":["null","bytes"],"doc":"Encryption key metadata blob","default":null,"field-id":131},
    \\{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"doc":"Splittable offsets","default":null,"field-id":132},
    \\{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"doc":"Equality comparison field IDs","default":null,"field-id":135},
    \\{"name":"sort_order_id","type":["null","int"],"doc":"Sort order ID","default":null,"field-id":140}
;

const entry_v3 =
    \\,{"name":"first_row_id","type":["null","long"],"doc":"Starting row ID to assign to new rows","default":null,"field-id":142},
    \\{"name":"referenced_data_file","type":["null","string"],"doc":"Fully qualified location of a data file that all deletes reference","default":null,"field-id":143},
    \\{"name":"content_offset","type":["null","long"],"doc":"The offset in the file where the content starts","default":null,"field-id":144},
    \\{"name":"content_size_in_bytes","type":["null","long"],"doc":"The length of a referenced content stored in the file","default":null,"field-id":145}
;

test "iceberg_avro: a container of one record reads back through basalt's Avro reader" {
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    var body = std.array_list.Managed(u8).init(a);
    const e = Enc{ .out = &body };
    try e.bytes("s3://b/t/metadata/m.avro");
    try e.long(1234);
    try e.long(0);
    try e.long(0);
    try e.long(7);
    try e.long(7);
    try e.long(-42);
    for ([_]i64{ 1, 0, 0, 10, 0, 0 }) |x| try e.long(x);
    try e.none();
    try e.none();
    const file = try container(a, manifestListSchema(false), &.{.{ "format-version", "2" }}, 1, body.items);
    var in = std.Io.Reader.fixed(file);
    const r = try @import("../avro/read.zig").Reader.open(a, testing.allocator, &in, .{});
    defer r.close();
    const b = (try r.next(a)).?;
    try testing.expectEqual(@as(usize, 1), b.len);
    try testing.expectEqualStrings("s3://b/t/metadata/m.avro", b.columns[0].getValue(0).string);
    try testing.expectEqual(@as(i64, -42), b.columns[6].getValue(0).int);
    try testing.expectEqual(@as(i64, 10), b.columns[10].getValue(0).int);
    try testing.expect(b.columns[13].getValue(0) == .null);
}
