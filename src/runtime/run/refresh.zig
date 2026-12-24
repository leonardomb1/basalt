//! `REFRESH MATERIALIZED VIEW`: has the store's copies made or renewed
//! (`store/copies_refresh.zig`) and answers a row a view, as a query's rows are.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const column = @import("../../exec/column.zig");
const copies = @import("../../store/copies.zig");
const copies_refresh = @import("../../store/copies_refresh.zig");
const msgfmt = @import("../../base/msgfmt.zig");
const types = @import("../../lang/types.zig");
const Env = @import("../env.zig").Env;
const SinkGuard = @import("../../exec/guard.zig").SinkGuard;
const Stats = @import("../env.zig").Stats;
const Value = @import("../../exec/value.zig").Value;
const openSink = @import("../connect.zig").openSink;
const planErr = @import("../env.zig").planErr;

const fields = [_]types.Schema.Field{
    .{ .name = "name", .ty = types.Type.init(.string) },
    .{ .name = "outcome", .ty = types.Type.init(.string) },
    .{ .name = "bytes", .ty = types.Type.init(.int) },
    .{ .name = "files", .ty = types.Type.init(.int) },
    .{ .name = "seconds", .ty = types.Type.init(.float) },
    .{ .name = "checked_at", .ty = types.Type.init(.timestamp).asNullable() },
    .{ .name = "reason", .ty = types.Type.init(.string).asNullable() },
};

pub fn runRefresh(env: *Env, r: ast.Refresh, stats: *Stats) !void {
    errdefer env.diag.stamp(r.pos);
    const a = env.arena;
    const views = try a.alloc(copies_refresh.View, r.views.len);
    for (r.views, views) |v, *o| o.* = .{ .name = v.name, .path = v.copied.path, .every_ms = v.copied.every_ms };
    const rows = copies_refresh.refresh(a, views, r.declared) catch |e| return switch (e) {
        error.NoStore => planErr(env.diag, "REFRESH MATERIALIZED VIEW needs a store to keep the copies in: it runs in a kernel started `basalt kernel --store DIR --store-write`"),
        error.StoreReadOnly => planErr(env.diag, "REFRESH MATERIALIZED VIEW writes the store, which this kernel only reads; it runs in the one started with `--store-write` too"),
        error.Aborted, error.OutOfMemory => |x| x,
        else => |x| planErr(env.diag, try msgfmt.allocPrint(a, "could not write the store `{s}` ({s})", .{ copies.dirPath() orelse "", @errorName(x) })),
    };
    copies.forget();

    var cols: [fields.len]column.Builder = undefined;
    for (&cols, fields) |*c, f| c.* = column.Builder.init(a, f.ty);
    for (rows) |x| {
        const cells = [fields.len]Value{
            .{ .string = x.name },
            .{ .string = @tagName(x.outcome) },
            .{ .int = @intCast(x.bytes) },
            .{ .int = @intCast(x.files) },
            .{ .float = x.seconds },
            if (x.checked_ms) |ms| .{ .timestamp = ms * std.time.us_per_ms } else .null,
            if (x.reason) |w| .{ .string = w } else .null,
        };
        for (&cols, cells) |*c, v| try c.append(v);
    }
    const out = try a.alloc(column.Column, fields.len);
    for (out, &cols) |*o, *c| o.* = try c.finish();
    const schema = types.Schema{ .fields = &fields };
    var guard = SinkGuard.init(try openSink(env, .{ .connector = "stdout", .form = null, .target = "", .mode = .default }, schema));
    defer guard.abort();
    try guard.get().?.writeBatch(a, .{ .schema = &schema, .columns = out, .len = rows.len });
    try guard.close();
    stats.rows_out += rows.len;
}
