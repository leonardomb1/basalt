//! A shown result in a format whose file ends in an index: Parquet's footer, an
//! Excel workbook's zip directory. Its writer writes a file in the run's scratch
//! space (`--spill-dir`), which is copied to stdout whole when the result closes
//! and then removed, so stdout carries the same bytes `LOAD INTO` would write.

const std = @import("std");
const ast = @import("../../lang/ast.zig");
const types = @import("../../lang/types.zig");
const driver = @import("../../exec/driver.zig");
const Batch = @import("../../exec/batch.zig").Batch;
const analyze = @import("../analyze.zig");
const env_mod = @import("../env.zig");
const Env = env_mod.Env;
const formats_open = @import("formats_open.zig");
const FileFormat = analyze.FileFormat;

const FileOut = struct {
    inner: driver.Sink,
    path: []const u8,
    gpa: std.mem.Allocator,

    pub fn writeBatch(self: *FileOut, arena: std.mem.Allocator, b: Batch) !void {
        return self.inner.writeBatch(arena, b);
    }

    pub fn close(self: *FileOut) !void {
        defer self.done();
        try self.inner.close();
        const f = try std.fs.cwd().openFile(self.path, .{});
        defer f.close();
        const out = std.fs.File.stdout();
        var buf: [64 << 10]u8 = undefined;
        while (true) {
            const n = try f.read(&buf);
            if (n == 0) break;
            try out.writeAll(buf[0..n]);
        }
    }

    pub fn abort(self: *FileOut) void {
        self.inner.abort();
        self.done();
    }

    fn done(self: *FileOut) void {
        std.fs.cwd().deleteFile(self.path) catch {};
        self.gpa.free(self.path);
        self.gpa.destroy(self);
    }

    const vtable = driver.sinkVTable(FileOut);
};

/// The sink a result shown in `env.stdout_format`, a file format's name, writes to.
pub fn open(env: *Env, schema: types.Schema) !driver.Sink {
    const tag = std.meta.stringToEnum(FileFormat, @tagName(env.stdout_format)) orelse
        return env_mod.planErr(env.diag, try std.fmt.allocPrint(env.arena, "a result shown as {s} has no file writer", .{@tagName(env.stdout_format)}));
    const space = env.space orelse return env_mod.planErr(env.diag, "a Parquet or Excel result needs the run's scratch space, which this run has none of");
    const made = space.create(env.arena, "out") catch |e|
        return env_mod.planErrT(env.diag, e, try std.fmt.allocPrint(env.arena, "cannot make a file for the {s} result in the scratch space ({s})", .{ @tagName(tag), @errorName(e) }));
    made.file.close();
    const path = try std.fmt.allocPrint(env.gpa, "{s}.{s}", .{ made.path, @tagName(tag) });
    errdefer env.gpa.free(path);
    std.fs.cwd().rename(made.path, path) catch |e| {
        std.fs.cwd().deleteFile(made.path) catch {};
        return env_mod.planErrT(env.diag, e, try std.fmt.allocPrint(env.arena, "cannot make a file for the {s} result in the scratch space ({s})", .{ @tagName(tag), @errorName(e) }));
    };
    errdefer std.fs.cwd().deleteFile(path) catch {};
    const w = ast.Write{ .connector = "csv", .form = null, .target = path, .mode = .overwrite };
    var d = analyze.Diag{};
    const saved = env.write_opts;
    defer env.write_opts = saved;
    env.write_opts = analyze.writeOptions(env.arena, w, &.{}, &d) catch |e| return env_mod.aErr(env, &d, e);
    const inner = try formats_open.of(tag).write(env, w, schema, .truncate);
    const self = try env.gpa.create(FileOut);
    self.* = .{ .inner = inner, .path = path, .gpa = env.gpa };
    return .{ .ptr = self, .vtable = &FileOut.vtable };
}
