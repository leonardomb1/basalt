//! What a request cost, for `EXPLAIN ANALYZE`: a source or a connection wrapped so
//! the time and rows of what it sends land on the request the profile recorded. Only
//! a profiled run wraps anything. A scan that claims its request keeps its own figures,
//! so these count for the requests no scan claimed.

const std = @import("std");
const Batch = @import("../../exec/batch.zig").Batch;
const Profile = @import("../../exec/profile.zig").Profile;
const Request = @import("../../exec/profile.zig").Request;
const driver = @import("../../exec/driver.zig");
const sql = @import("../../db/sql.zig");
const types = @import("../../lang/types.zig");

fn since(t0: ?std.time.Instant) u64 {
    const s = t0 orelse return 0;
    return (std.time.Instant.now() catch return 0).since(s);
}

pub const Clock = struct {
    t0: ?std.time.Instant,

    pub fn start() Clock {
        return .{ .t0 = std.time.Instant.now() catch null };
    }

    pub fn ns(self: Clock) u64 {
        return since(self.t0);
    }
};

const TimedSource = struct {
    inner: driver.Source,
    req: *Request,

    const vtable = driver.Source.VTable{ .schema = vtSchema, .next = vtNext, .close = vtClose };

    fn vtSchema(ptr: *anyopaque) types.Schema {
        const self: *TimedSource = @ptrCast(@alignCast(ptr));
        return self.inner.schema();
    }

    fn vtNext(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *TimedSource = @ptrCast(@alignCast(ptr));
        const clock = Clock.start();
        const b = try self.inner.next(arena);
        self.req.ns += clock.ns();
        self.req.calls += 1;
        if (b) |x| self.req.rows += x.len;
        return b;
    }

    /// Touches no request: a statement's sources close after its report is printed
    /// and its profile freed.
    fn vtClose(ptr: *anyopaque) void {
        const self: *TimedSource = @ptrCast(@alignCast(ptr));
        self.inner.close();
    }
};

/// `inner` with its pulls counted on `req`, which `open_ns` went to opening; `inner`
/// itself without a request. The opening is kept apart too, for the scan that claims
/// the request: a query the source answers whole (an aggregate it runs) is waited on
/// as the source opens, before its scan pulls a row.
pub fn source(arena: std.mem.Allocator, inner: driver.Source, req: ?*Request, open_ns: u64) !driver.Source {
    const r = req orelse return inner;
    r.ns += open_ns;
    r.open_ns += open_ns;
    const t = try arena.create(TimedSource);
    t.* = .{ .inner = inner, .req = r };
    return .{ .ptr = t, .vtable = &TimedSource.vtable, .stop = inner.stop };
}

const TimedConn = struct {
    inner: sql.Conn,
    prof: *Profile,
    label: []const u8,
    connect_ns: u64,
    /// `inner` was closed already, by the cursor a failed wrap had to close: the
    /// caller's close must not close it again, nor its last error or rerun read it.
    gone: bool = false,

    const vtable = sql.Conn.VTable{ .queryCursor = vtQuery, .exec = vtExec, .close = vtClose, .last_error = vtLastError, .rerun = vtRerun };

    fn vtRerun(ptr: *anyopaque) bool {
        const self: *TimedConn = @ptrCast(@alignCast(ptr));
        if (self.gone) return false;
        return self.inner.rerunnable();
    }

    fn vtQuery(ptr: *anyopaque, q: []const u8) anyerror!sql.Cursor {
        const self: *TimedConn = @ptrCast(@alignCast(ptr));
        const req = try self.prof.request(.lookup, self.label, q);
        req.ns = self.connect_ns;
        self.connect_ns = 0;
        const clock = Clock.start();
        const cur = try self.inner.queryCursor(q);
        req.ns += clock.ns();
        const t = self.prof.gpa.create(TimedCursor) catch |e| {
            cur.close();
            self.gone = true;
            return e;
        };
        t.* = .{ .inner = cur, .req = req, .conn = self };
        return .{ .ptr = t, .vtable = &TimedCursor.vtable };
    }

    fn vtExec(ptr: *anyopaque, q: []const u8) anyerror!void {
        const self: *TimedConn = @ptrCast(@alignCast(ptr));
        return self.inner.exec(q);
    }

    fn vtClose(ptr: *anyopaque) void {
        const self: *TimedConn = @ptrCast(@alignCast(ptr));
        if (!self.gone) self.inner.close();
        self.prof.gpa.destroy(self);
    }

    fn vtLastError(ptr: *anyopaque) []const u8 {
        const self: *TimedConn = @ptrCast(@alignCast(ptr));
        if (self.gone) return "";
        return self.inner.lastError();
    }
};

const TimedCursor = struct {
    inner: sql.Cursor,
    req: *Request,
    conn: *TimedConn,

    const vtable = sql.Cursor.VTable{ .schema = vtSchema, .nextBatch = vtNext, .close = vtClose, .last_error = vtLastError };

    fn vtSchema(ptr: *anyopaque) types.Schema {
        const self: *TimedCursor = @ptrCast(@alignCast(ptr));
        return self.inner.schema();
    }

    fn vtNext(ptr: *anyopaque, arena: std.mem.Allocator) anyerror!?Batch {
        const self: *TimedCursor = @ptrCast(@alignCast(ptr));
        const clock = Clock.start();
        const b = try self.inner.nextBatch(arena);
        self.req.ns += clock.ns();
        self.req.calls += 1;
        if (b) |x| self.req.rows += x.len;
        return b;
    }

    /// A cursor consumes its connection, so closing it ends the wrapper of both.
    fn vtClose(ptr: *anyopaque) void {
        const self: *TimedCursor = @ptrCast(@alignCast(ptr));
        const gpa = self.conn.prof.gpa;
        self.inner.close();
        gpa.destroy(self.conn);
        gpa.destroy(self);
    }

    fn vtLastError(ptr: *anyopaque) []const u8 {
        const self: *TimedCursor = @ptrCast(@alignCast(ptr));
        return self.inner.lastError();
    }
};

/// `conn`, one query per connection, each recorded on `prof` as a lookup named
/// `label` as it goes out, `connect_ns` counted on the first. `label` must outlive it.
pub fn lookups(prof: *Profile, conn: sql.Conn, label: []const u8, connect_ns: u64) !sql.Conn {
    const t = prof.gpa.create(TimedConn) catch |e| {
        conn.close();
        return e;
    };
    t.* = .{ .inner = conn, .prof = prof, .label = label, .connect_ns = connect_ns };
    return .{ .ptr = t, .vtable = &TimedConn.vtable };
}

/// A test connection counting its closes; its cursor's close closes it, as every
/// driver's does.
const CountingConn = struct {
    closes: u32 = 0,

    const conn_vtable = sql.Conn.VTable{ .queryCursor = query, .exec = exec, .close = close, .last_error = lastError, .rerun = rerun };

    fn lastError(p: *anyopaque) []const u8 {
        const self: *CountingConn = @ptrCast(@alignCast(p));
        std.debug.assert(self.closes == 0);
        return "";
    }
    fn rerun(p: *anyopaque) bool {
        const self: *CountingConn = @ptrCast(@alignCast(p));
        std.debug.assert(self.closes == 0);
        return false;
    }
    const cursor_vtable = sql.Cursor.VTable{ .schema = schema, .nextBatch = next, .close = close };

    fn query(p: *anyopaque, _: []const u8) anyerror!sql.Cursor {
        return .{ .ptr = p, .vtable = &cursor_vtable };
    }
    fn exec(_: *anyopaque, _: []const u8) anyerror!void {}
    fn close(p: *anyopaque) void {
        const self: *CountingConn = @ptrCast(@alignCast(p));
        self.closes += 1;
    }
    fn schema(_: *anyopaque) types.Schema {
        return .{ .fields = &.{} };
    }
    fn next(_: *anyopaque, _: std.mem.Allocator) anyerror!?Batch {
        return null;
    }

    /// One lookup as a caller makes it: the connection closed by its cursor, or by the
    /// caller when the query fails; either way exactly once.
    fn lookupOnce(gpa: std.mem.Allocator, self: *CountingConn) !void {
        self.closes = 0;
        defer std.debug.assert(self.closes == 1);
        var prof = Profile.init(gpa);
        defer prof.deinit();
        const conn = try lookups(&prof, .{ .ptr = self, .vtable = &conn_vtable }, "lookup", 0);
        const cur = conn.queryCursor("SELECT 1") catch |e| {
            const closes = self.closes;
            _ = conn.lastError();
            _ = conn.rerunnable();
            std.debug.assert(self.closes == closes);
            conn.close();
            return e;
        };
        cur.close();
    }
};

test "a lookup closes its connection exactly once, whichever allocation fails" {
    var c = CountingConn{};
    try std.testing.checkAllAllocationFailures(std.testing.allocator, CountingConn.lookupOnce, .{&c});
}
