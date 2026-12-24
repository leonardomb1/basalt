//! Loopback HTTP/1.1 servers for tests: the scripted `FakeServer`, the ranged
//! `RangeServer`, and the listen, wake and request-reading steps hand-written test
//! servers share.

const std = @import("std");

/// A listener on 127.0.0.1 at a port the kernel picks.
pub fn listen(kernel_backlog: u31) !std.net.Server {
    const addr = try std.net.Address.parseIp("127.0.0.1", 0);
    return addr.listen(.{ .reuse_address = true, .kernel_backlog = kernel_backlog });
}

pub fn urlOf(arena: std.mem.Allocator, listener: *const std.net.Server, path: []const u8) ![]const u8 {
    return std.fmt.allocPrint(arena, "http://127.0.0.1:{d}{s}", .{ listener.listen_address.getPort(), path });
}

/// Wakes a server thread blocked in `accept` with a connection of its own, so a test
/// whose client never connected stops instead of hanging at the join.
pub fn wake(listener: *const std.net.Server) void {
    if (std.net.tcpConnectToAddress(listener.listen_address)) |c| c.close() else |_| {}
}

/// Reads into `head` until the blank line that ends a request's headers, `n` the
/// bytes read so far (some of the body, perhaps); returns where the headers end.
pub fn readHead(stream: std.net.Stream, head: []u8, n: *usize) !usize {
    while (true) {
        if (std.mem.indexOf(u8, head[0..n.*], "\r\n\r\n")) |at| return at + 4;
        if (n.* == head.len) return error.HeadTooLarge;
        const got = try stream.read(head[n.*..]);
        if (got == 0) return error.EndOfStream;
        n.* += got;
    }
}

/// The `Content-Length` a request head declares, 0 when it has none.
pub fn contentLength(head: []const u8) usize {
    var it = std.mem.splitSequence(u8, head, "\r\n");
    while (it.next()) |h| {
        const colon = std.mem.indexOfScalar(u8, h, ':') orelse continue;
        if (!std.ascii.eqlIgnoreCase(h[0..colon], "content-length")) continue;
        return std.fmt.parseInt(usize, std.mem.trim(u8, h[colon + 1 ..], " "), 10) catch 0;
    }
    return 0;
}

/// Makes the close of `stream` a reset rather than an end of stream.
fn resetOnClose(stream: std.net.Stream) void {
    const linger = extern struct { onoff: c_int, secs: c_int }{ .onoff = 1, .secs = 0 };
    std.posix.setsockopt(stream.handle, std.posix.SOL.SOCKET, std.posix.SO.LINGER, std.mem.asBytes(&linger)) catch {};
}

/// Set by a test once it is done with a `serveThenHang` server, so the hung
/// connection closes and the thread can be joined.
pub var hang_released = std.atomic.Value(bool).init(false);

/// Answers one connection per reply in `replies`, then accepts one more, reads its
/// request and never answers it until `hang_released` (or ~10s): a black-holed endpoint.
pub fn serveThenHang(listener: *std.net.Server, replies: []const []const u8) void {
    for (replies) |r| {
        const conn = listener.accept() catch return;
        defer conn.stream.close();
        var rb: [2048]u8 = undefined;
        _ = conn.stream.read(&rb) catch return;
        conn.stream.writeAll(r) catch return;
    }
    const conn = listener.accept() catch return;
    var rb: [2048]u8 = undefined;
    _ = conn.stream.read(&rb) catch return;
    var waited: usize = 0;
    while (!hang_released.load(.seq_cst) and waited < 500) : (waited += 1) std.Thread.sleep(20 * std.time.ns_per_ms);
    conn.stream.close();
}

/// Answers one request with `reply`, then holds the connection open, as a
/// keep-alive server does, until `hang_released` (or ten seconds).
pub fn answerThenHold(listener: *std.net.Server, reply: []const u8) void {
    const conn = listener.accept() catch return;
    defer conn.stream.close();
    var rb: [2048]u8 = undefined;
    _ = conn.stream.read(&rb) catch return;
    conn.stream.writeAll(reply) catch return;
    var waited: usize = 0;
    while (!hang_released.load(.seq_cst) and waited < 500) : (waited += 1) std.Thread.sleep(20 * std.time.ns_per_ms);
}

/// A scripted HTTP/1.1 server for request-path tests: each connection gets the next
/// reply, `null` resetting it unanswered; past the script every request gets a 418.
/// Request lines are recorded so a test can check what was replayed.
pub const FakeServer = struct {
    listener: std.net.Server,
    replies: []const ?[]const u8,
    thread: std.Thread = undefined,
    stopping: std.atomic.Value(bool) = .init(false),
    count: std.atomic.Value(usize) = .init(0),
    lines: [16][128]u8 = undefined,
    lens: [16]usize = .{0} ** 16,
    heads: [16][1024]u8 = undefined,
    head_lens: [16]usize = .{0} ** 16,

    pub fn start(self: *FakeServer, replies: []const ?[]const u8) !void {
        self.* = .{ .listener = try listen(128), .replies = replies };
        self.thread = try std.Thread.spawn(.{}, serve, .{self});
    }

    pub fn url(self: *FakeServer, arena: std.mem.Allocator, path: []const u8) ![]const u8 {
        return urlOf(arena, &self.listener, path);
    }

    /// A whole response: `status` like "503 Slow Down", `extra` header lines each
    /// ending in CRLF.
    pub fn reply(comptime status: []const u8, comptime extra: []const u8, comptime body: []const u8) []const u8 {
        return std.fmt.comptimePrint("HTTP/1.1 {s}\r\n{s}content-length: {d}\r\nconnection: close\r\n\r\n{s}", .{ status, extra, body.len, body });
    }

    pub fn requests(self: *FakeServer) usize {
        return self.count.load(.seq_cst);
    }

    pub fn line(self: *FakeServer, i: usize) []const u8 {
        return self.lines[i][0..self.lens[i]];
    }

    /// Request `i`'s head, its first 1 KiB, so a test can see which headers came.
    pub fn headOf(self: *FakeServer, i: usize) []const u8 {
        return self.heads[i][0..self.head_lens[i]];
    }

    pub fn stop(self: *FakeServer) void {
        self.stopping.store(true, .seq_cst);
        wake(&self.listener);
        self.thread.join();
        self.listener.deinit();
    }

    fn serve(self: *FakeServer) void {
        var i: usize = 0;
        while (true) : (i += 1) {
            const conn = self.listener.accept() catch return;
            defer conn.stream.close();
            if (self.stopping.load(.seq_cst)) return;
            self.record(conn.stream) catch continue;
            const next: ?[]const u8 = if (i < self.replies.len) self.replies[i] else reply("418 Unscripted", "", "");
            if (next) |text| {
                conn.stream.writeAll(text) catch {};
            } else {
                resetOnClose(conn.stream);
            }
        }
    }

    fn record(self: *FakeServer, stream: std.net.Stream) !void {
        var head: [8192]u8 = undefined;
        var n: usize = 0;
        const end = try readHead(stream, &head, &n);
        var left = contentLength(head[0..end]) -| (n - end);
        var sink: [4096]u8 = undefined;
        while (left > 0) {
            const got = try stream.read(sink[0..@min(sink.len, left)]);
            if (got == 0) return error.EndOfStream;
            left -= got;
        }
        const first = head[0 .. std.mem.indexOf(u8, head[0..end], "\r\n") orelse 0];
        const k = self.count.fetchAdd(1, .seq_cst);
        if (k < self.lines.len) {
            const len = @min(first.len, self.lines[k].len);
            @memcpy(self.lines[k][0..len], first[0..len]);
            self.lens[k] = len;
            const hl = @min(end, self.heads[k].len);
            @memcpy(self.heads[k][0..hl], head[0..hl]);
            self.head_lens[k] = hl;
        }
    }
};

/// A server, or a `CONNECT` proxy in front of one, that reads one client's TLS hello
/// and ends the handshake there as `how` says; a `quiet` one waits for the client to
/// give up.
pub const HelloServer = struct {
    listener: std.net.Server,
    how: How,
    proxy: bool,
    thread: std.Thread = undefined,

    pub const How = enum { close, reset, half_record, alert, quiet };

    pub fn start(self: *HelloServer, how: How, proxy: bool) !void {
        self.* = .{ .listener = try listen(4), .how = how, .proxy = proxy };
        self.thread = try std.Thread.spawn(.{}, serve, .{self});
    }

    pub fn stop(self: *HelloServer) void {
        wake(&self.listener);
        self.thread.join();
        self.listener.deinit();
    }

    fn serve(self: *HelloServer) void {
        const stream = (self.listener.accept() catch return).stream;
        defer stream.close();
        self.answer(stream) catch return;
        if (self.how == .reset) return resetOnClose(stream);
        if (self.how != .quiet) std.posix.shutdown(stream.handle, .send) catch return;
        var sink: [4096]u8 = undefined;
        while ((stream.read(&sink) catch 0) > 0) {}
    }

    fn answer(self: *HelloServer, stream: std.net.Stream) !void {
        var buf: [8192]u8 = undefined;
        var n: usize = 0;
        if (self.proxy) {
            _ = try readHead(stream, &buf, &n);
            try stream.writeAll("HTTP/1.1 200 OK\r\n\r\n");
        }
        _ = try stream.read(&buf);
        switch (self.how) {
            .half_record => try stream.writeAll("\x16\x03\x03\x00\x7a\x02\x00"),
            .alert => try stream.writeAll("\x15\x03\x03\x00\x02\x02\x28"),
            .close, .reset, .quiet => {},
        }
    }
};

/// An HTTP/1.1 server of one file's bytes for range-read tests: HEAD answers its
/// length, a GET with `Range: bytes=a-b` or `bytes=-n` its slice as a 206, or the whole
/// file as a 200 when `ignore_range` is set, as some servers do, `ignore_suffix` doing
/// so for the second form alone. One request per connection,
/// served in turn. Counts the HEADs answered and the 206 and 200 bodies sent, those of
/// a `bytes=-n` also as `ends`. With
/// `tagged` each answer carries an ETag of the bytes it is of, and from request
/// `swap_at` on they are `later`'s, as when another writer replaces the file. Past
/// the next `cut_after` bodies, `cut` stop half way, the connection closed under them.
/// With `hold_ms`, an answer past the second waits up to that long for another request
/// to come before it is given, `met` counting those one came during. `sent` counts the
/// bytes of the bodies.
pub const RangeServer = struct {
    listener: std.net.Server,
    data: []const u8,
    ignore_range: bool,
    ignore_suffix: bool = false,
    thread: std.Thread = undefined,
    stopping: std.atomic.Value(bool) = .init(false),
    heads: std.atomic.Value(usize) = .init(0),
    partial: std.atomic.Value(usize) = .init(0),
    whole: std.atomic.Value(usize) = .init(0),
    ends: std.atomic.Value(usize) = .init(0),
    tagged: bool = false,
    later: ?[]const u8 = null,
    swap_at: usize = 0,
    cut: std.atomic.Value(usize) = .init(0),
    cut_after: std.atomic.Value(usize) = .init(0),
    hold_ms: i32 = 0,
    met: std.atomic.Value(usize) = .init(0),
    sent: std.atomic.Value(usize) = .init(0),

    pub fn start(self: *RangeServer, data: []const u8, ignore_range: bool) !void {
        self.* = .{ .listener = try listen(64), .data = data, .ignore_range = ignore_range };
        self.thread = try std.Thread.spawn(.{}, serve, .{self});
    }

    pub fn url(self: *RangeServer, arena: std.mem.Allocator, path: []const u8) ![]const u8 {
        return urlOf(arena, &self.listener, path);
    }

    pub fn stop(self: *RangeServer) void {
        self.stopping.store(true, .seq_cst);
        wake(&self.listener);
        self.thread.join();
        self.listener.deinit();
    }

    fn serve(self: *RangeServer) void {
        while (true) {
            const conn = self.listener.accept() catch return;
            defer conn.stream.close();
            if (self.stopping.load(.seq_cst)) return;
            if (self.hold_ms > 0 and self.requests() >= 2) {
                var fds = [_]std.posix.pollfd{.{ .fd = self.listener.stream.handle, .events = std.posix.POLL.IN, .revents = 0 }};
                if (std.posix.poll(&fds, self.hold_ms) catch 0 > 0) _ = self.met.fetchAdd(1, .seq_cst);
            }
            self.answer(conn.stream) catch {};
        }
    }

    fn answer(self: *RangeServer, stream: std.net.Stream) !void {
        var head: [8192]u8 = undefined;
        var n: usize = 0;
        const end = try readHead(stream, &head, &n);
        var hdr: [256]u8 = undefined;
        const data = if (self.later) |l| (if (self.requests() >= self.swap_at) l else self.data) else self.data;
        var tag_buf: [64]u8 = undefined;
        const tag = if (self.tagged) try std.fmt.bufPrint(&tag_buf, "etag: \"{x:0>16}\"\r\n", .{std.hash.Wyhash.hash(0, data)}) else "";
        if (std.mem.startsWith(u8, head[0..end], "HEAD ")) {
            _ = self.heads.fetchAdd(1, .seq_cst);
            const text = try std.fmt.bufPrint(&hdr, "HTTP/1.1 200 OK\r\ncontent-length: {d}\r\n{s}accept-ranges: bytes\r\nconnection: close\r\n\r\n", .{ data.len, tag });
            return stream.writeAll(text);
        }
        if (std.mem.indexOf(u8, head[0..end], "bytes=-") != null) _ = self.ends.fetchAdd(1, .seq_cst);
        if (!self.ignore_range) if (self.rangeOf(head[0..end], data.len)) |r| if (r[0] <= r[1] and r[1] < data.len) {
            _ = self.partial.fetchAdd(1, .seq_cst);
            const text = try std.fmt.bufPrint(&hdr, "HTTP/1.1 206 Partial Content\r\ncontent-range: bytes {d}-{d}/{d}\r\ncontent-length: {d}\r\n{s}connection: close\r\n\r\n", .{ r[0], r[1], data.len, r[1] - r[0] + 1, tag });
            try stream.writeAll(text);
            return self.send(stream, data[r[0] .. r[1] + 1]);
        };
        _ = self.whole.fetchAdd(1, .seq_cst);
        const text = try std.fmt.bufPrint(&hdr, "HTTP/1.1 200 OK\r\ncontent-length: {d}\r\n{s}connection: close\r\n\r\n", .{ data.len, tag });
        try stream.writeAll(text);
        return self.send(stream, data);
    }

    fn send(self: *RangeServer, stream: std.net.Stream, body: []const u8) !void {
        _ = self.sent.fetchAdd(body.len, .seq_cst);
        const spared = self.cut_after.load(.seq_cst);
        if (spared > 0) {
            self.cut_after.store(spared - 1, .seq_cst);
            return stream.writeAll(body);
        }
        const left = self.cut.load(.seq_cst);
        if (left > 0) self.cut.store(left - 1, .seq_cst);
        return stream.writeAll(if (left > 0) body[0 .. body.len / 2] else body);
    }

    pub fn requests(self: *RangeServer) usize {
        return self.heads.load(.seq_cst) + self.partial.load(.seq_cst) + self.whole.load(.seq_cst);
    }

    fn rangeOf(self: *const RangeServer, head: []const u8, len: usize) ?[2]usize {
        var it = std.mem.splitSequence(u8, head, "\r\n");
        while (it.next()) |h| {
            const colon = std.mem.indexOfScalar(u8, h, ':') orelse continue;
            if (!std.ascii.eqlIgnoreCase(h[0..colon], "range")) continue;
            const v = std.mem.trim(u8, h[colon + 1 ..], " ");
            if (!std.mem.startsWith(u8, v, "bytes=")) return null;
            const dash = std.mem.indexOfScalar(u8, v, '-') orelse return null;
            if (dash == 6) {
                if (self.ignore_suffix or len == 0) return null;
                const n = std.fmt.parseInt(usize, v[7..], 10) catch return null;
                return .{ len -| n, len - 1 };
            }
            const lo = std.fmt.parseInt(usize, v[6..dash], 10) catch return null;
            const hi = std.fmt.parseInt(usize, v[dash + 1 ..], 10) catch return null;
            return .{ lo, hi };
        }
        return null;
    }
};

/// A server that keeps its connections, answering `per` requests on each with `x` and
/// then closing it without a word, as one does that drops an idle client. A `deaf` one
/// closes it on reading the next request, as when the two cross. Counts the
/// connections taken and the requests answered.
pub const KeepServer = struct {
    listener: std.net.Server,
    per: usize,
    deaf: bool = false,
    thread: std.Thread = undefined,
    stopping: std.atomic.Value(bool) = .init(false),
    at: std.atomic.Value(std.posix.socket_t) = .init(-1),
    conns: std.atomic.Value(usize) = .init(0),
    count: std.atomic.Value(usize) = .init(0),

    pub fn start(self: *KeepServer, per: usize) !void {
        self.* = .{ .listener = try listen(64), .per = per };
        self.thread = try std.Thread.spawn(.{}, serve, .{self});
    }

    pub fn url(self: *KeepServer, arena: std.mem.Allocator, path: []const u8) ![]const u8 {
        return urlOf(arena, &self.listener, path);
    }

    pub fn stop(self: *KeepServer) void {
        self.stopping.store(true, .seq_cst);
        const open = self.at.load(.seq_cst);
        if (open >= 0) std.posix.shutdown(open, .both) catch {};
        wake(&self.listener);
        self.thread.join();
        self.listener.deinit();
    }

    fn serve(self: *KeepServer) void {
        while (true) {
            const conn = self.listener.accept() catch return;
            defer conn.stream.close();
            self.at.store(conn.stream.handle, .seq_cst);
            defer self.at.store(-1, .seq_cst);
            if (self.stopping.load(.seq_cst)) return;
            _ = self.conns.fetchAdd(1, .seq_cst);
            defer if (self.deaf) {
                var head: [8192]u8 = undefined;
                var n: usize = 0;
                _ = readHead(conn.stream, &head, &n) catch 0;
            };
            for (0..self.per) |_| {
                var head: [8192]u8 = undefined;
                var n: usize = 0;
                _ = readHead(conn.stream, &head, &n) catch break;
                _ = self.count.fetchAdd(1, .seq_cst);
                conn.stream.writeAll("HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 0-0/1\r\ncontent-length: 1\r\n\r\nx") catch break;
            }
        }
    }
};

/// A server that answers each request from its target and body (`handler`, given
/// both, returns the reply's JSON), one connection at a time, the first `fail_first`
/// requests answered `429` with `Retry-After: 0` instead. Counts every request, so a
/// test sees exactly how many went out.
pub const EchoServer = struct {
    pub const Handler = *const fn (arena: std.mem.Allocator, target: []const u8, body: []const u8) anyerror![]const u8;

    listener: std.net.Server,
    handler: Handler,
    fail_first: usize = 0,
    thread: std.Thread = undefined,
    stopping: std.atomic.Value(bool) = .init(false),
    count: std.atomic.Value(usize) = .init(0),

    pub fn start(self: *EchoServer, handler: Handler, fail_first: usize) !void {
        self.* = .{ .listener = try listen(128), .handler = handler, .fail_first = fail_first };
        self.thread = try std.Thread.spawn(.{}, serve, .{self});
    }

    pub fn url(self: *EchoServer, arena: std.mem.Allocator) ![]const u8 {
        return urlOf(arena, &self.listener, "");
    }

    pub fn requests(self: *EchoServer) usize {
        return self.count.load(.seq_cst);
    }

    pub fn stop(self: *EchoServer) void {
        self.stopping.store(true, .seq_cst);
        wake(&self.listener);
        self.thread.join();
        self.listener.deinit();
    }

    fn serve(self: *EchoServer) void {
        while (true) {
            const conn = self.listener.accept() catch return;
            defer conn.stream.close();
            if (self.stopping.load(.seq_cst)) return;
            self.answer(conn.stream) catch continue;
        }
    }

    fn answer(self: *EchoServer, stream: std.net.Stream) !void {
        var ar = std.heap.ArenaAllocator.init(std.heap.page_allocator);
        defer ar.deinit();
        const a = ar.allocator();
        var head: [8192]u8 = undefined;
        var n: usize = 0;
        const end = try readHead(stream, &head, &n);
        const len = contentLength(head[0..end]);
        const body = try a.alloc(u8, len);
        const have = @min(n - end, len);
        @memcpy(body[0..have], head[end..][0..have]);
        var got = have;
        while (got < len) {
            const r = try stream.read(body[got..]);
            if (r == 0) return error.EndOfStream;
            got += r;
        }
        const k = self.count.fetchAdd(1, .seq_cst);
        if (k < self.fail_first) {
            try stream.writeAll("HTTP/1.1 429 Too Many Requests\r\nretry-after: 0\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            return;
        }
        var words = std.mem.tokenizeScalar(u8, head[0..end], ' ');
        _ = words.next();
        const reply = self.handler(a, words.next() orelse "", body) catch "{}";
        try stream.writeAll(try std.fmt.allocPrint(a, "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {d}\r\nconnection: close\r\n\r\n{s}", .{ reply.len, reply }));
    }
};
