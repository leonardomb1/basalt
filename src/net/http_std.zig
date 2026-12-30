//! Vendored from Zig 0.15.2 `std.http.Client`, without upstream's inline comments.
//! Functional changes:
//!
//! - HTTPS runs through `tls_client.zig`, so an object store or REST source checks
//!   that every issuer in a chain is a CA, which std's TLS client does not.
//! - A connection opens through `netconn.dial`, so its reads and writes fail after
//!   `io_timeout_s` of silence instead of hanging a lane forever, and its connect
//!   after `connect_timeout_s`.
//! - `privileged_headers` are sent, which std never did, and survive a redirect
//!   only to the same scheme, host and port, as `objstore.exchange` decides its
//!   own; std kept them for a subdomain.
//! - Through a proxy (`HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY`), HTTPS runs TLS to the
//!   destination inside the `CONNECT` tunnel, which std left as plain text; the
//!   `CONNECT` carries the proxy's credentials; HTTPS never falls back to sending its
//!   request to the proxy in the clear; and `no_proxy` hosts are reached directly.
//! - A header holding a CR or LF fails the request in every build; std only asserted
//!   against a CRLF, and only in safe builds.
//! - A response head ended by a bare LF is refused; std took it, then walking its
//!   headers read past the end of the head and crashed.
//! - A body of known length asked for more once it ended says end of stream; std's
//!   read a union field no longer active (`Response.ownFraming`).
//! - A chunk claiming a size within two bytes of 2^64 fails the body; std's chunked
//!   reader overflowed adding the chunk's CRLF to it.
//! - A chunk size is hex digits only, at least one, within u64; std read the
//!   letters g-z as digits 16-35 and let some 17-digit sizes wrap.
//! - A redirect from `http` to `https` loads the CA roots first, as a request that
//!   starts at `https` does; std handshook with none.
//! - A kept connection the server closed or spoke on while it was idle, or idle past
//!   `idle_max_ms`, is dropped rather than sent a request; std found out by losing it.
//! - A request without a body that a kept connection lost before any of its answer
//!   came is sent once more on another (`Request.resend`); std failed it.
//! - A body of known length that stops short of it fails (`HttpBodyTruncated`), as a
//!   chunked one does; std took what had come for the whole body. `bodyErr` also
//!   names a failure of the connection under the body.
//! - A TLS handshake that failed because the connection was lost says so
//!   (`TlsHandshakeInterrupted`), or that it timed out; std called every failure
//!   `TlsInitializationFailed`.
//! - A response that cannot carry a body reads as an empty reader of its own;
//!   std handed out `Reader.ending`, a const cast writable, so reading it faulted.
//!
//! Every other `std.http` type stays std's. Drop this vendor once std checks
//! issuers' basicConstraints and takes socket deadlines; `dupscan` keeps
//! `std.http.Client` out of the rest of src/ meanwhile.

const std = @import("std");
const TlsClient = @import("tls_client.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("conn.zig");
const platform = @import("../base/platform.zig");
const builtin = @import("builtin");
const testing = std.testing;
const http = std.http;
const mem = std.mem;
const net = std.net;
const Uri = std.Uri;
const Allocator = mem.Allocator;
const assert = std.debug.assert;
const Writer = std.Io.Writer;
const Reader = std.Io.Reader;

const Client = @This();

pub const disable_tls = std.options.http_disable_tls;

/// Used for all client allocations. Must be thread-safe.
allocator: Allocator,

ca_bundle: if (disable_tls) void else std.crypto.Certificate.Bundle = if (disable_tls) {} else .{},
ca_bundle_mutex: std.Thread.Mutex = .{},
/// Used both for the reader and writer buffers.
tls_buffer_size: if (disable_tls) u0 else usize = if (disable_tls) 0 else TlsClient.min_buffer_len,
/// If non-null, ssl secrets are logged to a stream. Creating such a stream
/// allows other processes with access to that stream to decrypt all
/// traffic over connections created with this `Client`.
/// Seconds a read or write may wait on a silent server before it fails; 0 for none. A
/// REST source's own `timeout_ms` still bounds each request.
io_timeout_s: u32 = @intCast(@divTrunc(netconn.request_timeout_ms, 1000)),

/// Seconds a connect may wait; null waits `io_timeout_s`.
connect_timeout_s: ?u32 = netconn.http_connect_s,

/// The tries of a read from a store that fails in passing (`retry.zig`).
read_tries: usize = 5,

/// When this is `true`, the next time this client performs an HTTPS request,
/// it will first rescan the system for root certificates.
next_https_rescan_certs: bool = true,
/// False takes any certificate an HTTPS server presents, its chain and name
/// unchecked, as a database connection's `tls = 'insecure'` does.
tls_verify: bool = true,

/// The pool of connections that can be reused (and currently in use).
connection_pool: ConnectionPool = .{},
/// Each `Connection` allocates this amount for the reader buffer.
///
/// If the entire HTTP header cannot fit in this amount of bytes,
/// `error.HttpHeadersOversize` will be returned from `Request.wait`.
read_buffer_size: usize = 8192,
/// Each `Connection` allocates this amount for the writer buffer.
write_buffer_size: usize = 1024,

/// If populated, all http traffic travels through this third party.
/// This field cannot be modified while the client has active connections.
/// Pointer to externally-owned memory.
http_proxy: ?*Proxy = null,
/// If populated, all https traffic travels through this third party.
/// This field cannot be modified while the client has active connections.
/// Pointer to externally-owned memory.
https_proxy: ?*Proxy = null,
/// Hosts reached directly whatever the proxies: `NO_PROXY`'s entries, each a host
/// (`.example.com` or `example.com` also its subdomains, an IP address as it is
/// written) or `*` for every host.
no_proxy: []const []const u8 = &.{},

/// The longest a kept connection stays idle and is still sent a request. A path that
/// drops it (NAT, a balancer) may say nothing, which would only show as a timeout.
const idle_max_ms = 60_000;

/// A Least-Recently-Used cache of open connections to be reused.
pub const ConnectionPool = struct {
    mutex: std.Thread.Mutex = .{},
    /// Open connections that are currently in use.
    used: std.DoublyLinkedList = .{},
    /// Open connections that are not currently in use.
    free: std.DoublyLinkedList = .{},
    free_len: usize = 0,
    free_size: usize = 32,

    /// The criteria for a connection to be considered a match.
    pub const Criteria = struct {
        host: []const u8,
        port: u16,
        protocol: Protocol,
    };

    /// Finds and acquires a connection from the connection pool matching the criteria.
    /// If no connection is found, null is returned.
    ///
    /// Threadsafe.
    pub fn findConnection(pool: *ConnectionPool, criteria: Criteria) ?*Connection {
        pool.mutex.lock();
        defer pool.mutex.unlock();

        const now = std.time.milliTimestamp();
        var next = pool.free.last;
        while (next) |node| {
            next = node.prev;
            const connection: *Connection = @alignCast(@fieldParentPtr("pool_node", node));
            if (connection.protocol != criteria.protocol) continue;
            if (connection.port != criteria.port) continue;

            if (!std.ascii.eqlIgnoreCase(connection.host(), criteria.host)) continue;

            if (!connection.usable(now)) {
                pool.free.remove(node);
                pool.free_len -= 1;
                connection.destroy();
                continue;
            }

            pool.acquireUnsafe(connection);
            connection.reused = true;
            return connection;
        }

        return null;
    }

    /// Acquires an existing connection from the connection pool. This function is not threadsafe.
    pub fn acquireUnsafe(pool: *ConnectionPool, connection: *Connection) void {
        pool.free.remove(&connection.pool_node);
        pool.free_len -= 1;

        pool.used.append(&connection.pool_node);
    }

    /// Acquires an existing connection from the connection pool. This function is threadsafe.
    pub fn acquire(pool: *ConnectionPool, connection: *Connection) void {
        pool.mutex.lock();
        defer pool.mutex.unlock();

        return pool.acquireUnsafe(connection);
    }

    /// Tries to release a connection back to the connection pool.
    /// If the connection is marked as closing, it will be closed instead.
    ///
    /// Threadsafe.
    pub fn release(pool: *ConnectionPool, connection: *Connection) void {
        pool.mutex.lock();
        defer pool.mutex.unlock();

        pool.used.remove(&connection.pool_node);

        if (connection.closing or pool.free_size == 0) return connection.destroy();

        if (pool.free_len >= pool.free_size) {
            const popped: *Connection = @alignCast(@fieldParentPtr("pool_node", pool.free.popFirst().?));
            pool.free_len -= 1;

            popped.destroy();
        }

        connection.freed_ms = std.time.milliTimestamp();
        if (connection.proxied) {
            pool.free.prepend(&connection.pool_node);
        } else {
            pool.free.append(&connection.pool_node);
        }

        pool.free_len += 1;
    }

    /// Adds a newly created node to the pool of used connections. This function is threadsafe.
    pub fn addUsed(pool: *ConnectionPool, connection: *Connection) void {
        pool.mutex.lock();
        defer pool.mutex.unlock();

        pool.used.append(&connection.pool_node);
    }

    /// Resizes the connection pool.
    ///
    /// If the new size is smaller than the current size, then idle connections will be closed until the pool is the new size.
    ///
    /// Threadsafe.
    pub fn resize(pool: *ConnectionPool, allocator: Allocator, new_size: usize) void {
        pool.mutex.lock();
        defer pool.mutex.unlock();

        const next = pool.free.first;
        _ = next;
        while (pool.free_len > new_size) {
            const popped = pool.free.popFirst() orelse unreachable;
            pool.free_len -= 1;

            popped.data.close(allocator);
            allocator.destroy(popped);
        }

        pool.free_size = new_size;
    }

    /// Frees the connection pool and closes all connections within.
    ///
    /// All future operations on the connection pool will deadlock.
    ///
    /// Threadsafe.
    pub fn deinit(pool: *ConnectionPool) void {
        pool.mutex.lock();

        var next = pool.free.first;
        while (next) |node| {
            const connection: *Connection = @alignCast(@fieldParentPtr("pool_node", node));
            next = node.next;
            connection.destroy();
        }

        next = pool.used.first;
        while (next) |node| {
            const connection: *Connection = @alignCast(@fieldParentPtr("pool_node", node));
            next = node.next;
            connection.destroy();
        }

        pool.* = undefined;
    }
};

pub const Protocol = enum {
    plain,
    tls,

    fn port(protocol: Protocol) u16 {
        return switch (protocol) {
            .plain => 80,
            .tls => 443,
        };
    }

    pub fn fromScheme(scheme: []const u8) ?Protocol {
        const protocol_map = std.StaticStringMap(Protocol).initComptime(.{
            .{ "http", .plain },
            .{ "ws", .plain },
            .{ "https", .tls },
            .{ "wss", .tls },
        });
        return protocol_map.get(scheme);
    }

    pub fn fromUri(uri: Uri) ?Protocol {
        return fromScheme(uri.scheme);
    }
};

pub const Connection = struct {
    client: *Client,
    stream_writer: net.Stream.Writer,
    stream_reader: net.Stream.Reader,
    /// Entry in `ConnectionPool.used` or `ConnectionPool.free`.
    pool_node: std.DoublyLinkedList.Node,
    port: u16,
    host_len: u8,
    proxied: bool,
    closing: bool,
    protocol: Protocol,
    /// When it was last put back in the pool.
    freed_ms: i64 = 0,
    /// Whether it carried a request before this one, so may have been closed since.
    reused: bool = false,

    const Plain = struct {
        connection: Connection,

        fn create(
            client: *Client,
            remote_host: []const u8,
            port: u16,
            stream: net.Stream,
        ) error{OutOfMemory}!*Plain {
            const gpa = client.allocator;
            const alloc_len = allocLen(client, remote_host.len);
            const base = try gpa.alignedAlloc(u8, .of(Plain), alloc_len);
            errdefer gpa.free(base);
            const host_buffer = base[@sizeOf(Plain)..][0..remote_host.len];
            const socket_read_buffer = host_buffer.ptr[host_buffer.len..][0..client.read_buffer_size];
            const socket_write_buffer = socket_read_buffer.ptr[socket_read_buffer.len..][0..client.write_buffer_size];
            assert(base.ptr + alloc_len == socket_write_buffer.ptr + socket_write_buffer.len);
            @memcpy(host_buffer, remote_host);
            const plain: *Plain = @ptrCast(base);
            plain.* = .{
                .connection = .{
                    .client = client,
                    .stream_writer = stream.writer(socket_write_buffer),
                    .stream_reader = stream.reader(socket_read_buffer),
                    .pool_node = .{},
                    .port = port,
                    .host_len = @intCast(remote_host.len),
                    .proxied = false,
                    .closing = false,
                    .protocol = .plain,
                },
            };
            return plain;
        }

        fn destroy(plain: *Plain) void {
            const c = &plain.connection;
            const gpa = c.client.allocator;
            const base: [*]align(@alignOf(Plain)) u8 = @ptrCast(plain);
            gpa.free(base[0..allocLen(c.client, c.host_len)]);
        }

        fn allocLen(client: *Client, host_len: usize) usize {
            return @sizeOf(Plain) + host_len + client.read_buffer_size + client.write_buffer_size;
        }

        fn host(plain: *Plain) []u8 {
            const base: [*]u8 = @ptrCast(plain);
            return base[@sizeOf(Plain)..][0..plain.connection.host_len];
        }
    };

    const Tls = struct {
        client: TlsClient,
        connection: Connection,

        fn create(
            client: *Client,
            remote_host: []const u8,
            port: u16,
            stream: net.Stream,
        ) (error{OutOfMemory} || HandshakeError)!*Tls {
            const gpa = client.allocator;
            const alloc_len = allocLen(client, remote_host.len);
            const base = try gpa.alignedAlloc(u8, .of(Tls), alloc_len);
            errdefer gpa.free(base);
            const host_buffer = base[@sizeOf(Tls)..][0..remote_host.len];
            const tls_read_buffer_len = client.tls_buffer_size + client.read_buffer_size;
            const tls_read_buffer = host_buffer.ptr[host_buffer.len..][0..tls_read_buffer_len];
            const tls_write_buffer = tls_read_buffer.ptr[tls_read_buffer.len..][0..client.tls_buffer_size];
            const socket_write_buffer = tls_write_buffer.ptr[tls_write_buffer.len..][0..client.write_buffer_size];
            const socket_read_buffer = socket_write_buffer.ptr[socket_write_buffer.len..][0..client.tls_buffer_size];
            assert(base.ptr + alloc_len == socket_read_buffer.ptr + socket_read_buffer.len);
            @memcpy(host_buffer, remote_host);
            const tls: *Tls = @ptrCast(base);
            tls.* = .{
                .connection = .{
                    .client = client,
                    .stream_writer = stream.writer(tls_write_buffer),
                    .stream_reader = stream.reader(socket_read_buffer),
                    .pool_node = .{},
                    .port = port,
                    .host_len = @intCast(remote_host.len),
                    .proxied = false,
                    .closing = false,
                    .protocol = .tls,
                },
                .client = TlsClient.init(
                    tls.connection.stream_reader.interface(),
                    &tls.connection.stream_writer.interface,
                    .{
                        .host = if (client.tls_verify) .{ .explicit = remote_host } else .no_verification,
                        .ca = if (client.tls_verify) .{ .bundle = client.ca_bundle } else .no_verification,
                        .read_buffer = tls_read_buffer,
                        .write_buffer = socket_write_buffer,
                        .allow_truncation_attacks = true,
                    },
                ) catch |e| return tls.handshakeFailed(e),
            };
            return tls;
        }

        /// What a handshake `init` failed with `e` is to the caller: worth another try
        /// where the socket was lost or went quiet under it, not where the two sides
        /// did not agree or the certificate does not verify.
        fn handshakeFailed(tls: *Tls, e: anyerror) HandshakeError {
            const c = &tls.connection;
            return switch (e) {
                error.TlsConnectionTruncated => error.TlsHandshakeInterrupted,
                error.ReadFailed, error.WriteFailed => if (netconn.ioTimedOut(&c.stream_reader, &c.stream_writer))
                    netconn.loginTimedOut(tls.host(), c.port, "TLS handshake", c.client.io_timeout_s)
                else
                    error.TlsHandshakeInterrupted,
                else => error.TlsInitializationFailed,
            };
        }

        fn destroy(tls: *Tls) void {
            const c = &tls.connection;
            const gpa = c.client.allocator;
            const base: [*]align(@alignOf(Tls)) u8 = @ptrCast(tls);
            gpa.free(base[0..allocLen(c.client, c.host_len)]);
        }

        fn allocLen(client: *Client, host_len: usize) usize {
            const tls_read_buffer_len = client.tls_buffer_size + client.read_buffer_size;
            return @sizeOf(Tls) + host_len + tls_read_buffer_len + client.tls_buffer_size +
                client.write_buffer_size + client.tls_buffer_size;
        }

        fn host(tls: *Tls) []u8 {
            const base: [*]u8 = @ptrCast(tls);
            return base[@sizeOf(Tls)..][0..tls.connection.host_len];
        }
    };

    pub const ReadError = TlsClient.ReadError || std.net.Stream.ReadError;

    pub fn getReadError(c: *const Connection) ?ReadError {
        return switch (c.protocol) {
            .tls => {
                if (disable_tls) unreachable;
                const tls: *const Tls = @alignCast(@fieldParentPtr("connection", c));
                return tls.client.read_err orelse c.stream_reader.getError();
            },
            .plain => {
                return c.stream_reader.getError();
            },
        };
    }

    fn getStream(c: *Connection) net.Stream {
        return c.stream_reader.getStream();
    }

    /// Whether a connection idle since `freed_ms` can carry a request at `now`: not past
    /// `idle_max_ms`, nor with anything to read, be it its end or bytes that answer no
    /// request.
    pub fn usable(c: *Connection, now: i64) bool {
        if (now -| c.freed_ms > idle_max_ms) return false;
        if (comptime !platform.net) return true;
        var fds = [_]std.posix.pollfd{.{ .fd = c.getStream().handle, .events = std.posix.POLL.IN, .revents = 0 }};
        return (std.posix.poll(&fds, 0) catch 1) == 0;
    }

    fn host(c: *Connection) []u8 {
        return switch (c.protocol) {
            .tls => {
                if (disable_tls) unreachable;
                const tls: *Tls = @alignCast(@fieldParentPtr("connection", c));
                return tls.host();
            },
            .plain => {
                const plain: *Plain = @alignCast(@fieldParentPtr("connection", c));
                return plain.host();
            },
        };
    }

    /// If this is called without calling `flush` or `end`, data will be
    /// dropped unsent.
    pub fn destroy(c: *Connection) void {
        c.getStream().close();
        switch (c.protocol) {
            .tls => {
                if (disable_tls) unreachable;
                const tls: *Tls = @alignCast(@fieldParentPtr("connection", c));
                tls.destroy();
            },
            .plain => {
                const plain: *Plain = @alignCast(@fieldParentPtr("connection", c));
                plain.destroy();
            },
        }
    }

    /// HTTP protocol from client to server.
    /// This either goes directly to `stream_writer`, or to a TLS client.
    pub fn writer(c: *Connection) *Writer {
        return switch (c.protocol) {
            .tls => {
                if (disable_tls) unreachable;
                const tls: *Tls = @alignCast(@fieldParentPtr("connection", c));
                return &tls.client.writer;
            },
            .plain => &c.stream_writer.interface,
        };
    }

    /// HTTP protocol from server to client.
    /// This either comes directly from `stream_reader`, or from a TLS client.
    pub fn reader(c: *Connection) *Reader {
        return switch (c.protocol) {
            .tls => {
                if (disable_tls) unreachable;
                const tls: *Tls = @alignCast(@fieldParentPtr("connection", c));
                return &tls.client.reader;
            },
            .plain => c.stream_reader.interface(),
        };
    }

    pub fn flush(c: *Connection) Writer.Error!void {
        if (c.protocol == .tls) {
            if (disable_tls) unreachable;
            const tls: *Tls = @alignCast(@fieldParentPtr("connection", c));
            try tls.client.writer.flush();
        }
        try c.stream_writer.interface.flush();
    }

    /// If the connection is a TLS connection, sends the close_notify alert.
    ///
    /// Flushes all buffers.
    pub fn end(c: *Connection) Writer.Error!void {
        if (c.protocol == .tls) {
            if (disable_tls) unreachable;
            const tls: *Tls = @alignCast(@fieldParentPtr("connection", c));
            try tls.client.end();
        }
        try c.stream_writer.interface.flush();
    }
};

pub const Response = struct {
    pub const BodyError = http.Reader.BodyError || Connection.ReadError || error{HttpBodyTruncated};

    request: *Request,
    /// Pointers in this struct are invalidated when the response body stream
    /// is initialized.
    head: Head,

    pub const Head = struct {
        bytes: []const u8,
        version: http.Version,
        status: http.Status,
        reason: []const u8,
        location: ?[]const u8 = null,
        content_type: ?[]const u8 = null,
        content_disposition: ?[]const u8 = null,

        keep_alive: bool,

        /// If present, the number of bytes in the response body.
        content_length: ?u64 = null,

        transfer_encoding: http.TransferEncoding = .none,
        content_encoding: http.ContentEncoding = .identity,

        pub const ParseError = error{
            HttpConnectionHeaderUnsupported,
            HttpContentEncodingUnsupported,
            HttpHeaderContinuationsUnsupported,
            HttpHeadersInvalid,
            HttpTransferEncodingUnsupported,
            InvalidContentLength,
        };

        /// The head `bytes`, which must end in an empty CRLF line: std's
        /// `HeaderIterator` walks the headers by CRLF, so a head a bare LF ends
        /// (as std's `HeadParser` takes one) is refused.
        pub fn parse(bytes: []const u8) ParseError!Head {
            if (!mem.endsWith(u8, bytes, "\r\n\r\n")) return error.HttpHeadersInvalid;
            var res: Head = .{
                .bytes = bytes,
                .status = undefined,
                .reason = undefined,
                .version = undefined,
                .keep_alive = false,
            };
            var it = mem.splitSequence(u8, bytes, "\r\n");

            const first_line = it.first();
            if (first_line.len < 12) return error.HttpHeadersInvalid;

            const version: http.Version = switch (int64(first_line[0..8])) {
                int64("HTTP/1.0") => .@"HTTP/1.0",
                int64("HTTP/1.1") => .@"HTTP/1.1",
                else => return error.HttpHeadersInvalid,
            };
            if (first_line[8] != ' ') return error.HttpHeadersInvalid;
            const status: http.Status = @enumFromInt(parseInt3(first_line[9..12]));
            const reason = mem.trimLeft(u8, first_line[12..], " ");

            res.version = version;
            res.status = status;
            res.reason = reason;
            res.keep_alive = switch (version) {
                .@"HTTP/1.0" => false,
                .@"HTTP/1.1" => true,
            };

            while (it.next()) |line| {
                if (line.len == 0) return res;
                switch (line[0]) {
                    ' ', '\t' => return error.HttpHeaderContinuationsUnsupported,
                    else => {},
                }

                var line_it = mem.splitScalar(u8, line, ':');
                const header_name = line_it.next().?;
                const header_value = mem.trim(u8, line_it.rest(), " \t");
                if (header_name.len == 0) return error.HttpHeadersInvalid;

                if (std.ascii.eqlIgnoreCase(header_name, "connection")) {
                    res.keep_alive = !std.ascii.eqlIgnoreCase(header_value, "close");
                } else if (std.ascii.eqlIgnoreCase(header_name, "content-type")) {
                    res.content_type = header_value;
                } else if (std.ascii.eqlIgnoreCase(header_name, "location")) {
                    res.location = header_value;
                } else if (std.ascii.eqlIgnoreCase(header_name, "content-disposition")) {
                    res.content_disposition = header_value;
                } else if (std.ascii.eqlIgnoreCase(header_name, "transfer-encoding")) {
                    var iter = mem.splitBackwardsScalar(u8, header_value, ',');

                    const first = iter.first();
                    const trimmed_first = mem.trim(u8, first, " ");

                    var next: ?[]const u8 = first;
                    if (std.meta.stringToEnum(http.TransferEncoding, trimmed_first)) |transfer| {
                        if (res.transfer_encoding != .none) return error.HttpHeadersInvalid; // we already have a transfer encoding
                        res.transfer_encoding = transfer;

                        next = iter.next();
                    }

                    if (next) |second| {
                        const trimmed_second = mem.trim(u8, second, " ");

                        if (http.ContentEncoding.fromString(trimmed_second)) |transfer| {
                            if (res.content_encoding != .identity) return error.HttpHeadersInvalid; // double compression is not supported
                            res.content_encoding = transfer;
                        } else {
                            return error.HttpTransferEncodingUnsupported;
                        }
                    }

                    if (iter.next()) |_| return error.HttpTransferEncodingUnsupported;
                } else if (std.ascii.eqlIgnoreCase(header_name, "content-length")) {
                    const content_length = std.fmt.parseInt(u64, header_value, 10) catch return error.InvalidContentLength;

                    if (res.content_length != null and res.content_length != content_length) return error.HttpHeadersInvalid;

                    res.content_length = content_length;
                } else if (std.ascii.eqlIgnoreCase(header_name, "content-encoding")) {
                    if (res.content_encoding != .identity) return error.HttpHeadersInvalid;

                    // `aws-chunked` is how an object was uploaded, not how it is sent:
                    // AWS drops it from a stored object's Content-Encoding, but some
                    // S3-compatible stores (SeaweedFS) echo it back on a GET.
                    var codings = mem.tokenizeScalar(u8, header_value, ',');
                    while (codings.next()) |raw| {
                        const trimmed = mem.trim(u8, raw, " ");
                        if (std.ascii.eqlIgnoreCase(trimmed, "aws-chunked")) continue;
                        if (res.content_encoding != .identity) return error.HttpHeadersInvalid;
                        if (http.ContentEncoding.fromString(trimmed)) |ce| {
                            res.content_encoding = ce;
                        } else {
                            return error.HttpContentEncodingUnsupported;
                        }
                    }
                }
            }
            return error.HttpHeadersInvalid; // missing empty line
        }

        test parse {
            const response_bytes = "HTTP/1.1 200 OK\r\n" ++
                "LOcation:url\r\n" ++
                "content-tYpe: text/plain\r\n" ++
                "content-disposition:attachment; filename=example.txt \r\n" ++
                "content-Length:10\r\n" ++
                "TRansfer-encoding:\tdeflate, chunked \r\n" ++
                "connectioN:\t keep-alive \r\n\r\n";

            const head = try Head.parse(response_bytes);

            try testing.expectEqual(.@"HTTP/1.1", head.version);
            try testing.expectEqualStrings("OK", head.reason);
            try testing.expectEqual(.ok, head.status);

            try testing.expectEqualStrings("url", head.location.?);
            try testing.expectEqualStrings("text/plain", head.content_type.?);
            try testing.expectEqualStrings("attachment; filename=example.txt", head.content_disposition.?);

            try testing.expectEqual(true, head.keep_alive);
            try testing.expectEqual(10, head.content_length.?);
            try testing.expectEqual(.chunked, head.transfer_encoding);
            try testing.expectEqual(.deflate, head.content_encoding);
        }

        pub fn iterateHeaders(h: Head) http.HeaderIterator {
            return .init(h.bytes);
        }

        test iterateHeaders {
            const response_bytes = "HTTP/1.1 200 OK\r\n" ++
                "LOcation:url\r\n" ++
                "content-tYpe: text/plain\r\n" ++
                "content-disposition:attachment; filename=example.txt \r\n" ++
                "content-Length:10\r\n" ++
                "TRansfer-encoding:\tdeflate, chunked \r\n" ++
                "connectioN:\t keep-alive \r\n\r\n";

            const head = try Head.parse(response_bytes);
            var it = head.iterateHeaders();
            {
                const header = it.next().?;
                try testing.expectEqualStrings("LOcation", header.name);
                try testing.expectEqualStrings("url", header.value);
                try testing.expect(!it.is_trailer);
            }
            {
                const header = it.next().?;
                try testing.expectEqualStrings("content-tYpe", header.name);
                try testing.expectEqualStrings("text/plain", header.value);
                try testing.expect(!it.is_trailer);
            }
            {
                const header = it.next().?;
                try testing.expectEqualStrings("content-disposition", header.name);
                try testing.expectEqualStrings("attachment; filename=example.txt", header.value);
                try testing.expect(!it.is_trailer);
            }
            {
                const header = it.next().?;
                try testing.expectEqualStrings("content-Length", header.name);
                try testing.expectEqualStrings("10", header.value);
                try testing.expect(!it.is_trailer);
            }
            {
                const header = it.next().?;
                try testing.expectEqualStrings("TRansfer-encoding", header.name);
                try testing.expectEqualStrings("deflate, chunked", header.value);
                try testing.expect(!it.is_trailer);
            }
            {
                const header = it.next().?;
                try testing.expectEqualStrings("connectioN", header.name);
                try testing.expectEqualStrings("keep-alive", header.value);
                try testing.expect(!it.is_trailer);
            }
            try testing.expectEqual(null, it.next());
        }

        inline fn int64(array: *const [8]u8) u64 {
            return @bitCast(array.*);
        }

        fn parseInt3(text: *const [3]u8) u10 {
            const nnn: @Vector(3, u8) = text.*;
            const zero: @Vector(3, u8) = .{ '0', '0', '0' };
            const mmm: @Vector(3, u10) = .{ 100, 10, 1 };
            return @reduce(.Add, (nnn -% zero) *% mmm);
        }

        test parseInt3 {
            const expectEqual = testing.expectEqual;
            try expectEqual(@as(u10, 0), parseInt3("000"));
            try expectEqual(@as(u10, 418), parseInt3("418"));
            try expectEqual(@as(u10, 999), parseInt3("999"));
        }

        /// Help the programmer avoid bugs by calling this when the string
        /// memory of `Head` becomes invalidated.
        fn invalidateStrings(h: *Head) void {
            h.bytes = undefined;
            h.reason = undefined;
            if (h.location) |*s| s.* = undefined;
            if (h.content_type) |*s| s.* = undefined;
            if (h.content_disposition) |*s| s.* = undefined;
        }
    };

    /// If compressed body has been negotiated this will return compressed bytes.
    ///
    /// If the returned `Reader` returns `error.ReadFailed` the error is
    /// available via `bodyErr`.
    ///
    /// Asserts that this function is only called once.
    ///
    /// See also:
    /// * `readerDecompressing`
    pub fn reader(response: *Response, transfer_buffer: []u8) *Reader {
        response.head.invalidateStrings();
        const req = response.request;
        if (!req.method.responseHasBody()) return noBody(&req.reader);
        const head = &response.head;
        const body = req.reader.bodyReader(transfer_buffer, head.transfer_encoding, head.content_length);
        ownFraming(&req.reader);
        return body;
    }

    /// The body `bodyReader` set up read through basalt's own framing readers:
    /// `chunked_vtable` for a chunked body, and `length_vtable` for one of known
    /// length, since std's reads the union's `body_remaining_content_length` again
    /// after it has ended and set `ready`, which `readVec` does whenever it held
    /// bytes back at the end (a short `readSliceShort`), a safety-checked crash and
    /// undefined behavior otherwise.
    /// An empty body of this response's own: std's `Reader.ending` is one const
    /// reader cast writable, and reading it writes its fields, a fault in read-only
    /// memory in a release build.
    fn noBody(hr: *http.Reader) *Reader {
        hr.interface = .fixed(&.{});
        return &hr.interface;
    }

    fn ownFraming(hr: *http.Reader) void {
        switch (hr.state) {
            .body_remaining_content_length => hr.interface.vtable = &length_vtable,
            .body_remaining_chunk_len => hr.interface.vtable = &chunked_vtable,
            else => {},
        }
    }

    const length_vtable: Reader.VTable = .{ .stream = lengthStream, .discard = lengthDiscard };

    fn lengthLeft(hr: *http.Reader) ?u64 {
        const left = switch (hr.state) {
            .body_remaining_content_length => |n| n,
            else => return null,
        };
        if (left == 0) {
            hr.state = .ready;
            return null;
        }
        return left;
    }

    fn lengthStream(io_r: *Reader, w: *Writer, limit: std.Io.Limit) Reader.StreamError!usize {
        const hr: *http.Reader = @alignCast(@fieldParentPtr("interface", io_r));
        const left = lengthLeft(hr) orelse return error.EndOfStream;
        const n = hr.in.stream(w, limit.min(.limited64(left))) catch |e| return if (e == error.EndOfStream) chunkFailed(hr, error.HttpChunkTruncated) else e;
        hr.state.body_remaining_content_length = left - n;
        return n;
    }

    fn lengthDiscard(io_r: *Reader, limit: std.Io.Limit) Reader.Error!usize {
        const hr: *http.Reader = @alignCast(@fieldParentPtr("interface", io_r));
        const left = lengthLeft(hr) orelse return error.EndOfStream;
        const n = hr.in.discard(limit.min(.limited64(left))) catch |e| return if (e == error.EndOfStream) chunkFailed(hr, error.HttpChunkTruncated) else e;
        hr.state.body_remaining_content_length = left - n;
        return n;
    }

    /// std's chunked body reader, but a chunk claiming a size within two bytes of
    /// 2^64 is `HttpChunkInvalid`: std counts what is left of a chunk with its CRLF
    /// in a u64, and such a size overflowed it.
    const chunked_vtable: Reader.VTable = .{ .stream = chunkedStream, .discard = chunkedDiscard };

    fn chunkedStream(io_r: *Reader, w: *Writer, limit: std.Io.Limit) Reader.StreamError!usize {
        const hr: *http.Reader = @alignCast(@fieldParentPtr("interface", io_r));
        const left = switch (hr.state) {
            .ready => return error.EndOfStream,
            .body_remaining_chunk_len => |*x| x,
            else => unreachable,
        };
        return chunkedMove(hr, left, w, limit) catch |e| switch (e) {
            error.ReadFailed, error.WriteFailed => |x| x,
            error.EndOfStream => chunkFailed(hr, error.HttpChunkTruncated),
            else => |x| chunkFailed(hr, x),
        };
    }

    fn chunkedDiscard(io_r: *Reader, limit: std.Io.Limit) Reader.Error!usize {
        const hr: *http.Reader = @alignCast(@fieldParentPtr("interface", io_r));
        const left = switch (hr.state) {
            .ready => return error.EndOfStream,
            .body_remaining_chunk_len => |*x| x,
            else => unreachable,
        };
        return chunkedMove(hr, left, null, limit) catch |e| switch (e) {
            error.ReadFailed => error.ReadFailed,
            error.WriteFailed => unreachable,
            error.EndOfStream => chunkFailed(hr, error.HttpChunkTruncated),
            else => |x| chunkFailed(hr, x),
        };
    }

    fn chunkFailed(hr: *http.Reader, e: http.Reader.BodyError) error{ReadFailed} {
        hr.body_err = e;
        return error.ReadFailed;
    }

    /// The next bytes of the body to `w`, or discarded when it is null.
    fn chunkedMove(hr: *http.Reader, left: *http.Reader.RemainingChunkLen, w: ?*Writer, limit: std.Io.Limit) (http.Reader.BodyError || Reader.StreamError)!usize {
        const in = hr.in;
        len: switch (left.*) {
            .head => {
                var cp: ChunkHead = .{};
                while (true) {
                    const i = cp.feed(in.buffered());
                    in.toss(i);
                    switch (cp.state) {
                        .invalid => return error.HttpChunkInvalid,
                        .data => break,
                        else => try in.fillMore(),
                    }
                }
                if (cp.chunk_len == 0) return chunkTrailers(hr);
                if (cp.chunk_len > std.math.maxInt(u64) - 2) return error.HttpChunkInvalid;
                const n = try chunkMove(in, w, limit.min(.limited64(cp.chunk_len)));
                left.* = .init(cp.chunk_len + 2 - n);
                return n;
            },
            .n => {
                if ((try in.peekByte()) != '\n') return error.HttpChunkInvalid;
                in.toss(1);
                continue :len .head;
            },
            .rn => {
                const rn = try in.peekArray(2);
                if (rn[0] != '\r' or rn[1] != '\n') return error.HttpChunkInvalid;
                in.toss(2);
                continue :len .head;
            },
            else => |rest| {
                const n = try chunkMove(in, w, limit.min(.limited64(rest.int() - 2)));
                left.* = .init(rest.int() - n);
                return n;
            },
        }
    }

    /// A chunk's size line (RFC 9112 7.1): one or more hex digits, then an extension
    /// from `;` or blank space, then CRLF or a bare LF. Unlike std's ChunkParser it
    /// takes no letter past `f` as a digit, needs a digit, and refuses a size past
    /// u64 instead of wrapping it.
    const ChunkHead = struct {
        state: enum { size, ext, r, data, invalid } = .size,
        chunk_len: u64 = 0,
        digits: u8 = 0,

        fn feed(p: *ChunkHead, bytes: []const u8) usize {
            for (bytes, 0..) |c, i| switch (p.state) {
                .size => switch (c) {
                    '0'...'9', 'a'...'f', 'A'...'F' => {
                        if (p.chunk_len > std.math.maxInt(u64) >> 4) return p.fail(i);
                        p.chunk_len = p.chunk_len << 4 | (std.fmt.charToDigit(c, 16) catch unreachable);
                        p.digits = 1;
                    },
                    ';', ' ', '\t' => p.state = if (p.digits == 0) .invalid else .ext,
                    '\r' => p.state = if (p.digits == 0) .invalid else .r,
                    '\n' => return p.end(i),
                    else => return p.fail(i),
                },
                .ext => switch (c) {
                    '\r' => p.state = .r,
                    '\n' => return p.end(i),
                    else => {},
                },
                .r => return if (c == '\n') p.end(i) else p.fail(i),
                .data, .invalid => return i,
            };
            return bytes.len;
        }

        fn end(p: *ChunkHead, i: usize) usize {
            p.state = if (p.digits == 0) .invalid else .data;
            return i + 1;
        }

        fn fail(p: *ChunkHead, i: usize) usize {
            p.state = .invalid;
            return i;
        }
    };

    fn chunkMove(in: *Reader, w: ?*Writer, limit: std.Io.Limit) Reader.StreamError!usize {
        return if (w) |to| in.stream(to, limit) else in.discard(limit);
    }

    /// The end of a chunked body: its CRLF, or its trailers kept in `trailers`.
    fn chunkTrailers(hr: *http.Reader) (http.Reader.BodyError || Reader.Error)!usize {
        const in = hr.in;
        const rn = try in.peekArray(2);
        if (rn[0] == '\r' and rn[1] == '\n') {
            in.toss(2);
            hr.state = .ready;
            return 0;
        }
        var hp: http.HeadParser = .{ .state = .seen_rn };
        var len: usize = 2;
        while (true) {
            if (in.buffer.len - len == 0) return error.HttpHeadersOversize;
            const remaining = in.buffered()[len..];
            if (remaining.len == 0) {
                try in.fillMore();
                continue;
            }
            len += hp.feed(remaining);
            if (hp.state == .finished) {
                hr.state = .ready;
                hr.trailers = in.buffered()[0..len];
                in.toss(len);
                return 0;
            }
        }
    }

    /// The body as its framing (chunked, a length, or to the close) delivers it,
    /// still in its `Content-Encoding`, whatever the method, as `readerDecompressing`
    /// takes it: `reader` returns none for a PUT, whose answer can carry one. An
    /// answer to a HEAD, and a 1xx, 204 or 304, has none whatever its headers say
    /// (RFC 9110), so one with no length is not read to a close that never comes.
    ///
    /// Asserts that this function is only called once.
    pub fn framedReader(response: *Response, transfer_buffer: []u8) *Reader {
        response.head.invalidateStrings();
        const head = &response.head;
        if (response.request.method == .HEAD or head.status.class() == .informational or
            head.status == .no_content or head.status == .not_modified) return noBody(&response.request.reader);
        const body = response.request.reader.bodyReader(transfer_buffer, head.transfer_encoding, head.content_length);
        ownFraming(&response.request.reader);
        return body;
    }

    /// If compressed body has been negotiated this will return decompressed bytes.
    ///
    /// If the returned `Reader` returns `error.ReadFailed` the error is
    /// available via `bodyErr`.
    ///
    /// Asserts that this function is only called once.
    ///
    /// See also:
    /// * `reader`
    pub fn readerDecompressing(
        response: *Response,
        transfer_buffer: []u8,
        decompress: *http.Decompress,
        decompress_buffer: []u8,
    ) *Reader {
        response.head.invalidateStrings();
        const head = &response.head;
        const body = response.request.reader.bodyReaderDecompressing(
            transfer_buffer,
            head.transfer_encoding,
            head.content_length,
            head.content_encoding,
            decompress,
            decompress_buffer,
        );
        ownFraming(&response.request.reader);
        return body;
    }

    /// After receiving `error.ReadFailed` from the `Reader` returned by
    /// `reader` or `readerDecompressing`, this function accesses the
    /// more specific error code: how the body broke its framing, or how the connection
    /// under it failed; `HttpBodyTruncated` when the body only stopped short of its end,
    /// `ConnectionTimedOut` when nothing more came for the client's `io_timeout_s`.
    /// Null when the transfer did not fail, but a decoder reading it.
    pub fn bodyErr(response: *const Response) ?BodyError {
        const r = response.request;
        const e: BodyError = if (r.reader.body_err) |framing| framing else (r.connection orelse return null).getReadError() orelse return null;
        return switch (e) {
            error.HttpChunkTruncated, error.TlsConnectionTruncated => error.HttpBodyTruncated,
            error.WouldBlock => error.ConnectionTimedOut,
            else => e,
        };
    }

    pub fn iterateTrailers(response: *const Response) http.HeaderIterator {
        const r = &response.request.reader;
        assert(r.state == .ready);
        return .{
            .bytes = r.trailers,
            .index = 0,
            .is_trailer = true,
        };
    }
};

pub const Request = struct {
    /// This field is provided so that clients can observe redirected URIs.
    ///
    /// Its backing memory is externally provided by API users when creating a
    /// request, and then again provided externally via `redirect_buffer` to
    /// `receiveHead`.
    uri: Uri,
    client: *Client,
    /// This is null when the connection is released.
    connection: ?*Connection,
    reader: http.Reader,
    keep_alive: bool,

    method: http.Method,
    version: http.Version = .@"HTTP/1.1",
    transfer_encoding: TransferEncoding,
    redirect_behavior: RedirectBehavior,
    accept_encoding: @TypeOf(default_accept_encoding) = default_accept_encoding,

    /// Whether the request should handle a 100-continue response before sending the request body.
    handle_continue: bool,

    /// Standard headers that have default, but overridable, behavior.
    headers: Headers,

    /// Populated in `receiveHead`; used in `deinit` to determine whether to
    /// discard the body to reuse the connection.
    response_content_length: ?u64 = null,
    /// Populated in `receiveHead`; used in `deinit` to determine whether to
    /// discard the body to reuse the connection.
    response_transfer_encoding: http.TransferEncoding = .none,

    /// These headers are kept including when following a redirect to a
    /// different domain.
    /// Externally-owned; must outlive the Request.
    extra_headers: []const http.Header,

    /// These headers are stripped when following a redirect to a different
    /// domain.
    /// Externally-owned; must outlive the Request.
    privileged_headers: []const http.Header,

    pub const default_accept_encoding: [@typeInfo(http.ContentEncoding).@"enum".fields.len]bool = b: {
        var result: [@typeInfo(http.ContentEncoding).@"enum".fields.len]bool = @splat(false);
        result[@intFromEnum(http.ContentEncoding.gzip)] = true;
        result[@intFromEnum(http.ContentEncoding.deflate)] = true;
        result[@intFromEnum(http.ContentEncoding.identity)] = true;
        break :b result;
    };

    pub const TransferEncoding = union(enum) {
        content_length: u64,
        chunked: void,
        none: void,
    };

    pub const Headers = struct {
        host: Value = .default,
        authorization: Value = .default,
        user_agent: Value = .default,
        connection: Value = .default,
        accept_encoding: Value = .default,
        content_type: Value = .default,

        pub const Value = union(enum) {
            default,
            omit,
            override: []const u8,
        };
    };

    /// Any value other than `not_allowed` or `unhandled` means that integer represents
    /// how many remaining redirects are allowed.
    pub const RedirectBehavior = enum(u16) {
        /// The next redirect will cause an error.
        not_allowed = 0,
        /// Redirects are passed to the client to analyze the redirect response
        /// directly.
        unhandled = std.math.maxInt(u16),
        _,

        pub fn init(n: u16) RedirectBehavior {
            assert(n != std.math.maxInt(u16));
            return @enumFromInt(n);
        }

        pub fn subtractOne(rb: *RedirectBehavior) void {
            switch (rb.*) {
                .not_allowed => unreachable,
                .unhandled => unreachable,
                _ => rb.* = @enumFromInt(@intFromEnum(rb.*) - 1),
            }
        }

        pub fn remaining(rb: RedirectBehavior) u16 {
            assert(rb != .unhandled);
            return @intFromEnum(rb);
        }
    };

    /// Returns the request's `Connection` back to the pool of the `Client`.
    pub fn deinit(r: *Request) void {
        if (r.connection) |connection| {
            connection.closing = connection.closing or switch (r.reader.state) {
                .ready => false,
                .received_head => c: {
                    if (r.method.requestHasBody()) break :c true;
                    if (!r.method.responseHasBody()) break :c false;
                    const reader = r.reader.bodyReader(&.{}, r.response_transfer_encoding, r.response_content_length);
                    _ = reader.discardRemaining() catch |err| switch (err) {
                        error.ReadFailed => break :c true,
                    };
                    break :c r.reader.state != .ready;
                },
                else => true,
            };
            r.client.connection_pool.release(connection);
        }
        r.* = undefined;
    }

    /// Sends and flushes a complete request as only HTTP head, no body.
    pub fn sendBodiless(r: *Request) Writer.Error!void {
        while (true) return r.sendBodilessOnce() catch |e| if (r.resend(e)) continue else e;
    }

    fn sendBodilessOnce(r: *Request) Writer.Error!void {
        try sendBodilessUnflushed(r);
        try r.connection.?.flush();
    }

    /// Whether the request is now on another connection, for its caller to send again,
    /// having failed with `e`: only one without a body, on a kept connection, with none
    /// of its answer read, which is how a server that closes an idle connection as the
    /// request leaves looks (RFC 9112 9.3.1). A connection dialed for it is not `reused`,
    /// so its failure stands.
    fn resend(r: *Request, e: anyerror) bool {
        const lost = r.connection orelse return false;
        if (!lost.reused or r.transfer_encoding != .none or r.method.requestHasBody() or r.method == .CONNECT) return false;
        if (r.reader.in.bufferedLen() != 0) return false;
        switch (e) {
            error.HttpConnectionClosing, error.WriteFailed => {},
            error.ReadFailed => switch (lost.getReadError() orelse return false) {
                error.ConnectionResetByPeer, error.TlsConnectionTruncated => {},
                else => return false,
            },
            else => return false,
        }
        const protocol = Protocol.fromUri(r.uri) orelse return false;
        var host_name_buffer: [Uri.host_name_max]u8 = undefined;
        const host_name = r.uri.getHost(&host_name_buffer) catch return false;
        const next = r.client.connect(host_name, uriPort(r.uri, protocol), protocol) catch return false;
        lost.closing = true;
        r.client.connection_pool.release(lost);
        r.attach(next);
        return true;
    }

    /// `e`, or how the connection was lost when it is what sending the request or reading
    /// the head of its answer failed with: std's `ReadFailed` and `WriteFailed` are a local
    /// file's failures too, which no later try gets past, so whoever sorts errors into
    /// passing and lasting ones cannot tell by them.
    pub fn failure(r: *const Request, e: anyerror) anyerror {
        switch (e) {
            error.HttpConnectionClosing => return error.ServerClosedConnection,
            error.ReadFailed, error.WriteFailed => {},
            else => return e,
        }
        const c = r.connection orelse return error.ConnectionIoFailed;
        if (netconn.ioTimedOut(&c.stream_reader, &c.stream_writer)) return error.ConnectionTimedOut;
        const why: anyerror = (if (e == error.ReadFailed) c.getReadError() else c.stream_writer.err) orelse return error.ConnectionIoFailed;
        return switch (why) {
            error.ConnectionResetByPeer, error.BrokenPipe, error.ConnectionTimedOut => why,
            error.TlsConnectionTruncated => error.ServerClosedConnection,
            else => error.ConnectionIoFailed,
        };
    }

    fn attach(r: *Request, connection: *Connection) void {
        r.connection = connection;
        r.reader = .{
            .in = connection.reader(),
            .state = .ready,
            .interface = undefined,
            .max_head_len = r.client.read_buffer_size,
        };
    }

    /// Sends but does not flush a complete request as only HTTP head, no body.
    pub fn sendBodilessUnflushed(r: *Request) Writer.Error!void {
        assert(r.transfer_encoding == .none);
        assert(!r.method.requestHasBody());
        try sendHead(r);
    }

    /// Transfers the HTTP head over the connection and flushes.
    ///
    /// See also:
    /// * `sendBodyUnflushed`
    pub fn sendBody(r: *Request, buffer: []u8) Writer.Error!http.BodyWriter {
        const result = try sendBodyUnflushed(r, buffer);
        try r.connection.?.flush();
        return result;
    }

    /// Transfers the HTTP head and body over the connection and flushes.
    pub fn sendBodyComplete(r: *Request, body: []u8) Writer.Error!void {
        r.transfer_encoding = .{ .content_length = body.len };
        var bw = try sendBodyUnflushed(r, body);
        bw.writer.end = body.len;
        try bw.end();
        try r.connection.?.flush();
    }

    /// Transfers the HTTP head over the connection, which is not flushed until
    /// `BodyWriter.flush` or `BodyWriter.end` is called.
    ///
    /// See also:
    /// * `sendBody`
    pub fn sendBodyUnflushed(r: *Request, buffer: []u8) Writer.Error!http.BodyWriter {
        assert(r.method.requestHasBody());
        try sendHead(r);
        const http_protocol_output = r.connection.?.writer();
        return switch (r.transfer_encoding) {
            .chunked => .{
                .http_protocol_output = http_protocol_output,
                .state = .init_chunked,
                .writer = .{
                    .buffer = buffer,
                    .vtable = &.{
                        .drain = http.BodyWriter.chunkedDrain,
                        .sendFile = http.BodyWriter.chunkedSendFile,
                    },
                },
            },
            .content_length => |len| .{
                .http_protocol_output = http_protocol_output,
                .state = .{ .content_length = len },
                .writer = .{
                    .buffer = buffer,
                    .vtable = &.{
                        .drain = http.BodyWriter.contentLengthDrain,
                        .sendFile = http.BodyWriter.contentLengthSendFile,
                    },
                },
            },
            .none => .{
                .http_protocol_output = http_protocol_output,
                .state = .none,
                .writer = .{
                    .buffer = buffer,
                    .vtable = &.{
                        .drain = http.BodyWriter.noneDrain,
                        .sendFile = http.BodyWriter.noneSendFile,
                    },
                },
            },
        };
    }

    /// Sends HTTP headers without flushing.
    fn sendHead(r: *Request) Writer.Error!void {
        const uri = r.uri;
        const connection = r.connection.?;
        const w = connection.writer();

        try w.writeAll(@tagName(r.method));
        try w.writeByte(' ');

        if (r.method == .CONNECT) {
            try uri.writeToStream(w, .{ .authority = true });
        } else {
            try uri.writeToStream(w, .{
                .scheme = connection.proxied,
                .authentication = connection.proxied,
                .authority = connection.proxied,
                .path = true,
                .query = true,
            });
        }
        try w.writeByte(' ');
        try w.writeAll(@tagName(r.version));
        try w.writeAll("\r\n");

        if (try emitOverridableHeader("host: ", r.headers.host, w)) {
            try w.writeAll("host: ");
            try uri.writeToStream(w, .{ .authority = true });
            try w.writeAll("\r\n");
        }

        if (try emitOverridableHeader("authorization: ", r.headers.authorization, w)) {
            if (uri.user != null or uri.password != null) {
                try w.writeAll("authorization: ");
                try basic_authorization.write(uri, w);
                try w.writeAll("\r\n");
            }
        }

        if (try emitOverridableHeader("user-agent: ", r.headers.user_agent, w)) {
            try w.writeAll("user-agent: zig/");
            try w.writeAll(builtin.zig_version_string);
            try w.writeAll(" (std.http)\r\n");
        }

        if (try emitOverridableHeader("connection: ", r.headers.connection, w)) {
            if (r.keep_alive) {
                try w.writeAll("connection: keep-alive\r\n");
            } else {
                try w.writeAll("connection: close\r\n");
            }
        }

        if (try emitOverridableHeader("accept-encoding: ", r.headers.accept_encoding, w)) {
            try w.writeAll("accept-encoding: ");
            for (r.accept_encoding, 0..) |enabled, i| {
                if (!enabled) continue;
                const tag: http.ContentEncoding = @enumFromInt(i);
                if (tag == .identity) continue;
                const tag_name = @tagName(tag);
                try w.ensureUnusedCapacity(tag_name.len + 2);
                try w.writeAll(tag_name);
                try w.writeAll(", ");
            }
            w.undo(2);
            try w.writeAll("\r\n");
        }

        switch (r.transfer_encoding) {
            .chunked => try w.writeAll("transfer-encoding: chunked\r\n"),
            .content_length => |len| try w.print("content-length: {d}\r\n", .{len}),
            .none => {},
        }

        if (try emitOverridableHeader("content-type: ", r.headers.content_type, w)) {}

        for ([_][]const http.Header{ r.extra_headers, r.privileged_headers }) |headers| for (headers) |header| {
            assert(header.name.len != 0);

            try w.writeAll(header.name);
            try w.writeAll(": ");
            try w.writeAll(header.value);
            try w.writeAll("\r\n");
        };

        if (connection.proxied) proxy: {
            const proxy = switch (connection.protocol) {
                .plain => r.client.http_proxy,
                .tls => r.client.https_proxy,
            } orelse break :proxy;

            const authorization = proxy.authorization orelse break :proxy;
            try w.writeAll("proxy-authorization: ");
            try w.writeAll(authorization);
            try w.writeAll("\r\n");
        }

        try w.writeAll("\r\n");
    }

    pub const ReceiveHeadError = http.Reader.HeadError || ConnectError || error{
        /// Server sent headers that did not conform to the HTTP protocol.
        ///
        /// To find out more detailed diagnostics, `http.Reader.head_buffer` can be
        /// passed directly to `Request.Head.parse`.
        HttpHeadersInvalid,
        TooManyHttpRedirects,
        /// This can be avoided by calling `receiveHead` before sending the
        /// request body.
        RedirectRequiresResend,
        HttpRedirectLocationMissing,
        HttpRedirectLocationOversize,
        HttpRedirectLocationInvalid,
        HttpContentEncodingUnsupported,
        HttpChunkInvalid,
        HttpChunkTruncated,
        HttpHeadersOversize,
        UnsupportedUriScheme,
        CertificateBundleLoadFailure,

        /// Sending the request failed. Error code can be found on the
        /// `Connection` object.
        WriteFailed,
    };

    /// If handling redirects and the request has no payload, then this
    /// function will automatically follow redirects.
    ///
    /// If a request payload is present, then this function will error with
    /// `error.RedirectRequiresResend`.
    ///
    /// This function takes an auxiliary buffer to store the arbitrarily large
    /// URI which may need to be merged with the previous URI, and that data
    /// needs to survive across different connections, which is where the input
    /// buffer lives.
    ///
    /// `redirect_buffer` must outlive accesses to `Request.uri`. If this
    /// buffer capacity would be exceeded, `error.HttpRedirectLocationOversize`
    /// is returned instead. This buffer may be empty if no redirects are to be
    /// handled.
    ///
    /// If this fails with `error.ReadFailed` then the `Connection.getReadError`
    /// method of `r.connection` can be used to get more detailed information.
    pub fn receiveHead(r: *Request, redirect_buffer: []u8) ReceiveHeadError!Response {
        var aux_buf = redirect_buffer;
        while (true) {
            const head_buffer = r.reader.receiveHead() catch |e| {
                if (!r.resend(e)) return e;
                try r.sendBodiless();
                continue;
            };
            const response: Response = .{
                .request = r,
                .head = Response.Head.parse(head_buffer) catch return error.HttpHeadersInvalid,
            };
            const head = &response.head;

            if (head.status == .@"continue") {
                if (r.handle_continue) continue;
                r.response_transfer_encoding = head.transfer_encoding;
                r.response_content_length = head.content_length;
                return response; // we're not handling the 100-continue
            }

            const connection = r.connection.?;

            if (r.method == .CONNECT and head.status.class() == .success) {
                connection.closing = false;
                r.response_transfer_encoding = head.transfer_encoding;
                r.response_content_length = head.content_length;
                return response;
            }

            connection.closing = !head.keep_alive or !r.keep_alive;

            if (r.method == .HEAD or head.status.class() == .informational or
                head.status == .no_content or head.status == .not_modified)
            {
                r.response_transfer_encoding = head.transfer_encoding;
                r.response_content_length = head.content_length;
                if (head.status.class() != .informational) r.reader.state = .ready;
                return response;
            }

            if (head.status.class() == .redirect and r.redirect_behavior != .unhandled) {
                if (r.redirect_behavior == .not_allowed) {
                    const reader = r.reader.bodyReader(&.{}, head.transfer_encoding, head.content_length);
                    _ = reader.discardRemaining() catch |err| switch (err) {
                        error.ReadFailed => connection.closing = true,
                    };
                    return error.TooManyHttpRedirects;
                }
                try r.redirect(head, &aux_buf);
                try r.sendBodiless();
                continue;
            }

            if (!r.accept_encoding[@intFromEnum(head.content_encoding)])
                return error.HttpContentEncodingUnsupported;

            r.response_transfer_encoding = head.transfer_encoding;
            r.response_content_length = head.content_length;
            return response;
        }
    }

    /// This function takes an auxiliary buffer to store the arbitrarily large
    /// URI which may need to be merged with the previous URI, and that data
    /// needs to survive across different connections, which is where the input
    /// buffer lives.
    ///
    /// `aux_buf` must outlive accesses to `Request.uri`.
    fn redirect(r: *Request, head: *const Response.Head, aux_buf: *[]u8) !void {
        const new_location = head.location orelse return error.HttpRedirectLocationMissing;
        if (new_location.len > aux_buf.*.len) return error.HttpRedirectLocationOversize;
        const location = aux_buf.*[0..new_location.len];
        @memcpy(location, new_location);
        {
            const reader = r.reader.bodyReader(&.{}, head.transfer_encoding, head.content_length);
            _ = reader.discardRemaining() catch |err| switch (err) {
                error.ReadFailed => return r.reader.body_err.?,
            };
        }
        const new_uri = r.uri.resolveInPlace(location.len, aux_buf) catch |err| switch (err) {
            error.UnexpectedCharacter => return error.HttpRedirectLocationInvalid,
            error.InvalidFormat => return error.HttpRedirectLocationInvalid,
            error.InvalidPort => return error.HttpRedirectLocationInvalid,
            error.NoSpaceLeft => return error.HttpRedirectLocationOversize,
        };

        const protocol = Protocol.fromUri(new_uri) orelse return error.UnsupportedUriScheme;
        const old_connection = r.connection.?;
        const old_host = old_connection.host();
        var new_host_name_buffer: [Uri.host_name_max]u8 = undefined;
        const new_host = try new_uri.getHost(&new_host_name_buffer);
        const keep_privileged_headers =
            std.ascii.eqlIgnoreCase(r.uri.scheme, new_uri.scheme) and
            std.ascii.eqlIgnoreCase(old_host, new_host) and
            old_connection.port == (new_uri.port orelse protocol.port());

        r.client.connection_pool.release(old_connection);
        r.connection = null;

        if (!keep_privileged_headers) {
            r.privileged_headers = &.{};
        }

        if (switch (head.status) {
            .see_other => true,
            .moved_permanently, .found => r.method == .POST,
            else => false,
        }) {
            r.method = .GET;
            r.transfer_encoding = .none;
            r.headers.content_type = .omit;
        }

        if (r.transfer_encoding != .none) {
            return error.RedirectRequiresResend;
        }

        if (protocol == .tls) try r.client.loadRoots();
        const new_connection = try r.client.connect(new_host, uriPort(new_uri, protocol), protocol);
        r.uri = new_uri;
        r.attach(new_connection);
        r.redirect_behavior.subtractOne();
    }

    /// Returns true if the default behavior is required, otherwise handles
    /// writing (or not writing) the header.
    fn emitOverridableHeader(prefix: []const u8, v: Headers.Value, bw: *Writer) Writer.Error!bool {
        switch (v) {
            .default => return true,
            .omit => return false,
            .override => |x| {
                var vecs: [3][]const u8 = .{ prefix, x, "\r\n" };
                try bw.writeVecAll(&vecs);
                return false;
            },
        }
    }
};

pub const Proxy = struct {
    protocol: Protocol,
    host: []const u8,
    authorization: ?[]const u8,
    port: u16,
    supports_connect: bool,
};

/// Release all associated resources with the client.
///
/// All pending requests must be de-initialized and all active connections released
/// before calling this function.
pub fn deinit(client: *Client) void {
    assert(client.connection_pool.used.first == null); // There are still active requests.

    client.connection_pool.deinit();
    if (!disable_tls) client.ca_bundle.deinit(client.allocator);

    client.* = undefined;
}

/// Populates `http_proxy` and `https_proxy` via standard proxy environment variables.
/// Asserts the client has no active connections.
/// Uses `arena` for a few small allocations that must outlive the client, or
/// at least until those fields are set to different values.
pub fn initDefaultProxies(client: *Client, arena: Allocator) !void {
    client.connection_pool.mutex.lock();
    defer client.connection_pool.mutex.unlock();

    assert(client.connection_pool.used.first == null); // There are active requests.

    if (client.http_proxy == null) {
        client.http_proxy = try createProxyFromEnvVar(arena, &.{
            "http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY",
        });
    }

    if (client.https_proxy == null) {
        client.https_proxy = try createProxyFromEnvVar(arena, &.{
            "https_proxy", "HTTPS_PROXY", "all_proxy", "ALL_PROXY",
        });
    }
}

fn createProxyFromEnvVar(arena: Allocator, env_var_names: []const []const u8) !?*Proxy {
    const content = for (env_var_names) |name| {
        const content = std.process.getEnvVarOwned(arena, name) catch |err| switch (err) {
            error.EnvironmentVariableNotFound => continue,
            else => |e| return e,
        };

        if (content.len == 0) continue;

        break content;
    } else return null;

    const uri = Uri.parse(content) catch try Uri.parseAfterScheme("http", content);
    const protocol = Protocol.fromUri(uri) orelse return null;
    const raw_host = try uri.getHostAlloc(arena);

    const authorization: ?[]const u8 = if (uri.user != null or uri.password != null) a: {
        const authorization = try arena.alloc(u8, basic_authorization.valueLengthFromUri(uri));
        assert(basic_authorization.value(uri, authorization).len == authorization.len);
        break :a authorization;
    } else null;

    const proxy = try arena.create(Proxy);
    proxy.* = .{
        .protocol = protocol,
        .host = raw_host,
        .authorization = authorization,
        .port = uriPort(uri, protocol),
        .supports_connect = true,
    };
    return proxy;
}

pub const basic_authorization = struct {
    pub const max_user_len = 255;
    pub const max_password_len = 255;
    pub const max_value_len = valueLength(max_user_len, max_password_len);

    pub fn valueLength(user_len: usize, password_len: usize) usize {
        return "Basic ".len + std.base64.standard.Encoder.calcSize(user_len + 1 + password_len);
    }

    pub fn valueLengthFromUri(uri: Uri) usize {
        const user: Uri.Component = uri.user orelse .empty;
        const password: Uri.Component = uri.password orelse .empty;

        var dw: Writer.Discarding = .init(&.{});
        user.formatUser(&dw.writer) catch unreachable; // discarding
        const user_len = dw.count + dw.writer.end;

        dw.count = 0;
        dw.writer.end = 0;
        password.formatPassword(&dw.writer) catch unreachable; // discarding
        const password_len = dw.count + dw.writer.end;

        return valueLength(@intCast(user_len), @intCast(password_len));
    }

    pub fn value(uri: Uri, out: []u8) []u8 {
        var bw: Writer = .fixed(out);
        write(uri, &bw) catch unreachable;
        return bw.buffered();
    }

    pub fn write(uri: Uri, out: *Writer) Writer.Error!void {
        var buf: [max_user_len + 1 + max_password_len]u8 = undefined;
        var w: Writer = .fixed(&buf);
        const user: Uri.Component = uri.user orelse .empty;
        const password: Uri.Component = uri.password orelse .empty;
        user.formatUser(&w) catch unreachable;
        w.writeByte(':') catch unreachable;
        password.formatPassword(&w) catch unreachable;
        try out.print("Basic {b64}", .{w.buffered()});
    }
};

/// Loads the system's CA roots into the bundle unless it has its certificates already.
///
/// Threadsafe.
pub fn loadRoots(client: *Client) error{CertificateBundleLoadFailure}!void {
    if (!@atomicLoad(bool, &client.next_https_rescan_certs, .acquire)) return;
    client.ca_bundle_mutex.lock();
    defer client.ca_bundle_mutex.unlock();
    if (!client.next_https_rescan_certs) return;
    client.ca_bundle.rescan(client.allocator) catch return error.CertificateBundleLoadFailure;
    @atomicStore(bool, &client.next_https_rescan_certs, false, .release);
}

pub const HandshakeError = error{
    TlsInitializationFailed,
    /// The connection was lost before the handshake ended.
    TlsHandshakeInterrupted,
    ConnectionTimedOut,
};

pub const ConnectTcpError = Allocator.Error || HandshakeError || error{
    ConnectionRefused,
    NetworkUnreachable,
    ConnectionTimedOut,
    ConnectionResetByPeer,
    TemporaryNameServerFailure,
    NameServerFailure,
    UnknownHostName,
    HostLacksNetworkAddresses,
    UnexpectedConnectFailure,
    TunnelNotSupported,
    /// The proxy asked for credentials (HTTP 407): none in its URL, or not these.
    ProxyAuthenticationRequired,
    /// The proxy would not open a tunnel to the host.
    ProxyTunnelRefused,
};

/// Reuses a `Connection` if one matching `host` and `port` is already open.
///
/// Threadsafe.
pub fn connectTcp(
    client: *Client,
    host: []const u8,
    port: u16,
    protocol: Protocol,
) ConnectTcpError!*Connection {
    return connectTcpOptions(client, .{ .host = host, .port = port, .protocol = protocol });
}

pub const ConnectTcpOptions = struct {
    host: []const u8,
    port: u16,
    protocol: Protocol,

    proxied_host: ?[]const u8 = null,
    proxied_port: ?u16 = null,
};

pub fn connectTcpOptions(client: *Client, options: ConnectTcpOptions) ConnectTcpError!*Connection {
    const host = options.host;
    const port = options.port;
    const protocol = options.protocol;

    const proxied_host = options.proxied_host orelse host;
    const proxied_port = options.proxied_port orelse port;

    if (client.connection_pool.findConnection(.{
        .host = proxied_host,
        .port = proxied_port,
        .protocol = protocol,
    })) |conn| return conn;

    const stream = netconn.dial(client.allocator, host, port, .{ .io_timeout_s = if (client.io_timeout_s > 0) client.io_timeout_s else null, .connect_s = client.connect_timeout_s }) catch |err| switch (err) {
        error.ConnectionRefused => return error.ConnectionRefused,
        error.NetworkUnreachable => return error.NetworkUnreachable,
        error.ConnectionTimedOut => return error.ConnectionTimedOut,
        error.ConnectionResetByPeer => return error.ConnectionResetByPeer,
        error.TemporaryNameServerFailure => return error.TemporaryNameServerFailure,
        error.NameServerFailure => return error.NameServerFailure,
        error.UnknownHostName => return error.UnknownHostName,
        error.HostLacksNetworkAddresses => return error.HostLacksNetworkAddresses,
        else => return error.UnexpectedConnectFailure,
    };
    errdefer stream.close();

    switch (protocol) {
        .tls => {
            if (disable_tls) return error.TlsInitializationFailed;
            const tc = try Connection.Tls.create(client, proxied_host, proxied_port, stream);
            client.connection_pool.addUsed(&tc.connection);
            return &tc.connection;
        },
        .plain => {
            const pc = try Connection.Plain.create(client, proxied_host, proxied_port, stream);
            client.connection_pool.addUsed(&pc.connection);
            return &pc.connection;
        },
    }
}

pub const ConnectUnixError = Allocator.Error || std.posix.SocketError || error{NameTooLong} || std.posix.ConnectError;

/// Connect to `path` as a unix domain socket. This will reuse a connection if one is already open.
///
/// This function is threadsafe.
pub fn connectUnix(client: *Client, path: []const u8) ConnectUnixError!*Connection {
    if (client.connection_pool.findConnection(.{
        .host = path,
        .port = 0,
        .protocol = .plain,
    })) |node|
        return node;

    const conn = try client.allocator.create(ConnectionPool.Node);
    errdefer client.allocator.destroy(conn);
    conn.* = .{ .data = undefined };

    const stream = try std.net.connectUnixSocket(path);
    errdefer stream.close();

    conn.data = .{
        .stream = stream,
        .tls_client = undefined,
        .protocol = .plain,

        .host = try client.allocator.dupe(u8, path),
        .port = 0,
    };
    errdefer client.allocator.free(conn.data.host);

    client.connection_pool.addUsed(conn);

    return &conn.data;
}

/// Connect to `proxied_host:proxied_port` using the specified proxy with HTTP
/// CONNECT. This will reuse a connection if one is already open.
///
/// This function is threadsafe.
pub fn connectProxied(
    client: *Client,
    proxy: *Proxy,
    proxied_host: []const u8,
    proxied_port: u16,
    protocol: Protocol,
) !*Connection {
    if (!proxy.supports_connect) return error.TunnelNotSupported;

    if (client.connection_pool.findConnection(.{
        .host = proxied_host,
        .port = proxied_port,
        .protocol = protocol,
    })) |node| return node;

    var maybe_valid = false;
    const failed = tunnel: {
        const connection = try client.connectTcpOptions(.{
            .host = proxy.host,
            .port = proxy.port,
            .protocol = proxy.protocol,
            .proxied_host = proxied_host,
            .proxied_port = proxied_port,
        });
        var held: ?*Connection = connection;
        errdefer if (held) |c| {
            c.closing = true;
            client.connection_pool.release(c);
        };

        const auth = [_]http.Header{.{ .name = "proxy-authorization", .value = proxy.authorization orelse "" }};
        var req = client.request(.CONNECT, .{
            .scheme = "http",
            .host = .{ .raw = proxied_host },
            .port = proxied_port,
        }, .{
            .redirect_behavior = .unhandled,
            .connection = connection,
            .extra_headers = if (proxy.authorization != null) &auth else &.{},
        }) catch |err| {
            break :tunnel err;
        };
        defer req.deinit();

        req.sendBodiless() catch |err| break :tunnel err;
        const response = req.receiveHead(&.{}) catch |err| break :tunnel err;

        if (response.head.status.class() == .server_error) {
            maybe_valid = true;
            break :tunnel error.ServerError;
        }

        if (response.head.status == .proxy_auth_required) break :tunnel error.ProxyAuthenticationRequired;
        if (response.head.status != .ok) break :tunnel error.ConnectionRefused;

        req.connection = null;

        connection.closing = false;

        if (protocol == .plain) return connection;
        if (disable_tls) return error.TlsInitializationFailed;
        const stream = connection.getStream();
        {
            client.connection_pool.mutex.lock();
            defer client.connection_pool.mutex.unlock();
            client.connection_pool.used.remove(&connection.pool_node);
        }
        const plain: *Connection.Plain = @alignCast(@fieldParentPtr("connection", connection));
        held = null;
        plain.destroy();
        const tc = Connection.Tls.create(client, proxied_host, proxied_port, stream) catch |err| {
            stream.close();
            return err;
        };
        client.connection_pool.addUsed(&tc.connection);
        return &tc.connection;
    };
    if (failed == error.TlsInitializationFailed) return error.TlsInitializationFailed;
    if (failed == error.OutOfMemory) return error.OutOfMemory;
    if (failed == error.ProxyAuthenticationRequired) return error.ProxyAuthenticationRequired;
    proxy.supports_connect = maybe_valid;
    return error.TunnelNotSupported;
}

pub const ConnectError = ConnectTcpError || RequestError;

/// Connect to `host:port` using the specified protocol. This will reuse a
/// connection if one is already open.
///
/// If a proxy is configured for the client, then the proxy will be used to
/// connect to the host.
///
/// This function is threadsafe.
pub fn connect(
    client: *Client,
    host: []const u8,
    port: u16,
    protocol: Protocol,
) ConnectError!*Connection {
    const proxy = switch (protocol) {
        .plain => client.http_proxy,
        .tls => client.https_proxy,
    } orelse return client.connectTcp(host, port, protocol);

    if (std.ascii.eqlIgnoreCase(proxy.host, host) and
        proxy.port == port and proxy.protocol == protocol)
    {
        return client.connectTcp(host, port, protocol);
    }

    if (bypassesProxy(client.no_proxy, host)) return client.connectTcp(host, port, protocol);

    if (protocol == .tls) return connectProxied(client, proxy, host, port, .tls) catch |err| switch (err) {
        error.TunnelNotSupported => error.ProxyTunnelRefused,
        else => |e| e,
    };

    if (proxy.supports_connect) tunnel: {
        return connectProxied(client, proxy, host, port, .plain) catch |err| switch (err) {
            error.TunnelNotSupported => break :tunnel,
            else => |e| return e,
        };
    }

    const connection = try client.connectTcp(proxy.host, proxy.port, proxy.protocol);
    connection.proxied = true;
    return connection;
}

/// Whether `host` is one of the `no_proxy` entries: the same host, a subdomain of an
/// entry (with or without its leading dot), or any host for `*`; case aside, a
/// trailing port on an entry ignored.
pub fn bypassesProxy(no_proxy: []const []const u8, host_in: []const u8) bool {
    const host = mem.trimRight(u8, mem.trim(u8, host_in, "[]"), ".");
    for (no_proxy) |raw| {
        var e = mem.trim(u8, raw, " \t");
        if (e.len == 0) continue;
        if (mem.eql(u8, e, "*")) return true;
        if (e[0] != '[') if (mem.lastIndexOfScalar(u8, e, ':')) |c| if (mem.indexOfScalar(u8, e, ':') == c) {
            e = e[0..c];
        };
        e = mem.trimRight(u8, mem.trim(u8, e, "[]"), ".");
        const bare = if (e.len > 0 and e[0] == '.') e[1..] else e;
        if (bare.len == 0) continue;
        if (std.ascii.eqlIgnoreCase(host, bare)) return true;
        if (host.len > bare.len and host[host.len - bare.len - 1] == '.' and std.ascii.eqlIgnoreCase(host[host.len - bare.len ..], bare)) return true;
    }
    return false;
}

test "a no_proxy entry takes its host and subdomains, `*` every host" {
    const list = [_][]const u8{ ".corp.example", "minio:9000", "10.0.0.5", " internal " };
    try testing.expect(bypassesProxy(&list, "s3.corp.example"));
    try testing.expect(bypassesProxy(&list, "corp.example"));
    try testing.expect(bypassesProxy(&list, "MINIO"));
    try testing.expect(bypassesProxy(&list, "10.0.0.5"));
    try testing.expect(bypassesProxy(&list, "internal"));
    try testing.expect(!bypassesProxy(&list, "notcorp.example"));
    try testing.expect(!bypassesProxy(&list, "s3.amazonaws.com"));
    try testing.expect(bypassesProxy(&.{"*"}, "anything"));
}

pub const RequestError = ConnectTcpError || error{
    UnsupportedUriScheme,
    UriMissingHost,
    UriHostTooLong,
    CertificateBundleLoadFailure,
    HttpRequestHeaderInvalid,
};

/// Whether a header can be sent as it is: a name with no colon, and no CR or LF in
/// the name or the value, which would end the header and start one never set.
fn headerOk(name: []const u8, value: []const u8) bool {
    return name.len != 0 and mem.indexOfScalar(u8, name, ':') == null and
        mem.indexOfAny(u8, name, "\r\n") == null and mem.indexOfAny(u8, value, "\r\n") == null;
}

/// `headerOk` of every header `options` would send, its overrides of the standard
/// ones included.
fn headersOk(options: RequestOptions) bool {
    for ([_][]const http.Header{ options.extra_headers, options.privileged_headers }) |headers| for (headers) |h| {
        if (!headerOk(h.name, h.value)) return false;
    };
    inline for (std.meta.fields(Request.Headers)) |f| switch (@field(options.headers, f.name)) {
        .override => |v| if (!headerOk(f.name, v)) return false,
        .default, .omit => {},
    };
    return true;
}

pub const RequestOptions = struct {
    version: http.Version = .@"HTTP/1.1",

    /// Automatically ignore 100 Continue responses. This assumes you don't
    /// care, and will have sent the body before you wait for the response.
    ///
    /// If this is not the case AND you know the server will send a 100
    /// Continue, set this to false and wait for a response before sending the
    /// body. If you wait AND the server does not send a 100 Continue before
    /// you finish the request, then the request *will* deadlock.
    handle_continue: bool = true,

    /// If false, close the connection after the one request. If true,
    /// participate in the client connection pool.
    keep_alive: bool = true,

    /// This field specifies whether to automatically follow redirects, and if
    /// so, how many redirects to follow before returning an error.
    ///
    /// This will only follow redirects for repeatable requests (ie. with no
    /// payload or the server has acknowledged the payload).
    redirect_behavior: Request.RedirectBehavior = @enumFromInt(3),

    /// Must be an already acquired connection.
    connection: ?*Connection = null,

    /// Standard headers that have default, but overridable, behavior.
    headers: Request.Headers = .{},
    /// These headers are kept including when following a redirect to a
    /// different domain.
    /// Externally-owned; must outlive the Request.
    extra_headers: []const http.Header = &.{},
    /// These headers are stripped when following a redirect to a different
    /// domain.
    /// Externally-owned; must outlive the Request.
    privileged_headers: []const http.Header = &.{},
};

fn uriPort(uri: Uri, protocol: Protocol) u16 {
    return uri.port orelse protocol.port();
}

/// Open a connection to the host specified by `uri` and prepare to send a HTTP request.
///
/// The caller is responsible for calling `deinit()` on the `Request`.
/// This function is threadsafe.
///
/// A header holding a CR or LF fails with `HttpRequestHeaderInvalid` (`headersOk`),
/// in every build.
pub fn request(
    client: *Client,
    method: http.Method,
    uri: Uri,
    options: RequestOptions,
) RequestError!Request {
    if (!headersOk(options)) return error.HttpRequestHeaderInvalid;

    const protocol = Protocol.fromUri(uri) orelse return error.UnsupportedUriScheme;

    if (protocol == .tls) {
        if (disable_tls) unreachable;
        try client.loadRoots();
    }

    const connection = options.connection orelse c: {
        var host_name_buffer: [Uri.host_name_max]u8 = undefined;
        const host_name = try uri.getHost(&host_name_buffer);
        break :c try client.connect(host_name, uriPort(uri, protocol), protocol);
    };

    return .{
        .uri = uri,
        .client = client,
        .connection = connection,
        .reader = .{
            .in = connection.reader(),
            .state = .ready,
            .interface = undefined,
            .max_head_len = client.read_buffer_size,
        },
        .keep_alive = options.keep_alive,
        .method = method,
        .version = options.version,
        .transfer_encoding = .none,
        .redirect_behavior = options.redirect_behavior,
        .handle_continue = options.handle_continue,
        .headers = options.headers,
        .extra_headers = options.extra_headers,
        .privileged_headers = options.privileged_headers,
    };
}

pub const FetchOptions = struct {
    /// `null` means it will be heap-allocated.
    redirect_buffer: ?[]u8 = null,
    /// `null` means it will be heap-allocated.
    decompress_buffer: ?[]u8 = null,
    redirect_behavior: ?Request.RedirectBehavior = null,
    /// If the server sends a body, it will be written here.
    response_writer: ?*Writer = null,

    location: Location,
    method: ?http.Method = null,
    payload: ?[]const u8 = null,
    raw_uri: bool = false,
    keep_alive: bool = true,

    /// Standard headers that have default, but overridable, behavior.
    headers: Request.Headers = .{},
    /// These headers are kept including when following a redirect to a
    /// different domain.
    /// Externally-owned; must outlive the Request.
    extra_headers: []const http.Header = &.{},
    /// These headers are stripped when following a redirect to a different
    /// domain.
    /// Externally-owned; must outlive the Request.
    privileged_headers: []const http.Header = &.{},

    pub const Location = union(enum) {
        url: []const u8,
        uri: Uri,
    };

    pub const ResponseStorage = struct {
        list: *std.ArrayListUnmanaged(u8),
        /// If null then only the existing capacity will be used.
        allocator: ?Allocator = null,
        append_limit: std.Io.Limit = .unlimited,
    };
};

pub const FetchResult = struct {
    status: http.Status,
};

pub const FetchError = Uri.ParseError || RequestError || Request.ReceiveHeadError || Response.BodyError || error{
    StreamTooLong,
    /// TODO provide optional diagnostics when this occurs or break into more error codes
    WriteFailed,
    UnsupportedCompressionMethod,
};

/// Perform a one-shot HTTP request with the provided options.
///
/// This function is threadsafe.
pub fn fetch(client: *Client, options: FetchOptions) FetchError!FetchResult {
    const uri = switch (options.location) {
        .url => |u| try Uri.parse(u),
        .uri => |u| u,
    };
    const method: http.Method = options.method orelse
        if (options.payload != null) .POST else .GET;

    const redirect_behavior: Request.RedirectBehavior = options.redirect_behavior orelse
        if (options.payload == null) @enumFromInt(3) else .unhandled;

    var req = try request(client, method, uri, .{
        .redirect_behavior = redirect_behavior,
        .headers = options.headers,
        .extra_headers = options.extra_headers,
        .privileged_headers = options.privileged_headers,
        .keep_alive = options.keep_alive,
    });
    defer req.deinit();

    if (options.payload) |payload| {
        req.transfer_encoding = .{ .content_length = payload.len };
        var body = try req.sendBodyUnflushed(&.{});
        try body.writer.writeAll(payload);
        try body.end();
        try req.connection.?.flush();
    } else {
        try req.sendBodiless();
    }

    const redirect_buffer: []u8 = if (redirect_behavior == .unhandled) &.{} else options.redirect_buffer orelse
        try client.allocator.alloc(u8, 8 * 1024);
    defer if (options.redirect_buffer == null) client.allocator.free(redirect_buffer);

    var response = try req.receiveHead(redirect_buffer);

    const response_writer = options.response_writer orelse {
        const reader = response.reader(&.{});
        _ = reader.discardRemaining() catch |err| switch (err) {
            error.ReadFailed => return response.bodyErr() orelse error.ReadFailed,
        };
        return .{ .status = response.head.status };
    };

    const decompress_buffer: []u8 = switch (response.head.content_encoding) {
        .identity => &.{},
        .zstd => options.decompress_buffer orelse try client.allocator.alloc(u8, std.compress.zstd.default_window_len),
        .deflate, .gzip => options.decompress_buffer orelse try client.allocator.alloc(u8, std.compress.flate.max_window_len),
        .compress => return error.UnsupportedCompressionMethod,
    };
    defer if (options.decompress_buffer == null) client.allocator.free(decompress_buffer);

    var transfer_buffer: [64]u8 = undefined;
    var decompress: http.Decompress = undefined;
    const reader = response.readerDecompressing(&transfer_buffer, &decompress, decompress_buffer);

    _ = reader.streamRemaining(response_writer) catch |err| switch (err) {
        error.ReadFailed => return response.bodyErr() orelse error.ReadFailed,
        else => |e| return e,
    };

    return .{ .status = response.head.status };
}

pub fn sameParentDomain(parent_host: []const u8, child_host: []const u8) bool {
    if (!std.ascii.endsWithIgnoreCase(child_host, parent_host)) return false;
    if (child_host.len == parent_host.len) return true;
    if (parent_host.len > child_host.len) return false;
    return child_host[child_host.len - parent_host.len - 1] == '.';
}

test sameParentDomain {
    try testing.expect(!sameParentDomain("foo.com", "bar.com"));
    try testing.expect(sameParentDomain("foo.com", "foo.com"));
    try testing.expect(sameParentDomain("foo.com", "bar.foo.com"));
    try testing.expect(!sameParentDomain("bar.foo.com", "foo.com"));
}

test {
    _ = Response;
}

const RedirectProbe = struct {
    seen: [2048]u8 = undefined,
    seen_len: usize = 0,
    first: [2048]u8 = undefined,
    first_len: usize = 0,

    fn redirectTo(self: *RedirectProbe, server: *net.Server, target_port: u16) void {
        const conn = server.accept() catch return;
        defer conn.stream.close();
        self.first_len = conn.stream.read(&self.first) catch return;
        var wb: [256]u8 = undefined;
        const reply = std.fmt.bufPrint(&wb, "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{d}/b\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", .{target_port}) catch return;
        conn.stream.writeAll(reply) catch return;
    }

    fn record(self: *RedirectProbe, server: *net.Server) void {
        const conn = server.accept() catch return;
        defer conn.stream.close();
        self.seen_len = conn.stream.read(&self.seen) catch return;
        conn.stream.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n") catch return;
    }
};

test "a redirect to another port drops the privileged headers, so a signing token never leaves its origin" {
    const addr = try net.Address.parseIp("127.0.0.1", 0);
    var a_srv = try addr.listen(.{});
    defer a_srv.deinit();
    var b_srv = try addr.listen(.{});
    defer b_srv.deinit();
    var probe = RedirectProbe{};
    const ta = try std.Thread.spawn(.{}, RedirectProbe.redirectTo, .{ &probe, &a_srv, b_srv.listen_address.getPort() });
    const tb = try std.Thread.spawn(.{}, RedirectProbe.record, .{ &probe, &b_srv });

    var client = Client{ .allocator = testing.allocator };
    defer client.deinit();
    var ub: [64]u8 = undefined;
    const url = try std.fmt.bufPrint(&ub, "http://127.0.0.1:{d}/a", .{a_srv.listen_address.getPort()});
    var req = try client.request(.GET, try Uri.parse(url), .{
        .privileged_headers = &.{.{ .name = "x-amz-security-token", .value = "secret" }},
        .extra_headers = &.{.{ .name = "x-basalt-kept", .value = "yes" }},
    });
    defer req.deinit();
    try req.sendBodiless();
    var redirect_buf: [256]u8 = undefined;
    _ = try req.receiveHead(&redirect_buf);
    ta.join();
    tb.join();
    try testing.expect(std.mem.indexOf(u8, probe.first[0..probe.first_len], "x-amz-security-token: secret") != null);
    const seen = probe.seen[0..probe.seen_len];
    try testing.expect(std.mem.indexOf(u8, seen, "x-basalt-kept") != null);
    try testing.expect(std.mem.indexOf(u8, seen, "x-amz-security-token") == null);
}

test "a header holding a CR or LF fails the request in every build, before it connects" {
    var client = Client{ .allocator = testing.allocator };
    defer client.deinit();
    const uri = try Uri.parse("http://127.0.0.1:1/x");
    const bad = [_]RequestOptions{
        .{ .extra_headers = &.{.{ .name = "columns", .value = "`a`\r\nlabel: x" }} },
        .{ .extra_headers = &.{.{ .name = "columns", .value = "`a\nb`" }} },
        .{ .extra_headers = &.{.{ .name = "col\rumns", .value = "a" }} },
        .{ .extra_headers = &.{.{ .name = "", .value = "a" }} },
        .{ .privileged_headers = &.{.{ .name = "x-token", .value = "a\rb" }} },
        .{ .privileged_headers = &.{.{ .name = "x:token", .value = "a" }} },
        .{ .headers = .{ .user_agent = .{ .override = "ua\r\nx: y" } } },
    };
    for (bad) |o| try testing.expectError(error.HttpRequestHeaderInvalid, client.request(.GET, uri, o));
    try testing.expect(headersOk(.{ .extra_headers = &.{.{ .name = "columns", .value = "`a b`,`c`\t" }}, .headers = .{ .content_type = .{ .override = "text/plain" } } }));
}

test "a response head's aws-chunked content coding is dropped, as S3 drops it from a stored object" {
    const plain = try Response.Head.parse("HTTP/1.1 200 OK\r\nContent-Encoding: aws-chunked\r\nContent-Length: 2\r\n\r\n");
    try std.testing.expectEqual(http.ContentEncoding.identity, plain.content_encoding);
    const zipped = try Response.Head.parse("HTTP/1.1 200 OK\r\nContent-Encoding: aws-chunked, gzip\r\n\r\n");
    try std.testing.expectEqual(http.ContentEncoding.gzip, zipped.content_encoding);
    try std.testing.expectError(error.HttpContentEncodingUnsupported, Response.Head.parse("HTTP/1.1 200 OK\r\nContent-Encoding: br\r\n\r\n"));
}

test "a response head ended by a bare LF is refused, never read past its end when its headers are walked" {
    for ([_][]const u8{ "HTTP/1.1 200 OK\n\r\n", "HTTP/1.1 200 OK\r\nContent-Length: 0\n\r\n" }) |bytes| {
        try std.testing.expectError(error.HttpHeadersInvalid, Response.Head.parse(bytes));
    }
    const head = try Response.Head.parse("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    var it = head.iterateHeaders();
    try std.testing.expectEqualStrings("Content-Length", it.next().?.name);
    try std.testing.expect(it.next() == null);
}

/// A `method` request already sent, its answer read from `in` and no connection
/// behind it but `conn`, for reading a response in a test.
fn offlineRequest(in: *Reader, conn: *Connection, method: http.Method, redirects: Request.RedirectBehavior) Request {
    conn.closing = false;
    return .{
        .uri = undefined,
        .client = undefined,
        .connection = conn,
        .reader = .{ .in = in, .state = .ready, .interface = undefined, .max_head_len = in.buffer.len },
        .keep_alive = true,
        .method = method,
        .transfer_encoding = .none,
        .redirect_behavior = redirects,
        .handle_continue = true,
        .headers = .{},
        .extra_headers = &.{},
        .privileged_headers = &.{},
    };
}

test "a TLS handshake the connection is lost in says so, a silent one times out, a refused one fails as TLS, direct or through a proxy" {
    const HelloServer = @import("../testing/http_fake.zig").HelloServer;
    const cases = [_]struct { HelloServer.How, anyerror }{
        .{ .close, error.TlsHandshakeInterrupted },
        .{ .reset, error.TlsHandshakeInterrupted },
        .{ .half_record, error.TlsHandshakeInterrupted },
        .{ .alert, error.TlsInitializationFailed },
        .{ .quiet, error.ConnectionTimedOut },
    };
    for ([_]bool{ false, true }) |proxied| for (cases) |c| {
        var server: HelloServer = undefined;
        try server.start(c[0], proxied);
        defer server.stop();
        var client: Client = .{ .allocator = std.testing.allocator, .io_timeout_s = if (c[0] == .quiet) 1 else 30 };
        defer client.deinit();
        const port = server.listener.listen_address.getPort();
        var proxy: Proxy = .{ .protocol = .plain, .host = "127.0.0.1", .authorization = null, .port = port, .supports_connect = true };
        const got = if (proxied) client.connectProxied(&proxy, "example.invalid", 443, .tls) else client.connectTcp("127.0.0.1", port, .tls);
        try std.testing.expectError(c[1], got);
        if (c[0] == .quiet) try std.testing.expect(mem.endsWith(u8, netconn.noteFor(error.ConnectionTimedOut), ": TLS handshake did not answer within 1 s"));
    };
}

test "a body of known length read in pieces ends at its length, asked again after it held bytes back" {
    var in_buf: [256]u8 = undefined;
    var src = std.testing.Reader.init(&in_buf, &.{.{ .buffer = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello" }});
    var conn: Connection = undefined;
    var req = offlineRequest(&src.interface, &conn, .GET, .not_allowed);
    var resp = try req.receiveHead(&.{});
    var transfer: [64]u8 = undefined;
    const body = resp.framedReader(&transfer);
    var piece: [7]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 5), try body.readSliceShort(&piece));
    try std.testing.expectEqualStrings("hello", piece[0..5]);
    try std.testing.expectEqual(@as(usize, 0), try body.readSliceShort(&piece));
    try std.testing.expectError(error.EndOfStream, body.discardAll(1));
}

test "a body that stops short of its length fails, read or discarded, never taken for the whole one" {
    for ([_]bool{ true, false }) |keep| {
        var in_buf: [256]u8 = undefined;
        var src = std.testing.Reader.init(&in_buf, &.{.{ .buffer = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhello" }});
        var conn: Connection = undefined;
        var req = offlineRequest(&src.interface, &conn, .GET, .not_allowed);
        var resp = try req.receiveHead(&.{});
        var transfer: [64]u8 = undefined;
        const body = resp.framedReader(&transfer);
        var out: [16]u8 = undefined;
        var w = std.Io.Writer.fixed(&out);
        try std.testing.expectError(error.ReadFailed, if (keep) body.streamRemaining(&w) else body.discardRemaining());
        try std.testing.expectEqual(@as(?Response.BodyError, error.HttpBodyTruncated), resp.bodyErr());
    }
}

test "a chunk claiming a size within two bytes of 2^64 fails the body, never overflows" {
    for ([_][]const u8{ "fffffffffffffffe", "ffffffffffffffff" }) |size| {
        var head_buf: [128]u8 = undefined;
        const answer = try std.fmt.bufPrint(&head_buf, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{s}\r\nabc", .{size});
        var in_buf: [256]u8 = undefined;
        var src = std.testing.Reader.init(&in_buf, &.{.{ .buffer = answer }});
        var conn: Connection = undefined;
        var req = offlineRequest(&src.interface, &conn, .GET, .not_allowed);
        var resp = try req.receiveHead(&.{});
        var transfer: [64]u8 = undefined;
        const body = resp.framedReader(&transfer);
        var sink_buf: [16]u8 = undefined;
        var sink = std.Io.Writer.Discarding.init(&sink_buf);
        try std.testing.expectError(error.ReadFailed, body.streamRemaining(&sink.writer));
    }
}

test "a body a HEAD, 204 or 304 cannot carry is an empty reader of the response's own, read in pieces like any other" {
    for ([_]struct { http.Method, []const u8 }{
        .{ .HEAD, "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n" },
        .{ .GET, "HTTP/1.1 204 No Content\r\n\r\n" },
        .{ .GET, "HTTP/1.1 304 Not Modified\r\nContent-Encoding: gzip\r\n\r\n" },
    }) |case| {
        var in_buf: [256]u8 = undefined;
        var src = std.testing.Reader.init(&in_buf, &.{.{ .buffer = case[1] }});
        var conn: Connection = undefined;
        var req = offlineRequest(&src.interface, &conn, case[0], .not_allowed);
        var resp = try req.receiveHead(&.{});
        var transfer: [64]u8 = undefined;
        const body = resp.framedReader(&transfer);
        try std.testing.expect(body != Reader.ending);
        var piece: [7]u8 = undefined;
        try std.testing.expectEqual(@as(usize, 0), try body.readSliceShort(&piece));
        try std.testing.expectError(error.EndOfStream, body.peekByte());
    }
}

/// `answer`'s chunked body read whole into `out`, or the read's failure.
fn readChunked(answer: []const u8, out: []u8) ![]const u8 {
    var in_buf: [256]u8 = undefined;
    var src = std.testing.Reader.init(&in_buf, &.{.{ .buffer = answer }});
    var conn: Connection = undefined;
    var req = offlineRequest(&src.interface, &conn, .GET, .not_allowed);
    var resp = try req.receiveHead(&.{});
    var transfer: [64]u8 = undefined;
    const body = resp.framedReader(&transfer);
    var w = std.Io.Writer.fixed(out);
    _ = try body.streamRemaining(&w);
    return w.buffered();
}

test "a chunk size with a letter past f, no digit, or more than 64 bits fails the body, never read as another length" {
    const head = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
    var out: [64]u8 = undefined;
    try std.testing.expectEqualStrings("abcdefghijklmnopq", try readChunked(head ++ "B;x=1\r\nabcdefghijk\r\n6 \r\nlmnopq\r\n0\r\n\r\n", &out));
    for ([_][]const u8{ "g\r\n0123456789abcdef\r\n0\r\n\r\n", "\r\nabc\r\n0\r\n\r\n", ";x\r\nabc\r\n0\r\n\r\n", "1fffffffffffffff0\r\nabc\r\n0\r\n\r\n", "10000000000000000\r\n\r\n" }) |chunks| {
        var buf: [128]u8 = undefined;
        const answer = try std.fmt.bufPrint(&buf, head ++ "{s}", .{chunks});
        try std.testing.expectError(error.ReadFailed, readChunked(answer, &out));
    }
}

/// Reads `input[1..]` as a server's whole answer to a request, as `objstore` and
/// the format readers take one: `receiveHead` (status line, headers, a 100 Continue
/// skipped, a redirect refused), every header, and the body by its framing
/// (chunked with trailers, a length, or to the close). `input[0]` picks the method, how
/// the bytes arrive (one piece or many small ones), the transfer buffer and how
/// the body is read, so chunk boundaries fall everywhere.
fn fuzzResponse(_: void, input: []const u8) anyerror!void {
    if (input.len == 0) return;
    const sel = input[0];
    const bytes = input[1..];
    var calls: [64]std.testing.Reader.Call = undefined;
    var n: usize = 0;
    const step: usize = if (sel & 0x10 != 0) bytes.len + 1 else (sel >> 5) * 5 + 1;
    var at: usize = 0;
    while (at < bytes.len) : (n += 1) {
        const end = if (n + 1 == calls.len) bytes.len else @min(bytes.len, at + step);
        calls[n] = .{ .buffer = bytes[at..end] };
        at = end;
    }
    var in_buf: [1024]u8 = undefined;
    var src = std.testing.Reader.init(&in_buf, calls[0..n]);
    var conn: Connection = undefined;
    const methods = [_]http.Method{ .GET, .HEAD, .PUT, .POST };
    var req = offlineRequest(&src.interface, &conn, methods[sel & 3], if (sel & 4 != 0) .unhandled else .not_allowed);
    var resp = req.receiveHead(&.{}) catch return;
    var it = resp.head.iterateHeaders();
    while (it.next()) |_| {}
    var small: [1]u8 = undefined;
    var wide: [64]u8 = undefined;
    const body = resp.framedReader(if (sel & 8 != 0) &small else &wide);
    if (sel & 0x20 != 0) {
        var piece: [7]u8 = undefined;
        while (true) {
            const got = body.readSliceShort(&piece) catch return;
            if (got < piece.len) break;
        }
    } else {
        var sink_buf: [16]u8 = undefined;
        var sink = std.Io.Writer.Discarding.init(&sink_buf);
        _ = body.streamRemaining(&sink.writer) catch return;
    }
}

const fuzzResponse_corpus = [_][]const u8{
    "\x00HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 5\r\n\r\nhello",
    "\x21HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n1a;ext=1\r\nabcdefghijklmnopqrstuvwxyz\r\n0\r\nX-Checksum: abc\r\nX-More: 1\r\n\r\n",
    "\x48HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-3/10\r\nContent-Length: 4\r\nConnection: close\r\n\r\nabcd",
    "\x00HTTP/1.1 302 Found\r\nLocation: http://other.example/x\r\nContent-Length: 3\r\n\r\nabc",
    "\x01HTTP/1.1 200 OK\r\nContent-Length: 18446744073709551615\r\n\r\n",
    "\x30HTTP/1.0 200 OK\r\nContent-Encoding: aws-chunked, gzip\r\n\r\nto the close of the connection",
    "\x02HTTP/1.1 204 No Content\r\nTransfer-Encoding: gzip, chunked\r\n\r\n",
    "\x29HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nfffffffffffffff0\r\nabc",
};

test "fuzz: http response head and body framing survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzResponse, .{ .corpus = &fuzzResponse_corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzResponse, &fuzzResponse_corpus);
}
