//! A URL as logs and messages show it, its credentials hidden: the user and password
//! dropped and each query value replaced by `...`, or only its scheme, host and port
//! where a request may yet succeed. std only, so the tracer below every store and
//! the stores themselves share it.

const std = @import("std");

/// `url` as logs and messages show it: without a `user:pass@` and with each query
/// value replaced by `...`, as either may hold a credential. `(url)` when it does
/// not fit `buf`.
pub fn shown(buf: []u8, url: []const u8) []const u8 {
    var w = std.Io.Writer.fixed(buf);
    writeShown(&w, url) catch return "(url)";
    return w.buffered();
}

pub fn writeShown(w: *std.Io.Writer, url: []const u8) std.Io.Writer.Error!void {
    var tail = url;
    if (std.mem.indexOf(u8, tail, "://")) |at| {
        const login = !namesContainer(tail[0..at]);
        try w.writeAll(tail[0 .. at + 3]);
        tail = tail[at + 3 ..];
        const host_end = std.mem.indexOfAny(u8, tail, "/?#") orelse tail.len;
        if (login) if (std.mem.lastIndexOfScalar(u8, tail[0..host_end], '@')) |amp| {
            tail = tail[amp + 1 ..];
        };
    }
    const q = std.mem.indexOfScalar(u8, tail, '?') orelse return w.writeAll(tail);
    try w.writeAll(tail[0 .. q + 1]);
    var it = std.mem.splitScalar(u8, tail[q + 1 ..], '&');
    var first = true;
    while (it.next()) |kv| {
        if (!first) try w.writeByte('&');
        first = false;
        const eq = std.mem.indexOfScalar(u8, kv, '=') orelse kv.len;
        try w.writeAll(kv[0..eq]);
        if (eq < kv.len) try w.writeAll("=...");
    }
}

/// `url`'s scheme, host and port alone, `https://discord.com`, for a line logged
/// while its request may yet succeed: a path or fragment can hold a credential as
/// a query can (a webhook's `/api/webhooks/<id>/<token>`, `#access_token=`), and
/// the login is dropped as `shown` drops it. `(url)` without a `://` or when it
/// does not fit `buf`.
pub fn origin(buf: []u8, url: []const u8) []const u8 {
    var w = std.Io.Writer.fixed(buf);
    writeOrigin(&w, url) catch return "(url)";
    return w.buffered();
}

fn writeOrigin(w: *std.Io.Writer, url: []const u8) std.Io.Writer.Error!void {
    const at = std.mem.indexOf(u8, url, "://") orelse return w.writeAll("(url)");
    const tail = url[at + 3 ..];
    var host = tail[0 .. std.mem.indexOfAny(u8, tail, "/?#") orelse tail.len];
    if (std.mem.lastIndexOfScalar(u8, host, '@')) |amp| host = host[amp + 1 ..];
    try w.writeAll(url[0 .. at + 3]);
    try w.writeAll(host);
}

/// `msg` copied into `buf` with every URL in it as `shown` shows it. A URL is made
/// whole before it is copied, so a message clipped at the end of `buf` never keeps
/// part of a login or a query value.
pub fn shownIn(buf: []u8, msg: []const u8) []const u8 {
    var n: usize = 0;
    var rest = msg;
    while (std.mem.indexOf(u8, rest, "://")) |at| {
        var start = at;
        while (start > 0 and isSchemeChar(rest[start - 1])) start -= 1;
        var end = at + 3 + (std.mem.indexOfAny(u8, rest[at + 3 ..], url_end) orelse rest.len - at - 3);
        if (std.mem.indexOf(u8, rest[at + 3 .. end], "://")) |next| {
            end = at + 3 + next;
            while (end > at + 3 and isSchemeChar(rest[end - 1])) end -= 1;
        }
        const host_end = at + 3 + (std.mem.indexOfAny(u8, rest[at + 3 .. end], "/?#") orelse end - at - 3);
        if (start > 0 and rest[start - 1] == '\'') if (std.mem.lastIndexOfScalar(u8, rest[host_end..end], '\'')) |q| {
            end = host_end + q;
        };
        n += copyClipped(buf[n..], rest[0..start]);
        var one: [2048]u8 = undefined;
        n += copyClipped(buf[n..], shown(&one, rest[start..end]));
        rest = rest[end..];
    }
    n += copyClipped(buf[n..], rest);
    return buf[0..n];
}

/// What ends a URL inside a message: the space, backtick or double quote the
/// message closes it with, none of which a URL holds unencoded, or the scheme of
/// the next URL. A `'` may sit in a login, so it ends only a URL a `'` opened, at
/// its last one past the host.
const url_end = " \t\r\n`\"";

fn isSchemeChar(c: u8) bool {
    return std.ascii.isAlphanumeric(c) or c == '+' or c == '-' or c == '.';
}

/// Whether the scheme ending `before` is Azure's `abfs[s]` or `wasb[s]`, whose
/// `container@account` holds no login.
fn namesContainer(before: []const u8) bool {
    var i = before.len;
    while (i > 0 and std.ascii.isAlphanumeric(before[i - 1])) i -= 1;
    const s = before[i..];
    for ([_][]const u8{ "abfs", "abfss", "wasb", "wasbs" }) |x| if (std.ascii.eqlIgnoreCase(s, x)) return true;
    return false;
}

fn copyClipped(dst: []u8, src: []const u8) usize {
    const k = @min(dst.len, src.len);
    @memcpy(dst[0..k], src[0..k]);
    return k;
}

/// `url` through `shown` for a `{f}` placeholder, with no buffer to size.
pub fn fmtShown(url: []const u8) std.fmt.Alt([]const u8, formatShown) {
    return .{ .data = url };
}

fn formatShown(url: []const u8, w: *std.Io.Writer) std.Io.Writer.Error!void {
    return writeShown(w, url);
}

const testing = std.testing;

test "shown drops userinfo and every query value" {
    var buf: [256]u8 = undefined;
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "https://user:secret@api.example.com/v1/x?api_key=abc&page=2", "https://api.example.com/v1/x?api_key=...&page=..." },
        .{ "http://h/p", "http://h/p" },
        .{ "http://h/p?flag", "http://h/p?flag" },
        .{ "http://h/p?", "http://h/p?" },
        .{ "http://h/p?a=&b", "http://h/p?a=...&b" },
        .{ "http://h/p?a=1&&b=2", "http://h/p?a=...&&b=..." },
        .{ "sftp://u:pw@h/x", "sftp://h/x" },
        .{ "SFTP://u:p@w@h:22/x", "SFTP://h:22/x" },
        .{ "smb://d;u:pw@h/s/x", "smb://h/s/x" },
        .{ "s3://b/k@v", "s3://b/k@v" },
        .{ "http://h?x=@y", "http://h?x=..." },
        .{ "http://u@h#f@g", "http://h#f@g" },
        .{ "http://u:pw@h", "http://h" },
        .{ "/local/a@b?c=d", "/local/a@b?c=..." },
        .{ "abfss://ctr@acct.dfs.core.windows.net/t?sig=x", "abfss://ctr@acct.dfs.core.windows.net/t?sig=..." },
        .{ "", "" },
    };
    for (cases) |c| try testing.expectEqualStrings(c[1], shown(&buf, c[0]));
    var small: [8]u8 = undefined;
    try testing.expectEqualStrings("(url)", shown(&small, "https://h/a/long/path"));
    try testing.expectEqualStrings("http://h", shown(&small, "http://h"));
    var empty: [0]u8 = undefined;
    try testing.expectEqualStrings("", shown(&empty, ""));
    try testing.expectEqualStrings("(url)", shown(&empty, "x"));
}

test "shownIn shows every URL in a message as shown does and leaves the rest as written" {
    var buf: [256]u8 = undefined;
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "`sftp://u:pw@h/x` and `ftp://a:b@c:21/y`", "`sftp://h/x` and `ftp://c:21/y`" },
        .{ "could not read `s3://b/k@v?x=1`", "could not read `s3://b/k@v?x=...`" },
        .{ "could not read `ftp://user:pa'ss@host/a.csv`", "could not read `ftp://host/a.csv`" },
        .{ "value 'sftp://u:pa'ss@h/x?k=v' is not an INT", "value 'sftp://h/x?k=...' is not an INT" },
        .{ "CAST: 'smb://u:pa'ss@srv/s/a b.csv' is not an INT", "CAST: 'smb://srv/s/a b.csv' is not an INT" },
        .{ "'ftp://u:p@h/x','ftp://a:secret@b/y'", "'ftp://h/x','ftp://b/y'" },
        .{ "ftp://u:p@h/x,ftp://a:secret@b/y and 'sftp://u:p@h' failed", "ftp://h/x,ftp://b/y and 'sftp://h' failed" },
        .{ "`az://acct/ctr/x.csv?sv=2024&sig=abc` (403)", "`az://acct/ctr/x.csv?sv=...&sig=...` (403)" },
        .{ "`smb://d;u:p@w@srv/s/a b.csv`", "`smb://srv/s/a b.csv`" },
        .{ "http://u:pw@h", "http://h" },
        .{ "a :// b @c", "a :// b @c" },
        .{ "`abfss://ctr@acct.dfs.core.windows.net/t` or WASBS://c@a.blob.core.windows.net/x", "`abfss://ctr@acct.dfs.core.windows.net/t` or WASBS://c@a.blob.core.windows.net/x" },
        .{ "no url here", "no url here" },
        .{ "", "" },
    };
    for (cases) |c| try testing.expectEqualStrings(c[1], shownIn(&buf, c[0]));
    var small: [12]u8 = undefined;
    try testing.expectEqualStrings("see sftp://h", shownIn(&small, "see sftp://ana:s3cret@h/x"));
}

test "origin keeps only the scheme, host and port: no login, path, query or fragment" {
    var buf: [256]u8 = undefined;
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "https://discord.com/api/webhooks/123/s3cr3t", "https://discord.com" },
        .{ "https://hooks.example.com/hooks/s3cr3t?x=1", "https://hooks.example.com" },
        .{ "https://app.example.com/cb#access_token=s3cr3t", "https://app.example.com" },
        .{ "http://user:s3cr3t@127.0.0.1:8080/items?token=abc", "http://127.0.0.1:8080" },
        .{ "http://u@h#f@g", "http://h" },
        .{ "http://h?k=@v", "http://h" },
        .{ "https://[::1]:8443/p", "https://[::1]:8443" },
        .{ "http://h", "http://h" },
        .{ "/local/a?b=c", "(url)" },
        .{ "", "(url)" },
    };
    for (cases) |c| try testing.expectEqualStrings(c[1], origin(&buf, c[0]));
    var small: [8]u8 = undefined;
    try testing.expectEqualStrings("(url)", origin(&small, "https://a-long-host.example.com/x"));
}

test "shown equals http_client's old redactUrl byte for byte, and fmtShown equals shown" {
    const http_client = @import("../net/http_client.zig");
    const msgfmt = @import("msgfmt.zig");
    const Orig = struct {
        /// http_client's `redactUrl` before it became `shown`, the oracle `shown` must match.
        fn oldRedactUrl(buf: []u8, url: []const u8) []const u8 {
            var w = std.Io.Writer.fixed(buf);
            var rest = url;
            if (std.mem.indexOf(u8, rest, "://")) |at| {
                w.writeAll(rest[0 .. at + 3]) catch return "(url)";
                rest = rest[at + 3 ..];
                const host_end = std.mem.indexOfAny(u8, rest, "/?#") orelse rest.len;
                if (std.mem.lastIndexOfScalar(u8, rest[0..host_end], '@')) |amp| rest = rest[amp + 1 ..];
            }
            const q = std.mem.indexOfScalar(u8, rest, '?') orelse {
                w.writeAll(rest) catch return "(url)";
                return w.buffered();
            };
            w.writeAll(rest[0 .. q + 1]) catch return "(url)";
            var it = std.mem.splitScalar(u8, rest[q + 1 ..], '&');
            var first = true;
            while (it.next()) |kv| {
                if (!first) w.writeByte('&') catch return "(url)";
                first = false;
                const eq = std.mem.indexOfScalar(u8, kv, '=') orelse kv.len;
                w.writeAll(kv[0..eq]) catch return "(url)";
                if (eq < kv.len) w.writeAll("=...") catch return "(url)";
            }
            return w.buffered();
        }
    };
    const urls = [_][]const u8{
        "https://user:secret@api.example.com/v1/x?api_key=abc&page=2",
        "http://h/p",
        "http://h/p?flag",
        "http://h/p?a=&b",
        "sftp://u:pw@h/x",
        "http://u@h#f@g",
        "http://h?x=@y",
        "/local/a@b?c=d",
        "",
        "https://h/a/long/path/that/does/not/fit/the/buffer/at/all",
    };
    var ar = std.heap.ArenaAllocator.init(testing.allocator);
    defer ar.deinit();
    for (urls) |u| for ([_]usize{ 0, 8, 16, 32, 256 }) |cap| {
        const b1 = try ar.allocator().alloc(u8, cap);
        const b2 = try ar.allocator().alloc(u8, cap);
        try testing.expectEqualStrings(Orig.oldRedactUrl(b1, u), shown(b2, u));
        try testing.expectEqualStrings(Orig.oldRedactUrl(b1, u), http_client.redactUrl(b2, u));
    };
    for (urls) |u| {
        var buf: [256]u8 = undefined;
        const s = try msgfmt.allocPrint(ar.allocator(), "{f}", .{fmtShown(u)});
        try testing.expectEqualStrings(shown(&buf, u), s);
    }
}
