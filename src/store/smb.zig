//! An SMB2/3 client, per [MS-SMB2]: enough of the protocol to read, list and
//! write files on a Windows share or a Samba server.
//!
//! Dialects 2.1 through 3.1.1 over direct TCP (445); `max_dialect` lowers the
//! offer for a server that mishandles 3.1.1. Login is NTLMv2 (`net/auth/ntlm.zig`) or
//! Kerberos (`net/auth/krb5.zig`, realm such as `CORP.LOCAL`, KDC looked up when empty,
//! service `cifs/<host>` by default) inside SPNEGO. Every request after login is
//! signed and every signed response checked — Windows 11 24H2 and Server 2025
//! require signing by default, and a server that does not still accepts it:
//! HMAC-SHA256 on 2.1, AES-CMAC on 3.x with keys derived by the SP800-108 KDF
//! ([MS-SMB2] 3.1.4.2), on 3.1.1 over the SHA-512 hash of the negotiate and
//! session setup exchange (pre-authentication integrity). Below 3.1.1, when the offer
//! reached SMB 3, each share opened has the NEGOTIATE confirmed by the server
//! (FSCTL_VALIDATE_NEGOTIATE_INFO, [MS-SMB2] 3.2.5.5), and a NEGOTIATE rewritten in
//! transit ends the connection as a downgrade. Reads and writes are
//! pipelined within the credits the server grants (each I/O at most a megabyte,
//! 16 in flight per handle), matched back to their requests by message id;
//! responses that arrive for another id are held until their own `wait`.
//!
//! A session or share that requires encryption gets it: each message sealed in
//! an SMB2 TRANSFORM_HEADER ([MS-SMB2] 2.2.41) with AES-128-GCM (3.1.1) or
//! AES-128-CCM (3.0, and 3.1.1 when the server picks it), keys derived as the
//! signing key is. A sealed message is not also signed. Nonces are a random
//! prefix and a counter, so none repeats under one key. std has no CCM, so it is
//! here (RFC 3610 with SMB's 11-byte nonce, 4-byte length field, 16-byte tag).
//!
//! Sessions are pooled process-wide, keyed by the full login so another password
//! never inherits a session the first opened. A session idle over 15 s is echoed
//! before reuse, since a server or NAT may have dropped it; a transport error
//! retires it, a file error does not. `CREATE CONNECTION … TYPE smb` registers a
//! name `smb://name/…` resolves to; with a fixed `share` the path is inside it,
//! and a realm selects Kerberos unless `auth` says otherwise. The thread-local
//! failure text never carries a secret.
//!
//! Not here: DFS referrals, oplocks and leases, multichannel.

const std = @import("std");
const platform = @import("../base/platform.zig");
const retry = @import("../net/retry.zig");
const msgfmt = @import("../base/msgfmt.zig");
const driver = @import("../exec/driver.zig");
const netconn = @import("../net/conn.zig");
const remotefs = @import("remotefs.zig");
const scheme = @import("scheme.zig");
const utf16 = @import("../base/utf16.zig");
const ntlm = @import("../net/auth/ntlm.zig");
const krb5 = @import("../net/auth/krb5.zig");
const spnego = @import("../net/auth/spnego.zig");

pub const Error = error{
    SmbProtocol,
    SmbLogonFailure,
    SmbAccessDenied,
    SmbNoSuchFile,
    SmbBadShare,
    SmbSharingViolation,
    SmbEncryptionRequired,
    SmbSignature,
    SmbDowngrade,
    SmbUnsupported,
    SmbFailure,
    SmbDisconnected,
    NotSmbUrl,
};

pub const Config = struct {
    host: []const u8,
    port: u16 = 445,
    user: []const u8,
    password: []const u8,
    domain: []const u8 = "",
    max_dialect: u16 = dialect_311,
    auth: Auth = .ntlm,
    realm: []const u8 = "",
    kdc: []const u8 = "",
    spn: []const u8 = "",
    timeouts: netconn.Timeouts = .{},
};

pub const Auth = enum { ntlm, kerberos };

inline fn fail(e: Error, comptime fmt: []const u8, args: anytype) Error {
    netconn.explainf(e, fmt, args);
    return e;
}

const Command = enum(u16) {
    negotiate = 0,
    session_setup = 1,
    logoff = 2,
    tree_connect = 3,
    tree_disconnect = 4,
    create = 5,
    close = 6,
    read = 8,
    write = 9,
    ioctl = 0x0B,
    echo = 0x0D,
    query_directory = 0x0E,
    set_info = 0x11,
};

const flag_async: u32 = 0x2;
const flag_signed: u32 = 0x8;

const Status = struct {
    const success: u32 = 0;
    const pending: u32 = 0x0000_0103;
    const more_processing: u32 = 0xC000_0016;
    const no_more_files: u32 = 0x8000_0006;
    const end_of_file: u32 = 0xC000_0011;
    const logon_failure: u32 = 0xC000_006D;
    const account_restriction: u32 = 0xC000_006E;
    const password_expired: u32 = 0xC000_0071;
    const account_disabled: u32 = 0xC000_0072;
    const account_locked: u32 = 0xC000_0234;
    const access_denied: u32 = 0xC000_0022;
    const name_not_found: u32 = 0xC000_0034;
    const name_collision: u32 = 0xC000_0035;
    const path_not_found: u32 = 0xC000_003A;
    const sharing_violation: u32 = 0xC000_0043;
    const delete_pending: u32 = 0xC000_0056;
    const bad_network_name: u32 = 0xC000_00CC;
    const file_is_directory: u32 = 0xC000_00BA;
    const not_a_directory: u32 = 0xC000_0103;
    const disk_full: u32 = 0xC000_007F;
};

const dialect_210: u16 = 0x0210;
const dialect_300: u16 = 0x0300;
const dialect_302: u16 = 0x0302;
const dialect_311: u16 = 0x0311;
const all_dialects = [_]u16{ dialect_210, dialect_300, dialect_302, dialect_311 };

/// The dialects a NEGOTIATE offers: 2.1 up to `max`.
fn offered(max: u16) []const u16 {
    var n: usize = 0;
    for (all_dialects) |d| {
        if (d <= max) n += 1;
    }
    return all_dialects[0..n];
}

const signing_enabled: u16 = 0x1;
const signing_required: u16 = 0x2;
const cap_large_mtu: u32 = 0x4;
const cap_encryption: u32 = 0x40;
const client_caps = cap_large_mtu | cap_encryption;

const fsctl_validate_negotiate_info: u32 = 0x0014_0204;
const ioctl_is_fsctl: u32 = 0x1;

const share_flag_encrypt: u32 = 0x8000;
const cipher_ccm: u16 = 1;
const cipher_gcm: u16 = 2;

pub const Access = struct {
    pub const read_data: u32 = 0x1;
    pub const write_data: u32 = 0x2;
    pub const read_attributes: u32 = 0x80;
    pub const delete: u32 = 0x10000;
    pub const synchronize: u32 = 0x100000;
};
const share_all: u32 = 0x7;
const disposition_open: u32 = 1;
const disposition_overwrite_if: u32 = 5;
const option_directory: u32 = 0x1;
const option_non_directory: u32 = 0x40;
const attr_directory: u32 = 0x10;

const header_len = 64;
const io_unit: u32 = 1 << 20;
const max_in_flight = 16;

const Msg = struct {
    status: u32,
    command: u16,
    flags: u32,
    session_id: u64,
    tree_id: u32,
    bytes: []u8,

    fn body(self: Msg) []const u8 {
        return self.bytes[header_len..];
    }
};

pub const Session = struct {
    gpa: std.mem.Allocator,
    stream: std.net.Stream,
    sr: std.net.Stream.Reader,
    sw: std.net.Stream.Writer,
    rbuf: [64 * 1024]u8 = undefined,
    wbuf: [64 * 1024]u8 = undefined,
    cfg: Config,

    dialect: u16 = 0,
    server_signing_required: bool = false,
    client_guid: [16]u8 = undefined,
    server_guid: [16]u8 = undefined,
    server_caps: u32 = 0,
    server_mode: u16 = 0,
    large_mtu: bool = false,
    max_read: u32 = 65536,
    max_write: u32 = 65536,
    cipher: u16 = 0,

    next_id: u64 = 0,
    credits: u32 = 1,
    session_id: u64 = 0,
    signing_key: [16]u8 = undefined,
    signing: bool = false,
    preauth: [64]u8 = [_]u8{0} ** 64,
    /// The message id of the NEGOTIATE or SESSION_SETUP in flight, the only response
    /// that may come unsigned; a response's own command field is the server's to forge.
    preauth_mid: ?u64 = null,

    enc_key: [16]u8 = undefined,
    dec_key: [16]u8 = undefined,
    have_keys: bool = false,
    seal_all: bool = false,
    sealed_trees: [16]u32 = undefined,
    n_sealed: usize = 0,
    nonce_prefix: [4]u8 = undefined,
    nonce_ctr: u64 = 0,

    held: std.AutoHashMap(u64, Msg),
    trees: std.StringHashMap(u32),

    /// The host and user are copied, as a pooled session outlives the URL they came
    /// from. NEGOTIATE and SESSION_SETUP run under `connect_s`, the session after
    /// them under `query_s`.
    pub fn connect(gpa: std.mem.Allocator, cfg: Config) !*Session {
        const self = try gpa.create(Session);
        errdefer gpa.destroy(self);
        var own = cfg;
        own.host = try gpa.dupe(u8, cfg.host);
        errdefer gpa.free(own.host);
        own.user = try gpa.dupe(u8, cfg.user);
        errdefer gpa.free(own.user);
        const stream = netconn.dial(gpa, cfg.host, cfg.port, cfg.timeouts.dialOpts()) catch |e|
            return fail(error.SmbDisconnected, "cannot reach {s}:{d}: {s}", .{ cfg.host, cfg.port, @errorName(e) });
        self.* = .{
            .gpa = gpa,
            .stream = stream,
            .sr = undefined,
            .sw = undefined,
            .cfg = own,
            .held = .init(gpa),
            .trees = .init(gpa),
        };
        self.sr = stream.reader(&self.rbuf);
        self.sw = stream.writer(&self.wbuf);
        errdefer self.release();
        self.negotiate() catch |e| return self.loginFailed(e, "negotiate");
        self.login() catch |e| return self.loginFailed(e, "login");
        cfg.timeouts.sessionUp(stream.handle);
        return self;
    }

    /// `e`, or `ConnectionTimedOut` naming the host and `phase` when the login deadline fired.
    fn loginFailed(self: *Session, e: anytype, phase: []const u8) (@TypeOf(e) || error{ConnectionTimedOut}) {
        return netconn.loginFailed(e, netconn.ioTimedOut(&self.sr, &self.sw), self.cfg.host, self.cfg.port, phase, self.cfg.timeouts.connect_s);
    }

    fn release(self: *Session) void {
        self.stream.close();
        var it = self.held.valueIterator();
        while (it.next()) |m| self.gpa.free(m.bytes);
        self.held.deinit();
        var tk = self.trees.keyIterator();
        while (tk.next()) |k| self.gpa.free(k.*);
        self.trees.deinit();
    }

    pub fn close(self: *Session) void {
        if (self.session_id != 0) {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u16, b[0..2], 4, .little);
            std.mem.writeInt(u16, b[2..4], 0, .little);
            if (self.send(.logoff, 0, &b, 1)) |id| {
                if (self.wait(id)) |m| self.gpa.free(m.bytes) else |_| {}
            } else |_| {}
        }
        const gpa = self.gpa;
        self.release();
        gpa.free(self.cfg.host);
        gpa.free(self.cfg.user);
        gpa.destroy(self);
    }

    /// Sends one request and returns its message id. Asks for 256 credits, since
    /// credits bound how many requests may be in flight.
    fn send(self: *Session, cmd: Command, tree_id: u32, body: []const u8, credit_charge: u16) Error!u64 {
        const msg = self.gpa.alloc(u8, header_len + body.len) catch return error.SmbFailure;
        defer self.gpa.free(msg);
        @memset(msg[0..header_len], 0);
        @memcpy(msg[0..4], "\xfeSMB");
        std.mem.writeInt(u16, msg[4..6], 64, .little);
        std.mem.writeInt(u16, msg[6..8], if (self.dialect == 0) 0 else credit_charge, .little);
        std.mem.writeInt(u16, msg[12..14], @intFromEnum(cmd), .little);
        std.mem.writeInt(u16, msg[14..16], 256, .little);
        const id = self.next_id;
        self.next_id += @max(credit_charge, 1);
        std.mem.writeInt(u64, msg[24..32], id, .little);
        std.mem.writeInt(u32, msg[36..40], tree_id, .little);
        std.mem.writeInt(u64, msg[40..48], self.session_id, .little);
        @memcpy(msg[header_len..], body);
        const seal = self.sealed(cmd, tree_id);
        if (self.signing and cmd != .negotiate and !seal) {
            std.mem.writeInt(u32, msg[16..20], flag_signed, .little);
            const sig = self.sign(msg);
            @memcpy(msg[48..64], &sig);
        }
        if (cmd == .negotiate or cmd == .session_setup) {
            self.preauthAdd(msg);
            self.preauth_mid = id;
        }
        self.credits -|= @max(credit_charge, 1);
        const w = &self.sw.interface;
        var nb: [4]u8 = undefined;
        if (seal) {
            var th: [52]u8 = undefined;
            const ct = self.gpa.alloc(u8, msg.len) catch return error.SmbFailure;
            defer self.gpa.free(ct);
            self.encrypt(&th, ct, msg);
            std.mem.writeInt(u32, &nb, @intCast(th.len + ct.len), .big);
            w.writeAll(&nb) catch return error.SmbDisconnected;
            w.writeAll(&th) catch return error.SmbDisconnected;
            w.writeAll(ct) catch return error.SmbDisconnected;
        } else {
            std.mem.writeInt(u32, &nb, @intCast(msg.len), .big);
            w.writeAll(&nb) catch return error.SmbDisconnected;
            w.writeAll(msg) catch return error.SmbDisconnected;
        }
        w.flush() catch return error.SmbDisconnected;
        return id;
    }

    /// Reads frames until `id`'s response arrives, holding others; an interim
    /// STATUS_PENDING is skipped. A second final response for a message id already
    /// held is a protocol violation, refused rather than kept over the first.
    fn wait(self: *Session, id: u64) Error!Msg {
        if (self.held.fetchRemove(id)) |kv| return kv.value;
        while (true) {
            const r = self.sr.interface();
            const nb = r.takeArray(4) catch return error.SmbDisconnected;
            const len = std.mem.readInt(u32, nb, .big) & 0x00ff_ffff;
            if (len < header_len) return fail(error.SmbProtocol, "short frame from the server", .{});
            const frame = self.gpa.alloc(u8, len) catch return error.SmbFailure;
            r.readSliceAll(frame) catch {
                self.gpa.free(frame);
                return error.SmbDisconnected;
            };
            var was_sealed = false;
            const bytes = if (std.mem.eql(u8, frame[0..4], "\xfdSMB")) blk: {
                defer self.gpa.free(frame);
                was_sealed = true;
                break :blk try self.decrypt(frame);
            } else frame;
            errdefer self.gpa.free(bytes);
            if (bytes.len < header_len or !std.mem.eql(u8, bytes[0..4], "\xfeSMB"))
                return fail(error.SmbProtocol, "not an SMB2 message", .{});
            const m = Msg{
                .status = std.mem.readInt(u32, bytes[8..12], .little),
                .command = std.mem.readInt(u16, bytes[12..14], .little),
                .flags = std.mem.readInt(u32, bytes[16..20], .little),
                .session_id = std.mem.readInt(u64, bytes[40..48], .little),
                .tree_id = std.mem.readInt(u32, bytes[36..40], .little),
                .bytes = bytes,
            };
            self.credits +|= std.mem.readInt(u16, bytes[14..16], .little);
            const mid = std.mem.readInt(u64, bytes[24..32], .little);
            if (m.flags & flag_async != 0 and m.status == Status.pending) {
                self.gpa.free(bytes);
                continue;
            }
            const pre_auth = self.preauth_mid == mid;
            if (!was_sealed and !pre_auth and self.sealedTree(m.tree_id))
                return fail(error.SmbSignature, "a response came unencrypted on an encrypted session or share — the message may have been altered", .{});
            if (self.signing and !was_sealed and !pre_auth and m.flags & flag_signed == 0)
                return fail(error.SmbSignature, "a response came unsigned on a signed session — the message may have been altered", .{});
            if (m.flags & flag_signed != 0 and self.signing and !was_sealed) {
                var sig: [16]u8 = undefined;
                @memcpy(&sig, bytes[48..64]);
                @memset(bytes[48..64], 0);
                const want = self.sign(bytes);
                if (!std.crypto.timing_safe.eql([16]u8, sig, want))
                    return fail(error.SmbSignature, "a response's signature does not match — the session key is wrong, or the message was altered", .{});
                @memcpy(bytes[48..64], &sig);
            }
            if (mid == id) return m;
            const slot = self.held.getOrPut(mid) catch return error.SmbFailure;
            if (slot.found_existing)
                return fail(error.SmbProtocol, "the server answered message id {d} twice", .{mid});
            slot.value_ptr.* = m;
        }
    }

    fn call(self: *Session, cmd: Command, tree_id: u32, body: []const u8, credit_charge: u16) Error!Msg {
        return self.wait(try self.send(cmd, tree_id, body, credit_charge));
    }

    fn sign(self: *Session, msg: []const u8) [16]u8 {
        var out: [16]u8 = undefined;
        if (self.dialect >= dialect_300) {
            std.crypto.auth.cmac.CmacAes128.create(&out, msg, &self.signing_key);
        } else {
            var full: [32]u8 = undefined;
            std.crypto.auth.hmac.sha2.HmacSha256.create(&full, msg, &self.signing_key);
            @memcpy(&out, full[0..16]);
        }
        return out;
    }

    fn preauthAdd(self: *Session, msg: []const u8) void {
        if (self.dialect != 0 and self.dialect != dialect_311) return;
        var h = std.crypto.hash.sha2.Sha512.init(.{});
        h.update(&self.preauth);
        h.update(msg);
        h.final(&self.preauth);
    }

    /// NEGOTIATE ([MS-SMB2] 2.2.3); on 3.1.1 with preauth-integrity (SHA-512) and
    /// encryption (GCM, CCM) contexts, 8-aligned from the SMB2 header.
    fn negotiate(self: *Session) Error!void {
        const dialects = offered(self.cfg.max_dialect);
        const with_contexts = self.cfg.max_dialect >= dialect_311;
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        std.crypto.random.bytes(&self.client_guid);
        put16(&b, 36);
        put16(&b, dialects.len);
        put16(&b, signing_enabled);
        put16(&b, 0);
        put32(&b, client_caps);
        b.appendSlice(&self.client_guid) catch return error.SmbFailure;
        const ctx_offset_at = b.items.len;
        put32(&b, 0);
        put16(&b, if (with_contexts) 2 else 0);
        put16(&b, 0);
        for (dialects) |d| put16(&b, d);
        if (!with_contexts) {
            const m = try self.call(.negotiate, 0, b.items, 0);
            return self.negotiated(m);
        }
        while ((header_len + b.items.len) % 8 != 0) b.append(0) catch return error.SmbFailure;
        std.mem.writeInt(u32, b.items[ctx_offset_at..][0..4], @intCast(header_len + b.items.len), .little);
        var salt: [32]u8 = undefined;
        std.crypto.random.bytes(&salt);
        put16(&b, 1);
        put16(&b, 38);
        put32(&b, 0);
        put16(&b, 1);
        put16(&b, 32);
        put16(&b, 1);
        b.appendSlice(&salt) catch return error.SmbFailure;
        while ((header_len + b.items.len) % 8 != 0) b.append(0) catch return error.SmbFailure;
        put16(&b, 2);
        put16(&b, 6);
        put32(&b, 0);
        put16(&b, 2);
        put16(&b, 2);
        put16(&b, 1);

        return self.negotiated(try self.call(.negotiate, 0, b.items, 0));
    }

    fn negotiated(self: *Session, m: Msg) Error!void {
        defer self.gpa.free(m.bytes);
        if (m.status != Status.success)
            return fail(error.SmbProtocol, "the server refused to negotiate (status 0x{x:0>8})", .{m.status});
        const r = m.body();
        if (r.len < 64) return fail(error.SmbProtocol, "short NEGOTIATE response", .{});
        const mode = std.mem.readInt(u16, r[2..4], .little);
        self.dialect = std.mem.readInt(u16, r[4..6], .little);
        const ctx_count = std.mem.readInt(u16, r[6..8], .little);
        const caps = std.mem.readInt(u32, r[24..28], .little);
        self.max_read = std.mem.readInt(u32, r[32..36], .little);
        self.max_write = std.mem.readInt(u32, r[36..40], .little);
        self.server_mode = mode;
        self.server_caps = caps;
        @memcpy(&self.server_guid, r[8..24]);
        self.server_signing_required = mode & signing_required != 0;
        self.large_mtu = caps & cap_large_mtu != 0;
        switch (self.dialect) {
            dialect_210, dialect_300, dialect_302, dialect_311 => {},
            else => return fail(error.SmbUnsupported, "the server chose SMB dialect 0x{x:0>4}; basalt speaks 2.1 to 3.1.1", .{self.dialect}),
        }
        if (self.dialect == dialect_311) {
            self.preauthAdd(m.bytes);
            const off = std.mem.readInt(u32, r[60..64], .little);
            var at: usize = off;
            var k: usize = 0;
            while (k < ctx_count and at + 8 <= m.bytes.len) : (k += 1) {
                const ty = std.mem.readInt(u16, m.bytes[at..][0..2], .little);
                const n: usize = std.mem.readInt(u16, m.bytes[at + 2 ..][0..2], .little);
                if (n > m.bytes.len - at - 8) break;
                const data = m.bytes[at + 8 ..][0..n];
                if (ty == 2 and n >= 4) self.cipher = std.mem.readInt(u16, data[2..4], .little);
                at = std.mem.alignForward(usize, at + 8 + n, 8);
            }
        }
    }

    fn login(self: *Session) Error!void {
        switch (self.cfg.auth) {
            .ntlm => try self.loginNtlm(),
            .kerberos => try self.loginKerberos(),
        }
    }

    /// The service's SPN: `cifs/<host>`, unless the `spn` option names another.
    fn servicePrincipal(self: *const Session, buf: []u8) Error![]const u8 {
        if (self.cfg.spn.len > 0) return self.cfg.spn;
        return std.fmt.bufPrint(buf, "cifs/{s}", .{self.cfg.host}) catch error.SmbFailure;
    }

    /// One round: AP-REQ in SPNEGO, the AP-REP checked so the server proves it holds
    /// the service key, and the reply's signature checked with the key it yields.
    fn loginKerberos(self: *Session) Error!void {
        var realm_buf: [256]u8 = undefined;
        const cred = krb5.credential(self.cfg.user, self.cfg.password, self.cfg.realm, self.cfg.kdc, &realm_buf) orelse
            return fail(error.SmbLogonFailure, "kerberos needs the realm — the `realm` option, or a user written me@CORP.LOCAL", .{});
        var spn_buf: [300]u8 = undefined;
        const spn = try self.servicePrincipal(&spn_buf);
        const t = krb5.serviceTicket(self.gpa, cred, spn) catch |e| return krbFailed(e);
        const ctx = krb5.initContext(self.gpa, cred, &t) catch |e| return krbFailed(e);
        defer self.gpa.free(ctx.token);
        const tok = spnego.initWith(self.gpa, &.{ &spnego.oid_krb5, &spnego.oid_ms_krb5 }, ctx.token) catch return error.SmbFailure;
        defer self.gpa.free(tok);

        const m = try self.sessionSetup(tok, null);
        defer self.gpa.free(m.bytes);
        if (m.status == Status.more_processing)
            return fail(error.SmbUnsupported, "the server asked for a second Kerberos round, which basalt does not do", .{});
        if (m.status != Status.success) return self.logonFailed(m.status);
        self.session_id = m.session_id;
        const reply = spnego.token(sessionBlob(m)) orelse
            return fail(error.SmbLogonFailure, "the server accepted the ticket without proving itself (no AP-REP)", .{});
        const key = krb5.acceptReply(self.gpa, &ctx, reply) catch |e| return krbFailed(e);
        self.deriveSigningKey(key.bytes[0..16].*);
        self.signing = true;
        if (m.flags & flag_signed != 0) {
            var sig: [16]u8 = undefined;
            @memcpy(&sig, m.bytes[48..64]);
            @memset(m.bytes[48..64], 0);
            const want = self.sign(m.bytes);
            if (!std.crypto.timing_safe.eql([16]u8, sig, want))
                return fail(error.SmbSignature, "the server's login reply is not signed with the Kerberos session key", .{});
        }
        try self.loggedIn(m);
    }

    /// NTLMv2 in SPNEGO, naming the service's SPN as its target. When the challenge has a
    /// timestamp and grants NTLM signing, the Type 3 carries a MIC over the three NTLM
    /// messages and, as MS-SPNG 3.1.5.1 then requires, the mechListMIC over the
    /// mechanisms offered; the server's must come back with its last reply (RFC 4178 §5 c).
    /// On 3.1.1 the pre-authentication hash under the signed last reply also covers them.
    fn loginNtlm(self: *Session) Error!void {
        const cred = ntlm.Credential{ .domain = self.cfg.domain, .user = self.cfg.user, .password = self.cfg.password };
        const t1 = ntlm.negotiate(self.gpa, .spnego) catch return error.SmbFailure;
        defer self.gpa.free(t1);
        const init_tok = spnego.init(self.gpa, t1) catch return error.SmbFailure;
        defer self.gpa.free(init_tok);

        const m1 = try self.sessionSetup(init_tok, null);
        defer self.gpa.free(m1.bytes);
        if (m1.status != Status.more_processing) return self.logonFailed(m1.status);
        self.session_id = m1.session_id;
        self.preauthAdd(m1.bytes);
        const chal = spnego.token(sessionBlob(m1)) orelse
            return fail(error.SmbProtocol, "the server's SPNEGO reply carries no NTLM challenge", .{});

        var nonce: [8]u8 = undefined;
        std.crypto.random.bytes(&nonce);
        var spn_buf: [300]u8 = undefined;
        const ex = ntlm.Exchange{ .negotiate = t1, .challenge = chal, .spn = try self.servicePrincipal(&spn_buf), .mic = .spnego };
        const auth = ntlm.authenticateKeyed(self.gpa, cred, ex, ntlm.filetimeNow(), nonce) catch |e| switch (e) {
            error.OutOfMemory => return error.SmbFailure,
            error.NtlmDowngrade => return fail(error.SmbDowngrade, "the server's NTLM challenge lacks the timestamp, extended session security or signing every SMB2 server offers, so the login could not carry its integrity check (MIC); a man in the middle may have stripped them", .{}),
            else => return fail(error.SmbProtocol, "the server's NTLM challenge is malformed", .{}),
        };
        defer self.gpa.free(auth.msg);
        var list_mic: [16]u8 = undefined;
        if (auth.signer) |s| list_mic = s.sign(0, &spnego.ntlm_mech_list);
        const resp_tok = spnego.response(self.gpa, auth.msg, if (auth.signer != null) &list_mic else null) catch return error.SmbFailure;
        defer self.gpa.free(resp_tok);

        const m2 = try self.sessionSetup(resp_tok, auth.session_key);
        defer self.gpa.free(m2.bytes);
        if (m2.status != Status.success) return self.logonFailed(m2.status);
        try checkMechListMic(auth.signer, sessionBlob(m2));
        try self.loggedIn(m2);
    }

    /// The successful last SESSION_SETUP reply ([MS-SMB2] 3.2.5.3.1), its signature
    /// already checked when it carries one. A guest or anonymous session has no key
    /// and is refused. Any other reply must come signed on 3.1.1, and on an older
    /// dialect when the server requires signing, as such a server signs it: the
    /// session flags, ENCRYPT_DATA among them, are the server's word only once signed.
    fn loggedIn(self: *Session, m: Msg) Error!void {
        if (m.body().len < 4) return fail(error.SmbProtocol, "short SESSION_SETUP response", .{});
        const flags = std.mem.readInt(u16, m.body()[2..4], .little);
        if (flags & 0x3 != 0)
            return fail(error.SmbLogonFailure, "the server logged {s} in as a guest — check the user name and password", .{self.cfg.user});
        if (m.flags & flag_signed == 0 and (self.dialect == dialect_311 or self.server_signing_required))
            return fail(error.SmbSignature, "the server's login reply came unsigned on SMB {s}, where the server signs it — the message may have been altered", .{dialectName(self.dialect)});
        if (flags & 0x4 != 0) {
            if (!self.have_keys) return fail(error.SmbEncryptionRequired, "the server requires an encrypted session, which needs SMB 3 with a cipher it shares with basalt", .{});
            self.seal_all = true;
        }
    }

    /// With `key`, the last round: its response is signed with a key that on 3.1.1
    /// hashes this very request, so the key is derived between send and read.
    fn sessionSetup(self: *Session, token: []const u8, key: ?[16]u8) Error!Msg {
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        put16(&b, 25);
        b.append(0) catch return error.SmbFailure;
        b.append(@intCast(signing_enabled)) catch return error.SmbFailure;
        put32(&b, 0);
        put32(&b, 0);
        put16(&b, header_len + 24);
        put16(&b, @intCast(token.len));
        put64(&b, 0);
        b.appendSlice(token) catch return error.SmbFailure;
        self.signing = false;
        const id = try self.send(.session_setup, 0, b.items, 1);
        if (key) |k| {
            self.deriveSigningKey(k);
            self.signing = true;
        }
        const m = self.wait(id) catch |e| {
            self.signing = false;
            return e;
        };
        if (m.status != Status.success) self.signing = false;
        return m;
    }

    fn sessionBlob(m: Msg) []const u8 {
        const r = m.body();
        if (r.len < 8) return &.{};
        const off: usize = std.mem.readInt(u16, r[4..6], .little);
        const n: usize = std.mem.readInt(u16, r[6..8], .little);
        if (off > m.bytes.len or n > m.bytes.len - off) return &.{};
        return m.bytes[off..][0..n];
    }

    fn logonFailed(self: *Session, status: u32) Error {
        return switch (status) {
            Status.logon_failure => fail(error.SmbLogonFailure, "the server refused the user name or password for {s}", .{self.cfg.user}),
            Status.account_disabled => fail(error.SmbLogonFailure, "the account {s} is disabled", .{self.cfg.user}),
            Status.account_locked => fail(error.SmbLogonFailure, "the account {s} is locked out", .{self.cfg.user}),
            Status.password_expired => fail(error.SmbLogonFailure, "the password of {s} has expired", .{self.cfg.user}),
            Status.account_restriction => fail(error.SmbLogonFailure, "an account restriction refused {s} (an empty password, or a logon-hours or workstation rule)", .{self.cfg.user}),
            Status.access_denied => fail(error.SmbAccessDenied, "the server refused the session for {s}", .{self.cfg.user}),
            else => fail(error.SmbLogonFailure, "login failed (status 0x{x:0>8})", .{status}),
        };
    }

    fn deriveSigningKey(self: *Session, session_key: [16]u8) void {
        std.crypto.random.bytes(&self.nonce_prefix);
        switch (self.dialect) {
            dialect_210 => self.signing_key = session_key,
            dialect_300, dialect_302 => {
                self.signing_key = kdf(&session_key, "SMB2AESCMAC\x00", "SmbSign\x00");
                self.enc_key = kdf(&session_key, "SMB2AESCCM\x00", "ServerIn \x00");
                self.dec_key = kdf(&session_key, "SMB2AESCCM\x00", "ServerOut\x00");
                self.cipher = cipher_ccm;
                self.have_keys = true;
            },
            else => {
                self.signing_key = kdf(&session_key, "SMBSigningKey\x00", &self.preauth);
                self.enc_key = kdf(&session_key, "SMBC2SCipherKey\x00", &self.preauth);
                self.dec_key = kdf(&session_key, "SMBS2CCipherKey\x00", &self.preauth);
                self.have_keys = self.cipher == cipher_ccm or self.cipher == cipher_gcm;
            },
        }
    }

    fn sealed(self: *Session, cmd: Command, tree_id: u32) bool {
        if (cmd == .negotiate or cmd == .session_setup) return false;
        return self.sealedTree(tree_id);
    }

    fn sealedTree(self: *Session, tree_id: u32) bool {
        if (self.seal_all) return true;
        for (self.sealed_trees[0..self.n_sealed]) |t| if (t == tree_id) return true;
        return false;
    }

    fn encrypt(self: *Session, th: *[52]u8, ct: []u8, msg: []const u8) void {
        @memset(th, 0);
        @memcpy(th[0..4], "\xfdSMB");
        @memcpy(th[20..24], &self.nonce_prefix);
        std.mem.writeInt(u64, th[24..32], self.nonce_ctr, .little);
        self.nonce_ctr += 1;
        std.mem.writeInt(u32, th[36..40], @intCast(msg.len), .little);
        std.mem.writeInt(u16, th[42..44], 1, .little);
        std.mem.writeInt(u64, th[44..52], self.session_id, .little);
        const aad = th[20..52];
        if (self.cipher == cipher_gcm) {
            std.crypto.aead.aes_gcm.Aes128Gcm.encrypt(ct, th[4..20], msg, aad, th[20..32].*, self.enc_key);
        } else {
            ccmEncrypt(ct, th[4..20], msg, aad, th[20..31].*, self.enc_key);
        }
    }

    fn decrypt(self: *Session, frame: []const u8) Error![]u8 {
        if (frame.len < 52 or !self.have_keys) return fail(error.SmbProtocol, "a sealed message the session has no key for", .{});
        const size = std.mem.readInt(u32, frame[36..40], .little);
        if (size != frame.len - 52) return fail(error.SmbProtocol, "a sealed message's size does not match its frame", .{});
        const out = self.gpa.alloc(u8, size) catch return error.SmbFailure;
        errdefer self.gpa.free(out);
        const aad = frame[20..52];
        const ok = if (self.cipher == cipher_gcm)
            std.crypto.aead.aes_gcm.Aes128Gcm.decrypt(out, frame[52..], frame[4..20].*, aad, frame[20..32].*, self.dec_key)
        else
            ccmDecrypt(out, frame[52..], frame[4..20].*, aad, frame[20..31].*, self.dec_key);
        ok catch return fail(error.SmbSignature, "a sealed response does not authenticate — the session key is wrong, or the message was altered", .{});
        return out;
    }

    /// The tree id of `share`, connecting on first use. A share requiring encryption
    /// denies a session that cannot seal outright, so that is reported by name.
    pub fn tree(self: *Session, share: []const u8) Error!u32 {
        var low_buf: [256]u8 = undefined;
        if (share.len > low_buf.len) return fail(error.SmbBadShare, "share name too long", .{});
        const low = std.ascii.lowerString(&low_buf, share);
        if (self.trees.get(low)) |t| return t;

        const unc = msgfmt.allocPrint(self.gpa, "\\\\{s}\\{s}", .{ self.cfg.host, share }) catch return error.SmbFailure;
        defer self.gpa.free(unc);
        const path = utf16.encodeLeAlloc(self.gpa, unc) catch return error.SmbFailure;
        defer self.gpa.free(path);
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        put16(&b, 9);
        put16(&b, 0);
        put16(&b, header_len + 8);
        put16(&b, @intCast(path.len));
        b.appendSlice(path) catch return error.SmbFailure;
        const m = try self.call(.tree_connect, 0, b.items, 1);
        defer self.gpa.free(m.bytes);
        switch (m.status) {
            Status.success => {},
            Status.bad_network_name => return fail(error.SmbBadShare, "no share named {s} on {s}", .{ share, self.cfg.host }),
            Status.access_denied => return if (self.have_keys)
                fail(error.SmbAccessDenied, "{s} may not open the share {s}", .{ self.cfg.user, share })
            else
                fail(error.SmbAccessDenied, "{s} may not open the share {s} — or it requires encryption, which SMB {s} cannot do", .{ self.cfg.user, share, dialectName(self.dialect) }),
            else => return fail(error.SmbFailure, "opening the share {s} failed (status 0x{x:0>8})", .{ share, m.status }),
        }
        if (m.body().len < 8) return fail(error.SmbProtocol, "short TREE_CONNECT response", .{});
        const flags = std.mem.readInt(u32, m.body()[4..8], .little);
        if (flags & share_flag_encrypt != 0 and !self.seal_all) {
            if (!self.have_keys)
                return fail(error.SmbEncryptionRequired, "the share {s} requires encryption, which needs SMB 3 with a cipher the server shares with basalt", .{share});
            if (self.n_sealed == self.sealed_trees.len) return fail(error.SmbFailure, "too many encrypted shares open on one session", .{});
            self.sealed_trees[self.n_sealed] = m.tree_id;
            self.n_sealed += 1;
        }
        if (self.validates()) _ = try self.validateNegotiate(m.tree_id);
        self.trees.put(self.gpa.dupe(u8, low) catch return error.SmbFailure, m.tree_id) catch return error.SmbFailure;
        return m.tree_id;
    }

    /// [MS-SMB2] 3.2.5.5: a share opened on a connection below 3.1.1 whose offer reached
    /// SMB 3 has the NEGOTIATE validated. 3.1.1 hashes it into the session's keys instead,
    /// and a server refuses the FSCTL there.
    fn validates(self: *const Session) bool {
        return self.dialect != dialect_311 and self.cfg.max_dialect >= dialect_300;
    }

    const Validated = enum { confirmed, unsupported };

    /// FSCTL_VALIDATE_NEGOTIATE_INFO ([MS-SMB2] 2.2.31.4, 3.2.5.14.12): sends, signed or
    /// sealed, the capabilities, GUID, security mode and dialects the NEGOTIATE offered,
    /// and compares the server's capabilities, GUID, security mode and dialect with its
    /// NEGOTIATE reply, so one a man in the middle rewrote (SIGNING_REQUIRED cleared, the
    /// dialect lowered) ends the connection. A signed error other than ACCESS_DENIED is a
    /// server without the FSCTL (SMB 2.1) and passes; ACCESS_DENIED, an unsigned answer and
    /// a dropped connection (3.3.5.15.12) are a downgrade.
    fn validateNegotiate(self: *Session, tree_id: u32) Error!Validated {
        const dialects = offered(self.cfg.max_dialect);
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        put16(&b, 57);
        put16(&b, 0);
        put32(&b, fsctl_validate_negotiate_info);
        b.appendNTimes(0xff, 16) catch return error.SmbFailure;
        put32(&b, header_len + 56);
        put32(&b, 24 + 2 * dialects.len);
        put32(&b, 0);
        put32(&b, header_len + 56);
        put32(&b, 0);
        put32(&b, 24);
        put32(&b, ioctl_is_fsctl);
        put32(&b, 0);
        put32(&b, client_caps);
        b.appendSlice(&self.client_guid) catch return error.SmbFailure;
        put16(&b, signing_enabled);
        put16(&b, dialects.len);
        for (dialects) |d| put16(&b, d);
        const host = self.cfg.host;
        const m = self.call(.ioctl, tree_id, b.items, 1) catch |e| return switch (e) {
            error.SmbDisconnected => fail(error.SmbDowngrade, "{s} closed the connection when asked to confirm the SMB {s} NEGOTIATE (VALIDATE_NEGOTIATE_INFO), as a server does when the one it received differs from the one basalt sent: rewritten in transit, a downgrade ([MS-SMB2] 3.3.5.15.12); reach the server over a network path that does not alter SMB", .{ host, dialectName(self.dialect) }),
            error.SmbSignature => fail(error.SmbDowngrade, "{s} answered VALIDATE_NEGOTIATE_INFO unsigned or with a bad signature, which [MS-SMB2] 3.2.5.14.12 takes for a downgrade of the SMB {s} NEGOTIATE in transit; the connection is closed — reach the server over a network path that does not alter SMB", .{ host, dialectName(self.dialect) }),
            else => e,
        };
        defer self.gpa.free(m.bytes);
        if (m.status == Status.access_denied)
            return fail(error.SmbDowngrade, "{s} refused VALIDATE_NEGOTIATE_INFO: the SMB {s} NEGOTIATE it received differs from the one basalt sent, rewritten in transit, a downgrade ([MS-SMB2] 3.2.5.14.12); the connection is closed — reach the server over a network path that does not alter SMB", .{ host, dialectName(self.dialect) });
        if (m.status != Status.success) return .unsupported;
        const r = m.body();
        if (r.len < 48) return fail(error.SmbProtocol, "short IOCTL response", .{});
        const off: usize = std.mem.readInt(u32, r[32..36], .little);
        const n: usize = std.mem.readInt(u32, r[36..40], .little);
        if (n < 24 or off > m.bytes.len or n > m.bytes.len - off)
            return fail(error.SmbProtocol, "a VALIDATE_NEGOTIATE_INFO response is short or overruns its message", .{});
        const v = m.bytes[off..][0..24];
        const caps = std.mem.readInt(u32, v[0..4], .little);
        const mode = std.mem.readInt(u16, v[20..22], .little);
        const dialect = std.mem.readInt(u16, v[22..24], .little);
        const same_guid = std.mem.eql(u8, v[4..20], &self.server_guid);
        if (caps != self.server_caps or mode != self.server_mode or dialect != self.dialect or !same_guid)
            return fail(error.SmbDowngrade, "{s} confirms SMB {s}, security mode 0x{x}, capabilities 0x{x}{s}, but its NEGOTIATE reply said SMB {s}, 0x{x}, 0x{x}: the NEGOTIATE was rewritten in transit, a downgrade ([MS-SMB2] 3.2.5.14.12); the connection is closed — reach the server over a network path that does not alter SMB", .{
                host,                      dialectName(dialect), mode,             caps, if (same_guid) "" else " and another server GUID",
                dialectName(self.dialect), self.server_mode,     self.server_caps,
            });
        return .confirmed;
    }

    pub const Handle = struct { tree: u32, id: [16]u8, size: u64, written: ?i128 = null, directory: bool };

    /// SMB2 CREATE ([MS-SMB2] 2.2.13); `path` uses backslashes from the share's root.
    pub fn open(self: *Session, share: []const u8, path: []const u8, access: u32, disposition: u32, options: u32) Error!Handle {
        const t = try self.tree(share);
        const name = utf16.encodeLeAlloc(self.gpa, path) catch return error.SmbFailure;
        defer self.gpa.free(name);
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        put16(&b, 57);
        b.append(0) catch return error.SmbFailure;
        b.append(0) catch return error.SmbFailure;
        put32(&b, 2);
        put64(&b, 0);
        put64(&b, 0);
        put32(&b, access);
        put32(&b, 0);
        put32(&b, share_all);
        put32(&b, disposition);
        put32(&b, options);
        put16(&b, header_len + 56);
        put16(&b, @intCast(name.len));
        put32(&b, 0);
        put32(&b, 0);
        b.appendSlice(name) catch return error.SmbFailure;
        if (name.len == 0) b.append(0) catch return error.SmbFailure;
        const m = try self.call(.create, t, b.items, 1);
        defer self.gpa.free(m.bytes);
        if (m.status != Status.success) return self.fileFailed(m.status, share, path);
        const r = m.body();
        if (r.len < 80) return fail(error.SmbProtocol, "short CREATE response", .{});
        var h = Handle{ .tree = t, .id = undefined, .size = std.mem.readInt(u64, r[48..56], .little), .written = std.mem.readInt(u64, r[24..32], .little), .directory = std.mem.readInt(u32, r[56..60], .little) & attr_directory != 0 };
        @memcpy(&h.id, r[64..80]);
        return h;
    }

    pub fn closeHandle(self: *Session, h: Handle) void {
        var b: [24]u8 = [_]u8{0} ** 24;
        std.mem.writeInt(u16, b[0..2], 24, .little);
        @memcpy(b[8..24], &h.id);
        const m = self.call(.close, h.tree, &b, 1) catch return;
        self.gpa.free(m.bytes);
    }

    fn fileFailed(self: *Session, status: u32, share: []const u8, path: []const u8) Error {
        _ = self;
        return switch (status) {
            Status.name_not_found, Status.path_not_found => fail(error.SmbNoSuchFile, "no file {s} in the share {s}", .{ path, share }),
            Status.access_denied => fail(error.SmbAccessDenied, "access to {s} in the share {s} is denied", .{ path, share }),
            Status.sharing_violation => fail(error.SmbSharingViolation, "{s} is open elsewhere in a way that excludes this access", .{path}),
            Status.delete_pending => fail(error.SmbNoSuchFile, "{s} is being deleted", .{path}),
            Status.file_is_directory => fail(error.SmbFailure, "{s} is a folder, not a file", .{path}),
            Status.not_a_directory => fail(error.SmbFailure, "a part of {s} is a file, not a folder", .{path}),
            Status.name_collision => fail(error.SmbFailure, "{s} already exists", .{path}),
            Status.disk_full => fail(error.SmbFailure, "the share {s} is full", .{share}),
            else => fail(error.SmbFailure, "{s} in the share {s}: status 0x{x:0>8}", .{ path, share, status }),
        };
    }

    /// One credit per 64 KiB, on 2.1 and up.
    fn charge(self: *Session, n: usize) u16 {
        if (!self.large_mtu) return 1;
        return @intCast(@max(1, (n + 65535) / 65536));
    }

    fn unit(self: *Session) u32 {
        const cap = if (self.large_mtu) io_unit else 65536;
        return @min(cap, @min(self.max_read, self.max_write));
    }

    fn sendRead(self: *Session, h: Handle, off: u64, len: u32) Error!u64 {
        var b: [49]u8 = [_]u8{0} ** 49;
        std.mem.writeInt(u16, b[0..2], 49, .little);
        b[2] = 0x50;
        std.mem.writeInt(u32, b[4..8], len, .little);
        std.mem.writeInt(u64, b[8..16], off, .little);
        @memcpy(b[16..32], &h.id);
        return self.send(.read, h.tree, &b, self.charge(len));
    }

    /// Returns how many bytes there were, fewer only at the end of the file.
    pub fn readAt(self: *Session, h: Handle, off: u64, out: []u8) Error!usize {
        const u = self.unit();
        var ids: [max_in_flight]u64 = undefined;
        var at: [max_in_flight]usize = undefined;
        var sent: usize = 0;
        var head: usize = 0;
        var n_in: usize = 0;
        var got: usize = 0;
        var short = false;
        while (sent < out.len or n_in > 0) {
            while (!short and sent < out.len and n_in < max_in_flight and (n_in == 0 or self.credits >= self.charge(u))) {
                const len: u32 = @intCast(@min(u, out.len - sent));
                ids[(head + n_in) % max_in_flight] = try self.sendRead(h, off + sent, len);
                at[(head + n_in) % max_in_flight] = sent;
                sent += len;
                n_in += 1;
            }
            const m = try self.wait(ids[head]);
            defer self.gpa.free(m.bytes);
            const pos = at[head];
            head = (head + 1) % max_in_flight;
            n_in -= 1;
            if (m.status == Status.end_of_file) {
                short = true;
                continue;
            }
            if (m.status != Status.success) return fail(error.SmbFailure, "a read failed (status 0x{x:0>8})", .{m.status});
            const r = m.body();
            if (r.len < 16) return fail(error.SmbProtocol, "a read response is too short", .{});
            const data_off: usize = r[2];
            const n: usize = std.mem.readInt(u32, r[4..8], .little);
            if (n > @min(u, out.len - pos) or data_off > m.bytes.len or n > m.bytes.len - data_off)
                return fail(error.SmbProtocol, "a read response holds more than was asked, or overruns its message", .{});
            @memcpy(out[pos..][0..n], m.bytes[data_off..][0..n]);
            got = @max(got, pos + n);
            if (pos + n < out.len and n < @min(u, out.len - pos)) short = true;
        }
        return got;
    }

    pub fn writeAt(self: *Session, h: Handle, off: u64, data: []const u8) Error!void {
        const u = self.unit();
        var ids: [max_in_flight]u64 = undefined;
        var sent: usize = 0;
        var head: usize = 0;
        var n_in: usize = 0;
        var body = std.array_list.Managed(u8).init(self.gpa);
        defer body.deinit();
        while (sent < data.len or n_in > 0) {
            while (sent < data.len and n_in < max_in_flight and (n_in == 0 or self.credits >= self.charge(u))) {
                const len: u32 = @intCast(@min(u, data.len - sent));
                body.clearRetainingCapacity();
                put16(&body, 49);
                put16(&body, header_len + 48);
                put32(&body, len);
                put64(&body, off + sent);
                body.appendSlice(&h.id) catch return error.SmbFailure;
                put32(&body, 0);
                put32(&body, 0);
                put16(&body, 0);
                put16(&body, 0);
                put32(&body, 0);
                body.appendSlice(data[sent..][0..len]) catch return error.SmbFailure;
                ids[(head + n_in) % max_in_flight] = try self.send(.write, h.tree, body.items, self.charge(len));
                sent += len;
                n_in += 1;
            }
            const m = try self.wait(ids[head]);
            defer self.gpa.free(m.bytes);
            head = (head + 1) % max_in_flight;
            n_in -= 1;
            if (m.status != Status.success) {
                if (m.status == Status.disk_full) return fail(error.SmbFailure, "the share is full", .{});
                return fail(error.SmbFailure, "a write failed (status 0x{x:0>8})", .{m.status});
            }
        }
    }

    pub fn list(self: *Session, arena: std.mem.Allocator, h: Handle) Error![]remotefs.Entry {
        var out = std.array_list.Managed(remotefs.Entry).init(arena);
        var first = true;
        while (true) {
            var b: [34]u8 = [_]u8{0} ** 34;
            std.mem.writeInt(u16, b[0..2], 33, .little);
            b[2] = 0x01;
            b[3] = if (first) 0x01 else 0;
            @memcpy(b[8..24], &h.id);
            std.mem.writeInt(u16, b[24..26], header_len + 32, .little);
            std.mem.writeInt(u16, b[26..28], 2, .little);
            std.mem.writeInt(u32, b[28..32], 65536, .little);
            b[32] = '*';
            first = false;
            const m = try self.call(.query_directory, h.tree, &b, 1);
            defer self.gpa.free(m.bytes);
            if (m.status == Status.no_more_files) break;
            if (m.status != Status.success) return fail(error.SmbFailure, "listing a folder failed (status 0x{x:0>8})", .{m.status});
            const r = m.body();
            if (r.len < 8) return fail(error.SmbProtocol, "short QUERY_DIRECTORY response", .{});
            const off: usize = std.mem.readInt(u16, r[2..4], .little);
            const n: usize = std.mem.readInt(u32, r[4..8], .little);
            if (off > m.bytes.len or n > m.bytes.len - off) return fail(error.SmbProtocol, "a folder listing overruns its message", .{});
            const buf = m.bytes[off..][0..n];
            var at: usize = 0;
            while (at + 64 <= buf.len) {
                const next = std.mem.readInt(u32, buf[at..][0..4], .little);
                const attrs = std.mem.readInt(u32, buf[at + 56 ..][0..4], .little);
                const nlen = std.mem.readInt(u32, buf[at + 60 ..][0..4], .little);
                if (at + 64 + nlen > buf.len) break;
                const name = utf16.decodeLeAlloc(.replacement, arena, buf[at + 64 ..][0..nlen]) catch return error.SmbFailure;
                const dir = attrs & attr_directory != 0;
                out.append(.{ .name = name, .dir = dir, .file = !dir }) catch return error.SmbFailure;
                if (next == 0) break;
                at += next;
            }
        }
        return out.toOwnedSlice() catch error.SmbFailure;
    }

    fn setInfo(self: *Session, h: Handle, class: u8, info: []const u8) Error!u32 {
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        put16(&b, 33);
        b.append(1) catch return error.SmbFailure;
        b.append(class) catch return error.SmbFailure;
        put32(&b, @intCast(info.len));
        put16(&b, header_len + 32);
        put16(&b, 0);
        put32(&b, 0);
        b.appendSlice(&h.id) catch return error.SmbFailure;
        b.appendSlice(info) catch return error.SmbFailure;
        const m = try self.call(.set_info, h.tree, b.items, 1);
        defer self.gpa.free(m.bytes);
        return m.status;
    }

    /// Renames to `to`, relative to the share's root, replacing any file there. A
    /// Windows or Azure Files share refuses to replace a file while any handle holds
    /// it open (ACCESS_DENIED or SHARING_VIOLATION): another run's writer in the
    /// instant between its own rename and close, or a reader. The rename is tried
    /// again over about three seconds, which outlasts the first; a file held longer
    /// (open in Excel, read by another run) fails saying so.
    pub fn rename(self: *Session, h: Handle, to: []const u8) Error!void {
        const name = utf16.encodeLeAlloc(self.gpa, to) catch return error.SmbFailure;
        defer self.gpa.free(name);
        var b = std.array_list.Managed(u8).init(self.gpa);
        defer b.deinit();
        b.append(1) catch return error.SmbFailure;
        b.appendNTimes(0, 7) catch return error.SmbFailure;
        put64(&b, 0);
        put32(&b, @intCast(name.len));
        b.appendSlice(name) catch return error.SmbFailure;
        const Try = struct {
            s: *Session,
            h: Handle,
            info: []const u8,
            st: u32 = 0,

            fn attempt(t: *@This()) !retry.Verdict {
                t.st = try t.s.setInfo(t.h, 10, t.info);
                if (t.st == Status.success) return .done;
                return .{ .failed = .{ .code = 0, .err = error.SmbFailure, .retriable = held(t.st) } };
            }

            fn held(st: u32) bool {
                return st == Status.access_denied or st == Status.sharing_violation;
            }

            fn never(_: anyerror) bool {
                return false;
            }
        };
        var t = Try{ .s = self, .h = h, .info = b.items };
        var prng = retry.jitterPrng();
        retry.retry(.{ .rand = prng.random(), .base_ms = 50, .max_attempts = 7, .budget_ms = 3000, .transient = Try.never }, &t, Try.attempt) catch |e| {
            if (e != error.SmbFailure or t.st == Status.success) return @errorCast(e);
            if (Try.held(t.st)) return fail(error.SmbSharingViolation, "{s} could not be replaced: it is open in another program (Excel, a reader, another run) or the login may not delete it; close it and run again", .{to});
            return fail(error.SmbFailure, "renaming the written file over {s} failed (status 0x{x:0>8})", .{ to, t.st });
        };
    }

    pub fn echo(self: *Session) bool {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u16, b[0..2], 4, .little);
        std.mem.writeInt(u16, b[2..4], 0, .little);
        const m = self.call(.echo, 0, &b, 1) catch return false;
        defer self.gpa.free(m.bytes);
        return m.status == Status.success;
    }

    pub fn deleteOnClose(self: *Session, h: Handle) Error!void {
        const st = try self.setInfo(h, 13, &[_]u8{1});
        if (st != Status.success) return fail(error.SmbFailure, "deleting a file failed (status 0x{x:0>8})", .{st});
    }
};

pub fn isUrl(path: []const u8) bool {
    return scheme.of(path) == .smb;
}

pub const Conn = struct {
    host: []const u8,
    port: u16 = 445,
    user: ?[]const u8 = null,
    password: ?[]const u8 = null,
    domain: ?[]const u8 = null,
    share: ?[]const u8 = null,
    auth: ?Auth = null,
    realm: ?[]const u8 = null,
    kdc: ?[]const u8 = null,
    spn: ?[]const u8 = null,
    connect_timeout: u32 = netconn.default_connect_timeout_s,
    query_timeout: u32 = 0,
};

const Names = remotefs.Registry(Conn, true);

/// Make `smb://name/…` reach the server `c` describes; names fold case.
pub const register = Names.put;

const Fs = remotefs.RemoteFs(Proto);
pub const File = Fs.File;
pub const Stream = Fs.Stream;
/// Writes `path.part` with DELETE access, so the same handle can later rename or
/// delete it.
pub const Upload = Fs.Upload;
pub const listPrefix = Fs.listPrefix;

const read_access = Access.read_data | Access.read_attributes | Access.synchronize;

const Proto = struct {
    pub const Link = Session;
    pub const Login = Config;
    pub const Handle = Session.Handle;
    pub const Target = struct { cfg: Config, share: []const u8, path: []const u8 };
    pub const stream_chunk = 4 << 20;
    pub const upload_buffer = 4 << 20;

    /// `smb://[[domain;]user[:password]@]host[:port]/share/path`, each userinfo part
    /// percent-decoded. Without a registered name the user is the URL's, `SMB_USER`
    /// or `$USER`; password the URL's or `SMB_PASSWORD`, domain the URL's or `SMB_DOMAIN`.
    pub fn resolve(arena: std.mem.Allocator, url: []const u8) !Target {
        if (!isUrl(url)) return error.NotSmbUrl;
        const rest = scheme.Scheme.rest(url);
        const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return error.NotSmbUrl;
        const a = remotefs.authority(rest[0..slash]) orelse return error.NotSmbUrl;
        var path = std.mem.trimLeft(u8, rest[slash..], "/");
        const info: ?scheme.Userinfo = if (a.userinfo) |s| try scheme.Userinfo.parse(arena, s, .{ .domain = true }) else null;
        const user = if (info) |i| i.user else null;
        const pass = if (info) |i| i.password else null;
        const domain = if (info) |i| i.domain else null;

        var cfg: Config = undefined;
        var share: []const u8 = undefined;
        if (Names.get(a.host)) |c| {
            cfg = .{
                .host = c.host,
                .port = a.port orelse c.port,
                .user = user orelse c.user orelse platform.getenv("USER") orelse "",
                .password = pass orelse c.password orelse "",
                .domain = domain orelse c.domain orelse "",
                .realm = c.realm orelse "",
                .kdc = c.kdc orelse "",
                .spn = c.spn orelse "",
                .auth = c.auth orelse if (c.realm != null) .kerberos else .ntlm,
                .timeouts = .{ .connect_s = c.connect_timeout, .query_s = c.query_timeout },
            };
            share = c.share orelse try splitShare(&path);
        } else {
            cfg = .{
                .host = a.host,
                .port = a.port orelse 445,
                .user = user orelse platform.getenv("SMB_USER") orelse platform.getenv("USER") orelse "",
                .password = pass orelse platform.getenv("SMB_PASSWORD") orelse "",
                .domain = domain orelse platform.getenv("SMB_DOMAIN") orelse "",
                .realm = platform.getenv("SMB_REALM") orelse "",
                .kdc = platform.getenv("SMB_KDC") orelse "",
                .auth = if (platform.getenv("SMB_REALM") != null) .kerberos else .ntlm,
            };
            share = try splitShare(&path);
        }
        return .{ .cfg = cfg, .share = share, .path = try winPath(arena, path) };
    }

    pub fn poolKey(buf: []u8, cfg: Config) []const u8 {
        var h = std.hash.Wyhash.init(0);
        h.update(cfg.password);
        h.update(&[_]u8{0});
        h.update(cfg.domain);
        h.update(&[_]u8{ 0, @intFromEnum(cfg.auth) });
        h.update(cfg.realm);
        h.update(&[_]u8{0});
        h.update(cfg.spn);
        h.update(std.mem.asBytes(&cfg.timeouts));
        return std.fmt.bufPrint(buf, "{s}@{s}:{d}#{x}", .{ cfg.user, cfg.host, cfg.port, h.final() }) catch cfg.host;
    }

    pub fn clearNotes() void {
        netconn.clearNote();
    }

    pub fn connect(cfg: Config) !*Session {
        return Session.connect(platform.pages, cfg);
    }

    pub fn ping(s: *Session) bool {
        return s.echo();
    }

    pub fn destroy(s: *Session) void {
        s.close();
    }

    pub fn protocolOk(e: anyerror) bool {
        return switch (e) {
            error.SmbNoSuchFile, error.SmbAccessDenied, error.SmbSharingViolation, error.SmbBadShare, error.SmbFailure, error.EndOfStream => true,
            else => false,
        };
    }

    pub fn why(_: *Session) []const u8 {
        return netconn.lastNote();
    }

    pub fn openRead(s: *Session, t: Target) !Handle {
        return s.open(t.share, t.path, read_access, disposition_open, option_non_directory);
    }

    pub fn openWrite(s: *Session, t: Target, part: []const u8) !Handle {
        return s.open(t.share, part, Access.write_data | Access.read_data | Access.delete | Access.synchronize, disposition_overwrite_if, option_non_directory);
    }

    pub fn readAt(s: *Session, h: Handle, off: u64, buf: []u8) !usize {
        return s.readAt(h, off, buf);
    }

    pub fn writeAt(s: *Session, h: Handle, off: u64, data: []const u8) !void {
        return s.writeAt(h, off, data);
    }

    pub fn closeHandle(s: *Session, h: Handle) !void {
        s.closeHandle(h);
    }

    pub fn freeHandle(_: *Session, _: Handle) void {}

    pub fn commit(s: *Session, h: *Handle, _: []const u8, path: []const u8) !void {
        try s.rename(h.*, path);
        s.closeHandle(h.*);
    }

    pub fn discard(s: *Session, h: *Handle, _: []const u8) void {
        s.deleteOnClose(h.*) catch {};
        s.closeHandle(h.*);
    }

    pub fn listDir(s: *Session, arena: std.mem.Allocator, t: Target, rel: []const u8) ![]const remotefs.Entry {
        const top = std.mem.trimRight(u8, t.path, "\\");
        const sub = try winPath(arena, rel);
        const dir = if (rel.len == 0) top else if (top.len == 0) sub else try msgfmt.allocPrint(arena, "{s}\\{s}", .{ top, sub });
        const h = try s.open(t.share, dir, read_access, disposition_open, option_directory);
        defer s.closeHandle(h);
        return s.list(arena, h);
    }
};

fn splitShare(path: *[]const u8) ![]const u8 {
    const p = path.*;
    const e = std.mem.indexOfScalar(u8, p, '/') orelse p.len;
    if (e == 0) return error.NotSmbUrl;
    path.* = if (e < p.len) p[e + 1 ..] else "";
    return p[0..e];
}

fn winPath(arena: std.mem.Allocator, p: []const u8) ![]const u8 {
    const w = try arena.dupe(u8, p);
    std.mem.replaceScalar(u8, w, '/', '\\');
    return w;
}

const Aes = std.crypto.core.aes.Aes128;

fn ccmCtrBlock(nonce: [11]u8, i: u32) [16]u8 {
    var a: [16]u8 = undefined;
    a[0] = 3;
    @memcpy(a[1..12], &nonce);
    std.mem.writeInt(u32, a[12..16], i, .big);
    return a;
}

fn ccmMac(ctx: anytype, msg: []const u8, aad: []const u8, nonce: [11]u8) [16]u8 {
    var x: [16]u8 = undefined;
    var b0: [16]u8 = undefined;
    b0[0] = 0x40 | (((16 - 2) / 2) << 3) | 3;
    @memcpy(b0[1..12], &nonce);
    std.mem.writeInt(u32, b0[12..16], @intCast(msg.len), .big);
    ctx.encrypt(&x, &b0);
    var blk: [16]u8 = [_]u8{0} ** 16;
    std.mem.writeInt(u16, blk[0..2], @intCast(aad.len), .big);
    var fill: usize = 2;
    for (aad) |c| {
        blk[fill] = c;
        fill += 1;
        if (fill == 16) {
            for (&x, blk) |*d, s| d.* ^= s;
            ctx.encrypt(&x, &x);
            blk = [_]u8{0} ** 16;
            fill = 0;
        }
    }
    if (fill > 0) {
        for (&x, blk) |*d, s| d.* ^= s;
        ctx.encrypt(&x, &x);
    }
    var at: usize = 0;
    while (at < msg.len) : (at += 16) {
        const n = @min(16, msg.len - at);
        for (x[0..n], msg[at..][0..n]) |*d, s| d.* ^= s;
        ctx.encrypt(&x, &x);
    }
    return x;
}

fn ccmCtr(ctx: anytype, out: []u8, in: []const u8, nonce: [11]u8) void {
    var at: usize = 0;
    var i: u32 = 1;
    while (at < in.len) : ({
        at += 16;
        i += 1;
    }) {
        var ks: [16]u8 = undefined;
        ctx.encrypt(&ks, &ccmCtrBlock(nonce, i));
        const n = @min(16, in.len - at);
        for (out[at..][0..n], in[at..][0..n], ks[0..n]) |*o, p, k| o.* = p ^ k;
    }
}

pub fn ccmEncrypt(ct: []u8, tag: *[16]u8, msg: []const u8, aad: []const u8, nonce: [11]u8, key: [16]u8) void {
    const ctx = Aes.initEnc(key);
    const mac = ccmMac(ctx, msg, aad, nonce);
    var s0: [16]u8 = undefined;
    ctx.encrypt(&s0, &ccmCtrBlock(nonce, 0));
    for (tag, mac, s0) |*t, m, k| t.* = m ^ k;
    ccmCtr(ctx, ct, msg, nonce);
}

pub fn ccmDecrypt(msg: []u8, ct: []const u8, tag: [16]u8, aad: []const u8, nonce: [11]u8, key: [16]u8) error{AuthenticationFailed}!void {
    const ctx = Aes.initEnc(key);
    ccmCtr(ctx, msg, ct, nonce);
    const mac = ccmMac(ctx, msg, aad, nonce);
    var s0: [16]u8 = undefined;
    ctx.encrypt(&s0, &ccmCtrBlock(nonce, 0));
    var want: [16]u8 = undefined;
    for (&want, mac, s0) |*t, m, k| t.* = m ^ k;
    if (!std.crypto.timing_safe.eql([16]u8, want, tag)) {
        @memset(msg, 0);
        return error.AuthenticationFailed;
    }
}

/// The mechListMIC of the server's last SPNEGO reply, which RFC 4178 §5 c) has it send
/// once basalt sent one (`signer` set): made with its NTLM signing key, message 0, over
/// the mechanisms offered.
fn checkMechListMic(signer: ?ntlm.Signer, blob: []const u8) Error!void {
    const s = signer orelse return;
    const theirs = spnego.mechListMic(blob) orelse
        return fail(error.SmbSignature, "the server accepted the NTLM login without the SPNEGO mechListMIC that RFC 4178 §5 has it return for basalt's — the negotiation may have been altered in transit", .{});
    if (!s.verify(0, &spnego.ntlm_mech_list, theirs))
        return fail(error.SmbSignature, "the server's SPNEGO mechListMIC does not match the mechanisms basalt offered — the negotiation was altered in transit, or the server signs with other NTLM keys", .{});
}

fn krbFailed(e: anyerror) Error {
    const why = netconn.lastNote();
    return switch (e) {
        error.OutOfMemory => error.SmbFailure,
        else => fail(error.SmbLogonFailure, "kerberos: {s}: {s}", .{ @errorName(e), if (why.len > 0) why else "no further detail" }),
    };
}

fn dialectName(d: u16) []const u8 {
    return switch (d) {
        dialect_210 => "2.1",
        dialect_300 => "3.0",
        dialect_302 => "3.0.2",
        dialect_311 => "3.1.1",
        else => "?",
    };
}

/// SP800-108 KDF ([MS-SMB2] 3.1.4.2): HMAC-SHA256 in counter mode, one block.
pub fn kdf(key: []const u8, label: []const u8, context: []const u8) [16]u8 {
    var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(key);
    mac.update(&[_]u8{ 0, 0, 0, 1 });
    mac.update(label);
    mac.update(&[_]u8{0});
    mac.update(context);
    mac.update(&[_]u8{ 0, 0, 0, 128 });
    var full: [32]u8 = undefined;
    mac.final(&full);
    return full[0..16].*;
}

fn put16(b: *std.array_list.Managed(u8), v: u64) void {
    var x: [2]u8 = undefined;
    std.mem.writeInt(u16, &x, @intCast(v), .little);
    b.appendSlice(&x) catch {};
}

fn put32(b: *std.array_list.Managed(u8), v: u64) void {
    var x: [4]u8 = undefined;
    std.mem.writeInt(u32, &x, @intCast(v), .little);
    b.appendSlice(&x) catch {};
}

fn put64(b: *std.array_list.Managed(u8), v: u64) void {
    var x: [8]u8 = undefined;
    std.mem.writeInt(u64, &x, @intCast(v), .little);
    b.appendSlice(&x) catch {};
}

test "smb: a name with a lone surrogate decodes with U+FFFD, a paired one round-trips (D7)" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const lone = [_]u8{ 'a', 0, 0x00, 0xD8, 'b', 0, 0x00, 0xDC };
    try std.testing.expectEqualStrings("a\u{FFFD}b\u{FFFD}", try utf16.decodeLeAlloc(.replacement, arena, &lone));
    const le = try utf16.encodeLeAlloc(std.testing.allocator, "x\u{1F600}y");
    defer std.testing.allocator.free(le);
    try std.testing.expectEqualStrings("x\u{1F600}y", try utf16.decodeLeAlloc(.replacement, arena, le));
}

test "smb: names encode and decode through format/utf16 exactly as through std.unicode" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const Old = struct {
        fn encode(gpa: std.mem.Allocator, s: []const u8) ![]u8 {
            const w = try std.unicode.utf8ToUtf16LeAlloc(gpa, s);
            defer gpa.free(w);
            const out = try gpa.alloc(u8, w.len * 2);
            for (w, 0..) |c, i| std.mem.writeInt(u16, out[i * 2 ..][0..2], c, .little);
            return out;
        }
        fn decode(a: std.mem.Allocator, le: []const u8) ![]const u8 {
            const w = try a.alloc(u16, le.len / 2);
            @memcpy(std.mem.sliceAsBytes(w), le[0 .. w.len * 2]);
            return msgfmt.allocPrint(a, "{f}", .{std.unicode.fmtUtf16Le(w)});
        }
    };
    const texts = [_][]const u8{
        "",                      "a",                              "dir\\file.csv",                    "Pedidos_Ação ñ ü",
        "x\u{1F600}y\u{10FFFF}", "\u{FFFD}\u{FEFF}\u{7FF}\u{800}", "0123456789abcdef0123456789abcdef", "\xff",
        "a\xc0\xafb",            "\xed\xa0\x80",                   "\xed\xb0\x80x",                    "\xf4\x90\x80\x80",
        "\xe0\x80\x80",          "abc\xc3",                        "\xf0\x9f\x98",                     "0123456789abcdef\xe2\x82",
    };
    for (texts) |s| {
        const old = Old.encode(arena, s);
        const new = utf16.encodeLeAlloc(arena, s);
        if (old) |o| try std.testing.expectEqualSlices(u8, o, try new) else |e| try std.testing.expectError(e, new);
    }
    var prng = std.Random.DefaultPrng.init(3);
    const r = prng.random();
    var buf: [41]u8 = undefined;
    for (0..20_000) |_| {
        const n = r.uintLessThan(usize, buf.len + 1);
        for (buf[0..n]) |*b| b.* = switch (r.uintLessThan(u8, 6)) {
            0 => 0xD8 + r.uintLessThan(u8, 8),
            1 => 0,
            2 => 'a',
            else => r.int(u8),
        };
        try std.testing.expectEqualStrings(try Old.decode(arena, buf[0..n]), try utf16.decodeLeAlloc(.replacement, arena, buf[0..n]));
        const text = try Old.decode(arena, buf[0..n]);
        try std.testing.expectEqualSlices(u8, try Old.encode(arena, text), try utf16.encodeLeAlloc(arena, text));
    }
}

test "smb: AES-128-CCM seals and opens, and refuses a tampered message" {
    const key = [_]u8{0x40} ** 16;
    const nonce = [_]u8{0x10} ** 11;
    const aad = "transform header bytes 20 to 52";
    for ([_]usize{ 0, 1, 15, 16, 17, 100, 4096 + 3 }) |n| {
        const gpa = std.testing.allocator;
        const msg = try gpa.alloc(u8, n);
        defer gpa.free(msg);
        for (msg, 0..) |*c, i| c.* = @truncate(i * 7 + 3);
        const ct = try gpa.alloc(u8, n);
        defer gpa.free(ct);
        var tag: [16]u8 = undefined;
        ccmEncrypt(ct, &tag, msg, aad, nonce, key);
        const back = try gpa.alloc(u8, n);
        defer gpa.free(back);
        try ccmDecrypt(back, ct, tag, aad, nonce, key);
        try std.testing.expectEqualSlices(u8, msg, back);
        if (n > 0) {
            ct[n / 2] ^= 1;
            try std.testing.expectError(error.AuthenticationFailed, ccmDecrypt(back, ct, tag, aad, nonce, key));
            ct[n / 2] ^= 1;
        }
        var bad_tag = tag;
        bad_tag[0] ^= 1;
        try std.testing.expectError(error.AuthenticationFailed, ccmDecrypt(back, ct, bad_tag, aad, nonce, key));
    }
}

test "smb: AES-128-CCM with an 11-byte nonce and 16-byte tag matches known ciphertexts" {
    var key: [16]u8 = undefined;
    for (&key, 0..) |*b, i| b.* = @intCast(i);
    var nonce: [11]u8 = undefined;
    for (&nonce, 0..) |*b, i| b.* = @intCast(0x10 + i);
    var aad: [32]u8 = undefined;
    for (&aad, 0..) |*b, i| b.* = @intCast(0x20 + i);
    const cases = [_]struct { msg: []const u8, ct: []const u8, tag: []const u8 }{
        .{ .msg = "", .ct = "", .tag = "9d87ba17e61320c833a70c92217c4c80" },
        .{ .msg = "SMB3 sealed payload, 40 bytes long......", .ct = "1f223fe8e0ce34cae2698d435202e7c24e09bc756fe94acf8839f266eed8be8567ad5a946d6c414e", .tag = "d8fcdc404fe60df6a7f6b99803ae8343" },
    };
    for (cases) |c| {
        var want_ct: [40]u8 = undefined;
        var want_tag: [16]u8 = undefined;
        _ = try std.fmt.hexToBytes(want_ct[0..c.msg.len], c.ct);
        _ = try std.fmt.hexToBytes(&want_tag, c.tag);
        var ct: [40]u8 = undefined;
        var tag: [16]u8 = undefined;
        ccmEncrypt(ct[0..c.msg.len], &tag, c.msg, &aad, nonce, key);
        try std.testing.expectEqualSlices(u8, want_ct[0..c.msg.len], ct[0..c.msg.len]);
        try std.testing.expectEqualSlices(u8, &want_tag, &tag);
        var back: [40]u8 = undefined;
        try ccmDecrypt(back[0..c.msg.len], want_ct[0..c.msg.len], want_tag, &aad, nonce, key);
        try std.testing.expectEqualStrings(c.msg, back[0..c.msg.len]);
    }
}

test "smb URLs: share, domain, port, registered names" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const t = try Proto.resolve(a, "smb://CORP;ana@files.example.com:4445/finance/in/x.csv");
    try std.testing.expectEqualStrings("files.example.com", t.cfg.host);
    try std.testing.expectEqual(@as(u16, 4445), t.cfg.port);
    try std.testing.expectEqualStrings("ana", t.cfg.user);
    try std.testing.expectEqualStrings("CORP", t.cfg.domain);
    try std.testing.expectEqualStrings("finance", t.share);
    try std.testing.expectEqualStrings("in\\x.csv", t.path);
    try std.testing.expectEqualStrings("", (try Proto.resolve(a, "smb://h/share/")).path);
    try std.testing.expectError(error.NotSmbUrl, Proto.resolve(a, "smb://h/"));
    try std.testing.expectError(error.NotSmbUrl, Proto.resolve(a, "smb://nopath"));
    try register("FS_T", .{ .host = "fs.corp.example", .user = "svc", .password = "p", .domain = "CORP", .share = "data" });
    const n = try Proto.resolve(a, "smb://fs_t/2026/out.parquet");
    try std.testing.expectEqualStrings("fs.corp.example", n.cfg.host);
    try std.testing.expectEqualStrings("svc", n.cfg.user);
    try std.testing.expectEqualStrings("data", n.share);
    try std.testing.expectEqualStrings("2026\\out.parquet", n.path);
}

test "smb URLs: domain;user:password split and decoded, in any scheme case" {
    var ar = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer ar.deinit();
    const a = ar.allocator();
    const t = try Proto.resolve(a, "SMB://d;u:pw@unregistered-host.invalid/share/x");
    try std.testing.expectEqualStrings("d", t.cfg.domain);
    try std.testing.expectEqualStrings("u", t.cfg.user);
    try std.testing.expectEqualStrings("pw", t.cfg.password);
    const enc = try Proto.resolve(a, "smb://c%3Bx;a%40corp:p%3Aw@unregistered-host.invalid/share/x");
    try std.testing.expectEqualStrings("c;x", enc.cfg.domain);
    try std.testing.expectEqualStrings("a@corp", enc.cfg.user);
    try std.testing.expectEqualStrings("p:w", enc.cfg.password);
    try register("FS_PW", .{ .host = "fs.corp.example", .user = "svc", .password = "conf", .share = "data" });
    try std.testing.expectEqualStrings("url", (try Proto.resolve(a, "smb://u:url@fs_pw/x")).cfg.password);
    try std.testing.expectEqualStrings("conf", (try Proto.resolve(a, "smb://u@fs_pw/x")).cfg.password);
}

test "smb: a live login, share, listing and read (BASALT_SMB_TEST_PORT)" {
    const port_s = std.posix.getenv("BASALT_SMB_TEST_PORT") orelse return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    for ([_]u16{ dialect_210, dialect_300, dialect_302, dialect_311 }) |d| {
        const s = try Session.connect(gpa, .{ .host = "127.0.0.1", .port = try std.fmt.parseInt(u16, port_s, 10), .user = "basalt", .password = "it", .max_dialect = d });
        defer s.close();
        try std.testing.expectEqual(d, s.dialect);
        try liveRoundTrip(s, ar.allocator());
        try std.testing.expectEqual(d == dialect_300 or d == dialect_302, s.validates());
        if (s.validates()) try std.testing.expectEqual(Session.Validated.confirmed, try s.validateNegotiate(try s.tree("data")));
    }
    for ([_]u16{ dialect_302, dialect_311 }) |d| {
        const s = try Session.connect(gpa, .{ .host = "127.0.0.1", .port = try std.fmt.parseInt(u16, port_s, 10), .user = "basalt", .password = "it", .max_dialect = d });
        defer s.close();
        try liveRoundTripOn(s, ar.allocator(), "secure");
        try std.testing.expectEqual(if (d == dialect_311) cipher_gcm else cipher_ccm, s.cipher);
    }
    {
        const s = try Session.connect(gpa, .{ .host = "127.0.0.1", .port = try std.fmt.parseInt(u16, port_s, 10), .user = "basalt", .password = "it", .max_dialect = dialect_210 });
        defer s.close();
        try std.testing.expectError(error.SmbAccessDenied, s.tree("secure"));
        try std.testing.expect(std.mem.indexOf(u8, netconn.lastNote(), "requires encryption") != null);
    }
    try std.testing.expectError(error.SmbLogonFailure, Session.connect(gpa, .{ .host = "127.0.0.1", .port = try std.fmt.parseInt(u16, port_s, 10), .user = "basalt", .password = "wrong" }));
}

fn liveRoundTrip(s: *Session, arena: std.mem.Allocator) !void {
    return liveRoundTripOn(s, arena, "data");
}

fn liveRoundTripOn(s: *Session, arena: std.mem.Allocator, share: []const u8) !void {
    const gpa = std.testing.allocator;
    const root = try s.open(share, "", Access.read_data | Access.read_attributes | Access.synchronize, disposition_open, option_directory);
    const entries = try s.list(arena, root);
    s.closeHandle(root);
    _ = entries;
    const payload = try gpa.alloc(u8, 3 * io_unit + 12345);
    defer gpa.free(payload);
    for (payload, 0..) |*c, i| c.* = @truncate(i *% 31);
    const w = try s.open(share, "basalt_live.bin.part", Access.write_data | Access.read_data | Access.delete | Access.synchronize, disposition_overwrite_if, option_non_directory);
    try s.writeAt(w, 0, payload);
    try s.rename(w, "basalt_live.bin");
    s.closeHandle(w);
    const r = try s.open(share, "basalt_live.bin", Access.read_data | Access.delete | Access.synchronize, disposition_open, option_non_directory);
    try std.testing.expectEqual(@as(u64, payload.len), r.size);
    const back = try gpa.alloc(u8, payload.len + 100);
    defer gpa.free(back);
    try std.testing.expectEqual(payload.len, try s.readAt(r, 0, back));
    try std.testing.expectEqualSlices(u8, payload, back[0..payload.len]);
    try s.deleteOnClose(r);
    s.closeHandle(r);
    try std.testing.expectError(error.SmbNoSuchFile, s.open(share, "basalt_live.bin", Access.read_data, disposition_open, option_non_directory));
    try std.testing.expectError(error.SmbBadShare, s.tree("nope"));
}

test "a server that accepts and never answers fails the SMB login within connect_timeout, naming host and phase" {
    const addr = try std.net.Address.parseIp("127.0.0.1", 0);
    var server = try addr.listen(.{});
    defer server.deinit();
    const port = server.listen_address.getPort();
    const cfg = Config{ .host = "127.0.0.1", .port = port, .user = "u", .password = "p", .timeouts = .{ .connect_s = 1 } };
    try std.testing.expectError(error.ConnectionTimedOut, Session.connect(std.testing.allocator, cfg));
    var buf: [128]u8 = undefined;
    try std.testing.expectEqualStrings(try std.fmt.bufPrint(&buf, "127.0.0.1:{d}: negotiate did not answer within 1 s", .{port}), netconn.noteFor(error.ConnectionTimedOut));
}

test "smb: a response claiming to be NEGOTIATE does not skip the signature check on a signed session" {
    const gpa = std.testing.allocator;
    const addr = try std.net.Address.parseIp("127.0.0.1", 0);
    var server = try addr.listen(.{});
    defer server.deinit();
    const stream = try std.net.tcpConnectToAddress(server.listen_address);
    const peer = try server.accept();
    defer peer.stream.close();
    var frame = [_]u8{0} ** (4 + header_len);
    std.mem.writeInt(u32, frame[0..4], header_len, .big);
    @memcpy(frame[4..8], "\xfeSMB");
    std.mem.writeInt(u16, frame[8..10], 64, .little);
    std.mem.writeInt(u16, frame[16..18], @intFromEnum(Command.negotiate), .little);
    std.mem.writeInt(u64, frame[28..36], 5, .little);
    try peer.stream.writeAll(&frame);

    const s = try gpa.create(Session);
    defer gpa.destroy(s);
    s.* = .{ .gpa = gpa, .stream = stream, .sr = undefined, .sw = undefined, .cfg = .{ .host = "h", .port = 445, .user = "u", .password = "p" }, .held = .init(gpa), .trees = .init(gpa) };
    defer s.held.deinit();
    defer s.trees.deinit();
    defer stream.close();
    s.sr = stream.reader(&s.rbuf);
    s.sw = stream.writer(&s.wbuf);
    s.dialect = dialect_300;
    s.signing = true;
    s.signing_key = [_]u8{7} ** 16;
    try std.testing.expectError(error.SmbSignature, s.wait(5));
}

test "smb: an NTLM login that sent a mechListMIC requires the server's, made with its NTLM signing key over the mechanisms offered" {
    const signer = ntlm.Signer.init([_]u8{0x55} ** 16);
    const head = [_]u8{ 0xa1, 0x1b, 0x30, 0x19, 0xa0, 0x03, 0x0a, 0x01, 0x00, 0xa3, 0x12, 0x04, 0x10 };
    var done: [head.len + 16]u8 = undefined;
    @memcpy(done[0..head.len], &head);
    _ = try std.fmt.hexToBytes(done[head.len..], "01000000" ++ "3bdec7b235306e47" ++ "00000000");
    try checkMechListMic(signer, &done);
    try checkMechListMic(null, &done);

    var bent = done;
    bent[head.len + 5] ^= 1;
    try std.testing.expectError(error.SmbSignature, checkMechListMic(signer, &bent));
    try std.testing.expect(std.mem.indexOf(u8, netconn.lastNote(), "does not match") != null);

    const bare = [_]u8{ 0xa1, 0x07, 0x30, 0x05, 0xa0, 0x03, 0x0a, 0x01, 0x00 };
    try std.testing.expectError(error.SmbSignature, checkMechListMic(signer, &bare));
    try std.testing.expect(std.mem.indexOf(u8, netconn.lastNote(), "without") != null);
    try checkMechListMic(null, &bare);
}

/// A session on `stream` as after a signed 3.0.2 login whose NEGOTIATE offered 2.1 to
/// 3.1.1; `release` closes it.
fn peerSession(gpa: std.mem.Allocator, stream: std.net.Stream) !*Session {
    const s = try gpa.create(Session);
    s.* = .{ .gpa = gpa, .stream = stream, .sr = undefined, .sw = undefined, .cfg = .{ .host = "h", .port = 445, .user = "u", .password = "p" }, .held = .init(gpa), .trees = .init(gpa) };
    s.sr = stream.reader(&s.rbuf);
    s.sw = stream.writer(&s.wbuf);
    s.dialect = dialect_302;
    s.signing = true;
    s.signing_key = [_]u8{7} ** 16;
    s.session_id = 0x1234;
    s.client_guid = [_]u8{0xc1} ** 16;
    s.server_guid = [_]u8{0x5e} ** 16;
    s.server_caps = 0x2f;
    s.server_mode = signing_enabled | signing_required;
    return s;
}

test "smb: VALIDATE_NEGOTIATE_INFO runs on 2.1 to 3.0.2 when the offer reached 3.x, never on 3.1.1" {
    const cases = [_]struct { dialect: u16, max: u16, want: bool }{
        .{ .dialect = dialect_300, .max = dialect_311, .want = true },
        .{ .dialect = dialect_302, .max = dialect_302, .want = true },
        .{ .dialect = dialect_210, .max = dialect_311, .want = true },
        .{ .dialect = dialect_210, .max = dialect_210, .want = false },
        .{ .dialect = dialect_311, .max = dialect_311, .want = false },
    };
    for (cases) |c| {
        var s: Session = undefined;
        s.dialect = c.dialect;
        s.cfg.max_dialect = c.max;
        try std.testing.expectEqual(c.want, s.validates());
    }
}

test "smb: VALIDATE_NEGOTIATE_INFO sends what the NEGOTIATE offered and takes a mismatch, ACCESS_DENIED, an unsigned answer or a dropped connection for a downgrade" {
    const gpa = std.testing.allocator;
    const Echo = enum { same, dialect, mode, caps, guid, short, none };
    const cases = [_]struct { status: u32 = Status.success, echo: Echo = .same, signed: bool = true, drop: bool = false, want: ?Error = null, got: Session.Validated = .confirmed }{
        .{},
        .{ .echo = .dialect, .want = error.SmbDowngrade },
        .{ .echo = .mode, .want = error.SmbDowngrade },
        .{ .echo = .caps, .want = error.SmbDowngrade },
        .{ .echo = .guid, .want = error.SmbDowngrade },
        .{ .echo = .short, .want = error.SmbProtocol },
        .{ .status = 0xC000_00BB, .echo = .none, .got = .unsupported },
        .{ .status = 0xC000_0128, .echo = .none, .got = .unsupported },
        .{ .status = Status.access_denied, .echo = .none, .want = error.SmbDowngrade },
        .{ .signed = false, .want = error.SmbDowngrade },
        .{ .drop = true, .want = error.SmbDowngrade },
    };
    for (cases, 0..) |c, k| {
        const addr = try std.net.Address.parseIp("127.0.0.1", 0);
        var server = try addr.listen(.{});
        defer server.deinit();
        const stream = try std.net.tcpConnectToAddress(server.listen_address);
        const peer = try server.accept();
        defer peer.stream.close();
        const s = try peerSession(gpa, stream);
        defer gpa.destroy(s);
        defer s.release();

        var reply = [_]u8{0} ** (4 + header_len + 48 + 24);
        const n: usize = if (c.echo == .none) header_len + 48 else if (c.echo == .short) header_len + 48 + 20 else header_len + 72;
        std.mem.writeInt(u32, reply[0..4], @intCast(n), .big);
        const r = reply[4..][0..n];
        @memcpy(r[0..4], "\xfeSMB");
        std.mem.writeInt(u16, r[4..6], 64, .little);
        std.mem.writeInt(u32, r[8..12], c.status, .little);
        std.mem.writeInt(u16, r[12..14], @intFromEnum(Command.ioctl), .little);
        std.mem.writeInt(u16, r[14..16], 1, .little);
        std.mem.writeInt(u32, r[16..20], 0x1 | (if (c.signed) flag_signed else 0), .little);
        std.mem.writeInt(u32, r[36..40], 9, .little);
        std.mem.writeInt(u64, r[40..48], s.session_id, .little);
        std.mem.writeInt(u16, r[header_len..][0..2], 49, .little);
        if (c.echo != .none) {
            std.mem.writeInt(u32, r[header_len + 4 ..][0..4], fsctl_validate_negotiate_info, .little);
            @memset(r[header_len + 8 ..][0..16], 0xff);
            std.mem.writeInt(u32, r[header_len + 24 ..][0..4], header_len + 48, .little);
            std.mem.writeInt(u32, r[header_len + 32 ..][0..4], header_len + 48, .little);
            std.mem.writeInt(u32, r[header_len + 36 ..][0..4], @intCast(n - header_len - 48), .little);
            var v: [24]u8 = undefined;
            std.mem.writeInt(u32, v[0..4], if (c.echo == .caps) 0x2e else s.server_caps, .little);
            @memset(v[4..20], if (c.echo == .guid) 0x5f else 0x5e);
            std.mem.writeInt(u16, v[20..22], if (c.echo == .mode) signing_enabled else s.server_mode, .little);
            std.mem.writeInt(u16, v[22..24], if (c.echo == .dialect) dialect_311 else dialect_302, .little);
            @memcpy(r[header_len + 48 ..], v[0 .. n - header_len - 48]);
        }
        if (c.signed) @memcpy(r[48..64], &s.sign(r));
        if (c.drop) try std.posix.shutdown(peer.stream.handle, .both) else try peer.stream.writeAll(reply[0 .. 4 + n]);

        if (c.want) |e| {
            try std.testing.expectError(e, s.validateNegotiate(9));
            if (e == error.SmbDowngrade) try std.testing.expect(std.mem.indexOf(u8, netconn.lastNote(), "downgrade") != null);
        } else try std.testing.expectEqual(c.got, try s.validateNegotiate(9));
        if (k != 0) continue;

        var req: [4 + header_len + 56 + 32]u8 = undefined;
        try std.testing.expectEqual(req.len, try peer.stream.readAtLeast(&req, req.len));
        const q = req[4..];
        try std.testing.expectEqual(@as(u32, q.len), std.mem.readInt(u32, req[0..4], .big));
        try std.testing.expectEqual(@as(u16, 0x0B), std.mem.readInt(u16, q[12..14], .little));
        try std.testing.expectEqual(flag_signed, std.mem.readInt(u32, q[16..20], .little));
        try std.testing.expectEqual(@as(u32, 9), std.mem.readInt(u32, q[36..40], .little));
        const sig: [16]u8 = q[48..64].*;
        @memset(q[48..64], 0);
        try std.testing.expectEqualSlices(u8, &s.sign(q), &sig);
        const body = q[header_len..];
        const want_body = "3900" ++ "0000" ++ "04021400" ++ "ff" ** 16 ++ "78000000" ++ "20000000" ++ "00000000" ++
            "78000000" ++ "00000000" ++ "18000000" ++ "01000000" ++ "00000000" ++
            "44000000" ++ "c1" ** 16 ++ "0100" ++ "0400" ++ "1002" ++ "0003" ++ "0203" ++ "1103";
        var want: [88]u8 = undefined;
        _ = try std.fmt.hexToBytes(&want, want_body);
        try std.testing.expectEqualSlices(u8, &want, body);
    }
}

test "smb: an unsigned login reply is refused on 3.1.1 and where the server requires signing, so its ENCRYPT_DATA cannot be stripped" {
    const gpa = std.testing.allocator;
    const addr = try std.net.Address.parseIp("127.0.0.1", 0);
    var server = try addr.listen(.{});
    defer server.deinit();
    const stream = try std.net.tcpConnectToAddress(server.listen_address);
    const peer = try server.accept();
    defer peer.stream.close();
    var frame = [_]u8{0} ** (4 + header_len + 8);
    std.mem.writeInt(u32, frame[0..4], header_len + 8, .big);
    @memcpy(frame[4..8], "\xfeSMB");
    std.mem.writeInt(u16, frame[8..10], 64, .little);
    std.mem.writeInt(u16, frame[16..18], @intFromEnum(Command.session_setup), .little);
    std.mem.writeInt(u64, frame[28..36], 3, .little);
    std.mem.writeInt(u16, frame[4 + header_len ..][0..2], 9, .little);
    try peer.stream.writeAll(&frame);

    const s = try gpa.create(Session);
    defer gpa.destroy(s);
    s.* = .{ .gpa = gpa, .stream = stream, .sr = undefined, .sw = undefined, .cfg = .{ .host = "h", .port = 445, .user = "u", .password = "p" }, .held = .init(gpa), .trees = .init(gpa) };
    defer s.held.deinit();
    defer s.trees.deinit();
    defer stream.close();
    s.sr = stream.reader(&s.rbuf);
    s.sw = stream.writer(&s.wbuf);
    s.dialect = dialect_311;
    s.signing = true;
    s.signing_key = [_]u8{7} ** 16;
    s.have_keys = true;
    s.preauth_mid = 3;
    const m = try s.wait(3);
    defer gpa.free(m.bytes);
    try std.testing.expectError(error.SmbSignature, s.loggedIn(m));
    try std.testing.expect(std.mem.indexOf(u8, netconn.lastNote(), "unsigned") != null);

    const cases = [_]struct { dialect: u16, required: bool, signed: bool, session_flags: u16, want: ?Error }{
        .{ .dialect = dialect_311, .required = false, .signed = false, .session_flags = 0x4, .want = error.SmbSignature },
        .{ .dialect = dialect_311, .required = false, .signed = true, .session_flags = 0x4, .want = null },
        .{ .dialect = dialect_302, .required = true, .signed = false, .session_flags = 0x4, .want = error.SmbSignature },
        .{ .dialect = dialect_302, .required = false, .signed = false, .session_flags = 0x4, .want = null },
        .{ .dialect = dialect_210, .required = true, .signed = false, .session_flags = 0, .want = error.SmbSignature },
        .{ .dialect = dialect_311, .required = true, .signed = false, .session_flags = 0x1, .want = error.SmbLogonFailure },
    };
    for (cases) |c| {
        var bytes = [_]u8{0} ** (header_len + 8);
        std.mem.writeInt(u16, bytes[header_len + 2 ..][0..2], c.session_flags, .little);
        const reply = Msg{ .status = 0, .command = 1, .flags = if (c.signed) flag_signed else 0, .session_id = 1, .tree_id = 0, .bytes = &bytes };
        s.dialect = c.dialect;
        s.server_signing_required = c.required;
        s.seal_all = false;
        if (c.want) |e| {
            try std.testing.expectError(e, s.loggedIn(reply));
            try std.testing.expect(!s.seal_all);
        } else {
            try s.loggedIn(reply);
            try std.testing.expectEqual(c.session_flags & 0x4 != 0, s.seal_all);
        }
    }
}

/// The first byte picks the exchange, the rest is what the server sends back over a
/// socket pair, its write side then shut so a short reply ends in a disconnect: the
/// NEGOTIATE (0), the NTLM login through both SESSION_SETUPs (1), TREE_CONNECT with
/// VALIDATE_NEGOTIATE_INFO (2), CREATE (3), pipelined READs (4), QUERY_DIRECTORY (5),
/// a sealed reply (6, bit 3 picking GCM over CCM) and a signed one (7, bit 3 picking
/// 2.1's HMAC over CMAC), on a session as `peerSession` leaves it but unsigned where
/// the exchange allows, so a reply's body is reached.
fn fuzzResponses(_: void, input: []const u8) anyerror!void {
    if (comptime @import("builtin").os.tag != .linux) return;
    if (input.len == 0) return;
    const linux = std.os.linux;
    const gpa = std.testing.allocator;
    var fds: [2]i32 = undefined;
    if (std.posix.errno(linux.socketpair(linux.AF.UNIX, linux.SOCK.STREAM | linux.SOCK.CLOEXEC, 0, &fds)) != .SUCCESS) return error.SocketPair;
    const theirs = std.net.Stream{ .handle = fds[1] };
    defer theirs.close();
    try theirs.writeAll(input[1..]);
    try std.posix.shutdown(fds[1], .send);

    const s = try peerSession(gpa, .{ .handle = fds[0] });
    defer gpa.destroy(s);
    defer s.release();
    s.signing = false;
    const h = Session.Handle{ .tree = 5, .id = [_]u8{0x1d} ** 16, .size = 300, .directory = false };
    var ar = std.heap.ArenaAllocator.init(gpa);
    defer ar.deinit();
    switch (input[0] % 8) {
        0 => {
            s.dialect = 0;
            s.signing = false;
            s.negotiate() catch {};
        },
        1 => s.loginNtlm() catch {},
        2 => _ = s.tree("share") catch {},
        3, 4, 5 => {
            try s.trees.put(try gpa.dupe(u8, "share"), 5);
            s.max_read = 128;
            s.max_write = 128;
            switch (input[0] % 8) {
                3 => _ = s.open("share", "dir\\f.csv", Access.read_data, disposition_open, option_non_directory) catch {},
                4 => {
                    var out: [300]u8 = undefined;
                    _ = s.readAt(h, 0, &out) catch {};
                },
                else => _ = s.list(ar.allocator(), h) catch {},
            }
        },
        6 => {
            s.have_keys = true;
            s.seal_all = true;
            s.cipher = if (input[0] & 8 != 0) cipher_gcm else cipher_ccm;
            s.dec_key = [_]u8{0x3c} ** 16;
            if (s.wait(0)) |m| gpa.free(m.bytes) else |_| {}
        },
        else => {
            s.signing = true;
            if (input[0] & 8 != 0) s.dialect = dialect_210;
            if (s.wait(0)) |m| gpa.free(m.bytes) else |_| {}
        },
    }
}

/// A response frame as a server sends it: the direct-TCP length, the SMB2 header for
/// `cmd` with `status`, message id `mid`, `flags`, tree 5 and one credit, then `body`.
fn smbFrame(comptime cmd: Command, comptime status: u32, comptime mid: u64, comptime flags: u32, comptime body: []const u8) []const u8 {
    comptime {
        var h = [_]u8{0} ** header_len;
        h[0..4].* = "\xfeSMB".*;
        std.mem.writeInt(u16, h[4..6], 64, .little);
        std.mem.writeInt(u32, h[8..12], status, .little);
        std.mem.writeInt(u16, h[12..14], @intFromEnum(cmd), .little);
        std.mem.writeInt(u16, h[14..16], 1, .little);
        std.mem.writeInt(u32, h[16..20], flags, .little);
        std.mem.writeInt(u64, h[24..32], mid, .little);
        std.mem.writeInt(u32, h[36..40], 5, .little);
        std.mem.writeInt(u64, h[40..48], 0x1234, .little);
        const out = std.mem.toBytes(std.mem.nativeToBig(u32, header_len + body.len)) ++ h ++ body[0..body.len].*;
        return &out;
    }
}

const fuzzutil = @import("../testing/fuzzutil.zig");

/// A NEGOTIATE response body choosing `dialect`, with 3.1.1's preauth and CCM contexts.
fn negotiateBody(comptime dialect: u16) []const u8 {
    comptime {
        var b = [_]u8{0} ** 64;
        std.mem.writeInt(u16, b[0..2], 65, .little);
        std.mem.writeInt(u16, b[2..4], signing_enabled | signing_required, .little);
        std.mem.writeInt(u16, b[4..6], dialect, .little);
        std.mem.writeInt(u16, b[6..8], if (dialect == dialect_311) 2 else 0, .little);
        b[8..24].* = [_]u8{0x5e} ** 16;
        std.mem.writeInt(u32, b[24..28], 0x2f, .little);
        std.mem.writeInt(u32, b[28..32], 1 << 20, .little);
        std.mem.writeInt(u32, b[32..36], 1 << 20, .little);
        std.mem.writeInt(u32, b[36..40], 1 << 20, .little);
        std.mem.writeInt(u32, b[60..64], header_len + 64, .little);
        if (dialect != dialect_311) {
            const out = b;
            return &out;
        }
        const ctx = fuzzutil.unhex("0100260000000000" ++ "01002000" ++ "01" ++ "00" ++ ("ab" ** 32) ++ "0000" ++
            "0200040000000000" ++ "01000100");
        const out = b ++ ctx.*;
        return &out;
    }
}

const fuzz_challenge = fuzzutil.unhex("4e544c4d53535000" ++ "02000000" ++
    "0c000c0038000000" ++ "33828ae2" ++ "0123456789abcdef" ++ "0000000000000000" ++
    "3000300044000000" ++
    "0000000000000000" ++ "530065007200760065007200" ++
    "02000c0044006f006d00610069006e00" ++
    "01000c00530065007200760065007200" ++
    "070008000102030405060708" ++
    "00000000");

/// A SESSION_SETUP response body carrying `blob`.
fn setupBody(comptime blob: []const u8) []const u8 {
    comptime {
        var b = [_]u8{0} ** 8;
        std.mem.writeInt(u16, b[0..2], 9, .little);
        std.mem.writeInt(u16, b[4..6], header_len + 8, .little);
        std.mem.writeInt(u16, b[6..8], blob.len, .little);
        const out = b ++ blob[0..blob.len].*;
        return &out;
    }
}

const tlv = fuzzutil.tlv;

const fuzzResponses_corpus = [_][]const u8{
    "\x00" ++ smbFrame(.negotiate, Status.success, 0, 0, negotiateBody(dialect_311)),
    "\x00" ++ smbFrame(.negotiate, Status.success, 0, 0, negotiateBody(dialect_302)),
    "\x01" ++ smbFrame(.session_setup, Status.more_processing, 0, 0, setupBody(tlv(0xa1, tlv(0x30, tlv(0xa0, "\x0a\x01\x01") ++ tlv(0xa2, tlv(0x04, fuzz_challenge)))))) ++
        smbFrame(.session_setup, Status.success, 1, 0, setupBody(tlv(0xa1, tlv(0x30, tlv(0xa0, "\x0a\x01\x00") ++ tlv(0xa3, tlv(0x04, "\x01\x00\x00\x00" ++ "\x77" ** 12)))))),
    "\x02" ++ smbFrame(.tree_connect, Status.success, 0, 0, "\x10\x00\x01\x00" ++ "\x00\x00\x00\x00" ++ "\x00\x00\x00\x00" ++ "\xff\x01\x1f\x00") ++
        smbFrame(.ioctl, Status.success, 1, 0, "\x31\x00\x00\x00" ++ "\x04\x02\x14\x00" ++ "\xff" ** 16 ++ "\x70\x00\x00\x00" ++ "\x00\x00\x00\x00" ++
            "\x70\x00\x00\x00" ++ "\x18\x00\x00\x00" ++ "\x00" ** 8 ++ "\x2f\x00\x00\x00" ++ "\x5e" ** 16 ++ "\x03\x00" ++ "\x02\x03"),
    "\x03" ++ smbFrame(.create, Status.success, 0, 0, "\x59\x00\x00\x00" ++ "\x01\x00\x00\x00" ++ "\x00" ** 32 ++ "\x00\x02\x00\x00\x00\x00\x00\x00" ++
        "\x2c\x01\x00\x00\x00\x00\x00\x00" ++ "\x20\x00\x00\x00" ++ "\x00" ** 4 ++ "\x1d" ** 16 ++ "\x00" ** 8),
    "\x04" ++ smbFrame(.read, Status.success, 0, 0, "\x11\x00\x50\x00" ++ "\x80\x00\x00\x00" ++ "\x00" ** 8 ++ "r" ** 128) ++
        smbFrame(.read, Status.success, 1, 0, "\x11\x00\x50\x00" ++ "\x80\x00\x00\x00" ++ "\x00" ** 8 ++ "s" ** 128) ++
        smbFrame(.read, Status.end_of_file, 2, 0, "\x09\x00\x00\x00\x00\x00\x00\x00\x00"),
    "\x05" ++ smbFrame(.query_directory, Status.success, 0, 0, "\x09\x00\x48\x00" ++ "\x92\x00\x00\x00" ++
        "\x48\x00\x00\x00" ++ "\x00" ** 52 ++ "\x10\x00\x00\x00" ++ "\x08\x00\x00\x00" ++ "s\x00u\x00b\x00\x00\xd8" ++
        "\x00\x00\x00\x00" ++ "\x00" ** 52 ++ "\x20\x00\x00\x00" ++ "\x0a\x00\x00\x00" ++ "f\x00.\x00c\x00s\x00v\x00") ++
        smbFrame(.query_directory, Status.no_more_files, 1, 0, "\x09\x00\x00\x00\x00\x00\x00\x00\x00"),
    "\x06" ++ "\x00\x00\x00\x40" ++ "\xfdSMB" ++ "\x00" ** 32 ++ "\x0c\x00\x00\x00" ++ "\x00\x00\x01\x00" ++ "\x34\x12" ++ "\x00" ** 6 ++ "\x00" ** 12,
    "\x0e" ++ "\x00\x00\x00\x40" ++ "\xfdSMB" ++ "\x00" ** 32 ++ "\x0c\x00\x00\x00" ++ "\x00\x00\x01\x00" ++ "\x34\x12" ++ "\x00" ** 6 ++ "\x00" ** 12,
    "\x07" ++ smbFrame(.echo, Status.success, 0, flag_signed, "\x04\x00\x00\x00"),
    "\x0f" ++ smbFrame(.echo, Status.success, 0, flag_signed, "\x04\x00\x00\x00"),
};

test "smb: a second response to a request whose first is still held is refused, never leaked over it" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const linux = std.os.linux;
    const gpa = std.testing.allocator;
    var fds: [2]i32 = undefined;
    try std.testing.expectEqual(std.posix.E.SUCCESS, std.posix.errno(linux.socketpair(linux.AF.UNIX, linux.SOCK.STREAM | linux.SOCK.CLOEXEC, 0, &fds)));
    const theirs = std.net.Stream{ .handle = fds[1] };
    defer theirs.close();
    const echo = "\x04\x00\x00\x00";
    try theirs.writeAll(comptime smbFrame(.echo, Status.success, 7, 0, echo) ++ smbFrame(.echo, Status.success, 7, 0, echo) ++ smbFrame(.echo, Status.success, 0, 0, echo));
    try std.posix.shutdown(fds[1], .send);
    const s = try peerSession(gpa, .{ .handle = fds[0] });
    defer gpa.destroy(s);
    defer s.release();
    s.signing = false;
    try std.testing.expectError(error.SmbProtocol, s.wait(0));
    try std.testing.expect(std.mem.indexOf(u8, netconn.lastNote(), "message id 7") != null);
}

test "fuzz: SMB2 responses survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzResponses, .{ .corpus = &fuzzResponses_corpus });
    try fuzzutil.pound(fuzzResponses, &fuzzResponses_corpus);
}
