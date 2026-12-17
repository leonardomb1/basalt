//! An SSH-2 client, just enough transport for SFTP.
//!
//! Key exchange is curve25519-sha256 (RFC 8731), with OpenSSH's strict-kex
//! extension: sequence numbers restart at each NEWKEYS and the first exchange
//! admits no other message, which is what closes the Terrapin prefix-truncation
//! attack (CVE-2023-48795) on chacha20-poly1305. The server's host key is checked
//! twice, its signature over the exchange hash and the key itself against
//! `known_hosts` or a pinned fingerprint, and an unknown or changed key is
//! refused, never trusted on first use: a file transfer to the wrong host is a
//! leak, not a hiccup. Host key algorithms are offered with those `known_hosts`
//! holds for the server first, as OpenSSH does, else a server with an ECDSA key on
//! file would be asked for its Ed25519 one and refused.
//!
//! Ciphers: chacha20-poly1305@openssh.com and AES-GCM, and AES-CTR with
//! HMAC-SHA2 (plain or encrypt-then-MAC) for the file-transfer appliances that
//! offer nothing newer. AES leads only where the CPU has AES instructions (about
//! five times std's chacha20-poly1305, and SFTP throughput is the cipher's).
//! Host keys: Ed25519, ECDSA P-256, RSA with SHA-2. Login: password,
//! keyboard-interactive, or an Ed25519 key (passphrase-protected too).
//!
//! The server may rekey at any moment; that is handled where it is met. Channel
//! data arriving while a send waits on the window is held for the next `recv`, its
//! window granted back only then, so a server can make us hold at most one window;
//! data past the window, or a packet longer than `max_packet`, is refused. The failure
//! text (`why`, and the `netconn.LoginNote` copy that outlives a failed `connect`) holds
//! the server's disconnect message or a fingerprint, never a secret.

const std = @import("std");
const platform = @import("../base/platform.zig");
const msgfmt = @import("../base/msgfmt.zig");
const builtin = @import("builtin");
const driver = @import("../exec/driver.zig");
const netconn = @import("conn.zig");
const crypto = std.crypto;
const Sha256 = crypto.hash.sha2.Sha256;
const Sha512 = crypto.hash.sha2.Sha512;
const X25519 = crypto.dh.X25519;
const MLKem768 = crypto.kem.ml_kem.MLKem768;

/// Key exchanges in preference order: the post-quantum hybrid first, then
/// classical curve25519 for servers older than OpenSSH 9.9.
const kex_prefs = [_][]const u8{ "mlkem768x25519-sha256", "curve25519-sha256", "curve25519-sha256@libssh.org" };
const kex_offer = blk: {
    var list: []const u8 = "";
    for (kex_prefs, 0..) |k, i| list = list ++ (if (i > 0) "," else "") ++ k;
    break :blk list;
};
const Ed25519 = crypto.sign.Ed25519;
const EcdsaP256 = crypto.sign.ecdsa.EcdsaP256Sha256;
const rsa = crypto.Certificate.rsa;
const ChaCha = crypto.stream.chacha.ChaCha20With64BitNonce;
const Poly1305 = crypto.onetimeauth.Poly1305;
const Aes128Gcm = crypto.aead.aes_gcm.Aes128Gcm;
const Aes256Gcm = crypto.aead.aes_gcm.Aes256Gcm;
const HmacSha256 = crypto.auth.hmac.sha2.HmacSha256;
const HmacSha512 = crypto.auth.hmac.sha2.HmacSha512;
const HmacSha1 = crypto.auth.hmac.HmacSha1;

pub const Error = error{
    SshProtocol,
    SshDisconnected,
    SshConnectionLost,
    SshNoCommonAlgorithm,
    SshBadMac,
    SshHostKeyUnknown,
    SshHostKeyChanged,
    SshHostKeyRevoked,
    SshHostKeyRetry,
    SshBadHostSignature,
    SshAuthFailed,
    SshKeyUnsupported,
    SshKeyPassphrase,
    SshChannelRefused,
    OutOfMemory,
};

pub const Config = struct {
    host: []const u8,
    port: u16 = 22,
    user: []const u8,
    password: ?[]const u8 = null,
    key_file: ?[]const u8 = null,
    key_passphrase: ?[]const u8 = null,
    known_hosts: ?[]const u8 = null,
    host_key: ?[]const u8 = null,
    timeouts: netconn.Timeouts = .{},
};

const client_version = "SSH-2.0-basalt";

const msg = struct {
    const disconnect = 1;
    const ignore = 2;
    const unimplemented = 3;
    const debug = 4;
    const service_request = 5;
    const service_accept = 6;
    const ext_info = 7;
    const kexinit = 20;
    const newkeys = 21;
    const kex_ecdh_init = 30;
    const kex_ecdh_reply = 31;
    const userauth_request = 50;
    const userauth_failure = 51;
    const userauth_success = 52;
    const userauth_banner = 53;
    const userauth_info_request = 60;
    const userauth_info_response = 61;
    const global_request = 80;
    const request_failure = 82;
    const channel_open = 90;
    const channel_open_confirmation = 91;
    const channel_open_failure = 92;
    const channel_window_adjust = 93;
    const channel_data = 94;
    const channel_extended_data = 95;
    const channel_eof = 96;
    const channel_close = 97;
    const channel_request = 98;
    const channel_success = 99;
    const channel_failure = 100;
};

pub const Buf = struct {
    list: std.array_list.Managed(u8),

    pub fn init(gpa: std.mem.Allocator) Buf {
        return .{ .list = .init(gpa) };
    }
    pub fn deinit(self: *Buf) void {
        self.list.deinit();
    }
    pub fn byte(self: *Buf, b: u8) !void {
        try self.list.append(b);
    }
    pub fn u32be(self: *Buf, v: u32) !void {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, v, .big);
        try self.list.appendSlice(&b);
    }
    pub fn u64be(self: *Buf, v: u64) !void {
        var b: [8]u8 = undefined;
        std.mem.writeInt(u64, &b, v, .big);
        try self.list.appendSlice(&b);
    }
    pub fn str(self: *Buf, s: []const u8) !void {
        try self.u32be(@intCast(s.len));
        try self.list.appendSlice(s);
    }
    pub fn boolean(self: *Buf, v: bool) !void {
        try self.byte(@intFromBool(v));
    }
    /// `bytes` as a positive mpint: leading zeros dropped, a zero byte added when
    /// the top bit is set (RFC 4251 §5).
    pub fn mpint(self: *Buf, bytes: []const u8) !void {
        var b = bytes;
        while (b.len > 0 and b[0] == 0) b = b[1..];
        const pad = b.len > 0 and b[0] & 0x80 != 0;
        try self.u32be(@intCast(b.len + @intFromBool(pad)));
        if (pad) try self.byte(0);
        try self.list.appendSlice(b);
    }
};

pub const Cursor = @import("../base/cursor.zig").Reader(.big, error.SshProtocol);

fn listHas(list: []const u8, name: []const u8) bool {
    var it = std.mem.splitScalar(u8, list, ',');
    while (it.next()) |n| if (std.mem.eql(u8, n, name)) return true;
    return false;
}

/// The first of `ours` the server also lists (RFC 4253 §7.1).
fn pick(ours: []const []const u8, theirs: []const u8) ?[]const u8 {
    for (ours) |n| if (listHas(theirs, n)) return n;
    return null;
}

const CipherKind = enum {
    none,
    chacha,
    gcm128,
    gcm256,
    ctr128,
    ctr256,

    fn name(self: CipherKind) []const u8 {
        return switch (self) {
            .none => "none",
            .chacha => "chacha20-poly1305@openssh.com",
            .gcm128 => "aes128-gcm@openssh.com",
            .gcm256 => "aes256-gcm@openssh.com",
            .ctr128 => "aes128-ctr",
            .ctr256 => "aes256-ctr",
        };
    }
    fn keyLen(self: CipherKind) usize {
        return switch (self) {
            .none => 0,
            .chacha => 64,
            .gcm128, .ctr128 => 16,
            .gcm256, .ctr256 => 32,
        };
    }
    fn ivLen(self: CipherKind) usize {
        return switch (self) {
            .none, .chacha => 0,
            .gcm128, .gcm256 => 12,
            .ctr128, .ctr256 => 16,
        };
    }
    fn block(self: CipherKind) usize {
        return switch (self) {
            .none, .chacha => 8,
            else => 16,
        };
    }
    fn aead(self: CipherKind) bool {
        return self == .chacha or self == .gcm128 or self == .gcm256;
    }
};

const MacKind = enum {
    none,
    sha256,
    sha512,
    sha256_etm,
    sha512_etm,

    fn name(self: MacKind) []const u8 {
        return switch (self) {
            .none => "none",
            .sha256 => "hmac-sha2-256",
            .sha512 => "hmac-sha2-512",
            .sha256_etm => "hmac-sha2-256-etm@openssh.com",
            .sha512_etm => "hmac-sha2-512-etm@openssh.com",
        };
    }
    fn len(self: MacKind) usize {
        return switch (self) {
            .none => 0,
            .sha256, .sha256_etm => 32,
            .sha512, .sha512_etm => 64,
        };
    }
    fn etm(self: MacKind) bool {
        return self == .sha256_etm or self == .sha512_etm;
    }
};

const cipher_prefs = if (builtin.cpu.arch == .x86_64 and builtin.cpu.has(.x86, .aes) and builtin.cpu.has(.x86, .pclmul))
    [_]CipherKind{ .gcm128, .gcm256, .chacha, .ctr128, .ctr256 }
else
    [_]CipherKind{ .chacha, .gcm256, .gcm128, .ctr256, .ctr128 };
const mac_prefs = [_]MacKind{ .sha256_etm, .sha512_etm, .sha256, .sha512 };

const Dir = struct {
    cipher: CipherKind = .none,
    mac: MacKind = .none,
    key: [64]u8 = undefined,
    iv: [16]u8 = undefined,
    mac_key: [64]u8 = undefined,
    seq: u32 = 0,

    fn macOf(self: *const Dir, out: []u8, parts: []const []const u8) void {
        var seq: [4]u8 = undefined;
        std.mem.writeInt(u32, &seq, self.seq, .big);
        switch (self.mac) {
            .none => {},
            .sha256, .sha256_etm => {
                var h = HmacSha256.init(self.mac_key[0..32]);
                h.update(&seq);
                for (parts) |p| h.update(p);
                h.final(out[0..32]);
            },
            .sha512, .sha512_etm => {
                var h = HmacSha512.init(self.mac_key[0..64]);
                h.update(&seq);
                for (parts) |p| h.update(p);
                h.final(out[0..64]);
            },
        }
    }

    fn ctrXor(self: *Dir, buf: []u8) void {
        switch (self.cipher) {
            .ctr128 => ctrRun(crypto.core.aes.Aes128, self.key[0..16].*, &self.iv, buf),
            .ctr256 => ctrRun(crypto.core.aes.Aes256, self.key[0..32].*, &self.iv, buf),
            else => unreachable,
        }
    }

    /// The GCM nonce: four fixed bytes and a 64-bit invocation counter that steps
    /// once per packet (RFC 5647 §7.1).
    fn gcmNonce(self: *Dir) [12]u8 {
        const n: [12]u8 = self.iv[0..12].*;
        const ctr = std.mem.readInt(u64, self.iv[4..12], .big);
        std.mem.writeInt(u64, self.iv[4..12], ctr +% 1, .big);
        return n;
    }
};

/// AES-CTR over `buf` in place, `ctr` advanced past every block used, a partial last one included.
fn ctrRun(comptime Aes: type, key: [Aes.key_bits / 8]u8, ctr: *[16]u8, buf: []u8) void {
    const ctx = Aes.initEnc(key);
    crypto.core.modes.ctr(@TypeOf(ctx), ctx, buf, buf, ctr.*, .big);
    const blocks: u128 = (buf.len + 15) / 16;
    std.mem.writeInt(u128, ctr, std.mem.readInt(u128, ctr, .big) +% blocks, .big);
}

pub const Session = struct {
    gpa: std.mem.Allocator,
    stream: std.net.Stream,
    sr: std.net.Stream.Reader,
    sw: std.net.Stream.Writer,
    rbuf: [max_packet + 1024]u8 = undefined,
    wbuf: [64 * 1024]u8 = undefined,
    cfg: Config,
    cfg_text: []u8 = &.{},
    server_version: []const u8 = "",
    session_id: [32]u8 = undefined,
    have_session_id: bool = false,
    strict: bool = false,
    hk_order: [host_key_algs.len][]const u8 = host_key_algs,
    hk_n: usize = host_key_algs.len,
    auth_methods: [128]u8 = undefined,
    auth_methods_len: usize = 0,
    pin_try: ?*PinTry = null,
    hk_more: bool = false,
    tx: Dir = .{},
    rx: Dir = .{},
    packet: std.array_list.Managed(u8),
    out: std.array_list.Managed(u8),
    why: std.array_list.Managed(u8),

    chan_local: u32 = 0,
    chan_remote: u32 = 0,
    remote_window: u64 = 0,
    remote_max_packet: u32 = 0,
    local_window: u64 = 0,
    chan_open: bool = false,
    eof: bool = false,
    held: std.array_list.Managed(u8),

    const local_window_size: u32 = 2 * 1024 * 1024;
    const local_max_packet: u32 = 32 * 1024;

    /// A bare fingerprint pin names no key type: a key that does not match is followed
    /// by a connect asking for the next type, so any fingerprint `ssh-keyscan` prints pins the server.
    /// The tries are counted on this frame, so the session handed out holds none: a
    /// rekey holds its host key to the pin without asking for another type.
    pub fn connect(gpa: std.mem.Allocator, cfg: Config) !*Session {
        var pt = PinTry{};
        while (true) return connectOnce(gpa, cfg, &pt) catch |e| {
            if (e == error.SshHostKeyRetry) continue;
            return e;
        };
    }

    fn connectOnce(gpa: std.mem.Allocator, cfg: Config, pt: *PinTry) !*Session {
        const self = try gpa.create(Session);
        errdefer gpa.destroy(self);
        var owned = cfg;
        const text = try ownConfig(gpa, &owned);
        errdefer gpa.free(text);
        const stream = try netconn.dial(gpa, cfg.host, cfg.port, cfg.timeouts.dialOpts());
        self.* = .{
            .gpa = gpa,
            .stream = stream,
            .sr = undefined,
            .sw = undefined,
            .cfg = owned,
            .cfg_text = text,
            .packet = .init(gpa),
            .out = .init(gpa),
            .why = .init(gpa),
            .held = .init(gpa),
            .pin_try = pt,
        };
        self.sr = stream.reader(&self.rbuf);
        self.sw = stream.writer(&self.wbuf);
        errdefer self.release();
        self.orderHostKeys();
        self.handshake() catch |e| return self.loginFailed(e, "handshake");
        self.authenticate() catch |e| return self.loginFailed(e, "login");
        self.pin_try = null;
        return self;
    }

    /// `e`, or `ConnectionTimedOut` naming the host and `phase` when the login
    /// deadline fired: from the dial through `sessionUp`.
    pub fn loginFailed(self: *Session, e: anytype, phase: []const u8) (@TypeOf(e) || error{ConnectionTimedOut}) {
        return netconn.loginFailed(e, netconn.ioTimedOut(&self.sr, &self.sw), self.cfg.host, self.cfg.port, phase, self.cfg.timeouts.connect_s);
    }

    /// The caller's session setup is done: the login deadline gives way to the query one.
    pub fn sessionUp(self: *Session) void {
        self.cfg.timeouts.sessionUp(self.stream.handle);
    }

    fn release(self: *Session) void {
        self.stream.close();
        self.packet.deinit();
        self.out.deinit();
        self.why.deinit();
        self.held.deinit();
        if (self.server_version.len > 0) self.gpa.free(self.server_version);
    }

    /// Copies `cfg`'s strings into one allocation and points `cfg` at the copies: a
    /// pooled session outlives the statement whose URL it was opened from, and a
    /// rekey checks the host key against `host`, `known_hosts` and `host_key` again.
    fn ownConfig(gpa: std.mem.Allocator, cfg: *Config) ![]u8 {
        const fields = .{ "host", "user", "password", "key_file", "key_passphrase", "known_hosts", "host_key" };
        var n: usize = 0;
        inline for (fields) |f| {
            const v: ?[]const u8 = @field(cfg, f);
            if (v) |x| n += x.len;
        }
        const text = try gpa.alloc(u8, n);
        var at: usize = 0;
        inline for (fields) |f| {
            const v: ?[]const u8 = @field(cfg, f);
            if (v) |x| {
                @memcpy(text[at..][0..x.len], x);
                @field(cfg, f) = text[at..][0..x.len];
                at += x.len;
            }
        }
        return text;
    }

    pub fn close(self: *Session) void {
        const gpa = self.gpa;
        self.release();
        gpa.free(self.cfg_text);
        gpa.destroy(self);
    }

    pub fn lastError(self: *const Session) []const u8 {
        return self.why.items;
    }

    inline fn fail(self: *Session, e: Error, comptime fmt: []const u8, args: anytype) Error {
        return self.failArgs(e, fmt, &msgfmt.list(fmt, &args));
    }

    fn failArgs(self: *Session, e: Error, fmt: []const u8, args: msgfmt.Args) Error {
        self.why.clearRetainingCapacity();
        if (msgfmt.allocRender(self.why.allocator, fmt, args)) |text| {
            defer self.why.allocator.free(text);
            self.why.appendSlice(text) catch {};
        } else |_| {}
        netconn.explain(e, self.why.items);
        return e;
    }

    fn reader(self: *Session) *std.Io.Reader {
        return self.sr.interface();
    }

    fn sendPacket(self: *Session, payload: []const u8) !void {
        const d = &self.tx;
        const blk = d.cipher.block();
        const len_outside = d.cipher.aead() or d.mac.etm();
        const covered = 1 + payload.len + @as(usize, if (len_outside) 0 else 4);
        var pad = blk - covered % blk;
        if (pad < 4) pad += blk;
        const plen: u32 = @intCast(1 + payload.len + pad);

        const o = &self.out;
        o.clearRetainingCapacity();
        try o.ensureTotalCapacity(4 + plen + 64);
        var lb: [4]u8 = undefined;
        std.mem.writeInt(u32, &lb, plen, .big);
        o.appendSliceAssumeCapacity(&lb);
        o.appendAssumeCapacity(@intCast(pad));
        o.appendSliceAssumeCapacity(payload);
        const pad_at = o.items.len;
        o.items.len += pad;
        crypto.random.bytes(o.items[pad_at..]);
        const pkt = o.items;

        switch (d.cipher) {
            .none => {},
            .chacha => {
                var nonce: [8]u8 = undefined;
                std.mem.writeInt(u64, &nonce, d.seq, .big);
                ChaCha.xor(pkt[0..4], pkt[0..4], 0, d.key[32..64].*, nonce);
                var poly_key: [64]u8 = @splat(0);
                ChaCha.xor(&poly_key, &poly_key, 0, d.key[0..32].*, nonce);
                ChaCha.xor(pkt[4..], pkt[4..], 1, d.key[0..32].*, nonce);
                var tag: [16]u8 = undefined;
                Poly1305.create(&tag, pkt, poly_key[0..32]);
                try o.appendSlice(&tag);
            },
            .gcm128, .gcm256 => {
                const nonce = d.gcmNonce();
                var tag: [16]u8 = undefined;
                const body = pkt[4..];
                if (d.cipher == .gcm128)
                    Aes128Gcm.encrypt(body, &tag, body, pkt[0..4], nonce, d.key[0..16].*)
                else
                    Aes256Gcm.encrypt(body, &tag, body, pkt[0..4], nonce, d.key[0..32].*);
                try o.appendSlice(&tag);
            },
            .ctr128, .ctr256 => {
                var mac: [64]u8 = undefined;
                if (d.mac.etm()) {
                    d.ctrXor(o.items[4..]);
                    d.macOf(&mac, &.{o.items});
                } else {
                    d.macOf(&mac, &.{o.items});
                    d.ctrXor(o.items);
                }
                try o.appendSlice(mac[0..d.mac.len()]);
            },
        }
        d.seq +%= 1;
        self.sw.interface.writeAll(o.items) catch return error.SshConnectionLost;
        self.sw.interface.flush() catch return error.SshConnectionLost;
    }

    fn take(self: *Session, n: usize) ![]const u8 {
        return self.reader().take(n) catch error.SshConnectionLost;
    }

    /// The next packet's payload, decrypted and verified, into `self.packet`.
    fn readPacket(self: *Session) ![]const u8 {
        const d = &self.rx;
        const p = &self.packet;
        p.clearRetainingCapacity();
        var plen: u32 = 0;
        switch (d.cipher) {
            .none => {
                plen = std.mem.readInt(u32, (try self.take(4))[0..4], .big);
                try checkLen(plen);
                try p.appendSlice(try self.take(plen));
            },
            .chacha => {
                var nonce: [8]u8 = undefined;
                std.mem.writeInt(u64, &nonce, d.seq, .big);
                var enc_len: [4]u8 = (try self.take(4))[0..4].*;
                var len_b: [4]u8 = undefined;
                ChaCha.xor(&len_b, &enc_len, 0, d.key[32..64].*, nonce);
                plen = std.mem.readInt(u32, &len_b, .big);
                try checkLen(plen);
                const body = try self.take(plen + 16);
                var poly_key: [64]u8 = @splat(0);
                ChaCha.xor(&poly_key, &poly_key, 0, d.key[0..32].*, nonce);
                var st = Poly1305.init(poly_key[0..32]);
                st.update(&enc_len);
                st.update(body[0..plen]);
                var tag: [16]u8 = undefined;
                st.final(&tag);
                if (!crypto.timing_safe.eql([16]u8, tag, body[plen..][0..16].*)) return error.SshBadMac;
                try p.resize(plen);
                ChaCha.xor(p.items, body[0..plen], 1, d.key[0..32].*, nonce);
            },
            .gcm128, .gcm256 => {
                const lb: [4]u8 = (try self.take(4))[0..4].*;
                plen = std.mem.readInt(u32, &lb, .big);
                try checkLen(plen);
                const body = try self.take(plen + 16);
                try p.resize(plen);
                const nonce = d.gcmNonce();
                const tag: [16]u8 = body[plen..][0..16].*;
                const r = if (d.cipher == .gcm128)
                    Aes128Gcm.decrypt(p.items, body[0..plen], tag, &lb, nonce, d.key[0..16].*)
                else
                    Aes256Gcm.decrypt(p.items, body[0..plen], tag, &lb, nonce, d.key[0..32].*);
                r catch return error.SshBadMac;
            },
            .ctr128, .ctr256 => {
                const ml = d.mac.len();
                var mac: [64]u8 = undefined;
                if (d.mac.etm()) {
                    const lb: [4]u8 = (try self.take(4))[0..4].*;
                    plen = std.mem.readInt(u32, &lb, .big);
                    try checkLen(plen);
                    const body = try self.take(plen + ml);
                    d.macOf(&mac, &.{ &lb, body[0..plen] });
                    if (!macEq(mac[0..ml], body[plen..][0..ml])) return error.SshBadMac;
                    try p.appendSlice(body[0..plen]);
                    d.ctrXor(p.items);
                } else {
                    var first: [16]u8 = (try self.take(16))[0..16].*;
                    d.ctrXor(&first);
                    plen = std.mem.readInt(u32, first[0..4], .big);
                    try checkLen(plen);
                    if (plen + 4 < 16) return error.SshProtocol;
                    try p.appendSlice(first[4..]);
                    const rest = try self.take(plen + 4 - 16 + ml);
                    const at = p.items.len;
                    try p.appendSlice(rest[0 .. plen + 4 - 16]);
                    d.ctrXor(p.items[at..]);
                    var lb: [4]u8 = undefined;
                    std.mem.writeInt(u32, &lb, plen, .big);
                    d.macOf(&mac, &.{ &lb, p.items });
                    if (!macEq(mac[0..ml], rest[plen + 4 - 16 ..][0..ml])) return error.SshBadMac;
                }
            },
        }
        d.seq +%= 1;
        return payloadOf(p.items);
    }

    /// Reads the server's version line inclusive of its `\n`: the exclusive form left
    /// that byte unread ahead of the first binary packet.
    fn handshake(self: *Session) !void {
        self.sw.interface.writeAll(client_version ++ "\r\n") catch return error.SshConnectionLost;
        self.sw.interface.flush() catch return error.SshConnectionLost;
        var tries: usize = 0;
        while (tries < 64) : (tries += 1) {
            const line = self.reader().takeDelimiterInclusive('\n') catch return error.SshConnectionLost;
            const l = std.mem.trimRight(u8, line, "\r\n");
            if (std.mem.startsWith(u8, l, "SSH-")) {
                if (!std.mem.startsWith(u8, l, "SSH-2.0-") and !std.mem.startsWith(u8, l, "SSH-1.99-"))
                    return self.fail(error.SshProtocol, "the server speaks {s}, not SSH-2", .{l});
                self.server_version = try self.gpa.dupe(u8, l);
                break;
            }
        } else return self.fail(error.SshProtocol, "no SSH identification from the server", .{});
        try self.kex(null);
    }

    fn kexinitPayload(self: *Session, out: *Buf) !void {
        try out.byte(msg.kexinit);
        var cookie: [16]u8 = undefined;
        crypto.random.bytes(&cookie);
        try out.list.appendSlice(&cookie);
        try out.str(kex_offer ++ ",ext-info-c,kex-strict-c-v00@openssh.com");
        var hks: [128]u8 = undefined;
        var hw = std.Io.Writer.fixed(&hks);
        for (self.hk_order[0..self.hk_n], 0..) |a, i| hw.print("{s}{s}", .{ if (i > 0) "," else "", a }) catch unreachable;
        try out.str(hw.buffered());
        var ciphers: [256]u8 = undefined;
        var cw = std.Io.Writer.fixed(&ciphers);
        for (cipher_prefs, 0..) |c, i| cw.print("{s}{s}", .{ if (i > 0) "," else "", c.name() }) catch unreachable;
        try out.str(cw.buffered());
        try out.str(cw.buffered());
        var macs: [256]u8 = undefined;
        var mw = std.Io.Writer.fixed(&macs);
        for (mac_prefs, 0..) |m, i| mw.print("{s}{s}", .{ if (i > 0) "," else "", m.name() }) catch unreachable;
        try out.str(mw.buffered());
        try out.str(mw.buffered());
        try out.str("none");
        try out.str("none");
        try out.str("");
        try out.str("");
        try out.boolean(false);
        try out.u32be(0);
    }

    /// A key exchange: the first, or a rekey the server started with the KEXINIT it
    /// sent (`their`).
    fn kex(self: *Session, their: ?[]const u8) !void {
        const first = !self.have_session_id;
        var ic = Buf.init(self.gpa);
        defer ic.deinit();
        try self.kexinitPayload(&ic);
        try self.sendPacket(ic.list.items);

        var is_owned = std.array_list.Managed(u8).init(self.gpa);
        defer is_owned.deinit();
        if (their) |t| {
            try is_owned.appendSlice(t);
        } else {
            const p = try self.nextKex(first);
            if (p.len == 0 or p[0] != msg.kexinit) return self.fail(error.SshProtocol, "expected the server's KEXINIT", .{});
            try is_owned.appendSlice(p);
        }
        const is = is_owned.items;
        if (is.len < 17) return self.fail(error.SshProtocol, "a short KEXINIT", .{});

        var c = Cursor{ .p = is[17..] };
        const kex_algs = try c.prefixed(u32);
        const hostkey_offer = try c.prefixed(u32);
        const enc_cs = try c.prefixed(u32);
        const enc_sc = try c.prefixed(u32);
        const mac_cs = try c.prefixed(u32);
        const mac_sc = try c.prefixed(u32);
        const comp_cs = try c.prefixed(u32);
        const comp_sc = try c.prefixed(u32);
        if (first and listHas(kex_algs, "kex-strict-s-v00@openssh.com")) {
            self.strict = true;
            if (self.rx.seq != 1) return self.fail(error.SshProtocol, "packets before the server's KEXINIT in a strict key exchange", .{});
        }
        const kex_alg = pick(&kex_prefs, kex_algs) orelse
            return self.fail(error.SshNoCommonAlgorithm, "the server offers no mlkem768x25519 or curve25519 key exchange (it offers {s})", .{kex_algs});
        const hybrid = std.mem.eql(u8, kex_alg, "mlkem768x25519-sha256");
        const hk_alg = pick(self.hk_order[0..self.hk_n], hostkey_offer) orelse
            return self.fail(error.SshNoCommonAlgorithm, "no host key algorithm in common (the server offers {s})", .{hostkey_offer});
        for (self.hk_order[0..self.hk_n]) |a| {
            if (!std.mem.eql(u8, keyTypeOfAlg(a), keyTypeOfAlg(hk_alg)) and listHas(hostkey_offer, a)) self.hk_more = true;
        }
        if (!listHas(comp_cs, "none") or !listHas(comp_sc, "none")) return self.fail(error.SshNoCommonAlgorithm, "the server requires compression", .{});
        var next_tx = Dir{};
        var next_rx = Dir{};
        try self.chooseCiphers(&next_tx, enc_cs, mac_cs);
        try self.chooseCiphers(&next_rx, enc_sc, mac_sc);

        const kp = X25519.KeyPair.generate();
        const pq = MLKem768.KeyPair.generate();
        var c_init_buf: [MLKem768.PublicKey.bytes_length + X25519.public_length]u8 = undefined;
        const c_init: []const u8 = if (hybrid) blk: {
            c_init_buf = pq.public_key.toBytes() ++ kp.public_key;
            break :blk &c_init_buf;
        } else &kp.public_key;
        var ecdh = Buf.init(self.gpa);
        defer ecdh.deinit();
        try ecdh.byte(msg.kex_ecdh_init);
        try ecdh.str(c_init);
        try self.sendPacket(ecdh.list.items);

        const reply = try self.nextKex(first);
        if (reply.len == 0 or reply[0] != msg.kex_ecdh_reply) return self.fail(error.SshProtocol, "expected KEX_ECDH_REPLY", .{});
        var rc = Cursor{ .p = reply[1..] };
        const k_s = try self.gpa.dupe(u8, try rc.prefixed(u32));
        defer self.gpa.free(k_s);
        const q_s = try rc.prefixed(u32);
        const ct_len = if (hybrid) MLKem768.ciphertext_length else 0;
        if (q_s.len != ct_len + X25519.public_length) return error.SshProtocol;
        const sig = try self.gpa.dupe(u8, try rc.prefixed(u32));
        defer self.gpa.free(sig);
        const k_cl = X25519.scalarmult(kp.secret_key, q_s[ct_len..][0..32].*) catch return error.SshProtocol;
        var kmp = Buf.init(self.gpa);
        defer kmp.deinit();
        if (hybrid) {
            const k_pq = pq.secret_key.decaps(q_s[0..MLKem768.ciphertext_length]) catch return error.SshProtocol;
            var k: [32]u8 = undefined;
            var kh = Sha256.init(.{});
            kh.update(&k_pq);
            kh.update(&k_cl);
            kh.final(&k);
            try kmp.str(&k);
        } else try kmp.mpint(&k_cl);

        var hb = Buf.init(self.gpa);
        defer hb.deinit();
        try hb.str(client_version);
        try hb.str(self.server_version);
        try hb.str(ic.list.items);
        try hb.str(is);
        try hb.str(k_s);
        try hb.str(c_init);
        try hb.str(q_s);
        try hb.list.appendSlice(kmp.list.items);
        var h: [32]u8 = undefined;
        Sha256.hash(hb.list.items, &h, .{});

        try self.checkHostKey(k_s, hk_alg);
        try verifySignature(self, k_s, hk_alg, sig, &h);
        if (first) {
            self.session_id = h;
            self.have_session_id = true;
        }

        self.deriveKey(kmp.list.items, &h, 'A', next_tx.iv[0..next_tx.cipher.ivLen()]);
        self.deriveKey(kmp.list.items, &h, 'B', next_rx.iv[0..next_rx.cipher.ivLen()]);
        self.deriveKey(kmp.list.items, &h, 'C', next_tx.key[0..next_tx.cipher.keyLen()]);
        self.deriveKey(kmp.list.items, &h, 'D', next_rx.key[0..next_rx.cipher.keyLen()]);
        self.deriveKey(kmp.list.items, &h, 'E', next_tx.mac_key[0..macKeyLen(next_tx.mac)]);
        self.deriveKey(kmp.list.items, &h, 'F', next_rx.mac_key[0..macKeyLen(next_rx.mac)]);

        try self.sendPacket(&.{msg.newkeys});
        next_tx.seq = if (self.strict) 0 else self.tx.seq;
        self.tx = next_tx;
        const nk = try self.nextKex(first);
        if (nk.len == 0 or nk[0] != msg.newkeys) return self.fail(error.SshProtocol, "expected NEWKEYS", .{});
        next_rx.seq = if (self.strict) 0 else self.rx.seq;
        self.rx = next_rx;
    }

    fn macKeyLen(m: MacKind) usize {
        return switch (m) {
            .none => 0,
            .sha256, .sha256_etm => 32,
            .sha512, .sha512_etm => 64,
        };
    }

    fn chooseCiphers(self: *Session, d: *Dir, enc: []const u8, macs: []const u8) !void {
        for (cipher_prefs) |c| {
            if (listHas(enc, c.name())) {
                d.cipher = c;
                break;
            }
        } else return self.fail(error.SshNoCommonAlgorithm, "no cipher in common (the server offers {s})", .{enc});
        if (d.cipher.aead()) return;
        for (mac_prefs) |m| if (listHas(macs, m.name())) {
            d.mac = m;
            return;
        };
        return self.fail(error.SshNoCommonAlgorithm, "no MAC in common (the server offers {s})", .{macs});
    }

    /// RFC 4253 §7.2: HASH(K || H || X || session_id), extended by
    /// HASH(K || H || key so far) until long enough.
    fn deriveKey(self: *Session, k: []const u8, h: *const [32]u8, x: u8, out: []u8) void {
        if (out.len == 0) return;
        var acc: [128]u8 = undefined;
        var have: usize = 0;
        var s = Sha256.init(.{});
        s.update(k);
        s.update(h);
        s.update(&.{x});
        s.update(if (self.have_session_id) &self.session_id else h);
        s.final(acc[0..32]);
        have = 32;
        while (have < out.len) {
            var t = Sha256.init(.{});
            t.update(k);
            t.update(h);
            t.update(acc[0..have]);
            t.final(acc[have..][0..32]);
            have += 32;
        }
        @memcpy(out, acc[0..out.len]);
    }

    /// The next packet during a key exchange. In a strict first exchange any other
    /// message is fatal; otherwise the ignorable ones are skipped.
    fn nextKex(self: *Session, first: bool) ![]const u8 {
        while (true) {
            const p = try self.readPacket();
            if (p.len == 0) return error.SshProtocol;
            switch (p[0]) {
                msg.kexinit, msg.kex_ecdh_reply, msg.newkeys => return p,
                msg.disconnect => return self.disconnected(p),
                msg.ignore, msg.debug, msg.unimplemented => if (first and self.strict)
                    return self.fail(error.SshProtocol, "message {d} during a strict key exchange", .{p[0]}),
                else => return self.fail(error.SshProtocol, "unexpected message {d} during key exchange", .{p[0]}),
            }
        }
    }

    fn disconnected(self: *Session, p: []const u8) Error {
        var c = Cursor{ .p = p[1..] };
        _ = c.int(u32) catch {};
        const why = c.prefixed(u32) catch "";
        return self.fail(error.SshDisconnected, "the server disconnected: {s}", .{why});
    }

    /// The next connection-level message: ignorable ones skipped, a rekey run where
    /// it is met, a global request refused.
    fn next(self: *Session) ![]const u8 {
        while (true) {
            const p = try self.readPacket();
            if (p.len == 0) return error.SshProtocol;
            switch (p[0]) {
                msg.ignore, msg.debug, msg.unimplemented, msg.ext_info, msg.userauth_banner => continue,
                msg.disconnect => return self.disconnected(p),
                msg.kexinit => {
                    const theirs = try self.gpa.dupe(u8, p);
                    defer self.gpa.free(theirs);
                    try self.kex(theirs);
                },
                msg.global_request => {
                    var c = Cursor{ .p = p[1..] };
                    _ = try c.prefixed(u32);
                    if ((try c.int(u8)) != 0) try self.sendPacket(&.{msg.request_failure});
                },
                else => return p,
            }
        }
    }

    fn knownHostsText(self: *Session) ![]const u8 {
        const path = self.cfg.known_hosts orelse blk: {
            const home = platform.getenv("HOME") orelse return "";
            break :blk try msgfmt.allocPrint(self.gpa, "{s}/.ssh/known_hosts", .{home});
        };
        defer if (self.cfg.known_hosts == null) self.gpa.free(path);
        return std.fs.cwd().readFileAlloc(self.gpa, path, 16 << 20) catch "";
    }

    fn orderHostKeys(self: *Session) void {
        var known = [_]bool{false} ** host_key_algs.len;
        if (self.cfg.host_key) |pin| {
            var it = std.mem.tokenizeAny(u8, pin, " \t");
            const t = it.next() orelse "";
            for (host_key_algs, 0..) |a, i| known[i] = std.mem.eql(u8, keyTypeOfAlg(a), t);
        } else {
            const text = self.knownHostsText() catch return;
            defer if (text.len > 0) self.gpa.free(text);
            knownKeyTypes(text, self.cfg.host, self.cfg.port, &known);
        }
        var n: usize = 0;
        for ([_]bool{ true, false }) |want| {
            for (host_key_algs, known) |a, k| if (k == want) {
                if (self.pin_try) |pt| if (pt.tried(a)) continue;
                self.hk_order[n] = a;
                n += 1;
            };
        }
        self.hk_n = n;
    }

    fn checkHostKey(self: *Session, blob: []const u8, alg: []const u8) !void {
        var fp_buf: [64]u8 = undefined;
        const fp = fingerprint(blob, &fp_buf);
        const key_type = keyTypeOfAlg(alg);
        const pin_hint = "pin it with host_key";
        if (self.cfg.host_key) |pin| {
            const p = std.mem.trim(u8, pin, " \t");
            if (std.mem.startsWith(u8, p, "SHA256:")) {
                if (std.mem.eql(u8, p, fp)) return;
                if (self.pin_try) |pt| {
                    pt.note(key_type, fp);
                    if (self.hk_more) return error.SshHostKeyRetry;
                    if (pt.n > 1) return self.fail(error.SshHostKeyChanged, "none of the host keys of {s} ({s}) is the pinned {s} — someone may be intercepting the connection, or the key was replaced", .{ self.cfg.host, pt.seen(), p });
                }
            } else if (keyLineMatches(self.gpa, p, blob)) return;
            return self.fail(error.SshHostKeyChanged, "the host key of {s} is {s} {s}, not the pinned one — someone may be intercepting the connection, or the key was replaced", .{ self.cfg.host, key_type, fp });
        }
        const text = try self.knownHostsText();
        defer if (text.len > 0) self.gpa.free(text);
        switch (try knownHostsVerdict(self.gpa, text, self.cfg.host, self.cfg.port, key_type, blob)) {
            .ok => return,
            .revoked => return self.fail(error.SshHostKeyRevoked, "the host key of {s} ({s} {s}) is marked @revoked in known_hosts", .{ self.cfg.host, key_type, fp }),
            .changed => return self.fail(error.SshHostKeyChanged, "the host key of {s} changed: it is now {s} {s}, not the one known_hosts has — someone may be intercepting the connection, or the key was replaced", .{ self.cfg.host, key_type, fp }),
            .unknown => return self.fail(error.SshHostKeyUnknown, "the host key of {s} is not in known_hosts: {s} {s} — check it with the server's owner, then add it to known_hosts or {s} = '{s}'", .{ self.cfg.host, key_type, fp, pin_hint, fp }),
        }
    }

    fn authenticate(self: *Session) !void {
        var b = Buf.init(self.gpa);
        defer b.deinit();
        try b.byte(msg.service_request);
        try b.str("ssh-userauth");
        try self.sendPacket(b.list.items);
        const acc = try self.next();
        if (acc[0] != msg.service_accept) return self.fail(error.SshProtocol, "the server refused the userauth service", .{});

        if (self.cfg.key_file) |kf| {
            if (try self.tryKey(kf)) return;
        }
        if (self.cfg.password) |pw| {
            if (try self.tryPassword(pw)) return;
            if (try self.tryKeyboard(pw)) return;
        }
        if (self.cfg.key_file == null and self.cfg.password == null)
            return self.fail(error.SshAuthFailed, "no password or key_file to log in to {s} as {s}", .{ self.cfg.host, self.cfg.user });
        return self.fail(error.SshAuthFailed, "the server refused the login for {s}@{s} (it accepts: {s})", .{ self.cfg.user, self.cfg.host, self.auth_methods[0..self.auth_methods_len] });
    }

    fn authReply(self: *Session) !bool {
        while (true) {
            const p = try self.next();
            switch (p[0]) {
                msg.userauth_success => return true,
                msg.userauth_failure => return self.authRefused(p),
                else => return p[0] == msg.userauth_success,
            }
        }
    }

    fn authRefused(self: *Session, p: []const u8) bool {
        var c = Cursor{ .p = p[1..] };
        const methods = c.prefixed(u32) catch "";
        const n = @min(methods.len, self.auth_methods.len);
        @memcpy(self.auth_methods[0..n], methods[0..n]);
        self.auth_methods_len = n;
        return false;
    }

    fn authHeader(self: *Session, b: *Buf, method: []const u8) !void {
        try b.byte(msg.userauth_request);
        try b.str(self.cfg.user);
        try b.str("ssh-connection");
        try b.str(method);
    }

    fn tryPassword(self: *Session, pw: []const u8) !bool {
        var b = Buf.init(self.gpa);
        defer {
            crypto.secureZero(u8, b.list.items);
            b.deinit();
        }
        try self.authHeader(&b, "password");
        try b.boolean(false);
        try b.str(pw);
        try self.sendPacket(b.list.items);
        return self.authReply();
    }

    /// RFC 4256: every prompt answered with the password, a prompt-less round
    /// answered with nothing.
    fn tryKeyboard(self: *Session, pw: []const u8) !bool {
        var b = Buf.init(self.gpa);
        defer b.deinit();
        try self.authHeader(&b, "keyboard-interactive");
        try b.str("");
        try b.str("");
        try self.sendPacket(b.list.items);
        var rounds: usize = 0;
        while (rounds < 8) : (rounds += 1) {
            const p = try self.next();
            switch (p[0]) {
                msg.userauth_success => return true,
                msg.userauth_failure => return self.authRefused(p),
                msg.userauth_info_request => {
                    var c = Cursor{ .p = p[1..] };
                    _ = try c.prefixed(u32);
                    _ = try c.prefixed(u32);
                    _ = try c.prefixed(u32);
                    const n = try c.int(u32);
                    if (n > 16) return error.SshProtocol;
                    var r = Buf.init(self.gpa);
                    defer {
                        crypto.secureZero(u8, r.list.items);
                        r.deinit();
                    }
                    try r.byte(msg.userauth_info_response);
                    try r.u32be(n);
                    for (0..n) |_| try r.str(pw);
                    try self.sendPacket(r.list.items);
                },
                else => return error.SshProtocol,
            }
        }
        return false;
    }

    fn tryKey(self: *Session, path: []const u8) !bool {
        const text = std.fs.cwd().readFileAlloc(self.gpa, path, 1 << 20) catch |e|
            return self.fail(error.SshKeyUnsupported, "cannot read key_file {s} ({s})", .{ path, @errorName(e) });
        defer {
            crypto.secureZero(u8, text);
            self.gpa.free(text);
        }
        var key = parsePrivateKey(self.gpa, text, self.cfg.key_passphrase) catch |e| switch (e) {
            error.SshKeyPassphrase => return self.fail(error.SshKeyPassphrase, "key_file {s} is protected by a passphrase; give key_passphrase (or the right one)", .{path}),
            error.SshKeyUnsupported => return self.fail(error.SshKeyUnsupported, "key_file {s} is not an OpenSSH Ed25519 key; use one (ssh-keygen -t ed25519) or a password", .{path}),
            else => return e,
        };
        defer crypto.secureZero(u8, &key.secret);

        var pubblob = Buf.init(self.gpa);
        defer pubblob.deinit();
        try pubblob.str("ssh-ed25519");
        try pubblob.str(&key.public);

        var signed = Buf.init(self.gpa);
        defer signed.deinit();
        try signed.str(&self.session_id);
        try self.authHeader(&signed, "publickey");
        try signed.boolean(true);
        try signed.str("ssh-ed25519");
        try signed.str(pubblob.list.items);
        const kp = Ed25519.KeyPair.fromSecretKey(Ed25519.SecretKey.fromBytes(key.secret) catch return error.SshKeyUnsupported) catch return error.SshKeyUnsupported;
        const s = kp.sign(signed.list.items, null) catch return error.SshKeyUnsupported;

        var b = Buf.init(self.gpa);
        defer b.deinit();
        try self.authHeader(&b, "publickey");
        try b.boolean(true);
        try b.str("ssh-ed25519");
        try b.str(pubblob.list.items);
        var sigblob = Buf.init(self.gpa);
        defer sigblob.deinit();
        try sigblob.str("ssh-ed25519");
        try sigblob.str(&s.toBytes());
        try b.str(sigblob.list.items);
        try self.sendPacket(b.list.items);
        return self.authReply();
    }

    pub fn openSubsystem(self: *Session, name: []const u8) !void {
        var b = Buf.init(self.gpa);
        defer b.deinit();
        try b.byte(msg.channel_open);
        try b.str("session");
        try b.u32be(self.chan_local);
        try b.u32be(local_window_size);
        try b.u32be(local_max_packet);
        try self.sendPacket(b.list.items);
        while (true) {
            const p = try self.next();
            var c = Cursor{ .p = p[1..] };
            switch (p[0]) {
                msg.channel_open_confirmation => {
                    _ = try c.int(u32);
                    self.chan_remote = try c.int(u32);
                    self.remote_window = try c.int(u32);
                    self.remote_max_packet = try c.int(u32);
                    if (self.remote_max_packet <= 64) return self.fail(error.SshProtocol, "the server's channel takes packets of at most {d} bytes, too small to carry data", .{self.remote_max_packet});
                    self.local_window = local_window_size;
                    self.chan_open = true;
                    break;
                },
                msg.channel_open_failure => return self.fail(error.SshChannelRefused, "the server refused a session channel", .{}),
                else => return error.SshProtocol,
            }
        }
        b.list.clearRetainingCapacity();
        try b.byte(msg.channel_request);
        try b.u32be(self.chan_remote);
        try b.str("subsystem");
        try b.boolean(true);
        try b.str(name);
        try self.sendPacket(b.list.items);
        while (true) {
            const p = try self.next();
            switch (p[0]) {
                msg.channel_success => return,
                msg.channel_failure => return self.fail(error.SshChannelRefused, "the server has no {s} subsystem", .{name}),
                msg.channel_window_adjust => try self.onWindow(p),
                else => return error.SshProtocol,
            }
        }
    }

    fn onWindow(self: *Session, p: []const u8) !void {
        var c = Cursor{ .p = p[1..] };
        _ = try c.int(u32);
        self.remote_window += try c.int(u32);
    }

    /// Send `data` on the channel, cut to the peer's packet size and waiting on its window.
    pub fn send(self: *Session, data: []const u8) !void {
        var rest = data;
        var b = Buf.init(self.gpa);
        defer b.deinit();
        while (rest.len > 0) {
            while (self.remote_window == 0) {
                const p = try self.next();
                switch (p[0]) {
                    msg.channel_window_adjust => try self.onWindow(p),
                    msg.channel_eof, msg.channel_close => return self.fail(error.SshDisconnected, "the server closed the channel", .{}),
                    msg.channel_data => try self.stash(p),
                    else => {},
                }
            }
            const n: usize = @intCast(@min(@as(u64, rest.len), @min(self.remote_window, self.remote_max_packet - 64)));
            b.list.clearRetainingCapacity();
            try b.byte(msg.channel_data);
            try b.u32be(self.chan_remote);
            try b.str(rest[0..n]);
            try self.sendPacket(b.list.items);
            self.remote_window -= n;
            rest = rest[n..];
        }
    }

    /// Holds data that arrives while `send` waits. Its window is granted back only
    /// when `recv` hands it on, so what is held never exceeds one window.
    fn stash(self: *Session, p: []const u8) !void {
        var c = Cursor{ .p = p[1..] };
        _ = try c.int(u32);
        const d = try c.prefixed(u32);
        try self.arrived(d.len);
        try self.held.appendSlice(d);
    }

    pub fn recv(self: *Session, out: *std.array_list.Managed(u8)) !void {
        if (self.held.items.len > 0) {
            try out.appendSlice(self.held.items);
            self.held.clearRetainingCapacity();
            return self.regrant();
        }
        while (true) {
            const p = try self.next();
            var c = Cursor{ .p = p[1..] };
            switch (p[0]) {
                msg.channel_data => {
                    _ = try c.int(u32);
                    const d = try c.prefixed(u32);
                    try self.arrived(d.len);
                    try out.appendSlice(d);
                    try self.regrant();
                    if (d.len > 0) return;
                },
                msg.channel_extended_data => {
                    _ = try c.int(u32);
                    _ = try c.int(u32);
                    try self.arrived((try c.prefixed(u32)).len);
                    try self.regrant();
                },
                msg.channel_window_adjust => try self.onWindow(p),
                msg.channel_eof, msg.channel_close => {
                    self.eof = true;
                    return self.fail(error.SshDisconnected, "the server closed the channel", .{});
                },
                msg.channel_request => {
                    _ = try c.int(u32);
                    _ = try c.prefixed(u32);
                    if ((try c.int(u8)) != 0) {
                        var b = Buf.init(self.gpa);
                        defer b.deinit();
                        try b.byte(msg.channel_failure);
                        try b.u32be(self.chan_remote);
                        try self.sendPacket(b.list.items);
                    }
                },
                else => {},
            }
        }
    }

    /// Charges `n` received bytes to the window; a server sending past it breaks the protocol.
    fn arrived(self: *Session, n: usize) !void {
        if (n > self.local_window) return self.fail(error.SshProtocol, "the server sent past the channel window", .{});
        self.local_window -= n;
    }

    /// Give back window once half of it is used.
    fn regrant(self: *Session) !void {
        if (self.local_window < local_window_size / 2) {
            const add: u32 = @intCast(local_window_size - self.local_window);
            var b = Buf.init(self.gpa);
            defer b.deinit();
            try b.byte(msg.channel_window_adjust);
            try b.u32be(self.chan_remote);
            try b.u32be(add);
            try self.sendPacket(b.list.items);
            self.local_window += add;
        }
    }
};

const max_packet = 256 * 1024;

fn checkLen(n: u32) !void {
    if (n < 5 or n > max_packet) return error.SshProtocol;
}

fn macEq(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    var d: u8 = 0;
    for (a, b) |x, y| d |= x ^ y;
    return d == 0;
}

/// `ssh-rsa` for an `rsa-sha2-*` signature algorithm; the key type otherwise.
fn keyTypeOfAlg(alg: []const u8) []const u8 {
    if (std.mem.startsWith(u8, alg, "rsa-sha2-")) return "ssh-rsa";
    return alg;
}

/// `SHA256:` and the unpadded base64 of the key blob's SHA-256, as OpenSSH prints it.
pub fn fingerprint(blob: []const u8, out: *[64]u8) []const u8 {
    var h: [32]u8 = undefined;
    Sha256.hash(blob, &h, .{});
    @memcpy(out[0..7], "SHA256:");
    const enc = std.base64.standard_no_pad.Encoder;
    return out[0 .. 7 + enc.encode(out[7..], &h).len];
}

fn keyLineMatches(gpa: std.mem.Allocator, line: []const u8, blob: []const u8) bool {
    var it = std.mem.tokenizeAny(u8, line, " \t");
    _ = it.next() orelse return false;
    const b64 = it.next() orelse return false;
    const dec = std.base64.standard.Decoder;
    const n = dec.calcSizeForSlice(b64) catch return false;
    const buf = gpa.alloc(u8, n) catch return false;
    defer gpa.free(buf);
    dec.decode(buf, b64) catch return false;
    return std.mem.eql(u8, buf, blob);
}

const Verdict = enum { ok, unknown, changed, revoked };

const PinTry = struct {
    types: [host_key_algs.len][]const u8 = undefined,
    n: usize = 0,
    buf: [512]u8 = undefined,
    len: usize = 0,

    fn tried(self: *const PinTry, alg: []const u8) bool {
        for (self.types[0..self.n]) |t| if (std.mem.eql(u8, t, keyTypeOfAlg(alg))) return true;
        return false;
    }

    fn note(self: *PinTry, key_type: []const u8, fp: []const u8) void {
        if (self.n == self.types.len) return;
        self.types[self.n] = keyTypeOfAlg(key_type);
        self.n += 1;
        const add = std.fmt.bufPrint(self.buf[self.len..], "{s}{s} {s}", .{ if (self.len > 0) ", " else "", key_type, fp }) catch return;
        self.len += add.len;
    }

    fn seen(self: *const PinTry) []const u8 {
        return self.buf[0..self.len];
    }
};

const host_key_algs = [_][]const u8{ "ssh-ed25519", "ecdsa-sha2-nistp256", "rsa-sha2-512", "rsa-sha2-256" };

fn knownKeyTypes(text: []const u8, host: []const u8, port: u16, known: *[host_key_algs.len]bool) void {
    var name_buf: [300]u8 = undefined;
    const name = if (port == 22) host else (std.fmt.bufPrint(&name_buf, "[{s}]:{d}", .{ host, port }) catch return);
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trim(u8, raw, " \t\r");
        if (line.len == 0 or line[0] == '#' or line[0] == '@') continue;
        var it = std.mem.tokenizeAny(u8, line, " \t");
        const hosts = it.next() orelse continue;
        const ktype = it.next() orelse continue;
        if (!hostsMatch(hosts, name)) continue;
        for (host_key_algs, 0..) |a, i| if (std.mem.eql(u8, keyTypeOfAlg(a), ktype)) {
            known[i] = true;
        };
    }
}

/// What `known_hosts` says of `blob` for `host`:`port`: `[host]:port`, wildcards,
/// negations and hashed `|1|salt|hash` names are matched; `@revoked` refuses the key,
/// `@cert-authority` is skipped, and only entries of the negotiated key type count.
pub fn knownHostsVerdict(gpa: std.mem.Allocator, text: []const u8, host: []const u8, port: u16, key_type: []const u8, blob: []const u8) !Verdict {
    var name_buf: [300]u8 = undefined;
    const name = if (port == 22) host else (std.fmt.bufPrint(&name_buf, "[{s}]:{d}", .{ host, port }) catch return .unknown);
    var seen_type = false;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |raw| {
        const line = std.mem.trim(u8, raw, " \t\r");
        if (line.len == 0 or line[0] == '#') continue;
        var it = std.mem.tokenizeAny(u8, line, " \t");
        var first = it.next() orelse continue;
        var marker: enum { none, revoked, ca } = .none;
        if (first[0] == '@') {
            marker = if (std.mem.eql(u8, first, "@revoked")) .revoked else .ca;
            first = it.next() orelse continue;
        }
        if (marker == .ca) continue;
        const ktype = it.next() orelse continue;
        const b64 = it.next() orelse continue;
        if (!hostsMatch(first, name)) continue;
        const dec = std.base64.standard.Decoder;
        const n = dec.calcSizeForSlice(b64) catch continue;
        const kb = try gpa.alloc(u8, n);
        defer gpa.free(kb);
        dec.decode(kb, b64) catch continue;
        const same = std.mem.eql(u8, kb, blob);
        if (marker == .revoked) {
            if (same) return .revoked;
            continue;
        }
        if (!std.mem.eql(u8, ktype, key_type)) continue;
        if (same) return .ok;
        seen_type = true;
    }
    return if (seen_type) .changed else .unknown;
}

fn hostsMatch(field: []const u8, name: []const u8) bool {
    if (std.mem.startsWith(u8, field, "|1|")) return hashedMatch(field, name);
    var matched = false;
    var it = std.mem.splitScalar(u8, field, ',');
    while (it.next()) |pat| {
        if (pat.len > 0 and pat[0] == '!') {
            if (glob(pat[1..], name)) return false;
        } else if (glob(pat, name)) matched = true;
    }
    return matched;
}

fn hashedMatch(field: []const u8, name: []const u8) bool {
    var it = std.mem.splitScalar(u8, field[3..], '|');
    const salt64 = it.next() orelse return false;
    const hash64 = it.next() orelse return false;
    const dec = std.base64.standard.Decoder;
    var salt: [64]u8 = undefined;
    var want: [64]u8 = undefined;
    const sl = dec.calcSizeForSlice(salt64) catch return false;
    const hl = dec.calcSizeForSlice(hash64) catch return false;
    if (sl > 64 or hl != HmacSha1.mac_length) return false;
    dec.decode(salt[0..sl], salt64) catch return false;
    dec.decode(want[0..hl], hash64) catch return false;
    var got: [HmacSha1.mac_length]u8 = undefined;
    HmacSha1.create(&got, name, salt[0..sl]);
    return std.mem.eql(u8, &got, want[0..hl]);
}

fn glob(pat: []const u8, s: []const u8) bool {
    if (pat.len == 0) return s.len == 0;
    if (pat[0] == '*') {
        var i: usize = 0;
        while (i <= s.len) : (i += 1) if (glob(pat[1..], s[i..])) return true;
        return false;
    }
    if (s.len == 0) return false;
    if (pat[0] != '?' and std.ascii.toLower(pat[0]) != std.ascii.toLower(s[0])) return false;
    return glob(pat[1..], s[1..]);
}

fn verifySignature(self: *Session, blob: []const u8, alg: []const u8, sig: []const u8, h: *const [32]u8) !void {
    var kc = Cursor{ .p = blob };
    const ktype = try kc.prefixed(u32);
    var sc = Cursor{ .p = sig };
    const salg = try sc.prefixed(u32);
    const sbytes = try sc.prefixed(u32);
    if (!std.mem.eql(u8, salg, alg)) return self.fail(error.SshBadHostSignature, "the server signed with {s}, not the agreed {s}", .{ salg, alg });
    const bad = error.SshBadHostSignature;
    if (std.mem.eql(u8, ktype, "ssh-ed25519")) {
        const pk = try kc.prefixed(u32);
        if (pk.len != 32 or sbytes.len != 64) return bad;
        const pub_key = Ed25519.PublicKey.fromBytes(pk[0..32].*) catch return bad;
        const s = Ed25519.Signature.fromBytes(sbytes[0..64].*);
        s.verify(h, pub_key) catch return self.fail(bad, "the server's Ed25519 signature does not verify", .{});
        return;
    }
    if (std.mem.eql(u8, ktype, "ecdsa-sha2-nistp256")) {
        _ = try kc.prefixed(u32);
        const q = try kc.prefixed(u32);
        const pub_key = EcdsaP256.PublicKey.fromSec1(q) catch return bad;
        var rs = Cursor{ .p = sbytes };
        const r = try rs.prefixed(u32);
        const s = try rs.prefixed(u32);
        var raw: [64]u8 = @splat(0);
        if (!fitInt(r, raw[0..32]) or !fitInt(s, raw[32..64])) return bad;
        const sg = EcdsaP256.Signature.fromBytes(raw);
        sg.verify(h, pub_key) catch return self.fail(bad, "the server's ECDSA signature does not verify", .{});
        return;
    }
    if (std.mem.eql(u8, ktype, "ssh-rsa")) {
        const e = try kc.prefixed(u32);
        const n = try kc.prefixed(u32);
        var nb = n;
        while (nb.len > 0 and nb[0] == 0) nb = nb[1..];
        const pk = rsa.PublicKey.fromBytes(e, nb) catch return bad;
        const ok = switch (nb.len) {
            inline 128, 256, 384, 512 => |ml| blk: {
                if (sbytes.len != ml) break :blk false;
                if (std.mem.eql(u8, alg, "rsa-sha2-512")) {
                    rsa.PKCS1v1_5Signature.verify(ml, sbytes[0..ml].*, h, pk, Sha512) catch break :blk false;
                } else {
                    rsa.PKCS1v1_5Signature.verify(ml, sbytes[0..ml].*, h, pk, Sha256) catch break :blk false;
                }
                break :blk true;
            },
            else => return self.fail(bad, "an RSA host key of {d} bits is not supported", .{nb.len * 8}),
        };
        if (!ok) return self.fail(bad, "the server's RSA signature does not verify", .{});
        return;
    }
    return self.fail(bad, "host key type {s} is not supported", .{ktype});
}

fn fitInt(m: []const u8, out: []u8) bool {
    var b = m;
    while (b.len > 0 and b[0] == 0) b = b[1..];
    if (b.len > out.len) return false;
    @memcpy(out[out.len - b.len ..], b);
    return true;
}

const PrivateKey = struct { public: [32]u8, secret: [64]u8 };

/// An `openssh-key-v1` Ed25519 private key (OpenSSH PROTOCOL.key), plain or
/// encrypted with aes256-ctr under bcrypt-pbkdf as `ssh-keygen` writes it.
fn parsePrivateKey(gpa: std.mem.Allocator, text: []const u8, passphrase: ?[]const u8) !PrivateKey {
    const begin = "-----BEGIN OPENSSH PRIVATE KEY-----";
    const end = "-----END OPENSSH PRIVATE KEY-----";
    const b = std.mem.indexOf(u8, text, begin) orelse return error.SshKeyUnsupported;
    const e = std.mem.indexOfPos(u8, text, b, end) orelse return error.SshKeyUnsupported;
    var b64 = std.array_list.Managed(u8).init(gpa);
    defer b64.deinit();
    for (text[b + begin.len .. e]) |c| if (!std.ascii.isWhitespace(c)) try b64.append(c);
    const dec = std.base64.standard.Decoder;
    const raw = try gpa.alloc(u8, dec.calcSizeForSlice(b64.items) catch return error.SshKeyUnsupported);
    defer {
        crypto.secureZero(u8, raw);
        gpa.free(raw);
    }
    dec.decode(raw, b64.items) catch return error.SshKeyUnsupported;
    const magic = "openssh-key-v1\x00";
    if (!std.mem.startsWith(u8, raw, magic)) return error.SshKeyUnsupported;
    var c = Cursor{ .p = raw[magic.len..] };
    const cipher = try c.prefixed(u32);
    const kdf = try c.prefixed(u32);
    const kdf_opts = try c.prefixed(u32);
    if (try c.int(u32) != 1) return error.SshKeyUnsupported;
    _ = try c.prefixed(u32);
    const sec_in = try c.prefixed(u32);
    const sec = try gpa.dupe(u8, sec_in);
    defer {
        crypto.secureZero(u8, sec);
        gpa.free(sec);
    }
    if (!std.mem.eql(u8, cipher, "none")) {
        if (!std.mem.eql(u8, cipher, "aes256-ctr") or !std.mem.eql(u8, kdf, "bcrypt")) return error.SshKeyUnsupported;
        const pass = passphrase orelse return error.SshKeyPassphrase;
        var oc = Cursor{ .p = kdf_opts };
        const salt = try oc.prefixed(u32);
        const rounds = try oc.int(u32);
        var km: [48]u8 = undefined;
        defer crypto.secureZero(u8, &km);
        crypto.pwhash.bcrypt.opensshKdf(pass, salt, &km, rounds) catch return error.SshKeyUnsupported;
        var iv: [16]u8 = km[32..48].*;
        ctrRun(crypto.core.aes.Aes256, km[0..32].*, &iv, sec);
    }
    var pc = Cursor{ .p = sec };
    const c1 = try pc.int(u32);
    const c2 = try pc.int(u32);
    if (c1 != c2) return error.SshKeyPassphrase;
    const ktype = try pc.prefixed(u32);
    if (!std.mem.eql(u8, ktype, "ssh-ed25519")) return error.SshKeyUnsupported;
    const pk = try pc.prefixed(u32);
    const sk = try pc.prefixed(u32);
    if (pk.len != 32 or sk.len != 64) return error.SshKeyUnsupported;
    return .{ .public = pk[0..32].*, .secret = sk[0..64].* };
}

/// A decrypted packet's payload: the bytes between its padding-length byte and
/// that many padding bytes; a length the packet cannot hold is refused.
fn payloadOf(pkt: []u8) error{SshProtocol}![]u8 {
    if (pkt.len < 1) return error.SshProtocol;
    const padn: usize = pkt[0];
    if (padn + 1 > pkt.len) return error.SshProtocol;
    return pkt[1 .. pkt.len - padn];
}

test "a packet's padding length is checked against the packet, all 255 values included" {
    var big = [_]u8{ 255, 1, 2, 3 };
    try std.testing.expectError(error.SshProtocol, payloadOf(&big));
    var none = [_]u8{};
    try std.testing.expectError(error.SshProtocol, payloadOf(&none));
    var ok = [_]u8{ 2, 'h', 'i', 0, 0 };
    try std.testing.expectEqualStrings("hi", try payloadOf(&ok));
}

test "aes-ctr matches SP 800-38A F.5.1 across split calls, in place" {
    const key = [_]u8{ 0x2b, 0x7e, 0x15, 0x16, 0x28, 0xae, 0xd2, 0xa6, 0xab, 0xf7, 0x15, 0x88, 0x09, 0xcf, 0x4f, 0x3c };
    const pt = [_]u8{
        0x6b, 0xc1, 0xbe, 0xe2, 0x2e, 0x40, 0x9f, 0x96, 0xe9, 0x3d, 0x7e, 0x11, 0x73, 0x93, 0x17, 0x2a,
        0xae, 0x2d, 0x8a, 0x57, 0x1e, 0x03, 0xac, 0x9c, 0x9e, 0xb7, 0x6f, 0xac, 0x45, 0xaf, 0x8e, 0x51,
        0x30, 0xc8, 0x1c, 0x46, 0xa3, 0x5c, 0xe4, 0x11, 0xe5, 0xfb, 0xc1, 0x19, 0x1a, 0x0a, 0x52, 0xef,
        0xf6, 0x9f, 0x24, 0x45, 0xdf, 0x4f, 0x9b, 0x17, 0xad, 0x2b, 0x41, 0x7b, 0xe6, 0x6c, 0x37, 0x10,
    };
    const ct = [_]u8{
        0x87, 0x4d, 0x61, 0x91, 0xb6, 0x20, 0xe3, 0x26, 0x1b, 0xef, 0x68, 0x64, 0x99, 0x0d, 0xb6, 0xce,
        0x98, 0x06, 0xf6, 0x6b, 0x79, 0x70, 0xfd, 0xff, 0x86, 0x17, 0x18, 0x7b, 0xb9, 0xff, 0xfd, 0xff,
        0x5a, 0xe4, 0xdf, 0x3e, 0xdb, 0xd5, 0xd3, 0x5e, 0x5b, 0x4f, 0x09, 0x02, 0x0d, 0xb0, 0x3e, 0xab,
        0x1e, 0x03, 0x1d, 0xda, 0x2f, 0xbe, 0x03, 0xd1, 0x79, 0x21, 0x70, 0xa0, 0xf3, 0x00, 0x9c, 0xee,
    };
    const iv0 = [_]u8{ 0xf0, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5, 0xf6, 0xf7, 0xf8, 0xf9, 0xfa, 0xfb, 0xfc, 0xfd, 0xfe, 0xff };
    for ([_]usize{ 0, 16, 32, 64 }) |cut| {
        var buf = pt;
        var iv = iv0;
        ctrRun(crypto.core.aes.Aes128, key, &iv, buf[0..cut]);
        ctrRun(crypto.core.aes.Aes128, key, &iv, buf[cut..]);
        try std.testing.expectEqualSlices(u8, &ct, &buf);
        try std.testing.expectEqual(std.mem.readInt(u128, &iv0, .big) +% 4, std.mem.readInt(u128, &iv, .big));
    }
    var short = pt[0..20].*;
    var iv = iv0;
    ctrRun(crypto.core.aes.Aes128, key, &iv, &short);
    try std.testing.expectEqualSlices(u8, ct[0..20], &short);
    try std.testing.expectEqual(std.mem.readInt(u128, &iv0, .big) +% 2, std.mem.readInt(u128, &iv, .big));
}

test "aes-ctr over packets past the parallel width matches a block-at-a-time keystream" {
    const Ref = struct {
        fn run(key: [32]u8, ctr: *[16]u8, buf: []u8) void {
            const ctx = crypto.core.aes.Aes256.initEnc(key);
            var i: usize = 0;
            while (i < buf.len) : (i += 16) {
                var ks: [16]u8 = undefined;
                ctx.encrypt(&ks, ctr);
                const n = @min(16, buf.len - i);
                for (buf[i..][0..n], ks[0..n]) |*b, k| b.* ^= k;
                std.mem.writeInt(u128, ctr, std.mem.readInt(u128, ctr, .big) +% 1, .big);
            }
        }
    };
    var data: [1000]u8 = undefined;
    for (&data, 0..) |*b, i| b.* = @truncate(i *% 7);
    const key = [_]u8{0x42} ** 32;
    const iv0 = [_]u8{0xff} ** 12 ++ [_]u8{ 0xff, 0xff, 0xff, 0xfd };
    for ([_]usize{ 0, 37, 512, 999 }) |cut| {
        var want = data;
        var wiv = iv0;
        Ref.run(key, &wiv, want[0..cut]);
        Ref.run(key, &wiv, want[cut..]);
        var got = data;
        var iv = iv0;
        ctrRun(crypto.core.aes.Aes256, key, &iv, got[0..cut]);
        ctrRun(crypto.core.aes.Aes256, key, &iv, got[cut..]);
        try std.testing.expectEqualSlices(u8, &want, &got);
        try std.testing.expectEqualSlices(u8, &wiv, &iv);
    }
}

test "wire: mpint sign byte, name-list choice" {
    var b = Buf.init(std.testing.allocator);
    defer b.deinit();
    try b.mpint(&.{ 0x00, 0x00, 0x80, 0x01 });
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 3, 0, 0x80, 0x01 }, b.list.items);
    b.list.clearRetainingCapacity();
    try b.mpint(&.{ 0x00, 0x7f });
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 1, 0x7f }, b.list.items);
    try std.testing.expectEqualStrings("b", pick(&.{ "a", "b", "c" }, "c,b").?);
    try std.testing.expect(pick(&.{"a"}, "b,c") == null);
}

test "known_hosts: plain, bracketed port, lists, wildcards, hashed, revoked, changed" {
    const a = std.testing.allocator;
    const blob = "KEYBLOB";
    const other = "OTHERKEY";
    const enc = std.base64.standard.Encoder;
    var kb: [32]u8 = undefined;
    var ob: [32]u8 = undefined;
    const k64 = enc.encode(&kb, blob);
    const o64 = enc.encode(&ob, other);
    var buf: [1024]u8 = undefined;
    const text = try std.fmt.bufPrint(&buf, "# comment\nsftp.example.com,10.0.0.5 ssh-ed25519 {s}\n[files.example.com]:2222 ssh-ed25519 {s}\n*.bank.example ssh-ed25519 {s}\n@revoked bad.example ssh-ed25519 {s}\nold.example ssh-ed25519 {s}\n", .{ k64, k64, k64, k64, o64 });
    try std.testing.expectEqual(Verdict.ok, try knownHostsVerdict(a, text, "10.0.0.5", 22, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.ok, try knownHostsVerdict(a, text, "files.example.com", 2222, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.unknown, try knownHostsVerdict(a, text, "files.example.com", 22, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.ok, try knownHostsVerdict(a, text, "SFTP.Bank.Example", 22, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.revoked, try knownHostsVerdict(a, text, "bad.example", 22, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.changed, try knownHostsVerdict(a, text, "old.example", 22, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.unknown, try knownHostsVerdict(a, text, "old.example", 22, "ssh-rsa", blob));

    const salt = "0123456789abcdef0123";
    var mac: [20]u8 = undefined;
    HmacSha1.create(&mac, "hidden.example", salt);
    var s64: [32]u8 = undefined;
    var m64: [32]u8 = undefined;
    const ht = try std.fmt.bufPrint(&buf, "|1|{s}|{s} ssh-ed25519 {s}\n", .{ enc.encode(&s64, salt), enc.encode(&m64, &mac), k64 });
    try std.testing.expectEqual(Verdict.ok, try knownHostsVerdict(a, ht, "hidden.example", 22, "ssh-ed25519", blob));
    try std.testing.expectEqual(Verdict.unknown, try knownHostsVerdict(a, ht, "other.example", 22, "ssh-ed25519", blob));
}

test "known_hosts: key types on file for the server lead the offer" {
    const text = "[h.example]:2222 ecdsa-sha2-nistp256 AAAA\n@revoked [h.example]:2222 ssh-ed25519 AAAA\nother ssh-rsa AAAA\n";
    var known = [_]bool{false} ** host_key_algs.len;
    knownKeyTypes(text, "h.example", 2222, &known);
    try std.testing.expectEqualSlices(bool, &.{ false, true, false, false }, &known);
    known = @splat(false);
    knownKeyTypes(text, "other", 22, &known);
    try std.testing.expectEqualSlices(bool, &.{ false, false, true, true }, &known);
}

test "fingerprint as OpenSSH prints it" {
    var out: [64]u8 = undefined;
    const fp = fingerprint("", &out);
    try std.testing.expectEqualStrings("SHA256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU", fp);
}

/// A session with no connection behind it, for tests of its own state.
fn testSession(a: std.mem.Allocator, cfg: Config) !*Session {
    const s = try a.create(Session);
    s.* = .{
        .gpa = a,
        .stream = undefined,
        .sr = undefined,
        .sw = undefined,
        .cfg = cfg,
        .packet = .init(a),
        .out = .init(a),
        .why = .init(a),
        .held = .init(a),
    };
    return s;
}

fn freeTestSession(a: std.mem.Allocator, s: *Session) void {
    if (s.server_version.len > 0) a.free(s.server_version);
    s.packet.deinit();
    s.out.deinit();
    s.why.deinit();
    s.held.deinit();
    a.destroy(s);
}

test "channel data held during a send is bounded by the window" {
    const a = std.testing.allocator;
    const s = try testSession(a, .{ .host = "h", .user = "u" });
    defer freeTestSession(a, s);
    s.local_window = Session.local_window_size;
    var b = Buf.init(a);
    defer b.deinit();
    try b.byte(msg.channel_data);
    try b.u32be(0);
    try b.str(&([_]u8{'x'} ** (32 * 1024)));
    var err: ?anyerror = null;
    for (0..1000) |_| s.stash(b.list.items) catch |e| {
        err = e;
        break;
    };
    try std.testing.expectEqual(@as(?anyerror, error.SshProtocol), err);
    try std.testing.expectEqual(@as(usize, Session.local_window_size), s.held.items.len);
}

test "a rekey holds the host key to a fingerprint pin with no other key type left to try" {
    const a = std.testing.allocator;
    var fp_buf: [64]u8 = undefined;
    const s = try testSession(a, .{ .host = "h", .user = "u", .host_key = fingerprint("KEYBLOB", &fp_buf) });
    defer freeTestSession(a, s);
    s.hk_more = true;
    try s.checkHostKey("KEYBLOB", "ssh-ed25519");
    try std.testing.expectError(error.SshHostKeyChanged, s.checkHostKey("OTHERKEY", "ssh-ed25519"));
}

test "live: log in and open sftp (BASALT_SSH_TEST_PORT)" {
    const port_s = std.posix.getenv("BASALT_SSH_TEST_PORT") orelse return error.SkipZigTest;
    const dir = std.posix.getenv("BASALT_SSH_TEST_DIR") orelse return error.SkipZigTest;
    const a = std.testing.allocator;
    const kh = try msgfmt.allocPrint(a, "{s}/known_hosts", .{dir});
    defer a.free(kh);
    const key = try msgfmt.allocPrint(a, "{s}/id_ed25519", .{dir});
    defer a.free(key);
    const port = try std.fmt.parseInt(u16, port_s, 10);
    for ([_]Config{
        .{ .host = "127.0.0.1", .port = port, .user = "basalt", .password = "pw", .known_hosts = kh },
        .{ .host = "127.0.0.1", .port = port, .user = "basalt", .key_file = key, .known_hosts = kh },
    }) |cfg| {
        const s = Session.connect(a, cfg) catch |e| {
            std.debug.print("connect failed: {s}\n", .{@errorName(e)});
            return e;
        };
        defer s.close();
        try std.testing.expect(s.pin_try == null);
        try s.openSubsystem("sftp");
        std.debug.print("ok: tx {s}/{s} strict={}\n", .{ s.tx.cipher.name(), s.tx.mac.name(), s.strict });
    }
    try std.testing.expectError(error.SshHostKeyUnknown, Session.connect(a, .{ .host = "127.0.0.1", .port = port, .user = "basalt", .password = "pw", .known_hosts = "/dev/null" }));
    try std.testing.expectError(error.SshHostKeyChanged, Session.connect(a, .{ .host = "127.0.0.1", .port = port, .user = "basalt", .password = "pw", .host_key = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" }));
    const pin = std.posix.getenv("BASALT_SSH_TEST_PIN") orelse return;
    const s = try Session.connect(a, .{ .host = "127.0.0.1", .port = port, .user = "basalt", .password = "pw", .host_key = pin });
    s.close();
}

test "a session's config is its own copy, so a pooled session outlives the URL it came from" {
    var url = "sftp://bob@files.example:2222/x".*;
    var cfg = Config{ .host = url[11..24], .user = url[7..10], .port = 2222, .known_hosts = "/tmp/kh" };
    const text = try Session.ownConfig(std.testing.allocator, &cfg);
    defer std.testing.allocator.free(text);
    @memset(&url, 'x');
    try std.testing.expectEqualStrings("files.example", cfg.host);
    try std.testing.expectEqualStrings("bob", cfg.user);
    try std.testing.expectEqualStrings("/tmp/kh", cfg.known_hosts.?);
    try std.testing.expect(cfg.password == null);
}

/// A writer's drain that keeps nothing, for a test session's sends.
fn discardDrain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
    w.end = 0;
    var n: usize = 0;
    for (data[0 .. data.len - 1]) |d| n += d.len;
    return n + data[data.len - 1].len * splat;
}

/// A test session that reads `input` as the server's bytes and discards what it sends.
fn wireTestSession(a: std.mem.Allocator, cfg: Config, input: []const u8) !*Session {
    const s = try testSession(a, cfg);
    s.sr.interface().* = .fixed(input);
    s.sw.interface = .{ .vtable = &.{ .drain = discardDrain }, .buffer = &s.wbuf };
    return s;
}

fn wireU32(v: u32) [4]u8 {
    var b: [4]u8 = undefined;
    std.mem.writeInt(u32, &b, v, .big);
    return b;
}

/// An SSH `string`.
fn wireStr(comptime s: []const u8) [4 + s.len]u8 {
    return wireU32(s.len) ++ s[0..s.len].*;
}

/// `payload` framed as an unencrypted packet with four bytes of padding.
fn wirePacket(comptime payload: []const u8) [4 + 1 + payload.len + 4]u8 {
    return wireU32(1 + payload.len + 4) ++ [1]u8{4} ++ payload[0..payload.len].* ++ [1]u8{0} ** 4;
}

fn wireKexinit(comptime kex_algs: []const u8, comptime hk: []const u8) []const u8 {
    const enc = wireStr("chacha20-poly1305@openssh.com,aes128-gcm@openssh.com,aes128-ctr");
    const mac = wireStr("hmac-sha2-256-etm@openssh.com,hmac-sha2-256");
    return &([1]u8{msg.kexinit} ++ [1]u8{0x5c} ** 16 ++ wireStr(kex_algs) ++ wireStr(hk) ++ enc ++ enc ++ mac ++ mac ++
        wireStr("none") ++ wireStr("none") ++ wireStr("") ++ wireStr("") ++ [1]u8{0} ++ wireU32(0));
}

const fuzz_p256_point = "\x04\x6b\x17\xd1\xf2\xe1\x2c\x42\x47\xf8\xbc\xe6\xe5\x63\xa4\x40\xf2\x77\x03\x7d\x81\x2d\xeb\x33\xa0\xf4\xa1\x39\x45\xd8\x98\xc2\x96\x4f\xe3\x42\xe2\xfe\x1a\x7f\x9b\x8e\xe7\xeb\x4a\x7c\x0f\x9e\x16\x2b\xce\x33\x57\x6b\x31\x5e\xce\xcb\xb6\x40\x68\x37\xbf\x51\xf5";

/// Host key blobs a fuzz input can pin by its first byte, and a signature in each one's form.
const fuzz_host_keys = [_][]const u8{
    &(wireStr("ssh-ed25519") ++ wireStr(&([1]u8{0x11} ** 32))),
    &(wireStr("ecdsa-sha2-nistp256") ++ wireStr("nistp256") ++ wireStr(fuzz_p256_point)),
    &(wireStr("ssh-rsa") ++ wireStr("\x01\x00\x01") ++ wireStr(&([1]u8{0} ++ [1]u8{0xc5} ** 256))),
};
const fuzz_host_sigs = [_][]const u8{
    &wireStr(&(wireStr("ssh-ed25519") ++ wireStr(&([1]u8{0x22} ** 64)))),
    &wireStr(&(wireStr("ecdsa-sha2-nistp256") ++ wireStr(&(wireStr(&([1]u8{1} ** 32)) ++ wireStr(&([1]u8{2} ** 32)))))),
    &wireStr(&(wireStr("rsa-sha2-256") ++ wireStr(&([1]u8{0x33} ** 256)))),
};
const fuzz_x25519_q = [1]u8{9} ++ [1]u8{0} ** 31;

/// A KEX_ECDH_REPLY under host key `i` with the signature `fuzz_host_sigs[i]` already wrapped.
fn fuzzKexReply(comptime i: usize, comptime q_s: []const u8) []const u8 {
    return &([1]u8{msg.kex_ecdh_reply} ++ wireStr(fuzz_host_keys[i]) ++ wireStr(q_s) ++ fuzz_host_sigs[i][0..fuzz_host_sigs[i].len].*);
}

const fuzzKex_corpus = [_][]const u8{
    &([1]u8{0} ++ "SSH-2.0-OpenSSH_9.6\r\n".* ++ wirePacket(wireKexinit("curve25519-sha256,kex-strict-s-v00@openssh.com", "ssh-ed25519")) ++
        wirePacket(fuzzKexReply(0, &fuzz_x25519_q)) ++ wirePacket(&.{msg.newkeys})),
    &([1]u8{1} ++ "banner\r\nSSH-2.0-x\r\n".* ++ wirePacket(wireKexinit("mlkem768x25519-sha256", "ecdsa-sha2-nistp256")) ++
        wirePacket(fuzzKexReply(1, &([1]u8{0x3c} ** MLKem768.ciphertext_length ++ fuzz_x25519_q))) ++ wirePacket(&.{msg.newkeys})),
    &([1]u8{2} ++ "SSH-1.99-y\n".* ++ wirePacket(&.{ msg.ignore, 0, 0, 0, 0 }) ++ wirePacket(wireKexinit("curve25519-sha256@libssh.org", "rsa-sha2-256")) ++
        wirePacket(fuzzKexReply(2, &fuzz_x25519_q))),
    &([1]u8{0} ++ "SSH-2.0-z\r\n".* ++ wirePacket(&([1]u8{msg.disconnect} ++ wireU32(11) ++ wireStr("bye") ++ wireStr("")))),
};

/// The first byte pins one of `fuzz_host_keys`; the rest is what the server sends
/// from its version line on, through the first key exchange.
fn fuzzKex(_: void, input: []const u8) anyerror!void {
    if (input.len < 1) return;
    const a = std.testing.allocator;
    var fp_buf: [64]u8 = undefined;
    const pin = fingerprint(fuzz_host_keys[input[0] % fuzz_host_keys.len], &fp_buf);
    const s = try wireTestSession(a, .{ .host = "h", .user = "u", .host_key = pin }, input[1..]);
    defer freeTestSession(a, s);
    s.handshake() catch return;
}

test "fuzz: SSH version line and key exchange survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzKex, .{ .corpus = &fuzzKex_corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzKex, &fuzzKex_corpus);
}

const fuzz_dirs = [_]struct { CipherKind, MacKind }{
    .{ .none, .none },     .{ .chacha, .none },   .{ .gcm128, .none },       .{ .gcm256, .none },
    .{ .ctr128, .sha256 }, .{ .ctr256, .sha512 }, .{ .ctr128, .sha256_etm }, .{ .ctr256, .sha512_etm },
};

/// The wire a fuzz input's packets are sealed onto.
var fuzz_wire: [512 * 1024]u8 = undefined;

/// The first byte picks the cipher (bits 0-2) and whether the rest is read as the
/// wire itself (bit 7) or as payloads, each a u16 length and its bytes, sealed as
/// the server would; the second picks the client step that reads them.
fn fuzzPackets(_: void, input: []const u8) anyerror!void {
    if (input.len < 2) return;
    const a = std.testing.allocator;
    const kinds = fuzz_dirs[input[0] & 7];
    const dir = Dir{ .cipher = kinds[0], .mac = kinds[1], .key = @splat(0x4b), .iv = @splat(0x17), .mac_key = @splat(0x6d) };
    var fp_buf: [64]u8 = undefined;
    const cfg: Config = .{ .host = "h", .user = "u", .password = "pw", .host_key = fingerprint(fuzz_host_keys[0], &fp_buf) };
    var wire: []const u8 = input[2..];
    if (input[0] & 0x80 == 0) {
        const srv = try testSession(a, cfg);
        defer freeTestSession(a, srv);
        srv.sw.interface = .fixed(&fuzz_wire);
        srv.tx = dir;
        var rest = input[2..];
        while (rest.len > 0) {
            const n = if (rest.len < 2) rest.len else @min(rest.len - 2, std.mem.readInt(u16, rest[0..2], .big));
            const body = if (rest.len < 2) rest else rest[2..][0..n];
            rest = rest[@min(rest.len, 2 + n)..];
            srv.sendPacket(body) catch break;
        }
        wire = fuzz_wire[0..srv.sw.interface.end];
    }
    const s = try wireTestSession(a, cfg, wire);
    defer freeTestSession(a, s);
    s.rx = dir;
    s.have_session_id = true;
    s.session_id = @splat(0x5e);
    s.local_window = Session.local_window_size;
    var out = std.array_list.Managed(u8).init(a);
    defer out.deinit();
    switch (input[1] % 4) {
        0 => {},
        1 => s.openSubsystem("sftp") catch return,
        2 => s.authenticate() catch return,
        else => {
            s.remote_max_packet = Session.local_max_packet;
            s.send("hello") catch return;
        },
    }
    for (0..64) |_| s.recv(&out) catch return;
}

/// A payload as `fuzzPackets` reads one: its u16 length, then its bytes.
fn fuzzChunk(comptime p: []const u8) [2 + p.len]u8 {
    return [2]u8{ @intCast(p.len >> 8), @intCast(p.len & 0xff) } ++ p[0..p.len].*;
}

const fuzzPackets_corpus = [_][]const u8{
    &([_]u8{ 1, 0 } ++ fuzzChunk(&([1]u8{msg.channel_data} ++ wireU32(0) ++ wireStr("hello"))) ++
        fuzzChunk(&([1]u8{msg.channel_window_adjust} ++ wireU32(0) ++ wireU32(1000))) ++
        fuzzChunk(&([1]u8{msg.channel_request} ++ wireU32(0) ++ wireStr("exit-status") ++ [1]u8{1} ++ wireU32(0))) ++
        fuzzChunk(&([1]u8{msg.channel_extended_data} ++ wireU32(0) ++ wireU32(1) ++ wireStr("err"))) ++
        fuzzChunk(&.{msg.channel_eof})),
    &([_]u8{ 2, 1 } ++ fuzzChunk(&([1]u8{msg.channel_open_confirmation} ++ wireU32(0) ++ wireU32(7) ++ wireU32(1 << 20) ++ wireU32(32768))) ++
        fuzzChunk(&([1]u8{msg.channel_window_adjust} ++ wireU32(7) ++ wireU32(10))) ++ fuzzChunk(&.{msg.channel_success}) ++
        fuzzChunk(&([1]u8{msg.channel_data} ++ wireU32(0) ++ wireStr("\x00\x00\x00\x05\x02\x00\x00\x00\x03")))),
    &([_]u8{ 4, 2 } ++ fuzzChunk(&([1]u8{msg.service_accept} ++ wireStr("ssh-userauth"))) ++
        fuzzChunk(&([1]u8{msg.userauth_failure} ++ wireStr("password,keyboard-interactive") ++ [1]u8{0})) ++
        fuzzChunk(&([1]u8{msg.userauth_info_request} ++ wireStr("") ++ wireStr("") ++ wireStr("") ++ wireU32(1) ++ wireStr("Password: ") ++ [1]u8{0})) ++
        fuzzChunk(&.{msg.userauth_success})),
    &([_]u8{ 6, 3 } ++ fuzzChunk(&([1]u8{msg.userauth_banner} ++ wireStr("hi") ++ wireStr(""))) ++
        fuzzChunk(&([1]u8{msg.channel_data} ++ wireU32(0) ++ wireStr("early"))) ++
        fuzzChunk(&([1]u8{msg.channel_window_adjust} ++ wireU32(0) ++ wireU32(100)))),
    &([_]u8{ 5, 0 } ++ fuzzChunk(wireKexinit("curve25519-sha256", "ssh-ed25519")) ++ fuzzChunk(fuzzKexReply(0, &fuzz_x25519_q)) ++
        fuzzChunk(&.{msg.newkeys}) ++ fuzzChunk(&([1]u8{msg.channel_data} ++ wireU32(0) ++ wireStr("x")))),
    &([_]u8{ 3, 0 } ++ fuzzChunk(&([1]u8{msg.global_request} ++ wireStr("keepalive@openssh.com") ++ [1]u8{1})) ++
        fuzzChunk(&([1]u8{msg.disconnect} ++ wireU32(11) ++ wireStr("bye") ++ wireStr("")))),
    &([_]u8{ 0x80, 0 } ++ wirePacket(&([1]u8{msg.channel_data} ++ wireU32(0) ++ wireStr("raw")))),
    &([_]u8{ 7, 0 } ++ fuzzChunk(&([1]u8{msg.channel_data} ++ wireU32(0) ++ wireStr("etm")))),
};

test "fuzz: SSH packets and connection messages survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzPackets, .{ .corpus = &fuzzPackets_corpus });
    try @import("../testing/fuzzutil.zig").pound(fuzzPackets, &fuzzPackets_corpus);
}
