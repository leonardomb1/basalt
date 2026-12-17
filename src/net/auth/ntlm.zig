//! NTLMv2 message construction, per [MS-NLMP]. Builds the Type 1
//! NEGOTIATE_MESSAGE and, from a server's Type 2 CHALLENGE_MESSAGE, the Type 3
//! AUTHENTICATE_MESSAGE. Pure: no sockets, no clock, no randomness. The timestamp
//! and client challenge are injected by the caller, so every message is a
//! deterministic function of its inputs and is checked against the spec's worked
//! example (section 4.2.4).
//!
//! Deliberately omitted: NTLMv1 and LMv1, key exchange (NTLMSSP_NEGOTIATE_KEY_EXCH)
//! and sealing. Signing is here only as far as SPNEGO's mechListMIC needs it
//! (`Signer`): without key exchange a signature's checksum is not RC4-encrypted
//! (3.4.4.2), so RC4, the other primitive std does not ship, is never needed.
//! NTLMSSP_NEGOTIATE_ALWAYS_SIGN is set because 2.2.2.5 requires it; it only asks
//! that a session key be derived. The spec draws the flag word MSB-first, so bit
//! "A" is the u32's least significant bit.
//!
//! The Type 3 returns the server's target info with MsvAvTargetName added: the
//! service's SPN, so a server that checks it refuses a response relayed to another
//! service. The MIC (3.1.5.1.2), an HMAC-MD5 over all three messages under the
//! exported session key, is added with MsvAvFlags 0x2 when the caller asks and the
//! challenge carries a MsvAvTimestamp (`Mic`). Raw NTLM (SQL Server's TDS) asks.
//! NTLM in SPNEGO (SMB) asks too, but there a MIC obliges a mechListMIC (MS-SPNG
//! 3.1.5.1), so its Type 1 also negotiates signing and the MIC goes only when the
//! challenge grants it. Without a MIC the negotiated flags are not integrity-protected
//! against a downgrade, a server that requires one refuses the login, and the Type 3
//! has the layout of the spec's example (4.2.4.3). No MsvAvChannelBindings: SMB over
//! TCP has no channel to bind, and TDS's binding to its TLS channel is not done.
//!
//! With key exchange off, the NTLMv2 SessionBaseKey (3.3.2) is also the exported
//! session key (3.4.5.1), which SMB2 signs with and derives SMB 3 keys from.
//!
//! MD4 lives here because the NT hash is defined in terms of it and std omits it as
//! a broken primitive; it is not exported and must not be used elsewhere.

const std = @import("std");
const utf16 = @import("../../base/utf16.zig");

pub const Error = error{ NtlmBadMessage, NtlmUnsupported, NtlmDowngrade } || std.mem.Allocator.Error;

pub const Credential = struct {
    domain: []const u8,
    user: []const u8,
    password: []const u8,
    workstation: []const u8 = "",
};

const signature = "NTLMSSP\x00";

const negotiate_unicode: u32 = 0x0000_0001;
const request_target: u32 = 0x0000_0004;
const negotiate_sign: u32 = 0x0000_0010;
const negotiate_ntlm: u32 = 0x0000_0200;
const negotiate_always_sign: u32 = 0x0000_8000;
const negotiate_extended_session_security: u32 = 0x0008_0000;
const negotiate_target_info: u32 = 0x0080_0000;
const negotiate_128: u32 = 0x2000_0000;

const client_flags = negotiate_unicode | request_target | negotiate_ntlm |
    negotiate_always_sign | negotiate_extended_session_security | negotiate_target_info;

/// What SPNEGO adds: signing, for the mechListMIC, and 128-bit keys, which 2.2.2.5
/// grants only beside SIGN or SEAL and a server requiring them refuses a login without
/// (3.2.5.1.1).
const spnego_flags = negotiate_sign | negotiate_128;

/// Whether a login carries a MIC, which needs the challenge's MsvAvTimestamp. `raw`:
/// NTLM on its own (SQL Server's TDS). `spnego`: NTLM inside SPNEGO (SMB), where the
/// MIC obliges a mechListMIC: the Type 1 also asks for signing, and the MIC goes only
/// when the challenge grants it with extended session security, which `Signer` needs.
pub const Mic = enum { none, raw, spnego };

const av_eol: u16 = 0;
const av_flags: u16 = 6;
const av_timestamp: u16 = 7;
const av_target_name: u16 = 9;

/// MsvAvFlags bit 0x2: the AUTHENTICATE_MESSAGE carries a MIC.
const av_flag_mic: u32 = 0x2;

/// Where the AUTHENTICATE_MESSAGE's MIC sits, after its fixed fields and Version.
const mic_at = 72;

/// Type 1 NEGOTIATE_MESSAGE for a login whose Type 3 carries `mic`. Caller owns the
/// returned slice. Carries neither DomainName nor Workstation: 2.2.1.1 wants them
/// OEM-encoded and servers ignore them; the Unicode copies travel in the Type 3.
pub fn negotiate(gpa: std.mem.Allocator, mic: Mic) Error![]u8 {
    const msg = try gpa.alloc(u8, 32);
    @memset(msg, 0);
    @memcpy(msg[0..8], signature);
    std.mem.writeInt(u32, msg[8..12], 1, .little);
    std.mem.writeInt(u32, msg[12..16], if (mic == .spnego) client_flags | spnego_flags else client_flags, .little);
    putFields(msg, 16, 0, msg.len);
    putFields(msg, 24, 0, msg.len);
    return msg;
}

/// What a Type 3 answers: the Type 1 sent and the Type 2 received, and the SPN of
/// the service (`cifs/<host>`, `MSSQLSvc/<host>:<port>`), sent as MsvAvTargetName.
/// `mic` is the one the Type 1 was built for.
pub const Exchange = struct {
    negotiate: []const u8,
    challenge: []const u8,
    spn: []const u8,
    mic: Mic,
};

/// Parse a Type 2 CHALLENGE_MESSAGE and build the Type 3. `time` is a FILETIME,
/// used only when the challenge has no MsvAvTimestamp (else the server's is echoed,
/// 3.1.5.1.2); `nonce` is the client challenge. Caller owns the returned slice.
pub fn authenticate(
    gpa: std.mem.Allocator,
    cred: Credential,
    ex: Exchange,
    time: u64,
    nonce: [8]u8,
) Error![]u8 {
    return (try authenticateKeyed(gpa, cred, ex, time, nonce)).msg;
}

/// `signer` is set when the Type 3 went with a MIC inside SPNEGO: the mechListMIC must
/// then go with it and the server's be checked.
pub const Authenticated = struct {
    msg: []u8,
    session_key: [16]u8,
    signer: ?Signer,
};

/// `authenticate`, also handing back the session key. The LMv2 response is always
/// computed: 3.1.5.1.2 allows Z(24) once a timestamp is present, but a correct one is accepted.
/// With a MIC the header grows by its 16 bytes, at `mic_at`. The Type 3's flags are the
/// Type 1's, with SPNEGO's additions only as far as the challenge grants them. Inside
/// SPNEGO a challenge without a timestamp, extended session security or signing is
/// refused (`NtlmDowngrade`): every SMB2 server sends all three, and the challenge is
/// unsigned, so one without them is a man in the middle turning the MIC off.
pub fn authenticateKeyed(
    gpa: std.mem.Allocator,
    cred: Credential,
    ex: Exchange,
    time: u64,
    nonce: [8]u8,
) Error!Authenticated {
    const chal = try parseChallenge(ex.challenge);
    if (ex.mic == .spnego and (chal.timestamp == null or chal.flags & negotiate_extended_session_security == 0 or chal.flags & negotiate_sign == 0))
        return error.NtlmDowngrade;
    const key = try ntowfv2(gpa, cred);
    const granted = if (ex.mic == .spnego and chal.flags & negotiate_extended_session_security != 0) chal.flags & spnego_flags else 0;
    const mic = chal.timestamp != null and switch (ex.mic) {
        .none => false,
        .raw => true,
        .spnego => granted & negotiate_sign != 0,
    };
    const spn = try utf16le(gpa, ex.spn);
    defer gpa.free(spn);
    const info = try clientTargetInfo(gpa, chal.target_info, spn, mic);
    defer gpa.free(info);

    const temp = try gpa.alloc(u8, 28 + info.len + 4);
    defer gpa.free(temp);
    @memset(temp, 0);
    temp[0] = 1;
    temp[1] = 1;
    std.mem.writeInt(u64, temp[8..16], chal.timestamp orelse time, .little);
    @memcpy(temp[16..24], &nonce);
    @memcpy(temp[28..][0..info.len], info);

    var proof: [16]u8 = undefined;
    var nt_mac = std.crypto.auth.hmac.HmacMd5.init(&key);
    nt_mac.update(&chal.server_challenge);
    nt_mac.update(temp);
    nt_mac.final(&proof);
    var session_key: [16]u8 = undefined;
    std.crypto.auth.hmac.HmacMd5.create(&session_key, &proof, &key);

    var lm: [24]u8 = undefined;
    var lm_mac = std.crypto.auth.hmac.HmacMd5.init(&key);
    lm_mac.update(&chal.server_challenge);
    lm_mac.update(&nonce);
    lm_mac.final(lm[0..16]);
    @memcpy(lm[16..24], &nonce);

    const dom = try utf16le(gpa, cred.domain);
    defer gpa.free(dom);
    const usr = try utf16le(gpa, cred.user);
    defer gpa.free(usr);
    const wks = try utf16le(gpa, cred.workstation);
    defer gpa.free(wks);

    const header: usize = if (mic) mic_at + 16 else mic_at;
    const nt_len = proof.len + temp.len;
    if (nt_len > 0xffff or dom.len > 0xffff or usr.len > 0xffff or wks.len > 0xffff) {
        return error.NtlmUnsupported;
    }

    const dom_at = header;
    const usr_at = dom_at + dom.len;
    const wks_at = usr_at + usr.len;
    const lm_at = wks_at + wks.len;
    const nt_at = lm_at + lm.len;
    const total = nt_at + nt_len;

    const msg = try gpa.alloc(u8, total);
    @memset(msg, 0);
    @memcpy(msg[0..8], signature);
    std.mem.writeInt(u32, msg[8..12], 3, .little);
    putFields(msg, 12, lm.len, lm_at);
    putFields(msg, 20, nt_len, nt_at);
    putFields(msg, 28, dom.len, dom_at);
    putFields(msg, 36, usr.len, usr_at);
    putFields(msg, 44, wks.len, wks_at);
    putFields(msg, 52, 0, total);
    std.mem.writeInt(u32, msg[60..64], client_flags | granted, .little);

    @memcpy(msg[dom_at..][0..dom.len], dom);
    @memcpy(msg[usr_at..][0..usr.len], usr);
    @memcpy(msg[wks_at..][0..wks.len], wks);
    @memcpy(msg[lm_at..][0..lm.len], &lm);
    @memcpy(msg[nt_at..][0..proof.len], &proof);
    @memcpy(msg[nt_at + proof.len ..][0..temp.len], temp);

    if (mic) {
        var mic_mac = std.crypto.auth.hmac.HmacMd5.init(&session_key);
        mic_mac.update(ex.negotiate);
        mic_mac.update(ex.challenge);
        mic_mac.update(msg);
        mic_mac.final(msg[mic_at..][0..16]);
    }
    return .{ .msg = msg, .session_key = session_key, .signer = if (mic and ex.mic == .spnego) Signer.init(session_key) else null };
}

/// NTLM signing with extended session security and no key exchange (3.4.4.2): a
/// signature (2.2.2.9.1) is version 1, the first 8 bytes of HMAC_MD5(key, seq ++
/// message), left unencrypted as only key exchange RC4-encrypts them, and seq. Each
/// direction signs with its own SIGNKEY (3.4.5.2) of the exported session key, which
/// without key exchange is the session key, and numbers its messages from 0 (3.4.4).
pub const Signer = struct {
    client: [16]u8,
    server: [16]u8,

    pub fn init(exported: [16]u8) Signer {
        return .{
            .client = signKey(exported, "session key to client-to-server signing key magic constant\x00"),
            .server = signKey(exported, "session key to server-to-client signing key magic constant\x00"),
        };
    }

    /// The client's signature of `msg`, its message `seq`.
    pub fn sign(self: *const Signer, seq: u32, msg: []const u8) [16]u8 {
        return messageSignature(&self.client, seq, msg);
    }

    /// Whether `sig` is the server's signature of `msg`, its message `seq`.
    pub fn verify(self: *const Signer, seq: u32, msg: []const u8, sig: []const u8) bool {
        if (sig.len != 16) return false;
        return std.crypto.timing_safe.eql([16]u8, sig[0..16].*, messageSignature(&self.server, seq, msg));
    }
};

fn signKey(exported: [16]u8, magic: []const u8) [16]u8 {
    var h = std.crypto.hash.Md5.init(.{});
    h.update(&exported);
    h.update(magic);
    var out: [16]u8 = undefined;
    h.final(&out);
    return out;
}

fn messageSignature(key: *const [16]u8, seq: u32, msg: []const u8) [16]u8 {
    var out: [16]u8 = undefined;
    std.mem.writeInt(u32, out[0..4], 1, .little);
    std.mem.writeInt(u32, out[12..16], seq, .little);
    var full: [16]u8 = undefined;
    var mac = std.crypto.auth.hmac.HmacMd5.init(key);
    mac.update(out[12..16]);
    mac.update(msg);
    mac.final(&full);
    @memcpy(out[4..12], full[0..8]);
    return out;
}

/// The AV_PAIR list the client answers with (3.1.5.1.2): the server's pairs with the
/// MIC bit set in MsvAvFlags when `mic` (the pair added when the server sent none),
/// then MsvAvTargetName holding `spn` (UTF-16LE) in place of any the server sent, and
/// MsvAvEOL. With nothing to add, the server's bytes as they came. Caller owns the slice.
fn clientTargetInfo(gpa: std.mem.Allocator, server: []const u8, spn: []const u8, mic: bool) Error![]u8 {
    if (spn.len == 0 and !mic) return gpa.dupe(u8, server);
    if (spn.len > 0xffff) return error.NtlmUnsupported;
    var out = std.array_list.Managed(u8).init(gpa);
    errdefer out.deinit();
    var flagged = false;
    var it = AvPairs{ .info = server };
    while (try it.next()) |p| switch (p.id) {
        av_target_name => {},
        av_flags => {
            if (p.value.len != 4) return error.NtlmBadMessage;
            const v = std.mem.readInt(u32, p.value[0..4], .little);
            try putFlags(&out, if (mic) v | av_flag_mic else v);
            flagged = true;
        },
        else => try putPair(&out, p.id, p.value),
    };
    if (mic and !flagged) try putFlags(&out, av_flag_mic);
    if (spn.len > 0) try putPair(&out, av_target_name, spn);
    try putPair(&out, av_eol, &.{});
    return out.toOwnedSlice();
}

const AvPair = struct { id: u16, value: []const u8 };

/// The pairs of an AV_PAIR list (2.2.2.1) before its MsvAvEOL, or to its end when it
/// has none; a pair running past the end is a bad message.
const AvPairs = struct {
    info: []const u8,
    at: usize = 0,

    fn next(self: *AvPairs) Error!?AvPair {
        const rest = self.info[self.at..];
        if (rest.len == 0) return null;
        if (rest.len < 4) return error.NtlmBadMessage;
        const id = std.mem.readInt(u16, rest[0..2], .little);
        const len = std.mem.readInt(u16, rest[2..4], .little);
        if (id == av_eol) {
            self.at = self.info.len;
            return null;
        }
        if (len > rest.len - 4) return error.NtlmBadMessage;
        self.at += 4 + len;
        return .{ .id = id, .value = rest[4..][0..len] };
    }
};

fn putPair(out: *std.array_list.Managed(u8), id: u16, value: []const u8) Error!void {
    var head: [4]u8 = undefined;
    std.mem.writeInt(u16, head[0..2], id, .little);
    std.mem.writeInt(u16, head[2..4], @intCast(value.len), .little);
    try out.appendSlice(&head);
    try out.appendSlice(value);
}

fn putFlags(out: *std.array_list.Managed(u8), flags: u32) Error!void {
    var v: [4]u8 = undefined;
    std.mem.writeInt(u32, &v, flags, .little);
    try putPair(out, av_flags, &v);
}

/// The current time as a Windows FILETIME (100ns ticks since 1601-01-01 UTC).
pub fn filetimeNow() u64 {
    const ticks = @divFloor(std.time.nanoTimestamp(), 100) + 116_444_736_000_000_000;
    return if (ticks <= 0) 0 else @intCast(ticks);
}

const Challenge = struct {
    flags: u32,
    server_challenge: [8]u8,
    target_info: []const u8,
    timestamp: ?u64,
};

/// A pre-NTLMv2 server may omit TargetInfoFields (2.2.1.2); the blob then simply
/// carries no server naming context. `target_info` borrows from `msg`.
fn parseChallenge(msg: []const u8) Error!Challenge {
    if (msg.len < 32) return error.NtlmBadMessage;
    if (!std.mem.eql(u8, msg[0..8], signature)) return error.NtlmBadMessage;
    if (std.mem.readInt(u32, msg[8..12], .little) != 2) return error.NtlmBadMessage;

    var chal: Challenge = .{
        .flags = std.mem.readInt(u32, msg[20..24], .little),
        .server_challenge = msg[24..32].*,
        .target_info = &.{},
        .timestamp = null,
    };
    if (msg.len >= 48) {
        const len = std.mem.readInt(u16, msg[40..42], .little);
        const off = std.mem.readInt(u32, msg[44..48], .little);
        if (len != 0) {
            if (off > msg.len or len > msg.len - off) return error.NtlmBadMessage;
            chal.target_info = msg[off..][0..len];
            chal.timestamp = avTimestamp(chal.target_info);
        }
    }
    return chal;
}

/// The MsvAvTimestamp of an AV_PAIR list, if one comes before any malformed pair; a
/// malformed list is refused only where it must be rewritten (`clientTargetInfo`).
fn avTimestamp(info: []const u8) ?u64 {
    var it = AvPairs{ .info = info };
    while (it.next() catch return null) |p| {
        if (p.id == av_timestamp and p.value.len == 8) return std.mem.readInt(u64, p.value[0..8], .little);
    }
    return null;
}

/// NTOWFv2 (3.3.2): HMAC_MD5(MD4(UTF-16LE(password)), UTF-16LE(upper(user) ++ domain)).
/// Case folding is ASCII-only, unlike Windows, so a non-ASCII user name whose case
/// differs from the account's hashes differently.
fn ntowfv2(gpa: std.mem.Allocator, cred: Credential) Error![16]u8 {
    const pass = try utf16le(gpa, cred.password);
    defer gpa.free(pass);
    const nt_hash = md4(pass);

    const upper = try std.ascii.allocUpperString(gpa, cred.user);
    defer gpa.free(upper);
    const ident = try std.mem.concat(gpa, u8, &.{ upper, cred.domain });
    defer gpa.free(ident);
    const ident16 = try utf16le(gpa, ident);
    defer gpa.free(ident16);

    var out: [16]u8 = undefined;
    std.crypto.auth.hmac.HmacMd5.create(&out, ident16, &nt_hash);
    return out;
}

fn utf16le(gpa: std.mem.Allocator, s: []const u8) Error![]u8 {
    return utf16.encodeLeAlloc(gpa, s) catch |e| switch (e) {
        error.OutOfMemory => return error.OutOfMemory,
        error.InvalidUtf8 => return error.NtlmUnsupported,
    };
}

/// Writes one Len/MaxLen/BufferOffset triple describing a variable-length field.
fn putFields(msg: []u8, at: usize, len: usize, off: usize) void {
    std.mem.writeInt(u16, msg[at..][0..2], @intCast(len), .little);
    std.mem.writeInt(u16, msg[at + 2 ..][0..2], @intCast(len), .little);
    std.mem.writeInt(u32, msg[at + 4 ..][0..4], @intCast(off), .little);
}

/// MD4 (RFC 1320), one-shot.
fn md4(msg: []const u8) [16]u8 {
    var state = [4]u32{ 0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476 };

    var i: usize = 0;
    while (msg.len - i >= 64) : (i += 64) md4Block(&state, msg[i..][0..64]);

    var block: [64]u8 = undefined;
    @memset(&block, 0);
    const rest = msg.len - i;
    @memcpy(block[0..rest], msg[i..]);
    block[rest] = 0x80;
    if (rest >= 56) {
        md4Block(&state, &block);
        @memset(&block, 0);
    }
    std.mem.writeInt(u64, block[56..64], @as(u64, @intCast(msg.len)) *% 8, .little);
    md4Block(&state, &block);

    var out: [16]u8 = undefined;
    for (state, 0..) |w, k| std.mem.writeInt(u32, out[k * 4 ..][0..4], w, .little);
    return out;
}

fn md4Block(state: *[4]u32, block: *const [64]u8) void {
    var x: [16]u32 = undefined;
    for (&x, 0..) |*w, k| w.* = std.mem.readInt(u32, block[k * 4 ..][0..4], .little);

    var a = state[0];
    var b = state[1];
    var c = state[2];
    var d = state[3];

    const shift1 = [4]u5{ 3, 7, 11, 19 };
    for (0..16) |j| {
        const f = (b & c) | (~b & d);
        a = std.math.rotl(u32, a +% f +% x[j], shift1[j % 4]);
        const t = d;
        d = c;
        c = b;
        b = a;
        a = t;
    }

    const shift2 = [4]u5{ 3, 5, 9, 13 };
    const order2 = [16]u4{ 0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15 };
    for (0..16) |j| {
        const g = (b & c) | (b & d) | (c & d);
        a = std.math.rotl(u32, a +% g +% x[order2[j]] +% 0x5a827999, shift2[j % 4]);
        const t = d;
        d = c;
        c = b;
        b = a;
        a = t;
    }

    const shift3 = [4]u5{ 3, 9, 11, 15 };
    const order3 = [16]u4{ 0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15 };
    for (0..16) |j| {
        const h = b ^ c ^ d;
        a = std.math.rotl(u32, a +% h +% x[order3[j]] +% 0x6ed9eba1, shift3[j % 4]);
        const t = d;
        d = c;
        c = b;
        b = a;
        a = t;
    }

    state[0] +%= a;
    state[1] +%= b;
    state[2] +%= c;
    state[3] +%= d;
}

fn expectHex(expected: []const u8, actual: []const u8) !void {
    var buf: [512]u8 = undefined;
    const want = try std.fmt.hexToBytes(buf[0 .. expected.len / 2], expected);
    try std.testing.expectEqualSlices(u8, want, actual);
}

fn expectMd4(expected: []const u8, msg: []const u8) !void {
    const got = md4(msg);
    try expectHex(expected, &got);
}

test "md4 matches the RFC 1320 A.5 test suite" {
    try expectMd4("31d6cfe0d16ae931b73c59d7e0c089c0", "");
    try expectMd4("bde52cb31de33e46245e05fbdbd6fb24", "a");
    try expectMd4("a448017aaf21d8525fc10ae87aa6729d", "abc");
    try expectMd4("d9130a8164549fe818874806e1c7014b", "message digest");
    try expectMd4("d79e1c308aa5bbcdeea8ed63df412da9", "abcdefghijklmnopqrstuvwxyz");
    try expectMd4(
        "043f8582f241db351ce627e153e7f0e4",
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
    );
    try expectMd4("e33b4ddc9c38f2199c3e7b164fcc0536", "1234567890" ** 8);
}

test "NTOWFv2 matches the MS-NLMP 4.2.4.1.1 worked example" {
    const cred = Credential{ .domain = "Domain", .user = "User", .password = "Password" };
    const pass = try utf16le(std.testing.allocator, cred.password);
    defer std.testing.allocator.free(pass);
    try expectMd4("a4f49c406510bdcab6824ee7c30fd852", pass);

    const key = try ntowfv2(std.testing.allocator, cred);
    try expectHex("0c868a403bfd7a93a3001ef22ef02e3f", &key);

    const same = try ntowfv2(std.testing.allocator, .{ .domain = "Domain", .user = "user", .password = "Password" });
    try std.testing.expectEqualSlices(u8, &key, &same);
    const other = try ntowfv2(std.testing.allocator, .{ .domain = "domain", .user = "User", .password = "Password" });
    try std.testing.expect(!std.mem.eql(u8, &key, &other));
}

const example_challenge = "4e544c4d53535000" ++
    "02000000" ++
    "0c000c0038000000" ++
    "33828ae2" ++
    "0123456789abcdef" ++
    "0000000000000000" ++
    "2400240044000000" ++
    "0000000000000000" ++
    "530065007200760065007200" ++
    "02000c0044006f006d00610069006e00" ++
    "01000c00530065007200760065007200" ++
    "00000000";

test "authenticate reproduces the MS-NLMP 4.2.4 NTLMv2 and LMv2 responses" {
    const gpa = std.testing.allocator;
    var chal: [104]u8 = undefined;
    _ = try std.fmt.hexToBytes(&chal, example_challenge);

    const cred = Credential{
        .domain = "Domain",
        .user = "User",
        .password = "Password",
        .workstation = "COMPUTER",
    };
    const msg = try authenticate(gpa, cred, plain(&chal), 0, [_]u8{0xaa} ** 8);
    defer gpa.free(msg);

    try std.testing.expectEqualStrings("NTLMSSP\x00", msg[0..8]);
    try std.testing.expectEqual(@as(u32, 3), std.mem.readInt(u32, msg[8..12], .little));

    const lm = field(msg, 12);
    const nt = field(msg, 20);
    try expectHex("86c35097ac9cec102554764a57cccc19" ++ "aaaaaaaaaaaaaaaa", lm);
    try expectHex(
        "68cd0ab851e51c96aabc927bebef6a1c" ++
            "0101000000000000" ++
            "0000000000000000" ++
            "aaaaaaaaaaaaaaaa" ++
            "00000000" ++
            "02000c0044006f006d00610069006e00" ++
            "01000c00530065007200760065007200" ++
            "00000000" ++
            "00000000",
        nt,
    );

    try expectHex("44006f006d00610069006e00", field(msg, 28));
    try expectHex("5500730065007200", field(msg, 36));
    try expectHex("43004f004d0050005500540045005200", field(msg, 44));
    try std.testing.expectEqual(@as(u16, 0), std.mem.readInt(u16, msg[52..54], .little));
    try std.testing.expectEqual(@as(u32, @intCast(msg.len)), std.mem.readInt(u32, msg[56..60], .little));
    try std.testing.expectEqual(client_flags, std.mem.readInt(u32, msg[60..64], .little));
    try expectHex("0000000000000000", msg[64..72]);
    try std.testing.expectEqual(@as(usize, 72 + 12 + 8 + 16 + 24 + 84), msg.len);
}

test "authenticateKeyed: the session key is MS-NLMP 4.2.4.1.3's SessionBaseKey" {
    const gpa = std.testing.allocator;
    var chal: [104]u8 = undefined;
    _ = try std.fmt.hexToBytes(&chal, example_challenge);
    const cred = Credential{ .domain = "Domain", .user = "User", .password = "Password", .workstation = "COMPUTER" };
    const a = try authenticateKeyed(gpa, cred, plain(&chal), 0, [_]u8{0xaa} ** 8);
    defer gpa.free(a.msg);
    try expectHex("8de40ccadbc14a82f15cb0ad0de95ca3", &a.session_key);
}

/// The 4.2.4 challenge with a MsvAvTimestamp added to its target info.
const stamped_challenge = "4e544c4d53535000" ++ "02000000" ++
    "0c000c0038000000" ++ "33828ae2" ++ "0123456789abcdef" ++ "0000000000000000" ++
    "3000300044000000" ++
    "0000000000000000" ++ "530065007200760065007200" ++
    "02000c0044006f006d00610069006e00" ++
    "01000c00530065007200760065007200" ++
    "070008000102030405060708" ++
    "00000000";

test "authenticate: MsvAvTimestamp overrides the caller's clock" {
    const gpa = std.testing.allocator;
    var chal: [116]u8 = undefined;
    _ = try std.fmt.hexToBytes(&chal, stamped_challenge);

    const cred = Credential{ .domain = "D", .user = "U", .password = "P" };
    const msg = try authenticate(gpa, cred, plain(&chal), 0xdead, [_]u8{0xaa} ** 8);
    defer gpa.free(msg);
    try expectHex("0102030405060708", field(msg, 20)[24..32]);
}

test "authenticate: MsvAvTargetName names the SPN, and a timestamped challenge gets MsvAvFlags 0x2 and a MIC over all three messages" {
    const gpa = std.testing.allocator;
    const cred = Credential{ .domain = "Domain", .user = "User", .password = "Password", .workstation = "COMPUTER" };
    const nonce = [_]u8{0xaa} ** 8;
    const neg = try negotiate(gpa, .raw);
    defer gpa.free(neg);
    var chal: [116]u8 = undefined;
    _ = try std.fmt.hexToBytes(&chal, stamped_challenge);
    const domain_pair = "02000c0044006f006d00610069006e00";
    const server_pair = "01000c00530065007200760065007200";
    const stamp_pair = "070008000102030405060708";
    const spn_pair = "09001600" ++ "63006900660073002f00530065007200760065007200";

    const a = try authenticateKeyed(gpa, cred, .{ .negotiate = neg, .challenge = &chal, .spn = "cifs/Server", .mic = .raw }, 0xdead, nonce);
    defer gpa.free(a.msg);
    try expectHex("4e544c4d53535000" ++ "03000000" ++ "180018007c000000" ++ "8200820094000000" ++
        "0c000c0058000000" ++ "0800080064000000" ++ "100010006c000000" ++ "0000000016010000" ++ "05828800" ++
        "0000000000000000" ++ "2917e33c6111bc28cbd5378cf7de3a31" ++
        "44006f006d00610069006e00" ++ "5500730065007200" ++ "43004f004d0050005500540045005200" ++
        "86c35097ac9cec102554764a57cccc19aaaaaaaaaaaaaaaa" ++
        "5cf13e4d9ac44bac5ef14e09e19c896b" ++ "0101000000000000" ++ "0102030405060708" ++ "aaaaaaaaaaaaaaaa" ++ "00000000" ++
        domain_pair ++ server_pair ++ stamp_pair ++ "0600040002000000" ++ spn_pair ++ "00000000" ++ "00000000", a.msg);
    try expectHex("3830f21dba81dd24b5a11fada254b9cb", &a.session_key);

    const no_mic = try authenticate(gpa, cred, .{ .negotiate = neg, .challenge = &chal, .spn = "cifs/Server", .mic = .none }, 0, nonce);
    defer gpa.free(no_mic);
    try std.testing.expectEqual(@as(u32, 72), std.mem.readInt(u32, no_mic[32..36], .little));
    try expectHex(domain_pair ++ server_pair ++ stamp_pair ++ spn_pair ++ "00000000" ++ "00000000", field(no_mic, 20)[16 + 28 ..]);

    var constrained: [108]u8 = undefined;
    _ = try std.fmt.hexToBytes(&constrained, "4e544c4d53535000" ++ "02000000" ++
        "0c000c0038000000" ++ "33828ae2" ++ "0123456789abcdef" ++ "0000000000000000" ++
        "2800280044000000" ++ "0000000000000000" ++ "530065007200760065007200" ++
        domain_pair ++ "0600040001000000" ++ stamp_pair ++ "00000000");
    const c = try authenticate(gpa, cred, .{ .negotiate = neg, .challenge = &constrained, .spn = "cifs/Server", .mic = .raw }, 0, nonce);
    defer gpa.free(c);
    try expectHex("6266418b57158c5df14f5809d8bbdf7d", c[72..88]);
    try expectHex(domain_pair ++ "0600040003000000" ++ stamp_pair ++ spn_pair ++ "00000000" ++ "00000000", field(c, 20)[16 + 28 ..]);

    var torn = chal;
    torn[0x56] = 0x40;
    try std.testing.expectError(Error.NtlmBadMessage, authenticate(gpa, cred, .{ .negotiate = neg, .challenge = &torn, .spn = "cifs/Server", .mic = .raw }, 0, nonce));
}

test "Signer: SIGNKEY and a signature without key exchange match MS-NLMP 4.2.4.4, and a server signature as Python's hashlib makes it verifies" {
    const gpa = std.testing.allocator;
    const s = Signer.init([_]u8{0x55} ** 16);
    try expectHex("4788dc861b4782f35d43fd98fe1a2d39", &s.client);
    try expectHex("d04d6f10741041d1d246d64188d7a8ad", &s.server);
    const msg = try utf16le(gpa, "Plaintext");
    defer gpa.free(msg);
    try expectHex("01000000" ++ "70352851f2564309" ++ "00000000", &s.sign(0, msg));

    var theirs: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&theirs, "01000000" ++ "a6139944aa644dd5" ++ "00000000");
    try std.testing.expect(s.verify(0, msg, &theirs));
    try std.testing.expect(!s.verify(0, msg, &s.sign(0, msg)));
    try std.testing.expect(!s.verify(1, msg, &theirs));
    try std.testing.expect(!s.verify(0, msg, theirs[0..15]));
    var bent = theirs;
    bent[6] ^= 1;
    try std.testing.expect(!s.verify(0, msg, &bent));
}

test "authenticate under SPNEGO asks for signing, sends the MIC and hands back the signer, and refuses a challenge stripped of what the MIC needs" {
    const gpa = std.testing.allocator;
    const cred = Credential{ .domain = "Domain", .user = "User", .password = "Password", .workstation = "COMPUTER" };
    const nonce = [_]u8{0xaa} ** 8;
    const neg = try negotiate(gpa, .spnego);
    defer gpa.free(neg);
    try std.testing.expectEqual(@as(u32, 0x20888215), std.mem.readInt(u32, neg[12..16], .little));
    var chal: [116]u8 = undefined;
    _ = try std.fmt.hexToBytes(&chal, stamped_challenge);

    const a = try authenticateKeyed(gpa, cred, .{ .negotiate = neg, .challenge = &chal, .spn = "cifs/Server", .mic = .spnego }, 0, nonce);
    defer gpa.free(a.msg);
    try std.testing.expectEqual(@as(u32, 0x20888215), std.mem.readInt(u32, a.msg[60..64], .little));
    try std.testing.expectEqual(@as(u32, mic_at + 16), std.mem.readInt(u32, a.msg[32..36], .little));
    const zeroed = try gpa.dupe(u8, a.msg);
    defer gpa.free(zeroed);
    @memset(zeroed[mic_at..][0..16], 0);
    var want: [16]u8 = undefined;
    var mac = std.crypto.auth.hmac.HmacMd5.init(&a.session_key);
    mac.update(neg);
    mac.update(&chal);
    mac.update(zeroed);
    mac.final(&want);
    try std.testing.expectEqualSlices(u8, &want, a.msg[mic_at..][0..16]);
    try std.testing.expectEqualSlices(u8, &Signer.init(a.session_key).client, &a.signer.?.client);

    var unsigned = chal;
    unsigned[20] &= ~@as(u8, 0x10);
    var no_ess = chal;
    no_ess[22] &= ~@as(u8, 0x08);
    var unstamped: [104]u8 = undefined;
    _ = try std.fmt.hexToBytes(&unstamped, example_challenge);
    for ([_][]const u8{ &unsigned, &no_ess, &unstamped }) |c|
        try std.testing.expectError(error.NtlmDowngrade, authenticateKeyed(gpa, cred, .{ .negotiate = neg, .challenge = c, .spn = "cifs/Server", .mic = .spnego }, 0, nonce));

    const raw = try authenticateKeyed(gpa, cred, .{ .negotiate = neg, .challenge = &chal, .spn = "cifs/Server", .mic = .raw }, 0, nonce);
    defer gpa.free(raw.msg);
    try std.testing.expectEqual(client_flags, std.mem.readInt(u32, raw.msg[60..64], .little));
    try std.testing.expectEqual(@as(u32, mic_at + 16), std.mem.readInt(u32, raw.msg[32..36], .little));
    try std.testing.expect(raw.signer == null);
}

test "negotiate is a 32-byte Type 1 with empty name fields" {
    const gpa = std.testing.allocator;
    const msg = try negotiate(gpa, .none);
    defer gpa.free(msg);

    try std.testing.expectEqual(@as(usize, 32), msg.len);
    try std.testing.expectEqualStrings("NTLMSSP\x00", msg[0..8]);
    try std.testing.expectEqual(@as(u32, 1), std.mem.readInt(u32, msg[8..12], .little));
    try std.testing.expectEqual(client_flags, std.mem.readInt(u32, msg[12..16], .little));
    try std.testing.expectEqual(@as(u32, 0x00888205), client_flags);
    try std.testing.expectEqual(@as(u16, 0), std.mem.readInt(u16, msg[16..18], .little));
    try std.testing.expectEqual(@as(u32, 32), std.mem.readInt(u32, msg[20..24], .little));
    try std.testing.expectEqual(@as(u16, 0), std.mem.readInt(u16, msg[24..26], .little));
    try std.testing.expectEqual(@as(u32, 32), std.mem.readInt(u32, msg[28..32], .little));
}

test "a challenge that is not one is rejected, not misread" {
    const gpa = std.testing.allocator;
    const cred = Credential{ .domain = "D", .user = "U", .password = "P" };
    const nonce = [_]u8{0xaa} ** 8;

    var chal: [104]u8 = undefined;
    _ = try std.fmt.hexToBytes(&chal, example_challenge);

    try std.testing.expectError(Error.NtlmBadMessage, authenticate(gpa, cred, plain(chal[0..31]), 0, nonce));
    var bad_sig = chal;
    bad_sig[0] = 'X';
    try std.testing.expectError(Error.NtlmBadMessage, authenticate(gpa, cred, plain(&bad_sig), 0, nonce));
    var bad_type = chal;
    bad_type[8] = 3;
    try std.testing.expectError(Error.NtlmBadMessage, authenticate(gpa, cred, plain(&bad_type), 0, nonce));
    var past_end = chal;
    std.mem.writeInt(u32, past_end[44..48], 100, .little);
    try std.testing.expectError(Error.NtlmBadMessage, authenticate(gpa, cred, plain(&past_end), 0, nonce));

    var no_info = chal;
    std.mem.writeInt(u16, no_info[40..42], 0, .little);
    const msg = try authenticate(gpa, cred, plain(&no_info), 0, nonce);
    defer gpa.free(msg);
    try std.testing.expectEqual(@as(usize, 16 + 32), field(msg, 20).len);
}

/// Resolve the payload a Len/MaxLen/BufferOffset triple at `at` points to.
fn field(msg: []const u8, at: usize) []const u8 {
    const len = std.mem.readInt(u16, msg[at..][0..2], .little);
    const off = std.mem.readInt(u32, msg[at + 4 ..][0..4], .little);
    return msg[off..][0..len];
}

/// An exchange with no Type 1, SPN or MIC, so the Type 3 is the spec example's.
fn plain(challenge: []const u8) Exchange {
    return .{ .negotiate = &.{}, .challenge = challenge, .spn = "", .mic = .none };
}

test "utf16le on format/utf16 equals std's encoding, and invalid UTF-8 is still NtlmUnsupported" {
    const gpa = std.testing.allocator;
    const texts = [_][]const u8{ "", "Password", "Pässwörd", "usér\u{1F600}", "0123456789abcdefΩ0123456789abcdef", "DOMAIN\\user" };
    for (texts) |s| {
        const wide = try std.unicode.utf8ToUtf16LeAlloc(gpa, s);
        defer gpa.free(wide);
        const got = try utf16le(gpa, s);
        defer gpa.free(got);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(wide), got);
    }
    for ([_][]const u8{ "\xff", "a\xed\xa0\x80", "\xc0\xaf", "pass\xf0\x9f" }) |s|
        try std.testing.expectError(error.NtlmUnsupported, utf16le(gpa, s));
}

/// A CHALLENGE_MESSAGE through the whole Type 3 build under each MIC mode, its AV
/// pairs rewritten with an SPN; std.testing.allocator, so a leak on a refusal fails.
fn fuzzChallenge(_: void, input: []const u8) anyerror!void {
    const gpa = std.testing.allocator;
    const cred = Credential{ .domain = "Domain", .user = "User", .password = "Password", .workstation = "COMPUTER" };
    for ([_]Mic{ .none, .raw, .spnego }) |mic| {
        const ex = Exchange{ .negotiate = signature ++ "\x01\x00\x00\x00", .challenge = input, .spn = if (mic == .none) "" else "cifs/Server", .mic = mic };
        const a = authenticateKeyed(gpa, cred, ex, 0, [_]u8{0xaa} ** 8) catch continue;
        gpa.free(a.msg);
    }
}

const fuzzutil = @import("../../testing/fuzzutil.zig");
const unhex = fuzzutil.unhex;

const fuzzChallenge_corpus = [_][]const u8{
    unhex(example_challenge),
    unhex(stamped_challenge),
    unhex("4e544c4d53535000" ++ "02000000" ++ "0c000c0038000000" ++ "15828ae2" ++ "0123456789abcdef" ++ "0000000000000000" ++
        "3400340044000000" ++ "0000000000000000" ++ "530065007200760065007200" ++
        "02000c0044006f006d00610069006e00" ++ "0600040002000000" ++ "070008000102030405060708" ++
        "090008006300690066007300" ++ "00000000"),
    unhex("4e544c4d53535000" ++ "02000000" ++ "0000000000000000" ++ "05028000" ++ "0123456789abcdef"),
};

test "fuzz: NTLM challenge parse and AV pair rewrite survive arbitrary bytes" {
    try std.testing.fuzz({}, fuzzChallenge, .{ .corpus = &fuzzChallenge_corpus });
    try fuzzutil.pound(fuzzChallenge, &fuzzChallenge_corpus);
}
