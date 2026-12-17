//! SPNEGO (RFC 4178), just what a client sends and reads: a NegTokenInit
//! offering NTLM or Kerberos with the first mechanism's token sent
//! optimistically, a NegTokenResp carrying the next NTLM leg, and the token
//! out of a server's reply. Shared by the SMB and SQL Server logins.
//!
//! `oid_ms_krb5` is the legacy Kerberos 5 OID that Windows lists beside the
//! standard one.

const std = @import("std");
const krb5 = @import("krb5.zig");

const oid_spnego = [_]u8{ 0x06, 0x06, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x02 };
pub const oid_ntlmssp = [_]u8{ 0x06, 0x0a, 0x2b, 0x06, 0x01, 0x04, 0x01, 0x82, 0x37, 0x02, 0x02, 0x0a };

fn derWrap(gpa: std.mem.Allocator, tag: u8, inner: []const u8) ![]u8 {
    return krb5.derOf(gpa, tag, &.{inner});
}

pub const oid_krb5 = [_]u8{ 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02 };
pub const oid_ms_krb5 = [_]u8{ 0x06, 0x09, 0x2a, 0x86, 0x48, 0x82, 0xf7, 0x12, 0x01, 0x02, 0x02 };

/// The DER MechTypeList `init` offers, NTLMSSP alone: what a mechListMIC covers
/// (RFC 4178 §5 a), without the [0] around it.
pub const ntlm_mech_list = [_]u8{ 0x30, oid_ntlmssp.len } ++ oid_ntlmssp;

/// GSS-API InitialContextToken with a NegTokenInit offering NTLMSSP only and
/// carrying its NEGOTIATE_MESSAGE.
pub fn init(gpa: std.mem.Allocator, ntlm_negotiate: []const u8) ![]u8 {
    return initWith(gpa, &.{&oid_ntlmssp}, ntlm_negotiate);
}

/// A NegTokenInit offering `mechs`, the first one's token optimistically sent.
pub fn initWith(gpa: std.mem.Allocator, mechs: []const []const u8, optimistic: []const u8) ![]u8 {
    const oids = try std.mem.concat(gpa, u8, mechs);
    defer gpa.free(oids);
    const mech_list = try derWrap(gpa, 0x30, oids);
    defer gpa.free(mech_list);
    const mech_types = try derWrap(gpa, 0xa0, mech_list);
    defer gpa.free(mech_types);
    const octets = try derWrap(gpa, 0x04, optimistic);
    defer gpa.free(octets);
    const mech_token = try derWrap(gpa, 0xa2, octets);
    defer gpa.free(mech_token);
    const seq_inner = try std.mem.concat(gpa, u8, &.{ mech_types, mech_token });
    defer gpa.free(seq_inner);
    const seq = try derWrap(gpa, 0x30, seq_inner);
    defer gpa.free(seq);
    const init_tok = try derWrap(gpa, 0xa0, seq);
    defer gpa.free(init_tok);
    const app_inner = try std.mem.concat(gpa, u8, &.{ &oid_spnego, init_tok });
    defer gpa.free(app_inner);
    return derWrap(gpa, 0x60, app_inner);
}

/// NegTokenResp carrying the AUTHENTICATE_MESSAGE, and `mech_list_mic` when given.
pub fn response(gpa: std.mem.Allocator, ntlm_authenticate: []const u8, mech_list_mic: ?[]const u8) ![]u8 {
    const tok = try octetsIn(gpa, 0xa2, ntlm_authenticate);
    defer gpa.free(tok);
    const mic = if (mech_list_mic) |m| try octetsIn(gpa, 0xa3, m) else try gpa.alloc(u8, 0);
    defer gpa.free(mic);
    const seq = try krb5.derOf(gpa, 0x30, &.{ tok, mic });
    defer gpa.free(seq);
    return derWrap(gpa, 0xa1, seq);
}

fn octetsIn(gpa: std.mem.Allocator, tag: u8, bytes: []const u8) ![]u8 {
    const octets = try derWrap(gpa, 0x04, bytes);
    defer gpa.free(octets);
    return derWrap(gpa, tag, octets);
}

const derAt = krb5.El.at;

/// The responseToken of a server's NegTokenResp: an NTLM CHALLENGE_MESSAGE or a
/// Kerberos AP-REP.
pub fn token(blob: []const u8) ?[]const u8 {
    return respOctets(blob, 0xa2);
}

/// The mechListMIC of a server's NegTokenResp.
pub fn mechListMic(blob: []const u8) ?[]const u8 {
    return respOctets(blob, 0xa3);
}

fn respOctets(blob: []const u8, tag: u8) ?[]const u8 {
    const outer = derAt(blob, 0) orelse return null;
    if (outer.tag != 0xa1) return null;
    const seq = derAt(outer.body, 0) orelse return null;
    if (seq.tag != 0x30) return null;
    var at: usize = 0;
    while (derAt(seq.body, at)) |el| : (at = el.end) {
        if (el.tag == tag) {
            const oct = derAt(el.body, 0) orelse return null;
            if (oct.tag != 0x04) return null;
            return oct.body;
        }
    }
    return null;
}

test "spnego: wraps an NTLM token and finds one in a reply" {
    const gpa = std.testing.allocator;
    const t = try response(gpa, "NTLMSSP\x00\x03", null);
    defer gpa.free(t);
    try std.testing.expectEqualStrings("NTLMSSP\x00\x03", token(t).?);
    const init_tok = try init(gpa, "NTLMSSP\x00\x01");
    defer gpa.free(init_tok);
    try std.testing.expectEqual(@as(u8, 0x60), init_tok[0]);
    try std.testing.expect(std.mem.indexOf(u8, init_tok, &oid_ntlmssp) != null);
    const big = try gpa.alloc(u8, 600);
    defer gpa.free(big);
    @memset(big, 'x');
    const tb = try response(gpa, big, null);
    defer gpa.free(tb);
    try std.testing.expectEqual(@as(usize, 600), token(tb).?.len);
}

test "spnego: the token is found after negState and supportedMech in a server's reply" {
    const reply = [_]u8{
        0xa1, 0x22, 0x30, 0x20,
        0xa0, 0x03, 0x0a, 0x01,
        0x01, 0xa1, 0x0c, 0x06,
        0x0a, 0x2b, 0x06, 0x01,
        0x04, 0x01, 0x82, 0x37,
        0x02, 0x02, 0x0a, 0xa2,
        0x0b, 0x04, 0x09, 'N',
        'T',  'L',  'M',  'S',
        'S',  'P',  0x00, 0x02,
    };
    try std.testing.expectEqualStrings("NTLMSSP\x00\x02", token(&reply).?);
    try std.testing.expect(token(reply[0..9]) == null);

    const no_token = [_]u8{ 0xa1, 0x07, 0x30, 0x05, 0xa0, 0x03, 0x0a, 0x01, 0x00 };
    try std.testing.expect(token(&no_token) == null);
}

test "spnego: a NegTokenInit offering NTLMSSP encodes byte for byte" {
    const gpa = std.testing.allocator;
    const got = try init(gpa, "NTLMSSP\x00\x01");
    defer gpa.free(got);
    const want = [_]u8{
        0x60, 0x29,
        0x06, 0x06,
        0x2b, 0x06,
        0x01, 0x05,
        0x05, 0x02,
        0xa0, 0x1f,
        0x30, 0x1d,
        0xa0, 0x0e,
        0x30, 0x0c,
        0x06, 0x0a,
        0x2b, 0x06,
        0x01, 0x04,
        0x01, 0x82,
        0x37, 0x02,
        0x02, 0x0a,
        0xa2, 0x0b,
        0x04, 0x09,
        'N',  'T',
        'L',  'M',
        'S',  'S',
        'P',  0x00,
        0x01,
    };
    try std.testing.expectEqualSlices(u8, &want, got);
}

test "spnego: a NegTokenResp carries the mechListMIC after the token, a server's is found, and it covers the list init offers" {
    const gpa = std.testing.allocator;
    const mic = [_]u8{ 0x01, 0, 0, 0 } ++ [_]u8{0xab} ** 12;
    const t = try response(gpa, "NTLMSSP\x00\x03", &mic);
    defer gpa.free(t);
    const want = [_]u8{ 0xa1, 0x23, 0x30, 0x21, 0xa2, 0x0b, 0x04, 0x09, 'N', 'T', 'L', 'M', 'S', 'S', 'P', 0x00, 0x03, 0xa3, 0x12, 0x04, 0x10 } ++ mic;
    try std.testing.expectEqualSlices(u8, &want, t);
    try std.testing.expectEqualSlices(u8, &mic, mechListMic(t).?);
    try std.testing.expectEqualStrings("NTLMSSP\x00\x03", token(t).?);

    const done = [_]u8{ 0xa1, 0x1b, 0x30, 0x19, 0xa0, 0x03, 0x0a, 0x01, 0x00, 0xa3, 0x12, 0x04, 0x10 } ++ mic;
    try std.testing.expectEqualSlices(u8, &mic, mechListMic(&done).?);
    try std.testing.expect(token(&done) == null);
    const bare = try response(gpa, "NTLMSSP\x00\x03", null);
    defer gpa.free(bare);
    try std.testing.expect(mechListMic(bare) == null);

    const init_tok = try init(gpa, "NTLMSSP\x00\x01");
    defer gpa.free(init_tok);
    try std.testing.expectEqualSlices(u8, &ntlm_mech_list, init_tok[16..30]);
}

test "spnego: a token past 64 KiB round-trips through a three-byte DER length" {
    const big = try std.testing.allocator.alloc(u8, 70_000);
    defer std.testing.allocator.free(big);
    @memset(big, 0x5a);
    const resp = try response(std.testing.allocator, big, null);
    defer std.testing.allocator.free(resp);
    try std.testing.expectEqualSlices(u8, big, token(resp).?);
}

/// A server's NegTokenResp searched for its responseToken and mechListMIC, each found
/// one checked to lie inside the blob.
fn fuzzResp(_: void, input: []const u8) anyerror!void {
    const inside = struct {
        fn f(blob: []const u8, part: []const u8) !void {
            const lo = @intFromPtr(blob.ptr);
            const at = @intFromPtr(part.ptr);
            if (at < lo or at + part.len > lo + blob.len) return error.OutsideBlob;
        }
    }.f;
    if (token(input)) |t| try inside(input, t);
    if (mechListMic(input)) |m| try inside(input, m);
}

const fuzzResp_corpus = [_][]const u8{
    &[_]u8{ 0xa1, 0x22, 0x30, 0x20, 0xa0, 0x03, 0x0a, 0x01, 0x01, 0xa1, 0x0c } ++ oid_ntlmssp ++ [_]u8{ 0xa2, 0x0b, 0x04, 0x09 } ++ "NTLMSSP\x00\x02",
    &[_]u8{ 0xa1, 0x23, 0x30, 0x21, 0xa2, 0x0b, 0x04, 0x09 } ++ "NTLMSSP\x00\x03" ++ [_]u8{ 0xa3, 0x12, 0x04, 0x10 } ++ [_]u8{ 0x01, 0, 0, 0 } ++ [_]u8{0xab} ** 12,
    &[_]u8{ 0xa1, 0x07, 0x30, 0x05, 0xa0, 0x03, 0x0a, 0x01, 0x00 },
    &[_]u8{ 0xa1, 0x84, 0x00, 0x00, 0x00, 0x0a, 0x30, 0x82, 0x00, 0x06, 0xa2, 0x81, 0x03, 0x04, 0x01, 0x5a },
};

test "fuzz: SPNEGO NegTokenResp survives arbitrary bytes" {
    try std.testing.fuzz({}, fuzzResp, .{ .corpus = &fuzzResp_corpus });
    try @import("../../testing/fuzzutil.zig").pound(fuzzResp, &fuzzResp_corpus);
}
