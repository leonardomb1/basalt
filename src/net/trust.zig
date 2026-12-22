//! Certificate trust rules std's verification leaves out. `Certificate.Parsed.verify`
//! checks only names, dates and the signature, so any publicly trusted leaf could
//! sign a forged certificate for another host: every issuer a chain uses must
//! assert cA in its basicConstraints.

const std = @import("std");
const Certificate = std.crypto.Certificate;
const der = Certificate.der;

/// The basicConstraints extension, 2.5.29.19.
const basic_constraints_oid = [_]u8{ 0x55, 0x1D, 0x13 };

pub const Error = error{CertificateIssuerNotCa};

/// `subject` signed by `issuer`, which a chain may use only when it is a CA.
pub fn verifyIssuer(subject: Certificate.Parsed, issuer: Certificate.Parsed, now_sec: i64) (Error || Certificate.Parsed.VerifyError)!void {
    if (!isCa(issuer)) return error.CertificateIssuerNotCa;
    return subject.verify(issuer, now_sec);
}

/// Whether `p` asserts cA in a basicConstraints extension; a v1 certificate, one
/// without the extension, or one that cannot be read is no CA.
pub fn isCa(p: Certificate.Parsed) bool {
    return caFlag(p) catch false;
}

fn caFlag(p: Certificate.Parsed) !bool {
    if (p.version != .v3) return false;
    const bytes = p.certificate.buffer;
    const tbs_end = p.message_slice.end;
    var i = p.pub_key_slice.end;
    while (i < tbs_end) {
        const outer = try element(bytes, i, tbs_end);
        i = outer.slice.end;
        if (outer.identifier.class != .context_specific or outer.identifier.tag != .bitstring) continue;
        const exts = try element(bytes, outer.slice.start, outer.slice.end);
        var e = exts.slice.start;
        while (e < exts.slice.end) {
            const ext = try element(bytes, e, exts.slice.end);
            e = ext.slice.end;
            const oid = try element(bytes, ext.slice.start, ext.slice.end);
            if (!std.mem.eql(u8, bytes[oid.slice.start..oid.slice.end], &basic_constraints_oid)) continue;
            var value = try element(bytes, oid.slice.end, ext.slice.end);
            if (value.identifier.tag == .boolean) value = try element(bytes, value.slice.end, ext.slice.end);
            const seq = try element(bytes, value.slice.start, value.slice.end);
            if (seq.slice.start == seq.slice.end) return false;
            const ca = try element(bytes, seq.slice.start, seq.slice.end);
            return ca.identifier.tag == .boolean and ca.slice.end - ca.slice.start == 1 and bytes[ca.slice.start] != 0;
        }
        return false;
    }
    return false;
}

/// A certificate from the network, `bytes` holding exactly its DER, parsed with
/// every bound checked. std's `Certificate.parse` trusts its input: its
/// `der.Element.parse` reads and slices wherever a length points, so a server's
/// malformed certificate read past its buffer. This walks every element std's
/// parse reads, each checked to lie inside its parent, and what std reads again
/// later: the subjectAltName `verifyHostName` walks and an RSA key's two integers
/// `rsa.PublicKey.parseDer` reads. It returns std's `Parsed`, so std's checks of
/// names, dates and signatures work on it, and std's own parse of the same bytes
/// stays inside them.
pub fn parse(bytes: []const u8) !Certificate.Parsed {
    if (bytes.len > std.math.maxInt(u32)) return error.CertificateFieldHasInvalidLength;
    const b = bytes;
    const n: u32 = @intCast(b.len);
    const cert = try element(b, 0, n);
    if (cert.identifier.tag != .sequence or cert.slice.end != n) return error.CertificateFieldHasWrongDataType;
    const tbs = try element(b, cert.slice.start, cert.slice.end);
    const first = try element(b, tbs.slice.start, tbs.slice.end);
    const version = try Certificate.parseVersion(b, first);
    const serial = if (@as(u8, @bitCast(first.identifier)) == 0xa0) try element(b, first.slice.end, tbs.slice.end) else first;
    const tbs_sig = try element(b, serial.slice.end, tbs.slice.end);
    const issuer = try element(b, tbs_sig.slice.end, tbs.slice.end);
    const validity = try element(b, issuer.slice.end, tbs.slice.end);
    const not_before = try element(b, validity.slice.start, validity.slice.end);
    const not_after = try element(b, not_before.slice.end, validity.slice.end);
    const subject = try element(b, validity.slice.end, tbs.slice.end);
    const cv = Certificate{ .buffer = b, .index = 0 };

    const spki = try element(b, subject.slice.end, tbs.slice.end);
    const alg_id = try element(b, spki.slice.start, spki.slice.end);
    const alg_oid = try element(b, alg_id.slice.start, alg_id.slice.end);
    const pub_key_algo: Certificate.Parsed.PubKeyAlgo = switch (try Certificate.parseAlgorithmCategory(b, alg_oid)) {
        inline else => |tag| @unionInit(Certificate.Parsed.PubKeyAlgo, @tagName(tag), {}),
        .X9_62_id_ecPublicKey => .{ .X9_62_id_ecPublicKey = try Certificate.parseNamedCurve(b, try element(b, alg_oid.slice.end, alg_id.slice.end)) },
    };
    const pub_key = try bitString(b, try element(b, alg_id.slice.end, spki.slice.end));
    if (pub_key_algo == .rsaEncryption) try rsaKey(b[pub_key.start..pub_key.end]);

    var common_name = der.Element.Slice.empty;
    var ni = subject.slice.start;
    while (ni < subject.slice.end) {
        const rdn = try element(b, ni, subject.slice.end);
        var ri = rdn.slice.start;
        while (ri < rdn.slice.end) {
            const atav = try element(b, ri, rdn.slice.end);
            var ai = atav.slice.start;
            while (ai < atav.slice.end) {
                const ty = try element(b, ai, atav.slice.end);
                const val = try element(b, ty.slice.end, atav.slice.end);
                ai = val.slice.end;
                const attr = Certificate.parseAttribute(b, ty) catch |e| switch (e) {
                    error.CertificateHasUnrecognizedObjectId => continue,
                    else => return e,
                };
                if (attr == .commonName) common_name = val.slice;
            }
            ri = atav.slice.end;
        }
        ni = rdn.slice.end;
    }

    const sig_algo = try element(b, tbs.slice.end, cert.slice.end);
    const algorithm = try Certificate.parseAlgorithm(b, try element(b, sig_algo.slice.start, sig_algo.slice.end));
    const sig = try bitString(b, try element(b, sig_algo.slice.end, cert.slice.end));

    var san = der.Element.Slice.empty;
    if (version != .v1 and spki.slice.end < tbs.slice.end) {
        const outer = try element(b, spki.slice.end, tbs.slice.end);
        if (outer.identifier.tag == .bitstring) {
            const exts = try element(b, outer.slice.start, outer.slice.end);
            var ei = exts.slice.start;
            while (ei < exts.slice.end) {
                const ext = try element(b, ei, exts.slice.end);
                ei = ext.slice.end;
                const oid = try element(b, ext.slice.start, ext.slice.end);
                const id = Certificate.parseExtensionId(b, oid) catch |e| switch (e) {
                    error.CertificateHasUnrecognizedObjectId => continue,
                    else => return e,
                };
                const critical = try element(b, oid.slice.end, ext.slice.end);
                const value = if (critical.identifier.tag == .boolean) try element(b, critical.slice.end, ext.slice.end) else critical;
                if (id == .subject_alt_name) {
                    try generalNames(b[value.slice.start..value.slice.end]);
                    san = value.slice;
                }
            }
        }
    }

    return .{
        .certificate = cv,
        .common_name_slice = common_name,
        .issuer_slice = issuer.slice,
        .subject_slice = subject.slice,
        .signature_slice = sig,
        .signature_algorithm = algorithm,
        .message_slice = .{ .start = cert.slice.start, .end = tbs.slice.end },
        .pub_key_algo = pub_key_algo,
        .pub_key_slice = pub_key,
        .validity = .{ .not_before = try Certificate.parseTime(cv, not_before), .not_after = try Certificate.parseTime(cv, not_after) },
        .subject_alt_name_slice = san,
        .version = version,
    };
}

/// A BIT STRING's bits, after its unused-bits byte, which must be 0.
fn bitString(b: []const u8, e: der.Element) !der.Element.Slice {
    if (e.identifier.tag != .bitstring) return error.CertificateFieldHasWrongDataType;
    if (e.slice.end == e.slice.start or b[e.slice.start] != 0) return error.CertificateHasInvalidBitString;
    return .{ .start = e.slice.start + 1, .end = e.slice.end };
}

/// An RSAPublicKey (RFC 8017 A.1.1): SEQUENCE { modulus INTEGER, publicExponent
/// INTEGER } filling the key, as `rsa.PublicKey.parseDer` reads it.
fn rsaKey(k: []const u8) !void {
    if (k.len > std.math.maxInt(u32)) return error.CertificateFieldHasInvalidLength;
    const n: u32 = @intCast(k.len);
    const seq = try element(k, 0, n);
    if (seq.identifier.tag != .sequence or seq.slice.end != n) return error.CertificateFieldHasWrongDataType;
    const modulus = try element(k, seq.slice.start, seq.slice.end);
    const exponent = try element(k, modulus.slice.end, seq.slice.end);
    if (modulus.identifier.tag != .integer or exponent.identifier.tag != .integer or exponent.slice.end != seq.slice.end)
        return error.CertificateFieldHasWrongDataType;
    if (modulus.slice.end == modulus.slice.start or exponent.slice.end == exponent.slice.start) return error.CertificateFieldHasInvalidLength;
}

/// The subjectAltName's GeneralNames filling its extension's value, as
/// `Parsed.verifyHostName` walks them.
fn generalNames(v: []const u8) !void {
    if (v.len > std.math.maxInt(u32)) return error.CertificateFieldHasInvalidLength;
    const n: u32 = @intCast(v.len);
    const names = try element(v, 0, n);
    var i = names.slice.start;
    while (i < names.slice.end) i = (try element(v, i, names.slice.end)).slice.end;
}

/// A DER element at `i` whose header and contents both end by `limit`.
fn element(bytes: []const u8, i: u32, limit: u32) !der.Element {
    if (limit > bytes.len or i + 2 > limit) return error.CertificateFieldHasInvalidLength;
    const size = bytes[i + 1];
    if (size >> 7 != 0 and i + 2 + (size & 0x7F) > limit) return error.CertificateFieldHasInvalidLength;
    const e = try der.Element.parse(bytes, i);
    if (e.slice.end < e.slice.start or e.slice.end > limit) return error.CertificateFieldHasInvalidLength;
    return e;
}

/// Adds to `bundle` each of `ders` that is a CA and verifies against a certificate
/// already there, repeating to a fixpoint so order does not matter; true if the
/// bundle grew. A leaf is never trusted as an anchor, however it chains.
pub fn grow(gpa: std.mem.Allocator, bundle: *Certificate.Bundle, ders: []const []const u8, now_sec: i64) bool {
    var used = std.bit_set.IntegerBitSet(64).initEmpty();
    var added = false;
    var progress = true;
    while (progress) {
        progress = false;
        for (ders[0..@min(ders.len, 64)], 0..) |d, i| {
            if (used.isSet(i)) continue;
            const parsed = parse(d) catch {
                used.set(i);
                continue;
            };
            if (!isCa(parsed)) {
                used.set(i);
                continue;
            }
            bundle.verify(parsed, now_sec) catch continue;
            const start: u32 = @intCast(bundle.bytes.items.len);
            bundle.bytes.appendSlice(gpa, d) catch return added;
            bundle.parseCert(gpa, start, now_sec) catch return added;
            used.set(i);
            progress = true;
            added = true;
        }
    }
    return added;
}

/// The roots a verifying connection trusts: the system's, and the PEM file
/// `extra` names (`envBundle`), a private CA's, added to them.
pub fn roots(gpa: std.mem.Allocator, bundle: *Certificate.Bundle, extra: ?[]const u8) !void {
    try bundle.rescan(gpa);
    if (extra) |path| try bundle.addCertsFromFilePath(gpa, std.fs.cwd(), path);
}

/// Where `roots` finds the system's CA certificates on Linux, as
/// `std.crypto.Certificate.Bundle.rescan` looks: the first of `system_files` that
/// exists, else every file in each of `system_dirs`; a sandboxed kernel lets itself
/// read them (`cli/kernel.zig`).
pub const system_files = [_][]const u8{
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/pki/tls/cacert.pem",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/ssl/cert.pem",
};
pub const system_dirs = [_][]const u8{ "/etc/ssl/certs", "/etc/pki/tls/certs", "/system/etc/security/cacerts" };

/// A PEM file of CA certificates the environment names, and the variable that did.
pub const EnvBundle = struct { path: []const u8, from: []const u8 };

/// BASALT_CA_BUNDLE, else SSL_CERT_FILE (as OpenSSL, curl and Python read it), or
/// null when neither is set; the caller frees `path`.
pub fn envBundle(gpa: std.mem.Allocator) ?EnvBundle {
    for ([_][]const u8{ "BASALT_CA_BUNDLE", "SSL_CERT_FILE" }) |name| {
        const path = std.process.getEnvVarOwned(gpa, name) catch continue;
        if (path.len > 0) return .{ .path = path, .from = name };
        gpa.free(path);
    }
    return null;
}

/// Why a TLS handshake that failed with `e` most likely did, for an error message: the
/// connection lost, no CA certificate where this process looks for them, or a server
/// chain the ones found do not verify. Null when `e` is no handshake's.
pub fn handshakeWhy(gpa: std.mem.Allocator, e: anyerror) ?[]const u8 {
    switch (e) {
        error.TlsHandshakeInterrupted => return "the connection was lost before the TLS handshake ended",
        error.TlsInitializationFailed, error.CertificateBundleLoadFailure => {},
        else => return null,
    }
    if (rootCount(gpa) > 0)
        return "the TLS handshake failed, most often because the server's certificate chain does not verify against the trusted CA certificates; a private CA's PEM file goes in BASALT_CA_BUNDLE";
    return "no CA certificates were found to verify the server with (the system's are read from /etc/ssl/certs/ca-certificates.crt and the other usual places); install the ca-certificates package, or name a PEM file in BASALT_CA_BUNDLE or SSL_CERT_FILE";
}

/// How many CA certificates a verifying connection would trust, the system's and
/// the environment's file together; 0 when none can be read.
fn rootCount(gpa: std.mem.Allocator) usize {
    var bundle: Certificate.Bundle = .{};
    defer bundle.deinit(gpa);
    bundle.rescan(gpa) catch {};
    if (envBundle(gpa)) |env| {
        defer gpa.free(env.path);
        bundle.addCertsFromFilePath(gpa, std.fs.cwd(), env.path) catch {};
    }
    return bundle.map.count();
}

const testing = std.testing;
const fixtures = struct {
    const root = @embedFile("testdata/root.der");
    const inter = @embedFile("testdata/inter.der");
    const server = @embedFile("testdata/server.der");
    const leaf = @embedFile("testdata/leaf.der");
    const forged = @embedFile("testdata/forged.der");
    const rsa = @embedFile("testdata/rsa.der");
    const all = [_][]const u8{ root, inter, server, leaf, forged, rsa };
};

fn parseDer(d: []const u8) !Certificate.Parsed {
    return (Certificate{ .buffer = d, .index = 0 }).parse();
}

fn bundleOf(gpa: std.mem.Allocator, d: []const u8) !Certificate.Bundle {
    var b: Certificate.Bundle = .{};
    try b.bytes.appendSlice(gpa, d);
    try b.parseCert(gpa, 0, std.time.timestamp());
    return b;
}

test "isCa reads basicConstraints: roots and intermediates are CAs, leaves are not" {
    try testing.expect(isCa(try parseDer(fixtures.root)));
    try testing.expect(isCa(try parseDer(fixtures.inter)));
    try testing.expect(!isCa(try parseDer(fixtures.server)));
    try testing.expect(!isCa(try parseDer(fixtures.leaf)));
    try testing.expect(!isCa(try parseDer(fixtures.forged)));
}

test "a leaf signed by a trusted leaf is refused as the chain's issuer, one signed by an intermediate CA is not" {
    const now = std.time.timestamp();
    const forged = try parseDer(fixtures.forged);
    const leaf = try parseDer(fixtures.leaf);
    try forged.verify(leaf, now);
    try testing.expectError(error.CertificateIssuerNotCa, verifyIssuer(forged, leaf, now));
    try verifyIssuer(try parseDer(fixtures.server), try parseDer(fixtures.inter), now);
}

test "grow trusts an intermediate CA that chains to the bundle, never a leaf" {
    const gpa = testing.allocator;
    var b = try bundleOf(gpa, fixtures.root);
    defer b.deinit(gpa);
    try testing.expect(!grow(gpa, &b, &.{ fixtures.forged, fixtures.leaf }, std.time.timestamp()));
    try testing.expectError(error.CertificateIssuerNotFound, b.verify(try parseDer(fixtures.forged), std.time.timestamp()));
    try testing.expect(grow(gpa, &b, &.{ fixtures.server, fixtures.inter }, std.time.timestamp()));
    try b.verify(try parseDer(fixtures.server), std.time.timestamp());
}

test "isCa refuses a basicConstraints whose lengths run past the certificate" {
    var bad = fixtures.inter.*;
    const at = std.mem.indexOf(u8, &bad, &basic_constraints_oid).?;
    bad[at + basic_constraints_oid.len + 4] = 0x7F;
    const p = parseDer(&bad) catch return;
    try testing.expect(!isCa(p));
}

test "roots adds a private CA's PEM to the system's, and an unreadable one is an error" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var pem = std.array_list.Managed(u8).init(testing.allocator);
    defer pem.deinit();
    try pem.appendSlice("-----BEGIN CERTIFICATE-----\n");
    const enc = std.base64.standard.Encoder;
    const b64 = try testing.allocator.alloc(u8, enc.calcSize(fixtures.root.len));
    defer testing.allocator.free(b64);
    _ = enc.encode(b64, fixtures.root);
    try pem.appendSlice(b64);
    try pem.appendSlice("\n-----END CERTIFICATE-----\n");
    try tmp.dir.writeFile(.{ .sub_path = "ca.pem", .data = pem.items });
    const path = try tmp.dir.realpathAlloc(testing.allocator, "ca.pem");
    defer testing.allocator.free(path);

    var system: Certificate.Bundle = .{};
    defer system.deinit(testing.allocator);
    try roots(testing.allocator, &system, null);
    var with: Certificate.Bundle = .{};
    defer with.deinit(testing.allocator);
    try roots(testing.allocator, &with, path);
    try testing.expectEqual(system.map.count() + 1, with.map.count());

    var bad: Certificate.Bundle = .{};
    defer bad.deinit(testing.allocator);
    try testing.expectError(error.FileNotFound, roots(testing.allocator, &bad, "/nonexistent/ca.pem"));
}

test "parse: what std parses of a well-formed certificate, field for field" {
    for (fixtures.all) |d| {
        const mine = try parse(d);
        const theirs = try parseDer(d);
        try testing.expectEqualSlices(u8, theirs.subject(), mine.subject());
        try testing.expectEqualSlices(u8, theirs.issuer(), mine.issuer());
        try testing.expectEqualSlices(u8, theirs.pubKey(), mine.pubKey());
        try testing.expectEqualSlices(u8, theirs.signature(), mine.signature());
        try testing.expectEqualSlices(u8, theirs.message(), mine.message());
        try testing.expectEqualSlices(u8, theirs.commonName(), mine.commonName());
        try testing.expectEqualSlices(u8, theirs.subjectAltName(), mine.subjectAltName());
        try testing.expectEqual(theirs.validity, mine.validity);
        try testing.expectEqual(theirs.signature_algorithm, mine.signature_algorithm);
        try testing.expectEqual(theirs.version, mine.version);
    }
    try (try parse(fixtures.rsa)).verifyHostName("a.rsa.test");
    try verifyIssuer(try parse(fixtures.server), try parse(fixtures.inter), std.time.timestamp());
}

test "parse: a truncated certificate or one with bytes past it is refused, never read past" {
    for (fixtures.all) |d| {
        for (0..d.len) |n| try testing.expect(std.meta.isError(parse(d[0..n])));
        var longer: [2048]u8 = undefined;
        @memcpy(longer[0..d.len], d);
        longer[d.len] = 0;
        try testing.expect(std.meta.isError(parse(longer[0 .. d.len + 1])));
    }
    try testing.expect(std.meta.isError(parse("not a certificate")));
}

test "parse: a mutated certificate it takes is one std parses, checks names on and reads the key of, inside its bytes" {
    var prng = std.Random.DefaultPrng.init(0x509);
    const r = prng.random();
    var m: [2048]u8 = undefined;
    for (fixtures.all) |d| {
        for (0..10_000) |_| {
            @memcpy(m[0..d.len], d);
            for (0..r.uintLessThan(usize, 6) + 1) |_| m[r.uintLessThan(usize, d.len)] = r.int(u8);
            const p = parse(m[0..d.len]) catch continue;
            const theirs = parseDer(m[0..d.len]) catch continue;
            try testing.expectEqualSlices(u8, theirs.pubKey(), p.pubKey());
            p.verifyHostName("rsa.test") catch {};
            _ = isCa(p);
            if (p.pub_key_algo == .rsaEncryption) _ = Certificate.rsa.PublicKey.parseDer(p.pubKey()) catch {};
        }
    }
}
