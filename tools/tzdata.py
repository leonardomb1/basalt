"""Builds src/base/tzdata.bin, the IANA time zone database basalt carries, from a
zoneinfo folder (its TZif files, and tzdata.zi for the version and the links a
distribution may ship apart, as Debian's tzdata-legacy does with US/Eastern).

    python3 tools/tzdata.py /usr/share/zoneinfo src/base/tzdata.bin

The file is a little-endian u32, the body's length, then the body as raw DEFLATE.
The body (`tz.zig` reads it):
    "BTZ1", u8 n + the tzdata version
    varint names, each u8 n + the name and varint its data's index, sorted by name
    varint datas, each varint n + n bytes:
        u8 offsets, each a zigzag varint (seconds east of UTC)
        u8 the offset before the first transition, as an index into them
        varint transitions, each a zigzag varint delta from the one before (from 0)
          in UTC seconds and u8 the offset index from it on
        u8 n + the POSIX TZ rule past the last transition
Only the 64-bit (v2+) block is kept; leap seconds are dropped, as basalt does not
count them. The output is the same for the same input.
"""
import os
import struct
import sys
import zlib

SKIP = {"localtime", "posixrules", "Factory"}


def tzif(b):
    def header(o):
        if b[o:o + 4] != b"TZif":
            raise ValueError("not TZif")
        return b[o + 4], struct.unpack(">6I", b[o + 20:o + 44]), o + 44

    ver, (isut, isstd, leap, tc, ty, ch), o = header(0)
    if ver == 0:
        raise ValueError("a v1 file has no 64-bit block")
    o += tc * 4 + tc + ty * 6 + ch + leap * 8 + isstd + isut
    _, (isut, isstd, leap, tc, ty, ch), o = header(o)
    times = struct.unpack(">%dq" % tc, b[o:o + 8 * tc])
    o += 8 * tc
    idx = b[o:o + tc]
    o += tc
    types = [struct.unpack(">i", b[o + 6 * i:o + 6 * i + 4])[0] for i in range(ty)]
    o += 6 * ty + ch + leap * 12 + isstd + isut
    end = b.index(b"\n", o + 1)
    return tuple(times), tuple(types[k] for k in idx), types[0], b[o + 1:end]


def varint(x):
    out = bytearray()
    while True:
        low, x = x & 0x7F, x >> 7
        if x:
            out.append(low | 0x80)
        else:
            out.append(low)
            return bytes(out)


def zigzag(x):
    return (x << 1) ^ (x >> 63)


def encode(zone):
    times, offs, first, foot = zone
    uniq = sorted(set(offs) | {first})
    if len(uniq) > 255 or len(foot) > 255:
        raise ValueError("too many offsets or too long a rule")
    out = bytearray([len(uniq)])
    for u in uniq:
        out += varint(zigzag(u))
    out.append(uniq.index(first))
    out += varint(len(times))
    prev = 0
    for t, o in zip(times, offs):
        out += varint(zigzag(t - prev))
        out.append(uniq.index(o))
        prev = t
    out.append(len(foot))
    out += foot
    return bytes(out)


def main(root, dest):
    zi = open(os.path.join(root, "tzdata.zi"), encoding="utf-8").read().splitlines()
    version = zi[0].split()[-1] if zi and zi[0].startswith("# version") else "unknown"
    zones = {}
    for d, dirs, files in os.walk(root):
        dirs.sort()
        for f in sorted(files):
            name = os.path.relpath(os.path.join(d, f), root)
            if name in SKIP or name.startswith(("right/", "posix/")):
                continue
            b = open(os.path.join(d, f), "rb").read()
            if b[:4] == b"TZif":
                zones[name] = tzif(b)
    for line in zi:
        parts = line.split()
        if len(parts) == 3 and parts[0] == "L" and parts[2] not in zones and parts[1] in zones:
            zones[parts[2]] = zones[parts[1]]
    datas, index = [], {}
    names = bytearray()
    for name in sorted(zones):
        enc = encode(zones[name])
        if enc not in index:
            index[enc] = len(datas)
            datas.append(enc)
        names += bytes([len(name)]) + name.encode() + varint(index[enc])
    body = bytearray(b"BTZ1") + bytes([len(version)]) + version.encode()
    body += varint(len(zones)) + names + varint(len(datas))
    for enc in datas:
        body += varint(len(enc)) + enc
    c = zlib.compressobj(9, zlib.DEFLATED, -15, 9)
    packed = c.compress(bytes(body)) + c.flush()
    with open(dest, "wb") as out:
        out.write(struct.pack("<I", len(body)) + packed)
    print(f"tzdata {version}: {len(zones)} names, {len(datas)} zones, {len(body)} bytes, {len(packed) + 4} packed")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
