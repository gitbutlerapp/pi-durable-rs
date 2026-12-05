#!/usr/bin/env python3
"""Writes the image fixtures of crates/pi-durable/tests/diff/pi_images.rs into fixtures/images/.

Every pixel comes from `pattern` below, so the fixtures are synthetic: no photo, nothing personal. PNG, BMP and the
EXIF segments are written here with the standard library. JPEG comes from libjpeg-turbo's `cjpeg`, WebP from libwebp's
`cwebp`, GIF, the interlaced PNG and the large photo from ImageMagick's `magick`; README.md names the versions that
made the checked-in files. The files are checked in, so the tests need none of these tools.

Usage: . scripts/dev-env.sh && python3 fixtures/images/generate.py (flake.nix puts the three tools in the dev shell)
"""

import os
import struct
import subprocess
import tempfile
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))


def pattern(x, y, width, height):
    """An RGBA pixel: gradients across the image, a dark block in the top left quarter and a diagonal line, so that a
    flip, a rotation or a resampling difference changes the output bytes."""
    r = x * 255 // max(1, width - 1)
    g = y * 255 // max(1, height - 1)
    b = (x * 7 + y * 13) % 256
    if x < width // 4 and y < height // 4:
        r, g, b = 20, 30, 40
    if abs(x - 2 * y) < 2:
        r, g, b = 250, 250, 250
    a = 255 if x < width // 2 else (y * 255 // max(1, height - 1))
    return r, g, b, a


def smooth(x, y, width, height):
    """An RGBA pixel of a plain gradient, for the large fixtures, which then compress to little."""
    return x * 255 // max(1, width - 1), y * 255 // max(1, height - 1), 128, 255


def pixels(width, height, fill=pattern):
    return [[fill(x, y, width, height) for x in range(width)] for y in range(height)]


def png_chunk(kind, data):
    body = kind + data
    return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)


def png(width, height, color_type, bit_depth, rows, palette=None, transparency=None):
    """A PNG from `rows` of already packed bytes per row (no filter byte), filter 0 on every row."""
    ihdr = struct.pack(">IIBBBBB", width, height, bit_depth, color_type, 0, 0, 0)
    raw = b"".join(b"\x00" + row for row in rows)
    out = b"\x89PNG\r\n\x1a\n" + png_chunk(b"IHDR", ihdr)
    if palette is not None:
        out += png_chunk(b"PLTE", palette)
    if transparency is not None:
        out += png_chunk(b"tRNS", transparency)
    out += png_chunk(b"IDAT", zlib.compress(raw, 9))
    return out + png_chunk(b"IEND", b"")


def png_past_the_memory_ceiling():
    """A 16000x16000 interlaced RGBA PNG header with 64 zero bytes of data: Adam7 decodes whole, 1 GB, past the
    library's 512 MiB memory, so decoding it traps (crates/pi-durable/src/images/pi_images/processor.rs, tests)."""
    ihdr = struct.pack(">IIBBBBB", 16000, 16000, 8, 6, 0, 0, 1)
    idat = zlib.compress(b"\x00" * 64)
    return (b"\x89PNG\r\n\x1a\n" + png_chunk(b"IHDR", ihdr) + png_chunk(b"IDAT", idat)
            + png_chunk(b"IEND", b""))


def png_rgb(width, height, fill=pattern):
    rows = [bytes(c for (r, g, b, _) in row for c in (r, g, b)) for row in pixels(width, height, fill)]
    return png(width, height, 2, 8, rows)


def png_rgba(width, height):
    rows = [bytes(c for px in row for c in px) for row in pixels(width, height)]
    return png(width, height, 6, 8, rows)


def png_rgb16(width, height):
    # 16 bits per sample: the high byte from the pattern, the low byte varying, so dropping it is visible.
    rows = []
    for y, row in enumerate(pixels(width, height)):
        rows.append(b"".join(struct.pack(">HHH", r << 8 | x % 256, g << 8 | y % 256, b << 8 | 0x80)
                             for x, (r, g, b, _) in enumerate(row)))
    return png(width, height, 2, 16, rows)


def png_palette(width, height):
    # 16 colors, 4 bits per pixel, with a tRNS chunk making two of them see-through.
    colors = [(i * 17, 255 - i * 17, (i * 53) % 256) for i in range(16)]
    palette = b"".join(bytes(c) for c in colors)
    transparency = bytes([0, 128] + [255] * 14)
    rows = []
    for y in range(height):
        indices = [((x // 6) + (y // 4)) % 16 for x in range(width)]
        packed = bytearray()
        for i in range(0, width, 2):
            high = indices[i]
            low = indices[i + 1] if i + 1 < width else 0
            packed.append(high << 4 | low)
        rows.append(bytes(packed))
    return png(width, height, 3, 4, rows, palette, transparency)


def png_gray(width, height):
    rows = [bytes((r + g + b) // 3 for (r, g, b, _) in row) for row in pixels(width, height)]
    return png(width, height, 0, 8, rows)


def bmp24(width, height):
    """A bottom-up 24-bit BMP, rows padded to 4 bytes."""
    stride = (width * 3 + 3) & ~3
    data = bytearray()
    for row in reversed(pixels(width, height)):
        line = bytearray(c for (r, g, b, _) in row for c in (b, g, r))
        line += b"\x00" * (stride - len(line))
        data += line
    header = struct.pack("<2sIHHI", b"BM", 54 + len(data), 0, 0, 54)
    info = struct.pack("<IiiHHIIiiII", 40, width, height, 1, 24, 0, len(data), 2835, 2835, 0, 0)
    return header + info + bytes(data)


def ppm(width, height):
    body = bytes(c for row in pixels(width, height) for (r, g, b, _) in row for c in (r, g, b))
    return b"P6\n%d %d\n255\n" % (width, height) + body


def pam_rgba(width, height):
    body = bytes(c for row in pixels(width, height) for px in row for c in px)
    header = b"P7\nWIDTH %d\nHEIGHT %d\nDEPTH 4\nMAXVAL 255\nTUPLTYPE RGB_ALPHA\nENDHDR\n" % (width, height)
    return header + body


def run(*args, stdin=None):
    return subprocess.run(args, input=stdin, check=True, capture_output=True).stdout


def cjpeg(width, height, *flags):
    return run("cjpeg", "-quality", "90", *flags, stdin=ppm(width, height))


def exif(orientation, little=False):
    """An APP1 segment holding a TIFF header and one IFD with the Orientation tag."""
    if little:
        tiff = b"II*\x00" + struct.pack("<I", 8) + struct.pack("<H", 1)
        tiff += struct.pack("<HHIHH", 0x0112, 3, 1, orientation, 0) + struct.pack("<I", 0)
    else:
        tiff = b"MM\x00*" + struct.pack(">I", 8) + struct.pack(">H", 1)
        tiff += struct.pack(">HHIHH", 0x0112, 3, 1, orientation, 0) + struct.pack(">I", 0)
    payload = b"Exif\x00\x00" + tiff
    return b"\xff\xe1" + struct.pack(">H", len(payload) + 2) + payload


def with_exif(jpeg, orientation, little=False):
    """`jpeg` with an EXIF APP1 right after SOI, before the JFIF APP0, as cameras write it."""
    assert jpeg[:2] == b"\xff\xd8"
    return jpeg[:2] + exif(orientation, little) + jpeg[2:]


def webp_with_exif(webp, orientation):
    """`webp` (a simple lossy file) in the extended format with an EXIF chunk, as webpmux writes it."""
    with tempfile.TemporaryDirectory() as tmp:
        source = os.path.join(tmp, "in.webp")
        meta = os.path.join(tmp, "exif.bin")
        out = os.path.join(tmp, "out.webp")
        with open(source, "wb") as f:
            f.write(webp)
        with open(meta, "wb") as f:
            # The EXIF chunk holds the TIFF header without the "Exif\0\0" prefix.
            f.write(exif(orientation)[10:])
        run("webpmux", "-set", "exif", meta, source, "-o", out)
        with open(out, "rb") as f:
            return f.read()


def from_tool(suffix, tool_args, source_bytes, source_suffix):
    with tempfile.TemporaryDirectory() as tmp:
        source = os.path.join(tmp, "in" + source_suffix)
        out = os.path.join(tmp, "out" + suffix)
        with open(source, "wb") as f:
            f.write(source_bytes)
        run(*[arg.replace("{in}", source).replace("{out}", out) for arg in tool_args])
        with open(out, "rb") as f:
            return f.read()


def magick(args, source_bytes=None, source_suffix=".ppm", suffix=".png"):
    args = ["magick"] + (["{in}"] if source_bytes is not None else []) + args + ["{out}"]
    return from_tool(suffix, args, source_bytes or b"", source_suffix)


# Every fixture: its file name and how it is made. W x H is 96x64 unless the name says otherwise.
W, H = 96, 64


def fixtures():
    jpeg = cjpeg(W, H)
    out = {
        "png-rgb.png": png_rgb(W, H),
        "png-rgba.png": png_rgba(W, H),
        "png-palette.png": png_palette(W, H),
        "png-rgb16.png": png_rgb16(W, H),
        "png-gray.png": png_gray(W, H),
        "png-interlaced.png": magick(["-strip", "-interlace", "PNG", "-define", "png:exclude-chunks=date,time"],
                                     ppm(W, H)),
        "png-1x1.png": png_rgba(1, 1),
        "png-2000x2000.png": png_rgb(2000, 2000, smooth),
        "png-2001x1000.png": png_rgb(2001, 1000, smooth),
        "jpeg-baseline.jpg": jpeg,
        "jpeg-progressive.jpg": cjpeg(W, H, "-progressive"),
        "jpeg-gray.jpg": cjpeg(W, H, "-grayscale"),
        "jpeg-1x1.jpg": cjpeg(1, 1),
        "jpeg-exif-ii-6.jpg": with_exif(jpeg, 6, little=True),
        "bmp-rgb.bmp": bmp24(W, H),
        "gif.gif": magick(["-strip"], ppm(W, H), suffix=".gif"),
        "gif-animated.gif": magick(["-strip", "-delay", "10", "(", "+clone", "-negate", ")"], ppm(W, H),
                                   suffix=".gif"),
        "webp-lossy.webp": from_tool(".webp", ["cwebp", "-quiet", "-q", "80", "{in}", "-o", "{out}"],
                                     ppm(W, H), ".ppm"),
        "webp-lossless.webp": from_tool(".webp", ["cwebp", "-quiet", "-lossless", "{in}", "-o", "{out}"],
                                        pam_rgba(W, H), ".pam"),
        "photo-6000x4000.jpg": magick(["-size", "6000x4000", "gradient:#203060-#f0a040", "-seed", "42",
                                       "-attenuate", "0.4", "+noise", "Gaussian", "-strip", "-quality", "85"],
                                      suffix=".jpg"),
        "text.txt": b"Not an image, just text.\n",
        "png-past-the-memory-ceiling.png": png_past_the_memory_ceiling(),
        "png-signature-only.png": b"\x89PNG\r\n\x1a\n" + b"\x00" * 32,
    }
    for orientation in range(1, 9):
        out[f"jpeg-exif-{orientation}.jpg"] = with_exif(jpeg, orientation)
    out["webp-exif-6.webp"] = webp_with_exif(out["webp-lossy.webp"], 6)
    out["png-truncated.png"] = out["png-rgb.png"][: len(out["png-rgb.png"]) // 2]
    out["jpeg-truncated.jpg"] = jpeg[: len(jpeg) // 2]
    return out


def main():
    for name, data in sorted(fixtures().items()):
        with open(os.path.join(HERE, name), "wb") as f:
            f.write(data)
        print(f"{name}: {len(data)} bytes")


if __name__ == "__main__":
    main()
