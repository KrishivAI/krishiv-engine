#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Goldens of Spark's `image` data source, from real Spark 4.2.1 and 4.3.0 runs.

On the host the script starts one throw-away `docker run --rm` per release and runs itself inside it. PNG,
BMP, GIF, TIFF and WBMP inputs are built here byte by byte; JPEG inputs are encoded by the container's JDK. Every
input's bytes are stored in the fixture (`files`: name -> hex), so a replay writes them to a directory and needs no
encoder.

    python3 tests/scripts/gen_image_source_goldens.py [--only 4.2.1,4.3.0]

A case reads `paths` (relative to the root) with `options` and runs `sql` over the view `t`; `<root>` in a result
stands for the root directory.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import struct
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path

GENERATOR = "tests/scripts/gen_image_source_goldens.py"
IMAGES = {
    "4.2.1": "apache/spark:4.2.1@sha256:0cb70cf0193ec81c93c6c47078208512bbe659dd9dc89535dd2773826f0ea2bf",
    "4.3.0": "apache/spark:4.3.0",
}
W, H = 4, 3


def chunk(tag: bytes, data: bytes) -> bytes:
    return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))


def png(color_type: int, channels: int, depth: int = 8, extra: bytes = b"", max_value: int = 255) -> bytes:
    rows = b""
    for y in range(H):
        rows += b"\0"
        for x in range(W):
            for c in range(channels):
                v = (17 + 53 * x + 79 * y + 101 * c) % (max_value + 1)
                rows += struct.pack(">H", v * 251) if depth == 16 else bytes([v])
    head = struct.pack(">IIBBBBB", W, H, depth, color_type, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", head)
        + extra
        + chunk(b"IDAT", zlib.compress(rows, 9))
        + chunk(b"IEND", b"")
    )


def png_packed(depth: int, extra: bytes = b"") -> bytes:
    """A grayscale PNG of 1, 2 or 4 bits a sample, packed most significant first."""
    rows = b""
    for y in range(H):
        bits = 0
        for x in range(W):
            bits = bits << depth | (x + 3 * y) % (1 << depth)
        pad = -W * depth % 8
        rows += b"\0" + (bits << pad).to_bytes((W * depth + pad) // 8, "big")
    head = struct.pack(">IIBBBBB", W, H, depth, 0, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", head)
        + extra
        + chunk(b"IDAT", zlib.compress(rows, 9))
        + chunk(b"IEND", b"")
    )


def bmp24() -> bytes:
    rows = b"".join(bytes((17 + 53 * x + 79 * y + 101 * c) % 256 for x in range(W) for c in range(3)) for y in range(H))
    info = struct.pack("<IiiHHIIiiII", 40, W, H, 1, 24, 0, len(rows), 2835, 2835, 0, 0)
    return b"BM" + struct.pack("<IHHI", 54 + len(rows), 0, 0, 54) + info + rows


def gif(
    transparent: bool = False, screen: tuple[int, int] = (W, H), at: tuple[int, int] = (0, 0), text: bool = False
) -> bytes:
    """A W x H first frame at `at` on a logical screen of size `screen`."""
    palette = bytes([255, 0, 0, 0, 255, 0, 0, 0, 255, 40, 80, 120])
    codes: list[int] = []
    for i in range(W * H):
        codes += [4, i % 4]  # a clear code before every pixel keeps the code width at 3 bits
    codes.append(5)
    bits = sum(code << (3 * i) for i, code in enumerate(codes))
    data = bits.to_bytes((3 * len(codes) + 7) // 8, "little")
    # A graphic control extension with a transparent colour index (3) makes Java's colour model carry alpha.
    control = bytes([0x21, 0xF9, 4, 1, 0, 0, 3, 0]) if transparent else b""
    if text:  # a plain text extension between the graphic control and the image
        control += bytes([0x21, 0x01, 12]) + struct.pack("<HHHHBBBB", 0, 0, W, H, 1, 1, 0, 1) + b"\x01A\0"
    return (
        b"GIF89a"
        + struct.pack("<HHBBB", *screen, 0x91, 0, 0)
        + palette
        + control
        + b","
        + struct.pack("<HHHHB", *at, W, H, 0)
        + bytes([2, len(data)])
        + data
        + b"\0;"
    )


def tiff(channels: int) -> bytes:
    """An uncompressed little-endian TIFF, one strip: RGB (channels 3) or 8-bit gray (channels 1)."""
    rows = b"".join(
        bytes((17 + 53 * x + 79 * y + 101 * c) % 256 for x in range(W) for c in range(channels)) for y in range(H)
    )
    entries = [
        (256, 3, 1, W),
        (257, 3, 1, H),
        (258, 3, channels, 0),  # patched below when the samples do not fit the value field
        (259, 3, 1, 1),
        (262, 3, 1, 2 if channels == 3 else 1),
        (273, 4, 1, 0),
        (277, 3, 1, channels),
        (278, 3, 1, H),
        (279, 4, 1, len(rows)),
    ]
    ifd_size = 2 + 12 * len(entries) + 4
    bits_at = 8 + ifd_size
    data_at = bits_at + (6 if channels == 3 else 0)
    out = b""
    for tag, kind, count, value in entries:
        if tag == 258:
            value = bits_at if channels == 3 else 8
        if tag == 273:
            value = data_at
        packed = struct.pack("<I", value) if kind == 4 else struct.pack("<HH", value, 0)
        out += struct.pack("<HHI", tag, kind, count) + packed
    body = struct.pack("<H", len(entries)) + out + struct.pack("<I", 0)
    return b"II*\0" + struct.pack("<I", 8) + body + (struct.pack("<HHH", 8, 8, 8) if channels == 3 else b"") + rows


def wbmp(width: int, height: int) -> bytes:
    """A type 0 WBMP: header 0, 0, then the width and height as multi-byte integers, rows packed MSB first."""

    def mb(n: int) -> bytes:
        out = [n & 0x7F]
        while n >> 7:
            n >>= 7
            out.append(0x80 | (n & 0x7F))
        return bytes(reversed(out))

    rows = b""
    for y in range(height):
        bits = [(x * 3 + y) % 5 < 2 for x in range(width)]
        for i in range(0, width, 8):
            chunk_bits = bits[i : i + 8] + [False] * 8
            rows += bytes([sum(int(b) << (7 - j) for j, b in enumerate(chunk_bits[:8]))])
    return b"\0\0" + mb(width) + mb(height) + rows


def host_files() -> dict[str, bytes]:
    rgb = png(2, 3)
    plte = chunk(b"PLTE", bytes([10, 20, 30, 200, 100, 50, 0, 255, 128, 90, 90, 90]))
    return {
        "png/gray.png": png(0, 1),
        "png/gray16.png": png(0, 1, 16),
        "png/gray1.png": png_packed(1),
        "png/gray2.png": png_packed(2),
        "png/gray4.png": png_packed(4),
        "png/gray4_trns.png": png_packed(4, chunk(b"tRNS", struct.pack(">H", 3))),
        "png/gray_trns.png": png(0, 1, extra=chunk(b"tRNS", struct.pack(">H", 17))),
        "png/gray_alpha.png": png(4, 2),
        "png/palette.png": png(3, 1, extra=plte, max_value=3),
        "png/palette_alpha.png": png(3, 1, extra=plte + chunk(b"tRNS", bytes([0, 128, 255, 40])), max_value=3),
        "png/rgb.png": rgb,
        "png/rgb16.png": png(2, 3, 16),
        "png/rgba.png": png(6, 4),
        "png/rgba16.png": png(6, 4, 16),
        "bmp/rgb.bmp": bmp24(),
        "tiff/rgb.tif": tiff(3),
        "tiff/gray.tif": tiff(1),
        "wbmp/a.wbmp": wbmp(8, 2),
        "wbmp/b.wbmp": wbmp(10, 3),
        "gif/four.gif": gif(),
        "gif/transparent.gif": gif(transparent=True),
        "gif/transparent_text.gif": gif(transparent=True, text=True),
        "gif/inside.gif": gif(screen=(8, 6), at=(2, 1)),
        "gif/inside_transparent.gif": gif(transparent=True, screen=(8, 6), at=(2, 1)),
        "gif/beyond.gif": gif(screen=(2, 2)),
        "webp/one.webp": base64.b64decode("UklGRhoAAABXRUJQVlA4TA0AAAAvAAAAEAcQERGIiP4HAA=="),
        "bad/truncated.png": rgb[:40],
        "bad/text.png": b"not an image",
        "bad/empty.png": b"",
        "mixed/ok.png": rgb,
        "mixed/bad.png": b"not an image",
        "parts/k=1/a.png": rgb,
        "parts/k=2/b.png": png(0, 1),
    }


def cases() -> list[dict]:
    pixels = "SELECT image.* FROM t ORDER BY image.origin"
    out = [
        {"name": f"pixels: {d}", "paths": [d], "options": {}, "sql": pixels}
        for d in ["png", "bmp", "gif", "tiff", "wbmp", "webp", "jpeg", "bad", "mixed"]
    ]
    for d in ["bad", "mixed", "webp"]:
        out.append({"name": f"dropInvalid: {d}", "paths": [d], "options": {"dropInvalid": "true"}, "sql": pixels})
        out.append(
            {"name": f"dropInvalid false: {d}", "paths": [d], "options": {"dropInvalid": "false"}, "sql": pixels}
        )
    out += [
        {"name": "schema", "paths": ["png/rgb.png"], "options": {}, "sql": "SELECT * FROM t LIMIT 0"},
        {"name": "count", "paths": ["png"], "options": {}, "sql": "SELECT count(*) FROM t"},
        {"name": "count over invalid", "paths": ["bad"], "options": {}, "sql": "SELECT count(*) FROM t"},
        {"name": "partitions", "paths": ["parts"], "options": {}, "sql": "SELECT k, image.nChannels FROM t ORDER BY k"},
        {
            "name": "glob",
            "paths": ["png"],
            "options": {"pathGlobFilter": "rgb*"},
            "sql": "SELECT image.origin FROM t ORDER BY 1",
        },
        {"name": "dropInvalid not a boolean", "paths": ["mixed"], "options": {"dropInvalid": "yes"}, "sql": pixels},
    ]
    return out


def jdk_jpegs(jvm) -> dict[str, bytes]:
    out = {}
    buffered = jvm.java.awt.image.BufferedImage
    for name, kind in [("jpeg/rgb.jpg", buffered.TYPE_INT_RGB), ("jpeg/gray.jpg", buffered.TYPE_BYTE_GRAY)]:
        img = buffered(16, 16, kind)
        for y in range(16):
            for x in range(16):
                img.setRGB(x, y, (15 * x << 16) | (15 * y << 8) | (7 * (x + y)))
        with tempfile.NamedTemporaryFile(suffix=".jpg") as f:
            if not jvm.javax.imageio.ImageIO.write(img, "jpg", jvm.java.io.File(f.name)):
                raise SystemExit(f"the JDK did not encode {name}")
            out[name] = Path(f.name).read_bytes()
    return out


def inside(release: str) -> None:
    import logging
    import warnings

    from pyspark.sql import SparkSession

    warnings.filterwarnings("ignore")
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    logging.getLogger("SQLQueryContextLogger").disabled = True
    if spark.version != release:
        raise SystemExit(f"image runs Spark {spark.version}, expected {release}")
    files = {**host_files(), **jdk_jpegs(spark.sparkContext._jvm)}
    root = os.path.realpath(tempfile.mkdtemp(prefix="krishiv-image-"))
    for rel, data in files.items():
        p = Path(root, rel)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    def norm(v):
        if isinstance(v, (bytes, bytearray)):
            return {"hex": bytes(v).hex()}
        if isinstance(v, str):
            return v.replace(root, "<root>")
        if hasattr(v, "asDict"):
            return {k: norm(x) for k, x in v.asDict().items()}
        return v

    def run(case: dict) -> dict:
        try:
            reader = spark.read.format("image").options(**case["options"])
            reader.load([f"{root}/{p}" for p in case["paths"]]).createOrReplaceTempView("t")
            df = spark.sql(case["sql"])
            schema = [
                {"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable} for f in df.schema.fields
            ]
            return {"ok": {"schema": schema, "rows": [[norm(v) for v in row] for row in df.collect()]}}
        except Exception as e:
            lines = [norm(x.strip()) for x in str(e).splitlines() if x.strip()]
            causes = [x for x in lines if x.startswith("Caused by")][:4]

            # A bare Java exception has no condition, SQLSTATE or parameters: recorded as nulls.
            def field(error: Exception, name: str):
                get = getattr(error, name, None)
                return get() if get else None

            params = field(e, "getMessageParameters")
            return {
                "error": {
                    "class": field(e, "getCondition"),
                    "sqlstate": field(e, "getSqlState"),
                    "parameters": {k: norm(v) for k, v in params.items()} if params else None,
                    "message": lines[0][:600],
                    "causes": [c[:400] for c in causes],
                }
            }

    doc = {
        "format_version": 1,
        "spark_version": spark.version,
        "image": IMAGES[release],
        "generator": GENERATOR,
        "files": {k: v.hex() for k, v in sorted(files.items())},
    }
    text = json.dumps(doc, indent=1)[:-2] + ',\n "cases": [\n'
    text += ",\n".join("  " + json.dumps({**c, **run(c)}) for c in cases()) + "\n ]\n}\n"
    sys.stdout.write("@@BEGIN\n" + text + "@@END\n")
    spark.stop()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default=",".join(IMAGES))
    ap.add_argument("--inside", help=argparse.SUPPRESS)
    args = ap.parse_args()
    if args.inside:
        inside(args.inside)
        return
    here = Path(__file__).resolve()
    for release in args.only.split(","):
        cmd = [
            *["docker", "run", "--rm", "-e", "TZ=UTC", "-e", "HOME=/tmp", "-v", f"{here.parent}:/work:ro"],
            IMAGES[release],
            *["/opt/spark/bin/spark-submit", "--master", "local[1]", "--driver-memory", "1g"],
            *["--conf", "spark.ui.enabled=false", f"/work/{here.name}", "--inside", release],
        ]
        run = subprocess.run(cmd, capture_output=True, text=True, timeout=540, check=False)
        m = re.search(r"@@BEGIN\n(.*)@@END\n", run.stdout, re.S)
        if run.returncode != 0 or not m:
            sys.exit(f"Spark {release} did not complete:\n{run.stdout[-3000:]}\n{run.stderr[-5000:]}")
        out = here.parents[1] / "fixtures" / f"spark-{release}" / "image-source.json"
        out.write_text(m.group(1), encoding="utf-8")
        print(f"wrote {len(json.loads(m.group(1))['cases'])} cases -> {out}")


if __name__ == "__main__":
    main()
