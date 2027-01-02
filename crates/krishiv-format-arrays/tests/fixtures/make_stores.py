# SPDX-License-Identifier: Apache-2.0
"""Writes the Zarr stores that `tests/stores.rs` reads, with zarr-python and numcodecs.

    uv run --no-project --with zarr==3.1.3 --with numcodecs==0.18.0 python make_stores.py OUT

OUT must not exist. Each store `v2` and `v3` is a group with consolidated metadata. Beside them
`<store>.expected/<array>` holds the elements that zarr-python reads back, little-endian in row order;
`<array>.json` holds the values of a text or binary array instead.
"""

import json
import sys
import warnings
from pathlib import Path

import numcodecs
import numpy as np
import zarr
from zarr import codecs

NUMBERS = ["b1", "i1", "i2", "i4", "i8", "u1", "u2", "u4", "u8", "f2", "f4", "f8", "c8", "c16"]
TEXT = np.array(["", "a", "zwölf", "日本", "long " * 20], dtype=object)


def ramp(dtype: str, shape: tuple[int, ...]) -> np.ndarray:
    """Values that compress and differ in more than the low byte."""
    count = int(np.prod(shape))
    values = np.arange(count, dtype="i8") // 3 * 257
    kind = np.dtype(dtype).kind
    if kind == "b":
        values = values % 2
    elif np.dtype(dtype).itemsize == 1:
        values = values % 127
    elif kind == "f":
        values = values % 4001 / 4
    elif kind == "c":
        values = values * (1 + 2j)
    return values.astype(dtype).reshape(shape)


def expect(out: Path, group: zarr.Group) -> None:
    out.mkdir()
    for name, array in group.arrays():
        data = np.asarray(array[...])
        if data.dtype.kind in "OT":
            values = [v.hex() if isinstance(v, bytes) else str(v) for v in data.ravel()]
            (out / f"{name}.json").write_text(json.dumps(values))
        else:
            little = data.astype(data.dtype.newbyteorder("<"))
            (out / name).write_bytes(little.tobytes("C"))


def v2(root: zarr.Group) -> None:
    def add(name: str, data: np.ndarray, chunks: tuple[int, ...], **options: object) -> None:
        options = {"compressors": None, "filters": None, **options}
        array = root.create_array(name, shape=data.shape, chunks=chunks, dtype=data.dtype, **options)
        array[...] = data

    for dtype in NUMBERS:
        add(f"little_{dtype}", ramp(f"<{dtype}", (5,)), (3,))
        if np.dtype(dtype).itemsize > 1:
            add(f"big_{dtype}", ramp(f">{dtype}", (5,)), (3,))
    add("fixed_bytes", np.array([b"ab", b"", b"xyz"], dtype="S3"), (2,))
    add("fixed_text", np.array(["ab", "", "zwö"], dtype="<U3"), (2,))
    add("dates", np.array([0, 1, "NaT"], dtype="<M8[s]"), (2,))
    add("column_order", ramp("<i4", (5, 4, 3)), (2, 3, 2), order="F")
    add("nested_keys", ramp("<i4", (4, 4)), (2, 2), chunk_key_encoding={"name": "v2", "separator": "/"})

    big = ramp("<i4", (800,))
    for name, codec in {
        "gzip": numcodecs.GZip(5),
        "zlib": numcodecs.Zlib(5),
        "bz2": numcodecs.BZ2(5),
        "zstd": numcodecs.Zstd(3),
        "lz4": numcodecs.LZ4(),
    }.items():
        add(name, big, (600,), compressors=codec)
    for inner in ["blosclz", "lz4", "lz4hc", "zlib", "zstd"]:
        for shuffle in [0, 1, 2]:
            codec = numcodecs.Blosc(cname=inner, clevel=5, shuffle=shuffle)
            add(f"blosc_{inner}_{shuffle}", big, (600,), compressors=codec)
    # Several blocks: whole small ones, and large ones with a stream per byte of the element.
    blocks = numcodecs.Blosc(cname="lz4", clevel=5, shuffle=1, blocksize=256)
    add("blosc_blocks", ramp("<f8", (403,)), (403,), compressors=blocks)
    steps = (np.arange(10000) // 500).astype("<f8")
    blocks = numcodecs.Blosc(cname="lz4", clevel=5, shuffle=1, blocksize=1024)
    add("blosc_split_blocks", steps, (10000,), compressors=blocks)
    noise = np.random.default_rng(1).integers(0, 1 << 32, 300, dtype="<u4")
    add("blosc_noise", noise, (300,), compressors=numcodecs.Blosc(cname="lz4", shuffle=1))
    add("shuffle", big, (600,), filters=[numcodecs.Shuffle(4)], compressors=numcodecs.Zlib(5))
    add("delta", big, (600,), filters=[numcodecs.Delta(dtype="<i4")], compressors=numcodecs.Zlib(5))

    text = root.create_array("text", shape=TEXT.shape, chunks=(2,), dtype=str, compressors=None)
    text[...] = TEXT
    missing = root.create_array("missing", shape=(6,), chunks=(2,), dtype="<i4", fill_value=-7)
    missing[2:3] = 5


def v3(root: zarr.Group) -> None:
    def add(name: str, data: np.ndarray, chunks: tuple[int, ...], **options: object) -> None:
        options = {"compressors": None, "filters": None, **options}
        array = root.create_array(name, shape=data.shape, chunks=chunks, dtype=data.dtype, **options)
        array[...] = data

    for dtype in NUMBERS:
        add(f"little_{dtype}", ramp(f"<{dtype}", (5,)), (3,))
    add("big", ramp("<i4", (5, 4)), (2, 3), serializer=codecs.BytesCodec(endian="big"))
    add("transposed", ramp("<i4", (5, 4, 3)), (2, 3, 2), filters=[codecs.TransposeCodec(order=(2, 0, 1))])
    add("v2_keys", ramp("<i4", (4, 4)), (2, 2), chunk_key_encoding={"name": "v2", "separator": "."})

    big = ramp("<i4", (800,))
    add("gzip", big, (600,), compressors=codecs.GzipCodec(level=5))
    add("zstd", big, (600,), compressors=codecs.ZstdCodec(level=3, checksum=True))
    add("crc32c", big, (600,), compressors=[codecs.GzipCodec(level=5), codecs.Crc32cCodec()])
    for shuffle in ["noshuffle", "shuffle", "bitshuffle"]:
        add(f"blosc_{shuffle}", big, (600,), compressors=codecs.BloscCodec(cname="zstd", shuffle=shuffle))

    sharded = ramp("<i4", (10, 9))
    add("sharded", sharded, (2, 3), shards=(4, 6), compressors=codecs.ZstdCodec())
    start = codecs.ShardingCodec(chunk_shape=(2, 3), index_location="start")
    add("sharded_start", sharded, (4, 6), serializer=start)
    holes = root.create_array("sharded_holes", shape=(12,), chunks=(2,), shards=(6,), dtype="<i4", fill_value=9)
    holes[2:4] = [1, 2]

    text = root.create_array("text", shape=TEXT.shape, chunks=(2,), dtype=str, dimension_names=["x"])
    text[...] = TEXT
    missing = root.create_array("missing", shape=(6,), chunks=(2,), dtype="<f4", fill_value=np.nan)
    missing[2:3] = 5
    root.create_array("scalar", shape=(), chunks=(), dtype="<i4", compressors=None)[...] = 42


def main() -> None:
    warnings.simplefilter("ignore")
    out = Path(sys.argv[1])
    out.mkdir()
    for version, fill in ((2, v2), (3, v3)):
        path = out / f"v{version}"
        root = zarr.create_group(path, zarr_format=version, attributes={"title": "fixtures"})
        fill(root)
        zarr.consolidate_metadata(path, zarr_format=version)
        expect(out / f"v{version}.expected", root)


if __name__ == "__main__":
    main()
