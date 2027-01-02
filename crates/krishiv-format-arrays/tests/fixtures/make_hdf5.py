# SPDX-License-Identifier: Apache-2.0
r"""Writes the HDF5 files that `tests/hdf5.rs` reads, with h5py, hdf5plugin and netCDF4.

    uv run --no-project --python 3.13 --with h5py==3.15.1 --with hdf5plugin==6.0.0 --with netCDF4==1.7.3 \
        python make_hdf5.py OUT

OUT must not exist. `expected.json` holds what h5py reads back: for each file and dataset the shape and one entry per
column, with the elements little-endian and without padding, in hex.
"""

import json
import subprocess
import sys
from pathlib import Path

import h5py
import hdf5plugin
import numpy as np

NUMBERS = ["i1", "i2", "i4", "i8", "u1", "u2", "u4", "u8", "f2", "f4", "f8", "c8", "c16"]
TEXT = ["", "a", "zwölf", "日本", "long " * 20]


def ramp(dtype: str, count: int) -> np.ndarray:
    """Values that compress and differ in more than the low byte."""
    values = np.arange(count, dtype="i8") // 3 * 257
    if np.dtype(dtype).itemsize == 1:
        values = values % 127
    elif np.dtype(dtype).kind == "f":
        values = values % 4001 / 4
    elif np.dtype(dtype).kind == "c":
        values = values * (1 + 2j)
    return values.astype(dtype)


def filters(f: h5py.File) -> None:
    data = ramp("<i4", 600).reshape(20, 30)
    known = {
        "gzip": {"compression": "gzip"},
        "gzip_shuffle_fletcher": {"compression": "gzip", "shuffle": True, "fletcher32": True},
        "lzf": {"compression": "lzf"},
        "lzf_shuffle": {"compression": "lzf", "shuffle": True},
        "scaleoffset": {"scaleoffset": 0},
        "bzip2": hdf5plugin.BZip2(),
        "lz4": hdf5plugin.LZ4(),
        "lz4_blocks": hdf5plugin.LZ4(nbytes=64),
        "zstd": hdf5plugin.Zstd(),
    }
    for name in ["blosclz", "lz4", "lz4hc", "zlib", "zstd"]:
        known[f"blosc_{name}"] = hdf5plugin.Blosc(cname=name, shuffle=hdf5plugin.Blosc.SHUFFLE)
    known["blosc_bits"] = hdf5plugin.Blosc(cname="lz4", shuffle=hdf5plugin.Blosc.BITSHUFFLE)
    for name, options in known.items():
        f.create_dataset(f"filter/{name}", data=data, chunks=(7, 8), **options)
    # Data that does not compress is stored as it is, with the filter masked out.
    noise = np.random.default_rng(1).integers(0, 256, 500, dtype="u1")
    f.create_dataset("filter/noise_lzf", data=noise, chunks=(100,), compression="lzf")
    f.create_dataset("filter/noise_lz4", data=noise, chunks=(100,), **hdf5plugin.LZ4())


def layouts(f: h5py.File) -> None:
    f.create_dataset("layout/one", data=ramp("<i2", 50), chunks=(50,))
    f.create_dataset("layout/many", data=ramp("<i2", 1500), chunks=(1,))
    f.create_dataset("layout/growing", data=ramp("<i2", 700), chunks=(2,), maxshape=(None,))
    f.create_dataset("layout/growing_gzip", data=ramp("<i2", 90), chunks=(2,), maxshape=(None,), compression="gzip")
    square = ramp("<i2", 900).reshape(30, 30)
    f.create_dataset("layout/growing_twice", data=square, chunks=(2, 3), maxshape=(None, None))
    sparse = f.create_dataset("layout/sparse", (40,), "<i4", chunks=(8,), fillvalue=-7)
    sparse[17] = 1
    f.create_dataset("layout/unwritten", (5,), "<f4", fillvalue=2.5)
    f.create_dataset("layout/unwritten_chunks", (5,), "<f4", chunks=(2,), fillvalue=2.5)
    compact = h5py.h5p.create(h5py.h5p.DATASET_CREATE)
    compact.set_layout(h5py.h5d.COMPACT)
    made = h5py.h5d.create(f["layout"].id, b"compact", h5py.h5t.STD_I32LE, h5py.h5s.create_simple((6,)), compact)
    made.write(h5py.h5s.ALL, h5py.h5s.ALL, np.arange(6, dtype="<i4"))
    f["layout/scalar"] = np.float64(1.5)
    f["layout/null"] = h5py.Empty("<i4")
    f.create_dataset("layout/no_rows", (0, 3), "<i4", chunks=(4, 3), maxshape=(None, 3))


def types(f: h5py.File) -> None:
    for name in NUMBERS:
        for order in "<>":
            f[f"type/{name}_{'le' if order == '<' else 'be'}"] = ramp(order + name, 24).reshape(2, 3, 4)
    f["type/bool"] = np.array([True, False, True])
    colour = h5py.enum_dtype({"RED": 0, "GREEN": 300, "BLUE": -2}, basetype=">i2")
    f.create_dataset("type/enum", data=np.array([300, -2, 0]), dtype=colour)
    f["type/opaque"] = np.array([b"ab\0", b"\1\2\3"], dtype="V3")
    f["type/text"] = TEXT
    f.create_dataset("type/text_gzip", data=TEXT, chunks=(2,), compression="gzip")
    f["type/fixed_text"] = np.array([b"", b"a", b"four"], dtype="S4")
    lists = f.create_dataset("type/lists", (3,), h5py.vlen_dtype(np.dtype(">i4")))
    lists[0] = [1, 2, 300]
    lists[2] = [-1]
    arrays = f.create_dataset("type/array", (2,), np.dtype((">f4", (2, 3))))
    arrays[...] = ramp("f4", 12).reshape(2, 2, 3)
    f["type/array_field"] = np.array([(1, [2, 300])], dtype=[("n", "u1"), ("a", ">i2", (2,))])
    # With gaps between the fields and at the end.
    inner = np.dtype([("x", "<f8"), ("tag", "S2")])
    row = np.dtype(
        {
            "names": ["id", "at", "name", "z", "inner", "text"],
            "formats": ["u1", ">i8", "S3", "<c8", inner, h5py.string_dtype()],
            "offsets": [0, 8, 16, 20, 32, 48],
            "itemsize": 64,
        }
    )
    rows = [(1, -5, b"ab", 1 + 2j, (0.5, b"x"), "first"), (2, 1 << 40, b"abc", -1j, (-0.5, b"yz"), "zweite ü")]
    f["type/rows"] = np.array(rows, dtype=row)
    # A type with a name of its own, which the dataset refers to.
    f["type/named"] = np.dtype([("x", ">i4"), ("y", "<f4")])
    f.create_dataset(
        "type/of_named", data=np.array([(1, 0.5), (-2, 300)], dtype=f["type/named"].dtype), dtype=f["type/named"]
    )


def links(f: h5py.File) -> None:
    loop = f.create_group("links/loop")
    loop["back"] = f["links"]
    f["links/soft"] = h5py.SoftLink("/type/bool")
    f["links/dangling"] = h5py.SoftLink("/nowhere")
    f["links/elsewhere"] = h5py.ExternalLink("other.h5", "/data")


def refused(path: Path) -> None:
    with h5py.File(path, "w", libver="latest") as f:
        f["data"] = np.arange(4)
        f["reference"] = np.array([f["data"].ref], dtype=h5py.ref_dtype)
        layout = h5py.VirtualLayout((4,), "<i8")
        layout[:] = h5py.VirtualSource(f["data"])
        f.create_virtual_dataset("virtual", layout)
        f.create_dataset("external", (4,), "<i4", external=[("other.raw", 0, 16)])
        f.create_dataset("blosc2", data=np.arange(50), chunks=(50,), **hdf5plugin.Blosc2())
        narrow = h5py.h5t.STD_U16LE.copy()
        narrow.set_precision(12)
        h5py.h5d.create(f.id, b"twelve_bits", narrow, h5py.h5s.create_simple((4,)))
        field = h5py.h5t.create(h5py.h5t.COMPOUND, 8)
        field.insert(b"whole", 0, h5py.h5t.STD_I32LE)
        field.insert(b"narrow", 4, narrow)
        inside = {
            b"twelve_bits_in_struct": field,
            b"twelve_bits_in_array": h5py.h5t.array_create(narrow, (3,)),
            b"twelve_bits_in_list": h5py.h5t.vlen_create(narrow),
        }
        for name, kind in inside.items():
            h5py.h5d.create(f.id, name, kind, h5py.h5s.create_simple((4,)))
        nested = h5py.vlen_dtype(h5py.string_dtype())
        f.create_dataset("lists_of_text", (1,), nested)


def full_rows(path: Path) -> None:
    """Compounds with no gap, whose text column needs offsets besides its bytes."""
    row = np.dtype([("raw", "V16"), ("text", "S16")])
    with h5py.File(path, "w", libver="latest") as f:
        f["one"] = np.array([(b"r" * 16, b"t" * 16)], dtype=row)
        f.create_dataset("chunked", data=np.array([(b"r" * 16, b"t" * 16)] * 2, dtype=row), chunks=(1,))


def padded_rows(path: Path) -> None:
    """One 48-byte row that is 33 bytes with its offsets: a nested compound of mostly padding, and a full text."""
    inner = np.dtype({"names": ["x"], "formats": ["u1"], "offsets": [0], "itemsize": 32})
    with h5py.File(path, "w", libver="latest") as f:
        f["one"] = np.array([((7,), b"t" * 16)], dtype=[("inner", inner), ("text", "S16")])


def packed(dtype: np.dtype, values: np.ndarray) -> bytes:
    """`values` little-endian, fields back to back."""
    if dtype.subdtype:
        dtype = dtype.base
    if dtype.names and h5py.check_dtype(ref=dtype) is None:
        flat = values.reshape(-1)
        fields = [
            np.frombuffer(packed(dtype[n], flat[n]), "u1").reshape(len(flat), -1) for n in dtype.names if len(flat)
        ]
        return np.concatenate(fields, axis=1).tobytes() if fields else b""
    return values.astype(dtype.newbyteorder("<")).tobytes()


def column(dtype: np.dtype, values: np.ndarray) -> dict:
    """One column as `Elements` holds it."""
    if h5py.check_string_dtype(dtype):
        return {"variable": [(v.encode() if isinstance(v, str) else bytes(v)).hex() for v in values.reshape(-1)]}
    base = h5py.check_vlen_dtype(dtype)
    if base is not None:
        # h5py 3.15.1 returns big-endian sequences without swapping them, so
        # their bytes are already the file's.
        def sequence(v: np.ndarray) -> np.ndarray:
            return np.asarray(v).view(base) if base.byteorder == ">" else np.asarray(v, base)

        return {"variable": [packed(base, sequence(v)).hex() for v in values.reshape(-1)]}
    return {"fixed": packed(dtype, values).hex()}


def expected(path: Path) -> dict:
    out = {}

    def visit(name: str, item: object) -> None:
        if not isinstance(item, h5py.Dataset):
            return
        if item.shape is None:
            out["/" + name] = {"shape": [], "columns": {name.split("/")[-1]: {"fixed": ""}}}
            return
        values = np.asarray(item[()])
        if item.dtype.names:
            columns = {n: column(item.dtype[n], values[n]) for n in item.dtype.names}
        else:
            columns = {name.split("/")[-1]: column(item.dtype, values)}
        out["/" + name] = {"shape": list(item.shape), "columns": columns}

    with h5py.File(path) as f:
        f.visititems(visit)
    return out


def main() -> None:
    out = Path(sys.argv[1])
    out.mkdir(parents=True)
    for libver in ["earliest", "latest"]:
        with h5py.File(out / f"{libver}.h5", "w", libver=libver) as f:
            for part in [filters, layouts, types, links]:
                part(f)
    # In a process of its own: netCDF4 cannot write when h5py was imported first.
    subprocess.run([sys.executable, Path(__file__).with_name("make_netcdf.py"), out / "netcdf.nc"], check=True)
    refused(out / "refused.h5")
    full_rows(out / "full_rows.h5")
    padded_rows(out / "padded_rows.h5")
    good = ["earliest.h5", "latest.h5", "netcdf.nc"]
    text = json.dumps({name: expected(out / name) for name in good}, indent=0, sort_keys=True)
    (out / "expected.json").write_text(text + "\n")


main()
