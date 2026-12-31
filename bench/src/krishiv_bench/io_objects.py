# SPDX-License-Identifier: Apache-2.0
"""Object-storage cases of ``krishiv-io-bench``: a scan of many small Parquet files on MinIO, cold and warm.

``scan-cold`` is an engine's first read of a prefix uploaded just before it, so none of its caches can hold it;
``scan-warm`` reads the same prefix again. MinIO and its page cache are warm in both.
"""

from __future__ import annotations

import contextlib
import shutil
import tempfile
from pathlib import Path

import pyarrow.parquet as papq

from . import io_data, io_tables

STEPS = ("scan-cold", "scan-warm")


def split(rows: int, files: int) -> list[Path]:
    """The source table as ``files`` Parquet files, written once."""
    out = io_data.root_dir(rows) / f"objects-{files}"
    if not out.is_dir():
        table = papq.read_table(io_data.input_path(rows, "parquet"))
        tmp = Path(tempfile.mkdtemp(prefix=".tmp-", dir=out.parent))
        step, longer = divmod(rows, files)  # the first ``longer`` files hold one row more
        start = 0
        try:
            for i in range(files):
                length = step + (i < longer)
                papq.write_table(table.slice(start, length), tmp / f"part-{i:05d}.parquet")
                start += length
            tmp.chmod(0o755)
            try:
                tmp.rename(out)
            except OSError:
                if not out.is_dir():  # not another run's finished directory
                    raise
        finally:
            shutil.rmtree(tmp, ignore_errors=True)  # already gone if it was renamed
    parts = sorted(out.glob("*.parquet"))
    held = sum(papq.read_metadata(p).num_rows for p in parts)
    if len(parts) != files or held != rows:  # the report names the number of files
        raise ValueError(f"{out} holds {len(parts)} files of {held} rows, not {files} of {rows}: remove it")
    return parts


def filesystem():
    from pyarrow import fs

    return fs.S3FileSystem(
        endpoint_override=io_tables.MINIO["endpoint"],
        access_key=io_tables.MINIO["access_key"],
        secret_key=io_tables.MINIO["secret_key"],
        scheme="http",
        allow_bucket_creation=True,
    )


def upload(parts: list[Path], prefix: str) -> None:
    s3 = filesystem()
    for part in parts:
        with s3.open_output_stream(f"{io_tables.BUCKET}/{prefix}/{part.name}") as out:
            out.write(part.read_bytes())


def remove(prefix: str) -> None:
    with contextlib.suppress(FileNotFoundError):  # an upload that failed before its first object
        filesystem().delete_dir(f"{io_tables.BUCKET}/{prefix}")


def prefix(engine: str, iteration: int) -> str:
    return f"objects/{io_tables.RUN}/{engine}-{iteration}"
