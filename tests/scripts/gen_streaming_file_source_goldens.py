# SPDX-License-Identifier: Apache-2.0
"""Capture Spark file stream source option goldens (0.4 row S10b, P4-T022) from a real Spark run.

Output: tests/spark-golden/streaming/file-source/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_file_source_goldens.py --version 4.2.0
"""

from __future__ import annotations

import json
import os
import pathlib
import time

from streaming_golden_lib import SCHEMA, error_of, main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def put(env, name: str, value: int, mtime: int, sub: str = "in") -> pathlib.Path:
    """Write one row, padded to 100 bytes, with a fixed name and modification time."""
    d = env.work / sub
    d.mkdir(parents=True, exist_ok=True)
    path = d / name
    line = json.dumps({"v": value})
    path.write_text(line + " " * (99 - len(line)) + "\n")
    os.utime(path, (mtime, mtime))
    return path


def query(env, path: str, checkpoint: str = "ck", **options) -> dict:
    """One AvailableNow run over `path`; the rows of each batch, or the error."""
    calls: list = []

    def fn(batch, batch_id):
        calls.append({"batchId": batch_id, "rows": sorted(r.v for r in batch.collect())})

    out: dict = {"calls": calls}
    try:
        reader = env.spark.readStream.schema(SCHEMA)
        for k, v in options.items():
            reader = reader.option(k, v)
        q = (
            reader.json(path)
            .writeStream.foreachBatch(fn)
            .option("checkpointLocation", str(env.work / checkpoint))
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()
    except Exception as exc:
        out["error"] = error_of(exc, str(env.work))
    return out


def four(env) -> str:
    now = int(time.time()) - 1000
    for i in range(4):
        put(env, f"f{i}.json", i, now + 10 * i)
    return str(env.work / "in")


@case
def max_bytes_one_file_each(env):
    """Four 100-byte files, maxBytesPerTrigger = 100."""
    return query(env, four(env), maxBytesPerTrigger="100")


@case
def max_bytes_between_files(env):
    """Four 100-byte files, maxBytesPerTrigger = 250."""
    return query(env, four(env), maxBytesPerTrigger="250")


@case
def max_bytes_below_one_file(env):
    """Four 100-byte files, maxBytesPerTrigger = 1."""
    return query(env, four(env), maxBytesPerTrigger="1")


@case
def max_bytes_zero(env):
    """maxBytesPerTrigger = 0."""
    return query(env, four(env), maxBytesPerTrigger="0")


@case
def max_bytes_text(env):
    """maxBytesPerTrigger = abc."""
    return query(env, four(env), maxBytesPerTrigger="abc")


@case
def max_bytes_with_max_files(env):
    """Both read limits at once."""
    return query(env, four(env), maxBytesPerTrigger="100", maxFilesPerTrigger="1")


@case
def max_file_age_first_run(env):
    """A file older than maxFileAge = 1h is present before the first run."""
    now = int(time.time())
    put(env, "old.json", 1, now - 7200)
    put(env, "new.json", 2, now)
    return query(env, str(env.work / "in"), maxFileAge="1h")


@case
def max_file_age_later_run(env):
    """A file older than the newest seen file minus maxFileAge arrives after the first run."""
    now = int(time.time())
    put(env, "new.json", 2, now)
    first = query(env, str(env.work / "in"), maxFileAge="1h")
    put(env, "old.json", 1, now - 7200)
    put(env, "recent.json", 3, now - 60)
    return {"runs": [first, query(env, str(env.work / "in"), maxFileAge="1h")]}


@case
def max_file_age_text(env):
    """maxFileAge = abc."""
    return query(env, four(env), maxFileAge="abc")


@case
def file_name_only_true(env):
    """A second file with a seen file's name, in another directory of the glob, fileNameOnly = true."""
    now = int(time.time()) - 1000
    put(env, "same.json", 1, now, "in/a")
    opts = {"fileNameOnly": "true"}
    first = query(env, str(env.work / "in" / "*"), **opts)
    put(env, "same.json", 2, now + 10, "in/b")
    return {"runs": [first, query(env, str(env.work / "in" / "*"), **opts)]}


@case
def file_name_only_false(env):
    """The same two files with the default fileNameOnly."""
    now = int(time.time()) - 1000
    put(env, "same.json", 1, now, "in/a")
    first = query(env, str(env.work / "in" / "*"))
    put(env, "same.json", 2, now + 10, "in/b")
    return {"runs": [first, query(env, str(env.work / "in" / "*"))]}


@case
def file_name_only_text(env):
    """fileNameOnly = yes."""
    return query(env, four(env), fileNameOnly="yes")


@case
def latest_first_text(env):
    """latestFirst = yes."""
    return query(env, four(env), latestFirst="yes")


@case
def same_path_rewritten(env):
    """A processed file is replaced by new content under the same path."""
    now = int(time.time()) - 1000
    put(env, "f.json", 1, now)
    first = query(env, str(env.work / "in"))
    put(env, "f.json", 2, now + 100)
    return {"runs": [first, query(env, str(env.work / "in"))]}


@case
def hidden_files(env):
    """Files whose names start with a dot or an underscore."""
    now = int(time.time()) - 1000
    for i, name in enumerate(["a.json", ".b.json", "_c.json"]):
        put(env, name, i, now)
    return query(env, str(env.work / "in"))


def clean(env, **options) -> dict:
    """Three batches of one file each, then a wait for the cleaner; what is left on disk."""
    env.spark.conf.set("spark.sql.streaming.fileSource.cleaner.numThreads", "0")
    now = int(time.time()) - 1000
    for i in range(3):
        put(env, f"f{i}.json", i, now + 10 * i)
    out = query(env, str(env.work / "in"), maxFilesPerTrigger="1", **options)

    def names(sub):
        root = env.work / sub
        return sorted(p.name for p in root.rglob("f?.json")) if root.exists() else []

    out["left"] = names("in")
    out["archived"] = names("archive")
    return out


@case
def clean_source_off(env):
    """cleanSource = off."""
    return clean(env, cleanSource="off")


@case
def clean_source_delete(env):
    """cleanSource = delete, three batches in one AvailableNow run, synchronous cleaner."""
    return clean(env, cleanSource="delete")


@case
def clean_source_archive(env):
    """cleanSource = archive with a sourceArchiveDir outside the source path."""
    return clean(env, cleanSource="archive", sourceArchiveDir=str(env.work / "archive"))


@case
def clean_source_archive_without_dir(env):
    """cleanSource = archive with no sourceArchiveDir."""
    return clean(env, cleanSource="archive")


@case
def clean_source_unknown(env):
    """cleanSource = purge."""
    return clean(env, cleanSource="purge")


if __name__ == "__main__":
    main("file-source", CASES)
