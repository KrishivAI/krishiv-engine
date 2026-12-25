# SPDX-License-Identifier: Apache-2.0
"""Capture goldens of Spark's file sink log (`_spark_metadata`, 0.4 row stream-file-sink) from a real Spark run.

The `mark_*` and `foreign_*` cases put entries into the log that Krishiv's sink writes and record what Spark makes of
them. Sizes and modification times of real files are replaced by placeholders.

Output: tests/spark-golden/streaming/file-sink-log/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_file_sink_log_goldens.py --version 4.2.0
"""

from __future__ import annotations

import json
import pathlib
import shutil

from streaming_golden_lib import error_of, main, scrub

CASES: dict = {}
OLD_MS = 1_600_000_000_000
INTERVAL = "spark.sql.streaming.fileSink.log.compactInterval"
CLEANUP_DELAY = "spark.sql.streaming.fileSink.log.cleanupDelay"
RETAIN = "spark.sql.streaming.minBatchesToRetain"


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def write(env, values: list[int], out: str = "out", ckpt: str = "ckpt", part: str | None = None, **options) -> dict:
    """Adds one input file and runs the sink over what is new. `part` is a SQL expression for the partition column."""
    env.add_file(values)
    df = env.stream().coalesce(1)
    if part:
        df = df.selectExpr("v", f"{part} AS p")
    writer = df.writeStream.format("parquet").options(**options).option("checkpointLocation", str(env.work / ckpt))
    if part:
        writer = writer.partitionBy("p")
    q = writer.trigger(availableNow=True).start(str(env.work / out))
    try:
        q.awaitTermination()
    except Exception as exc:
        return error_of(exc, str(env.work))
    finally:
        q.stop()
    return {"kind": "ok"}


def log_dir(env, out: str = "out") -> pathlib.Path:
    return env.work / out / "_spark_metadata"


def log(env, out: str = "out") -> dict:
    """Every file of the log: name -> its lines, the entries in a fixed order."""
    files = {}
    for f in sorted(log_dir(env, out).iterdir()):
        if f.name.startswith("."):
            continue
        head, *rest = f.read_text().split("\n")
        entries = []
        for line in rest:
            e = json.loads(line)
            if not e["isDir"]:
                e["size"] = "<size>" if e["size"] > 0 else e["size"]
                if e["modificationTime"] != OLD_MS:
                    e["modificationTime"] = "<ms>"
            entries.append(scrub(json.dumps(e, separators=(",", ":")), str(env.work)))
        files[f.name] = [head, *sorted(entries)]
    return files


def read(env, out: str = "out") -> dict:
    try:
        df = env.spark.read.parquet(str(env.work / out))
        return {"schema": df.schema.simpleString(), "rows": sorted([list(r) for r in df.collect()], key=str)}
    except Exception as exc:
        return error_of(exc, str(env.work))


def edit(env, name: str, change, out: str = "out") -> None:
    """Rewrites one log file; its Hadoop checksum file goes, as an object store has none."""
    path = log_dir(env, out) / name
    path.write_text(change(path.read_text() if path.exists() else ""))
    (path.parent / f".{name}.crc").unlink(missing_ok=True)


def mark(env, commit: int, out: str = "out", modified: int = OLD_MS) -> str:
    writer = f"_spark_metadata/krishiv-mark/v1/q/s/{commit}/-/1/1"
    return entry(f"{(env.work / out).as_uri()}/{writer}", 0, True, modified)


def entry(path: str, size: int, is_dir: bool, modified: int = OLD_MS) -> str:
    fields = {"path": path, "size": size, "isDir": is_dir, "modificationTime": modified}
    fields |= {"blockReplication": 1, "blockSize": 0, "action": "add"}
    return json.dumps(fields, separators=(",", ":"))


def with_conf(env, fn, **conf):
    for key, value in conf.items():
        env.spark.conf.set(key, value)
    try:
        return fn()
    finally:
        for key in conf:
            env.spark.conf.unset(key)


@case
def three_batches(env):
    """Three batches with the defaults: the log files and what a batch read returns."""
    runs = [write(env, [i]) for i in range(3)]
    return {"runs": runs, "log": log(env), "read": read(env)}


@case
def compaction(env):
    """Five batches with a compact interval of 2: which ids are compact files and what they hold."""
    runs = with_conf(env, lambda: [write(env, [i]) for i in range(5)], **{INTERVAL: "2"})
    return {"runs": runs, "log": log(env), "read": read(env)}


@case
def cleanup(env):
    """Six batches with interval 2, no cleanup delay and one batch to retain: which log files are left."""
    conf = {INTERVAL: "2", CLEANUP_DELAY: "0", RETAIN: "1"}
    runs = with_conf(env, lambda: [write(env, [i]) for i in range(6)], **conf)
    return {"runs": runs, "files": sorted(log(env)), "read": read(env)}


@case
def path_encoding(env):
    """A sink directory with a space and partition values with a space, %, #, +, a slash and a non-ASCII letter."""
    part = "element_at(array('a b', 'a%b', 'a#b', 'a+b', 'a/b', 'é'), CAST(v AS INT))"
    run = write(env, [1, 2, 3, 4, 5, 6], out="o ut", part=part)
    return {"run": run, "log": log(env, "o ut"), "read": read(env, "o ut")}


@case
def empty_batch(env):
    """A batch whose input file has no rows, after one that has a row."""
    runs = [write(env, [1]), write(env, [])]
    return {"runs": runs, "log": log(env), "read": read(env)}


@case
def used_directory_new_checkpoint(env):
    """A second query with a new checkpoint writes to a directory that has a log of two batches."""
    runs = [write(env, [1]), write(env, [2])]
    runs.append(write(env, [3], ckpt="other"))
    return {"runs": runs, "log": log(env), "read": read(env)}


@case
def mark_read(env):
    """A log file with a Krishiv commit mark (an entry with isDir = true) is read."""
    run = write(env, [1])
    edit(env, "0", lambda text: f"{text}\n{mark(env, 1)}")
    return {"run": run, "read": read(env)}


@case
def mark_read_partitioned(env):
    """The same with a partitioned table: does the mark's path disturb partition inference?"""
    run = write(env, [1, 2], part="v % 2")
    edit(env, "0", lambda text: f"{text}\n{mark(env, 1)}")
    return {"run": run, "read": read(env)}


@case
def mark_only(env):
    """The only log file holds a mark and no data file."""
    log_dir(env).mkdir(parents=True)
    edit(env, "0", lambda _: f"v1\n{mark(env, 1)}")
    return {"read": read(env)}


@case
def mark_compacted(env):
    """Spark goes on with the query and compacts the log file that has a mark."""

    def runs():
        first = write(env, [1])
        edit(env, "0", lambda text: f"{text}\n{mark(env, 1)}")
        return [first, write(env, [2])]

    done = with_conf(env, runs, **{INTERVAL: "2"})
    return {"runs": done, "log": log(env), "read": read(env)}


@case
def mark_compacted_with_retention(env):
    """The same with retention = 1h: the mark is years old, the data files are new."""

    def runs():
        first = write(env, [1], retention="1h")
        edit(env, "0", lambda text: f"{text}\n{mark(env, 1)}")
        return [first, write(env, [2], retention="1h")]

    done = with_conf(env, runs, **{INTERVAL: "2"})
    return {"runs": done, "log": log(env), "read": read(env)}


@case
def foreign_config_file(env):
    """`_spark_metadata/krishiv.json` lies next to the log files; Spark reads and then writes."""
    first = write(env, [1])
    edit(env, "krishiv.json", lambda _: '{"version":1}')
    before = read(env)
    second = write(env, [2])
    (log_dir(env) / "krishiv.json").unlink()
    return {"runs": [first, second], "read_before": before, "files": sorted(log(env)), "read": read(env)}


def moved(env, directory: str) -> dict:
    """Moves the partitioned table's files under `directory`, names them there in the log, and reads."""
    run = write(env, [1, 2], part="v % 2")
    base = env.work / "out"
    (base / directory).mkdir(parents=True)
    for p in sorted(base.glob("p=*")):
        shutil.move(str(p), str(base / directory / p.name))
    edit(env, "0", lambda text: text.replace("/out/p=", f"/out/{directory}/p="))
    return {"run": run, "read": read(env)}


@case
def foreign_staging_directory(env):
    """A partitioned table's logged files lie under `stage/`, between the table's path and `p=`."""
    return moved(env, "stage")


@case
def foreign_hidden_staging_directory(env):
    """The same under `_stage/`."""
    return moved(env, "_stage")


if __name__ == "__main__":
    main("file-sink-log", CASES)
