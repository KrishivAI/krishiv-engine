# SPDX-License-Identifier: Apache-2.0
"""Capture Spark memory, foreach and console sink goldens (0.4 row S10b, P4-T024) from a real Spark run.

Output: tests/spark-golden/streaming/sinks/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_sinks_goldens.py --version 4.2.0
"""

from __future__ import annotations

import json
import subprocess
import sys

from streaming_golden_lib import UUID, error_of, main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def memory(env, mode: str, df=None, checkpoint: str | None = "ck") -> dict:
    """One AvailableNow run into the memory sink `t`; the table's rows afterwards, or the error."""
    out: dict = {}
    try:
        df = env.stream() if df is None else df
        w = df.writeStream.format("memory").queryName("t").outputMode(mode)
        if checkpoint:
            w = w.option("checkpointLocation", str(env.work / checkpoint))
        w.trigger(availableNow=True).start().awaitTermination()
        out["table"] = sorted(list(r) for r in env.spark.table("t").collect())
    except Exception as exc:
        out["error"] = error_of(exc, str(env.work))
    return out


def counts(env):
    df = env.stream()
    return df.groupBy((df.v % 2).alias("k")).count()


@case
def memory_append(env):
    """Append mode over one file."""
    env.add_file([2, 1])
    return memory(env, "append")


@case
def memory_complete(env):
    """Complete mode over a grouped count."""
    env.add_file([1, 2, 3])
    return memory(env, "complete", counts(env))


@case
def memory_update(env):
    """Update mode over a grouped count."""
    env.add_file([1, 2, 3])
    return memory(env, "update", counts(env))


@case
def memory_append_restart(env):
    """Append mode, then a restart from the same checkpoint."""
    env.add_file([1])
    first = memory(env, "append")
    env.add_file([2])
    return {"runs": [first, memory(env, "append")]}


@case
def memory_complete_restart(env):
    """Complete mode, then a restart from the same checkpoint with one more file."""
    env.add_file([1, 2])
    first = memory(env, "complete", counts(env))
    env.add_file([3])
    return {"runs": [first, memory(env, "complete", counts(env))]}


@case
def memory_same_name_new_checkpoint(env):
    """A second, finished-then-started query with the same name and another checkpoint."""
    env.add_file([1])
    first = memory(env, "append")
    return {"runs": [first, memory(env, "append", checkpoint="ck2")]}


class Writer:
    """A foreach writer that appends one JSON line per call to a file."""

    def __init__(self, path: str, accept: bool, fail_at: int | None):
        self.path, self.accept, self.fail_at = path, accept, fail_at

    def log(self, event: list) -> None:
        with open(self.path, "a") as f:
            f.write(json.dumps(event) + "\n")

    def open(self, partition_id, epoch_id):
        self.log(["open", partition_id, epoch_id])
        return self.accept

    def process(self, row):
        self.log(["process", row.v])
        if row.v == self.fail_at:
            raise RuntimeError("injected")

    def close(self, error):
        self.log(["close", None if error is None else "error"])


def foreach(env, accept=True, fail_at=None, files=([1, 2],)) -> dict:
    log = env.work / "events.jsonl"
    log.write_text("")
    out: dict = {}
    for values in files:
        env.add_file(values)
    try:
        df = env.stream(maxFilesPerTrigger="1").coalesce(1)
        (
            df.writeStream.foreach(Writer(str(log), accept, fail_at))
            .option("checkpointLocation", str(env.work / "ck"))
            .trigger(availableNow=True)
            .start()
            .awaitTermination()
        )
    except Exception as exc:
        error = error_of(exc, str(env.work))
        # The message embeds a Python traceback with host paths; the class is the contract.
        out["error"] = {k: error.get(k) for k in ("kind", "python_type", "condition", "sqlstate")}
    out["events"] = [json.loads(line) for line in log.read_text().splitlines()]
    return out


@case
def foreach_two_epochs(env):
    """Two files, one per epoch, one partition: the calls in order."""
    return foreach(env, files=([1, 2], [3]))


@case
def foreach_open_false(env):
    """open returns False."""
    return foreach(env, accept=False)


@case
def foreach_process_raises(env):
    """process raises on the second of three rows."""
    return foreach(env, fail_at=2, files=([1, 2, 3],))


CONSOLE = """
import sys
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
opts = dict(a.split("=", 1) for a in sys.argv[2:])
df = s.readStream.schema("v BIGINT, s STRING").json(sys.argv[1])
w = df.writeStream.format("console")
for k, v in opts.items():
    w = w.option(k, v)
try:
    w.trigger(availableNow=True).start().awaitTermination()
except Exception as e:
    print("error: " + (e.getMessage() if hasattr(e, "getMessage") else str(e)).splitlines()[0])
"""


def console(env, rows: int, **options) -> dict:
    """The stdout of one console-sink run over one file of `rows` rows, in a child process."""
    d = env.work / "console"
    d.mkdir()
    text = "".join(json.dumps({"v": i, "s": "abcdefghijklmnopqrstuvwxyz"}) + "\n" for i in range(rows))
    (d / "f.json").write_text(text)
    args = [f"{k}={v}" for k, v in options.items()]
    run = subprocess.run(
        [sys.executable, "-c", CONSOLE, str(d), *args], capture_output=True, text=True, timeout=180, check=True
    )
    return {"stdout": UUID.sub("<uuid>", run.stdout.replace(str(env.work), "<work>"))}


@case
def console_defaults(env):
    """22 rows, no options: the default row count and truncation."""
    return console(env, 22)


@case
def console_num_rows(env):
    """Three rows, numRows = 2."""
    return console(env, 3, numRows="2")


@case
def console_no_truncate(env):
    """One row, truncate = false."""
    return console(env, 1, truncate="false")


@case
def console_num_rows_text(env):
    """numRows = abc."""
    return console(env, 1, numRows="abc")


if __name__ == "__main__":
    main("sinks", CASES)
