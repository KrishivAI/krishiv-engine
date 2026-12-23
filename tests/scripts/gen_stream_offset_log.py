#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Record what Spark writes to a streaming query's offset log (0.4 S2, P4-T001).

Runs a REAL Spark (never from memory) in a throw-away container and keeps, for each case, the raw lines of every
`offsets/<n>` file (the entry, its confs and its sources' offsets), the batches that were committed, the rows each
batch gave the sink and each batch's `eventTime` progress. Three cases:

- `empty_first_batch`: a socket source whose server never sends a row. Does batch 0 run with an empty input?
- `one_watermark`: a windowed count with a watermark over files, stopped and started again.
- `two_watermarks_one_silent`: a union of two sources, each with its own watermark. After a restart only one side
  gets rows: which watermark does the first record carry, and which rows are late?

Times in the input are epoch seconds; only `batchTimestampMs` is replaced (by 0), because it is the wall clock.
Usage (from the repo root):

    docker run --rm -v "$PWD/tests/scripts:/work:ro" apache/spark:4.2.0 \
        /opt/spark/bin/spark-submit --master 'local[2]' /work/gen_stream_offset_log.py \
        > tests/fixtures/spark-4.2.0/stream-offset-log.json

The fixture goes to stdout (the container user cannot write the mount); Spark logs go to stderr.
"""

import json
import re
import socket
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

Rows = dict[str, list[list]]


def drop_file(directory: Path, name: str, seconds: list[int]) -> None:
    """Puts one JSON file of event times into a source directory, in one step."""
    hidden = directory / f"_{name}"
    hidden.write_text("".join(json.dumps({"s": s}) + "\n" for s in seconds))
    hidden.rename(directory / f"{name}.json")


def read_log(checkpoint: Path) -> dict:
    """The offset log's raw lines and the committed batch ids."""

    def batches(kind: str) -> list[Path]:
        files = (p for p in (checkpoint / kind).glob("*") if p.name.isdigit())
        return sorted(files, key=lambda p: int(p.name))

    def lines(path: Path) -> list[str]:
        return re.sub(r'"batchTimestampMs":\d+', '"batchTimestampMs":0', path.read_text()).split("\n")

    return {
        "offsets": {p.name: lines(p) for p in batches("offsets")},
        "commits": [int(p.name) for p in batches("commits")],
    }


def start(df: DataFrame, checkpoint: Path, rows: Rows) -> StreamingQuery:
    """Starts `df` with a sink that keeps every batch's rows."""

    def keep(batch: DataFrame, batch_id: int) -> None:
        rows[str(batch_id)] = sorted(list(r) for r in batch.collect())

    return df.writeStream.foreachBatch(keep).option("checkpointLocation", str(checkpoint)).start()


def progress(query: StreamingQuery) -> list[dict]:
    """Batch id, event-time progress and late rows of each batch of one run."""
    out = []
    for p in (json.loads(x.json) for x in query.recentProgress):
        late = [op.get("numRowsDroppedByWatermark") for op in p.get("stateOperators", [])]
        out.append(
            {"batch": p["batchId"], "rows": p["numInputRows"], "eventTime": p.get("eventTime", {}), "late": late}
        )
    return out


def empty_first_batch(spark: SparkSession, root: Path) -> dict:
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]
        rows: Rows = {}
        df = spark.readStream.format("socket").option("host", "127.0.0.1").option("port", port).load()
        query = start(df, root / "checkpoint", rows)
        committed = root / "checkpoint" / "commits" / "0"
        deadline = time.monotonic() + 60
        while not committed.exists():
            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))
            if time.monotonic() > deadline:
                raise RuntimeError("the first batch did not commit within 60 s")
            time.sleep(0.1)
        query.stop()
    return {**read_log(root / "checkpoint"), "rows": rows}


def windowed_count(spark: SparkSession, sources: list[tuple[Path, str]]) -> DataFrame:
    """Rows per 10 s window over the union of `sources`, each with its own watermark delay."""
    parts = []
    for path, delay in sources:
        part = spark.readStream.schema("s long").json(str(path))
        parts.append(part.select(F.timestamp_seconds("s").alias("ts")).withWatermark("ts", delay))
    df = parts[0]
    for part in parts[1:]:
        df = df.union(part)
    counts = df.groupBy(F.window("ts", "10 seconds").alias("w")).count()
    return counts.select(F.unix_seconds("w.start").alias("start"), "count")


def runs(make: Callable[[], DataFrame], root: Path, steps: list[list[list[tuple[Path, str, list[int]]]]]) -> dict:
    """One query run per entry of `steps`; within a run, each entry's files are dropped and then processed."""
    out = []
    for run in steps:
        rows: Rows = {}
        # The first files are there before the start, so the run's first batch has them.
        for path, name, seconds in run[0]:
            drop_file(path, name, seconds)
        query = start(make(), root / "checkpoint", rows)
        query.processAllAvailable()
        for files in run[1:]:
            for path, name, seconds in files:
                drop_file(path, name, seconds)
            query.processAllAvailable()
        out.append({"rows": rows, "progress": progress(query)})
        query.stop()
    return {**read_log(root / "checkpoint"), "runs": out}


def one_watermark(spark: SparkSession, root: Path) -> dict:
    a = root / "a"
    a.mkdir()
    steps = [
        [[(a, "0", [100, 105])], [(a, "1", [130])]],
        # 95 is late for the watermark of the batch before the stop, 125 is not.
        [[(a, "2", [95, 125, 160])]],
    ]
    return runs(lambda: windowed_count(spark, [(a, "5 seconds")]), root, steps)


def two_watermarks_one_silent(spark: SparkSession, root: Path) -> dict:
    a, b = root / "a", root / "b"
    a.mkdir()
    b.mkdir()
    steps = [
        [[(a, "0", [100]), (b, "0", [40])], [(a, "1", [200]), (b, "1", [60])]],
        # Side b is silent from here on: its watermark is not known to the new run.
        [[(a, "2", [35, 55, 300])], [(a, "3", [45, 400])]],
    ]
    return runs(lambda: windowed_count(spark, [(a, "10 seconds"), (b, "0 seconds")]), root, steps)


def main() -> None:
    spark = (
        SparkSession.builder.appName("stream-offset-log")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    cases = {}
    for case in (empty_first_batch, one_watermark, two_watermarks_one_silent):
        with tempfile.TemporaryDirectory() as root:
            cases[case.__name__] = case(spark, Path(root))
    json.dump({"spark": spark.version, "cases": cases}, sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
