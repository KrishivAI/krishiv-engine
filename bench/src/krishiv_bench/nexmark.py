# SPDX-License-Identifier: Apache-2.0
"""Nexmark over Kafka: replay one backlog per query and time the engine on it.

One engine runs at a time. Throughput is the input rate between the first progress report past 40% of
the backlog and the first past 80%. The Spark Structured Streaming leg is the only engine so far.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from . import nexmark_data
from .abba import bench_lock

QUERY_DIR = Path(__file__).resolve().parents[2] / "queries" / "nexmark" / "spark"
COMPOSE = Path(__file__).resolve().parents[2] / "baselines" / "docker-compose.yml"
KAFKA = "krishiv-bench-nexmark-kafka"
BOOTSTRAP = "nexmark-kafka:9092"
CONNECT = "sc://127.0.0.1:{port}"
PARTITIONS = 2
WARMUP = 0.4
MEASURED_END = 0.8
BATCHES = 50
# Queries with no Spark Structured Streaming form, with the reason. They are left out of the mean.
UNSUPPORTED = {
    4: "average over a per-auction max: a second aggregation on a non-window key",
    6: "OVER window over a ranking; upstream says Flink SQL cannot run it either",
    9: "top-1 per auction after a stream-stream join: no ranking windows, and the join only appends",
    19: "top-10 per auction: no ranking windows over a stream",
}

PERSON = "id LONG, name STRING, emailAddress STRING, creditCard STRING, city STRING, state STRING, "
PERSON += "dateTime TIMESTAMP, extra STRING"
AUCTION = "id LONG, itemName STRING, description STRING, initialBid LONG, reserve LONG, "
AUCTION += "dateTime TIMESTAMP, expires TIMESTAMP, seller LONG, category LONG, extra STRING"
BID = "auction LONG, bidder LONG, price LONG, channel STRING, url STRING, dateTime TIMESTAMP, extra STRING"
EVENT = f"event_type INT, person STRUCT<{PERSON}>, auction STRUCT<{AUCTION}>, bid STRUCT<{BID}>"


@dataclass(frozen=True)
class Query:
    """A query file: its text and the header lines that say how to run it."""

    number: int
    sql: str
    mode: str
    sink: str
    modified: str | None


def load_query(number: int) -> Query:
    """Read `queries/nexmark/spark/qNN.sql`."""
    header: dict[str, str] = {}
    body = []
    for line in (QUERY_DIR / f"q{number:02}.sql").read_text().splitlines():
        if line.startswith("--"):
            key, found, value = line[2:].strip().partition(": ")
            if found:
                header[key] = value
        else:
            body.append(line)
    return Query(number, "\n".join(body), header["mode"], header.get("sink", "kafka"), header.get("modified"))


def supported() -> list[int]:
    """The query numbers that have a Spark form."""
    return sorted(int(path.stem[1:]) for path in QUERY_DIR.glob("q*.sql"))


def throughput(progress: list[tuple[float, int]], events: int) -> float | None:
    """Events per second between the 40% and 80% marks of `(end time in s, events read)` reports."""
    first = next((p for p in progress if p[1] >= WARMUP * events), None)
    last = next((p for p in progress if p[1] >= MEASURED_END * events), None)
    if first is None or last is None or last[0] <= first[0]:
        return None
    return (last[1] - first[1]) / (last[0] - first[0])


def geomean_ratio(ours: dict[int, float], theirs: dict[int, float]) -> tuple[float, int]:
    """Geometric mean of the per-query events/s ratios, and how many queries both sides have."""
    common = sorted(ours.keys() & theirs.keys())
    if not common:
        raise ValueError("no query was measured on both sides")
    return math.exp(sum(math.log(ours[q] / theirs[q]) for q in common) / len(common)), len(common)


def read_progress(report: dict, topic: str) -> tuple[float, int]:
    """`(end time, events read from `topic`)` of one streaming progress report.

    A query with two Kafka sources (a self-join) reads the topic twice: the slower source counts.
    """
    start = datetime.fromisoformat(report["timestamp"].replace("Z", "+00:00")).timestamp()
    offsets = []
    for source in report["sources"]:
        end = source["endOffset"]
        if isinstance(end, str):
            end = json.loads(end)
        if end and topic in end:
            offsets.append(sum(end[topic].values()))
    return start + report["durationMs"]["triggerExecution"] / 1000, min(offsets, default=0)


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True).stdout.decode()


def _topics(*args: str) -> str:
    return _docker("exec", KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP, *args)


def create_topic(name: str) -> None:
    """Create `name` with the fixed partition count; it must not exist yet."""
    _topics("--create", "--topic", name, "--partitions", str(PARTITIONS), "--replication-factor", "1")


def _offsets(name: str, when: str) -> dict[int, int]:
    """The `earliest` or `latest` offset of every partition of `name`."""
    out = _docker(
        "exec", KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", BOOTSTRAP, "--topic", name, "--time", when,
    )  # fmt: skip
    offsets = {}
    for line in out.split():
        topic, partition, offset = line.rsplit(":", 2)
        if topic == name:
            if not offset:
                raise RuntimeError(f"topic {name}: the {when} offsets are empty for partition {partition}")
            if int(partition) in offsets:
                raise RuntimeError(f"topic {name}: two {when} offsets for partition {partition}")
            offsets[int(partition)] = int(offset)
    if offsets.keys() != set(range(PARTITIONS)):
        raise RuntimeError(f"topic {name}: {when} offsets for partitions {sorted(offsets)}, not all {PARTITIONS}")
    return offsets


def topic_rows(name: str) -> int:
    """Records `name` still holds: what retention deleted does not count."""
    earliest, latest = _offsets(name, "earliest"), _offsets(name, "latest")
    return sum(latest[p] - earliest[p] for p in latest)


def input_topic(data: Path) -> str:
    """The input topic of a backlog, named by its content: another backlog never shares it."""
    return f"nexmark-in-{json.loads((data / 'manifest.json').read_text())['events_sha256']}"


def load_backlog(data: Path, events: int) -> str:
    """Write the backlog to its input topic, once per topic lifetime; returns the topic."""
    topic = input_topic(data)
    if topic not in _topics("--list").split():
        create_topic(topic)
    # `read_progress` takes an offset as the number of records read, so the topic must still start at 0.
    if any(_offsets(topic, "earliest").values()):
        raise SystemExit(f"topic {topic} lost records to retention: recreate the nexmark-kafka container")
    have = topic_rows(topic)
    if have == events:
        return topic
    if have:
        raise SystemExit(f"topic {topic} holds {have} records, not {events}: recreate the nexmark-kafka container")
    command = [
        "docker", "exec", "-i", KAFKA, "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", BOOTSTRAP, "--topic", topic,
        "--property", "parse.key=true",
    ]  # fmt: skip
    # The event number is the key: both partitions advance through event time together.
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL) as producer:
        assert producer.stdin is not None
        with (data / "events.jsonl").open("rb") as file:
            for number, line in enumerate(file):
                producer.stdin.write(b"%d\t%s" % (number, line))
        producer.stdin.close()
    if producer.returncode:
        raise SystemExit(f"kafka-console-producer failed with exit {producer.returncode}")
    have = topic_rows(topic)
    if have != events:
        raise SystemExit(f"topic {topic} holds {have} records after the load, not {events}")
    return topic


def register_views(spark, topic: str, side_input: str, events: int) -> None:
    """The `person`, `auction`, `bid` and `side_input` views over the input topic."""
    from pyspark.sql import functions as F

    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max(1, events // BATCHES))
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT).alias("e"))
    )
    for number, name in enumerate(("person", "auction", "bid")):
        view = stream.where(F.col("e.event_type") == number).select(f"e.{name}.*")
        if name == "bid":
            view = view.withColumn("p_time", F.current_timestamp())
        view.withWatermark("dateTime", "4 seconds").createOrReplaceTempView(name)
    spark.read.schema("key LONG, value STRING").csv(side_input).createOrReplaceTempView("side_input")


def run_query(spark, source: str, query: Query, events: int, run_id: str, timeout: float) -> dict:
    """Run one query over the backlog in topic `source` until 80% of it is read."""
    from pyspark.sql import functions as F

    frame = spark.sql(query.sql)
    checkpoint = f"/tmp/spark/checkpoint/{run_id}/q{query.number}"
    writer = frame.writeStream.outputMode(query.mode).option("checkpointLocation", checkpoint)
    topic = f"nexmark-{run_id}-q{query.number}"
    if query.sink == "kafka":
        create_topic(topic)
        columns = F.to_json(F.struct(*[F.col(f"`{c}`") for c in frame.columns])).alias("value")
        writer = frame.select(columns).writeStream.outputMode(query.mode)
        writer = writer.option("checkpointLocation", checkpoint).format("kafka")
        writer = writer.option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", topic)
    else:
        writer = writer.format("parquet").partitionBy("dt", "hm").option("path", f"/tmp/spark/out/{topic}")
    handle = writer.start()
    deadline = time.monotonic() + timeout
    try:
        while True:
            progress = [read_progress(p, source) for p in handle.recentProgress]
            if progress and progress[-1][1] >= MEASURED_END * events:
                break
            if not handle.isActive:
                raise RuntimeError(f"query stopped: {handle.exception()}")
            if time.monotonic() > deadline:
                raise TimeoutError(f"{progress[-1][1] if progress else 0} of {events} events after {timeout} s")
            time.sleep(0.5)
    finally:
        handle.stop()
    result = {"events_per_second": throughput(progress, events), "modified": query.modified}
    if query.sink == "kafka":
        result["output_rows"] = topic_rows(topic)
    return result


def _connect(port: int):
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.remote(CONNECT.format(port=port)).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", str(PARTITIONS))
    spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "10000")
    return spark


def main(argv: list[str] | None = None) -> int:
    """`krishiv-nexmark`: generate the backlog, load it, time the queries."""
    parser = argparse.ArgumentParser(prog="krishiv-nexmark", description=main.__doc__)
    parser.add_argument("--events", type=int, default=2_000_000)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--queries", help="comma-separated numbers; default: every supported query")
    parser.add_argument("--timeout", type=float, default=600.0, help="seconds per query")
    parser.add_argument("--port", type=int, default=int(os.environ.get("NEXMARK_CONNECT_PORT", "15012")))
    parser.add_argument("--out", type=Path, help="result JSON; default: under $KRISHIV_DATA/results")
    args = parser.parse_args(argv)
    root = Path(os.environ.get("KRISHIV_DATA", Path.home() / "krishiv-data"))
    numbers = [int(n) for n in args.queries.split(",")] if args.queries else supported()

    with bench_lock():
        return _run(args, root, numbers)


def _run(args: argparse.Namespace, root: Path, numbers: list[int]) -> int:
    data = nexmark_data.generate(root, args.events, args.seed)
    source = load_backlog(data, args.events)
    spark = _connect(args.port)
    register_views(spark, source, f"/data/{data.relative_to(root)}/side_input.csv", args.events)
    run_id = str(int(time.time()))
    results: dict[str, dict] = {}
    for number in numbers:
        if number in UNSUPPORTED:
            results[f"q{number}"] = {"unsupported": UNSUPPORTED[number]}
            continue
        try:
            query = load_query(number)
            results[f"q{number}"] = run_query(spark, source, query, args.events, run_id, args.timeout)
        except Exception as error:  # one failed query must not lose the others
            results[f"q{number}"] = {"error": str(error).splitlines()[0][:500]}
        print(f"q{number}: {results[f'q{number}']}", flush=True)
    report = {
        "engine": "spark-structured-streaming",
        "spark": spark.version,
        "events": args.events,
        "seed": args.seed,
        "events_sha256": json.loads((data / "manifest.json").read_text())["events_sha256"],
        "loadavg": Path("/proc/loadavg").read_text().split()[:3],
        "unsupported": {f"q{n}": why for n, why in UNSUPPORTED.items()},
        "queries": results,
    }
    out = args.out or root / "results" / f"nexmark-spark-{run_id}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(out)
    return 1 if any("error" in r for r in results.values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
