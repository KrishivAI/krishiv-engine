# SPDX-License-Identifier: Apache-2.0
"""Capture Spark's Python streaming data source goldens (0.4 row pyds-streaming) from a real Spark run.

Covers `DataSourceStreamReader`, `SimpleDataSourceStreamReader`, `DataSourceStreamWriter` and
`DataSourceStreamArrowWriter`. Output: tests/spark-golden/streaming/python-source/spark-<ver>.json. Usage (local mode,
in the apache/spark image; DEPS holds pyarrow 21.0.0 and pandas 2.3.3 for the image's Python 3.10, made with
`uv pip install --target`; PASSWD is a one-line passwd file that names your user id, else Spark's login fails):
  docker run --rm -w /tmp --user "$(id -u)" -e HOME=/tmp -v "$PWD:/repo" -v "$DEPS:/deps:ro" \
      -v "$PASSWD:/etc/passwd:ro" --entrypoint bash \
      apache/spark:4.2.0 -c 'export PYTHONPATH=$(echo /opt/spark/python/lib/py4j-*.zip):/opt/spark/python:/deps; \
      python3 /repo/tests/scripts/gen_streaming_python_source_goldens.py --version 4.2.0'

The user's classes append every call to a log file. One task slot (`local[1]`) fixes the order of the calls.
"""

from __future__ import annotations

import json
import pathlib
import re
import time

from streaming_golden_lib import error_of, main

CASES: dict = {}
TASK = re.compile(r"(?<=in stage )[\d.]+|(?<=\(TID )\d+|(?<=\) \()\S+(?= executor driver)")
PY_ERROR = re.compile(r"^(?:[\w.]+\.)?\w*(?:Error|Exception|Iteration|Invalid)\b.*")


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def short(value):
    """Cuts a multi-line error text to its first line and its Python exception lines (no paths or line numbers).

    Stage and task numbers and the container's host name become `<n>`.
    """
    if isinstance(value, dict):
        return {k: short(v) for k, v in value.items()}
    if not isinstance(value, str):
        return value
    value = TASK.sub("<n>", value)
    if "\n" not in value:
        return value
    lines = [x.strip() for x in value.strip().splitlines()]
    kept = [x for x in lines[1:] if PY_ERROR.match(x) and not x.startswith(("org.", "java.", "scala."))]
    return "\n".join([lines[0], *dict.fromkeys(kept)])


def error(env, exc) -> dict:
    out = error_of(exc, str(env.work))
    out["message"] = short(out["message"])
    out["parameters"] = short(out["parameters"])
    return out


def data_source(**over):
    """A source class whose behaviour `over` changes. Data are the integers below the number in the file `hi`.

    The class is local to a function, so it reaches the Python workers by value.
    """
    from pyspark.sql.datasource import (
        DataSource,
        DataSourceStreamReader,
        DataSourceStreamWriter,
        InputPartition,
        SimpleDataSourceStreamReader,
        WriterCommitMessage,
    )

    try:
        from pyspark.sql.datasource import DataSourceStreamArrowWriter
    except ImportError:  # Spark 4.0
        DataSourceStreamArrowWriter = DataSourceStreamWriter

    def log(options, *event):
        with open(options["log"], "a") as f:
            f.write(json.dumps(event) + "\n")

    def high(options):
        with open(options["hi"]) as f:
            return int(f.read())

    def fail(name):
        if over.get("fail") == name:
            raise ValueError(f"{name} failed")

    class Message(WriterCommitMessage):
        def __init__(self, rows):
            self.rows = rows

    def shown(messages):
        return [None if m is None else getattr(m, "rows", repr(m)) for m in messages]

    class BaseReader(DataSourceStreamReader):
        def __init__(self, options):
            self.options = options

        def initialOffset(self):
            log(self.options, "initialOffset")
            fail("initialOffset")
            return over.get("initial", {"n": 0})

        def partitions(self, start, end):
            log(self.options, "partitions", start, end)
            fail("partitions")
            if "partitions" in over:
                return [InputPartition(0)] if over["partitions"] == "one" else over["partitions"]
            step = over.get("step", 100)
            return [InputPartition((a, min(a + step, end["n"]))) for a in range(start["n"], end["n"], step)]

        def read(self, partition):
            value = partition.value if partition is not None else None
            log(self.options, "read", value)
            fail("read")
            if "rows" in over:
                return over["rows"]()
            first, last = partition.value
            return iter([(v,) for v in range(first, last)])

        def commit(self, end):
            log(self.options, "commit", end)
            fail("commit")

        def stop(self):
            log(self.options, "stop")
            fail("stop")

    class Reader(BaseReader):
        def latestOffset(self):
            log(self.options, "latestOffset")
            fail("latestOffset")
            return over["latest"] if "latest" in over else {"n": high(self.options)}

    class LimitedReader(BaseReader):
        def latestOffset(self, start, limit):
            log(self.options, "latestOffset", start, repr(limit))
            most = getattr(limit, "max_rows", None)
            if most is None:
                most = getattr(limit, "maxRows", None)
            end = high(self.options)
            return {"n": end if most is None else min(end, start["n"] + most)}

        def getDefaultReadLimit(self):
            from pyspark.sql.streaming.datasource import ReadMaxRows

            log(self.options, "getDefaultReadLimit")
            return ReadMaxRows(2)

        def reportLatestOffset(self):
            return {"n": high(self.options)}

    class Simple(SimpleDataSourceStreamReader):
        def __init__(self, options):
            self.options = options

        def initialOffset(self):
            log(self.options, "initialOffset")
            return {"n": 0}

        def read(self, start):
            log(self.options, "read", start)
            fail("read")
            if "simple_read" in over:
                return over["simple_read"](start)
            end = high(self.options)
            return iter([(v,) for v in range(start["n"], end)]), {"n": end}

        def readBetweenOffsets(self, start, end):
            log(self.options, "readBetweenOffsets", start, end)
            return iter([(v,) for v in range(start["n"], end["n"])])

        def commit(self, end):
            log(self.options, "commit", end)

    class Writer(DataSourceStreamWriter):
        def __init__(self, options):
            self.options = options

        def write(self, iterator):
            rows = [[type(r).__name__, r.asDict()] for r in iterator]
            log(self.options, "write", rows)
            fail("write")
            return over["message"] if "message" in over else Message(len(rows))

        def commit(self, messages, batchId):
            log(self.options, "commit", shown(messages), batchId)
            fail("commit")

        def abort(self, messages, batchId):
            log(self.options, "abort", shown(messages), batchId)

    class ArrowWriter(DataSourceStreamArrowWriter):
        def __init__(self, options):
            self.options = options

        def write(self, iterator):
            batches = [[type(b).__name__, b.to_pydict()] for b in iterator]
            log(self.options, "write", batches)
            return Message(sum(len(b[1]["v"]) for b in batches))

        def commit(self, messages, batchId):
            log(self.options, "commit", shown(messages), batchId)

    kinds = {"reader": Reader, "limited": LimitedReader, "writer": Writer, "arrow": ArrowWriter}

    class Source(DataSource):
        @classmethod
        def name(cls):
            return "gold"

        def schema(self):
            return "v INT"

        if over.get("kind", "reader") in ("reader", "limited"):

            def streamReader(self, schema):
                log(self.options, "streamReader", schema.simpleString())
                return kinds[over.get("kind", "reader")](self.options)

        if over.get("kind") in ("simple", "both"):

            def simpleStreamReader(self, schema):
                log(self.options, "simpleStreamReader", schema.simpleString())
                return Simple(self.options)

        if over.get("kind") == "both":

            def streamReader(self, schema):
                return Reader(self.options)

        if over.get("kind") in ("writer", "arrow"):

            def streamWriter(self, schema, overwrite):
                log(self.options, "streamWriter", schema.simpleString(), overwrite)
                return kinds[over["kind"]](self.options)

    if over.get("available_now"):
        from pyspark.sql.streaming.datasource import SupportsTriggerAvailableNow

        class Prepared(LimitedReader, SupportsTriggerAvailableNow):
            def prepareForTriggerAvailableNow(self):
                log(self.options, "prepareForTriggerAvailableNow")

        kinds["limited"] = Prepared
    return Source


class Probe:
    """One case's source files, call log and query runs."""

    def __init__(self, env, hi: int = 3, **over):
        self.env = env
        self.log = env.work / "calls"
        self.log.touch()
        self.hi = env.work / "hi"
        self.set(hi)
        env.spark.dataSource.register(data_source(**over))

    def set(self, hi: int) -> None:
        self.hi.write_text(str(hi))

    def calls(self) -> list:
        """The calls since the last look. `stop` runs in a process that ends after the query, so wait for quiet."""
        size, quiet = -1, 0
        while quiet < 5:
            time.sleep(0.1)
            now = self.log.stat().st_size
            quiet, size = (quiet + 1, size) if now == size else (0, now)
        text = self.log.read_text()
        self.log.write_text("")
        return [json.loads(x) for x in text.splitlines()]

    def stream(self, schema=None):
        r = self.env.spark.readStream.format("gold").options(log=str(self.log), hi=str(self.hi))
        return (r.schema(schema) if schema else r).load()

    def finish(self, start) -> dict:
        """Starts a query, waits for its end and returns the calls, progress and error.

        A query still running after two minutes stops the generator, so a slow machine cannot write a wrong golden."""
        out: dict = {}
        q = None
        try:
            q = start()
            out["terminated"] = q.awaitTermination(120)
            out["sources"] = [
                {k: s[k] for k in ("startOffset", "endOffset", "latestOffset", "numInputRows")}
                for p in q.recentProgress
                for s in p["sources"]
            ]
        except Exception as exc:
            out["error"] = error(self.env, exc)
        finally:
            if q is not None:
                q.stop()
        if out.get("terminated") is False:
            raise SystemExit("a query did not end within 120 s; no golden was written")
        out["calls"] = self.calls()
        return out

    def read(self, df=None, trigger=None, on_batch=None) -> dict:
        """One run of the source into `foreachBatch`. `schema` is the stream's: name, type and nullability."""
        batches: list = []
        schema: list = []

        def sink(batch, batch_id):
            batches.append([batch_id, sorted((list(r) for r in batch.collect()), key=repr)])
            if on_batch:
                on_batch(batch_id)

        def start():
            stream = self.stream() if df is None else df()
            schema.extend([f.name, f.dataType.simpleString(), f.nullable] for f in stream.schema.fields)
            w = stream.writeStream.foreachBatch(sink)
            w = w.option("checkpointLocation", self.env.ckpt)
            return w.trigger(**(trigger or {"availableNow": True})).start()

        out = self.finish(start)
        return {"schema": schema, "batches": batches, **out}

    def write(self, df=None, mode="append") -> dict:
        """One run of the JSON file source into the Python sink."""

        def start():
            w = (self.env.stream() if df is None else df).writeStream.format("gold").outputMode(mode)
            w = w.options(log=str(self.log), hi=str(self.hi), checkpointLocation=self.env.ckpt)
            return w.trigger(availableNow=True).start()

        return self.finish(start)

    def log_files(self) -> dict:
        """The checkpoint's offset and commit logs, without the time and session settings of each batch."""
        out = {}
        for name in ("offsets", "commits"):
            files = sorted(p for p in (pathlib.Path(self.env.ckpt) / name).glob("*") if p.name.isdigit())
            out[name] = {p.name: [x for x in p.read_text().splitlines() if "batchTimestampMs" not in x] for p in files}
        return out


def since(env, major: int, minor: int) -> bool:
    return tuple(int(x) for x in env.spark.version.split(".")[:2]) >= (major, minor)


ABSENT = {"kind": "absent", "reason": "the API does not exist in this Spark version"}


@case
def reader_one_run(env):
    """One AvailableNow run: calls, rows, offset log and commit log."""
    p = Probe(env)
    return {**p.read(), "checkpoint": p.log_files()}


@case
def reader_partitions(env):
    """Several partitions in one batch."""
    return Probe(env, hi=5, step=2).read()


@case
def reader_no_partitions(env):
    """`partitions` returns an empty list while the offset advances."""
    return Probe(env, partitions=[]).read()


@case
def reader_no_data(env):
    """The latest offset equals the initial offset."""
    return Probe(env, hi=0).read()


@case
def reader_restart(env):
    """A second run after new data, and a third with none."""
    p = Probe(env)
    first = p.read()
    p.set(5)
    return [first, p.read(), p.read()]


@case
def reader_replay(env):
    """The sink fails in batch 0; the next run repeats the batch from the offset log although new data exist."""
    p = Probe(env)

    def broken(batch_id):
        raise ValueError("sink failed")

    first = p.read(on_batch=broken)
    p.set(5)
    second = p.read()
    return [{**first, "error": first["error"]["condition"]}, second]


@case
def reader_once(env):
    """Trigger.Once."""
    return Probe(env).read(trigger={"once": True})


@case
def reader_offset_goes_back(env):
    """A restart whose latest offset is below the committed one."""
    p = Probe(env)
    first = p.read()
    p.set(1)
    return [first, p.read()]


@case
def reader_user_schema(env):
    """A schema given by the user reaches `streamReader`."""
    p = Probe(env)
    return p.read(lambda: p.stream("v BIGINT"))


@case
def reader_limited(env):
    """`latestOffset(start, limit)` with ReadMaxRows(2), AvailableNow, no SupportsTriggerAvailableNow."""
    return Probe(env, hi=5, kind="limited").read() if since(env, 4, 2) else ABSENT


@case
def reader_limited_available_now(env):
    """As `reader-limited`, with SupportsTriggerAvailableNow."""
    return Probe(env, hi=5, kind="limited", available_now=True).read() if since(env, 4, 2) else ABSENT


@case
def reader_limited_once(env):
    """As `reader-limited`, with Trigger.Once."""
    return Probe(env, hi=5, kind="limited").read(trigger={"once": True}) if since(env, 4, 2) else ABSENT


def failing(method: str):
    def run(env):
        return Probe(env, fail=method).read()

    run.__name__ = f"reader_{method}_raises"
    run.__doc__ = f"`{method}` raises ValueError."
    return run


for _method in ("initialOffset", "latestOffset", "partitions", "read", "commit", "stop"):
    case(failing(_method))


@case
def reader_commit_raises_next_batch(env):
    """`commit` raises, seen by a second run that has new data."""
    p = Probe(env, fail="commit")
    first = p.read()
    p.set(5)
    return [first, p.read()]


def returning(name: str, doc: str, **over):
    def run(env):
        return Probe(env, **over).read()

    run.__name__ = f"reader_{name}"
    run.__doc__ = doc
    case(run)


def arrow_rows():
    import pyarrow as pa

    return iter([pa.RecordBatch.from_pydict({"v": pa.array([7, 8], pa.int32())})])


def named_rows():
    from pyspark.sql import Row

    return iter([Row(v=7), Row(v=None)])


returning("offset_not_dict", "`latestOffset` returns a string.", latest="3")
returning("offset_not_json", "`latestOffset` returns a dict that holds a set.", latest={"n": {1}})
returning("offset_none", "`latestOffset` returns None.", latest=None)
returning("partitions_none", "`partitions` returns None.", partitions=None)
returning("partitions_plain_values", "`partitions` returns integers, not InputPartition objects.", partitions=[1, 2])
returning("partition_none", "`partitions` returns [None].", partitions=[None], rows=named_rows)
returning("read_arrow", "`read` yields a RecordBatch.", rows=arrow_rows)
returning("read_rows", "`read` yields Row objects, one with a null.", rows=named_rows)
returning("read_wrong_width", "`read` yields a tuple with two values for one column.", rows=lambda: iter([(1, 2)]))
returning("read_wrong_type", "`read` yields a string for an INT column.", rows=lambda: iter([("x",)]))
returning("read_not_tuple", "`read` yields a plain integer.", rows=lambda: iter([1]))
returning("read_none", "`read` returns None.", rows=lambda: None)
returning("missing", "The source defines neither streamReader nor simpleStreamReader.", kind="none")
returning("both", "The source defines both readers.", kind="both")


@case
def reader_offset_nested(env):
    """An offset with a nested dict, a boolean and a non-ASCII string, for its JSON form in the offset log."""
    latest = {"b": {"i": 1, "f": True}, "a": "x\u00e9"}
    p = Probe(env, latest=latest, partitions="one", rows=named_rows)
    return {**p.read(), "checkpoint": p.log_files()}


@case
def reader_stopped(env):
    """A ProcessingTime query stopped by the user after its first batch. Repeated calls are listed once."""
    p = Probe(env)

    def start():
        w = p.stream().writeStream.foreachBatch(lambda batch, batch_id: batch.collect() and None)
        q = w.option("checkpointLocation", env.ckpt).trigger(processingTime="0 seconds").start()
        until = time.monotonic() + 30
        while not any(x["numInputRows"] for x in q.recentProgress):
            if time.monotonic() > until:
                q.stop()
                raise SystemExit("no batch finished within 30 s; no golden was written")
            time.sleep(0.1)
        time.sleep(1)
        q.stop()
        return q

    calls = p.finish(start)["calls"]
    return [c for i, c in enumerate(calls) if i == 0 or c != calls[i - 1]]


@case
def simple_one_run(env):
    """One AvailableNow run of a simple reader."""
    p = Probe(env, kind="simple")
    return {**p.read(), "checkpoint": p.log_files()}


@case
def simple_restart(env):
    """A second run after new data, and a third with none."""
    p = Probe(env, kind="simple")
    first = p.read()
    p.set(5)
    return [first, p.read(), p.read()]


@case
def simple_replay(env):
    """The sink fails in batch 0; the next run reads that batch through `readBetweenOffsets`."""
    p = Probe(env, kind="simple")

    def broken(batch_id):
        raise ValueError("sink failed")

    first = p.read(on_batch=broken)
    p.set(5)
    return [{**first, "error": first["error"]["condition"]}, p.read()]


returning(
    "simple_offset_stuck",
    "A simple `read` returns rows but the start offset as its end.",
    kind="simple",
    simple_read=lambda start: (iter([(1,)]), start),
)
returning(
    "simple_not_pair",
    "A simple `read` returns only an iterator.",
    kind="simple",
    simple_read=lambda start: iter([(1,)]),
)
returning("simple_read_raises", "A simple `read` raises ValueError.", kind="simple", fail="read")
returning(
    "simple_wrong_width",
    "A simple `read` returns a row with two values for one column.",
    kind="simple",
    simple_read=lambda start: (iter([(1, 2)]), {"n": 1}),
)


@case
def batch_read_of_stream_source(env):
    """`spark.read` on a source with only a stream reader."""
    p = Probe(env)
    try:
        df = env.spark.read.format("gold").options(log=str(p.log), hi=str(p.hi)).load()
        return [list(r) for r in df.collect()]
    except Exception as exc:
        return error(env, exc)


@case
def unregistered(env):
    """`readStream` with a name nobody registered."""
    env.spark.readStream.format("gold_unknown").load()


@case
def writer_append(env):
    """Two runs in append mode: rows, messages, batch ids and the overwrite flag."""
    env.add_file([1, 2])
    p = Probe(env, kind="writer")
    first = p.write()
    env.add_file([3])
    return [first, p.write()]


def grouped(env):
    df = env.stream()
    return df.groupBy((df.v % 2).alias("k")).count().coalesce(1)


@case
def writer_complete(env):
    """Complete mode over a grouped count, ordered by the key."""
    env.add_file([1, 2, 3])
    return Probe(env, kind="writer").write(grouped(env).orderBy("k").coalesce(1), "complete")


@case
def writer_update(env):
    """Update mode over a grouped count."""
    env.add_file([1, 2, 3])
    return Probe(env, kind="writer").write(grouped(env), "update")


@case
def writer_partitions(env):
    """Two partitions, of which one is empty."""
    env.add_file([1, 2])
    return Probe(env, kind="writer").write(env.stream().repartition(2, "v").where("v = 1"))


@case
def writer_arrow(env):
    """DataSourceStreamArrowWriter gets RecordBatch objects."""
    if not since(env, 4, 1):
        return ABSENT
    env.add_file([1, 2])
    return Probe(env, kind="arrow").write()


def writing(name: str, doc: str, kind: str = "writer", **over):
    def run(env):
        env.add_file([1, 2])
        p = Probe(env, kind=kind, **over)
        return [p.write(), p.write()]

    run.__name__ = f"writer_{name}"
    run.__doc__ = doc + " Run twice from one checkpoint."
    case(run)


writing("write_raises", "`write` raises ValueError.", fail="write")
writing("commit_raises", "`commit` raises ValueError.", fail="commit")
writing("message_none", "`write` returns None.", message=None)
writing("message_wrong_type", "`write` returns a string.", message="done")
writing("missing", "The source defines no streamWriter.", kind="reader")

if __name__ == "__main__":
    main("python-source", CASES, master="local[1]")
