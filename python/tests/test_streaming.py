# SPDX-License-Identifier: Apache-2.0
"""``spark.readStream``, ``df.writeStream`` and ``spark.streams``.

The error classes, the return values and the texts are those of a PySpark 4.3.0 run, except
where a test says that the engine cannot run something yet (``KRISHIV_UNSUPPORTED_FEATURE``).
"""

from __future__ import annotations

import gc
import os
import subprocess
import sys
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from krishiv import errors
from krishiv.sql import DataFrame, Row, SparkSession
from krishiv.sql.streaming import StreamingQuery, StreamingQueryException

#: Long enough for a busy machine; a passing test never waits this long.
WAIT = 60


@pytest.fixture
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.getOrCreate()
    yield session
    for query in session.streams.active:
        query.stop()
    session.streams.resetTerminated()


@pytest.fixture
def ticks(spark: SparkSession) -> DataFrame:
    return spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 5).load()


def condition(caught: pytest.ExceptionInfo[errors.PySparkException]) -> str | None:
    return caught.value.getCondition()


def test_is_streaming(spark: SparkSession, ticks: DataFrame) -> None:
    assert ticks.isStreaming is True
    assert ticks.filter("value > 1").select("value").isStreaming is True
    assert spark.range(3).isStreaming is False
    assert ticks.columns == ["timestamp", "value"]


def test_memory_sink_holds_the_rows_of_the_processed_batches(spark: SparkSession, ticks: DataFrame) -> None:
    query = ticks.filter("value % 2 = 0").select("value").writeStream.format("memory").queryName("py_evens").start()
    first_batch = threading.Event()
    for _ in range(WAIT * 20):
        if query.lastProgress is not None:
            first_batch.set()
            break
        first_batch.wait(0.05)
    assert first_batch.is_set()
    query.stop()
    values = [r.value for r in spark.sql("SELECT value FROM py_evens ORDER BY value").collect()]
    assert values[:3] == [0, 2, 4]
    assert values == list(range(0, 2 * len(values), 2))


def test_query_handle(spark: SparkSession, ticks: DataFrame) -> None:
    seen = threading.Event()
    query = ticks.writeStream.queryName("handle").foreachBatch(lambda _df, _id: seen.set()).start()
    assert seen.wait(WAIT)
    assert isinstance(query, StreamingQuery)
    assert query.name == "handle"
    assert uuid.UUID(query.id) != uuid.UUID(query.runId)
    assert query.isActive is True
    assert query.exception() is None
    assert set(query.status) == {"message", "isDataAvailable", "isTriggerActive"}
    assert query.awaitTermination(0.05) is False
    assert [q.id for q in spark.streams.active] == [query.id]
    found = spark.streams.get(query.id)
    assert found is not None
    assert found.runId == query.runId
    query.stop()
    assert query.isActive is False
    assert query.awaitTermination() is None
    assert query.awaitTermination(1) is True
    assert spark.streams.active == []
    assert spark.streams.get(query.id) is None


def test_progress(ticks: DataFrame) -> None:
    third = threading.Event()
    query = ticks.writeStream.foreachBatch(lambda _df, i: third.set() if i == 2 else None).start()
    assert third.wait(WAIT)
    query.stop()
    progress = query.recentProgress
    assert [p["batchId"] for p in progress][:2] == [0, 1]
    last = query.lastProgress
    assert last is not None
    assert last["id"] == query.id
    assert last["runId"] == query.runId
    assert last["name"] is None
    assert last["batchDuration"] >= 0
    assert last["timestamp"].endswith("Z")


def test_explain_prints_the_physical_plan(ticks: DataFrame, capsys: pytest.CaptureFixture[str]) -> None:
    query = ticks.writeStream.format("noop").start()
    query.explain()
    query.stop()
    assert "Physical Plan" in capsys.readouterr().out


def test_foreach_batch_gets_a_batch_frame_and_its_number(ticks: DataFrame) -> None:
    got: list[tuple[int, list[int], bool]] = []
    second = threading.Event()

    def sink(batch: DataFrame, batch_id: int) -> None:
        got.append((batch_id, sorted(r.value for r in batch.collect()), batch.isStreaming))
        if batch_id == 1:
            second.set()

    query = ticks.writeStream.foreachBatch(sink).start()
    assert second.wait(WAIT)
    query.stop()
    assert got[:2] == [(0, [0, 1, 2, 3, 4], False), (1, [5, 6, 7, 8, 9], False)]


def test_a_slow_batch_inside_foreach_batch() -> None:
    """A batch that takes longer than the reader's signal check (100 ms), read by pyarrow with the GIL released.

    The check runs on the query's thread, inside the callback; it once crashed the interpreter, so this runs in its own.
    """
    script = """
import threading, time
from krishiv.sql import SparkSession
from krishiv.sql.functions import udf

@udf("long")
def slow(value):
    time.sleep(0.1)
    return value

spark = SparkSession.builder.getOrCreate()
got, done = [], threading.Event()

def sink(batch, batch_id):
    got.append(sorted(r[0] for r in batch.select(slow("value")).collect()))
    done.set()

ticks = spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 5).load()
query = ticks.writeStream.foreachBatch(sink).start()
assert done.wait(60), query.exception()
query.stop()
assert got[0] == [0, 1, 2, 3, 4], got
print("ok")
"""
    run = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=WAIT * 4, check=False)
    assert (run.returncode, run.stdout.strip()) == (0, "ok"), run.stderr


def test_foreach_function(ticks: DataFrame) -> None:
    rows: list[Row] = []
    enough = threading.Event()

    def sink(row: Row) -> None:
        rows.append(row)
        if len(rows) == 5:
            enough.set()

    query = ticks.select("value").writeStream.foreach(sink).start()
    assert enough.wait(WAIT)
    query.stop()
    assert sorted(r.value for r in rows[:5]) == [0, 1, 2, 3, 4]
    assert isinstance(rows[0], Row)


class Writer:
    """A foreach writer that records its calls."""

    def __init__(self, accept: bool, fail: bool) -> None:
        self.accept, self.fail = accept, fail
        self.calls: list[object] = []
        self.closed = threading.Event()

    def open(self, partition_id: int, epoch_id: int) -> bool:
        self.calls.append(("open", epoch_id))
        return self.accept

    def process(self, row: Row) -> None:
        self.calls.append("process")
        if self.fail:
            raise ValueError("no thanks")

    def close(self, error: Exception | None) -> None:
        self.calls.append(("close", error is None))
        self.closed.set()


def test_foreach_writer_open_process_close(ticks: DataFrame) -> None:
    writer = Writer(accept=True, fail=False)
    query = ticks.writeStream.foreach(writer).start()
    assert writer.closed.wait(WAIT)
    query.stop()
    first = writer.calls[: writer.calls.index(("close", True)) + 1]
    assert first[0] == ("open", 0)
    assert first[1:-1] == ["process"] * 5


def test_foreach_writer_that_declines_gets_no_rows_and_is_closed(ticks: DataFrame) -> None:
    writer = Writer(accept=False, fail=False)
    query = ticks.writeStream.foreach(writer).start()
    assert writer.closed.wait(WAIT)
    query.stop()
    assert "process" not in writer.calls


def test_foreach_writer_failure_reaches_close_and_ends_the_query(ticks: DataFrame) -> None:
    writer = Writer(accept=True, fail=True)
    query = ticks.writeStream.foreach(writer).start()
    with pytest.raises(StreamingQueryException, match="no thanks") as caught:
        query.awaitTermination(WAIT)
    assert condition(caught) == "STREAM_FAILED"
    assert ("close", False) in writer.calls


def test_foreach_writer_close_failure_ends_the_query(ticks: DataFrame) -> None:
    class FailsToClose(Writer):
        def close(self, error: Exception | None) -> None:
            raise OSError("cannot flush")

    query = ticks.writeStream.foreach(FailsToClose(accept=True, fail=False)).start()
    with pytest.raises(StreamingQueryException, match="cannot flush") as caught:
        query.awaitTermination(WAIT)
    assert condition(caught) == "STREAM_FAILED"


def test_foreach_writer_whose_open_raises_is_not_closed(ticks: DataFrame) -> None:
    class FailsToOpen(Writer):
        def open(self, partition_id: int, epoch_id: int) -> bool:
            raise OSError("no connection")

    writer = FailsToOpen(accept=True, fail=False)
    query = ticks.writeStream.foreach(writer).start()
    with pytest.raises(StreamingQueryException, match="no connection"):
        query.awaitTermination(WAIT)
    assert not writer.closed.is_set()


def test_the_last_of_format_and_foreach_batch_names_the_sink(ticks) -> None:
    batches = []
    writer = ticks.writeStream.foreachBatch(lambda batch, epoch: batches.append(epoch))
    query = writer.format("memory").queryName("last_sink_wins").trigger(availableNow=True).start()
    assert query.awaitTermination(WAIT)
    assert batches == []

    writer = ticks.writeStream.format("memory").foreachBatch(lambda batch, epoch: batches.append(epoch))
    query = writer.start()
    try:
        deadline = time.monotonic() + WAIT
        while not batches and time.monotonic() < deadline:
            time.sleep(0.05)
    finally:
        query.stop()
    assert batches


def test_every_running_query_is_stopped_at_interpreter_exit() -> None:
    script = """
import atexit, threading
kept = []
atexit.register(lambda: print("active:", [query.isActive for query in kept]))
from krishiv.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
for _ in range(3):
    called = threading.Event()
    sink = lambda batch, epoch, called=called: called.set()
    kept.append(spark.readStream.format("rate").load().writeStream.foreachBatch(sink).start())
    assert called.wait(60)
"""
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120, check=False)
    assert (done.returncode, done.stdout, done.stderr) == (0, "active: [False, False, False]\n", "")


def test_a_running_query_is_stopped_at_interpreter_exit() -> None:
    # The hook registered first runs last, so it sees what krishiv's own hook left.
    script = """
import atexit, threading
kept = []
atexit.register(lambda: print("active:", kept[0].isActive))
from krishiv.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
called = threading.Event()
sink = lambda batch, epoch: called.set()
kept.append(spark.readStream.format("rate").load().writeStream.foreachBatch(sink).start())
assert called.wait(60)
"""
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120, check=False)
    assert (done.returncode, done.stdout, done.stderr) == (0, "active: False\n", "")


@pytest.mark.parametrize("sink", ["foreach", "foreachBatch"])
def test_a_sinks_callback_does_not_keep_the_session(spark: SparkSession, sink: str) -> None:
    # The running query holds the callback alone, so what the callback holds lives as long as the query.
    session = spark.newSession()
    frame = session.readStream.format("rate").load()
    writer = getattr(frame.writeStream, sink)(lambda *_: None)
    callback = writer._foreach if sink == "foreach" else writer._foreach_batch
    held = [weakref.ref(session), weakref.ref(frame)]
    del session, frame, writer
    gc.collect()
    assert callback is not None
    assert [each() for each in held] == [None, None]


def test_streaming_without_pyarrow() -> None:
    # pyarrow is an extra: only `foreach` needs it here, and says so before the query starts.
    script = """
import sys
sys.modules["pyarrow"] = None
from krishiv.sql import SparkSession
frame = SparkSession.builder.getOrCreate().readStream.format("rate").load()
frame.writeStream.foreachBatch(lambda batch, epoch: None)
try:
    frame.writeStream.foreach(print)
except ImportError as error:
    print("krishiv[pyarrow]" in str(error))
"""
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120, check=False)
    assert (done.returncode, done.stdout, done.stderr) == (0, "True\n", "")


def test_a_file_reader_takes_pysparks_positional_options(spark: SparkSession, tmp_path) -> None:
    # path, schema, sep, then by keyword.
    frame = spark.readStream.csv(str(tmp_path), "id INT, name STRING", ";", nullValue="-")
    assert frame.isStreaming is True
    assert frame.columns == ["id", "name"]
    # The engine cannot run a file source in a streaming query yet, and says so at the start.
    with pytest.raises(errors.PySparkException, match="over the `csv` source") as caught:
        frame.writeStream.format("memory").queryName("py_csv").trigger(availableNow=True).start()
    assert condition(caught) == "KRISHIV_UNSUPPORTED_FEATURE"


def test_a_file_reader_refuses_an_unknown_keyword(spark: SparkSession, tmp_path) -> None:
    with pytest.raises(TypeError, match="unexpected keyword argument 'nope'"):
        spark.readStream.json(str(tmp_path), "id INT", nope=1)  # ty: ignore[unknown-argument]


def test_failed_foreach_batch_ends_the_query(spark: SparkSession, ticks: DataFrame) -> None:
    def sink(_batch: DataFrame, _id: int) -> None:
        raise ValueError("sink is full")

    query = ticks.writeStream.foreachBatch(sink).start()
    with pytest.raises(StreamingQueryException) as caught:
        query.awaitTermination(WAIT)
    assert condition(caught) == "STREAM_FAILED"
    text = str(caught.value)
    assert text.startswith(f"[STREAM_FAILED] Query [id = {query.id}, runId = {query.runId}] terminated with exception:")
    assert text.count("[FOREACH_BATCH_USER_FUNCTION_ERROR]") == 1
    assert "sink is full" in text
    assert query.isActive is False
    assert isinstance(query.exception(), StreamingQueryException)
    with pytest.raises(StreamingQueryException, match="sink is full"):
        spark.streams.awaitAnyTermination(WAIT)
    spark.streams.resetTerminated()
    assert spark.streams.awaitAnyTermination(0) is False


@pytest.mark.parametrize("within_watermark", [False, True])
def test_drop_duplicates_by_an_empty_list_fails_the_first_batch(ticks: DataFrame, within_watermark: bool) -> None:
    marked = ticks.withWatermark("timestamp", "10 seconds")
    frame = marked.dropDuplicatesWithinWatermark([]) if within_watermark else marked.dropDuplicates([])
    query = frame.writeStream.format("noop").start()
    with pytest.raises(StreamingQueryException, match="should not be Nil") as caught:
        query.awaitTermination(WAIT)
    assert condition(caught) == "STREAM_FAILED"
    # No argument compares whole rows.
    whole = marked.dropDuplicatesWithinWatermark() if within_watermark else marked.dropDuplicates()
    query = whole.writeStream.format("noop").trigger(availableNow=True).start()
    assert query.awaitTermination(WAIT) is True


def test_the_last_of_foreach_and_foreach_batch_wins(ticks: DataFrame) -> None:
    rows: list[Row] = []
    batch = threading.Event()
    query = ticks.writeStream.foreach(rows.append).foreachBatch(lambda _df, _id: batch.set()).start()
    assert batch.wait(WAIT)
    query.stop()
    assert rows == []


def test_two_active_queries_cannot_share_a_name(ticks: DataFrame) -> None:
    writer = ticks.writeStream.format("noop").queryName("twice")
    query = writer.start()
    with pytest.raises(errors.IllegalArgumentException, match="Cannot start query with name twice as a query with"):
        writer.start()
    query.stop()


@pytest.mark.parametrize("trigger", [{"once": True}, {"availableNow": True}])
def test_a_bounded_trigger_ends_by_itself(ticks: DataFrame, trigger: dict[str, Any]) -> None:
    batches: list[int] = []
    query = ticks.writeStream.trigger(**trigger).foreachBatch(lambda _df, i: batches.append(i)).start()
    assert query.awaitTermination(WAIT) is True
    assert batches[0] == 0


@pytest.mark.parametrize(
    "text", ["10 seconds", "interval 2 minutes", "1.5 seconds", "1 day 2 hours", "10 MILLISECONDS", "0 seconds"]
)
def test_trigger_intervals_spark_takes(ticks: DataFrame, text: str) -> None:
    writer = ticks.writeStream
    assert writer.trigger(processingTime=text) is writer


@pytest.mark.parametrize(
    ("trigger", "cls", "expected"),
    [
        ({"processingTime": "1 month"}, errors.IllegalArgumentException, "_LEGACY_ERROR_TEMP_3262"),
        ({"processingTime": "-1 second"}, errors.IllegalArgumentException, None),
        ({"processingTime": "abc"}, errors.PySparkException, "INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER"),
        ({"processingTime": "5"}, errors.PySparkException, "INVALID_INTERVAL_FORMAT.MISSING_UNIT"),
        ({"processingTime": " "}, errors.PySparkValueError, "VALUE_NOT_NON_EMPTY_STR"),
        ({"once": False}, errors.PySparkValueError, "VALUE_NOT_ALLOWED"),
        ({"availableNow": False}, errors.PySparkValueError, "VALUE_NOT_ALLOWED"),
        ({}, errors.PySparkValueError, "ONLY_ALLOW_SINGLE_TRIGGER"),
        ({"once": True, "availableNow": True}, errors.PySparkValueError, "ONLY_ALLOW_SINGLE_TRIGGER"),
    ],
)
def test_trigger_refusals(
    ticks: DataFrame, trigger: dict[str, Any], cls: type[errors.PySparkException], expected: str | None
) -> None:
    with pytest.raises(cls) as caught:
        ticks.writeStream.trigger(**trigger)
    assert condition(caught) == expected


@pytest.mark.parametrize(
    ("call", "cls", "expected"),
    [
        (lambda s, d: d.collect(), errors.AnalysisException, "_LEGACY_ERROR_TEMP_3102"),
        (lambda s, d: s.range(1).writeStream, errors.AnalysisException, "WRITE_STREAM_NOT_ALLOWED"),
        (
            lambda s, d: d.writeStream.outputMode("xx").format("noop").start(),
            errors.IllegalArgumentException,
            "STREAMING_OUTPUT_MODE.INVALID",
        ),
        (lambda s, d: d.writeStream.queryName(""), errors.PySparkValueError, "VALUE_NOT_NON_EMPTY_STR"),
        (lambda s, d: s.readStream.load(" "), errors.PySparkValueError, "VALUE_NOT_NON_EMPTY_STR"),
        (lambda s, d: s.readStream.table(1), errors.PySparkTypeError, "NOT_EXPECTED_TYPE"),
        (lambda s, d: s.streams.awaitAnyTermination(-1), errors.PySparkValueError, "VALUE_NOT_POSITIVE"),
        (lambda s, d: s.streams.awaitAnyTermination("x"), errors.PySparkValueError, "VALUE_NOT_POSITIVE"),
    ],
)
def test_refusals(
    spark: SparkSession,
    ticks: DataFrame,
    call: Callable[[SparkSession, DataFrame], object],
    cls: type[errors.PySparkException],
    expected: str,
) -> None:
    with pytest.raises(cls) as caught:
        call(spark, ticks)
    assert condition(caught) == expected


@pytest.mark.parametrize("timeout", [0, -1, "x"])
def test_await_termination_wants_a_positive_timeout(ticks: DataFrame, timeout: object) -> None:
    query = ticks.writeStream.format("noop").start()
    with pytest.raises(errors.PySparkValueError) as caught:
        query.awaitTermination(timeout)  # ty: ignore[invalid-argument-type]
    query.stop()
    assert condition(caught) == "VALUE_NOT_POSITIVE"
    assert caught.value.getMessageParameters() == {"arg_name": "timeout", "arg_value": type(timeout).__name__}


def test_get_wants_a_uuid(spark: SparkSession) -> None:
    with pytest.raises(errors.IllegalArgumentException, match="Invalid UUID string: nope"):
        spark.streams.get("nope")


def test_foreach_wants_callable_attributes(ticks: DataFrame) -> None:
    class Bad:
        process = 1

    with pytest.raises(errors.PySparkAttributeError) as caught:
        ticks.writeStream.foreach(Bad())
    assert condition(caught) == "ATTRIBUTE_NOT_CALLABLE"


@pytest.mark.parametrize(
    "call",
    [
        lambda s, d: s.readStream.name("src"),
        lambda s, d: s.readStream.changes("t"),
        lambda s, d: d.writeStream.clusterBy("value"),
        lambda s, d: s.streams.addListener(None),
        lambda s, d: s.streams.removeListener(None),
    ],
)
def test_calls_the_engine_lacks_are_not_implemented(
    spark: SparkSession, ticks: DataFrame, call: Callable[[SparkSession, DataFrame], object]
) -> None:
    with pytest.raises(errors.PySparkNotImplementedError) as caught:
        call(spark, ticks)
    assert condition(caught) == "NOT_IMPLEMENTED"


def test_a_query_goes_on_from_its_checkpoint_location(ticks: DataFrame, tmp_path: Path) -> None:
    def run(until: int) -> tuple[StreamingQuery, dict[int, list[int]]]:
        batches: dict[int, list[int]] = {}
        reached = threading.Event()

        def save(batch: DataFrame, batch_id: int) -> None:
            batches[batch_id] = sorted(row.value for row in batch.collect())
            if batch_id >= until:
                reached.set()

        writer = ticks.writeStream.option("checkpointLocation", str(tmp_path / "ckpt"))
        query = writer.foreachBatch(save).start()
        assert reached.wait(WAIT)
        query.stop()
        return query, batches

    first, before = run(2)
    last = max(before)
    second, after = run(last + 2)
    assert second.id == first.id
    assert second.runId != first.runId
    # The last batch comes again when the first run stopped before its commit.
    assert min(after) in (last, last + 1)
    for batch_id, values in (*before.items(), *after.items()):
        assert values == list(range(batch_id * 5, batch_id * 5 + 5))


def test_what_the_runtime_cannot_run_yet_is_refused_at_start(ticks: DataFrame) -> None:
    writer = ticks.writeStream.format("noop").partitionBy("value")
    with pytest.raises(errors.PySparkException) as caught:
        writer.start()
    assert condition(caught) == "KRISHIV_UNSUPPORTED_FEATURE"


def test_an_observation_on_a_stream_is_refused_at_the_call(ticks: DataFrame) -> None:
    from krishiv.sql import Observation
    from krishiv.sql import functions as sf

    with pytest.raises(errors.IllegalArgumentException) as e:
        ticks.observe(Observation("on_stream"), sf.count(sf.lit(1)).alias("n"))
    assert e.value.getCondition() is None
    assert str(e.value).startswith("Observation does not support streaming Datasets.This is because")


def test_an_observation_by_name_keeps_the_frame_a_stream_and_cannot_run_yet(ticks: DataFrame) -> None:
    from krishiv.sql import functions as sf

    observed = ticks.observe("by_name", sf.count(sf.lit(1)).alias("n"))
    assert observed.isStreaming is True
    with pytest.raises(errors.PySparkException) as e:
        observed.writeStream.format("noop").start()
    assert condition(e) == "KRISHIV_UNSUPPORTED_FEATURE"


#: A PostgreSQL server that is thrown away afterwards, and the `psql` that reaches it.
#: The extension must be built with the feature `jdbc`.
POSTGRES_URL = os.environ.get("KRISHIV_TEST_POSTGRES_URL", "")
PSQL = os.environ.get("KRISHIV_TEST_PSQL", "")


def psql(sql: str) -> str:
    command = [*PSQL.split(), "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql]
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


@pytest.mark.skipif(not (POSTGRES_URL and PSQL), reason="needs KRISHIV_TEST_POSTGRES_URL and KRISHIV_TEST_PSQL")
def test_postgresql_sink_goes_on_after_a_stop(ticks: DataFrame, tmp_path: Path) -> None:
    psql("CREATE TABLE py_ticks (value bigint)")

    def written() -> list[int]:
        return sorted(int(line) for line in psql("SELECT value FROM py_ticks").split())

    for at_least in (20, 60):
        query = (
            ticks.select("value")
            .writeStream.format("postgresql")
            .option("url", POSTGRES_URL)
            .option("dbtable", "py_ticks")
            .option("checkpointLocation", str(tmp_path / "checkpoint"))
            .start()
        )
        for _ in range(WAIT * 20):
            if len(written()) >= at_least:
                break
            time.sleep(0.05)
        query.stop()
        assert query.exception() is None
        values = written()
        assert len(values) >= at_least
        assert values == list(range(len(values)))
