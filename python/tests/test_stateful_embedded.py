# SPDX-License-Identifier: Apache-2.0
"""``transformWithState`` and ``applyInPandasWithState`` of an embedded session: the processor runs in this process."""

from __future__ import annotations

import gc
import os
import pathlib
import struct
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from importlib.util import find_spec
from typing import Any

import pyarrow as pa
import pytest

from krishiv import _native
from krishiv.errors import PySparkNotImplementedError, StreamingQueryException
from krishiv.sql import Row
from krishiv.sql.functions import expr, udf
from krishiv.sql.session import SparkSession
from krishiv.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from krishiv.sql.streaming import _state_messages as messages
from krishiv.sql.streaming.state import GroupStateTimeout
from krishiv.sql.streaming.stateful_processor_util import TransformWithStateInPandasUdfUtils
from krishiv.sql.types import StructType

KEYS = "k string, v long"

# As in Spark, the three stateful methods are built on `pandas_udf`, which needs pandas.
needs_pandas = pytest.mark.skipif(find_spec("pandas") is None, reason="needs pandas")


def _spark(*config: tuple[str, str]) -> Any:
    return SparkSession(_native.Session(list(config)), list(config))


def _in_a_process(case: str, **env: str) -> None:
    """Runs the function ``case`` of this file in a process of its own. The pool of UDF threads and the time zone
    belong to the process, and ``conftest.py`` has set up both for this one."""
    here = pathlib.Path(__file__).parent
    # `-c` puts the working folder first on the path: in `python/` that is the source package, which has no native
    # module when a wheel is tested.
    code = f"import sys; sys.path.insert(0, {str(here)!r}); import {__name__.rpartition('.')[2]} as t; t.{case}()"
    done = subprocess.run(
        [sys.executable, "-c", code],
        cwd=here,
        env={**os.environ, **env},
        capture_output=True,
        text=True,
        timeout=180,
        check=False,
    )
    assert done.returncode == 0, done.stderr[-3000:]


def _first(value: Any) -> Any:
    """The one field of a state value, which the API types as optional."""
    return value[0]


def _rows(df: Any) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in df.collect()]


def _sorted(df: Any) -> list[tuple[Any, ...]]:
    return sorted(_rows(df))


class _Totals(StatefulProcessor):
    """Keeps a sum, the values seen and a count per parity, and returns them."""

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.total = handle.getValueState("total", "n long")
        self.seen = handle.getListState("seen", "v long")
        self.parity = handle.getMapState("parity", "odd boolean", "n long")

    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        for row in rows:
            before = self.total.get()
            self.total.update(((0 if before is None else before[0]) + row.v,))
            self.seen.appendValue((row.v,))
            odd = (row.v % 2 == 1,)
            n = _first(self.parity.getValue(odd)) if self.parity.containsKey(odd) else 0
            self.parity.updateValue(odd, (n + 1,))
        odd_rows = _first(self.parity.getValue((True,))) if self.parity.containsKey((True,)) else 0
        yield Row(k=key[0], total=_first(self.total.get()), seen=len(list(self.seen.get())), odd=odd_rows)

    def handleInitialState(self, key: Any, initialState: Any, timerValues: Any) -> None:
        self.total.update((initialState.start,))


OUTPUT = "k string, total long, seen long, odd long"


@needs_pandas
def test_a_processor_keeps_each_kind_of_state_per_key() -> None:
    df = _spark().createDataFrame([("a", 1), ("b", 2), ("a", 3), ("a", 4), (None, 5)], KEYS)
    out = df.groupBy("k").transformWithState(_Totals(), OUTPUT, "Update", "None")
    assert [f.name for f in out.schema.fields] == ["k", "total", "seen", "odd"]
    assert sorted((str(k), *rest) for k, *rest in _rows(out)) == [
        ("None", 5, 1, 1),
        ("a", 8, 3, 2),
        ("b", 2, 1, 0),
    ]


@needs_pandas
def test_many_keys_come_back_once_each() -> None:
    df = _spark().range(5000).selectExpr("cast(id % 700 as string) k", "id v")
    out = _sorted(df.groupBy("k").transformWithState(_Totals(), OUTPUT, "Update", "None"))
    want: dict[str, list[int]] = {}
    for v in range(5000):
        want.setdefault(str(v % 700), []).append(v)
    assert out == sorted((k, sum(vs), len(vs), sum(v % 2 for v in vs)) for k, vs in want.items())


@needs_pandas
def test_initial_state_is_seen_before_the_rows() -> None:
    spark = _spark()
    df = spark.createDataFrame([("a", 1), ("b", 2)], KEYS)
    initial = spark.createDataFrame([("a", 100), ("c", 7)], "k string, start long").groupBy("k")
    out = df.groupBy("k").transformWithState(_Totals(), OUTPUT, "Update", "None", initial)
    rows = _sorted(out)
    assert ("a", 101, 1, 1) in rows
    assert ("b", 2, 1, 0) in rows


@needs_pandas
def test_inline_initial_state_outlives_its_dataframe() -> None:
    spark = _spark()

    def build() -> Any:
        table = pa.table({"k": ["a", "c"] * 5000, "start": pa.array(range(10000), pa.int64())})
        initial = spark.createDataFrame(table).groupBy("k").max("start").toDF("k", "start").groupBy("k")
        df = spark.createDataFrame([("a", 1), ("b", 2)], KEYS)
        return df.groupBy("k").transformWithState(_Totals(), OUTPUT, "Update", "None", initial)

    out = build()
    gc.collect()
    rows = _sorted(out)
    assert ("a", 9999, 1, 1) in rows
    assert ("b", 2, 1, 0) in rows


def _one_udf_thread() -> None:
    spark = _spark(("krishiv.python.udf.threads", "1"))
    add = udf(lambda v: v + 1, "long")
    df = spark.range(2000).repartition(3).select(expr("cast(id % 50 as string) k"), add("id").alias("v"))
    out = df.groupBy("k").transformWithState(_Totals(), OUTPUT, "Update", "None")
    rows = _rows(out.select("k", add("total"), "seen"))
    assert sorted(rows) == sorted((str(k), sum(range(k + 1, 2001, 50)) + 1, 40) for k in range(50))


@needs_pandas
def test_a_stateful_task_needs_no_udf_thread() -> None:
    # The one thread runs the scalar UDFs before and after the processor.
    _in_a_process("_one_udf_thread")


@needs_pandas
def test_each_run_starts_from_the_processor_as_it_was_passed() -> None:
    class Counting(_Totals):
        calls = 0

        def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
            self.calls += 1
            for _ in rows:
                pass
            yield Row(n=self.calls)

    processor = Counting()
    df = _spark().createDataFrame([("a", 1)], KEYS)
    out = df.groupBy("k").transformWithState(processor, "n long", "Update", "None")
    assert _rows(out) == [(1,)]
    assert _rows(out) == [(1,)]
    assert processor.calls == 0


@needs_pandas
def test_an_error_of_the_processor_reaches_the_caller_and_the_session_goes_on() -> None:
    class Fails(_Totals):
        def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
            raise ValueError("no such luck")
            yield

    spark = _spark()
    grouped = spark.createDataFrame([("a", 1)], KEYS).groupBy("k")
    with pytest.raises(Exception, match="no such luck"):
        grouped.transformWithState(Fails(), OUTPUT, "Update", "None").collect()
    assert _sorted(grouped.transformWithState(_Totals(), OUTPUT, "Update", "None")) == [("a", 1, 1, 1)]


@needs_pandas
def test_a_limit_over_the_output_keeps_whole_rows_and_the_session_goes_on() -> None:
    # The engine stores all output of a Python relation before it reads any, so every key still runs.
    spark = _spark()
    df = spark.range(500).selectExpr("cast(id as string) k", "id v")
    out = df.groupBy("k").transformWithState(_Totals(), OUTPUT, "Update", "None")
    rows = _rows(out.limit(3))
    assert len({row[0] for row in rows}) == 3
    assert all(row == (row[0], int(row[0]), 1, int(row[0]) % 2) for row in rows)
    assert len(_rows(out)) == 500


def test_pandas_frames() -> None:
    pd = pytest.importorskip("pandas")

    class Frames(_Totals):
        def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
            n = sum(int(frame["v"].sum()) for frame in rows)
            self.total.update((n,))
            yield pd.DataFrame({"k": [key[0]], "total": [_first(self.total.get())]})

    df = _spark().createDataFrame([("a", 1), ("b", 2), ("a", 3)], KEYS)
    out = df.groupBy("k").transformWithStateInPandas(Frames(), "k string, total long", "Update", "None")
    assert _sorted(out) == [("a", 4), ("b", 2)]


def test_an_event_time_column_is_refused() -> None:
    grouped = _spark().createDataFrame([("a", 1)], KEYS).groupBy("k")
    with pytest.raises(PySparkNotImplementedError, match="eventTimeColumnName"):
        grouped.transformWithState(_Totals(), OUTPUT, "Update", "EventTime", eventTimeColumnName="ts")


# --- streaming queries ---


class _CountsWithTimers(StatefulProcessor):
    """Counts the rows of a key, and returns the count again when the timer of the batch before is due."""

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.rows = handle.getValueState("rows", "n long")

    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        before = self.rows.get()
        n = (0 if before is None else before[0]) + len(list(rows))
        self.rows.update((n,))
        self.handle.registerTimer(timerValues.getCurrentProcessingTimeInMs() + 1)
        yield Row(k=key[0], n=n, timer=False)

    def handleExpiredTimer(self, key: Any, timerValues: Any, expiredTimerInfo: Any) -> Any:
        yield Row(k=key[0], n=_first(self.rows.get()), timer=True)


def _batches(
    build: Callable[[Any], Any],
    count: int,
    key: str = "if(value % 2 = 0, 'even', 'odd')",
    config: tuple[tuple[str, str], ...] = (),
) -> list[list[tuple[Any, ...]]]:
    """The first ``count`` micro-batches of ``build`` over groups of the numbers 0, 1, 2, ... (five per batch)."""
    ticks = _spark(*config).readStream.format("rate-micro-batch").option("rowsPerBatch", 5).load()
    out = build(ticks.selectExpr(f"{key} k", "value v").groupBy("k"))
    batches: list[list[tuple[Any, ...]]] = []
    enough = threading.Event()

    def keep(batch: Any, _epoch: int) -> None:
        batches.append(_sorted(batch))
        if len(batches) >= count:
            enough.set()

    query = out.writeStream.outputMode("update").foreachBatch(keep).start()
    try:
        deadline = time.monotonic() + 60
        while not enough.wait(0.05) and query.isActive and time.monotonic() < deadline:
            pass
        if (error := query.exception()) is not None:
            raise error
    finally:
        query.stop()
    return batches[:count]


@needs_pandas
def test_a_stream_keeps_the_state_of_a_processor_between_batches() -> None:
    batches = _batches(lambda grouped: grouped.transformWithState(_Totals(), OUTPUT, "Update", "None"), 3)
    assert batches == [
        [("even", 6, 3, 0), ("odd", 4, 2, 2)],
        [("even", 20, 5, 0), ("odd", 25, 5, 5)],
        [("even", 56, 8, 0), ("odd", 49, 7, 7)],
    ]


@needs_pandas
def test_a_timer_of_a_stream_fires_in_a_later_batch() -> None:
    schema = "k string, n long, timer boolean"
    batches = _batches(
        lambda grouped: grouped.transformWithState(_CountsWithTimers(), schema, "Update", "ProcessingTime"), 3
    )
    assert batches == [
        [("even", 3, False), ("odd", 2, False)],
        [("even", 5, False), ("even", 5, True), ("odd", 5, False), ("odd", 5, True)],
        [("even", 8, False), ("even", 8, True), ("odd", 7, False), ("odd", 7, True)],
    ]


def test_apply_in_pandas_with_state_over_a_stream() -> None:
    pd = pytest.importorskip("pandas")

    def count(key: Any, frames: Any, state: Any) -> Any:
        n = (state.get[0] if state.exists else 0) + sum(len(frame) for frame in frames)
        state.update((n,))
        yield pd.DataFrame({"k": [key[0]], "n": [n]})

    batches = _batches(
        lambda grouped: grouped.applyInPandasWithState(
            count, "k string, n long", "n long", "update", GroupStateTimeout.NoTimeout
        ),
        3,
    )
    assert batches == [[("even", 3), ("odd", 2)], [("even", 5), ("odd", 5)], [("even", 8), ("odd", 7)]]


def test_a_group_state_function_starts_anew_in_each_batch() -> None:
    pd = pytest.importorskip("pandas")

    class Counting:
        calls = 0

        def __call__(self, key: Any, frames: Any, state: Any) -> Any:
            self.calls += 1
            n = (state.get[0] if state.exists else 0) + sum(len(frame) for frame in frames)
            state.update((n,))
            yield pd.DataFrame({"k": [key[0]], "n": [n], "call": [self.calls]})

    count = Counting()

    def run() -> list[list[tuple[Any, ...]]]:
        return _batches(
            lambda grouped: grouped.applyInPandasWithState(
                count, "k string, n long, call long", "n long", "update", GroupStateTimeout.NoTimeout
            ),
            3,
        )

    batches = run()
    assert [[row[:2] for row in batch] for batch in batches] == [
        [("even", 3), ("odd", 2)],
        [("even", 5), ("odd", 5)],
        [("even", 8), ("odd", 7)],
    ]
    # Each batch has both keys, so a function kept from the batch before would count on.
    assert all(row[2] <= 2 for batch in batches for row in batch)
    assert run() == batches
    assert count.calls == 0


#: In Berlin the first two are the same local time, in New York the next two are, and the last is a local time that
#: New York does not have.
_CLOCK_CHANGES = (1729989000, 1729992600, 1730611800, 1730615400, 1710034200)


class _CountsOnly(_CountsWithTimers):
    """As its base, without the key in the result."""

    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        for row in super().handleInputRows(key, rows, timerValues):
            yield Row(n=row.n, timer=row.timer)

    def handleExpiredTimer(self, key: Any, timerValues: Any, expiredTimerInfo: Any) -> Any:
        yield Row(n=_first(self.rows.get()), timer=True)


class _CountsOnlyInPandas(_CountsOnly):
    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        import pandas as pd

        for row in super().handleInputRows(key, rows, timerValues):
            yield pd.DataFrame({"n": [row.n], "timer": [row.timer]})

    def handleExpiredTimer(self, key: Any, timerValues: Any, expiredTimerInfo: Any) -> Any:
        import pandas as pd

        yield pd.DataFrame({"n": [_first(self.rows.get())], "timer": [True]})


def _timestamp_keys() -> None:
    assert time.tzname == ("EST", "EDT")
    key = f"timestamp_seconds(element_at(array{_CLOCK_CHANGES}, cast(value % 5 as int) + 1))"
    forms = {"transformWithState": _CountsOnly(), "transformWithStateInPandas": _CountsOnlyInPandas()}
    for zone in ("Europe/Berlin", "America/New_York", "UTC"):
        for method, processor in forms.items():
            batches = _batches(
                lambda grouped, method=method, processor=processor: getattr(grouped, method)(
                    processor, "n long, timer boolean", "Update", "ProcessingTime"
                ),
                2,
                key,
                (("spark.sql.session.timeZone", zone),),
            )
            # Every batch has one row of each key, and the timers of the first batch are due in the second.
            assert batches == [[(1, False)] * 5, [(2, False)] * 5 + [(2, True)] * 5], (zone, method)


@needs_pandas
@pytest.mark.skipif(not hasattr(time, "tzset"), reason="Windows has no tzset and reads no zone name from TZ")
def test_timestamp_keys_stay_apart_over_a_clock_change() -> None:
    _in_a_process("_timestamp_keys", TZ="America/New_York")


@needs_pandas
def test_an_error_of_the_processor_ends_the_stream() -> None:
    class Fails(_Totals):
        def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
            raise ValueError("no such key")

    with pytest.raises(StreamingQueryException, match="no such key"):
        _batches(lambda grouped: grouped.transformWithState(Fails(), OUTPUT, "Update", "None"), 1)


# --- the runner over epochs, without an engine ---


class _ScriptedCalls:
    """Plays the engine for a list of calls: ``(mode, keys, rows)``."""

    def __init__(self, calls: list[tuple[str, list[str], list[int]]]) -> None:
        self.calls = calls
        self.pending: list[pa.RecordBatch] = []
        self.results: list[dict[str, Any]] = []
        self.key = b""
        self.values: dict[bytes, bytes] = {}
        self.epoch = 0

    def next_call(self) -> dict[str, Any] | None:
        if not self.calls:
            return None
        mode, keys, values = self.calls.pop(0)
        call = {
            "mode": mode,
            "epoch": self.epoch,
            "batch_ms": 1000,
            "watermark_ms": 0,
            "watermark_present": False,
            "keys": None,
        }
        self.epoch += mode == "complete"
        if keys:
            counts = pa.array([1] * len(keys), pa.int64())
            call["keys"] = pa.record_batch([pa.array(keys), counts], names=["k", "count"])
            self.pending = [pa.record_batch([pa.array(keys), pa.array(values, pa.int64())], names=["k", "v"])]
        return call

    def rows(self) -> pa.RecordBatch | None:
        return self.pending.pop(0) if self.pending else None

    def states(self, start: int) -> pa.RecordBatch:
        raise AssertionError("a processor has no group states")

    def changes(self, batch: pa.RecordBatch) -> None:
        raise AssertionError("a processor has no group states")

    def result(self, batch: pa.RecordBatch) -> None:
        for row in batch.to_pylist():
            self.results.append(next(iter(row.values())) if batch.num_columns == 1 else row)

    def finished(self) -> None:
        assert not self.pending

    def ask(self, request: bytes) -> bytes:
        message = messages.StateRequest()
        message.ParseFromString(request)
        answer = messages.StateResponse(statusCode=0)
        if "utilsRequest" in vars(message):
            ddl = message.utilsRequest.parseStringSchema.schema
            assert ddl == "n long"
            schema = StructType().add("n", "long").json()
            answer = messages.StateResponseWithStringTypeVal(statusCode=0, value=schema)
        elif "implicitGroupingKeyRequest" in vars(message):
            self.key = message.implicitGroupingKeyRequest.setImplicitKey.key
        elif "stateVariableRequest" in vars(message):
            state = message.stateVariableRequest.valueStateCall
            if "valueStateUpdate" in vars(state):
                self.values[self.key] = state.valueStateUpdate.value
            else:
                answer = messages.StateResponse(statusCode=0, value=self.values.get(self.key, b""))
        data = answer.SerializeToString()
        return struct.pack(">i", len(data)) + data


class _Remembers(StatefulProcessor):
    """Counts its calls twice: in state, and on itself."""

    def __init__(self) -> None:
        self.on_self = 0

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.in_state = handle.getValueState("n", "n long")

    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        before = self.in_state.get()
        self.in_state.update(((0 if before is None else before[0]) + 1,))
        self.on_self += 1
        yield Row(k=key[0], in_state=_first(self.in_state.get()), on_self=self.on_self)


def test_state_outlives_an_epoch_and_the_processor_does_not() -> None:
    from krishiv._udf.stateful import InProcessStateful, run_in_process

    output = StructType().add("k", "string").add("in_state", "long").add("on_self", "long")
    epoch = [("data", ["a", "b"], [1, 2]), ("timers", [], []), ("complete", [], [])]
    calls = _ScriptedCalls([("open", [], []), *epoch, *epoch])
    udf = InProcessStateful(TransformWithStateInPandasUdfUtils(_Remembers(), "None").transformWithStateUDF, output, 213)
    run_in_process(udf, {"key": StructType().add("k", "string").jsonValue()}, calls.ask, calls, 0)
    assert calls.results == [
        {"k": "a", "in_state": 1, "on_self": 1},
        {"k": "b", "in_state": 1, "on_self": 2},
        {"k": "a", "in_state": 2, "on_self": 1},
        {"k": "b", "in_state": 2, "on_self": 2},
    ]


def test_a_snapshot_copies_an_object_with_its_builtin_method() -> None:
    from krishiv._udf.stateful import _Snapshot

    class Holder:
        def __init__(self) -> None:
            self.items: list[int] = []
            self.add = self.items.append
            self.size = len

    held = Holder()
    snapshot = _Snapshot(held)
    for _ in range(2):
        copy = snapshot.load()
        copy.add(1)
        assert copy.items == [1]
        assert copy.size is len
    assert held.items == []


@pytest.mark.parametrize(
    ("message", "field", "limit"),
    [
        (messages.RegisterTimer, "expiryTimestampMs", 1 << 63),
        (messages.TTLConfig, "durationMs", 1 << 63),
        (messages.StateRequest, "version", 1 << 31),
    ],
)
def test_a_number_outside_its_field_is_refused(message: Any, field: str, limit: int) -> None:
    for good in (-limit, -1, 0, limit - 1):
        back = message()
        back.ParseFromString(message(**{field: good}).SerializeToString())
        assert getattr(back, field) == good
    for bad in (-limit - 1, limit, 2**64 + 1):
        with pytest.raises(ValueError, match=field):
            message(**{field: bad}).SerializeToString()
    with pytest.raises(TypeError):
        message(**{field: 1.5}).SerializeToString()
