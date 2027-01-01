# SPDX-License-Identifier: Apache-2.0
"""``transformWithState`` of an embedded session over batch data: the processor runs in this process."""

from __future__ import annotations

import struct
from importlib.util import find_spec
from typing import Any

import pyarrow as pa
import pytest

from krishiv import _native
from krishiv.errors import PySparkNotImplementedError
from krishiv.sql import Row
from krishiv.sql.session import SparkSession
from krishiv.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from krishiv.sql.streaming import _state_messages as messages
from krishiv.sql.streaming.stateful_processor_util import TransformWithStateInPandasUdfUtils
from krishiv.sql.types import StructType

KEYS = "k string, v long"

# As in Spark, the three stateful methods are built on `pandas_udf`, which needs pandas.
needs_pandas = pytest.mark.skipif(find_spec("pandas") is None, reason="needs pandas")


def _spark() -> Any:
    """One UDF thread: a stateful task must not need it."""
    config = [("krishiv.python.udf.threads", "1")]
    return SparkSession(_native.Session(config), config)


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


# --- the runner over epochs, without an engine ---


class _ScriptedCalls:
    """Plays the engine for a list of calls: ``(mode, keys, rows)``."""

    def __init__(self, calls: list[tuple[str, list[str], list[int]]]) -> None:
        self.calls = calls
        self.pending: list[pa.RecordBatch] = []
        self.results: list[dict[str, Any]] = []
        self.key = b""
        self.values: dict[bytes, bytes] = {}

    def next_call(self) -> dict[str, Any] | None:
        if not self.calls:
            return None
        mode, keys, values = self.calls.pop(0)
        call = {"mode": mode, "batch_ms": 1000, "watermark_ms": 0, "watermark_present": False, "keys": None}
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
