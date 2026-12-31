# SPDX-License-Identifier: Apache-2.0
"""How the partitions of a Python data source are read, against the recording of Spark 4.2.0 in
``tests/fixtures/spark-4.2.0/python-datasource-partitions`` (the sources are those of its ``oracle.py.txt``)."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from krishiv.errors import PySparkException
from krishiv.sql import SparkSession
from krishiv.sql import functions as F
from krishiv.sql.datasource import DataSource, DataSourceReader, InputPartition

pa = pytest.importorskip("pyarrow")

GOLDEN = Path(__file__).parents[2] / "tests/fixtures/spark-4.2.0/python-datasource-partitions/classic.json"
PUSHDOWN_GOLDEN = Path(__file__).parents[2] / "tests/fixtures/spark-4.3.0/python-datasource-pushdown/classic.json"


@pytest.fixture(scope="module")
def golden() -> dict[str, Any]:
    return json.loads(GOLDEN.read_text())["cases"]


@pytest.fixture
def spark() -> SparkSession:
    return SparkSession.builder.create()


class Log:
    """What the source's methods did, from any thread."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.events: list[tuple[str, Any]] = []

    def add(self, event: str, key: Any = None) -> None:
        with self.lock:
            self.events.append((event, key))

    def reads(self) -> list[Any]:
        return [k for e, k in self.events if e == "read"]

    def __reduce__(self) -> Any:  # one log for every copy of the reader
        return _log, (id(self),)


LOGS: dict[int, Log] = {}


def _log(key: int) -> Log:
    return LOGS[key]


Body = Callable[[Any, Any], Iterator[Any]]


def _three_rows(_reader: Any, k: Any) -> Iterator[Any]:
    for i in range(3):
        yield (k, i)


def make(
    spark: SparkSession,
    n: int = 4,
    schema: str = "p int, i int",
    body: Body = _three_rows,
    partitions: Callable[[], list[InputPartition]] | None = None,
    reader_init: Callable[[Any], None] | None = None,
) -> tuple[Any, Log]:
    log = Log()
    LOGS[id(log)] = log

    class Reader(DataSourceReader):
        def __init__(self) -> None:
            self.log = log
            self.seen_partitions = False
            self.reads = 0
            log.add("reader")
            if reader_init:
                reader_init(self)

        def partitions(self) -> Any:
            self.log.add("partitions")
            self.seen_partitions = True
            return partitions() if partitions else [InputPartition(k) for k in range(n)]

        def read(self, partition: InputPartition) -> Iterator[Any]:
            k = partition.value if partition is not None else None
            self.reads += 1
            self.log.add("read", k)
            yield from body(self, k)

    class Source(DataSource):
        @classmethod
        def name(cls) -> str:
            return "recorded"

        def schema(self) -> str:
            return schema

        def reader(self, schema: Any) -> DataSourceReader:
            return Reader()

    spark.dataSource.register(Source)
    return spark.read.format("recorded").load(), log


def rows(df: Any) -> list[list[Any]]:
    return [list(r) for r in df.collect()]


def expected(golden: dict[str, Any], case: str) -> Any:
    result = golden[case]["result"]
    assert result["ok"] is True
    return result["value"]


def test_rows_come_in_partition_order_from_parallel_reads(spark: SparkSession, golden: dict[str, Any]) -> None:
    def slow(_reader: Any, k: int) -> Iterator[Any]:
        time.sleep(0.4 - 0.1 * k)
        for i in range(2):
            yield (k, i)

    df, log = make(spark, body=slow)
    assert rows(df) == expected(golden, "order")
    assert sorted(log.reads()) == [0, 1, 2, 3]


def test_partitions_are_read_at_the_same_time(spark: SparkSession) -> None:
    both = threading.Barrier(2)

    def meet(_reader: Any, k: int) -> Iterator[Any]:
        both.wait(timeout=60)  # one read alone breaks the barrier and fails the query
        yield (k, 0)

    df, _ = make(spark, n=2, body=meet)
    assert rows(df) == [[0, 0], [1, 0]]


def test_partition_id_is_the_position_in_the_list(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, _ = make(spark, n=5, body=lambda _r, k: iter([(k, 0)]))
    assert rows(df.select("p", F.spark_partition_id())) == expected(golden, "partition_id")


def test_each_read_has_its_own_reader_from_before_partitions(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, _ = make(
        spark,
        n=6,
        schema="seen_partitions int, reads int",
        body=lambda r, _k: iter([(int(r.seen_partitions), r.reads)]),
    )
    for action in ("first", "second"):
        assert rows(df) == golden["state"]["result"][action]["value"]


def test_a_reader_that_does_not_pickle_fails_before_partitions(spark: SparkSession, golden: dict[str, Any]) -> None:
    def lock(reader: Any) -> None:
        reader.lock = threading.Lock()

    df, log = make(spark, reader_init=lock)
    with pytest.raises(PySparkException) as e:
        df.collect()
    want = golden["reader_not_picklable"]["result"]
    assert (e.value.getCondition(), e.value.getSqlState()) == (want["condition"], want["sqlstate"])
    assert "Failed to initialize Python data source reader" in str(e.value)
    assert ("partitions", None) not in log.events


def test_a_partition_that_does_not_pickle_fails(spark: SparkSession) -> None:
    # Spark fails with a raw NegativeArraySizeException here, a defect; Krishiv names the step
    df, log = make(spark, partitions=lambda: [InputPartition(threading.Lock())])
    with pytest.raises(PySparkException) as e:
        df.collect()
    assert e.value.getCondition() == "PYTHON_DATA_SOURCE_ERROR"
    assert log.reads() == []


def test_limit_ends_an_endless_reader(spark: SparkSession, golden: dict[str, Any]) -> None:
    def endless(_reader: Any, k: int) -> Iterator[Any]:
        i = 0
        while True:
            yield (k, i)
            i += 1

    df, log = make(spark, body=endless)
    assert rows(df.limit(2)) == expected(golden, "limit_endless")
    assert log.reads() == [0]


def test_a_limit_runs_the_readers_cleanup(spark: SparkSession) -> None:
    """A reader that a LIMIT leaves early is closed, so its ``finally`` runs."""
    closed: list[int] = []

    def cleaning(_reader: Any, k: int) -> Iterator[Any]:
        try:
            i = 0
            while True:
                yield (k, i)
                i += 1
        finally:
            closed.append(k)

    df, _log = make(spark, body=cleaning)
    assert len(rows(df.limit(2))) == 2
    deadline = time.monotonic() + 10
    while not closed and time.monotonic() < deadline:
        time.sleep(0.01)
    assert closed == [0]


def test_a_partition_is_read_on_one_thread(spark: SparkSession) -> None:
    """sqlite3 refuses a connection used on another thread than the one that opened it."""

    def from_sqlite(_reader: Any, k: int) -> Iterator[Any]:
        connection = sqlite3.connect(":memory:")
        try:
            for i in range(20_000):
                yield (k, connection.execute("SELECT ?", (i,)).fetchone()[0])
        finally:
            connection.close()

    df, _log = make(spark, body=from_sqlite)
    assert df.count() == 80_000


def test_limit_reads_the_next_partition_only_when_needed(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, log = make(spark)
    assert rows(df.limit(5)) == expected(golden, "limit_across")
    assert log.reads() == [0, 1]


def _error_of(df: Any) -> tuple[str | None, str | None, str]:
    with pytest.raises(PySparkException) as e:
        df.collect()
    return e.value.getCondition(), e.value.getSqlState(), str(e.value)


def test_a_failing_partition_fails_the_query(spark: SparkSession, golden: dict[str, Any]) -> None:
    def fail_one(_reader: Any, k: int) -> Iterator[Any]:
        yield (k, 0)
        if k == 1:
            raise ValueError("boom in partition 1")

    df, _ = make(spark, body=fail_one)
    want = golden["one_fails"]["result"]
    condition, sqlstate, text = _error_of(df)
    assert (condition, sqlstate) == (want["condition"], want["sqlstate"])
    assert "ValueError: boom in partition 1" in text


def test_unused_columns_are_still_asked_for_and_checked(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, _ = make(spark, n=2)
    assert rows(df.select("i")) == expected(golden, "columns")
    assert df.count() == expected(golden, "columns_count")
    for case, row in (("bad_value_in_unused_column", ("not an int", 7)), ("only_used_column_returned", (7,))):
        df, _ = make(spark, n=1, body=lambda _r, _k, row=row: iter([row]))
        want = golden[case]["result"]
        assert _error_of(df.select("i"))[:2] == (want["condition"], want["sqlstate"])


def test_an_empty_partition_list_reads_once_with_none(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, log = make(spark, partitions=list, body=lambda _r, _k: iter([(0, 1)]))
    assert rows(df.select("p", F.spark_partition_id())) == expected(golden, "empty_list")
    assert log.reads() == [None]


def test_partitions_without_rows(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, _ = make(spark, body=lambda _r, _k: iter([]))
    assert rows(df) == expected(golden, "no_rows")


def test_a_union_with_itself_reads_twice(spark: SparkSession, golden: dict[str, Any]) -> None:
    df, log = make(spark, n=2, body=lambda _r, k: iter([(k, 0)]))
    assert rows(df.union(df)) == expected(golden, "union_self")
    planned = [name for name, _ in log.events if name in ("reader", "partitions")]
    assert planned == ["reader", "partitions"]
    assert len(log.reads()) == 4


def test_later_actions_read_the_partitions_of_the_first(spark: SparkSession) -> None:
    recorded = json.loads(PUSHDOWN_GOLDEN.read_text())["call_counts"]["explain_count_show|no filter"]["counts"]
    df, log = make(spark, n=3)
    for action in ("explain", "count", "show"):
        log.events.clear()
        getattr(df, action)()
        counts = {name: sum(e == name for e, _ in log.events) for name in ("reader", "partitions", "read")}
        assert counts == {name: recorded[action][name] for name in counts}, action


def test_arrow_batches_of_any_size(spark: SparkSession, golden: dict[str, Any]) -> None:
    def arrow_body(_reader: Any, k: int) -> Iterator[Any]:
        for size in (3, 0, 25000):
            columns = {"p": pa.array([k] * size, pa.int32()), "i": pa.array(range(size), pa.int32())}
            yield pa.RecordBatch.from_pydict(columns)

    df, _ = make(spark, n=2, body=arrow_body)
    assert rows(df.groupBy("p").count().orderBy("p")) == expected(golden, "arrow_batches")


def test_a_source_larger_than_the_memory_limit() -> None:
    # 4 partitions of 64 batches of 1 MiB against a limit of 64 MiB: only the batches in flight are held
    spark = SparkSession.builder.config("krishiv.memory.limit", "64m").create()
    rows_per_batch = 1 << 17

    def big(_reader: Any, k: int) -> Iterator[Any]:
        for _ in range(64):
            yield pa.RecordBatch.from_pydict({"a": pa.array([k] * rows_per_batch, pa.int64())})

    df, _ = make(spark, schema="a BIGINT", body=big)
    total = 64 * rows_per_batch
    assert rows(df.groupBy("a").count().orderBy("a")) == [[k, total] for k in range(4)]
