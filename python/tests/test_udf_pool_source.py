# SPDX-License-Identifier: Apache-2.0
"""A Python data source's steps (``krishiv._udf.source``) and the pool worker's ``source`` message, run in this
process.

The server runs the same code in a pool worker with ``pyspark-client`` (``krishiv-udf-pool``'s ``tests/sources.rs``).
The wheel's test environment has no ``pyspark``, so the names the steps import from it are stand-ins: ``pickle`` for
``cloudpickle``, and ``krishiv``'s own error, type and data source classes, which have the same shape.
"""

from __future__ import annotations

import datetime
import decimal
import json
import os
import pickle
import socket
import sys
import types
from collections.abc import Iterator
from typing import Any

import pytest

pa = pytest.importorskip("pyarrow")

import krishiv.errors as kerrors  # noqa: E402
import krishiv.sql.datasource as kds  # noqa: E402
import krishiv.sql.types as ktypes  # noqa: E402
from krishiv._udf import pool_worker  # noqa: E402
from krishiv._udf import source as steps  # noqa: E402
from krishiv.sql.row import Row  # noqa: E402

pytestmark = pytest.mark.skipif(not hasattr(os, "memfd_create"), reason="memfds are Linux only")

SCHEMA = ktypes.StructType([ktypes.StructField("a", ktypes.LongType())])
SCHEMA_JSON = SCHEMA.json()


@pytest.fixture(autouse=True)
def fake_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    pyspark.__version__ = "4.2.1"  # ty: ignore[unresolved-attribute]
    pyspark.cloudpickle = pickle  # ty: ignore[unresolved-attribute]
    pyspark.errors = kerrors  # ty: ignore[unresolved-attribute]
    pyspark.sql = sql  # ty: ignore[unresolved-attribute]
    sql.datasource = kds  # ty: ignore[unresolved-attribute]
    pytypes = types.ModuleType("pyspark.sql.types")
    pytypes.StructType = ktypes.StructType  # ty: ignore[unresolved-attribute]
    pytypes.Row = Row  # ty: ignore[unresolved-attribute]
    sql.types = pytypes  # ty: ignore[unresolved-attribute]
    for name, module in {
        "pyspark": pyspark,
        "pyspark.errors": kerrors,
        "pyspark.sql": sql,
        "pyspark.sql.datasource": kds,
        "pyspark.sql.types": pytypes,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)


class Reader(kds.DataSourceReader):
    def __init__(self, output: Any = None, partitions: Any = None) -> None:
        self.output = output
        self.given = partitions

    def partitions(self) -> Any:
        if self.given is None:
            raise NotImplementedError
        return self.given

    def read(self, partition: Any) -> Any:
        if self.output == "not an iterator":
            return 3
        return iter(self.output)


class TakesFirst(Reader):
    def pushFilters(self, filters: list[Any]) -> Any:
        return filters[1:]


class Invents(Reader):
    def pushFilters(self, filters: list[Any]) -> Any:
        return [kds.IsNull(("other",))]


class Source(kds.DataSource):
    reader_of: Any = None
    own_schema: Any = "a bigint"

    @classmethod
    def name(cls) -> str:
        return "src"

    def schema(self) -> Any:
        return self.own_schema

    def reader(self, schema: Any) -> Any:
        return self.reader_of


class StructSource(Source):
    own_schema = SCHEMA


class StaticName(kds.DataSource):
    @staticmethod
    def name() -> str:
        return "src"


def _create(cls: Any, **extra: Any) -> tuple[dict[str, Any], bytes]:
    return steps.create(lambda: cls, {"name": "SRC", "options": [["k", "v"]], **extra})


def _request(filters: list[Any] | None = None, pushdown: bool = False) -> dict[str, Any]:
    return {"schema": SCHEMA_JSON, "filters": filters or [], "pushdown": pushdown}


def _plan(reader: Any, request: dict[str, Any] | None = None) -> tuple[dict[str, Any], bytes]:
    source = Source(options={})
    source.reader_of = reader
    return steps.plan(pickle.dumps(source), request or _request())


def test_create_answers_the_schema() -> None:
    answer, made = _create(Source)
    assert answer == {"ddl": "a bigint"}
    assert isinstance(pickle.loads(made), Source)
    assert _create(StructSource)[0] == {"json": SCHEMA_JSON}
    assert _create(Source, schema=SCHEMA_JSON)[0] == {"json": SCHEMA_JSON}


@pytest.mark.parametrize("cls", [int, StaticName])
def test_create_refuses_what_is_no_data_source(cls: Any) -> None:
    with pytest.raises(steps.SourceError) as raised:
        _create(cls)
    assert raised.value.step == steps.CREATE
    assert getattr(raised.value.__cause__, "getCondition", lambda: "")() == "DATA_SOURCE_TYPE_MISMATCH"


def test_create_refuses_another_name() -> None:
    with pytest.raises(steps.SourceError):
        steps.create(lambda: Source, {"name": "another", "options": []})


@pytest.mark.parametrize(
    ("spec", "value"),
    [
        (7, 7),
        (["float", "1.5"], 1.5),
        (["decimal", "2.50"], decimal.Decimal("2.50")),
        (["binary", "00ff"], b"\x00\xff"),
        (["date", 1], datetime.date(1970, 1, 2)),
        (["timestamp_ntz", 1_000_000], datetime.datetime(1970, 1, 1, 0, 0, 1)),
        (["timestamp", 0], datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)),
    ],
)
def test_filter_values(spec: Any, value: Any) -> None:
    assert steps._value(spec) == value


def test_filters_are_rebuilt() -> None:
    assert isinstance(steps._filter(kds, ["Not", [], ["IsNull", ["a"], None]]), kds.Not)
    assert isinstance(steps._filter(kds, ["In", ["a"], [1, 2]]), kds.In)
    assert isinstance(steps._filter(kds, ["EqualTo", ["a"], 1]), kds.EqualTo)


FILTERS = [["EqualTo", ["a"], 1], ["GreaterThan", ["a"], 0]]


def test_plan_reports_the_filters_the_reader_took() -> None:
    assert _plan(TakesFirst([]), _request(FILTERS, pushdown=True))[0] == {"pushed": [0], "count": 1}
    assert _plan(TakesFirst([]), _request(pushdown=True))[0] == {"pushed": [], "count": 1}
    assert _plan(Reader([]), _request(FILTERS))[0] == {"pushed": [], "count": 1}


def test_plan_offers_nothing_to_a_pyspark_without_push_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    old = types.SimpleNamespace(DataSourceReader=object)
    source = Source(options={})
    source.reader_of = Reader([])
    assert steps._reader(old, source, _request(FILTERS, pushdown=True))[1] == []


@pytest.mark.parametrize(
    ("reader", "request_", "step"),
    [
        (3, _request(), steps.INITIALIZE),
        (TakesFirst([]), _request(FILTERS), steps.INITIALIZE),
        (Invents([]), _request(FILTERS, pushdown=True), steps.INITIALIZE),
        (Reader([], partitions=3), _request(), steps.PARTITIONS),
        (Reader([], partitions=[3]), _request(), steps.PARTITIONS),
    ],
)
def test_plan_failures_name_their_step(reader: Any, request_: dict[str, Any], step: tuple[str, str]) -> None:
    with pytest.raises(steps.SourceError) as raised:
        _plan(reader, request_)
    assert raised.value.step == step


def _pieces(planned: bytes, count: int) -> list[bytes]:
    """The pickled reader and partitions of a plan's answer: what the server cuts by the table of lengths."""
    table = 8 * (count + 1)
    out, at = [], table
    for i in range(0, table, 8):
        length = int.from_bytes(planned[i : i + 8], "little")
        out.append(planned[at : at + length])
        at += length
    assert at == len(planned)
    return out


def _reading(reader: Any, schema: Any = SCHEMA) -> tuple[bytes, dict[str, Any]]:
    """The blob and the request of a ``read`` step for the only partition of ``reader``."""
    function = pickle.dumps((reader, Source(options={})))
    request = {"schema": schema.json(), "max_rows": 2, "reader": len(function)}
    return function + pickle.dumps(kds.InputPartition(None)), request


def _read(reader: Any, schema: Any = SCHEMA) -> list[Any]:
    return [row for batch in steps.read(*_reading(reader, schema)) for row in batch.to_pylist()]


def _arrow(values: list[Any], name: str = "a", kind: Any = None) -> Any:
    return pa.RecordBatch.from_arrays([pa.array(values, kind or pa.int64())], names=[name])


@pytest.mark.parametrize(
    "output",
    [
        [(1,), (2,), (3,)],
        [[1], [2], [3]],
        [Row(a=1), Row(a=2), Row(a=3)],
        [_arrow([1, 2]), _arrow([3])],
    ],
)
def test_read_takes_rows_and_batches(output: list[Any]) -> None:
    assert _read(Reader(output)) == [{"a": 1}, {"a": 2}, {"a": 3}]


def test_read_of_nothing_is_empty() -> None:
    assert _read(Reader([])) == []


def test_read_without_columns_keeps_its_rows() -> None:
    assert _read(Reader([(), (), ()]), schema=ktypes.StructType([])) == [{}, {}, {}]


@pytest.mark.parametrize(
    ("output", "condition"),
    [
        ("not an iterator", "DATA_SOURCE_INVALID_RETURN_TYPE"),
        ([3], "DATA_SOURCE_INVALID_RETURN_TYPE"),
        ([(1, 2)], "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"),
        ([Row(b=1)], "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"),
        ([pa.RecordBatch.from_arrays([], names=[])], "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"),
        ([_arrow([1], name="b")], "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"),
        ([_arrow([1], kind=pa.int32())], "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"),
    ],
)
def test_read_refuses_what_does_not_fit(output: Any, condition: str) -> None:
    with pytest.raises(kerrors.PySparkRuntimeError) as raised:
        _read(Reader(output))
    assert raised.value.getCondition() == condition


def _two_columns(first: str, second: str) -> Any:
    return pa.RecordBatch.from_arrays([pa.array([1], pa.int64()), pa.array([2], pa.int64())], names=[first, second])


def test_read_checks_every_batch_not_only_the_first() -> None:
    both = ktypes.StructType([ktypes.StructField("a", ktypes.LongType()), ktypes.StructField("b", ktypes.LongType())])
    # Both batches of the declared names and types: read as they are.
    assert _read(Reader([_two_columns("a", "b"), _two_columns("a", "b")]), schema=both) == [
        {"a": 1, "b": 2},
        {"a": 1, "b": 2},
    ]
    # Only the second batch has its columns swapped: its values would reach the engine under the wrong names.
    for later in (_two_columns("b", "a"), _arrow([1])):
        with pytest.raises(kerrors.PySparkRuntimeError) as raised:
            _read(Reader([_two_columns("a", "b"), later]), schema=both)
        assert raised.value.getCondition() == "DATA_SOURCE_RETURN_SCHEMA_MISMATCH"
    # A later element that is no batch is refused with the return-type error.
    with pytest.raises(kerrors.PySparkRuntimeError) as raised:
        _read(Reader([_two_columns("a", "b"), (1, 2)]), schema=both)
    assert raised.value.getCondition() == "DATA_SOURCE_INVALID_RETURN_TYPE"


ASKED: list[int] = []


class Endless(Reader):
    def read(self, partition: Any) -> Any:
        for n in range(1_000_000):
            ASKED.append(n)
            yield _arrow([n])


def test_read_asks_the_source_for_one_batch_at_a_time() -> None:
    ASKED.clear()
    batches = steps.read(*_reading(Endless()))
    assert next(batches).to_pylist() == [{"a": 0}]
    # The first batch, and at most one looked at ahead of it.
    assert len(ASKED) <= 2


def test_plan_sends_each_partition_on_its_own() -> None:
    given = [kds.InputPartition("x" * n) for n in (1, 1000, 10)]
    answer, planned = _plan(Reader([], partitions=given))
    assert answer["count"] == 3
    _, *partitions = _pieces(planned, 3)
    assert [pickle.loads(p).value for p in partitions] == [p.value for p in given]


# ---- the worker's `source` message


@pytest.fixture
def pair() -> Iterator[tuple[socket.socket, socket.socket]]:
    server, worker = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    yield server, worker
    server.close()
    worker.close()


def _send(sock: socket.socket, msg: dict[str, Any], data: bytes) -> None:
    fd = os.memfd_create("test-source", os.MFD_CLOEXEC)
    try:
        os.write(fd, data)
        socket.send_fds(sock, [json.dumps(msg).encode()], [fd])
    finally:
        os.close(fd)


def _load(sock: socket.socket, cls: Any) -> None:
    command = pickle.dumps(cls)
    version = f"{sys.version_info[0]}.{sys.version_info[1]}"
    _send(sock, {"t": "udf", "id": 7, "eval_type": -1, "python_ver": version, "len": len(command)}, command)


def _step(sock: socket.socket, step: str, blob: bytes, request: dict[str, Any]) -> None:
    text = json.dumps({"conf": {}, **request}).encode()
    _send(sock, {"t": "source", "step": step, "udf": 7, "blob": len(blob), "len": len(text)}, blob + text)


def _answers(server: socket.socket, worker: socket.socket) -> list[tuple[dict[str, Any], bytes]]:
    """Everything the worker says until the socket's end, with what each descriptor holds."""
    server.shutdown(socket.SHUT_WR)
    pool_worker._Worker(worker).serve()
    worker.shutdown(socket.SHUT_WR)
    out = []
    while True:
        data, fds, _flags, _addr = socket.recv_fds(server, 1 << 20, 4)
        if not data:
            return out
        held = b""
        for fd in fds:
            held = os.pread(fd, os.fstat(fd).st_size, 0)
            os.close(fd)
        out.append((json.loads(data), held))


def test_the_worker_creates_a_source(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    _load(server, Source)
    _step(server, "create", b"", {"name": "src", "options": []})
    msg, held = _answers(server, worker)[-1]
    assert msg["t"] == "sourced"
    assert json.loads(held[msg["blob"] :]) == {"ddl": "a bigint"}


def test_the_worker_plans_and_reads(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    source = Source(options={})
    source.reader_of = Reader([(1,), (2,), (3,)])
    answer, planned = steps.plan(pickle.dumps(source), _request())
    function, partition = _pieces(planned, answer["count"])
    _load(server, Source)
    _step(server, "plan", pickle.dumps(source), _request())
    _step(server, "read", function + partition, {"schema": SCHEMA_JSON, "max_rows": 2, "reader": len(function)})
    for _ in range(2):  # one for each batch: three rows, two in a batch
        server.send(b'{"t":"next"}')
    plan_answer, first, second, done = _answers(server, worker)[-4:]
    assert plan_answer[0]["t"] == "sourced"
    rows = []
    for msg, held in (first, second):
        assert msg == {"t": "result", "len": len(held)}
        with pa.ipc.open_stream(held) as stream:
            rows.append(stream.read_all().to_pylist())
    assert rows == [[{"a": 1}, {"a": 2}], [{"a": 3}]]
    assert done == ({"t": "done"}, b"")


def test_the_worker_waits_for_the_server_between_batches(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    blob, request = _reading(Reader([(1,), (2,), (3,)]))
    _load(server, Source)
    _step(server, "read", blob, request)
    server.send(b'{"t":"cancel"}')  # not the "next" it waits for
    kinds = [msg["t"] for msg, _ in _answers(server, worker)][-2:]
    assert kinds == ["result", "error"]


def test_the_worker_reports_each_failure_and_goes_on(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    _load(server, Source)
    _step(server, "create", b"", {"name": "another", "options": []})
    _step(server, "read", *_reading(Reader([3])))
    blob, request = _reading(Reader([(1,)]))
    _step(server, "read", blob, request)
    server.send(b'{"t":"next"}')
    answers = [msg for msg, _ in _answers(server, worker)]
    errors = [msg for msg in answers if msg["t"] == "error"]
    assert [a["kind"] for a in errors] == ["python", "python"]
    assert (errors[0]["action"], errors[0]["type"]) == steps.CREATE
    assert [msg["t"] for msg in answers[-2:]] == ["result", "done"]


@pytest.mark.parametrize(
    ("msg", "data"),
    [
        ({"t": "source", "step": "create"}, b""),
        ({"t": "source", "step": "dance", "udf": 7, "blob": 0, "len": 2}, b"{}"),
        ({"t": "source", "step": "create", "udf": 7, "blob": 0, "len": 2}, b"{}"),
    ],
)
def test_an_unreadable_source_message_ends_the_worker(
    pair: tuple[socket.socket, socket.socket], msg: dict[str, Any], data: bytes
) -> None:
    server, worker = pair
    _load(server, Source)
    _send(server, msg, data)
    last = _answers(server, worker)[-1][0]
    assert (last["t"], last["kind"]) == ("error", "protocol")


def test_a_batch_for_a_source_is_refused(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    _load(server, Source)
    _send(server, {"t": "batch", "udf": 7, "len": 0, "conf": {}}, b"")
    last = _answers(server, worker)[-1][0]
    assert last["t"] == "error"
    assert "a batch for a relation UDF" in last["message"]


def test_register_refuses_a_name_that_is_no_string() -> None:
    class Numbered(kds.DataSource):
        @classmethod
        def name(cls) -> Any:
            return 7

    with pytest.raises(kerrors.PySparkRuntimeError, match="DATA_SOURCE_TYPE_MISMATCH"):
        kds.DataSourceRegistration(object()).register(Numbered)  # ty: ignore[invalid-argument-type]
