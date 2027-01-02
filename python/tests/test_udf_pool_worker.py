# SPDX-License-Identifier: Apache-2.0
"""The pool worker's program (``krishiv._udf.pool_worker``) and the worker-only branches of ``_host`` and
``types`` (design ``P3-T014-connect-udfs-sandbox.md`` §3.1, §3.3), run in this process.

The server runs the same code in a separate interpreter (``krishiv-udf-pool``'s ``tests/pool.rs`` starts real
workers with ``pyspark-client``). Here the worker is driven over a real ``AF_UNIX``/``SOCK_SEQPACKET`` socket
pair with real memfds, as the server drives it; the wheel's test environment has no ``pyspark``, so the two
``pyspark`` names the worker imports (``cloudpickle`` and ``pyspark.errors``) are stand-ins: ``pickle`` and the
``krishiv.errors`` classes, which take the same arguments.
"""

from __future__ import annotations

import errno
import importlib.util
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
from krishiv._udf import _host, pool_worker  # noqa: E402
from krishiv._udf import types as udf_types  # noqa: E402
from krishiv.sql.types import LongType, StructField, StructType  # noqa: E402

pytestmark = pytest.mark.skipif(not hasattr(os, "memfd_create"), reason="memfds are Linux only")

ARROW_BATCHED = 101
PYTHON_VER = f"{sys.version_info[0]}.{sys.version_info[1]}"


def _plus_one(x: Any) -> Any:
    return None if x is None else x + 1


def _minus(a: Any, b: Any = 0) -> Any:
    return a - b


def _boom(x: Any) -> Any:
    raise ValueError("界" * (48 * 1024))


@pytest.fixture
def fake_pyspark(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """``pyspark`` with the names the worker imports: ``cloudpickle`` (``pickle`` here) and the errors."""
    pyspark = types.ModuleType("pyspark")
    pyspark.__version__ = "4.2.1"  # ty: ignore[unresolved-attribute]
    pyspark.cloudpickle = pickle  # ty: ignore[unresolved-attribute]
    errors = types.ModuleType("pyspark.errors")
    for name in (
        "PySparkImportError",
        "PySparkNotImplementedError",
        "PySparkRuntimeError",
        "PySparkTypeError",
        "PySparkValueError",
        "UnsupportedOperationException",
    ):
        setattr(errors, name, getattr(kerrors, name))
    pyspark.errors = errors  # ty: ignore[unresolved-attribute]
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.errors", errors)
    return pyspark


@pytest.fixture
def pair() -> Iterator[tuple[socket.socket, socket.socket]]:
    """``(server end, worker end)`` of a control socket."""
    server, worker = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    yield server, worker
    server.close()
    worker.close()


def _memfd(data: bytes) -> int:
    fd = os.memfd_create("test-udf", os.MFD_CLOEXEC)
    os.write(fd, data)
    return fd


def _send(sock: socket.socket, msg: dict[str, Any], data: bytes | None = None) -> None:
    raw = json.dumps(msg).encode()
    if data is None:
        sock.send(raw)
        return
    fd = _memfd(data)
    try:
        socket.send_fds(sock, [raw], [fd])
    finally:
        os.close(fd)


def _recv(sock: socket.socket) -> tuple[dict[str, Any], list[int]]:
    data, fds, _flags, _addr = socket.recv_fds(sock, 1 << 20, 4)
    return json.loads(data), fds


def _udf(func: Any, python_ver: str = PYTHON_VER) -> tuple[dict[str, Any], bytes]:
    command = pickle.dumps((func, LongType()))
    return {"t": "udf", "id": 7, "eval_type": ARROW_BATCHED, "python_ver": python_ver, "len": len(command)}, command


def _batch(values: list[int | None]) -> tuple[dict[str, Any], bytes]:
    batch = pa.RecordBatch.from_arrays([pa.array(values, pa.int64())], names=["a"])
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    data = sink.getvalue().to_pybytes()
    return {"t": "batch", "udf": 7, "len": len(data), "conf": {}}, data


def _result(sock: socket.socket) -> list[Any]:
    msg, fds = _recv(sock)
    assert msg["t"] == "result", msg
    (fd,) = fds
    try:
        data = os.pread(fd, msg["len"], 0)
    finally:
        os.close(fd)
    return pa.ipc.open_stream(data).read_all().column(0).to_pylist()


def test_main_greets_loads_runs_and_ends_at_eof(
    fake_pyspark: types.ModuleType, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_udf(_plus_one))
    _send(server, *_batch([1, None, 41]))
    server.shutdown(socket.SHUT_WR)
    pool_worker.main(worker)
    hello, _ = _recv(server)
    assert hello["t"] == "hello"
    assert hello["wire"] == pool_worker.WIRE
    assert hello["pyspark"] == "4.2.1"
    assert hello["python"].startswith(PYTHON_VER)
    assert _recv(server)[0] == {"t": "ready"}
    assert _result(server) == [2, None, 42]


def test_named_arguments_are_passed_by_keyword_for_that_batch_only(
    fake_pyspark: types.ModuleType, pair: tuple[socket.socket, socket.socket], monkeypatch: pytest.MonkeyPatch
) -> None:
    # In-process the conf is the native call's; a pool worker reads the one its batch brought.
    monkeypatch.setattr(_host, "_worker_conf", {})
    monkeypatch.setattr(_host, "runner_conf", lambda: _host._worker_conf)
    server, worker = pair
    _send(server, *_udf(_minus))
    for names in ('["a"]', '["c"]', None):
        header, data = _batch([5])
        _send(server, {**header, "conf": {} if names is None else {"krishiv.python.udf.arg_names": names}}, data)
    server.shutdown(socket.SHUT_WR)
    pool_worker._Worker(worker).serve()
    assert _recv(server)[0] == {"t": "ready"}
    assert _result(server) == [5]
    unknown, _ = _recv(server)
    assert unknown["kind"] == "python"
    assert "unexpected keyword argument 'c'" in unknown["message"]
    assert _result(server) == [5]


def test_with_names_splits_the_values_and_leaves_a_positional_call_alone() -> None:
    from krishiv._udf.worker import ARG_NAMES_CONF, RunnerConf, with_names

    def f(*args: Any, **kwargs: Any) -> Any:
        return args, list(kwargs.items())

    assert with_names(f, RunnerConf({})) is f
    named = with_names(f, RunnerConf({ARG_NAMES_CONF: '[null, "B", "a"]'}))
    assert named(1, 2, 3) == ((1,), [("B", 2), ("a", 3)])


def test_main_reports_a_missing_package_and_exits(
    monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    monkeypatch.setitem(sys.modules, "pyspark", None)
    with pytest.raises(SystemExit) as exit_info:
        pool_worker.main(worker)
    assert exit_info.value.code == 1
    msg, _ = _recv(server)
    assert msg["t"] == "error"
    assert msg["kind"] == "python"
    assert "pyspark" in msg["message"]


def test_python_errors_keep_the_worker(
    fake_pyspark: types.ModuleType, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    header, command = _udf(_plus_one, python_ver="3.9")
    _send(server, header, command)  # the client's Python differs: Spark's PYTHON_VERSION_MISMATCH
    _send(server, {**header, "len": 0}, b"")  # an empty command cannot be unpickled
    _send(server, *_udf(_plus_one))
    _send(server, {**_batch([1])[0], "udf": 99}, _batch([1])[1])  # an id never loaded
    _send(server, *_batch([5]))
    server.shutdown(socket.SHUT_WR)
    pool_worker._Worker(worker).serve()
    mismatch, _ = _recv(server)
    assert mismatch["kind"] == "python"
    assert "PYTHON_VERSION_MISMATCH" in mismatch["message"]
    empty, _ = _recv(server)
    assert empty["kind"] == "python"
    assert "Error" in empty["message"]
    assert _recv(server)[0] == {"t": "ready"}
    unknown, _ = _recv(server)
    assert unknown["kind"] == "python"
    assert "KeyError: 99" in unknown["message"]
    assert _result(server) == [6]


def test_a_huge_non_ascii_traceback_fits_one_message(
    fake_pyspark: types.ModuleType, pair: tuple[socket.socket, socket.socket]
) -> None:
    # 48 Ki characters, each escaped by JSON as six bytes: more than one SOCK_SEQPACKET message can hold.
    server, worker = pair
    _send(server, *_udf(_boom))
    _send(server, *_batch([1]))
    _send(server, *_batch([2]))
    server.shutdown(socket.SHUT_WR)
    pool_worker._Worker(worker).serve()
    assert _recv(server)[0] == {"t": "ready"}
    for _ in range(2):  # the worker answered the first error and served the next batch
        data, fds, _flags, _addr = socket.recv_fds(server, 1 << 20, 4)
        assert not fds
        assert len(data) <= pool_worker.MAX_MESSAGE
        msg = json.loads(data)
        assert msg["kind"] == "python"
        assert msg["message"].startswith("...\n")
        assert msg["message"].endswith("界" * 100)


def test_a_huge_error_message_is_cut_to_the_message_budget(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    for text in ("\x00" * (200 * 1024), "a" * (200 * 1024) + "end", "short"):
        pool_worker._error(worker, "protocol", text)
        data = server.recv(1 << 20)
        assert len(data) <= pool_worker.MAX_MESSAGE
        message = json.loads(data)["message"]
        assert text.endswith(message.removeprefix("...\n"))
        assert (message == text) == (text == "short")


@pytest.mark.parametrize(
    ("raw", "fds", "text"),
    [
        (b"{not json", 1, "unreadable message"),
        (json.dumps({"no": "kind"}).encode(), 1, "unreadable message"),
        (json.dumps({"t": "what"}).encode(), 1, "unexpected message 'what' with 1 descriptors"),
        (json.dumps({"t": "batch"}).encode(), 0, "unexpected message 'batch' with 0 descriptors"),
        (json.dumps({"t": "batch"}).encode(), 2, "unexpected message 'batch' with 2 descriptors"),
        (json.dumps({"t": "task"}).encode(), 1, "unexpected message 'task' with 1 descriptors"),
        (b"x" * (pool_worker.MAX_MESSAGE + 1), 0, "truncated"),
        (json.dumps({"t": "batch"}).encode(), 5, "truncated"),
    ],
)
def test_unreadable_messages_end_the_worker(
    pair: tuple[socket.socket, socket.socket], raw: bytes, fds: int, text: str
) -> None:
    server, worker = pair
    attached = [_memfd(b"") for _ in range(fds)]
    try:
        socket.send_fds(server, [raw], attached) if attached else server.send(raw)
    finally:
        for fd in attached:
            os.close(fd)
    _send(server, *_batch([1]))  # never read: the worker stops at the bad message
    pool_worker._Worker(worker).serve()
    msg, _ = _recv(server)
    assert msg["t"] == "error"
    assert msg["kind"] == "protocol"
    assert text in msg["message"]


def test_a_failed_result_write_closes_its_memfd(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    _server, worker = pair
    w = pool_worker._Worker(worker)
    header, command = _udf(_plus_one)
    fd = _memfd(command)
    try:
        w.load_udf(header, fd)
    finally:
        os.close(fd)
    closed: list[int] = []
    real_close = os.close

    def failing_write(_fd: int, _data: Any) -> int:
        raise OSError(28, "No space left on device")

    def recording_close(fd: int) -> None:
        closed.append(fd)
        real_close(fd)

    header, data = _batch([1])
    fd = _memfd(data)
    try:
        monkeypatch.setattr(pool_worker.os, "write", failing_write)
        monkeypatch.setattr(pool_worker.os, "close", recording_close)
        with pytest.raises(OSError, match="No space"):
            w.run_batch(header, fd)
    finally:
        monkeypatch.undo()
        os.close(fd)
    assert len(closed) == 1


def _load_as_worker(monkeypatch: pytest.MonkeyPatch, module: types.ModuleType, name: str) -> types.ModuleType:
    """A fresh copy of ``module`` imported as a pool worker imports it (under the stub ``krishiv`` package)."""
    stub = types.ModuleType("krishiv")
    stub._UDF_WORKER = True  # ty: ignore[unresolved-attribute]
    monkeypatch.setitem(sys.modules, "krishiv", stub)
    path = module.__file__
    assert path is not None
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    copy = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(copy)
    return copy


def test_the_worker_host_takes_its_names_from_pyspark(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    host = _load_as_worker(monkeypatch, _host, "_worker_host")
    assert host.IN_WORKER
    assert issubclass(host.PySparkRuntimeError, kerrors.PySparkRuntimeError)
    # A traceback names the client's class, not this package's subclass.
    assert host.PySparkRuntimeError.__module__ == kerrors.PySparkRuntimeError.__module__
    assert host.PySparkRuntimeError.__qualname__ == "PySparkRuntimeError"
    assert host.PySparkImportError("pandas is missing").args
    err = host.not_implemented("relation UDFs")
    assert isinstance(err, kerrors.PySparkNotImplementedError)
    assert err.getCondition() == "NOT_IMPLEMENTED"
    assert err.getMessageParameters() == {"feature": "relation UDFs"}
    host.set_runner_conf({"spark.sql.session.timeZone": "UTC"})
    assert host.runner_conf() == {"spark.sql.session.timeZone": "UTC"}
    # The worker's types are pyspark's own (here: those the in-process module has under the same names).
    monkeypatch.setitem(sys.modules, "krishiv._udf._host", host)
    pyspark_globals = types.ModuleType("pyspark._globals")
    pyspark_globals._NoValue = udf_types._NoValue  # ty: ignore[unresolved-attribute]
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_types = types.ModuleType("pyspark.sql.types")
    pyspark_types.__getattr__ = lambda name: getattr(udf_types, name)  # ty: ignore[invalid-assignment]
    for name, mod in (
        ("pyspark._globals", pyspark_globals),
        ("pyspark.sql", pyspark_sql),
        ("pyspark.sql.types", pyspark_types),
    ):
        monkeypatch.setitem(sys.modules, name, mod)
    worker_types = _load_as_worker(monkeypatch, udf_types, "_worker_types")
    assert worker_types.LongType is udf_types.LongType
    assert worker_types.TimeType is udf_types.TimeType
    assert worker_types._NoValue is udf_types._NoValue


class _Errors35:
    """``pyspark.errors`` as PySpark 3.5 has it: ``error_class``/``message_parameters``, a closed table of
    error classes and no ``PySparkImportError``."""

    class PySparkException(Exception):
        def __init__(
            self,
            message: str | None = None,
            error_class: str | None = None,
            message_parameters: dict[str, str] | None = None,
        ) -> None:
            if error_class is not None:
                assert error_class == "NOT_IMPLEMENTED", "unknown error class"
                message = f"{message_parameters['feature']} is not implemented."  # ty: ignore[not-subscriptable]
            super().__init__(message)
            self.error_class = error_class


def test_a_pyspark_3_5_worker_raises_its_own_error_classes(monkeypatch: pytest.MonkeyPatch) -> None:
    base = _Errors35.PySparkException
    errors = types.ModuleType("pyspark.errors")
    errors.PySparkException = base  # ty: ignore[unresolved-attribute]
    for name in ("PySparkNotImplementedError", "PySparkRuntimeError", "PySparkTypeError", "PySparkValueError"):
        setattr(errors, name, type(name, (base,), {}))
    errors.UnsupportedOperationException = type("UnsupportedOperationException", (base,), {})  # ty: ignore[unresolved-attribute]
    pyspark = types.ModuleType("pyspark")
    pyspark.errors = errors  # ty: ignore[unresolved-attribute]
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.errors", errors)
    host = _load_as_worker(monkeypatch, _host, "_worker_host_35")

    known = host.not_implemented("x")
    assert (str(known), known.error_class) == ("x is not implemented.", "NOT_IMPLEMENTED")
    unknown = host.PySparkRuntimeError(errorClass="RESULT_ROWS_MISMATCH", messageParameters={"n": "1"})
    assert isinstance(unknown, errors.PySparkRuntimeError)
    assert str(unknown) == "[RESULT_ROWS_MISMATCH] {'n': '1'}"
    assert str(host.PySparkValueError("plain")) == "plain"
    missing = host.PySparkImportError("pandas is missing")
    assert isinstance(missing, ImportError)
    assert isinstance(missing, base)


@pytest.mark.parametrize(
    "absent",
    [
        # PySpark 4.0
        {"Geography", "GeographyType", "Geometry", "GeometryType", "TimeType"},
        # PySpark 3.5
        set(udf_types._NEWER_TYPES),
    ],
)
def test_an_older_pyspark_worker_imports_its_types(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch, absent: set[str]
) -> None:
    def lookup(name: str) -> Any:
        if name in absent:
            raise AttributeError(name)
        return getattr(udf_types, name)

    pyspark_globals = types.ModuleType("pyspark._globals")
    pyspark_globals._NoValue = udf_types._NoValue  # ty: ignore[unresolved-attribute]
    pyspark_types = types.ModuleType("pyspark.sql.types")
    pyspark_types.__getattr__ = lookup  # ty: ignore[invalid-assignment]
    pyspark_sql = types.ModuleType("pyspark.sql")
    pyspark_sql.types = pyspark_types  # ty: ignore[unresolved-attribute]
    for name, mod in (
        ("pyspark._globals", pyspark_globals),
        ("pyspark.sql", pyspark_sql),
        ("pyspark.sql.types", pyspark_types),
    ):
        monkeypatch.setitem(sys.modules, name, mod)
    host = _load_as_worker(monkeypatch, _host, "_worker_host_old")
    monkeypatch.setitem(sys.modules, "krishiv._udf._host", host)
    worker_types = _load_as_worker(monkeypatch, udf_types, "_worker_types_old")

    for name in udf_types._NEWER_TYPES:
        present = getattr(worker_types, name)
        assert (present is getattr(udf_types, name)) == (name not in absent), name
    assert worker_types.TimeType(3).simpleString() == "time(3)"
    if "VariantVal" in absent:
        with pytest.raises(NotImplementedError, match="variant values"):
            worker_types.VariantVal(b"", b"")


def test_the_in_process_host_keeps_a_set_conf_for_workers_only() -> None:
    assert not _host.IN_WORKER
    _host.set_runner_conf({"a": "b"})
    try:
        assert "a" not in _host.runner_conf()  # in-process, the conf is the native call's
    finally:
        _host.set_runner_conf({})


def test_in_process_stand_ins() -> None:
    assert repr(udf_types._NoValue) == "<no value>"
    assert udf_types.TimeType(3).simpleString() == "time(3)"
    assert udf_types.TimeType().precision == 6
    udt = udf_types.UserDefinedType()
    for call in (udt.sqlType, lambda: udt.serialize(1), lambda: udt.deserialize(1)):
        with pytest.raises(NotImplementedError):
            call()
    geometry = udf_types.GeometryType(4326)
    assert geometry.srid == 4326
    assert udf_types.GeographyType("ANY").srid == "ANY"
    with pytest.raises(NotImplementedError):
        geometry.toInternal(b"")
    for cls in (udf_types.Geometry, udf_types.Geography):
        with pytest.raises(NotImplementedError, match="spatial values"):
            cls.fromWKB(b"", 0)


def test_an_unknown_eval_type_is_not_implemented() -> None:
    from krishiv._udf.worker import make_wrapper

    with pytest.raises(kerrors.PySparkNotImplementedError) as err:
        make_wrapper(_plus_one, 999, LongType())
    assert err.value.getMessageParameters() == {"feature": "Python UDFs of eval type 999"}


# --- relation tasks (design ``P3-T085-embedded-python-udf-kinds.md`` §3.2) ---
MAP_ARROW = 207
GROUPED_AGG_PANDAS = 202
GROUPED_MAP_PANDAS = 201
V = StructType([StructField("v", LongType())])


def _double(batches: Any) -> Any:
    for b in batches:
        yield pa.record_batch([pa.compute.multiply(b.column(0), 2)], names=["v"])


def _first_batch_only(batches: Any) -> Any:
    yield next(batches)


def _explode(batches: Any) -> Any:
    raise ValueError("kaboom")


def _total(values: Any) -> int:
    return int(values.sum())


def _identity_group(df: Any) -> Any:
    return df


@pytest.fixture
def relation_conf(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_host, "runner_conf", lambda: {"spark.sql.session.timeZone": "UTC"})


def _relation_udf(func: Any, eval_type: int) -> tuple[dict[str, Any], bytes]:
    command = pickle.dumps((func, V if eval_type != GROUPED_AGG_PANDAS else LongType()))
    return {"t": "udf", "id": 7, "eval_type": eval_type, "python_ver": PYTHON_VER, "len": len(command)}, command


def _task(key_count: int = 0, arity: int = 0, max_rows: int = 0, udf: int = 7) -> dict[str, Any]:
    return {"t": "task", "udf": udf, "key_count": key_count, "arity": arity, "max_rows": max_rows, "conf": {}}


def _frame(sock: socket.socket, values: list[int | None], side: int = 0) -> None:
    header, data = _batch(values)
    _send(sock, {"t": "frame", "side": side, "len": header["len"]}, data)


def _taken(sock: socket.socket) -> None:
    """The server's answer to a result: its rows were taken."""
    _send(sock, {"t": "next"})


def _collect(sock: socket.socket) -> list[tuple[dict[str, Any], list[Any]]]:
    """Every message the worker sent, up to EOF, with the rows of each ``result``."""
    sock.setblocking(False)
    out: list[tuple[dict[str, Any], list[Any]]] = []
    while True:
        try:
            data, fds, _flags, _addr = socket.recv_fds(sock, 1 << 20, 4)
        except BlockingIOError:
            return out
        if not data:
            return out
        msg = json.loads(data)
        rows: list[Any] = []
        for fd in fds:
            try:
                data = os.pread(fd, msg["len"], 0)
                # An `analyzed` answer's memfd holds JSON; every other one an Arrow stream.
                rows = (
                    json.loads(data)
                    if msg["t"] == "analyzed"
                    else pa.ipc.open_stream(data).read_all().column(0).to_pylist()
                )
            finally:
                os.close(fd)
        out.append((msg, rows))


def _serve(worker: socket.socket, server: socket.socket) -> list[tuple[dict[str, Any], list[Any]]]:
    server.shutdown(socket.SHUT_WR)
    pool_worker._Worker(worker).serve()
    return _collect(server)


def test_a_map_task_streams_its_results_as_frames_arrive(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_double, MAP_ARROW))
    _send(server, _task())
    _frame(server, [1, 2])
    _taken(server)
    _frame(server, [3])
    _taken(server)
    _send(server, {"t": "end"})
    sent = _serve(worker, server)
    kinds = [m["t"] for m, _ in sent]
    assert kinds == ["ready", "want", "result", "want", "result", "want", "done"]
    assert [rows for m, rows in sent if m["t"] == "result"] == [[2, 4], [6]]


def test_a_task_whose_udf_stops_reading_is_done_before_the_end(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_first_batch_only, MAP_ARROW))
    _send(server, _task())
    _frame(server, [1, 2])
    _taken(server)
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "want", "result", "done"]
    assert sent[2][1] == [1, 2]


def test_an_aggregate_task_sends_a_group_value_per_want(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_total, GROUPED_AGG_PANDAS))
    _send(server, _task(arity=1))
    _frame(server, [1, 2])
    _send(server, {"t": "end_group"})
    _taken(server)
    _frame(server, [10])
    _send(server, {"t": "end_group"})
    _taken(server)
    _send(server, {"t": "end"})
    sent = _serve(worker, server)
    assert [rows for m, rows in sent if m["t"] == "result"] == [[3], [10]]
    assert sent[-1][0] == {"t": "done"}


def test_an_aggregate_task_with_a_row_cap_sends_each_value_at_once(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_total, GROUPED_AGG_PANDAS))
    _send(server, _task(arity=1, max_rows=1))
    _frame(server, [4])
    _send(server, {"t": "end_group"})
    _taken(server)
    _send(server, {"t": "end"})
    kinds = [m["t"] for m, _ in _serve(worker, server)]
    # the cap flushes the value as soon as the runner yields it, before the next want
    assert kinds == ["ready", "want", "want", "result", "want", "done"]


def test_results_wait_to_be_sent_together_up_to_the_row_cap(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    results = pool_worker._Results(worker, 0, join=True)
    assert results.max_rows == pool_worker.DEFAULT_MAX_ROWS
    results.flush()  # nothing pending: nothing sent
    results.add(pa.record_batch([pa.array([1])], names=["_0"]))
    results.add(pa.record_batch([pa.array([2, 3])], names=["_0"]))
    server.setblocking(False)
    with pytest.raises(BlockingIOError):
        server.recv(1)
    results.flush()
    assert [rows for _m, rows in _collect(server)] == [[1, 2, 3]]
    assert (results.pending, results.rows, results.bytes) == ([], 0, 0)


def test_joined_results_stay_within_the_rows_and_the_bytes(
    monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    def longs(*values: int) -> Any:
        return pa.record_batch([pa.array(values, pa.int64())], names=["_0"])

    server, worker = pair
    for _ in range(8):
        _taken(server)
    with (rows := pool_worker._Results(worker, 3, join=True)).task():
        for batch in (longs(1, 2), longs(3, 4), longs(5), longs(6, 7, 8, 9)):
            rows.add(batch)
    # A batch that does not fit starts the next result; one over the cap goes alone.
    assert [r for _m, r in _collect(server)] == [[1, 2], [3, 4, 5], [6, 7, 8, 9]]

    monkeypatch.setattr(pool_worker, "MAX_JOINED_BYTES", 2 * pool_worker._stream(longs(1)).size)
    with (sized := pool_worker._Results(worker, 0, join=True)).task():
        for i in range(5):
            sized.add(longs(i))
    assert [r for _m, r in _collect(server)] == [[0, 1], [2, 3], [4]]


def test_a_joined_result_keeps_the_values_of_a_buffer_written_again(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    server, worker = pair
    data = bytearray(8)
    results = pool_worker._Results(worker, 0, join=True)
    for i in range(3):
        data[0] = i
        column = pa.Array.from_buffers(pa.int64(), 1, [None, pa.py_buffer(data)])
        results.add(pa.record_batch([column], names=["_0"]))
    data[0] = 9
    results.flush()
    assert [rows for _m, rows in _collect(server)] == [[0, 1, 2]]


def test_batches_that_wait_keep_only_their_own_rows_and_are_limited(
    monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    results = pool_worker._Results(worker, 0, join=True)
    before = pa.total_allocated_bytes()
    for _ in range(20):
        results.add(pa.record_batch([pa.array([7] * (1 << 16), pa.int64())], names=["_0"]).slice(5, 1))
    assert results.rows == 20
    assert pa.total_allocated_bytes() - before < 1 << 18  # one whole batch is 512 KiB
    results.flush()
    _taken(server)

    # Batches without rows are sent too, once enough of them wait.
    monkeypatch.setattr(pool_worker, "MAX_JOINED_BATCHES", 4)
    for _ in range(6):
        results.add(pa.record_batch([pa.array([], pa.int64())], names=["_0"]))
    assert len(results.pending) == 2
    assert [rows for _m, rows in _collect(server)] == [[7] * 20, []]


def test_a_result_is_sent_only_after_the_one_before_was_taken(
    pair: tuple[socket.socket, socket.socket],
) -> None:
    server, worker = pair
    results = pool_worker._Results(worker, 0, join=False)
    batch = pa.record_batch([pa.array([1])], names=["_0"])
    results.add(batch)  # does not wait
    assert results.unanswered
    worker.settimeout(0.05)
    with pytest.raises(TimeoutError):
        results.add(batch)
    assert len(_collect(server)) == 1

    _send(server, {"t": "end"})  # not the answer to a result
    results.unanswered = True
    with pytest.raises(pool_worker._ProtocolError, match="unexpected message 'end' inside a task"):
        results.settle()


def _many_small_batches(batches: Any) -> Any:
    for batch in batches:
        for i in range(batch.num_rows):
            yield batch.slice(i, 1)


def test_a_map_task_with_many_small_batches_keeps_one_result_in_flight(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    import threading

    server, worker = pair
    _send(server, *_relation_udf(_many_small_batches, MAP_ARROW))
    _send(server, _task())
    thread = threading.Thread(target=lambda: pool_worker._Worker(worker).serve(), daemon=True)
    thread.start()
    values: list[int] = []
    wants = 0
    while True:
        msg, fds = _recv(server)
        if msg["t"] == "want":
            wants += 1
            _frame(server, list(range(600))) if wants == 1 else _send(server, {"t": "end"})
        elif msg["t"] == "result":
            # Nothing else comes until the result is answered.
            server.settimeout(0.02 if len(values) % 200 == 0 else 0)
            with pytest.raises((BlockingIOError, TimeoutError)):
                server.recv(1, socket.MSG_PEEK)
            server.settimeout(30)
            with os.fdopen(fds[0], "rb") as file:
                file.seek(0)
                values += pa.ipc.open_stream(file.read()).read_all().column(0).to_pylist()
            _taken(server)
        elif msg["t"] == "done":
            break
        else:
            assert msg["t"] == "ready"
    assert values == list(range(600))
    server.shutdown(socket.SHUT_WR)
    thread.join(30)
    assert not thread.is_alive()


def _result_then_error(batches: Any) -> Any:
    yield next(iter(batches))
    raise ValueError("kaboom")


def test_an_error_after_a_result_reads_its_answer_first(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_result_then_error, MAP_ARROW))
    for _ in range(2):  # the worker is in step for the second task
        _send(server, _task())
        _frame(server, [1])
        _taken(server)
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", *["want", "result", "error"] * 2]
    assert all(m["kind"] == "python" for m, _ in sent if m["t"] == "error")


def test_a_descriptor_is_sent_again_while_the_user_has_too_many_in_flight(
    monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    real = socket.send_fds
    refusals = [errno.ETOOMANYREFS] * 3

    def send_fds(*args: Any) -> int:
        if refusals:
            raise OSError(refusals.pop(), "refused")
        return real(*args)

    monkeypatch.setattr(socket, "send_fds", send_fds)
    results = pool_worker._Results(worker, 0, join=False)
    results.add(pa.record_batch([pa.array([1])], names=["_0"]))
    assert [rows for _m, rows in _collect(server)] == [[1]]

    fd = _memfd(b"x")
    try:
        refusals = [errno.EPIPE]
        with pytest.raises(OSError, match="refused"):  # another error is not tried again
            pool_worker._send(worker, {"t": "result"}, [fd])
        refusals = [errno.ETOOMANYREFS] * 2
        monkeypatch.setattr(pool_worker, "IN_FLIGHT_WAIT", 0.0)
        with pytest.raises(OSError, match="refused"):  # nor one that lasts
            pool_worker._send(worker, {"t": "result"}, [fd])
    finally:
        os.close(fd)


def test_a_udf_error_in_a_task_keeps_the_worker(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_explode, MAP_ARROW))
    _send(server, _task())
    _send(server, _task(udf=99))  # an id never loaded
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error", "error"]
    assert sent[1][0]["kind"] == "python"
    assert "ValueError: kaboom" in sent[1][0]["message"]
    assert "KeyError: 99" in sent[2][0]["message"]


def test_a_task_for_a_scalar_udf_and_a_batch_for_a_relation_are_refused(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_udf(_plus_one))
    _send(server, _task())
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error"]
    assert sent[1][0]["kind"] == "protocol"
    assert "a task for a scalar UDF" in sent[1][0]["message"]

    server2, worker2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    try:
        _send(server2, *_relation_udf(_double, MAP_ARROW))
        _send(server2, *_batch([1]))
        sent = _serve(worker2, server2)
    finally:
        server2.close()
        worker2.close()
    assert [m["t"] for m, _ in sent] == ["ready", "error"]
    assert sent[1][0]["kind"] == "python"
    assert "a batch for a relation UDF" in sent[1][0]["message"]


def test_a_frame_error_ends_the_worker_as_a_protocol_error(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_identity_group, GROUPED_MAP_PANDAS))
    _send(server, _task(key_count=1))
    _send(server, {"t": "end_group"})  # a group must start with a batch
    _send(server, *_udf(_plus_one))  # never read
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "want", "error"]
    assert sent[2][0]["kind"] == "protocol"
    assert "a group starts with 'end_group'" in sent[2][0]["message"]


@pytest.mark.parametrize(
    ("replies", "text"),
    [
        ([b"{not json"], "unreadable frame"),
        ([json.dumps({"no": "kind"}).encode()], "unreadable frame"),
        ([json.dumps({"t": "frame", "side": 0, "len": 1}).encode()], "unexpected frame 'frame' with 0 descriptors"),
        ([json.dumps({"t": "nonsense"}).encode()], "unexpected frame 'nonsense' with 0 descriptors"),
        ([b""], "the server closed the socket inside a task"),
        ([b"x" * (pool_worker.MAX_MESSAGE + 1)], "truncated"),
    ],
)
def test_frames_the_worker_cannot_read_are_protocol_errors(
    pair: tuple[socket.socket, socket.socket], replies: list[bytes], text: str
) -> None:
    server, worker = pair
    results = pool_worker._Results(worker, 0, join=False)
    frames = pool_worker._Frames(worker, results)
    if replies == [b""]:
        server.shutdown(socket.SHUT_WR)
    else:
        server.send(replies[0])
    with pytest.raises(pool_worker._ProtocolError, match=text):
        frames.next()
    assert json.loads(server.recv(100)) == {"t": "want"}


def test_a_frame_is_read_once_and_nothing_follows_the_end(pair: tuple[socket.socket, socket.socket]) -> None:
    server, worker = pair
    frames = pool_worker._Frames(worker, pool_worker._Results(worker, 0, join=False))
    _frame(server, [5], side=1)
    _send(server, {"t": "end_group"})
    _send(server, {"t": "end"})
    kind, side, batch = frames.next()
    assert (kind, side, batch.column(0).to_pylist()) == ("batch", 1, [5])
    assert frames.next() == ("end_group",)
    assert frames.next() == ("end",)
    with pytest.raises(pool_worker._ProtocolError, match="asked for after the end"):
        frames.next()


# --- window aggregates, scalar iterators and artifact paths (PR-26c-3) ---
WINDOW_AGG_PANDAS = 203
SCALAR_PANDAS_ITER = 204


def _plus_one_each(series: Any) -> Any:
    for s in series:
        yield s + 1


def test_a_grouped_aggregate_udf_runs_as_the_window_kind_its_task_names(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    monkeypatch.setattr(
        _host, "runner_conf", lambda: {"spark.sql.session.timeZone": "UTC", "window_bound_types": "unbounded"}
    )
    server, worker = pair
    _send(server, *_relation_udf(_total, GROUPED_AGG_PANDAS))
    for _ in range(2):  # the second task reuses the window runner
        _send(server, {**_task(arity=1), "eval_type": WINDOW_AGG_PANDAS})
        _frame(server, [1, 2])
        _send(server, {"t": "end_group"})
        _taken(server)
        _send(server, {"t": "end"})
    sent = _serve(worker, server)
    # One value per row of the partition, sent together.
    assert [rows for m, rows in sent if m["t"] == "result"] == [[3, 3], [3, 3]]
    assert [m["t"] for m, _ in sent].count("done") == 2


def test_a_task_of_another_kind_than_the_udf_s_window_kind_is_a_protocol_error(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_total, GROUPED_AGG_PANDAS))
    _send(server, {**_task(arity=1), "eval_type": SCALAR_PANDAS_ITER})
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error"]
    assert sent[1][0]["kind"] == "protocol"
    assert "a task of eval type 204 for a UDF of eval type 202" in sent[1][0]["message"]


def test_a_scalar_iterator_task_yields_a_value_per_row(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    command = pickle.dumps((_plus_one_each, LongType()))
    udf = {"t": "udf", "id": 7, "eval_type": SCALAR_PANDAS_ITER, "python_ver": PYTHON_VER, "len": len(command)}
    _send(server, udf, command)
    _send(server, _task(arity=1))
    _frame(server, [1, 2])
    _taken(server)
    _frame(server, [3])
    _taken(server)
    _send(server, {"t": "end"})
    sent = _serve(worker, server)
    assert [rows for m, rows in sent if m["t"] == "result"] == [[2, 3], [4]]
    assert sent[-1][0] == {"t": "done"}


def test_artifact_paths_go_on_sys_path_once_after_the_first_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "path", ["/worker", "/stdlib"])
    pool_worker._add_paths(["/a/py.zip", "/a/archives/x"])
    assert sys.path == ["/worker", "/a/archives/x", "/a/py.zip", "/stdlib"]
    pool_worker._add_paths(["/a/py.zip"])
    assert sys.path == ["/worker", "/a/archives/x", "/a/py.zip", "/stdlib"]


def test_main_adds_the_artifact_paths_before_it_greets(
    fake_pyspark: types.ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    pair: tuple[socket.socket, socket.socket],
    tmp_path: Any,
) -> None:
    (tmp_path / "krishiv_test_artifact_mod.py").write_text("VALUE = 41\n")
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.delitem(sys.modules, "krishiv_test_artifact_mod", raising=False)
    server, worker = pair
    server.shutdown(socket.SHUT_WR)
    pool_worker.main(worker, paths=[str(tmp_path)])
    assert sys.path[1] == str(tmp_path)
    import krishiv_test_artifact_mod  # ty: ignore[unresolved-import]  # the artifact written above

    assert krishiv_test_artifact_mod.VALUE == 41
    assert _recv(server)[0]["t"] == "hello"


# --- UDTFs (eval types 300-302, P3-T014 PR-26c-3 part B) ---
TABLE_UDF = 300
AB = StructType([StructField("a", LongType()), StructField("b", LongType())])


class _Pairs:
    """A UDTF: ``(x, 10 * x)`` per row, then the row count."""

    def __init__(self) -> None:
        self.n = 0

    def eval(self, x: int) -> Iterator[tuple[int, int]]:
        self.n += 1
        yield x, x * 10

    def terminate(self) -> Iterator[tuple[int, int]]:
        yield -1, self.n


class _WithAnalyze:
    @staticmethod
    def analyze(x: Any) -> Any:
        return "not an AnalyzeResult"

    def eval(self, x: int) -> Iterator[tuple[int, int]]:
        yield x, x


def _udtf(handler: Any, eval_type: int = TABLE_UDF) -> tuple[dict[str, Any], bytes]:
    command = pickle.dumps(handler)
    return {"t": "udf", "id": 9, "eval_type": eval_type, "python_ver": PYTHON_VER, "len": len(command)}, command


def _udtf_task(eval_type: int = TABLE_UDF, udtf: Any = None) -> tuple[dict[str, Any], bytes]:
    """A UDTF's ``task`` and the memfd bytes of its call (``udtf_len``)."""
    task = _task(udf=9)
    task["eval_type"] = eval_type
    call = (
        {"name": "pairs", "return_type": AB.json(), "args": [[0, None]], "partition_child_indexes": []}
        if udtf is None
        else udtf
    )
    data = json.dumps(call).encode()
    task["udtf_len"] = len(data)
    return task, data


def _analyze(
    udf: int, args: list[dict[str, Any]], values: Any = None, name: str = "w", limit: int = 0
) -> tuple[dict[str, Any], bytes]:
    """An ``analyze`` and its memfd bytes: ``values`` (a one-row batch) with the call in its metadata."""
    batch = values if values is not None else pa.RecordBatch.from_struct_array(pa.array([{}], pa.struct([])))
    meta = {b"krishiv.udtf.analyze": json.dumps({"name": name, "args": args}).encode()}
    batch = batch.replace_schema_metadata(meta)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    data = sink.getvalue().to_pybytes()
    return {"t": "analyze", "udf": udf, "len": len(data), "max": limit}, data


def _result_rows(sock_messages: list[tuple[dict[str, Any], list[Any]]]) -> list[Any]:
    return [rows for m, rows in sock_messages if m["t"] == "result"]


def test_a_udtf_task_runs_eval_per_row_and_terminate(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_udtf(_Pairs))
    _send(server, *_udtf_task())
    _frame(server, [1, 2])
    _taken(server)
    _send(server, {"t": "end"})
    _taken(server)
    sent = _serve(worker, server)
    assert sent[0][0]["t"] == "ready"
    assert sent[-1][0]["t"] == "done"
    # `_collect` reads each result's first column. The rows of a frame travel together.
    assert _result_rows(sent) == [[1, 2], [-1]]


@pytest.mark.parametrize("old_pyarrow", [False, True])
def test_the_rows_of_many_input_rows_travel_in_few_results(
    monkeypatch: pytest.MonkeyPatch,
    fake_pyspark: types.ModuleType,
    relation_conf: None,
    pair: tuple[socket.socket, socket.socket],
    old_pyarrow: bool,
) -> None:
    if old_pyarrow:  # before 19
        monkeypatch.delattr(pa, "concat_batches", raising=False)
    server, worker = pair
    _send(server, *_udtf(_Pairs))
    task, data = _udtf_task()
    _send(server, {**task, "max_rows": 1000}, data)
    _frame(server, list(range(2500)))
    for _ in range(3):
        _taken(server)
    _send(server, {"t": "end"})
    _taken(server)
    results = _result_rows(_serve(worker, server))
    assert [len(rows) for rows in results] == [1000, 1000, 500, 1]
    assert [v for rows in results for v in rows] == [*range(2500), -1]


def test_a_udtf_task_of_another_kind_or_without_its_call_is_a_protocol_error(
    fake_pyspark: types.ModuleType, relation_conf: None
) -> None:
    bare = {**_task(udf=9), "eval_type": TABLE_UDF}
    for task in (
        _udtf_task(eval_type=301),
        (bare, None),
        _udtf_task(udtf=[1]),
        ({**bare, "udtf_len": 3}, b"{x}"),
    ):
        server, worker = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        try:
            _send(server, *_udtf(_Pairs))
            _send(server, *task)
            sent = _serve(worker, server)
        finally:
            server.close()
            worker.close()
        assert [m["t"] for m, _ in sent] == ["ready", "error"]
        assert sent[1][0]["kind"] == "protocol"


def test_analyze_answers_or_reports_the_python_error(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    from krishiv._udf import udtf

    class Result:
        def __init__(self, **fields: Any) -> None:
            self.__dict__.update(fields)

    server, worker = pair
    _send(server, *_udtf(_WithAnalyze))
    # `analyze` returned a string: a Python error, and the worker stays.
    monkeypatch.setattr(udtf, "_analyze_api", lambda: (Result, Result, Result, Result, Result))
    _send(server, *_analyze(9, [{"type": '"long"', "is_table": False}]))
    _send(server, *_udf(_plus_one))
    _send(server, *_analyze(7, []))
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error", "ready", "error"]
    assert sent[1][0]["kind"] == "python"
    assert "expects a result of type" in sent[1][0]["message"]
    assert sent[3][0]["kind"] == "protocol"


def test_analyze_sends_the_result(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    from krishiv._udf import udtf

    monkeypatch.setattr(
        udtf, "analyze_udtf", lambda handler, name, args, values: {"schema": name, "args": len(args), "x": "y" * 64}
    )
    server, worker = pair
    _send(server, *_udtf(_WithAnalyze))
    _send(server, *_analyze(9, [{}, {}]))
    # Over the server's limit: a Python error (the server's analyze class), and the worker stays.
    _send(server, *_analyze(9, [{}, {}], limit=32))
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "analyzed", "error"]
    assert sent[1][1] == {"schema": "w", "args": 2, "x": "y" * 64}
    assert sent[2][0]["kind"] == "python"
    assert "over the limit of 32 bytes" in sent[2][0]["message"]


def test_analyze_reports_every_exception_and_an_unpicklable_udtf(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch, pair: tuple[socket.socket, socket.socket]
) -> None:
    from krishiv._udf import udtf

    def exits(handler: Any, name: str, args: Any, values: Any) -> Any:
        raise SystemExit(3)

    monkeypatch.setattr(udtf, "analyze_udtf", exits)
    server, worker = pair
    _send(server, *_udtf(_WithAnalyze))
    _send(server, *_analyze(9, []))
    # A command that does not unpickle is ready, and fails its analyze (and its tasks) as a Python error.
    _send(server, {"t": "udf", "id": 8, "eval_type": TABLE_UDF, "python_ver": PYTHON_VER, "len": 3}, b"bad")
    _send(server, *_analyze(8, []))
    task, data = _udtf_task()
    _send(server, {**task, "udf": 8}, data)
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error", "ready", "error", "error"]
    assert "SystemExit: 3" in sent[1][0]["message"]
    assert [sent[i][0]["kind"] for i in (3, 4)] == ["python", "python"]


def test_an_unreadable_analyze_call_is_a_protocol_error(
    fake_pyspark: types.ModuleType, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_udtf(_WithAnalyze))
    header, data = _batch([1])
    _send(server, {"t": "analyze", "udf": 9, "len": header["len"]}, data)
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error"]
    assert sent[1][0]["kind"] == "protocol"
    assert "an unreadable analyze call" in sent[1][0]["message"]


def test_a_batch_for_a_udtf_is_refused(
    fake_pyspark: types.ModuleType, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_udtf(_Pairs))
    header, data = _batch([1])
    _send(server, {**header, "udf": 9}, data)
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error"]
    assert "a batch for a relation UDF" in sent[1][0]["message"]


def test_a_udtf_call_for_another_kind_is_a_protocol_error(
    fake_pyspark: types.ModuleType, relation_conf: None, pair: tuple[socket.socket, socket.socket]
) -> None:
    server, worker = pair
    _send(server, *_relation_udf(_double, MAP_ARROW))
    task, data = _udtf_task()
    _send(server, {**task, "udf": 7, "eval_type": MAP_ARROW}, data)
    sent = _serve(worker, server)
    assert [m["t"] for m, _ in sent] == ["ready", "error"]
    assert "not a table function" in sent[1][0]["message"]


def test_an_analyze_result_is_cloudpickled_in_a_worker(
    fake_pyspark: types.ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    from krishiv._udf import udtf

    monkeypatch.setattr(udtf, "IN_WORKER", True)
    assert pickle.loads(udtf._dumps({"a": 1})) == {"a": 1}
