# SPDX-License-Identifier: Apache-2.0
"""The stateful tasks of the pool worker (``krishiv/_udf/stateful.py``) over a socket pair, with PySpark's own
functions and state client. The server's side is played here; its Rust side is ``krishiv-udf-pool``'s.

A worker takes its types and errors from ``pyspark`` (``krishiv/_udf/_host.py``), so these tests run against a second
copy of ``krishiv._udf``, imported under the stub ``krishiv`` package that the server gives its workers."""

from __future__ import annotations

import importlib
import json
import os
import socket
import struct
import sys
import threading
import types
from collections.abc import Iterator
from typing import Any

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("pandas")
pytest.importorskip("pyspark.sql.streaming.state")

from pyspark import cloudpickle  # noqa: E402  # ty: ignore[unresolved-import]
from pyspark.serializers import CPickleSerializer  # noqa: E402  # ty: ignore[unresolved-import]
from pyspark.sql import Row  # noqa: E402  # ty: ignore[unresolved-import]
from pyspark.sql.types import StructType  # noqa: E402  # ty: ignore[unresolved-import]

import krishiv  # noqa: E402


def _swap_krishiv(modules: dict[str, types.ModuleType]) -> dict[str, types.ModuleType]:
    """Makes ``modules`` the imported ``krishiv`` modules; returns those that were."""
    before = {name: mod for name, mod in sys.modules.items() if name.partition(".")[0] == "krishiv"}
    for name in before:
        del sys.modules[name]
    sys.modules.update(modules)
    return before


_stub = types.ModuleType("krishiv")
_stub.__path__ = list(krishiv.__path__)
_stub._UDF_WORKER = True  # ty: ignore[unresolved-attribute]
_in_process = _swap_krishiv({"krishiv": _stub})
try:
    _Worker: Any = importlib.import_module("krishiv._udf.pool_worker")._Worker
    Stateful: Any = importlib.import_module("krishiv._udf.stateful").Stateful
finally:
    _worker_modules = _swap_krishiv(_in_process)


@pytest.fixture(autouse=True)
def _as_a_worker() -> Iterator[None]:
    """The imports a test, or the code it runs, makes of ``krishiv`` find the worker's copy."""
    in_process = _swap_krishiv(_worker_modules)
    try:
        yield
    finally:
        _worker_modules.update(_swap_krishiv(in_process))


messages: Any = None
StatefulProcessor: Any = object
TransformWithStateInPandasUdfUtils: Any = None
try:  # A Connect client has transformWithState from 4.1 on; applyInPandasWithState is older.
    from pyspark.sql.streaming.proto import StateMessage_pb2 as messages  # ty: ignore[unresolved-import]
    from pyspark.sql.streaming.stateful_processor import StatefulProcessor  # ty: ignore[unresolved-import]
    from pyspark.sql.streaming.stateful_processor_util import (  # ty: ignore[unresolved-import]
        TransformWithStateInPandasUdfUtils,
    )
except ImportError:
    pass

pytestmark = pytest.mark.skipif(not hasattr(os, "memfd_create"), reason="needs memfd_create")

SET, REMOVE = 1, 2
KEY = StructType().add("k", "string")
OUTPUT = StructType().add("k", "string").add("n", "long")


def _memfd(data: bytes) -> int:
    fd = os.memfd_create("test", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    os.write(fd, data)
    return fd


def _ipc(batch: Any) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue().to_pybytes()


class _StateServer(threading.Thread):
    """Value states of the current key, as the engine's state server answers for them."""

    def __init__(self, sock: socket.socket) -> None:
        super().__init__(daemon=True)
        self.sock = sock
        self.key: bytes = b""
        self.values: dict[tuple[bytes, str], bytes] = {}
        self.handle_states: list[int] = []
        self.declared: list[str] = []

    def _read(self, size: int) -> bytes:
        data = b""
        while len(data) < size:
            part = self.sock.recv(size - len(data))
            if not part:
                raise EOFError
            data += part
        return data

    def run(self) -> None:
        while True:
            try:
                version, length = struct.unpack(">ii", self._read(8))
                request = messages.StateRequest.FromString(self._read(length))
            except (EOFError, OSError):
                return
            assert version == 0
            answer = self._answer(request).SerializeToString()
            self.sock.sendall(struct.pack(">i", len(answer)) + answer)

    def _answer(self, request: Any) -> Any:
        method = request.WhichOneof("method")
        call = getattr(request, method)
        kind = call.WhichOneof("method")
        if method == "implicitGroupingKeyRequest":
            self.key = call.setImplicitKey.key if kind == "setImplicitKey" else b""
        elif kind == "setHandleState":
            self.handle_states.append(call.setHandleState.state)
        elif kind == "getValueState":
            self.declared.append(call.getValueState.stateName)
        elif kind == "valueStateCall":
            return self._value(call.valueStateCall)
        else:
            return messages.StateResponse(statusCode=1, errorMessage=f"not played: {method}.{kind}")
        return messages.StateResponse(statusCode=0)

    def _value(self, call: Any) -> Any:
        slot = (self.key, call.stateName)
        kind = call.WhichOneof("method")
        if kind == "valueStateUpdate":
            self.values[slot] = call.valueStateUpdate.value
        elif kind == "clear":
            self.values.pop(slot, None)
        elif slot not in self.values:
            return messages.StateResponse(statusCode=2)
        elif kind == "get":
            return messages.StateResponse(statusCode=0, value=self.values[slot])
        return messages.StateResponse(statusCode=0)


class _Task:
    """A stateful task on a thread, and the server's end of its sockets."""

    def __init__(self, udf: Any, spec: dict[str, Any], max_rows: int = 0) -> None:
        self.sock, worker_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.sock.settimeout(30)
        state, self._worker_state = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        self.state = _StateServer(state)
        self.state.start()
        self.error: BaseException | None = None
        worker = _Worker(worker_sock)
        worker.udfs[1] = udf
        data = json.dumps(spec).encode()
        msg = {"t": "stateful", "udf": 1, "len": len(data), "conf": {}, "max_rows": max_rows}

        def run() -> None:
            try:
                worker.run_stateful(msg, _memfd(data), self._worker_state.fileno())
            except BaseException as e:  # handed to the test
                self.error = e
            finally:
                worker_sock.close()

        self.thread = threading.Thread(target=run, daemon=True)
        self.thread.start()

    def recv(self) -> tuple[dict[str, Any], Any]:
        data, fds, _flags, _addr = socket.recv_fds(self.sock, 1 << 20, 4)
        if not data:
            self.thread.join(30)
            raise self.error or AssertionError("the worker ended")
        msg = json.loads(data)
        batch = None
        for fd in fds:
            batch = pa.ipc.open_stream(os.pread(fd, msg["len"], 0)).read_next_batch()
            os.close(fd)
        return msg, batch

    def send(self, msg: dict[str, Any], batch: Any = None) -> None:
        if batch is None:
            self.sock.send(json.dumps(msg).encode())
            return
        data = _ipc(batch)
        fd = _memfd(data)
        socket.send_fds(self.sock, [json.dumps({**msg, "len": len(data)}).encode()], [fd])
        os.close(fd)

    def call(
        self,
        mode: str,
        keys: list[tuple[str | None, int]] | None = None,
        frames: list[Any] | None = None,
        states: list[bytes | None] | None = None,
        watermark: int | None = None,
        epoch: int = 0,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """One call to its end; returns the result rows and the state changes."""
        assert self.recv()[0] == {"t": "want"}
        header = {
            "t": "call",
            "mode": mode,
            "epoch": epoch,
            "batch_ms": 1000,
            "watermark_ms": watermark or 0,
            "watermark_present": watermark is not None,
        }
        batch = None
        if keys is not None:
            batch = pa.record_batch(
                [pa.array([k for k, _ in keys], pa.string()), pa.array([n for _, n in keys], pa.int64())],
                names=["k", "count"],
            )
        self.send(header, batch)
        pending = list(frames or [])
        rows: list[dict[str, Any]] = []
        changes: list[dict[str, Any]] = []
        while True:
            msg, got = self.recv()
            if msg["t"] == "want":
                self.send({"t": "frame"}, pending.pop(0)) if pending else self.send({"t": "end"})
            elif msg["t"] == "want_state":
                page = (states or [])[msg["from"] : msg["from"] + 2]
                self.send(
                    {"t": "states", "count": len(page)}, pa.record_batch([pa.array(page, pa.binary())], ["state"])
                )
            elif msg["t"] == "state":
                changes += got.to_pylist()
            elif msg["t"] == "result":
                rows += [dict(zip(OUTPUT.names, row.values(), strict=True)) for row in _flat(got)]
            else:
                assert msg["t"] == "finished"
                return rows, changes

    def end(self) -> None:
        assert self.recv()[0] == {"t": "want"}
        self.send({"t": "end"})
        assert self.recv()[0]["t"] == "done"
        self.thread.join(30)
        assert self.error is None


def _flat(batch: Any) -> list[dict[str, Any]]:
    """The rows of a result, whose columns may be one struct column."""
    rows = batch.to_pylist()
    if batch.num_columns == 1 and pa.types.is_struct(batch.schema.field(0).type):
        return [next(iter(row.values())) for row in rows]
    return rows


def _rows(*rows: tuple[str | None, int]) -> Any:
    return pa.record_batch(
        [pa.array([k for k, _ in rows], pa.string()), pa.array([v for _, v in rows], pa.int64())], names=["k", "v"]
    )


def _stateful(func: Any, eval_type: int) -> Stateful:
    return Stateful(cloudpickle.dumps((func, OUTPUT)), eval_type)


# --- applyInPandasWithState (208) ---


def _group_spec(timeout: str = "NoTimeout") -> dict[str, Any]:
    return {
        "key": KEY.jsonValue(),
        "state": StructType().add("n", "long").jsonValue(),
        "timeout": timeout,
        "columns": ["k", "v"],
    }


def test_group_state_is_read_changed_and_removed() -> None:
    def total(key: Any, frames: Any, state: Any) -> Any:
        import pandas as pd

        n = (state.get[0] if state.exists else 0) + sum(int(f["v"].sum()) for f in frames)
        if n < 0:
            state.remove()
        else:
            state.update((n,))
        yield pd.DataFrame({"k": [key[0]], "n": [n]})

    task = _Task(_stateful(total, 208), _group_spec())
    # The rows of a key cross frames, and the third state is on a second page.
    rows, changes = task.call(
        "data",
        keys=[("a", 3), ("b", 1), ("c", 1)],
        frames=[_rows(("a", 1), ("a", 2)), _rows(("a", 3), ("b", 10), ("c", -9))],
        states=[None, CPickleSerializer().dumps((5,)), CPickleSerializer().dumps((1,))],
    )
    assert rows == [{"k": "a", "n": 6}, {"k": "b", "n": 15}, {"k": "c", "n": -8}]
    assert [(c["key"], c["change"], c["timeout"]) for c in changes] == [
        (0, SET, None),
        (1, SET, None),
        (2, REMOVE, None),
    ]
    assert [tuple(CPickleSerializer().loads(c["value"])) for c in changes[:2]] == [(6,), (15,)]
    assert changes[2]["value"] is None
    task.end()


def test_group_state_function_is_loaded_again_for_each_epoch() -> None:
    class Counter:
        calls = 0

        def __call__(self, key: Any, _frames: Any, _state: Any) -> Any:
            import pandas as pd

            self.calls += 1
            yield pd.DataFrame({"k": [key[0]], "n": [self.calls]})

    task = _Task(_stateful(Counter(), 208), _group_spec())
    seen = []
    for epoch in (4, 4, 5):
        seen += task.call("data", keys=[("a", 1)], frames=[_rows(("a", 1))], states=[None], epoch=epoch)[0]
    # Two calls of one epoch share the function.
    assert [row["n"] for row in seen] == [1, 2, 1]
    task.end()


def test_group_state_times_out() -> None:
    def watch(key: Any, frames: Any, state: Any) -> Any:
        import pandas as pd

        if state.hasTimedOut:
            assert [list(f.columns) for f in frames] == [["k", "v"]]
            state.remove()
            yield pd.DataFrame({"k": [key[0]], "n": [-1]})
            return
        state.setTimeoutDuration(500)

    task = _Task(_stateful(watch, 208), _group_spec("ProcessingTimeTimeout"))
    # Rows the function does not read are not asked for.
    rows, changes = task.call("data", keys=[("a", 1)], frames=[_rows(("a", 1))], states=[None])
    assert rows == []
    assert changes == [{"key": 0, "change": 0, "value": None, "timeout": 1500}]
    rows, changes = task.call("timed_out", keys=[("a", 1500)], states=[CPickleSerializer().dumps((5,))])
    assert rows == [{"k": "a", "n": -1}]
    assert [(c["key"], c["change"]) for c in changes] == [(0, REMOVE)]
    task.end()


def test_group_state_function_must_return_frames() -> None:
    from krishiv._udf._host import PySparkTypeError

    task = _Task(_stateful(lambda _key, _frames, _state: 7, 208), _group_spec())
    with pytest.raises(PySparkTypeError):
        task.call("data", keys=[("a", 1)], frames=[_rows(("a", 1))], states=[None])


# --- transformWithState (211-214) ---


class _Total(StatefulProcessor):
    def init(self, handle: Any) -> None:
        self.total = handle.getValueState("total", StructType().add("n", "long"))

    def _add(self, values: Any) -> int:
        n = (self.total.get()[0] if self.total.exists() else 0) + sum(values)
        self.total.update((n,))
        return n

    def close(self) -> None:
        pass


class _RowTotal(_Total):
    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        yield Row(k=key[0], n=self._add(row.v for row in rows))

    def handleInitialState(self, key: Any, initialState: Any, timerValues: Any) -> None:
        self.total.update((initialState.v,))


class _RowCount(_Total):
    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        rows = list(rows)
        assert all(len(row) == 0 for row in rows)
        yield Row(k=key[0], n=self._add(1 for _ in rows))


class _PandasTotal(_Total):
    def handleInputRows(self, key: Any, rows: Any, timerValues: Any) -> Any:
        import pandas as pd

        yield pd.DataFrame({"k": [key[0]], "n": [self._add(int(v) for frame in rows for v in frame["v"])]})

    def handleInitialState(self, key: Any, initialState: Any, timerValues: Any) -> None:
        self.total.update((int(initialState["v"].iloc[0]),))


def _needs_processors() -> None:
    if TransformWithStateInPandasUdfUtils is None:
        pytest.skip("this client has no transformWithState")


def _processor(processor: Any, eval_type: int) -> Stateful:
    _needs_processors()
    utils = TransformWithStateInPandasUdfUtils(processor, "None")
    initial = eval_type in (212, 214)
    return _stateful(utils.transformWithStateWithInitStateUDF if initial else utils.transformWithStateUDF, eval_type)


@pytest.mark.parametrize(("processor", "eval_type"), [(_PandasTotal, 211), (_RowTotal, 213)])
def test_processor_keeps_state_over_epochs(processor: Any, eval_type: int) -> None:
    task = _Task(_processor(processor(), eval_type), {"key": KEY.jsonValue()}, max_rows=2)
    assert task.call("open") == ([], [])
    assert task.state.declared == ["total"]
    assert task.state.handle_states[-1] == messages.INITIALIZED
    keys: list[tuple[str | None, int]] = [("a", 3), ("b", 1)]
    frames = [_rows(("a", 1), ("a", 2)), _rows(("a", 3), ("b", 10))]
    assert task.call("data", keys=keys, frames=frames)[0] == [{"k": "a", "n": 6}, {"k": "b", "n": 10}]
    assert task.call("timers")[0] == []
    assert task.call("complete")[0] == []
    assert task.state.handle_states[-1] == messages.CLOSED
    # A new epoch unpickles the processor again and finds the state.
    assert task.call("data", keys=[("a", 1)], frames=[_rows(("a", 4))])[0] == [{"k": "a", "n": 10}]
    task.end()


def test_rows_without_a_column_are_counted() -> None:
    task = _Task(_processor(_RowCount(), 213), {"key": KEY.jsonValue()}, max_rows=2)
    task.call("open")
    frame = _rows(("a", 1), ("a", 2), ("a", 3)).select([])
    assert (frame.num_columns, frame.num_rows) == (0, 3)
    assert task.call("data", keys=[("a", 3)], frames=[frame])[0] == [{"k": "a", "n": 3}]
    task.end()


@pytest.mark.parametrize(("processor", "eval_type"), [(_PandasTotal, 212), (_RowTotal, 214)])
def test_processor_takes_initial_state(processor: Any, eval_type: int) -> None:
    task = _Task(_processor(processor(), eval_type), {"key": KEY.jsonValue()})
    task.call("open")
    assert task.call("init", keys=[("a", 1)], frames=[_rows(("a", 100))])[0] == []
    assert task.call("data", keys=[("a", 1)], frames=[_rows(("a", 1))])[0] == [{"k": "a", "n": 101}]
    task.end()


class _Keys:
    """A state client that notes the key bytes it would send."""

    def __init__(self, timers: list[Any]) -> None:
        self.sent: list[bytes] = []
        self._timers = iter(timers)

    def set_implicit_key(self, key: Any) -> None:
        self.sent.append(self._serialize_to_bytes(None, key))

    def get_expiry_timers_iterator(self, _iterator: str, _until: int) -> Any:
        return next(self._timers), 5, False

    def _serialize_to_bytes(self, _schema: Any, data: Any) -> bytes:
        return repr(data).encode()


def test_a_key_is_named_by_its_number() -> None:
    import pickle

    from krishiv._udf.stateful import _CurrentKey

    twice = (float("nan"),)
    client = _Keys([twice, ("b",)])
    current = _CurrentKey(client)
    current.show(twice, 3)
    client.set_implicit_key(twice)
    # The key as a state value is a value.
    assert client._serialize_to_bytes(None, twice) == b"(nan,)"
    current.start_timers()
    for _ in range(2):
        key, _at, _last = client.get_expiry_timers_iterator("i", 9)
        client.set_implicit_key(key)
    assert [pickle.loads(sent) for sent in client.sent] == [3, 0, 1]


def test_a_function_without_a_processor_is_refused() -> None:
    _needs_processors()
    task = _Task(_stateful(lambda *_args: iter([]), 211), {"key": KEY.jsonValue()})
    with pytest.raises(TypeError, match="no stateful processor"):
        task.call("open")


# --- the protocol ---


def test_an_unknown_call_and_a_short_call_are_refused() -> None:
    from krishiv._udf.relations import FrameError

    task = _Task(_processor(_RowTotal(), 213), {"key": KEY.jsonValue()})
    with pytest.raises(FrameError):
        task.call("timed_out", keys=[("a", 1)])
    task = _Task(_processor(_RowTotal(), 213), {"key": KEY.jsonValue()})
    with pytest.raises(FrameError, match="ended before"):
        task.call("data", keys=[("a", 2)], frames=[_rows(("a", 1))])


def test_a_stateful_task_needs_a_stateful_udf() -> None:
    from krishiv._udf.pool_worker import _ProtocolError

    task = _Task(object(), {})
    with pytest.raises(_ProtocolError, match="not stateful"):
        task.recv()
