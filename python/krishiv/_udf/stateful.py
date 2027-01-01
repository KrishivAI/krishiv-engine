# SPDX-License-Identifier: Apache-2.0
# Parts ported from Apache Spark v4.2.0, python/pyspark/worker.py and python/pyspark/sql/pandas/serializers.py
# (Apache License 2.0; see NOTICE). Each ported function names its source lines; the code keeps Spark's shape
# so a later diff against the tag stays readable.
"""The stateful streaming kinds (design ``0.4-T033-stateful-python.md`` §5): ``transformWithState`` over pandas and
rows (211 to 214) and ``applyInPandasWithState`` (208), each run as a **task** for as long as its streaming task lives.

The server drives the task call by call: ``open`` once, then for each epoch ``init`` (the initial state's rows),
``data``, ``timers`` or ``timed_out``, and ``complete``. A processor is unpickled again for every epoch, as Spark
starts a Python runner for every micro-batch, so nothing kept on ``self`` outlives an epoch. State is read and written
by PySpark's own ``StatefulProcessorApiClient`` over a socket the server hands to the worker; ``GroupState`` travels
with the calls instead (:meth:`Calls.states`, :meth:`Calls.changes`).

An embedded session runs the same tasks on a thread of its own process. The state client is then the copy of PySpark's
in ``krishiv.sql.streaming``, its requests are calls of the engine (:class:`InProcessStateful`, :func:`run_in_process`),
and a :class:`_Snapshot` of the function stands in for its pickle.
"""

from __future__ import annotations

import importlib
import io
import os
import pickle
import socket
import types
from collections.abc import Callable, Iterable, Iterator
from typing import Any, Protocol

from krishiv._udf._host import IN_WORKER, PySparkRuntimeError, PySparkTypeError
from krishiv._udf.relations import (
    FrameError,
    _engine_schema,
    _from_arrow,
    _from_pandas,
    _spark_batch,
    _to_pandas,
)
from krishiv._udf.types import Row, StructType
from krishiv._udf.worker import RunnerConf, _runner_conf, fail_on_stopiteration

GROUP_STATE = 208
PANDAS_KINDS = (211, 212)
ROW_KINDS = (213, 214)
INIT_KINDS = (212, 214)
EVAL_TYPES = (GROUP_STATE, *PANDAS_KINDS, *ROW_KINDS)

#: Rows of a row kind gathered into one result when the session sets no ``maxRecordsPerBatch``.
DEFAULT_ROWS = 10_000
#: Bytes of pickled group state gathered before they are sent.
CHANGE_BYTES = 1 << 20

SET, REMOVE, TIMEOUT_ONLY = 1, 2, 0


class Calls(Protocol):
    """The worker's side of a stateful task; every method that asks the server for something sends the results
    gathered so far first."""

    def next_call(self) -> dict[str, Any] | None:
        """The next call, with its keys as ``call["keys"]`` (a batch or None); None when the task ends."""

    def rows(self) -> Any | None:
        """The next batch of the call's rows, None after the last."""

    def states(self, start: int) -> Any:
        """A page of the call's group states, from key ``start``: one nullable binary column."""

    def changes(self, batch: Any) -> None:
        """Reports group states changed: key index, change, value, timeout."""

    def result(self, batch: Any) -> None:
        """Gathers one batch of results."""

    def finished(self) -> None:
        """Ends the call."""


class Stateful:
    """A registered stateful function: its command is unpickled once here (so a load error shows when it is
    registered) and again for each epoch."""

    def __init__(self, command: bytes, eval_type: int) -> None:
        self.command = command
        self.eval_type = eval_type
        self.load()

    def load(self) -> tuple[Callable[..., Any], Any]:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        func, return_type = cloudpickle.loads(self.command)
        return func, return_type


class _Snapshot:
    """A function with the objects it holds, as they were when this was made; :meth:`load` makes a new copy.

    What ``cloudpickle`` does for a worker, within one process: functions, classes and modules are shared rather than
    copied, so a function's globals and closure are the session's own, unlike in Spark. A method of an object, built in
    or not (``self.items.append``), is no such function: it is copied with its object.
    """

    _SHARED = (types.FunctionType, types.ModuleType, type)

    @staticmethod
    def _is_shared(obj: Any) -> bool:
        if isinstance(obj, types.BuiltinFunctionType):
            return obj.__self__ is None or isinstance(obj.__self__, types.ModuleType)
        return isinstance(obj, _Snapshot._SHARED)

    def __init__(self, value: Any) -> None:
        shared: list[Any] = []

        class Pickler(pickle.Pickler):
            def persistent_id(self, obj: Any) -> int | None:
                if not _Snapshot._is_shared(obj):
                    return None
                shared.append(obj)
                return len(shared) - 1

        data = io.BytesIO()
        Pickler(data, pickle.HIGHEST_PROTOCOL).dump(value)
        self._data = data.getvalue()
        self._shared = shared

    def load(self) -> Any:
        shared = self._shared

        class Unpickler(pickle.Unpickler):
            def persistent_load(self, pid: int) -> Any:
                return shared[pid]

        return Unpickler(io.BytesIO(self._data)).load()


class InProcessStateful:
    """A stateful function of an embedded session: each epoch runs its own copy of it."""

    def __init__(self, func: Callable[..., Any], return_type: Any, eval_type: int) -> None:
        self._snapshot = _Snapshot(func)
        self._return_type = return_type
        self.eval_type = eval_type

    def load(self) -> tuple[Callable[..., Any], Any]:
        return self._snapshot.load(), self._return_type


def _streaming(module: str) -> Any:
    """``pyspark.sql.streaming.<module>`` in a pool worker, this package's copy of it in an embedded session."""
    return importlib.import_module(f"{'pyspark' if IN_WORKER else 'krishiv'}.sql.streaming.{module}")


def _serializer() -> Any:
    if IN_WORKER:
        from pyspark.serializers import CPickleSerializer  # ty: ignore[unresolved-import]  # pool workers only
    else:
        from krishiv.sql.streaming._state_io import CPickleSerializer
    return CPickleSerializer()


def _to_internal(schema: Any, value: Any) -> Any:
    if IN_WORKER:
        return schema.toInternal(value)
    from krishiv.sql.streaming._state_io import to_internal

    return to_internal(schema, value)


AnyStateful = Stateful | InProcessStateful


class _HandedSocket(socket.socket):
    """The state socket the server handed over, already connected."""

    def connect(self, address: Any) -> None:
        pass


def _state_client(state: Any, key_schema: Any) -> Any:
    """The state client over ``state``: the socket handed to a worker, or an embedded session's ``StateChannel``.

    PySpark's client opens its own socket from a path or a port, and a sandboxed worker may do neither, so the
    module's ``socket`` is replaced while the client is made."""
    api = _streaming("stateful_processor_api_client")
    if not IN_WORKER:
        return api.StatefulProcessorApiClient(state, key_schema)
    real = api.socket
    api.socket = types.SimpleNamespace(
        socket=lambda *_args, **_kwargs: state,
        AF_UNIX=socket.AF_UNIX,
        SOCK_STREAM=socket.SOCK_STREAM,
    )
    try:
        return api.StatefulProcessorApiClient("handed-over", key_schema)
    finally:
        api.socket = real


class _Rows:
    """The rows of a call, cut into its keys. Rows a key's code did not read are passed over when the next key
    starts, and the earlier key's iterator then ends."""

    def __init__(self, calls: Calls, max_rows: int) -> None:
        self._calls = calls
        self._max_rows = max_rows
        self._frame: Any = None
        self._offset = 0
        self._left = 0
        self._turn = 0

    def of_key(self, count: int) -> Iterator[Any]:
        while self._left:
            self._take(self._left)
        self._left = count
        self._turn += 1
        return self._slices(self._turn)

    def _slices(self, turn: int) -> Iterator[Any]:
        while turn == self._turn and self._left:
            yield self._take(self._max_rows or self._left)

    def _take(self, limit: int) -> Any:
        while self._frame is None or self._offset == self._frame.num_rows:
            self._frame = self._calls.rows()
            self._offset = 0
            if self._frame is None:
                raise FrameError("a call's rows ended before those of its keys")
        size = min(limit, self._left, self._frame.num_rows - self._offset)
        batch = self._frame.slice(self._offset, size)
        self._offset += size
        self._left -= size
        return batch


class _RowResults:
    """``Row`` results gathered across keys into batches (``TransformWithStateInPySparkRowSerializer.dump_stream``,
    ``serializers.py``)."""

    def __init__(self, calls: Calls, return_type: Any, conf: RunnerConf, max_rows: int) -> None:
        import pyarrow as pa

        from krishiv._udf.pandas_types import to_arrow_type

        self._calls = calls
        self._engine = _engine_schema(return_type, conf)
        self._schema = pa.schema(list(to_arrow_type(return_type, timezone="UTC", prefers_large_types=False)))
        self._max_rows = max_rows or DEFAULT_ROWS
        self._rows: list[dict[str, Any]] = []

    def add(self, rows: Iterable[Any]) -> None:
        for row in rows:
            self._rows.append(row.asDict(True))
            if len(self._rows) >= self._max_rows:
                self.flush()

    def flush(self) -> None:
        if self._rows:
            import pyarrow as pa

            batch = pa.RecordBatch.from_pylist(self._rows, schema=self._schema)
            self._rows = []
            self._calls.result(_from_arrow(batch, self._engine))


class _PandasResults:
    """DataFrame results, one batch each."""

    def __init__(self, calls: Calls, return_type: Any, conf: RunnerConf) -> None:
        self._calls = calls
        self._return_type = return_type
        self._conf = conf
        self._engine = _engine_schema(return_type, conf)

    def add(self, frames: Iterable[Any]) -> None:
        for frame in frames:
            batch = _from_pandas(frame, self._return_type, self._conf, self._engine)
            if batch.num_rows:
                self._calls.result(batch)

    def flush(self) -> None:
        pass


def _key_columns(keys: Any) -> Any:
    """The key columns of a call's keys, whose last column counts each key's rows (or holds its expiry)."""
    return keys.select(list(range(keys.num_columns - 1)))


def _last_column(keys: Any) -> list[int]:
    return keys.column(keys.num_columns - 1).to_pylist()


def _pandas_keys(keys: Any, conf: RunnerConf) -> list[tuple[Any, ...]]:
    """Each key as Spark reads it from the rows' ``itertuples``; a null is what pandas shows for one."""
    import pyarrow as pa

    columns = []
    keys = _spark_batch(keys, conf.timezone)
    for i, column in enumerate(keys.columns):
        # Without its nulls, so an integer key stays one (pandas makes a column with nulls a float one).
        present = pa.RecordBatch.from_arrays([column.drop_null()], names=[keys.schema.names[i]])
        values = iter(list(_to_pandas(present, conf)[0]))
        is_valid = column.is_valid().to_pylist()
        null = None
        if column.null_count:
            null = _to_pandas(keys.select([i]).slice(is_valid.index(False), 1), conf)[0].iloc[0]
        columns.append([next(values) if valid else null for valid in is_valid])
    return list(zip(*columns, strict=True)) if columns else [()] * keys.num_rows


def _pandas_frame(batch: Any, conf: RunnerConf) -> Any:
    import pandas as pd

    return pd.concat(_to_pandas(_spark_batch(batch, conf.timezone), conf), axis=1)


def _tuples_frame(batch: Any, conf: RunnerConf) -> Any:
    """Spark builds a key's DataFrame from the named tuples of its rows (``serializers.py:1257-1272``), so types and
    names are what pandas infers from those."""
    import pandas as pd

    return pd.DataFrame(list(_pandas_frame(batch, conf).itertuples(index=False)))


def _spark_rows(batch: Any, conf: RunnerConf) -> Iterator[Any]:
    batch = _spark_batch(batch, conf.timezone)
    row = Row(*batch.schema.names)
    if batch.num_columns == 0:
        # As PySpark, which counts the batch's rows: one empty row for each.
        for _ in range(batch.num_rows):
            yield row()
        return
    # Cell by cell, as PySpark does: the user's code may read only the first rows of a large batch.
    for values in zip(*batch.columns, strict=True):
        yield row(*(value.as_py() for value in values))


class _CurrentKey:
    """Names the key a processor works on to the server by its number in the call: of the call's keys, or of its expired
    timers.

    PySpark sends back the values it shows the function. Those do not always lead to the key: a timestamp is a local
    time in the session's zone, not in the process's, a clock change can repeat it, and a null can be ``nan``."""

    def __init__(self, client: Any) -> None:
        self._shown: Any = None
        self._at = -1
        self._timers = 0
        set_key, next_timer, to_bytes = (
            client.set_implicit_key,
            client.get_expiry_timers_iterator,
            client._serialize_to_bytes,
        )

        def set_implicit_key(key: Any) -> None:
            set_key(_KeyNumber(self._at) if key is self._shown else key)

        def get_expiry_timers_iterator(*args: Any) -> Any:
            timer = next_timer(*args)
            self.show(timer[0], self._timers)
            self._timers += 1
            return timer

        def serialize_to_bytes(schema: Any, data: Any) -> bytes:
            return pickle.dumps(data.number) if isinstance(data, _KeyNumber) else to_bytes(schema, data)

        client.set_implicit_key = set_implicit_key
        client.get_expiry_timers_iterator = get_expiry_timers_iterator
        client._serialize_to_bytes = serialize_to_bytes

    def show(self, key: Any, at: int) -> None:
        self._shown, self._at = key, at

    def start_timers(self) -> None:
        """Starts a call for expired timers, whose first timer has number 0."""
        self._timers = 0


class _KeyNumber:
    def __init__(self, number: int) -> None:
        self.number = number


class _Processor:
    """One epoch of a ``transformWithState`` processor: its object and its state client."""

    def __init__(self, udf: AnyStateful, state: Any, key_schema: Any, calls: Calls, max_rows: int) -> None:
        func, return_type = udf.load()
        self._conf = _runner_conf()
        self._processor = getattr(getattr(func, "__self__", None), "_stateful_processor", None)
        self._func = fail_on_stopiteration(func)
        self._client = _state_client(state, key_schema)
        self._key = _CurrentKey(self._client)
        self._calls = calls
        self._max_rows = max_rows
        self._rows_kind = udf.eval_type in ROW_KINDS
        self._takes_init = udf.eval_type in INIT_KINDS
        self._results: _RowResults | _PandasResults = (
            _RowResults(calls, return_type, self._conf, max_rows)
            if self._rows_kind
            else _PandasResults(calls, return_type, self._conf)
        )

    def open(self) -> None:
        """Runs the processor's ``init`` before any key, so that its errors and state schemas show at the start."""
        if self._processor is None:
            raise TypeError("the function of a transformWithState call is not PySpark's: it has no stateful processor")
        self._processor.init(_streaming("stateful_processor").StatefulProcessorHandle(self._client))
        states = _streaming("stateful_processor_api_client").StatefulProcessorHandleState
        self._client.set_handle_state(states.INITIALIZED)

    def run(self, call: dict[str, Any]) -> None:
        Mode = _streaming("stateful_processor_util").TransformWithStateInPandasFuncMode
        mode = call["mode"]
        if mode == "timers":
            self._key.start_timers()
            self._results.add(self._func(self._client, Mode.PROCESS_TIMER, None, iter([])))
        elif mode == "complete":
            self._results.add(self._func(self._client, Mode.COMPLETE, None, iter([])))
        elif mode == "data" or (mode == "init" and self._takes_init):
            self._keys(call["keys"], Mode.PROCESS_DATA, mode == "init")
        else:
            raise FrameError(f"a call a transformWithState task does not know: {mode!r}")
        self._results.flush()

    def _keys(self, keys: Any, mode: Any, initial: bool) -> None:
        counts = _last_column(keys)
        keys = _key_columns(keys)
        if self._rows_kind:
            columns = [column.to_pylist() for column in _spark_batch(keys, self._conf.timezone).columns]
            values = list(zip(*columns, strict=True)) if columns else [()] * keys.num_rows
        else:
            values = _pandas_keys(keys, self._conf)
        rows = _Rows(self._calls, self._max_rows)
        for at, (key, count) in enumerate(zip(values, counts, strict=True)):
            self._key.show(key, at)
            chunks = self._chunks(rows.of_key(count))
            if not self._takes_init:
                result = self._func(self._client, mode, key, chunks)
            elif initial:
                result = self._func(self._client, mode, key, iter([]), chunks)
            else:
                result = self._func(self._client, mode, key, chunks, iter([]))
            self._results.add(result)

    def _chunks(self, batches: Iterator[Any]) -> Iterator[Any]:
        for batch in batches:
            if self._rows_kind:
                yield from _spark_rows(batch, self._conf)
            else:
                yield _tuples_frame(batch, self._conf)


def _run_processor(udf: AnyStateful, spec: dict[str, Any], state: Any, calls: Calls, max_rows: int) -> None:
    key_schema = StructType.fromJson(spec["key"])
    epoch: _Processor | None = None
    while (call := calls.next_call()) is not None:
        if epoch is None:
            epoch = _Processor(udf, state, key_schema, calls, max_rows)
        if call["mode"] == "open":
            epoch.open()
        else:
            epoch.run(call)
        if call["mode"] == "complete":
            epoch = None
        calls.finished()


class _States:
    """The group states of a call, read a page at a time."""

    def __init__(self, calls: Calls) -> None:
        self._calls = calls
        self._page: list[bytes | None] = []
        self._start = 0

    def get(self, index: int) -> bytes | None:
        if index >= self._start + len(self._page):
            self._start = index
            self._page = self._calls.states(index).column(0).to_pylist()
            if not self._page:
                raise FrameError(f"no group state for key {index}")
        return self._page[index - self._start]


class _Changes:
    """The group states changed in a call, sent in batches."""

    def __init__(self, calls: Calls) -> None:
        self._calls = calls
        self._changes: list[tuple[int, int, bytes | None, int | None]] = []
        self._bytes = 0

    def add(self, index: int, change: int, value: bytes | None, timeout: int | None) -> None:
        if change == TIMEOUT_ONLY and timeout is None:
            return
        self._changes.append((index, change, value, timeout))
        self._bytes += 32 + len(value or b"")
        if self._bytes >= CHANGE_BYTES:
            self.flush()

    def flush(self) -> None:
        if not self._changes:
            return
        import pyarrow as pa

        index, change, value, timeout = zip(*self._changes, strict=True)
        self._changes = []
        self._bytes = 0
        self._calls.changes(
            pa.record_batch(
                [
                    pa.array(index, pa.int64()),
                    pa.array(change, pa.int8()),
                    pa.array(value, pa.binary()),
                    pa.array(timeout, pa.int64()),
                ],
                names=["key", "change", "value", "timeout"],
            )
        )


# --- ported from pyspark/worker.py wrap_grouped_map_pandas_udf_with_state ---
def _verified(result: Any, return_type: Any) -> Iterator[Any]:
    import pandas as pd

    def wrong_type(expected: str, actual: str) -> PySparkTypeError:
        return PySparkTypeError(
            errorClass="UDF_RETURN_TYPE", messageParameters={"expected": expected, "actual": actual}
        )

    if isinstance(result, pd.DataFrame):
        raise wrong_type("iterable of pandas.DataFrame", type(result).__name__)
    try:
        frames = iter(result)
    except TypeError:
        raise wrong_type("iterable", type(result).__name__) from None

    for frame in frames:
        if not isinstance(frame, pd.DataFrame):
            raise wrong_type("iterator of pandas.DataFrame", f"iterator of {type(frame).__name__}")
        if not (len(frame.columns) == len(return_type) or (len(frame.columns) == 0 and frame.empty)):
            raise PySparkRuntimeError(
                errorClass="RESULT_COLUMN_SCHEMA_MISMATCH",
                messageParameters={"expected": str(len(return_type)), "actual": str(len(frame.columns))},
            )
        yield frame


class _GroupStates:
    """An ``applyInPandasWithState`` function."""

    def __init__(self, udf: AnyStateful, spec: dict[str, Any], calls: Calls, max_rows: int) -> None:
        func, self._return_type = udf.load()
        self._func = fail_on_stopiteration(func)
        self._conf = _runner_conf()
        self._state_schema = StructType.fromJson(spec["state"])
        self._timeout: str = spec["timeout"]
        self._names: list[str] = spec["columns"]
        self._pickle = _serializer()
        self._results = _PandasResults(calls, self._return_type, self._conf)
        self._calls = calls
        self._max_rows = max_rows

    def run(self, call: dict[str, Any]) -> None:
        import pandas as pd

        mode = call["mode"]
        if mode not in ("data", "timed_out"):
            raise FrameError(f"a call an applyInPandasWithState task does not know: {mode!r}")
        keys = call["keys"]
        counts = _last_column(keys)
        states, changes = _States(self._calls), _Changes(self._calls)
        rows = _Rows(self._calls, self._max_rows)
        for index, key in enumerate(self._keys(_key_columns(keys))):
            if mode == "data":
                values = (_pandas_frame(batch, self._conf) for batch in rows.of_key(counts[index]))
            else:
                values = iter([pd.DataFrame(columns=self._names)])
            state = self._state(call, states.get(index))
            self._results.add(_verified(self._func(key, values, state), self._return_type))
            # Only now: the function may be a generator that sets the state after its last result.
            self._report(index, state, changes)
        changes.flush()

    def _keys(self, keys: Any) -> list[tuple[Any, ...]]:
        """Each key as numpy scalars, a null as pandas shows it alone in a column."""
        keys = _spark_batch(keys, self._conf.timezone)
        columns: list[list[Any]] = []
        for i in range(keys.num_columns):
            column = keys.select([i])
            parts = [column.slice(row, 1) for row in range(keys.num_rows)] if column.column(0).null_count else [column]
            series = [_to_pandas(part, self._conf)[0] for part in parts]
            columns.append([one.iloc[row] for one in series for row in range(len(one))])
        return list(zip(*columns, strict=True)) if columns else [()] * keys.num_rows

    def _state(self, call: dict[str, Any], pickled: bytes | None) -> Any:
        value = None if pickled is None else self._pickle.loads(pickled)
        return _streaming("state").GroupState(
            optionalValue=value,
            batchProcessingTimeMs=call["batch_ms"],
            eventTimeWatermarkMs=call["watermark_ms"],
            timeoutConf=self._timeout,
            hasTimedOut=call["mode"] == "timed_out",
            watermarkPresent=call["watermark_present"],
            defined=value is not None,
            updated=False,
            removed=False,
            timeoutTimestamp=-1,
            keyAsUnsafe=b"",
            valueSchema=self._state_schema,
        )

    def _report(self, index: int, state: Any, changes: _Changes) -> None:
        timeout = None if state._timeout_timestamp == -1 else int(state._timeout_timestamp)
        if state._removed:
            changes.add(index, REMOVE, None, timeout)
        elif state._updated:
            changes.add(index, SET, self._pickle.dumps(_to_internal(state._value_schema, state._value)), timeout)
        else:
            changes.add(index, TIMEOUT_ONLY, None, timeout)


def _run_group_states(udf: AnyStateful, spec: dict[str, Any], calls: Calls, max_rows: int) -> None:
    function = _GroupStates(udf, spec, calls, max_rows)
    epoch: int | None = None
    while (call := calls.next_call()) is not None:
        if call["mode"] != "open":
            if epoch is not None and call["epoch"] != epoch:
                function = _GroupStates(udf, spec, calls, max_rows)
            epoch = call["epoch"]
            function.run(call)
        calls.finished()


def run(udf: Stateful, spec: dict[str, Any], state_fd: int, calls: Calls, max_rows: int) -> None:
    """Runs a stateful task until the server ends it. ``state_fd`` stays the caller's; ``max_rows`` is Spark's
    ``maxRecordsPerBatch`` (0: no limit)."""
    if udf.eval_type == GROUP_STATE:
        _run_group_states(udf, spec, calls, max_rows)
        return
    with _HandedSocket(fileno=os.dup(state_fd)) as state:
        _run_processor(udf, spec, state, calls, max_rows)


def run_in_process(
    udf: InProcessStateful, spec: dict[str, Any], ask: Callable[[bytes], bytes], calls: Calls, max_rows: int
) -> None:
    """Runs a stateful task of an embedded session; ``ask`` answers one request of the state client."""
    if udf.eval_type == GROUP_STATE:
        _run_group_states(udf, spec, calls, max_rows)
        return
    from krishiv.sql.streaming._state_io import StateChannel

    _run_processor(udf, spec, StateChannel(ask), calls, max_rows)
