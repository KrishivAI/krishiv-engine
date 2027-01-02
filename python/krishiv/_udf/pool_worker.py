# SPDX-License-Identifier: Apache-2.0
"""The pool worker's program (design ``P3-T014-connect-udfs-sandbox.md`` §3.1, §3.3): Krishiv's own worker,
not ``pyspark.worker``.

The server starts the interpreter (through the sandbox trampoline) with ``-I`` and a bootstrap (``-c``,
``krishiv-udf-pool``'s ``BOOTSTRAP``) that closes every inherited descriptor above 2 before anything else runs
(the sandbox crate's invariant): the ``close_range`` system call through ``ctypes``, and ``os.closerange`` up to
the server's descriptor limit where that call is missing (some CPython builds implement ``os.closerange`` as a
loop over every number, minutes for ``2**31``). Only then does it put ``DIR`` on ``sys.path`` and call
:func:`main`. ``DIR`` holds this package under a stub ``krishiv/__init__.py`` (``_host``).

Wire ``krishiv.udf.wire.v3`` over the control socket (``AF_UNIX``/``SOCK_SEQPACKET``, the worker's stdin): one
message is one JSON object, ``t`` naming its kind, with any descriptors attached as ``SCM_RIGHTS``. Data never
crosses the socket: an Arrow IPC stream in a memfd does.

- worker → server, once at start: ``hello`` ``{wire, python, pyspark}``, or ``error`` and exit.
- server → worker: ``udf`` ``{id, eval_type, python_ver, len}`` + a memfd holding Spark's ``command`` bytes
  (cloudpickled ``(func, return_type)``); answered by ``ready`` or ``error``.
- server → worker: ``batch`` ``{udf, len, conf}`` + a sealed memfd holding one record batch, one column per
  argument; answered by ``result`` ``{len}`` + a memfd holding one record batch with one column, or ``error``.
- server → worker: ``task`` ``{udf, eval_type, key_count, arity, max_rows, conf}`` (no descriptor): a relation
  kind's task (design ``P3-T085-embedded-python-udf-kinds.md`` §3.2) over loaded UDF ``udf``, run as
  ``eval_type`` (the UDF's own, or the window kind of a grouped-aggregate UDF: 202 as 203, 252 as 253, as Spark
  runs one over a window; a scalar iterator, 204 and 251, is a task too). The worker then asks
  for each frame with ``want``, and the server answers with exactly one of ``frame`` ``{side, len}`` + a sealed
  memfd holding one record batch, ``end_group`` or ``end``. The worker sends ``result`` ``{len}`` + a memfd
  holding one record batch of the declared columns whenever it has rows, and ``done`` when the UDF finished
  (also before ``end``, when the UDF stopped reading: the server drops the frames left), or ``error``. The
  server answers each ``result`` with ``next`` ``{}`` once the rows were taken from it. The worker goes on without
  waiting for it, but reads it before it sends anything else, ``done`` and ``error`` included. So a task has at
  most one result the server did not take, and its descriptor is the only one the worker has in flight: the
  kernel refuses more (``ETOOMANYREFS``) once a user's descriptors in flight pass the sender's open file limit.
  The server writes only after a ``want`` or a ``result``, one short message for each, so neither side ever
  blocks on a full socket while the other writes.
- a UDTF's ``task`` (eval types 300, 301, 302) also carries ``udtf_len`` + a sealed memfd holding its call as
  JSON (``udtf.UdtfCall``: the argument offsets, the partition child indexes, the declared return type as Spark's
  JSON and ``analyze``'s pickled result as hex); its ``udf`` command is the cloudpickled UDTF class alone, as
  Spark Connect sends it.
- server → worker: ``analyze`` ``{udf, len, max}`` + a sealed memfd holding one record batch of one row: each
  constant argument's value as a column, the schema metadata ``krishiv.udtf.analyze`` the call's name and
  arguments as JSON; run loaded UDTF ``udf``'s static ``analyze`` (``udtf.analyze_udtf``); answered by
  ``analyzed`` ``{len}`` + a memfd holding the result as JSON (at most ``max`` bytes, else a Python error), or
  ``error``.
- a Python data source (``source.py``) is a ``udf`` with eval type -1, its command the cloudpickled class alone.
  server → worker: ``source`` ``{step, udf, blob, len}`` + a sealed memfd holding ``blob`` bytes (nothing, the
  pickled instance, or the planned read) and then ``len`` bytes of JSON, the request; ``step`` is ``create``,
  ``plan`` or ``read``. ``create`` and ``plan`` are answered by ``sourced`` ``{blob, len}`` + a memfd of the same
  shape, or by ``error`` with ``action`` and ``type``, Spark's names for the step that failed. ``read`` reads one
  partition: each batch is a ``result`` ``{len}`` + a memfd holding an Arrow stream, after which the worker waits
  for ``next`` ``{}``; it ends with ``done`` ``{}`` or ``error``.
- a streaming read of one (``stream_source.py``) adds four steps. ``stream_open`` (blob: the pickled instance) makes
  the query's planning reader, which stays in this worker; ``stream_call`` (no blob) runs one of its calls. Both
  are answered by ``sourced``, or by ``error`` with the failed call as ``action`` and no ``type`` (after a failure to
  make the reader, with both). ``stream_rows`` (no blob) sends what a simple reader read ahead and ``stream_read``
  (blob: the instance, then the partition) one partition, both as ``read`` does.
- a streaming write to one (``stream_sink.py``) adds three steps, all answered by ``sourced`` or ``error``:
  ``stream_writer`` (blob: the pickled instance) makes a batch's writer, the answer's bytes; ``stream_write`` (blob:
  that writer) writes one partition, asking for its rows with ``want`` as a ``task`` does (``frame`` or ``end``), and
  answers with the pickled commit message; ``stream_finish`` (blob: the instance, then the messages) commits or
  aborts the batch, its error with ``action`` alone.
- ``register`` with eval type -3 is a query's ``foreachBatch`` function (see ``foreach_batch.py``). While its
  ``task`` runs, the worker may send ``{"t":"rpc","method":str,"len":n}`` with one memfd (a Spark Connect
  request); the server answers ``{"t":"rpc_reply","len":n,"code":c,"message":m}`` with one memfd.
- server → worker: ``stateful`` ``{udf, len, max_rows, conf}`` + a sealed memfd holding the task's fixed facts as
  JSON (``stateful.py``: the key schema, and for eval type 208 the state schema, the timeout and the input's
  column names) + the state socket, over which PySpark's own client asks for state (211 to 214; unused by 208).
  The task runs for as long as its streaming task lives. The worker asks for each call with ``want``, answered by
  ``call`` ``{mode, len, batch_ms, watermark_ms, watermark_present}`` + a sealed memfd holding one record batch
  (the keys, then a column with each key's row count, or its expiry in a ``timed_out`` call; no descriptor in a
  call without keys), or by ``end``, after which the worker sends ``done``. Within a call ``want`` asks for the
  call's rows, answered by ``frame`` or ``end`` as in a relation task; ``result`` carries rows as there. For 208
  the worker asks ``want_state`` ``{from}``, answered by ``states`` ``{len}`` + a sealed memfd holding the
  pickled states of the keys from that one on (at least one of them, a null where there is none), and sends
  ``state`` ``{len}`` + a memfd holding the states changed (``key``, ``change``, ``value``, ``timeout``).
  ``result`` and ``state`` are answered by ``next`` as a relation task's ``result`` is.
  ``finished`` ends a call: its rows left unread are dropped. ``error`` ends the task.
- EOF on the socket: the worker exits 0.

``error`` is ``{kind, message}``: ``kind`` ``python`` is an exception raised while loading or running the UDF
(the server raises ``PYTHON_EXCEPTION`` with ``message``, the traceback); ``spark`` is an error Spark's JVM raises
converting a 300 UDTF's row, ``message`` the JSON ``{class, parameters}`` (the server raises that class, for the
classes it knows); ``protocol`` is a message the worker cannot read (a server bug: the server discards the worker).
"""

from __future__ import annotations

import contextlib
import errno
import json
import os
import socket
import sys
import time
import traceback
from collections.abc import Generator
from typing import Any

#: The wire version; the server refuses a ``hello`` with another.
WIRE = 3
#: The largest control message either side sends (the server's receive buffer is larger).
MAX_MESSAGE = 1 << 17
#: A traceback longer than this is cut, keeping its end (the exception line).
MAX_TRACEBACK = 96 * 1024
#: How long a message with a descriptor is tried again while the user has too many descriptors in flight.
IN_FLIGHT_WAIT = 30.0


def _send(sock: socket.socket, msg: dict[str, Any], fds: list[int] | None = None) -> None:
    data = json.dumps(msg, separators=(",", ":")).encode()
    if not fds:
        sock.send(data)
        return
    # The kernel counts the descriptors in flight of every process of the user: other workers can fill the
    # limit for a moment, until their server reads them.
    pause = 0.001
    deadline = time.monotonic() + IN_FLIGHT_WAIT
    while True:
        try:
            socket.send_fds(sock, [data], fds)
            return
        except OSError as e:
            if e.errno != errno.ETOOMANYREFS or time.monotonic() >= deadline:
                raise
        time.sleep(pause)
        pause = min(pause * 2, 0.05)


def _traceback(exc: BaseException) -> str:
    """The traceback as the in-process runtime gives it (``python_error`` in ``krishiv-python``): the formatted
    frames ending with the exception line, without the trailing newline."""
    text = "".join(traceback.format_exception(exc)).rstrip("\n")
    if len(text) > MAX_TRACEBACK:
        text = "...\n" + text[-MAX_TRACEBACK:]
    return text


def _error(sock: socket.socket, kind: str, message: str, **extra: str) -> None:
    """Sends an ``error``, its message cut (keeping its end) so the encoded packet fits :data:`MAX_MESSAGE`: a
    character count does not bound the bytes, since JSON escapes a character to up to six (twelve for a
    surrogate pair)."""
    msg = {"t": "error", "kind": kind, "message": message, **extra}
    data = json.dumps(msg, separators=(",", ":")).encode()
    if len(data) > MAX_MESSAGE:
        mark = "...\n"
        msg["message"] = mark
        budget = MAX_MESSAGE - len(json.dumps(msg, separators=(",", ":")).encode())
        start = len(message)
        while start > 0:
            cost = len(json.dumps(message[start - 1])) - 2  # the character as JSON escapes it
            if cost > budget:
                break
            budget -= cost
            start -= 1
        msg["message"] = mark + message[start:]
        data = json.dumps(msg, separators=(",", ":")).encode()
    sock.send(data)


def _read_memfd(fd: int, length: int) -> Any:
    """The first ``length`` bytes of ``fd`` as a read-only ``pyarrow`` buffer, mapped (no copy)."""
    import mmap

    import pyarrow as pa

    if length == 0:
        return pa.py_buffer(b"")
    mapped = mmap.mmap(fd, length, flags=mmap.MAP_SHARED, prot=mmap.PROT_READ)
    return pa.py_buffer(mapped)


def _check_python_version(python_ver: str) -> None:
    """``worker_util.py:83-99`` ``check_python_version`` (v4.2.0): the client's ``major.minor`` must be this
    interpreter's. The error surfaces as ``PYTHON_EXCEPTION`` with Spark's text, as in Spark (note §3.1)."""
    from krishiv._udf._host import PySparkRuntimeError

    worker_version = f"{sys.version_info[0]}.{sys.version_info[1]}"
    if python_ver != worker_version:
        raise PySparkRuntimeError(
            errorClass="PYTHON_VERSION_MISMATCH",
            messageParameters={"worker_version": worker_version, "driver_version": str(python_ver)},
        )


class _ProtocolError(Exception):
    """A message this worker cannot read in its state: reported as a ``protocol`` error, then the worker exits."""


def _read_batch(fd: int, length: int) -> Any:
    """The one record batch of the Arrow stream in memfd ``fd``."""
    import pyarrow as pa

    return pa.ipc.open_stream(_read_memfd(fd, length)).read_next_batch()


def _stream(batch: Any) -> Any:
    """``batch`` as an Arrow stream (uncompressed), in a buffer of its own."""
    import pyarrow as pa

    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    return sink.getvalue()


def _write_batch(batch: Any) -> tuple[int, int]:
    """``batch`` as an Arrow stream (uncompressed) in a new memfd, and its length."""
    return _write_memfd(memoryview(_stream(batch)))


def _write_memfd(data: memoryview) -> tuple[int, int]:
    """``data`` in a new memfd, and its length."""
    result_fd = os.memfd_create("krishiv-udf-result", os.MFD_CLOEXEC)
    try:
        written = 0
        while written < len(data):
            written += os.write(result_fd, data[written:])
    except BaseException:
        os.close(result_fd)
        raise
    return result_fd, len(data)


class _Relation:
    """A loaded relation UDF: the function, its return type and eval type, and its runners by the eval type a
    task runs it as (``relations.make_relation``)."""

    def __init__(self, func: Any, return_type: Any, eval_type: int) -> None:
        from krishiv._udf.relations import make_relation

        self.func = func
        self.return_type = return_type
        self.eval_type = eval_type
        self.runners = {eval_type: make_relation(func, eval_type, return_type)}

    def runner(self, eval_type: int) -> Any:
        """The runner of a task run as ``eval_type``: the UDF's own kind, or the window kind of a
        grouped-aggregate UDF."""
        from krishiv._udf.relations import WINDOW_OF, make_relation

        if eval_type not in self.runners:
            if WINDOW_OF.get(self.eval_type) != eval_type:
                raise _ProtocolError(f"a task of eval type {eval_type} for a UDF of eval type {self.eval_type}")
            self.runners[eval_type] = make_relation(self.func, eval_type, self.return_type)
        return self.runners[eval_type]


class _Udtf:
    """A loaded Python table function: its class and eval type (``udtf.make_udtf_runner`` per task). A command
    that does not unpickle is kept as its error, raised by :meth:`handler`: Spark reads the class inside the
    ``analyze`` or task program, so the failure is that program's (an ``analyze`` failure for ``analyze``)."""

    def __init__(self, command: bytes, eval_type: int) -> None:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        self.eval_type = eval_type
        self._handler: Any = None
        self._error: BaseException | None = None
        try:
            self._handler = cloudpickle.loads(command)
        except BaseException as e:  # raised again by every use, as Spark would raise it
            self._error = e

    def handler(self) -> Any:
        if self._error is not None:
            raise self._error
        return self._handler


#: The eval type a Python data source's class is loaded under (none of Spark's).
SOURCE_EVAL_TYPE = -1
#: The eval type a streaming query's ``foreach`` function is loaded under (none of Spark's).
FOREACH_EVAL_TYPE = -2
#: The steps of a ``source`` message.
SOURCE_STEPS = (
    "create",
    "plan",
    "read",
    "stream_open",
    "stream_call",
    "stream_rows",
    "stream_read",
    "stream_writer",
    "stream_write",
    "stream_finish",
)


class _Source:
    """A loaded Python data source: its class, unpickled by each ``create``, so a failure is that step's."""

    def __init__(self, command: bytes, python_ver: str) -> None:
        self.command = command
        self.python_ver = python_ver

    def load(self) -> Any:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        _check_python_version(self.python_ver)
        return cloudpickle.loads(self.command)


#: The most rows of an aggregate's values kept before they are sent, when the task gives no ``max_rows``
#: (Spark's default ``spark.sql.execution.arrow.maxRecordsPerBatch``).
DEFAULT_MAX_ROWS = 10_000
#: The most bytes of batches joined into one result.
MAX_JOINED_BYTES = 16 * 1024 * 1024
#: The most batches joined into one result; it also bounds batches without rows.
MAX_JOINED_BATCHES = 10_000


class _Foreach:
    """A streaming query's ``foreach`` function: Spark Connect's command is ``(func, None, serializer, serializer)``,
    where ``func(partition_id, iterator)`` calls the client's function or writer."""

    def __init__(self, command: bytes, python_ver: str) -> None:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        _check_python_version(python_ver)
        self.func = cloudpickle.loads(command)[0]

    def run(self, frames: Any, batch_id: str) -> None:
        """Calls the function once, as partition 0 of micro-batch ``batch_id``, with every row of ``frames``."""
        import pyarrow as pa
        from pyspark.taskcontext import TaskContext  # ty: ignore[unresolved-import]  # pool workers only

        from krishiv._udf.conversion import ArrowTableToRowsConversion
        from krishiv._udf.pandas_types import from_arrow_schema

        def rows() -> Any:
            while (frame := frames.next())[0] != "end":
                if frame[0] == "batch":
                    batch = frame[2]
                    table = pa.Table.from_batches([batch])
                    yield from ArrowTableToRowsConversion.convert(table, from_arrow_schema(batch.schema))

        context = TaskContext._getOrCreate()
        context._localProperties = {"streaming.sql.batchId": batch_id}
        try:
            for _ in self.func(0, rows()) or ():
                pass
        finally:
            context._localProperties = {}
        # A function that stops early leaves frames unread; the task ends only after the last one.
        while not frames.ended:
            frames.next()


FOREACH_BATCH_EVAL_TYPE = -3


def _rpc(sock: socket.socket, method: str, request: bytes) -> tuple[int, str, bytes]:
    """One Spark Connect call of a ``foreachBatch`` function, answered by the server."""
    fd, length = _write_memfd(memoryview(request))
    try:
        _send(sock, {"t": "rpc", "method": method, "len": length}, [fd])
    finally:
        os.close(fd)
    data, fds, flags, _addr = socket.recv_fds(sock, MAX_MESSAGE, 2)
    try:
        if not data:
            # The server is gone; there is nothing left to answer.
            sys.exit(0)
        if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or len(fds) != 1:
            raise _ProtocolError("a truncated rpc_reply")
        msg = json.loads(data)
        if msg.get("t") != "rpc_reply":
            raise _ProtocolError(f"expected rpc_reply, got {msg.get('t')!r}")
        length = int(msg["len"])
        body = _read_memfd(fds[0], length).to_pybytes() if length else b""
        return int(msg["code"]), str(msg.get("message") or ""), body
    finally:
        for fd in fds:
            os.close(fd)


def _wait_next(sock: socket.socket, inside: str) -> None:
    """Waits for the server's ``next``, its answer to a ``result`` sent ``inside`` a task or a read."""
    data, fds, flags, _addr = socket.recv_fds(sock, MAX_MESSAGE, 1)
    for extra in fds:
        os.close(extra)
    if not data:
        raise _ProtocolError(f"the server closed the socket inside {inside}")
    try:
        kind = json.loads(data)["t"]
    except (ValueError, KeyError, TypeError) as e:
        raise _ProtocolError(f"unreadable message inside {inside}: {e}") from None
    if kind != "next" or fds or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
        raise _ProtocolError(f"unexpected message {kind!r} inside {inside}")


class _Results:
    """A task's results on their way to the server. With ``join``, for the kinds that yield a batch per group
    or per input row (grouped aggregates, table functions), the rows are kept and sent together before the
    worker next asks for a frame (or ends); other kinds' batches go at once, so a map's output streams while
    its input does.

    ``max_rows``, :data:`MAX_JOINED_BYTES` and :data:`MAX_JOINED_BATCHES` bound one joined result; a batch that
    reaches a limit by itself goes alone, at once.

    A batch that waits is a copy: the function may write to its buffers again after the ``yield``, and a small
    slice would keep the whole of them in memory.

    A result's descriptor stays in flight until the server reads it, so each is sent only after the server
    answered the one before (:meth:`settle`)."""

    def __init__(self, sock: socket.socket, max_rows: int, join: bool) -> None:
        self.sock = sock
        self.max_rows = max_rows if max_rows > 0 else DEFAULT_MAX_ROWS
        self.join = join
        self.pending: list[Any] = []
        self.rows = 0
        self.bytes = 0
        #: Whether the server still has to answer the last result.
        self.unanswered = False

    def add(self, batch: Any) -> None:
        import pyarrow as pa

        # `nbytes` is what the stream writes: a slice's own part, but every data buffer of a view column.
        if not self.join or batch.num_rows >= self.max_rows or batch.nbytes >= MAX_JOINED_BYTES:
            self.flush()
            self.send("result", batch)
            return
        data = _stream(batch)
        if self.rows + batch.num_rows > self.max_rows or self.bytes + data.size > MAX_JOINED_BYTES:
            self.flush()
        self.pending.append(pa.ipc.open_stream(data).read_next_batch())
        self.rows += batch.num_rows
        self.bytes += data.size
        if self.rows >= self.max_rows or self.bytes >= MAX_JOINED_BYTES or len(self.pending) >= MAX_JOINED_BATCHES:
            self.flush()

    def flush(self) -> None:
        from krishiv._udf.relations import _concat_batches

        if not self.pending:
            return
        batch = self.pending[0] if len(self.pending) == 1 else _concat_batches(self.pending)
        self.pending = []
        self.rows = 0
        self.bytes = 0
        self.send("result", batch)

    def send(self, kind: str, batch: Any) -> None:
        """Sends ``batch`` once the server took the one before; does not wait for its own answer."""
        fd, length = _write_batch(batch)
        try:
            self.settle()
            _send(self.sock, {"t": kind, "len": length}, [fd])
        finally:
            os.close(fd)
        self.unanswered = True

    def settle(self) -> None:
        """Reads the server's answer to the last result, if it is still to come."""
        if self.unanswered:
            self.unanswered = False
            _wait_next(self.sock, "a task")

    @contextlib.contextmanager
    def task(self) -> Generator[None]:
        """Runs a task's body: its last results are sent and answered at the end, and after an error of the
        UDF the last answer is read, so that the worker stays in step."""
        try:
            yield
            self.flush()
        except _ProtocolError:
            raise
        except BaseException:
            self.settle()
            raise
        self.settle()


class _Frames:
    """A task's input, asked for frame by frame (``relations.FrameSource``)."""

    def __init__(self, sock: socket.socket, results: _Results) -> None:
        self.sock = sock
        self.results = results
        self.ended = False

    def next(self) -> tuple[Any, ...]:
        if self.ended:
            raise _ProtocolError("a frame asked for after the end")
        self.results.flush()
        self.results.settle()
        kind, msg, batch = _ask(self.sock, {"t": "want"})
        if kind == "frame" and batch is not None:
            return ("batch", int(msg["side"]), batch)
        if kind in ("end_group", "end") and batch is None:
            self.ended = kind == "end"
            return (kind,)
        raise _ProtocolError(f"unexpected frame {kind!r} with {0 if batch is None else 1} descriptors")


def _ask(sock: socket.socket, request: dict[str, Any]) -> tuple[str, dict[str, Any], Any]:
    """Sends ``request`` inside a task; the answer's kind, the answer and its batch (None without a descriptor)."""
    _send(sock, request)
    data, fds, flags, _addr = socket.recv_fds(sock, MAX_MESSAGE, 2)
    try:
        if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
            raise _ProtocolError("a frame or its descriptor was truncated")
        if not data:
            raise _ProtocolError("the server closed the socket inside a task")
        if len(fds) > 1:
            raise _ProtocolError(f"a frame with {len(fds)} descriptors")
        try:
            msg = json.loads(data)
            kind = str(msg["t"])
            length = int(msg["len"]) if fds else 0
        except (ValueError, KeyError, TypeError) as e:
            raise _ProtocolError(f"unreadable frame: {e}") from None
        return kind, msg, _read_batch(fds[0], length) if fds else None
    finally:
        for fd in fds:
            os.close(fd)


class _Calls:
    """The calls of a stateful task (``stateful.Calls``)."""

    def __init__(self, sock: socket.socket, max_rows: int) -> None:
        self.sock = sock
        self.results = _Results(sock, max_rows, join=True)

    def next_call(self) -> dict[str, Any] | None:
        self.results.settle()
        kind, call, keys = _ask(self.sock, {"t": "want"})
        if kind == "end" and keys is None:
            return None
        if kind != "call":
            raise _ProtocolError(f"unexpected frame {kind!r} between calls")
        call["keys"] = keys
        return call

    def rows(self) -> Any | None:
        self.results.flush()
        self.results.settle()
        kind, _msg, batch = _ask(self.sock, {"t": "want"})
        if kind == "frame" and batch is not None:
            return batch
        if kind == "end" and batch is None:
            return None
        raise _ProtocolError(f"unexpected frame {kind!r} for a call's rows")

    def states(self, start: int) -> Any:
        self.results.flush()
        self.results.settle()
        kind, _msg, batch = _ask(self.sock, {"t": "want_state", "from": start})
        if kind != "states" or batch is None:
            raise _ProtocolError(f"unexpected frame {kind!r} for group states")
        return batch

    def changes(self, batch: Any) -> None:
        self.results.flush()
        self.results.send("state", batch)

    def result(self, batch: Any) -> None:
        self.results.add(batch)

    def finished(self) -> None:
        self.results.flush()
        self.results.settle()
        _send(self.sock, {"t": "finished"})


class _Worker:
    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.udfs: dict[int, Any] = {}
        #: The planning reader of a streaming query (``stream_source.Planner``), while the server holds this worker.
        self.planner: Any = None

    def load_udf(self, msg: dict[str, Any], fd: int) -> None:
        from pyspark import cloudpickle  # ty: ignore[unresolved-import]  # pool workers only

        from krishiv._udf.relations import RELATION_EVAL_TYPES
        from krishiv._udf.stateful import EVAL_TYPES as STATEFUL_EVAL_TYPES
        from krishiv._udf.stateful import Stateful
        from krishiv._udf.worker import make_wrapper

        command = _read_memfd(fd, int(msg["len"])).to_pybytes()
        eval_type = int(msg["eval_type"])
        if eval_type == SOURCE_EVAL_TYPE:
            self.udfs[int(msg["id"])] = _Source(command, str(msg["python_ver"]))
            return
        if eval_type == FOREACH_EVAL_TYPE:
            self.udfs[int(msg["id"])] = _Foreach(command, str(msg["python_ver"]))
            return
        if eval_type == FOREACH_BATCH_EVAL_TYPE:
            from krishiv._udf.foreach_batch import ForeachBatch

            _check_python_version(str(msg["python_ver"]))
            self.udfs[int(msg["id"])] = ForeachBatch(command)
            return
        _check_python_version(str(msg["python_ver"]))
        from krishiv._udf.udtf import UDTF_EVAL_TYPES

        if eval_type in UDTF_EVAL_TYPES:
            # A UDTF's command is its class alone (Spark Connect's `PythonUDTF.command`).
            self.udfs[int(msg["id"])] = _Udtf(command, eval_type)
            return
        if eval_type in STATEFUL_EVAL_TYPES:
            self.udfs[int(msg["id"])] = Stateful(command, eval_type)
            return
        func, return_type = cloudpickle.loads(command)
        if eval_type in RELATION_EVAL_TYPES:
            self.udfs[int(msg["id"])] = _Relation(func, return_type, eval_type)
        else:
            self.udfs[int(msg["id"])] = make_wrapper(func, eval_type, return_type)

    def run_batch(self, msg: dict[str, Any], fd: int) -> tuple[int, int]:
        """Runs one batch; returns a memfd holding the result stream and its length."""
        import pyarrow as pa

        from krishiv._udf._host import set_runner_conf
        from krishiv._udf.foreach_batch import ForeachBatch
        from krishiv._udf.stateful import Stateful

        wrapper = self.udfs[int(msg["udf"])]
        if isinstance(wrapper, (_Relation, _Udtf, _Source, _Foreach, ForeachBatch, Stateful)):
            raise _ProtocolError("a batch for a relation UDF")
        batch = _read_batch(fd, int(msg["len"]))
        set_runner_conf(dict(msg.get("conf") or {}))
        result = wrapper(*batch.columns)
        return _write_batch(pa.RecordBatch.from_arrays([result], names=["_0"]))

    def run_task(self, msg: dict[str, Any], fd: int | None) -> None:
        """Runs one relation task to its ``done`` (see the module doc; ``fd`` holds a UDTF's call); a UDF error
        propagates, with the worker still in step (it sends nothing until the server's next message)."""
        from krishiv._udf._host import set_runner_conf
        from krishiv._udf.foreach_batch import ForeachBatch
        from krishiv._udf.relations import AGGREGATE_EVAL_TYPES
        from krishiv._udf.udtf import UDTF_EVAL_TYPES, UdtfCall, make_udtf_runner

        relation = self.udfs[int(msg["udf"])]
        if isinstance(relation, ForeachBatch):
            from krishiv._udf.foreach_batch import BATCH_ID, FRAME_ID, SESSION_ID

            conf = dict(msg.get("conf") or {})
            call = {key: conf.pop(key) for key in (BATCH_ID, SESSION_ID, FRAME_ID)}
            set_runner_conf(conf)
            relation.run(call, lambda method, request: _rpc(self.sock, method, request))
            _send(self.sock, {"t": "done"})
            return
        if isinstance(relation, _Foreach):
            conf = dict(msg.get("conf") or {})
            batch_id = str(conf.pop("streaming.sql.batchId", ""))
            set_runner_conf(conf)
            results = _Results(self.sock, 0, join=False)
            with results.task():
                relation.run(_Frames(self.sock, results), batch_id)
            _send(self.sock, {"t": "done"})
            return
        if isinstance(relation, _Udtf):
            eval_type = int(msg.get("eval_type") or relation.eval_type)
            if eval_type != relation.eval_type or fd is None:
                raise _ProtocolError(f"a task of eval type {eval_type} for a UDTF of eval type {relation.eval_type}")
            try:
                call = json.loads(_read_memfd(fd, int(msg["udtf_len"])).to_pybytes())
            except ValueError as e:
                raise _ProtocolError(f"an unreadable UDTF call: {e}") from None
            if not isinstance(call, dict):
                raise _ProtocolError("a UDTF call that is not a JSON object")
            runner = make_udtf_runner(relation.handler(), eval_type, UdtfCall.of(call))
        elif isinstance(relation, _Relation):
            eval_type = int(msg.get("eval_type") or relation.eval_type)
            runner = relation.runner(eval_type)
        else:
            raise _ProtocolError("a task for a scalar UDF")
        if fd is not None and not isinstance(relation, _Udtf):
            raise _ProtocolError("a task with a UDTF call for a UDF that is not a table function")
        set_runner_conf(dict(msg.get("conf") or {}))
        join = eval_type in AGGREGATE_EVAL_TYPES or eval_type in UDTF_EVAL_TYPES
        results = _Results(self.sock, int(msg.get("max_rows") or 0), join)
        frames = _Frames(self.sock, results)
        with results.task():
            for batch in runner(frames, int(msg["key_count"]), int(msg["arity"])):
                results.add(batch)
        _send(self.sock, {"t": "done"})

    def run_stateful(self, msg: dict[str, Any], spec_fd: int, state_fd: int) -> None:
        """Runs one stateful task to its ``done``; a UDF error propagates as in :meth:`run_task`."""
        from krishiv._udf import stateful
        from krishiv._udf._host import set_runner_conf

        udf = self.udfs[int(msg["udf"])]
        if not isinstance(udf, stateful.Stateful):
            raise _ProtocolError("a stateful task for a UDF that is not stateful")
        try:
            spec = json.loads(_read_memfd(spec_fd, int(msg["len"])).to_pybytes())
        except ValueError as e:
            raise _ProtocolError(f"an unreadable stateful task: {e}") from None
        if not isinstance(spec, dict):
            raise _ProtocolError("a stateful task that is not a JSON object")
        set_runner_conf(dict(msg.get("conf") or {}))
        max_rows = int(msg.get("max_rows") or 0)
        calls = _Calls(self.sock, max_rows)
        with calls.results.task():
            stateful.run(udf, spec, state_fd, calls, max_rows)
        _send(self.sock, {"t": "done"})

    def analyze(self, msg: dict[str, Any], fd: int) -> tuple[int, int]:
        """Runs a loaded UDTF's ``analyze`` (``udtf.analyze_udtf``) over the call in memfd ``fd``; returns a
        memfd holding the result as JSON and its length. A result over the server's ``max`` raises, as a
        Python error (the server's analyze class)."""
        from krishiv._udf.udtf import ANALYZE_METADATA, analyze_udtf

        udtf = self.udfs[int(msg["udf"])]
        if not isinstance(udtf, _Udtf):
            raise _ProtocolError("an analyze for a UDF that is not a table function")
        values = _read_batch(fd, int(msg["len"]))
        try:
            call = json.loads((values.schema.metadata or {})[ANALYZE_METADATA])
            name, args = str(call["name"]), list(call["args"])
        except (KeyError, TypeError, ValueError) as e:
            raise _ProtocolError(f"an unreadable analyze call: {e!r}") from None
        result = analyze_udtf(udtf.handler(), name, args, values)
        data = json.dumps(result, separators=(",", ":")).encode()
        limit = int(msg.get("max") or 0)
        if limit and len(data) > limit:
            from krishiv._udf._host import PySparkValueError

            raise PySparkValueError(f"the analyze result of {len(data)} bytes is over the limit of {limit} bytes")
        return _write_memfd(memoryview(data))

    def source(self, msg: dict[str, Any], fd: int) -> tuple[int, int, int] | None:
        """Runs one step of a loaded Python data source (``source.py``); returns a memfd holding the answer's
        bytes, then its JSON, and the length of each. A ``read`` sends its batches itself and returns ``None``."""
        from krishiv._udf import source as steps
        from krishiv._udf._host import set_runner_conf

        step = msg.get("step")
        try:
            loaded = self.udfs[int(msg["udf"])]
            blob_len, length = int(msg["blob"]), int(msg["len"])
        except (KeyError, TypeError, ValueError) as e:
            raise _ProtocolError(f"an unreadable data source message: {e!r}") from None
        if not isinstance(loaded, _Source) or step not in SOURCE_STEPS:
            raise _ProtocolError(f"step {step!r} of a UDF that is not a data source, or no step of one")
        data = _read_memfd(fd, blob_len + length)
        try:
            request = json.loads(data.slice(blob_len).to_pybytes())
            conf = {str(k): str(v) for k, v in request["conf"].items()}
        except (AttributeError, KeyError, TypeError, ValueError) as e:
            raise _ProtocolError(f"an unreadable data source request: {e!r}") from None
        set_runner_conf(conf)
        blob = data.slice(0, blob_len).to_pybytes()
        if step.startswith("stream_"):
            from krishiv._udf import stream_sink as sinks
            from krishiv._udf import stream_source as streams

            if step in ("stream_call", "stream_rows") and self.planner is None:
                raise _ProtocolError(f"step {step!r} without an open stream reader")
        batches = None
        if step == "read":
            batches = steps.read(blob, request)
        elif step == "stream_read":
            batches = streams.read(blob, request)
        elif step == "stream_rows":
            batches = self.planner.rows(request)
        if batches is not None:
            for batch in batches:
                self._send_partition_batch(batch)
            _send(self.sock, {"t": "done"})
            return None
        if step == "create":
            answer, made = steps.create(loaded.load, request)
        elif step == "plan":
            answer, made = steps.plan(blob, request)
        elif step == "stream_open":
            self.planner = streams.Planner(blob, request)
            answer, made = {}, b""
        elif step == "stream_writer":
            answer, made = {}, sinks.make(blob, request)
        elif step == "stream_write":
            # The writer sends no batches of its own, so nothing waits in these results.
            frames = _Frames(self.sock, _Results(self.sock, 0, False))
            answer, made = {}, sinks.write(blob, request, frames.next)
        elif step == "stream_finish":
            sinks.finish(blob, request)
            answer, made = {}, b""
        else:
            answer, made = self.planner.call(request)
        text = json.dumps(answer, separators=(",", ":")).encode()
        result_fd, _ = _write_memfd(memoryview(made + text))
        return result_fd, len(made), len(text)

    def _send_partition_batch(self, batch: Any) -> None:
        """Sends one batch of a partition and waits until the server asks for the next."""
        result_fd, length = _write_batch(batch)
        try:
            _send(self.sock, {"t": "result", "len": length}, [result_fd])
        finally:
            os.close(result_fd)
        _wait_next(self.sock, "a read")

    def serve_source(self, msg: dict[str, Any], fd: int) -> bool:
        """Answers a ``source`` message; whether the worker can go on."""
        from krishiv._udf.source import SourceError
        from krishiv._udf.stream_source import StreamError

        try:
            answer = self.source(msg, fd)
        except _ProtocolError as e:
            _error(self.sock, "protocol", str(e))
            return False
        except SourceError as e:
            _error(self.sock, "python", _traceback(e.__cause__ or e), action=e.step[0], type=e.step[1])
            return True
        except StreamError as e:
            self.planner = None
            _error(self.sock, "python", _traceback(e.__cause__ or e), action=e.action)
            return True
        except BaseException as e:  # a read's user code; Spark reports `SystemExit` too
            _error(self.sock, "python", _traceback(e))
            return True
        if answer is None:
            return True
        result_fd, blob_len, length = answer
        try:
            _send(self.sock, {"t": "sourced", "blob": blob_len, "len": length}, [result_fd])
        finally:
            os.close(result_fd)
        return True

    def serve(self) -> None:
        while True:
            data, fds, flags, _addr = socket.recv_fds(self.sock, MAX_MESSAGE, 4)
            if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC):
                for fd in fds:
                    os.close(fd)
                _error(self.sock, "protocol", "a message or its descriptors were truncated")
                return
            if not data:
                return  # EOF: the server is done with this worker
            try:
                msg = json.loads(data)
                kind = msg["t"]
                wanted = int("udtf_len" in msg) if kind == "task" else 2 if kind == "stateful" else 1
                known = kind in ("udf", "batch", "task", "analyze", "source", "stateful")
                if not known or len(fds) != wanted:
                    for fd in fds:
                        os.close(fd)
                    _error(self.sock, "protocol", f"unexpected message {kind!r} with {len(fds)} descriptors")
                    return
            except (ValueError, KeyError, TypeError) as e:
                for fd in fds:
                    os.close(fd)
                _error(self.sock, "protocol", f"unreadable message: {e}")
                return
            if kind == "source":
                try:
                    if not self.serve_source(msg, fds[0]):
                        return
                finally:
                    os.close(fds[0])
                continue
            if kind == "analyze":
                try:
                    result_fd, length = self.analyze(msg, fds[0])
                except _ProtocolError as e:
                    _error(self.sock, "protocol", str(e))
                    return
                except BaseException as e:  # Spark's `worker_run` reports every exception, `SystemExit` too
                    _error(self.sock, "python", _traceback(e))
                    continue
                finally:
                    os.close(fds[0])
                try:
                    _send(self.sock, {"t": "analyzed", "len": length}, [result_fd])
                finally:
                    os.close(result_fd)
                continue
            if kind in ("task", "stateful"):
                try:
                    if kind == "stateful":
                        self.run_stateful(msg, fds[0], fds[1])
                    else:
                        self.run_task(msg, fds[0] if fds else None)
                except _ProtocolError as e:
                    _error(self.sock, "protocol", str(e))
                    return
                except Exception as e:
                    from krishiv._udf.relations import FrameError
                    from krishiv._udf.udtf import SparkJvmError

                    if isinstance(e, FrameError):
                        _error(self.sock, "protocol", str(e))
                        return
                    if isinstance(e, SparkJvmError):
                        _error(self.sock, "spark", json.dumps({"class": e.condition, "parameters": e.parameters}))
                    else:
                        _error(self.sock, "python", _traceback(e))
                finally:
                    for fd in fds:
                        os.close(fd)
                continue
            fd = fds[0]
            try:
                if kind == "udf":
                    self.load_udf(msg, fd)
                    _send(self.sock, {"t": "ready"})
                else:
                    result_fd, length = self.run_batch(msg, fd)
                    try:
                        _send(self.sock, {"t": "result", "len": length}, [result_fd])
                    finally:
                        os.close(result_fd)
            except Exception as e:  # every UDF failure goes back to the server
                _error(self.sock, "python", _traceback(e))
            finally:
                os.close(fd)


def _add_paths(paths: list[str]) -> None:
    """The session's artifact paths on ``sys.path``: each at index 1, in order, once (``worker_util.py:59-65``
    ``add_path`` and ``setup_spark_files``, v4.2.0), after the worker's own modules are imported, as Spark adds
    them after its worker started."""
    import importlib

    changed = False
    for path in paths:
        if path not in sys.path:
            sys.path.insert(1, path)
            changed = True
    if changed:
        importlib.invalidate_caches()


def main(sock: socket.socket | None = None, paths: list[str] | None = None) -> None:
    """The worker's entry: greets the server over ``sock`` (the worker's stdin when not given), then serves
    ``udf`` and ``batch`` messages until EOF. ``paths`` are the session's artifact paths."""
    if sock is None:
        sock = socket.socket(fileno=0)
    try:
        import pyarrow
        import pyspark  # ty: ignore[unresolved-import]  # pool workers only

        import krishiv._udf.relations  # fail at start, not at the first task
        import krishiv._udf.stateful  # fail at start, not at the first stateful task
        import krishiv._udf.udtf  # fail at start, not at the first UDTF
        import krishiv._udf.worker  # noqa: F401  # fail at start, not at the first batch
    except Exception as e:  # a missing package is reported to the server, then the worker exits
        _error(sock, "python", _traceback(e))
        sys.exit(1)
    _add_paths(list(paths or []))
    _send(
        sock,
        {
            "t": "hello",
            "wire": WIRE,
            "python": ".".join(str(n) for n in sys.version_info[:3]),
            "pyspark": pyspark.__version__,
            "pyarrow": pyarrow.__version__,
        },
    )
    _Worker(sock).serve()
