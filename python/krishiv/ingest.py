# SPDX-License-Identifier: Apache-2.0
"""Push rows into a Delta or Iceberg table of a running Krishiv server, each row once.

>>> import krishiv.ingest  # doctest: +SKIP
>>> with krishiv.ingest.open_stream(  # doctest: +SKIP
...     "grpc://localhost:15002", table="events", stream_id="orders-0", schema=schema
... ) as stream:
...     for offset, batch in source.read_after(stream.committed):
...         stream.append(batch, offset)

The server writes the rows and the producer's offset in one table commit. The client keeps every
batch until its commit is answered, and sends it again by itself when the connection or the server
goes away. A program that starts again reads :attr:`IngestStream.committed` and goes on after it.

This module needs only pyarrow. It talks Arrow Flight ``DoPut`` with the messages of
``proto/krishiv/ingest/v1/ingest.proto``.
"""

from __future__ import annotations

import contextlib
import random
import re
import threading
import time
from collections import deque
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from types import TracebackType
from typing import Any

import pyarrow as pa

from krishiv.errors import PySparkException

__all__ = ["IngestException", "IngestStream", "open_stream"]

_TYPE_URL = b"type.googleapis.com/krishiv.ingest.v1.OpenStream"
_START_NEW = 1
_START_RESUME = 2
_MAX_OFFSET = (1 << 63) - 1

# Classes after which the same rows can be sent again: the stream is opened anew and the table's
# offset says what is missing. Every other class would fail again, or needs a decision.
_TRY_AGAIN = frozenset(
    {
        "KRISHIV_INGEST_IDLE",
        "KRISHIV_INGEST_LIMIT",
        "KRISHIV_INGEST_TABLE_CHANGED",
        # The server restarts, or another one behind the same address takes the stream.
        "KRISHIV_SERVER_DRAINING",
    }
)
# "Statement completion unknown": the table's offset tells whether the commit landed.
_UNKNOWN_OUTCOME = "40003"

_FIRST_PAUSE = 0.1
_LONGEST_PAUSE = 10.0


class IngestException(PySparkException):
    """An ingest stream ended for a reason that sending again cannot repair.

    ``getCondition()`` is the server's error class, such as ``KRISHIV_INGEST_FENCED`` when another
    program uses the stream id, or ``None`` for a failed connection.
    """


# --- protobuf ------------------------------------------------------------------------------------


def _varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _number(field: int, value: int) -> bytes:
    return _varint(field << 3) + _varint(value)


def _bytes(field: int, value: bytes) -> bytes:
    return _varint(field << 3 | 2) + _varint(len(value)) + value


def _fields(data: bytes) -> Iterator[tuple[int, int | bytes]]:
    """The fields of a message; a fixed-width field comes as its bytes."""
    at = 0

    def varint() -> int:
        nonlocal at
        value = shift = 0
        while True:
            byte = data[at]
            at += 1
            value |= (byte & 0x7F) << shift
            if byte < 0x80:
                return value
            shift += 7

    def take(size: int) -> bytes:
        nonlocal at
        if at + size > len(data):
            raise IndexError
        at += size
        return data[at - size : at]

    while at < len(data):
        key = varint()
        wire = key & 7
        if wire == 0:
            yield key >> 3, varint()
        elif wire == 1:
            yield key >> 3, take(8)
        elif wire == 2:
            yield key >> 3, take(varint())
        elif wire == 5:
            yield key >> 3, take(4)
        else:
            raise ValueError(f"wire type {wire}")


def _open_command(
    catalog: str | None, database: str | None, table: str, stream_id: str, start: int, linger_ms: int | None
) -> bytes:
    message = b""
    if catalog is not None:
        message += _bytes(1, catalog.encode())
    if database is not None:
        message += _bytes(2, database.encode())
    message += _bytes(3, table.encode()) + _bytes(4, stream_id.encode()) + _number(5, start)
    if linger_ms is not None:
        message += _number(6, linger_ms)
    return _bytes(1, _TYPE_URL) + _bytes(2, message)


def _batch_offsets(prev: int | None, last: int) -> bytes:
    return (b"" if prev is None else _number(1, prev)) + _number(2, last)


@dataclass(frozen=True)
class _Opened:
    committed: int | None


@dataclass(frozen=True)
class _Committed:
    offset: int
    rows: int


def _answer(data: bytes) -> _Opened | _Committed | None:
    """One ``StreamAnswer``; ``None`` for an answer this client does not know."""
    try:
        for field, value in _fields(data):
            if field not in (1, 2) or not isinstance(value, bytes):
                continue
            numbers = {f: v for f, v in _fields(value) if isinstance(v, int)}
            if field == 1:
                return _Opened(numbers.get(1))
            return _Committed(numbers.get(1, 0), numbers.get(2, 0))
    except (IndexError, ValueError) as error:
        raise IngestException(f"The server's answer is not one of krishiv.ingest.v1: {error}") from error
    return None


# --- errors --------------------------------------------------------------------------------------


def _translated(error: BaseException) -> IngestException:
    """The Flight error with the error class and SQLSTATE that its message names."""
    if isinstance(error, IngestException):
        return error
    text = str(error)
    # Flight puts its own words around the server's `[CLASS] message SQLSTATE: xxxxx`.
    found = re.search(r"\[([A-Z][A-Z0-9_]*(?:\.[A-Z0-9_]+)*)\] ", text)
    state = re.search(r"SQLSTATE: ([0-9A-Z]{5})", text)
    raised = IngestException(
        text[found.start() :] if found else text,
        errorClass=found.group(1) if found else None,
        sqlState=state.group(1) if state else None,
    )
    raised.__cause__ = error
    return raised


def _can_try_again(error: BaseException) -> bool:
    from pyarrow import flight

    if isinstance(error, flight.FlightUnavailableError):
        return True
    known = _translated(error)
    if known.getCondition() is not None:
        return known.getCondition() in _TRY_AGAIN or known.getSqlState() == _UNKNOWN_OUTCOME
    # A connection that broke has no class. A refused credential or an unknown method has none
    # either, but those are other types.
    return isinstance(
        error, flight.FlightTimedOutError | flight.FlightInternalError | flight.FlightCancelledError | OSError
    )


# --- the stream ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Item:
    batch: pa.RecordBatch
    last: int
    size: int


class _Call:
    """One ``DoPut`` call. Its answers are read on a thread of their own, so neither side waits."""

    def __init__(self, stream: IngestStream, start: int) -> None:
        from pyarrow import flight

        self.stream = stream
        self.opened: _Opened | None = None
        self.ended = False
        self.failure: BaseException | None = None
        self._abandoned = False
        self.sent = 0
        """How many batches at the head of the pending ones this call has sent."""
        descriptor = flight.FlightDescriptor.for_command(stream._command(start))
        self.writer, self.reader = stream._client.do_put(descriptor, stream.schema, stream._options)
        threading.Thread(target=self._read, name="krishiv-ingest-answers", daemon=True).start()

    def _read(self) -> None:
        stream = self.stream
        try:
            while (data := self.reader.read()) is not None:
                answer = _answer(data.to_pybytes())
                with stream._changed:
                    if isinstance(answer, _Opened):
                        self.opened = answer
                    elif isinstance(answer, _Committed):
                        stream._landed(self, answer)
                    stream._changed.notify_all()
        except BaseException as error:  # handed to the sender
            self.failure = error
        with stream._changed:
            self.ended = True
            abandoned = self._abandoned
            stream._changed.notify_all()
        if abandoned:
            self.error()

    def abandon(self) -> None:
        """End a call nobody waits for. pyarrow cannot cancel one, so its thread reads it to its end."""
        with self.stream._changed:
            self._abandoned = True
            ended = self.ended
        if ended:
            self.error()
        else:
            self.done_writing()

    def done_writing(self) -> None:
        # The reason of a failure comes with the end of the call.
        with contextlib.suppress(pa.ArrowException, OSError):
            self.writer.done_writing()

    def error(self) -> BaseException | None:
        """Why the ended call ended; ``None`` when the server ended it in order.

        Closing the writer waits for the reading thread, so this is only for a call with ``ended``.
        """
        try:
            self.writer.close()
        except Exception as error:
            return error
        return self.failure


class IngestStream:
    """An open ingest stream; :func:`open_stream` makes one.

    The methods may be called from any thread, but offsets must grow, so one thread should append.
    Leaving a ``with`` block commits what was appended (:meth:`close`); leaving it with an exception
    ends the stream without waiting (:meth:`abort`).
    """

    def __init__(
        self,
        location: str,
        *,
        table: str,
        stream_id: str,
        schema: pa.Schema,
        catalog: str | None,
        database: str | None,
        token: str | None,
        resume: bool,
        linger: float | None,
        max_pending_bytes: int,
        retry_timeout: float,
        client_options: Mapping[str, Any] | None,
    ) -> None:
        from pyarrow import flight

        if catalog is not None and database is None:
            raise ValueError("a catalog needs a database")
        if max_pending_bytes < 1:
            raise ValueError("max_pending_bytes must be at least 1")
        self.schema = schema
        self.stream_id = stream_id
        self.table = table
        self._target = (catalog, database, table, stream_id)
        self._linger_ms = None if linger is None else round(linger * 1000)
        self._max_pending_bytes = max_pending_bytes
        self._retry_timeout = retry_timeout
        options = dict(client_options or {})
        # Without pings a server that vanished is noticed only by the next batch.
        options["generic_options"] = [
            ("grpc.keepalive_time_ms", 30_000),
            ("grpc.keepalive_timeout_ms", 20_000),
            *options.get("generic_options", []),
        ]
        headers = [] if token is None else [(b"authorization", b"Bearer " + token.encode())]
        self._options = flight.FlightCallOptions(headers=headers)
        self._client = flight.FlightClient(location, **options)

        self._changed = threading.Condition()
        self._pending: deque[_Item] = deque()
        self._pending_bytes = 0
        self._committed: int | None = None
        self._appended: int | None = None
        self._closing = False
        self._aborted = False
        self._done = False
        self._failure: IngestException | None = None

        try:
            call = self._open(_START_RESUME if resume else _START_NEW)
        except Exception as error:
            self._client.close()
            raise _translated(error) from error
        self._appended = self._committed
        threading.Thread(target=self._run, args=(call,), name="krishiv-ingest", daemon=True).start()

    def __repr__(self) -> str:
        return f"<IngestStream {self.stream_id!r} of {self.table!r}, committed {self._committed}>"

    def __enter__(self) -> IngestStream:
        return self

    def __exit__(
        self, kind: type[BaseException] | None, value: BaseException | None, trace: TracebackType | None
    ) -> None:
        if kind is None:
            self.close()
        else:
            self.abort()

    @property
    def committed(self) -> int | None:
        """The last offset the table holds, ``None`` before the first commit.

        Right after :func:`open_stream` it is where the producer goes on: send what follows it.
        """
        with self._changed:
            return self._committed

    def append(self, data: pa.RecordBatch | pa.Table, offset: int) -> None:
        """Send a batch; ``offset`` is the producer's offset of its last row.

        Offsets are whole numbers from 0 that grow from batch to batch. What they count is up to the
        producer (rows, a queue's offsets); the same rows must always have the same offsets. A batch
        at or below the offset the table held when the stream was opened is dropped.

        Returns when the batch is queued, not when it is in the table. It waits while more than
        ``max_pending_bytes`` are not committed. A batch without rows only moves the offset on; the
        table learns of it with the next rows.

        Raises :class:`IngestException` when the stream has failed. The rows after
        :attr:`committed` are then not known to be in the table.
        """
        batch = self._batch(data)
        if isinstance(offset, bool) or not isinstance(offset, int):
            raise TypeError(f"an offset is an int, not {type(offset).__name__}")
        if not 0 <= offset <= _MAX_OFFSET:
            raise ValueError(f"an offset is between 0 and {_MAX_OFFSET}, not {offset}")
        size = batch.nbytes
        with self._changed:
            self._check_open()
            if self._opened_at is not None and offset <= self._opened_at:
                return
            if self._appended is not None and offset <= self._appended:
                raise ValueError(f"the offset {offset} does not follow {self._appended}")
            if batch.num_rows == 0:
                self._appended = offset
                return
            while self._pending and self._pending_bytes + size > self._max_pending_bytes:
                self._changed.wait()
                self._check_open()
            if self._appended is not None and offset <= self._appended:
                raise ValueError(f"the offset {offset} does not follow {self._appended}")
            self._appended = offset
            self._pending.append(_Item(batch, offset, size))
            self._pending_bytes += size
            self._changed.notify_all()

    def flush(self, timeout: float | None = None) -> None:
        """Wait until every row appended so far is in the table.

        The server commits when the stream's ``linger`` has passed or enough bytes are staged; this
        does not make it commit sooner. Raises ``TimeoutError`` after ``timeout`` seconds.
        """
        with self._changed:
            if not self._pending:
                self._raise_failure()
                return
            last = self._pending[-1].last
            arrived = self._changed.wait_for(
                lambda: self._failure is not None or self._done or not self._pending or self._pending[0].last > last,
                timeout,
            )
            self._raise_failure()
            if not arrived:
                raise TimeoutError(f"the rows up to the offset {last} are not committed after {timeout} s")
            if self._pending and self._pending[0].last <= last:
                raise ValueError("the ingest stream was aborted")

    def close(self) -> None:
        """Commit every appended row at once and end the stream. Closing twice does nothing."""
        with self._changed:
            self._closing = True
            self._changed.notify_all()
            self._changed.wait_for(lambda: self._done)
            self._raise_failure()

    def abort(self) -> None:
        """End the stream without waiting. Rows after :attr:`committed` may or may not be written."""
        with self._changed:
            self._closing = self._aborted = True
            self._changed.notify_all()

    # --- the caller's side ---

    def _batch(self, data: pa.RecordBatch | pa.Table) -> pa.RecordBatch:
        if isinstance(data, pa.Table):
            batches = data.combine_chunks().to_batches()
            if len(batches) > 1:
                raise ValueError("the table is too large for one batch; append it in parts with an offset each")
            data = batches[0] if batches else pa.RecordBatch.from_pylist([], schema=data.schema)
        if not isinstance(data, pa.RecordBatch):
            raise TypeError(f"append takes a pyarrow RecordBatch or Table, not {type(data).__name__}")
        if not data.schema.equals(self.schema):
            raise ValueError(f"the batch has the schema\n{data.schema}\nbut the stream was opened with\n{self.schema}")
        return data

    def _raise_failure(self) -> None:
        if self._failure is not None:
            raise self._failure

    def _check_open(self) -> None:
        self._raise_failure()
        if self._closing:
            raise ValueError("the ingest stream is closed")

    # --- the sender's side ---

    def _command(self, start: int) -> bytes:
        return _open_command(*self._target, start, self._linger_ms)

    _opened_at: int | None = None

    def _open(self, start: int, wait: float | None = None) -> _Call:
        """A call the server has answered, with the pending batches behind the table's offset.

        ``wait`` bounds the wait for the answer, in seconds.
        """
        call = _Call(self, start)
        try:
            with self._changed:
                if not self._changed.wait_for(lambda: call.opened is not None or call.ended or self._aborted, wait):
                    raise TimeoutError("The server did not answer the ingest call within the retry timeout")
                if self._aborted:
                    raise IngestException("The ingest stream was aborted")
                if call.opened is not None:
                    self._go_on_after(call.opened.committed)
                    self._changed.notify_all()
                    return call
        except BaseException:
            call.abandon()
            raise
        raise call.error() or IngestException("The server ended the call without an answer")

    def _go_on_after(self, held: int | None) -> None:
        if self._opened_at is None and self._appended is None:
            self._opened_at = self._committed = held
            return
        # Only this stream moves the offset, and always to the end of a batch it sent.
        if held != self._committed and all(item.last != held for item in self._pending):
            raise IngestException(
                f"The table {self.table} holds the offset {held} of the ingest stream {self.stream_id}, which this "
                f"stream did not write (its last committed offset is {self._committed}). Another program uses the "
                "stream id, or the table was changed back.",
                errorClass="KRISHIV_INGEST_FENCED",
                sqlState="55000",
            )
        if held is not None:
            self._advance(held)

    def _landed(self, call: _Call, answer: _Committed) -> None:
        call.sent -= self._advance(answer.offset)

    def _advance(self, offset: int) -> int:
        dropped = 0
        while self._pending and self._pending[0].last <= offset:
            self._pending_bytes -= self._pending.popleft().size
            dropped += 1
        self._committed = offset
        return dropped

    def _run(self, call: _Call) -> None:
        failure: IngestException | None = None
        try:
            self._send_all(call)
        except BaseException as error:  # raised by the caller's next call
            failure = _translated(error)
        with self._changed:
            if not self._aborted:
                self._failure = failure
            self._done = True
            self._changed.notify_all()
        self._client.close()

    def _send_all(self, call: _Call | None) -> None:
        pause = _FIRST_PAUSE
        failed_at: float | None = None
        before = self._committed
        previous: Exception | None = None
        while True:
            try:
                if call is None:
                    left = self._retry_timeout
                    if failed_at is not None:
                        left = max(0.0, left - (time.monotonic() - failed_at))
                    try:
                        call = self._open(_START_NEW if self._committed is None else _START_RESUME, left)
                    except TimeoutError:
                        # Why the stream had to be opened again says more than the silence.
                        if previous is None:
                            raise
                        raise previous from None
                self._send(call)
                with self._changed:
                    ended = call.ended
                if not ended:  # only an aborted stream leaves a call before its end
                    call.abandon()
                    return
                error = call.error()
                if error is not None:
                    raise error
                with self._changed:
                    if self._aborted or (self._closing and not self._pending):
                        return
                raise IngestException("The server ended the call before it committed every row")
            except Exception as error:
                call, previous = None, error
                with self._changed:
                    if self._aborted:
                        return
                    if self._committed != before:
                        before, failed_at, pause = self._committed, None, _FIRST_PAUSE
                    if not self._pending:
                        if not _can_try_again(error):
                            raise
                        # Nothing is missing in the table: open again when there is something to send.
                        self._changed.wait_for(lambda: self._pending or self._closing)
                        if not self._pending:
                            return
                        # The retry timeout covers this first call too, and the idle end is no failure to report.
                        failed_at, pause, previous = time.monotonic(), _FIRST_PAUSE, None
                        continue
                    now = time.monotonic()
                    failed_at = failed_at or now
                    if not _can_try_again(error) or now - failed_at >= self._retry_timeout:
                        raise
                    self._changed.wait_for(lambda: self._aborted, pause * random.uniform(0.5, 1))
                    if self._aborted:
                        return
                pause = min(pause * 2, _LONGEST_PAUSE)

    def _send(self, call: _Call) -> None:
        """Send the pending batches as they come, until the call or the stream ends."""
        with self._changed:
            prev = self._committed
        while True:
            with self._changed:
                self._changed.wait_for(
                    lambda: call.ended or self._aborted or self._closing or call.sent < len(self._pending)
                )
                if call.ended or self._aborted:
                    return
                if call.sent == len(self._pending):
                    break
                item = self._pending[call.sent]
                # Counted before it is written: its commit can be answered before the write returns.
                call.sent += 1
            try:
                call.writer.write_with_metadata(item.batch, pa.py_buffer(_batch_offsets(prev, item.last)))
            except (pa.ArrowException, OSError):
                break  # the reason comes with the end of the call
            prev = item.last
        call.done_writing()
        with self._changed:
            self._changed.wait_for(lambda: call.ended or self._aborted)


def open_stream(
    location: str,
    *,
    table: str,
    stream_id: str,
    schema: pa.Schema,
    catalog: str | None = None,
    database: str | None = None,
    token: str | None = None,
    resume: bool = False,
    linger: float | None = None,
    max_pending_bytes: int = 256 << 20,
    retry_timeout: float = 300.0,
    client_options: Mapping[str, Any] | None = None,
) -> IngestStream:
    """Open an ingest stream into a Delta or Iceberg table that exists.

    ``location`` is the server's Connect port, ``grpc://host:15002`` or ``grpc+tls://host:15002``.
    ``stream_id`` names the producer in the table: 1 to 64 letters, digits, ``_`` and ``-``, used by
    one program at a time. ``schema`` is the pyarrow schema of the batches; its columns are matched to
    the table's by name.

    ``resume=True`` says the stream has written to the table before: the call fails with
    ``KRISHIV_INGEST_MARK_LOST`` when the table has no offset of it, instead of starting over.

    ``linger`` is the longest time in seconds before rows are committed (the server's default is 5,
    at least 1). ``retry_timeout`` is how long the stream tries again without a commit after a
    failure. The first connection is not tried again. ``token`` is sent as a bearer token, in plain
    text with ``grpc://``. ``client_options`` go to :class:`pyarrow.flight.FlightClient`.
    """
    return IngestStream(
        location,
        table=table,
        stream_id=stream_id,
        schema=schema,
        catalog=catalog,
        database=database,
        token=token,
        resume=resume,
        linger=linger,
        max_pending_bytes=max_pending_bytes,
        retry_timeout=retry_timeout,
        client_options=client_options,
    )
