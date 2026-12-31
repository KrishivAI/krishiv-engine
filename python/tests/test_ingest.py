# SPDX-License-Identifier: Apache-2.0
"""The push ingest client against a Flight server that keeps the protocol's rules and can fail."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pytest
from pyarrow import flight

from krishiv import ingest
from krishiv.ingest import IngestException, IngestStream, open_stream

SCHEMA = pa.schema([("id", pa.int64())])


def rows(*ids: int) -> pa.RecordBatch:
    return pa.record_batch([pa.array(ids, pa.int64())], schema=SCHEMA)


def _fields(data: Any) -> dict[int, Any]:
    return dict(ingest._fields(data))


class Table(flight.FlightServerBase):
    """A server with one table. It commits after each batch unless ``group`` is larger."""

    def __init__(self) -> None:
        super().__init__("grpc://127.0.0.1:0")
        self.ids: list[int] = []
        self.mark: int | None = None
        self.group = 1
        self.starts: list[int] = []
        self.commands: list[dict[int, int | bytes]] = []
        self.gate = threading.Event()
        self.gate.set()
        self.before_commit: list[Callable[[], None]] = []
        self.before_answer: list[Callable[[], None]] = []
        self.at_open: list[Callable[[], None]] = []
        self.after_answer: list[Callable[[], None]] = []
        self.at_gate = threading.Event()

    def do_put(self, context, descriptor, reader, writer) -> None:
        any_message = _fields(descriptor.command)
        assert any_message[1] == b"type.googleapis.com/krishiv.ingest.v1.OpenStream"
        command = _fields(any_message[2])
        self.commands.append(command)
        self.starts.append(command[5])
        if self.at_open:
            self.at_open.pop(0)()
        if command[5] == 2 and self.mark is None:
            raise flight.FlightServerError("[KRISHIV_INGEST_MARK_LOST] No offset. SQLSTATE: 55000")
        opened = b"" if self.mark is None else ingest._number(1, self.mark)
        writer.write(ingest._bytes(1, opened + ingest._number(2, 5000)))
        last: int | None = self.mark
        staged: list[int] = []
        count = 0
        while True:
            try:
                chunk = reader.read_chunk()
            except StopIteration:
                break
            offsets = _fields(chunk.app_metadata.to_pybytes())
            assert offsets.get(1) == last, "prev is the last offset of the batch before"
            last = offsets[2]
            staged += chunk.data.column(0).to_pylist()
            count += 1
            if count % self.group == 0:
                self.commit(writer, staged, last)
                staged = []
        if staged:
            self.commit(writer, staged, last)

    def commit(self, writer, staged: list[int], last: int | None) -> None:
        assert last is not None
        self.at_gate.set()
        self.gate.wait(20)
        if self.before_commit:
            self.before_commit.pop(0)()
        self.ids += staged
        self.mark = last
        if self.before_answer:
            self.before_answer.pop(0)()
        writer.write(ingest._bytes(2, ingest._number(1, last) + ingest._number(2, len(staged))))
        if self.after_answer:
            self.after_answer.pop(0)()


def fail(message: str, kind: type[Exception] = flight.FlightServerError) -> Callable[[], None]:
    def raise_it() -> None:
        raise kind(message)

    return raise_it


@pytest.fixture
def table() -> Iterator[Table]:
    with Table() as server:
        yield server
        server.gate.set()


def connect(table: Table, **given: Any) -> IngestStream:
    options: dict[str, Any] = {"table": "t", "stream_id": "s", "schema": SCHEMA, "retry_timeout": 20.0, **given}
    return open_stream(f"grpc://127.0.0.1:{table.port}", **options)


def test_rows_and_offsets_arrive_in_order(table: Table) -> None:
    with connect(table, catalog="c", database="d", linger=1.5) as stream:
        assert stream.committed is None
        for i in range(50):
            stream.append(rows(2 * i, 2 * i + 1), 2 * i + 1)
    assert table.ids == list(range(100))
    assert stream.committed == table.mark == 99
    assert table.commands == [{1: b"c", 2: b"d", 3: b"t", 4: b"s", 5: 1, 6: 1500}]


def test_close_commits_what_is_staged(table: Table) -> None:
    table.group = 1000
    stream = connect(table)
    stream.append(rows(1), 0)
    stream.append(pa.table({"id": [2, 3]}, schema=SCHEMA), 2)
    stream.close()
    stream.close()
    assert table.ids == [1, 2, 3]
    with pytest.raises(ValueError, match="closed"):
        stream.append(rows(4), 3)


def test_flush_waits_for_the_commit(table: Table) -> None:
    with connect(table) as stream:
        stream.flush()
        table.gate.clear()
        stream.append(rows(1), 1)
        with pytest.raises(TimeoutError):
            stream.flush(timeout=0.1)
        assert stream.committed is None
        table.gate.set()
        stream.flush(timeout=20)
        assert stream.committed == 1


@pytest.mark.parametrize(
    "message",
    [
        "connection reset",
        "[X] outcome unknown SQLSTATE: 40003",
        "[KRISHIV_SERVER_DRAINING] The server is shutting down. SQLSTATE: 08004",
    ],
)
@pytest.mark.parametrize("landed", [False, True], ids=["before the commit", "after the commit"])
def test_a_failure_around_the_commit_never_loses_or_doubles_rows(table: Table, landed: bool, message: str) -> None:
    kind = flight.FlightUnavailableError if message.startswith("connection") else flight.FlightServerError
    with connect(table) as stream:
        for i in range(30):
            if i in (5, 6, 20):
                (table.before_answer if landed else table.before_commit).append(fail(message, kind))
            stream.append(rows(i), i)
    assert table.ids == list(range(30))
    assert len(table.starts) > 1


def test_the_stream_is_resumed_once_the_table_has_its_offset(table: Table) -> None:
    with connect(table) as stream:
        stream.append(rows(1), 1)
        stream.flush(20)
        table.before_commit.append(fail("gone", flight.FlightUnavailableError))
        stream.append(rows(2), 2)
    assert table.starts == [1, 2]
    assert table.ids == [1, 2]


def test_a_restarted_producer_goes_on_after_the_committed_offset(table: Table) -> None:
    table.mark, table.ids = 7, [7]
    with connect(table, resume=True) as stream:
        assert stream.committed == 7
        for i in range(5, 10):
            stream.append(rows(i), i)
    assert table.ids == [7, 8, 9]


def test_a_silent_server_after_an_idle_end_gets_one_retry_time(table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    ended, answer = threading.Event(), threading.Event()
    can_try_again = ingest._can_try_again

    def seen(error: BaseException) -> bool:
        ended.set()
        return can_try_again(error)

    monkeypatch.setattr(ingest, "_can_try_again", seen)
    stream = connect(table, retry_timeout=1.0)
    times: list[float] = []
    open_call = stream._open

    def timed(start: int, timeout: float) -> Any:
        times.append(timeout)
        return open_call(start, timeout)

    stream._open = timed  # ty: ignore[invalid-assignment]
    table.after_answer.append(fail("[KRISHIV_INGEST_IDLE] No batch. SQLSTATE: HY008"))
    stream.append(rows(1), 1)
    stream.flush(20)
    assert ended.wait(20)
    table.at_open += [lambda: answer.wait(60)] * 5
    stream.append(rows(2), 2)
    try:
        with pytest.raises(Exception, match="did not answer"):
            stream.flush(20)
    finally:
        answer.set()
    assert sum(times) < 1.5
    assert table.ids == [1]


def test_an_idle_call_is_opened_again_only_for_new_rows(table: Table, monkeypatch: pytest.MonkeyPatch) -> None:
    ended = threading.Event()
    waiting = threading.Event()
    decided: list[bool] = []
    can_try_again = ingest._can_try_again

    def seen(error: BaseException) -> bool:
        decided.append(can_try_again(error))
        return decided[-1]

    monkeypatch.setattr(ingest, "_can_try_again", seen)

    def idle() -> None:
        ended.set()
        raise flight.FlightServerError("[KRISHIV_INGEST_IDLE] No batch. SQLSTATE: HY008")

    with connect(table) as stream:
        wait = stream._changed.wait

        def sleeps(timeout: float | None = None) -> bool:
            # The sender's first wait without a limit after its decision. A client that opened a
            # call at once would get here too, but only after the server had counted the call.
            if decided and timeout is None and threading.current_thread().name == "krishiv-ingest":
                waiting.set()
            return wait(timeout)

        stream._changed.wait = sleeps  # ty: ignore[invalid-assignment]
        table.after_answer.append(idle)
        stream.append(rows(1), 1)
        stream.flush(20)
        assert ended.wait(20)
        assert waiting.wait(20)
        assert decided == [True]
        assert table.starts == [1]
        stream.append(rows(2), 2)
        stream.flush(20)
        assert table.starts == [1, 2]
    assert table.ids == [1, 2]


@pytest.mark.parametrize(
    ("condition", "state"),
    [("KRISHIV_INGEST_FENCED", "55000"), ("CAST_OVERFLOW_IN_TABLE_INSERT", "22003")],
)
def test_an_error_that_would_repeat_is_raised(table: Table, condition: str, state: str) -> None:
    stream = connect(table)
    table.before_commit.append(fail(f"[{condition}] No. SQLSTATE: {state}"))
    stream.append(rows(1), 1)
    with pytest.raises(IngestException, match="No") as raised:
        stream.flush(20)
    assert raised.value.getCondition() == condition
    assert raised.value.getSqlState() == state
    with pytest.raises(IngestException):
        stream.append(rows(2), 2)
    with pytest.raises(IngestException):
        stream.close()
    assert table.starts == [1]


@pytest.mark.parametrize("mark", [None, 0, 99])
def test_an_offset_the_stream_did_not_write_ends_it(table: Table, mark: int | None) -> None:
    stream = connect(table)
    stream.append(rows(1), 1)
    stream.flush(20)

    def moved() -> None:
        table.mark = mark
        raise flight.FlightUnavailableError("gone")

    table.before_commit.append(moved)
    stream.append(rows(2), 2)
    with pytest.raises(IngestException) as raised:
        stream.close()
    expected = "KRISHIV_INGEST_MARK_LOST" if mark is None else "KRISHIV_INGEST_FENCED"
    assert raised.value.getCondition() == expected
    assert table.ids == [1]


def test_the_retry_ends_after_its_time(table: Table) -> None:
    stream = connect(table, retry_timeout=0.3)
    table.before_commit += [fail("gone", flight.FlightUnavailableError)] * 50
    stream.append(rows(1), 1)
    with pytest.raises(IngestException, match="gone"):
        stream.flush(20)


def test_a_reconnect_without_an_answer_ends_with_the_retry_time(table: Table) -> None:
    answer = threading.Event()
    stream = connect(table, retry_timeout=0.5)
    table.at_open.append(lambda: answer.wait(60))
    table.before_commit.append(fail("gone", flight.FlightUnavailableError))
    stream.append(rows(1), 1)
    try:
        with pytest.raises(IngestException, match="gone"):
            stream.flush(20)
    finally:
        answer.set()


def test_the_first_connection_is_not_retried(table: Table) -> None:
    table.at_open.append(fail("[TABLE_OR_VIEW_NOT_FOUND] No t. SQLSTATE: 42P01"))
    with pytest.raises(IngestException) as raised:
        connect(table)
    assert raised.value.getCondition() == "TABLE_OR_VIEW_NOT_FOUND"
    with pytest.raises(IngestException) as raised:
        connect(table, resume=True)
    assert raised.value.getCondition() == "KRISHIV_INGEST_MARK_LOST"


def test_append_waits_while_too_much_is_not_committed(table: Table) -> None:
    table.gate.clear()
    stream = connect(table, max_pending_bytes=20)
    stream.append(rows(1), 1)
    stream.append(rows(2), 2)
    third = threading.Thread(target=stream.append, args=(rows(3), 3))
    full = threading.Event()
    wait = stream._changed.wait

    def seen(timeout: float | None = None) -> bool:
        if threading.current_thread() is third:
            full.set()
        return wait(timeout)

    stream._changed.wait = seen  # ty: ignore[invalid-assignment]
    third.start()
    assert full.wait(20)
    assert third.is_alive()
    table.gate.set()
    third.join(20)
    assert not third.is_alive()
    stream.close()
    assert table.ids == [1, 2, 3]


def test_abort_does_not_wait(table: Table) -> None:
    table.gate.clear()
    stream = connect(table)
    stream.append(rows(1), 1)
    assert table.at_gate.wait(20)
    stream.__exit__(KeyError, KeyError(), None)
    assert table.ids == [], "abort returned while the commit is still held"
    with pytest.raises(ValueError, match="closed"):
        stream.append(rows(2), 2)


def test_wrong_input_is_refused_before_it_is_sent(table: Table) -> None:
    with connect(table) as stream:
        stream.append(rows(1), 5)
        with pytest.raises(ValueError, match="does not follow"):
            stream.append(rows(2), 5)
        with pytest.raises(ValueError, match="between 0"):
            stream.append(rows(2), -1)
        with pytest.raises(TypeError):
            stream.append(rows(2), "6")  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError, match="schema"):
            stream.append(pa.record_batch({"other": [1]}), 6)
        stream.append(rows(), 6)
        stream.append(rows(2), 7)
    assert table.ids == [1, 2]
    with pytest.raises(ValueError, match="database"):
        connect(table, catalog="c")
