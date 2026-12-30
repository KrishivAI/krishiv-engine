# SPDX-License-Identifier: Apache-2.0
"""``StreamingQuery`` and ``StreamingQueryManager`` (``spark.streams``)."""

from __future__ import annotations

import atexit
import contextlib
import threading
import uuid
from typing import TYPE_CHECKING, Any

from krishiv.errors import (
    IllegalArgumentException,
    PySparkValueError,
    StreamingQueryException,
    not_implemented,
)
from krishiv.sql.streaming.listener import StreamingQueryListener, StreamingQueryProgress

if TYPE_CHECKING:
    from krishiv import _native


# Queries started from Python, so the exit hook ends them while their Python callbacks can still run.
# The handles are strong, as a program may drop its own; ended queries go at the next start.
_STARTED: list[_native.StreamingQuery] = []
_STARTED_LOCK = threading.Lock()

# How long the exit hook waits for the queries to end, all of them together.
_EXIT_WAIT_MS = 30_000


def _stop_at_exit(query: _native.StreamingQuery) -> None:
    """Has ``query`` stopped at interpreter exit if it still runs then."""
    with _STARTED_LOCK:
        _STARTED[:] = [started for started in _STARTED if started.is_active]
        _STARTED.append(query)


def _stop_all() -> None:
    with _STARTED_LOCK:
        queries = _STARTED[:]
        _STARTED.clear()
    if queries:
        from krishiv import _native

        # Asked to stop all at once, so a query that ends slowly does not keep the others running.
        with contextlib.suppress(Exception):
            _native._stream_stop_all(queries, _EXIT_WAIT_MS)


atexit.register(_stop_all)


def _not_positive(timeout: object) -> PySparkValueError:
    # PySpark names the type of the value here, not the value.
    return PySparkValueError(
        errorClass="VALUE_NOT_POSITIVE",
        messageParameters={"arg_name": "timeout", "arg_value": type(timeout).__name__},
    )


class StreamingQuery:
    """A running streaming query, from ``df.writeStream.start()``.

    The query runs in the background until :meth:`stop` or an error; losing this handle does not stop it.
    """

    def __init__(self, native: _native.StreamingQuery) -> None:
        self._query = native

    @property
    def id(self) -> str:
        """The query's id, the same after a restart from its checkpoint."""
        return self._query.id

    @property
    def runId(self) -> str:
        """The id of this run: a restart has another."""
        return self._query.run_id

    @property
    def name(self) -> str | None:
        """The name ``queryName`` gave, or ``None``."""
        return self._query.name

    @property
    def isActive(self) -> bool:
        """Whether the query is running."""
        return self._query.is_active

    def awaitTermination(self, timeout: float | None = None) -> bool | None:
        """Waits for the query to end and raises the :class:`StreamingQueryException` that ended it.

        With ``timeout`` (seconds), returns whether the query ended in that time.
        """
        if timeout is None:
            self._query.await_termination()
            return None
        if not isinstance(timeout, int | float) or timeout <= 0:
            raise _not_positive(timeout)
        return self._query.await_termination(int(timeout * 1000))

    @property
    def status(self) -> dict[str, Any]:
        """What the query does now: ``message``, ``isDataAvailable`` and ``isTriggerActive``."""
        message, available, active = self._query.status()
        return {"message": message, "isDataAvailable": available, "isTriggerActive": active}

    @property
    def recentProgress(self) -> list[StreamingQueryProgress]:
        """The progress of the latest epochs, the oldest first."""
        return [StreamingQueryProgress._of(p) for p in self._query.recent_progress()]

    @property
    def lastProgress(self) -> StreamingQueryProgress | None:
        """The progress of the latest epoch, or ``None`` before the first."""
        last = self._query.last_progress()
        return None if last is None else StreamingQueryProgress._of(last)

    def processAllAvailable(self) -> None:
        """Waits until everything the sources have now is processed and committed to the sink. For tests."""
        self._query.process_all_available()

    def stop(self) -> None:
        """Stops the query and waits for its end."""
        self._query.stop()

    def explain(self, extended: bool = False) -> None:
        """Prints the physical plan of the query. ``extended`` prints the same plan."""
        print(self._query.explain())

    def exception(self) -> StreamingQueryException | None:
        """The error that ended the query, or ``None``."""
        error = self._query.exception()
        if error is None or isinstance(error, StreamingQueryException):
            return error
        return StreamingQueryException(str(error))


class StreamingQueryManager:
    """The active streaming queries of a session (``spark.streams``)."""

    def __init__(self, native: _native.StreamingQueryManager) -> None:
        self._manager = native

    @property
    def active(self) -> list[StreamingQuery]:
        """The session's active queries."""
        return [StreamingQuery(q) for q in self._manager.active()]

    def get(self, id: str) -> StreamingQuery | None:
        """The active query with this id, or ``None``."""
        try:
            uuid.UUID(id)
        except ValueError:
            raise IllegalArgumentException(f"Invalid UUID string: {id}") from None
        query = self._manager.get(id)
        return None if query is None else StreamingQuery(query)

    def awaitAnyTermination(self, timeout: float | None = None) -> bool | None:
        """Waits until any query of the session has ended since the session began or :meth:`resetTerminated`,
        and raises the :class:`StreamingQueryException` of one that failed.

        With ``timeout`` (seconds), returns whether a query ended in that time.
        """
        if timeout is None:
            self._manager.await_any_termination()
            return None
        if not isinstance(timeout, int | float) or timeout < 0:
            raise _not_positive(timeout)
        return self._manager.await_any_termination(int(timeout * 1000))

    def resetTerminated(self) -> None:
        """Forgets the queries that have ended, so :meth:`awaitAnyTermination` waits for the next one."""
        self._manager.reset_terminated()

    def addListener(self, listener: StreamingQueryListener) -> None:
        """Not available: the engine sends no listener events yet (``NOT_IMPLEMENTED``)."""
        raise not_implemented("StreamingQueryManager.addListener")

    def removeListener(self, listener: StreamingQueryListener) -> None:
        """Not available: the engine sends no listener events yet (``NOT_IMPLEMENTED``)."""
        raise not_implemented("StreamingQueryManager.removeListener")
