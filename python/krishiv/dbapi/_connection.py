# SPDX-License-Identifier: Apache-2.0
"""The connection and cursor, the same over both backends.

A backend has ``statement()`` and ``close()``. A statement is one cursor's: ``run(sql, values)`` gives the
result's ``(names, schema, batches)``, ``run_many(sql, rows)`` runs a statement once per row, and it has
``cancel()`` and ``close()``. Both raise the errors of :mod:`krishiv.dbapi`.
"""

from __future__ import annotations

import re
import weakref
from collections.abc import Iterable, Iterator, Sequence
from typing import Any

from krishiv.dbapi import _values
from krishiv.dbapi._errors import InterfaceError, NotSupportedError, ProgrammingError

#: The first word of a statement, past comments, blanks and parentheses.
_FIRST_WORD = re.compile(r"(?:\s|\(|--[^\n]*(?:\n|\Z)|/\*[^*]*\*+(?:[^/*][^*]*\*+)*/)*([A-Za-z]+)")
_CHANGES_ROWS = ("DELETE", "UPDATE", "MERGE")


class Connection:
    """A PEP 249 connection. Autocommit only: every statement is committed when it ends."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend
        self._cursors: weakref.WeakSet[Cursor] = weakref.WeakSet()
        self._closed = False

    def _check(self) -> None:
        if self._closed:
            raise InterfaceError("the connection is closed")

    @property
    def autocommit(self) -> bool:
        return True

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._check()
        if not value:
            raise NotSupportedError("Krishiv has no transactions: a connection is always in autocommit")

    @property
    def own_session(self) -> bool:
        """Whether ``USE`` and ``SET`` on this connection are its own: false only for ``krishiv:///``
        alone, whose session is the process's."""
        return self._backend.own_session

    def check_session(self) -> None:
        """For a connection pool: fails, and closes the connection, when the server no longer has this
        connection's session. An embedded connection has none to lose."""
        self._check()
        self._backend.check_session(now=True)

    def cursor(self) -> Cursor:
        self._check()
        cursor = Cursor(self)
        self._cursors.add(cursor)
        return cursor

    def commit(self) -> None:
        """Nothing is ever pending."""
        self._check()

    def rollback(self) -> None:
        """Nothing is ever pending, so nothing is undone."""
        self._check()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            for cursor in list(self._cursors):
                cursor.close()
        finally:
            self._backend.close()

    def __enter__(self) -> Connection:
        self._check()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class Cursor:
    """A PEP 249 cursor, with ``fetch_arrow_table``, ``fetch_record_batch`` and ``cancel``."""

    arraysize = 1

    def __init__(self, connection: Connection) -> None:
        self.connection = connection
        self._statement = connection._backend.statement()
        self._closed = False
        self._reset()

    def _reset(self) -> None:
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = -1
        #: Replaced with the result, so a reader of an earlier one can tell.
        self._result = object()
        self._schema: Any = None
        self._batches: Iterator[Any] = iter(())
        # The batch being read, its rows as tuples once one was asked for, and how many are consumed.
        self._batch: Any = None
        self._rows: list[tuple[Any, ...]] | None = None
        self._used = 0

    def _check(self) -> None:
        if self._closed:
            raise InterfaceError("the cursor is closed")
        self.connection._check()

    def _check_result(self) -> None:
        self._check()
        if self.description is None:
            raise ProgrammingError("there is no result to fetch")

    def execute(self, operation: str, parameters: Sequence[Any] | None = None) -> Cursor:
        """Runs ``operation`` once, with its ``?`` markers bound to ``parameters``, and returns the cursor."""
        self._check()
        values = None if parameters is None else _values.check_parameters(parameters)
        self._reset()
        names, schema, batches = self._statement.run(operation, values or None)
        self.description = _values.description(names, schema)
        self._schema, self._batches = schema, batches
        found = _FIRST_WORD.match(operation)
        counts = found is not None and found[1].upper() in _CHANGES_ROWS
        if counts and "num_affected_rows" in names and self._current() is not None:
            self.rowcount = self._batch.column(names.index("num_affected_rows"))[0].as_py()
        return self

    def executemany(self, operation: str, seq_of_parameters: Iterable[Sequence[Any]]) -> Cursor:
        """Runs ``operation`` once per parameter list; it has no result, and ``rowcount`` is ``-1``."""
        self._check()
        rows = [_values.check_parameters(p) for p in seq_of_parameters]
        if len({len(row) for row in rows}) > 1:
            raise ProgrammingError("the parameter lists differ in length")
        self._reset()
        if rows:
            self._statement.run_many(operation, rows)
        return self

    def _current(self) -> Any:
        """The batch with unread rows, or ``None`` at the end of the result."""
        while self._batch is None or self._used >= self._batch.num_rows:
            self._batch = next(self._batches, None)
            self._rows, self._used = None, 0
            if self._batch is None:
                return None
        return self._batch

    def _take(self, limit: int | None) -> list[tuple[Any, ...]]:
        self._check_result()
        out: list[tuple[Any, ...]] = []
        while (limit is None or len(out) < limit) and (batch := self._current()) is not None:
            if self._rows is None:
                self._rows = _values.rows(batch)
            end = len(self._rows) if limit is None else min(len(self._rows), self._used + limit - len(out))
            out.extend(self._rows[self._used : end])
            self._used = end
        return out

    def fetchone(self) -> tuple[Any, ...] | None:
        rows = self._take(1)
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return self._take(self.arraysize if size is None else size)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._take(None)

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        while (row := self.fetchone()) is not None:
            yield row

    def _remaining(self, result: object) -> Iterator[Any]:
        while True:
            if result is not self._result:
                raise InterfaceError("the result of this reader is gone: its cursor was closed or ran again")
            if (batch := self._current()) is None:
                return
            rest = batch.slice(self._used)
            self._used = batch.num_rows
            yield rest

    def fetch_record_batch(self) -> Any:
        """The rows not yet fetched, as a ``pyarrow.RecordBatchReader``."""
        self._check_result()
        pa = _values.require_pyarrow()
        return pa.RecordBatchReader.from_batches(self._schema, self._remaining(self._result))

    def fetch_arrow_table(self) -> Any:
        """The rows not yet fetched, as a ``pyarrow.Table``."""
        self._check_result()
        pa = _values.require_pyarrow()
        return pa.Table.from_batches(list(self._remaining(self._result)), schema=self._schema)

    def cancel(self) -> None:
        """Cancels this cursor's running statement; may be called from another thread."""
        self._statement.cancel()

    def setinputsizes(self, sizes: Sequence[Any]) -> None:
        """Does nothing (PEP 249 allows it)."""

    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """Does nothing (PEP 249 allows it)."""

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._reset()
            self._statement.close()

    def __enter__(self) -> Cursor:
        self._check()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
