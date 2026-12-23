# SPDX-License-Identifier: Apache-2.0
"""The backend over the engine in this process."""

from __future__ import annotations

import contextlib
import tempfile
import threading
import uuid
from collections.abc import Generator, Iterator
from typing import Any

from krishiv import _native
from krishiv.dbapi import _values
from krishiv.dbapi._errors import DatabaseError, InterfaceError, ProgrammingError, from_engine, part_way
from krishiv.dbapi._url import use_statement
from krishiv.errors import PySparkException
from krishiv.sql.session import SparkSession

_WAREHOUSE = "spark.sql.warehouse.dir"

_lock = threading.Lock()
# The sessions built for URLs with catalog declarations or startup settings, one per URL and settings,
# each with the temporary warehouse that lives as long as it does.
_runtimes: dict[tuple[str, tuple[tuple[str, str], ...]], tuple[SparkSession, Any]] = {}


@contextlib.contextmanager
def _engine_errors() -> Generator[None]:
    try:
        yield
    except PySparkException as e:
        raise from_engine(e) from e  # ty: ignore[invalid-raise]
    except ValueError as e:
        raise ProgrammingError(str(e)) from e


def _runtime(url: str, settings: dict[str, str]) -> SparkSession:
    key = (url, tuple(sorted(settings.items())))
    with _lock:
        if key not in _runtimes:
            warehouse = None
            pairs = dict(settings)
            if _WAREHOUSE not in pairs:
                warehouse = tempfile.TemporaryDirectory(prefix="krishiv-dbapi-warehouse-")
                pairs[_WAREHOUSE] = warehouse.name
            config = list(pairs.items())
            _runtimes[key] = (SparkSession(_native.Session(config), config), warehouse)
        return _runtimes[key][0]


def _open(url: str, catalog: str | None, schema: str | None, settings: dict[str, str]) -> SparkSession:
    base = SparkSession.builder.getOrCreate()
    if not settings and catalog is None and schema is None:
        return base
    if any(k.startswith("spark.sql.catalog.") or not base._native.conf_is_modifiable(k) for k in settings):
        session = _runtime(url, settings).newSession()
    else:
        session = base.newSession()
        for key, value in settings.items():
            session.conf.set(key, value)
    statement = use_statement(catalog, schema)
    if statement is not None:
        session._native.sql(statement)
        if schema is None and catalog is not None and session.catalog.currentCatalog().lower() != catalog.lower():
            raise ProgrammingError(f"there is no catalog named {catalog!r}")
    return session


class EmbeddedBackend:
    def __init__(self, url: str, catalog: str | None, schema: str | None, settings: dict[str, str]) -> None:
        with _engine_errors():
            self.session = _open(url, catalog, schema, settings)
        self.own_session = bool(settings) or catalog is not None or schema is not None

    def check_session(self, now: bool = False) -> None:
        """The engine is this process: its session cannot be lost."""

    def statement(self) -> _Statement:
        return _Statement(self)

    def close(self) -> None:
        # The sessions are the process's; a child session goes with its last reference.
        self.session = None  # type: ignore[assignment]


class _Statement:
    def __init__(self, backend: EmbeddedBackend) -> None:
        self._backend = backend
        # The tag only this cursor's statements carry, so `cancel` ends no other query.
        self._tag = f"krishiv-dbapi-{uuid.uuid4().hex}"
        self._handle: Any = None

    def _new_handle(self) -> tuple[SparkSession, Any]:
        session = self._backend.session
        if session is None:
            raise InterfaceError("the connection is closed")
        self._handle = session._base_native.tagged([*sorted(session.getTags()), self._tag])
        return session, self._handle

    def _frame(self, handle: Any, sql: str, values: tuple[Any, ...] | None) -> Any:
        if values:
            # Substituted once, before binding, so a value is never substituted.
            return handle.sql(handle.bind_parameters(sql, _values.parameter_batch([values])), True)
        return handle.sql(sql)

    def run(self, sql: str, values: tuple[Any, ...] | None) -> tuple[list[str], Any, Iterator[Any]]:
        pa = _values.require_pyarrow()
        session, handle = self._new_handle()
        with _engine_errors():
            frame = self._frame(handle, sql, values)
            stream = frame.execute_spark(session.conf.get("spark.sql.session.timeZone"))
            names = stream.names()
        try:
            reader = pa.RecordBatchReader.from_stream(stream)
        except Exception as e:
            self._raise_stream(stream, e)
        return names, reader.schema, self._batches(stream, reader)

    def run_many(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        for done, values in enumerate(rows):
            try:
                _, _, batches = self.run(sql, values or None)
                for _ in batches:
                    pass
            except DatabaseError as e:
                raise part_way(e, f"{done} of {len(rows)} parameter lists had run", done > 0) from e

    def _raise_stream(self, stream: Any, error: Exception) -> None:
        # The C stream carries only an Arrow error message: raise the engine's own error if that was the cause.
        with _engine_errors():
            stream.check_error()
        raise DatabaseError(str(error)) from error

    def _batches(self, stream: Any, reader: Any) -> Iterator[Any]:
        try:
            yield from reader
        except Exception as e:
            self._raise_stream(stream, e)
        with _engine_errors():
            stream.check_error()

    def cancel(self) -> None:
        handle = self._handle
        if handle is not None:
            handle.interrupt_tag(self._tag)

    def close(self) -> None:
        self._handle = None
