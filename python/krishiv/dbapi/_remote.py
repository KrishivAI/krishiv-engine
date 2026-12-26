# SPDX-License-Identifier: Apache-2.0
"""The backend over a Krishiv server's Arrow Flight SQL port, through the ADBC Flight SQL driver."""

from __future__ import annotations

import contextlib
import time
import uuid
from collections.abc import Generator, Iterator
from pathlib import Path
from typing import Any

from krishiv.dbapi import _values
from krishiv.dbapi._errors import (
    DatabaseError,
    Error,
    InterfaceError,
    OperationalError,
    ProgrammingError,
    from_adbc,
    part_way,
)
from krishiv.dbapi._url import Url, is_loopback, quoted, use_statement

#: A statement after this many idle seconds first checks that the server session is the same one.
_CHECK_AFTER_SECONDS = 30.0
_MANY_CHUNK = 10_000
_LOST = "the server session was reset; settings and temporary views are lost"


@contextlib.contextmanager
def _adbc_errors() -> Generator[None]:
    try:
        yield
    except Error:
        raise
    except Exception as e:
        raise from_adbc(e) from e


def _pem(tls_root_certs: str) -> str:
    if "-----BEGIN" in tls_root_certs:
        return tls_root_certs
    try:
        return Path(tls_root_certs).read_text(encoding="ascii")
    except (OSError, ValueError) as e:
        raise InterfaceError(f"tls_root_certs is neither PEM text nor a readable PEM file: {e}") from e


class RemoteBackend:
    def __init__(
        self,
        url: Url,
        *,
        username: str | None,
        password: str | None,
        allow_plaintext: bool,
        tls_root_certs: str | None,
        catalog: str | None,
        schema: str | None,
        conf: dict[str, str],
    ) -> None:
        try:
            import adbc_driver_flightsql.dbapi as flight_sql
            from adbc_driver_flightsql import DatabaseOptions
        except ImportError as e:
            raise ImportError(
                "a server connection needs adbc-driver-flightsql; install it with `pip install krishiv[dbapi]`"
            ) from e

        host = url.host or ""
        if password is not None and not (url.tls or allow_plaintext or is_loopback(host)):
            raise InterfaceError(
                "a token or password is not sent without TLS to a host other than this machine; "
                "use krishivs://, or ?allowPlaintextToken=true"
            )
        options = {DatabaseOptions.WITH_COOKIE_MIDDLEWARE.value: "true"}
        if password is not None:
            if username in (None, "", "token"):
                options[DatabaseOptions.AUTHORIZATION_HEADER.value] = f"Bearer {password}"
            else:
                options["username"], options["password"] = username, password
        elif username not in (None, "", "token"):
            raise InterfaceError("a user name needs a password")
        if tls_root_certs is not None:
            if not url.tls:
                raise InterfaceError("tls_root_certs needs a krishivs:// URL")
            options[DatabaseOptions.TLS_ROOT_CERTS.value] = _pem(tls_root_certs)
        authority = f"[{host}]" if ":" in host else host
        uri = f"{'grpc+tls' if url.tls else 'grpc'}://{authority}:{url.port}"

        with _adbc_errors():
            self._connection = flight_sql.connect(uri, db_kwargs=options, autocommit=True)
        self._closed = False
        self._marker = f"krishiv_dbapi_session_{uuid.uuid4().hex}"
        self._last_success = time.monotonic()
        self._check_due = False
        try:
            for key, value in conf.items():
                self._command(f"SET {quoted(key)}={quoted(value)}")
            statement = use_statement(catalog, schema)
            if statement is not None:
                self._command(statement)
            if catalog is not None and schema is None:
                current = str(self._value("SELECT current_catalog()"))
                if current.lower() != catalog.lower():
                    raise ProgrammingError(f"there is no catalog named {catalog!r}")
            self._command(f"CREATE TEMPORARY VIEW {self._marker} AS SELECT 1")
        except BaseException:
            self.close()
            raise

    def _command(self, sql: str) -> None:
        with _adbc_errors(), self._connection.cursor() as cursor:
            cursor.execute(sql)
            cursor.fetchall()

    def _value(self, sql: str) -> object:
        with _adbc_errors(), self._connection.cursor() as cursor:
            cursor.execute(sql)
            row = cursor.fetchone()
        return None if row is None else row[0]

    own_session = True

    def check_session(self, now: bool = False) -> None:
        """Fails, and closes the connection, when the server no longer has this connection's session."""
        if self._closed:
            raise InterfaceError("the connection is closed")
        if not (now or self._check_due or time.monotonic() - self._last_success > _CHECK_AFTER_SECONDS):
            return
        try:
            self._command(f"SELECT current_catalog(), current_schema() FROM {self._marker}")
        except DatabaseError as e:
            if e.error_class == "TABLE_OR_VIEW_NOT_FOUND" and self._marker in str(e).lower():
                self.close()
                raise OperationalError(_LOST) from e
            raise
        self.succeeded()
        self._check_due = False

    def succeeded(self) -> None:
        self._last_success = time.monotonic()

    def failed(self, error: Error) -> None:
        if isinstance(error, OperationalError):
            self._check_due = True

    def cursor(self) -> Any:
        with _adbc_errors():
            return self._connection.cursor()

    def statement(self) -> _Statement:
        return _Statement(self)

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            with _adbc_errors():
                self._connection.close()


class _Statement:
    def __init__(self, backend: RemoteBackend) -> None:
        self._backend = backend
        self._cursor: Any = None

    def _new_cursor(self) -> Any:
        # The previous statement is closed first: a session holds a limited number of prepared handles.
        self.close()
        self._backend.check_session()
        self._cursor = self._backend.cursor()
        return self._cursor

    @contextlib.contextmanager
    def _tracked(self) -> Generator[None]:
        try:
            with _adbc_errors():
                yield
        except Error as e:
            self._backend.failed(e)
            raise
        self._backend.succeeded()

    def run(self, sql: str, values: tuple[Any, ...] | None) -> tuple[list[str], Any, Iterator[Any]]:
        parameters = None if values is None else _values.parameter_batch([values])
        cursor = self._new_cursor()
        with self._tracked():
            cursor.execute(sql, parameters)
            reader = cursor.fetch_record_batch()
            first = next(iter(reader), None)
        return reader.schema.names, reader.schema, self._batches(first, reader)

    def _batches(self, first: Any, reader: Any) -> Iterator[Any]:
        if first is None:
            return
        yield first
        with self._tracked():
            yield from reader

    def run_many(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        # One batch has one type per column: lists that differ in type, or bind nothing, run one at a time.
        if not rows[0] or any(len({type(v) for v in c if v is not None}) > 1 for c in zip(*rows, strict=True)):
            for done, values in enumerate(rows):
                try:
                    for _ in self.run(sql, values or None)[2]:
                        pass
                except DatabaseError as e:
                    raise part_way(e, f"{done} of {len(rows)} parameter lists had run", done > 0) from e
            return
        chunks = [_values.parameter_batch(rows[i : i + _MANY_CHUNK]) for i in range(0, len(rows), _MANY_CHUNK)]
        cursor = self._new_cursor()
        for index, chunk in enumerate(chunks):
            try:
                with self._tracked():
                    cursor.executemany(sql, chunk)
            except DatabaseError as e:
                note = f"at least {index * _MANY_CHUNK} of {len(rows)} parameter lists had run"
                # The server runs a chunk's lists one by one, so part of the failed chunk may have run.
                raise part_way(e, note, index > 0 or chunk.num_rows > 1) from e

    def cancel(self) -> None:
        cursor = self._cursor
        if cursor is not None:
            with _adbc_errors():
                cursor.adbc_cancel()

    def close(self) -> None:
        cursor, self._cursor = self._cursor, None
        if cursor is not None:
            with _adbc_errors():
                cursor.close()
