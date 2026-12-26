# SPDX-License-Identifier: Apache-2.0
"""SQL over Arrow Flight SQL, as a ``common-sql`` hook, so Airflow's SQL operators and sensors work."""

from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import adbc_driver_flightsql.dbapi as flight
from adbc_driver_flightsql import DatabaseOptions
from airflow.providers.common.sql.hooks.sql import DbApiHook

from krishiv_airflow.target import DEFAULT_PORT, Target


class _Cursor:
    """An ADBC cursor that runs each statement to its end, whether or not the caller reads the rows."""

    def __init__(self, cursor: Any) -> None:
        self._cursor = cursor
        self._rows: Iterator[tuple[Any, ...]] = iter(())
        self.description: Sequence[Sequence[Any]] | None = None
        self.rowcount = -1
        self.arraysize = 1

    def execute(self, sql: str, parameters: Sequence[Any] | Mapping[str, Any] | None = None) -> None:
        self._rows, self.description, self.rowcount = iter(()), None, -1
        self._cursor.execute(sql.strip().removesuffix(";"), parameters)
        table = self._cursor.fetch_arrow_table()
        self.description = self._cursor.description
        self.rowcount = table.num_rows
        self._rows = iter(list(zip(*(column.to_pylist() for column in table.columns), strict=True)))

    def fetchone(self) -> tuple[Any, ...] | None:
        return next(self._rows, None)

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        return [row for _, row in zip(range(self.arraysize if size is None else size), self._rows, strict=False)]

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        return self._rows

    def close(self) -> None:
        self._cursor.close()


class _Connection:
    """One ADBC connection, so one session on the server. There are no transactions: every statement commits."""

    autocommit = True

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def cursor(self) -> _Cursor:
        return _Cursor(self._connection.cursor())

    def commit(self) -> None:
        """Nothing to do."""

    def close(self) -> None:
        self._connection.close()


class KrishivHook(DbApiHook):
    """A connection of type ``krishiv``: host, port, password (the token), schema; see ``Target`` for the extra."""

    conn_name_attr = "krishiv_conn_id"
    default_conn_name = "krishiv_default"
    conn_type = "krishiv"
    hook_name = "Krishiv"
    supports_autocommit = True
    _placeholder = "?"

    def __init__(self, *args: Any, schema: str | None = None, **kwargs: Any) -> None:
        super().__init__(*args, schema=schema, **kwargs)
        # `hook_params={"schema": ...}`, or assigned later for an operator's `database`; it comes before the
        # connection's schema.
        self.schema = schema

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        return {
            "hidden_fields": ["login"],
            "relabeling": {"password": "Token", "schema": "Schema"},
            "placeholders": {
                "host": "localhost",
                "port": str(DEFAULT_PORT),
                "extra": '{"tls": true, "ca_certificate": "/path/to/ca.pem"}',
            },
        }

    @property
    def target(self) -> Target:
        """The server this hook's connection points at."""
        return Target.from_connection(self.connection)

    def get_conn(self) -> _Connection:
        target = self.target
        # The server keeps a session by cookie.
        options = {"adbc.flight.sql.rpc.with_cookie_middleware": "true"}
        if target.token:
            options[DatabaseOptions.AUTHORIZATION_HEADER.value] = f"Bearer {target.token}"
        if target.ca_certificate:
            options[DatabaseOptions.TLS_ROOT_CERTS.value] = Path(target.ca_certificate).read_text()
        connection = _Connection(flight.connect(target.flight_uri, db_kwargs=options, autocommit=True))
        schema = self.schema or target.schema
        if schema:
            try:
                cursor = connection.cursor()
                cursor.execute(_use(schema))
                cursor.close()
            except Exception:
                connection.close()
                raise
        return connection

    def set_autocommit(self, conn: Any, autocommit: bool) -> None:
        """Every statement commits, whatever is asked for."""

    def get_autocommit(self, conn: Any) -> bool:
        return True

    def get_openlineage_database_info(self, connection: Any) -> None:
        return None


def _use(name: str) -> str:
    """The ``USE`` of a schema. One part is a namespace even when a catalog has its name."""
    keyword = "USE" if "." in name else "USE NAMESPACE"
    return f"{keyword} {_quote(name)}"


def _quote(name: str) -> str:
    """``a.b`` as two quoted parts."""
    return ".".join(f"`{part.replace('`', '``')}`" for part in name.split("."))
