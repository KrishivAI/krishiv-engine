# SPDX-License-Identifier: Apache-2.0
"""The connection: Arrow Flight SQL through ADBC, with query timeout and cancel."""

import datetime as dt
import threading
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any

import adbc_driver_flightsql.dbapi as flight
import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions
from dbt.adapters.contracts.connection import Connection, ConnectionState, Credentials
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.spark.connections import SparkConnectionManager
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError

from dbt.adapters.krishiv.literals import literal

logger = AdapterLogger("Krishiv")

# dbt-spark turns it off for every connection, and its macros expect that.
ANSI_MODE = "spark.sql.ansi.enabled"


@dataclass
class KrishivCredentials(Credentials):
    """One output of type ``krishiv`` in ``profiles.yml``."""

    host: str = "localhost"
    port: int = 15002
    schema: str = ""
    # dbt types it `str`, and takes None for an adapter with one namespace level, as dbt-spark is.
    database: str | None = None  # ty: ignore[invalid-attribute-override]
    token: str | None = None
    tls: bool = False
    query_timeout: int | None = None

    def __post_init__(self) -> None:
        if not self.schema:
            raise DbtRuntimeError("krishiv: `schema` is missing from the profile")
        # dbt-spark has one namespace level: the schema. dbt's `database` is unset or the same.
        if self.database is not None and self.database != self.schema:
            raise DbtRuntimeError("krishiv: set `schema` only; `database` must be unset or equal to it")
        if self.query_timeout is not None and self.query_timeout <= 0:
            raise DbtRuntimeError("krishiv: `query_timeout` is a number of seconds above 0")
        self.database = None

    @property
    def type(self) -> str:
        return "krishiv"

    @property
    def unique_field(self) -> str:
        return f"{self.host}:{self.port}"

    def _connection_keys(self) -> tuple[str, ...]:
        # What `dbt debug` prints: never the token.
        return ("host", "port", "schema", "tls", "query_timeout")


def _without_zone(value: Any) -> Any:
    """A TIMESTAMP arrives with its zone; dbt wants what PySpark gives: local wall time."""
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        return value.astimezone().replace(tzinfo=None)
    return value


_SPARK_TYPES = {
    pa.null(): "void",
    pa.bool_(): "boolean",
    pa.int8(): "tinyint",
    pa.int16(): "smallint",
    pa.int32(): "int",
    pa.int64(): "bigint",
    pa.float32(): "float",
    pa.float64(): "double",
    pa.date32(): "date",
}


def spark_type(t: pa.DataType) -> str:
    """Spark's name of a result column's type, as a model contract writes it.

    A decimal has no precision here: dbt compares these names, and a contract may say `decimal` alone.
    """
    if pa.types.is_decimal(t):
        return "decimal"
    if pa.types.is_timestamp(t):
        return "timestamp" if t.tz else "timestamp_ntz"
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return "string"
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_binary_view(t):
        return "binary"
    if pa.types.is_map(t):
        return f"map<{spark_type(t.key_type)},{spark_type(t.item_type)}>"
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return f"array<{spark_type(t.value_type)}>"
    if pa.types.is_struct(t):
        return f"struct<{','.join(f'{f.name}:{spark_type(f.type)}' for f in t)}>"
    return _SPARK_TYPES.get(t, str(t))


class Cursor:
    """The part of DB-API that dbt-spark uses, over an ADBC cursor."""

    def __init__(self, cursor: Any, query_timeout: int | None = None) -> None:
        self._cursor = cursor
        self._query_timeout = query_timeout
        self._schema: Any = None
        self._rows: Iterator[tuple[Any, ...]] = iter(())

    def execute(self, sql: str, bindings: Sequence[Any] | None = None) -> None:
        sql = sql.strip().removesuffix(";")
        if bindings:
            sql = sql % tuple(literal(b) for b in bindings)
        self._schema, self._rows = None, iter(())
        timed_out = threading.Event()

        def stop() -> None:
            timed_out.set()
            self.cancel()

        timer = threading.Timer(self._query_timeout, stop) if self._query_timeout else None
        if timer:
            timer.daemon = True
            timer.start()
        try:
            self._cursor.execute(sql)
            table = self._cursor.fetch_arrow_table()
        except Exception as e:
            if timed_out.is_set():
                raise DbtDatabaseError(f"Query exceeded timeout of {self._query_timeout} seconds") from e
            raise DbtDatabaseError(str(e)) from e
        finally:
            if timer:
                timer.cancel()
        self._schema = table.schema
        columns = [[_without_zone(v) for v in column.to_pylist()] for column in table.columns]
        self._rows = iter(list(zip(*columns, strict=True)))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return next(self._rows, None)

    def fetchmany(self, size: int) -> list[tuple[Any, ...]]:
        return [row for _, row in zip(range(size), self._rows, strict=False)]

    @property
    def description(self) -> list[tuple[Any, ...]]:
        if self._schema is None:
            return []
        return [(f.name, spark_type(f.type), None, None, None, None, f.nullable) for f in self._schema]

    def cancel(self) -> None:
        """Stops the running statement on the server."""
        try:
            self._cursor.adbc_cancel()
        except Exception as e:
            logger.debug(f"krishiv: the cancel failed: {e}")

    def close(self) -> None:
        self._cursor.close()


class Handle:
    """One ADBC connection, so one session on the server."""

    def __init__(self, connection: Any, query_timeout: int | None = None) -> None:
        self._connection = connection
        self._query_timeout = query_timeout
        self._cursor: Cursor | None = None

    def cursor(self) -> Cursor:
        self._cursor = Cursor(self._connection.cursor(), self._query_timeout)
        return self._cursor

    def cancel(self) -> None:
        if self._cursor is not None:
            self._cursor.cancel()

    def close(self) -> None:
        self._connection.close()

    def rollback(self) -> None:
        logger.debug("krishiv: no transactions, so nothing to roll back")


class KrishivConnectionManager(SparkConnectionManager):
    """Opens the connections; everything else is dbt-spark's."""

    TYPE = "krishiv"

    @classmethod
    def open(cls, connection: Connection) -> Connection:
        if connection.state == ConnectionState.OPEN:
            return connection
        credentials: KrishivCredentials = connection.credentials
        # The server keeps a session by cookie.
        options = {"adbc.flight.sql.rpc.with_cookie_middleware": "true"}
        if credentials.token:
            options[DatabaseOptions.AUTHORIZATION_HEADER.value] = f"Bearer {credentials.token}"
        scheme = "grpc+tls" if credentials.tls else "grpc"
        uri = f"{scheme}://{credentials.host}:{credentials.port}"
        handle = None
        try:
            handle = Handle(flight.connect(uri, db_kwargs=options, autocommit=True), credentials.query_timeout)
            setup = handle.cursor()
            setup.execute(f"SET {ANSI_MODE}=false")
            setup.close()
        except Exception as e:
            connection.state = ConnectionState.FAIL
            if handle is not None:
                handle.close()
            raise DbtDatabaseError(f"krishiv: cannot connect to {uri}: {getattr(e, 'msg', e)}") from e
        connection.handle = handle
        connection.state = ConnectionState.OPEN
        return connection
