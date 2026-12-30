# SPDX-License-Identifier: Apache-2.0
"""The connection: Arrow Flight SQL through ADBC, with query timeout and cancel."""

import datetime as dt
import ipaddress
import threading
from collections.abc import Callable, Iterator, Sequence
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
from dbt.adapters.krishiv.tags import query_tags

logger = AdapterLogger("Krishiv")

# dbt-spark turns it off for every connection, and its macros expect that.
ANSI_MODE = "spark.sql.ansi.enabled"
# The gRPC header the server reads a statement's query tags from, comma-separated.
TAGS_HEADER = "adbc.flight.sql.rpc.call_header.krishiv-operation-tags"


def check_seconds(value: Any, name: str) -> None:
    """Refuses a timeout that is no number above 0; None is no timeout."""
    number = isinstance(value, (int, float)) and not isinstance(value, bool)
    if value is not None and not (number and value > 0):
        raise DbtRuntimeError(f"krishiv: {name} is a number of seconds above 0, not {value!r}")


def _address(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """``host`` as an IP address, in URL brackets or not; None for a name."""
    try:
        return ipaddress.ip_address(host.removeprefix("[").removesuffix("]"))
    except ValueError:
        return None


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
    catalog: str | None = None
    # The name of the job task that runs dbt, for the query tags; a runner sets it with `env_var`.
    task: str | None = None

    def __post_init__(self) -> None:
        if not self.schema:
            raise DbtRuntimeError("krishiv: `schema` is missing from the profile")
        # dbt-spark has one namespace level: the schema. dbt's `database` is unset or the same.
        if self.database is not None and self.database != self.schema:
            raise DbtRuntimeError("krishiv: set `schema` only; `database` must be unset or equal to it")
        check_seconds(self.query_timeout, "`query_timeout`")
        if self.catalog == "":
            raise DbtRuntimeError("krishiv: `catalog` is empty; name a catalog or leave the key out")
        # Flight SQL and Spark Connect (`connect_url`) both send the token over this connection.
        if self.token and not self.tls and not self._on_this_machine():
            raise DbtRuntimeError(
                f"krishiv: the `token` would be sent to {self.host} in the clear; set `tls: true` in the profile "
                "(only `localhost` and loopback addresses are allowed without it)"
            )
        self.database = None

    def _on_this_machine(self) -> bool:
        address = _address(self.host)
        return address.is_loopback if address else self.host.lower() == "localhost"

    @property
    def endpoint(self) -> str:
        """``host:port`` for a URL: an IPv6 address stands in brackets."""
        address = _address(self.host)
        host = f"[{address}]" if address and address.version == 6 else self.host
        return f"{host}:{self.port}"

    @property
    def type(self) -> str:
        return "krishiv"

    @property
    def unique_field(self) -> str:
        return f"{self.host}:{self.port}"

    def _connection_keys(self) -> tuple[str, ...]:
        # What `dbt debug` prints: never the token.
        return ("host", "port", "catalog", "schema", "tls", "query_timeout")


def quoted(name: str) -> str:
    """``name`` as a quoted identifier."""
    return "`" + name.replace("`", "``") + "`"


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
    pa.duration("us"): "interval day to second",
}


def spark_type(t: pa.DataType) -> str:
    """Spark's name of a result column's type, as a model contract writes it.

    A decimal has no precision here: dbt compares these names, and a contract may say `decimal` alone.
    TIME and the other intervals keep the Arrow name: no contract is expected to use them.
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
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return f"array<{spark_type(t.value_type)}>"
    if pa.types.is_struct(t):
        return f"struct<{','.join(f'{f.name}:{spark_type(f.type)}' for f in t)}>"
    return _SPARK_TYPES.get(t, str(t))


class Cursor:
    """The part of DB-API that dbt-spark uses, over an ADBC cursor."""

    def __init__(
        self,
        cursor: Any,
        query_timeout: int | None = None,
        catalog: str | None = None,
        tags: Callable[[], list[str]] | None = None,
    ) -> None:
        self._cursor = cursor
        self._tags = tags
        self._catalog = catalog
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
            if self._catalog is not None and not self._is_current(self._current_catalog()):
                # The server gave this connection a new session: nothing set on the old one is left.
                self.set_up_session()
            table = self._run(sql)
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

    def set_up_session(self) -> None:
        """Sets what every session needs: ANSI mode off and the profile's catalog."""
        self._run(f"SET {ANSI_MODE}=false")
        if self._catalog is None:
            return
        self._run(f"USE {quoted(self._catalog)}")
        # `USE` with a name that is no catalog looks for a schema of that name: check where it went.
        current = self._current_catalog()
        if not self._is_current(current):
            raise DbtRuntimeError(f"krishiv: there is no catalog {self._catalog!r}; the current one is {current!r}")

    def _is_current(self, current: str) -> bool:
        # The engine takes a catalog name in any letter case and answers with the name as it was declared.
        return self._catalog is not None and current.lower() == self._catalog.lower()

    def _current_catalog(self) -> str:
        return self._run("SELECT current_catalog()").column(0)[0].as_py()

    def _run(self, sql: str) -> pa.Table:
        if self._tags is not None:
            # Set each time: dbt gives one connection to one node after another. The driver
            # appends a header value to the ones already set; only an empty value removes them.
            self._cursor.adbc_statement.set_options(**{TAGS_HEADER: ""})
            self._cursor.adbc_statement.set_options(**{TAGS_HEADER: ",".join(self._tags())})
        self._cursor.execute(sql)
        return self._cursor.fetch_arrow_table()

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

    def __init__(
        self,
        connection: Any,
        query_timeout: int | None = None,
        catalog: str | None = None,
        tags: Callable[[], list[str]] | None = None,
    ) -> None:
        self._connection = connection
        self._tags = tags
        self._catalog = catalog
        self._query_timeout = query_timeout
        self._cursor: Cursor | None = None

    def cursor(self) -> Cursor:
        self._cursor = Cursor(self._connection.cursor(), self._query_timeout, self._catalog, self._tags)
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
        uri = f"{scheme}://{credentials.endpoint}"
        handle = None
        try:
            flight_connection = flight.connect(uri, db_kwargs=options, autocommit=True)

            def tags() -> list[str]:
                # `connection.name` is read at each statement: dbt renames the connection for each node.
                return query_tags(connection.name, credentials.task)

            handle = Handle(flight_connection, credentials.query_timeout, credentials.catalog, tags)
            setup = handle.cursor()
            setup.set_up_session()
            setup.close()
        except Exception as e:
            connection.state = ConnectionState.FAIL
            if handle is not None:
                handle.close()
            raise DbtDatabaseError(f"krishiv: cannot connect to {uri}: {getattr(e, 'msg', e)}") from e
        connection.handle = handle
        connection.state = ConnectionState.OPEN
        return connection
