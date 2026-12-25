# SPDX-License-Identifier: Apache-2.0
"""The dialect: connections over ``krishiv.dbapi``, the pool's session check, batched inserts and reflection."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from urllib.parse import quote, urlencode

from sqlalchemy import event, exc, util
from sqlalchemy.engine import default, reflection
from sqlalchemy.sql import sqltypes

from krishiv_sqlalchemy.compiler import (
    KrishivCompiler,
    KrishivDDLCompiler,
    KrishivIdentifierPreparer,
    KrishivTypeCompiler,
)
from krishiv_sqlalchemy.types import parse_type

#: The server's `maxStatementBytes`, checked on the statement with its values written into it.
_MAX_STATEMENT_BYTES = 1024 * 1024
#: The prefix of the temporary view `krishiv.dbapi` marks a server session with.
_MARKER_PREFIX = "krishiv_dbapi_session_"
#: Below the server's idle session sweep of one hour.
_REMOTE_POOL_RECYCLE_SECONDS = 1800
_HOME = "krishiv_home"


def _estimated_bytes(row: Sequence[Any]) -> int:
    """At least the bytes the server renders for one row of bound values."""
    total = 4
    for value in row:
        if isinstance(value, str):
            total += 2 * len(value.encode("utf-8", "surrogatepass")) + 10
        elif isinstance(value, (bytes, bytearray, memoryview)):
            total += 2 * len(value) + 10
        else:
            total += 64
    return total


class KrishivDialect(default.DefaultDialect):
    name = "krishiv"
    driver = "dbapi"

    default_paramstyle = "qmark"
    statement_compiler = KrishivCompiler
    ddl_compiler = KrishivDDLCompiler
    type_compiler_cls = KrishivTypeCompiler
    preparer = KrishivIdentifierPreparer

    supports_statement_cache = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_native_enum = False
    supports_sequences = False
    supports_comments = True
    inline_comments = True
    # / of two integers is a DOUBLE, so // needs its FLOOR.
    div_is_floordiv = False
    supports_default_values = False
    supports_default_metavalue = False
    supports_empty_insert = False
    supports_alter = True
    supports_sane_rowcount = False
    supports_sane_multi_rowcount = False
    postfetch_lastrowid = False
    requires_name_normalize = False

    # One row per statement writes one file per row, so `executemany` of an insert is batched.
    supports_multivalues_insert = True
    use_insertmanyvalues = True
    use_insertmanyvalues_wo_returning = True
    insertmanyvalues_page_size = 1000
    insertmanyvalues_max_parameters = 32700

    @classmethod
    def import_dbapi(cls) -> Any:
        import krishiv.dbapi

        return krishiv.dbapi

    def create_connect_args(self, url: Any) -> tuple[list[Any], dict[str, Any]]:
        authority = ""
        if url.username is not None or url.password is not None:
            authority = quote(url.username or "", safe="")
            if url.password is not None:
                authority += ":" + quote(str(url.password), safe="")
            authority += "@"
        if url.host is not None:
            authority += f"[{url.host}]" if ":" in url.host else url.host
        if url.port is not None:
            authority += f":{url.port}"
        text = f"{self._scheme}://{authority}/{quote(url.database or '', safe='')}"
        if url.query:
            pairs = [(k, v) for k, values in url.query.items() for v in util.to_list(values)]
            text += "?" + urlencode(pairs, quote_via=quote)
        return [text], {}

    _scheme = "krishiv"

    def connect(self, *cargs: Any, **cparams: Any) -> Any:
        if "token_from_env" in cparams:
            raise exc.ArgumentError("the Krishiv dialect never takes a token from the environment")
        return super().connect(*cargs, **cparams)

    # Autocommit only: nothing is ever pending.
    def do_execute(self, cursor: Any, statement: str, parameters: Any, context: Any = None) -> None:
        if statement or context is None or not context.isddl:
            super().do_execute(cursor, statement, parameters, context)

    def do_commit(self, dbapi_connection: Any) -> None:
        pass

    def do_rollback(self, dbapi_connection: Any) -> None:
        pass

    def get_isolation_level_values(self, dbapi_conn: Any) -> list[Any]:
        return ["AUTOCOMMIT"]

    def get_isolation_level(self, dbapi_connection: Any) -> Any:
        return "AUTOCOMMIT"

    def set_isolation_level(self, dbapi_connection: Any, level: Any) -> None:
        pass

    def is_disconnect(self, e: Exception, connection: Any, cursor: Any) -> bool:
        dbapi = self.loaded_dbapi
        if isinstance(e, dbapi.InterfaceError):
            return "connection is closed" in str(e)
        if isinstance(e, dbapi.OperationalError):
            text = str(e)
            return (
                "server session was reset" in text
                or (e.sqlstate or "").startswith("08")
                or (e.sqlstate is None and ("IO: " in text or "UNAVAILABLE" in text))
            )
        return False

    # -- the pool -----------------------------------------------------------------------------------------

    @classmethod
    def engine_created(cls, engine: Any) -> None:
        dialect = engine.dialect
        url = engine.url
        if url.host is not None and engine.pool._recycle == -1:
            engine.pool._recycle = _REMOTE_POOL_RECYCLE_SECONDS
        event.listen(engine, "connect", dialect._on_connect)
        event.listen(engine, "checkout", dialect._on_checkout)

    def _current_pair(self, dbapi_connection: Any) -> tuple[str, str]:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SELECT current_catalog(), current_schema()")
            catalog, schema = cursor.fetchone()
        finally:
            cursor.close()
        return catalog, schema

    def _on_connect(self, dbapi_connection: Any, record: Any) -> None:
        # A `krishiv:///` connection shares the process's session, whose catalog is the program's to choose.
        if dbapi_connection.own_session:
            record.info[_HOME] = self._current_pair(dbapi_connection)

    def _on_checkout(self, dbapi_connection: Any, record: Any, proxy: Any) -> None:
        home = record.info.get(_HOME)
        if home is None:
            return
        try:
            dbapi_connection.check_session()
            if self._current_pair(dbapi_connection) != home:
                quote_name = self.identifier_preparer.quote_identifier
                cursor = dbapi_connection.cursor()
                try:
                    cursor.execute(f"USE {quote_name(home[0])}.{quote_name(home[1])}")
                finally:
                    cursor.close()
        except self.loaded_dbapi.Error as e:
            if isinstance(e, (self.loaded_dbapi.OperationalError, self.loaded_dbapi.InterfaceError)):
                raise exc.DisconnectionError(str(e)) from e
            raise

    # -- batched inserts ----------------------------------------------------------------------------------

    def _deliver_insertmanyvalues_batches(
        self,
        connection: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        generic_setinputsizes: Any,
        context: Any,
    ) -> Any:
        # SQLAlchemy cuts pages by rows only; the server also limits a statement's bytes.
        widest = max((_estimated_bytes(row) for row in parameters), default=0)
        size = context.execution_options.get("insertmanyvalues_page_size", self.insertmanyvalues_page_size)
        room = _MAX_STATEMENT_BYTES - len(statement.encode())
        if widest and widest * size > room:
            fits = max(1, room // widest)
            context.execution_options = context.execution_options.union({"insertmanyvalues_page_size": min(size, fits)})
        return super()._deliver_insertmanyvalues_batches(
            connection, cursor, statement, parameters, generic_setinputsizes, context
        )

    # -- reflection ---------------------------------------------------------------------------------------

    def _rows(self, connection: Any, sql: str) -> list[Any]:
        return connection.exec_driver_sql(sql).fetchall()

    def _qualified(self, table_name: str, schema: str | None) -> str:
        quote_name = self.identifier_preparer.quote_identifier
        name = quote_name(table_name)
        return name if schema is None else f"{quote_name(schema)}.{name}"

    def _show(self, connection: Any, what: str, schema: str | None) -> list[Any]:
        sql = f"SHOW {what}"
        if schema is not None:
            sql += f" IN {self.identifier_preparer.quote_identifier(schema)}"
        try:
            return self._rows(connection, sql)
        except exc.DBAPIError as e:
            if getattr(e.orig, "error_class", None) == "SCHEMA_NOT_FOUND":
                return []
            raise

    def _get_default_schema_name(self, connection: Any) -> str:
        return connection.exec_driver_sql("SELECT current_schema()").scalar()

    @reflection.cache
    def get_schema_names(self, connection: Any, **kw: Any) -> list[str]:
        return [row[0] for row in self._rows(connection, "SHOW NAMESPACES")]

    @reflection.cache
    def get_table_names(self, connection: Any, schema: str | None = None, **kw: Any) -> list[str]:
        # `SHOW TABLES` lists views and temporary views too.
        views = {row[1] for row in self._show(connection, "VIEWS", schema) if not row[2]}
        return [row[1] for row in self._show(connection, "TABLES", schema) if not row[2] and row[1] not in views]

    @reflection.cache
    def get_view_names(self, connection: Any, schema: str | None = None, **kw: Any) -> list[str]:
        return [row[1] for row in self._show(connection, "VIEWS", schema) if not row[2]]

    @reflection.cache
    def get_temp_view_names(self, connection: Any, schema: str | None = None, **kw: Any) -> list[str]:
        return [
            row[1]
            for row in self._show(connection, "VIEWS", None)
            if row[2] and not row[1].lower().startswith(_MARKER_PREFIX)
        ]

    def get_materialized_view_names(self, connection: Any, schema: str | None = None, **kw: Any) -> list[str]:
        return []

    @reflection.cache
    def _describe(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> list[Any]:
        try:
            return self._rows(connection, f"DESCRIBE TABLE {self._qualified(table_name, schema)}")
        except exc.DBAPIError as e:
            if getattr(e.orig, "error_class", None) in ("TABLE_OR_VIEW_NOT_FOUND", "SCHEMA_NOT_FOUND"):
                raise exc.NoSuchTableError(table_name) from e
            raise

    @reflection.cache
    def has_table(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> bool:
        self._ensure_has_table_connection(connection)
        try:
            self._describe(connection, table_name, schema, info_cache=kw.get("info_cache"))
        except exc.NoSuchTableError:
            return False
        return True

    @reflection.cache
    def get_table_comment(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> Any:
        self._describe(connection, table_name, schema, info_cache=kw.get("info_cache"))
        rows = iter(self._rows(connection, f"DESCRIBE TABLE EXTENDED {self._qualified(table_name, schema)}"))
        # A column may be named Comment, so only rows of the detail section count.
        any(row[0] == "# Detailed Table Information" for row in rows)
        return {"text": next((row[1] for row in rows if row[0] == "Comment"), None)}

    def has_sequence(self, connection: Any, sequence_name: str, schema: str | None = None, **kw: Any) -> bool:
        return False

    def _not_null(self, connection: Any, table_name: str, schema: str | None) -> set[str]:
        catalog, current = self._rows(connection, "SELECT current_catalog(), current_schema()")[0]
        if catalog != "spark_catalog":
            return set()

        def literal(value: str) -> str:
            return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

        rows = self._rows(
            connection,
            "SELECT column_name FROM information_schema.columns WHERE is_nullable = 'NO' "
            f"AND lower(table_schema) = lower({literal(schema or current)}) "
            f"AND lower(table_name) = lower({literal(table_name)})",
        )
        return {row[0] for row in rows}

    @reflection.cache
    def get_columns(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> list[Any]:
        described = self._describe(connection, table_name, schema, info_cache=kw.get("info_cache"))
        not_null = self._not_null(connection, table_name, schema)
        columns = []
        for name, type_name, comment in described:
            # The columns end where the partition and detail sections begin.
            if not name or name.startswith("# "):
                break
            found = parse_type(type_name)
            if found is None:
                util.warn(f"column '{name}' has a type the Krishiv dialect does not know: {type_name}")
                found = sqltypes.NULLTYPE
            columns.append(
                {
                    "name": name,
                    "type": found,
                    "nullable": name not in not_null,
                    "default": None,
                    "comment": comment or None,
                }
            )
        return columns

    @reflection.cache
    def get_view_definition(self, connection: Any, view_name: str, schema: str | None = None, **kw: Any) -> str:
        # `SHOW CREATE TABLE` answers for a table too.
        views = self.get_view_names(connection, schema, info_cache=kw.get("info_cache"))
        if view_name.lower() not in (name.lower() for name in views):
            raise exc.NoSuchTableError(view_name)
        return self._rows(connection, f"SHOW CREATE TABLE {self._qualified(view_name, schema)}")[0][0]

    def _nothing_for_a_table(self, connection: Any, table_name: str, schema: str | None, kw: Any) -> list[Any]:
        self._describe(connection, table_name, schema, info_cache=kw.get("info_cache"))
        return []

    def get_pk_constraint(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> Any:
        self._nothing_for_a_table(connection, table_name, schema, kw)
        return {"constrained_columns": [], "name": None}

    def get_foreign_keys(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> list[Any]:
        return self._nothing_for_a_table(connection, table_name, schema, kw)

    def get_indexes(self, connection: Any, table_name: str, schema: str | None = None, **kw: Any) -> list[Any]:
        return self._nothing_for_a_table(connection, table_name, schema, kw)


class KrishivTLSDialect(KrishivDialect):
    """``krishivs://``: the same dialect over TLS."""

    driver = "dbapi"
    _scheme = "krishivs"
    supports_statement_cache = True
