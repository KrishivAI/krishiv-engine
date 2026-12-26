# SPDX-License-Identifier: Apache-2.0
"""Credentials and a database block: SQL over Arrow Flight SQL (ADBC), PySpark over Spark Connect."""

import asyncio
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Self

import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions, dbapi
from prefect.blocks.abstract import CredentialsBlock, DatabaseBlock
from pydantic import Field, HttpUrl, SecretStr, model_validator

from prefect_krishiv.target import DEFAULT_PORT, Target

_DOCS = "https://github.com/KrishivAI/krishiv-engine/blob/main/docs/guides/prefect.md"


def _use(name: str) -> str:
    """The ``USE`` of a schema. One part is a namespace even when a catalog has its name."""
    keyword = "USE" if "." in name else "USE NAMESPACE"
    return f"{keyword} {_quote(name)}"


def _quote(schema: str) -> str:
    return ".".join("`" + part.replace("`", "``") + "`" for part in schema.split("."))


def _positional(parameters: Any, execution_kwargs: dict[str, Any] | None = None) -> Sequence[Any] | None:
    if execution_kwargs:
        raise TypeError(f"krishiv: unsupported arguments: {', '.join(sorted(execution_kwargs))}")
    if isinstance(parameters, dict):
        raise TypeError("krishiv: parameters are positional: write `?` in the statement and give a list")
    return parameters


class KrishivCredentials(CredentialsBlock):
    """The address of a ``krishiv server`` and the token for it."""

    _block_type_name = "Krishiv Credentials"
    _documentation_url = HttpUrl(_DOCS)

    host: str = "localhost"
    port: int = DEFAULT_PORT
    token: SecretStr | None = None
    tls: bool = False
    ca_certificate: str | None = Field(default=None, description="Path of a PEM file for a private CA.")

    @model_validator(mode="after")
    def _refuse_unsafe_settings(self) -> Self:
        _ = self.target  # raises for a token or a CA file without TLS, so such a block cannot be saved
        return self

    @property
    def target(self) -> Target:
        token = self.token.get_secret_value() if self.token else None
        return Target(self.host, self.port, token, self.tls, self.ca_certificate)

    def get_client(self) -> Any:
        """A new DB-API connection that commits each statement. The caller closes it."""
        target = self.target
        options = {DatabaseOptions.WITH_COOKIE_MIDDLEWARE.value: "true"}
        if target.token:
            options[DatabaseOptions.AUTHORIZATION_HEADER.value] = f"Bearer {target.token}"
        if target.ca_certificate:
            options[DatabaseOptions.TLS_ROOT_CERTS.value] = Path(target.ca_certificate).read_text()
        return dbapi.connect(target.flight_uri, db_kwargs=options, autocommit=True)


class KrishivConnector(DatabaseBlock):
    """SQL and Spark sessions on a ``krishiv server``.

    ``query`` is for synchronous flows; the methods of Prefect's database interface are ``async``.
    Parameters are positional and written ``?``.
    """

    _block_type_name = "Krishiv Connector"
    _documentation_url = HttpUrl(_DOCS)

    credentials: KrishivCredentials = Field(default_factory=KrishivCredentials)
    database: str | None = Field(default=None, description="The database that unqualified names use.")

    @contextmanager
    def get_connection(self) -> Generator[Any]:
        """A DB-API connection on the block's database, closed on exit."""
        with self.credentials.get_client() as connection:
            if self.database:
                with connection.cursor() as cursor:
                    cursor.execute(_use(self.database))
                    cursor.fetch_arrow_table()
            yield connection

    def query(self, operation: str, parameters: Sequence[Any] | None = None) -> pa.Table:
        """Runs one statement and returns its whole result."""
        parameters = _positional(parameters)
        with self.get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(operation.strip().rstrip(";"), parameters)
            # A statement runs when its result is read.
            return cursor.fetch_arrow_table()

    def _rows(self, operation: str, parameters: Any, size: int | None) -> list[tuple[Any, ...]]:
        parameters = _positional(parameters)
        with self.get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(operation.strip().rstrip(";"), parameters)
            return cursor.fetchall() if size is None else cursor.fetchmany(size)

    async def fetch_one(self, operation: str, parameters: Any = None, **execution_kwargs: Any) -> tuple[Any, ...]:
        """The first row of the result, or an empty tuple when it has none."""
        rows = await asyncio.to_thread(self._rows, operation, _positional(parameters, execution_kwargs), 1)
        return rows[0] if rows else ()

    async def fetch_many(
        self, operation: str, parameters: Any = None, size: int | None = None, **execution_kwargs: Any
    ) -> list[tuple[Any, ...]]:
        """Up to ``size`` rows from the start of the result (one by default)."""
        parameters = _positional(parameters, execution_kwargs)
        return await asyncio.to_thread(self._rows, operation, parameters, 1 if size is None else size)

    async def fetch_all(self, operation: str, parameters: Any = None, **execution_kwargs: Any) -> list[tuple[Any, ...]]:
        """Every row of the result."""
        return await asyncio.to_thread(self._rows, operation, _positional(parameters, execution_kwargs), None)

    async def execute(self, operation: str, parameters: Any = None, **execution_kwargs: Any) -> None:
        """Runs one statement and drops its result."""
        await asyncio.to_thread(self.query, operation, _positional(parameters, execution_kwargs))

    async def execute_many(self, operation: str, seq_of_parameters: list[Any], **execution_kwargs: Any) -> None:
        """Runs the statement once for each entry, each in its own commit."""
        rows = [_positional(parameters, execution_kwargs) for parameters in seq_of_parameters]

        def run() -> None:
            with self.get_connection() as connection, connection.cursor() as cursor:
                for parameters in rows:
                    cursor.execute(operation.strip().rstrip(";"), parameters)
                    cursor.fetch_arrow_table()

        await asyncio.to_thread(run)

    @contextmanager
    def spark_session(self) -> Generator[Any]:
        """A PySpark session on the server, stopped on exit. Needs the ``pyspark`` extra."""
        try:
            from pyspark.sql import SparkSession
        except ImportError as e:
            raise ImportError("install prefect-krishiv[pyspark] to use spark_session") from e

        spark = SparkSession.builder.remote(self.credentials.target.spark_connect_url).create()
        try:
            if self.database:
                spark.catalog.setCurrentDatabase(self.database)
            yield spark
        finally:
            spark.stop()
