# SPDX-License-Identifier: Apache-2.0
"""SQL over Arrow Flight SQL (ADBC) and PySpark over Spark Connect, against one ``krishiv server``."""

from collections.abc import Generator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions, dbapi
from dagster import ConfigurableResource

from dagster_krishiv.target import DEFAULT_PORT, Target


def _use(name: str) -> str:
    """The ``USE`` of a schema. One part is a namespace even when a catalog has its name."""
    keyword = "USE" if "." in name else "USE NAMESPACE"
    return f"{keyword} {_quote(name)}"


def _quote(schema: str) -> str:
    return ".".join("`" + part.replace("`", "``") + "`" for part in schema.split("."))


class KrishivResource(ConfigurableResource):
    """A ``krishiv server``. Give the token with ``dagster.EnvVar`` so that it is not stored in the config."""

    host: str = "localhost"
    port: int = DEFAULT_PORT
    database: str | None = None
    token: str | None = None
    tls: bool = False
    ca_certificate: str | None = None

    @property
    def _target(self) -> Target:
        return Target(self.host, self.port, self.token, self.tls, self.ca_certificate)

    @contextmanager
    def get_connection(self) -> Generator[Any]:
        """A DB-API connection that commits each statement and is closed on exit."""
        target = self._target
        options = {DatabaseOptions.WITH_COOKIE_MIDDLEWARE.value: "true"}
        if target.token:
            options[DatabaseOptions.AUTHORIZATION_HEADER.value] = f"Bearer {target.token}"
        if target.ca_certificate:
            options[DatabaseOptions.TLS_ROOT_CERTS.value] = Path(target.ca_certificate).read_text()
        with dbapi.connect(target.flight_uri, db_kwargs=options, autocommit=True) as connection:
            if self.database:
                with connection.cursor() as cursor:
                    cursor.execute(_use(self.database))
                    cursor.fetch_arrow_table()
            yield connection

    def execute(self, sql: str, parameters: Sequence[Any] | None = None) -> pa.Table:
        """Runs one statement and returns its whole result. Parameters are written ``?``."""
        with self.get_connection() as connection, connection.cursor() as cursor:
            cursor.execute(sql.strip().rstrip(";"), parameters)
            # A statement runs when its result is read.
            return cursor.fetch_arrow_table()

    @contextmanager
    def spark_session(self) -> Generator[Any]:
        """A PySpark session on the server, stopped on exit. Needs the ``pyspark`` extra."""
        try:
            from pyspark.sql import SparkSession
        except ImportError as e:
            raise ImportError("install dagster-krishiv[pyspark] to use spark_session") from e

        spark = SparkSession.builder.remote(self._target.spark_connect_url).create()
        try:
            if self.database:
                spark.catalog.setCurrentDatabase(self.database)
            yield spark
        finally:
            spark.stop()
