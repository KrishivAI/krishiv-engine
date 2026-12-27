# SPDX-License-Identifier: Apache-2.0
"""What needs no server."""

from importlib.metadata import entry_points

import adbc_driver_flightsql.dbapi as flight
import pyarrow as pa
import pytest
from airflow.sdk import Connection

from krishiv_airflow import get_provider_info
from krishiv_airflow.hooks import KrishivHook, _Cursor, _quote
from krishiv_airflow.target import Target


def connection(host: str | None = None, password: str | None = None, extra: str | None = None) -> Connection:
    return Connection(conn_id="k", conn_type="krishiv", host=host, password=password, extra=extra)


def test_the_entry_point_gives_the_hook() -> None:
    (found,) = [e for e in entry_points(group="apache_airflow_provider") if e.value.startswith("krishiv_airflow")]
    assert found.load() is get_provider_info
    (kind,) = get_provider_info()["connection-types"]
    assert kind["connection-type"] == KrishivHook.conn_type
    assert kind["hook-class-name"] == f"{KrishivHook.__module__}.{KrishivHook.__name__}"


def test_defaults() -> None:
    target = Target.from_connection(connection())
    assert target.flight_uri == "grpc://localhost:15002"
    assert target.spark_connect_url == "sc://localhost:15002/;use_ssl=false"


def test_token_and_tls_and_ipv6() -> None:
    target = Target.from_connection(connection(host="::1", password="a;b", extra='{"tls": "true"}'))
    assert target.flight_uri == "grpc+tls://[::1]:15002"
    assert target.spark_connect_url == "sc://[::1]:15002/;use_ssl=true;token=a%3Bb"
    assert "a;b" not in repr(target)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"host": "krishiv.example", "password": "secret"}, "in the clear"),
        ({"extra": '{"tls": "yes"}'}, "true or false"),
        ({"extra": '{"ca_certificate": "/ca.pem"}'}, "needs `tls`"),
    ],
)
def test_refusals(kwargs: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Target.from_connection(connection(**kwargs))


def test_pyspark_takes_no_ca_file() -> None:
    target = Target.from_connection(connection(extra='{"tls": true, "ca_certificate": "/ca.pem"}'))
    with pytest.raises(ValueError, match="GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"):
        _ = target.spark_connect_url


def test_schema_quoting() -> None:
    assert _quote("a.b`c") == "`a`.`b``c`"


def test_the_operators_database_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    statements: list[str] = []

    class Cursor:
        description = ()

        def execute(self, sql: str, parameters: object = None) -> None:
            statements.append(sql)

        def fetch_arrow_table(self) -> pa.Table:
            return pa.table({})

        def close(self) -> None:
            pass

    class Raw:
        def cursor(self) -> Cursor:
            return Cursor()

    monkeypatch.setattr(flight, "connect", lambda *args, **kwargs: Raw())
    monkeypatch.setattr(KrishivHook, "target", property(lambda _: Target(schema="from_connection")))
    hook = KrishivHook(krishiv_conn_id="k")
    hook.get_conn()
    # What `SQLExecuteQueryOperator(database=...)` does.
    hook.schema = "asked"
    hook.get_conn()
    hook.schema = "lake.sales"
    hook.get_conn()
    assert statements == ["USE NAMESPACE `from_connection`", "USE NAMESPACE `asked`", "USE `lake`.`sales`"]


def test_the_spark_address_takes_a_token_without_tls_only_by_the_name_localhost() -> None:
    assert Target(token="t").spark_connect_url == "sc://localhost:15002/;use_ssl=false;token=t"
    with pytest.raises(ValueError, match="only to `localhost`"):
        _ = Target(host="127.0.0.1", token="t").spark_connect_url


def test_fetchmany_of_no_rows_returns_none_of_them() -> None:
    class Raw:
        description = (("id",),)

        def execute(self, sql: str, parameters: object = None) -> None:
            pass

        def fetch_arrow_table(self) -> pa.Table:
            return pa.table({"id": [1, 2]})

    cursor = _Cursor(Raw())
    cursor.execute("SELECT id")
    assert cursor.fetchmany(0) == []
    assert cursor.fetchmany() == [(1,)]
