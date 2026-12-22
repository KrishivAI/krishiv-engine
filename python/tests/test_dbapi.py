# SPDX-License-Identifier: Apache-2.0
"""``krishiv.dbapi`` against the embedded engine (PEP 249)."""

from __future__ import annotations

import datetime as dt
import threading
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest

import krishiv.dbapi as dbapi

pytest.importorskip("pyarrow")


@pytest.fixture
def connection() -> Iterator[Any]:
    with dbapi.connect() as c:
        yield c


def _all(connection: Any, sql: str, parameters: Any = None) -> list[tuple[Any, ...]]:
    with connection.cursor() as cursor:
        return cursor.execute(sql, parameters).fetchall()


def test_module_globals_and_error_classes() -> None:
    assert (dbapi.apilevel, dbapi.threadsafety, dbapi.paramstyle) == ("2.0", 1, "qmark")
    assert issubclass(dbapi.InterfaceError, dbapi.Error)
    for name in ("DataError", "OperationalError", "IntegrityError", "InternalError", "ProgrammingError"):
        assert issubclass(getattr(dbapi, name), dbapi.DatabaseError)
    assert issubclass(dbapi.NotSupportedError, dbapi.DatabaseError)
    assert not issubclass(dbapi.Warning, dbapi.Error)


def test_description_and_fetch_methods(connection: Any) -> None:
    cursor = connection.cursor()
    with pytest.raises(dbapi.ProgrammingError):
        cursor.fetchone()
    cursor.execute("SELECT id, CAST(id AS STRING) AS s FROM range(6) ORDER BY id")
    assert [d[0] for d in cursor.description] == ["id", "s"]
    assert cursor.description[0][1] == dbapi.NUMBER
    assert cursor.description[1][1] == dbapi.STRING
    assert cursor.rowcount == -1
    assert cursor.fetchone() == (0, "0")
    assert cursor.fetchmany() == [(1, "1")]
    assert cursor.fetchmany(2) == [(2, "2"), (3, "3")]
    assert list(cursor) == [(4, "4"), (5, "5")]
    assert cursor.fetchone() is None
    assert cursor.fetchall() == []
    cursor.execute("SELECT id FROM range(4) ORDER BY id")
    assert cursor.fetchone() == (0,)
    assert cursor.fetch_arrow_table().column(0).to_pylist() == [1, 2, 3]
    cursor.execute("SELECT id FROM range(2) ORDER BY id")
    assert cursor.fetch_record_batch().read_all().num_rows == 2
    cursor.close()
    with pytest.raises(dbapi.InterfaceError):
        cursor.execute("SELECT 1")


def test_values_of_the_returned_types(connection: Any) -> None:
    (row,) = _all(
        connection,
        "SELECT true, 1.5D, CAST('1.25' AS DECIMAL(5,2)), 'x', X'00ff', DATE'2024-02-29', "
        "TIMESTAMP'2024-01-02 03:04:05', array(1, 2), map('a', 1), named_struct('f', 1), NULL",
    )
    assert row[:6] == (True, 1.5, Decimal("1.25"), "x", b"\x00\xff", dt.date(2024, 2, 29))
    assert row[6].replace(tzinfo=None) == dt.datetime(2024, 1, 2, 3, 4, 5)
    assert row[7:] == ([1, 2], [("a", 1)], {"f": 1}, None)


@pytest.mark.parametrize("sql", ["SELECT parse_json('1') AS c", "SELECT INTERVAL '1' YEAR AS c"])
def test_refused_types_name_the_column(connection: Any, sql: str) -> None:
    with pytest.raises(dbapi.NotSupportedError, match="'c'"):
        connection.cursor().execute(sql)


def test_scalar_parameters_are_bound_not_substituted(connection: Any) -> None:
    moment = dt.datetime(2024, 5, 6, 7, 8, 9, tzinfo=dt.UTC)
    values = ["it's ? ${spark.app.name} --", 7, 1.5, None, True, Decimal("2.50"), dt.date(2024, 1, 1), b"\x01"]
    (row,) = _all(connection, "SELECT ?, ?, ?, ?, ?, ?, ?, ?", values)
    assert list(row) == values
    assert _all(connection, "SELECT ? = TIMESTAMP'2024-05-06 07:08:09'", [moment]) == [(True,)]
    with pytest.raises(dbapi.NotSupportedError):
        _all(connection, "SELECT ?", [[1]])
    with pytest.raises(dbapi.ProgrammingError):
        _all(connection, "SELECT ?", "x")
    with pytest.raises(dbapi.ProgrammingError):
        _all(connection, "SELECT ?", [1, 2])


def test_repeated_parameterized_statements(connection: Any) -> None:
    cursor = connection.cursor()
    for i in range(200):
        assert cursor.execute("SELECT ? + 1", [i]).fetchall() == [(i + 1,)]


def test_errors_are_the_pep_classes_and_rollback_keeps_them(connection: Any) -> None:
    with pytest.raises(dbapi.ProgrammingError) as caught:
        _all(connection, "SELECT * FROM no_such_table_anywhere")
    connection.rollback()
    assert "TABLE_OR_VIEW_NOT_FOUND" in str(caught.value)
    with pytest.raises(dbapi.DatabaseError):
        _all(connection, "SELECT CAST('x' AS INT)")
    connection.commit()
    with pytest.raises(dbapi.NotSupportedError):
        connection.autocommit = False


def test_row_counts_and_commands_run_once(tmp_path: Any) -> None:
    with dbapi.connect(f"krishiv:///?spark.sql.warehouse.dir={tmp_path}") as c:
        cursor = c.cursor()
        cursor.execute("CREATE TABLE dbapi_counts (a INT) USING parquet")
        assert cursor.rowcount == -1
        cursor.execute("INSERT INTO dbapi_counts VALUES (1)")
        assert cursor.rowcount == -1
        cursor.executemany("INSERT INTO dbapi_counts VALUES (?)", [[2], [3]])
        assert cursor.rowcount == -1
        cursor.executemany("INSERT INTO dbapi_counts VALUES (?)", [])
        assert cursor.execute("SELECT a FROM dbapi_counts ORDER BY a").fetchall() == [(1,), (2,), (3,)]
        with pytest.raises(dbapi.Error, match="1 of 2 parameter lists had run"):
            cursor.executemany("INSERT INTO dbapi_counts VALUES (CAST(? AS INT))", [["4"], ["x"]])


def test_conf_and_schema_stay_on_their_connection(tmp_path: Any) -> None:
    key = "spark.sql.shuffle.partitions"
    with dbapi.connect() as plain:
        before = _all(plain, f"SET {key}")
        with dbapi.connect(conf={key: "3"}) as own:
            assert _all(own, f"SET {key}") == [(key, "3")]
        assert _all(plain, f"SET {key}") == before
    with dbapi.connect(f"krishiv:///?spark.sql.warehouse.dir={tmp_path}") as c:
        _all(c, "CREATE DATABASE dbapi_ns")
        for url in (f"krishiv:///dbapi_ns?spark.sql.warehouse.dir={tmp_path}",):
            with dbapi.connect(url) as scoped:
                assert _all(scoped, "SELECT current_schema()") == [("dbapi_ns",)]
    with dbapi.connect(catalog="spark_catalog", schema="default") as c:
        assert _all(c, "SELECT current_catalog(), current_schema()") == [("spark_catalog", "default")]
    with pytest.raises(dbapi.ProgrammingError, match=r"no catalog|not found|NOT_FOUND"):
        dbapi.connect(catalog="no_such_catalog")


def test_cancel_ends_only_that_cursors_statement(connection: Any) -> None:
    slow = connection.cursor()
    raised: list[BaseException] = []

    def run() -> None:
        try:
            slow.execute("SELECT count(*) FROM range(1000000000000) WHERE id % 7 = 3").fetchall()
        except dbapi.Error as e:
            raised.append(e)

    worker = threading.Thread(target=run)
    worker.start()
    for _ in range(600):
        slow.cancel()
        worker.join(0.1)
        if not worker.is_alive():
            break
    assert not worker.is_alive()
    assert raised
    assert isinstance(raised[0], dbapi.OperationalError)
    assert _all(connection, "SELECT 1") == [(1,)]


def test_connect_refuses_what_it_does_not_accept() -> None:
    with pytest.raises(dbapi.InterfaceError):
        dbapi.connect(token="t")
    with pytest.raises(dbapi.InterfaceError):
        dbapi.connect("krishiv:///?token=t")
    with pytest.raises(dbapi.InterfaceError):
        dbapi.connect(no_such_option=1)
    closed = dbapi.connect()
    closed.close()
    closed.close()
    with pytest.raises(dbapi.InterfaceError):
        closed.cursor()
