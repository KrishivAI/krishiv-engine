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
from krishiv.dbapi import _connection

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
    # One runtime per URL: connections of the same URL share its tables.
    url = f"krishiv:///?spark.sql.warehouse.dir={tmp_path}"
    with dbapi.connect(url) as c:
        c.cursor().execute("CREATE DATABASE dbapi_ns")
        with dbapi.connect(url, schema="dbapi_ns") as scoped:
            assert _all(scoped, "SELECT current_schema()") == [("dbapi_ns",)]
    with dbapi.connect(catalog="spark_catalog", schema="default") as c:
        assert _all(c, "SELECT current_catalog(), current_schema()") == [("spark_catalog", "default")]
    with pytest.raises(dbapi.ProgrammingError, match=r"no catalog|not found|NOT_FOUND"):
        dbapi.connect(catalog="no_such_catalog")


@pytest.mark.parametrize(
    ("statement", "word"),
    [("/* a **/ -- b\n (delete FROM t)", "delete"), ("/**//* * */update t", "update"), ("/*" + "*" * 50_000, None)],
)
def test_first_word_is_past_comments(statement: str, word: str | None) -> None:
    found = _connection._FIRST_WORD.match(statement)
    assert (found and found[1]) == word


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


@pytest.mark.parametrize(
    ("message", "kind", "sqlstate"),
    [
        (
            "UNAUTHORIZED: [FlightSQL] [KRISHIV_INSUFFICIENT_PERMISSIONS] no. SQLSTATE: 42501 (PermissionDenied; x)",
            dbapi.ProgrammingError,
            "42501",
        ),
        ("INTERNAL: [FlightSQL] [DIVIDE_BY_ZERO] Division by zero. SQLSTATE: 22012", dbapi.DataError, "22012"),
        ("INTERNAL: [FlightSQL] something else", dbapi.DatabaseError, None),
    ],
)
def test_server_error_text_gives_the_class_and_sqlstate(message: str, kind: type, sqlstate: str | None) -> None:
    from krishiv.dbapi._errors import from_adbc

    error = from_adbc(Exception(message))
    assert type(error) is kind
    assert error.sqlstate == sqlstate


def test_executemany_of_differing_lengths_keeps_the_last_result(connection: Any) -> None:
    cursor = connection.cursor()
    cursor.execute("SELECT 1")
    with pytest.raises(dbapi.ProgrammingError, match="differ in length"):
        cursor.executemany("SELECT ?", [(1,), (1, 2)])
    assert cursor.fetchall() == [(1,)]
