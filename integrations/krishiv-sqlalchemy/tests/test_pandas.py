# SPDX-License-Identifier: Apache-2.0
"""pandas over the dialect: ``read_sql``, ``read_sql_table`` and ``to_sql``."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import pytest
import sqlalchemy as sa

pd = pytest.importorskip("pandas")


@pytest.fixture
def connection() -> Iterator[sa.Connection]:
    engine = sa.create_engine("krishiv:///")
    with engine.connect() as connection:
        yield connection
    engine.dispose()


@pytest.fixture
def name(connection: sa.Connection) -> Iterator[str]:
    name = f"p_{uuid.uuid4().hex}"
    yield name
    connection.exec_driver_sql(f"DROP TABLE IF EXISTS {name}")


def test_to_sql_writes_and_both_readers_return_it(connection: sa.Connection, name: str) -> None:
    frame = pd.DataFrame({"i": range(25_000), "x": [i / 2 for i in range(25_000)], "s": ["a", None] * 12_500})
    frame.to_sql(name, connection, index=False)
    pd.testing.assert_frame_equal(pd.read_sql(f"SELECT * FROM {name} ORDER BY i", connection), frame, check_dtype=False)
    table = pd.read_sql_table(name, connection).sort_values("i", ignore_index=True)
    pd.testing.assert_frame_equal(table, frame, check_dtype=False)
    # A statement writes a file: the rows went in by batches, not one at a time.
    files = connection.exec_driver_sql(
        f"SELECT count(*) FROM (SELECT DISTINCT input_file_name() FROM {name})"
    ).scalar_one()
    assert 0 < files <= 25 * 4


def test_to_sql_with_its_index_replaces_and_appends(connection: sa.Connection, name: str) -> None:
    pd.DataFrame({"a": [1]}).to_sql(name, connection)
    pd.DataFrame({"a": [2, 3]}).to_sql(name, connection, if_exists="replace")
    pd.DataFrame({"a": [4]}).to_sql(name, connection, if_exists="append")
    got = pd.read_sql(sa.text(f"SELECT a FROM {name} WHERE a > :low ORDER BY a"), connection, params={"low": 2})
    assert got["a"].tolist() == [3, 4]


def test_to_sql_of_wide_rows_of_long_strings(connection: sa.Connection, name: str) -> None:
    frame = pd.DataFrame({f"c{i}": ["x" * 2_000] * 1_000 for i in range(20)})
    frame.to_sql(name, connection, index=False)
    assert connection.exec_driver_sql(f"SELECT count(*), sum(length(c19)) FROM {name}").one() == (1000, 2_000_000)


def test_read_sql_returns_exact_values(connection: sa.Connection) -> None:
    frame = pd.read_sql(
        "SELECT CAST('1.50' AS DECIMAL(4,2)) AS d, DATE'2024-02-29' AS day, TIMESTAMP'2024-01-02 03:04:05' AS ts, "
        "named_struct('f', 1) AS st",
        connection,
        coerce_float=False,
    )
    row = frame.iloc[0]
    assert (str(row["d"]), str(row["day"]), row["st"]) == ("1.50", "2024-02-29", {"f": 1})
    assert (row["ts"].year, row["ts"].minute) == (2024, 4)
