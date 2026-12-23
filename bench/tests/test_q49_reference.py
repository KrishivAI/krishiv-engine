"""DuckDB's text of TPC-DS q49 ranks equal decimal quotients alike, as Spark does (issue #1461)."""

from __future__ import annotations

import duckdb

from krishiv_bench import paths, runner

# (channel table, returns table, column prefixes, order key suffix, returned amount column)
CHANNELS = [
    ("web_sales", "web_returns", "ws", "wr", "order_number", "return_amt"),
    ("catalog_sales", "catalog_returns", "cs", "cr", "order_number", "return_amount"),
    ("store_sales", "store_returns", "ss", "sr", "ticket_number", "return_amt"),
]


def _database() -> duckdb.DuckDBPyConnection:
    """Three items per channel whose currency ratios are exactly 1/3; as doubles the last two differ."""
    con = duckdb.connect()
    con.execute("CREATE TABLE date_dim AS SELECT 1 AS d_date_sk, 2001 AS d_year, 12 AS d_moy")
    items = "(VALUES (1, 10000.02), (2, 10000.01), (3, 10000.03)) t(item, amt)"
    for sales, returns, s, r, order, amount in CHANNELS:
        con.execute(
            f"CREATE TABLE {sales} AS SELECT item AS {s}_item_sk, item AS {s}_{order}, 1 AS {s}_sold_date_sk, "
            f"3 AS {s}_quantity, CAST(3 * amt AS DECIMAL(7,2)) AS {s}_net_paid, "
            f"CAST(5 AS DECIMAL(7,2)) AS {s}_net_profit FROM {items}"
        )
        con.execute(
            f"CREATE TABLE {returns} AS SELECT item AS {r}_item_sk, item AS {r}_{order}, "
            f"1 AS {r}_return_quantity, CAST(amt AS DECIMAL(7,2)) AS {r}_{amount} FROM {items}"
        )
    return con


def _ranks(sql: str) -> set[tuple[str, int, int, int]]:
    return {(row[0], row[1], row[3], row[4]) for row in _database().execute(sql).fetchall()}


def test_duckdb_q49_ties_equal_quotients() -> None:
    (query,) = runner.load_queries("tpcds", "duckdb", ["q49"])
    assert _ranks(query.sql) == {(c, item, 1, 1) for c in ("web", "catalog", "store") for item in (1, 2, 3)}


def test_the_shared_q49_text_does_not_tie_them_on_duckdb() -> None:
    """The fixture reproduces the fault; if DuckDB ever divides decimals exactly, the override can go."""
    shared = (paths.queries_dir("tpcds") / "q49.sql").read_text()
    assert _ranks(shared) == {
        (c, item, 1, 1 if item == 1 else 2) for c in ("web", "catalog", "store") for item in (1, 2, 3)
    }
