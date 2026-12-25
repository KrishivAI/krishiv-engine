"""DuckDB's text of TPC-DS q21 leaves out a ratio of exactly 2/3, as Spark does (issue #1461)."""

from __future__ import annotations

import duckdb

from krishiv_bench import paths, runner

# item: (quantity before 2000-03-11, quantity after it)
QUANTITIES = {
    "below": (300, 199),
    "two_thirds": (300, 200),
    "above": (300, 201),
    "one_and_a_half": (200, 300),
    "over": (200, 301),
    "nothing_before": (0, 5),
}


def _kept(sql: str) -> set[str]:
    con = duckdb.connect()
    con.execute("CREATE TABLE warehouse AS SELECT 1 AS w_warehouse_sk, 'w' AS w_warehouse_name")
    con.execute(
        "CREATE TABLE date_dim AS SELECT * FROM (VALUES (1, DATE '2000-03-01'), (2, DATE '2000-03-20')) "
        "t(d_date_sk, d_date)"
    )
    con.execute("CREATE TABLE item (i_item_sk INTEGER, i_item_id VARCHAR, i_current_price DECIMAL(7,2))")
    con.execute(
        "CREATE TABLE inventory (inv_item_sk INTEGER, inv_warehouse_sk INTEGER, inv_date_sk INTEGER, "
        "inv_quantity_on_hand INTEGER)"
    )
    for sk, (item, (before, after)) in enumerate(QUANTITIES.items()):
        con.execute("INSERT INTO item VALUES (?, ?, 1.00)", [sk, item])
        con.execute("INSERT INTO inventory VALUES (?, 1, 1, ?), (?, 1, 2, ?)", [sk, before, sk, after])
    return {row[1] for row in con.execute(sql).fetchall()}


def test_duckdb_q21_bounds_are_the_ones_spark_uses() -> None:
    (query,) = runner.load_queries("tpcds", "duckdb", ["q21"])
    assert _kept(query.sql) == {"above", "one_and_a_half"}


def test_the_shared_q21_text_keeps_two_thirds_on_duckdb() -> None:
    """The fixture reproduces the fault; if DuckDB ever divides decimals exactly, the override can go."""
    shared = (paths.queries_dir("tpcds") / "q21.sql").read_text()
    assert _kept(shared) == {"two_thirds", "above", "one_and_a_half"}
