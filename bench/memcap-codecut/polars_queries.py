# SPDX-License-Identifier: Apache-2.0
"""The four queries as Polars lazy plans, each ending in a Parquet sink (the same result sink as the SQL engines).

Written from the query descriptions of the CodeCut article (2026-12-01) and TPC-H; no code is taken from it.
"""

import polars as pl


def scan(name: str) -> pl.LazyFrame:
    return pl.scan_parquet(f"/data/{name}")


def q1_groupby(out: str) -> None:
    taxi = scan("taxi/yellow_tripdata_2024-*.parquet")
    hour = pl.col("tpep_pickup_datetime").dt.truncate("1h").alias("pickup_hour")
    keys = [pl.col("PULocationID"), pl.col("DOLocationID"), hour]
    aggs = [pl.len().alias("trips"), pl.col("fare_amount").mean().alias("avg_fare")]
    taxi.group_by(keys).agg(aggs).sink_parquet(out)


def q2_join(out: str) -> None:
    joined = scan("rides.parquet").join(scan("payments.parquet"), on="trip_id", how="inner")
    joined.group_by("PULocationID").agg(pl.col("tip_amount").mean().alias("avg_tip")).sink_parquet(out)


def q3_orderby(out: str) -> None:
    cols = ["trip_id", "PULocationID", "DOLocationID", "tpep_pickup_datetime"]
    scan("rides.parquet").select(cols).sort(["tpep_pickup_datetime", "trip_id"]).sink_parquet(out)


def q4_tpch_q18(out: str) -> None:
    lineitem = scan("tpch/lineitem.parquet")
    large_orders = (
        lineitem.group_by("l_orderkey")
        .agg(pl.col("l_quantity").sum().alias("order_qty"))
        .filter(pl.col("order_qty") > 300)
        .select("l_orderkey")
    )
    result = (
        scan("tpch/customer.parquet")
        .join(scan("tpch/orders.parquet"), left_on="c_custkey", right_on="o_custkey")
        .join(large_orders, left_on="o_orderkey", right_on="l_orderkey")
        .join(lineitem, left_on="o_orderkey", right_on="l_orderkey")
        .group_by(["c_name", "c_custkey", "o_orderkey", "o_orderdate", "o_totalprice"])
        .agg(pl.col("l_quantity").sum().alias("sum_qty"))
        .sort(["o_totalprice", "o_orderdate"], descending=[True, False])
        .head(100)
    )
    result.sink_parquet(out)


QUERIES = {"q1_groupby": q1_groupby, "q2_join": q2_join, "q3_orderby": q3_orderby, "q4_tpch_q18": q4_tpch_q18}
