# SPDX-License-Identifier: Apache-2.0
"""Synthetic `rides` and `payments` tables (100M rows each, shared `trip_id`), for the join query when the NYC taxi
files are not on disk. Same columns and value ranges as the article describes (trip_id; zone ids 1..265; fares, tips
in dollars; five payment columns); NOT the taxi data, so its numbers are labelled synthetic wherever they are reported.

usage: synth_rides.py <data dir> [rows]
"""

import sys
from pathlib import Path

import duckdb

root = Path(sys.argv[1])
rows = int(sys.argv[2]) if len(sys.argv) > 2 else 100_000_000
con = duckdb.connect()
con.execute("SET threads=4; SET preserve_insertion_order=true; SELECT setseed(0.42)")
con.execute(f"""
COPY (SELECT i AS trip_id,
             1 + (hash(i) % 265)::INT AS PULocationID,
             1 + (hash(i * 7 + 1) % 265)::INT AS DOLocationID,
             TIMESTAMP '2024-01-01' + to_seconds((hash(i * 13 + 5) % 26000000)::BIGINT) AS tpep_pickup_datetime,
             1 + (hash(i + 99) % 4)::INT AS passenger_count
      FROM range({rows}) t(i)) TO '{root}/rides.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)
""")
con.execute(f"""
COPY (SELECT i AS trip_id,
             round(3 + (hash(i * 3) % 6000) / 100.0, 2) AS fare_amount,
             round((hash(i * 5) % 1500) / 100.0, 2) AS tip_amount,
             round((hash(i * 11) % 300) / 100.0, 2) AS tolls_amount,
             round(5 + (hash(i * 3) % 6000) / 100.0 + (hash(i * 5) % 1500) / 100.0, 2) AS total_amount,
             1 + (hash(i * 17) % 4)::INT AS payment_type
      FROM range({rows}) t(i)) TO '{root}/payments.parquet' (FORMAT parquet, ROW_GROUP_SIZE 1000000)
""")
