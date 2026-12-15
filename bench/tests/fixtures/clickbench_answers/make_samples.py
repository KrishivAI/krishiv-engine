# SPDX-License-Identifier: Apache-2.0
"""Writes the texts in this folder: what DuckDB, Polars, DataFusion and Spark print for six small results.

    uv run python tests/fixtures/clickbench_answers/make_samples.py <out dir>

The texts come from the Python packages of the bench environment (duckdb 2.0.1, polars 2.2.0, datafusion 55.0.0,
pyspark 4.2.0), not from the command-line clients the ClickBench entries run; ``test_clickbench_answers.py`` holds
the lines that only the clients print. Only a subset of the files written is kept as fixtures.
"""

import contextlib
import datetime
import io
import sys
from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from datafusion import SessionContext
from pyspark.sql import SparkSession

QUERIES = [
    "SELECT COUNT(*) FROM t",
    "SELECT SUM(k), COUNT(*), AVG(f) FROM t",
    "SELECT MIN(d), MAX(d) FROM t",
    "SELECT k, s, f, d, u FROM t ORDER BY k LIMIT 10",
    "SELECT k, s FROM t ORDER BY k",
    "SELECT k FROM t WHERE k < 0",
]


def main(out: Path) -> None:
    n = 120
    table = pa.table(
        {
            "k": list(range(n)),
            "s": [("url|with|bars http://example.com/" + "x" * (i % 30)) if i % 7 else "" for i in range(n)],
            "f": [i / 3 if i % 5 else None for i in range(n)],
            "d": [datetime.date(2013, 7, 1 + i % 28) for i in range(n)],
            "u": ["привет мир", "日本語テキスト", 'q"uote', None] * (n // 4),
        }
    )
    data = str(out / "t.parquet")
    pq.write_table(table, data)

    con = duckdb.connect()
    con.sql(f"CREATE VIEW t AS SELECT * FROM '{data}'")
    for i, query in enumerate(QUERIES):
        (out / f"duckdb-{i}.txt").write_text(str(con.sql(query)))

    pl.Config.set_tbl_rows(-1)
    pl.Config.set_tbl_cols(-1)
    pl.Config.set_tbl_width_chars(-1)
    pl.Config.set_fmt_str_lengths(65535)
    hits = pl.scan_parquet(data)
    values = [
        hits.select(pl.len()).collect().item(),
        hits.select(a=pl.col("k").sum(), c=pl.len(), m=pl.col("f").mean()).collect().rows()[0],
        hits.select(a=pl.col("d").min(), b=pl.col("d").max()).collect().rows()[0],
        hits.sort("k").limit(10).collect(),
        hits.select("k", "s").sort("k").collect(),
        hits.filter(pl.col("k") < 0).select("k").collect(),
    ]
    for i, value in enumerate(values):
        (out / f"polars-{i}.txt").write_text(str(value) if isinstance(value, pl.DataFrame) else repr(value))

    ctx = SessionContext()
    ctx.register_parquet("t", data)
    for i, query in enumerate(QUERIES):
        (out / f"datafusion-{i}.txt").write_text(str(ctx.sql(query)))

    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.read.parquet(data).createOrReplaceTempView("t")
    for i, query in enumerate(QUERIES):
        text = io.StringIO()
        with contextlib.redirect_stdout(text):
            spark.sql(query).show(100)
        (out / f"spark-{i}.txt").write_text(text.getvalue())
    spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]))
