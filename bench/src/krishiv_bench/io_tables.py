# SPDX-License-Identifier: Apache-2.0
"""Table-format cases of ``krishiv-io-bench``: one table's life on an engine that speaks Spark SQL.

The steps run in order on a fresh table: write, append, delete (deletion vectors), scan, merge, compaction. Each
engine builds its own table from the neutral Parquet input, and after every step reads it back; the answer must equal
the one DuckDB computes from the source for that state.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from . import io_data

TABLES = ("delta",)
STEPS = ("write", "append", "delete", "scan", "merge", "compaction")

_APPENDED = "(SELECT * FROM src UNION ALL SELECT * FROM src)"
_DELETED = f"(SELECT * FROM {_APPENDED} WHERE id % 10 != 0)"
# What MERGE leaves: matched rows take qty + 1 from the source row; source rows the delete removed come back as
# new rows.
_MERGED = (
    f"(SELECT id, category, amount, IF(id % 7 = 0, qty + 1, qty) AS qty, day, note FROM {_DELETED} "
    "UNION ALL SELECT * FROM src WHERE id % 7 = 0 AND id % 10 = 0)"
)
_STATES = {
    "write": "src",
    "append": _APPENDED,
    "delete": _DELETED,
    "scan": _DELETED,
    "merge": _MERGED,
    "compaction": _MERGED,
}


def expected(source: Path) -> dict[str, list]:
    """The summary row of the table after each step, computed by DuckDB from the source file."""
    import duckdb

    select = ", ".join(e.replace("AS STRING", "AS VARCHAR") for e in io_data.summary_exprs("parquet"))
    with duckdb.connect() as con:
        quoted = str(source).replace("'", "''")
        con.execute(f"CREATE VIEW src AS SELECT * FROM read_parquet('{quoted}')")
        return {
            step: io_data.normalise(con.execute(f"SELECT {select} FROM {state} AS t").fetchone())
            for step, state in _STATES.items()
        }


def run_step(spark: Any, step: str, source: str, table: str) -> None:
    name = f"delta.`{table}`"
    if step in ("write", "append"):
        spark.read.parquet(source).write.format("delta").mode("append").save(table)
    elif step == "delete":
        spark.sql(f"DELETE FROM {name} WHERE id % 10 = 0").collect()
    elif step == "merge":
        spark.sql(
            f"MERGE INTO {name} t USING (SELECT * FROM parquet.`{source}` WHERE id % 7 = 0) u ON t.id = u.id "
            "WHEN MATCHED THEN UPDATE SET qty = u.qty + 1 WHEN NOT MATCHED THEN INSERT *"
        ).collect()
    elif step == "compaction":
        spark.sql(f"OPTIMIZE {name}").collect()


def create(spark: Any, table: str) -> None:
    """The empty table, with deletion vectors on: not part of any timed step."""
    spark.sql(
        f"CREATE TABLE delta.`{table}` ({io_data.SCHEMA_DDL}) USING delta "
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    ).collect()


def read_summary(spark: Any, table: str) -> list:
    row = spark.read.format("delta").load(table).selectExpr(*io_data.summary_exprs("parquet")).collect()[0]
    return io_data.normalise(tuple(row))


def lifecycle(driver: Any, source: str, table: str, rows: int, want: dict[str, list]) -> dict[str, dict[str, Any]]:
    """One table's life on one engine: a sample per step. A step that fails or answers wrong ends the life; the
    steps after it are failed, as their starting state is not the one they are checked against."""
    out: dict[str, dict[str, Any]] = {}
    broken = None
    for step in STEPS:
        if broken:
            out[step] = {"status": "failed", "error": f"not run: the {broken} step before it did not succeed"}
            continue
        spark = driver.engine.spark
        try:
            if step == "write":
                create(spark, table)
            if step == "scan":
                answer, seconds, measure = _measured(driver, lambda sp=spark: read_summary(sp, table))
            else:
                _, seconds, measure = _measured(driver, lambda sp=spark, s=step: run_step(sp, s, source, table))
                answer = read_summary(spark, table)
        except Exception as e:  # an engine's error is a result of the case, not the end of the run
            out[step] = {"status": "failed", "error": f"{type(e).__name__}: {e}"[:500]}
            broken = step
            continue
        ok = answer == want[step]
        out[step] = {
            "status": "ok" if ok else "wrong",
            "answer": answer,
            "seconds": seconds,
            "bytes": None,
            "cpu_seconds": measure.cpu_seconds,
            "peak_rss_bytes": measure.peak_rss_bytes,
        }
        if not ok:
            broken = step
    return out


def _measured(driver: Any, call):
    driver.engine.begin_measure()
    t0 = time.perf_counter()
    try:
        result = call()
        seconds = time.perf_counter() - t0
    finally:
        measure = driver.engine.end_measure()
    return result, seconds, measure
