# SPDX-License-Identifier: Apache-2.0
"""Table-format cases of ``krishiv-io-bench``: one table's life on an engine that speaks Spark SQL.

The steps run in order on a fresh table: write, append, delete (deletion vectors), scan, merge, compaction. Each
engine builds its own table from the neutral Parquet input, and after every step reads it back; the answer must equal
the one DuckDB computes from the source for that state.
"""

from __future__ import annotations

import os
import time
import uuid
from pathlib import Path
from typing import Any

from . import io_data

TABLES = ("delta", "iceberg")
STEPS = ("write", "append", "delete", "scan", "merge", "compaction")

# The Iceberg REST catalog of docker-compose.io-iceberg.yml, as this host and as the Spark container reach it. Its
# warehouse is on the compose MinIO; the credentials are the compose file's development ones.
# In every table, namespace and object prefix of this run: the catalog keeps them, and a process id comes again.
RUN = uuid.uuid4().hex[:12]
CATALOG = "lake"
NAMESPACE = f"{CATALOG}.io_bench"
BUCKET = "krishiv-io-bench"
# The ports of the compose files, with their overrides.
_MINIO_PORT = os.environ.get("MINIO_S3_PORT") or "19100"
_ICEBERG_PORT = os.environ.get("ICEBERG_REST_PORT") or "18281"
MINIO = {"endpoint": f"127.0.0.1:{_MINIO_PORT}", "access_key": "krishiv", "secret_key": "krishiv-bench-secret"}
# What a Krishiv server needs to read and write the bucket. It has no catalog, so a build without one takes it.
KRISHIV_STORAGE_CONF = [
    # A server reads and writes a catalog table's files only under these prefixes.
    ("krishiv.io.objectStore.allowedPrefixes", f"s3://{BUCKET}"),
    ("fs.s3a.endpoint", f"http://{MINIO['endpoint']}"),
    ("fs.s3a.path.style.access", "true"),
    ("fs.s3a.access.key", MINIO["access_key"]),
    ("fs.s3a.secret.key", MINIO["secret_key"]),
]
KRISHIV_ICEBERG_CONF = [
    ("krishiv.catalog.lake.type", "iceberg-rest"),
    ("krishiv.catalog.lake.uri", f"http://127.0.0.1:{_ICEBERG_PORT}"),
    ("krishiv.catalog.lake.allowInsecure", "true"),
    ("krishiv.catalog.lake.storage", "allowed-prefixes"),
    ("krishiv.catalog.lake.option.write", "true"),
    *KRISHIV_STORAGE_CONF,
]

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


def step_rows(want: dict[str, list], rows: int) -> dict[str, int]:
    """The rows each step works on, for its rows per second: the rows written, appended or read, and for ``delete``
    and ``merge`` the rows of the table they start from."""
    live = {step: want[step][0] for step in STEPS}
    return {
        "write": rows,
        "append": rows,
        "delete": live["append"],
        "scan": live["scan"],
        "merge": live["delete"],
        "compaction": live["compaction"],
    }


def make_bucket() -> None:
    """The warehouse bucket on the compose MinIO, if it is not there."""
    from pyarrow import fs

    s3 = fs.S3FileSystem(
        endpoint_override=MINIO["endpoint"],
        access_key=MINIO["access_key"],
        secret_key=MINIO["secret_key"],
        scheme="http",
        allow_bucket_creation=True,
    )
    s3.create_dir(BUCKET)


def _name(fmt: str, table: str) -> str:
    """The table in SQL: a Delta table is a path, an Iceberg one a name in the catalog."""
    if fmt != "delta":
        return table
    quoted = table.replace("`", "``")
    return f"delta.`{quoted}`"


def run_step(spark: Any, fmt: str, step: str, source: str, table: str) -> None:
    name = _name(fmt, table)
    if step in ("write", "append"):
        frame = spark.read.parquet(source)
        if fmt == "delta":
            frame.write.format("delta").mode("append").save(table)
        else:
            frame.writeTo(table).append()
    elif step == "delete":
        spark.sql(f"DELETE FROM {name} WHERE id % 10 = 0").collect()
    elif step == "merge":
        quoted = source.replace("`", "``")
        spark.sql(
            f"MERGE INTO {name} t USING (SELECT * FROM parquet.`{quoted}` WHERE id % 7 = 0) u ON t.id = u.id "
            "WHEN MATCHED THEN UPDATE SET qty = u.qty + 1 WHEN NOT MATCHED THEN INSERT *"
        ).collect()
    elif step == "compaction":
        if fmt == "delta":
            metrics = spark.sql(f"OPTIMIZE {name}").collect()[0]["metrics"]
            rewritten = metrics["numFilesRemoved"]
            if skipped := metrics["totalFilesSkipped"]:  # the rows per second count every row of the table
                raise RuntimeError(f"compaction skipped {skipped} files: the time does not cover the whole table")
        else:
            _, namespace, leaf = table.split(".")
            # Without rewrite-all, a group of fewer than five files is left alone and the call does nothing.
            rewritten = spark.sql(
                f"CALL {CATALOG}.system.rewrite_data_files(table => '{namespace}.{leaf}', "
                "options => map('rewrite-all', 'true'))"
            ).collect()[0]["rewritten_data_files_count"]
        if not rewritten:
            raise RuntimeError("compaction rewrote no file: there is nothing to time")


def create(spark: Any, fmt: str, table: str) -> None:
    """The empty table: not part of any timed step. Delta has deletion vectors on; Iceberg has its defaults, so
    ``DELETE`` and ``MERGE`` rewrite files (copy-on-write) on both engines."""
    if fmt == "iceberg":
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {NAMESPACE}").collect()
        spark.sql(f"CREATE TABLE {table} ({io_data.SCHEMA_DDL}) USING iceberg").collect()
        return
    spark.sql(
        f"CREATE TABLE {_name(fmt, table)} ({io_data.SCHEMA_DDL}) USING delta "
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    ).collect()


def read_summary(spark: Any, fmt: str, table: str) -> list:
    frame = spark.read.format("delta").load(table) if fmt == "delta" else spark.table(table)
    row = frame.selectExpr(*io_data.summary_exprs("parquet")).collect()[0]
    return io_data.normalise(tuple(row))


def lifecycle(driver: Any, fmt: str, source: str, table: str, want: dict[str, list]) -> dict[str, dict[str, Any]]:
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
                create(spark, fmt, table)
            if step == "scan":
                answer, seconds, measure = _measured(driver, lambda sp=spark: read_summary(sp, fmt, table))
            else:
                _, seconds, measure = _measured(driver, lambda sp=spark, s=step: run_step(sp, fmt, s, source, table))
                answer = read_summary(spark, fmt, table)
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
