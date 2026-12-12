# SPDX-License-Identifier: Apache-2.0
"""Helpers shared by the Iceberg W1/W3 golden generators (run under spark-submit; imported from the script directory).

``error_record`` turns any exception into ``{class, sqlstate, message, java_class}`` without Py4J's wrapper text, and
the snapshot helpers read ``<table>.snapshots`` through a fresh session (the Iceberg table cache of a long-lived
session predates later commits) and take "the snapshots a write added" by id-set difference.
"""

import contextlib

from pyspark.errors import AnalysisException, PySparkException

COUNTER_KEYS = (
    "added-records",
    "deleted-records",
    "added-data-files",
    "deleted-data-files",
    "added-delete-files",
    "total-records",
)


def error_record(e: Exception) -> dict:
    """The error as the JVM raised it: Spark class + SQLSTATE when it has them, else the Java class and first line."""
    if isinstance(e, PySparkException):
        return {
            "class": e.getErrorClass(),
            "sqlstate": e.getSqlState(),
            "message": str(e).split("\n")[0],
            "java_class": None,
        }
    je = getattr(e, "java_exception", None)  # a Py4JJavaError PySpark did not convert
    if je is None:
        return {"class": None, "sqlstate": None, "message": str(e).split("\n")[0][:300], "java_class": None}
    cond = state = None
    with contextlib.suppress(Exception):  # only SparkThrowable has these; py4j raises Py4JError otherwise
        cond, state = je.getCondition(), je.getSqlState()
    return {
        "class": cond,
        "sqlstate": state,
        "message": (je.getMessage() or "").split("\n")[0][:300],
        "java_class": je.getClass().getName(),
    }


def snapshots(spark, table: str) -> list[dict]:
    rows = (
        spark.newSession()
        .sql(f"SELECT snapshot_id, operation, summary FROM {table}.snapshots ORDER BY committed_at, snapshot_id")
        .collect()
    )
    return [{"id": r["snapshot_id"], "operation": r["operation"], "summary": dict(r["summary"])} for r in rows]


def snapshot_ids(spark, table: str) -> set:
    try:
        return {s["id"] for s in snapshots(spark, table)}
    except AnalysisException:  # the table does not exist yet (any other failure must surface)
        return set()


def new_snapshots(spark, table: str, before: set) -> list[dict]:
    """The snapshots added since ``before``: operation and the stable counters (ids are run-specific and dropped)."""
    return [
        {"operation": s["operation"], **{k: s["summary"][k] for k in COUNTER_KEYS if k in s["summary"]}}
        for s in snapshots(spark, table)
        if s["id"] not in before
    ]
