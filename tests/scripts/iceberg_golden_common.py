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
        java_class = None
        if e.getErrorClass() is None:  # PySpark converted a plain Java exception: keep its class
            origin = getattr(e, "_origin", None)
            if origin is not None:
                with contextlib.suppress(Exception):
                    java_class = origin.getClass().getName()
            java_class = java_class or type(e).__name__
        return {
            "class": e.getErrorClass(),
            "sqlstate": e.getSqlState(),
            "parameters": dict(e.getMessageParameters() or {}),
            "message": str(e).split("\n")[0],
            "java_class": java_class,
        }
    je = getattr(e, "java_exception", None)  # a Py4JJavaError PySpark did not convert
    if je is None:
        first = str(e).split("\n")[0][:300]
        return {"class": None, "sqlstate": None, "parameters": {}, "message": first, "java_class": None}
    cond = state = None
    parameters = {}
    with contextlib.suppress(Exception):  # only SparkThrowable has these; py4j raises Py4JError otherwise
        cond, state = je.getCondition(), je.getSqlState()
        parameters = dict(je.getMessageParameters())
    return {
        "class": cond,
        "sqlstate": state,
        "parameters": parameters,
        "message": (je.getMessage() or "").split("\n")[0][:300],
        "java_class": je.getClass().getName(),
    }


def snapshots(spark, table: str, same_session: bool = False) -> list[dict]:
    """``same_session``: read in ``spark`` itself (a catalog that lives in memory is empty in a new session)."""
    rows = (
        (spark if same_session else spark.newSession())
        .sql(f"SELECT snapshot_id, operation, summary FROM {table}.snapshots ORDER BY committed_at, snapshot_id")
        .collect()
    )
    return [{"id": r["snapshot_id"], "operation": r["operation"], "summary": dict(r["summary"])} for r in rows]


def snapshot_ids(spark, table: str, same_session: bool = False) -> set:
    try:
        return {s["id"] for s in snapshots(spark, table, same_session)}
    except AnalysisException:  # the table does not exist yet (any other failure must surface)
        return set()


def new_snapshots(spark, table: str, before: set, same_session: bool = False) -> list[dict]:
    """The snapshots added since ``before``: operation and the stable counters (ids are run-specific and dropped)."""
    return [
        {"operation": s["operation"], **{k: s["summary"][k] for k in COUNTER_KEYS if k in s["summary"]}}
        for s in snapshots(spark, table, same_session)
        if s["id"] not in before
    ]
