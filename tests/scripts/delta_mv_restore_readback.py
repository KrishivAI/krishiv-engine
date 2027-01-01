# SPDX-License-Identifier: Apache-2.0
"""Spark 4.2.0 + delta-spark 4.4.1 reads the tables a Krishiv stream sink put back to an earlier epoch.

``<out>/KRISHIV-RESTORE.json`` (the ignored Rust test ``krishiv_restores_a_stream_sinks_table``) names each table, the
rows Krishiv reads at each version, the restore's version and the ``txn`` versions the table must hold: the sink's
epoch, which the restore lowered, the writer token and the generation. For each table Spark compares:

- the rows of every version, and that the restored version has the rows of the one restored to;
- the operation in the table's history;
- the ``txn`` state replayed from the commits, then from delta-spark's own checkpoint. A replay that kept the highest
  version of a ``txn`` instead of the newest would show the epoch from before the restore (4) in the ``_plain`` tables,
  which end at epoch 3.

Then Spark appends a row. Run through ``tests/scripts/delta_mv_restore_readback.sh``.
"""

import json
import os
import sys

from pyspark.sql import DataFrame, SparkSession


def session():
    return (
        SparkSession.builder.appName("krishiv-delta-restore")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def snapshot(spark, path):
    """The table's log and its newest snapshot, read from the files again."""
    logs = spark._jvm.org.apache.spark.sql.delta.DeltaLog
    logs.clearCache()
    log = logs.forTable(spark._jsparkSession, path)
    return log, log.update(False, *[spark._jvm.scala.Option.empty()] * 2)


# The restore's own entry, by which a repeat of it is found.
REPEAT = "krishiv.idempotency:restore:"


def txns(spark, snap):
    """The ``txn`` versions by application id, without the restore's own entry, which must be there once."""
    rows = DataFrame(snap.stateDF(), spark).where("txn IS NOT NULL").select("txn.appId", "txn.version").collect()
    found = {r[0]: r[1] for r in rows}
    if len(found) != len(rows):
        raise AssertionError(f"one application id twice: {rows}")
    if [v for k, v in found.items() if k.startswith(REPEAT)] != [1]:
        raise AssertionError(f"not one entry of the restore: {rows}")
    return {k: v for k, v in found.items() if not k.startswith(REPEAT)}


def rows_of(df):
    return sorted([r[0], r[1]] for r in df.select("k", "v").collect())


def main():
    out = sys.argv[1]
    with open(os.path.join(out, "KRISHIV-RESTORE.json")) as f:
        tables = json.load(f)
    spark = session()
    problems = []

    def same(what, spark_has, krishiv):
        if spark_has != krishiv:
            problems.append(f"{what}:\n  Krishiv {krishiv}\n  Spark   {spark_has}")

    for t in tables:
        name, path = t["path"], os.path.join(out, t["path"])
        read = {}
        for at in t["versions"]:
            df = spark.read.format("delta").option("versionAsOf", at["version"]).load(path)
            read[at["version"]] = rows_of(df)
            same(f"{name}: rows of version {at['version']}", read[at["version"]], at["rows"])
        same(f"{name}: rows of the restore", read[t["restore"]], read[t["restored_to"]])
        history = {r["version"]: r["operation"] for r in spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect()}
        same(f"{name}: operation", history[t["restore"]], "RESTORE")

        log, snap = snapshot(spark, path)
        same(f"{name}: txn from the commits", txns(spark, snap), t["txns"])
        log.checkpoint()
        _, snap = snapshot(spark, path)
        same(f"{name}: checkpoint used", snap.logSegment().checkpointProvider().version(), snap.version())
        same(f"{name}: txn from the checkpoint", txns(spark, snap), t["txns"])

        spark.sql(f"INSERT INTO delta.`{path}` VALUES (100, 1000)")
        last = rows_of(spark.read.format("delta").load(path))
        same(f"{name}: rows after Spark's append", last, [*t["versions"][-1]["rows"], [100, 1000]])
        print(f"{name}: {len(t['versions'])} versions, txn {t['txns']}", flush=True)
    if problems:
        sys.exit("\n".join(problems))


if __name__ == "__main__":
    main()
