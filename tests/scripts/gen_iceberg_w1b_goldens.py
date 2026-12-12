# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL and long docstring lines)
"""Iceberg W1 golden (b) from a real Spark + Iceberg run (0.4 W1/W3): DELETE, UPDATE, MERGE and a serializable DELETE race.

Writes ``<out>/w1b-rowlevel.json``: a list of cases, each ``{name, conf, statements: [{sql, ok, rows | error}]}``. After
each write the case records the table's newest snapshot ``operation`` and the stable summary counters (added/deleted
records and files) from ``<table>.snapshots``. Nothing is hand-written. Cases: DELETE (partition-aligned = metadata-only,
row-level, no match), UPDATE, MERGE (matched / not matched / not matched by source, cardinality violation), both
``write.*.mode`` values, and ``race_serializable_delete_vs_disjoint_append``: a slow DELETE (a UDF sleeps) races an INSERT
into a disjoint partition, under serializable and snapshot isolation.

    GEN=gen_iceberg_w1b_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import sys
import threading
import time

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record, new_snapshots, snapshot_ids


def record(spark, sql: str) -> dict:
    try:
        df = spark.sql(sql)
        if df.columns and sql.lstrip().upper().startswith(("SELECT", "WITH")):
            rows = sorted(json.dumps(r.asDict(recursive=True), sort_keys=True, default=str) for r in df.collect())
            return {"sql": sql, "ok": True, "rows": rows}
        return {"sql": sql, "ok": True}
    except Exception as e:  # Spark's own and Iceberg's JVM errors, without Py4J's wrapper text
        return {"sql": sql, "ok": False, "error": error_record(e)}


def case(spark, name: str, table: str, statements: list[str]) -> dict:
    out = []
    for s in statements:
        write = s.lstrip().upper().startswith(("DELETE", "UPDATE", "MERGE"))
        before = snapshot_ids(spark, table) if write else None
        r = record(spark, s)
        if before is not None and r["ok"]:
            added = new_snapshots(spark, table, before)
            r["new_snapshots"] = len(added)
            r["snapshots"] = added  # empty when the statement committed nothing
        out.append(r)
    return {"name": name, "statements": out}


def race(spark, isolation: str, out: str) -> dict:
    """A DELETE whose UDF holds the scan open, an INSERT into a disjoint partition committed meanwhile.

    The overlap is established, not hoped for: the UDF creates a marker on its first call (the DELETE has planned
    against the seed snapshot and is scanning), the INSERT waits for the marker, and the UDF blocks until the INSERT
    has returned. The generator fails if the DELETE was not still running when the INSERT committed.
    """
    t = f"o.db.race_{isolation}"
    marker, release = os.path.join(out, f"race_{isolation}.started"), os.path.join(out, f"race_{isolation}.release")
    for f in (marker, release):
        if os.path.exists(f):
            os.remove(f)
    spark.sql(
        f"CREATE TABLE {t} (id INT, p STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ('write.delete.isolation-level'='{isolation}','write.delete.mode'='copy-on-write')"
    )
    spark.sql(f"INSERT INTO {t} VALUES (1,'a'),(2,'a'),(3,'b')")
    seed = snapshot_ids(spark, t)
    deleter, appender = spark.newSession(), spark.newSession()

    def slow(_x):
        open(marker, "a").close()
        deadline = time.time() + 120
        while not os.path.exists(release) and time.time() < deadline:
            time.sleep(0.2)
        return True

    deleter.udf.register("slow", slow, "boolean")
    result: dict = {}

    def delete():
        result["delete"] = record(deleter, f"DELETE FROM {t} WHERE p = 'a' AND slow(id)")

    th = threading.Thread(target=delete)
    th.start()
    deadline = time.time() + 120
    while not os.path.exists(marker):
        if time.time() > deadline or not th.is_alive():
            raise RuntimeError(f"race {isolation}: the DELETE never started scanning")
        time.sleep(0.2)
    result["append"] = record(appender, f"INSERT INTO {t} VALUES (4,'c')")
    overlapped = th.is_alive()  # the DELETE has not returned although the INSERT has
    open(release, "a").close()
    th.join()
    for f in (marker, release):
        os.remove(f)
    if not overlapped:
        raise RuntimeError(f"race {isolation}: the INSERT did not commit while the DELETE was running")
    result["append_committed_during_delete"] = True
    reader = spark.newSession()  # fresh catalog: this session's table cache predates both commits
    result["rows"] = record(reader, f"SELECT * FROM {t}")["rows"]
    result["snapshots"] = new_snapshots(spark, t, set())
    result["snapshots_after_seed"] = new_snapshots(spark, t, seed)
    return {"name": f"race_{isolation}_delete_vs_disjoint_append", "isolation": isolation, **result}


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-w1b-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    cases = []
    for mode in ("copy-on-write", "merge-on-read"):
        t = "o.db." + mode.replace("-", "_")
        props = f"'write.delete.mode'='{mode}','write.update.mode'='{mode}','write.merge.mode'='{mode}','format-version'='2'"
        cases.append(
            case(
                spark,
                f"delete_update_merge_{mode}",
                t,
                [
                    f"CREATE TABLE {t} (id INT, p STRING, v STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ({props})",
                    f"INSERT INTO {t} VALUES (1,'a','x'),(2,'a','y'),(3,'b','z'),(4,'b','w'),(5,'c','q')",
                    f"DELETE FROM {t} WHERE p = 'c'",  # whole partition: metadata-only
                    f"SELECT * FROM {t}",
                    f"DELETE FROM {t} WHERE id = 1",  # row-level
                    f"DELETE FROM {t} WHERE id = 99",  # no match
                    f"SELECT * FROM {t}",
                    f"UPDATE {t} SET v = 'u' WHERE id = 2",
                    f"UPDATE {t} SET v = 'nope' WHERE id = 99",
                    f"UPDATE {t} SET p = 'z' WHERE id = 3",  # moves a row across partitions
                    f"SELECT * FROM {t}",
                    f"""MERGE INTO {t} t USING (SELECT 2 AS id, 'a' AS p, 'm' AS v UNION ALL SELECT 6, 'd', 'n') s ON t.id = s.id
                        WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *""",
                    f"SELECT * FROM {t}",
                    f"""MERGE INTO {t} t USING (SELECT 4 AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE
                        WHEN NOT MATCHED BY SOURCE AND t.p = 'd' THEN DELETE""",
                    f"SELECT * FROM {t}",
                    f"""MERGE INTO {t} t USING (SELECT 2 AS id, 'q' AS v UNION ALL SELECT 2, 'r') s ON t.id = s.id
                        WHEN MATCHED THEN UPDATE SET v = s.v""",  # cardinality violation
                    f"DELETE FROM {t} WHERE id IN (SELECT id FROM {t} WHERE v = 'm')",
                    f"SELECT * FROM {t}",
                    f"DELETE FROM {t}",  # no predicate
                    f"SELECT count(*) AS n FROM {t}",
                ],
            )
        )
    for iso in ("serializable", "snapshot"):
        cases.append(race(spark, iso, out))
    with open(os.path.join(out, "w1b-rowlevel.json"), "w") as f:
        f.write(json.dumps(cases, indent=2, sort_keys=True).replace(os.path.join(out, "wh"), "<warehouse>") + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
