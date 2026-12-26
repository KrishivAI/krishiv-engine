# SPDX-License-Identifier: Apache-2.0
"""Iceberg MERGE goldens from a real Spark + Iceberg run (0.4 SH6): the cardinality rule and the insert-only MERGE.

Writes ``<out>/merge.json``: ``{"cardinality": [...], "races": [...]}``. Each cardinality case runs one MERGE on a fresh
copy-on-write table and records its result or error, the snapshots it added and the rows left. They cover when Spark
checks that a target row matches one source row (any MATCHED clause, also one that does not fire) and when it does not
(no MATCHED clause; one unconditional DELETE alone). The races hold a MERGE in its scan while an INSERT into the same
partition commits: a MERGE with only NOT MATCHED clauses against one that also has a MATCHED clause, both serializable.

    GEN=gen_iceberg_merge_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import sys

from pyspark.sql import SparkSession

from gen_iceberg_w1e_goldens import held_race, record
from iceberg_golden_common import new_snapshots, snapshot_ids

COW = "'write.merge.mode'='copy-on-write','write.merge.isolation-level'='serializable','format-version'='2'"
SEED = "INSERT INTO {t} VALUES (1,'a','x'),(2,'a','y'),(3,'b','z')"
DUP = "(SELECT 2 AS id, 'a' AS p, 'q' AS v UNION ALL SELECT 2, 'a', 'r')"  # two source rows for target id 2
DUP_NEW = "(SELECT 9 AS id, 'a' AS p, 'q' AS v UNION ALL SELECT 9, 'a', 'r')"  # two source rows, no target row

# name -> (source, clauses)
CARDINALITY = {
    "matched_update": (DUP, "WHEN MATCHED THEN UPDATE SET v = s.v"),
    "matched_delete_alone": (DUP, "WHEN MATCHED THEN DELETE"),
    "matched_delete_and_insert": (DUP, "WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *"),
    "matched_delete_conditional": (DUP, "WHEN MATCHED AND s.v = 'q' THEN DELETE"),
    "matched_delete_condition_true": (DUP, "WHEN MATCHED AND true THEN DELETE"),
    "matched_clause_never_fires": (DUP, "WHEN MATCHED AND s.v = 'none' THEN UPDATE SET v = s.v"),
    "matched_one_pair_fires": (DUP, "WHEN MATCHED AND s.v = 'q' THEN UPDATE SET v = s.v"),
    "matched_two_deletes": (DUP, "WHEN MATCHED AND s.v = 'q' THEN DELETE WHEN MATCHED THEN DELETE"),
    "insert_only_matching_duplicates": (DUP, "WHEN NOT MATCHED THEN INSERT *"),
    "insert_only_new_duplicates": (DUP_NEW, "WHEN NOT MATCHED THEN INSERT *"),
    "update_with_new_duplicates": (DUP_NEW, "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"),
    "by_source_only": (DUP, "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = 'gone'"),
    "by_source_and_insert": (DUP, "WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE"),
    "by_source_and_matched_delete": (DUP, "WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE THEN DELETE"),
}


def cardinality_case(spark, name: str, source: str, clauses: str) -> dict:
    t = f"o.db.{name}"
    spark.sql(f"CREATE TABLE {t} (id INT, p STRING, v STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ({COW})")
    spark.sql(SEED.format(t=t))
    before = snapshot_ids(spark, t)
    merge = f"MERGE INTO {{t}} t USING {source} s ON t.id = s.id {clauses}"
    result = record(spark, merge.format(t=t))
    del result["sql"]
    return {
        "name": name,
        "merge": merge.format(t="<t>"),
        "result": result,
        "snapshots": new_snapshots(spark, t, before),
        "rows": record(spark.newSession(), f"SELECT * FROM {t}")["rows"],
    }


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-merge-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    cardinality = [cardinality_case(spark, n, s, c) for n, (s, c) in CARDINALITY.items()]
    # The INSERT adds the key the MERGE is about to insert. The source is a range: Spark folds a constant one into
    # `t.id = 9`, which prunes the target's files, and then nothing is scanned to hold.
    source = "(SELECT CAST(id AS INT) AS id, 'a' AS p, 'held' AS v FROM range(9, 10))"
    held = f"MERGE INTO {{{{t}}}} t USING {source} s ON t.id = s.id AND slow(t.id) {{clauses}}"
    races = [
        held_race(spark, out, name, COW, [SEED], held.format(clauses=clauses), "INSERT INTO {t} VALUES (9,'a','other')")
        for name, clauses in (
            ("insert_only_vs_same_key_insert", "WHEN NOT MATCHED THEN INSERT *"),
            (
                "upsert_vs_same_key_insert",
                "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *",
            ),
        )
    ]
    doc = {"spark": spark.version, "cardinality": cardinality, "races": races}
    with open(os.path.join(out, "merge.json"), "w") as f:
        f.write(json.dumps(doc, indent=2, sort_keys=True).replace(os.path.join(out, "wh"), "<warehouse>") + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
