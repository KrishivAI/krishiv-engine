# SPDX-License-Identifier: Apache-2.0
"""Iceberg MERGE goldens from a real Spark + Iceberg run (0.4 SH6): the cardinality rule and the insert-only MERGE.

Writes ``<out>/merge.json``: ``{"cardinality": [...], "races": [...]}``. Each cardinality case runs one MERGE on a fresh
copy-on-write table and records its result or error, the snapshots it added and the rows left. They cover when Spark
checks that a target row matches one source row (any MATCHED clause, also one that does not fire) and when it does not
(no MATCHED clause; one unconditional DELETE alone). The races hold a MERGE in its scan while an INSERT into the same
partition commits: a MERGE with only NOT MATCHED clauses against one that also has a MATCHED clause, both serializable.

``merge_on_read`` holds the same cases and races on merge-on-read tables, the races also under ``snapshot`` isolation,
and ``file_races``: the MERGE updates a row while a DELETE of another row of its file, or a compaction, commits.
``clauses`` runs statements without duplicate source rows in both modes, on a table whose first file already has a
deleted row. Snapshots in these two also record the position-delete counters.

    GEN=gen_iceberg_merge_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import sys

from pyspark.sql import SparkSession

from gen_iceberg_w1e_goldens import held_race, record
from iceberg_golden_common import new_snapshots, snapshot_ids, snapshots

COW = "'write.merge.mode'='copy-on-write','write.merge.isolation-level'='serializable','format-version'='2'"
MOR = COW.replace("copy-on-write", "merge-on-read") + ",'write.delete.mode'='merge-on-read'"
DELETE_KEYS = ("added-position-deletes", "added-position-delete-files", "total-position-deletes", "total-delete-files")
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

# Source rows: id 1 (matches), id 9 (new), a NULL key (never matches). Target id 2 is deleted before the MERGE.
ONE_EACH = "(SELECT * FROM VALUES (1, 'a', 'q'), (9, 'a', 'n'), (CAST(NULL AS INT), 'b', 'null') AS v(id, p, v))"
NO_MATCH = "(SELECT * FROM VALUES (7, 'a', 'q') AS v(id, p, v))"
CLAUSES = {
    "update_only": (ONE_EACH, "WHEN MATCHED THEN UPDATE SET v = s.v"),
    "delete_only": (ONE_EACH, "WHEN MATCHED THEN DELETE"),
    "insert_only": (ONE_EACH, "WHEN NOT MATCHED THEN INSERT *"),
    "by_source_delete": (ONE_EACH, "WHEN NOT MATCHED BY SOURCE THEN DELETE"),
    "by_source_update": (ONE_EACH, "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = 'gone'"),
    "update_moves_partition": (ONE_EACH, "WHEN MATCHED THEN UPDATE SET p = 'b'"),
    "all_clauses": (
        ONE_EACH,
        "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE",
    ),
    "matched_changes_nothing": (NO_MATCH, "WHEN MATCHED THEN UPDATE SET v = s.v"),
    "deleted_row_is_not_matched": (DUP, "WHEN MATCHED THEN UPDATE SET v = s.v"),
}


def with_deletes(spark, t: str, before: set) -> list[dict]:
    """The new snapshots with their position-delete counters (merge-on-read)."""
    new = [s for s in snapshots(spark, t) if s["id"] not in before]
    counters = [{k: s["summary"][k] for k in DELETE_KEYS if k in s["summary"]} for s in new]
    return [{**a, **b} for a, b in zip(new_snapshots(spark, t, before), counters, strict=True)]


def merge_case(spark, name: str, source: str, clauses: str, props: str, suffix: str = "", seed=(SEED,)) -> dict:
    t = f"o.db.{name}{suffix}"
    spark.sql(f"CREATE TABLE {t} (id INT, p STRING, v STRING) USING iceberg PARTITIONED BY (p) TBLPROPERTIES ({props})")
    for s in seed:
        spark.sql(s.format(t=t))
    before = snapshot_ids(spark, t)
    merge = f"MERGE INTO {{t}} t USING {source} s ON t.id = s.id {clauses}"
    result = record(spark, merge.format(t=t))
    del result["sql"]
    return {
        "name": name,
        "merge": merge.format(t="<t>"),
        "result": result,
        "snapshots": (with_deletes if suffix else new_snapshots)(spark, t, before),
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
    cardinality = [merge_case(spark, n, s, c, COW) for n, (s, c) in CARDINALITY.items()]
    cardinality_mor = [merge_case(spark, n, s, c, MOR, "_mor") for n, (s, c) in CARDINALITY.items()]
    deleted = (SEED, "DELETE FROM {t} WHERE id = 2")
    clauses_by_mode = {
        mode: [merge_case(spark, n, s, c, props, suffix, deleted) for n, (s, c) in CLAUSES.items()]
        for mode, props, suffix in (("copy-on-write", COW, "_c"), ("merge-on-read", MOR, "_m"))
    }
    # The INSERT adds the key the MERGE is about to insert. The source is a range: Spark folds a constant one into
    # `t.id = 9`, which prunes the target's files, and then nothing is scanned to hold.
    source = "(SELECT CAST(id AS INT) AS id, 'a' AS p, 'held' AS v FROM range(9, 10))"
    held = f"MERGE INTO {{{{t}}}} t USING {source} s ON t.id = s.id AND slow(t.id) {{clauses}}"
    race_clauses = (
        ("insert_only_vs_same_key_insert", "WHEN NOT MATCHED THEN INSERT *"),
        ("upsert_vs_same_key_insert", "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"),
    )

    def races(props: str, suffix: str = "") -> list[dict]:
        other = "INSERT INTO {t} VALUES (9,'a','other')"
        return [
            held_race(spark, out, name + suffix, props, [SEED], held.format(clauses=clauses), other)
            for name, clauses in race_clauses
        ]

    # The other statement touches the file of the row the MERGE updates: a DELETE of another row of it, a compaction.
    update = held.replace("range(9, 10)", "range(2, 3)").format(clauses="WHEN MATCHED THEN UPDATE SET v = s.v")
    file_changes = (
        ("update_vs_delete_in_same_file", "DELETE FROM {t} WHERE id = 1"),
        (
            "update_vs_rewrite_data_files",
            "CALL o.system.rewrite_data_files(table => '{t}', options => map('rewrite-all','true'))",
        ),
    )

    def file_races(props: str, suffix: str) -> list[dict]:
        return [held_race(spark, out, name + suffix, props, [SEED], update, other) for name, other in file_changes]

    snapshot_mor = MOR.replace("serializable", "snapshot")
    doc = {
        "spark": spark.version,
        "cardinality": cardinality,
        "races": races(COW),
        "clauses": clauses_by_mode,
        "merge_on_read": {
            "cardinality": cardinality_mor,
            "races": races(MOR, "_mor") + races(snapshot_mor, "_mor_snapshot"),
            "file_races": file_races(MOR, "_mor") + file_races(snapshot_mor, "_mor_snapshot"),
        },
    }
    with open(os.path.join(out, "merge.json"), "w") as f:
        f.write(json.dumps(doc, indent=2, sort_keys=True).replace(os.path.join(out, "wh"), "<warehouse>") + "\n")
    spark.stop()


if __name__ == "__main__":
    main()
