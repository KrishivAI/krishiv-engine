# SPDX-License-Identifier: Apache-2.0
"""Iceberg changelog goldens from a real Spark 4.1.0 + iceberg-spark-runtime 1.12.0 run (P4-T025).

Writes small tables into a Hadoop catalog whose warehouse is mounted at ``/wh`` and records what Spark's
``create_changelog_view`` procedure gives for every pair of a snapshot and one of its ancestors: the view's columns
and its rows, or the error. Snapshot ids are written as indexes into the table's ``snapshots`` list (commit order).

Run it from the repository root:

    OUT=$(mktemp -d); chmod 777 "$OUT"  # the container's user (185) writes it
    docker run --rm -e TZ=UTC -v "$OUT:/wh" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_changelog_goldens.py /wh

delete the ``*.crc`` files, then replace ``tests/fixtures/iceberg-1.12.0/changelog/`` with ``$OUT``.
"""

import glob
import json
import os
import sys
from typing import Any

from pyspark.sql import SparkSession

WAREHOUSE = "/wh"

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.o.type", "hadoop")
    .config("spark.sql.catalog.o.warehouse", WAREHOUSE)
    .config("spark.sql.catalog.o.cache-enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
sql = spark.sql


def create(name: str, columns: str, more: str = "", version: int = 2, mode: str = "copy-on-write") -> str:
    props = ", ".join(f"'write.{op}.mode'='{mode}'" for op in ["delete", "update", "merge"])
    sql(
        f"CREATE TABLE o.db.{name} ({columns}) USING iceberg {more} "
        f"TBLPROPERTIES ('format-version'='{version}', 'write.distribution-mode'='none', {props})"
    )
    return f"o.db.{name}"


def rows_of(t: str, first: int, last: int) -> None:
    sql(f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, concat('n', id) FROM range({first}, {last + 1})")


def cow() -> str:
    """Appends, then copy-on-write DELETE, UPDATE and MERGE (rows carried over), a compaction and an append."""
    t = create("cow", "id BIGINT, name STRING")
    rows_of(t, 1, 5)
    rows_of(t, 6, 8)
    sql(f"DELETE FROM {t} WHERE id = 2")
    sql(f"UPDATE {t} SET name = 'u' WHERE id = 7")
    sql(
        f"MERGE INTO {t} t USING (SELECT * FROM VALUES (3L, 'm3'), (9L, 'm9') AS v(id, name)) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    sql(f"CALL o.system.rewrite_data_files(table => 'db.cow', options => map('rewrite-all', 'true'))")
    rows_of(t, 10, 11)
    return "cow"


def duplicates() -> str:
    """Equal rows: one copy of a repeated row is appended again, then every copy is deleted."""
    t = create("duplicates", "id BIGINT, name STRING")
    sql(f"INSERT INTO {t} VALUES (1, 'same'), (1, 'same'), (2, 'other')")
    sql(f"INSERT INTO {t} VALUES (1, 'same')")
    sql(f"DELETE FROM {t} WHERE id = 1")
    return "duplicates"


def overwritten() -> str:
    """A partitioned table: a partition dropped by a metadata-only DELETE and one replaced by INSERT OVERWRITE."""
    t = create("overwritten", "id BIGINT, part STRING", "PARTITIONED BY (part)")
    sql(f"INSERT INTO {t} VALUES (1, 'a'), (2, 'a'), (3, 'b'), (4, 'c')")
    sql(f"DELETE FROM {t} WHERE part = 'b'")
    sql(f"INSERT OVERWRITE {t} VALUES (5, 'z'), (6, 'z')")
    return "overwritten"


def evolved() -> str:
    """A column added, renamed and dropped between the snapshots of one history, and one added after the last."""
    t = create("evolved", "id BIGINT, name STRING")
    rows_of(t, 1, 3)
    sql(f"ALTER TABLE {t} ADD COLUMN extra INT")
    sql(f"INSERT INTO {t} VALUES (4, 'n4', 40)")
    sql(f"ALTER TABLE {t} RENAME COLUMN name TO label")
    sql(f"DELETE FROM {t} WHERE id = 2")
    sql(f"ALTER TABLE {t} DROP COLUMN extra")
    sql(f"INSERT INTO {t} VALUES (5, 'n5')")
    sql(f"ALTER TABLE {t} ADD COLUMN later STRING")
    return "evolved"


def rolled_back() -> str:
    """Two appends, a rollback to the first and another append: the second snapshot leaves the history."""
    t = create("rolled_back", "id BIGINT, name STRING")
    rows_of(t, 1, 2)
    first = sql(f"SELECT snapshot_id FROM {t}.snapshots").collect()[0][0]
    rows_of(t, 3, 4)
    sql(f"CALL o.system.rollback_to_snapshot('db.rolled_back', {first}L)")
    rows_of(t, 5, 6)
    return "rolled_back"


def pos_deletes() -> str:
    """A merge-on-read DELETE: a position delete file."""
    t = create("pos_deletes", "id BIGINT, name STRING", mode="merge-on-read")
    rows_of(t, 1, 6)
    sql(f"DELETE FROM {t} WHERE id = 3")
    rows_of(t, 7, 8)
    return "pos_deletes"


def dvs() -> str:
    """A merge-on-read DELETE on format version 3: a deletion vector."""
    t = create("dvs", "id BIGINT, name STRING", version=3, mode="merge-on-read")
    rows_of(t, 1, 6)
    sql(f"DELETE FROM {t} WHERE id = 3")
    rows_of(t, 7, 8)
    return "dvs"


def error_of(e: Exception) -> str:
    """The first line of the root Java exception."""
    java = getattr(e, "java_exception", None) or getattr(e, "_origin", None)
    text = java.toString() if java is not None else str(e)
    lines = [line.strip() for line in str(e).splitlines()]
    causes = [line.removeprefix("Caused by: ") for line in lines if line.startswith("Caused by: ")]
    return causes[-1] if causes else text.splitlines()[0]


def view(name: str, snapshots: list[int], start: int, end: int) -> dict[str, Any]:
    out: dict[str, Any] = {"start": snapshots.index(start), "end": snapshots.index(end)}
    try:
        sql(
            f"CALL o.system.create_changelog_view(table => 'db.{name}', changelog_view => 'changes', options => "
            f"map('start-snapshot-id', '{start}', 'end-snapshot-id', '{end}'))"
        )
        df = spark.table("changes")
        out["columns"] = df.columns
        rows = []
        for r in df.collect():
            row = r.asDict()
            row["_commit_snapshot_id"] = snapshots.index(row["_commit_snapshot_id"])
            rows.append([row[c] for c in df.columns])
        out["rows"] = sorted(rows, key=lambda row: json.dumps(row))
    except Exception as e:  # the refusal is the golden
        out["error"] = error_of(e)
    spark.catalog.dropTempView("changes")
    return out


def golden(name: str) -> dict[str, Any]:
    meta = sql(
        f"SELECT snapshot_id, parent_id, operation FROM o.db.{name}.snapshots ORDER BY committed_at, snapshot_id"
    ).collect()
    snapshots = [r["snapshot_id"] for r in meta]
    parents = {r["snapshot_id"]: r["parent_id"] for r in meta}
    ranges = []
    for end in snapshots:
        start = parents[end]
        while start is not None:
            ranges.append(view(name, snapshots, start, end))
            start = parents[start]
    versions = glob.glob(f"{WAREHOUSE}/db/{name}/metadata/v*.metadata.json")
    latest = max(versions, key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
    return {
        "metadata": f"file:{latest}",
        "snapshots": snapshots,
        "operations": [r["operation"] for r in meta],
        "parents": [None if parents[s] is None else snapshots.index(parents[s]) for s in snapshots],
        "ranges": ranges,
    }


def main() -> None:
    sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    out: dict[str, Any] = {}
    for scenario in [cow, duplicates, overwritten, evolved, rolled_back, pos_deletes, dvs]:
        name = scenario()
        out[name] = golden(name)
    out["_oracle"] = {"spark": spark.version, "iceberg": "1.12.0"}
    with open(os.path.join(WAREHOUSE, "EXPECTED.json"), "w") as f:
        json.dump(out, f, indent=1, sort_keys=True)
    spark.stop()


if __name__ == "__main__":
    if sys.argv[1:] != [WAREHOUSE]:
        sys.exit(f"usage: gen_iceberg_changelog_goldens.py {WAREHOUSE}  (mount the output directory at {WAREHOUSE})")
    main()
