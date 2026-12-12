# SPDX-License-Identifier: Apache-2.0
"""Iceberg oracle goldens from a real Spark + Iceberg run (0.4 W3, IF-9): snapshot summaries and metadata tables.

Two records, written to ``<out>/summaries.json`` and ``<out>/metadata-tables.json``. Nothing here is a hand-written
expectation; the Krishiv tests that consume them compare their own record with these files.

``summaries``: for each write statement (INSERT, INSERT OVERWRITE, DELETE, UPDATE, MERGE, CTAS) on an unpartitioned
and an identity-partitioned table, each in copy-on-write and merge-on-read mode (format versions 2 and 3), the
snapshots the statement added: their ``operation`` and the whole ``summary`` map. Values that depend on file
layout or the clock (sizes, snapshot ids, ``engine-version``, ``app-id``, ``iceberg-version``) are replaced by the
fixed marker ``"<varies>"``; the KEYS are kept, since which keys a writer sets is the observable part
(``spark.insert.num-inserted-rows``-style counters are not in every Iceberg release: the run records what exists).

``metadata-tables``: for one fixed multi-snapshot fixture (appends, a delete, an overwrite, a branch, a tag, a
partition-spec evolution), every metadata table's column names, types and nullability (``DESCRIBE``), and its rows
with the varying values masked the same way. Row order is not specified by Iceberg, so rows are sorted by their JSON
text; consumers compare them as sets.

Run it from the repository root on the server (Docker and network; the runtime jar comes from Maven Central). The
Spark image and runtime artifact are parameters because the oracle moves to Spark 4.2 with this row; check that the
artifact exists for the Spark line before relying on the run:

    SPARK_IMAGE=apache/spark:4.2.0 ICEBERG_RT=org.apache.iceberg:iceberg-spark-runtime-4.2_2.13:1.12.0 \
        tests/scripts/iceberg_oracle_goldens.sh <out>

The script itself takes ``<out>`` and uses a Hadoop catalog in ``<out>/wh`` (absolute paths: mount ``<out>`` at the
same path).
"""

import json
import os
import re
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

VARIES = "<varies>"
# Summary keys whose value depends on the layout, the clock or the build.
VOLATILE_KEYS = {
    "added-files-size",
    "removed-files-size",
    "total-files-size",
    "added-position-deletes-size",  # not a Java key today; kept so a rename does not silently unmask
    "engine-version",
    "app-id",
    "spark.app.id",
    "iceberg-version",
    "snapshot-id",
    "manifest-list",
    "committed_at",
    "made_current_at",
    "timestamp_ms",
    "timestamp",
    "latest_snapshot_id",
    "parent_id",
    "snapshot_id",
    "id",
}
# Column names (metadata tables) that hold paths or sizes; masked wholesale.
VOLATILE_COLUMNS = {
    "file_path",
    "delete_file_path",
    "path",
    "manifest_path",
    "file",
    "latest_snapshot_timestamp_ms",
    "length",
    "file_size_in_bytes",
    "total_data_file_size_in_bytes",
}


def mask_map(m: dict | None) -> dict | None:
    if m is None:
        return None
    return {k: (VARIES if k in VOLATILE_KEYS else v) for k, v in sorted(m.items())}


def jsonable(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [jsonable(x) for x in v]
    if hasattr(v, "asDict"):
        return {k: jsonable(x) for k, x in v.asDict().items()}
    if isinstance(v, (bytes, bytearray)):
        b = bytes(v)
        if b.startswith(b"file:"):  # a delete file's bound on its file_path column: the host path
            return VARIES
        return "0x" + b.hex()  # lower/upper bounds: hex, not a Python bytes repr ("0x" keeps scrub off the digits)
    return str(v)


def mask_row(row: dict, depth: int = 0) -> dict:
    """Mask volatile values at every depth. Below the top level only the path/size columns apply: a nested ``id`` is a
    user column (``readable_metrics``), not a snapshot id."""
    out = {}
    for k, v in row.items():
        if k in VOLATILE_COLUMNS or (depth == 0 and k in VOLATILE_KEYS):
            out[k] = None if v is None else VARIES
        elif k == "summary" and isinstance(v, dict):
            out[k] = mask_map(v)
        elif isinstance(v, dict):
            out[k] = mask_row(v, depth + 1)
        elif isinstance(v, list):
            out[k] = [mask_row(x, depth + 1) if isinstance(x, dict) else x for x in v]
        else:
            out[k] = v
    return out


def mask_ids(v):
    """A bare JSON number of 15+ digits is a snapshot id or a timestamp: becomes the string ``"<id>"``, so the text
    stays valid JSON (the regex in ``scrub`` only sees ids inside strings)."""
    if isinstance(v, bool):
        return v
    if isinstance(v, int) and abs(v) >= 10**14:
        return "<id>"
    if isinstance(v, dict):
        return {k: mask_ids(x) for k, x in v.items()}
    if isinstance(v, list):
        return [mask_ids(x) for x in v]
    return v


def last_snapshot_ids(spark, t: str) -> set:
    return {r[0] for r in spark.sql(f"SELECT snapshot_id FROM {t}.snapshots").collect()}


def new_snapshots(spark, t: str, before: set) -> list:
    rows = spark.sql(
        f"SELECT snapshot_id, operation, summary FROM {t}.snapshots ORDER BY committed_at, snapshot_id"
    ).collect()
    return [
        {"operation": r["operation"], "summary": mask_map(dict(r["summary"]))}
        for r in rows
        if r["snapshot_id"] not in before
    ]


def make_table(spark, t: str, partitioned: bool, version: int, mode: str) -> None:
    part = "PARTITIONED BY (x)" if partitioned else ""
    spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(
        f"CREATE TABLE {t} (id BIGINT, x INT, name STRING) USING iceberg {part} TBLPROPERTIES ("
        f"'format-version'='{version}', 'write.delete.mode'='{mode}', 'write.update.mode'='{mode}', "
        f"'write.merge.mode'='{mode}')"
    )
    spark.sql(f"INSERT INTO {t} VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c'), (4, 2, 'd')")


STATEMENTS = {
    "insert": "INSERT INTO {t} VALUES (5, 3, 'e'), (6, 3, 'f')",
    "insert_empty": "INSERT INTO {t} SELECT * FROM {t} WHERE 1 = 0",
    "insert_overwrite_dynamic": "INSERT OVERWRITE {t} SELECT id, x, name FROM {t} WHERE x = 1",
    "delete_partition": "DELETE FROM {t} WHERE x = 2",
    "delete_rows": "DELETE FROM {t} WHERE id = 1",
    "delete_none": "DELETE FROM {t} WHERE id = 99",
    "update": "UPDATE {t} SET name = 'z' WHERE id = 2",
    "update_none": "UPDATE {t} SET name = 'z' WHERE id = 99",
    "merge": (
        "MERGE INTO {t} AS tgt USING (SELECT 1L AS id, 1 AS x, 'm' AS name UNION ALL SELECT 9L, 4, 'n') AS src "
        "ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name "
        "WHEN NOT MATCHED THEN INSERT *"
    ),
    "merge_delete": (
        "MERGE INTO {t} AS tgt USING (SELECT 3L AS id) AS src ON tgt.id = src.id WHEN MATCHED THEN DELETE"
    ),
}


def summaries(spark, out: str) -> None:
    result: dict = {}
    for version in (2, 3):
        for mode in ("copy-on-write", "merge-on-read"):
            for partitioned in (False, True):
                key = f"v{version}/{mode}/{'part' if partitioned else 'unpart'}"
                cases = {}
                for name, sql in STATEMENTS.items():
                    t = "o.db.s"
                    try:
                        make_table(spark, t, partitioned, version, mode)
                        before = last_snapshot_ids(spark, t)
                        spark.sql(sql.format(t=t))
                        cases[name] = {"snapshots": new_snapshots(spark, t, before)}
                    except Exception as e:  # the refusal IS the golden
                        cases[name] = {"error": error_record(e)}
                # CTAS creates the table itself.
                try:
                    spark.sql("DROP TABLE IF EXISTS o.db.ctas")
                    spark.sql(
                        f"CREATE TABLE o.db.ctas USING iceberg {'PARTITIONED BY (x)' if partitioned else ''} "
                        f"TBLPROPERTIES ('format-version'='{version}') AS SELECT * FROM VALUES "
                        "(1L, 1, 'a'), (2L, 2, 'b') AS v(id, x, name)"
                    )
                    cases["ctas"] = {"snapshots": new_snapshots(spark, "o.db.ctas", set())}
                except Exception as e:
                    cases["ctas"] = {"error": error_record(e)}
                result[key] = cases
    # A format-version 4 table: Iceberg 1.12 refuses or accepts it; Krishiv must refuse it (IF-9).
    try:
        spark.sql("DROP TABLE IF EXISTS o.db.v4")
        spark.sql("CREATE TABLE o.db.v4 (id BIGINT) USING iceberg TBLPROPERTIES ('format-version'='4')")
        result["v4_create"] = {"ok": True}
    except Exception as e:
        result["v4_create"] = {"error": error_record(e)}
    write(out, "summaries.json", result)


METADATA_TABLES = [
    "history",
    "metadata_log_entries",
    "snapshots",
    "refs",
    "manifests",
    "all_manifests",
    "files",
    "data_files",
    "delete_files",
    "all_files",
    "all_data_files",
    "all_delete_files",
    "entries",
    "all_entries",
    "partitions",
    "position_deletes",
]


def metadata_tables(spark, out: str) -> None:
    t = "o.db.fixture"
    spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql(
        f"CREATE TABLE {t} (id BIGINT, x INT, name STRING) USING iceberg PARTITIONED BY (x) TBLPROPERTIES ("
        "'format-version'='2', 'write.delete.mode'='merge-on-read')"
    )
    spark.sql(f"INSERT INTO {t} VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c')")
    spark.sql(f"INSERT INTO {t} VALUES (4, 2, 'd'), (5, 3, 'e')")
    spark.sql(f"DELETE FROM {t} WHERE id = 2")  # a position delete file
    spark.sql(f"ALTER TABLE {t} CREATE BRANCH b1")
    spark.sql(f"ALTER TABLE {t} CREATE TAG t1")
    spark.sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)")  # spec evolution
    spark.sql(f"INSERT INTO {t} VALUES (6, 3, 'f')")
    spark.sql(f"INSERT OVERWRITE {t} SELECT id, x, name FROM {t} WHERE x <> 3")
    # The overwrite replaced every data file and dropped the first delete file with them: write a
    # live one last, so delete_files, position_deletes and the partitions delete counters are not recorded empty.
    # Two rows of one file, one deleted: a delete matching a whole file drops the file instead.
    spark.sql(f"INSERT INTO {t} VALUES (7, 2, 'g'), (7, 2, 'h')")
    spark.sql(f"DELETE FROM {t} WHERE name = 'g'")
    result: dict = {}
    for m in METADATA_TABLES:
        full = f"{t}.{m}"
        try:
            desc = [
                {"col_name": r["col_name"], "data_type": r["data_type"]}
                for r in spark.sql(f"DESCRIBE TABLE {full}").collect()
            ]
            struct = json.loads(spark.table(full).schema.json())  # carries nullability
            rows = [mask_row(jsonable(r.asDict(recursive=True))) for r in spark.table(full).collect()]
            # Sort on the scrubbed text so the order does not depend on run-specific ids and UUIDs.
            rows.sort(key=lambda r: scrub(json.dumps(r, sort_keys=True), out))
            result[m] = {"describe": desc, "schema": struct, "rows": rows}
        except Exception as e:
            result[m] = {"error": error_record(e)}
    for m in ("delete_files", "position_deletes"):
        if not result[m].get("rows"):
            raise RuntimeError(f"{m} recorded no rows: {str(result[m])[:600]}")
    write(out, "metadata-tables.json", result)


def scrub(text: str, out: str) -> str:
    """Machine- and run-independent text: warehouse path, UUID file names, snapshot ids, timestamps."""
    text = text.replace(os.path.join(out, "wh"), "<warehouse>")
    text = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", text)
    text = re.sub(r"\b\d{15,}\b", "<id>", text)
    # Spark task ids in data-file names (00000-899-<uuid>-0-00001.parquet) count every task the session ran before.
    text = re.sub(r"\b\d{5}-\d+-<uuid>", "<part>-<task>-<uuid>", text)
    # Position-delete files record bounds/sizes of their data-file path column, which varies with the path length.
    text = re.sub(r'"(2147483546|2147483545)": \d+', r'"\1": "<varies>"', text)
    text = re.sub(r'"file_size_in_bytes": \d+', '"file_size_in_bytes": "<varies>"', text)
    return re.sub(r"20\d\d-\d\d-\d\d[T ]\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)?", "<ts>", text)


def write(out: str, name: str, obj: object) -> None:
    text = scrub(json.dumps(mask_ids(obj), indent=2, sort_keys=True), out)
    json.loads(text)  # a scrub that breaks the JSON must fail the recording, not the first consumer
    with open(os.path.join(out, name), "w") as f:
        f.write(text + "\n")


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-oracle-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config(
            "spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh")
        )  # v4 needs a scheme-qualified location
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    summaries(spark, out)
    metadata_tables(spark, out)
    spark.stop()


if __name__ == "__main__":
    main()
