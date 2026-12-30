# SPDX-License-Identifier: Apache-2.0
"""Goldens for the 16 Iceberg metadata tables, from a real Spark run (iceberg-spark-runtime 1.12.0).

``cat`` is a Hadoop catalog whose warehouse is mounted at ``/wh``, so every path in the metadata is
``file:/wh/md/<table>/...`` and a Krishiv test reads the very same metadata, manifests and delete files: rows compare
exactly, ids and times included. For each table and metadata table the file holds the Spark schema (names, types,
nullability), the Iceberg schema (field ids) and the rows, or the error; then reads at a snapshot, tag, branch and
time, projections, and the names (case, a real table called ``files`` next to ``t``).

Values: binary as ``{"hex": ...}``, timestamps as ISO text in UTC, maps as sorted ``[key, value]`` pairs, structs as
objects in field order, non-finite doubles as text. Rows are sorted by their JSON text.

The first run (an empty ``/wh``) makes the tables; a run over a kept warehouse only reads them, so all Spark versions
answer over the same files. Run it from the repository root (``out`` and ``wh`` must be writable by uid 185):

    d=$(mktemp -d); mkdir -m 777 "$d/out" "$d/wh"
    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" -v "$d/out:/out" -v "$d/wh:/wh" \
        --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.xerial:sqlite-jdbc:3.46.1.3 \
        --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_metadata_table_goldens.py /out
    # 4.0.0: iceberg-spark-runtime-4.0_2.13
    # 3.5.9: iceberg-spark-runtime-3.5_2.12 on the image apache/spark:3.5.9-scala2.12-java17-python3-ubuntu
    # then: copy $d/out/metadata-tables-spark-<version>.json to tests/fixtures/iceberg-1.12.0/, one of the (equal)
    # $d/out/tables-spark-<version>.json to metadata-tables/tables.json there and, without the *.crc files, $d/wh to
    # metadata-tables/wh
"""

import datetime
import decimal
import json
import math
import os
import sys

from pyspark.sql import Row, SparkSession

from iceberg_golden_common import error_record

OUT = sys.argv[1]
KINDS = [
    "history",
    "metadata_log_entries",
    "snapshots",
    "refs",
    "manifests",
    "files",
    "data_files",
    "delete_files",
    "entries",
    "partitions",
    "all_data_files",
    "all_delete_files",
    "all_files",
    "all_manifests",
    "all_entries",
    "position_deletes",
]

spark = (
    SparkSession.builder.master("local[1]")
    .appName("goldens")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", "file:/wh")
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    # A Hadoop catalog cannot hold a table under another table's path as a namespace of its own: names use JDBC.
    .config("spark.sql.catalog.names", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.names.type", "jdbc")
    .config("spark.sql.catalog.names.uri", "jdbc:sqlite:/tmp/names.db")
    .config("spark.sql.catalog.names.warehouse", "/tmp/names-wh")
    .config("spark.sql.catalog.names.cache-enabled", "false")
    .config("spark.sql.warehouse.dir", "/tmp/spark-wh")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.leafNodeDefaultParallelism", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
jvm = spark._jvm

MOR = "'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read'"
SETUP = {
    # No snapshot at all.
    "empty": ["CREATE TABLE {t} (id bigint, data string) USING iceberg"],
    # Unpartitioned, every primitive type and nested fields; a tag, a branch with its own commit, a rollback (a history
    # entry that is no ancestor of the current snapshot).
    "types": [
        "CREATE TABLE {t} (id bigint NOT NULL, b boolean, i int, f float, d double, m decimal(12,2), dt date,"
        " ts timestamp, tn timestamp_ntz, s string, bin binary, n struct<x: int, `a.b`: string>,"
        " arr array<int>, mp map<string, int>) USING iceberg",
        "INSERT INTO {t} VALUES (1, true, 1, float('1.5'), double('NaN'), 10.25, date'2020-01-02',"
        " timestamp'2020-01-02 03:04:05.678901', timestamp_ntz'2020-01-02 03:04:05', 'a', X'0102',"
        " named_struct('x', 1, 'a.b', 'q'), array(1, 2), map('k', 1)),"
        " (2, null, null, null, null, null, null, null, null, null, null, null, null, null)",
        "ALTER TABLE {t} CREATE TAG first RETAIN 10 DAYS",
        "INSERT INTO {t} VALUES (3, false, -7, float('-0.0'), 2.5, -1.00, date'1969-12-31',"
        " timestamp'1969-12-31 23:59:59', timestamp_ntz'1969-12-31 23:59:59', repeat('z', 20), X'FF',"
        " named_struct('x', null, 'a.b', null), array(), map())",
        "ALTER TABLE {t} CREATE BRANCH dev RETAIN 7 DAYS WITH SNAPSHOT RETENTION 2 SNAPSHOTS 3 DAYS",
        "INSERT INTO {t}.branch_dev (id, s) VALUES (4, 'dev')",
        "ROLLBACK",
        "INSERT INTO {t} (id, s) VALUES (5, 'after')",
    ],
    # Partitioned v2: position deletes, an overwrite, a deleted file, a null partition.
    "part": [
        "CREATE TABLE {t} (id bigint, region string, ts timestamp) USING iceberg PARTITIONED BY (region, days(ts))"
        f" TBLPROPERTIES ('format-version'='2',{MOR})",
        "INSERT INTO {t} SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'eu', timestamp'2024-01-01 10:00:00'),"
        " (2L, 'eu', timestamp'2024-01-01 11:00:00'), (3L, 'us', timestamp'2024-01-02 10:00:00'),"
        " (4L, null, null) AS v(id, region, ts)",
        "DELETE FROM {t} WHERE id = 1",
        "ALTER TABLE {t} CREATE TAG deleted",
        "INSERT INTO {t} VALUES (5L, 'us', timestamp'2024-01-02 12:00:00')",
        "DELETE FROM {t} WHERE region IS NULL",
    ],
    # Partition and schema evolution: files of three specs, a renamed column, a dropped partition field.
    "evolved": [
        "CREATE TABLE {t} (id bigint, region string, v int) USING iceberg",
        "INSERT INTO {t} VALUES (1, 'eu', 10)",
        "ALTER TABLE {t} ADD PARTITION FIELD region",
        "INSERT INTO {t} VALUES (2, 'us', 20)",
        "ALTER TABLE {t} RENAME COLUMN v TO w",
        "ALTER TABLE {t} DROP PARTITION FIELD region",
        "ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)",
        "ALTER TABLE {t} ADD COLUMN extra string",
        "INSERT INTO {t} VALUES (3, 'us', 30, 'x')",
    ],
    # Format v3: deletion vectors, row lineage.
    "v3": [
        f"CREATE TABLE {{t}} (id bigint, region string) USING iceberg PARTITIONED BY (region)"
        f" TBLPROPERTIES ('format-version'='3',{MOR})",
        "INSERT INTO {t} SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 'a'), (2L, 'a'), (3L, 'b') AS v(id, region)",
        "DELETE FROM {t} WHERE id = 2",
    ],
    # Metrics modes: counts, none, truncated.
    "modes": [
        "CREATE TABLE {t} (a string, b string, c string, d string) USING iceberg TBLPROPERTIES"
        " ('write.metadata.metrics.default'='full','write.metadata.metrics.column.a'='none',"
        "'write.metadata.metrics.column.b'='counts','write.metadata.metrics.column.c'='truncate(3)')",
        "INSERT INTO {t} VALUES ('abcdef', 'abcdef', 'abcdef', 'abcdef')",
    ],
}


def value(v):
    if isinstance(v, Row):
        return {k: value(x) for k, x in zip(v.__fields__, v, strict=True)}
    if isinstance(v, dict):
        return sorted([value(k), value(x)] for k, x in v.items())
    if isinstance(v, (list, tuple)):
        return [value(x) for x in v]
    if isinstance(v, (bytes, bytearray)):
        return {"hex": bytes(v).hex()}
    if isinstance(v, (datetime.datetime, datetime.date)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, float) and not math.isfinite(v):
        return str(v)
    return v


def run(sql, schema=False):
    try:
        df = spark.sql(sql)
        rows = [value(r) for r in df.collect()]
    except Exception as e:  # every refusal is an answer
        return {"error": error_record(e)}
    out = {"schema": json.loads(df.schema.json())} if schema else {"columns": df.columns}
    out["rows"] = sorted(rows, key=lambda r: json.dumps(r, sort_keys=True))
    return out


def iceberg_schema(name):
    table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, name)
    return json.loads(jvm.org.apache.iceberg.SchemaParser.toJson(table.schema()))


if not os.path.isdir("/wh/md"):
    for name, statements in SETUP.items():
        t = f"cat.md.{name}"
        for s in statements:
            if s == "ROLLBACK":
                first = spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'first'").first()[0]
                spark.sql(f"CALL cat.system.rollback_to_snapshot('md.{name}', {first})").collect()
            else:
                spark.sql(s.format(t=t)).collect()

tables = {}
for name, statements in SETUP.items():
    t = f"cat.md.{name}"
    kinds = {}
    for kind in KINDS:
        answer = run(f"SELECT * FROM {t}.{kind}", schema=True)
        if "error" not in answer:
            answer["iceberg_schema"] = iceberg_schema(f"{t}.{kind}")
        kinds[kind] = answer
    tables[name] = {"setup": statements, "metadata_tables": kinds}

cases = []


def case(id_, sql):
    cases.append({"id": id_, "sql": sql, "result": run(sql)})


COUNT = "SELECT count(*) AS n FROM"
snaps = {
    n: [r[0] for r in spark.sql(f"SELECT snapshot_id FROM cat.md.{n}.snapshots ORDER BY committed_at").collect()]
    for n in SETUP
}
times = [
    r[0] for r in spark.sql("SELECT string(committed_at) FROM cat.md.part.snapshots ORDER BY committed_at").collect()
]
for kind in KINDS:
    p = f"cat.md.part.{kind}"
    case(f"{kind}.version", f"SELECT * FROM {p} VERSION AS OF {snaps['part'][0]}")
    case(f"{kind}.tag", f"SELECT * FROM {p} VERSION AS OF 'deleted'")
    case(f"{kind}.time", f"SELECT * FROM {p} TIMESTAMP AS OF '{times[1]}'")
    case(f"{kind}.branch", f"SELECT * FROM cat.md.types.{kind} VERSION AS OF 'dev'")
    case(f"{kind}.missing", f"SELECT * FROM {p} VERSION AS OF 1")
    case(f"{kind}.evolved-first", f"SELECT * FROM cat.md.evolved.{kind} VERSION AS OF {snaps['evolved'][0]}")
    case(f"{kind}.count", f"{COUNT} {p}")
case("project.files", "SELECT record_count, file_path FROM cat.md.part.files")
case("project.partition", "SELECT partition.region, record_count FROM cat.md.part.partitions ORDER BY 1")
case("project.readable", "SELECT readable_metrics.id.upper_bound FROM cat.md.types.files")
case("project.summary", "SELECT summary['added-records'] AS a FROM cat.md.part.snapshots")
case(
    "join",
    "SELECT h.is_current_ancestor, s.operation FROM cat.md.types.history h"
    " JOIN cat.md.types.snapshots s ON h.snapshot_id = s.snapshot_id",
)
case("insert", "INSERT INTO cat.md.part.refs VALUES (1)")
case("delete", "DELETE FROM cat.md.part.files WHERE true")
case("drop", "DROP TABLE cat.md.part.files")
case("describe", "DESCRIBE cat.md.part.refs")
case("metadata-column", "SELECT _file FROM cat.md.part.files")
case("selector-after", f"{COUNT} cat.md.types.files.branch_dev")
case("selector-before", f"{COUNT} cat.md.types.branch_dev.files")
case("option", f"{COUNT} cat.md.part.files VERSION AS OF NULL")

# `db.t` has metadata tables only. `db.u` has a real table `db.u.files`, which must be made before `db.u`: once the
# base table exists the name is its metadata table, and CREATE TABLE says that it already exists.
for ns in ("db", "db.t", "db.u"):
    spark.sql(f"CREATE NAMESPACE names.{ns}")
spark.sql("CREATE TABLE names.db.u.files (own string) USING iceberg")
spark.sql("INSERT INTO names.db.u.files VALUES ('mine'), ('mine too')")
for table in ("t", "u"):
    spark.sql(f"CREATE TABLE names.db.{table} (id bigint) USING iceberg")
    spark.sql(f"INSERT INTO names.db.{table} VALUES (1)")
spark.sql("CREATE TABLE names.db.files (own string) USING iceberg")
case("name.metadata", f"{COUNT} names.db.t.files")
case("name.upper", f"{COUNT} names.db.t.FILES")
case("name.quoted", f"{COUNT} names.db.t.`files`")
case("name.unknown", f"{COUNT} names.db.t.nosuch")
case("name.missing-base", f"{COUNT} names.db.nosuch.files")
case("name.create-over-metadata", "CREATE TABLE names.db.t.files (own string) USING iceberg")
case("name.real-table", "SELECT * FROM names.db.u.files ORDER BY own")
case("name.real-table-upper", f"{COUNT} names.db.u.FILES")
case("name.real-table-other-kind", f"{COUNT} names.db.u.snapshots")
case("name.table-called-files", f"{COUNT} names.db.files")

HEAD = {"format_version": 1, "generator": "tests/scripts/gen_iceberg_metadata_table_goldens.py", "iceberg": "1.12.0"}


def write(name, body):
    with open(f"{OUT}/{name}", "w", encoding="utf-8") as f:
        json.dump({**HEAD, **body}, f, separators=(",", ":"), ensure_ascii=False)
        f.write("\n")


# Every Spark version reads the same schemas and rows, so they are kept once: compare the files of the three runs.
write(f"tables-spark-{spark.version}.json", {"tables": tables})
write(f"metadata-tables-spark-{spark.version}.json", {"spark": spark.version, "cases": cases})
spark.stop()
