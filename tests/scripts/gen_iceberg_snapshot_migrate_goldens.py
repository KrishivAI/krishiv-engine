# SPDX-License-Identifier: Apache-2.0
"""What Spark + iceberg-spark-runtime 1.12.0 does for ``CALL system.snapshot`` and ``CALL system.migrate``.

Writes ``snapshot-migrate-spark-<version>.json`` to the second folder given. The source tables lie over a copy of the
files of ``tests/fixtures/iceberg-1.12.0/add-files/source`` (the first folder), ``$s`` in the JSON; ``$w`` is the
warehouse. The session catalog is Iceberg's ``SparkSessionCatalog`` over an embedded Derby metastore, as ``migrate``
needs. Run once per Spark version, from the repository root (4.0.0 with ``4.0_2.13``;
3.5.9-scala2.12-java17-python3-ubuntu with ``3.5_2.12``)::

    docker run --rm -e TZ=UTC -v "$PWD/tests/scripts:/scripts:ro" \\
      -v "$PWD/tests/fixtures/iceberg-1.12.0/add-files/source:/src:ro" -v "$OUT:/out" \\
      --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \\
      --packages \\
      org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.spark:spark-avro_2.13:4.1.0 \\
      --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_snapshot_migrate_goldens.py /src /out
"""

import json
import os
import re
import shutil
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

OUT = sys.argv[2]
SRC = "/tmp/s"
WAREHOUSE = "/tmp/w"
shutil.copytree(sys.argv[1], SRC)
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog")
    .config("spark.sql.catalog.spark_catalog.type", "hive")
    .config("spark.sql.catalog.spark_catalog.cache-enabled", "false")
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", f"{WAREHOUSE}/cat")
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    .config("spark.sql.warehouse.dir", f"{WAREHOUSE}/spark")
    .config("spark.hadoop.javax.jdo.option.ConnectionURL", "jdbc:derby:;databaseName=/tmp/metastore_db;create=true")
    .config("spark.hadoop.iceberg.engine.hive.lock-enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.leafNodeDefaultParallelism", "1")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.enabled", "false")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
sql = spark.sql
RESULT: dict[str, object] = {}
SUMMARY = ("added-data-files", "added-records", "changed-partition-count", "total-data-files", "total-records")
# Differs from run to run, or says which Spark or Hive wrote it.
VOLATILE = re.compile(r"transient_lastDdlTime|current-snapshot-id|uuid|numFiles|totalSize|spark\.sql\.create\.version")


def plain(value: object) -> object:
    """``value`` without this run's folders and, for an error of a Spark task, without its stage, task id and host."""
    if not isinstance(value, str):
        return value
    value = re.sub(r"Job aborted due to stage failure: .*?executor driver\): ", "task failed: ", value, flags=re.DOTALL)
    return value.replace(SRC, "$s").replace(WAREHOUSE, "$w")


def real(statement: str) -> str:
    return statement.replace("$s", SRC).replace("$w", WAREHOUSE)


def call(statement: str) -> dict:
    rec: dict = {"sql": statement}
    try:
        df = sql(real(statement))
        rec["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        rec["rows"] = [list(r) for r in df.collect()]
    except Exception as e:  # every failure is a golden
        rec["error"] = {k: plain(v) for k, v in error_record(e).items()}
    return rec


def attempt(query: str) -> list | str:
    """The rows of ``query``, or the first line of its error."""
    try:
        return [list(r) for r in sql(query).collect()]
    except Exception as e:
        return str(plain(str(e).splitlines()[0]))


def table(name: str) -> dict | None:
    """What ``name`` is after the calls; ``None`` when there is no such table."""
    if not spark.catalog.tableExists(name):
        return None
    detail = {r[0]: r[1] for r in sql(f"DESCRIBE TABLE EXTENDED {name}").collect()}
    out: dict = {
        "provider": detail.get("Provider"),
        "type": detail.get("Type"),
        "location": plain(detail.get("Location")),
        "comment": detail.get("Comment"),
        "schema": [
            [f.name, f.dataType.simpleString(), f.nullable, f.metadata] for f in spark.table(name).schema.fields
        ],
        "properties": {
            r[0]: plain(r[1]) for r in sql(f"SHOW TBLPROPERTIES {name}").collect() if not VOLATILE.search(r[0])
        },
        "data": attempt(f"SELECT * FROM {name}"),
    }
    if isinstance(out["data"], list):
        out["data"] = sorted([str(v) for v in r] for r in out["data"])
    if out["provider"] == "iceberg":
        snaps = sql(f"SELECT operation, summary FROM {name}.snapshots ORDER BY committed_at").collect()
        out["snapshots"] = [[r[0], {k: r[1][k] for k in SUMMARY if k in r[1]}] for r in snaps]
        out["specs"] = attempt(f"SELECT DISTINCT spec_id FROM {name}.files")
        files = sql(f"SELECT file_path, file_format, record_count, to_json(struct(*)) FROM {name}.files").collect()
        out["files"] = sorted([plain(r[0]), r[1], r[2], json.loads(r[3]).get("partition")] for r in files)
    return out


def scenario(name: str, setup: list[str], calls: list[str], tables: list[str]) -> None:
    """Runs ``setup`` and ``calls`` in a new namespace of both catalogs (``$n``); then records ``tables``."""
    ns = f"n_{name}"
    sql(f"CREATE NAMESPACE spark_catalog.{ns}")
    sql(f"CREATE NAMESPACE cat.{ns}")
    for s in setup:
        if s.startswith("rm "):
            shutil.rmtree(real(s[3:]))
        else:
            sql(real(s.replace("$n", ns)))
    RESULT[name] = {
        "namespace": ns,
        "setup": setup,
        "calls": [call(c.replace("$n", ns)) for c in calls],
        "after": {t: table(t.replace("$n", ns)) for t in tables},
        "tables": sorted(r[1] for r in sql(f"SHOW TABLES IN spark_catalog.{ns}").collect()),
    }


def over(folder: str, columns: str, by: str = "", fmt: str = "parquet", tail: str = "", copy: bool = True) -> list[str]:
    """DDL of ``$n.src`` over an own copy of ``source/<folder>``, its partitions added."""
    target = f"{folder}_{len(RESULT)}"
    if copy:
        shutil.copytree(f"{SRC}/{folder}", f"{SRC}/{target}")
    out = [f"CREATE TABLE spark_catalog.$n.src ({columns}) USING {fmt} {by} {tail} LOCATION '$s/{target}'"]
    return [*out, "ALTER TABLE spark_catalog.$n.src RECOVER PARTITIONS"] if by.startswith("PARTITIONED") else out


FLAT = "id bigint, v string"
ONE = ("one", f"{FLAT}, p string", "PARTITIONED BY (p)")
TWO = ("two", f"{FLAT}, p string, q int", "PARTITIONED BY (p, q)")
S = "spark_catalog.$n.src"
D = "spark_catalog.$n.dst"
BACKUP = "spark_catalog.$n.src_BACKUP_"
PROPS = "COMMENT 'words' TBLPROPERTIES ('mine' = '1', 'write.data.path' = '$w/elsewhere', 'gc.enabled' = 'true')"


def snap(rest: str = "", src: str = "spark_catalog.$n.src", dst: str = "$n.dst", cat: str = "spark_catalog") -> str:
    return f"CALL {cat}.system.snapshot('{src}', '{dst}'{rest})"


def migrate(rest: str = "", name: str = "spark_catalog.$n.src", cat: str = "spark_catalog") -> str:
    return f"CALL {cat}.system.migrate('{name}'{rest})"


def missing_partition() -> list[str]:
    """``rm`` is a step of this script: the metastore still lists the partition whose folder is gone."""
    return [*over(*ONE), f"rm $s/one_{len(RESULT)}/p=y"]


def both(name: str, setup, snap_rest: str = "", migrate_rest: str = "") -> None:
    """The same source through ``snapshot`` and through ``migrate``."""
    scenario(f"snapshot_{name}", setup(), [snap(snap_rest)], [S, D])
    scenario(f"migrate_{name}", setup(), [migrate(migrate_rest)], [S, BACKUP])


both("flat", lambda: over("flat", FLAT))
both("orc", lambda: over("flat_orc", FLAT, fmt="orc"))
both("avro", lambda: over("flat_avro", FLAT, fmt="avro"))
both("one", lambda: over(*ONE))
both("two", lambda: over(*TWO))
both("nulls", lambda: over("nulls", f"{FLAT}, p string", "PARTITIONED BY (p)"))
both("properties", lambda: over("flat", FLAT, tail=PROPS))
both("columns", lambda: over("flat", "id bigint NOT NULL COMMENT 'the key', v string"))
both("upper_case", lambda: over("upper_case", "ID bigint, V string"))
both("missing_files", missing_partition)
both("ignore_missing", missing_partition, ", ignore_missing_files => true", ", ignore_missing_files => true")
both("empty", lambda: [f"CREATE TABLE {S} ({FLAT}) USING parquet"])
both("empty_partitioned", lambda: [f"CREATE TABLE {S} ({FLAT}) USING parquet PARTITIONED BY (v)"])
both("csv", lambda: [f"CREATE TABLE {S} ({FLAT}) USING csv"])
both("bucketed", lambda: [f"CREATE TABLE {S} ({FLAT}) USING parquet CLUSTERED BY (id) INTO 2 BUCKETS"])
both("iceberg", lambda: [f"CREATE TABLE {S} ({FLAT}) USING iceberg"])
both("view", lambda: [f"CREATE VIEW {S} AS SELECT 1L AS id"])
both("missing", lambda: [])
both("hive_format", lambda: [f"CREATE TABLE {S} ({FLAT}) STORED AS PARQUET"])
both(
    "set_properties",
    lambda: over("flat", FLAT, tail=PROPS),
    ", properties => map('mine', '2', 'gc.enabled', 'true', 'snapshot', 'no', 'format-version', '1')",
    ", properties => map('mine', '2', 'migrated', 'no', 'format-version', '1')",
)
both("no_parallelism", lambda: over("flat", FLAT), ", parallelism => 0", ", parallelism => 0")
both("parallelism", lambda: over(*TWO), ", parallelism => 2", ", parallelism => 2")
both(
    "null_arguments",
    lambda: over("flat", FLAT),
    ", location => NULL, properties => NULL, ignore_missing_files => NULL",
    ", properties => NULL, drop_backup => NULL, backup_table_name => NULL, ignore_missing_files => NULL",
)
scenario("snapshot_other_catalog", over(*ONE), [snap(dst="cat.$n.dst", cat="cat")], [S, "cat.$n.dst"])
# A name without a catalog is of the session's current catalog, not of the catalog the procedure is called in.
scenario("snapshot_default_catalog", over("flat", FLAT), [snap(src="$n.src", cat="cat")], [S, D, "cat.$n.dst"])
scenario("snapshot_location", over("flat", FLAT), [snap(", location => '$w/own'")], [S, D])
scenario(
    "snapshot_hadoop_location",
    over("flat", FLAT),
    [snap(", location => '$w/own2'", dst="cat.$n.dst"), snap(", location => '$w/cat/$n/dst'", dst="cat.$n.dst")],
    ["cat.$n.dst"],
)
# The locations are compared as text: the source's has a scheme (`file:`), so one without it passes.
scenario(
    "snapshot_overlap",
    over("flat", FLAT),
    [
        snap(f", location => 'file:$s/flat_{len(RESULT)}'"),
        snap(f", location => 'file:$s/flat_{len(RESULT)}/'"),
        snap(f", location => 'file:$s/flat_{len(RESULT)}/in'"),
        snap(", location => 'file:$s'"),
        snap(f", location => 'file:$s/flat_{len(RESULT)}0'"),
    ],
    [S, D],
)
scenario("snapshot_same_location", over("flat", FLAT), [snap(f", location => '$s/flat_{len(RESULT)}'")], [S, D])
scenario(
    "snapshot_names",
    [*over("flat", FLAT), f"CREATE TABLE {D} (x int) USING iceberg", "CREATE TABLE cat.$n.i (x int) USING iceberg"],
    [
        snap(dst="spark_catalog.$n.src"),
        snap(dst="$n.src"),
        snap(),
        snap(dst="nowhere.dst"),
        snap(src=""),
        snap(dst=""),
        snap(src="cat.$n.i"),
        snap(dst="nocat.$n.dst"),
        "CALL spark_catalog.system.snapshot('spark_catalog.$n.src')",
        "CALL spark_catalog.system.snapshot(NULL, '$n.dst')",
    ],
    [S, D],
)
scenario("snapshot_then_write", over(*ONE), [snap(), f"INSERT INTO {D} VALUES (9L, 'n', 'x')"], [S, D])
scenario("migrate_then_write", over(*ONE), [migrate(), f"INSERT INTO {S} VALUES (9L, 'n', 'x')"], [S, BACKUP])
scenario("migrate_drop_backup", over(*ONE), [migrate(", drop_backup => true")], [S, BACKUP])
scenario(
    "migrate_backup_name", over("flat", FLAT), [migrate(", backup_table_name => 'old'")], [S, "spark_catalog.$n.old"]
)
scenario(
    "migrate_backup_exists",
    [*over("flat", FLAT), f"CREATE TABLE {BACKUP} (x int) USING parquet"],
    [migrate()],
    [S, BACKUP],
)
scenario("migrate_twice", over("flat", FLAT), [migrate(), migrate()], [S, BACKUP])
scenario("migrate_location", over("flat", FLAT), [migrate(", properties => map('location', '$w/moved')")], [S, BACKUP])
scenario("migrate_managed", [f"CREATE TABLE {S} USING parquet AS SELECT 1L AS id"], [migrate()], [S, BACKUP])
scenario(
    "migrate_names",
    [*over("flat", FLAT), "CREATE TABLE cat.$n.i (x int) USING iceberg"],
    [
        migrate(name=""),
        migrate(name="cat.$n.i"),
        migrate(name="cat.$n.i", cat="cat"),
        migrate(name="$n.src", cat="cat"),
    ],
    [S, BACKUP],
)

# Spark names the files a CTAS writes itself; keep only that there is one.
text = re.sub(r"part-\d+-[0-9a-f-]{36}[^\"]*?\.(parquet|orc|avro)", r"part-$u.\1", json.dumps(RESULT, indent=1))
with open(os.path.join(OUT, f"snapshot-migrate-spark-{spark.version}.json"), "w") as f:
    f.write(text + "\n")
