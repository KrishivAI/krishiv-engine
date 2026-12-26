# SPDX-License-Identifier: Apache-2.0
"""What Spark + iceberg-spark-runtime 1.12.0 does for ``CALL system.register_table``.

Writes ``register-table-spark-<version>.json`` and ``metadata/<scenario>.json`` (the metadata file each scenario
registers) to the folder given. The tables are made in a Hadoop catalog and registered in Iceberg's JDBC catalog,
which reads the same files. Snapshot ids are random: the id a call answers is written as ``CURRENT`` when it is the
metadata file's current one. Run once per Spark version, from ``tests/scripts`` (4.0.0 with ``4.0_2.13``;
3.5.9-scala2.12-java17-python3-ubuntu with ``3.5_2.12``); the committed ``metadata`` folder is the one of 4.1.0::

    docker run --rm -e TZ=UTC -v "$PWD:/scripts:ro" -v "$OUT:/out" --entrypoint /opt/spark/bin/spark-submit \\
      apache/spark:4.1.0 \\
      --packages \\
      org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.xerial:sqlite-jdbc:3.46.1.3 \\
      --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_register_table_goldens.py /out
"""

import json
import os
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

OUT = sys.argv[1]
WH = "/tmp/wh"
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", WH)
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    .config("spark.sql.catalog.mem", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.mem.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
    .config("spark.sql.catalog.mem.uri", "jdbc:sqlite:/tmp/mem.db")
    .config("spark.sql.catalog.mem.warehouse", "/tmp/mem")
    .config("spark.sql.catalog.mem.cache-enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.leafNodeDefaultParallelism", "1")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
sql = spark.sql
RESULT: dict[str, object] = {}


def current_file(name: str) -> str:
    """The path of the table's newest metadata file."""
    rows = sql(f"SELECT file FROM cat.ns.{name}.metadata_log_entries ORDER BY timestamp, file").collect()
    return rows[-1][0].removeprefix("file:")


def call(statement: str, metadata_file: str = "", current: int | None = None) -> dict:
    """One ``CALL``; ``$f`` is the metadata file."""
    rec: dict = {"sql": statement}
    try:
        df = sql(statement.replace("$f", metadata_file))
        rec["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        rec["rows"] = [["CURRENT" if v is not None and v == current else v for v in r] for r in df.collect()]
    except Exception as e:  # every failure is a golden
        error = error_record(e)
        if metadata_file:
            error["message"] = error["message"].replace(metadata_file, "$f")
        rec["error"] = error
    return rec


def registered(name: str) -> dict:
    """What the JDBC catalog reads under ``name``."""
    try:
        rows = sql(f"SELECT * FROM mem.ns.{name} ORDER BY 1, 2").collect()
        refs = sql(f"SELECT name, type FROM mem.ns.{name}.refs ORDER BY name").collect()
        return {"rows": [[str(v) for v in r] for r in rows], "refs": [list(r) for r in refs]}
    except Exception as e:  # not registered
        return {"error": error_record(e)["class"]}


def scenario(name: str, path: str | None = None) -> None:
    path = path or current_file(name)
    with open(path) as f:
        text = f.read()
    os.makedirs(f"{OUT}/metadata", exist_ok=True)
    with open(f"{OUT}/metadata/{name}.json", "w") as f:
        f.write(text)
    current = json.loads(text).get("current-snapshot-id")
    rec = call(f"CALL mem.system.register_table('ns.{name}', '$f')", path, current)
    RESULT[name] = {"call": rec, "after": registered(name)}


def table(name: str, statements: list[str], ddl: str = "(id bigint, p string) USING iceberg", props: str = "") -> None:
    sql(f"CREATE TABLE cat.ns.{name} {ddl}" + (f" TBLPROPERTIES ({props})" if props else ""))
    for s in statements:
        sql(s.replace("$t", f"cat.ns.{name}"))


sql("CREATE NAMESPACE IF NOT EXISTS cat.ns")
sql("CREATE NAMESPACE IF NOT EXISTS mem.ns")

TWO = "INSERT INTO $t VALUES (1, 'a'), (2, 'b')"
table("appended", [TWO, "INSERT INTO $t VALUES (3, 'c')"])
scenario("appended")
table("partitioned", [TWO], "(id bigint, p string) USING iceberg PARTITIONED BY (p)")
scenario("partitioned")
table("empty", [])
scenario("empty")
# Rows only on a branch: there is no current snapshot.
table("branch_only", ["ALTER TABLE $t CREATE BRANCH b", "INSERT INTO $t.branch_b VALUES (1, 'a')"])
scenario("branch_only")
# total-records does not take off the rows of position deletes or a deletion vector.
MOR = "'write.delete.mode'='merge-on-read', 'format-version'="
FOUR = ["INSERT INTO $t SELECT id, 'a' FROM range(4)", "DELETE FROM $t WHERE id = 1"]
table("position_deletes", FOUR, props=MOR + "'2'")
scenario("position_deletes")
table("deletion_vector", FOUR, props=MOR + "'3'")
scenario("deletion_vector")
table("all_deleted", [TWO, "DELETE FROM $t"])
scenario("all_deleted")


def without(keys: list[str], name: str) -> None:
    """Registers ``name``, whose snapshots' summaries lack ``keys``."""
    table(name, [TWO])
    path = current_file(name)
    with open(path) as f:
        meta = json.load(f)
    for snapshot in meta["snapshots"]:
        for key in keys:
            snapshot["summary"].pop(key, None)
    edited = f"{WH}/{name}.metadata.json"
    with open(edited, "w") as f:
        json.dump(meta, f)
    scenario(name, edited)


without(["total-records"], "no_total_records")
without(["total-data-files"], "no_total_data_files")

FILE = current_file("appended")
os.makedirs("/tmp/other", exist_ok=True)
with open("/tmp/other/bad.metadata.json", "w") as f:
    f.write("not json")
CALLS = [
    "CALL mem.system.register_table(table => 'ns.named', metadata_file => '$f')",
    "CALL mem.system.register_table(metadata_file => '$f', table => 'mem.ns.qualified')",
    "CALL mem.system.register_table('ns.appended', '$f')",
    "CALL mem.system.register_table('nowhere.t', '$f')",
    "CALL mem.system.register_table('other.ns.t', '$f')",
    "CALL mem.system.register_table('ns.t', '/tmp/other/missing.metadata.json')",
    "CALL mem.system.register_table('ns.t', '/tmp/other/bad.metadata.json')",
    "CALL mem.system.register_table('ns.t', '')",
    "CALL mem.system.register_table('ns.t', NULL)",
    "CALL mem.system.register_table('', '$f')",
    "CALL mem.system.register_table(NULL, '$f')",
    "CALL mem.system.register_table('ns.t')",
    "CALL mem.system.register_table()",
    "CALL mem.system.register_table('ns.t', '$f', 1)",
    "CALL mem.system.register_table('ns.t', 5)",
    "CALL mem.system.register_table(table => 'ns.t', file => '$f')",
]
RESULT["arguments"] = [call(c, FILE) for c in CALLS]

with open(f"{OUT}/register-table-spark-{spark.version}.json", "w") as f:
    json.dump(RESULT, f, indent=1, sort_keys=True, default=str)
    f.write("\n")
print("wrote", len(RESULT), "entries", file=sys.stderr)
