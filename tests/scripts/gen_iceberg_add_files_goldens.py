# SPDX-License-Identifier: Apache-2.0
"""What Spark + iceberg-spark-runtime 1.12.0 does for ``CALL system.add_files``.

Writes ``add-files-spark-<version>.json`` and the imported files (``source/<name>``) to the folder given. In the JSON
``$s`` is that ``source`` folder. The files of a run keep fixed names, so a test can compare paths; the committed
``source`` folder is the one of 4.1.0. Run once per Spark version, from ``tests/scripts`` (4.0.0 with ``4.0_2.13``;
3.5.9-scala2.12-java17-python3-ubuntu with ``3.5_2.12``)::

    docker run --rm -e TZ=UTC -v "$PWD:/scripts:ro" -v "$OUT:/out" --entrypoint /opt/spark/bin/spark-submit \\
      apache/spark:4.1.0 \\
      --packages \\
      org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.spark:spark-avro_2.13:4.1.0 \\
      --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_add_files_goldens.py /out
"""

import glob
import json
import os
import re
import shutil
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

OUT = sys.argv[1]
SRC = f"{OUT}/source"
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", "/tmp/wh")
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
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


def plain(value: object) -> object:
    """``value`` without this run's folder and, for an error of a Spark task, without its stage, task id and host."""
    if not isinstance(value, str):
        return value
    value = re.sub(r"Job aborted due to stage failure: .*?executor driver\): ", "task failed: ", value, flags=re.DOTALL)
    return value.replace(f"file:{SRC}", "$s").replace(SRC, "$s")


def source(name: str, query: str, by: tuple[str, ...] = (), fmt: str = "parquet") -> None:
    """Writes the rows of ``query`` to ``source/<name>``, one file per folder, named ``part-0.<fmt>``."""
    path = f"{SRC}/{name}"
    shutil.rmtree(path, ignore_errors=True)
    sql(query).coalesce(1).write.partitionBy(*by).format(fmt).save(path)
    for f in glob.glob(f"{path}/**/.*.crc", recursive=True):
        os.remove(f)
    for f in glob.glob(f"{path}/**/part-*", recursive=True):
        os.rename(f, f"{os.path.dirname(f)}/part-0.{fmt}")


def call(statement: str) -> dict:
    rec: dict = {"sql": statement}
    try:
        df = sql(statement.replace("$s", SRC))
        rec["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        rec["rows"] = [list(r) for r in df.collect()]
    except Exception as e:  # every failure is a golden
        rec["error"] = {k: plain(v) for k, v in error_record(e).items()}
    return rec


def state(name: str) -> dict:
    """The table after the calls: its snapshots, live files, name mapping and rows."""
    t = f"cat.ns.{name}"
    keep = ("added-data-files", "added-records", "changed-partition-count", "total-data-files", "total-records")
    snaps = sql(f"SELECT operation, summary FROM {t}.snapshots ORDER BY committed_at").collect()
    out: dict = {
        "snapshots": [[r[0], {k: r[1][k] for k in keep if k in r[1]}] for r in snaps],
        "properties": {r[0]: r[1] for r in sql(f"SHOW TBLPROPERTIES {t}").collect() if r[0].startswith("schema.")},
        "files": [],
    }
    columns = (
        "file_path, file_format, spec_id, record_count, file_size_in_bytes, sort_order_id, to_json(struct(%s)) AS j"
    )
    try:
        files = sql(f"SELECT {columns % '*'} FROM {t}.files ORDER BY file_path").collect()
    except Exception as e:  # a bound of another type than the column's cannot be decoded
        cause = [line for line in str(e).splitlines() if line.startswith("Caused by: ")]
        out["metrics_error"] = cause[-1] if cause else str(e).splitlines()[0]
        files = sql(f"SELECT {columns % 'split_offsets'} FROM {t}.files ORDER BY file_path").collect()
    for r in files:
        j = json.loads(r["j"])
        out["files"].append(
            [plain(r[0]), *list(r)[1:6], {k: j.get(k) for k in ("partition", "readable_metrics", "split_offsets")}]
        )
    try:
        out["data"] = sorted([str(v) for v in r] for r in sql(f"SELECT * FROM {t}").collect())
    except Exception as e:
        out["data_error"] = {k: plain(v) for k, v in error_record(e).items()}
    return out


def scenario(name: str, calls: list[str], ddl: str = "(id bigint, v string)", tail: str = "") -> None:
    """Makes ``cat.ns.<name>`` (``$t`` in a call) and runs ``calls`` on it, each a ``CALL`` or a plain statement."""
    sql(f"CREATE TABLE cat.ns.{name} {ddl} USING iceberg {tail}")
    recs = [call(c.replace("$t", f"ns.{name}")) for c in calls]
    RESULT[name] = {"table": f"{ddl} USING iceberg {tail}".strip(), "calls": recs, "after": state(name)}


def add(src: str, rest: str = "", fmt: str = "parquet") -> str:
    return f"CALL cat.system.add_files('$t', '`{fmt}`.`$s/{src}`'{rest})"


sql("CREATE NAMESPACE IF NOT EXISTS cat.ns")

ROWS = "SELECT * FROM VALUES (1L, 'a'), (2L, 'b'), (3L, NULL) AS t(id, v)"
PARTS = "SELECT * FROM VALUES (1L, 'a', 'x', 1), (2L, 'b', 'x', 2), (3L, 'c', 'y', 1) AS t(id, v, p, q)"
source("flat", ROWS)
source("flat_orc", ROWS, fmt="orc")
source("flat_avro", ROWS, fmt="avro")
source("one", PARTS.replace("*", "id, v, p", 1), ("p",))
source("two", PARTS, ("p", "q"))
source("nulls", "SELECT * FROM VALUES (1L, 'a', 'x y/%'), (2L, 'b', NULL) AS t(id, v, p)", ("p",))
source("days", "SELECT * FROM VALUES (1L, DATE'2024-01-02'), (2L, DATE'2024-01-03') AS t(id, d)", ("d",))
source("more_columns", "SELECT 1L AS id, 'a' AS v, 2.5D AS extra")
source("fewer_columns", "SELECT 1L AS id")
source("narrow", "SELECT 1 AS id, 'a' AS v")
source("wrong_type", "SELECT 'one' AS id, 'a' AS v")
source("upper_case", "SELECT 1L AS ID, 'a' AS V")
os.makedirs(f"{SRC}/nested/deeper", exist_ok=True)
shutil.copy(f"{SRC}/flat/part-0.parquet", f"{SRC}/nested/part-0.parquet")
shutil.copy(f"{SRC}/flat/part-0.parquet", f"{SRC}/nested/deeper/part-0.parquet")
os.makedirs(f"{SRC}/not_parquet", exist_ok=True)
with open(f"{SRC}/not_parquet/part-0.parquet", "w") as f:
    f.write("not a parquet file")

ONE = "(id bigint, v string, p string)"
TWO = "(id bigint, v string, p string, q int)"
BY_P = "PARTITIONED BY (p)"
BY_PQ = "PARTITIONED BY (p, q)"

# Formats and layouts.
scenario("flat", [add("flat")])
scenario("flat_v1", [add("flat")], tail="TBLPROPERTIES ('format-version'='1')")
scenario("flat_v3", [add("flat")], tail="TBLPROPERTIES ('format-version'='3')")
scenario("flat_orc", [add("flat_orc", fmt="orc")])
scenario("flat_avro", [add("flat_avro", fmt="avro")])
scenario("format_case", [add("flat", fmt="PARQUET")])
scenario("wrong_format", [add("flat", fmt="orc")])
scenario("single_file", [add("flat/part-0.parquet")])
scenario("nested", [add("nested")])
scenario("one", [add("one")], ONE, BY_P)
scenario("two", [add("two")], TWO, BY_PQ)
scenario("nulls", [add("nulls")], ONE, BY_P)
scenario("days", [add("days")], "(id bigint, d date)", "PARTITIONED BY (d)")

# The name mapping: made once, kept when the table has one.
MAPPING = '[{"field-id":1,"names":["id"]},{"field-id":2,"names":["v","w"]}]'
scenario("own_mapping", [add("flat")], tail=f"TBLPROPERTIES ('schema.name-mapping.default'='{MAPPING}')")

# File schemas that differ from the table's are not checked.
scenario("more_columns", [add("more_columns")])
scenario("fewer_columns", [add("fewer_columns")])
scenario("narrow", [add("narrow")])
scenario("wrong_type", [add("wrong_type")])
scenario("upper_case", [add("upper_case")])

# Metrics follow the table's modes.
scenario("metrics_none", [add("flat")], tail="TBLPROPERTIES ('write.metadata.metrics.default'='none')")
scenario("metrics_counts", [add("flat")], tail="TBLPROPERTIES ('write.metadata.metrics.default'='counts')")

# Partition filters.
scenario("filter_one", [add("one", ", map('p', 'x')")], ONE, BY_P)
scenario("filter_prefix", [add("two", ", map('p', 'x')")], TWO, BY_PQ)
scenario("filter_suffix", [add("two", ", map('q', '1')")], TWO, BY_PQ)
scenario("filter_both", [add("two", ", map('p', 'x', 'q', '2')")], TWO, BY_PQ)
scenario("filter_empty", [add("one", ", map()")], ONE, BY_P)
scenario("filter_no_match", [add("one", ", map('p', 'z')")], ONE, BY_P)
scenario("filter_unknown", [add("one", ", map('v', 'a')")], ONE, BY_P)
scenario("filter_case", [add("one", ", map('P', 'x')")], ONE, BY_P)
scenario("filter_too_many", [add("one", ", map('p', 'x', 'q', '1')")], ONE, BY_P)
scenario("filter_unpartitioned", [add("flat", ", map('p', 'x')")])

# Partition specs that do and do not match the folders.
scenario("spec_order", [add("two")], TWO, "PARTITIONED BY (q, p)")
scenario("spec_none", [add("one")], ONE)
scenario("spec_transform", [add("one")], ONE, "PARTITIONED BY (truncate(1, p))")
scenario("spec_flat_source", [add("flat")], tail="PARTITIONED BY (v)")
scenario(
    "spec_older",
    ["ALTER TABLE cat.$t ADD PARTITION FIELD bucket(2, id)", add("one")],
    ONE,
    BY_P,
)
scenario("spec_dropped", ["ALTER TABLE cat.$t DROP PARTITION FIELD p", add("one")], ONE, BY_P)

# Duplicates.
scenario("twice", [add("flat"), add("flat")])
scenario("twice_unchecked", [add("flat"), add("flat", ", check_duplicate_files => false")])
scenario("twice_partitions", [add("one", ", map('p', 'x')"), add("one"), add("one", ", map('p', 'y')")], ONE, BY_P)
scenario("after_delete", [add("flat"), "DELETE FROM cat.$t", add("flat")])

# Sources of the session catalog.
sql(f"CREATE TABLE src_flat (id bigint, v string) USING parquet LOCATION '{SRC}/flat'")
sql(f"CREATE TABLE src_one {ONE} USING parquet PARTITIONED BY (p) LOCATION '{SRC}/one'")
sql("MSCK REPAIR TABLE src_one")
sql("CREATE VIEW src_view AS SELECT 1L AS id")
scenario("catalog_flat", ["CALL cat.system.add_files('$t', 'src_flat')"])
scenario("catalog_one", ["CALL cat.system.add_files('$t', 'default.src_one')"], ONE, BY_P)
scenario("catalog_filter", ["CALL cat.system.add_files('$t', 'default.src_one', map('p', 'y'))"], ONE, BY_P)
scenario("catalog_no_match", ["CALL cat.system.add_files('$t', 'default.src_one', map('p', 'z'))"], ONE, BY_P)
scenario("catalog_spec_none", ["CALL cat.system.add_files('$t', 'default.src_one')"], ONE)
scenario("catalog_missing", ["CALL cat.system.add_files('$t', 'default.nothing')"])
scenario("catalog_view", ["CALL cat.system.add_files('$t', 'default.src_view')"])

# Arguments and paths.
scenario(
    "arguments",
    [
        "CALL cat.system.add_files(source_table => '`parquet`.`$s/flat`', table => '$t', parallelism => 2)",
        add("missing"),
        add("not_parquet"),
        add("flat", ", parallelism => 0"),
        add("flat", ", parallelism => -1"),
        add("flat", ", check_duplicate_files => NULL"),
        add("flat", ", partition_filter => NULL"),
        add("flat", ", map(), true, 1, 1"),
        "CALL cat.system.add_files('$t')",
        "CALL cat.system.add_files()",
        "CALL cat.system.add_files('', '`parquet`.`$s/flat`')",
        "CALL cat.system.add_files(NULL, '`parquet`.`$s/flat`')",
        "CALL cat.system.add_files('$t', '')",
        "CALL cat.system.add_files('$t', NULL)",
        "CALL cat.system.add_files('$t', '`parquet`.``')",
        "CALL cat.system.add_files('$t', '`csv`.`$s/flat`')",
        "CALL cat.system.add_files('ns.nothing', '`parquet`.`$s/flat`')",
        "CALL cat.system.add_files(table => '$t', source => '`parquet`.`$s/flat`')",
    ],
)

with open(f"{OUT}/add-files-spark-{spark.version}.json", "w") as f:
    json.dump(RESULT, f, indent=1, sort_keys=True, default=str)
    f.write("\n")
print("wrote", len(RESULT), "scenarios", file=sys.stderr)
