# SPDX-License-Identifier: Apache-2.0
"""Goldens of ``rewrite_data_files`` with ``strategy``, ``sort_order`` and ``where`` (EN-C7, EN-S6).

Each case builds its own Hadoop-catalog table from three small appends (rows out of order), runs one ``CALL`` on a
real Spark 4.1 + Iceberg 1.12.0 and records the output row (bytes dropped) or the first line of the error with its
class, then the live files (partition, record count, ``sort_order_id``) and the rows of each file in file order.

Run (no container needed; any writable warehouse directory):

    JAVA_HOME=<jdk 17+> <spark-4.1.x>/bin/spark-submit --master 'local[1]' \
        --jars iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
        tests/scripts/gen_iceberg_rewrite_sort_goldens.py "$(mktemp -d)" \
        tests/fixtures/iceberg-1.12.0/rewrite_sort.json
"""

import json
import sys
from typing import Any

from pyspark.sql import SparkSession

WH = sys.argv[1]
OUT = sys.argv[2]

spark = (
    SparkSession.builder.appName("rewrite-sort-goldens")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.c.type", "hadoop")
    .config("spark.sql.catalog.c.warehouse", "file://" + WH)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.default.parallelism", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
spark.sql("CREATE NAMESPACE IF NOT EXISTS c.db")
spark.udf.register("my_udf", lambda n: n is not None and n > 3, "boolean")

INSERTS = [
    "(5, 'e', 'x', 2.5D), (1, 'a', 'y', 1.5D), (9, NULL, 'x', CAST('NaN' AS DOUBLE))",
    "(3, 'c', 'x', -0.0D), (NULL, 'n', 'y', 0.0D), (7, 'b', 'x', NULL)",
    "(2, 'd', 'y', -1.5D), (8, 'A', 'x', 9.0D), (4, 'b', 'y', 0.5D)",
]
COLUMNS = "(id int, s string, p string, d double)"
ORDERED = "WRITE ORDERED BY s DESC NULLS LAST, id"
LOCAL = "WRITE LOCALLY ORDERED BY id DESC"
DISTRIBUTED = "WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY id"
ALL = "options => map('rewrite-all', 'true')"


def opts(**options: str) -> str:
    """``options`` with ``rewrite-all``; an underscore in a name is a hyphen."""
    pairs = {"rewrite-all": "true"} | {k.replace("_", "-"): v for k, v in options.items()}
    return "options => map(" + ", ".join(f"'{k}', '{v}'" for k, v in pairs.items()) + ")"


# name, partitioned, ALTER TABLE clause, arguments after the table
CASES: list[tuple[str, bool, str | None, str]] = [
    ("binpack.ordered-table", False, ORDERED, ALL),
    ("binpack.locally-ordered-table", False, LOCAL, ALL),
    ("binpack.explicit.ordered-table", False, ORDERED, f"strategy => 'binpack', {ALL}"),
    ("binpack.partitioned.ordered-table", True, ORDERED, ALL),
    ("binpack.with-sort-order", False, None, f"strategy => 'binpack', sort_order => 'id', {ALL}"),
    ("sort.table-order", False, ORDERED, f"strategy => 'sort', {ALL}"),
    ("sort.table-local-order", False, LOCAL, f"strategy => 'sort', {ALL}"),
    ("sort.partitioned.table-order", True, ORDERED, f"strategy => 'sort', {ALL}"),
    ("sort.partitioned.distributed", True, DISTRIBUTED, f"strategy => 'sort', {ALL}"),
    ("sort.no-table-order", False, None, f"strategy => 'sort', {ALL}"),
    ("sort.no-table-order.partitioned", True, None, f"strategy => 'sort', {ALL}"),
    ("sort.upper-case", False, ORDERED, f"strategy => 'SORT', {ALL}"),
    ("strategy.unknown", False, None, f"strategy => 'nope', {ALL}"),
    ("strategy.empty", False, None, f"strategy => '', {ALL}"),
    ("order.alone", False, None, f"sort_order => 'id', {ALL}"),
    ("order.overrides-table", False, ORDERED, f"strategy => 'sort', sort_order => 'id DESC', {ALL}"),
    ("order.same-as-table", False, LOCAL, f"strategy => 'sort', sort_order => 'id DESC NULLS LAST', {ALL}"),
    ("order.partitioned", True, None, f"strategy => 'sort', sort_order => 'id', {ALL}"),
    ("order.case", False, None, f"strategy => 'sort', sort_order => 'ID desc nulls first', {ALL}"),
    ("order.asc-nulls-last", False, None, f"strategy => 'sort', sort_order => 'id ASC NULLS LAST', {ALL}"),
    ("order.two", False, None, f"strategy => 'sort', sort_order => 'p ASC, s DESC NULLS FIRST', {ALL}"),
    ("order.double", False, None, f"strategy => 'sort', sort_order => 'd ASC NULLS FIRST', {ALL}"),
    ("order.double-desc", False, None, f"strategy => 'sort', sort_order => 'd DESC NULLS LAST', {ALL}"),
    ("order.bucket", False, None, f"strategy => 'sort', sort_order => 'bucket(4, id), id', {ALL}"),
    ("order.truncate", False, None, f"strategy => 'sort', sort_order => 'truncate(4, id) DESC, s', {ALL}"),
    ("order.quoted", False, None, f"strategy => 'sort', sort_order => '`id` DESC', {ALL}"),
    ("order.unknown-column", False, None, f"strategy => 'sort', sort_order => 'nope', {ALL}"),
    ("order.syntax", False, None, f"strategy => 'sort', sort_order => 'id DESC NULLS', {ALL}"),
    ("order.expression", False, None, f"strategy => 'sort', sort_order => 'id + 1', {ALL}"),
    ("order.function", False, None, f"strategy => 'sort', sort_order => 'upper(s)', {ALL}"),
    ("order.empty", False, None, f"strategy => 'sort', sort_order => '', {ALL}"),
    ("order.twice", False, None, f"strategy => 'sort', sort_order => 'id, id DESC', {ALL}"),
    ("zorder.two", False, None, f"strategy => 'sort', sort_order => 'zorder(id, s)', {ALL}"),
    ("zorder.one", False, None, f"strategy => 'sort', sort_order => 'zorder(id)', {ALL}"),
    ("zorder.mixed", False, None, f"strategy => 'sort', sort_order => 'id, zorder(id, s)', {ALL}"),
    ("zorder.unknown-column", False, None, f"strategy => 'sort', sort_order => 'zorder(id, nope)', {ALL}"),
    ("options.unknown.sort", False, ORDERED, f"strategy => 'sort', {opts(nope='1')}"),
    ("options.compression-factor", False, ORDERED, f"strategy => 'sort', {opts(compression_factor='1.5')}"),
    ("options.compression-factor.zero", False, ORDERED, f"strategy => 'sort', {opts(compression_factor='0')}"),
    ("options.shuffle-partitions", False, ORDERED, f"strategy => 'sort', {opts(shuffle_partitions_per_file='2')}"),
    (
        "options.shuffle-partitions.zero",
        False,
        ORDERED,
        f"strategy => 'sort', {opts(shuffle_partitions_per_file='0')}",
    ),
    ("options.compression-factor.binpack", False, None, opts(compression_factor="1.5")),
    ("where.all", False, None, f"where => 'id IS NOT NULL OR id IS NULL', {ALL}"),
    ("where.none", False, None, f"where => 'id > 100', {ALL}"),
    ("where.some-files", False, None, f"where => 'id > 8', {ALL}"),
    ("where.two-files", False, None, f"where => 'id >= 8', {ALL}"),
    ("where.partition", True, None, f"where => 'p = \"x\"', {ALL}"),
    ("where.partition-and-column", True, None, f"where => 'p = \"x\" AND id = 9', {ALL}"),
    ("where.in", True, None, f"where => 'p IN (\"y\", \"z\")', {ALL}"),
    ("where.starts-with", False, None, f"where => 's LIKE \"e%\"', {ALL}"),
    ("where.like", False, None, f"where => 's LIKE \"%e\"', {ALL}"),
    ("where.not", False, None, f"where => 'NOT (id < 8)', {ALL}"),
    ("where.null", False, None, f"where => 'id IS NULL', {ALL}"),
    ("where.null-safe", False, None, f"where => 'id <=> 9', {ALL}"),
    ("where.cast", False, None, f"where => 'id = \"9\"', {ALL}"),
    ("where.long-literal", False, None, f"where => 'id = 9L', {ALL}"),
    ("where.nan", False, None, f"where => 'isnan(d)', {ALL}"),
    ("where.function", False, None, f"where => 'upper(s) = \"E\"', {ALL}"),
    ("where.arithmetic", False, None, f"where => 'id + 1 = 10', {ALL}"),
    ("where.half-function", False, None, f"where => 'id = 9 AND upper(s) = \"E\"', {ALL}"),
    ("where.foldable", False, None, f"where => 'id = 4 + 5', {ALL}"),
    ("where.system-bucket", False, None, f"where => 'system.bucket(4, id) = 0', {ALL}"),
    ("where.column-column", False, None, f"where => 'id = d', {ALL}"),
    ("where.true", False, None, f"where => 'true', {ALL}"),
    ("where.false", False, None, f"where => 'false', {ALL}"),
    ("where.not-boolean", False, None, f"where => 'id', {ALL}"),
    ("where.udf", False, None, f"where => 'my_udf(id)', {ALL}"),
    ("where.subquery", False, None, f"where => 'id IN (SELECT 9)', {ALL}"),
    ("where.unknown-column", False, None, f"where => 'nope = 1', {ALL}"),
    ("where.syntax", False, None, f"where => 'id >', {ALL}"),
    ("where.empty", False, None, f"where => '', {ALL}"),
    ("where.case", False, None, f"where => 'ID = 9', {ALL}"),
    ("where.sort", False, None, f"strategy => 'sort', sort_order => 'id DESC', where => 'id >= 8', {ALL}"),
    ("where.bad-and-strategy-bad", False, None, f"strategy => 'nope', where => 'id >', {ALL}"),
    ("where.bad-and-order-bad", False, None, f"strategy => 'sort', sort_order => 'nope', where => 'id >', {ALL}"),
]


def rows(sql: str) -> list[list[Any]]:
    return [[v if v is None or isinstance(v, (bool, int, str)) else str(v) for v in r] for r in spark.sql(sql).collect()]


def run(index: int, name: str, partitioned: bool, alter: str | None, args: str) -> dict[str, Any]:
    table = f"t{index}"
    by = " PARTITIONED BY (p)" if partitioned else ""
    spark.sql(f"CREATE TABLE c.db.{table} {COLUMNS} USING iceberg{by}")
    for values in INSERTS:
        spark.sql(f"INSERT INTO c.db.{table} VALUES {values}")
    # After the appends, so the old files are not sorted.
    if alter:
        spark.sql(f"ALTER TABLE c.db.{table} {alter}")
    case: dict[str, Any] = {"name": name, "partitioned": partitioned, "alter": alter, "args": args}
    try:
        row = spark.sql(f"CALL c.system.rewrite_data_files(table => 'db.{table}', {args})").collect()[0].asDict()
        row.pop("rewritten_bytes_count")
        case["result"] = row
    except Exception as e:  # any failure of the call is the golden
        java = getattr(e, "java_exception", None) or getattr(e, "_origin", None)
        case["error"] = {
            "type": java.getClass().getName() if java is not None else type(e).__name__,
            "message": str(java.getMessage() if java is not None else e).split("\n")[0],
        }
    names = [r[0] for r in rows(f"SELECT file_path FROM c.db.{table}.files ORDER BY file_path")]
    live = {
        f: rows(f"SELECT id, s, p, d FROM c.db.{table} WHERE _file = '{f}' ORDER BY _pos") for f in names
    }
    meta = rows(f"SELECT file_path, record_count, sort_order_id FROM c.db.{table}.files")
    case["files"] = sorted(
        ({"records": n, "sort_order_id": order, "rows": live[f]} for f, n, order in meta),
        key=lambda f: json.dumps(f, sort_keys=True),
    )
    return case


done = [run(i, *case) for i, case in enumerate(CASES)]
with open(OUT, "w", encoding="utf-8") as out:
    json.dump({"spark": spark.version, "iceberg": "1.12.0", "inserts": INSERTS, "cases": done}, out, indent=1)
    out.write("\n")
