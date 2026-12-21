# SPDX-License-Identifier: Apache-2.0
"""Which ``COUNT``, ``MIN`` and ``MAX`` queries Spark answers from table metadata (F5-MD).

For each table and query it records the result over the whole table (column names, types, rows), then
wrecks every data file and asks again: a query that still gives the same rows read no data page
(``answered``), one that fails read a data file (``cause``: the class of the innermost exception). Delta and
Iceberg data files are removed. In a plain Parquet file every byte before the footer is overwritten, since Spark
itself reads footers.

Run it once per format inside the Spark image (delta-spark comes from Maven Central):

    chmod 777 "$OUT"
    docker run --rm -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0 [--packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy] \
        /scripts/gen_metadata_answers_goldens.py parquet|delta /out/metadata-answers-<format>.json

then copy the file to ``tests/fixtures/spark-<version>/`` (Parquet: 4.2.0 and 4.3.0; Delta: 4.2.0 with
delta-spark 4.4.1). The consumer is ``crates/krishiv-session/tests/metadata_answers_goldens.rs``, which
builds the same tables from ``columns``, ``source``, ``deletes`` and ``empty_partition``.

Iceberg (Spark 4.1.0, the newest its runtime has a build for) keeps its tables at ``/wh``:

    mkdir "$OUT/wh" && chmod 777 "$OUT" "$OUT/wh"
    docker run --rm -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" -v "$OUT/wh:/wh" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_metadata_answers_goldens.py iceberg /out/answers.json

then replace ``tests/fixtures/iceberg-1.12.0/metadata-answers/`` with ``$OUT``: ``wh`` holds the metadata of
Spark's own tables without their data files, so what Krishiv answers over it, it answers from metadata. The
consumer is ``crates/krishiv-connectors-iceberg/src/iceberg_v0/metadata_answer_tests.rs``.
"""

import glob
import json
import os
import shutil
import sys
from datetime import date, datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame, SparkSession

FORMAT_VERSION = 1
WAREHOUSE = "/wh"

# The data columns every table has: name, type, expression over `id`.
COLUMNS = [
    ("i", "int", "cast(id as int)"),
    ("l", "bigint", "if(id % 5 = 0, null, id)"),
    ("si", "smallint", "cast(id as smallint)"),
    ("ti", "tinyint", "cast(id as tinyint)"),
    ("d", "decimal(10,2)", "cast(id as decimal(10,2))"),
    ("w", "decimal(38,4)", "cast(id as decimal(38,4))"),
    ("f", "float", "cast(id as float)"),
    ("g", "double", "if(id = 7, double('NaN'), double(id))"),
    ("s", "string", "concat('v', id)"),
    ("b", "boolean", "id % 2 = 0"),
    ("dt", "date", "date_add(date'2020-01-01', cast(id as int))"),
    ("ts", "timestamp", "timestamp_seconds(1600000000 + id)"),
    ("ntz", "timestamp_ntz", "cast(timestamp_seconds(1600000000 + id) as timestamp_ntz)"),
    ("bin", "binary", "cast(concat('b', id) as binary)"),
    ("nn", "int", "cast(null as int)"),
]

# Partition column types: expression over `id` (two values) and a literal of the larger one.
PARTITIONS = {
    "int": ("cast(id % 2 as int)", "1"),
    "bigint": ("id % 2", "1"),
    "smallint": ("cast(id % 2 as smallint)", "1"),
    "tinyint": ("cast(id % 2 as tinyint)", "1"),
    "string": ("concat('v', id % 2)", "'v1'"),
    "date": ("date_add(date'2020-01-01', cast(id % 2 as int))", "date'2020-01-02'"),
    "timestamp": ("timestamp_seconds(1600000000 + id % 2)", "timestamp_seconds(1600000001)"),
    "timestamp_ntz": (
        "cast(timestamp_seconds(1600000000 + id % 2) as timestamp_ntz)",
        "timestamp_ntz'2020-09-13 12:26:41'",
    ),
    "decimal(10,2)": ("cast(id % 2 as decimal(10,2))", "1.00"),
    "boolean": ("id % 2 = 1", "true"),
    "float": ("cast(id % 2 as float)", "1.0"),
    "double": ("cast(id % 2 as double)", "1.0"),
    "binary": ("cast(concat('b', id % 2) as binary)", "X'6231'"),
}

INT_PARTITION = PARTITIONS["int"][0]


def select(*aggregates: str, where: str = "") -> list[str]:
    """One query over the table for each of ``aggregates``."""
    return [f"select {a} from {{t}}{where}" for a in aggregates]


def data_shapes() -> list[str]:
    """Aggregates over every data column type, with and without a filter."""
    return [
        *select("count(*)", "count(1)", "count(null)", "count(i)", "count(l)", "count(nn)"),
        *select(*(f"min({c}), max({c})" for c, _, _ in COLUMNS)),
        *select(
            "count(*), min(i), max(i)",
            "max(distinct i)",
            "count(*), max(distinct i)",
            "count(distinct i)",
            "sum(i)",
        ),
        *select("count(*)", "count(l)", "min(i), max(i)", where=" where p = 1"),
        *select("count(*)", where=" where i < 5"),
        *select("p, count(*)", where=" group by p"),
    ]


def partition_shapes(largest: str) -> list[str]:
    """Aggregates over the partition column, whose larger value is ``largest``."""
    return [
        *select(
            "min(p), max(p)",
            "count(p)",
            "max(p)",
            "count(*), min(p)",
            "max(distinct p)",
            "count(distinct p)",
        ),
        *select("count(*)", "min(p), max(p)", "count(p)", where=f" where p = {largest}"),
    ]


def forms(c: str) -> list[str]:
    """The plans around an aggregate over ``c``, a column whose ``max`` the source answers alone."""
    return [
        *select(
            "count(*) as n",
            f"max({c})",
            "count(*) + 1",
            "cast(count(*) as int)",
            f"min({c}) + 1",
            "count(*), sum(i)",
            f"count(*) filter (where {c} > 0)",
        ),
        "select (select count(*) from {t}) c",
        f"select (select count(*) from {{t}}) c, (select max({c}) from {{t}}) m",
        f"select id from range(30) where id < (select max({c}) from {{t}})",
        "select count(*) from {t} union all select count(*) from {t}",
        f"select count(*) from {{t}} union all select max({c}) from {{t}}",
        f"select max({c}) from {{t}} union all select 1",
        "select count(*) from {t} limit 1",
        "select count(*) from {t} having count(*) > 5",
        f"select max({c}) m from {{t}} order by m",
        f"select count(*), max({c}) from (select {c} from {{t}})",
        f"select count(*), max(x) from (select {c} as x from {{t}})",
        f"select count(*) from (select {c} as x from {{t}})",
        f"select count(*) from (select {c} + 1 as x from {{t}})",
        f"select max(x) from (select {c} + 1 as x from {{t}})",
    ]


MERGE_ON_READ = "alter table {t} set tblproperties ('write.delete.mode' = 'merge-on-read')"

SMALL = select("count(*)", "count(i)", "min(i), max(i)", "min(p), max(p)", "count(p)")


def tables(kind: str) -> list[dict[str, Any]]:
    """The tables and the queries over each."""
    out = [
        {"name": "data columns", "partition": ("int", INT_PARTITION), "queries": data_shapes()},
        {
            "name": "plan forms",
            "partition": ("int", INT_PARTITION),
            "queries": forms("p" if kind == "parquet" else "i"),
        },
        {
            "name": "null partition",
            "partition": ("int", "if(id % 2 = 0, null, cast(id % 4 as int))"),
            "queries": SMALL,
        },
    ]
    for t, (expression, largest) in PARTITIONS.items():
        if kind == "iceberg" and t in ("smallint", "tinyint"):
            continue  # Iceberg has neither.
        out.append(
            {
                "name": f"partition {t}",
                "partition": (t, expression),
                "queries": partition_shapes(largest),
            }
        )
    if kind == "parquet":
        out.append(
            {
                "name": "a file without a row",
                "partition": ("int", INT_PARTITION),
                "empty_partition": "p=7",
                "queries": SMALL,
            }
        )
    elif kind == "iceberg":
        whole = {"partition": ("int", INT_PARTITION), "queries": SMALL}
        added = select("count(*)", "count(a)", "min(a), max(a)")
        out += [
            {"name": "no file", "where": "false", **whole},
            {"name": "position deletes", "then": [MERGE_ON_READ, "delete from {t} where i in (0, 19)"], **whole},
            {
                "name": "deletion vectors",
                "then": [
                    "alter table {t} set tblproperties ('format-version' = '3')",
                    MERGE_ON_READ,
                    "delete from {t} where i in (0, 19)",
                ],
                **whole,
            },
            {"name": "partition deleted", "then": ["delete from {t} where p = 1"], **whole},
            {
                "name": "no longer partitioned",
                "then": ["alter table {t} drop partition field p", "insert into {t} select * from {t}"],
                **whole,
            },
            {
                "name": "int widened to bigint",
                "then": ["alter table {t} alter column i type bigint", "insert into {t} select * from {t}"],
                **whole,
            },
            {
                "name": "column added",
                "then": ["alter table {t} add column a int", "insert into {t} select * except (a), i from {t}"],
                **whole,
                "queries": added,
            },
            {
                "name": "counts only",
                "then": [
                    "alter table {t} set tblproperties ('write.metadata.metrics.default' = 'counts')",
                    "insert overwrite {t} select * from {t}",
                ],
                **whole,
            },
        ]
    else:
        whole = {"partition": ("int", INT_PARTITION), "queries": SMALL}
        out += [
            {"name": "no file", "where": "false", **whole},
            {
                "name": "deletion vectors",
                "deletes": ["i in (0, 19)"],
                **whole,
                "queries": data_shapes() + SMALL,
            },
            {"name": "partition deleted", "deletes": ["p = 1"], **whole},
            {
                "name": "partition deleted in two steps",
                "deletes": ["p = 1 and i < 10", "p = 1 and i >= 10"],
                **whole,
            },
        ]
    return out


def cell(value: Any) -> str | None:
    """A value as text; timestamps as microseconds since the epoch."""
    if value is None:
        return None
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, datetime):
        return str((value - datetime(1970, 1, 1)) // timedelta(microseconds=1))
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bytes | bytearray):
        return value.hex()
    return "NaN" if value != value else str(value)


def result(df: DataFrame) -> dict[str, Any]:
    """Column names, types and the rows in sorted order."""
    rows = [[cell(v) for v in row] for row in df.collect()]
    return {
        "columns": [[f.name, f.dataType.simpleString()] for f in df.schema.fields],
        "rows": sorted(rows, key=json.dumps),
    }


def cause(error: Exception) -> str:
    """The class of the innermost exception."""
    java = getattr(error, "java_exception", None)
    if java is None:
        # `pyspark` converts what it knows and keeps the JVM exception as `_origin`.
        java = getattr(error, "_origin", None)
    while java is not None and java.getCause() is not None:
        java = java.getCause()
    return type(error).__name__ if java is None else java.getClass().getName()


def data_files(root: str) -> list[str]:
    """The table's data files."""
    found = glob.glob(root + "/**/*.parquet", recursive=True)
    return [f for f in found if "/_delta_log/" not in f]


def wreck(kind: str, root: str) -> int:
    """Removes the data files of a Delta or Iceberg table, or overwrites the pages of Parquet files."""
    files = data_files(root)
    for path in files:
        if kind != "parquet":
            os.remove(path)
            continue
        with open(path, "rb") as f:
            raw = bytearray(f.read())
        end = len(raw) - 8 - int.from_bytes(raw[-8:-4], "little")
        raw[4:end] = b"\xff" * (end - 4)
        with open(path, "wb") as f:
            f.write(raw)
        checksum = os.path.join(os.path.dirname(path), f".{os.path.basename(path)}.crc")
        if os.path.exists(checksum):
            os.remove(checksum)
    return len(files)


def keep_current(root: str) -> str:
    """Removes what is left of an Iceberg table's data and its old metadata files; the current one's path."""
    shutil.rmtree(f"{root}/data", ignore_errors=True)
    versions = glob.glob(f"{root}/metadata/v*.metadata.json")
    versions.sort(key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
    for path in versions[:-1]:
        os.remove(path)
    for path in glob.glob(f"{root}/metadata/.*.crc") + glob.glob(f"{root}/metadata/version-hint.text"):
        os.remove(path)
    return f"file:{versions[-1]}"


def record(spark: SparkSession, kind: str, number: int, table: dict[str, Any]) -> dict[str, Any]:
    """Creates ``table``, runs its queries over it whole, then over its wrecked files."""
    root = f"/tmp/metadata-answers-{number}"
    name = f"{kind}.`{root}`"
    if kind == "iceberg":
        root = f"{WAREHOUSE}/db/t{number}"
        name = f"o.db.t{number}"
    partition_type, partition = table["partition"]
    expressions = [f"{e} as {c}" for c, _, e in COLUMNS] + [f"{partition} as p"]
    where = table.get("where", "true")
    source = f"select {', '.join(expressions)} from range(0, 20, 1, 1) where {where}"
    columns = ", ".join(f"{c} {t}" for c, t, _ in COLUMNS) + f", p {partition_type}"
    if kind == "iceberg":
        columns = columns.replace("smallint", "int").replace("tinyint", "int")
    if kind == "delta":
        spark.sql(
            f"create table {name} ({columns}) using delta partitioned by (p) "
            "tblproperties ('delta.enableDeletionVectors' = 'true')"
        )
        spark.sql(f"insert into {name} {source}")
    elif kind == "iceberg":
        spark.sql(
            f"create table {name} ({columns}) using iceberg partitioned by (p) tblproperties ('format-version' = '2')"
        )
        spark.sql(f"insert into {name} {source}")
    else:
        spark.sql(source).write.partitionBy("p").parquet(root)
        if "empty_partition" in table:
            empty = spark.sql(source.replace("where true", "where false")).drop("p")
            empty.coalesce(1).write.parquet(f"{root}/{table['empty_partition']}")
    deletes = table.get("deletes", [])
    for condition in deletes:
        spark.sql(f"delete from {name} where {condition}")
    for statement in table.get("then", []):
        spark.sql(statement.format(t=name))
    queries = table["queries"]
    whole = [result(spark.sql(q.format(t=name))) for q in queries]
    files = wreck(kind, root)
    cases = []
    for query, expected in zip(queries, whole, strict=True):
        case = {"query": query, **expected}
        try:
            again = result(spark.sql(query.format(t=name)))
        except Exception as error:
            case |= {"answered": False, "cause": cause(error)}
        else:
            if again != expected:
                raise AssertionError(f"{table['name']}: {query}: {again}, was {expected}")
            case["answered"] = True
        cases.append(case)
    out = {"name": table["name"], "columns": columns, "source": source, "files": files}
    for key in ("deletes", "empty_partition", "then"):
        if key in table:
            out[key] = table[key]
    if kind == "iceberg":
        out["metadata"] = keep_current(root)
    return out | {"cases": cases}


def main() -> None:
    """``parquet|delta|iceberg <output file>``."""
    kind, output = sys.argv[1:]
    builder = SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
    if kind == "delta":
        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    if kind == "iceberg":
        extensions = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        builder = (
            builder.config("spark.sql.extensions", extensions)
            .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.o.type", "hadoop")
            .config("spark.sql.catalog.o.warehouse", WAREHOUSE)
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    document = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_metadata_answers_goldens.py",
        "format": kind,
        "spark": spark.version,
        "tables": [record(spark, kind, n, t) for n, t in enumerate(tables(kind))],
    }
    with open(output, "w", encoding="utf-8") as f:
        json.dump(document, f, indent=1)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
