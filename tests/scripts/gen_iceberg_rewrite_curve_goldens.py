# SPDX-License-Identifier: Apache-2.0
"""Goldens of ``rewrite_data_files`` with ``zorder(..)`` and ``hilbert(..)`` in ``sort_order`` (goldens G6 and G13).

Each case builds its own Hadoop-catalog table from three small appends, runs one ``CALL`` on a real Spark 4.1 +
Iceberg 1.12.0 and records the output row (bytes dropped) or the first line of the error with its class, then the live
files (record count, ``sort_order_id``) and the ``id`` values of each file in file order. ``id`` is one of the curve's
columns wherever the others have ties, so every recorded order is the only one Iceberg's keys allow.

Run (no container needed; any writable warehouse directory):

    JAVA_HOME=<jdk 17+> <spark-4.1.x>/bin/spark-submit --master 'local[1]' \
        --jars iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
        tests/scripts/gen_iceberg_rewrite_curve_goldens.py "$(mktemp -d)" \
        tests/fixtures/iceberg-1.12.0/rewrite_curve.json
"""

import json
import sys
from typing import Any

from pyspark.sql import SparkSession

WH = sys.argv[1]
OUT = sys.argv[2]

spark = (
    SparkSession.builder.appName("rewrite-curve-goldens")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.c.type", "hadoop")
    .config("spark.sql.catalog.c.warehouse", "file://" + WH)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.default.parallelism", "1")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
spark.sql("CREATE NAMESPACE IF NOT EXISTS c.db")

# The tables: columns, partitioning, the VALUES of the three appends.
TABLES: dict[str, dict[str, Any]] = {
    "numbers": {
        "columns": "id int, b boolean, l bigint, f float, d double, p string",
        "inserts": [
            "(5, true, -1L, 1.5F, -0.0D, 'x'), (1, false, 7L, CAST('NaN' AS FLOAT), 0.0D, 'y'), "
            "(9, NULL, 9223372036854775807L, -2.25F, CAST('NaN' AS DOUBLE), 'x')",
            "(3, true, NULL, 0.1F, -1.5D, 'x'), (NULL, false, 4L, NULL, 3.25D, 'y'), (7, true, 300L, 1.5F, NULL, 'x')",
            "(-2, false, -9223372036854775808L, CAST('-Infinity' AS FLOAT), 1e300D, 'y'), "
            "(8, NULL, 5L, 8.0F, 2.5D, 'x'), (4, true, 6L, -0.0F, -1e-300D, 'y'), (6, false, 8L, 0.0F, 9.0D, 'x')",
        ],
    },
    "times": {
        "columns": "id int, dt date, ts timestamp, tn timestamp_ntz",
        "inserts": [
            "(4, DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.5', TIMESTAMP_NTZ '1969-12-31 23:59:59.5'), "
            "(3, DATE '1970-01-01', TIMESTAMP '1969-12-31 23:59:59.25', TIMESTAMP_NTZ '1969-12-31 23:59:59.75')",
            "(2, DATE '2024-02-29', TIMESTAMP '2024-02-29 12:00:00.9', TIMESTAMP_NTZ '2024-02-29 12:00:00.9'), "
            "(1, DATE '2024-03-01', TIMESTAMP '2024-02-29 12:00:00.1', TIMESTAMP_NTZ '2024-02-29 12:00:00.95')",
            "(6, NULL, NULL, NULL), (5, DATE '0001-01-01', TIMESTAMP '1900-01-01 00:00:00', "
            "TIMESTAMP_NTZ '1900-01-01 00:00:00'), (7, DATE '2024-02-28', TIMESTAMP '1970-01-01 00:00:00', "
            "TIMESTAMP_NTZ '1970-01-01 00:00:00')",
        ],
    },
    "texts": {
        "columns": "id int, s string, bin binary",
        "inserts": [
            "(8, 'abcdefgh-z', X'0102030405060708FF'), (7, 'abcdefgh-a', X'010203040506070800'), "
            "(6, 'abcdefg\u00e9', X'')",
            "(5, 'abcdefg', X'FF'), (4, '', NULL), (3, NULL, X'00')",
            "(2, '\u20ac\u20ac\u20ac', X'7F80'), (1, '\u20ac\u20ac', X'0102'), (9, '\U0001f600\U0001f600\U0001f600', "
            "X'80'), (10, 'Z', X'01')",
        ],
    },
    "others": {
        "columns": "id int, dec decimal(5,2), st struct<a:int>, arr array<int>",
        "inserts": [
            "(2, 1.25, named_struct('a', 5), array(1))",
            "(1, -1.25, named_struct('a', 3), array(2))",
            "(3, NULL, NULL, NULL)",
        ],
    },
    "named-z": {"columns": "id int, ICEZVALUE int", "inserts": ["(2, 1)", "(1, 2)", "(3, 3)"]},
    "named-h": {"columns": "id int, icehvalue int, ICEHVALUE_ int", "inserts": ["(2, 1, 1)", "(1, 2, 1)", "(3, 3, 1)"]},
    "named-h-exact": {"columns": "id int, ICEHVALUE int", "inserts": ["(2, 1)", "(1, 2)", "(3, 3)"]},
}


def opts(**options: str) -> str:
    """``options`` with ``rewrite-all``; an underscore in a name is a hyphen."""
    pairs = {"rewrite-all": "true"} | {k.replace("_", "-"): v for k, v in options.items()}
    return "options => map(" + ", ".join(f"'{k}', '{v}'" for k, v in pairs.items()) + ")"


def order(text: str, strategy: str = "sort", **options: str) -> str:
    return f"strategy => '{strategy}', sort_order => '{text}', {opts(**options)}"


# name, table, PARTITIONED BY, ALTER TABLE clause after the appends, session setting, arguments after the table
CASES: list[tuple[str, str, str | None, str | None, tuple[str, str] | None, str]] = []


def case(
    name: str,
    table: str,
    args: str,
    by: str | None = None,
    alter: str | None = None,
    conf: tuple[str, str] | None = None,
) -> None:
    CASES.append((name, table, by, alter, conf, args))


BY_P = "ADD PARTITION FIELD p"
SENSITIVE = ("spark.sql.caseSensitive", "true")
for curve in ("zorder", "hilbert"):
    for table, columns in {
        "numbers": ["id", "id, l", "b, id", "f, id", "d, id", "id, b, l, f, d"],
        "times": ["dt, id", "ts, id", "tn, id", "id, ts, dt, tn"],
        "texts": ["s, id", "bin, id", "id, s, bin"],
    }.items():
        for listed in columns:
            case(f"{curve}.{table}.{listed.replace(', ', '-')}", table, order(f"{curve}({listed})"))
    case(f"{curve}.two-terms", "numbers", order(f"{curve}(id), {curve}(l)"))
    case(f"{curve}.direction-ignored", "numbers", order(f"{curve}(id, l) DESC NULLS FIRST"))
    case(f"{curve}.upper-case", "numbers", order(f"{curve.upper()}(ID, L)"))
    case(f"{curve}.mixed-case", "numbers", order(f"{curve}(ID, L)"))
    case(f"{curve}.upper-case.sensitive", "numbers", order(f"{curve}(ID, L)"), conf=SENSITIVE)
    case(f"{curve}.same-column-twice", "numbers", order(f"{curve}(id, id)"))
    case(f"{curve}.no-column", "numbers", order(f"{curve}()"))
    case(f"{curve}.number-argument", "numbers", order(f"{curve}(4, id)"))
    case(f"{curve}.nested-transform", "numbers", order(f"{curve}(bucket(4, id))"))
    case(f"{curve}.unknown-column", "numbers", order(f"{curve}(id, nope)"))
    case(f"{curve}.mixed-after", "numbers", order(f"id, {curve}(id, l)"))
    case(f"{curve}.mixed-before", "numbers", order(f"{curve}(id, l), id"))
    case(f"{curve}.binpack", "numbers", order(f"{curve}(id)", "binpack"))
    case(f"{curve}.binpack.mixed", "numbers", order(f"id, {curve}(id)", "binpack"))
    case(f"{curve}.unknown-strategy", "numbers", order(f"{curve}(id)", "nope"))
    case(f"{curve}.unknown-strategy.mixed", "numbers", order(f"id, {curve}(id)", "nope"))
    case(f"{curve}.no-strategy", "numbers", f"sort_order => '{curve}(id)', {opts()}")
    case(f"{curve}.partitioned", "numbers", order(f"{curve}(id, l)"), by="p")
    case(f"{curve}.partitioned.with-column", "numbers", order(f"{curve}(p, id)"), by="p")
    case(f"{curve}.partitioned.only-column", "numbers", order(f"{curve}(p)"), by="p")
    case(f"{curve}.partitioned.bucket", "numbers", order(f"{curve}(id, l)"), by="bucket(2, id)")
    case(f"{curve}.new-spec", "numbers", order(f"{curve}(id, l)"), alter=BY_P)
    case(f"{curve}.table-order", "numbers", order(f"{curve}(id)"), alter="WRITE ORDERED BY id")
    case(f"{curve}.decimal", "others", order(f"{curve}(dec, id)"))
    case(f"{curve}.struct", "others", order(f"{curve}(st, id)"))
    case(f"{curve}.array", "others", order(f"{curve}(arr, id)"))
    case(f"{curve}.nested", "others", order(f"{curve}(st.a, id)"))
    case(f"{curve}.named-z", "named-z", order(f"{curve}(id)"))
    case(f"{curve}.named-h", "named-h", order(f"{curve}(id)"))
    case(f"{curve}.named-h-exact", "named-h-exact", order(f"{curve}(id)"))
    case(f"{curve}.where-bad", "numbers", f"{order(f'{curve}(nope)')}, where => 'id >'")
    case(f"{curve}.where", "numbers", f"{order(f'{curve}(id, l)')}, where => 'id >= 8'")
    case(f"{curve}.options.unknown", "numbers", order(f"{curve}(id)", nope="1"))
    case(f"{curve}.options.shuffle-zero", "numbers", order(f"{curve}(id)", shuffle_partitions_per_file="0"))
    case(f"{curve}.options.compression", "numbers", order(f"{curve}(id, l)", compression_factor="1.5"))
    for size in ("1", "3", "20", "0", "x"):
        text = order(f"{curve}(s, id)", var_length_contribution=size)
        case(f"{curve}.options.var-length.{size}", "texts", text)
    for size in ("8", "9", "10", "0", "x"):
        case(f"{curve}.options.max-size.{size}", "numbers", order(f"{curve}(id, l)", max_output_size=size))
    both = order(f"{curve}(id)", max_output_size="0", var_length_contribution="0", shuffle_partitions_per_file="0")
    case(f"{curve}.options.all-bad", "numbers", both)
case("both-curves", "numbers", order("zorder(id), hilbert(l)"))
case("both-curves-and-column", "numbers", order("zorder(id), hilbert(l), id"))
for strategy in ("sort", "binpack"):
    for option in ("max_output_size", "var_length_contribution"):
        plain = f"strategy => '{strategy}', {opts(**{option: '8'})}"
        case(f"{strategy}.{option}", "numbers", plain, alter="WRITE ORDERED BY id")


def run(
    index: int, name: str, table: str, by: str | None, alter: str | None, conf: tuple[str, str] | None, args: str
) -> dict[str, Any]:
    t = f"c.db.t{index}"
    shape = TABLES[table]
    spark.sql(f"CREATE TABLE {t} ({shape['columns']}) USING iceberg" + (f" PARTITIONED BY ({by})" if by else ""))
    for values in shape["inserts"]:
        spark.sql(f"INSERT INTO {t} VALUES {values}")
    if alter:
        spark.sql(f"ALTER TABLE {t} {alter}")
    done: dict[str, Any] = {"name": name, "table": table, "by": by, "alter": alter, "conf": conf, "args": args}
    if conf:
        spark.conf.set(*conf)
    try:
        row = spark.sql(f"CALL c.system.rewrite_data_files(table => 'db.t{index}', {args})").collect()[0].asDict()
        row.pop("rewritten_bytes_count")
        done["result"] = row
    except Exception as e:  # any failure of the call is the golden
        java = getattr(e, "java_exception", None) or getattr(e, "_origin", None)
        done["error"] = {
            "type": java.getClass().getName() if java is not None else type(e).__name__,
            "message": str(java.getMessage() if java is not None else e).split("\n")[0],
        }
    if conf:
        spark.conf.unset(conf[0])
    if "error" not in done:
        rows: dict[str, list[int | None]] = {}
        for file, value in spark.sql(f"SELECT _file, id FROM {t} ORDER BY _file, _pos").collect():
            rows.setdefault(file, []).append(value)
        meta = spark.sql(f"SELECT file_path, sort_order_id FROM {t}.files").collect()
        done["files"] = sorted(({"sort_order_id": o, "ids": rows[f]} for f, o in meta), key=json.dumps)
    return done


cases = [run(i, *c) for i, c in enumerate(CASES)]
head = {"spark": spark.version, "iceberg": "1.12.0"}
with open(OUT, "w", encoding="utf-8") as out:
    json.dump(head | {"tables": TABLES, "cases": cases}, out, indent=1)
    out.write("\n")
