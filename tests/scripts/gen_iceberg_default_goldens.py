# SPDX-License-Identifier: Apache-2.0
"""Iceberg v3 column default values, written and read back by Spark (F5-V3, design 0.4-W2 section 5.1).

Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, a Hadoop catalog with the warehouse at ``/wh``.
Run from the repository root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/wh" \
        -v /etc/passwd:/etc/passwd:ro -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_default_goldens.py /wh

then delete the ``*.crc`` files and replace ``tests/fixtures/iceberg-1.12.0/defaults/wh/`` with ``$OUT``.

Each table is written first and gets its columns with defaults afterwards, through Iceberg's ``UpdateSchema``, so the
first data file lacks them and the second holds them. Tables: ``types`` (one column per type), ``nested`` (a default
inside a struct, a list's struct and a map's struct), ``changed`` (the default changed after the column was added: the
initial default stays, the write default moves), ``required`` (a required column), ``deleted`` (a merge-on-read DELETE
on the default), ``partitioned`` (an identity partition on the column, added later). ``EXPECTED.json`` records for each
the current metadata file, Spark's schema (``json()``), and each query's rows (``to_json`` with nulls kept) or error,
with the vectorized reader and without it.
"""

import json
import os
import sys

from pyspark.sql import SparkSession

# Column, Iceberg type, default (a Python value, converted by Iceberg's `Literal.to`), a stored value as Spark SQL.
TYPES = [
    ("c_boolean", "boolean", True, "false"),
    ("c_int", "int", 34, "1"),
    ("c_long", "long", 4900000000, "2L"),
    ("c_float", "float", 12.25, "CAST(1.5 AS FLOAT)"),
    ("c_double", "double", -0.5, "2.5D"),
    ("c_decimal", "decimal(9,2)", "14.20", "CAST(1.23 AS DECIMAL(9,2))"),
    ("c_decimal38", "decimal(38,10)", "-1234567890123456789.0123456789", "CAST(1 AS DECIMAL(38,10))"),
    ("c_date", "date", "2024-12-17", "DATE'2020-01-01'"),
    ("c_timestamp", "timestamp", "2024-12-17T23:59:59.999999", "TIMESTAMP_NTZ'2020-01-01 00:00:00'"),
    ("c_timestamptz", "timestamptz", "2024-12-17T23:59:59.999999+00:00", "TIMESTAMP'2020-01-01 00:00:00'"),
    ("c_string", "string", "iceberg", "'stored'"),
    ("c_empty", "string", "", "'stored'"),
    ("c_uuid", "uuid", "f79c3e09-677c-4bbd-a479-3f349cb785e7", None),
    ("c_fixed", "fixed[4]", b"\x00\x01\xfe\xff", None),
    ("c_binary", "binary", b"\x01\x02\xff", "X'0A'"),
]

EXACT = ["c_float", "c_double", "c_decimal", "c_decimal38", "c_date", "c_timestamp", "c_timestamptz"]


def main(wh):
    spark = (
        SparkSession.builder.appName("iceberg-default-goldens")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.h.type", "hadoop")
        .config("spark.sql.catalog.h.warehouse", wh)
        .config("spark.sql.catalog.h.cache-enabled", "false")
        .getOrCreate()
    )
    sql = spark.sql
    iceberg = spark.sparkContext._jvm.org.apache.iceberg

    def create(name, columns):
        sql(
            f"CREATE TABLE h.db.{name} ({columns}) USING iceberg "
            "TBLPROPERTIES ('format-version' = '3', 'write.delete.mode' = 'merge-on-read')"
        )

    def load(name):
        return iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f"h.db.{name}")

    def type_of(text):
        return iceberg.types.Types.fromPrimitiveString(text)

    def literal(value, text):
        return iceberg.expressions.Expressions.lit(value).to(type_of(text))

    def add(name, columns, parent=None):
        update = load(name).updateSchema()
        for column, text, value in columns:
            if parent is None:
                update = update.addColumn(column, type_of(text), None, literal(value, text))
            else:
                update = update.addColumn(parent, column, type_of(text), None, literal(value, text))
        update.commit()

    create("types", "id INT")
    sql("INSERT INTO h.db.types VALUES (1), (2)")
    add("types", [(c, t, d) for c, t, d, _ in TYPES])
    stored = ", ".join(v or "NULL" for *_, v in TYPES)
    nulls = ", ".join("NULL" for _ in TYPES)
    sql(f"INSERT INTO h.db.types SELECT /*+ COALESCE(1) */ * FROM VALUES (3, {stored}), (4, {nulls})")

    create("nested", "id INT, s STRUCT<a: INT>, l ARRAY<STRUCT<a: INT>>, m MAP<STRING, STRUCT<a: INT>>")
    sql(
        "INSERT INTO h.db.nested SELECT /*+ COALESCE(1) */ * FROM VALUES "
        "(1, named_struct('a', 1), array(named_struct('a', 1), NULL), map('k', named_struct('a', 1))), "
        "(2, NULL, NULL, NULL), (3, named_struct('a', NULL), array(), map())"
    )
    add("nested", [("b", "int", 7)], "s")
    add("nested", [("b", "string", "in a list")], "l.element")
    add("nested", [("b", "long", 9)], "m.value")
    sql(
        "INSERT INTO h.db.nested VALUES (4, named_struct('a', 4, 'b', NULL), "
        "array(named_struct('a', 4, 'b', 'stored')), map('k', named_struct('a', 4, 'b', 40L)))"
    )

    create("changed", "id INT")
    sql("INSERT INTO h.db.changed VALUES (1)")
    add("changed", [("d", "int", 10)])
    sql("INSERT INTO h.db.changed VALUES (2, 20)")
    load("changed").updateSchema().updateColumnDefault("d", literal(11, "int")).commit()
    load("changed").updateSchema().renameColumn("d", "renamed").commit()

    create("required", "id INT")
    sql("INSERT INTO h.db.required VALUES (1)")
    load("required").updateSchema().addRequiredColumn("r", type_of("int"), None, literal(5, "int")).commit()
    sql("INSERT INTO h.db.required VALUES (2, 6)")

    create("deleted", "id INT, k INT")
    sql("INSERT INTO h.db.deleted SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 1), (2, 2), (3, 3)")
    add("deleted", [("d", "int", 10)])
    sql("INSERT INTO h.db.deleted SELECT /*+ COALESCE(1) */ * FROM VALUES (4, 4, 10), (5, 5, 50)")
    sql("DELETE FROM h.db.deleted WHERE d = 10 AND k IN (2, 4)")

    create("partitioned", "id INT")
    sql("INSERT INTO h.db.partitioned VALUES (1)")
    add("partitioned", [("p", "string", "old")])
    sql("ALTER TABLE h.db.partitioned ADD PARTITION FIELD p")
    sql("INSERT INTO h.db.partitioned SELECT /*+ COALESCE(1) */ * FROM VALUES (2, 'new'), (3, 'old'), (4, NULL)")

    queries = {
        # `to_json` cuts timestamps to milliseconds and floats lose digits: the exact values are the strings.
        "types": [
            "SELECT * FROM t ORDER BY id",
            "SELECT id, " + ", ".join(f"CAST({c} AS STRING) AS {c}" for c in EXACT) + " FROM t ORDER BY id",
        ]
        + [f"SELECT id FROM t WHERE {c} IS NULL ORDER BY id" for c, *_ in TYPES]
        + [
            "SELECT id FROM t WHERE c_int = 34 ORDER BY id",
            "SELECT id FROM t WHERE c_int <> 34 ORDER BY id",
            "SELECT id FROM t WHERE c_int < 34 ORDER BY id",
            "SELECT id FROM t WHERE c_int IN (1, 34) ORDER BY id",
            "SELECT id FROM t WHERE NOT (c_int <=> 34) ORDER BY id",
            "SELECT id FROM t WHERE c_string LIKE 'ice%' ORDER BY id",
            "SELECT id FROM t WHERE c_date > DATE'2024-01-01' ORDER BY id",
            "SELECT id FROM t WHERE c_decimal = 14.20 ORDER BY id",
            "SELECT count(*) AS n, count(c_int) AS c, min(c_int) AS lo, max(c_int) AS hi, sum(c_int) AS s FROM t",
            "SELECT min(c_date) AS lo, max(c_date) AS hi, min(c_long) AS a, max(c_long) AS b FROM t",
            "SELECT c_int, count(*) AS n FROM t GROUP BY c_int ORDER BY c_int",
        ],
        "nested": [
            "SELECT * FROM t ORDER BY id",
            "SELECT id, s.b AS b FROM t ORDER BY id",
            "SELECT id FROM t WHERE s.b = 7 ORDER BY id",
            "SELECT id FROM t WHERE s.b IS NULL ORDER BY id",
        ],
        "changed": [
            "SELECT * FROM t ORDER BY id",
            "SELECT id FROM t WHERE renamed = 10",
            "SELECT id FROM t WHERE renamed = 11",
        ],
        "required": [
            "SELECT * FROM t ORDER BY id",
            "SELECT id FROM t WHERE r IS NULL",
            "SELECT count(r) AS c, min(r) AS lo, max(r) AS hi FROM t",
        ],
        "deleted": ["SELECT * FROM t ORDER BY id", "SELECT count(*) AS n, count(d) AS c FROM t"],
        "partitioned": [
            "SELECT * FROM t ORDER BY id",
            "SELECT id FROM t WHERE p = 'old' ORDER BY id",
            "SELECT id FROM t WHERE p IS NULL ORDER BY id",
            "SELECT p, count(*) AS n FROM t GROUP BY p ORDER BY p",
        ],
    }

    def answer(query):
        try:
            frame = sql(query)
            rows = frame.selectExpr("to_json(struct(*), map('ignoreNullFields', 'false')) AS j").collect()
            return {"rows": [json.loads(r.j) for r in rows]}
        except Exception as e:  # recorded, not hidden: the fixture holds Spark's refusal
            return {"error": type(e).__name__, "message": str(e).splitlines()[0][:400]}

    expected = {"spark": spark.version, "iceberg": "1.12.0", "tables": {}}
    for name, statements in queries.items():
        answers = {}
        for vectorized in ("true", "false"):
            spark.conf.set("spark.sql.iceberg.vectorization.enabled", vectorized)
            sql(f"SELECT * FROM h.db.{name}").createOrReplaceTempView("t")
            for q in statements:
                answers.setdefault(q, {})["vectorized" if vectorized == "true" else "row"] = answer(q)
        with open(os.path.join(wh, "db", name, "metadata", "version-hint.text")) as hint:
            version = int(hint.read())
        expected["tables"][name] = {
            "metadata": f"file:{wh}/db/{name}/metadata/v{version}.metadata.json",
            "schema": json.loads(spark.table(f"h.db.{name}").schema.json()),
            # One answer when both readers agree.
            "queries": {q: a["row"] if a["row"] == a["vectorized"] else a for q, a in answers.items()},
        }

    # What an INSERT that leaves the column out stores (the write default), last: it changes the table.
    create("omitted", "id INT")
    add("omitted", [("d", "int", 10)])
    load("omitted").updateSchema().updateColumnDefault("d", literal(11, "int")).commit()
    try:
        sql("INSERT INTO h.db.omitted (id) VALUES (1)")
        omitted = answer("SELECT * FROM h.db.omitted")
    except Exception as e:
        omitted = {"error": type(e).__name__, "message": str(e).splitlines()[0][:400]}
    expected["insert_without_the_column"] = omitted

    with open(os.path.join(wh, "EXPECTED.json"), "w") as out:
        json.dump(expected, out, indent=1, sort_keys=True)
        out.write("\n")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
