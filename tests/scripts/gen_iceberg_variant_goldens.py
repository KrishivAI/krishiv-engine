# SPDX-License-Identifier: Apache-2.0
"""Iceberg v3 VARIANT tables, shredded and not, written and read back by Spark (VS4, P2-T001c).

Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, a Hadoop catalog with the warehouse at ``/wh``.
Run from the repository root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/wh" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_variant_goldens.py /wh

then delete the ``*.crc`` files and replace ``tests/fixtures/iceberg-1.12.0/variant/wh/`` with ``$OUT``.

Iceberg infers the shredding from a file's first 100 rows, so the rows that do not fit it come after them.
Tables: ``shredded`` (``write.parquet.shred-variants``: objects, a type conflict, SQL NULL and variant null),
``mixed`` (an unshredded file, then a shredded one), ``nested`` (a variant inside a struct: Iceberg 1.12
shreds top-level columns only, so it stays unshredded),
``deleted`` (shredded, then a merge-on-read DELETE: a deletion vector). ``EXPECTED.json`` records for each
the rows Spark reads back (``to_json``), the current metadata file, and which data files hold a
``typed_value`` column, so a test knows the shredding happened.
"""

import json
import os
import sys

from pyspark.sql import SparkSession

SHRED = "'write.parquet.shred-variants' = 'true'"


# The rows Iceberg infers the shredding from (its buffer is 100 rows), all of one shape.
UNIFORM = [(i, f'{{"a": {i}, "b": "x{i}", "c": {{"d": {i}.5}}}}') for i in range(1, 101)]
# Written after them, so the residual ``value`` column has to carry what does not fit.
ODD = [
    (101, '{"a": 101, "b": "y", "extra": [1, 2]}'),
    (102, '{"a": "not a number", "b": "z"}'),
    (103, None),
    (104, "null"),
    (105, "[1, 2, 3]"),
    (106, "42"),
    (107, '{"a": 107}'),
]
OBJECTS = UNIFORM + ODD


def shredding(spark, on):
    """The session switch: the table property alone does not shred a Spark write."""
    spark.conf.set("spark.sql.iceberg.shred-variants", str(on).lower())


def insert(spark, table, rows, columns=("id", "parse_json(j) AS v")):
    """Appends ``rows`` as one data file, in their order (one partition)."""
    frame = spark.createDataFrame(rows, "id INT, j STRING").coalesce(1)
    frame.selectExpr(*columns).writeTo(f"h.db.{table}").append()


def main(wh):
    spark = (
        SparkSession.builder.appName("iceberg-variant-goldens")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.h.type", "hadoop")
        .config("spark.sql.catalog.h.warehouse", wh)
        .config("spark.sql.iceberg.shred-variants", "false")
        # Iceberg 1.12's vectorized reader refuses a shredded `typed_value`.
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .getOrCreate()
    )
    sql = spark.sql

    def create(name, columns, shred):
        props = "'format-version' = '3', 'write.delete.mode' = 'merge-on-read'"
        if shred:
            props += f", {SHRED}"
        sql(f"CREATE TABLE h.db.{name} ({columns}) USING iceberg TBLPROPERTIES ({props})")

    shredding(spark, True)
    create("shredded", "id INT, v VARIANT", True)
    insert(spark, "shredded", OBJECTS)

    shredding(spark, False)
    create("mixed", "id INT, v VARIANT", False)
    insert(spark, "mixed", ODD)
    sql(f"ALTER TABLE h.db.mixed SET TBLPROPERTIES ({SHRED})")
    shredding(spark, True)
    insert(spark, "mixed", UNIFORM)

    shredding(spark, True)
    create("nested", "id INT, s STRUCT<v: VARIANT, n: INT>", True)
    insert(spark, "nested", OBJECTS, ("id", "if(id = 103, NULL, named_struct('v', parse_json(j), 'n', id * 10)) AS s"))

    shredding(spark, True)
    create("deleted", "id INT, v VARIANT", True)
    insert(spark, "deleted", OBJECTS)
    sql("DELETE FROM h.db.deleted WHERE id IN (2, 104)")

    expected = {}
    for name, columns in [
        ("shredded", "id, to_json(v)"),
        ("mixed", "id, to_json(v)"),
        ("nested", "id, to_json(s.v), s.n"),
        ("deleted", "id, to_json(v)"),
    ]:
        rows = [list(r) for r in sql(f"SELECT {columns} FROM h.db.{name} ORDER BY id").collect()]
        meta = os.path.join(wh, "db", name, "metadata")
        with open(os.path.join(meta, "version-hint.text")) as hint:
            version = int(hint.read())
        files = [r[0] for r in sql(f"SELECT file_path FROM h.db.{name}.files WHERE content = 0").collect()]
        shredded = sorted(
            os.path.basename(f)
            for f in files
            if "typed_value"
            in spark.sparkContext._jvm.org.apache.parquet.hadoop.ParquetFileReader.open(
                spark.sparkContext._jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
                    spark.sparkContext._jvm.org.apache.hadoop.fs.Path(f), spark.sparkContext._jsc.hadoopConfiguration()
                )
            )
            .getFileMetaData()
            .getSchema()
            .toString()
        )
        expected[name] = {
            "rows": rows,
            "metadata": f"file:{wh}/db/{name}/metadata/v{version}.metadata.json",
            "data_files": len(files),
            "shredded_files": shredded,
        }
    with open(os.path.join(wh, "EXPECTED.json"), "w") as out:
        json.dump(expected, out, indent=1, sort_keys=True)
        out.write("\n")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
