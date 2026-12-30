# SPDX-License-Identifier: Apache-2.0
"""Iceberg tables whose data and delete files are Avro and ORC, written and read back by Spark (PR I8).

Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, a Hadoop catalog with the warehouse at ``/wh``.
Run from the repository root:

    OUT=$(mktemp -d); PASSWD=$(mktemp)
    echo "spark:x:$(id -u):0::/tmp:/bin/sh" > "$PASSWD"  # Hadoop refuses a uid without a passwd entry
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$PASSWD:/etc/passwd:ro" -v "$OUT:/wh" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_file_format_goldens.py /wh

then delete the ``*.crc`` files and replace ``tests/fixtures/iceberg-1.12.0/file-formats/wh/`` with ``$OUT``.

Tables, each once as ``avro_<name>`` and once as ``orc_<name>`` (``write.format.default``):

- ``types``: every primitive type Spark SQL writes, with nulls, NaN, -0.0 and dates before 1970; two appends.
- ``uuid_fixed``: ``uuid`` and ``fixed[4]`` columns, which only the Java API can declare.
- ``nested``: struct, list, maps with string and other keys, a list of structs; NULL and empty at each level.
- ``partitioned``: identity, bucket and day transforms.
- ``evolved``: add, rename, promote, drop, drop and add again under the same name; nested fields too.
- ``pos_deletes``: format version 2, merge-on-read, so the position delete files have the table's format.
- ``dvs``: format version 3, deletion vectors.
- ``blocks``: 6,000 rows in small Avro blocks / ORC stripes with deletes on both sides of the boundaries.
- ``codecs``: one file for each compression codec the format accepts.
- ``defaults``: format version 3, columns added with an ``initial-default``.

and ``mixed`` (one table with Parquet, Avro and ORC files across a schema change) and ``mixed_deletes`` (the same,
with position delete files in each format). ``EXPECTED.json`` records for each what Spark reads back (``text``: every
column as Spark's own ``CAST(c AS STRING)``, ``lower(hex(c))`` for binary), the current metadata file, the snapshots,
and the format of every data and delete file. A step Spark refuses is recorded under ``refused`` with its error, never
left out silently.
"""

import json
import os
import sys

from gen_iceberg_fixtures import WAREHOUSE, spark_session, table_expected, typed
from iceberg_golden_common import error_record

MOR = "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'"

ROW_1 = (
    "1, true, 10, 5000000000, CAST(1.5 AS FLOAT), 2.5D, CAST(12.34 AS DECIMAL(9,2)), "
    "CAST(1234567890.123456 AS DECIMAL(18,6)), CAST('12345678901234567890.0123456789' AS DECIMAL(38,10)), "
    "DATE'2024-01-02', TIMESTAMP'2024-01-02 03:04:05.123456', TIMESTAMP_NTZ'2024-01-02 03:04:05.654321', "
    "'one', X'01'"
)
ROW_2 = (
    "3, false, -2147483648, -9223372036854775808, CAST('NaN' AS FLOAT), CAST('-0.0' AS DOUBLE), "
    "CAST(-0.01 AS DECIMAL(9,2)), CAST(-0.000001 AS DECIMAL(18,6)), CAST('-0.0000000001' AS DECIMAL(38,10)), "
    "DATE'1969-12-31', TIMESTAMP'1969-12-31 23:59:59.999999', TIMESTAMP_NTZ'1900-01-01 00:00:00.000001', "
    "'three, \"quoted\"', X''"
)
ROW_3 = (
    "4, true, 2147483647, 9223372036854775807, CAST('-Infinity' AS FLOAT), CAST('Infinity' AS DOUBLE), "
    "CAST(9999999.99 AS DECIMAL(9,2)), CAST(999999999999.999999 AS DECIMAL(18,6)), "
    "CAST('9999999999999999999999999999.9999999999' AS DECIMAL(38,10)), "
    "DATE'9999-12-31', TIMESTAMP'2100-12-31 00:00:00', TIMESTAMP_NTZ'2100-12-31 23:59:59.999999', "
    "'ünï', X'ff00'"
)


def as_text(spark, name: str) -> list[list]:
    """The rows as Spark's own text, in the order of ``id`` (JSON has no NaN, and Python renders decimals its way)."""
    columns = ", ".join(
        f"lower(hex({c}))" if t == "binary" else f"CAST({c} AS STRING)" for c, t in spark.table(f"o.db.{name}").dtypes
    )
    return [list(r) for r in spark.sql(f"SELECT {columns} FROM o.db.{name} ORDER BY id").collect()]


def main() -> None:
    spark = spark_session()
    spark.conf.set("spark.sql.shuffle.partitions", "1")
    sql = spark.sql
    iceberg = spark.sparkContext._jvm.org.apache.iceberg
    sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    refused: dict[str, dict] = {}
    names: list[str] = []

    def create(name, columns, fmt, version=2, partitioning="", more=""):
        names.append(name)
        sql(
            f"CREATE TABLE o.db.{name} ({columns}) USING iceberg {partitioning} TBLPROPERTIES ("
            f"'format-version'='{version}', 'write.format.default'='{fmt}', {MOR}{more})"
        )

    def insert(name, *rows):
        """One data file for each call (a partitioned table: one for each partition)."""
        values = ", ".join(f"({r})" for r in rows)
        sql(f"INSERT INTO o.db.{name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")

    def attempt(name, step, run):
        try:
            run()
        except Exception as e:  # the refusal is the golden
            refused.setdefault(name, {})[step] = error_record(e)

    def set_format(name, fmt):
        sql(f"ALTER TABLE o.db.{name} SET TBLPROPERTIES ('write.format.default'='{fmt}')")

    def load(name):
        return iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f"o.db.{name}")

    def type_of(text):
        return iceberg.types.Types.fromPrimitiveString(text)

    for fmt in ("avro", "orc"):
        create(
            f"{fmt}_types",
            "id BIGINT, b BOOLEAN, i INT, l BIGINT, f FLOAT, d DOUBLE, dec9 DECIMAL(9,2), dec18 DECIMAL(18,6), "
            "dec38 DECIMAL(38,10), dt DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, s STRING, bin BINARY",
            fmt,
        )
        insert(f"{fmt}_types", ROW_1, "2" + ", NULL" * 13, ROW_2)
        insert(f"{fmt}_types", ROW_3)

        name = f"{fmt}_uuid_fixed"
        create(name, "id BIGINT", fmt)
        load(name).updateSchema().addColumn("u", type_of("uuid")).addColumn("fx", type_of("fixed[4]")).commit()
        sql(f"REFRESH TABLE o.db.{name}")
        attempt(
            name,
            "insert",
            lambda name=name: insert(name, "1, 'f79c3e09-677c-4bbd-a479-3f349cb785e7', X'0001feff'", "2, NULL, NULL"),
        )

        name = f"{fmt}_nested"
        create(
            name,
            "id BIGINT, st STRUCT<a: INT, b: STRING, in: STRUCT<x: DOUBLE, y: DATE>>, arr ARRAY<INT>, "
            "m MAP<STRING, INT>, mi MAP<INT, STRING>, ls ARRAY<STRUCT<k: BIGINT, v: ARRAY<STRING>>>, "
            "ms MAP<STRING, STRUCT<p: INT, q: DECIMAL(10,2)>>",
            fmt,
        )
        insert(
            name,
            "1, named_struct('a', 1, 'b', 'x', 'in', named_struct('x', 1.5D, 'y', DATE'2024-05-06')), "
            "array(1, NULL, 3), map('k', 1, 'n', NULL), map(7, 'seven', -1, NULL), "
            "array(named_struct('k', 5L, 'v', array('p', NULL)), NULL, named_struct('k', NULL, 'v', NULL)), "
            "map('one', named_struct('p', 1, 'q', CAST(1.25 AS DECIMAL(10,2))), 'none', NULL)",
            "2, NULL, array(), map(), map(), array(), map()",
            "3, named_struct('a', NULL, 'b', 'z', 'in', NULL), NULL, NULL, NULL, NULL, NULL",
        )

        name = f"{fmt}_partitioned"
        create(
            name,
            "id BIGINT, region STRING, ts TIMESTAMP, v INT",
            fmt,
            partitioning="PARTITIONED BY (region, bucket(4, id), days(ts))",
        )
        insert(
            name,
            "1, 'eu', TIMESTAMP'2024-03-01 10:00:00', 1",
            "2, 'eu', TIMESTAMP'2024-03-02 10:00:00', 2",
            "3, 'us', TIMESTAMP'2024-03-01 11:00:00', 3",
            "4, NULL, TIMESTAMP'2024-03-03 12:00:00', 4",
        )

        name = f"{fmt}_evolved"
        create(
            name,
            "id BIGINT, a INT, gone STRING, f FLOAT, dec DECIMAL(9,2), st STRUCT<x: INT, y: STRING>, "
            "ls ARRAY<STRUCT<k: INT>>",
            fmt,
        )
        insert(
            name,
            "1, 10, 'x', CAST(1.25 AS FLOAT), CAST(1.10 AS DECIMAL(9,2)), named_struct('x', 1, 'y', 'y1'), "
            "array(named_struct('k', 1))",
            "2, NULL, 'y', NULL, NULL, NULL, NULL",
        )
        sql(f"ALTER TABLE o.db.{name} RENAME COLUMN a TO renamed")
        sql(f"ALTER TABLE o.db.{name} ALTER COLUMN renamed TYPE BIGINT")
        sql(f"ALTER TABLE o.db.{name} ALTER COLUMN f TYPE DOUBLE")
        sql(f"ALTER TABLE o.db.{name} ALTER COLUMN dec TYPE DECIMAL(20,2)")
        sql(f"ALTER TABLE o.db.{name} DROP COLUMN gone")
        sql(f"ALTER TABLE o.db.{name} ADD COLUMN gone STRING")  # the same name, a new field id: old rows are NULL
        sql(f"ALTER TABLE o.db.{name} RENAME COLUMN st.x TO x2")
        sql(f"ALTER TABLE o.db.{name} ADD COLUMN st.z INT")
        sql(f"ALTER TABLE o.db.{name} ADD COLUMN ls.element.n STRING")
        sql(f"ALTER TABLE o.db.{name} ALTER COLUMN renamed AFTER dec")
        insert(
            name,
            "3, 0.1D, CAST(123456789012345678.90 AS DECIMAL(20,2)), 9999999999, "
            "named_struct('x2', 3, 'y', 'y3', 'z', 33), array(named_struct('k', 3, 'n', 'n3')), 'g3'",
        )

        name = f"{fmt}_pos_deletes"
        create(name, "id BIGINT, name STRING, v INT", fmt)
        sql(
            f"INSERT INTO o.db.{name} SELECT /*+ COALESCE(1) */ id, concat('n', id), CAST(id AS INT) * 10 "
            "FROM range(1, 21)"
        )
        sql(f"DELETE FROM o.db.{name} WHERE id IN (3, 7, 11)")
        sql(f"UPDATE o.db.{name} SET v = -1 WHERE id % 5 = 0")

        name = f"{fmt}_dvs"
        create(name, "id BIGINT, name STRING", fmt, version=3)
        sql(f"INSERT INTO o.db.{name} SELECT /*+ COALESCE(1) */ id, concat('n', id) FROM range(1, 31)")
        sql(f"DELETE FROM o.db.{name} WHERE id % 4 = 0")
        sql(f"UPDATE o.db.{name} SET name = 'new' WHERE id IN (1, 2)")

        name = f"{fmt}_blocks"
        create(
            name,
            "id BIGINT, s STRING",
            fmt,
            more=", 'write.orc.stripe-size-bytes'='16384', 'write.orc.block-size-bytes'='65536', "
            "'write.orc.compression-codec'='none', 'write.avro.compression-codec'='uncompressed'",
        )
        sql(f"INSERT INTO o.db.{name} SELECT /*+ COALESCE(1) */ id, concat(repeat('v', 20), id) FROM range(0, 6000)")
        sql(f"DELETE FROM o.db.{name} WHERE id % 1000 IN (0, 999) OR id BETWEEN 3100 AND 3300")

        name = f"{fmt}_codecs"
        create(name, "id BIGINT, s STRING", fmt)
        codecs = {
            "avro": ["uncompressed", "gzip", "snappy", "zstd"],
            "orc": ["none", "zlib", "snappy", "lz4", "zstd", "lzo", "brotli"],
        }[fmt]
        for i, codec in enumerate(codecs):

            def write(name=name, i=i, codec=codec, fmt=fmt):
                sql(f"ALTER TABLE o.db.{name} SET TBLPROPERTIES ('write.{fmt}.compression-codec'='{codec}')")
                sql(
                    f"INSERT INTO o.db.{name} SELECT /*+ COALESCE(1) */ id + {i * 100}, repeat('{codec}', 20) "
                    "FROM range(0, 5)"
                )

            attempt(name, codec, write)

        name = f"{fmt}_defaults"
        create(name, "id INT, s STRUCT<a: INT>", fmt, version=3)
        insert(name, "1, named_struct('a', 1)", "2, NULL")

        def add_defaults(name=name):
            update = load(name).updateSchema()
            for parent, column, text, value in [
                (None, "c_int", "int", 34),
                (None, "c_string", "string", "iceberg"),
                (None, "c_dec", "decimal(9,2)", "14.20"),
                ("s", "b", "long", 7),
            ]:
                literal = iceberg.expressions.Expressions.lit(value).to(type_of(text))
                args = (column, type_of(text), None, literal)
                update = update.addColumn(*args) if parent is None else update.addColumn(parent, *args)
            update.commit()
            sql(f"REFRESH TABLE o.db.{name}")

        attempt(name, "add defaults", add_defaults)
        attempt(
            name,
            "insert",
            lambda name=name: insert(
                name, "3, named_struct('a', 3, 'b', 33L), 1, 'stored', CAST(1.23 AS DECIMAL(9,2))"
            ),
        )

    for name in ("mixed", "mixed_deletes"):
        create(name, "id BIGINT, a INT, s STRING", "parquet")
        insert(name, "1, 10, 'p1'", "2, NULL, 'p2'", "3, 30, NULL")
        set_format(name, "avro")
        insert(name, "4, 40, 'a1'", "5, NULL, 'a2'", "6, 60, NULL")
        sql(f"ALTER TABLE o.db.{name} RENAME COLUMN a TO b")
        sql(f"ALTER TABLE o.db.{name} ALTER COLUMN b TYPE BIGINT")
        sql(f"ALTER TABLE o.db.{name} ADD COLUMN extra DOUBLE")
        set_format(name, "orc")
        insert(name, "7, 70, 'o1', 0.5D", "8, NULL, 'o2', NULL", "9, 9999999999, NULL, 1.5D")
        if name == "mixed_deletes":
            for fmt, gone in (("orc", 1), ("avro", 5), ("parquet", 9)):
                sql(f"ALTER TABLE o.db.{name} SET TBLPROPERTIES ('write.delete.format.default'='{fmt}')")
                sql(f"DELETE FROM o.db.{name} WHERE id = {gone}")

    out = {}
    for name in names:
        out[name] = table_expected(spark, name, with_rows=False)
        del out[name]["rows"]
        out[name]["data_files"] = [
            r.asDict()
            for r in sql(
                f"SELECT file_format, record_count FROM o.db.{name}.files WHERE content = 0 ORDER BY file_path"
            ).collect()
        ]
        if name.endswith("_blocks"):  # 6,000 rows are compared by the ids that are gone, not one by one
            ids = {r["id"] for r in sql(f"SELECT id FROM o.db.{name}").collect()}
            out[name]["count"] = len(ids)
            out[name]["deleted"] = sorted(set(range(6000)) - ids)
        else:
            attempt(name, "read", lambda name=name: out[name].update(text=as_text(spark, name)))
        if name in refused:
            out[name]["refused"] = refused[name]
    out["_oracle"] = {"spark": spark.version, "iceberg": "1.12.0"}
    with open(os.path.join(WAREHOUSE, "EXPECTED.json"), "w") as f:
        json.dump(out, f, indent=1, sort_keys=True, default=typed)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    if sys.argv[1:] != [WAREHOUSE]:
        sys.exit(f"usage: gen_iceberg_file_format_goldens.py {WAREHOUSE}  (mount the output directory at {WAREHOUSE})")
    main()
