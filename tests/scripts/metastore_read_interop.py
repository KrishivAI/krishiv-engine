# SPDX-License-Identifier: Apache-2.0
"""Tables Spark leaves in a Hive metastore and in Glue, for Krishiv to read (`metastore_interop.sh`).

`interop.r` (Iceberg), `interop.p` (a Parquet data source table) and `interop.s` (Hive's `STORED AS PARQUET`) in the
metastore, `interop.r` (Iceberg) in Glue. Spark's own rows are checked here against the list that the tests
`a_real_metastore_gives_sparks_rows_past_a_dead_uri` and `a_glue_emulator_gives_sparks_rows` hold Krishiv to.

Run: metastore_read_interop.py thrift://HOST:PORT http://GLUE file:///WAREHOUSE
"""

import sys

from pyspark.sql import SparkSession

uri, glue, wh = sys.argv[1:4]
spark = (
    SparkSession.builder.appName("read-interop")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.warehouse.dir", wh)
    .config("spark.hadoop.hive.metastore.uris", uri)
    .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.h.type", "hive")
    .config("spark.sql.catalog.h.uri", uri)
    .config("spark.sql.catalog.h.warehouse", wh)
    .config("spark.sql.catalog.g", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.g.type", "glue")
    .config("spark.sql.catalog.g.glue.endpoint", glue)
    .config("spark.sql.catalog.g.client.region", "eu-west-1")
    .config("spark.sql.catalog.g.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.sql.catalog.g.warehouse", f"{wh}/glue")
    .enableHiveSupport()
    .getOrCreate()
)
EXPECTED = [(1, "a"), (2, "b"), (3, "Zoë")]
spark.sql("CREATE NAMESPACE IF NOT EXISTS h.interop")
spark.sql("CREATE NAMESPACE IF NOT EXISTS g.interop")
for table, form in [
    ("h.interop.r", "USING iceberg"),
    ("g.interop.r", "USING iceberg"),
    ("spark_catalog.interop.p", "USING parquet"),
    ("spark_catalog.interop.s", "STORED AS PARQUET"),
]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(f"CREATE TABLE {table} (id BIGINT, name STRING) {form}")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"INSERT INTO {table} VALUES (3, 'Zoë')")
    got = [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {table} ORDER BY id").collect()]
    assert got == EXPECTED, (table, got)
    print("OK", table)
spark.stop()
