# SPDX-License-Identifier: Apache-2.0
"""IF-2 step 0 (design 0.4-hms-glue.md section 8): what Spark + Iceberg leave in a Hive metastore.

Spark 4.1.4 with iceberg-spark-runtime-4.1_2.13:1.12.0 creates, appends to, overwrites and alters
Iceberg tables in the metastore at argv[1] (thrift://host:port), warehouse argv[2]; the metastore's
view of each table after each step (parameters, table type, storage descriptor) goes to
argv[3]/<step>.json and each refusal's text to argv[3]/<step>.txt. See
tests/fixtures/iceberg-hms/spark-4.1/README.md for the metastore and the normalisation.

Run: spark-submit --jars iceberg-spark-runtime-4.1_2.13-1.12.0.jar gen_iceberg_hms_fixtures.py \
    thrift://127.0.0.1:19083 file:///tmp/wh out
"""

import json
import os
import sys

from pyspark.sql import SparkSession

uri = sys.argv[1]
wh = sys.argv[2]
out = sys.argv[3]
os.makedirs(out, exist_ok=True)
spark = (
    SparkSession.builder.appName("if2-oracle")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.h.type", "hive")
    .config("spark.sql.catalog.h.uri", uri)
    .config("spark.sql.catalog.h.warehouse", wh)
    .getOrCreate()
)
jvm = spark._jvm
conf = jvm.org.apache.hadoop.hive.conf.HiveConf()
conf.set("hive.metastore.uris", uri)
client = jvm.org.apache.hadoop.hive.metastore.HiveMetaStoreClient(conf)


def dump(step, db, name):
    t = client.getTable(db, name)
    sd = t.getSd()
    cols = [[c.getName(), c.getType(), c.getComment()] for c in sd.getCols()]
    params = {k: v for k, v in dict(t.getParameters()).items()}
    serde = sd.getSerdeInfo()
    rec = {
        "tableType": t.getTableType(),
        "owner": t.getOwner(),
        "parameters": params,
        "sd": {
            "location": sd.getLocation(),
            "inputFormat": sd.getInputFormat(),
            "outputFormat": sd.getOutputFormat(),
            "cols": cols,
            "serdeLib": serde.getSerializationLib() if serde else None,
            "serdeParams": dict(serde.getParameters()) if serde and serde.getParameters() else {},
            "compressed": sd.isCompressed(),
            "numBuckets": sd.getNumBuckets(),
        },
        "partitionKeys": [[c.getName(), c.getType()] for c in t.getPartitionKeys()],
    }
    with open(f"{out}/{step}.json", "w") as f:
        json.dump(rec, f, indent=1, sort_keys=True)
    print(step, json.dumps(rec["parameters"], sort_keys=True))


def err(step, fn):
    try:
        fn()
        msg = "no error"
    except Exception as e:
        msg = f"{type(e).__name__}: {e}"
    with open(f"{out}/{step}.txt", "w") as f:
        f.write(msg)
    print(step, msg[:400])


spark.sql("CREATE NAMESPACE IF NOT EXISTS h.db1")
d = client.getDatabase("db1")
with open(f"{out}/00-namespace.json", "w") as f:
    json.dump(
        {
            "name": d.getName(),
            "locationUri": d.getLocationUri(),
            "parameters": dict(d.getParameters() or {}),
            "owner": d.getOwnerName(),
        },
        f,
        indent=1,
        sort_keys=True,
    )
spark.sql("""CREATE TABLE h.db1.t (id BIGINT COMMENT 'the key', name STRING, ts TIMESTAMP, ntz TIMESTAMP_NTZ,
  d DECIMAL(10,2), dt DATE, b BINARY, f FLOAT, db DOUBLE, i INT, bo BOOLEAN,
  s STRUCT<a: INT, b: STRING>, a ARRAY<STRING>, m MAP<STRING, BIGINT>) USING iceberg PARTITIONED BY (days(ts))""")
dump("01-create", "db1", "t")
spark.sql("INSERT INTO h.db1.t (id, name) VALUES (1, 'a'), (2, 'b')")
dump("02-append", "db1", "t")
spark.sql("INSERT OVERWRITE h.db1.t SELECT 3, 'c'" + ", null" * 12)
dump("03-overwrite", "db1", "t")
spark.sql("ALTER TABLE h.db1.t SET TBLPROPERTIES ('k1'='v1')")
dump("04-setprop", "db1", "t")
spark.sql("CREATE TABLE h.db1.u (id INT) USING iceberg TBLPROPERTIES ('engine.hive.lock-enabled'='false')")
dump("05-create-nolock", "db1", "u")
spark.sql("INSERT INTO h.db1.u VALUES (1)")
dump("06-append-nolock", "db1", "u")
spark.sql("CREATE TABLE h.db1.ctas USING iceberg AS SELECT 1 AS x, 'y' AS y")
dump("07-ctas", "db1", "ctas")
err("08-create-exists", lambda: spark.sql("CREATE TABLE h.db1.t (id INT) USING iceberg"))
err("09-drop-missing", lambda: spark.sql("DROP TABLE h.db1.nope"))
err("10-create-ns-exists", lambda: spark.sql("CREATE NAMESPACE h.db1"))
err("11-drop-ns-nonempty", lambda: spark.sql("DROP NAMESPACE h.db1"))
# Conflict: a stale base. Load the table via the Java API, commit through Spark, then commit the stale op.
cat = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergCatalog(spark._jsparkSession, "h")
ti = jvm.org.apache.iceberg.catalog.TableIdentifier.parse("db1.u")
stale = cat.loadTable(ti)
upd = stale.updateProperties().set("stale", "1")
spark.sql("INSERT INTO h.db1.u VALUES (2)")
stale2 = cat.loadTable(ti)
t2 = stale2.updateProperties().set("winner", "1")
t2.commit()
err("12-conflict-props", lambda: upd.commit())
dump("12b-after-conflict", "db1", "u")
# metadata files kept on disk
loc = client.getTable("db1", "t").getSd().getLocation()
err("13-drop", lambda: spark.sql("DROP TABLE h.db1.u"))
err("14-drop-purge", lambda: spark.sql("DROP TABLE h.db1.ctas PURGE"))
err("15-drop-ns-cascade", lambda: spark.sql("DROP NAMESPACE h.db1 CASCADE"))
with open(f"{out}/99-files.txt", "w") as f:
    for root, _, files in os.walk(wh.removeprefix("file:")):
        for n in files:
            f.write(os.path.join(root, n) + "\n")
spark.stop()
