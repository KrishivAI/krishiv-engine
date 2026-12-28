# SPDX-License-Identifier: Apache-2.0
"""What Spark stores for ``spark.sql.parquet.outputTimestampType=INT96``: the
raw 12 bytes, the file schema, the footer keys and the errors.

Run in the Spark container, once per version::

    docker run --rm -u root -v "$PWD:/repo" apache/spark:4.2.0 \
        /opt/spark/bin/spark-submit /repo/tests/scripts/gen_parquet_int96_write.py \
        /repo/tests/fixtures/spark-4.2.0/parquet-int96-write.json
"""

import atexit
import glob
import json
import shutil
import sys
import tempfile

from pyspark.sql import SparkSession

P = "spark.sql.parquet."
ZONES = ["UTC", "Asia/Kolkata", "America/Los_Angeles"]
MODES = ["CORRECTED", "LEGACY", "EXCEPTION"]
INSTANTS = [
    "2024-02-29T12:34:56.123456Z",
    "1970-01-01T00:00:00Z",
    "1969-12-31T23:59:59.999999Z",
    "1900-01-01T00:00:00Z",
    "1899-12-31T23:59:59.999999Z",
    "1582-10-15T00:00:00Z",
    "1582-10-14T00:00:00Z",
    "1000-01-01T01:02:03.000004Z",
    "0001-01-01T00:00:00Z",
    "9999-12-31T23:59:59.999999Z",
]
NESTED = (
    "select 1 id, array(timestamp'2024-01-01 00:00:00.000001', null) a, "
    "named_struct('x', timestamp'1900-01-01 00:00:00', "
    "'n', timestamp_ntz'2024-01-01 00:00:00') st, "
    "map('k', timestamp'1970-01-01 00:00:00') m"
)
# A new folder of this run, removed when it ends.
OUT = tempfile.mkdtemp(prefix="int96-")
atexit.register(shutil.rmtree, OUT, ignore_errors=True)

spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
jvm = spark._jvm
hadoop = spark._jsc.hadoopConfiguration()


def write(query, zone, mode):
    """Writes `query` as one INT96 file and returns its Hadoop path."""
    shutil.rmtree(OUT, ignore_errors=True)
    spark.conf.set("spark.sql.session.timeZone", zone)
    spark.conf.set(P + "outputTimestampType", "INT96")
    spark.conf.set(P + "int96RebaseModeInWrite", mode)
    spark.sql(query).coalesce(1).write.parquet(OUT)
    return jvm.org.apache.hadoop.fs.Path(glob.glob(OUT + "/*.parquet")[0])


def footer(path):
    """The file's Parquet schema and its footer keys (values only where stable)."""
    source = jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(path, hadoop)
    reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(source)
    meta = reader.getFooter().getFileMetaData()
    keys = dict(meta.getKeyValueMetaData())
    keys.pop("org.apache.spark.sql.parquet.row.metadata", None)
    out = {"schema": meta.getSchema().toString().strip(), "keys": keys}
    reader.close()
    return out


def raw(path):
    """The stored 12 bytes of column 0 of the first row, as hex."""
    support = jvm.org.apache.parquet.hadoop.example.GroupReadSupport()
    reader = jvm.org.apache.parquet.hadoop.ParquetReader.builder(support, path).build()
    value = bytes(reader.read().getInt96(0, 0).getBytes()).hex()
    reader.close()
    return value


def causes(error):
    """The Java exception chain, outermost first."""
    java = getattr(error, "java_exception", None) or getattr(error, "_origin", None)
    chain = []
    while java is not None and len(chain) < 8:
        chain.append(f"{java.getClass().getName()}: {java.getMessage()}")
        java = java.getCause()
    return chain or [str(error)]


values = []
for zone in ZONES:
    for mode in MODES:
        for instant in INSTANTS:
            row = {"zone": zone, "mode": mode, "instant": instant}
            query = f"select timestamp'{instant}' ts"
            try:
                path = write(query, zone, mode)
                row["hex"] = raw(path)
            except Exception as error:
                row["error"] = causes(error)[-1]
            row["micros"] = spark.sql(f"select unix_micros(timestamp'{instant}')").first()[0]
            values.append(row)

result = {
    "spark": spark.version,
    "default_output_type": None,
    "values": values,
    "footers": {m: footer(write("select timestamp'2024-01-01' ts", "Asia/Kolkata", m)) for m in MODES},
    "nested": footer(write(NESTED, "UTC", "CORRECTED")),
}
for key in ("outputTimestampType", "int96RebaseModeInWrite"):
    spark.conf.unset(P + key)
result["default_output_type"] = spark.conf.get(P + "outputTimestampType")
result["default_rebase_mode"] = spark.conf.get(P + "int96RebaseModeInWrite")
with open(sys.argv[1], "w", encoding="utf-8") as file:
    json.dump(result, file, indent=1, sort_keys=True)
    file.write("\n")
print("DONE", len(values))
spark.stop()
