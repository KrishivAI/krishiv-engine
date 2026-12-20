# SPDX-License-Identifier: Apache-2.0
"""Spark-written ORC fixtures and what Spark reads from them (F7).

Run with Spark 4.2.0's spark-submit::

    spark-submit --driver-java-options -Duser.timezone=America/Los_Angeles gen_orc_spark.py OUT

ORC Java records the JVM default zone as each stripe's writer time zone,
so the option gives the files a writer zone other than UTC. Writes
``OUT/<codec>.orc`` (one file per codec Spark writes, same rows, session
time zone America/Los_Angeles), probe files and
``OUT/spark.json``: the schema Spark reads, every column's values as
Spark reads them under session time zone UTC (timestamps as epoch
microseconds), and the outcome of each probe (value or error condition).
"""

import glob
import json
import os
import shutil
import sys

from pyspark.sql import SparkSession

out = sys.argv[1]
tmp = os.path.join(out, "_tmp")
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.session.timeZone", "America/Los_Angeles")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")

ROWS = 64
df = spark.sql(f"""
SELECT id,
  CAST(id % 100 AS TINYINT) b, CAST(id AS SMALLINT) s, CAST(id AS INT) i,
  CAST(id * 1.5 AS DOUBLE) d, CAST(id * 1.25 AS FLOAT) f,
  CAST(id / 7 AS DECIMAL(10,3)) dec_s, CAST(id * 1000000000000 AS DECIMAL(38,2)) dec_l,
  CONCAT('v', id) str, CAST(CONCAT('c', id) AS CHAR(5)) ch, CAST(CONCAT('w', id) AS VARCHAR(4)) vc,
  CAST(CONCAT('x', id) AS BINARY) bin, id % 2 = 0 bo,
  DATE '2024-03-10' + CAST(id AS INT) dt,
  TIMESTAMP '2024-03-10 01:30:00.123456' + make_interval(0,0,0,0,CAST(id AS INT),0,0) ts,
  TIMESTAMP_NTZ '2024-03-10 01:30:00.123456' + make_interval(0,0,0,0,CAST(id AS INT),0,0) ts_ntz,
  ARRAY(id, id + 1) arr, MAP(CONCAT('k', id), id) m, NAMED_STRUCT('a', id, 'b', CONCAT('s', id)) st,
  IF(id % 3 = 0, NULL, id) nul
FROM range(0, {ROWS})""")
COLS = df.columns


def write_one(frame, name, **opts):
    """Writes `frame` as one ORC file `OUT/<name>.orc`."""
    shutil.rmtree(tmp, ignore_errors=True)
    w = frame.coalesce(1).write.mode("overwrite")
    for k, v in opts.items():
        w = w.option(k, v)
    w.orc(tmp)
    (part,) = glob.glob(os.path.join(tmp, "part-*.orc"))
    shutil.copyfile(part, os.path.join(out, name + ".orc"))
    shutil.rmtree(tmp)


def condition(e):
    get = getattr(e, "getCondition", None)
    if get and get():
        return get()
    java = getattr(e, "java_exception", None)
    while java is not None and java.getCause() is not None:
        java = java.getCause()
    return (java.toString() if java is not None else str(e)).splitlines()[0][:300]


CODECS = ["none", "zlib", "snappy", "lzo", "lz4", "zstd"]
for codec in CODECS:
    write_one(df, codec, compression=codec)

# Probe (d): an unknown writer time zone. The `none` file's stripe footers
# hold the zone name uncompressed; a same-length rename keeps every length.
with open(os.path.join(out, "none.orc"), "rb") as fh:
    raw = fh.read()
if b"America/Los_Angeles" not in raw:
    sys.exit("run with --driver-java-options -Duser.timezone=America/Los_Angeles")
with open(os.path.join(out, "bad_writer_tz.orc"), "wb") as fh:
    fh.write(raw.replace(b"America/Los_Angeles", b"America/Nowhere_Zzz"))
# Probe (f): a zero-byte file and a truncated file.
with open(os.path.join(out, "empty.orc"), "wb"):
    pass
with open(os.path.join(out, "truncated.orc"), "wb") as fh:
    fh.write(raw[: len(raw) // 2])

spark.conf.set("spark.sql.session.timeZone", "UTC")


def values(path):
    """Every column as Spark reads it, rendered as text (None = null)."""
    r = spark.read.orc(path)
    exprs = []
    for f in r.schema.fields:
        t = f.dataType.typeName()
        if t in ("timestamp", "timestamp_ntz"):
            exprs.append(f"CAST(unix_micros(CAST({f.name} AS TIMESTAMP)) AS STRING) {f.name}")
        elif t == "binary":
            exprs.append(f"hex({f.name}) {f.name}")
        elif t in ("array", "map", "struct"):
            exprs.append(f"to_json({f.name}) {f.name}")
        else:
            exprs.append(f"CAST({f.name} AS STRING) {f.name}")
    rows = r.orderBy("id").selectExpr(*exprs).collect()
    return r.schema.simpleString(), {c: [row[c] for row in rows] for c in r.columns}


schema, cols = values(os.path.join(out, "zstd.orc"))
result = {"spark": spark.version, "rows": ROWS, "schema": schema, "columns": cols, "codecs": {}, "probes": {}}
for codec in CODECS:
    result["codecs"][codec] = values(os.path.join(out, codec + ".orc"))[1] == cols

# (a) + (b): the same file under another session zone: TIMESTAMP keeps the
# instant, TIMESTAMP_NTZ keeps the wall clock.
spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
row = (
    spark.read.orc(os.path.join(out, "zstd.orc"))
    .where("id = 1")
    .selectExpr("CAST(ts AS STRING) ts", "CAST(ts_ntz AS STRING) ts_ntz", "unix_micros(ts) ts_micros")
    .first()
)
result["probes"]["kolkata_session"] = row.asDict()
spark.conf.set("spark.sql.session.timeZone", "UTC")

for name in ["bad_writer_tz", "empty", "truncated"]:
    try:
        r = spark.read.orc(os.path.join(out, name + ".orc"))
        result["probes"][name] = {
            "schema": r.schema.simpleString(),
            "rows": [list(x) for x in r.where("id < 2").selectExpr("id", "CAST(unix_micros(ts) AS STRING)").collect()]
            if "ts" in r.columns
            else r.count(),
        }
    except Exception as e:
        result["probes"][name] = {"error": condition(e)}

# (f): a zero-byte file next to a good one.
mixed = os.path.join(out, "_mixed")
os.makedirs(mixed, exist_ok=True)
shutil.copyfile(os.path.join(out, "zstd.orc"), os.path.join(mixed, "a.orc"))
with open(os.path.join(mixed, "b.orc"), "wb"):
    pass
try:
    result["probes"]["empty_next_to_good"] = spark.read.orc(mixed).count()
except Exception as e:
    result["probes"]["empty_next_to_good"] = {"error": condition(e)}
shutil.rmtree(mixed)

# (c): a narrower decimal than the file's, given as the read schema.
try:
    r = spark.read.schema("id BIGINT, dec_s DECIMAL(4,1)").orc(os.path.join(out, "zstd.orc"))
    result["probes"]["decimal_narrowing"] = [
        [x[0], x[1]] for x in r.orderBy("id").selectExpr("id", "CAST(dec_s AS STRING)").collect()
    ]
except Exception as e:
    result["probes"]["decimal_narrowing"] = {"error": condition(e)}

# (g): TIME(p) (Spark 4.1+, behind spark.sql.timeType.enabled): a LONG of
# nanoseconds since midnight tagged `spark.sql.catalyst.type` = time(p).
spark.conf.set("spark.sql.timeType.enabled", "true")
times = spark.sql("""
SELECT id, CAST(t AS TIME(6)) t6, CAST(t AS TIME(3)) t3, CAST(t AS TIME(0)) t0
FROM VALUES (0, TIME'00:00:00'), (1, TIME'12:34:56.123456'), (2, TIME'23:59:59.999999'),
  (3, CAST(NULL AS TIME(6))) AS v(id, t)""")
write_one(times, "time")
r = spark.read.orc(os.path.join(out, "time.orc"))
result["probes"]["time"] = {
    "schema": r.schema.simpleString(),
    "rows": [
        list(x)
        for x in r.orderBy("id")
        .selectExpr("id", "CAST(t6 AS STRING)", "CAST(t3 AS STRING)", "CAST(t0 AS STRING)")
        .collect()
    ],
}
spark.conf.unset("spark.sql.timeType.enabled")

# (h) + (i): files Spark does not write, made by gen_orc_pyorc.py (run it
# into OUT first): sub-microsecond timestamps (floored to microseconds) and
# a decimal(5,2) column holding a seven-digit value.
r = spark.read.orc(os.path.join(out, "subus_ts.orc"))
result["probes"]["subus_ts"] = [list(x) for x in r.orderBy("id").selectExpr("id", "unix_micros(ts)").collect()]
try:
    r = spark.read.orc(os.path.join(out, "decimal_overflow.orc"))
    result["probes"]["decimal_overflow"] = [
        list(x) for x in r.orderBy("id").selectExpr("id", "CAST(d AS STRING)").collect()
    ]
except Exception as e:
    params = getattr(e, "getMessageParameters", None)
    result["probes"]["decimal_overflow"] = {
        "error": condition(e),
        "parameters": params() if params else None,
    }

with open(os.path.join(out, "spark.json"), "w") as fh:
    json.dump(result, fh, indent=1, sort_keys=True)
    fh.write("\n")
print("schema", schema)
print("codecs", result["codecs"])
print(json.dumps(result["probes"], indent=1)[:3000])
spark.stop()
