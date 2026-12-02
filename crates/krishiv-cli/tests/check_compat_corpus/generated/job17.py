# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT approx_top_k_estimate(a) FROM t17")
df = df.select(F.timestamp_seconds("a"), F.col("b"))
df = df.select(F.array_compact("a"), F.col("b"))
df = spark.sql("SELECT from_utc_timestamp(a) FROM t17")
df = spark.sql("SELECT legacy_fn_32(a) FROM t17")
