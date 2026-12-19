# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.sentences("a"), F.col("b"))
df = df.select(F.regr_r2("a"), F.col("b"))
df = df.select(F.array_compact("a"), F.col("b"))
df = spark.sql("SELECT from_utc_timestamp(a) FROM t17")
df = spark.sql("SELECT legacy_fn_32(a) FROM t17")
