# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.approx_top_k("a"), F.col("b"))
df = df.select(F.try_reflect("a"), F.col("b"))
df = spark.sql("SELECT legacy_fn_21(a) FROM t23")
df = df.select(F.legacy_fn_33("a"), F.col("b"))
df = spark.sql("SELECT to_binary(a) FROM t23")
