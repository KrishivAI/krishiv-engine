# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT ntile(a) FROM t15")
df = df.select(F.sentences("a"), F.col("b"))
df = df.select(F.legacy_fn_37("a"), F.col("b"))
df = df.select(F.to_csv("a"), F.col("b"))
df = df.select(F.startswith("a"), F.col("b"))
df = df.select(F.approx_top_k_estimate("a"), F.col("b"))
