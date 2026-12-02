# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.double("a"), F.col("b"))
df = df.select(F.approx_top_k("a"), F.col("b"))
df = spark.sql("SELECT isnull(a) FROM t0")
df = spark.sql("SELECT some(a) FROM t0")
df = spark.sql("SELECT kll_sketch_merge_bigint(a) FROM t0")
