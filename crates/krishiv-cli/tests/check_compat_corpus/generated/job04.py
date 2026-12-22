# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.java_method("a"), F.col("b"))
df = df.select(F.legacy_fn_9("a"), F.col("b"))
df = spark.sql("SELECT reflect(a) FROM t4")
df = df.select(F.array_position("a"), F.col("b"))
df = df.select(F.reflect("a"), F.col("b"))
