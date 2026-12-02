# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.legacy_fn_21("a"), F.col("b"))
df = spark.sql("SELECT variant_explode(a) FROM t3")
df = df.select(F.getbit("a"), F.col("b"))
df = df.select(F.legacy_fn_18("a"), F.col("b"))
df = spark.sql("SELECT vector_sum(a) FROM t3")
