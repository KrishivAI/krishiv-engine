# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT filter(a) FROM t21")
df = df.select(F.variant_explode("a"), F.col("b"))
df = df.select(F.legacy_fn_34("a"), F.col("b"))
df = df.select(F.legacy_fn_10("a"), F.col("b"))
df = df.select(F.rand("a"), F.col("b"))
df = df.select(F.log1p("a"), F.col("b"))
