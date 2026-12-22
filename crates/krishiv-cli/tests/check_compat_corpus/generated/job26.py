# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT regr_slope(a) FROM t26")
df = df.select(F.legacy_fn_28("a"), F.col("b"))
df = df.select(F.legacy_fn_12("a"), F.col("b"))
df = spark.sql("SELECT try_add(a) FROM t26")
df = spark.sql("SELECT collations(a) FROM t26")
