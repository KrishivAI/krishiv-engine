# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.legacy_fn_19("a"), F.col("b"))
df = spark.sql("SELECT repeat(a) FROM t25")
df = df.select(F.legacy_fn_28("a"), F.col("b"))
df = df.select(F.legacy_fn_12("a"), F.col("b"))
df = spark.sql("SELECT try_element_at(a) FROM t25")
