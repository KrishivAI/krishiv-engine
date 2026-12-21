# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_28(a) FROM t27")
df = df.select(F.legacy_fn_13("a"), F.col("b"))
df = df.select(F.legacy_fn_28("a"), F.col("b"))
df = df.select(F.bit_get("a"), F.col("b"))
