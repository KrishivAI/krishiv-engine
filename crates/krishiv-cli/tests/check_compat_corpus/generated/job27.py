# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.factorial("a"), F.col("b"))
df = df.select(F.approx_top_k_accumulate("a"), F.col("b"))
df = spark.sql("SELECT date_diff(a) FROM t27")
df = spark.sql("SELECT java_method(a) FROM t27")
