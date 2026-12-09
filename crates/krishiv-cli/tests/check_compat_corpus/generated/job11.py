# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.random("a"), F.col("b"))
df = spark.sql("SELECT java_method(a) FROM t11")
df = spark.sql("SELECT xpath_long(a) FROM t11")
df = spark.sql("SELECT legacy_fn_22(a) FROM t11")
df = df.select(F.stddev_samp("a"), F.col("b"))
df = spark.sql("SELECT approx_top_k(a) FROM t11")
