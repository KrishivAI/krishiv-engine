# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.random("a"), F.col("b"))
df = spark.sql("SELECT try_reflect(a) FROM t11")
df = spark.sql("SELECT approx_top_k_combine(a) FROM t11")
df = spark.sql("SELECT schema_of_avro(a) FROM t11")
df = spark.sql("SELECT legacy_fn_22(a) FROM t11")
df = df.select(F.stddev_samp("a"), F.col("b"))
