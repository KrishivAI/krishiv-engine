# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT time(a) FROM t24")
df = spark.sql("SELECT approx_top_k_estimate(a) FROM t24")
df = df.select(F.from_avro("a"), F.col("b"))
df = spark.sql("SELECT schema_of_avro(a) FROM t24")
df = spark.sql("SELECT legacy_fn_29(a) FROM t24")
