# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT legacy_fn_33(a) FROM t29")
df = df.select(F.csc("a"), F.col("b"))
df = df.select(F.approx_top_k_combine("a"), F.col("b"))
