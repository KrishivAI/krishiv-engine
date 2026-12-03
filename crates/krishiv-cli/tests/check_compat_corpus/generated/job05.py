# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT approx_top_k(a) FROM t5")
df = spark.sql("SELECT xpath_int(a) FROM t5")
df = df.select(F.java_method("a"), F.col("b"))
df = df.select(F.regexp_count("a"), F.col("b"))
df = df.select(F.sqrt("a"), F.col("b"))
df = df.select(F.schema_of_avro("a"), F.col("b"))
