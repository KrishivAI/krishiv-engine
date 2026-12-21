# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT approx_top_k(a) FROM t5")
df = spark.sql("SELECT schema_of_avro(a) FROM t5")
df = df.select(F.approx_top_k_combine("a"), F.col("b"))
df = df.select(F.regexp_count("a"), F.col("b"))
df = df.select(F.sqrt("a"), F.col("b"))
df = df.select(F.collations("a"), F.col("b"))
