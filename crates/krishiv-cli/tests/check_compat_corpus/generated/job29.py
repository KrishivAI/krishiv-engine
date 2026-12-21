# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.variant_get("a"), F.col("b"))
df = df.select(F.schema_of_json("a"), F.col("b"))
df = df.select(F.reduce("a"), F.col("b"))
df = spark.sql("SELECT substring(a) FROM t29")
df = spark.sql("SELECT unix_micros(a) FROM t29")
