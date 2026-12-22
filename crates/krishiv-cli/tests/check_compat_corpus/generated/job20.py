# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.char_length("a"), F.col("b"))
df = df.select(F.substring_index("a"), F.col("b"))
df = df.select(F.hll_union("a"), F.col("b"))
df = spark.sql("SELECT reflect(a) FROM t20")
df = df.select(F.time("a"), F.col("b"))
df = spark.sql("SELECT map_entries(a) FROM t20")
