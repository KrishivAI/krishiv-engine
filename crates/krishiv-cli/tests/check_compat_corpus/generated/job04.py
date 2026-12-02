# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT row_number(a) FROM t4")
df = df.select(F.getbit("a"), F.col("b"))
df = spark.sql("SELECT reflect(a) FROM t4")
df = df.select(F.array_size("a"), F.col("b"))
df = df.select(F.reflect("a"), F.col("b"))
