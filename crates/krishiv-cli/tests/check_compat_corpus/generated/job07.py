# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.min_by("a"), F.col("b"))
df = spark.sql("SELECT rtrim(a) FROM t7")
df = df.select(F.reflect("a"), F.col("b"))
