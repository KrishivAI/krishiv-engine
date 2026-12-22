# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.java_method("a"), F.col("b"))
df = spark.sql("SELECT array_append(a) FROM t2")
df = spark.sql("SELECT rint(a) FROM t2")
