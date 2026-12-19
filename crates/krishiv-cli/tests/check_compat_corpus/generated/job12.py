# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.approx_top_k("a"), F.col("b"))
df = spark.sql("SELECT bool_and(a) FROM t12")
df = spark.sql("SELECT percentile_disc(a) FROM t12")
