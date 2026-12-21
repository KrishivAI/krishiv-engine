# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.approx_top_k("a"), F.col("b"))
df = df.select(F.python_worker_logs("a"), F.col("b"))
df = spark.sql("SELECT approx_top_k(a) FROM t26")
