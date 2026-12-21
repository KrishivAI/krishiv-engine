# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.python_worker_logs("a"), F.col("b"))
df = spark.sql("SELECT try_reflect(a) FROM t13")
df = spark.sql("SELECT approx_top_k(a) FROM t13")
df = spark.sql("SELECT try_make_timestamp_ntz(a) FROM t13")
df = spark.sql("SELECT space(a) FROM t13")
