# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT python_worker_logs(a) FROM t9")
df = df.select(F.legacy_fn_15("a"), F.col("b"))
df = spark.sql("SELECT degrees(a) FROM t9")
