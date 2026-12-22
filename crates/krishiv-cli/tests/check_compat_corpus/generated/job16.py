# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT python_worker_logs(a) FROM t16")
df = spark.sql("SELECT conv(a) FROM t16")
df = df.select(F.java_method("a"), F.col("b"))
df = df.select(F.hour("a"), F.col("b"))
df = spark.sql("SELECT second(a) FROM t16")
