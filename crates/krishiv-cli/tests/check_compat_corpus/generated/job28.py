# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.explode("a"), F.col("b"))
df = df.select(F.collations("a"), F.col("b"))
df = spark.sql("SELECT current_timezone(a) FROM t28")
df = spark.sql("SELECT python_worker_logs(a) FROM t28")
