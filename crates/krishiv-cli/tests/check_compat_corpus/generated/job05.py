# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT collations(a) FROM t5")
df = spark.sql("SELECT python_worker_logs(a) FROM t5")
df = df.select(F.sha1("a"), F.col("b"))
df = df.select(F.exists("a"), F.col("b"))
df = spark.sql("SELECT unix_micros(a) FROM t5")
df = df.select(F.st_srid("a"), F.col("b"))
