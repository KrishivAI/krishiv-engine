# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.posexplode_outer("a"), F.col("b"))
df = df.select(F.aggregate("a"), F.col("b"))
df = spark.sql("SELECT try_to_timestamp(a) FROM t27")
