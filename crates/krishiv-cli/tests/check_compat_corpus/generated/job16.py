# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT cosh(a) FROM t16")
df = df.select(F.sentences("a"), F.col("b"))
df = spark.sql("SELECT st_srid(a) FROM t16")
df = df.select(F.try_add("a"), F.col("b"))
