# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT map(a) FROM t3")
df = df.select(F.map_zip_with("a"), F.col("b"))
df = df.select(F.array_max("a"), F.col("b"))
df = spark.sql("SELECT try_reflect(a) FROM t3")
df = df.select(F.schema_of_avro("a"), F.col("b"))
