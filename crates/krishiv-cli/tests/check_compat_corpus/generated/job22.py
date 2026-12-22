# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT schema_of_avro(a) FROM t22")
df = spark.sql("SELECT array(a) FROM t22")
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = df.select(F.localtimestamp("a"), F.col("b"))
df = df.select(F.legacy_fn_4("a"), F.col("b"))
