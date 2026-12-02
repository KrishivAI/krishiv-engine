# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT schema_of_avro(a) FROM t19")
df = spark.sql("SELECT date_format(a) FROM t19")
df = df.select(F.legacy_fn_24("a"), F.col("b"))
df = df.select(F.ifnull("a"), F.col("b"))
