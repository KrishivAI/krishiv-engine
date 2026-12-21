# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_32(a) FROM t18")
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = df.select(F.legacy_fn_12("a"), F.col("b"))
df = df.select(F.schema_of_avro("a"), F.col("b"))
