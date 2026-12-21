# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT to_protobuf(a) FROM t1")
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT log1p(a) FROM t1")
df = df.select(F.expm1("a"), F.col("b"))
df = df.select(F.acosh("a"), F.col("b"))
