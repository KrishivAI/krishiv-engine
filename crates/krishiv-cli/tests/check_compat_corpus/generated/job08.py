# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = df.select(F.last("a"), F.col("b"))
df = spark.sql("SELECT from_xml(a) FROM t8")
