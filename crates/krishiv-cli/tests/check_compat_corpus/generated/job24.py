# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.bit_and("a"), F.col("b"))
df = df.select(F.from_avro("a"), F.col("b"))
df = spark.sql("SELECT xpath_long(a) FROM t24")
