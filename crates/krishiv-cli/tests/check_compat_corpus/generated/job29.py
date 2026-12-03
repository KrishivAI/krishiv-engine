# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT substring(a) FROM t29")
df = spark.sql("SELECT unix_micros(a) FROM t29")
df = spark.sql("SELECT xpath_long(a) FROM t29")
