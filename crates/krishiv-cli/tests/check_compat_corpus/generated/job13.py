# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.sentences("a"), F.col("b"))
df = spark.sql("SELECT schema_of_avro(a) FROM t13")
df = df.select(F.arrays_overlap("a"), F.col("b"))
df = df.select(F.row_number("a"), F.col("b"))
df = spark.sql("SELECT legacy_fn_22(a) FROM t13")
