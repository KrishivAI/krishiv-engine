# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT collect_set(a) FROM t6")
df = spark.sql("SELECT schema_of_avro(a) FROM t6")
df = spark.sql("SELECT try_reflect(a) FROM t6")
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT sql_keywords(a) FROM t6")
df = df.select(F.legacy_fn_28("a"), F.col("b"))
