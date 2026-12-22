# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.bool_or("a"), F.col("b"))
df = spark.sql("SELECT try_reflect(a) FROM t24")
df = spark.sql("SELECT legacy_fn_25(a) FROM t24")
df = df.select(F.tuple_sketch_agg_double("a"), F.col("b"))
df = spark.sql("SELECT xpath_double(a) FROM t24")
