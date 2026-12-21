# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.listagg("a"), F.col("b"))
df = df.select(F.tuple_sketch_agg_integer("a"), F.col("b"))
df = spark.sql("SELECT signum(a) FROM t20")
df = df.select(F.trunc("a"), F.col("b"))
df = df.select(F.java_method("a"), F.col("b"))
df = df.select(F.min("a"), F.col("b"))
