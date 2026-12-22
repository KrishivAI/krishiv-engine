# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT negative(a) FROM t15")
df = df.select(F.schema_of_variant_agg("a"), F.col("b"))
df = df.select(F.legacy_fn_37("a"), F.col("b"))
df = df.select(F.tinyint("a"), F.col("b"))
df = df.select(F.st_geomfromwkb("a"), F.col("b"))
df = df.select(F.java_method("a"), F.col("b"))
