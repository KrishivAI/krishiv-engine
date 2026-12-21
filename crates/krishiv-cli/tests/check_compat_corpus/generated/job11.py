# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.xxhash64("a"), F.col("b"))
df = spark.sql("SELECT time_from_seconds(a) FROM t11")
df = spark.sql("SELECT legacy_fn_10(a) FROM t11")
df = spark.sql("SELECT schema_of_variant_agg(a) FROM t11")
df = df.select(F.startswith("a"), F.col("b"))
df = spark.sql("SELECT collations(a) FROM t11")
