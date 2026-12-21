# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.try_parse_json("a"), F.col("b"))
df = spark.sql("SELECT legacy_fn_2(a) FROM t1")
df = spark.sql("SELECT reflect(a) FROM t1")
df = df.select(F.xxhash64("a"), F.col("b"))
