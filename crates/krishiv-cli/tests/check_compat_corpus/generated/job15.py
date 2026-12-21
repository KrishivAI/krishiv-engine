# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT ntile(a) FROM t15")
df = spark.sql("SELECT try_reflect(a) FROM t15")
df = spark.sql("SELECT to_variant_object(a) FROM t15")
df = df.select(F.legacy_fn_25("a"), F.col("b"))
df = df.select(F.startswith("a"), F.col("b"))
df = df.select(F.approx_top_k_accumulate("a"), F.col("b"))
