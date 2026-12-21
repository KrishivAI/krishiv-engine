# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_6(a) FROM t28")
df = spark.sql("SELECT approx_top_k_combine(a) FROM t28")
df = spark.sql("SELECT legacy_fn_9(a) FROM t28")
