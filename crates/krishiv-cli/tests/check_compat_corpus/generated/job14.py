# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_24(a) FROM t14")
df = spark.sql("SELECT validate_utf8(a) FROM t14")
df = spark.sql("SELECT xpath(a) FROM t14")
df = spark.sql("SELECT legacy_fn_21(a) FROM t14")
df = spark.sql("SELECT sentences(a) FROM t14")
df = spark.sql("SELECT approx_top_k_estimate(a) FROM t14")
