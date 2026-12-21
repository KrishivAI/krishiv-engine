# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_24(a) FROM t14")
df = spark.sql("SELECT validate_utf8(a) FROM t14")
df = spark.sql("SELECT python_worker_logs(a) FROM t14")
df = spark.sql("SELECT legacy_fn_21(a) FROM t14")
df = spark.sql("SELECT java_method(a) FROM t14")
df = spark.sql("SELECT approx_top_k_accumulate(a) FROM t14")
