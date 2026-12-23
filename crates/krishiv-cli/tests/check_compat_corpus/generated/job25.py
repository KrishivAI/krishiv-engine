# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_11(a) FROM t25")
df = spark.sql("SELECT to_timestamp_ntz(a) FROM t25")
df = spark.sql("SELECT try_reflect(a) FROM t25")
df = spark.sql("SELECT make_timestamp_ltz(a) FROM t25")
