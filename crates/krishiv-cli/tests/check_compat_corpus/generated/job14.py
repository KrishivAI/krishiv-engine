# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_24(a) FROM t14")
df = spark.sql("SELECT url_decode(a) FROM t14")
df = spark.sql("SELECT sentences(a) FROM t14")
df = spark.sql("SELECT legacy_fn_21(a) FROM t14")
df = spark.sql("SELECT schema_of_variant_agg(a) FROM t14")
df = spark.sql("SELECT java_method(a) FROM t14")
