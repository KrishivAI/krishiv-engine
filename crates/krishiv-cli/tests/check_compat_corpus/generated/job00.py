# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.legacy_fn_14("a"), F.col("b"))
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT legacy_fn_33(a) FROM t0")
df = spark.sql("SELECT collations(a) FROM t0")
df = df.select(F.regr_sxy("a"), F.col("b"))
