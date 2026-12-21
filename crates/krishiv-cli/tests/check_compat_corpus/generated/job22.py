# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.legacy_fn_14("a"), F.col("b"))
df = df.select(F.tuple_sketch_theta_integer("a"), F.col("b"))
df = df.select(F.skewness("a"), F.col("b"))
df = df.select(F.schema_of_variant_agg("a"), F.col("b"))
