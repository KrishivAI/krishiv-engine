# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT legacy_fn_2(a) FROM t10")
df = df.select(F.bool_and("a"), F.col("b"))
df = df.select(F.schema_of_variant_agg("a"), F.col("b"))
df = df.select(F.map_from_arrays("a"), F.col("b"))
df = spark.sql("SELECT tuple_intersection_double(a) FROM t10")
