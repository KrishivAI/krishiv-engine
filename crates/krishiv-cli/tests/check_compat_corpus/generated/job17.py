# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = spark.sql("SELECT tuple_sketch_summary_integer(a) FROM t17")
df = df.select(F.variant_explode_outer("a"), F.col("b"))
