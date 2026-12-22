# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.tuple_sketch_estimate_integer("a"), F.col("b"))
df = df.select(F.signum("a"), F.col("b"))
df = df.select(F.python_worker_logs("a"), F.col("b"))
df = df.select(F.bigint("a"), F.col("b"))
