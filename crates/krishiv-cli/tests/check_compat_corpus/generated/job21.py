# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = df.select(F.months_between("a"), F.col("b"))
df = df.select(F.schema_of_avro("a"), F.col("b"))
df = df.select(F.levenshtein("a"), F.col("b"))
df = df.select(F.sentences("a"), F.col("b"))
