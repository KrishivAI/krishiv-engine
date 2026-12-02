# ruff: noqa
import pyspark.sql.functions as F

# F.nope('x')
df = spark.sql("SELECT schema_of_avro(a) FROM t2")
df = spark.sql("SELECT ceil(a) FROM t2")
df = spark.sql("SELECT schema_of_avro(a) FROM t2")
df = df.select(F.covar_samp("a"), F.col("b"))
