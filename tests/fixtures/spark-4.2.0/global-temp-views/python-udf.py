# SPDX-License-Identifier: Apache-2.0
from pyspark.sql import SparkSession, functions as F
s1 = SparkSession.builder.master("local[1]").getOrCreate()
s1.sparkContext.setLogLevel("ERROR")
def show(label, f):
    try: print(label, "->", f())
    except Exception as e: print(label, "-> ERR", str(e).split("\n")[0][:200])
plus1 = F.udf(lambda x: x + 1, "long")
s1.range(3).select(plus1("id").alias("y")).createGlobalTempView("gu")
s1.udf.register("plus2", lambda x: x + 2, "long")
s1.sql("CREATE GLOBAL TEMPORARY VIEW gs AS SELECT plus2(id) AS z FROM range(2)")
s2 = s1.newSession()
show("s2 read df-udf view", lambda: s2.table("global_temp.gu").collect())
show("s2 read sql-udf view", lambda: s2.sql("SELECT * FROM global_temp.gs").collect())
