# SPDX-License-Identifier: Apache-2.0
from pyspark.sql import SparkSession
s1 = SparkSession.builder.master("local[1]").getOrCreate()
s1.sparkContext.setLogLevel("ERROR")
def show(label, f):
    try:
        r = f()
        print(label, "->", r)
    except Exception as e:
        print(label, "-> ERR", type(e).__name__, str(e).split("\n")[0][:200])
s2 = s1.newSession()
s1.sql("CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS id")
s1.sql("CREATE GLOBAL TEMPORARY VIEW taken AS SELECT 2 AS id")
show("s2 renames g to h", lambda: s2.sql("ALTER VIEW global_temp.g RENAME TO h").collect())
show("s1 reads h", lambda: [r.id for r in s1.sql("SELECT id FROM global_temp.h").collect()])
show("s1 reads g", lambda: [r.id for r in s1.sql("SELECT id FROM global_temp.g").collect()])
show("s1 renames h to taken", lambda: s1.sql("ALTER VIEW global_temp.h RENAME TO taken").collect())
