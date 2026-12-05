# SPDX-License-Identifier: Apache-2.0
from pyspark.sql import SparkSession
s1 = SparkSession.builder.master("local[1]").getOrCreate()
s1.sparkContext.setLogLevel("ERROR")
def show(label, f):
    try:
        print(label, "->", f())
    except Exception as e:
        print(label, "-> ERR", str(e).split("\n")[0][:200])
df = s1.range(3)
df.createGlobalTempView("gv")
show("df dup", lambda: df.createGlobalTempView("gv"))
show("df dup upper", lambda: df.createGlobalTempView("GV"))
show("sql dup", lambda: s1.sql("CREATE GLOBAL TEMPORARY VIEW gv AS SELECT 1").collect())
df.createTempView("lv")
show("df local dup", lambda: df.createTempView("lv"))
show("sql local dup", lambda: s1.sql("CREATE TEMPORARY VIEW lv AS SELECT 1").collect())
