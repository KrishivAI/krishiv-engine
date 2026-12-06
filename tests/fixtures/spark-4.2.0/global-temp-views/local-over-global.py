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
cases = [
    ("s1", "drop", "DROP VIEW global_temp.g"),
    ("s2", "drop", "DROP VIEW global_temp.g"),
    ("s1", "replace", "CREATE OR REPLACE GLOBAL TEMPORARY VIEW g AS SELECT 9 AS id"),
    ("s2", "replace", "CREATE OR REPLACE GLOBAL TEMPORARY VIEW g AS SELECT 9 AS id"),
]
for maker_name, what, change in cases:
    maker = s1 if maker_name == "s1" else s2
    s1.createDataFrame([(1, "a"), (2, "b")], "id int, v string").createOrReplaceGlobalTempView("g")
    maker.sql("SELECT id FROM global_temp.g").createOrReplaceTempView("lv")
    s1.sql(change)
    show(f"local view in {maker_name} after s1 {what}s g",
         lambda: [r.id for r in maker.sql("SELECT id FROM lv ORDER BY id").collect()])
    s1.catalog.dropGlobalTempView("g")
