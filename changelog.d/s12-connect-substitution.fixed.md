Spark Connect: `${name}` in SQL queries (with or without `args=`) and in expression strings is substituted from the
session's settings at every analysis, as in Spark; embedded `selectExpr`, `filter("...")` and `Session::expr` substitute too.
