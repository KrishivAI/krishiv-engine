Spark Connect: `${name}` in SQL queries (with or without `args=`) and in expression strings is substituted from the
session's settings at every analysis, as in Spark; embedded `selectExpr`, `filter("...")` and `Session::expr` substitute too.
A Spark Connect command with `args=` substitutes its `${name}` references once, as Spark does. In the `krishiv`
package, `F.expr` substitutes them and reads the string under the active session's parser settings.
