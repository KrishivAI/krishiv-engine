A select item with a generator inside another expression (`size(explode(array(1)))`) now raises `UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS` as Spark 4.2.0 does, not a type error.
`DataFrame.summary()` on a decimal column prints its percentiles as Spark 4.2.0 does (`1.2`, `2.0`), not at the column's scale.
The `krishiv` package's `spark.sql` takes `args=` (named and positional parameters) and keyword arguments that fill `{...}` fields with DataFrames, columns and values, as PySpark does; `F.lit` takes `bytes`, `Decimal`, `date`, `datetime` and `list` values.
A `${...}` inside a `spark.sql(args=...)` value is no longer substituted, in the package or over Spark Connect; in the package the statement's own `${...}` is substituted before the values are bound.
- `size(builtin.explode(1))` and `system.builtin.` generator calls report `UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS` with the bare name, as Spark 4.2.0 does.
