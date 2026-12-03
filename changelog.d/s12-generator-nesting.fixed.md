A select item with a generator inside another expression (`size(explode(array(1)))`) now raises `UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS` as Spark 4.2.0 does, not a type error.
`DataFrame.summary()` on a decimal column prints its percentiles as Spark 4.2.0 does (`1.2`, `2.0`), not at the column's scale.
