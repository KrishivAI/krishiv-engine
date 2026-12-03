A select item with a generator inside another expression (`size(explode(array(1)))`) now raises `UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS` as Spark 4.2.0 does, not a type error.
