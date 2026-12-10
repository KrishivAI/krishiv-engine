`${name}` substitution in SQL text follows Spark's `ConfigReader`: an unset key reads as the empty string (a registered
key's default is not read), an unknown prefix such as `${foo:x}` stays as written, `SET hivevar:x = v` stores `x`, and a
circular reference fails with `requirement failed: Circular reference in ..`. An unset Spark key with a typed entry
(`${spark.sql.shuffle.partitions}`, `${spark.sql.session.timeZone}`) fails with Spark's `INVALID_CONF_VALUE.*`, and an
unset fallback key reads its parent, as Spark 3.5 to 4.3 do.
