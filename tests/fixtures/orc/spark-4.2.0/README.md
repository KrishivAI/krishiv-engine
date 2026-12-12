# Spark 4.2.0 ORC fixtures

Written and read back by Spark 4.2.0 with `tests/scripts/gen_orc_spark.py` (JVM zone and session zone
America/Los_Angeles while writing, so every stripe records that writer zone; read on a UTC JVM under session
zone UTC). Spark reads an ORC TIMESTAMP as the writer's wall clock in the JVM default zone, whatever the
session zone; Krishiv stands in UTC for that zone, hence the UTC JVM.
Checked by `crates/krishiv-io/src/orc/spark_tests.rs`.

- `<codec>.orc`: the same 64 rows with every codec Spark writes (none, zlib, snappy, lzo, lz4, zstd).
- `nested.orc`: 64 rows with nulls at every nesting level (a null struct, list or map over children with
  nulls of their own, booleans with nulls).
- `bad_writer_tz.orc`: `none.orc` with the writer zone renamed to an unknown one (`America/Nowhere_Zzz`).
- `empty.orc`: zero bytes. `truncated.orc`: the first half of `none.orc`.
- `spark.json`: the schema Spark reads, every column as Spark reads it (timestamps as epoch microseconds,
  binary as hex, nested values as `to_json` keeping null struct fields), the same for `nested.orc`
  (`nested`), whether each codec reads the same, and the probes:
  `kolkata_session` (TIMESTAMP keeps the instant, TIMESTAMP_NTZ the wall clock), `bad_writer_tz` (read as GMT, ORC Java's fallback for an unknown id),
  `empty` (`UNABLE_TO_INFER_SCHEMA` alone), `empty_next_to_good` (skipped: 64 rows), `truncated`
  (ORC's protobuf exception, no Spark error class) and `decimal_narrowing` (a `DECIMAL(4,1)` read schema
  over `DECIMAL(10,3)` rounds HALF_UP).
