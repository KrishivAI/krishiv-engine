# Spark 4.2.0 ORC fixtures

Written and read back by Spark 4.2.0 with `tests/scripts/gen_orc_spark.py` (JVM zone and session zone
America/Los_Angeles while writing, so every stripe records that writer zone; read under session zone UTC).
Checked by `crates/krishiv-io/src/orc/spark_tests.rs`.

- `<codec>.orc`: the same 64 rows with every codec Spark writes (none, zlib, snappy, lzo, lz4, zstd).
- `bad_writer_tz.orc`: `none.orc` with the writer zone renamed to an unknown one (`America/Nowhere_Zzz`).
- `time.orc`: TIME(6), TIME(3) and TIME(0) columns (`spark.sql.timeType.enabled`), stored as LONG
  nanoseconds since midnight tagged `spark.sql.catalyst.type`; probe `time` holds what Spark reads.
- `subus_ts.orc`, `decimal_overflow.orc`: shapes Spark does not write, made with pyorc 0.12.0 (liborc) by
  `tests/scripts/gen_orc_pyorc.py` (run first into the same folder) and read by Spark in
  `gen_orc_spark.py`: TIMESTAMP values with sub-microsecond nanoseconds (writer zone America/Los_Angeles;
  probe `subus_ts`: floored to microseconds) and a DECIMAL(5,2) column holding 12345.60 (probe
  `decimal_overflow`: `NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION` and its parameters).
- `empty.orc`: zero bytes. `truncated.orc`: the first half of `none.orc`.
- `spark.json`: the schema Spark reads, every column as Spark reads it (timestamps as epoch microseconds,
  binary as hex, nested values as `to_json`), whether each codec reads the same, and the probes:
  `kolkata_session` (TIMESTAMP keeps the instant, TIMESTAMP_NTZ the wall clock), `bad_writer_tz`,
  `empty` (`UNABLE_TO_INFER_SCHEMA` alone), `empty_next_to_good` (skipped: 64 rows), `truncated`
  (ORC's protobuf exception, no Spark error class) and `decimal_narrowing` (a `DECIMAL(4,1)` read schema
  over `DECIMAL(10,3)` rounds HALF_UP).
