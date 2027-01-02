# Known differences of the function matrix

One list per Spark version: the recorded function calls whose answer here is not Spark's. The nightly job
`function-matrix-replay` fails on a difference that is not listed (`crates/krishiv-testkit/tests/fn_matrix_replay.rs`).

An entry is `<function>#<case>/<ANSI mode> <kind>`:

- `accepts`: Spark refuses the call, Krishiv answers it.
- `refuses`: the other way round.
- `error_class`: both refuse, with different error classes.
- `value`, `type`, `name`, `nullable`: both answer, and that part differs.

Spark's answer of a case is in `tests/fixtures/spark-<version>/function-matrix/cases/`. A run with `KRISHIV_FN_REPLAY_OUT=<dir>`
writes `<version>-answers.jsonl`: the statement, Spark's answer and Krishiv's, for every difference. A new entry needs
a reason and Spark's answer in the table below.

## Entries added on 2027-01-02

Reasons:

- **3.5.9.** The fixture was recorded again with Spark's error classes; the older recording had none, so these
  differences could not be seen. Most of them are on the lists of 4.0 to 4.3 too. In nearly all of them both engines
  refuse the call.
- **`to_avro`, 4.0 to 4.3.** The recording ran without Spark's Avro module, so Spark refused every call. That is not
  Spark's answer with the module.
- **`parse_url`, `try_parse_url` with a key that is not valid UTF-8.** Spark fails with a plain Java exception, for which
  there is no error class to match.
- **`mask`, 4.3.0.** The value is the same; only the nullability of the column differs.
- **`regr_sxx`, `regr_syy`, `skewness`, 3.5.9.** The last bit of a `DOUBLE`; the same cases are on the lists of 4.x.

| Kind | Spark | Krishiv | Entries | Functions | Shortest query |
|---|---|---|---|---|---|
| error_class | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 304 | `java_method`, `reflect` | `SELECT reflect(1, 'randomUUID')` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_STATIC_METHOD` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 76 | `java_method`, `reflect` | `SELECT reflect('java.util.UUID', '')` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 54 | `java_method`, `reflect`, `sentences` | `SELECT sentences(map('a', 1))` |
| error_class | `CAST_INVALID_INPUT` | `INVALID_UTF8_STRING` | 3.5.9: 52 | `months_between`, `date_diff`, `datediff`, `<`, `<=`, `<=>` and 41 more | `SELECT int(CAST(X'C328FF' AS STRING))` |
| error_class | `WRONG_NUM_ARGS.WITHOUT_SUGGESTION` | `PARSE_SYNTAX_ERROR` | 3.5.9: 52 | `cast` | `SELECT cast(1)` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_CLASS_TYPE` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 48 | `java_method`, `reflect` | `SELECT reflect('', 'randomUUID')` |
| accepts | `AVRO_NOT_LOADED_SQL_FUNCTIONS_UNUSABLE` | rows | 4.0.5: 8, 4.1.4: 8, 4.2.1: 8, 4.3.0: 8 | `to_avro` | `SELECT to_avro(s) IS NULL FROM (SELECT NULL AS s)` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 3.5.9: 28 | `nth_value`, `ntile` | `SELECT a, b, ntile(X'01') OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) tab(a, b)` |
| error_class | `DATATYPE_MISMATCH.INVALID_ARG_VALUE` | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 3.5.9: 24 | `to_binary` | `SELECT to_binary('abc', true)` |
| error_class | `DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE` | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 3.5.9: 20 | `mask` | `SELECT mask('AbCD123-@$#', CAST(X'C328FF' AS STRING), 'q')` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_NULL` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 16 | `java_method`, `reflect` | `SELECT reflect(CAST(NULL AS string), 'randomUUID')` |
| error_class | `INVALID_FORMAT.UNEXPECTED_TOKEN` | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 3.5.9: 16 | `to_char`, `to_number`, `to_varchar`, `try_to_number` | `SELECT to_char(454, TIMESTAMP'2024-02-29 12:34:56.123456')` |
| error_class | `CANNOT_PARSE_TIMESTAMP` | `INVALID_UTF8_STRING` | 3.5.9: 12 | `to_date`, `to_timestamp`, `to_timestamp_ltz`, `to_timestamp_ntz`, `to_unix_timestamp`, `unix_timestamp` | `SELECT to_date(CAST(X'C328FF' AS STRING), 'yyyy-MM-dd')` |
| error_class | `DATATYPE_MISMATCH.INVALID_ARG_VALUE` | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | 3.5.9: 12 | `to_binary`, `try_to_binary` | `SELECT to_binary('abc', map('a', 1))` |
| error_class | `NUMERIC_VALUE_OUT_OF_RANGE` | `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` | 3.5.9: 12 | `make_timestamp`, `make_timestamp_ltz`, `make_dt_interval`, `make_timestamp_ntz` | `SELECT make_dt_interval(1, 12, 30, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0)))` |
| error_class | `UNSUPPORTED_FEATURE.AES_MODE` | `INVALID_UTF8_STRING` | 3.5.9: 12 | `aes_encrypt`, `aes_decrypt` | `SELECT hex(aes_encrypt('Spark SQL', '0000111122223333', CAST(X'C328FF' AS STRING)))` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` | 3.5.9: 10 | `try_subtract` | `SELECT try_subtract(2, DATE'2024-02-29')` |
| error_class | `UNSUPPORTED_DATATYPE` | `CAST_INVALID_INPUT` | 3.5.9: 10 | `make_interval` | `SELECT make_interval(100, 'abc', 3)` |
| error_class | `INVALID_PARAMETER_VALUE.AES_KEY_LENGTH` | `INVALID_UTF8_STRING` | 3.5.9: 9 | `aes_encrypt`, `aes_decrypt` | `SELECT hex(aes_encrypt('Spark', CAST(X'C328FF' AS STRING)))` |
| error_class | `INVALID_PARAMETER_VALUE.PATTERN` | `INVALID_UTF8_STRING` | 3.5.9: 9 | `regexp`, `regexp_count`, `regexp_extract`, `regexp_extract_all`, `regexp_instr`, `regexp_like` and 3 more | `SELECT regexp_extract('100-200', CAST(X'C328FF' AS STRING), 1)` |
| error_class | `INVALID_FORMAT.WRONG_NUM_DIGIT` | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 3.5.9: 8 | `to_char`, `to_number`, `to_varchar`, `try_to_number` | `SELECT to_char(454, INTERVAL '1-2' YEAR TO MONTH)` |
| error_class | `INVALID_FORMAT.WRONG_NUM_TOKEN` | `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 3.5.9: 8 | `to_char`, `to_number`, `to_varchar`, `try_to_number` | `SELECT to_char(454, INTERVAL '1 02:03:04' DAY TO SECOND)` |
| error_class | `UNCLASSIFIED.IllegalArgumentException` | `INTERNAL_ERROR` | 4.0.5: 2, 4.1.4: 2, 4.2.1: 2, 4.3.0: 2 | `parse_url`, `try_parse_url` | `SELECT parse_url('http://spark.apache.org/path?query=1', 'QUERY', CAST(X'C328FF' AS STRING))` |
| error_class | `INVALID_OPTIONS.NON_MAP_FUNCTION` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 6 | `from_json`, `schema_of_json`, `to_json` | `SELECT schema_of_json('[{"col":01}]', CAST(map() AS map<string,string>))` |
| error_class | `UNSUPPORTED_DATATYPE` | `ARITHMETIC_OVERFLOW` | 3.5.9: 6 | `make_interval` | `SELECT make_interval(CAST(2147483647 AS INT), 11, 1, 1, 12, 30, 01.001001)` |
| error_class | `INVALID_EXTRACT_FIELD` | `NON_FOLDABLE_ARGUMENT` | 3.5.9: 4 | `date_part`, `datepart` | `SELECT datepart(CAST(X'C328FF' AS STRING), TIMESTAMP '2019-08-12 01:00:00.123456')` |
| error_class | `INVALID_OPTIONS.NON_MAP_FUNCTION` | `INTERNAL_ERROR` | 3.5.9: 4 | `from_csv`, `to_csv` | `SELECT from_csv('26/08/2015', 'time Timestamp', CAST(map() AS map<string,string>))` |
| error_class | `CAST_INVALID_INPUT` | `KRISHIV_UNSUPPORTED_FEATURE` | 3.5.9: 2 | `bround`, `round` | `SELECT round(2.5, 'abc')` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE` | 3.5.9: 2 | `nth_value` | `SELECT a, b, nth_value(b, true) OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) tab(a, b)` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `PARSE_SYNTAX_ERROR` | 3.5.9: 2 | `exists` | `SELECT exists(map('a', 1), x -> x % 2 == 0)` |
| error_class | `UNSUPPORTED_DATATYPE` | `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` | 3.5.9: 2 | `make_interval` | `SELECT make_interval(100, 11, 1, 1, 12, 30, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0)))` |
| nullable | nullable | not nullable | 4.3.0: 2 | `mask` | `SELECT mask('Ä€日本語😀é', 'Q', 'q', 'd', 'o')` |
| value | `0.7499999999999999` | `0.75` | 3.5.9: 2 | `regr_syy` | `SELECT regr_syy(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)` |
| value | `1.1135657469022013` | `1.1135657469022011` | 3.5.9: 2 | `skewness` | `SELECT skewness(col) FROM VALUES (-10), (-20), (100), (1000) AS tab(col)` |
| value | `2.7499999999999996` | `2.75` | 3.5.9: 2 | `regr_sxx` | `SELECT regr_sxx(y, x) FROM VALUES (1, 2), (2, 2), (2, 3), (2, 4) AS tab(y, x)` |
| error_class | `CAST_INVALID_INPUT` | `DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE` | 3.5.9: 1 | `nth_value` | `SELECT a, b, nth_value(b, 'abc') OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) tab(a, b)` |
| error_class | `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | `CAST_INVALID_INPUT` | 3.5.9: 1 | `get` | `SELECT get(array(1, 2, 3), 'abc')` |
| error_class | `INVALID_FORMAT.MISMATCH_INPUT` | `INVALID_UTF8_STRING` | 3.5.9: 1 | `to_number` | `SELECT to_number(CAST(X'C328FF' AS STRING), '999')` |
| error_class | `INVALID_PARAMETER_VALUE.AES_CRYPTO_ERROR` | `INVALID_UTF8_STRING` | 3.5.9: 1 | `aes_decrypt` | `SELECT aes_decrypt(unbase64('AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4'), 'abcdefghijklmnop12345678ABCDEFGH', 'GCM', 'DEFAULT', CAST(X'C328FF' AS STRING))` |
| error_class | `UNCLASSIFIED.SparkConnectGrpcException` | `INTERNAL_ERROR` | 3.5.9: 1 | `parse_url` | `SELECT parse_url('http://spark.apache.org/path?query=1', 'QUERY', CAST(X'C328FF' AS STRING))` |
