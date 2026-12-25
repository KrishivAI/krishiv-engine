# Delta fixtures for the Spark 3.5 profile (delta-spark 3.2.0)

`cdf/`: the change-data-feed oracle of `tests/fixtures/delta-4.4.1/cdf/`, written by the same script with Spark 3.5.9
and delta-spark 3.2.0 (`tests/scripts/gen_delta_cdf_fixtures.py "$OUT" 3.2.0` under a local Spark 3.5.9 with the
delta-spark_2.12 3.2.0 and delta-storage 3.2.0 jars; it writes `$OUT/cdf-3.5`, copied here as `cdf/`). delta-spark
3.2.0 knows in-commit timestamps only as `delta.enableInCommitTimestamps-preview`; the `ict` table records the refusal
of the plain key (`create_error_plain_key`) and uses the preview key.

Rows and schemas equal the 4.4.1 record. Errors differ, as they ran: a start version past the latest, `startingVersion
= latest` and an end timestamp after the latest commit are classless (message only); a NULL start is
`DELTA_UNSUPPORTED_EXPRESSION`; `table_changes(t)` is `INCORRECT_NUMBER_OF_ARGUMENTS` (4.4.1 on Spark 4.2.0:
`INTERNAL_ERROR`); a negative start is `DELTA_EMPTY_DIRECTORY` (4.4.1: `DELTA_LOG_FILE_NOT_FOUND`).
