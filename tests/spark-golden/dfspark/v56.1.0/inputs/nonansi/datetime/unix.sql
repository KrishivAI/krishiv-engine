--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT unix_date(CAST('1970-01-02' AS date));

SELECT unix_date(CAST('1900-01-02' AS date));

SELECT unix_date(CAST('1970-01-02' AS DATE));

SELECT unix_date(CAST(NULL AS date));

SELECT unix_date(CAST('1970-01-02' AS string));

SELECT unix_micros(CAST('1970-01-01 00:00:01Z' AS timestamp));

SELECT unix_micros(CAST('1900-01-01 00:00:01Z' AS timestamp));

SELECT unix_micros(CAST('1970-01-01 00:00:01+02:00' AS TIMESTAMP));

SELECT unix_micros(CAST('1970-01-01 00:00:01Z' AS TIMESTAMP));

SELECT unix_micros(CAST(NULL AS timestamp));

SELECT unix_micros(CAST('1970-01-01 00:00:01Z' AS string));

SELECT unix_millis(CAST('1970-01-01 00:00:01Z' AS timestamp));

SELECT unix_millis(CAST('1900-01-01 00:00:01Z' AS timestamp));

SELECT unix_millis(CAST('1970-01-01 00:00:01+02:00' AS TIMESTAMP));

SELECT unix_millis(CAST('1970-01-01 00:00:01Z' AS TIMESTAMP));

SELECT unix_millis(CAST(NULL AS timestamp));

SELECT unix_millis(CAST('1970-01-01 00:00:01Z' AS string));

SELECT unix_seconds(CAST('1970-01-01 00:00:01Z' AS timestamp));

SELECT unix_seconds(CAST('1900-01-01 00:00:01Z' AS timestamp));

SELECT unix_seconds(CAST('1970-01-01 00:00:01+02:00' AS TIMESTAMP));

SELECT unix_seconds(CAST('1970-01-01 00:00:01Z' AS TIMESTAMP));

SELECT unix_seconds(CAST(NULL AS timestamp));

SELECT unix_seconds(CAST('1970-01-01 00:00:01Z' AS string));

SELECT CAST(ts AS BIGINT), unix_millis(ts), unix_seconds(ts) FROM unix_floor_us;

DROP VIEW unix_floor_us;

SELECT
  unix_millis(timestamp_micros(-1001)),
  unix_seconds(timestamp_micros(-1000001));

SELECT
  unix_seconds(timestamp_micros(-9223372036854775808)),
  unix_seconds(timestamp_millis(9223372036854775));
