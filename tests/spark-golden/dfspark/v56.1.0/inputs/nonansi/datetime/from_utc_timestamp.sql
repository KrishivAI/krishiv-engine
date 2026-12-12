--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT from_utc_timestamp(CAST('2016-08-31' AS string), CAST('UTC' AS string));

SELECT from_utc_timestamp(CAST('2016-08-31' AS string), CAST('Asia/Seoul' AS string));

SELECT from_utc_timestamp(CAST('2016-08-31' AS string), CAST('America/New_York' AS string));

SELECT from_utc_timestamp(CAST('2018-03-13T06:18:23+02:00' AS string), CAST('UTC' AS string));

SELECT from_utc_timestamp(CAST('2018-03-13T06:18:23+02:00' AS string), CAST('Asia/Seoul' AS string));

SELECT from_utc_timestamp(CAST('2018-03-13T06:18:23+02:00' AS string), CAST('America/New_York' AS string));

SELECT from_utc_timestamp(CAST('2018-03-13T06:18:23+02:00' AS timestamp), CAST('UTC' AS string));

SELECT from_utc_timestamp(CAST('2018-03-13T06:18:23+02:00' AS timestamp), CAST('Asia/Seoul' AS string));

SELECT from_utc_timestamp(CAST('2018-03-13T06:18:23+02:00' AS timestamp), CAST('America/New_York' AS string));

SELECT from_utc_timestamp(CAST(NULL AS string), CAST('Asia/Seoul' AS string));

SELECT from_utc_timestamp(CAST(NULL AS timestamp), CAST('Asia/Seoul' AS string));

SELECT from_utc_timestamp(CAST('2016-08-31' AS string), CAST(NULL AS string));

SELECT from_utc_timestamp(col1, col2)
FROM VALUES
(CAST('2016-08-31' AS string), CAST('Asia/Seoul' AS string)),
(CAST('2018-03-13T06:18:23+02:00' AS string), CAST('Asia/Seoul' AS string)),
(CAST('2016-08-31' AS string), CAST('UTC' AS string)),
(CAST('2018-03-13T06:18:23+02:00' AS string), CAST('UTC' AS string)),
(CAST('2016-08-31' AS string), CAST('America/New_York' AS string)),
(CAST('2018-03-13T06:18:23+02:00' AS string), CAST('America/New_York' AS string)),
(CAST(NULL AS string), CAST('Asia/Seoul' AS string)),
(CAST('2016-08-31' AS string), CAST(NULL AS string));

SELECT from_utc_timestamp(col1, col2)
FROM VALUES
(CAST('2016-08-31' AS timestamp), CAST('Asia/Seoul' AS string)),
(CAST('2018-03-13T06:18:23+02:00' AS timestamp), CAST('Asia/Seoul' AS string)),
(CAST('2016-08-31' AS timestamp), CAST('UTC' AS string)),
(CAST('2018-03-13T06:18:23+02:00' AS timestamp), CAST('UTC' AS string)),
(CAST('2016-08-31' AS timestamp), CAST('America/New_York' AS string)),
(CAST('2018-03-13T06:18:23+02:00' AS timestamp), CAST('America/New_York' AS string)),
(CAST(NULL AS timestamp), CAST('Asia/Seoul' AS string)),
(CAST('2018-03-13T06:18:23+00:00' AS timestamp), CAST(NULL AS string));

SELECT from_utc_timestamp(CAST('2020-03-31T13:40:00' AS timestamp), CAST('America/New_York' AS string));

SELECT from_utc_timestamp(CAST('2020-11-04T14:06:40' AS timestamp), CAST('America/New_York' AS string));

SELECT from_utc_timestamp(col1, col2)
FROM VALUES
(CAST('2024-07-01T00:00:00.123456' AS timestamp), CAST('PST' AS string)),
(CAST('2024-07-01T00:00:00.123456' AS timestamp), CAST('GMT+1' AS string)),
(CAST('2024-07-01T00:00:00.123456' AS timestamp), CAST('UTC+1:2' AS string)),
(CAST('2024-07-01T00:00:00.123456' AS timestamp), CAST('UT-010203' AS string)),
(CAST('2024-04-15T00:00:00.123456' AS timestamp), CAST('SystemV/PST8PDT' AS string)),
(CAST('2024-07-01T00:00:00.123456' AS timestamp), CAST('SystemV/HST10' AS string)),
(CAST(NULL AS timestamp), CAST('+19:00' AS string));

SELECT from_utc_timestamp(col1, col2)
FROM VALUES (CAST('2024-07-01' AS timestamp), CAST('+19:00' AS string));
