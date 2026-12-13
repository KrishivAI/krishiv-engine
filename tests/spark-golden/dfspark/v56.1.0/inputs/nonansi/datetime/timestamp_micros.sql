--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT timestamp_micros(CAST(0 AS BIGINT)), timestamp_micros(-CAST(1 AS BIGINT)),
  timestamp_micros(CAST(1230219000123123 AS BIGINT)), timestamp_micros(-CAST(1230219000123123 AS BIGINT));

SELECT timestamp_micros(CAST(1 AS TINYINT)) AS tiny, timestamp_micros(CAST(1 AS SMALLINT)) AS small,
  timestamp_micros(CAST(1 AS INT)) AS integer_value, timestamp_micros(CAST(1 AS BIGINT)) AS big;

SELECT timestamp_micros(NULL) AS untyped_null, timestamp_micros(CAST(NULL AS BIGINT)) AS typed_null;

SELECT timestamp_micros(x), unix_micros(timestamp_micros(x))
FROM (VALUES (-CAST(1 AS BIGINT)), (CAST(0 AS BIGINT)), (CAST(1 AS BIGINT)), (CAST(NULL AS BIGINT))) AS t(x);

SELECT timestamp_micros(a), timestamp_micros(b), timestamp_micros(c)
FROM (VALUES (CAST(-128 AS TINYINT), CAST(-32768 AS SMALLINT), CAST(-2147483648 AS INT))) AS t(a, b, c);

SELECT unix_micros(timestamp_micros(x))
FROM (VALUES (CAST(-9223372036854775808 AS BIGINT)), (CAST(9223372036854775807 AS BIGINT))) AS t(x);

SELECT unix_micros(timestamp_micros(CAST(x AS BIGINT)))
FROM (VALUES (-CAST(1 AS BIGINT)), (CAST(1 AS BIGINT)), (CAST(NULL AS BIGINT))) AS t(x);

SELECT timestamp_micros(CAST(1.0 AS DOUBLE));

SELECT timestamp_micros(CAST(1.0 AS FLOAT));

SELECT timestamp_micros(CAST(1.0 AS DECIMAL(10, 1)));

SELECT timestamp_micros('1');

SELECT timestamp_micros(true);

SET spark.sql.ansi.enabled=true;

SELECT timestamp_micros('1');

SELECT unix_micros(timestamp_micros(CAST(-9223372036854775808 AS BIGINT))),
  unix_micros(timestamp_micros(CAST(9223372036854775807 AS BIGINT)));

SET spark.sql.ansi.enabled=false;

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT timestamp_micros(CAST(1230219000123123 AS BIGINT)), timestamp_micros(-CAST(1230219000123123 AS BIGINT));

SELECT timestamp_micros(x), unix_micros(timestamp_micros(x))
FROM (VALUES (CAST(1710064799999999 AS BIGINT)), (CAST(1710064800000000 AS BIGINT))) AS t(x);

SET spark.sql.session.timeZone=UTC;

SELECT arrow_typeof(timestamp_micros(CAST(0 AS BIGINT)));
