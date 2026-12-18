--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT make_time(1, 18, 19.87);

SELECT make_time(1, 18, CAST(19.87 AS DECIMAL(4, 2)));

SELECT make_time(6, 30, 45.887);

SELECT make_time(6, 30, CAST(45.887 AS DECIMAL(5, 3)));

SELECT make_time(13, 2, 23.5);

SELECT make_time(13, 2, CAST(23.5 AS DECIMAL(3, 1)));

SELECT make_time(0, 0, 0);

SELECT make_time(1, 0, 0);

SELECT make_time(0, 1, 0);

SELECT make_time(0, 0, 1);

SELECT make_time(0, 0, 1.5);

SELECT make_time(23, 59, 59.999999);

SELECT make_time(23, 59, CAST(59.999999 AS DECIMAL(8, 6)));

SELECT make_time(12, 30, CAST(45.123456 AS DECIMAL(8, 6)));

SELECT make_time(1, 1, CAST(59.9999994 AS DECIMAL(10, 7)));

SELECT make_time(1, 1, CAST(3.1234565 AS DECIMAL(10, 7)));

SELECT make_time(0, 0, -CAST(0.0000001 AS DECIMAL(10, 7)));

SELECT make_time(NULL, 18, 19.87);

SELECT make_time(1, NULL, 19.87);

SELECT make_time(1, 18, NULL);

SELECT make_time('6', '30', '45.5');

SELECT make_time(1, 1, '1.1234567');

SELECT make_time(CAST(1 AS BIGINT), CAST(2 AS BIGINT), CAST(3.5 AS DOUBLE));

SELECT make_time(CAST(1 AS TINYINT), CAST(2 AS SMALLINT), CAST(3 AS BIGINT));

SELECT make_time(CAST(1 AS BIGINT), 2, CAST(3.25 AS FLOAT));

SELECT make_time(CAST(1.9 AS DOUBLE), 1, 1);

SELECT make_time(1, CAST(1.9 AS DOUBLE), 1);

SELECT make_time(true, 0, 0);

SELECT arrow_typeof(make_time(1, 18, 19.87));

SELECT make_time(-1, 18, 19.87);

SELECT make_time(24, 18, 19.87);

SELECT make_time(25, 0, 0);

SELECT make_time(1, 60, 19.87);

SELECT make_time(0, 60, 0);

SELECT make_time(0, -1, 0);

SELECT make_time(1, 18, 60.0);

SELECT make_time(1, 18, CAST(60.0 AS DECIMAL(3, 1)));

SELECT make_time(0, 0, 100.5);

SELECT make_time(0, 0, CAST(100.5 AS DECIMAL(4, 1)));

SELECT make_time(24, 0, 60);

SELECT make_time(1, 60, 60);

SELECT make_time(-1, 0, 60);

SELECT make_time(0, 0, 2147483647);

SELECT make_time(24, 0, -1);

SELECT make_time(0, 0, -1);

SELECT make_time(0, 0, 2147483648);

SELECT make_time(24, 0, 4294967297.5);

SELECT make_time(1, 1, -0.5);

SELECT make_time(1, 1, -CAST(0.5 AS DECIMAL(2, 1)));

SELECT make_time(1, 1, CAST(59.9999995 AS DECIMAL(10, 7)));

SELECT make_time(1, 18, 9999999999.999999);

SELECT make_time(1, 18, CAST(9999999999.999999 AS DECIMAL(16, 6)));

SELECT make_time(1, 18, -999999999.999999);

SELECT make_time(1, 18, -CAST(999999999.999999 AS DECIMAL(15, 6)));

SELECT make_time(1, 18, 4294967297.999999);

SELECT make_time(1, 18, CAST(4294967297.999999 AS DECIMAL(16, 6)));

CREATE TEMPORARY VIEW make_time_t AS VALUES
  (1, 18, 19.87),
  (NULL, 0, 0.0),
  (1, NULL, 2.5),
  (1, 2, NULL),
  (23, 59, 59.5);

SELECT make_time(col1, col2, col3) FROM make_time_t;

DROP VIEW make_time_t;

CREATE TEMPORARY VIEW make_time_null_t AS VALUES
  (CAST(NULL AS INT), 60, CAST(60 AS DECIMAL(16, 6))),
  (24, CAST(NULL AS INT), -CAST(0.5 AS DECIMAL(16, 6))),
  (24, 60, CAST(NULL AS DECIMAL(16, 6))),
  (1, 2, CAST(3 AS DECIMAL(16, 6)));

SELECT make_time(col1, col2, col3) FROM make_time_null_t;

DROP VIEW make_time_null_t;

SELECT make_time(1, 2, c) FROM (VALUES (CAST(3 AS INT)), (CAST(59 AS INT)), (CAST(NULL AS INT))) AS t(c);

SELECT make_time(1, 2, c) FROM (VALUES (CAST(3 AS BIGINT)), (CAST(59 AS BIGINT))) AS t(c);

SELECT make_time(1, 2, c) FROM (VALUES (CAST(3.5 AS DECIMAL(4, 2))), (CAST(59.25 AS DECIMAL(4, 2)))) AS t(c);

SELECT make_time(1, 2, c) FROM (VALUES (CAST(3.1234567 AS DECIMAL(20, 7))), (CAST(59.9999994 AS DECIMAL(20, 7)))) AS t(c);

SELECT make_time(1, 2, c) FROM (VALUES (CAST(3.5 AS DOUBLE)), (CAST(59.25 AS DOUBLE))) AS t(c);

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT make_time(1, 18, CAST(19.87 AS DECIMAL(4, 2)));

SET spark.sql.session.timeZone=UTC;

SET spark.sql.ansi.enabled=true;

SELECT make_time(CAST(4294967297 AS BIGINT), 0, 0);

SELECT make_time(0, CAST(4294967297 AS BIGINT), 0);

SELECT make_time(1, 1, 'abc');

SELECT make_time('abc', 1, 1);

SELECT make_time('1.9', 1, 1);

SELECT make_time(1, 1, CAST(12345678901.5 AS DECIMAL(12, 1)));

SELECT make_time(1, 1, CAST(99999999999 AS BIGINT));

SELECT make_time(25, 0, 0);

SELECT make_time(0, -1, 0);

SELECT make_time(0, 0, CAST(100.5 AS DECIMAL(4, 1)));

SELECT make_time(0, 0, 2147483648);

SELECT make_time(13, 2, CAST(23.5 AS DECIMAL(3, 1)));

SET spark.sql.ansi.enabled=false;
