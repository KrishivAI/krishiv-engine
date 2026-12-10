--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT CAST(CAST(0 AS TINYINT) AS timestamp);

SELECT CAST(CAST(1 AS TINYINT) AS timestamp);

SELECT CAST(CAST(-1 AS TINYINT) AS timestamp);

SELECT CAST(CAST(0 AS SMALLINT) AS timestamp);

SELECT CAST(CAST(3600 AS SMALLINT) AS timestamp);

SELECT CAST(CAST(0 AS INT) AS timestamp);

SELECT CAST(CAST(1704067200 AS INT) AS timestamp);

SELECT CAST(CAST(0 AS bigint) AS timestamp);

SELECT CAST(CAST(1704067200 AS bigint) AS timestamp);

SELECT CAST(CAST(NULL AS TINYINT) AS timestamp);

SELECT CAST(CAST(NULL AS SMALLINT) AS timestamp);

SELECT CAST(CAST(NULL AS INT) AS timestamp);

SELECT CAST(CAST(NULL AS bigint) AS timestamp);

SELECT CAST(NULL AS timestamp);

SELECT CAST(CAST(127 AS TINYINT) AS timestamp);

SELECT CAST(CAST(-128 AS TINYINT) AS timestamp);

SELECT CAST(CAST(32767 AS SMALLINT) AS timestamp);

SELECT CAST(CAST(-32768 AS SMALLINT) AS timestamp);

SELECT CAST(-CAST(86400 AS bigint) AS timestamp);

SELECT CAST('2024-01-01' AS timestamp);

SELECT CAST(100 AS interval);

SELECT CAST(CAST(100 AS bigint) AS timestamp_ntz);

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT CAST(CAST(0 AS bigint) AS timestamp);

SELECT CAST(CAST(1704067200 AS bigint) AS timestamp);

SET spark.sql.session.timeZone=America/Phoenix;

SELECT CAST(CAST(0 AS bigint) AS timestamp);

SELECT CAST(CAST(1704067200 AS bigint) AS timestamp);

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT CAST(CAST(1710054000 AS bigint) AS timestamp);

SELECT CAST(CAST(1710057600 AS bigint) AS timestamp);

SET spark.sql.session.timeZone=America/Phoenix;

SELECT CAST(CAST(1710054000 AS bigint) AS timestamp);

SELECT CAST(CAST(1710057600 AS bigint) AS timestamp);

SET spark.sql.session.timeZone=UTC;

CREATE TEMPORARY VIEW int_test AS SELECT
    CAST(col1 AS TINYINT) as i8_col,
    CAST(col2 AS SMALLINT) as i16_col,
    CAST(col3 AS INT) as i32_col,
    CAST(col4 AS bigint) as i64_col
FROM (VALUES
    (NULL, NULL, NULL, NULL),
    (-128, -32768, -2147483648, -86400),
    (127, 32767, 2147483647, 86400),
    (100, 3600, 1710054000, 1710054000)
);

SELECT CAST(i8_col AS timestamp), CAST(i16_col AS timestamp), CAST(i32_col AS timestamp), CAST(i64_col AS timestamp) FROM int_test;

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT CAST(i8_col AS timestamp), CAST(i16_col AS timestamp), CAST(i32_col AS timestamp), CAST(i64_col AS timestamp) FROM int_test;

SET spark.sql.session.timeZone=America/Phoenix;

SELECT CAST(i8_col AS timestamp), CAST(i16_col AS timestamp), CAST(i32_col AS timestamp), CAST(i64_col AS timestamp) FROM int_test;

SET spark.sql.session.timeZone=UTC;

DROP VIEW int_test;
