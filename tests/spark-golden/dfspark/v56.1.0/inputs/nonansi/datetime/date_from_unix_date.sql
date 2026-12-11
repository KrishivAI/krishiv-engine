--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT date_from_unix_date(0), date_from_unix_date(1000), date_from_unix_date(NULL);

SELECT date_from_unix_date(-1);

SELECT date_from_unix_date(1), date_from_unix_date(20), date_from_unix_date(300), date_from_unix_date(18600);

SELECT date_from_unix_date(1), date_from_unix_date(18993), date_from_unix_date(-25567),
  date_from_unix_date(-719162), date_from_unix_date(2932896);

SELECT unix_date(date_from_unix_date(2147483647)) = 2147483647,
  unix_date(date_from_unix_date(-2147483648)) = -2147483648;

SELECT date_from_unix_date(CAST(100 AS TINYINT));

SELECT date_from_unix_date(CAST(1000 AS BIGINT));

SET spark.sql.ansi.enabled=true;

SELECT date_from_unix_date(2147483648);

SET spark.sql.ansi.enabled=false;

SELECT date_from_unix_date(CAST(1.7 AS DOUBLE)), date_from_unix_date(-CAST(1.7 AS DOUBLE));

SELECT date_from_unix_date(CAST(1.7 AS DECIMAL(2, 1))), date_from_unix_date(-CAST(1.7 AS DECIMAL(2, 1)));

SELECT date_from_unix_date(CAST(1.7 AS FLOAT));

SELECT date_from_unix_date('100');

SET spark.sql.ansi.enabled=true;

SELECT date_from_unix_date('abc');

SET spark.sql.ansi.enabled=false;

SELECT date_from_unix_date(true);

SELECT arrow_typeof(date_from_unix_date(0));

SELECT unix_date(date_from_unix_date(12345)) = 12345;

CREATE TEMPORARY VIEW date_from_unix_date_t AS VALUES
  (CAST(0 AS INT)), (CAST(1000 AS INT)), (CAST(NULL AS INT)), (-CAST(365 AS INT)), (CAST(1 AS INT)), (CAST(18993 AS INT)),
  (-CAST(25567 AS INT)), (-CAST(719162 AS INT)), (CAST(2932896 AS INT)), (CAST(20 AS INT)), (CAST(300 AS INT));

SELECT date_from_unix_date(col1) FROM date_from_unix_date_t;

SELECT unix_date(date_from_unix_date(col1)) = col1
FROM (VALUES (CAST(-2147483648 AS INT)), (CAST(2147483647 AS INT))) AS t(col1);

SELECT date_from_unix_date(col1) FROM (VALUES ('100'), ('-1'), (NULL)) AS t(col1);

SELECT date_from_unix_date(col1) FROM (VALUES (CAST(1.7 AS DOUBLE)), (-CAST(1.7 AS DOUBLE)), (CAST(NULL AS DOUBLE))) AS t(col1);

DROP VIEW date_from_unix_date_t;
