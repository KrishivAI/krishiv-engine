--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT make_date(CAST(2013 AS int), CAST(7 AS int), CAST(15 AS int));

SELECT arrow_typeof(make_date(CAST(2013 AS int), CAST(7 AS int), CAST(15 AS int)));

SELECT make_date(CAST(2019 AS int), CAST(7 AS int), NULL), make_date(NULL, CAST(7 AS int), CAST(1 AS int)),
  make_date(CAST(2019 AS int), CAST(NULL AS int), CAST(1 AS int)), make_date(CAST(2024 AS int), CAST(13 AS int), NULL);

SELECT make_date(2024, 2, 29), make_date(2000, 2, 29), make_date(1970, 1, 1);

SELECT make_date(2023, 2, 29), make_date(1900, 2, 29), make_date(2023, 2, 30),
  make_date(2023, 4, 31), make_date(2023, 13, 1), make_date(2023, 0, 1),
  make_date(2023, 6, 0), make_date(2023, 6, 32), make_date(1000000000, 1, 1),
  make_date(-1000000000, 1, 1);

SELECT unix_date(make_date(0, 1, 1)), unix_date(make_date(-1, 1, 1)),
  unix_date(make_date(300000, 6, 15)), unix_date(make_date(300000, 2, 29)),
  unix_date(make_date(5881580, 7, 11)), unix_date(make_date(-5877641, 6, 23));

SELECT make_date(5881580, 7, 12);

SELECT make_date(-5877641, 6, 22);

SELECT make_date(999999999, 12, 31);

CREATE TEMPORARY VIEW ymd AS VALUES
  (2024, 1, 31),
  (2023, 2, 29),
  (NULL, 1, 1),
  (2020, 2, 29),
  (2024, NULL, 1),
  (2024, 13, 1);

SELECT make_date(CAST(col1 AS int), CAST(col2 AS int), CAST(col3 AS int)) FROM ymd;

SELECT make_date(CAST(col1 AS int), 2, 29) FROM ymd;

SELECT make_date(CAST(24 AS TINYINT), CAST(1 AS SMALLINT), CAST(1 AS BIGINT));

SELECT make_date(CAST(2024.7 AS DOUBLE), CAST(1.9 AS DOUBLE), 1) AS d1, make_date(CAST(2024.7 AS DECIMAL(5, 1)), CAST(1.9 AS DECIMAL(2, 1)), 1) AS d2;

SELECT make_date('2024', '2', '3');

SELECT make_date('abc', '2', '3');

SELECT make_date('2024.7', '1', '1');

SELECT make_date(3000000000, 1, 1);

SELECT CAST(make_date(CAST('NaN' AS DOUBLE), 1, 1) AS STRING);

SELECT make_date(CAST('Infinity' AS DOUBLE), 1, 1);

SELECT make_date(CAST(1e10 AS DOUBLE), 1, 1);

SELECT make_date(CAST(4294969320 AS DECIMAL(20,0)), 1, 1);

SELECT make_date(CAST(99999999999 AS DECIMAL(20,0)), 1, 1);

SELECT make_date(true, 1, 1);

SET spark.sql.ansi.enabled=true;

SELECT make_date(2024, 2, 29);

SELECT make_date(2019, 7, NULL);

SELECT make_date(2024, 13, NULL), make_date(NULL, 13, 40);

SELECT make_date(2023, 2, 29);

SELECT make_date(2023, 4, 31);

SELECT make_date(2023, 2, 30);

SELECT make_date(2023, 13, 40);

SELECT make_date(2023, 6, 0);

SELECT make_date(1000000000, 13, 40);

SELECT make_date(-1000000000, 1, 1);

SELECT make_date(CAST(col1 AS int), CAST(col2 AS int), CAST(col3 AS int)) FROM ymd;

SELECT make_date(5881580, 7, 12);

SELECT make_date(CAST(col1 AS int), CAST(col2 AS int), CAST(col3 AS int)) FROM ymd WHERE col1 IS NULL OR col2 IS NULL;

SELECT make_date(3000000000, 1, 1);

SET spark.sql.ansi.enabled=false;

DROP VIEW ymd;
