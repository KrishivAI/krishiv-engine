--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bround(CAST(2.5 AS decimal(2,1)), CAST(0 AS int)), arrow_typeof(bround(CAST(2.5 AS decimal(2,1)), CAST(0 AS int)));

SELECT bround(CAST(25 AS int), -1), arrow_typeof(bround(CAST(25 AS int), -1));

SELECT bround(CAST(2.5 AS double)), bround(CAST(3.5 AS double));

SELECT bround(25, -1), bround(35, -1), bround(-25, -1), bround(-35, -1), bround(26, -1), bround(-24, -1);

SELECT bround(CAST(525 AS smallint), -1), bround(CAST(525 AS bigint), -3), bround(CAST(25 AS tinyint), -2),
  arrow_typeof(bround(CAST(525 AS smallint), -1)), arrow_typeof(bround(CAST(525 AS bigint), -3)), arrow_typeof(bround(CAST(25 AS tinyint), -2));

SELECT bround(42, 2), bround(CAST(25 AS tinyint), -3), bround(9223372036854775807, -40);

SELECT bround(CAST(2147483647 AS INT), -1), bround(CAST(-128 AS TINYINT), -1), bround(CAST(32767 AS SMALLINT), -1),
  bround(CAST(-9223372036854775808 AS BIGINT), -1);

SELECT bround(CAST(45.00 AS decimal(4,2)), -1), bround(-CAST(0.35 AS decimal(2,2)), 1), bround(CAST(0.125 AS decimal(4,3)), 2),
  bround(CAST(1.25 AS decimal(3,2)), 5);

SELECT arrow_typeof(bround(CAST(45.00 AS decimal(4,2)), -1)), arrow_typeof(bround(-CAST(0.35 AS decimal(2,2)), 1)),
  arrow_typeof(bround(CAST(0.125 AS decimal(4,3)), 2)), arrow_typeof(bround(CAST(1.25 AS decimal(3,2)), 5));

SELECT bround(CAST(5.5 AS decimal(2,1)), -3), arrow_typeof(bround(CAST(5.5 AS decimal(2,1)), -3));

SELECT bround(CAST('99999999999999999999999999999999999999' AS decimal(38,0)), 0),
  arrow_typeof(bround(CAST('99999999999999999999999999999999999999' AS decimal(38,0)), 0));

SELECT bround(CAST('99999999999999999999999999999999999999' AS decimal(38,0)), -1);

SELECT bround(CAST(0.5 AS double), 0), bround(CAST(1.5 AS double), 0), bround(-CAST(2.5 AS double), 0), bround(-CAST(0.35 AS double), 1),
  bround(CAST(0.125 AS double), 2), bround(CAST(2.675 AS double), 2);

SELECT bround(CAST(25.0 AS double), -1), bround(CAST(35.0 AS double), -1), bround(CAST(123.456 AS double), 400), bround(CAST(123.456 AS double), -400);

SELECT CAST(bround(-CAST(0.4 AS double), 0) AS STRING);

SELECT bround(CAST(3.1415 AS float), 4), bround(CAST(3.1415 AS float), 3), arrow_typeof(bround(CAST(3.1415 AS float), 4));

SELECT bround(CAST('NaN' AS double), 1), bround(CAST('Infinity' AS double), 1), bround(CAST('-Infinity' AS double), 1);

SELECT bround(CAST(NULL AS int), -1), bround(CAST(NULL AS double), 1), bround(CAST(2.5 AS double), NULL);

SELECT bround(col1, 0) FROM VALUES (CAST(0.5 AS double)), (CAST(1.5 AS double)), (CAST(2.5 AS double)), (-CAST(2.5 AS double)), (CAST(NULL AS double));

SELECT bround(col1, -1) FROM VALUES (15), (25), (-15), (-25), (NULL);

SELECT bround(col1, 1) FROM VALUES (CAST(0.25 AS decimal(3,2))), (CAST(0.35 AS decimal(3,2))), (-CAST(0.25 AS decimal(3,2))), (CAST(NULL AS decimal(3,2)));

SELECT bround(CAST(2.25 AS decimal(3,2)), CAST(1 AS bigint)) AS a, bround(CAST(2.25 AS decimal(3,2)), 1 + 0) AS b, bround(CAST(2.25 AS decimal(3,2)), CAST(1 AS INT)) AS c;

SELECT arrow_typeof(bround(CAST(2.25 AS decimal(3,2)), CAST(1 AS bigint))) AS a, arrow_typeof(bround(CAST(2.25 AS decimal(3,2)), 1 + 0)) AS b,
  arrow_typeof(bround(CAST(2.25 AS decimal(3,2)), CAST(1 AS INT))) AS c, arrow_typeof(bround(col1, CAST(1 AS bigint))) AS d
FROM VALUES (CAST(2.25 AS decimal(3,2)));

SELECT bround(CAST(999999999 AS DECIMAL(9, 0)), -1), arrow_typeof(bround(CAST(999999999 AS DECIMAL(9, 0)), -1));

SELECT bround('2.5', 0), arrow_typeof(bround('2.5', 0)), bround('abc', 0);

SELECT bround(col1, 1), bround(CAST(col1 AS STRING), 1), bround(CAST(col1 AS STRING), 1)
FROM VALUES ('0.25'), ('abc'), (NULL);

SELECT bround(CAST(CAST(25 AS INT) AS INT), -1),
  arrow_typeof(bround(CAST(CAST(25 AS INT) AS INT), -1));

SELECT r FROM (SELECT bround(col1, CAST(1 AS bigint)) AS r FROM VALUES (CAST(2.25 AS decimal(3,2))), (CAST(2.35 AS decimal(3,2)))) WHERE r > 2.3;

SELECT bround(NULL, 1), arrow_typeof(bround(NULL, 1));

SELECT bround(col1, col2) FROM VALUES (CAST(2.5 AS decimal(2,1)), 0);

SET spark.sql.ansi.enabled=true;

SELECT bround(CAST(2147483647 AS INT), -1);

SELECT bround(CAST(-128 AS TINYINT), -1);

SELECT bround('abc', 0);

SELECT bround(25, -1);

SET spark.sql.ansi.enabled=false;
