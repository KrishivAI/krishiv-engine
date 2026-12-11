--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT least(CAST(10 AS int), CAST(9 AS int), CAST(2 AS int), CAST(4 AS int), CAST(3 AS int));

SELECT least(CAST(NULL AS int), CAST(2 AS int), CAST(NULL AS int)), least(CAST(3 AS int), CAST(NULL AS int), CAST(1 AS int)), least(CAST(NULL AS int), CAST(NULL AS int));

SELECT least(NULL, NULL);

SELECT least(-CAST(1 AS tinyint), CAST(2 AS bigint));

SELECT arrow_typeof(least(-CAST(1 AS tinyint), CAST(2 AS bigint)));

SELECT least(CAST(3 AS int), CAST(2.5 AS double));

SELECT least(CAST('NaN' AS double), CAST('Infinity' AS double)), least(CAST('NaN' AS double), CAST(1 AS double)), least(CAST('NaN' AS double), CAST(NULL AS double)), least(CAST('-Infinity' AS double), CAST('NaN' AS double));

SELECT least(CAST('NaN' AS float), CAST(1 AS float));

SELECT CAST(least(CAST('-0.0' AS double), CAST(0.0 AS double)) AS STRING) LIKE '-%', CAST(least(CAST(0.0 AS double), CAST('-0.0' AS double)) AS STRING) LIKE '-%';

SELECT least(CAST(1.5 AS decimal(2,1)), CAST(2 AS int));

SELECT arrow_typeof(least(CAST(1.5 AS decimal(2,1)), CAST(2 AS int)));

SELECT least(CAST(1.25 AS decimal(3,2)), CAST(1.3 AS decimal(2,1)), CAST(NULL AS decimal(10,0)));

SELECT least(CAST(1.5 AS decimal(2,1)), CAST(0.5 AS double));

SELECT least('abc', 'abd', 'ab'), least('b', NULL, 'a'), least('', 'a');

SELECT least(true, false);

SELECT least(X'01', X'0102');

SELECT least(DATE '2024-01-01', DATE '2023-12-31', CAST(NULL AS date));

SELECT least(DATE '2024-01-01', TIMESTAMP '2023-01-01 10:00:00');

SELECT least(array(1, 2), array(1, 2, 3)), least(array(1, NULL), array(1, 0));

SELECT least(array(CAST('NaN' AS double)), array(CAST(1 AS double)));

SELECT least(named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3));

SELECT least(named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', CAST(NULL AS int)));

CREATE TEMPORARY VIEW t AS VALUES
  (CAST(1 AS int), CAST(2 AS int), CAST('NaN' AS double), CAST(1 AS double), 'b'),
  (CAST(5 AS int), CAST(NULL AS int), -CAST(1 AS double), CAST(NULL AS double), 'a'),
  (CAST(NULL AS int), CAST(NULL AS int), CAST(NULL AS double), CAST(NULL AS double), NULL),
  (CAST(NULL AS int), CAST(7 AS int), CAST('Infinity' AS double), CAST('NaN' AS double), 'c');

SELECT least(col1, col2), least(col1, CAST(3 AS int), col2), least(col3, col4), least(col3, CAST(0 AS double)), least(col5, 'b') FROM t;

SELECT least(CAST(3 AS int), col1), least(CAST(NULL AS int), col1), least(CAST(NULL AS int), col1, col2), least(CAST(0 AS double), col3) FROM t;

DROP VIEW t;

SELECT least(CAST(1 AS int));

SELECT least();

SELECT least(CAST(1 AS int), '2');

SELECT least(CAST(1 AS int), true);

SELECT least(map(CAST(1 AS int), CAST(2 AS int)), map(CAST(1 AS int), CAST(3 AS int)));

SELECT least(make_interval(1), make_interval(2));

SELECT least(array(make_interval(1)), array(make_interval(2)));

SELECT arrow_typeof(least(CAST(1 AS int), CAST(2.5 AS float)));

SET spark.sql.ansi.enabled=true;

SELECT arrow_typeof(least(CAST(1 AS int), CAST(2.5 AS float)));

SELECT least(CAST(3 AS bigint), CAST(2.5 AS float));

SET spark.sql.ansi.enabled=false;
