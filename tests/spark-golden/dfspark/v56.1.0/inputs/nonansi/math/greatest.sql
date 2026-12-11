--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT greatest(CAST(10 AS int), CAST(9 AS int), CAST(2 AS int), CAST(4 AS int), CAST(3 AS int));

SELECT greatest(CAST(1 AS int), CAST(NULL AS int), CAST(3 AS int)), greatest(CAST(NULL AS int), CAST(2 AS int)), greatest(CAST(NULL AS int), CAST(NULL AS int));

SELECT greatest(NULL, NULL);

SELECT greatest(CAST(1 AS tinyint), CAST(2 AS smallint));

SELECT arrow_typeof(greatest(CAST(1 AS tinyint), CAST(2 AS smallint)));

SELECT greatest(CAST(1 AS int), CAST(3000000000 AS bigint));

SELECT greatest(CAST(1 AS int), CAST(2.5 AS double));

SELECT arrow_typeof(greatest(CAST(1 AS int), CAST(2.5 AS double)));

SELECT greatest(CAST('NaN' AS double), CAST('Infinity' AS double)), greatest(CAST(1 AS double), CAST('NaN' AS double)), greatest(CAST('-Infinity' AS double), CAST(NULL AS double));

SELECT greatest(CAST('NaN' AS float), CAST(1 AS float));

SELECT CAST(greatest(CAST('-0.0' AS double), CAST(0.0 AS double)) AS STRING) LIKE '-%', CAST(greatest(CAST(0.0 AS double), CAST('-0.0' AS double)) AS STRING) LIKE '-%';

SELECT greatest(CAST(1.5 AS decimal(2,1)), CAST(2 AS int));

SELECT arrow_typeof(greatest(CAST(1.5 AS decimal(2,1)), CAST(2 AS int)));

SELECT arrow_typeof(greatest(CAST(1 AS decimal(5,2)), CAST(1 AS bigint)));

SELECT arrow_typeof(greatest(CAST(1 AS decimal(38,10)), CAST(1 AS decimal(38,0))));

SELECT greatest(CAST(1.5 AS decimal(38,10)), CAST(1 AS decimal(38,0)));

SELECT greatest(CAST(1 AS decimal(38,10)), CAST('12345678901234567890123456789' AS decimal(38,0)));

SELECT greatest(CAST(1.5 AS decimal(2,1)), CAST(2.5 AS double));

SELECT arrow_typeof(greatest(CAST(1.5 AS decimal(2,1)), CAST(2.5 AS double)));

SELECT greatest('abc', 'abd', 'ab'), greatest('a', 'b', NULL), greatest('', 'a');

SELECT greatest(true, false);

SELECT greatest(X'01', X'0102');

SELECT greatest(DATE '2024-01-01', DATE '2023-12-31', CAST(NULL AS date));

SELECT greatest(DATE '2024-01-01', TIMESTAMP '2023-01-01 10:00:00');

SELECT greatest(TIMESTAMP '2024-01-01 10:00:00', TIMESTAMP '2024-01-01 10:00:01');

SELECT greatest(array(1, 2), array(1, 2, 3)), greatest(array(1, NULL), array(1, 0));

SELECT greatest(array(1), array(CAST(1.5 AS double)));

SELECT greatest(array(CAST('NaN' AS double)), array(CAST(1 AS double)));

SELECT greatest(named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3));

CREATE TEMPORARY VIEW t AS VALUES
  (CAST(1 AS int), CAST(2 AS int), CAST('NaN' AS double), CAST(1 AS double), 'b'),
  (CAST(5 AS int), CAST(NULL AS int), -CAST(1 AS double), CAST(NULL AS double), 'a'),
  (CAST(NULL AS int), CAST(NULL AS int), CAST(NULL AS double), CAST(NULL AS double), NULL),
  (CAST(NULL AS int), CAST(7 AS int), CAST('Infinity' AS double), CAST('NaN' AS double), 'c');

SELECT greatest(col1, col2), greatest(col1, CAST(3 AS int), col2), greatest(col3, col4), greatest(col3, CAST(0 AS double)), greatest(col5, 'b') FROM t;

SELECT greatest(CAST(3 AS int), col1), greatest(CAST(NULL AS int), col1), greatest(CAST(NULL AS int), col1, col2), greatest(CAST(0 AS double), col3) FROM t;

DROP VIEW t;

SELECT greatest(CAST(1 AS int));

SELECT greatest();

SELECT greatest(CAST(1 AS int), 'a');

SELECT greatest(DATE '2024-01-01', '2025-01-01');

SELECT greatest(true, CAST(1 AS int));

SELECT greatest(array(1), CAST(1 AS int));

SELECT greatest(named_struct('a', 1), named_struct('b', 1));

SELECT greatest(map(CAST(1 AS int), CAST(2 AS int)), map(CAST(1 AS int), CAST(3 AS int)));

SELECT greatest(make_interval(1), make_interval(2));

SELECT greatest(array(make_interval(1)), array(make_interval(2)));

SELECT arrow_typeof(greatest(CAST(1 AS int), CAST(2.5 AS float)));

SET spark.sql.ansi.enabled=true;

SELECT arrow_typeof(greatest(CAST(1 AS int), CAST(2.5 AS float)));

SELECT greatest(CAST(1 AS bigint), CAST(2.5 AS float));

SET spark.sql.ansi.enabled=false;
