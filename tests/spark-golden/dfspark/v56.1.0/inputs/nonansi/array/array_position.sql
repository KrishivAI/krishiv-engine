--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array_position(array(1, 2, 3, 4), 3);

SELECT array_position(array(1, 2, 3, 4), 5);

SELECT array_position(array('a', 'b', 'c'), 'b');

SELECT array_position(array(1, 2, NULL, 3), 3);

SELECT array_position(array(1, 2, NULL, 3), 5);

SELECT array_position(array(1, 2, 1, 3), 1);

SELECT array_position(array(1, 2, 3), CAST(NULL AS INT));

SELECT array_position(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_position(array(1, 2, 3), NULL);

SELECT array_position(array(1, NULL), CAST(NULL AS BIGINT));

SELECT array_position(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_position(NULL, 1);

SELECT array_position(NULL, NULL);

SELECT array_position(array(), NULL);

SELECT array_position(array(NULL), NULL);

SELECT array_position(1, 1);

SELECT array_position('abc', 'a');

SELECT arrow_typeof(array_position(array(1, 2, 3), 2));

SELECT array_position(array(312, 773, 708, 708), 708);

SELECT array_position(array(312, 773, 708, 708), 414);

SELECT array_position(array(NULL, ''), '');

SELECT array_position(array(NULL, ''), 'a');

SELECT array_position(array(NULL), 1L);

SELECT array_position(CAST(NULL AS ARRAY<STRING>), '');

SELECT array_position(array(1, NULL), array(1, NULL)[1]);

SELECT array_position(array(), 1);

SELECT array_position(array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST('NaN' AS DOUBLE));

SELECT array_position(array(CAST('NaN' AS FLOAT), CAST(1.0 AS FLOAT)), CAST('NaN' AS FLOAT));

SELECT array_position(array(true, false), false);

SELECT array_position(array(CAST(1.5 AS DECIMAL(3,1)), CAST(2.5 AS DECIMAL(3,1))), CAST(2.5 AS DECIMAL(3,1)));

SELECT array_position(array(DATE '2020-01-01', DATE '2021-01-01'), DATE '2021-01-01');

SELECT array_position(array(X'01', X'02'), X'02');

SELECT array_position(array(array(1, 2), array(3)), array(3));

SELECT array_position(array(array(1, 2), array(3, 4)), array(1, 2));

SELECT array_position(array(array(5, 6), array(2, 1)), array(1, 2));

SELECT array_position(array(array(1, 2), array(1, NULL)), array(1, NULL));

SELECT array_position(array(named_struct('a', 1, 'b', CAST(NULL AS INT))), named_struct('a', 1, 'b', CAST(NULL AS INT)));

SELECT array_position(array(CAST(1 AS INT), CAST(2 AS INT), CAST(3 AS INT)), 2L);

SELECT array_position(array(1, 2, 3), CAST(2.0 AS DOUBLE));

SELECT array_position(array(CAST(1 AS INT)), CAST(1.23 AS DOUBLE));

SELECT array_position(array(CAST(1 AS INT)), CAST(1.0 AS DOUBLE));

SELECT array_position(array(CAST(1 AS DOUBLE)), CAST(1 AS INT));

SELECT array_position(array(CAST(1 AS FLOAT)), 1L);

SELECT array_position(array(array(CAST(1 AS INT))), array(CAST(1.0 AS DOUBLE)));

SELECT array_position(array(CAST(1 AS INT)), CAST(1 AS DECIMAL(38,2)));

SELECT array_position(array(CAST(1 AS DECIMAL(12,2))), CAST(1 AS INT));

SELECT array_position(array(CAST(1 AS DECIMAL(3,0))), CAST(1 AS TINYINT));

SELECT array_position(array(CAST(1 AS INT)), CAST(1 AS DECIMAL(10,2)));

SELECT array_position(array(CAST(1 AS DECIMAL(12,2))), CAST(1 AS BIGINT));

SELECT array_position(array(CAST(1 AS DECIMAL(3,1))), CAST(1 AS DECIMAL(4,2)));

SELECT array_position(array(CAST(1 AS DECIMAL(5,1))), CAST(1.0 AS DOUBLE));

SELECT array_position(array(CAST(1.0 AS DOUBLE)), CAST(1 AS DECIMAL(5,1)));

SELECT array_position(array(1), '1');

SELECT array_position(array('1'), CAST(1 AS INT));

SELECT array_position(array(1), CAST(NULL AS STRING));

SELECT array_position(array(array(1)), array('1'));

SELECT array_position(array(true), 1);

SELECT array_position(array(X'01'), '1');

SELECT array_position(array(DATE '2020-01-01'), '2020-01-01');

SELECT array_position(array('a', 'b'), CAST('b' AS STRING)), array_position(array(CAST('a' AS STRING), CAST('b' AS STRING)), 'b');

SELECT array_position(CAST(array(CAST('-0.0' AS DOUBLE), CAST(1.0 AS DOUBLE)) AS ARRAY<DOUBLE>), CAST(CAST(0.0 AS DOUBLE) AS DOUBLE));

SELECT array_position(CAST(array(array(CAST('-0.0' AS DOUBLE))) AS ARRAY<ARRAY<DOUBLE>>), CAST(array(CAST(0.0 AS DOUBLE)) AS ARRAY<DOUBLE>)), array_position(CAST(array(named_struct('a', CAST('-0.0' AS DOUBLE))) AS ARRAY<STRUCT<`a`: DOUBLE>>), CAST(named_struct('a', CAST(0.0 AS DOUBLE)) AS STRUCT<`a`: DOUBLE>));

SELECT array_position(array(DATE '2020-01-01'), TIMESTAMP '2020-01-01 00:00:00');

SELECT array_position(array(TIMESTAMP '2020-01-01 00:00:00'), DATE '2020-01-01');

SELECT array_position(array(named_struct('a', 1)), named_struct('A', 1));

SELECT array_position(array(named_struct('a', 1)), named_struct('a', CAST(1.5 AS DOUBLE)));

SELECT array_position(array(named_struct('a', 1, 'b', CAST(NULL AS BIGINT))), named_struct('a', 1, 'b', 2L));

SELECT array_position(array(named_struct('a', 1, 'b', 'x')), named_struct('b', 'x', 'a', 1));

SELECT array_position(array(map(1, 2)), map(1, 2));

SELECT array_position(array(named_struct('m', map(1, 2))), named_struct('m', map(1, 2)));

SELECT array_position(array(array(map(1, 2))), array(map(1, 2)));

SELECT array_position(array(map(CAST(1 AS INT), CAST(1 AS INT))), map(1L, 1L));

SELECT array_position(array(map(DATE '2020-01-01', CAST(1 AS INT))), map(CAST('2020-01-01 00:00:00' AS TIMESTAMP), CAST(1 AS INT)));

SELECT array_position(array(map(CAST(1 AS INT), DATE '2020-01-01')), map(CAST(1 AS INT), CAST('2020-01-01 00:00:00' AS TIMESTAMP)));

SELECT array_position(array(make_dt_interval(1)), 'x');

SELECT array_position(array(make_time(1, 2, 3)), 'x');

SELECT array_position(array(named_struct('a b', CAST(NULL AS INT))), 'x');

SELECT array_position(array(make_interval(1)), make_interval(2));

SELECT array_position(array(array(make_interval(1))), array(make_interval(2)));

SELECT array_position(array(CAST('-0.0' AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST(0.0 AS DOUBLE));

SELECT array_position(array(CAST(0.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST('-0.0' AS DOUBLE));

SELECT array_position(array(CAST(1.0 AS DOUBLE), CAST('-0.0' AS DOUBLE)), CAST(0.0 AS DOUBLE));

SELECT array_position(array(CAST('-0.0' AS FLOAT), CAST(1.0 AS FLOAT)), CAST(0.0 AS FLOAT));

SELECT array_position(array(array(CAST('NaN' AS DOUBLE)), array(CAST(1.0 AS DOUBLE))), array(CAST('NaN' AS DOUBLE)));

SELECT array_position(array(array(CAST('-0.0' AS DOUBLE)), array(CAST(1.0 AS DOUBLE))), array(CAST(0.0 AS DOUBLE)));

SELECT array_position(array(array(CAST('-0.0' AS FLOAT)), array(CAST(1.0 AS FLOAT))), array(CAST(0.0 AS FLOAT)));

SELECT array_position(array(named_struct('a', CAST('NaN' AS DOUBLE)), named_struct('a', CAST(1.0 AS DOUBLE))), named_struct('a', CAST('NaN' AS DOUBLE)));

SELECT array_position(array(named_struct('a', CAST('-0.0' AS DOUBLE)), named_struct('a', CAST(1.0 AS DOUBLE))), named_struct('a', CAST(0.0 AS DOUBLE)));

SELECT array_position(array(array(1, CAST(NULL AS INT)), array(1, 2)), array(1, CAST(NULL AS INT)));

SELECT array_position(array(array(CAST(NULL AS INT)), array(1)), array(CAST(NULL AS INT)));

SELECT array_position(array(named_struct('a', CAST(NULL AS INT)), named_struct('a', CAST(1 AS INT))), named_struct('a', CAST(NULL AS INT)));

SELECT array_position(array(array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE))), array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE)));

CREATE TEMPORARY VIEW t AS VALUES
  (array(1, 2, 3), 3),
  (array(1, NULL, 3), 3),
  (array(1, 2), 5),
  (NULL, 1),
  (array(1, 2), NULL);

SELECT array_position(col1, col2) FROM t;

SELECT array_position(array(1, 2), col2) FROM t;

SELECT array_position(array(1, 2, 3), col2) FROM t;

SELECT array_position(col1, 3) FROM t;

SELECT array_position(col1, col2) FROM (SELECT * FROM t LIMIT 3 OFFSET 1);

DROP VIEW t;

SELECT array_position(CAST(array(1, 2, 3) AS ARRAY<BIGINT>), 3);

SELECT array_position(CAST(array(1, 2, 3) AS ARRAY<BIGINT>), 5);

SELECT array_position(CAST(array(1, NULL, 3) AS ARRAY<BIGINT>), 3);

SELECT array_position(CAST(array(1, 2, 3) AS ARRAY<BIGINT>), CAST(NULL AS BIGINT));

SELECT array_position(CAST(array(CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE)) AS ARRAY<DOUBLE>), CAST('NaN' AS DOUBLE));

SELECT array_position(CAST(array(CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE)) AS ARRAY<DOUBLE>), CAST(0.0 AS DOUBLE));

CREATE TEMPORARY VIEW floats AS VALUES
  (array(CAST(1.0 AS DOUBLE), CAST('NaN' AS DOUBLE)), CAST('NaN' AS DOUBLE)),
  (array(CAST('-0.0' AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST(0.0 AS DOUBLE)),
  (array(CAST(0.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST('-0.0' AS DOUBLE)),
  (array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE)), CAST(2.0 AS DOUBLE)),
  (array(CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), CAST(NULL AS DOUBLE)),
  (CAST(NULL AS ARRAY<DOUBLE>), CAST(1.0 AS DOUBLE));

SELECT array_position(col1, col2) FROM floats;

DROP VIEW floats;

CREATE TEMPORARY VIEW strings AS VALUES
  (array('a', 'b', 'c'), 'c'),
  (array('a', NULL, 'b'), 'b'),
  (array('a', 'b'), 'z'),
  (array('', 'a'), ''),
  (array('a', 'b'), CAST(NULL AS STRING)),
  (CAST(NULL AS ARRAY<STRING>), 'a');

SELECT array_position(col1, col2) FROM strings;

DROP VIEW strings;

CREATE TEMPORARY VIEW nested AS VALUES
  (array(array(CAST(1.0 AS DOUBLE)), array(CAST('NaN' AS DOUBLE), CAST('-0.0' AS DOUBLE))), array(CAST('NaN' AS DOUBLE), CAST(0.0 AS DOUBLE))),
  (array(array(CAST(0.0 AS DOUBLE)), array(CAST(1.0 AS DOUBLE))), array(CAST('-0.0' AS DOUBLE))),
  (array(array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE))), array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE))),
  (array(array(CAST(1.0 AS DOUBLE))), array(CAST(2.0 AS DOUBLE)));

SELECT array_position(col1, col2) FROM nested;

DROP VIEW nested;

CREATE TEMPORARY VIEW structs AS VALUES
  (array(named_struct('a', CAST(1.0 AS DOUBLE), 'b', 1), named_struct('a', CAST('-0.0' AS DOUBLE), 'b', 2)), named_struct('a', CAST(0.0 AS DOUBLE), 'b', 2)),
  (array(named_struct('a', CAST(0.0 AS DOUBLE), 'b', 1)), named_struct('a', CAST('-0.0' AS DOUBLE), 'b', 1)),
  (array(named_struct('a', CAST('NaN' AS DOUBLE), 'b', 1)), named_struct('a', CAST('NaN' AS DOUBLE), 'b', 1)),
  (array(named_struct('a', CAST(0.0 AS DOUBLE), 'b', 1)), named_struct('a', CAST(0.0 AS DOUBLE), 'b', 2));

SELECT array_position(col1, col2) FROM structs;

DROP VIEW structs;
