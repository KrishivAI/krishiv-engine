--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array_contains(array(1, 2, 3), 2);

SELECT array_contains(array(1, 2, 3), 4);

SELECT array_contains(array(1, NULL, 3), 2);

SELECT array_contains(array(1, NULL, 3), 1);

SELECT array_contains(array(1, NULL, 3), 3);

SELECT array_contains(NULL, 1);

SELECT array_contains(array(1, 2, 3), NULL);

SELECT array_contains(array(), 1);

SELECT array_contains(array(NULL, NULL), 1);

SELECT array_contains(array('a', 'b', 'c'), 'b');

SELECT array_contains(array('a', 'b', 'c'), 'd');

SELECT array_contains(array('a', NULL, 'c'), 'd');

CREATE TEMPORARY VIEW test_arrays AS VALUES
  (1, make_array(1, 2, 3),       10),
  (2, make_array(4, NULL, 6),    5),
  (3, make_array(7, 8, 9),       10),
  (4, NULL,                      1),
  (5, make_array(10, NULL, NULL), 10);

SELECT col1,
       array_contains(col2, col3),
       array_contains(col2, 10)
FROM test_arrays
ORDER BY col1;

DROP VIEW test_arrays;

SELECT array_contains(array(array(1, 2), array(3, 4)), array(3, 4));

SELECT array_contains(array(array(1, 2), array(3, 4)), array(5, 6));

SELECT array_contains(array(-CAST(0.0 AS double)), CAST(0.0 AS double));

SELECT array_contains(array(CAST(0.0 AS double)), -CAST(0.0 AS double));

SELECT array_contains(array(-CAST(0.0 AS float)), CAST(0.0 AS float));

SELECT array_contains(array(CAST('NaN' AS double)), CAST('NaN' AS double));

SELECT array_contains(array(CAST('NaN' AS double)), -(CAST('NaN' AS double)));

SELECT array_contains(array(CAST('NaN' AS float)), -(CAST('NaN' AS float)));

SELECT array_contains(array(CAST(1.5 AS double), CAST('NaN' AS double)), CAST(0.0 AS double));

SELECT array_contains(array(CAST(1.5 AS double), NULL), -CAST(0.0 AS double));

SELECT array_contains(array(-CAST(0.0 AS double), NULL), CAST(0.0 AS double));

SELECT array_contains(CAST(array(-CAST(0.0 AS double)) AS ARRAY<DOUBLE>), CAST(0.0 AS double));

SELECT array_contains(CAST(array(-CAST(0.0 AS double)) AS ARRAY<DOUBLE>), CAST(0.0 AS double));

SELECT array_contains(array(array(-CAST(0.0 AS double))), array(CAST(0.0 AS double)));

SELECT array_contains(array(array(CAST('NaN' AS double))), array(-(CAST('NaN' AS double))));

SELECT array_contains(array(CAST(array(CAST('NaN' AS double)) AS ARRAY<DOUBLE>)), CAST(array(-(CAST('NaN' AS double))) AS ARRAY<DOUBLE>));

SELECT array_contains(array(named_struct('a', CAST('NaN' AS double), 'b', 1)), named_struct('a', -(CAST('NaN' AS double)), 'b', 1));

SELECT array_contains(array(named_struct('a', -CAST(0.0 AS double), 'b', 1)), named_struct('a', CAST(0.0 AS double), 'b', 1));

SELECT array_contains(array(named_struct('a', CAST('NaN' AS double), 'b', 1)), named_struct('a', -(CAST('NaN' AS double)), 'b', 2));

CREATE TEMPORARY VIEW test_float_arrays AS VALUES
  (1, make_array(-CAST(0.0 AS double), CAST(1.5 AS double)), CAST(0.0 AS double)),
  (2, make_array(CAST('NaN' AS double)), -(CAST('NaN' AS double))),
  (3, make_array(CAST(1.5 AS double)), CAST(0.0 AS double)),
  (4, make_array(CAST(0.0 AS double), NULL), -CAST(0.0 AS double));

SELECT col1, array_contains(col2, col3)
FROM test_float_arrays
ORDER BY col1;

DROP VIEW test_float_arrays;
