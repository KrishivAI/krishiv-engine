--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array_remove(array(1, 2, 3, 2), 2);

SELECT array_remove(array(1, 2, 3), 4);

SELECT array_remove(array('a', 'b', 'a'), 'a');

SELECT array_remove(array(1, 2, NULL, 2), 2);

SELECT array_remove(array(NULL), 1);

SELECT array_remove(array(), 1);

SELECT array_remove(array(1, 1), 1);

SELECT array_remove(array(1, 2, 3), CAST(NULL AS INT));

SELECT array_remove(array(1, NULL, 3), CAST(NULL AS INT));

SELECT array_remove(array(1, 2, 3), NULL);

SELECT array_remove(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_remove(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_remove(array(), NULL);

SELECT array_remove(array(NULL, NULL), NULL);

SELECT array_remove(NULL, 1);

SELECT array_remove(NULL, NULL);

SELECT array_remove(1, 1);

SELECT array_remove(array(1, 2, 3, 2), array(2));

SELECT array_remove(array(true, false, true), true);

SELECT array_remove(array(X'01', X'02'), X'01');

SELECT array_remove(array(CAST(1.5 AS DECIMAL(3,1)), CAST(2.5 AS DECIMAL(3,1))), CAST(2.5 AS DECIMAL(3,1)));

SELECT array_remove(array(DATE '2020-01-01', DATE '2020-01-02'), DATE '2020-01-01');

SELECT array_remove(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST(0.0 AS DOUBLE));

SELECT array_remove(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST('-0.0' AS DOUBLE));

SELECT array_remove(array(CAST('-0.0' AS FLOAT), CAST(1.0 AS FLOAT)), CAST(0.0 AS FLOAT));

SELECT array_remove(array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE), CAST('NaN' AS DOUBLE)), CAST('NaN' AS DOUBLE));

SELECT array_remove(array(CAST('NaN' AS FLOAT), CAST(1.0 AS FLOAT)), CAST('NaN' AS FLOAT));

SELECT array_remove(array(CAST('-0.0' AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST(1.0 AS DOUBLE));

SELECT array_remove(array(CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE)), CAST('NaN' AS DOUBLE));

SELECT array_remove(array(array(1, 2), array(3), NULL, array(1, 2)), array(1, 2));

SELECT array_remove(array(array(1, CAST(NULL AS INT)), array(3)), array(1, CAST(NULL AS INT)));

SELECT array_remove(array(named_struct('a', 1, 'b', CAST(NULL AS DOUBLE)), named_struct('a', 2, 'b', CAST(1.0 AS DOUBLE))), named_struct('a', 1, 'b', CAST(NULL AS DOUBLE)));

SELECT array_remove(array(array(CAST('-0.0' AS DOUBLE)), array(CAST('NaN' AS DOUBLE)), array(CAST(1.0 AS DOUBLE))), array(CAST(0.0 AS DOUBLE)));

SELECT array_remove(array(array(CAST('-0.0' AS DOUBLE)), array(CAST('NaN' AS DOUBLE)), array(CAST(1.0 AS DOUBLE))), array(CAST('NaN' AS DOUBLE)));

SELECT array_remove(array(named_struct('a', 1, 'b', CAST('-0.0' AS DOUBLE)), named_struct('a', 2, 'b', CAST(1.0 AS DOUBLE))), named_struct('a', 1, 'b', CAST(0.0 AS DOUBLE)));

SELECT array_remove(array(map(1, 2)), map(1, 2));

SELECT array_remove(array(named_struct('m', map(1, 2))), named_struct('m', map(1, 2)));

SELECT array_remove(array(make_interval(1)), make_interval(1));

SELECT array_remove(array(array(make_interval(1))), array(make_interval(1)));

SELECT array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), 2L), arrow_typeof(array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), 2L));

SELECT array_remove(array(1L, 2L), CAST(2 AS INT)), arrow_typeof(array_remove(array(1L, 2L), CAST(2 AS INT)));

SELECT array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(2 AS TINYINT)), arrow_typeof(array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(2 AS TINYINT)));

SELECT array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(1.5 AS DOUBLE)), arrow_typeof(array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(1.5 AS DOUBLE)));

SELECT array_remove(array(CAST(1 AS FLOAT), CAST(2 AS FLOAT)), CAST(1.0 AS DOUBLE));

SELECT array_remove(array(array(CAST(1 AS INT))), array(1L));

SELECT array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(1 AS DECIMAL(12,2))), arrow_typeof(array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(1 AS DECIMAL(12,2))));

SELECT array_remove(array(CAST(1 AS DECIMAL(12,2))), CAST(1 AS INT));

SELECT array_remove(array(CAST(1 AS INT), CAST(2 AS INT)), CAST(1 AS DECIMAL(2,1)));

SELECT array_remove(array(CAST(1.5 AS DECIMAL(2,1))), CAST(2 AS INT));

SELECT array_remove(array(CAST(1 AS DECIMAL(5,2))), CAST(1.0 AS DOUBLE));

SELECT array_remove(array(1, 2), '1');

SELECT array_remove(array(DATE '2020-01-01', DATE '2020-01-02'), TIMESTAMP '2020-01-01 00:00:00');

SELECT array_remove(array(named_struct('a', 1)), named_struct('b', 1));

SELECT array_remove(array(named_struct('a', CAST(1 AS INT))), named_struct('a', 1L));

CREATE TEMPORARY VIEW t AS VALUES
  (array(1, 2, 3, 2), 2),
  (array(1, NULL, 3), 3),
  (array(1, 2), 5),
  (NULL, 1),
  (array(1, 2), NULL);

SELECT array_remove(col1, col2) FROM t;

SELECT array_remove(array(1, 2, 3), col2) FROM t;

SELECT array_remove(col1, 1) FROM t;

SELECT array_remove(col1, CAST(NULL AS INT)) FROM t;

SELECT array_remove(col1, col2) FROM (SELECT * FROM t LIMIT 3 OFFSET 1);

DROP VIEW t;

CREATE TEMPORARY VIEW floats AS VALUES
  (array(CAST(1.0 AS DOUBLE), CAST('NaN' AS DOUBLE)), CAST('NaN' AS DOUBLE)),
  (array(CAST('-0.0' AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST(0.0 AS DOUBLE)),
  (array(CAST(0.0 AS DOUBLE), CAST(1.0 AS DOUBLE)), CAST('-0.0' AS DOUBLE)),
  (array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE)), CAST(1.0 AS DOUBLE)),
  (array(CAST(1.0 AS DOUBLE), CAST(2.0 AS DOUBLE)), CAST(NULL AS DOUBLE)),
  (CAST(NULL AS ARRAY<DOUBLE>), CAST(1.0 AS DOUBLE));

SELECT array_remove(col1, col2) FROM floats;

SELECT array_remove(col1, CAST(0.0 AS DOUBLE)) FROM floats;

DROP VIEW floats;

CREATE TEMPORARY VIEW strings AS VALUES
  (array('a', 'b', 'a'), 'a'),
  (array('a', NULL, 'b'), 'b'),
  (array('', 'a'), ''),
  (array('a', 'b'), CAST(NULL AS STRING)),
  (CAST(NULL AS ARRAY<STRING>), 'a');

SELECT array_remove(col1, col2) FROM strings;

DROP VIEW strings;

CREATE TEMPORARY VIEW nested AS VALUES
  (array(array(CAST(1.0 AS DOUBLE)), array(CAST('NaN' AS DOUBLE), CAST('-0.0' AS DOUBLE))), array(CAST('NaN' AS DOUBLE), CAST(0.0 AS DOUBLE))),
  (array(array(CAST(0.0 AS DOUBLE)), array(CAST(1.0 AS DOUBLE))), array(CAST('-0.0' AS DOUBLE))),
  (array(array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE))), array(CAST(1.0 AS DOUBLE), CAST(NULL AS DOUBLE))),
  (array(array(CAST(1.0 AS DOUBLE))), array(CAST(2.0 AS DOUBLE)));

SELECT array_remove(col1, col2) FROM nested;

DROP VIEW nested;

CREATE TEMPORARY VIEW structs AS VALUES
  (array(named_struct('a', CAST(1.0 AS DOUBLE), 'b', 1), named_struct('a', CAST('-0.0' AS DOUBLE), 'b', 2)), named_struct('a', CAST(0.0 AS DOUBLE), 'b', 2)),
  (array(named_struct('a', CAST('NaN' AS DOUBLE), 'b', 1)), named_struct('a', CAST('NaN' AS DOUBLE), 'b', 1)),
  (array(named_struct('a', CAST(0.0 AS DOUBLE), 'b', 1)), named_struct('a', CAST(0.0 AS DOUBLE), 'b', 2));

SELECT array_remove(col1, col2) FROM structs;

DROP VIEW structs;

SELECT array_remove(CAST(array(1, 2, 3, 2) AS ARRAY<BIGINT>), 2), arrow_typeof(array_remove(CAST(array(1, 2, 3, 2) AS ARRAY<BIGINT>), 2));

SELECT array_remove(CAST(array(1, NULL, 3) AS ARRAY<BIGINT>), 3);

SELECT array_remove(CAST(array(1, 2, 3) AS ARRAY<BIGINT>), CAST(NULL AS BIGINT));

SELECT array_remove(CAST(array(CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)) AS ARRAY<DOUBLE>), CAST(0.0 AS DOUBLE));

SELECT array_remove(CAST(array(CAST('-0.0' AS DOUBLE), CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)) AS ARRAY<DOUBLE>), CAST('NaN' AS DOUBLE));
