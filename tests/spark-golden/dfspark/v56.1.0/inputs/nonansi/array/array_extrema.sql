--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array_max(array(1, 20, NULL, 3)), array_min(array(1, 20, NULL, 3));

SELECT array_max(array(CAST(1 AS TINYINT), CAST(-1 AS TINYINT))), array_min(array(1L, 2L));

SELECT array_max(CAST(NULL AS ARRAY<INT>)), array_min(CAST(NULL AS ARRAY<INT>));

SELECT array_max(array(CAST(NULL AS INT)));

SELECT array_max(NULL), array_min(NULL);

SELECT array_max(array()), array_min(array(NULL, NULL));

SELECT array_max(array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE), CAST('Infinity' AS DOUBLE))),
       array_min(array(CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE), CAST('-Infinity' AS DOUBLE)));

SELECT array_max(array(CAST(-0.0 AS DOUBLE), CAST(0.0 AS DOUBLE), CAST('NaN' AS DOUBLE))),
       array_min(array(CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE)));

SELECT array_max(array(CAST('NaN' AS FLOAT), CAST(1.5 AS FLOAT))), array_min(array(CAST('NaN' AS FLOAT), CAST(1.5 AS FLOAT)));

SELECT array_max(array(CAST(0.0 AS DOUBLE), CAST('-0.0' AS DOUBLE))),
       array_max(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE))),
       array_min(array(CAST(0.0 AS DOUBLE), CAST('-0.0' AS DOUBLE))),
       array_min(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE)));

SELECT CAST(array_max(array(CAST(0.0 AS DOUBLE), CAST('-0.0' AS DOUBLE))) AS STRING),
       CAST(array_max(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE))) AS STRING),
       CAST(array_min(array(CAST(0.0 AS DOUBLE), CAST('-0.0' AS DOUBLE))) AS STRING),
       CAST(array_min(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE))) AS STRING);

SELECT CAST(array_max(array(CAST('-0.0' AS FLOAT), CAST(0.0 AS FLOAT))) AS STRING),
       CAST(array_min(array(CAST(NULL AS FLOAT), CAST(0.0 AS FLOAT), CAST('-0.0' AS FLOAT))) AS STRING);

SELECT array_max(array('a', 'b', 'B', '')), array_min(array('a', 'b', 'B', ''));

SELECT array_max(array('é', 'z'));

SELECT array_max(array(X'01', X'FF', X'0100')), array_min(array(X'01', X'FF', X'0100'));

SELECT array_max(array(true, false)), array_min(array(true, false, NULL));

SELECT array_max(array(CAST(1.5 AS DECIMAL(3, 2)), CAST(2.25 AS DECIMAL(3, 2))));

SELECT array_max(array(DATE'2024-01-01', DATE'2023-12-31'));

SELECT array_min(array(DATE'2024-01-01', DATE'2023-12-31', NULL));

SELECT array_max(array(TIMESTAMP'2024-01-01 00:00:00', TIMESTAMP'2023-12-31 00:00:00'));

SELECT array_max(array(array(1, 2), array(1, 2, 3), array(2))), array_min(array(array(1, 2), array(1, 2, 3), array(2), array()));

SELECT array_min(array(array(1, NULL), array(1, 2))), array_max(array(array(1, NULL), array(1, 2)));

SELECT array_max(array(array(CAST('NaN' AS DOUBLE)), array(CAST('Infinity' AS DOUBLE))));

SELECT array_max(array(named_struct('a', 1, 'b', 'x'), named_struct('a', 1, 'b', 'y')));

SELECT array_min(array(named_struct('a', 1, 'b', 'x'), named_struct('a', CAST(NULL AS INT), 'b', 'y')));

SELECT array_max(array(named_struct('a', CAST('-0.0' AS DOUBLE)), named_struct('a', CAST(0.0 AS DOUBLE))));

SELECT array_max(CAST(array(3, NULL, 7) AS ARRAY<INT>)), array_min(CAST(array(3, NULL, 7) AS ARRAY<INT>));

SELECT array_max(a), array_min(a) FROM (VALUES
  (array(1, 5, 3)),
  (array(CAST(NULL AS INT), -2)),
  (CAST(array() AS ARRAY<INT>)),
  (array(CAST(NULL AS INT))),
  (CAST(NULL AS ARRAY<INT>))
) AS t(a);

SELECT array_max(a) AS max, array_min(a) AS min,
       CAST(array_max(a) AS STRING) AS max_str, CAST(array_min(a) AS STRING) AS min_str
FROM (VALUES
  (array(CAST(1.5 AS DOUBLE), CAST('NaN' AS DOUBLE))),
  (array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE))),
  (array(CAST(0.0 AS DOUBLE), CAST('-0.0' AS DOUBLE)))
) AS t(a);

SELECT CAST(array_max(CAST(array(CAST('-0.0' AS DOUBLE), CAST(0.0 AS DOUBLE)) AS ARRAY<DOUBLE>)) AS STRING),
       CAST(array_min(CAST(array(CAST(0.0 AS DOUBLE), CAST('-0.0' AS DOUBLE)) AS ARRAY<DOUBLE>)) AS STRING),
       CAST(array_max(CAST(array(CAST(NULL AS DOUBLE), CAST('NaN' AS DOUBLE), CAST(1.0 AS DOUBLE)) AS ARRAY<DOUBLE>)) AS STRING),
       CAST(array_min(CAST(array(CAST(0.0 AS FLOAT), CAST('-0.0' AS FLOAT)) AS ARRAY<FLOAT>)) AS STRING);

SELECT array_max(CAST(array(array(CAST('-0.0' AS DOUBLE)), array(CAST(0.0 AS DOUBLE))) AS ARRAY<ARRAY<DOUBLE>>)),
       array_max(CAST(array(named_struct('a', CAST('-0.0' AS DOUBLE)), named_struct('a', CAST(0.0 AS DOUBLE))) AS ARRAY<STRUCT<`a`: DOUBLE>>));

SELECT array_max(CAST(array('b', NULL, 'c', 'a') AS ARRAY<STRING>)),
       array_min(CAST(array('b', NULL, 'c', 'a') AS ARRAY<STRING>));

SELECT array_max(array(map(1, 2)));

SELECT array_min(array(array(map(1, 2))));

SELECT array_max(array(make_interval(1)));

SELECT array_min(array(named_struct('i', make_interval(1))));

SELECT array_max(1);

SELECT array_min('abc');

SELECT array_min(array(1, 2), array(3));
