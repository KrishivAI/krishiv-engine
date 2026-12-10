--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT try_sum(x) AS sum_x FROM VALUES (1), (2), (3) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (NULL), (2), (NULL) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (CAST(9223372036854775807 AS BIGINT)), (1) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (1.5), (2.5), (3.0) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (1e308), (1e308) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (CAST('NaN' AS DOUBLE)), (1.0) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (CAST('Infinity' AS DOUBLE)), (1.0) AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (DECIMAL(10,2) '1.23'), (DECIMAL(10,2) '4.77') AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (DECIMAL(10,2) '1.00'), (NULL), (DECIMAL(10,2) '2.50') AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (DECIMAL(5,0) '90000'), (DECIMAL(5,0) '20000') AS tab(x);

SELECT try_sum(x) AS sum_x FROM VALUES (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111'),
                                      (DECIMAL(38,0) '11111111111111111111111111111111111111') AS tab(x);

SELECT g, try_sum(x) AS sum_x
FROM VALUES
  ('bad', CAST(9223372036854775807 AS BIGINT)),
  ('bad', 1),
  ('ok', 10),
  ('ok', NULL),
  ('ok', 5) AS tab(g, x)
GROUP BY g
ORDER BY g;

SELECT try_sum(col) FROM VALUES (NULL), (NULL) AS tab(col);

SELECT try_sum(col) AS sum_x FROM VALUES (CAST('-Infinity' AS DOUBLE)), (CAST('Infinity' AS DOUBLE)) AS tab(col);

SELECT try_sum(col) AS sum_x FROM VALUES (CAST('-Infinity' AS DOUBLE)), (CAST('-Infinity' AS DOUBLE)) AS tab(col);

SELECT try_sum(col) AS sum_x FROM VALUES (CAST('Infinity' AS FLOAT)), (CAST(1.0 AS FLOAT)) AS tab(col);

SELECT try_sum(col) AS sum_x FROM VALUES (-0.0), (0.0) AS tab(col);

SELECT try_sum(col) AS sum_x FROM VALUES (CAST(-0.0 AS DOUBLE)), (CAST(0.0 AS DOUBLE)) AS tab(col);

SELECT try_sum(col) AS sum_x FROM VALUES (CAST(-5.5 AS DECIMAL(10,2))), (CAST(5.5 AS DECIMAL(10,2))) AS tab(col);

SELECT 0.0 AS double_zero, CAST(0.0 AS DECIMAL(10,2)) AS decimal_zero;
