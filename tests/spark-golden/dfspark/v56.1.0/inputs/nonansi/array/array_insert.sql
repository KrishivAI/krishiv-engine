--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array_insert(make_array(1, 2, 3, 4), 5, 5);

SELECT array_insert(make_array(5, 4, 3, 2), -1, 1);

SELECT array_insert(make_array(5, 3, 2, 1), -4, 4);

SELECT array_insert(make_array(1, 2, 3), 2, 10);

SELECT array_insert(make_array(4, 5), 1, 20);

SELECT array_insert(make_array(1, 2, 3), 4, 10);

SELECT array_insert(make_array(CAST(NULL AS INT)), 1, 30);

SELECT array_insert(make_array(1, 2, 3), 5, 100);

SELECT array_insert(make_array(1, 2, 3), 6, 100);

SELECT array_insert(make_array(1, 2, 3), -2, 10);

SELECT array_insert(make_array(4, 5), -1, 20);

SELECT array_insert(make_array(1), -3, 100);

SELECT array_insert(make_array(1), -5, 9);

SELECT array_insert(make_array(1, 2, 3), -4, 10);

SELECT array_insert(make_array(1, 2, 3), -5, 10);

SELECT array_insert(make_array(0, NULL, 0), 1, NULL);

SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, 5);

SELECT array_insert(make_array(1, 2), CAST(NULL AS INT), 5);

CREATE TEMPORARY VIEW array_insert_t AS VALUES
  (make_array(1, 2, 3), 2, 10),
  (make_array(4, 5), -1, 20),
  (NULL, 1, 30),
  (make_array(7), NULL, 40),
  (make_array(0, NULL, 0), 1, NULL),
  (make_array(1), -3, 100),
  (make_array(1, 2, 3), 6, 100);

SELECT array_insert(col1, col2, col3) FROM array_insert_t;

SELECT array_insert(col1, 0, col3) FROM array_insert_t WHERE col1 IS NOT NULL;

SELECT array_insert(make_array(1, 2), 0, 5);

SELECT array_insert(make_array(named_struct('a', CAST(1 AS INT), 'b', CAST(2 AS INT))), 1, named_struct('b', CAST(3 AS INT), 'a', CAST(4 AS INT)));

SELECT array_insert(make_array(named_struct('a', CAST(1 AS INT))), 1, named_struct('a', CAST(2 AS BIGINT)));

SELECT array_insert(make_array(1, 2), 2147483647, 5);

CREATE TEMPORARY VIEW array_insert_big AS VALUES (make_array(1, 2), 2147483647, 5);

SELECT array_insert(col1, col2, col3) FROM array_insert_big;

SELECT array_insert(make_array(1, 2), 'a', 5);

SELECT array_insert(make_array(CAST(1 AS INT)), CAST(2 AS SMALLINT), CAST(5 AS INT));

SELECT array_insert(make_array(CAST(1 AS INT)), CAST(-3 AS TINYINT), CAST(5 AS INT));

SELECT array_insert(make_array(1), 3000000000, 5);

SELECT array_insert(CAST(1 AS INT), 1, CAST(5 AS INT));

SELECT array_insert(make_array(CAST(1 AS INT)), 1, 'x');

SELECT array_insert(make_array(map([CAST(1 AS INT)], ['a'])), 1, map([CAST(1 AS INT)], [CAST(2 AS INT)]));

SELECT array_insert(make_array(map([CAST(1 AS INT)], [CAST(2 AS INT)])), 1, map([CAST(1 AS BIGINT)], [CAST(3 AS BIGINT)]));

SELECT array_insert(make_array(CAST(1.5 AS DECIMAL(5,1))), 3, CAST(2.5 AS DECIMAL(5,1)));

SELECT arrow_typeof(array_insert(make_array(CAST(1.5 AS DECIMAL(5,1))), 1, CAST(2.5 AS DECIMAL(5,1))));

SELECT array_insert(make_array(CAST(2.5 AS DECIMAL(11,1))), 1, CAST(7 AS INT));

SELECT array_insert(make_array(CAST(1 AS BIGINT)), 1, CAST(2.5 AS DECIMAL(21,1)));

SELECT array_insert(make_array(CAST(1.5 AS DECIMAL(2,1))), 1, CAST(2.5 AS DOUBLE));

SELECT array_insert(make_array(CAST(1.5 AS DOUBLE)), 1, CAST(2.5 AS DECIMAL(5,1)));

SELECT array_insert(make_array(CAST(1.5 AS DECIMAL(5,1))), 1, CAST(2.25 AS DECIMAL(5,2)));

SELECT array_insert(make_array(CAST(1 AS BIGINT)), 1, CAST(2.5 AS DECIMAL(5,1)));

SELECT array_insert(make_array(CAST(2.5 AS DECIMAL(5,1))), 1, CAST(7 AS INT));

SELECT array_insert(make_array(DATE '2024-01-01'), 3, TIMESTAMP '2024-01-02 03:04:05');

SELECT array_insert(make_array('a', 'c'), 2, 'b');

SELECT array_insert(make_array('a', 'b'), 5, 'c');

SELECT array_insert(make_array('a'), -3, 'z');

SELECT array_insert(CAST(make_array('a', 'b') AS ARRAY<STRING>), 1, 'x');

SELECT arrow_typeof(array_insert(CAST(make_array('a', 'b') AS ARRAY<STRING>), 1, 'x'));

CREATE TEMPORARY VIEW array_insert_view AS SELECT CAST(make_array('a', 'b') AS ARRAY<STRING>) AS arr;

SELECT array_insert(arr, -1, 'x') FROM array_insert_view;

SELECT array_insert(CAST(make_array('a', 'b') AS ARRAY<STRING>), 2, 'x');

SELECT array_insert(make_array(make_array(1)), 3, make_array(2));

SELECT array_insert(make_array(make_array(1)), -3, make_array(2));

SELECT array_insert(make_array(CAST(1 AS INT)), 1, CAST(3000000000 AS BIGINT));

SELECT array_insert(CAST(make_array(1, 2) AS ARRAY<BIGINT>), 2, 9);

SELECT array_insert(CAST(make_array(1, 2) AS ARRAY<BIGINT>), 3, 9);

SELECT array_insert(CAST(make_array() AS ARRAY<BIGINT>), 1, 7);

SELECT arrow_typeof(array_insert(CAST(make_array(1, 2) AS ARRAY<BIGINT>), 1, 0));
