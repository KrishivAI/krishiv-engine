-- query 22: nope(1)
SELECT schema_of_avro(a, b) AS c1 FROM t22 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT legacy_fn_13(a, b) AS c2 FROM t22 WHERE x IN (1, 2) AND y = 'x(legacy_fn_13)';
SELECT make_timestamp(a, b) AS c3 FROM t22 WHERE x IN (1, 2) AND y = 'x(make_timestamp)';
SELECT legacy_fn_13(a, b) AS c4 FROM t22 WHERE x IN (1, 2) AND y = 'x(legacy_fn_13)';
SELECT lag(a, b) AS c5 FROM t22 WHERE x IN (1, 2) AND y = 'x(lag)';
