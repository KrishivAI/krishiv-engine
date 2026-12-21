-- query 20: nope(1)
SELECT legacy_fn_7(a, b) AS c1 FROM t20 WHERE x IN (1, 2) AND y = 'x(legacy_fn_7)';
SELECT schema_of_avro(a, b) AS c2 FROM t20 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT is_valid_utf8(a, b) AS c3 FROM t20 WHERE x IN (1, 2) AND y = 'x(is_valid_utf8)';
SELECT reflect(a, b) AS c4 FROM t20 WHERE x IN (1, 2) AND y = 'x(reflect)';
SELECT left(a, b) AS c5 FROM t20 WHERE x IN (1, 2) AND y = 'x(left)';
