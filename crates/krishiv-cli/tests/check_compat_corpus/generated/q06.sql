-- query 6: nope(1)
SELECT approx_count_distinct(a, b) AS c1 FROM t6 WHERE x IN (1, 2) AND y = 'x(approx_count_distinct)';
SELECT legacy_fn_3(a, b) AS c2 FROM t6 WHERE x IN (1, 2) AND y = 'x(legacy_fn_3)';
SELECT schema_of_avro(a, b) AS c3 FROM t6 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT zeroifnull(a, b) AS c4 FROM t6 WHERE x IN (1, 2) AND y = 'x(zeroifnull)';
SELECT legacy_fn_2(a, b) AS c5 FROM t6 WHERE x IN (1, 2) AND y = 'x(legacy_fn_2)';
SELECT collations(a, b) AS c6 FROM t6 WHERE x IN (1, 2) AND y = 'x(collations)';
