-- query 28: nope(1)
SELECT schema_of_avro(a, b) AS c1 FROM t28 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT legacy_fn_8(a, b) AS c2 FROM t28 WHERE x IN (1, 2) AND y = 'x(legacy_fn_8)';
SELECT last_day(a, b) AS c3 FROM t28 WHERE x IN (1, 2) AND y = 'x(last_day)';
SELECT legacy_fn_23(a, b) AS c4 FROM t28 WHERE x IN (1, 2) AND y = 'x(legacy_fn_23)';
SELECT approx_top_k_estimate(a, b) AS c5 FROM t28 WHERE x IN (1, 2) AND y = 'x(approx_top_k_estimate)';
