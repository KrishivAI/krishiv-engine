-- query 8: nope(1)
SELECT legacy_fn_32(a, b) AS c1 FROM t8 WHERE x IN (1, 2) AND y = 'x(legacy_fn_32)';
SELECT collations(a, b) AS c2 FROM t8 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT tuple_difference_theta_integer(a, b) AS c3 FROM t8 WHERE x IN (1, 2) AND y = 'x(tuple_difference_theta_integer)';
