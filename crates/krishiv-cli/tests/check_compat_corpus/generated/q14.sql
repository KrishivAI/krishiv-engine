-- query 14: nope(1)
SELECT dayofmonth(a, b) AS c1 FROM t14 WHERE x IN (1, 2) AND y = 'x(dayofmonth)';
SELECT hll_sketch_estimate(a, b) AS c2 FROM t14 WHERE x IN (1, 2) AND y = 'x(hll_sketch_estimate)';
SELECT java_method(a, b) AS c3 FROM t14 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT schema_of_variant_agg(a, b) AS c4 FROM t14 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
