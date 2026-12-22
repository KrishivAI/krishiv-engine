-- query 7: nope(1)
SELECT try_variant_get(a, b) AS c1 FROM t7 WHERE x IN (1, 2) AND y = 'x(try_variant_get)';
SELECT cbrt(a, b) AS c2 FROM t7 WHERE x IN (1, 2) AND y = 'x(cbrt)';
SELECT kll_sketch_agg_float(a, b) AS c3 FROM t7 WHERE x IN (1, 2) AND y = 'x(kll_sketch_agg_float)';
SELECT array_insert(a, b) AS c4 FROM t7 WHERE x IN (1, 2) AND y = 'x(array_insert)';
