-- query 26: nope(1)
SELECT xpath_short(a, b) AS c1 FROM t26 WHERE x IN (1, 2) AND y = 'x(xpath_short)';
SELECT try_reflect(a, b) AS c2 FROM t26 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT kll_sketch_agg_double(a, b) AS c3 FROM t26 WHERE x IN (1, 2) AND y = 'x(kll_sketch_agg_double)';
