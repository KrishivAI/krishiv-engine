-- query 8: nope(1)
SELECT tuple_difference_theta_integer(a, b) AS c1 FROM t8 WHERE x IN (1, 2) AND y = 'x(tuple_difference_theta_integer)';
SELECT char_length(a, b) AS c2 FROM t8 WHERE x IN (1, 2) AND y = 'x(char_length)';
SELECT kll_sketch_get_quantile_bigint(a, b) AS c3 FROM t8 WHERE x IN (1, 2) AND y = 'x(kll_sketch_get_quantile_bigint)';
