-- query 27: nope(1)
SELECT mean(a, b) AS c1 FROM t27 WHERE x IN (1, 2) AND y = 'x(mean)';
SELECT try_reflect(a, b) AS c2 FROM t27 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT count_min_sketch(a, b) AS c3 FROM t27 WHERE x IN (1, 2) AND y = 'x(count_min_sketch)';
SELECT percentile_disc(a, b) AS c4 FROM t27 WHERE x IN (1, 2) AND y = 'x(percentile_disc)';
SELECT approx_count_distinct(a, b) AS c5 FROM t27 WHERE x IN (1, 2) AND y = 'x(approx_count_distinct)';
