-- query 27: nope(1)
SELECT mean(a, b) AS c1 FROM t27 WHERE x IN (1, 2) AND y = 'x(mean)';
SELECT approx_top_k(a, b) AS c2 FROM t27 WHERE x IN (1, 2) AND y = 'x(approx_top_k)';
SELECT approx_top_k_combine(a, b) AS c3 FROM t27 WHERE x IN (1, 2) AND y = 'x(approx_top_k_combine)';
SELECT percentile_disc(a, b) AS c4 FROM t27 WHERE x IN (1, 2) AND y = 'x(percentile_disc)';
SELECT approx_count_distinct(a, b) AS c5 FROM t27 WHERE x IN (1, 2) AND y = 'x(approx_count_distinct)';
