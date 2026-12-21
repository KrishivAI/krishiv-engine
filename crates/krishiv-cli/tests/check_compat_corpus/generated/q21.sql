-- query 21: nope(1)
SELECT approx_top_k_estimate(a, b) AS c1 FROM t21 WHERE x IN (1, 2) AND y = 'x(approx_top_k_estimate)';
SELECT legacy_fn_25(a, b) AS c2 FROM t21 WHERE x IN (1, 2) AND y = 'x(legacy_fn_25)';
SELECT year(a, b) AS c3 FROM t21 WHERE x IN (1, 2) AND y = 'x(year)';
SELECT approx_top_k(a, b) AS c4 FROM t21 WHERE x IN (1, 2) AND y = 'x(approx_top_k)';
SELECT map_values(a, b) AS c5 FROM t21 WHERE x IN (1, 2) AND y = 'x(map_values)';
SELECT sql_keywords(a, b) AS c6 FROM t21 WHERE x IN (1, 2) AND y = 'x(sql_keywords)';
