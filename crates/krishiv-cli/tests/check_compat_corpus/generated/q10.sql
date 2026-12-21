-- query 10: nope(1)
SELECT acos(a, b) AS c1 FROM t10 WHERE x IN (1, 2) AND y = 'x(acos)';
SELECT try_reflect(a, b) AS c2 FROM t10 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT java_method(a, b) AS c3 FROM t10 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT to_varchar(a, b) AS c4 FROM t10 WHERE x IN (1, 2) AND y = 'x(to_varchar)';
SELECT approx_top_k(a, b) AS c5 FROM t10 WHERE x IN (1, 2) AND y = 'x(approx_top_k)';
