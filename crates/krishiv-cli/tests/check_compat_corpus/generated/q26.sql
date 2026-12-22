-- query 26: nope(1)
SELECT mask(a, b) AS c1 FROM t26 WHERE x IN (1, 2) AND y = 'x(mask)';
SELECT collations(a, b) AS c2 FROM t26 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT java_method(a, b) AS c3 FROM t26 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT percent_rank(a, b) AS c4 FROM t26 WHERE x IN (1, 2) AND y = 'x(percent_rank)';
