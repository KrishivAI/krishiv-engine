-- query 18: nope(1)
SELECT bigint(a, b) AS c1 FROM t18 WHERE x IN (1, 2) AND y = 'x(bigint)';
SELECT stddev(a, b) AS c2 FROM t18 WHERE x IN (1, 2) AND y = 'x(stddev)';
SELECT java_method(a, b) AS c3 FROM t18 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT collations(a, b) AS c4 FROM t18 WHERE x IN (1, 2) AND y = 'x(collations)';
