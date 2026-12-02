-- query 25: nope(1)
SELECT java_method(a, b) AS c1 FROM t25 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT grouping(a, b) AS c2 FROM t25 WHERE x IN (1, 2) AND y = 'x(grouping)';
SELECT to_csv(a, b) AS c3 FROM t25 WHERE x IN (1, 2) AND y = 'x(to_csv)';
SELECT acosh(a, b) AS c4 FROM t25 WHERE x IN (1, 2) AND y = 'x(acosh)';
