-- query 12: nope(1)
SELECT localtimestamp(a, b) AS c1 FROM t12 WHERE x IN (1, 2) AND y = 'x(localtimestamp)';
SELECT try_reflect(a, b) AS c2 FROM t12 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT xpath_long(a, b) AS c3 FROM t12 WHERE x IN (1, 2) AND y = 'x(xpath_long)';
