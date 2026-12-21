-- query 13: nope(1)
SELECT log1p(a, b) AS c1 FROM t13 WHERE x IN (1, 2) AND y = 'x(log1p)';
SELECT reflect(a, b) AS c2 FROM t13 WHERE x IN (1, 2) AND y = 'x(reflect)';
SELECT xxhash64(a, b) AS c3 FROM t13 WHERE x IN (1, 2) AND y = 'x(xxhash64)';
