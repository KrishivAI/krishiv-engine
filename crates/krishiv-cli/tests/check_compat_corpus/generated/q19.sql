-- query 19: nope(1)
SELECT try_reflect(a, b) AS c1 FROM t19 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT trim(a, b) AS c2 FROM t19 WHERE x IN (1, 2) AND y = 'x(trim)';
SELECT stddev(a, b) AS c3 FROM t19 WHERE x IN (1, 2) AND y = 'x(stddev)';
