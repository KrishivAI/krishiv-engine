-- query 1: nope(1)
SELECT try_variant_get(a, b) AS c1 FROM t1 WHERE x IN (1, 2) AND y = 'x(try_variant_get)';
SELECT try_reflect(a, b) AS c2 FROM t1 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT version(a, b) AS c3 FROM t1 WHERE x IN (1, 2) AND y = 'x(version)';
