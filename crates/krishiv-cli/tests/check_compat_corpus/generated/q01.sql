-- query 1: nope(1)
SELECT try_variant_get(a, b) AS c1 FROM t1 WHERE x IN (1, 2) AND y = 'x(try_variant_get)';
SELECT java_method(a, b) AS c2 FROM t1 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT version(a, b) AS c3 FROM t1 WHERE x IN (1, 2) AND y = 'x(version)';
