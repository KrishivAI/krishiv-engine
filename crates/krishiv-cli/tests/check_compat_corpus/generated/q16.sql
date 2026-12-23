-- query 16: nope(1)
SELECT datepart(a, b) AS c1 FROM t16 WHERE x IN (1, 2) AND y = 'x(datepart)';
SELECT java_method(a, b) AS c2 FROM t16 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT java_method(a, b) AS c3 FROM t16 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT legacy_fn_6(a, b) AS c4 FROM t16 WHERE x IN (1, 2) AND y = 'x(legacy_fn_6)';
SELECT reflect(a, b) AS c5 FROM t16 WHERE x IN (1, 2) AND y = 'x(reflect)';
