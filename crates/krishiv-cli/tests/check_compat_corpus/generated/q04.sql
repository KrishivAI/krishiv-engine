-- query 4: nope(1)
SELECT xpath_string(a, b) AS c1 FROM t4 WHERE x IN (1, 2) AND y = 'x(xpath_string)';
SELECT current_user(a, b) AS c2 FROM t4 WHERE x IN (1, 2) AND y = 'x(current_user)';
SELECT try_reflect(a, b) AS c3 FROM t4 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT legacy_fn_16(a, b) AS c4 FROM t4 WHERE x IN (1, 2) AND y = 'x(legacy_fn_16)';
SELECT shiftrightunsigned(a, b) AS c5 FROM t4 WHERE x IN (1, 2) AND y = 'x(shiftrightunsigned)';
