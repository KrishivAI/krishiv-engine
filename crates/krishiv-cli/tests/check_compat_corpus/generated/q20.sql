-- query 20: nope(1)
SELECT reflect(a, b) AS c1 FROM t20 WHERE x IN (1, 2) AND y = 'x(reflect)';
SELECT legacy_fn_25(a, b) AS c2 FROM t20 WHERE x IN (1, 2) AND y = 'x(legacy_fn_25)';
SELECT xpath_number(a, b) AS c3 FROM t20 WHERE x IN (1, 2) AND y = 'x(xpath_number)';
SELECT collations(a, b) AS c4 FROM t20 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT map_filter(a, b) AS c5 FROM t20 WHERE x IN (1, 2) AND y = 'x(map_filter)';
SELECT space(a, b) AS c6 FROM t20 WHERE x IN (1, 2) AND y = 'x(space)';
