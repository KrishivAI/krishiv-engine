-- query 7: nope(1)
SELECT quote(a, b) AS c1 FROM t7 WHERE x IN (1, 2) AND y = 'x(quote)';
SELECT legacy_fn_3(a, b) AS c2 FROM t7 WHERE x IN (1, 2) AND y = 'x(legacy_fn_3)';
SELECT xpath_string(a, b) AS c3 FROM t7 WHERE x IN (1, 2) AND y = 'x(xpath_string)';
SELECT any(a, b) AS c4 FROM t7 WHERE x IN (1, 2) AND y = 'x(any)';
