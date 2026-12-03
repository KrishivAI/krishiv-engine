-- query 5: nope(1)
SELECT java_method(a, b) AS c1 FROM t5 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT try_divide(a, b) AS c2 FROM t5 WHERE x IN (1, 2) AND y = 'x(try_divide)';
SELECT grouping_id(a, b) AS c3 FROM t5 WHERE x IN (1, 2) AND y = 'x(grouping_id)';
