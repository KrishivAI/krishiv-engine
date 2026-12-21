-- query 4: nope(1)
SELECT collations(a, b) AS c1 FROM t4 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT sentences(a, b) AS c2 FROM t4 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT current_user(a, b) AS c3 FROM t4 WHERE x IN (1, 2) AND y = 'x(current_user)';
SELECT java_method(a, b) AS c4 FROM t4 WHERE x IN (1, 2) AND y = 'x(java_method)';
