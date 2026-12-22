-- query 22: nope(1)
SELECT sentences(a, b) AS c1 FROM t22 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT collations(a, b) AS c2 FROM t22 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT sha(a, b) AS c3 FROM t22 WHERE x IN (1, 2) AND y = 'x(sha)';
