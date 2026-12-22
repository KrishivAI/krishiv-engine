-- query 11: nope(1)
SELECT shiftrightunsigned(a, b) AS c1 FROM t11 WHERE x IN (1, 2) AND y = 'x(shiftrightunsigned)';
SELECT sentences(a, b) AS c2 FROM t11 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT java_method(a, b) AS c3 FROM t11 WHERE x IN (1, 2) AND y = 'x(java_method)';
SELECT unbase64(a, b) AS c4 FROM t11 WHERE x IN (1, 2) AND y = 'x(unbase64)';
