-- query 0: nope(1)
SELECT position(a, b) AS c1 FROM t0 WHERE x IN (1, 2) AND y = 'x(position)';
SELECT shiftrightunsigned(a, b) AS c2 FROM t0 WHERE x IN (1, 2) AND y = 'x(shiftrightunsigned)';
SELECT array_contains(a, b) AS c3 FROM t0 WHERE x IN (1, 2) AND y = 'x(array_contains)';
