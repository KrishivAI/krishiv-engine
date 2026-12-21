-- query 15: nope(1)
SELECT std(a, b) AS c1 FROM t15 WHERE x IN (1, 2) AND y = 'x(std)';
SELECT lpad(a, b) AS c2 FROM t15 WHERE x IN (1, 2) AND y = 'x(lpad)';
SELECT mask(a, b) AS c3 FROM t15 WHERE x IN (1, 2) AND y = 'x(mask)';
SELECT sequence(a, b) AS c4 FROM t15 WHERE x IN (1, 2) AND y = 'x(sequence)';
SELECT tuple_sketch_estimate_double(a, b) AS c5 FROM t15 WHERE x IN (1, 2) AND y = 'x(tuple_sketch_estimate_double)';
