-- query 10: nope(1)
SELECT python_worker_logs(a, b) AS c1 FROM t10 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT dayname(a, b) AS c2 FROM t10 WHERE x IN (1, 2) AND y = 'x(dayname)';
SELECT substring(a, b) AS c3 FROM t10 WHERE x IN (1, 2) AND y = 'x(substring)';
SELECT array_position(a, b) AS c4 FROM t10 WHERE x IN (1, 2) AND y = 'x(array_position)';
SELECT sentences(a, b) AS c5 FROM t10 WHERE x IN (1, 2) AND y = 'x(sentences)';
