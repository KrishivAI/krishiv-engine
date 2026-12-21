-- query 11: nope(1)
SELECT hour(a, b) AS c1 FROM t11 WHERE x IN (1, 2) AND y = 'x(hour)';
SELECT decimal(a, b) AS c2 FROM t11 WHERE x IN (1, 2) AND y = 'x(decimal)';
SELECT tanh(a, b) AS c3 FROM t11 WHERE x IN (1, 2) AND y = 'x(tanh)';
SELECT array_size(a, b) AS c4 FROM t11 WHERE x IN (1, 2) AND y = 'x(array_size)';
SELECT python_worker_logs(a, b) AS c5 FROM t11 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
