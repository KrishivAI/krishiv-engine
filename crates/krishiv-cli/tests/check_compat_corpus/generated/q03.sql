-- query 3: nope(1)
SELECT python_worker_logs(a, b) AS c1 FROM t3 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT xxhash64(a, b) AS c2 FROM t3 WHERE x IN (1, 2) AND y = 'x(xxhash64)';
SELECT python_worker_logs(a, b) AS c3 FROM t3 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT legacy_fn_30(a, b) AS c4 FROM t3 WHERE x IN (1, 2) AND y = 'x(legacy_fn_30)';
