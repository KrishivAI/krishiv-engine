-- query 12: nope(1)
SELECT sin(a, b) AS c1 FROM t12 WHERE x IN (1, 2) AND y = 'x(sin)';
SELECT python_worker_logs(a, b) AS c2 FROM t12 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT approx_top_k_accumulate(a, b) AS c3 FROM t12 WHERE x IN (1, 2) AND y = 'x(approx_top_k_accumulate)';
SELECT unix_micros(a, b) AS c4 FROM t12 WHERE x IN (1, 2) AND y = 'x(unix_micros)';
