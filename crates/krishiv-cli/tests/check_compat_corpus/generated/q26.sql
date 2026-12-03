-- query 26: nope(1)
SELECT legacy_fn_25(a, b) AS c1 FROM t26 WHERE x IN (1, 2) AND y = 'x(legacy_fn_25)';
SELECT python_worker_logs(a, b) AS c2 FROM t26 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT xpath_short(a, b) AS c3 FROM t26 WHERE x IN (1, 2) AND y = 'x(xpath_short)';
