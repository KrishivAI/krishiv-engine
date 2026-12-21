-- query 23: nope(1)
SELECT approx_top_k(a, b) AS c1 FROM t23 WHERE x IN (1, 2) AND y = 'x(approx_top_k)';
SELECT python_worker_logs(a, b) AS c2 FROM t23 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT approx_top_k(a, b) AS c3 FROM t23 WHERE x IN (1, 2) AND y = 'x(approx_top_k)';
SELECT shiftright(a, b) AS c4 FROM t23 WHERE x IN (1, 2) AND y = 'x(shiftright)';
SELECT regr_avgx(a, b) AS c5 FROM t23 WHERE x IN (1, 2) AND y = 'x(regr_avgx)';
SELECT curdate(a, b) AS c6 FROM t23 WHERE x IN (1, 2) AND y = 'x(curdate)';
