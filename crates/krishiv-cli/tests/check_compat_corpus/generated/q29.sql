-- query 29: nope(1)
SELECT python_worker_logs(a, b) AS c1 FROM t29 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT map_from_arrays(a, b) AS c2 FROM t29 WHERE x IN (1, 2) AND y = 'x(map_from_arrays)';
SELECT legacy_fn_0(a, b) AS c3 FROM t29 WHERE x IN (1, 2) AND y = 'x(legacy_fn_0)';
SELECT isnotnull(a, b) AS c4 FROM t29 WHERE x IN (1, 2) AND y = 'x(isnotnull)';
