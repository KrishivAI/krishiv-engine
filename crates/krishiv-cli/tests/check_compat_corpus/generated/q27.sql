-- query 27: nope(1)
SELECT collations(a, b) AS c1 FROM t27 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT python_worker_logs(a, b) AS c2 FROM t27 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT kll_sketch_to_string_float(a, b) AS c3 FROM t27 WHERE x IN (1, 2) AND y = 'x(kll_sketch_to_string_float)';
