-- query 5: nope(1)
SELECT shiftrightunsigned(a, b) AS c1 FROM t5 WHERE x IN (1, 2) AND y = 'x(shiftrightunsigned)';
SELECT legacy_fn_35(a, b) AS c2 FROM t5 WHERE x IN (1, 2) AND y = 'x(legacy_fn_35)';
SELECT to_variant_object(a, b) AS c3 FROM t5 WHERE x IN (1, 2) AND y = 'x(to_variant_object)';
SELECT python_worker_logs(a, b) AS c4 FROM t5 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
