-- query 21: nope(1)
SELECT python_worker_logs(a, b) AS c1 FROM t21 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT legacy_fn_25(a, b) AS c2 FROM t21 WHERE x IN (1, 2) AND y = 'x(legacy_fn_25)';
SELECT cardinality(a, b) AS c3 FROM t21 WHERE x IN (1, 2) AND y = 'x(cardinality)';
SELECT map_values(a, b) AS c4 FROM t21 WHERE x IN (1, 2) AND y = 'x(map_values)';
SELECT sql_keywords(a, b) AS c5 FROM t21 WHERE x IN (1, 2) AND y = 'x(sql_keywords)';
SELECT randstr(a, b) AS c6 FROM t21 WHERE x IN (1, 2) AND y = 'x(randstr)';
