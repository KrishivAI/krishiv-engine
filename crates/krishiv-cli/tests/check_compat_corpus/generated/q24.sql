-- query 24: nope(1)
SELECT python_worker_logs(a, b) AS c1 FROM t24 WHERE x IN (1, 2) AND y = 'x(python_worker_logs)';
SELECT get(a, b) AS c2 FROM t24 WHERE x IN (1, 2) AND y = 'x(get)';
SELECT xpath_double(a, b) AS c3 FROM t24 WHERE x IN (1, 2) AND y = 'x(xpath_double)';
SELECT to_protobuf(a, b) AS c4 FROM t24 WHERE x IN (1, 2) AND y = 'x(to_protobuf)';
