-- query 15: nope(1)
SELECT decode(a, b) AS c1 FROM t15 WHERE x IN (1, 2) AND y = 'x(decode)';
SELECT hypot(a, b) AS c2 FROM t15 WHERE x IN (1, 2) AND y = 'x(hypot)';
SELECT approx_top_k_accumulate(a, b) AS c3 FROM t15 WHERE x IN (1, 2) AND y = 'x(approx_top_k_accumulate)';
SELECT java_method(a, b) AS c4 FROM t15 WHERE x IN (1, 2) AND y = 'x(java_method)';
