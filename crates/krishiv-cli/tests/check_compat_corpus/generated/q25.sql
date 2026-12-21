-- query 25: nope(1)
SELECT approx_top_k_combine(a, b) AS c1 FROM t25 WHERE x IN (1, 2) AND y = 'x(approx_top_k_combine)';
SELECT grouping(a, b) AS c2 FROM t25 WHERE x IN (1, 2) AND y = 'x(grouping)';
SELECT xpath_number(a, b) AS c3 FROM t25 WHERE x IN (1, 2) AND y = 'x(xpath_number)';
SELECT to_timestamp_ntz(a, b) AS c4 FROM t25 WHERE x IN (1, 2) AND y = 'x(to_timestamp_ntz)';
