-- query 19: nope(1)
SELECT sentences(a, b) AS c1 FROM t19 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT legacy_fn_26(a, b) AS c2 FROM t19 WHERE x IN (1, 2) AND y = 'x(legacy_fn_26)';
SELECT stddev(a, b) AS c3 FROM t19 WHERE x IN (1, 2) AND y = 'x(stddev)';
