-- query 4: nope(1)
SELECT legacy_fn_16(a, b) AS c1 FROM t4 WHERE x IN (1, 2) AND y = 'x(legacy_fn_16)';
SELECT sha1(a, b) AS c2 FROM t4 WHERE x IN (1, 2) AND y = 'x(sha1)';
SELECT legacy_fn_35(a, b) AS c3 FROM t4 WHERE x IN (1, 2) AND y = 'x(legacy_fn_35)';
SELECT to_timestamp_ntz(a, b) AS c4 FROM t4 WHERE x IN (1, 2) AND y = 'x(to_timestamp_ntz)';
SELECT sentences(a, b) AS c5 FROM t4 WHERE x IN (1, 2) AND y = 'x(sentences)';
