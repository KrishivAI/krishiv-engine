-- query 12: nope(1)
SELECT to_timestamp_ltz(a, b) AS c1 FROM t12 WHERE x IN (1, 2) AND y = 'x(to_timestamp_ltz)';
SELECT array_size(a, b) AS c2 FROM t12 WHERE x IN (1, 2) AND y = 'x(array_size)';
SELECT xpath(a, b) AS c3 FROM t12 WHERE x IN (1, 2) AND y = 'x(xpath)';
SELECT input_file_block_length(a, b) AS c4 FROM t12 WHERE x IN (1, 2) AND y = 'x(input_file_block_length)';
SELECT unbase64(a, b) AS c5 FROM t12 WHERE x IN (1, 2) AND y = 'x(unbase64)';
SELECT covar_samp(a, b) AS c6 FROM t12 WHERE x IN (1, 2) AND y = 'x(covar_samp)';
