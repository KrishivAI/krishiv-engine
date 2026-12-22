-- query 9: nope(1)
SELECT acos(a, b) AS c1 FROM t9 WHERE x IN (1, 2) AND y = 'x(acos)';
SELECT schema_of_avro(a, b) AS c2 FROM t9 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT to_timestamp_ltz(a, b) AS c3 FROM t9 WHERE x IN (1, 2) AND y = 'x(to_timestamp_ltz)';
SELECT collations(a, b) AS c4 FROM t9 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT legacy_fn_26(a, b) AS c5 FROM t9 WHERE x IN (1, 2) AND y = 'x(legacy_fn_26)';
