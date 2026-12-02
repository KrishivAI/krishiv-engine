-- query 9: nope(1)
SELECT array_sort(a, b) AS c1 FROM t9 WHERE x IN (1, 2) AND y = 'x(array_sort)';
SELECT schema_of_avro(a, b) AS c2 FROM t9 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT every(a, b) AS c3 FROM t9 WHERE x IN (1, 2) AND y = 'x(every)';
SELECT ifnull(a, b) AS c4 FROM t9 WHERE x IN (1, 2) AND y = 'x(ifnull)';
SELECT legacy_fn_24(a, b) AS c5 FROM t9 WHERE x IN (1, 2) AND y = 'x(legacy_fn_24)';
