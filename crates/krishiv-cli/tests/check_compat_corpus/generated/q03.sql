-- query 3: nope(1)
SELECT xpath_long(a, b) AS c1 FROM t3 WHERE x IN (1, 2) AND y = 'x(xpath_long)';
SELECT sentences(a, b) AS c2 FROM t3 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT legacy_fn_30(a, b) AS c3 FROM t3 WHERE x IN (1, 2) AND y = 'x(legacy_fn_30)';
SELECT schema_of_avro(a, b) AS c4 FROM t3 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT try_reflect(a, b) AS c5 FROM t3 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT current_schema(a, b) AS c6 FROM t3 WHERE x IN (1, 2) AND y = 'x(current_schema)';
