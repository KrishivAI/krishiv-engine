--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT json_array_length(NULL);

SELECT json_array_length('');

SELECT json_array_length('  ');

SELECT json_array_length('[]');

SELECT json_array_length('[1,2,3]');

SELECT json_array_length('[[1,2],[5,6,7]]');

SELECT json_array_length('[{"a":123},{"b":"hello"}]');

SELECT json_array_length('[1,2,3,[33,44],{"key":[2,3,4]}]');

SELECT json_array_length(' [1, null, "a"] ');

SELECT json_array_length('["]","["]');

SELECT json_array_length('{"key":"not a json array"}');

SELECT json_array_length('null');

SELECT json_array_length('2');

SELECT json_array_length('"a"');

SELECT json_array_length('true');

SELECT json_array_length('["é","é"]');

SELECT json_array_length('[1,2,3,4,5');

SELECT json_array_length('[1,2');

SELECT json_array_length('[');

SELECT json_array_length('[1,,2]');

SELECT json_array_length('[1 2]');

SELECT json_array_length('[1,]');

SELECT json_array_length('[1,{"a":}]');

SELECT json_array_length('[[1,2]');

SELECT json_array_length('[01]');

SELECT json_array_length('[NaN]');

SELECT json_array_length('[1 /* c */]');

SELECT json_array_length('[1,2] trailing');

SELECT json_array_length('[1,2]]');

SELECT json_array_length('[1,2] [3]');

SELECT json_array_length(repeat('[', 1000) || repeat(']', 1000));

SELECT json_array_length(2);

SELECT json_array_length();

SELECT json_array_length(true);

SELECT json_array_length(CAST('[1,2]' AS BINARY));

SET spark.sql.ansi.enabled=true;

SELECT json_array_length('[1,2,3]');

SELECT json_array_length('[1,2');

SET spark.sql.ansi.enabled=false;

SELECT json_array_length('[1,2,3]');

SELECT json_array_length('[1,2');

CREATE TEMPORARY VIEW json_array_length_t AS VALUES ('[1,2,3]'), (NULL), ('{}'), ('[]'), ('[1,');

SELECT json_array_length(col1) FROM json_array_length_t;

SELECT arrow_typeof(json_array_length(col1)) FROM json_array_length_t LIMIT 1;

SELECT json_array_length(CAST(col1 AS STRING)) FROM json_array_length_t;

SELECT json_array_length(CAST(col1 AS STRING)) FROM json_array_length_t;
