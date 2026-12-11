--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT json_tuple(CAST('{"f1":"value1","f2":"value2","f3":3,"f5":5.23}' AS STRING), CAST('f1' AS STRING), CAST('f2' AS STRING), CAST('f3' AS STRING), CAST('f4' AS STRING), CAST('f5' AS STRING));

SELECT json_tuple(CAST('{"f1":"value12","f3":"value3","f2":2,"f4":4.01}' AS STRING), CAST('f1' AS STRING), CAST('f2' AS STRING), CAST('f3' AS STRING), CAST('f4' AS STRING), CAST('f5' AS STRING));

SELECT json_tuple(CAST('{"f1":"value13","f4":"value44","f3":"value33","f2":2,"f5":5.01}' AS STRING), CAST('f1' AS STRING), CAST('f2' AS STRING), CAST('f3' AS STRING), CAST('f4' AS STRING), CAST('f5' AS STRING));

SELECT json_tuple(CAST(NULL AS STRING), CAST('f1' AS STRING), CAST('f2' AS STRING), CAST('f3' AS STRING), CAST('f4' AS STRING), CAST('f5' AS STRING));

SELECT json_tuple(CAST('{"f1":"","f5":null}' AS STRING), CAST('f1' AS STRING), CAST('f2' AS STRING), CAST('f3' AS STRING), CAST('f4' AS STRING), CAST('f5' AS STRING));

SELECT json_tuple(CAST('[invalid JSON string]' AS STRING), CAST('f1' AS STRING));

SELECT json_tuple(CAST('{' AS STRING), CAST('f1' AS STRING));

SELECT json_tuple(CAST('{"foo":"bar"' AS STRING), CAST('f1' AS STRING));

SELECT json_tuple(CAST('"quote' AS STRING), CAST('"quote' AS STRING));

SELECT json_tuple(CAST('{}' AS STRING), CAST('a' AS STRING));

SELECT json_tuple(col, CAST('f1' AS STRING), CAST('f2' AS STRING)) FROM (VALUES
    (CAST('{"f1":"a","f2":"b"}' AS STRING)),
    (CAST(NULL AS STRING)),
    (CAST('{"f1":"c"}' AS STRING)),
    (CAST('invalid' AS STRING))
) AS t(col);

SELECT json_tuple(col1, col2, col3, col4) FROM (VALUES
    (CAST('{"f1":1,"f2":2}' AS STRING), CAST('f1' AS STRING), CAST(NULL AS STRING), CAST('f2' AS STRING))
) AS t(col1, col2, col3, col4);

SELECT json_tuple(col1, col2, col3, col4) FROM (VALUES
    (CAST('{"f1":1,"f2":2}' AS STRING), CAST('f1' AS STRING), CAST(NULL AS STRING), CAST('f1' AS STRING))
) AS t(col1, col2, col3, col4);

SELECT json_tuple(CAST(NULL AS STRING), CAST(NULL AS STRING));

SELECT json_tuple(CAST('' AS STRING), CAST('' AS STRING));

SELECT json_tuple(CAST('{"Name":"Alice","name":"bob","NAME":"Charlie"}' AS STRING), CAST('Name' AS STRING), CAST('name' AS STRING), CAST('NAME' AS STRING));

SELECT json_tuple(CAST('{"姓名":"小明","城市":"台北"}' AS STRING), CAST('姓名' AS STRING), CAST('城市' AS STRING));

SELECT json_tuple(CAST('{"имя":"Иван","город":"Москва"}' AS STRING), CAST('имя' AS STRING), CAST('город' AS STRING));

SELECT arrow_typeof(json_tuple(CAST('{"a":1}' AS STRING), CAST('a' AS STRING)));
