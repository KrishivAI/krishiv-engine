--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT soundex('Miller');

SELECT soundex(NULL);

SELECT soundex('');

SELECT soundex('Apache Spark');

SELECT soundex('123');

SELECT soundex('a123');

SELECT soundex('Datafusion');

SELECT soundex('Ashcroft');

SELECT soundex('B1B');

SELECT soundex('B B');

SELECT soundex('BAB');

SELECT soundex('#hello');

SELECT soundex(' hello');

SELECT soundex('😀hello');

SELECT soundex('123');

SELECT soundex('1abc');

SELECT soundex('A');

SELECT soundex('BFPV');

SELECT soundex('Robert');

SELECT soundex('Rupert');

SELECT soundex(NULL);

SELECT soundex('');

SELECT soundex('robert');

SELECT soundex('rObErT');

SELECT soundex('Müller');

SELECT soundex('Abcdefghijklmnop');

SELECT soundex('Lloyd');

SELECT soundex('BWB');

SELECT soundex('BHB');

SELECT soundex('Tymczak');

SELECT soundex('Aeiou');

SELECT soundex('1Robert');

SELECT soundex('Smith-Jones');

SELECT soundex('#');

SELECT concat(soundex('   '), 'Spark');

SELECT soundex(CAST('Miller' AS STRING));

SELECT soundex(CAST('123' AS STRING));

SELECT soundex(CAST('Miller' AS STRING));

SELECT soundex(CAST('123' AS STRING));

SELECT soundex('Ñoño');

SELECT soundex('Éclair');

SELECT soundex(c) FROM VALUES ('Miller'), (NULL), (''), ('Ñoño'), ('123'), ('Robert') AS t(c);

SELECT soundex(CAST(c AS STRING)) FROM VALUES ('Miller'), (NULL), ('Ñoño') AS t(c);
