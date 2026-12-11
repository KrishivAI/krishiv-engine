--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT luhn_check(CAST('79927398713' AS string));

SELECT luhn_check(CAST('79927398714' AS string));

SELECT luhn_check(CAST('8112189876' AS string));

select luhn_check(CAST('4111111111111111' AS string));

select luhn_check(CAST('5500000000000004' AS string));

select luhn_check(CAST('340000000000009' AS string));

select luhn_check(CAST('6011000000000004' AS string));

select luhn_check(CAST('6011000000000005' AS string));

select luhn_check(CAST('378282246310006' AS string));

select luhn_check(CAST('0' AS string));

select luhn_check(CAST('79927398713' AS string));

select luhn_check(CAST('4417123456789113' AS string));

select luhn_check(CAST('7992 7398 714' AS string));

select luhn_check(CAST('79927398714' AS string));

select luhn_check(CAST('4111111111111111    ' AS string));

select luhn_check(CAST('4111111 111111111' AS string));

select luhn_check(CAST(' 4111111111111111' AS string));

select luhn_check(CAST('' AS string));

select luhn_check('  ');

select luhn_check(CAST('510B105105105106' AS string));

select luhn_check(CAST('ABCDED' AS string));

select luhn_check(null);

select luhn_check(CAST(6011111111111117 AS BIGINT));

select luhn_check(CAST(6011111111111118 AS BIGINT));

select luhn_check(CAST(123.456 AS decimal(6,3)));

SELECT luhn_check(a) FROM (VALUES (CAST('79927398713' AS string)), (CAST('79927398714' AS string))) AS t(a);
