--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT format_string('Hello World %s', 'DataFusion');

SELECT format_string(CAST('Hello World %s' AS STRING), 'DataFusion');

SELECT format_string(CAST('Hello World %s' AS STRING), 'DataFusion');

SELECT format_string('Hello World %d %s', 100, 'days');

SELECT format_string('%s %s %s', 'Hello', 'World', 'Test');

SELECT format_string('Hello World');

SELECT format_string('Value: %d', 42);

SELECT format_string('Hex: %x', 255);

SELECT format_string('Hex: %X', 255);

SELECT format_string('Octal: %o', 64);

SELECT format_string('Padded: %5d', 42);

SELECT format_string('Zero padded: %05d', 42);

SELECT format_string('Left: %-5d|', 42);

SELECT format_string('Signed: %+d', 42);

SELECT format_string('Negative: %d', -42);

SELECT format_string('Float: %f', 3.14159);

SELECT format_string('Float: %f', 30.0);

SELECT format_string('Precision: %.2f', 3.14159);

SELECT format_string('Scientific: %e', 1234.5);

SELECT format_string('Scientific: %E', 1234.5);

SELECT format_string('Compact: %g', 1234.5);

SELECT format_string('Compact: %g', CAST(123456789.1 AS DOUBLE));

SELECT format_string('Compact: %G', 1234.5);

SELECT format_string('Compact: %G', CAST(123456789.1 AS DOUBLE));

SELECT format_string('%g', CAST(500 AS DOUBLE));

SELECT format_string('%g', CAST(1234.5 AS DOUBLE));

SELECT format_string('%G', CAST(0.0001 AS DOUBLE));

SELECT format_string('%.3g', CAST(1234.5 AS DOUBLE));

SELECT format_string('%g', CAST(999999.5 AS DOUBLE));

SELECT format_string('%g', CAST(99999.95 AS DOUBLE));

SELECT format_string('%,g', CAST(123456 AS DOUBLE));

SELECT format_string('Formatted: %10.2f', 3.14159);

SELECT format_string('Zero: %08.2f', 3.14);

SELECT format_string('Left: %-10.2f|', 3.14);

SELECT format_string('Space: % .2f', 3.14);

SELECT format_string('Space: % .2f', -3.14);

SELECT format_string('Force: %+.2f', 3.14);

SELECT format_string('Force: %+.2f', -3.14);

SELECT format_string('Precision 0: %.0f', 3.14);

SELECT format_string('Precision 0: %.0f', 3.6);

SELECT format_string('Alt form: %#.0f', 3.14);

SELECT format_string('Sci: %.0e', 1234.5);

SELECT format_string('Compact: %.0g', 1234.5);

SELECT format_string('Bool: %b', true);

SELECT format_string('Bool: %B', false);

SELECT format_string('Bool: %6b', true);

SELECT format_string('Bool: %6b', 1);

SELECT format_string('String: %s', 'DataFusion');

SELECT format_string('Padded: %10s|', 'test');

SELECT format_string('Left: %-10s|', 'test');

SELECT format_string('Truncated: %.3s', 'DataFusion');

SELECT format_string('Upper: %S', 'datafusion');

SELECT format_string('Char: %c', 97);

SELECT format_string('Char: %C', 97);

SELECT format_string('Char: %5c', 65);

SELECT format_string('Char: %-5c|', 65);

SELECT format_string('Char: %5C', 97);

SELECT format_string('Char: %-5C|', 97);

SELECT format_string('Char: %5c', true);

SELECT format_string('Char: %c', -1);

SELECT format_string('Hour: %tH', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Hour: %tI', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Minute: %tM', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Second: %tS', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('AM/PM: %tp', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('AM/PM: %Tp', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('AM/PM: %Tp', TIMESTAMP '2023-12-25 09:30:45');

SELECT format_string('Year: %tY', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Year: %TY', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Month: %tm', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day: %td', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Time: %tR', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Time: %tT', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Date: %tD', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('ISO Date: %tF', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Date: %tc', TIMESTAMP '1969-07-20 16:17:00') LIKE 'Date: Sun Jul 20 16:17:00 % 1969';

SELECT format_string('Hour: %tk', TIMESTAMP '2023-12-25 04:30:45');

SELECT format_string('Hour: %tl', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Milliseconds: %tL', TIMESTAMP '2023-12-25 14:30:45.123');

SELECT format_string('Nanoseconds: %tN', TIMESTAMP '2023-12-25 14:30:45.123456789');

SELECT format_string('Timezone: %tz', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Timezone: %tZ', from_unixtime(1599572549, 'America/New_York'));

SELECT format_string('Epoch seconds: %ts', TIMESTAMP '1970-01-01 00:00:01');

SELECT format_string('Epoch millis: %tQ', TIMESTAMP '1970-01-01 00:00:01');

SELECT format_string('Month: %tB', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Month: %TB', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Month: %tb', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Month: %Tb', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Month: %th', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day: %tA', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day: %TA', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day: %ta', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day: %Ta', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Century: %tC', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Year: %ty', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day of year: %tj', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Day: %te', TIMESTAMP '2023-12-05 14:30:45');

SELECT format_string('Time: %tr', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Time: %t', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Time: %T', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Time: %tx', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Time: %Tx', TIMESTAMP '2023-12-25 14:30:45');

SELECT format_string('Decimal: %f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Decimal: %.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Scientific: %e', CAST(1234.5 AS DECIMAL(10,2)));

SELECT format_string('Padded: %10.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Zero padded: %010.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Left: %-10.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Plus: %+.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Space: % .2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Negative: %+.2f', CAST(-123.456 AS DECIMAL(10,3)));

SELECT format_string('Negative: % .2f', CAST(-123.456 AS DECIMAL(10,3)));

SELECT format_string('Width+Plus: %+10.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Zero+Plus: %+010.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Left+Plus: %-+10.2f', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Sci Width: %15.2e', CAST(1234.5 AS DECIMAL(10,2)));

SELECT format_string('Sci Zero: %015.2e', CAST(1234.5 AS DECIMAL(10,2)));

SELECT format_string('Sci Plus: %+.2e', CAST(1234.5 AS DECIMAL(10,2)));

SELECT format_string('Compact: %10.2g', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Compact+: %+.2g', CAST(123.456 AS DECIMAL(10,3)));

SELECT format_string('Compact+: %+.2g', 1);

SELECT format_string('Percent: %%');

SELECT format_string('Line1%nLine2');

SELECT format_string('String: %s, Integer: %d, Float: %.2f', 'test', 42, 3.14159);

SELECT format_string('Mixed: %10s %5d %.2f', 'hello', 123, 45.678);

SELECT format_string(NULL, 'test');

SELECT format_string(CAST(NULL AS STRING), 'test');

SELECT format_string(CAST(NULL AS STRING), 'test');

SELECT format_string(CAST(NULL AS STRING), 'test');

SELECT format_string('Value: %s', NULL);

SELECT format_string('Upper: %S', NULL);

SELECT format_string('Value: %s', CAST(NULL AS STRING));

SELECT format_string('Upper: %S', CAST(NULL AS STRING));

SELECT format_string('Value: %s', CAST(NULL AS STRING));

SELECT format_string('Upper: %S', CAST(NULL AS STRING));

SELECT format_string('Value: %s', CAST(NULL AS STRING));

SELECT format_string('Upper: %S', CAST(NULL AS STRING));

SELECT format_string('Integer: %d', CAST(NULL AS INT));

SELECT format_string('Hex: %x', CAST(NULL AS INT));

SELECT format_string('Hex: %X', CAST(NULL AS INT));

SELECT format_string('Octal: %o', CAST(NULL AS INT));

SELECT format_string('Float: %f', CAST(NULL AS DOUBLE));

SELECT format_string('Float: %.2f', CAST(NULL AS DOUBLE));

SELECT format_string('Scientific: %e', CAST(NULL AS DOUBLE));

SELECT format_string('Scientific: %E', CAST(NULL AS DOUBLE));

SELECT format_string('Compact: %g', CAST(NULL AS DOUBLE));

SELECT format_string('Float: %.3g', CAST(NULL AS DOUBLE));

SELECT format_string('Compact: %G', CAST(NULL AS DOUBLE));

SELECT format_string('Float: %.3G', CAST(NULL AS DOUBLE));

SELECT format_string('Hex float: %a', CAST(NULL AS DOUBLE));

SELECT format_string('Hex float: %A', CAST(NULL AS DOUBLE));

SELECT format_string('Bool: %b', CAST(NULL AS BOOLEAN));

SELECT format_string('Bool: %B', CAST(NULL AS BOOLEAN));

SELECT format_string('Char: %c', CAST(NULL AS INT));

SELECT format_string('Char: %C', CAST(NULL AS INT));

SELECT format_string('Hour: %tH', CAST(NULL AS TIMESTAMP));

SELECT format_string('Month: %tB', CAST(NULL AS TIMESTAMP));

SELECT format_string('Month: %tB', CAST(NULL AS TIME(0)));

SELECT format_string('Month: %tB', CAST(NULL AS TIME(3)));

SELECT format_string('Month: %tB', CAST(NULL AS TIME(6)));

SELECT format_string('Month: %tB', CAST(NULL AS TIMESTAMP));

SELECT format_string('Month: %tB', CAST(NULL AS TIMESTAMP));

SELECT format_string('Month: %tB', CAST(NULL AS TIMESTAMP));

SELECT format_string('Month: %tB', CAST(NULL AS TIMESTAMP));

SELECT format_string('Decimal: %f', CAST(NULL AS DECIMAL(10, 2)));

SELECT format_string('Value: %s', CAST(NULL AS TINYINT));

SELECT format_string('Value: %s', CAST(NULL AS SMALLINT));

SELECT format_string('Value: %s', CAST(NULL AS BIGINT));

SELECT format_string('Value: %s', CAST(NULL AS FLOAT));

SELECT format_string('Value: %s', CAST(NULL AS DOUBLE));

SELECT format_string('Value: %s', CAST(NULL AS TIMESTAMP));

SELECT format_string('Value: %s', CAST(NULL AS DATE));

SELECT format_string('Value: %s', CAST(NULL AS DATE));

SELECT format_string('Value: %s', CAST(NULL AS DECIMAL(10, 2)));

SELECT format_string('Value: %s', CAST(NULL AS DECIMAL(20, 3)));

SELECT format_string('Value: %d');

SELECT format_string(1);

SELECT format_string('Values: %d %s', 42);

SELECT format_string('Value: %d', 'not_a_number');

SELECT format_string('Value: %k', 'string');

SELECT format_string('%2$s %1$d', 42, 'test');

SELECT format_string('%1$s %1$s', 'repeat');

SELECT format_string('%2$s %s %1$d', 42, 'middle', 'end');

SELECT format_string('%$s', 'test');

SELECT format_string('Hex: %#x', 255);

SELECT format_string('Octal: %#o', 64);

SELECT format_string('Space: % d', 42);

SELECT format_string('Grouped: %,d', 1234567);

SELECT format_string('Negative: %(d', -42);

CREATE TEMPORARY VIEW test_format AS SELECT CAST(fmt AS STRING) AS fmt, CAST(val1 AS STRING) AS val1, CAST(val2 AS INT) AS val2 FROM (VALUES 
  ('Hello %s %d', 'World', 1),
  ('Float: %2$d %1$s', '3.14159', 2),
  (NULL, '3.14159', 3)) AS __slt_values(fmt, val1, val2);

SELECT format_string(CAST(fmt AS STRING), val1, val2) FROM test_format;

SELECT format_string(CAST(fmt AS STRING), val1, val2) FROM test_format;

SELECT format_string(CAST(fmt AS STRING), val1, val2) FROM test_format;

SELECT format_string(fmt, CAST(val1 AS STRING), val2) FROM test_format;

SELECT format_string(fmt, CAST(val1 AS STRING), val2) FROM test_format;

SELECT format_string(fmt, CAST(val1 AS STRING), val2) FROM test_format;

SELECT format_string(CAST('Hello %s %d' AS STRING), val1, val2) FROM test_format;

SELECT format_string(CAST('Hello %s %d' AS STRING), val1, val2) FROM test_format;

SELECT format_string(CAST('Hello %s %d' AS STRING), val1, val2) FROM test_format;

DROP VIEW test_format;

SELECT format_string('Value: %s', CAST(true AS BOOLEAN));

SELECT format_string('Value: %S', CAST(false AS BOOLEAN));

SELECT format_string('Decimal: %d', CAST(127 AS TINYINT));

SELECT format_string('Hex: %x', CAST(127 AS TINYINT));

SELECT format_string('Hex: %X', CAST(127 AS TINYINT));

SELECT format_string('Octal: %o', CAST(127 AS TINYINT));

SELECT format_string('Char: %c', CAST(65 AS TINYINT));

SELECT format_string('Char: %C', CAST(97 AS TINYINT));

SELECT format_string('String: %s', CAST(127 AS TINYINT));

SELECT format_string('String: %S', CAST(127 AS TINYINT));

SELECT format_string('String: %s', CAST(127 AS INT));

SELECT format_string('String: %S', CAST(127 AS INT));

SELECT format_string('Decimal: %d', CAST(32767 AS SMALLINT));

SELECT format_string('Hex: %x', CAST(32767 AS SMALLINT));

SELECT format_string('Hex: %X', CAST(32767 AS SMALLINT));

SELECT format_string('Octal: %o', CAST(32767 AS SMALLINT));

SELECT format_string('Char: %c', CAST(8364 AS SMALLINT));

SELECT format_string('String: %s', CAST(32767 AS SMALLINT));

SELECT format_string('NaN: %s', CAST('NaN' AS DOUBLE));

SELECT format_string('Infinity: %s', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %s', CAST('-Inf' AS DOUBLE));

SELECT format_string('NaN: %S', CAST('NaN' AS DOUBLE));

SELECT format_string('Infinity: %S', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %S', CAST('-Inf' AS DOUBLE));

SELECT format_string('Decimal: %d', CAST(2147483647 AS INT));

SELECT format_string('Hex: %x', CAST(255 AS INT));

SELECT format_string('Octal: %o', CAST(511 AS INT));

SELECT format_string('Char: %c', CAST(128512 AS INT));

SELECT format_string('Float: %f', CAST(3.14159 AS FLOAT));

SELECT format_string('Scientific: %e', CAST(1234.5 AS FLOAT));

SELECT format_string('Compact: %g', CAST(1234.5 AS FLOAT));

SELECT format_string('String: %s', CAST(3.14159 AS FLOAT));

SELECT format_string('Hex float: %a', CAST(3.14 AS FLOAT));

SELECT format_string('Hex float: %A', CAST(3.14 AS FLOAT));

SELECT format_string('String: %s', CAST(3.14159 AS DOUBLE));

SELECT format_string('String: %S', CAST(3.14159 AS DOUBLE));

SELECT format_string('Compact: %g', CAST(500 AS DOUBLE));

SELECT format_string('Float: %f', CAST(123.456 AS DECIMAL(10, 3)));

SELECT format_string('Scientific: %e', CAST(1234.5 AS DECIMAL(10, 2)));

SELECT format_string('Scientific: %E', CAST(1234.5 AS DECIMAL(10, 2)));

SELECT format_string('Compact: %g', CAST(1234.5 AS DECIMAL(10, 2)));

SELECT format_string('Compact: %G', CAST(1234.5 AS DECIMAL(10, 2)));

SELECT format_string('String: %s', CAST(123.456 AS DECIMAL(10, 3)));

SELECT format_string('String: %S', CAST(123.456 AS DECIMAL(10, 3)));

SELECT format_string('Float: %f', CAST(123.456 AS DECIMAL(20, 3)));

SELECT format_string('Scientific: %e', CAST(1234.5 AS DECIMAL(20, 2)));

SELECT format_string('Compact: %g', CAST(1234.5 AS DECIMAL(20, 2)));

SELECT format_string('String: %s', CAST(123.456 AS DECIMAL(20, 3)));

SELECT format_string('Year: %tY', timestamp_seconds(1703512245));

SELECT format_string('Month: %tm', timestamp_seconds(1703512245));

SELECT format_string('String: %s', timestamp_seconds(1703512245));

SELECT format_string('String: %S', timestamp_seconds(1703512245));

SELECT format_string('ISO Date: %tF', timestamp_millis(1703512245000));

SELECT format_string('String: %s', timestamp_millis(1703512245000));

SELECT format_string('Date: %tD', timestamp_micros(1703512245000000));

SELECT format_string('String: %s', timestamp_micros(1703512245000000));

SELECT format_string('Year: %tY', date_from_unix_date(19716));

SELECT format_string('Month: %tB', date_from_unix_date(19716));

SELECT format_string('String: %s', date_from_unix_date(19716));

SELECT format_string('String: %S', date_from_unix_date(19716));

SELECT format_string('String: %tY', true);

SELECT format_string('Hash: %h', 'test');

SELECT format_string('Hash: %H', 'test');

SELECT format_string('Hash: %10h', 'test');

SELECT format_string('Hex float: %a', 15.9375);

SELECT format_string('Hex float: %A', 15.9375);

SELECT format_string('Hex float: %.10a', 15.9375);

SELECT format_string('%a', 12.3456);

SELECT format_string('Hex float: %a', 0.0);

SELECT format_string('Hex float: %a', -15.9375);

SELECT format_string('Hex float: %a', 0.0000152587890625);

SELECT format_string('Hex float: %+a', 15.9375);

SELECT format_string('Hex float: % a', 15.9375);

SELECT format_string('Hex float: % a', -15.9375);

SELECT format_string('Hex float: % A', 15.9375);

SELECT format_string('Hex float: %20a', 15.9375);

SELECT format_string('Hex float: %020a', 15.9375);

SELECT format_string('Hex float: %#.5a', 1.0);

SELECT format_string('Hex float: %+A', -15.9375);

SELECT format_string('Hex float: %-20a', 15.9375);

SELECT format_string('Hex float: %a', 2.2250738585072014e-308);

SELECT format_string('Hex float: %a', 5.0e-324);

SELECT format_string('Hex float: %A', 5.0e-324);

SELECT format_string('Hex float: %.20a', 2.2250738585072014e-308);

SELECT format_string('Hex float: %a', -5.0e-324);

SELECT format_string('Hex float: %.5a', 5.0e-324);

SELECT format_string('Hex float: %.10a', 5.0e-324);

SELECT format_string('Hex float: %.13a', 5.0e-324);

SELECT format_string('Hex float: %.5a', 2.225e-308);

SELECT format_string('Hex float: %.0a', 5.0e-324);

SELECT format_string('Hex float: %.2a', 5.0e-324);

SELECT format_string('Hex float: %.2a', 5.0e-323);

SELECT format_string('Hex float: %.0a', 5.0e-323);

SELECT format_string('%s %<s %<s', 'repeat');

SELECT format_string('%2$s %<s %1$d', 42, 'test');

SELECT format_string('%<s %<s', 'repeat');

SELECT format_string('Signed zero-padded: %+08d', 42);

SELECT format_string('Space padded: % 8d', 42);

SELECT format_string('Always decimal: %#.0f', 42.0);

SELECT format_string('Always decimal: %#.0f', 40.0);

SELECT format_string('Hex: %#08x', 255);

SELECT format_string('[%(08d]', -CAST(12 AS BIGINT));

SELECT format_string('[%-(8d]', -CAST(12 AS BIGINT));

SELECT format_string('[%+08d]', CAST(12 AS BIGINT));

SELECT format_string('[% 08d]', CAST(12 AS BIGINT));

SELECT
  format_string('[%+08d]', -CAST(12 AS BIGINT)),
  format_string('[% 08d]', -CAST(12 AS BIGINT));

SELECT format_string('[%+,12d]', CAST(1234567 AS BIGINT));

SELECT
  format_string('%d', CAST(-9223372036854775808 AS BIGINT)),
  format_string('%(,d', CAST(-9223372036854775808 AS BIGINT));

SELECT format_string('[%(08d]', value)
FROM (VALUES (-CAST(12 AS BIGINT)), (-CAST(1234 AS BIGINT))) AS t(value);

SELECT format_string('[%(012.2f]', -CAST(1234.50 AS DECIMAL(10, 2)));

SELECT
  format_string('[%010.2f]', CAST('NaN' AS DOUBLE)),
  format_string('[%010.2f]', CAST('Infinity' AS DOUBLE)),
  format_string('[%010.2f]', CAST('-Infinity' AS DOUBLE));

SELECT format_string('NaN: %f', CAST('NaN' AS DOUBLE));

SELECT format_string('Infinity: %f', CAST('+Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %f', CAST('-Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %(f', CAST('-Inf' AS DOUBLE));

SELECT format_string('NaN: %e', CAST('NaN' AS DOUBLE));

SELECT format_string('NaN: %E', CAST('NaN' AS DOUBLE));

SELECT format_string('NaN: %g', CAST('NaN' AS DOUBLE));

SELECT format_string('NaN: %G', CAST('NaN' AS DOUBLE));

SELECT format_string('NaN: %a', CAST('NaN' AS DOUBLE));

SELECT format_string('NaN: %A', CAST('NaN' AS DOUBLE));

SELECT format_string('Infinity: %e', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %E', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %g', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %G', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %a', CAST('+Inf' AS DOUBLE));

SELECT format_string('Infinity: %A', CAST('+Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %e', CAST('-Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %E', CAST('-Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %g', CAST('-Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %G', CAST('-Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %a', CAST('-Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %A', CAST('-Inf' AS DOUBLE));

SELECT format_string('Infinity: %+f', CAST('+Inf' AS DOUBLE));

SELECT format_string('Negative Infinity: %(e', CAST('-Inf' AS DOUBLE));

SELECT format_string('Large: %d', 9223372036854775807);

SELECT format_string('Grouped large: %,d', 9223372036854775807);

SELECT format_string('Zero precision: %.0f', 3.14159);

SELECT format_string('High precision: %.10f', 3.14159);

SELECT format_string('Scientific: %.3e', 1234.56789);

SELECT format_string('Wide: %20s|', 'test');

SELECT format_string('Wide left: %-20s|', 'test');

SELECT format_string('Unicode: %c', 8364);

SELECT format_string('Emoji: %c', 128512);

SELECT format_string('%+ d', 42);

SELECT format_string('% +d', 42);

SELECT format_string('%-0d', 42);

SELECT format_string('%5n');

SELECT format_string('Large hex: %x', CAST(9223372036854775807 AS BIGINT));

SELECT format_string('Large octal: %o', CAST(9223372036854775807 AS BIGINT));
