--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT is_variant_null(NULL);

SET spark.sql.ansi.enabled=true;

SELECT is_variant_null(NULL);

SET spark.sql.ansi.enabled=false;

SELECT is_variant_null('null');

SELECT is_variant_null(1);

SELECT is_variant_null(X'00');

SELECT is_variant_null(named_struct('metadata', X'010000', 'value', 'null'));

SELECT is_variant_null(named_struct('value', X'00'));

SELECT is_variant_null(NULL, NULL);
