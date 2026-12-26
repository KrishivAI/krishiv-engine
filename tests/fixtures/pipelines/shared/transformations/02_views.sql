CREATE TEMPORARY VIEW shared_keyed AS SELECT k, v FROM shared_events WHERE k IS NOT NULL;

CREATE MATERIALIZED VIEW shared_counts AS SELECT k, count(*) AS n FROM shared_keyed GROUP BY k;

CREATE MATERIALIZED VIEW shared_total AS SELECT sum(n) AS total FROM shared_counts;
