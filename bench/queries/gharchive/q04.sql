-- A selective filter on a typed leaf: payload.push_id grows with the event order, so the range holds the first
-- ~5,000 pushes of the synthetic hour and row groups outside it are skipped (K2). Equality would select one row;
-- a range is the same test. The bounds are the synthetic hour's: the real hour's are set from its data when it is measured.
SELECT count(*) AS n, count(DISTINCT variant_get(v, '$.repo.id', 'bigint')) AS repos
FROM events
WHERE variant_get(v, '$.payload.push_id', 'bigint') BETWEEN 17000000000 AND 17000009999
