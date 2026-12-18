-- A selective filter on a nested leaf (actor.id) over one value: row groups whose shredded statistics exclude it are skipped.
SELECT count(*) AS n, count(DISTINCT variant_get(v, '$.repo.id', 'bigint')) AS repos
FROM events
WHERE variant_get(v, '$.actor.id', 'bigint') = 1000007
