-- A filter on a typed leaf (type = 'PushEvent') and a sum over a payload path that only that type has.
SELECT count(*) AS pushes, sum(variant_get(v, '$.payload.size', 'bigint')) AS commits
FROM events
WHERE variant_get(v, '$.type', 'string') = 'PushEvent'
