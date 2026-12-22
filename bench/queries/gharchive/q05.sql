-- Pushes: typed leaves under the PushEvent payload, grouped by ref. Their leaves are typed in the Spark file; the
-- pull request payload is not (7% of rows, under the inference's cut-off).
SELECT variant_get(v, '$.payload.ref', 'string') AS ref,
       count(*) AS n,
       sum(variant_get(v, '$.payload.distinct_size', 'bigint')) AS distinct_commits
FROM events
WHERE variant_get(v, '$.type', 'string') = 'PushEvent'
GROUP BY 1
ORDER BY n DESC, ref
