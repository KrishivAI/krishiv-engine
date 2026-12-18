-- Pull request churn: typed leaves under a payload that differs by event type, and a boolean.
SELECT variant_get(v, '$.payload.pull_request.merged', 'boolean') AS merged,
       count(*) AS n,
       sum(variant_get(v, '$.payload.pull_request.additions', 'bigint')) AS additions,
       sum(variant_get(v, '$.payload.pull_request.deletions', 'bigint')) AS deletions
FROM events
WHERE variant_get(v, '$.type', 'string') = 'PullRequestEvent'
GROUP BY 1
ORDER BY merged
