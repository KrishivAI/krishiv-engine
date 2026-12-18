-- Busiest repositories: a nested bigint path (repo.id) grouped, and a string path beside it.
SELECT variant_get(v, '$.repo.id', 'bigint') AS repo_id, count(*) AS n
FROM events
GROUP BY 1
ORDER BY n DESC, repo_id
LIMIT 20
