-- Events per type: a top-level string path, grouped.
SELECT variant_get(v, '$.type', 'string') AS type, count(*) AS n
FROM events
GROUP BY 1
ORDER BY n DESC, type
