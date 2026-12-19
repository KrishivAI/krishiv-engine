-- The merged schema of every event: variant_get reads nothing here, the whole value is rebuilt.
SELECT length(schema_of_variant_agg(v)) AS schema_chars, count(*) AS n
FROM events
