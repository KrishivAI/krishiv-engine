-- The whole value of every event: no path is read, so the shredded columns are put back together.
SELECT sum(length(CAST(v AS STRING))) AS json_chars, count(*) AS n
FROM events
