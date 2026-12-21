# Spark 4.2.0: event-time temporal joins and the LOOKUP hint (0.4 row S18, step 0)

Status: **observed on a real Spark 4.2.0 run**. `spark-4.2.0.json` is written whole by
`tests/scripts/gen_stream_join_temporal_goldens.py --version 4.2.0`; nothing in it is hand-edited. The run used classic
PySpark in local mode (`local[2]`, in-memory catalog, session time zone UTC, 2 shuffle partitions) inside the pinned
`apache/spark:4.2.0` image (digest in `bench/baselines/docker-compose.yml`), because the server has no JDK:

```text
docker run --rm -u root -v "$PWD:/w" -w /w --entrypoint bash apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -c \
  'export PYTHONPATH=/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip);
   python3 tests/scripts/gen_stream_join_temporal_goldens.py --version 4.2.0'
```

Spark 4.x has neither join. Krishiv keeps exactly this behaviour unless
`krishiv.experimental.streaming.temporalJoin.enabled` / `krishiv.experimental.streaming.lookupJoin.enabled` is true
(design `krishiv-internal/design/0.4-S18-temporal-lookup-joins.md` §1).

## What the file holds

- `left` / `right`: the rows of `l (k, t, v)` and `r (k, t, w)`. `l` and `r` are temp views over JSON; `rt` is a
  parquet table in the session catalog with `r`'s rows; `ls` is `l` read as a stream.
- `cases`: `FOR SYSTEM_TIME AS OF` / `TIMESTAMP AS OF` on the right side of a join, batch and with a streaming left
  side. What the run showed: an expression that refers to a column fails at analysis with `_LEGACY_ERROR_TEMP_0056`
  (no SQLSTATE, "Invalid time travel spec: timestamp expression cannot refer to any columns."), on a view and on a
  table, batch and streaming alike; a constant (or `current_timestamp()`) on a relation without time travel fails with
  `UNSUPPORTED_FEATURE.TIME_TRAVEL` (0A000) naming the relation.
- `lookup_hint`: `/*+ LOOKUP(...) */` on a batch join and on a stream-static join (memory sink, `availableNow`).
  `warnings` holds the hint lines the JVM logged (`WARN HintErrorLogger: Unrecognized hint: LOOKUP(r)`, the arguments
  printed as given); `plan` is the optimized plan from its join down (expression ids scrubbed; a streaming plan's
  nodes carry `~`); `rows` the result. The hint is dropped and the join runs as without it; next to `BROADCAST(r)` the
  broadcast hint still applies. A `'key'='value'` argument is a `PARSE_SYNTAX_ERROR` (42601).
