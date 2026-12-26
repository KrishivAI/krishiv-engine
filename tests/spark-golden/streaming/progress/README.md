# Spark streaming: query progress and listener events (0.4 rows F-4 and F-5)

Observed on real Spark runs in local mode (3.5.9, 4.2.0, 4.3.0); each `spark-<version>.json` is written whole by
`tests/scripts/gen_streaming_progress_goldens.py` (usage in its docstring), never edited by hand. Values that change
from run to run are stored as `<long>`, `<double>` or `<string>`; objects are lists of `[key, value]` pairs, so field
order is part of the golden.

Krishiv does not check itself against these yet.

## Rules the runs show

1. **4.2.0 and 4.3.0 gave the same observations.** 3.5.9 differs as follows:
   - no `batchDuration` in a progress;
   - the noop sink's `description` is the Java object name (`...NoopTable$@<hash>`), not `NoopTable`;
   - fewer state-store `customMetrics`;
   - a failed query's terminated event has a null `errorClassOnException` (4.x: `USER_RAISED_EXCEPTION`).
2. **`spark.sql.streaming.numRecentProgressUpdates=N` kept N-1 progresses** in these runs: with 1, `recentProgress` is
   empty and `lastProgress` is None (`recent-progress-limit-one`, `recent-progress-limit-two`).
3. **A query that has not run a batch** has `lastProgress` None and `recentProgress` `[]` (`progress-of-a-new-query`).
4. **The event-time window query ran three batches**, the last without input, and its progresses carry `eventTime`
   (`event-time-window`).
5. **An idle query sends an idle event**, not a progress (`idle`).
6. **A failing query sends started, then terminated**, with no progress (`failing-query`).
7. **A listener that raises did not stop the query or the other listener** (`failing-listener`).
