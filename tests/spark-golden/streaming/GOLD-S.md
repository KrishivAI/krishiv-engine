# GOLD-S: Spark 4.2.0 streaming goldens

Observed from real Spark 4.2.0 runs in local mode. Each topic directory holds `spark-4.2.0.json`, written by
`tests/scripts/gen_streaming_<topic>_goldens.py` over the shared `tests/scripts/streaming_golden_lib.py`; the usage line
is in each generator's docstring. Never edit the JSON by hand. Each topic's `README.md` states the rules its run shows,
with Spark source lines at v4.2.0. `watermark/` (S5, #1389) has its own generator.

| topic | what it pins |
|---|---|
| `errors/` | class, SQLSTATE and message of trigger, sink, output-mode, source-option and API-misuse failures |
| `triggers/` | how `AvailableNow` and `Once` split files into epochs under `maxFilesPerTrigger` and `latestFirst`; the captured end of an `AvailableNow` run |
| `batch-ids/` | which runs produce a batch, how ids continue across runs, and replay of a failed batch under the same id |
| `foreach-batch/` | calls of a raising function, two actions on one batch, a function with no action |
| `progress/` | progress JSON fields and listener events: before the first batch, available-now, idle, a failed query, a listener that raises |
| `rtm/` | what Real-Time Mode runs and rejects on 4.2.0, and the 4.3.0 preview column (needs a Kafka broker, see the generator); `beyond.json` names the tests owed for what Krishiv's continuous profile does beyond it |

`exclusions.json` lists the cases Krishiv does not run yet. A change that makes a case run removes its entry.

## Real-Time Mode parity (P4-T009)

| query shape, update mode, Kafka source | Spark 4.2.0 | Spark 4.3.0 |
|---|---|---|
| projection, filter | runs | runs |
| stream-static broadcast join | runs | runs |
| grouped aggregation, tumbling-window aggregation | rejected | runs |
| `dropDuplicates` | rejected | runs |
| stream-stream join | rejected | rejected |
| session window | rejected (session windows do not support update mode) | rejected |
| union of identical sources | rejected | rejected |

Both versions reject append and complete output, the rate and file sources, and the `foreachBatch` and memory sinks.
JVM `transformWithState` is not captured. In Krishiv, stream-stream joins and session windows in continuous mode are
planned `krishiv.*` extensions and stay rejected on the Spark trigger path without the opt-in; the opt-in does not exist
until the continuous runtime does.
