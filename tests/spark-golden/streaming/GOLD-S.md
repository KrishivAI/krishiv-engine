# GOLD-S: Spark 4.2.0 streaming goldens

Observed from real Spark 4.2.0 runs in local mode. Each topic directory holds `spark-4.2.0.json`, written by
`tests/scripts/gen_streaming_<topic>_goldens.py` over the shared `tests/scripts/streaming_golden_lib.py`; the usage line
is in each generator's docstring. Never edit the JSON by hand. `watermark/` has its own generator and README.

| topic | what it pins |
|---|---|
| `errors/` | class, SQLSTATE and message of trigger, sink, output-mode, source-option and API-misuse failures |
| `triggers/` | how `AvailableNow` and `Once` split files into epochs under `maxFilesPerTrigger` and `latestFirst`; the captured end of an `AvailableNow` run |
| `batch-ids/` | which runs produce a batch, how ids continue across runs, and replay of a failed batch under the same id |
| `foreach-batch/` | calls of a raising function, two actions on one batch, a function with no action |

`exclusions.json` lists the cases Krishiv does not run yet. A change that makes a case run removes its entry.
