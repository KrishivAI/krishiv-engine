# Spark Declarative Pipelines: recorded behaviour

What Spark does where the pipelines design (P4 M4, P4-T044) needs ground truth. Each answer below is read off
`spark-4.2.0-probe.txt`; the number is the scenario in that file.

| # | Question | Spark 4.2.0 |
|---|---|---|
| 1 | Layout under `storage` | `_checkpoints/<catalog>/<schema>/<table>/<flow>/<n>/`, streaming flows only. A full refresh starts `<n+1>` and keeps the old folder |
| 2 | A dataset removed from the source | Its table and rows are kept |
| 3 | `--refresh` / `--full-refresh` of an unknown name | No error. Every flow is `EXCLUDED` and the run is `COMPLETED`; with `a,nope` only `a` runs |
| 4 | `CREATE MATERIALIZED VIEW` / `STREAMING TABLE` outside a pipeline | `UNSUPPORTED_FEATURE.CREATE_PIPELINE_DATASET_QUERY_EXECUTION` (0A000), the same on 4.1.0 and 4.3.0. `REFRESH MATERIALIZED VIEW m` is read as `REFRESH <path>` and refused |
| 5 | `dry-run` | `Run is COMPLETED.`; creates no table and no `storage`. An unresolved column and a cycle fail it |
| 6 | A changed materialized view | Recomputed and replaced on the next run, including a changed column type and a new column. `CREATE OR REPLACE MATERIALIZED VIEW` is `PARSE_SYNTAX_ERROR`, in a pipeline file too |
| 7 | Selection | Exactly the named datasets run. Downstream datasets are not included. `--refresh a --full-refresh s` runs both; a name in both lists is `IllegalArgumentException`. Datasets outside the selection are untouched |
| 8 | `storage` holding another pipeline's checkpoints | Not detected: the checkpoint is matched by table name. Over the same source the run completes with an **empty table**; over another source it fails with `STREAM_FAILED` |
| 9 | A spec without `storage` | `PIPELINE_SPEC_MISSING_REQUIRED_FIELD`, for `run` and `dry-run` |

Spark 4.1.0 gives the same answers (`spark-4.1.0-probe.txt`, all nine scenarios). The two files differ in the order of
some events, in how `DESCRIBE` output is laid out, and in one `INVALID_HANDLE.SESSION_CLOSED` line that 4.1.0 logs in
scenario 1. The `Time taken` text of `spark-sql` is removed from both.

## The Spark Connect messages

`spark-4.2.0-wire.txt` records what the stock client sends for a pipeline and what Spark answers, through a proxy
(`probe_wire.py`). Its first part runs `spark-pipelines` against one project; its second part sends commands that the
stock client does not send, for the error classes.

| Question | Spark 4.2.0 |
|---|---|
| Order of the commands | `create_dataflow_graph` (the spec's configuration as `sql_conf`), the Python definitions, one `define_sql_graph_elements` per SQL file, `start_run` |
| Results | A graph id; a `resolved_identifier` for each output and flow (table name only for a temporary view and an unqualified sink); nothing for a SQL file; one event per message for a run |
| Python flow functions | Their commands carry a `PipelineAnalysisContext` extension with the graph id and, inside a flow function, the flow name. `spark.sql(...)` there arrives as a `sql_command` and succeeds although its table does not exist yet |
| Events | `Flow <name> is QUEUED.`, `is PLANNING.` (materialized views only), `is STARTING.`, `is RUNNING.`, `has COMPLETED.`; `Flow '<name>' is EXCLUDED.` and `Flow '<name>' has FAILED.` quote the name; `Run is COMPLETED.` ends the run and is the only event of a dry run |
| A failing flow | Tried three times, then the command fails with the exception of the run |
| An unknown, dropped or other session's graph id | `DATAFLOW_GRAPH_NOT_FOUND` (KD011); dropping one is not an error |
| Definition errors | Duplicate names and unknown catalogs or schemas are accepted by `define_output` and `define_flow`; duplicates fail the run with `PIPELINE_DUPLICATE_IDENTIFIERS` |
| Statements in a SQL file | `SET`, `USE`, `CREATE VIEW` and pipeline definitions; others are `PIPELINE_SQL_GRAPH_ELEMENT_REGISTRATION_ERROR` (42000). Definitions before the failing statement stay registered |
| `start_run` without `storage` | `IllegalArgumentException`, "Storage must be specified to start a run."; a relative path is `PIPELINE_STORAGE_ROOT_INVALID` (42K03) |
| `start_run` twice on one graph | Refused: `SPARK_CONNECT_ILLEGAL_STATE.EXECUTION_STATE_EXECUTE_HOLDER_ALREADY_EXISTS_GRAPH` (XXSC0). Each `spark-pipelines` call creates its own graph |
| A partition column that is not last in a materialized view | The run fails with `INTERNAL_ERROR`, "Corrupted table metadata" |

The same probe on the other versions gives the same messages, apart from the order of the events of flows that run in
parallel. Spark 4.3.0 has no other difference. Spark 4.1.0 has two:

| Command | 4.1.0 | 4.2.0 and 4.3.0 |
|---|---|---|
| `define_flow` without details | `INTERNAL_ERROR`, "This oneOf field in spark.connect.Relation is not set: RELTYPE_NOT_SET" | `UnsupportedOperationException`, "Unsupported DefineFlow details case: DETAILS_NOT_SET" |
| `start_run` twice on one graph | `IllegalStateException` without an error class | The class above; the sentence about the graph is the same |

## Re-running

The image has PySpark but not the client's Python packages; install them into a folder and mount it. From this
folder, about 15 minutes:

```sh
deps=$(mktemp -d)
uv pip install --target "$deps" --python-version 3.10 --python-platform x86_64-unknown-linux-gnu --only-binary :all: \
  pyyaml grpcio==1.76.0 grpcio-status==1.76.0 pandas==2.2.3 pyarrow==18.1.0 googleapis-common-protos zstandard 'protobuf<7'
docker run --rm --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 -e SPARK_HOME=/opt/spark \
  -e PYTHONPATH=/deps:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
  -v "$deps":/deps:ro -v "$PWD":/probe:ro --entrypoint python3 \
  apache/spark@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 -B /probe/probe_sdp.py
```

Scenario names can follow the script path to run a subset (`plain`, `unknown`, `foreign`, ...). `plain` needs only
`spark-sql`, which is how the two `-plain` files were captured.

`probe_wire.py` runs the same way, in about four minutes; pass `stock` or `raw` for one of
its parts.
