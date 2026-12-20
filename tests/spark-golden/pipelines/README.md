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
`spark-sql`, which is how the 4.1.0 and 4.3.0 files were captured.
