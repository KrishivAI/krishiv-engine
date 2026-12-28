# Spark Connect client smoke runs (Go and Scala)

Smoke runs of two Apache Spark Connect clients against `krishiv server`:
the Go client (`github.com/apache/spark-connect-go/v40`) and the Scala client
(`org.apache.spark:spark-connect-client-jvm_2.13`). They show which client-side calls work
against Krishiv today; `run.sh` itself stays report-only, but the CI job fails on any Go or Scala check that does not pass (`report.py --strict`; P3 plan rows PR-39 / PR-40, IE-7a).
The Python client is covered by the Connect goldens and the Python suites; the Apache Rust client
is a separate CI test.

## Run

The Go and Scala clients run in containers on the host network (`golang` and `virtuslab/scala-cli`, pinned by
tag and digest at the top of `run.sh`; Renovate bumps them) and need Docker. The default list also runs
`delta`, which needs `uv`. python3 is needed for every run.

```text
cargo build -p krishiv-cli --features server
tests/connect-clients/run.sh --server-bin target/debug/krishiv        # starts and stops the server
tests/connect-clients/run.sh --remote sc://localhost:15002 --clients go   # an already running server
```

`--out DIR` (default `target/connect-clients`) receives `go.json`, `scala.json`, `summary.md` and,
when the script starts the server, `server.log`. The exit status is 0 whenever the runs happened;
`python3 report.py DIR --strict` exits 1 if any check did not pass.
The same query list also runs against real Spark (`apache/spark:4.1.0`,
`sbin/start-connect-server.sh`) as a baseline: when a check fails there, the check is wrong.

## What runs

`queries.json` is shared by both clients: 18 SQL checks (literals, arithmetic, strings, aggregates,
joins, windows, a CTE, NULL handling, decimals and dates as strings, arrays, empty results) and
three error checks (`DIVIDE_BY_ZERO`, `UNRESOLVED_COLUMN`, `PARSE_SYNTAX_ERROR`: the error class must
appear in the client's exception). Each client renders a value as `NULL` or its plain string form, so
the expected rows are strings. Four API checks per client are not SQL strings: row count, schema field
names, a config round trip and a collect.

## Delta reads and TPC-DS (pyspark client)

Two more runs use the pinned pyspark client of `bench/` (run with `uv`, no Docker) and write their own summaries:

- `delta` (`delta_read.py`, default in `run.sh`): reads the Spark-written tables of `tests/fixtures/delta-4.4.1`
  three ways (`SELECT` from ``delta.`path` ``, `read.format("delta").load`, `read.load(format=...)`) and compares the
  rows with what Spark recorded in each `EXPECTED.json`; the table Krishiv refuses on purpose must fail with an error
  class. Needs a server built with the `delta` cargo feature (`cargo build -p krishiv-cli --features server,delta`);
  without it every read says `DATA_SOURCE_NOT_FOUND`. Output: `delta-read.json`, `delta-read-summary.md`.
- `tpcds` (`tpcds_connect.py`, `--clients tpcds --tpcds-data DIR`): registers the TPC-DS tables with
  `CREATE TEMPORARY VIEW .. USING parquet` and runs the 99 queries of `bench/queries/tpcds`; the report lists each
  failing query's error class. `--reference sc://..` adds a second server (Spark) on the same files and compares row
  counts. With `--tpcds-answers SF` the rows are checked against DuckDB's stored answers and a mismatch fails the run;
  the nightly job `tpcds-sf1` does so at SF1. Output: `tpcds.json`, `tpcds-summary.md`.
  For timings use `krishiv-bench run --engine krishiv-connect --suite tpcds` (`bench/README.md`).

The Go client also runs seven relation checks (`go/relations.go`, names `rel_*`): a local relation, filter and
project, group-by aggregate, sort and limit, inner join, union and distinct, and a temp view read back by SQL. They
build plans from DataFrame calls, so the server sees `LocalRelation`, `Filter`, `Aggregate`, `Join` and the other
relations a SQL string never sends (IE-7a). They pass on Krishiv today.

The Scala client runs the same seven plus ten more (`rel_left_outer_join`, `rel_with_column_drop`, `rel_window_row_number`,
`rel_explode`, `rel_drop_duplicates`, `rel_na_fill`, `rel_with_column_renamed`, `rel_range_sample_count`, `rel_describe_count`,
`rel_join_using`); all pass on Krishiv today (IE-7b gap hunt).

Both clients also run config RPC checks beyond set/get: Go `api_config_unset_and_get_with_default`; Scala `rpc_config_get_option`,
`rpc_config_unset`, `rpc_config_get_all`, `rpc_config_is_modifiable` and `rpc_add_artifact_jar_refused` (Krishiv runs no JVM, so
`AddArtifacts` of a jar must fail with `KRISHIV_UNSUPPORTED_FEATURE` and leave the session usable). The Go client has no artifact API.

To add a check, add an entry to `queries.json` (`rows`, or `error` for a failing statement); both
clients pick it up. Keep values to integers, strings and booleans (cast anything else to a string in
the query) so the two clients' renderings agree.

CI: `.github/workflows/connect-clients.yml` (manual and weekly) builds the server, runs this script
and writes `summary.md` to the job summary. Tests of the report script: `python3 -m pytest` in this
directory.

Note: `error_divide_by_zero` expects Spark's ANSI behaviour (4.x default). Spark 3.5 returns NULL for `1 / 0`, so the check is for 4.x servers only.
