# bench/ — Krishiv benchmark harness (P0-T17/18/19)

Python (uv) harness that runs query suites against engine adapters and records JSON + a Markdown comparison.
Datasets and results live **outside the repo** in `$KRISHIV_DATA` (default `~/krishiv-data`):

```
$KRISHIV_DATA/tpch/sf1/*.parquet   tpcds/sf1/   clickbench/   nexmark/   zipf/   memcap/v1/<rows>/   micro/v1/<size>/
$KRISHIV_DATA/manifests/*.sha256   (sha256sum -c compatible, relative paths)
$KRISHIV_DATA/results/*.json       report_<suite>_sf<N>.md
```

## Quick start
```bash
cd bench && uv sync
export KRISHIV_DATA=$HOME/krishiv-data
datasets/gen.sh tpch --sf 1                    # tpchgen-cli (cargo install tpchgen-cli) -> Parquet + manifest
docker compose -f baselines/docker-compose.yml up -d     # Spark 4.2 Connect + MinIO (project krishiv-bench)
datasets/gen.sh tpch-dbgen --sf 1              # official-answer reference data
uv run krishiv-bench run --engine duckdb --suite tpch --sf 1 --dataset tpch-dbgen
uv run krishiv-bench run --engine spark-connect --suite tpch --sf 1 --dataset tpch-dbgen
uv run krishiv-bench report --suite tpch --sf 1 --dataset tpch-dbgen   # -> $KRISHIV_DATA/results/report_tpch-dbgen_sf1.md
uv run pytest                                            # harness + Zipf generator tests
docker compose -f baselines/docker-compose.yml stop      # stop (containers and volumes kept; `down` is denied in agent settings)
```
Useful flags: `--iterations 5 --warmup 2 --queries q01,q05 --timeout 600 --duckdb-threads N --duckdb-memory-limit 12GB --spark-remote sc://host:port`.
For publishable numbers run from a clean committed tree (the result JSON records commit + `dirty`).

## Baselines (`baselines/docker-compose.yml`, project `krishiv-bench`)
| Service | Image | Host port | Notes |
|---|---|---|---|
| spark | `apache/spark:4.2.0` | 15002 (Connect), 14040 (UI) | `local[*]`, driver `SPARK_DRIVER_MEMORY` (default 8g), container cap `SPARK_MEM_LIMIT` (default 12g; the benchmarks page's TPC-H baseline uses 20g in 28g, Krishiv's engine memory and scope), `$KRISHIV_DATA` mounted **read-only** at `/data` |
| minio | `cgr.dev/chainguard/minio` (digest-pinned, RELEASE.2026-11-09; Docker Hub no longer serves `minio/minio`; runs as root to keep an existing volume) | 19100 (S3), 19101 (console) | own instance, creds `krishiv` / `krishiv-bench-secret`; unrelated to `bench-minio` |
| kafka | `apache/kafka:4.0.0` (KRaft, 1 node) | 19092 | profile `kafka`: `docker compose ... --profile kafka up -d` |

### Spark baseline of the benchmarks page (method)
The TPC-H Spark column of the 0.2 benchmarks page (first run 2026-11-10/11 on the laptop, 12 cores, 62 GB) is
measured with this compose service and the harness's `spark-connect` engine:
- Spark 4.2.0 (`apache/spark:4.2.0`), Spark Connect, `local[*]` (12 cores), Spark 4 defaults (`spark.sql.ansi.enabled`
  not set: Spark 4's default, on),
  `spark.sql.shuffle.partitions=24`, `SPARK_DRIVER_MEMORY=20g` in `SPARK_MEM_LIMIT=28g`: Krishiv's engine memory
  (`--memory-limit 20g`) and process scope (28 GB). Client `pyspark[connect]==4.2.0`; Spark's times include the
  Connect round trip (one query, results collected to the client).
- `krishiv-bench run --engine spark-connect --cold --iterations 2 --warmup 0 --min-mem-avail 0.3`: the page cache is
  dropped for the dataset before every run; the median (for two runs, their mean) is reported. `--min-mem-avail 0.3`
  because the JVM keeps its heap between queries: under the default 0.75 the memory guard waits for MemAvailable and
  then marks the runs invalid on a 62 GB box with a 28 GB container.
- SF10 (`tpch-duckdb/sf10`, `--timeout 1800`) and SF100 (`tpch/sf100`, `--timeout 3600`), the same Parquet files as
  Krishiv's and DuckDB's `reproduce --cold` rows of the same night. SF1000: one query per `run`, two cold runs each,
  every run capped at 1,800 s, in query order, until a deadline; a run past the cap is cancelled (`interruptAll`) and
  the query is listed as not finished.
- Results are checked by row count against Krishiv's and DuckDB's (the harness has no answer values for these
  datasets): every SF10 and SF100 query returned the same row count as that night's `reproduce`, and every finished
  SF1000 query the same as the 2026-11-08 `reproduce` at SF1000 (`20261108T224018Z_reproduce_tpch_sf1000.json`).
- `SPARK_DRIVER_MEMORY` is also a variable Spark reads itself: exported in a shell that also runs the local
  `spark-local` engine, it resizes that engine's driver too.
- The service is stopped after the night (`docker compose stop spark`): its JVM holds its heap.

Ports are env-overridable (`SPARK_CONNECT_PORT`, `MINIO_S3_PORT`, `KAFKA_PORT`, ...). Spark 4.2.0 is the newest 4.2.x
published on Docker Hub (verified 2026-10-16 via `docker manifest inspect`); the client is pinned to
`pyspark[connect]==4.2.0` to match. Smoke test: `SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate().sql("SELECT 1").collect()`.

## Adapters (`src/krishiv_bench/adapters/`)
Interface (`base.Engine`): `setup(dataset)` registers Parquet tables as views (no pre-loading, for parity), `run(query)`
returns all rows, `teardown()`; optional `begin_measure()/end_measure()` bracket each timed run for peak RSS / CPU / spill.
- `duckdb` (in-process, `memory_limit` 12GB to match Spark's container cap): peak RSS = `/proc/self` VmHWM reset with `clear_refs` before each run
  (whole harness process; its pre-run RSS is recorded as `baseline_rss_bytes`, as every adapter does); spill = null.
- `spark-connect`: same VmHWM/`clear_refs` method on the server JVM (`pgrep -x java` + `docker exec`, failures raise); CPU-s from `/proc/<pid>/stat`;
  spill = null (Spark spill is available via the REST API :14040 but not collected yet). Host data path is rewritten to `/data`.
- `krishiv-connect`: starts `krishiv server --port 0 --connect-port 0` on loopback (binary: `--runner`, `$KRISHIV_BENCH_SERVER`, else `<target>/dist/krishiv`), reads the bound `sc://` address from its stdout and drives it with the pinned pyspark client like `spark-connect` (Arrow results, no path rewrite). Peak RSS, CPU-s and I/O are those of the server process tree, so against `krishiv` it shows the Connect round-trip cost (P3-PR-53a). Needs a `krishiv` build with the `server` feature. The server starts from the runner's settings (`krishiv.memory.limit=12g`, session time zone UTC) unless `--krishiv-conf` sets them.
- `krishiv-flightsql`: the same server, driven over Arrow Flight SQL with `adbc-driver-flightsql` (not a bench dependency: install `adbc-driver-flightsql==1.13.0` in the environment that runs it; the server needs the `flight-sql` feature, `cargo build --profile dist -p krishiv-cli --features flight-sql`). One connection (one server session, the driver's cookie middleware on), each run timed around `execute` + `fetch_arrow_table`. A timeout cancels the statements in flight with `adbc_cancel` and keeps the session; if that fails, the next statement opens a new connection, and the old one is closed when its last statement returns.
- The three session modes (`krishiv-python`, `krishiv-connect`, `krishiv-flightsql`) register each table as `CREATE TABLE IF NOT EXISTS t USING parquet LOCATION '...'`, so they plan the same scans (the server reads no temporary view over Spark Connect on main: see `adapters/session_modes.py`).
- `krishiv-python`: the `krishiv` wheel in the harness's own process (install the wheel under test in the environment that runs it): `sql(..).toArrow()`, the runner's settings by default. Peak RSS, CPU-s and I/O are the harness process's (the peak includes the harness itself).
- Clock: `run` times every run with the engine's Arrow `timed_run` (for `krishiv` the runner's own seconds, for DuckDB the result as an Arrow table), then one untimed `run` gives the rows the answer checks read; a failure of that run keeps the timings and marks the answer check `error`. `--no-timed-run` puts the harness's clock around the row fetch instead (for `krishiv` that adds the result's Parquet write and read, 5-32 ms + 1-23 ms a query on TPC-DS SF10): results from before 2026-12 were all timed that way and are not comparable with the default on short queries. The record's `timed_run` says which clock a result used, and `report` warns when the two are mixed. The result also records `setup_s` (the runner or server start and the table registration, never the harness's own first Parquet read, which `--no-timed-run` takes before it; `krishiv-python` imports the wheel before it) and each query's `warmup_times_s` (the first run of a fresh session when `--warmup 1`). `--krishiv-conf KEY=VALUE` (repeatable) reaches all four Krishiv modes. The session modes use every core the process may run on (no config key sets their compute threads), so `--duckdb-threads` other than that count is refused for them; use `taskset`. Without `--duckdb-threads`, `krishiv` (the runner) gets the same count, the cores this process may run on, not `os.cpu_count()`, so all four modes run alike under `taskset`. With `$KRISHIV_BENCH_QUERY_LOG` set to a directory, the session modes write the new rows of `system.queries` there after every query (`<engine>-<start ms>-<seq>.parquet`), and before each run an untimed marker statement `SELECT '<query> <warmup|run> <i> attempt <n>' AS krishiv_bench_mark` names the statement that follows, so the engine's `wall_ns` pairs with the harness's seconds per run. `run --suite clickbench` reads `$KRISHIV_DATA/clickbench` (no scale factor directory).
  Spark runs with Spark 4 defaults (ANSI mode on) and `spark.sql.shuffle.partitions=24`. The JVM retains its heap, so Spark peaks are cumulative/order-dependent.
  Probes run outside the timed region (a few ms; no sampler thread).
- `krishiv`: drives `krishiv-bench-runner` (`dist`-profile build of `krishiv-session` like the shipped artifacts and DuckDB's optimized build, bench-only crate, not the public CLI) over a stdin/stdout
  line protocol until the Python facade can execute queries. Tables are Parquet views registered at `setup()`; `timed_run` reports
  runner-side seconds, `run` dumps the result to Parquet (outside the timed region) and returns the rows for correctness checks.
  Build (always `dist` at the shipped x86-64-v3 level; the runner refuses to start on a CPU without it), with branch alignment on x86-64:
  `cargo xtask pgo runner` on x86-64 Linux: `RUSTFLAGS='-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries'` plus the checked-in PGO profile of the shipped builds (`-Cprofile-use=... -C llvm-args=-pgso=false`, from `cargo xtask pgo use`), then `cargo build --profile dist --locked --target x86_64-unknown-linux-gnu -p krishiv-cli -p krishiv-bench-runner --features krishiv-cli/<the release features>` (the profile applies only to that invocation's crate ids; it checks them with `cargo xtask pgo check-ids`) and a copy to `target/dist/`. The same command line without the profile flags gives the unprofiled build (an A/B of PGO itself); on arm64: `-C target-cpu=neoverse-n1`, no alignment flag, no profile; on macOS arm64 a plain `cargo build --profile dist`, the level the Mac binaries and wheels ship at.
  The alignment flag keeps jumps off 32-byte boundaries: on Intel cores with the JCC erratum (the laptop) four plain builds of one commit spread 2.9% in user cycles on six scan-bound TPC-H queries from code placement alone, and two aligned builds agree to 0.01%; on Ice Lake and Zen 2 it was neutral (research `gap-ledger.md` §4 item 11). Shipped binaries do not use it yet.
  The result's engine `config` records `build_profile`, `target_cpu`, `branch_align` and `pgo` (`use`, `generate` or `off`; from `krishiv-bench-runner --build-info`). Override the path with `$KRISHIV_BENCH_RUNNER`.
  A runner that reports another CPU level (for example `target-cpu=default`, a plain `cargo build`) is refused: `reproduce` exits before it takes the bench lock, and every other command at the runner's `setup()`. A `default` runner is about 1.14x slower over TPC-H (research study 28; q04 1.59x), so its timings are not the product's. `KRISHIV_BENCH_ANY_BUILD=1` lets one run anyway, for a run that compares build levels; `bisect` builds its runners at the shipped level. A host no binary ships for (Windows, FreeBSD, macOS x86_64, other CPUs) is not judged. The `krishiv-connect` server binary is not checked: build it at the same level by hand, or its timings carry the same 1.14x.
- `polars` (lazy `scan_parquet` + `SQLContext`), `datafusion` (datafusion-python, fair spill pool), `spark-local` (Spark 4.2 `local[N]`, AQE on,
  `shuffle.partitions` = cores) and `sail` (pysail Spark Connect server on loopback, pinned pyspark client): used by `reproduce`, hosted by
  `worker.py` (one process session per engine). Versions are pinned in `pyproject.toml`/`uv.lock`; Java 21 must be on `PATH` for Spark.
- `clickhouse` (opt-in: `--engines duckdb,clickhouse,...`; a reference engine, not a compatibility target): ClickHouse 26.9 embedded through the pinned
  `chdb==4.4.0` wheel (same query engine and Parquet reader as `clickhouse-local`), one process session per engine like the others. Tables are views over
  `file('<parquet>', Parquet)`; `max_threads` = threads, `max_memory_usage` = the memory cap, GROUP BY / ORDER BY spill to
  `$KRISHIV_DATA/tmp/clickhouse-<pid>` past half of it, `join_use_nulls=1` (SQL outer-join semantics). The result records `chdb <wheel> (ClickHouse <engine version>)`.
  Install: nothing beyond `uv sync` (the wheel is hash-locked in `uv.lock`). `chdb` was chosen over a downloaded `clickhouse-local` binary because it is installed
  and version-pinned like every other engine here, so there is no separate download, checksum or PATH step; the engine is the same ClickHouse release. TPC-DS is not run for ClickHouse (`load_queries` stops with the reason).
- Adding Flink etc.: subclass `Engine`, register in `adapters/__init__.py`.
Per-engine SQL dialect overrides: `queries/<suite>/<engine>/qNN.sql` (TPC-H ClickHouse only; ClickBench is fetched and adapted in code).

## Memory-capped data engineering (`--suite memcap`)
Four data-engineering queries over a seeded synthetic star schema, each run in a fresh process under a hard memory cap.
```bash
uv run krishiv-datasets memcap --rows 10m 50m 150m     # -> $KRISHIV_DATA/memcap/v1/<rows>/ + manifests/memcap-v1-<rows>.sha256
uv run krishiv-bench reproduce --suite memcap --rows 150m --cap 4.5g --engines krishiv,duckdb,polars,spark --reps 3
uv run krishiv-bench reproduce --suite memcap --rows 150m --cap 4.5g --engines krishiv,duckdb --engine-memory 1g   # spill
uv run krishiv-bench run --engine duckdb --suite memcap --rows 10m --queries q3      # one engine (spark-local is accepted as spark)
uv run krishiv-bench report --suite memcap --rows 150m                                # -> $KRISHIV_DATA/results/report_memcap_150m.md
```
* **Data**: `sales` fact (`--rows` 10m/50m/150m; 5M-row part files, snappy, about 3.2 GB at 150m) and a 50,000-row `products` dimension; about 10 orders per customer.
  Fixed seed (`20261019`, one RNG stream per 5M-row chunk). `digest.json` in the dataset directory records the seed, the chunking, versions and sha256 content digests of the
  logical rows (independent of the Parquet encoder); the file digests are in the manifest. A dataset directory is never regenerated in place: a generator change is a new version directory (`v2`).
* **Queries** (`memcap_queries.py`): `q1_filter_agg` (filter on timestamp and status, group by store and status), `q2_join_agg` (fact-dimension join, group by category and brand),
  `q3_window_latest` (latest order per customer, `ROW_NUMBER()`), `q4_highcard_agg` (group by customer, about 15M groups at 150m). One SQL text for DuckDB, Krishiv and Spark (Krishiv spells the q1 timestamp literal as a cast to `TIMESTAMP_NTZ`, `sql_for`); Polars runs the same logic as expressions.
* **Runs**: `systemd-run --user --scope -p MemoryMax=<cap> -p MemorySwapMax=0` around one `memcap_child` process per (engine, query), 8 threads, so the kernel kills the whole tree above the cap.
  Engine memory settings (`--engine-memory`, default `3g`): DuckDB `memory_limit`, Krishiv `--memory-limit`, Spark `spark.driver.memory`; Polars has none. The result is written as Parquet inside the timed span.
  A run is `finished`, `killed` (the scope's `oom_kill` counter moved, or SIGKILL with the scope within 5% of the cap), `timeout` or `failed`; only finished runs are timed.
  Recorded per run: wall time (process start to exit, so it includes imports and session start, and the scope's start), the highest resident set of the tree (sampled every 10 ms from the scope's `memory.stat`:
  anonymous + mapped file + shared pages), the scope's `memory.peak` (`peak_cgroup_bytes`; what the cap acts on, includes reclaimable page cache), and the peak size of the engine's scratch directory as `spill_bytes`
  (DuckDB temp directory, Krishiv `krishiv.spill.dir`, Spark local dir; none for Polars). The scope disappears with its last process, so a kill is read from the last poll; the SIGKILL-near-cap rule covers a missed event.
* **Correctness before timing**: per query every engine first runs once untimed (validation); DuckDB's result is the reference (it runs first, even when it is not a reported engine) and each result is
  checksummed with DuckDB (row count, integer sums exactly, float sums within 1e-9 relative). An engine whose result differs is never timed on that query (verdict `mismatch`); an engine that could not
  produce a validated result keeps `unverified` until a later finished run is checked. Then `--reps` repetitions (default 3) with the engine order rotated per repetition.
* **Output**: `$KRISHIV_DATA/results/<ts>_memcap_<rows>_<cap>_<engine memory>.json` (machine, git, dataset digests, every run, per-engine summary); `report` gives, per query and engine, the median wall time of
  finished runs, finished n/N, median peak memory (`>cap (killed)` when none finished), spill and the verdict. The newest result per (engine, engine memory) is shown. The run holds `$KRISHIV_DATA/.bench.lock`.
* Needs systemd user scopes with the memory controller (Linux, cgroup v2), Java 21 for Spark and the `dist` runner for Krishiv (see Adapters). Run 50m/150m on the benchmark server.

### Provenance and licence
The schema, seed, generator and the four queries are taken from the public MIT-licensed repository `engine-bench` by Firat Celik (https://github.com/firfircelik/engine-bench: `gen_data.py`, `queries.py`),
adapted here (output layout, content digests, versioned directory, checksums). The licence notice that goes with that use:

```
MIT License

Copyright (c) 2026 Firat Celik

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

## Selective scan (`remote-filter`)
One selective scan over a FineWeb-Edu sample, written back as Parquet.
```bash
uv run krishiv-datasets remote-filter --yes                    # ~28 GB mirror -> $KRISHIV_DATA/remote-filter/sample-10BT/fw/
uv run krishiv-bench remote-filter --engines duckdb,polars     # local mirror (the default input); scopes: uncapped and 4g
uv run krishiv-bench remote-filter --memory-limit 4g --reps 7  # only a MemoryMax=4g scope, 7 timed repetitions
uv run krishiv-bench remote-filter --sources '["https://..."]' # remote reads (s3://, https://, hf://; Krishiv reads them through `krishiv-bench-runner --table fw=URL`)
uv run krishiv-bench remote-filter --s3                        # all engines read the mirror over s3:// from a throw-away versitygw container
```
* **`--s3`**: serves `fw/` read-only from `docker run --rm` of the `versity/versitygw` image (`versitygw posix`, which serves a plain directory and answers ranges with 206; MinIO cannot serve a directory, and `rclone serve s3` answers every range with 200, which Polars and Krishiv refuse) (container `krishiv-bench-rf-<pid>`, bound to 127.0.0.1 on a free port; never `bench-minio`), removed on exit, error, SIGTERM and SIGHUP (a SIGKILL leaves the container: `docker rm -f krishiv-bench-rf-<pid>`). DuckDB (httpfs, fetched by `INSTALL` on first use) and Polars read `s3://fw/<file>`, and so does Krishiv through `krishiv-bench-runner --table fw=s3://...` with the `fs.s3a.*` settings of the container as `--conf` (it needs a runner built with the cloud stores: `cargo build --profile dist -p krishiv-bench-runner --features cloud`; set `KRISHIV_BENCH_RUNNER_CLOUD=1` for the opt-in docker smoke test). The mirror's commit (`fw/.revision`) is recorded in the result and checked against `expected.json`.
* **Data**: FineWeb-Edu `sample/10BT` Parquet (Hugging Face dataset `HuggingFaceFW/fineweb-edu`), stored as the
  `fw` table (`fw.parquet`, or an `fw/` directory of part files). The download is opt-in (`--yes`) with a size
  warning, resolves the listing to a commit sha so the files are those of one revision, and resumes through a
  `.part` file. A sha256 manifest covers the mirror files. `expected.json` may hold row and token counts the
  operator recorded with `write_expected`; nothing writes counts automatically.
* **Query**: the rows with `int_score >= 4 AND token_count >= 4000 AND language_score >= 0.95`, written back
  (DuckDB: `COPY ... (FORMAT parquet, COMPRESSION zstd)` to one file; Polars:
  `sink_parquet(..., compression="zstd")` to one file; Krishiv: the bench runner's native output directory with
  the runner's default codec, since its DUMP protocol has no per-write codec option). The result JSON records the
  codec each engine wrote, so write cost is not like for like. All engines run with 8 threads.
* **Runs**: one fresh process per engine under the bench lock. Each scope (an uncapped one, then each
  `--memory-limit`; the default is uncapped plus `4g`) runs one validation pass and `--reps` timed repetitions
  (default 5) with the engine order rotated per repetition. A capped process runs in a
  `systemd-run --user --scope -p MemoryMax=... -p MemorySwapMax=0` scope, the way the `memcap` suite gates
  memory. A run is `finished`, `killed`, `timeout` or `failed`; a kill is a recorded result, and an uncapped
  timeout kills the whole process group.
* **Correctness**: the row count, the exact sum of `token_count` and a digest of the sorted `id` values. The
  reference is DuckDB's validation result (or the counts in `expected.json`); a run that differs is recorded as
  `fail` and never timed. With neither a DuckDB run nor counts the verdict is `unverified`.
* **Output**: `$KRISHIV_DATA/results/<ts>_remote-filter.json`, written even when a run raises, with per scope and
  engine: the runs, the median wall time, the median CPU time of the timed span (`cpu_s`) with its ratio to DuckDB, and peak RSS (the cgroup figure when capped, else the process's own
  peak), a 95% bootstrap CI of the wall-time ratio to DuckDB, the verdict and timing buckets (`scan_s`/`filter_s`/
  `write_s`, empty unless a per-operator profile is supplied, plus the `total_s` span).
* **Not covered yet**: reads from a local S3-compatible server in a throw-away container (the spec's remote
  input); runs read the local mirror or the Hugging Face URLs directly.

## Spill coverage of the memory gate (TPC-H SF10)
The gate's 2 GiB run (each query in its own `MemoryMax=2816M`, `MemorySwapMax=0` scope, a fresh runner per query)
spills only in hash joins (q04, q21). Hash aggregate and sort spill at 1 GiB on the same data: TPC-H `q18`
(its per-order aggregation over `lineitem`) and `queries/spill-gate/sort_lineitem.sql` (a full sort of `lineitem`).
Per query, with the dist runner and `$SF10` the `tpch-duckdb/sf10` directory:

```text
printf 'PROFILE <query.sql>\nDUMP <query.sql> <out-dir>\nQUIT\n' | systemd-run --user --scope -q \
  -p MemoryMax=2816M -p MemorySwapMax=0 -- krishiv-bench-runner --data $SF10 --threads 12 --memory-limit 1g
```

`PROFILE` must show `spill_files > 0` on the `HashAggregate` (q18) or `Sort` (sort_lineitem) operator; the `DUMP`
result must equal the same `DUMP` from a runner with `--memory-limit 32g` (no spill). The CI form of the same check,
on generated TPC-H-shaped data, is `crates/krishiv-bench-runner/tests/spill_operators.rs`.

## Gap ledger: where Krishiv spends more than DuckDB (`krishiv-bench ledger`)
```bash
RUSTFLAGS='-C target-cpu=x86-64-v3 -C force-frame-pointers=yes' CARGO_PROFILE_DIST_STRIP=none \
  CARGO_PROFILE_DIST_DEBUG=line-tables-only cargo build --profile dist -p krishiv-bench-runner
uv run krishiv-bench ledger --suite tpch --sf 10 --dataset tpch-duckdb --runner ../target/dist/krishiv-bench-runner
```
For the PGO release runner of the gate, `cargo xtask pgo runner --keep-symbols` builds it with symbols, line tables and frame pointers (a plain `pgo runner` is stripped and `ledger` refuses it).
```bash
uv run krishiv-bench ledger --suite clickbench --queries q01,q02 --previous <earlier ledger>.json
```
Needs `perf` and permission to use it: `perf record -g --call-graph fp -k CLOCK_MONOTONIC` requires `kernel.perf_event_paranoid` of 1 or lower (some distributions default to 3 or 4) or `CAP_PERFMON`/root. Without it the runner never prints `READY` and each query is reported as a Krishiv failure. Per query: Krishiv on a plain process (3 `PROFILE` runs, the 2nd is the wall
time) and on a perf process (2 runs, only the 2nd attributed; samples are classified into operator buckets by the first
matching frame from the leaf up and shared per 20 ms bin); DuckDB warm median plus one JSON operator profile (joins split
build/probe by child rows). Output `$KRISHIV_DATA/results/<ts>_ledger_<suite>_sf<N>.json` and `.md`: the per-query and
per-bucket tables with a "geomean if this bucket's positive gap were zero" column and the delta against the previous
ledger of the same suite, and a table of the CPU time per query (the gaps stay wall time). `other` has no DuckDB counterpart, so its gap is an upper bound. Runs hold the bench lock.
DuckDB runs its own text of a query where one exists (ClickBench q29, `queries/<suite>/duckdb/`), as `abba` does; a
query whose two engines return different row counts is reported as failed and gets no ratio.
Against a previous ledger from before this (DuckDB on Krishiv's text), deltas are shown only for queries with one text.

## Minimise a differing query (`krishiv-bench minimize`)
```bash
uv run krishiv-bench minimize --suite tpch --query q07 --sf 1                 # against DuckDB
uv run krishiv-bench minimize --suite tpcds --query q14 --sf 1 --reference spark-connect --spark-remote sc://127.0.0.1:15002
uv run krishiv-bench minimize --suite tpch --query q18 --sf 10 --full-data    # query reduction only
```
Shrinks a query whose rows differ from the reference (or that Krishiv fails where the reference answers) to the smallest
query and data slice that still differ. Data: each referenced table is cut to a slice (`--seed-rows` rows, from the start or
strided), then `ddmin` removes row ranges. Query: text-level reductions to a fixpoint (drop `ORDER BY`, `LIMIT`, `HAVING`,
`WHERE`, `GROUP BY`, `DISTINCT`, select items, `AND` conjuncts, `JOIN` segments, `FROM` items, set-operation branches,
subqueries). `--max-runs` bounds the engine comparisons. Output `$KRISHIV_DATA/minimized/<suite>_<query>/`: `query.sql`,
`setup.sql` (`CREATE TEMPORARY VIEW ... VALUES`, for the golden runner), `expected.json`, `actual.json`, `data/*.parquet`.
A difference that needs rows outside the slice is reported as not reproducing; use `--full-data` then.

## Find the commit that broke a query (`bisect`)

```sh
uv run krishiv-bench bisect --suite tpch --sf 10 --query q07 --good <sha> --bad <sha>            # wrong rows vs DuckDB
uv run krishiv-bench bisect --suite tpcds --sf 1 --query q14 --good <sha> --bad <sha> --time --threshold 1.15
```

Bisects the first-parent commits after `--good` up to `--bad` (one commit per merged PR). Each probed commit gets its own
`krishiv-bench-runner` (`--profile dist`, built in a scratch worktree under `$KRISHIV_DATA/bisect/<ts>`, one shared target
dir for the run; a binary is reused within the run and everything is removed at the end). `--correctness` (default): the commit is bad when its rows differ from DuckDB's or the engine
fails. `--time`: a paired ABBA (`ab`) of the `--good` build against the probed build; bad when B/A is at least
`--threshold` (default 1.10) with the 95% CI above 1. A commit that does not build, or whose runner does not start, is skipped, and the result then names
the range of candidates. The `--bad` commit must reproduce the problem or the run stops. Holds the bench lock. Output
`$KRISHIV_DATA/results/<ts>_bisect_<suite>_<query>.json`.
Build settings come from the environment: export the same `RUSTFLAGS` as for the ABBA builds (for example
`-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries`) before running, or the probed runners are compiled for a different target.

## Differential flamegraph (`flamediff`)

```sh
uv run krishiv-bench flamediff --suite tpch --sf 10 --query q07 --a-runner <baseline runner> --b-runner <new runner>
```

Both runners (built with frame pointers, see the ledger section) run the query under `perf record`: one warm-up and
`--runs` (3) timed runs, with only the timed window kept. The sides are normalised to the same sample count and merged
into `inferno-diff-folded` format; `inferno-flamegraph` (`cargo install inferno`) renders `diff.svg` (red: B spends a
larger share, blue: smaller). `summary.md` lists the frames with the largest share change by self and inclusive time and
works without inferno. Output `$KRISHIV_DATA/results/flamediff/<ts>_<suite>_<query>/`. Link `summary.md` and the SVG
from a perf PR's A/B.

## Trend page (`trend`)

```sh
uv run krishiv-bench trend [--out trend.md] [--last 10]
```

Per suite and scale factor: the Krishiv/DuckDB ratio of every query in the last `--last` `abba` results (oldest left), a
sparkline, and the change from the previous run; a row with the geomean of the CPU time ratios once a run recorded one. `x` is a failed query, `*` a run above the load bound (indicative only).
Reads `$KRISHIV_DATA/results/*_abba_*.json`; other kinds and unreadable files are ignored.

## Krishiv vs DuckDB, interleaved ABBA (P2-T142)
```bash
RUSTFLAGS='-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries' cargo build --profile dist -p krishiv-bench-runner
KRISHIV_BENCH_RUNNER=${CARGO_TARGET_DIR:-../target}/dist/krishiv-bench-runner \
  uv run krishiv-bench abba --sf 10 --dataset tpch-duckdb --reps 3 --threads 8 --memory-limit 12g
  uv run krishiv-bench abba --suite clickbench --threads 12   # 43 queries over $KRISHIV_DATA/clickbench/hits.parquet
  uv run krishiv-bench abba --suite tpcds --sf 1 --threads 12 # 99 queries; unsupported ones are reported as failed
```
Per query: both engines run it once (untimed, warms the page cache) and Krishiv's rows must equal DuckDB's (type-aware
`compare.rows_match`); a wrong result, an error or a timeout marks the query `failed` and it is never timed. Then `--reps` blocks of
Krishiv, DuckDB, DuckDB, Krishiv give `2 * reps` samples per engine. Same Parquet files, same thread count and memory limit
(DuckDB `threads`/`memory_limit`, Krishiv executor threads/`krishiv.memory.limit`); the OS page cache is never dropped.
Reported: median per engine, ratio of medians with a bootstrap 95% CI, the geomean of the ratios (bootstrap CI) and the worst query.
**CPU time** stands next to it: user + system seconds of each engine's process, read right before and right after every timed run
(`krishiv_cpu_s`, `duckdb_cpu_s`; DuckDB's includes turning the rows into Python objects, as its wall time here does). The table shows
the mean per run and `cpu_ratio`, the ratio of the means. The kernel counts CPU in ticks of 10 ms, so a query has a ratio only when both
engines used 200 ms or more over all their samples. A sample is `None`, and its side has no mean and no ratio, when
the runner's process died and was replaced before or during the run.
CPU seconds depend on the conditions too: the same binary and six TPC-H SF10 queries used up to 1.6 times the CPU seconds in an unpinned
run on a loaded machine as in a run pinned to 8 logical CPUs. Compare CPU figures within one run, or between runs of the same set-up.
`/proc/loadavg` is recorded around every query; a run whose maximum exceeds 4 is marked indicative. The run holds
`$KRISHIV_DATA/.bench.lock` (`flock`). Output: `$KRISHIV_DATA/results/<ts>_abba_tpch_sf<N>.json` plus the Markdown table on stdout.

## Plan comparison (`explain-diff`)

```bash
uv run krishiv-bench explain-diff --suite tpcds --sf 10 --queries q22,q39 --threads 12 --memory-limit 24g
```

Runs each query once on Krishiv (the runner's `PLAN` command: the `krishiv.query-profile` v1 document, actual rows and
operator time per plan node) and once under DuckDB's `EXPLAIN (ANALYZE, FORMAT json)`, under the bench lock, and writes
`$KRISHIV_DATA/results/explain-diff/<ts>_<suite>_sf<N>_<queries>.md` (plus the raw profiles as `.json`). Per query it
lists flags, a join table, a scan table, the operators with the most time and both plan trees. The flags are:

* **join order**: joins are named by the base tables under them; an intermediate only one engine forms is a different
  join order; matched joins with very different rows applied different predicates; a much larger build side than
  DuckDB's is a build-side choice to look at;
* **scan**: a scan returning many more rows than DuckDB's scan of the same table (with or without a Filter above it)
  did not get a filter or runtime filter into the scan; a table scanned more often than DuckDB scans it;
* **row blow-up**: the operator where Krishiv's rows grow far beyond DuckDB's largest intermediate (an `Expand`, an
  exploding join);
* **repeated subtree**: the same subplan computed more than once (a CTE or subquery not reused).

Operator seconds are summed over threads in both engines; the Krishiv run has detailed metrics on, so use `abba` for
timings. DuckDB's estimated cardinalities appear in its tree; Krishiv's profile has no per-operator estimates yet.

### Two builds: which ClickBench plans changed

```bash
uv run krishiv-bench explain-diff --suite clickbench --base-runner <main runner> --runner <dev/0.5 runner>
```

Runs `EXPLAIN` (not the query) for the 43 queries on both runners and writes
`$KRISHIV_DATA/results/explain-diff/<ts>_clickbench_plans.md`: per query `changed`, `unchanged` or `not compared`,
with expression and plan ids ignored. Report only. It holds no query or plan text, so it can be uploaded. Both
runners must be at the shipped build level; give both the same `--threads` and `--memory-limit`.

## Time by operator kind against DuckDB (`gapdiff`)

```bash
uv run krishiv-bench gapdiff --suite tpch --sf 100 --query q18 --threads 12 --memory-limit 24g
uv run krishiv-bench gapdiff --suite tpch --sf 100 --all --perf --runner /path/to/krishiv-bench-runner
```

Profiles the query on each engine (as `explain-diff` does: the runner's `PLAN` command and DuckDB's
`EXPLAIN (ANALYZE, FORMAT json)`, same Parquet files, under the bench lock; one unprofiled `--warmup` run of each first,
so neither reads a cache the other warmed) and maps both operator lists to common kinds: scan / decode, filter,
project, join, aggregate, sort / top-n, exchange and other. The mapping table is in the module docstring
(`gapdiff.py`); the operators that fell into `other` are listed by name. Krishiv also shows join build vs probe and
partial vs final aggregate (a `HashAggregate` is partial when its plan node is named `Partial...`); those sub-rows have
no DuckDB side.

**What the seconds are.** Neither engine's operator time is CPU: Krishiv's `compute_time_ns` and DuckDB's operator
timing are both wall time per thread summed over threads, and inflate under load. So each engine's *process CPU* is
measured around the profiled run (the runner's `/proc` CPU, and the harness's for DuckDB), and the **CPU s** columns
scale each kind's share of the operator seconds to it; the ratio, the gap (the kind with the largest one is marked)
and the summary use those. The report prints the remainder as *not attributed to any operator*: work outside any
operator call (DuckDB's sort merge and finalize events, Krishiv's output-spill tasks and prefetch). Scaling spreads it
over the kinds by their operator seconds, which can put it on the wrong kind (most likely `sort`). Without a process
CPU reading for both engines the report falls back to operator seconds and says so. Each query prints the load average
at its start and end and is marked **INDICATIVE** above the harness bound (`abba.load_bound`). Krishiv's scan seconds
exclude IO wait (printed beside the row); DuckDB's include it.

**Rows.** Krishiv's rows in count the operators that consume and its rows out the ones that produce (not both halves
of a breaker), summed over operators; DuckDB's are per node.

**Parallelism.** Per Krishiv pipeline: drivers, threads, summed operator seconds, the busiest driver's bound (the sum of
each operator's own busiest driver, an upper bound), its share, wall time, busiest / wall and parallel efficiency
(seconds over drivers x wall). A pipeline with at least `--min-cpu-share` (default 0.02) of the query's operator seconds
is flagged `serial` (one driver), `busy` (over 2 drivers and the busiest driver over `--busy-share`, default 0.5; with
2 drivers the share is at least 0.5 by construction) or `skew` (the busiest driver fills the wall time while
efficiency is under 50%: a serial merge inside a heavy parallel pipeline). A second table lists operators that ran on
one driver inside a multi-driver pipeline, or whose busiest driver did twice its fair share.

`--all` runs every query of the suite (a failing query is recorded and the run goes on) and writes a summary table with
the geometric mean of the ratios. Output goes to `$KRISHIV_DATA/results/gapdiff/<ts>_<suite>_sf<N>/`: `summary.md`,
`gapdiff.json`, one `<query>.md` per query. `--perf` also samples the Krishiv run under `perf record -g` once the
profiling engines are shut down (build the runner with frame pointers, see `ledger`) and writes `perf/<query>.folded`
(and `.svg` with `inferno-flamegraph`). Folded files of two runner builds go into `inferno-diff-folded`; `flamediff`
runs both builds itself. The seconds are profile numbers, not benchmark timings: use `abba` for those.

Not here yet: hardware counters per kind (`perf stat` events, IPC, instructions per input row) and the module split per
kind from perf's leaf frames. Checks to run on the perf box before relying on the tool: the per-kind sums equal each
profile's summed `compute_time_ns` and DuckDB's `query.cpu_time`; both against `perf stat -e task-clock` of the same
run, at low and at the usual load; q13, q16 and q18 are flagged and q01 and q06 are not; every operator name in the 22
profiles maps to a kind other than `other` (the report lists the ones that do not).

## Build vs build, interleaved ABBA (`ab`)
Compares two Krishiv builds (for example `main` against a PR branch), or two configs of one build, with the `abba` protocol.
`--runner PATH` (on `run`, `abba`, `reproduce`) picks the runner binary and wins over `$KRISHIV_BENCH_RUNNER`.
```bash
# build both runners alike, at the shipped x86-64-v3 level with branch alignment (each in its own target dir), then compare;
# ratio = B / A, below 1 means B is faster. `ab` warns when the two runners' --build-info differ.
git worktree add ../main-build origin/main && git worktree add ../pr-build my-branch
(cd ../main-build && RUSTFLAGS="-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries" CARGO_TARGET_DIR=$HOME/target/ab-main cargo build --profile dist -p krishiv-bench-runner)
(cd ../pr-build   && RUSTFLAGS="-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries" CARGO_TARGET_DIR=$HOME/target/ab-pr cargo build --profile dist -p krishiv-bench-runner)
uv run krishiv-bench ab --suite tpch --sf 10 --dataset tpch-duckdb --reps 3 --queries q01,q03,q09 \
  --a-runner $HOME/target/ab-main/dist/krishiv-bench-runner --a-sha "$(git -C ../main-build rev-parse HEAD)" \
  --b-runner $HOME/target/ab-pr/dist/krishiv-bench-runner   --b-sha "$(git -C ../pr-build rev-parse HEAD)"
# one binary, a setting on versus off (repeat --a-conf / --b-conf for several settings)
uv run krishiv-bench ab --suite tpch --sf 10 --a-runner $R --b-runner $R --b-conf some.feature.enabled=true
```
Before the first sample the run waits (up to 15 min) for the 1-minute load average to fall below 2. Both runners stay alive for the run and each keeps its own memory limit (`--memory-limit`, default 12g), so budget for two. Per query
both sides run once and their rows must match (type-aware, as `abba`); a mismatch or error fails the query and it is never timed. Then
`--reps` blocks of A B B A. The table and `$KRISHIV_DATA/results/<ts>_ab_<suite>_sf<N>.json` hold the per-query medians, B/A ratio with a
bootstrap 95% CI, the spread of each side ((max - min) / median), CPU time per side and its B/A ratio (as `abba`), the geomean and the load. The JSON records per side the runner path,
`--conf` list, `--a-sha`/`--b-sha` and the runner's `--build-info` (stored as `null` for runners that predate it).

## Materialized view refreshes (`ivm`)
What a refresh from the changes of its sources costs against a full recompute, on one build. Each TPC-H query becomes two
views over the same Delta tables. A step deletes a share of the orders with their lines and inserts as many new ones (TPC-H
RF2 and RF1), then one view is refreshed from the changes and the other recomputed, in alternating order. Both must hold the
same rows after every step. A query with no view, or whose view was recomputed, is listed with the reason.
```bash
# the runner needs Delta and the saved view state; other flags as for `ab`
RUSTFLAGS="-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries" cargo build --profile dist -p krishiv-bench-runner --features ivm
uv run krishiv-bench ivm --sf 10 --runner $R                      # steps of 0.01%, 0.1%, 1% and 10%, three of each
uv run krishiv-bench ivm --sf 1 --churn 86400 --rates 0.001 --runner $R   # one day of 0.1% steps
```
- Cost gates, per view: at 0.1% the refresh takes at most 5% of the recompute; from 0.1% to 10% its time grows at most twice as
  fast as the change.
- Churn gates: the rows are equal at every check (`--check-every`, default 20 steps), and from the second to the last quarter of
  the run the p99 refresh time grows at most 1.5 times and the saved state of the refreshed views at most 1.25 times.
- The cost rule that turns a large refresh into a recompute is off (`krishiv.ivm.recomputeThreshold.*Percent=100`). The deletes
  and inserts themselves are not timed. Krishiv deletes only whole partitions of a table with a change feed, so `orders` and
  `lineitem` are partitioned by the step that deletes the row.

## Groupby and join suites (`h2o-groupby`, `h2o-join`)
The 10 groupby and 5 join questions of the open-source `db-benchmark` project (MPL-2.0, <https://github.com/duckdblabs/db-benchmark>),
written here as portable SQL in `queries/h2o-groupby/` and `queries/h2o-join/` (our own text; only the question definitions and the
checksum idea come from upstream). The data generator is a Python reimplementation of the upstream R `groupby-datagen.R` /
`join-datagen.R` distributions (schemas, key cardinalities, 90 % common keys for the joins, value-level NAs, sorted variant); it is
deterministic (fixed seed 108, per-chunk RNG streams) but not byte-identical to the R output.
```bash
# 0.5 GB = 1e7 rows, 5 GB = 1e8, 50 GB = 1e9; --na 5 and --sorted give the NA and sorted variants; --k sets the groupby K
uv run krishiv-datasets h2o-groupby --size 5gb          # -> $KRISHIV_DATA/h2o/v1/G1_1e8_1e2_0_0/x.parquet
uv run krishiv-datasets h2o-join --size 5gb             # -> $KRISHIV_DATA/h2o/v1/J1_1e8_NA_0_0/{x,small,medium,big}.parquet
uv run krishiv-datasets h2o-verify "$KRISHIV_DATA/h2o/v1/G1_1e8_1e2_0_0"   # recompute the checksums against MANIFEST.json
uv run krishiv-bench run --engine duckdb --suite h2o-groupby --size 5gb       # also: krishiv, polars, datafusion
uv run krishiv-bench reproduce --suite h2o-join --size 5gb --methods ours --engines krishiv,duckdb,polars
uv run krishiv-bench ab --suite h2o-groupby --size 0.5gb --a-runner $A --b-runner $B
uv run krishiv-bench report --suite h2o-groupby --size 5gb
```
* Datasets are immutable: `--h2o-version` names the output directory and an existing dataset is never overwritten. `MANIFEST.json` records the
  parameters, library versions, a per-column content digest (independent of Parquet encoding), the Parquet file hashes and one dataset digest, which
  result files copy. A different NumPy version can change the stream, so the digest is the identity to compare. Join generation keeps the key
  arrays in memory (about 3 GB at 1e8 rows, about 35 GB at 1e9); groupby is chunked.
* Answer checksums first. Each question has a checksum query (the answer's row count and the sums of its checked columns, the benchmark's `chk`).
  Every engine runs it once before any timing and the row must equal DuckDB's (sums within the usual 1e-6 relative tolerance); a mismatch marks the
  question failed, it is never timed, and `run` exits non-zero. Timed runs materialise the answer inside the engine and count rows, so large
  answers are never converted to Python objects.
* `run` defaults to 3 timed + 1 warm-up runs; the result JSON (`<ts>_<engine>_<dataset>_sf<GB>.json`) holds the checksums, reference checksums,
  timings and the dataset digest. `reproduce` and `ab` use the same checksum comparison before their interleaved timing (`abba` supports the TPC suites
  and ClickBench only).

## As-of joins (`--suite asof`, P3 4.3-C)

Spark 4.3's `ASOF JOIN ... MATCH_CONDITION (...)` against DuckDB's `ASOF JOIN` (its syntax: the comparison is in
`ON`), over seeded `trades` and `quotes` of one trading day (`src/krishiv_bench/asof_data.py`).

- Data: `uv run krishiv-datasets asof --sf N` writes `$KRISHIV_DATA/asof/sfN/{trades,quotes}.parquet`: `N` million
  trades and `5 N` million quotes over 1,000 symbols, prices in integer cents (exact sums in every engine), every
  quote on its own microsecond (an as-of join's pick among ties is unspecified, so the data has none on the right).
  `MANIFEST.json` holds the content digests (`krishiv-datasets asof-verify DIR`); `session.conf` holds
  `spark.sql.join.asofJoin.enabled=true`, which the Krishiv adapter applies. A directory is never regenerated.
- Queries `queries/asof/q01..q04.sql` (DuckDB's text in `queries/asof/duckdb/`): q01 backward with the symbol key,
  q02 forward and strict, q03 a left join where a tenth of the symbols have no quotes, q04 no equality key over a
  tenth of each table (one group). Each returns one row of counts and sums, so the two engines' rows compare exactly.
- Run: `uv run krishiv-bench abba --suite asof --sf 10 --reps 3` (laptop: under the bench lock; DuckDB at most
  24 GB).

## VARIANT shredding (`gharchive`, 0.4 VS-7)

One hour of GH Archive events (`src/krishiv_bench/gharchive_data.py`), whose `payload` differs by event type, as the
workload of variant shredding: Spark 4.3 (default shredding) and Krishiv each convert it to a VARIANT Parquet table, and
`queries/gharchive/q01..q06.sql` read it (grouped path reads, filters on typed leaves, a whole-value `CAST(v AS STRING)`).

- Source: `datasets/gharchive-pin.json` pins the hour file's URL and the SHA-256 of its compressed bytes. The first
  download records the digest (`uv run krishiv-datasets gharchive --fetch --record-pin`, then commit the pin); every
  later run, `--fetch` or `--file PATH`, refuses a file with another digest. Without network access,
  `uv run krishiv-datasets gharchive --synthetic 1000000` writes seeded events of the same shape (directory
  `synthetic-<rows>-v2`, never mistaken for the real hour).
- Data: `$KRISHIV_DATA/gharchive/<hour>-v2/events.parquet` (`id`, `type`, `created_at`, `raw` = the JSON text), a
  `MANIFEST.json` with the content digest (`krishiv-datasets gharchive-verify DIR`), 10,000-event row groups, and the two conversions
  `convert-spark.scala` (Spark 4.3, defaults) and `convert-krishiv.sql` (Krishiv, field statistics on). The queries
  read the table as `events` (`id`, `v VARIANT`). A directory is never regenerated.
- Not wired into `run`/`abba` yet: the runs (K1 and K2 of `design/0.4-VS1-variant-shredding.md` §12) use the two
  converted tables by hand until an adapter reads a VARIANT table from both engines.

## Many-join suite (`dsb`, P2-T141)

DSB (Microsoft; derived from TPC-DS, with correlated and skewed data) replaces JOB/IMDB for the join-enumerator decision: the IMDb data terms are
non-commercial. 52 query templates (`agg`, `mb` multi-block, `spj` classes), many with 8 or more relations.

```bash
uv run krishiv-datasets dsb --sf 1                    # needs git, gcc, make; sf is an integer (dsdgen), single process
uv run krishiv-datasets dsb-verify "$KRISHIV_DATA/dsb/sf1-dbgen-v1"
uv run krishiv-bench run --engine duckdb --suite dsb --sf 1 --dataset dsb@v1
```

* **Licence.** The `microsoft/dsb` repository is MIT, but its generator (`dsdgen`/`dsqgen`, from the TPC-DS tools) and query templates are governed by the
  TPC End User License Agreement v2.2 (`code/TPC_DS_EULA.txt`): use on systems you control, no redistribution of the materials except with the EULA, and
  performance results must be identified as not comparable to TPC results. This repository therefore contains none of them. The harness checks out the
  pinned upstream commit (`dsb.COMMIT`) under `$KRISHIV_DATA/cache/dsb/<commit>/`, builds the tools there (gcc and make only), and writes the instantiated
  queries into the dataset directory. Results are DSB results, not TPC-DS results. Evidence: `research/2026-10-24-join-benchmark-licences.md` in the
  internal docs repository; the licences are also recorded in each dataset's `MANIFEST.json`.
* **Dataset** `$KRISHIV_DATA/dsb/sf<N>-dbgen-v1/` (the `-dbgen-` infix is the shared versioned-dataset naming): 24 `<table>.parquet`, `queries/<id>.sql` (ids
  `agg_q013`, `mb_q001`, `spj_q013`: class and upstream template number, PostgreSQL dialect, `--seed` 1), `oracle.rows.json.gz` and `MANIFEST.json`. Immutable;
  `$KRISHIV_DATA/manifests/dsb-sf<N>-dbgen-v1.sha256` is the sha256sum-style list.
* **Oracle.** The DuckDB answers to every query are stored with the dataset (typed rows). `krishiv-bench run --suite dsb` compares each engine's rows with them
  (`answer_check`); the cross-engine comparison in `report` is unchanged. A query DuckDB cannot run is recorded with its error and has no oracle. At SF1, 16 of the 52 queries return no rows and 26 return one (the templates are selective), so the row-for-row check is strongest at larger scales.
* **Checksums.** The manifest holds the SHA-256 of every raw `dsdgen` file (identity independent of DuckDB), of every Parquet file (also tied to the DuckDB version,
  recorded; Parquet is written with one thread), an order-independent row hash per table and the SHA-256 of each query and of the oracle file. The upstream C code
  reads uninitialised locals, so the tools are built with `-ftrivial-auto-var-init=zero`: without it the data differs between optimisation levels.
* `relation_count_distribution` in the manifest is the number of base-table references per query (a repeated table counts each time).
* Scope: `run`, `ab` and `join-trees` support the suite; `reproduce` and `abba` do not yet. Full scale on the benchmark server: `uv run krishiv-datasets dsb --sf 10` (the
  conversion is single-threaded and `dsdgen` is single-process: about 3.5 min per unit on a laptop).
## Join enumerators (`join-trees`, P2-T113)

```bash
uv run krishiv-bench join-trees --suite dsb --sf 10            # arms dpsub, dpsub12, dpsub13, greedy (the first is the base)
uv run krishiv-bench join-trees --suite tpcds --arm base=krishiv.optimizer.joinEnumerator=dpsub \
    --arm wide=krishiv.optimizer.joinDpLimit=12 --plan-reps 50
```

Nothing is executed. Per arm (a set of session settings) one runner plans every query over the dataset, so the
optimizer reads its real statistics: `EXPLAIN VERBOSE` once, whose `JoinOrder` notes describe each inner-join tree
(inputs, edges, hyperedges, enumerator, greedy fallback and why, csg-cmp pairs costed and candidates looked at,
estimated `C_out`, plan shape), and `EXPLAIN` `--plan-reps` times for planning time (p50/p99; parsing, analysis,
optimization and physical planning, so an upper bound on the enumerator's own time). The summary lists the trees by
size and fallback and the queries whose plan shape differs from the base arm with their estimated-cost ratio; time
those with `ab --a-conf ... --b-conf ...` over one runner.

## Operator microbenchmarks (`micro`, P2-T168)
Krishiv, DuckDB and Polars run the **same single-operator query over the same Parquet files**, so a slow operator can be told from a
slow plan: if Krishiv's operator time (below) is in line with the others but its wall time is not, the plan is at fault.
```bash
uv run krishiv-datasets micro --size quick           # 1e6 fact rows, 70 MB, about 2 s -> $KRISHIV_DATA/micro/v1/quick/
uv run krishiv-datasets micro --size default         # 1e7 rows (builds 1e3-1e7, groups 1e2-1e7)
uv run krishiv-datasets micro-verify "$KRISHIV_DATA/micro/v1/quick"   # recompute the checksums against MANIFEST.json
uv run krishiv-bench micro --quick                   # CI smoke: all cases at the quick size
uv run krishiv-bench micro                           # default size set; --size full reaches 1e8 (hours, tens of GB: on request only)
uv run krishiv-bench micro --queries join,sort,groupby_int_sum_g1e6 --engines krishiv,duckdb --reps 3
uv run krishiv-bench report --suite micro            # re-render the parity table of the newest result
```
* **Data** (`micro_data.py`): one `fact` table (unique permutation `u`, int/float/`decimal(15,2)`/text payloads, a group key per group count
  as int64 and as text, probe keys per build size and match rate as int64 and as text, Zipf probe keys) plus one `build_<n>` table per
  join build size, in `$KRISHIV_DATA/micro/<version>/<size>/`. Shapes are exact, not sampled: a key with `c` groups has `c` groups of
  `rows/c` rows, a filter on `u` keeps exactly the rows asked for, build keys are unique; the match rate and the Zipf skew are drawn.
  Seeded (`--seed`, default 168), per-chunk RNG streams, `MANIFEST.json` with parameters, library versions, per-column content digests, file
  hashes and one dataset digest (copied into the result); a dataset directory is never overwritten (`--micro-version` names a new one).
  Size sets: `quick` (CI smoke), `default` (sized for the time budget below) and `full` (the 1e8 ends of the ranges).
* **Cases** (51 quick, 67 default, 75 full): `scan` (the read-only floor), `filter` (0.1 %-90 % kept, materialised; 1 % and 50 % as count and sum),
  `string` (equality, range compare, LIKE prefix / suffix / contains / rare literal), `sort` (int, text, two int keys; full answer), `topn`
  (k = 100 int, 1000 float, 100 text), `groupby` (int and text keys, `sum(v1)` and `sum, avg, count`, 1e2-1e7 groups, plus two int keys), `decimal`
  (`sum`/`avg` of `decimal(15,2)`: global, 1e2 and 1e3 or 1e4 groups) and `join` (inner, int and text keys, build 1e3-1e7, match 100/50/10 %, Zipf
  skew alpha 0.8 and 1.2). Joins and filters return a count and a sum so the operator dominates; group-bys and sorts return their whole answer,
  materialised inside the engine like the h2o suites (DuckDB `CREATE TEMP TABLE AS`, Krishiv `collect`, Polars `collect`). One SQL text for all
  engines; case ids are in `result.micro.cases` with their parameters and SQL.
* **Method**: `reproduce`'s interleaved `ours` method with the checksum comparison of the h2o suites. Per case every engine runs a checksum query
  once, untimed (the answer's row count and one sum per column; `topn` compares the rows in order) and must equal DuckDB's, otherwise the case is
  `mismatch`/`error`/`timeout` for that engine and never timed (the command exits non-zero). Then `--reps` (default 2) blocks of A B C C B A:
  4 samples per engine, median, bootstrap 95 % CI of every ratio to DuckDB. Bench lock, load recording, the "indicative" mark and thread pins are
  `reproduce`'s (12 threads, 32 GiB). At the quick size a full `sort` compares the rows in order, as `topn` always does; at larger sizes **a sort's order is not checked**, only its content and which value sits beside which (a checksum cannot observe the order of a sorted subquery). Checksums include products of key and value columns, so swapped group results fail.
* **What is reported**: per case and engine the wall time, throughput (million input rows per second), **CPU seconds** (user + system of the engine's
  whole process tree, from `/proc`, per timed run; median) and peak RSS; for Krishiv one `PROFILE` run per case whose **operator compute seconds**
  (the case's operators, `FileScan`, all) separate the operator from the scan. Those seconds are summed over drivers, so they are CPU time, not
  wall time; DuckDB and Polars expose no per-operator time, so compare them through the `scan_*` cases and the CPU column.
  Compute seconds miss work done while marked blocked, so the table also shows all operators' `blocked_io` seconds and the process CPU outside any operator; when those are large, the operator columns do not explain the case.
  Output: `$KRISHIV_DATA/results/<ts>_reproduce_micro_sf<millions of rows>.json` and, next to it, the Markdown parity table
  (case -> wall ms per engine, engine / duckdb with CI, krishiv / polars; geomean per family; throughput and CPU; the operator-against-scan table; failures).
* **Time budget**: the default set runs in about 4 minutes on the 12-thread server (`--reps 2`, 67 cases, 1e7 fact rows, 3 engines, per-run
  timeout 300 s; measured 2026-10-31). The budget is 30 minutes, so there is room for more reps or the `full` set's larger sizes on a schedule.
* **Known skews**: DuckDB materialises answers in a temporary table (as in the h2o suites), which compresses them, Krishiv and Polars keep them as
  batches; Polars runs its lazy plan with the in-memory engine; Krishiv keeps the `Filter` above a pushed-down scan predicate (pushdown is never exact), so a
  filter's operator time and its scan time are reported separately. Parquet files are zstd, 1M-row row groups, no statistics-based pruning applies
  (`u` is a permutation).

### Criterion twins (PR gate, T118)
Each case names the criterion bench of `krishiv-exec` that measures the same operator alone, in `result.micro.cases.<id>.twin`. Every default case has one. A name ending in
`selectivity` or `predicate` is a family: the bench has one entry per setting (`/1_per_mille`, `/100_per_mille`, `/900_per_mille` for the selectivities; `/prefix`, `/equals` for the string predicate).

| Twin | Cases |
|---|---|
| `hash_join/probe_1m_rows` | int-key joins with build 1e3 and 1e5 |
| `hash_join/build_1m_rows` | int-key joins with build 1e7 and 1e8 |
| `aggregate/grouped_sum_64_keys` | `groupby_int_sum_g1e2`, `g1e3` |
| `aggregate/grouped_sum_262144_keys` | `groupby_int_sum_g1e4` and larger |
| `aggregate/decimal_sum_1_keys`, `aggregate/decimal_sum_64_keys`, `aggregate/decimal_sum_262144_keys` | `decimal_global`, `decimal_g1e2`, `decimal_g1e3` / `g1e4` (the closest key count) |
| `sort/in_memory_1m_rows/int`, `sort/in_memory_1m_rows/string`, `sort/topn_k100_1m_rows` | `sort_int`, `sort_str`, `topn_k100_int` |
| `operators/filter_1m_rows/50_percent` | `filter_rows_pm500` |
| `hash_join/probe_string_keys_1m_rows`, `hash_join/probe_zipf_1m_rows` | string-key and Zipf-skewed joins |
| `aggregate/grouped_sum_string_keys`, `aggregate/grouped_multi_agg`, `aggregate/grouped_sum_two_keys` | string-key, multi-aggregate and two-key group-bys |
| `sort/in_memory_1m_rows/two_int_keys`, `sort/topn_k1000_float_1m_rows`, `sort/topn_k100_string_1m_rows` | two-key sort, float and string top-N |
| `operators/filter_1m_rows/selectivity`, `operators/filter_count_1m_rows/selectivity`, `operators/filter_string_1m_rows/predicate` | filters by selectivity and string predicate |
| `scan/parquet_int_1m_rows`, `scan/parquet_string_1m_rows` | Parquet scans |

The harness test checks that every twin a case names is listed here and that each is still in the bench sources.

## Reference engines, two methods (`reproduce`, P2-T156)
```bash
uv run krishiv-datasets tpch --sf 10      # once: the data
RUSTFLAGS='-C target-cpu=x86-64-v3 -C llvm-args=-x86-branches-within-32B-boundaries' \
  cargo build --profile dist -p krishiv-bench-runner      # once: Krishiv's runner
uv run krishiv-bench reproduce --suite tpch --sf 10 --reps 3        # tpch | tpcds | clickbench; --engines, --methods ours,theirs
```
For TPC-H, `reproduce` reads `tpch-duckdb/sf<N>` when it exists, else `tpch/sf<N>`; `--dataset` names another one.

Every engine runs in its own worker process (12 threads, 32 GiB where the engine has a knob; recorded per engine). Correctness first:
each engine's rows are compared with DuckDB's (and Krishiv's); a mismatch, error or timeout is recorded for that query and never timed.
* `ours`: `--reps` blocks, each engine in list order then reversed (`2 * reps` samples), medians, bootstrap CIs, geomean of ratios to DuckDB.
* `theirs`: a fresh process per (engine, query), `--runs` hot runs, best of them, per-run `--their-timeout`. Defaults per source: TPC-H/TPC-DS
  5 runs / 60 s (Polars benchmark), ClickBench 3 runs / 300 s (3 runs per the ClickBench rules; the timeout is ours). The page cache is never dropped.
Output: `$KRISHIV_DATA/results/<ts>_reproduce_<suite>_sf<N>.json` (versions, thread/memory pins, CPU model, load average, per-query verdicts).

`reproduce` records `peak_rss_bytes` per engine and query (JSON, summary `max_peak_rss_bytes`, and a "peak memory (MiB)" table):
the highest RSS of the engine's whole worker process tree (runner child, JVM and helpers) during its timed runs, sampled
every 20 ms and bounded below by the per-process VmHWM (`adapters/proc_mem.py`, `TreeProc`). `ours`: max over the
interleaved samples (a JVM keeps its heap, so later queries inherit it); `theirs`: max over the runs in the fresh process.
`--profile` adds `profile` to Krishiv's entry (the runner's `PROFILE` command): wall time of parse+analyse and
plan+execute plus the executor's per-operator rows and compute time (`DataFrame::collect_with_metrics`; seconds are summed over drivers).
ClickBench reads `$KRISHIV_DATA/clickbench` (`hits.parquet` or a `hits/` directory of parts).

## Nested TPC-H (`--suite tpch-nested`)

TPC-H data and questions in a nested shape, to exercise nested column pruning, struct access and array unnesting,
which flat TPC-H does not. Each table keeps its join keys and partition columns (`p_brand`, `c_mktsegment`,
`o_orderdate`, `l_shipdate`) at the top level and holds every other column in one `<table>_data` column of type
`array<struct<...>>` with exactly one element, so `explode` never changes a row count and every answer equals the
flat TPC-H answer. Layout and queries are Comet's `benchmarks/nested/` (see Query provenance); the conversion is
`krishiv_bench/nested_tpch.py`, in DuckDB.

```bash
uv run krishiv-datasets tpch --sf 1            # the flat dataset first ($KRISHIV_DATA/tpch/sf1)
uv run krishiv-datasets tpch-nested --sf 1     # -> $KRISHIV_DATA/tpch-nested/sf1/<table>.parquet, zstd
uv run krishiv-bench nested-check --engine krishiv --sf 1 --runner PATH     # nested answers vs DuckDB's flat answers
uv run krishiv-bench nested-check --engine spark-connect --sf 1 --spark-remote sc://HOST:PORT   # the reference engine
uv run krishiv-bench run --engine krishiv --suite tpch-nested --sf 1        # timings (iterations, warm-up as other suites)
```

The conversion verifies itself before it reports done: row counts equal the source's, every array holds one element,
and the nested table flattened back equals the flat source, uncast, as a multiset in both directions (so a cast
that lost precision is caught). `nested-check` runs the 22 nested queries on the engine and the 22 flat TPC-H queries on DuckDB over the
flat tables, and compares rows (in order when the flat query has a top-level `ORDER BY`).
Only engines that run Spark SQL `explode` take part (Krishiv, Spark, Sail); the others are refused. Differences from
Comet's conversion: one `<table>.parquet` file per table instead of Hive-partitioned directories, and DuckDB's default
row-group size instead of 512 MiB. This is not part of the P2b exit gate.

## How a timed result is checked (`result_check`)

Every timed run of `reproduce` (and `abba`'s Krishiv side) must reproduce the verified answer's order-independent
checksum (`result_check.py`: row count, per-column counts and sums or value hashes, a row hash that ties the columns
together, and float columns also summed weighted by the row hash). The record's `result_check` text says how an engine
was held to it:

* Krishiv's runner answers `RUN_CHECKED` with the checksum of the timed run's own result, computed after the clock
  stops (`source: run`). A runner without the command answers only `RUN`; the adapter then checksums a separate untimed
  `DUMP` of the query and the record says so (`source: dump`).
* Spark Connect times `spark.sql(q)` plus `toArrow()` (the full result as Arrow, no per-row Python objects) and
  checksums it; the other adapters checksum the Arrow result they time.
* A query whose `LIMIT` may cut a tie, or an adapter with no checksum, is held to the row count only, and the record
  says that.

`--cgroup-gb` (the worker's memory cgroup) needs `--sequential`; without it the command is refused.

## Resource telemetry, cold runs and the scale ladder

`krishiv-bench run` records, per query, from `/proc/<pid>/io` and `/proc/<pid>/stat` deltas around each timed sample
(medians over the samples). Measured: Krishiv (the runner process tree), DuckDB (the harness process), Polars,
DataFusion and Spark local mode (the harness process and its children, Python baseline included), Spark Connect in a
container and in-process ClickHouse (chDB). **Not measured (fields are `null`):** a host Spark Connect server such as
Sail, and Krishiv's spill bytes (the runner does not report them yet).

| Field | Meaning |
|---|---|
| `read_bytes_median` | bytes fetched from the storage layer; 0 when the run came from the page cache |
| `rchar_median`, `syscr_median` | bytes requested of read syscalls (cache hits included) and the number of those syscalls |
| `read_size_mean_bytes` | `rchar / syscr`: small values mean many small reads |
| `cpu_seconds_median`, `avg_cores` | user+system CPU seconds; median of CPU / wall per sample. `report` lists the CPU time of every query with its ratio |
| `peak_rss_bytes`, `spill_bytes` | maximum over the samples; spill is `null` where the engine does not report it |

`krishiv-bench report` shows them in its "Resource use" table. A process of the tree that exits inside a sample
loses its last slice (at most 20 ms of sampling); `null` means "not measured", never 0.

`krishiv-bench run --cold` calls `posix_fadvise(POSIX_FADV_DONTNEED)` on every dataset file before each run, warm-up
included (no root needed; only clean pages are dropped), and records `"cold": {"enabled": true, ...}` in the result.
**Cold results are not comparable with warm ones**; SF10 and SF100 warm runs come from the page cache and hide
I/O-bound gaps that show at SF1000. `reproduce` (the `ours` method) and `abba` take `--cold` too and evict before every
timed run; `ab` and the `theirs` method of `reproduce` do not.

**Memory guard (`krishiv-bench run`).** Before every run, warm-up included, the harness waits until `MemAvailable` in
`/proc/meminfo` is at least `--min-mem-avail` of `MemTotal` (default 0.75; 0 turns it off; it gives up after 10
minutes and fails the query). A sampler tracks the lowest `MemAvailable` during the run; if it dips below the
threshold by more than the engine's own resident-set growth during the run (peak minus baseline RSS, or the whole
peak when the adapter has no baseline), a host balloon took the memory: the run is discarded, recorded under the
query's `invalid_samples` with `"reason": "memory reclaimed"` and its `engine_growth_bytes`, and retried up to
`--mem-retries` times (default 2). If every attempt dips, the query fails. Every adapter records a baseline: the
process tree's summed RSS at the start of the run for Krishiv, Polars, DataFusion and Spark local mode, the process
RSS for DuckDB, ClickHouse and Spark Connect, so memory an engine already held before the run is not credited. `report` lists the invalid runs in an "Invalid samples" section. The h2o suites, `ab`, `abba` and
`reproduce` do not use the guard yet.

`krishiv-bench report --suite tpch --ladder [result.json ...]` takes results at two or more scale factors (newest per
scale factor and engine) and flags each query whose engine / `duckdb` ratio grows by more than 1.5x between
consecutive scale factors; it warns when cold and warm results are mixed. A flagged query shows its CPU time ratio at
both scale factors, and each engine the geomean CPU ratio per scale factor over the queries that have one at all of them. It writes `ladder_<suite>.md`.

## Reference cache (`reproduce`, `abba`)

DuckDB's answers never change, and at SF1000 running it costs hours, so `reproduce` and `abba` keep what it produced
in `$KRISHIV_DATA/refcache/` and reuse it. An entry is keyed by the suite, scale factor, dataset (manifest checksum,
else each file's name, size, modification time and first and last 64 KiB), query id, the hash of the text DuckDB runs, and DuckDB's installed version; a change to
any of them is a miss. The engine under test is always run and checked against the cached rows exactly as against a
fresh answer.

| Command | What is reused | What stays live |
|---|---|---|
| `reproduce --sequential` | the answer **and** DuckDB's timed samples, CPU and peak RSS (also keyed by threads, memory, cgroup cap, sample count, `--cold` and the machine: CPU model, cores, RAM, host name); the record marks it `cached_utc` | the other engines |
| `reproduce` (interleaved), `abba` | the answer (the untimed correctness run is skipped; `abba` marks `reference_cached_utc`) | DuckDB's timed runs: interleaving exists to give both engines the same machine at the same moment, which a replayed time cannot |

The run record's `reference_cache` block says whether the cache was on and how many entries it read (`hits`) and wrote
(`stores`). On an `abba` hit DuckDB's untimed warm-up run is skipped while Krishiv still has its own; the entry says so
(`reference_warmup`). The `theirs` method of `reproduce` (best of N hot runs of each engine, DuckDB included) never
uses the cache. A cache write that fails (a full disk) is skipped, never fatal.

`--refresh-reference` runs DuckDB again and replaces the entries; `--no-reference-cache` neither reads nor writes
them. An answer over 1,000,000 rows is not stored. A replayed time was measured on the machine and load of its
`created_utc`, so refresh after a hardware or OS change.

## Result JSON (`$KRISHIV_DATA/results/<ts>_<engine>_<suite>_sf<N>.json`)
`machine` (CPU model, cores, RAM, OS, governor), `git` (krishiv-engine commit/branch/dirty), `engine` (name, version, config (Krishiv: threads, memory limit, `build_profile`, `target_cpu`), build, and `allocator` when the engine reports it, e.g. `mimalloc`, or `mimalloc+remap-8MiB` on Linux glibc (blocks of 8 MiB and more with an alignment of at most 4096 bytes are mappings grown by `mremap`, larger alignments stay with mimalloc; their huge pages follow `MIMALLOC_ALLOW_THP` when set, as mimalloc's do; musl builds keep plain `mimalloc`, which honours `MIMALLOC_ALLOW_THP=0`; the threshold is part of the name); the CLI prints it as `allocator=<name>` in `krishiv --version` and the bench runner as a `--build-info` field, the wheel via `krishiv.build_info()`),
`dataset` (name, SF, path, tables, generator version, manifest sha256), and per query: `iterations`, `times_s`, `p50_s`, `p99_s`, `min_s`, `max_s`, `mean_s`,
`throughput_qps`, `rows_returned`, `has_order_by`, `answer_check`, `rows_stored`, `peak_rss_bytes`, `baseline_rss_bytes`,
`cpu_seconds_median`, `spill_bytes` (null when not measurable), or `error`. Percentiles are nearest-rank, so with the default
5 iterations p99 equals max; use `--iterations 100` for a meaningful p99. Wall time is client-observed (includes result
transfer; results here are tiny). Two warm-up runs per query are discarded (`--warmup`); a per-query `--timeout` cancels hung queries (recorded as error). Absolute numbers on this shared laptop are for relative A/B only.

## Correctness
Two independent checks, both type-aware (`compare.py`, unit-tested):
1. **Official answers**: at run time each engine's rows are validated against DuckDB's bundled official TPC-H answer sets (`tpch_answers()`, SF-specific).
2. **Cross-engine**: the report compares the full stored result rows (`<run>.rows.json.gz` next to the JSON; up to 1M rows/query, anything not stored is listed as skipped).
Rules: ints/strings/dates exact (strings right-trimmed); DECIMAL vs DECIMAL at the smaller scale (so Spark's `AVG(DECIMAL)` -> scale 6 matches an
exact value, while equal-scale sums must match to the cent); DECIMAL vs double within half a unit of the decimal scale; double vs double rel 1e-6.
Row order is verified when the query has a top-level `ORDER BY` (ordered comparison; a pure order difference is reported as such), else rows compare as multisets.
The report never prints "all agree" if any check was skipped: skipped checks are listed explicitly.

## Datasets (`datasets/gen.sh` -> `krishiv-datasets`)
- **TPC-H** SF1/10/100 via `tpchgen-cli` (deterministic: regeneration reproduces identical sha256). Only SF1 generated so far.
- **TPC-H dbgen** (`gen.sh tpch-dbgen --sf 1`, dir `tpch-dbgen/sf1`): DuckDB's reference dbgen. tpchgen-cli's random *text* columns differ from dbgen, so
  q02/q10/q13/q15/q20 do not reproduce the official answers on `tpch` data (aggregates over numeric columns do). Official-answer validation therefore runs only on
  `tpch-dbgen` (`--dataset tpch-dbgen`); runs on `tpch` list the answer check as not performed (cross-engine comparison still runs).
- **TPC-DS** SF via DuckDB `tpcds` extension (`dsdgen`) -> Parquet (SF1 took ~1 min). Harness query files for all 99 are vendored,
  but only TPC-H has been run end-to-end / verified; no TPC-DS expected-row files yet.
- **DSB**: `krishiv-datasets dsb --sf N` (see the many-join suite above).
- **ClickBench**: `gen.sh clickbench --yes` downloads `hits.parquet` (~14 GB) or `--partitioned` (100 files). Not downloaded.
- **Nexmark**: simplified Python generator (person/auction/bid, default 2/6/92% mix, hot-key skew) producing batch Parquet. E05/E08 may need
  the reference generator or a Rust port (planned in P2); this one is for smoke/relative use.
- **Zipf**: `gen.sh zipf --rows R --keys K --alpha A` (alpha 0.8–1.5 supported; any alpha > 0); bounded Zipf by inverse CDF, key 0 hottest; tested in `tests/test_zipf.py`.

## Streaming Nexmark (`krishiv-nexmark`)

Events per second of each Nexmark query (q0-q23) over a Kafka backlog. The method is our own: one engine at a time,
`local[2]` in a container capped at 4 CPUs and 8 GiB, a Kafka input and output topic of 2 partitions, the same
backlog replayed for every query, the first 40% of it as warm-up and the next 40% timed. Only Spark Structured
Streaming runs today; the Krishiv leg is not written yet.

```sh
export KRISHIV_DATA=$HOME/krishiv-data
docker compose -f baselines/docker-compose.yml --profile nexmark up -d nexmark-kafka nexmark-spark   # wait about 20 s
uv run krishiv-nexmark                          # all queries, 2,000,000 events (200 s of event time)
uv run krishiv-nexmark --queries 5,7 --events 300000
docker compose -f baselines/docker-compose.yml --profile nexmark stop nexmark-kafka nexmark-spark
```

* **Data**: `$KRISHIV_DATA/nexmark/v1/e<events>_r<rate>_s<seed>/` (`events.jsonl`, `side_input.csv`,
  `manifest.json`), from a seeded generator with 1 person to 3 auctions to 46 bids. Each backlog has an input topic
  of its own, named by the checksum of its events. A topic with only part of its backlog (an interrupted load, or
  records past Kafka's retention) is refused: recreate the `nexmark-kafka` container.
* **Queries**: `queries/nexmark/spark/qNN.sql`, adapted from
  [nexmark/nexmark](https://github.com/nexmark/nexmark) (Apache-2.0) at commit
  `6b3646c3baec701f1fa74baf938d235f742e5d3c`. A `-- modified:` header says how a query differs from the original; the
  result carries that text. q4, q6, q9 and q19 are not run; the result file gives the reason for each.
* **Reading a result**: `events_per_second` is per query. Where the sink is Kafka, `output_rows` is recorded too: a
  windowed query with 0 rows did not close a window, either because the backlog is too short (10 s windows need well
  over 10 s of event time) or because the engine does not emit that query form.

## Large SQL programs (LARGE-PROGRAM)

How planning time and memory grow with the number of views. The program is generated from a seed: `views/10` tables,
views in chains 10 to 50 deep, each joining the view before it with 1 to 7 tables. It needs the `krishiv` wheel under
test.

```bash
uv run --with <krishiv wheel> python -m krishiv_bench.large_program measure --steps 100,1000,10000 --out large.json
uv run python -m krishiv_bench.large_program dbt --views 1000 out/large_dbt   # the same program as a dbt project, in a new or empty folder
```

The JSON has the seconds and the cumulative peak RSS of table creation, view creation (parse and analysis) and
`EXPLAIN` of every chain's last view (parse, analysis, optimize) per size, the log-log slope of each phase's time, and
the phases whose slope is above 1.15. Parse alone is not timed apart. Timed runs take the bench lock like any other.

## Query provenance / license
* **TPC-H / TPC-DS**: the query texts in `queries/` were not generated by us with `qgen` / `dsqgen`. They were exported
  (by `queries/export_queries.py`) from DuckDB's `tpch` / `tpcds` extensions (`tpch_queries()`, `tpcds_queries()`), which embed the
  standard query set with the default substitution parameters; expected row counts come from DuckDB's `tpch_answers()`. DuckDB is MIT-licensed;
  the benchmark specifications and query templates are (c) Transaction Processing Performance Council, whose end-user licence permits their use for
  benchmarking. Results from this harness are *TPC-derived* and not audited TPC results; they must not be published as official TPC-H/TPC-DS numbers.
  The harness pins `duckdb==2.0.1` (`pyproject.toml`). TPC-H `dbgen` text columns differ between DuckDB versions, and `tpch_answers()`
  matches the `dbgen` of the same version, so `tpch-dbgen` reference datasets are versioned by generator (see below); answer checks
  run only when the dataset's generator version matches the running DuckDB.
* **Nested TPC-H** (`queries/tpch-nested/`): the 22 queries are Apache DataFusion Comet's `benchmarks/nested/queries/q01..q22.sql`
  (apache/datafusion-comet PR #7044), **Apache-2.0**, copied unchanged with Comet's header (each states it is derived from TPC-H under
  the TPC Fair Use Policy; TPC-H queries are (c) 1993-2022 Transaction Processing Performance Council). The table layout is that of Comet's
  `scripts/nest_tpch.scala`, reimplemented in `src/krishiv_bench/nested_tpch.py`. Results are TPC-derived, not audited TPC results.
* **Spark-dialect identifiers**: eight TPC-DS texts (q16, q32, q50, q62, q92, q94, q95, q99) name columns with double
  quotes (`AS "order count"`), DuckDB's identifier quote. Spark SQL reads a double-quoted token as a string literal, so
  Spark 4.2 rejects them (`PARSE_SYNTAX_ERROR`); Spark-dialect engines (Krishiv, Spark, Sail) get backticks instead
  (`runner.backtick_identifiers`, applied at load time; an `<suite>/<engine>/qNN.sql` override still wins).
* **ClickBench** (ClickHouse/ClickBench, licensed **CC BY-NC-SA 4.0**): the query texts are **fetched, not redistributed**. They are not in this repository.
  On first use the harness downloads two files from the pinned upstream commit `0e10b8434eef001b43156b860a4e2e3665a35d51`
  (`duckdb-parquet/queries.sql` for every engine but ClickHouse, `clickhouse/queries.sql` for ClickHouse), checks their SHA-256 (pinned in
  `clickbench_queries.py`) and caches them under `$KRISHIV_DATA/cache/clickbench-queries/<commit>/`, outside the dataset directory `$KRISHIV_DATA/clickbench`.
  A download whose hash differs from the pin is rejected and never cached. The harness adapts the text at run time (`clickbench_queries.adapt`), without storing
  a modified copy: `STRLEN(x)` becomes `length(x)`; date-string bounds on `EventDate` become day numbers and `extract(minute FROM EventTime)` /
  `DATE_TRUNC('minute', EventTime)` become integer arithmetic (the raw Parquet columns are a day count and epoch seconds, read without a view); and
  q11, q18, q19, q22, q23, q25, q31-q33, q39-q41 get tie-break sort keys (`TIE_BREAK`) so `LIMIT` / `OFFSET` results are deterministic across engines;
  and q29's `REGEXP_REPLACE` is written per dialect (`REGEX_Q29`) so every engine except ClickHouse (which runs its own upstream text, see below) computes Spark's answer: Spark-dialect engines (Krishiv, Spark, Sail) get
  `'$1'` and `'\\.'` (Spark reads `'\1'` as the string `1`), RE2 engines a pattern with Java's line-terminator semantics for `.` and `$` spelled out.

The harness pins `duckdb==2.0.1` (`pyproject.toml`). TPC-H `dbgen` output differs between DuckDB versions (text columns in every
table), and `tpch_answers()` matches only the `dbgen` output of the same version. Datasets are versioned by generator:

- `tpch-dbgen/sf1` (and `sf10`): unversioned, generated by DuckDB 1.5.6. Answer checks apply only under 1.5.6.
- `tpch-dbgen/sf1-dbgen-2.0.0`: generated by DuckDB 2.0.0 `dbgen` (`uv run krishiv-datasets tpch-dbgen`). All 22 answer checks
  passed under DuckDB 2.0.0. Under the 2.0.1 pin its answers are not checked (the run prints "answers not checked"):
  generate `tpch-dbgen@2.0.1` with `uv run krishiv-datasets tpch-dbgen` for answer-checked TPC-H runs. Select a
  dataset with `--dataset tpch-dbgen@<version>`.

A dataset is never regenerated in place. A new generator version gets a new versioned directory, and the existing one stays.
Results and Spark goldens stay tied to the dataset they were produced from (recorded in each result JSON and its manifest under
`$KRISHIV_DATA/manifests/`). A harness run checks answers only when the dataset's generator version matches the running DuckDB.

### ClickHouse queries and dialect differences
* **TPC-H**: `queries/tpch/clickhouse/qNN.sql` are ClickHouse's own TPC-H queries, `tests/benchmarks/tpc-h/queries/query_NN.sql` in
  [ClickHouse/ClickHouse](https://github.com/ClickHouse/ClickHouse) at commit `a79b7c063486` (Apache-2.0). Each file's header names its source and any
  adaptation: Q6 uses the alternative formulation from the upstream README (ClickHouse issue 70136), Q15's `CREATE VIEW` / `DROP VIEW` pair is a `WITH` clause (one
  statement per query); the other 20 are verbatim (Q11 is the SF1 file; its `HAVING` fraction is the same constant the shared query uses).
* **ClickBench**: ClickHouse runs the upstream `clickhouse/queries.sql`, fetched and adapted as described above (not stored here).
* **Verdicts**: every ClickHouse result is compared with DuckDB's by the type-aware comparison. A difference that is a verified property of ClickHouse's
  dialect or types is recorded as `mismatch-dialect` with the reason (`dialect.py`; the query is not timed, like any non-`ok` verdict), but only when the
  observed rows differ in the documented way (a per-query check against the DuckDB rows); any other difference, on a listed query too, stays `mismatch`.
  Currently: TPC-H q08 (DECIMAL division truncated to 4 places; DuckDB returns a double), ClickBench q28 and q29 (`length()` counts bytes,
  DuckDB counts characters; the byte mean must be larger for at least one key, and at most 4 times the character mean). ClickBench q04 (`avg` of an
  int64 column) stays a plain `mismatch` until the overflow can be checked against an independent expected value. Checked on TPC-H SF1 (all 22: 21 `ok`, q08 `mismatch-dialect`) and a 2M-row slice of
  `hits.parquet` (40 of 43 `ok`, q28/q29 `mismatch-dialect`, q04 `mismatch`); the full 100M-row file needs the benchmark server.

## db-benchmark's own scripts

`krishiv_bench.dbbench_solution` writes the `krishiv/` solution directory of a checkout of
<https://github.com/duckdblabs/db-benchmark> (`groupby-krishiv.py`, `join-krishiv.py`, `setup-`, `upg-` and
`ver-krishiv.sh`) and, with `--checkout`, names the solution in the benchmark's own files (`_launcher/launcher.R`,
`_launcher/solution.R`, `run.sh`, `_control/solutions.csv`, `_report/report.R`, `_benchplot/benchplot-dict.R`, the
regression workflow and the README), so the benchmark's own runner (`run.sh`) runs Krishiv through the Python session
and writes `time.csv` / `logs.csv` rows the way every other solution does. An edit whose anchor text is missing is an
error: the benchmark changed and the edit needs a look. The question SQL and the checksum columns are the ones of the
`h2o-*` suites above (one text for both harnesses); the CSV is loaded once to Parquet in `$SPILL_DIR` (untimed), each
question is run twice (the benchmark's `run` 1 and 2), the timed part ends with the answer held as an Arrow table, and
`chk` is summed over that table in a separately timed step. At 1e9 rows (or with `KRISHIV_ON_DISK=true`) the answer
is written to a Parquet file instead and the log says `on_disk` `TRUE`. `setup-krishiv.sh` installs the released
package, or the wheel named by `KRISHIV_WHEEL`; `KRISHIV_MEMORY_LIMIT` sets `krishiv.memory.limit`.

```bash
uv run python -m krishiv_bench.dbbench_solution --checkout ~/db-benchmark
uv run python -m krishiv_bench.dbbench_report --ours ~/db-benchmark/time.csv --check duckdb
uv run python -m krishiv_bench.dbbench_report --ours time.csv --published upstream/time.csv --data G1_1e7_1e2_0_0
```

`--check` compares Krishiv's answers with another solution's (row and column counts and the `chk` sums, which the
benchmark writes rounded to three decimals) and exits 1 on any difference or missing row. A `time.csv` grows with every
launcher run: for each solution and data set only the rows of its newest run are read, so an answer from an earlier run
never stands in for one the newest run did not give (`--batch` names one run instead). `dbbench_report --published` prints the second-run times next to the published solutions (`*` = spilled, `FAIL` = no row) and
Krishiv's ratio to each.

`bench/dbbench/dryrun.sh <work dir> <1e7|1e8|1e9> [groupby|join]...` is the whole dry run in a container
(`bench/dbbench/Dockerfile`): it clones the benchmark at a pinned commit, registers the solution, installs duckdb and
krishiv with the benchmark's own setup scripts, moves the published `time.csv` and `logs.csv` aside
(`*.published.csv`) and then, one data set at a time, generates the CSVs with the
benchmark's R generator, runs the benchmark's `run.sh` for both solutions and deletes the CSVs. It exits 1 if a
generator or a solution failed; the answers are compared afterwards with `dbbench_report --check duckdb`. The header
of the script lists its environment variables (`KRISHIV_WHEEL`, `KRISHIV_MEMORY_LIMIT`, container memory, a data-set
filter). The R generator holds the whole table in memory, which at 1e9 rows is more than a 64 GB machine has. There,
generate with `datasets/gen.sh h2o-groupby --size 1e9` (chunked; the same columns, not the same values), write each
Parquet file as a CSV under the benchmark's file name (`G1_1e9_1e2_0_0.csv`; for join `J1_1e9_NA_0_0.csv` and the
three right-hand tables `J1_1e9_1e3_0_0.csv`, `J1_1e9_1e6_0_0.csv`, `J1_1e9_1e9_0_0.csv`) and pass the directory as
`DBB_DATA_DIR`: nothing is generated or deleted then. The container is not the benchmark's machine, so its times
are ours, not the published ones.

`DBB_SOLUTIONS` names the solutions the dry run installs and runs (default `duckdb krishiv`; also `polars`,
`datafusion`, `spark`) and `DBB_MACHINE_TYPE` the machine label they see (default `c6id.metal`).
`bench/dbbench/samebox.sh <work dir> <1e7|1e8|1e9> [groupby|join]...` is the same-box comparison: all five solutions,
`MACHINE_TYPE=c6id.4xlarge` (the benchmark's Small machine, so at 1e9 each solution takes its own small-machine path:
DuckDB's on-disk database, Polars' streaming engine, Spark's smaller heap) and a 32 GB container without swap. It
refuses to start on a loaded box (`DBB_MAX_LOAD`, default 2), logs the load before and after, runs the answer check
and writes `<work dir>/samebox-<rows>.md` with `krishiv_bench.dbbench_samebox`:

```bash
uv run python -m krishiv_bench.dbbench_samebox --checkout <work dir>/db-benchmark --machine-type c6id.4xlarge
```

Per data set that report has the first-run and second-run seconds of every solution per question (the benchmark ranks
by the first run; a question without a time shows `timeout`, `killed`, `exit N`, `no finish` or `absent` from the
launcher's log), and per solution the questions finished, the first-run sum, the highest `mem_gb`, the script's wall
time next to the launcher's limit, and the seconds of the script outside its questions (wall time minus every question
and check time: start, CSV load, re-save, printing). That last column is the load-only timing: at 1e9 rows the load and
the questions share the launcher's 60 minutes. Krishiv's ratio to DuckDB and Polars is over the questions both
finished, and `here / published` is each solution's first-run sum on this box over its published sum for the same
machine label (the newest published batch): factors that are about equal across solutions mean the box ranks them as
the published machine does. The report does not compare answers; `dbbench_report --check` does.

**CPU time**: the dry run reads the container's CPU counter (`cpu.stat`, cgroup v2) five times a second into
`db-benchmark/cpu.samples`; the solutions' scripts stay unchanged. A row of `time.csv` is stamped right after its
check, so the report knows when each question ran and takes the counter's difference over that window, first and
second run, for every solution alike. A window's ends are exact to about 0.2 s, so short questions are rough; the
ratio to DuckDB and Polars is of the first-run sums and needs 2 s of CPU on both sides.

## ClickBench under a small memory cap, quick form (`clickbench_quick`)
ClickBench's small machines are c6a.large (2 vCPUs, 4 GiB) and t3a.small (2 vCPUs, 2 GiB). The run that predicts the
board is the board's own script in a guest of that shape; this is the form for iterating on one box. It takes any
installed ClickBench entry directory (ours or the board's `duckdb-parquet`, `polars`, `datafusion`) and starts every
try of every query as a new `./query` process (SQL on stdin, the entry's seconds on the last stderr line) in its own
scope:

```bash
uv run python -m krishiv_bench.clickbench_quick --entry <entry dir> --out <dir>        # 4g then 2g, CPUs 0-1, 3 tries
uv run python -m krishiv_bench.clickbench_quick --entry <entry dir> --caps 4g --only 18,28,32-34 --scratch <spill dir>
```

* **Query numbers** are the page's (`Q0`..`Q42`: the line of `queries.sql` counted from 0, blank lines skipped),
  written `q00`..`q42` in the report, the directories and `--only`. `clickbench_samebox` and its kept answers use the
  same names. The board driver's `result.csv` counts the same queries from 1.
* **Scope**: `systemd-run --user --scope -p MemoryMax=<cap> -p MemorySwapMax=0 -- taskset -c <cpus> <entry>/query`.
  No engine memory setting is passed: the entry's defaults decide. `--timeout` is off by default, as on the board.
* **An entry with a server** (the board's `BENCH_RESTARTABLE`, `yes` unless the entry's `benchmark.sh` sets it to
  `no`: `polars`, every database with a daemon): `./query` is only a client there, so the scope of a try runs the
  board's whole cold cycle, `./stop`, `./start`, `./check` until it succeeds (300 s), `./load` when the entry keeps
  its data in memory (`BENCH_DURABLE=no`), `./query`, `./stop`. Every try has a new server, so "hot" is the page
  cache only; the seconds are the query's (the board adds the reload to the first try of a `BENCH_DURABLE=no` entry,
  this form leaves it in the process wall time). No startup probe for such an entry.
* **Per try**: `finished`, `killed`, `timeout` or `failed` (the `memcap` rules; exit 0 without a time is `failed`),
  the entry's seconds, process wall time, CPU seconds of the process tree (the scope's `cpu.stat` when that is
  larger: a server that left the tree), the scope's highest resident set and
  `memory.peak`, the peak size of `--scratch` (name the engine's spill directory; nothing is sampled without it) and
  a digest of the printed result. A query whose finished tries print different text, within a cap or between caps, is
  `differs`: a wrong answer, or for an entry that prints rows an unordered `LIMIT`. Answers are not compared between
  engines.
* **Cold** is `fadvise eviction` of `--data` (default `<entry>/hits.parquet`) before each first try, not the board's
  `drop_caches`; hot is the smaller of the later tries.
* **Not the board's machine**: the cap is a cgroup on a larger host, so an engine that sizes itself from physical
  memory sees the host's, and the data file's page cache is charged to the scope and reclaimed under pressure.
  Numbers from this form are never quoted as ClickBench results.
* **Startup probe** (`--probe N`, default 10): `SELECT 1` through the same script without a cap; process wall time,
  the entry's own seconds and the difference, which every timed try on the board pays outside the query's clock.
* **Output**: `<out>/clickbench-quick-<ts>.json` (rewritten after every query; `board_result` holds the board's
  `[try1, try2, try3]` arrays with `null` per cap), a `.md` next to it and each try's stdout and stderr under
  `<out>/clickbench-quick-<ts>/<cap>/qNN/tryN/`.

## ClickBench on one box, the board's own scripts (`clickbench_samebox`)
The private same-box run: the board's `benchmark.sh` of several entry directories of one ClickBench checkout, one
after the other on one machine, then one report. It is for a throwaway machine (a guest of the board's shape): the
board's scripts install packages and drop the page cache with `sudo` before each query, and the script refuses to
start without passwordless `sudo` or above a 1-minute load of 2 (`CB_MAX_LOAD`).

```bash
CB_KRISHIV_ENTRY=<our entry dir> CB_MACHINE=guest-12cpu-32g bench/scripts/clickbench_samebox.sh <ClickBench> <out dir>
bench/scripts/clickbench_samebox.sh <ClickBench> <out dir> duckdb-parquet krishiv         # named entries only
python3 -m krishiv_bench.clickbench_samebox --checkout <ClickBench> --out <out dir> --machine <label> --answers
```

* **Run**: entries in `CB_ENTRIES` order (default `duckdb-parquet polars datafusion spark krishiv`), each with the
  driver's defaults (`BENCH_*` variables pass through), except `BENCH_CONCURRENT_DURATION`, which defaults to 0 here:
  the driver's 10-connection, 600 s phase is off in four of the five entries' own `benchmark.sh` and is no part of a
  time comparison. The board's download script runs `wget --continue` in each entry's own directory, so every entry
  downloads the 14.8 GB file again; `CB_HITS=<complete hits.parquet>` hard-links it (copies across file systems) into
  each entry before its run and takes it out after (wget then answers "already fully retrieved"). Kept per entry:
  `<entry>.log` (the driver's output), `<entry>.err`, `<entry>.result.csv`; `samebox.log` has the checkout's commit,
  CPUs, memory and the load before and after each entry.
* **Answers**: the driver discards what a query prints, so after an entry's run each query runs again and its text
  is kept in `answers/<entry>/qNN.txt` (`q00`..`q42`, the page's `Q0`..`Q42`, as in the report and in
  `clickbench_quick`; `CB_ANSWERS=0` skips this). An entry whose `benchmark.sh` sets
  `BENCH_DURABLE=no` (polars) has lost its data file by then, so this pass needs `CB_HITS` and runs `./load` again.
  The report compares each entry's answers with the base entry's (`krishiv_bench.clickbench_answers`, one reader per
  output form: DuckDB's box, Polars' frame and Python values, the `+---+` tables of datafusion-cli and Spark, our
  entry's row count). Per query: `same` (both print every row, equal values in any order), `rows` (equal row counts;
  one of the two does not print every row, or prints none), `differs`, `rows N/M` (counts differ), `partial` (no count
  printed), `unread` (no known form), `-` (no file). What it cannot see: DuckDB's and datafusion-cli's clients show
  40 rows and Spark's `show(100)` 100, so longer answers compare by count only; Spark cuts strings at 20 characters
  (compared on the first 17); an empty string and NULL are one value; numbers match within 1e-5 unless both are
  integers; `differs` under `LIMIT` with ties can be two right answers. Our entry prints only its row count, so
  against it every verdict is `rows` at best. The readers are tested on the output of the Python packages
  (`tests/fixtures/clickbench_answers/`), not yet on the clients' own output.
* **CPU time**: the same pass reads the busy time of the whole machine (`/proc/stat`: user, nice, system, irq,
  softirq) right before and after `./query`, so client and server both count and every entry is measured alike. Each
  query runs twice there: cold, after a page-cache drop (the server is not restarted, unlike in the driver's runs),
  which is the run whose text is kept, and hot, right after. `answers/<entry>/cpu.tsv` has the CPU and elapsed seconds; the report
  has the sums, the ratio to the base entry (geometric mean over queries with 0.2 s or more on both sides) and every
  query. The machine's own background is in the numbers: it is measured for `CB_IDLE_SECONDS` (default 5) before each
  entry's queries and shown as busy cores. A query whose reading is more than 10% background (busy cores at idle times
  its elapsed seconds) on either side, or whose background is unknown (`CB_IDLE_SECONDS=0`), has no ratio and is
  marked `*`, so run on a quiet, dedicated box.
* **Report** (`samebox.md`, by `krishiv_bench.clickbench_samebox`, standard library only): cold (try 1) and hot (the
  smaller of tries 2 and 3, none unless both finished) per query and entry; per entry the finished counts, sums over
  the queries every entry finished, load time, data size, startup time; the ratio to `CB_BASE` (default
  `duckdb-parquet`) as the geometric mean of `(0.01 + t) / (0.01 + t_base)` over common queries; the page's summary
  formula among these entries (best entry per query = 1; a query without a time counts as twice the larger of 300 s
  and the entry's slowest query), which ranks this run's entries and is not the number the page shows; and the
  calibration factor of each entry against its newest published file for `CB_PUBLISHED_MACHINE` (default
  `c6a.4xlarge`).
* **JSON**: `<entry>.json` is the entry's result in the board's form (`template.json` plus date, machine, load time,
  data size, `result`). The combined metric of the page (load time and data size weighted in) is not computed.
* The exit code is 1 when an entry's `benchmark.sh` failed, an entry was missing or a try has no time.

## File formats (`krishiv-io-bench`, BENCH-IO)

Scan and write of Parquet, ORC, CSV, JSON, XML, text, Avro, Excel, protobuf and Vortex on `krishiv-connect`,
`spark-connect`, `duckdb` and `polars`. Krishiv reads and writes Vortex only in a build with `--features vortex`
(not a default feature, and not in `full`): without it the two Krishiv Vortex cases fail.

```bash
export KRISHIV_BENCH_SERVER=<path to a dist build of krishiv>
docker compose -f baselines/docker-compose.yml up -d spark   # only for spark-connect
uv run krishiv-io-bench --rows 1000000 --iterations 3        # --engines, --formats, --ops, --warmup
docker compose -f baselines/docker-compose.yml stop spark
```

- **Data:** one seeded table in `$KRISHIV_DATA/io-bench/v1/<rows>/`, one `input.<format>` each (`input.xlsx` for
  Excel), written by pyarrow, DuckDB, Polars, protobuf or the standard library, so every engine scans the same bytes.
  A run writes only the inputs that are missing, and stops when `input.parquet` has another number of rows. Excel holds at most 1,048,575 rows. Vortex inputs use DuckDB's
  `vortex` extension, which DuckDB downloads on first use.
- **Cases:** `scan` reads the input and computes one summary row over all columns; `write` reads the Parquet input and
  writes the format.
- **Correctness:** every run is compared with the source's summary. A written output is read back by a library outside
  the engine under test; Spark in its container writes inside the container, so Spark reads its own output back and no
  size is recorded. Vortex output is read back with DuckDB's extension, also when DuckDB wrote it. Avro output is read back with
  DuckDB's `avro` extension, so DuckDB's own Avro write is not run. A case with a wrong
  answer is `wrong` and has no time. The command exits non-zero when a case is `wrong` or `failed`.
- **Status:** `unsupported` (the harness has no API of the engine for the format) or `failed` with the engine's error.
  The plain `apache/spark:4.2.0` image has no Avro, protobuf, Vortex or S3 module; add
  `-f baselines/docker-compose.io-files.yml` to the `up` command for them.
- **Recorded:** `$KRISHIV_DATA/results/<time>_io_<rows>.json` and `.md`: median seconds, rows and MB per second,
  CPU-seconds, peak memory, engine configs and the load average. Engines take turns, in an order rotated by iteration.
  Peak memory of DuckDB and Polars is that of the harness process, which hosts them; Krishiv's is its server's.

**Object storage** (`--object-files N`): each engine scans `N` Parquet files under a prefix of the compose MinIO.
Krishiv needs a build with the features `server,connect,cloud`; without `cloud` it rejects the S3 URLs.
`scan-cold` is the first read of a new prefix and `scan-warm` the next read of the same prefix; each iteration uploads
its own prefix and removes it afterwards. Spark's scan needs the S3A packages of `docker-compose.io-files.yml`, so run
it apart from the table formats and ClickBench, whose Spark server does not have them.

**ClickBench on Iceberg** (`--clickbench-rows N`, `--clickbench <hits.parquet>` if it is not under `$KRISHIV_DATA`):
the Spark engines load the first `N` rows into an Iceberg table each and run the 43 queries. Every result is compared
with DuckDB's over the same rows. It needs the `io-iceberg` services and the Krishiv build of the table formats below.

```bash
docker compose -f baselines/docker-compose.yml -f baselines/docker-compose.io-files.yml up -d spark minio
uv run krishiv-io-bench --rows 100000 --object-files 100
```

Not covered: Hudi (no Krishiv writer yet), Paimon and Lance (no connector).

**Table formats** (`--tables delta,iceberg`): each engine builds its own table from the same Parquet input and runs
`write`, `append`, `delete`, `scan`, `merge` and `compaction` in order. After each step the engine reads the table back
and the answer is compared with the one DuckDB computes from the source. A failed or wrong step fails the steps after
it. A step's rows per second counts the rows it writes or reads; `delete` and `merge` count the rows of the table they
start from. A compaction that rewrites no file fails.

- Delta: a path table with deletion vectors; compaction is `OPTIMIZE`.
- Iceberg: a table of an Iceberg REST catalog (Apache's fixture, warehouse on the compose MinIO) with the default table
  properties, so `DELETE` and `MERGE` are copy-on-write; compaction is `CALL ... rewrite_data_files` with `rewrite-all`. The Spark side
  is 4.1, as Iceberg 1.12.0 has no runtime for 4.2. The tables of a run stay in the MinIO bucket `krishiv-io-bench`.

The two formats need different Spark servers, so run one format at a time. Krishiv needs a build with the features
`delta,iceberg,catalog-iceberg-rest`:

```bash
docker compose -f baselines/docker-compose.yml -f baselines/docker-compose.io-tables.yml up -d spark
uv run krishiv-io-bench --engines krishiv-connect,spark-connect --formats "" --tables delta
docker compose -f baselines/docker-compose.yml -f baselines/docker-compose.io-iceberg.yml up -d spark minio iceberg-rest
uv run krishiv-io-bench --engines krishiv-connect,spark-connect --formats "" --tables iceberg
```

## Connectors (`krishiv-connect-bench`, BENCH-CONNECT)

A JDBC batch write into PostgreSQL and a Kafka stream into Parquet files on `krishiv-connect` and `spark-connect`,
each output compared with what the generated rows must give.

```bash
export KRISHIV_BENCH_SERVER=<a build of krishiv from source with --features server,connect,jdbc>
cd baselines
docker compose -p krishiv-bench -f docker-compose.yml -f docker-compose.io-connect.yml --profile kafka up -d \
  spark kafka postgres    # recreates the bench Spark container with the Kafka and PostgreSQL packages
cd .. && uv run krishiv-connect-bench --rows 100000 --rate 1000 --seconds 30   # --engines, --connectors
docker compose -p krishiv-bench -f baselines/docker-compose.yml -f baselines/docker-compose.io-connect.yml \
  --profile kafka stop spark kafka postgres
```

- `jdbc write`: a new table, read back with `psql`. The `krishiv-connect` server runs on the host: it writes to the
  port the compose file publishes (`$POSTGRES_PORT`, 19432), with `krishiv.io.egress.allowedCidrs=127.0.0.0/8`, and
  the harness calls `save("")`, as the Connect server asks every `save()` for a path.
- `kafka drain`: a backlog taken with `availableNow`. `kafka delay`: rows sent at `--rate`; p50 and p99 from a row's
  send to the modification of the file that holds it. `kafka recovery`: the Spark container is killed during the stream
  and the query restarts from its checkpoint; the time runs from the kill to the first new file. A replayed row may
  appear twice after the kill, so only the distinct rows are compared there.
- Not measured, with the reason in the report: Kafka on `krishiv-connect` (no streaming over Spark Connect), and the
  other connectors no Spark Connect session reaches.
- The run holds `$KRISHIV_DATA/.bench.lock`: `recovery` kills the shared Spark container. `krishiv-bench run` and
  `nested-check` with `--engine spark-connect` take it too, as do `minimize --reference spark-connect` and the other
  benchmarks that use it. The lock is in one data root: runs that share the Spark container must share `$KRISHIV_DATA`.
