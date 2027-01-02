# memcap-codecut: engines under a hard memory cap, in Docker

Method follows the CodeCut article "DuckDB 2.0 vs Polars 2.2: Which Is Better for Big Data?" (2026-12-01); no code
taken from it. The scripts here are written from the article's text (its queries, row counts, group keys and caps).
The harness's own `memcap` suite (`../src/krishiv_bench/memcap*.py`) is separate: systemd scopes, synthetic sales data.

## Queries

| id | query | data |
|---|---|---|
| `q1_groupby` | count and avg(fare_amount) grouped by PULocationID, DOLocationID, pickup hour (about 12.4M groups) | NYC yellow taxi 2024-01..10 (about 34M rows) |
| `q2_join` | rides JOIN payments ON trip_id, avg(tip_amount) by PULocationID | 100M x 100M rows |
| `q3_orderby` | full sort of rides by pickup time, trip_id (every row kept) | the 100M-row rides table |
| `q4_tpch_q18` | TPC-H q18 | SF10, `bench/datasets/gen.sh tpch --sf 10` |

`rides` and `payments` are the taxi trips copied three times with a `trip_id`, split into two tables. When the taxi
files are not on disk, `synth_rides.py` makes synthetic tables with the same columns and key range; results on them
are labelled synthetic.

Every engine ends in the same sink: the result is written to Parquet (`INSERT OVERWRITE DIRECTORY ... USING parquet` in
Krishiv, `COPY ... TO` in DuckDB, `sink_parquet` in Polars lazy), so no engine holds the result set in memory.

## Run

`run_matrix.py` starts one container per run: `docker run --rm --memory=<cap> --memory-swap=<cap>` (no swap), 8 CPUs,
data read-only, spill in `/work`, result in `/out`. Caps 6, 4, 3, 2.5, 2, 1.5 and 1 GB; 3 runs per cell (a cell whose
first run is killed or fails is not repeated). Krishiv is the release `krishiv` CLI with `krishiv.memory.limit` set to
the cap (`--limit-fraction` sets it lower); DuckDB 2.0.0 and Polars 2.2.0 come from `requirements.txt`.

Per run: wall time, peak resident memory of the container (anonymous + shared + mapped file pages sampled from the
cgroup's `memory.stat`; the cgroup `memory.peak`, which includes page cache, is kept too), peak bytes under `/work`
(spill), and a state: `finished`, `killed` (the container's OOM kill count or exit 137), `errored` (non-zero exit, no
result, or an error word in the log: exit codes lie), `timeout` or `wrong`. A finished run's result is checked against
DuckDB's answer at the largest cap: row count and integer column sums exactly, float sums within a relative 1e-9 and, for the
sort, an order checksum.

Disk: `run_matrix.py` stops when the filesystem of `--root` has under 15 GB free. The data, spill, logs and results
live under that one folder; the script empties the spill and result folders after each run, and whoever ran it
deletes `--root` when done.

```text
uv venv --python 3.12 venv && uv pip install --python venv/bin/python polars==2.2.0 duckdb==2.0.0 pyarrow
docker build -t memcap-bench bench/memcap-codecut
venv/bin/python bench/memcap-codecut/synth_rides.py <root>/data          # or the real taxi tables
venv/bin/python bench/memcap-codecut/run_matrix.py --root <root> --krishiv <path to krishiv> --queries q3_orderby
```
