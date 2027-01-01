---
description: "EXPLAIN ANALYZE: per-operator cost of a query."
---

# EXPLAIN ANALYZE and EXPLAIN VERBOSE

Two query-debugging statements that Spark does not have. Spark's own
`EXPLAIN [EXTENDED | CODEGEN | COST | FORMATTED]` works as in Spark 4.2.

| Statement | What it does |
|---|---|
| `EXPLAIN ANALYZE <query>` | Runs the query, drops its rows and prints the physical plan with each operator's metrics. |
| `EXPLAIN VERBOSE <query>` | Prints the plan at every stage: parsed, analyzed, after each optimizer rule that changed it (with the lines it changed), optimized and physical. Does not run the query. |

In Spark 4.2 both are syntax errors. `EXPLAIN ANALYZE TABLE ...` (or `TABLES`) is
Spark's explanation of an `ANALYZE` statement, which Krishiv does not print: it is a syntax error. Unlike
Spark's `EXPLAIN`, a query that fails to analyze, plan or run is an error
here, not part of the text.

## Entry points

| Where | Profile (`ANALYZE`) | Stages (`VERBOSE`) |
|---|---|---|
| SQL | `EXPLAIN ANALYZE SELECT ...`: one row, column `plan` | `EXPLAIN VERBOSE SELECT ...` |
| Rust | `DataFrame::explain_analyze()` returns a `QueryProfile`; `collect_with_profile()` also returns the rows | `DataFrame::explain_verbose()` returns an `ExplainVerbose` |
| Python | `df.explain(analyze=True)`; `df.explainString(analyze=True, json=True)` | `df.explain(verbose=True)`; `df.explainString(verbose=True, json=True)` |
| CLI | `krishiv sql --explain-analyze [--json] -e '...'` | `krishiv sql --explain-verbose [--json] -e '...'` |

`QueryProfile::to_text` prints the text below; `to_json` writes the JSON
document. Pass `TextOptions::masked()` to replace the values that change
from run to run (times, memory, driver and thread counts, hash-seed
dependent table statistics) with `<t>`, `<mem>` and `<n>`, for golden tests.

## Reading the profile

TPC-H Q18 at scale factor 1 on 12 threads (excerpt):

```text
== Physical Plan (analyzed) ==
wall 508.6 ms, 7 pipelines, 54 drivers, 12 threads (most in one pipeline), 1 worker
TopN 100, [o_totalprice#11 DESC NULLS LAST, o_orderdate#12 ASC NULLS FIRST]
:  · sink   #1 TopN p1: in 57 rows (1 batch); compute 13.1 ms (max 13.1 ms, 1 driver); peak mem 7.3 KiB
:  · source #22 TopN p0: out 57 rows (1 batch); compute 5.3 µs (max 5.3 µs, 1 driver); io 0.0 µs (max 0.0 µs)
+- Project [c_name#1, c_custkey#0, o_orderkey#8, o_orderdate#12, o_totalprice#11, sum(l_quantity#21)#4611686018427387905 AS sum(l_quantity)#50]
   :  · operator #21 Project p1: in 57 rows (1 batch); out 57 rows (1 batch); compute 1.2 µs (max 1.2 µs, 1 driver)
   +- HashAggregate keys=[c_name#1, c_custkey#0, o_orderkey#8, o_orderdate#12, o_totalprice#11], functions=[sum(l_quantity#21)]
      :  · sink   #2 HashAggregate p2: in 399 rows (56 batches); compute 937.7 µs (max 222.0 µs, 12 drivers); peak mem 9.9 MiB; groups=57 spill_runs=0 spill_files=0 spill_bytes=0 B repartitions=0 hash_entries=57 hash_buckets=128 (load 0.45) hash_index=swiss probe_lookups=447 probe_key_compares=346 (avg 0.77) max_probe_length=1
      ...
                     :  · sink   #4 HashAggregate p4: in 6001215 rows (1484 batches); compute 966.7 ms (max 260.6 ms, 12 drivers); peak mem 655.1 MiB; groups=1500000 spill_runs=0 spill_files=0 spill_bytes=0 B repartitions=0 hash_entries=1500000 hash_buckets=2097152 (load 0.72) hash_index=swiss probe_lookups=7359710 probe_key_compares=4863528 (avg 0.66) max_probe_length=6
                     :  · source #6 HashAggregate p3: out 1500000 rows (367 batches); compute 128.3 ms (max 17.4 ms, 12 drivers); io 0.0 µs (max 0.0 µs)
                     +- Scan spark_catalog.default.lineitem [l_orderkey#17, l_quantity#21] (ids +16)
                           · source #5 FileScan p4: out 6001215 rows (1484 batches); compute 145.8 ms (max 19.0 ms, 12 drivers); io 117.2 ms (max 13.1 ms); peak mem 19.6 MiB
Result:
   sink   #0 Result p0: in 57 rows (1 batch); compute 1.3 µs (max 1.3 µs, 1 driver)
Pipelines:
   p2: wall 125.5 ms, 12 drivers, 12 threads: #16 FileScan -> #17 HashJoinProbe -> #18 Project -> #19 HashJoinProbe -> #2 HashAggregate
   ...
```

Each plan node is followed by the operators that implement it, one line
each: role (`source`, `operator`, `sink`), operator id, name and the
pipelines it runs in. A pipeline breaker (aggregate, sort, the build side
of a hash join) has a sink in one pipeline and a source in the next.
An `Exchange` node (`hashpartitioning`, `SinglePartition`,
`rangepartitioning`) or `BroadcastExchange` marks where rows change
partitions; on one worker it is carried out by the operators around it,
so it lists no operators of its own.

| Field | Meaning |
|---|---|
| `in` / `out` | Rows and batches received and produced. |
| `compute` | Time in the operator, summed over its drivers; `max` is the largest single driver's share, so `max` close to `compute / drivers` means an even spread and `max` close to `compute` means skew. |
| `io` | For a source: time waiting for data (I/O), summed, with the per-driver maximum. |
| `memory wait`, `sink wait` | Time waiting for a memory grant and for a full downstream buffer, without the time the driver spent spilling its own state meanwhile (shown under `spilled`). |
| `peak mem` | Peak bytes reserved through the operator's memory consumer, summed over drivers (an upper bound of the true peak). |
| `spilled` | Spills serviced, the bytes they freed and the time spent writing them, summed over drivers. |
| `spill files` | Spill files the operator wrote, requested or on its own (a grace join's partitions, an aggregate's or sort's runs), and the bytes written as stored. |
| `memory:` (header) | The query pool's peak reserved bytes and its limit (`none` when only the process limit applies). When the scans decoded with memory the pool did not count, also the most such bytes at once (`scan decode unreserved peak`) and the bytes of decode shares revoked to fund other operators (`revoked`). |
| `scan_reads`, `scan_read_bytes`, `scan_read_wait_ns`, `scan_read_inflight_ns` | A file scan's reads, summed over its splits: fetches completed (the byte ranges the scan asked for together; the I/O scheduler may coalesce them into fewer store requests), the bytes their ranges cover, the time the scan was blocked waiting for a read, and the time reads were outstanding, summed over fetches (each fetch's own duration, never less than the wait for it). Not counted: footer and metadata reads, late-fetch reads, a prefetch dropped before use. The profile's `query.scan_reads_in_flight_mean` is `scan_read_inflight_ns` over the query's wall time (the text report prints it as `scan reads: N in flight on average`). |
| `decode_overcommit_bytes` | A file scan's decode working sets (a Parquet row group's data, pages and batch while it is decoded) that went on without a memory reservation because the pool was full and nothing could be spilled for them; shown only when not zero. |
| `delete_files_read` | The delete files an Iceberg scan read before its first batch, each counted once: position and equality delete files and the Puffin files of deletion vectors. Absent when the scanned data files have none. |
| `runtime_filter_*`, `runtime_filters` | Rows a scan's runtime filters tested and dropped, units and splits they pruned, and per filter the form its producer chose (`range`, `small set of N`, `hash set of N`, `bloom N B`). |
| `scan_units_code_filtered`, `scan_code_rows_dropped` | Parquet row groups whose rows a join's runtime filter tested by dictionary code, before the other columns were decoded, and the rows dropped that way. Only with `krishiv.io.parquet.dictionaryCodeFilter.enabled` (off by default). |
| `hash_entries`, `hash_buckets` (load), `hash_index` | The operator's hash tables: distinct keys, buckets and the index kind (a join's probe side reports the tables its grace phase built after spilling as `grace_hash_entries` and `grace_hash_buckets`) (`swiss`: an open-addressing table of keys; `swiss+chain`: the same with duplicate build rows chained; `row-flat+chain` and `row-salted+chain`: the row-layout join index, flat or salted by size). |
| `probe_lookups`, `probe_key_compares` (avg), `max_probe_length` | Lookups, the keys compared to answer them (the probe length) and the longest probe. Collected only by `EXPLAIN ANALYZE` (`ExecConfig::detailed_metrics`), and not for the row-layout join index, because they cost a counter per lookup; other runs show `(probe lengths not collected)`. |
| `finalize_ns`, `finalize_concat_ns`, `finalize_index_ns`, `finalize_max_partition_ns` | A hash join build's `finalize`, the phase one driver runs after every driver combined: its wall time, the time its partition tasks spent setting up the rows' blocks (whole blocks sliced in place, the chunks' tails copied) and indexing them (summed over the tasks, which run in parallel), and the longest single task. |
| `steady_reserved_bytes`, `arena_bytes`, `arena_hash_bytes`, `arena_key_bytes`, `index_bytes` | A hash join build's memory once finalized, summed over the partitions finalized in memory (arenas the grace phase rebuilds from spilled partitions are not counted): what their rows keep reserved through the probe, the bytes of the finalized row arenas (each block's rows' share of its buffers, Arrow's `get_slice_memory_size`), of which the `hash` column and the key columns, and the bytes of the indexes (with match bitmaps). |
| `max_coalesce_copy_bytes` | A hash join build's transient copy: the largest set of small chunks one build-phase step copied into a block of 16,384 rows (each copy reserves those chunks again while it runs), also over a grace partition's frames as they are read back. Finalize reads the blocks in place and copies only the chunks' tails. |
| `max_finalize_copy_bytes` | The most bytes of tail copies `finalize` held reserved at once (partitions copying in parallel). |
| `broadcast_shared`, `broadcast_fallback` | A broadcast hash join on a multi-task run: 1 when the task probed the worker's shared build table, or 1 when the shared build did not fit `krishiv.exec.join.sharedBroadcastBytes` and the task built its own table instead. |
| Pipelines | Per pipeline: wall time from its first driver's start to its last driver's end, drivers, threads that ran them, and its operators from source to sink. |

Other operator-specific counters (an aggregate's `groups` and spill runs,
a join's `build_rows`, grace partitions and recursion depth) are printed
by name. A name ending in `_bytes` is a size.

### A filter fused into a hash probe

A filter directly below a hash join's probe side, and a scan's runtime filters
there, can run inside the probe (`krishiv.exec.join.fuseProbeSelect`, on by
default). The plan and the counters then read differently:

- The filter prints on the join as `probe filter: ...`, not as a `Filter` node.
  A column-only projection above it is absorbed too, so the scan can list
  columns only the predicate reads.
- A scan whose runtime filters moved to the probe reports `out` before they
  run. The probe's `in` is the rows it received and `probe_rows` the rows it
  selected. `runtime_filter_rows_tested` and `runtime_filter_rows_dropped` stay
  on the scan.

## The JSON document

**Experimental: the JSON documents may change before 1.0.**

`QueryProfile::to_json` writes one JSON object with `"format":
"krishiv.query-profile"` and `"version": 1`; its JSON Schema is
[`query-profile-v1.schema.json`](query-profile-v1.schema.json). Times are
integer nanoseconds (`*_ns`) and sizes integer bytes. The plan is a flat
list in pre-order, each node naming its inputs by position, so deep plans
stay shallow. `minor` (absent = 0) counts additive changes within version 1:
1 adds `usage` (measured sums of the operators' counters: wall and compute
time, sink rows, peak memory, spill and scan bytes) and `environment` (the
writing build; never configuration values). Both are derived, so a reader
recomputes them. `QueryProfile::from_json` rejects another format or
version, missing or mistyped members it knows, an unknown role, duplicate
ids and a plan that is not one tree, but ignores members it does not know
and keeps an unknown metric kind as text, so a document of a later minor
loads. A change that removes or retypes a member bumps the version.

`EXPLAIN VERBOSE`'s document has `"format": "krishiv.explain-verbose"`,
`"version": 1` (a second root of the same schema file, `$defs/explainVerbose`) and the members `parsed`, `analyzed`, `steps` (each with
`batch`, `round`, `rule`, `plan` and `diff`), `optimized` and `physical`.

## Metrics are data

Metrics belong to the query that produced them: each driver counts in
plain fields and merges into the query once when it ends, and nothing is
registered globally. `QueryMetrics::merge` and `QueryProfile::merge`
combine the metrics of one plan run by several workers (sums add, maxima
take the larger value, descriptions are kept once each), in any order.

## Cost

The always-on counters (rows, batches, times, per-driver maxima, pipeline
times and threads, hash-table sizes, runtime-filter counters) are updated
per batch or per driver, not per row. The per-lookup probe counters are
compiled out of the plain hash-table loops and run only under `EXPLAIN
ANALYZE`.
