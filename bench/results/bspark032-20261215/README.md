# Benchmark results: Krishiv Engine 0.3.2 run of 2026-12-15 to 2026-12-18

These are the result files behind the numbers on <https://krishiv.ai/benchmarks>. Each number on that page links to the file
it comes from. The files are written by the harness in `bench/` and are unchanged, except that the host name and local file
paths have been removed.

- `*_reproduce_<suite>_sf<N>.json`: Krishiv Engine 0.3.2, DuckDB 2.0.1, Polars 2.2.0 and Apache DataFusion 55.0.0, run one
  after the other by `krishiv-bench reproduce` (one engine alive at a time). DuckDB's result is the reference: the other
  engines' results are checked against it with a row count and an order-independent checksum.
- `*_spark-connect_<suite>_sf<N>.json`: Apache Spark 4.3.0, Apache Spark 4.2.1, and Spark 4.2.1 with Apache DataFusion
  Comet 1.2.0, each in its own container (`engine.config.container`), run by `krishiv-bench run --engine spark-connect`.
- `spark43-compose.yml`, `spark421-compose.yml`: the containers the Spark runs used.

The executor's container id has also been removed from one Spark error message (q97 of
`20261218T053925Z_spark-connect_tpcds_sf100.json`); the error itself is kept.

## The `git.dirty` flag

39 of the 44 files record `git.dirty: true` with one dirty file. The harness checkout (commit `da23c1ab0`) had one extra
file from 2026-12-15 20:23 UTC on: `.krishiv-keep`, an empty untracked file that marks the folder for the machine's disk
cleanup script. It is not read by the harness, the queries or the build. The tracked files are unchanged, so every run
used commit `da23c1ab0` as committed.

## Comet JAR for `spark421-compose.yml`

The Comet service mounts `BS_JARS` (default `${HOME}/krishiv-data/bspark032/jars`) at `/jars` and loads
`/jars/comet-spark-spark4.2_2.13-1.2.0.jar`. Put that file in `BS_JARS` before `docker compose up`. It is Apache
DataFusion Comet 1.2.0 for Spark 4.2 and Scala 2.13 from Maven Central:

- URL: <https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark4.2_2.13/1.2.0/comet-spark-spark4.2_2.13-1.2.0.jar>
- SHA-256: `ea5d1caba4db6b16e86c31aa0694ea1330a8faaec58d44856df425adf5f7fe86`
- SHA-1 (as published next to it on Maven Central): `2a393cd5adf75a0a6f3ec863bfd875e551aea9d5`

## Answers that differ between two engines that both match DuckDB

Each engine's `status` comes from the check against DuckDB (row count and order-independent checksum). `vs_krishiv`
compares an engine's rows with Krishiv Engine's rows value by value, in order, so it also reports differences that the
checksum check accepts. In these TPC-DS SF100 queries both engines have status `ok` and `vs_krishiv` reports a
difference:

| File | Query | Engine | Difference |
| --- | --- | --- | --- |
| `20261217T060401Z` | q07, q18 | DataFusion | order of rows inside a tie group of the `ORDER BY` key, before `LIMIT` |
| `20261217T060401Z` | q09, q13 | DataFusion | a decimal average differs in its last (sixth) decimal place |
| `20261217T100725Z` | q26, q27 | DataFusion | order inside a tie group |
| `20261217T100725Z` | q28 | DataFusion | value difference in the first row of decimal averages (message cut by the harness) |
| `20261217T141005Z` | q47, q57 | DataFusion | value difference in the first row, which holds a six-place decimal average (message cut) |
| `20261217T141005Z` | q58 | Polars | order inside a tie group |
| `20261217T141005Z` | q59 | DataFusion | order inside a tie group (rows 0 to 48, key with `NULL`) |
| `20261217T162611Z` | q61, q66 | DataFusion, Polars | order inside a tie group |
| `20261218T033724Z` | q85 | DataFusion | a decimal average differs in its last (sixth) decimal place |
| `20261218T033724Z` | q89 | DataFusion | value difference in a six-place decimal average column (message cut) |

TPC-H SF100 and SF1000 have none. The page's TPC-DS SF100 "time ÷ Krishiv Engine's time" geomean counts every query
where both engines have status `ok`, so it includes these queries. Without them:

| Engine | Geomean, all `ok` queries | Geomean without the queries above |
| --- | --- | --- |
| DataFusion | 1.8444 (91 queries) | 1.7987 (77 queries) |
| Polars | 0.7200 (92 queries) | 0.7181 (89 queries) |

DuckDB's ratio is unaffected.

All runs are cold (each data file is dropped from the page cache before every timed run), on one laptop: Intel Core
i7-9750H, 6 cores and 12 threads, 64 GB RAM, NVMe SSD, Linux, powersave CPU governor. The query sets were run in groups
of up to 20 queries; when a group was run again after a harness failure, the later file is the one the page uses.

Results are derived from TPC-H and TPC-DS. They are not TPC-H or TPC-DS results: they are unaudited and not comparable with
published TPC results. TPC-H and TPC-DS are trademarks of the Transaction Processing Performance Council.

Apache, Apache Spark, Spark, Apache DataFusion, DataFusion and Apache DataFusion Comet are trademarks of the Apache
Software Foundation. DuckDB is a trademark of the DuckDB Foundation. Krishiv is not affiliated with or endorsed by them.
