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

All runs are cold (each data file is dropped from the page cache before every timed run), on one laptop: Intel Core
i7-9750H, 6 cores and 12 threads, 64 GB RAM, NVMe SSD, Linux, powersave CPU governor. The query sets were run in groups
of up to 20 queries; when a group was run again after a harness failure, the later file is the one the page uses.

Results are derived from TPC-H and TPC-DS. They are not TPC-H or TPC-DS results: they are unaudited and not comparable with
published TPC results. TPC-H and TPC-DS are trademarks of the Transaction Processing Performance Council.

Apache, Apache Spark, Spark, Apache DataFusion, DataFusion and Apache DataFusion Comet are trademarks of the Apache
Software Foundation. DuckDB is a trademark of the DuckDB Foundation. Krishiv is not affiliated with or endorsed by them.
