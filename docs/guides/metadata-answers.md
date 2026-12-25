---
description: "Which COUNT, MIN and MAX queries Krishiv answers from table metadata without reading a data file, how to see it, and how to turn it off."
---

# Counts and bounds from table metadata

`SELECT count(*) FROM trips` does not need the rows of `trips`: the Delta log, the Iceberg manifests and the Parquet file
footers already hold row counts, and often the smallest and largest value of each column. When that metadata proves
the answer, Krishiv 0.4 and later returns it without reading a data file. When it does not, the query scans as before. The rows are the same
either way.

This applies to `count`, `min` and `max` over one table without `GROUP BY`.

## See whether a query was answered this way

The plan shows `MetadataAnswer` in place of the aggregate and the scan:

<!-- no-run: needs a Delta table at /data/trips -->
```sql
EXPLAIN SELECT count(*) FROM delta.`/data/trips`;
```

```text
== Physical Plan ==
Project [4L AS count(1)#2]
+- MetadataAnswer delta files, 2 files, no data file read
```

## Choose what is answered

`krishiv.optimizer.metadataAnswers` can be set per session:

| Value | Meaning |
|---|---|
| `spark` (default) | Answer what Spark answers with the same table format |
| `all` | Also answer the other shapes the metadata proves |
| `off` | Always scan |

```sql
SET krishiv.optimizer.metadataAnswers = all;
```

The values differ in one thing you can notice: an answer does not open the data files, so it does not report one that is
missing or damaged. Under `spark` that happens only where Spark does not report it either. Under `all` a query
can return its answer where Spark would fail. Use `off` when a count should also prove that the files are readable.

With any value but `off`, a Parquet file that is replaced in place after the query was planned is noticed by a scan but not by an
answer.

## Which queries are answered

In these tables, "yes" means with `spark` and with `all`, "`all`" means only with that value, and "scan" means never.

Without a `WHERE` clause:

| Query | Parquet | Delta | Iceberg, no delete files |
|---|---|---|---|
| `count(*)`, `count(1)` | yes | yes | yes |
| `count` of a data column | `all` | `all` | yes |
| `min`, `max` of a data column: integers, date | `all` | `all` | yes |
| ... boolean, decimal, timestamp, timestamp_ntz | `all` | scan | yes |
| ... float, double, string, binary | scan | scan | scan |
| `count` of a partition column | yes | `all` | yes |
| `min`, `max` of a partition column: integers, date | yes | yes | yes |
| ... boolean, decimal, timestamp, timestamp_ntz | yes | `all` | yes |
| ... string, binary | yes | `all` | `all` |
| ... float, double | scan | scan | scan |

With a `WHERE` clause that reads only partition columns:

| Query | Parquet | Delta | Iceberg, no delete files |
|---|---|---|---|
| `count(*)`, and the partition column rows above | as above | `all` | as above |
| `count`, `min`, `max` of a data column | scan | scan | as above |

A `WHERE` clause that reads a data column always scans.

Some tables scan although the table above says otherwise, because their metadata does not prove the answer:

- **Delta:** data columns of a table with deletion vectors, and any column whose files lack the statistic. `count(*)` and partition
  columns are still answered with deletion vectors.
- **Delta, with `spark`:** an aggregate inside an expression, such as `count(*) + 1`, and an aggregate on a renamed column. Spark scans for these too.
- **Iceberg:** a snapshot with any delete file, and columns whose metrics the writer did not record, for example with
  `write.metadata.metrics.default` set to `none`.
- **Parquet:** decimals of more than 18 digits, and files without footer statistics.
- **Dates and timestamps** in data columns from before Spark's calendar change (dates before 1582-10-15, timestamps before 1900-01-01).
- **Nested columns**, and tables read under a row filter or column mask.

Statements that write, such as `INSERT INTO ... SELECT count(*) ...`, always scan their source.

## Compared with Spark

With `spark`, nothing is answered that Spark scans. This was checked against real Spark runs: Parquet on Spark 4.2.0 and 4.3.0,
Delta on Spark 4.2.0 with delta-spark 4.4.1, and Iceberg on Spark 4.1.0 with iceberg-spark-runtime 1.12.0. The reverse is not true: Spark
answers some shapes that Krishiv scans, mainly bounds of float and double columns.

delta-spark also answers `min` and `max` of integer and date data columns. Krishiv does so only with `all`, because
it has to read the statistics of every file when it opens the table. On a table of 100,000 files with
statistics on 32 columns that added about 0.4 seconds of CPU time to the first query on our test server. Later queries of the session
usually reuse what was read, until the table changes.

Spark's own key `spark.sql.parquet.aggregatePushdown` has no effect in Krishiv.
