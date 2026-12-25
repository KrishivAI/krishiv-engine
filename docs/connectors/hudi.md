---
description: "Read Apache Hudi tables, copy-on-write and merge-on-read, by path: snapshot, read-optimized, time travel and incremental reads."
---

# Apache Hudi

**Source (read): yes. Sink (write): no.** Batch only. The feature `hudi` is off by default and is in no released wheel, binary, image or
crates.io build yet: build Krishiv from its repository with `--features hudi`.

Krishiv reads copy-on-write and merge-on-read tables of Hudi table versions 6, 8 and 9 (written by Hudi 0.14 and later). The rows are checked
against Spark 4.1 with Hudi 1.2.1.

<!-- no-run: needs the reader's own Hudi table -->
```python
df = spark.read.format("hudi").load("s3://bucket/trips")
spark.sql("SELECT * FROM hudi.`s3://bucket/trips`")
```

Hudi's own columns (`_hoodie_commit_time`, `_hoodie_record_key` and three more) are part of the result, as in Spark.

## Options

| Option | Meaning |
|---|---|
| `hoodie.datasource.query.type` | `snapshot` (the default), `read_optimized` (the base files only, without the changes in log files) or `incremental` |
| `as.of.instant` | Read the table as it was at an instant: `20261201093000000`, `2026-12-01 09:30:00.000` or `2026-12-01` |
| `hoodie.datasource.read.begin.instanttime` | For `incremental`, required: rows written after this instant. `000` reads from the start |
| `hoodie.datasource.read.end.instanttime` | For `incremental`: the last instant to read |

`hoodie.metadata.*`, `hoodie.file.index.*` and `hoodie.enable.data.skipping` are accepted and change nothing. Any other `hoodie.` option is
refused, so that an option that would change the result is never ignored. An option of the session (`SET hoodie...`) is not read.

A query reads every table at one instant, also when it names the table twice.

As in Spark, a read of the past fails when its answer could still change or is gone: time travel to a write that has not finished or
past it, time travel to an instant whose files were cleaned, and on table version 6 an incremental read past an unfinished write.

## How merge-on-read tables are read

Krishiv merges log records with the base files itself, in an operator that spills to disk like a sort. It follows Hudi's rules for commit
time and event time ordering, deletes and record positions. Tables with a custom record merger or payload class, partial updates and
log blocks it has no rule for are merged by the Hudi library instead, one file slice at a time in memory, at most 1 GiB per slice; a slice
that needs more fails the query.

As in Spark, a `NULL` ordering value counts as 0 in an `INT` column and fails the query in a `BIGINT`, `DOUBLE` or `STRING` column.

A filter on a partition column skips partitions. Other filters run after the merge.

## Not supported

- Writes, and catalog tables (`CREATE TABLE ... USING hudi`): read by path.
- Streaming reads and change data capture (`hoodie.datasource.query.incremental.format=cdc`).
- `TIMESTAMP AS OF` and `VERSION AS OF`: use `as.of.instant`.
- Table version 5 and older (before Hudi 0.14), metadata-only bootstrap tables, columns renamed or dropped with Hudi's
  schema-on-read, base files that are not Parquet, and tables that leave their partition columns out of the files.
- Hudi's metadata table is not used to skip files by column statistics.
- Distributed execution: a query over a Hudi table runs on one node.

These fail with `KRISHIV_UNSUPPORTED_FEATURE` or `UNSUPPORTED_FEATURE.TABLE_OPERATION` and name what is missing.
