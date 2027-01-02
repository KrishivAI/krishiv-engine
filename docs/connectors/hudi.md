---
description: "Read and write Apache Hudi tables, copy-on-write and merge-on-read: snapshot, time travel and incremental reads, upserts, SQL DML and catalog tables."
---

# Apache Hudi

**Source (read): yes. Sink (write): yes.** Batch only. The feature `hudi` is off by default and is in no released wheel, binary, image or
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

On table version 8 and later, an incremental read is refused when a commit completed in its window that Hudi has archived since. Spark returns
the rows of such commits; Krishiv does not read them. On version 6 both leave those rows out.

As in Spark, an incremental read merges only what was written in its window. An update with a lower ordering value than an older row is
returned, although a snapshot does not show it.

On table version 6, Spark with Hudi 1.2.1 takes the time a commit finished from the modification time of its file. If such a table was copied without
its file times while a compaction was unfinished, time travel in Spark can leave out writes from before that compaction. Krishiv shows them.

## How merge-on-read tables are read

Krishiv merges log records with the base files itself, in an operator that spills to disk like a sort. It follows Hudi's rules for commit
time and event time ordering, deletes and record positions. Tables with a custom record merger or payload class, partial updates and
log blocks it has no rule for are merged by the Hudi library instead, one file slice at a time in memory. The query reserves eight times the
size of the slice's log files for it, at least 64 MiB and at most 1 GiB; a slice that needs more fails the query.

As in Spark, a `NULL` ordering value counts as 0 in an `INT` column and fails the query in a `BIGINT`, `DOUBLE` or `STRING` column.

A filter on a partition column skips partitions. Other filters run after the merge.

As in Spark, an empty string in a partition column reads as NULL: Hudi stores both in the same partition. A column that also orders the versions of a row
keeps its empty strings.

## Writes

<!-- no-run: needs the feature `hudi` -->
```python
(df.write.format("hudi")
   .option("hoodie.table.name", "trips")
   .option("hoodie.datasource.write.recordkey.field", "id")
   .option("hoodie.table.ordering.fields", "ts")
   .mode("append").save("s3://bucket/trips"))
```

An append to a table with record keys is an upsert; `hoodie.datasource.write.operation` chooses another operation. `UPDATE`, `DELETE`
and `MERGE INTO` work on a path and on a catalog table. Each write is one commit.

<!-- no-run: needs the feature `hudi` -->
```sql
CREATE TABLE trips (id INT, fare DOUBLE, ts BIGINT, day STRING) USING hudi
PARTITIONED BY (day) TBLPROPERTIES (type = 'mor', primaryKey = 'id', orderingFields = 'ts');
INSERT INTO trips VALUES (1, 9.5, 10, '2026-12-01');
```

`CREATE TABLE ... USING hudi LOCATION` over an existing table takes the table's columns. `CREATE TABLE LIKE` of a Hudi table is refused.

A write fails with `KRISHIV_CONCURRENT_COMMIT` and changes nothing when another writer has changed the table's columns since the statement was planned.

A write to a merge-on-read table compacts it after five delta commits (`hoodie.compact.inline`, `hoodie.compact.inline.max.delta.commits`).
To compact at any time: `CALL run_compaction(op => 'run', table => 'trips')`, or with `path => '...'`. Compaction plans that wait for a later
call (`op => 'schedule'`) are refused.

As in Hudi, an `UPDATE` cannot assign a record key or partition column. The save mode `ignore` leaves an existing table alone without an
error, where Spark with Hudi 1.2.1 fails.

`UPDATE`, `DELETE` and `MERGE INTO` take a catalog table or a path (`` UPDATE hudi.`s3://bucket/trips` SET fare = 0 ``).

`UPDATE`, `DELETE` and `MERGE INTO` also work on a table without a record key: a row keeps the key Hudi made for it.

When several source rows of a `MERGE INTO` match one row, the one with the highest ordering value is written, or the last one if the table has no
ordering column. As in Hudi there is no error.

On a merge-on-read table a `MERGE INTO` can use the stored values in an update (`SET price = t.price + s.price`). Spark with Hudi 1.2.1 fails
for that.

Spark with Hudi 1.2.1 loses changes in some statements without an error. Krishiv refuses these and changes nothing:

- `MERGE INTO` with a `DELETE` clause: Spark can keep or update the matched rows. It works on a copy-on-write table with an
  ordering column when the clause is the only `MATCHED` one and has no condition. Otherwise use `DELETE`. A `MERGE INTO` that deletes must also have an `ON` condition made only of `target.key = source.column` equalities of record key columns: Spark deletes by key and ignores the rest of the condition.
- `MERGE INTO` that changes the record key or the partition of a row: Spark keeps the old row.
- `MERGE INTO` with `NOT MATCHED BY SOURCE`.
- `DELETE`, `UPDATE` and `MERGE INTO` that change only some of the rows with the same record key (the operation `insert` can make such rows):
  Spark changes or deletes the wrong one. A statement that changes all of them, such as `DELETE ... WHERE id = 1`, works.
- `MERGE INTO` with only an `INSERT` clause, on a table with an ordering column, for a record key that the table already has in a row the `ON`
  condition left out: Spark drops the new row. Without an ordering column both rows are kept, as in Spark.

A `MERGE INTO` that also updates and inserts a row whose record key the table has replaces the stored row, as in Spark.

Limits of writes:

- `overwrite` replaces the rows in one commit. It keeps the table's keys, partitioning and columns, where Spark deletes the folder.
- An append does not add columns to the table.
- A table with a `DECIMAL` column of fewer than 19 digits can be read but not written, also when the decimal is inside an array, map or struct.
  Spark could not write to the files. Use a precision of 19 or more for a new table.
- `UPDATE` and `MERGE INTO` do not run on a table with columns or struct fields whose names differ only in case, such as `a` and `A`.
  Reading, adding rows and `DELETE` work with `spark.sql.caseSensitive=true`.
- The rows of one write must fit in the query's memory. The base files an upsert or delete rewrites are read by the Hudi library and are not
  counted in it.
- Writers of Krishiv take turns through a lock of Krishiv's own. Other engines do not honour it: do not let them write the table at the same time.
  It is a lease of 60 seconds. A writer that stalls for longer is taken over, and its save then fails with `KRISHIV_CONCURRENT_COMMIT` and
  commits nothing. If its commit was already decided, the next writer finishes that commit first. A request that was under way
  when the writer stalled can leave a file that no commit names.
- A cancelled save stops and commits nothing, unless its commit was already decided: then the rows are in the table although the save reports
  the cancel. Cached relations of the table are dropped when such a commit ends. A cancelled `CREATE TABLE ... AS SELECT` can leave an empty table.
- When the store stops answering in the middle of a commit, the error can say that it is not known whether the write was committed.
  Look at the table before you write again.
- An `UPDATE` that gives a row a lower ordering value keeps the stored row, as Hudi's event time ordering does.
- Old file versions are not cleaned, so storage grows until another engine cleans the table.
- `krishiv.write.idempotencyKey` is refused.

## Columns that changed their type

When a later write changed a column's type, older files are read with the new type, as Spark with Hudi 1.2.1 reads them: `INT`, `BIGINT`,
`FLOAT` and `DOUBLE` as `STRING`; whole numbers as `BIGINT`, `FLOAT` or `DOUBLE`; and `FLOAT` as the `DOUBLE` with the same digits
(`0.1` stays `0.1`). A change inside a struct, array or map from a number to text fails with
`FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`; Spark fails to read it too.

## Reads that differ from Spark

- An incremental read of a table with URL encoded partition paths: Krishiv shows the partition value that was written (`x/y`), Spark with
  Hudi 1.2.1 the text of the path (`x%2Fy`).
- A log file with HFile blocks, which only a table written with that log format has: Krishiv reads its rows, where Spark with Hudi 1.2.1 fails
  with a `ClassCastException`.

## Not supported

- Clustering, change data capture tables, streaming writes, custom key generators, `ALTER TABLE`, bucketed tables, and
  `INSERT OVERWRITE` with only some of the partition columns given, or of a named partition with no rows.
- Streaming reads and change data capture (`hoodie.datasource.query.incremental.format=cdc`).
- `TIMESTAMP AS OF` and `VERSION AS OF`: use `as.of.instant`.
- Table version 5 and older (before Hudi 0.14), metadata-only bootstrap tables, columns renamed or dropped with Hudi's
  schema-on-read, base files that are not Parquet, and tables that leave their partition columns out of the files.
- Hudi's metadata table is not used to skip files by column statistics.
- Distributed execution: a query over a Hudi table runs on one node.

These fail with `KRISHIV_UNSUPPORTED_FEATURE` or `UNSUPPORTED_FEATURE.TABLE_OPERATION` and name what is missing.
