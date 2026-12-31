---
description: "Every file format Krishiv reads and writes, what is source and sink, the options of each, save modes, partitioned writes and compression."
---

# Reading and writing files

Krishiv reads and writes files on local disk, S3, GCS and Azure; HTTP and Hugging Face are read-only ([object stores](../connectors/object-stores.md)).
This section lists each file format with what it can do and every option it accepts. For table formats (Delta, Iceberg) and
systems (Kafka, catalogs) see [Connectors](../connectors/index.md).

## Formats

**Source** means `spark.read` and SQL ``SELECT ... FROM format.`path` `` read it; **sink** means `df.write` and `INSERT` write it.
All six formats are batch only and are in every wheel, binary and Docker image. The list is the engine's registry: the
build checks that each registered format has a page here (`cargo xtask docs-io --check`).

| Format | Source | Sink | Splittable | Default codec | Page |
|---|---|---|---|---|---|
| Parquet | yes | yes | yes (row groups) | `snappy` | [Parquet](parquet.md) |
| CSV | yes | yes | yes, when uncompressed and not `multiLine` | none | [CSV](csv.md) |
| JSON Lines | yes | yes | yes, when uncompressed and not `multiLine` | none | [JSON](json.md) |
| Avro | yes | yes | yes (blocks) | `snappy` | [Avro](avro.md) |
| Text | yes | yes | yes, when uncompressed and not `wholetext` | none | [Text](text.md) |
| Binary files | yes | no | no | none | [Binary files](binaryFile.md) |
| ORC | yes | no | yes (stripes) | — | [ORC](orc.md) |
| MCAP (preview) | yes | no | yes (chunks), when the summary has statistics, lists every channel and schema, and has usable chunk and message indexes (conditions under [MCAP filters and splits](mcap.md#filters-and-splits)) | none (read only) | [MCAP](mcap.md) |
| XML | yes | yes | no | none | [XML](xml.md) |
| Excel (Krishiv extension) | yes | no | no (a workbook is read whole) | n/a | [Excel](excel.md) |
| Vortex (only in a build with the `vortex` feature) | yes | yes | yes (row blocks) | none | [Vortex](vortex.md) |
| LibSVM | yes | yes | yes, when uncompressed | none | [LibSVM](libsvm.md) |

**Not available.** Spark's `image` source is recognised by name and refused with
`KRISHIV_UNSUPPORTED_FEATURE`; an ORC write is refused the same way; any other name is `DATA_SOURCE_NOT_FOUND`. There is no Arrow IPC (Feather)
reader in 0.3 (Arrow IPC and your own formats can be read through a [Python data source](../connectors/python-data-sources.md)).
JDBC is in the CLI and the Docker image, for PostgreSQL only: see [JDBC](../connectors/jdbc.md).

## Options

Pass options with `spark.read.option(key, value)` / `df.write.option(key, value)`, or `format("csv").options(...)`; keys match without
regard to case. The tables on each format page are generated from the engine's own option declarations (name, type, default, the
session setting an unset option falls back to), so they cannot drift from the code. Options every file source accepts:

| Option | Meaning |
|---|---|
| `pathGlobFilter` | read only files whose names match the glob |
| `recursiveFileLookup` | read files in all subdirectories; partition discovery is then off |
| `modifiedBefore`, `modifiedAfter` | read only files modified before or after the timestamp |
| `ignoreCorruptFiles`, `ignoreMissingFiles` | skip a file that cannot be decoded or has vanished (`spark.sql.files.ignoreCorruptFiles`, `ignoreMissingFiles`) |
| `ignoreInvalidPartitionPaths` | skip a directory whose partition value does not parse |
| `basePath` | the root of partition discovery when you read a subdirectory |
| `maxRecordsPerFile` | write: start a new file after this many rows |
| `partitionOverwriteMode` | write: `static` (default) or `dynamic` |
| `timeZone` | the time zone for timestamps without an offset |
| `krishiv.write.idempotencyKey` | write: a retried write with the same key writes nothing (see [Delta](../connectors/delta.md#make-a-retried-write-safe)) |

## Bad records

`onBadRecord` says what a CSV, JSON, XML or Avro read does with a record it cannot use. It replaces `mode` for the read: setting both is
an error, and without it `mode` decides as in Spark. It is a Krishiv option; Spark has no equivalent.

| Value | What happens |
|---|---|
| `fail` | the query stops with the record's error |
| `skip` | the record is left out and counted |
| `dead_letter` | the record is left out, counted, and stored with the reason in the table `<target>__bad` |

A bad record is one the decoder refuses, or a row that a filter, projection or generator between the read and the first aggregate, join or
sort fails on (a cast, for example). The same expression after that point still fails the query.

`dead_letter` needs a query that writes a catalog table: `INSERT`, `CREATE TABLE ... AS SELECT`, `saveAsTable`, `insertInto` or `writeTo` into a
file table. A query that only reads, a write to a path and a write into a Delta or Iceberg table are refused before they start.

<!-- no-run: needs a directory of CSV files -->
```python
orders = spark.read.schema("id INT, amount DOUBLE").option("onBadRecord", "dead_letter").csv("in/orders/")
orders.write.mode("append").saveAsTable("orders")
spark.table("orders__bad").select("_source", "_record", "_error_message").show()
```

The table has the same columns for every input:

| Column | Type | Content |
|---|---|---|
| `_source`, `_split`, `_offset` | `STRING` | where the record came from, as far as it is known |
| `_record` | `BINARY` | the raw record, or for an expression error the row as JSON |
| `_operator` | `STRING` | the operator that failed; `NULL` for the decoder |
| `_error_class`, `_error_message` | `STRING` | the error |
| `_epoch` | `BIGINT` | the streaming epoch; `NULL` for a batch write |

- The table is created by the first write that has a bad record, as the user who runs the write; that user needs the right to create and
  write it. If it cannot be written, the statement fails and the target is unchanged.
- Bad records are stored before the target commits, so none is lost. If the target's commit then fails, or you run the statement again,
  the table can hold a record twice.
- **It holds raw input, including columns your query dropped.** Protect it as you protect the source.
- One write keeps at most 256 MiB of bad records and fails above that.
- An Avro block that breaks off in the middle is one record in the table: the rest of the block.
- A row with a nested column that fails in an expression cannot be stored and fails the query.

## Save modes and directory layout

| Mode | When the path already exists |
|---|---|
| `error`, `errorifexists` (the default) | the write fails with `PATH_ALREADY_EXISTS` |
| `ignore` | nothing is written and no error is raised |
| `append` | new files are added to an existing directory; an existing file at the path fails with `PATH_ALREADY_EXISTS` |
| `overwrite` | everything under the path is replaced (with `partitionOverwriteMode=dynamic`, only the partitions the write produces); a write that fails before its commit keeps the old data where the commit log is active |

A write creates a directory: `part-*` data files, a `_SUCCESS` marker (created best-effort: once a commit is logged, a failure to create it does not fail the write, so do not wait on it as the only completion signal) and a `_krishiv_log/` directory that records each commit
(`krishiv.sql.files.commitProtocol`, default `AUTO`, which falls back to an unlogged write, with no `_krishiv_log/` and no logged overwrite protection, on a store without put-if-absent; `NONE` writes without the log (a directory that already has `_krishiv_log/` keeps being written through it whatever the setting), and then a failed overwrite can leave old files
already deleted). See [known differences](../concepts/known-differences.md#writers-leave-a-_krishiv_log-directory).

## Partitioned writes and reads

`df.write.partitionBy("region", "day")` writes Hive-style directories (`region=east/day=2026-11-01/part-...`). A read of the parent
directory discovers the partition columns from the paths and infers their types;
a user schema sets them. Filters on partition columns skip whole directories.

<!-- no-run: continues the DataFrame of the CSV page (df is not defined here) -->
```python
df.write.mode("overwrite").partitionBy("region").parquet("out/")
spark.read.parquet("out/").filter("region = 'east'").count()
```

## Output of a Spark streaming sink

A Spark Structured Streaming file sink records the files it committed in a `_spark_metadata` directory inside its output. A batch read of that directory reads the files the log lists and no others, as Spark does, so what a failed or repeated micro-batch left behind is not read. This applies when the read names that one directory, not a glob or several paths.

A missing batch of the log, or a listed file that is gone, fails the read. To read every data file in the directory instead, set `spark.sql.streaming.fileStreamSink.ignoreMetadata` to `true`.

Krishiv differs from Spark in three places: a file listed twice is read once; in partitioned output, an entry that points outside the directory is skipped; and a plain file named `_spark_metadata` is ignored.

## Compression

| Format | Codecs (`compression`) | Default |
|---|---|---|
| Parquet | `none`, `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4`, `lz4_raw` (`lzo` is refused with `KRISHIV_UNSUPPORTED_FEATURE`) | `snappy` |
| CSV, JSON, Text | `none`, `uncompressed`, `bzip2`, `deflate`, `gzip`, `lz4`, `snappy` | none |
| Avro | `uncompressed`, `snappy`, `deflate`, `bzip2`, `zstandard` (`xz` is refused on write with `KRISHIV_UNSUPPORTED_FEATURE`) | `snappy` |

A codec the build cannot write is refused with Spark's `CODEC_NOT_AVAILABLE`. For CSV, JSON and Text, reading detects the codec from the file name suffix; Avro reads it from the `avro.codec` header and Parquet from the file metadata.
