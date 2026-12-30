---
description: "Read and write Parquet files: compression, partitioned writes, pruning and the options Krishiv accepts."
---

# Parquet

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image reads and writes Parquet.

Files are written as `part-*` files in a directory (see [save modes and layout](index.md#save-modes-and-directory-layout)). The default codec is `snappy`; `compression` (or `parquet.compression`, or the session setting `spark.sql.parquet.compression.codec`) accepts `none`, `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4` and `lz4_raw` (`lzo` is refused with `KRISHIV_UNSUPPORTED_FEATURE`), and names the file as Spark does (`part-00000-....snappy.parquet`). A codec this build cannot write is refused with Spark's `CODEC_NOT_AVAILABLE`. Files whose columns are compressed with LZO can be read. Reads use the row-group statistics, page index, Bloom filters and dictionaries to skip data a filter cannot match.

Timestamps are written as `INT64` microseconds by default. Spark's default is `INT96`; set `outputTimestampType` to `INT96` to write the same type as Spark. `INT96` columns carry no minimum or maximum, so a filter on them cannot skip data.

<!-- no-run: needs the reader's own events directory -->
```python
df = spark.read.parquet("events/")
df.filter("day = '2026-11-01'").write.mode("overwrite").option("compression", "zstd").partitionBy("region").parquet("out/")
```

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `bloomFilter` | boolean | `true` | `krishiv.io.parquet.bloomFilter.enabled` | Read: skip the row groups whose stored Bloom filter shows that a pushed equality or IN literal is absent. |
| `compression` | string | unset | — | Write codec: none, uncompressed, snappy, gzip, lz4, lz4_raw, zstd, brotli (before parquet.compression). |
| `datetimeRebaseMode` | `EXCEPTION`, `CORRECTED`, `LEGACY` | `CORRECTED` | `spark.sql.parquet.datetimeRebaseModeInRead` | Calendar of DATE and TIMESTAMP values (only CORRECTED rebases nothing). |
| `datetimeRebaseModeInWrite` | `EXCEPTION`, `CORRECTED`, `LEGACY` | `CORRECTED` | `spark.sql.parquet.datetimeRebaseModeInWrite` | Write: calendar of DATE and TIMESTAMP values (only CORRECTED writes ancient values). |
| `dictionaryCodeFilter` | boolean | `false` | `krishiv.io.parquet.dictionaryCodeFilter.enabled` | Read: run a join's runtime filter once per dictionary entry of a column chunk that is all dictionary encoded, and decode the other columns only for the rows whose code passes. |
| `dictionaryFilter` | boolean | `true` | `krishiv.io.parquet.dictionaryFilter.enabled` | Read: skip the row groups whose column chunk is all dictionary encoded and whose dictionary holds no literal of a pushed equality or IN. |
| `int96RebaseMode` | `EXCEPTION`, `CORRECTED`, `LEGACY` | `CORRECTED` | `spark.sql.parquet.int96RebaseModeInRead` | Calendar of INT96 timestamps (only CORRECTED rebases nothing). |
| `int96RebaseModeInWrite` | `EXCEPTION`, `CORRECTED`, `LEGACY` | `CORRECTED` | `spark.sql.parquet.int96RebaseModeInWrite` | Write: calendar of TIMESTAMP values stored as INT96 (only CORRECTED writes ancient values). |
| `krishiv.io.parquet.variant.shredding.fieldStatistics` | boolean | `false` | `krishiv.io.parquet.variant.shredding.fieldStatistics` | Write: infer VARIANT shredding schemas as Spark 4.3 does (off: as Spark 4.1 and 4.2). The default follows the Spark profile. |
| `krishiv.io.parquet.variant.shredding.icebergBufferRows` | integer 0 to 2147483647 | `0` | — | Write: set by the Iceberg writer. Above 0, VARIANT columns are shredded as Iceberg infers from this many first rows (top-level columns only). |
| `lateMaterialization` | `auto`, `on`, `off` | `auto` | `krishiv.io.lateMaterialization` | Read: evaluate the pushed filter before decoding the other columns (`auto` decides per row group). |
| `nanosTypesKnown` | boolean | `true` | — | Read: whether the session's Spark release has the nanosecond timestamp types (4.3 on). Off (set by the engine for an earlier profile): the types are never inferred and a footer Spark schema naming one is not used, as that release reads such a file. |
| `outputTimestampType` | `INT96`, `TIMESTAMP_MICROS`, `TIMESTAMP_MILLIS` | `TIMESTAMP_MICROS` | `spark.sql.parquet.outputTimestampType` | Write: physical type of timestamps. Spark's own default is INT96, whose columns have no minimum and maximum to skip data by. |
| `pageIndex` | boolean | `true` | `krishiv.io.parquet.pageIndex.enabled` | Read: skip the pages of a column chunk that the pushed filter and the file's page index rule out. |
| `parquet.block.size` | integer ≥ 1 | `134217728` | — | Write: encoded bytes of a row group. |
| `parquet.compression` | string | `snappy` | `spark.sql.parquet.compression.codec` | Write codec when `compression` is not set. |
| `parquet.enable.dictionary` | boolean | `true` | — | Write: dictionary-encode columns. |
| `parquet.page.size` | integer ≥ 1 | `1048576` | — | Write: encoded bytes of a data page. |
| `parquet.writer.version` | `v1`, `v2`, `PARQUET_1_0`, `PARQUET_2_0` | `v1` | — | Write: data page version (v1 or v2). |
| `spark.sql.legacy.parquet.nanosAsLong` | boolean | `false` | `spark.sql.legacy.parquet.nanosAsLong` | Read: INT64 TIMESTAMP(NANOS) columns as bigints of their nanoseconds, unless the file's Spark schema gives them a nanosecond timestamp type. |
| `spark.sql.parquet.binaryAsString` | boolean | `false` | `spark.sql.parquet.binaryAsString` | Read BINARY columns without a STRING annotation as strings. |
| `spark.sql.parquet.ignoreVariantAnnotation` | boolean | `false` | `spark.sql.parquet.ignoreVariantAnnotation` | Read (session only): read a group annotated `VARIANT` as the struct the read schema asks for there (off: such a read fails, as in Spark 4.1 and later). |
| `spark.sql.parquet.int96AsTimestamp` | boolean | `true` | `spark.sql.parquet.int96AsTimestamp` | Read INT96 columns as timestamps. |
| `spark.sql.parquet.variant.annotateLogicalType.enabled` | boolean | `true` | `krishiv.io.parquet.variant.annotateLogicalType` | Write: annotate VARIANT groups with the Parquet `VARIANT(1)` logical type. The default follows the Spark profile, not the reader: off under the 4.0 profile, on from 4.1. Spark 4.0 fails on an annotated file, so turn it off when a later profile writes for Spark 4.0 readers. |
| `spark.sql.session.timeZone` | string | `UTC` | `spark.sql.session.timeZone` | Write: the time zone a file written with a LEGACY rebase mode names in its footer. |
| `spark.sql.variant.forceShreddingSchemaForTest` | string | `` | `krishiv.io.parquet.variant.forceShreddingSchemaForTest` | Write: for tests. A DDL type or field list every VARIANT column is shredded as, instead of an inferred schema. |
| `spark.sql.variant.inferShreddingSchema` | boolean | `true` | `krishiv.io.parquet.variant.inferShreddingSchema` | Write: infer each file's VARIANT shredding schema from its first 4,096 rows. Off: VARIANT columns are written unshredded. |
| `spark.sql.variant.shredding.maxSchemaDepth` | integer -2147483648 to 2147483647 | `50` | `krishiv.io.parquet.variant.shredding.maxSchemaDepth` | Write: how many levels of a VARIANT value are shredded. |
| `spark.sql.variant.shredding.maxSchemaWidth` | integer -2147483648 to 2147483647 | `300` | `krishiv.io.parquet.variant.shredding.maxSchemaWidth` | Write: the most columns shredding adds to one file. |
| `spark.sql.variant.writeShredding.enabled` | boolean | `true` | `krishiv.io.parquet.variant.writeShredding.enabled` | Write: shred VARIANT columns into typed Parquet columns. The default follows the Spark profile: off under the 4.0 profile, on from 4.1. |
| `timestampNanosTypes` | boolean | `false` | `spark.sql.timestampNanosTypes.enabled` | Read: infer INT64 TIMESTAMP(NANOS) columns as Spark 4.3's nanosecond timestamp types (off: such a file's schema is refused, as Spark refuses it). |

<!-- docs-io:options:end -->

## Variant columns

A query that reads fields of a `VARIANT` column through `variant_get`, `try_variant_get` or a cast reads only those
fields from the file, as Spark 4.1 and later do (`spark.sql.variant.pushVariantIntoScan`, on by default; off under
the Spark 4.0 profile, whose default it is). When the file shreds a requested path, the scan reads the typed column
for it, and skips the rest of the variant when the footer statistics show the untyped `value` columns along the path
hold only nulls (otherwise it reads those too). A variant inside a struct column is read the same way, unless the query
also reads the struct itself; one inside an array or map is read whole. This applies to Parquet files read by path
and to tables and views over them. `EXPLAIN` shows the fields a scan reads, for example
`VariantRequests: [v: $.a bigint, try $.b string]`.

<!-- no-run: needs the reader's own events table -->
```sql
SELECT variant_get(v, '$.user.id', 'bigint') AS id
FROM events
WHERE try_variant_get(v, '$.kind', 'string') = 'click'
```

A strict extraction (`variant_get`, or a cast) that fails raises when the scan decodes the row, as in Spark: on the
rows of every row group the scan does not skip, including rows a filter would drop, and wrapped in
`FAILED_READ_FILE.NO_HINT` with the file's path. Such a scan applies no row-level filter and no runtime filter other
than dynamic partition pruning. Set
`spark.sql.variant.pushVariantIntoScan` to `false` to evaluate extractions above the scan instead.
