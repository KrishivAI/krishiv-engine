---
description: "Read and write Parquet files: compression, partitioned writes, pruning and the options Krishiv accepts."
---

# Parquet

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image reads and writes Parquet.

Files are written as `part-*` files in a directory (see [save modes and layout](index.md#save-modes-and-directory-layout)). The default codec is `snappy`; `compression` (or `parquet.compression`, or the session setting `spark.sql.parquet.compression.codec`) accepts `none`, `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4` and `lz4_raw` (`lzo` is refused with `KRISHIV_UNSUPPORTED_FEATURE`), and names the file as Spark does (`part-00000-....snappy.parquet`). A codec this build cannot write is refused with Spark's `CODEC_NOT_AVAILABLE`. Reads use the row-group statistics, page index, Bloom filters and dictionaries to skip data a filter cannot match.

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
| `krishiv.io.parquet.variant.shredding.fieldStatistics` | boolean | `false` | `krishiv.io.parquet.variant.shredding.fieldStatistics` | Write: infer VARIANT shredding schemas as Spark 4.3 does (off: as Spark 4.1 and 4.2). The default follows the Spark profile. |
| `krishiv.io.parquet.variant.shredding.icebergBufferRows` | integer 0 to 2147483647 | `0` | — | Write: set by the Iceberg writer. Above 0, VARIANT columns are shredded as Iceberg infers from this many first rows (top-level columns only). |
| `lateMaterialization` | `auto`, `on`, `off` | `auto` | `krishiv.io.lateMaterialization` | Read: evaluate the pushed filter before decoding the other columns (`auto` decides per row group). |
| `nanosTypesKnown` | boolean | `true` | — | Read: whether the session's Spark release has the nanosecond timestamp types (4.3 on). Off (set by the engine for an earlier profile): the types are never inferred and a footer Spark schema naming one is not used, as that release reads such a file. |
| `outputTimestampType` | `INT96`, `TIMESTAMP_MICROS`, `TIMESTAMP_MILLIS` | `TIMESTAMP_MICROS` | `spark.sql.parquet.outputTimestampType` | Write: physical type of timestamps (INT96 cannot be written). |
| `pageIndex` | boolean | `true` | `krishiv.io.parquet.pageIndex.enabled` | Read: skip the pages of a column chunk that the pushed filter and the file's page index rule out. |
| `parquet.block.size` | integer ≥ 1 | `134217728` | — | Write: encoded bytes of a row group. |
| `parquet.compression` | string | `snappy` | `spark.sql.parquet.compression.codec` | Write codec when `compression` is not set. |
| `parquet.enable.dictionary` | boolean | `true` | — | Write: dictionary-encode columns. |
| `parquet.encryption.algorithm` | string | `AES_GCM_V1` | — | Write: the encryption algorithm, only `AES_GCM_V1`. |
| `parquet.encryption.cache.lifetime.seconds` | integer 0 to 31536000 | `600` | — | Seconds an unwrapped key may be reused; the server can set a lower limit. |
| `parquet.encryption.column.keys` | string | unset | — | Write: master keys of columns, `key:column,column;key:column`. Other columns stay plain unless `parquet.encryption.complete.columns` is on. |
| `parquet.encryption.complete.columns` | boolean | `false` | — | Write: encrypt the columns that `parquet.encryption.column.keys` does not name, with the footer's master key. |
| `parquet.encryption.data.key.length.bits` | integer 1 to 1024 | `128` | — | Write: length of data keys, 128 or 256. |
| `parquet.encryption.double.wrapping` | boolean | `true` | — | Write: wrap data keys with a key that the master key wraps. |
| `parquet.encryption.footer.key` | string | unset | — | Write: id of the master key of the encrypted footer. |
| `parquet.encryption.kek.length.bits` | integer 1 to 1024 | `128` | — | Write: length of the keys that wrap data keys, 128 or 256. |
| `parquet.encryption.key.access.token` | secret | unset | — | Token the key service checks. |
| `parquet.encryption.key.material.store.internally` | boolean | `true` | — | Write: keep the wrapped keys in the file (only `true`). |
| `parquet.encryption.kms.client.class` | string | unset | — | Accepted for Spark jobs. The key service is always the one the server is configured with. |
| `parquet.encryption.plaintext.footer` | boolean | `false` | — | Write: leave the footer readable, signed with the footer key. |
| `parquet.encryption.uniform.key` | string | unset | — | Write: id of one master key for the footer and every column. |
| `parquet.page.size` | integer ≥ 1 | `1048576` | — | Write: encoded bytes of a data page. |
| `parquet.writer.version` | `v1`, `v2`, `PARQUET_1_0`, `PARQUET_2_0` | `v1` | — | Write: data page version (v1 or v2). |
| `spark.sql.legacy.parquet.nanosAsLong` | boolean | `false` | `spark.sql.legacy.parquet.nanosAsLong` | Read: INT64 TIMESTAMP(NANOS) columns as bigints of their nanoseconds, unless the file's Spark schema gives them a nanosecond timestamp type. |
| `spark.sql.parquet.binaryAsString` | boolean | `false` | `spark.sql.parquet.binaryAsString` | Read BINARY columns without a STRING annotation as strings. |
| `spark.sql.parquet.ignoreVariantAnnotation` | boolean | `false` | `spark.sql.parquet.ignoreVariantAnnotation` | Read (session only): read a group annotated `VARIANT` as the struct the read schema asks for there (off: such a read fails, as in Spark 4.1 and later). |
| `spark.sql.parquet.int96AsTimestamp` | boolean | `true` | `spark.sql.parquet.int96AsTimestamp` | Read INT96 columns as timestamps. |
| `spark.sql.parquet.variant.annotateLogicalType.enabled` | boolean | `true` | `krishiv.io.parquet.variant.annotateLogicalType` | Write: annotate VARIANT groups with the Parquet `VARIANT(1)` logical type. The default follows the Spark profile, not the reader: off under the 4.0 profile, on from 4.1. Spark 4.0 fails on an annotated file, so turn it off when a later profile writes for Spark 4.0 readers. |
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

## Encrypted files

Krishiv reads and writes files with Parquet modular encryption (`AES_GCM_V1`), in the layout Spark writes with
`PropertiesDrivenCryptoFactory`: each file has its own random data keys, and the file stores them wrapped with your
master keys. An option names a master key by its id, never by its value.

<!-- no-run: needs a server with a Parquet key service -->
```python
(df.write.option("parquet.encryption.footer.key", "footer-key")
   .option("parquet.encryption.column.keys", "payroll-key:salary,address.street")
   .parquet("people/"))
```

- `parquet.encryption.footer.key` with `parquet.encryption.column.keys` encrypts the footer and the named columns.
  Columns you do not name are written **unencrypted**, unless `parquet.encryption.complete.columns` is `true`: then
  they are encrypted with the footer's key.
- `parquet.encryption.uniform.key` encrypts the footer and every column with one master key.
- `parquet.encryption.plaintext.footer` leaves the footer readable and signs it. Readers without a key then see the
  schema and the unencrypted columns. When no column is encrypted, such a file is read as a plain file and its
  signature is not checked.

To read, no option is needed. A query that needs a column whose master key you may not use fails with
`KRISHIV_PARQUET_KEY_UNAVAILABLE`; a query over the other columns works. A file that was changed, or a wrong key,
fails with `KRISHIV_PARQUET_DECRYPTION_FAILED`.

### Master keys

The administrator chooses the key service when the server starts:

| Setting | Meaning |
|---|---|
| `krishiv.parquet.encryption.keyService` | `none` (default) or `secrets` |
| `krishiv.parquet.encryption.keys.<id>` | With `secrets`: the master key `<id>`, as `secret('<scope>','<key>')`. The secret is the base64 text of a 128 or 256-bit key. |
| `krishiv.parquet.encryption.maxCacheLifetime` | The longest time an unwrapped key is reused (default 10 minutes) |

A Rust application that embeds the engine can register its own service with `parquet_key_service` on the runtime
builder.

A file can name a key management service; Krishiv never connects to it.

The Parquet library keeps its own copies of the keys it is given, and does not wipe them from memory.

Unwrapped keys are kept in memory per user, but the right to use a key is checked again on every use. When you take a
user's right to a key away, the user's next query fails. A query that is already running keeps its keys. Rows that the
user cached with `CACHE TABLE` or `df.cache()` stay readable for that user until `UNCACHE TABLE`.

### What Krishiv does not store

What Krishiv learns from an encrypted file stays with the query that read it, also for the file's unencrypted columns:

- Its results are never kept in the result cache.
- `ANALYZE TABLE ... FOR COLUMNS`, and `ANALYZE TABLE ... PARTITION` without `NOSCAN`, are refused, because they would
  store statistics. Spark accepts them.
- The query history leaves out the table's statistics. It keeps the operators' row counts, also on disk: whoever can
  read the history folder sees these counts, for example with `krishiv ui --profiles <dir>`.

Rows that you write to another table are protected by the options of that write, not by those of the source file.
Rows that spill to local disk are not encrypted.

### Limits

- `AES_GCM_CTR_V1`, 192-bit keys, key material outside the file and key rotation are not supported.
- Delta and Iceberg writes refuse the encryption options.
- A distributed plan refuses an encrypted file: only the server's own process reads the keys.
- A Bloom filter on an encrypted column is refused when you write.
- One file can ask the key service for at most 256 keys.
- Reads of encrypted files skip row groups by statistics, but not by page index, Bloom filter or dictionary.
