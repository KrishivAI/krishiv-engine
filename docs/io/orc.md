---
description: "Read and write ORC files: codecs, types, time zones, and the options Krishiv accepts."
---

# ORC

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

Every codec Spark writes is read: `none`, `zlib`, `snappy`, `lzo`, `lz4` and `zstd`. Columns are read as Spark 4.2 reads them:
a `TIMESTAMP` is the instant of the writer's wall time in the writer's time zone (recorded in each stripe), a
`TIMESTAMP_NTZ`, an ANSI interval or another Spark type ORC has no type for is read back from Spark's
`spark.sql.catalyst.type` attribute, and `CHAR`/`VARCHAR` read as strings without padding. A zero-byte file next to other files
is skipped; one alone is `UNABLE_TO_INFER_SCHEMA`. A stripe whose writer time zone is unknown is an error (Spark reads it as GMT).
A read schema with a narrower decimal than the file's is refused with `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`
(Spark rounds the value HALF_UP).

Files from outside are read within limits: a batch holds at most 256 MiB together with the stripe's string
dictionaries (a row larger than that, or dictionaries that alone pass 256 MiB, is
`KRISHIV_ROW_TOO_LARGE_TO_READ`), and a footer may inflate, and decode to structs and strings, to 16 MiB plus
32 bytes per stored byte each, within 256 MiB (past that it is the same error). The footer's statistics hold the
whole smallest and largest string of a column when pyarrow or another ORC C++ writer wrote the file, so such values
up to about 8 MB each are read; Spark's writer cuts them at 1,024 bytes. While a footer decodes, the memory taken can be about twice that plus the decompressed footer. A scan's memory
reservation follows each batch after it is decoded, so a scan of crafted files can hold up to 256 MiB a stream above
its reserved share.

<!-- no-run: needs the reader's own events.orc -->
```python
df = spark.read.format("orc").load("events.orc")
spark.sql("SELECT * FROM orc.`events.orc`")
```

## Writing

`df.write.orc(path)` and `df.write.format("orc").save(path)` write one file per partition of the data, with the types
and the `spark.sql.catalyst.type` attributes Spark 4.2 writes. The codec is `zstd` unless the option `compression`, then
`orc.compress`, then the setting `spark.sql.orc.compression.codec` names another. The differences from Spark:

- `lzo` and `brotli` are refused with `KRISHIV_UNSUPPORTED_FEATURE`.
- The writer's time zone is UTC. A `TIMESTAMP` read in Krishiv is the same instant; a Spark session whose JVM runs in
  another time zone can read another instant.
- A `TIMESTAMP` in the last second before 1970 with a fraction above 0.000999999 fails the write. ORC cannot
  store it, and Spark writes a value one second later.
- Files hold no row index, no Bloom filter and no string dictionary, so a reader cannot skip rows inside a stripe.

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `compression` | string | unset | — | Write codec: none, uncompressed, snappy, zlib, lz4, zstd (before orc.compress). lzo and brotli are refused. |
| `orc.compress` | string | `zstd` | `spark.sql.orc.compression.codec` | Write codec when `compression` is not set. |

<!-- docs-io:options:end -->
