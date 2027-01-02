---
description: "Read and write Avro container files: codecs, schema, and the options Krishiv accepts."
---

# Avro

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

The block codec is `snappy` by default; `compression` (or the session setting `spark.sql.avro.compression.codec`) takes `uncompressed`, `snappy`, `deflate`, `bzip2`, `xz` or `zstandard`.

<!-- no-run: needs the reader's own events.avro -->
```python
df = spark.read.format("avro").load("events.avro")
df.write.format("avro").mode("overwrite").save("out/")
```

A file whose schema is recursive (a record that contains itself) cannot be read, with `avroSchema` or without it. Spark reads such a file when `avroSchema` leaves the recursive field out.

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `avroSchema` | string | unset | — | The Avro schema (JSON) to read or write with: the reader schema for a read, the output schema for a write. When unset, a read uses each file's own schema and a write builds one from the data. |
| `compression` | `uncompressed`, `null`, `snappy`, `deflate`, `bzip2`, `xz`, `zstandard`, `zstd` | `snappy` | `spark.sql.avro.compression.codec` | The block codec: uncompressed (null), snappy (default), deflate, bzip2, xz, zstandard. |
| `datetimeRebaseMode` | `EXCEPTION`, `CORRECTED`, `LEGACY` | `EXCEPTION` | `spark.sql.avro.datetimeRebaseModeInRead` | How dates and timestamps before 1582-10-15 are handled in files whose writer is unknown (Spark's Avro default is EXCEPTION); files written by Spark 3.0 or later say how they were written. |
| `ignoreExtension` | boolean | `true` | — | Must be true (the default): the framework lists files without filtering by extension, so extensions are always ignored; false is refused. |
| `krishiv.avro.blockRows` | integer ≥ 1 | unset | — | Internal: the most rows a written block holds (the default and the ceiling are 4096). |
| `mode` | `PERMISSIVE`, `DROPMALFORMED`, `FAILFAST` | `FAILFAST` | — | How corrupt records are handled: FAILFAST (the default, as Spark's) fails the read; PERMISSIVE and DROPMALFORMED drop the rest of the block (PERMISSIVE keeps one null row). |
| `onBadRecord` | `fail`, `skip`, `dead_letter` | unset | — | What a read does with a malformed record: `fail` stops the query, `skip` drops the record and counts it in the scan's `scan_bad_records` metric, `dead_letter` drops and counts it too and writes it to the table `<target>__bad` with the reason (only for a query that writes a table). Not together with `mode`; unset, `mode` decides. |
| `positionalFieldMatching` | boolean | `false` | — | Match a file's fields to the read schema by position instead of by name. |
| `recordName` | string | `topLevelRecord` | — | The record name of a written schema built from the data (without `avroSchema`). |
| `recordNamespace` | string | `` | — | The record namespace of a written schema built from the data (without `avroSchema`). |

<!-- docs-io:options:end -->
