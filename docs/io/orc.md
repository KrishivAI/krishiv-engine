---
description: "Read ORC files: codecs, types, time zones, and the options Krishiv accepts."
---

# ORC

**Source (read): yes. Sink (write): no.** Batch only. Every wheel, binary and image. A write
(`df.write.format("orc")`, `INSERT` into a `USING orc` table) is refused with `KRISHIV_UNSUPPORTED_FEATURE`.

Every codec Spark writes is read: `none`, `zlib`, `snappy`, `lzo`, `lz4` and `zstd`. Columns are read as Spark 4.2 reads them:
a `TIMESTAMP` is the instant of the writer's wall time in the writer's time zone (recorded in each stripe), a
`TIMESTAMP_NTZ`, an ANSI interval or another Spark type ORC has no type for is read back from Spark's
`spark.sql.catalyst.type` attribute, and `CHAR`/`VARCHAR` read as strings without padding. A zero-byte file next to other files
is skipped; one alone is `UNABLE_TO_INFER_SCHEMA`. A stripe whose writer time zone is unknown is an error (Spark reads it as GMT).

```python
df = spark.read.format("orc").load("events.orc")
spark.sql("SELECT * FROM orc.`events.orc`")
```

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error.

<!-- docs-io:options:begin (cargo xtask docs-io) -->
<!-- docs-io:options:end -->
