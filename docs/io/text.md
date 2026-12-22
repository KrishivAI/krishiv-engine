---
description: "Read and write plain text files, one row per line."
---

# Text

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

`spark.read.text` gives one `value` column with a row per line; `df.write.text` writes one string column.

<!-- no-run: needs the reader's own app.log -->
```python
lines = spark.read.text("app.log")
lines.filter("value like '%ERROR%'").write.mode("overwrite").text("errors/")
```

`compression` takes the same codecs as [CSV](csv.md).

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `charset` | string | unset | — | Accepted and ignored, as by Spark's text source: set `encoding`. |
| `codec` | string | unset | — | Alias of `compression`. |
| `compression` | string | unset | — | Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy. |
| `encoding` | string | unset | — | The charset that encodes `lineSep` (UTF-8, ISO-8859-1 or US-ASCII). Files are read and written as UTF-8, as in Spark. |
| `krishiv.io.text.compressionSuffixes` | `exact`, `anyCase`, `extended` | `extended` | `krishiv.io.text.compressionSuffixes` | The session's `krishiv.io.text.compressionSuffixes` (from its Spark profile): which file suffixes name a compression codec. |
| `lineSep` | string | unset | — | The line separator (read: \r, \r\n, \n; write: \n). |
| `wholetext` | boolean | `false` | — | Each file is a single row holding its whole content. |

<!-- docs-io:options:end -->
