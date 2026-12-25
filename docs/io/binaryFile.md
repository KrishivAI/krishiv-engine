---
description: "Read whole files as rows: path, modification time, length and content."
---

# Binary files

**Source (read): yes. Sink (write): no.** Batch only. Every wheel, binary and image.

`binaryFile` gives one row per file with the columns `path`, `modificationTime`, `length` and `content`, as in Spark. A query that does not select `content` does not open the files. Zero-length files give no row.

<!-- no-run: needs the reader's own data directory -->
```python
images = (
    spark.read.format("binaryFile")
    .option("pathGlobFilter", "*.png")
    .option("recursiveFileLookup", "true")
    .load("data/")
)
images.select("path", "length").show()
```

A file larger than `spark.sql.sources.binaryFile.maxLength` fails the read when its content would be read.

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `krishiv.io.binaryFile.maxLength` | integer -2147483648 to 2147483647 | `2147483647` | `krishiv.io.binaryFile.maxLength` | The session's `krishiv.io.binaryFile.maxLength` (`spark.sql.sources.binaryFile.maxLength`): a file longer than this many bytes fails a scan that reads its `content`. |

<!-- docs-io:options:end -->
