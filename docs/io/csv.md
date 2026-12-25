---
description: "Read and write CSV files: header, separators, quoting, null and empty values, inference and the differences from Spark."
---

# CSV

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

<!-- no-run: needs the reader's own trips.csv -->
```python
df = spark.read.csv("trips.csv", header=True, inferSchema=True)
df.write.mode("overwrite").option("header", True).option("nullValue", "NA").csv("out/")
```

**Null and empty values.** By default (`nullValue` unset) an empty field and a bare field both read as `NULL`, and a write puts `""` for an empty string and nothing for `NULL`, as Spark does; set `nullValue` and an empty string then reads and writes as an empty string. Written files and rows are the same as Spark 4.3.0's in the cases run for this release.

**Compression.** `compression` (alias `codec`) takes `none`, `uncompressed`, `bzip2`, `deflate`, `gzip`, `lz4` or `snappy`; `zstd` is not a Spark text codec. Compressed files are read whole by one task, not split.

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `binaryOutputStyle` | string | `HEX_DISCRETE` | `spark.sql.binaryOutputStyle` | Write: how a BINARY value prints (UTF-8, BASIC, BASE64, HEX or HEX_DISCRETE). |
| `charset` | string | unset | — | Alias of `encoding`. |
| `charToEscapeQuoteEscaping` | string | unset | — | The character that escapes the escape character. |
| `codec` | string | unset | — | Alias of `compression`. |
| `columnNameOfCorruptRecord` | string | `_corrupt_record` | `spark.sql.columnNameOfCorruptRecord` | The column that receives malformed records in PERMISSIVE mode. |
| `columnPruning` | boolean | unset | — | Parse only the requested columns (default: `spark.sql.csv.parser.columnPruning.enabled`, off under `multiLine`). |
| `comment` | string | unset | — | Lines starting with this character are skipped. |
| `compression` | string | unset | — | Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy. |
| `dateFormat` | string | unset | — | The pattern of DATE values (default: Spark's lenient grammar). |
| `delimiter` | string | unset | — | Alias of `sep`. |
| `emptyValue` | string | unset | — | The text of an empty string (read: empty, write: `""`). |
| `enableDateTimeParsingFallback` | boolean | unset | — | Parse with the lenient grammar when the pattern fails (default: on under `timeParserPolicy=LEGACY` or with no pattern, else off). |
| `encoding` | string | unset | — | The charset: UTF-8, ISO-8859-1, US-ASCII; reads with multiLine also take UTF-16, UTF-16LE, UTF-16BE, UTF-32 (writes in those are refused). |
| `enforceSchema` | boolean | `true` | — | Use the given schema by position; the header is not checked. |
| `escape` | string | unset | — | The escape character in quoted values (default `\`). |
| `escapeQuotes` | boolean | `true` | — | Write: quote values that hold a quote. |
| `header` | boolean | `false` | — | Read: the first line names the columns; write: a header line. |
| `ignoreCorruptFiles` | boolean | `false` | `spark.sql.files.ignoreCorruptFiles` | Inference: a compressed file that breaks counts the lines decoded before the break, as the scan does (`spark.sql.files.ignoreCorruptFiles`). |
| `ignoreLeadingWhiteSpace` | boolean | unset | — | Trim leading white space (read: false, write: true). |
| `ignoreTrailingWhiteSpace` | boolean | unset | — | Trim trailing white space (read: false, write: true). |
| `inferenceMaxPartitionBytes` | string | unset | `spark.sql.files.maxPartitionBytes` | Sampling: the split planning conf. |
| `inferenceMaxPartitionNum` | string | unset | `spark.sql.files.maxPartitionNum` | Sampling: the split planning conf. |
| `inferenceMinPartitionNum` | string | unset | `spark.sql.files.minPartitionNum` | Sampling: the split planning conf. |
| `inferenceOpenCostInBytes` | string | unset | `spark.sql.files.openCostInBytes` | Sampling: the split planning conf. |
| `inferenceParallelism` | string | unset | `spark.sql.leafNodeDefaultParallelism` | Sampling: the split planning conf. |
| `inferSchema` | boolean | `false` | — | Infer column types from the data. |
| `krishiv.io.text.compressionSuffixes` | `exact`, `anyCase`, `extended` | `extended` | `krishiv.io.text.compressionSuffixes` | The session's `krishiv.io.text.compressionSuffixes` (from its Spark profile): which file suffixes name a compression codec. |
| `krishiv.io.text.inferTime` | boolean | `true` | `krishiv.io.text.inferTime` | The session's `krishiv.io.text.inferTime` (from its Spark profile): inference may give `TIME` (Spark 4.3), never under 4.2. |
| `krishiv.io.text.javaCharsets` | boolean | unset (the session conf only when set) | `krishiv.io.text.javaCharsets` | The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does. |
| `krishiv.io.text.secondOffsets` | boolean | `true` | `krishiv.io.text.secondOffsets` | The session's `krishiv.io.text.secondOffsets` (`spark.sql.files.supportSecondOffsetFormat`, from its Spark profile): the default `timestampFormat` of a write keeps the seconds of a zone offset. |
| `krishiv.io.text.timeNanos` | boolean | `true` | `krishiv.io.text.timeNanos` | The session's `krishiv.io.text.timeNanos` (from its Spark profile): a `TIME` read keeps nine fraction digits, else six. |
| `lineSep` | string | unset | — | The line separator (read: \r, \r\n, \n; write: \n). |
| `locale` | string | unset | — | The locale of numbers (only en-US). |
| `maxCharsPerColumn` | integer -1 to 2147483647 | `-1` | — | Most characters of a value (-1: any). |
| `maxColumns` | integer 1 to 2147483647 | `20480` | — | Most columns of a record. |
| `mode` | string | `PERMISSIVE` | — | How malformed records are handled. |
| `multiLine` | boolean | `false` | — | Records may span lines (the file is read whole). |
| `nanValue` | string | unset | — | The text of NaN (default `NaN`). |
| `negativeInf` | string | unset | — | The text of -Infinity (default `-Inf`). |
| `nullValue` | string | unset | — | The text that reads and writes as NULL (default empty). |
| `onBadRecord` | `fail`, `skip`, `dead_letter` | unset | — | What a read does with a malformed record: `fail` stops the query, `skip` drops the record and counts it in the scan's `scan_bad_records` metric, `dead_letter` drops and counts it too and writes it to the table `<target>__bad` with the reason (only for a query that writes a table). Not together with `mode`; unset, `mode` decides. |
| `positiveInf` | string | unset | — | The text of +Infinity (default `Inf`). |
| `preferDate` | string | unset | — | Inference: try a DATE (and a TIME) before a TIMESTAMP (default true; always off under `timeParserPolicy=LEGACY`, where any value is accepted). |
| `prefersDate` | string | unset | — | Accepted, any value, no effect: not a `CSVOptions` name. |
| `prefersDecimal` | string | unset | — | Accepted, any value, no effect: not a `CSVOptions` name. |
| `quote` | string | unset | — | The quote character (default `"`, empty disables quoting). |
| `quoteAll` | boolean | `false` | — | Write: quote every value. |
| `samplingRatio` | string | unset | — | The fraction of lines inference reads (default 1.0). |
| `sep` | string | unset | — | The field separator (default `,`, may be several characters). |
| `spark.sql.csv.parser.columnPruning.enabled` | boolean | unset | `spark.sql.csv.parser.columnPruning.enabled` | The session's `spark.sql.csv.parser.columnPruning.enabled`, carried apart from `columnPruning` (Spark ANDs it with `!multiLine`). |
| `spark.sql.legacy.javaCharsets` | boolean | `false` | `spark.sql.legacy.javaCharsets` | The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does. |
| `spark.sql.legacy.timeParserPolicy` | string | `CORRECTED` | `spark.sql.legacy.timeParserPolicy` | The session's `spark.sql.legacy.timeParserPolicy`: `LEGACY` reads dates and timestamps with `FastDateFormat` patterns and the lenient fallback, and inference never gives a DATE. |
| `spark.sql.timeType.enabled` | boolean | `false` | `spark.sql.timeType.enabled` | The session's `spark.sql.timeType.enabled`: inference may give `TIME`. |
| `timeFormat` | string | unset | — | The pattern of TIME values (default: Spark's TIME grammar to read, the value's own digits to write). |
| `timestampFormat` | string | unset | — | The pattern of TIMESTAMP values. |
| `timestampNTZFormat` | string | unset | — | The pattern of TIMESTAMP_NTZ values. |
| `timeZone` | string | `UTC` | `spark.sql.session.timeZone` | The time zone of timestamps without an offset. |
| `unescapedQuoteHandling` | `STOP_AT_CLOSING_QUOTE`, `BACK_TO_DELIMITER`, `STOP_AT_DELIMITER`, `SKIP_VALUE`, `RAISE_ERROR` | `STOP_AT_DELIMITER` | — | How a quote inside a value is handled. |

<!-- docs-io:options:end -->
