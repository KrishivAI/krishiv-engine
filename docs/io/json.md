---
description: "Read and write JSON Lines files: schema inference, corrupt records, single quotes and the options Krishiv accepts."
---

# JSON and JSON Lines

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

`spark.read.json` reads one JSON value per line (JSON Lines); `multiLine` reads a file holding one value or an array of them. A write produces JSON Lines.

<!-- no-run: needs the reader's own events.jsonl -->
```python
df = spark.read.option("allowSingleQuotes", "true").json("events.jsonl")
df.write.mode("overwrite").option("compression", "gzip").json("out/")
```

Inference follows Spark's `JsonInferSchema` (fields sorted by name, a corrupt-record column in `PERMISSIVE` mode). `compression` takes the same codecs as [CSV](csv.md). The default of `allowSingleQuotes` and the other parser flags is in the table below; it is the engine's own declaration.

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `allowBackslashEscapingAnyCharacter` | boolean | `false` | — | Allow `\` before any character. |
| `allowComments` | boolean | `false` | — | Allow `//` and `/* */` comments in records. |
| `allowNonNumericNumbers` | boolean | `true` | — | Accept `NaN` and `Infinity` as numbers, and `NaN`, `Infinity`, `+INF`, `-INF` strings in float and double columns. |
| `allowNumericLeadingZeros` | boolean | `false` | — | Allow numbers like `007`. |
| `allowSingleQuotes` | boolean | `true` | — | Allow single-quoted strings (Spark's default: on). |
| `allowUnquotedControlChars` | boolean | `false` | — | Allow raw control characters in strings. |
| `allowUnquotedFieldNames` | boolean | `false` | — | Allow unquoted field names. |
| `charset` | string | unset | — | Alias of `encoding`. |
| `codec` | string | unset | — | Alias of `compression`. |
| `columnNameOfCorruptRecord` | string | `_corrupt_record` | `spark.sql.columnNameOfCorruptRecord` | The column that receives malformed records in PERMISSIVE mode. |
| `compression` | string | unset | — | Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy. |
| `dateFormat` | string | unset | — | The pattern of DATE values (default: Spark's lenient grammar). |
| `dropFieldIfAllNull` | boolean | `false` | — | Inference drops columns that are null in every record. |
| `enableDateTimeParsingFallback` | boolean | unset | — | Parse with the lenient grammar when the pattern fails (default: on under `timeParserPolicy=LEGACY`, else off). |
| `encoding` | string | unset | — | The charset: UTF-8, ISO-8859-1, US-ASCII; reads with multiLine also take UTF-16, UTF-16LE, UTF-16BE, UTF-32 (writes in those are refused). |
| `ignoreCorruptFiles` | boolean | `false` | `spark.sql.files.ignoreCorruptFiles` | Inference: a compressed file that breaks counts the lines decoded before the break, as the scan does (`spark.sql.files.ignoreCorruptFiles`). |
| `ignoreNullFields` | boolean | `true` | `spark.sql.jsonGenerator.ignoreNullFields` | Write: omit fields whose value is null (default: the session conf, true). |
| `inferenceMaxPartitionBytes` | string | unset | `spark.sql.files.maxPartitionBytes` | Sampling: the split planning conf. |
| `inferenceMaxPartitionNum` | string | unset | `spark.sql.files.maxPartitionNum` | Sampling: the split planning conf. |
| `inferenceMinPartitionNum` | string | unset | `spark.sql.files.minPartitionNum` | Sampling: the split planning conf. |
| `inferenceOpenCostInBytes` | string | unset | `spark.sql.files.openCostInBytes` | Sampling: the split planning conf. |
| `inferenceParallelism` | string | unset | `spark.sql.leafNodeDefaultParallelism` | Sampling: the split planning conf. |
| `inferTimestamp` | boolean | `false` | — | Inference reads timestamp-like strings as timestamps. |
| `krishiv.io.json.exactStrings` | boolean | `true` | `krishiv.io.json.exactStrings` | The session's `krishiv.io.json.exactStrings` (`spark.sql.json.enableExactStringParsing`, off under the 3.5 profile): without an `encoding`, a string column takes an object, array or number as written. |
| `krishiv.io.json.sortKeys` | boolean | `true` | `krishiv.io.json.sortKeys` | The session's `krishiv.io.json.sortKeys` (from its Spark profile): whether `sortKeys` takes effect (Spark 4.2 and later). |
| `krishiv.io.json.surrogates` | boolean | `false` | `krishiv.io.json.surrogates` | The session's `krishiv.io.json.surrogates` (from its Spark profile): without an `encoding` (or `charset`), UTF-8 bytes that encode a surrogate are read; so is a field name with a lone one (Spark before 4.2). |
| `krishiv.io.text.compressionSuffixes` | `exact`, `anyCase`, `extended` | `extended` | `krishiv.io.text.compressionSuffixes` | The session's `krishiv.io.text.compressionSuffixes` (from its Spark profile): which file suffixes name a compression codec. |
| `krishiv.io.text.inferTime` | boolean | `true` | `krishiv.io.text.inferTime` | The session's `krishiv.io.text.inferTime` (from its Spark profile): inference may give `TIME` (Spark 4.3), never under 4.2. |
| `krishiv.io.text.javaCharsets` | boolean | unset (the session conf only when set) | `krishiv.io.text.javaCharsets` | The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does. |
| `krishiv.io.text.secondOffsets` | boolean | `true` | `krishiv.io.text.secondOffsets` | The session's `krishiv.io.text.secondOffsets` (`spark.sql.files.supportSecondOffsetFormat`, from its Spark profile): the default `timestampFormat` of a write keeps the seconds of a zone offset. |
| `krishiv.io.text.timeNanos` | boolean | `true` | `krishiv.io.text.timeNanos` | The session's `krishiv.io.text.timeNanos` (from its Spark profile): a `TIME` read keeps nine fraction digits, else six. |
| `lineSep` | string | unset | — | The line separator (read: \r, \r\n, \n; write: \n). |
| `locale` | string | unset | — | The locale of decimals and dates (only en-US). |
| `mode` | string | `PERMISSIVE` | — | How malformed records are handled. |
| `multiLine` | boolean | `false` | — | Records may span lines (the file is read whole). |
| `onBadRecord` | `fail`, `skip`, `dead_letter` | unset | — | What a read does with a malformed record: `fail` stops the query, `skip` drops the record and counts it in the scan's `scan_bad_records` metric, `dead_letter` drops and counts it too and writes it to the table `<target>__bad` with the reason (only for a query that writes a table). Not together with `mode`; unset, `mode` decides. |
| `prefersDecimal` | boolean | `false` | — | Infer decimals instead of doubles. |
| `pretty` | boolean | `false` | — | Write: indent records over several lines. |
| `primitivesAsString` | boolean | `false` | — | Read every primitive value as a string. |
| `samplingRatio` | string | unset | — | The fraction of records inference reads (default 1.0). |
| `sortKeys` | boolean | `false` | — | Write: sort columns, struct fields and map keys by name (ignored under Spark profiles before 4.2). |
| `spark.sql.legacy.javaCharsets` | boolean | `false` | `spark.sql.legacy.javaCharsets` | The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does. |
| `spark.sql.legacy.timeParserPolicy` | string | `CORRECTED` | `spark.sql.legacy.timeParserPolicy` | The session's `spark.sql.legacy.timeParserPolicy`: `LEGACY` reads dates and timestamps with `FastDateFormat` patterns and the lenient fallback. |
| `spark.sql.timestampType` | string | `TIMESTAMP_LTZ` | `spark.sql.timestampType` | The session's `spark.sql.timestampType`: with `TIMESTAMP_NTZ`, `inferTimestamp` infers a zone-less timestamp text as `TIMESTAMP_NTZ`. |
| `spark.sql.timeType.enabled` | boolean | `false` | `spark.sql.timeType.enabled` | The session's `spark.sql.timeType.enabled`: inference may give `TIME`. |
| `timeFormat` | string | unset | — | The pattern of TIME values (default: Spark's TIME grammar to read, the value's own digits to write). |
| `timestampFormat` | string | unset | — | The pattern of TIMESTAMP values. |
| `timestampNTZFormat` | string | unset | — | The pattern of TIMESTAMP_NTZ values. |
| `timeZone` | string | `UTC` | `spark.sql.session.timeZone` | The time zone of timestamps without an offset. |
| `useUnsafeRow` | boolean | `false` | — | Accepted, no effect (a Spark-internal read path). |
| `writeNonAsciiCharacterAsCodePoint` | boolean | `false` | — | Write: escape non-ASCII characters as `\uXXXX`. |

<!-- docs-io:options:end -->
