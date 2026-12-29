---
description: "Read and write XML files, one row per rowTag element."
---

# XML

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

`spark.read.format("xml")` (also `CREATE TABLE … USING xml`) gives one row per `rowTag` element; `df.write.format("xml")` writes one element per row under a root element. `rowTag` is required, on a read and on a write (`XML_ROW_TAG_MISSING`); it is trimmed, and must not be empty or hold angle brackets. `rootTag` (default `ROWS`) may carry attributes, `rootTag="books foo='bar'"`.

<!-- no-run: needs the reader's own books.xml -->
```python
books = spark.read.format("xml").option("rowTag", "book").load("books.xml")
books.write.format("xml").option("rowTag", "book").option("rootTag", "catalog").save("out/")
```

## Behaviour and limits

- A record is parsed as its own document, so the column rules are those of `from_xml`.
- Without a schema the columns are inferred from every file (one file in memory at a time); with one, malformed records follow `mode` (PERMISSIVE, DROPMALFORMED, FAILFAST). A file is read in order and stops at its first markup error, inside a record or between records (a cut-off file, a mismatched end tag, a quote that never closes): the records before it are read, then that error is one malformed record and nothing after it is read, as in Spark 4.2.0 (`mode`, in inference too: PERMISSIVE adds `_corrupt_record`, DROPMALFORMED leaves the record out, FAILFAST fails). In PERMISSIVE mode a `_corrupt_record` column holds the text of the whole file, as in Spark.
- Only the columns a query reads are converted: a bad value in a column that is not read changes nothing.
- A DTD is never fetched and an external entity is never read; nested entity expansion is bounded. A record nested deeper than 1,000 elements or holding more than 4,000,000 is malformed (a row of NULLs under PERMISSIVE); the `xpath` functions raise an error for the same documents.
- Files are not split: each file is read whole into memory, with no memory reservation. A batch is bounded to 256 MiB of records and of corrupt-record copies, so a file of bad records is read in small batches.
- A read follows a byte order mark, else the `encoding` of the file's XML declaration, else the `encoding` (`charset`) option, else UTF-8; bytes that are not valid in the charset are an error (never U+FFFD). A write takes `encoding` (UTF-8, ISO-8859-1 or US-ASCII; UTF-16 and UTF-32 are refused) and names it in the declaration. A file is decompressed by its suffix (`.gz`, `.bz2`, ...) on a read and, without a schema, in inference; `compression` compresses a write.
- A write with no rows is an empty file, as Spark's part file is. A row's element sits one level below the root, indented by `indent` (default four spaces, `""` for none); line breaks inside a value are written as they are.
- The session settings `spark.sql.session.timeZone`, `spark.sql.columnNameOfCorruptRecord`, `spark.sql.legacy.timeParserPolicy`, `spark.sql.binaryOutputStyle` and `spark.sql.caseSensitive` apply, as for CSV and JSON.
- A child element that no field read names goes to the `wildcardColName` field. A column the query does not select or filter on is not read, so its element goes there too, as in Spark: selecting only `xs_any` gives every child.
- `samplingRatio` other than 1, `singleVariantColumn`, `locale` other than `en-US` and `rowValidationXSDPath` are refused. `multiLine`, `useLegacyXMLParser`, `nanValue`, `positiveInf`, `negativeInf` and `treatEmptyValuesAsNulls` are accepted without effect.

## On purpose, different from Spark

- A write with `encoding` other than UTF-8 names that charset in its declaration; Spark's default declaration always says `encoding="UTF-8"`, which would misname the bytes.
- A read with no byte order mark and no declaration falls back to the `encoding` (`charset`) option, then UTF-8; Spark fails there.

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `arrayElementName` | string | unset | — | Write: the element of an array directly inside an array (default `item`). |
| `attributePrefix` | string | unset | — | Prefix of attribute names (default `_`). |
| `binaryOutputStyle` | string | `HEX_DISCRETE` | `spark.sql.binaryOutputStyle` | How a BINARY value prints (UTF-8, BASIC, BASE64, HEX or HEX_DISCRETE). |
| `charset` | string | unset | — | Alias of `encoding`. |
| `codec` | string | unset | — | Alias of `compression`. |
| `columnNameOfCorruptRecord` | string | `_corrupt_record` | `spark.sql.columnNameOfCorruptRecord` | The column that receives a malformed record's text. |
| `compression` | string | unset | — | Write codec: none, uncompressed, bzip2, deflate, gzip, lz4 or snappy. A compressed file is read by its suffix. |
| `dateFormat` | string | unset | — | The pattern of DATE values. |
| `declaration` | string | unset | — | Write: the text of the XML declaration (`version="1.0" encoding="UTF-8" standalone="yes"` by default); empty writes none. |
| `encoding` | string | unset | — | The charset of a write (UTF-8, ISO-8859-1, US-ASCII); a read follows the file's XML declaration (or a byte order mark), else this option, else UTF-8. |
| `excludeAttribute` | string | unset | — | Read no attributes, on a read and in schema inference (default false). |
| `ignoreCorruptFiles` | boolean | `false` | `spark.sql.files.ignoreCorruptFiles` | Inference: skip a file that cannot be decompressed, as the scan does. |
| `ignoreNamespace` | string | unset | — | Drop namespace prefixes of names. |
| `ignoreSurroundingSpaces` | string | unset | — | Trim the values read (default true). |
| `indent` | string | unset | — | The indent of written elements. |
| `inferSchema` | string | unset | — | Infer column types (default true), else every column is a string. |
| `krishiv.io.text.compressionSuffixes` | `exact`, `anyCase`, `extended` | `extended` | `krishiv.io.text.compressionSuffixes` | The session's `krishiv.io.text.compressionSuffixes` (from its Spark profile): which file suffixes name a compression codec. |
| `krishiv.io.text.inferTime` | boolean | `true` | `krishiv.io.text.inferTime` | The session's `krishiv.io.text.inferTime` (from its Spark profile): inference may give `TIME` (Spark 4.3). |
| `krishiv.io.text.javaCharsets` | boolean | unset (the session conf only when set) | `krishiv.io.text.javaCharsets` | The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does. |
| `krishiv.io.text.secondOffsets` | boolean | `true` | `krishiv.io.text.secondOffsets` | The session's `krishiv.io.text.secondOffsets` (from its Spark profile): the default `timestampFormat` of a write keeps the seconds of a zone offset. |
| `krishiv.io.text.timeNanos` | boolean | `true` | `krishiv.io.text.timeNanos` | The session's `krishiv.io.text.timeNanos` (from its Spark profile): true answers as Spark 4.3, false as 4.2 (a TIME keeps six fraction digits). |
| `krishiv.io.xml.caseSensitive` | boolean | `false` | `spark.sql.caseSensitive` | The session's `spark.sql.caseSensitive`: a read and schema inference keep names that differ only in case apart. |
| `locale` | string | unset | — | The locale of numbers; only en-US is implemented. |
| `mode` | string | unset | — | PERMISSIVE (default), DROPMALFORMED or FAILFAST. |
| `multiLine` | string | unset | — | Accepted and without effect: a file is always read whole, record by record. |
| `nanValue` | string | unset | — | Accepted and without effect, as in Spark. |
| `negativeInf` | string | unset | — | Accepted and without effect, as in Spark. |
| `nullValue` | string | unset | — | Text read as NULL, and written for a NULL field. |
| `onBadRecord` | `fail`, `skip`, `dead_letter` | unset | — | What a read does with a malformed record: `fail` stops the query, `skip` drops the record and counts it in the scan's `scan_bad_records` metric, `dead_letter` drops and counts it too and writes it to the table `<target>__bad` with the reason (only for a query that writes a table). Not together with `mode`; unset, `mode` decides. |
| `positiveInf` | string | unset | — | Accepted and without effect, as in Spark. |
| `preferDate` | string | unset | — | Accepted and without effect. |
| `prefersDecimal` | string | unset | — | Infer decimals for numbers with a fraction. |
| `rootTag` | string | unset | — | The element that holds the rows of a written file (default ROWS). |
| `rowTag` | string | unset | — | The element that is one row (required to read and write). |
| `rowValidationXSDPath` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `samplingRatio` | string | unset | — | Fraction of the records schema inference reads: only 1 (the default) is implemented. |
| `singleVariantColumn` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `spark.sql.legacy.javaCharsets` | boolean | `false` | `spark.sql.legacy.javaCharsets` | The session's switch for Java charset names (`spark.sql.legacy.javaCharsets`, or `krishiv.io.text.javaCharsets` from its Spark profile): `encoding` takes any alias, as Spark 3.5 does. |
| `spark.sql.legacy.timeParserPolicy` | string | `CORRECTED` | `spark.sql.legacy.timeParserPolicy` | The session's `spark.sql.legacy.timeParserPolicy`: `LEGACY` reads dates and timestamps with `FastDateFormat` patterns, `EXCEPTION` refuses what the old parser read differently. |
| `spark.sql.timeType.enabled` | boolean | `false` | `spark.sql.timeType.enabled` | The session's `spark.sql.timeType.enabled`: a TIME column may be read and written. |
| `timeFormat` | string | unset | — | The pattern of TIME values. |
| `timestampFormat` | string | unset | — | The pattern of TIMESTAMP values. |
| `timestampNTZFormat` | string | unset | — | The pattern of TIMESTAMP_NTZ values. |
| `timeZone` | string | `UTC` | `spark.sql.session.timeZone` | The time zone of timestamps without an offset. |
| `treatEmptyValuesAsNulls` | string | unset | — | Accepted and without effect, as in Spark. |
| `useLegacyXMLParser` | string | unset | — | Accepted and without effect. |
| `validateName` | string | unset | — | Refuse element names that are not XML names when writing (default true). |
| `valueTag` | string | unset | — | The field that holds an element's text next to attributes or children (default `_VALUE`). |
| `wildcardColName` | string | unset | — | The field, a STRING (the last match) or ARRAY<STRING> (all), that receives the child elements no field read names (default `xs_any`, matched exactly). |

<!-- docs-io:options:end -->
