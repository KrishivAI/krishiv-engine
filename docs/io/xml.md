---
description: "Read and write XML files, one row per rowTag element."
---

# XML

**Source (read): yes. Sink (write): yes.** Batch only. Every wheel, binary and image.

`spark.read.format("xml")` (also `CREATE TABLE … USING xml`) gives one row per `rowTag` element; `df.write.format("xml")` writes one element per row under a root element. `rowTag` is required on a read and defaults to `ROW` on a write.

```python
books = spark.read.format("xml").option("rowTag", "book").load("books.xml")
books.write.format("xml").option("rowTag", "book").option("rootTag", "catalog").save("out/")
```

## Behaviour and limits

- A record is parsed as its own document, so the column rules are those of `from_xml`.
- Without a schema the columns are inferred from every file; with one, malformed records follow `mode` (PERMISSIVE, DROPMALFORMED, FAILFAST). In PERMISSIVE mode a `_corrupt_record` column holds the text of the whole file, as in Spark.
- A DTD is never fetched and an external entity is never read; nested entity expansion is bounded. A record nested deeper than 1,000 elements or holding more than 4,000,000 is malformed (a row of NULLs under PERMISSIVE); the `xpath` functions raise an error for the same documents.
- Files are not split: each file is read whole into memory, with no memory reservation.
- `ignoreNamespace` and `excludeAttribute` on a read are refused. `samplingRatio` is ignored. `charset`, `locale`, `wildcardColName`, `rowValidationXSDPath` and `compression` are refused.

## Options

Every option is read from `spark.read.option(key, value)` or `df.write.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given. A read-only or write-only option says so in its meaning.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `arrayElementName` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `attributePrefix` | string | unset | — | Prefix of attribute names (default `_`). |
| `charset` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `columnNameOfCorruptRecord` | string | unset | — | The column that receives a malformed record's text. |
| `compression` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `dateFormat` | string | unset | — | The pattern of DATE values. |
| `declaration` | string | unset | — | Accepted and without effect. |
| `encoding` | string | unset | — | Accepted and ignored: files are read and written as UTF-8. |
| `excludeAttribute` | string | unset | — | Read no attributes. |
| `ignoreNamespace` | string | unset | — | Drop namespace prefixes of names. |
| `ignoreSurroundingSpaces` | string | unset | — | Trim the values read (default true). |
| `indent` | string | unset | — | The indent of written elements. |
| `inferSchema` | string | unset | — | Infer column types (default true), else every column is a string. |
| `locale` | string | unset | — | The locale of numbers; only en-US is implemented. |
| `mode` | string | unset | — | PERMISSIVE (default), DROPMALFORMED or FAILFAST. |
| `multiLine` | string | unset | — | Accepted and without effect. |
| `nanValue` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `negativeInf` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `nullValue` | string | unset | — | Text read as NULL, and written for a NULL field. |
| `positiveInf` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `preferDate` | string | unset | — | Accepted and without effect. |
| `prefersDecimal` | string | unset | — | Infer decimals for numbers with a fraction. |
| `rootTag` | string | unset | — | The element that holds the rows of a written file (default ROWS). |
| `rowTag` | string | unset | — | The element that is one row (required to read and write). |
| `rowValidationXSDPath` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `samplingRatio` | string | unset | — | Fraction of the rows schema inference reads, above 0. |
| `timeFormat` | string | unset | — | The pattern of TIME values. |
| `timestampFormat` | string | unset | — | The pattern of TIMESTAMP values. |
| `timestampNTZFormat` | string | unset | — | The pattern of TIMESTAMP_NTZ values. |
| `timeZone` | string | unset | — | The time zone of timestamps without an offset. |
| `treatEmptyValuesAsNulls` | string | unset | — | Accepted by Spark's XML source; not implemented. |
| `useLegacyXMLParser` | string | unset | — | Accepted and without effect. |
| `validateName` | string | unset | — | Refuse element names that are not XML names when writing (default true). |
| `valueTag` | string | unset | — | The field that holds an element's text next to attributes or children (default `_VALUE`). |
| `wildcardColName` | string | unset | — | Accepted by Spark's XML source; not implemented. |

<!-- docs-io:options:end -->
