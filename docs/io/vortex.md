---
description: "Read and write Vortex files: which builds have them, types, schema merging, and the options Krishiv accepts."
---

# Vortex

**Source (read): yes. Sink (write): yes.** Batch only. **No published wheel, binary or image has it yet:** build
the `krishiv` Rust crate or the CLI (`cargo install krishiv-cli --features vortex`) with the `vortex` feature, which on Linux needs a C++17 compiler and libclang. Without it, `vortex` is an unknown data source
(`DATA_SOURCE_NOT_FOUND`), as in Spark without the vortex-spark package.

[Vortex](https://vortex.dev) is a columnar file format. Krishiv behaves as `vortex-spark` 0.97.0 does on Spark 4.2 and 4.3:
the same option names, the same rules for merging schemas and the same refusals.

<!-- no-run: needs a build with the vortex feature -->
```python
df = spark.read.format("vortex").load("events/")
df.write.format("vortex").mode("overwrite").save("out/")
spark.sql("CREATE TABLE t USING vortex AS SELECT * FROM vortex.`out/`")
```

- **Versions.** Files are written for one fixed edition of the format, `core2026.08.2`. Krishiv builds on Vortex 0.93; files that earlier development builds wrote at
  `core2026.08.3` read too. A file that uses an encoding this build
  does not know is refused with `KRISHIV_UNSUPPORTED_FEATURE`, which names it.
- **Schema.** The columns of all files are merged by default, by exact name, and only when a column has the same type in every file;
  otherwise the read fails with `CANNOT_MERGE_SCHEMAS`. Set `vortex.mergeSchema` to `false` to take the columns of one file.
- **Files of other writers.** Files of DuckDB's `vortex` extension are read as Spark reads them. A column of unsigned integers, `TIME`,
  `UUID` or a fixed-size array cannot be read, in Spark either: declare a schema without it (`spark.read.schema(...)`).
  Timestamps finer than a microsecond are rounded down. DuckDB 2.0.1 reads the files `vortex-spark` writes, except `MAP` columns.
- **Declared types.** A column reads as the type the file stores; as a decimal that holds the stored one; `INT` and `DATE` as each
  other; and a timestamp as either timestamp type or as `BIGINT` (microseconds since 1970). Any other type is
  `FAILED_READ_FILE.NO_HINT`: an `INT` column does not read as `BIGINT`, unlike in Parquet.
- **Types.** Intervals, `VARIANT` and `VOID` (an untyped `NULL` column) cannot be stored: `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE`.
- **Memory.** A writer gathers up to about 4 MB of compressed data per column before it writes, so a wide table needs more
  memory to write (some 4 GB at 1,000 columns, at most).
- **Build size.** Vortex 0.93 uses Arrow 59, so a build with `vortex` compiles that beside the Arrow the engine uses. Data
  moves between the two without being copied.
- **Speed.** Only the columns a query uses are read. Filters are applied after decoding: no part of a file is skipped yet.

## Options

Every option is given with `spark.read.option(key, value)` or `df.write.option(key, value)`, or in a table's `OPTIONS`, and matched
without regard to case. A value other than `true` or `false` is `KRISHIV_INVALID_FORMAT_OPTION_VALUE`.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `vortex.mergeSchema` | boolean | `true` | — | Read: whether the columns are those of every file together; when false, those of one file. |
| `vortex.write.compact` | boolean | `false` | — | Write: smaller files that take longer to write and to read (Zstd for strings and binary, Pco for numbers). |

<!-- docs-io:options:end -->
