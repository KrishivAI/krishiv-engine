---
description: "Read Excel workbooks (.xlsx, .xlsm, .xls) and write .xlsx: sheets, cell ranges, header rows, schema inference and the options Krishiv accepts."
---

# Excel

**Source (read): yes. Sink (write): yes (`.xlsx`).** Batch only. Every wheel, binary and image.

Excel is a **Krishiv extension**: Apache Spark has no Excel source. The reader accepts the option names of
`spark.read.excel` in Databricks Runtime 17.1, so code written for it runs unchanged; the differences are listed below.
Databricks is a trademark of Databricks, Inc.; Krishiv is not affiliated with or endorsed by it.

It reads `.xlsx`, `.xls` and the cell values of `.xlsm` workbooks with the [calamine](https://crates.io/crates/calamine)
library (MIT). No Office or LibreOffice is involved, and macros are never read or run. Formulas read as the value the
workbook last saved for them.

<!-- no-run: needs the reader's own sales.xlsx -->
```python
df = spark.read.format("excel").option("headerRows", 1).load("sales.xlsx")
df = spark.read.option("dataAddress", "Totals!B3:F200").option("headerRows", 1).excel("sales.xlsx")
sheets = spark.read.format("excel").option("operation", "listSheets").load("sales.xlsx")
```

<!-- no-run: needs the reader's own sales.xlsx -->
```sql
SELECT * FROM excel.`/data/sales.xlsx`;

SELECT * FROM read_files('/data/sales.xlsx', format => 'excel', headerRows => 1)
```

## Which cells are read

- `dataAddress` picks them: `Sheet1!B3:F200` (a range of a sheet), `B3:F200` (a range of the first sheet) or `Sheet1`
  (the used cells of a sheet). Without it, the used cells of the first sheet are read. A sheet name holding `!` or `'` is
  quoted as Excel writes it: `'It''s here'!A1:C9`. Text without `!` is a range only in the `A1:B2` shape, so a sheet named
  `Q1` is still a sheet.
- `sheetIndex` (Krishiv only) picks a sheet by position, from 0, when `dataAddress` names none.
- With a range, the columns are the range's and the rows end at the last row in it that holds a value. Without one, the
  frame is the rectangle of the sheet's non-empty cells. Empty rows inside it read as rows of NULLs; a merged cell holds its
  value in its top-left cell only.
- `operation=listSheets` reads one row per sheet instead: `sheetIndex BIGINT`, `sheetName STRING`.
- A file without the named sheet fails the read, or reads no rows with `ignoreMissingSheet=true`.

## Column names and types

- `headerRows` leading rows of the frame name the columns. With `0` (the default) the columns are `_c1`, `_c2`, ...
  More than one header row is a Krishiv extension: a column's non-empty header cells are joined with `_` (`Q1` over
  `sales` is `Q1_sales`). A column without a name is `_c<n>`; a repeated name gets its column number appended.
- Without a schema, every file is read and the column types are inferred from the cells: whole numbers `INT` (or `BIGINT`
  past 32 bits), other numbers `DOUBLE`, booleans `BOOLEAN`, date-times at midnight `DATE`, other date-times
  `TIMESTAMP_NTZ` (Excel keeps no time zone), text `STRING`. Numbers stored as text stay `STRING`. Error cells (`#N/A`)
  count as empty. Integers widen to `DOUBLE` and dates to `TIMESTAMP_NTZ`; any other mix, durations and empty columns are
  `STRING`. Types widen across files by column position.
- With a schema (`.schema(...)`), columns are matched by position. A number reads into a number column (into an integer
  column only when it is whole and in range), a date-time into `DATE`, `TIMESTAMP_NTZ` or `TIMESTAMP` (as a wall time in
  `timeZone`), and a plain number into a date column as an Excel serial date. Text is parsed as Spark parses text, so a
  number stored as text reads into a number column; `dateFormat` and `timestampNTZFormat` give the patterns of dates held
  as text. Every column reads into `STRING` as its displayed text. A value that does not convert reads NULL, as in Spark's
  default `PERMISSIVE` mode. Binary, nested and interval columns are refused.

## Writing

<!-- no-run: writes a workbook next to the reader's data -->
```python
df.write.format("excel").option("headerRows", 1).mode("overwrite").save("report")
```

The output is a directory of `.xlsx` files, one per write task, as for the other file formats. There is no `.xls` or
`.xlsm` write.

- `headerRows` is `0` (the default: no header row) or `1`. `dataAddress` is a sheet name only, without a range;
  `sheetIndex` and `operation=listSheets` are refused. `timeZone` gives the wall time a `TIMESTAMP` is written as.
- Numbers, booleans, dates and date-times are written as Excel values. A value Excel cannot hold exactly is written as
  text: integers past 2^53, decimals of more than 15 digits, NaN and Infinity, dates before 1900-03-01 and date-times
  finer than a millisecond. A date or date-time written as text has the form `CAST(... AS STRING)` gives.
- NULL and the empty string have no cell, so both read back as NULL.
- A read takes a sheet's rows and columns from its non-empty cells, so a write refuses a sheet whose last row is all NULL
  or, without a header row, whose first row, first column or last column is all NULL. With a header row, it refuses a
  first or last column that has an empty name and only NULLs, and names that are all empty.
- Rows past a sheet's 1,048,576 go on to further sheets, each with its own header. Text longer than 32,767 characters,
  and binary, nested and interval columns, are refused.
- A workbook is held in memory until it is finished.

## Limits

- A workbook is read whole by one task. What opening it takes is measured on the file first, and that memory, the file's
  bytes and the cells read are reserved from the query's memory before they are held: without room for them the read
  fails with an out-of-memory error.
- A sheet with more than `krishiv.excel.maxCells` non-empty cells fails with an error naming the option. An `.xls`
  workbook is read whole, so there the limit counts the rectangle around the used cells of every sheet, with its empty
  cells, once for the values and once for the formulas. One cell far from the others can make that rectangle large:
  raise the limit if the memory allows it, or save the workbook as `.xlsx`.
- Empty cells between the used ones read as NULL. A read may span at most 100 times `krishiv.excel.maxCells` cells in
  all, so a stray value in a far corner fails with the same error; narrow `dataAddress` to leave it out.
- Before a `.xlsx` or `.xlsm` package is opened, each part is checked against the size its zip directory declares, so a
  crafted file cannot inflate past it, and an archive whose directory can be read in two ways is refused. Encrypted
  (password-protected) workbooks are refused with `KRISHIV_UNSUPPORTED_FEATURE`; a corrupt one fails with
  `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER`.
- `read_files` in SQL reads Excel files only (`format => 'excel'`); other formats are refused.
- Not available yet: streaming a folder of new workbooks,
  `includePhoneticRuns=true`, `.xlsb` and `.ods`.

## Options

Every option is read from `spark.read.option(key, value)`, matched without regard to case. An unknown option is accepted with a warning that names the closest known one; with `krishiv.io.strictOptions=true` it is an error. Where a session setting is named, the option falls back to it when it is not given.

<!-- docs-io:options:begin (cargo xtask docs-io) -->

| Option | Type | Default | Session setting used when the option is not given | Meaning |
|---|---|---|---|---|
| `dataAddress` | string | unset | — | The cells to read: `Sheet1!B3:F200` (a range of a sheet), `B3:F200` (a range of the first sheet) or `Sheet1` (the used cells of a sheet). A sheet name with `!` or `'` is quoted as `'It''s'`. Unset: the used cells of the first sheet. |
| `dateFormat` | string | unset | — | The pattern of DATE values held as text (default: Spark's date grammar). |
| `headerRows` | integer 0 to 1048576 | `0` | — | How many leading rows of the data hold the column names: 0 (names `_c1`, `_c2`, ...) or 1. More than 1 is a Krishiv extension: each column's header cells are joined with `_`. |
| `ignoreMissingSheet` | boolean | `false` | — | Read no rows from a file without the sheet `dataAddress` or `sheetIndex` names, instead of failing. |
| `includePhoneticRuns` | boolean | `false` | — | Only false (the default) is supported: phonetic runs are not read. |
| `krishiv.excel.maxCells` | integer ≥ 1 | `10000000` | — | The most non-empty cells read from one sheet; a larger sheet fails the read instead of using the memory. For .xls the limit counts the rectangles around the used cells of every sheet of the workbook, values and formulas apart and empty cells included, since all of them are read at once. A read may span at most 100 times as many cells when empty ones are counted. |
| `operation` | `readSheet`, `listSheets` | `readSheet` | — | readSheet (the default) reads cells; listSheets reads one row per sheet: sheetIndex BIGINT, sheetName STRING. |
| `sheetIndex` | integer 0 to 65535 | unset | — | Krishiv extension: the sheet to read by its position in the workbook, from 0, when `dataAddress` names no sheet. |
| `timestampNTZFormat` | string | unset | — | The pattern of TIMESTAMP_NTZ values held as text (default: Spark's timestamp grammar). |
| `timeZone` | string | `UTC` | `spark.sql.session.timeZone` | The time zone a TIMESTAMP column reads Excel's zone-less date-times in. |

<!-- docs-io:options:end -->
