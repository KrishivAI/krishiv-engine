---
description: "Where Krishiv behaviour deliberately differs from Spark."
---

<!-- SPDX-License-Identifier: Apache-2.0 -->
# Known differences from Spark

Deliberate, documented divergences of Krishiv's engine from Apache Spark.
Each divergence is listed here next to the code that implements it.

## Error ordering between two raising expressions

When two expressions evaluated for the same row would both raise (for
example an ANSI division by zero in each of two select items), Spark does
not specify which error is raised first. Common-subexpression elimination
(`krishiv-optimizer`'s `cse` pass) evaluates a surely-evaluated
subexpression once in a projection below its operator, so the row raises at
the shared computation rather than at whichever use Spark happened to
evaluate first. When one row would raise from several expressions, the
error reported can differ in class as well as in the blamed expression (for
example `DIVIDE_BY_ZERO` against `ARITHMETIC_OVERFLOW`); a query that raises
in one engine still raises in the other.

## Spark 3.5 error-message parameters follow 4.x

The parameters inside an error message follow Spark 4.x, also for a Spark
3.5 client. For example, `SCHEMA_NOT_FOUND` names the schema with its catalog
(`` `spark_catalog`.`dummy` ``) where Spark 3.5 names it without
(`` `dummy` ``).

The same holds for the Spark 4.0 and 4.1 profiles where the registry has only the
newer shape: `REQUIRES_SINGLE_PART_NAMESPACE` for a function such as
`system.builtin.abs` (a two-part namespace before Spark 4.2) carries the
parameter `identifier` (`` `system`.`builtin` ``, the namespace only), where
Spark 3.5, 4.0 and 4.1 carry `namespace` (`` `system`.`builtin` ``).

The text of a struct type in a message marks a field that is never null, `STRUCT<a: INT NOT NULL>`, as Spark 4.x does.
Spark 3.5 writes `STRUCT<a: INT>`.

`DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` names the parameter by a word, "The first parameter requires", as Spark 4.x
does. Spark 3.5 numbers it, "Parameter 1 requires" (observed on Spark 3.5.9 with `to_char` of a binary).

## Python UDF errors with an older PySpark client

In server mode a Python UDF worker runs the result checks of Spark 4.2.0 with every client version. Where the
client's PySpark (3.5, or an older 4.x) has no error class of that name, the exception keeps its Python type and its
message is the 4.2.0 class name and its parameters. For example, a grouped map that returns the wrong columns raises
`[RESULT_COLUMN_NAMES_MISMATCH]` where Spark 3.5 raises `[RESULT_COLUMNS_MISMATCH_FOR_PANDAS_UDF]`.

## Result cache, reproducible results (Krishiv extensions, off by default)

`krishiv.resultCache.enabled` and `krishiv.deterministicOrder` add behaviour Spark does not have; with
both off (the default) nothing differs. See [result cache](../reference/result-cache.md) for
what is cached, when entries go, and the one staleness the cache accepts (a change made outside the
engine, until the entry expires or `REFRESH TABLE`).

## `EXPLAIN FORMAT JSON`, `EXPLAIN ANALYZE`, `EXPLAIN VERBOSE` (Krishiv extensions)

Spark 4.2 has none of these forms, and its parser rejects each with a syntax error. Krishiv accepts them:
`EXPLAIN FORMAT JSON <statement>` returns the statement's analysis as JSON without running it (see the
[SQL reference](../reference/sql/index.md)); any other `EXPLAIN FORMAT ...` is a syntax error, as in Spark.

## Writers leave a `_krishiv_log` directory

A write to a plain directory records each commit in `<path>/_krishiv_log/` (one `<version>.json` per commit), so that
concurrent writers cannot both take a version and Krishiv readers see only committed files. Spark commits by
writing files under their final names plus `_SUCCESS`. The underscore prefix hides the directory from Krishiv and
Spark readers, but other tools that list the directory see it. `krishiv.sql.files.commitProtocol=NONE` selects
Spark's plain commit for a new directory; a directory that already has a log keeps being written through it, so
do not delete the log from a table you still append to. Every 64 commits the log writes a checkpoint and deletes
the entries and checkpoints older than the checkpoint before it, so once pruning has caught up it holds two
checkpoints and about 128 entries however often the directory is written. One prune deletes at most 1,024 objects
and a delete that fails is left for a later prune, so a log grown by an earlier release, or one whose deletes
failed, holds more until later checkpoints' prunes catch up (0.3.0 and earlier never pruned it, and reads and
writes slowed as it grew; writing to a new directory was the workaround).

Files that another engine or writer adds to such a directory are not read: after `MSCK REPAIR TABLE` or
`ALTER TABLE .. RECOVER PARTITIONS` the new partition is listed by `SHOW PARTITIONS`, but `SELECT` returns none of its
rows. Spark reads them. The read logs one warning with the number of files it left out and the first of them; files
that an unfinished or stopped Krishiv write or overwrite left there are counted too. Write such a table only through Krishiv, or create it with
`krishiv.sql.files.commitProtocol=NONE` so that it has no log.

## An unset `spark.sql.warehouse.dir` has no value

`spark.conf.get` of a Spark SQL config Krishiv does not use answers the default of the session profile's Spark
release, as Spark does. Spark computes the warehouse directory's default from its host (a path under its working
directory); unset, Krishiv answers no value for it (`<undefined>` in `SET`) and keeps managed tables in its own
default warehouse. That default warehouse is temporary: it is deleted when the runtime ends, so managed table
files written under it do not survive a restart. Set `spark.sql.warehouse.dir` when the session is built (it is a
static key) to keep them, and to read it back. On Unix, only the user running Krishiv can open the
default warehouse directory (mode 0700).

The setting keeps the files, not the catalog entry. The session catalog is in memory, so after a restart on the same
warehouse its tables and persistent views are not listed, reading one is `TABLE_OR_VIEW_NOT_FOUND`, and creating a
managed table of the same name again is `LOCATION_ALREADY_EXISTS`. Spark 4.2.0's Connect server and a plain
`SparkSession.builder` do the same. A Spark session with Hive support, which `spark-shell` turns on when the Hive
classes are present, keeps them in its metastore; Krishiv does not.

To get a table back, register its files: `CREATE TABLE t USING parquet LOCATION '<warehouse>/t'`, with the table's
own format. A table of a database other than `default` is under `<warehouse>/<database>.db/`; create the database again first. The table is now
external, so `DROP TABLE` leaves its files. A partitioned table shows no rows until
`MSCK REPAIR TABLE t` recovers its partitions. A view has to be created again.

## Time zone rules newer than Spark's

Krishiv ships one set of time zone rules (IANA 2026f) and uses it under every Spark profile. Spark takes the rules
from its JVM, so they are as old as the JVM it runs on. Where a zone's rules changed in between, a conversion between
an instant and local time differs by one hour from that Spark version. Measured against the Apache Spark images at
the 15th of each month of 2026 and 2027:

| Zones | Spark 4.0.0, 4.1.0 and 4.2.0 images | Krishiv and the Spark 4.3.0 image |
| --- | --- | --- |
| `America/Vancouver`, `Canada/Pacific` | UTC-8 from November to early March | UTC-7 all year, from November 2026 |
| `America/Edmonton`, `America/Inuvik`, `America/Yellowknife`, `Canada/Mountain` | UTC-7 from November to early March | UTC-6 all year, from November 2026 |
| `America/Winnipeg`, `America/Rainy_River`, `Canada/Central` | UTC-6 from November to early March | UTC-5 all year, from November 2026 |
| `Africa/Casablanca`, `Africa/El_Aaiun` | UTC+1 outside Ramadan | UTC+0 from October 2026 |

Krishiv's rules for `America/Havana` and `Cuba` are newer than those of all four images, 4.3.0 included: UTC-4
through the winter of 2026 to 2027, where the images have UTC-5 from November to mid-March.

Every other zone the images know gave the same offsets at those instants. A Spark installation on a newer JVM, or one
whose zone data was updated, has the newer rules too. Instants, and results in `UTC` or a fixed offset, do not depend
on the rules.

The JVM also knows 13 zone ids that are not in the IANA data, `SystemV/AST4` to `SystemV/YST9YDT`. Spark and
Krishiv both accept them.

## Zstandard text files under the Spark 3.5 and 4.0 profiles

CSV, JSON and text reads decompress `.zst` and `.zstd` files from the 4.1 profile on. Under the 3.5 and 4.0 profiles
Krishiv refuses them with `KRISHIV_UNSUPPORTED_FEATURE`: stock Spark 3.5.9 and 4.0.5 fail on `.zst`, and read a
`.zstd` file's compressed bytes as text, which Krishiv does not do. `krishiv.io.text.compressionSuffixes = extended`
(an admin setting) reads both there.

## A compressed text chunk that inflates past 128 MiB

A read of a compressed CSV, JSON or text file fails with `KRISHIV_COMPRESSED_CHUNK_TOO_LARGE` when one 64 KiB chunk
of it inflates to more than 128 MiB that Krishiv would have to hold at once: for Zstandard, one record, or a file
read whole (`multiLine`, `wholetext`); for bzip2, any such chunk. Spark reads such a file. The
limit stops a decompression bomb, and `ignoreCorruptFiles` does not skip the file.

## UTF-16 and other character sets in CSV and JSON

Krishiv reads and writes CSV and JSON as UTF-8, ISO-8859-1 or US-ASCII, and with `multiLine` reads UTF-16, UTF-16LE,
UTF-16BE and UTF-32 files as Spark does (a JSON file that starts with a byte order mark is a corrupt record under
`UTF-16LE` and `UTF-16BE`, and under a named `UTF-8`, as in Spark; without an `encoding`, the JSON reader detects UTF-16 and UTF-32; a UTF-32 value above
U+10FFFF anywhere in such a file makes it a corrupt record, where Spark reads only as far as its buffer). The `encoding` (`charset`) option takes Spark's names: from the 4.0 profile
those seven, in any case, with `INVALID_PARAMETER_VALUE.CHARSET` for a name Spark does not list (`latin1`, `utf8`).
Without `multiLine` a UTF-16 or UTF-32 read fails: for JSON with Spark's message, and for CSV with
`KRISHIV_UNSUPPORTED_FEATURE`, where Spark returns damaged rows. A JSON read in UTF-16LE or UTF-16BE with a `lineSep`
and without `multiLine`, which Spark reads line by line, fails too (with `multiLine` it reads as in Spark), as do
writes in these charsets. Under the 3.5 profile, or with
`spark.sql.legacy.javaCharsets`, the supported charsets are also taken by their Java aliases; Spark takes every Java
charset there, and Krishiv fails on another with `KRISHIV_UNSUPPORTED_FEATURE`. When a CSV read infers its schema and
the first file starts with a UTF-16 byte order mark that the charset does not read, Krishiv logs a warning that names
the file; a read with a schema of its own, and later files, log none.

## A string that fails inside a nested value of a JSON record

A string that Spark's JSON parser cannot read makes the record corrupt, as in Spark: one that is not UTF-8 (read without
an `encoding`), or one with an unescaped control character or an escape that is none. Whether the record keeps the
columns read before the string, or is all null, is as in Spark at any depth, a member of the record itself included,
when the string fails at its last character. Spark reads on inside the object the string failed in, taking that object's
later members as fields of the struct around it, or as columns of the record when their names match; Krishiv returns the
failed column null and does not read members out of their place. In an array a string column reads, Spark may return a
stray `]`; Krishiv returns null. Where Spark keeps part of a struct, map or list column (`[null,3]`), Krishiv returns
the column null. Spark stops reading the record where its converters end, so malformed text after that point (a string
that fails before its last character inside a nested value, a broken literal) leaves the record's columns as read;
Krishiv reads the whole record and returns it null. A string with an encoded surrogate that a column reads, or that also
lacks its closing quote, makes the whole record null, where Spark reads on after the surrogate.

## JSON maps that catch the upgrade error under `timeParserPolicy=EXCEPTION`

Under `spark.sql.legacy.timeParserPolicy=EXCEPTION`, a map whose value raises the upgrade error catches it inside the
value, and Spark's parser stays where the error left it: the converters around the map read on from there. Krishiv
reads on from that point as Spark does when the record is an object read as a struct: a JSON file's record, or
`from_json` into a struct. Three shapes are still read in place and may differ from Spark:

- `from_json` with a target that is not a struct (a top-level map, or an array such as
  `array<struct<m: map<string,struct<d: date>>, x: int>>`). For
  `from_json('[{"m":{"a":{"d":"32/01/2020"}},"x":1}]', ..)` Spark's element struct ends early and the array then
  meets `"x":1` as an element, which fails the record; Krishiv keeps `x`.
- A JSON file whose record is a top-level array of objects: Krishiv reads each element on its own, while Spark's
  parser, left inside one element, reads the following elements from there.
- A map value Spark's moved parser reads with no member name (inside an array): Krishiv fails the map, where Spark
  keeps a null key when a struct between two maps turns the inner failure into a partial result.

## The cause of a malformed `TIMESTAMP_NTZ` in CSV and JSON files

Under `mode=FAILFAST`, Spark names an `INTERNAL_ERROR` as the cause of a text that is not a `TIMESTAMP_NTZ`. Krishiv
fails with the same `MALFORMED_RECORD_IN_PARSING` error without a cause.

## JSON values in a string column

A string column over a JSON object, array or number takes its text as written without an `encoding`, and Jackson's
compact text with one; under the 3.5 profile, or with `spark.sql.json.enableExactStringParsing` off, always the compact
text, as in Spark. A lone surrogate inside such a value, in a string or a member name, is written as its escape
(`\uD83D`) in the compact text, as Spark writes it.

## JSON member names with a lone surrogate before the 4.2 profile

Spark up to 4.1 keeps a lone surrogate (`{"n\ud83dx": 1}`) in a field name as Java holds it; so does Spark 4.2 and later
for an escaped one when the read names an `encoding`. An Arrow name is UTF-8 and cannot hold one, so on those reads only, a field Krishiv
infers from such a name holds a private-use character in its place: U+F0000 for U+D800 through U+F07FF for U+DFFF
(`n\u{F003D}x`), where Spark's name prints as `n?x`. As in Spark, the field is a different field from `n?x`, sorts by
the surrogate's UTF-16 unit, matches only members with the same surrogate (never a field named `?` in a user's schema),
and a map key shows it as `?`. On those reads only (the profiles before 4.2, or an `encoding` set), a member name that holds one
of those private-use characters itself reads as the surrogate it stands for. Every other read keeps such a character
as it is, and leaves a record with a lone surrogate in a name malformed, as Spark 4.2 and later do.

## Delta change data feed reads

`readChangeFeed`, `table_changes` and `table_changes_by_path` follow delta-spark 4.4.1 (and 3.2.0 under the Spark 3.5
profile: see below). Krishiv refuses, by name (`KRISHIV_UNSUPPORTED_FEATURE`), where delta-spark reads:

- `startingVersion`, `startingTimestamp`, `endingVersion` or `endingTimestamp` without `readChangeFeed`, and a
  `readChangeFeed` value other than `true` or `false`.
- The same table read as a feed and as a table, or as two different ranges, in one query; a feed read of a temporary
  table or view; a bare table name that may be the same table as a qualified one read another way.
- An argument of `table_changes` that is not a literal (delta-spark folds constant expressions such as `1 + 1`), and a
  NULL table name.
- A range option whose value is a secret.

`table_changes` takes an `INT`, `BIGINT`, string or `TIMESTAMP` argument; any other literal type is
`DELTA_UNSUPPORTED_EXPRESSION`, as in delta-spark (a bare `TIMESTAMP` literal under `spark.sql.timestampType =
TIMESTAMP_NTZ` is the no-zone type, so it is refused too). A `TIMESTAMP` argument is cut to milliseconds; the special
values `TIMESTAMP'epoch'`, `'now'`, `'today'`, `'yesterday'` and `'tomorrow'` are refused by name. A read of a catalog
table or of ``delta.`path` `` in SQL with both `startingVersion` and `startingTimestamp` (or both ending keys) is
`DELTA_MULTIPLE_CDC_BOUNDARY`; only `spark.read.format("delta").load(path)` takes the version over the timestamp.
Calls and feed reads work inside views (permanent and temporary), CTEs and subquery expressions; a name a `WITH`
defines is no table read.

Under the Spark 3.5 profile (delta-spark 3.2.0) Krishiv gives the delta-spark 4.4.1 answer, so these differ there:
a start version past the latest commit, `startingVersion = latest` and an end timestamp after the latest commit are
errors without a class in 3.2.0 (Krishiv reads them as 4.4.1 does); a negative start version is `DELTA_EMPTY_DIRECTORY`
(Krishiv: `DELTA_LOG_FILE_NOT_FOUND`); a NULL start is `DELTA_UNSUPPORTED_EXPRESSION` and `table_changes(t)` is
`INCORRECT_NUMBER_OF_ARGUMENTS` (Krishiv gives the 4.4.1 answer for both: `DELTA_CDC_READ_NULL_RANGE_BOUNDARY` for a
NULL start). delta-spark
3.2.0 reads in-commit timestamps only under `delta.enableInCommitTimestamps-preview`; Krishiv reads the plain key, so
a timestamp bound on a table with only the preview key resolves against file times.

## `TRUNCATE TABLE ... PARTITION` of a partition outside the table's directory

Spark deletes the files of every matched partition wherever its location points. Krishiv refuses (`KRISHIV_UNSUPPORTED_FEATURE`)
a matched partition whose directory does not resolve to its own path inside the table's directory (a partition added with
`LOCATION` elsewhere, or reached through a link), so a truncate never deletes outside the table. Drop the partition, or
`ALTER TABLE ... PARTITION ... SET LOCATION` it into the table, to truncate.

## A value of a Spark config key that Spark accepts and Krishiv refuses

A Spark key that Krishiv maps to a typed setting is checked when it is set, as Spark checks a registered key
(`SET spark.sql.autoBroadcastJoinThreshold=abc` is `INVALID_CONF_VALUE.TYPE_MISMATCH` in both). What is left
of the difference: a value Spark accepts but Krishiv does not, such as `spark.sql.files.openCostInBytes=-1`
(a size Krishiv holds as unsigned). It fails the `SET` with `KRISHIV_INVALID_CONFIG_VALUE` (SQLSTATE 22023).

## Encryption keys in column names

The key argument of `aes_encrypt`, `aes_decrypt` and `try_aes_decrypt` prints as `***` in column names, plans and
errors, where Spark prints it; the arguments Spark's functions default are not written into the name either. Name the
column with an alias to read it by name.

## Literal arguments that Spark's interpreter answers differently

Spark folds a call with literal arguments through its interpreted path, which differs from its generated code for two
functions. Krishiv gives the generated-code answer, the one Spark returns for the same values read from a column.

- `slice(a, start, length)` with `start + length` past the `INT` range: Spark's folded literal is `[]`; Krishiv returns
  the elements from `start` to the end.
- `levenshtein(a, b, NULL)`: Spark's folded literal is `-1`; Krishiv returns NULL.

## Results that follow 4.0 under the Spark 3.5 profile

- With ANSI off, `smallint(<timestamp>)` and `tinyint(<timestamp>)` are NULL when the epoch seconds do not fit; Spark 3.5
  wraps them (`smallint(TIMESTAMP '2024-01-02 03:04:05')` is `32037`). Spark 4.0 and later return NULL.
- A `DECIMAL(38,0)` value outside the range of the common type, compared with a decimal such as `0.1` (`>=`, `BETWEEN`),
  gives `false`; Spark 3.5 gives NULL with ANSI off and `NUMERIC_VALUE_OUT_OF_RANGE` with ANSI on. Spark 4.0 and later give `false`.

## `version()` has no build hash

`version()` returns the first release of the profile's line (`4.0.0` for every 4.0.x client). Spark returns the running
release and its git hash (`4.0.5 <hash>`).

## Table constraints

Krishiv refuses a `CHECK`, `PRIMARY KEY`, `UNIQUE` or `FOREIGN KEY` on every table, in `CREATE TABLE` and in
`ALTER TABLE`. On a table that is not a Delta table Spark refuses it too, with the same
`UNSUPPORTED_FEATURE.TABLE_OPERATION`. On a Delta table delta-spark accepts `ALTER TABLE ... ADD CONSTRAINT ... CHECK`
and `DROP CONSTRAINT`; Krishiv has neither yet.

When a `CHECK` in `CREATE TABLE` also names an unknown column, is not a boolean or is not deterministic, Spark reports
that first (`UNRESOLVED_COLUMN`, `DATATYPE_MISMATCH`, `NON_DETERMINISTIC_CHECK_CONSTRAINT`); Krishiv does not analyse
the expression and gives the refusal of the constraint.
The table is not created in either engine.

Spark 4.1 takes a constraint in `CREATE TABLE` and drops it without a word: the table is created and nothing checks the
constraint. In the 4.1 profile Krishiv refuses the statement, as Spark 4.2 does, so a table never seems to have a
constraint that it does not have. Only a `CREATE TABLE IF NOT EXISTS` over an existing table still does nothing in that
profile, as in Spark 4.1.

For `ALTER TABLE ... ADD ... CHECK` Spark 4.1 fails without an error class. Krishiv gives
`UNSUPPORTED_FEATURE.TABLE_OPERATION` in that profile too.

## Errors without Spark's position or class

- `INSERT INTO t REPLACE ON <condition> SELECT 1 AS a AS s`, an alias on a query without parentheses, is a syntax
  error in both. Spark 4.2 and 4.3 report it near `ON`, Krishiv near the second `AS`.
- A file the process may not read fails with `KRISHIV_OBJECT_STORE_REQUEST_FAILED` (a `SparkException` over Spark
  Connect). Spark 4.3.0 reports `FAILED_READ_FILE`, saying the file does not exist.
- Over a stored relation whose timestamps are all NULL, `from_utc_timestamp` and `to_utc_timestamp` with a literal
  zone that does not exist give NULL; Spark refuses the zone.
- A timestamp arithmetic overflow carries SQLSTATE `22008`; Spark 4.2.0 and 4.3.0 let a Java exception through, with
  no error class or SQLSTATE.
- With ANSI on, a cast of binary that is not UTF-8 to string fails with `INVALID_UTF8_STRING`; Spark returns the
  bytes. Arrow strings, which Krishiv's columns are, must be UTF-8.
- With ANSI off, the same cast replaces each invalid sequence with U+FFFD; Spark keeps the bytes. Functions of such a
  string (`length`, `hex`, `hash`, `md5`, `concat`, `reverse` and others) therefore give other results than Spark.
- `element_at(array, -2147483648)` fails before Spark 4.3, as in Spark, but with
  `INVALID_ARRAY_INDEX_IN_ELEMENT_AT` instead of Spark's unclassified Java exception.
- On Spark 3.5, comparing an extreme `DECIMAL(38,0)` with a fraction (also through `BETWEEN`) overflows in
  Spark: NULL, or `NUMERIC_VALUE_OUT_OF_RANGE` with ANSI on. Krishiv returns the result of the comparison.
- `skewness`, `kurtosis` and the `regr_*` aggregates can differ from Spark in the last digits of a `DOUBLE`.

## Spark internal errors, reproduced by class

Some statements fail in Spark with `INTERNAL_ERROR` (SQLSTATE `XX000`): a read of a metric view with no aggregate,
`measure()` left outside one, `measure()` of a dimension, a metric view expression over 1,024 characters, and
`SHOW CREATE TABLE ... AS SERDE` of a metric view. Krishiv fails them with the same class, SQLSTATE and the start of
Spark's message; the rest of Spark's text (plan dumps, `ExprId` numbers, Java exception text) is not reproduced.
These errors are not Krishiv bugs: unlike Krishiv's own internal errors, their message is sent to Spark Connect and
Flight SQL clients, and servers log them as a user's error.

## JARs, archives and ORC

- `spark.jars`, `spark.jars.packages`, `spark.jars.excludes`, `spark.jars.ivy` and `spark.archives` set on a session
  warn "has no effect: Krishiv loads no JARs, packages or archives."; Spark loads them.
- `krishiv.connect.sparkProfile` in `start_local` pins the Spark version profile of the local server's base session
  (and so the `spark.sql.ansi.enabled` default); Spark has no such key.

## `DISTRIBUTE BY` under a `LIMIT`, and partition numbers

`DISTRIBUTE BY exprs` (Spark's `RepartitionByExpression`, also under `CLUSTER BY` and `SORT BY ...
DISTRIBUTE BY`) places a hash exchange on the expressions' values, so they are evaluated, and raise,
on every row as Spark's shuffle evaluates them. Two things differ:

- On one worker the exchange runs inside each driver's pipeline, so a `LIMIT` above it stops reading
  once it has its rows, and a value in a batch that was never read is never evaluated:
  `SELECT * FROM (SELECT x FROM t DISTRIBUTE BY CAST(x AS INT)) LIMIT 1` can return a row where
  Spark's shuffle first evaluates every row and raises `CAST_INVALID_INPUT`. Do not count on it to
  skip a bad value. The expressions are evaluated a batch at a time and several batches are read at
  once, so a bad value in any batch that was read raises as in Spark: with the bad value in the last
  row of a one-file Parquet table, a small table raises and a large one can return a row. A
  distributed run's map stage reads every row, so there it always raises as Spark does.
- Rows go to partitions by Krishiv's routing hash, not Spark's `pmod(murmur3(exprs), n)`, so what
  depends on the partition numbers (`spark_partition_id()`) can differ.

Pinned by `crates/krishiv-session/tests/distribute_by_goldens.rs` (`DIFFERENT`), against a Spark
4.2.0 run (3.5, 4.0 and 4.1 not run).

## `repartition(n)`, `coalesce(n)` and the files a write makes

One partition writes one file, as in Spark: `coalesce(1)`, `repartition(1)` and the `COALESCE(1)`, `REPARTITION(1)`
hints, also through the projections, filters, `GROUP BY`, `DISTINCT` and window functions above it. A join or a
grouping set above a one-partition input may write several files, where Spark may write one. Krishiv then runs the whole
pipeline of the write on one thread (Spark computes the input of `repartition(1)` in parallel). A count above 1 is accepted and does not set the number of files, which follows the engine's threads.

## Files with a data column named `_metadata`

Spark keeps the hidden file metadata of such a file under another name, and `metadataColumn("_metadata")`
still finds it. In Krishiv the file then has no metadata column: `_metadata` is the data column, and
`metadataColumn("_metadata")` fails with `CANNOT_RESOLVE_DATAFRAME_COLUMN`.

## Box plots hold every outlier in memory

`df.plot.box` draws at most 1,001 outliers per column, as PySpark's does. Spark keeps only those while it reads the
data; Krishiv collects all outliers of the column first and then takes the largest. A column with very many
outliers needs memory for all of them: filter or sample it before plotting. `boxpoints=False` hides the
outliers in the figure but still collects them, as in PySpark.

## `TABLESAMPLE` rows follow the input's partitions

`TABLESAMPLE (x PERCENT)` and `(BUCKET x OUT OF y)` sample as Spark's `SampleExec` does: each row of
input partition `i` takes one draw of `XORShiftRandom(seed + i)`, in input order, and is kept when it
falls below the fraction. The rows therefore equal Spark's when both engines split the input the same
way, and are otherwise a different Bernoulli sample at the same fraction:

- A session with one compute thread reads `range(0, n)`, `VALUES` and a small file as one partition, as
  Spark's `local[1]` does; `range(a, b, step, n)` is the same `n` slices in both engines at any thread
  count; `UNION ALL` numbers its inputs' partitions one after another, as Spark.
- An in-memory table (registered batches, a cached relation) is one partition per 128 Ki rows
  (`morsel_rows`), even at one thread: a larger one draws from several streams where Spark's
  `local[1]` draws from one.
- A file scan under a sample reads Spark's file partitions (the same split planning:
  `maxPartitionBytes`, `openCostInBytes`, the leaf parallelism) each whole, by one driver, in row order.
  So `REPEATABLE` gives the same rows on every run at any thread count; they equal Spark's when the
  files hold the same rows in the same order and the same sizes (files Krishiv writes differ in size
  from Spark's, which can pack them differently).
- With more threads, `range(0, n)` is cut into one slice per thread (Spark: `defaultParallelism`), so
  the rows differ from a Spark cluster's of another parallelism; the same session repeats them.
- After a join, an aggregate or an exchange the input partition is the driver's, and its rows' order
  depends on scheduling: as in Spark, a sample there is not repeatable.
- Without `REPEATABLE` the seed is a random value in `0..1000`, drawn when the plan is built. One
  DataFrame keeps its seeds across actions (`df.collect()` twice gives the same rows, as a Spark
  Dataset keeps its executed plan); each new statement draws again. Every reference of a `WITH`
  definition holding one samples with its own seed, as Spark's inlined references do.
- Inside a recursive CTE a sample draws from the stream of its iteration's input partition, without
  Spark's per-round partition shift, so its rows there differ from Spark's.
- `TABLESAMPLE SYSTEM (...)` (Spark 4.2's block sampling) is `KRISHIV_UNSUPPORTED_FEATURE`, and a
  `REPEATABLE` seed past `BIGINT` is refused as unsupported where Spark raises an unclassified
  `NumberFormatException`. A sampled plan travels through the plan codec (feature `sample`); a
  worker without that feature refuses it.

Pinned by `crates/krishiv-session/tests/tablesample_goldens.rs` against a Spark 4.2.0 run
(`tests/fixtures/spark-4.2.0/tablesample.json`).

## `histogram_numeric` bins depend on where partial histograms merge

`histogram_numeric(col, nb)` is Spark's `NumericHistogram` (add, merge, trim, the `java.util.Random(31183)`
tie-break, the same serialized partial state). Its bins depend on the order rows are added and on where partial
histograms merge, as Spark's do. The results equal Spark's when both engines split the input the same way, and
can differ by a bin or its counts otherwise:

- A local `VALUES` relation is one partition here; Spark's `local` run splits it into two. Merging two halves
  reproduces Spark's bins, a single pass does not (the 50-row case of `group-by.sql`).
- Krishiv merges at its own points: several drivers per partition, flushes of full partial tables, the adaptive
  bypass of a partial aggregate and spills. A merge of two partial histograms does not combine equal `x` values,
  so a bypassed two-phase aggregate over the rows `(1, 4), (1, 4)` gives two bins `{x: 4, y: 1}` where Spark gives
  one bin `{x: 4, y: 2}`.
- Not covered: `spark.sql.legacy.histogramNumericPropagateInputType=false`, TIME input, window use (refused).

Pinned by `crates/krishiv-session/tests/aggregate_histogram_numeric.rs` and the golden runner (`group-by.sql`).

## `approx_top_k` argument checks and window use

- A constant `k` or `maxItemsTracked` that Spark refuses (`APPROX_TOP_K_NON_POSITIVE_ARG`,
  `APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT`, `APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K`) is refused when
  `approx_top_k` or `approx_top_k_accumulate` is planned. Spark checks it when it builds the first buffer, so over a
  grouped input with no rows (`SELECT approx_top_k(id, 0, 10) FROM range(3) WHERE id > 100 GROUP BY id`) Spark 4.2.0
  answers no rows and Krishiv raises the error. `EXPLAIN` prints a plan on both.
- `approx_top_k(..) OVER (..)` answers in Spark 4.2.0 and is `KRISHIV_UNSUPPORTED_FEATURE` here.

The fixture README (`tests/spark-golden/functions/approx_top_k/README.md`) lists the same gaps.

## `SELECT *` next to `window(..)` or `session_window(..)`

`SELECT *, window(ts, '5 minutes') FROM t` returns the window column once, as Spark does, also with a
`QUALIFY` over a window. Krishiv adds the window column to the input before the star expands, where Spark
expands the star first, so it leaves the added column out of a bare `*`. Three cases differ:

- A table with a column named `window` (or `session_window`) next to a window call fails with
  `AMBIGUOUS_REFERENCE`.
- `SELECT * EXCEPT (window), window(..)` fails with `EXCEPT_OVERLAPPING_COLUMNS` where Spark answers
  `UNRESOLVED_COLUMN`.
- A `*` next to a window call in a `WHERE` or `ORDER BY`, and `struct(*)` next to one, are not pinned against a
  Spark run; the star may include a trailing `window` column.

## `session_window` next to a table column named `__sw_start`

`session_window` adds helper columns named `__sw_start`, `__sw_end`, `__sw_prev` and `__sw_id` to its input. Krishiv
picks names no column of the query spells out, but the columns of a catalog table, a file or Connect read, a view
or a `SELECT *` are not known before binding. A table with a column of one of those names that the query does not
name fails with `AMBIGUOUS_REFERENCE` where Spark returns the sessions. Pinned by
`crates/krishiv-session/tests/time_window_oracle.rs` (`a_catalog_column_named_like_a_helper_is_ambiguous_known_difference`).

## Grouping a `session_window` column

`session_window(..)` merges sessions when `GROUP BY` names it: the call itself, its select item's position or
alias, or `GROUP BY ALL`. Spark also merges when a grouping or `DISTINCT` takes the column from a select list,
a subquery, a CTE or a DataFrame column (`select(session_window(..).alias("w")).groupBy("w")`); Krishiv refuses
those with `KRISHIV_UNSUPPORTED_FEATURE`: write the call in `GROUP BY`. Two cases still differ without an error:
grouping again by the column an aggregate already merged (also `dropDuplicates` on it) groups equal ranges only,
and so does a `struct` field that holds the column.
Also refused, where Spark answers: a constant grouping key beside the session window (`GROUP BY 1, 2` with a
literal select item), and a select item that reads the window's alias (`w.start` next to `session_window(..) AS w`)
grouped by that alias.

Pinned by `crates/krishiv-session/tests/time_window_oracle.rs`.

## `session_window` over a string time column

`session_window(s, '5 minutes')` over a string column returns `start` and `end` as strings, with the
right values. Spark casts the column to `TIMESTAMP` first, so its fields are timestamps. Pinned (ignored) by
`crates/krishiv-session/tests/time_window_oracle.rs`.

## Filters move below only their deterministic prefix

Spark's predicate pushdown moves every deterministic conjunct of a filter below a node it can pass
(`splitConjunctivePredicates(condition).partition(_.deterministic)`), wherever the conjunct stands.
Krishiv moves only the conjuncts before the first nondeterministic one: in `WHERE rand() < 2 AND
x <> 'x'` over a `DISTRIBUTE BY CAST(x AS INT)`, Spark filters `x <> 'x'` before the shuffle and
returns rows, Krishiv keeps it above and raises `CAST_INVALID_INPUT`. Results differ only where a
conjunct after a nondeterministic one would have kept a raising expression from a row. Pinned by
`distribute_by_goldens.rs` (`DIFFERENT`).

## Chained Python UDFs

In `g(f(x))`, Spark runs both Python UDFs in one worker and hands the object `f` returned to `g` as it is. Krishiv
converts it to `f`'s declared return type first and `g` reads it back. A value that does not fit that type (a dict
from a UDF declared `ArrayType`) reaches `g` in Spark and is an error in Krishiv.

## PySpark's `VariantVal`

Krishiv's Python `VariantVal` (`krishiv.sql.variant`) decodes a value as Spark's JVM `Variant` and `VariantUtil` do, so
`toJson` matches SQL `to_json`. PySpark 4.2.0's own `VariantVal` (`pyspark.sql.variant_utils`) is a separate decoder
and differs from it, and so from Krishiv, in these cases (checked on PySpark 4.2.0):

- A UUID (primitive type 20) decodes to a `uuid.UUID` and prints as its text; PySpark raises `MALFORMED_VARIANT`.
- Two values with the same bytes are equal and hash alike; PySpark compares by identity.
- A metadata header with a version other than 1 raises `MALFORMED_VARIANT` even for a primitive value; PySpark reads
  the primitive (`'true'`).
- An unknown primitive type (21 and up) raises `UNKNOWN_PRIMITIVE_TYPE_IN_VARIANT`, as the JVM does; PySpark raises
  `MALFORMED_VARIANT`.
- A double prints as Java does (`1.0E10`, as `to_json`); PySpark prints Python's form (`10000000000.0`). A
  timestamp's fraction drops trailing zeros as `to_json` does (`00:00:01.5`); PySpark prints six digits (`.500000`).
- Errors are `ValueError` whose message starts with the error class; PySpark raises `PySparkValueError` carrying the
  condition.

## `mapInPandas` and `mapInArrow` results unlike the declared schema

With `spark.sql.execution.arrow.pyspark.validateSchema.enabled` set (Spark 4.1 and later), Krishiv checks each
result batch as Spark does and raises `ARROW_TYPE_MISMATCH` with Spark's message. With it off (the default, and on
Spark 3.5 and 4.0, which have no such setting), Spark does not check the result's types and reads the batch as if it
had the declared ones. Krishiv converts a `mapInPandas` column to the declared type where it can (as PySpark's worker does) and refuses a `mapInArrow` column of another type; the error depends on where the UDF runs:

- **Server mode (the Python worker pool).** `PYTHON_EXCEPTION` ("The Python worker returned an invalid result"),
  also for a null in a column declared non-nullable. `mapInPandas` converts each column to its declared type as the
  embedded runtime does (a `long` column declared `int` is returned as `int`); a `mapInArrow` column of another
  type is refused, as written.
- **Embedded (`krishiv.session()`).** A `mapInArrow` column of another type is `KRISHIV_INVALID_ARROW_DATA`
  (SQLSTATE 22000), which names the returned and the declared type. `mapInPandas` converts each column to its
  declared type as PySpark's worker does (a `long` column declared `int` is returned as `int`) and raises
  `PYTHON_EXCEPTION` with the conversion's traceback when it cannot (a `long` column declared `string`). A null in
  a column declared `NOT NULL` fails with `PYTHON_EXCEPTION`: see the last paragraph of
  [Several grouped-aggregate pandas UDFs in one `agg`](#several-grouped-aggregate-pandas-udfs-in-one-agg).

A `mapInArrow` result with more columns than declared is refused by the server too (Spark reads the declared columns
and ignores the rest when the setting is off, as the embedded runtime does; with it on, all raise
`ARROW_TYPE_MISMATCH`). Krishiv does not know the client's Spark version here, so the setting is honoured whatever
the version: under a Spark 3.5 or 4.0 client, which has no such setting, setting it still turns the check on.

## `arrow_udf` results that are not a `pyarrow.Array`

Spark 4.2.1 hands a scalar `arrow_udf`'s result straight to `pyarrow.RecordBatch.from_arrays`, which builds an
array from a sized sequence (a `range`, a `list` subclass); a generator has no length and fails there too.
Krishiv builds one only from an exact `list`, `tuple`, numpy array or pandas Series (no subclass of them), so that
no other type's own Arrow export runs in the worker; any other result is `UDF_RETURN_TYPE`. Return `list(result)` or a `pyarrow.Array` to keep both engines
alike.

## Python UDF workers per session (server mode)

In server mode each running Python relation UDF (`mapInPandas`, `applyInPandas`, a `pandas_udf` aggregate, ...)
holds one of its session's `krishiv.python.worker.maxPerSession` workers for as long as the operator runs, and one
worker is kept for scalar Python UDFs. An operator that needs more workers at once than that leaves (for example
nine `pandas_udf` aggregates in one `agg` with the default of 8) fails with `KRISHIV_PYTHON_WORKER_LIMIT`; with the
setting at 1, a scalar Python UDF call while a relation UDF of the same session runs (in any query) fails the same
way. All sessions' relation UDFs together hold at most `krishiv.python.worker.maxTotal` minus one workers; one
waits for another to finish when they would hold more, in arrival order. Spark runs such calls in one worker and has no such limit.

A scalar iterator UDF (`pandas_udf` or `arrow_udf` with `Iterator` hints) and a Python UDF over a window hold a
worker the same way, one per UDF of the operator.

A Python UDF over a window keeps each window partition's input rows in memory until the partition's values come
back from the worker; Spark queues them in a buffer that spills to disk. A partition larger than the query's memory
fails with the memory pool's error in Krishiv where Spark finishes.

A scalar iterator UDF runs one Python iterator per driver of the operator, not one per Spark partition, so a UDF
that keeps state across its iterator (a running total, a call count) sees other batch boundaries than in Spark. The
operator also reads all its input and keeps all its output before the next operator reads any, so a `LIMIT` above
it does not stop it early.

## Named arguments of a Python UDF under the Spark 3.5 profile

`SELECT f(a => k)` on a registered Python UDF fails with `NAMED_PARAMETERS_NOT_SUPPORTED` when the query is analyzed.
Spark 3.5.9 accepts the query and then fails every such call at run time with `INTERNAL_ERROR` ("Cannot evaluate
expression"). From Spark 4.0 on, both engines pass the arguments by name.

## Python UDF calls over Spark Connect

A grouped-aggregate UDF with `Iterator` hints over a window fails with `KRISHIV_UNSUPPORTED_FEATURE`. Spark 4.2.0 cannot
run it either and fails with `INTERNAL_ERROR`.

## Python artifacts in server mode

The Spark Connect server hands a session's pyfiles and archives (`addArtifacts(..., pyfile=True)`, `archive=True`)
to its UDF workers.

Pyfiles go on the workers' `sys.path`, as in Spark: the files directory, then each zip or egg. Archives (zip, jar,
tar, tar.gz, tgz) are unpacked into the same files directory under their `#alias`, or else their file name, as
Spark's executor does; an archive's own directory is not on `sys.path` (as in Spark, its packages import as
`alias.pkg`), and each entry of the files directory is reachable by a path relative to the worker's working
directory (`./alias/...`), as in Spark. Two differences remain. The working directory is the worker's own writable
directory, where the entries are links to a read-only directory of the server, so code cannot write into an
unpacked archive. Spark takes any alias (a fragment like `../x` unpacks outside its directory) and lets a second
archive of one alias replace the first; Krishiv refuses an empty, hidden (`.`, `..`), over-long (more than 255
bytes) or `/`-containing alias with `INVALID_ARTIFACT_PATH`, and two artifacts of one name with
`ARTIFACT_ALREADY_EXISTS`. A tar member that is a link leaving its archive's directory, a device file, or artifacts
past the server's size limit fail the session's UDF calls with `KRISHIV_PYTHON_ARTIFACT_REFUSED`.

## Python table functions (UDTFs)

A Spark Connect client registers and calls Python UDTFs (`spark.udtf.register`, or a `@udtf` object called on columns). The
embedded `krishiv` Python package has no `udtf`, `arrow_udtf` or `spark.udtf` yet, so its `DataFrame.asTable`
raises `KRISHIV_UNSUPPORTED_FEATURE`. `df.asTable()` as an argument over Connect raises the same; use SQL's `TABLE(..)`.

Registered Python UDTFs (`@udtf`, `@udtf(useArrow=True)`, `@arrow_udtf`) run on the server's worker pool from SQL (`FROM f(..)`,
`TABLE(t)` arguments with `PARTITION BY` / `ORDER BY` / `WITH SINGLE PARTITION`, `LATERAL f(..)`), with `analyze` at
analysis time. They match PySpark 4.2.0's answers (`python/tests/pyspark_udf/udtf/goldens.json`) except:

- A UDTF over an input without rows (a `TABLE` argument over an empty relation without `PARTITION BY`, or a
  `LATERAL` call over an empty left side) whose class has a `terminate` method: Spark 4.2.0 fails with a JVM
  `NullPointerException` (`EvalPythonUDTFExec` joins `terminate`'s rows with an input row that never came). Krishiv
  starts no UDTF instance for such an input and returns no rows, as Spark does for `PARTITION BY` over an empty
  relation.
- A `@udtf` without Arrow (eval type 300) converts its rows as Spark's JVM does (`EvaluatePython.makeFromJava`: a
  value of another type than the declared one is NULL, an integer is cut to the column's width, a string column
  takes any value's text), but where Spark shows a JVM object's own `toString` in a string column (`[B@...` for
  `bytes`, `java.util.GregorianCalendar[...]` for a `date`), Krishiv shows the value's Python `str`; and a `Row`
  inside a result row, which Spark's JVM fails to unpickle (`PickleException`), is NULL in the column.
- A `cogroup(...).applyInPandas` / `applyInArrow` whose two sides group on keys of different Spark types (`int` against
  `bigint`) is refused with `KRISHIV_UNSUPPORTED_FEATURE`; the keys must have one type.
- An `@arrow_udtf` (302) result with a NULL in a column declared `NOT NULL`: Spark 4.2.0's JVM fails reading the
  batch (`IllegalStateException`, no error class); Krishiv refuses it as a result unlike the declared schema
  (`PYTHON_EXCEPTION`).
- A constant argument the analyzer does not fold (`array(1, 2)`) reaches `analyze` as no constant (`value` is
  `None`, `isConstantExpression` false); Spark folds it.
- `analyze`'s result is limited to 64 MiB (as the worker encodes it, the pickled `AnalyzeResult` as hex); a larger
  one fails the call with `TABLE_VALUED_FUNCTION_FAILED_TO_ANALYZE_IN_PYTHON`. Spark sets no limit.
- A constant `BINARY` argument reaches `analyze` as `bytes`, Spark's default
  (`spark.sql.execution.pyspark.binaryAsBytes=true`); the setting is not read, so its `false` (`bytearray`) is not
  available.
- `LEFT JOIN LATERAL f(..) ON cond` (and `USING` or `NATURAL`) with a Python UDTF `f` is refused
  (`KRISHIV_UNSUPPORTED_FEATURE`) until its rows are checked against a Spark run; an inner `JOIN LATERAL f(..) ON
  cond` runs as Spark runs it, and `LEFT JOIN LATERAL f(..)` without a condition gives Spark's rows (those of the
  inner join).

## A padded Parquet `BYTE_ARRAY` decimal read as `binary`

A decimal stored as a Parquet `BYTE_ARRAY` in a non-minimal form (extra leading sign bytes) and read as `binary` loses
those padding bytes: Krishiv returns the minimal form, Spark keeps the stored bytes, and neither raises. Minimally
encoded `BYTE_ARRAY` decimals and `FIXED_LEN_BYTE_ARRAY` decimals read as their stored bytes, as in Spark.

## `VARIANT` inputs to Python functions

Spark passes a `VARIANT` to a Python function as a `VariantVal`. Krishiv does this for scalar Python UDFs, also the
pandas and Arrow ones. It refuses a `VARIANT`, also inside arrays, structs and maps, with
`KRISHIV_UNSUPPORTED_FEATURE` as the input of a UDTF, of a map, grouped, cogrouped, aggregate or window function and
of a Python data source write. Pass `to_json(v)` to these and parse the text there.

An `arrow_udf`, and any other scalar function handed `pyarrow` arrays, gets a `VARIANT` as a struct with the fields
`metadata` then `value`; Spark's order is `value` then `metadata`. Read the fields by name, and build a result in the
order the argument has. `VariantVal` arguments and results (plain and pandas UDFs) match Spark.

## Dynamic partition pruning in cut plans

Spark prunes partitions by dynamic partition pruning before it lists files, so a conjunct that may raise (a variant
extraction with a cast, for example) is never evaluated on a pruned partition. Krishiv does the same when the join that
builds the filter is in the scan's plan fragment. In a plan cut into fragments, a filter built in another fragment does
not count as such pruning: the scan reads the partitions, so the query can raise where Spark returns rows. It never
drops rows or returns different ones.

## Parquet `VARIANT` annotation settings

Krishiv follows Spark 4.1 and later for the Parquet `VARIANT(1)` annotation: writes annotate every variant group
(`spark.sql.parquet.variant.annotateLogicalType.enabled`, off under the 4.0 profile, whose readers cannot open an
annotated file), and a read that asks for anything but a `variant` over an annotated group fails with
`FAILED_READ_FILE.NO_HINT` unless `spark.sql.parquet.ignoreVariantAnnotation` is set. Where Krishiv differs:

- Spark 4.0 accepts any text for either key at `SET` (they are not its settings); Krishiv refuses a value that is not
  a boolean under every profile.
- `spark.sql.variant.forceShreddingSchemaForTest` applies to every VARIANT column of a write and to nothing else.
  Spark 4.1 to 4.3 zip the table's columns with the fields of the shredding schema, so a write of more than a few
  columns fails or loses columns there; Krishiv writes all of them.
- With `ignoreVariantAnnotation` on, a struct read of a **shredded** variant column gives the variant's bytes rebuilt
  from `value` and `typed_value`; Spark returns the stored `value` column as it is (null where `typed_value` holds the
  value).
- A `string` read of a variant group with no annotation, or of an annotated one with `ignoreVariantAnnotation` on,
  fails in Spark with an internal `ClassCastException` or `NullPointerException`; Krishiv fails with
  `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`.
- An `array` or `map` read of a variant group (no annotation, or annotated with `ignoreVariantAnnotation` on) fails in
  Spark with an internal `ClassCastException`, `NullPointerException` or `AssertionError`; Krishiv fails with
  `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH`. An `array` of structs over an annotated group with the key off
  fails in Spark with an internal `AssertionError`; Krishiv fails with `_LEGACY_ERROR_TEMP_3071`, as Spark does for an
  `array` of binary or a `map` there.
- In the `_LEGACY_ERROR_TEMP_3071` message, a read-schema field missing from the file whose type is a variant is left out
  of the printed group; Spark prints it as its Parquet form.

## Bytes of a shredded `VARIANT` read back

A variant read from a shredded Parquet file (plain Parquet, Delta or Iceberg) is rebuilt from `value` and
`typed_value` with a new metadata dictionary, and integers at their smallest width. It is the same value as Spark's
(the same `to_json`, the same types), but its bytes can differ: Spark keeps the file's dictionary, so the field ids
differ where the order of keys does. The bytes show only where a client sees them, such as PySpark's `VariantVal`
(`value`, `metadata`).

## Shredded Iceberg `VARIANT` writes

Krishiv shreds a `VARIANT` column of an Iceberg table when the table property `write.parquet.shred-variants` is
true, inferring the schema from the first `write.parquet.variant-inference-buffer-size` rows as Iceberg 1.12 does.
It differs from Spark with Iceberg 1.12 in these points (only the second changes what is read back):

- the write option `shred-variants` and the session setting `spark.sql.iceberg.shred-variants` are not read, nor
  are the write option and session setting for the inference buffer size;
- a number narrower than its shredded column (an `int8` in a column inferred as `int64`) is widened into
  `typed_value` and reads back with the column's type; Iceberg keeps it as it is in `value`;
- time, UUID and nanosecond timestamp fields stay unshredded;
- the rows inferred from also end after the one that takes them past 64 MiB, so fewer rows than the buffer size may
  be read;
- the files carry no bounds for shredded fields.

## Variant fields read in the scan, and which partitions raise

With `spark.sql.variant.pushVariantIntoScan` on, a strict `variant_get` or cast of a Parquet variant runs in the scan,
so it raises on every row of every file the scan reads, as in Spark 4.1 and later. Which files a scan reads under a
join follows Spark's dynamic partition pruning, with these differences:

- Krishiv prunes partitions dynamically for such a scan only when the other side of the join is broadcast by a
  `BROADCAST` hint on that side alone. Spark also prunes when it broadcasts the side by its size estimate, so where
  Spark's estimate chooses a broadcast, Krishiv reads, and raises on, partitions Spark skips.
- A distributed (cut) plan does not prune such a scan dynamically at all.
- The extraction moves into the scan only for queries planned through a session (SQL, DataFrames, Spark Connect);
  a plan optimized without session settings keeps it above the scan.
- With the setting off, `variant_get` runs in the projection. When several strict extractions of one `SELECT` fail on
  different rows, Spark raises the first failing row's error; Krishiv evaluates one expression over a batch at a time
  and raises the first failing expression's, so the error class is the same and the value it names can differ. With
  the setting on, both raise the first failing variant column's error.

## `schema_of_variant` with `spark.sql.caseSensitive=true`

Spark's `schema_of_variant` merges two objects of the same size whose sorted field names match under the session's
name resolver (`findTypeForComplex`), keeping the first object's names: `[{"A":1},{"a":2}]` is
`ARRAY<OBJECT<A: BIGINT>>` with the default `spark.sql.caseSensitive=false`, and Krishiv gives the same. The function
does not read the setting: with it on, Spark keeps both spellings (`ARRAY<OBJECT<A: BIGINT, a: BIGINT>>`) and Krishiv
still merges them.

## `PIVOT` cases Spark answers from undefined state are refused

When every aggregate of a `PIVOT` has a numeric, boolean or decimal type, Spark takes its `PivotFirst` path and
Krishiv reproduces it, including Spark's slot map (a NaN value never matches, `0.0` and `-0.0` are one value).
Repeated pivot values depend on the version: under Spark 4.2 and earlier they raise `INVALID_ARRAY_INDEX` with ANSI
on and leave NULL cells with ANSI off; under 4.3 (the default) every output reads its own value's slot, so repeated
values give equal cells and nothing is raised. A few cases fail with `KRISHIV_UNSUPPORTED_FEATURE` instead of
returning a result:

- repeated pivot values with ANSI off and several aggregates under 4.2 and earlier: Spark writes the repeated
  value's result into the next aggregate's cells. This refusal is Krishiv's choice under 4.3 until a 4.3.0 golden
  for the case exists;
- several pivot values of a type the analyzer does not evaluate (timestamp, interval, time) when one of them is not
  a literal of the pivot column's type, for example `IN (TIMESTAMP'2020-01-01 00:00:00', '2021-01-01 00:00:00')`:
  Krishiv cannot tell whether two of them are the same value, which decides Spark's result;
- a collated pivot column with Spark 4.0 or 4.1 compatibility: those versions match the values by their bytes,
  not by the collation;
- a NULL pivot value for a binary or collated pivot column: Spark 4.2 compares it with the other values in a sorted
  map (and fails), earlier versions look it up in a hash map.

## `spark.sql` with arguments or DataFrames

- A parameter value (`args=`) is written into the SQL text as a literal, so a value that is not a literal or an
  `array`, `map` or `struct` constructor of literals is `INVALID_SQL_ARG`, as in Spark; a constructor's value must be
  of a type a literal's SQL text carries.
- DataFrame arguments (`spark.sql("... {t}", t=df)`) work in queries. Over Spark Connect, a command over one
  (`CREATE TEMPORARY VIEW v AS SELECT * FROM {t}`) is refused, where Spark runs it; the `krishiv` package runs it. A
  permanent view over one is refused in both (`INVALID_TEMP_OBJ_REFERENCE`: the argument is a temporary view).
- With `spark.sql.parser.escapedStringLiterals=true`, a string argument that holds `${` is refused
  (`KRISHIV_UNSUPPORTED_FEATURE`), also for Connect `args=` and `EXECUTE IMMEDIATE ... USING`; Spark accepts it.
- A typed literal argument is one of `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ` or `TIME`; an ANSI
  year-month or day-time interval (`INTERVAL '3' DAY`) is bound as its SQL text; a calendar interval argument is
  `INVALID_SQL_ARG`, where Spark binds it.
- `F.expr("...")` in the embedded `krishiv` package reads the string when it is called, with the `${...}`
  substitution and parser settings of the active session at that moment; Spark reads it when a query uses the column,
  with the settings of the session that runs the query. A setting changed in between, or a column built under one
  session and used in another, gives a different value.

## `createDataFrame` inputs in Python

The embedded Python package checks and converts rows as classic PySpark does, which differs from the Spark Connect
client in three places:

- A list of scalar values or a string with no schema (`createDataFrame([1, 2, 3])`) raises
  `CANNOT_INFER_SCHEMA_FOR_TYPE`; the Connect client makes one column of it. Pass a schema (`"int"`) or rows.
- An `int` for a `DOUBLE` field raises `FIELD_DATA_TYPE_UNACCEPTABLE_WITH_NAME`, and is NULL with
  `verifySchema=False`; the Connect client converts it.
- A NumPy `datetime64` or `timedelta64` array in seconds, milliseconds or nanoseconds is accepted, its values
  truncated to microseconds; Spark takes only microseconds (and days for dates) and fails for these units. NumPy
  datetimes are `timestamp_ntz`, as in Spark.

An Arrow producer other than a `pyarrow.Table` (a Polars result, categorical columns included) is accepted and its
columns are matched to an explicit schema by position; PySpark does not read such objects as Arrow data.

## SQL functions over `TIME` with `spark.sql.timeType.enabled` off

With the setting off, Spark 4.3.0 creates a SQL function that takes a `TIME` parameter (`f(x TIME) RETURNS INT`) or
returns a table with a `TIME` column (`RETURNS TABLE(x TIME)`) and refuses only a call of it. Krishiv refuses the
`CREATE` already, with the same class (`UNSUPPORTED_TIME_TYPE`). Both refuse before any value is read, so no query that
succeeds in Spark gives another answer here. Since no function exists afterwards, a later call fails with
`UNRESOLVED_ROUTINE` (`UNRESOLVABLE_TABLE_VALUED_FUNCTION` for the table form) where Spark's is
`UNSUPPORTED_TIME_TYPE`, and `DROP TEMPORARY FUNCTION` without `IF EXISTS` fails with `ROUTINE_NOT_FOUND` where Spark's
succeeds; a script ported from Spark that drops such a function should say `IF EXISTS`. A function created while the
setting was on is refused at the call, as in Spark. Pinned by `crates/krishiv-session/tests/time_gate_off.rs`.

## `describe`, `summary`, `freqItems` and sampling in Python

- `describe`, `summary` and `freqItems` evaluate when called and return a local DataFrame (a snapshot: it is not
  re-evaluated if the source changes); Spark builds a lazy plan. The values, formats and errors are Spark's. Over
  Spark Connect, `describe`, `summary` and `crosstab` run when the server prepares a plan that holds them, so each
  action (and each schema request) runs their aggregates again. `describe` or `summary` of a column named `summary`,
  and a `crosstab` whose value of the second column is `<col1>_<col2>`, are refused: the result would name two
  columns alike, which a local result cannot yet. A `crosstab` result is built in the server's memory, so one of
  more than 10,000,000 cells (rows times one more than its count columns), or of more than 100,000 count columns
  whatever `spark.sql.pivotMaxValues` says, is `KRISHIV_UNSUPPORTED_FEATURE`. A percentile written as hexadecimal
  floating-point text (`0x1p2%`) is not recognized.
  `describe`/`summary` run one engine aggregate. A percentile is the engine's `percentile_approx` with Spark's accuracy
  of 10000, which is the exact nearest rank up to 10000 rows.
- `freqItems` reads each column into the Python driver and runs Spark's counting algorithm one row at a time, so it
  costs O(rows) single-threaded Python work per column and fails with `KRISHIV_UNSUPPORTED_FEATURE` past 10,000,000
  rows. It is exact on one partition; the order of the items is not Spark's hash order. An engine aggregate is the
  follow-up.
- `approxQuantile` runs one `percentile_approx` per column and probability (the engine takes no array of
  percentages): with `relativeError=0` each one buffers the whole column, so k probabilities use k times its memory.
  With `relativeError` above 0 the result may differ from Spark's Greenwald-Khanna summary in the last rank;
  `relativeError=0` is exact. An empty `probabilities` raises `CANNOT_BE_EMPTY` (Spark fails with a
  `NullPointerException`).
- Over Spark Connect, `randomSplit` and `sample` with replacement are not supported yet and fail with
  `KRISHIV_UNSUPPORTED_FEATURE`. The rest of this list about `randomSplit` is the embedded Python API.
- `sample`, `randomSplit` and `sampleBy` draw one number per row from Spark's `XORShiftRandom` (`rand(seed)`, seeded
  with `seed + partition`) and keep the rows Spark keeps only when the partitions and the order of the rows inside
  them are Spark's. Krishiv ignores `numSlices` (`spark.range(0, 20, 1, 4)` is one partition), reads a `union` as one
  stream rather than one partition per input, and cannot match Spark after a shuffle (`repartition`) or on a file
  split Spark divides differently; then a sample holds different rows and a different number of them. Only the
  expected fraction holds. `randomSplit` sorts each partition by its scalar columns; Spark 4.2 also sorts array and struct columns whose
  children are orderable, so inputs with equal scalar keys and different array or struct values can split
  differently. Its splits stay disjoint and complete for the same input.
- `sampleBy` finds a stratum by type, as Spark's typed map does: a string column matches only string keys and a
  numeric column only numbers.
- `df.sample(0.3, seed=1)`: PySpark (3.5 to 4.2) drops the seed of this call form and samples at random. Krishiv
  honours it, so the result is deterministic.
- `sample(withReplacement=True, ...)` fails with `KRISHIV_UNSUPPORTED_FEATURE`: Spark draws each row's copies from a
  Poisson distribution (commons-math `Well19937c`) seeded per partition, which is not reproduced, and a different
  multiset of rows would be a silent difference. The Rust `DataFrame::sample` is not implemented either (no sample plan
  node: the Python layer filters on `rand`), and a Spark Connect `Sample` is not served yet.
- `GroupedData.pivot`: `count("*")` raises `INVALID_USAGE_OF_STAR_OR_REGEX` as Spark's DataFrame pivot does (SQL's
  `PIVOT` clause accepts it). A grouping key that is not a plain or aliased column cannot be pivoted beside an
  aggregate that reads a key of the same name (`KRISHIV_UNSUPPORTED_FEATURE`). A pivot's aggregate errors are raised by `agg`.
  An explicit `values=[]` gives no pivot columns, as classic PySpark does; the values are discovered only when `values` is omitted.

## Inferred join filters differ from Spark's
Spark's `InferFiltersFromConstraints` adds filters to the inputs of a join from the join condition and the filters
below it. Krishiv adds the same `isnotnull` on nullable join keys, and moves comparisons with a literal, literal `IN`
lists and `isnotnull` across `=` keys of one type, on the sides Spark filters. It never substitutes a column into
another expression, so:
- `EXPLAIN` lacks the filters Spark derives that way: `a + 1 > 5` from `b + 1 > 5` and `a = b`, `(a = 1 OR a = 2)`,
  `isnull(a)`, `StartsWith`/`LIKE`, cast forms such as `cast(a AS STRING) = '5'`, and equalities of two columns
  of one side;
- Spark also adds `isnotnull(c)` beside any filter whose own predicate rejects a null `c` (`c = 'x'` becomes
  `isnotnull(c) AND c = 'x'`), at joins or not; Krishiv adds `isnotnull` only for join keys (TPC-H: 51 of Spark's
  162 inferred `isnotnull` are of this kind);
- Spark adds `isnotnull` for every column a null-rejecting join condition reads (`l_quantity < 0.2 * avg(..)`) and
  for a key equality common to every branch of an `OR`; Krishiv only for top-level `=` keys;
- a join key's `isnotnull` is not pushed into a subtree that another part of the query reads too (TPC-H q15's
  `revenue0`, read by the join and by the `max` subquery): the filter would make the two reads differ, and they
  could no longer be computed once;
- such a filter can raise in Spark (a cast or arithmetic under ANSI) on rows the query's own predicates never
  evaluate; Krishiv does not raise there.

Krishiv also infers at the semi and anti joins that `IN`/`EXISTS`/`NOT EXISTS` subqueries become (TPC-H q04, q20,
q22: `isnotnull` on their keys); Spark rewrites those subqueries after its inference and adds none there. A null key
never matches, so these filters drop only rows the join drops.

The rows returned are the same.

## A multi-table `INSERT` that fails while it runs keeps the clauses written before

`FROM source INSERT INTO a SELECT ... INSERT INTO b SELECT ...` writes each clause's rows of the shared source. Every
clause is resolved and checked first, so a missing table, an unknown column or a column count mismatch in any clause
writes nothing, as in Spark. A failure while one of the clauses runs (a cast of a malformed value under ANSI, say)
leaves the clauses written before it in both engines: Spark 4.3.0 also keeps them (checked with Parquet tables, in
two, three and reversed clause orders), so this is the same behaviour, not a difference. Neither engine undoes them.

## Correlated subqueries with `spark.sql.optimizer.decorrelateInnerQuery.enabled` off

With inner-query decorrelation off, Spark refuses some shapes of correlated subquery that it answers with the framework
on (it still answers simple ones). Krishiv reads the setting only for the nested count-bug shape (a correlated global
aggregate below another operator, as in `SELECT (SELECT sum(c) FROM (SELECT count(*) c FROM t2 WHERE t1.a = t2.b)) FROM t1`),
which stays refused with `KRISHIV_UNSUPPORTED_FEATURE`, as it does under `spark.sql.legacy.scalarSubqueryCountBugBehavior`
and `spark.sql.optimizer.decorrelateSubqueryLegacyIncorrectCountHandling.enabled`. Every other correlated shape is answered
as with the setting on, including those Spark would refuse with an analysis error.

## SQL scripting

The interpreter follows Spark 4.2.0 (`tests/spark-golden/v4.2.0/scripting`) except for these:

- A `FOR` loop runs its query to the end and holds the rows in memory for the loop (Spark reads them lazily). A script's rows are limited by memory only: `UNABLE_TO_ACQUIRE_MEMORY`.
- A handler declared inside an `IF` body, and a `DECLARE ... CONDITION` after a handler, fail with the intended error classes (`INVALID_HANDLER_DECLARATION.WRONG_PLACE_OF_DECLARATION`, `INVALID_ERROR_CONDITION_DECLARATION.NOT_AT_START_OF_COMPOUND_STATEMENT`) where Spark 4.2 crashes with a Java `NoSuchElementException`.
- An unaliased output column over a local variable is named from the expression as written, not with Spark's random scope id.
- `KRISHIV_*` errors, `OPERATION_CANCELED` and internal errors are never caught by a handler. Cancelling or timing out a script (`krishiv.query.maxExecutionTime`) ends the whole script, between statements too.
- Locals, labels and `FOR` columns are lower-cased whatever `spark.sql.caseSensitive` says.

## SQL function bodies and the ANSI mode they were created under

A SQL function, scalar or table, evaluates in the `spark.sql.ansi.enabled` mode of its `CREATE`, as Spark does: the body's arithmetic, casts and functions follow the creation mode, while the arguments keep the caller's. Where Krishiv differs:

- A table function's body is pinned in its projections and filters only. Joins, grouping and aggregate arguments, and sort keys inside the body follow the caller's mode (`SELECT max(1 / x)` as a body raises or not by the caller's setting).
- An aggregate or window call in a scalar function argument reads its operator's mode.
- Only `spark.sql.ansi.enabled` is captured; Spark captures every SQL configuration.

## `EXPLAIN` of a cached relation

Krishiv names a cached scan and shows the cached plan under `InMemoryRelation` as Spark does, with two
differences in the details. The formatted form's `Arguments:` of `InMemoryRelation` does not end with the
cached plan's output ordering (`[a#1 ASC NULLS FIRST]`), and a second read of one cache repeats the
relation's column ids of the first, where Spark shows fresh ones.

## The relation cache is per session

Spark's `CacheManager` lives in the `SharedState` of a `SparkContext` (believed shared by every session of it, not
yet confirmed against a Spark run): a frame cached in one session reads as cached, and is reused, in another.
Krishiv keeps `cache()` / `persist()` registrations and their data per session, because each session can have its own memory pool (`krishiv.session.memoryLimit`) and a shared
entry would charge one tenant for another's cache. `isCached` and `storageLevel` in one session do not see a
`cache()` made in another, and closing a session drops its entries (memory and spill files). Invalidation does
cross sessions: a write or `REFRESH TABLE` in one session drops what every session cached over the table, as in
Spark. This may change with multi-tenant resource groups.

Storage levels: `_2`/`_3` replication and `OFF_HEAP` are accepted and reported as asked, but one copy is kept, in
the engine's memory or one local spill file. Spilled and `DISK_ONLY` entries are scratch data in the spill
directory (`krishiv.spill.*`), deleted with the entry or at the next start after a crash.

A temporary view over a file read (`spark.read.parquet(p).createOrReplaceTempView("x")`) lists its files again
at every query, so files added later show up. When the frame was persisted before the view was made, the view
keeps the frame's plan instead and reads the cached rows, as in Spark. A view made before `persist()` is not
matched to the entry: queries over it read the files (same rows, no cache), where Spark reads the cache.

## Writes into temporary views

`INSERT INTO` and `INSERT OVERWRITE` write into a temporary view over files, as in Spark: one made with
`CREATE TEMPORARY VIEW v USING parquet OPTIONS (path '..')`, or `spark.read.parquet(p).createOrReplaceTempView("v")`.
Parquet, ORC, CSV, JSON and text are written. The view must read exactly one folder, and a view over a query, a table or
any other DataFrame is refused as in Spark. The differences:

- **`DELETE` on a view that is not one whole table.** For a view of files, or one with a filter, a join or other
  columns than the table's, Spark 4.2 fails with an internal error; Krishiv refuses it with
  `EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE`.
- **`INSERT INTO v AS t REPLACE ON` a view over a DataFrame.** Spark 4.2 reports the target's alias as an unresolved
  column; Krishiv reports `UNSUPPORTED_INSERT.RDD_BASED`, as Spark does for `REPLACE USING`.
- **Error classes under the 3.5 and 4.1 profiles.** Where Spark 3.5 or 4.1 has only a `_LEGACY_ERROR_TEMP_*` class for
  one of these refusals, Krishiv raises the class of Spark 4.2.
- **Views `USING` Delta, Iceberg, Avro, JDBC or an SDK connector** are not written.
- **`CREATE GLOBAL TEMPORARY VIEW .. USING`** needs a `path`, and is refused for Delta.
- **An unknown column in `UPDATE`, `DELETE` or `MERGE` on a view.** Krishiv refuses the statement before it resolves its
  columns, with the error it gives for known columns (`UNSUPPORTED_FEATURE.TABLE_OPERATION`, or the `DELETE` error
  above); Spark reports `UNRESOLVED_COLUMN.WITH_SUGGESTION`.

## Checkpoint files and where a checkpoint lives

`DataFrame.checkpoint()` writes the rows under `spark.checkpoint.dir` as a Krishiv spill-format file
and, unlike Spark, deletes the file when the result and every frame derived from it are gone (Spark
keeps reliable checkpoint files by default, and nothing in Krishiv reads them back from another
process). The rows are also held by the session, in its relation store (memory-accounted), so a
reliable checkpoint holds a memory copy; `localCheckpoint(storageLevel=...)` accepts a level but holds
the rows in the session's memory whatever it is. With `eager = false` the rows are taken when the
result is first analyzed (its first action, or the first call that needs its schema), not at its
first job. A checkpoint is not a cache entry: `is_cached`, `CLEAR CACHE`, `REFRESH` and `unpersist`
do not see it, as in Spark. `system.caches` lists the session's live checkpoints in a `checkpoint` row.

`spark.conf.set("spark.checkpoint.dir", ...)` succeeds in Krishiv. Spark 4.2 over Spark Connect refuses it
with `CANNOT_MODIFY_CONFIG` (SQLSTATE 46110), and a Connect client there has no other way to set the
directory, so a reliable `checkpoint()` fails with "Checkpoint directory has not been set in the SparkContext"
unless the server was started with one. Krishiv accepts the setting per session (or `krishiv.checkpoint.dir`
at server start) because a client with no `SparkContext` has no other route; code that relies on Spark's
refusal is the only code that sees a difference.

## `${env:NAME}` and `${system:NAME}` in a server's SQL stay as written

Spark replaces `${env:NAME}` and `${system:NAME}` in SQL text with the driver's environment variable and Java system
property before parsing (`VariableSubstitution`, `spark.sql.variable.substitute`). In a `krishiv server` session (Spark
Connect, Flight SQL, the console's SQL editor) Krishiv leaves both as written, as it leaves a name it does not know:
otherwise any signed-in client could read every secret the server process holds (`SELECT '${env:AWS_SECRET_ACCESS_KEY}'`,
or the variables that `env:` references in `krishiv.auth.*` and catalog tokens name). `${name}` of a configuration value
is still substituted, except a setting that `SET` and Connect `Config.get` hide: a key or value that looks secret (it
contains `secret`, `password`, `token`, `accesskey`, `access.key` or `credential`, or a credential such as
`postgres://user:password@host`). Such a `${name}` stays as written too (Spark substitutes it), so a client cannot read
`${fs.s3a.secret.key}` that the operator set at startup. An operator who wants Spark's behaviour back for the environment
sets `krishiv.server.sql.substituteEnvironment=true` at server start; no `SET` or Connect `Config` call can change it. That
key does not bring back hidden settings. Embedded sessions (`krishiv sql`, the Python and Rust
APIs) read the environment as Spark does; there, `${system:NAME}` reads the environment variable `NAME` too, since there
is no JVM.

## `${key}` of an unset typed Spark key under the 3.5 profile

`${key}` in SQL text reads a key as Spark's `SQLConf.getConfString(key, "")` does: when the key is unset and the
profile's Spark release registers a typed entry for it, the entry's converter refuses the empty text and the statement
fails (`SELECT '${spark.sql.shuffle.partitions}'` is `INVALID_CONF_VALUE.TYPE_MISMATCH`, a time zone key
`INVALID_CONF_VALUE.TIME_ZONE`). Spark 3.5 raises a classless `IllegalArgumentException` there (the message is `spark.sql.shuffle.partitions
should be int, but was` and an empty value); Krishiv raises the Spark 4 class and message under the 3.5 profile too. The few entries whose
converter raises a classless JVM exception in Spark 4 as well (`spark.sql.optimizer.maxIterations`: `For input string: ""`)
are `INTERNAL_ERROR` with Spark's text.

## A second catalog, `system`, next to `spark_catalog`

`SHOW CATALOGS` lists `spark_catalog` and `system`. `system` is Krishiv's own catalog of introspection tables
(`system.capabilities`, `system.caches`, `system.queries`, `system.metrics`, among others); Spark has no such catalog and
lists only `spark_catalog`. A declared catalog (`krishiv.catalog.<name>.*`, or Spark's `spark.sql.catalog.<name>`) appears in the list as well. The names
`spark_catalog`, `system`, `delegation` and `vended` cannot be used for a declared catalog.

## Row filters and column masks (Krishiv extension)

Spark has no row filter or column mask of its own. When an access policy service answers a table read with one
([Access control](../deploy/access-control.md#row-filters-and-column-masks)), a query sees only the admitted rows and
the masked values, `EXPLAIN` prints `SecurityBarrier [<table>]` in place of the plan below it, a statement that reads
the table writes nothing, and an error the filter or a mask raises is `KRISHIV_INSUFFICIENT_PERMISSIONS`. A session
without such a policy behaves as Spark does.

## `SparkContext` and `SparkConf` are stand-ins

`spark.sparkContext`, `krishiv.SparkContext` and `krishiv.SparkConf` exist so that setup code runs. A context
is a view of a session: there are no RDDs, broadcast variables, accumulators or JVM, and those members raise
`KRISHIV_UNSUPPORTED_FEATURE`. Besides that:

- `getConf()` returns the settings the context started with and `spark.app.id`; Spark also lists its own
  `spark.driver.*`, `spark.executor.*` and other defaults.
- `setLogLevel` sets the level of the `krishiv` Python logger only; the engine's own log output is unchanged.
- `applicationId` is `local-<milliseconds>` of the context's start.
- `addPyFile` and `pyFiles` raise `NOT_IMPLEMENTED`, as `spark.addArtifacts` does.
- `SparkConf` starts empty: it reads no `spark.*` system properties. `setSparkHome`, `setExecutorEnv` and
  `toDebugString` raise.
- `SQLContext` and `HiveContext` do not exist, and the JavaScript and Rust packages have no `SparkContext`.

## `remote("local")` is not supported

In Spark 4.3, `SparkSession.builder.remote("local")` starts a JVM `SparkContext` with the Connect plugin and
needs the full `pyspark` package; `pyspark-client` cannot do it. Krishiv has no JVM and does not accept
`remote("local")`. Use `krishiv.start_local()`, which starts an in-process Connect server and returns the
connection string for a stock `pyspark-client` (see [the guide](../guides/embedded-connect.md)). Like Spark's
local mode, it protects the port with a token made for each start; unlike it, the URL has the host `localhost`
and the token in the connection string.

## A declared schema on a Delta read

`spark.read.schema(..).format("delta").load(path)` (and the same read through Spark Connect) is refused with
`KRISHIV_UNSUPPORTED_FEATURE` when the table is opened, because what delta-spark 4.4.1 does with a declared schema is
not pinned by the Delta oracle yet. A Delta table's schema always comes from its log. No call on such a read
answers with the declared schema: embedded, `load` itself raises; through Spark Connect, where `load` sends
nothing to the server, the first call that does raises, `df.schema` and `printSchema` included.

## Tags and global views

`spark.addTag(tag)` tags the queries of the calling thread. A DataFrame keeps the tags it was made with: tag
before `spark.sql`, `spark.table`, `spark.read` or `spark.range`, not before the action. A frame made before the
tag, or made on another thread, is not cancelled by `spark.interruptTag(tag)`, and a frame made under a tag keeps
it after `removeTag`. Frames derived from it (`filter`, `select`, ...) keep it. In Spark, the tags are those of the
thread that runs the action. `removeTag` of a tag the thread does not have does nothing, as in Spark 4.3.

Global temporary views (`createGlobalTempView`, `CREATE GLOBAL TEMPORARY VIEW`) are shared by the sessions of one
principal on an engine: `spark.newSession()`, a cloned session and every Spark Connect session of the same user read,
replace and drop the same `global_temp.<name>`, as in Spark. In Spark they are shared by every session of the
application, whoever runs it; Krishiv keeps a separate `global_temp` per principal, so on a server one user never
sees, replaces or drops another user's global views. A view made from a DataFrame keeps the in-memory data it read
(a `createDataFrame` table, a checkpoint), so another session reads it even after the first one drops its own names.

A global view, and the in-memory data it pins, lives until it is dropped or replaced or the engine stops, as Spark's
live until the application ends. It stays after every session of its principal has closed. Limit: a server does not
yet bound or expire a principal's global views, so a user who makes global views over `createDataFrame` data and
disconnects leaves that memory held, with no session to charge it to, until someone of that principal drops them or
the server restarts.

## ORC files

On 0.3.2, ORC files are not supported: `spark.read.orc(..)`, `format("orc")` and `df.write.orc` fail with
`KRISHIV_UNSUPPORTED_FEATURE`. On main (0.4), ORC reads and writes work; the [ORC page](../io/orc.md) lists the
differences from Spark.

## `krishiv server` (Spark Connect)

> `krishiv server` serves Spark Connect from 0.3. The behaviour below is what it does.

- **The Connect listener binds `127.0.0.1` by default.** Spark binds every interface when
  `spark.connect.grpc.binding.address` is unset. A non-loopback address needs authentication, so `krishiv server`
  refuses to start on one until authentication is configured.
- **A session belongs to the authenticated principal, not to `UserContext.user_id`.** Spark keys a session by the
  `user_id` the client sends; Krishiv keys it by who authenticated, and records `user_id` without trusting it. Two
  clients of one principal with different `$USER` values and the same session id share a session in Krishiv but not
  in Spark. Clients pick random session ids, so this does not happen in practice. A session id another principal holds
  answers `INVALID_HANDLE.SESSION_NOT_FOUND`.
- **An idle session running a query is kept.** Spark releases a session by its last access alone; Krishiv also keeps
  one whose query is still running or whose results are still being sent.
- **A request over `spark.connect.grpc.maxInboundMessageSize` is refused with `OUT_OF_RANGE`**, read from the message
  length before the body; Spark (grpc-java) answers `RESOURCE_EXHAUSTED`.
- **`krishiv.connect.session.idleTimeout`** replaces `spark.connect.session.manager.defaultSessionTimeout`, whose
  "never" is `-1`; Krishiv's is `0s`. `krishiv server` refuses Spark's key, and any other `spark.connect.*` key it
  does not read, rather than ignore it.
- **Too many operations in one session** fail with `KRISHIV_OPERATION_LIMIT` (`RESOURCE_EXHAUSTED`) past
  `krishiv.connect.maxOperationsPerSession`; Spark has no such cap.
- **An invalid operation tag** fails with `KRISHIV_INVALID_OPERATION_TAG` (SQLSTATE 22023) and Spark's message; Spark
  sends an `INTERNAL` status without an error class.
- **A negative `withWatermark` delay** fails with `KRISHIV_WATERMARK_DELAY_NEGATIVE` (SQLSTATE 22023) and Spark's text
  (`requirement failed: delay threshold (-1 minutes) should not be negative.`); Spark raises a classless
  `IllegalArgumentException`.
- **A watermark does not travel through a struct a query builds.** In Spark, `select(struct(ts) AS st).select(st.ts)`
  still carries the watermark of `ts`; here that column has none, so an `append` aggregate over it is refused.
- **A Connect `Sample` whose bounds span more than `[0, 1]`** (or NaN) fails with `KRISHIV_SAMPLE_FRACTION_OUT_OF_RANGE`
  (SQLSTATE 22023) and Spark's text (`requirement failed: Sampling fraction (1.5) must be on interval [0, 1] without
  replacement`); Spark raises a classless `IllegalArgumentException` from the `Sample` constructor. PySpark raises
  `IllegalArgumentException` for both.
- **Results arrive in the engine's batches** (4,096 rows by default), cut further at Spark's
  `spark.connect.grpc.arrow.maxBatchSize` and `spark.sql.execution.arrow.maxRecordsPerBatch` but never merged.
- **Timestamps are labelled UTC when `spark.sql.session.timeZone` is unset**; Spark labels them with the JVM's zone.
  The instants are the same.
- **Geometry, geography and variant columns** get Spark's Arrow shape at the top level of a result only, not inside a
  struct, array or map.
- **`show` of a geometry or geography value** prints a Java object string, as Spark 4.2.0 and 4.3.0 do. Its hash is of
  the stored bytes, which Krishiv keeps little-endian: for a value built from big-endian WKB, Spark prints another hash.
- **`krishiv.sql.types` spatial types** accept every SRID and CRS name of Spark's JVM registry (`EPSG:4326` included);
  PySpark 4.3.0's Python classes know only SRID 0, 3857 and 4326 (`SRID:0`, `EPSG:3857`, `OGC:CRS84`) and refuse the rest.
- **The `metrics` response of ExecutePlan is empty** until the operator tree is wired through.
- **A reattachable operation's query pauses** once `krishiv.connect.execute.aheadBytes` (64 MiB) of its responses are
  unread, whether or not a client is attached; Spark keeps producing and buffers every unread response.
- **A new operation can wait for admission.** Each operation reserves its worst case (`aheadBytes` plus, reattachable,
  `krishiv.connect.execute.retryBufferSize`) of `krishiv.connect.maxResponseBytes` (1 GiB) before its first response,
  until it is released, abandoned or ends; past the cap a new `ExecutePlan` waits (its stream sends nothing yet) until
  one does. Running operations never wait on it. Spark has no such cap. A server refuses to start with a cap below one
  operation's worst case (`KRISHIV_INVALID_CONFIG_VALUE`). There is no per-principal share yet, so one principal's
  open operations can hold the whole cap.
- **One result inside a `foreachBatch` function has a size limit**: a Spark Connect client's function gets
  `RESOURCE_EXHAUSTED` for a query whose encoded result is over a quarter of `krishiv.connect.maxResponseBytes`
  (256 MiB by default), and that query stops. Writes from the function's `DataFrame` have no such limit.
- **Column metadata travels in the `schema` response only**: Spark 4.3 also writes each field's user metadata into
  the Arrow schema of every result batch (`SPARK::metadata::json`); Krishiv's batches carry none.
- **ReleaseExecute without a release type** fails with `CONNECT_INVALID_PLAN.INVALID_ONE_OF_FIELD_NOT_SET`; Spark throws
  an `UnsupportedOperationException` without an error class.
- **AnalyzePlan.** An `UNSPECIFIED` explain mode fails with `CONNECT_INVALID_PLAN.INVALID_ENUM`, and `json_to_ddl` of a
  type that is not a struct with `INVALID_SCHEMA.NON_STRUCT_TYPE`; Spark sends `INTERNAL` without an error class for
  both. `persist`, `unpersist` and `get_storage_level` work (a persisted frame reports
  `Disk Memory Deserialized 1x Replicated`). `input_files` lists the paths
  the file scans read, qualified (`file:/data/t`), not the files under them, and nothing for a catalog table (Spark
  lists the files of a file-backed table). `same_semantics` and `semantic_hash` ignore column and alias names and
  subquery aliases, as Spark's canonicalization does, but not Spark's other rewrites: plans that differ only in the
  order of commutative operands (`a + b` and `b + a`), in a projection that only renames or repeats the input's
  columns, or in join hints are not the same in Krishiv and are in Spark. `semantic_hash` values are Krishiv's own
  (equal for plans `same_semantics` calls equal, within one server), not Spark's. `ddl_parse` refuses the clauses only
  a table schema takes (`DEFAULT`, `GENERATED`), and its parse errors are those of the text as a data type, where Spark
  reports the table-schema parse. `spark_version` is the session profile's release line (`4.2.0`).
- **Config.** Secret-looking keys and values (Spark 4.3's `spark.redaction.regex` default) are hidden for 4.2 sessions
  too; Spark 4.2 shows them. The pattern is the default only (Spark reads `spark.redaction.regex` from the startup
  configuration). Krishiv also hides what its own secret classifier finds, where Spark 4.3 shows it: keys such as
  `fs.azure.account.key.<account>`, `sasl.jaas.config` or `*.apiKey`, and values with credentials in a URL
  (`postgres://user:password@host`). SQL `SET` and `SET <key>` hide the same pairs and, as Spark's do, any pair with
  `url` in the key or the value (the default of `spark.sql.redaction.options.regex`; a changed pattern is not read, and `SET` of that key itself
  prints `<undefined>`, where Spark hides its default value because the value contains `url`);
  `SET -v` hides a registered key that holds a secret, where Spark's `SET -v` hides nothing. `set` of a key without a value fails with `INVALID_CONF_VALUE.REQUIREMENT`, and a request without an
  operation with `CONNECT_INVALID_PLAN.INVALID_ONE_OF_FIELD_NOT_SET`; Spark sends `INTERNAL` without an error class.
  `is_modifiable` answers `true` for a key outside the engine's registry, where Spark answers `false` for a key it does
  not know. `get_all` lists a registered key under its Spark name when it has one, else under its `krishiv.*` name.
  Setting a key the registry marks admin-only answers `KRISHIV_INSUFFICIENT_PERMISSIONS` (42501, gRPC
  `PERMISSION_DENIED`) for a non-admin role (no role exists before authentication, so the local user is the admin).
- **Column names of a URL with a password.** A column named after a URL literal shows the password as
  `*********(redacted)` (`parse_url(http://bob:*********(redacted)@h.example/p, HOST)`), where Spark 4.2.0 puts the
  password itself in the name. The values the query returns are the same as Spark's, so `parse_url(..., 'USERINFO')`
  still returns it. Give the column an alias to choose its name.
- **Interrupt by tag** fails with `UNSUPPORTED_FEATURE.INTERRUPT_TYPE` until operation tags can be interrupted.
- **AddArtifacts.** Names are checked before anything is written and more strictly than Spark: one of the prefixes
  `cache/`, `pyfiles/`, `archives/` or `files/`, `/`-separated, without empty, `.` or `..` segments, `\`, control or
  invisible formatting characters, at most 32 segments of at most 255 bytes; a `cache/` name is one segment of ASCII
  letters and digits. Anything else is `INVALID_ARTIFACT_PATH` (Spark accepts an unknown prefix as a plain file and
  turns `\` into a separator). `jars/` and `classes/` (no JVM) and `forward_to_fs/` (no Hadoop file system) fail with
  `KRISHIV_UNSUPPORTED_FEATURE`. Each session may hold `krishiv.connect.artifacts.maxBytes` (1 GiB) of artifacts and
  one artifact `krishiv.connect.artifacts.maxArtifactBytes` (256 MiB); past either,
  `KRISHIV_ARTIFACT_LIMIT` (`RESOURCE_EXHAUSTED`); Spark has no cap. Each segment of a name (the file and every
  directory it may need) counts 4 KiB rather than each artifact, and all sessions together may hold
  `krishiv.connect.artifacts.maxTotalBytes` (16 GiB). A broken chunk sequence (too many or too few chunks, a chunk
  with no artifact begun, a new chunked artifact before the last chunk, a wrong `total_bytes`) fails with
  `KRISHIV_INVALID_ARTIFACT_TRANSFER` where Spark sends `INTERNAL` without an error class. A `batch` sent while a
  chunked artifact is still open fails the same way, which Spark accepts (the stock client never sends one). A
  chunked artifact of one chunk is accepted (Spark fails it). An artifact that collides with one already stored fails with
  `ARTIFACT_ALREADY_EXISTS` as in Spark, also when the name holds a directory or a link. Archives are stored, not
  unpacked, until Python UDFs use them.
- **FetchErrorDetails** sends no stack trace (Spark sends the JVM's): there is no JVM, and a Rust backtrace would
  expose server internals. A client that asks for the server stack trace gets the root error's class line only. The
  causes of an error are sent with the parameters of server-internal error classes redacted, as their own status would
  be. Errors of a Connect `Sql` relation carry no SQL query context yet.
- **CloneSession.** The clone gets copies of the configuration, temporary views, temporary functions, variables,
  current catalog and namespace, and the session's artifacts (charged to the clone's
  `krishiv.connect.artifacts.maxBytes` and to `maxTotalBytes`; a copy that does not fit fails with
  `KRISHIV_ARTIFACT_LIMIT` and creates no session). Differences from Spark: Rust UDFs (`register_udf`) are shared
  with the clone rather than copied; cached relations are not copied (Spark's cache is shared by both sessions); a
  clone counts against `krishiv.connect.maxSessions` and `maxSessionsPerPrincipal` (`KRISHIV_SESSION_LIMIT`), which
  Spark does not check; a target id another principal holds answers `INVALID_HANDLE.SESSION_NOT_FOUND`; and a
  target created by a racing request while the clone is made fails with
  `INVALID_CLONE_SESSION_REQUEST.TARGET_SESSION_ID_ALREADY_EXISTS` where Spark returns the racing session.
- **GetStatus** ignores request and operation extensions: Krishiv has no `spark.connect.extensions.getStatus.classes`
  plugins. A session remembers the final state of at most 1,000 ended operations, each for 30 minutes after its last
  lookup; Spark keeps every one for the 30 minutes. Operation ids are matched in their canonical UUID form, so an
  upper-case spelling finds the operation; Spark keys them by the string as sent. Which state Spark reports in a few
  cases has not been checked against Spark yet: Krishiv reports `CANCELLED` for an `ExecutePlan` whose client went
  away during analysis, `FAILED` for one that failed there, and `TERMINATING` for an interrupted operation that has
  not stopped yet.
- **`ml_command.clean_cache` has nothing to clean.** PySpark sends it when its process exits; Krishiv has no ML
  cache and answers with the integer 0, as Spark does when it removed nothing. Its operation id is not
  remembered after it ends, so the same id may be reused (Spark refuses a reused id with `OPERATION_ABANDONED`;
  clients send fresh ids). Every other `ml_command` fails with SQLSTATE 56K00.
- **A raw-proto `lateral_join` with a right, full, semi or anti join type** fails with `INVALID_LATERAL_JOIN_TYPE`
  (SQLSTATE 42613, an `AnalysisException`). Spark 4.3.0 fails a classless `require` and the client gets an
  `IllegalArgumentException("requirement failed: Unsupported lateral join type ...")`. PySpark never sends these
  types (it refuses them locally with `UNSUPPORTED_JOIN_TYPE`), so only a raw-proto client sees the difference.

## Declared catalogs (`krishiv.catalog.<name>.*`, `spark.sql.catalog.<name>`)

- **`SHOW CATALOGS` and `spark.catalog.listCatalogs()` list every declared catalog the principal sees, used or
  not.** Spark lists `spark_catalog` and only the catalogs the session has already loaded. Spark loads a catalog when
  a multi-part name first names it, even in a lookup that then fails, or with `SHOW NAMESPACES IN <catalog>`.
  Setting `spark.sql.defaultCatalog` to it does not load it by itself. So a fresh Spark session answers
  `spark_catalog` only, and Krishiv answers `spark_catalog` plus its declared catalogs. A catalog declared for other
  tenants is never listed. `SHOW CATALOGS` also lists `system`; `spark.catalog.listCatalogs()` does not.
- **In `krishiv server`, a session cannot declare or change a catalog.** `SET`, `RESET` and `spark.conf.set` of
  `spark.sql.catalog.<name>`, `spark.sql.catalog.<name>.*` or `krishiv.catalog.<name>.*` fail with
  `CANNOT_MODIFY_STATIC_CONFIG` for every role. So does a session builder that sets one. Declare catalogs in the
  server's configuration instead. Spark lets a session set `spark.sql.catalog.<name>` at runtime and loads the
  catalog when it is first used. In server mode that would mean fetching from an endpoint the client chose. Embedded
  sessions are unchanged. Registered settings such as `krishiv.catalog.default` are not declaration keys.

## `Dataset.observe`: where the counts differ from Spark's

`DataFrame::observe` / PySpark `Observation` match Spark 4.2.0 on every case of
`tests/fixtures/spark-4.2.0/observe-goldens.json` except the ones below
(`crates/krishiv-session/tests/observe_goldens.rs` pins them in `KNOWN_GAPS`, each must still fail there, so a
fix removes the line). A `LIMIT` (and so `take`, `first`, `show`) directly above the observed node,
or above projections only, counts exactly the rows it takes, as Spark's `CollectMetricsExec` counts the rows
its consumer pulled; the cap is one budget per node instance, so over several partitions the rows
counted are the first the racing drivers hand over (Spark's are partition 0's: a `sum` metric can differ).
The budget is per instantiation, not global: in a staged or distributed run every task that instantiates the
observed node has its own, so the count can exceed `n`.

- **Limit not last, or a filter in between:** Spark counts the rows its limit operator *pulled* through the node, and
  which limit operator runs depends on the action (`observe-goldens-followup.json`, `limit_counts`, run on Spark 4.2.0,
  `range(0,1000,1,P)`, every case stable over 3 runs). `count()` plans `GlobalLimit <- Exchange <- LocalLimit` and
  scans *every* partition (each pulls `min(n, partition rows)`: P x n); `collect()`/`take` scans one partition, then
  `ceil(1.5 * missing * scanned / got)` more, at most 4 x the scanned. The engine applies one global cap of `n` rows
  at the node (through projections only). Counts, `n = 5` / `n = 100`, count() then collect():

  | shape | P = 1 | P = 4 | P = 16 | engine |
  |---|---|---|---|---|
  | `observe.limit(n)` | 5, 5 / 100, 100 | 20, 5 / 400, 100 | 80, 5 / 1000, 125 | P = 1 only (else 5 / 100) |
  | `limit(n).observe` | n | n | n | matches |
  | `observe.filter(v%2=0).limit(n)` | 9 / 199 | 36, 9 / 796, 199 | 152, 9 / 1000, 312 | reads 1000 (750 at P16) |
  | `observe.filter(v%100=0).limit(n)` | 401 / 1000 | 1000, 500 / 1000 | 1000, 437 / 1000 | reads 1000 |
  | `observe.offset(3).limit(n)` | n + 3 | 32, 8 / 412, 103 | 128, 8 / 1000, 125 | P = 1 only |
  | `observe.orderBy(v desc).limit(n)` (TakeOrderedAndProject) | 1000 | 1000 | 1000 | matches |
  | `orderBy(v desc).observe.limit(n)` | n | n | n | matches |
  | `observe.union(range).limit(n)` | as `observe.limit(n)` | | | reads everything |
  | `observe(A).limit(n) UNION ALL observe(B).limit(n)` | n, n | 20, 20 / 400, 400 | 80, 80 / 1000, 1000 | P = 1 only |
  | `(limit(n) UNION ALL limit(n)).observe` | 2n | 2n | 2n | matches |
  | observed side streamed through a broadcast join, `limit(n)` above | as `observe.limit(n)` (collect: Connect gives P x n) | | | reads everything |
  | observed build side of a join | 1000 | 1000 | 1000 | matches |

  The runner (`observe_goldens.rs`, `limit_counts_match_spark_where_they_can`) asserts every row marked "matches" and the
  P = 1 cases, and pins the rest in `LIMIT_GAPS` with the reason; they must still differ, so a fix removes the line.
  Emulating the per-partition `LocalLimit` and `CollectLimit`'s incremental scan is not planned: the numbers are plan- and
  AQE-dependent (the post-shuffle partition count changes them), so only the deterministic shapes are matched.
- **Sort and limit:** `df.observe(..).orderBy(..).limit(n)` counts every row, as Spark's `TakeOrderedAndProject` does
  for a descending sort (1000). The first fixture's ascending `orderBy(id)` over a range gave 20 of 1000 in Spark (a
  partition-dependent count the engine does not reproduce: `observation_through_sort_limit_topn` in `KNOWN_GAPS`).
- **ANSI `sum` overflow:** modelled on Spark's mechanism (`AggregatingAccumulator`): an overflow inside one task's
  partition fails the action with `ARITHMETIC_OVERFLOW`; an overflow when the tasks' buffers are merged drops *that task's
  whole buffer* and the action succeeds (Spark merges in task-completion order, so which task survives varies from run to
  run: `{MAX-1, MAX}` for two rows in two tasks; the engine merges in partition order, so the first partition's buffer
  wins). An overflow in a metric's result (a decimal `sum`/`avg`, `max(v) + 2`) is raised by `get`, not the action. The
  decimal class is `ARITHMETIC_OVERFLOW` where Spark's is `NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION` (both SQLSTATE
  22003). The ANSI setting read is the one at action time (as Connect; classic Spark bakes the `Column`'s mode in when it
  is built).
- **Scalar subquery in a metric:** Spark runs it; the engine refuses it with `KRISHIV_UNSUPPORTED_FEATURE`.
- **Empty relation above:** a relation proven empty (a filter that folds to `false` or NULL, `LIMIT 0`, and what
  Spark's `PropagateEmptyRelation` carries that through: project, sort, keyed aggregate, inner or semi join with an
  empty side, a union of empties, ...) drops the observed nodes inside it, as Spark does (`{}`); an empty input below the
  node, an outer join's preserved side and a union with a live branch keep it (`n = 0`). Not matched: a cached frame
  (`observe(..).cache().where(false)`: the engine fills the cache before the filter prunes it) and `sample` (not supported).
  Spark's classic Python `get` raises a JVM `AssertionError` for a pruned node (an upstream defect); the engine returns `{}` as Connect does.
- **Connect:** struct, map, array, binary and day-time interval metrics go out as Spark's `ObservedMetrics` literal forms
  (year-month and calendar intervals too: Spark's Python client raises `UNSUPPORTED_LITERAL` for those, the server sends them);
  a name with no plan id reports `plan_id` 0. A calendar-interval metric cannot be built yet (the engine has no aggregate over it).
- **Streaming:** Python refuses `observe(Observation, ...)` on a streaming `DataFrame` at the call, as classic Spark does:
  `IllegalArgumentException` (no class) "Observation does not support streaming Datasets.This is because ..." (sic, no space).
  Rust does not refuse it at `observe()`. A Connect `Read` with `is_streaming` is refused when it is translated
  (`UNSUPPORTED_FEATURE`), before Spark Connect's own refusal, `UNSUPPORTED_OPERATION` "Streaming DataFrame with
  Observation is not supported." `observe("name", ...)` on a stream is allowed in Spark and reports per micro-batch in
  `StreamingQueryProgress.observedMetrics` (`observe-goldens-followup.json`, `streaming`); the engine accepts the call,
  and starting the query is refused with `KRISHIV_UNSUPPORTED_FEATURE`.
- **Cancelled actions:** a dropped result stream completes the observation with `{}` or the rows
  folded before the drivers stopped (Spark: a partial value); a failed finalization of a metric is what `get`
  raises.
- **Actions that fail before their query starts:** an action refused or dropped before its query
  runs (a closed session, a full resource group, a plan that cannot be submitted, a caller that gives up
  or a cancel, timeout or kill while it waits) completes the observation with that error, so `get` raises
  it. Spark completes an observation only when an execution of the query ends (Spark 4.2:
  `SQLExecution.withNewExecutionId0` calls `ObservationManager.tryComplete` as it finishes; 3.5 to 4.1:
  the session's `QueryExecutionListener`, on success and failure alike), with the metrics it collected,
  or (4.1, 4.2) an empty row when it has none (4.2 also completes it with a failure when collecting the
  metrics fails: `Try(qe.observedMetrics)`), never with the action's own error. An action that fails before an execution starts leaves
  it pending, and a later action can still complete it. In the engine the first action, failed or
  not, completes it.
- **`Observation.get` blocks** a thread; do not call it from async code on a runtime thread.
- **Result cache:** a plan that observes is never served from the result cache (every action runs it).
- **`spark.sql.timestampType = TIMESTAMP_NTZ`:** a bare `TIMESTAMP` follows the setting everywhere Spark's type parser reads it (SQL, views as of their `CREATE`, Spark Connect type and schema strings, `from_json` / `from_csv` / `from_xml` schemas, `variant_get` types, the return type of a UDF registered on a session) except the return type of an unregistered Python `udf(...)`, which is built without a session and still means `TIMESTAMP_LTZ`.

## JDBC writes

A source build with the `jdbc` feature writes to PostgreSQL, MySQL and SQL Server ([JDBC](../connectors/jdbc.md)). These parts differ from Spark:

- **Partitions.** `numPartitions=1` is kept to; a higher number does not limit the connections (Spark coalesces to it). A number
  below `1` is refused before the table is touched, where Spark finds it after emptying or creating the table.
- **Checks first.** Options, column types, rights and egress rules are checked before the server is contacted, so a write that
  cannot work leaves the old table in place.
- **Commits.** Partitions are committed one after another when all rows have been sent; a commit whose outcome is unknown fails
  with `KRISHIV_WRITE_COMMIT_STATE_UNKNOWN` and is not retried.
- **MySQL encryption.** `sslMode=PREFERRED` (the default) and `REQUIRED` fail when the server has no TLS; Connector/J's `PREFERRED`
  goes on without encryption. A password without TLS (`sslMode=DISABLED`) needs `allowPublicKeyRetrieval=true`.
- **MySQL names and comments.** A backtick in a column name is doubled for every Spark version; Spark 4.0.0 does not double it and its
  `CREATE TABLE` fails. A quote in `tableComment` is escaped for every version; before 4.2 Spark does not escape it, so MySQL refuses
  the comment and Spark logs a warning.
- **Refused.** `partitionBy` (Spark ignores it), `sslrootcert`, databases other than PostgreSQL, MySQL and SQL Server, connection
  properties of a driver that change the result and are not followed, `USING jdbc` and `saveAsTable`.

## Delta Lake writes

Krishiv writes Delta tables through `delta_kernel` and its own writer (`krishiv-connectors-delta`,
`src/write/`). The rows, partition values and statistics match delta-spark 4.4.1 (the oracle in
`tests/fixtures/delta-4.4.1/`); these parts of the log differ:

- **Protocol.** A table Krishiv creates carries the table-features protocol (reader 3, writer 7)
  where delta-spark writes (1, 2) for a table with no features. Spark 4.2 with delta-spark 4.4.1
  reads such tables and appends to them, keeping the protocol
  (`tests/fixtures/delta-4.4.1/krishiv-written/READBACK.json`).
- **Operation names.** A CTAS commit records the kernel's `CREATE TABLE` (delta-spark: `CREATE TABLE
  AS SELECT`) with the kernel's parameters; a v1 `saveAsTable` overwrite of an existing table is
  recorded as `WRITE` (delta-spark: `CREATE OR REPLACE TABLE AS SELECT`).
- **Writer versions 3 to 6.** Krishiv writes these tables with its own commit code, because `delta_kernel` refuses them.
  The table keeps its protocol. A write is refused, and names the feature, when the table uses a CHECK constraint, a
  generated column or an identity column, which Krishiv does not enforce. `REPLACE TABLE` and changes to the columns are
  refused too. `krishiv.experimental.delta.ownCommit` uses the same commit code for every table.
- **commitInfo fields.** `isBlindAppend` is omitted when false (the kernel owns the field; Krishiv's own commit code writes
  `false`);
  `isDynamicPartitionOverwrite` is the string `"true"`, not a boolean; a `replaceWhere` writes no
  `numDeletedRows`; `partitionBy` is always `"[]"`.
- **Checkpoints.** For writer versions 3 to 6 Krishiv writes one classic Parquet checkpoint, as delta-spark does, but
  `_last_checkpoint` has no `checksum` (delta-spark reads it at once all the same). A writer that is stopped on an
  object store can leave an unfinished multipart upload. Krishiv does not remove it: set a lifecycle rule on the bucket
  that aborts incomplete uploads.
- **Constraint text.** The nested `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES` message of a
  `replaceWhere` mismatch names the constraint by the filter's text, where delta-spark prints its
  expression tree.
- **Float bounds.** Statistics order floats as Spark does (every NaN above every number), except
  that `-0.0` sorts below `0.0`: a file holding both keeps the other one as its bound (both are
  written as `0.0`).
- **Files.** Data files are named `part-00000-<uuid>.c000.snappy.parquet` for every task and roll
  over at the `maxRecordsPerFile` write option, else at `spark.sql.files.maxRecordsPerFile` (a value
  not above `0` is no limit), and at a fixed 128 MiB, on every write (`insertInto`, `saveAsTable` and
  `writeTo` on a catalog table too). A value that is not a number fails with
  `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, where delta-spark raises Java's `NumberFormatException`.
- **Checkpoints.** A checkpoint after a commit is written without the `.crc` file, and a V2
  checkpoint without sidecars; it runs after the statement returns, and a failure is logged,
  never raised.
- **Refused.** `replaceWhere` on data columns is refused by name. So is `overwriteSchema` in
  `saveAsTable`, together with `replaceWhere` or a dynamic partition overwrite, and on a table with
  column mapping, change data feed, CHECK constraints or in-commit timestamps; a `save` to the path
  of any other table takes it. A `replaceWhere` or `INSERT OVERWRITE` filter must name partition columns by one-part names:
  a qualified name (`t.p`) and a struct field (`s.p`, a data column for delta-spark) are refused, and
  so is a string compared with a `TIMESTAMP` partition column, which delta-spark casts in
  `spark.sql.session.timeZone` (Krishiv's filter translation does not know the zone yet).
- **Table properties of a create or replace.** Keys under `delta.` are checked and spelled as
  delta-spark does (`DELTA_UNKNOWN_CONFIGURATION`), but the setting that error names,
  `spark.databricks.delta.allowArbitraryProperties.enabled`, is not supported. The
  `delta.autoOptimize*` properties are stored and not acted on: Krishiv runs no automatic
  compaction. A value of theirs that is not a boolean fails with
  `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, where delta-spark raises Java's `IllegalArgumentException`.
- **`OPTIMIZE` and `REORG`** (`tests/fixtures/delta-4.4.1/OPTIMIZE.json`). A bad value of
  `spark.databricks.delta.optimize.{minFileSize,maxFileSize,maxDeletedRowsRatio,batchSize}` fails when
  the statement runs, with delta-spark's error, where delta-spark fails at `SET`. `maxThreads` and
  `repartition.enabled` are not read: files are compacted on up to 15 tasks at once.
  `ZORDER BY` samples a group of files once, where delta-spark samples it for each column and again
  for the output files, so on large tables the rows can be divided between files differently.
  `spark.databricks.io.skipping.mdc.sortWithinFiles = true` and tables with row tracking are refused
  by name.
- **Liquid clustering** (`tests/fixtures/delta-4.4.1/OPTIMIZE.json`). `CREATE TABLE ... LOCATION` over
  an existing table with `CLUSTER BY` and no column list is refused by name.
- **Write options** (`tests/fixtures/delta-4.4.1/OPTIONS.json`). Values are checked as
  delta-spark checks them (`DELTA_ILLEGAL_OPTION`, `DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS`) and
  unknown names are accepted, as delta-spark only logs them; `userMetadata`, `mergeSchema`
  (`canMergeSchema`) and `overwriteSchema` (`canOverwriteSchema`) reach the commit, each value as
  a string (`"true"`, where delta-spark writes the boolean). Refused by name where delta-spark
  commits: idempotent writes (`txnAppId` + `txnVersion`), `dataChange = false`, `replaceOn`,
  `replaceUsing`, `targetAlias` and `useNullIntolerantEqualityWithDPO = true`
  (`writePartitionColumns` is accepted and has no effect, as in delta-spark). A DataFrame
  `save(path)` merges the frame's types with the table's as delta-spark's `SchemaMergingUtils`
  does, with or without `mergeSchema` (`OPTIONS.json` `merge_schema`): narrower integrals,
  NULL-typed columns and other nested nullability are taken, other types are
  `DELTA_FAILED_TO_MERGE_FIELDS`, and a merge that would change the table's schema is
  `DELTA_METADATA_MISMATCH` without `mergeSchema`; with it (or
  `spark.databricks.delta.schema.autoMerge.enabled`, `INSERT WITH SCHEMA EVOLUTION`, `MERGE WITH
  SCHEMA EVOLUTION`) new columns and nested fields are added, and a change of a column's type
  (type widening on a `typeWidening` table, a wider integral) is refused by name. Type widening
  follows delta-spark's default
  `spark.databricks.delta.typeWidening.allowAutomaticWidening = same_family_type`; the conf is
  not read. A non-numeric `maxRecordsPerFile` is
  `KRISHIV_INVALID_FORMAT_OPTION_VALUE` where delta-spark raises a classless
  `NumberFormatException`. `optimizeWrite` and `compression` are accepted and change nothing.
  `INSERT INTO delta.`<path>`` is not taken (`TABLE_OR_VIEW_NOT_FOUND`); a catalog table is.

`DELETE` and `UPDATE` of a Delta table (copy-on-write, `src/write/dml.rs`) leave the rows, the
command's `num_affected_rows` and the files removed that delta-spark leaves
(`tests/fixtures/delta-4.4.1/dml/DML.json`; Spark reads the tables back, `dml/krishiv-written/`).
They differ in:

- **Predicate text.** `operationParameters.predicate` holds the condition as written, in
  parentheses (`["(id = 2)"]`); delta-spark prints Catalyst's form with expression ids
  (`["(id#1231L = 2)"]`). Without a condition both write `["true"]` (`DELETE`) and `[]`
  (`UPDATE`).
- **Deletion vectors.** On a table with `delta.enableDeletionVectors = true` Krishiv marks deleted
  and updated rows in deletion vectors as delta-spark does (merge-on-read, under the same
  `spark.databricks.delta.{delete,update}.deletionVectors.persistent` confs, default true; see
  the `MERGE` list below for what differs).
- **Files per partition.** A rewrite writes one file per partition per driver; delta-spark one per
  partition per task.
- **Whole-file deletes.** A `DELETE` removes whole files without rewriting them only when its
  condition is a comparison, `IN` or `IS [NOT] NULL` of partition columns with literals (combined
  by `AND`, `OR`, `NOT`); delta-spark also takes other expressions of partition columns. Other
  conditions rewrite (the same rows go, with a rewrite's metrics). A column qualified by the
  statement's alias counts (`x.p`); a struct field (`s.p`) and a string compared with a
  `TIMESTAMP` partition column (Spark casts it in the session time zone) make the statement a
  rewrite. A partition file with no live row is removed only when its statistics prove it
  (`numRecords` less its deletion vector's cardinality); delta-spark removes every file of the
  matching partitions.
- **Partition-only `UPDATE`.** An `UPDATE` whose condition names only partition columns rewrites
  the files that hold a matching row; delta-spark rewrites every file of the matching partitions,
  which differs only for files with no live row.
- **Read predicates.** The conflict check reads by the condition's top-level `AND` conjuncts that
  translate as partition predicates, and every live file they select is a read file (as
  delta-spark's `filterFiles`); delta-spark also takes partition-only conjuncts of other forms,
  which Krishiv reads as the whole table (a concurrent append to any partition conflicts).
- **Subqueries.** A condition with a subquery is refused with `DELTA_UNSUPPORTED_SUBQUERY` before
  anything runs, as delta-spark does; its `cond` parameter is the condition as written, where
  delta-spark prints Catalyst's SQL of the resolved condition. `delete.allowExistsSubquery`
  (delta-spark's internal flag admitting `EXISTS` in a `DELETE`) is not read.
- **Write errors.** An error raised while the rewrite writes its rows is `TASK_WRITE_FAILED` (the
  table's root) caused by the error, as Spark's writer raises it; an overflow of the stored value's
  cast is `DELTA_CAST_OVERFLOW_IN_TABLE_WRITE`, naming the first assigned column (for a nested
  field, the field) whose new value's type casts to the overflowing type. Krishiv's own refusals,
  conflicts, internal errors and cancellations stay unwrapped.
- **Refused.** On a table with the change data feed on, `UPDATE` and a `DELETE` that rewrites rows
  are refused (`UNSUPPORTED_FEATURE.TABLE_OPERATION`) before any file is written: Krishiv writes no
  change data files yet. A `DELETE` of whole partitions commits.
- **Struct fields.** `UPDATE .. SET s.a = v` rebuilds the struct with the row's other fields, as
  delta-spark does. Refused by name: `s.a = DEFAULT` and a field of the structs inside an array or
  a map. Where a struct is `NULL` in the row and has a `NOT NULL` field that is not assigned, the
  update fails on that field.

`MERGE INTO` a Delta table (copy-on-write; the session's `table_commands/merge.rs`, the connector's
`src/write/merge.rs`) leaves the rows, the command's four counts, the files removed and the counted
`operationMetrics` that delta-spark leaves (`tests/fixtures/delta-4.4.1/merge/MERGE.json`; Spark
reads the tables back, `merge/krishiv-written/`). It differs in:

- **Predicate text.** `operationParameters.predicate` and the `predicate` of each entry of
  `matchedPredicates`, `notMatchedPredicates` and `notMatchedBySourcePredicates` are the
  conditions as written, in parentheses; delta-spark prints Catalyst's form with expression ids.
  The same holds for the condition in `DELTA_NON_DETERMINISTIC_FUNCTION_NOT_SUPPORTED` and
  `DELTA_UNSUPPORTED_SUBQUERY` messages.
- **Unresolved names.** A name that does not resolve in a `MERGE` is `INTERNAL_ERROR` ("Cannot find
  main error class 'DELTA_MERGE_UNRESOLVED_EXPRESSION'"), the analyzer's `UNRESOLVED_COLUMN.*` as
  its cause. This matches a delta-spark 4.4.1 defect: its error class file lacks the class it
  raises. Revisit when a delta-spark release ships the class. A SQL script's handler does not take
  it (Krishiv's handlers never take `INTERNAL_ERROR`).
- **Source.** delta-spark copies the source unless the `MERGE` only inserts (with
  `spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled`, on by default) or the source
  reads only Delta tables and is deterministic (`MergeIntoMaterializeSource`). Krishiv reads an
  insert-only `MERGE`'s source once, under the same setting (with it off, the source is chosen as
  for any other `MERGE`), and a source that is one bare scan of a Delta table at its snapshot; any
  other source (a query, files, a Delta read under a filter or a projection) is copied into a
  spill file of its own first, a batch at a time, and read back from it. An
  insert-only `MERGE` and a Delta-table source are read once more to count `numSourceRows`.
- **Read predicates.** The conflict check reads by the `ON` condition's partition-only conjuncts
  (the whole table with a `NOT MATCHED BY SOURCE` clause); delta-spark also skips data files by
  the conjuncts' statistics, so Krishiv's read set is wider (a concurrent append to a partition the
  `ON` condition does not exclude conflicts).
- **Change data feed.** On a table with it on, a `MERGE` that removes a file is refused
  (`UNSUPPORTED_FEATURE.TABLE_OPERATION`) before any file is written; delta-spark commits it with
  change data files. A `MERGE` that only inserts commits, as delta-spark's does (with no change
  data files).
- **Schema evolution.** `MERGE WITH SCHEMA EVOLUTION`, and any `MERGE` under
  `spark.databricks.delta.schema.autoMerge.enabled = true`, adds the source's new columns as
  delta-spark does (`tests/fixtures/delta-4.4.1/SCHEMA-EVOLUTION.json`). A change of a
  column's type is refused by name, as for the DataFrame writes above.
- **Refused.** A `MERGE` under `spark.sql.caseSensitive = true`, `SET c = DEFAULT`, a nested
  assignment key (`SET s.f = ..`) and a table whose row-level rule is Spark's own
  `MERGE_CARDINALITY_VIOLATION` (no oracle yet) are refused by name.
- **Deletion vectors.** Marked as delta-spark marks them (`merge.deletionVectors.persistent`,
  default true).

Merge-on-read `DELETE`, `UPDATE` and `MERGE` on a table with deletion vectors (the connector's
`src/write/dv.rs`) leave the rows, the counts, the files removed whole, the files given a new
vector with the vector's cardinality and the counted `operationMetrics` that delta-spark leaves
(`tests/fixtures/delta-4.4.1/dvs/DVS.json`; Spark reads the tables back, `dvs/krishiv-written/`,
and derives the same change data feed rows from a vector-only `DELETE` on a change-data-feed
table). They differ in:

- **Vector bytes.** delta-spark run-optimizes its bitmaps before writing them; the kernel's writer
  Krishiv uses does not, so a vector holding runs of rows takes more bytes (`sizeInBytes`). The
  rows are the same.
- **Vector file layout.** One vector file per statement, the vectors in path order; delta-spark
  bin-packs them per task in its aggregation's order (other offsets).
- **When vectors apply.** A `DELETE` or `UPDATE` whose condition is partition-only by Krishiv's
  translation (the whole-file `DELETE` rule above) removes or rewrites whole files; a
  partition-only condition of another form marks rows, where delta-spark removes whole files.
- **Files without statistics.** As in delta-spark, a file is removed whole only when its
  `numRecords` proves every live row goes; a file without the statistic keeps a vector of all its
  rows, and its new add carries statistics (`tests/fixtures/delta-4.4.1/dvs-no-stats/`). Krishiv
  writes only `numRecords` there (the footer's row count, with `tightBounds: false`); delta-spark
  also computes the file's `minValues`, `maxValues` and `nullCount` by reading it.
- **Change data feed.** A vector-only `DELETE` commits; an `UPDATE` or a `MERGE` that changes rows
  stays refused (delta-spark writes change data files for them).

## Spark 4.3's nanosecond timestamps and nanosecond clocks

Spark 4.3.0 previews `TIMESTAMP_NTZ(7..9)` and `TIMESTAMP_LTZ(7..9)` behind the internal
`spark.sql.timestampNanosTypes.enabled` (off). With the key off Krishiv answers as Spark does:
`FEATURE_NOT_ENABLED` for a precision of 7 to 9 (also `current_timestamp(p)`, `now(p)`,
`localtimestamp(p)`), `INVALID_TIMESTAMP_PRECISION` for any precision but 6. With
the key on, the nanosecond timestamp types are present: with `spark.sql.timestampNanosTypes.enabled=true`, `TIMESTAMP_NTZ(7..9)` and
`TIMESTAMP_LTZ(7..9)` exist, and a `cast` to `timestamp_ntz(9)`, the cast from its string form and a Parquet write
and read give what Spark 4.3.0 gives. `SET` and `RESET` of the key work under every profile; under the Spark 4.2
profile it changes nothing, as in Spark 4.2.

- A schema in Spark's JSON form naming `timestamp_ntz(6)` or `timestamp_ltz(6)` is the microsecond type under every
  profile; Spark 4.2's `DataType.fromJson` has no such names and refuses them.
- The clock is the exception: `current_timestamp(9)` has microsecond digits (below).

`TIME(p)` takes `p` up to 9 under the Spark 4.3 profile and keeps nanoseconds, but the query clock
is in microseconds: `current_timestamp(7..9)`, `current_time(7..9)` and `LOCALTIME(7..9)` have zero digits below the
microsecond, where Spark 4.3 reads a nanosecond clock.

## HLL sketches: the compact form (`hll_sketch_agg`, `hll_union_agg`, `hll_union`)

`hll_sketch_agg` returns the sketch in the compact serialized form; Spark returns the updatable one
(`HllSketch.toUpdatableByteArray`). Both are the Apache DataSketches `HLL_8` format, and both libraries read
both forms, so a sketch written by one engine can be estimated or unioned by the other, and
`hll_sketch_estimate`, `hll_union` and `hll_union_agg` give the same numbers. What differs is the bytes:
`length`, `hex`, `base64` or equality of an HLL sketch is not the same as Spark's. Compare sketches through
`hll_sketch_estimate` or `hll_union`, not by their bytes. A sketch built from collated strings
(`hll_sketch_agg(s COLLATE UTF8_LCASE)`) is refused: Spark hashes the collation key, Krishiv does not yet.

## Several grouped-aggregate pandas UDFs in one `agg`

Spark runs every grouped-aggregate pandas UDF of one `agg` in a single Python worker. The embedded runtime does the
same for `df.groupBy(k).agg(udf1(x), udf2(y))` when every UDF of the `agg` is a grouped-aggregate pandas or Arrow UDF
that takes whole columns, not an iterator of batches: they share one Python UDF worker, so they run on a one-worker pool.

Some calls still take one Python UDF worker each, because each is a task that holds its worker until its partition
ends: the UDFs over a window, all UDFs of an `agg` that has an iterator aggregate among them, and the UDFs of one
`agg` on the server's worker pool. In the embedded runtime, on the default
(`krishiv.python.udf.threads` = 0, which is one worker on a GIL build, or when the value is set to 1), two such UDFs
fail with `KRISHIV_PYTHON_WORKER_LIMIT` (SQLSTATE 54000), which names the setting. On a free-threaded build the
default is the executor thread count, so with two or more executor threads they can run without that error. Raise
`krishiv.python.udf.threads` to the number of such UDFs plus one (one thread stays free for scalar UDFs that feed
them) and the query runs. That setting does not size the server's worker pool: see
[Python UDF workers per session](#python-udf-workers-per-session-server-mode) for the limits there.

The embedded runtime does not run a grouped-aggregate UDF that is locked to one call at a time
(`thread_safe=False`): the query fails with `KRISHIV_UNSUPPORTED_FEATURE` at any thread count.

The setting is startup-only: an existing session rejects a runtime
change with `CANNOT_MODIFY_STATIC_CONFIG`. The pool is made when the first Python UDF query starts and is not
resized, so put the value in the configuration passed when the session is created (or set it at engine startup, or
start a fresh interpreter with the higher value).
A single-thread pool starts one spare thread for scalar UDF calls (which still run one at a time), so a scalar UDF
call of another query does not wait for a running `mapInPandas` or `applyInPandas`. In one query a scalar
`pandas_udf` feeding such a node finishes before the node starts.

The embedded `mapInArrow` takes each result batch's columns by position and relabels them with the
declared schema; `mapInPandas` matches the result's columns to the declared schema by name, as Spark does. With `spark.sql.execution.arrow.pyspark.validateSchema.enabled` set to `true` the embedded
`mapInArrow` path compares the UDF's own field names with the declared schema and refuses a mismatch of names or
types with `ARROW_TYPE_MISMATCH`, as the server's worker pool does. A NULL in a result column declared `NOT NULL`
fails the query with `PYTHON_EXCEPTION`, where Spark 4.2.0's JVM fails reading the batch with no error class. A
nested `containsNull=false` or `valueContainsNull=false` is not kept by the embedded runtime, so a NULL element or
map value is accepted there.

## Metric views (`CREATE VIEW .. WITH METRICS LANGUAGE YAML`)

Metric views follow Spark 4.2.1 and 4.3.0 (goldens in `tests/fixtures/spark-{4.2.1,4.3.0}/metric-views/`), with
these differences:

- **Malformed YAML.** `INVALID_METRIC_VIEW_YAML` keeps Spark's `Failed to parse YAML:` prefix; the rest of the
  message is Krishiv's YAML parser's, not SnakeYAML's scanner text.
- **YAML Krishiv refuses where Spark reads on.** An alias to an anchor the document never defined is a YAML
  syntax error (Spark's binding reads the alias name as the value). A `name` or `expr` that is null is refused when
  the view is created, with a Krishiv message (Spark keeps it and fails later).
- **Spark internal errors, reproduced by class.** Where Spark fails with an internal error, Krishiv raises the same
  class and SQLSTATE (`INTERNAL_ERROR`, `XX000`, or the `MISSING_ATTRIBUTES.*` class) with Spark's message prefix;
  plan dumps, expression ids and Java exception text after it differ. This covers: a `CREATE VIEW` missing
  `WITH METRICS` or `LANGUAGE` under Spark 4.2 (which cannot find `MISSING_CLAUSES_FOR_OPERATION`; from 4.3 the
  class itself is raised, as in Spark); a read with no aggregate;
  `measure(<dimension>)` (`key not found: ExprId(..)`); a read through a view, a temporary view or a CTE over a
  metric view; `source: ~`; a constant dimension (`expr: 1`); a measure column read anywhere but as the argument of
  `measure(..)`.
- **Errors that are not Spark exceptions.** The 1,024-character expression limit, `measure(<dimension>)` and
  `SHOW CREATE TABLE .. AS SERDE` are plain JVM exceptions in Spark, with no error class: Spark Connect clients
  see `UnknownException` or `IllegalArgumentException`. Krishiv raises `INTERNAL_ERROR` with Spark's text, and its
  Connect server withholds the text of internal errors, as for any other.
- **`CANNOT_UP_CAST_DATATYPE` after a source column changed type.** The class, SQLSTATE and types are Spark's;
  the `expression` parameter is Krishiv's form of the dimension, where Spark qualifies its columns
  (`spark_catalog.default.t.k`).
- **Where a declared catalog's view finds its source.** Spark resolves the names in a metric view's source in the
  reader's current catalog and schema, or, when an ordinary view reads the metric view, in that view's. Krishiv does
  the same for a view in the session catalog. For a view kept by a declared catalog (`option.metricViewsUrl`) the
  names are resolved where the view was created, so it reads the same table under any `USE`. When the catalog does
  not return the sources it recorded, a bare name is looked up in the first schema of the creator's SQL path only: a
  source the creator found in a later schema is then reported as not found, and a two-part name whose schema is named
  like a file format (`json.events`) is read as files, where Spark looks for the table first. The functions the source calls are looked
  up the same way, never among the reader's temporary functions: a view whose source calls a temporary function or a
  function registered in the session can be created, as in Spark, but a read of it reports `UNRESOLVED_ROUTINE`
  (`UNRESOLVABLE_TABLE_VALUED_FUNCTION` for a table function), also when the call is written `session.f()`.
- **Not matched yet:** a declared catalog's metric view read in the body of a SQL function (`TABLE_OR_VIEW_NOT_FOUND`);
  `DESCRIBE EXTENDED .. AS JSON` of a metric view (refused, as for every view: Krishiv does not record the SQL
  configuration a view captures); a self-join of a metric view (Spark's
  `UNRESOLVED_COLUMN`, Krishiv's internal error); `WHERE measure(m)` under an aggregate (Spark's
  `MISSING_ATTRIBUTES.*`, Krishiv's `INVALID_WHERE_CONDITION`); the physical plan `EXPLAIN` prints.

## Pattern matching over collated strings (`LIKE`, `RLIKE`)

`LIKE` and `ILIKE` over a `UTF8_LCASE` string match as Spark does, character by character in Java's case folding
(final sigma, `ſ`, `ı`, `İ` and `µ` match their case partners), with or without an `ESCAPE` clause. The value
operand's collation alone decides: `'Ab' LIKE 'a%' COLLATE UTF8_LCASE` is false, as in Spark. Spark 4.0.0 differs
from 4.1 to 4.3 for `'ſ' ILIKE 'S'` over a column (false on 4.0); Krishiv follows 4.1 to 4.3. Still refused with a
`KRISHIV_UNSUPPORTED_FEATURE` error that names the call: `LIKE` over `UTF8_LCASE_RTRIM`, `LIKE` over an ICU collation
(Spark itself raises `DATATYPE_MISMATCH` there), `RLIKE` and the `regexp_*` family (except `regexp_count` over `UTF8_LCASE` without `_RTRIM`, which is rewritten to a case-insensitive count), and the `LIKE ANY`/`ALL` forms.
Krishiv never matches such strings by bytes.

Two smaller differences in `UTF8_LCASE` `LIKE`: case folding uses Rust's Unicode tables, which are newer than the JDK 17/21 tables Spark runs on, so a case pair added after Unicode 15 matches in Krishiv and not in Spark; and a malformed pattern (invalid or trailing escape) is reported with the case-folded pattern text, where Spark reports it as written. Java's matching is one-directional for a few characters (the pattern `ß` matches only `ß`, the pattern `ẞ` matches both), which a folded comparison cannot express: the value `ẞ` against the pattern `ß` matches in Krishiv and not in Spark.

## `replace` and `translate` over ICU collations

Both find what Spark finds, except as follows. Thai (`th`, `th_CI`, ...) is refused with `KRISHIV_UNSUPPORTED_FEATURE`:
Spark's own search misses text there that is present. The accent-insensitive collations of Greenlandic, Lakota,
Lingala, Northern Sami, Inari Sami and Yiddish (`kl_CI_AI`, `lkt_CI_AI`, `ln_CI_AI`, `se_CI_AI`, `smn_CI_AI`,
`yi_CI_AI`) are refused too: Krishiv's ICU library does not know those languages' own letters and takes them for
accented ones. Comparing, grouping and sorting in those languages follow the general Unicode order for the same reason,
where Spark follows the language: `'ȟ' = 'h' COLLATE lkt_CI_AI` is true in Krishiv and false in Spark. In Vietnamese
`vi_CI_AI`, Spark finds `ô` in `ơ` followed by a separate circumflex and Krishiv does not. In the languages whose search normalizes text first
(such as `bn`, `hi` and `ta`), a letter followed by several marks in a non-standard order may be found by Spark and
not by Krishiv.

## Comparing arrays and structs of collated strings

Equality (`=`, `<=>`) of an array or struct that holds a collated string is supported where every operand carries
one collation (or none, deferring to the other's): the values are compared by their collation keys, as Spark does
(`array(c COLLATE UTF8_LCASE) = array('A')` is true for `c = 'a'`). Operands that mix collations leaf by leaf are
refused, since Spark's leaf-by-leaf merge of collations is not built. An ordering (`<`, `<=`, `>`, `>=`, `BETWEEN`)
or an `IN` of such arrays and structs is refused with `KRISHIV_UNSUPPORTED_FEATURE` ("collated comparison"), in a
filter, a join condition and an `ASOF JOIN` match condition alike: Spark orders the nested strings by their
collation, and Krishiv does not yet order nested keys. A comparison of collated strings themselves is supported,
the as-of match condition included (both sides of one collation; two collations are
`ASOF_JOIN_MATCH_CONDITION_INVALID_TYPE`, as in Spark). Krishiv never compares such values by bytes.

A map is not comparable in Spark at all, whatever the collation of its strings, and Krishiv refuses it with the
same class and the declared types (Spark 4.2.0 run): `=`, `<=>`, the orderings and `IN` over maps of one type are
`DATATYPE_MISMATCH.INVALID_ORDERING_TYPE`; over maps whose strings differ in collation
(`map('a' COLLATE UTF8_LCASE, 1) < map('A', 1)`) they are `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` (`IN`:
`DATA_DIFF_TYPES`). So maps are no part of this difference.

## `NEAREST BY` joins run as a ranked cross join

Spark rewrites `JOIN ... (APPROX | EXACT) NEAREST [k] BY ...` to a `max_by`/`min_by` of `k` rows over a cross
join. Krishiv ranks the cross join's rows per left row with `row_number()` and keeps the first `k`; `APPROX` and `EXACT`
return the same exact rows. The results match Spark's, including NULL rankings (never a match; a left outer join pads
a left row left with none) and the `NEAREST_BY_JOIN.*` errors. `EXPLAIN` shows a window over a join, not Spark's
`Generate`/`Aggregate` shape, and the rewrite materialises every left-right pair before ranking, where Spark keeps a
top-k per left row. The `CROSS_JOIN_NOT_ENABLED` check runs when the statement is parsed, where Spark's runs in the
optimizer, so `CREATE VIEW v AS SELECT ... NEAREST BY ...` under `spark.sql.crossJoin.enabled=false` fails here and
succeeds in Spark.

## Malformed records in `from_json` and `from_xml`

The corrupt-record column, partial results and `FAILFAST` follow Spark. These differ:

- The session setting `spark.sql.columnNameOfCorruptRecord` is not read by the functions; pass the
  `columnNameOfCorruptRecord` option.
- A `FAILFAST` error of `from_json` quotes the record's text; Spark quotes the row it read from it.
- `spark.sql.json.enablePartialResults` is not read: partial results are always kept.
- A `CHAR`, `VARCHAR` or collated type in a `from_json` schema is `PARSE_SYNTAX_ERROR`; Spark refuses `CHAR` and
  `VARCHAR` as `UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING` and reads a collated string.
- A `VOID` field whose JSON value is an object: Spark then reads the fields after it as NULL, Krishiv reads them.

## `xpath` functions: refused documents, paths and evaluations

The `xpath` family raises `KRISHIV_XPATH_FAILED` in these cases, so that one row cannot use unbounded memory or time,
or read a file. A limit is always an error, never a shortened result.

- A document with an external DTD (`<!DOCTYPE a SYSTEM ...>`) is refused and nothing is opened.
- An internal DTD subset that references a parameter entity, and an entity whose replacement text holds markup, are
  refused.
- A document nested deeper than 1,000 elements, with more than 4,000,000 nodes, with more than 64,000 entity
  expansions or entities nested deeper than 16 levels, or whose entity expansions, default attributes or namespace
  nodes exceed 16 MiB.
- A path longer than 1 MiB, nested deeper than 100 levels, or with more than 256 operators or 4,096 location steps.
- An evaluation that visits more than 50 million nodes, builds more than 1 GiB of string-values, or compares a
  node-set with a right-hand node-set whose string-values exceed 64 MiB.
- A batch whose results pass Arrow's 2 GiB offset limit.

## A killed write leaves finished files that a Spark reader counts
Krishiv writes each data file under its final name and records the write in `_krishiv_log`; it never renames. A
write killed (`kill -9`) after some files were finished leaves those files in the directory without a `_SUCCESS`
marker. Krishiv ignores them (its log does not list them) and deletes them in the next write to the directory. A
Spark reader that reads the directory before that next write counts them, so a count can be larger there than
Krishiv's. A file that was still being uploaded is staged under a name starting with `.` and Spark skips it. Fix the
state by writing the directory again, or check for `_SUCCESS` before reading a directory a writer may have died on.

## Found in the 0.3.0 acceptance tests

Each line is a difference checked against Spark 4.3.0, with the workaround that was run. <!-- RELEASE-DAY: delete each line whose fix is in the 0.3.1 changelog (research/qa/2026-11-26-acceptance-0.3.1-issues.md, FINAL TRIAGE: rows 1-18 of ops/release-0.3.1-plan.md). -->

- **A spill directory under `$HOME` in a read-only container**. The default `krishiv.spill.dir` is
  `~/.cache/krishiv/spill`; with only `/tmp` writable a query that spills fails with `KRISHIV_SPILL_IO_ERROR`
  (Spark spills under `/tmp`). Set `krishiv.spill.dir=/tmp/spill`.
- **A group-writable `krishiv.spill.dir`** is refused with `KRISHIV_SPILL_IO_ERROR` ("writable by group or
  others"; deliberate hardening, Spark accepts it). `chmod go-w` the directory.
- **`_krishiv_log` is never pruned**. Every write and read of a directory that was overwritten thousands of
  times slows with the log's length (about 0.3 s per write after 12,000 overwrites of one directory, against 0.1 s
  on a fresh one). Spark keeps no log. Write to a new directory for a table that is rewritten in a loop; never
  delete the log of a table that is still written.
- **`split` and `str_to_map` over a collated string** are refused, as `rlike` and `regexp_*` are. Cast
  the string to the binary collation first: `split(s collate utf8_binary, ',')`. The error message names ICU, not
  only the operation.

- **`INSERT OVERWRITE .. PARTITION (k='a')` into a Parquet table** works on 0.3.2 and main, also with an empty input.
  Dynamic overwrite (`spark.sql.sources.partitionOverwriteMode=dynamic`) replaces every partition present in the input, not only the one the clause names.
- **When both operands of a division raise**, the error class can differ from Spark's. For
  `cast(s as int) % (a / b)` Spark reports `DIVIDE_BY_ZERO` and Krishiv `CAST_INVALID_INPUT`; for `(a/b) % cast(s as int)`
  the reverse. Both fail. A NULL divisor behaves as Spark.
- **`first`, `last`, `any_value`, `max_by` and `min_by` over nested or NULL values** work on 0.3.2 and main, and
  `dropDuplicates(subset)` keeps every column of each retained row, as Spark does. VARIANT values were not run.
- **`mode(col)` when several values are equally frequent.** For numbers (decimals included), strings, booleans,
  dates, timestamps, structs and arrays Krishiv picks as Spark does in window frames, and in a `GROUP BY` of fewer
  than 128 groups over one input partition (on the Spark 4.3 profile in one phase, as Spark 4.3 does). The pick can
  differ from Spark's in these cases:
  - the input has several partitions: Spark's own pick depends on which partition arrives first;
  - the profile is Spark 4.3 and the input needs no shuffle for another reason than a one-slice `range` or a global
    aggregate below: it is already split by the grouping keys (a join on them, for example), or it is a `LIMIT`
    over several partitions or a `coalesce(1)`. By its planner's rules Spark then aggregates in one phase (read in
    its source, not run); Krishiv uses two;
  - a Spark task aggregates 128 groups or more (`spark.sql.objectHashAggregate.sortBased.fallbackThreshold`): Spark
    then falls back to sorting, and the picks of some groups change with the order of the input;
  - the values are structs or arrays that an expression in the call makes with something else than `struct`,
    `named_struct`, `array` or a literal (`if`, `coalesce` or a cast, say), in a `GROUP BY`:
    `mode(if(a > 0, struct(a, b), NULL))` can differ, `mode(struct(a, b))` and `mode(v)` over a column `v` of a
    subquery or DataFrame do not;
  - the values are structs or arrays that hold a collated string, a `TIME`, a timestamp with nanoseconds, a `VARIANT`
    or a `CALENDAR INTERVAL` (Krishiv keeps the first one it read);
  - the values are decimals and Spark runs on Java 18 or older, which hashes a few decimals of 16 or 17 digits in
    another way;
  - the values are binaries on Spark 4.2 and earlier, where Spark's own pick differs from run to run.

  `mode(col, true)` and `mode() WITHIN GROUP (ORDER BY col)` pick by value and have no such case.
- **`mode` over a struct or array that holds a `FLOAT` or `DOUBLE`** is refused with an error that names the type.
- **Two columns of one name in `createDataFrame`** are refused in an embedded Python session with
  `KRISHIV_UNSUPPORTED_FEATURE`. Over Spark Connect on main both
  columns are kept (0.3.0 failed with `INTERNAL_ERROR`). Rename the column.
- **`describe` and `summary` of a column named `summary`** are refused, embedded and over Spark Connect.
- **`explode(map)` and `inline` over Spark Connect** returned an empty `Row()` on the 0.3.2 release wheel. They
  return the right rows on main.
- **UTF-16 CSV and JSON files** are read with the option `multiLine` set to `true`, and refused without it. 0.3.0
  refused them, and zstd-compressed files too; main reads UTF-16, and zstd under the profiles
  [above](#zstandard-text-files-under-the-spark-35-and-40-profiles). **A zero-byte Parquet file** is skipped by every read. Under profiles before 4.3, schema inference fails with `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` when the zero-byte file is the first file inferred, or under `mergeSchema`, as Spark 4.2 does. Under the 4.3 profile it is skipped there too.
- **Read options `pathGlobFilter`, `modifiedBefore` and `modifiedAfter`** were accepted and ignored by the 0.3.0 file readers, so every file was read. 0.3.2 and main honour them. A static `mode("overwrite")` keeps hidden files in the directory.
- **Inference time of a JSON file**: schema inference reads the file; a day of GH Archive
  took 12 minutes. Pass a schema.
- **Python UDTFs** run over Spark Connect on main. Refused there: `df.asTable()` as an argument (use SQL's
  `TABLE(..)`), a [`VARIANT` argument](#variant-inputs-to-python-functions) and a left outer `lateralJoin` with a
  condition ([coverage page](../reference/connect/coverage.md)). An embedded Python session refuses `F.udtf`; use
  `mapInPandas`, `mapInArrow` or a UDF there.
- **Choosing the Spark 3.5 profile on a server**: set `krishiv server --spark-profile 3.5` or
  `krishiv.connect.sparkProfile=3.5` to run every session as Spark 3.5. Under the default `auto`, a PySpark 3.5 client gets
  Spark 3.5 behaviour with ANSI mode off.
- **Two ASOF JOIN examples over a DST zone** are refused (`KRISHIV_UNSUPPORTED_FEATURE`).
- **A Spark Connect as-of join on a string compared to a date or timestamp without ANSI mode** is refused with
  `KRISHIV_UNSUPPORTED_FEATURE` (implicit string casts are refused engine-wide outside ANSI mode), also where Spark
  raises an analysis error such as `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` on `date_sub`.
- **`vector_sum` and `vector_avg` of float vectors** differ from Spark from the 7th significant digit on
  about 200 rows per group (`6.349999905` against Spark's `6.350003242`).

## Not in 0.3

Each line names what does not work and what to use instead.

- **`spark.newSession()` in an embedded Python session** sees no table, view or database of the first session; Spark
  shares the catalog. Keep one session, or read the first session's data by its file path.
- **`createDataFrame` with a `VARIANT` column** is refused. Create a string column of JSON and apply
  `parse_json` (`df.selectExpr("parse_json(j) AS v")`).
- **Artifacts in an embedded Python session:** `spark.addArtifact`, `addArtifacts` and `copyFromLocalToFs` raise
  `NOT_IMPLEMENTED`. Make the module importable by the Python process itself. For a server, see
  [Python artifacts in server mode](#python-artifacts-in-server-mode). (`addTag` works; see
  [Tags and global views](#tags-and-global-views).)
- **The JDBC reader and writer** raise an error. Exchange data through Parquet, CSV or JSON files; main also reads and writes XML.
- **`spark.tvf.collations()` and `spark.tvf.python_worker_logs()`** fail at the first action: the engine does not have
  these two table functions, in SQL either.
- **`df.inputFiles()`** lists the files of file reads and file-backed tables, those of a subquery included (Spark
  leaves them out), and no files of Iceberg and Delta tables. Partition filters do not shorten the list.
  A Spark Connect client's `inputFiles()` works: the server's `AnalyzePlan` `input_files` returns the scan paths as
  written (not the files under them) and needs `Select` on them.
- **Streaming** in Python runs what the engine's runtime runs: the `rate`, `rate-micro-batch` and `socket` (for tests)
  sources into `memory`, `console`, `noop`, `foreach` and `foreachBatch`, through projections and filters, with a
  temporary checkpoint or a `checkpointLocation`. Other sources and sinks, the `continuous` trigger,
  `toTable` and partition columns end in `KRISHIV_UNSUPPORTED_FEATURE` after Spark's own
  checks. The `realTime` trigger runs from Kafka into `console` or `foreach`; what Spark refuses there gives
  Spark's error, and a join with a table, more than one watermark and a watermark that is not directly on a column of
  the source end in `KRISHIV_UNSUPPORTED_FEATURE`. The option `krishiv.mode=continuous` of the writer, which Spark does
  not have, runs a query the same way without Spark's list of allowed sources and sinks (not `foreachBatch`); with a
  trigger that says otherwise the start fails with `KRISHIV_STREAM_MODE_CONFLICT`. A query with a watermark and state
  cannot change between continuous and micro-batch execution while an epoch of its last run has no checkpoint, which is
  so after a failure and, with `krishiv.mode=continuous`, after most stops: run it with its previous trigger, stop it
  after its next progress report, and then change the trigger. With `krishiv.mode=continuous`, set
  `krishiv.checkpointInterval` no longer than `krishiv.stream.epochInterval` for that run. RabbitMQ streams cannot be read by a continuous query. `DataStreamReader.name` and `changes`,
  `DataStreamWriter.clusterBy` and streaming listeners raise `NOT_IMPLEMENTED`. `lastProgress` and `recentProgress`
  hold `id`, `runId`, `name`, `timestamp`, `batchId` and `batchDuration` only. See
  [Streaming queries in Python](../guides/streaming-queries-python.md).
  One recovery rule differs from Spark: a query restarted from a checkpoint is refused with
  `KRISHIV_STREAM_SOURCE_CHANGED` when a source no longer holds the data the checkpoint read, for example a Kafka
  topic that was deleted and created again under its name. Spark compares offsets only, so it reads on in the new
  topic once that has grown past the stored offset. With the source option `failOnDataLoss` set to `false` Krishiv
  warns and continues. When the broker gives no topic ids, Krishiv compares offsets only too, and does not notice a
  recreated topic that has already grown past the stored offset.
- **Python time functions** (`make_time`, `to_time`, `try_to_time`, `current_time` and the `time_*` functions) are
  not available. Use timestamp columns, or format a time of day with `date_format`.
- **Python spatial functions** (`st_asbinary`, `st_geomfromwkb`, `st_srid` and the other `st_*` functions) are not
  available. Keep geometries as WKB in a `BINARY` column.

## `UNDROP` and `SHOW .. DROPPED` (Krishiv extensions)

Spark has no soft delete. Krishiv parses Databricks' forms (`UNDROP TABLE|SCHEMA|CATALOG { name | WITH ID 'id' }`,
`SHOW TABLES|SCHEMAS|CATALOGS DROPPED [{ FROM | IN } name] [LIMIT n]`); only a catalog that keeps dropped objects
answers them, every other catalog `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED`. `SHOW .. DROPPED` returns `id`,
`name`, `kind`, `dropped_at` (a timestamp), `dropped_by`, not the columns Databricks documents (`catalogName`,
`schemaName`, `tableName`, `tableId`, `tableType`, `deletedAt`, ...). `SHOW TABLES DROPPED` without `IN` lists the
current schema, as Databricks does.

`Catalog.createTable` over Spark Connect answers a lazy read of the table by the name given. A client that keeps the
result and runs it again after a `USE` that changes the current schema reads the table of that name in the new schema;
Spark keeps the table it created.

## `nullif`'s first argument and short circuits

Spark rewrites `nullif(a, b)` to `if(a = b, null, a)` with `a` as a common expression it computes for every row before
an enclosing `AND`, `OR` or `BETWEEN` decides anything. Under ANSI mode an error in `a` therefore surfaces in Spark
even when the short circuit would have skipped it. Observed on Spark 4.2.0 (a real run, 2026-12-16; Spark 3.5 and 4.0/4.1 were not checked and may not evaluate the argument early). With a table whose column `m` is 0 on some row:

```sql
CREATE TEMPORARY VIEW t AS SELECT 0 AS m, 1 AS i;
SELECT (false AND nullif(m % m, m % i) = 0) FROM t;   -- Spark: REMAINDER_BY_ZERO; Krishiv: false
SELECT (false AND (m % m) = 0) FROM t;                -- both: false
```

Krishiv evaluates the short circuit lazily and answers the rows. The nightly expression differential
(`krishiv-testkit`, `expr_diff`) skips a mismatch only when Spark raised an error class and the engine answered rows,
and the first argument of a `nullif(` in the expression, run alone on the engine, raises that same class.

## Conflicts of an Iceberg `DELETE` or `UPDATE` with a concurrent write

Under `serializable` isolation Krishiv refuses two cases that Spark commits:

- **The schema changed during the statement.** Krishiv then treats every file added meanwhile as a conflict. Spark keeps
  the statement's condition and binds it by name to the new schema, which can miss a conflict when columns were renamed.
- **A statement that changes nothing** (`WHERE false`). Spark's optimizer removes the scan and commits without the
  check; Krishiv still checks, so the statement can fail against a concurrent append.

Under both `serializable` and `snapshot` isolation Krishiv also refuses a third:

- **A concurrent delete of rows outside the condition.** A copy-on-write `UPDATE` or `DELETE` fails with a commit
  conflict when another writer meanwhile added an equality or position delete that applies to a file the statement
  rewrites, even for rows its condition does not select. The rewrite copies those rows, so committing could bring them
  back. Spark narrows this check by the condition.

Run the statement again. The rows-changed count of a merge-on-read statement is reported as 0.

## Row ids of rows an Iceberg `MERGE` repeats

A copy-on-write `MERGE` with a `WHEN NOT MATCHED BY SOURCE` clause and no `WHEN MATCHED` clause writes a target row once
for each source row that matches it, in Spark and in Krishiv. On a table of format version 3, Spark 4.1 with Iceberg
1.12 writes the same `_row_id` into every copy, although the Iceberg specification makes row ids unique. Krishiv keeps
the row id and `_last_updated_sequence_number` on one copy; the other copies get new ones, as inserted rows do.

## Named arguments of functions that take none

In `upper(str => lower(b => 'x'))` neither function takes named arguments. Spark's `NAMED_PARAMETERS_NOT_SUPPORTED`
names the inner one, `lower`; Krishiv names the outer one, `upper`.

`range(end => 3)` and other built-in table functions with named arguments fail with `KRISHIV_UNSUPPORTED_FEATURE`,
where Spark fails with `NON_FOLDABLE_ARGUMENT`.

## Spark settings that are refused, or accepted without effect

A setting that would change results is followed or refused, never ignored. Both `SET` and `spark.conf.set` refuse these
values with `KRISHIV_UNSUPPORTED_FEATURE`; the default is always accepted:

- **`spark.sql.chunkBase64String.enabled=false`**: `base64` always breaks its result into lines of 76 characters, as
  Spark does by default. For one line, use `replace(base64(x), '\r\n', '')`.
- **`spark.sql.storeAssignmentPolicy=STRICT`**: `ANSI` and `LEGACY` work. Cast the columns in the query instead.

**`spark.sql.defaultCatalog`** is checked when it is set. Spark takes any name and fails with `CATALOG_NOT_FOUND` when a
statement first uses the catalog; Krishiv raises that error from `SET`, `spark.conf.set` or the session builder. A
session chooses its first catalog when it is built, so setting another known catalog later is refused with
`KRISHIV_UNSUPPORTED_FEATURE`: run `USE <catalog>`.

Accepted without effect, since they change only text:

- **`spark.sql.debug.maxToStringFields`**: Krishiv's `EXPLAIN` has its own form and does not shorten field lists by it.
- **`spark.sql.error.messageFormat`**: the value is checked as in Spark, and error text stays in the `PRETTY` form.

With `spark.sql.crossJoin.enabled=false`, `EXPLAIN` of a refused cartesian product raises the error
(`_LEGACY_ERROR_TEMP_1211`), where Spark returns the error text as the plan. The plans quoted in the message are
Krishiv's.

With the same setting, `LATERAL (SELECT 1 AS o)`, a lateral subquery of one row without a table, is refused as a
cartesian product. Spark reads it as added columns and runs it.

With the same setting, a cartesian product under a contradictory filter inside a subquery expression, such as
`x IN (SELECT y FROM b, c WHERE y = 1 AND y = 2)`, may be refused. Spark removes the empty input first and runs it.

## Features that the 3.5 and 4.0 profiles accept but Spark 3.5 and 4.0 refuse

The 3.5 and 4.0 profiles accept some features that Spark 3.5 or 4.0 refuse, mostly ones from later Spark versions. Choose a profile with `--spark-profile`
(`krishiv server`), `krishiv.connect.sparkProfile`, or `SessionBuilder::profile` in an embedded session; the default
for Spark Connect clients is `auto`. A query that runs here under those profiles may fail on Spark 3.5.9 or 4.0.0.
Of the 234 checks in Krishiv's Spark compatibility tests, 26 worked under profile 3.5 where Spark 3.5.9 fails, and 11 worked
under profile 4.0 where Spark 4.0.0 fails. The counts are from before Krishiv refused pipe syntax (`|>`) under profile
3.5, `CHECK` constraints on Parquet tables under both, and the `STRICT` store assignment policy, so they are now
lower. They cover all areas of those tests, not only SQL syntax. The SQL syntax
includes recursive CTEs, `QUALIFY`, `SELECT * EXCEPT`, scripting, session variables and SQL user-defined
functions (`CREATE FUNCTION`). Other areas include `toArrow`, `lateralJoin`, `asTable`, `arrow_udf`, `applyInArrow`,
XML round trips (3.5), and VARIANT and `arrow_udf` (4.0). `from_avro` is counted on 4.0 and later only, because Spark 3.5 refuses it without the Avro package. Test a
query under the profile of the Spark version it will run on before you rely on it.

## Plain Python UDFs with a loose return type

A plain `@udf` whose returned value does not match its declared return type gives another result than Spark 3.5.9,
4.0.0 and 4.1.0. Krishiv always runs Python UDFs on the Arrow path and does not follow the Spark setting
`spark.sql.execution.pythonUDF.arrow.enabled`, which is `false` by default on those three versions and `true` on 4.2.
Under the 3.5, 4.0 and 4.1 profiles, Krishiv converts the value as Spark 4.2 does. Examples; the Spark column shows
what Spark 3.5.9, 4.0.0 and 4.1.0 return:

| Declared type, returned value | Spark 3.5.9, 4.0.0, 4.1.0 | Krishiv (3.5, 4.0, 4.1 profiles) |
|---|---|---|
| `int`, `"1"` | `NULL` | `1` |
| `int`, `"q"` | `NULL` | error |
| `int`, `1.5` | `NULL` | `1` |
| `int`, `2**40` | `0` | error |
| `double`, `1` | `NULL` | `1.0` |
| `boolean`, `1` | `NULL` | `True` |
| `string`, a `date` | Java calendar text | `2024-01-02` |
| `string`, `{"a": 1}` | `{a=1}` | `{'a': 1}` |

Eleven of the nineteen functions tested differ this way. Return values that match the declared type give the same
result on every version. Under the 4.2 profile, Krishiv matches Spark 4.2.0 in the cases tested. Declare the return type that the function really returns.

## Delta Lake's SQL (`VACUUM`, `DESCRIBE HISTORY`, `DESCRIBE DETAIL`)

In a build with Delta, Krishiv reads delta-spark's own statements as a Spark session with
`spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension` does: delta-spark's grammar is tried first on every
statement, and a statement it does not match to the end is Spark's (its result and error, position included). This is
on while `spark.sql.extensions` is unset (Krishiv's default) or names that class, and off when the key is set to
anything else, the empty string included; off, every statement is plain Spark's.

With it on, two statements change meaning against plain Spark with the key unset: `DESCRIBE history c` and
`DESC detail c` are Delta's history and detail of the table `c`, where plain Spark describes the column `c` of a table
named `history` / `detail`. `DESCRIBE history`, `DESCRIBE history.t` and `DESCRIBE history c d` are still Spark's.
`VACUUM` parses here and fails to parse in plain Spark; `DESCRIBE HISTORY t` is, in plain Spark, the column `t` of a
table named `history`.

A number delta-spark's visitor cannot convert (`VACUUM t RETAIN 10L HOURS`, `DESCRIBE HISTORY t LIMIT 99999999999`) is
`PARSE_SYNTAX_ERROR` at the number here until a Spark run shows what delta-spark surfaces (a Java
`NumberFormatException` there).

`VACUUM` runs; `VACUUM ... USING INVENTORY`, `DESCRIBE HISTORY` and `DESCRIBE DETAIL` are `KRISHIV_UNSUPPORTED_FEATURE`
until a later release runs them (`DESCRIBE HISTORY` is refused on 0.3.2 too; planned for 0.4). Where `VACUUM` differs from delta-spark:

- **Nested empty directories.** Directories go after the files, deepest first, so a directory that holds only an empty
  directory goes in the same run. In delta-spark that depends on the order its rows happen to have. `numDeletedFiles` in
  `VACUUM END` can be higher for it.
- **Object stores.** They have no directories. A prefix whose objects are all in use or already gone can still be a row of
  `DRY RUN` and is counted in `numFilesToDelete`, but no request is made for it and it is not counted as deleted.
- **A live file in another store.** When the table's log names a live file outside the table's own store, `VACUUM` stops
  before it deletes anything.
- **Materialized views.** `VACUUM` keeps the files a materialized view still needs to read the table's changes since its
  last refresh, also with `RETAIN 0 HOURS`; they go in the first `VACUUM` after the view's refresh. When the views
  cannot be read, the statement fails before it deletes anything. Views that the session does not load are not seen.
- **Settings.** A `spark.databricks.delta.vacuum.*` or `retentionDurationCheck.enabled` value that is neither `true` nor
  `false` fails the statement; delta-spark refuses it at `SET`.

## The native Postgres reader (not reachable yet)

The reader in `krishiv-connectors-jdbc` is not yet wired to `format("jdbc")`. Where it differs from Spark with pgjdbc:

- These options and URL parameters are refused with `KRISHIV_UNSUPPORTED_FEATURE`: `service`, `sslfactory` other than
  pgjdbc's own, `sslcert`, `sslkey`, `sslhostnameverifier`, `socketFactory`, `authenticationPluginClassName`,
  `localSocketAddress`, `replication`, `targetServerType` other than `any`, `gssEncMode=require`,
  `channelBinding=require`, `sslNegotiation=direct`, `convertBooleanToNumeric=true`, `keytab`, `principal`,
  `connectionProvider` and `refreshKrb5Config`.
- `sslmode=allow` tries TLS first, as `prefer` does.
- `.pgpass` and `~/.postgresql` are not read, so `verify-ca` and `verify-full` need `sslrootcert`.
- pgjdbc's timeouts (`connectTimeout`, `loginTimeout`, `socketTimeout`) and tuning properties have no effect.
- The default `application_name` is `Krishiv`.
- One server message, so one row, has a size limit set by the engine (128 MiB planned). A row over it fails with
  `KRISHIV_JDBC_MESSAGE_TOO_LARGE`, although Spark can read it (Postgres allows a row of almost 1 GB).

## `DataFrame.mergeInto` without schema evolution

`df.mergeInto(table, condition)` runs as the SQL `MERGE INTO` does, on the same tables. Two parts of the builder fail
with `KRISHIV_UNSUPPORTED_FEATURE` before anything is written: `withSchemaEvolution()`, and
`whenNotMatchedBySource().updateAll()`. Name the columns with `update({...})` in place of the second.

A source that reads the target table under the target's own name has to be given an alias, or its columns named as
`df["c"]`; a column qualified by the name both sides share is refused.

## Column metadata over Spark Connect

A Spark Connect client's `withColumn("c", col("c"))` keeps the metadata of the column it reads; Spark's own server
drops it unless the client sends metadata. `withMetadata` and `alias(..., metadata=...)` give the same result on both.
