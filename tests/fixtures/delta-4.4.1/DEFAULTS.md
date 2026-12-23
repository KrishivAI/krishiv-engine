# Delta column defaults oracle (D5 PR 1 step 0, DF-7)

`DEFAULTS.json` is written by `tests/scripts/gen_delta_defaults_goldens.py` (Docker command in its docstring) on Spark
4.2.0 (image digest `fc64959c04bd`, the bench default) + delta-spark 4.4.1. Every statement of every case records the
oracle's error (condition, SQLSTATE, parameters, message), the log actions it wrote (`protocol`, `metaData` with its
`schemaString`) and the table read back (columns with field metadata, rows by `id`). The findings below are read from
that file; the consuming test must check the file, not this note. Spark 3.5/4.0/4.1 runs were not made (delta-spark
4.4.1 targets Spark 4.2); `unverified-by-run` for other versions.

## Table feature and protocol

- `CREATE TABLE ... (v INT DEFAULT 5)` on a table without the feature is refused:
  `WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED`, SQLSTATE `0AKDE`, parameter `commandType` = `CREATE TABLE`
  (`ALTER TABLE` for ALTER). Nothing is written.
- With `TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')` the CREATE writes version 0 with protocol
  `(1, 7)`, `writerFeatures = [allowColumnDefaults, invariants, appendOnly]` (no `readerFeatures`; with column mapping
  `name`: `(2, 7)`, writer features `columnMapping, allowColumnDefaults, invariants, appendOnly`). The property is
  consumed: `metaData.configuration` is `{}` (no `delta.feature.*` key).
- `ALTER TABLE t SET TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')` on a `(1, 2)` table writes one
  commit (`SET TBLPROPERTIES`) with `protocol` `(1, 7)` + the same three writer features and a `metaData`.
- Field metadata in `schemaString` has only `CURRENT_DEFAULT` = the default's SQL text exactly as written
  (`'1 + 2'`, `"concat('a', 'b')"`, `"'it''s'"`, `'NULL'`, `"DATE'2020-01-02'"`). **There is no `EXISTS_DEFAULT` in a Delta
  table's metadata** (Spark's `EXISTS_DEFAULT` is not persisted by delta-spark). Nested struct field defaults are
  not expressible (`ADD COLUMN s STRUCT<a: INT DEFAULT 1>` is `PARSE_SYNTAX_ERROR`; `ALTER COLUMN s.x SET DEFAULT 1`
  succeeds and sets `CURRENT_DEFAULT` on the nested field, see case `alter_set_default_nested_and_alt_syntax`).
- Default on a NOT NULL column and on a partition column are accepted; an explicit NULL into the NOT NULL column is
  `DELTA_NOT_NULL_CONSTRAINT_VIOLATED` / `23502`.
- `CREATE OR REPLACE TABLE` without defaults drops them from the metadata (the protocol of the replaced table is not
  re-recorded in the replace commit: no `protocol` action).

## ALTER COLUMN SET / DROP DEFAULT

- Each is one `CHANGE COLUMN` commit with a `metaData` only (no `protocol`). `DROP DEFAULT` removes the
  `CURRENT_DEFAULT` key; repeating it still writes a commit. `SET DEFAULT NULL` stores `'NULL'`. `SET DEFAULT 1` on a STRING
  column is accepted (stored as written, coerced at insert). A default on the `id` column is accepted.
- Without the feature: `WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED` / `0AKDE`. After setting the feature
  property on the same table, SET DEFAULT works.
- Existing rows are never rewritten: after `SET DEFAULT 'dw'` the earlier row still reads NULL for `w`; later INSERTs
  use the new default; after DROP DEFAULT an omitted column inserts NULL.
- `ALTER ... CHANGE COLUMN v v INT DEFAULT 3` is `PARSE_SYNTAX_ERROR`; `REPLACE COLUMNS (... DEFAULT 4)` is
  `UNSUPPORTED_DEFAULT_VALUE.WITHOUT_SUGGESTION` / `0A000`.

## ADD COLUMN with DEFAULT: refused by delta-spark

`ALTER TABLE ADD COLUMN w INT DEFAULT 7` and `ADD COLUMNS (x STRING DEFAULT 'xs', ...)` fail, with and without the
feature: `WRONG_COLUMN_DEFAULTS_FOR_DELTA_ALTER_TABLE_ADD_COLUMN_NOT_SUPPORTED`, SQLSTATE `0AKDC`, no parameters. So
Krishiv refuses it too (same class). `NOT NULL DEFAULT` add is `DELTA_OPERATION_NOT_ALLOWED` / `0AKDC`; a
non-deterministic default is checked first (`INVALID_DEFAULT_VALUE.NON_DETERMINISTIC` / `42623`).

## Invalid defaults (CREATE and ALTER; nothing written; error comes from Spark's analyzer)

| Default | Class | SQLSTATE |
|---|---|---|
| `rand()`, `uuid()` | `INVALID_DEFAULT_VALUE.NON_DETERMINISTIC` | `42623` |
| column reference `id` | `INVALID_DEFAULT_VALUE.NOT_CONSTANT` | `42623` |
| `(SELECT 1)` | `INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION` | `42623` |
| `'abc'` for INT, `1000` for TINYINT, `1 / 0` for INT | `INVALID_DEFAULT_VALUE.DATA_TYPE` | `42623` |
| unknown function | `UNRESOLVED_ROUTINE` | `42883` |
| aggregate `count(1)` | `UNSUPPORTED_EXPR_FOR_OPERATOR` | `42K0E` |
| unknown column in ALTER | `UNRESOLVED_COLUMN.WITH_SUGGESTION` | `42703` |

`current_timestamp()` and `current_date()` are **accepted** and stored as text (evaluated at each insert; the case
`create_invalid_current_*` is misnamed for that reason: it records they succeed). Full parameter lists are in the file.

## Writes

- Omitted column (`INSERT (id) VALUES`, `INSERT (id) SELECT`) and the `DEFAULT` keyword (`VALUES (2, DEFAULT, ...)`,
  `SELECT 5, DEFAULT`, `(v, id) VALUES (DEFAULT, 4)`, `INSERT OVERWRITE ... SELECT 12, DEFAULT`) use `CURRENT_DEFAULT`;
  a column with no default (`z`) gets NULL. Types: array, struct, map, date, timestamp, decimal defaults all read back
  correctly (`create_default_types`). `DEFAULT + 1` is `DEFAULT_PLACEMENT_INVALID` / `42608`.
- `INSERT INTO t VALUES (7, 1)` (fewer values, no column list) is `DELTA_INSERT_COLUMN_ARITY_MISMATCH` / `42802`:
  defaults do not fill a short positional list. Too many is `DELTA_METADATA_MISMATCH` / `42KDG`.
  `INSERT INTO t SELECT 1 AS id` is the same arity mismatch.
- `UPDATE ... SET v = DEFAULT` works (sets the default). MERGE: `WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)` fills
  the defaults; `INSERT (id, v) VALUES (s.id, DEFAULT)`, `UPDATE SET v = DEFAULT` and `INSERT *` with a source lacking
  columns fail with `INTERNAL_ERROR` / `XX000` "Cannot find main error class 'DELTA_MERGE_UNRESOLVED_EXPRESSION'":
  delta-spark 4.4.1 on Spark 4.2.0 defect (its error class is missing from Spark's registry). Krishiv should refuse
  MERGE `DEFAULT` with its own clear error; do not match the internal error.

## CHECK, generated and identity DDL (delta-spark accepts all; Krishiv refuses, owner decision (a))

Spark itself accepts `ALTER TABLE ADD CONSTRAINT ... CHECK` on this Delta table, so there is no Spark refusal class to
copy; the refusal is Krishiv's (the existing feature error naming the feature). What delta-spark writes:

| DDL | Commit effect |
|---|---|
| `ADD CONSTRAINT pos CHECK (v > 0)` on `(1, 2)` | `metaData.configuration["delta.constraints.pos"] = "v > 0"`, protocol `(1, 3)` (legacy, no feature list) |
| `CREATE TABLE ... CONSTRAINT c CHECK (..)` in the column list | refused by Spark: `UNSUPPORTED_FEATURE.TABLE_OPERATION` / `0A000` |
| `ADD CONSTRAINT PRIMARY KEY` / `UNIQUE` | `UNSUPPORTED_FEATURE.TABLE_OPERATION` / `0A000` |
| `GENERATED ALWAYS AS (v + 1)` in CREATE | field metadata `delta.generationExpression`, protocol `(1, 7)` with `generatedColumns, invariants, appendOnly`; ADD COLUMN form is `PARSE_SYNTAX_ERROR` |
| `GENERATED ALWAYS AS IDENTITY` / `BY DEFAULT ... (START WITH 10 INCREMENT BY 5)` in CREATE | field metadata `delta.identity.{start,step,allowExplicitInsert}`, `highWaterMark` after the first insert; protocol `(1, 7)` with `identityColumns, ...`; ADD COLUMN form is `PARSE_SYNTAX_ERROR` |

Violations at insert: `DELTA_VIOLATE_CONSTRAINT_WITH_VALUES` / `23001` (CHECK and generated column),
`DELTA_NEW_CHECK_CONSTRAINT_VIOLATION` / `23512` (existing rows), `DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED`
/ `42808`. A table that has a default AND a later CHECK constraint is also in the refused-write set for Krishiv.
