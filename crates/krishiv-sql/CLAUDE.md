# krishiv-sql

**Layer:** L3 (may depend only on crates in L3 or lower; `cargo xtask layering`).  
**Real code arrives:** P2; the DQL parser (P2-T070) and lowering into the IR (P2-T071a) are in.

## Purpose
Spark SQL dialect parser and analyzer (resolution, type coercion).
`parse_query` → `ast::Query` (every node spanned; `==` ignores spans). Lexer `lexer.rs`, keyword
classes `keywords.rs`, recursive descent `parser.rs` + precedence climbing `parser/expr.rs`,
`types.rs` resolves written types through `krishiv_types::parse_data_type`.
Type strings use the same grammar (`parser/types.rs`): `parse_data_type` (Spark's `parseDataType`),
`parse_table_schema` (`parseTableSchema`) and `parse_ddl_type` (`DataType.fromDDL`, the schema
argument of `from_json` and friends); `validate.rs` holds the checks Spark's `AstBuilder` makes on
the tree (unknown types, missing sizes, decimal bounds, ...).
`lower` / `parse_and_lower` turn a query into an unresolved `krishiv_plan::Plan` (`lower.rs`, purely
syntactic, origins = spans); `redact_sql` turns query text into a `RedactedSql` from lexer tokens
(`redact.rs`).

## Key files
Paths are relative to this crate.
- `src/lexer.rs` lossless tokenizer; `src/keywords.rs` keyword classes
- `src/parser.rs` statement parser (recursive descent); `src/parser/expr.rs` precedence climbing
- `src/parser/types.rs` type strings (`parse_data_type`, `parse_table_schema`, `parse_ddl_type`)
- `src/check.rs` `check_text`: every statement's first error with its place in bytes, UTF-16 units, line and column, `statement_ranges` and `deepest_nesting`; what `krishiv-sql-wasm` serves
- `src/ast.rs` spanned AST; `src/error.rs` parser errors with Spark classes
- `src/validate/mod.rs` checks Spark's `AstBuilder` makes after parsing (`literal.rs`, `types.rs`, `interval.rs`; `pipe.rs`, `sample.rs`, `relation.rs`, `transform.rs` for the query-syntax tail; `analyze.rs` the `ANALYZE` option, `alter.rs` `ALTER TABLE` and `ALTER VIEW`; `constraints.rs` table constraints: `ENFORCED` / `NOT ENFORCED`, more than one primary key, a constraint in a CTAS)
- `src/validate/named_args.rs` the arguments of a call, and `NAMED_PARAMETER_SUPPORT_DISABLED` when `ParserOptions::named_function_arguments` is off
- `src/lower.rs` AST to unresolved `krishiv_plan::Plan` (`lower/pipe.rs`: pipe operators; `DISTRIBUTE BY`/`CLUSTER BY` lower to `PlanNode::Repartition`, `CLUSTER BY` adds a local ascending sort); `src/redact.rs` `redact_sql` to `RedactedSql`
- `src/lower/identified.rs` `lower_identified`: the session's substituted `IDENTIFIER(..)` names (by span) mark their columns `ColumnRef::by_identifier`, so a select item of one is named as Spark names the clause
- `src/summary.rs` `sanitize_query_text` (every literal `?`, comments dropped) and `query_summary` (`SELECT orders customers`): the telemetry forms of query text, from lexer tokens
- `parser/query.rs` `read_options`: `FROM t WITH ('k' = secret('scope', 'key'))`, a Krishiv extension (Spark takes only constants there); lowered to `OptionValue::reference`. Every other option list (`table_options` of DML targets, DDL) refuses it. Tests: `tests/secret_references.rs`
- `src/parser/access.rs` (P3-T062 G1, a Krishiv extension: open Spark has no such grammar) `GRANT`, `REVOKE [GRANT OPTION FOR]`, `SHOW GRANTS [ON ..] [TO ..]`, `CREATE ROLE`, `DROP ROLE`, `GRANT ROLE .. TO`, `REVOKE ROLE .. FROM` into `Statement::AccessControl` holding `krishiv_plan::analyzer::access_control::AccessCommand`; taken only at a statement start no Spark statement has (`SHOW GRANTS` only before the end, `ON` or `TO`), never under `EXPLAIN`; classified `ADMIN`, `SHOW GRANTS` `READ`; `tests/access_control.rs`
- `src/parser/extensions.rs` (ADR 0064, a Krishiv extension) `[FORCE] INSTALL name [FROM CORE | COMMUNITY | '<path or URL>'] [VERSION 'v']` (`ADMIN`; a location is also a path to read) `LOAD [EXTENSION] name | '<path>'` (`ADMIN`; `LOAD DATA` stays Spark's) and `SHOW EXTENSIONS` (`READ`, only when nothing follows); never under `EXPLAIN`; `tests/extensions.rs`
- `src/parser/metric_view.rs` (P3 4.2-MV) `CREATE VIEW ... WITH METRICS LANGUAGE YAML AS $$...$$` into `Statement::CreateMetricView` (clauses as written, the body text); `create_full_view_command` tries `createView` first and keeps whichever reading gets further (ANTLR's prediction); `validate/metric_view.rs` the duplicate / `OR REPLACE` + `IF NOT EXISTS` / language checks. A missing `WITH METRICS` or `LANGUAGE` is left to the session (the error is keyed by Spark release); YAML expressions are parsed by the session; goldens `tests/fixtures/spark-{4.2.1,4.3.0}/metric-views/` (`src/tests/metric_view.rs`)
- `src/parser/auto_cdc.rs` (Spark 4.3) `CREATE STREAMING TABLE t FLOW AUTO CDC ...` and `CREATE FLOW f AS AUTO CDC INTO t ...` into `AutoCdc`, clauses in any order; `validate/auto_cdc.rs` the `AstBuilder` checks (streaming source, missing and repeated clauses, SCD type); goldens `tests/fixtures/spark-<ver>/auto-cdc-parser.json` (`src/tests/auto_cdc.rs`), which also hold the `STREAM t` reads per release (`ParserOptions::stream_relations`, from 4.1)
- `src/lower/identified.rs` also has `lower_definition`: a pipeline definition's query, where `STREAM t` lowers as a read of `t`; every other lowering refuses `STREAM`
- `src/parser/delta.rs` (D1 PR-D1.0, design `0.4-delta-D1.md` §2) delta-spark's grammar (`DeltaSqlBase.g4` v4.4.1): `VACUUM`, `DESC[RIBE] HISTORY`, `DESC[RIBE] DETAIL` into `Statement::DeltaCommand` (`ast/delta_nodes.rs`), tried first on the whole statement while `ParserOptions::delta_grammar` is on (`delta_grammar_on`: a `delta` build and `spark.sql.extensions` unset or naming `DeltaSparkSessionExtension`; the session sets it); its own lexer (upper-cased ASCII, unnested comments, `D`/`L`/`S`/`Y`/`BD` number tokens) and Delta's `nonReserved` (`(`/`)` in, `HISTORY` out); a statement not matched to the end is parsed as usual (`#passThrough`); after a full match the visitor's errors in its order (`DUPLICATE_CLAUSES`, `_LEGACY_ERROR_TEMP_0035` for `LITE` + inventory, `DELTA_PARSING_ILLEGAL_TABLE_NAME`, a number `toDouble`/`toInt` refuses as `PARSE_SYNTAX_ERROR` until the §6 run); `VACUUM` modifiers are matched by a backward pass (no recursion), inventory query text kept as written; `tests/delta_grammar.rs` (qa-1's list `d1-grammar-tests.md`)
- `src/parser/optimize.rs` (ice-d3, delta-spark's `DeltaSqlBase.g4`) `OPTIMIZE` and `REORG TABLE .. APPLY (PURGE)`; tests `tests/optimize.rs`
- `src/parser/ddl/data.rs` `INSERT`: the target's alias before `REPLACE` and the alias of a parenthesised query are Spark 4.2's (`ParserOptions::spark_4_1_grammar` is the older grammar: `REPLACE WHERE` only, no aliases, no `WITH SCHEMA EVOLUTION`); Spark drops the query's alias from the plan and refuses column aliases of `REPLACE ON` (`validate/`); goldens `tests/fixtures/spark-{4.1.0,4.2.0,4.3.0}/insert-query-alias.json` (`src/tests/insert_query_alias.rs`)
- `src/classify.rs` statement classifier (`classify` → `StatementClass`, `explain_kind`, `statement_queries`, `statement_targets`: the privileges a statement needs on what it writes, creates or drops); goldens `tests/fixtures/statement-classes.tsv` (`tests/classify.rs`), corpus goldens in `krishiv-testkit` `tests/statement_classes.rs`
- `src/app_limits.rs` what an app session (DP-E2) may not run or set (`app_refusal`: one arm per `Statement`, no wildcard; `is_app_refused_setting`, `is_schema_change_option`)
- `src/check_rule.rs` (ADR 0077) what `CheckStatement` can say of each statement kind, and `IncompleteReason`; exhaustive match, no wildcard arm: a new `Statement` needs a rule, `Other` when completeness is not known
- `src/explain_incremental.rs` (P4-T046 shell) the five fixed sections of `EXPLAIN INCREMENTAL` (`SECTIONS`, `IncrementalExplain::render`: empty sections say "not available", lints `None` say "not evaluated", `Some(empty)` "(none)") and the two lints as functions over facts M1 will supply (`lint_all_columns_key`, `lint_implicit_cast_join_keys`); `tests/explain_incremental.rs`

## Extension points
- New construct: token in `keywords.rs` or `lexer.rs`, grammar in `parser.rs` or `parser/expr.rs`, checks in `validate/`, lowering in `lower.rs`.
- A construct without an IR node fails with `KRISHIV_UNSUPPORTED_FEATURE` naming it; recursive rules stay inside `nested`.
- The `lower` feature (default) holds the lowering into `krishiv_plan`. Without it the crate is the parser alone and builds for `wasm32-unknown-unknown`: gate code and tests that name the plan crate.

## Invariants
- Own parser (no sqlparser-rs): hand-written lexer + recursive descent.
- Nesting is capped at `MAX_DEPTH` (= the IR's) with `FAILED_TO_PARSE_TOO_COMPLEX` at the whole statement's
  span (exact limit and limit+1 tested per shape; no `stacker`); operator chains
  are iterative, and statements nested deeper than `INLINE_NESTING` brackets parse on a thread with a
  big stack, so no input overflows the caller's stack. Keep new recursive rules inside `nested`.
- `lexer::tokenize` is lossless and never fails (comments, unterminated quotes and unclosed comments are
  typed tokens): redaction (ADR 0038) relies on it. Errors never echo a string literal's text.
- Facts Spark's `AstBuilder` checks after parsing stay in the tree (`Keyword` vs string arguments,
  interval `trailing` parts, quoted typed-literal names, table options with spans); `validate/` raises
  those errors (P2-T079) after every top rule parses, in `AstBuilder`'s visit order, on a big stack for
  deep trees. Lowering reads literal values through `validate::literal`, so checked literals lower.
- Type errors follow ANTLR's prediction: a complex type whose `<...>` fails falls back to the bare
  type when that reads on (error at the `<`; after `::` the statement is re-parsed with the bare
  type when the complex one fails later); optional type parts are taken only when complete.
- Spark 4.2's query-syntax tail parses into the tree; their `AstBuilder` errors are in `validate/`. Pipe operators
  (`SetExprKind::Pipe`: input plus a flat `PipeOp` list; pipes bind below set operators; `lower/pipe.rs`) lower,
  each behind a `PipeOperator` boundary. `TABLESAMPLE` lowers `n ROWS` to a limit and `PERCENT` / `BUCKET x OUT OF y` (with
  `REPEATABLE`) to `PlanNode::Sample` (goldens `tests/fixtures/spark-4.2.0/tablesample.json`, `src/tests/sample.rs`);
  `SYSTEM` is `KRISHIV_UNSUPPORTED_FEATURE`, as are `COLLATE`, `TABLE(...)` arguments,
  `IDENTIFIER(...)` (names, function names, identifier literals unless `legacy_identifier_clause`), variant paths
  and `TRANSFORM`. Spark 4.3's `ASOF JOIN` is Spark's `UNSUPPORTED_FEATURE.ASOF_JOIN` while
  `spark.sql.join.asofJoin.enabled` is off, and lowers to `PlanNode::AsOfJoin` when it is on; it is parsed with its
  `AstBuilder` checks in `validate/relation.rs` (the gate, `ParserOptions::asof_join`, and the match operator).
  `NEAREST BY` joins lower through `krishiv_plan::nearest_by_join` (shared with the DataFrame API and Connect).
- `FROM ... SELECT ...` stores its `FROM` once (`FromStatement`); never copy subtrees per use.
- Ambiguities ANTLR resolves by prediction are decided deterministically; every decision is checked
  against a real Spark run (`tests/fixtures/spark-4.2.0/sql-parse-probe.json`,
  `tests/scripts/gen_sql_parse_probe.py`) and the golden corpus (`krishiv-testkit` `tests/sql_parse.rs`).
- `OVER w` resolves as Spark's `WindowsSubstitution`: the innermost `WINDOW` clause around decides (derived
  tables in its `FROM` see it, subquery expressions do not); a name it lacks is `MISSING_WINDOW_SPECIFICATION`
  at lowering; with no clause around, the name stays in the IR for the analyzer. `n PRECEDING` is `-(n)`.
- Lowering mirrors Spark's `AstBuilder` shapes (comma joins fold left into inner joins, and what follows a comma
  item applies to all before it: `a, b JOIN c` is `(a, b) JOIN c` unless `ParserOptions::ansi_relation_precedence`;
  balanced `AND`/`OR`,
  `<>` as `not(==)`, `HAVING` as a filter over the aggregate); the TPC-H oracle is `krishiv-plan`'s hand-built
  plans. Constructs the IR lacks fail with `KRISHIV_UNSUPPORTED_FEATURE` naming the construct, never silently.
  Recursion follows the tree (bounded by the parser) and hops to a fresh stack every `STEP` levels; join lists
  and dotted names are loops; the plan is checked against `MAX_DEPTH`.
- Query text reaches sinks only as `RedactedSql` (ADR 0038 update): option values of sensitive keys, URL
  credentials in literals and quoted identifiers, AES call arguments, the source of a function in another language
  (`LANGUAGE WASM AS $$...$$`), and comments (pattern redaction) are masked; nothing else.
- `classify` is an exhaustive match without a wildcard arm: a new `Statement` variant (or a sub-kind it branches on) needs a class and a golden line (the coverage test reads `src/ast.rs`). Unplaceable statements are `Admin`, and every `Admin` arm carries `// cluster-scope: <reason>` (`cargo xtask source-guard`).
- Error messages/classes match Spark; `insta` snapshots for errors.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

- `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` / `DROP FUNCTION` (`parser/function.rs`): the parameters are `CREATE TABLE`
  column definitions, the body keeps its span, `name => value` lowers to the call's `arg_names`
  (the analyzer uses them for SQL functions and the built-ins with a named signature, passes them on to Python UDFs
  from Spark 4.0, and refuses them elsewhere).
- `CREATE FUNCTION ... LANGUAGE <not SQL> AS $$...$$` (Krishiv): the body is `FunctionBodyKind::Source`, the text exactly
  as written and never parsed as SQL; which languages exist is the session's business (`wasm_udfs.rs`).

## ADRs (in `../krishiv-internal/adr/`)
0003, 0008, 0012, 0038

## Tests
`cargo nextest run -p krishiv-sql --no-tests=pass` · `cargo clippy -p krishiv-sql --all-targets -- -D warnings`
· corpus: `cargo nextest run -p krishiv-testkit --test sql_parse` (DDL/DML slice 1:
`--test ddl_commands_parse`) · parse rate:
`cargo xtask golden --engine sql-parse` · fuzz: `cd fuzz && cargo +nightly fuzz run sql_parse`
· bench: `cargo bench -p krishiv-sql --bench parse` / `--bench lower`

## Split modules (T193)
Files split to stay under 2,000 lines; the parent file keeps the types and the entry points.
- `ast/` `ddl_nodes.rs` (DDL, SHOW/DESCRIBE, cache and DML nodes, the `impl Expr` helpers), `alter_fields.rs` (Iceberg's partition field, write order and identifier field changes), `query_nodes.rs` (query and expression nodes; scripting nodes stay in `ast.rs`), all re-exported from `ast.rs`; `parser/` `query.rs`, `create.rs`, `commands.rs`, `errors.rs`, `case.rs` (keywords read as columns and the `CASE` expression with its memo), `json_table.rs` (`JSON_TABLE` in FROM), `stream_clauses.rs` (refusal of `CHANGES FROM` and `WATERMARK` after a relation), `alter_column.rs` (`ALTER TABLE ... CHANGE/ALTER COLUMN` with Hive's `CHANGE` form), `alter_fields.rs` (Iceberg's `PARTITION FIELD`, `WRITE ..` and `IDENTIFIER FIELDS`, and `REPLACE COLUMNS`) (`impl Parser` by topic), `ddl/data.rs` (INSERT, DELETE, UPDATE, MERGE); `lower/relations.rs` (select list, GROUP BY, FROM; `JSON_TABLE(input, 'path' COLUMNS (...))`, the flat form, lowers to a `posexplode` of `__json_table_rows` projected through `__json_table_value`/`__json_table_exists` casts; `TableFactorKind::JsonTable`, parsed in `parser/json_table.rs`); `tests/partN.rs`.
